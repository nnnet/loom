"""`knowledge.covering`: the document sections that describe a file or a symbol of a
repository, nearest first, each with its open mark.

A lookup resolves the repository the caller reads, then reads the anchors on the file's
point ranges of `loom.document_anchors` (a symbol is first resolved on the code index)
in the namespaces of its scope: the trunk code namespace, the session namespace, the
namespaces and collections the caller took up, and the readable ones the request names.
Candidates collapse to one row per section, the nearest anchor kept, before any row is
counted; a row's document must be live, not withheld and, under the Postgres authority,
not deleted at its head. Every row is placed and ordered; only the rows kept are built.
An unknown repository and one the caller cannot read answer alike: no anchor, document
or mark is read, and the take-up read started beside the repository gate is dropped.

`hook_documents` serves the same rows to `memory.for_file`, for the coding plugins' file
hook: the open marks of a repository document read, then the rows the hook offers with
their notes and the text of one section, as far as the request's documents budget keeps
them, and the symbols sections describe in the file.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Awaitable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, NamedTuple, cast

from server.auth import authz
from server.code.app import memory_links
from server.code.app.common import repo_relative
from server.code.app.repo_scope import Repository
from server.code.domain import anchor, anchor_globs
from server.code.domain.anchor import Definition
from server.code.domain.index import repo_documents
from server.code.domain.index.repo_documents import address_prefix
from server.code.domain.index.repos import RegistryUnread
from server.core import ch_params, pg
from server.core.error_summary import error_summary
from server.core.errors import ValidationError
from server.core.invisible_chars import escape_invisible
from server.identity.app import namespace_membership
from server.knowledge.api.models_anchors import CheckStateOut
from server.knowledge.api.models_covering import (
    AnchoredMoreOut,
    AnchoredSection,
    AnchoredSymbol,
    CheckoutLinesOut,
    CoveringAnchor,
    CoveringRow,
    HookDocumentRow,
    HookMarkRow,
    KnowledgeCoveringInput,
    KnowledgeCoveringOutput,
    RepositoryDocumentsOut,
)
from server.knowledge.app import (
    check_state,
    code_readers,
    document_rules,
    hidden_reads,
    marks_read,
)
from server.knowledge.app.document_rules import ReaderDoc
from server.knowledge.app.hit_documents import page_rows
from server.knowledge.app.marks_read import Key, ServedDocumentMarks
from server.knowledge.app.readable import readable_namespaces
from server.knowledge.domain import hidden_text, mark_notes, source_fields
from server.knowledge.domain import marks as marks_domain
from server.knowledge.domain.anchor_check import CheckState
from server.knowledge.domain.anchor_grammar import AnchorKind, Channel
from server.knowledge.domain.covering_rank import (
    ANCHORED_PAIRS_MAX,
    CANDIDATES_MAX,
    COVERING_TAKE_UP_MAX,
    DEFINITIONS_READ_MAX,
    HOOK_ROWS_MAX,
    SECTIONS_PER_SYMBOL_MAX,
    SYMBOL_DEFINITIONS_MAX,
    Candidate,
    Fit,
    NotInHook,
    Piece,
    PieceKind,
    RankClass,
    anchor_order,
    best_per_section,
    enclosing,
    fit_documents,
    fits_before_read,
    hook_text,
    not_in_hook,
    row_order,
    tokens,
)
from server.knowledge.domain.document_review import ReviewRules
from server.knowledge.domain.mark_notes import (
    CheckView,
    HookLines,
    HookRow,
    ReaderVerdict,
    ServedMark,
    WriteMode,
)
from server.knowledge.domain.section_split import SEPARATOR, body_sha256
from server.knowledge.domain.sections import (
    DOCUMENT_KEY,
    PREAMBLE_ADDRESS,
    PREAMBLE_KEY,
    SectionLookup,
)
from server.knowledge.domain.sources import json_object
from server.knowledge.domain.text_owner import TextOwner, text_owner
from server.knowledge.store import document_anchors, documents, pg_documents
from server.knowledge.store.documents import PageDocument
from server.memory.domain.request_repo import current_request_client
from server.memory.domain.use_guidance import document_guidance
from server.observability import degradations
from server.operations.base import Role

_OP = "knowledge.covering"
_HOOK_OP = "memory.for_file"  # the op `hook_documents` answers for


@dataclass(frozen=True)
class CoveringScope:
    """The namespaces a lookup reads."""

    code_namespace: str
    hook: frozenset[str]  # trunk + session + taken up: what a coding session's hook reads
    read: tuple[str, ...]  # what this call reads, the hook's first


@dataclass(frozen=True)
class CoveringRowView:
    """What rendering needs of one row."""

    out: CoveringRow
    owner: TextOwner
    # the open marks that apply to the section, then the code marks of the subsections
    # an empty-bodied heading's text holds: the marks its note words
    served: tuple[ServedMark, ...]
    checks: tuple[CheckView, ...]  # the check views of their repositories
    write_mode: WriteMode
    section_key: str
    glob_rank: int
    # parse offsets of the section's text (its subtree's for an empty-bodied heading);
    # (0, 0) when unknown
    body_span: tuple[int, int]
    # a demoting open mark applies to the section or to a subsection its text holds: the
    # hook prints none of that text
    stale_text: bool
    candidates: tuple[Candidate, ...]  # every candidate of the section, nearest first
    actor: str  # who wrote the document's live revision
    source_class: str
    document_marks: ServedDocumentMarks  # the document's served marks


@dataclass(frozen=True)
class CoveringAnswer:
    repo: Repository | None
    rows: list[CoveringRowView]  # ordered, cut to the limit
    total: int  # rows before the cut
    checked: CheckState | None
    scope: CoveringScope | None
    files: tuple[str, ...]  # the files looked up


def _dedupe(names: Iterable[str]) -> list[str]:
    return [n for n in dict.fromkeys(names) if n]


async def _cancelled(task: asyncio.Future[Any]) -> None:
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def _hook_take_up(org: str, session_namespace: str) -> list[str]:
    """The namespaces besides the session's whose documents the caller took up, the
    first `COVERING_TAKE_UP_MAX` in fan-out order; [] when the read fails. Each cut is
    noted: fewer namespaces are read, never more."""
    try:
        taken = await namespace_membership.taken_up_document_namespaces(org, session_namespace)
    except Exception as e:  # noqa: BLE001 — a failed take-up read narrows the scope to trunk and session, never fails the lookup
        degradations.partial(_OP, "take_up_unread", error_summary(e))
        return []
    if len(taken) > COVERING_TAKE_UP_MAX:
        degradations.partial(_OP, "take_up_capped", str(len(taken)))
    return taken[:COVERING_TAKE_UP_MAX]


async def covering_scope(
    org: str,
    session_namespace: str,
    code_namespace: str,
    extra: Sequence[str],
    *,
    taken: Awaitable[list[str]],
) -> CoveringScope:
    """The hook scope (trunk code namespace, session namespace, the taken-up ones) and
    the read scope (the hook's, then each of `extra` the caller may read: 403 for the
    first it may not). `taken`: the take-up read, which the caller starts before it
    knows the repository."""
    pending = asyncio.ensure_future(taken)
    try:
        explicit = await readable_namespaces(org, session_namespace, list(extra))
    except BaseException:
        await _cancelled(pending)
        raise
    hook = _dedupe([code_namespace, session_namespace, *await pending])
    return CoveringScope(code_namespace, frozenset(hook), tuple(_dedupe([*hook, *explicit])))


async def _readable_repo(org: str, ref: str) -> Repository | None:
    """The repository `ref` names when the caller reads it; None for an unknown or
    unreadable one, and while the registry is unread (noted)."""
    try:
        return await code_readers.readable_repo(org, ref)
    except RegistryUnread as e:
        degradations.partial(_OP, "repo_registry_unread", error_summary(e))
        return None


_Point = tuple[str, str]  # (path, qualified_name): one point range of the anchors' sort key


def _definition_points(d: Definition) -> set[_Point]:
    """Where a section covering definition `d` is anchored: on it, on a name that
    encloses it, on its file, or on a glob bucket of its file."""
    names = [d.qualified_name, *enclosing(d.qualified_name), ""]
    return {(d.path, q) for q in names} | set(anchor_globs.buckets(d.path))


def _fitting(defs: Sequence[Definition]) -> tuple[list[_Point], int]:
    """The points of the leading `defs` that one bound parameter carries
    (`ch_params.FIELD_BYTES`), and how many of `defs` that is."""
    points: set[_Point] = set()
    width = 2  # the list's brackets
    for kept, d in enumerate(defs):
        added = _definition_points(d) - points
        width += sum(map(ch_params.rendered_width, added))
        if width > ch_params.FIELD_BYTES:
            return sorted(points), kept
        points |= added
    return sorted(points), len(defs)


async def _symbol_points(org: str, cns: str, symbol: str) -> tuple[list[_Point], list[str]]:
    """The points and the files of a symbol lookup: the definitions the index holds of
    `symbol` (`path#Name` keeps those of that file), in path order, at most
    `SYMBOL_DEFINITIONS_MAX` and while their points fit one bound parameter. A cut is
    noted, the read's included: the read keeps only definitions of the symbol, so one
    it left out names it."""
    file, _, name = symbol.partition("#") if "#" in symbol else ("", "", symbol)
    file, name = repo_relative(file) if file else "", name.strip()
    if not name:
        return [], []
    defs, cut = await memory_links.symbol_definitions(
        org, cns, name, file=file, limit=DEFINITIONS_READ_MAX
    )
    points, kept = _fitting(defs[:SYMBOL_DEFINITIONS_MAX])
    if cut or kept < len(defs):
        degradations.partial(_OP, "symbol_definitions_capped", str(kept))
    return points, sorted({d.path for d in defs[:kept]})


def _path_points(path: str) -> tuple[list[_Point], list[str]]:
    """The glob buckets of `path` and the file looked up; nothing, noted, for a path whose
    buckets pass one bound parameter (`ch_params.FIELD_BYTES`), such as 45 directories of
    20 characters."""
    points = anchor_globs.buckets(path)
    if not ch_params.fits(points):
        degradations.partial(_OP, "path_buckets_capped", str(len(points)))
        return [], []
    return points, [path]


async def _candidates(
    org: str, cns: str, scope: CoveringScope, *, path: str, symbol: str
) -> tuple[list[Candidate], tuple[str, ...]]:
    if path:
        points, files = _path_points(path)
    else:
        points, files = await _symbol_points(org, cns, symbol)
    if not files:
        return [], ()
    rows = await document_anchors.covering_candidates(
        org,
        cns,
        paths=[path] if path else [],
        points=points,
        files=files,
        scope=scope.read,
        limit=CANDIDATES_MAX + 1,
    )
    if len(rows) > CANDIDATES_MAX:
        degradations.partial(_OP, "anchors_capped", str(CANDIDATES_MAX))
    return [Candidate.of(r) for r in rows[:CANDIDATES_MAX]], tuple(files)


@dataclass(frozen=True)
class _Doc:
    """One live document of the page, read once for every row it holds."""

    row: PageDocument
    marks: ServedDocumentMarks
    owner: TextOwner
    mode: WriteMode  # how the caller changes its text, under the verdict its write would get
    sections: SectionLookup | None  # its parse record, when current for the live text
    section_marks: Mapping[str, ServedMark]  # section key -> the mark its row carries


@dataclass(frozen=True)
class _Page:
    """What one page of covering rows reads beside the anchors."""

    docs: Mapping[Key, _Doc]  # live, not withheld, not deleted at the head
    check: CheckState


async def _deleted_at_head(org: str, docs: Sequence[Key]) -> set[Key]:
    if not pg.enabled():
        return set()  # ClickHouse's row serves
    heads = await pg_documents.serving(org, docs)
    return {k for k, head in heads.items() if head.deleted}


async def _read_page(org: str, repo: Repository, docs: Sequence[Key]) -> _Page:
    """The live documents of `docs` with their marks and how the caller changes each one's
    text (judged after the rows, which name each one's owner and protection, under the
    review rules read beside them), and the repository's check state."""
    rows, deleted, page_marks, checks, rules = await asyncio.gather(
        page_rows(org, docs),
        _deleted_at_head(org, docs),
        marks_read.marks_for(org, docs),
        check_state.check_states(org, [repo.repo_id]),
        document_rules.rules_for_agent(org, {ns for ns, _ in docs}, op=_OP),
    )
    served = marks_read.served(page_marks)
    owned = {
        key: (r, _owner(r, page_marks.names))
        for r in rows
        if (key := (r["namespace"], r["source_uri"])) not in deleted
    }
    verdicts = _verdicts(owned, rules)
    live = {
        key: _doc(r, served[key], owner, verdicts.get(key, "publish"))
        for key, (r, owner) in owned.items()
    }
    return _Page(live, checks[repo.repo_id])


def _verdicts(
    owned: Mapping[Key, tuple[PageDocument, TextOwner]],
    rules: Mapping[str, ReviewRules] | None,
) -> dict[Key, ReaderVerdict]:
    """The verdict the caller's write would get on each document under `rules`
    (`document_rules.rules_for_agent`); none for a person."""
    if rules is None:
        return {}
    return document_rules.verdicts_under(
        (ReaderDoc(*key, owner.kind, r["protected_by"]) for key, (r, owner) in owned.items()),
        rules,
        actor=document_rules.review_actor(),
    )


def _doc(
    row: PageDocument, marks: ServedDocumentMarks, owner: TextOwner, verdict: ReaderVerdict
) -> _Doc:
    idx = marks.trusted(row["content_sha256"], row["version"])
    return _Doc(
        row=row,
        marks=marks,
        owner=owner,
        mode=mark_notes.write_mode(owner, verdict),
        sections=SectionLookup(idx.sections) if idx is not None else None,
        section_marks=_section_marks(marks.marks),
    )


def _owner(row: PageDocument, names: Mapping[str, str]) -> TextOwner:
    link, _ = source_fields.served(row["source_link"], row["source_modified_at"])
    return text_owner(
        source_uri=row["source_uri"],
        tags=row["tags"],
        metadata=json_object(row["metadata"]),
        actor=row["actor"],
        fmt=row["format"],
        ingestion_id="",
        source_link=link or "",
        repo_names=names,
    )


def _section_marks(marks: Iterable[ServedMark]) -> dict[str, ServedMark]:
    """The mark each section's row carries: its code mark (the document level's code
    mark, else its source or decision mark); of two that qualify, the demoting one, then
    the first."""
    kept: dict[str, ServedMark] = {}
    for m in marks:
        if m.cause == "code" or (
            m.cause in ("source", "decision") and m.section_key == DOCUMENT_KEY
        ):
            held = kept.get(m.section_key)
            if held is None or _mark_rank(m) < _mark_rank(held):
                kept[m.section_key] = m
    return kept


def _mark_rank(m: ServedMark) -> tuple[bool, bool]:
    return (m.cause != "code", not m.demotes)


class _Place(NamedTuple):
    """Where a candidate's section is in its document."""

    address: str
    path: tuple[str, ...]
    ordinal: int
    span: tuple[int, int]  # parse offsets of its text; (0, 0) when unknown
    holds: frozenset[str] = frozenset()  # keys of the subsections its text holds


def _section(c: Candidate, doc: _Doc) -> _Place:
    """Where the candidate's section is, from the parse record when it is current for the
    live text, else from the anchor row."""
    if c.section_key == DOCUMENT_KEY:
        return _Place("", (), 1, (0, 0))
    if doc.sections is not None and (sec := doc.sections.section(c.section_key)) is not None:
        subs = doc.sections.subsections(sec.key)
        return _Place(
            doc.sections.address(sec.key),
            sec.path,
            sec.ordinal,
            (sec.start, subs[-1].end if subs else sec.end),
            frozenset(s.key for s in subs),
        )
    if c.section_key == PREAMBLE_KEY:
        return _Place(PREAMBLE_ADDRESS, (), 1, (0, 0))
    return _Place(SEPARATOR.join(c.section_path), c.section_path, 1, (0, 0))


def _hook_marks(
    view: marks_read.SectionView, doc: ServedDocumentMarks, holds: frozenset[str]
) -> tuple[tuple[ServedMark, ...], tuple[CheckView, ...]]:
    """The marks a row's note words and the checks of their repositories: the section's,
    and for an empty-bodied heading the code marks of the subsections its text holds,
    since that text is the heading's (a demoting one keeps all of it out of the hook)."""
    held = tuple(m for m in doc.marks if m.cause == "code" and m.section_key in holds)
    if not held:
        return view.marks, view.checks
    repos = {c.repo_id for c in view.checks}.union(*(m.repo_ids for m in held))
    return view.marks + held, tuple(doc.checks[r] for r in sorted(repos) if r in doc.checks)


def _anchor_out(c: Candidate) -> CoveringAnchor:
    symbol = c.kind == "symbol"
    return CoveringAnchor(
        declared=c.declared,
        channel=cast(Channel, c.channel),
        kind=cast(AnchorKind, c.kind),
        path=c.path,
        name=anchor.local_name(c.qualified_name, c.path) if symbol else "",
        start_line=c.start_line if symbol else 0,
        end_line=c.end_line if symbol else 0,
        tracks=c.tracks,
    )


@dataclass(frozen=True)
class _Placed:
    """A row's section, mark and hook reason: what ordering and the hook's cut read. Its
    served shape is built only once the row is kept."""

    c: Candidate
    doc: _Doc
    address: str
    path: tuple[str, ...]
    ordinal: int
    span: tuple[int, int]
    holds: frozenset[str]  # keys of the subsections its text holds
    mark: ServedMark | None
    not_in_hook: NotInHook


def _placed(c: Candidate, doc: _Doc, scope: CoveringScope, own_prefix: str, client: str) -> _Placed:
    place = _section(c, doc)
    why = not_in_hook(
        namespace=c.namespace,
        hook_scope=scope.hook,
        own_repository_document=doc.owner.kind == "repository"
        and c.source_uri.startswith(own_prefix),
        repo_path=doc.owner.repo_path,
        client=client,
        kind=c.kind,
        anchor_path=c.path,
    )
    return _Placed(c, doc, *place, doc.section_marks.get(c.section_key), why)


def _order(p: _Placed) -> tuple[Any, ...]:
    return row_order(
        rank_class=p.c.rank_class,
        glob_rank=p.c.glob_rank,
        marked=p.mark is not None,
        section_key=p.c.section_key,
        title=p.doc.row["title"],
        namespace=p.c.namespace,
        source_uri=p.c.source_uri,
        section_path=p.path,
        ordinal=p.ordinal,
    )


def _view(p: _Placed, candidates: Sequence[Candidate]) -> CoveringRowView:
    c, doc, row = p.c, p.doc, p.doc.row
    view = marks_read.section_view_by_key(
        doc.marks, c.section_key, live_sha256=row["content_sha256"], live_version=row["version"]
    )
    served, checks = _hook_marks(view, doc.marks, p.holds)
    out = CoveringRow(
        namespace=c.namespace,
        source_uri=c.source_uri,
        title=row["title"],
        text_owner=doc.owner,
        location=mark_notes.location(
            doc.owner, source_uri=c.source_uri, title=row["title"], section_path=p.path
        ),
        section=p.address,
        section_path=list(p.path),
        section_ordinal=p.ordinal,
        section_sha256=c.section_sha256,
        anchor=_anchor_out(c),
        rank_class=cast(RankClass, c.rank_class),
        mark=marks_read.mark_out(doc.marks, p.mark, owner=doc.owner, mode=doc.mode)
        if p.mark is not None
        else None,
        use_guidance=document_guidance(row["source_class"], code_state=view.code_state),
        in_hook=p.not_in_hook == "",
        not_in_hook=p.not_in_hook,
    )
    return CoveringRowView(
        out=out,
        owner=doc.owner,
        served=served,
        checks=checks,
        write_mode=doc.mode,
        section_key=c.section_key,
        glob_rank=c.glob_rank,
        body_span=p.span,
        stale_text=any(m.demotes for m in served),
        candidates=tuple(sorted(candidates, key=anchor_order)),
        actor=row["actor"],
        source_class=row["source_class"],
        document_marks=doc.marks,
    )


async def _rows(
    org: str,
    repo: Repository,
    scope: CoveringScope,
    cands: Sequence[Candidate],
    *,
    client: str,
    limit: int,
    for_hook: bool,
) -> tuple[list[CoveringRowView], int, CheckState]:
    """The first `limit` rows of the readable sections of `cands` in row order (with
    `for_hook`, of those the file hook offers), how many there are, and the
    repository's check state."""
    grouped: dict[tuple[str, str, str], list[Candidate]] = defaultdict(list)
    for c in cands:
        grouped[(c.namespace, c.source_uri, c.section_key)].append(c)
    best = best_per_section(cands)
    page = await _read_page(org, repo, sorted({(c.namespace, c.source_uri) for c in best}))
    own_prefix = address_prefix(repo.repo_id)
    placed = sorted(
        (
            _placed(c, doc, scope, own_prefix, client)
            for c in best
            if (doc := page.docs.get((c.namespace, c.source_uri))) is not None
        ),
        key=_order,
    )
    if for_hook:
        placed = [p for p in placed if not p.not_in_hook]
    rows = [
        _view(p, grouped[(p.c.namespace, p.c.source_uri, p.c.section_key)]) for p in placed[:limit]
    ]
    return rows, len(placed), page.check


async def covering_rows(
    *,
    org: str,
    session_namespace: str,
    repo: str,
    path: str = "",
    symbol: str = "",
    extra_namespaces: Sequence[str] = (),
    limit: int = 10,
    for_hook: bool = False,
    client_host: str = "",
) -> CoveringAnswer:
    """The sections that cover `path` (from the repository root) or `symbol` of `repo`,
    nearest first, cut to `limit`, with the number before the cut. `for_hook` reads the
    hook scope alone and keeps only the rows the file hook offers. `client_host` is the
    coding-agent client asking ('' for an unknown one: a file either client loads counts
    as loaded)."""
    taken = asyncio.ensure_future(_hook_take_up(org, session_namespace))
    try:
        found = await _readable_repo(org, repo)
    except BaseException:
        await _cancelled(taken)
        raise
    if found is None:
        await _cancelled(taken)
        return CoveringAnswer(None, [], 0, None, None, ())
    extra = () if for_hook else extra_namespaces
    scope = await covering_scope(org, session_namespace, found.code_namespace, extra, taken=taken)
    cands, files = await _candidates(org, found.code_namespace, scope, path=path, symbol=symbol)
    if not cands:
        checks = await check_state.check_states(org, [found.repo_id])
        return CoveringAnswer(found, [], 0, checks[found.repo_id], scope, files)
    rows, total, check = await _rows(
        org, found, scope, cands, client=client_host, limit=limit, for_hook=for_hook
    )
    return CoveringAnswer(found, rows, total, check, scope, files)


def _checked_out(answer: CoveringAnswer, ref: str) -> CheckStateOut:
    repo, state = answer.repo, answer.checked
    if repo is None or state is None:
        return marks_read.check_out(marks_read.unknown_check(ref))
    return marks_read.check_out(
        marks_read.check_view(state, repo.code_namespace, readable=True, name=repo.name)
    )


async def handle_knowledge_covering(input: KnowledgeCoveringInput) -> KnowledgeCoveringOutput:
    """The sections that describe one file or one symbol of a repository."""
    path, symbol = repo_relative(input.path), input.symbol.strip()
    if bool(path) == bool(symbol):
        raise ValidationError(
            "name exactly one of path and symbol",
            reason="path_or_symbol",
            fields=["path", "symbol"],
        )
    answer = await covering_rows(
        org=input.org,
        session_namespace=input.namespace,
        repo=input.repo,
        path=path,
        symbol=symbol,
        extra_namespaces=input.namespaces,
        limit=input.limit,
        client_host=current_request_client(),
    )
    return KnowledgeCoveringOutput(
        repo=answer.repo.repo_id if answer.repo is not None else input.repo,
        code_namespace=answer.repo.code_namespace if answer.repo is not None else "",
        rows=[v.out for v in answer.rows],
        total=answer.total,
        checked=_checked_out(answer, input.repo),
    )


# ---- The file hook's documents (memory.for_file with `include_documents`) ----


@dataclass(frozen=True)
class HookDocuments:
    """The documents part of a file read: the covering rows the budget kept, the open
    marks of a repository document read, the symbols sections describe in the file, the
    notice of a repository whose Markdown files are not documents, and the part as it
    ends `rendered`. Every line an agent reads is escaped (`_escaped`)."""

    rows: list[HookDocumentRow] = field(default_factory=list)
    header: str = ""
    more: str = ""
    marks: list[HookMarkRow] = field(default_factory=list)
    marks_header: str = ""
    marks_more: str = ""
    anchored: list[AnchoredSymbol] = field(default_factory=list)
    anchored_more: AnchoredMoreOut | None = None
    repository_documents: RepositoryDocumentsOut | None = None
    rendered: str = ""
    tokens: int = 0
    # (namespace, source_uri, section_key) of each row kept: the ledger's
    # `out_document_sections`
    sections: tuple[tuple[str, str, str], ...] = ()


def _escaped(lines: Sequence[str]) -> list[str]:
    """Each line with its invisible characters written as visible text, once the line is
    built and before the budget counts it: whatever a field carries (a heading, a note, a
    writer's name) reaches the agent escaped."""
    return [escape_invisible(line) for line in lines]


def _hook_lines(v: CoveringRowView) -> HookLines:
    o = v.out
    lines = mark_notes.hook_row_lines(
        HookRow(
            location=o.location,
            owner=v.owner,
            mode=v.write_mode,
            anchor_kind=o.anchor.kind,
            anchor_declared=o.anchor.declared,
            actor=v.actor,
            namespace=o.namespace,
            source_uri=o.source_uri,
            section_path=tuple(o.section_path),
            served=v.served,
            checks=v.checks,
        )
    )
    return HookLines(*_escaped([lines.line, lines.short_line, lines.pointer, lines.note]))


async def _section_text(org: str, v: CoveringRowView) -> str:
    """The row's section text as the hook prints it, without the passages its original
    hid and with each hidden slide or sheet it holds led by its label; '' when the
    document changed between the reads (its hash no longer the row's) or its hidden spans
    do not verify over the section, so the pointer prints instead. The passages leave
    after the check: the section's hash covers the stored text, theirs included."""
    # served: hidden_text.served_slice
    start, end = v.body_span
    got = await documents.section_slice(org, v.out.namespace, v.out.source_uri, start, end)
    if got is None or body_sha256(got.body) != v.out.section_sha256:
        return ""
    s = hidden_reads.served_slice(
        got.body, got.hidden_json, got.hidden_visible, offset=start, op=_HOOK_OP
    )
    # A stale slice may hold a passage: a record an older build parsed with the passages
    # in can open a section inside one.
    return "" if s.stale else escape_invisible(hook_text(hidden_text.labelled(s)))


def _local_path(v: CoveringRowView, repo: Repository) -> str:
    """The row's path in the caller's checkout: a repository document of `repo`."""
    own = v.owner.kind == "repository" and v.out.source_uri.startswith(address_prefix(repo.repo_id))
    return v.owner.repo_path if own else ""


def _checkout(location: str, mark: ServedMark, note: str) -> CheckoutLinesOut:
    lines = mark_notes.checkout_lines(location, mark, note=note)
    changes, predates, *still = _escaped(
        [lines.changes, lines.predates, *lines.still_names.values()]
    )
    return CheckoutLinesOut(
        marking_commit=lines.marking_commit,
        gone_names=list(lines.gone_names),
        changes=changes,
        still_names=dict(zip(lines.still_names, still, strict=True)),
        predates=predates,
    )


def _code_mark(v: CoveringRowView) -> ServedMark | None:
    """Of the code marks that word the row's note, the section's own, else the first
    demoting one, else the first (an empty-bodied ancestor's, the document's, a
    subsection's)."""
    code = [m for m in v.served if m.cause == "code"]
    own = next((m for m in code if m.section_key == v.section_key), None)
    return own or next((m for m in code if m.demotes), code[0] if code else None)


def _row_checkout(v: CoveringRowView, local_path: str) -> CheckoutLinesOut | None:
    mark = _code_mark(v)
    if not local_path or mark is None:
        return None
    note = marks_read.mark_out(v.document_marks, mark, owner=v.owner, mode=v.write_mode).note
    return _checkout(v.out.location, mark, note)


async def _document_marks(org: str, repo: Repository, path: str) -> list[HookMarkRow]:
    """Every open mark of the repository document at `path` (a Markdown file), in text
    order; [] for another file and for a document that is not live."""
    if not repo_documents.is_markdown(path):
        return []
    key = (repo.code_namespace, repo_documents.address(repo.repo_id, path))
    doc = (await _read_page(org, repo, [key])).docs.get(key)
    if doc is None or not doc.marks.marks:
        return []
    return [_mark_row(doc, m) for m in doc.marks.marks]


def _mark_row(doc: _Doc, m: ServedMark) -> HookMarkRow:
    row, owner, marks, mode = doc.row, doc.owner, doc.marks, doc.mode
    location = mark_notes.location(
        owner, source_uri=row["source_uri"], title=row["title"], section_path=m.section_path
    )
    checks = [marks.checks[r] for r in m.repo_ids if r in marks.checks]
    note = mark_notes.hit_note([m], checks, owner=owner, mode=mode, draft_clears=False)
    out = marks_read.mark_out(marks, m, owner=owner, mode=mode)
    line, short = _escaped(
        [mark_notes.mark_line(location, note.lstrip()), mark_notes.short_line(location)]
    )
    sec = doc.sections.section(m.section_key) if doc.sections is not None else None
    return HookMarkRow(
        location=location,
        section=m.section,
        section_path=list(m.section_path),
        section_ordinal=sec.ordinal if sec is not None else 1,
        section_sha256=sec.text_hash if sec is not None else m.section_sha256,
        line=line,
        short_line=short,
        mark=out,
        checkout=_checkout(location, m, out.note),
    )


def _symbol_pairs(ans: CoveringAnswer, path: str) -> list[tuple[CoveringRowView, Candidate]]:
    """Each (row, anchor) pair that ties a row to a name in `path`: a symbol anchor, or a
    file anchor whose section cites names in the file."""
    return [
        (v, c)
        for v in ans.rows
        for c in v.candidates
        if c.path == path and (c.kind == "symbol" or (c.kind == "file" and c.cited_names))
    ]


def _anchored_section(v: CoveringRowView, symbol: str) -> AnchoredSection:
    o = v.out
    edit, short = _escaped(
        [
            mark_notes.edit_line(o.location, symbol, v.owner, v.write_mode),
            mark_notes.edit_line_short(o.location, symbol),
        ]
    )
    return AnchoredSection(
        namespace=o.namespace,
        source_uri=o.source_uri,
        section=o.section,
        location=o.location,
        section_path=o.section_path,
        ordinal=o.section_ordinal,
        text_owner=o.text_owner,
        mark=o.mark,
        write_mode=v.write_mode,
        edit_line=edit,
        edit_line_short=short,
    )


def _described(
    pairs: Sequence[tuple[CoveringRowView, Candidate]], defs: Sequence[Definition], path: str
) -> dict[str, list[CoveringRowView]]:
    """qualified name -> the rows that describe it, nearest first: a symbol anchor's own
    definition (none when its code is gone: the mark says so), and each name a file
    anchor's section cites that exactly one definition of the file answers."""
    by_qn = {d.qualified_name: d for d in defs}
    out: dict[str, list[CoveringRowView]] = defaultdict(list)
    seen: set[tuple[str, str, str, str]] = set()
    for v, c in pairs:
        if c.kind == "symbol":
            qns = [c.qualified_name] if c.qualified_name in by_qn else []
        else:
            matches = [
                [d.qualified_name for d in defs if anchor.names_symbol(n, d.qualified_name, path)]
                for n in c.cited_names
            ]
            qns = [m[0] for m in matches if len(m) == 1]
        for qn in qns:
            if (qn, *_row_key(v)) not in seen:
                seen.add((qn, *_row_key(v)))
                out[qn].append(v)
    return out


def _row_key(v: CoveringRowView) -> tuple[str, str, str]:
    return (v.out.namespace, v.out.source_uri, v.section_key)


async def _anchored_symbols(
    org: str, ans: CoveringAnswer, path: str
) -> tuple[list[AnchoredSymbol], AnchoredMoreOut | None]:
    """The symbols of `path` that the rows describe, in line order, each with its
    sections and their edit lines, cut to `ANCHORED_PAIRS_MAX` pairs. Their lines are the
    indexed head's, the version of `blob_sha`."""
    repo, pairs = ans.repo, _symbol_pairs(ans, path)
    if repo is None or not pairs:
        return [], None
    cns = repo.code_namespace
    qns = sorted({c.qualified_name for _, c in pairs if c.kind == "symbol"})
    names = sorted(
        {anchor.bare_name(n) for _, c in pairs if c.kind == "file" for n in c.cited_names}
    )
    defs, files = await asyncio.gather(
        memory_links.file_candidates(org, cns, path, qualified_names=qns, names=names),
        memory_links.indexed_files(org, cns, [path]),
    )
    described = _described(pairs, defs, path)
    file = files.get(path)
    by_qn = {d.qualified_name: d for d in defs}
    symbols: list[AnchoredSymbol] = []
    left = ANCHORED_PAIRS_MAX
    for qn in sorted(described, key=lambda q: (by_qn[q].start_line, q)):
        if left <= 0:
            break
        rows = described[qn][: min(SECTIONS_PER_SYMBOL_MAX, left)]
        left -= len(rows)
        d, symbol = by_qn[qn], anchor.local_name(qn, path)
        symbols.append(
            AnchoredSymbol(
                symbol=symbol,
                qualified_name=qn,
                name=anchor.bare_name(qn),
                start_line=d.start_line,
                end_line=d.end_line,
                blob_sha=file.blob_sha if file is not None else "",
                indexed_commit=file.indexed_commit if file is not None else "",
                sections=[_anchored_section(v, symbol) for v in rows],
            )
        )
    if not symbols:
        return [], None
    one, many = _escaped(
        [mark_notes.overflow_line(1, path, cns, edit=True), mark_notes.overflow_template(path, cns)]
    )
    return symbols, AnchoredMoreOut(one=one, many=many)


async def _repository_documents(org: str, repo: Repository) -> RepositoryDocumentsOut:
    """The notice of a repository whose Markdown files are not documents; whether the
    caller may turn them on is the gate `code.repo.set_documents` takes."""
    cns = repo.code_namespace
    can_enable = await authz.row_reach(org, cns, Role.ADMIN) is True
    return RepositoryDocumentsOut(
        repo=cns,
        repo_id=repo.repo_id,
        state="off",
        can_enable=can_enable,
        notice=mark_notes.documents_off_notice(cns, can_enable=can_enable),
        agent_note=mark_notes.DOCUMENTS_OFF_AGENT,
    )


async def _none() -> None:
    return None


async def _no_text() -> str:
    return ""


@dataclass(frozen=True)
class _Rows:
    """The covering rows the hook may print (at most `HOOK_ROWS_MAX`), with their lines."""

    views: list[CoveringRowView]
    lines: list[HookLines]
    text_at: int | None  # the row whose text is shown
    text: str  # its text; '' for none
    substituted: str  # the label above it when nearer rows are marked; ''


def _hook_row(
    v: CoveringRowView, h: HookLines, repo: Repository, *, text: str, label: str
) -> HookDocumentRow:
    local = _local_path(v, repo)
    return HookDocumentRow(
        **dict(v.out),
        line=h.line,
        short_line=h.short_line,
        text=text,
        substituted=label,
        author_kind=marks_domain.actor_kind(v.actor),
        source_class=v.source_class,
        pointer=h.pointer,
        note=h.note,
        checkout=_row_checkout(v, local),
        local_path=local,
    )


def _printed(h: HookLines, *, nearest: bool, text: str) -> list[str]:
    """A kept row's lines in the block: its line, the pointer of the nearest row when it
    shows no text, the text, then the note."""
    pointer = [h.pointer] if nearest and not text else []
    return [h.line, *pointer, *([text] if text else []), *([h.note] if h.note else [])]


def _marks_part(
    marks: Sequence[HookMarkRow], kept: int, repo: Repository, path: str
) -> tuple[list[HookMarkRow], str]:
    """The marks the budget kept and the line that names the others."""
    if kept == 0 or kept == len(marks):
        return list(marks[:kept]), ""
    uri = repo_documents.address(repo.repo_id, path)
    left = mark_notes.marks_overflow_line(len(marks) - kept, repo.code_namespace, uri)
    return list(marks[:kept]), escape_invisible(left)


def _rows_part(
    rows: _Rows, fit: Fit, repo: Repository, path: str, total: int
) -> tuple[list[HookDocumentRow], list[str], str]:
    """The rows the budget kept, their printed lines and the line that names the
    others."""
    out: list[HookDocumentRow] = []
    printed: list[str] = []
    for i in range(fit.rows_kept):
        v, h = rows.views[i], rows.lines[i]
        text, label = (rows.text, rows.substituted) if fit.text and i == rows.text_at else ("", "")
        out.append(_hook_row(v, h, repo, text=text, label=label))
        shown = "\n".join(x for x in (label, text) if x)
        printed += _printed(h, nearest=i == 0, text=shown)
    if not out or total <= fit.rows_kept:
        return out, printed, ""
    left = mark_notes.overflow_line(total - fit.rows_kept, path, repo.code_namespace, edit=False)
    return out, printed, escape_invisible(left)


def _assemble(
    rows: _Rows,
    marks: Sequence[HookMarkRow],
    repo: Repository,
    path: str,
    *,
    total: int,
    budget: int,
) -> HookDocuments:
    """The marks part then the documents part, as far as `budget` keeps them; the
    overflow lines and the branch sentence print outside it."""
    headers: dict[PieceKind, str] = {
        "mark": escape_invisible(mark_notes.marks_header(path)),
        "row": escape_invisible(mark_notes.documents_header(path)),
    }
    pieces = [Piece("mark", (m.line,)) for m in marks] + [
        Piece("row", (h.line, *([h.note] if h.note else []))) for h in rows.lines
    ]
    text = "\n".join(x for x in (rows.substituted, rows.text) if x)
    fit = fit_documents(
        headers=headers, pieces=pieces, text=text, text_row=rows.text_at, budget=budget
    )
    kept_marks, marks_more = _marks_part(marks, fit.marks_kept, repo, path)
    kept_rows, printed, more = _rows_part(rows, fit, repo, path, total)
    lines: list[str] = []
    if kept_marks:
        lines += [
            headers["mark"],
            *(m.line for m in kept_marks),
            *([marks_more] if marks_more else []),
        ]
    if kept_rows:
        lines += [headers["row"], *printed, *([more] if more else [])]
    marked_repository_row = any(
        v.owner.kind == "repository" and _code_mark(v) is not None
        for v in rows.views[: fit.rows_kept]
    )
    if kept_marks or marked_repository_row:
        lines.append(mark_notes.BRANCH_FIX_ONCE)
    rendered = "\n".join(lines)
    return HookDocuments(
        rows=kept_rows,
        header=headers["row"] if kept_rows else "",
        more=more,
        marks=kept_marks,
        marks_header=headers["mark"] if kept_marks else "",
        marks_more=marks_more,
        rendered=rendered,
        tokens=tokens(rendered) if rendered else 0,
        sections=tuple(_row_key(v) for v in rows.views[: fit.rows_kept]),
    )


async def hook_documents(
    *,
    org: str,
    session_namespace: str,
    repo: str,
    path: str,
    token_budget: int,
    client_host: str = "",
) -> HookDocuments:
    """The documents part of a read of `path` (from the root of `repo`): the covering rows
    the hook offers, the text of the nearest row whose text holds no section with a
    demoting mark when it fits `token_budget`, the open marks of a repository document
    read, the symbols sections describe in the file and, while the repository's Markdown
    files are not documents, its notice. An unknown or unreadable repository answers
    nothing. `client_host` is the coding-agent client asking ('' for an unknown one)."""
    ans = await covering_rows(
        org=org,
        session_namespace=session_namespace,
        repo=repo,
        path=path,
        for_hook=True,
        limit=CANDIDATES_MAX,
        client_host=client_host,
    )
    found = ans.repo
    if found is None:
        return HookDocuments()
    views = ans.rows[:HOOK_ROWS_MAX]
    lines = [_hook_lines(v) for v in views]
    text_at = next(
        (
            i
            for i, (v, h) in enumerate(zip(views, lines, strict=True))
            if not v.stale_text and fits_before_read(h.line + h.note, v.body_span, token_budget)
        ),
        None,
    )
    off = ans.checked is not None and ans.checked.documents_off
    (anchored, anchored_more), marks, text, repository_documents = await asyncio.gather(
        _anchored_symbols(org, ans, path),
        _document_marks(org, found, path),
        _section_text(org, views[text_at]) if text_at is not None else _no_text(),
        _repository_documents(org, found) if off else _none(),
    )
    label = ""
    if text and text_at is not None and any(v.stale_text for v in views[:text_at]):
        label = escape_invisible(mark_notes.hook_substituted(views[text_at].out.location))
    part = _assemble(
        _Rows(views, lines, text_at, text, label),
        marks,
        found,
        path,
        total=ans.total,
        budget=token_budget,
    )
    return replace(
        part,
        anchored=anchored,
        anchored_more=anchored_more,
        repository_documents=repository_documents,
    )


__all__ = [
    "CoveringAnswer",
    "CoveringRowView",
    "CoveringScope",
    "HookDocuments",
    "covering_rows",
    "covering_scope",
    "handle_knowledge_covering",
    "hook_documents",
]
