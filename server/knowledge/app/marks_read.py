"""What a page of documents' marks reads as to its reader.

`marks_for` reads in two dependent rounds of concurrent statements: the open marks and
the parse records first, then, from the repositories and code namespaces those name, the
sections that track code, whether the caller reads each repository, and each repository's
check state; the documents' edges to the documents they were built from, and for a get, a
search page or a history the live documents that replace them, are read and served beside
them (`links_read.page_served`), and a failed links read leaves the sources and replacers
out and the marks in. `served` turns what it read into the reader's view: it is the one
place that leaves out a repository's code details (places, names, lines, commits,
authors, check commits, lag, errors) for a caller who cannot read that repository, and it
runs no statement. `section_view` is what one search hit's section reads as, and
`section_view_by_key` what a section named by its key reads as.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from typing import Literal, cast

from server.auth.authz import CachedGate, row_reach
from server.auth.context import current_auth
from server.core.background import gather_or_cancel
from server.core.datetimes import as_aware_utc
from server.knowledge.api.models_anchors import (
    CheckStateOut,
    CloseOut,
    MarkOut,
    PartOut,
    PlaceOut,
    ReplacesOut,
    ServedCloseHow,
)
from server.knowledge.app import check_state, links_read
from server.knowledge.app.code_readers import CodeReaders, configured_repositories, display_names
from server.knowledge.app.links_read import NO_LINKS, ServedLinks
from server.knowledge.domain import document_links as link_rules
from server.knowledge.domain import mark_notes, marks
from server.knowledge.domain.anchor_check import CheckState, CheckStateName, NotCheckedReason
from server.knowledge.domain.mark_notes import (
    CheckView,
    ServedClose,
    ServedMark,
    ServedPart,
    ServedPlace,
    ServedReplacer,
    ServedSource,
    WriteMode,
)
from server.knowledge.domain.marks import Mark, Part, Place, parsed_at
from server.knowledge.domain.section_split import heading_start
from server.knowledge.domain.sections import DOCUMENT_KEY, DocSection, SectionLookup, from_record
from server.knowledge.domain.text_owner import TextOwner
from server.knowledge.store import document_anchors, document_marks, document_parses
from server.knowledge.store.document_marks import OpenRead
from server.knowledge.store.document_parses import SectionIndexRow
from server.memory.domain.use_guidance import CodeState, SourceState
from server.observability import degradations
from server.operations.base import Role

Key = tuple[str, str]  # (namespace, source_uri) of the stored row
HISTORY_MAX = 200  # not a setting: the episodes a document's history serves


@dataclass(frozen=True)
class SectionIndex:
    """A document's parse record as a read of marks needs it."""

    stamp: document_parses.TextStamp  # whether the record is current for the live row
    repo_ids: tuple[str, ...]
    # how the document names its repository (`frontmatter`, `tag`, `default`, `trunk`,
    # `none`) and the reference as written
    scope_via: str
    scope_ref: str
    sections: tuple[DocSection, ...]
    keys_by_path: Mapping[tuple[str, ...], frozenset[str]]
    # section key -> the keys of its ancestor sections whose own body is empty: their
    # marks apply to every section below them, as no hit is ever on them
    empty_ancestors: Mapping[str, frozenset[str]]

    @classmethod
    def of(cls, row: SectionIndexRow) -> SectionIndex:
        sections = tuple(from_record(row["sections"]))
        by_path: dict[tuple[str, ...], set[str]] = defaultdict(set)
        empty_above: dict[str, frozenset[str]] = {}
        open_heads: list[DocSection] = []  # the ancestors of the section being read
        for sec in sections:
            by_path[sec.path].add(sec.key)
            if not sec.path:  # the preamble is no heading's descendant
                continue
            while open_heads and open_heads[-1].depth >= sec.depth:
                open_heads.pop()
            if above := frozenset(a.key for a in open_heads if a.subtree_sha256):
                empty_above[sec.key] = above
            open_heads.append(sec)
        return cls(
            # `section_index` reads live records only
            stamp=document_parses.TextStamp(
                content_sha256=row["content_sha256"],
                doc_version=row["doc_version"],
                tombstoned_at=None,
            ),
            repo_ids=tuple(row["repo_ids"]),
            scope_via=row["scope_via"],
            scope_ref=row["scope_ref"],
            sections=sections,
            keys_by_path={p: frozenset(k) for p, k in by_path.items()},
            empty_ancestors=empty_above,
        )


@dataclass(frozen=True)
class AnchorView:
    """One section that tracks code: every tracking anchor of the section, aggregated."""

    section_key: str
    section_path: tuple[str, ...]
    repo_ids: tuple[str, ...]
    code_namespaces: tuple[str, ...]
    # what `marks.code_state_of` reads of an anchor: one row stands for the section's
    kind: str = "symbol"
    state: str = "fresh"
    tracks: int = 1
    muted_at: datetime | None = None


@dataclass(frozen=True)
class DocumentMarks:
    """What `marks_for` read of one document, before it is served."""

    key: Key
    index: SectionIndex | None  # None: no parse record yet
    marks: tuple[OpenRead, ...]
    tracking: tuple[AnchorView, ...]


@dataclass(frozen=True)
class PageMarks:
    """Everything `marks_for` read for a page; `served` reads nothing more."""

    org: str
    docs: dict[Key, DocumentMarks]
    code_reads: Mapping[str, bool]  # code namespace -> the caller reads it
    checks: Mapping[str, CheckState]  # repo id -> its check state
    names: Mapping[str, str]  # repo id -> its display name (trunk code namespace)
    owners: Mapping[str, str] = field(default_factory=dict)  # repo id -> owner/name
    links: ServedLinks = NO_LINKS  # their sources and replacers, as the caller may know of them


@dataclass(frozen=True)
class SectionView:
    """What one hit's section reads as."""

    code_state: CodeState
    marks: tuple[ServedMark, ...]  # the open marks that apply, the section's first
    checks: tuple[CheckView, ...]  # the repositories of its tracking anchors and code marks
    demotes: bool


EMPTY_VIEW = SectionView("not_applicable", (), (), False)


@dataclass(frozen=True)
class ServedDocumentMarks:
    """One document's marks as one reader is told them."""

    key: Key
    index: SectionIndex | None
    marks: tuple[ServedMark, ...]  # text order: the document level, then sections
    tracking: tuple[AnchorView, ...]
    checks: Mapping[str, CheckView]  # by repo id
    sources: tuple[ServedSource, ...] | None = ()  # its live edges' sources; None: unread
    replaced_by: ServedReplacer | None = None  # its replacer; read only when `marks_for` was asked
    replaces: tuple[ReplacesOut, ...] = ()  # read only when `marks_for` was asked

    @property
    def built_from(self) -> SourceState | None:
        """The state of the documents it was built from; None when built from none."""
        changed = [p.state for m in self.marks if m.cause == "source" for p in m.open_parts]
        return link_rules.built_from_state(changed, has_sources=bool(self.sources))

    def trusted(self, live_sha256: str, live_version: int) -> SectionIndex | None:
        """`index` when it is current for the live row, else None."""
        idx = self.index
        if idx is None or not document_parses.is_current(
            idx.stamp, content_sha256=live_sha256, version=live_version
        ):
            return None
        return idx


async def marks_for(
    org: str,
    docs: Sequence[Key],
    *,
    tracking: bool = True,
    history: bool = False,
    repos: Collection[str] = (),
    replaces: bool = False,
    replaced_by: bool = False,
) -> PageMarks:
    """The open marks, parse records, tracking sections, readability and check states of
    `docs`, in two dependent rounds of concurrent statements, and beside them what the
    reader may know of the documents' sources; `repos` adds repositories whose check state
    and readability are read with no document naming them. Without `tracking` (a get, an
    outline or a history, whose answer names no tracking section) round two reads only for
    the repositories the code marks name and `repos`; a page where nothing names a
    repository has no round two. With `history`, each document's marks are its episodes,
    open and closed, newest first, at most HISTORY_MAX + 1 (`with_history`), and its ended
    edges are read too; with `replaces`, the documents each replaces are read too; with
    `replaced_by` (a get, a search page, a history's `replaced` closes), the documents
    that replace them."""
    keys = sorted(set(docs))
    known = configured_repositories(org)
    names = display_names(known)
    owners = {rid: repo.name for rid, repo in known.items()}
    if not keys and not repos:
        return PageMarks(org, {}, {}, {}, names, owners)
    page, links = await asyncio.gather(
        _code_marks(org, keys, names, owners, repos, tracking=tracking, history=history),
        links_read.page_served(
            org, keys, include_ended=history, replaces=replaces, replaced_by=replaced_by
        ),
    )
    return replace(page, links=links)


async def _code_marks(
    org: str,
    keys: Sequence[Key],
    names: Mapping[str, str],
    owners: Mapping[str, str],
    repos: Collection[str],
    *,
    tracking: bool,
    history: bool,
) -> PageMarks:
    """`marks_for` without the sources: its two rounds."""
    reads = [
        document_marks.history_reads(org, ns, uri, limit=HISTORY_MAX + 1)
        for ns, uri in (keys if history else ())
    ]
    rows_m, rows_p, episodes = await asyncio.gather(
        document_marks.open_reads(org, keys),
        document_parses.section_index(org, keys),
        asyncio.gather(*reads),
    )
    if history:
        rows_m = {
            k: with_history(rows_m.get(k, []), ep) for k, ep in zip(keys, episodes, strict=True)
        }
    index = {k: SectionIndex.of(r) for k, r in rows_p.items()}
    scoped = [k for k in keys if k in index and index[k].repo_ids] if tracking else []
    code = [r.mark for rs in rows_m.values() for r in rs if r.mark.cause == "code"]
    repo_ids = {rid for k in scoped for rid in index[k].repo_ids} | set(repos)
    repo_ids.update(rid for m in code for rid in m.repo_ids)
    trunks = {names[rid] for rid in repo_ids if rid in names}
    marked = {cns for m in code for cns in m.code_namespaces if cns}
    tracked: Mapping[Key, Sequence[Mapping[str, object]]] = {}
    code_reads: Mapping[str, bool] = {}
    checks: Mapping[str, CheckState] = {}
    if repo_ids:  # each code namespace a mark names comes with its repository
        tracked, code_reads, checks = await asyncio.gather(
            document_anchors.tracking_of(org, sorted(trunks), scoped),
            CodeReaders(org).reads_many(trunks | marked),
            check_state.check_states(org, sorted(repo_ids)),
        )
    return PageMarks(
        org=org,
        docs={
            k: DocumentMarks(
                k,
                index.get(k),
                tuple(rows_m.get(k, ())),
                tuple(_anchor_view(r) for r in tracked.get(k, ())),
            )
            for k in keys
        },
        code_reads=code_reads,
        checks=checks,
        names=names,
        owners=owners,
    )


def with_history(open_reads: Sequence[OpenRead], episodes: Sequence[OpenRead]) -> list[OpenRead]:
    """A document's episodes as history serves them: an open one as the open table holds
    it, one history reads open while the open table holds another id for its section and
    cause (or none) closed `interrupted`, then any open mark the episodes did not reach."""
    held = {r.mark.mark_id: r for r in open_reads}
    out: list[OpenRead] = []
    for r in episodes:
        if not r.mark.open:
            out.append(r)
        elif r.mark.mark_id in held:
            out.append(held[r.mark.mark_id])
        else:
            m = marks.interrupted(r.mark)
            out.append(OpenRead(m, marks.worst_state(m), demotes=False, sorts_last=True))
    reached = {r.mark.mark_id for r in episodes}
    return out + [r for r in open_reads if r.mark.mark_id not in reached]


def _anchor_view(row: Mapping[str, object]) -> AnchorView:
    return AnchorView(
        section_key=str(row["section_key"]),
        section_path=tuple(cast(Sequence[str], row["section_path"])),
        repo_ids=tuple(r for r in cast(Sequence[str], row["repo_ids"]) if r),
        code_namespaces=tuple(c for c in cast(Sequence[str], row["code_namespaces"]) if c),
    )


def declared_label(index: SectionIndex | None, repo_id: str) -> str:
    """How a caller who cannot read `repo_id` is told of it: as the document names it (its
    `loom-repo:` value as written, its own `repo:<id>` tag, the namespace's default as the
    administrator wrote it); never the stored id of a repository the document does not
    name."""
    if index is None or repo_id not in index.repo_ids:
        return mark_notes.UNREADABLE_REPOSITORY
    if index.scope_via == "frontmatter" and index.scope_ref:
        return index.scope_ref
    if index.scope_via == "tag":
        return f"repo:{repo_id}"
    if index.scope_via == "default":
        return index.scope_ref or mark_notes.DEFAULT_REPOSITORY
    return mark_notes.UNREADABLE_REPOSITORY


def served(page: PageMarks) -> dict[Key, ServedDocumentMarks]:
    """Each document of `page` as its reader is told it. Runs no statement."""
    return {k: _served_document(page, d) for k, d in page.docs.items()}


def _reads(page: PageMarks, code_namespace: str) -> bool:
    return page.code_reads.get(code_namespace, False)  # a namespace not asked reads no


def _served_document(page: PageMarks, doc: DocumentMarks) -> ServedDocumentMarks:
    lookup = SectionLookup(doc.index.sections) if doc.index is not None else None
    order = {s.key: i for i, s in enumerate(doc.index.sections)} if doc.index else {}
    served_marks = sorted(
        (_served_mark(page, doc, lookup, r) for r in doc.marks),
        key=lambda m: marks.text_order(order, m),
    )
    named = {r for m in doc.marks if m.mark.cause == "code" for r in m.mark.repo_ids}
    named.update(r for a in doc.tracking for r in a.repo_ids)
    checks: dict[str, CheckView] = {}
    for rid, state in page.checks.items():
        if _reads(page, state.code_namespace):
            checks[rid] = _reader_view(page, state)
        elif rid in named:  # never one only the document's scope names
            label = declared_label(doc.index, rid)
            checks[rid] = check_view(state, label, readable=False)
    open_parts = marks.open_source_parts(r.mark for r in doc.marks)
    links = page.links
    sources = links.sources(doc.key, open_parts) if links.read else None
    return ServedDocumentMarks(
        doc.key,
        doc.index,
        tuple(served_marks),
        doc.tracking,
        checks,
        sources,
        links.replaced_by.get(doc.key),
        links.replaces.get(doc.key, ()),
    )


def _reader_view(page: PageMarks, state: CheckState) -> CheckView:
    rid = state.repo_id
    return check_view(state, page.names.get(rid, rid), readable=True, name=page.owners.get(rid, ""))


def check_view(state: CheckState, label: str, *, readable: bool, name: str = "") -> CheckView:
    """`state` as a note words it: `label` names the repository and `name` is its
    owner/name; a caller who cannot read it is told no commit, lag, error, documents
    switch, name, code namespace or indexed head."""
    return CheckView(
        repo_label=label,
        state=state.state,
        reason=state.reason,
        checked_commit=state.checked_commit if readable else "",
        lag_s=int(state.lag_s) if readable else 0,
        error=state.error if readable else "",
        documents_off=bool(state.documents_off) if readable else False,
        anchored=bool(state.anchored) if readable else False,
        repo_id=state.repo_id,
        readable=readable,
        name=name if readable else "",
        code_namespace=state.code_namespace if readable else "",
        indexed_head=state.indexed_head if readable else "",
    )


def page_checks(
    page: PageMarks, docs: Iterable[ServedDocumentMarks], repo_ids: Iterable[str]
) -> list[CheckView]:
    """The check views of `repo_ids`, by label: a reader's from `page`; for a repository
    the caller cannot read, the view of the first of `docs` that has one (one whose open
    code marks or tracking sections name it), else none."""
    served_docs = list(docs)
    views: list[CheckView] = []
    for rid in sorted(set(repo_ids)):
        state = page.checks.get(rid)
        if state is not None and _reads(page, state.code_namespace):
            views.append(_reader_view(page, state))
        elif view := next((d.checks[rid] for d in served_docs if rid in d.checks), None):
            views.append(view)
    return sorted(views, key=lambda v: (v.repo_label, v.repo_id))


def unknown_check(ref: str) -> CheckView:
    """The check view of a repository reference this server does not know or the caller
    cannot read, alike."""
    return CheckView(
        repo_label=ref,
        state="not_checked",
        reason="unknown",
        checked_commit="",
        lag_s=0,
        error="",
        documents_off=False,
        anchored=False,
        repo_id=ref,
        readable=False,
    )


def tracks_code_in(doc: ServedDocumentMarks) -> list[str]:
    """The repositories whose code the sections of `doc` track."""
    return sorted({rid for a in doc.tracking for rid in a.repo_ids})


def _place(p: Place | None) -> ServedPlace | None:
    if p is None:
        return None
    return ServedPlace(p["path"], p["name"], int(p["start_line"]), int(p["end_line"]))


def _close_of(page: PageMarks, p: Part, readable: bool) -> ServedClose | None:
    """How `p` closed; a `replaced` close with the document whose link closed it."""
    if p["closed_at"] is None:
        return None
    return ServedClose(
        at=parsed_at(p["closed_at"]),
        how=p["how"],
        by=p["by"],
        by_kind=p["by_kind"],
        by_channel=p["by_channel"],
        note=p["note"],
        revision=int(p["revision"]),
        commit=p["commit"] if readable else "",
        commit_author=p["commit_author"] if readable else "",
        replaced_by=page.links.replacer_of_edge.get(p["replaced_edge"]),
    )


def _served_part(page: PageMarks, p: Part, cause: str) -> ServedPart:
    """`p` as the caller may know of it: a code part through its repository, a source
    part through its source (one no longer available is confirmed without reading)."""
    source = page.links.of_part(p) if cause == "source" else None
    if source is not None:
        readable = source.readable or p["state"] == "gone"
    else:
        readable = _reads(page, p["code_namespace"])
    return ServedPart(
        key=p["key"],
        kind=p["kind"],
        channel=p["channel"],
        declared=p["declared"],
        declared_in=p["declared_in"],
        repo_id=p["repo_id"],
        code_namespace=p["code_namespace"] if readable else "",
        change_readable=readable,
        state=p["state"],
        # a decision's change is named only in its reader's scope, which this read does not
        # hold: no kind is served
        change_kind="" if cause == "decision" else p["change_kind"],
        open=p["closed_at"] is None,
        anchored_commit=p["anchored_commit"] if readable else "",
        first_commit=p["first_commit"] if readable else "",
        latest_commit=p["latest_commit"] if readable else "",
        latest_author=p["latest_author"] if readable else "",
        place=_place(p["place"]) if readable else None,
        was=_place(p["was"]) if readable else None,
        opened_at=parsed_at(p["opened_at"]),
        returned_at=parsed_at(p["returned_at"]) if p["returned_at"] else None,
        closed=_close_of(page, p, readable),
        source=source,
    )


def _served_mark(
    page: PageMarks, doc: DocumentMarks, lookup: SectionLookup | None, r: OpenRead
) -> ServedMark:
    m: Mark = r.mark
    index = doc.index
    parts = tuple(_served_part(page, p, m.cause) for p in m.parts)
    readable = all(p.change_readable for p in parts)
    labels = tuple(
        page.names[rid]
        if rid in page.names and _reads(page, page.names[rid])
        else declared_label(index, rid)
        for rid in m.repo_ids
    )
    open_changed = [p for p in parts if p.open and p.state == "changed"]
    return ServedMark(
        mark_id=m.mark_id,
        cause=m.cause,
        section_key=m.section_key,
        section=marks.section_address(m.section_key, m.section_path, lookup),
        section_path=m.section_path,
        repo_ids=m.repo_ids,
        code_namespaces=m.code_namespaces,
        repo_labels=labels,
        worst_state=r.worst_state,
        demotes=r.demotes,
        sorts_last=r.sorts_last,
        change_readable=readable,
        first_commit=m.first_commit if readable else "",
        latest_commit=m.latest_commit if readable else "",
        latest_commit_author=m.latest_commit_author if readable else "",
        section_sha256=m.section_sha256,
        opened_at=m.opened_at,
        changed_at=m.changed_at,
        parts=parts,
        body_label=(
            not r.demotes
            and bool(open_changed)
            and all(p.change_kind == "body" for p in open_changed)
        ),
        closed=_mark_close(m, parts),
        sources_total=page.links.sources_total(doc.key) if m.cause == "source" else 0,
    )


def _mark_close(m: Mark, parts: Sequence[ServedPart]) -> ServedClose | None:
    """How the closed `m` closed: as the last of its parts that closed with it (redacted
    as that part), else as the mark's row records it; None while it is open."""
    if m.open or m.closed_at is None:
        return None
    last = marks.iso(m.closed_at)
    for raw, served_part in zip(m.parts, parts, strict=True):
        if raw["closed_at"] == last and raw["how"] == m.closed_how and served_part.closed:
            return served_part.closed
    return ServedClose(
        at=m.closed_at,
        how=m.closed_how,
        by=m.closed_by,
        by_kind=marks.actor_kind(m.closed_by) if m.closed_by else "",
        by_channel=m.closed_channel,
        note="",
        revision=0,
        commit="",
        commit_author="",
    )


def section_view(
    doc: ServedDocumentMarks, section_path: Sequence[str], *, live_sha256: str, live_version: int
) -> SectionView:
    """What a hit on `section_path` of `doc` reads as (`_view_where`). The parse record
    decides which sections are the hit's only while it is current: every section on the
    path, as a hit names no ordinal, and their empty-bodied ancestors; otherwise the marks'
    stored paths do."""
    path = tuple(section_path)
    idx = doc.trusted(live_sha256, live_version)
    if idx is None:
        return _view_where(doc, lambda _key, stored: stored == path)
    here = idx.keys_by_path.get(path, frozenset())
    keys = here.union(*(idx.empty_ancestors.get(k, ()) for k in here))
    return _view_where(doc, lambda key, _stored: key in keys)


def section_view_by_key(
    doc: ServedDocumentMarks, section_key: str, *, live_sha256: str, live_version: int
) -> SectionView:
    """What the section `section_key` of `doc` reads as (`_view_where`), for a caller that
    knows the section: its own key, and its empty-bodied ancestors' while the parse record
    is current. The document level reads only its own."""
    idx = doc.trusted(live_sha256, live_version)
    up = idx.empty_ancestors.get(section_key, frozenset()) if idx else frozenset()
    return _view_where(doc, lambda key, _stored: key == section_key or key in up)


def _view_where(
    doc: ServedDocumentMarks, mine: Callable[[str, tuple[str, ...]], bool]
) -> SectionView:
    """The open marks that apply to the section `mine` accepts by key and stored path (its
    code marks, then the document level's), the check states of the repositories its
    tracking anchors and code marks name, its code state and whether it ranks lower."""
    sec_marks = [
        m
        for m in doc.marks
        if m.cause == "code"
        and m.section_key != DOCUMENT_KEY
        and mine(m.section_key, m.section_path)
    ]
    doc_marks = [m for m in doc.marks if m.section_key == DOCUMENT_KEY]
    applying = sec_marks + doc_marks
    anchors = [
        a
        for a in doc.tracking
        if a.section_key == DOCUMENT_KEY or mine(a.section_key, a.section_path)
    ]
    repos = {r for a in anchors for r in a.repo_ids}
    repos.update(r for m in applying if m.cause == "code" for r in m.repo_ids)
    checks = tuple(doc.checks[r] for r in sorted(repos) if r in doc.checks)
    states = [p.state for m in applying if m.cause == "code" for p in m.open_parts]
    code = marks.code_state_of(anchors, states, checked=all(c.state == "checked" for c in checks))
    return SectionView(code, tuple(applying), checks, any(m.demotes for m in applying))


def place_out(p: ServedPlace | None) -> PlaceOut | None:
    if p is None:
        return None
    return PlaceOut(path=p.path, name=p.name, start_line=p.start_line, end_line=p.end_line)


def _close_out(c: ServedClose | None) -> CloseOut | None:
    if c is None:
        return None
    return CloseOut(
        at=c.at,
        how=cast(ServedCloseHow, c.how),
        by=c.by,
        by_kind=cast(Literal["person", "agent", "worker", ""], c.by_kind),
        by_channel=c.by_channel,
        note=c.note,
        revision=c.revision,
        commit=c.commit,
        commit_author=c.commit_author,
        replaced_by=links_read.replaced_by_out(c.replaced_by),
    )


def part_out(p: ServedPart) -> PartOut:
    """A served part on the wire."""
    return PartOut(
        key=p.key,
        kind=cast(Literal["symbol", "file", "glob", "derived_from", "decision"], p.kind),
        channel=cast(Literal["frontmatter", "inline", "automatic", ""], p.channel),
        declared=p.declared,
        declared_in=p.declared_in,
        state=cast(marks.PartState, p.state),
        repo=p.repo_id,
        change_readable=p.change_readable,
        change_kind=cast(Literal["", "signature", "body"], p.change_kind),
        anchored_commit=p.anchored_commit,
        first_commit=p.first_commit,
        latest_commit=p.latest_commit,
        latest_author=p.latest_author,
        place=place_out(p.place),
        was=place_out(p.was),
        opened_at=p.opened_at,
        returned_at=p.returned_at,
        closed=_close_out(p.closed),
        source=links_read.source_out(p.source) if p.source is not None else None,
    )


def _check_of(doc: ServedDocumentMarks, m: ServedMark) -> CheckView | None:
    """The first repository of the mark that is not checked; None when all are."""
    views = [doc.checks[r] for r in m.repo_ids if r in doc.checks]
    return next((v for v in views if v.state != "checked"), None)


def mark_out(
    doc: ServedDocumentMarks,
    m: ServedMark,
    *,
    owner: TextOwner,
    mode: WriteMode,
    draft_clears: bool = False,
    line: int = 0,
) -> MarkOut:
    """One mark of `doc` on the wire: an open one with its note, trust class and, for a
    caller who cannot read its change, who can check it; a closed one (a history's) with
    how it closed and no note."""
    is_open = m.closed is None
    return MarkOut(
        mark_id=m.mark_id,
        cause=m.cause,
        section=m.section,
        section_path=list(m.section_path),
        state=cast(marks.PartState, m.worst_state),
        demotes=m.demotes,
        sorts_last=m.sorts_last,
        repos=sorted({p.repo_id for p in (m.open_parts if is_open else m.parts) if p.repo_id}),
        change_readable=m.change_readable,
        first_commit=m.first_commit,
        latest_commit=m.latest_commit,
        latest_commit_author=m.latest_commit_author,
        since=m.opened_at,
        changed_at=m.changed_at,
        section_sha256=m.section_sha256,
        parts=[part_out(p) for p in m.parts],
        note=mark_notes.mark_note(
            m, _check_of(doc, m), owner=owner, mode=mode, draft_clears=draft_clears
        )
        if is_open
        else "",
        trust=mark_notes.trust_class(m),
        cannot_check_note=mark_notes.cannot_check_note(m) if is_open else "",
        line=line,
        closed=_close_out(m.closed),
    )


def mark_outs(
    doc: ServedDocumentMarks,
    *,
    owner: TextOwner,
    mode: WriteMode,
    draft_clears: Callable[[ServedMark], bool] = lambda _m: False,
    lines: Mapping[str, int] | None = None,
) -> list[MarkOut]:
    """The marks of `doc` on the wire (`mark_out`), in its order. `lines` (knowledge.get
    only): section key -> its heading's line in the served text."""
    return [
        mark_out(
            doc,
            m,
            owner=owner,
            mode=mode,
            draft_clears=draft_clears(m),
            line=lines.get(m.section_key, 0) if lines is not None else 0,
        )
        for m in doc.marks
    ]


def check_out(view: CheckView) -> CheckStateOut:
    """A repository's check state on the wire, its reason and its line worded by
    `mark_notes`."""
    return CheckStateOut(
        repo=view.repo_id or view.repo_label,
        state=cast(CheckStateName, view.state),
        reason=cast(NotCheckedReason, view.reason),
        reason_text=mark_notes.reason_words(view.state, view.reason),
        name=view.name,
        code_namespace=view.code_namespace,
        checked_commit=view.checked_commit,
        indexed_head=view.indexed_head,
        lag_s=view.lag_s,
        error=view.error,
        documents_off=view.documents_off,
        note=mark_notes.check_line(view),
    )


def check_outs(views: Iterable[CheckView]) -> list[CheckStateOut]:
    """Check views on the wire (`check_out`), in order."""
    return [check_out(v) for v in views]


def section_lines(
    text: str, index: SectionIndex | None, *, hidden: Sequence[tuple[int, int]] = ()
) -> dict[str, int]:
    """section key -> the line its heading starts on in `text`, from the record `index`
    when it is current for `text` (`ServedDocumentMarks.trusted`); {} for None. The
    preamble's is line 1. `hidden`: the ranges of `text` the read left out
    (`hidden_text.Served.cuts`, in order): lines count the text served, and a heading
    inside one gets 0. One pass over `text`: the sections are in document order."""
    if index is None:
        return {}
    out: dict[str, int] = {}
    line, counted = 1, 0
    cuts = iter(hidden)
    cut = next(cuts, None)
    for sec in index.sections:
        if not sec.path:  # the preamble
            out[sec.key] = 1
            continue
        at = heading_start(text, sec.start)
        line += text.count("\n", counted, at)
        counted = at
        while cut is not None and cut[1] <= at:  # a cut wholly before the heading
            line -= text.count("\n", *cut)
            cut = next(cuts, None)
        out[sec.key] = 0 if cut is not None and cut[0] < at else line
    return out


# ---- Counts (knowledge.list, inspect, stewardship, the reminder) ----

REPO_NAMESPACES_MAX = 200  # not a setting: the namespaces a `repo` list reads


async def open_counts(org: str, namespace: str, uris: Sequence[str]) -> dict[str, int]:
    """source_uri -> the open marks of each of `uris` that has one: stewardship's read of
    the count, since another plane's app reads no store of this one. A failed read raises:
    the caller decides what a count it could not read does."""
    return await document_marks.open_counts(org, namespace, uris)


async def open_summary(org: str, namespace: str, now: datetime) -> tuple[int, int]:
    """How many marks are open in the namespace, and the whole days since the earliest
    opening of an open part that is not back to the text, as of `now` (0 when none)."""
    count, oldest = await document_marks.open_summary(org, namespace)
    if oldest is None:
        return count, 0
    return count, max((as_aware_utc(now) - as_aware_utc(oldest)).days, 0)


async def repo_namespaces(org: str, repo_id: str, *, op: str) -> list[str]:
    """The namespaces the caller reads that hold an open mark in `repo_id`, in order, at
    most REPO_NAMESPACES_MAX: candidates are read a page at a time and the unreadable ones
    dropped before the cap, so they never crowd out readable ones. A cut list is noted
    under `op`, the op reading them."""
    return await _readable_namespaces(
        org,
        repo_id,
        lambda after: document_marks.repo_namespaces_page(org, repo_id, after=after),
        op=op,
    )


async def event_namespaces(
    org: str, repo_id: str, *, first: date, last: date, op: str
) -> list[str]:
    """The namespaces the caller reads in which a code mark opened or closed in `repo_id`
    from `first` to `last` (UTC days), gated and capped as `repo_namespaces` does."""
    return await _readable_namespaces(
        org,
        repo_id,
        lambda after: document_marks.event_namespaces_page(
            org, repo_id, first=first, last=last, after=after
        ),
        op=op,
    )


class MarkNamespaces:
    """`repo_namespaces` and `event_namespaces` of each repository, kept once read: one
    knowledge.inspect asks for them from its flag precision and again from its repository
    totals. A read that fails keeps nothing."""

    def __init__(self, org: str, *, op: str) -> None:
        self.org = org
        self.op = op
        self._read: dict[tuple[str, date, date], tuple[list[str], list[str]]] = {}

    async def of(self, repo_id: str, *, first: date, last: date) -> tuple[list[str], list[str]]:
        """The namespaces the caller reads that hold an open mark in `repo_id`, and those
        in which a code mark opened or closed in it from `first` to `last` (UTC days)."""
        key = (repo_id, first, last)
        if key not in self._read:
            holding, active = await gather_or_cancel(
                repo_namespaces(self.org, repo_id, op=self.op),
                event_namespaces(self.org, repo_id, first=first, last=last, op=self.op),
            )
            self._read[key] = (holding, active)
        return self._read[key]


async def _readable_namespaces(
    org: str, repo_id: str, page_after: Callable[[str], Awaitable[list[str]]], *, op: str
) -> list[str]:
    """The namespaces the caller reads among the pages `page_after` reads (each after the
    last namespace of the one before), at most REPO_NAMESPACES_MAX; a cut list is noted
    under `op` with `repo_id`."""
    readable = _namespace_reader(org)
    found: list[str] = []
    after = ""
    while True:
        page = await page_after(after)
        found += [ns for ns in page if await readable(ns)]
        if len(found) > REPO_NAMESPACES_MAX:
            degradations.partial(op, "repo_namespaces_capped", repo_id)
            return found[:REPO_NAMESPACES_MAX]
        if len(page) < document_marks.NAMESPACES_PAGE:
            return found
        after = page[-1]


def _namespace_reader(org: str) -> Callable[[str], Awaitable[bool]]:
    """Whether the caller reads a namespace, through one cached gate for the token."""
    auth = current_auth()
    if auth is None:  # auth off: the gate's own rules, with no grant to cache
        return lambda ns: _reach(org, ns)
    gate = CachedGate(auth, org)
    return lambda ns: gate.admits(ns, Role.VIEWER)


async def _reach(org: str, namespace: str) -> bool:
    return bool(await row_reach(org, namespace, Role.VIEWER))
