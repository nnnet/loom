"""A document's anchors as a read serves them to its caller.

Everyone is served each anchor's declaration, section, state and whether it tracks code.
Its code details (repository, path, name, lines, commits) go only to a caller who reads
the repository's trunk code namespace; anyone else gets them empty. A derived row (an
automatic anchor or a per-section row of a document-level file) goes only to a reader of
its repository: such a row exists only where automatic anchors are on. A warning's detail
that names code state (a commit) is likewise served only to a caller who reads every
repository of the document's scope, as are whether automatic anchors are on, what turned
them off and the bounds derived rows met: a repository's switches are its settings, so
anyone else is answered as for a scope that names no repository.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from typing import cast

from server.code.app.repo_scope import Repository, repositories_by_id
from server.code.domain.index.repo_documents import repo_path_of
from server.core.ch import own_write_reads
from server.knowledge.api.models_anchors import (
    AnchorOut,
    AnchorWarningOut,
    AutomaticOut,
    CoverageOnly,
    LinkWarningOut,
    MarkOut,
)
from server.knowledge.api.models_knowledge import KnowledgeOutlineOutput, _OutlineEntry
from server.knowledge.app.anchoring import decode_warnings, rules_now
from server.knowledge.app.code_readers import CodeReaders
from server.knowledge.domain import anchor_grammar as grammar
from server.knowledge.domain import hidden_text, mark_notes
from server.knowledge.domain.anchor_grammar import (
    PARSE_VERSION,
    AnchorWarning,
    RepoScope,
    ScopeVia,
)
from server.knowledge.domain.anchor_plan import derived
from server.knowledge.domain.anchor_rows import AnchorRow
from server.knowledge.domain.chunking import Chunk
from server.knowledge.domain.document_links import LinkWarning
from server.knowledge.domain.sections import (
    DOCUMENT_KEY,
    DocSection,
    SectionLookup,
    from_record,
    keyed,
)
from server.knowledge.store import document_anchors, document_parses
from server.knowledge.store.document_parses import PageParses, ParseRow
from server.knowledge.store.documents import DocumentRow

# the warnings whose detail is a commit of the scope's repositories
_CODE_STATE_DETAILS = frozenset({"glob_matches_nothing", "symbol_unresolved"})


def _derived_bound(w: AnchorWarning) -> bool:
    """A bound only derived rows meet: a section's automatic anchors, or the document's
    rows, past which only derived rows are left out."""
    return w.code == "limit_exceeded" and (
        w.channel == "automatic" or w.detail.startswith("anchor_rows:")
    )


def _coverage_only(row: AnchorRow, auto_seen: bool) -> CoverageOnly:
    """Why an anchor marks only when nothing matches: a glob, or a file anchor that
    follows no names, as its section cites none or automatic anchors are off there as
    the caller sees them (`auto_seen`)."""
    if row["kind"] == "glob":
        return "glob"
    if row["kind"] == "file" and not row["tracks"]:
        return "file_no_names" if auto_seen else "auto_off"
    return ""


def anchor_out(row: AnchorRow, where: SectionLookup, *, reader: bool, auto_seen: bool) -> AnchorOut:
    """One anchor row as served; its code details only to a `reader` of its repository."""
    out = AnchorOut.model_validate(
        {
            "anchor_key": row["anchor_key"],
            "section": where.address(row["section_key"]),
            "section_key": row["section_key"],
            "channel": row["channel"],
            "kind": row["kind"],
            "declared": row["declared"],
            "state": row["state"],
            "reason": row["reason"],
            "tracks": bool(row["tracks"]),
            "coverage_only": _coverage_only(row, auto_seen),
        }
    )
    if not reader:
        return out
    named = row["kind"] == "symbol" and row["qualified_name"] != "*"
    return out.model_copy(
        update={
            "code_details": True,
            "repo_id": row["repo_id"],
            "path": row["path"],
            "name": row["qualified_name"] if named else "",
            "start_line": int(row["start_line"]),
            "end_line": int(row["end_line"]),
            "anchored_commit": row["anchored_commit"],
            "checked_commit": row["checked_commit"],
        }
    )


def served(
    rows: Sequence[AnchorRow],
    where: SectionLookup,
    readable: Collection[str],
    *,
    auto_seen: bool,
    off_sections: Collection[str] = (),
) -> list[AnchorOut]:
    """The live `rows` as served to a caller who reads the code namespaces `readable` and
    sees automatic anchors on (`auto_seen`) outside the sections a marker turns them off
    in (`off_sections`, keys), each section named by `where`, in text order
    (`visible_in_text_order`)."""
    return [
        anchor_out(
            r,
            where,
            reader=r["code_namespace"] in readable,
            auto_seen=auto_seen and r["section_key"] not in off_sections,
        )
        for r in visible_in_text_order(rows, where, readable)
    ]


def visible_in_text_order(
    rows: Sequence[AnchorRow], where: SectionLookup, readable: Collection[str]
) -> list[AnchorRow]:
    """The live `rows` served to a caller who reads the code namespaces `readable` (no
    derived row of a repository they do not read), in text order of their sections, then
    by channel and declaration. The store's order (code namespace, path, name, a key
    hashing the document's address) would vary from one document to the next and tell a
    refused row's repository."""
    return sorted(
        (
            r
            for r in rows
            if r["tombstoned_at"] is None and (r["code_namespace"] in readable or not derived(r))
        ),
        key=lambda r: (where.start(r["section_key"]), r["channel"], r["declared"]),
    )


def warning_out(w: AnchorWarning) -> AnchorWarningOut:
    """`w` on the wire, with its sentence."""
    return AnchorWarningOut.model_validate(w.as_json() | {"text": mark_notes.warning_text(w)})


def link_warning_out(w: LinkWarning) -> LinkWarningOut:
    """A `replaces` or `supersedes` warning `w` on the wire, with its sentence."""
    return LinkWarningOut.model_validate(asdict(w) | {"message": mark_notes.link_warning_text(w)})


def _warning_served(w: AnchorWarning, *, reads_scope: bool) -> AnchorWarningOut:
    if reads_scope or w.code not in _CODE_STATE_DETAILS:
        return warning_out(w)
    # The sentence keeps the reason, which the anchor serves every reader, without the commit
    text = mark_notes.warning_text(w, with_commit=False)
    return AnchorWarningOut.model_validate(replace(w, detail="").as_json() | {"text": text})


def warnings_served(
    warnings: Sequence[AnchorWarning], *, reads_scope: bool
) -> list[AnchorWarningOut]:
    """`warnings` as served to a caller; `reads_scope`: one who reads every repository of
    the document's scope, who is also served the commits they name and the bounds
    derived rows met."""
    return [
        _warning_served(w, reads_scope=reads_scope)
        for w in warnings
        if reads_scope or not _derived_bound(w)
    ]


async def warning_counts(org: str, parsed: PageParses) -> PageParses:
    """`parsed` with each document's warning count as its outline serves the warnings to
    the caller: without the bounds derived rows met, unless they read every repository
    of the record's scope."""
    hidden = {
        key: (n, b.repo_ids)
        for key, b in parsed.bounds.items()
        if (n := sum(_derived_bound(AnchorWarning(**json.loads(w))) for w in b.warnings))
    }
    if not hidden:
        return parsed
    scopes = {key: _scope_repositories(org, ids) for key, (_, ids) in hidden.items()}
    readers = await CodeReaders(org).reads_many(
        {r.code_namespace for repos in scopes.values() for r in repos}
    )
    readable = {cns for cns, ok in readers.items() if ok}
    counts = dict(parsed.anchor_warnings)
    for key, (n, ids) in hidden.items():
        if not _reads_scope(scopes[key], ids, readable):
            counts[key] -= n
    return replace(parsed, anchor_warnings=counts)


def _reads_scope(
    repos: Sequence[Repository], repo_ids: Sequence[str], readable: Collection[str]
) -> bool:
    """Whether a caller who reads the code namespaces `readable` reads every repository of
    a scope (`repo_ids`, of which `repos` are the configured ones): a repository the
    registry lacks is one they do not read."""
    return (
        bool(repos)
        and len(repos) == len(repo_ids)
        and all(r.code_namespace in readable for r in repos)
    )


@dataclass(frozen=True)
class DocumentAnchors:
    """A live document's parse record and its live anchor rows; no record when its
    document has none, or only a deleted one's."""

    record: ParseRow | None = None
    rows: list[AnchorRow] = field(default_factory=list)


async def read(doc: DocumentRow) -> DocumentAnchors:
    """The parse record of `doc` and its live anchors, in the repositories the record
    names and in none."""
    org, ns, uri = doc.org, doc.namespace, doc.source_uri
    with own_write_reads():  # a document written a call ago
        rec = (await document_parses.records(org, ns, [uri])).get(uri)
        if rec is None or rec["tombstoned_at"] is not None:
            return DocumentAnchors()
        cns = {""} | {r.code_namespace for r in _scope_repositories(org, rec["repo_ids"])}
        found = await document_anchors.for_documents(
            org, ns, [uri], code_namespaces=sorted(cns), with_tombstones=False
        )
    return DocumentAnchors(rec, found.get(uri, []))


async def documents_served(
    org: str, namespace: str, uris: Sequence[str]
) -> dict[str, list[AnchorOut]]:
    """The live anchors of each of `uris` that has a live parse record, served to the
    caller as `outline` serves one document's, with automatic anchors on where its record
    stored them on: no text is read for a marker that turns a section off."""
    records = await document_parses.records(org, namespace, list(uris))
    live = {uri: rec for uri, rec in records.items() if rec["tombstoned_at"] is None}
    if not live:
        return {}
    scopes = {uri: _scope_repositories(org, rec["repo_ids"]) for uri, rec in live.items()}
    trunks = {r.code_namespace for repos in scopes.values() for r in repos}
    found = await document_anchors.for_documents(
        org, namespace, list(live), code_namespaces=sorted({""} | trunks), with_tombstones=False
    )
    rows = [r for uri in live for r in found.get(uri, [])]
    readers = await CodeReaders(org).reads_many({r["code_namespace"] for r in rows} | trunks)
    readable = {cns for cns, ok in readers.items() if ok}
    return {
        uri: served(
            found.get(uri, []),
            SectionLookup(from_record(rec["sections"])),
            readable,
            auto_seen=_reads_scope(scopes[uri], rec["repo_ids"], readable)
            and rec["auto_anchors"] == 1,
        )
        for uri, rec in live.items()
    }


def _scope_repositories(org: str, repo_ids: Sequence[str]) -> list[Repository]:
    """The configured repositories among `repo_ids`; the registry is not read for none."""
    if not repo_ids:
        return []
    by_id = repositories_by_id(org)
    return [by_id[rid] for rid in repo_ids if rid in by_id]


def _entry_sections(
    entries: Sequence[_OutlineEntry], chunks: Mapping[int, Chunk], where: SectionLookup
) -> list[DocSection | None]:
    """The record section each outline entry is: the heading section whose span holds the
    entry's first chunk, when its path is the entry's."""
    out: list[DocSection | None] = []
    for e in entries:
        first = chunks.get(e.chunk_idxs[0]) if e.chunk_idxs else None
        hit = where.at(first.char_start) if first is not None else None
        out.append(hit if hit is not None and list(hit.path) == e.path else None)
    return out


async def outline(
    output: KnowledgeOutlineOutput,
    doc: DocumentRow,
    chunks: Sequence[Chunk],
    found: DocumentAnchors,
    marks: Sequence[tuple[str, MarkOut]] = (),
) -> KnowledgeOutlineOutput:
    """`output` with the anchors of `doc`: each entry's section, anchors and open code
    mark, and the document's other anchors, marks, warnings and scope, as served to the
    caller. `marks`: the document's open marks as served, each with its section key.
    `automatic` goes only to a reader of every scope repository; each anchor's `tracks`
    goes to everyone with its state, though a file anchor tracks names only where
    automatic anchors are on."""
    rec = found.record
    if rec is None:
        return output
    sections = from_record(rec["sections"])
    where = SectionLookup(sections)
    repos = _scope_repositories(doc.org, rec["repo_ids"])
    readers = await CodeReaders(doc.org).reads_many(
        {r["code_namespace"] for r in found.rows} | {r.code_namespace for r in repos}
    )
    readable = {cns for cns, ok in readers.items() if ok}
    reads_scope = _reads_scope(repos, rec["repo_ids"], readable)
    current = document_parses.is_current(
        rec, content_sha256=doc.content_sha256, version=doc.version
    )
    automatic: AutomaticOut | None = None
    off: frozenset[str] = frozenset()
    if reads_scope:
        automatic, off = await _automatic(doc, rec, sections, current=current)
    on = automatic is not None and automatic.allowed
    anchors = served(found.rows, where, readable, auto_seen=on, off_sections=off)
    by_section: dict[str, list[AnchorOut]] = defaultdict(list)
    for a in anchors:
        by_section[a.section_key].append(a)
    placed = _entry_sections(output.sections, {c.idx: c for c in chunks}, where)
    placed_keys = {s.key for s in placed if s is not None}
    # an entry carries its section's code mark; the document level's, a built-from mark
    # and a mark of a section no entry lists go with the document
    marked = {
        k: m for k, m in marks if m.cause == "code" and k in placed_keys and k != DOCUMENT_KEY
    }
    entries = [
        e
        if s is None
        else e.model_copy(
            update={
                "section_key": s.key,
                "address": where.address(s.key),
                "section_sha256": s.text_hash,
                "anchors": by_section.get(s.key, []),
                "mark": marked.get(s.key),
            }
        )
        for e, s in zip(output.sections, placed, strict=True)
    ]
    return output.model_copy(
        update={
            "sections": entries,
            "document_anchors": [a for a in anchors if a.section_key not in placed_keys],
            "document_marks": [m for k, m in marks if marked.get(k) is not m],
            "anchor_warnings": warnings_served(
                decode_warnings(rec["anchor_warnings"]), reads_scope=reads_scope
            ),
            "scope_via": rec["scope_via"],
            "repositories": [r.name for r in repos if r.code_namespace in readable],
            "anchors_current": current and rec["parse_version"] >= PARSE_VERSION,
            "automatic": automatic,
        }
    )


async def _automatic(
    doc: DocumentRow, rec: ParseRow, sections: Sequence[DocSection], *, current: bool
) -> tuple[AutomaticOut, frozenset[str]]:
    """Whether the document's automatic anchors are on under the rules now, the first
    switch that turned them off, and the sections a marker in the text now turns off,
    with their keys: the record's sections, split from the text again when the record
    trails it. A marker above the first heading turns off the whole document."""
    fm = rec["fm_auto_anchors"]
    policy = grammar.auto_policy(
        scope=RepoScope(tuple(rec["repo_ids"]), cast(ScopeVia, rec["scope_via"]), rec["scope_ref"]),
        source_uri=doc.source_uri,
        repo_path=repo_path_of(doc.source_uri, doc.tags),
        rules=await rules_now(doc.org, doc.namespace, rec["repo_ids"]),
        document_flag_off=bool(doc.auto_anchors_off),
        frontmatter=None if fm < 0 else bool(fm),
    )
    seen = hidden_text.row_shape(doc)
    if not current:
        sections = keyed(doc.source_uri, doc.content, sections, shape=seen)
    where = SectionLookup(sections)
    off = grammar.auto_off_sections(seen, sections)
    automatic = AutomaticOut(
        allowed=policy.allowed and DOCUMENT_KEY not in off,
        off_by=policy.off_by,
        excluded_by=policy.excluded_by,
        off_sections=sorted(where.address(k) for k in off),
    )
    return automatic, off
