"""Confirm (FR-12c): a person or an agent says a marked section still holds after the
change of its code, and the section's mark closes `confirmed`.

`plan_confirm` runs under the document's claim, before any write of the call, and reads
only: it refuses an agent without a note, an entry that names more than one of
`seen_commit`, `seen_source`, `seen_decision` and `mark_id`, an address that names no
single section, a `seen_commit` that is no commit, and a caller who cannot read a
repository of a mark it names (403 naming none, 503 when the grant could not be read).
When the code of any listed mark changed again since the commit its entry names, the
plan is a conflict and nothing of the call is written: those entries answer `conflict`,
and the others whose mark would have closed answer `skipped`. Otherwise each listed mark
closes with the note, and its anchors are settled: one whose code moved or changed is
anchored again where the code is now, one whose code is missing or no longer resolves is
muted (until its declaration changes, which makes a new anchor). The entries that name a source or a
built-from mark go to `link_confirm`, those that name a decision or a decision mark to
`decision_confirm`, checked in the same plan. `apply` writes marks, then anchors and
edges, in one wave.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Literal

from server.auth.authz import Role, row_reach
from server.core.ch import sequential_reads
from server.core.errors import AuthInsufficientError, BackendUnavailableError, ValidationError
from server.knowledge.api.models_anchors import MarkRef, SeenDecision, SeenSource
from server.knowledge.app import link_confirm, link_effects, mark_refs
from server.knowledge.app.mark_writes import MarkWrites, WavePlan, write_wave
from server.knowledge.domain import hidden_text, marks
from server.knowledge.domain.anchor_rows import AnchorRow, anchor_row, version_after
from server.knowledge.domain.mark_notes import refusal_text
from server.knowledge.domain.marks import ClientChannel, Close, Mark, open_parts
from server.knowledge.domain.sections import DOCUMENT_KEY, DocSection, from_record, keyed
from server.knowledge.domain.sections import resolve_address as resolve_section
from server.knowledge.store import document_anchors, document_marks, document_parses
from server.knowledge.store.document_links import LinkRow
from server.knowledge.store.document_marks import DocIdentity
from server.knowledge.store.documents import DocumentRow

_SEEN = re.compile(r"[0-9a-fA-F]{7,40}")
_MUTED_STATES = frozenset({"missing", "unresolved"})


@dataclass(frozen=True)
class ConfirmEntry:
    index: int
    section: str
    seen_commit: str
    seen_source: SeenSource | None = None
    mark_id: str = ""
    seen_decision: SeenDecision | None = None

    def form(self, held: Mapping[str, Mark]) -> Literal["code", "source", "decision"]:
        """Which cause handles the entry: by its form, and a `mark_id` entry by the cause
        of the held open mark it names (`held`: mark id -> open mark; an unknown id goes
        to the source handling, which answers it `not_open`)."""
        if self.seen_decision is not None:
            return "decision"
        if self.mark_id:
            m = held.get(self.mark_id)
            return "decision" if m is not None and m.cause == "decision" else "source"
        return "source" if self.seen_source is not None else "code"


@dataclass(frozen=True)
class ConfirmResult:
    """What one entry did, in the order sent."""

    index: int
    section: str
    mark_id: str
    result: Literal["cleared", "conflict", "skipped", "not_open"]
    latest_commit: str = ""
    state: str = ""
    revision_now: int = 0  # a built-from conflict: the source's revision now (or last)
    deleted: bool = False


@dataclass(frozen=True)
class ConfirmPlan:
    """What a confirm writes: nothing on a conflict."""

    results: list[ConfirmResult]
    conflict: bool
    marks: MarkWrites = field(default_factory=MarkWrites)
    anchors: list[AnchorRow] = field(default_factory=list)
    # edges re-read at their live source, or moved on to a decision's version now
    links: list[LinkRow] = field(default_factory=list)
    cleared: list[MarkRef] = field(default_factory=list)  # the marks it closes
    still_open: list[MarkRef] = field(default_factory=list)  # the document's marks left open
    moved_on: str = ""  # on a conflict: the first conflicting entry's sentence


async def _sections(doc: DocumentRow) -> list[DocSection]:
    """The keyed sections of the live revision: its parse record's when that is current,
    else the text keyed from the record (the one rule a parse keys by)."""
    with sequential_reads():
        rec = (await document_parses.records(doc.org, doc.namespace, [doc.source_uri])).get(
            doc.source_uri
        )
    held = from_record(rec["sections"]) if rec is not None else []
    if document_parses.is_current(rec, content_sha256=doc.content_sha256, version=doc.version):
        return held
    return keyed(doc.source_uri, doc.content, held, shape=hidden_text.row_shape(doc))


def _refuse_combined(entries: Sequence[ConfirmEntry]) -> None:
    """422 for the first entry that names more than one of seen_commit, seen_source,
    seen_decision and mark_id: only one of them would be applied."""
    for e in entries:
        forms = (
            bool(e.seen_commit.strip()),
            e.seen_source is not None,
            e.seen_decision is not None,
            bool(e.mark_id),
        )
        if sum(forms) > 1:
            text = refusal_text("confirm_forms_combined", index=e.index)
            raise ValidationError(text, reason="forms_combined", index=e.index)


def _keys(
    doc: DocumentRow, entries: Sequence[ConfirmEntry], sections: Sequence[DocSection]
) -> list[str]:
    """The section key each entry names ('' for the document level); 422 for an address
    no single section has and for a `seen_commit` that is no commit, in entry order."""
    out: list[str] = []
    for e in entries:
        key = DOCUMENT_KEY
        if e.section:
            found = resolve_section(e.section, sections)
            if found is None:
                text = refusal_text(
                    "confirm_section_unknown", index=e.index, uri=doc.source_uri, section=e.section
                )
                raise ValidationError(text, reason="section_unknown", index=e.index)
            key = found.key
        if not _SEEN.fullmatch(e.seen_commit.strip()):
            text = refusal_text("confirm_seen_commit_required", index=e.index)
            raise ValidationError(text, reason="seen_commit_required", index=e.index)
        out.append(key)
    return out


async def _require_readers(org: str, listed: Sequence[Mark]) -> None:
    """403 `cannot_read_change` unless the caller reads every repository of the open parts
    of `listed`, naming none (an unknown repository answers as an unreadable one); 503
    when a grant could not be read."""
    cnss = sorted({p["code_namespace"] for m in listed for p in open_parts(m)})
    for cns in cnss:
        reach = await row_reach(org, cns, Role.VIEWER) if cns else False
        if reach is None:
            raise BackendUnavailableError("the grants of a repository could not be read")
        if not reach:
            raise AuthInsufficientError(
                refusal_text("cannot_read_change"), reason="cannot_read_change"
            )


def _result(e: ConfirmEntry, mark: Mark | None) -> ConfirmResult:
    if mark is None:
        return ConfirmResult(e.index, e.section, "", "not_open")
    state = marks.worst_state(mark)
    if latest := marks.confirm_conflict(mark, e.seen_commit):
        return ConfirmResult(e.index, e.section, mark.mark_id, "conflict", latest, state)
    return ConfirmResult(e.index, e.section, mark.mark_id, "cleared", "", state)


def _skipped(results: Sequence[ConfirmResult]) -> list[ConfirmResult]:
    """`results` of a conflicting plan, which writes nothing: an entry that would have
    cleared answers `skipped`."""
    return [replace(r, result="skipped") if r.result == "cleared" else r for r in results]


def settled_anchor(a: AnchorRow, *, actor: str, at: datetime) -> AnchorRow | None:
    """`a` once its section is confirmed: muted when its code is missing or no longer
    resolves, else anchored where the code is now (fresh, its baseline owed to nothing);
    None when `a` already holds that."""
    fields: dict[str, Any]
    if a["state"] in _MUTED_STATES:
        if a["muted_at"] is not None and not a["mark_id"]:
            return None
        fields = {"muted_at": at, "muted_by": actor, "mark_id": ""}
    else:
        fields = {
            "anchored_commit": a["checked_commit"],
            "anchored_path": a["path"],
            "anchored_name": a["qualified_name"],
            "anchored_hash": a["checked_hash"],
            "body_hash": a["checked_hash"],
            "sig_hash": a["checked_sig_hash"],
            "doc_blind_hash": a["checked_doc_blind_hash"],
            "own_hash": a["checked_own_hash"],
            "baseline_commit": "",
            "baseline_path": "",
            "baseline_name": "",
            "state": "fresh",
            "changed_since": "",
            "change_kind": "",
            "mark_id": "",
        }
        held: Mapping[str, Any] = a
        if all(held[k] == v for k, v in fields.items()):
            return None
    return anchor_row(a, version=version_after(a["version"], at), **fields)


async def _settled_anchors(
    doc: DocumentRow, closing: Sequence[Mark], *, actor: str, at: datetime
) -> list[AnchorRow]:
    """The new versions of the document's live anchors that `closing`'s open parts name."""
    parts = [p for m in closing for p in open_parts(m)]
    if not parts:
        return []
    keys = {p["key"] for p in parts}
    cnss = sorted({p["code_namespace"] for p in parts} | {""})
    with sequential_reads():
        found = await document_anchors.for_documents(
            doc.org, doc.namespace, [doc.source_uri], code_namespaces=cnss, with_tombstones=False
        )
    rows = [r for r in found.get(doc.source_uri, []) if r["anchor_key"] in keys]
    return [a for r in rows if (a := settled_anchor(r, actor=actor, at=at)) is not None]


def _closed(listed: Iterable[Mark], close: Close) -> list[tuple[Mark, Mark]]:
    """Each of `listed` with every open part closed by `close`."""
    out: list[tuple[Mark, Mark]] = []
    for m in listed:
        after = marks.close_parts(m, {p["key"] for p in open_parts(m)}, close)
        if after is not None:
            out.append((m, after))
    return out


def _code_moved_on(doc: DocumentRow, r: ConfirmResult) -> str:
    # the document level is named by its address
    section = r.section or doc.source_uri
    return refusal_text("confirm_moved_on", section=section, commit=r.latest_commit[:12])


def _source_result(r: link_confirm.SourceResult) -> ConfirmResult:
    return ConfirmResult(r.index, "", r.mark_id, r.result, "", r.state, r.revision_now, r.deleted)


async def plan_confirm(
    doc: DocumentRow,
    entries: Sequence[ConfirmEntry],
    *,
    note: str,
    actor: str,
    channel: ClientChannel,
    at: datetime,
) -> ConfirmPlan:
    """What confirming `entries` of the live `doc` as `actor` through `channel` writes,
    read under the document's claim; raises before anything is written (module doc)."""
    from server.knowledge.app import decision_confirm  # it plans with this module's entries

    kind = marks.actor_kind(actor)
    if kind != "person" and not note.strip():
        raise ValidationError(refusal_text("confirm_note_required"), reason="note_required")
    _refuse_combined(entries)
    page = (doc.namespace, doc.source_uri)
    with sequential_reads():
        held = (await document_marks.open_of_documents(doc.org, [page])).get(page, [])
    held_by_id = {m.mark_id: m for m in held}
    code = [e for e in entries if e.form(held_by_id) == "code"]
    built = [
        link_confirm.SourceEntry(e.index, e.section, e.seen_source, e.mark_id)
        for e in entries
        if e.form(held_by_id) == "source"
    ]
    decided = [e for e in entries if e.form(held_by_id) == "decision"]
    sections = await _sections(doc)
    keys = _keys(doc, code, sections)
    by_key = {m.section_key: m for m in held if m.cause == "code"}
    listed = {by_key[k].mark_id: by_key[k] for k in keys if k in by_key}
    await _require_readers(doc.org, list(listed.values()))
    close = Close(
        how="confirmed", by=actor, by_kind=kind, channel=channel, at=at, note=note.strip()
    )
    source_mark = next((m for m in held if m.cause == "source"), None)
    sources = (
        await link_confirm.confirm_sources(doc, built, source_mark, close=close) if built else None
    )
    decision_mark = next((m for m in held if m.cause == "decision"), None)
    decisions = (
        await decision_confirm.plan(doc, decided, decision_mark, close=close) if decided else None
    )
    code_results = [_result(e, by_key.get(k)) for e, k in zip(code, keys, strict=True)]
    results = sorted(
        [
            *code_results,
            *(_source_result(r) for r in (sources.results if sources else [])),
            *(decisions.results if decisions else []),
        ],
        key=lambda r: r.index,
    )
    known = {page: sources.edges} if sources else {}
    moved_on = {r.index: _code_moved_on(doc, r) for r in code_results if r.result == "conflict"}
    moved_on |= sources.moved_on if sources else {}
    if moved_on:
        _, still = mark_refs.settled(held, (), sections)
        [still] = await link_effects.named(doc.org, [(page, still)], known)
        return ConfirmPlan(
            _skipped(results), True, still_open=still, moved_on=moved_on[min(moved_on)]
        )
    code_changes = _closed(listed.values(), close)
    changes = [
        *code_changes,
        *([sources.change] if sources and sources.change else []),
        *([decisions.change] if decisions and decisions.change else []),
    ]
    writes = MarkWrites()
    identity = DocIdentity(doc.agent, doc.user_id, doc.session_id)
    for before, after in changes:
        writes.add(doc.org, identity, before=before, after=after, actor=actor)
    anchors = await _settled_anchors(doc, [b for b, _ in code_changes], actor=actor, at=at)
    cleared, still = mark_refs.settled(held, changes, sections)
    cleared, still = await link_effects.named(doc.org, [(page, cleared), (page, still)], known)
    links = [*(sources.reread if sources else []), *(decisions.edges if decisions else [])]
    return ConfirmPlan(results, False, writes, anchors, links, cleared, still)


async def apply(p: ConfirmPlan | None) -> None:
    """Write `p` (None: the call confirms nothing) under the document's claim: marks, then
    anchors with the write stamps of their repositories and the edges it re-read."""
    if p is None or p.conflict or not (p.marks or p.anchors or p.links):
        return
    touched = {(a["org"], a["code_namespace"]) for a in p.anchors if a["code_namespace"]}
    await write_wave(WavePlan(marks=p.marks, anchors=p.anchors, links=p.links, touched=touched))
