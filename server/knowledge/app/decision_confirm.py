"""The decision half of a confirm: a document's decision parts closed after their reader
read the change behind them.

`marks_confirm.plan_confirm` hands over the entries that name a decision
(`seen_decision`) or the document's decision mark (`mark_id`), under the document's
claim, with its open decision mark. A `seen_decision` names a decision the caller must
read, checked before any part is looked up, so the answer never says whether the
document rests on a decision they cannot read; a `mark_id` closes the parts of the mark
whose decision the caller reads and leaves the others open. The version an entry names
must be the decision's version now: any other refuses the call 409 `decision_changed`.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING

from server.auth.authz import Role, row_reach
from server.core.ch import sequential_reads
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    PreconditionFailedError,
    ValidationError,
)
from server.knowledge.app.marks_confirm import ConfirmEntry, ConfirmResult
from server.knowledge.domain import marks
from server.knowledge.domain.decision_links import split_address
from server.knowledge.domain.document_links import READ_SLACK_S, edge_user
from server.knowledge.domain.mark_notes import refusal_text
from server.knowledge.domain.marks import Close, Mark, Part
from server.knowledge.store import document_links
from server.knowledge.store.document_links import RESTS_ON, LinkRow
from server.memory.app import decision_targets

if TYPE_CHECKING:
    from server.knowledge.store.documents import DocumentRow
    from server.memory.app.decision_targets import KeyState, Ref


@dataclass(frozen=True)
class DecisionConfirm:
    results: list[ConfirmResult]
    change: tuple[Mark, Mark] | None  # (before, after) of the decision mark
    edges: list[LinkRow]  # the confirmed parts' edges, moved on to the version now


def _refuse_sections(entries: Sequence[ConfirmEntry]) -> None:
    for e in entries:
        if e.section:
            text = refusal_text("confirm_section_not_document", index=e.index)
            raise ValidationError(text, reason="section_not_document", index=e.index)


def _cannot_read() -> AuthInsufficientError:
    # names no decision: the caller may not know the document rests on it
    return AuthInsufficientError(refusal_text("cannot_read_change"), reason="cannot_read_change")


async def _readable(org: str, refs: Iterable[Ref]) -> set[Ref]:
    """Those of `refs` the caller reads; 503 when a grant could not be read, so an
    unverifiable grant never leaves a part open while the confirm answers."""
    wanted = list(dict.fromkeys(refs))
    for ns in sorted({ns for ns, _ in wanted}):
        if await row_reach(org, ns, Role.VIEWER) is None:
            raise BackendUnavailableError("the grants of a decision's namespace could not be read")
    views = await decision_targets.reader_view(org, wanted) if wanted else {}
    return {r for r, v in views.items() if v.readable}


def _ref(address: str) -> Ref:
    ns, key = split_address(address)
    return ns, key


def _named(
    entries: Sequence[ConfirmEntry], mark: Mark | None, readable: set[Ref]
) -> dict[int, list[Part]]:
    """index -> the open parts each entry names ([]: not open): a `seen_decision` the part
    keyed by its address, a `mark_id` every open part of the mark the caller reads."""
    open_by_key = {p["key"]: p for p in marks.open_parts(mark)} if mark is not None else {}
    out: dict[int, list[Part]] = {}
    for e in entries:
        if e.seen_decision is not None:
            part = open_by_key.get(f"{e.seen_decision.namespace}/{e.seen_decision.key}")
            out[e.index] = [part] if part is not None else []
        elif mark is not None and mark.mark_id == e.mark_id:
            out[e.index] = [p for k, p in open_by_key.items() if _ref(k) in readable]
            if not out[e.index]:
                raise _cannot_read()
        else:
            out[e.index] = []
    return out


async def _states(org: str, refs: Iterable[Ref]) -> dict[Ref, KeyState]:
    by_ns: dict[str, list[str]] = {}
    for ns, key in refs:
        by_ns.setdefault(ns, []).append(key)
    out: dict[Ref, KeyState] = {}
    for ns, keys in sorted(by_ns.items()):
        found = await decision_targets.key_states(org, ns, keys)
        out |= {(ns, k): s for k, s in found.items()}
    return out


def _refuse_changed(
    entries: Sequence[ConfirmEntry],
    named: Mapping[int, list[Part]],
    states: Mapping[Ref, KeyState],
) -> None:
    """409 `decision_changed` for the first named part whose decision's version now is not
    the one its entry read (a `mark_id` entry read the part's `revision_now`)."""
    for e in entries:
        for p in named[e.index]:
            ns, key = _ref(p["key"])
            seen = e.seen_decision.version if e.seen_decision is not None else p["revision_now"]
            state = states.get((ns, key))
            now = state.ordinal if state is not None else 0
            if now != seen:
                text = refusal_text("decision_changed", key=key, version=seen, version_now=now)
                raise PreconditionFailedError(
                    text,
                    reason="decision_changed",
                    index=e.index,
                    namespace=ns,
                    key=key,
                    version_now=now,
                )


def _moved_on(edge: LinkRow, state: KeyState, close: Close) -> LinkRow:
    """The confirmed edge at the decision's version now, kept `deleted` for a decision
    that left."""
    return document_links.link_row(
        edge,
        actor=close.by,
        target_revision=state.ordinal,
        target_revision_now=state.ordinal,
        target_sha256=state.digest,
        target_user_id=edge_user(state),
        state="live" if state.live else "deleted",
        checked_at=close.at - timedelta(seconds=READ_SLACK_S),
    )


async def plan(
    doc: DocumentRow, entries: Sequence[ConfirmEntry], mark: Mark | None, *, close: Close
) -> DecisionConfirm:
    """What the decision `entries` of a confirm of the live `doc` write, `mark` being its
    open decision mark as read under its claim; raises before anything is written:
    422 `section_not_document` for an entry with a section, 403 `cannot_read_change` for a
    `seen_decision` the caller cannot read (or a `mark_id` whose every open part is one),
    503 when a grant or the decisions could not be read, 409 `decision_changed` (module
    doc). Each named part closes `confirmed` and its live rests_on edge takes the
    decision's version now, its digest and its owner."""
    _refuse_sections(entries)
    seen = [(e.seen_decision.namespace, e.seen_decision.key) for e in entries if e.seen_decision]
    asked = mark if mark is not None and any(e.mark_id == mark.mark_id for e in entries) else None
    parts = [_ref(p["key"]) for p in marks.open_parts(asked)] if asked is not None else []
    readable = await _readable(doc.org, [*seen, *parts])
    if any(r not in readable for r in seen):
        raise _cannot_read()
    named = _named(entries, mark, readable)
    closing = {p["key"] for ps in named.values() for p in ps}
    with sequential_reads():
        states = await _states(doc.org, map(_ref, sorted(closing)))
        edges = await document_links.of_documents(
            doc.org, [(doc.namespace, doc.source_uri)], kinds=RESTS_ON
        )
    _refuse_changed(entries, named, states)
    state = marks.worst_state(mark) if mark is not None else ""
    results = [
        ConfirmResult(e.index, "", mark.mark_id, "cleared", state=state)
        if mark is not None and named[e.index]
        else ConfirmResult(e.index, "", "", "not_open")
        for e in entries
    ]
    after = marks.close_parts(mark, closing, close) if mark is not None else None
    change = (mark, after) if mark is not None and after is not None else None
    # `states` holds the closing parts' decisions only
    moved = [
        _moved_on(edge, states[ref], close)
        for edge in edges
        if (ref := (edge["target_namespace"], edge["target_uri"])) in states
    ]
    return DecisionConfirm(results, change, moved)
