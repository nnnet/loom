"""What a watched edge write settles: `memory.link` and `decision.record`.

Before such a write, one read takes the stored `depends_on` and `derived_from` edges out
of the dependent key and, beside it, one the versions of the dependent key and of the
upstream keys (`upstream.read_keys`). Each live row at the dependent key with an open
note on an edge the call writes again is what the write settles (`notes_settled`): the
edge's new write time moves every such row's reference time past the change. The
upstream keys' rows say whether an edge points at a key with no live row
(`upstream_not_live`, with the live row that replaced it) or with no history at all
(`upstream_unknown`).

A re-affirm writes the stored edge again with a new write time and nothing else changed,
so the edge keeps naming who declared the dependency. A re-point (`successor_key`) first
writes the edge to the replacement the caller named, then removes the edge to the old key
only when no live row remains there and the dependent rests on every replacement; else it
re-affirms the old edge. The plan lists the edge rows in that order, and the handler
writes them.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, cast

from server.core.datetimes import naive_utc_now
from server.core.errors import NotFoundError, PreconditionFailedError, ValidationError
from server.core.hashing import sha256_value
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import ReadFilters
from server.memory.api.models_graph import KeptOldEdge, MemoryLinkOutput
from server.memory.api.models_upstream import (
    ChangeKind,
    NotLive,
    Relation,
    SettledNote,
    SettledRow,
    SuccessorRef,
)
from server.memory.app import upstream
from server.memory.domain.upstream import (
    WATCHED,
    Note,
    SameClaims,
    Successor,
    Version,
    alive,
    counted,
    version_ref,
    watches_upstream,
)
from server.memory.store import operator_edges
from server.memory.store.past_time import version_rows

# One edge out of the dependent key, as `(to_key, relation)`.
EdgeKey = tuple[str, str]


def refuse_fields(
    *, reaffirm: bool, tombstone: bool, to_key: str, successor_key: str | None
) -> None:
    """The `memory.link` refusals no read is needed for."""
    if reaffirm and tombstone:
        raise ValidationError(
            "reaffirm writes a live edge again; send tombstone without reaffirm to remove it",
            reason="field_not_allowed",
            field="tombstone",
        )
    if successor_key is not None and not reaffirm:
        raise ValidationError(
            "successor_key is read only with reaffirm: true",
            reason="field_not_allowed",
            field="successor_key",
        )
    if successor_key == to_key:
        raise ValidationError(
            "the successor is at the same key; send reaffirm without successor_key",
            reason="field_invalid",
            field="successor_key",
        )


def _watched_hint(relations: Sequence[str]) -> str:
    joins = " and ".join(f"a {r} edge" for r in relations)
    sends = " or ".join(f"relation={r}" for r in relations)
    return f"{joins} {'joins' if len(relations) == 1 else 'join'} these keys; send {sends}"


def _no_note(relations: Sequence[str]) -> ValidationError:
    message = (
        "this edge raises no note: only depends_on and derived_from edges, other than a "
        "run reflection's, are watched"
    )
    if relations:
        message += f"; {_watched_hint(relations)}"
    return ValidationError(message, reason="edge_raises_no_note", watched_relations=list(relations))


@dataclass(frozen=True, slots=True)
class KeyRows:
    """The rows at an upstream key: whether the key has memory history, whether a row is
    live now, and the successor ids its departed rows name, newest departure first."""

    written: bool
    live: bool
    replaced: tuple[str, ...]


def key_rows(read: upstream.KeysRead, key: str, now: datetime) -> KeyRows:
    """`key`'s rows in `read`. Under the Postgres authority a row whose head the
    ClickHouse history does not hold yet (a first write answers at its commit, before
    its publication) counts as written and live (`upstream.live_identities`): such a key is
    never called unknown, and an edge to it is never removed."""
    versions = read.versions.get(key, [])
    heads: dict[str, Version] = {}
    for v in versions:
        if v.memory_id not in heads or v.version > heads[v.memory_id].version:
            heads[v.memory_id] = v
    departed = sorted(
        (v for v in heads.values() if not alive(v, now)), key=lambda v: v.version, reverse=True
    )
    named = (v.superseded_by or v.duplicate_of for v in departed)
    live = bool(upstream.live_identities(read, key, now))
    return KeyRows(
        written=bool(versions) or live,
        live=live,
        replaced=tuple(dict.fromkeys(i for i in named if i)),
    )


async def live_successors(
    org: str, namespace: str, ids: Sequence[str], *, scope: ReadFilters, now: datetime
) -> list[Successor]:
    """The live rows the supersession chains from `ids` end in, in `ids`' order, each
    once."""
    chains = await upstream.successor_chains(org, namespace, ids, scope=scope, now=now)
    found = (chains.get(i, (None, None))[0] for i in ids)
    return list(dict.fromkeys(s for s in found if s is not None))


def not_live(key: str, rows: KeyRows, successors: Sequence[Successor]) -> NotLive | None:
    """`key` as `upstream_not_live` names it: written, with no live row."""
    if not rows.written or rows.live:
        return None
    return NotLive(key=key, successor_key=successors[0].memory_key if successors else None)


def settled_notes(notes: Iterable[Note]) -> list[SettledNote]:
    """The notes a write cleared, as its answer lists them: one entry per edge and change
    (each note's newest), with every row it was cleared on."""
    grouped: dict[tuple[str, str, ChangeKind, datetime], list[SettledRow]] = {}
    seen: set[tuple[tuple[str, str, str, str], str, str]] = set()
    for n in notes:
        once = (n.dependent.identity, n.edge.to_key, n.edge.relation)
        if not n.changes or once in seen:
            continue
        seen.add(once)
        c = max(n.changes, key=lambda c: c.changed_at)
        d = n.dependent
        grouped.setdefault((n.edge.to_key, n.edge.relation, c.kind, c.changed_at), []).append(
            SettledRow(
                memory_id=d.memory_id, agent=d.agent, user_id=d.user_id, session_id=d.session_id
            )
        )
    return [
        SettledNote(
            upstream_key=to_key,
            relation=cast(Relation, relation),
            change=kind,
            changed_at=at,
            rows=rows,
        )
        for (to_key, relation, kind, at), rows in grouped.items()
    ]


async def _open_notes(
    org: str,
    namespace: str,
    key: str,
    stored: Sequence[dict[str, Any]],
    read: upstream.KeysRead,
    *,
    scope: ReadFilters,
    op: str,
) -> dict[upstream.RowRef, upstream.RowNotes]:
    """Each live row at `key` with its notes on the counted edges among `stored`."""
    edges = [e for e in map(operator_edges.as_edge, stored) if counted(e)]
    if not edges:
        return {}
    return await upstream.rows_notes(org, namespace, key, edges, read, scope=scope, op=op)


# --- memory.link -----------------------------------------------------------------------


@dataclass
class LinkPlan:
    """The edge rows a watched `memory.link` writes, in order, and the fields of the
    same names it answers beside the edge it echoes (`MemoryLinkOutput`)."""

    writes: list[dict[str, Any]]
    watches_upstream: bool = True
    # A re-affirm answers the stored edge's confidence; None keeps the call's.
    confidence: float | None = None
    repointed_to: str | None = None
    kept_old_edge: KeptOldEdge | None = None
    notes_settled: list[SettledNote] = field(default_factory=list)
    upstream_not_live: list[NotLive] = field(default_factory=list)
    upstream_unknown: bool = False

    def answer(self, out: MemoryLinkOutput) -> MemoryLinkOutput:
        """`out`, the echo of the call's edge, with what the plan answers."""
        answer = out.model_copy()
        answer.watches_upstream = self.watches_upstream
        if self.confidence is not None:
            answer.confidence = self.confidence
        answer.repointed_to = self.repointed_to
        answer.kept_old_edge = self.kept_old_edge
        answer.notes_settled = self.notes_settled
        answer.upstream_not_live = self.upstream_not_live
        answer.upstream_unknown = self.upstream_unknown
        return answer


def _copied(
    stored: dict[str, Any], row: dict[str, Any], to_key: str, *, tombstone: bool = False
) -> dict[str, Any]:
    """The stored edge written again to `to_key` with a new write time, as a tombstone when
    `tombstone`, its other fields and its declaring author kept."""
    now = naive_utc_now()
    # In the column order `ops.edge_row` writes: the stored columns are read in it.
    return {
        "org": row["org"],
        "namespace": row["namespace"],
        **stored,
        "to_key": to_key,
        "created_at": now,
        "tombstoned_at": now if tombstone else None,
    }


async def plan_link(row: dict[str, Any], *, reaffirm: bool, successor_key: str | None) -> LinkPlan:
    """What a `memory.link` of a watched relation, or a re-affirm, writes and answers: the
    caller's edge `row` as it stands, or under `reaffirm` the stored edge copied. Raises
    the refusals that need the stored edges."""
    org, namespace = row["org"], row["namespace"]
    from_key, to_key, relation = row["from_key"], row["to_key"], row["relation"]
    if reaffirm and relation not in WATCHED:
        stored_rows = await operator_edges.watched_edge_rows(org, namespace, from_key)
        raise _no_note(_live_relations(_by_edge(stored_rows), to_key))
    scope = request_scope()
    keys = [from_key, to_key, *([successor_key] if successor_key else [])]
    stored_rows, read = await asyncio.gather(
        operator_edges.watched_edge_rows(org, namespace, from_key),
        upstream.read_keys(org, namespace, keys, scope=scope),
    )
    stored = _by_edge(stored_rows)
    current = stored.get((to_key, relation))
    if current is not None and current["tombstoned_at"] is not None:
        current = None
    if reaffirm and current is None:
        return _missing_edge(stored, row, successor_key)
    if reaffirm and current and not watches_upstream(relation, from_key, str(current["run_id"])):
        raise _no_note([])
    notes = await _open_notes(
        org, namespace, from_key, [current] if current else [], read, scope=scope, op="memory.link"
    )
    now = datetime.now(UTC)
    to_rows = key_rows(read, to_key, now)
    plan = await _writes(row, current if reaffirm else None, stored, successor_key, to_rows, now)
    plan.notes_settled = settled_notes(n for rn in notes.values() for n in rn.notes)
    if plan.writes[-1]["tombstoned_at"] is None:
        await _upstream_state(plan, org, namespace, to_key, to_rows, scope, now)
    return plan


async def _writes(
    row: dict[str, Any],
    stored_edge: dict[str, Any] | None,
    stored: Mapping[EdgeKey, dict[str, Any]],
    successor_key: str | None,
    to_rows: KeyRows,
    now: datetime,
) -> LinkPlan:
    """The rows written: the caller's edge, or, re-affirming `stored_edge`, that edge again
    or moved to `successor_key`."""
    if stored_edge is None:
        return LinkPlan([row], watches_upstream=row["tombstoned_at"] is None)
    if successor_key is None:
        return LinkPlan(
            [_copied(stored_edge, row, row["to_key"])], confidence=_confidence(stored_edge)
        )
    return await _repoint(row, stored_edge, stored, successor_key, to_rows, now)


def _by_edge(rows: Iterable[dict[str, Any]]) -> dict[EdgeKey, dict[str, Any]]:
    return {(str(r["to_key"]), str(r["relation"])): r for r in rows}


def _live_relations(stored: Mapping[EdgeKey, dict[str, Any]], to_key: str) -> list[str]:
    """The watched relations of the live edges from the dependent key to `to_key`."""
    return sorted(r for (t, r), e in stored.items() if t == to_key and e["tombstoned_at"] is None)


def _confidence(stored: dict[str, Any]) -> float:
    """A stored edge's confidence. The column is a Float32: rounded as the edge reads
    round it (`evidence_reads`)."""
    return round(float(stored["confidence"]), 4)


def _missing_edge(
    stored: Mapping[EdgeKey, dict[str, Any]], row: dict[str, Any], successor_key: str | None
) -> LinkPlan:
    """A re-affirm with no live edge to re-write: a re-point whose answer was lost (the
    old edge tombstoned, the edge to the successor live) answers as it did, writing
    nothing; anything else is a 404 that names the watched relations joining the keys."""
    to_key, relation = row["to_key"], row["relation"]
    old = stored.get((to_key, relation))
    new = stored.get((successor_key, relation)) if successor_key else None
    if old is not None and new is not None and new["tombstoned_at"] is None:
        return LinkPlan([], confidence=_confidence(new), repointed_to=successor_key)
    others = [r for r in _live_relations(stored, to_key) if r != relation]
    message = (
        f"no live {relation} edge from {row['from_key']!r} to {to_key!r}; reaffirm writes a "
        "live edge again and never creates one"
    )
    if others:
        message = f"{message}: {_watched_hint(others)}"
    raise NotFoundError(message, watched_relations=others)


async def _repoint(
    row: dict[str, Any],
    current: dict[str, Any],
    stored: Mapping[EdgeKey, dict[str, Any]],
    successor_key: str,
    to_rows: KeyRows,
    now: datetime,
) -> LinkPlan:
    """The edge moved to the successor the caller named: written there first, unless the
    dependent rests on it already; then the old edge removed when no live row remains at
    the old key and every replacement is rested on, else re-affirmed."""
    to_key, relation = row["to_key"], row["relation"]
    successors = await live_successors(
        row["org"], row["namespace"], to_rows.replaced, scope=request_scope(), now=now
    )
    keys = {s.memory_key for s in successors}
    if successor_key not in keys:
        raise _successor_refusal(successors)
    resting = {t for (t, r), e in stored.items() if r == relation and e["tombstoned_at"] is None}
    writes = [] if successor_key in resting else [_copied(current, row, successor_key)]
    others = sorted(keys - resting - {successor_key, to_key})
    plan = LinkPlan(writes, confidence=_confidence(current), repointed_to=successor_key)
    if not to_rows.live and not others:
        plan.writes.append(_copied(current, row, to_key, tombstone=True))
        return plan
    plan.kept_old_edge = KeptOldEdge(
        reason="live_rows_remain" if to_rows.live else "other_successors",
        other_successors=others,
    )
    plan.writes.append(_copied(current, row, to_key))
    return plan


def _successor_refusal(successors: Sequence[Successor]) -> PreconditionFailedError:
    if not successors:
        return PreconditionFailedError(
            "no live row replaced a row at to_key; send reaffirm without successor_key",
            reason="no_successor",
            successors=[],
        )
    refs = [
        SuccessorRef(
            key=s.memory_key,
            memory_id=s.memory_id,
            agent=s.agent,
            user_id=s.user_id,
            session_id=s.session_id,
        ).model_dump()
        for s in successors
    ]
    names = ", ".join(sorted({s.memory_key for s in successors}))
    return PreconditionFailedError(
        f"successor_key is not what replaced the rows at to_key now: {names}",
        reason="successor_changed",
        successors=refs,
    )


async def _upstream_state(
    plan: LinkPlan,
    org: str,
    namespace: str,
    to_key: str,
    rows: KeyRows,
    scope: ReadFilters,
    now: datetime,
) -> None:
    """`upstream_unknown` and `upstream_not_live` for the live edge to `to_key`."""
    if not rows.written:
        plan.upstream_unknown = True
        return
    if rows.live:
        return
    successors = await live_successors(org, namespace, rows.replaced, scope=scope, now=now)
    if gone := not_live(to_key, rows, successors):
        plan.upstream_not_live = [gone]


# --- decision.record -------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class DependsOnCheck:
    """What `decision.record` reads before it writes: the notes its `depends_on` edges
    settle when written again (every row at the decision's key), the notes on the
    writer's own row that new decision text settles, whether the text is new, and the
    depends_on keys with no history or no live row."""

    edge_notes: tuple[Note, ...] = ()
    row_notes: tuple[Note, ...] = ()
    restated: bool = True
    unknown: tuple[str, ...] = ()
    not_live: tuple[NotLive, ...] = ()

    def settled(self) -> list[SettledNote]:
        """What the record cleared once written: the row's notes only when its text is
        new."""
        return settled_notes([*self.edge_notes, *(() if self.restated else self.row_notes)])


async def check_depends_on(
    org: str, writer: upstream.RowRef, depends_on: Collection[str], statement: str
) -> DependsOnCheck:
    """The reads behind `DependsOnCheck` for a decision written by `writer` (its namespace,
    identity and key) with `statement` as its text. One edge read; with no depends_on key
    and no watched edge out of the decision, nothing more."""
    namespace, key = writer.namespace, writer.memory_key
    stored = await operator_edges.watched_edge_rows(org, namespace, key)
    live = [r for r in stored if r["tombstoned_at"] is None]
    if not depends_on and not live:
        return DependsOnCheck()
    scope = request_scope()
    read = await upstream.read_keys(
        org, namespace, [key, *depends_on, *(str(r["to_key"]) for r in live)], scope=scope
    )
    notes = await _open_notes(org, namespace, key, live, read, scope=scope, op="decision.record")
    again = {(k, "depends_on") for k in depends_on}
    mine = notes.get(writer)
    now = datetime.now(UTC)
    rows = {k: key_rows(read, k, now) for k in depends_on}
    replaced = [i for r in rows.values() if r.written and not r.live for i in r.replaced]
    chains = await upstream.successor_chains(org, namespace, replaced, scope=scope, now=now)
    gone = (
        not_live(k, r, [s for i in r.replaced if (s := chains.get(i, (None, None))[0])])
        for k, r in rows.items()
    )
    return DependsOnCheck(
        edge_notes=tuple(
            n
            for rn in notes.values()
            for n in rn.notes
            if (n.edge.to_key, n.edge.relation) in again
        ),
        row_notes=mine.notes if mine else (),
        restated=not mine or not mine.notes or await _restates(org, namespace, mine, statement),
        unknown=tuple(k for k, r in rows.items() if not r.written),
        not_live=tuple(g for g in gone if g is not None),
    )


async def _restates(org: str, namespace: str, notes: upstream.RowNotes, statement: str) -> bool:
    """Whether `statement` holds the claim the row holds now, as the rule compares a
    dependent's text (whitespace collapsed, a decision's realized outcome left out): then
    writing it moves no reference time and settles nothing on the row. A head text the
    history no longer holds reads as new text."""
    head = notes.notes[0].dependent
    new = replace(
        head,
        version=head.version + 1,
        content_sha256=sha256_value(statement),
        redacted_at=None,
        redaction_reason="",
    )
    same = SameClaims(texts={version_ref(new): json.dumps(statement)})
    if same(head, new, dependent=True):
        return True
    if not same.missing:
        return False
    texts = await version_rows(org, namespace, sorted(same.missing), scope=request_scope())
    same.texts.update({ref: row.value_text for ref, row in texts.items()})
    return same(head, new, dependent=True)
