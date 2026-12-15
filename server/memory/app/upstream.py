"""Upstream notes for the rows a read serves (`server.memory.domain.upstream`).

`notes_for_rows` works per namespace of the rows, and reads each namespace only for its
own rows: the watched edges out of the rows' keys (one statement; with none the read
ends there), the versions of the rows' keys and of the upstream keys (one statement),
under the Postgres authority the heads those versions must hold, and, rarely, the keys
moved rows came from or went to, the values of versions whose hashes differ and the
successors of rows that left. Every statement reads plainly, inside a caller's sequential
scope too: a note can show for the replica lag after a settle, where sequential statements
would make every read that serves a row wait. Only a namespace read again once its writes
are published reads sequentially, to see what the wait published. The reader's read scope
bounds every row counted or named.

`notes_for_rows` never raises: a read that fails or outruns its slice (`SLICE_S` times
`latency_budget_multiplier`), a history cut below the reference time, or a Postgres head
the history still lacks after that wait answers `unknown`, never `changed`, and names
`upstream_unavailable` in `degraded`.

`edge_notes`, the worklist's read of many rows at once, reads as its caller reads and
raises a failed read.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Final, Literal, NamedTuple, cast

import server.memory.store as memory_repo
from server.core.ch import plain_reads, sequential_reads, statement_timeout
from server.core.datetimes import as_aware_utc
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import ReadFilters, row_in_read_scope
from server.memory.api.models_upstream import (
    KeepCall,
    KeepCallArguments,
    Relation,
    SuccessorRef,
    UpstreamChange,
    UpstreamFlag,
)
from server.memory.app.provenance import others_writer
from server.memory.domain.upstream import (
    LINEAGE_HOPS,
    Change,
    Edge,
    KeepArgs,
    Note,
    SameClaims,
    Successor,
    Version,
    alive,
    changes,
    content_run,
    counted,
    event_times,
    keep_args,
    lineage,
    moved_out,
    reference_time,
    rows_at,
)
from server.memory.store import operator_edges, upstream_reads
from server.memory.store.past_time import KeyId, version_rows
from server.memory.store.rows import MemoryRow
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)

# A row whose upstream changed takes three statements one after another (edges, versions,
# the values whose hashes differ), about 18 ms on a local ClickHouse; a page with no
# watched edge pays one, about 3 ms. `latency_budget_multiplier` scales it, as it scales
# op budgets: a ClickHouse across a WAN needs more than a local round trip.
# not a setting: the most one read of the notes takes
SLICE_S: Final = 0.05
# not a setting: the changes memory.get lists, newest first
GET_CHANGES: Final = 10
# not a setting: rounds of value reads for versions whose hashes differ
_TEXT_ROUNDS: Final = 3
# not a setting: the supersessions a successor is followed through
_SUCCESSOR_HOPS: Final = 5

UpstreamState = Literal["changed", "unchanged", "unknown"]
# key -> memory id -> the row's states in version order
_States = dict[str, dict[str, list[Version]]]


class RowRef(NamedTuple):
    """A served row: its namespace, writer identity and key."""

    namespace: str
    agent: str
    user_id: str
    session_id: str
    memory_key: str


@dataclass(frozen=True, slots=True)
class RowNotes:
    """A row's upstream state and its notes. `held`: a person holds the row, so search
    leaves it in place. `others` counts, per edge `(to_key, relation)`, the other writers'
    live rows at the key with an open note on that edge (only `with_others`)."""

    state: UpstreamState
    notes: tuple[Note, ...] = ()
    held: bool = False
    others: Mapping[tuple[str, str], int] = field(default_factory=dict)


_UNKNOWN: Final = RowNotes("unknown")


@dataclass
class Progress:
    """What one namespace's read learned before it ended: the row keys with a watched
    edge, once read, and why a row answered unknown."""

    edge_keys: set[str] | None = None
    unknown_reason: str = ""


async def notes_for_rows(
    org: str,
    rows: Sequence[RowRef],
    *,
    scope: ReadFilters,
    slice_s: float = SLICE_S,
    with_others: bool = False,
    op: str = "memory.search",
) -> dict[RowRef, RowNotes]:
    """Each row's notes, for the rows with a watched edge; a row with none is absent.
    Rows may span namespaces; each namespace is read for its own rows only. `with_others`
    also counts other writers' rows at the same keys (`RowNotes.others`). A namespace
    whose rows answered unknown for a Postgres head ClickHouse lacked is read again once
    its writes are published, waited for up to LOOM_PG_PROJECTION_WAIT_MS. Never raises."""
    by_ns: dict[str, list[RowRef]] = {}
    for ref in dict.fromkeys(rows):
        by_ns.setdefault(ref.namespace, []).append(ref)
    if not by_ns:
        return {}
    out, progress, failure = await _read_notes(org, by_ns, scope, slice_s, with_others)
    behind = [ns for ns, p in progress.items() if p.unknown_reason == "projection_lag"]
    if behind and not failure and await _published(org, behind):
        again, read_again, failure = await _read_notes(
            org, {ns: by_ns[ns] for ns in behind}, scope, slice_s, with_others, sequential=True
        )
        out = {ref: notes for ref, notes in out.items() if ref.namespace not in behind}
        out.update(again)
        progress.update(read_again)
    _note_unknown(op, progress.values(), failure)
    return out


async def _read_notes(
    org: str,
    by_ns: Mapping[str, list[RowRef]],
    scope: ReadFilters,
    slice_s: float,
    with_others: bool,
    *,
    sequential: bool = False,
) -> tuple[dict[RowRef, RowNotes], dict[str, Progress], str]:
    """One read of the notes of `by_ns`'s rows within one slice: the notes, each
    namespace's progress, and the kind of the failure that ended the read, "" if none."""
    progress = {ns: Progress() for ns in by_ns}
    out: dict[RowRef, RowNotes] = {}
    budget = slice_s * settings.latency_budget_multiplier

    async def one(namespace: str, refs: list[RowRef]) -> None:
        found = await _namespace_notes(
            org, namespace, refs, scope, with_others, progress[namespace]
        )
        out.update(found)

    try:
        with sequential_reads() if sequential else plain_reads(), statement_timeout(budget):
            async with asyncio.timeout(budget):
                await asyncio.gather(*(one(ns, refs) for ns, refs in by_ns.items()))
    except Exception as e:  # noqa: BLE001 — an unread upstream answers unknown, never fails the read
        log.debug("upstream notes unavailable: %s", type(e).__name__)
        for ns, refs in by_ns.items():
            keys = progress[ns].edge_keys
            for ref in refs:
                if ref not in out and (keys is None or ref.memory_key in keys):
                    out[ref] = _UNKNOWN
        return out, progress, type(e).__name__
    return out, progress, ""


async def _published(org: str, namespaces: list[str]) -> bool:
    """Whether ClickHouse came to hold every memory row `namespaces` committed, waited for
    up to LOOM_PG_PROJECTION_WAIT_MS as `memory.list` waits (`pg_validation.admit`)."""
    from server.memory.app.search import pg_validation
    from server.memory.store import pg_memory

    try:
        await pg_validation.admit(org, namespaces, owed=pg_memory.MEMORY_ROW, stamps=False)
    except Exception as e:  # noqa: BLE001 — an unpublished upstream answers unknown
        log.debug("upstream notes: writes not published: %s", type(e).__name__)
        return False
    return True


def _note_unknown(op: str, progress: Iterable[Progress], failure: str = "") -> None:
    """A read's one `upstream_unavailable` note: the kind of the failure that ended it
    (`failure`) and each namespace's own reason a row answered unknown, joined. A read
    with neither notes nothing."""
    reasons = {failure, *(p.unknown_reason for p in progress)} - {""}
    if reasons:
        degradations.partial(op, "upstream_unavailable", ", ".join(sorted(reasons)))


@dataclass(frozen=True, slots=True)
class KeysRead:
    """The versions of some keys of one namespace inside a read scope, the keys moved rows
    came from and went to included; the identities whose list of a key was cut; and, under
    the Postgres authority, the heads the history must hold to be caught up."""

    versions: dict[str, list[Version]]
    cut: set[KeyId]
    heads: dict[KeyId, tuple[str, int]]


async def read_keys(
    org: str, namespace: str, keys: Sequence[str], *, scope: ReadFilters
) -> KeysRead:
    """The versions the rule reads for `keys`: one statement, the Postgres heads beside it,
    and the keys of moved rows."""
    keys = sorted(set(keys))
    (versions, cut), heads = await asyncio.gather(
        upstream_reads.ladder_versions(org, namespace, keys, scope=scope),
        upstream_reads.pg_head_versions(org, namespace, keys, scope=scope),
    )
    read = KeysRead(versions, cut, heads)
    await _read_moves(org, namespace, read, scope)
    return read


async def _namespace_notes(
    org: str,
    namespace: str,
    refs: list[RowRef],
    scope: ReadFilters,
    with_others: bool,
    progress: Progress,
) -> dict[RowRef, RowNotes]:
    edges = [
        e
        for e in await operator_edges.counted_edges(org, namespace, [r.memory_key for r in refs])
        if counted(e)
    ]
    progress.edge_keys = {e.from_key for e in edges}
    if not edges:
        return {}
    read = await read_keys(
        org, namespace, [*progress.edge_keys, *(e.to_key for e in edges)], scope=scope
    )
    found = await _judge(org, namespace, refs, edges, read, scope, with_others, progress)
    return await _fill_successors(org, namespace, found, scope)


async def _judge(
    org: str,
    namespace: str,
    refs: Sequence[RowRef],
    edges: Sequence[Edge],
    read: KeysRead,
    scope: ReadFilters,
    with_others: bool,
    progress: Progress,
) -> dict[RowRef, RowNotes]:
    """The notes of each of `refs` that rests on one of `edges`, judged on `read`, without
    the successors of departed rows (`_fill_successors`); a row whose history or an
    upstream's cannot be read whole answers unknown, and `progress` says why."""
    lagging = lagging_ids(read.versions, read.heads)
    states, corrections = _states(read.versions)
    edges_of: dict[str, list[Edge]] = {}
    for e in edges:
        edges_of.setdefault(e.from_key, []).append(e)
    asked = [r for r in refs if r.memory_key in edges_of]
    cut = read.cut
    dependents = list(dict.fromkeys(asked + (_other_rows(asked, states) if with_others else [])))
    now = datetime.now(UTC)
    same = SameClaims()
    found: dict[RowRef, RowNotes] = {}
    for attempt in range(_TEXT_ROUNDS + 1):
        same.missing = set()
        found = {
            r: _row_notes(r, edges_of[r.memory_key], states, corrections, same, now, cut, lagging)
            for r in dependents
        }
        if not same.missing:
            break
        if attempt == _TEXT_ROUNDS:
            found = dict.fromkeys(dependents, _UNKNOWN)
            break
        texts = await version_rows(org, namespace, sorted(same.missing), scope=scope)
        same.texts.update({ref: row.value_text for ref, row in texts.items()})
    if lagging and any(found[r] is _UNKNOWN for r in asked):
        progress.unknown_reason = "projection_lag"
    elif any(found[r] is _UNKNOWN for r in asked):
        progress.unknown_reason = "history_cut"
    if not with_others:
        return {ref: found[ref] for ref in asked}
    # Each row is counted against the rows at its own key only, so a batch of many keys
    # costs in proportion to its rows, not to their square.
    at_key: dict[str, list[RowRef]] = {}
    for r in dependents:
        at_key.setdefault(r.memory_key, []).append(r)
    return {
        ref: replace(found[ref], others=_others(ref, at_key[ref.memory_key], found, now))
        for ref in asked
    }


async def edge_notes(
    org: str,
    namespace: str,
    edges: Sequence[Edge],
    scope: ReadFilters,
    progress: Progress,
    *,
    with_others: bool,
) -> dict[RowRef, RowNotes]:
    """The notes of every live row inside `scope` at the `from_key` of `edges`, on those
    counted edges, with the successors of departed upstream rows and, `with_others`, the
    other writers' rows at each key (`RowNotes.others`). The rows' keys and the upstream
    keys are read together (`read_keys`)."""
    read = await read_keys(
        org, namespace, [*(e.from_key for e in edges), *(e.to_key for e in edges)], scope=scope
    )
    states, _ = _states(read.versions)
    refs = _live_rows(namespace, {e.from_key for e in edges}, states, datetime.now(UTC))
    found = await _judge(org, namespace, refs, edges, read, scope, with_others, progress)
    return await _fill_successors(org, namespace, found, scope)


async def rows_notes(
    org: str,
    namespace: str,
    key: str,
    edges: Sequence[Edge],
    read: KeysRead,
    *,
    scope: ReadFilters,
    op: str,
) -> dict[RowRef, RowNotes]:
    """Each live row at `key`, every writer's, with its notes on `edges` (edges out of
    `key`), judged on `read`, which holds `key` and the edges' upstream keys. The changes
    name no successor: what a write settles lists only their kinds and times. A row whose
    notes cannot be judged answers unknown, and `op`'s answer says its notes are partial."""
    states, _ = _states({key: read.versions.get(key, [])})
    refs = _live_rows(namespace, [key], states, datetime.now(UTC))
    if not refs or not edges:
        return {}
    progress = Progress()
    found = await _judge(org, namespace, refs, edges, read, scope, False, progress)
    if progress.unknown_reason:
        degradations.partial(op, "upstream_unavailable", progress.unknown_reason)
    return found


async def _read_moves(org: str, namespace: str, read: KeysRead, scope: ReadFilters) -> None:
    """Read into `read` the keys moved rows came from (`Version.moved_from`) and the keys
    departed rows name a row at (`duplicate_of`: where a moved row went), and theirs in
    turn, up to `LINEAGE_HOPS`. A key a row went to is read with its Postgres heads, as
    an upstream key is: its rows count for an edge into the key they left."""
    versions = read.versions
    located: set[str] = set()
    for _ in range(LINEAGE_HOPS):
        held = {v.memory_id for vs in versions.values() for v in vs}
        ids = {moved_out(rows) for rows in _rows(versions)} - held - located - {""}
        located |= ids
        found = await upstream_reads.keys_of_ids(org, namespace, sorted(ids), scope=scope)
        went = set(found.values()) - versions.keys()
        came = {v.moved_from[1] for vs in versions.values() for v in vs if v.moved_from}
        came -= versions.keys()
        if not went and not came:
            return
        (more, cut), heads = await asyncio.gather(
            upstream_reads.ladder_versions(org, namespace, sorted(came | went), scope=scope),
            upstream_reads.pg_head_versions(org, namespace, sorted(went), scope=scope),
        )
        versions.update(more)
        read.cut.update(cut)
        read.heads.update(heads)


def _rows(versions: Mapping[str, list[Version]]) -> list[list[Version]]:
    """Every row's versions in version order, by memory id."""
    by_id: dict[str, list[Version]] = {}
    for vs in versions.values():
        for v in vs:
            by_id.setdefault(v.memory_id, []).append(v)
    return [sorted(vs, key=lambda v: v.version) for vs in by_id.values()]


def lagging_ids(
    versions: Mapping[str, list[Version]], heads: Mapping[KeyId, tuple[str, int]]
) -> set[KeyId]:
    """The identities and keys whose Postgres head the ClickHouse history does not hold
    yet, as the same row and version."""
    held: dict[KeyId, set[tuple[str, int]]] = {}
    for vs in versions.values():
        for v in vs:
            held.setdefault(v.identity, set()).add((v.memory_id, v.version))
    return {key_id for key_id, head in heads.items() if head not in held.get(key_id, set())}


def _states(versions: Mapping[str, list[Version]]) -> tuple[_States, dict[str, list[Version]]]:
    """Each key's rows as their states, and every row's `memory.amend` corrections."""
    states: _States = {}
    corrections: dict[str, list[Version]] = {}
    for key, vs in versions.items():
        rows = states.setdefault(key, {})
        held, fixes = event_times(vs)
        for v in held:
            rows.setdefault(v.memory_id, []).append(v)
        for c in fixes:
            corrections.setdefault(c.memory_id, []).append(c)
    return states, corrections


def _live_rows(
    namespace: str, keys: Collection[str], states: _States, now: datetime
) -> list[RowRef]:
    """The rows live now at `keys`, one a writer identity."""
    return list(
        dict.fromkeys(
            RowRef(namespace, *vs[-1].identity)
            for key in keys
            for vs in states.get(key, {}).values()
            if alive(vs[-1], now)
        )
    )


def live_identities(read: KeysRead, key: str, now: datetime) -> set[KeyId]:
    """The identities holding a live row at `key` in `read`. Under the Postgres authority
    one whose head the history does not hold yet counts as live: a write answers at its
    commit, before its publication."""
    states, _ = _states({key: read.versions.get(key, [])})
    live = {vs[-1].identity for vs in states.get(key, {}).values() if alive(vs[-1], now)}
    return live | {i for i in lagging_ids(read.versions, read.heads) if i[3] == key}


def held_keys(versions: Mapping[str, list[Version]], now: datetime) -> set[str]:
    """The keys of `versions` (as `upstream_reads.ladder_versions` reads them) that hold a
    row live at `now`."""
    states, _ = _states(versions)
    return {r.memory_key for r in _live_rows("", versions, states, now)}


def _other_rows(refs: Sequence[RowRef], states: _States) -> list[RowRef]:
    """The rows other writers hold at the keys of `refs`."""
    return [
        RowRef(r.namespace, *vs[-1].identity)
        for r in refs
        for vs in states.get(r.memory_key, {}).values()
        if vs[-1].identity != r[1:]
    ]


def _row_notes(
    ref: RowRef,
    edges: Sequence[Edge],
    states: _States,
    corrections: Mapping[str, Sequence[Version]],
    same: SameClaims,
    now: datetime,
    cut: set[KeyId],
    lagging: set[KeyId],
) -> RowNotes:
    """One row's notes over its watched edges, or unknown when its history or an upstream
    key's cannot be read whole."""
    identity = ref[1:]
    mine = [vs for vs in states.get(ref.memory_key, {}).values() if vs[-1].identity == identity]
    if not mine or identity in lagging:
        return _UNKNOWN
    own = max(mine, key=lambda vs: vs[-1].version)
    run = content_run(lineage(own, states), same, dependent=True, cut=identity in cut)
    if run is None:
        return _UNKNOWN
    lagging_keys = {key_id[3] for key_id in lagging}
    notes = []
    for edge in edges:
        rows = rows_at(edge.to_key, states)
        if lagging_keys & {edge.to_key, *(vs[-1].memory_key for vs in rows.values())}:
            return _UNKNOWN
        since = reference_time(edge, run)
        found = changes(
            edge,
            since,
            rows,
            same,
            now,
            corrections=corrections,
            cut={mid for mid, vs in rows.items() if vs[-1].identity in cut},
        )
        if found is None:
            return _UNKNOWN
        if found:
            notes.append(Note(run[0], edge, since, tuple(found)))
    return RowNotes("changed" if notes else "unchanged", tuple(notes), held=run[0].held)


def _others(
    ref: RowRef, at_key: Sequence[RowRef], found: Mapping[RowRef, RowNotes], now: datetime
) -> dict[tuple[str, str], int]:
    """Per edge, the live rows of `at_key`, the rows at `ref`'s key, that someone other
    than the caller wrote and whose note on that edge is open."""
    counts: Counter[tuple[str, str]] = Counter()
    for other in at_key:
        notes = found[other].notes
        if other == ref or not notes:
            continue
        head = notes[0].dependent
        if alive(head, now) and others_writer(head.actor):
            counts.update({(n.edge.to_key, n.edge.relation) for n in notes})
    return dict(counts)


def _as_version(row: MemoryRow) -> Version:
    """A head read by id, as the rule reads a version."""
    return Version(
        memory_key=row.memory_key,
        memory_id=str(row.memory_id),
        agent=row.agent,
        user_id=row.user_id,
        session_id=row.session_id,
        version=int(row.version or 0),
        stamped_at=datetime.now(UTC),
        status=row.status,
        content_sha256=row.content_sha256,
        actor=row.actor,
        tombstoned_at=as_aware_utc(row.tombstoned_at),
        expires_at=as_aware_utc(row.expires_at),
        valid_to=as_aware_utc(row.valid_to),
        on_expire=row.on_expire,
        superseded_by=row.superseded_by,
        duplicate_of=row.duplicate_of,
        redaction_reason=row.redaction_reason,
    )


async def _fill_successors(
    org: str, namespace: str, found: dict[RowRef, RowNotes], scope: ReadFilters
) -> dict[RowRef, RowNotes]:
    """`found` with each departed upstream row's successor and who superseded it, read
    through `successor_chains`."""
    ids = {
        c.successor_id
        for rn in found.values()
        for n in rn.notes
        for c in n.changes
        if c.successor_id
    }
    successors = await successor_chains(org, namespace, ids, scope=scope, now=datetime.now(UTC))
    if not successors:
        return found
    return {
        ref: replace(rn, notes=tuple(_with_successors(n, successors) for n in rn.notes))
        for ref, rn in found.items()
    }


async def successor_chains(
    org: str, namespace: str, ids: Collection[str], *, scope: ReadFilters, now: datetime
) -> dict[str, tuple[Successor | None, str | None]]:
    """For each of `ids`, a row named as a successor: the live row the chain of
    supersessions from it ends in, inside `scope`, and the actor of the row itself (who
    superseded); None for a chain that leaves the scope or ends in no live row."""
    if not ids:
        return {}
    heads: dict[str, Version] = {}
    asked: set[str] = set()
    frontier = set(ids)
    for _ in range(_SUCCESSOR_HOPS):
        asked |= frontier
        got = await memory_repo.heads_by_ids(org, namespace, sorted(frontier))
        heads.update({mid: _as_version(row) for mid, row in got.items()})
        frontier = {
            nxt
            for v in heads.values()
            if not alive(v, now) and (nxt := v.superseded_by or v.duplicate_of)
        } - asked
        if not frontier:
            break

    def readable(v: Version | None) -> bool:
        return v is not None and row_in_read_scope(scope, v.user_id, v.session_id)

    out: dict[str, tuple[Successor | None, str | None]] = {}
    for mid in ids:
        first = heads.get(mid)
        actor = first.actor if first is not None and readable(first) else None
        v = first
        for _ in range(_SUCCESSOR_HOPS):
            if v is None or not readable(v):
                v = None
                break
            if alive(v, now):
                break
            nxt = v.superseded_by or v.duplicate_of
            v = heads.get(nxt) if nxt else None
        successor = None
        if v is not None and alive(v, now):
            successor = Successor(v.memory_key, v.memory_id, v.agent, v.user_id, v.session_id)
        out[mid] = (successor, actor)
    return out


def _with_successors(
    note: Note, successors: Mapping[str, tuple[Successor | None, str | None]]
) -> Note:
    """`note` with each departed row's successor, and who superseded it."""

    def filled(c: Change) -> Change:
        if not c.successor_id:
            return c
        successor, actor = successors.get(c.successor_id, (None, None))
        return replace(c, successor=successor, changed_by=actor if c.kind == "superseded" else None)

    return replace(note, changes=tuple(filled(c) for c in note.changes))


def keep_call(args: KeepArgs) -> KeepCall:
    """The wire form of a keep call."""
    return KeepCall(arguments=KeepCallArguments.model_validate(args._asdict()))


def change_entry(
    note: Note, c: Change, others: Mapping[tuple[str, str], int], call: KeepCall | None
) -> UpstreamChange:
    """One change of `note` as the wire lists it: `others` is the row's `RowNotes.others`,
    and `call` the keep call it carries."""
    successor = c.successor
    return UpstreamChange(
        key=c.row.memory_key,
        memory_id=c.row.memory_id,
        agent=c.row.agent,
        user_id=c.row.user_id,
        session_id=c.row.session_id,
        relation=cast(Relation, c.edge.relation),
        change=c.kind,
        changed_at=c.changed_at,
        changed_by=c.changed_by or None,
        successor=SuccessorRef(
            key=successor.memory_key,
            memory_id=successor.memory_id,
            agent=successor.agent,
            user_id=successor.user_id,
            session_id=successor.session_id,
        )
        if successor
        else None,
        since=note.since,
        version_then=str(c.then.version) if c.then else None,
        version_then_at=c.then.stamped_at if c.then else None,
        version_then_by=(c.then.actor or None) if c.then else None,
        version_now=str(c.row.version),
        also_settles_other_writers=others.get((c.edge.to_key, c.edge.relation), 0),
        keep_call=call,
    )


def change_entries(notes: RowNotes, namespace: str) -> tuple[list[UpstreamChange], int]:
    """A row's changes as `memory.get` lists them: newest first, at most `GET_CHANGES`, and
    how many more there are. The newest change of each edge carries the call that keeps
    the row, which lives in `namespace`, resting on it."""
    flat = sorted(
        ((n, c) for n in notes.notes for c in n.changes),
        key=lambda nc: nc[1].changed_at,
        reverse=True,
    )
    called: set[tuple[str, str]] = set()
    entries = []
    for n, c in flat[:GET_CHANGES]:
        edge = (n.edge.to_key, n.edge.relation)
        call = None if edge in called else keep_call(keep_args(namespace, n))
        called.add(edge)
        entries.append(change_entry(n, c, notes.others, call))
    return entries, max(0, len(flat) - GET_CHANGES)


def upstream_flag(notes: RowNotes) -> UpstreamFlag | None:
    """A search hit's newest upstream change, and how many other upstreams changed."""
    found = [c for n in notes.notes for c in n.changes]
    if not found:
        return None
    newest = max(found, key=lambda c: c.changed_at)
    others = {c.edge.to_key for c in found} - {newest.edge.to_key}
    return UpstreamFlag(
        key=newest.edge.to_key,
        change=newest.kind,
        changed_at=newest.changed_at,
        more=len(others),
    )


async def upstream_changes(
    org: str, row: MemoryRow, *, scope: ReadFilters, op: str
) -> tuple[list[UpstreamChange], int]:
    """The upstream changes `memory.get` lists for the row it serves, and how many more
    there are; none for a row with no watched edge."""
    ref = RowRef(row.namespace, row.agent, row.user_id, row.session_id, row.memory_key)
    found = await notes_for_rows(org, [ref], scope=scope, with_others=True, op=op)
    notes = found.get(ref)
    return change_entries(notes, row.namespace) if notes else ([], 0)


async def row_flags(
    org: str, rows: Sequence[Mapping[str, Any]], *, op: str
) -> list[tuple[str, UpstreamFlag | None]]:
    """For each row read as a mapping (its `namespace`, writer identity and
    `memory_key`), its upstream state, `not_applicable` with no watched edge, and its
    newest upstream change, read in the request's scope."""
    refs = [
        RowRef(
            str(r.get("namespace") or ""),
            str(r.get("agent") or ""),
            str(r.get("user_id") or ""),
            str(r.get("session_id") or ""),
            str(r.get("memory_key") or ""),
        )
        for r in rows
    ]
    found = await notes_for_rows(
        org, [r for r in refs if r.memory_key], scope=request_scope(), op=op
    )
    return [
        (notes.state, upstream_flag(notes)) if (notes := found.get(r)) else ("not_applicable", None)
        for r in refs
    ]
