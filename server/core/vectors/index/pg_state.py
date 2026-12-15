"""The document vector index's state under the Postgres authority: the statements on
`loom.chunk_vector_state` in Postgres (schemas/pg_migrations/052_chunk_vector_state.sql),
for the index's slots and the postings' slots, but for an erasure's delete of a
namespace's rows (`server/erasure/store/steps_pg.py`). The memory index's state stays in
ClickHouse in both modes.

A slot of a namespace is one row, updated in place. Each write is one autocommit
`INSERT ... ON CONFLICT DO UPDATE`: Postgres locks the held row and decides the version,
a reset's condition, the times a layered write keeps and a purge window's close on the
row's latest committed version, so no concurrent writer's fact is lost. ClickHouse's
`INSERT ... SELECT` reads the held row without a lock instead. A version is a whole
millisecond of Postgres's clock, and at least one millisecond after the held row's, so a
slot's versions strictly increase whatever the clock did: a build row names its reset by
that millisecond, and a terms row its terms_reset. A reset of several namespaces locks
their rows in the byte order of the key, as a reset of every index does, so two resets
that share rows queue instead of deadlocking.

A detail keeps each value exactly. A string Postgres cannot store (a NUL character, a
lone surrogate) is written as `pg.keep_text` writes it and read back: a build's cursor
and sampled keys and a postings sweep's cursor copy a chunk's key, which chunks written
under the ClickHouse authority may hold. A key Postgres cannot store is refused,
and no writer builds one. No row holds a name Postgres cannot store: a read of one finds
no state, a reset leaves it out and a write of one writes nothing.

The reads return the rows and Postgres's clock; `domain`'s functions compute from them
what ClickHouse's statements compute in SQL, so every decision on the state is shared.

Last, the module holds the Postgres side of the boot's copy of the ClickHouse table
(`server/knowledge/app/vector_state_boot.py`): the insert of the copied rows and the
statements on the copy's marker row in `loom.chunk_vector_state_copy`.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.core import pg
from server.core.datetimes import as_aware_utc
from server.core.vectors.index.domain import (
    BUILD,
    FILL_STARTED_AT,
    HNSW,
    METHOD,
    PENDING_DETAIL,
    PURGE,
    PURGE_DUE,
    READY,
    READY_AT,
    RESET,
    IndexState,
    build_rows,
    fill_wait_ms,
    graph_bytes,
    index_state,
)

_INSERT = (
    "INSERT INTO loom.chunk_vector_state AS t "
    "(org, namespace, slot, value, detail, actor, written_at) "
)
# A new row's version, and the version of one that replaces `t`.
_NOW = "date_trunc('milliseconds', clock_timestamp())"
_VERSION = "greatest(EXCLUDED.written_at, t.written_at + interval '1 millisecond')"
_REPLACE = (
    "ON CONFLICT (org, namespace, slot) DO UPDATE SET value = EXCLUDED.value, "
    f"detail = EXCLUDED.detail, actor = EXCLUDED.actor, written_at = {_VERSION}"
)
# Only an erasure's own reset (it carries `drop`) is written over an erasure's reset whose
# partition drop is still to come: its resume finds the namespace by that row. Neither side
# is ever NULL: a missing key is simply not contained.
_PENDING = f"'{json.dumps(PENDING_DETAIL, sort_keys=True)}'::jsonb"
_UNLESS_PENDING = f" WHERE EXCLUDED.detail ? 'drop' OR NOT t.detail @> {_PENDING}"

WRITE_METHOD = _INSERT + f"VALUES ($1, $2, '{METHOD}', $3, '{{}}', $4, {_NOW}) " + _REPLACE
WRITE_PURGE = _INSERT + f"VALUES ($1, $2, '{PURGE}', '', '{{}}', $3, {_NOW}) " + _REPLACE
# The namespaces sorted in the key's byte order, whatever the database's collation.
WRITE_RESET = (
    _INSERT
    + f"SELECT $1, ns, '{RESET}', '', $3::jsonb, $4, {_NOW} "
    + 'FROM unnest($2::text[]) AS ns ORDER BY ns COLLATE "C" '
    + _REPLACE
    + _UNLESS_PENDING
)
WRITE_RESET_EVERY_INDEX = (
    _INSERT
    + f"SELECT m.org, m.namespace, '{RESET}', '', $1::jsonb, $2, {_NOW} "
    + f"FROM loom.chunk_vector_state m WHERE m.slot = '{METHOD}' AND m.value = '{HNSW}' "
    + 'ORDER BY m.org COLLATE "C", m.namespace COLLATE "C" '
    + _REPLACE
    + _UNLESS_PENDING
)


# A UTC time as text, in the form ClickHouse's `toString` gives a DateTime64(3), which
# ClickHouse and `domain.stamp_ms` parse.
_STAMP = "to_char({}, 'YYYY-MM-DD HH24:MI:SS.MS')"


def _layered(slot: str) -> str:
    """The namespace's `slot` row in three layers, the later over the earlier: the held
    row's non-empty times named in `keep` ($5), read under its lock, the writer's detail
    ($4), and Postgres's clock under each key of `stamp` ($6), as `_STAMP`. One clock read
    gives the stamps and a new row's version."""
    return (
        _INSERT
        + f"SELECT $1, $2, '{slot}', $3, $4::jsonb || coalesce((SELECT jsonb_object_agg(k, "
        + _STAMP.format("c.at AT TIME ZONE 'UTC'")
        + ") FROM unnest($6::text[]) AS k), '{}'), $7, date_trunc('milliseconds', c.at) "
        + "FROM (SELECT clock_timestamp() AS at) AS c "
        + "ON CONFLICT (org, namespace, slot) DO UPDATE SET value = EXCLUDED.value, "
        + "detail = coalesce((SELECT jsonb_object_agg(k, t.detail -> k) "
        + "FROM unnest($5::text[]) AS k "
        + "WHERE jsonb_typeof(t.detail -> k) = 'string' AND t.detail ->> k <> ''), '{}') "
        + f"|| EXCLUDED.detail, actor = EXCLUDED.actor, written_at = {_VERSION}"
    )


# Each layered slot has its own statement, with the slot a literal of it. The postings'
# slots are named in server.knowledge.domain.chunk_terms, which core does not import.
WRITE_BUILD = _layered(BUILD)
WRITE_TERMS = _layered("terms")
WRITE_TERMS_RESET = _layered("terms_reset")

# The close the held row names (UTC), when it reads as a time.
_HELD_DUE = (
    "CASE WHEN pg_input_is_valid(t.detail ->> 'due_at', 'timestamp') "
    "THEN (t.detail ->> 'due_at')::timestamp END"
)
# The namespace's `purge_due` row: a window that closes `$3` seconds from now, or at `$4` or
# at the held row's close still to come when that is sooner, so a window is only ever
# pulled in. LEAST skips a NULL. EXCLUDED.written_at is the statement's clock.
WRITE_PURGE_DUE = (
    _INSERT
    + f"SELECT $1, $2, '{PURGE_DUE}', '', jsonb_build_object('due_at', "
    + _STAMP.format(
        "least(c.at + make_interval(secs => $3::int), $4::timestamptz) AT TIME ZONE 'UTC'"
    )
    + "), $5, date_trunc('milliseconds', c.at) FROM (SELECT clock_timestamp() AS at) AS c "
    + "ON CONFLICT (org, namespace, slot) DO UPDATE SET value = EXCLUDED.value, "
    + "detail = jsonb_build_object('due_at', "
    + _STAMP.format(
        "least((EXCLUDED.detail ->> 'due_at')::timestamp, "
        f"CASE WHEN {_HELD_DUE} > EXCLUDED.written_at AT TIME ZONE 'UTC' THEN {_HELD_DUE} END)"
    )
    + f"), actor = EXCLUDED.actor, written_at = {_VERSION}"
)

# The value of every slot of the org's namespaces: what the cached state holds.
STATE = "SELECT namespace, slot, value FROM loom.chunk_vector_state WHERE org = $1"
# Postgres's clock in epoch milliseconds, read once for the statement.
_NOW_MS = "(SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint) AS now_ms"
_WRITTEN_MS = "floor(extract(epoch FROM written_at) * 1000)::bigint AS written_ms"
# A raw row.
_ROW = f"org, namespace, slot, value, detail, {_WRITTEN_MS}, {_NOW_MS}"
# The index's slots, through the partial index that holds no postings row: the list is the
# index's predicate, in its order.
_INDEX_SLOTS = ", ".join(f"'{slot}'" for slot in (METHOD, RESET, BUILD, PURGE, PURGE_DUE))
_BUILD_ROWS = (
    f"SELECT {_ROW} FROM loom.chunk_vector_state "
    f"WHERE slot IN ({_INDEX_SLOTS})<of> ORDER BY org, namespace"
)
BUILD_STATES = _BUILD_ROWS.replace("<of>", "")
ORG_BUILD_STATES = _BUILD_ROWS.replace("<of>", " AND org = $1")
BUILD_STATE = _BUILD_ROWS.replace("<of>", " AND org = $1 AND namespace = $2")
PENDING_DROPS = (
    "SELECT namespace FROM loom.chunk_vector_state "
    f"WHERE org = $1 AND slot = '{RESET}' AND detail @> {_PENDING} ORDER BY namespace"
)
# The fill start of each `$2` row of the org that holds one: a row without it waits nothing.
_FILL_STARTS = (
    f"SELECT detail -> '{FILL_STARTED_AT}' AS started, {_NOW_MS} "
    "FROM loom.chunk_vector_state "
    f"WHERE org = $1 AND slot = $2 AND detail ? '{FILL_STARTED_AT}'<of>"
)
FILL_STARTS_ORG = _FILL_STARTS.replace("<of>", "")
FILL_STARTS = _FILL_STARTS.replace("<of>", " AND namespace = ANY($3::text[])")
# The graph bytes of every build row that is ready, or has been and is catching up, of a
# namespace whose method is `hnsw`.
GRAPH_BYTES = (
    "SELECT b.org, b.namespace, b.detail -> 'graph_bytes' AS graph_bytes "
    "FROM loom.chunk_vector_state b "
    f"WHERE b.slot = '{BUILD}' AND (b.value = '{READY}' OR b.detail ? '{READY_AT}') "
    "AND EXISTS (SELECT 1 FROM loom.chunk_vector_state m WHERE m.org = b.org "
    f"AND m.namespace = b.namespace AND m.slot = '{METHOD}' AND m.value = '{HNSW}')"
)
# A namespace's `build` row alone: a `method` or a `reset` row written meanwhile stays.
DELETE_BUILD = (
    f"DELETE FROM loom.chunk_vector_state WHERE org = $1 AND namespace = $2 AND slot = '{BUILD}'"
)
# Raw rows of the slots `$1`, a list in each detail under the key `$2` cut to its first
# element: whether it is empty is read, not its length in bytes.
_SAMPLED = (
    "CASE WHEN jsonb_typeof(detail -> $2::text) = 'array' "
    "AND jsonb_array_length(detail -> $2::text) > 1 "
    "THEN jsonb_set(detail, ARRAY[$2::text], jsonb_build_array(detail -> $2::text -> 0)) "
    "ELSE detail END"
)
_SLOT_ROWS = (
    f"SELECT org, namespace, slot, value, {_SAMPLED} AS detail, {_WRITTEN_MS}, {_NOW_MS} "
    "FROM loom.chunk_vector_state WHERE slot = ANY($1::text[])<of>"
)
SLOT_ROWS = _SLOT_ROWS.replace("<of>", "")
ORG_SLOT_ROWS = _SLOT_ROWS.replace("<of>", " AND org = $3")
NAMESPACE_SLOT_ROWS = _SLOT_ROWS.replace("<of>", " AND org = $3 AND namespace = $4")


# --- What a detail holds ---


def _unstorable_key(val: Any) -> bool:
    if isinstance(val, dict):
        return any(pg.unstorable(k) or _unstorable_key(v) for k, v in val.items())
    if isinstance(val, list):
        return any(_unstorable_key(v) for v in val)
    return False


def encoded(detail: str) -> dict[str, Any]:
    """A writer's detail (JSON text) as the column keeps it. ValueError for one that is
    not a JSON object, or has a key Postgres cannot store."""
    parsed = json.loads(detail)
    if not isinstance(parsed, dict):
        raise ValueError("a vector index state detail is a JSON object")
    if _unstorable_key(parsed):
        raise ValueError("a vector index state detail has a key Postgres cannot store")
    kept: dict[str, Any] = pg.keep_text(parsed)
    return kept


def _actor(actor: str) -> str:
    # No decision reads the actor.
    return "" if pg.unstorable(actor) else actor


def _raw(records: Sequence[Any]) -> tuple[list[dict[str, Any]], int]:
    rows = [
        {
            "org": r["org"],
            "namespace": r["namespace"],
            "slot": r["slot"],
            "value": r["value"],
            "detail": pg.restore_text(r["detail"]),
            "written_ms": int(r["written_ms"]),
        }
        for r in records
    ]
    return rows, int(records[0]["now_ms"]) if records else 0


# --- The statements ---


async def read_state(org: str) -> list[dict[str, Any]]:
    """The value of every slot of the org's namespaces (`namespace`, `slot`, `value`):
    what a write and a search plan read of an org, with no detail."""
    if pg.unstorable(org):
        return []
    return [dict(r) for r in await pg.fetch(STATE, org)]


async def build_states_at() -> tuple[list[IndexState], int]:
    """Every namespace of the deployment that holds a row of the index's slots, as the
    index build reads it, and Postgres's clock when it read them in epoch milliseconds
    (0 with no row)."""
    rows, now_ms = _raw(await pg.fetch(BUILD_STATES))
    return [index_state(row) for row in build_rows(rows, now_ms)], now_ms


async def build_states() -> list[IndexState]:
    """The states of `build_states_at`."""
    return (await build_states_at())[0]


async def org_build_states(org: str) -> list[IndexState]:
    """The same of one org's namespaces."""
    if pg.unstorable(org):
        return []
    rows, now_ms = _raw(await pg.fetch(ORG_BUILD_STATES, org))
    return [index_state(row) for row in build_rows(rows, now_ms)]


async def build_state(org: str, namespace: str) -> IndexState:
    """One namespace now; every slot empty when it holds none of those rows."""
    rows: list[dict[str, Any]] = []
    if not pg.unstorable(org) and not pg.unstorable(namespace):
        rows = build_rows(*_raw(await pg.fetch(BUILD_STATE, org, namespace)))
    return index_state(rows[0] if rows else {"org": org, "namespace": namespace})


async def pending_drops(org: str) -> list[str]:
    """The org's namespaces whose reset is an erasure's with its drop still to come."""
    if pg.unstorable(org):
        return []
    return [str(r["namespace"]) for r in await pg.fetch(PENDING_DROPS, org)]


async def fill_wait_seconds(
    org: str, namespaces: Sequence[str] | None, *, slot: str, limit_s: int
) -> float:
    """What is left of `limit_s` since the newest fill start (`FILL_STARTED_AT`) the
    `slot` rows of these namespaces hold, or of every namespace of the org for None, by
    Postgres's clock; 0.0 with none inside the limit. A fill start that is no time
    waits the whole limit."""
    if pg.unstorable(org):
        return 0.0
    if namespaces is None:
        records = await pg.fetch(FILL_STARTS_ORG, org, slot)
    else:
        names = [n for n in set(namespaces) if not pg.unstorable(n)]
        if not names:
            return 0.0
        records = await pg.fetch(FILL_STARTS, org, slot, names)
    if not records:
        return 0.0
    now_ms = int(records[0]["now_ms"])
    return fill_wait_ms((pg.restore_text(r["started"]) for r in records), now_ms, limit_s) / 1000


async def graph_bytes_held(*, leave_out: tuple[str, str] | None = None) -> int:
    """The graph bytes the builds recorded for every ready index of the deployment, or
    one catching up, whose method is `hnsw`: the room they take in ClickHouse's index
    cache. `leave_out` is an (org, namespace) not counted."""
    return sum(
        graph_bytes(pg.restore_text(r["graph_bytes"]))
        for r in await pg.fetch(GRAPH_BYTES)
        if (r["org"], r["namespace"]) != leave_out
    )


async def read_slots(
    slots: Sequence[str],
    *,
    org: str | None = None,
    namespace: str | None = None,
    sample: str = "",
) -> tuple[list[dict[str, Any]], int]:
    """Raw rows of these slots, of the deployment, of one org or of one of its
    namespaces, in no order, and Postgres's clock. A list a detail holds under `sample`
    comes back cut to its first element, so a read of many rows says whether it is
    empty without reading it."""
    if org is None:
        if namespace is not None:
            raise ValueError("a namespace is read within its org")
        return _raw(await pg.fetch(SLOT_ROWS, list(slots), sample))
    if pg.unstorable(org) or (namespace is not None and pg.unstorable(namespace)):
        return [], 0
    if namespace is None:
        return _raw(await pg.fetch(ORG_SLOT_ROWS, list(slots), sample, org))
    return _raw(await pg.fetch(NAMESPACE_SLOT_ROWS, list(slots), sample, org, namespace))


async def write_method(org: str, namespace: str, value: str, *, actor: str) -> None:
    """The namespace's `method` row."""
    if pg.unstorable(org) or pg.unstorable(namespace):
        return
    await pg.execute(WRITE_METHOD, org, namespace, value, _actor(actor))


async def write_purge(org: str, namespace: str, *, actor: str) -> None:
    """The namespace's `purge` row: a request that the next audit builds the index again."""
    if pg.unstorable(org) or pg.unstorable(namespace):
        return
    await pg.execute(WRITE_PURGE, org, namespace, _actor(actor))


async def write_purge_due(
    org: str, namespace: str, *, window_s: int, due_by: datetime | None, actor: str
) -> None:
    """The namespace's `purge_due` row, whose `due_at` is `window_s` from now, or `due_by`
    (naive UTC, as a ClickHouse time reads, or aware) or the held row's `due_at` still to
    come when that is sooner."""
    if pg.unstorable(org) or pg.unstorable(namespace):
        return
    due = as_aware_utc(due_by)
    await pg.execute(WRITE_PURGE_DUE, org, namespace, window_s, due, _actor(actor))


async def write_reset(org: str, namespaces: Sequence[str], *, detail: str, actor: str) -> None:
    """One `reset` row for each namespace, unless the one it holds is an erasure's
    with its drop still to come and this one carries no `drop`."""
    names = [n for n in set(namespaces) if not pg.unstorable(n)]
    if not names or pg.unstorable(org):
        return
    await pg.execute(WRITE_RESET, org, names, encoded(detail), _actor(actor))


async def write_reset_every_index(*, detail: str, actor: str) -> None:
    """One `reset` row for every namespace of the deployment whose method is `hnsw`,
    under the same condition."""
    await pg.execute(WRITE_RESET_EVERY_INDEX, encoded(detail), _actor(actor))


async def _write_layered(
    statement: str,
    org: str,
    namespace: str,
    value: str,
    *,
    detail: str,
    keep: Sequence[str],
    stamp: Sequence[str],
    actor: str,
) -> None:
    if pg.unstorable(org) or pg.unstorable(namespace):
        return
    await pg.execute(
        statement, org, namespace, value, encoded(detail), list(keep), list(stamp), _actor(actor)
    )


async def write_build(
    org: str,
    namespace: str,
    value: str,
    *,
    detail: str,
    keep: Sequence[str] = (),
    stamp: Sequence[str] = (),
    actor: str,
) -> None:
    """The namespace's `build` row: `detail`, over the times of the held row named in
    `keep`, with Postgres's clock under each key of `stamp`."""
    await _write_layered(
        WRITE_BUILD, org, namespace, value, detail=detail, keep=keep, stamp=stamp, actor=actor
    )


async def write_terms(
    org: str,
    namespace: str,
    value: str,
    *,
    detail: str,
    keep: Sequence[str] = (),
    stamp: Sequence[str] = (),
    actor: str,
) -> None:
    """The namespace's `terms` row, in the same layers."""
    await _write_layered(
        WRITE_TERMS, org, namespace, value, detail=detail, keep=keep, stamp=stamp, actor=actor
    )


async def write_terms_reset(org: str, namespace: str, *, actor: str) -> None:
    """The namespace's `terms_reset` row: a request to write its postings again."""
    await _write_layered(
        WRITE_TERMS_RESET, org, namespace, "", detail="{}", keep=(), stamp=(), actor=actor
    )


async def delete_build_row(org: str, namespace: str) -> None:
    """The namespace's `build` row, which a build wrote after an erasure deleted the
    namespace's state."""
    if pg.unstorable(org) or pg.unstorable(namespace):
        return
    await pg.execute(DELETE_BUILD, org, namespace)


# --- The boot copy of the ClickHouse table ---

# The marker row: made by the first boot, then read for the walk's cursor and its end.
OPEN_COPY = (
    "INSERT INTO loom.chunk_vector_state_copy (id) VALUES (true) ON CONFLICT (id) DO NOTHING"
)
READ_COPY = (
    "SELECT after_org, after_namespace, after_slot, ended_at "
    "FROM loom.chunk_vector_state_copy WHERE id"
)
# One walker: the session that holds this lock.
_COPY_KEY = "hashtextextended('loom.chunk_vector_state_copy', 0)"
TRY_COPY_LOCK = f"SELECT pg_try_advisory_lock({_COPY_KEY})"
COPY_UNLOCK = f"SELECT pg_advisory_unlock({_COPY_KEY})"
# A page's rows, each version exactly the millisecond ClickHouse held.
COPY_ROWS = (
    _INSERT + "SELECT org, namespace, slot, value, detail::jsonb, actor, "
    "'epoch'::timestamptz + written_ms * interval '1 millisecond' "
    "FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], "
    "$7::bigint[]) AS r(org, namespace, slot, value, detail, actor, written_ms) "
    "ON CONFLICT (org, namespace, slot) DO NOTHING"
)
ADVANCE_COPY = (
    "UPDATE loom.chunk_vector_state_copy "
    "SET after_org = $1, after_namespace = $2, after_slot = $3 WHERE id"
)
END_COPY = "UPDATE loom.chunk_vector_state_copy SET ended_at = clock_timestamp() WHERE id"


def copied_row(row: dict[str, Any]) -> tuple[str, str, str, str, str, str, int] | None:
    """A ClickHouse row as the copy writes it, or None for one whose org, namespace or
    slot Postgres cannot store. A detail is kept exactly (`encoded`); one that is not a
    JSON object, or has a key Postgres cannot store, becomes `{}`, which reads as a bad
    detail does. A value or an actor Postgres cannot store becomes ''."""
    org, namespace, slot = str(row["org"]), str(row["namespace"]), str(row["slot"])
    if pg.unstorable(org) or pg.unstorable(namespace) or pg.unstorable(slot):
        return None
    try:
        detail = json.dumps(encoded(str(row["detail"] or "{}")))
    except ValueError:
        detail = "{}"
    value = str(row["value"])
    return (
        org,
        namespace,
        slot,
        "" if pg.unstorable(value) else value,
        detail,
        _actor(str(row["actor"])),
        int(row["written_ms"]),
    )


async def open_copy(conn: Any) -> None:
    """Make the copy's marker row, unless a boot made it before."""
    await conn.execute(OPEN_COPY)


async def copy_cursor(conn: Any) -> tuple[str, str, str] | None:
    """The key the copy's walk goes on after, or None once the copy has ended."""
    marker = await conn.fetchrow(READ_COPY)
    if marker["ended_at"] is not None:
        return None
    return (marker["after_org"], marker["after_namespace"], marker["after_slot"])


async def try_copy_lock(conn: Any) -> bool:
    """Whether the session now holds the walk's lock."""
    return bool(await conn.fetchval(TRY_COPY_LOCK))


async def copy_unlock(conn: Any) -> None:
    """Give back the walk's lock."""
    await conn.fetchval(COPY_UNLOCK)


async def copy_page(conn: Any, rows: Sequence[tuple[Any, ...]], *, last: bool) -> int:
    """Insert a page's copied rows and move the marker's cursor to the last of them, in
    one transaction, and with `last` record the walk's end in it too; the rows new."""
    async with conn.transaction():
        status = "INSERT 0 0"
        if rows:
            status = await conn.execute(COPY_ROWS, *(list(col) for col in zip(*rows, strict=True)))
            await conn.execute(ADVANCE_COPY, *rows[-1][:3])
        if last:
            await conn.execute(END_COPY)
    return int(str(status).split()[-1])
