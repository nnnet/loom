"""Every statement on an index's state table, and the state of an org's indexes, one
statement per org, cached. Each function takes the plane's `IndexSpec`.

Every state row is written by an `INSERT ... SELECT` that names its version: the later
of `now64(3)`, the clock of the replica that runs the statement, and one millisecond
after the slot's newest row, which the statement reads with sequential consistency. A
slot's rows therefore order as they were written, whichever replica wrote each, and the
statement's block differs from the last one's. The order holds where that read sees
every acknowledged insert: on a self-hosted replicated cluster it can miss a row another
replica wrote, and `loom doctor`'s `replica_consistency` line warns. A row left to the
column's default is dropped as a duplicate when the same fact is written twice (the
table deduplicates identical inserted blocks), and a second reset must land.

A write asks which of its namespaces take an index row, on every batch, so the answer
is the org's state rows read once and kept `STATE_CACHE_SECONDS`, with the set of
namespaces whose method is `hnsw` computed at that read. An org that has such a
namespace also keeps the width the table's index is declared for: only vectors of that
width get an index row. Fail closed: an org whose state cannot be read has no index,
so a writer writes no index row. The state is rows in ClickHouse; a process that loses
its cache reads them again.

Two processes whose caches differ in age disagree for at most one cache period about a
namespace whose method changed. A row written inside that period plus a write's time
limit can lack its index row, so an index is whole only once the rows of that window
have been copied into it; an index row written after the method was turned off is
dropped with the partition.

A search asks more of an org that has such a namespace: each namespace's state with
its ages by ClickHouse's clock, and the age of the newest beat of a process below the
state table's migration (`verified_states`), kept as long. The beat is the
deployment's, so one read of it serves every org. Fail closed here too: a search that
cannot read them reads no index.

`request_reset` and `request_reset_every_index` are the writers of the `reset` slot,
`request_purge` of the `purge` slot, `request_purge_within` of the `purge_due` slot and
`write_size` of the `size` slot.

With the spec's cap setting at 0 the index is turned off for the deployment: every org
reads as having no indexed namespace (`disabled`), and no state statement is sent for
a write or a search.

Under the Postgres authority the state of a spec that says `pg_state` (the document
index's) is Postgres's alone: each function here sends `pg_state`'s statement in place of
ClickHouse's, and Postgres decides each write under the held row's lock, so the order
above holds on every cluster shape. An org's state read there holds each row's
namespace, slot and value alone, which is all its callers read, and a request whose
legs miss the cache together share one read. The memory index's state stays in
ClickHouse in both modes, and it alone writes the `purge` and `size` slots.
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import time
from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime
from typing import Any, NamedTuple

from server.core import instances, pg
from server.core.ch import own_write_reads
from server.core.datetimes import as_aware_utc, utc_now
from server.core.error_summary import error_summary
from server.core.logging_config import log_value
from server.core.repo_base import _CHClient, _default_client
from server.core.schema import vector_index_ddl
from server.core.vectors.index import pg_state
from server.core.vectors.index.domain import (
    BUILD,
    BUILD_TIMES,
    DROP_PENDING,
    FILL_STARTED_AT,
    FILL_TIME_LIMIT_SECONDS,
    HNSW,
    METHOD,
    PURGE,
    PURGE_DUE,
    PURGE_WINDOW_SECONDS,
    READY,
    READY_AT,
    RESET,
    RESET_ERASURE,
    SIZE,
    STATE_CACHE_SECONDS,
    IndexSpec,
    IndexState,
    build_targets,
    index_state,
)
from server.core.vectors.index.domain import (
    indexed_namespaces as indexed_in,
)

log = logging.getLogger(__name__)

# The statement's read of the slot's newest row sees a row another replica wrote.
STATE_WRITE_SETTINGS: dict[str, Any] = {"select_sequential_consistency": 1}

_STATE_COLUMNS = "(org, namespace, slot, value, detail, actor, written_at)"
# An erasure's reset whose partition drop is still to come, by its `detail`.
_PENDING_DETAIL = (
    f"JSONExtractString(detail, 'reason') = '{RESET_ERASURE}' "
    f"AND JSONExtractString(detail, 'drop') = '{DROP_PENDING}'"
)
# A reset whose newest row is an erasure's with its partition drop to come.
_DROP_PENDING = f"slot = '{RESET}' AND {_PENDING_DETAIL}"
# The close of a purge window opened now.
_WINDOW_END = "now64(3, 'UTC') + toIntervalSecond({window:UInt32})"
# A reset's version, never older than the slot's newest row: `newest` is that row's
# time, and the epoch for a namespace that holds no reset. A reset run on a replica
# whose clock is behind the one that wrote the row before it still replaces that row.
NEXT_VERSION = "greatest(now64(3), newest + toIntervalMillisecond(1))"


def age_ms_sql(key: str) -> str:
    """Milliseconds since the time a row's `detail` holds under `key`, on ClickHouse's
    clock."""
    return (
        "dateDiff('millisecond', parseDateTime64BestEffortOrNull("
        f"JSONExtractString(detail, '{key}'), 3, 'UTC'), now64(3, 'UTC'))"
    )


def write_layered_sql(t: str, slot: str) -> str:
    """The namespace's `slot` row in the state table `t`, newer than the one it holds.
    Its `detail` is three layers, the later over the earlier: the times named in `keep`
    as the row it replaces holds them, the writer's `detail`, and ClickHouse's own clock
    under each key of `stamp`. So the start of a fill statement is the time of the
    replica that runs the insert, and no writer loses a time another writer stamped: the
    statement reads the held row itself, with sequential consistency."""
    return (
        f"INSERT INTO {t} {_STATE_COLUMNS} "
        f"SELECT {{org:String}}, {{ns:String}}, '{slot}', {{value:String}}, "
        "JSONMergePatch(toJSONString(mapFilter((k, v) -> v != '', mapFromArrays("
        "{keep:Array(String)}, arrayMap(k -> JSONExtractString(held, k), "
        "{keep:Array(String)})))), "
        "{detail:String}, toJSONString(mapFromArrays({stamp:Array(String)}, "
        "arrayMap(k -> toString(now64(3, 'UTC')), {stamp:Array(String)})))), "
        f"{{actor:String}}, {NEXT_VERSION} "
        "FROM (SELECT max(written_at) AS newest, argMax(detail, written_at) AS held "
        f"FROM {t} FINAL "
        f"WHERE org = {{org:String}} AND namespace = {{ns:String}} AND slot = '{slot}')"
    )


def fill_wait_sql(table: str, *, slot: str, limit_s: int) -> str:
    """What is left of `limit_s` since the newest fill start the `slot` rows of an org
    hold under `FILL_STARTED_AT`, in milliseconds, on ClickHouse's clock; `<of>` stands
    for a narrower scope. A row with no fill start waits nothing, and a fill start that
    cannot be read waits the whole limit."""
    limit_ms = limit_s * 1000
    return (
        "WITH parseDateTime64BestEffortOrNull("
        f"JSONExtractString(detail, '{FILL_STARTED_AT}'), 3, 'UTC') AS started "
        f"SELECT max(multiIf(NOT JSONHas(detail, '{FILL_STARTED_AT}'), 0, "
        f"started IS NULL, {limit_ms}, least({limit_ms}, greatest(0, {limit_ms} - "
        "dateDiff('millisecond', assumeNotNull(started), now64(3, 'UTC')))))) AS wait_ms "
        f"FROM {table} FINAL WHERE org = {{org:String}}<of> AND slot = '{slot}'"
    )


class StateSql(NamedTuple):
    """The statements on one state table."""

    # The newest row of every slot of the org's namespaces: at most three per namespace
    # whose method was ever set.
    state: str
    # The namespace's `method` row, newer than the one it holds. Its writer writes a
    # `reset` of the namespace before a row that says `hnsw`.
    write_method: str
    # One row for each namespace. Only an erasure's own request (it carries `drop`) is
    # written over a drop that is still to come: that erasure writes a later reset, and
    # its resume finds the namespace by the row left here.
    write_reset: str
    # Every namespace of the deployment whose method is `hnsw`: an embedding rebuild
    # replaces every index at once. Not over a drop that is still to come, as above.
    write_reset_every_index: str
    # The namespaces of the org whose newest reset is an erasure's with its drop to come.
    pending_drops: str
    # What is left of a fill statement's time limit since the newest fill start a
    # `build` row of these namespaces recorded, in milliseconds, on ClickHouse's clock.
    # A fill start that cannot be read waits the whole limit.
    fill_wait: str
    # The same over every namespace of the org: a fill statement of a namespace that
    # holds no row of an erased user yet may have read that user's rows.
    fill_wait_org: str
    # One row per namespace that holds a state row: the newest row of each slot, and
    # every age the build decides on, computed from ClickHouse's own clock. Of every
    # namespace of the deployment (the build is one worker for every org), of one, and
    # of every namespace of one org (what a search reads before it trusts an index).
    build_states: str
    build_state: str
    org_build_states: str
    # A `build` row, in the layers of `write_layered_sql`.
    write_build: str
    # The graph bytes the builds recorded for every other namespace of the deployment
    # whose method is `hnsw` and whose index is ready, or has been and is catching up:
    # the room they take in ClickHouse's index cache. One sum, so no caller reads
    # another namespace.
    other_graph_bytes: str
    # The same over every namespace, for the index of another table.
    graph_bytes: str
    # A `purge` or a `size` row of the namespace, newer than the one it holds: each slot
    # has one row a namespace, so the request or the count is the newest one.
    write_purge: str
    write_size: str
    # A `purge_due` row of the namespace, newer than the one it holds, whose `detail`
    # holds `due_at`: the window's length from now, or `due_by` or the held row's
    # `due_at` still to come when sooner, on ClickHouse's clock, so a writer that read
    # the state before another wrote a sooner close never pushes that window later.
    write_purge_due: str


@functools.cache
def sql(spec: IndexSpec) -> StateSql:
    """The statements on the spec's state table."""
    t = spec.state_table
    fill_wait = fill_wait_sql(t, slot=BUILD, limit_s=FILL_TIME_LIMIT_SECONDS)
    build_state = (
        "SELECT org, namespace, "
        f"anyIf(value, slot = '{METHOD}') AS method, "
        f"anyIf(age_ms, slot = '{METHOD}') AS method_age_ms, "
        f"anyIf(toUnixTimestamp64Milli(written_at), slot = '{RESET}') AS reset, "
        f"anyIf({_PENDING_DETAIL}, slot = '{RESET}') AS reset_pending, "
        f"anyIf(value, slot = '{BUILD}') AS build, "
        f"anyIf(detail, slot = '{BUILD}') AS build_detail, "
        f"anyIf(age_ms, slot = '{BUILD}') AS build_age_ms, "
        f"anyIf(written_at, slot = '{BUILD}') AS build_written_at, "
        f"anyIf(JSONExtractString(detail, 'reason'), slot = '{RESET}') AS reset_reason, "
        f"if(countIf(slot = '{PURGE}') > 0, anyIf(age_ms, slot = '{PURGE}'), NULL) "
        "AS purge_age_ms, "
        f"if(countIf(slot = '{PURGE_DUE}') > 0, anyIf(age_ms, slot = '{PURGE_DUE}'), NULL) "
        "AS purge_due_age_ms, "
        f"anyIf({age_ms_sql('due_at')}, slot = '{PURGE_DUE}') AS purge_due_past_ms, "
        + ", ".join(
            f"anyIf({age_ms_sql(key)}, slot = '{BUILD}') AS {key}_age_ms" for key in BUILD_TIMES
        )
        + " FROM (SELECT org, namespace, slot, value, detail, written_at, "
        "dateDiff('millisecond', written_at, now64(3)) AS age_ms "
        f"FROM {t} FINAL<where>) GROUP BY org, namespace ORDER BY org, namespace"
    )
    newest = (
        f"FROM (SELECT max(written_at) AS newest FROM {t} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND slot = '<slot>')"
    )
    return StateSql(
        state=(
            f"SELECT namespace, slot, value, detail, written_at FROM {t} FINAL "
            "WHERE org = {org:String}"
        ),
        write_method=(
            f"INSERT INTO {t} {_STATE_COLUMNS} "
            f"SELECT {{org:String}}, {{ns:String}}, '{METHOD}', {{value:String}}, '{{}}', "
            f"{{actor:String}}, {NEXT_VERSION} "
            f"FROM (SELECT max(written_at) AS newest FROM {t} FINAL "
            f"WHERE org = {{org:String}} AND namespace = {{ns:String}} AND slot = '{METHOD}')"
        ),
        write_reset=(
            f"INSERT INTO {t} {_STATE_COLUMNS} "
            f"SELECT {{org:String}}, ns, '{RESET}', '', {{detail:String}}, {{actor:String}}, "
            f"{NEXT_VERSION} "
            "FROM (SELECT arrayJoin({ns:Array(String)}) AS ns) AS asked LEFT JOIN ("
            f"SELECT namespace, written_at AS newest, {_PENDING_DETAIL} AS pending "
            f"FROM {t} FINAL "
            f"WHERE org = {{org:String}} AND namespace IN {{ns:Array(String)}} AND slot = '{RESET}'"
            ") AS held ON held.namespace = asked.ns "
            "WHERE JSONHas({detail:String}, 'drop') OR NOT pending"
        ),
        write_reset_every_index=(
            f"INSERT INTO {t} {_STATE_COLUMNS} "
            f"SELECT indexed.org, indexed.namespace, '{RESET}', '', {{detail:String}}, "
            f"{{actor:String}}, {NEXT_VERSION} "
            f"FROM (SELECT org, namespace FROM {t} FINAL "
            f"WHERE slot = '{METHOD}' AND value = '{HNSW}') AS indexed LEFT JOIN ("
            f"SELECT org, namespace, written_at AS newest, {_PENDING_DETAIL} AS pending "
            f"FROM {t} FINAL WHERE slot = '{RESET}'"
            ") AS held ON held.org = indexed.org AND held.namespace = indexed.namespace "
            "WHERE NOT pending"
        ),
        pending_drops=(
            f"SELECT namespace FROM {t} FINAL "
            f"WHERE org = {{org:String}} AND {_DROP_PENDING} ORDER BY namespace"
        ),
        fill_wait=fill_wait.replace("<of>", " AND namespace IN {ns:Array(String)}"),
        fill_wait_org=fill_wait.replace("<of>", ""),
        build_states=build_state.replace("<where>", ""),
        build_state=build_state.replace(
            "<where>", " WHERE org = {org:String} AND namespace = {ns:String}"
        ),
        org_build_states=build_state.replace("<where>", " WHERE org = {org:String}"),
        write_build=write_layered_sql(t, BUILD),
        other_graph_bytes=(
            "SELECT sum(JSONExtractUInt(detail, 'graph_bytes')) AS bytes "
            f"FROM {t} FINAL "
            f"WHERE slot = '{BUILD}' AND (value = '{READY}' OR JSONHas(detail, '{READY_AT}')) "
            "AND (org, namespace) != ({org:String}, {ns:String}) AND (org, namespace) IN ("
            f"SELECT org, namespace FROM {t} FINAL "
            f"WHERE slot = '{METHOD}' AND value = '{HNSW}')"
        ),
        graph_bytes=(
            "SELECT sum(JSONExtractUInt(detail, 'graph_bytes')) AS bytes "
            f"FROM {t} FINAL "
            f"WHERE slot = '{BUILD}' AND (value = '{READY}' OR JSONHas(detail, '{READY_AT}')) "
            f"AND (org, namespace) IN (SELECT org, namespace FROM {t} FINAL "
            f"WHERE slot = '{METHOD}' AND value = '{HNSW}')"
        ),
        write_purge=(
            f"INSERT INTO {t} {_STATE_COLUMNS} "
            f"SELECT {{org:String}}, {{ns:String}}, '{PURGE}', '', {{detail:String}}, "
            f"{{actor:String}}, {NEXT_VERSION} " + newest.replace("<slot>", PURGE)
        ),
        write_size=(
            f"INSERT INTO {t} {_STATE_COLUMNS} "
            f"SELECT {{org:String}}, {{ns:String}}, '{SIZE}', '', {{detail:String}}, "
            f"{{actor:String}}, {NEXT_VERSION} " + newest.replace("<slot>", SIZE)
        ),
        write_purge_due=(
            f"INSERT INTO {t} {_STATE_COLUMNS} "
            f"SELECT {{org:String}}, {{ns:String}}, '{PURGE_DUE}', '', "
            f"toJSONString(map('due_at', toString(least({_WINDOW_END}, "
            f"ifNull({{due_by:Nullable(DateTime64(3, 'UTC'))}}, {_WINDOW_END}), "
            f"if(held_due > now64(3, 'UTC'), assumeNotNull(held_due), {_WINDOW_END}))))), "
            f"{{actor:String}}, {NEXT_VERSION} "
            "FROM (SELECT max(written_at) AS newest, parseDateTime64BestEffortOrNull("
            "JSONExtractString(argMax(detail, written_at), 'due_at'), 3, 'UTC') AS held_due "
            f"FROM {t} FINAL "
            f"WHERE org = {{org:String}} AND namespace = {{ns:String}} AND slot = '{PURGE_DUE}')"
        ),
    )


def in_postgres(spec: IndexSpec) -> bool:
    """Whether the spec's state is Postgres's: the document index's under the Postgres
    authority. Decided in the process, before any statement."""
    return spec.pg_state and pg.enabled()


def disabled(spec: IndexSpec) -> bool:
    """Whether the index is turned off for the deployment (the spec's cap is 0). No
    writer then writes an index row and no search reads an index, whatever a `method`
    row says, and the index build drops every partition."""
    return spec.cap() == 0


# --- The statements ---


async def read_state(
    spec: IndexSpec, org: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The newest row of every slot of the org's namespaces; from Postgres, each one's
    namespace, slot and value alone."""
    if in_postgres(spec):
        return await pg_state.read_state(org)
    return await (ch or _default_client()).query_all(sql(spec).state, params={"org": org})


async def declared_width(spec: IndexSpec, *, ch: _CHClient | None = None) -> int:
    """The vector width the index of the spec's index table is declared for; 0 when the
    table holds no such index."""
    row = await (ch or _default_client()).query_one(
        vector_index_ddl.DECLARED,
        {"table": spec.index_name, "name": vector_index_ddl.INDEX_NAME},
    )
    return vector_index_ddl.declared_width(str(row["type_full"])) if row else 0


async def write_reset(
    spec: IndexSpec,
    org: str,
    namespaces: Sequence[str],
    *,
    detail: str,
    actor: str,
    ch: _CHClient | None = None,
) -> None:
    """One `reset` row for each namespace, newer than the reset the namespace holds."""
    if not namespaces:
        return
    if in_postgres(spec):
        await pg_state.write_reset(org, namespaces, detail=detail, actor=actor)
        return
    await (ch or _default_client()).execute(
        sql(spec).write_reset,
        params={"org": org, "ns": list(namespaces), "detail": detail, "actor": actor},
        settings=STATE_WRITE_SETTINGS,
    )


async def write_reset_every_index(
    spec: IndexSpec, *, detail: str, actor: str, ch: _CHClient | None = None
) -> None:
    """One `reset` row for every namespace of the deployment whose method is `hnsw`."""
    if in_postgres(spec):
        await pg_state.write_reset_every_index(detail=detail, actor=actor)
        return
    await (ch or _default_client()).execute(
        sql(spec).write_reset_every_index,
        params={"detail": detail, "actor": actor},
        settings=STATE_WRITE_SETTINGS,
    )


async def read_pending_drops(
    spec: IndexSpec, org: str, *, ch: _CHClient | None = None
) -> list[str]:
    """The org's namespaces whose newest reset is an erasure's with its drop to come."""
    if in_postgres(spec):
        return await pg_state.pending_drops(org)
    rows = await (ch or _default_client()).query_all(sql(spec).pending_drops, params={"org": org})
    return [str(r["namespace"]) for r in rows]


async def read_fill_wait(
    spec: IndexSpec, org: str, namespaces: Sequence[str] | None, *, ch: _CHClient | None = None
) -> float:
    """How long until no fill statement of these namespaces' builds can still commit,
    or of every namespace of the org for None; 0.0 with no `build` row or none that
    filled inside the limit."""
    if in_postgres(spec):
        return await pg_state.fill_wait_seconds(
            org, namespaces, slot=BUILD, limit_s=FILL_TIME_LIMIT_SECONDS
        )
    client = ch or _default_client()
    if namespaces is None:
        row = await client.query_one(sql(spec).fill_wait_org, params={"org": org})
    elif namespaces:
        row = await client.query_one(
            sql(spec).fill_wait, params={"org": org, "ns": list(namespaces)}
        )
    else:
        return 0.0
    return int((row or {}).get("wait_ms") or 0) / 1000


async def build_states(spec: IndexSpec, *, ch: _CHClient | None = None) -> list[IndexState]:
    """What the state table holds for every namespace of the deployment. Postgres
    gives no state for a namespace that holds only postings rows, where ClickHouse gives
    one with every slot empty: nothing acts on such a state."""
    if in_postgres(spec):
        return await pg_state.build_states()
    rows = await (ch or _default_client()).query_all(sql(spec).build_states)
    return [index_state(row) for row in rows]


async def build_state(
    spec: IndexSpec, org: str, namespace: str, *, ch: _CHClient | None = None
) -> IndexState:
    """What the state table holds for one namespace now; every slot empty when it
    holds no row of it."""
    if in_postgres(spec):
        return await pg_state.build_state(org, namespace)
    rows = await (ch or _default_client()).query_all(
        sql(spec).build_state, params={"org": org, "ns": namespace}
    )
    return index_state(rows[0] if rows else {"org": org, "namespace": namespace})


async def org_build_states(
    spec: IndexSpec, org: str, *, ch: _CHClient | None = None
) -> list[IndexState]:
    """What the state table holds for every namespace of the org."""
    if in_postgres(spec):
        return await pg_state.org_build_states(org)
    rows = await (ch or _default_client()).query_all(
        sql(spec).org_build_states, params={"org": org}
    )
    return [index_state(row) for row in rows]


async def write_build(
    spec: IndexSpec,
    org: str,
    namespace: str,
    value: str,
    *,
    detail: str,
    keep: Sequence[str] = (),
    stamp: Sequence[str] = (),
    actor: str,
    ch: _CHClient | None = None,
) -> None:
    """The namespace's `build` row, newer than the one it holds: `detail`, over the
    times of the held row named in `keep`, with ClickHouse's clock under each key of
    `stamp`."""
    if in_postgres(spec):
        await pg_state.write_build(
            org, namespace, value, detail=detail, keep=keep, stamp=stamp, actor=actor
        )
        return
    await (ch or _default_client()).execute(
        sql(spec).write_build,
        params={
            "org": org,
            "ns": namespace,
            "value": value,
            "detail": detail,
            "keep": list(keep),
            "stamp": list(stamp),
            "actor": actor,
        },
        settings=STATE_WRITE_SETTINGS,
    )


async def write_method(
    spec: IndexSpec,
    org: str,
    namespace: str,
    value: str,
    *,
    actor: str,
    ch: _CHClient | None = None,
) -> None:
    """The namespace's `method` row, newer than the one it holds."""
    if in_postgres(spec):
        await pg_state.write_method(org, namespace, value, actor=actor)
        return
    await (ch or _default_client()).execute(
        sql(spec).write_method,
        params={"org": org, "ns": namespace, "value": value, "actor": actor},
        settings=STATE_WRITE_SETTINGS,
    )


async def other_graph_bytes(
    specs: Sequence[IndexSpec],
    spec: IndexSpec,
    org: str,
    namespace: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """The graph bytes of the deployment's ready indexes, the index of `spec` for this
    namespace left out: the graphs of every index table in `specs` share ClickHouse's
    index cache. A spec whose index is turned off for the deployment is not read."""
    client = ch or _default_client()
    total = 0
    for each in specs:
        if disabled(each):
            continue
        if in_postgres(each):
            total += await pg_state.graph_bytes_held(
                leave_out=(org, namespace) if each == spec else None
            )
            continue
        statement = sql(each).other_graph_bytes if each == spec else sql(each).graph_bytes
        row = await client.query_one(statement, {"org": org, "ns": namespace})
        total += int((row or {}).get("bytes") or 0)
    return total


async def write_size(
    spec: IndexSpec,
    org: str,
    namespace: str,
    *,
    detail: str,
    actor: str,
    ch: _CHClient | None = None,
) -> None:
    """The namespace's `size` row, newer than the one it holds: the memory index's."""
    if in_postgres(spec):
        raise ValueError("only the memory index writes a size row")
    await (ch or _default_client()).execute(
        sql(spec).write_size,
        params={"org": org, "ns": namespace, "detail": detail, "actor": actor},
        settings=STATE_WRITE_SETTINGS,
    )


# --- The cached state of an org ---


@dataclass(frozen=True)
class _State:
    """What one read of an org's state holds."""

    rows: list[dict[str, Any]]
    indexed: frozenset[str]  # the namespaces whose method is `hnsw`
    width: int  # the declared index's vector width; 0 with no such namespace or index

    @functools.cached_property
    def values(self) -> dict[tuple[str, str], str]:
        """The value of each `(namespace, slot)`, built at the first lookup of this
        read: a caller on a request's path asks for its own namespaces and walks no
        row of the org."""
        return {
            (str(r.get("namespace") or ""), str(r.get("slot") or "")): str(r.get("value") or "")
            for r in self.rows
        }


class Verified(NamedTuple):
    """What a search reads of an org's indexes, as one read found them."""

    states: dict[str, IndexState]  # by namespace
    # Milliseconds since the newest beat of a process below the migration, as the read
    # of the fleet before this one found it.
    below_age_ms: int
    read_at: float  # this process's monotonic clock, before the read began

    def indexed(self, namespace: str) -> bool:
        """Whether the namespace's method is `hnsw`."""
        state = self.states.get(namespace)
        return state is not None and state.method == HNSW

    def refusal(self, namespace: str, *, model: str, width: int) -> str:
        """Why a search of `model` at `width` may not read the index of a namespace
        whose method is `hnsw` now; '' when it may (`IndexState.refusal`)."""
        return self.states[namespace].refusal(
            model=model,
            width=width,
            below_age_ms=self.below_age_ms,
            later_ms=int((time.monotonic() - self.read_at) * 1000),
        )


_cache: dict[tuple[IndexSpec, str], tuple[float, _State]] = {}
# A read of an org's state in flight in Postgres, which a miss beside it waits for.
_reading: dict[tuple[IndexSpec, str], asyncio.Future[_State | None]] = {}
# The fleet's newest beat below each spec's migration, with when this process read it,
# and the state of each org read beside it.
_fleet: dict[IndexSpec, tuple[float, int]] = {}
_verified: dict[tuple[IndexSpec, str], Verified] = {}


def reset_cache() -> None:
    """Tests only."""
    _cache.clear()
    _reading.clear()
    _fleet.clear()
    _verified.clear()


def forget(spec: IndexSpec, org: str) -> None:
    """Drop what this process holds of the org's state: the process that changed a
    namespace's method reads the change at its next write and search, every other one
    within the cache period."""
    _cache.pop((spec, org), None)
    _reading.pop((spec, org), None)
    _verified.pop((spec, org), None)


def _read_ended(key: tuple[IndexSpec, str], done: asyncio.Future[_State | None]) -> None:
    if _reading.get(key) is done:
        del _reading[key]


async def _state(spec: IndexSpec, org: str, *, fresh: bool = False) -> _State | None:
    """The org's state, from the cache unless `fresh`; None when it cannot be read.
    From Postgres a miss waits for a read of the org already in flight: a search's
    vector and lexical legs miss together. A fresh read is its own, begun after its
    caller asked."""
    hit = _cache.get((spec, org))
    if not fresh and hit is not None and hit[0] > time.monotonic():
        return hit[1]
    if fresh or not in_postgres(spec):
        return await _read(spec, org, fresh=fresh)
    key = (spec, org)
    reading = _reading.get(key)
    if reading is None:
        reading = _reading[key] = asyncio.ensure_future(_read(spec, org, fresh=False))
        reading.add_done_callback(functools.partial(_read_ended, key))
    # A caller cancelled leaves the read to the others.
    return await asyncio.shield(reading)


async def _read(spec: IndexSpec, org: str, *, fresh: bool) -> _State | None:
    """The org's state read now and kept; None when it cannot be read."""
    now = time.monotonic()
    from server.core.ch import get_client

    if getattr(get_client(), "_client", "absent") is None:
        return None  # no connection yet: as unreadable as a failed read
    try:
        # A fresh read is of rows another replica may just have written or deleted.
        with own_write_reads() if fresh else nullcontext():
            rows = await read_state(spec, org)
        indexed = indexed_in(rows)
        width = await declared_width(spec) if indexed else 0
    except Exception as e:  # noqa: BLE001 — an unreadable state is "no index", never an error
        log.warning(
            "vector index state unreadable for org %s; no index: %s",
            log_value(org),
            error_summary(e),
        )
        return None
    state = _State(rows, indexed, width)
    _cache[(spec, org)] = (now + STATE_CACHE_SECONDS, state)
    return state


async def state_rows(
    spec: IndexSpec, org: str, *, fresh: bool = False
) -> list[dict[str, Any]] | None:
    """The newest row of every slot of `org`'s namespaces; None when they cannot be
    read, which no caller may take for a state that turns an index on. `fresh` reads
    them now, for a caller that acts on a namespace having no index."""
    state = await _state(spec, org, fresh=fresh)
    return None if state is None else state.rows


async def slot_values(spec: IndexSpec, org: str) -> dict[tuple[str, str], str] | None:
    """The value of each `(namespace, slot)` of `org`'s state, built once for the read
    that is kept; None when the state cannot be read, which no caller may take for a
    state that turns anything on."""
    state = await _state(spec, org)
    return None if state is None else state.values


async def indexed_namespaces(spec: IndexSpec, org: str) -> frozenset[str]:
    """The namespaces of `org` whose method is `hnsw`; none when the state is
    unreadable or the index is turned off for the deployment."""
    if disabled(spec):
        return frozenset()
    state = await _state(spec, org)
    return frozenset() if state is None else state.indexed


async def index_targets(spec: IndexSpec, org: str) -> dict[str, tuple[str, int]]:
    """The model and width each namespace of `org` takes index rows of, from its build
    row (`build_targets`); none when the state is unreadable or the index is turned off
    for the deployment, and no statement at all in that last case."""
    if disabled(spec):
        return {}
    state = await _state(spec, org)
    return {} if state is None else build_targets(state.rows)


async def index_width(spec: IndexSpec, org: str) -> int:
    """The vector width an index row of `org` must have: the width the table's index
    is declared for. 0, which no vector has, when the state is unreadable, the table
    holds no index, no namespace of the org has one or the index is turned off for the
    deployment."""
    if disabled(spec):
        return 0
    state = await _state(spec, org)
    return 0 if state is None else state.width


async def verified_states(spec: IndexSpec, org: str) -> Verified | None:
    """The state of the org's indexes for a search; None when the state or the fleet
    cannot be read, which no caller may take for an index it may read. The fleet's
    beat is one value for the deployment: it is read once for every org and kept
    `STATE_CACHE_SECONDS`, and each org's state is read once beside it and dropped with
    it, so no search decides on a state or a beat older than that period. The beat is
    read first and passed as it was read: its age is then the smaller beside a row's
    by the time between the two reads, so that time never makes a row look newer than
    the beat. Each read is timed from before it began, and the state is read with
    sequential consistency: a row written on another replica before the read is in it,
    which is what a drop that waits `SEARCH_HOLD_SECONDS` after such a row relies on."""
    from server.core.ch import get_client

    try:
        now = time.monotonic()
        fleet = _fleet.get(spec)
        if fleet is None or now - fleet[0] >= STATE_CACHE_SECONDS:
            below_age_ms, _live = await instances.read_below(get_client(), spec.migration)
            fleet = _fleet[spec] = (now, below_age_ms)
            for key in [key for key in _verified if key[0] == spec]:
                del _verified[key]
        hit = _verified.get((spec, org))
        if hit is not None:
            return hit
        now = time.monotonic()
        with own_write_reads():
            states = await org_build_states(spec, org)
    except Exception as e:  # noqa: BLE001 — an unreadable state or fleet is "no index to read", never an error
        log.warning(
            "vector index state unreadable for org %s; searches scan: %s",
            log_value(org),
            error_summary(e),
        )
        return None
    found = Verified({s.namespace: s for s in states}, fleet[1], now)
    if _fleet.get(spec) is fleet:  # a search that read the fleet again meanwhile keeps its own
        _verified[(spec, org)] = found
    return found


async def request_reset(
    spec: IndexSpec,
    org: str,
    namespaces: Sequence[str],
    reason: str,
    *,
    actor: str,
    drop: str = "",
    ch: _CHClient | None = None,
) -> None:
    """Ask for the index of each namespace to be built again from an empty partition.
    `drop` is an erasure's: whether its partition drop is still to come. A namespace
    with no index gets a row all the same: it is read only where a method row is."""
    detail: dict[str, str] = {"reason": reason}
    if drop:
        detail["drop"] = drop
    await write_reset(
        spec, org, namespaces, detail=json.dumps(detail, sort_keys=True), actor=actor, ch=ch
    )


async def pending_drops(spec: IndexSpec, org: str) -> list[str]:
    """The org's namespaces whose newest reset is an erasure's with its drop to come:
    what a saga that stopped before its second reset left."""
    with own_write_reads():
        return await read_pending_drops(spec, org)


async def fill_wait_seconds(spec: IndexSpec, org: str, namespaces: Sequence[str] | None) -> float:
    """How long a partition drop of these namespaces waits, or an erasure's read of
    the org's whole index for None: what is left of a fill statement's time limit
    since the newest fill start their `build` rows hold, by ClickHouse's clock. 0.0
    when no build filled inside the limit."""
    with own_write_reads():
        return await read_fill_wait(spec, org, namespaces)


async def request_reset_every_index(
    spec: IndexSpec, reason: str, *, actor: str, ch: _CHClient | None = None
) -> None:
    """Ask for every index of the deployment to be built again."""
    await write_reset_every_index(spec, detail=json.dumps({"reason": reason}), actor=actor, ch=ch)


async def _has_method(spec: IndexSpec, org: str, namespace: str) -> bool:
    """Whether a purge request of the namespace is written: the index is on for the
    deployment and the org's state gives the namespace a `method` row, or cannot be
    read. A namespace with no method row has no writer copying a row into an index, and
    a method set later comes with a reset, whose build drops the partitions once every
    writer reads that method."""
    if disabled(spec):
        return False
    state = await _state(spec, org)
    return state is None or any(
        r.get("namespace") == namespace and r.get("slot") == METHOD for r in state.rows
    )


async def request_purge(
    spec: IndexSpec, org: str, namespace: str, *, actor: str, ch: _CHClient | None = None
) -> None:
    """Ask for the namespace's index to be built again at its next audit: a writer
    deleted source rows whose vector copies the index still holds. Nothing while the
    index is turned off for the deployment: the build then drops every partition. Nor
    for a namespace the org's state gives no `method` row: no writer copies a row into
    it, and a method set later comes with a reset, whose build drops the partitions
    once every writer reads that method. An unreadable state writes the request. A
    failed write raises, so the caller's delete is not answered as done."""
    if not await _has_method(spec, org, namespace):
        return
    await _write_purge(spec, org, namespace, actor=actor, ch=ch or _default_client())


async def _write_purge(
    spec: IndexSpec, org: str, namespace: str, *, actor: str, ch: _CHClient
) -> None:
    await ch.execute(
        sql(spec).write_purge,
        params={"org": org, "ns": namespace, "detail": "{}", "actor": actor},
        settings=STATE_WRITE_SETTINGS,
    )


async def request_purge_within(
    spec: IndexSpec,
    org: str,
    namespace: str,
    *,
    actor: str,
    due_by: datetime | None = None,
    ch: _CHClient | None = None,
) -> None:
    """Join the namespace's purge window: the next audit after the window closes builds
    the index again, once for every automatic purge of the window. Nothing where
    `request_purge` writes nothing; nothing when a `purge` request newer than the build's
    start is pending, or a `purge_due` one newer than it closes no later than `due_by` (any,
    with None). Else one `purge_due` row whose window closes `PURGE_WINDOW_SECONDS` from
    now, or at `due_by` or the pending row's close when that is sooner: a window is only
    ever pulled in. `due_by` may be naive UTC, as a ClickHouse time reads. A state that
    cannot be read writes a `purge` row, which the next audit answers: a window it could
    not read may have closed with its rebuild still owed. A failed write raises."""
    if not await _has_method(spec, org, namespace):
        return
    client = ch or _default_client()
    try:
        with own_write_reads():
            held = await build_state(spec, org, namespace, ch=client)
    except Exception as e:  # noqa: BLE001 — an unread state asks for the rebuild now
        log.warning("purge window of %s/%s not read: %s", log_value(org), log_value(namespace), e)
        await _write_purge(spec, org, namespace, actor=actor, ch=client)
        return
    if due_by is None:
        if held.purge_pending():
            return
    elif held.purged_since_start() or held.purge_due_by(
        # a time read from ClickHouse is naive UTC
        int((as_aware_utc(due_by) - utc_now()).total_seconds() * 1000)
    ):
        return
    await client.execute(
        sql(spec).write_purge_due,
        params={
            "org": org,
            "ns": namespace,
            "window": PURGE_WINDOW_SECONDS,
            "due_by": due_by,
            "actor": actor,
        },
        settings=STATE_WRITE_SETTINGS,
    )
