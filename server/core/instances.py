"""loom.instances: one heartbeat row per running Loom process.

Every process writes its row at boot and every `LOOM_INSTANCE_HEARTBEAT_SECONDS`:
its build and schema version (the build's last migration number), the
fingerprints of what must match across the deployment
(`deployment_config.fingerprints`), whether it serves traffic, the workers
lease it contends for right now and its start time. `heartbeat_at` is the server's
clock. A row not renewed for three intervals, or one its process marked
stopped at shutdown, is not live.

The live rows give the rate limiter its replica count (the hosts of serving
rows), the workers lease the newer builds contending for it
(`leader.newer_build`) and the leader the configurations still in service
(`deployment_config.publish`). Each beat also compares this process with the
published snapshot (`deployment_config.check`) and runs the `on_beat` read (the
workers lease, `leader.read_holder`).

The table is KeeperMap, one key per process that the leader sweeps an hour after
it stops beating, except the newest key of each schema version, kept for good so
`read_below` can tell when an older build last ran.

Under the Postgres authority each beat also upserts the process's row of the Postgres table
`loom.cell_heartbeats` (its `LOOM_CELL`, tenancy mode, fingerprint and the keys beside it,
`cell_row`), the values the `loom cell` commands (prepare, attach, update) compare across a
cell's live processes (docs/architecture/cells.md), and the leader deletes the rows an hour
past their last beat. The upsert is pooled and commits after the local flush, so a stalled
synchronous standby holds no beat; the next beat rewrites a row a failover lost. It runs in
a task the beat starts, so a wait for a pooled connection holds no instance row, and a beat
starts none while the last one still waits. Under the ClickHouse authority no cell can run
and no process writes one. A workers child, which writes no instance row, runs only that
cell heartbeat in its own loop (`start_cell_heartbeat`, with `LOOM_CELL` set): the commands
pick heartbeats by instance row, so none reads the child's yet.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import socket
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal
from functools import cache
from typing import Any

from server.core import (
    cell,
    cell_router,
    deployment_config,
    election_fence,
    org_registry,
    pg,
    readiness,
)
from server.core.background import create_deferred_task, detached_task
from server.core.ch import heartbeat_slot, query_tag, set_query_tag
from server.core.election_fence import Term
from server.settings import settings

log = logging.getLogger(__name__)

TABLE = "loom.instances"
CELL_TABLE = "loom.cell_heartbeats"
QUERY_TAG = "instances.heartbeat"

# A row is live while its last beat is younger than this many intervals.
_LIVE_INTERVALS = 3
# How often the leader drops the instance keys of processes gone an hour, all but the
# newest of each schema version, and under the Postgres authority their cell rows.
_PRUNE_EVERY_S = 600.0
# How old a row's last beat is before the leader drops it. A contract across builds,
# not a tunable: attach reads stopped rows back that far (`read_recent`) while the leader
# that sweeps them may run another build, so a change is a design change of its own.
PRUNE_AFTER_S = 3600  # not a setting: a contract across builds

# The cell row's upsert (`cell_row()`), stamped on the Postgres clock.
_UPSERT_CELL = (
    f"INSERT INTO {CELL_TABLE} (instance_id, cell, tenancy_mode, fingerprint, heartbeat_at) "
    "VALUES ($1, $2, $3, $4, now()) ON CONFLICT (instance_id) DO UPDATE SET "
    "cell = excluded.cell, tenancy_mode = excluded.tenancy_mode, "
    "fingerprint = excluded.fingerprint, heartbeat_at = excluded.heartbeat_at"
)
_SWEEP_CELL_ROWS = (
    f"DELETE FROM {CELL_TABLE} WHERE heartbeat_at < now() - make_interval(secs => $1) "
    f"AND {election_fence.fence(2, 3)}"
)
_CELL_ROWS = (
    f"SELECT instance_id, cell, tenancy_mode, fingerprint FROM {CELL_TABLE} "
    "WHERE instance_id = ANY($1::text[])"
)

# (pid, instance id, start time) of this process.
_process: tuple[int, str, datetime] | None = None
_label = ""


def _no_lease() -> str:
    return ""


async def _no_read(_ch: Any) -> None:
    pass


_workers_lease: Callable[[], str] = _no_lease
_on_beat: Callable[[Any], Awaitable[None]] = _no_read
_pruned_at = -math.inf  # monotonic counts from boot: a fresh host prunes at once
# (monotonic read time, the live rows of this deployment); None = never read.
_live: tuple[float, list[dict[str, Any]]] | None = None
_live_seq = 0
_live_cached_seq = 0
# This process's cell upsert still in flight, if any (`_send_cell_beat`).
_cell_beating: asyncio.Task[None] | None = None


def _this_process() -> tuple[int, str, datetime]:
    """Fresh per process, a forked worker included."""
    global _process
    if _process is None or _process[0] != os.getpid():
        _process = (os.getpid(), uuid.uuid4().hex, datetime.now(UTC))
    return _process


def instance_id() -> str:
    return _this_process()[1]


def _host() -> str:
    try:
        return socket.gethostname() or "unknown"
    except OSError:
        return "unknown"


@cache
def schema_version() -> int:
    """This build's last migration number."""
    from server.core.paths import MIGRATIONS_DIR
    from server.core.schema.journal import migration_number

    return max((migration_number(f.name) or 0 for f in MIGRATIONS_DIR.glob("*.sql")), default=0)


def row(*, stopped: bool = False) -> dict[str, Any]:
    return {
        "instance_id": instance_id(),
        "deployment": int(bool(settings.deployment)),
        "label": _label,
        "host": _host(),
        "pid": os.getpid(),
        "build_commit": settings.build_commit,
        "schema_version": schema_version(),
        # A draining or drifted process, or one the cell gate refuses, answers no traffic:
        # the live replicas' rate-limit shares leave it out.
        "serving": int(
            bool(settings.serves_traffic)
            and not readiness.draining()
            and not deployment_config.drift()
            and not cell.gate_reason()
        ),
        "workers_lease": _workers_lease(),
        **deployment_config.fingerprints(settings),
        "started_at": _this_process()[2],
        "stopped": int(stopped),
    }


def live_window_s() -> float:
    return _LIVE_INTERVALS * float(settings.instance_heartbeat_seconds)


def boot_allowance_s() -> float:
    """How long a booting process takes to report its first cell row and its first router
    answer: two beats and one router read."""
    return 2 * float(settings.instance_heartbeat_seconds) + float(settings.cell_router_timeout_s)


async def beat(ch: Any, *, stopped: bool = False) -> None:
    """Write this process's row. A KeeperMap insert replaces the key."""
    await ch.insert(TABLE, [row(stopped=stopped)])


def _attach_observation(participant_id: str) -> dict[str, Any] | None:
    """Unsupported lifecycle or sub-millisecond cadence reports no attach capability."""
    from server.core.provider_process import participant_proof
    from server.core.retirement import get_gate

    role = get_gate().role
    if role not in ("server", "worker"):
        return None
    try:
        proof = participant_proof()
    except ValueError:
        return None
    period = Decimal(str(settings.instance_heartbeat_seconds))
    # A role is installed, so the proof is certified or empty (/proc unreadable).
    if not proof or not period.is_finite():
        return None
    numerator, denominator = period.as_integer_ratio()
    period_ms, remainder = divmod(numerator * 1000, denominator)
    if remainder:
        return None
    return {
        "protocol": 1,
        "role": role,
        "participant_id": participant_id,
        "host_proof": proof,
        "keys_fp": deployment_config.fingerprints(settings)["keys_fp"],
        "accepting": not cell.gate_reason(),
        "period_ms": period_ms,
    }


def cell_row() -> dict[str, Any]:
    """What this process reports about its cell (`loom.cell_heartbeats`). Beside the
    fingerprint's version and fields, its JSON carries keys no fingerprint compares
    (docs/architecture/cells.md, "The heartbeat's keys"): `serves` (LOOM_SERVES_TRAFFIC
    on a server, false on a worker), `attach_observation` (this process's guarded birth),
    `participant_id` (this process's registered provider identity), `marked`
    (whether this process's pooled sessions keep the tenancy marker, null until a
    cell-state read lands), and with LOOM_CELL set, until the `first` row is read and then
    on a first cell only, `router` and `router_why` (`cell_router.router_key`)."""
    from server.core.provider_process import process_identity
    from server.core.retirement import get_gate

    participant_id = str(process_identity())
    reported = {
        **cell.as_value(cell.mine()),
        "serves": bool(settings.serves_traffic) and get_gate().role != "worker",
        "participant_id": participant_id,
        "attach_observation": _attach_observation(participant_id),
        "marked": cell.marked(),
        **cell_router.router_key(),
    }
    return {
        "instance_id": instance_id(),
        "cell": settings.cell,
        "tenancy_mode": cell.reported_mode(),
        "fingerprint": json.dumps(reported, sort_keys=True),
    }


def _cell_values() -> tuple[str, str, str, str]:
    row = cell_row()
    return row["instance_id"], row["cell"], row["tenancy_mode"], row["fingerprint"]


async def cell_beat() -> None:
    """Upsert this process's cell row. It commits after the local flush, as the cell's
    reader acknowledgements do: a stalled synchronous standby holds no beat, and a beat a
    failover loses costs what a missed one does, since the next one rewrites the row."""
    async with pg.transaction() as conn:
        await conn.execute(org_registry.LOCAL_COMMIT)
        await conn.execute(_UPSERT_CELL, *_cell_values())


async def _logged_cell_beat() -> None:
    try:
        await cell_beat()
    except Exception as e:  # noqa: BLE001 — the next beat rewrites the row
        log.warning("cell heartbeat failed: %s: %s", type(e).__name__, e)


def _send_cell_beat() -> None:
    """Start this beat's cell upsert in a task of its own, unless the last one still waits,
    so a wait for a pooled connection holds no instance row: that row stops counting as live
    three intervals after its last beat (`live_window_s`)."""
    global _cell_beating
    if _cell_beating is None or _cell_beating.done():
        # Detached, not deferred: `drain_task_sets` would find a deferred one pending
        # whenever the pool is slow.
        _cell_beating = detached_task(_logged_cell_beat(), name="loom-cell-heartbeat")


async def _cell_loop() -> None:
    set_query_tag(QUERY_TAG)
    while True:
        await asyncio.sleep(float(settings.instance_heartbeat_seconds))
        await _logged_cell_beat()


async def start_cell_heartbeat() -> asyncio.Task[None]:
    """Write the workers child's first cell heartbeat, then refresh it every interval
    in the returned task; a failed first write raises, so the child does not boot."""
    await cell_beat()
    return asyncio.create_task(_cell_loop(), name="loom-worker-cell-heartbeat")


async def read_cell_rows(ids: list[str], conn: Any = None) -> dict[str, dict[str, Any]]:
    """The cell rows of these processes by instance id (`cell`, `tenancy_mode`,
    `fingerprint`), on `conn` or else the pool."""
    rows = await (pg.fetch if conn is None else conn.fetch)(_CELL_ROWS, ids)
    return {str(r["instance_id"]): dict(r) for r in rows}


async def read_live(ch: Any, *, all_deployments: bool = False) -> list[dict[str, Any]]:
    """Newest live beat per process. Ordinary reads cache this process's kind;
    security checks can include every process sharing the database."""
    global _live, _live_seq, _live_cached_seq
    _live_seq += 1
    seq = _live_seq
    rows = await ch.query_all(
        f"""
        SELECT instance_id,
               argMax(host, heartbeat_at) AS host,
               argMax(label, heartbeat_at) AS label,
               argMax(build_commit, heartbeat_at) AS build_commit,
               argMax(schema_version, heartbeat_at) AS schema_version,
               argMax(serving, heartbeat_at) AS serving,
               argMax(workers_lease, heartbeat_at) AS workers_lease,
               argMax(settings_fp, heartbeat_at) AS settings_fp,
               argMax(keys_fp, heartbeat_at) AS keys_fp,
               argMax(config_fp, heartbeat_at) AS config_fp,
               argMax(stopped, heartbeat_at) AS last_stopped,
               toString(min(started_at)) AS started_at,
               toString(max(heartbeat_at)) AS last_beat
        FROM {TABLE}
        WHERE ({{all_deployments:Bool}} OR deployment = {{dep:UInt8}})
          AND heartbeat_at > now64(3) - toIntervalMillisecond({{ms:UInt32}})
        GROUP BY instance_id
        HAVING last_stopped = 0
        """,
        params={
            "all_deployments": all_deployments,
            "dep": int(bool(settings.deployment)),
            "ms": int(live_window_s() * 1000),
        },
    )
    out = [dict(r) for r in rows]
    if not all_deployments and seq >= _live_cached_seq:
        _live_cached_seq = seq
        _live = (time.monotonic(), out)
    return out


async def read_recent(
    ch: Any, *, window_s: float, since: str | None = None
) -> list[dict[str, Any]]:
    """Every process of every deployment sharing this ClickHouse whose last beat plus
    `window_s` reaches past `since` (a ClickHouse `DateTime64(3)` as text), or past now
    without one: stopped rows included, which `read_live` drops. `stopped` is its
    newest row's flag, `started` its start time, `live` whether that row is inside the
    live window and not stopped, and `booted` whether the process started more than
    `boot_allowance_s()` ago, all judged in ClickHouse."""
    rows = await ch.query_all(
        f"""
        SELECT instance_id,
               argMax(keys_fp, heartbeat_at) AS keys_fp,
               argMax(stopped, heartbeat_at) AS stopped,
               toString(max(heartbeat_at)) AS last_beat,
               toString(min(started_at)) AS started,
               max(heartbeat_at) > now64(3) - toIntervalMillisecond({{live:UInt32}})
                   AND stopped = 0 AS live,
               min(started_at) < now64(3) - toIntervalMillisecond({{boot:UInt32}}) AS booted
        FROM {TABLE}
        GROUP BY instance_id
        HAVING max(heartbeat_at) + toIntervalMillisecond({{wide:UInt32}})
               > if({{since:String}} = '', now64(3), toDateTime64({{since:String}}, 3))
        """,
        params={
            "live": int(live_window_s() * 1000),
            "boot": int(boot_allowance_s() * 1000),
            "wide": int(window_s * 1000),
            "since": since or "",
        },
    )
    return [dict(r) for r in rows]


async def read_below(ch: Any, migration: int) -> tuple[int, bool]:
    """The processes of every deployment sharing this ClickHouse that run a schema
    below `migration`, stopped ones included: the milliseconds since the newest of their
    beats, kept for good (`_prune`), and whether one of them is live, both judged in
    ClickHouse. With no such process the age is the time since the epoch."""
    row = await ch.query_one(
        f"""
        SELECT dateDiff('millisecond', max(heartbeat_at), now64(3)) AS newest_age_ms,
               countIf(heartbeat_at > now64(3) - toIntervalMillisecond({{live:UInt32}})
                       AND stopped = 0) AS live
        FROM {TABLE}
        WHERE schema_version < {{migration:UInt32}}
        """,
        {"live": int(live_window_s() * 1000), "migration": migration},
    )
    if row is None:
        raise ValueError(f"{TABLE} returned no row")
    return int(row["newest_age_ms"]), bool(row["live"])


def live_rows() -> list[dict[str, Any]]:
    """The live rows as of the last read; none before the first read or once
    that read is older than the live window (ClickHouse unreachable)."""
    if _live is None or time.monotonic() - _live[0] > live_window_s():
        return []
    return _live[1]


def every_live_replica_at(migration: int) -> bool:
    """Whether every live replica of this deployment runs `migration` or later, as of
    the last read. A table that migration adds is written only then: an older replica's
    erasure has no step for it, so a row written while one serves could outlive an
    erasure it runs. Unknown (no recent heartbeat read) counts as no."""
    live = live_rows()
    return bool(live) and all(int(r["schema_version"] or 0) >= migration for r in live)


def live_hosts() -> int | None:
    """Distinct hosts with a live serving row in this deployment, as of the
    last read: a workers-only process (LOOM_SERVES_TRAFFIC=false) shares no
    load. None outside the deployment, or when no such row was read."""
    if not settings.deployment:
        return None
    hosts = len({r.get("host") for r in live_rows() if r.get("serving")})
    return hosts or None


async def _prune(ch: Any, term: Term) -> None:
    """Drop the KeeperMap keys of processes gone an hour, but the newest of each schema
    version: `read_below` tells from it when an older build last ran, however long ago
    that was; and under the Postgres authority the cell rows an hour old, fenced by the
    leader's `term`. Leader only."""
    global _pruned_at
    if time.monotonic() - _pruned_at < _PRUNE_EVERY_S:
        return
    _pruned_at = time.monotonic()
    # Each table's sweep stands alone: one failing leaves the other to run.
    try:
        await ch.execute(
            "ALTER TABLE loom.instances DELETE "
            f"WHERE heartbeat_at < now64(3) - toIntervalSecond({PRUNE_AFTER_S}) "
            "AND (schema_version, heartbeat_at) NOT IN "
            "(SELECT schema_version, max(heartbeat_at) FROM loom.instances "
            "GROUP BY schema_version)"
        )
    except Exception as e:  # noqa: BLE001 — a later sweep retries
        log.warning("instance row sweep failed: %s", e)
    if pg.enabled():
        # In a task of its own, as the reader sweep: a pool wait holds no beat.
        create_deferred_task(_sweep_cell_rows(term), name="cell-heartbeat-sweep")


async def _sweep_cell_rows(term: Term) -> None:
    try:
        with election_fence.bound(term):
            await pg.execute(_SWEEP_CELL_ROWS, PRUNE_AFTER_S, *election_fence.fence_args())
    except Exception as e:  # noqa: BLE001 — a later sweep retries
        log.warning("cell heartbeat sweep failed: %s", e)


async def tick(ch: Any, *, term: Term | None) -> None:
    """One beat: write the row, read the live ones, read what `on_beat` reads (the workers
    lease), start the cell row's upsert under the Postgres authority, compare this process
    with the published configuration and, on the leader, publish this one when the
    deployment has moved to it and sweep old keys. `term` is the workers election's term
    when this process leads (`leader.leading_term()`, read once at the beat's start), else
    None: the leader's sweeps run in it, so a beat that outlives its term writes nothing to
    Postgres. Never raises."""
    live: list[dict[str, Any]] | None = None
    try:
        with heartbeat_slot():
            await beat(ch)
            live = await read_live(ch)
    except Exception as e:  # noqa: BLE001 — a missed beat must not stop the loop
        log.warning("instance heartbeat failed: %s: %s", type(e).__name__, e)
    if live is not None:  # the beat reached ClickHouse
        try:
            await _on_beat(ch)
        except Exception as e:  # noqa: BLE001 — a missed read must not stop the loop
            log.warning("instance beat read failed: %s: %s", type(e).__name__, e)
    # Only the `loom cell` commands read the cell row, and a cell needs the Postgres
    # authority: a ClickHouse-only process writes none.
    if pg.enabled():
        _send_cell_beat()
    await deployment_config.check(ch)
    if term is None:
        return
    if live is not None:
        await deployment_config.publish(ch, live=live, published_by=_label)
        await _prune(ch, term)  # each table's sweep catches its own failure
    org_registry.sweep_readers(term)  # Postgres, in a task of its own


async def publish_config(ch: Any) -> None:
    """The leader's publish at boot or on winning the lease (`tick` retries it)."""
    with query_tag(QUERY_TAG):
        try:
            live = await read_live(ch)
        except Exception as e:  # noqa: BLE001 — the next beat retries
            log.warning(
                "deployment config not published: live instances unread: %s: %s",
                type(e).__name__,
                e,
            )
            return
        await deployment_config.publish(ch, live=live, published_by=_label)


async def _loop(ch: Any, leading: Callable[[], Term | None]) -> None:
    set_query_tag(QUERY_TAG)
    while True:
        await asyncio.sleep(float(settings.instance_heartbeat_seconds))
        await tick(ch, term=leading())


async def start(
    ch: Any,
    leading: Callable[[], Term | None],
    *,
    label: str,
    workers_lease: Callable[[], str] = _no_lease,
    on_beat: Callable[[Any], Awaitable[None]] = _no_read,
) -> asyncio.Task[None]:
    """Beat and check once before the process serves, then on a timer. `leading` gives,
    at each beat, the term this process leads the deployment in (None when it does not);
    `label` is the process's LOOM_INSTANCE_LABEL; `workers_lease` says, at each beat,
    the lease it contends for ('' when none); `on_beat` is a read each beat runs."""
    global _label, _workers_lease, _on_beat
    _label = label
    _workers_lease = workers_lease
    _on_beat = on_beat
    with query_tag(QUERY_TAG):
        await tick(ch, term=leading())
    return asyncio.create_task(_loop(ch, leading), name="loom-instance-heartbeat")


# A shutdown's stop write gets this long: past it the row ages out instead.
STOP_S = 5.0
# The lifespan's shutdown drains (supervisor, write drains, judge, scores,
# emitter, HTTP pool) together get at most this, counted from before the stop
# write; participant retirement and the client close run after it whatever
# happened. With the ready delay and uvicorn's graceful timeout it sizes
# `stop_grace_period` (docs/operations/deployment.md).
SHUTDOWN_DRAIN_BUDGET_S = 40.0


async def stop(ch: Any) -> None:
    """Mark this process's row stopped, so it stops counting at once; best effort,
    within `STOP_S`."""
    from server.core.ch import statement_timeout

    try:
        async with asyncio.timeout(STOP_S):
            with query_tag(QUERY_TAG), statement_timeout(STOP_S), heartbeat_slot():
                await beat(ch, stopped=True)
    except Exception as e:  # noqa: BLE001 — shutdown goes on; the row ages out
        log.warning("instance row not marked stopped: %s: %s", type(e).__name__, e)


def _reset_for_tests() -> None:
    global _live, _live_seq, _live_cached_seq, _pruned_at, _on_beat, _cell_beating
    _live = None
    _cell_beating = None
    _live_seq = 0
    _live_cached_seq = 0
    _pruned_at = -math.inf
    _on_beat = _no_read


__all__ = [
    "CELL_TABLE",
    "PRUNE_AFTER_S",
    "TABLE",
    "beat",
    "boot_allowance_s",
    "cell_beat",
    "cell_row",
    "instance_id",
    "live_hosts",
    "live_rows",
    "live_window_s",
    "publish_config",
    "read_cell_rows",
    "read_live",
    "read_recent",
    "schema_version",
    "start",
    "start_cell_heartbeat",
    "stop",
    "tick",
]
