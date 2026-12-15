"""The state gauge probes: the ClickHouse readings behind the observable gauges
`metrics_gauges.register_state_gauges` wires, each on its own clock.

The fast probe (per-replica counters) runs in every process; the whole-table
censuses run where the supervisor lease is.
"""

from __future__ import annotations

import functools
import logging
import time
from collections.abc import Callable
from datetime import UTC
from typing import Any

from server.core import pg
from server.core.ch_errors import error_code
from server.core.event_source import ALL_EVENTS
from server.core.naming import not_reserved_sql
from server.core.schema.preflight import CLUSTER_DOESNT_EXIST
from server.observability import integrity_census
from server.observability.budget import SPEND_MARK_SQL
from server.observability.otel_probe_client import _probe_client
from server.observability.state_inputs import state_inputs
from server.settings import settings
from server.workers import leader as _leader

log = logging.getLogger(__name__)


def _probe_state() -> dict[str, Any]:
    """One cheap ClickHouse round-trip for every state gauge.

    Deliberately a single query rather than one per gauge: the metric reader
    exports every 3s, and the caller wraps this in a 30s TTL cache, so the
    steady-state cost is two queries a minute regardless of gauge count. No
    statement here reads a table's rows. On the lease holder the integrity
    census (`_probe_invariants_cached`) rides along on its own clocks.

    `loom.*` here, unlike the rest of this module, which writes to `default`.
    """
    client = _probe_client()
    row = client.query(
        """
        SELECT
            -- The vector table's rows as a scan reads them, unmerged versions and
            -- tombstoned rows included, from the parts' metadata: no table row is read.
            (SELECT sumIf(rows, NOT startsWith(name, 'patch')) FROM system.parts
             WHERE database = {loom_db:String} AND table = 'memory_embeddings' AND active)
                AS vectors_stored_rows,
            -- Active patch parts on the vector table. One is enough to
            -- switch the fact leg's codes-first lazy read off (upstream
            -- ClickHouse #119885); the read-side gate follows the same
            -- count, so a non-zero line here is a writer that UPDATEs the
            -- table again or a rebuild not yet run.
            (SELECT countIf(startsWith(name, 'patch')) FROM system.parts
             WHERE database = {loom_db:String} AND table = 'memory_embeddings' AND active)
                AS memory_embeddings_patch_parts,
            -- One-hour windows the audit checkpoint chain has yet to seal. A stalled sealer
            -- reads as a rising line, a backfill as a falling one; 0 when nothing has ever
            -- been sealed. The sealer itself cannot report this when it is down.
            (SELECT if(count() = 0, 0,
                       greatest(dateDiff('hour', max(window_end), now()), 0))
             FROM loom.audit_checkpoints) AS audit_checkpoint_lag_windows,
            -- The start (epoch seconds) of the oldest audit window the verifier has yet
            -- to verify, from its newest progress row: the least of its watermark, its
            -- first pending window and its span in progress. 0 with no progress row.
            (SELECT arrayMin(arrayFilter(x -> x > 0, [JSONExtractInt(subject, 'through'),
                                                     JSONExtractInt(subject, 'pending', 1),
                                                     JSONExtractInt(subject, 'span', 1)]))
             FROM (SELECT subject FROM loom.audit_log
                   WHERE org = '-' AND namespace = '-' AND event_type = 'audit.verify_progress'
                   ORDER BY ts DESC LIMIT 1)) AS audit_verify_open_since,
            -- The HNSW index, as seen by usearch on THIS replica.
            -- `system.events` is per server, so the two counters are
            -- one replica's cumulative totals; a flat searches line beside a
            -- rising adds line means distance computations spent building a
            -- graph that few reads open.
            (SELECT sumIf(value, event = 'USearchSearchCount')
             FROM system.events) AS usearch_searches_total,
            (SELECT sumIf(value, event = 'USearchAddCount')
             FROM system.events) AS usearch_adds_total,
            -- Share of the last 30 minutes' vector reads on this replica that
            -- opened the index at all. Reads 0 while the planner pre-filters on
            -- the tenant key; would read near 1 on a ClickHouse that searches
            -- partially pruned parts. A vector read is classified by the
            -- columns it touched (`system.query_log.columns`), never by its
            -- text: a substring test over the statement text of every logged
            -- query in a 30-minute window reads ~65 KB per row, GBs per probe.
            (SELECT if(count() = 0, 0.,
                       countIf(ProfileEvents['USearchSearchCount'] > 0) / count())
             FROM system.query_log
             WHERE event_time > now() - INTERVAL 30 MINUTE
               AND type = 'QueryFinish'
               AND query_kind = 'Select'
               AND has(tables, concat({loom_db:String}, '.memory_embeddings'))
               AND has(columns, concat({loom_db:String}, '.memory_embeddings.embedding')))
               AS vector_reads_indexed_ratio
        """
    ).result_rows
    if not row:
        return {}
    (
        vectors_stored_rows,
        memory_embeddings_patch_parts,
        audit_checkpoint_lag_windows,
        audit_verify_open_since,
        usearch_searches_total,
        usearch_adds_total,
        vector_reads_indexed_ratio,
    ) = row[0]
    out = {
        "vectors_stored_rows": int(vectors_stored_rows or 0),
        "memory_embeddings_patch_parts": int(memory_embeddings_patch_parts or 0),
        "audit_checkpoint_lag_windows": int(audit_checkpoint_lag_windows or 0),
        "audit_verify_open_since": int(audit_verify_open_since or 0),
        "usearch_searches_total": int(usearch_searches_total or 0),
        "usearch_adds_total": int(usearch_adds_total or 0),
        "vector_reads_indexed_ratio": float(vector_reads_indexed_ratio or 0.0),
    }
    out.update(_probe_invariants_cached())
    return out


# The two levels the census reads beside its walk: a count of system.mutations and one
# worker_status row, on the `otel_invariants_probe_s` clock.
_LEVELS_CACHE: dict[str, Any] = {"at": 0.0, "value": None}


def _census_reads_here() -> bool:
    """A whole-table census is a reading of the deployment,
    not of the process; the process holding the supervisor lease takes it.
    Every other process (a sibling web worker, a pure web replica, an
    isolated bench server with the workers off) skips it and exports no
    point for those series. `otel_census_scope=process` restores one census
    per process."""
    scope = settings.otel_census_scope.strip().lower()
    if scope != "leader":
        return True
    lease = _leader.current()
    return bool(lease is not None and lease.held)


def _census_only(probe: Callable[[], Any]) -> Callable[[], Any]:
    """Wrap a census probe so it runs only where `_census_reads_here()`;
    elsewhere it returns None, which the gauge cache renders as "no
    observation" (never 0). The predicate rides along as `reads_here`, so
    the cache stops exporting the moment this process gives up the lease."""

    @functools.wraps(probe)
    def _run() -> Any:
        return probe() if _census_reads_here() else None

    setattr(_run, "reads_here", _census_reads_here)  # noqa: B010 — a function declares no field
    return _run


def _probe_invariants_cached() -> dict[str, Any]:
    """The census readings, on the lease holder only: the walk's, after its next step
    when one is due (`integrity_census`), and the two levels."""
    if not _census_reads_here():
        # A process that takes the lease again reads the walk from its stored row rather
        # than from what it held before it lost the lease.
        _LEVELS_CACHE.update(at=0.0, value=None)
        integrity_census.forget()
        return {}
    ttl = float(settings.otel_invariants_probe_s)
    now_m = time.monotonic()
    at = float(_LEVELS_CACHE["at"])
    if not at or ttl <= 0 or now_m - at >= ttl:
        # A failed read keeps the last levels until the next try, on the same clock.
        _LEVELS_CACHE["at"] = now_m
        try:
            _LEVELS_CACHE["value"] = _probe_levels()
        except Exception as e:  # noqa: BLE001 — a failed levels read must not drop the fast readings
            log.warning("census levels: read failed (%s: %s)", type(e).__name__, str(e)[:200])
    walk = integrity_census.step_when_due(_probe_client())
    return {**integrity_census.readings(walk), **(_LEVELS_CACHE["value"] or {})}


_LEVELS_SQL = """
SELECT
    -- `system.mutations` is materialised from the shared metadata store on Cloud
    -- (~2 s even for a count of zero rows), too slow for every process's 30 s fast
    -- probe. A pending mutation is a level that moves at ALTER speed; it reads here,
    -- on the census clock, from the lease holder.
    (SELECT count() FROM system.mutations
     WHERE database = {loom_db:String} AND NOT is_done) AS mutations_pending,
    -- A level that drains: the facts the last relink pass found with no link at their
    -- row's current value, which that pass linked, and the links it found without their
    -- row's sort key, which it keyed. The pass after reads 0.
    (SELECT argMax(items_planned, version) FROM loom.worker_status
     WHERE worker = 'graph_relink' AND status IN ('ok', 'idle', 'partial'))
        AS graph_facts_unlinked
"""


def _probe_levels() -> dict[str, Any]:
    """The census's two levels, read whole on every pass of their clock."""
    mutations, unlinked = _probe_client().query(_LEVELS_SQL).result_rows[0]
    return {"mutations_pending": int(mutations or 0), "graph_facts_unlinked": int(unlinked or 0)}


# The code-tier lag census: each configured entry's watermarks, its `clone_head` and
# `tier_lags` rows, and the state and kind of its tier-health records. One small row per
# entry and key of loom.code_index_state (a few MB for thousands of entries), no git:
# the ingest pass counted the lags on the host that holds the mirror.
_CODE_STATE_SQL = """
        SELECT org, namespace, state_key,
               if(startsWith(state_key, 'tier_health:'),
                  if(state_value = '', '',
                     toJSONString(map('state', JSONExtractString(state_value, 'state'),
                                      'kind', JSONExtractString(state_value, 'kind')))),
                  state_value) AS state_value,
               updated_at
        FROM loom.code_index_state FINAL
        WHERE state_key IN {keys:Array(String)} OR startsWith(state_key, 'tier_health:')
"""

# The storage housekeeping readings the operator's DROP steps
# gate on, as gauges. One statement
# over `system.parts` for a closed list of tables — active parts, Wide parts,
# patch parts, rows per mark, bytes on disk — and one over
# `system.view_refreshes` for the refreshable roll-ups. Both read metadata
# only (no loom.* scan); the figures move on merges, so they refresh every
# five minutes. The table list is closed so `loom.table` stays bounded.
STORAGE_TABLES: tuple[str, ...] = (
    "memory_embeddings",
    "memory_evidence",
    "code_term_freq",
    "memory_term_freq",
    "session_summaries",
)

_STORAGE_PARTS_SQL = """
        SELECT table,
               count() AS active_parts,
               countIf(part_type = 'Wide') AS wide_parts,
               countIf(startsWith(name, 'patch')) AS patch_parts,
               sum(rows) AS row_total,
               sum(marks) AS mark_total,
               sum(bytes_on_disk) AS disk_bytes
        FROM system.parts
        WHERE database = {loom_db:String} AND active AND table IN {tables:Array(String)}
        GROUP BY table
"""

# A view outside the schema is named with its alias (loom_telemetry.sli_minute_refresh)
# whatever LOOM_CH_TELEMETRY_DATABASE calls it, as the docs and dashboards do.
_VIEW_REFRESH_SQL = """
        SELECT multiIf(database = {loom_db:String}, view,
                       database = {telemetry_db:String}, concat('loom_telemetry.', view),
                       concat(database, '.', view)) AS view,
               status, last_success_time, exception
        FROM system.view_refreshes
        WHERE database IN ({loom_db:String}, {telemetry_db:String})
"""


# How far the SLI rollup's mark trails now, from its sentinel rows (a range
# read on the sort key). A refresh that runs but lags reads as healthy to the
# refresh gauges while burn-rate windows read nothing; this one shows it.
_SLI_LAG_SQL = """
        SELECT dateDiff('millisecond', max(ingested_hwm), now64(3)) / 1000
        FROM loom_telemetry.sli_minute
        WHERE slo_class = '' AND minute >= toStartOfMinute(now() - toIntervalDay(31))
        HAVING count() > 0
"""

# Ledger request rows of the last day that ClickHouse took before the rollup's
# mark but the rollup did not count, minute by minute: a ledger insert whose
# part committed after the mark had passed its rows (the view waits 70 s for
# that). `mark` is read before `rolled`, so a refresh that commits between the
# two only adds to `rolled`: never a false miss, though that probe can hide a
# real one in those minutes until the next. A ledger row erasure removed makes
# a minute read short, never long. Marked requests are deliberately absent
# from both measurement populations; they are not missing rollup rows.
_SLI_MISSED_SQL = f"""
        WITH (SELECT max(ingested_hwm) FROM loom_telemetry.sli_minute
              WHERE slo_class = '' AND minute >= toStartOfMinute(now() - toIntervalDay(31))
             ) AS mark,
             toStartOfMinute(now() - toIntervalDay(1)) AS since
        SELECT sum(greatest(toInt64(ledger.n) - toInt64(rolled.n), 0))
        FROM (
            SELECT toStartOfMinute(ts) AS minute, count() AS n
            FROM loom.agent_events
            WHERE kind = 'request' AND slo_class != '' AND ts >= since
              AND mirror_marked = 0 AND {not_reserved_sql()}
              AND ingested_at > mark - toIntervalDay(1) AND ingested_at <= mark
            GROUP BY minute
        ) AS ledger
        LEFT JOIN (
            SELECT minute, sum(requests) AS n
            FROM loom_telemetry.sli_minute
            WHERE slo_class != '' AND minute >= since
            GROUP BY minute
        ) AS rolled USING (minute)
"""


# Ledger rows the cost rollup will never count: rows of the last two days
# (UTC) that ClickHouse took before their month's mark but the rollup did not
# fold (an insert whose part committed after the mark had passed its rows), plus
# rows taken in the last day whose `ts` falls before the two months the rollup
# folds. The marks are read before `rolled`, so a refresh that commits between
# the two only adds to `rolled`: never a false miss. Both sides count every row
# of the day, whichever query folded it.
_COST_SENTINEL = "org = '' AND namespace = '' AND agent = '' AND operation = ''"
_COST_MISSED_SQL = f"""
        WITH toStartOfMonth(now('UTC')) AS this_month,
             this_month - toIntervalMonth(1) AS last_month,
             (SELECT max(ingested_hwm) FROM loom.agent_cost_rollup_daily
              WHERE {_COST_SENTINEL} AND day = last_month) AS last_mark,
             (SELECT max(ingested_hwm) FROM loom.agent_cost_rollup_daily
              WHERE {_COST_SENTINEL} AND day = this_month) AS this_mark,
             toDate(now('UTC')) - 1 AS from_day
        SELECT
            (SELECT sum(greatest(toInt64(ledger.n) - toInt64(rolled.n), 0))
             FROM (
                 SELECT toDate(ts, 'UTC') AS day, count() AS n
                 FROM {ALL_EVENTS}
                 WHERE org != '' AND ts >= toDateTime64(from_day, 3, 'UTC')
                   AND ingested_at <= if(ts >= toDateTime64(this_month, 3, 'UTC'),
                                         this_mark, last_mark)
                 GROUP BY day
             ) AS ledger
             LEFT JOIN (
                 SELECT day, countMerge(ops_state) + countMerge(marked_ops_state) AS n
                 FROM loom.agent_cost_rollup_daily
                 WHERE org != '' AND day >= from_day
                 GROUP BY day
             ) AS rolled USING (day))
          + (SELECT count() FROM {ALL_EVENTS}
             WHERE org != '' AND ts < toDateTime64(last_month, 3, 'UTC')
               AND ingested_at > now64(3) - toIntervalDay(1))
"""


# Paid ledger spend (USD) of the three hours before the spend rollup's mark that
# neither the rollup nor the cap reads' tail counts (docs/architecture/cost-budgets.md).
_SPEND_MISSED_SQL = f"""
        WITH ({SPEND_MARK_SQL}) AS mark,
             toStartOfHour(mark - toIntervalHour(3)) AS since
        SELECT sum(greatest(ledger.usd - rolled.usd, 0))
        FROM (
            SELECT toStartOfHour(ts) AS hour, sum(upstream_cost_usd) AS usd
            FROM {ALL_EVENTS}
            WHERE upstream_cost_usd > 0 AND ts >= since
              AND ingested_at > mark - toIntervalHour(3) AND ingested_at <= mark
            GROUP BY hour
        ) AS ledger
        LEFT JOIN (
            SELECT hour, sum(cost_usd) AS usd
            FROM loom.agent_spend_hourly
            WHERE scope = 'n' AND hour >= since
            GROUP BY hour
        ) AS rolled USING (hour)
"""


def _storage_series_from_rows(
    parts_rows: list[Any], refresh_rows: list[Any], *, now: Any
) -> dict[str, list[tuple[float, dict[str, str]]]]:
    """Pure transform of the two storage statements into gauge series."""
    out: dict[str, list[tuple[float, dict[str, str]]]] = {}
    for row in parts_rows:
        table, parts, wide, patch, row_total, mark_total, disk_bytes = row[:7]
        attrs = {"loom.table": str(table)}
        rpm = float(row_total or 0) / float(mark_total) if mark_total else 0.0
        out.setdefault("storage_active_parts", []).append((float(parts or 0), attrs))
        out.setdefault("storage_wide_parts", []).append((float(wide or 0), attrs))
        out.setdefault("storage_patch_parts", []).append((float(patch or 0), attrs))
        out.setdefault("storage_rows_per_mark", []).append((rpm, attrs))
        out.setdefault("storage_bytes_on_disk", []).append((float(disk_bytes or 0), attrs))
    for row in refresh_rows:
        view, status, last_success, exception = row[:4]
        attrs = {"loom.view": str(view)}
        healthy = str(status) == "Scheduled" and not exception
        out.setdefault("storage_view_refresh_scheduled", []).append(
            (1.0 if healthy else 0.0, attrs)
        )
        if last_success is not None:
            ts = last_success if last_success.tzinfo else last_success.replace(tzinfo=UTC)
            age = max(0.0, (now - ts).total_seconds())
            out.setdefault("storage_view_refresh_age_s", []).append((age, attrs))
    return out


def _probe_storage() -> dict[str, list[tuple[float, dict[str, str]]]]:
    """The storage housekeeping gauges; cached five minutes.
    A refused `system.view_refreshes` (a login without the grant, an engine
    without refreshable views) leaves the parts readings in place."""
    import datetime as _dt

    client = _probe_client()
    parts = list(
        client.query(_STORAGE_PARTS_SQL, parameters={"tables": list(STORAGE_TABLES)}).result_rows
    )
    try:
        refreshes = list(client.query(_VIEW_REFRESH_SQL).result_rows)
    except Exception as e:  # noqa: BLE001 — half a reading beats none
        log.debug("view_refreshes probe failed: %s", e)
        refreshes = []
    series = _storage_series_from_rows(parts, refreshes, now=_dt.datetime.now(_dt.UTC))
    try:
        lag = list(client.query(_SLI_LAG_SQL).result_rows)
    except Exception as e:  # noqa: BLE001 — a login without SELECT on loom_telemetry
        log.debug("sli rollup lag probe failed: %s", e)
        lag = []
    if lag:
        series["sli_rollup_lag_s"] = [(float(lag[0][0]), {})]
        try:
            missed = client.query(_SLI_MISSED_SQL).result_rows
        except Exception as e:  # noqa: BLE001 — a login without SELECT on loom.agent_events
            log.debug("sli rollup missed-rows probe failed: %s", e)
        else:
            series["sli_rollup_missed_rows"] = [(float(missed[0][0] or 0), {})]
    try:
        cost_missed = client.query(_COST_MISSED_SQL).result_rows
    except Exception as e:  # noqa: BLE001 — one reading must not cost the others
        log.debug("cost rollup missed-rows probe failed: %s", e)
    else:
        series["cost_rollup_missed_rows"] = [(float(cost_missed[0][0] or 0), {})]
    try:
        spend_missed = client.query(_SPEND_MISSED_SQL).result_rows
    except Exception as e:  # noqa: BLE001 — a login without SELECT on the ledger
        log.debug("spend rollup missed-usd probe failed: %s", e)
    else:
        series["budget_rollup_missed_usd"] = [(float(spend_missed[0][0] or 0), {})]
    return series


# The agent trusts, folded in SQL: the live agents of every active trust (as
# `server.auth.agents._made` counts them for the cap: every live namespace in the trust's
# org carrying its mark, a released one not counted), the trusts at their --max-agents,
# the active trusts, and those that made `surge` agents or more in the last `window`
# seconds. A namespace row's later versions keep its created_at, the agent's
# provisioning time. One row, whatever the number of trusts.
_AGENT_TRUSTS_SQL = f"""
        SELECT sum(made) AS agents,
               countIf(made >= max_agents) AS at_cap,
               count() AS trusts,
               countIf(recent >= {{surge:UInt32}}) AS surging
        FROM (
            SELECT t.org, t.name, t.max_agents AS max_agents,
                   countIf(n.namespace != '') AS made,
                   countIf(n.namespace != ''
                           AND n.created_at >= now() - INTERVAL {{window:UInt32}} SECOND) AS recent
            FROM (
                SELECT org, name, max_agents, concat('machine:', name) AS mark
                FROM loom.machine_identities FINAL
                WHERE active = 1 AND agent_claim != ''
            ) AS t
            LEFT JOIN (
                SELECT org, namespace, mark, created_at
                FROM loom.namespaces FINAL
                ARRAY JOIN tags AS mark
                WHERE startsWith(mark, 'machine:') AND active = 1
            ) AS n ON n.org = t.org AND n.mark = t.mark
            GROUP BY t.org, t.name, t.max_agents
        )
        SETTINGS {integrity_census.FINAL_SINGLE_PASS}
"""


# Under the Postgres authority the trusts live in Postgres and the namespaces in
# ClickHouse: the auth retention worker reads the active agent trusts from Postgres and has
# ClickHouse count the live namespaces each machine mark tags, binding no list (one row
# per mark that tags a live namespace), then joins the two here (`read_agent_trusts`). A
# gauge thread has no event loop to read Postgres on, so the probe exports that reading.
_AGENT_MARKS_SQL = f"""
        SELECT org, mark, count() AS made,
               countIf(created_at >= now() - INTERVAL {{window:UInt32}} SECOND) AS recent
        FROM loom.namespaces FINAL
        ARRAY JOIN tags AS mark
        WHERE startsWith(mark, 'machine:') AND active = 1
        GROUP BY org, mark
        SETTINGS {integrity_census.FINAL_SINGLE_PASS}
"""
# not a setting: the agent trust gauges' cache period (metrics_gauges), which it matches
AGENT_TRUSTS_PERIOD_S = 300.0
_Series = dict[str, list[tuple[float, dict[str, str]]]]
# The worker's last reading and the monotonic time it was taken, and when it last tried.
_agent_trusts: tuple[_Series, float] | None = None
_agent_trusts_tried = 0.0


def _agent_trust_series(
    trusts: list[tuple[str, str, int]], marks: dict[tuple[str, str], tuple[int, int]]
) -> _Series:
    """The four totals of `_AGENT_TRUSTS_SQL` from the trusts (org, name, max_agents) and
    the live namespaces (made, recent) each (org, mark) tags."""
    surge = int(settings.otel_trust_surge_agents)
    counts = [(*marks.get((org, f"machine:{name}"), (0, 0)), cap) for org, name, cap in trusts]
    return {
        "agent_trust_agents": [(float(sum(made for made, _, _ in counts)), {})],
        "agent_trusts_at_cap": [(float(sum(made >= cap for made, _, cap in counts)), {})],
        "agent_trusts": [(float(len(counts)), {})],
        "agent_trusts_surging": [(float(sum(recent >= surge for _, recent, _ in counts)), {})],
    }


async def read_agent_trusts(ch: Any) -> None:
    """Under the Postgres authority, read the agent trusts' totals for the probe to export,
    at most once every `AGENT_TRUSTS_PERIOD_S`, a failed try included."""
    from server.auth import pg_machines

    global _agent_trusts, _agent_trusts_tried
    if _agent_trusts_tried and time.monotonic() - _agent_trusts_tried < AGENT_TRUSTS_PERIOD_S:
        return
    _agent_trusts_tried = time.monotonic()
    trusts = [
        (str(t["org"]), str(t["name"]), int(t["max_agents"]))
        for t in await pg_machines.agent_trusts()
    ]
    rows = await ch.query_all(
        _AGENT_MARKS_SQL, params={"window": settings.otel_trust_surge_window_s}
    )
    marks = {(str(r["org"]), str(r["mark"])): (int(r["made"]), int(r["recent"])) for r in rows}
    _agent_trusts = (_agent_trust_series(trusts, marks), time.monotonic())


def _agent_trusts_fresh() -> bool:
    """Whether this process holds a reading younger than two probe periods: only the
    process that runs the worker does."""
    held = _agent_trusts
    return held is not None and time.monotonic() - held[1] <= 2 * AGENT_TRUSTS_PERIOD_S


def _agent_trusts_read() -> _Series | None:
    """The worker's reading while it is fresh; None (no observation) otherwise."""
    held = _agent_trusts
    return held[0] if held is not None and _agent_trusts_fresh() else None


setattr(_agent_trusts_read, "reads_here", _agent_trusts_fresh)  # noqa: B010 — a function declares no field


def _probe_agent_trusts() -> dict[str, list[tuple[float, dict[str, str]]]]:
    """The agent trusts' deployment totals; cached five minutes."""
    params = {
        "surge": settings.otel_trust_surge_agents,
        "window": settings.otel_trust_surge_window_s,
    }
    rows = _probe_client().query(_AGENT_TRUSTS_SQL, parameters=params).result_rows
    agents, at_cap, trusts, surging = rows[0] if rows else (0, 0, 0, 0)
    return {
        "agent_trust_agents": [(float(agents or 0), {})],
        "agent_trusts_at_cap": [(float(at_cap or 0), {})],
        "agent_trusts": [(float(trusts or 0), {})],
        "agent_trusts_surging": [(float(surging or 0), {})],
    }


# Ops' reads of the document vector index in the last ten minutes, and their vector index
# cache misses, per replica. A worker's statements carry `worker.<name>` and stay out: the
# build's reads load graphs on purpose. `system.query_log` is per server, so the read goes
# through every replica of LOOM_CH_CLUSTER, a name its pattern keeps to [A-Za-z0-9_.-].
_INDEX_CACHE_SQL = """
SELECT hostName() AS replica,
       count() AS reads,
       sum(ProfileEvents['VectorSimilarityIndexCacheMisses']) AS misses
FROM {source}
WHERE event_date >= toDate(now() - INTERVAL 10 MINUTE)
  AND event_time > now() - INTERVAL 10 MINUTE
  AND type = 'QueryFinish'
  AND query_kind = 'Select'
  AND has(tables, concat({{loom_db:String}}, '.chunk_vectors'))
  AND NOT startsWith(log_comment, 'worker.')
GROUP BY replica
SETTINGS skip_unavailable_shards = 1
"""


def _probe_index_cache() -> dict[str, list[tuple[float, dict[str, str]]]]:
    """The document index reads and their cache misses, by replica. With no
    LOOM_CH_CLUSTER, or one this server does not know, this server's alone."""
    client = _probe_client()
    cluster = settings.ch_cluster
    source = f"clusterAllReplicas('{cluster}', system.query_log)" if cluster else "system.query_log"
    try:
        rows = client.query(_INDEX_CACHE_SQL.format(source=source)).result_rows
    except Exception as e:
        if not cluster or error_code(e) != CLUSTER_DOESNT_EXIST:
            raise
        rows = client.query(_INDEX_CACHE_SQL.format(source="system.query_log")).result_rows
    return {
        "document_index_reads": [(float(n), {"replica": str(r)}) for r, n, _ in rows],
        "document_index_cache_misses": [(float(m or 0), {"replica": str(r)}) for r, _, m in rows],
    }


def _state_gauge_probes() -> dict[str, Any]:
    """The probe callables `register_state_gauges` wires, named once."""
    # The fast probe (per-replica counters, 30 s) runs in every process; the whole-table
    # censuses and the replica-wide cache read run where the lease is.
    return {
        "ch_probe": _probe_state,
        "code_probe": _census_only(_probe_code_state),
        "storage_probe": _census_only(_probe_storage),
        # Under the Postgres authority the auth retention worker's reading, exported where
        # that worker runs.
        "agent_trusts_probe": (
            _agent_trusts_read if pg.enabled() else _census_only(_probe_agent_trusts)
        ),
        "index_cache_probe": _census_only(_probe_index_cache),
    }


# The tier-lag series the code probe exports, by the count each reads.
_LAG_SERIES: dict[str, str] = {
    "code_tiers_behind": "behind",
    "code_tiers_measured": "measured",
    "code_tiers_unmeasured": "unmeasured",
    "code_tiers_behind_orgs": "behind_orgs",
    "code_tiers_unmeasured_orgs": "unmeasured_orgs",
}


def _probe_code_state() -> dict[str, list[tuple[float, dict[str, str]]]]:
    """The fleet code-tier lag counts and the entries whose content drift outpaces
    repair (a `reconcile` count of stale paths above what one pass heals), over the
    configured entries this deployment indexes itself: one read of
    loom.code_index_state, no git and no code-row table. Every count exports its zeros,
    one point per tier the deployment runs."""
    inputs = state_inputs()
    entries = {(c.org, c.namespace) for c in inputs.code_repos()}
    keys = [*inputs.code_lag_state_keys, "reconcile"]
    rows = _probe_client().query(_CODE_STATE_SQL, parameters={"keys": keys}).result_rows
    states: dict[tuple[str, str], dict[str, Any]] = {e: {} for e in entries}
    for org, namespace, key, value, updated_at in rows:
        state = states.get((str(org), str(namespace)))
        if state is not None:
            state[str(key)] = {"value": str(value or ""), "updated_at": updated_at}
    counts = inputs.code_tier_lag_counts(states)
    out: dict[str, list[tuple[float, dict[str, str]]]] = {
        series: [(float(c[name]), {"tier": tier}) for tier, c in sorted(counts.items())]
        for series, name in _LAG_SERIES.items()
    }
    heal = settings.code_reconcile_heal_per_pass
    stale = sum(_stale_paths(state) > heal for state in states.values())
    out["code_entries_with_stale_files"] = [(float(stale), {})]
    return out


def _stale_paths(state: dict[str, Any]) -> int:
    """The stale paths the entry's last content reconciliation found; 0 when unread."""
    value = str((state.get("reconcile") or {}).get("value") or "")
    return int(value) if value.isdigit() else 0
