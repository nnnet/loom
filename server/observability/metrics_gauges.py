"""State gauges for Loom — the observable gauges `otel.py` registers once the
MeterProvider exists, and the in-process levels some of them read.

Levels, not events: OTel observable gauges invoke a callback at export time,
so they cost nothing on the request path. Any callback that touches ClickHouse
is cached and never produces inline (`_TTLCache`); the probes behind them are
`otel_probes`. The cardinality rules of `metrics.py` hold here too.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from collections.abc import Callable, Mapping
from functools import partial
from typing import Any

from server.observability.metrics import _short_label
from server.settings import settings as _settings

log = logging.getLogger(__name__)

# Current failure streak per worker, written by the supervisor after every
# pass and read by the `loom.worker.consecutive_failures` gauge callback. A
# plain dict under a lock, not a CH probe: the supervisor already knows the
# number, and a gauge that needs a round-trip to report "the worker is down"
# would go dark exactly when CH is the thing that is down.
_worker_failure_streaks: dict[str, int] = {}
_worker_failure_lock = threading.Lock()
# Failures a pass noted and survived (`pass_context.note_failure`),
# per worker, for the most recent completed pass.
_worker_partial_failures: dict[str, int] = {}
# When each worker's repair walk over loom.memory began (Unix seconds), set at every step
# (`server/memory/workers/repair_walk.py`); a stalled walk shows as a growing age.
_repair_walk_started: dict[str, float] = {}
# The age of the oldest privacy removal not yet purged and when it was read (Unix
# seconds), set at each pass of `knowledge_document_purge`
# (`server/knowledge/workers/document_purge.py`).
_purge_lag: list[tuple[float, float]] = []
# A process reports the lag for this long after its pass read it: one whose worker moved
# to another process stops reporting a stale age.
_PURGE_LAG_FRESH_S = 3600.0  # not a setting: past a pass interval and its deadline
# The decision cascade's lags and when its pass read them (Unix seconds), set at each pass
# of `decision_cascade` (`server/memory/app/decision_cascade.py`), keyed by gauge name:
# the oldest gone document a mined decision still answers for, and the longest wait of a
# decision removed for privacy for its purge.
_lineage_lags: dict[str, tuple[float, float]] = {}
CASCADE_LAG = "loom.decision.cascade.lag_s"
DECISION_PURGE_LAG = "loom.decision.purge.lag_s"
# (compiler tier, scope) -> the summed last runs of the entries this process runs it on
# (`compiler_tier.run_tier`): scope `all`, and `active` for the entries run in 7 days.
_code_tier_sweeps: dict[tuple[str, str], float] = {}
_code_tier_sweep_lock = threading.Lock()
# A workers pod's mirror disk in Postgres mode (`mirrors._publish_mirror_bytes`): heir ->
# the used bytes that member would take were this pod lost, `all` -> the bytes used; and the
# disk's size, None until measured. Empty on every other process.
_code_mirror_bytes: dict[str, int] = {}
_code_mirror_disk: int | None = None
_code_mirror_lock = threading.Lock()

# When the next compaction pass is due, an interval after the start of the last one with
# no failed mask (Unix seconds), from the pass's last look
# (`server/erasure/workers/reclaim.py`), and the monotonic time that reading stops being
# reported.
_compaction_due = 0.0
_compaction_due_until = 0.0


class _TTLCache:
    """Single-value cache so gauge callbacks don't hammer — or wait on — ClickHouse.

    The metric reader exports every 3s. Gauge callbacks that query CH would
    otherwise issue ~20 queries/minute each, forever, to populate a number
    that changes slowly. Backlogs and row counts are fine to see at 30s
    resolution.

    The refresh is stale-while-revalidate in a background thread, never inline.
    The producer behind the state gauges is a multi-join FINAL query against CH
    Cloud that routinely takes longer than the reader's 2.5s export timeout, and
    the callback runs inside `collect()` — producing inline would mean a
    `MetricsTimeoutError` and a dropped export cycle (all instruments, not just
    the gauges) on every cache expiry.
    `get()` returns the last value immediately (None before the first refresh
    lands, and while a census producer's process does not hold the lease,
    `_census_only`; observers must render it as "no observation", not 0) and
    kicks off at most one refresh once the TTL has lapsed.
    """

    def __init__(self, ttl_s: float, producer: Callable[[], Any]) -> None:
        self._ttl = ttl_s
        self._producer = producer
        # A census producer's lease check (`otel_probes._census_only`).
        self._reads_here: Callable[[], bool] | None = getattr(producer, "reads_here", None)
        self._value: Any = None
        self._fetched_at = 0.0
        self._refreshing = False
        self._lock = threading.Lock()

    def _refresh(self) -> None:
        failed = False
        try:
            v = self._producer()
        except Exception as e:  # noqa: BLE001 — never let telemetry break anything
            log.debug("gauge producer failed: %s", e)
            v, failed = None, True
        with self._lock:
            # A failed probe keeps the last reading; a None answer (off the lease) clears it.
            if not failed:
                self._value = v
            # Failures back off for one TTL; skipped censuses remain due.
            skipped = v is None and not failed
            self._fetched_at = 0.0 if skipped else time.monotonic()
            self._refreshing = False

    def get(self) -> Any:
        start = False
        with self._lock:
            # A census another process takes is not this one's to export,
            # whatever it read while it held the lease. In memory, no ClickHouse.
            # Back on the lease, the first read is never fetched and refreshes at once.
            if self._reads_here is not None and not self._reads_here():
                self._value, self._fetched_at = None, 0.0
                return None
            # "Never fetched" is always due: monotonic() counts from boot, so on
            # a host up for less than one TTL (a fresh CI runner, a container
            # started right after a reboot) `now - 0.0 >= ttl` is false and a
            # 15-minute cache would take no first refresh.
            never = self._fetched_at <= 0.0
            if not self._refreshing and (
                never or (time.monotonic() - self._fetched_at) >= self._ttl
            ):
                self._refreshing = start = True
            value = self._value
        if start:
            threading.Thread(target=self._refresh, name="loom-gauge-refresh", daemon=True).start()
        return value


# A census probe returns {key: [(value, {attr: val}), ...]}: one series per bounded
# attribute set (a tier, a table), never per tenant.
CodeSeries = dict[str, list[tuple[float, dict[str, str]]]]


# The storage housekeeping readings, one series per table
# (`loom.table`, a closed list in otel_probes.STORAGE_TABLES) or per refreshable view
# (`loom.view`). Each row names the threshold an operator DROP step waits on.
_STORAGE_GAUGES: tuple[tuple[str, str, str, str], ...] = (
    (
        "loom.ch.table.rows_per_mark",
        "storage_rows_per_mark",
        "sum(rows) / sum(marks) over the active parts of a table ("
        "index_granularity = 256): granularity lands on merge, "
        "so parts written at a coarser granularity read higher until they merge",
        "1",
    ),
    (
        "loom.ch.table.active_parts",
        "storage_active_parts",
        "Active parts of a housekept table",
        "1",
    ),
    (
        "loom.ch.table.wide_parts",
        "storage_wide_parts",
        "Active Wide parts of a table (parts from 128 MiB are written Wide on their next merge)",
        "1",
    ),
    (
        "loom.ch.table.patch_parts",
        "storage_patch_parts",
        "Active patch parts per table; the live vector table must read 0",
        "1",
    ),
    (
        "loom.ch.table.bytes_on_disk",
        "storage_bytes_on_disk",
        "Bytes on disk of the active parts of a housekept table — what a "
        "DROP TABLE of the dead twin gives back",
        "By",
    ),
    (
        "loom.ch.view_refresh.scheduled",
        "storage_view_refresh_scheduled",
        "1 while a refreshable view is Scheduled with no exception, else 0",
        "1",
    ),
    (
        "loom.ch.view_refresh.age_s",
        "storage_view_refresh_age_s",
        "Seconds since a refreshable view's last successful refresh; over 120 "
        "on a one-minute view is a stalled refresh",
        "s",
    ),
    (
        "loom.sli.rollup_lag_s",
        "sli_rollup_lag_s",
        "Seconds loom_telemetry.sli_minute's mark trailed now at the last storage "
        "probe (every five minutes, on the workers-lease holder): about 70 to 130 "
        "when current; more is a rollup catching up, whose newest minutes read empty",
        "s",
    ),
    (
        "loom.sli.rollup_missed_rows",
        "sli_rollup_missed_rows",
        "Ledger request rows of the last day the SLI rollup's mark passed before "
        "their insert committed, so loom_telemetry.sli_minute never counts them "
        "(storage probe, every five minutes); above 0 the SLIs undercount",
        "1",
    ),
    (
        "loom.cost.rollup_missed_rows",
        "cost_rollup_missed_rows",
        "Ledger rows the cost rollup will never count: rows of the last two days its "
        "month's mark passed before their insert committed, and rows taken in the last "
        "day dated before the two months it folds (storage probe, every five minutes). "
        "Affects cost.summary and dashboards, not budgets, which read "
        "loom.agent_spend_hourly",
        "1",
    ),
    (
        "loom.budget.rollup_missed_usd",
        "budget_rollup_missed_usd",
        "Paid ledger spend (USD) of the three hours before loom.agent_spend_hourly's "
        "mark whose insert committed after the mark had passed it, so the cost-cap "
        "reads never count it (storage probe, every five minutes); above 0 the caps "
        "undercount",
        "USD",
    ),
)


def _register_storage_gauges(meter: Any, probe: Callable[[], CodeSeries] | None) -> None:
    """Storage housekeeping gauges. No probe, no gauges.
    Cached five minutes: system.parts metadata, moving on merges."""
    if probe is None:
        return
    cache = _TTLCache(300.0, probe)
    for name, key, description, unit in _STORAGE_GAUGES:
        meter.create_observable_gauge(
            name=name,
            callbacks=[_cached_series(cache, key)],
            description=description,
            unit=unit,
        )


def _register_agent_trust_gauges(meter: Any, probe: Callable[[], CodeSeries] | None) -> None:
    """The workload trusts' deployment totals. No probe, no gauges. Cached five minutes."""
    if probe is None:
        return
    cache = _TTLCache(300.0, probe)
    for name, key, description, unit in (
        (
            "loom.auth.trust_agents",
            "agent_trust_agents",
            "Live agents of the active workload trusts (a released one does not count), "
            "as each trust's --max-agents counts them",
            "{agent}",
        ),
        (
            "loom.auth.trusts",
            "agent_trusts",
            "Active workload trusts with an agent claim",
            "{trust}",
        ),
        (
            "loom.auth.trusts_at_cap",
            "agent_trusts_at_cap",
            "Active workload trusts that have made their --max-agents; every new agent of "
            "such a trust is refused",
            "{trust}",
        ),
        (
            "loom.auth.trusts_surging",
            "agent_trusts_surging",
            "Active workload trusts that made LOOM_OTEL_TRUST_SURGE_AGENTS agents or more in "
            "the last LOOM_OTEL_TRUST_SURGE_WINDOW_S seconds: a leaked issuer key or a "
            "runaway control plane",
            "{trust}",
        ),
    ):
        meter.create_observable_gauge(
            name=name, callbacks=[_cached_series(cache, key)], description=description, unit=unit
        )


def _register_index_cache_gauges(meter: Any, probe: Callable[[], CodeSeries] | None) -> None:
    """The document index reads of the last ten minutes and their vector index cache
    misses, per ClickHouse replica. No probe, no gauges. Cached one minute."""
    if probe is None:
        return
    cache = _TTLCache(60.0, probe)
    meter.create_observable_gauge(
        name="loom.vector_index.document_reads",
        callbacks=[_cached_series(cache, "document_index_reads")],
        description="Statements of the last 10 minutes that read the document vector index "
        "(loom.chunk_vectors) for an op, not for its build, by ClickHouse replica",
        unit="{read}",
    )
    meter.create_observable_gauge(
        name="loom.vector_index.document_cache_misses",
        callbacks=[_cached_series(cache, "document_index_cache_misses")],
        description="VectorSimilarityIndexCacheMisses of those statements, by ClickHouse "
        "replica: one graph a part, so a read misses once for each part whose graph the "
        "replica did not hold",
        unit="{miss}",
    )


def _cached_series(cache: _TTLCache | None, key: str) -> Callable[[Any], Any]:
    """A gauge callback reading one attributed series out of a TTL cache."""

    def _cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        data = (cache.get() if cache is not None else None) or {}
        return [Observation(v, attributes=a) for v, a in data.get(key, [])]

    return _cb


def _level_reading(cache: _TTLCache, key: str) -> Callable[[Any], Any]:
    """A gauge callback reading one unattributed level out of the state probe's cache."""

    def _cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        data = cache.get() or {}
        v = data.get(key)
        return [Observation(v)] if v is not None else []

    return _cb


# When this process started, for the audit verify lag before any progress row exists.
_PROCESS_STARTED = time.time()


def _audit_verify_lag_reading(cache: _TTLCache) -> Callable[[Any], Any]:
    """Seconds since the oldest audit window the verifier has yet to verify, read from
    its durable progress row, so every process reports it whichever one runs the
    verifier, or none does. With no progress row, the seconds since this process
    started; nothing while the verifier is off or before the first reading."""

    def _cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        if not _settings.audit_verifier_enabled:
            return []
        data = cache.get() or {}
        if "audit_verify_open_since" not in data:
            return []
        since = data["audit_verify_open_since"] or _PROCESS_STARTED
        return [Observation(max(time.time() - since, 0.0))]

    return _cb


def _register_backlog_gauges(meter: Any, _reading: Callable[[str], Callable[[Any], Any]]) -> None:
    """Embedding backlog and vector table rows, from the state probe."""
    meter.create_observable_gauge(
        name="loom.embed.pending",
        callbacks=[_reading("embed_pending")],
        description="Live memories that get an embedding and have no vector yet "
        "(episodic, profile and high memories never do) — worker backlog",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.vectors.stored_rows",
        callbacks=[_reading("vectors_stored_rows")],
        description="Rows in the active parts of loom.memory_embeddings, unmerged "
        "versions and tombstoned rows included, as a brute-force scan reads them; "
        "from the parts' metadata",
        unit="{row}",
    )


def _register_process_gauges(meter: Any) -> None:
    """File descriptors, the ClickHouse slot gate, the usage meter's unlanded age, the
    event loop's lag and, under the Postgres authority, the Postgres connections of this
    process; no store is touched."""

    # Process descriptors: fd exhaustion otherwise first shows as every
    # embedding pass failing. Each process
    # reports its own count against its soft limit, so a leak reads as a
    # rising line hours before EMFILE. No store is touched.
    def _fd_cb(which: str) -> Callable[[Any], Any]:
        def _cb(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            open_fds, limit = process_fd_reading()
            value = open_fds if which == "open" else limit
            if value < 0:
                return []
            return [Observation(value)]

        return _cb

    meter.create_observable_gauge(
        name="loom.process.open_fds",
        callbacks=[_fd_cb("open")],
        description="Open file descriptors in this server process; a rising "
        "line is a leak, EMFILE follows when it meets loom.process.fd_limit",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.process.fd_limit",
        callbacks=[_fd_cb("limit")],
        description="Soft file-descriptor limit of this server process",
        unit="1",
    )

    # The disk under the data directory (var/: the code mirrors and checkouts).
    # A repository repack can fill it, and then every write on the host fails;
    # free bytes against total is the alarm's input.
    def _disk_cb(which: str) -> Callable[[Any], Any]:
        def _cb(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            free, total = data_disk_reading()
            value = free if which == "free" else total
            if value < 0:
                return []
            return [Observation(value, attributes={"loom.disk.path": "var"})]

        return _cb

    meter.create_observable_gauge(
        name="loom.host.disk.free_bytes",
        callbacks=[_disk_cb("free")],
        description="Bytes free to the server on the disk that holds var/; "
        "at zero every write on the host fails",
        unit="By",
    )
    meter.create_observable_gauge(
        name="loom.host.disk.total_bytes",
        callbacks=[_disk_cb("total")],
        description="Size of the disk that holds var/",
        unit="By",
    )

    # The ClickHouse slot gate of this process — one semaphore the size of the connection
    # pool. `waiters` above zero for more than a moment is the process running out of
    # connections; `overloaded_total` counts the statements refused with 503 OVERLOADED
    # before they were sent (no pool slot, or no share slot within the class deadline);
    # `timeouts_total` the statements cut at their class deadline; `share_in_use` and
    # `share_waiters` the pool's share (`bulk_share()`). Cumulative counters read as gauges
    # so a panel can `delta()` them; no store is touched.
    def _pool_cb(key: str) -> Callable[[Any], Any]:
        def _cb(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            from server.core.ch import pool_reading

            return [Observation(int(pool_reading().get(key, 0)))]

        return _cb

    for key, desc in (
        ("in_use", "Pooled ClickHouse connections in use by this process"),
        ("waiters", "Statements waiting for a ClickHouse pool slot in this process"),
        ("share_in_use", "Slots of the pool's share in use by this process"),
        ("share_waiters", "Statements waiting for a slot of the pool's share in this process"),
        ("overloaded_total", "Statements refused with 503 OVERLOADED (cumulative)"),
        ("timeouts_total", "Statements cut at their class deadline (cumulative)"),
    ):
        meter.create_observable_gauge(
            name=f"loom.ch.pool.{key}",
            callbacks=[_pool_cb(key)],
            description=desc,
            unit="1",
        )

    # The process admission pools (server/core/admission.py): what each holds, and the
    # requests each refused (cumulative, by reason; too_large is a 413).
    def _admission_cb(key: str, label: str) -> Callable[[Any], Any]:
        def _cb(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            from server.core.admission import reading

            return [Observation(n, attributes={label: name}) for name, n in reading()[key].items()]

        return _cb

    meter.create_observable_gauge(
        name="loom.admission.in_use",
        callbacks=[_admission_cb("in_use", "pool")],
        description="What this process's admission pools hold, by pool: requests, held "
        "calls and uploads in flight, body and upload bytes reserved",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.admission.refused_total",
        callbacks=[_admission_cb("refused_total", "reason")],
        description="Requests this process refused with 429 SERVER_BUSY, by the pool that "
        "was full or tenant_reserve when the pool's tenant reserve refused the org, or with "
        "413 for a body larger than its pool less the tenant reserve (too_large); "
        "cumulative",
        unit="1",
    )

    def _unlanded_cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.observability import usage_meter

        return [Observation(round(usage_meter.unlanded_s(), 1))]

    meter.create_observable_gauge(
        name="loom.meter.unlanded_s",
        callbacks=[_unlanded_cb],
        description="Age, seconds, of this process's oldest usage-meter increment no "
        "flush has landed; 0 when every increment has landed",
        # an annotation unit: an OTLP-to-Prometheus export names it loom_meter_unlanded_s
        unit="{second}",
    )

    def _loop_lag_cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.observability import loop_lag

        worst = loop_lag.take_worst_ms()
        return [] if worst is None else [Observation(round(worst, 1))]

    meter.create_observable_gauge(
        name="loom.event_loop.lag_ms",
        callbacks=[_loop_lag_cb],
        description="The longest a timer on this server process's event loop ran late "
        "since the last export: the wait a request sees before its time starts",
        unit="ms",
    )
    # Under the ClickHouse authority too: an erasure reaches a pre-copy's Postgres.
    if _settings.pg_dsn:
        _register_pg_pool_gauges(meter)
        _register_scan_pool_gauges(meter)


def _register_pg_pool_gauges(meter: Any) -> None:
    """This process's Postgres connections (server/core/pg.py): the pool, the sessions
    it opens outside it by class, and the refusals of each with 503 OVERLOADED. A
    connect that fails is an outage, counted with POSTGRES_UNAVAILABLE, never here.
    Each process exports its own series under its service.instance.id (host:pid)."""

    def _pool_cb(key: str) -> Callable[[Any], Any]:
        def _cb(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            from server.core.pg import pool_reading

            return [Observation(int(pool_reading()[key]))]

        return _cb

    for key, desc in (
        ("in_use", "Pooled Postgres connections in use by this process"),
        ("idle", "Pooled Postgres connections open and idle in this process"),
        ("size", "Pooled Postgres connections open in this process"),
        ("max", "Most pooled Postgres connections this process opens"),
        ("waiters", "Tasks waiting for a pooled Postgres connection in this process"),
    ):
        meter.create_observable_gauge(
            name=f"loom.pg.pool.{key}", callbacks=[_pool_cb(key)], description=desc, unit="1"
        )

    def _dedicated_cb(key: str) -> Callable[[Any], Any]:
        def _cb(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            from server.core.pg import pool_reading

            return [
                Observation(counts[key], attributes={"class": name})
                for name, counts in pool_reading()["dedicated"].items()
            ]

        return _cb

    meter.create_observable_gauge(
        name="loom.pg.dedicated.in_use",
        callbacks=[_dedicated_cb("in_use")],
        description="Postgres sessions this process holds open outside the pool, by class",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.pg.dedicated.max",
        callbacks=[_dedicated_cb("max")],
        description="Most Postgres sessions this process opens outside the pool, by class",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.pg.dedicated.idle_locks",
        callbacks=[_dedicated_cb("idle_locks")],
        description="Idle source lock sessions this process keeps for the next source "
        "write, counted in loom.pg.dedicated.in_use, by class",
        unit="1",
    )

    def _overloaded_cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.core.pg import pool_reading

        return [
            Observation(count, attributes={"kind": kind})
            for kind, count in pool_reading()["overloaded_total"].items()
        ]

    meter.create_observable_gauge(
        name="loom.pg.overloaded_total",
        callbacks=[_overloaded_cb],
        description="Waits for a pooled Postgres connection or a dedicated session that ran "
        "out, by kind (cumulative): a request's wait answers 503 OVERLOADED; proof counts "
        "retirement proofs that waited past their deadline",
        unit="1",
    )


def _register_scan_pool_gauges(meter: Any) -> None:
    """The cell's pool of search scan slots (server/core/scan_slots.py): each process
    exports the pool rows it holds, so their sum over the processes is the cell's."""

    def _pool_held_cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.core.scan_slots import pool_held

        return [Observation(pool_held())]

    def _pool_size_cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        return [Observation(int(_settings.memory_search_cell_pool_slots))]

    meter.create_observable_gauge(
        name="loom.search.pool_slots_held",
        callbacks=[_pool_held_cb],
        description="Rows of the cell's pool of search scan slots this process holds",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.search.pool_slots",
        callbacks=[_pool_size_cb],
        description="Rows in the cell's pool of search scan slots "
        "(LOOM_MEMORY_SEARCH_CELL_POOL_SLOTS)",
        unit="1",
    )


def _register_store_gauges(meter: Any, _reading: Callable[[str], Callable[[Any], Any]]) -> None:
    """Mutations, patch parts, the audit checkpoint chain and the vector index."""
    meter.create_observable_gauge(
        name="loom.ch.mutations_pending",
        callbacks=[_reading("mutations_pending")],
        description="Unfinished ClickHouse mutations — a stuck ALTER shows here",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.memory_embeddings.patch_parts",
        callbacks=[_reading("memory_embeddings_patch_parts")],
        description="Active patch parts on loom.memory_embeddings: "
        "one switches the fact leg's codes-first read off; the read-side gate "
        "follows this count, so non-zero means a writer UPDATEs the table "
        "or a rebuild has not run",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.audit.checkpoint_lag_windows",
        callbacks=[_reading("audit_checkpoint_lag_windows")],
        description="One-hour windows the audit checkpoint chain has yet to seal; "
        "rising = sealer stalled, falling = backfill",
        unit="1",
    )
    # The HNSW index's two ledgers: what it costs (adds)
    # against what it serves (searches), plus the share of recent vector
    # reads that opened it. Per replica; see _probe_state.
    meter.create_observable_gauge(
        name="loom.vector_index.searches_total",
        callbacks=[_reading("usearch_searches_total")],
        description="Cumulative usearch searches on the probed replica; flat while "
        "tenant-filtered reads pre-filter past the index",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.vector_index.adds_total",
        callbacks=[_reading("usearch_adds_total")],
        description="Cumulative vectors added to usearch graphs on the probed "
        "replica — the build cost the index charges on inserts and merges",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.vector_index.reads_indexed_ratio",
        callbacks=[_reading("vector_reads_indexed_ratio")],
        description="Share of the last 30 min of memory_embeddings vector reads "
        "that opened the HNSW index (0 = brute force served them all)",
        unit="1",
    )

    def _failed_builds_cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.core.vectors.index.build import failed_builds

        return [
            Observation(n, attributes={"index": index, "reason": reason})
            for (index, reason), n in failed_builds().items()
        ]

    meter.create_observable_gauge(
        name="loom.vector_index.failed_builds_total",
        callbacks=[_failed_builds_cb],
        description="Vector index builds this process wrote as failed, by index table and "
        "reason (cumulative): cache_too_small when the ready graphs would fill more than "
        "their share of ClickHouse's vector index cache, recall_check_failed below the "
        "recall floor",
        unit="{build}",
    )


def _register_integrity_gauges(meter: Any, _reading: Callable[[str], Callable[[Any], Any]]) -> None:
    """Invariants of the stored data, from the state probe."""
    # --- invariants ------------------------------------------------------
    #
    # These answer "is the data self-consistent", not "how much work is
    # queued". Each description says whether ordinary data reads 0; where it
    # does, a non-zero value is a bug that has already happened.
    meter.create_observable_gauge(
        name="loom.integrity.divergent_entities",
        callbacks=[_reading("divergent_entities")],
        description="Memories whose entities differ between loom.memory and "
        "loom.memory_embeddings — one copy is wrong and which reader you are "
        "decides what you see. Reads above 0 on ordinary data until the entity "
        "extractor's heal copies the entities onto the search documents a write "
        "could not see yet.",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.integrity.orphan_vectors",
        callbacks=[_reading("orphan_vectors")],
        description="Embedded vectors whose memory row is gone — search can "
        "return a hit that resolves to nothing. Should be 0.",
        unit="1",
    )
    # Erasure residue, and the edges deletes keep: only erasure removes entity edges.
    meter.create_observable_gauge(
        name="loom.integrity.orphan_graph_namespaces",
        callbacks=[_reading("orphan_graph_namespaces")],
        description="Namespaces holding entity edges with no live memory and "
        "no live knowledge chunk. Reads above 0 on ordinary data once a "
        "namespace's memories and documents are all deleted: only erasure "
        "removes edges, so an erasure that stopped before its graph step counts too.",
        unit="1",
    )
    # Registry census: live memory with no owner row.
    # Both read 0 only when every namespace holding live rows has a
    # loom.namespaces row (owner, kind, retention policy).
    meter.create_observable_gauge(
        name="loom.integrity.live_ns_unregistered",
        callbacks=[_reading("live_ns_unregistered")],
        description="Namespaces holding live memory rows with no loom.namespaces "
        "row — no owner, kind or retention policy. Should be 0.",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.integrity.live_rows_unregistered",
        callbacks=[_reading("live_rows_unregistered")],
        description="Live memory rows in namespaces with no loom.namespaces row. Should be 0.",
        unit="1",
    )

    # Row-level invariants. `loom integrity-repair` reads
    # the same statements and re-emits the dim-0 rows.
    meter.create_observable_gauge(
        name="loom.integrity.dim0_with_vector",
        callbacks=[_reading("dim0_with_vector")],
        description="Embedding rows holding a vector with embedding_dim = 0 — "
        "stored, embedded, and excluded by every search leg's dim predicate. "
        "Should be 0; `loom integrity-repair --apply` re-emits them.",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.integrity.tombstone_status_drift",
        callbacks=[_reading("tombstone_status_drift")],
        description="Memory rows with tombstoned_at set and status != tombstoned "
        "— dead to readers, alive to anything grouping by status. "
        "Reads above 0 on ordinary data: the expiry sweep's and memory.clear's "
        "tombstones keep the row's status.",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.integrity.active_past_valid_to",
        callbacks=[_reading("active_past_valid_to")],
        description="Active memory rows whose own valid_to has passed. "
        "Reads above 0 on ordinary data: nothing retires a row when its valid_to passes.",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.integrity.high_with_embedding",
        callbacks=[_reading("high_with_embedding")],
        description="Live high-sensitivity memory rows that still have a live "
        "embedding row — a high value one similarity query away. "
        "Should be 0.",
        unit="1",
    )
    # Read from the relink worker's last pass, which links what it finds.
    meter.create_observable_gauge(
        name="loom.integrity.graph_facts_unlinked",
        callbacks=[_reading("graph_facts_unlinked")],
        description="Graph facts the last relink pass found with no row link at their "
        "memory's current value, and linked, plus the row links it found without their "
        "row's sort key, and keyed. Should be 0 from the pass after.",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.integrity.census_walk_seconds",
        callbacks=[_reading("census_walk_seconds")],
        description="How long the integrity census's last finished walk over every "
        "org took: an invariant that reads 0 was read within the last two walks",
        unit="s",
    )


# The fleet tier-lag gauges the code probe exports, one series per tier the
# deployment runs (zeros included), counted over the entries with no tenant-owned
# failing record on the tier.
_CODE_LAG_GAUGES: tuple[tuple[str, str, str, str], ...] = (
    (
        "loom.code.tiers_behind",
        "code_tiers_behind",
        "Entries running a tier whose lag, counted by the ingest pass against the tip it "
        "last fetched, is above LOOM_CODE_STALE_AFTER_COMMITS",
        "{entry}",
    ),
    (
        "loom.code.tiers_measured",
        "code_tiers_measured",
        "Entries running a tier whose lag is known (fetched within two ingest passes, "
        "each LOOM_CODE_INGEST_INTERVAL_SECONDS plus LOOM_CODE_INGEST_MAX_PASS_SECONDS, "
        "and counted against that tip)",
        "{entry}",
    ),
    (
        "loom.code.tiers_unmeasured",
        "code_tiers_unmeasured",
        "Entries running a tier whose lag is not known: not fetched within two ingest "
        "passes, not counted yet, or a count that failed",
        "{entry}",
    ),
    (
        "loom.code.tiers_behind_orgs",
        "code_tiers_behind_orgs",
        "Distinct orgs among the entries loom.code.tiers_behind counts",
        "{org}",
    ),
    (
        "loom.code.tiers_unmeasured_orgs",
        "code_tiers_unmeasured_orgs",
        "Distinct orgs among the entries loom.code.tiers_unmeasured counts",
        "{org}",
    ),
    (
        "loom.code.entries_with_stale_files",
        "code_entries_with_stale_files",
        "Entries whose last content reconciliation found more stale paths than one "
        "reconcile pass heals (LOOM_CODE_RECONCILE_HEAL_PER_PASS): drift outpaces repair",
        "{entry}",
    ),
)


def _register_code_plane_gauges(meter: Any, series: Callable[[str], Callable[[Any], Any]]) -> None:
    """The fleet code-plane counts of the code probe, and the repo config's errors."""
    for name, key, description, unit in _CODE_LAG_GAUGES:
        meter.create_observable_gauge(
            name=name, callbacks=[series(key)], description=description, unit=unit
        )

    # A configuration error is a state: it is logged once per process and
    # this gauge carries whether it still holds.
    def _repos_config_errors_cb(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.observability.state_inputs import state_inputs

        n = state_inputs().repos_config_errors()
        return [Observation(n)] if n is not None else []

    meter.create_observable_gauge(
        name="loom.code.repos_config_errors",
        callbacks=[_repos_config_errors_cb],
        description="Conditions in LOOM_CODE_REPOS_JSON this process could not "
        "use at its last configured_repos() call: invalid JSON (the scalar "
        "single-repo fallback is in force), a nameless entry, a duplicate "
        "namespace. 0 = the configuration parsed clean; no observation = "
        "not evaluated yet in this process. Each condition is logged once.",
        unit="1",
    )


def _register_worker_gauges(meter: Any) -> None:
    """Supervised worker failures and the Langfuse breaker; no store is touched."""

    def _streaks(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        with _worker_failure_lock:
            items = list(_worker_failure_streaks.items())
        return [Observation(n, attributes={"worker": w}) for w, n in items]

    meter.create_observable_gauge(
        name="loom.worker.consecutive_failures",
        callbacks=[_streaks],
        description="Current run of consecutive failed passes per "
        "supervised worker (0 = healthy). The supervisor logs DEGRADED "
        "at 3; this is the alertable form of that line.",
        unit="1",
    )

    def _partials(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        with _worker_failure_lock:
            items = list(_worker_partial_failures.items())
        return [Observation(n, attributes={"worker": w}) for w, n in items]

    meter.create_observable_gauge(
        name="loom.worker.partial_failures",
        callbacks=[_partials],
        description="Failures the most recent completed pass noted and "
        "survived (pass_context.note_failure), per supervised worker. "
        "0 = the last pass was clean.",
        unit="1",
    )

    meter.create_observable_gauge(
        name="loom.knowledge.purge.lag_s",
        callbacks=[_purge_lag_age],
        description="Seconds since the oldest document removed for privacy and not yet "
        "purged left every read, as the knowledge_document_purge pass last read it, aged "
        "since. 0 with none. Reported for an hour after that pass, by its process.",
        unit="s",
    )

    meter.create_observable_gauge(
        name=CASCADE_LAG,
        callbacks=[_lineage_lag(CASCADE_LAG)],
        description="Seconds the decision cascade is behind: the oldest document that left "
        "every read while a decision mined from it is still served unjudged, a namespace "
        "left with work since, or a namespace a pass did not reach since its last visit. "
        "As the decision_cascade pass last read it, aged since; 0 with none.",
        unit="s",
    )

    meter.create_observable_gauge(
        name=DECISION_PURGE_LAG,
        callbacks=[_lineage_lag(DECISION_PURGE_LAG)],
        description="Seconds the oldest mined decision removed for privacy has waited for its "
        "purge since it left every read, as the decision_cascade pass last read it, aged "
        "since. 0 with none.",
        unit="s",
    )

    meter.create_observable_gauge(
        name="loom.repair.walk_age_seconds",
        callbacks=[_repair_walk_ages],
        description="Seconds since the current walk of a repair scan over loom.memory "
        "began, per worker (embedding_worker, entity_extractor). It grows past the "
        "walk's usual length when the walk stalls.",
        unit="s",
    )

    # Set by the compaction pass in the lease holder; past two hours, a table's mask keeps
    # failing, so masked rows, erased ones among them, may outlive the pass in its parts.
    meter.create_observable_gauge(
        name="loom.erasure.compaction_overdue_seconds",
        callbacks=[_compaction_overdue],
        description="Seconds past erasure_compaction_interval_hours since the start of the "
        "last compaction pass in which no table's mask failed; 0 while on time",
        unit="s",
    )

    # Breaker state needs no CH round-trip, so it gets its own callback.
    def _breaker(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        try:
            from server.observability.langfuse_scores import circuit_status

            state = circuit_status().get("state", "CLOSED")
        except Exception:  # noqa: BLE001 — breaker read must not fail export
            return []
        # 0 CLOSED (healthy) / 1 HALF_OPEN (probing) / 2 OPEN (dropping)
        code = {"CLOSED": 0, "HALF_OPEN": 1, "OPEN": 2}.get(state, 0)
        return [Observation(code)]

    meter.create_observable_gauge(
        name="loom.langfuse.breaker",
        callbacks=[_breaker],
        description="Langfuse score-POST breaker: 0=closed 1=half-open 2=open",
        unit="1",
    )


def health_problem_series(problems: list[dict[str, Any]]) -> list[tuple[int, dict[str, str]]]:
    """One point per open `/v1/health` problem. `provider_failing:<name>`
    splits into its code and a `provider` label, so every label stays bounded."""
    out: list[tuple[int, dict[str, str]]] = []
    for p in problems:
        code, _, provider = str(p.get("code", "")).partition(":")
        attrs = {"code": code, "severity": str(p.get("severity", ""))}
        if provider:
            attrs["provider"] = provider[:32]
        out.append((1, attrs))
    return out


def code_tier_series(
    counts: Mapping[str, Mapping[str, Any]],
) -> dict[str, list[tuple[int, dict[str, str]]]]:
    """The fleet tier gauges' points from `tier_health.fleet_counts`: per tier the
    deployment runs, its entries and orgs, the failing entries per (kind, owner,
    severity) with their zeros, and the orgs with an operator or shared failure."""
    out: dict[str, list[tuple[int, dict[str, str]]]] = {
        "entries": [],
        "orgs": [],
        "failing": [],
        "failing_orgs": [],
    }
    for tier, c in sorted(counts.items()):
        attrs = {"tier": tier}
        out["entries"].append((int(c["entries"]), attrs))
        out["orgs"].append((int(c["orgs"]), attrs))
        out["failing_orgs"].append((int(c["failing_orgs"]), attrs))
        for (kind, owner, severity), n in sorted(c["failing"].items()):
            labels = {**attrs, "kind": kind, "owner": owner, "severity": severity}
            out["failing"].append((int(n), labels))
    return out


def _register_code_tier_gauges(meter: Any) -> None:
    """The code-index tiers as this process last read them, and the memory links that
    trail their repositories; in-process, no store read, so every replica exports the
    same counts and rules reduce across instances with max."""

    def _points(series: str) -> Callable[[Any], Any]:
        def _cb(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            try:
                from server.observability.state_inputs import state_inputs

                counts = state_inputs().code_tier_counts()
                points = code_tier_series(counts)[series] if counts is not None else []
            except Exception:  # noqa: BLE001 — a gauge reading must not fail export
                return []
            return [Observation(v, attributes=a) for v, a in points]

        return _cb

    meter.create_observable_gauge(
        name="loom.code.tiers_failing",
        callbacks=[_points("failing")],
        description=(
            "Entries the `code_tier_failing` health problem reports failing, per `tier`, "
            "error `kind`, its `owner` (tenant, operator or shared) and `severity` (warn, "
            "error); 0 for every kind and severity of a tier the deployment runs"
        ),
        # an annotation unit: an OTLP-to-Prometheus export names it loom_code_tiers_failing
        unit="{entry}",
    )

    def _sweeps(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        with _code_tier_sweep_lock:
            items = list(_code_tier_sweeps.items())
        return [Observation(s, attributes={"tier": t, "scope": scope}) for (t, scope), s in items]

    meter.create_observable_gauge(
        name="loom.code.tier_sweep_seconds",
        callbacks=[_sweeps],
        description=(
            "Seconds one sweep of a compiler `tier` takes on this process: the last runs "
            "of the entries it runs, summed; `scope` all, or active for the entries that "
            "ran in the last 7 days. A tier waits at most a sweep for an entry's run"
        ),
        unit="s",
    )

    def _mirror_bytes(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        with _code_mirror_lock:
            items = list(_code_mirror_bytes.items())
        return [Observation(b, attributes={"heir": heir}) for heir, b in items]

    def _mirror_disk(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        disk = _code_mirror_disk
        return [] if disk is None else [Observation(disk)]

    meter.create_observable_gauge(
        name="loom.code.mirror_bytes",
        callbacks=[_mirror_bytes],
        description=(
            "Bytes used on the disk a workers pod keeps its git mirrors on in Postgres mode: "
            "`all` for the total, and by `heir` the share the pod that would take them were "
            "this one lost would hold, split by mirror size so checkouts count too. A pod's "
            "peak after a loss is its total plus the most one peer hands it"
        ),
        unit="By",
    )
    meter.create_observable_gauge(
        name="loom.code.mirror_disk_bytes",
        callbacks=[_mirror_disk],
        description=(
            "Size of the disk a workers pod keeps its git mirrors on in Postgres mode: its "
            "claim, which grows online"
        ),
        unit="By",
    )
    meter.create_observable_gauge(
        name="loom.code.tier_entries",
        callbacks=[_points("entries")],
        description=(
            "Configured entries that run a tier: fetch and ingest every entry this "
            "deployment indexes itself, a compiler tier the entries its worker owns"
        ),
        unit="{entry}",
    )
    meter.create_observable_gauge(
        name="loom.code.tier_orgs",
        callbacks=[_points("orgs")],
        description="Distinct orgs with an entry that runs a tier",
        unit="{org}",
    )
    meter.create_observable_gauge(
        name="loom.code.tiers_failing_orgs",
        callbacks=[_points("failing_orgs")],
        description=(
            "Distinct orgs with an entry failing a tier at warn or error with a kind the "
            "operator or both sides can cause (owner operator or shared)"
        ),
        unit="{org}",
    )

    def _links(which: str) -> Callable[[Any], Any]:
        def _cb(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            try:
                from server.observability.state_inputs import state_inputs

                behind, repos = state_inputs().code_link_counts()
            except Exception:  # noqa: BLE001 — a gauge reading must not fail export
                return []
            value = behind if which == "behind" else repos
            return [Observation(value)] if value is not None else []

        return _cb

    meter.create_observable_gauge(
        name="loom.memory.code_link_repos_behind",
        callbacks=[_links("behind")],
        description=(
            "Repositories whose memory links have trailed their indexed head for longer "
            "than a link pass may take (the `memory_links_behind` health problem's count)"
        ),
        unit="{repository}",
    )
    meter.create_observable_gauge(
        name="loom.memory.code_link_repos",
        callbacks=[_links("repos")],
        description=(
            "Indexed code namespaces the memory link pass follows: an upper bound of the "
            "repositories holding a live link"
        ),
        unit="{repository}",
    )

    def _anchors(which: int) -> Callable[[Any], Any]:
        def _cb(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            try:
                from server.observability.state_inputs import state_inputs

                value = state_inputs().doc_anchor_counts()[which]
            except Exception:  # noqa: BLE001 — a gauge reading must not fail export
                return []
            return [Observation(value)] if value is not None else []

        return _cb

    meter.create_observable_gauge(
        name="loom.knowledge.anchor_repos_behind",
        callbacks=[_anchors(0)],
        description=(
            "Repositories whose document anchors have trailed their indexed head for longer "
            "than an anchor pass may take (the `document_anchors_behind` health problem's count)"
        ),
        unit="{repository}",
    )
    meter.create_observable_gauge(
        name="loom.knowledge.anchor_repos_failing",
        callbacks=[_anchors(1)],
        description="Repositories whose last document anchor pass failed",
        unit="{repository}",
    )
    meter.create_observable_gauge(
        name="loom.knowledge.anchor_mark_lag_p95_seconds",
        callbacks=[_anchors(2)],
        description=(
            "95th percentile of the seconds from the index reaching a commit to the marks "
            "it raised, over this process's last 512"
        ),
        unit="s",
    )


def _register_health_gauges(meter: Any) -> None:
    """This process's health problems and its lost ledger and audit rows; in-process only."""

    def _problems(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        try:
            from server.health import health_problems

            series = health_problem_series(health_problems())
        except Exception:  # noqa: BLE001 — a health read must not fail export
            return []
        return [Observation(v, attributes=a) for v, a in series]

    # A fake provider fallback, a revocation list that never loaded or a
    # drifted configuration is a problem on one process; this makes each one
    # alertable without polling every replica's /v1/health.
    meter.create_observable_gauge(
        name="loom.health.problems",
        callbacks=[_problems],
        description=(
            "Open /v1/health problems on this process, by code and severity: 1 while "
            "open; a resolved problem stops reporting, so alert on a window of at "
            "least the gauge heartbeat plus one export interval (two intervals "
            "without a heartbeat)"
        ),
        unit="1",
    )

    def _dropped(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.observability.events import get_emitter

        stats = get_emitter().stats()
        return [
            Observation(stats["dropped_queue_full"], attributes={"reason": "queue_full"}),
            Observation(stats["dropped_flush_failed"], attributes={"reason": "flush_failed"}),
            Observation(stats["dropped_batch_repeat"], attributes={"reason": "batch_repeat"}),
        ]

    # Rows lost here are missing from loom.agent_events and from every SLI
    # rolled up from it, so the SLIs read better than the service was.
    meter.create_observable_counter(
        name="loom.ledger.dropped",
        callbacks=[_dropped],
        description="Ledger rows this process lost since it started, by reason",
        unit="1",
    )

    def _cache_evictions(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.core.ttl_cache import evictions

        return [Observation(n, attributes={"cache": name}) for name, n in evictions()]

    # A count that keeps rising means a cache drops entries requests still read: its
    # cap is below this process's working set (raise it in process_cache_entries).
    meter.create_observable_counter(
        name="loom.cache.evictions",
        callbacks=[_cache_evictions],
        description="Live entries a process cache dropped for its cap since start, by cache",
        unit="1",
    )

    def _retention(name: str) -> Callable[[Any], Any]:
        def observe(_options: Any) -> Any:
            from opentelemetry.metrics import Observation

            from server.storage.retention_state import readings

            return [Observation(v, attributes=dict(k)) for k, v in readings(name).items()]

        return observe

    # Read from the retention workers' last passes in the lease holder; untenanted, per
    # table. A process that stops running them stops reporting after three passes.
    for name, description, unit in (
        ("restamp_pending_pairs", "Retention changes a table has not restamped yet", "1"),
        (
            "restamp_oldest_change_time_seconds",
            "When the oldest retention change a table has not restamped was made "
            "(Unix seconds; 0 with none pending)",
            "s",
        ),
        ("restamp_orgs_waiting", "Orgs with a retention change a table has not restamped", "1"),
        ("recalc_pending_pairs", "Retention lowerings a table has not recalculated yet", "1"),
        ("patch_bytes", "Uncompressed bytes of a table's lightweight-update patch parts", "By"),
        ("hold_entries", "Lengthened namespaces and orgs a table's TTL holds, by kind", "1"),
        (
            "hold_unapplied_namespaces",
            "Lengthened namespaces and orgs missing from a table's installed TTL",
            "1",
        ),
        ("backfill_pending_tables", "Retention stamps whose backfill has not finished", "1"),
        (
            "ttl_unapplied",
            "1 when the last reconcile pass could not install a table's planned TTL, else 0",
            "1",
        ),
    ):
        meter.create_observable_gauge(
            name=f"loom.retention.{name}",
            callbacks=[_retention(name)],
            description=description,
            unit=unit,
        )
    meter.create_observable_counter(
        name="loom.retention.patch_refusals",
        callbacks=[_retention("patch_refusals")],
        description="Lightweight restamps ClickHouse refused for patch size since start",
        unit="1",
    )

    def _audit_dropped(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.observability import audit

        by_event_type = audit.stats()["by_event_type"]
        return [Observation(n, attributes={"event_type": t}) for t, n in by_event_type.items()]

    # A fail-open audit write that raises leaves the verifier nothing to report, so this
    # count and its log line are the only trace of it. An upper bound on the rows missing:
    # an insert that raised may have landed, and the projection repair writes an owed
    # `memory.auto_supersede` record later.
    meter.create_observable_counter(
        name="loom.audit.dropped",
        callbacks=[_audit_dropped],
        description="Rows of fail-open audit writes whose insert raised, by event type",
        unit="1",
    )

    def _batch_repeats(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        from server.observability.events import get_emitter

        return [Observation(get_emitter().stats()["batch_repeats"])]

    # A caller sets this by sending a batch of its own refused calls, so it is
    # no loss and stays out of loom.ledger.dropped.
    meter.create_observable_counter(
        name="loom.ledger.batch_repeats",
        callbacks=[_batch_repeats],
        description="A caller's refusal rows an MCP batch did not write again, since start",
        unit="1",
    )


def register_state_gauges(
    meter: Any,
    *,
    ch_probe: Callable[[], dict[str, Any]],
    code_probe: Callable[[], CodeSeries] | None = None,
    storage_probe: Callable[[], CodeSeries] | None = None,
    agent_trusts_probe: Callable[[], CodeSeries] | None = None,
    index_cache_probe: Callable[[], CodeSeries] | None = None,
) -> None:
    """Register observable gauges for system state.

    Backlogs and breaker state are levels, and they cannot be derived from
    event counters.

    `ch_probe` returns a dict of level readings; it is wrapped in a 30s TTL
    cache, refreshed off the export thread, so the 3s export interval turns
    into neither CH load nor export timeouts.

    `code_probe` feeds the fleet code-tier lag counts and the stale-files count:
    one read of the small code_index_state table, on its own one-minute cache.

    `index_cache_probe` feeds the document index reads and their cache misses, per
    ClickHouse replica, from one `system.query_log` read on the lease holder.
    """
    try:
        cache = _TTLCache(30.0, ch_probe)
        reading = partial(_level_reading, cache)

        code_cache = _TTLCache(60.0, code_probe) if code_probe is not None else None
        _series = partial(_cached_series, code_cache)

        _register_storage_gauges(meter, storage_probe)
        _register_agent_trust_gauges(meter, agent_trusts_probe)
        _register_index_cache_gauges(meter, index_cache_probe)
        _register_backlog_gauges(meter, reading)
        _register_process_gauges(meter)
        _register_store_gauges(meter, reading)
        meter.create_observable_gauge(
            name="loom.audit.verify_lag_seconds",
            callbacks=[_audit_verify_lag_reading(cache)],
            description="Seconds since the oldest audit window the verifier has yet to "
            "verify; grows while the verifier is behind, stalled or not running",
            unit="s",
        )
        _register_integrity_gauges(meter, reading)
        _register_code_plane_gauges(meter, _series)
        _register_worker_gauges(meter)
        _register_health_gauges(meter)
        _register_code_tier_gauges(meter)
        log.info("loom state gauges registered")
    except Exception as e:  # noqa: BLE001 — gauge wiring must not stop startup
        log.warning("state gauge registration failed: %s", e)


def process_fd_reading() -> tuple[int, int]:
    """(open descriptors, soft limit) for this process; -1 for what cannot be
    read (a non-Linux host has no /proc/self/fd). Pure enough to test: it
    reads the kernel, never the store."""
    open_fds = -1
    limit = -1
    try:
        open_fds = len(os.listdir("/proc/self/fd"))
    except Exception:  # noqa: BLE001 — absent /proc is not an error worth raising
        pass
    try:
        import resource

        soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        limit = int(soft) if soft != resource.RLIM_INFINITY else -1
    except Exception:  # noqa: BLE001 — a gauge reading never raises
        pass
    return open_fds, limit


def data_disk_reading(path: str = "var") -> tuple[int, int]:
    """(bytes free to an unprivileged writer, total bytes) of the disk holding
    `path` (the working directory's when `path` is absent); -1 for what cannot
    be read. Reads the kernel, never the store."""
    target = path if os.path.isdir(path) else "."
    try:
        st = os.statvfs(target)
    except Exception:  # noqa: BLE001 — a gauge reading never raises
        return -1, -1
    return int(st.f_bavail * st.f_frsize), int(st.f_blocks * st.f_frsize)


def set_worker_consecutive_failures(name: str, count: int) -> None:
    """Publish a worker's current failure streak for the gauge. Never raises."""
    try:
        with _worker_failure_lock:
            _worker_failure_streaks[_short_label(name)] = max(0, int(count))
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def worker_consecutive_failures() -> dict[str, int]:
    """Snapshot of the streaks (tests, admin views)."""
    with _worker_failure_lock:
        return dict(_worker_failure_streaks)


def set_worker_partial_failures(name: str, count: int) -> None:
    """Publish how many leg failures a worker's latest pass noted. Never raises."""
    try:
        with _worker_failure_lock:
            _worker_partial_failures[_short_label(name)] = max(0, int(count))
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def set_repair_walk_started(worker: str, started: float) -> None:
    """Publish when a worker's current repair walk began. Never raises."""
    try:
        with _worker_failure_lock:
            _repair_walk_started[_short_label(worker)] = float(started)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def set_purge_lag(lag_s: float) -> None:
    """Publish the age of the oldest privacy removal still to purge. Never raises."""
    try:
        with _worker_failure_lock:
            _purge_lag[:] = [(float(lag_s), time.time())]
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def set_compaction_due(due: float, *, fresh_for: float) -> None:
    """Record when the next compaction pass is due, an interval after the start of the last
    one in which no table's mask failed (Unix seconds), reported for `fresh_for` seconds.
    Never raises."""
    global _compaction_due, _compaction_due_until
    try:
        with _worker_failure_lock:
            _compaction_due = float(due)
            _compaction_due_until = time.monotonic() + float(fresh_for)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def _purge_lag_age(_options: Any) -> Any:
    from opentelemetry.metrics import Observation

    with _worker_failure_lock:
        items = list(_purge_lag)
    now = time.time()
    return [
        Observation(lag + max(0.0, now - at) if lag > 0 else 0.0)
        for lag, at in items
        if now - at <= _PURGE_LAG_FRESH_S
    ]


def set_lineage_lag(gauge: str, lag_s: float) -> None:
    """Publish one of the decision cascade's lags (`CASCADE_LAG`, `DECISION_PURGE_LAG`).
    Never raises."""
    try:
        with _worker_failure_lock:
            _lineage_lags[gauge] = (max(0.0, float(lag_s)), time.time())
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def _lineage_lag(gauge: str) -> Any:
    def observe(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        with _worker_failure_lock:
            got = _lineage_lags.get(gauge)
        if got is None:
            return []
        lag, at = got
        now = time.time()
        if now - at > _PURGE_LAG_FRESH_S:
            return []
        return [Observation(lag + max(0.0, now - at) if lag > 0 else 0.0)]

    return observe


def _compaction_overdue(_options: Any) -> Any:
    from opentelemetry.metrics import Observation

    from server.workers import leader

    # A process that lost the workers' lease no longer runs the pass, and the holder's
    # reading is the one that counts.
    lease = leader.current()
    if lease is not None and not lease.held:
        return []
    with _worker_failure_lock:
        if time.monotonic() >= _compaction_due_until:
            return []
        due = _compaction_due
    return [Observation(max(0.0, time.time() - due))]


def _repair_walk_ages(_options: Any) -> Any:
    from opentelemetry.metrics import Observation

    with _worker_failure_lock:
        items = list(_repair_walk_started.items())
    now = time.time()
    return [Observation(max(0.0, now - t), attributes={"worker": w}) for w, t in items]


def set_code_tier_sweep(tier: str, *, all_s: float, active_s: float) -> None:
    """Publish a compiler tier's sweep seconds on this process. Never raises."""
    try:
        with _code_tier_sweep_lock:
            _code_tier_sweeps[(tier, "all")] = float(all_s)
            _code_tier_sweeps[(tier, "active")] = float(active_s)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def clear_code_tier_sweeps() -> None:
    """Stop exporting the sweeps: this process runs no more tier passes."""
    with _code_tier_sweep_lock:
        _code_tier_sweeps.clear()


def set_code_mirror_bytes(by_heir: dict[str, int], *, used: int, disk: int) -> None:
    """Publish a workers pod's used mirror disk bytes by heir and in total, and the disk's
    size. Never raises."""
    global _code_mirror_disk
    try:
        with _code_mirror_lock:
            _code_mirror_bytes.clear()
            _code_mirror_bytes.update({**by_heir, "all": int(used)})
            _code_mirror_disk = int(disk)
    except Exception:  # noqa: BLE001 — telemetry must never fail the caller
        pass


def code_mirror_bytes() -> tuple[dict[str, int], int | None]:
    """Snapshot of the mirror gauges (tests)."""
    with _code_mirror_lock:
        return dict(_code_mirror_bytes), _code_mirror_disk


def code_tier_sweeps() -> dict[tuple[str, str], float]:
    """Snapshot of the sweep gauge (tests)."""
    with _code_tier_sweep_lock:
        return dict(_code_tier_sweeps)


def worker_partial_failures() -> dict[str, int]:
    """Snapshot of the partial-failure gauge (tests, admin views)."""
    with _worker_failure_lock:
        return dict(_worker_partial_failures)
