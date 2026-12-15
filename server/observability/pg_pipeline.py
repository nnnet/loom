"""The Postgres authority's publication pipeline, as metrics (docs/operations/monitoring.md,
"Pipeline SLOs").

- `loom.pg.search_wait_ms`: what a read paid at the barrier when ClickHouse was behind
  (`pg_validation.admit`), by op, outcome and traffic class: the user-visible time
  from a write to its being searchable. It stops at the read's deadline
  (`outcome=deadline`: LOOM_PG_PROJECTION_WAIT_MS, or what a re-entrant pass has left):
  the op answers 503 PROJECTION_BEHIND, a report that may skip the projection reads on.
- `loom.pg.projection_lag_ms`: from a revision's commit transaction's start to its
  delivery clearing its last search target (the document landed, or a redelivery settled
  a revision no longer served unsent), on Postgres's clock, recorded once that commits
  (`pg_memory.complete`), by path: its first send (`flush`) or a redelivery.
- `loom.pg.backlog` {source, state} and `loom.pg.oldest_pending_age_s` {source}: one
  reading per delivery pass, taken first in the pass by the worker that owns the source
  and exported by the process that runs it (the workers child by default, else the lease
  holder): a process that runs no delivery pass has none, and a reading older than two
  export periods is dropped (`loom.pg.backlog_reading_age_s` says how old each is), so when
  the time between two passes' starts (a pass and the interval after it) passes two
  export periods, no point is exported until the next pass reads.
- The retention workers' gauges (`server.workers.pg_sweep`): sweep backlog and rescan
  ages, the swept tables' vacuum statistics and the database's ages and horizon, each a
  reading of the last retention pass under the same two-export-period rule, and their
  reading ages exported without it (docs/operations/monitoring.md#retention-sweeps).
- Confirmed publication on a replicated ClickHouse (`server.memory.store.visibility`):
  `loom.pg.publish_confirm_ms` {outcome}, from a lane's send to its confirm on every
  replica (`confirmed`) or to the budget's end (`marked`, which also counts on
  `loom.pg.publish_confirm_budget_total`), and `loom.pg.unconfirmed_markers` with
  `loom.pg.unconfirmed_oldest_age_s`, from the last sweep of each of this process's lanes
  (at most 1,000 rows of its share each), under the same two-export-period rule.
- The publication alerts' readings, each under the same rule: `loom.pg.isolated_deliveries`
  from the memory backlog read; `loom.pg.publish_lane_unheld_s` and
  `loom.pg.sync_standbys_dropped` from each process's lane check
  (`server.memory.app.pg_lanes`); `loom.pg.journal_ahead_s` and
  `loom.pg.journal_past_horizon_s` from the journal's partition worker; and
  `loom.pg.database.oldest_snapshot_age_s` {holder} from the retention pass's database read.
- `loom.ch.inserts` and `loom.ch.insert_rows` {table}: the memory write path's inserts of
  memory rows and search documents (`memory.store.inserts`) and the audit writers' rows
  (`observability.audit`, `pg_publish`), under either authority. Memory rows and search
  documents are committed inserts, one part each; audit rows are batched by default
  (LOOM_CH_BATCHED_INSERTS).

Labels are closed enums; none names a namespace, a key or a user.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any

from server.settings import settings

_search_wait: Any = None
_projection_lag: Any = None
_inserts: Any = None
_insert_rows: Any = None
_confirm: Any = None
_confirm_budget: Any = None


@dataclass(frozen=True)
class Backlog:
    """One source's backlog: deliveries owed and not parked, parked ones, and the age of
    the oldest one owed (None for none). `capped`: the pending or the parked count
    passed the reading's cap and stopped at it."""

    pending: int
    parked: int
    oldest_age_s: float | None
    capped: bool = False
    # Memory deliveries owed and sent alone (isolated), up to the cap; 0 for other sources.
    isolated: int = 0


def backlog_from(row: Any, cap: int) -> Backlog:
    """A backlog from a read whose `pending` and `parked` counts were each limited to
    `cap + 1` rows, so more than `cap` means the reading stopped counting."""
    pending, parked = int(row["pending"]), int(row["parked"])
    oldest = None if row["oldest"] is None else float(row["oldest"])
    return Backlog(min(pending, cap), min(parked, cap), oldest, max(pending, parked) > cap)


@dataclass(frozen=True)
class TableStats:
    dead_tuples: int
    # None before the table's first vacuum or analyse (reltuples -1).
    dead_tuple_ratio: float | None
    # None with no vacuum on record since the statistics started.
    vacuum_age_s: float | None
    xid_age: int


def table_stats_from(row: Any) -> TableStats:
    """A `pg.table_stats` row. The ratio is over `reltuples`, which a failover keeps, not
    `n_live_tup`, which restarts near 0 with the statistics."""
    dead, reltuples = int(row["dead_tuples"]), float(row["reltuples"])
    return TableStats(
        dead,
        None if reltuples < 0 else dead / max(reltuples, 1.0),
        None if row["vacuum_age"] is None else float(row["vacuum_age"]),
        int(row["xid_age"]),
    )


# The holders of the xmin horizon `pg.database_stats` reads: a session's snapshot or
# transaction (a physical walsender's carries a standby's feedback), a replication slot's
# xmin, a prepared transaction.
HOLDERS = ("backend", "replication_slot", "prepared_xact")


@dataclass(frozen=True)
class DatabaseStats:
    xid_age: int
    mxid_age: int
    # Transaction ids by holder (HOLDERS), 0 for one that holds none.
    oldest_xmin_age: dict[str, int]
    catalog_xmin_age: int
    # Seconds by holder (HOLDERS) the oldest snapshot it keeps the horizon at has been held,
    # 0 for one that holds none.
    snapshot_age_s: dict[str, float]


def database_stats_from(row: Any, replication_s: float) -> DatabaseStats:
    """A `pg.database_stats` row, with `replication_s`: how long the reads have seen the
    slot's or the standby's xmin the row names (`replication_xmin`) hold the horizon."""
    seconds = {
        "backend": float(row["backend_s"]),
        "replication_slot": 0.0,
        "prepared_xact": float(row["prepared_xact_s"]),
    }
    if row["replication_xmin"] is not None:
        holder = row["replication_xmin"][1]
        seconds[holder] = max(seconds[holder], replication_s)
    return DatabaseStats(
        int(row["xid_age"]),
        int(row["mxid_age"]),
        {h: int(row[h]) for h in HOLDERS},
        int(row["catalog_xmin_age"]),
        seconds,
    )


@dataclass(frozen=True)
class Journal:
    """The journal partition worker's reading."""

    # From now to the first hour, from the current one on, with no partition: a commit
    # whose hour has none fails.
    ahead_s: float
    # How long past the horizon the oldest partition's hour ended (negative inside it);
    # None with no partition.
    past_horizon_s: float | None


@dataclass(frozen=True)
class LaneCheck:
    """A process's lane check."""

    # Seconds a lane slot has had no live row; 0 while each has one.
    unheld_s: float
    # Whether `synchronous_standby_names` is empty under LOOM_PG_DURABILITY=synchronous.
    standbys_dropped: bool


# Each reading with the monotonic time it was taken, by its label.
_readings: dict[str, tuple[Backlog, float]] = {}
_sweep_backlogs: dict[str, tuple[float, float]] = {}
# The wall time of each sweep's last completed rescan, from its cursor.
_sweep_rescans: dict[str, tuple[float, float]] = {}
_tables: dict[str, tuple[TableStats, float]] = {}
_database: dict[str, tuple[DatabaseStats, float]] = {}
# When each retention worker last read the statistics (nothing but the time).
_stats_reads: dict[str, tuple[None, float]] = {}
# Each lane's last sweep: markers read and the oldest one's age (None for none).
_unconfirmed: dict[str, tuple[tuple[int, float | None], float]] = {}
_lane_checks: dict[str, tuple[LaneCheck, float]] = {}
_journal: dict[str, tuple[Journal, float]] = {}
_lock = threading.Lock()


def _put[R](readings: dict[str, tuple[R, float]], key: str, reading: R) -> None:
    with _lock:
        readings[key] = (reading, time.monotonic())


def _fresh[R](readings: dict[str, tuple[R, float]]) -> dict[str, tuple[R, float]]:
    """The readings younger than two export periods, each with its age in seconds."""
    limit = 2 * float(settings.otel_metrics_export_interval_s)
    now = time.monotonic()
    with _lock:
        return {k: (r, now - at) for k, (r, at) in readings.items() if now - at <= limit}


def _ages(readings: dict[str, tuple[Any, float]]) -> dict[str, float]:
    """The age of every reading, however old."""
    now = time.monotonic()
    with _lock:
        return {k: now - at for k, (_, at) in readings.items()}


def set_backlog(source: str, reading: Backlog) -> None:
    """Publish a source's reading for the gauges."""
    _put(_readings, source, reading)


def set_sweep_backlog(table: str, age_s: float) -> None:
    _put(_sweep_backlogs, table, age_s)


def set_sweep_rescan(table: str, done_at: float) -> None:
    """The wall time (epoch seconds) of the sweep's last completed rescan."""
    _put(_sweep_rescans, table, done_at)


def set_table_stats(table: str, stats: TableStats) -> None:
    _put(_tables, table, stats)


def set_database_stats(stats: DatabaseStats) -> None:
    _put(_database, "", stats)


def stats_read(worker: str) -> None:
    """`worker` has just read the statistics."""
    _put(_stats_reads, worker, None)


def set_unconfirmed(lane: int, count: int, oldest_age_s: float | None) -> None:
    """A lane's sweep's read of its share of the unconfirmed markers."""
    _put(_unconfirmed, str(lane), (count, oldest_age_s))


def set_lane_check(check: LaneCheck) -> None:
    _put(_lane_checks, "", check)


def set_journal(reading: Journal) -> None:
    _put(_journal, "", reading)


def fresh_readings() -> dict[str, tuple[Backlog, float]]:
    """The backlog readings younger than two export periods, each with its age in seconds."""
    return _fresh(_readings)


def fresh_backlog() -> dict[str, Backlog]:
    """The readings younger than two export periods."""
    return {s: r for s, (r, _) in fresh_readings().items()}


def record_search_wait(outcome: str, wait_ms: float) -> None:
    """A read that waited at the barrier, under the op the request invoked (a closed set:
    the registry's). Never raises."""
    try:
        if _search_wait is None:
            return
        from server.observability.genai import current_operation
        from server.observability.traffic_class import current_traffic_class

        _search_wait.record(
            wait_ms,
            attributes={
                "loom.operation": current_operation() or "internal",
                "outcome": outcome,
                "loom.traffic_class": current_traffic_class() or "unclassified",
            },
        )
    except Exception:  # noqa: BLE001 — telemetry must never fail a read
        pass


def record_projection_lag(lag_ms: float, *, redelivered: bool) -> None:
    """A revision whose delivery cleared its last search target. Never raises."""
    try:
        if _projection_lag is not None:
            _projection_lag.record(
                max(0.0, lag_ms), attributes={"path": "redelivered" if redelivered else "flush"}
            )
    except Exception:  # noqa: BLE001 — telemetry must never fail a publish
        pass


def record_insert(table: str, rows: int) -> None:
    """One ClickHouse insert of `table` (memory, memory_embeddings or audit_log). Never
    raises."""
    try:
        attrs = {"table": table}
        if _inserts is not None:
            _inserts.add(1, attributes=attrs)
        if _insert_rows is not None:
            _insert_rows.add(rows, attributes=attrs)
    except Exception:  # noqa: BLE001 — telemetry must never fail a publish
        pass


def record_confirm(outcome: str, wait_ms: float) -> None:
    """A lane's confirm: `confirmed` on every replica, or `marked` at the budget's end.
    Never raises."""
    try:
        if _confirm is not None:
            _confirm.record(max(0.0, wait_ms), attributes={"outcome": outcome})
        if outcome == "marked" and _confirm_budget is not None:
            _confirm_budget.add(1)
    except Exception:  # noqa: BLE001 — telemetry must never fail a publish
        pass


def register(meter: Any) -> None:
    """The instruments, on `meter`."""
    global _search_wait, _projection_lag, _inserts, _insert_rows, _confirm, _confirm_budget
    _search_wait = meter.create_histogram(
        name="loom.pg.search_wait_ms",
        description="Time a read waited at the Postgres barrier for ClickHouse to hold "
        "the namespace's writes, by op (loom.operation), outcome "
        "(passed|deadline) and traffic class; only reads that found it behind",
        unit="ms",
    )
    _projection_lag = meter.create_histogram(
        name="loom.pg.projection_lag_ms",
        description="From a revision's commit to its delivery clearing its last search "
        "target (landed, or settled unsent when no longer served), on Postgres's clock, "
        "by path (flush|redelivered)",
        unit="ms",
    )
    _inserts = meter.create_counter(
        name="loom.ch.inserts",
        description="ClickHouse inserts of memory rows, search documents and audit rows, "
        "by table (memory|memory_embeddings|audit_log); the first two make a part each",
        unit="1",
    )
    _insert_rows = meter.create_counter(
        name="loom.ch.insert_rows",
        description="Rows in those inserts, by table",
        unit="1",
    )

    def _backlog(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        out = []
        for source, r in fresh_backlog().items():
            out.append(Observation(r.pending, {"source": source, "state": "pending"}))
            out.append(Observation(r.parked, {"source": source, "state": "parked"}))
        return out

    def _oldest(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        return [
            Observation(r.oldest_age_s, {"source": source})
            for source, r in fresh_backlog().items()
            if r.oldest_age_s is not None
        ]

    def _ages(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        return [Observation(age, {"source": s}) for s, (_, age) in fresh_readings().items()]

    meter.create_observable_gauge(
        name="loom.pg.backlog",
        callbacks=[_backlog],
        description="Deliveries owed to ClickHouse by source (memory|audit_outbox|knowledge) "
        "and state (pending|parked), from the last delivery pass",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.pg.oldest_pending_age_s",
        callbacks=[_oldest],
        description="Age of the oldest pending delivery, by source: memory's (those a "
        "search waits for) from its commit, knowledge's from its source's latest commit, "
        "each among the first LOOM_PG_BACKLOG_COUNT_CAP by lease; the audit outbox's in "
        "seconds past due, over every row past due",
        unit="s",
    )
    meter.create_observable_gauge(
        name="loom.pg.backlog_reading_age_s",
        callbacks=[_ages],
        description="Seconds since the backlog reading of each source was taken",
        unit="s",
    )
    _confirm = meter.create_histogram(
        name="loom.pg.publish_confirm_ms",
        description="From a publication lane's send to every replica showing it "
        "(outcome=confirmed) or to LOOM_PG_PUBLISH_CONFIRM_BUDGET_MS (outcome=marked)",
        unit="ms",
    )
    _confirm_budget = meter.create_counter(
        name="loom.pg.publish_confirm_budget_total",
        description="Lane sends cleared with unconfirmed markers at the confirm budget",
        unit="1",
    )

    def _markers(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        read = [r for r, _ in _fresh(_unconfirmed).values()]
        return [Observation(sum(n for n, _ in read))] if read else []

    def _marker_age(_options: Any) -> Any:
        from opentelemetry.metrics import Observation

        ages = [age for (_, age), _ in _fresh(_unconfirmed).values() if age is not None]
        return [Observation(max(ages))] if ages else []

    meter.create_observable_gauge(
        name="loom.pg.unconfirmed_markers",
        callbacks=[_markers],
        description="Unconfirmed markers this process's lanes read at their last sweeps, "
        "at most 1,000 each",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.pg.unconfirmed_oldest_age_s",
        callbacks=[_marker_age],
        description="Age of the oldest unconfirmed marker this process's lanes read at "
        "their last sweeps",
        unit="s",
    )
    _register_publication(meter)
    _register_retention(meter)


def _gauge(meter: Any, name: str, unit: str, description: str, points: Any) -> None:
    """An observable gauge of `points()`, each a (value, attributes) pair; a None value is
    left out."""
    from opentelemetry.metrics import Observation

    def callback(_options: Any) -> Any:
        return [Observation(v, attrs) for v, attrs in points() if v is not None]

    meter.create_observable_gauge(
        name=name, callbacks=[callback], description=description, unit=unit
    )


def _register_publication(meter: Any) -> None:
    """The lanes' and the journal's gauges."""

    def lane_checks() -> list[LaneCheck]:
        return [r for r, _ in _fresh(_lane_checks).values()]

    def journals() -> list[Journal]:
        return [r for r, _ in _fresh(_journal).values()]

    _gauge(
        meter,
        "loom.pg.isolated_deliveries",
        "1",
        "Memory deliveries owed that are sent alone (isolated), from the last delivery pass, "
        "counted up to LOOM_PG_BACKLOG_COUNT_CAP",
        lambda: [(r.isolated, {}) for s, r in fresh_backlog().items() if s == "memory"],
    )
    _gauge(
        meter,
        "loom.pg.publish_lane_unheld_s",
        "s",
        "Seconds a publication lane slot has had no live row, at this process's last check; "
        "0 when each slot has one",
        lambda: [(c.unheld_s, {}) for c in lane_checks()],
    )
    _gauge(
        meter,
        "loom.pg.sync_standbys_dropped",
        "1",
        "1 when synchronous_standby_names is empty under LOOM_PG_DURABILITY=synchronous, at "
        "this process's last lane check, else 0",
        lambda: [(float(c.standbys_dropped), {}) for c in lane_checks()],
    )
    _gauge(
        meter,
        "loom.pg.journal_ahead_s",
        "s",
        "Seconds from now to the first hour with no memory journal partition",
        lambda: [(j.ahead_s, {}) for j in journals()],
    )
    _gauge(
        meter,
        "loom.pg.journal_past_horizon_s",
        "s",
        "Seconds the oldest memory journal partition's hour ended past the horizon "
        "(LOOM_PG_PAYLOAD_RESTORE_HORIZON_MINUTES); negative inside it",
        lambda: [(j.past_horizon_s, {}) for j in journals()],
    )


def _register_retention(meter: Any) -> None:
    """The retention workers' gauges."""

    def by_table(field: str) -> Any:
        return lambda: [(getattr(r, field), {"table": t}) for t, (r, _) in _fresh(_tables).items()]

    def database(value: Any) -> Any:
        return lambda: [value(r) for r, _ in _fresh(_database).values()]

    _gauge(
        meter,
        "loom.pg.sweep_backlog_age_s",
        "s",
        "Seconds since the first row a retention sweep would delete from its cursor became "
        "deletable, by table; 0 for none",
        lambda: [(age, {"table": t}) for t, (age, _) in _fresh(_sweep_backlogs).items()],
    )
    _gauge(
        meter,
        "loom.pg.sweep_rescan_age_s",
        "s",
        "Seconds since a retention sweep last completed a walk from the head of its index, "
        "by table",
        lambda: [
            (max(0.0, time.time() - done), {"table": t})
            for t, (done, _) in _fresh(_sweep_rescans).items()
        ],
    )
    _gauge(
        meter,
        "loom.pg.sweep_reading_age_s",
        "s",
        "Seconds since each table's retention backlog was last read, however old",
        lambda: [(age, {"table": t}) for t, age in _ages(_sweep_backlogs).items()],
    )
    _gauge(
        meter,
        "loom.pg.stats_reading_age_s",
        "s",
        "Seconds since each retention worker last read the vacuum statistics, however old",
        lambda: [(age, {"worker": w}) for w, age in _ages(_stats_reads).items()],
    )
    _gauge(
        meter,
        "loom.pg.table.dead_tuples",
        "1",
        "Dead rows of a swept table",
        by_table("dead_tuples"),
    )
    _gauge(
        meter,
        "loom.pg.table.dead_tuple_ratio",
        "1",
        "Dead rows of a swept table over its row estimate (pg_class.reltuples)",
        by_table("dead_tuple_ratio"),
    )
    _gauge(
        meter,
        "loom.pg.table.vacuum_age_seconds",
        "s",
        "Seconds since a swept table's last vacuum",
        by_table("vacuum_age_s"),
    )
    _gauge(
        meter,
        "loom.pg.table.xid_age",
        "1",
        "Age of a swept table's oldest unfrozen transaction id",
        by_table("xid_age"),
    )
    _gauge(
        meter,
        "loom.pg.database.xid_age",
        "1",
        "Age of the database's oldest unfrozen transaction id; Postgres stops writes near 2^31",
        database(lambda r: (r.xid_age, {})),
    )
    _gauge(
        meter,
        "loom.pg.database.mxid_age",
        "1",
        "Age of the database's oldest unfrozen multixact id",
        database(lambda r: (r.mxid_age, {})),
    )
    _gauge(
        meter,
        "loom.pg.database.oldest_xmin_age",
        "1",
        "Transaction ids since the oldest one each holder (backend|replication_slot|"
        "prepared_xact) holds the database's vacuum horizon at; 0 for none",
        lambda: [
            (age, {"holder": h})
            for r, _ in _fresh(_database).values()
            for h, age in r.oldest_xmin_age.items()
        ],
    )
    _gauge(
        meter,
        "loom.pg.database.oldest_snapshot_age_s",
        "s",
        "Seconds each holder (backend|replication_slot|prepared_xact) has held the oldest "
        "snapshot it keeps the vacuum horizon at: a session's open transaction from its "
        "start, a prepared one from its prepare, a slot's or a standby's xmin (a standby's "
        "under backend, as its walsender holds it) from the first read that found it behind "
        "every running transaction; 0 for none",
        lambda: [
            (age, {"holder": h})
            for r, _ in _fresh(_database).values()
            for h, age in r.snapshot_age_s.items()
        ],
    )
    _gauge(
        meter,
        "loom.pg.database.catalog_xmin_age",
        "1",
        "Transaction ids since the oldest catalog_xmin a replication slot holds; 0 for none",
        database(lambda r: (r.catalog_xmin_age, {})),
    )
