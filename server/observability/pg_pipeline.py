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
  (`pg_memory.complete`), by path: the writer's own flush or a redelivery.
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


@dataclass(frozen=True)
class Backlog:
    """One source's backlog: deliveries owed and not parked, parked ones, and the age of
    the oldest one owed (None for none). `capped`: the pending or the parked count
    passed the reading's cap and stopped at it."""

    pending: int
    parked: int
    oldest_age_s: float | None
    capped: bool = False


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


# The holders of the xmin horizon `pg.database_stats` reads.
HOLDERS = ("backend", "replication_slot", "prepared_xact")


@dataclass(frozen=True)
class DatabaseStats:
    xid_age: int
    mxid_age: int
    # Transaction ids by holder (HOLDERS), 0 for one that holds none.
    oldest_xmin_age: dict[str, int]
    catalog_xmin_age: int


def database_stats_from(row: Any) -> DatabaseStats:
    return DatabaseStats(
        int(row["xid_age"]),
        int(row["mxid_age"]),
        {h: int(row[h]) for h in HOLDERS},
        int(row["catalog_xmin_age"]),
    )


# Each reading with the monotonic time it was taken, by its label.
_readings: dict[str, tuple[Backlog, float]] = {}
_sweep_backlogs: dict[str, tuple[float, float]] = {}
# The wall time of each sweep's last completed rescan, from its cursor.
_sweep_rescans: dict[str, tuple[float, float]] = {}
_tables: dict[str, tuple[TableStats, float]] = {}
_database: dict[str, tuple[DatabaseStats, float]] = {}
# When each retention worker last read the statistics (nothing but the time).
_stats_reads: dict[str, tuple[None, float]] = {}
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


def register(meter: Any) -> None:
    """The instruments, on `meter`."""
    global _search_wait, _projection_lag, _inserts, _insert_rows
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
        description="Deliveries owed to ClickHouse by source "
        "(memory|audit_outbox|knowledge|task_outbox) "
        "and state (pending|parked), from the last delivery pass",
        unit="1",
    )
    meter.create_observable_gauge(
        name="loom.pg.oldest_pending_age_s",
        callbacks=[_oldest],
        description="Age of the oldest pending delivery, by source: memory's (those a "
        "search waits for) from its commit, knowledge's from its source's latest commit, "
        "each among the first LOOM_PG_BACKLOG_COUNT_CAP by lease; the audit outbox's in "
        "seconds past due, over every row past due; the task outbox's from its event's "
        "seq, over every event not parked of an org that takes work",
        unit="s",
    )
    meter.create_observable_gauge(
        name="loom.pg.backlog_reading_age_s",
        callbacks=[_ages],
        description="Seconds since the backlog reading of each source was taken",
        unit="s",
    )
    _register_retention(meter)


def _register_retention(meter: Any) -> None:
    """The retention workers' gauges."""
    from opentelemetry.metrics import Observation

    def gauge(name: str, unit: str, description: str, points: Any) -> None:
        def callback(_options: Any) -> Any:
            return [Observation(v, attrs) for v, attrs in points() if v is not None]

        meter.create_observable_gauge(
            name=name, callbacks=[callback], description=description, unit=unit
        )

    def by_table(field: str) -> Any:
        return lambda: [(getattr(r, field), {"table": t}) for t, (r, _) in _fresh(_tables).items()]

    def database(value: Any) -> Any:
        return lambda: [value(r) for r, _ in _fresh(_database).values()]

    gauge(
        "loom.pg.sweep_backlog_age_s",
        "s",
        "Seconds since the first row a retention sweep would delete from its cursor became "
        "deletable, by table; 0 for none",
        lambda: [(age, {"table": t}) for t, (age, _) in _fresh(_sweep_backlogs).items()],
    )
    gauge(
        "loom.pg.sweep_rescan_age_s",
        "s",
        "Seconds since a retention sweep last completed a walk from the head of its index, "
        "by table",
        lambda: [
            (max(0.0, time.time() - done), {"table": t})
            for t, (done, _) in _fresh(_sweep_rescans).items()
        ],
    )
    gauge(
        "loom.pg.sweep_reading_age_s",
        "s",
        "Seconds since each table's retention backlog was last read, however old",
        lambda: [(age, {"table": t}) for t, age in _ages(_sweep_backlogs).items()],
    )
    gauge(
        "loom.pg.stats_reading_age_s",
        "s",
        "Seconds since each retention worker last read the vacuum statistics, however old",
        lambda: [(age, {"worker": w}) for w, age in _ages(_stats_reads).items()],
    )
    gauge("loom.pg.table.dead_tuples", "1", "Dead rows of a swept table", by_table("dead_tuples"))
    gauge(
        "loom.pg.table.dead_tuple_ratio",
        "1",
        "Dead rows of a swept table over its row estimate (pg_class.reltuples)",
        by_table("dead_tuple_ratio"),
    )
    gauge(
        "loom.pg.table.vacuum_age_seconds",
        "s",
        "Seconds since a swept table's last vacuum",
        by_table("vacuum_age_s"),
    )
    gauge(
        "loom.pg.table.xid_age",
        "1",
        "Age of a swept table's oldest unfrozen transaction id",
        by_table("xid_age"),
    )
    gauge(
        "loom.pg.database.xid_age",
        "1",
        "Age of the database's oldest unfrozen transaction id; Postgres stops writes near 2^31",
        database(lambda r: (r.xid_age, {})),
    )
    gauge(
        "loom.pg.database.mxid_age",
        "1",
        "Age of the database's oldest unfrozen multixact id",
        database(lambda r: (r.mxid_age, {})),
    )
    gauge(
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
    gauge(
        "loom.pg.database.catalog_xmin_age",
        "1",
        "Transaction ids since the oldest catalog_xmin a replication slot holds; 0 for none",
        database(lambda r: (r.catalog_xmin_age, {})),
    )
