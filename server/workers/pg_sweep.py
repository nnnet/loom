"""The loop of the Postgres retention workers: keyset batches of deletes, one per sweep in
turn, each from the largest key the sweep has deleted, its cursor. The cursor is the
pass's (`pass_context.set_cursor`), one JSON object keyed by sweep name, each value
`[cursor_us, done, tried]`: microseconds since the epoch, and the epoch seconds of the
last completed rescan from the head and of the last attempt, each null when unknown.
Why, and the rescan rule: docs/architecture/storage-authority.md#retention-sweeps.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from server.core import pg
from server.core.error_summary import error_summary
from server.observability import pg_pipeline
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

# Seams for the tests: the clock of the budget and of the xmin timer, and the wall clock of
# the rescan times.
_clock = time.monotonic
_now = time.time

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)

# The xmin a slot or a standby was last read holding the horizon at, and when a read first
# found it there (on `_clock`). Postgres keeps no time for it, so its age is how long this
# process's reads have seen it stay; a reader that takes over starts at 0.
_xmin_seen: tuple[str, float] | None = None


@dataclass(frozen=True)
class Sweep:
    # The pass outcome's key for the rows it deleted, and its key in the cursor.
    name: str
    # The swept table, the gauges' label.
    table: str
    # (limit, after) -> (rows deleted, the largest order key deleted, None for none).
    delete: Callable[[int, datetime | None], Awaitable[tuple[int, datetime | None]]]
    # after -> seconds since the first row it would delete became deletable; 0 for none.
    due_age: Callable[[datetime | None], Awaitable[float]]


@dataclass
class SweepRun:
    deleted: dict[str, int] = field(default_factory=dict)
    # Sweeps whose last batch was full when the budget ran out.
    behind: list[str] = field(default_factory=list)
    rescans_failed: int = 0
    # Seconds the loop of batches ran.
    seconds: float = 0.0

    def outcome(self) -> dict[str, Any]:
        return {
            **self.deleted,
            "rescans_failed": self.rescans_failed,
            "sweep_seconds": round(self.seconds, 3),
        }


@dataclass
class _State:
    # The largest order key deleted, in microseconds since the epoch.
    cursor_us: int | None = None
    # Wall times (epoch seconds) of the last completed rescan and the last attempt.
    done: int | None = None
    tried: int | None = None


@dataclass
class _Walk:
    after: datetime | None
    # A rescan from the head: it completes when a batch comes back short or reaches
    # `until` (the cursor when it started).
    rescan: bool = False
    until: int | None = None


def _micros(t: datetime) -> int:
    return (t - _EPOCH) // _MICROSECOND


def _time(micros: int | None) -> datetime | None:
    return None if micros is None else _EPOCH + micros * _MICROSECOND


def _int_or_none(v: Any) -> int | None:
    if v is None:
        return None
    if type(v) is not int:
        raise ValueError(v)
    return v


def decode(text: str, names: Sequence[str]) -> dict[str, _State]:
    """Each sweep's state from a stored cursor; a missing key, an empty cursor or one this
    build cannot read gives all null."""
    try:
        saved = json.loads(text) if text else {}
    except ValueError:
        saved = {}
    if not isinstance(saved, dict):
        saved = {}
    states = {}
    for name in names:
        try:
            cursor_us, done, tried = saved[name]
            states[name] = _State(_int_or_none(cursor_us), _int_or_none(done), _int_or_none(tried))
        except (KeyError, TypeError, ValueError):
            states[name] = _State()
    return states


def encode(states: dict[str, _State]) -> str:
    return json.dumps(
        {name: [s.cursor_us, s.done, s.tried] for name, s in states.items()}, separators=(",", ":")
    )


def budget_end(worker: str) -> float:
    """When a pass of `worker` that starts now starts no more batches: half its deadline
    on, on `_clock`."""
    from server.workers.registry import pass_deadline_seconds

    return _clock() + pass_deadline_seconds(worker) / 2


def _plan(state: _State, now: int) -> _Walk | None:
    """Where the sweep walks this pass; None: its position is unknown until its next
    rescan."""
    if state.tried is None or now - state.tried >= settings.pg_sweep_rescan_seconds:
        return _Walk(None, rescan=True, until=state.cursor_us)
    if state.cursor_us is not None:
        return _Walk(_time(state.cursor_us))
    if state.done is not None and state.done >= state.tried:
        # The last walk from the head came back short and nothing was deleted since.
        return _Walk(None)
    return None


async def run_worker(
    worker: str, tables: Sequence[str], sweeps: Sequence[Sweep], *, database: bool = False
) -> SweepRun:
    """One pass of a retention worker: the statistics read, then its sweeps. Idle once a
    pass deleted nothing and left no sweep behind."""
    until = budget_end(worker)
    with record_pass(worker) as rec:
        await read_stats(worker, tables, database=database)
        result = await run(worker, sweeps, settings.pg_delivery_batch_rows, until)
        rec.outcome = result.outcome()
    if not sum(result.deleted.values()) and not result.behind:
        pass_context.mark_idle()
    return result


async def run(worker: str, sweeps: Sequence[Sweep], batch: int, until: float) -> SweepRun:
    """One pass of `worker`'s sweeps, batches of `batch` rows until each is caught up or
    the clock passes `until`. Leaves each sweep's state as the pass's cursor after every
    batch, so a pass that fails or is cut keeps what it did. A failed batch other than
    a rescan's takes its sweep out of the turn, and the pass raises the first such
    error once the other sweeps are done."""
    now = int(_now())
    states = decode(pass_context.resume_cursor(), [s.name for s in sweeps])
    walks = {}
    # One reading for each sweep of the table, None where the sweep has none.
    rescans: dict[str, list[int | None]] = {}
    ages: dict[str, list[float | None]] = {}
    for s in sweeps:
        state = states[s.name]
        rescans.setdefault(s.table, []).append(state.done)
        walk = _plan(state, now)
        age = None
        if walk is not None:
            walks[s.name] = walk
            age = await _due_age(worker, s, _time(state.cursor_us))
        ages.setdefault(s.table, []).append(age)
    _export(rescans, ages)
    # The decoded state, so a cursor this build cannot read is not kept.
    pass_context.set_cursor(encode(states))

    result = SweepRun(deleted={s.name: 0 for s in sweeps})
    failed: Exception | None = None
    started = _clock()
    turn = [s for s in sweeps if s.name in walks]
    while turn and _clock() < until:
        for s in list(turn):
            if _clock() >= until:
                break
            pass_context.check_stop()
            try:
                more = await _batch(worker, s, states[s.name], walks[s.name], batch, result)
            except Exception as e:  # noqa: BLE001 — one table's failure must not stop the others
                log.warning("%s: sweep of %s failed: %s", worker, s.table, error_summary(e))
                if failed is None:
                    failed = e
                more = False
            pass_context.set_cursor(encode(states))
            if not more:
                turn.remove(s)
    result.behind = [s.name for s in turn]
    result.seconds = _clock() - started
    if failed is not None:
        raise failed
    return result


async def _batch(
    worker: str, s: Sweep, state: _State, walk: _Walk, batch: int, result: SweepRun
) -> bool:
    """One batch of `s`; False when the sweep is done for this pass."""
    if walk.rescan and walk.after is None:
        # A rescan's first batch: it is tried from here, whatever this batch does.
        state.tried = int(_now())
    try:
        n, last = await s.delete(batch, walk.after)
    except Exception as e:  # a rescan's failure must not fail the pass
        if not walk.rescan:
            raise
        # The walk from the head crosses every dead entry a held horizon keeps: go on
        # from the cursor, and try again after the interval.
        pass_context.note_failure(e, f"{s.name} rescan")
        result.rescans_failed += 1
        log.warning("%s: rescan of %s failed: %s", worker, s.table, error_summary(e))
        walk.rescan = False
        walk.after = _time(state.cursor_us)
        return state.cursor_us is not None
    result.deleted[s.name] += n
    key = None if last is None else _micros(last)
    if key is not None:
        state.cursor_us = key if state.cursor_us is None else max(state.cursor_us, key)
    short = n < batch
    if walk.rescan:
        walk.after = last
        if short or (walk.until is not None and key is not None and key >= walk.until):
            state.done = int(_now())
            walk.rescan = False
    if not walk.rescan:
        walk.after = _time(state.cursor_us)
    return not short


def _export(rescans: dict[str, list[int | None]], ages: dict[str, list[float | None]]) -> None:
    """Export one rescan and one backlog reading per table: for a table that two sweeps
    delete from, the older rescan and the larger backlog, and nothing while either sweep has
    no reading."""
    for table, done in rescans.items():
        known = [d for d in done if d is not None]
        if len(known) == len(done):
            pg_pipeline.set_sweep_rescan(table, min(known))
    for table, read in ages.items():
        known_ages = [a for a in read if a is not None]
        if len(known_ages) == len(read):
            pg_pipeline.set_sweep_backlog(table, max(known_ages))


async def _due_age(worker: str, s: Sweep, after: datetime | None) -> float | None:
    """The sweep's backlog for the gauge; None when it could not be read."""
    try:
        return await s.due_age(after)
    except Exception as e:  # noqa: BLE001 — the pass's deletes must not wait on a gauge
        log.warning("%s: backlog of %s not read: %s", worker, s.table, error_summary(e))
        return None


def _xmin_held_s(held: list[str] | None) -> float:
    """How long the reads have seen the xmin a slot or a standby holds, (xmin, holder) as
    `pg.database_stats` reads it, stay the same; 0 for none."""
    global _xmin_seen
    if held is None:
        _xmin_seen = None
        return 0.0
    now = _clock()
    if _xmin_seen is None or _xmin_seen[0] != held[0]:
        _xmin_seen = (held[0], now)
    return now - _xmin_seen[1]


async def read_stats(worker: str, tables: Sequence[str], *, database: bool = False) -> None:
    """The vacuum statistics of `tables`, and with `database` the database's ages and
    horizon, for the gauges; first in the pass, before any delete."""
    try:
        tables_read = [
            (str(row["table"]), pg_pipeline.table_stats_from(row))
            for row in await pg.table_stats(tables)
        ]
        db = None
        if database:
            row = await pg.database_stats()
            db = pg_pipeline.database_stats_from(row, _xmin_held_s(row["replication_xmin"]))
    except Exception as e:  # noqa: BLE001 — the pass's deletes must not wait on a gauge
        log.warning("%s: vacuum statistics not read: %s", worker, error_summary(e))
        return
    for table, stats in tables_read:
        pg_pipeline.set_table_stats(table, stats)
    if db is not None:
        pg_pipeline.set_database_stats(db)
    pg_pipeline.stats_read(worker)
