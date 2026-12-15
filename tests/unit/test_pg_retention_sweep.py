"""The Postgres retention workers (`pg_retention_sweep`, `knowledge_pg_retention_sweep`,
`auth_pg_retention_sweep`) and their loop (`server.workers.pg_sweep`): keyset batches
round-robin across the sweeps, each from the cursor the last pass left in the worker's
status row; a rescan from the head every LOOM_PG_SWEEP_RESCAN_SECONDS whose failure does
not fail the pass; the sweep statements, their backlog ages and the vacuum statistics
gauges."""

from __future__ import annotations

import ast
import asyncio
import functools
import json
import pathlib
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest
from pydantic import ValidationError

from server.auth import pg_attempts, pg_claims
from server.core import idempotency, pg
from server.knowledge.store import pg_documents, pg_jobs
from server.memory.store import pg_memory
from server.observability import pg_pipeline
from server.settings import Settings, settings
from server.workers import pass_context, pg_sweep, registry
from tests.unit.clock_fake import ManualClock

ROOT = pathlib.Path(__file__).resolve().parents[2]
T0 = datetime(2026, 1, 1, tzinfo=UTC)
WALL = 2_000_000_000
WORKER = "pg_retention_sweep"
FAR = 10**9  # a budget no test reaches


def _us(t: datetime) -> int:
    return (t - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


class _Table:
    """A swept table in memory: order keys a second apart, deleted in key order."""

    def __init__(self, n: int, *, start: datetime = T0) -> None:
        self.keys = [start + timedelta(seconds=i) for i in range(n)]
        self.calls: list[datetime | None] = []
        self.ages: list[datetime | None] = []
        self.fail: BaseException | None = None

    async def delete(self, limit: int, after: datetime | None) -> tuple[int, datetime | None]:
        self.calls.append(after)
        if self.fail is not None and after is None:
            raise self.fail
        take = [k for k in self.keys if after is None or k >= after][:limit]
        self.keys = [k for k in self.keys if k not in take]
        return len(take), max(take, default=None)

    async def due_age(self, after: datetime | None) -> float:
        self.ages.append(after)
        return 7.0 if self.keys else 0.0

    def sweep(self, name: str = "expired_keys", table: str = "idempotency") -> pg_sweep.Sweep:
        return pg_sweep.Sweep(name, table, self.delete, self.due_age)


@pytest.fixture
def wall(monkeypatch: pytest.MonkeyPatch) -> ManualClock:
    monkeypatch.setattr(pg_sweep, "_clock", ManualClock(t=1000.0))
    wall = ManualClock(t=float(WALL))
    monkeypatch.setattr(pg_sweep, "_now", wall)
    monkeypatch.setattr(settings, "pg_sweep_rescan_seconds", 600)
    for store in ("_sweep_backlogs", "_sweep_rescans", "_tables", "_database", "_stats_reads"):
        monkeypatch.setattr(pg_pipeline, store, {})
    return wall


@pytest.fixture(autouse=True)
def _no_pass() -> Iterator[None]:
    yield
    pass_context.clear()


def _pass(cursor: str = "") -> pass_context.PassContext:
    return pass_context.begin(WORKER, resume_cursor=cursor)


def _cursor(c: datetime | None, done: int | None, tried: int | None) -> str:
    return json.dumps({"expired_keys": [None if c is None else _us(c), done, tried]})


def _state(ctx: pass_context.PassContext, name: str = "expired_keys") -> list[Any]:
    return list(json.loads(ctx.cursor)[name])


async def _run(sweeps: list[pg_sweep.Sweep], batch: int = 500) -> pg_sweep.SweepRun:
    return await pg_sweep.run(WORKER, sweeps, batch, FAR)


# --- the loop -----------------------------------------------------------------------------


async def test_a_pass_deletes_in_keyset_batches_and_leaves_the_cursor_after_each(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = _Table(2300)
    cursors: list[str] = []
    real = pass_context.set_cursor
    monkeypatch.setattr(pass_context, "set_cursor", lambda v: (cursors.append(v), real(v)))
    _pass(_cursor(None, WALL - 10, WALL - 10))  # an empty table's cursor: walk from None
    run = await _run([table.sweep()])
    assert run.deleted == {"expired_keys": 2300} and run.behind == []
    assert table.calls == [None, *(T0 + timedelta(seconds=499 + 500 * i) for i in range(4))]
    # Once after the plan, then after each of the five batches.
    assert len(cursors) == 6
    assert json.loads(cursors[1])["expired_keys"][0] == _us(T0 + timedelta(seconds=499))


async def test_a_new_process_resumes_from_the_cursor_the_last_pass_left(
    wall: ManualClock,
) -> None:
    table = _Table(700)
    ctx = _pass(_cursor(None, WALL - 10, WALL - 10))
    await _run([table.sweep()])
    last = T0 + timedelta(seconds=699)
    assert _state(ctx) == [_us(last), WALL - 10, WALL - 10]
    # As the supervisor binds a new process's first pass from loom.worker_status.
    table.keys.append(T0 + timedelta(seconds=800))
    table.calls.clear()
    pass_context.clear()
    ctx = _pass(ctx.cursor)
    run = await _run([table.sweep()])
    assert table.calls == [last] and run.deleted == {"expired_keys": 1}


@pytest.mark.parametrize("cursor", ["", "not json", "[1, 2]", '{"other": [1, 2, 3]}'])
async def test_an_empty_or_unreadable_cursor_or_a_missing_key_starts_a_rescan(
    wall: ManualClock, cursor: str
) -> None:
    table = _Table(1)
    ctx = _pass(cursor)
    await _run([table.sweep()])
    assert table.calls == [None]
    assert _state(ctx) == [_us(T0), WALL, WALL]


async def test_the_cursor_only_moves_forward(wall: ManualClock) -> None:
    """A caught-up sweep's empty batch leaves c, and so does a rescan batch below it."""
    c = T0 + timedelta(hours=1)
    table = _Table(0)
    ctx = _pass(_cursor(c, WALL - 10, WALL - 10))
    await _run([table.sweep()])
    assert _state(ctx)[0] == _us(c)
    ctx = _pass(ctx.cursor)
    await _run([table.sweep()])
    assert table.calls == [c, c]
    # A rescan finds one row below c: deleted, and c stays.
    table.keys = [T0]
    wall.advance(600)
    ctx = _pass(ctx.cursor)
    await _run([table.sweep()])
    assert table.calls[-1] is None and table.keys == []
    assert _state(ctx) == [_us(c), WALL + 600, WALL + 600]


async def test_a_rescan_runs_once_per_interval_and_completes_on_a_short_batch(
    wall: ManualClock,
) -> None:
    c = T0 + timedelta(seconds=10)
    table = _Table(5)  # rows 0..4, below c
    ctx = _pass(_cursor(c, None, WALL - 599))
    await _run([table.sweep()], batch=2)
    assert table.calls == [c]  # within the interval: from c
    wall.advance(1)
    ctx = _pass(ctx.cursor)
    await _run([table.sweep()], batch=2)
    # From the head, a batch at a time, until a short one: the rescan completes.
    assert table.calls[1:] == [None, T0 + timedelta(seconds=1), T0 + timedelta(seconds=3)]
    assert table.keys == [] and _state(ctx) == [_us(c), WALL + 1, WALL + 1]


async def test_a_rescan_whose_last_reaches_the_cursor_goes_on_as_the_ordinary_walk(
    wall: ManualClock,
) -> None:
    c = T0 + timedelta(seconds=1)
    table = _Table(6)
    ctx = _pass(_cursor(c, None, None))
    run = await _run([table.sweep()], batch=2)
    assert run.deleted == {"expired_keys": 6}
    assert table.calls == [None, c, T0 + timedelta(seconds=3), T0 + timedelta(seconds=5)]
    assert _state(ctx) == [_us(T0 + timedelta(seconds=5)), WALL, WALL]


async def test_an_empty_table_costs_one_statement_a_pass_and_its_first_row_sets_c(
    wall: ManualClock,
) -> None:
    table = _Table(0)
    ctx = _pass()
    await _run([table.sweep()])
    assert _state(ctx) == [None, WALL, WALL]
    for _ in range(2):
        wall.advance(60)
        ctx = _pass(ctx.cursor)
        run = await _run([table.sweep()])
        assert run.deleted == {"expired_keys": 0} and run.behind == []
    assert table.calls == [None, None, None]
    table.keys = [T0]
    ctx = _pass(ctx.cursor)
    await _run([table.sweep()])
    assert table.keys == [] and _state(ctx) == [_us(T0), WALL, WALL]


async def test_a_sweep_whose_position_is_unknown_waits_for_its_next_rescan(
    wall: ManualClock,
) -> None:
    """c null and the last rescan not completed: no batch and no due-age read."""
    table = _Table(3)
    ctx = _pass(_cursor(None, WALL - 900, WALL - 100))
    run = await _run([table.sweep()])
    assert table.calls == [] and table.ages == [] and run.deleted == {"expired_keys": 0}
    wall.advance(500)
    ctx = _pass(ctx.cursor)
    await _run([table.sweep()])
    assert table.calls == [None] and table.keys == []


def _connection(monkeypatch: pytest.MonkeyPatch, error: BaseException) -> list[Any]:
    """`pg.connection` whose deletes from the head (`after` None) raise `error` as the
    driver would; it reaches the sweep through pg.fetch's mapping."""
    seen: list[Any] = []

    class _Conn:
        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            seen.append((sql, args))
            if "DELETE" not in sql:
                return [(0.0,)]
            if args[1] is None:
                raise error
            return [(0, None)]

    @asynccontextmanager
    async def connection() -> AsyncIterator[_Conn]:
        yield _Conn()

    monkeypatch.setattr(pg, "connection", connection)
    return seen


def _real_sweep() -> pg_sweep.Sweep:
    return pg_sweep.Sweep(
        "expired_keys", "idempotency", idempotency.sweep_expired, idempotency.expired_age
    )


def _deletes(seen: list[Any]) -> list[Any]:
    return [args for sql, args in seen if "DELETE" in sql]


@pytest.mark.parametrize(
    "error",
    [
        asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout"),
        pg.PostgresUnavailableError("connection lost"),
    ],
)
async def test_a_failed_rescan_is_noted_and_the_sweep_goes_on_from_c(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    c = T0 + timedelta(hours=1)
    seen = _connection(monkeypatch, error)
    ctx = _pass(_cursor(c, WALL - 900, WALL - 900))
    run = await _run([_real_sweep()])
    assert run.rescans_failed == 1 and ctx.count == 1
    assert ctx.failures[0][0] == "expired_keys rescan"
    assert [args[1] for args in _deletes(seen)] == [None, c]
    # tried is set: the next pass, within the interval, walks from c only.
    assert _state(ctx) == [_us(c), WALL - 900, WALL]
    seen.clear()
    ctx = _pass(ctx.cursor)
    run = await _run([_real_sweep()])
    assert run.rescans_failed == 0 and [args[1] for args in _deletes(seen)] == [c]


async def test_a_failed_rescan_with_no_cursor_leaves_the_sweep_out_until_the_interval(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    error = asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout")
    seen = _connection(monkeypatch, error)
    ctx = _pass()  # the resume read failed: an empty cursor
    run = await _run([_real_sweep()])
    assert run.rescans_failed == 1 and run.deleted == {"expired_keys": 0}
    assert len(_deletes(seen)) == 1 and _state(ctx) == [None, None, WALL]
    for _ in range(3):
        seen.clear()
        wall.advance(100)
        ctx = _pass(ctx.cursor)
        run = await _run([_real_sweep()])
        assert seen == [] and run.rescans_failed == 0
    wall.advance(300)
    seen.clear()
    ctx = _pass(ctx.cursor)
    assert (await _run([_real_sweep()])).rescans_failed == 1
    assert len(_deletes(seen)) == 1


async def test_an_ordinary_batch_that_raises_fails_the_pass_and_keeps_the_last_cursor(
    wall: ManualClock,
) -> None:
    calls = 0

    async def delete(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise pg.PostgresUnavailableError("down")
        return limit, T0 + timedelta(seconds=calls)

    sweep = pg_sweep.Sweep("expired_keys", "idempotency", delete, _Table(0).due_age)
    ctx = _pass(_cursor(T0, WALL, WALL))
    with pytest.raises(pg.PostgresUnavailableError):
        await _run([sweep])
    assert _state(ctx)[0] == _us(T0 + timedelta(seconds=1))


async def test_one_sweeps_failure_leaves_the_others_their_turns_then_fails_the_pass(
    wall: ManualClock,
) -> None:
    async def down(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
        raise pg.PostgresUnavailableError("down")

    b, c = _Table(700), _Table(3)
    cursor = json.dumps({"a": [_us(T0), WALL, WALL], "b": [_us(T0), WALL, WALL]})
    ctx = _pass(cursor)  # c has no state: its rescan is due
    with pytest.raises(pg.PostgresUnavailableError):
        await _run(
            [
                pg_sweep.Sweep("a", "a", down, _Table(0).due_age),
                b.sweep("b", "b"),
                c.sweep("c", "c"),
            ]
        )
    assert b.keys == [] and c.keys == [] and len(b.calls) == 2
    assert _state(ctx, "a") == [_us(T0), WALL, WALL]
    assert _state(ctx, "c") == [_us(T0 + timedelta(seconds=2)), WALL, WALL]


async def test_a_rescan_counts_as_tried_only_once_its_first_batch_is_issued(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pass that ends before a sweep's turn leaves that sweep's rescan due."""
    clock = ManualClock(t=0.0)
    monkeypatch.setattr(pg_sweep, "_clock", clock)
    a, b = _Table(5000), _Table(3)

    async def slow(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
        clock.advance(10)
        return await a.delete(limit, after)

    stale = WALL - 900
    cursor = json.dumps({"a": [_us(T0), stale, stale], "b": [None, stale, stale]})
    ctx = _pass(cursor)
    sweeps = [pg_sweep.Sweep("a", "a", slow, a.due_age), b.sweep("b", "b")]
    await pg_sweep.run(WORKER, sweeps, 500, 10)
    assert b.calls == [] and _state(ctx, "a")[2] == WALL
    assert _state(ctx, "b") == [None, stale, stale]
    ctx = _pass(ctx.cursor)
    await pg_sweep.run(WORKER, sweeps, 500, FAR)
    assert b.calls == [None] and _state(ctx, "b") == [_us(T0 + timedelta(seconds=2)), WALL, WALL]


@pytest.mark.parametrize("stop", [asyncio.CancelledError, pass_context.PassStopped])
async def test_a_cut_or_stopped_pass_keeps_its_last_batch_and_issues_nothing_after(
    wall: ManualClock, stop: type[BaseException]
) -> None:
    calls: list[datetime | None] = []

    async def delete(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
        calls.append(after)
        if len(calls) == 2:
            raise stop
        return limit, T0 + timedelta(seconds=len(calls))

    ages: list[Any] = []

    async def due_age(after: datetime | None) -> float:
        ages.append(after)
        return 0.0

    ctx = _pass(_cursor(T0, WALL, WALL))
    with pytest.raises(stop):
        await _run([pg_sweep.Sweep("expired_keys", "idempotency", delete, due_age)])
    assert len(calls) == 2 and ages == [T0]  # the read before the first batch only
    assert _state(ctx)[0] == _us(T0 + timedelta(seconds=1))


async def test_check_stop_runs_before_every_batch(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = _Table(1200)
    checks: list[int] = []
    monkeypatch.setattr(pass_context, "check_stop", lambda: checks.append(len(table.calls)))
    _pass(_cursor(T0, WALL, WALL))
    await _run([table.sweep()])
    assert checks == [0, 1, 2]


async def test_the_sweeps_take_turns_and_a_short_batch_leaves_the_turn(
    wall: ManualClock,
) -> None:
    order: list[str] = []
    a, b = _Table(1200), _Table(300, start=T0 + timedelta(days=1))

    def tracked(table: _Table, name: str) -> pg_sweep.Sweep:
        async def delete(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
            order.append(name)
            return await table.delete(limit, after)

        return pg_sweep.Sweep(name, name, delete, table.due_age)

    cursor = json.dumps({"a": [None, WALL, WALL], "b": [None, WALL, WALL]})
    _pass(cursor)
    run = await _run([tracked(a, "a"), tracked(b, "b")])
    assert order == ["a", "b", "a", "a"]
    assert run.deleted == {"a": 1200, "b": 300}


async def test_at_the_budget_the_loop_starts_no_batch_and_reports_the_sweep_behind(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = ManualClock(t=0.0)
    monkeypatch.setattr(pg_sweep, "_clock", clock)
    table = _Table(5000)

    async def slow(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
        clock.advance(10)
        return await table.delete(limit, after)

    _pass(_cursor(T0, WALL, WALL))
    run = await pg_sweep.run(
        WORKER, [pg_sweep.Sweep("expired_keys", "idempotency", slow, table.due_age)], 500, 30
    )
    assert len(table.calls) == 3 and run.deleted == {"expired_keys": 1500}
    assert run.behind == ["expired_keys"] and run.seconds == 30


def test_the_budget_is_half_the_registry_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg_sweep, "_clock", ManualClock(t=100.0))
    for name in (WORKER, "knowledge_pg_retention_sweep", "auth_pg_retention_sweep"):
        assert registry.pass_deadline_seconds(name) == 60
        assert pg_sweep.budget_end(name) == 130


async def test_due_ages_are_read_before_the_first_batch_from_the_stored_cursor(
    wall: ManualClock,
) -> None:
    c = T0 + timedelta(seconds=3)
    order: list[str] = []
    table = _Table(5)

    async def delete(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
        order.append("delete")
        return await table.delete(limit, after)

    async def due_age(after: datetime | None) -> float:
        order.append(f"age {after is not None}")
        raise ConnectionError("down")  # recorded for nothing, fails nothing

    ctx = _pass(_cursor(c, WALL - 900, WALL - 900))  # a rescan is due
    await _run([pg_sweep.Sweep("expired_keys", "idempotency", delete, due_age)])
    assert order[0] == "age True" and set(order[1:]) == {"delete"}
    assert "idempotency" not in pg_pipeline._sweep_backlogs
    assert ctx.count == 0


async def test_the_rescan_age_is_read_from_the_stored_done_time(wall: ManualClock) -> None:
    _pass(_cursor(T0, WALL - 5000, WALL - 10))
    await _run([_Table(0).sweep()])
    assert pg_pipeline._sweep_rescans["idempotency"][0] == WALL - 5000
    pg_pipeline._sweep_rescans.clear()
    _pass(_cursor(T0, None, WALL - 10))
    await _run([_Table(0).sweep()])
    assert pg_pipeline._sweep_rescans == {}


@pytest.mark.parametrize(
    "worker",
    [
        "server.memory.workers.pg_retention_sweep",
        "server.knowledge.workers.pg_retention_sweep",
        "server.auth.pg_retention_sweep",
    ],
)
def test_each_workers_cursor_at_its_widest_fits_max_cursor(worker: str) -> None:
    import importlib

    mod = importlib.import_module(worker)
    widest = 253402300799  # 9999-12-31T23:59:59Z
    states = {
        s.name: pg_sweep._State(widest * 10**6 + 999999, widest, widest) for s in mod.sweeps()
    }
    assert len(pg_sweep.encode(states)) <= pass_context.MAX_CURSOR


def test_the_loop_module_holds_no_sql() -> None:
    tree = ast.parse((ROOT / "server/workers/pg_sweep.py").read_text())
    strings = [n.value for n in ast.walk(tree) if isinstance(n, ast.Constant)]
    assert not [s for s in strings if isinstance(s, str) and "SELECT" in s.upper()]


# --- the workers --------------------------------------------------------------------------


def _fake_worker_stores(monkeypatch: pytest.MonkeyPatch, rows: int) -> dict[str, list[Any]]:
    calls: dict[str, list[Any]] = {}

    def fake(name: str, n: int) -> tuple[Any, Any]:
        # A table per `day`, so the auth worker's two sweeps of one function each have rows.
        tables: dict[object, _Table] = {}

        async def delete(
            limit: int, after: datetime | None, **kw: Any
        ) -> tuple[int, datetime | None]:
            calls.setdefault(name, []).append(after)
            return await tables.setdefault(kw.get("day"), _Table(n)).delete(limit, after)

        async def due_age(after: datetime | None, **kw: Any) -> float:
            return await tables.setdefault(kw.get("day"), _Table(n)).due_age(after)

        return delete, due_age

    for module, delete, age in (
        (idempotency, "sweep_expired", "expired_age"),
        (pg_memory, "sweep_erasure_evidence", "erasure_evidence_age"),
        (pg_memory, "sweep_settled", "settled_age"),
        (pg_memory, "sweep_staged", "staged_age"),
        (pg_documents, "sweep_erasure_evidence", "erasure_evidence_age"),
        (pg_documents, "sweep_settled", "settled_age"),
        (pg_jobs, "expire", "expired_age"),
        (pg_attempts, "expire", "expired_age"),
        (pg_claims, "expire", "expired_age"),
    ):
        d, a = fake(f"{module.__name__}.{delete}", rows)
        monkeypatch.setattr(module, delete, d)
        monkeypatch.setattr(module, age, a)

    async def no_stats(*_: Any, **__: Any) -> Any:
        calls.setdefault("stats", []).append(1)
        return []

    monkeypatch.setattr(pg, "table_stats", no_stats)
    monkeypatch.setattr(pg, "database_stats", no_stats)
    return calls


@pytest.mark.parametrize(
    ("module", "keys"),
    [
        (
            "server.memory.workers.pg_retention_sweep",
            ["expired_keys", "expired_evidence", "swept_settled", "swept_staged"],
        ),
        (
            "server.knowledge.workers.pg_retention_sweep",
            ["expired_evidence", "swept_settled", "expired_jobs"],
        ),
        (
            "server.auth.pg_retention_sweep",
            ["expired_attempts", "expired_day_attempts", "expired_signin_state"],
        ),
    ],
)
async def test_a_worker_pass_reports_its_outcome_and_idles_once_caught_up(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch, module: str, keys: list[str]
) -> None:
    import importlib

    mod = importlib.import_module(module)
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 500)
    _fake_worker_stores(monkeypatch, 3)
    ctx = pass_context.begin(mod.WORKER)
    run = await mod.run_pass()
    assert list(run.outcome()) == [*keys, "rescans_failed", "sweep_seconds"]
    assert run.deleted == dict.fromkeys(keys, 3) and not ctx.idle
    ctx = pass_context.begin(mod.WORKER, resume_cursor=ctx.cursor)
    run = await mod.run_pass()
    assert run.deleted == dict.fromkeys(keys, 0) and ctx.idle


async def test_the_delivery_passes_issue_no_sweep(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.knowledge.app import pg_delivery as knowledge_publish
    from server.knowledge.workers import pg_delivery as knowledge_delivery
    from server.memory.app import pg_delivery as memory_publish
    from server.memory.workers import pg_delivery as memory_delivery

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    calls = _fake_worker_stores(monkeypatch, 3)

    async def none(*_: Any, **__: Any) -> Any:
        return []

    async def zero(*_: Any) -> int:
        return 0

    async def nothing_due(_limit: int) -> tuple[int, int, int]:
        return 0, 0, 0

    monkeypatch.setattr(memory_delivery, "_read_backlog", none)
    monkeypatch.setattr(knowledge_delivery, "_read_backlog", none)
    monkeypatch.setattr(pg_memory, "claim_due", none)
    monkeypatch.setattr(memory_publish, "publish_audit_outbox", zero)
    monkeypatch.setattr(knowledge_publish, "publish_due", nothing_due)
    await memory_delivery.run_pass()
    await knowledge_delivery.run_pass()
    assert calls == {}


def test_the_retention_rows_run_with_delivery_switched_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_delivery_enabled", False)
    names = [s.name for s in registry.enabled_workers()]
    retention = ("pg_retention_sweep", "knowledge_pg_retention_sweep", "auth_pg_retention_sweep")
    assert set(retention) <= set(names)
    assert "pg_delivery" not in names and "knowledge_pg_delivery" not in names
    for name in retention:
        row = next(w for w in registry._WORKERS if w.name == name)
        assert row.enabled is None and row.max_pass_setting is None
        assert row.max_pass_attr is None
        assert row.interval == "pg_delivery_interval_seconds"
        assert row.idle_interval == "pg_delivery_idle_interval_seconds"


def test_the_rescan_interval_is_at_least_a_minute() -> None:
    with pytest.raises(ValidationError):
        Settings(pg_sweep_rescan_seconds=30)
    assert Settings().pg_sweep_rescan_seconds == 600


# --- the statements -----------------------------------------------------------------------


def _fetchrow(monkeypatch: pytest.MonkeyPatch, answer: Any) -> list[tuple[str, tuple[Any, ...]]]:
    seen: list[tuple[str, tuple[Any, ...]]] = []

    async def fetchrow(sql: str, *args: Any) -> Any:
        seen.append((sql, args))
        return answer

    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    return seen


@pytest.mark.parametrize(
    ("call", "key"),
    [
        (lambda after: idempotency.sweep_expired(50, after), "expires_at"),
        (lambda after: pg_memory.sweep_erasure_evidence(50, after), "erased_at"),
        (lambda after: pg_memory.sweep_settled(50, after), "lease_until"),
        (lambda after: pg_documents.sweep_erasure_evidence(50, after), "erased_at"),
        (lambda after: pg_documents.sweep_settled(50, after), "lease_until"),
        (lambda after: pg_jobs.expire(50, after), "updated_at"),
        (lambda after: pg_attempts.expire(50, after, day=False, day_kinds=["d"]), "bucket"),
        (lambda after: pg_attempts.expire(50, after, day=True, day_kinds=["d"]), "bucket"),
    ],
)
async def test_each_sweep_returns_its_count_and_largest_key_and_binds_after(
    monkeypatch: pytest.MonkeyPatch, call: Any, key: str
) -> None:
    seen = _fetchrow(monkeypatch, (3, T0))
    assert await call(None) == (3, T0)
    assert await call(T0) == (3, T0)
    (sql, first), (_, second) = seen
    assert sql.endswith(f"SELECT count(*), max({key}) FROM gone")
    assert f"{key} >= coalesce(" in sql and "FOR UPDATE SKIP LOCKED" in sql
    assert f"ORDER BY {key} LIMIT" in sql
    assert None in first and T0 in second and 50 in first


async def test_erasure_evidence_is_swept_after_its_hours(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "pg_erasure_evidence_hours", 6)
    seen = _fetchrow(monkeypatch, (3, T0))
    assert await pg_memory.sweep_erasure_evidence(50) == (3, T0)
    assert seen[0][1] == (6, 50, None)
    assert "counters AS (DELETE FROM loom.memory_usage_counters" in seen[0][0]


async def test_job_expiry_is_one_autocommit_statement(monkeypatch: pytest.MonkeyPatch) -> None:
    @asynccontextmanager
    async def no_transaction() -> AsyncIterator[Any]:
        raise AssertionError("expire runs outside a transaction")
        yield

    monkeypatch.setattr(pg, "transaction", no_transaction)
    _fetchrow(monkeypatch, (0, None))
    assert await pg_jobs.expire(10) == (0, None)


def _fetchval(monkeypatch: pytest.MonkeyPatch, answer: Any) -> list[tuple[str, tuple[Any, ...]]]:
    seen: list[tuple[str, tuple[Any, ...]]] = []

    async def fetchval(sql: str, *args: Any) -> Any:
        seen.append((sql, args))
        return answer

    monkeypatch.setattr(pg, "fetchval", fetchval)
    return seen


@pytest.mark.parametrize(
    "age",
    [
        idempotency.expired_age,
        pg_memory.erasure_evidence_age,
        pg_memory.settled_age,
        pg_documents.erasure_evidence_age,
        pg_documents.settled_age,
        pg_jobs.expired_age,
        functools.partial(pg_attempts.expired_age, day=False, day_kinds=["d"]),
        functools.partial(pg_attempts.expired_age, day=True, day_kinds=["d"]),
    ],
)
async def test_a_due_age_is_zero_for_none_and_binds_the_cursor(
    monkeypatch: pytest.MonkeyPatch, age: Any
) -> None:
    seen = _fetchval(monkeypatch, None)
    assert await age(T0) == 0.0
    assert T0 in seen[0][1] and seen[0][0].endswith("LIMIT 1")
    _fetchval(monkeypatch, 12.5)
    assert await age(None) == 12.5


async def test_each_delivery_due_age_reads_its_own_sweeps_predicate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _fetchval(monkeypatch, None)
    await pg_memory.settled_age(None)
    await pg_documents.settled_age(None)
    memory, knowledge = seen[0][0], seen[1][0]
    assert "fenced_until" in memory and "fenced_until" not in knowledge
    assert pg_memory._SETTLED in memory and pg_documents._SETTLED in knowledge


# --- the statistics -----------------------------------------------------------------------


def test_a_table_row_maps_to_its_gauges() -> None:
    after_failover = {
        "dead_tuples": 5000,
        "reltuples": 1_000_000.0,
        "vacuum_age": None,
        "xid_age": 1234,
    }
    stats = pg_pipeline.table_stats_from(after_failover)
    assert stats == pg_pipeline.TableStats(5000, 0.005, None, 1234)
    never_analysed = {**after_failover, "reltuples": -1.0, "vacuum_age": 30.0}
    assert pg_pipeline.table_stats_from(never_analysed) == pg_pipeline.TableStats(
        5000, None, 30.0, 1234
    )


# A database read where nothing holds a snapshot.
QUIET = {"backend_s": 0.0, "prepared_xact_s": 0.0, "replication_xmin": None}
# One where nothing holds the horizon.
CLEAR = {
    "xid_age": 1,
    "mxid_age": 1,
    "backend": 0,
    "replication_slot": 0,
    "prepared_xact": 0,
    "catalog_xmin_age": 0,
    **QUIET,
}


def test_a_lagging_logical_slot_holds_no_data_horizon() -> None:
    row = {
        **CLEAR,
        "xid_age": 300,
        "mxid_age": 20,
        "prepared_xact": 7,
        "catalog_xmin_age": 50_000_000,
    }
    stats = pg_pipeline.database_stats_from(row, 0.0)
    assert stats.oldest_xmin_age == {"backend": 0, "replication_slot": 0, "prepared_xact": 7}
    assert stats.catalog_xmin_age == 50_000_000 and stats.xid_age == 300
    assert stats.snapshot_age_s == {"backend": 0.0, "replication_slot": 0.0, "prepared_xact": 0.0}


def test_a_held_xmin_counts_under_the_holder_the_read_names() -> None:
    """The holders of the seconds are those of the transaction ids: a slot's xmin under
    `replication_slot`, a standby's, which its walsender holds, under `backend`, with the
    longer of it and the oldest open transaction."""
    slot = {**CLEAR, "backend_s": 5.0, "replication_xmin": ["900", "replication_slot"]}
    assert pg_pipeline.database_stats_from(slot, 40.0).snapshot_age_s == {
        "backend": 5.0,
        "replication_slot": 40.0,
        "prepared_xact": 0.0,
    }
    standby = {**slot, "replication_xmin": ["900", "backend"]}
    assert pg_pipeline.database_stats_from(standby, 40.0).snapshot_age_s["backend"] == 40.0
    assert pg_pipeline.database_stats_from(standby, 2.0).snapshot_age_s["backend"] == 5.0


async def test_a_slot_or_standby_xmin_is_timed_from_the_first_read_that_found_it_behind(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(pg_sweep, "_clock", clock)
    monkeypatch.setattr(pg_sweep, "_xmin_seen", None)
    held: list[str] | None = None

    async def tables(names: Any) -> list[Any]:
        return []

    async def database() -> Any:
        return {**CLEAR, "backend_s": 75.0, "replication_xmin": held}

    monkeypatch.setattr(pg, "table_stats", tables)
    monkeypatch.setattr(pg, "database_stats", database)

    async def seconds(xmin: str | None) -> dict[str, float]:
        nonlocal held
        held = None if xmin is None else [xmin, "replication_slot"]
        await pg_sweep.read_stats(WORKER, [], database=True)
        return pg_pipeline._database[""][0].snapshot_age_s

    assert await seconds("900") == {
        "backend": 75.0,
        "replication_slot": 0.0,
        "prepared_xact": 0.0,
    }
    clock.advance(40)
    assert (await seconds("900"))["replication_slot"] == 40.0
    clock.advance(30)
    assert (await seconds("950"))["replication_slot"] == 0.0  # the slot's xmin moved on
    clock.advance(5)
    assert (await seconds(None))["replication_slot"] == 0.0  # caught up
    clock.advance(5)
    assert (await seconds("950"))["replication_slot"] == 0.0


def test_the_snapshot_read_names_each_holder_s_source() -> None:
    """The statement's shape only: the integration suite times an open transaction against a
    real Postgres, and no test there holds a slot's or a standby's xmin."""
    sql = pg._DATABASE_STATS
    assert "max(extract(epoch FROM now() - a.xact_start))" in sql
    assert "max(extract(epoch FROM now() - prepared)) FROM pg_prepared_xacts" in sql
    assert "SELECT xmin AS x, 'replication_slot' AS holder FROM pg_replication_slots" in sql
    # A standby's xmin is its physical walsender's: no database, unlike a logical one's.
    assert "SELECT a.backend_xmin, 'backend' FROM pg_stat_activity a" in sql
    assert "WHERE a.datid IS NULL AND a.pid IN (SELECT r.pid FROM pg_stat_replication r)" in sql
    assert "WHERE pid = pg_backend_pid()" in sql


def test_the_horizon_read_leaves_out_vacuums_and_logical_walsenders() -> None:
    sql = pg._DATABASE_STATS
    assert "a.pid NOT IN (SELECT v.pid FROM pg_stat_progress_vacuum v)" in sql
    # A logical walsender is told from pg_stat_replication's pid, which every role sees;
    # backend_type is hidden from a role without pg_read_all_stats.
    assert "a.datid IS NOT NULL AND a.pid IN (SELECT r.pid FROM pg_stat_replication r)" in sql
    assert "backend_type" not in sql
    assert "(a.datid = d.oid OR a.datid IS NULL)" in sql  # physical walsenders count
    assert "max(age(xmin)) FROM pg_replication_slots" in sql


async def test_the_statistics_read_feeds_the_gauges_and_a_failure_records_nothing(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = {"table": "idempotency", "dead_tuples": 1, "reltuples": 10.0, "vacuum_age": 2.0}

    async def tables(names: Any) -> list[Any]:
        assert list(names) == ["idempotency"]
        return [{**row, "xid_age": 5}]

    async def database() -> Any:
        return {
            "xid_age": 9,
            "mxid_age": 8,
            "backend": 1,
            "replication_slot": 2,
            "prepared_xact": 3,
            "catalog_xmin_age": 4,
            **QUIET,
            "backend_s": 61.5,
        }

    monkeypatch.setattr(pg, "table_stats", tables)
    monkeypatch.setattr(pg, "database_stats", database)
    await pg_sweep.read_stats(WORKER, ["idempotency"], database=True)
    assert pg_pipeline._tables["idempotency"][0].dead_tuple_ratio == 0.1
    assert pg_pipeline._database[""][0].oldest_xmin_age["replication_slot"] == 2
    assert pg_pipeline._database[""][0].snapshot_age_s["backend"] == 61.5
    assert WORKER in pg_pipeline._stats_reads

    async def down(*_: Any) -> Any:
        raise ConnectionError("down")

    for store in ("_tables", "_database", "_stats_reads"):
        getattr(pg_pipeline, store).clear()
    monkeypatch.setattr(pg, "table_stats", down)
    await pg_sweep.read_stats(WORKER, ["idempotency"], database=True)
    assert pg_pipeline._tables == {} and pg_pipeline._stats_reads == {}


def _gauges(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    gauges: dict[str, Any] = {}

    class _Meter:
        def create_histogram(self, **kw: Any) -> Any:
            return object()

        create_counter = create_histogram

        def create_observable_gauge(self, *, name: str, callbacks: list[Any], **kw: Any) -> None:
            gauges[name] = callbacks[0]

    for name in ("_search_wait", "_projection_lag", "_inserts", "_insert_rows"):
        monkeypatch.setattr(pg_pipeline, name, None)
    pg_pipeline.register(_Meter())
    return gauges


def test_stale_readings_are_cut_but_their_ages_still_export(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    mono = ManualClock(t=1000.0)
    monkeypatch.setattr(pg_pipeline.time, "monotonic", mono)
    monkeypatch.setattr(pg_pipeline.time, "time", lambda: WALL + 100.0)
    monkeypatch.setattr(settings, "otel_metrics_export_interval_s", 10)
    gauges = _gauges(monkeypatch)
    cut = ("loom.pg.sweep_backlog_age_s", "loom.pg.sweep_rescan_age_s", "loom.pg.table.xid_age")
    ages = ("loom.pg.sweep_reading_age_s", "loom.pg.stats_reading_age_s")
    assert [gauges[n](None) for n in (*cut, *ages)] == [[]] * 5  # no reading taken
    pg_pipeline.set_sweep_backlog("idempotency", 0.0)
    pg_pipeline.set_sweep_rescan("idempotency", WALL)
    pg_pipeline.set_table_stats("idempotency", pg_pipeline.TableStats(1, 0.1, 2.0, 3))
    pg_pipeline.stats_read(WORKER)
    assert gauges["loom.pg.sweep_backlog_age_s"](None)[0].value == 0.0
    assert gauges["loom.pg.sweep_rescan_age_s"](None)[0].value == 100.0
    mono.advance(25)
    assert [gauges[n](None) for n in cut] == [[]] * 3
    (reading,) = gauges["loom.pg.sweep_reading_age_s"](None)
    assert reading.value == 25 and reading.attributes == {"table": "idempotency"}
    (stats,) = gauges["loom.pg.stats_reading_age_s"](None)
    assert stats.value == 25 and stats.attributes == {"worker": WORKER}


def test_the_horizon_gauge_has_a_point_per_holder(
    wall: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    gauges = _gauges(monkeypatch)
    pg_pipeline.set_database_stats(
        pg_pipeline.DatabaseStats(
            9,
            8,
            {"backend": 1, "replication_slot": 0, "prepared_xact": 0},
            4,
            {"backend": 61.0, "replication_slot": 2.0, "prepared_xact": 0.0},
        )
    )
    points = gauges["loom.pg.database.oldest_xmin_age"](None)
    assert {p.attributes["holder"]: p.value for p in points} == {
        "backend": 1,
        "replication_slot": 0,
        "prepared_xact": 0,
    }
    snapshots = gauges["loom.pg.database.oldest_snapshot_age_s"](None)
    assert {p.attributes["holder"]: p.value for p in snapshots} == {
        "backend": 61.0,
        "replication_slot": 2.0,
        "prepared_xact": 0.0,
    }
    assert [p.value for p in gauges["loom.pg.database.catalog_xmin_age"](None)] == [4]


async def test_each_attempt_kind_is_swept_past_its_own_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The hour sweep leaves the day kinds alone and the day sweep takes only them, each a
    bucket past its window."""
    from server.auth import pg_retention_sweep
    from server.auth.attempts import DAY_KINDS

    seen = _fetchrow(monkeypatch, (0, None))
    hour, day, _ = pg_retention_sweep.sweeps()
    await hour.delete(50, None)
    await day.delete(50, None)
    (hour_sql, hour_args), (day_sql, day_args) = seen
    assert "kind <> ALL($1::text[])" in hour_sql and "secs => 3610" in hour_sql
    assert "kind = ANY($1::text[])" in day_sql and "secs => 86410" in day_sql
    assert hour_args[0] == day_args[0] == sorted(DAY_KINDS | {f"{k}.ok" for k in DAY_KINDS})
    # The backlog age reads the same rows, the day kinds at the same place.
    ages = _fetchval(monkeypatch, None)
    await hour.due_age(None)
    assert "kind <> ALL($1::text[])" in ages[0][0] and ages[0][1][0] == hour_args[0]
