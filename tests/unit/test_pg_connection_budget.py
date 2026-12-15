"""A process's Postgres connections: the pool's wait bound, the dedicated session classes,
a saga's long reservation, and the sizes boot refuses (`server/core/pg.py`)."""

from __future__ import annotations

import ast
import asyncio
import contextvars
import time
import weakref
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import asyncpg
import pytest
from pydantic import ValidationError

from server.core import background, pg, request_work
from server.erasure.app import saga
from server.erasure.app.saga_steps import ErasureStepError
from server.memory.app import after_write
from server.memory.app.run_feedback import ClaimBusyError
from server.settings import settings
from server.settings.catalog import StorageSettings
from server.workers import child
from tests.unit.pg_lock_fake import LockConn, Opens, idle_lock_sessions, idle_stack, short, until
from tests.unit.pg_lock_fake import idle_locks as idle_locks
from tests.unit.pg_pool_fake import FakePool

ROOT = Path(__file__).resolve().parents[2]
# A test that waits on a pool or session deadline takes `pg_clock`, which needs a function
# loop: its time moves only while every task waits, so a paused runner cannot spend one.
on_clock = pytest.mark.asyncio(loop_scope="function")


@pytest.fixture(autouse=True)
def _fresh_state(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "_pool_places_by_loop", weakref.WeakKeyDictionary())
    monkeypatch.setattr(pg, "_class_places_by_loop", weakref.WeakKeyDictionary())
    monkeypatch.setattr(pg, "_overloaded", dict.fromkeys(("pool", "short", "long", "proof"), 0))
    monkeypatch.setattr(settings, "pg_pool_max_size", 2)
    monkeypatch.setattr(settings, "pg_acquire_wait_ms", 50)
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 400)


async def _hold(pool: FakePool, entered: asyncio.Event, leave: asyncio.Event) -> None:
    async with pg._acquire(pool):
        entered.set()
        await leave.wait()


async def _fill(pool: FakePool, n: int) -> tuple[asyncio.Event, list[asyncio.Task[None]]]:
    leave = asyncio.Event()
    holders = []
    for _ in range(n):
        entered = asyncio.Event()
        holders.append(asyncio.create_task(_hold(pool, entered, leave)))
        await entered.wait()
    return leave, holders


def _answering() -> contextvars.Context:
    ctx = contextvars.copy_context()
    ctx.run(pg.answer_request)
    return ctx


@on_clock
async def test_a_request_that_finds_the_pool_full_answers_overloaded_after_its_wait(
    pg_clock,
) -> None:
    pool = FakePool()
    leave, holders = await _fill(pool, 2)

    async def checkout() -> None:
        async with pg._acquire(pool):
            pass

    started = pg_clock()
    ctx = _answering()
    bag = ctx.run(request_work.begin)
    task = asyncio.create_task(checkout(), context=ctx)
    await asyncio.sleep(0.01)
    assert pg.pool_reading()["waiters"] == 1 and pg.pool_reading()["in_use"] == 2
    with pytest.raises(pg.PgPoolBusyError) as refused:
        await task
    assert pg_clock() - started == pytest.approx(0.05)
    assert bag.pg_wait_ms == pytest.approx(50)  # the request's bag keeps the refused wait
    assert refused.value.status_code == 503 and refused.value.code == "OVERLOADED"
    assert refused.value.extra["retry_after_s"] >= 1
    assert pg.pool_reading()["overloaded_total"]["pool"] == 1
    assert pool.acquired == 2  # the refused checkout never reached asyncpg
    leave.set()
    await asyncio.gather(*holders)


@on_clock
@pytest.mark.parametrize("who", ["background", "reserved request"])
async def test_background_work_and_a_reserved_saga_wait_for_the_statement_timeout(
    who: str, pg_clock
) -> None:
    pool = FakePool()
    leave, holders = await _fill(pool, 2)

    async def checkout() -> None:
        if who == "reserved request":
            pg.answer_request()
            async with pg.reserve_long():
                async with pg._acquire(pool):
                    return
        async with pg._acquire(pool):
            return

    task = asyncio.create_task(checkout(), context=contextvars.Context())
    await asyncio.sleep(0.15)  # past pg_acquire_wait_ms
    assert not task.done()
    leave.set()
    await task
    await asyncio.gather(*holders)
    assert pg.pool_reading()["overloaded_total"]["pool"] == 0


@on_clock
@pytest.mark.parametrize("cold", [True, False])
async def test_a_slow_connect_is_an_outage_never_contention(cold: bool, pg_clock) -> None:
    # Free places, and a connect slower than pg_acquire_wait_ms: a cold pool, or one
    # whose idle connections expired, pays the connect within the statement timeout.
    pool = FakePool(connect_s=0.1)
    if not cold:
        async with pg._acquire(pool):
            pass
    ctx = _answering()
    await asyncio.create_task(_checkout(pool), context=ctx)
    pool.connect_s = 1.0  # past the statement timeout
    with pytest.raises(pg.PostgresUnavailableError):
        await asyncio.create_task(_checkout(pool), context=ctx)
    reading = pg.pool_reading()
    assert reading["overloaded_total"]["pool"] == 0 and reading["in_use"] == 0


async def _checkout(pool: FakePool) -> None:
    async with pg._acquire(pool):
        pass


@on_clock
async def test_a_cancelled_release_keeps_the_place_until_asyncpg_has_the_connection(
    pg_clock,
) -> None:
    pool = FakePool(release_s=0.2)
    leave, holders = await _fill(pool, 2)
    holder = holders[0]
    holder.cancel()  # leaves its block, and its release starts resetting
    await asyncio.sleep(0.05)
    holder.cancel()  # cancelled again, inside the release
    await asyncio.sleep(0.01)
    assert holder.done() and pg.pool_reading()["in_use"] == 2
    await asyncio.sleep(0.25)
    assert pool.released == 1 and pg.pool_reading()["in_use"] == 1
    leave.set()
    await asyncio.gather(*holders, return_exceptions=True)


class _Session:
    def __init__(self, opened: list[_Session]) -> None:
        self.closed = False
        opened.append(self)

    async def close(self, *, timeout: float) -> None:  # noqa: ASYNC109 — asyncpg's API
        self.closed = True


@pytest.fixture
def sessions(monkeypatch: pytest.MonkeyPatch) -> list[_Session]:
    opened: list[_Session] = []

    async def connect(**_: Any) -> _Session:
        return _Session(opened)

    monkeypatch.setattr(pg, "connect_dedicated", connect)
    monkeypatch.setattr(settings, "pg_dedicated_max_sessions", 2)
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 1)
    return opened


@on_clock
async def test_a_third_short_session_on_a_request_answers_overloaded(sessions, pg_clock) -> None:
    leave = asyncio.Event()
    entered = asyncio.Semaphore(0)

    async def hold() -> None:
        async with pg.dedicated():
            entered.release()
            await leave.wait()

    holders = [asyncio.create_task(hold()) for _ in range(2)]
    for _ in holders:
        await entered.acquire()

    async def third() -> None:
        async with pg.dedicated():
            pytest.fail("a third session opened")

    with pytest.raises(pg.PgSessionBusyError):
        await asyncio.create_task(third(), context=_answering())
    assert len(sessions) == 2
    assert pg.pool_reading()["overloaded_total"]["short"] == 1
    # A cancelled holder gives its place back once its session is closed.
    holders[0].cancel()
    await asyncio.sleep(0.01)
    assert sessions[0].closed and pg.pool_reading()["dedicated"]["short"] == {
        "in_use": 1,
        "max": 2,
        "idle_locks": 0,
    }
    leave.set()
    await holders[1]
    assert pg.pool_reading()["dedicated"]["short"] == {"in_use": 0, "max": 2, "idle_locks": 0}


@on_clock
async def test_a_session_waits_for_its_place_no_longer_than_its_caller_has(
    sessions, pg_clock
) -> None:
    """Fails when a caller with less time left than the background wait (an org's removal
    from a pre-copy, in its share of the pass) waits for a long place the whole background
    wait, holding its pass past its end; or when a longer time left waits past the
    background wait."""
    leave = asyncio.Event()
    entered = asyncio.Event()

    async def hold() -> None:
        async with pg.dedicated(session_class="long"):
            entered.set()
            await leave.wait()

    holder = asyncio.create_task(hold())
    await entered.wait()
    for wait_s, waited in ((0.1, 0.1), (5.0, 0.4)):
        started = pg_clock()
        with pytest.raises(pg.PgSessionBusyError):
            async with pg.dedicated(session_class="long", wait_s=wait_s):
                pytest.fail("a second long session opened")
        assert pg_clock() - started == pytest.approx(waited)
    leave.set()
    await holder


@pytest.mark.asyncio
async def test_a_saga_opens_its_steps_on_its_one_reservation(sessions) -> None:
    async with pg.reserve_long():
        assert pg.pool_reading()["dedicated"]["long"] == {"in_use": 1, "max": 1, "idle_locks": 0}
        for _ in range(3):  # steps one after another, no second place
            async with pg.dedicated(session_class="long"):
                assert pg.pool_reading()["dedicated"]["long"] == {
                    "in_use": 1,
                    "max": 1,
                    "idle_locks": 0,
                }
        async with pg.dedicated(session_class="long"):
            with pytest.raises(RuntimeError):
                async with pg.dedicated(session_class="long"):
                    pass
        # A short session is not the reservation's.
        async with pg.dedicated():
            assert pg.pool_reading()["dedicated"]["short"] == {
                "in_use": 1,
                "max": 2,
                "idle_locks": 0,
            }
    assert pg.pool_reading()["dedicated"]["long"] == {"in_use": 0, "max": 1, "idle_locks": 0}
    assert len(sessions) == 5


@on_clock
async def test_a_cancelled_step_keeps_the_reservation_until_its_session_is_gone(
    monkeypatch, pg_clock
) -> None:
    class _SlowClose:
        async def close(self, *, timeout: float) -> None:  # noqa: ASYNC109 — asyncpg's API
            await asyncio.sleep(0.2)

    async def connect(**_: Any) -> _SlowClose:
        return _SlowClose()

    monkeypatch.setattr(pg, "connect_dedicated", connect)
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 1)
    entered = asyncio.Event()

    async def saga() -> None:
        async with pg.reserve_long(), pg.dedicated(session_class="long"):
            entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(saga())
    await entered.wait()
    task.cancel()  # leaves the step, and its session starts closing
    await asyncio.sleep(0.05)
    task.cancel()  # cancelled again, inside the close
    await asyncio.sleep(0.01)
    assert task.done() and pg.pool_reading()["dedicated"]["long"] == {
        "in_use": 1,
        "max": 1,
        "idle_locks": 0,
    }
    await asyncio.sleep(0.25)
    assert pg.pool_reading()["dedicated"]["long"] == {"in_use": 0, "max": 1, "idle_locks": 0}


@on_clock
async def test_a_busy_long_place_refuses_a_request_and_waits_for_a_migration(
    sessions, pg_clock
) -> None:
    leave = asyncio.Event()
    entered = asyncio.Event()

    async def saga_running() -> None:
        async with pg.reserve_long():
            entered.set()
            await leave.wait()

    holder = asyncio.create_task(saga_running())
    await entered.wait()

    async def request() -> None:
        async with pg.reserve_long():
            pytest.fail("a second reservation was taken")

    with pytest.raises(pg.PgSessionBusyError):
        await asyncio.create_task(request(), context=_answering())

    async def migrate() -> None:
        async with pg.migration_session():
            pass

    booting = asyncio.create_task(migrate())
    await asyncio.sleep(0.5)  # past the statement timeout too
    assert not booting.done()
    leave.set()
    await asyncio.gather(holder, booting)
    assert pg.pool_reading()["overloaded_total"]["long"] == 1


@on_clock
async def test_a_retirement_proof_whose_wait_ends_proves_nothing(monkeypatch, pg_clock) -> None:
    monkeypatch.setattr(settings, "pg_dsn", "postgres://u@h/d")

    async def connect(*_: Any, **__: Any) -> Any:
        pytest.fail("the proof connected without its slot")

    monkeypatch.setattr(asyncpg, "connect", connect)
    assert await pg._class_places("proof").enter(0)
    recorded = {"deployment_id": "d", "epoch": 1}
    end = pg_clock() + 0.05
    assert not await pg.retirement_settled(pg.UUID(int=1), recorded, legacy=False, end=end)
    assert pg_clock() == pytest.approx(end)
    assert pg.pool_reading()["overloaded_total"]["proof"] == 1


@pytest.mark.asyncio
async def test_work_that_outlives_its_request_waits_as_background_work() -> None:
    seen: list[float] = []

    async def wait() -> None:
        seen.append(pg.acquire_wait_s())

    async def answer() -> list[bool]:
        async with pg.reserve_long():
            await background.create_deferred_task(wait())
            await after_write.schedule(wait(), name="test")  # type: ignore[misc]
            reservations = [
                ctx.run(pg._holding_reservation)
                for ctx in (
                    background._outside_lane(),
                    pg.leave_request(contextvars.copy_context()),
                )
            ]
        with pg.background_waits():
            await wait()
        await wait()
        return reservations

    # The request's own context, so the mark never reaches the tests that run after.
    reservations = await asyncio.create_task(answer(), context=_answering())
    assert seen == [0.4, 0.4, 0.4, 0.05] and reservations == [False, False]


def _busy_step(error: Exception) -> ErasureStepError:
    return ErasureStepError("pg.memory", error)


def test_a_busy_postgres_gives_its_attempt_back_and_other_overload_does_not() -> None:
    from server.core.errors import OverloadedError

    assert saga._gives_back_attempt(_busy_step(pg.PgPoolBusyError("busy")))
    assert saga._gives_back_attempt(_busy_step(pg.PgSessionBusyError("busy")))
    assert saga._gives_back_attempt(pg.PgSessionBusyError("busy"))
    assert not saga._gives_back_attempt(_busy_step(OverloadedError("lease")))
    retraction = ClaimBusyError("ns", holder="retraction/1", saga="s")
    assert not saga._gives_back_attempt(_busy_step(retraction))
    erasure = ClaimBusyError("ns", holder="erasure:other/1", saga="s")
    assert saga._gives_back_attempt(_busy_step(erasure)) is erasure.by_erasure


def _drain_step(kind: str, **extra: Any) -> ErasureStepError:
    from server.core.lease_writes import _LEFT_TO_EXPIRE, FenceUnavailableError

    return ErasureStepError(
        "memory.refusals", FenceUnavailableError(_LEFT_TO_EXPIRE, kind=kind, **extra)
    )


def test_a_drain_meeting_a_fence_left_to_expire_gives_its_erasure_attempt_back() -> None:
    """The fence frees by its TTL, and the open erasure refuses new intake of its scope
    meanwhile: the attempt is not one the saga spends."""
    assert saga._gives_back_attempt(_drain_step("left_to_expire"))
    assert not saga._gives_back_attempt(_drain_step("admission_deadline"))


def test_a_transient_drain_failure_logs_its_fence_wait_and_count(caplog) -> None:
    caplog.set_level("WARNING", logger=saga.log.name)
    left = _drain_step("left_to_expire", fence="1a2b3c4d/5", retry_after_s=42)
    saga._log_transient_failure("e1", left)
    assert (
        "erasure e1 failed at step memory.refusals (transient, will retry, attempt not "
        "counted): FenceUnavailableError status 503 kind=left_to_expire fence=1a2b3c4d/5 "
        "frees_in_s=42: another write" in caplog.text
    )
    caplog.clear()
    saga._log_transient_failure("e1", _drain_step("admission_deadline", fence="1a2b3c4d/5"))
    assert "(transient, will retry, attempt counted): " in caplog.text
    assert "frees_in_s" not in caplog.text


def test_the_settings_refuse_a_pool_one_request_fills_alone() -> None:
    floor = 2  # a search's validation holds two pooled connections at once
    StorageSettings(pg_pool_max_size=floor)
    with pytest.raises(ValidationError, match="pg_pool_max_size"):
        StorageSettings(pg_pool_max_size=floor - 1)
    # The workers child's size reaches it as LOOM_PG_POOL_MAX_SIZE, and its own settings
    # refuse it there too; 0 leaves the child this process's size.
    for size in (0, floor):
        StorageSettings(workers_child_pg_pool_max_size=size)
    with pytest.raises(ValidationError, match="0 or at least 2"):
        StorageSettings(workers_child_pg_pool_max_size=1)


def test_the_workers_child_runs_its_own_postgres_sizes(monkeypatch) -> None:
    assert "LOOM_PG_POOL_MAX_SIZE" not in child.child_env({})
    monkeypatch.setattr(settings, "workers_child_pg_pool_max_size", 8)
    monkeypatch.setattr(settings, "workers_child_pg_dedicated_max_sessions", 2)
    monkeypatch.setattr(settings, "workers_child_pg_dedicated_long_max_sessions", 3)
    env = child.child_env({"LOOM_PG_POOL_MAX_SIZE": "4"})
    assert env["LOOM_PG_POOL_MAX_SIZE"] == "8"
    assert env["LOOM_PG_DEDICATED_MAX_SESSIONS"] == "2"
    assert env["LOOM_PG_DEDICATED_LONG_MAX_SESSIONS"] == "3"


class _Stop(Exception):
    pass


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, str]]:
    """Records each new pool's and session's `server_settings`; a session then raises `_Stop`."""
    sent: list[dict[str, str]] = []

    async def create_pool(_dsn: str, **kw: Any) -> FakePool:
        sent.append(kw["server_settings"])
        return FakePool()

    async def connect(_dsn: str, **kw: Any) -> Any:
        sent.append(kw["server_settings"])
        raise _Stop

    monkeypatch.setattr(asyncpg, "create_pool", create_pool)
    monkeypatch.setattr(asyncpg, "connect", connect)
    return sent


@pytest.mark.asyncio
async def test_every_session_sends_the_dead_client_checks(monkeypatch, sent) -> None:
    """The pool, a dedicated session and the retirement proof each start with keepalives
    and with the connection check, which stops a statement whose client is gone."""
    monkeypatch.setattr(settings, "pg_dsn", "postgres://u@h/d")
    monkeypatch.setattr(pg, "_pools", weakref.WeakKeyDictionary())
    await pg.open_pool()
    with pytest.raises(_Stop):
        await pg.connect_dedicated()
    recorded = {"deployment_id": "d", "epoch": 1}
    end = time.monotonic() + 1
    assert not await pg.retirement_settled(pg.UUID(int=1), recorded, legacy=False, end=end)
    assert len(sent) == 3
    for startup in sent:
        assert pg.DEAD_CLIENT_CHECKS.items() <= startup.items(), startup
        assert startup["client_connection_check_interval"] == "10s"
        assert startup["tcp_keepalives_idle"] == "30"
        assert startup["jit"] == "off"


@pytest.mark.asyncio
async def test_the_router_directory_sessions_send_the_dead_client_checks(monkeypatch, sent) -> None:
    """The router's pool and its `loom router migrate` session end with a killed or
    vanished process too, so a stopped index build frees its lock for the next run."""
    from server.router import directory

    monkeypatch.setattr(settings, "router_pg_dsn", "postgres://u@h/router")
    monkeypatch.setattr(directory, "_pool", None)
    await directory.pool()
    with pytest.raises(_Stop):
        async with directory._dedicated():
            pass
    assert len(sent) == 2
    for startup in sent:
        assert pg.DEAD_CLIENT_CHECKS.items() <= startup.items(), startup
        assert startup["application_name"] == "loom-router"


def test_the_readings_carry_no_tenant() -> None:
    reading = pg.pool_reading()
    assert set(reading) == {
        "in_use",
        "waiters",
        "idle",
        "size",
        "max",
        "dedicated",
        "overloaded_total",
    }
    assert set(reading["dedicated"]) == {"short", "long", "proof"}
    for counts in reading["dedicated"].values():
        assert set(counts) == {"in_use", "max", "idle_locks"}


def test_no_reading_names_its_process(monkeypatch) -> None:
    """A process id is a label per restart; each process exports under its own resource."""
    from server.observability import metrics_gauges

    monkeypatch.setattr(settings, "pg_dedicated_max_sessions", 3)
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 2)

    gauges: dict[str, Any] = {}

    class _Meter:
        def create_observable_gauge(self, *, name: str, callbacks: list[Any], **_: Any) -> None:
            gauges[name] = callbacks

    metrics_gauges._register_pg_pool_gauges(_Meter())
    assert {"loom.pg.pool.in_use", "loom.pg.dedicated.in_use", "loom.pg.overloaded_total"} <= set(
        gauges
    )
    for name, (callback,) in gauges.items():
        for point in callback(None):
            assert "loom.pid" not in (point.attributes or {}), name
    (most,) = gauges["loom.pg.dedicated.max"]
    caps = {point.attributes["class"]: point.value for point in most(None)}
    assert caps == {"short": 3, "long": 2, "proof": 1}, caps
    (idle,) = gauges["loom.pg.dedicated.idle_locks"]
    assert {point.attributes["class"]: point.value for point in idle(None)} == {
        "short": 0,
        "long": 0,
        "proof": 0,
    }


def test_a_process_with_a_postgres_dsn_exports_the_postgres_gauges(
    monkeypatch,
) -> None:
    """Under either authority: one under the ClickHouse authority opens sessions on a
    pre-copy's Postgres (`authority_copy`)."""
    from server.observability import metrics_gauges

    names: list[str] = []

    class _Meter:
        def create_observable_gauge(self, *, name: str, **_: Any) -> None:
            names.append(name)

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    for dsn in ("", "postgresql://loom@pg/loom"):
        names.clear()
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        metrics_gauges._register_process_gauges(_Meter())
        assert ("loom.pg.pool.in_use" in names) is bool(dsn), names


def _calls(path: Path) -> list[str]:
    """The connecting calls of `path`, in source order: `connect_dedicated` called bare
    (imported by name) as well as through `pg`."""
    text = path.read_text()
    if "connect" not in text and "create_pool" not in text:
        return []
    found = []
    for node in ast.walk(ast.parse(text)):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Name) and func.id == "connect_dedicated":
            found.append((node.lineno, "connect_dedicated"))
        elif (
            isinstance(func, ast.Attribute)
            and isinstance(func.value, ast.Name)
            and (func.value.id, func.attr)
            in {("asyncpg", "connect"), ("asyncpg", "create_pool"), ("pg", "connect_dedicated")}
        ):
            found.append((node.lineno, f"{func.value.id}.{func.attr}"))
    return [call for _, call in sorted(found)]


def test_every_postgres_connection_a_serving_process_opens_is_counted() -> None:
    """Outside the CLI and the router's own database, a Postgres connection opens in
    `server/core/pg.py` alone, each site with its class: the pool and its connect hook, the
    dedicated sessions (`pg.dedicated`, `pg.lock_session`) and the retirement proof. A new
    site needs a class here and a term in the chart's budget (`loom.pgBudget`)."""
    sites: dict[str, list[str]] = {}
    for path in sorted((ROOT / "server").rglob("*.py")):
        rel = path.relative_to(ROOT).as_posix()
        if rel.startswith(("server/cli/", "server/router/")):
            continue
        if calls := _calls(path):
            sites[rel] = calls
    assert sites == {
        "server/core/pg.py": [
            "asyncpg.connect",  # the pool's connect hook
            "asyncpg.create_pool",  # the pool
            "asyncpg.connect",  # connect_dedicated: short and long sessions
            "asyncpg.connect",  # retirement_settled: the proof slot
            "connect_dedicated",  # _session, behind pg.dedicated
            "connect_dedicated",  # lock_session: a source write's lock, on a short place
        ]
    }


@pytest.fixture
def busy_long(monkeypatch: pytest.MonkeyPatch, sessions) -> list[str]:
    """The Postgres authority, with this process's one long place held by another saga;
    the calls that would record or run an erasure."""
    from server.erasure.app import handlers

    monkeypatch.setattr(pg, "enabled", lambda: True)
    recorded: list[str] = []

    async def begin(input: Any) -> Any:
        recorded.append("begin")
        return input, {"attempts": 1}, "e1", None

    async def run(**_: Any) -> Any:
        recorded.append("run")
        return SimpleNamespace(model_dump=dict)

    for module in (handlers, saga):
        monkeypatch.setattr(module, "begin_erasure", begin)
        monkeypatch.setattr(module, "run_saga", run)
    return recorded


@pytest.mark.asyncio
async def test_an_erasure_a_busy_process_cannot_run_is_refused_before_anything_is_recorded(
    busy_long,
) -> None:
    from server.erasure.app import handlers

    assert await pg._class_places("long").enter(0)

    async def collection_delete() -> None:
        await handlers.erase_namespace("org", "ns", requester="admin")

    with pytest.raises(pg.PgSessionBusyError) as refused:
        await asyncio.create_task(collection_delete(), context=_answering())
    assert refused.value.code == "OVERLOADED" and busy_long == []


@on_clock
@pytest.mark.parametrize("frees", [True, False])
async def test_a_detached_erasure_is_recorded_and_waits_as_background_work(
    busy_long, frees: bool, pg_clock
) -> None:
    # code.repo.remove registers its erasure after retiring the repository: never refused.
    long = pg._class_places("long")
    assert await long.enter(0)

    async def remove_repo() -> str:
        return await saga.run_erasure_detached(SimpleNamespace())  # type: ignore[arg-type]

    assert await asyncio.create_task(remove_repo(), context=_answering()) == "e1"
    await asyncio.sleep(0.1)  # past the request's wait
    assert busy_long == ["begin"]
    if frees:
        long.give()
    (outcome,) = await asyncio.gather(*saga._DETACHED)
    if frees:
        assert busy_long == ["begin", "run"] and long.in_use == 0
    else:
        # No run once the statement timeout passed: the recorded row is recovery's.
        assert outcome is False and busy_long == ["begin"]
        assert pg.pool_reading()["overloaded_total"]["long"] == 1


@pytest.mark.asyncio
async def test_recovery_leaves_its_sagas_for_the_next_pass_while_the_long_session_is_busy(
    monkeypatch, busy_long
) -> None:
    from server.erasure.store import ledger
    from server.erasure.workers import recovery

    rows: list[Any] = [
        {"id": "e1", "org": "o", "attempts": 2},
        {"id": "e2", "org": "o", "attempts": 1},
    ]
    resumed: list[Any] = []

    async def stuck(**_: Any) -> list[Any]:
        return rows

    async def none(**_: Any) -> list[Any]:
        return []

    async def resume(**kwargs: Any) -> None:
        resumed.append(kwargs["row"])

    async def keep(*_: Any) -> None:
        pass

    monkeypatch.setattr(ledger, "list_stuck_in_progress", stuck)
    monkeypatch.setattr(ledger, "list_unabandoned_exhausted", none)
    monkeypatch.setattr(recovery, "_keep_pg_ledger", keep)
    monkeypatch.setattr(recovery, "_resume_one", resume)
    long = pg._class_places("long")
    assert await long.enter(0)
    result = await recovery.run_pass()
    # One wait for the place, not one per row: the second row would find it busy too.
    assert resumed == [] and result.resumed == 0 and rows[0]["attempts"] == 2
    assert pg.pool_reading()["overloaded_total"]["long"] == 1
    long.give()
    await recovery.run_pass()
    assert resumed == rows


@pytest.mark.asyncio
async def test_idle_lock_sessions_hold_short_places(monkeypatch, idle_locks) -> None:
    from server.observability import metrics_gauges

    monkeypatch.setattr(settings, "pg_dedicated_max_sessions", 2)
    Opens(monkeypatch)
    await idle_lock_sessions(2)
    assert short() == {"in_use": 2, "max": 2, "idle_locks": 2}
    gauges: dict[str, Any] = {}

    class _Meter:
        def create_observable_gauge(self, *, name: str, callbacks: list[Any], **_: Any) -> None:
            gauges[name] = callbacks

    metrics_gauges._register_pg_pool_gauges(_Meter())
    (idle,) = gauges["loom.pg.dedicated.idle_locks"]
    by_class = {point.attributes["class"]: point.value for point in idle(None)}
    assert by_class == {"short": 2, "long": 0, "proof": 0}


@pytest.mark.asyncio
@pytest.mark.parametrize("waiter", ["capacity read", "lock"])
async def test_a_release_gives_its_place_to_a_waiting_task(
    monkeypatch, idle_locks, waiter: str
) -> None:
    monkeypatch.setattr(settings, "pg_dedicated_max_sessions", 2)
    opens = Opens(monkeypatch)
    leave = [asyncio.Event(), asyncio.Event()]
    entered = asyncio.Semaphore(0)

    async def hold(i: int) -> None:
        async with pg.lock_session():
            entered.release()
            await leave[i].wait()

    holders = [asyncio.create_task(hold(i)) for i in range(2)]
    async with asyncio.timeout(5):
        for _ in holders:
            await entered.acquire()

    async def wait_for_a_place() -> None:
        async with pg.dedicated() if waiter == "capacity read" else pg.lock_session():
            pass

    waiting = asyncio.create_task(wait_for_a_place(), context=contextvars.Context())
    await until(lambda: pg._class_places("short").waiters)
    leave[0].set()
    await holders[0]
    await waiting  # the waiter got the place: no PgSessionBusyError
    # Closed for the waiter, never kept idle while a task waits for its place.
    assert opens.opened[0].closed and not opens.opened[0].terminated
    assert len(opens.opened) == 3
    leave[1].set()
    await holders[1]


@on_clock
@pytest.mark.parametrize("others", ["idle", "live"])
async def test_a_short_session_evicts_an_idle_lock_session_without_waiting(
    monkeypatch, idle_locks, others: str, pg_clock
) -> None:
    monkeypatch.setattr(settings, "pg_dedicated_max_sessions", 2)
    monkeypatch.setattr(settings, "pg_acquire_wait_ms", 250)
    # A graceful close would take 5 s: an idle session is terminated instead.
    opens = Opens(monkeypatch, LockConn(close_s=5.0), LockConn(close_s=5.0))
    leave = asyncio.Event()
    holders: list[asyncio.Task[None]] = []
    if others == "idle":
        await idle_lock_sessions(2)
    else:
        entered = asyncio.Semaphore(0)

        async def hold() -> None:
            async with pg.lock_session():
                entered.release()
                await leave.wait()

        holders = [asyncio.create_task(hold()) for _ in range(2)]
        async with asyncio.timeout(5):
            for _ in holders:
                await entered.acquire()
    started = pg_clock()

    async def capacity_read() -> float:
        async with pg.dedicated():
            assert short()["in_use"] == 2
            return pg_clock() - started

    if others == "live":
        # Every place is in use by a live session: OVERLOADED, as before.
        with pytest.raises(pg.PgSessionBusyError):
            await asyncio.create_task(capacity_read(), context=_answering())
        assert pg_clock() - started == pytest.approx(0.25)
        leave.set()
        await asyncio.gather(*holders)
        return
    assert await asyncio.create_task(capacity_read(), context=_answering()) < 0.25
    oldest, newer = opens.opened[:2]
    assert oldest.terminated and not oldest.closed
    assert [entry.conn for entry in idle_stack()] == [newer]


class _LosingPool(FakePool):
    async def acquire(self, *, timeout: float) -> LockConn:  # noqa: ASYNC109 — asyncpg's API
        await super().acquire(timeout=timeout)
        return LockConn()

    async def expire_connections(self) -> None:
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [asyncpg.exceptions.ReadOnlySQLTransactionError, asyncpg.ConnectionDoesNotExistError]
)
async def test_a_lost_pooled_connection_drops_idle_lock_sessions(
    monkeypatch, idle_locks, error: type[Exception]
) -> None:
    monkeypatch.setattr(settings, "pg_dedicated_max_sessions", 2)
    opens = Opens(monkeypatch)
    await idle_lock_sessions(2)
    pools = weakref.WeakKeyDictionary({asyncio.get_running_loop(): _LosingPool()})
    monkeypatch.setattr(pg, "_pools", pools)
    with pytest.raises(error):
        async with pg.connection():
            raise error("a failover")
    # No idle session from before the failover is reused.
    assert not idle_stack() and all(conn.terminated for conn in opens.opened)
    assert pg._class_places("short").in_use == 0
