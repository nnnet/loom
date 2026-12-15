"""Under the Postgres authority session-content admission reads and sets the mirror latch in
Postgres, on the process's own proof connection, and sends no ClickHouse statement for it
(server/knowledge/store/mirror_latch.py, server/knowledge/store/pg_mirror_latch.py)."""

from __future__ import annotations

import asyncio
import weakref
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest

from server.auth.session_protection import request_declaration
from server.core import pg
from server.core.errors import BackendUnavailableError, SessionProtectionRequiredError, classified
from server.knowledge.app import session_admission
from server.knowledge.store import mirror_latch, pg_mirror_latch
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from server.transport import gates
from tests.unit.clock_fake import ManualClock, idle_time
from tests.unit.pg_latch_fake import Conn, Table, installed
from tests.unit.pg_lock_fake import until

UNREADABLE = {
    "code": "BACKEND_UNAVAILABLE",
    "message": "Session protection state could not be confirmed; retry shortly",
    "operation": "session_protection",
    "outcome_unknown": False,
    "retry_after_s": 5,
    "category": "dependency",
    "retryable": True,
}
UNDECLARED: dict[str, Any] = {"headers": []}
DECLARED: dict[str, Any] = {"headers": [(b"x-loom-session-protection", b"v1")]}


@pytest.fixture(autouse=True)
def postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "knowledge_mirrored_sources_enabled", False)
    monkeypatch.setattr(pg, "_latch_proof_places_by_loop", weakref.WeakKeyDictionary())
    monkeypatch.setattr(pg, "_pool_places_by_loop", weakref.WeakKeyDictionary())


@pytest.fixture
def kept_clock(monkeypatch: pytest.MonkeyPatch) -> ManualClock:
    clock = ManualClock(t=1000)
    monkeypatch.setattr(mirror_latch, "monotonic", clock.monotonic)
    return clock


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> Table:
    """The real Postgres statements over `Table`, through pg's own pool code."""
    return installed(monkeypatch)


@asynccontextmanager
async def requests_holding(table: Table, n: int) -> AsyncIterator[None]:
    """`n` requests holding a pooled connection each for the block."""
    leave = asyncio.Event()
    entered = [asyncio.Event() for _ in range(n)]

    async def hold(event: asyncio.Event) -> None:
        async with pg._acquire(table.pool):
            event.set()
            await leave.wait()

    holders = [asyncio.create_task(hold(event)) for event in entered]
    for event in entered:
        await event.wait()
    try:
        yield
    finally:
        leave.set()
        await asyncio.gather(*holders)


async def test_an_absent_latch_is_one_postgres_read_and_no_clickhouse_statement(
    mirror_latch_world,
) -> None:
    """Fails on a build that proves the latch in Keeper under the Postgres authority."""
    world = mirror_latch_world
    assert not await mirror_latch.enabled()
    assert world.calls == [] and world.sessions == 0
    assert world.pg_calls == ["read"]


async def test_ensure_sets_the_row_in_one_durable_transaction(table: Table) -> None:
    """Fails when `ensure` answers before a transaction that wrote the logical message
    committed, on the writing branch and on the branch that finds the row set."""
    await mirror_latch.ensure()
    assert table.row == {"set_at": "now", "copied": None}
    durable = ["BEGIN", pg_mirror_latch._SET, pg.DURABLE_MESSAGE, "COMMIT"]
    assert table.sent == durable
    assert await mirror_latch.enabled()
    table.sent.clear()
    await mirror_latch.ensure()
    assert table.sent == durable
    assert table.pool.out == 0


async def test_concurrent_requests_share_one_read_and_then_the_kept_answer(
    mirror_latch_world, kept_clock: ManualClock
) -> None:
    world = mirror_latch_world
    with request_declaration(UNDECLARED):
        op = OPERATIONS_BY_NAME["memory.set_from_messages"]
        answers = await asyncio.gather(*(gates.session_content(op, None) for _ in range(20)))
        assert answers == [None] * 20
        assert world.pg_calls == ["read"]
        kept_clock.advance(mirror_latch.KEPT_SECONDS - 0.1)
        await gates.session_content(op, None)
        assert world.pg_calls == ["read"]
        kept_clock.advance(0.1)
        await gates.session_content(op, None)
        assert world.pg_calls == ["read", "read"]
    assert world.calls == []


async def test_a_full_request_pool_never_refuses_the_proof(
    monkeypatch: pytest.MonkeyPatch, table: Table
) -> None:
    """Fails when the proof takes a request place: with every one held, an undeclared
    request is admitted, the proof's connection is beside them and goes back."""
    monkeypatch.setattr(settings, "pg_pool_max_size", 2)
    monkeypatch.setattr(settings, "pg_acquire_wait_ms", 50)
    async with requests_holding(table, 2):
        assert pg._pool_places().in_use == 2
        with request_declaration(UNDECLARED):
            await gates.session_content(OPERATIONS_BY_NAME["code.search"], None)
        assert table.sent == [pg_mirror_latch._READ]
        assert pg._pool_places().in_use == 2 and table.pool.out == 2


@pytest.mark.parametrize(
    "error",
    [
        pg.PostgresUnavailableError("Postgres did not answer"),
        ConnectionResetError("private-backend detail"),
        asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout"),
        TimeoutError("private-backend detail"),
    ],
    ids=["unavailable", "connection", "statement_timeout", "timeout"],
)
async def test_postgres_that_cannot_answer_is_a_retryable_503(
    table: Table, error: BaseException
) -> None:
    table.read_fails = error
    with request_declaration(UNDECLARED):
        with pytest.raises(BackendUnavailableError) as caught:
            await gates.session_content(OPERATIONS_BY_NAME["code.search"], None)
    assert classified(caught.value.to_detail(), 503) == UNREADABLE
    assert caught.value.headers() == {"Retry-After": "5"}
    assert "private" not in caught.value.message
    # The proof that was not read, and the one more the request was due; a lost
    # connection is closed.
    reads = [sql for sql in table.sent if sql != "TERMINATE"]
    assert reads == [pg_mirror_latch._READ] * 2


@pytest.mark.parametrize(
    "error",
    [
        asyncpg.exceptions.UndefinedTableError('relation "loom.knowledge_mirror_latch"'),
        asyncpg.exceptions.InsufficientPrivilegeError("permission denied"),
    ],
    ids=["missing_table", "privilege"],
)
async def test_a_statement_postgres_refuses_is_the_constant_409(
    table: Table, error: BaseException
) -> None:
    table.read_fails = error
    with request_declaration(UNDECLARED):
        with pytest.raises(SessionProtectionRequiredError):
            await gates.session_content(OPERATIONS_BY_NAME["code.search"], None)


async def test_a_row_of_the_wrong_shape_refuses(monkeypatch: pytest.MonkeyPatch, table: Table):
    async def null_flag(self: Conn, sql: str, *args: Any) -> Any:
        return {"latched": None}

    monkeypatch.setattr(Conn, "fetchrow", null_flag)
    with pytest.raises(mirror_latch.LatchUnavailable) as caught:
        await mirror_latch.enabled()
    assert type(caught.value) is mirror_latch.LatchUnavailable


async def test_a_request_after_the_proof_left_the_gate_waits_for_the_next(
    monkeypatch: pytest.MonkeyPatch, mirror_latch_world
) -> None:
    """Fails when a request takes the answer of a proof whose read began before it
    arrived: the latch set meanwhile is read by its own proof."""
    world = mirror_latch_world
    held, release = asyncio.Event(), asyncio.Event()
    statement = world.pg_statement

    async def first_read_waits(name: str) -> None:
        await statement(name)
        if world.pg_calls == ["read"]:
            held.set()
            await release.wait()

    monkeypatch.setattr(world, "pg_statement", first_read_waits)
    early = asyncio.create_task(mirror_latch.enabled())
    await held.wait()
    world.enabled = True
    late = asyncio.create_task(mirror_latch.enabled())
    await asyncio.sleep(0)
    release.set()
    assert await early is False
    assert await late is True
    assert world.pg_calls == ["read", "read"]


async def test_one_proof_at_a_time_and_later_requests_join_one_group(
    monkeypatch: pytest.MonkeyPatch, mirror_latch_world, table: Table
) -> None:
    """Fails when a second proof takes a pooled connection while the first holds one, which
    no request place counts, or when requests that arrive while a proof runs start a proof
    each."""
    monkeypatch.setattr(settings, "pg_pool_max_size", 2)
    held, release = asyncio.Event(), asyncio.Event()
    fetchrow = Conn.fetchrow

    async def first_read_waits(self: Conn, sql: str, *args: Any) -> Any:
        row = await fetchrow(self, sql, *args)
        if len(table.sent) == 1:
            held.set()
            await release.wait()
        return row

    monkeypatch.setattr(Conn, "fetchrow", first_read_waits)
    arrived: list[int] = []
    place = pg.latch_proof_place

    @asynccontextmanager
    async def counted() -> AsyncIterator[None]:
        arrived.append(1)
        async with place():
            yield

    monkeypatch.setattr(pg, "latch_proof_place", counted)
    async with requests_holding(table, 2):
        first = asyncio.create_task(mirror_latch.enabled())
        await held.wait()
        later = [asyncio.create_task(mirror_latch.enabled()) for _ in range(10)]
        await until(lambda: len(arrived) == 2)
        # The running proof, and one group whose proof waits for the place.
        assert len(mirror_latch_world.proof_tasks) == 2
        assert table.sent == [pg_mirror_latch._READ] and table.pool.out == 3
        assert pg.pool_reading()["latch_proof_in_use"] == 1
        release.set()
        assert await asyncio.gather(first, *later) == [False] * 11
    assert table.sent == [pg_mirror_latch._READ] * 2
    assert table.pool.peak == 2 + pg.LATCH_PROOF_CONNECTIONS
    assert pg.pool_reading()["latch_proof_in_use"] == 0


@pytest.mark.parametrize("found_set", [False, True], ids=["writes", "finds_set"])
@pytest.mark.parametrize("wait", ["failed", "cancelled"])
async def test_an_ensure_whose_standby_wait_did_not_end_is_a_503(
    monkeypatch: pytest.MonkeyPatch, table: Table, found_set: bool, wait: str
) -> None:
    """Fails when `ensure` answers `set` from a commit whose standby wait failed or ran
    past the proof's deadline, or keeps that answer."""
    monkeypatch.setattr(settings, "knowledge_mirrored_sources_enabled", True)
    if found_set:
        table.row = {"set_at": "now", "copied": None}
    if wait == "failed":
        table.commit_fails = asyncpg.exceptions.ConnectionDoesNotExistError("lost")
    else:
        table.commit_hold = asyncio.Event()  # never set: the deadline ends the wait
    loop = asyncio.get_running_loop()
    with request_declaration(DECLARED):
        if wait == "cancelled":
            with idle_time(loop, ManualClock(t=1000.0)):
                with pytest.raises(BackendUnavailableError) as caught:
                    await gates.session_content(OPERATIONS_BY_NAME["code.search"], None)
        else:
            with pytest.raises(BackendUnavailableError) as caught:
                await gates.session_content(OPERATIONS_BY_NAME["code.search"], None)
    assert classified(caught.value.to_detail(), 503) == UNREADABLE
    assert caught.value.headers() == {"Retry-After": "5"}
    assert pg_mirror_latch._SET in table.sent and pg.DURABLE_MESSAGE in table.sent
    assert "ensure" not in mirror_latch.get_client().kept_answers


async def test_the_heartbeat_and_boot_ensure_set_postgres_alone(
    monkeypatch: pytest.MonkeyPatch, mirror_latch_world
) -> None:
    world = mirror_latch_world
    monkeypatch.setattr(settings, "knowledge_mirrored_sources_enabled", True)
    await session_admission.reassert_local_switch(world)
    assert world.enabled and world.pg_calls == ["set", "commit"] and world.calls == []


def _unread(world: Any, monkeypatch: pytest.MonkeyPatch, error: BaseException) -> None:
    async def failing(name: str) -> None:
        raise error

    monkeypatch.setattr(world, "pg_statement", failing)


def _http_body(monkeypatch: pytest.MonkeyPatch, reached: Mock) -> None:
    from server.transport import http

    monkeypatch.setattr(http, "_extract_auth", AsyncMock(return_value=None))
    monkeypatch.setattr(http, "_parse_body", AsyncMock(return_value={"q": "private-canary"}))
    monkeypatch.setattr(http, "_checked_body", reached)
    monkeypatch.setattr(http, "_emit_event", Mock())


@pytest.mark.parametrize("op_name", ["memory.set", "code.search"])
@pytest.mark.parametrize("switch", [False, True])
async def test_postgres_unavailable_answers_the_gate_503_over_http_and_mcp(
    monkeypatch: pytest.MonkeyPatch, mirror_latch_world, op_name: str, switch: bool
) -> None:
    """Fails when the gate passes POSTGRES_UNAVAILABLE (or an outcome_unknown commit)
    through to a caller whose op never ran, or answers anything but its own 503."""
    from fastapi import HTTPException, Request, Response

    from server.transport import http, mcp_call
    from server.transport.mcp_config import TOOL_EXEC_FAILED
    from server.transport.mcp_refusals import classify_tool_errors

    monkeypatch.setattr(settings, "knowledge_mirrored_sources_enabled", switch)
    error = pg.PostgresUnavailableError("the commit's answer was lost", outcome_unknown=switch)
    _unread(mirror_latch_world, monkeypatch, error)
    op = OPERATIONS_BY_NAME[op_name]
    reached = Mock(side_effect=AssertionError("the body must not be checked"))
    _http_body(monkeypatch, reached)
    with request_declaration(UNDECLARED):
        with pytest.raises(HTTPException) as refused:
            await http._make_endpoint(op)(Request({"type": "http", "headers": []}), Response())
    assert refused.value.status_code == 503
    assert classified(refused.value.detail, 503) == UNREADABLE
    assert refused.value.headers["Retry-After"] == "5"

    monkeypatch.setattr(mcp_call, "_resolve_connection_tool", AsyncMock(return_value=op))
    identity = AsyncMock(side_effect=AssertionError("identity must not be read"))
    monkeypatch.setattr(mcp_call, "_another_cells_org", identity)
    params = {"name": op.mcp_tool_name, "arguments": {"q": "private-canary"}}
    with request_declaration(UNDECLARED):
        answer = classify_tool_errors(await mcp_call._call_tool(7, params))
    assert answer["error"]["code"] == TOOL_EXEC_FAILED
    assert answer["error"]["data"] == {**UNREADABLE, "status": 503, "op": op.name}
    assert "POSTGRES_UNAVAILABLE" not in str(answer) and "private" not in str(answer)
    reached.assert_not_called()


async def test_a_declared_caller_with_the_switch_off_reads_no_postgres(
    monkeypatch: pytest.MonkeyPatch, mirror_latch_world
) -> None:
    _unread(mirror_latch_world, monkeypatch, pg.PostgresUnavailableError("down"))
    with request_declaration(DECLARED):
        await gates.session_content(OPERATIONS_BY_NAME["code.search"], None)
    assert mirror_latch_world.pg_calls == []


async def test_clickhouse_only_keeps_the_keeper_proof_and_opens_no_pool(
    monkeypatch: pytest.MonkeyPatch, mirror_latch_world
) -> None:
    """Fails when a ClickHouse-only process sends a Postgres statement for the latch or
    opens a Postgres pool, a DSN set or not."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(settings, "pg_dsn", "postgresql://unused.invalid/loom")
    monkeypatch.setattr(pg, "_pool_for_loop", AsyncMock(side_effect=AssertionError("no pool")))
    world = mirror_latch_world
    assert not await mirror_latch.enabled()
    await mirror_latch.ensure()
    assert world.pg_calls == []
    assert world.counts["barrier"] == 1 and world.counts["set"] == 1
