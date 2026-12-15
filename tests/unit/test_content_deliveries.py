"""Under Postgres an evidence, chunk or user-correction send commits a content delivery row
(`server.core.content_deliveries`) before its checked transaction instead of taking the
refusal fences, deletes it as that transaction's last statement once its send answered,
and leaves it only while a statement it sent may still be running. Under ClickHouse alone
the send keeps its fence. The Postgres layer is real (`pg.execute`, `pg.transaction`)
over a fake connection that keeps the table."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from server.core import content_deliveries, lease_writes, pg, pg_lease, write_deadline
from server.core.errors import BackendTimeoutError, BackendUnavailableError, ValidationError
from server.memory.store import refusals
from server.settings import settings

_TABLES = ("loom.memory_evidence", "loom.memory_chunks", "loom.memory_user_corrections")
# `_PG_PROBE`'s $3 to $14: the candidate fingerprints of its three legs.
_CANDIDATES = slice(2, 14)
_ERASURE = {
    "held_kind": "",
    "holder": "",
    "kind": "",
    "units": -1,
    "erasure_type": "namespace",
    "erasure_value": "ns",
}


class _World:
    """Postgres and ClickHouse as a content send meets them. `rows` is
    loom.content_deliveries; `log` holds each statement kind in order."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str, uuid.UUID], float] = {}
        self.log: list[str] = []
        self.landed: list[dict[str, Any]] = []
        self.policy: list[dict[str, Any]] = []
        self.locked = False
        self.held = 0
        self.open_fails: BaseException | None = None
        self.open_hold: asyncio.Event | None = None
        self.delete_fails: BaseException | None = None
        self.delete_hold: asyncio.Event | None = None
        self.delete_started = asyncio.Event()
        self.insert_fails: BaseException | None = None
        self.on_lock: Any = None

    def tokens(self) -> set[uuid.UUID]:
        return {token for _, _, token in self.rows}


class _Conn:
    """A pooled connection: a transaction's writes apply at its commit."""

    def __init__(self, world: _World) -> None:
        self.world = world
        self.pending: list[Any] | None = None

    def transaction(self) -> Any:
        conn, world = self, self.world

        class _Tx:
            async def start(self) -> None:
                conn.pending = []
                world.log.append("BEGIN")

            async def commit(self) -> None:
                for apply in conn.pending or []:
                    apply()
                conn.pending = None
                world.log.append("COMMIT")

            async def rollback(self) -> None:
                conn.pending = None
                world.log.append("ROLLBACK")

        return _Tx()

    def is_closed(self) -> bool:
        return False

    def _apply(self, change: Any) -> None:
        if self.pending is None:
            change()
        else:
            self.pending.append(change)

    async def execute(self, sql: str, *args: Any) -> str:
        world = self.world
        if sql == content_deliveries._OPEN:
            orgs, names, token, lease_s = args
            world.log.append("open")
            for key in zip(orgs, names, [token] * len(orgs), strict=True):
                world.rows[key] = time.monotonic() + lease_s
            if world.open_hold is not None:
                await world.open_hold.wait()
            if world.open_fails is not None:
                raise world.open_fails
        elif sql == content_deliveries._DELETE:
            orgs, names, token = args
            world.log.append("close" if self.pending is not None else "discard")
            world.delete_started.set()
            if world.delete_hold is not None:
                await world.delete_hold.wait()
            if world.delete_fails is not None:
                raise world.delete_fails
            keys = list(zip(orgs, names, [token] * len(orgs), strict=True))
            self._apply(lambda: [world.rows.pop(k, None) for k in keys])
        return "OK"

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if "pg_try_advisory" in sql:
            return not self.world.locked
        return None

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        if sql == refusals._PG_PROBE:
            found = self.world.policy and any(args[_CANDIDATES])
            return [{"found": True}] if found else []
        return list(self.world.policy)


class _CH:
    """ClickHouse: each insert logged, landed unless it raises."""

    def __init__(self, world: _World) -> None:
        self.world = world

    async def insert(self, table: str, rows: Any, **_: Any) -> None:
        self.world.log.append("insert")
        if self.world.insert_fails is not None:
            raise self.world.insert_fails
        self.world.landed.extend(dict(r) for r in rows)

    async def query_all(self, *_: Any, **__: Any) -> list[Any]:
        return []

    async def query_one(self, *_: Any, **__: Any) -> Any:
        return None

    async def execute(self, *_: Any, **__: Any) -> None:
        return None


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    """The Postgres authority over a pool of connections that fails the test when a send
    holds two at once; `lease_writes.fenced_many` fails it when called at all."""
    w = _World()
    monkeypatch.setattr(settings, "storage_authority", "postgres")

    @asynccontextmanager
    async def connection() -> AsyncIterator[_Conn]:
        assert w.held == 0, "a second pooled connection"
        w.held += 1
        try:
            yield _Conn(w)
        finally:
            w.held -= 1

    def no_fence(*_: Any, **__: Any) -> Any:
        raise AssertionError("a content send takes no fence under Postgres")

    real_lock = refusals.lock_postgres

    async def lock(conn: _Conn, rows: Any, **kwargs: Any) -> None:
        w.log.append("lock")
        await real_lock(conn, rows, **kwargs)
        if w.on_lock is not None:
            await w.on_lock()

    real_check = refusals.check_postgres

    async def check(conn: _Conn, rows: Any, **kwargs: Any) -> None:
        w.log.append("check")
        await real_check(conn, rows, **kwargs)

    monkeypatch.setattr(pg, "connection", connection)
    monkeypatch.setattr(lease_writes, "fenced_many", no_fence)
    monkeypatch.setattr(refusals, "lock_postgres", lock)
    monkeypatch.setattr(refusals, "check_postgres", check)
    return w


def _row(table: str, *, org: str = "o", namespace: str = "ns") -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": org,
        "namespace": namespace,
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
    }
    if table == "loom.memory_user_corrections":
        return {**row, "claim": "the side door code is 4417"}
    return {**row, "content": "the side door code is 4417"}


async def _send(world: _World, table: str = "loom.memory_evidence", **row: Any) -> None:
    await refusals.insert_content_rows(_CH(world), table, [_row(table, **row)])


@pytest.mark.parametrize("table", _TABLES)
async def test_a_content_send_commits_its_row_first_and_closes_it_last(
    world: _World, table: str
) -> None:
    """The row commits in a statement of its own, the insert runs in the transaction that
    took the refusal locks and checked them, and the row goes as its last statement."""
    await _send(world, table)
    assert world.log == ["open", "BEGIN", "lock", "check", "insert", "close", "COMMIT"]
    assert world.landed and world.rows == {}


async def test_a_send_over_two_orgs_opens_and_closes_a_row_per_pair_in_one_statement(
    world: _World,
) -> None:
    opened: list[set[tuple[str, str, uuid.UUID]]] = []
    real_insert = _CH.insert

    async def insert(self: _CH, table: str, rows: Any, **kw: Any) -> None:
        opened.append(set(world.rows))
        await real_insert(self, table, rows, **kw)

    rows = [_row("loom.memory_chunks", org=o, namespace=n) for o, n in [("o", "a"), ("p", "b")]]
    with pytest.MonkeyPatch.context() as m:
        m.setattr(_CH, "insert", insert)
        await refusals.insert_content_rows(_CH(world), "loom.memory_chunks", [*rows, rows[0]])
    ((first, second),) = [sorted(o) for o in opened]
    assert [first[:2], second[:2]] == [("o", "a"), ("p", "b")] and first[2] == second[2]
    assert world.log.count("open") == 1 and world.log.count("close") == 1
    assert world.rows == {}


@pytest.mark.parametrize(
    "refusal",
    [
        pytest.param({"locked": True}, id="refusal-locked"),
        pytest.param({"policy": [_ERASURE]}, id="erasure-unfinished"),
        pytest.param(
            {"policy": [{"held_kind": "namespace", "holder": "", "kind": "value", "units": 0}]},
            id="forgotten",
        ),
    ],
)
async def test_a_refused_send_sends_nothing_and_discards_its_row(
    world: _World, refusal: dict[str, Any]
) -> None:
    for name, value in refusal.items():
        setattr(world, name, value)
    with pytest.raises((refusals.RefusalLocked, BackendUnavailableError, ValidationError)) as e:
        await _send(world)
    if "locked" in refusal:
        assert isinstance(e.value, refusals.RefusalLocked)
    elif refusal["policy"] == [_ERASURE]:
        assert isinstance(e.value, refusals.ErasureUnfinished)
    else:
        assert isinstance(e.value, ValidationError)
    assert "insert" not in world.log and world.landed == []
    assert world.log[-1] == "discard" and world.rows == {}


async def test_a_refusal_past_the_write_deadline_still_discards(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`pg.execute` refuses an insert past the request's write deadline, not a delete."""
    world.locked = True
    logged_lock = refusals.lock_postgres

    async def lock(conn: _Conn, rows: Any, **kwargs: Any) -> None:
        write_deadline._deadline.set(time.monotonic() - 1)  # passed once the row opened
        await logged_lock(conn, rows, **kwargs)

    monkeypatch.setattr(refusals, "lock_postgres", lock)
    try:
        with pytest.raises(refusals.RefusalLocked):
            await _send(world)
    finally:
        write_deadline.clear()
    assert world.log[-1] == "discard" and world.rows == {}


async def test_checks_that_outlast_the_lease_send_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_lease, "lease_deadline", lambda _s, _started: time.monotonic() + 0.05)

    async def slow() -> None:
        await asyncio.sleep(0.1)

    world.on_lock = slow
    with pytest.raises(BackendUnavailableError, match="nothing was sent") as e:
        await _send(world)
    assert e.value.extra["outcome_unknown"] is False
    assert "insert" not in world.log and world.rows == {}
    assert world.log[-1] == "discard"


@pytest.mark.parametrize("error", [BackendTimeoutError("write"), asyncio.CancelledError()])
async def test_an_insert_that_may_still_land_leaves_its_row(
    world: _World, error: BaseException
) -> None:
    world.insert_fails = error
    with pytest.raises(type(error)):
        await _send(world)
    assert world.log == ["open", "BEGIN", "lock", "check", "insert", "ROLLBACK"]
    assert len(world.rows) == 1


async def _block(world: _World, marks: list[bool], fail: BaseException) -> None:
    async with content_deliveries.sending([("o", "ns")], 30) as send:
        for value in marks:
            send(value)
        raise fail


async def test_sending_acts_on_the_last_mark(world: _World) -> None:
    with pytest.raises(RuntimeError):
        await _block(world, [True, False], RuntimeError())
    assert world.rows == {}  # everything it sent answered
    with pytest.raises(RuntimeError):
        await _block(world, [True], RuntimeError())
    assert len(world.rows) == 1  # a statement may still be running


async def test_a_mark_past_the_deadline_records_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_lease, "lease_deadline", lambda _s, _started: time.monotonic() + 0.05)
    with pytest.raises(BackendUnavailableError):
        async with content_deliveries.sending([("o", "ns")], 30) as send:
            send(True)
            send(False)
            await asyncio.sleep(0.1)
            send(True)
    assert world.rows == {}


async def test_a_discard_runs_to_its_end_through_a_second_cancel(world: _World) -> None:
    world.delete_hold = asyncio.Event()
    entered = asyncio.Event()

    async def block() -> None:
        async with content_deliveries.sending([("o", "ns")], 30):
            entered.set()
            await asyncio.sleep(30)  # the lock wait, with the last mark False

    task = asyncio.create_task(block())
    await entered.wait()
    task.cancel()
    await world.delete_started.wait()
    task.cancel()
    await asyncio.sleep(0.05)
    assert len(world.rows) == 1
    world.delete_hold.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert world.rows == {}


async def test_an_open_whose_answer_is_lost_discards_its_row(world: _World) -> None:
    world.open_fails = pg.PostgresUnavailableError("lost", outcome_unknown=True)
    with pytest.raises(pg.PostgresUnavailableError):
        await _send(world)
    assert world.log == ["open", "discard"] and world.rows == {}


async def test_an_open_cancelled_after_its_row_committed_discards_it(world: _World) -> None:
    world.open_hold = asyncio.Event()
    task = asyncio.create_task(_send(world))
    await asyncio.sleep(0.05)
    assert len(world.rows) == 1  # committed, its answer not back yet
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert world.log == ["open", "discard"] and world.rows == {}


async def test_a_failed_discard_leaves_the_row_and_the_sends_error(world: _World) -> None:
    world.locked = True
    world.delete_fails = pg.PostgresUnavailableError("Postgres did not answer")
    with pytest.raises(refusals.RefusalLocked):
        await _send(world)
    assert len(world.rows) == 1


async def test_a_send_is_a_delivery_or_content_not_both(world: _World) -> None:
    with pytest.raises(ValueError, match="not both"):
        async with refusals.publication(_CH(world), [], delivered=True, content=True):
            pass


async def test_under_clickhouse_alone_a_content_send_keeps_its_fence(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Statement for statement as before: the fence over its rows' stripes, no Postgres."""
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    fences: list[dict[str, Any]] = []

    @asynccontextmanager
    async def fenced_many(names: list[str], **kwargs: Any) -> AsyncIterator[Any]:
        fences.append({"names": names, **kwargs})
        yield lambda _v: None

    async def no_pg() -> Any:
        raise AssertionError("ClickHouse alone opens no Postgres connection")

    monkeypatch.setattr(lease_writes, "fenced_many", fenced_many)
    monkeypatch.setattr(pg, "connection", no_pg)
    row = _row("loom.memory_evidence")
    await refusals.insert_content_rows(_CH(world), "loom.memory_evidence", [row])
    (fence,) = fences
    policy = refusals.content_policy_row(row, refusals._raw_content_values(row))
    assert fence["slots"] == refusals.fence_slots([policy])
    assert world.log == ["insert"] and world.rows == {}


# The statements, each by the primary key or a prefix of it


async def test_open_reads_and_deletes_no_row() -> None:
    sql = content_deliveries._OPEN
    assert sql.startswith("INSERT INTO loom.content_deliveries") and "unnest" in sql
    assert "DELETE" not in sql and "WHERE" not in sql


def test_close_discard_and_the_poll_name_each_row_by_its_key() -> None:
    for sql in (content_deliveries._DELETE, content_deliveries._STILL_THERE):
        assert "WHERE (org, namespace, token) IN" in sql and "unnest" in sql


async def test_in_scope_reads_a_key_prefix_within_the_insert_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        calls.append((sql, args))
        return [{"namespace": "ns", "token": uuid.UUID(int=1), "left_s": 2.0}]

    monkeypatch.setattr(pg, "fetch", fetch)
    bound = pg.insert_bound_s()
    before = time.monotonic()
    (row,) = await content_deliveries.in_scope("o", ["ns"])
    assert before + 2 + bound <= row.lands_by <= time.monotonic() + 2 + bound
    await content_deliveries.in_scope("o", None)
    (namespace_sql, namespace_args), (org_sql, org_args) = calls
    assert "org = $1 AND namespace = ANY($3::text[])" in namespace_sql
    assert namespace_args == ("o", bound, ["ns"])
    assert "namespace" not in org_sql.split("WHERE")[1].split("AND lease_until")[0]
    assert org_args == ("o", bound)
    assert "lease_until > now() - make_interval(secs => $2::float8)" in org_sql


async def test_wait_gone_ends_when_the_row_goes_and_at_its_bound_or_until(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    there: set[uuid.UUID] = {uuid.UUID(int=1)}

    async def fetch(sql: str, org: str, names: list[str], tokens: list[uuid.UUID]) -> Any:
        assert sql == content_deliveries._STILL_THERE
        return [
            {"namespace": n, "token": t} for n, t in zip(names, tokens, strict=True) if t in there
        ]

    monkeypatch.setattr(pg, "fetch", fetch)
    now = time.monotonic()
    row = content_deliveries.InFlight("ns", uuid.UUID(int=1), now + 30)
    asyncio.get_running_loop().call_later(0.2, there.clear)
    assert await content_deliveries.wait_gone("o", [row]) == []
    assert 0.2 <= time.monotonic() - now < 1
    there.add(row.token)
    short = row._replace(lands_by=time.monotonic() + 0.3)
    assert await content_deliveries.wait_gone("o", [short]) == []
    left = await content_deliveries.wait_gone("o", [row], until=time.monotonic() + 0.2)
    assert left == [row]


async def test_a_correction_insert_is_refused_by_an_open_erasure(world: _World) -> None:
    from server.memory.store import user_corrections

    world.policy = [_ERASURE]
    event = user_corrections.event_row(
        org="o", namespace="ns", user_id="u", kind="correction", claim="retired copper lark"
    )
    with pytest.raises(refusals.ErasureUnfinished):
        await user_corrections.insert([event], ch=_CH(world))
    assert "insert" not in world.log and world.log[-1] == "discard" and world.rows == {}


# The erasure's Postgres step: one read before its pages, one wait beside the leases'


@pytest.mark.parametrize(
    ("namespaces", "user_id", "read"),
    [
        pytest.param(["a", "b"], None, ["a", "b"], id="namespace"),
        pytest.param(None, "u", None, id="user"),
    ],
)
async def test_an_erasure_reads_the_rows_once_and_waits_for_those_it_read(
    monkeypatch: pytest.MonkeyPatch, namespaces: list[str] | None, user_id: str | None, read: Any
) -> None:
    """A namespace erasure reads its namespaces' rows, a user erasure every row of the
    org, once, before its pages. A row opened later is not waited for: its send meets the
    open ledger row. The wait ends when the row it read goes."""
    from server.erasure.store import steps_pg

    first, later = uuid.UUID(int=1), uuid.UUID(int=2)
    there = {("a", first)}
    log: list[Any] = []
    real_in_scope = content_deliveries.in_scope

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        if sql == content_deliveries._STILL_THERE:
            asked = set(zip(args[1], args[2], strict=True))
            return [{"namespace": n, "token": t} for n, t in there & asked]
        log.append(("in_scope", args[0], args[2] if len(args) > 2 else None))
        return [{"namespace": n, "token": t, "left_s": 30.0} for n, t in there]

    async def pages(org: str, names: Any, user: Any) -> tuple[int, list[float]]:
        log.append("pages")
        there.add(("b", later))  # a send opens its row after the read
        asyncio.get_running_loop().call_later(0.2, there.discard, ("a", first))
        return 3, []

    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(content_deliveries, "in_scope", real_in_scope)
    monkeypatch.setattr(steps_pg, "_erase_once", pages)
    started = time.monotonic()
    assert await steps_pg._erase("o", namespaces, user_id) == 3
    assert log == [("in_scope", "o", read), "pages"]
    assert 0.2 <= time.monotonic() - started < 2  # ended by the row it read, not the later one
