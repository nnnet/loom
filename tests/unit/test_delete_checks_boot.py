"""The first boot under the Postgres authority carries the checks loom.delete_version_checks
still owes into jobs (server/memory/app/delete_checks_boot.py, the step
`queue_carried:delete_version_checks`): each page is read under the step's tag past the
last key of the page before, the checks whose key has a head are enqueued due now in a
transaction that locks those heads first, unstorable and headless checks are skipped and
counted, an unfinished erasure's scope is not left out, nothing is written to ClickHouse
and no cursor is recorded; a second boot reads nothing, and under the ClickHouse
authority the boot sends no statement."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import pytest

from server import boot
from server.core import jobs, mode_steps, pg
from server.core.ch import current_query_tag, sequential_reads_active
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import pg_ledger
from server.memory.app import delete_checks_boot
from server.memory.store import delete_checks, pg_delete_checks
from server.settings import settings

pytestmark = pytest.mark.asyncio

SORT_KEY = delete_checks.SORT_KEY
IDENTITY = pg_delete_checks.IDENTITY


def _check(n: int, **over: Any) -> dict[str, Any]:
    check = {
        "org": "o",
        "namespace": "ns",
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": f"k{n}",
        "checked": 10 + n,
        "tombstone": 20 + n,
        "checked_state_sha256": "c" * 64,
    }
    return {**check, **over}


def _ident(check: dict[str, Any]) -> tuple[str, ...]:
    return tuple(check[k] for k in IDENTITY)


class _ClickHouse:
    """The owed rows of loom.delete_version_checks, read a page at a time in sort-key order
    past the key a read binds; each read's tag and consistency are kept. Every write
    fails."""

    def __init__(self, owed: list[dict[str, Any]]) -> None:
        self.owed = sorted(owed, key=lambda c: tuple(c[k] for k in SORT_KEY))
        self.reads: list[dict[str, Any]] = []

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert "FROM loom.delete_version_checks FINAL" in sql and "done = 0" in sql
        # Sequential with read-your-writes off and outside a step's scope too.
        assert "select_sequential_consistency = 1" in sql
        self.reads.append(
            {"params": params, "tag": current_query_tag(), "seq": sequential_reads_active()}
        )
        after = tuple(params[k] for k in SORT_KEY) if "org" in params else None
        rows = [c for c in self.owed if after is None or tuple(c[k] for k in SORT_KEY) > after]
        return rows[: params["limit"]]

    async def insert(self, *_: Any, **__: Any) -> None:
        raise AssertionError("the carry writes nothing to ClickHouse")

    command = insert


class _Postgres:
    """The heads (their keys), each committed transaction's statements in order, and the
    step's record."""

    def __init__(self, heads: list[dict[str, Any]]) -> None:
        self.heads = {_ident(h) for h in heads}
        self.committed: list[list[tuple[str, tuple[Any, ...]]]] = []
        self.passed = False

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[_Conn]:
        conn = _Conn(self)
        yield conn
        self.committed.append(conn.statements)

    @asynccontextmanager
    async def session(self) -> AsyncIterator[_Conn]:
        yield _Conn(self)

    def jobs(self) -> list[tuple[Any, ...]]:
        return [args for t in self.committed for sql, args in t if sql == jobs._INSERT]


class _Conn:
    def __init__(self, db: _Postgres) -> None:
        self.db = db
        self.statements: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, sql: str, *args: Any) -> list[tuple[str, ...]]:
        assert sql == pg_delete_checks._HEADS
        self.statements.append((sql, args))
        return sorted(k for k in set(zip(*args, strict=True)) if k in self.db.heads)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        assert sql == jobs._INSERT
        self.statements.append((sql, args))
        return uuid4()

    # The step's record, on the boot's own session.
    async def execute(self, sql: str, *args: Any) -> None:
        if sql == mode_steps._PASS:
            self.db.passed = True
        else:
            assert sql == mode_steps._LOCK, "the step records no cursor"

    async def fetchrow(self, sql: str, step: str) -> Any:
        assert sql == mode_steps._READ and step == delete_checks_boot.STEP
        return {"cursor": None, "passed_at": "now"} if self.db.passed else None

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        yield


@pytest.fixture
def stores(monkeypatch: pytest.MonkeyPatch) -> Any:
    """The Postgres authority on fakes, two checks a page, read-your-writes off, and an
    unfinished erasure of the checks' user in the ledger."""

    def make(owed: list[dict[str, Any]], heads: list[dict[str, Any]]) -> Any:
        ch, db = _ClickHouse(owed), _Postgres(heads)

        async def open_steps(steps: list[str]) -> list[str]:
            return [] if db.passed else list(steps)

        async def scopes() -> list[Any]:
            return [{"org": "o", "scope_type": "user_id", "scope_value": "u"}]

        monkeypatch.setattr(pg, "enabled", lambda: True)
        monkeypatch.setattr(pg, "transaction", db.transaction)
        monkeypatch.setattr(pg, "migration_session", db.session)
        monkeypatch.setattr(mode_steps, "open_steps", open_steps)
        monkeypatch.setattr(pg_ledger, "uncompleted_scopes", scopes)
        monkeypatch.setattr(delete_checks_boot, "_PAGE", 2)
        monkeypatch.setattr(settings, "ch_read_your_writes", False)
        return ch, db

    return make


async def test_the_boot_carries_each_owed_check_with_a_head_and_a_second_boot_reads_nothing(
    stores: Any, caplog: pytest.LogCaptureFixture
) -> None:
    owed = [_check(n) for n in range(1, 6)]
    # Postgres stores neither; the lone surrogate's row is the last read.
    odd = [_check(6, memory_key="bad\x00key"), _check(7, user_id="\ud800")]
    ch, db = stores(owed + odd, heads=[c for c in owed if c["memory_key"] != "k4"])
    caplog.set_level(logging.INFO)
    await boot.carry_moved_queues(ch)

    assert len(ch.reads) == 4
    assert all(r["tag"] == f"boot.{delete_checks_boot.STEP}" and r["seq"] for r in ch.reads)
    assert "org" not in ch.reads[0]["params"]
    for read, page_end in zip(ch.reads[1:], ch.owed[1::2], strict=False):
        assert tuple(read["params"][k] for k in SORT_KEY) == tuple(page_end[k] for k in SORT_KEY)
    # Each transaction locks its page's heads before it enqueues; the page of the lone
    # surrogate alone opens none.
    assert len(db.committed) == 3
    for statements in db.committed:
        assert statements[0][0] == pg_delete_checks._HEADS
        assert {sql for sql, _ in statements[1:]} <= {jobs._INSERT}
    carried = [c for c in owed if c["memory_key"] != "k4"]
    assert sorted(args[6] for args in db.jobs()) == sorted(
        pg_delete_checks.dedup_key(c) for c in carried
    )
    assert {args[8] for args in db.jobs()} == {0.0}  # due now
    assert db.passed
    # The carry logs its counts, and the step's closing line claims no copy.
    logged = [r.getMessage() for r in caplog.records]
    assert any(m.startswith("carried 4 owed delete_version checks") for m in logged)
    assert f"one-time step {delete_checks_boot.STEP} passed" in logged

    again = _ClickHouse(owed + odd)
    await boot.carry_moved_queues(again)
    assert again.reads == [] and len(db.jobs()) == 4


async def test_a_carry_counts_what_it_skipped(stores: Any) -> None:
    owed = [_check(n) for n in (1, 2, 5)]
    owed += [_check(3, memory_key="bad\x00key"), _check(4, user_id="\ud800")]
    ch, _ = stores(owed, heads=[_check(1)])
    found = await delete_checks_boot.carry(ch)
    assert found == delete_checks_boot.Carried(carried=1, unstorable=2, no_head=2)


async def test_the_registered_step_is_one_page_call_with_no_clear(stores: Any) -> None:
    ch, db = stores([_check(1), _check(2), _check(3)], heads=[_check(1), _check(2), _check(3)])
    step = boot.MODE_STEPS[delete_checks_boot.STEP](ch, Unfinished())
    assert step.clear is None
    assert await step.page(None) == mode_steps.Page(None, None)
    assert len(ch.reads) == 2 and len(db.jobs()) == 3


async def test_a_carry_of_no_check_opens_no_transaction(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse() -> Any:
        raise AssertionError("a transaction for no check")

    monkeypatch.setattr(pg, "transaction", refuse)
    assert await pg_delete_checks.carry([]) == 0


async def test_under_the_clickhouse_authority_the_boot_sends_no_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("a statement under the ClickHouse authority")

    class _Refusing:
        query_all = insert = command = staticmethod(refuse)

    assert delete_checks_boot.STEP in boot.MODE_STEPS
    monkeypatch.setattr(pg, "enabled", lambda: False)
    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction", "migration_session"):
        monkeypatch.setattr(pg, name, refuse)
    await boot.carry_moved_queues(_Refusing())
