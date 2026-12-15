"""Under the Postgres authority a run id's claim is a `loom.run_claims` row
(server/tasks/store/pg_run_claims.py): one statement claims the id or answers its holder,
the release deletes it by key, and ClickHouse gets no claim statement. Two users' first
begins on one id are run under every schedule of their statements, as
test_run_begin_claim_order.py runs them on the KeeperMap. A Postgres failure answers 503
with no fallback to the row check, and text Postgres cannot store answers 422 before any
statement. CH-free and Postgres-free.
"""

from __future__ import annotations

import asyncio
import contextvars
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from server.core import pg
from server.core.errors import ValidationError
from server.tasks.app import run as run_app
from server.tasks.store import pg_run_claims
from server.tasks.store import runs as runs_store
from tests.unit.test_run_begin_claim_order import (
    _SCHEDULES,
    _bind,
    _input,
    _pinned,
    _Schedule,
    _who,
    ledger,  # noqa: F401 — the fixture the cases below take
)


class _RunRowsCH:
    """ClickHouse holding the run rows alone: any statement sent to it fails the case,
    since the `ledger` fixture's fakes read and write the rows, taking turns on `sched`."""

    def __init__(self, sched: _Schedule) -> None:
        self.sched = sched

    async def query_one(self, sql: str, params: Any = None) -> Any:
        raise AssertionError(f"a ClickHouse statement under the Postgres authority: {sql}")

    async def execute(self, sql: str, params: Any = None) -> None:
        raise AssertionError(f"a ClickHouse statement under the Postgres authority: {sql}")


class _Claims:
    """loom.run_claims as Postgres runs the store's statements; each takes a turn."""

    def __init__(self, sched: _Schedule | None = None) -> None:
        self.sched = sched
        self.rows: dict[tuple[str, ...], dict[str, str]] = {}
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def _turn(self) -> None:
        if self.sched is not None:
            await self.sched.turn()

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        await self._turn()
        self.sent.append((sql, args))
        assert sql == pg_run_claims._CLAIM
        key, (user_id, session_id) = args[:3], args[3:]
        if key in self.rows:
            return {"won": False, **self.rows[key]}
        self.rows[key] = {"user_id": user_id, "session_id": session_id}
        return {"won": True, "user_id": user_id, "session_id": session_id}

    async def execute(self, sql: str, *args: Any) -> str:
        await self._turn()
        self.sent.append((sql, args))
        assert sql == pg_run_claims._RELEASE
        return f"DELETE {int(self.rows.pop(args, None) is not None)}"


@pytest.fixture
def claims(monkeypatch: pytest.MonkeyPatch) -> _Claims:
    held = _Claims()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetchrow", lambda sql, *a: held.fetchrow(sql, *a))
    monkeypatch.setattr(pg, "execute", lambda sql, *a: held.execute(sql, *a))
    return held


async def _begin(sched: _Schedule, me: str, user: str) -> str:
    _who.set(me)
    _bind(_pinned(user))
    try:
        return (await run_app.handle_run_begin(_input(user))).run_id
    finally:
        await sched.finish(me)


def test_two_users_first_begins_never_share_an_id_under_any_schedule(ledger, claims) -> None:  # noqa: F811
    rows, state = ledger
    for order in _SCHEDULES:
        rows.clear()

        async def both(order: str = order) -> list[str]:
            claims.sched = sched = _Schedule(order)
            state["ch"] = _RunRowsCH(sched)
            ids = list(await asyncio.gather(_begin(sched, "A", "U"), _begin(sched, "B", "V")))
            assert claims.rows == {}, (order, claims.rows)
            return ids

        ids = contextvars.Context().run(lambda: asyncio.run(both()))
        assert ids.count("shared") == 1 and len(set(ids)) == 2, (order, ids)
        for run_id, user in zip(ids, ("U", "V"), strict=True):
            assert rows[run_id]["user_id"] == user, (order, run_id)


def test_a_claim_is_one_postgres_statement_and_a_second_user_reads_the_holder(
    claims: _Claims,
) -> None:
    ch = _RunRowsCH(_Schedule(""))

    async def go() -> tuple[Any, Any]:
        first = await runs_store.claim_run(ch, "o", "n", "r", "U", "s1")
        second = await runs_store.claim_run(ch, "o", "n", "r", "V", "s2")
        return first, second

    first, second = asyncio.run(go())
    assert first == runs_store.RunClaim(won=True, user_id="U", session_id="s1")
    assert second == runs_store.RunClaim(won=False, user_id="U", session_id="s1")
    assert claims.sent == [
        (pg_run_claims._CLAIM, ("o", "n", "r", "U", "s1")),
        (pg_run_claims._CLAIM, ("o", "n", "r", "V", "s2")),
    ]


def test_the_release_deletes_the_claim_by_its_key(claims: _Claims) -> None:
    ch = _RunRowsCH(_Schedule(""))

    async def go() -> None:
        await runs_store.claim_run(ch, "o", "n", "r", "U", "-")
        await runs_store.claim_run(ch, "o", "n", "other", "U", "-")
        await runs_store.delete_claim(ch, "o", "n", "r")

    asyncio.run(go())
    assert claims.sent[-1] == (pg_run_claims._RELEASE, ("o", "n", "r"))
    assert list(claims.rows) == [("o", "n", "other")]


def test_a_postgres_failure_answers_503_without_the_row_check(
    ledger,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows, state = ledger
    monkeypatch.setattr(pg, "enabled", lambda: True)
    read: list[str] = []

    class _Lost:
        async def fetch(self, sql: str, *args: Any) -> Any:
            raise ConnectionResetError("the server closed the connection")

    @asynccontextmanager
    async def connection() -> AsyncIterator[_Lost]:
        yield _Lost()

    async def fetch_run(ch: Any, org: str, ns: str, run_id: str) -> Any:
        read.append(run_id)

    monkeypatch.setattr(pg, "connection", connection)
    monkeypatch.setattr(runs_store, "fetch_run", fetch_run)

    async def go() -> None:
        state["ch"] = _RunRowsCH(_Schedule(""))
        _bind(_pinned("U"))
        await run_app.handle_run_begin(_input("U"))

    with pytest.raises(pg.PostgresUnavailableError):
        contextvars.Context().run(lambda: asyncio.run(go()))
    assert read == [] and rows == {}


@pytest.mark.parametrize(
    "field, args",
    [
        ("run_id", ("o", "n", "r\x00", "U", "-")),
        ("user_id", ("o", "n", "r", "U\x00", "-")),
        ("session_id", ("o", "n", "r", "U", "s\ud800")),
    ],
)
def test_text_postgres_cannot_store_answers_422_before_any_statement(
    claims: _Claims, field: str, args: tuple[str, ...]
) -> None:
    ch = _RunRowsCH(_Schedule(""))
    with pytest.raises(ValidationError, match=f"^{field} holds a NUL character"):
        asyncio.run(runs_store.claim_run(ch, *args))
    assert claims.sent == []


def test_a_begin_naming_a_user_postgres_cannot_store_answers_422(ledger, claims) -> None:  # noqa: F811
    rows, state = ledger

    async def go() -> None:
        state["ch"] = _RunRowsCH(_Schedule(""))
        _bind(_pinned("U\x00"))
        await run_app.handle_run_begin(_input("U\x00"))

    with pytest.raises(ValidationError, match="^user_id holds"):
        contextvars.Context().run(lambda: asyncio.run(go()))
    assert claims.sent == [] and rows == {}


def test_the_release_of_an_id_postgres_cannot_store_sends_nothing(claims: _Claims) -> None:
    asyncio.run(runs_store.delete_claim(_RunRowsCH(_Schedule("")), "o", "n", "r\x00"))
    assert claims.sent == []
