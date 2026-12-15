"""The workers election's term (`server.core.election_fence`): a pass captures the term it
starts in and keeps it after a later take; with no lease set, a fenced write sends a NULL
token; `on` mode's writes are unfenced; a form (b) transaction sends its fence first and
writes nothing once the term has ended. The predicate's locks run against a real Postgres
in tests/integration/test_election_fence_pg.py."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.core import election_fence, pg, usage_counts
from server.core.election_fence import NO_TERM, UNFENCED, Term
from server.workers import child, leader, pass_context
from server.workers.leader import SupervisorLease


class _Lease(SupervisorLease):
    """An `auto` lease whose held term's token the test sets."""

    def __init__(self, token: int | None) -> None:
        super().__init__("auto")
        self.held_token = token

    @property
    def token(self) -> int | None:
        return self.held_token

    def fresh(self) -> bool:
        return True


@pytest.fixture(autouse=True)
def _no_term_left() -> Any:
    yield
    pass_context.clear()
    election_fence.bind(NO_TERM)


def _sent(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Any, ...]]:
    sent: list[tuple[Any, ...]] = []

    async def execute(sql: str, *args: Any) -> str:
        sent.append(args)
        return "UPDATE 0"

    monkeypatch.setattr(pg, "execute", execute)
    return sent


def test_each_term_gives_its_fence_arguments() -> None:
    for term, args in ((NO_TERM, (False, None)), (UNFENCED, (True, None)), (Term(5), (False, 5))):
        with election_fence.bound(term):
            assert election_fence.fence_args() == args
    assert election_fence.current() == NO_TERM
    assert election_fence.fence(3, 4) == (
        "($3::boolean OR EXISTS (SELECT 1 FROM loom.leases WHERE name = 'workers_supervisor' "
        "AND token = $4::bigint FOR KEY SHARE))"
    )


async def test_a_pass_keeps_the_term_it_started_in_after_a_later_take(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lease = _Lease(7)
    monkeypatch.setattr(leader, "_CURRENT", lease)
    pass_context.begin("w")
    lease.held_token = 9  # a later term took the row
    assert election_fence.current() == Term(7)
    # A leg still running in a thread carries it too.
    assert await asyncio.to_thread(election_fence.current) == Term(7)
    sent = _sent(monkeypatch)
    await usage_counts.uncount(60)
    assert sent == [(60.0, False, 7)]
    pass_context.begin("w")  # the next pass reads the term afresh
    assert election_fence.current() == Term(9)


async def test_with_no_lease_set_a_pass_has_no_term_and_its_writes_match_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`loom code scip` runs a pass in a CLI process, with no lease set."""
    monkeypatch.setattr(leader, "_CURRENT", None)
    pass_context.begin("code_scip_delta")
    sent = _sent(monkeypatch)
    await usage_counts.uncount(60)
    assert sent == [(60.0, False, None)]


async def test_on_mode_writes_unfenced(monkeypatch: pytest.MonkeyPatch) -> None:
    on = SupervisorLease("on")
    assert on.term() == UNFENCED
    monkeypatch.setattr(leader, "_CURRENT", on)
    pass_context.begin("w")
    sent = _sent(monkeypatch)
    await usage_counts.uncount(60)
    assert sent == [(60.0, True, None)]


def test_an_auto_lease_not_held_has_a_fenced_term_with_no_token() -> None:
    assert SupervisorLease("auto").term() == NO_TERM


class _Conn:
    def __init__(self, fence_holds: bool) -> None:
        self.fence_holds = fence_holds
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def fetchval(self, sql: str, *args: Any) -> bool:
        self.sent.append((sql, args))
        return self.fence_holds

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        return "DELETE 1"


def _transaction(monkeypatch: pytest.MonkeyPatch, conn: _Conn) -> list[str]:
    ended: list[str] = []

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[_Conn]:
        try:
            yield conn
        except BaseException:
            ended.append("rolled back")
            raise
        ended.append("committed")

    monkeypatch.setattr(pg, "transaction", transaction)
    return ended


async def test_a_fenced_transaction_sends_its_fence_first(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _Conn(fence_holds=True)
    ended = _transaction(monkeypatch, conn)
    with election_fence.bound(Term(4)):
        async with election_fence.transaction() as tx:
            await tx.execute("DELETE FROM loom.t")
    assert conn.sent == [
        (f"SELECT {election_fence.fence(1, 2)}", (False, 4)),
        ("DELETE FROM loom.t", ()),
    ]
    assert ended == ["committed"]


async def test_a_transaction_whose_term_ended_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn(fence_holds=False)
    ended = _transaction(monkeypatch, conn)
    with pytest.raises(election_fence.TermEnded), election_fence.bound(Term(4)):
        async with election_fence.transaction() as tx:
            await tx.execute("DELETE FROM loom.t")
    assert [sql for sql, _ in conn.sent] == [f"SELECT {election_fence.fence(1, 2)}"]
    assert ended == ["rolled back"]
    assert issubclass(election_fence.TermEnded, Exception)  # a failed write, handled as one


@pytest.mark.parametrize("postgres", [True, False])
def test_a_workers_child_runs_in_the_term_its_parent_sent(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    lease = child.ChildLease()
    assert lease.term() == Term(None, fenced=postgres)  # before its first token line
    lease.token = 12
    assert lease.term() == Term(12, fenced=postgres)
