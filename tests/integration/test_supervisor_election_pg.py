"""The workers election under the Postgres authority, on a database of the test's own
(LOOM_PG_DSN): it is a `loom.leases` row (`server.workers.leader.RowElection`). Of two
contenders one holds it; once the holder stops renewing the other takes it after the TTL
with a larger token, and the old holder's next renewal finds its term over. A restore's
`forget_rows_after_restore` ends the holder's term at its next renewal, and the next take
draws a token above every one drawn before. With every pooled connection held, the holder
keeps renewing on its own session, which the process counts as its `election` place."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable

import pytest

from server.core import leases, pg
from server.settings import settings
from server.workers import leader
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

# A short term, so a takeover waits seconds: renew every 1 s, lose at 3 s, expire at 6 s,
# each call cut at 0.5 s.
TTL = 6


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_pool_max_size", 2)
        monkeypatch.setattr(leader, "_stand_aside_reason", lambda: "")
        monkeypatch.setattr(leader, "newer_build", lambda _name: 0)
        try:
            yield target
        finally:
            await pg.close_pool()


def _lease() -> leader.SupervisorLease:
    lease = leader.SupervisorLease("auto")
    lease.loop = asyncio.get_running_loop()
    lease._lock = leader.RowElection(leader.LEASE_NAME, lease.loop, ttl_s=TTL)
    return lease


async def _step(lease: leader.SupervisorLease) -> None:
    await asyncio.to_thread(lease.step)


async def _step_until(lease: leader.SupervisorLease, done: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 3 * TTL
    while not done():
        assert time.monotonic() < deadline, lease.reason
        await asyncio.sleep(0.25)
        await _step(lease)


def _election_sessions() -> int:
    return int(pg.pool_reading()["dedicated"]["election"]["in_use"])


async def test_the_other_contender_takes_over_after_the_ttl_with_a_larger_token(
    dsn: str,
) -> None:
    first, second = _lease(), _lease()
    await _step(first)
    await _step(second)
    assert first.held and first.token is not None and not second.held
    assert second.reason.endswith("held by another process (row)")
    holder = await pg.fetchrow(
        "SELECT holder, token FROM loom.leases WHERE name = $1", "workers_supervisor"
    )
    assert (holder["holder"], holder["token"]) == (first._lock.holder, first.token)
    taken = first.token
    # The first stops stepping (a stalled process): the second takes the row after the TTL.
    started = time.monotonic()
    await _step_until(second, lambda: second.held)
    assert time.monotonic() - started >= TTL - 1
    assert second.token is not None and second.token > taken
    # The stalled holder steps again: its renewal finds its term over.
    await _step(first)
    assert not first.held and first.token is None
    await asyncio.to_thread(second.release)
    assert await pg.fetch("SELECT name FROM loom.leases") == []


async def test_a_restore_ends_the_term_at_the_next_renewal(dsn: str) -> None:
    lease = _lease()
    await _step(lease)
    taken = lease.token
    assert taken is not None
    await _step_until(lease, lambda: _election_sessions() == 1)  # the first renewal
    await leases.forget_rows_after_restore()
    await _step_until(lease, lambda: not lease.held)
    assert lease.token is None and _election_sessions() == 0
    await _step_until(lease, lambda: lease.held)  # a later round takes a new term
    assert lease.token is not None and lease.token > taken
    await asyncio.to_thread(lease.release)


async def test_the_holder_keeps_renewing_while_every_pooled_connection_is_held(
    dsn: str,
) -> None:
    lease = _lease()
    await _step(lease)
    assert lease.held
    held, release = asyncio.Event(), asyncio.Event()
    holding = 0

    async def hold() -> None:
        nonlocal holding
        async with pg.connection():
            holding += 1
            if holding == settings.pg_pool_max_size:
                held.set()
            await release.wait()

    holders = [asyncio.create_task(hold()) for _ in range(settings.pg_pool_max_size)]
    await asyncio.wait_for(held.wait(), timeout=10)
    try:
        renewed = lease._lock.last_renew
        until = time.monotonic() + 2 * TTL  # past expiry, had no renewal landed
        while time.monotonic() < until:
            await asyncio.sleep(0.5)
            await _step(lease)
            assert lease.held and lease.fresh(), lease.reason
        assert lease._lock.last_renew > renewed and _election_sessions() == 1
    finally:
        release.set()
        await asyncio.gather(*holders)
    await asyncio.to_thread(lease.release)
    assert _election_sessions() == 0
    assert await pg.fetch("SELECT name FROM loom.leases") == []
