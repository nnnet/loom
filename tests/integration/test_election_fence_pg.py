"""The workers election's term fences the leader-only Postgres writes, against Postgres on a
database of the test's own (LOOM_PG_DSN; `server.core.election_fence`).

A fenced write holds the election's row FOR KEY SHARE, so a take of the expired row waits
until the write's transaction ends, while a renewal does not wait; a fenced write sent
while a take is under way waits for it, then matches nothing; a form (b) transaction that
locked the row before a take commits every write before the take lands, and one opened
after it writes nothing; a release and the restore's forget wait for an open fenced
transaction; a takeover stays a HOT update. A fenced sweep deletes nothing under a stale
token or no token, deletes under the current token, and runs unfenced in `on` mode; the
org_delete job's batches, records and quiet time, `uncount`, `require`, `mark_backfilled`
and `pg_transfers.sweep` write nothing under a deposed term."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest

from server.core import election_fence, idempotency, leases, org_admins, pg, usage_counts
from server.core.election_fence import ELECTION, NO_TERM, UNFENCED, Term
from server.erasure.app import org_delete
from server.erasure.store import org_deletions
from server.identity.store import org_replica, pg_transfers
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

# A fenced delete of the reader rows a day old, $1 and $2 the fence's arguments.
_FENCED_DELETE = (
    "DELETE FROM loom.cell_readers WHERE read_at < now() - interval '1 day' "
    f"AND {election_fence.fence(1, 2)}"
)


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


@pytest.fixture
async def session(dsn: str) -> AsyncIterator[Any]:
    """Sessions of their own, for transactions the test holds open."""
    opened: list[Any] = []

    async def connect() -> Any:
        conn = await asyncpg.connect(dsn)
        opened.append(conn)
        return conn

    yield connect
    for conn in opened:
        await conn.close()


async def _take(holder: str = "a") -> leases.RowLease:
    lease = await leases.take(ELECTION, ttl_s=30, holder=holder)
    assert isinstance(lease, leases.RowLease) and lease.token is not None
    return lease


async def _expire() -> None:
    # Sets no key column: it waits for no key-share lock.
    await pg.execute(
        "UPDATE loom.leases SET renewed_at = now() - interval '1 hour' WHERE name = $1", ELECTION
    )


def _take_on(conn: Any, holder: str = "b") -> Any:
    return conn.fetchrow(leases.ROW_TAKE, ELECTION, holder, uuid.uuid4(), 30.0)


async def _waiting(task: asyncio.Task[Any]) -> None:
    """`task`'s statement is waiting on a lock."""
    deadline = time.monotonic() + 10
    while not await pg.fetchval(
        "SELECT count(*) > 0 FROM pg_stat_activity "
        "WHERE datname = current_database() AND wait_event_type = 'Lock'"
    ):
        assert not task.done(), "the statement did not wait"
        assert time.monotonic() < deadline, "no statement waits on a lock"
        await asyncio.sleep(0.05)
    assert not task.done()


async def _old_reader(participant: str) -> None:
    await pg.execute(
        "INSERT INTO loom.cell_readers (participant, read_at, orgs_seq) "
        "VALUES ($1, now() - interval '2 days', 0)",
        participant,
    )


async def _readers() -> set[str]:
    return {r["participant"] for r in await pg.fetch("SELECT participant FROM loom.cell_readers")}


async def test_a_take_waits_for_an_open_fenced_write_and_a_renewal_does_not(
    dsn: str, session: Any
) -> None:
    holder = await _take()
    await _old_reader("old")
    writer = await session()
    tx = writer.transaction()
    await tx.start()
    assert await writer.execute(_FENCED_DELETE, False, holder.token) == "DELETE 1"
    assert await asyncio.wait_for(holder.renew(), timeout=5)  # FOR NO KEY UPDATE: no wait
    await _expire()
    take = asyncio.create_task(_take_on(await session()))
    await _waiting(take)
    await tx.commit()
    taken = await asyncio.wait_for(take, timeout=5)
    assert taken["token"] > holder.token
    assert await _readers() == set()


async def test_a_fenced_write_sent_during_a_take_waits_then_matches_nothing(
    dsn: str, session: Any
) -> None:
    holder = await _take()
    await _old_reader("old")
    await _expire()
    taker = await session()
    tx = taker.transaction()
    await tx.start()
    assert (await _take_on(taker))["token"] > holder.token
    write = asyncio.create_task((await session()).execute(_FENCED_DELETE, False, holder.token))
    await _waiting(write)
    await tx.commit()
    assert await asyncio.wait_for(write, timeout=5) == "DELETE 0"
    assert await _readers() == {"old"}


async def test_a_fenced_transaction_lands_before_a_take_and_one_opened_after_writes_nothing(
    dsn: str, session: Any
) -> None:
    holder = await _take()
    await _expire()
    insert = "INSERT INTO loom.cell_readers (participant, read_at, orgs_seq) VALUES ($1, now(), 0)"
    with election_fence.bound(Term(holder.token)):
        async with election_fence.transaction() as conn:
            await conn.execute(insert, "first")
            take = asyncio.create_task(_take_on(await session()))
            await _waiting(take)
            await conn.execute(insert, "second")
        assert (await asyncio.wait_for(take, timeout=5))["token"] > holder.token
        with pytest.raises(election_fence.TermEnded):
            async with election_fence.transaction() as conn:
                await conn.execute(insert, "late")
    assert await _readers() == {"first", "second"}


async def test_a_release_and_the_restore_forget_wait_for_an_open_fenced_transaction(
    dsn: str, session: Any
) -> None:
    for end in ("release", "forget"):
        holder = await _take()
        fenced = await session()
        tx = fenced.transaction()
        await tx.start()
        check = f"SELECT {election_fence.fence(1, 2)}"
        assert await fenced.fetchval(check, False, holder.token)
        if end == "release":
            ending = (await session()).execute(leases.ROW_RELEASE, ELECTION, holder.nonce)
        else:
            ending = leases.forget_rows_after_restore()
        task = asyncio.create_task(ending)
        await _waiting(task)
        await tx.commit()
        await asyncio.wait_for(task, timeout=5)
        assert await pg.fetchval("SELECT count(*) FROM loom.leases") == 0


async def test_a_takeover_stays_a_hot_update(dsn: str, session: Any) -> None:
    conn = await session()
    async with conn.transaction():
        stats = (
            "SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_xact_user_tables "
            "WHERE relid = 'loom.leases'::regclass"
        )
        assert (await _take_on(conn, "first"))["token"] is not None  # an insert
        before = await conn.fetchrow(stats)
        for n in range(3):
            await conn.execute(
                "UPDATE loom.leases SET renewed_at = now() - interval '1 hour' WHERE name = $1",
                ELECTION,
            )
            assert (await _take_on(conn, f"next-{n}"))["token"] is not None
        after = await conn.fetchrow(stats)
    assert after["n_tup_upd"] - before["n_tup_upd"] == 6
    assert after["n_tup_hot_upd"] - before["n_tup_hot_upd"] == 6


async def _expired_keys(n: int) -> None:
    for _ in range(n):
        await pg.execute(
            "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, "
            "state, expires_at) VALUES ('o', $1, 's', 'memory.set', 'd', 'done', "
            "now() - interval '1 hour')",
            uuid.uuid4().hex,
        )


async def test_a_fenced_sweep_deletes_only_in_the_current_term_or_unfenced(dsn: str) -> None:
    holder = await _take()
    await _expired_keys(3)
    for stale in (Term(holder.token - 1), NO_TERM):
        with election_fence.bound(stale):
            assert await idempotency.sweep_expired(10) == (0, None)
    with election_fence.bound(Term(holder.token)):
        assert (await idempotency.sweep_expired(10))[0] == 3
    await _expired_keys(2)
    with election_fence.bound(UNFENCED):  # `on` mode: no election
        assert (await idempotency.sweep_expired(10))[0] == 2


async def test_a_deposed_terms_listed_writes_write_nothing(dsn: str, session: Any) -> None:
    deposed = await _take()
    await _expire()
    current = (await _take_on(await session()))["token"]
    await pg.execute(
        "INSERT INTO loom.org_usage_counts (org, unit, shard, n, counted_at) "
        "VALUES ('o', 'memories', 0, 1, now() - interval '2 hours')"
    )
    await pg.execute(
        "INSERT INTO loom.jobs (org, id, kind, state, payload, lease_until) VALUES "
        "('-', $1, $2, 'done', jsonb_build_object('expires_at', "
        "(now() - interval '40 days')::text), now() - interval '1 day')",
        uuid.uuid4(),
        pg_transfers.KIND,
    )
    with election_fence.bound(Term(deposed.token)):
        assert await usage_counts.uncount(3600) == 0
        await org_replica.require()
        assert await pg_transfers.sweep(limit=10) == 0
    assert (await org_replica.registry_state()).required_at is None
    with election_fence.bound(Term(current)):
        assert await usage_counts.uncount(3600) == 1
        await org_replica.require()
        assert await pg_transfers.sweep(limit=10) == 1
        with election_fence.bound(Term(deposed.token)):
            await org_replica.mark_backfilled()
        assert (await org_replica.registry_state()).backfilled_at is None
        await org_replica.mark_backfilled()
    state = await org_replica.registry_state()
    assert state.required_at is not None and state.backfilled_at is not None


async def test_a_deposed_terms_org_delete_writes_no_batch_record_or_quiet_time(
    dsn: str, session: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def revoked(org: str, *, wait_s: float) -> int:
        return 0

    monkeypatch.setattr(org_admins, "local", lambda: False)
    monkeypatch.setattr(org_delete, "revoke_for_org", revoked)
    deposed = await _take()
    with election_fence.bound(Term(deposed.token)):
        record = await org_deletions.start("gone", 0.0)
        record.step = org_deletions.PG_BATCHES
        await org_deletions.save(record)
    await pg.execute(
        "INSERT INTO loom.memory_journal_floor (org, namespace, through_seq) "
        "VALUES ('gone', 'ns', 1)"
    )
    await _expire()
    current = (await _take_on(await session()))["token"]

    async def batches(term: Term) -> None:
        with election_fence.bound(term):
            work = org_delete._Pass([record], 600, datetime.now(UTC))
            await org_delete._pg_batches(work)

    with pytest.raises(election_fence.TermEnded):
        await batches(Term(deposed.token))
    with election_fence.bound(Term(deposed.token)):
        with pytest.raises(election_fence.TermEnded):
            await org_deletions.start("other", 0.0)
        record.rounds = 2
        await org_deletions.save(record)
    row = await pg.fetchrow("SELECT * FROM loom.org_deletions WHERE org = 'gone'")
    assert (row["step"], row["cursor"], row["quiet_at"], row["rounds"]) == ("pg", None, None, 0)
    assert await pg.fetchval("SELECT count(*) FROM loom.memory_journal_floor") == 1
    assert await pg.fetchval("SELECT count(*) FROM loom.org_deletions") == 1
    record.rounds = 0
    await batches(Term(current))
    row = await pg.fetchrow("SELECT step, cursor FROM loom.org_deletions WHERE org = 'gone'")
    assert (row["step"], row["cursor"]) == (org_deletions.ERASE, None)
    assert await pg.fetchval("SELECT count(*) FROM loom.memory_journal_floor") == 0
