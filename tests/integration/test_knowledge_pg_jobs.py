"""Knowledge ingestion jobs under the Postgres authority (`loom.knowledge_jobs`), on
the stores a server run with LOOM_STORAGE_AUTHORITY=postgres uses: each save fenced by
its run's token and projected into ClickHouse's loom.knowledge_ingestions, a cancel, the
erasure step and the expiry. Skipped against a server of the ClickHouse authority. The
job leases and the queue are checked on a database of their own
(`test_knowledge_job_leases_pg.py`).

The server under test may run the ingest worker on the same stores: a job a test does
not mean to run is due hours ahead.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def stores(control_plane_url: str) -> AsyncIterator[None]:
    """The Postgres authority and ClickHouse, for the job store's code in this process;
    skips against a server of the ClickHouse authority."""
    from server.core import pg
    from server.core.ch import get_client

    os.environ.get("LOOM_PG_DSN") or pytest.skip("LOOM_PG_DSN not set")
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=10) as c:
        health = (await c.get("/v1/health")).json()
    if health.get("storage_authority") != "postgres":
        pytest.skip("the server under test is not of the Postgres authority")
    assert pg.enabled(), "the pytest process needs LOOM_STORAGE_AUTHORITY=postgres too"
    ch = get_client()
    await ch.connect()
    try:
        yield
    finally:
        await ch.disconnect()
        await pg.close_pool()


def _job(org: str, **fields: Any) -> dict[str, Any]:
    """A pending job no worker takes: its next attempt is hours ahead."""
    from server.knowledge.store import ingestions

    later = datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=6)
    return ingestions.ingestion_row(
        **{
            "org": org,
            "namespace": "docs",
            "ingestion_id": str(uuid.uuid4()),
            "source_uri": "repo://a.sql",
            "upload_id": str(uuid.uuid4()),
            "sha256": "a" * 64,
            "state": "pending",
            "next_attempt_at": later,
            **fields,
        }
    )


def _key(row: dict[str, Any]) -> tuple[str, str, str]:
    return row["org"], row["namespace"], row["ingestion_id"]


async def _projected(row: dict[str, Any]) -> dict[str, Any] | None:
    from server.core.ch import sequential_reads
    from server.knowledge.store import ingestions

    with sequential_reads():
        return await ingestions.get_ingestion(*_key(row))


async def _end(*rows: dict[str, Any]) -> None:
    """End jobs a test leaves open, in both stores, so no worker runs them later."""
    from server.knowledge.store import ingestions, pg_jobs

    for row in rows:
        ended = ingestions.ingestion_row(row, state="cancelled")
        held = await pg_jobs.get(*_key(row))
        taken = await pg_jobs.take(*_key(row), ttl_s=60) if held else None
        if taken is not None:
            await pg_jobs.save(ended, taken.token)  # projected with it
            await taken.release()
        else:
            await ingestions.insert_ingestion(ended)


def _same(read: dict[str, Any] | None, row: dict[str, Any]) -> None:
    """Every column as written; ClickHouse keeps datetimes to the millisecond."""
    assert read is not None
    for column, value in row.items():
        if isinstance(value, datetime):
            assert abs(read[column] - value) < timedelta(milliseconds=1), column
        else:
            assert read[column] == value, column


async def test_a_job_is_saved_under_its_run_s_token_and_projected(stores: None) -> None:
    from server.knowledge.store import ingestions, pg_jobs

    row = _job(unique_org("pgjobs"), title="a\x00title", tags=["t"])
    await pg_jobs.insert(row)
    assert await pg_jobs.get(*_key(row)) == row
    _same(await _projected(row), row)

    taken = await pg_jobs.take(*_key(row), ttl_s=60)
    assert taken is not None and taken.row == row
    await taken.release()
    again = await pg_jobs.take(*_key(row), ttl_s=60)  # another run took it since
    assert again is not None and again.token == taken.token + 1

    stale = ingestions.ingestion_row(row, state="processing", stage="parse")
    assert await pg_jobs.save(stale, taken.token) == "taken"
    assert await pg_jobs.get(*_key(row)) == row
    saved = ingestions.ingestion_row(row, state="processing", stage="parse")
    assert await pg_jobs.save(saved, again.token) == "saved"
    assert await pg_jobs.get(*_key(row)) == saved
    _same(await _projected(row), saved)
    await again.release()
    await _end(row)


async def test_a_cancel_is_read_back(stores: None) -> None:
    from server.knowledge.store import pg_jobs

    row = _job(unique_org("pgjobs-cancel"))
    await pg_jobs.insert(row)
    assert not await pg_jobs.cancel_requested(*_key(row))
    await pg_jobs.request_cancel(*_key(row))
    assert await pg_jobs.cancel_requested(*_key(row))
    await _end(row)


async def test_an_erasure_deletes_the_jobs_and_a_run_then_saves_nothing(stores: None) -> None:
    from server.erasure.store import steps_pg
    from server.knowledge.store import ingestions, pg_jobs

    org = unique_org("pgjobs-erase")
    row = _job(org)
    await pg_jobs.insert(row)
    taken = await pg_jobs.take(*_key(row), ttl_s=60)
    assert taken is not None
    assert await steps_pg.pg_holds_namespace(org, "docs")
    assert await steps_pg.delete_pg_knowledge_by_namespace(org, "docs") == 1
    assert await pg_jobs.get(*_key(row)) is None
    later = ingestions.ingestion_row(row, state="processing")
    assert await pg_jobs.save(later, taken.token) == "gone"
    residue = await steps_pg.pg_residue(org, "namespace", "docs")
    assert residue["pg:loom.knowledge_jobs"] == 0
    await _end(row)  # the projection, which documents.tombstone would delete


async def test_an_erased_job_is_never_run_or_held_again(stores: None) -> None:
    """Between the Postgres step and `documents.tombstone`, ClickHouse still holds the
    erased job open: no run takes it, and Postgres holds nothing of it again."""
    from server.erasure.store import steps_pg
    from server.knowledge.app import ingest_jobs, ingest_run
    from server.knowledge.store import pg_jobs

    org = unique_org("pgjobs-erased")
    row = _job(org)
    await pg_jobs.insert(row)
    await steps_pg.delete_pg_knowledge_by_namespace(org, "docs")
    _same(await _projected(row), row)  # still open in ClickHouse
    assert await ingest_run._take(row) is None
    assert not await ingest_jobs.open_for_source(org, "docs", row["source_uri"])
    assert await pg_jobs.get(*_key(row)) is None
    residue = await steps_pg.pg_residue(org, "namespace", "docs")
    assert residue["pg:loom.knowledge_jobs"] == 0
    await _end(row)


async def test_an_expired_job_is_neither_offered_nor_waited_on(stores: None) -> None:
    """Before the expiry pass deletes it, a job no run has saved for 30 days does not hold
    back a later job of its source, and ClickHouse's copy, which its TTL drops only at a
    later merge, is not offered either."""
    from server.core.ch import sequential_reads
    from server.knowledge.store import ingestions, pg_jobs

    org = unique_org("pgjobs-stale")
    now = datetime.now(UTC).replace(tzinfo=None)
    expired = {
        **_job(org, created_at=now - timedelta(days=40), next_attempt_at=now),
        "updated_at": now - timedelta(days=31),
    }
    later = _job(org, created_at=now - timedelta(hours=1))
    for row in (expired, later):
        await pg_jobs.insert(row)
    assert not await pg_jobs.earlier_open(later)
    with sequential_reads():
        offered = [
            d["ingestion_id"] for d in await ingestions.due(1000, stale_after_s=120, refused=[])
        ]
        assert expired["ingestion_id"] not in offered
    await _end(later, expired)


async def test_the_expiry_deletes_a_job_no_run_saved_for_30_days(stores: None) -> None:
    from server.knowledge.store import pg_jobs

    org = unique_org("pgjobs-expire")
    now = datetime.now(UTC).replace(tzinfo=None)
    old = {**_job(org), "updated_at": now - timedelta(days=31)}
    recent = {**_job(org), "updated_at": now - timedelta(days=29)}
    for row in (old, recent):
        await pg_jobs.insert(row)
    await pg_jobs.expire(1000)  # the server's own pass may have expired it already
    assert await pg_jobs.get(*_key(old)) is None
    assert await pg_jobs.get(*_key(recent)) == recent
    await _end(old, recent)


async def test_an_open_job_keeps_its_original_from_the_sweep(stores: None) -> None:
    """The sweep reads the open jobs' originals from Postgres, whether or not their
    projection landed; an ended job keeps none."""
    from server.knowledge.store import ingestions, pg_documents, pg_jobs

    org = unique_org("pgjobs-owed")
    row = _job(org, sha256="b" * 64)
    await pg_jobs.insert(row)
    assert "b" * 64 in await pg_documents.owed_originals(org, "docs")
    taken = await pg_jobs.take(*_key(row), ttl_s=60)
    assert taken is not None
    await pg_jobs.save(ingestions.ingestion_row(row, state="failed"), taken.token)
    await taken.release()
    assert "b" * 64 not in await pg_documents.owed_originals(org, "docs")


async def test_postgres_tells_an_earlier_open_job_of_the_source(stores: None) -> None:
    from server.knowledge.store import ingestions, pg_jobs

    org = unique_org("pgjobs-earlier")
    now = datetime.now(UTC).replace(tzinfo=None)
    earlier = _job(org, created_at=now - timedelta(minutes=2))
    later = _job(org, created_at=now - timedelta(minutes=1))
    for row in (earlier, later):
        await pg_jobs.insert(row)
    assert await pg_jobs.earlier_open(later)
    assert not await pg_jobs.earlier_open(earlier)
    for row in (earlier, later):
        taken = await pg_jobs.take(*_key(row), ttl_s=60)
        assert taken is not None
        await pg_jobs.save(ingestions.ingestion_row(row, state="cancelled"), taken.token)
        await taken.release()
    assert not await pg_jobs.earlier_open(later)


async def test_a_user_erasure_keeps_an_original_another_writer_s_open_job_reads(
    stores: None,
) -> None:
    """`_others_owed_originals` on real rows: another writer's open job names its
    original; the erased user's own job and an ended one do not."""
    from server.erasure.store import steps_memory
    from server.knowledge.store import ingestions, pg_jobs

    org = unique_org("pgjobs-others")
    theirs = _job(org, sha256="c" * 64, user_id="bob")
    mine = _job(org, sha256="d" * 64, user_id="alice")
    for row in (theirs, mine):
        await pg_jobs.insert(row)
    pairs = [("docs", "c" * 64), ("docs", "d" * 64)]
    assert await steps_memory._others_owed_originals(org, "alice", pairs) == {("docs", "c" * 64)}
    taken = await pg_jobs.take(*_key(theirs), ttl_s=60)
    assert taken is not None
    await pg_jobs.save(ingestions.ingestion_row(theirs, state="ready"), taken.token)
    await taken.release()
    assert await steps_memory._others_owed_originals(org, "alice", pairs) == set()
    await _end(mine)


async def test_a_user_erasure_deletes_the_user_s_jobs_alone(stores: None) -> None:
    from server.erasure.store import steps_pg
    from server.knowledge.store import pg_jobs

    org = unique_org("pgjobs-user")
    mine = _job(org, user_id="alice")
    theirs = _job(org, user_id="bob", source_uri="repo://b.sql")
    for row in (mine, theirs):
        await pg_jobs.insert(row)
    assert await steps_pg.delete_pg_knowledge_by_user(org, "alice") == 1
    assert await pg_jobs.get(*_key(mine)) is None
    assert await pg_jobs.get(*_key(theirs)) == theirs
    residue = await steps_pg.pg_residue(org, "user", "alice")
    assert residue["pg:loom.knowledge_jobs"] == 0
    await _end(mine, theirs)


async def test_a_take_skips_a_job_another_transaction_holds(stores: None) -> None:
    """An erasure holds the rows it deletes until it commits: a take passes over such a
    job at once rather than waiting out its statement timeout."""
    import time

    import asyncpg

    from server.knowledge.store import pg_jobs

    row = _job(unique_org("pgjobs-locked"))
    await pg_jobs.insert(row)
    conn = await asyncpg.connect(os.environ["LOOM_PG_DSN"])
    try:
        tx = conn.transaction()
        await tx.start()
        await conn.execute(
            "SELECT 1 FROM loom.knowledge_jobs WHERE org = $1 AND namespace = $2"
            " AND ingestion_id = $3 FOR UPDATE",
            *_key(row),
        )
        started = time.monotonic()
        assert await pg_jobs.take(*_key(row), ttl_s=60) is None
        assert time.monotonic() - started < 2
        await tx.rollback()
    finally:
        await conn.close()
    taken = await pg_jobs.take(*_key(row), ttl_s=60)
    assert taken is not None  # free again
    await taken.release()
    await _end(row)
