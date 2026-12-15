"""Knowledge ingestion jobs held by their row's lease, against Postgres, on a database of
the test's own (LOOM_PG_DSN): a take claims a job only once its `lease_until` has passed, a
renewal and a release name the take's token, a lapsed lease goes to the next taker with the
next token, the queue reads one org a statement, the orgs in turn, offering no leased job,
and the open jobs with a cancel are read a page at a time
(`server/knowledge/store/pg_jobs.py`, `JobLease`, `due` and `cancelled_open`)."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import pg
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    from server.knowledge.store import pg_jobs

    async def unprojected(row: dict[str, Any]) -> None:
        return None  # no ClickHouse here

    monkeypatch.setattr(pg_jobs, "project", unprojected)
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


async def _job(org: str, updated_at: datetime | None = None, **fields: Any) -> dict[str, Any]:
    """A job held in Postgres, pending and due unless `fields` say otherwise, last saved
    at `updated_at` (now by default)."""
    from server.knowledge.store import ingestions, pg_jobs

    row = ingestions.ingestion_row(
        **{
            "org": org,
            "namespace": "docs",
            "ingestion_id": str(uuid.uuid4()),
            "source_uri": "repo://a.sql",
            "upload_id": str(uuid.uuid4()),
            "sha256": "a" * 64,
            "state": "pending",
            "created_at": _now() - timedelta(minutes=5),
            "next_attempt_at": _now() - timedelta(minutes=1),
            **fields,
        }
    )
    if updated_at is not None:
        row["updated_at"] = updated_at
    await pg_jobs._write(pg_jobs._INSERT, *pg_jobs._args(row))
    return row


def _key(row: dict[str, Any]) -> tuple[str, str, str]:
    return row["org"], row["namespace"], row["ingestion_id"]


async def _offered(after: str = "") -> list[str]:
    from server.knowledge.store import pg_jobs

    return [
        j["ingestion_id"] for j in await pg_jobs.due(10, stale_after_s=120, refused=[], after=after)
    ]


async def test_a_second_run_cannot_take_a_job_whose_lease_is_ahead(dsn: str) -> None:
    from server.knowledge.store import ingestions, pg_jobs

    row = await _job("acme")
    first = await pg_jobs.take(*_key(row), ttl_s=30)
    assert first is not None and first.token == 1 and first.row == row
    assert await pg_jobs.take(*_key(row), ttl_s=30) is None
    assert await pg.fetchval("SELECT lease_token FROM loom.knowledge_jobs") == 1
    assert await first.renew()
    await first.release()
    second = await pg_jobs.take(*_key(row), ttl_s=30)
    assert second is not None and second.token == 2
    # The first run's renewal, release and save find another run's token.
    assert not await first.renew()
    await first.release()
    assert await pg_jobs.take(*_key(row), ttl_s=30) is None
    saved = ingestions.ingestion_row(row, state="processing", stage="parse")
    assert await pg_jobs.save(saved, 1) == "taken"
    assert await pg_jobs.save(saved, 2) == "saved"
    await second.release()


async def test_a_lapsed_lease_goes_to_the_next_taker(dsn: str) -> None:
    from server.knowledge.store import pg_jobs

    row = await _job("acme")
    first = await pg_jobs.take(*_key(row), ttl_s=1)
    assert first is not None
    await asyncio.sleep(1.2)  # past `lease_until` on the Postgres clock
    second = await pg_jobs.take(*_key(row), ttl_s=30)
    assert second is not None and second.token == first.token + 1
    assert not await first.renew()
    await second.release()


async def test_the_queue_reads_one_org_a_statement_in_turn(dsn: str) -> None:
    from server.knowledge.store import pg_jobs

    a = await _job("org-a")
    b1 = await _job("org-b", source_uri="repo://1.sql")
    b2 = await _job("org-b", source_uri="repo://2.sql", namespace="wiki")
    c = await _job("org-c")
    assert await _offered() == [a["ingestion_id"]]
    assert sorted(await _offered("org-a")) == sorted([b1["ingestion_id"], b2["ingestion_id"]])
    assert await _offered("org-b") == [c["ingestion_id"]]
    assert await _offered("org-c") == [a["ingestion_id"]]  # wraps to the first
    # A leased job is not offered, and an org with nothing else to offer is passed over.
    taken = await pg_jobs.take(*_key(c), ttl_s=30)
    assert taken is not None
    assert await _offered("org-b") == [a["ingestion_id"]]
    await taken.release()
    assert await _offered("org-b") == [c["ingestion_id"]]
    # A source's oldest job waiting out a retry holds its later one back.
    await pg.execute(
        "UPDATE loom.knowledge_jobs SET next_attempt_at = now() + interval '1 hour'"
        " WHERE ingestion_id = $1",
        a["ingestion_id"],
    )
    await _job("org-a", created_at=_now())
    assert sorted(await _offered("org-c")) == sorted([b1["ingestion_id"], b2["ingestion_id"]])


async def test_a_stale_run_is_offered_once_its_lease_has_passed(dsn: str) -> None:
    from server.knowledge.store import ingestions, pg_jobs

    run = await _job("acme", source_uri="repo://run.sql")
    later = await _job("acme", source_uri="repo://run.sql", created_at=_now())
    taken = await pg_jobs.take(*_key(run), ttl_s=30)
    assert taken is not None
    stale = {
        **ingestions.ingestion_row(run, state="processing"),
        "updated_at": _now() - timedelta(minutes=9),
    }
    assert await pg_jobs.save(stale, taken.token) == "saved"
    # Not saved for 9 minutes, but its lease is ahead: neither it nor its source's later
    # job is offered, and the org is passed over.
    assert await _offered() == []
    await taken.release()
    assert await _offered() == [run["ingestion_id"]]
    assert later["ingestion_id"] not in await _offered()


async def test_an_org_s_namespaces_take_turns_and_a_stale_run_goes_first(dsn: str) -> None:
    from server.knowledge.store import pg_jobs

    now = _now()
    await _job("acme", source_uri="repo://done.sql", state="ready", updated_at=now)
    served = await _job("acme", created_at=now - timedelta(minutes=30))
    stale = await _job(
        "acme",
        source_uri="repo://b.sql",
        state="processing",
        created_at=now - timedelta(minutes=30),
        updated_at=now - timedelta(minutes=9),
    )
    quiet = await _job("acme", namespace="quiet", created_at=now - timedelta(minutes=1))
    assert await _offered() == [quiet["ingestion_id"], stale["ingestion_id"]]
    assert served["ingestion_id"] not in await _offered()
    assert await pg_jobs.take(*_key(stale), ttl_s=30) is not None


async def test_an_expired_job_is_neither_offered_nor_waited_on(dsn: str) -> None:
    from server.knowledge.store import pg_jobs

    now = _now()
    expired = await _job(
        "acme", created_at=now - timedelta(days=40), updated_at=now - timedelta(days=31)
    )
    later = await _job("acme", created_at=now - timedelta(hours=1))
    assert await _offered() == [later["ingestion_id"]]
    assert expired["ingestion_id"] not in await _offered()
    assert not await pg_jobs.earlier_open(later)


async def test_the_open_jobs_with_a_cancel_are_read_up_to_a_page(dsn: str) -> None:
    """`cancelled_open`, which `knowledge.inspect` binds in place of ClickHouse's cancels
    table: the namespace's live open jobs with a cancel, a page at most, and whether more
    carry one."""
    from server.knowledge.store import pg_jobs

    now = _now()
    pending = await _job("acme", source_uri="repo://a.sql")
    running = await _job("acme", source_uri="repo://b.sql", state="processing")
    ended = await _job("acme", source_uri="repo://c.sql", state="cancelled")
    expired = await _job("acme", source_uri="repo://d.sql", updated_at=now - timedelta(days=31))
    uncancelled = await _job("acme", source_uri="repo://e.sql")
    elsewhere = await _job("acme", namespace="wiki")
    for row in (pending, running, ended, expired, elsewhere):
        await pg_jobs.request_cancel(*_key(row))
    ids = [pending["ingestion_id"], running["ingestion_id"]]
    assert await pg_jobs.cancelled_open("acme", "docs", 2) == (ids, False)
    assert await pg_jobs.cancelled_open("acme", "docs", 1) == (ids[:1], True)
    assert uncancelled["ingestion_id"] not in (await pg_jobs.cancelled_open("acme", "docs", 9))[0]
    assert await pg_jobs.cancelled_open("acme", "wiki", 9) == ([elsewhere["ingestion_id"]], False)
    assert await pg_jobs.cancelled_open("acme", "do\x00cs", 9) == ([], False)


async def test_the_open_jobs_with_a_cancel_are_read_on_their_own_index(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Few of the namespace's many open jobs carry a cancel: the read takes the index of
    the open jobs with a cancel, so its page bounds it, and reads no other open job."""
    from server.knowledge.store import pg_jobs

    cancelled = await _job("acme", source_uri="repo://m.sql")
    await pg_jobs.request_cancel(*_key(cancelled))
    await pg.execute(
        "INSERT INTO loom.knowledge_jobs (org, namespace, ingestion_id, source_uri, state,"
        " next_attempt_at, created_at, updated_at, user_id, version, row)"
        " SELECT 'acme', 'docs', 'open-' || n, 'repo://' || n, 'pending', now(), now(),"
        " now(), '-', 1, '{}' FROM generate_series(1, 5000) AS n"
    )
    await pg.execute("ANALYZE loom.knowledge_jobs")
    sent: list[tuple[str, tuple[Any, ...]]] = []
    fetch = pg.fetch

    async def recorded(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return await fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", recorded)
    assert await pg_jobs.cancelled_open("acme", "docs", 10) == ([cancelled["ingestion_id"]], False)
    ((sql, args),) = sent
    plan = json.dumps(await pg.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", *args))
    assert '"Index Name": "knowledge_jobs_cancelled_open"' in plan, plan
    assert '"Index Name": "knowledge_jobs_open"' not in plan
