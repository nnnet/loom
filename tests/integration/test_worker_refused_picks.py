"""The worker pick reads leave out a suspended org's work (`org_registry.work_refused`'s
list) and, in Postgres, a deleted org's (the `loom.orgs` lookup), so the other orgs'
work is taken first: on a Postgres database of the test's own and on ClickHouse."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import pg
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

# The database is the test's own, so fixed org names cannot meet another test's rows.
ACTIVE, HELD, GONE = "acme", "hold", "gone"
# Enough suspended orgs that one rendered list passes a form field's limit.
MANY = [f"suspended-org-{n:06d}" for n in range(8_000)]


async def _seed(conn: Any) -> None:
    for seq, (org, state) in enumerate(
        [(ACTIVE, "active"), (HELD, "suspended"), (GONE, "deleted")], start=1
    ):
        await conn.execute(
            "INSERT INTO loom.orgs (org, state, change_seq) VALUES ($1, $2, $3)", org, state, seq
        )
    # The deleted and the suspended org's work is due first.
    for age, org in enumerate([ACTIVE, HELD, GONE], start=1):
        due = f"now() - interval '{age} hours'"
        await conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            f"VALUES ($1, 'n', 1, 1, {due})",
            org,
        )
        await conn.execute(
            "INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at) "
            f"VALUES ($1, 'n', 'h', $2::jsonb, {due})",
            org,
            {"org": org, "namespace": "n", "row_hash": "h"},
        )
        await conn.execute(
            "INSERT INTO loom.knowledge_deliveries (org, namespace, source_uri, version, "
            f"user_id, row, targets, lease_until) VALUES ($1, 'n', 'a', 1, '-', '{{}}'::jsonb, "
            f"1, {due})",
            org,
        )


@pytest.fixture
async def taken(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """A connection to the seeded database, which the picks' statements run on."""
    import asyncpg

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            await pg.init_connection(conn)
            await _seed(conn)

            async def fetch(sql: str, *args: Any) -> list[Any]:
                return await conn.fetch(sql, *args)

            monkeypatch.setattr(pg, "fetch", fetch)
            yield conn
        finally:
            await conn.close()


async def _claimed(
    conn: Any, table: str, column: str = "lease_token", above: str = "1"
) -> list[str]:
    rows = await conn.fetch(f"SELECT org FROM loom.{table} WHERE {column} > {above} ORDER BY org")
    return [r["org"] for r in rows]


async def test_the_postgres_claims_take_the_active_orgs_work(taken: Any) -> None:
    from server.knowledge.store import pg_documents
    from server.memory.store import pg_memory

    await pg_memory.claim_due(1, refused=[HELD])
    assert await _claimed(taken, "memory_deliveries") == [ACTIVE]
    await pg_documents.claim_due(1, refused=[HELD])
    assert await _claimed(taken, "knowledge_deliveries") == [ACTIVE]
    rows, parked, _ = await pg_memory.claim_outbox(10, refused=[HELD])
    assert [r["org"] for r in rows] == [ACTIVE] and parked == 0
    # The org_delete job publishes the outbox of the org it deletes, whatever its state.
    rows, parked, _ = await pg_memory.claim_outbox(10, refused=[], org=GONE)
    assert [r["org"] for r in rows] == [GONE] and parked == 0
    # A suspended org's work waits in place: claimed once it is active, never a deleted one's.
    await pg_memory.claim_due(10, refused=[])
    assert await _claimed(taken, "memory_deliveries") == [ACTIVE, HELD]


async def test_the_job_queue_offers_the_active_orgs_job(taken: Any) -> None:
    from server.knowledge.store import ingestions, pg_jobs

    now = datetime.now(UTC).replace(tzinfo=None)
    for age, org in enumerate([ACTIVE, HELD, GONE], start=1):
        row = ingestions.ingestion_row(
            org=org,
            namespace="docs",
            ingestion_id=str(uuid.uuid4()),
            source_uri="repo://a.sql",
            upload_id=str(uuid.uuid4()),
            sha256="a" * 64,
            state="pending",
            created_at=now - timedelta(hours=age),
            next_attempt_at=now - timedelta(hours=age),
        )
        await taken.fetchrow(pg_jobs._INSERT, *pg_jobs._args(row))
    (job,) = await pg_jobs.due(10, stale_after_s=60, refused=[HELD], after=ACTIVE)
    assert job["org"] == ACTIVE  # past the active org, back to it: the others are left out
    (job,) = await pg_jobs.due(10, stale_after_s=60, refused=[], after=ACTIVE)
    assert job["org"] == HELD  # once active again, its turn comes


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    try:
        yield client
    finally:
        await client.disconnect()


@pytest.mark.usefixtures("ch_target_required")
async def test_the_clickhouse_queue_leaves_out_every_suspended_org(ch: Any) -> None:
    from server.knowledge.store import ingestions

    active, held = unique_org("refused-active"), unique_org("refused-held")
    at = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=10)
    rows = [
        ingestions.ingestion_row(
            org=org,
            namespace="docs",
            ingestion_id=str(uuid.uuid4()),
            source_uri="repo://a",
            upload_id=str(uuid.uuid4()),
            sha256="a" * 64,
            state="pending",
            created_at=at,
            next_attempt_at=at,
        )
        for org in (active, held)
    ]
    try:
        for row in rows:
            await ingestions.insert_ingestion(row, ch=ch)
        for refused in ([held], [*MANY, held]):
            due = {
                j["org"]
                for j in await ingestions.due(10_000, stale_after_s=60, refused=refused, ch=ch)
            }
            assert active in due and held not in due
        due = {j["org"] for j in await ingestions.due(10_000, stale_after_s=60, refused=[], ch=ch)}
        assert {active, held} <= due
    finally:
        for row in rows:
            await ingestions.insert_ingestion(
                ingestions.ingestion_row(row, state="cancelled"), ch=ch
            )


@pytest.mark.usefixtures("ch_target_required")
async def test_a_suspended_orgs_copy_rule_is_not_due(ch: Any) -> None:
    from server.memory.store import copy_rules

    active, held = unique_org("rules-active"), unique_org("rules-held")
    long_ago = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=2)
    for org in (active, held):
        await copy_rules.insert(
            copy_rules.rule_row(
                org=org,
                namespace="n",
                rule_id="r1",
                revision=1,
                owner="human:a@example.com",
                enabled=True,
                from_namespace="m",
                conditions="{}",
                created_at=long_ago,
                updated_at=long_ago,
                tombstoned_at=None,
                version=1,
                schedule_hours=1,
                schedule_revision=1,
                schedule_consented_at=long_ago,
            ),
            ch=ch,
        )
    now = datetime.now(UTC).replace(tzinfo=None)
    due = {org for org, _ns, _id in await copy_rules.due(now, 10_000, refused=[held], ch=ch)}
    assert active in due and held not in due
    due = {org for org, _ns, _id in await copy_rules.due(now, 10_000, refused=[], ch=ch)}
    assert {active, held} <= due
