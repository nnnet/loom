"""Each org's usage counters under the Postgres authority, on a Postgres database of the
test's own (LOOM_PG_DSN): the counter statement's check, its spread over the shard rows,
the knowledge head sites' deltas and the recount (server/core/usage_counts.py)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.core import org_quota, pg, usage_counts
from server.core.errors import QuotaExceededError
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

MEMORIES, DOCUMENTS = org_quota.MEMORIES, org_quota.DOCUMENTS


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "cell", "")
        monkeypatch.setattr(settings, "org_default_max_memories", 0)
        monkeypatch.setattr(settings, "org_default_max_documents", 0)
        org_quota.reset()
        try:
            yield target
        finally:
            org_quota.reset()
            await pg.close_pool()


async def _apply(dsn: str, org: str, unit: str, delta: int, key: str = "k") -> None:
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        async with conn.transaction():
            await usage_counts.apply(conn, org, unit, delta, key=key)
    finally:
        await conn.close()


async def _sum(org: str, unit: str) -> int:
    return int(await pg.fetchval(org_quota.COUNT_SQL, org, unit))


async def _rows(dsn: str, org: str) -> list[Any]:
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        return list(
            await conn.fetch(
                "SELECT unit, shard, n, counted_at FROM loom.org_usage_counts WHERE org = $1 "
                "ORDER BY unit, shard",
                org,
            )
        )
    finally:
        await conn.close()


async def _mark_counted(dsn: str, org: str, unit: str) -> None:
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(
            "INSERT INTO loom.org_usage_counts AS u (org, unit, shard, n, counted_at) "
            "VALUES ($1, $2, 0, 0, now()) ON CONFLICT (org, unit, shard) "
            "DO UPDATE SET counted_at = now()",
            org,
            unit,
        )
    finally:
        await conn.close()


async def test_an_uncounted_org_is_admitted_and_a_counted_one_held_to_its_limit(dsn: str) -> None:
    org_quota.set_limit("o", MEMORIES, 3)
    for i in range(5):  # never counted: every delta applied, nothing checked
        await _apply(dsn, "o", MEMORIES, 1, key=f"k{i}")
    assert await _sum("o", MEMORIES) == 5
    assert await org_quota.counted_usage("o", MEMORIES) is None
    await _mark_counted(dsn, "o", MEMORIES)
    assert await org_quota.counted_usage("o", MEMORIES) == 5
    with pytest.raises(QuotaExceededError) as refused:
        await _apply(dsn, "o", MEMORIES, 1)
    assert refused.value.extra["usage"] == 5
    assert await _sum("o", MEMORIES) == 5  # the refused delta wrote nothing
    await _apply(dsn, "o", MEMORIES, -3)  # a delete is never refused
    await _apply(dsn, "o", MEMORIES, 1)  # back under: the next new head at once
    assert await _sum("o", MEMORIES) == 3
    with pytest.raises(QuotaExceededError):
        await _apply(dsn, "o", MEMORIES, 1)
    with org_quota.retiring(1):  # a move: it adds one and retires one
        await _apply(dsn, "o", MEMORIES, 1)
    assert await _sum("o", MEMORIES) == 4
    # A net-zero batch at the limit applies nothing and is admitted; no limit refuses none.
    await _apply(dsn, "o", MEMORIES, 0)
    org_quota.clear_limit("o", MEMORIES)
    await _apply(dsn, "o", MEMORIES, 10)
    assert await _sum("o", MEMORIES) == 14
    assert await _sum("o", DOCUMENTS) == 0


async def test_concurrent_commits_of_one_org_spread_over_the_shards(dsn: str) -> None:
    # The pair's first delta, which lands on shard 0 (the row `due` reads); the commits
    # that see no row yet all take that shard too.
    await _apply(dsn, "o", DOCUMENTS, 1, key="src-first")
    await asyncio.gather(*(_apply(dsn, "o", DOCUMENTS, 1, key=f"src-{i}") for i in range(64)))
    rows = await _rows(dsn, "o")
    assert sum(int(r["n"]) for r in rows) == 65
    assert len(rows) > 8 and {int(r["shard"]) for r in rows} <= set(range(16))
    assert 0 in {int(r["shard"]) for r in rows}


async def test_due_pairs_come_from_the_shard_zero_rows_and_uncount_clears_older_marks(
    dsn: str,
) -> None:
    import asyncpg

    await _apply(dsn, "new", MEMORIES, 1, key="k1")  # a first delta lands on shard 0
    assert [int(r["shard"]) for r in await _rows(dsn, "new")] == [0]
    await _apply(dsn, "old", MEMORIES, 1)
    await _mark_counted(dsn, "old", MEMORIES)
    await _apply(dsn, "older", MEMORIES, 1)
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(
            "UPDATE loom.org_usage_counts SET counted_at = now() - interval '2 hours' "
            "WHERE org = 'older' AND shard = 0"
        )
    finally:
        await conn.close()
    assert await usage_counts.due(3600, 10) == [("new", MEMORIES, False), ("older", MEMORIES, True)]
    assert await usage_counts.due(3600, 1) == [("new", MEMORIES, False)]
    assert await usage_counts.due(3600, 10, [("new", MEMORIES)]) == [("older", MEMORIES, True)]
    assert await usage_counts.due(0, 10) == [
        ("new", MEMORIES, False),
        ("older", MEMORIES, True),
        ("old", MEMORIES, True),
    ]
    # An older build last beat an hour ago: only the count taken before that is unmarked.
    assert await usage_counts.uncount(3600) == 1
    assert await usage_counts.due(3600, 10) == [
        ("new", MEMORIES, False),
        ("older", MEMORIES, False),
    ]
    # One is live: every org is unchecked until it is counted afresh.
    assert await usage_counts.uncount(-30) == 1
    assert await usage_counts.uncount(-30) == 0
    assert await usage_counts.due(3600, 10) == [
        ("new", MEMORIES, False),
        ("old", MEMORIES, False),
        ("older", MEMORIES, False),
    ]
    org_quota.set_limit("old", MEMORIES, 1)
    await _apply(dsn, "old", MEMORIES, 1)  # past the limit, admitted: not counted


async def test_the_due_read_and_the_uncount_are_bounded_ranges_of_the_index(dsn: str) -> None:
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        # Many pairs counted recently, none due: a scan of them would read every row.
        await conn.execute(
            "INSERT INTO loom.org_usage_counts (org, unit, shard, n, counted_at) "
            "SELECT 'o' || i, 'memories', 0, 1, now() - (i || ' seconds')::interval "
            "FROM generate_series(1, 20000) AS i"
        )
        await conn.execute("ANALYZE loom.org_usage_counts")
        due = [
            r[0]
            for r in await conn.fetch(
                f"EXPLAIN {usage_counts._DUE}", 604800.0, 50, ["x"], ["memories"]
            )
        ]
        # Each pass's uncount when no older build ran for years: no row to touch. Sent in a
        # held term (token 1), so the plan carries the election's probe.
        uncount = [
            r[0] for r in await conn.fetch(f"EXPLAIN {usage_counts._UNCOUNT}", 1e9, False, 1)
        ]
    finally:
        await conn.close()
    plan = "\n".join(due)
    # Two ordered ranges that each stop at the LIMIT: no scan of every pair, no sort.
    assert "Seq Scan" not in plan and "Sort" not in plan and "Bitmap" not in plan, plan
    conds = [line for line in due if "Index Cond" in line]
    assert any("counted_at IS NULL" in c for c in conds), plan
    assert any("counted_at <" in c for c in conds), plan
    assert "org_usage_counts_due" in plan
    assert "Seq Scan" not in "\n".join(uncount), uncount
    assert any("Index Cond" in line for line in uncount), uncount


async def test_the_recount_counts_the_live_heads_and_corrects_the_sum(dsn: str) -> None:
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        for i, deleted in enumerate([False, False, False, True]):
            await conn.execute(
                "INSERT INTO loom.knowledge_heads (org, namespace, source_uri, version, "
                "revision, deleted, user_id, row) VALUES ('o', 'ns', $1, 1, 1, $2, '-', '{}')",
                f"s{i}",
                deleted,
            )
    finally:
        await conn.close()
    await _apply(dsn, "o", DOCUMENTS, 1)  # a delta of the one commit this build counted
    assert await usage_counts.due(3600, 10) == [("o", DOCUMENTS, False)]
    assert await usage_counts.recount("o", DOCUMENTS, timeout_s=10) == 2
    assert await _sum("o", DOCUMENTS) == 3
    assert await usage_counts.recount("o", DOCUMENTS, timeout_s=10) == 0
    assert await usage_counts.due(3600, 10) == []  # counted within the interval
    [shard0] = [r for r in await _rows(dsn, "o") if r["shard"] == 0]
    assert shard0["counted_at"] is not None
    # A head that owes ClickHouse nothing and is dropped: a live one leaves the count.
    from server.knowledge.store import pg_documents

    await pg_documents.drop_unbacked("o", "ns", "s0", 1)
    await pg_documents.drop_unbacked("o", "ns", "s3", 1)  # a deleted one was not counted
    assert await _sum("o", DOCUMENTS) == 2
    assert await usage_counts.recount("o", DOCUMENTS, timeout_s=10) == 0


async def test_the_knowledge_head_sites_apply_their_deltas(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.store import pg_documents

    def _doc(uri: str, version: int, *, deleted: bool = False) -> dict[str, Any]:
        return {
            "org": "o",
            "namespace": "ns",
            "source_uri": uri,
            "version": version,
            "revision": version,
            "doc_id": f"{uri}-{version}",
            "user_id": "-",
            "superseded_at": "2026-01-01 00:00:00" if deleted else None,
        }

    async def _commit(rows: list[dict[str, Any]], over: dict[str, int]) -> None:
        await pg_documents.commit(rows, over=over, targets={r["source_uri"]: 1 for r in rows})

    await _commit([_doc("a", 1), _doc("b", 1)], {})  # two new sources: +2
    assert await _sum("o", DOCUMENTS) == 2
    await _commit([_doc("a", 2)], {"a": 1})  # a revision of a live one: no change
    assert await _sum("o", DOCUMENTS) == 2
    await _commit([_doc("b", 2, deleted=True)], {"b": 1})  # live to deleted: -1
    assert await _sum("o", DOCUMENTS) == 1
    await _commit([_doc("b", 3)], {"b": 2})  # deleted to live: +1
    assert await _sum("o", DOCUMENTS) == 2
    await pg_documents.drop_version("o", "ns", "b", 3)  # a live head taken back: -1
    assert await _sum("o", DOCUMENTS) == 1
    await _mark_counted(dsn, "o", DOCUMENTS)
    org_quota.set_limit("o", DOCUMENTS, 1)
    with pytest.raises(QuotaExceededError):
        await _commit([_doc("c", 1)], {})
    assert await _sum("o", DOCUMENTS) == 1
    assert await pg_documents.committed_revision("o", "ns", "c", "x") is None
    assert org_quota._state()["hints"] == [("o", DOCUMENTS)]
    # An erasure takes the live source out of the count, not the deleted ones.
    from server.erasure.store import steps_pg

    async def _no_clickhouse_documents(*_a: Any, **_k: Any) -> AsyncIterator[Any]:
        for page in ():
            yield page

    monkeypatch.setattr(steps_pg, "documents_in_clickhouse", _no_clickhouse_documents)
    monkeypatch.setattr(pg, "wait_out", AsyncMock())  # no publisher sends to ClickHouse here
    assert await steps_pg.delete_pg_knowledge_by_namespace("o", "ns") > 0
    assert await _sum("o", DOCUMENTS) == 0


async def test_a_memory_commit_applies_its_delta_and_is_refused_past_the_limit(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import UTC, datetime

    from server.memory.domain import suite_gate as suites
    from server.memory.store import pg_memory, suite_gate
    from server.memory.store.pg_publish import audit_row_for
    from server.memory.store.rows import build_first_version_row, next_version

    async def _no_suites(rows: Any, ch: Any) -> Any:
        return suites.SuiteAnswer(frozenset(suites.pairs(suites.newest(rows))))

    # No required suite covers these keys.
    monkeypatch.setattr(suite_gate, "read", _no_suites)
    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)

    def _row(key: str, *, deleted: bool = False, memory_id: str = "") -> dict[str, Any]:
        new = {
            "org": "o",
            "namespace": "ns",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_key": key,
            "memory_type": "episodic",
            "value": '"v"',
            "version": next_version(),
            "tombstoned_at": now if deleted else None,
        }
        if memory_id:
            new["memory_id"] = memory_id
        return build_first_version_row(new, now=now)

    async def _commit(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        audits = [audit_row_for(r, request_id="", writer="") for r in rows]
        done = await pg_memory.commit_versions(
            rows, audits, writer="human:test", rules={}, publisher_lease=False
        )
        return done.rows

    [a, _b] = await _commit([_row("a"), _row("b")])  # two new keys: +2
    assert await _sum("o", MEMORIES) == 2
    await _commit([_row("a", memory_id=str(a["memory_id"]))])  # a revision: no change
    assert await _sum("o", MEMORIES) == 2
    await _commit([_row("a", deleted=True, memory_id=str(a["memory_id"]))])  # tombstone: -1
    assert await _sum("o", MEMORIES) == 1
    await _mark_counted(dsn, "o", MEMORIES)
    org_quota.set_limit("o", MEMORIES, 1)
    with pytest.raises(QuotaExceededError):
        await _commit([_row("c")])
    with pytest.raises(QuotaExceededError):
        await _commit([_row("a", memory_id=str(a["memory_id"]))])  # back over a tombstone
    assert await _sum("o", MEMORIES) == 1
    assert await pg_memory.live_keys("o", "ns", ["a", "b", "c"]) == {"b"}
    # The deleted key keeps its tombstone as a head; the refused one never had one.
    assert await pg_memory.live_keys("o", "ns", ["a", "b", "c"], deleted=True) == {"a", "b"}

    # An erasure removes the live head and the tombstoned one; only the live one counted.
    # Its pages' refusal twin goes to ClickHouse, which this test does not reach.
    from server.erasure.store import steps_pg
    from server.memory.store import refusals

    async def _no_twin(ch: Any, rows: Any) -> None:
        pass

    monkeypatch.setattr(refusals, "insert_clickhouse", _no_twin)
    assert await steps_pg.delete_pg_memory_by_namespace("o", "ns") > 0
    assert await _sum("o", MEMORIES) == 0
