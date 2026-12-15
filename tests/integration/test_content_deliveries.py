"""loom.content_deliveries against a real Postgres (`server.core.content_deliveries`): a
content send's row opens in one statement and closes with its checked transaction; the
erasure and the purge read a scope's rows and wait until each is gone or past its lease
and the insert bound; the retention sweep deletes a row past that bound in any namespace,
a quiet one included; every statement reads the primary key or the expiry index.
Each test runs in a database of its own (`_pg_database`); needs only LOOM_PG_DSN."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.core import content_deliveries, pg
from server.erasure.store import steps_pg
from server.memory.workers import pg_retention_sweep as memory_worker
from server.settings import settings
from server.workers import pass_context
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio


@contextlib.asynccontextmanager
async def _authority(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The server's Postgres pool on a migrated database of this test's own, and an
    admin connection to it."""
    import asyncpg

    async with own_database() as dsn:
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        await pg.close_pool()
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        admin = await asyncpg.connect(dsn)
        try:
            yield admin
        finally:
            await admin.close()
            await pg.close_pool()


async def _rows(admin: Any) -> set[tuple[str, str]]:
    return {
        (r["org"], r["namespace"])
        for r in await admin.fetch("SELECT org, namespace FROM loom.content_deliveries")
    }


async def _past_bound(admin: Any, org: str, namespace: str) -> uuid.UUID:
    """A row a stopped sender left, its lease and the insert bound long past."""
    token = uuid.uuid4()
    await admin.execute(
        "INSERT INTO loom.content_deliveries VALUES ($1, $2, $3, now() - interval '1 day')",
        org,
        namespace,
        token,
    )
    return token


async def test_a_send_opens_a_row_per_pair_and_its_transaction_closes_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _authority(monkeypatch) as admin:
        stale = await _past_bound(admin, "o", "a")
        token = uuid.uuid4()
        pairs = [("o", "a"), ("p", "b")]
        await content_deliveries.open(pairs, token, 30)
        assert await _rows(admin) == {("o", "a"), ("p", "b")}
        (row,) = await content_deliveries.in_scope("o", ["a"])
        assert row.token == token and row.namespace == "a"
        assert [r.token for r in await content_deliveries.in_scope("p", None)] == [token]
        async with pg.transaction() as conn:
            await content_deliveries.close(conn, pairs, token)
        # Each row by its key: the stale row of the same pair stays for the sweep.
        tokens = await admin.fetch("SELECT token FROM loom.content_deliveries")
        assert [r["token"] for r in tokens] == [stale]
        assert await content_deliveries.in_scope("o", None) == []


async def test_a_refused_block_discards_and_one_left_sending_keeps_its_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _authority(monkeypatch) as admin:
        with pytest.raises(RuntimeError):
            async with content_deliveries.sending([("o", "a")], 30) as send:
                send(True)
                send(False)
                raise RuntimeError("refused after a delete that answered")
        assert await _rows(admin) == set()
        with pytest.raises(TimeoutError):
            async with content_deliveries.sending([("o", "a")], 30) as send:
                send(True)
                raise TimeoutError("an insert that may still land")
        (row,) = await content_deliveries.in_scope("o", ["a"])
        assert 25 < row.lands_by - time.monotonic() - pg.insert_bound_s() <= 30


async def test_the_wait_ends_when_its_rows_go_or_at_until(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _authority(monkeypatch) as admin:
        token = uuid.uuid4()
        await content_deliveries.open([("o", "a")], token, 30)
        seen = await content_deliveries.in_scope("o", ["a"])

        async def delete_later() -> None:
            await asyncio.sleep(0.3)
            await admin.execute("DELETE FROM loom.content_deliveries WHERE token = $1", token)

        started = time.monotonic()
        await asyncio.gather(content_deliveries.wait_gone("o", seen), delete_later())
        assert 0.3 <= time.monotonic() - started < 2
        await content_deliveries.open([("o", "a")], token, 30)
        left = await content_deliveries.wait_gone("o", seen, until=time.monotonic() + 0.3)
        assert [r.token for r in left] == [token]


async def test_a_namespace_erasure_waits_for_the_rows_of_its_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A row of the erased namespace holds the step until it goes; a row of another
    namespace, or one past its bound, does not."""
    async with _authority(monkeypatch) as admin:
        token = uuid.uuid4()
        await content_deliveries.open([("o", "a")], token, 30)
        await content_deliveries.open([("o", "b")], uuid.uuid4(), 30)
        await _past_bound(admin, "o", "a")

        async def delete_later() -> None:
            await asyncio.sleep(0.5)
            await admin.execute("DELETE FROM loom.content_deliveries WHERE token = $1", token)

        started = time.monotonic()
        removed, _ = await asyncio.gather(
            steps_pg.delete_pg_memory_by_namespace("o", "a"), delete_later()
        )
        assert removed == 0 and 0.5 <= time.monotonic() - started < 3


async def test_the_retention_sweep_deletes_a_row_past_its_bound_in_a_quiet_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _authority(monkeypatch) as admin:
        await _past_bound(admin, "o", "quiet")
        await content_deliveries.open([("o", "busy")], uuid.uuid4(), 30)
        assert await content_deliveries.expired_age(None) > 3600
        ctx = pass_context.begin(memory_worker.WORKER)
        try:
            run = await memory_worker.run_pass()
        finally:
            pass_context.clear()
        assert run.deleted["swept_content"] == 1
        assert await _rows(admin) == {("o", "busy")}
        assert json.loads(ctx.cursor)["swept_content"][0] is not None
        assert await content_deliveries.expired_age(None) == 0.0


def _nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    nodes, stack = [], [plan]
    while stack:
        nodes.append(stack.pop())
        stack.extend(nodes[-1].get("Plans", []))
    return nodes


async def _plan(admin: Any, sql: str, *args: Any) -> list[dict[str, Any]]:
    tx = admin.transaction()
    await tx.start()
    try:
        raw = await admin.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", *args)
    finally:
        await tx.rollback()
    return _nodes(json.loads(raw)[0]["Plan"])


async def test_every_statement_reads_the_key_or_the_expiry_index(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _authority(monkeypatch) as admin:
        await admin.execute(
            "INSERT INTO loom.content_deliveries SELECT 'org' || (g % 500), 'ns' || g, "
            "gen_random_uuid(), now() + interval '30 seconds' FROM generate_series(1, 10000) g"
        )
        await admin.execute("ANALYZE loom.content_deliveries")
        token = uuid.uuid4()
        bound = pg.insert_bound_s()
        keyed = [
            (content_deliveries._DELETE, ["o"], ["a"], token),
            (content_deliveries._STILL_THERE, "o", ["a"], [token]),
            (content_deliveries._IN_SCOPE.format(namespaces=""), "o", bound),
            (
                content_deliveries._IN_SCOPE.format(namespaces="AND namespace = ANY($3::text[]) "),
                "o",
                bound,
                ["a"],
            ),
        ]
        for sql, *args in keyed:
            nodes = await _plan(admin, sql, *args)
            scans = {n["Node Type"] for n in nodes if "Scan" in n["Node Type"]}
            assert "Seq Scan" not in scans or all(
                n.get("Relation Name") != "content_deliveries"
                for n in nodes
                if n["Node Type"] == "Seq Scan"
            ), sql
            assert any(n.get("Index Name") == "content_deliveries_pkey" for n in nodes), sql
        opened = await _plan(admin, content_deliveries._OPEN, ["o"], ["a"], token, 30.0)
        assert not [
            n
            for n in opened
            if n.get("Relation Name") == "content_deliveries" and "Scan" in n["Node Type"]
        ]
        swept = await _plan(
            admin,
            "SELECT ctid FROM loom.content_deliveries WHERE "
            f"{content_deliveries._EXPIRED} ORDER BY lease_until LIMIT $3",
            bound,
            None,
            500,
        )
        assert any(n.get("Index Name") == "content_deliveries_expiry" for n in swept)


async def test_the_table_vacuums_as_a_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    async with _authority(monkeypatch) as admin:
        options = await admin.fetchval(
            "SELECT reloptions FROM pg_class WHERE oid = 'loom.content_deliveries'::regclass"
        )
        assert set(options) == {
            "fillfactor=80",
            "autovacuum_vacuum_scale_factor=0",
            "autovacuum_vacuum_threshold=1000",
        }
