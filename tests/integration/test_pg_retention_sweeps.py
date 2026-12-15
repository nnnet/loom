"""The Postgres retention workers against a real Postgres (`pg_retention_sweep`,
`knowledge_pg_retention_sweep`, `server.workers.pg_sweep`): expired rows go in keyset
batches from the cursor each pass leaves, at a rate well above a cell's arrival rate; a
batch from the cursor reads no more index pages under a held transaction horizon than
on a table with no deleted head; a rescan the statement timeout cuts there is a noted
failure, not a failed pass; two copies of a pass at once delete no live row, and a row
one skipped goes at the next rescan; the horizon and statistics reads see what vacuum
sees, without a grant; the swept tables carry their vacuum settings, one migration file
each.
Each test runs in a database of its own (`_pg_database`); needs only LOOM_PG_DSN."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

from server.core import election_fence, leases, pg
from server.core.schema import pg_migrate
from server.knowledge.workers import pg_retention_sweep as knowledge_worker
from server.memory.workers import pg_retention_sweep as memory_worker
from server.observability import pg_pipeline
from server.settings import settings
from server.workers import pass_context, pg_sweep
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

_KEYS = (
    "INSERT INTO loom.idempotency (org, key_hash, subject, operation, request_digest, state, "
    "expires_at) SELECT 'o', $1 || g, 's', 'memory.set', 'd', 'done', "
    "now() - $2::text::interval + g * interval '1 microsecond' FROM generate_series(1, $3) g"
)


@contextlib.asynccontextmanager
async def _authority(
    monkeypatch: pytest.MonkeyPatch, **overrides: Any
) -> AsyncIterator[tuple[str, Any]]:
    """The server's Postgres pool on a migrated database of this test's own, and an
    admin connection to it."""
    import asyncpg

    async with own_database() as dsn:
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        # A pool an earlier test opened on this loop still points at the shared database.
        await pg.close_pool()
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        for name, value in overrides.items():
            monkeypatch.setattr(settings, name, value)
        admin = await asyncpg.connect(dsn)
        try:
            yield dsn, admin
        finally:
            await admin.close()
            await pg.close_pool()


async def _pass(worker: Any, cursor: str = "") -> tuple[Any, pass_context.PassContext]:
    ctx = pass_context.begin(worker.WORKER, resume_cursor=cursor)
    try:
        return await worker.run_pass(), ctx
    finally:
        pass_context.clear()


async def _until_idle(worker: Any, cursor: str = "") -> tuple[dict[str, int], str]:
    deleted: dict[str, int] = {}
    for _ in range(20):
        run, ctx = await _pass(worker, cursor)
        cursor = ctx.cursor or cursor
        for k, v in run.deleted.items():
            deleted[k] = deleted.get(k, 0) + v
        if ctx.idle:
            return deleted, cursor
    raise AssertionError("the sweep never caught up")


async def _settled_deliveries(admin: Any, n: int, *, fenced: str | None = None) -> None:
    """`n` revisions and their settled (taken-over) deliveries, leases a day old."""
    await admin.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) SELECT 'o', 'n', g, '-', "
        "gen_random_uuid(), 1, 'h', 'a', 'user', '{}', '{}' FROM generate_series(1, $1) g",
        n,
    )
    await admin.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_token, "
        "lease_until, fenced_until) SELECT 'o', 'n', g, 0, 2, "
        "now() - interval '1 day' + g * interval '1 millisecond', $2::timestamptz "
        "FROM generate_series(1, $1) g",
        n,
        None if fenced is None else await admin.fetchval(f"SELECT now() + interval '{fenced}'"),
    )


async def test_expired_rows_go_across_passes_and_live_ones_stay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _authority(monkeypatch) as (_, admin):
        await admin.execute(_KEYS, "x", "2 days", 20_000)
        await admin.execute(_KEYS, "live", "-1 day", 10)  # expires tomorrow
        await _settled_deliveries(admin, 2_000)
        deleted, cursor = await _until_idle(memory_worker)
        assert deleted == {
            "expired_keys": 20_000,
            "expired_evidence": 0,
            "swept_settled": 2_000,
            "swept_staged": 0,
        }
        assert await admin.fetchval("SELECT count(*) FROM loom.idempotency") == 10
        assert await admin.fetchval("SELECT count(*) FROM loom.memory_deliveries") == 0
        state = json.loads(cursor)
        assert state["expired_keys"][0] is not None and state["swept_settled"][0] is not None


async def test_a_delivery_inside_its_fence_stays_and_knowledges_reads_lease_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.store import pg_documents
    from server.memory.store import pg_memory

    async with _authority(monkeypatch) as (_, admin):
        await _settled_deliveries(admin, 3, fenced="1 hour")
        assert await pg_memory.sweep_settled(10) == (0, None)
        assert await pg_memory.settled_age(None) == 0.0
        await admin.execute(
            "INSERT INTO loom.knowledge_deliveries (org, namespace, source_uri, version, "
            "user_id, row, targets, lease_until, fenced_until, settled) VALUES ('o', 'n', "
            "'s://a', 1, '-', '{}', 0, now() - interval '1 day', now() + interval '1 hour', "
            "true)"
        )
        # knowledge's sweep never reads the fence: past the bound it is deleted.
        assert await pg_documents.settled_age(None) > 3600
        n, last = await pg_documents.sweep_settled(10)
        assert n == 1 and last is not None
        assert await pg_documents.settled_age(None) == 0.0


async def test_the_backlog_age_is_zero_until_a_row_is_due_then_positive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import idempotency

    async with _authority(monkeypatch) as (_, admin):
        await admin.execute(_KEYS, "live", "-1 hour", 5)
        assert await idempotency.expired_age(None) == 0.0
        await admin.execute(_KEYS, "x", "10 minutes", 1)
        assert 590 < await idempotency.expired_age(None) < 610


async def test_one_sweeper_deletes_well_above_a_cells_key_rate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rows per second of loop time, the cell's ceiling as monitoring.md reads it: at
    least five times the 1,000 keys a second a cell is sized for, before a standby's
    round trip per batch."""
    async with _authority(monkeypatch) as (_, admin):
        await admin.execute(_KEYS, "x", "2 days", 100_000)
        deleted, _ = await _until_idle(memory_worker)
        assert deleted["expired_keys"] == 100_000
        await admin.execute(_KEYS, "y", "1 day", 100_000)
        run, _ = await _pass(memory_worker, json.dumps({}))
        rate = run.deleted["expired_keys"] / run.seconds
        assert rate >= 5_000, rate


def _nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    """The plan's nodes but the election's probe of a fenced statement, an InitPlan (a CTE
    is one too, under its own name)."""
    nodes, stack = [], [plan]
    while stack:
        nodes.append(stack.pop())
        stack.extend(
            p
            for p in nodes[-1].get("Plans", [])
            if not p.get("Subplan Name", "").startswith("InitPlan")
        )
    return nodes


async def _explain(admin: Any, sql: str, *args: Any) -> tuple[int, set[str]]:
    """Shared buffers (hit or read) of the statement's keyset walk, its `LIMIT` and what
    feeds it, and the indexes the walk reads; rolled back. A batch's outer delete joins
    on ctid, by a scan of the whole heap while the table is small and by ctid lookups
    once it is large, so it is not counted."""
    tx = admin.transaction()
    await tx.start()
    try:
        raw = await admin.fetchval(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", *args)
    finally:
        await tx.rollback()
    (walk,) = [n for n in _nodes(json.loads(raw)[0]["Plan"]) if n["Node Type"] == "Limit"]
    indexes = {n["Index Name"] for n in _nodes(walk) if "Index Name" in n}
    return int(walk["Shared Hit Blocks"]) + int(walk["Shared Read Blocks"]), indexes


@dataclass
class _Explained:
    sql: str
    args: tuple[Any, ...]
    buffers: int
    indexes: set[str]


def _explain_idempotency_reads(monkeypatch: pytest.MonkeyPatch, admin: Any) -> list[_Explained]:
    """Each statement on loom.idempotency the server sends (`idempotency.sweep_expired`,
    `expired_age`), first run under EXPLAIN (ANALYZE, BUFFERS) on `admin`."""
    seen: list[_Explained] = []
    real = pg.fetchrow

    async def fetchrow(sql: str, *args: Any) -> Any:
        if "FROM loom.idempotency" in sql:
            seen.append(_Explained(sql, args, *await _explain(admin, sql, *args)))
        return await real(sql, *args)

    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    return seen


async def _hold_horizon(dsn: str) -> Any:
    import asyncpg

    holder = await asyncpg.connect(dsn)
    await holder.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    await holder.fetchval("SELECT count(*) FROM loom.authority")
    return holder


async def test_a_batch_from_the_cursor_walks_no_dead_head_under_a_held_horizon(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _authority(monkeypatch) as (dsn, admin):
        await admin.execute(_KEYS, "x", "3 days", 20_000)
        await admin.execute("VACUUM ANALYZE loom.idempotency")
        # The passes run in a held term, so each batch is the fenced statement a holder sends.
        held = await leases.take(election_fence.ELECTION, ttl_s=3600, holder="sweeper")
        assert held is not None and held.token is not None
        election_fence.bind(election_fence.Term(held.token))
        seen = _explain_idempotency_reads(monkeypatch, admin)
        holder = await _hold_horizon(dsn)
        try:
            # Pass 1 walks a table with no deleted head, and leaves one behind it.
            run, ctx = await _pass(memory_worker)
            first = list(seen)
            deleted, cursor = await _until_idle(memory_worker, ctx.cursor)
            assert run.deleted["expired_keys"] + deleted["expired_keys"] == 20_000
            await admin.execute(_KEYS, "late", "1 day", 2_000)  # expire after the first ones
            from_head = await _explain(admin, first[1].sql, 500, None, *first[1].args[2:])
            seen.clear()
            # Pass 2 as a new process's supervisor binds it, with the stored cursor.
            run, _ = await _pass(memory_worker, cursor)
            assert run.deleted["expired_keys"] == 2_000
            second = list(seen)
            age, batch = second[0], second[1]
        finally:
            await holder.close()
        assert all(e.indexes == {"idempotency_expiry"} for e in first + second)
        assert first[1].args[2:] == (False, held.token)
        first_age, *first_batches = first
        assert first_age.args == (None,) and first_batches[0].args[1] is None
        assert age.args[0] is not None and batch.args[1] == age.args[0]
        # Within a pass, each batch from the last one's key reads what the first did.
        assert max(b.buffers for b in first_batches[1:]) <= first_batches[0].buffers + 5
        # Across passes, from the cursor, as on a table with no deleted head.
        assert batch.buffers <= first_batches[0].buffers + 5, (batch, first_batches[0])
        assert age.buffers <= first_age.buffers + 5, (age, first_age)
        # From the head the same batch walks the dead head's index and heap pages first.
        assert from_head[0] > batch.buffers + 100, (from_head, batch)


# The worker's warning for a rescan the statement timeout (SQLSTATE 57014) cut.
_RESCAN_CUT = "rescan of idempotency failed: PostgresUnavailableError status 503 sqlstate 57014"


def _cut_walks_from_the_head(monkeypatch: pytest.MonkeyPatch, admin: Any, holder: Any) -> None:
    """While `holder` holds the horizon, each `idempotency.sweep_expired` batch from the
    head waits on a lock `admin` takes on the table until the statement timeout cuts it,
    as it cuts a walk across a long dead head. How long that walk takes depends on the
    machine, so the cut does not rest on one."""
    from server.core import idempotency

    real = idempotency.sweep_expired

    async def sweep_expired(
        limit: int, after: datetime | None = None
    ) -> tuple[int, datetime | None]:
        if after is not None or holder.is_closed():
            return await real(limit, after)
        async with admin.transaction():
            await admin.execute("LOCK TABLE loom.idempotency IN SHARE MODE")
            return await real(limit, after)

    monkeypatch.setattr(idempotency, "sweep_expired", sweep_expired)


async def test_a_rescan_cut_by_the_statement_timeout_is_noted_and_the_sweep_goes_on(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async with _authority(monkeypatch, pg_statement_timeout_ms=100) as (dsn, admin):
        await admin.execute(_KEYS, "x", "3 days", 1_000)
        holder = await _hold_horizon(dsn)
        _cut_walks_from_the_head(monkeypatch, admin, holder)
        try:
            xid_at_hold = int(await admin.fetchval("SELECT txid_current()"))
            # As passes leave it: every row deleted behind the hold, the cursor at the
            # largest, the last rescan completed.
            last = await admin.fetchval(
                "WITH gone AS (DELETE FROM loom.idempotency RETURNING expires_at) "
                "SELECT max(expires_at) FROM gone"
            )
            now = int(time.time())
            cursor = json.dumps({"expired_keys": [pg_sweep._micros(last), now - 60, now - 60]})
            # Rows arrive: one below the cursor, and later ones above it.
            await admin.execute(_KEYS, "below", "4 days", 1)
            await admin.execute(_KEYS, "above", "1 day", 10)
            stale = json.loads(cursor)
            stale["expired_keys"][2] = now - 3600  # a rescan is due
            run, ctx = await _pass(memory_worker, json.dumps(stale))
            assert run.rescans_failed == 1 and run.deleted["expired_keys"] == 10
            assert ctx.failures[0][:2] == ("expired_keys rescan", "PostgresUnavailableError")
            assert caplog.text.count(_RESCAN_CUT) == 1
            rescan_age = time.time() - pg_pipeline._sweep_rescans["idempotency"][0]
            assert rescan_age >= 60
            # Within the interval the next pass does not rescan, and the rescan age grows.
            await asyncio.sleep(1)
            run, ctx = await _pass(memory_worker, ctx.cursor)
            assert run.rescans_failed == 0
            assert time.time() - pg_pipeline._sweep_rescans["idempotency"][0] > rescan_age
            row = await admin.fetchrow(pg._DATABASE_STATS)
            assert int(row["backend"]) >= int(await admin.fetchval("SELECT txid_current()")) - (
                xid_at_hold
            )
            # A lost cursor under the hold: one timed-out rescan, then nothing until the
            # interval passes.
            run, lost = await _pass(memory_worker, "")
            assert run.rescans_failed == 1 and json.loads(lost.cursor)["expired_keys"][0] is None
            assert caplog.text.count(_RESCAN_CUT) == 2
            run, after = await _pass(memory_worker, lost.cursor)
            assert run.rescans_failed == 0 and run.deleted["expired_keys"] == 0
        finally:
            await holder.close()
        # The hold ends: the next rescan completes.
        recovered = json.loads(after.cursor)
        recovered["expired_keys"][2] = int(time.time()) - 3600
        run, done = await _pass(memory_worker, json.dumps(recovered))
        assert run.rescans_failed == 0 and run.deleted["expired_keys"] == 1
        c, completed, tried = json.loads(done.cursor)["expired_keys"]
        assert c is not None and completed is not None and completed >= tried


async def test_concurrent_sweepers_delete_no_live_row_and_a_skipped_row_goes_at_the_rescan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncpg

    # A connection per gathered pass: under a smaller pool cap the passes would queue and
    # one could find the table already swept by the others.
    async with _authority(monkeypatch, pg_pool_max_size=4) as (dsn, admin):
        await admin.execute(_KEYS, "x", "3 days", 20_000)
        await admin.execute(_KEYS, "live", "-1 day", 100)
        await admin.execute(
            "INSERT INTO loom.knowledge_jobs (org, namespace, ingestion_id, source_uri, state, "
            "next_attempt_at, created_at, updated_at, user_id, version, row) SELECT 'o', 'n', "
            "'j' || g, 's://a', 'done', now(), now() - $1::text::interval, "
            "now() - $1::text::interval + g * interval '1 microsecond', '-', 1, '{}' "
            "FROM generate_series(1, $2) g",
            "40 days",
            5_000,
        )
        await admin.execute(
            "INSERT INTO loom.knowledge_jobs (org, namespace, ingestion_id, source_uri, state, "
            "next_attempt_at, created_at, updated_at, user_id, version, row) SELECT 'o', 'n', "
            "'live' || g, 's://a', 'done', now(), now(), now() - interval '1 day', '-', 1, '{}' "
            "FROM generate_series(1, 50) g"
        )
        # Two copies of each pass at once, as a lease handover can run them: a deadlock
        # or a lock wait past the statement timeout fails a pass.
        runs = await asyncio.gather(
            _pass(memory_worker),
            _pass(memory_worker),
            _pass(knowledge_worker),
            _pass(knowledge_worker),
        )
        deleted = sum(r.deleted["expired_keys"] for r, _ in runs[:2])
        jobs = sum(r.deleted["expired_jobs"] for r, _ in runs[2:])
        # Each copy deleted rows, so neither swept the whole table alone.
        assert all(r.deleted["expired_keys"] for r, _ in runs[:2])
        assert all(r.deleted["expired_jobs"] for r, _ in runs[2:])
        rest, cursor = await _until_idle(memory_worker, runs[0][1].cursor)
        more, _ = await _until_idle(knowledge_worker, runs[2][1].cursor)
        assert deleted + rest["expired_keys"] == 20_000
        assert jobs + more["expired_jobs"] == 5_000
        assert await admin.fetchval("SELECT count(*) FROM loom.idempotency") == 100
        assert await admin.fetchval("SELECT count(*) FROM loom.knowledge_jobs") == 50

        # A row another transaction holds is skipped, and the cursor passes it.
        await admin.execute(_KEYS, "y", "1 day", 1_000)
        locker = await asyncpg.connect(dsn)
        try:
            await locker.execute("BEGIN")
            await locker.execute(
                "SELECT 1 FROM loom.idempotency WHERE key_hash = 'y500' FOR UPDATE"
            )
            run, ctx = await _pass(memory_worker, cursor)
            assert run.deleted["expired_keys"] == 999
        finally:
            await locker.close()
        run, ctx = await _pass(memory_worker, ctx.cursor)
        assert run.deleted["expired_keys"] == 0  # from the cursor, past the row
        state = json.loads(ctx.cursor)
        state["expired_keys"][2] = int(time.time()) - 3600  # a rescan is due
        run, ctx = await _pass(memory_worker, json.dumps(state))
        assert run.deleted["expired_keys"] == 1
        assert await admin.fetchval("SELECT count(*) FROM loom.idempotency") == 100


@contextlib.asynccontextmanager
async def _role_without_stats(admin: Any, dsn: str) -> AsyncIterator[Any]:
    import asyncpg

    name = f"sweep_reader_{uuid.uuid4().hex[:8]}"
    await admin.execute(f"CREATE ROLE {name} LOGIN PASSWORD 'pw'")
    parts = urlsplit(dsn)
    url = urlunsplit(parts._replace(netloc=f"{name}:pw@{parts.hostname}:{parts.port}"))
    conn = await asyncpg.connect(url)
    try:
        assert not await conn.fetchval("SELECT pg_has_role('pg_read_all_stats', 'USAGE')")
        yield conn
    finally:
        await conn.close()
        await admin.execute(f"DROP ROLE {name}")


async def test_the_horizon_read_needs_no_grant_and_leaves_a_running_vacuum_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncpg

    async with _authority(monkeypatch) as (dsn, admin):
        await admin.execute(_KEYS, "x", "2 days", 50_000)
        async with _role_without_stats(admin, dsn) as reader:
            # Nothing holds the horizon.
            assert (await reader.fetchrow(pg._DATABASE_STATS))["backend"] == 0
            vacuum = await asyncpg.connect(dsn)
            try:
                await admin.execute("DELETE FROM loom.idempotency")
                await vacuum.execute("SET vacuum_cost_delay = 100")
                await vacuum.execute("SET vacuum_cost_limit = 1")
                running = asyncio.create_task(vacuum.execute("VACUUM loom.idempotency"))
                for _ in range(100):
                    if await reader.fetchval("SELECT count(*) FROM pg_stat_progress_vacuum"):
                        break
                    await asyncio.sleep(0.05)
                xmin = await reader.fetchval(
                    "SELECT count(*) FROM pg_stat_activity WHERE backend_xmin IS NOT NULL "
                    "AND pid IN (SELECT pid FROM pg_stat_progress_vacuum)"
                )
                assert xmin == 1  # the vacuum shows a backend_xmin
                assert (await reader.fetchrow(pg._DATABASE_STATS))["backend"] == 0
                holder = await _hold_horizon(dsn)
                try:
                    await admin.fetchval("SELECT txid_current()")
                    await admin.fetchval("SELECT txid_current()")
                    held = (await reader.fetchrow(pg._DATABASE_STATS))["backend"]
                    assert held >= 2  # another role's snapshot, seen without the grant
                finally:
                    await holder.close()
                running.cancel()
                with contextlib.suppress(asyncio.CancelledError, asyncpg.PostgresError):
                    await running
            finally:
                vacuum.terminate()


async def test_the_statistics_read_against_a_real_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.observability import pg_pipeline

    async with _authority(monkeypatch) as (_, admin):
        await admin.execute(_KEYS, "x", "2 days", 1_000)
        await admin.execute("VACUUM ANALYZE loom.idempotency")
        await admin.execute("DELETE FROM loom.idempotency WHERE key_hash LIKE 'x1%'")
        (row,) = await pg.table_stats(["idempotency"])
        stats = pg_pipeline.table_stats_from(row)
        assert row["reltuples"] == 1_000
        assert stats.dead_tuple_ratio == stats.dead_tuples / 1_000
        assert stats.vacuum_age_s is not None and stats.xid_age > 0
        db = pg_pipeline.database_stats_from(await pg.database_stats())
        assert db.xid_age > 0 and db.mxid_age >= 0
        assert set(db.oldest_xmin_age) == {"backend", "replication_slot", "prepared_xact"}


async def _reloptions(admin: Any, table: str, *, toast: bool = False) -> set[str]:
    oid = "c.reltoastrelid" if toast else "c.oid"
    got = await admin.fetchval(
        f"SELECT t.reloptions FROM pg_class c JOIN pg_class t ON t.oid = {oid} "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = 'loom' AND c.relname = $1",
        table,
    )
    return set(got or [])


async def test_the_swept_tables_vacuum_as_queues_with_no_cost_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = {"autovacuum_vacuum_scale_factor=0", "autovacuum_vacuum_threshold=1000"}
    async with _authority(monkeypatch) as (_, admin):
        for table in ("idempotency", "erased_memories", "erased_documents", "audit_outbox"):
            assert queue <= await _reloptions(admin, table), table
        assert await _reloptions(admin, "idempotency") == queue | {"fillfactor=90"}
        assert await _reloptions(admin, "idempotency", toast=True) == queue
        assert await _reloptions(admin, "knowledge_jobs") == queue | {"fillfactor=80"}
        for table in ("idempotency", "erased_memories", "erased_documents", "audit_outbox"):
            for toast in (False, True):
                options = " ".join(await _reloptions(admin, table, toast=toast))
                assert "cost_limit" not in options and "cost_delay" not in options


async def test_a_migrate_behind_a_vacuums_lock_fails_at_that_file_and_resumes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import asyncpg

    from tests.integration._pg_database import create_database, drop_database

    admin_dsn = os.environ.get("LOOM_PG_DSN") or pytest.skip("LOOM_PG_DSN not set")
    name, dsn = await create_database(admin_dsn)
    try:

        @contextlib.asynccontextmanager
        async def _connect() -> AsyncIterator[Any]:
            conn = await asyncpg.connect(dsn)
            try:
                yield conn
            finally:
                await conn.close()

        files = pg_migrate.migration_files()
        before = tmp_path / "before"
        before.mkdir()
        for f in files:
            if f.name < "023":
                shutil.copy(f, before / f.name)
        await pg_migrate.migrate(before, connect=_connect)

        async def no_sleep(_s: float) -> None:
            return None

        monkeypatch.setattr(pg, "sleep", no_sleep)
        lock = await asyncpg.connect(dsn)
        try:
            await lock.execute("BEGIN")
            await lock.execute("LOCK TABLE loom.idempotency IN SHARE UPDATE EXCLUSIVE MODE")
            reader = await asyncpg.connect(dsn)
            try:
                with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
                    migrating = asyncio.create_task(pg_migrate.migrate(connect=_connect))
                    # Requests read and write the table meanwhile.
                    await reader.execute(_KEYS, "r", "-1 day", 1)
                    assert await reader.fetchval("SELECT count(*) FROM loom.idempotency") == 1
                    await migrating
            finally:
                await reader.close()
            applied = {
                r["filename"] for r in await lock.fetch("SELECT filename FROM loom.pg_migrations")
            }
            assert {
                "023_audit_outbox_vacuum.sql",
                "024_erased_documents_vacuum.sql",
                "025_erased_memories_vacuum.sql",
            } <= applied
            assert "026_idempotency_vacuum.sql" not in applied
        finally:
            await lock.close()
        # The next run starts at the migration that waited; later ones follow it.
        assert (await pg_migrate.migrate(connect=_connect))[0] == "026_idempotency_vacuum.sql"
    finally:
        await drop_database(admin_dsn, name)
