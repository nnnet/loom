"""The memory journal's partition worker on a Postgres database of the test's own
(LOOM_PG_DSN; server/memory/workers/pg_journal_partitions.py): the partitions 48 hours
ahead with the journal's keys and settings, a partition added beside an open write, one
refused while the journal's lock is held and added by the next pass, a table left out of
the journal attached again, the empty past partitions dropped beside an open read, a
pending detach finished before an older partition's, and two passes at once."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.core import pg
from server.memory.store import pg_journal
from server.memory.workers import pg_journal_partitions
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def conn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    import asyncpg

    async with own_database(journal=False) as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "cell", "")
        c = await asyncpg.connect(target)
        try:
            yield c
        finally:
            await c.close()
            await pg.close_pool()


async def _partitions(conn: Any) -> dict[str, list[str]]:
    rows = await conn.fetch(
        "SELECT c.relname, coalesce(c.reloptions, '{}') AS options FROM pg_inherits i "
        "JOIN pg_class c ON c.oid = i.inhrelid "
        "WHERE i.inhparent = 'loom.memory_journal'::regclass"
    )
    return {r["relname"]: list(r["options"]) for r in rows}


async def _row(conn: Any, committed_at: str) -> None:
    await conn.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        "payload) VALUES ('o', 'n', 1, " + committed_at + ", 'u', 'a', '-', 'k', "
        "gen_random_uuid(), 1, '', 't', 'asserted', '{}')"
    )


async def _past(conn: Any, hours_ago: int) -> tuple[str, datetime]:
    """A partition of the hour `hours_ago` hours before now: its name and a time in it."""
    hour = (await conn.fetchval("SELECT now()") - timedelta(hours=hours_ago)).replace(
        minute=0, second=0, microsecond=0
    )
    name = pg_journal.partition_name(hour)
    await conn.execute(
        f"CREATE TABLE loom.{name} PARTITION OF loom.memory_journal "
        f"FOR VALUES FROM ('{hour.isoformat()}') TO ('{(hour + timedelta(hours=1)).isoformat()}')"
    )
    return name, hour + timedelta(minutes=30)


async def test_a_pass_keeps_48_hours_ahead_and_drops_the_empty_past_partitions(
    conn: Any,
) -> None:
    empty, _ = await _past(conn, 72)
    written, at = await _past(conn, 71)
    await _row(conn, f"'{at.isoformat()}'")
    last_hour, _ = await _past(conn, 1)  # may still take a commit: kept
    assert await pg_journal_partitions.run_pass() == {"added": 49, "dropped": 1, "refused": 0}
    now = await conn.fetchval("SELECT now()")
    found = await _partitions(conn)
    wanted = {pg_journal.partition_name(h) for h in pg_journal.hours_ahead(now)}
    assert set(found) == wanted | {written, last_hour}
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{empty}") is None
    for name in wanted:
        assert found[name] == ["autovacuum_vacuum_insert_threshold=-1"], name
    # The journal's keys reach each partition with the attach.
    first = pg_journal.partition_name(now)
    indexes = await conn.fetch(
        "SELECT pg_get_indexdef(indexrelid) AS d FROM pg_index WHERE indrelid = $1::regclass",
        f"loom.{first}",
    )
    columns = sorted(d["d"].split(" USING btree ")[1] for d in indexes)
    assert columns == ["(org, memory_id)", "(org, namespace, seq, committed_at)", "(org, user_id)"]
    await _row(conn, "now()")
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_journal") == 2
    # Caught up: the next pass adds and drops nothing.
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 0}
    assert set(await _partitions(conn)) == wanted | {written, last_hour}


async def test_a_table_left_out_of_the_journal_is_attached_again(conn: Any) -> None:
    """An hour ahead whose table was detached gets it back; a past one holding a row is
    attached again rather than dropped."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    now = await conn.fetchval("SELECT now()")
    ahead = pg_journal.partition_name(now + timedelta(hours=5))
    written, at = await _past(conn, 30)
    await _row(conn, f"'{at.isoformat()}'")
    for name in (ahead, written):
        await conn.execute(f"ALTER TABLE loom.memory_journal DETACH PARTITION loom.{name}")
    assert await pg_journal_partitions.run_pass() == {"added": 1, "dropped": 0, "refused": 0}
    assert {ahead, written} <= set(await _partitions(conn))
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_journal") == 1


async def test_a_detach_waits_out_an_open_read_and_the_next_pass_drops_it(conn: Any) -> None:
    import asyncpg

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    empty, _ = await _past(conn, 3)
    reader = await asyncpg.connect(settings.pg_dsn)
    try:
        # A read of the journal began before the detach: its wait times out after its
        # first transaction, which leaves the detach pending.
        tx = reader.transaction()
        await tx.start()
        await reader.fetchval("SELECT count(*) FROM loom.memory_journal")
        assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 1}
        pending = await conn.fetchval(
            "SELECT inhdetachpending FROM pg_inherits WHERE inhrelid = $1::regclass",
            f"loom.{empty}",
        )
        assert pending is True
        await tx.rollback()
    finally:
        await reader.close()
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 1, "refused": 0}
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{empty}") is None


async def test_a_pending_detach_is_finished_before_an_older_partition_is_detached(
    conn: Any,
) -> None:
    """Postgres keeps one detach pending per table: an older partition emptied while a
    newer one is pending waits for that one to finish rather than failing every pass."""
    import asyncpg

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    older, at = await _past(conn, 5)
    await _row(conn, f"'{at.isoformat()}'")
    newer, _ = await _past(conn, 4)
    reader = await asyncpg.connect(settings.pg_dsn)
    try:
        # A snapshot older than the detach, as a long erasure holds.
        tx = reader.transaction(isolation="repeatable_read")
        await tx.start()
        await reader.fetchval("SELECT count(*) FROM loom.memory_journal")
        assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 1}
        await conn.execute(f"DELETE FROM loom.{older}")
        # The pending detach cannot finish while the snapshot is open, and the older
        # partition, empty now, stays attached behind it.
        assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 1}
        assert older in await _partitions(conn)
        await tx.rollback()
    finally:
        await reader.close()
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 2, "refused": 0}
    for name in (older, newer):
        assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{name}") is None


async def test_a_partition_is_added_beside_an_open_write_and_waits_out_a_held_lock(
    conn: Any,
) -> None:
    import asyncpg

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    now = await conn.fetchval("SELECT now()")
    last = pg_journal.partition_name(pg_journal.hours_ahead(now)[-1])
    await conn.execute(f"DROP TABLE loom.{last}")
    writer = await asyncpg.connect(settings.pg_dsn)
    try:
        # A write of the journal in flight: the attach does not wait for it.
        tx = writer.transaction()
        await tx.start()
        await _row(writer, "now()")
        started = time.monotonic()
        assert await pg_journal_partitions.run_pass() == {"added": 1, "dropped": 0, "refused": 0}
        assert time.monotonic() - started < 5
        await tx.rollback()
        await conn.execute(f"DROP TABLE loom.{last}")
        # A lock the attach conflicts with, held: refused, then added once it is gone.
        tx = writer.transaction()
        await tx.start()
        await writer.execute("LOCK TABLE loom.memory_journal IN SHARE UPDATE EXCLUSIVE MODE")
        assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 1}
        await tx.rollback()
    finally:
        await writer.close()
    assert last not in await _partitions(conn)
    assert await pg_journal_partitions.run_pass() == {"added": 1, "dropped": 0, "refused": 0}
    assert last in await _partitions(conn)


async def test_two_passes_at_once_leave_each_partition_once(conn: Any) -> None:
    """A lease handover can run two passes at once: neither fails, and the partitions are
    the ones a single pass makes."""
    empty = [(await _past(conn, hours))[0] for hours in (5, 4, 3)]
    await asyncio.gather(*(pg_journal_partitions.run_pass() for _ in range(2)))
    # What one pass refused while the other held the lock, the next pass takes.
    await pg_journal_partitions.run_pass()
    now = await conn.fetchval("SELECT now()")
    found = await _partitions(conn)
    assert len(found) == 49
    assert set(found) >= {pg_journal.partition_name(h) for h in pg_journal.hours_ahead(now)[:-1]}
    assert not set(empty) & set(found)
