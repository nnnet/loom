"""The memory journal's partition worker on a Postgres database of the test's own
(LOOM_PG_DSN; server/memory/workers/pg_journal_partitions.py): the partitions 48 hours
ahead with the journal's keys and settings, a partition added beside an open write, one
refused while the journal's lock is held and added by the next pass, a table left out of
the journal attached again, the partitions past the horizon dropped beside an open read
with each namespace's floor raised, a delivery's row carried forward before its partition
is dropped, a marked revision carried forward, a row delivered late carried forward with
its stamp, the lost-version rule across a key's memories, a pending detach finished before
an older partition's, and two passes at once."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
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
        # An hour of horizon: a partition two hours old is past it.
        monkeypatch.setattr(pg_journal_partitions, "keep", lambda: timedelta(hours=1))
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


async def _row(conn: Any, committed_at: str, seq: int = 1) -> None:
    await conn.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        f"payload) VALUES ('o', 'n', {seq}, " + committed_at + ", 'u', 'a', '-', 'k', "
        "gen_random_uuid(), 1, '', 't', 'asserted', '{}')"
    )


async def _floor(conn: Any) -> int | None:
    return await conn.fetchval(
        "SELECT through_seq FROM loom.memory_journal_floor WHERE org = 'o' AND namespace = 'n'"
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


async def test_a_pass_keeps_48_hours_ahead_and_drops_the_partitions_past_the_horizon(
    conn: Any,
) -> None:
    empty, _ = await _past(conn, 72)
    written, at = await _past(conn, 71)
    await _row(conn, f"'{at.isoformat()}'", seq=7)
    last_hour, _ = await _past(conn, 1)  # inside the horizon: kept
    assert await pg_journal_partitions.run_pass() == {"added": 49, "dropped": 2, "refused": 0}
    now = await conn.fetchval("SELECT now()")
    found = await _partitions(conn)
    wanted = {pg_journal.partition_name(h) for h in pg_journal.hours_ahead(now)}
    assert set(found) == wanted | {last_hour}
    for name in (empty, written):
        assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{name}") is None
    # The journal may lack every seq the dropped partition held.
    assert await _floor(conn) == 7
    for name in wanted:
        assert found[name] == ["autovacuum_vacuum_insert_threshold=-1"], name
    # The journal's keys reach each partition with the attach.
    first = pg_journal.partition_name(now)
    indexes = await conn.fetch(
        "SELECT pg_get_indexdef(indexrelid) AS d FROM pg_index WHERE indrelid = $1::regclass",
        f"loom.{first}",
    )
    columns = sorted(d["d"].split(" USING btree ")[1] for d in indexes)
    assert columns == [
        "(delivered_at) WHERE (delivered_at IS NOT NULL)",
        "(org, memory_id)",
        "(org, namespace, seq, committed_at)",
        "(org, user_id)",
    ]
    await _row(conn, "now()")
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_journal") == 1
    # Caught up: the next pass adds and drops nothing.
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 0}
    assert set(await _partitions(conn)) == wanted | {last_hour}


async def test_a_row_a_delivery_points_at_is_carried_forward_before_its_partition_drops(
    conn: Any,
) -> None:
    """A delivery still owed when its commit's partition passes the horizon points at a
    copy of its row in the current hour, and the partition is dropped."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    old, at = await _past(conn, 3)
    await _row(conn, f"'{at.isoformat()}'", seq=4)
    await conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) VALUES ('o', 'n', 4, 'u', "
        "gen_random_uuid(), 1, '', 't', 'asserted', '{}', '{}')"
    )
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        "committed_at) VALUES ('o', 'n', 4, 1, now() + interval '1 hour', $1)",
        at,
    )
    before = await conn.fetchrow("SELECT * FROM loom.memory_journal WHERE seq = 4")
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 1, "refused": 0}
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{old}") is None
    pointed = await conn.fetchval(
        "SELECT committed_at FROM loom.memory_deliveries WHERE (org, namespace, seq) = "
        "('o', 'n', 4)"
    )
    now = await conn.fetchval("SELECT now()")
    assert now - pointed < timedelta(minutes=5)
    after = await conn.fetchrow(
        "SELECT * FROM loom.memory_journal WHERE (org, namespace, seq, committed_at) = "
        "('o', 'n', 4, $1)",
        pointed,
    )
    assert after is not None
    assert {k: v for k, v in after.items() if k != "committed_at"} == {
        k: v for k, v in before.items() if k != "committed_at"
    }
    assert await _floor(conn) == 4


async def test_a_marked_revision_the_partition_alone_holds_is_carried_forward(
    conn: Any,
) -> None:
    """An unconfirmed marker outlasting its delivery keeps its revision in the journal: the
    drop copies the partition's newest row of the marked seq into the current hour, once,
    and leaves a marked seq a later hour already holds and an unmarked one."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    old, at = await _past(conn, 3)
    for seq in (4, 5, 6):
        await _row(conn, f"'{at.isoformat()}'", seq=seq)
    await _row(conn, f"'{(at + timedelta(minutes=5)).isoformat()}'", seq=4)
    await _row(conn, "now()", seq=5)  # a copy a hold made
    for seq in (4, 5):
        await conn.execute(
            "INSERT INTO loom.memory_unconfirmed (org, namespace, tbl, witness, version, seq) "
            """VALUES ('o', 'n', 'memory', '["a", "u", "-", "k"]', 1, $1)""",
            seq,
        )
    newest = await conn.fetchval(
        "SELECT memory_id FROM loom.memory_journal WHERE seq = 4 ORDER BY committed_at DESC"
    )
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 1, "refused": 0}
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{old}") is None
    left = await conn.fetch("SELECT seq, memory_id FROM loom.memory_journal ORDER BY seq")
    assert [(r["seq"], r["memory_id"]) for r in left if r["seq"] == 4] == [(4, newest)]
    assert [r["seq"] for r in left] == [4, 5]
    assert await _floor(conn) == 6


async def test_a_carry_forward_behind_a_redaction_copies_the_row_it_scrubbed(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction holds an owed delivery's lock while it scrubs the delivery's journal
    row. The carry-forward waits for that lock, then copies the row as the redaction left
    it: the delivery points at a scrubbed copy, never at one holding the old text."""
    import asyncpg

    monkeypatch.setattr(pg_journal, "LOCK_TIMEOUT", "10s")
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    _, at = await _past(conn, 3)
    await _row(conn, f"'{at.isoformat()}'", seq=4)
    await conn.execute(
        """UPDATE loom.memory_journal SET payload = '{"row": {"value": "the secret"}}'"""
    )
    await conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) VALUES ('o', 'n', 4, 'u', "
        "gen_random_uuid(), 1, '', 't', 'asserted', '{}', '{}')"
    )
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        "committed_at) VALUES ('o', 'n', 4, 1, now() + interval '1 hour', $1)",
        at,
    )
    redaction = await asyncpg.connect(settings.pg_dsn)
    try:
        scrub = redaction.transaction()
        await scrub.start()
        await redaction.execute(
            "SELECT 1 FROM loom.memory_deliveries WHERE (org, namespace, seq) = ('o', 'n', 4) "
            "FOR UPDATE"
        )
        await redaction.execute(
            """UPDATE loom.memory_journal SET payload = '{"row": {"value": "[redacted]"}}' """
            "WHERE seq = 4"
        )
        drop = asyncio.create_task(pg_journal_partitions.run_pass())
        while not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
            "AND wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE OF d%')"
        ):
            assert not drop.done(), drop.result()
            await asyncio.sleep(0.01)
        await scrub.commit()
        assert (await drop)["dropped"] == 1
    finally:
        await redaction.close()
    copies = await conn.fetch(
        "SELECT j.payload->'row'->>'value' AS value FROM loom.memory_journal j "
        "JOIN loom.memory_deliveries d ON (d.org, d.namespace, d.seq, d.committed_at) "
        "= (j.org, j.namespace, j.seq, j.committed_at)"
    )
    assert [c["value"] for c in copies] == ["[redacted]"]


async def test_a_redaction_behind_a_carry_forward_fences_the_delivery_it_moved(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction of a row waits for the lock of its owed delivery while a carry-forward
    points that delivery at a copy of the row. Once the carry-forward commits, the
    redaction still finds the delivery by its seq: it fences it, so a send of the old text
    in flight is waited out, and scrubs the copy too."""
    import asyncpg

    from server.memory.domain.redaction_lineage import REDACTED_VALUE
    from server.memory.store import pg_memory

    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 10_000)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    hour = (at - timedelta(minutes=30), at + timedelta(minutes=30))
    memory_id = uuid.uuid4()
    await conn.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        "payload) VALUES ('o', 'n', 4, $1, 'u', 'a', '-', 'k', $2, 1, '', 't', 'asserted', "
        """'{"row": {"value": "the secret", "memory_type": "semantic"}}')""",
        at,
        memory_id,
    )
    await conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) VALUES ('o', 'n', 4, 'u', $1, 1, "
        "'', 't', 'asserted', '{}', '{}')",
        memory_id,
    )
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        "committed_at) VALUES ('o', 'n', 4, 1, now() + interval '1 hour', $1)",
        at,
    )
    carry = await asyncpg.connect(settings.pg_dsn)
    try:
        moving = carry.transaction()
        await moving.start()
        await carry.execute(pg_journal._LOCK_POINTING, *hour)
        await carry.execute(pg_journal._carry_forward(name), *hour)
        redacting = asyncio.create_task(
            pg_memory.redact(
                ("o", "n", "a", "u", "-", "k"),
                str(memory_id),
                1,
                when=datetime(2030, 1, 1),
                reason_blob="",
                head=None,
                delivered=[],
                profiles=[],
            )
        )
        while not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
            "AND wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE OF d%')"
        ):
            assert not redacting.done(), redacting.result()
            await asyncio.sleep(0.01)
        await moving.commit()
        leases, _ = await redacting
    finally:
        await carry.close()
    assert len(leases) == 1 and leases[0] > 0
    assert await conn.fetchval("SELECT lease_token FROM loom.memory_deliveries") == 2
    rows = await conn.fetch(
        "SELECT payload->'row'->>'value' AS value FROM loom.memory_journal WHERE seq = 4"
    )
    assert [r["value"] for r in rows] == [REDACTED_VALUE] * 2


async def test_a_version_the_journal_lacks_is_dropped_only_below_the_floors_revisions(
    conn: Any,
) -> None:
    """Of a key's versions ClickHouse holds, one the journal lacks is one a drop took when
    it is at or below the key's head and below the memory's lowest revision under the key
    above the namespace's floor: history lists it and a rollback serves ClickHouse's row.
    One above either is a commit a failover lost: neither lists or serves it."""
    from server.memory.store import pg_memory

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    memory_id = uuid.uuid4()
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": "k",
        "memory_type": "semantic",
        "value": '"from ClickHouse"',
        "confidence": 1.0,
        "pinned": False,
        "created_at": datetime(2026, 1, 1),
        "memory_id": str(memory_id),
    }
    await conn.execute(
        "INSERT INTO loom.memory_journal_floor (org, namespace, through_seq) VALUES ('o', 'n', 20)"
    )
    # The journal holds version 3 (above the floor) and 5, the head; 1 left with a drop.
    for seq, version in ((30, 3), (50, 5)):
        stored = {**row, "version": version, "value": '"from the journal"'}
        await conn.execute(
            "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, "
            "agent, session_id, memory_key, memory_id, version, content_sha256, actor, "
            "source_class, payload) VALUES ('o', 'n', $1, now(), 'u', 'a', '-', 'k', $2, $3, "
            "'', 't', 'asserted', $4::jsonb)",
            seq,
            memory_id,
            version,
            json.dumps({"row": pg_memory.slim_row(pg_memory.encode_row(stored))}, default=str),
        )
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ('o', 'n', 'a', 'u', '-', 'k', $1, 5, 50, '', '{}')",
        memory_id,
    )
    versions = [(str(memory_id), "a", "u", "-", v) for v in (1, 3, 4, 5, 6)]
    held = await pg_memory.held_revisions("o", "n", "k", versions)
    assert held == {(str(memory_id), 1), (str(memory_id), 3), (str(memory_id), 5)}

    read = [pg_memory._hydrate({**row, "version": v}) for v in (1, 3, 4)]
    served = await pg_memory.revisions_at("o", "n", read)
    assert sorted(served) == [(str(memory_id), 1), (str(memory_id), 3)]
    assert served[(str(memory_id), 1)].value == "from ClickHouse"
    assert served[(str(memory_id), 3)].value == "from the journal"


async def test_a_lost_version_of_a_key_written_over_a_deleted_memory_is_lost(
    conn: Any,
) -> None:
    """A key's versions rise across its memories: memory A's revisions above the floor
    prove that B's version 3, committed after them and missing from the journal, is a
    commit a failover lost, though B has no revision in the journal, when the history page
    or the rollback's read lists A's versions too."""
    from server.memory.store import pg_memory

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    a, b, c = (uuid.uuid4() for _ in range(3))
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": "k",
        "memory_type": "semantic",
        "value": '"from ClickHouse"',
        "confidence": 1.0,
        "pinned": False,
        "created_at": datetime(2026, 1, 1),
    }
    await conn.execute(
        "INSERT INTO loom.memory_journal_floor (org, namespace, through_seq) VALUES ('o', 'n', 20)"
    )
    # A's version 1 and its delete, version 2, then C's version 5, the head.
    for seq, memory_id, version in ((30, a, 1), (31, a, 2), (50, c, 5)):
        stored = {**row, "memory_id": str(memory_id), "version": version}
        await conn.execute(
            "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, "
            "agent, session_id, memory_key, memory_id, version, content_sha256, actor, "
            "source_class, payload) VALUES ('o', 'n', $1, now(), 'u', 'a', '-', 'k', $2, $3, "
            "'', 't', 'asserted', $4::jsonb)",
            seq,
            memory_id,
            version,
            json.dumps({"row": pg_memory.slim_row(pg_memory.encode_row(stored))}, default=str),
        )
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ('o', 'n', 'a', 'u', '-', 'k', $1, 5, 50, '', '{}')",
        c,
    )
    page = [(str(m), "a", "u", "-", v) for m, v in ((c, 5), (b, 3), (a, 2), (a, 1))]
    held = await pg_memory.held_revisions("o", "n", "k", page)
    assert held == {(str(a), 1), (str(a), 2), (str(c), 5)}

    read = [
        pg_memory._hydrate({**row, "memory_id": str(m), "version": v}) for m, v in ((a, 1), (b, 3))
    ]
    served = await pg_memory.revisions_at("o", "n", read)
    assert sorted(served) == [(str(a), 1)]


async def test_a_row_delivered_late_within_the_horizon_is_carried_forward_with_its_stamp(
    conn: Any,
) -> None:
    """A republication after a ClickHouse restore finds a row delivered late by its stamp:
    the drop of its commit's hour copies it into the current hour, stamp kept, while the
    stamp is within the horizon, and leaves a row stamped before it. The floor then holds
    the horizon's start at the drop, later than the dropped hour's end, as the latest
    commit time the journal may lack: a republication from before the row it left is not
    covered."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    old, at = await _past(conn, 3)
    await _row(conn, f"'{at.isoformat()}'", seq=5)
    await _row(conn, f"'{at.isoformat()}'", seq=6)
    for seq, ago in ((5, "10 minutes"), (6, "2 hours")):
        await conn.execute(
            f"UPDATE loom.memory_journal SET delivered_at = now() - interval '{ago}' "
            "WHERE seq = $1",
            seq,
        )
    stamped = await conn.fetchval("SELECT delivered_at FROM loom.memory_journal WHERE seq = 5")
    left = await conn.fetchval("SELECT delivered_at FROM loom.memory_journal WHERE seq = 6")
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 1, "refused": 0}
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{old}") is None
    rows = await conn.fetch("SELECT seq, committed_at, delivered_at FROM loom.memory_journal")
    assert [(r["seq"], r["delivered_at"]) for r in rows] == [(5, stamped)]
    now = await conn.fetchval("SELECT now()")
    assert now - rows[0]["committed_at"] < timedelta(minutes=5)
    lacks = await pg_journal.lacks_through()
    assert lacks is not None
    assert at.replace(minute=0) + timedelta(hours=1) < left < lacks <= now - timedelta(hours=1)
    assert await _floor(conn) == 6


async def test_the_late_carry_copies_a_row_once(conn: Any) -> None:
    """A pass that keeps the partition attached runs the late carry again: a row copied
    into a later hour is not copied twice."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    await _row(conn, f"'{at.isoformat()}'", seq=5)
    await conn.execute("UPDATE loom.memory_journal SET delivered_at = now() WHERE seq = 5")
    end = pg_journal.hour_of(name) + timedelta(hours=1)
    for _ in range(2):
        await conn.execute(pg_journal._carry_late(name), timedelta(hours=1), end)
    # The row and its one copy.
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_journal WHERE seq = 5") == 2


async def test_a_table_left_out_of_the_journal_is_attached_again(conn: Any) -> None:
    """An hour ahead whose table was detached gets it back; a past one is dropped."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    now = await conn.fetchval("SELECT now()")
    ahead = pg_journal.partition_name(now + timedelta(hours=5))
    written, at = await _past(conn, 30)
    await _row(conn, f"'{at.isoformat()}'")
    for name in (ahead, written):
        await conn.execute(f"ALTER TABLE loom.memory_journal DETACH PARTITION loom.{name}")
    assert await pg_journal_partitions.run_pass() == {"added": 1, "dropped": 1, "refused": 0}
    assert ahead in await _partitions(conn)
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{written}") is None
    assert await _floor(conn) == 1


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
    """Postgres keeps one detach pending per table: an older partition attached while a
    newer one is pending waits for that one to finish rather than failing every pass."""
    import asyncpg

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    newer, _ = await _past(conn, 4)
    reader = await asyncpg.connect(settings.pg_dsn)
    try:
        # A snapshot older than the detach, as a long erasure holds.
        tx = reader.transaction(isolation="repeatable_read")
        await tx.start()
        await reader.fetchval("SELECT count(*) FROM loom.memory_journal")
        assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 1}
        # Attached beside the open snapshot, which a CREATE TABLE ... PARTITION OF waits on.
        hour = pg_journal.hour_of(newer) - timedelta(hours=1)
        older = pg_journal.partition_name(hour)
        await conn.execute(
            f"CREATE TABLE loom.{older} (LIKE loom.memory_journal INCLUDING DEFAULTS)"
        )
        await conn.execute(
            f"ALTER TABLE loom.memory_journal ATTACH PARTITION loom.{older} FOR VALUES "
            f"FROM ('{hour.isoformat()}') TO ('{(hour + timedelta(hours=1)).isoformat()}')"
        )
        # The pending detach cannot finish while the snapshot is open, and the older
        # partition stays attached behind it.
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
