"""The memory journal's hourly partitions (`loom.memory_journal`; storage-authority.md,
"The journal and the vector stage"): which exist, the DDL that adds one, and the steps that
drop one past the journal's horizon.

A partition is created as a table of its own and attached in the same transaction:
`ATTACH PARTITION` takes a lock on the journal that no read or write waits on, where
`CREATE TABLE ... PARTITION OF` would take one that every statement on the journal queues
behind while it waits. The journal's indexes and a cell's org triggers reach the new
partition with the attach. A partition leaves by `DETACH PARTITION ... CONCURRENTLY` for
the same reason, then `DROP TABLE`.

No foreign key points at the journal, so nothing in Postgres stops a drop while a delivery
still points into the partition. Every statement that writes a delivery points it at a
journal row written in its own transaction (a commit, the carry-forward here), and a
delivery's unconfirmed marker names the revision of the row its delivery points at, so once
a partition's hour is past the horizon nothing new points into it. The drop carries
forward what still does, a marker's revision included, then checks that nothing does
before it detaches. The drop also carries forward each row stamped delivered late within
the horizon, which a republication after a ClickHouse restore reads by its stamp
(`restore_backlog`)."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

from server.core import pg, unconfirmed
from server.memory.store.pg_memory import JOURNAL_COLUMNS

log = logging.getLogger(__name__)

# How far ahead of the current hour the partitions exist, so a refused DDL has two days of
# retries before a commit finds no partition for its hour.
AHEAD = timedelta(hours=48)
# How long a partition's DDL waits for a lock before it is refused and left to the next
# pass: what a commit queued behind it could wait at most.
LOCK_TIMEOUT = "100ms"

_PREFIX = "memory_journal_"
_TABLES = (
    "SELECT now() AS now, "
    "ARRAY(SELECT relname::text FROM pg_class WHERE relnamespace = 'loom'::regnamespace "
    "AND relkind = 'r' AND relname ~ '^memory_journal_[0-9]{10}$') AS tables, "
    "ARRAY(SELECT c.relname::text FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
    "WHERE i.inhparent = 'loom.memory_journal'::regclass AND NOT i.inhdetachpending) "
    "AS attached"
)
# One table's state: NULL when it does not exist, else 'attached', 'pending' (a detach
# stopped after its first transaction) or 'detached'.
_STATE = (
    "SELECT CASE WHEN i.inhrelid IS NULL THEN 'detached' "
    "WHEN i.inhdetachpending THEN 'pending' ELSE 'attached' END "
    "FROM pg_class c LEFT JOIN pg_inherits i ON i.inhrelid = c.oid "
    "AND i.inhparent = 'loom.memory_journal'::regclass WHERE c.oid = to_regclass($1)"
)
# The partition whose detach stopped after its first transaction, if any: Postgres keeps
# at most one pending per table and refuses to begin another detach until it is finished.
_PENDING = (
    "SELECT c.relname::text FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
    "WHERE i.inhparent = 'loom.memory_journal'::regclass AND i.inhdetachpending"
)
# Serializes two passes that overlap (a lease handover): the second finds the partition.
_PARTITION_LOCK = "SELECT pg_advisory_xact_lock(hashtextextended('loom.memory_journal', 0))"
# The same lock for the drops, held by their session, which a detach needs outside a
# transaction.
_DROP_LOCK = "SELECT pg_try_advisory_lock(hashtextextended('loom.memory_journal', 0))"


class Partitions(NamedTuple):
    # The Postgres clock, which stamps commits.
    now: datetime
    # Every table named as a partition, attached or not.
    tables: set[str]
    # The partitions attached, a detach under way left out.
    attached: set[str]


def partition_name(hour: datetime) -> str:
    """The partition holding the commits of `hour` (UTC): memory_journal_YYYYMMDDHH."""
    return f"{_PREFIX}{hour.astimezone(UTC):%Y%m%d%H}"


def hour_of(name: str) -> datetime:
    """The hour whose commits the partition `name` holds."""
    return datetime.strptime(name.removeprefix(_PREFIX), "%Y%m%d%H").replace(tzinfo=UTC)


def hours_ahead(now: datetime) -> list[datetime]:
    """The hours whose partitions should exist at `now`: the current one through AHEAD."""
    first = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    return [first + timedelta(hours=h) for h in range(int(AHEAD / timedelta(hours=1)) + 1)]


def behind(now: datetime, tables: set[str], keep: timedelta) -> list[str]:
    """The tables of `tables` whose hour ended `keep` or more before `now`, oldest first.
    `keep` is an hour at least: a commit stamps the start of its transaction, so none still
    open writes an hour that ended that long ago."""
    cutoff = now - keep - timedelta(hours=1)
    return sorted(name for name in tables if hour_of(name) <= cutoff)


def ahead(now: datetime, attached: set[str]) -> timedelta:
    """From `now` to the start of the first hour, from the current one on, with no
    partition in `attached`: how long until a commit finds none for its hour."""
    hour = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    while partition_name(hour) in attached:
        hour += timedelta(hours=1)
    return hour - now


def oldest_end(tables: set[str]) -> datetime | None:
    """When the hour of the oldest of `tables` ended; None for none."""
    if not tables:
        return None
    return min(hour_of(name) for name in tables) + timedelta(hours=1)


async def existing() -> Partitions:
    """The Postgres clock and the journal's tables."""
    row = await pg.fetchrow(_TABLES)
    return Partitions(row["now"], set(row["tables"]), set(row["attached"]))


def _attach(name: str) -> str:
    start = hour_of(name)
    return (
        f"ALTER TABLE loom.memory_journal ATTACH PARTITION loom.{name} "
        f"FOR VALUES FROM ('{start.isoformat()}') "
        f"TO ('{(start + timedelta(hours=1)).isoformat()}')"
    )


def _detach(name: str, how: str) -> str:
    return f"ALTER TABLE loom.memory_journal DETACH PARTITION loom.{name} {how}"


async def add_partition(hour: datetime) -> bool:
    """Create and attach the partition of `hour` unless it is attached; a table of its
    name left out of the journal is attached as it is. False when a lock it needs was not
    taken within LOCK_TIMEOUT."""
    import asyncpg

    name = partition_name(hour)
    try:
        async with pg.connection() as conn, conn.transaction():
            await conn.execute(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'")
            await conn.execute(_PARTITION_LOCK)
            state = await conn.fetchval(_STATE, f"loom.{name}")
            if state == "attached":
                return True
            if state == "pending":
                await conn.execute(_detach(name, "FINALIZE"))
            elif state is None:
                # No insert-triggered vacuum: a partition is written once and dropped
                # whole, so it would only set a visibility map nothing reads.
                await conn.execute(
                    f"CREATE TABLE loom.{name} (LIKE loom.memory_journal INCLUDING DEFAULTS) "
                    "WITH (autovacuum_vacuum_insert_threshold = -1)"
                )
            await conn.execute(_attach(name))
    except asyncpg.exceptions.LockNotAvailableError:
        return False
    return True


async def add_due(found: Partitions, added: set[str]) -> str:
    """Add the partitions from the current hour through AHEAD that `found` lacks, in hour
    order, each into `added` once made: the first a lock refused ('' for none), where it
    stopped."""
    for hour in hours_ahead(found.now):
        name = partition_name(hour)
        if name in found.attached:
            continue
        if not await add_partition(hour):
            return name
        added.add(name)
    return ""


async def prepare() -> None:
    """Add the partitions a commit needs before this process's first one, whether or not
    a partition worker runs: what a server's boot does. Raises when the current hour's
    partition is still missing, since every commit would fail. Nothing before the
    journal's migration."""
    if not await pg.fetchval("SELECT to_regclass('loom.memory_journal') IS NOT NULL"):
        return
    found = await existing()
    refused = await add_due(found, set())
    if refused == partition_name(found.now):
        raise RuntimeError(f"journal partition {refused}: a lock was not taken")


# The deliveries pointing into the hour $1 to $2: those a drop carries forward, and must
# find none of once it has.
_POINTING = "loom.memory_deliveries d WHERE d.committed_at >= $1 AND d.committed_at < $2"
# The carry-forward's first statement: those deliveries locked in a commit's order (by seq).
# A redaction holding one is waited out here, so the copy, read by the next statement on a
# snapshot taken after that wait, holds the scrubbed text.
_LOCK_POINTING = f"SELECT 1 FROM {_POINTING} ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d"


# A copy's columns: a journal row's, its late stamp kept, committed at this statement's
# time.
_COPIED_COLUMNS = f"{JOURNAL_COLUMNS}, delivered_at"
_COPIED = ", ".join(
    "now()" if col == "committed_at" else f"j.{col}" for col in _COPIED_COLUMNS.split(", ")
)


def _marked(name: str) -> str:
    """The newest row in partition `name` of each seq an unconfirmed marker names, when no
    hour from the partition's end ($2) on holds a copy of it: the journal keeps a marker's
    revision while the marker lasts, so a drop carries the row forward and keeps a
    partition that still holds the only one."""
    return (
        f"SELECT DISTINCT ON (j.org, j.namespace, j.seq) j.* FROM loom.{name} j "
        f"WHERE EXISTS (SELECT 1 FROM {unconfirmed.TABLE} u "
        "WHERE (u.org, u.namespace, u.seq) = (j.org, j.namespace, j.seq)) "
        "AND NOT EXISTS (SELECT 1 FROM loom.memory_journal x "
        "WHERE (x.org, x.namespace, x.seq) = (j.org, j.namespace, j.seq) "
        "AND x.committed_at >= $2) ORDER BY j.org, j.namespace, j.seq, j.committed_at DESC"
    )


def _carry_forward(name: str) -> str:
    """Copy the rows of partition `name` that a delivery points at into the current hour
    and point the deliveries at the copies, which `_LOCK_POINTING` locked; and copy there
    the marked revisions the partition alone holds (`_marked`). The rows are read from the
    partition's own table, each copy with its late stamp."""
    return (
        f"WITH owed AS (SELECT d.org, d.namespace, d.seq, d.committed_at FROM {_POINTING}), "
        f"copied AS (INSERT INTO loom.memory_journal ({_COPIED_COLUMNS}) SELECT {_COPIED} "
        f"FROM loom.{name} j JOIN owed o ON (j.org, j.namespace, j.seq, j.committed_at) "
        f"= (o.org, o.namespace, o.seq, o.committed_at) UNION ALL SELECT {_COPIED} "
        f"FROM ({_marked(name)}) j ON CONFLICT DO NOTHING) "
        "UPDATE loom.memory_deliveries d SET committed_at = now() FROM owed o "
        "WHERE (d.org, d.namespace, d.seq) = (o.org, o.namespace, o.seq)"
    )


def _carry_late(name: str) -> str:
    """Copy the rows of partition `name` stamped delivered late within the horizon ($1)
    into the current hour, each with its stamp: a republication after a restore to a
    point the stamp follows finds the row by it (`restore_backlog`). A row with a copy in
    a later hour (from $2, the partition's end) is left: a pass that keeps the partition
    attached runs this again, and the carry-forward may have copied it already."""
    return (
        f"INSERT INTO loom.memory_journal ({_COPIED_COLUMNS}) SELECT {_COPIED} "
        f"FROM loom.{name} j WHERE j.delivered_at >= now() - $1::interval "
        "AND NOT EXISTS (SELECT 1 FROM loom.memory_journal c WHERE c.org = j.org "
        "AND c.namespace = j.namespace AND c.seq = j.seq AND c.committed_at >= $2) "
        "ON CONFLICT DO NOTHING"
    )


def _raise_floor(name: str) -> str:
    """Raise each namespace's floor (`loom.memory_journal_floor`) to the highest seq of
    partition `name`, and its latest commit time the journal may lack to the later of the
    hour's end ($1) and the horizon's start ($2 ago), where the late carry stopped: run
    before the rows leave, so a reader that no longer sees them sees the floor that says
    the journal may lack them (`pg_memory._GAP`, `lacks_through`)."""
    return (
        "INSERT INTO loom.memory_journal_floor AS f (org, namespace, through_seq, through_at) "
        "SELECT org, namespace, max(seq), GREATEST($1, now() - $2::interval) "
        f"FROM loom.{name} GROUP BY org, namespace "
        "ON CONFLICT (org, namespace) DO UPDATE "
        "SET through_seq = GREATEST(f.through_seq, EXCLUDED.through_seq), "
        "through_at = GREATEST(f.through_at, EXCLUDED.through_at)"
    )


async def lacks_through() -> datetime | None:
    """The latest commit time the journal may lack a revision of, over every namespace's
    floor (`memory_journal_floor.through_at`), or None when it lacks none."""
    value = await pg.fetchval("SELECT max(through_at) FROM loom.memory_journal_floor")
    return value if isinstance(value, datetime) else None


async def drop_past(names: Sequence[str], keep: timedelta) -> tuple[int, str]:
    """Drop, in order, each table of `names` (partitions past `keep`, the horizon),
    starting with the partition a detach left pending: how many it dropped, and the one
    whose lock was not taken within LOCK_TIMEOUT ("" for none), which ends the step. A
    partition a delivery still points at once its rows were carried forward, or that alone
    holds a marked revision, is kept, attached if it was not. Nothing is done while another
    session holds the drops."""
    import asyncpg

    dropped = 0
    async with pg.dedicated() as conn:
        # Each statement waits LOCK_TIMEOUT at most, the detach outside a transaction
        # included; the session closes with the step.
        await conn.execute(f"SET lock_timeout = '{LOCK_TIMEOUT}'")
        if not await conn.fetchval(_DROP_LOCK):
            return 0, ""
        # Postgres refuses a new detach while one is pending, so finish that one first. It
        # is behind even if `names` (read on an earlier clock) leaves it out: only this step
        # detaches, and only partitions behind.
        pending = await conn.fetchval(_PENDING)
        if pending:
            names = [pending, *(name for name in names if name != pending)]
        for name in names:
            try:
                dropped += await _drop(conn, name, keep)
            except asyncpg.exceptions.LockNotAvailableError:
                return dropped, name
    return dropped, ""


async def _drop(conn: Any, name: str, keep: timedelta) -> bool:
    state = await conn.fetchval(_STATE, f"loom.{name}")
    if state is None:
        return False
    start = hour_of(name)
    hour = (start, start + timedelta(hours=1))
    # A delivery pointing into it, or a marker naming a revision it alone holds.
    pointed = f"SELECT EXISTS (SELECT 1 FROM {_POINTING}) OR EXISTS ({_marked(name)})"
    if state == "attached":
        async with conn.transaction():
            await conn.execute(_LOCK_POINTING, *hour)
            await conn.execute(_carry_forward(name), *hour)
            await conn.execute(_carry_late(name), keep, hour[1])
        if await conn.fetchval(pointed, *hour):
            log.warning("journal partition %s: a delivery or a marker still needs it; kept", name)
            return False
        await conn.execute(_raise_floor(name), hour[1], keep)
        # Waits for every transaction that could still see the partition; a timeout in
        # that wait leaves it pending, finished below by the next pass.
        await conn.execute(_detach(name, "CONCURRENTLY"))
    async with conn.transaction():
        if state == "pending":
            await conn.execute(_detach(name, "FINALIZE"))
        if await conn.fetchval(pointed, *hour):
            # Pointed at before the detach finished: back in the journal.
            await conn.execute(_attach(name))
            return False
        await conn.execute(_raise_floor(name), hour[1], keep)
        await conn.execute(f"DROP TABLE loom.{name}")
    return True


async def trim_redactions(keep: timedelta) -> int:
    """Delete the redaction rows older than `keep`, the journal's horizon: ClickHouse's
    history holds those redactions by then. How many it deleted."""
    done = await pg.execute(
        "DELETE FROM loom.memory_redactions WHERE redacted_at < now() - $1::interval", keep
    )
    return int(done.split()[-1])
