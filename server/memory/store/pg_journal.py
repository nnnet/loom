"""The memory journal's hourly partitions (`loom.memory_journal`; storage-authority.md,
"The journal and the vector stage"): which exist, the DDL that adds one, and the DDL that
drops a past one holding no row.

A partition is created as a table of its own and attached in the same transaction:
`ATTACH PARTITION` takes a lock on the journal that no read or write waits on, where
`CREATE TABLE ... PARTITION OF` would take one that every statement on the journal queues
behind while it waits. The journal's indexes and a cell's org triggers reach the new
partition with the attach. A partition leaves by `DETACH PARTITION ... CONCURRENTLY` for
the same reason, then `DROP TABLE`."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

from server.core import pg

# How far ahead of the current hour the partitions exist, so a refused DDL has two days of
# retries before a commit finds no partition for its hour.
AHEAD = timedelta(hours=48)
# How long after its hour ends a partition holding no row is dropped. A commit stamps the
# start of its transaction, so none still open writes an hour that ended this long ago.
DROP_AFTER = timedelta(hours=1)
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


def behind(now: datetime, tables: set[str]) -> list[str]:
    """The tables of `tables` whose hour ended DROP_AFTER or more before `now`, oldest
    first."""
    cutoff = now - DROP_AFTER - timedelta(hours=1)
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


def missing(found: Partitions) -> list[datetime]:
    """The hours from the current one through AHEAD whose partitions `found` lacks, in
    order."""
    return [h for h in hours_ahead(found.now) if partition_name(h) not in found.attached]


async def add_due(hours: Sequence[datetime], added: set[str]) -> str:
    """Add the partitions of `hours` in order, each into `added` once made: the first a
    lock refused ('' for none), where it stopped."""
    for hour in hours:
        name = partition_name(hour)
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
    refused = await add_due(missing(found), set())
    if refused == partition_name(found.now):
        raise RuntimeError(f"journal partition {refused}: a lock was not taken")


async def drop_empty(names: Sequence[str]) -> tuple[int, str]:
    """Detach and drop, in order, each table of `names` that holds no row, starting with the
    partition a detach left pending: how many it dropped, and the one whose lock was not
    taken within LOCK_TIMEOUT ("" for none), which ends the step. A table holding a row is
    kept, attached if it was not. Nothing is done while another session holds the drops."""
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
                dropped += await _drop_if_empty(conn, name)
            except asyncpg.exceptions.LockNotAvailableError:
                return dropped, name
    return dropped, ""


async def _drop_if_empty(conn: Any, name: str) -> bool:
    state = await conn.fetchval(_STATE, f"loom.{name}")
    if state is None:
        return False
    if state == "attached":
        if await conn.fetchval(f"SELECT EXISTS (SELECT 1 FROM loom.{name})"):
            return False
        # Waits for every transaction that could still see the partition; a timeout in
        # that wait leaves it pending, finished below by the next pass.
        await conn.execute(_detach(name, "CONCURRENTLY"))
    async with conn.transaction():
        if state == "pending":
            await conn.execute(_detach(name, "FINALIZE"))
        if await conn.fetchval(f"SELECT EXISTS (SELECT 1 FROM loom.{name})"):
            # Written before the detach finished, or by an operator: back in the journal.
            await conn.execute(_attach(name))
            return False
        await conn.execute(f"DROP TABLE loom.{name}")
    return True
