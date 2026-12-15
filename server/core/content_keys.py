"""The content keys Postgres makes, and the boot's seal of the rows stored plain
(storage-authority.md, "Content keys").

Postgres alone makes a key: a writer inserts one, with `gen_random_bytes`, for each
content id it writes that has none, after it holds the locks that order its writes, and
reads the keys back in a second statement, which also sees a key another writer inserted
meanwhile. No process supplies a key's bytes or keeps them past its transaction, so no
stale copy can bring back a key an erasure deleted.

A build before content keys stored every row plain, and so does the copy of a ClickHouse
deployment into Postgres (`loom authority migrate`), while readers open sealed rows only.
A boot that finds no mark in `loom.content_seal` seals them before it serves, under a
session advisory lock so that processes booting together seal once: it walks each table
whose writer seals in key order, a page of rows a transaction, seals each plain row under
its content id's key, then rewrites the tables (`VACUUM FULL`), so that no plain copy an
update left in a freed page stays, and sets the mark. The rewrite keeps a dead row version
that a snapshot older than the seal can still see, so before it the boot waits until no
session, standby, replication slot or prepared transaction holds one, and names those it
waits for. A boot cut short walks again from the first row and skips the sealed ones. A
boot that finds no mark follows a full stop (upgrades.md) or the authority switch
(authority-migration.md), and every booting process takes the lock before it serves, so
the rewrite's exclusive lock holds back no request. A process tries the lock every second
rather than waiting in it, since a statement waiting for a lock holds a snapshot.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
from collections.abc import Iterable, Sequence
from typing import Any

from server.core import pg
from server.core.ch import query_tag
from server.core.seal import SEALED, KeyRef, SealedTable

log = logging.getLogger(__name__)

_INSERT_KEYS = """
INSERT INTO loom.content_keys (org, namespace, key_id, key)
SELECT org, namespace, key_id, gen_random_bytes(32)
FROM unnest($1::text[], $2::text[], $3::uuid[]) AS m(org, namespace, key_id)
ORDER BY org COLLATE "C", namespace COLLATE "C", key_id
ON CONFLICT DO NOTHING
"""

_READ_KEYS = """
SELECT k.org, k.namespace, k.key_id, k.key
FROM unnest($1::text[], $2::text[], $3::uuid[]) AS m(org, namespace, key_id)
JOIN loom.content_keys k
  ON k.org = m.org AND k.namespace = m.namespace AND k.key_id = m.key_id
"""


def _columns(refs: list[KeyRef]) -> list[list[Any]]:
    return [[r[0] for r in refs], [r[1] for r in refs], [r[2] for r in refs]]


async def keys_for(conn: Any, refs: Iterable[KeyRef]) -> dict[KeyRef, bytes]:
    """The content key of each of `refs`, made by Postgres for one that has none, in the
    transaction `conn` holds. Its caller holds the locks that keep an erasure from
    deleting a key meanwhile."""
    wanted = sorted(set(refs))
    if not wanted:
        return {}
    await conn.execute(_INSERT_KEYS, *_columns(wanted))
    keys = await stored_keys(conn, wanted)
    if len(keys) != len(wanted):
        raise RuntimeError("a content key was not found right after its insert")
    return keys


async def stored_keys(conn: Any, refs: Iterable[KeyRef]) -> dict[KeyRef, bytes]:
    """The content keys `refs` have, read in a statement of their own: one a row lock
    waited for is in its snapshot. A ref with no key is left out."""
    wanted = sorted(set(refs))
    if not wanted:
        return {}
    return {
        (str(r["org"]), str(r["namespace"]), r["key_id"]): bytes(r["key"])
        for r in await conn.fetch(_READ_KEYS, *_columns(wanted))
    }


# ---- the boot's seal of the rows stored plain ------------------------------------------

# A fixed key for pg_advisory_lock: every booting process seals under it.
_LOCK_KEY = 0x6C6F6F6D_7365616C  # "loomseal"
# not a setting: the rows a seal transaction reads at most
_PAGE_ROWS = 1000
# not a setting: the stored bytes a seal transaction reads past its first row, since a
# document's text can be megabytes
_PAGE_BYTES = 32 << 20


def _names(sealed: SealedTable) -> list[str]:
    """The columns of the primary key of `sealed`, in order."""
    return [c for c, _ in sealed.key]


def _page(sealed: SealedTable, after: tuple[Any, ...] | None) -> str:
    """The statement reading the keys of up to `limit` rows (its last parameter) of
    `sealed` after `after` (None: from its first row), in key order, each with its stored
    `size`. `pg_column_size` reads a large value's TOAST pointer, not the value, so the
    statement reads no document."""
    names = ", ".join(_names(sealed))
    n = len(sealed.key) if after is not None else 0
    places = ", ".join(f"${i + 1}" for i in range(n))
    cursor = f"({names}) > ({places}) AND " if after is not None else ""
    return (
        f"SELECT {names}, pg_column_size({sealed.column}) AS size FROM loom.{sealed.table} "
        f"WHERE {cursor}{sealed.column} IS NOT NULL ORDER BY {names} LIMIT ${n + 1}"
    )


def _within(rows: list[Any], max_bytes: int) -> list[Any]:
    """The first of `rows`, and each next one while the rows before it store under
    `max_bytes`."""
    taken: list[Any] = []
    total = 0
    for row in rows:
        if taken and total >= max_bytes:
            break
        taken.append(row)
        total += row["size"]
    return taken


def _plain_rows(sealed: SealedTable) -> str:
    """The rows of `sealed` with the keys given that are stored plain, locked in key
    order, as a writer locks them. The one reader of a plain row: a sealed one is a JSON
    object holding `enc`, and any other value of the column is plain."""
    names = ", ".join(_names(sealed))
    arrays = ", ".join(f"${i + 1}::{t}[]" for i, (_, t) in enumerate(sealed.key))
    selected = ", ".join([names, *(f"t.{c}" for c in sealed.extra), f"t.{sealed.column}"])
    column = f"t.{sealed.column}"
    return (
        f"SELECT {selected} FROM loom.{sealed.table} t "
        f"JOIN unnest({arrays}) AS p({names}) USING ({names}) "
        f"WHERE NOT (jsonb_typeof({column}) = 'object' AND {column} ? '{SEALED}') "
        f"ORDER BY {names} FOR UPDATE OF t"
    )


def _update(sealed: SealedTable) -> str:
    """The statement that stores the sealed values of rows of `sealed` in place: it
    changes no head's liveness (`tests/unit/test_org_quota_census.py`)."""
    table, names = sealed.table, _names(sealed)
    arrays = ", ".join(f"${i + 1}::{t}[]" for i, (_, t) in enumerate(sealed.key))
    n = len(sealed.key) + 1
    return (
        f"UPDATE loom.{table} t SET {sealed.column} = s.sealed "
        f"FROM unnest({arrays}, ${n}::jsonb[]) AS s({', '.join(names)}, sealed) "
        f"WHERE ({', '.join(f't.{c}' for c in names)}) = ({', '.join(f's.{c}' for c in names)})"
    )


async def seal_plain(
    conn: Any, sealed: SealedTable, after: tuple[Any, ...] | None, limit: int, max_bytes: int
) -> tuple[int, tuple[Any, ...] | None]:
    """Seal the plain rows of the next page of `sealed` after `after` in this transaction:
    up to `limit` rows, and past the first only while the rows before it store under
    `max_bytes`. Returns how many, and the key of the page's last row (None: no row was
    left)."""
    names = _names(sealed)
    page = _within(await conn.fetch(_page(sealed, after), *(after or ()), limit), max_bytes)
    if not page:
        return 0, None
    rows = await conn.fetch(_plain_rows(sealed), *[[r[c] for r in page] for c in names])
    if rows:
        keys = await keys_for(conn, [sealed.key_ref(r) for r in rows])
        values = [sealed.seal(r[sealed.column], keys[sealed.key_ref(r)]) for r in rows]
        await conn.execute(_update(sealed), *[[r[c] for r in rows] for c in names], values)
    return len(rows), tuple(page[-1][c] for c in names)


async def seal_tables(conn: Any, tables: Sequence[SealedTable]) -> int:
    """Seal the rows of `tables` stored plain, a page a transaction: the rows sealed."""
    sealed = 0
    for table in tables:
        after = None
        while True:
            async with conn.transaction():
                n, after = await seal_plain(conn, table, after, _PAGE_ROWS, _PAGE_BYTES)
            sealed += n
            if after is None:
                break
    return sealed


# What keeps VACUUM FULL copying a row version that an update before $1, an xid, left dead:
# a session of this database or a standby (a walsender's feedback, which has no database)
# whose snapshot is older, a replication slot whose xmin is older, and a session or prepared
# transaction of any database whose xid is older, which VACUUM FULL's own snapshot counts as
# running. A lazy VACUUM's snapshot holds back no row version.
_OLDER_SNAPSHOTS = """
SELECT format('session %s of %s', a.pid, coalesce(a.usename, 'a background process')) AS holder
FROM pg_stat_activity a
WHERE a.pid <> pg_backend_pid()
  AND a.pid NOT IN (SELECT v.pid FROM pg_stat_progress_vacuum v)
  AND (age(a.backend_xid) > age($1::xid)
       OR ((a.datname = current_database() OR a.datid IS NULL)
           AND age(a.backend_xmin) > age($1::xid)))
UNION ALL
SELECT format('replication slot %s', slot_name) FROM pg_replication_slots
WHERE age(xmin) > age($1::xid)
UNION ALL
SELECT format('prepared transaction %s', gid) FROM pg_prepared_xacts
WHERE age(transaction) > age($1::xid)
"""


async def _wait_for_older_snapshots(conn: Any) -> None:
    """Wait until nothing that started before now keeps a row version this session's
    updates left dead (`_OLDER_SNAPSHOTS`), so that a rewrite copies none of them. A backup
    or monitoring session that holds a snapshot, or a transaction in another database of the
    server, is waited for, and named every 30 s."""
    after = await conn.fetchval("SELECT pg_snapshot_xmax(pg_current_snapshot())::xid")
    for waited in itertools.count():
        holders = [r["holder"] for r in await conn.fetch(_OLDER_SNAPSHOTS, after)]
        if not holders:
            return
        if waited % 30 == 0:
            log.warning(
                "the boot's seal of the rows stored plain waits for %s to end before it "
                "rewrites their tables: each can still see the rows as they were stored",
                ", ".join(holders),
            )
        await asyncio.sleep(1)


async def seal_at_boot(tables: Sequence[SealedTable]) -> int:
    """Under the Postgres authority, seal the rows of `tables` stored plain unless an
    earlier boot did; the rows sealed."""
    if not pg.enabled():
        return 0
    with query_tag("boot.content_seal"):
        async with pg.migration_session() as conn:
            # Tried, never waited for: a statement waiting for it holds a snapshot older
            # than the seal, which `_wait_for_older_snapshots` would wait for in turn. Held
            # until the session closes.
            while True:
                if await conn.fetchval("SELECT pg_try_advisory_lock($1)", _LOCK_KEY):
                    break
                await asyncio.sleep(1)
            if await conn.fetchval("SELECT EXISTS (SELECT 1 FROM loom.content_seal)"):
                return 0
            sealed = await seal_tables(conn, tables)
            await _wait_for_older_snapshots(conn)
            await conn.execute(f"VACUUM FULL {', '.join(f'loom.{t.table}' for t in tables)}")
            await conn.execute(
                "INSERT INTO loom.content_seal (sealed_at) VALUES (now()) ON CONFLICT DO NOTHING"
            )
    log.info("sealed %d rows stored plain under their content keys", sealed)
    return sealed
