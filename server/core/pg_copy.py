"""The copy of a ClickHouse table's rows into the Postgres table that replaces it, run once
by the boot that upgrades a deployment under the Postgres authority, before the process
serves or leads workers, and by `loom migrate` after its migrations.

The upgrade that moves these tables is a full stop (docs/architecture/rolling-upgrades.md,
"The first release after 1.4 needs a full stop"): no process of the old build writes
ClickHouse's rows once the new build boots, and from then on the tables are read and
written in Postgres alone. Each registered copy has a marker row in `loom.pg_copies`. A
boot that finds one not done walks the ClickHouse table's live rows in key order, a page
at a time, inserting each page with `ON CONFLICT DO NOTHING` (a row Postgres holds was
written by the new build, so it is newer) and recording the page's last key in the same
transaction, under the marker's row lock: a boot cut short goes on from there, and
processes booting together share each walk. They take the pending markers with
`SKIP LOCKED`, so they copy different tables at once, and wait on a locked one only once
every pending one is locked; none returns before every marker is done. Once a walk has
read every row, its after-copy step runs, then `done_at` is written; a step that fails is
run again by the next boot. Under ClickHouse-only nothing runs.

Each registration names its table's live rows (what ClickHouse's TTL or expiry would still
keep) and how a page is read and stored. A source whose every read lists it whole (a
KeeperMap, whose read lists the table in Keeper) is read instead by one streamed statement
cut into pages, and one process walks such a copy from start to end: it holds a session lock
on the copy across the page commits, so the stream is read back to back and never sits
unread while the process copies another table (ClickHouse drops a response left unread for
`http_send_timeout`). Another process that takes the copy's marker meanwhile copies the
other tables, then waits for that lock and finds the copy done, or walks it on if the
walking process stopped. Its registration drops each page's rows from the source once the
page has committed (`after_page`), so a resumed walk reads only rows not yet moved. A
ClickHouse-only deployment that moves with `loom authority migrate` is copied by its first
Postgres boot the same way.

A command that reaches a moved table refuses while its copy is pending (`require_copied`,
or `ready` before each statement of a table's Postgres module).
"""

from __future__ import annotations

import contextlib
import json
import logging
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

from server.core import pg
from server.core.ch import query_tag

log = logging.getLogger(__name__)

# Rows a page reads from ClickHouse and inserts in one statement.
PAGE_ROWS = 5000
QUERY_TAG = "boot.pg_copy"


@dataclass(frozen=True)
class Copy:
    # The marker's name: the Postgres table the copy fills.
    name: str
    # (ch, after, limit) -> the next live rows after the key `after` (None: from the first),
    # in key order, at most `limit`. None for a copy that reads `stream`.
    page: Callable[[Any, Any, int], Awaitable[list[dict[str, Any]]]] | None
    # (conn, rows) -> the rows inserted: insert a page, in the transaction that ends it.
    insert: Callable[[Any, Sequence[dict[str, Any]]], Awaitable[int]]
    # row -> its key, JSON-encodable, from which the next page reads. None for a stream.
    key: Callable[[dict[str, Any]], Any] | None = None
    # (ch): run once the walk has read every row, before the copy is done; idempotent.
    after_copy: Callable[[Any], Awaitable[None]] | None = None
    # (ch) -> every row of the source in one statement, for a source a keyed page would read
    # whole each time; read in place of `page`, from the source's first remaining row.
    stream: Callable[[Any], AsyncGenerator[dict[str, Any], None]] | None = None
    # (ch, rows): a stream copy's, run once a page's transaction has committed to take the
    # page's rows out of the source; idempotent.
    after_page: Callable[[Any, Sequence[dict[str, Any]]], Awaitable[None]] | None = None

    def __post_init__(self) -> None:
        if self.page is not None:
            ok = self.key is not None and self.stream is None and self.after_page is None
        else:
            ok = self.key is None and self.stream is not None and self.after_page is not None
        if not ok:
            raise ValueError(
                f"the copy {self.name} reads pages from a key, or a stream it takes each "
                "copied page out of"
            )


class CopyPending(RuntimeError):
    """A table the upgrade moves to Postgres was reached before its copy was done."""

    def __init__(self, name: str) -> None:
        super().__init__(
            f"the copy of loom.{name} from ClickHouse into Postgres has not finished: start "
            "a server of this build or run `loom migrate`, then try again"
        )


async def require_copied(name: str) -> None:
    """Raise CopyPending until the copy registered as `name` is done: one marker read. A
    Postgres whose migrations have not yet created the marker table has copied nothing (an
    upgrade's publish hook runs before any process of the new build has booted)."""
    import asyncpg

    try:
        done = await pg.fetchval(
            "SELECT done_at IS NOT NULL FROM loom.pg_copies WHERE name = $1", name
        )
    except asyncpg.exceptions.UndefinedTableError:
        done = False
    if not done:
        raise CopyPending(name)


# The copies this process found done. A done copy stays done, so `ready` reads each marker
# once a process.
_done: set[str] = set()


async def ready(name: str) -> None:
    """`require_copied` before a statement on the table the copy `name` fills, so nothing
    reads it or writes it while the copy is pending: a command run beside a booting server
    or after a failed `loom migrate` would miss the rows not yet copied. Once the copy is
    found done, nothing is read again."""
    if name not in _done:
        await require_copied(name)
        _done.add(name)


async def copy_at_boot(ch: Any, copies: Sequence[Copy]) -> int:
    """Under the Postgres authority, finish each of `copies` (`server.boot.copy_tables`)
    an earlier boot did not: the rows this process inserted into Postgres."""
    if not pg.enabled():
        return 0
    with query_tag(QUERY_TAG):
        # The boot's own session: no statement timeout, as a migration's.
        async with pg.migration_session() as conn:
            copied = await _copy_all(conn, ch, {c.name: c for c in copies})
    if copied:
        log.info("copied %d ClickHouse rows into the Postgres tables that replace them", copied)
    return copied


_TAKE = (
    "SELECT name, after, walked FROM loom.pg_copies "
    "WHERE name = ANY($1::text[]) AND done_at IS NULL ORDER BY name LIMIT 1 FOR UPDATE"
)


async def _copy_all(conn: Any, ch: Any, copies: dict[str, Copy]) -> int:
    names = sorted(copies)
    await conn.execute(
        "INSERT INTO loom.pg_copies (name) SELECT unnest($1::text[]) ON CONFLICT DO NOTHING",
        names,
    )
    copied = 0
    # The stream copies another process walks: taken again only once nothing else is free.
    elsewhere: set[str] = set()
    while True:
        async with conn.transaction():
            free = [n for n in names if n not in elsewhere]
            row = await conn.fetchrow(_TAKE + " SKIP LOCKED", free)
            waited = row is None
            if row is None:
                pending = await conn.fetchval(
                    "SELECT count(*) FROM loom.pg_copies "
                    "WHERE name = ANY($1::text[]) AND done_at IS NULL",
                    names,
                )
                if not pending:
                    return copied
                # Every pending marker is another process's: wait for one, then go on
                # with its walk or find it done.
                row = await conn.fetchrow(_TAKE, names)
                if row is None:
                    continue
            copy = copies[row["name"]]
            if copy.stream is None:
                _, inserted = await _step(conn, ch, copy, row)
                copied += inserted
                continue
        # A stream copy is walked outside this transaction, which only found it pending.
        walked = await _walk_stream(conn, ch, copy, wait=waited)
        if walked is None:
            elsewhere.add(copy.name)
        else:
            copied += walked


# The session lock a process holds while it walks a stream copy (`$1`, the copy's name).
_STREAM_LOCK = "hashtextextended('loom.pg_copy/' || $1::text, 0)"


async def _walk_stream(conn: Any, ch: Any, copy: Copy, *, wait: bool) -> int | None:
    """Walk a stream copy to its end, under the copy's session lock held across the page
    commits: the rows inserted. Without `wait`, None when another process holds the lock,
    and nothing is read. With it, wait for that process's walk, then find the copy done or
    go on from where that walk stopped."""
    if wait:
        await conn.execute(f"SELECT pg_advisory_lock({_STREAM_LOCK})", copy.name)
    elif not await conn.fetchval(f"SELECT pg_try_advisory_lock({_STREAM_LOCK})", copy.name):
        return None
    assert copy.stream is not None and copy.after_page is not None  # a stream copy
    copied = 0
    # The statement is sent on the first read, so a copy found done reads nothing.
    async with contextlib.aclosing(copy.stream(ch)) as stream:
        while True:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "SELECT walked, done_at FROM loom.pg_copies WHERE name = $1 FOR UPDATE",
                    copy.name,
                )
                if row["done_at"] is not None:
                    break
                rows, inserted = await _step(conn, ch, copy, row, stream)
            copied += inserted
            if rows:
                await copy.after_page(ch, rows)
    # A walk that fails ends the boot's session, which drops the lock.
    await conn.execute(f"SELECT pg_advisory_unlock({_STREAM_LOCK})", copy.name)
    return copied


async def _step(
    conn: Any,
    ch: Any,
    copy: Copy,
    row: Any,
    stream: AsyncIterator[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """One page of the copy, or once its walk is done its after-copy step and its end, in
    the transaction that holds its marker: the rows the page read and how many of them it
    inserted."""
    if row["walked"]:
        if copy.after_copy is not None:
            idle_ms = pg.idle_across_ch_ms(writes=1)
            await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
            await copy.after_copy(ch)
        await conn.execute(
            "UPDATE loom.pg_copies SET done_at = clock_timestamp() WHERE name = $1", copy.name
        )
        return [], 0
    # Idle in the transaction while the ClickHouse read runs.
    await conn.execute(
        f"SET LOCAL idle_in_transaction_session_timeout = {pg.idle_across_ch_read_ms()}"
    )
    if stream is not None:
        rows = await _next_rows(stream, PAGE_ROWS)
    else:
        after = None if row["after"] is None else json.loads(row["after"])
        assert copy.page is not None  # one of the two, checked at registration
        rows = await copy.page(ch, after, PAGE_ROWS)
    inserted = await copy.insert(conn, rows) if rows else 0
    if len(rows) < PAGE_ROWS:
        await conn.execute("UPDATE loom.pg_copies SET walked = true WHERE name = $1", copy.name)
    elif copy.key is not None:  # a stream resumes from the source's remaining rows instead
        await conn.execute(
            "UPDATE loom.pg_copies SET after = $2 WHERE name = $1",
            copy.name,
            json.dumps(copy.key(rows[-1]), default=str),
        )
    return rows, inserted


async def _next_rows(stream: AsyncIterator[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    """Up to `limit` more rows of an open stream; fewer once it ends."""
    rows: list[dict[str, Any]] = []
    async for r in stream:
        rows.append(r)
        if len(rows) == limit:
            break
    return rows
