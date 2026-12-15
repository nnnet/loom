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
per process, cut into pages: its registration drops each page's rows from the source once
the page has committed (`after_page`), so a resumed or shared walk reads only rows not yet
moved. A ClickHouse-only deployment that moves with `loom authority migrate` is copied by
its first Postgres boot the same way.

A command that reaches a moved table refuses while its copy is pending (`require_copied`).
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
PAGE_ROWS = 5000  # not a setting: one transaction of a copy each upgrade runs once
QUERY_TAG = "boot.pg_copy"


@dataclass(frozen=True)
class Copy:
    # The marker's name: the Postgres table the copy fills.
    name: str
    # The ClickHouse table it reads, in Loom's database.
    source: str
    # (ch, after, limit) -> the next live rows after the key `after` (None: from the
    # first), in key order, at most `limit`. None for a copy that reads `stream`.
    page: Callable[[Any, Any, int], Awaitable[list[dict[str, Any]]]] | None
    # (conn, rows): insert a page, in the transaction that records its last key.
    insert: Callable[[Any, Sequence[dict[str, Any]]], Awaitable[None]]
    # row -> its key, JSON-encodable, from which the next page reads.
    key: Callable[[dict[str, Any]], Any]
    # (ch): run once the walk has read every row, before the copy is done; idempotent.
    after_copy: Callable[[Any], Awaitable[None]] | None = None
    # (ch) -> every row of the source in one statement, for a source a keyed page would read
    # whole each time; read in place of `page`, from the source's first row by each process,
    # so `after_page` must take each page's rows out of the source.
    stream: Callable[[Any], AsyncGenerator[dict[str, Any], None]] | None = None
    # (ch, rows): run once a page's transaction has committed; idempotent.
    after_page: Callable[[Any, Sequence[dict[str, Any]]], Awaitable[None]] | None = None

    def __post_init__(self) -> None:
        if (self.page is None) == (self.stream is None):
            raise ValueError(f"the copy {self.name} reads either pages or a stream")


class CopyPending(RuntimeError):
    """A table the upgrade moves to Postgres was reached before its copy was done."""

    def __init__(self, name: str) -> None:
        super().__init__(
            f"the copy of loom.{name} from ClickHouse into Postgres has not finished: start "
            "a server of this build or run `loom migrate`, then try again"
        )


async def require_copied(name: str) -> None:
    """Raise CopyPending until the copy registered as `name` is done: one marker read."""
    done = await pg.fetchval("SELECT done_at IS NOT NULL FROM loom.pg_copies WHERE name = $1", name)
    if not done:
        raise CopyPending(name)


async def copy_at_boot(ch: Any, copies: Sequence[Copy]) -> int:
    """Under the Postgres authority, finish each of `copies` (`server.boot.table_copies`)
    an earlier boot did not; the rows copied."""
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
    # The streams this process opened, closed once every copy is done.
    async with contextlib.AsyncExitStack() as streams:
        opened: dict[str, AsyncIterator[dict[str, Any]]] = {}
        while True:
            async with conn.transaction():
                row = await conn.fetchrow(_TAKE + " SKIP LOCKED", names)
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
                if copy.stream is not None and copy.name not in opened:
                    opened[copy.name] = await streams.enter_async_context(
                        contextlib.aclosing(copy.stream(ch))
                    )
                rows = await _step(conn, ch, copy, row, opened.get(copy.name))
            copied += len(rows)
            if rows and copy.after_page is not None:
                await copy.after_page(ch, rows)


async def _step(
    conn: Any, ch: Any, copy: Copy, row: Any, stream: AsyncIterator[dict[str, Any]] | None
) -> list[dict[str, Any]]:
    """One page of the copy, or once its walk is done its after-copy step and its end, in
    the transaction that holds its marker: the rows the page read."""
    if row["walked"]:
        if copy.after_copy is not None:
            idle_ms = pg.idle_across_ch_ms(writes=1)
            await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
            await copy.after_copy(ch)
        await conn.execute(
            "UPDATE loom.pg_copies SET done_at = clock_timestamp() WHERE name = $1", copy.name
        )
        return []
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
    if rows:
        await copy.insert(conn, rows)
    if len(rows) < PAGE_ROWS:
        await conn.execute("UPDATE loom.pg_copies SET walked = true WHERE name = $1", copy.name)
    else:
        await conn.execute(
            "UPDATE loom.pg_copies SET after = $2 WHERE name = $1",
            copy.name,
            json.dumps(copy.key(rows[-1]), default=str),
        )
    return rows


async def _next_rows(stream: AsyncIterator[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    """Up to `limit` more rows of an open stream; fewer once it ends."""
    rows: list[dict[str, Any]] = []
    async for r in stream:
        rows.append(r)
        if len(rows) == limit:
            break
    return rows
