"""The copy of the document vector index and postings state a ClickHouse-only deployment
left, run before a process serves under the Postgres authority.

Under the Postgres authority that state is Postgres's alone (`pg_state`). A deployment
that kept it in ClickHouse (an upgrade from 1.4, or a move from the ClickHouse
authority) holds it in `loom.chunk_vector_state` there. Every booting process makes the
copy's marker row (`loom.chunk_vector_state_copy`) and reads it until the copy has
ended. One process walks: the one that holds the copy's advisory lock, which the others
try every `POLL_SECONDS`. The walk reads the ClickHouse table in key order, a page of
`PAGE_ROWS` rows at a time, and inserts each page with the marker's cursor at its last
copied key in one transaction, so a walk cut short (its session closed, which frees the
lock) goes on after the last page it committed. A page shorter than `PAGE_ROWS` is the
last: its transaction also records the end. Each row keeps its version to the
millisecond, so a copied build row still names its reset and a terms row its
terms_reset, and no build or postings sweep begins again. A row whose names Postgres
cannot store is left out and never becomes the cursor. Nothing serves before the end,
and no page commits after it: no process of a build that keeps the state in ClickHouse
serves beside this one under the Postgres authority, the first release after 1.4 being
a full stop (docs/architecture/rolling-upgrades.md, "The document vector index state in
Postgres").
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from server.core import pg
from server.core.ch import query_tag
from server.core.vectors.index import pg_state

log = logging.getLogger("loom.knowledge.vector_state_boot")

PAGE_ROWS = 5000  # not a setting: a walk of a few hundred thousand rows is a few pages
# How often a process that does not walk reads the marker and tries the lock.
POLL_SECONDS = 0.1  # not a setting: what a booting process polls the migration lock at


async def copy_at_boot(ch: Any) -> int:
    """Under the Postgres authority, copy the state rows a ClickHouse-only deployment
    left unless the copy has ended; the rows this process copied. Returns once the copy
    has ended, whichever process walked."""
    if not pg.enabled():
        return 0
    with query_tag("boot.vector_state_copy"):
        # The boot's own session: no statement timeout, and the lock is held by it.
        async with pg.migration_session() as conn:
            await conn.execute(pg_state.OPEN_COPY)
            while not await _ended(conn):
                if await conn.fetchval(pg_state.TRY_COPY_LOCK):
                    try:
                        copied = await _walk(conn, ch)
                    finally:
                        await conn.fetchval(pg_state.COPY_UNLOCK)
                    if copied:
                        log.info(
                            "copied %d vector index state rows a ClickHouse-only deployment left",
                            copied,
                        )
                    return copied
                await asyncio.sleep(POLL_SECONDS)
    return 0


async def _ended(conn: Any) -> bool:
    marker = await conn.fetchrow(pg_state.READ_COPY)
    return marker["ended_at"] is not None


async def _walk(conn: Any, ch: Any) -> int:
    """The walk from the marker's cursor to the end; nothing when it has ended
    since this process last read the marker."""
    marker = await conn.fetchrow(pg_state.READ_COPY)
    if marker["ended_at"] is not None:
        return 0
    # Where the next page is read from: the last key read, which may be a row left out.
    after = (marker["after_org"], marker["after_namespace"], marker["after_slot"])
    copied = 0
    while True:
        page = await ch.query_all(
            pg_state.COPY_PAGE,
            params={"org": after[0], "ns": after[1], "slot": after[2], "n": PAGE_ROWS},
            settings=pg_state.COPY_PAGE_SETTINGS,
        )
        rows = [row for r in page if (row := pg_state.copied_row(r)) is not None]
        last = len(page) < PAGE_ROWS
        copied += await pg_state.copy_page(conn, rows, last=last)
        if last:
            return copied
        end = page[-1]
        after = (str(end["org"]), str(end["namespace"]), str(end["slot"]))
