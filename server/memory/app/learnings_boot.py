"""The copy of the learnings queue a ClickHouse-only build left, run before a process
serves under the Postgres authority.

Under the Postgres authority the learnings queue lives in Postgres alone
(`server/memory/store/pg_learnings.py`). A deployment that kept it in ClickHouse (an
upgrade from 1.4, or a move from the ClickHouse authority) holds its rows in
`loom.learnings_queue` and `loom.learnings_supporters`. A boot that finds no marker in
`loom.learnings_backfill` copies them. One process lists the namespaces that hold such
rows into `loom.learnings_backfill_scopes`. Every booting process then copies listed
namespaces, one at a time under a session lock on the namespace, starting at one its
instance id picks, so processes booting together copy different namespaces. A process
that stops lets its namespace go with its session, and another copies it again. The
marker is set once every listed namespace is copied, and no process returns before that.

A namespace is copied a page at a time, its supporters before its candidates, each page
one transaction that holds the org's definition lock shared, so an erasure's batch runs
before or after a page, never between its ClickHouse read and its write. The ClickHouse
rows stay: a Postgres restore to before the copy finds no marker and copies them again
(docs/architecture/rolling-upgrades.md, "The learnings queue in Postgres")."""

from __future__ import annotations

import logging
import zlib
from collections import Counter
from typing import Any

from server.core import instances, pg
from server.core.ch import query_tag
from server.memory.store import learnings_copies, pg_learnings

log = logging.getLogger("loom.memory.learnings_boot")


async def copy_at_boot(ch: Any) -> int:
    """Under the Postgres authority, copy the learnings rows a ClickHouse-only build left
    unless an earlier boot did; the rows this process sent, one Postgres held already
    counted too."""
    if not pg.enabled():
        return 0
    dropped: Counter[str] = Counter()
    with query_tag("boot.learnings_copy"):
        # The boot's own session: no statement timeout, so a lock another process or an
        # erasure holds delays the copy and never fails the boot.
        async with pg.migration_session() as conn:
            if await pg_learnings.copy_ended(conn):
                return 0
            await _list(conn, ch, dropped)
            sent = await _copy_scopes(conn, ch, dropped)
            await pg_learnings.end_copy(conn)
    if dropped:
        log.warning(
            "the learnings copy left out text Postgres cannot store: %s",
            ", ".join(f"{what} {n}" for what, n in sorted(dropped.items())),
        )
    if sent:
        log.info("sent %d learnings queue rows a ClickHouse-only build left to Postgres", sent)
    return sent


async def _list(conn: Any, ch: Any, dropped: Counter[str]) -> None:
    """The namespaces holding ClickHouse learnings rows, listed once by one process."""
    async with pg_learnings.listing(conn) as listed:
        if listed:
            return
        after: tuple[str, str] | None = None
        while page := await learnings_copies.namespaces(after, ch=ch):
            names = [tuple(map(learnings_copies.key_text, key)) for key in page]
            storable = [(o, n) for o, n in names if o is not None and n is not None]
            if skipped := len(page) - len(storable):
                # Postgres stores neither the name nor a row of it.
                dropped["learnings_backfill_scopes.org/namespace skipped"] += skipped
            await pg_learnings.add_scopes(conn, storable)
            after = page[-1]
        await pg_learnings.end_listing(conn)


async def _copy_scopes(conn: Any, ch: Any, dropped: Counter[str]) -> int:
    """Copy the listed namespaces no process has copied, until none is left."""
    sent = 0
    start = zlib.crc32(instances.instance_id().encode())
    while left := await pg_learnings.scopes_left(conn):
        first = start % len(left)
        order = left[first:] + left[:first]
        claimed = False
        for org, namespace in order:
            if await pg_learnings.claim_scope(conn, org, namespace, wait=False):
                claimed = True
                sent += await _copy_scope(conn, ch, org, namespace, dropped)
        if not claimed:
            # Every namespace left is another process's: wait for its holder, and copy it
            # if that process stopped before it was done.
            org, namespace = order[0]
            if await pg_learnings.claim_scope(conn, org, namespace, wait=True):
                sent += await _copy_scope(conn, ch, org, namespace, dropped)
    return sent


async def _copy_scope(conn: Any, ch: Any, org: str, namespace: str, dropped: Counter[str]) -> int:
    """The namespace's supporters, then its candidates, a page at a time, then the
    namespace recorded copied; the rows sent."""
    supporters = candidates = 0
    after: tuple[str, str, str] | None = None
    while True:
        async with pg_learnings.copy_page(conn, org):
            rows = await learnings_copies.supporters(org, namespace, after, ch=ch)
            supporters += await pg_learnings.copy_supporters(conn, org, namespace, rows, dropped)
        if len(rows) < learnings_copies.SUPPORTERS_PAGE:
            break
        after = learnings_copies.supporter_key(rows[-1])
    cursor: str | None = None
    while True:
        async with pg_learnings.copy_page(conn, org):
            rows = await learnings_copies.candidates(org, namespace, cursor, ch=ch)
            candidates += await pg_learnings.copy_candidates(conn, org, namespace, rows, dropped)
        if len(rows) < learnings_copies.CANDIDATES_PAGE:
            break
        cursor = str(rows[-1]["candidate_id"])
    await pg_learnings.finish_scope(conn, org, namespace)
    log.info(
        "copied the learnings rows of a namespace: sent %d supporters, %d candidates",
        supporters,
        candidates,
    )
    return supporters + candidates
