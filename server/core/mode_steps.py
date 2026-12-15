"""The one-time steps of a deployment's first boot under the Postgres authority.

A build that moves a table from ClickHouse to Postgres copies the rows still owed from
the ClickHouse table once, before any of its processes serves, and then empties the
ClickHouse table (`boot.carry_moved_queues` runs every step `boot.MODE_STEPS` names).
`loom.mode_step_passes` records each step: while it runs, the last key its copy
committed, so a boot cut off goes on from there; once it passed, only its name and time.

`run_once` runs a step on the boot's own session (`pg.migration_session`, no statement
timeout) under a session advisory lock on its name, so processes booting together take
it in turn and the later ones find it passed. Each page is read from ClickHouse under
`sequential_reads()`, since a replica behind would lose the last rows for good, and
before the Postgres transaction that inserts it and advances the cursor opens, so no
transaction idles across a ClickHouse read. Once a page returns no key, the step's
`clear` is submitted and only then is the pass recorded, the cursor cleared in the same
statement: a process stopped between the two submits the clear again at its next boot.

`run_split` runs a step too large for one process in chunks that every booting process
takes: the first process plans the chunks once under the step's lock, each chunk is a
row `<step>/<n>` with a cursor of its own, taken under a session advisory lock that is
only tried (`pg_try_advisory_lock`), so processes booting together copy different chunks
and a stopped process's chunk frees when its session ends. A process that finds no free
chunk polls until every chunk passed; then one process runs the clear and records the
pass, deleting the chunk rows in the same commit.

No erasure reaches the table, and a copy reads each page before its insert, so a step is
sound only while no erasure runs: no process serves before every step passed, and the
CLI refuses to run a saga until then (`server.cli._ch.check_mode_steps`). The rows of a
saga the erasure ledger has not completed are left out by the step's pages and go with
its clear.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, NamedTuple

from server.core import pg
from server.core.ch import sequential_reads

log = logging.getLogger("loom.mode_steps")


class Page(NamedTuple):
    """One page of a step: `insert(conn)` runs in the transaction that advances the
    cursor and returns the rows it inserted; `last` is the last key the page read, which
    must be JSON (a tuple comes back as a list), or None once nothing is left. A page
    with no key ends the step, and its insert, if any, may run again after a stop, so it
    inserts nothing twice (`ON CONFLICT DO NOTHING`)."""

    insert: Callable[[Any], Awaitable[int]] | None
    last: Any


class Step(NamedTuple):
    """What a step does: `page(after)` reads the page past the key `after` (None at the
    start), and `clear()` submits the deletes of the ClickHouse tables the pages read."""

    page: Callable[[Any], Awaitable[Page]]
    clear: Callable[[], Awaitable[None]] | None = None


class Split(NamedTuple):
    """A step copied in chunks (`run_split`): `plan()` returns the first cursor of each
    chunk (JSON), read once; `page(cursor)` reads a chunk's page past `cursor` and returns
    the chunk's next cursor as its `last`, None once the chunk is done; `clear()` runs
    once every chunk has passed, before the step's pass is recorded."""

    plan: Callable[[], Awaitable[list[Any]]]
    page: Callable[[Any], Awaitable[Page]]
    clear: Callable[[], Awaitable[None]] | None = None


_LOCK = "SELECT pg_advisory_lock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_TRY_LOCK = "SELECT pg_try_advisory_lock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_UNLOCK = "SELECT pg_advisory_unlock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_READ = "SELECT cursor, passed_at FROM loom.mode_step_passes WHERE step = $1"
_ADVANCE = (
    "INSERT INTO loom.mode_step_passes (step, cursor) VALUES ($1, $2) "
    "ON CONFLICT (step) DO UPDATE SET cursor = EXCLUDED.cursor"
)
_PASS = (
    "INSERT INTO loom.mode_step_passes (step, passed_at) VALUES ($1, now()) "
    "ON CONFLICT (step) DO UPDATE SET cursor = NULL, passed_at = EXCLUDED.passed_at"
)
_CHUNKS = (
    "SELECT step FROM loom.mode_step_passes "
    "WHERE starts_with(step, $1 || '/') AND passed_at IS NULL ORDER BY step"
)
_PASS_CHUNK = "UPDATE loom.mode_step_passes SET passed_at = now() WHERE step = $1"
_DROP_CHUNKS = "DELETE FROM loom.mode_step_passes WHERE starts_with(step, $1 || '/')"
# Seconds a process with no free chunk waits before it looks again; not a setting: a
# chunk takes seconds to minutes, and the wait only delays this process's own boot.
POLL_S = 2.0
_PASSED = (
    "SELECT step FROM loom.mode_step_passes WHERE step = ANY($1::text[]) AND passed_at IS NOT NULL"
)


async def run_once(
    step: str,
    page: Callable[[Any], Awaitable[Page]],
    clear: Callable[[], Awaitable[None]] | None = None,
) -> int:
    """Run `step` from its recorded cursor unless it has passed; the rows it inserted."""
    copied = 0
    async with pg.migration_session() as conn:
        # Held until the session ends: a process booting beside this one waits here and
        # then finds the step passed.
        await conn.execute(_LOCK, step)
        row = await conn.fetchrow(_READ, step)
        if row is not None and row["passed_at"] is not None:
            return 0
        after = None if row is None else row["cursor"]
        while True:
            with sequential_reads():
                read = await page(after)
            async with conn.transaction():
                if read.insert is not None:
                    copied += await read.insert(conn)
                if read.last is not None:
                    await conn.execute(_ADVANCE, step, read.last)
            if read.last is None:
                break
            after = read.last
        if clear is not None:
            await clear()
        await conn.execute(_PASS, step)
    log.info("one-time step %s passed: %d rows copied", step, copied)
    return copied


async def run_split(step: str, split: Split) -> int:
    """Run `step` in chunks, with every process booting beside this one, unless it has
    passed; the rows this process inserted."""
    copied = 0
    async with pg.migration_session() as conn:
        await conn.execute(_LOCK, step)
        row = await conn.fetchrow(_READ, step)
        if row is not None and row["passed_at"] is not None:
            return 0
        if row is None:
            with sequential_reads():
                chunks = await split.plan()
            async with conn.transaction():
                for n, cursor in enumerate(chunks):
                    await conn.execute(_ADVANCE, f"{step}/{n}", cursor)
                # The step's own row says the chunks are written.
                await conn.execute(_ADVANCE, step, {"chunks": len(chunks)})
        await conn.execute(_UNLOCK, step)
        while names := [r["step"] for r in await conn.fetch(_CHUNKS, step)]:
            taken = None
            for name in names:
                if await conn.fetchval(_TRY_LOCK, name):
                    taken = name
                    break
            if taken is None:
                await asyncio.sleep(POLL_S)
                continue
            copied += await _run_chunk(conn, taken, split.page)
            await conn.execute(_UNLOCK, taken)
        await conn.execute(_LOCK, step)
        row = await conn.fetchrow(_READ, step)
        if row is not None and row["passed_at"] is not None:
            return copied
        if split.clear is not None:
            await split.clear()
        async with conn.transaction():
            await conn.execute(_PASS, step)
            await conn.execute(_DROP_CHUNKS, step)
    log.info("one-time step %s passed: %d rows copied by this process", step, copied)
    return copied


async def _run_chunk(conn: Any, name: str, page: Callable[[Any], Awaitable[Page]]) -> int:
    """The chunk `name` from its cursor, which this session's lock holds; nothing when
    another process passed it between the list and the lock."""
    row = await conn.fetchrow(_READ, name)
    if row is None or row["passed_at"] is not None:
        return 0
    cursor = row["cursor"]
    copied = 0
    while True:
        with sequential_reads():
            read = await page(cursor)
        async with conn.transaction():
            if read.insert is not None:
                copied += await read.insert(conn)
            if read.last is None:
                await conn.execute(_PASS_CHUNK, name)
            else:
                await conn.execute(_ADVANCE, name, read.last)
        if read.last is None:
            return copied
        cursor = read.last


async def open_steps(steps: Sequence[str]) -> list[str]:
    """The steps of `steps` with no passed record, in their order: every one while
    `loom.mode_step_passes` is not migrated yet."""
    import asyncpg

    if not steps:
        return []
    try:
        rows = await pg.fetch(_PASSED, list(steps))
    except asyncpg.exceptions.UndefinedTableError:
        return list(steps)
    passed = {r["step"] for r in rows}
    return [s for s in steps if s not in passed]
