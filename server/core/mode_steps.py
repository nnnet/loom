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

No erasure reaches the table, and a copy reads each page before its insert, so a step is
sound only while no erasure runs: no process serves before every step passed, and the
CLI refuses to run a saga until then (`server.cli._ch.check_mode_steps`). The rows of a
saga the erasure ledger has not completed are left out by the step's pages and go with
its clear.
"""

from __future__ import annotations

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


_LOCK = "SELECT pg_advisory_lock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_READ = "SELECT cursor, passed_at FROM loom.mode_step_passes WHERE step = $1"
_ADVANCE = (
    "INSERT INTO loom.mode_step_passes (step, cursor) VALUES ($1, $2) "
    "ON CONFLICT (step) DO UPDATE SET cursor = EXCLUDED.cursor"
)
_PASS = (
    "INSERT INTO loom.mode_step_passes (step, passed_at) VALUES ($1, now()) "
    "ON CONFLICT (step) DO UPDATE SET cursor = NULL, passed_at = EXCLUDED.passed_at"
)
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
