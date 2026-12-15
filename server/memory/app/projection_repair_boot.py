"""The one-time step `queue_carried:memory_projection_failures` of the first boot under the
Postgres authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority a projection failure is a job of kind `projection_repair`
(`server/memory/app/projection_failures.py`). A deployment upgraded from 1.4, or moved
from the ClickHouse authority, holds them in ClickHouse's loom.memory_projection_failures.
The step copies the active and abandoned ones a page at a time in the table's key order,
each at its id and creation time (`projection_failures.carried_job`): a resolved failure
holds nothing the repair or an operator acts on again. It leaves out a failure in the
scope of an erasure the ledger has not completed, and one whose identity Postgres cannot
store, which it counts in the log. Its clear then deletes every row of the ClickHouse
table, those it left out included.
"""

from __future__ import annotations

import logging
from typing import Any

from server.core import jobs, mode_steps, pg
from server.erasure.domain.scopes import Unfinished
from server.memory.app import projection_failures as pf

log = logging.getLogger("loom.memory.projection_repair_boot")

# Failures read a page: small rows, one ClickHouse read and one Postgres insert each.
_PAGE = 1000  # not a setting: a one-time copy's page


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    async def page(after: Any) -> mode_steps.Page:
        rows = await pf.carried_failures(ch, after, _PAGE)
        carried: list[jobs.Carried] = []
        skipped = 0
        for row in rows:
            copied = pf.carried_job(row)
            job = copied.job
            if unfinished.covers(job.org, job.namespace, job.user_id, job.session_id):
                continue
            if pg.unstorable((job.org, job.namespace, job.agent, job.user_id, job.session_id)):
                skipped += 1
                continue
            carried.append(copied)
        if skipped:
            log.warning("projection failures copy: %d Postgres cannot store left out", skipped)

        async def insert(conn: Any) -> int:
            return await jobs.copy(conn, carried)

        # A short page is the last: nothing past it is left to read.
        last = rows[-1] if len(rows) == _PAGE else None
        return mode_steps.Page(insert, None if last is None else pf.carried_key(last))

    async def clear() -> None:
        await pf.clear_failures(ch)

    return mode_steps.Step(page, clear)
