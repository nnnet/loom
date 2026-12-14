"""pg_journal_partitions — keeps the memory journal's hourly partitions (`loom.memory_journal`)
48 hours ahead of the Postgres clock and drops the past ones that hold no row
(storage-authority.md, "The journal and the vector stage"). Runs only under the Postgres
authority, every 10 seconds.

A pass reads the journal's tables, adds the missing hours in order, each in its own
transaction, then detaches and drops each partition whose hour ended an hour or more ago
and that holds no row (`pg_journal.drop_empty`). Every DDL waits at most 100 ms for a
lock; a refused one ends its step, and the next pass, 10 seconds later, tries it again.
Two passes at once are harmless: the second finds each partition the first made, and
skips the drops while the first holds them.
"""

from __future__ import annotations

import logging

from server.memory.store import pg_journal
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

WORKER = "pg_journal_partitions"


async def run_pass() -> dict[str, int]:
    """The partitions this pass added and dropped, and 1 in `refused` when a lock refused
    one."""
    found = await pg_journal.existing()
    due = [
        h
        for h in pg_journal.hours_ahead(found.now)
        if pg_journal.partition_name(h) not in found.attached
    ]
    past = pg_journal.behind(found.now, found.tables)
    outcome = {"added": 0, "dropped": 0, "refused": 0}
    if not due and not past:
        pass_context.mark_idle()
        return outcome
    with record_pass(WORKER) as rec:
        outcome["added"], refused = await pg_journal.add_due(found)
        if past and not refused:
            outcome["dropped"], refused = await pg_journal.drop_empty(past)
        if refused:
            log.warning(
                "journal partition %s: a lock was not taken within %s; retried next pass",
                refused,
                pg_journal.LOCK_TIMEOUT,
            )
            outcome["refused"] = 1
        rec.outcome = outcome
    return outcome
