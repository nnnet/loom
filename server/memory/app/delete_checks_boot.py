"""The checks memory.delete_version still owes in `loom.delete_version_checks`, carried into
Postgres jobs once per deployment by the one-time step `queue_carried:delete_version_checks`
(`boot.MODE_STEPS`), at its first boot under the Postgres authority.

The step reads the owed checks a page at a time in the table's sort-key order, each page
past the last key of the one before, and enqueues each one's job, due now, through
`pg_delete_checks.carry`, whose module docstring says how a carry is ordered against
erasure. A check whose identity or key Postgres cannot store is skipped and counted:
Postgres holds no head of it. The step records no cursor, since a key names a user: one page
call walks every page, and a boot cut short carries again from the first, where the
unstarted jobs absorb the repeats by their dedup key. It writes nothing to ClickHouse: the
rows stay until their TTL.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, NamedTuple

from server.core import mode_steps, pg
from server.memory.store import delete_checks, pg_delete_checks

if TYPE_CHECKING:
    from server.erasure.domain.scopes import Unfinished

log = logging.getLogger(__name__)

STEP = "queue_carried:delete_version_checks"
_PAGE = 1000  # not a setting: the checks of one read and one transaction of a one-time step


class Carried(NamedTuple):
    """What a carry did with the checks ClickHouse still owes."""

    carried: int
    unstorable: int
    no_head: int


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """The step `boot.carry_moved_queues` runs. `unfinished` is not applied: the carry's
    head locks order it against every erasure (`pg_delete_checks`)."""

    async def page(after: Any) -> mode_steps.Page:
        await carry(ch)
        return mode_steps.Page(None, None)

    return mode_steps.Step(page)


async def carry(ch: Any) -> Carried:
    """Enqueue the job of every check ClickHouse still owes whose key has a head."""
    carried = unstorable = no_head = 0
    after: list[Any] | None = None
    while True:
        owed = await delete_checks.owed_after(after, limit=_PAGE, ch=ch)
        storable = [c for c in owed if not pg.unstorable([c[k] for k in pg_delete_checks.IDENTITY])]
        n = await pg_delete_checks.carry(storable)
        carried += n
        unstorable += len(owed) - len(storable)
        no_head += len(storable) - n
        if len(owed) < _PAGE:
            break
        after = [owed[-1][k] for k in delete_checks.SORT_KEY]
    log.info(
        "carried %d owed delete_version checks into jobs; skipped %d whose key Postgres "
        "cannot store and %d whose key has no head",
        carried,
        unstorable,
        no_head,
    )
    return Carried(carried, unstorable, no_head)
