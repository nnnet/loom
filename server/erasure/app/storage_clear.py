"""`storage_clear_at` on a completed erasure's receipt: when the rows its saga deleted had
left every active ClickHouse part.

An erasure deletes from the wide tables with a lightweight delete
(`LIGHTWEIGHT_PURGE_TABLES`): the rows leave every read at once, and their bytes stay in the
part, and in every backup of it, until the part is rewritten. The compaction pass
(`server/erasure/workers/reclaim.py`) lists the tables with masked parts after it starts and
rewrites each one's masked parts. Once it has gone through them, no active part holds a row
a saga completed before its start deleted, except in a table it left masked. A table left
masked holds none of a saga's rows either once a deleted mask created after the saga
completed has finished there, such as the pass's own mask that ran on after it, which the
worker looks for until the next pass. So each saga completed before the start gets its
`storage_clear_at` when every table its scope's saga deletes is clear that way: a census
table of the scope, or a table of one of its steps the census leaves out
(`STEP_ONLY_TABLES`, such as a transfer bundle's parts). Otherwise it waits for a later
pass. "Completed" is when the saga's terminal row was written: a replay after a restore
deletes again and keeps the first run's `completed_at`.

A backup taken after the stamp holds none of the saga's rows; ClickHouse deletes the parts
the pass replaced after their `old_parts_lifetime` (8 minutes by default). A saga an older
build may have tombstoned (`may_have_tombstoned`) gets none: its tombstones are live rows,
which no rewrite removes.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from datetime import datetime
from typing import Any

from server.core import org_registry
from server.core.past_time import CLOCK_MARGIN_S
from server.erasure.app.saga_steps import steps_for
from server.erasure.domain.scopes import census_scope_type
from server.erasure.store import census as erasure_census
from server.erasure.store import ledger as erasure_ledger
from server.erasure.store import reclaim as reclaim_store
from server.erasure.store.stamped import may_have_tombstoned
from server.workers import pass_context

# Receipts read and stamped by one pair of statements.
_PAGE = 1000  # not a setting: bounds one statement's list of ids; the pass reads every page


async def newest_masks(tables: Collection[str], cluster: str, *, ch: Any) -> dict[str, int]:
    """Each of `tables` mapped to when its newest finished whole-table mask was created,
    Unix seconds by ClickHouse's clock (0: none listed)."""
    return {t: await reclaim_store.last_mask_done(ch, t, cluster) for t in tables}


async def stamp(started: datetime, ended: datetime, masks: Mapping[str, int], *, ch: Any) -> int:
    """Stamp `ended` on the receipts of the sagas completed before `started` whose rows
    have left every table their scope's saga deletes, a page at a time; returns how many.
    `masks` maps each table the pass left masked to its `newest_masks`."""
    # A receipt is an org's row: a suspended org's waits, a deleted org's is left alone.
    refused = await org_registry.work_refused()
    if refused is None:
        return 0
    stamped = 0
    after: str | None = None
    while True:
        rows = await erasure_ledger.unstamped_completed(
            before=started, refused=refused, after=after, limit=_PAGE, ch=ch
        )
        taken = org_registry.taken(rows, refused, lambda r: str(r["org"]))
        clear = [str(r["id"]) for r in taken if _clear(r, masks)]
        await erasure_ledger.stamp_storage_clear(clear, ended, before=started, ch=ch)
        stamped += len(clear)
        if len(rows) < _PAGE:
            return stamped
        after = str(rows[-1]["id"])
        pass_context.check_stop()


def _deleted_tables(scope_type: str) -> set[str]:
    """The tables a scope's saga deletes: the scope's census tables and the tables of its
    steps that the census leaves out."""
    tables = set(erasure_census.census_tables(scope_type))
    for step, _ in steps_for(scope_type):
        tables.update(erasure_census.STEP_ONLY_TABLES.get(step, ()))
    return tables


def _clear(row: dict[str, Any], masks: Mapping[str, int]) -> bool:
    """The saga deleted its rows, and each table its saga deletes that the pass left masked
    (a key of `masks`) had a finished mask created after the saga completed. A mask's
    creation is ClickHouse's clock and a receipt's Loom's, so the mask must come a clock
    margin later."""
    if may_have_tombstoned(row, completed=True):
        return False
    tables = _deleted_tables(census_scope_type(str(row["scope_type"])))
    written = int(row["written"])
    return all(written < masks[t] - CLOCK_MARGIN_S for t in tables.intersection(masks))
