"""`storage_clear_at` on a completed erasure's receipt: when the rows its saga deleted had
left every active ClickHouse part.

An erasure deletes from the wide tables with a lightweight delete
(`LIGHTWEIGHT_PURGE_TABLES`): the rows leave every read at once, and their bytes stay in the
part, and in every backup of it, until the part is rewritten. The compaction pass
(`server/erasure/workers/reclaim.py`) lists the tables with masked parts after it starts and
rewrites each one's masked parts. Once it has gone through them, no active part holds a row
a saga completed before its start deleted, except in a table it left masked. So each such
saga gets the time the pass went through its tables as its `storage_clear_at`, unless the
pass left a table its scope's saga deletes: a census table of the scope, or a table of one
of its steps the census leaves out (`STEP_ONLY_TABLES`, such as a transfer bundle's parts).
That receipt waits for a later pass. A backup taken after the stamp holds none of the
saga's rows; ClickHouse deletes the parts the pass replaced after their
`old_parts_lifetime` (8 minutes by default). A saga an older build may have tombstoned
(`may_have_tombstoned`) gets none: its tombstones are live rows, which no rewrite removes.
"""

from __future__ import annotations

from collections.abc import Collection
from datetime import datetime
from typing import Any

from server.core import org_registry
from server.erasure.app.saga_steps import NAMESPACE_STEPS, SESSION_STEPS, USER_STEPS
from server.erasure.domain.scopes import census_scope_type
from server.erasure.store import census as erasure_census
from server.erasure.store import ledger as erasure_ledger
from server.erasure.store.stamped import may_have_tombstoned
from server.workers import pass_context

# Receipts read and stamped by one pair of statements.
_PAGE = 1000  # not a setting: bounds one statement's list of ids; the pass reads every page

# The steps of each scope's saga, by the scope its census counts.
_STEPS: dict[str, tuple[tuple[str, Any], ...]] = {
    "namespace": NAMESPACE_STEPS,
    "user_id": USER_STEPS,
    "session": SESSION_STEPS,
}


async def stamp(started: datetime, ended: datetime, left: Collection[str], *, ch: Any) -> int:
    """Stamp `ended` on the receipts of the sagas completed before `started` whose scope's
    saga deletes no table in `left`, a page at a time; returns how many."""
    # A receipt is an org's row: a suspended org's waits, a deleted org's is left alone.
    refused = await org_registry.work_refused()
    if refused is None:
        return 0
    held = {scope for scope in _STEPS if _deleted_tables(scope).intersection(left)}
    stamped = 0
    after: str | None = None
    while True:
        rows = await erasure_ledger.unstamped_completed(
            before=started, refused=refused, after=after, limit=_PAGE, ch=ch
        )
        taken = org_registry.taken(rows, refused, lambda r: str(r["org"]))
        clear = [str(r["id"]) for r in taken if _clear(r, held)]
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
    for step, _ in _STEPS[scope_type]:
        tables.update(erasure_census.STEP_ONLY_TABLES.get(step, ()))
    return tables


def _clear(row: dict[str, Any], held: set[str]) -> bool:
    """The saga deleted its rows, and the pass left none of its scope's tables masked."""
    if may_have_tombstoned(row, completed=True):
        return False
    return census_scope_type(str(row["scope_type"])) not in held
