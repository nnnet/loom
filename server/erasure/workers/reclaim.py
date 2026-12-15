"""Erasure compaction pass: the bytes of rows a lightweight delete masked leave the active
parts, and each erasure's receipt records when its rows had gone (`storage_clear_at`).

An erasure's delete of a wide table is a lightweight `DELETE FROM`
(`LIGHTWEIGHT_PURGE_TABLES`), and so is the delete of a retired chunk version
(`server/knowledge/workers/retired_purge.py`): the rows leave every read at once through the
`_row_exists` mask, and their bytes stay in the part, and in every backup of it, until the
part is rewritten. Large, settled parts are rarely picked for a merge.

A pass starts once `erasure_compaction_interval_hours` after the start of the last one (the
worker looks every 10 minutes). It lists the tables of Loom's databases with masked parts
and, one table at a time, waits out any mutation running there, runs
`ALTER TABLE … APPLY DELETED MASK`, which rewrites only the masked parts without their
masked rows, and waits for it. The tables go in order of their masked bytes, smallest
first, and those with a mutation running at the start go last. A table with no masked part
when its turn comes gets no statement: a mutation or a merge may have rewritten its masked
parts since the listing. A table whose mask fails or is killed is left masked: a failed leg
of the pass, which goes on to the next table.

90 minutes into the pass it stops waiting: a table whose mask still runs then is left
masked, and so is each table it has not masked yet, which gets its mask at once, behind any
mutation running there, to run after the pass. So a slow mask, even on a table masked again
before every pass, delays no other table's rewrite past the pass. A mask that runs on after
the pass is not a failure; an earlier mask still running when the table's turn comes is,
and the table gets no other.

Once it has gone through the tables, the pass leaves its start as the cursor on its status
row, so the next pass starts an interval later even when a table was left. Then it stamps
the receipts of the erasures completed before it started whose rows have left every table
their saga deletes: each table it did not leave, and each it left where a mask created
after the erasure completed has finished, such as the last pass's
(`server/erasure/app/storage_clear.py`). A pass cut before the end of its tables leaves the
cursor as it was, so the next look starts a pass again, which finds only the tables still
masked. Every pass changes no row a read sees.

Each look publishes the seconds past the interval since the start of the last pass in which
no table's mask failed (`loom.erasure.compaction_overdue_seconds`).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import UTC, datetime
from typing import Any

from server.core.ch_errors import UNKNOWN_TABLE_CODE, error_code
from server.core.datetimes import naive_utc_now
from server.core.error_summary import error_summary
from server.erasure.app import storage_clear
from server.erasure.store import reclaim as reclaim_store
from server.observability import metrics_gauges
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

WORKER = "erasure_reclaim"
# The supervisor cuts a pass here. The alert allows two hours past the interval, which
# covers a look's 10 minutes and the tables' 90.
MAX_PASS_SECONDS = 7200.0  # not a setting: the alert's margin
# Seconds into a pass after which it waits for no table, so the cursor and the receipts are
# written before the pass is cut.
_TABLES_DEADLINE_S = 5400.0  # not a setting: inside MAX_PASS_SECONDS, which the alert fixes
# Seconds between two reads of a table's running mutations.
_POLL_S = 5.0  # not a setting: one read of system.mutations


class _MaskRuns(Exception):
    """The table's mask was sent and still runs when the pass stops waiting for it."""


async def run_pass() -> dict[str, Any]:
    from server.core.ch import get_client

    ch = get_client()
    with record_pass(WORKER) as rec:
        cursor = _cursor()
        now = int(time.time())
        interval = settings.erasure_compaction_interval_hours * 3600
        if cursor is not None:
            last, clean = cursor
            _publish(clean + interval)
            if now - last < interval:
                rec.outcome = {"items_done": 0, "last_pass_started": _iso(last)}
                return rec.outcome
        # Taken before the listing: a saga completed before it has its masks listed.
        started = naive_utc_now()
        masked = await reclaim_store.masked_tables(ch)
        deadline = time.monotonic() + _TABLES_DEADLINE_S
        # The tables with a mutation running go last, so a slow one holds back no other.
        busy = [t for t in masked if await reclaim_store.mutations_running(ch, t)]
        applied = 0
        left: set[str] = set()
        failed = False
        for table in [t for t in masked if t not in busy] + busy:
            try:
                if await _compact(ch, table, deadline):
                    applied += 1
            except _MaskRuns as e:
                log.info("erasure compaction: %s left masked: %s", table, e)
                left.add(table)
            except Exception as e:  # noqa: BLE001 — one table must not hold back the others
                log.warning("erasure compaction: %s left masked: %s", table, error_summary(e))
                pass_context.note_failure(e, f"mask of {table}")
                left.add(table)
                failed = True
        # The start of the last pass with no failed mask: this one, else the last.
        clean = cursor[1] if failed and cursor is not None else now
        pass_context.set_cursor(json.dumps([now, clean]))
        _publish(clean + interval)
        ended = naive_utc_now()
        try:
            stamped = await storage_clear.stamp(started, ended, left, ch=ch)
        except Exception as e:  # noqa: BLE001 — the receipts wait for the next pass
            log.warning("erasure compaction: receipts not stamped: %s", error_summary(e))
            pass_context.note_failure(e, "storage clear")
            stamped = 0
        log.info(
            "erasure compaction: pass from %s to %s applied the deleted mask of %d tables "
            "and left %d masked; %d erasure receipts storage-clear",
            started.isoformat(timespec="seconds"),
            ended.isoformat(timespec="seconds"),
            applied,
            len(left),
            stamped,
        )
        rec.outcome = {"tables": applied, "left": len(left), "stamped": stamped}
    return rec.outcome


def _cursor() -> tuple[int, int] | None:
    """(when the last pass that went through its tables started, when the last one in
    which no table's mask failed started), Unix seconds, from the cursor they left; None
    before the first."""
    try:
        last, clean = json.loads(pass_context.resume_cursor())
        return int(last), int(clean)
    except (TypeError, ValueError):
        return None


async def _compact(ch: Any, table: str, deadline: float) -> bool:
    """Apply `table`'s deleted mask after the mutations running there, and wait for it.
    False when it needed none: dropped, or no part left masked. Past `deadline`
    (monotonic) it waits for nothing: it sends the mask and raises _MaskRuns. An earlier
    mask still running raises RuntimeError, and no mask is sent."""
    in_time = await _wait_out(ch, table, deadline)
    # A mutation or a merge may have rewritten the masked parts since the listing.
    if not await reclaim_store.is_masked(ch, table):
        return False
    earlier = await reclaim_store.masks(ch, table)
    if not all(earlier.values()):
        raise RuntimeError("an earlier mask still runs on this table")
    try:
        await reclaim_store.apply_deleted_mask(ch, table)
    except Exception as e:
        # A table dropped since the listing, such as a provider rebuild's copy, is skipped.
        if error_code(e) != UNKNOWN_TABLE_CODE:
            raise
        return False
    if not in_time:
        raise _MaskRuns("the pass ran out of time: the mask runs after it")
    await _wait_for_mask(ch, table, earlier, deadline)
    return True


async def _wait_out(ch: Any, table: str, deadline: float) -> bool:
    """Wait until no mutation runs on `table`; False once `deadline` has passed."""
    while time.monotonic() <= deadline:
        if not await reclaim_store.mutations_running(ch, table):
            return True
        pass_context.check_stop()
        await asyncio.sleep(_POLL_S)
    return False


async def _wait_for_mask(ch: Any, table: str, earlier: dict[str, bool], deadline: float) -> None:
    """Wait until the mask sent after `earlier` was read is done. A killed mask leaves
    system.mutations unfinished, and its parts may still hold the masked rows: that raises
    RuntimeError, and a mask still running past `deadline` _MaskRuns."""
    seen = False
    while True:
        masks = await reclaim_store.masks(ch, table)
        mine = [done for mask, done in masks.items() if mask not in earlier]
        if any(mine):
            return
        if seen and not mine:
            raise RuntimeError("the mask stopped before it finished")
        # A replicated table may list the mask a moment after the statement returns.
        seen = seen or bool(mine)
        if time.monotonic() > deadline:
            raise _MaskRuns("the mask still runs on this table")
        pass_context.check_stop()
        await asyncio.sleep(_POLL_S)


def _iso(unix: int) -> str:
    return datetime.fromtimestamp(unix, UTC).isoformat(timespec="seconds")


def _publish(due: int) -> None:
    # A running worker sets it again within a pass and a look; a worker that stopped stops
    # reporting after that (and at once off the workers' lease).
    metrics_gauges.set_compaction_due(due, fresh_for=2 * MAX_PASS_SECONDS)
