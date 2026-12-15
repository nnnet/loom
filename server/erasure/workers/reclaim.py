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
of the pass, which goes on to the next table. On a cluster (a Replicated database's own, or
the several servers `LOOM_CH_CLUSTER` lists) each read asks every server, and a mask has
finished once every server lists it finished. A server that does not answer, such as one
restarting, is asked again until the deadline below, and fails the table's leg only then.

90 minutes into the pass it stops waiting: a table whose mask still runs then is left
masked, and so is each table it has not masked yet, which gets its mask at once, behind any
mutation running there, to run after the pass. So a slow mask, even on a table masked again
before every pass, delays no other table's rewrite past the pass. A mask that runs on after
the pass is not a failure. Neither is an earlier mask still running when a table's turn
comes, which leaves the table masked with no mask of its own, unless that mask was sent
before the last pass started: it has then not finished in an interval.

Once it has gone through the tables, the pass leaves its start as the cursor on its status
row, so the next pass starts an interval later even when a table was left. Then it stamps
the receipts of the erasures completed before it started whose rows have left every table
their saga deletes: each table it did not leave, and each it left where a mask created after
the erasure completed has finished (`server/erasure/app/storage_clear.py`). Until the next
pass, each look reads the newest finished mask of every table the pass left and stamps again
when one has finished since, or when the last stamp failed: system.mutations keeps only a
table's last `finished_mutations_to_keep` finished mutations, and a table such as
loom.chunk_terms gets more than that in an interval. The process keeps the tables in memory,
so after a handover the receipts wait for the next pass. A pass cut before the end of its
tables leaves the cursor as it was, so the next look starts a pass again, which finds only
the tables still masked. Every pass changes no row a read sees.

Each look publishes the seconds past the interval since the start of the last pass in which
no table's mask failed (`loom.erasure.compaction_overdue_seconds`).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from server.core.ch_errors import UNKNOWN_TABLE_CODE, error_code, no_answer
from server.core.datetimes import naive_utc_now
from server.core.error_summary import error_summary
from server.core.past_time import CLOCK_MARGIN_S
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
# Seconds between two reads of a table's running mutations, or of one a server did not
# answer.
_POLL_S = 5.0  # not a setting: one read of system.mutations


class _MaskRuns(Exception):
    """The table's mask still runs when the pass stops waiting for it, or an earlier one
    still runs when its turn comes."""


@dataclass
class _Watch:
    """What the last pass leaves its looks: its cursor time and start, each table it left
    masked mapped to the creation of its newest finished mask the last stamp counted
    (`storage_clear.newest_masks`), and whether a stamp is due because the last one
    failed."""

    last: int
    started: datetime
    masks: dict[str, int]
    due: bool = True


# Read by each look until the next pass.
_watch: _Watch | None = None


async def run_pass() -> dict[str, Any]:
    from server.core.ch import get_client

    global _watch
    ch = get_client()
    with record_pass(WORKER) as rec:
        cursor = _cursor()
        now = int(time.time())
        interval = _interval_s()
        if cursor is not None:
            last, clean = cursor
            _publish(clean + interval)
            if now - last < interval:
                stamped = await _stamp_watched(ch, last)
                rec.outcome = {"items_done": stamped, "last_pass_started": _iso(last)}
                return rec.outcome
        # Taken before the listing: a saga completed before it has its masks listed.
        started = naive_utc_now()
        cluster = await reclaim_store.cluster(ch)
        masked = await reclaim_store.masked_tables(ch, cluster)
        deadline = time.monotonic() + _TABLES_DEADLINE_S
        # The tables with a mutation running go last, so a slow one holds back no other.
        busy = [t for t in masked if await reclaim_store.mutations_running(ch, t, cluster)]
        since = cursor[0] if cursor is not None else None
        applied = 0
        left_tables: set[str] = set()
        failed = False
        for table in [t for t in masked if t not in busy] + busy:
            try:
                if await _compact(ch, cluster, table, deadline, since):
                    applied += 1
            except _MaskRuns as e:
                log.info("erasure compaction: %s left masked: %s", table, e)
                left_tables.add(table)
            except Exception as e:  # noqa: BLE001 — one table must not hold back the others
                log.warning("erasure compaction: %s left masked: %s", table, error_summary(e))
                pass_context.note_failure(e, f"mask of {table}")
                left_tables.add(table)
                failed = True
        # The start of the last pass with no failed mask: this one, else the last.
        clean = cursor[1] if failed and cursor is not None else now
        pass_context.set_cursor(json.dumps([now, clean]))
        _publish(clean + interval)
        ended = naive_utc_now()
        # Until a stamp succeeds, each look stamps again.
        watch = _Watch(now, started, dict.fromkeys(left_tables, 0))
        _watch = watch
        try:
            masks = await storage_clear.newest_masks(left_tables, cluster, ch=ch)
            stamped = await storage_clear.stamp(started, ended, masks, ch=ch)
            watch.masks, watch.due = masks, False
        except Exception as e:  # noqa: BLE001 — the receipts wait for a look or the next pass
            log.warning("erasure compaction: receipts not stamped: %s", error_summary(e))
            pass_context.note_failure(e, "storage clear")
            stamped = 0
        log.info(
            "erasure compaction: pass from %s to %s applied the deleted mask of %d tables "
            "and left %d masked; %d erasure receipts storage-clear",
            started.isoformat(timespec="seconds"),
            ended.isoformat(timespec="seconds"),
            applied,
            len(left_tables),
            stamped,
        )
        rec.outcome = {"tables": applied, "left": len(left_tables), "stamped": stamped}
    return rec.outcome


def _interval_s() -> int:
    """Seconds between the starts of two passes, read at each look: a live setting."""
    return settings.erasure_compaction_interval_hours * 3600


def _cursor() -> tuple[int, int] | None:
    """(when the last pass that went through its tables started, when the last one in
    which no table's mask failed started), Unix seconds, from the cursor they left; None
    before the first."""
    try:
        last, clean = json.loads(pass_context.resume_cursor())
        return int(last), int(clean)
    except (TypeError, ValueError):
        return None


async def _stamp_watched(ch: Any, last: int) -> int:
    """At a look before the next pass: where a table the pass that started at `last` left
    masked has a mask finished since the last stamp, or the last stamp failed, stamp the
    receipts that are clear; returns how many."""
    watch = _watch
    if watch is None or watch.last != last or not (watch.masks or watch.due):
        return 0
    try:
        cluster = await reclaim_store.cluster(ch)
        newest = await storage_clear.newest_masks(watch.masks, cluster, ch=ch)
        # A finished mask ClickHouse no longer lists has still finished.
        masks = {t: max(created, newest[t]) for t, created in watch.masks.items()}
        if masks == watch.masks and not watch.due:
            return 0
        stamped = await storage_clear.stamp(watch.started, naive_utc_now(), masks, ch=ch)
    except Exception as e:  # noqa: BLE001 — the next look tries again
        log.warning("erasure compaction: receipts not stamped: %s", error_summary(e))
        pass_context.note_failure(e, "storage clear")
        return 0
    watch.masks, watch.due = masks, False
    return stamped


async def _compact(ch: Any, cluster: str, table: str, deadline: float, since: int | None) -> bool:
    """Apply `table`'s deleted mask after the mutations running there, and wait for it.
    False when it needed none: dropped, or no part left masked. Past `deadline`
    (monotonic) it waits for nothing: it sends the mask and raises _MaskRuns. An earlier
    mask still running raises _MaskRuns, or RuntimeError when it was created before
    `since`, the start of the last pass that went through its tables, and no mask is
    sent."""
    in_time = await _wait_out(ch, cluster, table, deadline)
    # A mutation or a merge may have rewritten the masked parts since the listing.
    if not await _until_answered(deadline, reclaim_store.is_masked, ch, table, cluster):
        return False
    earlier = await _until_answered(deadline, reclaim_store.masks, ch, table, cluster)
    running = [mask.created for mask in earlier.values() if mask.running]
    # A mask from the last pass, a pass cut since or an operator may still be running; one
    # sent before the last pass has not finished in an interval. ClickHouse's clock.
    if running and since is not None and min(running) < since - CLOCK_MARGIN_S:
        raise RuntimeError("a mask sent before the last pass still runs on this table")
    if running:
        raise _MaskRuns("an earlier mask still runs on this table")
    try:
        await reclaim_store.apply_deleted_mask(ch, table)
    except Exception as e:
        # A table dropped since the listing, such as a provider rebuild's copy, is skipped.
        if error_code(e) != UNKNOWN_TABLE_CODE:
            raise
        return False
    if not in_time:
        raise _MaskRuns("the pass ran out of time: the mask runs after it")
    await _wait_for_mask(ch, cluster, table, earlier, deadline)
    return True


async def _until_answered[T, **P](
    deadline: float, read: Callable[P, Awaitable[T]], *args: P.args, **kwargs: P.kwargs
) -> T:
    """`read(*args, **kwargs)`, sent again every _POLL_S while a server it asks does not
    answer, such as one restarting, until `deadline` (monotonic) has passed: then its error
    is raised."""
    while True:
        try:
            return await read(*args, **kwargs)
        except Exception as e:
            if not no_answer(e) or time.monotonic() > deadline:
                raise
            log.debug("erasure compaction: no answer, asking again: %s", error_summary(e))
        pass_context.check_stop()
        await asyncio.sleep(_POLL_S)


async def _wait_out(ch: Any, cluster: str, table: str, deadline: float) -> bool:
    """Wait until no mutation runs on `table`; False once `deadline` has passed."""
    while time.monotonic() <= deadline:
        if not await _until_answered(deadline, reclaim_store.mutations_running, ch, table, cluster):
            return True
        pass_context.check_stop()
        await asyncio.sleep(_POLL_S)
    return False


async def _wait_for_mask(
    ch: Any, cluster: str, table: str, earlier: dict[str, reclaim_store.Mask], deadline: float
) -> None:
    """Wait until the mask sent after `earlier` was read is done. A killed mask leaves
    system.mutations unfinished, and its parts may still hold the masked rows: that raises
    RuntimeError, and a mask still running past `deadline` _MaskRuns."""
    seen = False
    while True:
        masks = await _until_answered(deadline, reclaim_store.masks, ch, table, cluster)
        mine = [mask.done for mutation, mask in masks.items() if mutation not in earlier]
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
