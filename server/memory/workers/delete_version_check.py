"""Finish the checks memory.delete_version owes after its tombstone.

Runs the checks a memory.delete_version 503 left owed, under the key lock, as the delete
would have (`handlers.rerun_delete_check`). Running a check twice is harmless. Under
Postgres the checks of one pass share one wait for ClickHouse (LOOM_PG_PROJECTION_WAIT_MS):
while it lags, a check that finds its key unpublished fails at once instead of holding its
key's lock for a wait of its own.

ClickHouse-only reads the owed checks from loom.delete_version_checks. Under Postgres each
check is a job of kind `delete_version_check` (`pg_delete_checks`): a pass claims one at a
time, org after org, and runs it under the job's lease, which bounds every ClickHouse write
of the run, so an erasure that fenced the job waits out exactly that lease. The lease is not
renewed: a renewal cannot widen a bound the run's writes already entered. A run that ends at
or past the lease's end may have had a write refused, so its job is failed and runs again
instead of being completed. A run that fails once its job is 30 days old (`KEPT`) fails it
for good, as ClickHouse-only's TTL drops an owed row then. The retention worker
(`pg_retention_sweep`) deletes the kind's finished and expired jobs.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable
from datetime import UTC, datetime
from typing import Any

from server.core import jobs, pg, pg_lease
from server.core.error_summary import error_summary
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

# Longer than a check's run: the pass's shared ClickHouse wait, a few reads, the retirement
# writes and the announce. A run sends nothing past it.
_LEASE_S = 120.0  # not a setting: the bound past which a run sends nothing


async def run_pass() -> int:
    """Run the owed checks one pass takes; the number finished."""
    if pg.enabled():
        return await _run_jobs()
    import server.memory.store as memory_repo
    from server.memory.app.handlers import rerun_delete_check
    from server.memory.store import key_write_lock

    with record_pass("delete_version_check") as rec:
        owed = await memory_repo.pending_delete_checks(
            older_than_seconds=settings.delete_version_check_grace_seconds,
            limit=settings.delete_version_check_batch_size,
        )
        finished = 0
        deadline = time.monotonic() + settings.pg_projection_wait_ms / 1000
        for check in owed:
            try:
                async with key_write_lock.key_write_locks.hold(
                    check["org"],
                    check["namespace"],
                    check["agent"],
                    check["user_id"],
                    check["session_id"],
                    check["memory_key"],
                ):
                    await rerun_delete_check(check, deadline=deadline)
                finished += 1
            except Exception as e:  # noqa: BLE001 — one key's check must not stop the others
                pass_context.note_failure(e, "delete_version_check")
        rec.outcome = {"owed": len(owed), "finished": finished}
    if not owed:
        pass_context.mark_idle()
    elif finished:
        log.info("delete_version_check: finished %d of %d owed checks", finished, len(owed))
    return finished


async def _run_jobs() -> int:
    """A pass under Postgres: up to `delete_version_check_batch_size` jobs, claimed one at a
    time with the orgs taking turns; the number finished."""
    from server.memory.store import pg_delete_checks

    with record_pass("delete_version_check") as rec:
        taken = finished = 0
        after = None
        wait_until = time.monotonic() + settings.pg_projection_wait_ms / 1000
        while taken < settings.delete_version_check_batch_size:
            pass_context.check_stop()
            after, claimed = await jobs.claim(
                pg_delete_checks.KIND, limit=1, lease_s=_LEASE_S, after=after
            )
            if not claimed:
                break
            taken += 1
            finished += await _run_job(claimed[0], wait_until)
        rec.outcome = {"owed": taken, "finished": finished}
    if not taken:
        pass_context.mark_idle()
    elif finished:
        log.info("delete_version_check: finished %d of %d owed checks", finished, taken)
    return finished


async def _run_job(job: jobs.Job, wait_until: float) -> int:
    """Run the job's check under its lease and end the job; 1 when the check finished."""
    from server.memory.app.handlers import rerun_delete_check
    from server.memory.store import key_write_lock, pg_delete_checks

    # A check still failing once its job is `KEPT` old fails for good, and the retention sweep
    # deletes it.
    expired = datetime.now(UTC) - job.created_at >= pg_delete_checks.KEPT
    retry_s = None if expired else settings.delete_version_check_interval_seconds
    check = pg_delete_checks.check_of(job.org, job.namespace, job.payload)
    try:
        async with key_write_lock.key_write_locks.hold(
            check["org"],
            check["namespace"],
            check["agent"],
            check["user_id"],
            check["session_id"],
            check["memory_key"],
        ):
            with pg_lease.leased(job.deadline):
                await rerun_delete_check(check, deadline=min(wait_until, job.deadline))
    except Exception as e:  # noqa: BLE001 — one key's check must not stop the others
        pass_context.note_failure(e, "delete_version_check")
        await _end(jobs.fail(job, error_summary(e), retry_after_s=retry_s))
        return 0
    if time.monotonic() >= job.deadline:
        # Its writes are best-effort: one the lease's end refused was logged, not raised.
        await _end(jobs.fail(job, "the run outlasted its lease", retry_after_s=retry_s))
        return 0
    return int(await _end(jobs.complete(job)))


async def _end(ending: Awaitable[Any]) -> bool:
    """The job's end, unless the run no longer holds it: an erasure fenced it, or another
    claim took it once its lease passed. False when the run no longer held it."""
    try:
        await ending
    except jobs.JobLost as e:
        log.info("delete_version_check: %s", e)
        return False
    return True
