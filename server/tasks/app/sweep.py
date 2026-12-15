"""The sweeper's transitions (run by ``server.tasks.workers.lease_sweep``).

Under the Postgres authority each kind of move is set-based: batches of
``pg_tasks.BATCH`` tasks, each one guarded UPDATE committed with its events' outbox
rows, until none is due or half the pass deadline has gone. A task row carries its own
lease, so there are no lease rows to reconcile.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

from server.core import org_registry, pg
from server.core.datetimes import utc_now as _now
from server.tasks.app.common import (
    TERMINAL,
    _event_row,
    _loads,
    _naive,
    _record,
    _release_lease,
    _wake,
)
from server.tasks.store import pg_task_outbox, pg_tasks
from server.tasks.store import repo as repo
from server.tasks.store.rows import InboxRow, TaskRow
from server.workers import pg_sweep

log = logging.getLogger(__name__)

SWEEP_ACTOR = "process:task_lease_sweep"
# A lease row or task written this recently may belong to a transition still in flight
# (a create between its task row and its lease row, a reopen between its two writes).
LEASE_RECONCILE_GRACE = timedelta(seconds=60)
# Under the Postgres authority, the expired leases one pass reads at most; the rest wait
# for the next pass. Not a setting: it bounds the pass's memory, about 100,000 rows of
# six columns, and a pass moves that many in seconds.
PG_DUE_LEASES = 100_000
# The stale triage tasks one pass reads per inbox at most, as ClickHouse-only's pass.
PG_TRIAGE_PER_INBOX = 200
# An inbox's max_attempts when it names none, as ClickHouse-only reads it.
DEFAULT_MAX_ATTEMPTS = 3


async def sweep_once(*, now: datetime | None = None, limit: int = 200) -> dict[str, int]:
    """Expired leases back to ``todo`` (or ``blocked`` on a human after the
    inbox's ``max_attempts``), deferred tasks past ``resume_at`` back to
    ``todo``, stale triage escalated once, and lease rows that disagree with
    their task put right (`reconcile_leases`). Returns counts per action."""
    at = now or _now()
    naive_now = _naive(at) or at
    counts = {"expired": 0, "blocked": 0, "resumed": 0, "escalated": 0, "leases": 0}
    refused = await org_registry.work_refused()
    if refused is None:
        return counts
    if pg.enabled():
        return await _sweep_pg(naive_now, refused, counts)
    found = await repo.sweep_candidates(now=naive_now, limit=limit, refused=refused)
    inboxes: dict[tuple[str, str], InboxRow | None] = {}

    async def _inbox(org: str, name: str) -> InboxRow | None:
        k = (org, name)
        if k not in inboxes:
            inboxes[k] = await repo.fetch_inbox_row(org, name)
        return inboxes[k]

    for task in found["expired"]:
        if not org_registry.takes_work(task["org"], refused):
            continue
        inbox = await _inbox(task["org"], task["inbox"])
        max_attempts = int((inbox["max_attempts"] if inbox else 0) or DEFAULT_MAX_ATTEMPTS)
        await _release_lease(task, status="todo")
        if int(task.get("attempt") or 0) >= max_attempts:
            await _record(
                task,
                event="lease_expired",
                actor=SWEEP_ACTOR,
                agent="task_lease_sweep",
                reason=f"lease expired {task.get('attempt')} times; owner {task.get('owner')!r}",
                status="blocked",
                blocked_on="human",
                owner="",
                lease_until=None,
            )
            counts["blocked"] += 1
        else:
            await _record(
                task,
                event="lease_expired",
                actor=SWEEP_ACTOR,
                agent="task_lease_sweep",
                reason=f"lease of {task.get('owner')!r} expired",
                status="todo",
                owner="",
                lease_until=None,
            )
            counts["expired"] += 1
    for task in found["resume"]:
        if not org_registry.takes_work(task["org"], refused):
            continue
        await _record(
            task,
            event="resumed",
            actor=SWEEP_ACTOR,
            agent="task_lease_sweep",
            status="todo",
            resume_at=None,
            reason="",
        )
        counts["resumed"] += 1
    for stale in found["stale_triage"]:
        if not org_registry.takes_work(stale["org"], refused):
            continue
        stale_task = await repo.fetch_task(stale["org"], str(stale["task_id"]))
        if stale_task is None or stale_task["status"] != "triage":
            continue
        outcome = _loads(stale_task.get("outcome"), {})
        if outcome.get("escalated_at"):
            continue
        outcome["escalated_at"] = naive_now.isoformat()
        await _record(
            stale_task,
            event="triage_escalated",
            actor=SWEEP_ACTOR,
            agent="task_lease_sweep",
            reason=f"unreviewed for more than {stale['after_s']} s",
            outcome=json.dumps(outcome, sort_keys=True, default=str),
        )
        counts["escalated"] += 1
    counts["leases"] = await reconcile_leases(naive_now, limit=limit, refused=refused)
    return counts


def _expired_reason(attempt: int, owner: str, *, blocked: bool) -> str:
    if blocked:
        return f"lease expired {attempt} times; owner {owner!r}"
    return f"lease of {owner!r} expired"


class _Moves:
    """The events of one kind of sweep move, inserted in each batch's transaction, and
    the long polls woken once the batch has committed."""

    def __init__(self, event: str, from_status: str, reasons: dict[str, str] | None = None):
        self.event = event
        self.from_status = from_status
        # A reason per task id; else the event takes the reason the row was given.
        self.reasons = reasons
        self.rows: list[TaskRow] = []

    async def on_batch(self, w: pg_tasks.Write, rows: list[TaskRow]) -> None:
        events = [
            _event_row(
                row,
                int(row["version"]),
                from_status=self.from_status,
                event=self.event,
                actor=SWEEP_ACTOR,
                agent="task_lease_sweep",
                reason=(self.reasons[str(row["task_id"])] if self.reasons else str(row["reason"])),
            )
            for row in rows
        ]
        await pg_task_outbox.insert(w.conn, events)
        self.rows += rows

    def wake(self) -> None:
        for row in self.rows:
            _wake(row)


async def _sweep_pg(
    now: datetime, refused: Sequence[str], counts: dict[str, int]
) -> dict[str, int]:
    """One pass under the Postgres authority: expired leases, then deferred tasks past
    resume_at, then stale triage, until each is done or half the pass deadline has gone.
    Every live inbox's max_attempts and triage threshold are read once."""
    until = pg_sweep.budget_end("task_lease_sweep")
    limits: dict[tuple[str, str], dict[str, Any]] = {
        (r["org"], r["inbox"]): r for r in await repo.inbox_limits()
    }

    due = []
    for lease in await pg_tasks.due_leases(refused, limit=PG_DUE_LEASES):
        inbox = limits.get((lease["org"], lease["inbox"]))
        max_attempts = int((inbox["max_attempts"] if inbox else 0) or DEFAULT_MAX_ATTEMPTS)
        attempt = int(lease["attempt"] or 0)
        blocked = attempt >= max_attempts
        reason = _expired_reason(attempt, str(lease["owner"]), blocked=blocked)
        due.append(
            pg_tasks.Expiry(
                lease["org"], str(lease["task_id"]), int(lease["fence"]), blocked, reason
            )
        )
    expired = _Moves("lease_expired", "in_progress")
    try:
        await pg_tasks.expire(due, actor=SWEEP_ACTOR, until=until, on_batch=expired.on_batch)
    finally:
        expired.wake()
    counts["blocked"] = sum(row["status"] == "blocked" for row in expired.rows)
    counts["expired"] = len(expired.rows) - counts["blocked"]

    resumed = _Moves("resumed", "deferred")
    try:
        counts["resumed"] = await pg_tasks.resume(
            refused, actor=SWEEP_ACTOR, until=until, on_batch=resumed.on_batch
        )
    finally:
        resumed.wake()

    thresholds = [
        (org, inbox, int(r["triage_escalate_after_seconds"] or 0))
        for (org, inbox), r in limits.items()
    ]
    stale = await pg_tasks.stale_triage(thresholds, refused, limit=PG_TRIAGE_PER_INBOX)
    escalations = []
    reasons = {}
    for task, after_s in stale:
        outcome = _loads(task.get("outcome"), {})
        outcome["escalated_at"] = now.isoformat()
        escalations.append(
            pg_tasks.Escalation(
                task["org"],
                str(task["task_id"]),
                int(task["version"]),
                json.dumps(outcome, sort_keys=True, default=str),
            )
        )
        reasons[str(task["task_id"])] = f"unreviewed for more than {after_s} s"
    escalated = _Moves("triage_escalated", "triage", reasons)
    try:
        counts["escalated"] = await pg_tasks.escalate(
            escalations,
            escalated_at=now,
            actor=SWEEP_ACTOR,
            until=until,
            on_batch=escalated.on_batch,
        )
    finally:
        escalated.wake()
    return counts


async def reconcile_leases(now: datetime, *, limit: int, refused: Sequence[str]) -> int:
    """The lease is a claim's only arbiter, and its rows are written from status reads
    nobody holds, so a race can leave one that disagrees with its task. Each pass makes
    three repairs, past the grace:

    - a todo or triage task with no lease row gets one at its fence;
    - an idle or expired row of a task that is gone or ended is deleted;
    - an idle or expired row at another fence than its task's (a claim cut off after
      winning holds one a fence ahead) is given back idle at the task's fence.

    Every write is guarded (insert if absent; update or delete only while the row is
    still held as read), so a pass racing a claim or a second copy of itself changes
    nothing it should not."""
    backend = await repo.lease_backend()
    missing, stray = await repo.lease_strays(
        before=now - LEASE_RECONCILE_GRACE, terminal=sorted(TERMINAL), limit=limit, refused=refused
    )
    repaired = 0
    for task in missing:
        if not org_registry.takes_work(task["org"], refused):
            continue
        try:
            if await backend.ensure_row(
                task["task_id"], task["org"], task["inbox"], int(task["fence"])
            ):
                repaired += 1
        except Exception as e:  # noqa: BLE001 — one stray row never stops the reconcile
            log.warning("task_lease_sweep: lease row of %s not written: %s", task["task_id"], e)
    for row in stray:
        held = int(row["lease_fence"])
        try:
            if not row["found"] or row["status"] in TERMINAL:
                done = await backend.delete_held(row["task_id"], row["owner"], fence=held)
            else:
                done = await backend.give_back(
                    row["task_id"], row["owner"], held_fence=held, fence=int(row["fence"])
                )
            repaired += int(done)
        except Exception as e:  # noqa: BLE001 — one stray row never stops the reconcile
            log.warning("task_lease_sweep: lease row of %s not repaired: %s", row["task_id"], e)
    return repaired
