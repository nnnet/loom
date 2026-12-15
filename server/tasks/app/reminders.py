"""The reminder task as the reminder worker reads, posts and cancels it.

A reminder is posted by Loom, not through `task.create`: the namespace's admin chose the
inbox, so the poster rules of the inbox (policies, daily caps, `accept_disclosure`) do
not apply. Its brief names accounts, so every write is made inside the fence the org's
task erasure takes: an erasure in flight wins over the post, and a cancel never writes a
row an erasure removed.

Under the Postgres authority a post is one commit of the task row and its created
event's outbox row, so no post is left to finish, and a cancel is a version-guarded
UPDATE: a write that landed since its read leaves the reminder as it is.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast

from server.core import lease_writes, pg
from server.core.datetimes import utc_now as _now
from server.core.errors import PreconditionFailedError
from server.knowledge.app import gaps
from server.observability.budget_notifications import writer_lease_name
from server.tasks.app.budget_notifications import inbox_owned_by
from server.tasks.app.common import (
    TERMINAL,
    TaskMoved,
    _drop_lease,
    _event_row,
    _loads,
    _log_transition,
    _naive,
    _next_row,
    _record,
    _wake,
)
from server.tasks.app.transitions import _backfill_created_event, _one_create_per_key
from server.tasks.domain.reminders import REMINDER_AGENT, REMINDER_KIND, REMINDER_SUBJECT
from server.tasks.store import pg_task_outbox, pg_tasks
from server.tasks.store import reminders as store
from server.tasks.store import repo as repo
from server.tasks.store.rows import TaskRow

# How many open reminders of one inbox a pass reads: a week posts one and cancels the
# one before it, so more than a few is a pile a later pass works off.
_OPEN_READ = 10


async def week_reminder(org: str, inbox: str, key: str) -> TaskRow | None:
    """The reminder posted into `inbox` under the week's `key`, in any status."""
    return await repo.fetch_task_by_idempotency_key(org, inbox, REMINDER_SUBJECT, key)


async def open_reminders(org: str, namespace: str, inbox: str) -> list[TaskRow]:
    """The reminders of `namespace` in `inbox` that still wait and nobody owns."""
    rows = await repo.list_tasks(
        org,
        inbox=inbox,
        namespace=namespace,
        statuses=["blocked"],
        kinds=[REMINDER_KIND],
        from_subject=REMINDER_SUBJECT,
        limit=_OPEN_READ,
    )
    # `list_tasks` reads an empty owner as no filter.
    return [row for row in rows if not row.get("owner")]


@dataclass(frozen=True, slots=True)
class LastReminder:
    """A reminder as a report names it: its id, the week its brief was posted for ('' for
    a brief that does not say), its status and when it was posted. No account."""

    task_id: str
    week: str
    status: str
    created_at: datetime


async def last_reminder(org: str, namespace: str, inbox: str) -> LastReminder | None:
    """The newest reminder of `namespace` in `inbox`, in any status; None when none was
    posted there. The read names the namespace, so an inbox another namespace owns now
    shows none of that namespace's tasks."""
    rows = await repo.list_tasks(
        org,
        inbox=inbox,
        namespace=namespace,
        kinds=[REMINDER_KIND],
        from_subject=REMINDER_SUBJECT,
        limit=1,
        newest_first=True,
    )
    if not rows:
        return None
    row = rows[0]
    brief = _loads(row.get("brief"), {})
    week = brief.get("week") if isinstance(brief, dict) else ""
    return LastReminder(
        task_id=str(row["task_id"]),
        week=str(week or ""),
        status=str(row["status"]),
        created_at=row["created_at"],
    )


async def post_weekly(
    org: str,
    namespace: str,
    inbox: str,
    *,
    key: str,
    title: str,
    brief: dict[str, Any],
    read_at_s: int,
) -> bool:
    """Post the namespace's reminder of the week under `key`; False when nothing is
    posted: the fence is not available, the namespace no longer owns the inbox, an
    erasure of the namespace or of an account the brief names was unfinished at
    `read_at_s` or has finished since, or the week already holds a task."""
    accounts = {str(account) for account in brief.get("accounts") or []}
    async with AsyncExitStack() as stack:
        try:
            mark_uncertain = await stack.enter_async_context(
                lease_writes.fenced(writer_lease_name(org))
            )
        except lease_writes.FenceUnavailableError:
            return False
        if not await inbox_owned_by(org, namespace, inbox):
            return False
        if await gaps.erasure_since(org, namespace, read_at_s, accounts):
            return False
        try:
            await stack.enter_async_context(_one_create_per_key(org, inbox, REMINDER_SUBJECT, key))
        except PreconditionFailedError:
            return False
        if await week_reminder(org, inbox, key) is not None:
            return False
        task = _new_reminder(org, namespace, inbox, key=key, title=title, brief=brief)
        if pg.enabled():
            return await _post_pg(task, mark_uncertain, read_at_s=read_at_s, accounts=accounts)
        task_id = str(task["task_id"])
        start = cast(TaskRow, {**task, "status": ""})
        row, seq = await _next_row(start, actor=REMINDER_SUBJECT, status="blocked")
        # `posted` once the row, its lease row and its created event are written; `lost`
        # when the week's key holds another pass's row.
        posted = lost = False
        try:
            mark_uncertain(True)
            stored = await repo.insert_created_task(row)
            mark_uncertain(False)
            # A stored row of another id: another pass won, and its events are its own.
            lost = str(stored["task_id"]) != task_id
            if not lost:
                # The created event is the last write: a reminder that has one is whole,
                # and `finish_post` finishes one a killed process left without it.
                backend = await repo.lease_backend()
                await backend.ensure_row(task_id, org, inbox, 0)
                await _log_transition(
                    start,
                    row,
                    seq,
                    event="created",
                    actor=REMINDER_SUBJECT,
                    agent=REMINDER_AGENT,
                    patch={"kind": REMINDER_KIND, "blocked_on": "human"},
                    source_class="derived",
                )
                posted = True
        finally:
            # A post cut before its created event is taken back, so the next pass posts
            # the reminder whole: the week's key would otherwise stop it. A whole post
            # asks the ledger again: an erasure that began since the first answer may
            # have run its step before the row landed.
            cut = not (posted or lost)
            if cut or await gaps.erasure_since(org, namespace, read_at_s, accounts):
                await store.remove_posted(org, inbox, task_id)
                await _drop_lease(row)
                posted = False
        return posted


async def _post_pg(
    task: TaskRow, mark_uncertain: Callable[[bool], None], *, read_at_s: int, accounts: set[str]
) -> bool:
    """The post under the Postgres authority: the row and its created event in one commit,
    so a cut post wrote nothing or all of it. False when the week's key holds another
    pass's row, or when an erasure began since the first answer and the post is taken
    back."""
    org, namespace, inbox = task["org"], task["namespace"], task["inbox"]
    mark_uncertain(True)
    async with pg_tasks.writing() as w:
        row = await pg_tasks.create(w, {**task, "last_actor": REMINDER_SUBJECT})
        if row is not None:
            created = _event_row(
                row,
                int(row["version"]),
                from_status="",
                event="created",
                actor=REMINDER_SUBJECT,
                agent=REMINDER_AGENT,
                patch={"kind": REMINDER_KIND, "blocked_on": "human"},
                source_class="derived",
            )
            await pg_task_outbox.insert(w.conn, [created])
    mark_uncertain(False)
    if row is None:
        return False
    if await gaps.erasure_since(org, namespace, read_at_s, accounts):
        await store.remove_posted(org, inbox, str(row["task_id"]))
        return False
    _wake(row)
    return True


def _new_reminder(
    org: str, namespace: str, inbox: str, *, key: str, title: str, brief: dict[str, Any]
) -> TaskRow:
    """The row of a reminder, as `task.create` builds one for a task posted with no
    option: blocked on a human, so no agent pulls it and the sweep escalates nothing."""
    now = _naive(_now())
    return {
        "org": org,
        "inbox": inbox,
        "namespace": namespace,
        "task_id": str(uuid.uuid4()),
        "kind": REMINDER_KIND,
        "priority": 3,
        "disclosure": "internal",
        "status": "blocked",
        "reason": "",
        "blocked_on": "human",
        "not_before": None,
        "resume_at": None,
        "deadline": None,
        "defer_count": 0,
        "title": title,
        "brief": json.dumps(brief, sort_keys=True),
        "from_agent": REMINDER_AGENT,
        "from_subject": REMINDER_SUBJECT,
        "origin": "",
        "parent_task_id": None,
        "idempotency_key": key,
        "owner": "",
        "attempt": 0,
        "fence": 0,
        "lease_until": None,
        "outcome": "{}",
        "last_actor": "",
        "created_at": now,
        "updated_at": now,
        "version": 0,
        "is_deleted": 0,
    }


async def finish_post(task: TaskRow) -> bool:
    """Finish a reminder whose post a killed process cut after its row: write its lease
    row when it has none, then log its created event, in a post's order. The lease
    reconcile writes a lease row for a `todo` or `triage` task only, so a `blocked`
    reminder gets its row here; one that ended meanwhile takes none. False when the
    reminder has its created event, which a post writes last, or when nothing is
    written: the fence is not available, or the task, read again inside it, is gone.
    Under the Postgres authority a post's commit holds its created event: False."""
    if pg.enabled():
        return False
    org, task_id = str(task["org"]), str(task["task_id"])
    events = await repo.task_history(org, task_id, consistent=True)
    if any(e["event"] == "created" for e in events):
        return False
    async with AsyncExitStack() as stack:
        try:
            await stack.enter_async_context(lease_writes.fenced(writer_lease_name(org)))
        except lease_writes.FenceUnavailableError:
            return False
        current = await repo.fetch_task(org, task_id)
        if current is None:
            return False
        if current["status"] not in TERMINAL:
            backend = await repo.lease_backend()
            await backend.ensure_row(task_id, org, str(current["inbox"]), int(current["fence"]))
        return await _backfill_created_event(
            current, patch={"blocked_on": "human"}, source_class="derived"
        )


async def cancel_reminder(task: TaskRow, reason: str) -> bool:
    """Cancel a reminder nobody took up; False when nothing is written: the fence is not
    available, or the task, read again inside it, is gone, owned or no longer `blocked`."""
    org, task_id = str(task["org"]), str(task["task_id"])
    async with AsyncExitStack() as stack:
        try:
            mark_uncertain = await stack.enter_async_context(
                lease_writes.fenced(writer_lease_name(org))
            )
        except lease_writes.FenceUnavailableError:
            return False
        current = await repo.fetch_task(org, task_id)
        if current is None or current.get("owner") or current["status"] != "blocked":
            return False
        # The lease goes before the status row, so a claim racing this one finds none.
        await _drop_lease(current)
        mark_uncertain(True)
        try:
            await _record(
                current,
                event="cancelled",
                actor=REMINDER_SUBJECT,
                agent=REMINDER_AGENT,
                reason=reason,
                source_class="derived",
                status="cancelled",
                owner="",
                lease_until=None,
            )
        except TaskMoved:
            # Under the Postgres authority: a write landed since the read, and none of
            # this one did.
            mark_uncertain(False)
            return False
        mark_uncertain(False)
        return True
