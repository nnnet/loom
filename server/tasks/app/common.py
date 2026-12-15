"""What every task inbox handler shares: refusals, the caller's identity,
row <-> payload, the loaders, and the write that records a transition.

The handlers are split by what they serve: ``inboxes`` (inbox.*), ``trust``
(who may post and in which mode), ``transitions`` (task.* writes, the state
machine), ``reads`` (task.* reads) and ``sweep`` (the sweeper's
transitions). SQL lives in ``server.tasks.store.repo``.

Authorization has three sides and every handler names which one it takes:

* **owner side** — writer on the inbox's ``owner_namespace``: pull, claim,
  accept, and every transition of a task in the inbox.
* **poster side** — the principal that created the task (``from_subject``):
  may read it, cancel it while nobody owns it, and answer a block on the
  sender.
* **id-addressed reads** answer ``found = false`` on refusal.

Every transition writes one ``task_events`` row and one new ``tasks``
version row carrying every column (the ReplacingMergeTree rule), then wakes
the long polls that may care. Under the Postgres authority a transition is one
UPDATE of the task's row, guarded on what its handler read, committed with its
event's row in ``loom.task_outbox``; a guard that finds the task moved writes
nothing, and the handler runs again from a new read (`task_write`).
"""

from __future__ import annotations

import functools
import json
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any, cast, overload

from fastapi import HTTPException

from server.core import pg
from server.core.datetimes import UNIX_EPOCH
from server.core.datetimes import utc_now as _now
from server.core.errors import PreconditionFailedError
from server.identity.app.request_scope import request_narrowed
from server.identity.domain.read_scope import ReadFilters
from server.operations.base import Role
from server.tasks.api.models_task import (
    InboxPayload,
    PolicyPayload,
    TaskEventPayload,
    TaskPayload,
)
from server.tasks.app import wakeups as task_wakeups
from server.tasks.domain.reminders import REMINDER_KIND, REMINDER_SUBJECT, is_reminder
from server.tasks.store import pg_task_outbox, pg_tasks
from server.tasks.store import repo as repo
from server.tasks.store.rows import InboxRow, PolicyRow, TaskEventRow, TaskRow

log = logging.getLogger(__name__)

TERMINAL = frozenset({"done", "wont_do", "failed", "cancelled"})
EDITABLE = frozenset({"triage", "todo", "blocked", "deferred"})


# ============================================================
# errors
# ============================================================


def _err(status: int, code: str, message: str, **extra: Any) -> HTTPException:
    detail: dict[str, Any] = {"code": code, "message": message}
    detail.update(extra)
    return HTTPException(status_code=status, detail=detail)


async def _role_refused(message: str, role: Role, org: str, namespace: str) -> HTTPException:
    """`authz.scope_refusal` as the tasks plane answers: an HTTPException."""
    from server.auth.authz import scope_refusal

    refused = await scope_refusal(message, role, org, namespace)
    return _err(403, "AUTH_INSUFFICIENT", refused.message)


def _not_found() -> HTTPException:
    return _err(404, "RESOURCE_NOT_FOUND", "task not found")


def _invalid(message: str, **extra: Any) -> HTTPException:
    return _err(422, "VALIDATION_FAILED", message, **extra)


def _conflict(code: str, message: str, **extra: Any) -> HTTPException:
    return _err(409, code, message, **extra)


class TaskMoved(Exception):
    """Under the Postgres authority, a write whose guard found the task changed since its
    handler read it: nothing was written, and the handler runs again (`task_write`)."""


# How many times a write handler runs before a task that moved under each run answers
# 409. Not a setting: each run reads the task again, so only another write landing
# between every read and its write keeps one from passing.
MOVED_RUNS = 3
# The request fields a task write stores in a column of its own: under the Postgres
# authority one holding text Postgres cannot store answers 422 (`task_write`). A `note`
# goes to the event alone, as JSON text, so it is never refused.
_STORED_FIELDS = (
    "title",
    "kind",
    "reason",
    "blocked_on",
    "origin",
    "idempotency_key",
    "from_subject",
    "agent",
)


def task_write[I, O](handler: Callable[[I], Awaitable[O]]) -> Callable[[I], Awaitable[O]]:
    """A `task.*` write handler. Under the Postgres authority a request field bound for a
    column that holds text Postgres cannot store answers 422 naming the field, before any
    statement, and a write whose guard found the task moved (`TaskMoved`) runs the
    handler again: the new run reads the task again and answers as a call made after the
    other write, a refusal of its checks included. ClickHouse-only runs the handler as
    it is."""

    @functools.wraps(handler)
    async def run(input: I) -> O:
        if not pg.enabled():
            return await handler(input)
        pg_tasks.refuse_unstorable({f: getattr(input, f, None) for f in _STORED_FIELDS})
        for _ in range(MOVED_RUNS):
            try:
                return await handler(input)
            except TaskMoved:
                continue
        raise PreconditionFailedError("the task changed under each try of this write; retry")

    return run


def _triage_next(inbox: InboxRow | None) -> str:
    """Who moves a triaged task, and with which op. Loom never moves it: the owner decides."""
    owner = f"agent {inbox['owner_agent']!r}" if inbox else "the inbox's owner agent"
    ns = f" on {inbox['owner_namespace']!r}" if inbox else ""
    return (
        f"it waits for the inbox owner ({owner}, or a person with write{ns}) to task.accept "
        "or task.wont_do it; the poster may task.cancel it; to skip triage for this poster "
        "the owner sets inbox.policy_set mode=auto"
    )


def _state_next(task: TaskRow, inbox: InboxRow | None = None) -> str:
    """The next step from ``task``'s state, named by op, for a refusal."""
    status = str(task.get("status") or "")
    if status == "triage":
        return _triage_next(inbox)
    if status == "todo":
        return "task.pull (or task.claim with its task_id) takes it"
    if status == "in_progress":
        owner = task.get("owner") or "?"
        fence = int(task.get("fence") or 0)
        return (
            f"it is owned by {owner!r} under fence {fence}; the owner ends it with "
            "task.complete / task.fail / task.defer, passing that fence"
        )
    if status == "blocked":
        return "task.unblock returns it to todo"
    if status == "deferred":
        return "task.resume returns it to todo (it also returns by itself at resume_at)"
    if status in ("failed", "wont_do", "cancelled"):
        return "it is finished; a person on the owner side may task.reopen it"
    if status == "done":
        return "it is finished"
    return "task.get shows its state"


async def _state_conflict(code: str, task: TaskRow, *, want: str = "") -> HTTPException:
    """A 409 that says the state, who can move it and the next op, instead of
    a bare "task is 'triage'" the caller can only guess past."""
    inbox = None
    if task.get("status") == "triage":
        inbox = await _load_inbox_or_none(str(task.get("org") or ""), str(task.get("inbox") or ""))
    status = str(task.get("status") or "")
    head = f"task is {status!r}" + (f"; {want}" if want else "")
    nxt = _state_next(task, inbox)
    return _conflict(code, f"{head}. Next: {nxt}", state=status, next=nxt)


# ============================================================
# identity
# ============================================================


# ClickHouse DateTime ends in 2106; a "never" from a caller is clamped so a
# far-future not_before or deadline is stored rather than refused as a 500.
_DATETIME_MAX = datetime(2105, 12, 31, 23, 59, 59)


@overload
def _naive(dt: datetime) -> datetime: ...
@overload
def _naive(dt: None) -> None: ...
@overload
def _naive(dt: datetime | None) -> datetime | None: ...
def _naive(dt: datetime | None) -> datetime | None:
    """ClickHouse DateTime columns are written naive-UTC; a tz-aware value
    from the body is converted, a naive one is taken as UTC."""
    if dt is None:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return min(dt, _DATETIME_MAX)


def _caller_subject(fallback: str = "") -> str:
    from server.auth.context import current_auth

    auth = current_auth()
    if auth is not None and auth.subject:
        return str(auth.subject)
    return fallback


def _warning_read_filters() -> ReadFilters | None:
    """An incomplete identity hides warnings while shared task reads remain available."""
    from server.auth.context import current_auth
    from server.core.errors import IdentityIncompleteError
    from server.identity.domain.read_scope import request_read_filters

    try:
        return request_read_filters(current_auth())
    except IdentityIncompleteError:
        return None


def _actor(fallback: str) -> str:
    from server.memory.app.provenance import writer_actor

    return writer_actor(fallback=fallback) or fallback


def _caller_is_human() -> bool:
    from server.auth.context import current_auth

    auth = current_auth()
    if auth is None:
        return False
    return not auth.is_service_account


async def _owner_check(org: str, namespace: str) -> tuple[bool, bool]:
    """(on the owner side, refused unverified): the owner-side check without
    marking, for an op that also admits the poster; the op calls
    `_owner_refusal` where that check alone refused."""
    from server.auth.fail_closed import reset, unreadable

    reset()
    owner_side = await _in_scope(org, namespace, write=True, hides_answer=False)
    return owner_side, not owner_side and unreadable()


def _owner_refusal(unverified: bool) -> None:
    """The owner check alone refused: when it could not read what it needed,
    the refusal is the server's."""
    if unverified:
        from server.auth.fail_closed import note_answered_unverified

        note_answered_unverified()


async def _in_scope(org: str, namespace: str, *, write: bool, hides_answer: bool = True) -> bool:
    """`row_in_scope` at the role a side needs (`hides_answer`: see there)."""
    from server.auth.authz import row_in_scope

    return await row_in_scope(
        org, namespace, Role.WRITER if write else Role.VIEWER, hides_answer=hides_answer
    )


async def _require_owner_side(org: str, namespace: str) -> None:
    if not await _in_scope(org, namespace, write=True):
        message = "not a writer on the inbox's owner namespace"
        raise await _role_refused(message, Role.WRITER, org, namespace)


async def _require_admin_side(org: str, namespace: str) -> None:
    from server.auth.authz import row_in_scope

    if not await row_in_scope(org, namespace, Role.ADMIN):
        message = "not an admin of the inbox's owner namespace"
        raise await _role_refused(message, Role.ADMIN, org, namespace)


def _is_poster(task: TaskRow, subject: str) -> bool:
    # A reminder has no poster side: a token whose subject is spelled as the process
    # that posts it reads and cancels nothing through the poster's way in.
    if is_reminder(task):
        return False
    return bool(subject) and task.get("from_subject") == subject


def _poster_cursor_subject(fallback: str = "") -> str:
    """The subject whose posted tasks a poster cursor follows. The cursor is keyed by the
    subject alone and an event names no kind, so the reminder process's subject has none:
    it would hold the events of every reminder in the org."""
    subject = _caller_subject(fallback)
    if not subject:
        raise _invalid("no caller subject; name from_subject in dev mode")
    if subject == REMINDER_SUBJECT:
        raise _invalid(f"the subject {REMINDER_SUBJECT!r} has no poster cursor")
    return subject


# ============================================================
# row <-> payload
# ============================================================


def _loads(text: Any, default: Any) -> Any:
    if not text:
        return default
    if isinstance(text, dict | list):
        return text
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return default


def _payload(row: TaskRow) -> TaskPayload:
    return TaskPayload(
        task_id=str(row["task_id"]),
        org=row["org"],
        inbox=row["inbox"],
        namespace=row["namespace"],
        kind=row["kind"],
        priority=int(row["priority"]),
        disclosure=row["disclosure"],
        status=row["status"],
        reason=row.get("reason") or "",
        blocked_on=row.get("blocked_on") or "",
        not_before=row.get("not_before"),
        resume_at=row.get("resume_at"),
        deadline=row.get("deadline"),
        defer_count=int(row.get("defer_count") or 0),
        title=row["title"],
        brief=_loads(row.get("brief"), {}),
        from_agent=row["from_agent"],
        from_subject=row.get("from_subject") or "",
        origin=row.get("origin") or "",
        parent_task_id=str(row["parent_task_id"]) if row.get("parent_task_id") else None,
        owner=row.get("owner") or "",
        attempt=int(row.get("attempt") or 0),
        fence=int(row.get("fence") or 0),
        lease_until=row.get("lease_until"),
        outcome=_loads(row.get("outcome"), {}),
        last_actor=row.get("last_actor") or "",
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        version=int(row["version"]),
    )


def _event_payload(row: TaskEventRow) -> TaskEventPayload:
    return TaskEventPayload(
        seq=int(row["seq"]),
        task_id=str(row["task_id"]),
        inbox=row["inbox"],
        event=row["event"],
        from_status=row.get("from_status") or "",
        to_status=row.get("to_status") or "",
        actor=row.get("actor") or "",
        agent=row.get("agent") or "",
        fence=int(row.get("fence") or 0),
        version=int(row.get("version") or 0),
        reason=row.get("reason") or "",
        patch=_loads(row.get("patch"), {}),
        note=row.get("note") or "",
        ts=row["ts"],
    )


def _inbox_payload(row: InboxRow) -> InboxPayload:
    return InboxPayload(
        org=row["org"],
        inbox=row["inbox"],
        owner_agent=row["owner_agent"],
        owner_namespace=row["owner_namespace"],
        description=row.get("description") or "",
        posters=list(row.get("posters") or []),
        accept_disclosure=list(row.get("accept_disclosure") or []),
        default_lease_seconds=int(row["default_lease_seconds"]),
        max_attempts=int(row["max_attempts"]),
        max_defers=int(row["max_defers"]),
        triage_escalate_after_seconds=int(row["triage_escalate_after_seconds"]),
        webhook_url=row.get("webhook_url") or "",
        created_by=row.get("created_by") or "",
        owner_subject=owner_subject(row),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        version=int(row["version"]),
    )


def _policy_payload(row: PolicyRow) -> PolicyPayload:
    return PolicyPayload(
        org=row["org"],
        inbox=row["inbox"],
        poster=row["poster"],
        kind=row["kind"],
        mode=row["mode"],
        require_evidence=list(row.get("require_evidence") or []),
        set_by=row.get("set_by") or "",
        set_at=row["set_at"],
        version=int(row["version"]),
    )


# ============================================================
# writes: one event + one version row; the loaders
# ============================================================


def _new_version(task: TaskRow, version: int, **changes: Any) -> TaskRow:
    """The next version row: every column of the current row, the changes
    applied, ``version``/``updated_at`` advanced. Datetimes are written naive
    UTC (the driver reads a naive value as UTC on insert here)."""
    row: dict[str, Any] = {c: task.get(c) for c in repo.TASK_FIELDS}
    row.update(changes)
    row["version"] = version
    row["updated_at"] = _naive(_now())
    for col in ("not_before", "resume_at", "deadline", "lease_until", "created_at"):
        row[col] = _naive(row.get(col))
    row["task_id"] = str(row["task_id"])
    row["parent_task_id"] = str(row["parent_task_id"]) if row.get("parent_task_id") else None
    row["is_deleted"] = int(row.get("is_deleted") or 0)
    return cast(TaskRow, row)


async def _record(
    task: TaskRow,
    *,
    event: str,
    actor: str,
    agent: str,
    reason: str = "",
    note: str = "",
    patch: dict[str, Any] | None = None,
    source_class: str = "",
    owned: tuple[str, int] | None = None,
    **changes: Any,
) -> tuple[TaskRow, int]:
    """Apply ``changes`` as a new version row and log the transition. Returns
    the new row and the event's ``seq``. Wakes the inbox's pulls and the
    poster's updates cursor.

    Under the Postgres authority the UPDATE is guarded on the version ``task`` was read
    at or, for an owner's write, ``owned`` (the caller's agent and fence) on the lease
    as `_load_owned` checks it, and commits with the event's outbox row; a guard that
    finds the task moved raises `TaskMoved`."""
    if pg.enabled():
        changes = _with_reason(task, reason, changes)
        async with pg_tasks.writing() as w:
            if owned is None:
                new = await pg_tasks.transition(w, task, changes, actor=actor)
            else:
                new = await pg_tasks.owner_write(
                    w,
                    task["org"],
                    str(task["task_id"]),
                    agent=owned[0],
                    fence=owned[1],
                    actor=actor,
                    changes=changes,
                )
            if new is None:
                raise TaskMoved
            seq = int(new["version"])
            await pg_task_outbox.insert(
                w.conn,
                [
                    _event_row(
                        new,
                        seq,
                        from_status=str(task.get("status") or ""),
                        event=event,
                        actor=actor,
                        agent=agent,
                        reason=reason,
                        note=note,
                        patch=patch,
                        source_class=source_class,
                    )
                ],
            )
        _wake(new)
        return new, seq
    row, seq = await _next_row(task, actor=actor, reason=reason, **changes)
    await repo.insert_task_version(row)
    await _log_transition(
        task,
        row,
        seq,
        event=event,
        actor=actor,
        agent=agent,
        reason=reason,
        note=note,
        patch=patch,
        source_class=source_class,
    )
    return row, seq


def _with_reason(task: TaskRow, reason: str, changes: dict[str, Any]) -> dict[str, Any]:
    """`changes` with the row's reason as `_next_row` sets it: a status change carries
    the event's reason unless the write names one."""
    if "reason" in changes or changes.get("status", task.get("status")) == task.get("status"):
        return changes
    return {**changes, "reason": reason}


async def _next_row(
    task: TaskRow, *, actor: str, reason: str = "", **changes: Any
) -> tuple[TaskRow, int]:
    """The new version row for ``changes`` and its ``seq``, not yet inserted."""
    from_status = str(task.get("status") or "")
    # The server's clock, so every replica stamps one event order (the cursor).
    seq = await repo.server_version(int(task.get("version") or 0))
    row = _new_version(task, seq, **changes, last_actor=actor)
    to_status = str(row["status"])
    if "reason" in changes:
        row["reason"] = changes["reason"]
    elif to_status != from_status:
        # A status change carries the event's reason on the row (empty on a
        # move back to the happy path: resume, unblock, accept), so the board
        # can filter by it; a note or heartbeat leaves the row's reason alone.
        row["reason"] = reason
    return row, seq


async def _log_transition(
    task: TaskRow,
    row: TaskRow,
    seq: int,
    *,
    event: str,
    actor: str,
    agent: str,
    reason: str = "",
    note: str = "",
    patch: dict[str, Any] | None = None,
    source_class: str = "",
) -> None:
    """The event for the move from ``task`` to the inserted ``row``, and the wakeups.
    ``source_class`` is set by a write Loom itself makes; a caller's transition leaves
    the column at its default."""
    await repo.insert_event(
        _event_row(
            row,
            seq,
            from_status=str(task.get("status") or ""),
            event=event,
            actor=actor,
            agent=agent,
            reason=reason,
            note=note,
            patch=patch,
            source_class=source_class,
        )
    )
    _wake(row)


def _event_row(
    row: TaskRow,
    seq: int,
    *,
    from_status: str,
    event: str,
    actor: str,
    agent: str,
    reason: str = "",
    note: str = "",
    patch: dict[str, Any] | None = None,
    source_class: str = "",
) -> TaskEventRow:
    """The event of a move from `from_status` to the written ``row``."""
    event_row: TaskEventRow = {
        "org": row["org"],
        "inbox": row["inbox"],
        "namespace": row["namespace"],
        "task_id": row["task_id"],
        "seq": seq,
        "event": event,
        "from_status": from_status,
        "to_status": str(row["status"]),
        "actor": actor,
        "agent": agent,
        "from_subject": row.get("from_subject") or "",
        "fence": int(row.get("fence") or 0),
        "version": seq,
        "reason": reason,
        "patch": json.dumps(patch or {}, sort_keys=True, default=str),
        "note": note,
        "ts": datetime.fromtimestamp(seq / 1_000_000, UTC).replace(tzinfo=None),
    }
    if source_class:
        event_row["source_class"] = source_class
    return event_row


def _wake(row: TaskRow) -> None:
    """The long polls of the row's inbox and of its poster."""
    task_wakeups.notify(
        task_wakeups.inbox_key(row["org"], row["inbox"]),
        task_wakeups.poster_key(row["org"], row.get("from_subject") or ""),
    )


async def _inbox_row(org: str, inbox: str, *, cached: bool) -> InboxRow | None:
    if cached and pg.enabled():
        return await repo.fetch_inbox_row_cached(org, inbox)
    return await repo.fetch_inbox_row(org, inbox)


async def _load_inbox(org: str, inbox: str, *, cached: bool = False) -> InboxRow:
    """The inbox; `cached`: from this process's copy under the Postgres authority, for
    the ops that read only its owner namespace, lease length, claimant and defer cap
    (`repo.fetch_inbox_row_cached`)."""
    row = await _inbox_row(org, inbox, cached=cached)
    if row is None:
        raise _err(404, "RESOURCE_NOT_FOUND", f"inbox {inbox!r} is not registered")
    return row


async def _load_readable_inbox(org: str, inbox: str, *, cached: bool = False) -> InboxRow:
    """The inbox, for a read addressed by its name. A caller who may not read
    the owner namespace gets the unregistered-name 404, not a 403: the name is
    guessable, and a distinct refusal would confirm which inboxes exist."""
    row = await _inbox_row(org, inbox, cached=cached)
    if row is None or not await _in_scope(org, row["owner_namespace"], write=False):
        raise _err(404, "RESOURCE_NOT_FOUND", f"inbox {inbox!r} is not registered")
    return row


async def _load_inbox_or_none(org: str, inbox: str) -> InboxRow | None:
    try:
        return await repo.fetch_inbox_row(org, inbox)
    except Exception:  # noqa: BLE001 — a refusal's wording must not fail the refusal
        return None


def owner_subject(inbox: InboxRow) -> str:
    """The subject that registered the inbox, read from ``created_by``
    (``human:<subject>`` / ``process:<subject>``, stamped from the token).
    "" for an unattributed row (an unauthenticated stack)."""
    from server.memory.domain.trust import HUMAN_PREFIX, PROCESS_PREFIX

    created_by = str(inbox.get("created_by") or "")
    for prefix in (HUMAN_PREFIX, PROCESS_PREFIX):
        if created_by.startswith(prefix):
            return created_by[len(prefix) :]
    return ""


def _hidden_reminder(task: TaskRow) -> bool:
    """A reminder's brief names the accounts that should act: a request whose read scope
    is one user or one session reads none, from a read or from the answer of a write."""
    return is_reminder(task) and request_narrowed()


def _hidden_kinds() -> list[str] | None:
    """The kinds an inbox list or pull leaves out: the reminder, for a request
    `_hidden_reminder` hides it from, so it is neither listed nor leased."""
    return [REMINDER_KIND] if request_narrowed() else None


async def _load_task(org: str, task_id: str) -> TaskRow:
    """The row a write starts from, or the missing-task answer: for an unknown id, and for
    a reminder the request may not read (`_hidden_reminder`)."""
    task = await repo.fetch_task(org, task_id)
    if task is None or _hidden_reminder(task):
        raise _not_found()
    return task


async def _load_task_owner_side(org: str, task_id: str) -> TaskRow:
    task = await _load_task(org, task_id)
    if not await _in_scope(org, task["namespace"], write=True):
        # A refusal must not confirm the id exists.
        raise _not_found()
    return task


async def _load_owned(org: str, task_id: str, *, agent: str, fence: int) -> TaskRow:
    task = await _load_task_owner_side(org, task_id)
    if task["status"] != "in_progress":
        raise await _state_conflict("TASK_NOT_IN_PROGRESS", task, want="this write needs the lease")
    if int(task.get("fence") or 0) != int(fence):
        raise _conflict(
            "TASK_FENCE_STALE",
            "the lease this fence belonged to is over",
            current_fence=int(task.get("fence") or 0),
            owner=task.get("owner") or "",
        )
    if agent != "-" and task.get("owner") not in ("", agent):
        raise _conflict("TASK_OWNED_ELSEWHERE", f"task is owned by {task.get('owner')!r}")
    return task


async def _release_lease(task: TaskRow, *, status: str) -> None:
    if pg.enabled():
        return  # the lease is the task row's own columns, which the transition sets
    backend = await repo.lease_backend()
    await backend.set_owner(
        str(task["task_id"]),
        fence=int(task.get("fence") or 0),
        owner="",
        lease_until=_naive(UNIX_EPOCH),
        status=status,
    )


async def _drop_lease(task: TaskRow) -> None:
    if pg.enabled():
        return  # the lease is the task row's own columns, which the transition sets
    backend = await repo.lease_backend()
    await backend.delete(str(task["task_id"]))


async def _readable(task: TaskRow) -> bool:
    if _hidden_reminder(task):
        return False
    # The poster's way in needs no read, so the owner check, last, decides alone.
    if _is_poster(task, _caller_subject()):
        return True
    return await _in_scope(task["org"], task["namespace"], write=False)
