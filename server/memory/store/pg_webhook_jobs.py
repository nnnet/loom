"""Memory webhook events under the Postgres authority: jobs of kind `webhook` in `loom.jobs`
(`server/core/jobs.py`), one an (event, webhook), its id the event id (`UUID.hex`, the
`webhook-id` a receiver drops a repeat by). The webhook id is its fairness and serial key:
one event of a webhook runs at a time, and its due events go oldest first. When the event
happened is the job's `created_at`.

The event's type, ids and version are top-level payload keys, and the key, actor and
request id are under `users[user_id]`, so a user's erasure finds the job. `memory.erased`
names no user and acts in namespace '', its webhook's namespace a payload key, so it is
no residue of that namespace and no later fence of it reaches it. The summary's
`delivery` holds the POSTs counted against `memory_webhook_max_attempts` and the last HTTP
status; `jobs.attempts` counts claims and is never shown.

The kind's own statements are here: the deadlines that give events up, and
webhook.deliveries' read. The claims and a run's writes are the jobs core's."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from server.core import jobs, pg
from server.core.datetimes import as_aware_utc

KIND = "webhook"
ERASED = "memory.erased"

# A job's state as the event's status, and back.
STATUS = {"ready": "pending", "running": "pending", "done": "delivered", "failed": "dead"}
STATES = {"pending": ["ready", "running"], "delivered": ["done"], "dead": ["failed"]}

# The deadlines: the open events of the webhooks named ($1, $2), and with $4 only those
# enqueued over $4 seconds ago, failed with the reason $3, each token raised. A running
# event is left to its run while its lease lasts; one whose lease passed has no run left to
# end it. The index's predicate is repeated as literal SQL, since a bound kind does not
# prove it under a generic plan.
_GIVE_UP = """
WITH gone AS (
    UPDATE loom.jobs j SET state = 'failed', token = j.token + 1, last_error = $3,
        lease_until = clock_timestamp(), finished_at = clock_timestamp(),
        updated_at = clock_timestamp()
    FROM unnest($1::text[], $2::text[]) AS k(org, fair_key)
    WHERE j.org = k.org AND j.kind = 'webhook' AND j.kind IN ('webhook', 'extraction')
      AND j.fair_key = k.fair_key AND j.state IN ('ready', 'running')
      AND (j.state = 'ready' OR j.lease_until <= now()){older}
    RETURNING 1)
SELECT count(*) FROM gone
"""
_OLDER = " AND j.created_at < now() - make_interval(secs => $4)"

# webhook.deliveries: the namespace's events on `jobs_by_namespace_kind`, and the org's
# `memory.erased` events (namespace '') that name it, newest first, each side its own page.
_SHOWN = (
    "j.id, j.fair_key, j.state, j.last_error, j.summary, j.payload, j.user_id, j.created_at, "
    "j.lease_until"
)
_DELIVERIES = """
SELECT * FROM (
    (SELECT {shown} FROM loom.jobs j
     WHERE j.org = $1 AND j.namespace = $2 AND j.kind = 'webhook' AND {where}
     ORDER BY j.created_at DESC, j.id DESC LIMIT $4)
    UNION ALL
    (SELECT {shown} FROM loom.jobs j
     WHERE j.org = $1 AND j.namespace = '' AND j.kind = 'webhook'
       AND j.payload->>'namespace' = $2 AND {where}
     ORDER BY j.created_at DESC, j.id DESC LIMIT $4)
) d ORDER BY created_at DESC, id DESC LIMIT $4
"""


def job_id(event_id: str) -> UUID | None:
    """The job id of an event id as a receiver and webhook.deliveries spell it, 32
    lowercase hex digits; None for any other text."""
    try:
        parsed = UUID(event_id)
    except (ValueError, TypeError, AttributeError):
        return None
    return parsed if parsed.hex == event_id else None


def new_job(row: Mapping[str, Any], *, summary: Mapping[str, Any] | None = None) -> jobs.NewJob:
    """An outbox row (`server.memory.store.webhooks.OUTBOX_COLS`) as its job."""
    erased = row["event_type"] == ERASED
    user_id = str(row["user_id"])
    payload: dict[str, Any] = {
        "event_type": str(row["event_type"]),
        "webhook_id": str(row["webhook_id"]),
        "memory_id": str(row["memory_id"]),
        "memory_version": int(row["memory_version"]),
        "erasure_id": str(row["erasure_id"]),
        "users": {},
    }
    if erased:
        payload["namespace"] = str(row["namespace"])
    else:
        payload["users"] = {
            user_id: {
                "memory_key": str(row["memory_key"]),
                "actor": str(row["actor"]),
                "request_id": str(row["request_id"]),
            }
        }
    return jobs.NewJob(
        org=str(row["org"]),
        id=UUID(str(row["event_id"])),
        kind=KIND,
        payload=payload,
        namespace="" if erased else str(row["namespace"]),
        agent=str(row["agent"]),
        user_id=user_id,
        session_id=str(row["session_id"]),
        fair_key=str(row["webhook_id"]),
        serial_key=str(row["webhook_id"]),
        summary=summary or {},
    )


def delivery(summary: Mapping[str, Any]) -> tuple[int, int]:
    """The POSTs counted so far and the last HTTP status, from a job's summary."""
    sent = summary.get("delivery") or {}
    return int(sent.get("attempts") or 0), int(sent.get("last_status") or 0)


def delivery_summary(attempts: int, last_status: int) -> dict[str, Any]:
    return {"delivery": {"attempts": attempts, "last_status": last_status}}


def _event(
    payload: Mapping[str, Any], user_id: str, namespace: str, created_at: datetime | None
) -> dict[str, Any]:
    who = payload["users"].get(user_id) or {}
    return {
        "event_type": payload["event_type"],
        "webhook_id": payload["webhook_id"],
        "namespace": payload.get("namespace", namespace),
        "memory_key": who.get("memory_key", ""),
        "memory_id": payload["memory_id"],
        "memory_version": int(payload["memory_version"]),
        "actor": who.get("actor", "-"),
        "request_id": who.get("request_id", ""),
        "erasure_id": payload["erasure_id"],
        "occurred_at": created_at,
    }


def event_row(job: jobs.Job) -> dict[str, Any]:
    """A claimed job as the outbox row the body and the checks before a POST read, with
    its POSTs counted so far and the last HTTP status."""
    attempts, last_status = delivery(job.summary)
    return {
        **_event(job.payload, job.user_id, job.namespace, job.created_at),
        "org": job.org,
        "event_id": job.id.hex,
        "agent": job.agent,
        "user_id": job.user_id,
        "session_id": job.session_id,
        "attempts": attempts,
        "last_status": last_status,
    }


def carried_job(row: Mapping[str, Any]) -> jobs.Carried | None:
    """An outbox row and its newest attempt (`status` "" when it has none) as the first
    boot's copy carries it, at its event's time: pending due at its next attempt, leased or
    untried due now, dead failed with its reason; None for a delivered one."""
    status = str(row.get("status") or "")
    if status == "delivered":
        return None
    job = new_job(row, summary=delivery_summary(int(row["attempts"]), int(row["last_status"])))
    created = as_aware_utc(row["occurred_at"])
    error = str(row["last_error"])
    if status == "dead":
        finished = as_aware_utc(row["next_attempt_at"])
        return jobs.Carried(
            job, "failed", created_at=created, last_error=error, finished_at=finished
        )
    due = as_aware_utc(row["next_attempt_at"]) if status == "pending" else None
    return jobs.Carried(job, "ready", due_at=due, created_at=created, last_error=error)


async def give_up(
    hooks: Sequence[tuple[str, str, str]], reason: str, *, older_than_s: float | None = None
) -> int:
    """Fail the open events of `hooks` ((org, namespace, webhook_id)), with `older_than_s`
    only those enqueued longer ago, in one statement; returns how many."""
    if not hooks:
        return 0
    args: list[Any] = [[h[0] for h in hooks], [h[2] for h in hooks], reason]
    older = ""
    if older_than_s is not None:
        args.append(float(older_than_s))
        older = _OLDER
    return int(await pg.fetchval(_GIVE_UP.format(older=older), *args) or 0)


async def deliveries(
    org: str, namespace: str, *, keep_s: float, webhook_id: str, status: str, limit: int
) -> list[dict[str, Any]]:
    """The namespace's events of the last `keep_s` seconds, newest first, as
    webhook.deliveries shows them; `webhook_id` and `status` narrow it when set. A job an
    erasure cancelled is left out: it is deleted once its run is quiet."""
    args: list[Any] = [org, namespace, float(keep_s), int(limit)]
    where = ["j.state <> 'cancelled'", "j.created_at >= now() - make_interval(secs => $3)"]
    if webhook_id:
        args.append(webhook_id)
        where.append(f"j.fair_key = ${len(args)}")
    if status:
        args.append(STATES[status])
        where.append(f"j.state = ANY(${len(args)}::text[])")
    sql = _DELIVERIES.format(shown=_SHOWN, where=" AND ".join(where))
    out = []
    for r in await pg.fetch(sql, *args):
        attempts, last_status = delivery(r["summary"])
        out.append(
            {
                **_event(r["payload"], r["user_id"], namespace, r["created_at"]),
                "event_id": r["id"].hex,
                "status": STATUS[r["state"]],
                "attempts": attempts,
                "next_attempt_at": r["lease_until"],
                "last_status": last_status,
                "last_error": "" if r["state"] == "done" else str(r["last_error"]),
            }
        )
    return out
