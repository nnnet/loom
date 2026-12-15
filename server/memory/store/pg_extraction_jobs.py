"""Deferred extraction requests under the Postgres authority: jobs of kind `extraction` in
`loom.jobs` (`server/core/jobs.py`), one a request, its id the queue id its caller holds
(`UUID.hex`). The request is the payload's `users[user_id]` until a run that completes the
job clears it; the status a read shows is the job's state, its `last_error` and its summary
(`message_count`, `content_chars`, `written`, `spent`, the attempts counted against the
limit, and `enqueued_by`), so no status read decompresses a transcript. A held job is
`ready` with a `held: ` error, due when its hold ends. A job whose turn came in its run's
pass holds that run's token in its summary's `turn`, which a session's erasure reads.

The kind's own statements are here: status reads, an owner's retry, the drops of requests
that waited too long, a hold's deferral of its identity's other jobs, the pending count and
a job's turn. The claims and a run's end are the jobs core's, and a session's erasure is
`steps_pg.delete_pg_cell_jobs_by_session`."""

from __future__ import annotations

import dataclasses
import json
import time
from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from server.core import jobs, pg, pg_lease
from server.core.hashing import as_valid_unicode

KIND = "extraction"

# What a status read selects: the columns and the summary, never the payload.
_STATUS = (
    "j.id, j.agent, j.user_id, j.session_id, j.state, j.last_error, j.summary, "
    "j.created_at, j.updated_at"
)
_HELD = "starts_with(j.last_error, 'held: ')"
# A status read leaves out a job an erasure cancelled: it is deleted once its run is quiet.
_SHOWN = "j.kind = 'extraction' AND j.state <> 'cancelled'"
# The open jobs of an identity, the pending count's (`jobs_open_identity`).
_OPEN = "j.kind = 'extraction' AND j.state IN ('ready', 'running')"
# A run's own write to its job, under the token its claim took.
_RUN_HOLDS = "j.org = $1 AND j.id = $2 AND j.token = $3 AND j.state = 'running'"

# The caller's failed jobs among the ids, ready again at once with one attempt left
# ($5 spent): the token raised, and an erasure still waits out what their last run sent.
_RETRY = """
UPDATE loom.jobs j SET state = 'ready', token = j.token + 1,
    fenced_until = LEAST(j.lease_until, clock_timestamp()), lease_until = clock_timestamp(),
    finished_at = NULL, summary = jsonb_set(j.summary, '{spent}', to_jsonb($5::integer)),
    updated_at = clock_timestamp()
WHERE j.org = $1 AND j.kind = 'extraction' AND j.id = ANY($2::uuid[]) AND j.namespace = $3
  AND j.state = 'failed' AND j.summary->>'enqueued_by' = $4
RETURNING j.id
"""
# A hold's deferral: the identity's open jobs (its fairness key, $2), the held one ($4)
# among them, locked in id order as an erasure's fence locks them, and the ready ones but
# the held one due no sooner than the hold's end; one probe of `jobs_due_by_key`.
_DEFER = """
WITH locked AS (
    SELECT j.id FROM loom.jobs j
    WHERE j.org = $1 AND j.kind = 'extraction' AND j.fair_key = $2
      AND j.state IN ('ready', 'running')
    ORDER BY j.id FOR UPDATE OF j
)
UPDATE loom.jobs j SET token = j.token + 1, updated_at = clock_timestamp(),
    lease_until = GREATEST(j.lease_until, clock_timestamp() + make_interval(secs => $3))
FROM locked WHERE j.org = $1 AND j.id = locked.id AND j.state = 'ready' AND j.id <> $4
"""
# A failed run's attempt counted in the summary alone, so the transcript is not written
# again.
_SPENT = (
    "UPDATE loom.jobs j SET summary = jsonb_set(j.summary, '{spent}', to_jsonb($4::integer)) "
    f"WHERE {_RUN_HOLDS} RETURNING 1"
)
# A job's turn in its pass: its lease renewed and its run's token stamped as `turn`.
_TURN = (
    "UPDATE loom.jobs j SET lease_until = clock_timestamp() + make_interval(secs => $4), "
    "summary = jsonb_set(j.summary, '{turn}', to_jsonb(j.token)), "
    f"updated_at = clock_timestamp() WHERE {_RUN_HOLDS} RETURNING 1"
)
# Up to $5 waiting requests enqueued over $1 days ago, of the orgs $2 when given (all when
# NULL), oldest first, locked; a job another transaction holds is left to the next pass.
# Waiting is ready, held included, or running past its lease, whose run is gone. The test
# scoping ($3, $4) is NULL in production.
_DROPPABLE = """
SELECT j.org, j.namespace, j.id, j.last_error FROM loom.jobs j
WHERE j.kind = 'extraction' AND j.state IN ('ready', 'running')
  AND (j.state = 'ready' OR j.lease_until < now())
  AND j.created_at < now() - make_interval(days => $1)
  AND ($2::text[] IS NULL OR j.org = ANY($2::text[]))
  AND ($3::text IS NULL OR j.org = $3) AND ($4::text IS NULL OR j.namespace = $4)
ORDER BY j.created_at LIMIT $5 FOR UPDATE SKIP LOCKED
"""
# The locked requests failed with their reasons. The request stays, so its owner can retry
# one dropped while model calls were off.
_DROP = """
UPDATE loom.jobs j SET state = 'failed', token = j.token + 1, last_error = d.error,
    lease_until = clock_timestamp(), finished_at = clock_timestamp(),
    updated_at = clock_timestamp()
FROM unnest($1::text[], $2::uuid[], $3::text[]) AS d(org, id, error)
WHERE j.org = d.org AND j.id = d.id AND j.kind = 'extraction'
"""
# The jobs a claim took, with their enqueue times, which order a namespace's replays.
_ENQUEUED = "SELECT j.id, j.created_at FROM loom.jobs j WHERE j.org = $1 AND j.id = ANY($2::uuid[])"


def fair_key(namespace: str, user_id: str, enqueuer: str) -> str:
    """The fairness key of a request: its namespace, user and enqueuer, the identity a hold
    defers."""
    return json.dumps([namespace, user_id, enqueuer], separators=(",", ":"))


def job_id(queue_id: str) -> UUID | None:
    """The job id of a queue id as its caller spells it, 32 lowercase hex digits; None for
    any other text, which names no request."""
    try:
        parsed = UUID(queue_id)
    except (ValueError, TypeError, AttributeError):
        return None
    return parsed if parsed.hex == queue_id else None


def error_text(error: str) -> str:
    """An error as a job keeps it: its first 2,000 characters, with `?` for each NUL and
    lone surrogate, which Postgres cannot store."""
    return as_valid_unicode(str(error)[:2000]).replace("\x00", "?")


class _Where:
    """A statement's predicates on the jobs table, aliased `j`, and their arguments,
    numbered as they are added."""

    def __init__(self, *fixed: str, args: Sequence[Any] = ()) -> None:
        self.parts = list(fixed)
        self.args = list(args)

    def bind(self, value: Any) -> str:
        self.args.append(value)
        return f"${len(self.args)}"

    def eq(self, column: str, value: Any) -> None:
        if value is not None:
            self.parts.append(f"j.{column} = {self.bind(value)}")

    def sql(self) -> str:
        return " AND ".join(self.parts)


async def status_page(
    org: str,
    namespace: str,
    *,
    agent: str | None,
    user_id: str | None,
    session_id: str | None,
    queue_id: UUID | None,
    state: str | None,
    held: bool | None,
    scope_user: str | None,
    scope_session: str | None,
    limit: int,
) -> list[Any]:
    """`memory.extraction_status`'s page, newest first: the namespace's jobs by
    `jobs_by_namespace_kind`, a session's by `jobs_by_session`. A name Postgres cannot
    store names no job."""
    named = (org, namespace, agent, user_id, session_id, scope_user, scope_session)
    if pg.unstorable(named):
        return []
    where = _Where("j.org = $1", "j.namespace = $2", _SHOWN, args=(org, namespace))
    where.eq("agent", agent)
    where.eq("user_id", user_id)
    where.eq("session_id", session_id)
    where.eq("id", queue_id)
    where.eq("state", state)
    if held is not None:
        where.parts.append(_HELD if held else f"NOT {_HELD}")
    where.eq("user_id", scope_user)
    where.eq("session_id", scope_session)
    lim = where.bind(int(limit))
    return await pg.fetch(
        f"SELECT {_STATUS} FROM loom.jobs j WHERE {where.sql()} "
        f"ORDER BY j.created_at DESC LIMIT {lim}",
        *where.args,
    )


async def own_status(
    org: str,
    namespace: str,
    ids: Sequence[UUID],
    *,
    enqueued_by: str,
    scope_user: str | None,
    scope_session: str | None,
    last_day: int,
) -> list[Any]:
    """The jobs among `ids` that `enqueued_by` queued in the namespace, inside the read
    scope, newest first, each with whether it was enqueued over `last_day` days ago."""
    if pg.unstorable((org, namespace, enqueued_by, scope_user, scope_session)):
        return []
    where = _Where(
        "j.org = $1",
        "j.id = ANY($2::uuid[])",
        "j.namespace = $3",
        "j.summary->>'enqueued_by' = $4",
        _SHOWN,
        args=(org, list(ids), namespace, enqueued_by),
    )
    where.eq("user_id", scope_user)
    where.eq("session_id", scope_session)
    days = where.bind(int(last_day))
    return await pg.fetch(
        f"SELECT {_STATUS}, j.created_at < now() - make_interval(days => {days}) "
        f"AS past_last_day FROM loom.jobs j WHERE {where.sql()} ORDER BY j.created_at DESC",
        *where.args,
    )


async def retry_own(
    org: str, namespace: str, ids: Sequence[UUID], *, enqueued_by: str, spent: int
) -> list[UUID]:
    """The caller's failed jobs among `ids` ready again at once, `spent` attempts counted;
    returns those it made ready."""
    rows = await pg.fetch(_RETRY, org, list(ids), namespace, enqueued_by, int(spent))
    return [r["id"] for r in rows]


def _identity(org: str, namespace: str, agent: str | None, user_id: str | None) -> _Where:
    where = _Where("j.org = $1", "j.namespace = $2", _OPEN, args=(org, namespace))
    where.eq("agent", agent)
    where.eq("user_id", user_id)
    return where


async def pending_count(org: str, namespace: str, *, agent: str | None, user_id: str | None) -> int:
    """The identity's jobs not yet ended (ready, held or running), by
    `jobs_open_identity`."""
    if pg.unstorable((org, namespace, agent, user_id)):
        return 0
    where = _identity(org, namespace, agent, user_id)
    sql = f"SELECT count(*) FROM loom.jobs j WHERE {where.sql()}"
    return int(await pg.fetchval(sql, *where.args) or 0)


async def pending_requests(
    org: str, namespace: str, *, agent: str | None, user_id: str | None, limit: int
) -> list[Any]:
    """The newest open jobs of the identity with their requests: the jobs are chosen
    first, so only their payloads are read."""
    if pg.unstorable((org, namespace, agent, user_id)):
        return []
    where = _identity(org, namespace, agent, user_id)
    lim = where.bind(int(limit))
    return await pg.fetch(
        "SELECT o.id, o.session_id, o.payload #> ARRAY['users', o.user_id] AS request, "
        "o.created_at FROM loom.jobs o JOIN (SELECT j.org, j.id FROM loom.jobs j "
        f"WHERE {where.sql()} ORDER BY j.created_at DESC LIMIT {lim}) p "
        "ON o.org = p.org AND o.id = p.id ORDER BY o.created_at DESC",
        *where.args,
    )


async def enqueue_times(org: str, ids: Sequence[UUID]) -> dict[UUID, datetime]:
    """When each of the org's jobs `ids` was enqueued."""
    rows = await pg.fetch(_ENQUEUED, org, list(ids))
    return {r["id"]: r["created_at"] for r in rows}


async def take_turn(job: jobs.Job, lease_s: float) -> jobs.Job:
    """The claimed job at its turn in its pass: leased for `lease_s` from now, with its
    run's token as its `turn`, so a session's erasure waits out its lease. JobLost when a
    fence or another claim took it while it waited."""
    started = time.monotonic()
    if await pg.fetchval(_TURN, job.org, job.id, job.token, float(lease_s)) is None:
        raise jobs.JobLost(f"job {job.id} is no longer held under token {job.token}")
    return dataclasses.replace(job, deadline=pg_lease.lease_deadline(lease_s, started))


async def count_attempt(conn: Any, job: jobs.Job, spent: int) -> None:
    """In the failed run's transaction: `spent` attempts counted in the job's summary."""
    if await conn.fetchval(_SPENT, job.org, job.id, job.token, int(spent)) is None:
        raise jobs.JobLost(f"job {job.id} is no longer held under token {job.token}")


async def defer_identity(conn: Any, org: str, key: str, seconds: float, held: UUID) -> None:
    """In the held run's transaction, before the held job is written: the identity's other
    ready jobs due no sooner than the hold's end, `seconds` from now."""
    await conn.execute(_DEFER, org, key, float(seconds), held)


async def droppable(
    conn: Any,
    *,
    days: int,
    orgs: Sequence[str] | None,
    org_filter: str | None,
    namespace_filter: str | None,
    limit: int,
) -> list[Any]:
    """Up to `limit` waiting requests enqueued over `days` days ago (of `orgs` when
    given), oldest first, locked in `conn`'s transaction for `drop`."""
    picked = None if orgs is None else sorted(orgs)
    rows: list[Any] = await conn.fetch(
        _DROPPABLE, int(days), picked, org_filter, namespace_filter, int(limit)
    )
    return rows


async def drop(conn: Any, rows: Sequence[Any], errors: Sequence[str]) -> None:
    """The locked requests failed, each with its error."""
    await conn.execute(
        _DROP, [r["org"] for r in rows], [r["id"] for r in rows], [error_text(e) for e in errors]
    )
