"""Under Postgres, the check memory.delete_version owes after its tombstone is a job of kind
`delete_version_check` (`loom.jobs`, `server/core/jobs.py`) that the tombstone's commit
inserts, in place of ClickHouse-only's `loom.delete_version_checks` rows: one job a check,
in the row's org and namespace, its payload the check under its user (`users`), so a user's
erasure finds it through job_users and a namespace's through the job's namespace. The
payload holds the key and a hash of the removed state, no value.

A check is named by its dedup key, the delete of one key's version under one identity: a
retry finds its check's job by it, and a finished check closes its jobs by it. The kind and
the states are literals in these statements, so a generic plan can use the
`jobs_delete_checks_open` index.

The first boot under the Postgres authority carries the checks ClickHouse still owes
(`carry`, run by `server.memory.app.delete_checks_boot`): each page's jobs commit in a
transaction holding their keys' heads `FOR KEY SHARE`. An erasure locks the heads it deletes
`FOR UPDATE`, so it commits before the page, which then finds the heads gone and carries
nothing for them, or after it, and its `pg_cell_jobs.delete` step, which follows the heads'
deletion, deletes the page's jobs. That orders the carry against every erasure, one not
completed included, so the step leaves no erasure's scope out; a session's erasure removes
no memory, so its checks are still owed.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any

from server.core import jobs, pg
from server.core.hashing import sha256_text
from server.settings import settings

KIND = "delete_version_check"
# A check leaves `loom.jobs` this long after its enqueue, finished or not, as
# ClickHouse-only's TTL drops its row; a run that fails past it fails for good.
KEPT = timedelta(days=30)  # not a setting: loom.delete_version_checks' TTL

# A check's identity and key, its head's primary key in `loom.memory_current`.
IDENTITY = ("org", "namespace", "agent", "user_id", "session_id", "memory_key")
# What the payload holds of a check, under its user.
_FIELDS = ("agent", "session_id", "memory_key", "checked", "tombstone", "checked_state_sha256")

# The oldest open job of the check: a running job and a newer ready one can share a key, and
# either names the same check.
_OPEN = (
    "SELECT namespace, payload FROM loom.jobs WHERE org = $1 AND kind = 'delete_version_check' "
    "AND dedup_key = $2 AND namespace = $3 AND state IN ('ready', 'running') "
    "ORDER BY created_at, id LIMIT 1"
)
# The check's ready jobs no run may still send under, with their job_users rows (the foreign
# key's cascade). A running job is left to its run, which completes it, and a ready one
# whose failed run may still send to a later run.
_CLOSE = f"""
WITH gone AS (
    DELETE FROM loom.jobs j WHERE j.org = $1 AND j.kind = 'delete_version_check'
      AND j.dedup_key = $3 AND j.state = 'ready' AND {jobs.QUIET}
    RETURNING 1)
SELECT count(*) FROM gone
"""
# The heads of the carried checks' keys still held, locked in a commit's key order.
_HEADS = """
SELECT org, namespace, agent, user_id, session_id, memory_key FROM loom.memory_current
WHERE (org, namespace, agent, user_id, session_id, memory_key) IN (
    SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[]))
ORDER BY org, namespace, agent, user_id, session_id, memory_key
FOR KEY SHARE
"""
# Seconds since the first job `sweep_finished` deletes from its cursor became deletable: at
# its finish, or once the insert bound ($1) has passed since its last run's lease ended,
# whichever is later (`jobs.QUIET`).
_FINISHED_AGE = (
    "SELECT greatest(extract(epoch FROM now() - greatest(finished_at, "
    "lease_until + make_interval(secs => $1))), 0) FROM loom.jobs "
    "WHERE kind = 'delete_version_check' AND finished_at >= coalesce($2::timestamptz, "
    "'-infinity') ORDER BY finished_at LIMIT 1"
)
_EXPIRED_AGE = (
    "SELECT greatest(extract(epoch FROM now() - created_at) - $1::float8, 0) FROM loom.jobs "
    "WHERE kind = 'delete_version_check' AND created_at >= coalesce($2::timestamptz, "
    "'-infinity') ORDER BY created_at LIMIT 1"
)


def dedup_key(check: Mapping[str, Any]) -> str:
    """The check's name: the delete of `memory_key` at version `checked` under its
    identity. One delete of a version commits, so every job of a key is the same check."""
    named = [check[k] for k in ("namespace", "agent", "user_id", "session_id", "memory_key")]
    return sha256_text(json.dumps([*named, int(check["checked"])]))


def job(check: Mapping[str, Any]) -> jobs.Spec:
    """The check's job, due once the delete has had its grace to run the check itself."""
    owed = {k: check.get(k, "") for k in _FIELDS}
    owed["checked"], owed["tombstone"] = int(check["checked"]), int(check["tombstone"])
    return jobs.Spec(
        org=check["org"],
        kind=KIND,
        payload={"users": {check["user_id"]: owed}},
        namespace=check["namespace"],
        dedup_key=dedup_key(check),
        fair_key=check["namespace"],
        delay_s=settings.delete_version_check_grace_seconds,
    )


def check_of(org: str, namespace: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    """The check a job's payload holds, as ClickHouse-only's row reads. An erasure never
    scrubs its one user out of it: a user's erasure cancels a job that names no other user."""
    ((user_id, owed),) = payload["users"].items()
    return {"org": org, "namespace": namespace, "user_id": user_id, **owed, "done": 0}


async def find_open(
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    session_id: str,
    memory_key: str,
    *,
    checked: int,
) -> dict[str, Any] | None:
    """The check of a delete of this key at version `checked` under this identity whose
    job is ready or running, or None."""
    ident = (org, namespace, agent, user_id, session_id, memory_key)
    if pg.unstorable(ident):
        return None  # Postgres holds no head of such a key, so no job names it
    key = dedup_key(
        {
            "namespace": namespace,
            "agent": agent,
            "user_id": user_id,
            "session_id": session_id,
            "memory_key": memory_key,
            "checked": checked,
        }
    )
    row = await pg.fetchrow(_OPEN, org, key, namespace)
    return None if row is None else check_of(org, row["namespace"], row["payload"])


async def close(check: Mapping[str, Any]) -> int:
    """Delete the check's ready jobs no run may still send under, once the check has run
    to its end after its tombstone committed, whichever caller enqueued them; how many."""
    return int(await pg.fetchval(_CLOSE, check["org"], pg.insert_bound_s(), dedup_key(check)))


async def carry(checks: Sequence[Mapping[str, Any]]) -> int:
    """Enqueue, due now, the job of each of `checks` whose key Postgres still holds a head
    of, in one transaction holding those heads (the module docstring says why); how many.
    Each identity and key must be storable (`pg.unstorable`)."""
    if not checks:
        return 0
    columns = [[c[k] for c in checks] for k in IDENTITY]
    async with pg.transaction() as conn:
        held = {tuple(r) for r in await conn.fetch(_HEADS, *columns)}
        owed = [c for c in checks if tuple(c[k] for k in IDENTITY) in held]
        due_now = [dataclasses.replace(job(c), delay_s=0) for c in owed]
        await jobs.enqueue_all(due_now, conn=conn)
    return len(owed)


async def sweep_finished(limit: int, after: datetime | None = None) -> tuple[int, datetime | None]:
    """The retention worker's sweep of finished checks, which nothing reads: up to `limit`
    deleted, oldest first from `after`, each once no run may still send under it; how many,
    and the latest finish deleted."""
    return await jobs.sweep(KIND, 0, limit=limit, after=after)


async def sweep_expired(limit: int, after: datetime | None = None) -> tuple[int, datetime | None]:
    """The retention worker's sweep of checks enqueued more than `KEPT` ago, in any state:
    up to `limit` deleted, oldest first from `after`, each once no run may still send under
    it; how many, and the latest enqueue deleted."""
    return await jobs.sweep_enqueued(KIND, KEPT.total_seconds(), limit=limit, after=after)


async def finished_age(after: datetime | None = None) -> float:
    """Seconds since the first check `sweep_finished` deletes from `after` became deletable;
    0 for none."""
    return float(await pg.fetchval(_FINISHED_AGE, pg.insert_bound_s(), after) or 0)


async def expired_age(after: datetime | None = None) -> float:
    """Seconds since the first check `sweep_expired` deletes from `after` passed `KEPT`; 0
    for none."""
    return float(await pg.fetchval(_EXPIRED_AGE, KEPT.total_seconds(), after) or 0)
