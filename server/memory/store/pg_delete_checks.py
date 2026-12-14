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
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any

from server.core import jobs, pg
from server.core.hashing import sha256_text
from server.settings import settings

KIND = "delete_version_check"
# A check never finished leaves `loom.jobs` this long after its enqueue, as
# ClickHouse-only's TTL drops its row.
KEPT = timedelta(days=30)  # not a setting: loom.delete_version_checks' TTL

# What the payload holds of a check, under its user.
_FIELDS = ("agent", "session_id", "memory_key", "checked", "tombstone", "checked_state_sha256")

# The oldest open job of the check: a running job and a newer ready one can share a key, and
# either names the same check.
_OPEN = (
    "SELECT namespace, payload FROM loom.jobs WHERE org = $1 AND kind = 'delete_version_check' "
    "AND dedup_key = $2 AND namespace = $3 AND state IN ('ready', 'running') "
    "ORDER BY created_at, id LIMIT 1"
)
# The check's ready jobs no run may still send under, with their job_users rows (the
# foreign key's cascade). A running job is left to its run, which completes it, and a ready
# one whose failed run may still send to a later run.
_CLOSE = f"""
WITH gone AS (
    DELETE FROM loom.jobs j WHERE j.org = $1 AND j.kind = 'delete_version_check'
      AND j.dedup_key = $3 AND j.state = 'ready' AND {jobs.QUIET}
    RETURNING 1)
SELECT count(*) FROM gone
"""
# Seconds since the oldest job the sweep deletes became deletable.
_DUE_AGE = """
SELECT greatest(
    (SELECT extract(epoch FROM now() - min(finished_at)) FROM loom.jobs
     WHERE kind = 'delete_version_check' AND finished_at IS NOT NULL),
    (SELECT extract(epoch FROM now() - min(created_at)) - $1::float8 FROM loom.jobs
     WHERE kind = 'delete_version_check'),
    0)
"""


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


def check_of(org: str, namespace: str, payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """The check a job's payload holds, as ClickHouse-only's row reads; None when an
    erasure scrubbed it."""
    users = payload.get("users") or {}
    if len(users) != 1:
        return None
    ((user_id, owed),) = users.items()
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


async def sweep(limit: int, after: datetime | None = None) -> tuple[int, None]:
    """The retention worker's sweep (`server.memory.workers.pg_retention_sweep`): up to
    `limit` checks deleted, the finished ones, which nothing reads, then those enqueued
    more than `KEPT` ago in any state, each once no run may still send under it; how many.
    It walks no cursor: the finished jobs are the worker's completions, each deleted within
    a pass of going quiet, and the enqueued ones end `KEPT` back."""
    n = await jobs.sweep(KIND, 0, limit=limit)
    if n < limit:
        n += await jobs.sweep_enqueued(KIND, KEPT.total_seconds(), limit=limit - n)
    return n, None


async def due_age(after: datetime | None = None) -> float:
    """Seconds since the first check `sweep` deletes became deletable; 0 for none."""
    return float(await pg.fetchval(_DUE_AGE, KEPT.total_seconds()) or 0)
