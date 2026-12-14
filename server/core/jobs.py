"""The cell's jobs under the Postgres authority (`loom.jobs`, with `loom.job_users` and
`loom.job_memories` indexing the content each job carries): enqueue, claim, a run's fenced
writes and its renewed lease, cancel, the publish loop's claim across orgs and its batch
completion, the backlog reading, the retention sweeps, and the steps erasure and redaction
run. The protocol is docs/architecture/storage-layout.md, "Jobs". A
ClickHouse-only deployment has no such tables.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import time
from collections.abc import AsyncIterator, Collection, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, NamedTuple
from uuid import UUID, uuid4

from server.core import org_registry, pg, pg_lease
from server.core.error_summary import error_summary

log = logging.getLogger(__name__)

FINISHED = ("done", "failed", "cancelled")

# A claim reads this many due jobs of the org for each one it takes, and takes each fairness
# key's in turn among them.
_CANDIDATES_PER_JOB = 8  # not a setting: a bound on one statement, not a knob

_DUE = "j.state IN ('ready', 'running') AND j.lease_until <= now()"
# A job of no serial key, a running one past its lease, or one whose key no job runs.
_SERIAL_FREE = (
    "(j.serial_key IS NULL OR j.state = 'running' OR NOT EXISTS ("
    "SELECT 1 FROM loom.jobs r WHERE r.org = j.org AND r.kind = j.kind "
    "AND r.serial_key = j.serial_key AND r.serial_key IS NOT NULL AND r.state = 'running'))"
)
# The first org (past $3) holding a job of kind $1 a claim may take, the refused orgs ($2)
# and deleted ones aside.
_ORG = (
    f"SELECT j.org FROM loom.jobs j WHERE j.kind = $1 AND {_DUE} AND {_SERIAL_FREE} "
    f"AND {org_registry.pg_refused_sql('j.org', 2)}"
)
_FIRST_ORG = f"{_ORG} ORDER BY j.org LIMIT 1"
_NEXT_ORG = f"{_ORG} AND j.org > $3 ORDER BY j.org LIMIT 1"
# The org's earliest due jobs ($3 of them), then a serial key's oldest, then each fairness
# key's first, each one's second, and so on ($4 in all).
_PICK = f"""
WITH due AS (
    SELECT j.id, j.fair_key, j.serial_key, j.lease_until, j.created_at FROM loom.jobs j
    WHERE j.org = $1 AND j.kind = $2 AND {_DUE} AND {_SERIAL_FREE}
    ORDER BY j.lease_until, j.created_at, j.id LIMIT $3
), heads AS (
    SELECT *, row_number() OVER (PARTITION BY serial_key ORDER BY created_at, id) AS place
    FROM due
), turns AS (
    SELECT *, row_number() OVER (
        PARTITION BY fair_key ORDER BY lease_until, created_at, id) AS turn
    FROM heads WHERE serial_key IS NULL OR place = 1
)
SELECT id, serial_key FROM turns ORDER BY turn, lease_until, created_at, id LIMIT $4
"""
# The serial keys of $3 no other claim holds, each now held to this transaction's end.
_TRY_KEYS = (
    "SELECT k FROM unnest($3::text[]) AS k WHERE pg_try_advisory_xact_lock("
    "hashtextextended('loom.jobs/' || $1::text || '/' || $2::text || '/' || k, 0))"
)
# The picked jobs still due once locked, a serial one only under its key's lock ($4) and
# while no job of its key runs; a job another transaction holds is skipped.
_TAKE = f"""
WITH picked AS (
    SELECT j.org, j.id FROM loom.jobs j
    WHERE j.org = $1 AND j.kind = $2 AND j.id = ANY($3::uuid[]) AND {_DUE}
      AND (j.serial_key IS NULL OR j.serial_key = ANY($4::text[])) AND {_SERIAL_FREE}
    FOR UPDATE OF j SKIP LOCKED
)
UPDATE loom.jobs j SET state = 'running', token = j.token + 1, attempts = j.attempts + 1,
    lease_until = clock_timestamp() + make_interval(secs => $5), updated_at = clock_timestamp()
FROM picked WHERE j.org = picked.org AND j.id = picked.id
RETURNING j.id, j.namespace, j.payload, j.attempts, j.token
"""
# A spread claim: a loose index scan of `jobs_due` walks up to $3 orgs holding a due job of
# kind $1 with no serial key, from the first org, or with `_SPREAD_NEXT` from the first past
# $5, the refused ($2) and deleted orgs aside; each gives its earliest due jobs, up to an
# equal share of $3 (the first orgs walked one more, so the shares add up to $3), leased for
# $4 seconds. Every row names the last org walked, with a job when the claim took one; no
# row comes back when no org was walked.
_SPREAD_DUE = f"j.kind = $1 AND {_DUE} AND j.serial_key IS NULL"
_SPREAD_ORG = (
    f"SELECT j.org FROM loom.jobs j WHERE {_SPREAD_DUE} "
    f"AND {org_registry.pg_refused_sql('j.org', 2)}"
)


def _spread(start: str) -> str:
    return f"""
WITH RECURSIVE walk AS (
    SELECT ({_SPREAD_ORG} {start} ORDER BY j.org LIMIT 1) AS org, 1 AS n
    UNION ALL
    SELECT ({_SPREAD_ORG} AND j.org > walk.org ORDER BY j.org LIMIT 1), walk.n + 1
    FROM walk WHERE walk.org IS NOT NULL AND walk.n < $3
), orgs AS MATERIALIZED (
    SELECT org, $3 / count(*) OVER () + (n <= $3 % count(*) OVER ())::int AS share
    FROM walk WHERE org IS NOT NULL
), picked AS (
    SELECT p.org, p.id FROM orgs, LATERAL (
        SELECT j.org, j.id FROM loom.jobs j WHERE j.org = orgs.org AND {_SPREAD_DUE}
        ORDER BY j.lease_until, j.created_at, j.id
        LIMIT orgs.share FOR UPDATE OF j SKIP LOCKED
    ) p
), taken AS (
    UPDATE loom.jobs j SET state = 'running', token = j.token + 1, attempts = j.attempts + 1,
        lease_until = clock_timestamp() + make_interval(secs => $4),
        updated_at = clock_timestamp()
    FROM picked WHERE j.org = picked.org AND j.id = picked.id
    RETURNING j.org, j.id, j.namespace, j.payload, j.attempts, j.token
)
SELECT last.org AS last_org, taken.* FROM (SELECT max(org) AS org FROM orgs) last
LEFT JOIN taken ON true WHERE last.org IS NOT NULL
"""


_SPREAD_FIRST = _spread("")
_SPREAD_NEXT = _spread("AND j.org > $5")
# The held jobs of a batch ($1 orgs, $2 ids, $3 tokens), locked in key order, as the fences
# lock theirs, so a batch and an erasure never deadlock; a job whose token moved is left.
_HELD_MANY = """
WITH held AS (
    SELECT j.org, j.id FROM loom.jobs j
    JOIN unnest($1::text[], $2::uuid[], $3::bigint[]) AS h(org, id, token)
      ON j.org = h.org AND j.id = h.id AND j.token = h.token
    WHERE j.state = 'running' ORDER BY j.org, j.id FOR UPDATE OF j
)"""
_COMPLETE_MANY = f"""{_HELD_MANY}
UPDATE loom.jobs j SET state = 'done', lease_until = clock_timestamp(),
    finished_at = clock_timestamp(), updated_at = clock_timestamp()
FROM held WHERE j.org = held.org AND j.id = held.id
"""
# `_RETRY` for a batch, each job ready again after its own delay ($5).
_RETRY_MANY = f"""{_HELD_MANY}
UPDATE loom.jobs j SET state = 'ready', last_error = $4,
    fenced_until = LEAST(j.lease_until, clock_timestamp()),
    lease_until = clock_timestamp() + make_interval(secs => d.delay),
    updated_at = clock_timestamp()
FROM held JOIN unnest($1::text[], $2::uuid[], $5::float8[]) AS d(org, id, delay)
    ON d.org = held.org AND d.id = held.id
WHERE j.org = held.org AND j.id = held.id
"""
# A kind's ($1) ready and running jobs, counted up to $2 through `jobs_due`, and how long
# the oldest org queue has waited: a loose index scan of `jobs_due` walks up to $2 orgs
# holding such a job, and each gives the enqueue time of the job a claim takes first. So a
# late org's stuck job shows however many jobs the orgs before it hold.
_PENDING = "j.kind = $1 AND j.state IN ('ready', 'running')"
_BACKLOG = f"""
WITH RECURSIVE walk AS (
    SELECT (SELECT j.org FROM loom.jobs j WHERE {_PENDING} ORDER BY j.org LIMIT 1) AS org,
        1 AS n
    UNION ALL
    SELECT (SELECT j.org FROM loom.jobs j WHERE {_PENDING} AND j.org > walk.org
            ORDER BY j.org LIMIT 1), walk.n + 1
    FROM walk WHERE walk.org IS NOT NULL AND walk.n < $2
)
SELECT (SELECT count(*) FROM (SELECT 1 FROM loom.jobs j WHERE {_PENDING} LIMIT $2) c)
        AS pending,
    (SELECT extract(epoch FROM clock_timestamp() - min(head.created_at)) FROM walk,
        LATERAL (SELECT j.created_at FROM loom.jobs j WHERE {_PENDING} AND j.org = walk.org
                 ORDER BY j.lease_until LIMIT 1) head) AS oldest
"""
_INSERT = """
WITH job AS (
    INSERT INTO loom.jobs AS j (org, id, kind, namespace, fair_key, serial_key, dedup_key,
        payload, lease_until)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, now() + make_interval(secs => $9))
    ON CONFLICT (org, kind, dedup_key)
        WHERE state = 'ready' AND attempts = 0 AND dedup_key IS NOT NULL
    DO UPDATE SET updated_at = clock_timestamp()
    RETURNING j.id
), users AS (
    INSERT INTO loom.job_users (org, user_id, job_id)
    SELECT $1, u, job.id FROM job, unnest($10::text[]) AS u WHERE job.id = $2
), memories AS (
    INSERT INTO loom.job_memories (org, namespace, memory_id, job_id, user_id)
    SELECT $1, m.ns, m.id, job.id, m.user_id
    FROM job, unnest($11::text[], $12::text[], $13::uuid[]) AS m(ns, user_id, id)
    WHERE job.id = $2
)
SELECT id FROM job
"""
_HELD = "j.org = $1 AND j.id = $2 AND j.token = $3 AND j.state = 'running'"
_RENEW = (
    "UPDATE loom.jobs j SET lease_until = clock_timestamp() + make_interval(secs => $4), "
    f"updated_at = clock_timestamp() WHERE {_HELD} RETURNING 1"
)
# The payload, and the index rows of its users and memories, replaced.
_SAVE = f"""
WITH saved AS (
    UPDATE loom.jobs j SET payload = $4::jsonb, updated_at = clock_timestamp()
    WHERE {_HELD} RETURNING j.org, j.id
), users_gone AS (
    DELETE FROM loom.job_users u USING saved WHERE u.org = saved.org
    AND u.job_id = saved.id AND u.user_id <> ALL($5::text[])
), users_new AS (
    INSERT INTO loom.job_users (org, user_id, job_id)
    SELECT saved.org, u, saved.id FROM saved, unnest($5::text[]) AS u ON CONFLICT DO NOTHING
), memories_gone AS (
    DELETE FROM loom.job_memories m USING saved WHERE m.org = saved.org
    AND m.job_id = saved.id AND (m.namespace, m.memory_id) NOT IN (
        SELECT ns, id FROM unnest($6::text[], $7::text[], $8::uuid[]) AS u(ns, user_id, id))
), memories_new AS (
    INSERT INTO loom.job_memories AS m (org, namespace, memory_id, job_id, user_id)
    SELECT saved.org, n.ns, n.id, saved.id, n.user_id
    FROM saved, unnest($6::text[], $7::text[], $8::uuid[]) AS n(ns, user_id, id)
    ON CONFLICT (org, namespace, memory_id, job_id) DO UPDATE SET user_id = EXCLUDED.user_id
    WHERE m.user_id <> EXCLUDED.user_id
)
SELECT 1 FROM saved
"""
_COMPLETE = (
    "UPDATE loom.jobs j SET state = 'done', lease_until = clock_timestamp(), "
    "finished_at = clock_timestamp(), updated_at = clock_timestamp() "
    f"WHERE {_HELD} RETURNING 1"
)
# A retry: the run's failed send started before now, so an erasure waits out the insert
# bound from now (`fenced_until`); `lease_until` becomes the job's next due time.
_RETRY = (
    "UPDATE loom.jobs j SET state = 'ready', last_error = $4, "
    "fenced_until = LEAST(j.lease_until, clock_timestamp()), "
    "lease_until = clock_timestamp() + make_interval(secs => $5), "
    f"updated_at = clock_timestamp() WHERE {_HELD} RETURNING 1"
)
_FAIL = (
    "UPDATE loom.jobs j SET state = 'failed', last_error = $4, lease_until = clock_timestamp(), "
    f"finished_at = clock_timestamp(), updated_at = clock_timestamp() WHERE {_HELD} RETURNING 1"
)
# A cancel: a ready job ends now, and a running one keeps its lease, since its run may still
# send until then, unaware of the cancel.
_CANCEL_SET = (
    "token = j.token + 1, state = 'cancelled', finished_at = clock_timestamp(), "
    "updated_at = clock_timestamp(), "
    "lease_until = CASE WHEN j.state = 'running' THEN j.lease_until ELSE clock_timestamp() END"
)
_CANCEL = (
    f"UPDATE loom.jobs j SET {_CANCEL_SET} "
    "WHERE j.org = $1 AND j.id = $2 AND j.state IN ('ready', 'running') RETURNING 1"
)
# Seconds a run may still send once its job is fenced: a running job's lease, a cancelled
# one's, whose run may not have seen the cancel, or a ready job's `fenced_until`, set when
# its last run failed with a retry; none for a ready job no run has held, and less than none
# for a finished one.
_LEFT_S = (
    "extract(epoch FROM CASE WHEN j.state = 'ready' THEN j.fenced_until "
    "ELSE j.lease_until END - now())"
)
# The sweeps leave a job to a later pass while a run of it may still send, as an erasure
# would wait it out (`_LEFT_S` plus the insert bound, $2): its row is the only record of
# that run's lease, and a running job's row holds its serial key.
_QUIET = f"coalesce({_LEFT_S} + $2::float8, 0) <= 0"
# A kind's jobs in the states $3 that finished more than $4 seconds ago, from $5 (the
# sweep's cursor, NULL for the head of `jobs_finished`), once no run of them may send.
_FINISHED = (
    "j.kind = $1 AND j.state = ANY($3::text[]) AND j.finished_at IS NOT NULL "
    "AND j.finished_at < now() - make_interval(secs => $4) "
    f"AND j.finished_at >= coalesce($5::timestamptz, '-infinity') AND {_QUIET}"
)
_SWEEP_FINISHED = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE {_FINISHED}
    ORDER BY j.finished_at LIMIT $6 FOR UPDATE SKIP LOCKED) RETURNING finished_at)
SELECT count(*), max(finished_at) FROM gone
"""
# When the first job the sweep would delete became deletable: its retention and the insert
# bound past its lease, both passed.
_FINISHED_AGE = f"""
SELECT extract(epoch FROM now() - greatest(j.finished_at + make_interval(secs => $4),
    j.lease_until + make_interval(secs => $2)))
FROM loom.jobs j WHERE {_FINISHED} ORDER BY j.finished_at LIMIT 1
"""
# A kind whose payload says when the job expires (`expires_at`) keeps it $3 seconds past
# that, whatever its state.
_SWEEP_EXPIRED = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE j.kind = $1
      AND (j.payload->>'expires_at')::timestamptz < now() - make_interval(secs => $3)
      AND {_QUIET}
    ORDER BY j.created_at LIMIT $4 FOR UPDATE SKIP LOCKED) RETURNING 1)
SELECT count(*) FROM gone
"""
_SWEEP_ENQUEUED = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE j.kind = $1
      AND j.created_at < now() - make_interval(secs => $3) AND {_QUIET}
    ORDER BY j.created_at LIMIT $4 FOR UPDATE SKIP LOCKED) RETURNING 1)
SELECT count(*) FROM gone
"""
# The jobs a namespace erasure reaches, locked in id order, with whether it deletes each
# (`dropped`) and its lease left: the namespace's own jobs are dropped, and the jobs of
# other namespaces naming its memories are scrubbed.
_LOCK_NAMESPACES = f"""
SELECT j.id, j.namespace = ANY($2::text[]) AS dropped, {_LEFT_S} AS left_s
FROM loom.jobs j WHERE j.org = $1 AND (j.namespace = ANY($2::text[]) OR j.id IN (
    SELECT m.job_id FROM loom.job_memories m WHERE m.org = $1 AND m.namespace = ANY($2::text[])))
ORDER BY j.id FOR UPDATE OF j
"""
# The jobs a user erasure reaches, those carrying the user's content or memories, as above:
# a job naming no other user is dropped, and the rest are scrubbed.
_LOCK_USER = f"""
SELECT j.id, NOT EXISTS (SELECT 1 FROM loom.job_users o WHERE o.org = j.org
        AND o.job_id = j.id AND o.user_id <> $2)
    AND NOT EXISTS (SELECT 1 FROM loom.job_memories o WHERE o.org = j.org
        AND o.job_id = j.id AND o.user_id <> $2) AS dropped,
    {_LEFT_S} AS left_s
FROM loom.jobs j WHERE j.org = $1 AND j.id IN (
    SELECT u.job_id FROM loom.job_users u WHERE u.org = $1 AND u.user_id = $2
    UNION SELECT m.job_id FROM loom.job_memories m WHERE m.org = $1 AND m.user_id = $2)
ORDER BY j.id FOR UPDATE OF j
"""
_FENCE_DROPPED = (
    f"UPDATE loom.jobs j SET {_CANCEL_SET} WHERE j.org = $1 AND j.id = ANY($2::uuid[]) "
    "AND j.state IN ('ready', 'running')"
)
_SCRUB_NAMESPACES = (
    "UPDATE loom.jobs j SET token = j.token + 1, updated_at = clock_timestamp(), "
    "payload = jsonb_set(j.payload, '{memories}', "
    "coalesce(j.payload->'memories', '{}') - $3::text[]) "
    "WHERE j.org = $1 AND j.id = ANY($2::uuid[])"
)
# The user's content, and the user's memories in each namespace.
_SCRUB_USER = """
UPDATE loom.jobs j SET token = j.token + 1, updated_at = clock_timestamp(),
    payload = CASE WHEN j.payload ? 'memories' THEN jsonb_set(
        j.payload #- ARRAY['users', $3::text], '{memories}', (
            SELECT coalesce(jsonb_object_agg(e.key, e.value - $3::text), '{}')
            FROM jsonb_each(j.payload->'memories') AS e))
        ELSE j.payload #- ARRAY['users', $3::text] END
WHERE j.org = $1 AND j.id = ANY($2::uuid[])
"""
# The second transaction locks every job the fence reached in id order, as the fences and a
# redaction do, so two erasures or an erasure and a redaction never deadlock. A scrubbed job
# is claimable while the step waits, and its run may save the scope's content again: the
# step deletes an index row only once the locked payload no longer holds what it names. One
# that does stays, which the residue census counts.
_LOCK_FENCED = (
    "SELECT 1 FROM loom.jobs WHERE org = $1 AND id = ANY($2::uuid[]) ORDER BY id FOR UPDATE"
)
# No claim takes a cancelled job, and no run saves one, so the fence's cancelled jobs are
# deleted as they are.
_DELETE_DROPPED = (
    "WITH gone AS (DELETE FROM loom.jobs WHERE org = $1 AND id = ANY($2::uuid[]) RETURNING 1) "
    "SELECT count(*) FROM gone"
)
_MEMORY_GONE = "j.payload #> ARRAY['memories', m.namespace, m.user_id, m.memory_id::text] IS NULL"
_UNINDEX_NAMESPACES = f"""
WITH gone AS (
    DELETE FROM loom.job_memories m USING loom.jobs j
    WHERE m.org = $1 AND m.job_id = ANY($2::uuid[]) AND m.namespace = ANY($3::text[])
      AND j.org = m.org AND j.id = m.job_id AND {_MEMORY_GONE}
    RETURNING 1)
SELECT count(*) FROM gone
"""
_UNINDEX_USER = f"""
WITH users_gone AS (
    DELETE FROM loom.job_users u USING loom.jobs j
    WHERE u.org = $1 AND u.job_id = ANY($2::uuid[]) AND u.user_id = $3
      AND j.org = u.org AND j.id = u.job_id AND j.payload #> ARRAY['users', $3] IS NULL
    RETURNING 1
), memories_gone AS (
    DELETE FROM loom.job_memories m USING loom.jobs j
    WHERE m.org = $1 AND m.job_id = ANY($2::uuid[]) AND m.user_id = $3
      AND j.org = m.org AND j.id = m.job_id AND {_MEMORY_GONE}
    RETURNING 1
)
SELECT (SELECT count(*) FROM users_gone) + (SELECT count(*) FROM memories_gone)
"""
# The index row stays: a retry of the redaction after a crash before its ClickHouse scrub
# finds the job again and waits out the same run, as its deliveries keep `fenced_until`.
# Every job naming one of the (namespace $2, memory id $3) pairs is locked in id order and
# its `memories` map rebuilt without them, each user's ids taken out in one `-`.
_SCRUB_MEMORIES = f"""
WITH named AS (
    SELECT m.job_id, m.namespace, m.user_id, m.memory_id::text AS mid
    FROM loom.job_memories m
    JOIN unnest($2::text[], $3::uuid[]) AS g(namespace, memory_id) USING (namespace, memory_id)
    WHERE m.org = $1
), locked AS (
    SELECT j.org, j.id, {_LEFT_S} AS left_s FROM loom.jobs j
    WHERE j.org = $1 AND j.id IN (SELECT job_id FROM named)
    ORDER BY j.id FOR UPDATE OF j
), scrubbed AS (
    UPDATE loom.jobs j SET token = j.token + 1, updated_at = clock_timestamp(),
        payload = jsonb_set(j.payload, '{{memories}}', (
            SELECT coalesce(jsonb_object_agg(ns.key, (
                SELECT coalesce(jsonb_object_agg(u.key, u.value - ARRAY(
                    SELECT n.mid FROM named n
                    WHERE n.job_id = j.id AND n.namespace = ns.key AND n.user_id = u.key
                )), '{{}}'::jsonb)
                FROM jsonb_each(ns.value) u
            )), '{{}}'::jsonb)
            FROM jsonb_each(j.payload->'memories') ns
        ))
    FROM locked WHERE j.org = locked.org AND j.id = locked.id
)
SELECT left_s FROM locked
"""
# The jobs of kind $2 an erasure found by id through what they name elsewhere (an instance
# transfer, through ClickHouse's org index), locked in id order and cancelled, with the
# lease each run may still send under, read before the cancel.
_FENCE_IDS = f"""
WITH locked AS (
    SELECT j.id, {_LEFT_S} AS left_s FROM loom.jobs j
    WHERE j.org = $1 AND j.kind = $2 AND j.id = ANY($3::uuid[]) ORDER BY j.id FOR UPDATE OF j
), cancelled AS (
    UPDATE loom.jobs j SET {_CANCEL_SET} FROM locked
    WHERE j.org = $1 AND j.id = locked.id AND j.state IN ('ready', 'running')
)
SELECT left_s FROM locked
"""
_DELETE_IDS = (
    "WITH gone AS (DELETE FROM loom.jobs WHERE org = $1 AND kind = $2 "
    "AND id = ANY($3::uuid[]) RETURNING 1) SELECT count(*) FROM gone"
)
# What an erasure of the namespaces ($2) or the user ($2) still finds.
NAMESPACE_RESIDUE = (
    "SELECT count(*) FROM loom.jobs j WHERE j.org = $1 AND (j.namespace = ANY($2::text[]) "
    "OR EXISTS (SELECT 1 FROM loom.job_memories m WHERE m.org = j.org AND m.job_id = j.id "
    "AND m.namespace = ANY($2::text[])))"
)
USER_RESIDUE = (
    "SELECT (SELECT count(*) FROM loom.job_users WHERE org = $1 AND user_id = $2) "
    "+ (SELECT count(*) FROM loom.job_memories WHERE org = $1 AND user_id = $2)"
)
# The jobs such an erasure reaches that were enqueued after $3.
NAMESPACE_ENQUEUED_AFTER = (
    "SELECT count(*) FROM loom.jobs j WHERE j.org = $1 AND j.created_at > $3 "
    "AND (j.namespace = ANY($2::text[]) OR j.id IN (SELECT m.job_id FROM loom.job_memories m "
    "WHERE m.org = $1 AND m.namespace = ANY($2::text[])))"
)
USER_ENQUEUED_AFTER = (
    "SELECT count(*) FROM loom.jobs j WHERE j.org = $1 AND j.created_at > $3 AND j.id IN ("
    "SELECT u.job_id FROM loom.job_users u WHERE u.org = $1 AND u.user_id = $2 "
    "UNION SELECT m.job_id FROM loom.job_memories m WHERE m.org = $1 AND m.user_id = $2)"
)


class JobLost(Exception):
    """The run no longer holds its job: another claim, a cancel or an erasure raised the
    token, or the job is gone. The run stops and writes nothing more."""


@dataclasses.dataclass(frozen=True)
class Job:
    """A claimed job: what its run reads, and the token its writes name."""

    org: str
    id: UUID
    kind: str
    namespace: str
    payload: dict[str, Any]
    attempts: int
    token: int
    # When the run's effects outside Postgres stop, on this process's monotonic clock
    # (`pg_lease.leased`): before the lease ends on the database clock.
    deadline: float


@dataclasses.dataclass(frozen=True)
class Fenced:
    """What an erasure's fence did: the jobs it cancelled, which the erasure deletes
    (`dropped`), the jobs it scrubbed (`kept`), and the leases their runs may still send
    under."""

    dropped: list[UUID]
    kept: list[UUID]
    leases: list[float]


class _Indexed(NamedTuple):
    """A payload as stored, each memory id spelled as `scrub_memory` matches it, and its
    index rows: the user ids of its `users`, then each memory's namespace, user and id."""

    payload: dict[str, Any]
    users: list[str]
    memory_namespaces: list[str]
    memory_users: list[str]
    memory_ids: list[UUID]


def _indexed(payload: Mapping[str, Any]) -> _Indexed:
    users = payload.get("users", {})
    memories = payload.get("memories", {})
    shaped = (
        isinstance(users, Mapping)
        and isinstance(memories, Mapping)
        and all(isinstance(by_user, Mapping) for by_user in memories.values())
        and all(
            isinstance(ids, Mapping) for by_user in memories.values() for ids in by_user.values()
        )
    )
    if not shaped:
        raise ValueError(
            "a job's users map user ids to content, and its memories map namespaces to user "
            "ids to memory ids to content"
        )
    spelled = {
        ns: {
            user: {str(UUID(str(mid))): part for mid, part in ids.items()}
            for user, ids in by_user.items()
        }
        for ns, by_user in memories.items()
    }
    named = [
        (ns, user, UUID(mid))
        for ns, by_user in spelled.items()
        for user, ids in by_user.items()
        for mid in ids
    ]
    # A memory has one user: under two, a redaction would scrub only one copy.
    if len({(ns, mid) for ns, _, mid in named}) < len(named):
        raise ValueError("a job names a memory under two users")
    return _Indexed(
        payload={**payload, "memories": spelled} if "memories" in payload else dict(payload),
        users=sorted(users),
        memory_namespaces=[ns for ns, _, _ in named],
        memory_users=[user for _, user, _ in named],
        memory_ids=[mid for _, _, mid in named],
    )


async def enqueue(
    org: str,
    kind: str,
    payload: Mapping[str, Any],
    *,
    namespace: str = "",
    dedup_key: str | None = None,
    fair_key: str = "",
    serial_key: str | None = None,
    delay_s: float = 0,
    conn: Any = None,
) -> UUID:
    """A ready job of `kind`, due `delay_s` from now, in `conn`'s transaction when given
    (the commit that causes it), else in one of its own. Returns its id, or with a
    `dedup_key` the id of the kind's job of that key no run has started, if one exists: that
    job does the work, and the caller's commit holds it until it ends."""
    index = _indexed(payload)
    args = (
        org,
        uuid4(),
        kind,
        namespace,
        fair_key,
        serial_key,
        dedup_key,
        index.payload,
        float(delay_s),
        index.users,
        index.memory_namespaces,
        index.memory_users,
        index.memory_ids,
    )
    if conn is not None:
        return UUID(str(await conn.fetchval(_INSERT, *args)))
    async with pg.transaction() as own:
        return UUID(str(await own.fetchval(_INSERT, *args)))


async def claim(
    kind: str,
    *,
    limit: int,
    lease_s: float,
    after: str | None = None,
    refused: Sequence[str] = (),
) -> tuple[str | None, list[Job]]:
    """Up to `limit` due jobs of `kind` of one org, each leased for `lease_s`: the first org
    past `after` (the org this caller served last, None at first) holding one, or past the
    last org, the first. Returns that org, which is the caller's next `after`, and the jobs
    it took; no org when none holds a due job. The `refused` orgs
    (`org_registry.work_refused`) and deleted ones are left out."""
    started = time.monotonic()
    async with pg.transaction() as conn:
        org = None
        if after is not None:
            org = await conn.fetchval(_NEXT_ORG, kind, list(refused), after)
        if org is None:
            org = await conn.fetchval(_FIRST_ORG, kind, list(refused))
        if org is None:
            return None, []
        picks = await conn.fetch(_PICK, org, kind, limit * _CANDIDATES_PER_JOB, limit)
        keys = sorted({p["serial_key"] for p in picks if p["serial_key"] is not None})
        held = [r["k"] for r in await conn.fetch(_TRY_KEYS, org, kind, keys)] if keys else []
        rows = await conn.fetch(_TAKE, org, kind, [p["id"] for p in picks], held, float(lease_s))
    deadline = pg_lease.lease_deadline(lease_s, started)
    return org, [
        Job(
            org=org,
            id=r["id"],
            kind=kind,
            namespace=r["namespace"],
            payload=r["payload"],
            attempts=int(r["attempts"]),
            token=int(r["token"]),
            deadline=deadline,
        )
        for r in rows
    ]


async def claim_spread(
    kind: str,
    *,
    limit: int,
    lease_s: float,
    after: str | None = None,
    refused: Sequence[str] = (),
) -> tuple[str | None, list[Job]]:
    """Up to `limit` due jobs of `kind` across many orgs in one statement, each leased for
    `lease_s`: the orgs holding one from the first past `after` (the last org this caller
    walked, None at first), up to `limit` of them, each giving its earliest due jobs up to
    an equal share. When no org past `after` holds one, a second statement starts from the
    first. Returns the last org walked, the caller's next `after`, and the jobs taken; no
    org when none holds a due job. Only jobs with no serial key are taken. The `refused`
    orgs (`org_registry.work_refused`) and deleted ones are left out."""
    started = time.monotonic()
    args = (kind, list(refused), int(limit), float(lease_s))
    rows = await pg.fetch(_SPREAD_NEXT, *args, after) if after is not None else []
    if not rows:
        rows = await pg.fetch(_SPREAD_FIRST, *args)
    if not rows:
        return None, []
    deadline = pg_lease.lease_deadline(lease_s, started)
    taken = [
        Job(
            org=r["org"],
            id=r["id"],
            kind=kind,
            namespace=r["namespace"],
            payload=r["payload"],
            attempts=int(r["attempts"]),
            token=int(r["token"]),
            deadline=deadline,
        )
        for r in rows
        if r["id"] is not None
    ]
    return rows[0]["last_org"], taken


def _batch(batch: Sequence[Job]) -> tuple[list[str], list[UUID], list[int]]:
    return [j.org for j in batch], [j.id for j in batch], [j.token for j in batch]


async def _fenced(sql: str, args: Sequence[Any], conn: Any) -> None:
    """One write of a held job, in `conn`'s transaction when given; JobLost when the run no
    longer holds the job."""
    if conn is not None:
        row = await conn.fetchrow(sql, *args)
    else:
        async with pg.transaction() as own:
            row = await own.fetchrow(sql, *args)
    if row is None:
        raise JobLost(f"job {args[1]} is no longer held under token {args[2]}")


async def renew(job: Job, lease_s: float, *, conn: Any = None) -> Job:
    """The job leased for `lease_s` from now, with its new deadline."""
    started = time.monotonic()
    await _fenced(_RENEW, (job.org, job.id, job.token, float(lease_s)), conn)
    return dataclasses.replace(job, deadline=pg_lease.lease_deadline(lease_s, started))


@dataclasses.dataclass
class Held:
    """A claimed job its run holds (`renewed`): `job` is the last renewal's, whose deadline
    bounds the run's effects outside Postgres. The writer of the job's end calls `stop`
    first."""

    job: Job
    lost: bool = False
    stopped: bool = False

    def stop(self) -> None:
        """Renew no more. Once the job has ended, a renewal would find it lost and cancel
        what the run still does after its end."""
        self.stopped = True


@asynccontextmanager
async def renewed(job: Job, lease_s: float) -> AsyncIterator[Held]:
    """Run the block with the job leased for `lease_s`, renewed every sixth of it. Once a
    renewal finds the job lost, or none lands within half the lease, the block is cancelled
    and JobLost raised: another claim, a cancel or an erasure has the job."""
    held = Held(job)
    body = asyncio.current_task()
    renewer = asyncio.create_task(_keep(held, lease_s, body), name=f"job {job.id}")
    try:
        yield held
    except asyncio.CancelledError:
        if held.lost and body is not None and body.uncancel() == 0:
            raise JobLost(f"job {job.id} was lost while its run was under way") from None
        raise
    finally:
        renewer.cancel()


def _left(held: Held, lease_s: float) -> float:
    """How long until the run is given up: half a lease after its last renewal, well before
    another claim can take the job."""
    return held.job.deadline - lease_s / 2 - time.monotonic()


async def _keep(held: Held, lease_s: float, body: asyncio.Task[Any] | None) -> None:
    pause = lease_s / 6
    while not held.stopped:
        await asyncio.sleep(max(0.0, min(pause, _left(held, lease_s))))
        left = _left(held, lease_s)  # read again: the run may have renewed the job itself
        if held.stopped or left <= 0:
            break
        try:
            # One try gets a twelfth of the lease, so a hung call leaves time for more.
            held.job = await asyncio.wait_for(renew(held.job, lease_s), min(left, lease_s / 12))
            pause = lease_s / 6
        except JobLost:
            break
        except Exception as e:  # noqa: BLE001 — an outage: try again until the cutoff
            log.warning("job %s: renewal failed: %s", held.job.id, error_summary(e))
            pause = lease_s / 12
    if held.stopped:  # the run ended the job: a renewal that found it ended is no loss
        return
    held.lost = True
    if body is not None:
        body.cancel()


async def save(job: Job, payload: Mapping[str, Any], *, conn: Any = None) -> Job:
    """The run's new payload, its users and memories indexed again."""
    index = _indexed(payload)
    args = (
        job.org,
        job.id,
        job.token,
        index.payload,
        index.users,
        index.memory_namespaces,
        index.memory_users,
        index.memory_ids,
    )
    await _fenced(_SAVE, args, conn)
    return dataclasses.replace(job, payload=index.payload)


async def complete(job: Job, *, conn: Any = None) -> None:
    """The job done; with `conn`, in the transaction that commits its effect."""
    await _fenced(_COMPLETE, (job.org, job.id, job.token), conn)


async def fail(
    job: Job, error: str, *, retry_after_s: float | None = None, conn: Any = None
) -> None:
    """The run failed with `error`: the job is ready again `retry_after_s` from now, or with
    none, failed for good."""
    if retry_after_s is None:
        await _fenced(_FAIL, (job.org, job.id, job.token, error), conn)
    else:
        args = (job.org, job.id, job.token, error, float(retry_after_s))
        await _fenced(_RETRY, args, conn)


async def complete_many(batch: Sequence[Job]) -> int:
    """`complete` for a batch in one statement: each job still held under its token done.
    A job whose token moved (cancelled by an erasure's fence, or claimed again) is left as
    it is, and the others still end. Returns how many ended."""
    if not batch:
        return 0
    status = await pg.execute(_COMPLETE_MANY, *_batch(batch))
    return int(status.rsplit(" ", 1)[-1])


async def fail_many(batch: Sequence[Job], error: str, retry_after_s: Sequence[float]) -> int:
    """`fail` with a retry for a batch in one statement, each job ready again after its own
    delay (`retry_after_s`, in the batch's order), and one whose token moved left as it is.
    Returns how many were released."""
    if not batch:
        return 0
    orgs, ids, tokens = _batch(batch)
    delays = [float(d) for d in retry_after_s]
    status = await pg.execute(_RETRY_MANY, orgs, ids, tokens, error, delays)
    return int(status.rsplit(" ", 1)[-1])


async def backlog(kinds: Sequence[str], cap: int) -> tuple[int, float | None]:
    """The ready and running jobs of `kinds`, each kind counted up to `cap` + 1 so that
    more than `cap` says the count stopped, and the age in seconds (None for none) of the
    oldest of the jobs each org's claim takes first, over the first `cap` + 1 orgs of each
    kind, from its enqueue. Read through `jobs_due` alone, so a kind's finished jobs cost
    nothing."""
    pending, oldest = 0, None
    for kind in kinds:
        row = await pg.fetchrow(_BACKLOG, kind, int(cap) + 1)
        pending += int(row["pending"])
        if row["oldest"] is not None:
            oldest = max(oldest or 0.0, float(row["oldest"]))
    return pending, oldest


async def cancel(org: str, job_id: UUID) -> bool:
    """Cancel a ready or running job, raising its token so its run writes nothing more;
    False when it had ended or is gone."""
    async with pg.transaction() as conn:
        return await conn.fetchval(_CANCEL, org, job_id) is not None


def _finished_args(
    kind: str, keep_s: float, states: Collection[str], after: datetime | None
) -> tuple[Any, ...]:
    if not set(states) <= set(FINISHED):
        raise ValueError(f"only finished jobs are swept by when they finished: {sorted(states)}")
    return (kind, pg.insert_bound_s(), list(states), float(keep_s), after)


async def sweep(
    kind: str,
    keep_s: float,
    *,
    limit: int,
    after: datetime | None = None,
    states: Collection[str] = FINISHED,
) -> tuple[int, datetime | None]:
    """Delete up to `limit` jobs of `kind` in `states`, finished states only, that finished
    more than `keep_s` ago, oldest first from `after` (a retention worker's cursor), except
    one a run may still send under. Returns how many, and the latest `finished_at` deleted
    (`server.workers.pg_sweep`'s delete)."""
    row = await pg.fetchrow(_SWEEP_FINISHED, *_finished_args(kind, keep_s, states, after), limit)
    return int(row[0]), row[1]


async def finished_age(
    kind: str,
    keep_s: float,
    *,
    after: datetime | None = None,
    states: Collection[str] = FINISHED,
) -> float:
    """Seconds since the first job `sweep` would delete from `after` became deletable; 0
    for none (`server.workers.pg_sweep`'s due age)."""
    age = await pg.fetchval(_FINISHED_AGE, *_finished_args(kind, keep_s, states, after))
    return float(age or 0)


async def sweep_enqueued(kind: str, keep_s: float, *, limit: int) -> int:
    """Delete up to `limit` jobs of `kind` enqueued more than `keep_s` ago, whatever their
    state, oldest first, for a kind kept for a time after its enqueue; returns how many. A
    job a run may still send under is left to a later pass."""
    args = (kind, pg.insert_bound_s(), float(keep_s), int(limit))
    return int(await pg.fetchval(_SWEEP_ENQUEUED, *args) or 0)


async def sweep_expired(kind: str, keep_s: float, *, limit: int) -> int:
    """Delete up to `limit` jobs of `kind` whose payload's `expires_at` passed more than
    `keep_s` ago, whatever their state, oldest first, except one a run may still send
    under; returns how many."""
    args = (kind, pg.insert_bound_s(), float(keep_s), int(limit))
    return int(await pg.fetchval(_SWEEP_EXPIRED, *args) or 0)


async def _fence(conn: Any, org: str, locked: Sequence[Any], scrub: str, part: Any) -> Fenced:
    """Cancel the locked jobs the erasure deletes, and scrub `part` (`scrub`'s third
    argument) from the rest, each with its token raised."""
    dropped = [r["id"] for r in locked if r["dropped"]]
    kept = [r["id"] for r in locked if not r["dropped"]]
    if dropped:
        await conn.execute(_FENCE_DROPPED, org, dropped)
    if kept:
        await conn.execute(scrub, org, kept, part)
    leases = [float(r["left_s"]) for r in locked if r["left_s"] is not None]
    return Fenced(dropped=dropped, kept=kept, leases=leases)


async def fence_namespaces(conn: Any, org: str, namespaces: Sequence[str]) -> Fenced:
    """An erasure's first transaction over the namespaces: their own jobs cancelled, and
    their memories' content scrubbed from the jobs of other namespaces naming them."""
    locked = await conn.fetch(_LOCK_NAMESPACES, org, list(namespaces))
    return await _fence(conn, org, locked, _SCRUB_NAMESPACES, list(namespaces))


async def fence_user(conn: Any, org: str, user_id: str) -> Fenced:
    """An erasure's first transaction over the user: the jobs naming only the user
    cancelled, and the user's content and memories scrubbed from the jobs naming others
    too."""
    locked = await conn.fetch(_LOCK_USER, org, user_id)
    return await _fence(conn, org, locked, _SCRUB_USER, user_id)


async def erase_fenced(
    conn: Any,
    org: str,
    fenced: Fenced,
    *,
    namespaces: Sequence[str] | None = None,
    user_id: str | None = None,
) -> int:
    """An erasure's second transaction, once the fenced runs can no longer send: the jobs
    the fence cancelled deleted, and the index rows of the namespaces or the user deleted
    from the jobs it scrubbed whose payloads no longer hold what they name. Returns the
    rows deleted."""
    await conn.execute(_LOCK_FENCED, org, fenced.dropped + fenced.kept)
    deleted = await conn.fetchval(_DELETE_DROPPED, org, fenced.dropped)
    if not fenced.kept:
        return int(deleted)
    if user_id is None:
        unindexed = await conn.fetchval(
            _UNINDEX_NAMESPACES, org, fenced.kept, list(namespaces or [])
        )
    else:
        unindexed = await conn.fetchval(_UNINDEX_USER, org, fenced.kept, user_id)
    return int(deleted) + int(unindexed)


async def scrub_memory(conn: Any, org: str, namespace: str, memory_id: UUID) -> list[float]:
    """Redaction: the memory's content scrubbed from every job naming it, in `conn`'s
    transaction, each token raised. Returns the leases their runs may still send the old
    text under."""
    return await scrub_memories(conn, org, [(namespace, memory_id)])


async def scrub_memories(conn: Any, org: str, pairs: Sequence[tuple[str, UUID]]) -> list[float]:
    """`scrub_memory` for many (namespace, memory id) pairs in one statement: each job
    naming any of them locked once and scrubbed of all of them. Returns the leases."""
    if not pairs:
        return []
    rows = await conn.fetch(
        _SCRUB_MEMORIES, org, [ns for ns, _ in pairs], [mid for _, mid in pairs]
    )
    return [float(r["left_s"]) for r in rows if r["left_s"] is not None]


async def fence_ids(org: str, kind: str, ids: Sequence[UUID]) -> list[float]:
    """An erasure's fence over jobs of `kind` it found by id through what they name
    elsewhere: each cancelled, its token raised, so no run starts on it and a run in flight
    writes nothing more. Returns the leases those runs may still send under, which the
    erasure waits out before it deletes their effects and then the jobs (`delete_ids`)."""
    async with pg.transaction() as conn:
        rows = await conn.fetch(_FENCE_IDS, org, kind, list(ids))
    return [float(r["left_s"]) for r in rows if r["left_s"] is not None]


async def delete_ids(org: str, kind: str, ids: Sequence[UUID]) -> int:
    """Delete the jobs of `kind` by id, once `fence_ids` fenced them and their leases
    passed; returns how many."""
    return int(await pg.fetchval(_DELETE_IDS, org, kind, list(ids)) or 0)
