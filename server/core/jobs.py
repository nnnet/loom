"""The cell's jobs under the Postgres authority (`loom.jobs`, with `loom.job_users` and
`loom.job_memories` indexing the content each job carries): enqueue, the claims, a run's
fenced writes and its renewed lease, cancel and withdraw, the copy of a moved queue's rows,
the retention sweeps, and the steps erasure and redaction run. The protocol is
docs/architecture/storage-layout.md, "Jobs". A ClickHouse-only deployment has no such
tables.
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
from server.core.errors import ValidationError
from server.core.hashing import as_valid_unicode

log = logging.getLogger(__name__)

FINISHED = ("done", "failed", "cancelled")

# A claim reads this many due jobs of the org for each one it takes, and takes each fairness
# key's in turn among them.
_CANDIDATES_PER_JOB = 8  # not a setting: a bound on one statement, not a knob

_OPEN = "j.state IN ('ready', 'running')"
_DUE = f"{_OPEN} AND j.lease_until <= now()"
# A job of no serial key, a running one past its lease, or one whose key no job runs.
_SERIAL_FREE = (
    "(j.serial_key IS NULL OR j.state = 'running' OR NOT EXISTS ("
    "SELECT 1 FROM loom.jobs r WHERE r.org = j.org AND r.kind = j.kind "
    "AND r.serial_key = j.serial_key AND r.serial_key IS NOT NULL AND r.state = 'running'))"
)


def _org_pick(past: str) -> str:
    """The first org (past $3 with `past`) holding a job of kind $1 a claim may take, the
    refused orgs ($2) and deleted ones aside. A skip scan: each step is one descent of
    `jobs_due` to the next org holding an open job of the kind, so an org's backlog costs a
    claim that passes it one descent and one refusal check, however many jobs it holds."""
    return f"""
WITH RECURSIVE orgs(org) AS (
    (SELECT j.org FROM loom.jobs j WHERE j.kind = $1 AND {_OPEN}{past} ORDER BY j.org LIMIT 1)
    UNION ALL
    SELECT (SELECT j.org FROM loom.jobs j WHERE j.kind = $1 AND {_OPEN} AND j.org > c.org
            ORDER BY j.org LIMIT 1)
    FROM orgs c WHERE c.org IS NOT NULL
)
SELECT c.org FROM orgs c
WHERE c.org IS NOT NULL AND {org_registry.pg_refused_sql("c.org", 2)}
  AND EXISTS (SELECT 1 FROM loom.jobs j WHERE j.kind = $1 AND j.org = c.org AND {_DUE}
              AND {_SERIAL_FREE})
LIMIT 1
"""


_FIRST_ORG = _org_pick("")
_NEXT_ORG = _org_pick(" AND j.org > $3")
# The org's earliest due jobs ($3 of them), then a serial key's oldest, then each fairness
# key's first, each one's second, and so on ($4 in all).
_PICK = f"""
WITH due AS (
    SELECT j.org, j.id, j.fair_key, j.serial_key, j.lease_until, j.created_at
    FROM loom.jobs j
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
SELECT org, id, serial_key FROM turns ORDER BY turn, lease_until, created_at, id LIMIT $4
"""
# The listed jobs of the org still due, oldest first, for `claim_ids`.
_PICK_IDS = f"""
SELECT j.org, j.id, j.serial_key FROM loom.jobs j
WHERE j.org = $1 AND j.kind = $2 AND j.id = ANY($3::uuid[]) AND {_DUE} AND {_SERIAL_FREE}
ORDER BY j.created_at, j.id
"""
# The kinds `jobs_due_by_key` holds, the only ones `claim_keys` serves.
_KEYED_KINDS = ("webhook", "extraction")
_KEYED = ", ".join(f"'{kind}'" for kind in _KEYED_KINDS)
# `claim_keys`'s pick: each named key's ($2, $3) head, its first due job by (created_at,
# id), one probe of `jobs_due_by_key` a key, past the refused orgs ($4). A key whose serial
# key runs a job under a live lease is left out; one whose running job's lease passed has
# that job as its head, taken again in place, since `jobs_serial` holds one running job a
# key whatever its lease. The heads go oldest first, one a serial key, $5 of them. The
# index's predicate is repeated as literal SQL, since a bound kind does not prove it under a
# generic plan.
_PICK_KEYS = f"""
WITH keys AS (
    SELECT DISTINCT k.org, k.fair_key FROM unnest($2::text[], $3::text[]) AS k(org, fair_key)
    WHERE {org_registry.pg_refused_sql("k.org", 4)}
), firsts AS (
    SELECT f.* FROM keys k CROSS JOIN LATERAL (
        SELECT j.org, j.id, j.created_at, j.serial_key FROM loom.jobs j
        WHERE j.org = k.org AND j.kind = $1 AND j.kind IN ({_KEYED})
          AND j.fair_key = k.fair_key AND {_DUE}
        ORDER BY j.created_at, j.id LIMIT 1) f
), heads AS (
    SELECT f.org, coalesce(r.id, f.id) AS id, coalesce(r.created_at, f.created_at) AS created_at,
        f.serial_key
    FROM firsts f LEFT JOIN loom.jobs r ON r.org = f.org AND r.kind = $1
        AND r.serial_key = f.serial_key AND r.serial_key IS NOT NULL AND r.state = 'running'
    WHERE r.id IS NULL OR r.lease_until <= now()
), places AS (
    SELECT *, serial_key IS NULL OR row_number() OVER (
        PARTITION BY org, serial_key ORDER BY created_at, id) = 1 AS first
    FROM heads
)
SELECT org, id, serial_key FROM places WHERE first ORDER BY created_at, id LIMIT $5
"""
# The serial keys of $2 and $3, (org, key) pairs, no other claim holds, each now held to
# this transaction's end.
_TRY_KEYS = (
    "SELECT o, k FROM unnest($2::text[], $3::text[]) AS t(o, k) "
    "WHERE pg_try_advisory_xact_lock("
    "hashtextextended('loom.jobs/' || o || '/' || $1::text || '/' || k, 0))"
)
# The picked jobs ($2, $3: their orgs and ids) still due once locked, a serial one only
# under its key's lock ($4, $5: the orgs and keys held) and while no job of its key runs; a
# job another transaction holds is skipped.
_TAKE = f"""
WITH picked AS (
    SELECT j.org, j.id FROM unnest($2::text[], $3::uuid[]) AS p(org, id)
    JOIN loom.jobs j ON j.org = p.org AND j.id = p.id
    WHERE j.kind = $1 AND {_DUE} AND {_SERIAL_FREE} AND (j.serial_key IS NULL
        OR (j.org, j.serial_key) IN (SELECT * FROM unnest($4::text[], $5::text[])))
    FOR UPDATE OF j SKIP LOCKED
)
UPDATE loom.jobs j SET state = 'running', token = j.token + 1, attempts = j.attempts + 1,
    lease_until = clock_timestamp() + make_interval(secs => $6), updated_at = clock_timestamp()
FROM picked WHERE j.org = picked.org AND j.id = picked.id
RETURNING j.org, j.id, j.namespace, j.agent, j.user_id, j.session_id, j.payload, j.summary,
    j.attempts, j.token
"""
_INSERT = """
WITH job AS (
    INSERT INTO loom.jobs AS j (org, id, kind, namespace, agent, user_id, session_id,
        fair_key, serial_key, dedup_key, payload, summary, lease_until)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12::jsonb,
        now() + make_interval(secs => $13))
    ON CONFLICT (org, kind, dedup_key)
        WHERE state = 'ready' AND attempts = 0 AND dedup_key IS NOT NULL
    DO UPDATE SET updated_at = clock_timestamp()
    RETURNING j.id
), users AS (
    INSERT INTO loom.job_users (org, user_id, job_id)
    SELECT $1, u, job.id FROM job, unnest($14::text[]) AS u WHERE job.id = $2
), memories AS (
    INSERT INTO loom.job_memories (org, namespace, memory_id, job_id, user_id)
    SELECT $1, m.ns, m.id, job.id, m.user_id
    FROM job, unnest($15::text[], $16::text[], $17::uuid[]) AS m(ns, user_id, id)
    WHERE job.id = $2
)
SELECT id FROM job
"""
# Jobs of given ids, at the state and times given, with the index rows of those it inserted:
# a job whose id the org holds already is left as it is.
_INSERT_MANY = """
WITH job AS (
    INSERT INTO loom.jobs AS j (org, id, kind, namespace, agent, user_id, session_id,
        fair_key, serial_key, payload, summary, state, lease_until, attempts, last_error,
        created_at, finished_at)
    SELECT r.org, r.id, r.kind, r.namespace, r.agent, r.user_id, r.session_id, r.fair_key,
        r.serial_key, r.payload, r.summary, r.state,
        CASE WHEN r.state = 'ready'
            THEN coalesce(r.due_at, now() + make_interval(secs => r.delay_s))
            ELSE coalesce(r.finished_at, now()) END,
        r.attempts, r.last_error, coalesce(r.created_at, clock_timestamp()),
        CASE WHEN r.state = 'ready' THEN NULL ELSE coalesce(r.finished_at, now()) END
    FROM unnest($1::text[], $2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[],
        $7::text[], $8::text[], $9::text[], $10::jsonb[], $11::jsonb[], $12::text[],
        $13::timestamptz[], $14::float8[], $15::integer[], $16::text[], $17::timestamptz[],
        $18::timestamptz[])
        AS r(org, id, kind, namespace, agent, user_id, session_id, fair_key, serial_key,
            payload, summary, state, due_at, delay_s, attempts, last_error, created_at,
            finished_at)
    ON CONFLICT (org, id) DO NOTHING
    RETURNING j.org, j.id
), users AS (
    INSERT INTO loom.job_users (org, user_id, job_id)
    SELECT job.org, u.user_id, job.id
    FROM job JOIN unnest($19::text[], $20::uuid[], $21::text[]) AS u(org, job_id, user_id)
        ON u.org = job.org AND u.job_id = job.id
), memories AS (
    INSERT INTO loom.job_memories (org, namespace, memory_id, job_id, user_id)
    SELECT job.org, m.ns, m.id, job.id, m.user_id
    FROM job JOIN unnest($22::text[], $23::uuid[], $24::text[], $25::text[], $26::uuid[])
        AS m(org, job_id, ns, user_id, id) ON m.org = job.org AND m.job_id = job.id
)
SELECT count(*) FROM job
"""
_HELD = "j.org = $1 AND j.id = $2 AND j.token = $3 AND j.state = 'running'"
_RENEW = (
    "UPDATE loom.jobs j SET lease_until = clock_timestamp() + make_interval(secs => $4), "
    f"updated_at = clock_timestamp() WHERE {_HELD} RETURNING 1"
)
# The payload, the summary when given ($9), and the index rows of its users and memories,
# replaced.
_SAVE = f"""
WITH saved AS (
    UPDATE loom.jobs j SET payload = $4::jsonb, summary = coalesce($9::jsonb, j.summary),
        updated_at = clock_timestamp()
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
_SWEEP_FINISHED = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE j.kind = $1 AND j.state = ANY($3::text[])
      AND j.finished_at < now() - make_interval(secs => $4) AND {_QUIET}
    ORDER BY j.finished_at LIMIT $5 FOR UPDATE SKIP LOCKED) RETURNING 1)
SELECT count(*) FROM gone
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
# `withdraw` locks the listed open jobs in id order first, as the fences and a redaction
# lock, so a withdraw and an erasure never deadlock. Then the ready ones no run has started
# are deleted, since no run's lease needs their row, and the rest cancelled, a running one
# keeping its lease.
_LOCK_WITHDRAWN = (
    "SELECT 1 FROM loom.jobs j WHERE j.org = $1 AND j.kind = $2 AND j.id = ANY($3::uuid[]) "
    f"AND {_OPEN} ORDER BY j.id FOR UPDATE"
)
_WITHDRAW_UNSTARTED = (
    "WITH gone AS (DELETE FROM loom.jobs j WHERE j.org = $1 AND j.kind = $2 "
    "AND j.id = ANY($3::uuid[]) AND j.state = 'ready' AND j.attempts = 0 RETURNING 1) "
    "SELECT count(*) FROM gone"
)
_WITHDRAW_STARTED = (
    f"WITH gone AS (UPDATE loom.jobs j SET {_CANCEL_SET} WHERE j.org = $1 AND j.kind = $2 "
    f"AND j.id = ANY($3::uuid[]) AND {_OPEN} RETURNING 1) SELECT count(*) FROM gone"
)
# A job that names no user other than $3, in its content or its memories: a user's erasure
# deletes it whole.
_NO_OTHER_USER = (
    "NOT EXISTS (SELECT 1 FROM loom.job_users o WHERE o.org = j.org "
    "AND o.job_id = j.id AND o.user_id <> $3) "
    "AND NOT EXISTS (SELECT 1 FROM loom.job_memories o WHERE o.org = j.org "
    "AND o.job_id = j.id AND o.user_id <> $3)"
)
_FINISHED_QUIET = f"j.state IN ('done', 'failed', 'cancelled') AND {_QUIET}"
# An erasure's first phase: up to $4 finished jobs it deletes whole that no run can still
# send under, the namespaces' own ($3) or the user's ($3), each batch in a transaction of
# its own. A job another transaction holds is skipped and left to the fence.
_ERASE_FINISHED_NAMESPACES = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT ctid FROM loom.jobs j WHERE j.org = $1 AND j.namespace = ANY($3::text[])
      AND {_FINISHED_QUIET}
    LIMIT $4 FOR UPDATE SKIP LOCKED) RETURNING 1)
SELECT count(*) FROM gone
"""
_ERASE_FINISHED_USER = f"""
WITH gone AS (DELETE FROM loom.jobs WHERE ctid IN (
    SELECT j.ctid FROM loom.jobs j WHERE j.org = $1 AND j.id IN (
        SELECT u.job_id FROM loom.job_users u WHERE u.org = $1 AND u.user_id = $3
        UNION SELECT m.job_id FROM loom.job_memories m WHERE m.org = $1 AND m.user_id = $3)
      AND {_FINISHED_QUIET} AND {_NO_OTHER_USER}
    LIMIT $4 FOR UPDATE OF j SKIP LOCKED) RETURNING 1)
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
# The user's content, the user's memories in each namespace, and the job's identity when it
# is the user's.
_SCRUB_USER = """
UPDATE loom.jobs j SET token = j.token + 1, updated_at = clock_timestamp(),
    user_id = CASE WHEN j.user_id = $3 THEN '-' ELSE j.user_id END,
    session_id = CASE WHEN j.user_id = $3 THEN '-' ELSE j.session_id END,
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
_SCRUB_MEMORY = f"""
WITH named AS (
    SELECT j.org, j.id, m.user_id, {_LEFT_S} AS left_s
    FROM loom.job_memories m JOIN loom.jobs j ON j.org = m.org AND j.id = m.job_id
    WHERE m.org = $1 AND m.namespace = $2 AND m.memory_id = $3
    ORDER BY j.id FOR UPDATE OF j
), scrubbed AS (
    UPDATE loom.jobs j SET token = j.token + 1, updated_at = clock_timestamp(),
        payload = j.payload #- ARRAY['memories', $2, named.user_id, $4::text]
    FROM named WHERE j.org = named.org AND j.id = named.id
)
SELECT left_s FROM named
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
    agent: str = "-"
    user_id: str = "-"
    session_id: str = "-"
    summary: dict[str, Any] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(frozen=True)
class NewJob:
    """A job of a given id for `enqueue_many`, due `delay_s` from now: `agent`, `user_id`
    and `session_id` are its request's identity, and `summary` what a status read shows of
    it, never content."""

    org: str
    id: UUID
    kind: str
    payload: Mapping[str, Any]
    namespace: str = ""
    agent: str = "-"
    user_id: str = "-"
    session_id: str = "-"
    fair_key: str = ""
    serial_key: str | None = None
    summary: Mapping[str, Any] = dataclasses.field(default_factory=dict)
    delay_s: float = 0


class Carried(NamedTuple):
    """A row a moved queue's one-time step carries (`copy`), at its source's state: `ready`
    due at `due_at`, or `failed` or `done`. No run survives the move, so no row is carried
    running. `created_at` is its source's enqueue time, which `claim_keys` orders by."""

    job: NewJob
    state: str
    due_at: datetime | None = None
    created_at: datetime | None = None
    attempts: int = 0
    last_error: str = ""
    finished_at: datetime | None = None


class Copied(NamedTuple):
    """What `copy` did: the rows it inserted, and the rows it skipped because Postgres
    cannot store their identity, which the step counts in its boot log."""

    inserted: int
    skipped: int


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


def _encoded(value: Any) -> Any:
    if isinstance(value, str):
        if not value.isascii():
            value = as_valid_unicode(value)
        return value.replace("\x00", "?")
    if isinstance(value, Mapping):
        return {_encoded(k): _encoded(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encoded(v) for v in value]
    return value


def encoded(payload: Mapping[str, Any]) -> dict[str, Any]:
    """A payload or summary as a job stores it: `?` for each NUL and lone surrogate in its
    content, the strings and map keys at any depth, which jsonb refuses. The user ids of
    `users` and the namespaces and users of `memories` are identity, never rewritten: a
    job naming one Postgres cannot store is refused, as the memory write refuses it, so its
    content is never kept under another user's name."""
    out: dict[str, Any] = {}
    for key, value in payload.items():
        if key == "users" and isinstance(value, Mapping):
            out[key] = {user: _encoded(part) for user, part in value.items()}
        elif key == "memories" and isinstance(value, Mapping):
            out[key] = {
                ns: {user: _encoded(ids) for user, ids in by_user.items()}
                if isinstance(by_user, Mapping)
                else by_user
                for ns, by_user in value.items()
            }
        else:
            out[_encoded(key)] = _encoded(value)
    return out


def _indexed(payload: Mapping[str, Any], user_id: str) -> _Indexed:
    """The payload as stored and its index rows. The job's own user (`user_id`, unless
    '-') is named in `users`, as an empty map when the job carries none of its content, so
    the user's erasure finds the job through `job_users`."""
    payload = encoded(payload)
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
    if user_id != "-" and user_id not in users:
        users = payload["users"] = {**users, user_id: {}}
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
    if "memories" in payload:
        payload["memories"] = spelled
    return _Indexed(
        payload=payload,
        users=sorted(users),
        memory_namespaces=[ns for ns, _, _ in named],
        memory_users=[user for _, user, _ in named],
        memory_ids=[mid for _, _, mid in named],
    )


def _unstorable(job: NewJob, index: _Indexed) -> bool:
    """Whether Postgres cannot store the job's identity, or a user or namespace its payload
    names: written with `?` in its place, a request would run, and stay, outside that
    user's erasure."""
    named = (job.org, job.namespace, job.agent, job.user_id, job.session_id, job.fair_key)
    return pg.unstorable(
        (*named, job.serial_key or "", index.users, index.memory_namespaces, index.memory_users)
    )


def _checked(job: NewJob) -> _Indexed:
    """The job's payload indexed, or ValidationError when `_unstorable`."""
    index = _indexed(job.payload, job.user_id)
    if _unstorable(job, index):
        raise ValidationError(
            f"job {job.id}: its org, namespace, agent, user, session, keys or a user or "
            "namespace its payload names hold a NUL character or a lone surrogate, which "
            "Postgres cannot store"
        )
    return index


async def enqueue(
    org: str,
    kind: str,
    payload: Mapping[str, Any],
    *,
    namespace: str = "",
    agent: str = "-",
    user_id: str = "-",
    session_id: str = "-",
    summary: Mapping[str, Any] | None = None,
    job_id: UUID | None = None,
    dedup_key: str | None = None,
    fair_key: str = "",
    serial_key: str | None = None,
    delay_s: float = 0,
    conn: Any = None,
) -> UUID:
    """A ready job of `kind`, due `delay_s` from now, in `conn`'s transaction when given
    (the commit that causes it), else in one of its own. Returns its id, or with a
    `dedup_key` the id of the kind's job of that key no run has started, if one exists: that
    job does the work, and the caller's commit holds it until it ends. A job of a given
    `job_id` is inserted unless the org holds that id already, and either way the id is
    returned; it takes no `dedup_key`."""
    if job_id is not None and dedup_key is not None:
        raise ValueError("a job of a given id is deduplicated by its id, not a dedup key")
    new = NewJob(
        org,
        job_id or uuid4(),
        kind,
        payload,
        namespace=namespace,
        agent=agent,
        user_id=user_id,
        session_id=session_id,
        fair_key=fair_key,
        serial_key=serial_key,
        summary=summary or {},
        delay_s=delay_s,
    )
    if job_id is not None:
        await enqueue_many([new], conn=conn)
        return job_id
    index = _checked(new)
    args = (
        org,
        new.id,
        kind,
        namespace,
        agent,
        user_id,
        session_id,
        fair_key,
        serial_key,
        dedup_key,
        index.payload,
        encoded(new.summary),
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


_BATCH = 1000  # not a setting: jobs bound into one statement, not a knob


def _bound(rows: Sequence[tuple[Carried, _Indexed]]) -> tuple[Any, ...]:
    """`_INSERT_MANY`'s arguments for `rows`, each with its payload indexed."""
    columns: list[list[Any]] = [[] for _ in range(18)]
    users: list[list[Any]] = [[], [], []]
    memories: list[list[Any]] = [[], [], [], [], []]
    for row, index in rows:
        job = row.job
        values: tuple[Any, ...] = (
            job.org,
            job.id,
            job.kind,
            job.namespace,
            job.agent,
            job.user_id,
            job.session_id,
            job.fair_key,
            job.serial_key,
            index.payload,
            encoded(job.summary),
            row.state,
            row.due_at,
            float(job.delay_s),
            row.attempts,
            row.last_error,
            row.created_at,
            row.finished_at,
        )
        for column, value in zip(columns, values, strict=True):
            column.append(value)
        for user in index.users:
            for column, item in zip(users, (job.org, job.id, user), strict=True):
                column.append(item)
        named = zip(index.memory_namespaces, index.memory_users, index.memory_ids, strict=True)
        for ns, user, mid in named:
            for column, item in zip(memories, (job.org, job.id, ns, user, mid), strict=True):
                column.append(item)
    return (*columns, *users, *memories)


async def _insert_many(rows: Sequence[tuple[Carried, _Indexed]], conn: Any) -> int:
    """Insert `rows` in statements of `_BATCH` jobs, the first of each id given, in `conn`'s
    transaction or one of its own; returns how many the org did not hold already."""
    firsts: list[tuple[Carried, _Indexed]] = []
    seen: set[tuple[str, UUID]] = set()
    for row, index in rows:
        if (row.job.org, row.job.id) not in seen:
            seen.add((row.job.org, row.job.id))
            firsts.append((row, index))
    batches = [_bound(firsts[at : at + _BATCH]) for at in range(0, len(firsts), _BATCH)]
    if not batches:
        return 0
    if conn is None:
        async with pg.transaction() as own:
            return sum([int(await own.fetchval(_INSERT_MANY, *args)) for args in batches])
    return sum([int(await conn.fetchval(_INSERT_MANY, *args)) for args in batches])


async def enqueue_many(jobs: Sequence[NewJob], *, conn: Any = None) -> int:
    """Ready jobs of given ids, with their index rows, in one statement for each thousand,
    in `conn`'s transaction when given, else in one of its own. A job whose id the org
    holds already is left as it is. Returns how many were inserted. A job whose identity
    Postgres cannot store is a ValidationError, and nothing is inserted."""
    return await _insert_many([(Carried(job, "ready"), _checked(job)) for job in jobs], conn)


async def copy(conn: Any, rows: Sequence[Carried]) -> Copied:
    """A moved queue's rows at their ids, states, due times and enqueue times, in `conn`'s
    transaction (a one-time step's page). A row whose id the org holds already is left as
    it is, never replaced. A row whose identity Postgres cannot store, which a
    ClickHouse-only deployment may hold, is skipped and counted, so the step's page passes.
    A row whose state is not ready, failed or done is a ValueError: no run survives the
    move, and two running rows of one serial key would fail every boot on `jobs_serial`."""
    for row in rows:
        if row.state not in ("ready", "failed", "done"):
            raise ValueError(f"job {row.job.id}: a copied row is ready, failed or done")
    indexed = [(row, _indexed(row.job.payload, row.job.user_id)) for row in rows]
    kept = [(row, index) for row, index in indexed if not _unstorable(row.job, index)]
    return Copied(await _insert_many(kept, conn), len(rows) - len(kept))


def _taken(rows: Sequence[Any], kind: str, deadline: float) -> list[Job]:
    return [
        Job(
            org=r["org"],
            id=r["id"],
            kind=kind,
            namespace=r["namespace"],
            payload=r["payload"],
            attempts=int(r["attempts"]),
            token=int(r["token"]),
            deadline=deadline,
            agent=r["agent"],
            user_id=r["user_id"],
            session_id=r["session_id"],
            summary=r["summary"],
        )
        for r in rows
    ]


async def _take(
    conn: Any, kind: str, picks: Sequence[Any], lease_s: float, started: float
) -> list[Job]:
    """Take the picked jobs (each pick's org, id and serial key), a serial one only under
    its key's advisory lock, so two claims never take two jobs of one key."""
    if not picks:
        return []
    keys = sorted({(p["org"], p["serial_key"]) for p in picks if p["serial_key"] is not None})
    held: list[Any] = []
    if keys:
        held = await conn.fetch(_TRY_KEYS, kind, [o for o, _ in keys], [k for _, k in keys])
    rows = await conn.fetch(
        _TAKE,
        kind,
        [p["org"] for p in picks],
        [p["id"] for p in picks],
        [h["o"] for h in held],
        [h["k"] for h in held],
        float(lease_s),
    )
    return _taken(rows, kind, pg_lease.lease_deadline(lease_s, started))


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
    (`org_registry.work_refused`) and deleted ones are left out, each checked once."""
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
        return org, await _take(conn, kind, picks, lease_s, started)


async def claim_keys(
    kind: str,
    keys: Sequence[tuple[str, str]],
    *,
    limit: int,
    lease_s: float,
    refused: Sequence[str] = (),
) -> list[Job]:
    """Up to `limit` due jobs of the fairness keys named, (org, fair_key) pairs, each leased
    for `lease_s`, for a kind whose worker knows which keys it can serve now: a key it does
    not name is neither read nor claimed. One job a key, its first due by (created_at, id),
    and the keys' first jobs oldest first. A key whose serial key runs a job under a live
    lease is left out, and one whose running job's lease passed has that job taken again
    in place. A kind with a serial key gives all jobs of a fairness key the same one (the
    webhook kind: its webhook id). The `refused` orgs and deleted ones are left out. A kind
    `jobs_due_by_key` does not hold is a ValueError."""
    if kind not in _KEYED_KINDS:
        raise ValueError(f"claim_keys serves the kinds {_KEYED_KINDS}, not {kind!r}")
    if not keys:
        return []
    started = time.monotonic()
    orgs, fair_keys = [k[0] for k in keys], [k[1] for k in keys]
    async with pg.transaction() as conn:
        picks = await conn.fetch(_PICK_KEYS, kind, orgs, fair_keys, list(refused), int(limit))
        return await _take(conn, kind, picks, lease_s, started)


async def claim_ids(org: str, kind: str, ids: Sequence[UUID], *, lease_s: float) -> list[Job]:
    """The listed jobs of the org still due, each leased for `lease_s`, so an op and a
    worker never run one job at once: one another claim holds, or a later one of a serial
    key, is left out."""
    started = time.monotonic()
    async with pg.transaction() as conn:
        picks: list[Any] = []
        keys: set[str] = set()
        for pick in await conn.fetch(_PICK_IDS, org, kind, list(ids)):
            if pick["serial_key"] not in keys:
                if pick["serial_key"] is not None:
                    keys.add(pick["serial_key"])
                picks.append(pick)
        return await _take(conn, kind, picks, lease_s, started)


async def withdraw(org: str, kind: str, ids: Sequence[UUID]) -> int:
    """Jobs whose work landed elsewhere, in one transaction that first locks them in id
    order, as an erasure's fence does: the ready ones no run started deleted, and the rest
    cancelled, a running one keeping its lease until `sweep` of `cancelled` deletes it once
    quiet. A finished one is left as it is. Returns how many it deleted or cancelled."""
    async with pg.transaction() as conn:
        await conn.execute(_LOCK_WITHDRAWN, org, kind, list(ids))
        deleted = await conn.fetchval(_WITHDRAW_UNSTARTED, org, kind, list(ids))
        cancelled = await conn.fetchval(_WITHDRAW_STARTED, org, kind, list(ids))
    return int(deleted) + int(cancelled)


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


async def save(
    job: Job,
    payload: Mapping[str, Any],
    *,
    summary: Mapping[str, Any] | None = None,
    conn: Any = None,
) -> Job:
    """The run's new payload, its users (the job's own user among them) and memories
    indexed again, and its new summary when given."""
    index = _indexed(payload, job.user_id)
    if pg.unstorable((index.users, index.memory_namespaces, index.memory_users)):
        raise ValidationError(
            f"job {job.id}: a user or namespace its payload names holds a NUL character or a "
            "lone surrogate, which Postgres cannot store"
        )
    stored = None if summary is None else encoded(summary)
    args = (
        job.org,
        job.id,
        job.token,
        index.payload,
        index.users,
        index.memory_namespaces,
        index.memory_users,
        index.memory_ids,
        stored,
    )
    await _fenced(_SAVE, args, conn)
    return dataclasses.replace(
        job, payload=index.payload, summary=job.summary if stored is None else stored
    )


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


async def cancel(org: str, job_id: UUID) -> bool:
    """Cancel a ready or running job, raising its token so its run writes nothing more;
    False when it had ended or is gone."""
    async with pg.transaction() as conn:
        return await conn.fetchval(_CANCEL, org, job_id) is not None


async def sweep(kind: str, keep_s: float, *, limit: int, states: Collection[str] = FINISHED) -> int:
    """Delete up to `limit` jobs of `kind` in `states`, finished states only, that finished
    more than `keep_s` ago, oldest first, except one a run may still send under; returns how
    many."""
    if not set(states) <= set(FINISHED):
        raise ValueError(f"only finished jobs are swept by when they finished: {sorted(states)}")
    args = (kind, pg.insert_bound_s(), list(states), float(keep_s), int(limit))
    return int(await pg.fetchval(_SWEEP_FINISHED, *args) or 0)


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


async def erase_finished(
    org: str,
    *,
    namespaces: Sequence[str] | None = None,
    user_id: str | None = None,
    limit: int = 1000,
) -> int:
    """An erasure's first phase: the finished jobs it deletes whole that no run can still
    send under (the namespaces' own, or the user's naming no other user), `limit` at a
    time, each batch in a transaction of its own, until one deletes fewer. The fence then
    locks only what is left: open jobs, jobs finished since or too recently, jobs another
    transaction held, and the jobs it scrubs. Returns how many it deleted."""
    scope: list[str] | str
    if user_id is None:
        sql, scope = _ERASE_FINISHED_NAMESPACES, list(namespaces or [])
    else:
        sql, scope = _ERASE_FINISHED_USER, user_id
    deleted = 0
    while True:
        batch = int(await pg.fetchval(sql, org, pg.insert_bound_s(), scope, int(limit)) or 0)
        deleted += batch
        if batch < limit:
            return deleted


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
    rows = await conn.fetch(_SCRUB_MEMORY, org, namespace, memory_id, str(memory_id))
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
