"""Compiler-tier uploads kept as Postgres jobs, under the Postgres authority: one job of kind
`code_scip` a batch (`loom.jobs`, `server/core/jobs.py`), its id derived from the batch id,
the kind and the namespace (`scip_jobs.job_id`), with a hash row per recorded part
(`loom.job_part_hashes`). Its payload is small and of fixed size: the batch's fields, where
its parts are stored (`parts_in`), how many it has recorded (`received`, its hash rows) and
their bytes, and how often a run handed it back at a pass's end (`handed_back`). The parts'
bytes stay in ClickHouse `loom.code_scip_parts`, as under the ClickHouse authority.

Every statement names the kind, so a row of another kind under the id is neither read nor
written. A job is `ready` and not due (`lease_until` 'infinity') until it has recorded
every part; it is then due at its `created_at`, so the claim takes a namespace's batches in
the order they were created. The apply worker claims it by the jobs table's claim and ends
it under its token; the upload records parts under a lease of its own, kept in
`fenced_until`, which an erasure's fence reports in every state."""

from __future__ import annotations

import dataclasses
from datetime import datetime
from typing import Any
from uuid import UUID

from server.code.domain.index.scip_jobs import KIND, RETENTION_DAYS, job_id
from server.core import jobs, pg

# A part's upload lease: the part's write starts by its end, and an erasure that fences the
# job waits it out with the insert bound before it purges, so a part in flight lands first.
UPLOAD_LEASE_S = 60.0  # not a setting: what an erasure waits for a part in flight
_KEEP_S = RETENTION_DAYS * 86400.0

# The job created if missing, not due, or the upload lease set on it in whatever state; a
# cancelled one (an erasure fenced it) or a row of another kind returns nothing.
_BEGIN = """
INSERT INTO loom.jobs AS j (org, id, kind, namespace, fair_key, serial_key, payload,
    lease_until, fenced_until)
VALUES ($1, $2, $3, $4, $4, $4, $5::jsonb, 'infinity',
    clock_timestamp() + make_interval(secs => $6))
ON CONFLICT (org, id) DO UPDATE SET updated_at = clock_timestamp(),
    fenced_until = GREATEST(j.fenced_until, EXCLUDED.fenced_until)
WHERE j.kind = $3 AND j.namespace = $4 AND j.state <> 'cancelled'
RETURNING 1
"""
_LOCK = (
    "SELECT state, payload FROM loom.jobs WHERE org = $1 AND id = $2 AND kind = $3 "
    "AND namespace = $4 FOR UPDATE"
)
_RECORDED = "SELECT bytes FROM loom.job_part_hashes WHERE org = $1 AND job_id = $2 AND seq = $3"
_RECORD = """
INSERT INTO loom.job_part_hashes (org, job_id, seq, payload_hash, bytes)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (org, job_id, seq) DO UPDATE
    SET payload_hash = EXCLUDED.payload_hash, bytes = EXCLUDED.bytes
"""
# The parts a smaller `total_parts` leaves out of the batch.
_DROP_FROM = """
WITH gone AS (
    DELETE FROM loom.job_part_hashes WHERE org = $1 AND job_id = $2 AND seq >= $3
    RETURNING bytes)
SELECT count(*) AS parts, coalesce(sum(bytes), 0) AS bytes FROM gone
"""
# The counts, and for a ready job its due time: at its creation once complete, so the
# claim keeps the order the batches were created in, else never. A running job's
# `lease_until` is its run's lease, and a finished one's when it ended: both stay.
_SAVE = """
UPDATE loom.jobs SET payload = $3::jsonb, updated_at = clock_timestamp(),
    lease_until = CASE WHEN state <> 'ready' THEN lease_until
        WHEN $4 THEN LEAST(lease_until, created_at) ELSE 'infinity' END
WHERE org = $1 AND id = $2
"""
_STATUS = (
    "SELECT state, payload, last_error, finished_at FROM loom.jobs "
    "WHERE org = $1 AND id = $2 AND kind = $3 AND namespace = $4 AND state <> 'cancelled'"
)
# A finished job ready again, due once complete; the runs it counts start again. A run's
# insert that timed out on the client may still run on the server, so an erasure waits out
# the insert bound from when the job ended (`fenced_until`), as `jobs.fail`'s retry does,
# or an upload's later lease.
_RETRY = """
UPDATE loom.jobs j SET state = 'ready', attempts = 0, finished_at = NULL, last_error = '',
    payload = jsonb_set(j.payload, '{handed_back}', '0'),
    fenced_until = GREATEST(j.fenced_until, LEAST(j.lease_until, clock_timestamp())),
    lease_until = CASE WHEN (j.payload->>'received')::int >= (j.payload->>'total_parts')::int
        THEN j.created_at ELSE 'infinity' END,
    updated_at = clock_timestamp()
WHERE j.org = $1 AND j.id = $2 AND j.kind = $3 AND j.namespace = $4
  AND j.state IN ('done', 'failed')
"""
_FOUND = (
    "SELECT 1 FROM loom.jobs WHERE org = $1 AND id = $2 AND kind = $3 AND namespace = $4 "
    "AND state <> 'cancelled'"
)
_PARTS = (
    "SELECT seq, payload_hash FROM loom.job_part_hashes "
    "WHERE org = $1 AND job_id = $2 AND seq < $3 ORDER BY seq"
)
# A run handed back at its pass's end: ready at once and first among its org's due jobs, so
# the next pass that serves the org takes it before the rest; `handed_back` counts it unless
# the run had a whole pass ($5 is 0). Its sends started before now, so an erasure waits them
# out (`fenced_until`), as `jobs.fail`'s retry does, or an upload's later lease.
_HAND_BACK = """
UPDATE loom.jobs j SET state = 'ready', last_error = $4, lease_until = '-infinity',
    fenced_until = GREATEST(j.fenced_until, LEAST(j.lease_until, clock_timestamp())),
    payload = jsonb_set(j.payload, '{handed_back}',
        to_jsonb(coalesce((j.payload->>'handed_back')::int, 0) + $5::int)),
    updated_at = clock_timestamp()
WHERE j.org = $1 AND j.id = $2 AND j.token = $3 AND j.state = 'running'
RETURNING 1
"""


# The jobs of batches a ClickHouse-only build staged, as they were (`scip_boot`): a ready
# one due at its creation once complete, a failed one ended now. A job already there is
# kept as it is; the hash rows are written for the new ones only.
_CARRY = """
INSERT INTO loom.jobs (org, id, kind, namespace, fair_key, serial_key, state, payload,
    lease_until, last_error, created_at, finished_at)
SELECT c.org, c.id, $1, c.namespace, c.namespace, c.namespace, c.state, c.payload,
    CASE WHEN c.state = 'failed' THEN clock_timestamp()
        WHEN (c.payload->>'received')::int >= (c.payload->>'total_parts')::int
        THEN c.created_at ELSE 'infinity' END,
    c.last_error, c.created_at,
    CASE WHEN c.state = 'failed' THEN clock_timestamp() END
FROM unnest($2::text[], $3::uuid[], $4::text[], $5::text[], $6::jsonb[], $7::text[],
    $8::timestamptz[]) AS c(org, id, namespace, state, payload, last_error, created_at)
ON CONFLICT (org, id) DO NOTHING
RETURNING org, id
"""
_CARRY_HASHES = """
INSERT INTO loom.job_part_hashes (org, job_id, seq, payload_hash)
SELECT * FROM unnest($1::text[], $2::uuid[], $3::int[], $4::text[])
"""
_UNSIZED = (
    "SELECT seq, payload_hash FROM loom.job_part_hashes "
    "WHERE org = $1 AND job_id = $2 AND seq < $3 AND bytes IS NULL"
)


@dataclasses.dataclass(frozen=True)
class Batch:
    """An upload's batch fields, as its part carries them."""

    batch_id: str
    commit_sha: str
    base_sha: str
    total_parts: int
    producer: str

    def fields(self) -> dict[str, Any]:
        return dataclasses.asdict(self) | {"batch_id": str(UUID(self.batch_id))}


@dataclasses.dataclass(frozen=True)
class Status:
    state: str
    payload: dict[str, Any]
    error: str
    finished_at: datetime | None


@dataclasses.dataclass(frozen=True)
class Carried:
    """A batch a ClickHouse-only build staged, as its job takes it: `ready` (it was
    pending) or `failed`, and the content hash of each part it holds, by seq."""

    org: str
    namespace: str
    state: str
    batch: Batch
    error: str
    created_at: datetime
    parts: dict[int, str]


class OverCap(Exception):
    """The part would take its batch past `code_scip_max_batch_bytes`."""


def _id(batch_id: str, namespace: str) -> UUID:
    return job_id(KIND, batch_id, namespace)


async def begin_part(org: str, namespace: str, batch: Batch) -> bool:
    """Take a part for the batch's job, created if missing, under an upload lease of
    `UPLOAD_LEASE_S` from now; False when an erasure has cancelled it (or another kind
    holds its id)."""
    new = batch.fields() | {"parts_in": "clickhouse", "received": 0, "bytes": 0, "handed_back": 0}
    args = (org, _id(batch.batch_id, namespace), KIND, namespace, new, float(UPLOAD_LEASE_S))
    return await pg.fetchval(_BEGIN, *args) is not None


async def record_part(
    org: str, namespace: str, batch: Batch, seq: int, payload_hash: str, size: int, *, cap: int
) -> tuple[int, int] | None:
    """Record a part whose bytes have landed, under the job's row lock: its hash row, and
    the job's counts. While the job is ready its batch fields follow the upload, as a
    pending batch's do under the ClickHouse authority, and it falls due once complete; in
    any other state a part outside its batch is not recorded. Returns the parts received
    and the batch's part count; None when the job is gone or cancelled. OverCap when the
    part would take the batch past `cap` bytes."""
    job = _id(batch.batch_id, namespace)
    async with pg.transaction() as conn:
        found = await conn.fetchrow(_LOCK, org, job, KIND, namespace)
        if found is None or found["state"] == "cancelled":
            return None
        payload = dict(found["payload"])
        if found["state"] == "ready":
            if batch.total_parts < int(payload["total_parts"]):
                gone = await conn.fetchrow(_DROP_FROM, org, job, batch.total_parts)
                payload["received"] -= int(gone["parts"])
                payload["bytes"] -= int(gone["bytes"])
            payload |= batch.fields()
        total = int(payload["total_parts"])
        if seq < total:
            recorded = await conn.fetchrow(_RECORDED, org, job, seq)
            before = 0 if recorded is None else int(recorded["bytes"] or 0)
            size_now = int(payload["bytes"]) - before + size
            if size_now > cap:
                raise OverCap
            await conn.execute(_RECORD, org, job, seq, payload_hash, size)
            payload["bytes"] = size_now
            if recorded is None:
                payload["received"] += 1
        complete = int(payload["received"]) >= total
        await conn.execute(_SAVE, org, job, payload, complete)
    return int(payload["received"]), total


async def status(org: str, namespace: str, batch_id: str) -> Status | None:
    """The batch's job, or None when there is none or an erasure cancelled it."""
    row = await pg.fetchrow(_STATUS, org, _id(batch_id, namespace), KIND, namespace)
    if row is None:
        return None
    return Status(row["state"], dict(row["payload"]), row["last_error"], row["finished_at"])


async def retry(org: str, namespace: str, batch_id: str) -> bool:
    """Make a failed or applied batch's job ready again; False when there is no job. A
    ready or running job is left as it is."""
    job = _id(batch_id, namespace)
    async with pg.transaction() as conn:
        await conn.execute(_RETRY, org, job, KIND, namespace)
        return await conn.fetchval(_FOUND, org, job, KIND, namespace) is not None


async def recorded_parts(job: jobs.Job) -> dict[int, str]:
    """The hash recorded for each part of a claimed job's batch, by seq."""
    total = int(job.payload["total_parts"])
    rows = await pg.fetch(_PARTS, job.org, job.id, total)
    return {int(r["seq"]): str(r["payload_hash"]) for r in rows}


async def unsized_parts(job: jobs.Job) -> dict[int, str]:
    """The parts of a claimed job's batch recorded with no size (the boot carried them),
    by seq."""
    total = int(job.payload["total_parts"])
    rows = await pg.fetch(_UNSIZED, job.org, job.id, total)
    return {int(r["seq"]): str(r["payload_hash"]) for r in rows}


async def carry(conn: Any, batches: list[Carried]) -> int:
    """Insert on `conn`'s transaction the jobs of `batches`, with a hash row per part and
    no sizes, keeping each batch's creation; a job already there is left as it is. How
    many jobs were new."""
    if not batches:
        return 0
    jobs_of = {(b.org, _id(b.batch.batch_id, b.namespace)): b for b in batches}
    payloads = [
        b.batch.fields()
        | {
            "parts_in": "clickhouse",
            "received": len(b.parts),
            "bytes": 0,
            "handed_back": 0,
            "carried": True,
        }
        for b in jobs_of.values()
    ]
    columns = (
        [org for org, _ in jobs_of],
        [job for _, job in jobs_of],
        [b.namespace for b in jobs_of.values()],
        [b.state for b in jobs_of.values()],
        payloads,
        [b.error for b in jobs_of.values()],
        [b.created_at for b in jobs_of.values()],
    )
    new = await conn.fetch(_CARRY, KIND, *columns)
    hashes = [
        (org, job, seq, digest)
        for org, job in ((r["org"], r["id"]) for r in new)
        for seq, digest in sorted(jobs_of[(org, job)].parts.items())
    ]
    if hashes:
        await conn.execute(_CARRY_HASHES, *(list(c) for c in zip(*hashes, strict=True)))
    return len(new)


async def hand_back(job: jobs.Job, reason: str, *, spared: bool) -> None:
    """End the run without settling the batch: ready again at once and first in its org.
    `spared` raises `handed_back`, so the claim's attempt does not count toward the
    apply's cap. JobLost when the run no longer holds the job."""
    args = (job.org, job.id, job.token, reason, int(spared))
    if await pg.fetchval(_HAND_BACK, *args) is None:
        raise jobs.JobLost(f"job {job.id} is no longer held under token {job.token}")


async def sweep(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
    """Delete the jobs enqueued more than the retention ago, oldest first from `after`,
    with their hash rows by the cascade, in one statement that stops taking jobs once their
    rows reach `limit`: a job counts itself and its hash rows. Returns the rows deleted,
    which reach `limit` while candidates are left, and the latest enqueue deleted."""
    found = await jobs.enqueued_candidates(KIND, _KEEP_S, after=after, limit=limit)
    chosen: list[jobs.Candidate] = []
    rows = 0
    for candidate in found:
        if rows >= limit:
            break
        chosen.append(candidate)
        rows += 1 + candidate.received
    deleted = await jobs.delete_quiet(KIND, _KEEP_S, chosen)
    last = max((d.created_at for d in deleted), default=None)
    return sum(1 + d.received for d in deleted), last


async def due_age(after: datetime | None) -> float:
    """Seconds since the first job `sweep` would delete from `after` passed the
    retention; 0 for none."""
    return await jobs.enqueued_due_age(KIND, _KEEP_S, after)
