"""Instance transfers kept as Postgres jobs, under the Postgres authority: one job of kind
`instance_transfer` a transfer (`loom.jobs`, `server/core/jobs.py`), its id the transfer's,
under no org, its payload the ledger's columns but the id and the version
(`instance_transfers.COLUMNS`), changed in place. The worker claims a due one by the jobs
table's claim and checks its token in every state change it makes; the handlers change a
transfer no run holds under its row lock. A transfer's bytes and the orgs it names stay in
ClickHouse (`loom.instance_transfer_parts`, `loom.instance_transfer_orgs`). A boot carries
each transfer a ClickHouse-only build left in the ledger into a job of its id (`carry`).

A row read here is a ledger row without its version."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from server.core import jobs, pg
from server.core.ch_writes import encodable_row
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.identity.domain.transfer_jobs import KIND, ORG
from server.identity.store.instance_transfers import COLUMNS, UPLOAD_IDLE

FIELDS = tuple(c for c in COLUMNS if c not in ("id", "version"))
_TIMES = ("created_at", "updated_at", "expires_at")
# A ledger status as the carried job's state: an open transfer is due, a stored bundle or
# an import that ran is done, and a deleted transfer is cancelled.
_CARRIED_STATES = {
    "receiving": "ready",
    "queued": "ready",
    "running": "ready",  # a run the stop before the upgrade cut off: run again
    "ready": "done",
    "done": "done",
    "failed": "failed",
    "deleted": "cancelled",
}
# A job is kept this long past its `expires_at`, as the ledger's TTL keeps a row: a day less
# than the org index row an erasure finds it by.
_KEPT_PAST_EXPIRY = timedelta(days=30)  # not a setting: the ledger's TTL

_GET = "SELECT id, payload FROM loom.jobs WHERE org = $1 AND kind = $2 AND id = $3"
# The newest first, deleted ones left out, each without its map and result.
_RECENT = (
    "SELECT id, payload || jsonb_build_object('map_yaml', '', 'result', '') "
    "AS payload FROM loom.jobs WHERE org = $1 AND kind = $2 AND state <> 'cancelled' "
    "ORDER BY created_at DESC LIMIT $3"
)
# A transfer no run holds failed (a stored bundle, a receiving upload): a running one is
# left to its run.
_FAIL = """
UPDATE loom.jobs j SET state = 'failed', payload = j.payload || $4::jsonb, last_error = $5,
    lease_until = clock_timestamp(), finished_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE j.org = $1 AND j.kind = $2 AND j.id = $3 AND j.state IN ('ready', 'done')
"""
# The job locked, and whether a run holds it under a lease that has not passed.
_LOCK = (
    "SELECT id, payload, state = 'running' AND lease_until > now() AS held "
    "FROM loom.jobs WHERE org = $1 AND kind = $2 AND id = $3 FOR UPDATE"
)
# A delete: no claim takes a cancelled job, and the token raised fences a run cut off.
_DELETE = """
UPDATE loom.jobs j SET state = 'cancelled', token = j.token + 1, payload = $4::jsonb,
    lease_until = CASE WHEN j.state = 'running' THEN j.lease_until ELSE clock_timestamp() END,
    finished_at = clock_timestamp(), updated_at = clock_timestamp()
WHERE j.org = $1 AND j.kind = $2 AND j.id = $3
RETURNING id, payload
"""
# A part of a receiving upload no run holds: due for the idle check `$5` seconds from now,
# or with the last part queued and due at once.
_ADD_PART = """
UPDATE loom.jobs j SET payload = $4::jsonb,
    lease_until = clock_timestamp() + make_interval(secs => $5), updated_at = clock_timestamp()
WHERE j.org = $1 AND j.kind = $2 AND j.id = $3 AND j.state = 'ready'
  AND j.payload->>'status' = 'receiving'
RETURNING id, payload
"""
# The exports and uploads that failed or were deleted within `$3` seconds, the retention,
# whose parts a drop cut off may have left: past it, their parts' TTL has them.
_ENDED_BUNDLES = (
    "SELECT id FROM loom.jobs WHERE kind = $2 AND org = $1 AND state IN ('failed', 'cancelled') "
    "AND finished_at > now() - make_interval(secs => $3) "
    "AND payload->>'kind' IN ('export', 'upload')"
)

# The carries of processes booting together run one at a time: one that read the ledger
# before another's ended would insert again a job deleted since. A session lock, on the
# boot's own session, held across the inserts and the ledger's deletes.
_CARRY_LOCK = "SELECT pg_advisory_lock(hashtextextended('loom.jobs/instance_transfer/carry', 0))"
# A job of each carried transfer's id, as its ledger row stood; one that exists is kept.
_CARRY = """
INSERT INTO loom.jobs (org, id, kind, state, lease_until, payload, last_error, created_at,
    updated_at, finished_at)
SELECT $1, t.id, $2, t.state, t.due, t.payload::jsonb, t.error, t.created_at, t.updated_at,
    t.finished_at
FROM unnest($3::uuid[], $4::text[], $5::timestamptz[], $6::text[], $7::text[],
    $8::timestamptz[], $9::timestamptz[], $10::timestamptz[])
    AS t(id, state, due, payload, error, created_at, updated_at, finished_at)
ON CONFLICT (org, id) DO NOTHING
RETURNING id
"""


class TransferRunning(Exception):
    """A run holds the transfer under a lease that has not passed."""


def _utc(value: datetime) -> datetime:
    return to_naive_utc(value).replace(tzinfo=UTC)


def _storable(value: Any) -> Any:
    """`value` as a payload holds it: a time as UTC ISO text, and text with `?` for a NUL
    or what UTF-8 cannot encode, which jsonb refuses."""
    if isinstance(value, datetime):
        return _utc(value).isoformat()
    if isinstance(value, str):
        return value.replace("\x00", "?")
    if isinstance(value, list):
        return [_storable(v) for v in value]
    return value


def _held(fields: Mapping[str, Any]) -> dict[str, Any]:
    return {f: _storable(v) for f, v in encodable_row(dict(fields)).items()}


def payload(row: Mapping[str, Any]) -> dict[str, Any]:
    """The job payload holding `row`'s columns but its id and version."""
    return _held({f: row[f] for f in FIELDS})


def _row(job_id: Any, held: Mapping[str, Any]) -> dict[str, Any]:
    row: dict[str, Any] = {"id": str(job_id)}
    for f in FIELDS:
        row[f] = to_naive_utc(datetime.fromisoformat(held[f])) if f in _TIMES else held[f]
    return row


def row_of(job: jobs.Job) -> dict[str, Any]:
    """The transfer a claim took."""
    return _row(job.id, job.payload)


def _uuid(transfer_id: str) -> UUID | None:
    """A caller's transfer id as a job's, or None: a caller may send any text."""
    try:
        return UUID(transfer_id)
    except ValueError:
        return None


async def add(row: Mapping[str, Any], *, delay_s: float = 0) -> dict[str, Any]:
    """Queue a new transfer, due `delay_s` from now; returns it as read here, its id the
    job's."""
    held = payload(row)
    job_id = await jobs.enqueue(ORG, KIND, held, delay_s=delay_s)
    return _row(job_id, held)


def _due(row: Mapping[str, Any]) -> datetime:
    """When a carried transfer's job falls due: an open one in the order it was queued, a
    receiving upload once it took no part for `UPLOAD_IDLE`; a finished one's lease ended
    when it did."""
    if row["status"] == "receiving":
        return _utc(row["updated_at"]) + UPLOAD_IDLE
    if row["status"] in ("queued", "running"):
        return _utc(row["created_at"])
    return _utc(row["updated_at"])


async def lock_carry(conn: Any) -> None:
    """Take the carry's lock on `conn`, a dedicated session, which holds it until it
    closes."""
    await conn.execute(_CARRY_LOCK)


async def carry(conn: Any, rows: Sequence[Mapping[str, Any]]) -> int:
    """A job of each ledger transfer in `rows` (its latest version) under its id, unless a
    job of that id exists; how many were inserted. A finished one ended when its row was
    last written."""
    held = [payload(r) for r in rows]
    states = [_CARRIED_STATES[r["status"]] for r in rows]
    finished = [
        _utc(r["updated_at"]) if state in jobs.FINISHED else None
        for r, state in zip(rows, states, strict=True)
    ]
    inserted = await conn.fetch(
        _CARRY,
        ORG,
        KIND,
        [UUID(r["id"]) for r in rows],
        states,
        [_due(r) for r in rows],
        [json.dumps(h) for h in held],
        [h["error"] for h in held],
        [_utc(r["created_at"]) for r in rows],
        [_utc(r["updated_at"]) for r in rows],
        finished,
    )
    return len(inserted)


async def get(transfer_id: str) -> dict[str, Any] | None:
    """The transfer, or None when no job holds it."""
    if (job_id := _uuid(transfer_id)) is None:
        return None
    found = await pg.fetchrow(_GET, ORG, KIND, job_id)
    return None if found is None else _row(found["id"], found["payload"])


async def recent(limit: int) -> list[dict[str, Any]]:
    """The newest transfers first, deleted ones left out, each with no map or result."""
    found = await pg.fetch(_RECENT, ORG, KIND, limit)
    return [_row(r["id"], r["payload"]) for r in found]


async def claim(lease_s: float) -> jobs.Job | None:
    """The oldest due transfer, leased for `lease_s`, or None."""
    _, taken = await jobs.claim(KIND, limit=1, lease_s=lease_s)
    return taken[0] if taken else None


async def save(job: jobs.Job, row: Mapping[str, Any]) -> None:
    """A run's change to its transfer, under its token (`jobs.JobLost` once it is not)."""
    await jobs.save(job, payload(row))


async def finish(held: jobs.Held, row: Mapping[str, Any], *, retry_after_s: float = 0) -> None:
    """A run's outcome, in one transaction under its token: `ready` or `done` completes the
    job, `failed` fails it, and any other status (`queued`: held back, `running`: run
    again) makes it due again `retry_after_s` from now. The renewals stop first."""
    held.stop()
    saved = payload(row)
    async with pg.transaction() as conn:
        await jobs.save(held.job, saved, conn=conn)
        if row["status"] in ("ready", "done"):
            await jobs.complete(held.job, conn=conn)
        elif row["status"] == "failed":
            await jobs.fail(held.job, saved["error"], conn=conn)
        else:
            await jobs.fail(held.job, saved["error"], retry_after_s=retry_after_s, conn=conn)


async def fail(transfer_id: str, error: str) -> None:
    """Fail a transfer no run holds (a stored bundle an erasure reached, an upload past its
    retention); a deleted one, or one a run holds, is left as it is."""
    changes = _held({"status": "failed", "error": error, "updated_at": naive_utc_now()})
    await pg.execute(_FAIL, ORG, KIND, UUID(transfer_id), changes, changes["error"])


async def delete(transfer_id: str) -> dict[str, Any] | None:
    """Delete the transfer: its row stays, `deleted` with no map, result or error, until
    the retention sweep. None when no job holds it; TransferRunning while a run holds it
    under a lease that has not passed. A run cut off (its lease passed) is deleted as a
    queued transfer is, and its token raised, so it writes nothing more."""
    if (job_id := _uuid(transfer_id)) is None:
        return None
    async with pg.transaction() as conn:
        found = await conn.fetchrow(_LOCK, ORG, KIND, job_id)
        if found is None:
            return None
        row = _row(found["id"], found["payload"])
        if row["status"] == "deleted":
            return row
        if found["held"]:
            raise TransferRunning(transfer_id)
        gone = {**row, "status": "deleted", "map_yaml": "", "result": "", "error": ""}
        gone["updated_at"] = naive_utc_now()
        done = await conn.fetchrow(_DELETE, ORG, KIND, job_id, payload(gone))
    return _row(done["id"], done["payload"])


async def add_part(transfer_id: str, seq: int, *, last: bool, sha256: str) -> dict[str, Any] | None:
    """Count part `seq` of a receiving upload, and with `last` queue it for the worker's
    check; None once the upload no longer takes parts (deleted, failed, queued by its last
    part, or held by the idle check)."""
    job_id = UUID(transfer_id)
    async with pg.transaction() as conn:
        found = await conn.fetchrow(_LOCK, ORG, KIND, job_id)
        if found is None:
            return None
        row = _row(found["id"], found["payload"])
        row["parts"] = max(int(row["parts"]), seq + 1)
        row["updated_at"] = naive_utc_now()
        due_s = UPLOAD_IDLE.total_seconds()
        if last:
            row |= {"status": "queued", "sha256": sha256}
            due_s = 0
        done = await conn.fetchrow(_ADD_PART, ORG, KIND, job_id, payload(row), due_s)
    return None if done is None else _row(done["id"], done["payload"])


async def ended_bundles(keep: timedelta) -> list[str]:
    """The ids of the exports and uploads that failed or were deleted within `keep`."""
    found = await pg.fetch(_ENDED_BUNDLES, ORG, KIND, keep.total_seconds())
    return [str(r["id"]) for r in found]


async def sweep(*, limit: int) -> int:
    """Delete up to `limit` transfers whatever their state, each once the ledger's TTL
    would have dropped its row: `_KEPT_PAST_EXPIRY` past its `expires_at`."""
    return await jobs.sweep_expired(KIND, _KEPT_PAST_EXPIRY.total_seconds(), limit=limit)
