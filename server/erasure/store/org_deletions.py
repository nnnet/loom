"""The org_delete job's records (docs/architecture/cells.md, "Deleting an org"): Postgres's
`loom.org_deletions` on a cell, ClickHouse's with no router (`org_admins.local`), each row
rewritten whole by the job alone, and the reads of the orgs it has to delete: a cell's
`loom.orgs`, never the router's directory, or with no router `loom.org_directory`. The
job's Postgres writes are fenced by the workers election's term (`LEADER_WRITES`), so a
pass of a deposed term cannot write an older step or cursor over a later term's: a
pooled one carries the fence, and one on the `conn` of a batch's transaction is fenced by
that transaction (`election_fence.transaction()`).

The job writes nothing to `erasure_requests` or `erasure_ledger`, which the build before
this one reads and could not judge an org's deletion by."""

from __future__ import annotations

import dataclasses
import json
from datetime import datetime
from typing import Any

from server.core import election_fence, org_admins, pg
from server.core.ch import get_client, sequential_reads
from server.core.datetimes import as_aware_utc, to_naive_utc

# A deletion's steps, in order; STUCK, DONE and CANCELLED end it.
WAIT = "wait"
PG_BATCHES = "pg"
ERASE = "erase"
DELETE = "delete"
COUNT = "count"
CLOSE = "close"
STUCK = "stuck"
DONE = "done"
CANCELLED = "cancelled"  # the org was made active or suspended again before it closed
_RETIRED = ("deleting", "deleted")


@dataclasses.dataclass
class Deletion:
    """One org's deletion: where it is (`step`) and what it waits for."""

    org: str
    stop_from: datetime  # when the job first read the org in `deleting`
    d_s: float  # the largest pass deadline among the enabled workers then (D)
    step: str
    cursor: Any = None  # the batch walk's place, or a stuck deletion's tables
    quiet_at: datetime | None = None  # when the step may run
    rounds: int = 0
    final_sums: dict[str, Any] | None = None
    completed_at: datetime | None = None
    version: int = 1  # ClickHouse's row version


def _pg_row(r: Any) -> Deletion:
    return Deletion(
        org=r["org"],
        stop_from=r["stop_from"],
        d_s=float(r["d_s"]),
        step=r["step"],
        cursor=json.loads(r["cursor"]) if isinstance(r["cursor"], str) else r["cursor"],
        quiet_at=r["quiet_at"],
        rounds=int(r["rounds"]),
        final_sums=(
            json.loads(r["final_sums"]) if isinstance(r["final_sums"], str) else r["final_sums"]
        ),
        completed_at=r["completed_at"],
    )


def _ch_row(r: dict[str, Any]) -> Deletion:
    return Deletion(
        org=r["org"],
        stop_from=as_aware_utc(r["stop_from"]),
        d_s=float(r["d_s"]),
        step=r["step"],
        cursor=json.loads(r["cursor"]) if r["cursor"] else None,
        quiet_at=as_aware_utc(r["quiet_at"]),
        rounds=int(r["rounds"]),
        final_sums=json.loads(r["final_sums"]) if r["final_sums"] else None,
        completed_at=as_aware_utc(r["completed_at"]),
        version=int(r["version"]),
    )


_PG_COLUMNS = "org, stop_from, d_s, step, cursor, quiet_at, rounds, final_sums, completed_at"
_CH_COLUMNS = (*_PG_COLUMNS.split(", "), "version")


async def clock() -> datetime:
    """The store's clock, which every wait of the job is measured on."""
    if org_admins.local():
        row = await get_client().query_one("SELECT now64(3) AS now")
        stamp: datetime | None = as_aware_utc(row["now"]) if row else None
        if stamp is None:
            raise RuntimeError("ClickHouse answered no clock")
        return stamp
    value: datetime = await pg.fetchval("SELECT clock_timestamp()")
    return value


async def registry_required() -> bool:
    """On a cell, whether its org registry is required: a deleted org has no live row,
    which only a required registry refuses. Always with no router, whose directory keeps
    the tombstone."""
    if org_admins.local():
        return True
    return bool(await pg.fetchval("SELECT EXISTS (SELECT 1 FROM loom.org_registry_state)"))


async def open_deletions() -> tuple[list[str], list[Deletion], list[Deletion]]:
    """The orgs deleting or deleted with no record, or a cancelled one, to start; the open
    records of orgs still deleting or deleted; and those of orgs that are neither now
    (an earlier build can reactivate a deleting org), which the job cancels."""
    if org_admins.local():
        with sequential_reads():
            orgs = await get_client().query_all(
                "SELECT org FROM loom.org_directory FINAL WHERE state IN {retired:Array(String)} "
                "ORDER BY org",
                params={"retired": list(_RETIRED)},
            )
            rows = await get_client().query_all(
                f"SELECT {', '.join(_CH_COLUMNS)} FROM loom.org_deletions FINAL ORDER BY org"
            )
        records = {r["org"]: _ch_row(r) for r in rows}
        found = [(str(r["org"]), records.get(r["org"])) for r in orgs]
        new = [o for o, d in found if d is None or d.step == CANCELLED]
        open_ = [d for d in records.values() if d.completed_at is None]
    else:
        orgs = await pg.fetch(
            "SELECT o.org, d.step FROM loom.orgs o LEFT JOIN loom.org_deletions d USING (org) "
            "WHERE o.state = ANY($1::text[]) ORDER BY o.org",
            list(_RETIRED),
        )
        rows = await pg.fetch(
            f"SELECT {_PG_COLUMNS} FROM loom.org_deletions WHERE completed_at IS NULL ORDER BY org"
        )
        new = [str(r["org"]) for r in orgs if r["step"] in (None, CANCELLED)]
        open_ = [_pg_row(r) for r in rows]
    retired = {str(r["org"]) for r in orgs}
    return (
        new,
        [d for d in open_ if d.org in retired],
        [d for d in open_ if d.org not in retired],
    )


async def start(org: str, d_s: float) -> Deletion:
    """A new record of `org`'s deletion, its stop wait counting from the store's clock now.
    It replaces a cancelled record; Postgres keeps any other record already there."""
    if org_admins.local():
        with sequential_reads():
            row = await get_client().query_one(
                "SELECT max(version) AS version FROM loom.org_deletions WHERE org = {org:String}",
                params={"org": org},
            )
        assert row is not None  # an aggregate with no GROUP BY answers one row
        version = int(row["version"])
        record = Deletion(org=org, stop_from=await clock(), d_s=d_s, step=WAIT, version=version)
        await save(record)
        return record
    await pg.execute(
        "INSERT INTO loom.org_deletions (org, stop_from, d_s, step) "
        f"SELECT $1, clock_timestamp(), $2, $3 WHERE {election_fence.fence(5, 6)} "
        "ON CONFLICT (org) DO UPDATE SET "
        "stop_from = excluded.stop_from, d_s = excluded.d_s, step = excluded.step, "
        "cursor = NULL, quiet_at = NULL, rounds = 0, final_sums = NULL, completed_at = NULL "
        "WHERE loom.org_deletions.step = $4",
        org,
        d_s,
        WAIT,
        CANCELLED,
        *election_fence.fence_args(),
    )
    row = await pg.fetchrow(f"SELECT {_PG_COLUMNS} FROM loom.org_deletions WHERE org = $1", org)
    if row is None:  # the fence matched nothing
        raise election_fence.TermEnded(f"org {org!r}: its deletion was not started")
    return _pg_row(row)


_PG_SAVE = (
    "UPDATE loom.org_deletions SET d_s = $2, step = $3, cursor = $4::jsonb, quiet_at = $5, "
    "rounds = $6, final_sums = coalesce(final_sums, $7::jsonb), completed_at = $8 "
    "WHERE org = $1"
)
_PG_SAVE_FENCED = f"{_PG_SAVE} AND {election_fence.fence(9, 10)}"


async def save(record: Deletion, conn: Any = None) -> None:
    """Write `record` whole; on a cell on `conn` when given, inside its transaction, which
    `election_fence.transaction()` opened, else fenced by the workers election's term. On
    a cell the meter totals are kept from the first write that had them."""
    if org_admins.local():
        record.version += 1
        row = {c: getattr(record, c) for c in _CH_COLUMNS}
        for k in ("stop_from", "quiet_at", "completed_at"):
            row[k] = to_naive_utc(row[k]) if row[k] is not None else None
        row["cursor"] = json.dumps(row["cursor"]) if row["cursor"] is not None else ""
        row["final_sums"] = json.dumps(row["final_sums"]) if row["final_sums"] else ""
        await get_client().insert("loom.org_deletions", [row])
        return
    args = (
        record.org,
        record.d_s,
        record.step,
        json.dumps(record.cursor) if record.cursor is not None else None,
        record.quiet_at,
        record.rounds,
        json.dumps(record.final_sums) if record.final_sums is not None else None,
        record.completed_at,
    )
    if conn is not None:
        await conn.execute(_PG_SAVE, *args)
    else:
        await pg.execute(_PG_SAVE_FENCED, *args, *election_fence.fence_args())


async def raise_quiet(conn: Any, org: str, left_s: float | None) -> datetime:
    """In a batch's transaction (`election_fence.transaction()`): the record's quiet time
    moves to at least when the publisher of a delivery the batch removed can land nothing
    more (its lease left plus the insert bound). The new quiet time."""
    value: datetime = await conn.fetchval(
        "UPDATE loom.org_deletions SET quiet_at = GREATEST(quiet_at, now() + "
        "make_interval(secs => greatest($2::float8, 0) + $3)) WHERE org = $1 "
        "RETURNING quiet_at",
        org,
        left_s or 0.0,
        pg.insert_bound_s(),
    )
    return value


async def reopen(org: str, step: str) -> bool:
    """Run org `org`'s deletion again from `step`, its stop wait already passed: completed
    or stuck, its rounds back to 0. False when it has no record, or a cancelled one, which
    the job's next pass replaces with a new deletion."""
    if org_admins.local():
        with sequential_reads():
            row = await get_client().query_one(
                f"SELECT {', '.join(_CH_COLUMNS)} FROM loom.org_deletions FINAL "
                "WHERE org = {org:String}",
                params={"org": org},
            )
        if row is None or row["step"] == CANCELLED:
            return False
        record = _ch_row(row)
        record.step, record.cursor, record.rounds = step, None, 0
        record.quiet_at = record.completed_at = None
        await save(record)
        return True
    done = await pg.fetchval(
        "UPDATE loom.org_deletions SET step = $2, cursor = NULL, quiet_at = NULL, rounds = 0, "
        "completed_at = NULL WHERE org = $1 AND step <> $3 RETURNING org",
        org,
        step,
        CANCELLED,
    )
    return done is not None


async def reopen_completed_since(point: datetime) -> list[str]:
    """On a cell whose ClickHouse was restored to `point`: every deletion completed after
    it runs its ClickHouse delete again. The orgs reopened."""
    rows = await pg.fetch(
        "UPDATE loom.org_deletions SET step = $2, cursor = NULL, quiet_at = NULL, rounds = 0, "
        "completed_at = NULL WHERE completed_at > $1 AND step <> $3 RETURNING org",
        point,
        ERASE,
        CANCELLED,
    )
    return sorted(str(r["org"]) for r in rows)


async def org_state(org: str) -> str | None:
    """`org`'s state in this deployment's own record of it: a cell's `loom.orgs`, or with no
    router `loom.org_directory`; None for no row."""
    if org_admins.local():
        with sequential_reads():
            row = await get_client().query_one(
                "SELECT state FROM loom.org_directory FINAL WHERE org = {org:String}",
                params={"org": org},
            )
        return None if row is None else str(row["state"])
    value = await pg.fetchval("SELECT state FROM loom.orgs WHERE org = $1", org)
    return None if value is None else str(value)


async def retired_orgs(orgs: list[str]) -> list[str]:
    """Those of `orgs` deleting or deleted in this deployment's own record, in order."""
    if not orgs:
        return []
    if org_admins.local():
        with sequential_reads():
            rows = await get_client().query_all(
                "SELECT org FROM loom.org_directory FINAL WHERE org IN {orgs:Array(String)} "
                "AND state IN {retired:Array(String)} ORDER BY org",
                params={"orgs": orgs, "retired": list(_RETIRED)},
            )
        return [str(r["org"]) for r in rows]
    if not pg.enabled():
        return []
    rows = await pg.fetch(
        "SELECT org FROM loom.orgs WHERE org = ANY($1::text[]) AND state = ANY($2::text[]) "
        "ORDER BY org",
        orgs,
        list(_RETIRED),
    )
    return [str(r["org"]) for r in rows]


async def meter_totals(org: str) -> dict[str, dict[str, int]]:
    """`org`'s usage meter totals per month and meter, from this deployment's rows: the
    latest total each process wrote per day and meter, summed."""
    with sequential_reads():
        rows = await get_client().query_all(
            "SELECT toString(toStartOfMonth(day)) AS month, meter, sum(v) AS total FROM ("
            "SELECT day, meter, process, argMax(value, version) AS v FROM loom.usage_meter "
            "WHERE org = {org:String} GROUP BY day, meter, process) "
            "GROUP BY month, meter ORDER BY month, meter",
            params={"org": org},
        )
    out: dict[str, dict[str, int]] = {}
    for r in rows:
        out.setdefault(str(r["month"]), {})[str(r["meter"])] = int(r["total"])
    return out


async def org_namespaces(org: str) -> list[str]:
    """The namespaces `org` holds rows in: registered, or holding memory or documents."""
    with sequential_reads():
        rows = await get_client().query_all(
            "SELECT DISTINCT namespace FROM ("
            "SELECT namespace FROM loom.namespaces WHERE org = {org:String} "
            "UNION ALL SELECT namespace FROM loom.memory WHERE org = {org:String} "
            "UNION ALL SELECT namespace FROM loom.documents WHERE org = {org:String}) "
            "ORDER BY namespace",
            params={"org": org},
        )
    return [str(r["namespace"]) for r in rows]
