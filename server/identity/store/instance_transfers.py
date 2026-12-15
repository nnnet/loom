"""Repository for instance transfers (migration 156): the ledger `loom.instance_transfers`,
one row per transfer version read with FINAL; the bytes of a stored bundle,
`loom.instance_transfer_parts`; and `loom.instance_transfer_orgs`, the orgs each
transfer's bundle, map or plan names, which an erasure of an org reads to drop it. Under
the Postgres authority a transfer is a job (`pg_transfers`), and a boot carries into jobs
what a ClickHouse-only build left in the ledger (`page`, `drop_transfers`)."""

from __future__ import annotations

import time
import uuid
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

from server.core.ch import own_write_reads
from server.core.ch_params import chunks
from server.core.ch_writes import encodable_row
from server.core.datetimes import naive_utc_now
from server.core.repo_base import _CHClient, _default_client
from server.erasure.domain.ledger_sql import LIVE_SESSION_ROWS
from server.identity.domain.instance_map import DELETED_VERSION

LEDGER = "loom.instance_transfers"
PARTS = "loom.instance_transfer_parts"
ORGS = "loom.instance_transfer_orgs"
COLUMNS = (
    "id",
    "version",
    "kind",
    "status",
    "requested_by",
    "orgs",
    "namespaces",
    "bundle_id",
    "map_yaml",
    "apply",
    "expect_plan",
    "parts",
    "size",
    "sha256",
    "result",
    "error",
    "attempts",
    "created_at",
    "updated_at",
    "expires_at",
)
# An upload that took no part for this long was left: it is failed and its parts dropped. Not
# a setting: far longer than any client waits between parts.
UPLOAD_IDLE = timedelta(hours=1)
# Committed before the call returns: the next read, a poll or the worker, must see it.
_SYNC = {"async_insert": 0, "wait_for_async_insert": 1}


# How much earlier than a transfer's creation an erasure's stamp may read and still count
# as requested after it: the two stamps come from different hosts' clocks.
_CLOCK_MARGIN = timedelta(minutes=5)  # not a setting: a bound on clock skew, not a policy


def new_row(
    kind: str, status: str, requested_by: str, retention_hours: int, **fields: Any
) -> dict[str, Any]:
    """The first version of a transfer; `fields` sets the columns it names."""
    now = naive_utc_now()
    row: dict[str, Any] = {
        "id": str(uuid.uuid4()),
        "version": time.time_ns(),
        "kind": kind,
        "status": status,
        "requested_by": requested_by,
        "orgs": [],
        "namespaces": [],
        "bundle_id": "",
        "map_yaml": "",
        "apply": False,
        "expect_plan": "",
        "parts": 0,
        "size": 0,
        "sha256": "",
        "result": "",
        "error": "",
        "attempts": 0,
        "created_at": now,
        "updated_at": now,
        "expires_at": now + timedelta(hours=retention_hours),
    }
    if unknown := set(fields) - set(row):
        raise TypeError(f"not a transfer column: {sorted(unknown)}")
    return {**row, **fields}


def next_row(row: dict[str, Any], **changes: Any) -> dict[str, Any]:
    """The transfer's next version: a version above the row's even when this clock runs
    behind the one that wrote it, and the last one once it is deleted."""
    later = min(max(time.time_ns(), int(row["version"]) + 1), DELETED_VERSION - 1)
    return {
        **row,
        **changes,
        "version": DELETED_VERSION if changes.get("status") == "deleted" else later,
        "updated_at": naive_utc_now(),
    }


async def write(row: dict[str, Any], *, ch: _CHClient | None = None) -> None:
    """One version of a transfer, every column given (`COLUMNS`). Every text column is
    written with `?` for a lone surrogate, which no insert encodes: a request's text, such
    as an import's map, is stored as given."""
    ch = ch or _default_client()
    await ch.insert(LEDGER, [encodable_row({c: row[c] for c in COLUMNS})], settings=_SYNC)


async def get(transfer_id: str, *, ch: _CHClient | None = None) -> dict[str, Any] | None:
    """The transfer's latest version. Read with sequential consistency, as every read of a
    transfer's rows here is but the worker's scan, which its next pass repeats: the write
    it follows (a part, an export queued, a delete) may have landed on another replica."""
    ch = ch or _default_client()
    with own_write_reads():
        row: dict[str, Any] | None = await ch.query_one(
            f"SELECT {', '.join(COLUMNS)} FROM {LEDGER} FINAL WHERE id = {{id:String}} LIMIT 1",
            params={"id": transfer_id},
        )
    return row


async def recent(limit: int, *, ch: _CHClient | None = None) -> list[dict[str, Any]]:
    """The newest transfers first, deleted ones left out, each without its map and
    result: a list never reads them."""
    ch = ch or _default_client()
    listed = ", ".join("'' AS " + c if c in ("map_yaml", "result") else c for c in COLUMNS)
    with own_write_reads():  # the dashboard lists right after its own export or upload
        rows: list[dict[str, Any]] = await ch.query_all(
            f"SELECT {listed} FROM {LEDGER} FINAL WHERE status != 'deleted' "
            "ORDER BY created_at DESC LIMIT {limit:UInt32}",
            params={"limit": limit},
        )
    return rows


async def page(after: str, limit: int, *, ch: _CHClient | None = None) -> list[dict[str, Any]]:
    """Up to `limit` transfers whose id sorts after `after`, in id order, each its latest
    version, map and result included: what a boot under the Postgres authority carries
    into jobs."""
    ch = ch or _default_client()
    with own_write_reads():
        rows: list[dict[str, Any]] = await ch.query_all(
            f"SELECT {', '.join(COLUMNS)} FROM {LEDGER} FINAL WHERE id > {{after:String}} "
            "ORDER BY id LIMIT {limit:UInt32}",
            params={"after": after, "limit": limit},
        )
    return rows


async def drop_transfers(transfer_ids: Sequence[str], *, ch: _CHClient | None = None) -> None:
    """Delete every version of each transfer: one carried into a job."""
    ch = ch or _default_client()
    for some in chunks(sorted(transfer_ids)):
        await ch.execute(
            f"DELETE FROM {LEDGER} WHERE id IN {{ids:Array(String)}}", params={"ids": some}
        )


async def open_transfers(
    limit: int, idle_before: datetime, *, refused: Sequence[str], ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The ids of the transfers the worker has to settle, oldest first: queued ones, running
    ones whose run may have stopped (its lease tells), and uploads that took no part since
    `idle_before`. The worker reads each again by id once it holds its lease. An export or
    import the org index names a `refused` org for (`org_registry.work_refused`) waits
    and takes no slot; an upload writes no org's rows and never waits."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"limit": limit, "idle": idle_before}
    waiting = ""
    for n, some in enumerate(chunks(sorted(refused))):
        name = f"refused{n or ''}"
        params[name] = some
        waiting += (
            f" AND (kind = 'upload' OR id NOT IN (SELECT transfer_id FROM {ORGS} "
            f"WHERE org IN {{{name}:Array(String)}}))"
        )
    rows: list[dict[str, Any]] = await ch.query_all(
        f"SELECT id FROM {LEDGER} FINAL WHERE (status IN ('queued', 'running') "
        "OR (status = 'receiving' AND updated_at < {idle:DateTime64(3)})) "
        f"{waiting} ORDER BY created_at LIMIT {{limit:UInt32}}",
        params=params,
    )
    return rows


async def leftovers(limit: int, *, ch: _CHClient | None = None) -> list[dict[str, Any]]:
    """What a run cut off after its transfer ended left behind: the id, kind, status and
    version of each deleted or failed transfer that still holds parts, of each deleted one
    that still has an older version, and of each import that ended with no map (an
    erasure reached it) while an older version still holds one."""
    ch = ch or _default_client()
    with own_write_reads():
        rows: list[dict[str, Any]] = await ch.query_all(
            f"SELECT id, kind, status, version FROM {LEDGER} FINAL "
            f"WHERE (status IN ('deleted', 'failed') AND id IN (SELECT transfer_id FROM {PARTS})) "
            f"OR (status = 'deleted' AND id IN "
            f"(SELECT id FROM {LEDGER} WHERE version < {{deleted:UInt64}})) "
            f"OR (status = 'failed' AND kind = 'import' AND map_yaml = '' AND id IN "
            f"(SELECT id FROM {LEDGER} WHERE map_yaml != '')) "
            "LIMIT {limit:UInt32}",
            params={"deleted": DELETED_VERSION, "limit": limit},
        )
    return rows


async def put_part(
    transfer_id: str,
    seq: int,
    data: bytes,
    expires_at: datetime,
    *,
    ch: _CHClient | None = None,
) -> None:
    ch = ch or _default_client()
    await ch.insert(
        PARTS,
        [{"transfer_id": transfer_id, "seq": seq, "data": data, "expires_at": expires_at}],
        settings=_SYNC,
    )


async def part(transfer_id: str, seq: int, *, ch: Any = None) -> bytes:
    """One part's bytes, the copy the bundle's SHA-256 was taken over; empty when the
    transfer holds no such part (a stored part never is)."""
    ch = ch or _default_client()
    with own_write_reads():
        data: bytes = await ch.raw_bytes(
            f"SELECT data FROM {PARTS} FINAL WHERE transfer_id = {{id:String}} "
            "AND seq = {seq:UInt32} LIMIT 1 FORMAT RawBLOB",
            {"id": transfer_id, "seq": seq},
        )
    return data


async def held_parts(transfer_id: str, *, ch: _CHClient | None = None) -> list[int]:
    """The part numbers a transfer holds, in order."""
    ch = ch or _default_client()
    with own_write_reads():
        rows = await ch.query_all(
            f"SELECT DISTINCT seq FROM {PARTS} WHERE transfer_id = {{id:String}} ORDER BY seq",
            params={"id": transfer_id},
        )
    return [int(r["seq"]) for r in rows]


async def holding_parts(transfer_ids: Sequence[str], *, ch: _CHClient | None = None) -> list[str]:
    """Which of the transfers still hold a part."""
    ch = ch or _default_client()
    held: list[str] = []
    with own_write_reads():
        for some in chunks(sorted(transfer_ids)):
            rows = await ch.query_all(
                f"SELECT DISTINCT transfer_id FROM {PARTS} "
                "WHERE transfer_id IN {ids:Array(String)}",
                params={"ids": some},
            )
            held += [str(r["transfer_id"]) for r in rows]
    return held


async def index_orgs(
    transfer_id: str, orgs: Sequence[str], expires_at: datetime, *, ch: _CHClient | None = None
) -> None:
    """Name each org the transfer's bundle, map or plan carries, for an erasure of it: kept a
    day past a ledger row expiring at `expires_at`, since each table's TTL removes rows at
    its own merges."""
    ch = ch or _default_client()
    await ch.insert(
        ORGS,
        [{"org": o, "transfer_id": transfer_id, "expires_at": expires_at} for o in sorted(orgs)],
        settings=_SYNC,
    )


async def drop_parts(transfer_id: str, *, ch: _CHClient | None = None) -> None:
    """Delete a transfer's stored bundle. The rows naming its orgs stay, a day past its
    ledger row, unless an erasure of one of them deletes them."""
    ch = ch or _default_client()
    await ch.execute(
        f"DELETE FROM {PARTS} WHERE transfer_id = {{id:String}}", params={"id": transfer_id}
    )


async def drop_older_versions(
    transfer_id: str, below: int = DELETED_VERSION, *, ch: _CHClient | None = None
) -> None:
    """Delete every version of the transfer below `below`, by default every one but a
    deleted one: an older version holds the map and the result until a merge would
    collapse them."""
    ch = ch or _default_client()
    await ch.execute(
        f"DELETE FROM {LEDGER} WHERE id = {{id:String}} AND version < {{below:UInt64}}",
        params={"id": transfer_id, "below": below},
    )


def _erasure_label(row: dict[str, Any]) -> str:
    """How a refusal names an erasure: its id, or a session delete by its namespace and
    time, which says more to the operator than the id of a saga a writer started."""
    if row["scope_type"] != "session":
        return str(row["id"])
    at = row["requested_at"]
    return f"a session delete in {row['session_namespace']} at {at:%Y-%m-%d %H:%M} UTC"


async def erased_since(
    orgs: Sequence[str],
    since: datetime,
    *,
    unfinished: bool = False,
    ch: _CHClient | None = None,
) -> list[str]:
    """The erasures of `orgs` requested at or after `since`, whatever their status: a
    bundle stored since may hold what they delete. With `unfinished`, also every one that
    has not completed, however old (a session saga's for 6 days: an older checkpoint its
    TTL left is not one): its saga may yet reach a transfer named by the orgs. The first
    10 by id, each as `_erasure_label` names it. Sequential: a request acknowledged on
    another replica counts. The orgs go in parts that each fit a form field."""
    ch = ch or _default_client()
    cut = (since - _CLOCK_MARGIN).replace(microsecond=0)
    open_ = f" OR (status != 'completed' AND {LIVE_SESSION_ROWS})" if unfinished else ""
    found: dict[str, str] = {}
    with own_write_reads():
        for part in chunks(sorted(set(orgs))):
            rows = await ch.query_all(
                "SELECT toString(id) AS id, scope_type, requested_at, "
                "JSONExtractString(scope_value, 'namespace') AS session_namespace "
                "FROM loom.erasure_requests FINAL WHERE org IN {orgs:Array(String)} "
                f"AND (requested_at >= {{since:DateTime}}{open_}) ORDER BY id LIMIT 10",
                params={"orgs": part, "since": cut},
            )
            found |= {str(r["id"]): _erasure_label(r) for r in rows}
    return [found[i] for i in sorted(found)[:10]]
