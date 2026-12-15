"""loom.knowledge_uploads and loom.knowledge_ingestions: verified uploads and the
jobs that extract (through the extractor service), chunk, embed and publish them.

An upload is one row, written once after its bytes are stored and checked; it
holds the original from the sweep until `expires_at`. Under the Postgres authority the
uploads are Postgres's (`pg_uploads`): its first boot copies the unexpired rows of this
table and then empties it (`unexpired_uploads`, `clear_uploads`). An ingestion is a
ReplacingMergeTree(version) row per state change, read with FINAL; every new
version carries every column forward (`ingestion_row`).
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from server.core import org_registry
from server.core.ch_params import chunks
from server.core.repo_base import _CHClient, _default_client

UPLOADS = "loom.knowledge_uploads"
INGESTIONS = "loom.knowledge_ingestions"
CANCELS = "loom.knowledge_ingest_cancels"

# A job's stages, in order (`stage`: where a processing job is, or where it last
# ran; empty once it publishes).
PARSE, EMBED, PUBLISH = "parse", "embed", "publish"

INGESTION_COLUMNS = (
    "org",
    "namespace",
    "ingestion_id",
    "source_uri",
    "upload_id",
    "sha256",
    "filename",
    "content_type",
    "title",
    "description",
    "tags",
    "metadata",
    "options",
    "expected_revision",
    "allow_partial",
    "state",
    "stage",
    "attempts",
    "next_attempt_at",
    "error_code",
    "error_message",
    "format",
    "coverage",
    "warnings",
    "artifact_sha256",
    "chunks",
    "revision",
    # The chunk version a run inserted before its document row: retired unless
    # the document switched to it (a publish that stopped halfway).
    "doc_version",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "source_class",
    "created_at",
    "updated_at",
    "version",
)

_DEFAULTS: dict[str, Any] = {
    "filename": "",
    "content_type": "",
    "title": "",
    "description": "",
    "tags": [],
    "metadata": "{}",
    "options": "{}",
    "expected_revision": -1,
    "allow_partial": False,
    "stage": "",
    "attempts": 0,
    "error_code": "",
    "error_message": "",
    "format": "",
    "coverage": "",
    "warnings": [],
    "artifact_sha256": "",
    "chunks": 0,
    "revision": 0,
    "doc_version": 0,
    "agent": "-",
    "user_id": "-",
    "session_id": "-",
    "actor": "",
    "source_class": "",
}


# The job times, kept to the millisecond.
TIME_COLUMNS = ("next_attempt_at", "created_at", "updated_at")


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def ingestion_row(existing: dict[str, Any] | None = None, /, **fields: Any) -> dict[str, Any]:
    """The one way to build a loom.knowledge_ingestions row: the schema
    defaults, then every column of `existing`, then `fields`, with a fresh
    `version` and `updated_at`. A version row that left a column out would
    reset it for every FINAL reader."""
    unknown = set(fields) - set(INGESTION_COLUMNS)
    if unknown:
        raise ValueError(f"ingestion_row: not a column: {sorted(unknown)}")
    now = _now()
    row: dict[str, Any] = {**_DEFAULTS, "created_at": now, "next_attempt_at": now}
    if existing is not None:
        row.update({c: existing[c] for c in INGESTION_COLUMNS if c in existing})
    row.update(fields)
    row["updated_at"] = now
    row["version"] = max(time.time_ns(), int(row.get("version") or 0) + 1)
    missing = [c for c in INGESTION_COLUMNS if c not in row]
    if missing:
        raise ValueError(f"ingestion_row: missing {missing}")
    # To the millisecond, as the DateTime64(3) columns keep them: a job read from
    # Postgres (`pg_jobs`) compares equal to its ClickHouse projection.
    for column in TIME_COLUMNS:
        at = row[column]
        row[column] = at.replace(microsecond=at.microsecond // 1000 * 1000)
    return {c: row[c] for c in INGESTION_COLUMNS}


async def insert_upload(row: dict[str, Any], *, ch: _CHClient | None = None) -> None:
    ch = ch or _default_client()
    await ch.insert(UPLOADS, [row], settings={"async_insert": 0})


def upload_row(
    *,
    org: str,
    namespace: str,
    sha256: str,
    size: int,
    filename: str,
    content_type: str,
    fmt: str,
    author: dict[str, str],
    ttl_s: int,
) -> dict[str, Any]:
    now = _now()
    return {
        "org": org,
        "namespace": namespace,
        "upload_id": str(uuid.uuid4()),
        "sha256": sha256,
        "size": size,
        "filename": filename,
        "content_type": content_type,
        "format": fmt,
        "agent": author["agent"],
        "user_id": author["user_id"],
        "session_id": author["session_id"],
        "actor": author["actor"],
        "source_class": author["source_class"],
        "created_at": now,
        "expires_at": now + timedelta(seconds=ttl_s),
    }


async def get_upload(
    org: str, namespace: str, upload_id: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    ch = ch or _default_client()
    row = await ch.query_one(
        "SELECT upload_id, toString(sha256) AS sha256, size, filename,"
        " toString(content_type) AS content_type, toString(format) AS format, agent, user_id,"
        f" actor, created_at, expires_at FROM {UPLOADS}"
        " WHERE org = {org:String} AND namespace = {ns:String} AND upload_id = {id:UUID} LIMIT 1",
        params={"org": org, "ns": namespace, "id": upload_id},
    )
    return {**row, "upload_id": str(row["upload_id"])} if row else None


async def unexpired_uploads(
    after: Sequence[str] | None, limit: int, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Up to `limit` unexpired uploads past the key `after` (org, namespace, upload_id) in
    the table's key order, every column: a page of the copy the first boot under the
    Postgres authority makes (`server/knowledge/app/uploads_boot.py`). The expiry is read
    first (PREWHERE), so the other columns are read only in granules holding a page row."""
    ch = ch or _default_client()
    where = ""
    params: dict[str, Any] = {"lim": int(limit)}
    if after is not None:
        # The plain bound is what the key analysis uses; the tuple orders within it.
        where = (
            " WHERE org >= {org:String}"
            " AND (org, namespace, upload_id) > ({org:String}, {ns:String}, {id:UUID})"
        )
        params.update(org=after[0], ns=after[1], id=after[2])
    rows = await ch.query_all(
        "SELECT org, namespace, upload_id, toString(sha256) AS sha256, size, filename,"
        " toString(content_type) AS content_type, toString(format) AS format, agent, user_id,"
        " session_id, actor, toString(source_class) AS source_class, created_at, expires_at"
        f" FROM {UPLOADS} PREWHERE expires_at > now64(3){where}"
        " ORDER BY org, namespace, upload_id LIMIT {lim:UInt32}",
        params=params,
    )
    return [{**r, "upload_id": str(r["upload_id"])} for r in rows]


async def clear_uploads(*, ch: _CHClient | None = None) -> None:
    """Submit the delete of every upload, not waited for: under the Postgres authority no
    path reads the table once the first boot copied the unexpired ones."""
    ch = ch or _default_client()
    await ch.execute(
        "ALTER TABLE loom.knowledge_uploads DELETE WHERE 1 SETTINGS mutations_sync = 0"
    )


async def insert_cancel(
    org: str,
    namespace: str,
    ingestion_id: str,
    author: dict[str, str],
    *,
    ch: _CHClient | None = None,
) -> None:
    """Record a cancel of the job: a row of its own, so it never replaces a
    version of the job the worker saved after the caller read it."""
    ch = ch or _default_client()
    row = {
        "org": org,
        "namespace": namespace,
        "ingestion_id": ingestion_id,
        **{c: author[c] for c in ("agent", "user_id", "session_id", "actor")},
        "requested_at": _now(),
    }
    await ch.insert(CANCELS, [row], settings={"async_insert": 0})


async def cancel_requested(
    org: str, namespace: str, ingestion_id: str, *, ch: _CHClient | None = None
) -> bool:
    ch = ch or _default_client()
    row = await ch.query_one(
        f"SELECT 1 AS hit FROM {CANCELS} WHERE org = {{org:String}} AND namespace = {{ns:String}}"
        " AND ingestion_id = {id:UUID} LIMIT 1",
        params={"org": org, "ns": namespace, "id": ingestion_id},
    )
    return row is not None


async def insert_ingestion(row: dict[str, Any], *, ch: _CHClient | None = None) -> None:
    ch = ch or _default_client()
    await ch.insert(INGESTIONS, [row], settings={"async_insert": 0})


_SELECT = (
    # The filtered columns (ingestion_id, state) are selected as stored: an alias
    # of the same name would shadow the column in WHERE. `_job` makes the id a string.
    "SELECT org, namespace, ingestion_id, source_uri,"
    " toString(upload_id) AS upload_id, toString(sha256) AS sha256, filename,"
    " toString(content_type) AS content_type, title, description, tags, metadata, options,"
    " expected_revision, allow_partial, state, toString(stage) AS stage,"
    " attempts, next_attempt_at, toString(error_code) AS error_code, error_message,"
    " toString(format) AS format, coverage, warnings, artifact_sha256, chunks, revision,"
    " doc_version, agent, user_id, session_id, actor,"
    " toString(source_class) AS source_class,"
    f" created_at, updated_at, version FROM {INGESTIONS} FINAL"
)


# Rows the table's TTL has expired, which it drops only at a later merge: the queue never
# offers or waits on them, and `knowledge.inspect` leaves them out (`pg_jobs.TTL` is the
# same window).
UNEXPIRED = "updated_at >= now64(3) - INTERVAL 30 DAY"


def _job(row: dict[str, Any]) -> dict[str, Any]:
    return {**row, "ingestion_id": str(row["ingestion_id"]), "state": str(row["state"])}


async def get_ingestion(
    org: str, namespace: str, ingestion_id: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    ch = ch or _default_client()
    row = await ch.query_one(
        f"{_SELECT} WHERE org = {{org:String}} AND namespace = {{ns:String}}"
        " AND ingestion_id = {id:UUID} LIMIT 1",
        params={"org": org, "ns": namespace, "id": ingestion_id},
    )
    return _job(row) if row else None


async def due(
    limit: int, *, stale_after_s: float, refused: Sequence[str], ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The worker's queue across tenants.

    One source's jobs run one at a time, oldest first: only the oldest open job
    of each source is a candidate, so a later ingest of the source waits until
    the earlier one ends, and a job a crashed pass left `processing` (no worker
    has updated it for `stale_after_s`; the lease decides) runs again before any
    later one of its source. A candidate is due when it is pending and its next
    attempt is due, or processing and stale; a job a live worker is running is
    not, so running jobs never fill a pass.

    Fair across namespaces: each offers one due candidate, a stale processing
    job first, and the namespace served longest ago (its latest job change
    other than a queued job, within a day; or never) comes first, so one
    namespace's backlog takes turns with every other's. The `refused` orgs
    (`org_registry.work_refused`) offer none, so a suspended org's backlog takes no
    turn."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"stale": int(stale_after_s * 1000), "lim": int(limit)}
    left_out = org_registry.ch_refused_sql("org", refused, params)
    rows = await ch.query_all(
        "SELECT c.* FROM (SELECT h.* FROM ("
        f"{_SELECT} WHERE state IN ('pending', 'processing') AND {UNEXPIRED}{left_out}"
        " ORDER BY created_at, toString(ingestion_id) LIMIT 1 BY org, namespace, source_uri) AS h"
        " WHERE (h.state = 'pending' AND h.next_attempt_at <= now64(3))"
        " OR (h.state = 'processing'"
        " AND h.updated_at <= now64(3) - toIntervalMillisecond({stale:UInt64}))"
        " ORDER BY h.state = 'processing' DESC, h.next_attempt_at"
        " LIMIT 1 BY h.org, h.namespace) AS c"
        " LEFT JOIN (SELECT org, namespace, max(updated_at) AS last_served"
        f" FROM {INGESTIONS} FINAL WHERE state != 'pending'"
        " AND updated_at > now64(3) - INTERVAL 1 DAY GROUP BY org, namespace) AS s"
        " ON c.org = s.org AND c.namespace = s.namespace"
        # ifNull: with join_use_nulls a namespace never served reads NULL, which sorts last.
        " ORDER BY ifNull(s.last_served, toDateTime64(0, 3)), c.next_attempt_at"
        " LIMIT {lim:UInt32}",
        params=params,
    )
    return [_job(r) for r in rows]


async def older_open(job: dict[str, Any], *, limit: int, ch: _CHClient | None = None) -> list[str]:
    """The ids of the `limit` oldest open jobs of `job`'s source created before it: the
    queue runs a source's jobs one at a time, oldest first. Ties of one millisecond go
    by the id's text, as `due` and `pg_jobs`' queue order them."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT toString(ingestion_id) AS id FROM {INGESTIONS} FINAL WHERE org = {{org:String}}"
        " AND namespace = {ns:String} AND source_uri = {uri:String}"
        f" AND state IN ('pending', 'processing') AND {UNEXPIRED}"
        " AND (created_at, toString(ingestion_id)) < ({at:DateTime64(3)}, {id:String})"
        " ORDER BY created_at, toString(ingestion_id) LIMIT {lim:UInt32}",
        params={
            "org": job["org"],
            "ns": job["namespace"],
            "uri": job["source_uri"],
            "at": job["created_at"],
            "id": job["ingestion_id"],
            "lim": int(limit),
        },
    )
    return [str(r["id"]) for r in rows]


async def open_for_source(
    org: str, namespace: str, source_uri: str, *, limit: int, ch: _CHClient | None = None
) -> list[str]:
    """The ids of at most `limit` jobs of the source still to run or running."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT toString(ingestion_id) AS id FROM {INGESTIONS} FINAL WHERE org = {{org:String}}"
        " AND namespace = {ns:String} AND source_uri = {uri:String}"
        f" AND state IN ('pending', 'processing') AND {UNEXPIRED} LIMIT {{lim:UInt32}}",
        params={"org": org, "ns": namespace, "uri": source_uri, "lim": int(limit)},
    )
    return [str(r["id"]) for r in rows]


def uuid_key_order(ingestion_id: str) -> tuple[int, int]:
    """Where ClickHouse sorts a UUID: by its last 8 bytes, then its first 8."""
    n = uuid.UUID(ingestion_id).int
    return n & 0xFFFF_FFFF_FFFF_FFFF, n >> 64


async def versions(
    org: str, namespace: str, ids: list[str], *, ch: _CHClient | None = None
) -> dict[str, int]:
    """The version ClickHouse holds of each of `ids` it holds, in chunks that fit one
    form field (`ch_params.chunks`). The ids go in the table's key order, so each chunk
    reads one stretch of the namespace's granules (random ids in each would read most of
    a large namespace every time)."""
    ch = ch or _default_client()
    out: dict[str, int] = {}
    for batch in chunks(sorted(ids, key=uuid_key_order)):
        rows = await ch.query_all(
            f"SELECT toString(ingestion_id) AS id, version FROM {INGESTIONS} FINAL"
            " WHERE org = {org:String} AND namespace = {ns:String}"
            " AND ingestion_id IN {ids:Array(UUID)}",
            params={"org": org, "ns": namespace, "ids": batch},
        )
        out.update((str(r["id"]), int(r["version"])) for r in rows)
    return out


# The originals the namespace's open ingestions need.
INGESTIONS_HELD_SQL = (
    f"SELECT toString(sha256) AS sha FROM {INGESTIONS} FINAL"
    " WHERE org = {org:String} AND namespace = {ns:String} AND state IN ('pending', 'processing')"
)
# The originals the namespace's unexpired uploads and open ingestions need.
HELD_SQL = (
    f"SELECT toString(sha256) AS sha FROM {UPLOADS}"
    " WHERE org = {org:String} AND namespace = {ns:String} AND expires_at > now64(3)"
    f" UNION DISTINCT {INGESTIONS_HELD_SQL}"
)


def held_sql() -> str:
    """The ClickHouse read of the originals a namespace's uploads and ingestions hold. Under
    the Postgres authority the uploads are Postgres's (`pg_uploads.held_among`), so it
    reads the ingestions alone, and no upload's sha is bound into a ClickHouse statement."""
    from server.core import pg

    return INGESTIONS_HELD_SQL if pg.enabled() else HELD_SQL
