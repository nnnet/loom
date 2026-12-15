"""loom.knowledge_uploads under the Postgres authority: one row per verified upload, the
scoped identity a caller names in knowledge.ingest, with the ClickHouse table's columns.

An upload holds its original from the originals sweep until `expires_at`
(`held_among`), and from another user's erasure while that user's own upload is
unexpired (`steps_memory._others_owed_originals`). The retention sweep deletes a row
7 days after it expires, as the ClickHouse table's TTL does (`expire`). An erasure of
its namespace or its uploader deletes it (`pg_knowledge.delete`). The first boot under
the Postgres authority copies the unexpired ClickHouse rows (`copy`,
`server/knowledge/app/uploads_boot.py`); from then on ClickHouse's table is not read.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from server.core import pg
from server.core.errors import ValidationError

# A row is deleted this long after it expires, as loom.knowledge_uploads' TTL drops it.
KEPT_AFTER_EXPIRY = timedelta(days=7)  # not a setting: the ClickHouse table's TTL
_GONE = f"expires_at < now() - make_interval(days => {KEPT_AFTER_EXPIRY.days})"

COLUMNS = (
    "org",
    "namespace",
    "upload_id",
    "sha256",
    "size",
    "filename",
    "content_type",
    "format",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "source_class",
    "created_at",
    "expires_at",
)
# Every column but the id, the size and the times is text.
TEXT_COLUMNS = tuple(
    c for c in COLUMNS if c not in ("upload_id", "size", "created_at", "expires_at")
)
_TYPES = {
    "upload_id": "uuid",
    "size": "bigint",
    "created_at": "timestamptz",
    "expires_at": "timestamptz",
}

_INSERT = (
    f"INSERT INTO loom.knowledge_uploads ({', '.join(COLUMNS)}) "
    f"VALUES ({', '.join(f'${i}' for i in range(1, len(COLUMNS) + 1))})"
)
# The rows a boot copies, in one statement; an upload Postgres already holds stays.
_COPY = (
    f"INSERT INTO loom.knowledge_uploads ({', '.join(COLUMNS)}) SELECT * FROM unnest("
    + ", ".join(f"${i}::{_TYPES.get(c, 'text')}[]" for i, c in enumerate(COLUMNS, 1))
    + ") ON CONFLICT (org, namespace, upload_id) DO NOTHING"
)
_GET = (
    "SELECT upload_id, sha256, size, filename, content_type, format, agent, user_id, actor,"
    " created_at, expires_at FROM loom.knowledge_uploads"
    " WHERE org = $1 AND namespace = $2 AND upload_id = $3"
)
# Oldest expiry first from the retention worker's cursor ($2), on knowledge_uploads_by_expiry.
_EXPIRE = (
    "WITH gone AS (DELETE FROM loom.knowledge_uploads WHERE ctid IN ("
    f"SELECT ctid FROM loom.knowledge_uploads WHERE {_GONE}"
    " AND expires_at >= coalesce($2::timestamptz, '-infinity')"
    " ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING expires_at)"
    " SELECT count(*), max(expires_at) FROM gone"
)


def _naive(at: datetime) -> datetime:
    """A time as the upload's ClickHouse row reads it: naive UTC."""
    return at.astimezone(UTC).replace(tzinfo=None)


def _aware(at: datetime) -> datetime:
    return at.replace(tzinfo=UTC) if at.tzinfo is None else at


def storable(row: dict[str, Any]) -> bool:
    """Whether Postgres can hold the upload `row`: none of its text holds a NUL or a lone
    surrogate."""
    return not pg.unstorable([str(row[c]) for c in TEXT_COLUMNS])


def _value(column: str, value: Any) -> Any:
    if column == "upload_id":
        return UUID(str(value))
    if column == "size":
        return int(value)
    if column in ("created_at", "expires_at"):
        return _aware(value)
    return str(value)


def _args(row: dict[str, Any]) -> list[Any]:
    return [_value(c, row[c]) for c in COLUMNS]


async def insert(row: dict[str, Any]) -> None:
    """A new upload (`ingestions.upload_row`). One Postgres cannot store is refused: its
    original, stored already, is then an upload never ingested, which the sweep deletes."""
    if not storable(row):
        raise ValidationError("the upload's file name or author holds a NUL or a lone surrogate")
    async with pg.transaction() as conn:
        await conn.execute(_INSERT, *_args(row))


async def get(org: str, namespace: str, upload_id: str) -> dict[str, Any] | None:
    """The upload as `ingestions.get_upload` answers it, or None."""
    if pg.unstorable([org, namespace]):
        return None
    row = await pg.fetchrow(_GET, org, namespace, UUID(upload_id))
    if row is None:
        return None
    return {
        **dict(row),
        "upload_id": str(row["upload_id"]),
        "created_at": _naive(row["created_at"]),
        "expires_at": _naive(row["expires_at"]),
    }


async def held_among(org: str, namespace: str, shas: Sequence[str]) -> set[str]:
    """Of `shas`, the originals the namespace's unexpired uploads hold."""
    if not shas or pg.unstorable([org, namespace]):
        return set()
    rows = await pg.fetch(
        "SELECT DISTINCT sha256 FROM loom.knowledge_uploads WHERE org = $1 AND namespace = $2"
        " AND sha256 = ANY($3::text[]) AND expires_at > now()",
        org,
        namespace,
        list(shas),
    )
    return {str(r["sha256"]) for r in rows}


async def copy(conn: Any, rows: Sequence[dict[str, Any]]) -> int:
    """Insert the uploads `rows` a ClickHouse-only build wrote, each `storable`, on the
    caller's transaction; those Postgres holds already stay. Returns how many it inserted."""
    if not rows:
        return 0
    columns = [list(column) for column in zip(*(_args(r) for r in rows), strict=True)]
    status = await conn.execute(_COPY, *columns)
    return int(str(status).split()[-1])


async def expire(limit: int, after: datetime | None = None) -> tuple[int, datetime | None]:
    """Delete up to `limit` uploads 7 days past their expiry, oldest first from `after`
    (the retention worker's cursor). Returns how many, and the latest expiry deleted."""
    row = await pg.fetchrow(_EXPIRE, int(limit), after)
    return int(row[0]), row[1]


async def expired_age(after: datetime | None = None) -> float:
    """Seconds since the first upload `expire` would delete from `after` became due; 0 for
    none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - expires_at"
        f" - make_interval(days => {KEPT_AFTER_EXPIRY.days})) "
        f"FROM loom.knowledge_uploads WHERE {_GONE} "
        "AND expires_at >= coalesce($1::timestamptz, '-infinity') ORDER BY expires_at LIMIT 1",
        after,
    )
    return float(age or 0)
