"""The signing keyring's statements under the Postgres authority (`server.auth.keyring`).

`loom.signing_keys` has one row per kid, and kid `default` holds the root secret's record.
Every process reads the whole table on its refresh. A rotation inserts a row, and a retire
sets `retired_at` on the existing one. The upgrade's boot copies ClickHouse's rows in. Times
come from the Postgres clock and reach the keyring as naive UTC, as ClickHouse's do."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from server.core import pg

log = logging.getLogger(__name__)

_TIMES = ("created_at", "activate_at", "retired_at", "server_now")
_COLUMNS = "kid, algorithm, sealed_key, public_pem, created_at, activate_at, retired_at"

# The keyring's read (`keyring.READ_SQL`'s columns), with the Postgres clock as server_now.
READ_SQL = (
    "SELECT kid, algorithm, sealed_key, public_pem, activate_at, "
    "retired_at IS NOT NULL AS retired, clock_timestamp() AS server_now "
    "FROM loom.signing_keys"
)


def _naive(row: Any) -> dict[str, Any]:
    """A row with its times as naive UTC, which the keyring compares with its own clock."""
    out = dict(row)
    for name in _TIMES:
        if isinstance(out.get(name), datetime):
            out[name] = out[name].astimezone(UTC).replace(tzinfo=None)
    return out


def _aware(at: datetime | None) -> datetime | None:
    """A naive UTC time (the keyring's, or ClickHouse's) as Postgres stores it."""
    return at.replace(tzinfo=UTC) if at is not None and at.tzinfo is None else at


async def rows(conn: Any = None) -> list[dict[str, Any]]:
    """Every row as the keyring reads it, on `conn` or else a pooled connection."""
    found = await (pg.fetch(READ_SQL) if conn is None else conn.fetch(READ_SQL))
    return [_naive(r) for r in found]


async def get(kid: str) -> dict[str, Any] | None:
    """The row of `kid`, or None when there is none."""
    if pg.unstorable(kid):
        return None
    row = await pg.fetchrow(f"SELECT {_COLUMNS} FROM loom.signing_keys WHERE kid = $1", kid)
    return None if row is None else _naive(row)


async def listing() -> list[dict[str, Any]]:
    found = await pg.fetch(
        "SELECT kid, algorithm, created_at, activate_at, retired_at "
        "FROM loom.signing_keys ORDER BY activate_at"
    )
    return [_naive(r) for r in found]


async def now() -> datetime:
    """The Postgres clock, which a rotation's activate_at and a retire's retired_at use."""
    at: datetime = await pg.fetchval("SELECT clock_timestamp()")
    return at.astimezone(UTC).replace(tzinfo=None)


async def record_root(kid: str, record: str, *, force: bool) -> None:
    """Write the root's `record` into the row of `kid` when it holds none (always, with
    `force`). A retired root stays retired: only the record changes."""
    await pg.execute(
        "INSERT INTO loom.signing_keys (kid, algorithm, sealed_key, activate_at) "
        "VALUES ($1, 'HS256', $2, 'epoch') "
        "ON CONFLICT (kid) DO UPDATE SET sealed_key = EXCLUDED.sealed_key "
        "WHERE $3::boolean OR loom.signing_keys.sealed_key = ''",
        kid,
        record,
        force,
    )


async def insert(row: dict[str, Any]) -> None:
    """A rotation's new key."""
    await pg.execute(
        f"INSERT INTO loom.signing_keys ({_COLUMNS}) VALUES ($1, $2, $3, $4, $5, $6, $7)",
        row["kid"],
        row["algorithm"],
        row["sealed_key"],
        row["public_pem"],
        _aware(row["created_at"]),
        _aware(row["activate_at"]),
        _aware(row["retired_at"]),
    )


async def retire(kid: str, at: datetime, *, root_record: str) -> None:
    """Set the retired_at of `kid` to `at` in place. Only the root's kid can have no row;
    the row a retire writes for it then holds `root_record`."""
    await pg.execute(
        "INSERT INTO loom.signing_keys (kid, algorithm, sealed_key, activate_at, retired_at) "
        "VALUES ($1, 'HS256', $2, 'epoch', $3) "
        "ON CONFLICT (kid) DO UPDATE SET retired_at = EXCLUDED.retired_at",
        kid,
        root_record,
        _aware(at),
    )


async def root_record(kid: str) -> str:
    """The record the row of `kid` holds ('' for none)."""
    recorded = await pg.fetchval("SELECT sealed_key FROM loom.signing_keys WHERE kid = $1", kid)
    return str(recorded or "")


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


async def copy_rows(conn: Any, page: Sequence[dict[str, Any]]) -> int:
    """Insert a page of ClickHouse's rows; a kid Postgres holds already was written by the
    new build, so it is newer. A row holding text Postgres cannot store is left out and
    logged: a missing key refuses its tokens, and no such row is a retirement. The rows
    inserted."""
    kept = []
    for r in page:
        if pg.unstorable([r["kid"], r["algorithm"], r["sealed_key"], r["public_pem"]]):
            log.warning("signing key %r holds text Postgres cannot store; not copied", r["kid"])
            continue
        kept.append(r)
    if not kept:
        return 0
    status = await conn.execute(
        f"INSERT INTO loom.signing_keys ({_COLUMNS}) "
        "SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], "
        "$5::timestamptz[], $6::timestamptz[], $7::timestamptz[]) ON CONFLICT DO NOTHING",
        [r["kid"] for r in kept],
        [r["algorithm"] for r in kept],
        [r["sealed_key"] for r in kept],
        [r["public_pem"] for r in kept],
        [_aware(r["created_at"]) for r in kept],
        [_aware(r["activate_at"]) for r in kept],
        [_aware(r["retired_at"]) for r in kept],
    )
    return int(status.split()[-1])


async def kids() -> list[str]:
    """Every kid Postgres holds."""
    return [str(r["kid"]) for r in await pg.fetch("SELECT kid FROM loom.signing_keys")]
