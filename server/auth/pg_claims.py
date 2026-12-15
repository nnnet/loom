"""Sign-in state's statements under the Postgres authority (`server.auth.claims`): each key
a row of `loom.oauth_signin_state`, changed by one autocommit statement that answers
whether it landed, the keys of a kind read by their prefix's range of the primary key,
the copy of the KeeperMap's keys at the upgrade's boot, and the retention sweep. Every
time is the Postgres clock; claims passes expiries as epoch seconds."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.core import pg

_COLUMNS = "(claim_key, value, expires_at)"


async def get(key: str) -> str | None:
    value: str | None = await pg.fetchval(
        "SELECT value FROM loom.oauth_signin_state WHERE claim_key = $1", key
    )
    return value


async def get_many(keys: Sequence[str]) -> dict[str, str]:
    rows = await pg.fetch(
        "SELECT claim_key, value FROM loom.oauth_signin_state WHERE claim_key = ANY($1::text[])",
        list(keys),
    )
    return {r["claim_key"]: r["value"] for r in rows}


async def create(key: str, value: str, expires_at: int) -> bool:
    """Write a new key; False, writing nothing, when the key is there."""
    landed = await pg.fetchval(
        f"INSERT INTO loom.oauth_signin_state {_COLUMNS} VALUES ($1, $2, to_timestamp($3)) "
        "ON CONFLICT DO NOTHING RETURNING true",
        key,
        value,
        float(expires_at),
    )
    return bool(landed)


async def replace(key: str, old: str, new: str, expires_at: int) -> bool:
    """Set the key to `new` if it holds `old`; False, writing nothing, otherwise."""
    landed = await pg.fetchval(
        "UPDATE loom.oauth_signin_state SET value = $3, expires_at = to_timestamp($4) "
        "WHERE claim_key = $1 AND value = $2 RETURNING true",
        key,
        old,
        new,
        float(expires_at),
    )
    return bool(landed)


async def drop(key: str, value: str) -> None:
    """Delete the key if it holds `value`."""
    await pg.execute(
        "DELETE FROM loom.oauth_signin_state WHERE claim_key = $1 AND value = $2", key, value
    )


async def live_under(prefix: str, after: str, limit: int) -> list[Any]:
    """Up to `limit` unexpired keys that start with `prefix`, past the key `after`, in key
    order, each with its value and its expiry in epoch seconds: a range of the primary
    key, since keys compare byte for byte."""
    end = prefix[:-1] + chr(ord(prefix[-1]) + 1)
    return await pg.fetch(
        "SELECT claim_key, value, extract(epoch FROM expires_at)::bigint AS expires_at "
        "FROM loom.oauth_signin_state WHERE claim_key > $1 AND claim_key < $2 "
        "AND expires_at > clock_timestamp() ORDER BY claim_key LIMIT $3",
        max(after, prefix),
        end,
        int(limit),
    )


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


async def copy_rows(conn: Any, rows: Sequence[dict[str, Any]]) -> int:
    """Insert the unexpired keys of a page the KeeperMap streamed; a key Postgres holds
    already was written by the new build, so it is newer. The keys inserted."""
    status = await conn.execute(
        f"INSERT INTO loom.oauth_signin_state {_COLUMNS} "
        "SELECT k, v, to_timestamp(e) FROM unnest($1::text[], $2::text[], $3::bigint[]) "
        "AS u(k, v, e) WHERE to_timestamp(e) > clock_timestamp() ON CONFLICT DO NOTHING",
        [r["claim_key"] for r in rows],
        [r["value"] for r in rows],
        [int(r["expires_at"]) for r in rows],
    )
    return int(status.split()[-1])


# -- the retention sweep (`server.auth.pg_retention_sweep`) --------------------------------

EXPIRE_SQL = (
    "WITH gone AS (DELETE FROM loom.oauth_signin_state WHERE ctid IN ("
    "SELECT ctid FROM loom.oauth_signin_state "
    "WHERE expires_at < now() AND expires_at >= coalesce($2::timestamptz, '-infinity') "
    "ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING expires_at)"
    " SELECT count(*), max(expires_at) FROM gone"
)


async def expire(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
    """Delete up to `limit` keys past their expiry, the earliest first from `after`: how
    many, and the latest expiry deleted."""
    row = await pg.fetchrow(EXPIRE_SQL, int(limit), after)
    return int(row[0]), row[1]


async def expired_age(after: datetime | None) -> float:
    """Seconds since the first key `expire` would delete from `after` expired; 0 for none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - expires_at) FROM loom.oauth_signin_state "
        "WHERE expires_at < now() AND expires_at >= coalesce($1::timestamptz, '-infinity') "
        "ORDER BY expires_at LIMIT 1",
        after,
    )
    return float(age or 0)
