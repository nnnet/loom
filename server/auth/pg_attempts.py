"""The attempt limits' statements under the Postgres authority (`server.auth.attempts`):
counts per kind and hashed key in 10-second buckets, the new-key slots of each kind, the
copy of ClickHouse's rows at the upgrade's boot, and the retention sweeps. Every time is
the Postgres clock."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.core import pg

# Seconds an attempt's bucket spans. A count reads the buckets that end inside the window,
# so it counts up to one bucket more than the window holds: stricter, never looser.
BUCKET_S = 10  # not a setting: the stored rows are buckets of this span
# The longest window any kind counts over, and that of the kinds `attempts.DAY_KINDS`
# lists: the sweeps keep each row as long as its kind's window may still count it.
HOUR_S = 3600  # not a setting: the kinds' windows are in the code
DAY_S = 86400  # not a setting: the kinds' windows are in the code

_BUCKET = f"date_bin('{BUCKET_S} seconds', t.at, TIMESTAMPTZ 'epoch')"
_IN_WINDOW = f"bucket > {{now}} - make_interval(secs => {{window}} + {BUCKET_S})"

# statement_timestamp(), not clock_timestamp(): stable within the statement, so the bucket
# bound is part of the index condition and a check reads only the window's buckets.
_COUNTS = (
    "SELECT a.kind, a.key_sha256, sum(a.n)::bigint AS n "
    "FROM unnest($1::text[], $2::text[]) AS p(kind, key_sha256) "
    "JOIN loom.auth_attempts a ON a.kind = p.kind AND a.key_sha256 = p.key_sha256 "
    "WHERE a." + _IN_WINDOW.format(now="statement_timestamp()", window="$3") + " "
    "GROUP BY a.kind, a.key_sha256"
)
# One attempt under each (kind, key) at `at`, or now when $3 is null; answers the time.
_INSERT = (
    "WITH t AS (SELECT coalesce($3::timestamptz, clock_timestamp()) AS at), "
    "ins AS (INSERT INTO loom.auth_attempts AS a (kind, key_sha256, bucket, n) "
    f"SELECT p.kind, p.key_sha256, {_BUCKET}, count(*) "
    "FROM unnest($1::text[], $2::text[]) AS p(kind, key_sha256), t "
    "GROUP BY p.kind, p.key_sha256, t.at "
    "ON CONFLICT (kind, key_sha256, bucket) DO UPDATE SET n = a.n + EXCLUDED.n) "
    "SELECT at FROM t"
)
# One attempt of a key that already holds a row of its kind in the window; none for a new
# key, which spends an admission first.
_RECORD_HELD = (
    "WITH t AS (SELECT clock_timestamp() AS at), "
    "ins AS (INSERT INTO loom.auth_attempts AS a (kind, key_sha256, bucket, n) "
    f"SELECT $1, $2, {_BUCKET}, 1 FROM t WHERE EXISTS (SELECT 1 FROM loom.auth_attempts "
    "WHERE kind = $1 AND key_sha256 = $2 AND "
    + _IN_WINDOW.format(now="t.at", window="$3")
    + ") ON CONFLICT (kind, key_sha256, bucket) DO UPDATE SET n = a.n + 1 RETURNING 1) "
    "SELECT count(*) FROM ins"
)

# A take of new-key admissions on a kind's row: the 16 counters shifted by the slots
# elapsed since `slot_start` (those past the window dropped), then up to $2 added to the
# current slot, as far as the kind's limit $3 leaves room. $4 is a slot's seconds. The
# sub-select reads the row as it was, so a take that waited on another's row lock counts
# what that one granted.
_TAKE = """
INSERT INTO loom.auth_attempt_slots AS s (kind, slot_start, admitted, granted)
VALUES ($1, statement_timestamp(),
        array_fill(0::bigint, ARRAY[15]) || least($2::bigint, $3::bigint),
        least($2::bigint, $3::bigint))
ON CONFLICT (kind) DO UPDATE SET (slot_start, admitted, granted) = (
    SELECT s.slot_start + e.slots * make_interval(secs => $4),
           k.kept[1:15] || (k.kept[16] + g.n),
           g.n
    FROM (SELECT greatest(0, floor(
              extract(epoch FROM statement_timestamp() - s.slot_start) / $4))::int AS slots) e,
    LATERAL (SELECT s.admitted[least(16, e.slots) + 1:16]
                    || array_fill(0::bigint, ARRAY[least(16, e.slots)]) AS kept) k,
    LATERAL (SELECT least($2::bigint,
                    greatest(0, $3::bigint - (SELECT sum(x) FROM unnest(k.kept) x))) AS n) g
)
RETURNING granted,
    extract(epoch FROM slot_start + make_interval(secs => $4) - statement_timestamp()) AS left_s
"""


async def counts(pairs: Sequence[tuple[str, str]], window_s: int) -> dict[tuple[str, str], int]:
    """Each (kind, key digest)'s attempts in the last `window_s` seconds."""
    rows = await pg.fetch(_COUNTS, [k for k, _ in pairs], [d for _, d in pairs], float(window_s))
    return {(r["kind"], r["key_sha256"]): int(r["n"]) for r in rows}


async def insert(pairs: Sequence[tuple[str, str]], at: datetime | None = None) -> datetime:
    """One attempt under each (kind, key digest), at `at` (a release repeats its admission's
    time) or now; the time stored."""
    stamped: datetime = await pg.fetchval(_INSERT, [k for k, _ in pairs], [d for _, d in pairs], at)
    return stamped


async def record_held(kind: str, digest: str, window_s: int) -> bool:
    """Count one attempt of a key that holds a row of `kind` in the window; False, writing
    nothing, for a key that holds none."""
    return bool(await pg.fetchval(_RECORD_HELD, kind, digest, float(window_s)))


async def take(kind: str, want: int, limit: int, slot_s: float) -> tuple[int, float]:
    """Up to `want` new-key admissions of `kind`, as far as `limit` over its last 16 slots
    leaves room: how many, and the seconds left in the current slot."""
    row = await pg.fetchrow(_TAKE, kind, int(want), int(limit), float(slot_s))
    return int(row["granted"]), max(0.0, float(row["left_s"]))


# -- the copy at the upgrade's boot --------------------------------------------------------


async def copy_rows(conn: Any, rows: Sequence[dict[str, Any]]) -> int:
    """Insert a page of ClickHouse's buckets; one Postgres holds already is newer. The
    buckets inserted."""
    status = await conn.execute(
        "INSERT INTO loom.auth_attempts (kind, key_sha256, bucket, n) "
        "SELECT * FROM unnest($1::text[], $2::text[], $3::timestamptz[], $4::bigint[]) "
        "ON CONFLICT DO NOTHING",
        [r["kind"] for r in rows],
        [r["key_sha256"] for r in rows],
        [r["bucket"] for r in rows],
        [int(r["n"]) for r in rows],
    )
    return int(status.split()[-1])


# -- the retention sweeps (`server.auth.pg_retention_sweep`) -------------------------------


def _kept_s(day: bool) -> int:
    """Seconds a bucket is kept: its kind's longest window and one bucket more."""
    return (DAY_S if day else HOUR_S) + BUCKET_S


def _expired(day: bool) -> str:
    """A row past its retention, from the cursor $2: a kind of the day kinds $1 is kept a
    day, every other an hour."""
    match = "= ANY" if day else "<> ALL"
    return (
        f"kind {match}($1::text[]) AND bucket < now() - make_interval(secs => {_kept_s(day)}) "
        "AND bucket >= coalesce($2::timestamptz, '-infinity')"
    )


def _expire_sql(day: bool) -> str:
    return (
        "WITH gone AS (DELETE FROM loom.auth_attempts WHERE ctid IN ("
        f"SELECT ctid FROM loom.auth_attempts WHERE {_expired(day)}"
        " ORDER BY bucket LIMIT $3 FOR UPDATE SKIP LOCKED) RETURNING bucket)"
        " SELECT count(*), max(bucket) FROM gone"
    )


def _age_sql(day: bool) -> str:
    return (
        f"SELECT extract(epoch FROM now() - bucket - make_interval(secs => {_kept_s(day)})) "
        f"FROM loom.auth_attempts WHERE {_expired(day)} ORDER BY bucket LIMIT 1"
    )


async def expire(
    limit: int, after: datetime | None, *, day: bool, day_kinds: Sequence[str]
) -> tuple[int, datetime | None]:
    """Delete up to `limit` rows past their kind's retention, oldest bucket first from
    `after`: how many, and the latest bucket deleted."""
    row = await pg.fetchrow(_expire_sql(day), list(day_kinds), after, int(limit))
    return int(row[0]), row[1]


async def expired_age(after: datetime | None, *, day: bool, day_kinds: Sequence[str]) -> float:
    """Seconds since the first row `expire` would delete from `after` passed its
    retention; 0 for none."""
    age = await pg.fetchval(_age_sql(day), list(day_kinds), after)
    return float(age or 0)


# -- `loom doctor`'s trusted_proxies line --------------------------------------------------


async def address_spread(conn: Any, kinds: Sequence[str], cap: int) -> tuple[int, str, bool]:
    """The last hour's attempts of the address-keyed `kinds`, read by bounded probes: how
    many (at most what `cap` rows hold), one key that made some, and whether another key
    made any."""
    recent = f"kind = ANY($1::text[]) AND bucket > now() - make_interval(secs => {HOUR_S})"
    top = await conn.fetchval(
        f"SELECT key_sha256 FROM loom.auth_attempts WHERE {recent} LIMIT 1", list(kinds)
    )
    if top is None:
        return 0, "", False
    other = await conn.fetchval(
        f"SELECT true FROM loom.auth_attempts WHERE {recent} AND key_sha256 <> $2 LIMIT 1",
        list(kinds),
        top,
    )
    n = await conn.fetchval(
        f"SELECT coalesce(sum(n), 0) FROM (SELECT n FROM loom.auth_attempts WHERE {recent} "
        "LIMIT $2) s",
        list(kinds),
        int(cap),
    )
    return int(n), str(top), bool(other)
