"""Token revocations' statements under the Postgres authority (`server.auth.revocation`).

`loom.revoked_tokens` holds a row per (kind, key), written in place. A revocation key's
NUL prefix (`CUTOFF_PREFIX`, `SCIM_PREFIX`, an org admin removal's cutoff) is its `kind`
here and the rest its `key`, stored escaped (`pg.escape_text`) with the reason and who
revoked: every key, reason and name comes back as the revocation module wrote it, so its
snapshot and readers are the same in both modes. Owed session revocations are rows of
`loom.oauth_state` (`record_type = 'revocation_owed'`, org ''), read beside them. Every
time is the Postgres clock."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from server.auth.revocation import CUTOFF_PREFIX, ORG_ADMIN_PREFIX, SCIM_PREFIX
from server.core import pg

# Each prefix and its kind, the longest first: an org admin removal is a cutoff on a key of
# its own.
_KINDS = (
    (CUTOFF_PREFIX + ORG_ADMIN_PREFIX, "org_admin"),
    (CUTOFF_PREFIX, "cutoff"),
    (SCIM_PREFIX, "scim"),
)
_PREFIX = {kind: prefix for prefix, kind in _KINDS}
BARE = "subject_or_jti"
# Now on the Postgres clock as epoch seconds, which oauth_state's expiries are.
NOW_S = "extract(epoch FROM clock_timestamp())"
_UNEXPIRED = "expires_at > clock_timestamp()"
_OWED = f"org = '' AND record_type = 'revocation_owed' AND expires_at > {NOW_S}"
_COLUMNS = "kind, key, revoked_at, expires_at, reason, revoked_by, issued_before, version"


def split(key: str) -> tuple[str, str]:
    """A revocation key as stored: its kind, and the rest escaped."""
    for prefix, kind in _KINDS:
        if key.startswith(prefix):
            return kind, pg.escape_text(key.removeprefix(prefix))
    return BARE, pg.escape_text(key)


def joined(kind: str, key: str) -> str:
    """The revocation key a stored (kind, key) holds."""
    return _PREFIX.get(kind, "") + pg.unescape_text(key)


def _aware(at: datetime | None) -> datetime | None:
    """A naive UTC time (the revocation module's) as Postgres stores it."""
    return at.replace(tzinfo=UTC) if at is not None and at.tzinfo is None else at


def _row(r: Any) -> dict[str, Any]:
    """A stored row as the revocation module reads ClickHouse's: `jti` the revocation key,
    each time naive UTC."""
    out = {k: v for k, v in dict(r).items() if k not in ("kind", "key")}
    for name, value in out.items():
        if name in ("reason", "revoked_by"):
            out[name] = pg.unescape_text(value)
        elif isinstance(value, datetime):
            out[name] = value.astimezone(UTC).replace(tzinfo=None)
    return {"jti": joined(r["kind"], r["key"]), **out}


def _pairs(keys: Sequence[str]) -> tuple[list[str], list[str]]:
    stored = [split(k) for k in keys]
    return [k for k, _ in stored], [s for _, s in stored]


_IN_KEYS = "(kind, key) IN (SELECT * FROM unnest($1::text[], $2::text[]))"


async def snapshot() -> list[dict[str, Any]]:
    """Every unexpired revocation and owed revocation, as the refresh reads them: each
    key, its cutoff (None: outright) and version (0 for an owed one)."""
    rows = await pg.fetch(
        f"SELECT kind, key, issued_before, version FROM loom.revoked_tokens WHERE {_UNEXPIRED} "
        f"UNION ALL SELECT '', id, NULL, 0 FROM loom.oauth_state WHERE {_OWED}"
    )
    return [
        {
            "jti": joined(r["kind"], r["key"]) if r["kind"] else r["key"],
            "issued_before": r["issued_before"],
            "version": int(r["version"]),
        }
        for r in rows
    ]


async def revoked_outright(keys: Sequence[str], owed: str) -> bool:
    """Whether one of `keys` is revoked outright, or a revocation is owed to the session
    `owed`. An owed revocation's id is stored as written, and one Postgres cannot store
    was never written."""
    kinds, stored = _pairs(keys)
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.revoked_tokens WHERE "
            f"{_IN_KEYS} AND issued_before IS NULL AND {_UNEXPIRED}) "
            f"OR EXISTS (SELECT 1 FROM loom.oauth_state WHERE {_OWED} AND id = $3)",
            kinds,
            stored,
            None if pg.unstorable(owed) else owed,
        )
    )


async def write(
    key: str,
    *,
    expires_at: datetime,
    reason: str,
    revoked_by: str,
    issued_before: datetime | None,
) -> dict[str, Any]:
    """Write the revocation of `key` in place, its version past the stored one on the
    Postgres clock: the row as stored."""
    kind, stored = split(key)
    row = await pg.fetchrow(
        f"INSERT INTO loom.revoked_tokens AS r ({_COLUMNS}) "
        "VALUES ($1, $2, clock_timestamp(), $3, $4, $5, $6, "
        "(extract(epoch FROM clock_timestamp()) * 1000000000)::bigint) "
        "ON CONFLICT (kind, key) DO UPDATE SET revoked_at = EXCLUDED.revoked_at, "
        "expires_at = EXCLUDED.expires_at, reason = EXCLUDED.reason, "
        "revoked_by = EXCLUDED.revoked_by, issued_before = EXCLUDED.issued_before, "
        "version = GREATEST(EXCLUDED.version, r.version + 1) "
        f"RETURNING {_COLUMNS}",
        kind,
        stored,
        _aware(expires_at),
        pg.escape_text(reason),
        pg.escape_text(revoked_by),
        _aware(issued_before),
    )
    return _row(row)


async def stored(key: str) -> dict[str, Any] | None:
    """The unexpired row of `key`."""
    kind, key_ = split(key)
    row = await pg.fetchrow(
        f"SELECT {_COLUMNS} FROM loom.revoked_tokens WHERE kind = $1 AND key = $2 AND {_UNEXPIRED}",
        kind,
        key_,
    )
    return None if row is None else _row(row)


async def rows_of(keys: Sequence[str]) -> list[dict[str, Any]]:
    """The unexpired rows of `keys`."""
    kinds, stored_keys = _pairs(keys)
    rows = await pg.fetch(
        "SELECT kind, key, issued_before, revoked_by, revoked_at, expires_at "
        f"FROM loom.revoked_tokens WHERE {_IN_KEYS} AND {_UNEXPIRED}",
        kinds,
        stored_keys,
    )
    return [_row(r) for r in rows]


async def active(
    keys: Sequence[str] | None,
    subject: str | None,
    since: datetime | None,
    limit: int | None,
) -> list[dict[str, Any]]:
    """The unexpired rows, newest first: with `keys`, theirs and the org admin removals of
    `subject` in every org; with `since`, those written since; at most `limit`."""
    where = [_UNEXPIRED]
    args: list[Any] = []
    if keys is not None:
        kinds, stored_keys = _pairs(keys)
        args += [kinds, stored_keys, pg.escape_text(subject or "")]
        # An org admin key is the org, a `/` and the subject, and an org name holds no `/`.
        where.append(
            f"({_IN_KEYS} OR (kind = 'org_admin' AND substr(key, strpos(key, '/') + 1) = $3))"
        )
    if since is not None:
        args.append(_aware(since))
        where.append(f"revoked_at >= ${len(args)}")
    bound = ""
    if limit is not None:
        args.append(int(limit))
        bound = f" LIMIT ${len(args)}"
    rows = await pg.fetch(
        "SELECT kind, key, revoked_at, expires_at, reason, revoked_by, issued_before "
        f"FROM loom.revoked_tokens WHERE {' AND '.join(where)} ORDER BY revoked_at DESC{bound}",
        *args,
    )
    return [_row(r) for r in rows]


async def outright_among(lowered: Sequence[str]) -> list[dict[str, Any]]:
    """The subjects among `lowered` revoked outright, on their own key or SCIM's and under
    any case, each with its reason (`loom instance export`'s `REVOKED`)."""
    rows = await pg.fetch(
        "SELECT lower(key) AS subject, reason FROM loom.revoked_tokens "
        "WHERE lower(key) = ANY($1::text[]) AND issued_before IS NULL "
        f"AND kind IN ('{BARE}', 'scim') AND {_UNEXPIRED}",
        [pg.escape_text(k) for k in lowered],
    )
    return [
        {"subject": pg.unescape_text(r["subject"]), "reason": pg.unescape_text(r["reason"])}
        for r in rows
    ]


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


async def copy_rows(conn: Any, page: Sequence[dict[str, Any]]) -> None:
    """Insert a page of ClickHouse's unexpired revocations, every text escaped, so none is
    left out; a key Postgres holds already was written by the new build, so it is newer.
    Then check that every key of the page is stored: a revocation the copy lost would let
    its tokens back in, so the boot stops instead."""
    keys = [split(str(r["jti"])) for r in page]
    kinds = [k for k, _ in keys]
    stored = [s for _, s in keys]
    await conn.execute(
        f"INSERT INTO loom.revoked_tokens ({_COLUMNS}) SELECT * FROM unnest("
        "$1::text[], $2::text[], $3::timestamptz[], $4::timestamptz[], $5::text[], "
        "$6::text[], $7::timestamptz[], $8::bigint[]) ON CONFLICT DO NOTHING",
        kinds,
        stored,
        [_aware(r["revoked_at"]) for r in page],
        [_aware(r["expires_at"]) for r in page],
        [pg.escape_text(str(r["reason"])) for r in page],
        [pg.escape_text(str(r["revoked_by"])) for r in page],
        [_aware(r["issued_before"]) for r in page],
        [int(r["version"]) for r in page],
    )
    held = await conn.fetchval(
        f"SELECT count(*) FROM loom.revoked_tokens WHERE {_IN_KEYS}", kinds, stored
    )
    if held != len(set(keys)):
        raise RuntimeError(
            f"the copy of loom.revoked_tokens stored {held} of a page's {len(set(keys))} "
            "revocations; the boot stops so that none is lost"
        )


# -- the retention sweep (`server.auth.pg_retention_sweep`) --------------------------------

# Kept 10 days past its expiry, as ClickHouse's TTL keeps the row; one that never lapses
# holds the latest expiry and is never due.
_DUE = (
    "expires_at < now() - interval '10 days' "
    "AND expires_at >= coalesce($1::timestamptz, '-infinity')"
)


async def expire(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
    """Delete up to `limit` revocations 10 days past their expiry, the earliest first from
    `after`: how many, and the latest expiry deleted."""
    row = await pg.fetchrow(
        "WITH gone AS (DELETE FROM loom.revoked_tokens WHERE (kind, key) IN ("
        "SELECT kind, key FROM loom.revoked_tokens WHERE "
        + _DUE.replace("$1", "$2")
        + " ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING expires_at)"
        " SELECT count(*), max(expires_at) FROM gone",
        int(limit),
        after,
    )
    return int(row[0]), row[1]


async def expired_age(after: datetime | None) -> float:
    """Seconds since the first revocation `expire` would delete from `after` became due;
    0 for none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - interval '10 days' - expires_at) "
        f"FROM loom.revoked_tokens WHERE {_DUE} ORDER BY expires_at LIMIT 1",
        after,
    )
    return float(age or 0)
