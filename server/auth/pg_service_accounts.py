"""Service-account tokens under the Postgres authority (`server.auth.service_accounts`):
`loom.service_accounts` holds a row per (org, name), updated in place under the name's
claim, read by subject on the gate's creator read, by creator on a person's lists and
cascades, and by creator or lineage with no org on a revocation's passes; copied from
ClickHouse at the upgrade's boot. Times are handed out as naive UTC, as ClickHouse hands
out its DateTime, and expiry is compared on the Postgres clock. Every function but the
copy's refuses while the copy is pending (`pg_copy.ready`)."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from typing import Any

from server.core import pg, pg_copy
from server.core.errors import ValidationError

log = logging.getLogger(__name__)

# The copy that fills the table at the upgrade's boot (`service_accounts.COPY`).
COPY_NAME = "service_accounts"
COLUMNS = (
    "org",
    "name",
    "sa_subject",
    "namespaces",
    "roles",
    "ttl_days",
    "created_by",
    "created_at",
    "expires_at",
    "revoked_at",
    "revoked_by",
    "kind",
    "client",
    "inherit_creator_grants",
    "ns_roles",
    "lineage",
    "saves_to",
)
_TIMES = ("created_at", "expires_at", "revoked_at")
_UNEXPIRED = "(expires_at IS NULL OR expires_at > clock_timestamp())"
_SELECT = f"SELECT {', '.join(COLUMNS)} FROM loom.service_accounts"


def _naive(row: Any) -> dict[str, Any]:
    out = dict(row)
    for name in _TIMES:
        if isinstance(out.get(name), datetime):
            out[name] = out[name].astimezone(UTC).replace(tzinfo=None)
    return out


def _aware(at: datetime | None) -> datetime | None:
    """A naive UTC time (the callers', as ClickHouse's) as Postgres stores it."""
    return at.replace(tzinfo=UTC) if at is not None and at.tzinfo is None else at


async def get(org: str, name: str) -> dict[str, Any] | None:
    """The row of `name` in `org`, revoked or expired too."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable([org, name]):
        return None
    row = await pg.fetchrow(f"{_SELECT} WHERE org = $1 AND name = $2", org, name)
    return None if row is None else _naive(row)


async def upsert(row: dict[str, Any]) -> None:
    """Write `row` under its (org, name), every column, in place of the row the name held.
    Called under the name's claim."""
    await pg_copy.ready(COPY_NAME)
    values = [
        row["org"],
        row["name"],
        row["sa_subject"],
        list(row.get("namespaces") or []),
        list(row.get("roles") or []),
        int(row.get("ttl_days") or 0),
        row["created_by"],
        _aware(row["created_at"]),
        _aware(row.get("expires_at")),
        _aware(row.get("revoked_at")),
        row.get("revoked_by") or "",
        row.get("kind") or "service_account",
        row.get("client") or "",
        bool(row.get("inherit_creator_grants", True)),
        row.get("ns_roles") or "{}",
        list(row.get("lineage") or []),
        row.get("saves_to") or "",
    ]
    if pg.unstorable(values):
        raise ValidationError("the token holds a NUL character or a lone surrogate")
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS[2:])
    await pg.execute(
        f"INSERT INTO loom.service_accounts ({', '.join(COLUMNS)}) "
        f"VALUES ({', '.join(f'${i}' for i in range(1, len(COLUMNS) + 1))}) "
        f"ON CONFLICT (org, name) DO UPDATE SET {updates}",
        *values,
    )


async def revoke(org: str, name: str, *, revoked_at: datetime, revoked_by: str) -> None:
    """Mark the row of `name` revoked, in place; one revoked already keeps its revocation."""
    await pg_copy.ready(COPY_NAME)
    await pg.execute(
        "UPDATE loom.service_accounts SET revoked_at = $3, revoked_by = $4 "
        "WHERE org = $1 AND name = $2 AND revoked_at IS NULL",
        org,
        name,
        _aware(revoked_at),
        revoked_by,
    )


async def set_lineage(org: str, name: str, lineage: list[str]) -> None:
    await pg_copy.ready(COPY_NAME)
    await pg.execute(
        "UPDATE loom.service_accounts SET lineage = $3 WHERE org = $1 AND name = $2",
        org,
        name,
        lineage,
    )


async def creator_row(
    org: str, sa_subject: str, *, max_items: int, max_bytes: int
) -> dict[str, Any] | None:
    """The creator read of `service_accounts._creator_row`: the row of `sa_subject`, its
    creator and lineage handed back only within the caller's budget."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable([org, sa_subject]):
        return None
    row = await pg.fetchrow(
        "SELECT a.inherit_creator_grants, a.kind, a.revoked_at, a.expires_at, "
        "cardinality(a.lineage) AS lineage_count, b.subject_bytes, "
        "CASE WHEN octet_length(a.created_by) <= $4 THEN a.created_by ELSE '' END "
        "AS created_by, "
        "CASE WHEN cardinality(a.lineage) <= $3 AND b.subject_bytes <= $4 THEN a.lineage "
        "ELSE '{}'::text[] END AS lineage "
        "FROM loom.service_accounts a, LATERAL (SELECT octet_length(a.created_by) "
        "+ coalesce((SELECT sum(octet_length(s)) FROM unnest(a.lineage) s), 0) "
        "AS subject_bytes) b "
        "WHERE a.org = $1 AND a.sa_subject = $2 LIMIT 1",
        org,
        sa_subject,
        max_items,
        max_bytes,
    )
    return None if row is None else _naive(row)


async def inheriting_tokens(org: str, person: str, limit: int) -> list[str]:
    """The subjects of the unrevoked tokens `person` made in `org`, in any case, that read
    through the person's grants, newest first."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable([org, person]):
        return []
    rows = await pg.fetch(
        "SELECT sa_subject FROM loom.service_accounts "
        "WHERE org = $1 AND lower(created_by) = lower($2) "
        "AND inherit_creator_grants AND revoked_at IS NULL "
        "ORDER BY created_at DESC LIMIT $3",
        org,
        person,
        limit,
    )
    return [str(r["sa_subject"]) for r in rows]


async def agent_signup_tokens(org: str, namespace: str, client: str, prefix: str) -> set[str]:
    """The subjects of the tokens agent sign-up made for `namespace`."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable([org, namespace]):
        return set()
    rows = await pg.fetch(
        "SELECT sa_subject FROM loom.service_accounts WHERE org = $1 AND created_by = $2 "
        "AND client = $3 AND starts_with(name, $4)",
        org,
        namespace,
        client,
        prefix,
    )
    return {str(r["sa_subject"]) for r in rows}


# Made by one of the subjects, or below one: a token whose parent's name was reused is
# found by its lineage. The two legs read the (created_by) and GIN (lineage) indexes.
_MADE_BY = "(created_by = ANY($1::text[]) OR lineage && $1::text[])"


async def made_by(subjects: list[str]) -> list[dict[str, Any]]:
    """A revocation pass with no org: the unexpired tokens any of `subjects` made, directly
    or below a token of theirs, revoked ones too."""
    await pg_copy.ready(COPY_NAME)
    held = pg.storable(subjects)
    if not held:
        return []
    rows = await pg.fetch(
        "SELECT org, name, sa_subject, created_by, created_at, lineage, "
        f"revoked_at IS NULL AS live FROM loom.service_accounts WHERE {_MADE_BY} "
        f"AND {_UNEXPIRED}",
        held,
    )
    return [_naive(r) for r in rows]


async def live_made_by(org: str, name: str, subjects: list[str]) -> dict[str, Any] | None:
    """The row of `name`, read again under its claim, while it is still one the pass
    revokes: made by `subjects`, unrevoked and unexpired."""
    await pg_copy.ready(COPY_NAME)
    held = pg.storable(subjects)
    if not held or pg.unstorable([org, name]):
        return None
    row = await pg.fetchrow(
        f"{_SELECT} WHERE org = $2 AND name = $3 AND {_MADE_BY} "
        f"AND revoked_at IS NULL AND {_UNEXPIRED}",
        held,
        org,
        name,
    )
    return None if row is None else _naive(row)


# Made by `by` (directly or below it) and not yet listing every subject above it.
_BELOW = (
    "org = $1 AND (created_by = $2 OR lineage @> ARRAY[$2]) AND NOT lineage @> $3::text[] "
    f"AND {_UNEXPIRED}"
)


async def made_below(org: str, by: str, above: list[str]) -> list[str]:
    """`hand_down_lineage`'s read: the names of the unexpired tokens of `org` made by `by`,
    directly or below it, whose lineage lacks a subject of `above`."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable([org, by]):
        return []
    rows = await pg.fetch(f"SELECT name FROM loom.service_accounts WHERE {_BELOW}", org, by, above)
    return [str(r["name"]) for r in rows]


async def made_below_row(org: str, name: str, by: str, above: list[str]) -> dict[str, Any] | None:
    """The row of `name`, read again under its claim, while `made_below` still lists it."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable([org, by, name]):
        return None
    row = await pg.fetchrow(f"{_SELECT} WHERE {_BELOW} AND name = $4", org, by, above, name)
    return None if row is None else _naive(row)


async def name_holder(org: str, name: str) -> str | None:
    """Who made the unrevoked, unexpired token holding `name` in `org`."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable([org, name]):
        return None
    holder = await pg.fetchval(
        "SELECT created_by FROM loom.service_accounts WHERE org = $1 AND name = $2 "
        f"AND revoked_at IS NULL AND {_UNEXPIRED}",
        org,
        name,
    )
    return None if holder is None else str(holder)


async def made_by_person(org: str, person: str) -> bool:
    """Whether `person` (lower-cased) made an unrevoked token in `org`."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable([org, person]):
        return False
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.service_accounts WHERE org = $1 "
            "AND lower(created_by) = $2 AND revoked_at IS NULL)",
            org,
            person,
        )
    )


async def unrevoked_of(org: str, subjects: list[str]) -> list[str]:
    """The subjects of the unrevoked tokens of `org` that any of `subjects` (lower-cased)
    made."""
    await pg_copy.ready(COPY_NAME)
    held = pg.storable(subjects)
    if not held or pg.unstorable(org):
        return []
    rows = await pg.fetch(
        "SELECT DISTINCT sa_subject FROM loom.service_accounts WHERE org = $1 "
        "AND lower(created_by) = ANY($2::text[]) AND revoked_at IS NULL",
        org,
        held,
    )
    return [str(r["sa_subject"]) for r in rows]


async def listed_for(
    org: str, subs: list[str], admin: list[str], limit: int
) -> list[dict[str, Any]]:
    """The newest `limit` tokens of `org` made by any of `subs` (lower-cased) or naming a
    namespace of `admin`."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable(org):
        return []
    rows = await pg.fetch(
        "SELECT name, sa_subject, namespaces, roles, ttl_days, created_by, created_at, "
        "expires_at, revoked_at, revoked_by, kind, client, ns_roles, saves_to "
        "FROM loom.service_accounts WHERE org = $1 "
        "AND (lower(created_by) = ANY($2::text[]) OR namespaces && $3::text[]) "
        "ORDER BY created_at DESC LIMIT $4",
        org,
        pg.storable(subs),
        pg.storable(admin),
        limit,
    )
    return [_naive(r) for r in rows]


async def live_page(after: tuple[str, str] | None, limit: int) -> list[dict[str, Any]]:
    """`loom cell scim`'s services: the next `limit` unrevoked, unexpired tokens after the
    key `after`, in (org, name) order."""
    await pg_copy.ready(COPY_NAME)
    cursor = "" if after is None else "AND (org, name) > ($2, $3) "
    rows = await pg.fetch(
        "SELECT org, name, sa_subject, created_at FROM loom.service_accounts "
        f"WHERE revoked_at IS NULL AND {_UNEXPIRED} {cursor}ORDER BY org, name LIMIT $1",
        limit,
        *(after or ()),
    )
    return [_naive(r) for r in rows]


async def export_rows(orgs: list[str]) -> AsyncIterator[dict[str, Any]]:
    """The unrevoked, unexpired tokens of `orgs`, as `loom instance export` lists them."""
    await pg_copy.ready(COPY_NAME)
    async with pg.transaction() as conn:
        async for r in conn.cursor(
            "SELECT org, name, sa_subject, kind, created_by, namespaces, roles "
            f"FROM loom.service_accounts WHERE org = ANY($1::text[]) AND revoked_at IS NULL "
            f"AND {_UNEXPIRED} ORDER BY org, name",
            pg.storable(orgs),
        ):
            yield dict(r)


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


def _json_time(at: datetime | None) -> str | None:
    return None if at is None else (at if at.tzinfo else at.replace(tzinfo=UTC)).isoformat()


async def copy_rows(conn: Any, page: Sequence[dict[str, Any]]) -> int:
    """Insert a page of ClickHouse's rows; a name Postgres holds already was written by the
    new build, so it is newer. A row holding text Postgres cannot store is left out and
    logged: a missing token is refused at the gate, and no such row keeps anyone out. The
    rows inserted."""
    kept = []
    for r in page:
        row = {c: r[c] for c in COLUMNS}
        if pg.unstorable(list(row.values())):
            log.warning(
                "service account %r of org %r holds text Postgres cannot store; not copied",
                r["name"],
                r["org"],
            )
            continue
        kept.append({**row, **{t: _json_time(row[t]) for t in _TIMES}})
    if not kept:
        return 0
    status = await conn.execute(
        f"INSERT INTO loom.service_accounts ({', '.join(COLUMNS)}) "
        f"SELECT {', '.join(COLUMNS)} FROM jsonb_populate_recordset("
        "NULL::loom.service_accounts, $1::jsonb) ON CONFLICT DO NOTHING",
        kept,
    )
    return int(status.split()[-1])
