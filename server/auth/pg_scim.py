"""SCIM users under the Postgres authority (`server.auth.scim`): `loom.scim_users` holds a
row per (org, id), updated in place under the user's lease. The cell's SCIM token writes
under org '' with the id `scim.user_id` makes, so its users reach every org as in
ClickHouse. Every text value is stored escaped (`pg.escape_text`) and every lookup escapes
its parameters the same way, so a userName, email or subject holding a NUL or a lone
surrogate is kept and found: a deactivated row is what keeps an email with no account out.
A row comes back as the ClickHouse table's, `active` and `deleted` as 0 or 1. Copied from
ClickHouse at the upgrade's boot."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from server.core import pg

# The cell's SCIM users are under no org.
CELL = ""
_TEXTS = ("user_name", "email", "emails")
_ARRAYS = ("addresses", "work_addresses", "subjects")
_SELECT = (
    "SELECT id, user_name, email, emails, addresses, work_addresses, active::int AS active, "
    "deleted::int AS deleted, subjects, created_at, updated_at FROM loom.scim_users"
)


def _escaped(values: Sequence[str]) -> list[str]:
    return [pg.escape_text(v) for v in values]


def _unescaped(values: Sequence[str]) -> list[str]:
    return [pg.unescape_text(v) for v in values]


def _row(r: Any) -> dict[str, Any]:
    """A stored row with its text as written."""
    row = dict(r)
    for name in _TEXTS:
        row[name] = pg.unescape_text(row[name])
    for name in _ARRAYS:
        row[name] = _unescaped(row[name])
    return row


async def get(uid: str) -> dict[str, Any] | None:
    """The row of `uid`, deleted or not."""
    if pg.unstorable(uid):  # an id from a request path; ours are uuids
        return None
    row = await pg.fetchrow(f"{_SELECT} WHERE org = $1 AND id = $2", CELL, uid)
    return None if row is None else _row(row)


async def find(user_name: str) -> dict[str, Any] | None:
    """The live user whose userName is `user_name` in any case, on its folded index."""
    row = await pg.fetchrow(
        f"{_SELECT} WHERE org = $1 AND NOT deleted AND lower(user_name) = lower($2) LIMIT 1",
        CELL,
        pg.escape_text(user_name),
    )
    return None if row is None else _row(row)


async def page(
    skip: int, count: int, *, address: str | None, work: bool
) -> tuple[int, list[dict[str, Any]]]:
    """The live users with `address` among their entries' addresses (their work entries'
    when `work`) when given, and those past the first `skip` in userName order, at most
    `count`."""
    where = "org = $1 AND NOT deleted"
    args: list[Any] = [CELL]
    if address is not None:
        where += f" AND {'work_addresses' if work else 'addresses'} @> ARRAY[$2]::text[]"
        args.append(pg.escape_text(address))
    total = await pg.fetchval(f"SELECT count(*) FROM loom.scim_users WHERE {where}", *args)
    n = len(args)
    rows = await pg.fetch(
        f"{_SELECT} WHERE {where} ORDER BY user_name, id LIMIT ${n + 1} OFFSET ${n + 2}",
        *args,
        count,
        skip,
    )
    return int(total or 0), [_row(r) for r in rows]


async def any_deactivated(ids: Sequence[str]) -> bool:
    """Whether one of the users `ids` is deactivated, deleted ones included."""
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.scim_users "
            "WHERE org = $1 AND id = ANY($2::text[]) AND NOT active)",
            CELL,
            list(ids),
        )
    )


async def deactivated_among(ids: Sequence[str]) -> list[str]:
    """Those of the users `ids` that are deactivated, deleted ones included."""
    rows = await pg.fetch(
        "SELECT id FROM loom.scim_users WHERE org = $1 AND id = ANY($2::text[]) AND NOT active",
        CELL,
        list(ids),
    )
    return [str(r["id"]) for r in rows]


async def deleted_subjects(subjects: Sequence[str]) -> set[str]:
    """Those of `subjects` a deleted user's row names, on the subjects index."""
    wanted = _escaped(subjects)
    rows = await pg.fetch(
        "SELECT DISTINCT s FROM loom.scim_users, unnest(subjects) AS s "
        "WHERE org = $1 AND deleted AND subjects && $2::text[] AND s = ANY($2::text[])",
        CELL,
        wanted,
    )
    return {pg.unescape_text(r["s"]) for r in rows}


async def inactive_among(uid: str, emails: Sequence[str]) -> bool:
    """Whether a deactivated or deleted user other than `uid` has one of `emails`."""
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.scim_users WHERE org = $1 AND NOT active "
            "AND id <> $2 AND email = ANY($3::text[]))",
            CELL,
            uid,
            _escaped(emails),
        )
    )


async def states(ids: Sequence[str], limit: int) -> list[dict[str, Any]]:
    """The id, `active` and `deleted` of the users `ids`, at most `limit`."""
    rows = await pg.fetch(
        "SELECT id, active::int AS active, deleted::int AS deleted FROM loom.scim_users "
        "WHERE org = $1 AND id = ANY($2::text[]) LIMIT $3",
        CELL,
        list(ids),
        limit,
    )
    return [dict(r) for r in rows]


async def work_addresses_among(
    ids: Sequence[str], emails: Sequence[str], wanted: Sequence[str], limit: int
) -> set[str]:
    """The addresses of `wanted` among the work entries of the live users `ids` whose email
    is one of `emails`, at most `limit`."""
    rows = await pg.fetch(
        "SELECT DISTINCT a FROM loom.scim_users, unnest(work_addresses) AS a "
        "WHERE org = $1 AND id = ANY($2::text[]) AND active AND NOT deleted "
        "AND email = ANY($3::text[]) AND a = ANY($4::text[]) LIMIT $5",
        CELL,
        list(ids),
        _escaped(emails),
        _escaped(wanted),
        limit,
    )
    return {pg.unescape_text(r["a"]) for r in rows}


async def upsert(row: dict[str, Any]) -> tuple[datetime, datetime]:
    """Write `row` in place of the one its id holds, keeping the stored `created_at`:
    when it was created and when this write landed, on the Postgres clock."""
    stored = await pg.fetchrow(
        "INSERT INTO loom.scim_users (org, id, user_name, email, emails, addresses, "
        "work_addresses, subjects, active, deleted) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) "
        "ON CONFLICT (org, id) DO UPDATE SET user_name = EXCLUDED.user_name, "
        "email = EXCLUDED.email, emails = EXCLUDED.emails, addresses = EXCLUDED.addresses, "
        "work_addresses = EXCLUDED.work_addresses, active = EXCLUDED.active, "
        "deleted = EXCLUDED.deleted, subjects = EXCLUDED.subjects, "
        "updated_at = clock_timestamp() RETURNING created_at, updated_at",
        CELL,
        row["id"],
        *(pg.escape_text(row[name]) for name in _TEXTS),
        *(_escaped(row[name]) for name in _ARRAYS),
        bool(row["active"]),
        bool(row["deleted"]),
    )
    return stored["created_at"], stored["updated_at"]


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


def _time(at: datetime) -> str:
    return (at if at.tzinfo else at.replace(tzinfo=UTC)).isoformat()


async def copy_rows(conn: Any, page: Sequence[dict[str, Any]]) -> None:
    """Insert a page of ClickHouse's rows under org '', every text escaped, so none is left
    out; an id Postgres holds already was written by the new build, so it is newer. Then
    check that every id of the page is stored: a deactivated user the copy lost would let
    its email back in, so the boot stops instead."""
    if not page:
        return
    rows = [
        {
            "org": CELL,
            "id": r["id"],
            **{name: pg.escape_text(r[name]) for name in _TEXTS},
            **{name: _escaped(r[name]) for name in _ARRAYS},
            "active": bool(r["active"]),
            "deleted": bool(r["deleted"]),
            "created_at": _time(r["created_at"]),
            "updated_at": _time(r["updated_at"]),
        }
        for r in page
    ]
    columns = ", ".join(rows[0])
    await conn.execute(
        f"INSERT INTO loom.scim_users ({columns}) SELECT {columns} FROM "
        "jsonb_populate_recordset(NULL::loom.scim_users, $1::jsonb) ON CONFLICT DO NOTHING",
        rows,
    )
    ids = sorted({str(r["id"]) for r in page})
    held = await conn.fetchval(
        "SELECT count(*) FROM loom.scim_users WHERE org = $1 AND id = ANY($2::text[])",
        CELL,
        ids,
    )
    if held != len(ids):
        raise RuntimeError(
            f"the copy of loom.scim_users stored {held} of a page's {len(ids)} users; "
            "the boot stops so that none is lost"
        )
