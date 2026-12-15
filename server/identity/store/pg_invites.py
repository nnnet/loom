"""Invitations to a namespace under the Postgres authority
(`server.identity.store.invites`): `loom.namespace_invites` holds a row per (org,
namespace, invite_id), rewritten in place by an accept, a cancel or a user's erasure under
the invitation's claim. Read by key when a link is opened, a namespace's open ones newest
first, and the ones a person made by their erasure; copied from ClickHouse at the
upgrade's boot and deleted a week past expiry by the identity retention worker."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from server.core import pg
from server.core.errors import ValidationError
from server.identity.domain.invites import Invite

log = logging.getLogger(__name__)

# How long a row is kept past its expiry, as the ClickHouse table's TTL keeps it.
KEPT_DAYS = 7

COLUMNS = (
    "org",
    "namespace",
    "invite_id",
    "email",
    "role",
    "created_by",
    "created_at",
    "expires_at",
    "state",
    "accepted_by",
)
# The row as `Invite.from_row` reads it: the expiry in Unix seconds.
_SELECT = (
    "SELECT org, namespace, invite_id, email, role, created_by, created_at, "
    "extract(epoch FROM expires_at)::bigint AS expires_at, state, accepted_by "
    "FROM loom.namespace_invites"
)
_UPSERT = (
    f"INSERT INTO loom.namespace_invites ({', '.join(COLUMNS)}) "
    f"VALUES ({', '.join(f'${i}' for i in range(1, len(COLUMNS) + 1))}) "
    "ON CONFLICT (org, namespace, invite_id) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS[3:])
)


def _texts(invite: Invite) -> list[str]:
    return [
        invite.org,
        invite.namespace,
        invite.invite_id,
        invite.email,
        invite.role,
        invite.created_by,
        invite.state,
        invite.accepted_by,
    ]


def _expiry(invite: Invite) -> datetime:
    return datetime.fromtimestamp(invite.expires_at, UTC)


async def put(invite: Invite) -> None:
    """Write the invitation's state in place of the one its key held. Called under the
    invitation's claim."""
    if pg.unstorable(_texts(invite)):
        raise ValidationError("the invitation holds a NUL character or a lone surrogate")
    await pg.execute(
        _UPSERT,
        invite.org,
        invite.namespace,
        invite.invite_id,
        invite.email,
        invite.role,
        invite.created_by,
        invite.created_at,
        _expiry(invite),
        invite.state,
        invite.accepted_by,
    )


async def get(org: str, namespace: str, invite_id: str) -> Invite | None:
    if pg.unstorable([org, namespace, invite_id]):
        return None
    row = await pg.fetchrow(
        f"{_SELECT} WHERE org = $1 AND namespace = $2 AND invite_id = $3",
        org,
        namespace,
        invite_id,
    )
    return None if row is None else Invite.from_row(dict(row))


async def open_on(
    org: str, namespace: str, now: int, limit: int, *, after: tuple[datetime, str] | None
) -> list[Invite]:
    """The namespace's invitations still open at `now` (Unix seconds), newest first, from
    just past `after`, on the open invitations' index."""
    if pg.unstorable([org, namespace, after[1] if after else ""]):
        return []
    args: list[Any] = [org, namespace, datetime.fromtimestamp(now, UTC), limit]
    keyset = ""
    if after is not None:
        keyset = "AND (created_at, invite_id) < ($5, $6) "
        args += [after[0], after[1]]
    rows = await pg.fetch(
        f"{_SELECT} WHERE org = $1 AND namespace = $2 AND state = 'open' AND expires_at > $3 "
        f"{keyset}ORDER BY created_at DESC, invite_id DESC LIMIT $4",
        *args,
    )
    return [Invite.from_row(dict(r)) for r in rows]


async def made_by(org: str, maker: str) -> list[Invite]:
    """Every invitation in `org` that `maker` made."""
    if pg.unstorable([org, maker]):
        return []
    rows = await pg.fetch(f"{_SELECT} WHERE org = $1 AND created_by = $2", org, maker)
    return [Invite.from_row(dict(r)) for r in rows]


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


async def copy_rows(conn: Any, page: Sequence[dict[str, Any]]) -> None:
    """Insert a page of ClickHouse's rows; a key Postgres holds already was written by the
    new build, so it is newer. A row holding text Postgres cannot store is left out and
    logged: a missing invitation admits nobody."""
    kept = []
    for r in page:
        invite = Invite.from_row(r)
        if pg.unstorable(_texts(invite)):
            log.warning(
                "invitation %r to %r of org %r holds text Postgres cannot store; not copied",
                invite.invite_id,
                invite.namespace,
                invite.org,
            )
            continue
        row = invite.row()
        row["created_at"] = invite.created_at.isoformat()
        row["expires_at"] = _expiry(invite).isoformat()
        kept.append(row)
    if kept:
        await conn.execute(
            f"INSERT INTO loom.namespace_invites ({', '.join(COLUMNS)}) "
            f"SELECT {', '.join(COLUMNS)} FROM jsonb_populate_recordset("
            "NULL::loom.namespace_invites, $1::jsonb) ON CONFLICT DO NOTHING",
            kept,
        )


# -- the retention sweep (`server.identity.workers.pg_retention_sweep`) --------------------

_DUE = (
    f"expires_at < now() - make_interval(days => {KEPT_DAYS}) "
    "AND expires_at >= coalesce($1::timestamptz, '-infinity')"
)

EXPIRE_SQL = (
    "WITH gone AS (DELETE FROM loom.namespace_invites WHERE ctid IN ("
    "SELECT ctid FROM loom.namespace_invites WHERE "
    + _DUE.replace("$1", "$2")
    + " ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING expires_at)"
    " SELECT count(*), max(expires_at) FROM gone"
)


async def expire(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
    """Delete up to `limit` invitations a week past their expiry, the earliest first from
    `after`: how many, and the latest expiry deleted."""
    row = await pg.fetchrow(EXPIRE_SQL, int(limit), after)
    return int(row[0]), row[1]


async def expired_age(after: datetime | None) -> float:
    """Seconds since the first invitation `expire` would delete from `after` became
    deletable; 0 for none."""
    age = await pg.fetchval(
        f"SELECT extract(epoch FROM now() - expires_at - make_interval(days => {KEPT_DAYS})) "
        f"FROM loom.namespace_invites WHERE {_DUE} ORDER BY expires_at LIMIT 1",
        after,
    )
    return float(age or 0)
