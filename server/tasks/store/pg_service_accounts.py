"""The task plane's reads of `loom.service_accounts` under the Postgres authority, where
the table lives in Postgres (`server/auth/pg_service_accounts.py` holds its writes): the
live accounts a poster picker names, and the creator a bot's trust is checked against.
Expiry is compared on the Postgres clock; times are handed out as naive UTC. Each read
refuses while the upgrade's copy of the table is pending (`pg_copy.ready`)."""

from __future__ import annotations

from datetime import UTC
from typing import Any

from server.core import pg, pg_copy

# The copy that fills the table (`server.auth.pg_service_accounts.COPY_NAME`).
_COPY = "service_accounts"
_LIVE = "revoked_at IS NULL AND (expires_at IS NULL OR expires_at > clock_timestamp())"


async def live(org: str) -> list[dict[str, Any]]:
    """The org's unrevoked, unexpired service accounts, by name."""
    await pg_copy.ready(_COPY)
    if pg.unstorable(org):
        return []
    rows = await pg.fetch(
        "SELECT name, sa_subject, namespaces, roles, ns_roles, kind, client, created_by, "
        f"created_at FROM loom.service_accounts WHERE org = $1 AND {_LIVE} ORDER BY name",
        org,
    )
    return [
        {**dict(r), "created_at": r["created_at"].astimezone(UTC).replace(tzinfo=None)}
        for r in rows
    ]


async def creator(org: str, sa_subject: str) -> str:
    """Who created the live service account `sa_subject`; "" for none."""
    await pg_copy.ready(_COPY)
    if pg.unstorable([org, sa_subject]):
        return ""
    found = await pg.fetchval(
        "SELECT created_by FROM loom.service_accounts "
        f"WHERE org = $1 AND sa_subject = $2 AND {_LIVE} LIMIT 1",
        org,
        sa_subject,
    )
    return str(found or "")
