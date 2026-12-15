"""The mentor's read of `loom.service_accounts` under the Postgres authority, where the
table lives in Postgres (`server/auth/pg_service_accounts.py` holds its writes)."""

from __future__ import annotations

from server.core import pg


async def inheriting_creators(org: str, subjects: list[str]) -> list[str]:
    """The creators whose grants the unrevoked service accounts among `subjects` read
    through; at most one per subject."""
    held = [s for s in subjects if not pg.unstorable(s)]
    if not held or pg.unstorable(org):
        return []
    rows = await pg.fetch(
        "SELECT created_by FROM loom.service_accounts WHERE org = $1 "
        "AND sa_subject = ANY($2::text[]) AND inherit_creator_grants AND revoked_at IS NULL",
        org,
        held,
    )
    return [str(r["created_by"]) for r in rows]
