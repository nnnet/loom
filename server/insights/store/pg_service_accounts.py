"""The mentor's read of `loom.service_accounts` under the Postgres authority, where the
table lives in Postgres (`server/auth/pg_service_accounts.py` holds its writes). It
refuses while the upgrade's copy of the table is pending (`pg_copy.ready`)."""

from __future__ import annotations

from server.core import pg, pg_copy

# The copy that fills the table (`server.auth.pg_service_accounts.COPY_NAME`).
_COPY = "service_accounts"


async def inheriting_creators(org: str, subjects: list[str]) -> list[str]:
    """The creators whose grants the unrevoked service accounts among `subjects` read
    through; at most one per subject."""
    await pg_copy.ready(_COPY)
    held = pg.storable(subjects)
    if not held or pg.unstorable(org):
        return []
    rows = await pg.fetch(
        "SELECT created_by FROM loom.service_accounts WHERE org = $1 "
        "AND sa_subject = ANY($2::text[]) AND inherit_creator_grants AND revoked_at IS NULL",
        org,
        held,
    )
    return [str(r["created_by"]) for r in rows]
