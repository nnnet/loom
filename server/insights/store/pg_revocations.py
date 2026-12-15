"""Adoption telemetry's read of `loom.revoked_tokens` under the Postgres authority, where the
table lives in Postgres (`server/auth/pg_revocation.py` holds its writes): the subjects
SCIM revoked outright, whose keys are stored escaped (`pg.escape_text`)."""

from __future__ import annotations

from server.core import pg


async def scim_revoked_page(after: str | None, limit: int) -> list[str]:
    """Up to `limit` subjects SCIM revoked outright, past `after`, in key order."""
    rows = await pg.fetch(
        "SELECT key FROM loom.revoked_tokens WHERE kind = 'scim' AND key > $1 "
        "AND issued_before IS NULL AND expires_at > clock_timestamp() ORDER BY key LIMIT $2",
        pg.escape_text(after or ""),
        int(limit),
    )
    return [pg.unescape_text(r["key"]) for r in rows]
