"""Under the Postgres authority, the claim on a run id a `run.begin` supplied:
`loom.run_claims`, keyed by (org, namespace, run_id).

A claim is one statement: an insert whose primary-key conflict answers the holder, so of
two begins on one id exactly one holds it, and the other learns who does from the same
statement. A begin deletes its claim once its run row is written; from then on the row
keeps other users off the id. A Postgres failure answers 503: there is no row-check
fallback as there is when Keeper fails. ClickHouse-only keeps its claims in the KeeperMap
`loom.agent_run_claims` (`server/tasks/store/runs.py`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from server.core import pg
from server.core.datetimes import as_aware_utc
from server.core.errors import ValidationError

# The row the conflict meets is updated to itself, so RETURNING reads the holder that
# committed, waiting for one still in flight. `xmax = 0` holds only for the row this
# statement inserted: the conflict's row lock leaves this transaction's id in the xmax of
# the version it writes.
_CLAIM = (
    "INSERT INTO loom.run_claims AS c (org, namespace, run_id, user_id, session_id, claimed_at) "
    "VALUES ($1, $2, $3, $4, $5, now()) "
    "ON CONFLICT (org, namespace, run_id) DO UPDATE SET claimed_at = c.claimed_at "
    "RETURNING (c.xmax = 0) AS won, c.user_id, c.session_id"
)
_RELEASE = "DELETE FROM loom.run_claims WHERE org = $1 AND namespace = $2 AND run_id = $3"
_COPY = (
    "INSERT INTO loom.run_claims (org, namespace, run_id, user_id, session_id, claimed_at) "
    "SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], "
    "$6::timestamptz[]) ON CONFLICT (org, namespace, run_id) DO NOTHING"
)
COLUMNS = ("org", "namespace", "run_id", "user_id", "session_id")


def _refuse_unstorable(values: Mapping[str, str]) -> None:
    """ValidationError (422) naming the first field that holds text Postgres cannot store."""
    for name, value in values.items():
        if pg.unstorable(value):
            raise ValidationError(
                f"{name} holds a NUL character or a lone surrogate, which Postgres cannot store"
            )


async def claim(
    org: str, namespace: str, run_id: str, user_id: str, session_id: str
) -> tuple[bool, str, str]:
    """Claim the run id for this user and session, or read who holds it: whether this
    call took it, and the holder's user and session."""
    values = dict(zip(COLUMNS, (org, namespace, run_id, user_id, session_id), strict=True))
    _refuse_unstorable(values)
    row = await pg.fetchrow(_CLAIM, *values.values())
    return bool(row["won"]), str(row["user_id"]), str(row["session_id"])


async def release(org: str, namespace: str, run_id: str) -> None:
    """Delete the run id's claim. An id Postgres cannot store holds none."""
    if not pg.unstorable((org, namespace, run_id)):
        await pg.execute(_RELEASE, org, namespace, run_id)


async def copy(conn: Any, rows: Sequence[Mapping[str, Any]]) -> int:
    """Insert claims read from the KeeperMap on the caller's transaction, each once: the
    rows inserted."""
    if not rows:
        return 0
    columns = [[str(r[c]) for r in rows] for c in COLUMNS]
    claimed = [as_aware_utc(r["claimed_at"]) for r in rows]
    status = await conn.execute(_COPY, *columns, claimed)
    return int(str(status).split()[-1])
