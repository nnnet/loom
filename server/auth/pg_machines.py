"""Bots and workload trusts under the Postgres authority (`server.auth.machines`):
`loom.machine_identities` holds a row per (org, name), and a name is held in one org at a
time, as a save deletes its row in any other org in the same transaction. Read by name on
every proof, by issuer on an exchange that names no client, by (org, namespace) when a
namespace is released, and copied from ClickHouse at the upgrade's boot. Every function but
the copy's refuses while the copy is pending (`pg_copy.ready`)."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from typing import Any

from server.core import pg, pg_copy
from server.core.errors import ValidationError

log = logging.getLogger(__name__)

# The copy that fills the table at the upgrade's boot (`machines.COPY`).
COPY_NAME = "machine_identities"
COLUMNS = (
    "org",
    "name",
    "ns_roles",
    "public_keys",
    "issuer",
    "audience",
    "claims",
    "active",
    "updated_by",
    "updated_at",
    "agent_claim",
    "jwks_uri",
    "max_token_s",
    "max_agents",
    "platform_admin",
    "max_access_token_s",
)
_SELECT = f"SELECT {', '.join(COLUMNS)} FROM loom.machine_identities"


async def get(name: str, *, active_only: bool) -> dict[str, Any] | None:
    """The row of bot `name`, in whichever org holds it."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable(name):
        return None
    active = " AND active" if active_only else ""
    row = await pg.fetchrow(f"{_SELECT} WHERE name = $1{active}", name)
    return None if row is None else dict(row)


async def active(name: str) -> bool | None:
    """Whether bot `name` is active; None when no bot has the name."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable(name):
        return None
    found = await pg.fetchrow("SELECT active FROM loom.machine_identities WHERE name = $1", name)
    return None if found is None else bool(found["active"])


async def naming(org: str, namespace: str) -> list[str]:
    """The active bots of `org` that name `namespace`."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable([org, namespace]):
        return []
    rows = await pg.fetch(
        "SELECT name FROM loom.machine_identities WHERE org = $1 AND active "
        "AND EXISTS (SELECT 1 FROM jsonb_array_elements(ns_roles) r WHERE r->>0 = $2) "
        "ORDER BY name",
        org,
        namespace,
    )
    return [str(r["name"]) for r in rows]


async def listed() -> list[dict[str, Any]]:
    """Every bot, active or disabled, by name, as `loom bot list` shows them."""
    await pg_copy.ready(COPY_NAME)
    rows = await pg.fetch(
        "SELECT name, org, ns_roles, public_keys <> '' AS has_key, issuer, audience, claims, "
        "agent_claim, jwks_uri, max_token_s, max_agents, max_access_token_s, platform_admin, "
        "active, updated_by, updated_at FROM loom.machine_identities ORDER BY name"
    )
    return [dict(r) for r in rows]


async def of_issuer(issuer: str) -> list[dict[str, Any]]:
    """The active trusts of `issuer`, by name."""
    await pg_copy.ready(COPY_NAME)
    if pg.unstorable(issuer):
        return []
    rows = await pg.fetch(f"{_SELECT} WHERE issuer = $1 AND active ORDER BY name", issuer)
    return [dict(r) for r in rows]


async def agent_trusts() -> list[dict[str, Any]]:
    """Every active trust that tells agents apart: its org, name and --max-agents."""
    await pg_copy.ready(COPY_NAME)
    rows = await pg.fetch(
        "SELECT org, name, max_agents FROM loom.machine_identities "
        "WHERE active AND agent_claim <> ''"
    )
    return [dict(r) for r in rows]


def _stored(row: dict[str, Any]) -> dict[str, Any]:
    """A bot row as the table stores it, by column."""
    return {
        **{c: row[c] for c in COLUMNS},
        "ns_roles": [[str(ns), str(role)] for ns, role in row["ns_roles"]],
        "claims": dict(row["claims"]),
        "active": bool(row["active"]),
        "max_token_s": int(row["max_token_s"]),
        "max_agents": int(row["max_agents"]),
        "platform_admin": bool(row["platform_admin"]),
        "max_access_token_s": int(row["max_access_token_s"]),
    }


async def save(row: dict[str, Any]) -> None:
    """Write bot `row` in place under (org, name), after deleting the name's row in any
    other org: a replace that moves a bot leaves one row. Called under the name's claim."""
    await pg_copy.ready(COPY_NAME)
    values = list(_stored(row).values())
    if pg.unstorable(values):
        raise ValidationError("the bot holds a NUL character or a lone surrogate")
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS[2:])
    async with pg.transaction() as conn:
        await conn.execute(
            "DELETE FROM loom.machine_identities WHERE name = $1 AND org <> $2",
            row["name"],
            row["org"],
        )
        await conn.execute(
            f"INSERT INTO loom.machine_identities ({', '.join(COLUMNS)}) "
            f"VALUES ({', '.join(f'${i}' for i in range(1, len(COLUMNS) + 1))}) "
            f"ON CONFLICT (org, name) DO UPDATE SET {updates}",
            *values,
        )


async def export_rows(orgs: list[str]) -> AsyncIterator[dict[str, Any]]:
    """The active bots of `orgs`, as `loom instance export` lists them."""
    await pg_copy.ready(COPY_NAME)
    async with pg.transaction() as conn:
        async for r in conn.cursor(
            "SELECT org, name, issuer, ns_roles, updated_by FROM loom.machine_identities "
            "WHERE org = ANY($1::text[]) AND active ORDER BY org, name",
            pg.storable(orgs),
        ):
            yield dict(r)


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


def _json_time(at: datetime) -> str:
    return (at if at.tzinfo else at.replace(tzinfo=UTC)).isoformat()


async def copy_rows(conn: Any, page: Sequence[dict[str, Any]]) -> int:
    """Insert a page of ClickHouse's rows; a name Postgres holds already was written by the
    new build, so it is newer. A row holding text Postgres cannot store is left out and
    logged: a missing bot refuses its proofs. The rows inserted."""
    kept = []
    for r in page:
        row = _stored(r)
        if pg.unstorable(list(row.values())):
            log.warning("bot %r holds text Postgres cannot store; not copied", r["name"])
            continue
        kept.append({**row, "updated_at": _json_time(row["updated_at"])})
    if not kept:
        return 0
    status = await conn.execute(
        f"INSERT INTO loom.machine_identities ({', '.join(COLUMNS)}) "
        f"SELECT {', '.join(COLUMNS)} FROM jsonb_populate_recordset("
        "NULL::loom.machine_identities, $1::jsonb) ON CONFLICT DO NOTHING",
        kept,
    )
    return int(status.split()[-1])
