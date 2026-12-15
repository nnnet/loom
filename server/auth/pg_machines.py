"""Bots and workload trusts under the Postgres authority (`server.auth.machines`):
`loom.machine_identities` holds a row per (org, name), and a name is held in one org at a
time, as a save deletes its row in any other org in the same transaction. Read by name on
every proof, by issuer on an exchange that names no client, by (org, namespace) when a
namespace is released, and copied from ClickHouse at the upgrade's boot."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Sequence
from datetime import UTC
from typing import Any

from server.core import pg
from server.core.errors import ValidationError

log = logging.getLogger(__name__)

_COLUMNS = (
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
_SELECT = f"SELECT {', '.join(_COLUMNS)} FROM loom.machine_identities"


async def get(name: str, *, active_only: bool) -> dict[str, Any] | None:
    """The row of bot `name`, in whichever org holds it."""
    if pg.unstorable(name):
        return None
    active = " AND active" if active_only else ""
    row = await pg.fetchrow(f"{_SELECT} WHERE name = $1{active}", name)
    return None if row is None else dict(row)


async def active(name: str) -> bool | None:
    """Whether bot `name` is active; None when no bot has the name."""
    if pg.unstorable(name):
        return None
    found = await pg.fetchrow("SELECT active FROM loom.machine_identities WHERE name = $1", name)
    return None if found is None else bool(found["active"])


async def naming(org: str, namespace: str) -> list[str]:
    """The active bots of `org` that name `namespace`."""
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
    rows = await pg.fetch(
        "SELECT name, org, ns_roles, public_keys <> '' AS has_key, issuer, audience, claims, "
        "agent_claim, jwks_uri, max_token_s, max_agents, max_access_token_s, platform_admin, "
        "active, updated_by, updated_at FROM loom.machine_identities ORDER BY name"
    )
    return [dict(r) for r in rows]


async def of_issuer(issuer: str) -> list[dict[str, Any]]:
    """The active trusts of `issuer`, by name."""
    if pg.unstorable(issuer):
        return []
    rows = await pg.fetch(f"{_SELECT} WHERE issuer = $1 AND active ORDER BY name", issuer)
    return [dict(r) for r in rows]


async def agent_trusts() -> list[dict[str, Any]]:
    """Every active trust that tells agents apart: its org, name and --max-agents."""
    rows = await pg.fetch(
        "SELECT org, name, max_agents FROM loom.machine_identities "
        "WHERE active AND agent_claim <> ''"
    )
    return [dict(r) for r in rows]


def _values(row: dict[str, Any]) -> list[Any]:
    return [
        row["org"],
        row["name"],
        [[str(ns), str(role)] for ns, role in row["ns_roles"]],
        row["public_keys"],
        row["issuer"],
        row["audience"],
        dict(row["claims"]),
        bool(row["active"]),
        row["updated_by"],
        row["updated_at"],
        row["agent_claim"],
        row["jwks_uri"],
        int(row["max_token_s"]),
        int(row["max_agents"]),
        bool(row["platform_admin"]),
        int(row["max_access_token_s"]),
    ]


async def save(row: dict[str, Any]) -> None:
    """Write bot `row` in place under (org, name), after deleting the name's row in any
    other org: a replace that moves a bot leaves one row. Called under the name's claim."""
    values = _values(row)
    if pg.unstorable(values):
        raise ValidationError("the bot holds a NUL character or a lone surrogate")
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in _COLUMNS[2:])
    async with pg.transaction() as conn:
        await conn.execute(
            "DELETE FROM loom.machine_identities WHERE name = $1 AND org <> $2",
            row["name"],
            row["org"],
        )
        await conn.execute(
            f"INSERT INTO loom.machine_identities ({', '.join(_COLUMNS)}) "
            f"VALUES ({', '.join(f'${i}' for i in range(1, len(_COLUMNS) + 1))}) "
            f"ON CONFLICT (org, name) DO UPDATE SET {updates}",
            *values,
        )


async def export_rows(orgs: list[str]) -> AsyncIterator[dict[str, Any]]:
    """The active bots of `orgs`, as `loom instance export` lists them."""
    async with pg.transaction() as conn:
        async for r in conn.cursor(
            "SELECT org, name, issuer, ns_roles, updated_by FROM loom.machine_identities "
            "WHERE org = ANY($1::text[]) AND active ORDER BY org, name",
            [o for o in orgs if not pg.unstorable(o)],
        ):
            yield dict(r)


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


async def copy_rows(conn: Any, page: Sequence[dict[str, Any]]) -> None:
    """Insert a page of ClickHouse's rows; a name Postgres holds already was written by the
    new build, so it is newer. A row holding text Postgres cannot store is left out and
    logged: a missing bot refuses its proofs."""
    kept = []
    for r in page:
        values = _values(r)
        if pg.unstorable(values):
            log.warning("bot %r holds text Postgres cannot store; not copied", r["name"])
            continue
        at = values[9]
        values[9] = (at if at.tzinfo else at.replace(tzinfo=UTC)).isoformat()
        kept.append(dict(zip(_COLUMNS, values, strict=True)))
    if kept:
        await conn.execute(
            f"INSERT INTO loom.machine_identities ({', '.join(_COLUMNS)}) "
            f"SELECT {', '.join(_COLUMNS)} FROM jsonb_populate_recordset("
            "NULL::loom.machine_identities, $1::jsonb) ON CONFLICT DO NOTHING",
            kept,
        )
