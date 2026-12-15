"""The cell's copy of its orgs' rows in the router's org directory (`loom.orgs`), its place
in the directory's feed (`loom.org_sync_state`) and the registry's switch
(`loom.org_registry_state`), as the org directory workers write them
(docs/architecture/cells.md, "The org directory")."""

from __future__ import annotations

import dataclasses
from datetime import datetime
from typing import Any
from uuid import UUID

from server.core import election_fence, org_registry, pg
from server.core.cell import TENANCY_ADD
from server.core.errors import BackendUnavailableError

# What a directory row carries into loom.orgs, in the upsert's order.
FIELDS = (
    "state",
    "display_name",
    "legacy_name",
    "origin",
    "version",
    "created_at",
    "updated_at",
    "owner_claim_sha256",
    "owner_claim_expires_at",
    "owner_claim_version",
    "claimed_at",
)
_CLAIM = FIELDS[-4:]

_SYNC_STATE = "SELECT generation, seq FROM loom.org_sync_state WHERE cell = $1"
_LOCAL = (
    "SELECT org, state, display_name, legacy_name, origin, version, owner_claim_sha256, "
    "owner_claim_expires_at, owner_claim_version, claimed_at FROM loom.orgs "
    "WHERE org = ANY($1::text[]) AND version IS NOT NULL"
)
# A row lands only above the version this cell holds, and only a row written stores a new
# change_seq (`nextval` still runs for a skipped row, so the sequence moves): a pass that
# read an older version and commits late changes no row.
_UPSERT = (
    f"INSERT INTO loom.orgs (org, {', '.join(FIELDS)}, change_seq) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, "
    "nextval('loom.orgs_change_seq')) "
    "ON CONFLICT (org) DO UPDATE SET "
    + ", ".join(f"{f} = excluded.{f}" for f in FIELDS)
    + ", change_seq = excluded.change_seq "
    "WHERE loom.orgs.version IS NULL OR loom.orgs.version < excluded.version"
)
# Within one generation the cursor only moves forward; a pass of an older generation that
# lands late sets it back, which costs one more reload and, by the versions, no row.
_SAVE = (
    "INSERT INTO loom.org_sync_state (cell, generation, seq) VALUES ($1, $2, $3) "
    "ON CONFLICT (cell) DO UPDATE SET generation = excluded.generation, seq = CASE "
    "WHEN loom.org_sync_state.generation IS NOT DISTINCT FROM excluded.generation "
    "THEN greatest(loom.org_sync_state.seq, excluded.seq) ELSE excluded.seq END"
)
_REGISTRY = "SELECT required_at, backfilled_at FROM loom.org_registry_state"
# Leader-only (`LEADER_WRITES`): both are fenced by the workers election's term.
_REQUIRE = (
    "INSERT INTO loom.org_registry_state (id, required_at) "
    f"SELECT true, now() WHERE {election_fence.fence(1, 2)} "
    "ON CONFLICT (id) DO NOTHING"
)
_BACKFILLED = (
    "UPDATE loom.org_registry_state SET backfilled_at = now() "
    f"WHERE backfilled_at IS NULL AND {election_fence.fence(1, 2)}"
)


def stored(row: dict[str, Any]) -> dict[str, Any]:
    """A directory row from the router's JSON, its values as loom.orgs stores them. A row
    with no owner claim columns is a router replica of the build before them, whose row
    must not land at a version the claim's columns then could not: the pass fails, and
    the next one asks again."""
    if "owner_claim_version" not in row:
        raise BackendUnavailableError(
            "the router's org feed carries no owner claim columns (a router of an earlier "
            "build): retried"
        )
    out = {k: row[k] for k in ("org", *FIELDS)}
    for k in ("created_at", "updated_at", "owner_claim_expires_at", "claimed_at"):
        out[k] = datetime.fromisoformat(row[k]) if row[k] is not None else None
    if out["owner_claim_sha256"] is not None:
        out["owner_claim_sha256"] = bytes.fromhex(out["owner_claim_sha256"])
    return out


def _as_json(row: Any) -> dict[str, Any]:
    """A loom.orgs row as the router's JSON carries it: hashes in hex, times in ISO 8601."""
    out = dict(row)
    for k in _CLAIM:
        if isinstance(out[k], datetime):
            out[k] = out[k].isoformat()
        elif out[k] is not None and k == "owner_claim_sha256":
            out[k] = bytes(out[k]).hex()
    return out


async def sync_state(cell: str) -> tuple[str | None, int]:
    """The generation the worker last read under (None before its first read) and the seq
    it applied up to."""
    row = await pg.fetchrow(_SYNC_STATE, cell)
    if row is None or row["generation"] is None:
        return None, 0
    return str(row["generation"]), int(row["seq"])


async def local_rows(orgs: list[str]) -> dict[str, dict[str, Any]]:
    """The rows this cell copied for `orgs`, by org, as the router's JSON carries them."""
    return {r["org"]: _as_json(r) for r in await pg.fetch(_LOCAL, orgs)}


async def apply(cell: str, generation: str, seq: int, rows: list[dict[str, Any]]) -> None:
    """In one transaction: each directory row above the version held here, with the org's
    loom.tenancy row, then the feed position, so a killed pass resumes at the next entry."""
    async with pg.transaction() as conn:
        for row in rows:
            await conn.execute(TENANCY_ADD, row["org"])
        if rows:
            # The change_seq rule: the seq lock, then the seqs, held to the commit.
            await conn.execute("SELECT pg_advisory_xact_lock($1)", org_registry.ORGS_SEQ_LOCK)
        for row in rows:
            await conn.execute(_UPSERT, row["org"], *(row[f] for f in FIELDS))
        await conn.execute(_SAVE, cell, UUID(generation), seq)


@dataclasses.dataclass(frozen=True)
class RegistryState:
    required_at: datetime | None
    backfilled_at: datetime | None


async def registry_state() -> RegistryState:
    row = await pg.fetchrow(_REGISTRY)
    if row is None:
        return RegistryState(None, None)
    return RegistryState(row["required_at"], row["backfilled_at"])


async def cell_now() -> datetime:
    """The cell Postgres's clock, which the closing pass's wait is measured on."""
    value: datetime = await pg.fetchval("SELECT now()")
    return value


async def require() -> None:
    """Make the registry required on this cell; never undone."""
    await pg.execute(_REQUIRE, *election_fence.fence_args())


async def mark_backfilled() -> None:
    await pg.execute(_BACKFILLED, *election_fence.fence_args())
