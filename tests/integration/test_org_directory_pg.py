"""The org directory against real Postgres (server/router/orgs.py, router migrations 006
and 007, Postgres migrations 028 and 029): the feed in commit order, whatever build writes
a placement; the seed; the name lock; create, its replay and its refusals; backfill of case
variants an attach placed; the per-cell credentials; a cell's sync worker writing
loom.orgs, which the gate reads, under the version guard; and owner claims, spent once at
the router and copied to the cell, with the org admins a redeem makes. The first cell's org ops reach the router's
routes in-process. Needs LOOM_ROUTER_PG_DSN (the router's) and LOOM_PG_DSN (a cell's); the
org_delete job's run needs LOOM_CH_HOST too."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import tempfile
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from server.core import cell, org_admins, org_registry, pg
from server.core.errors import (
    CellFullError,
    NotFoundError,
    OrgExistsError,
    OwnerClaimSpentError,
    PreconditionFailedError,
)
from server.core.paths import ROUTER_MIGRATIONS_DIR
from server.core.schema import pg_migrate
from server.identity.api.models_org import (
    OrgCreateInput,
    OrgGetInput,
    OrgListInput,
    OrgUpdateInput,
)
from server.identity.app import orgs as handlers
from server.identity.store import org_replica
from server.identity.workers import org_directory_sync
from server.operations.base import Role
from server.router import directory, org_hosts, orgs, routing
from server.router.app import Router, build_app, placement_refusal
from server.settings import settings
from tests.integration._pg_database import create_database, drop_database, own_database
from tests.unit.principals import acting_as, principal

FIRST, LATER = "eu-1", "eu-2"
TOKENS = {name: "lcr_" + hashlib.sha256(name.encode()).hexdigest() * 2 for name in (FIRST, LATER)}


@pytest.fixture
async def router_db(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    """A directory database of the test's own, not migrated yet."""
    admin = os.environ.get("LOOM_ROUTER_PG_DSN") or pytest.skip("LOOM_ROUTER_PG_DSN not set")
    name, dsn = await create_database(admin)
    monkeypatch.setattr(settings, "router_pg_dsn", dsn)
    monkeypatch.setattr(directory, "_pool", None)
    try:
        yield dsn
    finally:
        await directory.close()
        await drop_database(admin, name)


async def _connect(dsn: str) -> Any:
    import asyncpg

    return await asyncpg.connect(dsn)


async def _cell_row(conn: Any, name: str, *, first: bool = False, limit: int | None = None) -> None:
    await conn.execute(
        "INSERT INTO loom_router.cells (cell, is_first, host, state, mode, placements_max, "
        "credential_sha256, deployment_id) VALUES ($1, $2, $3, 'serving', 'enforced', $4, $5, $6)",
        name,
        first,
        f"{name}.example.test",
        limit,
        hashlib.sha256(TOKENS[name].encode()).hexdigest(),
        f"dep-{name}",
    )


async def _reconcile(conn: Any, name: str) -> None:
    await conn.execute(
        "UPDATE loom_router.cells SET reconciled_generation = mutation_generation WHERE cell = $1",
        name,
    )


def _never(_row: directory.Cell) -> str:
    return ""


async def _feed(conn: Any) -> dict[str, int]:
    return {
        r["org"]: r["seq"] for r in await conn.fetch("SELECT org, seq FROM loom_router.org_feed")
    }


async def test_the_seed_feeds_every_placement_made_before_the_directory(router_db: str) -> None:
    """Placements written by a build before 006 are fed by the migration, so a cursor of 0
    is a full load."""
    with tempfile.TemporaryDirectory() as before:
        for f in sorted(ROUTER_MIGRATIONS_DIR.glob("00[1-5]_*.sql")):
            shutil.copy(f, Path(before) / f.name)
        await pg_migrate.migrate(
            Path(before),
            connect=directory._dedicated,
            schema="loom_router",
            lock_key=directory._LOCK_KEY,
        )
    conn = await _connect(router_db)
    try:
        await _cell_row(conn, FIRST, first=True)
        await conn.execute(
            "INSERT INTO loom_router.placements (org, cell) VALUES ('zeta', $1), ('Acme', $1)",
            FIRST,
        )
        assert await directory.migrate() == [
            "006_org_directory.sql",
            "007_org_owner_claim.sql",
            "008_org_suspension.sql",
            "009_org_deletion.sql",
            "010_identity_orgs.sql",
            "011_org_domains.sql",
        ]
        assert sorted(await _feed(conn)) == ["Acme", "zeta"]
        answer = await orgs.changes(FIRST, hashlib.sha256(TOKENS[FIRST].encode()).hexdigest(), 0)
        assert [c["org"] for c in answer["changes"]] == ["Acme", "zeta"]
        assert all(c["row"] is None for c in answer["changes"])  # placed, no row yet
    finally:
        await conn.close()


async def test_the_feed_is_in_commit_order_whatever_build_writes(router_db: str) -> None:
    """Transaction A places and pauses before its commit, B places and commits: a reader
    that saw B's seq still gets A's entry, at a higher seq, because the deferred trigger
    took it at A's commit. The statements are an earlier build's raw insert, with no feed
    code."""
    await directory.migrate()
    conn, a, b = [await _connect(router_db) for _ in range(3)]
    try:
        await _cell_row(conn, FIRST, first=True)
        tx = a.transaction()
        await tx.start()
        await a.execute("INSERT INTO loom_router.placements (org, cell) VALUES ('a', $1)", FIRST)
        await b.execute("INSERT INTO loom_router.placements (org, cell) VALUES ('b', $1)", FIRST)
        seen = await _feed(conn)
        assert list(seen) == ["b"]
        await tx.commit()
        fed = await _feed(conn)
        assert fed["a"] > seen["b"]
        # An aborted transaction leaves a gap and no row.
        tx = a.transaction()
        await tx.start()
        await a.execute("INSERT INTO loom_router.placements (org, cell) VALUES ('c', $1)", FIRST)
        await tx.rollback()
        assert "c" not in await _feed(conn)
    finally:
        for c in (conn, a, b):
            await c.close()


async def test_the_routers_placement_set_reads_every_cells_placed_orgs(
    router_db: str,
) -> None:
    """The placement set (server/router/org_hosts.py) over the real feed: every cell's
    orgs from seq 0, a placement that has no row, a legacy or a deleted one marked
    hostless; a backfilled row clears the mark within one refresh. The routing read
    carries each cell's fingerprint suffix, and an org a platform admin created under a
    reserved name, which the set holds, gets no org host."""
    await directory.migrate()
    conn = await _connect(router_db)
    try:
        await _cell_row(conn, FIRST, first=True)
        await _cell_row(conn, LATER)
        await conn.execute(
            "UPDATE loom_router.cells SET current_fp = $1::jsonb WHERE cell = $2",
            '{"v": 1, "fields": {"org_host_suffix": "orgs.example.test"}}',
            LATER,
        )
        await conn.execute(
            "INSERT INTO loom_router.placements (org, cell) VALUES "
            "('acme', $1), ('Old_Org', $1), ('gone', $1), ('early', $1), ('beta', $2), "
            "('www', $2)",
            FIRST,
            LATER,
        )
        await conn.execute(
            "INSERT INTO loom_router.org_directory (org, state, display_name, legacy_name, "
            "origin, version) VALUES ('acme', 'active', 'acme', false, 'admin', 1), "
            "('Old_Org', 'active', 'Old_Org', true, 'backfill', 1), "
            "('gone', 'deleted', 'gone', false, 'admin', 1), "
            "('beta', 'active', 'beta', false, 'admin', 1), "
            "('www', 'active', 'www', false, 'admin', 1)"
        )
        placed = {
            "acme": FIRST,
            "Old_Org": FIRST,
            "gone": FIRST,
            "early": FIRST,
            "beta": LATER,
            "www": LATER,
        }
        placements = org_hosts.Placements()
        await placements.refresh(0.0)
        assert placements.cells == placed
        assert placements.hostless == {"Old_Org", "gone", "early"}
        assert placements.cursor == max((await _feed(conn)).values())
        await conn.execute(
            "INSERT INTO loom_router.org_directory (org, state, display_name, legacy_name, "
            "origin, version) VALUES ('early', 'active', 'early', false, 'backfill', 1)"
        )
        await placements.refresh(5.0)
        assert placements.cells == placed
        assert placements.hostless == {"Old_Org", "gone"}
        cells, aliases = await directory.routing()
        assert {c["cell"]: c["org_host_suffix"] for c in cells} == {
            FIRST: None,
            LATER: "orgs.example.test",
        }
        table = routing.build(
            cells, aliases, shared_host="", passthrough="", org_host_suffix="orgs.example.test"
        )

        def status(host: str) -> int:
            return routing.decide(
                table,
                host=host,
                path="/",
                org_cells=placements.cells,
                hostless=placements.hostless,
            ).status

        assert status("beta.orgs.example.test") == 503  # its cell, with no upstream here
        assert status("www.orgs.example.test") == 421
    finally:
        await conn.close()


async def test_the_name_lock_lets_one_spelling_of_a_new_name_commit(router_db: str) -> None:
    await directory.migrate()
    conn = await _connect(router_db)
    try:
        await _cell_row(conn, FIRST, first=True)
        await _reconcile(conn, FIRST)
        presented = hashlib.sha256(TOKENS[FIRST].encode()).hexdigest()
        for _ in range(5):
            name = f"o{uuid.uuid4().hex[:8]}"
            results = await asyncio.gather(
                orgs.create(
                    FIRST,
                    presented,
                    name=name,
                    display_name=name,
                    origin="admin",
                    actor="admin@example.com",
                    refusal=placement_refusal,
                ),
                directory.place(name.upper(), FIRST, _never, actor=f"cell:{FIRST}"),
                return_exceptions=True,
            )
            placed = await conn.fetchval(
                "SELECT count(*) FROM loom_router.placements WHERE lower(org) = $1", name
            )
            assert placed == 1, results
            assert sum(not isinstance(r, Exception) for r in results) == 1
    finally:
        await conn.close()


async def test_backfill_records_the_case_variants_an_attach_placed(router_db: str) -> None:
    """An attach batch places every org the scan found, 'Acme' and 'acme' both; backfill
    records each, the one outside the rule (and a reserved one) with legacy_name."""
    await directory.migrate()
    conn = await _connect(router_db)
    try:
        await _cell_row(conn, FIRST, first=True)
        await conn.execute(
            "INSERT INTO loom_router.placements (org, cell) "
            "SELECT o, $1 FROM unnest($2::text[]) AS o",
            FIRST,
            ["Acme", "acme", "admin"],
        )
        presented = hashlib.sha256(TOKENS[FIRST].encode()).hexdigest()
        # Not reconciled yet: a rewound directory is never backfilled over.
        with pytest.raises(orgs.OrgRefused) as refused:
            await orgs.backfill(FIRST, presented)
        assert refused.value.code == "DIRECTORY_RECONCILING"
        await _reconcile(conn, FIRST)
        answer = await orgs.backfill(FIRST, presented)
        assert answer["registered"] == 3 and not answer["more"]
        assert answer["seq"] == max((await _feed(conn)).values())
        rows = await conn.fetch(
            "SELECT org, state, origin, legacy_name, version, request_hash "
            "FROM loom_router.org_directory ORDER BY org"
        )
        assert [tuple(r) for r in rows] == [
            ("Acme", "active", "backfill", True, 1, None),
            ("acme", "active", "backfill", False, 1, None),
            ("admin", "active", "backfill", True, 1, None),
        ]
        again = await orgs.backfill(FIRST, presented)
        assert again["registered"] == 0  # nothing twice
        audit = await conn.fetch(
            "SELECT actor, (detail->>'registered')::int AS registered FROM loom_router.audit "
            "WHERE action = 'org_backfill' ORDER BY id"
        )
        # The rerun registered nothing and wrote no audit row.
        assert [(a["actor"], a["registered"]) for a in audit] == [(f"cell:{FIRST}", 3)]
    finally:
        await conn.close()


async def test_backfill_after_a_cell_of_the_orgs_name_registered_keeps_its_org_host(
    router_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Org 'eu-2' was placed before the directory, and cell eu-2 registered before its
    backfill: the cell's label keeps only new orgs from the name, so the row is not legacy
    and the org host routes, as for a row written before the cell registered. The same for
    the shared host's label."""
    monkeypatch.setattr(settings, "router_shared_host", "loom.example.test")
    await directory.migrate()
    conn = await _connect(router_db)
    try:
        await _cell_row(conn, FIRST, first=True)
        await _cell_row(conn, LATER)
        await conn.execute(
            "INSERT INTO loom_router.placements (org, cell) "
            "SELECT o, $1 FROM unnest($2::text[]) AS o",
            FIRST,
            [LATER, "loom", "api"],
        )
        await _reconcile(conn, FIRST)
        presented = hashlib.sha256(TOKENS[FIRST].encode()).hexdigest()
        assert (await orgs.backfill(FIRST, presented))["registered"] == 3
        rows = await conn.fetch("SELECT org, legacy_name FROM loom_router.org_directory")
        assert dict((r["org"], r["legacy_name"]) for r in rows) == {
            LATER: False,
            "loom": False,
            "api": True,  # the built-in list still marks it
        }
        placements = org_hosts.Placements()
        await placements.refresh(0.0)
        assert placements.cells == {LATER: FIRST, "loom": FIRST, "api": FIRST}
        assert placements.hostless == {"api"}
    finally:
        await conn.close()


async def test_a_configured_reserved_name_backfilled_routes_once_the_setting_clears(
    router_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Org 'billing' was placed before the directory and is backfilled while
    LOOM_ORG_RESERVED_NAMES lists it: the row is not legacy, routing refuses its org host
    while the name is configured and routes it once the setting clears."""
    monkeypatch.setattr(settings, "org_reserved_names", "billing")
    await directory.migrate()
    conn = await _connect(router_db)
    try:
        await _cell_row(conn, FIRST, first=True)
        await conn.execute(
            "UPDATE loom_router.cells SET current_fp = $1::jsonb WHERE cell = $2",
            '{"v": 1, "fields": {"org_host_suffix": "orgs.example.test"}}',
            FIRST,
        )
        await conn.execute(
            "INSERT INTO loom_router.placements (org, cell) VALUES ('billing', $1)", FIRST
        )
        await _reconcile(conn, FIRST)
        presented = hashlib.sha256(TOKENS[FIRST].encode()).hexdigest()
        assert (await orgs.backfill(FIRST, presented))["registered"] == 1
        assert await conn.fetchval("SELECT legacy_name FROM loom_router.org_directory") is False
        placements = org_hosts.Placements()
        await placements.refresh(0.0)
        assert placements.cells == {"billing": FIRST}
        cells, aliases = await directory.routing()

        def status() -> int:
            table = routing.build(
                cells, aliases, shared_host="", passthrough="", org_host_suffix="orgs.example.test"
            )
            host = "billing.orgs.example.test"
            return routing.decide(
                table,
                host=host,
                path="/",
                org_cells=placements.cells,
                hostless=placements.hostless,
            ).status

        assert status() == 421
        monkeypatch.setattr(settings, "org_reserved_names", "")
        assert status() == 503  # its cell, with no upstream here
    finally:
        await conn.close()


async def test_each_route_takes_only_its_cells_credential(router_db: str) -> None:
    await directory.migrate()
    conn = await _connect(router_db)
    try:
        await _cell_row(conn, FIRST, first=True)
        await _cell_row(conn, LATER)
        await _reconcile(conn, FIRST)
        await _reconcile(conn, LATER)
    finally:
        await conn.close()
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=build_app(Router())), base_url="http://test"
    )

    def auth(name: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {TOKENS[name]}"}

    async with client:
        create = {"name": "acme", "display_name": "Acme", "origin": "admin", "actor": "a@x"}
        # Another cell's credential on this cell's routes: 401.
        for method, path in (
            ("GET", f"/cells/v1/cells/{FIRST}/orgs/changes"),
            ("POST", f"/cells/v1/cells/{FIRST}/orgs/backfill"),
            ("POST", f"/cells/v1/cells/{FIRST}/orgs/reconciled"),
        ):
            r = await client.request(method, path, headers=auth(LATER), json={"generation": ""})
            assert r.status_code == 401, path
        # The administration is the first cell's alone.
        r = await client.post(
            f"/cells/v1/cells/{LATER}/orgs/create", headers=auth(LATER), json=create
        )
        assert r.status_code == 403
        r = await client.get(f"/cells/v1/cells/{LATER}/orgs", headers=auth(LATER))
        assert r.status_code == 403
        r = await client.post(
            f"/cells/v1/cells/{FIRST}/orgs/create", headers=auth(FIRST), json=create
        )
        assert r.status_code == 200 and r.json()["org"] == "acme"
        # A later cell reads only the orgs placed on it: another cell's org answers as a
        # missing one does.
        for name in ("acme", "nosuch"):
            r = await client.get(
                f"/cells/v1/cells/{LATER}/orgs/get", headers=auth(LATER), params={"name": name}
            )
            assert (r.status_code, r.json()["code"]) == (404, "ORG_NOT_FOUND"), name
        # A later cell reads its own feed: no entry for the first cell's org, and a cursor
        # past that entry, so its next poll reads none.
        r = await client.get(f"/cells/v1/cells/{LATER}/orgs/changes", headers=auth(LATER))
        quiet = r.json()
        assert r.status_code == 200 and quiet["changes"] == [] and not quiet["more"]
        r = await client.get(f"/cells/v1/cells/{FIRST}/orgs/changes", headers=auth(FIRST))
        fed = r.json()["changes"]
        assert [c["org"] for c in fed] == ["acme"] and quiet["cursor"] == fed[-1]["seq"]
        r = await client.get(
            f"/cells/v1/cells/{LATER}/orgs/changes",
            headers=auth(LATER),
            params={"after": str(quiet["cursor"])},
        )
        assert r.json()["changes"] == [] and r.json()["cursor"] == quiet["cursor"]
        # A list's limit is a positive integer, and its cell filter is `cell`.
        listed = f"/cells/v1/cells/{FIRST}/orgs"
        r = await client.get(listed, headers=auth(FIRST), params={"limit": "0"})
        assert r.status_code == 400
        for on, names in ((FIRST, ["acme"]), (LATER, [])):
            r = await client.get(listed, headers=auth(FIRST), params={"cell": on})
            assert [o["org"] for o in r.json()["orgs"]] == names


@pytest.fixture
async def first_cell(router_db: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The first cell: its own migrated Postgres, its router credential and the router's
    routes in-process; the router's connection is yielded."""
    await directory.migrate()
    conn = await _connect(router_db)
    await _cell_row(conn, FIRST, first=True)
    app = build_app(Router())
    real = httpx.AsyncClient
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: real(transport=httpx.ASGITransport(app=app), **kw)
    )
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "cell", FIRST)
    monkeypatch.setattr(settings, "cell_router_url", "http://test")
    monkeypatch.setattr(settings, "cell_router_token", TOKENS[FIRST])
    monkeypatch.setattr(cell, "is_first", lambda: True)
    org_registry._reset_for_tests()
    async with own_database() as dsn:
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        await pg.close_pool()
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()
            org_registry._reset_for_tests()


async def _create(name: str, shown: str = "") -> Any:
    with acting_as(principal(Role.PLATFORM_ADMIN)):
        return await handlers.handle_create(OrgCreateInput(name=name, display_name=shown))


async def test_a_created_org_reaches_its_cells_registry(first_cell: Any) -> None:
    # Before its first reconcile the first cell is never chosen.
    with pytest.raises(Exception, match="has not read the org directory"):
        await _create("acme")
    assert await org_directory_sync.sync(FIRST) == 0  # reads the empty feed, reconciles
    made = await _create("acme", "Acme Inc")
    assert (made.name, made.state, made.origin, made.version, made.cell) == (
        "acme",
        "active",
        "admin",
        1,
        FIRST,
    )
    # The same request at any age answers the same org; another body, another spelling,
    # or a name placed with no row answers ORG_EXISTS and writes nothing.
    assert await _create("acme", "Acme Inc") == made
    with pytest.raises(OrgExistsError):
        await _create("acme", "Another")
    await first_cell.execute(
        "INSERT INTO loom_router.placements (org, cell) VALUES ('Beta', $1), ('gamma', $1)",
        FIRST,
    )
    for name in ("beta", "gamma"):
        with pytest.raises(OrgExistsError):
            await _create(name)
    placed = await first_cell.fetchval(
        "SELECT placed FROM loom_router.cells WHERE cell = $1", FIRST
    )
    assert placed == 1  # create counted its one placement; the raw inserts did not count
    # The feed carries it to loom.orgs with its tenancy row; the gate's read sees it.
    await org_directory_sync.sync(FIRST)
    row = await pg.fetchrow("SELECT * FROM loom.orgs WHERE org = 'acme'")
    assert (row["state"], row["display_name"], row["origin"], row["version"]) == (
        "active",
        "Acme Inc",
        "admin",
        1,
    )
    assert await pg.fetchval("SELECT 1 FROM loom.tenancy WHERE org = 'acme'") == 1
    assert await pg.fetchval("SELECT count(*) FROM loom.orgs WHERE org IN ('Beta', 'gamma')") == 0
    # A rename reaches it at the next pass, at a new change_seq.
    seq = row["change_seq"]
    with acting_as(principal(Role.PLATFORM_ADMIN)):
        renamed = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, display_name="Acme")
        )
        assert renamed.version == 2
        with pytest.raises(PreconditionFailedError):
            await handlers.handle_update(OrgUpdateInput(name="acme", version=1, display_name="X"))
        assert (await handlers.handle_get(OrgGetInput(name="acme"))).display_name == "Acme"
        listed = await handlers.handle_list(OrgListInput(origin="admin"))
        assert [o.name for o in listed.orgs] == ["acme"] and listed.next_cursor == ""
    await org_directory_sync.sync(FIRST)
    row = await pg.fetchrow("SELECT * FROM loom.orgs WHERE org = 'acme'")
    assert (row["display_name"], row["version"]) == ("Acme", 2) and row["change_seq"] > seq
    audit = await first_cell.fetch(
        "SELECT actor, action FROM loom_router.audit WHERE action LIKE 'org_%' ORDER BY id"
    )
    assert [a["action"] for a in audit] == ["org_reconciled", "org_create", "org_update"]
    assert audit[0]["actor"] == f"cell:{FIRST}"
    assert audit[1]["actor"] == audit[2]["actor"] and "platform_admin" in audit[1]["actor"]


async def test_a_full_or_closed_cell_creates_nothing(first_cell: Any) -> None:
    await org_directory_sync.sync(FIRST)
    await first_cell.execute(
        "UPDATE loom_router.cells SET placements_max = 2 WHERE cell = $1", FIRST
    )
    await _create("one")
    await _create("two")
    with pytest.raises(CellFullError):
        await _create("three")
    await first_cell.execute("UPDATE loom_router.cells SET placements_max = NULL, closed = true")
    with pytest.raises(CellFullError):
        await _create("four")
    held = await first_cell.fetch("SELECT org FROM loom_router.org_directory ORDER BY org")
    assert [r["org"] for r in held] == ["one", "two"]
    assert await first_cell.fetchval("SELECT count(*) FROM loom_router.placements") == 2


def _presented(name: str) -> str:
    return hashlib.sha256(TOKENS[name].encode()).hexdigest()


async def _two_cells(router_db: str, first_max: int | None, later_max: int | None) -> Any:
    """The first and a later cell, both serving and reconciled; the router's connection."""
    await directory.migrate()
    conn = await _connect(router_db)
    await _cell_row(conn, FIRST, first=True, limit=first_max)
    await _cell_row(conn, LATER, limit=later_max)
    await _reconcile(conn, FIRST)
    await _reconcile(conn, LATER)
    return conn


async def _router_create(name: str, *, any_cell: bool = True) -> dict[str, Any]:
    return await orgs.create(
        FIRST,
        _presented(FIRST),
        name=name,
        display_name=name,
        origin="admin",
        actor="admin@example.com",
        refusal=placement_refusal,
        any_cell=any_cell,
    )


async def _per_cell(conn: Any) -> dict[str, int]:
    rows = await conn.fetch("SELECT cell, placed FROM loom_router.cells ORDER BY cell")
    return {r["cell"]: r["placed"] for r in rows}


async def test_creates_split_between_two_cells_by_room_until_both_are_full(
    router_db: str,
) -> None:
    conn = await _two_cells(router_db, 100, 300)
    try:
        for n in range(200):
            await _router_create(f"o{n:03d}")
        assert await _per_cell(conn) == {FIRST: 50, LATER: 150}
        for n in range(200, 400):
            await _router_create(f"o{n:03d}")
        assert await _per_cell(conn) == {FIRST: 100, LATER: 300}
        with pytest.raises(orgs.OrgRefused) as full:
            await _router_create("o400")
        assert full.value.code == "CELL_FULL" and FIRST in full.value.reason
        assert LATER in full.value.reason
        counted = await conn.fetch(
            "SELECT cell, count(*) AS n FROM loom_router.placements GROUP BY cell ORDER BY cell"
        )
        assert [(r["cell"], r["n"]) for r in counted] == [(FIRST, 100), (LATER, 300)]
        # Each answer names the host of the org's cell.
        answered = await orgs.get(FIRST, _presented(FIRST), "o001")
        assert answered["host"] == f"{answered['cell']}.example.test"
    finally:
        await conn.close()


async def test_a_retried_create_answers_the_cell_its_first_call_chose(router_db: str) -> None:
    conn = await _two_cells(router_db, None, None)
    try:
        made = await _router_create("acme")
        assert (made["cell"], made["host"]) == (FIRST, f"{FIRST}.example.test")
        # The later cell now has more room; the retry does not choose again.
        assert (await _router_create("acme"))["cell"] == FIRST
        assert await _per_cell(conn) == {FIRST: 1, LATER: 0}
    finally:
        await conn.close()


async def _waits_on_a_row_lock(conn: Any) -> None:
    """Until a router statement locking a row FOR UPDATE waits, for at most ten seconds."""
    for _ in range(200):
        if await conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'loom-router' "
            "AND wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE%'"
        ):
            return
        await asyncio.sleep(0.05)
    raise AssertionError("no router statement waits on a row lock")


async def test_a_create_judges_a_later_cell_again_under_its_row_lock(router_db: str) -> None:
    """The create reads the later cell with room, then waits on its row lock, which a live
    place holds; the place takes the last slot and commits, and the create, judging the
    locked row again, goes to the first cell."""
    conn = await _two_cells(router_db, None, 1)
    place = await _connect(router_db)
    try:
        await conn.execute("UPDATE loom_router.cells SET placed = 1000 WHERE cell = $1", FIRST)
        tx = place.transaction()
        await tx.start()
        await place.execute("SELECT 1 FROM loom_router.cells WHERE cell = $1 FOR UPDATE", LATER)
        create = asyncio.create_task(_router_create("made"))
        await _waits_on_a_row_lock(conn)
        await place.execute(
            "UPDATE loom_router.cells SET placed = placements_max WHERE cell = $1", LATER
        )
        await tx.commit()
        assert (await create)["cell"] == FIRST
        assert await _per_cell(conn) == {FIRST: 1001, LATER: 1}
    finally:
        await place.close()
        await conn.close()


async def test_a_create_stays_on_the_first_cell_without_any_cell_or_under_an_idp(
    router_db: str,
) -> None:
    conn = await _two_cells(router_db, None, None)
    idp = json.dumps({"v": 1, "fields": {"oidc_issuer": "https://idp.example"}})
    try:
        # The later cell has the more room in every case below.
        await conn.execute("UPDATE loom_router.cells SET placed = 1000 WHERE cell = $1", FIRST)
        assert (await _router_create("before", any_cell=False))["cell"] == FIRST
        cases = [(cell, column) for cell in (LATER, FIRST) for column in ("current_fp", "next_fp")]
        for n, (cell, column) in enumerate(cases):
            await conn.execute("UPDATE loom_router.cells SET current_fp = NULL, next_fp = NULL")
            await conn.execute(
                f"UPDATE loom_router.cells SET {column} = $2::jsonb WHERE cell = $1", cell, idp
            )
            assert (await _router_create(f"idp{n}"))["cell"] == FIRST, (cell, column)
        await conn.execute("UPDATE loom_router.cells SET current_fp = NULL, next_fp = NULL")
        assert (await _router_create("open"))["cell"] == LATER
        # Closed, the first cell refuses a create that may not go elsewhere.
        await conn.execute("UPDATE loom_router.cells SET closed = true WHERE cell = $1", FIRST)
        with pytest.raises(orgs.OrgRefused) as full:
            await _router_create("closed", any_cell=False)
        assert full.value.code == "CELL_FULL"
        # A closed first cell beside a later cell still reading its feed answers
        # DIRECTORY_RECONCILING, as the later cell opens once it reconciles; a closed
        # first cell alone still reading its own answers CELL_FULL.
        rotate = "UPDATE loom_router.cells SET mutation_generation = gen_random_uuid()"
        await conn.execute(f"{rotate} WHERE cell = $1", LATER)
        with pytest.raises(orgs.OrgRefused) as mixed:
            await _router_create("mixed")
        assert mixed.value.code == "DIRECTORY_RECONCILING" and mixed.value.retry_after_s
        await _reconcile(conn, LATER)
        await conn.execute(f"{rotate} WHERE cell = $1", FIRST)
        with pytest.raises(orgs.OrgRefused) as full:
            await _router_create("alone", any_cell=False)
        assert full.value.code == "CELL_FULL"
        # Every cell still reading its feed, and nothing else refused: DIRECTORY_RECONCILING.
        await conn.execute(
            "UPDATE loom_router.cells SET closed = false, mutation_generation = gen_random_uuid()"
        )
        with pytest.raises(orgs.OrgRefused) as waiting:
            await _router_create("waiting")
        assert waiting.value.code == "DIRECTORY_RECONCILING" and waiting.value.retry_after_s
        await _reconcile(conn, FIRST)
        assert (await _router_create("waiting"))["cell"] == FIRST
    finally:
        await conn.close()


async def test_with_the_first_cell_closed_a_created_org_is_claimed_on_the_later_cell(
    first_cell: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two cells, each with its own Postgres: org.create on the first cell places the org
    on the open later cell and answers its claim URL; the first cell reissues the claim;
    the later cell's sync worker provisions the org, its copy admits the reissued claim, and
    it spends the claim at the router and reads the org's row with its own credential."""
    from server.auth import org_claims

    await _cell_row(first_cell, LATER)
    await _reconcile(first_cell, LATER)
    await org_directory_sync.sync(FIRST)
    assert (await _create("home")).cell == FIRST  # both empty: ties go to the lowest name
    await first_cell.execute("UPDATE loom_router.cells SET closed = true WHERE cell = $1", FIRST)
    made = await _create("acme", "Acme")
    assert (made.cell, made.claim_url) == (LATER, f"https://{LATER}.example.test/org/claim")
    with acting_as(principal(Role.PLATFORM_ADMIN)):
        reissued = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, reissue_owner_claim=True)
        )
    assert reissued.claim_url == made.claim_url and reissued.owner_claim_version == 2
    await org_directory_sync.sync(FIRST)
    assert await pg.fetchval("SELECT count(*) FROM loom.orgs WHERE org = 'acme'") == 0
    # The later cell: its own credential and Postgres.
    monkeypatch.setattr(settings, "cell", LATER)
    monkeypatch.setattr(settings, "cell_router_token", TOKENS[LATER])
    monkeypatch.setattr(cell, "is_first", lambda: False)
    monkeypatch.setattr(cell, "gate_reason", lambda: "")
    async with own_database() as later_dsn:
        monkeypatch.setattr(settings, "pg_dsn", later_dsn)
        monkeypatch.setattr(pg, "_expected", None)
        await pg.close_pool()
        org_registry._reset_for_tests()
        await org_directory_sync.sync(LATER)
        assert await pg.fetchval("SELECT version FROM loom.orgs WHERE org = 'acme'") == 2
        assert await pg.fetchval("SELECT 1 FROM loom.tenancy WHERE org = 'acme'") == 1
        found = await org_admins.claimable("acme")
        assert found is not None and found.admits(reissued.owner_claim)
        assert not found.admits(made.owner_claim)
        spent = await org_claims.org_directory().claimed("acme", 2, found.claim_hash or b"")
        assert spent["claimed_at"] is not None and spent["cell"] == LATER
        # remove_org_admin reads the row with the later cell's own credential (its
        # revocation cutoff, in ClickHouse, is in tests/unit/test_org_owner_claims.py).
        row = await org_claims.directory_row("acme")
        assert (row["cell"], row["version"]) == (LATER, spent["version"])
        # The first cell's org, like a missing one, is no org of this cell's: 404.
        for name in ("home", "nosuch"):
            with acting_as(principal(Role.PLATFORM_ADMIN)), pytest.raises(NotFoundError):
                await handlers.handle_update(
                    OrgUpdateInput(name=name, version=1, remove_org_admin="ann")
                )
        await pg.close_pool()


async def test_overlapping_sync_passes_keep_the_newer_version(
    first_cell: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pass A read version 1, pass B applied version 2; A commits last. With the version
    guard loom.orgs keeps version 2 and A takes no change_seq; without it, version 1."""
    await org_directory_sync.sync(FIRST)
    generation = str(await first_cell.fetchval("SELECT mutation_generation FROM loom_router.cells"))

    def _at(version: int, shown: str) -> dict[str, Any]:
        at = "2026-01-01T00:00:00+00:00"
        return org_replica.stored(
            {
                "org": "acme",
                "state": "active",
                "display_name": shown,
                "legacy_name": False,
                "origin": "admin",
                "version": version,
                "created_at": at,
                "updated_at": at,
                "owner_claim_sha256": None,
                "owner_claim_expires_at": None,
                "owner_claim_version": 0,
                "claimed_at": None,
            }
        )

    await org_replica.apply(FIRST, generation, 8, [_at(2, "Two")])
    seq = await pg.fetchval("SELECT change_seq FROM loom.orgs WHERE org = 'acme'")
    await org_replica.apply(FIRST, generation, 7, [_at(1, "One")])
    row = await pg.fetchrow("SELECT * FROM loom.orgs WHERE org = 'acme'")
    assert (row["version"], row["display_name"], row["change_seq"]) == (2, "Two", seq)
    assert await org_replica.sync_state(FIRST) == (generation, 8)
    unguarded = org_replica._UPSERT.split(" WHERE loom.orgs.version")[0]
    monkeypatch.setattr(org_replica, "_UPSERT", unguarded)
    await org_replica.apply(FIRST, generation, 7, [_at(1, "One")])
    assert await pg.fetchval("SELECT version FROM loom.orgs WHERE org = 'acme'") == 1


async def test_a_restore_reloads_and_carries_a_rewound_rename(first_cell: Any) -> None:
    await org_directory_sync.sync(FIRST)
    await _create("acme", "Acme")
    with acting_as(principal(Role.PLATFORM_ADMIN)):
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, display_name="New"))
    await org_directory_sync.sync(FIRST)
    # The restore: the directory's row is back at version 1, and every generation turns.
    await first_cell.execute(
        "UPDATE loom_router.org_directory SET display_name = 'Acme', version = 1"
    )
    await first_cell.execute("UPDATE loom_router.cells SET mutation_generation = gen_random_uuid()")
    with acting_as(principal(Role.PLATFORM_ADMIN)), pytest.raises(Exception, match="has not read"):
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, display_name="X"))
    await org_directory_sync.sync(FIRST)  # reload: the cell's version 2 is carried back
    held = await first_cell.fetchrow("SELECT display_name, version FROM loom_router.org_directory")
    assert tuple(held) == ("New", 3)
    await org_directory_sync.sync(FIRST)
    assert await pg.fetchval("SELECT version FROM loom.orgs WHERE org = 'acme'") == 3
    reconciled = await first_cell.fetchval(
        "SELECT reconciled_generation = mutation_generation FROM loom_router.cells"
    )
    assert reconciled


async def test_backfill_requires_the_registry_and_closes_on_the_cells_clock(
    first_cell: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Orgs placed before the directory get rows and loom.orgs rows; the required row is
    written once the sync applied them; the closing pass waits one fence window on the cell
    Postgres's clock, registers an org placed meanwhile and sets `backfilled_at`."""
    from server.identity.workers import org_backfill

    async def _gated() -> bool:
        return True  # the heartbeats live in ClickHouse; the unit tests cover the read

    monkeypatch.setattr(org_backfill, "_every_process_gated", _gated)
    monkeypatch.setattr(org_registry, "fence_window", lambda: 1.0)
    monkeypatch.setattr(settings, "org_registry_required", True)
    org_backfill._reset_for_tests()
    await first_cell.execute(
        "INSERT INTO loom_router.placements (org, cell) VALUES ('old', $1)", FIRST
    )
    await org_directory_sync.sync(FIRST)  # reconciles; 'old' has no row yet
    assert await org_backfill.run_pass() == "syncing"  # registered, not applied yet
    assert (await org_replica.registry_state()).required_at is None
    await org_directory_sync.sync(FIRST)
    assert await org_backfill.run_pass() == "required"
    assert await pg.fetchval("SELECT origin FROM loom.orgs WHERE org = 'old'") == "backfill"
    await first_cell.execute(
        "INSERT INTO loom_router.placements (org, cell) VALUES ('late', $1)", FIRST
    )
    assert await org_backfill.run_pass() == "waiting"
    await asyncio.sleep(1.2)
    assert await org_backfill.run_pass() == "syncing"  # 'late' registered, not applied
    await org_directory_sync.sync(FIRST)
    assert await org_backfill.run_pass() == "closed"
    state = await org_replica.registry_state()
    assert state.required_at is not None and state.backfilled_at is not None
    assert await pg.fetchval("SELECT origin FROM loom.orgs WHERE org = 'late'") == "backfill"
    assert await org_backfill.run_pass() == ""


async def test_a_claim_during_reconciled_is_never_recorded_as_read(router_db: str) -> None:
    """The cell read its feed under generation g; a claim turning it to g' holds the cell
    row while `reconciled(g)` runs and commits after its read. The write finds g' and
    records nothing: the cell reads again under g'."""
    await directory.migrate()
    conn, claim = [await _connect(router_db) for _ in range(2)]
    try:
        await _cell_row(conn, FIRST, first=True)
        read_under = str(await conn.fetchval("SELECT mutation_generation FROM loom_router.cells"))
        tx = claim.transaction()
        await tx.start()
        await claim.execute("UPDATE loom_router.cells SET mutation_generation = gen_random_uuid()")
        presented = hashlib.sha256(TOKENS[FIRST].encode()).hexdigest()
        posted = asyncio.create_task(orgs.reconciled(FIRST, presented, read_under))
        for _ in range(100):  # until the write waits on the claim's row lock
            if await conn.fetchval(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'transactionid' AND NOT granted"
            ):
                break
            await asyncio.sleep(0.05)
        await tx.commit()
        assert await posted is False
        row = await conn.fetchrow(
            "SELECT reconciled_generation, mutation_generation FROM loom_router.cells"
        )
        assert (
            row["reconciled_generation"] is None and str(row["mutation_generation"]) != read_under
        )
    finally:
        await conn.close()
        await claim.close()


async def test_an_owner_claim_is_spent_once_and_copied_to_the_cell(first_cell: Any) -> None:
    from server.auth import org_claims

    await org_directory_sync.sync(FIRST)
    made = await _create("acme", "Acme")
    await org_directory_sync.sync(FIRST)
    row = await pg.fetchrow("SELECT * FROM loom.orgs WHERE org = 'acme'")
    held = await first_cell.fetchrow("SELECT * FROM loom_router.org_directory WHERE org = 'acme'")
    for k in ("owner_claim_sha256", "owner_claim_expires_at", "owner_claim_version", "claimed_at"):
        assert row[k] == held[k], k
    assert bytes(row["owner_claim_sha256"]) == org_admins.stored_hash(made.owner_claim, "acme")
    found = await org_admins.claimable("acme")
    assert found is not None and found.admits(made.owner_claim)
    # Two redeems at once: the router's compare-and-set lets one through.
    body = {
        "org": "acme",
        "owner_claim_version": 1,
        "owner_claim_sha256": org_admins.stored_hash(made.owner_claim, "acme").hex(),
    }
    spends = await asyncio.gather(
        *(
            org_claims.ask_directory("acme", "org claim", "POST", "/claimed", json=body)
            for _ in "ab"
        ),
        return_exceptions=True,
    )
    assert sorted(type(s).__name__ for s in spends) == ["OwnerClaimSpentError", "dict"]
    await org_directory_sync.sync(FIRST)
    found = await org_admins.claimable("acme")
    assert found is not None and found.claimed_at is not None and found.claim_hash is None
    assert not found.admits(made.owner_claim)  # a later apply keeps it spent
    with pytest.raises(OwnerClaimSpentError):
        await org_claims.ask_directory("acme", "org claim", "POST", "/claimed", json=body)
    # A reissue on a claimed org leaves it unclaimed with a new claim; the old one is dead.
    version = (await org_claims.directory_row("acme"))["version"]
    with acting_as(principal(Role.PLATFORM_ADMIN)):
        reissued = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=version, reissue_owner_claim=True)
        )
    assert reissued.owner_claim_version == 2 and reissued.claimed_at is None
    await org_directory_sync.sync(FIRST)
    found = await org_admins.claimable("acme")
    assert found is not None and found.admits(reissued.owner_claim)
    assert not found.admits(made.owner_claim)


async def test_unclaimed_before_lists_only_created_orgs_whose_claim_expired(
    first_cell: Any,
) -> None:
    await org_directory_sync.sync(FIRST)
    await _create("stale")
    await _create("fresh")
    await first_cell.execute(
        "INSERT INTO loom_router.placements (org, cell) VALUES ('old', $1)", FIRST
    )
    await first_cell.execute(
        "INSERT INTO loom_router.org_directory (org, state, display_name, origin, version) "
        "VALUES ('old', 'active', 'old', 'backfill', 1)"
    )
    await first_cell.execute(
        "UPDATE loom_router.org_directory SET owner_claim_expires_at = now() - interval '1 day' "
        "WHERE org = 'stale'"
    )
    with acting_as(principal(Role.PLATFORM_ADMIN)):
        listed = await handlers.handle_list(
            OrgListInput(unclaimed_before="2999-01-01T00:00:00+00:00")
        )
        assert [o.name for o in listed.orgs] == ["fresh", "stale"]
        now = (await first_cell.fetchval("SELECT now()")).isoformat()
        listed = await handlers.handle_list(OrgListInput(unclaimed_before=now))
    assert [o.name for o in listed.orgs] == ["stale"]


async def test_a_restore_that_rewound_a_redeem_carries_the_claimed_row_back(
    first_cell: Any,
) -> None:
    from server.auth import org_claims

    await org_directory_sync.sync(FIRST)
    made = await _create("acme")
    digest = org_admins.stored_hash(made.owner_claim, "acme")
    body = {"org": "acme", "owner_claim_version": 1, "owner_claim_sha256": digest.hex()}
    await org_claims.ask_directory("acme", "org claim", "POST", "/claimed", json=body)
    await org_directory_sync.sync(FIRST)
    # The restore puts the unspent claim back at version 1 and turns every generation.
    await first_cell.execute(
        "UPDATE loom_router.org_directory SET claimed_at = NULL, owner_claim_sha256 = $1, "
        "owner_claim_expires_at = now() + interval '1 hour', version = 1",
        digest,
    )
    await first_cell.execute("UPDATE loom_router.cells SET mutation_generation = gen_random_uuid()")
    with pytest.raises(Exception, match="has not read"):
        await org_claims.ask_directory("acme", "org claim", "POST", "/claimed", json=body)
    await org_directory_sync.sync(FIRST)
    held = await first_cell.fetchrow("SELECT * FROM loom_router.org_directory")
    assert held["claimed_at"] is not None and held["owner_claim_sha256"] is None
    assert held["version"] == 3


async def test_org_admin_rows_grant_revoke_and_grant_again(first_cell: Any) -> None:
    await pg.execute("INSERT INTO loom.tenancy (org) VALUES ('acme') ON CONFLICT DO NOTHING")
    assert not await org_admins.is_admin("acme", "ann")
    await org_admins.grant("acme", "ann")
    assert await org_admins.is_admin("acme", "ann")
    assert not await org_admins.is_admin("other", "ann")
    revoked_at = await org_admins.revoke("acme", "ann")
    assert revoked_at is not None
    assert await org_admins.revoke("acme", "ann") == revoked_at  # a repeat keeps the time
    assert await org_admins.revoke("acme", "bob") is None
    row = await pg.fetchrow("SELECT * FROM loom.org_admins WHERE org = 'acme'")
    assert row["subject"] == "ann" and row["revoked_at"] == revoked_at  # kept, revoked
    await org_admins.grant("acme", "ann")
    assert await org_admins.is_admin("acme", "ann")


async def test_a_role_read_after_a_postgres_removal_mints_a_writer_and_takes_no_lease(
    first_cell: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A code exchange after a removal: its mint reads the primary's row again."""
    from server.auth import login
    from server.core import leases

    def _no_lease(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a cell's admin writes take no lease")

    monkeypatch.setattr(leases, "holding", _no_lease)
    await pg.execute("INSERT INTO loom.tenancy (org) VALUES ('acme') ON CONFLICT DO NOTHING")
    await org_admins.grant("acme", "ann")
    assert (await login.roles_at_issue("ann", "acme", ["org_admin"]))[0] == ["org_admin"]
    await org_admins.revoke("acme", "ann")
    assert (await login.roles_at_issue("ann", "acme", ["org_admin"]))[0] == ["writer"]


async def test_jit_walks_past_a_name_holding_a_live_postgres_admin_row(
    first_cell: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import jit

    async def no_account(org: str, namespace: str) -> None:
        return None  # the registry, in ClickHouse, holds no account under any name

    async def holds_nothing(org: str, namespace: str) -> bool:
        return False  # nor any data or grant under any name

    monkeypatch.setattr(jit, "registry_row", no_account)
    monkeypatch.setattr(jit, "holds_state", holds_nothing)
    base = jit.account_name("ann@x.com")
    await pg.execute("INSERT INTO loom.tenancy (org) VALUES ('acme') ON CONFLICT DO NOTHING")
    await org_admins.grant("acme", base)
    assert await jit.free_name("acme", "ann@x.com", base) == (jit.Name.FREE, f"{base}-2")
    await org_admins.revoke("acme", base)
    assert await jit.free_name("acme", "ann@x.com", base) == (jit.Name.FREE, base)


async def test_a_reissue_names_the_claim_version_it_is_not(first_cell: Any) -> None:
    from server.auth import org_claims

    await org_directory_sync.sync(FIRST)
    await _create("acme")
    body = {
        "name": "acme",
        "version": 1,
        "actor": "admin",
        "owner_claim_sha256": "00" * 32,
        "owner_claim_version": 3,
        "owner_claim_ttl_s": 3600,
    }
    with pytest.raises(PreconditionFailedError, match="claim version 1, so a reissue is claim"):
        await org_claims.ask_directory("acme", "org update", "POST", "/update", json=body)


async def test_a_carry_from_a_cell_before_owner_claims_keeps_the_spend(first_cell: Any) -> None:
    """A cell of the build before owner claims posts no claim columns: the carry keeps the
    directory's claimed_at and claim version and drops a live claim, which the restore may
    have rewound."""
    from server.router import org_routes

    await org_directory_sync.sync(FIRST)
    await _create("acme")
    await first_cell.execute(
        "UPDATE loom_router.org_directory SET claimed_at = now() - interval '1 hour'"
    )
    body = {"org": "acme", "version": 5, "display_name": "Acme", "legacy_name": False}
    row = org_routes._carried({**body, "origin": "admin"})
    assert row is not None
    credential = hashlib.sha256(TOKENS[FIRST].encode()).hexdigest()
    answer = await orgs.carry(FIRST, credential, row.pop("org"), row)
    assert answer["version"] == 6 and answer["display_name"] == "Acme"
    held = await first_cell.fetchrow("SELECT * FROM loom_router.org_directory")
    assert held["claimed_at"] is not None and held["owner_claim_version"] == 1
    assert held["owner_claim_sha256"] is None and held["owner_claim_expires_at"] is None


async def test_a_carry_with_the_claim_columns_writes_them_and_keeps_a_recorded_redeem(
    first_cell: Any,
) -> None:
    from server.router import org_routes

    await org_directory_sync.sync(FIRST)
    await _create("acme")
    credential = hashlib.sha256(TOKENS[FIRST].encode()).hexdigest()
    expires = (await first_cell.fetchval("SELECT now() + interval '1 hour'")).isoformat()
    claim = {"owner_claim_sha256": "ab" * 32, "owner_claim_expires_at": expires}
    body = {"org": "acme", "display_name": "Acme", "legacy_name": False, "origin": "admin"}
    row = org_routes._carried(
        {**body, **claim, "version": 5, "owner_claim_version": 2, "claimed_at": None}
    )
    assert row is not None
    await orgs.carry(FIRST, credential, row.pop("org"), row)
    held = await first_cell.fetchrow("SELECT * FROM loom_router.org_directory")
    assert (held["version"], held["owner_claim_version"]) == (6, 2)
    assert bytes(held["owner_claim_sha256"]) == bytes.fromhex("ab" * 32)
    assert held["claimed_at"] is None
    # A redeem the directory recorded stays, whatever the copy says.
    await first_cell.execute("UPDATE loom_router.org_directory SET claimed_at = now()")
    row = org_routes._carried(
        {**body, **claim, "version": 7, "owner_claim_version": 2, "claimed_at": None}
    )
    assert row is not None
    await orgs.carry(FIRST, credential, row.pop("org"), row)
    held = await first_cell.fetchrow("SELECT * FROM loom_router.org_directory")
    assert held["version"] == 8 and held["claimed_at"] is not None
    # A copy at a later claim version holds a reissue, unclaimed: its claim stays live.
    row = org_routes._carried(
        {**body, **claim, "version": 9, "owner_claim_version": 3, "claimed_at": None}
    )
    assert row is not None
    await orgs.carry(FIRST, credential, row.pop("org"), row)
    held = await first_cell.fetchrow("SELECT * FROM loom_router.org_directory")
    assert (held["version"], held["owner_claim_version"]) == (10, 3)
    assert held["claimed_at"] is None


async def test_a_suspension_reaches_the_cells_gate_and_a_reactivation_clears_it(
    first_cell: Any,
) -> None:
    from server.auth import tenancy
    from server.core.errors import OrgSuspendedError

    await org_directory_sync.sync(FIRST)
    await _create("acme")
    with acting_as(principal(Role.PLATFORM_ADMIN, org="ops")):
        held = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, state="suspended")
        )
        assert (held.state, held.version) == ("suspended", 2) and held.suspended_at
        # A repeated suspension keeps the first time; a rename keeps the state.
        again = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=2, state="suspended")
        )
        assert again.suspended_at == held.suspended_at
        renamed = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=3, display_name="Acme")
        )
        assert renamed.state == "suspended" and renamed.suspended_at == held.suspended_at
        listed = await handlers.handle_list(OrgListInput(state="suspended"))
        assert [o.name for o in listed.orgs] == ["acme"]
    await org_directory_sync.sync(FIRST)
    assert await pg.fetchval("SELECT state FROM loom.orgs WHERE org = 'acme'") == "suspended"
    with pytest.raises(OrgSuspendedError):
        await tenancy.ensure_held("acme", None)
    assert await org_registry.work_refused() == ["acme"]
    with acting_as(principal(Role.PLATFORM_ADMIN, org="ops")):
        back = await handlers.handle_update(OrgUpdateInput(name="acme", version=4, state="active"))
    assert (back.state, back.suspended_at) == ("active", None)
    await org_directory_sync.sync(FIRST)
    await tenancy.ensure_held("acme", None)
    audit = await first_cell.fetch(
        "SELECT detail FROM loom_router.audit WHERE action = 'org_update' ORDER BY id"
    )
    states = [json.loads(a["detail"]).get("state") for a in audit]
    assert states == ["suspended", "suspended", None, "active"]


async def test_only_an_active_or_suspended_org_changes(first_cell: Any) -> None:
    await org_directory_sync.sync(FIRST)
    await _create("acme")
    await first_cell.execute("UPDATE loom_router.org_directory SET state = 'deleting'")
    with (
        acting_as(principal(Role.PLATFORM_ADMIN, org="ops")),
        pytest.raises(PreconditionFailedError),
    ):
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, display_name="X"))
    row = await first_cell.fetchrow("SELECT state, version FROM loom_router.org_directory")
    assert tuple(row) == ("deleting", 1)


async def test_a_restore_that_rewound_a_suspension_carries_it_back(first_cell: Any) -> None:
    await org_directory_sync.sync(FIRST)
    await _create("acme")
    with acting_as(principal(Role.PLATFORM_ADMIN, org="ops")):
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, state="suspended"))
    await org_directory_sync.sync(FIRST)
    # The restore: the directory's row is back at version 1, active, and every generation
    # turns.
    await first_cell.execute(
        "UPDATE loom_router.org_directory SET state = 'active', suspended_at = NULL, version = 1"
    )
    await first_cell.execute("UPDATE loom_router.cells SET mutation_generation = gen_random_uuid()")
    await org_directory_sync.sync(FIRST)  # reload: the cell's suspended version 2 is carried
    held = await first_cell.fetchrow(
        "SELECT state, suspended_at, version FROM loom_router.org_directory"
    )
    assert (held["state"], held["version"]) == ("suspended", 3) and held["suspended_at"]
    await org_directory_sync.sync(FIRST)
    assert await pg.fetchval("SELECT state FROM loom.orgs WHERE org = 'acme'") == "suspended"


async def _seed(org: str, *, counters: int, audit: dict[str, Any] | None = None) -> None:
    """Rows of `org` in five of the cell's batch tables: one revision whose delivery owes
    its audit row (`audit`, else one naming only its hash), `counters` usage counters, the
    16 shards of its memories count, a write stamp and an idempotency fence."""
    audit_sql = "coalesce($2::jsonb, jsonb_build_object('row_hash', $1 || '-1'))"
    committed_at = await pg.fetchval("SELECT now()")
    await pg.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) VALUES ($1, 'ns', 1, '-', "
        f"gen_random_uuid(), 1, 'h', 'a', 'direct', '{{}}'::jsonb, {audit_sql})",
        org,
        audit,
    )
    # The journal row the delivery points at, which holds the audit row it owes.
    await pg.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        "payload) VALUES ($1, 'ns', 1, $3, '-', '', '', '', gen_random_uuid(), 1, 'h', 'a', "
        f"'direct', jsonb_build_object('row', '{{}}'::jsonb, 'audit', {audit_sql}))",
        org,
        audit,
        committed_at,
    )
    await pg.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        "committed_at) VALUES ($1, 'ns', 1, 4, now() - interval '1 second', $2)",
        org,
        committed_at,
    )
    await pg.execute(
        "INSERT INTO loom.memory_usage_counters (org, namespace, memory_id, evidence_count, "
        "recall_count) SELECT $1, 'ns', gen_random_uuid(), 1, 1 FROM generate_series(1, $2)",
        org,
        counters,
    )
    await pg.execute(
        "INSERT INTO loom.namespace_write_stamps (org, namespace, stamp) VALUES ($1, 'ns', now())",
        org,
    )
    await pg.execute(
        "INSERT INTO loom.org_usage_counts (org, unit, shard, n) "
        "SELECT $1, 'memories', s, 1 FROM generate_series(0, 15) s",
        org,
    )
    await pg.execute("INSERT INTO loom.idempotency_fences (org, fenced_at) VALUES ($1, now())", org)


async def test_a_deletion_retires_the_name_erases_the_cells_rows_and_frees_the_slot(
    first_cell: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import tenancy
    from server.core.errors import (
        OrgDeleteGraceError,
        OrgNameRetiredError,
        OrgNotFoundError,
        OrgNotSuspendedError,
        OrgRegistryRequiredError,
        OrgSuspendedError,
        ValidationError,
    )
    from server.erasure.app import org_delete
    from server.erasure.store import org_deletions, org_scope
    from server.identity.api.models_org import OrgDeleteInput

    await org_directory_sync.sync(FIRST)
    await _create("acme")
    await _create("other")
    admin = principal(Role.PLATFORM_ADMIN, org="ops")
    with acting_as(admin):
        with pytest.raises(OrgRegistryRequiredError):
            await handlers.handle_delete(OrgDeleteInput(name="acme", immediate=True, reason="x"))
        await pg.execute(
            "INSERT INTO loom.org_registry_state (id, required_at) VALUES (true, now())"
        )
        with pytest.raises(OrgNotSuspendedError):
            await handlers.handle_delete(OrgDeleteInput(name="acme"))
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, state="suspended"))
        with pytest.raises(OrgDeleteGraceError) as grace:
            await handlers.handle_delete(OrgDeleteInput(name="acme"))
        assert grace.value.extra["deletable_at"]
        with pytest.raises(ValidationError):
            await handlers.handle_delete(OrgDeleteInput(name="acme", immediate=True))
        made = await handlers.handle_delete(
            OrgDeleteInput(name="acme", immediate=True, reason="the owner asked")
        )
        assert (made.state, made.version) == ("deleting", 3) and made.deleting_at
        again = await handlers.handle_delete(OrgDeleteInput(name="acme"))
        assert (again.state, again.version) == ("deleting", 3)
        with pytest.raises(PreconditionFailedError):
            await handlers.handle_update(OrgUpdateInput(name="acme", version=3, state="active"))
        with pytest.raises(OrgNameRetiredError):
            await _create("acme")
    await org_directory_sync.sync(FIRST)
    assert await pg.fetchval("SELECT state FROM loom.orgs WHERE org = 'acme'") == "deleting"
    with pytest.raises(OrgSuspendedError):
        await tenancy.ensure_held("acme", None)
    assert await org_registry.work_refused() == ["acme"]

    # The job's Postgres step, in batches of 100: acme's rows go, other's stay; the
    # revision's owed audit row moves to the outbox.
    for org, n in (("acme", 150), ("other", 3)):
        await _seed(org, counters=n)
    monkeypatch.setattr(settings, "org_delete_batch_rows", 100)
    assert await org_deletions.open_deletions() == (["acme"], [], [])
    record = await org_deletions.start("acme", 0.0)
    assert record.step == org_deletions.WAIT
    record.step = org_deletions.PG_BATCHES
    await org_delete._pg_batches(org_delete._Pass([record], 60, await org_deletions.clock()))
    assert (record.step, record.cursor) == (org_deletions.ERASE, None)
    assert record.quiet_at is not None
    assert await org_scope.pg_counts("acme") == {"pg:loom.audit_outbox": 1}
    # A parked row no longer holds the erase step; the count still names it.
    assert await org_scope.outbox_pending("acme") == 1
    await pg.execute("UPDATE loom.audit_outbox SET due_at = 'infinity' WHERE org = 'acme'")
    assert await org_scope.outbox_pending("acme") == 0
    assert await org_scope.pg_counts("acme") == {"pg:loom.audit_outbox": 1}
    other = await org_scope.pg_counts("other")
    assert other["pg:loom.memory_usage_counters"] == 3 and "pg:loom.audit_outbox" not in other
    assert other["pg:loom.org_usage_counts"] == 16
    saved = await pg.fetchrow("SELECT step, cursor FROM loom.org_deletions WHERE org = 'acme'")
    assert (saved["step"], saved["cursor"]) == (org_deletions.ERASE, None)

    # The close: the router moves acme to deleted, frees its slot and keeps its name.
    emitted: list[str] = []

    async def _emit(action: str, **_: Any) -> None:
        emitted.append(action)

    monkeypatch.setattr(org_delete.audit, "emit", _emit)
    placed = await first_cell.fetchval(
        "SELECT placed FROM loom_router.cells WHERE cell = $1", FIRST
    )
    record.step, record.quiet_at = org_deletions.CLOSE, None  # the count found none
    await org_delete._close(org_delete._Pass([record], 60, await org_deletions.clock()))
    assert record.step == org_deletions.DONE and emitted == ["org.deleted"]
    row = await first_cell.fetchrow(
        "SELECT state, display_name, request_hash, deleted_at FROM loom_router.org_directory "
        "WHERE org = 'acme'"
    )
    assert (row["state"], row["display_name"], row["request_hash"]) == ("deleted", "", None)
    assert row["deleted_at"] is not None
    assert (
        await first_cell.fetchval("SELECT placed FROM loom_router.cells WHERE cell = $1", FIRST)
        == placed - 1
    )
    # A second post answers the row as it is and frees nothing more.
    record.step = org_deletions.CLOSE
    await org_delete._close(org_delete._Pass([record], 60, await org_deletions.clock()))
    assert (
        await first_cell.fetchval("SELECT placed FROM loom_router.cells WHERE cell = $1", FIRST)
        == placed - 1
    )
    await org_directory_sync.sync(FIRST)
    with pytest.raises(OrgNotFoundError):
        await tenancy.ensure_held("acme", None)
    with pytest.raises(OrgNameRetiredError):
        await _create("acme")
    audit = await first_cell.fetch(
        "SELECT action, detail FROM loom_router.audit WHERE action LIKE 'org_delete%' ORDER BY id"
    )
    assert [a["action"] for a in audit] == ["org_delete", "org_deleted"]
    assert json.loads(audit[0]["detail"]) == {
        "org": "acme",
        "immediate": True,
        "reason": "the owner asked",
    }


async def test_the_job_publishes_the_orgs_outbox_and_erases_it_from_both_stores(
    first_cell: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One deletion driven by org_delete.run() on this cell's Postgres and on ClickHouse
    (LOOM_CH_HOST), with no stop wait and no insert bound: the batches move the revision's
    owed audit row to the outbox, the job publishes it to `loom.audit_log` for the org,
    erases the org's ClickHouse rows, counts none and closes."""
    from server.core.ch import get_client, sequential_reads
    from server.erasure.app import org_delete
    from server.erasure.store import org_scope
    from server.identity.api.models_org import OrgDeleteInput
    from server.memory.store.pg_memory import encode_audit
    from server.observability.audit import audit_row
    from tests.integration._resources import unique_org

    ch = get_client()
    await ch.connect()
    org = unique_org("gone")
    try:
        await org_directory_sync.sync(FIRST)
        await _create(org)
        await pg.execute(
            "INSERT INTO loom.org_registry_state (id, required_at) VALUES (true, now())"
        )
        with acting_as(principal(Role.PLATFORM_ADMIN, org="ops")):
            await handlers.handle_update(OrgUpdateInput(name=org, version=1, state="suspended"))
            await handlers.handle_delete(OrgDeleteInput(name=org, immediate=True, reason="x"))
        await org_directory_sync.sync(FIRST)
        owed = audit_row("memory.revision", org, "ns", "a", {"memory_key": "k"})
        await _seed(org, counters=3, audit=encode_audit(owed))
        await ch.insert("loom.namespace_visits", [{"org": org, "namespace": "ns", "subject": "s"}])

        async def _no_deadline() -> float:
            return 0.0

        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(org_delete, "stop_bound_s", _no_deadline)
        monkeypatch.setattr(pg, "insert_bound_s", lambda: 0.0)
        monkeypatch.setattr(settings, "ch_timeout_write_s", 0)
        monkeypatch.setattr(settings, "jwt_revocation_max_stale_seconds", 0)
        steps = []
        for _ in range(6):
            await org_delete.run(300)
            steps.append(
                await pg.fetchval("SELECT step FROM loom.org_deletions WHERE org = $1", org)
            )
            if steps[-1] == "done":
                break
        assert steps[-1] == "done", steps
        assert await org_scope.pg_counts(org) == {}
        with sequential_reads():
            published = await ch.query_all(
                "SELECT org, event_type FROM loom.audit_log WHERE row_hash = {h:String}",
                params={"h": owed["row_hash"]},
            )
            visits = await ch.query_all(
                "SELECT count() AS n FROM loom.namespace_visits WHERE org = {org:String}",
                params={"org": org},
            )
        assert [(r["org"], r["event_type"]) for r in published] == [(org, "memory.revision")]
        assert visits[0]["n"] == 0
        assert await pg.fetchval("SELECT state FROM loom.orgs WHERE org = $1", org) == "deleting"
        await org_directory_sync.sync(FIRST)
        assert await pg.fetchval("SELECT state FROM loom.orgs WHERE org = $1", org) == "deleted"
    finally:
        await ch.disconnect()


async def test_the_deletion_of_an_org_made_active_again_is_cancelled(first_cell: Any) -> None:
    """A deleting org a build before this one made active again after a rollback: its open
    record is listed to cancel, and a later deletion starts a new record."""
    from server.erasure.store import org_deletions
    from server.identity.api.models_org import OrgDeleteInput

    await org_directory_sync.sync(FIRST)
    await _create("acme")
    await pg.execute("INSERT INTO loom.org_registry_state (id, required_at) VALUES (true, now())")
    with acting_as(principal(Role.PLATFORM_ADMIN, org="ops")):
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, state="suspended"))
        await handlers.handle_delete(OrgDeleteInput(name="acme", immediate=True, reason="x"))
    await org_directory_sync.sync(FIRST)
    first = await org_deletions.start("acme", 0.0)
    await pg.execute("UPDATE loom.orgs SET state = 'active' WHERE org = 'acme'")
    new, open_, reactivated = await org_deletions.open_deletions()
    assert (new, open_, [r.org for r in reactivated]) == ([], [], ["acme"])
    first.step, first.completed_at = org_deletions.CANCELLED, await org_deletions.clock()
    await org_deletions.save(first)
    assert not await org_deletions.reopen("acme", org_deletions.ERASE)
    await pg.execute("UPDATE loom.orgs SET state = 'deleting' WHERE org = 'acme'")
    assert await org_deletions.open_deletions() == (["acme"], [], [])
    second = await org_deletions.start("acme", 7.0)
    assert (second.step, second.d_s, second.completed_at) == (org_deletions.WAIT, 7.0, None)
    assert second.stop_from > first.stop_from
    # Any other record is kept as it is.
    assert (await org_deletions.start("acme", 9.0)).d_s == 7.0


async def test_a_restore_that_rewound_a_deletion_carries_it_back(first_cell: Any) -> None:
    from server.erasure.app import org_delete
    from server.erasure.store import org_deletions
    from server.identity.api.models_org import OrgDeleteInput

    await org_directory_sync.sync(FIRST)
    await _create("acme")
    await pg.execute("INSERT INTO loom.org_registry_state (id, required_at) VALUES (true, now())")
    with acting_as(principal(Role.PLATFORM_ADMIN, org="ops")):
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, state="suspended"))
        await handlers.handle_delete(OrgDeleteInput(name="acme", immediate=True, reason="x"))
    record = await org_deletions.start("acme", 0.0)
    record.step = org_deletions.CLOSE
    await org_delete._close(org_delete._Pass([record], 60, await org_deletions.clock()))
    await org_directory_sync.sync(FIRST)
    assert await pg.fetchval("SELECT state FROM loom.orgs WHERE org = 'acme'") == "deleted"
    placed = await first_cell.fetchval(
        "SELECT placed FROM loom_router.cells WHERE cell = $1", FIRST
    )
    # The restore: the directory's row is back at version 2, suspended, with the slot it
    # held, and every generation turns.
    await first_cell.execute(
        "UPDATE loom_router.org_directory SET state = 'suspended', display_name = 'acme', "
        "deleting_at = NULL, deleted_at = NULL, version = 2"
    )
    await first_cell.execute(
        "UPDATE loom_router.cells SET placed = placed + 1, mutation_generation = gen_random_uuid()"
    )
    await org_directory_sync.sync(FIRST)  # reload: the cell's deleted version 4 is carried
    row = await first_cell.fetchrow(
        "SELECT state, display_name, version, deleting_at, deleted_at, suspended_at "
        "FROM loom_router.org_directory"
    )
    assert (row["state"], row["display_name"], row["version"]) == ("deleted", "", 5)
    assert row["deleting_at"] and row["deleted_at"] and row["suspended_at"]
    assert (
        await first_cell.fetchval("SELECT placed FROM loom_router.cells WHERE cell = $1", FIRST)
        == placed
    )
    # A second carry finds nothing newer, and a deleted row takes no other state.
    await org_directory_sync.sync(FIRST)
    assert (
        await first_cell.fetchval("SELECT placed FROM loom_router.cells WHERE cell = $1", FIRST)
        == placed
    )
