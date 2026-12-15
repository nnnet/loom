"""Token revocations and OAuth state under the Postgres authority, on a real Postgres
(LOOM_PG_DSN) and ClickHouse (LOOM_CH_HOST), each test in a Postgres database of its own:
the upgrade's copy moves every live revocation, owed revocation, client and refresh grant,
keeps a subject that holds a NUL, stops the boot when a page did not land and drops
ClickHouse's refresh grants; a revocation written in Postgres is seen by another process's
next refresh and at once by `revoked_outright`; an outage past the max stale refuses every
bearer and a refresh recovers; registration is bounded per address and deployment-wide;
the sweeps and the reads use their indexes; and ClickHouse is sent no statement on either
table (`server/auth/pg_revocation.py`, `server/auth/pg_oauth_store.py`)."""

from __future__ import annotations

import contextlib
import os
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.auth import (
    attempts,
    jwt,
    oauth,
    oauth_store,
    pg_oauth_store,
    pg_retention_sweep,
    revocation,
)
from server.cli import instance_export
from server.core import pg, pg_copy
from server.core.ch import query_tag
from server.erasure.store import org_scope
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import ch_client_from_env, unique_org
from tests.unit.clickhouse_local import ddl
from tests.unit.oauth_store_fake import oauth_app

pytestmark = pytest.mark.asyncio

DAY = 86400


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch, ch: Any) -> AsyncIterator[Any]:
    """The server's pool on a migrated database of the test's own, a connection to it, and
    this process's revocation snapshot and attempt blocks put back afterwards."""
    import asyncpg

    for name, empty in (
        ("_revoked_jtis", frozenset()),
        ("_revoked_folded", frozenset()),
        ("_revoked_before", {}),
        ("_cut_off", {}),
        ("_recent", []),
        ("_loaded", False),
        ("_loaded_at", 0.0),
    ):
        monkeypatch.setattr(revocation, name, empty)

    @contextlib.asynccontextmanager
    async def unserialized(subject: str) -> AsyncIterator[None]:
        yield

    # The subject lease is the leases module's; these tests write one subject at a time.
    monkeypatch.setattr(revocation, "subject_change", unserialized)
    monkeypatch.setattr(attempts, "_blocks", {})
    monkeypatch.setattr(attempts, "_refused_at", {})
    attempts._known_over.clear()
    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        conn = await asyncpg.connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()


def _forget_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    """This process as another one that has not read the revocations yet."""
    for name, empty in (
        ("_revoked_jtis", frozenset()),
        ("_revoked_folded", frozenset()),
        ("_revoked_before", {}),
        ("_cut_off", {}),
        ("_recent", []),
        ("_loaded", False),
    ):
        monkeypatch.setattr(revocation, name, empty)


async def _logged(tag: str) -> list[str]:
    """The ClickHouse statements this process sent under `tag`."""
    client = ch_client_from_env()
    try:
        client.command("SYSTEM FLUSH LOGS query_log")
        rows = client.query(
            "SELECT query FROM system.query_log WHERE type = 'QueryFinish' "
            "AND event_date >= yesterday() AND position(log_comment, {tag:String}) > 0",
            parameters={"tag": tag},
        ).result_rows
    finally:
        client.close()
    return [str(q) for (q,) in rows]


async def _plan(admin: Any, sql: str, *args: Any) -> str:
    rows = await admin.fetch("EXPLAIN " + sql, *args)
    return "\n".join(r[0] for r in rows)


def _grant(org: str, family: str, *, exp: int | None = None) -> oauth_store.Grant:
    return {
        "client_id": "loom-cli",
        "redirect_uri": "",
        "code_challenge": "",
        "subject": f"{family}@example.com",
        "org": org,
        "namespaces": ["docs", "team"],
        "roles": ["writer"],
        "exp": exp if exp is not None else int(time.time()) + 20 * DAY,
        "family": family,
        "generation": 3,
        "verified_email": f"{family}@example.com",
        "upstream_refresh": "idp-refresh-token",
        "connection_id": "conn-1",
        "connection_issuer": "https://idp.example",
    }


# -- the copy at the upgrade's boot --------------------------------------------------------


async def test_the_copy_moves_every_live_revocation_and_each_still_refuses(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_copy, "PAGE_ROWS", 2)
    u = uuid.uuid4().hex[:8]
    org = unique_org("rev-copy")
    scim_subject = f"Bob-{u}\x00x@example.com"
    cut = f"carol-{u}\x00"
    admin_key = revocation.org_admin_key(org, f"dave-{u}")
    cutoff_at = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=1)
    # Written before the upgrade, under ClickHouse-only.
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    await revocation.scim_revoke(
        scim_subject, reason="deactivated", revoked_by="scim", reread=False
    )
    await revocation.record_cutoff(cut, issued_before=cutoff_at, reason="r", revoked_by="cli")
    await revocation.record_cutoff(admin_key, issued_before=cutoff_at, reason="", revoked_by="")
    await revocation.revoke(f"tok-{u}", expires_at=datetime.now(UTC) + timedelta(hours=1))
    await ch.insert(
        "loom.revoked_tokens",
        [
            {
                "jti": f"lapsed-{u}",
                "revoked_at": datetime.now(UTC) - timedelta(days=2),
                "expires_at": datetime.now(UTC) - timedelta(days=1),
                "reason": "",
                "revoked_by": "",
                "issued_before": None,
                "version": 1,
            }
        ],
        settings={"async_insert": 0},
    )
    keys = [
        revocation.SCIM_PREFIX + scim_subject,
        revocation.CUTOFF_PREFIX + cut,
        revocation.CUTOFF_PREFIX + admin_key,
        f"tok-{u}",
    ]
    before = {k: await revocation.stored(k) for k in keys}
    assert all(before.values())

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    assert await pg_copy.copy_at_boot(ch, [revocation.COPY]) >= len(keys)
    for key in keys:
        after = await revocation.stored(key)
        assert after is not None, key
        for field in ("jti", "reason", "revoked_by", "issued_before", "expires_at"):
            assert after[field] == before[key][field], (key, field)
    assert revocation.never_lapses(await revocation.stored(keys[0]))  # type: ignore[arg-type]
    assert await revocation.stored(f"lapsed-{u}") is None
    stored = await admin.fetchval(
        "SELECT key FROM loom.revoked_tokens WHERE kind = 'scim' AND key = $1",
        pg.escape_text(scim_subject),
    )
    assert stored == f"Bob-{u}\x010x@example.com"

    await revocation.refresh()
    assert revocation.is_revoked(scim_subject)
    assert revocation.revoked_outright_any_case(scim_subject.lower())
    iat = int(cutoff_at.timestamp())
    assert revocation.is_revoked(cut, issued_at=iat - 1)
    assert not revocation.is_revoked(cut, issued_at=iat)
    assert revocation.is_revoked(f"tok-{u}")
    # `loom instance export` finds it case-folded.
    found = await instance_export.revoked_among(ch, [scim_subject.lower()])
    assert found == [{"subject": scim_subject.lower(), "reason": "deactivated"}]
    assert await pg_copy.copy_at_boot(ch, [revocation.COPY]) == 0


async def test_a_page_that_did_not_land_stops_the_boot(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    u = uuid.uuid4().hex[:8]
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    await revocation.revoke(f"lost-{u}", expires_at=datetime.now(UTC) + timedelta(hours=1))
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    # Postgres drops the one row, as a lost write would.
    await admin.execute(
        "CREATE FUNCTION loom.lose_one() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
        f"IF NEW.key = 'lost-{u}' THEN RETURN NULL; END IF; RETURN NEW; END $$"
    )
    await admin.execute(
        "CREATE TRIGGER lose_one BEFORE INSERT ON loom.revoked_tokens "
        "FOR EACH ROW EXECUTE FUNCTION loom.lose_one()"
    )
    with pytest.raises(RuntimeError, match="the boot stops so that none is lost"):
        await pg_copy.copy_at_boot(ch, [revocation.COPY])
    with pytest.raises(pg_copy.CopyPending):
        await pg_copy.require_copied(revocation.COPY.name)
    assert await revocation.copy_pending() is not None


async def test_the_oauth_state_copy_keeps_live_rows_and_drops_the_grants_partition(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_copy, "PAGE_ROWS", 2)
    u = uuid.uuid4().hex[:8]
    org = unique_org("oauth-copy")
    store = oauth_store.ClickHouseStore()
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    await store.save_client(f"loom-{u}", ["http://127.0.0.1:9/cb"], "Editor")
    await store.owe_revocation(f"fam-owed-{u}", "replay")
    grant = _grant(org, f"fam-{u}")
    await store._save_refresh_grant(f"rid-{u}", grant)
    await store._save_refresh_grant(f"rid-old-{u}", _grant(org, f"fam-old-{u}", exp=1))
    assert await store.refresh_grant(f"rid-{u}") == grant

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    assert await pg_copy.copy_at_boot(ch, [oauth_store.COPY]) >= 3
    assert await store.get_client(f"loom-{u}") == {
        "redirect_uris": ["http://127.0.0.1:9/cb"],
        "client_name": "Editor",
    }
    # A copied client is kept as used: ClickHouse does not say whether a sign-in used it.
    row = await admin.fetchrow(
        "SELECT org, expires_at FROM loom.oauth_state WHERE record_type = 'client' AND id = $1",
        f"loom-{u}",
    )
    assert (row["org"], row["expires_at"]) == ("", 0)
    assert await store.refresh_grant(f"rid-{u}") == grant
    assert await store.refresh_grant(f"rid-old-{u}") is None
    assert await oauth_store.session_families(grant["subject"]) == {
        f"fam-{u}": pytest.approx(int(time.time()), abs=120)
    }
    assert await revocation.revoked_outright(f"fam-owed-{u}")
    await revocation.refresh()
    assert revocation.is_revoked(f"fam-owed-{u}")

    parts = await ch.query_all(
        "SELECT count() AS n FROM system.parts WHERE database = 'loom' "
        "AND table = 'oauth_state' AND partition = 'session_refresh' AND active"
    )
    assert parts[0]["n"] == 0
    # A second run of the step finds no partition and succeeds.
    await oauth_store._drop_refresh_partition(ch)
    assert await pg_copy.copy_at_boot(ch, [oauth_store.COPY]) == 0


@pytest.mark.slow
async def test_the_copy_rate_of_refresh_grants_read_from_clickhouse(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Refresh-grant-shaped rows in a ClickHouse table of the production DDL, read by the
    copy's page statement and written by its insert: the rate the operations docs size the
    copy by (LOOM_TEST_COPY_ROWS rows; 1,000,000 for the docs' figure)."""
    total = int(os.environ.get("LOOM_TEST_COPY_ROWS") or 50_000)
    db = f"copy_rate_{uuid.uuid4().hex[:8]}"
    raw = ch_client_from_env()
    raw.command(f"CREATE DATABASE {db}")
    try:
        raw.command(ddl("oauth_state").replace("loom.oauth_state", f"{db}.oauth_state"))
        raw.command(
            f"INSERT INTO {db}.oauth_state (record_type, id, client_id, subject, org, "
            "namespaces, roles, created_at, expires_at, family, generation, upstream_refresh, "
            "verified_email, connection_id, connection_issuer, version) "
            "SELECT 'session_refresh', lower(hex(SHA256(toString(number)))), "
            "concat('loom-', toString(number % 1000)), concat('u', toString(number % 200000), "
            "'@example.com'), concat('org-', toString(number % 5000)), ['docs', 'team'], "
            "['writer'], now(), toUInt32(now()) + 20 * 86400, "
            "lower(hex(MD5(toString(number)))), number % 50, repeat('g', 240), "
            "concat('u', toString(number % 200000), '@example.com'), 'conn-1', "
            f"'https://idp.example', 1 FROM numbers({total})"
        )
        monkeypatch.setattr(oauth_store, "_T", f"{db}.oauth_state")
        copy = pg_copy.Copy(
            name="oauth_state",
            page=oauth_store._copy_page,
            insert=pg_oauth_store.copy_rows,
            key=oauth_store.COPY.key,
        )
        started = time.monotonic()
        assert await pg_copy.copy_at_boot(ch, [copy]) == total
        seconds = time.monotonic() - started
    finally:
        raw.command(f"DROP DATABASE IF EXISTS {db} SYNC")
        raw.close()
    assert await admin.fetchval("SELECT count(*) FROM loom.oauth_state") == total
    with capsys.disabled():
        print(f"\noauth_state copy: {total:,} rows in {seconds:.1f} s, {total / seconds:,.0f}/s")


# -- revocations and OAuth state in Postgres ----------------------------------------------


async def test_a_write_is_seen_by_another_process_and_at_once(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    u = uuid.uuid4().hex[:8]
    org = unique_org("rev-pg")
    at = datetime.now(UTC).replace(microsecond=0)
    tag = f"test.revocations_pg.{uuid.uuid4().hex[:8]}"
    with query_tag(tag):
        assert await ch.query_one("SELECT 1 AS one")  # the tag reaches the log
        await revocation.revoke(f"tok-{u}", reason="leaked", revoked_by="cli")
        await revocation.scim_revoke(f"scim-{u}", reason="gone", revoked_by="scim", reread=False)
        await revocation.cut_off(f"cut-{u}\ud800", issued_before=at, reason="", revoked_by="")
        await revocation.record_cutoff(
            revocation.org_admin_key(org, f"adm-{u}"), issued_before=at, reason="", revoked_by=""
        )
        await oauth_store.ClickHouseStore().owe_revocation(f"fam-{u}", "replay")
        # Another process: its first refresh, and the reads that wait for none.
        _forget_snapshot(monkeypatch)
        for jti in (f"tok-{u}", f"scim-{u}", f"fam-{u}"):
            assert await revocation.revoked_outright(jti), jti
        assert not await revocation.revoked_outright(f"cut-{u}\ud800")
        await revocation.refresh()
        assert revocation.is_revoked(f"tok-{u}") and revocation.is_revoked(f"scim-{u}")
        assert revocation.is_revoked(f"fam-{u}")
        iat = int(at.timestamp())
        assert revocation.is_revoked(f"cut-{u}\ud800", issued_at=iat - 1)
        assert not revocation.is_revoked(f"cut-{u}\ud800", issued_at=iat)
        listed = await revocation.list_active(subject=f"adm-{u}")
        assert [(r["kind"], r["org"]) for r in listed] == [("org_admin", org)]
        assert await revocation.cutoffs([f"cut-{u}\ud800"]) == {f"cut-{u}\ud800": iat}
        # A rewrite moves the version past the stored one.
        first = await revocation.stored(f"tok-{u}")
        again = await revocation.revoke(f"tok-{u}", reason="again", revoked_by="cli")
        assert first is not None and again["version"] > first["version"]
    assert not [q for q in await _logged(tag) if "revoked_tokens" in q or "oauth_state" in q]


async def test_an_outage_past_the_max_stale_refuses_every_bearer_and_recovers(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    await revocation.refresh()
    claims = {"jti": "j", "sub": "s", "iat": int(time.time())}
    jwt._check_not_revoked(claims)
    dsn = settings.pg_dsn
    await pg.close_pool()
    monkeypatch.setattr(settings, "pg_dsn", "postgresql://loom@127.0.0.1:1/none")
    await revocation.refresh()  # fails; the snapshot is kept
    jwt._check_not_revoked(claims)
    monkeypatch.setattr(revocation, "_loaded_at", time.monotonic() - 10_000)
    with pytest.raises(jwt.RevocationUnavailable):
        jwt._check_not_revoked(claims)
    await pg.close_pool()
    monkeypatch.setattr(settings, "pg_dsn", dsn)
    await revocation.refresh()
    jwt._check_not_revoked(claims)


async def test_registration_is_bounded_per_address_then_deployment_wide(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(oauth, "store", oauth_store.ClickHouseStore())
    app = oauth_app()
    body = {"redirect_uris": ["http://127.0.0.1:9999/cb"]}

    def client(address: str) -> httpx.AsyncClient:
        transport = httpx.ASGITransport(app=app, client=(address, 4000))
        return httpx.AsyncClient(transport=transport, base_url="http://test")

    async with client("203.0.113.7") as one:
        for _ in range(60):
            assert (await one.post("/oauth/register", json=body)).status_code == 201
        refused = await one.post("/oauth/register", json=body)
    assert refused.status_code == 429 and refused.headers["Retry-After"] == "900"
    count = "SELECT count(*) FROM loom.oauth_state WHERE record_type = 'client'"
    assert await admin.fetchval(count) == 60

    monkeypatch.setattr(attempts, "_blocks", {})
    monkeypatch.setattr(settings, "oauth_registrations_per_window", 62)
    statuses = []
    for i in range(3):
        async with client(f"198.51.100.{i + 1}") as other:
            statuses.append((await other.post("/oauth/register", json=body)).status_code)
    assert statuses == [201, 201, 429]
    assert await admin.fetchval(count) == 62


# -- the sweeps and the indexes ------------------------------------------------------------


async def test_the_sweeps_keep_each_row_its_time(admin: Any) -> None:
    u = uuid.uuid4().hex[:8]
    store = oauth_store.ClickHouseStore()
    old = datetime.now(UTC) - timedelta(days=11)
    await revocation.revoke(f"old-{u}", expires_at=old)
    await revocation.revoke(f"recent-{u}", expires_at=datetime.now(UTC) - timedelta(days=9))
    await store.save_client(f"unused-{u}", ["http://127.0.0.1/cb"], "x")
    await store.save_client(f"used-{u}", ["http://127.0.0.1/cb"], "x")
    await store.save_client(f"used-old-{u}", ["http://127.0.0.1/cb"], "x")
    for client_id in (f"used-{u}", f"used-old-{u}"):
        await pg_oauth_store.mark_client_used(client_id)
    await admin.execute(
        "UPDATE loom.oauth_state SET expires_at = extract(epoch FROM now())::bigint - 60 "
        "WHERE id = $1",
        f"unused-{u}",
    )
    await admin.execute(
        "UPDATE loom.oauth_state SET created_at = now() - interval '91 days' WHERE id = $1",
        f"used-old-{u}",
    )
    await store._save_refresh_grant(f"rid-{u}", _grant("acme", f"fam-{u}", exp=1))
    by_name = {s.name: s for s in pg_retention_sweep.sweeps()}
    for name in ("expired_revocations", "expired_oauth_state", "used_clients"):
        sweep = by_name[name]
        assert await sweep.due_age(None) > 0, name
        deleted, last = await sweep.delete(50, None)
        assert deleted >= 1 and last is not None, name
        assert await sweep.delete(50, last) == (0, None)
    left = {
        r["id"]
        for r in await admin.fetch("SELECT id FROM loom.oauth_state WHERE id LIKE $1", f"%{u}")
    }
    assert left == {f"used-{u}"}
    kept = {r["key"] for r in await admin.fetch("SELECT key FROM loom.revoked_tokens")}
    assert f"recent-{u}" in kept and f"old-{u}" not in kept
    plan = await _plan(
        admin,
        "SELECT 1 FROM loom.revoked_tokens WHERE expires_at < now() - interval '10 days' "
        "ORDER BY expires_at LIMIT 50",
    )
    assert "revoked_tokens_expires" in plan, plan


async def test_the_reads_and_an_org_deletion_use_their_indexes(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """20,000 refresh grants over 100 orgs, 2,000 clients and owed revocations: a grant and
    a client by id, a subject's sessions and an org deletion's batches each read an index."""
    await admin.execute(
        "INSERT INTO loom.oauth_state (org, record_type, id, subject, family, expires_at) "
        "SELECT 'org-' || (i % 100), 'session_refresh', md5(i::text), 'u' || (i % 4000), "
        "'f' || (i % 8000), extract(epoch FROM now())::bigint + 86400 "
        "FROM generate_series(1, 20000) AS i"
    )
    await admin.execute(
        "INSERT INTO loom.oauth_state (org, record_type, id, expires_at) "
        "SELECT '', CASE WHEN i % 2 = 0 THEN 'client' ELSE 'revocation_owed' END, "
        "'c-' || i, extract(epoch FROM now())::bigint + 86400 FROM generate_series(1, 2000) AS i"
    )
    await admin.execute("ANALYZE loom.oauth_state")
    sent: list[tuple[str, tuple[Any, ...]]] = []
    real_fetch = pg.fetch

    async def fetch(sql: str, *args: Any) -> Any:  # under pg.fetchrow too
        sent.append((sql, args))
        return await real_fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", fetch)
    store = oauth_store.ClickHouseStore()
    await store.refresh_grant(await admin.fetchval("SELECT md5('17')"))
    await store.get_client("c-18")
    await oauth_store.session_families("u17")
    (grant, grant_args), (client, client_args), (families, families_args) = sent
    plan = await _plan(admin, grant, *grant_args)
    assert "oauth_state_id" in plan, plan
    plan = await _plan(admin, client, *client_args)
    assert "oauth_state_id" in plan or "oauth_state_pkey" in plan, plan
    plan = await _plan(admin, families, *families_args)
    assert "oauth_state_families" in plan, plan
    (batch,) = [b for b in org_scope.PG_ORG_BATCHES if b.table == "loom.oauth_state"]
    after = ["session_refresh", "a"]
    for sql, args in (
        (org_scope._batch_sql(batch, None), ("org-7", 500)),
        (org_scope._batch_sql(batch, after), ("org-7", 500, *after)),
    ):
        plan = await _plan(admin, sql, *args)
        assert "oauth_state_pkey" in plan and "Seq Scan" not in plan, plan
