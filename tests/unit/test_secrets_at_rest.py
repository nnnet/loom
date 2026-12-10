"""Stored credentials are sealed under a per-purpose key derived from the JWT
secret; the derivation matches what the code and tracker planes stored before
they shared it, so existing ciphertexts still open."""

from __future__ import annotations

import asyncio
import base64
import hashlib

import pytest
from cryptography.fernet import Fernet

from server.core.secrets_at_rest import seal, unseal
from server.settings import settings


def _legacy(salt: bytes, secret: str) -> Fernet:
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(salt + secret.encode()).digest()))


@pytest.mark.parametrize(
    ("purpose", "salt"),
    [
        ("code_repos.token", b"loom.code_repos.token:"),
        ("qa_sources.password", b"loom.qa_sources.password:"),
    ],
)
def test_stored_ciphertexts_still_open(
    monkeypatch: pytest.MonkeyPatch, purpose: str, salt: bytes
) -> None:
    monkeypatch.setattr(settings, "jwt_secret", "unit-test-secret")
    stored = _legacy(salt, "unit-test-secret").encrypt(b"s3cret").decode()
    assert unseal(purpose, stored) == "s3cret"
    assert unseal(purpose, seal(purpose, "s3cret")) == "s3cret"


@pytest.fixture(autouse=True)
def _no_analysis_lease(monkeypatch: pytest.MonkeyPatch) -> None:
    """The reseal holds the analysis and assistant leases over their rows; these
    fakes model the sealed tables, not the lease store."""
    import contextlib

    from server.insights.app import analysis

    monkeypatch.setattr(analysis, "lease", lambda ch=None: contextlib.nullcontext())
    from server.cli import secrets

    monkeypatch.setitem(
        secrets._LEASED, "loom.assistant_service", lambda ch=None: contextlib.nullcontext()
    )


@pytest.fixture(autouse=True)
def _no_crawl_registries(monkeypatch: pytest.MonkeyPatch) -> None:
    """These sealed-registry fakes contain no crawl approvals."""
    from server.knowledge.app import crawl_reseal

    async def empty(*, dry_run: bool, ch: object) -> tuple[int, list[str]]:
        return 0, []

    monkeypatch.setattr(crawl_reseal, "approvals", empty)


def test_purposes_do_not_open_each_other_and_empty_stays_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "jwt_secret", "unit-test-secret")
    enc = seal("code_repos.token", "ghp_x")
    assert "ghp_x" not in enc
    assert unseal("qa_sources.password", enc) == ""
    assert seal("code_repos.token", "") == "" and unseal("code_repos.token", "") == ""


def test_no_secret_refuses_to_seal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "jwt_secret", "")
    with pytest.raises(RuntimeError):
        seal("code_repos.token", "x")


# -- a root-secret rotation ----------------------------------------------------


def test_the_previous_root_still_opens_and_reseal_moves_values_to_the_new_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core.secrets_at_rest import resealed

    monkeypatch.setattr(settings, "jwt_secret", "old-root-secret")
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    old = seal("code_repos.token", "s3cret")
    monkeypatch.setattr(settings, "jwt_secret", "new-root-secret")
    assert unseal("code_repos.token", old, warn=False) == ""  # without the previous root: lost
    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    assert unseal("code_repos.token", old) == "s3cret"
    new = resealed("code_repos.token", old)
    assert new is not None and resealed("code_repos.token", new) is None
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    assert unseal("code_repos.token", new) == "s3cret"  # opens with the new root alone
    assert resealed("code_repos.token", "") is None
    assert resealed("code_repos.token", _legacy(b"x", "another").encrypt(b"y").decode()) is None


def test_every_sealing_purpose_is_resealed() -> None:
    """Every purpose the server seals under is in `loom secrets reseal`, or a
    rotation leaves those values opening only with the previous root. The
    purposes are read from the code: each `seal(...)` call's first argument, a
    literal or a module constant."""
    import ast
    from pathlib import Path

    from server.cli.secrets import PG_SEALED, SEALED
    from server.memory.store import pg_held

    found: set[str] = set()
    for path in Path("server").rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        consts = {
            t.id: n.value.value
            for n in ast.walk(tree)
            if isinstance(n, ast.Assign) and isinstance(n.value, ast.Constant)
            for t in n.targets
            if isinstance(t, ast.Name) and isinstance(n.value.value, str)
        }
        for n in ast.walk(tree):
            if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "seal" and n.args:
                a = n.args[0]
                if isinstance(a, ast.Constant):
                    found.add(a.value)
                elif isinstance(a, ast.Name) and a.id in consts:
                    found.add(consts[a.id])
    listed = {purpose for *_, purpose, _ in SEALED} | {purpose for *_, purpose in PG_SEALED}
    # The signing key identity the held writes' claims keep: `pg_held.reseal_signing`.
    listed.add(pg_held.SIGNING_PURPOSE)
    assert pg_held.SIGNING_PURPOSE in found
    assert found and found <= listed | set(SHORT_LIVED), found


def test_every_sealed_postgres_column_is_resealed() -> None:
    """A Postgres column named `*_sealed` holds a sealed value: `loom secrets reseal`
    lists it, or a rotation leaves it opening only with the previous root."""
    import re
    from pathlib import Path

    from server.cli.secrets import PG_SEALED

    found = set()
    for path in Path("schemas/pg_migrations").glob("*.sql"):
        sql = path.read_text(encoding="utf-8")
        for table, body in re.findall(
            r"CREATE (?:UNLOGGED )?TABLE IF NOT EXISTS (\S+)\s*\((.*?)\n\);", sql, re.S
        ):
            found |= {(table, c) for c in re.findall(r"^\s+(\w+_sealed)\s", body, re.M)}
        for table, column in re.findall(
            r"ALTER TABLE (\S+)\s+ADD COLUMN (?:IF NOT EXISTS )?(\w+_sealed)\b", sql
        ):
            found.add((table, column))
    assert found == {(table, column) for table, _, column, _ in PG_SEALED}


async def test_a_postgres_secret_is_resealed_only_where_it_still_holds_the_value_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import contextlib
    from typing import Any

    from server.cli import secrets
    from server.core import pg
    from server.memory.store import pg_held

    purpose = "org_oidc_connections.client_secret"
    old_root = seal(purpose, "kept")
    lost = "gAAAA-not-a-token"
    rows = [
        {"org": "acme", "connection_id": "c-1", "client_secret_sealed": old_root},
        {"org": "beta", "connection_id": "c-2", "client_secret_sealed": lost},
    ]
    monkeypatch.setattr(settings, "jwt_secret_previous", settings.jwt_secret)
    monkeypatch.setattr(settings, "jwt_secret", "replacement-root-sealing-secret-long-enough")
    current = {"org": "gamma", "connection_id": "c-3", "client_secret_sealed": seal(purpose, "x")}
    rows.append(current)
    written: list[list[tuple[str, ...]]] = []

    class _Conn:
        async def executemany(self, sql: str, args: list[tuple[str, ...]]) -> None:
            assert sql.endswith("AND client_secret_sealed = $4")
            written.append(list(args))

    @contextlib.asynccontextmanager
    async def transaction() -> Any:
        yield _Conn()

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        assert "FROM loom.org_oidc_connections" in sql
        return rows

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(pg, "transaction", transaction)

    async def no_held_writes(*, dry_run: bool) -> tuple[int, list[str]]:
        return 0, []

    monkeypatch.setattr(pg_held, "reseal_signing", no_held_writes)
    key = "loom.org_oidc_connections.client_secret_sealed"
    held = {secrets.HELD_WRITES: 0}
    assert await secrets.reseal_postgres(dry_run=True) == ({key: 1} | held, {key: ["beta/c-2"]})
    assert written == []
    counts, unopened = await secrets.reseal_postgres(dry_run=False)
    assert counts == {key: 1} | held and unopened == {key: ["beta/c-2"]}
    ((change,),) = written
    org, connection_id, new, read = change
    assert (org, connection_id, read) == ("acme", "c-1", old_root)
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    assert unseal(purpose, new, warn=False) == "kept"
    # With ClickHouse alone there is no table to read.
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert await secrets.reseal_postgres(dry_run=False) == ({}, {})


# Purposes sealed only into values that expire well within a rotation (a cookie,
# a Keeper claim with a TTL): nothing stored to reseal. Each with its reason.
SHORT_LIVED: dict[str, str] = {
    "oidc sign-in in flight": "the state cookie of an SSO round trip, refused after ten minutes",
    "org host sign-in hand-off": (
        "the cookie binding an org host's sign-in to its browser, refused after ten minutes"
    ),
    "org_signup_link": (
        "the link an org sign-up mails, which only its recipient holds and which is refused "
        "after 24 hours: nothing is stored to reseal"
    ),
    "knowledge_sources.worker_setup_evidence": (
        "a worker setup preview's evidence, which the caller holds and registration refuses "
        "after the 300-second evidence age"
    ),
    "memory.list position": (
        "the position inside a memory.list cursor, which only the caller holds: nothing is "
        "stored to reseal, and a cursor sealed under a root no longer configured is refused "
        "with VALIDATION_FAILED, so the list is started again"
    ),
    "memory.changes position": (
        "the position inside a memory.changes cursor, which only the caller holds: nothing "
        "is stored to reseal, and a cursor sealed under a root no longer configured is "
        "refused with VALIDATION_FAILED, so the change list is started again"
    ),
    "memory.reindex position": (
        "the position inside a memory.reindex cursor, which only the caller holds: nothing "
        "is stored to reseal, and a cursor sealed under a root no longer configured is "
        "refused, so the reindex walk is started again from the newest memory"
    ),
}


@pytest.mark.asyncio
async def test_reseal_rewrites_only_what_the_previous_root_opens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.cli import secrets as cli

    monkeypatch.setattr(settings, "jwt_secret", "old-root-secret")
    stale = seal("qa_sources.password", "pw")
    monkeypatch.setattr(settings, "jwt_secret", "new-root-secret")
    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    current = seal("qa_sources.password", "pw2")

    class Ch:
        inserted: list = []
        rebuilding: list = []

        async def query_all(self, sql: str, params: dict | None = None) -> list[dict]:
            if "ORDER BY version DESC" in sql:
                return self.rebuilding
            if "qa_sources" not in sql:
                return []
            return [
                {"org": "o", "name": "a", "password_enc": stale, "version": 4},
                {"org": "o", "name": "b", "password_enc": current, "version": 9},
            ]

        async def insert(self, table: str, rows: list[dict], settings: dict) -> None:
            self.inserted.append((table, rows))

        async def query_one(self, sql: str) -> dict | None:
            return None

    ch = Ch()
    counts, lost, _ = await cli.reseal_all(ch, dry_run=True)
    assert counts["loom.qa_sources.password_enc"] == 1 and lost == {} and ch.inserted == []
    await cli.reseal_all(ch, dry_run=False)
    [(table, rows)] = ch.inserted
    assert table == "loom.qa_sources" and [r["name"] for r in rows] == ["a"]
    assert rows[0]["version"] == 5  # just above the row read: a later edit stays newer
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    assert unseal("qa_sources.password", rows[0]["password_enc"]) == "pw"


@pytest.mark.asyncio
@pytest.mark.parametrize("dry_run", [True, False])
async def test_reseal_covers_the_held_writes(
    monkeypatch: pytest.MonkeyPatch, dry_run: bool
) -> None:
    """Under the Postgres authority the reseal also seals the held writes' signing key
    identity again, and counts what is left to reseal and what neither root opens; with
    every row opened, none is named lost."""
    from server.cli import secrets as cli
    from server.core import pg
    from server.memory.store import pg_held

    asked: list[bool] = []
    unopened = [["o/h1"], []]

    async def _reseal(*, dry_run: bool) -> tuple[int, list[str]]:
        asked.append(dry_run)
        return 2, unopened.pop(0)

    async def fetch(sql: str, *args: object) -> list[dict]:
        return []

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(pg_held, "reseal_signing", _reseal)
    counts, lost = await cli.reseal_postgres(dry_run=dry_run)
    assert asked == [dry_run]
    assert counts[cli.HELD_WRITES] == 2 and lost == {cli.HELD_WRITES: ["o/h1"]}
    counts, lost = await cli.reseal_postgres(dry_run=dry_run)
    assert counts[cli.HELD_WRITES] == 2 and lost == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("dry_run", [True, False])
async def test_reseal_push_registry_uses_the_supplied_client(
    monkeypatch: pytest.MonkeyPatch, dry_run: bool
) -> None:
    from contextlib import asynccontextmanager
    from dataclasses import asdict

    from server.cli import secrets as cli
    from server.core import ch as ch_module
    from server.knowledge.app import source_push as push
    from server.knowledge.domain.source_push import PushRegistration, writer_lease_name

    monkeypatch.setattr(settings, "jwt_secret", "old-root-secret")
    stale = seal(push.domain.SECRET_PURPOSE, "push-verification-secret")
    monkeypatch.setattr(settings, "jwt_secret", "new-root-secret")
    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    row = asdict(
        PushRegistration(
            org="o",
            namespace="docs",
            name="source",
            source_id="source-id",
            provider="notion",
            generation="generation",
            fingerprint="fingerprint",
            secret_enc=stale,
        )
    )
    calls: list[str] = []
    inserted: list[tuple[str, list[dict]]] = []
    uncertainties: list[bool] = []

    class Ch:
        async def query_all(self, sql: str, params: dict | None = None) -> list[dict]:
            if "loom.knowledge_source_push" in sql:
                calls.append("scan")
                assert params is not None
                return [dict(row)] if params["after"] == ("", "", "") else []
            if "loom.erasure_requests" in sql:
                calls.append("erasure")
            if "loom.instances" in sql:
                calls.append("fleet")
                return [{"schema_version": push.PUSH_MIGRATION}]
            return []

        async def query_one(self, sql: str, params: dict | None = None) -> dict | None:
            if "loom.knowledge_source_push" in sql:
                calls.append("reread")
                assert params == {"org": "o", "ns": "docs", "source": "source-id"}
                return dict(row)
            if "loom.knowledge_sources" in sql:
                calls.append("source")
                return {**row, "kind": "notion", "active": 1}
            return None

        async def insert(self, table: str, rows: list[dict], settings: dict | None = None) -> None:
            inserted.append((table, rows))

    ch = Ch()

    def no_global_client():
        pytest.fail("reseal must use the supplied ClickHouse client")

    @asynccontextmanager
    async def source_lease(name: str, *, ttl_s: float, wait_s: float, ch=None, settle_writes: bool):
        assert ch is client and name == "knowledge-source:o:docs"
        assert settle_writes is True
        # The process queue comes first and the lease store gets the rest of the caller's
        # 5 s wait: never more, and more than half of it with nobody queued, a floor that
        # leaves room for a stalled runner.
        assert ttl_s == 60.0 and 2.5 < wait_s <= 5.0
        calls.append("lease")
        yield True

    @asynccontextmanager
    async def writer_fence(name: str, *, ch=None):
        assert ch is client and name == writer_lease_name("o", "docs")
        calls.append("fence")
        yield uncertainties.append

    client = ch
    monkeypatch.setattr(ch_module, "get_client", no_global_client)
    monkeypatch.setattr(push, "get_client", no_global_client)
    monkeypatch.setattr(push.leases, "holding", source_lease)
    monkeypatch.setattr(push, "fenced", writer_fence)
    counts, lost, _ = await cli.reseal_all(client, dry_run=dry_run)
    assert counts["loom.knowledge_source_push.secret_enc"] == 1 and lost == {}
    assert calls == ["scan", "lease", "erasure", "reread", "source"] + (
        [] if dry_run else ["fence", "fleet"]
    ) + ["scan"]
    if dry_run:
        assert inserted == [] and uncertainties == []
    else:
        [(table, [rewritten])] = inserted
        assert table == "loom.knowledge_source_push"
        assert rewritten == {
            **row,
            "secret_enc": rewritten["secret_enc"],
            "actor": "process:source-push",
            "source_class": "derived",
        }
        assert uncertainties == [True, False]
        monkeypatch.setattr(settings, "jwt_secret_previous", "")
        assert (
            unseal(push.domain.SECRET_PURPOSE, rewritten["secret_enc"])
            == "push-verification-secret"
        )


@pytest.mark.asyncio
async def test_reseal_reaches_a_rebuild_recipe_and_waits_out_a_running_rebuild(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json

    from server.cli import secrets as cli

    monkeypatch.setattr(settings, "jwt_secret", "old-root-secret")
    progress = json.dumps({"recipe": {"views": seal("provider-rebuild-views", "[]")}, "n": 1})
    monkeypatch.setattr(settings, "jwt_secret", "new-root-secret")
    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")

    class Ch:
        inserted: list = []
        rebuilding: list = [{"config_id": "c", "state": "rebuilding"}]

        async def query_all(self, sql: str, params: dict | None = None) -> list[dict]:
            if "ORDER BY version DESC" in sql:
                return self.rebuilding
            if "provider_configuration" in sql and "progress" in sql:
                return [{"config_id": "c", "envelope": "", "progress": progress, "version": 1}]
            return []

        async def insert(self, table: str, rows: list[dict], settings: dict) -> None:
            self.inserted.append((table, rows))

        async def query_one(self, sql: str) -> dict | None:
            return None

    ch = Ch()
    with pytest.raises(RuntimeError, match="reseal once it has finished"):
        await cli.reseal_all(ch, dry_run=False)
    ch.rebuilding = []
    await cli.reseal_all(ch, dry_run=False)
    [(table, [row])] = ch.inserted
    views = json.loads(row["progress"])["recipe"]["views"]
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    assert unseal("provider-rebuild-views", views) == "[]"
    assert json.loads(row["progress"])["n"] == 1


@pytest.mark.asyncio
async def test_a_wrong_previous_root_is_refused_and_unopened_values_are_counted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A mistyped LOOM_JWT_SECRET_PREVIOUS reseals nothing: refuse it against the
    root the deployment recorded, and count what opens with neither root, so
    the old root is never dropped with values only it opens."""
    from server.auth import keyring
    from server.cli import secrets as cli

    monkeypatch.setattr(settings, "jwt_secret", "old-root-secret")
    stale = seal("qa_sources.password", "pw")
    monkeypatch.setattr(settings, "jwt_secret", "new-root-secret")
    recorded = keyring._root_record("old-root-secret")

    class Ch:
        inserted: list = []

        async def query_one(self, sql: str) -> dict | None:
            return {"sealed_key": recorded}

        async def query_all(self, sql: str, params: dict | None = None) -> list[dict]:
            if "qa_sources" in sql:
                return [{"org": "o", "name": "a", "password_enc": stale, "version": 4}]
            return []

        async def insert(self, table: str, rows: list[dict], settings: dict) -> None:
            self.inserted.append((table, rows))

    monkeypatch.setattr(settings, "jwt_secret_previous", "typo-root-secret")
    with pytest.raises(cli.NotTheRoot):
        await cli.reseal_all(Ch(), dry_run=True)
    recorded = keyring._root_record("new-root-secret")  # after the publish's record-root
    _, lost, checked = await cli.reseal_all(Ch(), dry_run=True)
    # Lost before this rotation: named so it can be entered again, not fatal,
    # since the previous root was checked against the recorded one.
    assert lost == {"loom.qa_sources.password_enc": ["o/a"]} and checked
    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    counts, lost, _ = await cli.reseal_all(Ch(), dry_run=True)
    assert counts["loom.qa_sources.password_enc"] == 1 and lost == {}
    recorded = ""  # no recorded root: a value neither root opens may mean a wrong previous
    monkeypatch.setattr(settings, "jwt_secret_previous", "typo-root-secret")
    _, lost, checked = await cli.reseal_all(Ch(), dry_run=True)
    assert lost and not checked


def test_reseal_check_fails_while_values_need_the_previous_root(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import argparse

    from server.cli import secrets as cli

    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    results = iter([({"loom.qa_sources.password_enc": 2}, {}, True), ({}, {}, True)])

    async def fake(ch, *, dry_run):
        assert dry_run
        return next(results)

    async def none_in_flight(ch):
        return 0, 0

    monkeypatch.setattr(cli, "reseal_all", fake)
    monkeypatch.setattr(cli, "in_flight", none_in_flight)
    monkeypatch.setattr(cli, "run_connected", lambda go, **_declared: asyncio.run(go(object())))
    assert cli._cmd_reseal(argparse.Namespace(dry_run=False, check=True)) == 1
    assert cli._cmd_reseal(argparse.Namespace(dry_run=False, check=True)) == 0


def test_reseal_check_waits_for_sign_ins_in_flight_under_the_previous_root(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A code, device grant or approval in Keeper carries the IdP's refresh
    token sealed: one only the previous root opens keeps the rotation open
    until it expires, and the check names when the last one does. A spent
    one is no sign-in in flight."""
    import argparse
    import json

    from server.cli import secrets as cli

    monkeypatch.setattr(settings, "jwt_secret", "old-root-secret")
    sealed = seal("oidc refresh token", "rt")
    old = json.dumps({"data": {"kind": "connect", "upstream_refresh": sealed}, "exp": 1})
    # A code already redeemed: its sign-in is done, the record only marks it spent.
    spent = json.dumps({"upstream_refresh": sealed, "spent": True})
    monkeypatch.setattr(settings, "jwt_secret", "new-root-secret")
    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    new = json.dumps({"kind": "connect", "upstream_refresh": seal("oidc refresh token", "rt")})
    keeper = [
        {"value": old, "expires_at": 1_900_000_000},
        {"value": new, "expires_at": 1_900_000_900},
        {"value": "3:rid", "expires_at": 1_900_009_000},  # a session's pointer, nothing sealed
        {"value": spent, "expires_at": 1_900_005_000},
    ]

    class Ch:
        async def query_one(self, sql: str) -> dict | None:
            return None

        async def query_all(self, sql: str, params: dict | None = None) -> list[dict]:
            return list(keeper) if "oauth_signin_state" in sql else []

    monkeypatch.setattr(cli, "run_connected", lambda go, **_declared: asyncio.run(go(Ch())))
    assert cli._cmd_reseal(argparse.Namespace(dry_run=False, check=True)) == 1
    out = capsys.readouterr().out
    assert "1 sign-in in flight" in out and "2030-03-17T17:46:40Z" in out
    keeper.pop(0)  # expired and swept
    assert cli._cmd_reseal(argparse.Namespace(dry_run=False, check=True)) == 0


def test_assistant_reseal_statements_are_bounded_inside_the_retained_lease(monkeypatch):
    import contextlib

    from server.cli import secrets
    from server.core import ch, leases

    client = object()
    calls = []

    @contextlib.asynccontextmanager
    async def held(name, *, ttl_s, wait_s, ch):
        calls.append((name, ttl_s, wait_s, ch))
        yield

    monkeypatch.setattr(leases, "cluster_lease", held)
    before = ch.statement_timeout_var.get()

    async def run():
        async with secrets._assistant_lease(client):
            assert ch.statement_timeout_var.get() == leases.statement_bound(60)
        assert ch.statement_timeout_var.get() == before

    asyncio.run(run())
    assert calls == [("assistant.service", 60, 120, client)]


@pytest.mark.asyncio
@pytest.mark.parametrize("dry_run", [True, False])
async def test_reseal_leaves_a_source_erased_since_its_scan_and_reseals_the_rest(
    monkeypatch: pytest.MonkeyPatch, dry_run: bool
) -> None:
    from contextlib import asynccontextmanager

    from server.cli import secrets as cli
    from server.knowledge.app import sources

    monkeypatch.setattr(settings, "jwt_secret", "old-root-secret")
    stale = seal("knowledge_sources.secret", "source-credential")
    monkeypatch.setattr(settings, "jwt_secret", "new-root-secret")
    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")

    def row(name: str, version: int) -> dict:
        return {
            "org": "o",
            "namespace": "docs",
            "name": name,
            "secret_enc": stale,
            "version": version,
        }

    # Scanned at version 1; under the lease "erased" is gone and "rewritten" is newer: the
    # newest row is resealed, whatever wrote it since the scan.
    current = {"kept": row("kept", 1), "rewritten": row("rewritten", 2)}
    held: list[str] = []
    inserted: list[dict] = []

    class Ch:
        async def query_all(self, sql: str, params: dict | None = None) -> list[dict]:
            if "loom.knowledge_sources" in sql and "secret_enc != ''" in sql:
                return [row(name, 1) for name in ("erased", "kept", "rewritten")]
            return []

        async def query_one(self, sql: str, params: dict | None = None) -> dict | None:
            if "loom.knowledge_sources" in sql:
                assert held, "a source row was read again outside its lease"
                assert params is not None
                return current.get(params["name"])
            return None

        async def insert(self, table: str, rows: list[dict], settings: dict) -> None:
            assert held, "a source row was written outside its lease"
            inserted.extend(rows)

    @asynccontextmanager
    async def lease(org: str, namespace: str, **_kw: object):
        held.append(f"{org}/{namespace}")
        try:
            yield
        finally:
            held.pop()

    monkeypatch.setattr(sources, "sources_lease", lease)
    counts, lost, _ = await cli.reseal_all(Ch(), dry_run=dry_run)
    assert counts["loom.knowledge_sources.secret_enc"] == 2 and lost == {}
    if dry_run:
        assert inserted == []
    else:
        assert [(r["name"], r["version"]) for r in inserted] == [("kept", 2), ("rewritten", 3)]
        monkeypatch.setattr(settings, "jwt_secret_previous", "")
        for written in inserted:
            assert unseal("knowledge_sources.secret", written["secret_enc"]) == "source-credential"


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["queued", "rebuilding", "validating", "failed"])
async def test_reseal_refuses_while_a_model_change_is_pending_read_in_order(
    monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """A failed change counts: a retry or discard would write back the envelope it
    read before the reseal. The read is sequential, so a replica that has not yet
    seen the pending row cannot let the reseal through."""
    from server.cli import secrets as cli
    from server.core.ch import sequential_reads_active

    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    reads: list[bool] = []

    class Ch:
        inserted: list = []

        async def query_all(self, sql: str, params: dict | None = None) -> list[dict]:
            if "ORDER BY version DESC" in sql:
                reads.append(sequential_reads_active())
                return [{"config_id": "c", "state": state, "progress": "{}"}]
            return []

        async def insert(self, table: str, rows: list[dict], settings: dict) -> None:
            self.inserted.append((table, rows))

        async def query_one(self, sql: str) -> dict | None:
            return None

    ch = Ch()
    message = "retry or discard it" if state == "failed" else "reseal once it has finished"
    with pytest.raises(RuntimeError, match=message):
        await cli.reseal_all(ch, dry_run=False)
    assert reads == [True] and ch.inserted == []


def test_reseal_names_a_held_write_neither_root_opens_as_refused_at_admission(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A held write is not entered again: the line says the admission refuses it. The
    check fails while held writes still need the previous root, as for any value."""
    import argparse

    from server.cli import secrets as cli

    monkeypatch.setattr(settings, "jwt_secret_previous", "old-root-secret")
    # The held writes are resealed with the Postgres values (`reseal_postgres`).
    results = iter(
        [
            ({cli.HELD_WRITES: 1}, {cli.HELD_WRITES: ["o/h1"]}),
            ({cli.HELD_WRITES: 0}, {cli.HELD_WRITES: ["o/h1"]}),
        ]
    )

    async def fake_all(ch, *, dry_run):
        return {}, {}, True

    async def fake_postgres(*, dry_run):
        return next(results)

    async def none_in_flight(ch):
        return 0, 0

    monkeypatch.setattr(cli, "reseal_all", fake_all)
    monkeypatch.setattr(cli, "reseal_postgres", fake_postgres)
    monkeypatch.setattr(cli, "in_flight", none_in_flight)
    monkeypatch.setattr(cli, "run_connected", lambda go, **_declared: asyncio.run(go(object())))
    assert cli._cmd_reseal(argparse.Namespace(dry_run=False, check=True)) == 1
    out = capsys.readouterr().out
    assert (
        f"! {cli.HELD_WRITES}: opens with neither root, refused at admission while auth is required: o/h1"
        in out
    )
    assert "enter it again" not in out
    assert cli._cmd_reseal(argparse.Namespace(dry_run=False, check=True)) == 0
