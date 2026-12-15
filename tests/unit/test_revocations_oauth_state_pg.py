"""Token revocations and OAuth state under the Postgres authority (`server/auth/revocation.py`
over `server/auth/pg_revocation.py`, `server/auth/oauth_store.py` over
`server/auth/pg_oauth_store.py`): every read and write of `loom.revoked_tokens` and
`loom.oauth_state` goes to Postgres and sends ClickHouse no statement on them, a revocation
key keeps its kind and its text whatever it holds, the boot copies both tables and checks
each page landed, client registration is bounded per address and deployment-wide, and the
commands that read or write revocations refuse while the copy is pending. Under
ClickHouse-only the statements are main's and no Postgres statement is sent. The Postgres
statements run on a real Postgres in tests/integration/test_revocations_oauth_state_pg.py;
here `pg` is faked."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from server import boot
from server.auth import (
    oauth,
    oauth_store,
    pg_oauth_store,
    pg_retention_sweep,
    pg_revocation,
    revocation,
)
from server.auth.revocation import CUTOFF_PREFIX, ORG_ADMIN_PREFIX, SCIM_PREFIX
from server.core import pg, pg_copy
from server.core.secrets_at_rest import seal
from server.insights.store import adoption_telemetry, pg_revocations
from server.settings import settings
from tests.unit.oauth_store_fake import MemoryOAuthStore, oauth_app

MOVED = ("loom.revoked_tokens", "loom.oauth_state")


class _Recorder:
    """A ClickHouse client that records each statement and answers from `answers`, the
    first whose marker is in the statement; `strict` fails a statement on a moved table."""

    def __init__(self, *, strict: bool, answers: dict[str, Any] | None = None) -> None:
        self.statements: list[str] = []
        self.params: list[Any] = []
        self.strict = strict
        self.answers = answers or {}

    def _note(self, sql: str, params: Any = None) -> Any:
        self.statements.append(sql)
        self.params.append(params)
        if self.strict:
            assert not any(t in sql for t in MOVED), sql
        return next((v for k, v in self.answers.items() if k in sql), None)

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> Any:
        found = self._note(sql, params)
        return found[0] if isinstance(found, list) and found else found

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
        return list(self._note(sql, params) or [])

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        self._note(f"INSERT INTO {table}", rows)

    async def execute(self, sql: str, **_: Any) -> None:
        self._note(sql)


class _Postgres:
    """`pg`'s statement functions: each statement and its arguments recorded, answered from
    `answers`, the first whose marker is in the statement."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.answers: dict[str, Any] = {}

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        for name in ("fetch", "fetchrow", "fetchval", "execute"):
            monkeypatch.setattr(pg, name, getattr(self, name))

    def _answer(self, sql: str, args: tuple[Any, ...]) -> Any:
        self.sent.append((sql, args))
        return next((v for k, v in self.answers.items() if k in sql), None)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return list(self._answer(sql, args) or [])

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return self._answer(sql, args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return self._answer(sql, args)

    async def execute(self, sql: str, *args: Any) -> str:
        self._answer(sql, args)
        return "OK"

    def sql(self) -> str:
        return "\n".join(s for s, _ in self.sent)


@pytest.fixture
def snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    """This process's revocation snapshot, put back after the test."""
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

    monkeypatch.setattr(revocation, "subject_change", unserialized)


@pytest.fixture
def no_postgres(monkeypatch: pytest.MonkeyPatch, snapshot: None) -> _Recorder:
    """ClickHouse-only, with a recorder as the client: a Postgres statement fails the test."""
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")

    def refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refuse)
    ch = _Recorder(strict=False)
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    return ch


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch, snapshot: None) -> _Postgres:
    """The Postgres authority, with a strict ClickHouse recorder as every module's client."""
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr("server.core.ch.get_client", lambda: _Recorder(strict=True))
    fake = _Postgres()
    fake.install(monkeypatch)
    return fake


def _stored(key: str, **row: Any) -> dict[str, Any]:
    """A `loom.revoked_tokens` row as Postgres returns it for the revocation `key`."""
    kind, stored = pg_revocation.split(key)
    return {
        "kind": kind,
        "key": stored,
        "revoked_at": datetime(2026, 1, 1, tzinfo=UTC),
        "expires_at": datetime(2105, 12, 31, tzinfo=UTC),
        "reason": "",
        "revoked_by": "",
        "issued_before": None,
        "version": 1,
        **row,
    }


# -- stored text -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text",
    ["", "bob@x.io", "a\x00b", "\x01", "\x01\x01u0041", "x\ud800y", "\udfff\x00\x01", "Ünï"],
)
def test_escaped_text_is_storable_and_reads_back_equal(text: str) -> None:
    escaped = pg.escape_text(text)
    assert not pg.unstorable(escaped)
    assert pg.unescape_text(escaped) == text
    # Case-folding the stored text folds the subject: the export's folded read finds it.
    assert escaped.lower() == pg.escape_text(text.lower())


@pytest.mark.parametrize(
    "key,kind",
    [
        ("tok-1", "subject_or_jti"),
        (CUTOFF_PREFIX + "bob", "cutoff"),
        (SCIM_PREFIX + "bob\x00x", "scim"),
        (CUTOFF_PREFIX + ORG_ADMIN_PREFIX + "acme/bob", "org_admin"),
        (CUTOFF_PREFIX + "\ud800", "cutoff"),
    ],
)
def test_a_revocation_key_is_stored_as_its_kind_and_the_rest(key: str, kind: str) -> None:
    stored_kind, stored = pg_revocation.split(key)
    assert stored_kind == kind and not pg.unstorable(stored) and "\x00" not in stored
    assert pg_revocation.joined(stored_kind, stored) == key


# -- ClickHouse-only keeps its statements ---------------------------------------------------


async def test_clickhouse_only_reads_and_writes_clickhouse_alone(
    no_postgres: _Recorder, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def version(*_: Any) -> int:
        return 7

    monkeypatch.setattr(revocation, "_next_version", version)
    await revocation.refresh()
    assert revocation.loaded()
    assert not await revocation.revoked_outright("tok-1")
    await revocation.revoke("tok-1", reason="leaked")
    await revocation.record_cutoff(
        "bob", issued_before=datetime.now(UTC), reason="r", revoked_by="cli"
    )
    await revocation.cutoffs(["bob"])
    await revocation.list_active(subject="bob")
    store = oauth_store.ClickHouseStore()
    await store.save_client("loom-c", ["http://127.0.0.1/cb"], "c")
    await store.get_client("loom-c")
    await store.refresh_grant("rid")
    await store.owe_revocation("fam", "r")
    await oauth_store.session_families("bob")
    sent = "\n".join(no_postgres.statements)
    assert sent.count("FROM loom.revoked_tokens FINAL") >= 4
    assert sent.count("INSERT INTO loom.revoked_tokens") == 2
    assert sent.count("INSERT INTO loom.oauth_state") == 2
    assert "FROM loom.oauth_state FINAL" in sent
    # The refresh is main's one statement over both tables.
    assert "WHERE record_type = 'revocation_owed' AND expires_at > toUInt32(now())" in sent
    assert await revocation.copy_pending() is None


def test_clickhouse_only_admits_every_registration(
    no_postgres: _Recorder, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[str] = []

    async def counted(*args: Any) -> bool:
        asked.append("admission")
        return False

    monkeypatch.setattr(oauth, "_registrations_by_address", SimpleNamespace(allow=counted))
    monkeypatch.setattr(oauth.attempts, "admit_new", counted)
    monkeypatch.setattr(oauth, "store", MemoryOAuthStore())
    c = TestClient(oauth_app())
    for _ in range(3):
        assert _register(c).status_code == 201
    assert asked == []


# -- the Postgres authority ----------------------------------------------------------------


async def test_the_refresh_reads_revocations_and_owed_ones_from_postgres(
    postgres: _Postgres,
) -> None:
    postgres.answers["FROM loom.revoked_tokens WHERE expires_at"] = [
        {"kind": "scim", "key": pg.escape_text("bob\x00x"), "issued_before": None, "version": 3},
        {
            "kind": "cutoff",
            "key": "carol",
            "issued_before": datetime(2026, 1, 1, tzinfo=UTC),
            "version": 5,
        },
        {"kind": "", "key": "fam-1", "issued_before": None, "version": 0},
    ]
    await revocation.refresh()
    assert revocation.loaded()
    (sql, _), *rest = postgres.sent
    assert rest == [] and "UNION ALL" in sql and "record_type = 'revocation_owed'" in sql
    assert revocation.is_revoked("bob\x00x")  # SCIM's key, its NUL kept
    assert revocation.is_revoked("fam-1")  # an owed revocation
    before = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp())
    assert revocation.is_revoked("carol", issued_at=before - 1)
    assert not revocation.is_revoked("carol", issued_at=before)


async def test_a_failed_refresh_keeps_the_snapshot_until_it_goes_stale(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    postgres.answers["FROM loom.revoked_tokens"] = [
        {"kind": "subject_or_jti", "key": "tok-1", "issued_before": None, "version": 1}
    ]
    await revocation.refresh()

    async def down(*_: Any) -> Any:
        raise ConnectionError("Postgres went away")

    monkeypatch.setattr(pg, "fetch", down)
    await revocation.refresh()
    assert revocation.is_revoked("tok-1") and revocation.loaded()
    monkeypatch.setattr(revocation, "_loaded_at", revocation._loaded_at - 10_000)
    monkeypatch.setattr(settings, "jwt_revocation_max_stale_seconds", 60)
    # Past the bound every bearer is refused (503) until a refresh lands.
    assert not revocation.token_state_fresh(revocation.loaded(), revocation.snapshot_age_seconds())


async def test_a_revocation_and_a_cutoff_are_written_to_postgres(postgres: _Postgres) -> None:
    postgres.answers["INSERT INTO loom.revoked_tokens"] = _stored("tok-1", reason="leaked")
    row = await revocation.revoke("tok-1", reason="leaked", revoked_by="cli")
    assert row["jti"] == "tok-1" and revocation.is_revoked("tok-1")
    # Naive UTC, as ClickHouse's rows read.
    assert row["expires_at"] == datetime(2105, 12, 31) and row["revoked_at"].tzinfo is None
    (sql, args), *_ = postgres.sent
    assert "ON CONFLICT (kind, key) DO UPDATE" in sql and "GREATEST(EXCLUDED.version" in sql
    assert args[:2] == ("subject_or_jti", "tok-1")

    postgres.sent.clear()
    at = datetime.now(UTC).replace(microsecond=0)
    key = CUTOFF_PREFIX + ORG_ADMIN_PREFIX + "acme/bob\x00"
    postgres.answers["INSERT INTO loom.revoked_tokens"] = _stored(key, issued_before=at)
    written, covered = await revocation.record_cutoff(
        ORG_ADMIN_PREFIX + "acme/bob\x00", issued_before=at, reason="r", revoked_by="cli"
    )
    assert not covered and written["jti"] == key
    (read, read_args), (write, write_args) = postgres.sent
    assert "SELECT" in read and read_args == ("org_admin", pg.escape_text("acme/bob\x00"))
    assert write.startswith("INSERT INTO loom.revoked_tokens") and write_args[0] == "org_admin"


async def test_revoked_outright_asks_postgres_for_both_keys_and_an_owed_session(
    postgres: _Postgres,
) -> None:
    postgres.answers["SELECT EXISTS"] = True
    assert await revocation.revoked_outright("fam-1")
    (sql, args), *_ = postgres.sent
    assert "FROM loom.oauth_state" in sql and "record_type = 'revocation_owed'" in sql
    assert args == (["subject_or_jti", "scim"], ["fam-1", "fam-1"], "fam-1")
    # A subject Postgres cannot store owes nothing; its keys are asked escaped.
    postgres.sent.clear()
    await revocation.revoked_outright("x\x00")
    assert postgres.sent[0][1] == (["subject_or_jti", "scim"], ["x\x010", "x\x010"], None)


async def test_list_active_reads_a_subjects_org_admin_removals_in_every_org(
    postgres: _Postgres,
) -> None:
    postgres.answers["ORDER BY revoked_at DESC"] = [
        _stored(CUTOFF_PREFIX + ORG_ADMIN_PREFIX + "acme/bob"),
        _stored(SCIM_PREFIX + "bob"),
    ]
    rows = await revocation.list_active(subject="bob", limit=5)
    assert [(r["kind"], r["jti"], r.get("org")) for r in rows] == [
        ("org_admin", "bob", "acme"),
        ("scim", "bob", None),
    ]
    (sql, args), *_ = postgres.sent
    assert "kind = 'org_admin' AND substr(key, strpos(key, '/') + 1) = $3" in sql
    assert args[2:] == ("bob", 5)


async def test_oauth_state_is_read_and_written_in_postgres(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "oauth_unused_client_seconds", 600)
    store = oauth_store.ClickHouseStore()
    await store.save_client("loom-c", ["http://127.0.0.1/cb"], "c")
    sql, args = postgres.sent[-1]
    assert "VALUES ('', 'client', $1" in sql and args[-1] == 600

    postgres.answers["FROM loom.oauth_state WHERE org = '' AND record_type = 'client'"] = {
        "redirect_uris": ["http://127.0.0.1/cb"],
        "client_name": "c",
    }
    assert (await store.get_client("loom-c")) == {
        "redirect_uris": ["http://127.0.0.1/cb"],
        "client_name": "c",
    }
    grant = {
        "org": "acme",
        "client_id": "loom-c",
        "subject": "bob@x.io",
        "namespaces": ["docs"],
        "roles": ["reader"],
        "expires_at": 2_000_000_000,
        "family": "fam-1",
        "generation": 2,
        "upstream_refresh": seal(oauth_store.UPSTREAM_PURPOSE, "idp-token"),
        "verified_email": "bob@x.io",
        "connection_id": "",
        "connection_issuer": "",
    }
    postgres.answers["WHERE record_type = 'session_refresh' AND id = $1"] = grant
    got = await store.refresh_grant("rid-1")
    assert got is not None
    assert (got["org"], got["upstream_refresh"], got["generation"]) == ("acme", "idp-token", 2)
    await store.owe_revocation("fam-1", "replay")
    sql, args = postgres.sent[-1]
    assert "VALUES ('', 'revocation_owed', $1, $2, $3)" in sql and args[:2] == ("fam-1", "replay")
    postgres.answers["GROUP BY family"] = [{"family": "fam-1", "at": 1_700_000_000}]
    assert await oauth_store.session_families("bob@x.io") == {"fam-1": 1_700_000_000}
    # Whole seconds down, as ClickHouse's DateTime keeps them.
    assert "floor(extract(epoch FROM max(created_at)))" in postgres.sent[-1][0]


async def test_a_code_marks_its_client_used_in_postgres(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def put(*_: Any) -> None:
        return None

    monkeypatch.setattr(oauth_store.ClickHouseStore, "_put", put)
    g: Any = {"client_id": "loom-c"}
    monkeypatch.setattr(oauth_store, "_record", lambda *_a, **_k: {})
    await oauth_store.ClickHouseStore().save_code("code", g)
    sql, args = postgres.sent[-1]
    assert sql.startswith("UPDATE loom.oauth_state SET expires_at = 0") and args == ("loom-c",)


def _register(c: TestClient) -> Any:
    return c.post("/oauth/register", json={"redirect_uris": ["http://127.0.0.1:9999/cb"]})


@pytest.mark.parametrize("deployment_admits", [True, False])
def test_registrations_are_bounded_per_address_then_deployment_wide(
    monkeypatch: pytest.MonkeyPatch, deployment_admits: bool
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "oauth_registrations_per_window", 5)
    by_address: list[str] = []
    takes: list[tuple[str, int, int]] = []

    async def allow(key: str) -> bool:
        by_address.append(key)
        return len(by_address) <= 60

    async def admit_new(kind: str, window_s: int, limit: int) -> bool:
        takes.append((kind, window_s, limit))
        return deployment_admits

    monkeypatch.setattr(
        oauth, "_registrations_by_address", SimpleNamespace(allow=allow, window_s=900)
    )
    monkeypatch.setattr(oauth.attempts, "admit_new", admit_new)
    store = MemoryOAuthStore()
    monkeypatch.setattr(oauth, "store", store)
    c = TestClient(oauth_app())
    if not deployment_admits:
        r = _register(c)
        assert (r.status_code, r.json()["error"], r.headers["Retry-After"]) == (
            429,
            "temporarily_unavailable",
            "900",
        )
        assert takes == [(oauth.REGISTRATIONS, 900, 5)] and store.clients == {}
        return
    for _ in range(60):
        assert _register(c).status_code == 201
    r = _register(c)
    assert r.status_code == 429 and r.headers["Retry-After"] == "900"
    # The 61st from one address takes no deployment-wide admission and writes no row.
    assert len(takes) == 60 and len(store.clients) == 60


# -- the copy at the upgrade's boot -------------------------------------------------------


def test_the_boot_copies_both_tables_and_drops_the_refresh_grants_once_copied() -> None:
    copies = {c.name: c for c in boot.table_copies()}
    assert copies["revoked_tokens"] is revocation.COPY
    assert copies["oauth_state"] is oauth_store.COPY
    assert oauth_store.COPY.after_copy is oauth_store._drop_refresh_partition


async def test_the_copy_pages_read_live_rows_in_key_order() -> None:
    ch = _Recorder(strict=False)
    await revocation._copy_page(ch, None, 5)
    await revocation._copy_page(ch, "00636f", 5)
    await oauth_store._copy_page(ch, ["client", "loom-a"], 5)
    first, second, oauth_page = ch.statements
    # The cursor is the key's bytes in hex: a key starting with a NUL binds as no string.
    assert "hex(jti) AS cursor" in first and "jti > unhex({after:String})" in first
    assert "expires_at > now()" in first and "ORDER BY jti LIMIT {limit:UInt32}" in first
    assert [p["after"] for p in ch.params[:2]] == ["", "00636f"]
    assert "FROM loom.oauth_state FINAL" in oauth_page
    assert "record_type > {rt:String} OR (record_type = {rt:String} AND id > {id:String})" in (
        oauth_page
    )
    assert ch.params[2]["expiring"] == ["session_refresh", "revocation_owed"]
    drop = _Recorder(strict=False)
    await oauth_store._drop_refresh_partition(drop)
    assert drop.statements == [oauth_store.DROP_REFRESH_PARTITION]


class _Conn:
    """A copy's connection: records the insert and answers the count of rows held."""

    def __init__(self, held: int | None = None) -> None:
        self.inserted: list[tuple[Any, ...]] = []
        self.held = held

    async def execute(self, sql: str, *args: Any) -> None:
        self.inserted.append(args)

    async def fetchval(self, sql: str, *args: Any) -> int:
        return len(args[0]) if self.held is None else self.held


async def test_the_revocation_copy_stores_every_key_escaped_and_checks_they_landed() -> None:
    never = datetime(2105, 12, 31)
    page = [
        {
            "jti": key,
            "revoked_at": datetime(2026, 1, 1),
            "expires_at": never,
            "reason": "scim\x00",
            "revoked_by": "scim",
            "issued_before": None,
            "version": 4,
        }
        for key in (SCIM_PREFIX + "bob\x00", CUTOFF_PREFIX + "\ud800", "tok-1")
    ]
    conn = _Conn()
    await pg_revocation.copy_rows(conn, page)
    ((kinds, keys, _, expires, reasons, *_),) = conn.inserted
    assert kinds == ["scim", "cutoff", "subject_or_jti"]
    assert keys == [pg.escape_text("bob\x00"), pg.escape_text("\ud800"), "tok-1"]
    assert not pg.unstorable([keys, reasons]) and expires[0] == never.replace(tzinfo=UTC)
    with pytest.raises(RuntimeError, match="the boot stops"):
        await pg_revocation.copy_rows(_Conn(held=2), page)


async def test_the_oauth_state_copy_keeps_clients_and_owed_under_no_org() -> None:
    def row(record_type: str, rid: str, **r: Any) -> dict[str, Any]:
        return {
            "record_type": record_type,
            "id": rid,
            "client_id": "",
            "redirect_uris": [],
            "client_name": "",
            "subject": "",
            "org": "acme",
            "namespaces": [],
            "roles": [],
            "created_at": datetime(2026, 1, 1),
            "expires_at": 0,
            "family": "",
            "generation": 0,
            "upstream_refresh": "",
            "verified_email": "",
            "connection_id": "",
            "connection_issuer": "",
            **r,
        }

    page = [
        row("client", "loom-a", redirect_uris=['http://x/"cb"', "app:\\cb"]),
        row("revocation_owed", "fam-1", expires_at=2_000_000_000),
        row("session_refresh", "rid-1", namespaces=["docs"], expires_at=2_000_000_000),
        row("session_refresh", "rid-2", subject="bad\x00"),
    ]
    conn = _Conn()
    await pg_oauth_store.copy_rows(conn, page)
    ((orgs, types, ids, _, uris, *_),) = conn.inserted
    assert (orgs, types, ids) == (
        ["", "", "acme"],
        ["client", "revocation_owed", "session_refresh"],
        ["loom-a", "fam-1", "rid-1"],
    )
    assert uris[0] == '{"http://x/\\"cb\\"","app:\\\\cb"}' and uris[1] == "{}"
    with pytest.raises(RuntimeError, match="the boot stops"):
        await pg_oauth_store.copy_rows(_Conn(held=1), page)


async def test_a_revocation_command_refuses_while_either_copy_is_pending(
    postgres: _Postgres,
) -> None:
    postgres.answers["FROM loom.pg_copies"] = False
    refusal = await revocation.copy_pending()
    assert refusal is not None and "loom.revoked_tokens" in refusal
    postgres.answers["FROM loom.pg_copies"] = True
    assert await revocation.copy_pending() is None
    names = [args for sql, args in postgres.sent if "pg_copies" in sql]
    assert names == [("revoked_tokens",), ("revoked_tokens",), ("oauth_state",)]
    with pytest.raises(pg_copy.CopyPending):
        postgres.answers["FROM loom.pg_copies"] = False
        await pg_copy.require_copied(oauth_store.COPY.name)


# -- the readers beside ClickHouse --------------------------------------------------------


def test_the_auth_worker_sweeps_both_tables() -> None:
    assert {"revoked_tokens", "oauth_state"} <= set(pg_retention_sweep.TABLES)
    by_name = {s.name: s for s in pg_retention_sweep.sweeps()}
    assert by_name["expired_revocations"].table == "revoked_tokens"
    assert by_name["expired_oauth_state"].table == "oauth_state"
    assert by_name["used_clients"].table == "oauth_state"


async def test_registered_users_take_off_the_scim_revoked_owners_page_by_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(adoption_telemetry, "_REVOKED_PAGE", 3)
    revoked = ["a@x", "b@x", "c\x00", "d@x"]
    pages: list[str | None] = []

    async def scim_revoked_page(after: str | None, limit: int) -> list[str]:
        pages.append(after)
        rest = [s for s in revoked if after is None or s > after]
        return rest[:limit]

    monkeypatch.setattr(pg_revocations, "scim_revoked_page", scim_revoked_page)
    pairs = {"a@x": 2, "b@x": 1, "d@x": 1, "e@x": 3}

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any], **_: Any) -> list[Any]:
            assert "loom.revoked_tokens" not in sql
            owners = params.get("owners")
            n = sum(pairs.values()) if owners is None else sum(pairs.get(o, 0) for o in owners)
            return [{"registered_users": n}]

    got = await adoption_telemetry._registered_users(SCIM_PREFIX, _CH())  # type: ignore[arg-type]
    assert got == {"registered_users": 3}  # e@x's three
    assert pages == [None, "c\x00"]


def test_the_revoked_owner_page_is_read_escaped(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    fake = _Postgres()
    fake.install(monkeypatch)
    fake.answers["kind = 'scim'"] = [{"key": pg.escape_text("b\x00")}]
    assert asyncio.run(pg_revocations.scim_revoked_page("a\x00", 10)) == ["b\x00"]
    assert fake.sent[0][1] == (pg.escape_text("a\x00"), 10)


async def test_the_export_reads_revoked_subjects_from_postgres_folded(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli import instance_export

    monkeypatch.setattr(instance_export, "PG_PAGE", 2)
    postgres.answers["lower(key) = ANY"] = [
        {"subject": pg.escape_text("bob\x00"), "reason": "gone"}
    ]
    got = await instance_export.revoked_among(None, ["bob\x00", "carol", "dave"])
    assert got == [{"subject": "bob\x00", "reason": "gone"}] * 2  # one answer per page
    assert [args for _, args in postgres.sent] == [
        ([pg.escape_text("bob\x00"), "carol"],),
        (["dave"],),
    ]


def test_the_sweep_cursor_moves_past_expiry(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    fake = _Postgres()
    fake.install(monkeypatch)
    at = datetime.now(UTC) - timedelta(days=11)
    fake.answers["WITH gone AS"] = (2, at)
    assert asyncio.run(pg_revocation.expire(10, None)) == (2, at)
    assert asyncio.run(pg_oauth_store.expire(10, at)) == (2, at)
    revocations, grants = fake.sent
    assert "expires_at < now() - interval '10 days'" in revocations[0]
    assert "expires_at <> 0 AND expires_at <" in grants[0] and grants[1] == (10, at)
