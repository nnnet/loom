"""Service-account tokens and bots under the Postgres authority (`server/auth/service_accounts.py`
over `server/auth/pg_service_accounts.py`, `server/auth/machines.py` over
`server/auth/pg_machines.py`): every read and write of the two tables goes to Postgres and
sends ClickHouse no statement on them, the statements that read them beside ClickHouse
tables are split, the agent-trust gauges export the auth retention worker's reading, and
every function of the Postgres modules refuses while the upgrade's copy is pending, which a
command says in one line. Under ClickHouse-only the statements are main's and no Postgres
statement is sent. The Postgres statements run on a real Postgres in
tests/integration/test_service_accounts_pg.py; here the Postgres modules are faked."""

from __future__ import annotations

import argparse
import ast
import contextlib
import inspect
import time
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from types import ModuleType
from typing import Any, cast

import jwt
import pytest
from fastapi import HTTPException

from server.auth import (
    machines,
    pg_machines,
    pg_service_accounts,
    scim_people,
    self_signup,
    service_accounts,
)
from server.auth.delegation import Delegated
from server.cli import bots, cell_scim, dispatch
from server.core import grant_cache, pg, pg_copy
from server.identity.app import me_callers, me_service_accounts, token_grants
from server.insights.store import pg_service_accounts as insights_accounts
from server.observability import otel_probes
from server.settings import settings
from server.tasks.store import pg_service_accounts as tasks_accounts
from tests.unit.schema_ddl import column_names

MOVED = ("loom.service_accounts", "loom.machine_identities")


class _Recorder:
    """A ClickHouse client that records each statement and answers from `answers`, the
    first whose marker is in the statement; under Postgres a statement on a moved table
    fails the test."""

    def __init__(self, *, strict: bool, answers: dict[str, Any] | None = None) -> None:
        self.statements: list[str] = []
        self.strict = strict
        self.answers = answers or {}

    def _note(self, sql: str) -> Any:
        self.statements.append(sql)
        if self.strict:
            assert not any(t in sql for t in MOVED), sql
        return next((v for k, v in self.answers.items() if k in sql), None)

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> Any:
        found = self._note(sql)
        return found[0] if isinstance(found, list) and found else found

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
        return list(self._note(sql) or [])

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        self._note(f"INSERT INTO {table}")


@pytest.fixture
def no_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    """ClickHouse-only: a Postgres statement fails the test."""
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")

    def refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refuse)


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    """The Postgres authority with a strict ClickHouse recorder as every module's client."""
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    ch = _Recorder(strict=True)
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    monkeypatch.setattr(machines, "get_client", lambda: ch)
    return ch


def _account(**row: Any) -> dict[str, Any]:
    return {
        "org": "acme",
        "name": "ci",
        "sa_subject": "sa:ci-1",
        "namespaces": ["docs"],
        "roles": ["writer"],
        "ttl_days": 0,
        "created_by": "alice@x.io",
        "created_at": datetime(2026, 1, 1),
        "expires_at": None,
        "revoked_at": None,
        "revoked_by": "",
        "kind": "service_account",
        "client": "",
        "inherit_creator_grants": True,
        "ns_roles": "{}",
        "lineage": ["alice@x.io"],
        "saves_to": "",
        **row,
    }


def _bot(**row: Any) -> machines.Machine:
    bot: dict[str, Any] = {
        "name": "triage",
        "org": "acme",
        "ns_roles": [("triage", "writer")],
        "public_keys": "",
        "issuer": "https://ci.example",
        "audience": "loom",
        "claims": {"repository": "acme/app"},
        "agent_claim": "",
        "jwks_uri": "",
        "max_token_s": 3600,
        "max_agents": 1000,
        "max_access_token_s": 3600,
        "platform_admin": False,
        **row,
    }
    return bot  # type: ignore[return-value]


# -- the tables --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "table,columns",
    [
        ("service_accounts", pg_service_accounts.COLUMNS),
        ("machine_identities", pg_machines.COLUMNS),
    ],
)
def test_a_postgres_table_keeps_the_clickhouse_columns_but_the_version(
    table: str, columns: tuple[str, ...]
) -> None:
    assert set(columns) == set(column_names(table)) - {"version"}


async def test_the_copy_pages_by_key_and_skips_a_row_postgres_cannot_store() -> None:
    ch = _Recorder(strict=False)
    await service_accounts._copy_page(ch, ["acme", "ci"], 5)
    await machines._copy_page(ch, "triage", 5)
    pages = "\n".join(ch.statements)
    assert "WHERE org > {org:String} OR (org = {org:String} AND name > {name:String})" in pages
    assert "ORDER BY org, name LIMIT {limit:UInt32}" in pages
    assert "WHERE name > {after:String} ORDER BY name LIMIT {limit:UInt32}" in pages

    class _Conn:
        def __init__(self) -> None:
            self.rows: list[dict[str, Any]] = []

        async def execute(self, sql: str, rows: list[dict[str, Any]]) -> str:
            self.rows.extend(rows)
            return f"INSERT 0 {len(rows)}"

    conn = _Conn()
    inserted = await pg_service_accounts.copy_rows(
        conn, [_account(), _account(name="bad\x00name"), _account(name="ok", lineage=["\ud800"])]
    )
    assert inserted == 1
    assert [r["name"] for r in conn.rows] == ["ci"]
    assert conn.rows[0]["created_at"] == "2026-01-01T00:00:00+00:00"
    conn = _Conn()
    inserted = await pg_machines.copy_rows(
        conn,
        [
            {**_bot(), "active": 1, "updated_by": "cli", "updated_at": datetime(2026, 1, 1)},
            {**_bot(name="x\x00"), "active": 1, "updated_by": "", "updated_at": datetime.now()},
        ],
    )
    assert inserted == 1
    assert [(r["name"], r["ns_roles"], r["active"], r["updated_at"]) for r in conn.rows] == [
        ("triage", [["triage", "writer"]], True, "2026-01-01T00:00:00+00:00")
    ]


# -- ClickHouse-only keeps its statements ---------------------------------------------------


async def test_clickhouse_only_reads_and_writes_clickhouse_alone(
    no_postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    ch = _Recorder(
        strict=False,
        answers={
            "inherit_creator_grants, kind, revoked_at": [
                {
                    **_account(),
                    "lineage_count": 1,
                    "subject_bytes": 20,
                    "bounded_creator": "a",
                    "bounded_lineage": [],
                }
            ],
            "SELECT * FROM loom.machine_identities": [{**_bot(), "active": 1}],
            "AS v FROM": [{"v": 1}],
        },
    )
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    monkeypatch.setattr(machines, "get_client", lambda: ch)
    service_accounts._creators.clear()
    service_accounts._inheriting_tokens.clear()
    assert await service_accounts.read_sa_creator("acme", "sa:ci-1") is not None
    await service_accounts.inheriting_tokens_of("acme", "alice@x.io")
    await service_accounts.agent_signup_tokens("acme", "docs")
    await service_accounts.hand_down_lineage("acme", "ci")
    assert await machines.get("triage") is not None
    await machines.naming("acme", "triage")
    await machines.save(_bot(), by="cli:root")
    await self_signup.refuse_empowered(ch, "acme", "bob@x.io")
    sent = "\n".join(ch.statements)
    assert "FROM loom.service_accounts FINAL" in sent
    assert "FROM loom.machine_identities FINAL" in sent
    assert "INSERT INTO loom.machine_identities" in sent
    # The name-in-use read is main's one statement, its token leg included.
    held = [q for q in ch.statements if "AS held" in q]
    assert held == [
        self_signup._HELD_ACCOUNTS
        + self_signup._HELD_TOKENS
        + self_signup._HELD_TASKS
        + self_signup._LIVE_ORG_ADMIN
    ]


def test_clickhouse_only_wires_the_census_probe() -> None:
    probe = otel_probes._state_gauge_probes()["agent_trusts_probe"]
    assert probe is not otel_probes._agent_trusts_read
    assert probe.__wrapped__ is otel_probes._probe_agent_trusts  # type: ignore[attr-defined]


# -- the Postgres authority ----------------------------------------------------------------


class _Accounts:
    """pg_service_accounts in memory, by (org, name)."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], dict[str, Any]] = {}
        self.written: list[dict[str, Any]] = []  # each row `upsert` was given

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        for name in (
            "get",
            "upsert",
            "revoke",
            "set_lineage",
            "creator_row",
            "inheriting_tokens",
            "made_by",
            "live_made_by",
            "made_below",
            "made_below_row",
            "name_holder",
            "made_by_person",
            "unrevoked_of",
        ):
            monkeypatch.setattr(pg_service_accounts, name, getattr(self, name))

    def _live(self, r: dict[str, Any]) -> bool:
        return r["expires_at"] is None or r["expires_at"] > datetime.now()

    async def get(self, org: str, name: str) -> dict[str, Any] | None:
        return self.rows.get((org, name))

    async def upsert(self, row: dict[str, Any]) -> None:
        self.written.append(dict(row))
        self.rows[(row["org"], row["name"])] = _account(**row)

    async def revoke(self, org: str, name: str, *, revoked_at: Any, revoked_by: str) -> None:
        row = self.rows[(org, name)]
        if row["revoked_at"] is None:
            row.update(revoked_at=revoked_at, revoked_by=revoked_by)

    async def set_lineage(self, org: str, name: str, lineage: list[str]) -> None:
        self.rows[(org, name)]["lineage"] = lineage

    async def creator_row(self, org: str, sa: str, **_: Any) -> dict[str, Any] | None:
        for r in self.rows.values():
            if r["org"] == org and r["sa_subject"] == sa:
                return {**r, "lineage_count": len(r["lineage"]), "subject_bytes": 10}
        return None

    async def inheriting_tokens(self, org: str, person: str, limit: int) -> list[str]:
        return [
            r["sa_subject"]
            for r in self.rows.values()
            if r["org"] == org
            and r["created_by"].lower() == person.lower()
            and r["inherit_creator_grants"]
            and r["revoked_at"] is None
        ]

    async def made_by(self, subjects: list[str]) -> list[dict[str, Any]]:
        return [
            {**r, "live": r["revoked_at"] is None}
            for r in self.rows.values()
            if (r["created_by"] in subjects or set(r["lineage"]) & set(subjects)) and self._live(r)
        ]

    async def live_made_by(self, org: str, name: str, subjects: list[str]) -> Any:
        r = self.rows.get((org, name))
        found = r is not None and r["revoked_at"] is None and self._live(r)
        return (
            r
            if found and (r["created_by"] in subjects or set(r["lineage"]) & set(subjects))
            else None
        )

    def _below(self, r: dict[str, Any], org: str, by: str, above: list[str]) -> bool:
        return (
            r["org"] == org
            and (r["created_by"] == by or by in r["lineage"])
            and not set(above) <= set(r["lineage"])
        )

    async def made_below(self, org: str, by: str, above: list[str]) -> list[str]:
        return [r["name"] for r in self.rows.values() if self._below(r, org, by, above)]

    async def made_below_row(self, org: str, name: str, by: str, above: list[str]) -> Any:
        r = self.rows.get((org, name))
        return r if r is not None and self._below(r, org, by, above) else None

    async def name_holder(self, org: str, name: str) -> str | None:
        r = self.rows.get((org, name))
        return r["created_by"] if r and r["revoked_at"] is None and self._live(r) else None

    async def made_by_person(self, org: str, person: str) -> bool:
        return any(
            r["org"] == org and r["created_by"].lower() == person and r["revoked_at"] is None
            for r in self.rows.values()
        )

    async def unrevoked_of(self, org: str, subjects: list[str]) -> list[str]:
        return [
            r["sa_subject"]
            for r in self.rows.values()
            if r["org"] == org and r["created_by"].lower() in subjects and r["revoked_at"] is None
        ]


@pytest.fixture
def accounts(monkeypatch: pytest.MonkeyPatch, postgres: _Recorder) -> _Accounts:
    store = _Accounts()
    store.install(monkeypatch)

    @contextlib.asynccontextmanager
    async def held(*_: Any) -> AsyncIterator[None]:
        yield

    monkeypatch.setattr("server.auth.grant_claims.service_account_change", held)
    service_accounts._creators.clear()
    service_accounts._inheriting_tokens.clear()
    return store


async def test_the_gates_reads_the_lineage_hand_down_and_a_revocation_pass_are_postgres(
    accounts: _Accounts, postgres: _Recorder, monkeypatch: pytest.MonkeyPatch
) -> None:
    await accounts.upsert(_account())
    creator = await service_accounts.read_sa_creator("acme", "sa:ci-1")
    assert creator is not None and creator.subject == "alice@x.io" and creator.inherits
    assert await service_accounts.inheriting_tokens_of("acme", "Alice@x.io") == {"sa:ci-1"}

    # A new token under a name another token held hands the lineage down first.
    await accounts.upsert(_account(name="child", sa_subject="sa:child-1", created_by="sa:ci-1"))
    await service_accounts.hand_down_lineage("acme", "ci")
    assert accounts.rows[("acme", "child")]["lineage"] == ["alice@x.io", "sa:ci-1"]
    assert await me_service_accounts._name_holder("acme", "ci") == "alice@x.io"

    async def no_cutoffs(subjects: list[str], **_: Any) -> dict[str, int | None]:
        return {s: None for s in subjects if s == "alice@x.io"}

    monkeypatch.setattr("server.auth.revocation.cutoffs", no_cutoffs)
    dead = await service_accounts.revoke_created_by(["alice@x.io"], revoked_by="scim")
    assert dead == {"sa:ci-1", "sa:child-1"}
    assert all(r["revoked_at"] is not None for r in accounts.rows.values())
    assert await token_grants._unrevoked_tokens_of("acme", ["alice@x.io"], ch=postgres) == []
    assert postgres.statements == []


async def test_a_token_is_minted_and_revoked_by_its_own_routes_in_postgres(
    accounts: _Accounts, postgres: _Recorder, monkeypatch: pytest.MonkeyPatch
) -> None:
    delegated = Delegated(
        org="acme",
        namespaces=["docs"],
        roles=["writer"],
        ns_roles={"docs": "writer"},
        write_namespaces=None,
        read_scope="",
        read_user_id="",
        ttl_seconds=None,
        parents=[],
        parent_subjects=[],
        parent_iats=[],
        creator="alice@x.io",
        is_service_account=False,
    )
    now = datetime(2026, 1, 1)
    await me_service_accounts.save_token(
        "ci", "sa:ci-1", delegated, created_by="alice@x.io", now=now
    )
    assert accounts.written == [
        {
            **_account(created_at=now, ns_roles='{"docs": "writer"}'),
            "kind": "service_account",
        }
    ]

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)

    async def caller(request: Any) -> tuple[str, str]:
        return "alice@x.io", "acme"

    async def made_by_caller(org: str, subject: str, created_by: str) -> bool:
        return created_by == subject

    revoked: list[str] = []

    async def revoke(token_id: str, **_: Any) -> dict[str, Any]:
        revoked.append(token_id)
        return {}

    async def no_grants(org: str, sa_subject: str, **_: Any) -> int:
        return 0

    monkeypatch.setattr(me_callers, "require_authed_caller", caller)
    monkeypatch.setattr(me_callers, "made_by_caller", made_by_caller)
    monkeypatch.setattr("server.auth.revocation.revoke", revoke)
    monkeypatch.setattr(token_grants, "revoke_token_grants", no_grants)
    answer = await me_service_accounts.me_service_accounts_revoke(cast(Any, None), {"name": "ci"})
    assert answer["revoked"] and revoked == ["sa:ci-1"]
    row = accounts.rows[("acme", "ci")]
    assert row["revoked_at"] is not None and row["revoked_by"] == "alice@x.io"
    assert postgres.statements == []


async def test_the_agent_sign_up_writes_its_token_row_in_postgres(
    accounts: _Accounts, postgres: _Recorder, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    async def hashed(code: str) -> str:
        return "hash"

    class _Directory:
        async def in_use(self, *_a: Any, **_k: Any) -> bool:
            return False

    monkeypatch.setattr(self_signup, "get_client", lambda: postgres)
    monkeypatch.setattr(self_signup, "provision_account", nothing)
    monkeypatch.setattr(self_signup, "mint_token", lambda **_: "token")
    monkeypatch.setattr(self_signup, "hash_claim_code_off_loop", hashed)
    monkeypatch.setattr(self_signup, "directory", _Directory)
    monkeypatch.setattr(self_signup, "_base_url", lambda request: "https://loom.test")
    monkeypatch.setattr(grant_cache, "changed", nothing)
    answer = await self_signup._provision_agent(
        self_signup.AgentSignupInput(name="scout", ttl_days=None), cast(Any, None), "acme", "scout"
    )
    assert accounts.written == [
        {
            "org": "acme",
            "name": f"{self_signup.AGENT_NAME_PREFIX}scout",
            "sa_subject": answer.subject,
            "namespaces": ["scout"],
            "roles": ["writer"],
            "ttl_days": 0,
            "created_by": "scout",
            "created_at": accounts.written[0]["created_at"],
            "expires_at": None,
            "revoked_at": None,
            "revoked_by": "",
            "kind": "agent",
            "client": self_signup.AGENT_CLIENT,
            "inherit_creator_grants": False,
            "ns_roles": '{"scout": "writer"}',
        }
    ]
    # ClickHouse is sent the namespace's grant, and nothing on the moved tables.
    assert "INSERT INTO loom.namespace_grants" in postgres.statements


async def test_an_agent_name_holding_a_nul_is_refused_before_any_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "postgres")

    class _Allowed:
        async def allow(self, key: str) -> bool:
            return True

    def written(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a write for a name refused")

    monkeypatch.setattr(self_signup, "_signup_gate", lambda: None)
    monkeypatch.setattr(self_signup, "_agent_signups", _Allowed())
    monkeypatch.setattr(self_signup.tenancy, "ensure_held", written)
    monkeypatch.setattr(self_signup, "_provision_agent", written)
    request = cast(Any, type("_Request", (), {"client": None})())
    with pytest.raises(HTTPException) as refused:
        await self_signup.agent_signup(self_signup.AgentSignupInput(name="scout\x00"), request)
    assert refused.value.status_code == 422


async def test_the_name_in_use_read_asks_the_token_leg_in_postgres(
    accounts: _Accounts, postgres: _Recorder
) -> None:
    await self_signup.refuse_empowered(postgres, "acme", "carol@x.io")
    assert [q for q in postgres.statements if "AS held" in q] == [
        self_signup._HELD_ACCOUNTS + self_signup._HELD_TASKS
    ]
    await accounts.upsert(_account(name="c", created_by="Carol@x.io"))
    with pytest.raises(Exception, match="carol@x.io"):
        await self_signup.refuse_empowered(postgres, "acme", "carol@x.io")


async def test_the_token_list_reads_its_accounts_from_postgres_and_the_rest_from_clickhouse(
    postgres: _Recorder, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Any] = []

    async def listed_for(
        org: str, subs: list[str], admin: list[str], limit: int
    ) -> list[dict[str, Any]]:
        seen.append((org, subs, admin, limit))
        return [_account()]

    monkeypatch.setattr(pg_service_accounts, "listed_for", listed_for)
    postgres.answers = {
        "FROM loom.namespace_grants FINAL": [{"namespace": "docs"}],
        "FROM loom.subject_last_seen": [{"subject": "sa:ci-1", "last_used": datetime(2026, 2, 1)}],
    }
    rows = await me_service_accounts._listed_postgres("acme", ["alice@x.io"])
    assert seen == [("acme", ["alice@x.io"], ["docs"], me_service_accounts.LIST_MAX)]
    assert rows[0]["last_used_at"] == datetime(2026, 2, 1)
    last_used = next(q for q in postgres.statements if "subject_last_seen" in q)
    assert "subject IN {subjects:Array(String)}" in last_used


async def test_a_bot_is_read_saved_and_found_by_issuer_in_postgres(
    postgres: _Recorder, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows: dict[str, dict[str, Any]] = {}

    async def save(row: dict[str, Any]) -> None:
        rows[row["name"]] = dict(row)  # one row a name, whichever org

    async def get(name: str, *, active_only: bool) -> dict[str, Any] | None:
        row = rows.get(name)
        return row if row is not None and (row["active"] or not active_only) else None

    async def of_issuer(issuer: str) -> list[dict[str, Any]]:
        return [r for r in rows.values() if r["issuer"] == issuer and r["active"]]

    async def active(name: str) -> bool | None:
        return None if name not in rows else bool(rows[name]["active"])

    for fn in (save, get, of_issuer, active):
        monkeypatch.setattr(pg_machines, fn.__name__, fn)
    await machines.save(_bot(), by="cli:root")
    await machines.save(_bot(org="other"), by="cli:root")
    found = await machines.get("triage")
    assert found is not None and found["org"] == "other"

    # An exchange that names no client finds the trust by the token's issuer.
    now = int(time.time())
    claims = {"iss": "https://ci.example", "aud": "loom", "sub": "repo", "iat": now}
    claims |= {"exp": now + 60, "repository": "acme/app"}
    token = jwt.encode(claims, "k" * 32, algorithm="HS256")

    async def signed(token: str, m: machines.Machine) -> dict[str, Any]:
        return dict(jwt.decode(token, options={"verify_signature": False}))

    monkeypatch.setattr(machines, "_signed", signed)
    trust, taken = await machines.verify_any_workload(token)
    assert (trust["name"], trust["org"], taken["sub"]) == ("triage", "other", "repo")
    await machines.save(_bot(org="other"), by="cli:root", active=False)
    assert await machines.get("triage") is None
    assert await machines.get("triage", active_only=False) is not None

    decision = scim_people._Decision("other", "p", "", scim_people._now() + 10)
    with pytest.raises(scim_people._Refused):
        await decision.ancestors("sa:triage")
    assert postgres.statements == []


async def test_scim_ancestry_refuses_a_revoked_or_expired_token_from_postgres(
    accounts: _Accounts, postgres: _Recorder, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def no_bot(name: str) -> None:
        return None

    monkeypatch.setattr(pg_machines, "active", no_bot)
    decision = scim_people._Decision("acme", "p", "", scim_people._now() + 10)
    await accounts.upsert(_account())
    assert await decision.ancestors("sa:ci-1") == ["alice@x.io", "alice@x.io"]
    await accounts.upsert(_account(expires_at=datetime.now() - timedelta(days=1)))
    with pytest.raises(scim_people._Refused):
        await decision.ancestors("sa:ci-1")
    await accounts.upsert(_account(revoked_at=datetime.now()))
    with pytest.raises(scim_people._Refused):
        await decision.ancestors("sa:ci-1")


# -- the agent-trust gauges ------------------------------------------------------------------


def test_the_agent_trust_series_count_as_the_clickhouse_statement_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "otel_trust_surge_agents", 2)
    trusts = [("acme", "fleet", 3), ("acme", "idle", 5), ("beta", "fleet", 1)]
    marks = {("acme", "machine:fleet"): (3, 2), ("beta", "machine:fleet"): (1, 0)}
    series = otel_probes._agent_trust_series(trusts, marks)
    assert {k: v[0][0] for k, v in series.items()} == {
        "agent_trust_agents": 4.0,
        "agent_trusts_at_cap": 2.0,
        "agent_trusts": 3.0,
        "agent_trusts_surging": 1.0,
    }


async def test_the_worker_reads_the_trusts_once_a_period_and_only_its_process_exports(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(otel_probes, "_agent_trusts", None)
    monkeypatch.setattr(otel_probes, "_agent_trusts_tried", 0.0)
    probe = otel_probes._state_gauge_probes()["agent_trusts_probe"]
    assert probe is otel_probes._agent_trusts_read
    assert probe() is None and not probe.reads_here()  # type: ignore[attr-defined]

    async def agent_trusts() -> list[dict[str, Any]]:
        return [{"org": "acme", "name": "fleet", "max_agents": 3}]

    monkeypatch.setattr(pg_machines, "agent_trusts", agent_trusts)
    ch = _Recorder(
        strict=True,
        answers={
            "ARRAY JOIN tags": [{"org": "acme", "mark": "machine:fleet", "made": 3, "recent": 0}]
        },
    )
    await otel_probes.read_agent_trusts(ch)
    await otel_probes.read_agent_trusts(ch)
    assert len(ch.statements) == 1  # once a period
    assert "{" not in ch.statements[0].replace("{window:UInt32}", "")  # binds no list
    assert probe()["agent_trusts_at_cap"] == [(1.0, {})]  # type: ignore[index]
    # A reading older than two periods is no longer exported.
    series, _ = otel_probes._agent_trusts  # type: ignore[misc]
    old = time.monotonic() - 2 * otel_probes.AGENT_TRUSTS_PERIOD_S - 1
    monkeypatch.setattr(otel_probes, "_agent_trusts", (series, old))
    assert probe() is None


# -- the copy pending -------------------------------------------------------------------------


def _guarded(module: ModuleType) -> dict[str, bool]:
    """Each public function of `module` but the copy's, and whether it first awaits
    `pg_copy.ready` (after its docstring)."""
    tree = ast.parse(inspect.getsource(module))
    found = {}
    for node in tree.body:
        if not isinstance(node, ast.AsyncFunctionDef) or node.name.startswith("_"):
            continue
        if node.name == "copy_rows":
            continue
        body = node.body[1:] if ast.get_docstring(node) else node.body
        first = ast.unparse(body[0]) if body else ""
        found[node.name] = first.startswith("await pg_copy.ready(")
    return found


@pytest.mark.parametrize(
    "module", [pg_service_accounts, pg_machines, tasks_accounts, insights_accounts]
)
def test_every_function_on_a_moved_table_first_checks_its_copy(module: ModuleType) -> None:
    guarded = _guarded(module)
    assert guarded and all(guarded.values()), guarded


@pytest.fixture
def pending(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The Postgres authority with every copy pending: the copies asked after, and any
    other Postgres statement fails the test."""
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_copy, "_done", set())
    asked: list[str] = []

    async def require_copied(name: str) -> None:
        asked.append(name)
        raise pg_copy.CopyPending(name)

    def refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a Postgres statement while the copy is pending")

    monkeypatch.setattr(pg_copy, "require_copied", require_copied)
    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refuse)
    return asked


async def test_what_the_commands_read_and_write_refuses_while_the_copy_is_pending(
    pending: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    ch = _Recorder(strict=True)
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    # `loom revoke-token --subject`'s marking, `loom cell scim`'s services and registered
    # bots, `loom instance export`'s two sections and `loom bot list`.
    with pytest.raises(pg_copy.CopyPending):
        await service_accounts.revoke_created_by(["alice@x.io"], revoked_by="cli")
    with pytest.raises(pg_copy.CopyPending):
        await cell_scim._services_page(None, time.monotonic() + 30)
    with pytest.raises(pg_copy.CopyPending):
        await pg_machines.active("triage")
    for rows in (pg_service_accounts.export_rows(["acme"]), pg_machines.export_rows(["acme"])):
        with pytest.raises(pg_copy.CopyPending):
            await anext(rows)
    with pytest.raises(pg_copy.CopyPending):
        await machines.listed()
    assert set(pending) == {pg_service_accounts.COPY_NAME, pg_machines.COPY_NAME}
    assert ch.statements == []


async def test_a_copy_found_done_is_not_asked_after_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pg_copy, "_done", set())
    asked: list[str] = []

    async def require_copied(name: str) -> None:
        asked.append(name)

    monkeypatch.setattr(pg_copy, "require_copied", require_copied)
    for _ in range(3):
        await pg_copy.ready("service_accounts")
    assert asked == ["service_accounts"]


# -- the commands ----------------------------------------------------------------------------


@pytest.mark.parametrize("command", ["create", "disable", "list"])
def test_a_bot_command_refuses_in_one_line_while_the_copy_is_pending(
    pending: list[str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: str,
) -> None:
    def connected(run: Any, **_: Any) -> int:
        import asyncio

        return asyncio.run(run(None))

    async def not_revoked(subject: str) -> bool:
        return False

    @contextlib.asynccontextmanager
    async def held(*_: Any) -> AsyncIterator[None]:
        yield

    monkeypatch.setattr(bots, "run_connected", connected)
    monkeypatch.setattr("server.auth.revocation.revoked_outright", not_revoked)
    monkeypatch.setattr("server.identity.app.account_admin.bot_change", held)
    monkeypatch.setattr("server.identity.app.account_admin.account_change", held)
    monkeypatch.setattr("server.identity.app.account_admin.trusts_change", held)

    async def active(org: str, namespace: str) -> bool:
        return True

    monkeypatch.setattr("server.identity.store.namespaces.is_active", active)
    funcs = {"create": bots._cmd_create, "disable": bots._cmd_disable, "list": bots._cmd_list}
    args = argparse.Namespace(
        cmd="bot",
        func=funcs[command],
        name="triage",
        org="acme",
        namespace_role=["triage=writer"],
        public_key=None,
        generate_key=None,
        issuer="https://ci.example",
        audience="loom",
        claim=["repository=acme/app"],
        agent_claim="",
        jwks_uri="",
        max_token_age=3600,
        max_agents=1000,
        max_access_token_ttl=3600,
        platform_admin=False,
        replace=False,
    )
    assert dispatch._dispatch(args) == 2
    err = capsys.readouterr().err.strip().splitlines()
    assert len(err) == 1 and "loom.machine_identities" in err[0] and "loom migrate" in err[0]
