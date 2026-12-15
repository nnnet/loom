"""End-to-end dispatch tests for /v1/admin/* endpoints.

These tests mount the admin router on a minimal FastAPI app and use
FastAPI's TestClient to hit each endpoint. The admin_repo functions
they call are monkey-patched to return canned data — no live
ClickHouse required.

The point is to cover the dispatch path that unit-testing the input
model and the repo function separately can't catch:
  - input model validation rejects bad payloads with 422
  - the handler builds the output dict in the right shape
  - the output model accepts that shape and returns 200 JSON
  - response shape matches what older SDK callers expect (key names
    + types unchanged)
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.core.ch import current_query_tag
from server.insights.app.admin_routes import admin_router, org_admin_router
from server.insights.store import admin as admin_repo

# The overrides an admin route wrote to loom.runtime_overrides, in order.
persisted: list[tuple[str, tuple, object]] = []
# The query tag each of those writes ran under.
write_tags: list[str] = []


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """A TestClient over a minimal app mounting admin_router. Each test
    monkey-patches the admin_repo functions it exercises.

    Runs with auth disabled: the whole admin router is gated by a
    bearer+role dependency (see tests/unit/test_admin_authority.py for
    that contract); these tests cover the dispatch path behind the gate."""
    from server import settings as settings_mod

    monkeypatch.setattr(settings_mod.settings, "auth_required", False)
    persisted.clear()
    write_tags.clear()

    async def put(kind: str, key: tuple, value: object = None) -> None:
        persisted.append((kind, key, value))
        write_tags.append(current_query_tag())

    async def clear(kind: str, key: tuple) -> None:
        persisted.append((kind, key, None))
        write_tags.append(current_query_tag())

    async def load() -> dict[str, dict[tuple, object]]:
        stored: dict[str, dict[tuple, object]] = {}
        for kind, key, value in persisted:
            stored.setdefault(kind, {})[key] = value
        return {
            kind: {k: v for k, v in rows.items() if v is not None} for kind, rows in stored.items()
        }

    monkeypatch.setattr("server.core.runtime_overrides.put", put)
    monkeypatch.setattr("server.core.runtime_overrides.clear", clear)
    monkeypatch.setattr("server.core.runtime_overrides.load", load)
    app = FastAPI()
    app.include_router(admin_router)
    app.include_router(org_admin_router)
    return TestClient(app)


# ----------------------------------------------------------------------
# Tests
# ----------------------------------------------------------------------


def test_schema_status_returns_drift_shape(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake() -> list[str]:
        return ["memory", "audit_log"]

    monkeypatch.setattr(admin_repo, "list_loom_tables", fake)
    r = client.get("/v1/admin/schema.status")
    assert r.status_code == 200
    body = r.json()
    assert "expected" in body
    assert "present" in body
    assert "missing" in body
    assert "drift" in body


@pytest.mark.parametrize(
    ("missing_view", "extra_view"),
    [
        (None, False),
        ("analysis_agent_events", False),
        ("analysis_ordinary_agent_events", False),
        (None, True),
    ],
)
def test_schema_status_accounts_for_boot_views_and_keeps_missing_and_extra_drift(
    client, monkeypatch, tmp_path, missing_view, extra_view
):
    from server.insights.app import admin_routes
    from server.insights.domain.analysis import EVENT_VIEWS

    (tmp_path / "001_base.sql").write_text("CREATE TABLE loom.memory (value UInt8);")
    monkeypatch.setattr(admin_routes, "MIGRATIONS_DIR", tmp_path)
    present = ["memory", "_migration_lock", *(view for view in EVENT_VIEWS if view != missing_view)]
    if extra_view:
        present.append("unexpected_view")

    async def listed():
        return present

    monkeypatch.setattr(admin_repo, "list_loom_tables", listed)
    response = client.get("/v1/admin/schema.status")
    assert response.status_code == 200
    body = response.json()
    assert set(EVENT_VIEWS) <= set(body["expected"])
    assert body["missing"] == ([missing_view] if missing_view else [])
    assert body["extra"] == (["unexpected_view"] if extra_view else [])
    assert body["drift"] is bool(missing_view or extra_view)


def test_schema_status_on_lite_expects_no_analyst_views(client, monkeypatch, tmp_path):
    # Only the analyst user's setup writes them, and chDB has no analyst user.
    from server.insights.app import admin_routes
    from server.settings import settings

    (tmp_path / "001_base.sql").write_text("CREATE TABLE loom.memory (value UInt8);")
    monkeypatch.setattr(admin_routes, "MIGRATIONS_DIR", tmp_path)
    monkeypatch.setattr(settings, "storage", "chdb")

    async def listed():
        return ["memory", "_migration_lock"]

    monkeypatch.setattr(admin_repo, "list_loom_tables", listed)
    body = client.get("/v1/admin/schema.status").json()
    assert (body["missing"], body["extra"], body["drift"]) == ([], [], False)


@pytest.mark.parametrize(
    ("postgres", "missing"), [(True, []), (False, ["memory_code_link_queue_mv"])]
)
def test_schema_status_counts_a_missing_link_queue_view_as_drift_only_in_clickhouse_only(
    client, monkeypatch, tmp_path, postgres, missing
):
    # The Postgres authority drops the view once the code-link worker's first pass has run.
    from server.core import pg
    from server.insights.app import admin_routes
    from server.insights.domain.analysis import EVENT_VIEWS

    (tmp_path / "001_base.sql").write_text(
        "CREATE TABLE loom.memory (value UInt8);\n"
        "CREATE TABLE loom.memory_code_link_queue (value UInt8);\n"
        "CREATE MATERIALIZED VIEW loom.memory_code_link_queue_mv TO loom.memory_code_link_queue"
        " AS SELECT value FROM loom.memory;"
    )
    monkeypatch.setattr(admin_routes, "MIGRATIONS_DIR", tmp_path)
    monkeypatch.setattr(pg, "enabled", lambda: postgres)

    async def listed():
        return ["memory", "memory_code_link_queue", "_migration_lock", *EVENT_VIEWS]

    monkeypatch.setattr(admin_repo, "list_loom_tables", listed)
    body = client.get("/v1/admin/schema.status").json()
    assert (body["missing"], body["extra"], body["drift"]) == (missing, [], bool(missing))


def test_audit_summary_default_window(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        # One event type in two orgs: the answer sums them.
        return [
            {
                "org": org,
                "event_type": "memory.set",
                "cnt": cnt,
                "first_ts": datetime(2026, 5, 17, 12, first, tzinfo=UTC),
                "last_ts": datetime(2026, 5, 17, 12, last, tzinfo=UTC),
            }
            for org, cnt, first, last in (("dev", 40, 1, 5), ("acme", 2, 0, 3))
        ]

    monkeypatch.setattr(admin_repo, "audit_summary", fake)
    r = client.post("/v1/admin/audit.summary", json={})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["total"] == 42
    assert body["since_seconds"] == 86400
    assert len(body["rows"]) == 1
    assert body["rows"][0]["event_type"] == "memory.set"
    assert body["rows"][0]["count"] == 42
    assert body["rows"][0]["first_ts"].startswith("2026-05-17T12:00")
    assert body["rows"][0]["last_ts"].startswith("2026-05-17T12:05")


def test_audit_summary_rejects_out_of_range_since(client: TestClient) -> None:
    """since_seconds bound is 90 days. A 100-day value must 422 at
    input-validation, not silently truncate."""
    r = client.post(
        "/v1/admin/audit.summary",
        json={"since_seconds": 100 * 86400},
    )
    assert r.status_code == 422


def test_events_tail_filters_thread_through(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    async def fake(
        since_seconds: int,
        limit: int,
        *,
        orgs: list[str] | None = None,
        filters: dict[str, Any] | None = None,
        operator: bool = False,
    ) -> list[dict[str, Any]]:
        captured["since"] = since_seconds
        captured["limit"] = limit
        captured["orgs"] = orgs
        captured["filters"] = filters
        captured["operator"] = operator
        return []

    monkeypatch.setattr(admin_repo, "events_tail", fake)
    r = client.post(
        "/v1/admin/events.tail",
        json={
            "since_seconds": 120,
            "limit": 5,
            "org": "clickhouse",
            "agent": "bot",
            "success": False,
        },
    )
    assert r.status_code == 200
    assert captured["operator"] is False
    assert captured["since"] == 120
    assert captured["limit"] == 5
    assert captured["orgs"] == ["clickhouse"]
    assert captured["filters"] == {"agent": "bot", "success": False}


def test_the_tail_types_the_pack_size_and_nulls_the_rest(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a pack row's size is not answered as an integer and a map of integers,
    or a row that recorded no size answers anything but null for both."""
    from datetime import UTC, datetime

    row = {
        "ts": datetime(2026, 1, 1, tzinfo=UTC),
        "org": "clickhouse",
        "namespace": "home",
        "agent": "bot",
        "latency_ms": 12,
        "success": True,
        "error_code": "",
        "request_id": "r",
        "trace_id": "",
    }
    sections = {"other_namespaces": 400, "memories": 310}

    async def fake(*_: Any, **__: Any) -> list[dict[str, Any]]:
        return [
            {**row, "operation": "context.pack", "pack_tokens": 910, "pack_sections": sections},
            {**row, "operation": "memory.set", "pack_tokens": None, "pack_sections": {}},
        ]

    monkeypatch.setattr(admin_repo, "events_tail", fake)
    r = client.post("/v1/admin/events.tail", json={"org": "clickhouse"})
    assert r.status_code == 200, r.text
    pack, other = r.json()["rows"]
    assert pack["pack_tokens"] == 910 and pack["pack_sections"] == sections
    assert other["pack_tokens"] is None and other["pack_sections"] is None


def test_budget_set_install(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.observability import budgets

    monkeypatch.setattr(
        budgets,
        "get_overrides",
        lambda: type("X", (), {"set": lambda s, op, ms: None, "clear": lambda s, op: None})(),
    )
    r = client.post(
        "/v1/admin/budget.set",
        json={"op": "memory.set", "budget_ms": 50},
    )
    assert r.status_code == 200
    body = r.json()
    # Pydantic v2 with default config emits the full output schema
    # (including the nullable `cleared` field as null). Older SDK
    # clients that ignore unknown nulls keep working; new clients see
    # the canonical shape advertised in the OpenAPI doc.
    assert body["ok"] is True
    assert body["op"] == "memory.set"
    assert persisted == [("budget.op", ("memory.set",), 50)]
    assert body["budget_ms"] == 50
    assert body.get("cleared") in (None, False)


def test_budget_set_clear_omits_budget_ms(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.observability import budgets

    monkeypatch.setattr(
        budgets,
        "get_overrides",
        lambda: type("X", (), {"set": lambda s, op, ms: None, "clear": lambda s, op: None})(),
    )
    r = client.post(
        "/v1/admin/budget.set",
        json={"op": "memory.set", "clear": True},
    )
    assert r.status_code == 200
    assert r.json()["cleared"] is True
    assert persisted == [("budget.op", ("memory.set",), None)]


def test_budget_set_missing_budget_ms_when_not_clear(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The handler explicitly raises 422 if budget_ms is missing and
    clear=false. Pydantic accepts the request (clear default false,
    budget_ms optional); the explicit check inside the handler
    catches it."""
    from server.observability import budgets

    monkeypatch.setattr(
        budgets,
        "get_overrides",
        lambda: type("X", (), {"set": lambda s, op, ms: None, "clear": lambda s, op: None})(),
    )
    r = client.post(
        "/v1/admin/budget.set",
        json={"op": "memory.set"},
    )
    assert r.status_code == 422
    assert "budget_ms required" in r.text


def test_ratelimit_set_exactly_one_of_ns_or_org(client: TestClient) -> None:
    # Neither set → 422.
    r = client.post(
        "/v1/admin/ratelimit.set",
        json={"op_class": "memory", "capacity": 10, "rate": 1},
    )
    assert r.status_code == 422
    # Both set → 422.
    r2 = client.post(
        "/v1/admin/ratelimit.set",
        json={
            "namespace": "ns",
            "org": "clickhouse",
            "op_class": "memory",
            "capacity": 10,
            "rate": 1,
        },
    )
    assert r2.status_code == 422


def test_fleet_cost_group_by_literal_validation(client: TestClient) -> None:
    """group_by is a Literal['namespace', 'agent', 'org']; an invalid
    value 422s at input validation."""
    r = client.post(
        "/v1/admin/fleet.cost",
        json={"group_by": "user"},
    )
    assert r.status_code == 422


def test_token_mint_minimum_namespaces(client: TestClient) -> None:
    """namespaces must have at least one entry."""
    r = client.post(
        "/v1/admin/token.mint",
        json={"name": "x", "org": "y", "namespaces": []},
    )
    assert r.status_code == 422


def test_token_mint_happy_path_when_auth_not_required(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When LOOM_AUTH_REQUIRED=false, anyone can mint (dev mode), and the token
    is saved to the token list like any other."""
    from server import settings as settings_mod

    monkeypatch.setattr(settings_mod.settings, "auth_required", False)
    from server.auth import jwt as jwt_mod

    saved: list[dict] = []

    class _CH:
        async def query_one(self, sql: str, params: object = None) -> dict[str, int] | None:
            if "max(version)" in sql:  # a new token's version, past its name's rows
                return {"v": time.time_ns()}
            return None

        async def query_all(self, sql: str, params: object = None) -> list[dict]:
            return []  # the directory holds no kinds: every namespace is memory

        async def insert(self, table: str, rows: list[dict], **kw: object) -> None:
            saved.extend(rows)

    monkeypatch.setattr(jwt_mod, "mint_token", lambda **kwargs: "jwt-x")

    async def no_restricted(*a: object, **_k: object) -> list[str]:
        return []

    async def no_code(*a: object) -> object:
        return lambda o, n: False

    monkeypatch.setattr("server.core.ch.get_client", lambda: _CH())
    monkeypatch.setattr("server.identity.app.token_grants.grant_restricted_to_token", no_restricted)
    monkeypatch.setattr("server.identity.app.token_grants.code_namespace_predicate", no_code)
    r = client.post(
        "/v1/admin/token.mint",
        json={
            "name": "alice-bot",
            "org": "clickhouse",
            "namespaces": ["personal-alice"],
        },
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["token"] == "jwt-x"
    assert body["roles"] == ["writer"] and body["ttl_seconds"] == 90 * 86400
    assert body["subject"].startswith("sa:alice-bot-")
    assert [row["sa_subject"] for row in saved] == [body["subject"]]
    # A list token saves to its one writable entry, recorded on its row.
    assert body["saves_to"] == saved[0]["saves_to"] == "personal-alice"
    # A `*` token minted with auth off has no creator, so no home before `*`: it names none.
    r = client.post(
        "/v1/admin/token.mint",
        json={"name": "alice-all", "org": "clickhouse", "namespaces": ["personal-alice", "*"]},
    )
    assert r.status_code == 200, r.text
    assert r.json()["saves_to"] == ""


def test_customer_list_endpoint_removed(client: TestClient) -> None:
    """customer_id admin surface is removed from the active API."""
    r = client.post(
        "/v1/admin/customer.list",
        json={"org": "clickhouse"},  # missing namespace
    )
    assert r.status_code == 404


def test_namespace_adopt_stays_inside_the_admins_org(monkeypatch: pytest.MonkeyPatch) -> None:
    """An org's admin adopts orphaned namespaces of that org only, as token.mint mints only
    there: a grant written into another org would make the caller its admin."""
    import asyncio

    from fastapi import HTTPException

    from server.auth.jwt import AuthInfo
    from server.insights.app import admin_models
    from server.insights.app import admin_routes as admin
    from server.operations.base import Role

    async def other_org_admin(_request: object) -> AuthInfo:
        return AuthInfo(
            subject="eve",
            org="acme",
            namespaces=("*",),
            roles=(Role.ORG_ADMIN,),
            is_service_account=False,
        )

    def no_client() -> object:
        raise AssertionError("refused before any read or write")

    monkeypatch.setattr(admin, "require_org_admin", other_org_admin)
    monkeypatch.setattr("server.core.ch.get_client", no_client)
    inp = admin_models.NamespaceAdoptInput(org="globex", namespace="ops", new_admin="eve")
    with pytest.raises(HTTPException) as err:
        asyncio.run(admin.admin_namespace_adopt(object(), inp))  # type: ignore[arg-type]
    assert err.value.status_code == 403


def _adopt(
    monkeypatch: pytest.MonkeyPatch,
    namespace: str,
    *,
    directory: str = "read",
    granted: bool = False,
    claim: tuple[str, ...] = ("*",),
) -> Any:
    """Run namespace.adopt as an org admin of acme, its token's claim `claim`, whose
    directory holds `ops` and the restricted `repo-secret`; the caller holds a
    direct admin grant on the latter only when `granted`. The restricted gate
    itself decides."""
    import asyncio
    from datetime import datetime

    from server.auth.directory import ClassificationUnavailable
    from server.auth.jwt import AuthInfo
    from server.identity.app import grants, registration
    from server.identity.app import namespace_classification as nc
    from server.insights.app import admin_models
    from server.insights.app import admin_routes as admin
    from server.operations.base import Role

    async def org_admin(_request: object) -> AuthInfo:
        return AuthInfo(
            subject="eve",
            org="acme",
            namespaces=claim,
            roles=(Role.ORG_ADMIN,),
            is_service_account=False,
        )

    async def row(org: str, ns: str, **_: object) -> dict[str, str] | None:
        known = ("ops", "repo-secret", "col-u-alice", "just-restricted")
        if ns not in known:
            return None
        # restricted on another replica after this one's classification snapshot
        fresh = "restricted" if ns == "just-restricted" else "standard"
        return {"org": org, "namespace": ns, "classification": fresh}

    async def is_restricted(org: str, ns: str) -> bool:
        if directory == "unreadable":
            raise ClassificationUnavailable(org)
        return ns == "repo-secret"

    async def direct_grant(org: str, ns: str, subject: str) -> Role | None:
        return Role.ADMIN if granted and ns in ("repo-secret", "just-restricted") else None

    adopted: list[tuple[str, str, str]] = []

    async def adopt(org: str, ns: str, new_admin: str, *, actor: str) -> datetime | None:
        if granted and ns in ("repo-secret", "just-restricted"):
            return None  # the caller's own grant is an active admin: nothing written
        assert ns == "ops", "a refused adoption writes nothing"
        adopted.append((org, ns, new_admin))
        return datetime(2026, 1, 1)

    monkeypatch.setattr(admin, "require_org_admin", org_admin)
    monkeypatch.setattr(registration, "namespace_row", row)
    monkeypatch.setattr(nc, "is_restricted", is_restricted)
    monkeypatch.setattr("server.auth.authz.grant_role_for", direct_grant)
    monkeypatch.setattr(grants, "adopt_namespace", adopt)
    inp = admin_models.NamespaceAdoptInput(org="acme", namespace=namespace, new_admin="dan")
    out = asyncio.run(admin.admin_namespace_adopt(object(), inp))  # type: ignore[arg-type]
    assert adopted == [("acme", namespace, "dan")]
    return out


def test_namespace_adopt_answers_a_restricted_namespace_as_a_missing_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An orphaned restricted namespace has no direct admin, and an org admin is no
    admin of it: adopting it would install one past the restricted gate. It gets
    the very answer a name with no directory row gets, before any write, so the
    answer tells neither apart."""
    from fastapi import HTTPException

    answers = []
    for namespace in ("repo-secret", "never-registered", "col-u-alice", "just-restricted"):
        with pytest.raises(HTTPException) as err:
            _adopt(monkeypatch, namespace)
        detail = dict(err.value.detail)  # type: ignore[call-overload]
        detail["message"] = detail["message"].replace(namespace, "<ns>")
        answers.append((err.value.status_code, detail))
    assert answers[0] == answers[1] == answers[2] == answers[3]
    assert answers[0][0] == 404 and answers[0][1]["code"] == "NAMESPACE_NOT_FOUND"


def test_namespace_adopt_with_an_unreadable_classification_answers_not_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Counted as restricted: no answer during an outage tells the names apart."""
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as err:
        _adopt(monkeypatch, "ops", directory="unreadable")
    assert err.value.status_code == 404
    assert err.value.detail["code"] == "NAMESPACE_NOT_FOUND"  # type: ignore[index]


def test_a_restricted_namespace_is_never_adopted(monkeypatch: pytest.MonkeyPatch) -> None:
    """The restricted gate admits only a caller with a token naming the namespace and
    a direct admin grant there, and that grant is an active admin: the answer is
    409, as for any namespace with an admin. A `*` claim does not name it, so the
    same grant behind a `*` token gets the 404."""
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as err:
        _adopt(monkeypatch, "repo-secret", granted=True, claim=("ops", "repo-secret"))
    assert err.value.status_code == 409
    with pytest.raises(HTTPException) as err:
        _adopt(monkeypatch, "repo-secret", granted=True)
    assert err.value.status_code == 404


def test_an_admitted_adoption_of_a_restricted_namespace_writes_the_access_audit_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi import HTTPException

    from server.identity.app import namespace_classification as nc
    from server.settings import settings

    rows: list[tuple[str, dict[str, Any]]] = []

    async def emit(event_type: str, **kw: Any) -> str:
        rows.append((event_type, kw))
        return "hash"

    monkeypatch.setattr("server.observability.audit.emit", emit)
    monkeypatch.setattr(settings, "restricted_audit_inline", True)
    monkeypatch.setattr(nc, "is_restricted_cached", lambda org, ns: ns == "repo-secret")
    with pytest.raises(HTTPException):  # refused: nothing was reached
        _adopt(monkeypatch, "repo-secret", granted=True)
    assert rows == []
    with pytest.raises(HTTPException):  # admitted; the caller's own grant answers 409
        _adopt(monkeypatch, "repo-secret", granted=True, claim=("ops", "repo-secret"))
    ((event, kw),) = rows
    assert event == "namespace.restricted_access"
    assert (kw["org"], kw["namespace"]) == ("acme", "repo-secret")
    assert kw["subject"]["op"] == "admin.namespace.adopt"


def test_an_adoption_admitted_on_a_row_newer_than_the_snapshot_writes_the_audit_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi import HTTPException

    from server.identity.app import namespace_classification as nc
    from server.settings import settings

    rows: list[str] = []

    async def emit(event_type: str, **kw: Any) -> str:
        rows.append(kw["namespace"])
        return "hash"

    monkeypatch.setattr("server.observability.audit.emit", emit)
    monkeypatch.setattr(settings, "restricted_audit_inline", True)
    monkeypatch.setitem(nc._cache, "acme", (float("inf"), frozenset({"repo-secret"})))
    with pytest.raises(HTTPException):
        _adopt(monkeypatch, "just-restricted", granted=True, claim=("just-restricted",))
    assert rows == ["just-restricted"]


def test_namespace_adopt_installs_an_admin_on_a_standard_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The restricted rule leaves the recovery path for every other namespace."""
    out = _adopt(monkeypatch, "ops")
    assert out["adopted"] is True


def test_ratelimit_set_writes_the_override_through_and_applies_it_here(
    client: TestClient,
) -> None:
    """The override reaches every process through loom.runtime_overrides; this
    process applies it at once."""
    from server.core.ratelimit import Limit, get_limiter

    # The smallest capacity taken, the one token a call costs. The rate differs, so a route
    # that swaps the two fails the checks.
    body = {"namespace": "ns-x", "op_class": "memory", "capacity": 1, "rate": 0.5}
    assert client.post("/v1/admin/ratelimit.set", json=body).status_code == 200
    stored = {"capacity": 1, "rate": 0.5}
    assert persisted == [("ratelimit.namespace", ("ns-x", "memory"), stored)]
    assert get_limiter()._ns_overrides[("ns-x", "memory")] == Limit(1, 0.5)
    clear = {"namespace": "ns-x", "op_class": "memory", "clear": True}
    assert client.post("/v1/admin/ratelimit.set", json=clear).status_code == 200
    assert persisted[-1] == ("ratelimit.namespace", ("ns-x", "memory"), None)
    assert ("ns-x", "memory") not in get_limiter()._ns_overrides


def test_tenant_quota_set_writes_the_override_through_and_applies_it_here(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An org's own limit reaches every process through loom.runtime_overrides; this
    process holds the org to it at once, and a clear restores the default."""
    from server.core import org_quota, pg

    org_quota.reset()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    body = {"org": "acme", "unit": "memories", "limit": 50}
    r = client.post("/v1/admin/tenant_quota.set", json=body)
    assert r.status_code == 200 and r.json()["previous"] is None
    assert persisted == [("tenant.quota", ("acme", "memories"), {"limit": 50})]
    assert write_tags == ["admin.tenant_quota_set"]
    assert org_quota.limit("acme", "memories") == 50
    clear = {"org": "acme", "unit": "memories", "clear": True}
    r = client.post("/v1/admin/tenant_quota.set", json=clear)
    assert r.status_code == 200 and r.json()["previous"] == 50
    assert persisted[-1] == ("tenant.quota", ("acme", "memories"), None)
    # Another process set it: its own view never saw the limit, the stored row did.
    client.post("/v1/admin/tenant_quota.set", json=body)
    org_quota.reset()
    r = client.post("/v1/admin/tenant_quota.set", json=clear)
    assert r.status_code == 200 and r.json()["previous"] == 50
    assert org_quota.own_limit("acme", "memories") is None
    for bad in (
        {"org": "acme", "unit": "memories", "limit": 0},
        {"org": "acme", "unit": "bytes", "limit": 5},
        {"org": "acme", "unit": "memories"},
        {"org": "acme", "unit": "memories", "limit": 5, "clear": True},
    ):
        assert client.post("/v1/admin/tenant_quota.set", json=bad).status_code == 422
    assert len(persisted) == 4
    org_quota.reset()


def test_tenant_quota_set_on_clickhouse_only_refuses_a_memories_or_documents_limit(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ClickHouse-only deployment holds no memories or documents limit: setting one
    answers 409 naming the Postgres memory authority and stores nothing, a clear removes the
    row an earlier build stored, and code_repos is stored and applied as in Postgres
    mode."""
    from server.core import org_quota, pg
    from server.core.errors import PreconditionFailedError

    org_quota.reset()
    monkeypatch.setattr(pg, "enabled", lambda: False)
    for unit in ("memories", "documents"):
        body = {"org": "a", "unit": unit, "limit": 5}
        with pytest.raises(PreconditionFailedError) as refused:
            client.post("/v1/admin/tenant_quota.set", json=body)
        assert refused.value.status_code == 409
        assert "Postgres memory authority" in refused.value.message
    assert persisted == [] and org_quota.own_limit("a", "memories") is None
    for unit in ("memories", "documents"):
        # The row an earlier build stored.
        persisted.append(("tenant.quota", ("a", unit), {"limit": 100}))
        clear = {"org": "a", "unit": unit, "clear": True}
        r = client.post("/v1/admin/tenant_quota.set", json=clear)
        assert r.status_code == 200 and r.json()["previous"] == 100
        assert persisted[-1] == ("tenant.quota", ("a", unit), None)
    body = {"org": "a", "unit": "code_repos", "limit": 5}
    assert client.post("/v1/admin/tenant_quota.set", json=body).status_code == 200
    assert persisted[-1] == ("tenant.quota", ("a", "code_repos"), {"limit": 5})
    assert org_quota.limit("a", "code_repos") == 5
    org_quota.reset()


def test_tenant_quota_set_stores_every_unit_under_the_postgres_authority(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Postgres commits check the memories and documents limits, so a Postgres
    deployment stores and applies them as it does code_repos."""
    from server.core import org_quota, pg

    org_quota.reset()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    for unit in ("memories", "documents", "code_repos"):
        body = {"org": "a", "unit": unit, "limit": 5}
        assert client.post("/v1/admin/tenant_quota.set", json=body).status_code == 200
        assert org_quota.limit("a", unit) == 5
    assert [p[1] for p in persisted] == [("a", "memories"), ("a", "documents"), ("a", "code_repos")]
    org_quota.reset()


def test_tenant_inflight_set_writes_the_override_through_and_applies_it_here(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An org's own request cap reaches every process through loom.runtime_overrides;
    this process applies it at once, and a clear restores the formula."""
    from server.core import tenant_slots

    monkeypatch.setattr(tenant_slots, "_inflight_overrides", {})
    formula = tenant_slots.inflight_cap("acme")
    r = client.post("/v1/admin/tenant_inflight.set", json={"org": "acme", "per_process": 4})
    assert r.status_code == 200
    assert r.json() == {
        "ok": True,
        "org": "acme",
        "per_process": 4,
        "previous": None,
        "applied": 4,
    }
    assert persisted == [("tenant.inflight", ("acme",), {"per_process": 4})]
    assert write_tags == ["admin.tenant_inflight_set"]
    assert tenant_slots.inflight_cap("acme") == 4
    r = client.post("/v1/admin/tenant_inflight.set", json={"org": "acme", "clear": True})
    assert r.status_code == 200 and r.json()["previous"] == 4
    assert r.json()["applied"] == formula
    assert persisted[-1] == ("tenant.inflight", ("acme",), None)
    assert tenant_slots.inflight_cap("acme") == formula
    # Another process set it: its own view never saw the cap, the stored row did.
    client.post("/v1/admin/tenant_inflight.set", json={"org": "acme", "per_process": 4})
    tenant_slots._inflight_overrides.clear()
    r = client.post("/v1/admin/tenant_inflight.set", json={"org": "acme", "per_process": 8})
    assert r.status_code == 200 and r.json()["previous"] == 4
    for bad in (
        {"org": "acme", "per_process": 0},
        {"org": "acme", "per_process": 100_001},
        {"org": "acme", "per_process": 2.5},
        {"org": "acme"},
        {"org": "acme", "per_process": 5, "clear": True},
        {"org": "", "per_process": 5},
    ):
        assert client.post("/v1/admin/tenant_inflight.set", json=bad).status_code == 422
    assert len(persisted) == 4


def test_an_invalid_value_is_refused_before_it_is_stored(client: TestClient) -> None:
    """A stored override binds every process and outlives restarts."""
    r = client.post("/v1/admin/budget.set", json={"op": "memory.set", "budget_ms": -5})
    assert r.status_code == 422
    for bad in (
        {"capacity": 0, "rate": 1},
        {"capacity": 0.5, "rate": 1},
        {"capacity": 5, "rate": -1},
    ):
        body = {"namespace": "ns", "op_class": "memory", **bad}
        assert client.post("/v1/admin/ratelimit.set", json=body).status_code == 422
    assert persisted == []


def test_a_refused_override_write_is_a_typed_409_and_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read-only ClickHouse user: the route answers OVERRIDE_NOT_STORED, not a bare 500,
    and this process applies nothing."""
    from server import settings as settings_mod
    from server.core import runtime_overrides as ro
    from server.core import tenant_slots
    from server.core.errors import register_exception_handler
    from server.core.ratelimit import get_limiter
    from server.observability.budgets import get_overrides

    class _ReadOnly:
        async def query_one(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"v": 1}

        async def query_all(self, *_a: Any, **_kw: Any) -> list[dict[str, Any]]:
            return []

        async def insert(self, *_a: Any, **_kw: Any) -> None:
            raise RuntimeError("Code: 164. DB::Exception: readonly mode")

    monkeypatch.setattr(settings_mod.settings, "auth_required", False)
    monkeypatch.setattr(ro, "_default_client", lambda: _ReadOnly())
    app = FastAPI()
    app.include_router(admin_router)
    register_exception_handler(app)
    client = TestClient(app)
    body = {"namespace": "ns-ro", "op_class": "memory", "capacity": 3, "rate": 1}
    r = client.post("/v1/admin/ratelimit.set", json=body)
    assert r.status_code == 409 and r.json()["detail"]["code"] == "OVERRIDE_NOT_STORED"
    assert ("ns-ro", "memory") not in get_limiter()._ns_overrides
    r = client.post("/v1/admin/budget.set", json={"op": "memory.ro", "budget_ms": 5})
    assert r.status_code == 409 and get_overrides().get("memory.ro") is None
    formula = tenant_slots.inflight_cap("acme-ro")
    r = client.post("/v1/admin/tenant_inflight.set", json={"org": "acme-ro", "per_process": 2})
    assert r.status_code == 409 and r.json()["detail"]["code"] == "OVERRIDE_NOT_STORED"
    assert tenant_slots.inflight_cap("acme-ro") == formula


def test_override_writes_are_tagged_with_their_route(client: TestClient) -> None:
    body = {"namespace": "ns-x", "op_class": "memory", "capacity": 3, "rate": 1}
    assert client.post("/v1/admin/ratelimit.set", json=body).status_code == 200
    assert (
        client.post("/v1/admin/budget.set", json={"op": "memory.get", "clear": True}).status_code
        == 200
    )
    assert write_tags == ["admin.ratelimit_set", "admin.budget_set"]


@pytest.mark.parametrize(("local", "actor"), [(True, "you"), (False, "dev-admin")])
def test_a_setting_change_without_a_token_names_the_single_user(
    monkeypatch: pytest.MonkeyPatch, local: bool, actor: str
) -> None:
    """Fails when a setting changed without a token on a single-user server only this
    machine reaches is recorded under another name than `you`, or when another server
    records `you`."""
    import asyncio
    from types import SimpleNamespace

    from server.insights.app import admin_models, settings_changes
    from server.insights.app import admin_routes as admin
    from tests.unit.single_user import serve

    serve(monkeypatch, **({} if local else {"public_base_url": "https://loom.example"}))
    changed: list[str] = []

    async def change(name: str, value: Any, **kw: Any) -> tuple[None, list[Any]]:
        changed.append(kw["actor"])
        return None, []

    monkeypatch.setattr(settings_changes, "change", change)
    request = SimpleNamespace(
        url=SimpleNamespace(hostname="127.0.0.1", scheme="http", netloc="127.0.0.1:7777"),
        headers={},
    )
    inp = admin_models.SettingSetInput(name="recall_default_limit", value=5)
    asyncio.run(admin.admin_settings_set(request, inp, None))  # type: ignore[arg-type]
    assert changed == [actor]
