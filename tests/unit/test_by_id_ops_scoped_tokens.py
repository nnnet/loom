"""An op addressed by an org-wide id admits a scoped token and
authorizes it on the row's own namespace, as do the ops whose named
namespace only their handler can authorize (`extraction_policy.get`, and
`memory.verify` by key) and the listings that read every namespace the caller
reads (`audit.list`, `erasure.list`), whose handlers scope the statement, and
`code.why`, whose `repo` names a repository whose code namespace its handler
authorizes.

`memory.get_by_id`, `memory.update_by_id`, `memory.held_status`,
`memory.redact`, `erasure.status` and `blacklist.remove` carry no `namespace`
field: the id names the row, and the handler finds the row's namespace and
checks it (`row_in_scope`); `memory.apply_everywhere` and `memory.verify` read
their `namespace` only with a key. The transport's gate must not answer a
scoped (ns_roles) token IDENTITY_INCOMPLETE before the handler runs — these
are the ops the MCP core roster hands a conflict-resolution flow
(`loom_memory_update_by_id`). A scoped token must reach the handler, and the
handler's check must stay the only thing that decides: a token scoped to
namespace A never reads, updates or redacts a row in namespace B, and a
foreign row answers exactly like an unknown id."""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.auth.authz import check_authorized, scope_flags
from server.auth.jwt import AuthInfo, mint_token
from server.core.errors import IdentityIncompleteError
from server.memory import store as memory_repo
from server.memory.app import update as update_mod
from server.memory.store import MemoryRow
from server.memory.store.history import HistoryTarget
from server.operations.base import Role
from server.operations.registry import ALL_OPERATIONS
from server.settings import settings
from tests.unit.principals import acting_as

_OWN = "11111111-1111-1111-1111-111111111111"
_FOREIGN = "22222222-2222-2222-2222-222222222222"
_ROW_SCOPED = [
    "audit.list",
    "blacklist.remove",
    "code.why",
    "erasure.list",
    "erasure.status",
    "extraction_policy.get",
    "knowledge.source.worker.claim",
    "memory.apply_everywhere",
    "memory.get_by_id",
    "memory.held_status",
    "memory.instructions_plan",
    "memory.instructions_sync",
    "memory.redact",
    "memory.update_by_id",
    "memory.verify",
]
# Row-scoped ops whose input carries a `namespace` field the transport cannot authorize:
# the op's `scope` field, not `namespace`, says which row is meant (a transport may fill
# `namespace` from the caller's session), so the op skips the transport's namespace
# check, and without `row_scoped` a scoped token would be answered IDENTITY_INCOMPLETE
# before the handler, which authorizes the namespace, runs.
_SCOPE_FIELD_DECIDES = {"extraction_policy.get"}
# Row-scoped ops that name a row by id or by namespace and key: the transport authorizes a
# named namespace as it does any op's, and the handler the namespace of the row an id names.
_ID_OR_KEY = {"memory.apply_everywhere"}
# Row-scoped ops that name a row by id or by namespace and key and skip the transport's
# namespace check: a transport may fill `namespace` on a call by id, so the handler
# authorizes the named namespace for a key and the id's own namespace for an id.
_ID_OR_KEY_HANDLER_DECIDES = {"memory.verify"}
# Row-scoped ops that list rows of every namespace the caller reads: the transport has no
# one namespace to check, so the op skips its namespace check. `audit.list` authorizes a
# namespace the call names, and both scope the read that names none. Such an op is
# read-only: a write that names no namespace takes a decision of its own.
_LISTS_ACROSS_NAMESPACES = {"audit.list", "erasure.list"}
# Row-scoped ops whose `repo` names a repository, or reads the `namespace` a transport may
# fill: the handler authorizes the repository's code namespace, which the transport cannot
# know, so the op skips its namespace check.
_REPO_DECIDES = {"code.why"}


def _op(name: str):  # type: ignore[no-untyped-def]
    return next(op for op in ALL_OPERATIONS if op.name == name)


def _row(memory_id: str, namespace: str) -> MemoryRow:
    return MemoryRow(
        memory_id=memory_id,
        org="dev",
        namespace=namespace,
        agent="a",
        user_id="-",
        session_id="-",
        memory_key="k",
        memory_type="semantic",
        value="v",
        confidence=1.0,
        version=7,
        pinned=False,
        created_at=datetime(2026, 9, 24, tzinfo=UTC),
        expires_at=None,
    )


_ROWS = {_OWN: _row(_OWN, "alerts-bot"), _FOREIGN: _row(_FOREIGN, "someone-else")}


async def _fake_get_by_id(memory_id: str, *, namespace: str, **_: Any) -> MemoryRow | None:
    row = _ROWS.get(memory_id)
    return row if row is not None and row.namespace == namespace else None


async def _fake_namespaces_of_id(_org: str, memory_id: str, **_: Any) -> list[str]:
    return [_ROWS[memory_id].namespace] if memory_id in _ROWS else []


def _token(role: str = "writer") -> str:
    return mint_token(
        subject="sa:alerts-bot",
        org="dev",
        namespaces=["alerts-bot"],
        roles=[],
        ns_roles={"alerts-bot": role},
        ttl_seconds=300,
        is_service_account=True,
    )


@pytest.fixture()
def http(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    from server.transport import http as http_mod
    from server.transport.http import build_router

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(http_mod, "_emit_event", lambda *a, **k: None)
    monkeypatch.setattr(memory_repo, "get_by_id", _fake_get_by_id)
    monkeypatch.setattr(memory_repo, "namespaces_of_id", _fake_namespaces_of_id)
    app = FastAPI()
    app.include_router(build_router())
    return TestClient(app)


def _post(c: TestClient, op: str, body: dict[str, Any], role: str = "writer"):  # type: ignore[no-untyped-def]
    return c.post(f"/v1/{op}", json=body, headers={"Authorization": f"Bearer {_token(role)}"})


# ---- the flag and the gate ----


def test_exactly_the_id_addressed_ops_are_row_scoped() -> None:
    assert sorted(o.name for o in ALL_OPERATIONS if o.row_scoped) == _ROW_SCOPED
    for name in _ROW_SCOPED:
        op = _op(name)
        if name in _SCOPE_FIELD_DECIDES:
            assert {"scope", "namespace"} <= op.input_model.model_fields.keys(), name
            assert op.skip_namespace_authz, name
        elif name in _ID_OR_KEY:
            assert {"memory_id", "namespace", "memory_key"} <= op.input_model.model_fields.keys()
            assert not op.skip_namespace_authz, name
        elif name in _ID_OR_KEY_HANDLER_DECIDES:
            assert {"memory_id", "namespace", "memory_key"} <= op.input_model.model_fields.keys()
            assert op.skip_namespace_authz, name
        elif name in _LISTS_ACROSS_NAMESPACES:
            assert op.skip_namespace_authz and op.read_only, name
            assert "memory_id" not in op.input_model.model_fields, name
        elif name in _REPO_DECIDES:
            assert {"repo", "namespace"} <= op.input_model.model_fields.keys(), name
            assert op.skip_namespace_authz and op.read_only, name
        else:
            assert "namespace" not in op.input_model.model_fields, name
        assert not op.deployment_scoped, name


def test_every_row_scoped_handler_authorizes_the_rows_namespace() -> None:
    """The flag moves the namespace check from the transport into the
    handler; a handler that forgot it would serve any namespace's row.
    `namespace_for_id` keeps only the namespaces `row_in_scope` admits."""
    # A worker subject's claim names no row: it reads only the sources assigned to the
    # caller, an agent's in its own namespace and any other subject's across the org,
    # where a turn starts only in a namespace the caller's token writes
    # (`_writer_gate`), and only as a service account calling as itself
    # (`_worker_subject`).
    # `reads_rules` is the org admin's check, else `row_in_scope` at admin on the
    # namespace the scope names.
    # An instructions sync names its namespaces in a list; `_sync_namespaces` keeps only
    # those `row_reach` admits at writer; an instructions plan reads only the namespaces
    # `resolve_namespaces` admits at viewer.
    # `_list_scope` builds `erasure.list`'s scope from the namespaces the gate lets the
    # caller read.
    # `readable_repository` answers a repository only when `row_in_scope` admits its code
    # namespace at viewer.
    gates = (
        "row_in_scope",
        "_authorize_status_read",
        "namespace_for_id",
        "_worker_subject",
        "reads_rules",
        "_sync_namespaces",
        "resolve_namespaces",
        "_list_scope",
        "readable_repository",
    )
    # memory.apply_everywhere authorizes where it resolves the head it revises, and
    # memory.update_by_id in the write path its op handler wraps (holding what it can).
    from server.memory.app import apply_everywhere

    gated_in = {
        "memory.apply_everywhere": apply_everywhere._resolve,
        "memory.update_by_id": update_mod.handle_memory_update_by_id,
    }
    assert _op("memory.update_by_id").handler is update_mod.handle_memory_update_by_id_op
    for name in _ROW_SCOPED:
        src = inspect.getsource(gated_in.get(name, _op(name).handler))
        assert any(g in src for g in gates), name


def _scoped(role: str = "viewer", org: str = "dev") -> AuthInfo:
    return AuthInfo(
        subject="sa:bot",
        org=org,
        namespaces=["a"],
        roles=(),
        is_service_account=True,
        ns_roles=(("a", role),),
    )


def test_the_gate_admits_a_scoped_token_holding_the_role_somewhere() -> None:
    asyncio.run(check_authorized(_scoped("writer"), Role.WRITER, org="dev", row_scoped=True))
    asyncio.run(check_authorized(_scoped("viewer"), Role.VIEWER, org=None, row_scoped=True))
    # Short everywhere → refused at the gate; another org → refused at the gate.
    with pytest.raises(PermissionError):
        asyncio.run(check_authorized(_scoped("viewer"), Role.WRITER, org="dev", row_scoped=True))
    with pytest.raises(PermissionError):
        asyncio.run(
            check_authorized(_scoped("admin", org="other"), Role.VIEWER, org="dev", row_scoped=True)
        )
    # Without the flag the namespace-less call is still incomplete.
    with pytest.raises(IdentityIncompleteError):
        asyncio.run(check_authorized(_scoped("writer"), Role.WRITER, org="dev"))


@pytest.mark.parametrize("name", sorted(_LISTS_ACROSS_NAMESPACES))
def test_the_gate_admits_a_scoped_token_to_a_listing_that_scopes_itself(name: str) -> None:
    """Fails when the listing lacks the flag: each of the three calls is then answered
    `IdentityIncompleteError`, which is no `PermissionError`."""
    op = _op(name)
    flags = scope_flags(op)
    asyncio.run(check_authorized(_scoped("viewer"), op.required_role, org="dev", **flags))
    with pytest.raises(PermissionError):
        asyncio.run(
            check_authorized(_scoped("viewer", org="other"), op.required_role, org="dev", **flags)
        )
    # A map entry that names no grant role confers nothing.
    with pytest.raises(PermissionError, match="token's best namespace role is none$"):
        asyncio.run(check_authorized(_scoped("org_admin"), op.required_role, org="dev", **flags))


# ---- audit.list and erasure.list ----


class _AuditStatements:
    """Stands in for the ClickHouse client `audit.list` reads through: each statement
    with its parameters, and no row."""

    def __init__(self) -> None:
        self.ran: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
        self.ran.append((sql, dict(params or {})))
        return []


@pytest.fixture()
def audit_statements(monkeypatch: pytest.MonkeyPatch) -> _AuditStatements:
    from server.insights.app import audit as audit_handlers

    client = _AuditStatements()
    monkeypatch.setattr(audit_handlers, "get_client", lambda: client)
    return client


@pytest.fixture()
def erasure_scopes(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    """The (scope_where, scope_params) of each ledger read `erasure.list` makes, recorded
    in place of the statement, which returns no row."""
    from server.erasure.app import handlers as erasure_handlers

    asked: list[tuple[str, dict[str, Any]]] = []

    async def _list(
        org: str, *, scope_where: str, scope_params: dict[str, Any], **_: Any
    ) -> list[dict[str, Any]]:
        asked.append((scope_where, dict(scope_params)))
        return []

    monkeypatch.setattr(erasure_handlers.erasure_ledger, "list_requests", _list)
    return asked


_EMPTY_AUDIT_PAGE = {"rows": [], "next_cursor": None}


def test_a_scoped_token_lists_its_own_namespaces_audit_rows_and_an_empty_page_elsewhere(
    http: TestClient, audit_statements: _AuditStatements
) -> None:
    """Fails when the gate answers the scoped viewer before the handler runs, and when a
    namespace the token cannot read is answered otherwise than one that does not exist."""
    named = _post(http, "audit.list", {"org": "dev", "namespace": "alerts-bot"}, role="viewer")
    assert named.status_code == 200, named.text
    ((sql, params),) = audit_statements.ran
    assert "namespace = {ns:String}" in sql and params["ns"] == "alerts-bot"

    audit_statements.ran.clear()
    unnamed = _post(http, "audit.list", {"org": "dev"}, role="viewer")
    assert unnamed.status_code == 200, unnamed.text
    ((sql, params),) = audit_statements.ran
    assert "namespace IN {ns_list:Array(String)}" in sql and params["ns_list"] == ["alerts-bot"]

    audit_statements.ran.clear()
    foreign = _post(http, "audit.list", {"org": "dev", "namespace": "someone-else"}, role="viewer")
    unknown = _post(
        http, "audit.list", {"org": "dev", "namespace": "no-such-namespace"}, role="viewer"
    )
    assert foreign.status_code == unknown.status_code == 200, foreign.text
    assert foreign.json() == unknown.json()
    assert {k: foreign.json()[k] for k in _EMPTY_AUDIT_PAGE} == _EMPTY_AUDIT_PAGE
    assert audit_statements.ran == []


def test_a_scoped_token_lists_the_erasures_of_its_own_namespaces(
    http: TestClient, erasure_scopes: list[tuple[str, dict[str, Any]]]
) -> None:
    """Fails when the gate answers the scoped viewer before the handler runs, or when the
    ledger read is scoped by anything but the token's own namespaces."""
    r = _post(http, "erasure.list", {"org": "dev"}, role="viewer")
    assert r.status_code == 200, r.text
    listed = r.json()
    assert listed["rows"] == [] and listed["next_cursor"] is None and listed["truncated"] is False
    ((where, params),) = erasure_scopes
    assert params["nslist"] == ["alerts-bot"]
    assert "scope_type = 'namespace'" in where


def test_a_scoped_token_lists_erasures_over_mcp(
    monkeypatch: pytest.MonkeyPatch, erasure_scopes: list[tuple[str, dict[str, Any]]]
) -> None:
    """The same gate runs over MCP: the listing answers a result, not `IDENTITY_INCOMPLETE`."""
    import server.transport.mcp_call as mcp_call
    from server.auth.jwt import verify_token

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "dev", "namespace": "alerts-bot", "agent": "claude-code"}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    resp = asyncio.run(
        mcp_call._call_tool(
            1,
            {"name": "loom_erasure_list", "arguments": {"org": "dev"}},
            auth=verify_token(_token("viewer")),
        )
    )
    assert not resp["result"].get("isError"), resp
    ((_where, params),) = erasure_scopes
    assert params["nslist"] == ["alerts-bot"]


@pytest.mark.parametrize("name", sorted(_LISTS_ACROSS_NAMESPACES))
def test_a_scoped_token_narrowed_to_one_user_is_refused_both_listings(
    http: TestClient,
    audit_statements: _AuditStatements,
    erasure_scopes: list[tuple[str, dict[str, Any]]],
    name: str,
) -> None:
    """Neither listing can keep its answer inside one user's rows: the read-scope gate,
    which runs after the role gate, refuses the narrowed token before the handler reads."""
    narrowed = mint_token(
        subject="sa:alerts-bot",
        org="dev",
        namespaces=["alerts-bot"],
        roles=[],
        ns_roles={"alerts-bot": "viewer"},
        ttl_seconds=300,
        is_service_account=True,
        read_user_id="ada",
    )
    r = http.post(
        f"/v1/{name}", json={"org": "dev"}, headers={"Authorization": f"Bearer {narrowed}"}
    )
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["code"] == "AUTH_INSUFFICIENT"
    assert "cannot keep its answer inside this token's read scope" in r.text
    assert audit_statements.ran == [] and erasure_scopes == []


def _mapped(ns_roles: dict[str, str]) -> dict[str, str]:
    """The bearer header of a service account whose role map is `ns_roles` and whose
    claim names the map's namespaces."""
    token = mint_token(
        subject="sa:alerts-bot",
        org="dev",
        namespaces=list(ns_roles),
        roles=[],
        ns_roles=ns_roles,
        ttl_seconds=300,
        is_service_account=True,
    )
    return {"Authorization": f"Bearer {token}"}


_EMPTY_ERASURE_PAGE = {"rows": [], "next_cursor": None, "truncated": False}


def test_a_map_that_names_only_the_placeholder_lists_nothing(
    http: TestClient,
    audit_statements: _AuditStatements,
    erasure_scopes: list[tuple[str, dict[str, Any]]],
) -> None:
    """An org-level event is filed under `-`, which is no namespace a token names: a map
    that names nothing else passes the gate on its role and both listings answer the
    empty page, with no statement run, whether or not the call names `-`. Fails when a
    listing binds `-`, and when an empty list of names reads the org unscoped."""
    headers = _mapped({"-": "viewer"})
    for body in ({"org": "dev"}, {"org": "dev", "namespace": "-"}):
        r = http.post("/v1/audit.list", json=body, headers=headers)
        assert r.status_code == 200, r.text
        assert {k: r.json()[k] for k in _EMPTY_AUDIT_PAGE} == _EMPTY_AUDIT_PAGE
    r = http.post("/v1/erasure.list", json={"org": "dev"}, headers=headers)
    assert r.status_code == 200, r.text
    assert {k: r.json()[k] for k in _EMPTY_ERASURE_PAGE} == _EMPTY_ERASURE_PAGE
    assert audit_statements.ran == [] and erasure_scopes == []


def test_a_map_that_names_the_placeholder_beside_a_namespace_lists_only_the_namespace(
    http: TestClient,
    audit_statements: _AuditStatements,
    erasure_scopes: list[tuple[str, dict[str, Any]]],
) -> None:
    """A call that names `-` names no namespace, so it reads the same list as one that
    names none. Fails when `-` is bound beside the namespace, or read when named."""
    headers = _mapped({"-": "viewer", "alerts-bot": "viewer"})
    for body in ({"org": "dev"}, {"org": "dev", "namespace": "-"}):
        audit_statements.ran.clear()
        r = http.post("/v1/audit.list", json=body, headers=headers)
        assert r.status_code == 200, r.text
        ((_sql, params),) = audit_statements.ran
        assert params["ns_list"] == ["alerts-bot"] and "ns" not in params
    r = http.post("/v1/erasure.list", json={"org": "dev"}, headers=headers)
    assert r.status_code == 200, r.text
    ((_where, scope),) = erasure_scopes
    assert scope["nslist"] == ["alerts-bot"]


@pytest.fixture()
def creator(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """`alice`, who made a delegated token: whether her account is active, and her grant
    ranks by namespace (0: a grant that is no longer live). A test sets either before its
    first call."""
    import server.auth.context as auth_context
    import server.auth.delegation as delegation
    import server.core.grant_cache as grant_cache
    from server.auth import authz

    alice: dict[str, Any] = {"active": True, "ranks": {"alerts-bot": 1}}

    def _ranks(subject: str) -> dict[str, int]:
        return dict(alice["ranks"]) if subject == "alice" else {}

    async def _active(org: str, creator: str) -> bool:
        return bool(alice["active"])

    async def _read(org: str, subject: str) -> grant_cache.GrantMap:
        return grant_cache.GrantMap(ranks=_ranks(subject))

    async def _granted(org: str, subjects: list[str]) -> set[str]:
        return {ns for s in subjects for ns, rank in _ranks(s).items() if rank}

    async def _grant_role_for(org: str, namespace: str, subject: str) -> Role | None:
        return {1: Role.VIEWER, 2: Role.WRITER, 3: Role.ADMIN}.get(
            _ranks(subject).get(namespace, 0)
        )

    monkeypatch.setattr(delegation, "creator_account_active", _active)
    monkeypatch.setattr(grant_cache, "_read", _read)
    monkeypatch.setattr(auth_context, "_granted_namespaces", _granted)
    monkeypatch.setattr(authz, "grant_role_for", _grant_role_for)
    return alice


def _delegated() -> AuthInfo:
    """A delegated token alice made, scoped to two namespaces at viewer."""
    return AuthInfo(
        subject="sa:cli",
        org="dev",
        namespaces=["alerts-bot", "someone-else"],
        roles=(),
        is_service_account=True,
        ns_roles=(("alerts-bot", "viewer"), ("someone-else", "viewer")),
        creator="alice",
    )


@pytest.mark.parametrize("name", sorted(_LISTS_ACROSS_NAMESPACES))
def test_the_gate_admits_a_delegated_scoped_token_only_while_its_creator_is_active(
    creator: dict[str, Any], name: str
) -> None:
    op = _op(name)
    asyncio.run(check_authorized(_delegated(), op.required_role, org="dev", **scope_flags(op)))
    creator["active"] = False
    with pytest.raises(PermissionError, match="is not active in dev$"):
        asyncio.run(check_authorized(_delegated(), op.required_role, org="dev", **scope_flags(op)))


@pytest.mark.parametrize(
    ("active", "ranks", "reads"),
    [
        (True, {"alerts-bot": 1}, ["alerts-bot"]),
        (True, {"alerts-bot": 0}, []),
        (False, {"alerts-bot": 1, "someone-else": 1}, []),
    ],
    ids=["a live grant on one", "no live grant", "account not active"],
)
def test_a_delegated_scoped_token_lists_only_where_its_creator_holds_a_live_grant(
    creator: dict[str, Any],
    audit_statements: _AuditStatements,
    erasure_scopes: list[tuple[str, dict[str, Any]]],
    active: bool,
    ranks: dict[str, int],
    reads: list[str],
) -> None:
    """A delegated token with a role map reads its map cut to where its creator holds a
    live grant: both listings leave out a namespace the map names and the creator holds
    no live grant on, `audit.list` answers it the empty page when named, and a creator
    whose account is not active, or who holds no live grant, reads nothing."""
    from server.erasure.api.erasure import ErasureListInput
    from server.erasure.app.handlers import handle_erasure_list
    from server.insights.api.models_audit import AuditListInput
    from server.insights.app.audit import handle_audit_list

    creator.update(active=active, ranks=ranks)

    def audit(**named: str) -> dict[str, Any] | None:
        """The parameters of the statement `audit.list` ran; None for the empty page."""
        audit_statements.ran.clear()
        out = asyncio.run(handle_audit_list(AuditListInput(org="dev", **named)))
        assert out.rows == [] and out.next_cursor is None
        return audit_statements.ran[0][1] if audit_statements.ran else None

    with acting_as(_delegated()):
        unnamed = audit()
        assert (unnamed or {}).get("ns_list", []) == reads and "ns" not in (unnamed or {})
        own = audit(namespace="alerts-bot")
        assert (own or {}).get("ns") == ("alerts-bot" if reads else None)
        assert audit(namespace="someone-else") is None
        listed = asyncio.run(handle_erasure_list(ErasureListInput(org="dev")))
    assert listed.rows == [] and listed.next_cursor is None and listed.truncated is False
    assert [scope["nslist"] for _where, scope in erasure_scopes] == ([reads] if reads else [])


def test_a_token_without_a_subject_is_refused_before_a_listing_reads(
    http: TestClient, audit_statements: _AuditStatements
) -> None:
    """A token whose `sub` is empty does not verify, so the listing answers 401 and runs no
    statement. Signed by hand: `mint_token` signs no such token. The control with a subject is
    `test_a_scoped_token_lists_its_own_namespaces_audit_rows_and_an_empty_page_elsewhere`."""
    import time

    import jwt

    now = int(time.time())
    nameless = jwt.encode(
        {
            "sub": "",
            "org": "dev",
            "namespaces": ["alerts-bot"],
            "roles": ["viewer"],
            "iss": settings.jwt_issuer,
            "aud": settings.jwt_audience,
            "iat": now,
            "exp": now + 300,
        },
        str(settings.jwt_secret),
        algorithm="HS256",
        headers={"kid": "default"},
    )
    r = http.post(
        "/v1/audit.list", json={"org": "dev"}, headers={"Authorization": f"Bearer {nameless}"}
    )
    assert r.status_code == 401, r.text
    assert r.json()["detail"]["code"] == "AUTH_INVALID"
    assert audit_statements.ran == []


# ---- memory.get_by_id ----


def test_scoped_token_reads_its_own_row_by_id(http: TestClient) -> None:
    r = _post(http, "memory.get_by_id", {"org": "dev", "memory_id": _OWN}, role="viewer")
    assert r.status_code == 200, r.text
    assert r.json()["found"] is True and r.json()["namespace"] == "alerts-bot"


def test_a_foreign_row_answers_like_an_unknown_id(http: TestClient) -> None:
    foreign = _post(http, "memory.get_by_id", {"org": "dev", "memory_id": _FOREIGN})
    unknown = _post(
        http,
        "memory.get_by_id",
        {"org": "dev", "memory_id": "33333333-3333-3333-3333-333333333333"},
    )
    assert foreign.status_code == unknown.status_code == 200
    assert foreign.json() == unknown.json() == {**foreign.json(), "found": False}
    assert "someone-else" not in foreign.text


# ---- memory.update_by_id ----


@pytest.fixture()
def updates(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    from server.memory.api.models_crud import MemoryUpdateByIdOutput
    from server.memory.app import handlers as memory_handlers
    from server.memory.app import restore as _restore_mod
    from server.memory.app import stack as _stack_mod

    seen: list[str] = []

    async def _write(input: Any, existing: MemoryRow, ch: Any, *, op: str) -> Any:
        seen.append(existing.namespace)
        return MemoryUpdateByIdOutput(updated=True, memory_id=existing.memory_id)

    monkeypatch.setattr(update_mod, "_update_live_row", _write)
    monkeypatch.setattr(memory_handlers, "get_client", lambda: None)
    monkeypatch.setattr(_stack_mod, "get_client", lambda: None)
    monkeypatch.setattr(_restore_mod, "get_client", lambda: None)
    monkeypatch.setattr("server.memory.app.write.get_client", memory_handlers.get_client)
    monkeypatch.setattr("server.memory.app.update.get_client", memory_handlers.get_client)
    return seen


def test_scoped_writer_updates_its_own_row_by_id(http: TestClient, updates: list[str]) -> None:
    r = _post(http, "memory.update_by_id", {"org": "dev", "memory_id": _OWN, "value": "new"})
    assert r.status_code == 200, r.text
    assert r.json()["updated"] is True and updates == ["alerts-bot"]


def test_scoped_writer_never_updates_a_foreign_row(http: TestClient, updates: list[str]) -> None:
    r = _post(http, "memory.update_by_id", {"org": "dev", "memory_id": _FOREIGN, "value": "x"})
    assert r.status_code == 200 and r.json()["updated"] is False
    assert updates == []


def test_scoped_viewer_is_refused_before_the_lookup(http: TestClient, updates: list[str]) -> None:
    r = _post(
        http, "memory.update_by_id", {"org": "dev", "memory_id": _OWN, "value": "x"}, role="viewer"
    )
    assert r.status_code == 403, r.text
    assert updates == []


def test_scoped_writer_updates_by_id_over_mcp(
    monkeypatch: pytest.MonkeyPatch, updates: list[str]
) -> None:
    """The by-id revision verb, called over MCP from the plugin's scoped bearer."""
    import server.transport.mcp_call as mcp_call
    from server.auth.jwt import verify_token

    monkeypatch.setattr(memory_repo, "get_by_id", _fake_get_by_id)
    monkeypatch.setattr(memory_repo, "namespaces_of_id", _fake_namespaces_of_id)

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "dev", "namespace": "alerts-bot", "agent": "claude-code"}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    auth = verify_token(_token())
    for mid in (_OWN, _FOREIGN):
        resp = asyncio.run(
            mcp_call._call_tool(
                1,
                {
                    "name": "loom_memory_update_by_id",
                    "arguments": {"memory_id": mid, "value": "new"},
                },
                auth=auth,
            )
        )
        assert not resp["result"].get("isError"), resp
    assert updates == ["alerts-bot"]


# ---- memory.verify ----


@pytest.fixture()
def attested(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The version rows `memory.verify` writes, recorded in place of the insert. The
    keyed read finds the scoped token's own row and no other."""
    from server.memory.app import verify as verify_mod

    written: list[dict[str, Any]] = []

    async def _by_key(identity: Any, key: str, **_: Any) -> MemoryRow | None:
        own = _ROWS[_OWN]
        return own if (identity.namespace, key) == (own.namespace, own.memory_key) else None

    async def _insert(rows: list[dict[str, Any]], read: Any, **_: Any) -> None:
        written.extend(rows)

    monkeypatch.setattr(memory_repo, "get_by_key", _by_key)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _insert)
    monkeypatch.setattr(verify_mod, "get_client", lambda: None)
    monkeypatch.setattr(verify_mod, "_schedule_mirror", lambda *a, **k: None)
    return written


_BY_KEY = {"org": "dev", "namespace": "alerts-bot", "agent": "a", "memory_key": "k"}


@pytest.mark.parametrize(
    "body",
    [
        {"org": "dev", "memory_id": _OWN},
        _BY_KEY,
        {"org": "dev", "memory_id": _OWN, "namespace": "someone-else"},
    ],
    ids=["by id", "by key", "by id with a namespace"],
)
def test_scoped_writer_attests_its_own_row(
    http: TestClient, attested: list[dict[str, Any]], body: dict[str, Any]
) -> None:
    """Fails when the gate answers the scoped writer before the handler runs, or when a
    `namespace` beside a `memory_id` decides which row is attested."""
    r = _post(http, "memory.verify", body)
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["found"] is True and out["changed"] is True
    assert out["namespace"] == "alerts-bot" and out["memory_id"] == _OWN
    assert out["verified_by"] == "process:sa:alerts-bot"
    (version,) = attested
    assert version["namespace"] == "alerts-bot"
    assert version["verified_by"] == "process:sa:alerts-bot"


def test_scoped_writer_attests_no_foreign_row(
    http: TestClient, attested: list[dict[str, Any]]
) -> None:
    """A foreign id answers as an unknown id does, and a key in a namespace the token
    does not write is refused before the lookup."""
    foreign = _post(http, "memory.verify", {"org": "dev", "memory_id": _FOREIGN})
    unknown = _post(
        http, "memory.verify", {"org": "dev", "memory_id": "33333333-3333-3333-3333-333333333333"}
    )
    assert foreign.status_code == unknown.status_code == 200, foreign.text
    assert foreign.json() == unknown.json() == {**foreign.json(), "found": False}
    assert "someone-else" not in foreign.text
    by_key = _post(http, "memory.verify", {**_BY_KEY, "namespace": "someone-else"})
    assert by_key.status_code == 403, by_key.text
    assert by_key.json()["detail"]["code"] == "FORBIDDEN"
    assert attested == []


def test_scoped_viewer_attests_nothing(http: TestClient, attested: list[dict[str, Any]]) -> None:
    for body in ({"org": "dev", "memory_id": _OWN}, _BY_KEY):
        r = _post(http, "memory.verify", body, role="viewer")
        assert r.status_code == 403, r.text
        assert r.json()["detail"]["code"] == "AUTH_INSUFFICIENT"
    assert attested == []


def test_scoped_writer_attests_by_id_over_mcp(
    monkeypatch: pytest.MonkeyPatch, attested: list[dict[str, Any]]
) -> None:
    """MCP fills `namespace` with the caller's default: the id's own namespace decides."""
    import json

    import server.transport.mcp_call as mcp_call
    from server.auth.jwt import verify_token

    monkeypatch.setattr(memory_repo, "get_by_id", _fake_get_by_id)
    monkeypatch.setattr(memory_repo, "namespaces_of_id", _fake_namespaces_of_id)

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "dev", "namespace": "alerts-bot", "agent": "claude-code"}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    auth = verify_token(_token())
    found: dict[str, bool] = {}
    for mid in (_OWN, _FOREIGN):
        resp = asyncio.run(
            mcp_call._call_tool(
                1, {"name": "loom_memory_verify", "arguments": {"memory_id": mid}}, auth=auth
            )
        )
        assert not resp["result"].get("isError"), resp
        found[mid] = json.loads(resp["result"]["content"][0]["text"])["found"]
    assert found == {_OWN: True, _FOREIGN: False}
    assert [v["namespace"] for v in attested] == ["alerts-bot"]


# ---- first-write registration follows the namespace the gate authorized ----


def _flat_token() -> str:
    """A flat writer whose claim names `alerts-bot` only."""
    return mint_token(
        subject="u-flat",
        org="dev",
        namespaces=["alerts-bot"],
        roles=["writer"],
        ttl_seconds=300,
        is_service_account=False,
    )


@pytest.fixture()
def registered(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, str]]:
    """Each first-write registration the gate asks for: (namespace, subject, op)."""
    from server.identity.app import namespace_autoregister

    asked: list[tuple[str, str, str]] = []

    async def _record(org: str, namespace: str, *, subject: str, op_name: str, **_: Any) -> bool:
        asked.append((namespace, subject, op_name))
        return True

    monkeypatch.setattr(namespace_autoregister, "ensure_registered", _record)
    return asked


@pytest.mark.parametrize("bearer", [_token, _flat_token], ids=["scoped", "flat"])
def test_verify_registers_no_namespace(
    http: TestClient,
    attested: list[dict[str, Any]],
    registered: list[tuple[str, str, str]],
    bearer: Any,
) -> None:
    """The transport authorizes no namespace for `memory.verify`, so it registers none:
    not the one a refused call names, and not the caller's own."""
    headers = {"Authorization": f"Bearer {bearer()}"}
    refused = http.post(
        "/v1/memory.verify", json={**_BY_KEY, "namespace": "no-such-namespace"}, headers=headers
    )
    assert refused.status_code == 403, refused.text
    assert refused.json()["detail"]["code"] == "FORBIDDEN"
    own = http.post("/v1/memory.verify", json=_BY_KEY, headers=headers)
    assert own.status_code == 200 and own.json()["changed"] is True, own.text
    assert registered == []


def test_a_write_the_gate_authorized_registers_its_namespace(
    monkeypatch: pytest.MonkeyPatch, registered: list[tuple[str, str, str]]
) -> None:
    """The registration is asked for before the handler runs, for the namespace the
    transport checked the caller's role on."""
    from server.memory.api.models_crud import MemorySetOutput
    from server.transport import http as http_mod

    async def _set(input: Any) -> MemorySetOutput:
        return MemorySetOutput(version=1)

    ops = [
        dataclasses.replace(op, handler=_set) if op.name == "memory.set" else op
        for op in http_mod.ALL_OPERATIONS
    ]
    monkeypatch.setattr(http_mod, "ALL_OPERATIONS", ops)
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(http_mod, "_emit_event", lambda *a, **k: None)
    app = FastAPI()
    app.include_router(http_mod.build_router())
    r = _post(
        TestClient(app),
        "memory.set",
        {"org": "dev", "namespace": "alerts-bot", "agent": "a", "memory_key": "k", "value": "v"},
    )
    assert r.status_code == 200, r.text
    assert registered == [("alerts-bot", "sa:alerts-bot", "memory.set")]


# ---- memory.redact ----


@pytest.fixture()
def redact_targets(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    from server.memory.app import curation as _memory_curation

    reached: list[str] = []
    targets = {
        _OWN: {
            "namespace": "alerts-bot",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_key": "k",
            "version": 7,
            "tombstoned_at": None,
        },
        _FOREIGN: {
            "namespace": "someone-else",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_key": "k",
            "version": 7,
            "tombstoned_at": None,
        },
    }

    async def _find(org: str, memory_id: str, _version: int, **_: Any) -> HistoryTarget | None:
        row = targets.get(memory_id)
        if row is None:
            return None
        return HistoryTarget.from_row({**row, "org": org, "memory_id": memory_id})

    async def _head(identity: Any, key: str, **_: Any) -> MemoryRow:
        reached.append(identity.namespace)
        return _row(_OWN, identity.namespace)  # version 7 == the target → refused_head

    monkeypatch.setattr(memory_repo, "find_history_target", _find)
    monkeypatch.setattr(memory_repo, "get_by_key", _head)
    assert _memory_curation is not None
    return reached


def test_scoped_admin_reaches_redact_only_on_its_own_row(
    http: TestClient, redact_targets: list[str]
) -> None:
    body = {"org": "dev", "version": 7, "reason": "leak"}
    own = _post(http, "memory.redact", {**body, "memory_id": _OWN}, role="admin")
    foreign = _post(http, "memory.redact", {**body, "memory_id": _FOREIGN}, role="admin")
    assert own.status_code == 200, own.text
    assert own.json()["refused_head"] is True  # reached the head check of its own row
    assert foreign.status_code == 200 and foreign.json()["redacted"] is False
    assert not foreign.json().get("refused_head")
    assert redact_targets == ["alerts-bot"]


def test_scoped_writer_cannot_redact(http: TestClient, redact_targets: list[str]) -> None:
    r = _post(
        http, "memory.redact", {"org": "dev", "memory_id": _OWN, "version": 7, "reason": "leak"}
    )
    assert r.status_code == 403, r.text
    assert redact_targets == []


# ---- erasure.status ----


@pytest.fixture()
def sagas(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.erasure.app import handlers as erasure_handlers

    base = {
        "org": "dev",
        "requester": "r",
        "status": "completed",
        "current_step": 3,
        "requested_at": datetime(2026, 9, 24),
        "completed_at": None,
        "failure_reason": "",
        "residue_count": 0,
        "residue": "",
        "verified_at": None,
    }
    rows = {
        "own": {**base, "id": "own", "scope_type": "namespace", "scope_value": "alerts-bot"},
        "foreign": {
            **base,
            "id": "foreign",
            "scope_type": "namespace",
            "scope_value": "someone-else",
        },
        "user": {**base, "id": "user", "scope_type": "user_id", "scope_value": "u-1"},
    }

    async def _fetch(erasure_id: str) -> dict[str, Any] | None:
        return rows.get(erasure_id)

    monkeypatch.setattr(erasure_handlers.erasure_ledger, "fetch_request_status", _fetch)


def test_scoped_token_reads_its_own_namespaces_erasure(http: TestClient, sagas: None) -> None:
    r = _post(http, "erasure.status", {"erasure_id": "own"}, role="viewer")
    assert r.status_code == 200, r.text
    assert r.json()["found"] is True
    # Another namespace's saga answers exactly like an unknown id: a 403 would
    # confirm the id exists.
    foreign = _post(http, "erasure.status", {"erasure_id": "foreign"})
    unknown = _post(http, "erasure.status", {"erasure_id": "no-such-saga"})
    assert foreign.status_code == unknown.status_code == 200, foreign.text
    assert foreign.json()["found"] is False and unknown.json()["found"] is False
    assert "someone-else" not in foreign.text


def test_a_user_wide_erasure_is_not_read_through_a_scoped_token(
    http: TestClient, sagas: None
) -> None:
    """A user_id saga spans every namespace of the org; a token scoped to one
    namespace does not see it (org membership is a flat token's gate); it
    answers found=False, like an unknown id."""
    r = _post(http, "erasure.status", {"erasure_id": "user"}, role="admin")
    assert r.status_code == 200, r.text
    assert r.json()["found"] is False
    assert "u-1" not in r.text


# ---- extraction_policy.get ----


def test_a_scoped_administrator_reaches_the_handler_and_a_scoped_viewer_is_refused_there(
    http: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the gate answers the scoped administrator 400 (no namespace to show
    it) or 403 (the op's role), or when the scoped viewer gets anything but the
    handler's one refusal."""
    from server.memory.app import extraction_policy as ep
    from server.memory.store import extraction_policy as policy_store

    rows = {"": {"policy": "Never store PINs."}, "alerts-bot": {"policy": "Never store names."}}

    async def _get(org: str, namespace: str) -> dict[str, Any] | None:
        return rows.get(namespace) if org == "dev" else None

    monkeypatch.setattr(policy_store, "get", _get)
    body = {"org": "dev", "scope": "namespace", "namespace": "alerts-bot"}
    read = _post(http, "extraction_policy.get", body, role="admin")
    assert read.status_code == 200, read.text
    assert read.json()["org_policy"] == "Never store PINs."
    assert read.json()["policy"] == "Never store names."
    assert read.json()["effective"] == "Never store PINs.\n\nNever store names."
    assert read.json()["namespace_policies"] == []
    for asked in (body, {**body, "namespace": "someone-else"}, {"org": "dev", "scope": "org"}):
        refused = _post(http, "extraction_policy.get", asked, role="viewer")
        assert refused.status_code == 403, refused.text
        assert refused.json()["detail"]["code"] == "AUTH_INSUFFICIENT"
        assert ep._REFUSED in refused.text and "Never store" not in refused.text
    # The scoped administrator reads its own namespace only.
    for asked in ({**body, "namespace": "someone-else"}, {"org": "dev", "scope": "org"}):
        refused = _post(http, "extraction_policy.get", asked, role="admin")
        assert refused.status_code == 403, refused.text
        assert ep._REFUSED in refused.text and "Never store" not in refused.text


# ---- flat tokens keep the plain path ----


def test_a_flat_token_is_unaffected_by_the_flag() -> None:
    flat = AuthInfo(
        subject="u", org="dev", namespaces=[], roles=(Role.WRITER,), is_service_account=False
    )
    asyncio.run(check_authorized(flat, Role.WRITER, org="dev", row_scoped=True))
    asyncio.run(check_authorized(flat, Role.WRITER, org="dev"))
    other_org = AuthInfo(
        subject="u", org="other", namespaces=[], roles=(Role.WRITER,), is_service_account=False
    )
    for flag in (True, False):
        with pytest.raises(PermissionError):
            asyncio.run(check_authorized(other_org, Role.WRITER, org="dev", row_scoped=flag))


def test_op_dataclass_carries_the_flag() -> None:
    assert "row_scoped" in {f.name for f in dataclasses.fields(_op("memory.get_by_id"))}
