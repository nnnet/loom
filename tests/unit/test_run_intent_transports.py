"""`run.intent` takes its run from the `X-Loom-Run-Id` header when the body names none,
over HTTP and MCP alike; an MCP connection on the assistant toolset, whose header is an
answer id, claims no run. `GET /v1/health` tells a coding plugin whether to call the op
before an edit, and who sees its run's presence."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import server.auth.bearer as bearer_mod
from server.auth.jwt import AuthInfo
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from tests.unit.ch_fake import RecordingCH

CLAIMED = {"org": "o", "namespace": "n", "run_id": "cc-1", "status": "active", "user_id": "-"}
HEADER = {"X-Loom-Run-Id": "cc-1"}


def _runs(monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
    """ClickHouse holds the active run `cc-1` of o/n, with no live state and so no
    repository: a call records nothing and answers which run it named."""
    ch = RecordingCH(strict=False)
    ch.on(
        "FROM loom.agent_runs FINAL",
        lambda sql, params: [CLAIMED] if params.get("rid") == "cc-1" else [],
    )
    return ch.install(monkeypatch, "server.tasks.app.run_resolve", "server.tasks.app.run_intent")


def _http(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    from server.transport import http as http_mod

    token = AuthInfo(
        subject="sa:alice",
        org="o",
        namespaces=("n",),
        roles=(Role.WRITER,),
        is_service_account=True,
    )

    async def _noop(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr("server.transport.gates.admitted", _noop)
    monkeypatch.setattr("server.auth.personal_namespace.ensure_personal_namespace_cached", _noop)
    monkeypatch.setattr("server.knowledge.app.session_admission.require", _noop)
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "identity_provider", "", raising=False)
    monkeypatch.setattr(bearer_mod, "authenticate_token", AsyncMock(return_value=token))
    monkeypatch.setattr(http_mod, "ALL_OPERATIONS", [OPERATIONS_BY_NAME["run.intent"]])
    monkeypatch.setattr(http_mod, "_emit_event", lambda *a, **k: None)
    app = FastAPI()
    app.include_router(http_mod.build_router())
    return TestClient(app, raise_server_exceptions=False)


def _mcp(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    import server.transport.mcp as mcp
    import server.transport.mcp_call as mcp_call

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "o", "namespace": "n", "agent": "claude-code"}

    monkeypatch.setattr(settings, "identity_provider", "single-user")
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    app = FastAPI()
    mcp.attach(app)
    return TestClient(app)


def _call(arguments: dict[str, Any]) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": 7,
        "method": "tools/call",
        "params": {"name": "loom_op", "arguments": {"op": "run.intent", "arguments": arguments}},
    }


def test_over_http_the_header_names_the_run_a_body_leaves_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _runs(monkeypatch)
    sent = _http(monkeypatch).post(
        "/v1/run.intent",
        json={"org": "o", "namespace": "n", "paths": ["src/a.py"]},
        headers={"Authorization": "Bearer t", **HEADER},
    )
    assert sent.status_code == 200, sent.text
    assert (sent.json()["run_id"], sent.json()["cause"]) == ("cc-1", "no_repository")


def test_over_http_no_header_and_no_run_id_requires_one(monkeypatch: pytest.MonkeyPatch) -> None:
    _runs(monkeypatch)
    sent = _http(monkeypatch).post(
        "/v1/run.intent",
        json={"org": "o", "namespace": "n", "paths": ["src/a.py"]},
        headers={"Authorization": "Bearer t"},
    )
    assert sent.status_code == 422, sent.text
    assert "RUN_REQUIRED" in sent.text


def test_over_mcp_the_header_names_the_run_a_call_leaves_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _runs(monkeypatch)
    result = _mcp(monkeypatch).post("/mcp", json=_call({"paths": ["src/a.py"]}), headers=HEADER)
    text = str(result.json()["result"])
    assert "cc-1" in text and "no_repository" in text


@pytest.mark.parametrize(("query", "claimed"), [("", "cc-1"), ("?toolset=assistant", "")])
def test_an_mcp_connection_claims_the_headers_run_except_on_the_assistant_toolset(
    monkeypatch: pytest.MonkeyPatch, query: str, claimed: str
) -> None:
    import server.transport.mcp as mcp

    bound: list[str] = []
    real = mcp.set_claimed_run

    def record(value: object) -> Any:
        bound.append(str(value))
        return real(value)

    monkeypatch.setattr(mcp, "set_claimed_run", record)
    listing = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
    _mcp(monkeypatch).post(f"/mcp{query}", json=listing, headers=HEADER)
    assert bound == [claimed]


def _health(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """`GET /v1/health` over a ClickHouse that answers."""
    from server import boot
    from server.health import health_router

    class _Answering:
        async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
            return {"one": 1}

    monkeypatch.setattr("server.core.ch.get_client", lambda: _Answering())
    monkeypatch.setattr(boot, "SKIPPED_PENDING_MIGRATIONS", ())
    app = FastAPI()
    app.include_router(health_router)
    return TestClient(app)


def test_health_advertises_the_edit_hook_by_its_live_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On by default; a plugin reads the key at session start, so turning the setting
    off at run time changes the next answer, with no restart."""
    from server.settings.catalog import TaskSettings

    client = _health(monkeypatch)
    assert TaskSettings.model_fields["run_intent_hook_enabled"].default is True
    monkeypatch.setattr(settings, "run_intent_hook_enabled", True)
    assert client.get("/v1/health").json()["run_intent_hook"] is True
    monkeypatch.setattr(settings, "run_intent_hook_enabled", False)
    assert client.get("/v1/health").json()["run_intent_hook"] is False


@pytest.mark.parametrize("scope", ["maintainers", "readers", "off"])
def test_health_advertises_the_presence_scope_by_its_live_setting(
    monkeypatch: pytest.MonkeyPatch, scope: str
) -> None:
    """A plugin's presence notice says who sees the run from this key, and reads a
    missing key as `off`; a change of the setting at run time is in the next answer."""
    monkeypatch.setattr(settings, "run_presence_scope", scope)
    assert _health(monkeypatch).get("/v1/health").json()["run_presence_scope"] == scope
