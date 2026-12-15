"""What a cell action answers decides what the coordinator records: a refusal before
the endpoint runs carries the before-business envelope (known no action), and a
failure after the business started never does (unsettled)."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI, HTTPException

from server.cli import cell_each_http
from server.core.hashing import sha256_value
from server.insights.app import cell_admin_auth
from server.insights.app import cell_admin_routes as routes
from server.insights.app.cell_admin_auth import AutomationBinding, VerifiedCellAdmin
from server.settings import settings
from tests.unit.principals import principal

_RUN_ID = "a046002d-c888-4b54-852b-167f1cb8a443"
_TARGET = {
    "cell": "alpha",
    "deployment_id": "deploy-alpha",
    "automation": {"name": "automation-alpha"},
}


def _sent(action: str, arguments: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """The body the coordinator sends and the state it judges the answer against."""
    digest = sha256_value({"action": action, "arguments": arguments})
    state = {
        "run_id": _RUN_ID,
        "outcomes": {"alpha": {"attempt": 1}},
        "command": {"action": action, "digest": digest},
    }
    return {"context": cell_each_http._context(_TARGET, state), **arguments}, state


async def _post(app: FastAPI, action: str, body: dict[str, Any] | str) -> httpx.Response:
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="https://cell.example") as client:
        if isinstance(body, str):
            headers = {"content-type": "application/json"}
            return await client.post("/v1/admin/cell." + action, content=body, headers=headers)
        return await client.post("/v1/admin/cell." + action, json=body)


def _app() -> FastAPI:
    app = FastAPI()
    app.include_router(routes.cell_admin_router)
    return app


def _verified(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    auth = principal(
        "platform_admin", namespaces=(), subject="sa:automation-alpha", token_id="token"
    )
    verified = VerifiedCellAdmin(
        auth, AutomationBinding("alpha", "deploy-alpha", "automation-alpha", "A" * 43)
    )
    monkeypatch.setattr(routes, "verify_automation", AsyncMock(return_value=verified))
    emit = AsyncMock(return_value="f" * 64)
    monkeypatch.setattr(routes.audit, "emit_strict", emit)
    return emit


def _authenticated(monkeypatch: pytest.MonkeyPatch) -> None:
    auth = principal(
        "platform_admin", namespaces=(), subject="sa:automation-alpha", token_id="token"
    )

    async def admitted(request: Any) -> Any:
        return auth

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(cell_admin_auth, "require_admin", admitted)


async def test_a_missing_bearer_is_a_known_no_action(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    business = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.actions, "settings_list", business)
    body, state = _sent("settings_list", {})
    response = await _post(_app(), "settings_list", body)
    assert response.status_code == 401
    answer = response.json()
    assert answer["phase"] == "before_business"
    assert cell_each_http._no_action(answer, _TARGET, state) == "AUTOMATION_REQUIRED"
    business.assert_not_awaited()


@pytest.mark.parametrize("subject", ["acme/user:alice", " user:abc", "everyone ", " sa:retired"])
async def test_a_request_model_refusal_is_a_known_no_action(
    monkeypatch: pytest.MonkeyPatch, subject: str
) -> None:
    _authenticated(monkeypatch)
    verify = AsyncMock(side_effect=AssertionError("verification reached"))
    monkeypatch.setattr(routes, "verify_automation", verify)
    arguments = {"subject": subject, "reason": "retire"}
    body, state = _sent("subject_revoke", arguments)
    response = await _post(_app(), "subject_revoke", body)
    assert response.status_code == 422
    answer = response.json()
    assert cell_each_http._no_action(answer, _TARGET, state) == "INVALID_ARGUMENTS"
    verify.assert_not_awaited()


async def test_a_deadline_inside_finish_after_record_is_not_a_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth import subject_revocation

    _authenticated(monkeypatch)
    _verified(monkeypatch)
    monkeypatch.setattr(routes, "ACTION_TIMEOUT_S", 0.2)
    record = AsyncMock(return_value=({"jti": "sa:retired"}, False))

    async def finish(*args: Any, **kwargs: Any) -> Any:
        await asyncio.sleep(10)

    monkeypatch.setattr(subject_revocation, "record", record)
    monkeypatch.setattr(subject_revocation, "finish", finish)
    body, state = _sent("subject_revoke", {"subject": "sa:retired", "reason": "retire"})
    response = await _post(_app(), "subject_revoke", body)
    record.assert_awaited_once()
    assert response.status_code == 500
    answer = response.json() if "json" in response.headers.get("content-type", "") else {}
    assert cell_each_http._no_action(answer, _TARGET, state) is None


async def test_unavailable_verification_is_a_retryable_known_no_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def unavailable(request: Any) -> Any:
        raise HTTPException(503, detail={"code": "AUTH_UNAVAILABLE"}, headers={"Retry-After": "5"})

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(cell_admin_auth, "require_admin", unavailable)
    business = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.actions, "settings_list", business)
    body, state = _sent("settings_list", {})
    response = await _post(_app(), "settings_list", body)
    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    answer = response.json()
    assert answer["phase"] == "before_business"
    assert cell_each_http._no_action(answer, _TARGET, state) == "SECURITY_UNAVAILABLE"
    business.assert_not_awaited()


async def test_a_body_that_is_not_strict_json_carries_no_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The gate refuses it, but a document two parsers could read two ways names
    no context to certify: the refusal carries no before-business envelope."""
    _authenticated(monkeypatch)
    business = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.actions, "settings_list", business)
    body, state = _sent("settings_list", {})
    context = json.dumps(body["context"])
    raw = '{"context": ' + context + ', "context": ' + context + "}"
    response = await _post(_app(), "settings_list", raw)
    assert response.status_code == 400
    answer = response.json()
    assert "before_business" not in response.text
    assert cell_each_http._no_action(answer, _TARGET, state) is None
    business.assert_not_awaited()


async def test_an_owner_refusal_after_the_started_audit_is_unsettled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _authenticated(monkeypatch)
    emit = _verified(monkeypatch)
    owner = AsyncMock(side_effect=HTTPException(409, detail={"code": "invalid_arguments"}))
    monkeypatch.setattr(routes.actions, "settings_list", owner)
    body, state = _sent("settings_list", {})
    response = await _post(_app(), "settings_list", body)
    owner.assert_awaited_once()
    assert [call.args[0] for call in emit.await_args_list] == ["cell.each_started"]
    assert response.status_code == 409
    answer = response.json()
    assert "phase" not in answer
    assert "before_business" not in response.text
    assert cell_each_http._no_action(answer, _TARGET, state) is None


async def test_retiring_a_key_the_cell_does_not_hold_is_a_known_no_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.app import cell_admin_actions

    _authenticated(monkeypatch)
    emit = _verified(monkeypatch)
    monkeypatch.setattr(cell_admin_actions, "get_client", lambda: object())
    listing = AsyncMock(return_value=[{"kid": "k-held"}])
    monkeypatch.setattr(cell_admin_actions.keyring, "listing", listing)
    retire = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.security_actions.keyring, "retire", retire)
    body, state = _sent("signing_keys_retire", {"kid": "k-unknown"})
    response = await _post(_app(), "signing_keys_retire", body)
    assert response.status_code == 422
    answer = response.json()
    assert answer["phase"] == "before_business"
    assert cell_each_http._no_action(answer, _TARGET, state) == "INVALID_ARGUMENTS"
    emit.assert_not_awaited()
    retire.assert_not_awaited()


@pytest.mark.parametrize("root_row", ["match", "other"])
async def test_a_retire_the_keyring_would_refuse_is_a_known_no_action(
    monkeypatch: pytest.MonkeyPatch, root_row: str
) -> None:
    from datetime import UTC, datetime

    from server.insights.app import cell_admin_actions

    keyring = cell_admin_actions.keyring
    _authenticated(monkeypatch)
    emit = _verified(monkeypatch)
    monkeypatch.setattr(cell_admin_actions, "get_client", lambda: object())
    now = datetime(2026, 1, 1, tzinfo=UTC)
    held = keyring.SigningKey("k-held", "HS256", "secret", "", now)
    # "match": the held key is the only signer. "other": the root still signs, but the
    # keyring was recorded under another root secret.
    retired = frozenset({keyring.ROOT_KID}) if root_row == "match" else frozenset()
    view = keyring._View(keys={"k-held": held}, retired=retired, root_row=root_row)
    monkeypatch.setattr(keyring, "_read", AsyncMock(return_value=view))
    monkeypatch.setattr(keyring, "_store_now", AsyncMock(return_value=now))
    listing = AsyncMock(return_value=[{"kid": "k-held"}])
    monkeypatch.setattr(keyring, "listing", listing)
    retire = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.security_actions.keyring, "retire", retire)
    body, state = _sent("signing_keys_retire", {"kid": "k-held"})
    response = await _post(_app(), "signing_keys_retire", body)
    assert response.status_code == 422
    answer = response.json()
    assert answer["phase"] == "before_business"
    assert cell_each_http._no_action(answer, _TARGET, state) == "INVALID_ARGUMENTS"
    emit.assert_not_awaited()
    retire.assert_not_awaited()


@pytest.mark.parametrize(
    ("root_row", "soon"), [("match", "--activate-in must be at least 60 s"), ("other", None)]
)
async def test_a_rotate_the_keyring_would_refuse_is_a_known_no_action(
    monkeypatch: pytest.MonkeyPatch, root_row: str, soon: str | None
) -> None:
    """Too soon, or a keyring recorded under another root secret, which `rotate` refuses."""
    from server.insights.app import cell_admin_actions

    keyring = cell_admin_actions.keyring
    _authenticated(monkeypatch)
    emit = _verified(monkeypatch)
    monkeypatch.setattr(cell_admin_actions, "get_client", lambda: object())
    monkeypatch.setattr(
        type(cell_admin_actions.settings), "jwt_secret_is_dev_default", lambda self: False
    )
    monkeypatch.setattr(keyring, "_read", AsyncMock(return_value=keyring._View(root_row=root_row)))
    monkeypatch.setattr(keyring, "too_soon", AsyncMock(return_value=soon))
    rotate = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.security_actions.keyring, "rotate", rotate)
    body, state = _sent("signing_keys_rotate", {"algorithm": "HS256", "activate_in": 10.0})
    response = await _post(_app(), "signing_keys_rotate", body)
    assert response.status_code == 422
    assert cell_each_http._no_action(response.json(), _TARGET, state) == "INVALID_ARGUMENTS"
    emit.assert_not_awaited()
    rotate.assert_not_awaited()


async def test_a_key_retired_elsewhere_after_the_check_is_unsettled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.app import cell_admin_actions

    _authenticated(monkeypatch)
    emit = _verified(monkeypatch)
    monkeypatch.setattr(cell_admin_actions, "get_client", lambda: object())
    monkeypatch.setattr(routes.security_actions, "get_client", lambda: object())
    listing = AsyncMock(return_value=[{"kid": "k-held"}])
    monkeypatch.setattr(cell_admin_actions.keyring, "listing", listing)
    monkeypatch.setattr(cell_admin_actions.keyring, "retire_refusal", AsyncMock(return_value=None))
    retire = AsyncMock(return_value=False)
    monkeypatch.setattr(routes.security_actions.keyring, "retire", retire)
    body, state = _sent("signing_keys_retire", {"kid": "k-held"})
    response = await _post(_app(), "signing_keys_retire", body)
    retire.assert_awaited_once()
    assert [call.args[0] for call in emit.await_args_list] == ["cell.each_started"]
    assert response.status_code == 500
    answer = response.json() if "json" in response.headers.get("content-type", "") else {}
    assert cell_each_http._no_action(answer, _TARGET, state) is None


async def test_an_answer_too_large_with_its_envelope_is_never_audited_completed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _authenticated(monkeypatch)
    emit = _verified(monkeypatch)
    monkeypatch.setattr(routes, "MAX_RESPONSE_BYTES", 1000)
    # The result alone fits the allowance; with the response metadata it does not.
    owner = AsyncMock(return_value={"rows": "r" * 900})
    monkeypatch.setattr(routes.actions, "settings_list", owner)
    body, _state = _sent("settings_list", {})
    response = await _post(_app(), "settings_list", body)
    owner.assert_awaited_once()
    assert [call.args[0] for call in emit.await_args_list] == ["cell.each_started"]
    assert response.status_code == 500


async def test_a_rotate_on_the_dev_default_secret_is_a_known_no_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.app import cell_admin_actions

    _authenticated(monkeypatch)
    emit = _verified(monkeypatch)
    monkeypatch.setattr(
        type(cell_admin_actions.settings), "jwt_secret_is_dev_default", lambda self: True
    )
    rotate = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.security_actions.keyring, "rotate", rotate)
    body, state = _sent("signing_keys_rotate", {"algorithm": "HS256", "activate_in": 600.0})
    response = await _post(_app(), "signing_keys_rotate", body)
    assert response.status_code == 422
    answer = response.json()
    assert answer["phase"] == "before_business"
    assert cell_each_http._no_action(answer, _TARGET, state) == "INVALID_ARGUMENTS"
    emit.assert_not_awaited()
    rotate.assert_not_awaited()


async def test_a_store_failure_before_the_started_audit_is_cell_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.app import cell_admin_actions

    _authenticated(monkeypatch)
    emit = _verified(monkeypatch)
    monkeypatch.setattr(cell_admin_actions, "get_client", lambda: object())
    listing = AsyncMock(side_effect=RuntimeError("ClickHouse is unreachable"))
    monkeypatch.setattr(cell_admin_actions.keyring, "listing", listing)
    retire = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.security_actions.keyring, "retire", retire)
    body, state = _sent("signing_keys_retire", {"kid": "k-held"})
    response = await _post(_app(), "signing_keys_retire", body)
    assert response.status_code == 503
    answer = response.json()
    assert answer["phase"] == "before_business"
    assert cell_each_http._no_action(answer, _TARGET, state) == "CELL_UNAVAILABLE"
    emit.assert_not_awaited()
    retire.assert_not_awaited()


async def test_an_unconfirmed_started_audit_is_cell_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _authenticated(monkeypatch)
    emit = _verified(monkeypatch)
    emit.return_value = ""
    business = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.actions, "settings_list", business)
    body, state = _sent("settings_list", {})
    response = await _post(_app(), "settings_list", body)
    assert response.status_code == 503
    assert cell_each_http._no_action(response.json(), _TARGET, state) == "CELL_UNAVAILABLE"
    business.assert_not_awaited()


async def test_a_verification_error_is_security_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _authenticated(monkeypatch)
    verify = AsyncMock(side_effect=RuntimeError("revocation list unreadable"))
    monkeypatch.setattr(routes, "verify_automation", verify)
    business = AsyncMock(side_effect=AssertionError("business reached"))
    monkeypatch.setattr(routes.actions, "settings_list", business)
    body, state = _sent("settings_list", {})
    response = await _post(_app(), "settings_list", body)
    assert response.status_code == 503
    assert cell_each_http._no_action(response.json(), _TARGET, state) == "SECURITY_UNAVAILABLE"
    business.assert_not_awaited()


async def test_a_cross_site_request_is_browser_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    _authenticated(monkeypatch)
    verify = AsyncMock(side_effect=AssertionError("verification reached"))
    monkeypatch.setattr(routes, "verify_automation", verify)
    body, state = _sent("settings_list", {})
    transport = httpx.ASGITransport(app=_app(), raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="https://cell.example") as client:
        response = await client.post(
            "/v1/admin/cell.settings_list",
            json=body,
            headers={"origin": "https://elsewhere.example"},
        )
    assert response.status_code == 403
    assert cell_each_http._no_action(response.json(), _TARGET, state) == "BROWSER_REFUSED"
    verify.assert_not_awaited()
