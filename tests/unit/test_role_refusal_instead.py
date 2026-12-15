"""A role refusal says who makes the call and where, to a caller that reads the namespace.

`entity.decide` names a namespace admin and the dashboard places in its declaration
(`Operation.refused_instead`). The shared gate ends the role refusal with it, so the HTTP
403 and an MCP role refusal carry it alike; a caller the gate keeps out of the namespace
gets the refusal as an op without one answers it, which tells nothing about the
namespace."""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest

from server.auth.jwt import AuthInfo
from server.core.grant_cache import GrantMap
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.transport import gates
from tests.unit.ch_fake import RecordingCH

DECIDE = OPERATIONS_BY_NAME["entity.decide"]
POINTER = "Graph view, select the name, then Identity"


def _token(*namespaces: str, role: Role = Role.WRITER) -> AuthInfo:
    return AuthInfo(
        subject="dana@acme.io",
        org="acme",
        namespaces=namespaces,
        roles=(role,),
        is_service_account=False,
    )


@pytest.fixture(autouse=True)
def _gate(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real role gate, on a subject that holds no grant, with nothing provisioned."""

    async def _nothing(*_a: Any, **_k: Any) -> None:
        return None

    async def _no_grants(org: str, subject: str) -> GrantMap:
        return GrantMap(ranks={})

    monkeypatch.setattr("server.auth.tenancy.acted_for_and_held", _nothing)
    monkeypatch.setattr("server.auth.personal_namespace.ensure_personal_namespace_cached", _nothing)
    monkeypatch.setattr("server.core.grant_cache.grant_map", _no_grants)
    RecordingCH(strict=False).install(monkeypatch)


async def _refusal(op: Any, auth: AuthInfo) -> str:
    target = gates.authz_target(op, org="acme", namespace="people", auth=auth)
    with pytest.raises(PermissionError) as refused:
        await gates.authorize(op, auth, target, transport="http")
    return str(refused.value)


async def test_a_writer_is_told_who_decides_identity_and_where() -> None:
    said = await _refusal(DECIDE, _token("people"))
    assert said.endswith(f" {DECIDE.refused_instead}"), said
    assert POINTER in said and "Settings → Structure → Entity identity" in said
    # The gate's own words come first, unchanged.
    plain = await _refusal(dataclasses.replace(DECIDE, refused_instead=""), _token("people"))
    assert said.startswith(plain) and "ADMIN" in plain


async def test_a_caller_with_no_role_on_the_namespace_gets_the_refusal_as_it_was() -> None:
    stranger = _token("elsewhere")
    said = await _refusal(DECIDE, stranger)
    assert said == await _refusal(dataclasses.replace(DECIDE, refused_instead=""), stranger)
    assert POINTER not in said


async def test_an_admin_is_admitted() -> None:
    admin = _token("people", role=Role.ADMIN)
    target = gates.authz_target(DECIDE, org="acme", namespace="people", auth=admin)
    await gates.authorize(DECIDE, admin, target, transport="http")
