"""Probe ops behind the real HTTP router, the real MCP tool call and the real `/mcp`
endpoint: each has a real op's input or answer model and a stand-in handler, so a test
drives both transports end to end without a store."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel

import server.auth.bearer as bearer_mod
import server.core.idempotency as idempotency
import server.transport.mcp_call as mcp_call
import server.transport.mcp_outcome as mcp_outcome
from server.auth.jwt import AuthInfo, TokenError
from server.operations.base import Operation, Role
from server.settings import settings
from server.settings.catalog import OP_BUDGETS_P99_MS

IDENT = {"org": "o", "namespace": "n", "agent": "a"}


def arrays(depth: int, leaf: Any = "leaf") -> Any:
    """`leaf` inside `depth` arrays."""
    value = leaf
    for _ in range(depth):
        value = [value]
    return value


def objects(depth: int, leaf: Any = "leaf") -> Any:
    """`leaf` inside `depth` objects."""
    value = leaf
    for _ in range(depth):
        value = {"a": value}
    return value


def mixed(depth: int) -> Any:
    """An object of arrays and objects in turn, `depth` deep, each holding a scalar beside
    the next level: a value no render drops as empty once it is cut."""
    value: Any = "leaf"
    for level in range(depth):
        value = {"a": value, "n": level} if (depth - level) % 2 else [value, level]
    return value


def depth_of(value: Any) -> int:
    """How many arrays and objects `value` nests, counted without recursion."""
    deepest, stack = 0, [(value, 1)]
    while stack:
        node, level = stack.pop()
        if isinstance(node, dict | list):
            deepest = max(deepest, level)
            stack.extend(
                (m, level + 1) for m in (node if isinstance(node, list) else node.values())
            )
    return deepest


def probe(
    name: str,
    input_model: type[BaseModel],
    output_model: type[BaseModel],
    handler: Callable[[Any], Awaitable[Any]],
    *,
    writes: bool = True,
) -> Operation:
    return Operation(
        name=name,
        input_model=input_model,
        output_model=output_model,
        handler=handler,
        idempotent=writes,
        required_role=Role.VIEWER,
        writes=writes,
    )


def tool(op: Operation) -> str:
    return "loom_" + op.name.replace(".", "_")


@dataclass
class Transports:
    """The two transports around the probe ops, and what the stand-ins recorded."""

    http: TestClient
    auth: AuthInfo
    app: FastAPI
    hashed: list[Any] = field(default_factory=list)
    stored: dict[str, Any] = field(default_factory=dict)

    def post(self, op: Operation, body: Any, key: str = "") -> Any:
        """`POST /v1/{op}`; `body` is the arguments, or the request's bytes as they are."""
        headers = {"Authorization": "Bearer alice", "Content-Type": "application/json"}
        if key:
            headers["Idempotency-Key"] = key
        content = body if isinstance(body, bytes) else json.dumps(body).encode()
        return self.http.post(f"/v1/{op.name}", content=content, headers=headers)

    def call(self, op: Operation, arguments: dict[str, Any], key: str = "") -> dict[str, Any]:
        """The tool call as the MCP dispatcher runs it: the JSON-RPC `result`."""
        if key:
            arguments = {**arguments, "_idempotency_key": key}
        params = {"name": tool(op), "arguments": arguments}
        answer = asyncio.run(mcp_call._call_tool(1, params, auth=self.auth))
        return answer["result"]  # type: ignore[no-any-return]

    def frames(self, op: Operation, arguments: dict[str, Any], *, batch: bool) -> Any:
        """`POST /mcp` with the tool call, alone or in a batch beside a ping: the HTTP
        response."""
        request = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool(op), "arguments": arguments},
        }
        ping = {"jsonrpc": "2.0", "id": 2, "method": "ping"}

        async def _post() -> httpx.Response:
            transport = httpx.ASGITransport(app=self.app)
            async with httpx.AsyncClient(transport=transport) as client:
                return await client.post(
                    "http://test/mcp",
                    content=json.dumps([request, ping] if batch else request),
                    headers={"Content-Type": "application/json"},
                )

        return asyncio.run(_post())


def wire(monkeypatch: pytest.MonkeyPatch, ops: list[Operation]) -> Transports:
    """The probe `ops` served by the real router and MCP, with auth, admission, the
    ledger and the idempotency store replaced by stand-ins."""
    import server.code.app.member_writes as member_writes
    from server.transport import http as http_mod
    from server.transport import mcp

    alice = AuthInfo(
        subject="alice", org="o", namespaces=("n",), roles=(Role.VIEWER,), is_service_account=True
    )
    rows: dict[str, tuple[str, Any]] = {}
    hashed: list[Any] = []
    stored: dict[str, Any] = {}
    request_hash = idempotency.request_hash

    def _hash(payload: Any, **kw: Any) -> str:
        hashed.append(payload)
        return request_hash(payload, **kw)

    async def _check(key: str, body_hash: str) -> idempotency.CacheResult:
        row = rows.get(key)
        if row is None:
            return idempotency.CacheResult(hit=None, conflict=False)
        if row[0] != body_hash:
            return idempotency.CacheResult(hit=None, conflict=True)
        return idempotency.CacheResult(
            hit=idempotency.CacheHit(status_code=200, body=row[1], headers={}), conflict=False
        )

    async def _store(idempotency_key: str, body_hash: str, **kw: Any) -> None:
        rows[idempotency_key] = (body_hash, kw["response_body"])
        stored[idempotency_key] = kw["response_body"]

    async def _noop(*_a: Any, **_k: Any) -> None:
        return None

    def _verify(token: str) -> AuthInfo:
        if token != "alice":
            raise TokenError("bad token")
        return alice

    monkeypatch.setattr(idempotency, "request_hash", _hash)
    monkeypatch.setattr(idempotency, "check", _check)
    monkeypatch.setattr(idempotency, "store", _store)
    monkeypatch.setattr(member_writes, "authorize_op", _noop)
    monkeypatch.setattr("server.transport.gates.admitted", _noop)
    # The namespace's bucket is the process's: a test that sends many calls would drain it.
    monkeypatch.setattr("server.transport.gates.rate_limit", lambda *_a, **_k: None)
    monkeypatch.setattr("server.auth.personal_namespace.ensure_personal_namespace_cached", _noop)
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(http_mod, "ALL_OPERATIONS", ops)
    monkeypatch.setattr(bearer_mod, "authenticate_token", AsyncMock(side_effect=_verify))
    monkeypatch.setattr(http_mod, "_emit_event", lambda *a, **k: None)
    monkeypatch.setattr(mcp_call, "_caller_defaults", _noop)
    monkeypatch.setattr(mcp_call, "_emit_mcp_event", lambda *a, **k: None)
    monkeypatch.setattr(mcp_outcome, "_emit_mcp_event", lambda *a, **k: None)
    monkeypatch.setattr(mcp, "_verify_bearer", AsyncMock(return_value=alice))
    for op in ops:
        monkeypatch.setitem(OP_BUDGETS_P99_MS, op.name, 10_000)  # a probe op's budget
        monkeypatch.setitem(mcp_call.TOOLS_BY_NAME, tool(op), op)
    app = FastAPI()
    app.include_router(http_mod.build_router())
    mcp.attach(app)
    return Transports(http=TestClient(app), auth=alice, app=app, hashed=hashed, stored=stored)
