"""An argument nests at most `MAX_NESTING` arrays and objects: a deeper one is refused by
name before validation, the idempotency gate and the handler, on both transports."""

from __future__ import annotations

import json
from typing import Any

import pytest
from pydantic import BaseModel

from server.core.nesting import MAX_NESTING
from server.operations.base import Operation
from server.operations.registry import ALL_OPERATIONS
from tests.unit.nesting_transports import IDENT, Transports, arrays, objects, probe, wire

_REAL = {op.name: op for op in ALL_OPERATIONS}

# One op per family that takes a free-form argument: the argument, the rest of a valid
# call, and the argument's value nested `depth` arrays and objects.
_FAMILIES: dict[str, tuple[str, dict[str, Any], Any]] = {
    "memory.set": ("value", {**IDENT, "memory_key": "k"}, arrays),
    "memory.bulk_set": (
        "entries",
        IDENT,
        lambda depth: [{"memory_key": "k", "value": arrays(depth - 2)}],
    ),
    "knowledge.add": ("metadata", {**IDENT, "source_uri": "doc://a", "content": "text"}, objects),
    "conversation.append": (
        "metadata",
        {**IDENT, "thread_id": "t", "role": "user", "content": "hello"},
        objects,
    ),
    "task.create": ("brief", {**IDENT, "inbox": "i", "kind": "k", "title": "t"}, objects),
    "run.begin": ("metadata", {**IDENT, "goal": "g"}, objects),
    "observe.record": ("tool_input", {**IDENT, "tool_name": "grep"}, arrays),
    "policy.set": (
        "condition",
        {**IDENT, "policy_id": "p", "effect": "forbid", "actions": ["memory.set"]},
        objects,
    ),
    "procedure.add": (
        "graph",
        {**IDENT, "name": "p", "situation": "s", "steps": ["one", "two"]},
        objects,
    ),
    "tracker.source.add": (
        "mapping",
        {
            "org": "o",
            "name": "s",
            "host": "tracker.example",
            "database": "d",
            "user": "u",
            "password": "p",
            "namespaces": [{"namespace": "qa-n"}],
        },
        objects,
    ),
}


class _Ran(BaseModel):
    ran: bool = True


class _Read(BaseModel):
    org: str
    namespace: str
    agent: str = "-"
    memory_key: str = ""


def _name(real: str) -> str:
    return "test.nest_" + real.replace(".", "_")


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    ran: list[str] = []

    def _handler(name: str) -> Any:
        async def _run(_inp: Any) -> _Ran:
            ran.append(name)
            return _Ran()

        return _run

    ops = {
        real: probe(_name(real), _REAL[real].input_model, _Ran, _handler(real))
        for real in _FAMILIES
    }
    ops["read"] = probe("test.nest_read", _Read, _Ran, _handler("read"), writes=False)
    return {"ops": ops, "ran": ran, "wired": wire(monkeypatch, list(ops.values()))}


def _refusal(op: Operation, argument: str) -> dict[str, Any]:
    return {
        "code": "VALIDATION_FAILED",
        "message": f"{op.name}: argument '{argument}' nests arrays and objects more than 100 deep",
        "field": argument,
    }


def _both(wired: Transports, op: Operation, body: Any, key: str) -> tuple[Any, dict[str, Any]]:
    """The call over HTTP and over MCP, each with an idempotency key."""
    return wired.post(op, body, key + "-http"), wired.call(op, body, key + "-mcp")


@pytest.mark.parametrize("real", sorted(_FAMILIES))
def test_an_argument_nested_to_the_bound_is_served(env: dict[str, Any], real: str) -> None:
    """Fails when the bound refuses an argument of `MAX_NESTING` levels: the handler
    runs on both transports."""
    argument, rest, nested = _FAMILIES[real]
    op = env["ops"][real]
    over_http, over_mcp = _both(env["wired"], op, {**rest, argument: nested(MAX_NESTING)}, "at")
    assert over_http.status_code == 200, over_http.text
    assert over_mcp["isError"] is False, over_mcp
    assert env["ran"] == [real, real]


@pytest.mark.parametrize("depth", [MAX_NESTING + 1, 9_000])
@pytest.mark.parametrize("real", sorted(_FAMILIES))
def test_an_argument_nested_past_the_bound_is_refused_by_name(
    env: dict[str, Any], real: str, depth: int
) -> None:
    """Fails when a deeper argument reaches validation, the idempotency gate or the
    handler: both transports answer the same code, message and field, and nothing ran or
    was hashed."""
    argument, rest, nested = _FAMILIES[real]
    op = env["ops"][real]
    over_http, over_mcp = _both(env["wired"], op, {**rest, argument: nested(depth)}, "past")
    assert over_http.status_code == 422
    assert over_http.json() == {"detail": _refusal(op, argument)}
    assert over_mcp["isError"] is True
    assert over_mcp["structuredContent"] == {**_refusal(op, argument), "op": op.name}
    assert env["ran"] == [] and env["wired"].hashed == []


def test_a_read_refuses_a_deep_argument_it_has_no_field_for(env: dict[str, Any]) -> None:
    """Fails when only a write, or only a field of the op's input, is bounded."""
    op = env["ops"]["read"]
    body = {**IDENT, "memory_key": "k", "extra": objects(MAX_NESTING + 1)}
    over_http, over_mcp = _both(env["wired"], op, body, "read")
    assert over_http.status_code == 422
    assert over_http.json() == {"detail": _refusal(op, "extra")}
    assert over_mcp["structuredContent"] == {**_refusal(op, "extra"), "op": op.name}
    served = env["wired"].post(op, {**body, "extra": objects(MAX_NESTING)})
    assert served.status_code == 200 and served.json()["ignored_args"] == ["extra"]
    assert env["ran"] == ["read"]


def test_the_first_deep_argument_in_sorted_order_is_named(env: dict[str, Any]) -> None:
    """Fails when the refusal names an argument by the body's order, or names two."""
    op = env["ops"]["memory.set"]
    deep = arrays(MAX_NESTING + 1)
    body = {"value": deep, **IDENT, "memory_key": "k", "tags": deep, "another": deep}
    over_http, over_mcp = _both(env["wired"], op, body, "two")
    assert over_http.json() == {"detail": _refusal(op, "another")}
    assert over_mcp["structuredContent"] == {**_refusal(op, "another"), "op": op.name}


@pytest.mark.parametrize("name", ["\ud800", "n" * 200_000], ids=["lone-surrogate", "long"])
def test_a_deep_argument_whose_name_cannot_be_echoed_is_not_named(
    env: dict[str, Any], name: str
) -> None:
    """Fails when the refusal echoes a name UTF-8 cannot encode, or one past the echo
    budget: the answer says `an argument` and carries no `field`."""
    op = env["ops"]["read"]
    body = {**IDENT, "memory_key": "k", name: arrays(MAX_NESTING + 1)}
    detail = {
        "code": "VALIDATION_FAILED",
        "message": f"{op.name}: an argument nests arrays and objects more than 100 deep",
    }
    # The body spells a lone surrogate as its escape, as a client sends it.
    over_http = env["wired"].post(op, json.dumps(body, ensure_ascii=True).encode())
    assert over_http.status_code == 422
    assert over_http.json() == {"detail": detail}
    over_mcp = env["wired"].call(op, body)
    assert over_mcp["isError"] is True
    assert over_mcp["structuredContent"] == {**detail, "op": op.name}
    assert env["ran"] == []


def _dotted(parts: int) -> dict[str, Any]:
    """An object with one key of `parts` parts."""
    return {".".join("a" for _ in range(parts)): 1}


@pytest.mark.parametrize("real", ["memory.set", "knowledge.add"])
def test_each_dot_of_an_object_key_counts_as_a_level_of_the_argument(
    env: dict[str, Any], real: str
) -> None:
    """Fails when an object key is not read: an argument whose key has `MAX_NESTING`
    parts is served, and one more part is refused by name on both transports."""
    argument, rest, _nested = _FAMILIES[real]
    op, wired = env["ops"][real], env["wired"]
    over_http, over_mcp = _both(wired, op, {**rest, argument: _dotted(MAX_NESTING)}, "at")
    assert over_http.status_code == 200, over_http.text
    assert over_mcp["isError"] is False, over_mcp
    assert env["ran"] == [real, real]
    over_http, over_mcp = _both(wired, op, {**rest, argument: _dotted(MAX_NESTING + 1)}, "past")
    assert over_http.status_code == 422
    assert over_http.json() == {"detail": _refusal(op, argument)}
    assert over_mcp["structuredContent"] == {**_refusal(op, argument), "op": op.name}
    assert env["ran"] == [real, real] and len(wired.hashed) == 2


@pytest.mark.parametrize("name", ["_idempotency_key", "idempotency_key"])
@pytest.mark.parametrize("batch", [False, True], ids=["frame", "batch"])
def test_a_deep_idempotency_key_argument_is_refused_by_name_over_mcp(
    env: dict[str, Any], name: str, batch: bool
) -> None:
    """Fails when the key is taken out of the arguments before the bound reads them: a
    key nested past the bound is refused as any argument is, and one within it is the
    call's key as before."""
    op, wired = env["ops"]["memory.set"], env["wired"]
    call = {**IDENT, "memory_key": "k", "value": "v"}
    response = wired.frames(op, {**call, name: arrays(MAX_NESTING + 1)}, batch=batch)
    assert response.status_code == 200, response.text
    frames = response.json() if batch else [response.json()]
    (frame,) = [f for f in frames if f["id"] == 1]
    assert frame["result"]["isError"] is True
    told = frame["result"]["structuredContent"]
    assert {field: told[field] for field in ("code", "message", "field")} == _refusal(op, name)
    assert env["ran"] == [] and wired.hashed == []

    first = wired.call(op, {**call, name: arrays(MAX_NESTING)})
    again = wired.call(op, {**call, name: arrays(MAX_NESTING)})
    assert first["isError"] is False and again["_meta"]["idempotentReplay"] is True
    assert env["ran"] == ["memory.set"]


@pytest.mark.asyncio
async def test_the_write_of_a_memory_refuses_a_value_built_past_the_bound() -> None:
    """Fails when a value a handler builds around an argument is stored nested deeper
    than a restore accepts: the phase every `memory.set` passes refuses it with a 422,
    as an HTTPException, before the value is serialized."""
    from fastapi import HTTPException

    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import write
    from server.memory.app.set_commit import _SetWrite

    for value in ({"metadata": objects(MAX_NESTING)}, _dotted(MAX_NESTING + 1)):
        w = _SetWrite(
            input=MemorySetInput(**IDENT, memory_key="k", value=value),
            version=1,
            retyped_from="",
            existing=None,
            expires_at=None,
        )
        with pytest.raises(HTTPException) as refused:
            await write._set_prepare_value(w)
        assert refused.value.status_code == 422
        assert refused.value.detail == {
            "code": "VALIDATION_FAILED",
            "message": "the value to store nests arrays and objects more than 100 deep",
        }
        assert w.serialized_value == ""
