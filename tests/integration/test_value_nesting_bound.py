"""A value nests at most 100 arrays and objects, end to end.

- `memory.set` refuses a deeper value by name and stores nothing; one at the bound is
  stored and read whole.
- A stored value deeper than an answer carries is read cut, with `answer: nesting_cut`
  in `degraded`, over HTTP and MCP; it is deleted and erased as any other.
- `namespace.restore` refuses a snapshot that holds a deeper value, naming the memory,
  and writes nothing.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from typing import Any

import httpx
import pytest

from tests.integration._resources import past_rate_limit, unique_org

_NOTE = "answer: nesting_cut"
_CUT_AT = 116


def _arrays(depth: int) -> Any:
    value: Any = "leaf"
    for _ in range(depth):
        value = [value]
    return value


def _text(depth: int) -> str:
    """The stored text of `_arrays(depth)`."""
    return "[" * depth + '"leaf"' + "]" * depth


def _depth(value: Any) -> int:
    deepest, stack = 0, [(value, 1)]
    while stack:
        node, level = stack.pop()
        if isinstance(node, dict | list):
            deepest = max(deepest, level)
            stack.extend(
                (m, level + 1) for m in (node if isinstance(node, list) else node.values())
            )
    return deepest


class _Caller:
    """An org admin of a fresh org, calling the server over HTTP and MCP."""

    def __init__(self, base_url: str, token: str, org: str) -> None:
        self.org = org
        self.namespace = f"nest-{uuid.uuid4().hex[:8]}"
        self.ident = {"org": org, "namespace": self.namespace, "agent": "writer"}
        self._client = httpx.AsyncClient(
            base_url=base_url, headers={"Authorization": f"Bearer {token}"}, timeout=120.0
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def health(self) -> dict[str, Any]:
        return (await self._client.get("/v1/health")).json()  # type: ignore[no-any-return]

    async def post(self, op: str, body: dict[str, Any]) -> httpx.Response:
        return await past_rate_limit(lambda: self._client.post(f"/v1/{op}", json=body))

    async def ok(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        r = await self.post(op, body)
        assert r.status_code == 200, (op, r.status_code, r.text[:500])
        return r.json()  # type: ignore[no-any-return]

    async def tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        """The result of one MCP tool call."""
        frame = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }
        r = await past_rate_limit(
            lambda: self._client.post(
                "/mcp", json=frame, headers={"Accept": "application/json, text/event-stream"}
            )
        )
        assert r.status_code == 200, (name, r.status_code, r.text[:500])
        if "text/event-stream" in r.headers.get("content-type", ""):
            (data,) = [ln[5:] for ln in r.text.splitlines() if ln.startswith("data:")]
            return json.loads(data)["result"]  # type: ignore[no-any-return]
        return r.json()["result"]  # type: ignore[no-any-return]


@pytest.fixture
async def caller(control_plane_url: str, mint_test_token: Any) -> Any:
    org = unique_org("nesting")
    token = mint_test_token(org=org, namespaces=["*"], roles=["org_admin", "admin", "writer"])
    c = _Caller(control_plane_url, token, org)
    try:
        yield c
    finally:
        await c.close()


def _plant(ch_client: Any, caller: _Caller, key: str, text: str) -> None:
    """Store `text` as the newest version of `key`'s row, as a writer without the bound
    left it: a copy of the stored row at the next version, with the text's hash (the
    compact dump of an array of strings is its text). The text of an object is stored
    in the JSON column too, as a write stores it."""
    column = "CAST({text:String}, 'JSON')" if text.startswith("{") else "value_json"
    ch_client.command(
        "INSERT INTO loom.memory SELECT * REPLACE ({text:String} AS value, "
        f"{column} AS value_json, "
        "lower(hex(SHA256({text:String}))) AS content_sha256, version + 1 AS version) "
        "FROM (SELECT * FROM loom.memory FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND memory_key = {key:String})",
        parameters={"text": text, "org": caller.org, "ns": caller.namespace, "key": key},
    )


def _dotted(parts: int, part: str = "a") -> dict[str, Any]:
    """An object with one key of `parts` parts."""
    return {".".join(part for _ in range(parts)): 1}


def _rendered(parts: int, part: str = "a") -> Any:
    """`_dotted(parts, part)` as the JSON column holds it: one object per part."""
    value: Any = 1
    for _ in range(parts):
        value = {part: value}
    return value


def _stored(ch_client: Any, caller: _Caller, key: str) -> tuple[Any, ...]:
    """The newest row of `key` as the store holds it: its value text, JSON column,
    content hash, tags and version."""
    found = ch_client.query(
        "SELECT value, toString(value_json), toString(content_sha256), tags, version "
        "FROM loom.memory FINAL WHERE org = {org:String} AND namespace = {ns:String} "
        "AND memory_key = {key:String}",
        parameters={"org": caller.org, "ns": caller.namespace, "key": key},
    )
    (row,) = found.result_rows
    return tuple(row)


def _rows(ch_client: Any, org: str, namespace: str) -> int:
    found = ch_client.query(
        "SELECT count() FROM loom.memory WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org, "ns": namespace},
    )
    return int(found.result_rows[0][0])


async def test_a_write_refuses_a_value_nested_past_the_bound_and_stores_one_at_it(
    caller: _Caller,
) -> None:
    """Fails when `memory.set` stores a value an answer cannot carry, or refuses one
    nested to the bound."""
    refused = await caller.post(
        "memory.set", {**caller.ident, "memory_key": "past", "value": _arrays(101)}
    )
    assert refused.status_code == 422
    detail = refused.json()["detail"]
    assert {name: detail[name] for name in ("code", "message", "field")} == {
        "code": "VALIDATION_FAILED",
        "message": "memory.set: argument 'value' nests arrays and objects more than 100 deep",
        "field": "value",
    }
    assert (await caller.ok("memory.get", {**caller.ident, "memory_key": "past"}))["found"] is False
    over_mcp = await caller.tool(
        "loom_memory_set", {**caller.ident, "memory_key": "past", "value": _arrays(101)}
    )
    assert over_mcp["isError"] is True
    assert over_mcp["structuredContent"]["code"] == "VALIDATION_FAILED"
    assert over_mcp["structuredContent"]["field"] == "value"

    await caller.ok("memory.set", {**caller.ident, "memory_key": "at", "value": _arrays(100)})
    read = await caller.ok("memory.get", {**caller.ident, "memory_key": "at"})
    assert read["value"] == _arrays(100) and "degraded" not in read


@pytest.mark.parametrize("depth", [300, 5_000])
async def test_a_stored_value_too_deep_for_an_answer_is_read_cut_deleted_and_erased(
    caller: _Caller, ch_client: Any, depth: int
) -> None:
    """Fails when a read that carries such a row's value does not serve it cut with the
    note, at either depth, or when the row is not deleted and erased as any other."""
    if (await caller.health()).get("storage_authority") == "postgres":
        pytest.skip("the row is planted in ClickHouse, which serves it under that authority")
    user = f"user-{uuid.uuid4().hex[:8]}"
    scope = {**caller.ident, "user_id": user}
    written = await caller.ok("memory.set", {**scope, "memory_key": "deep", "value": ["shallow"]})
    _plant(ch_client, caller, "deep", _text(depth))

    got = await caller.ok("memory.get", {**scope, "memory_key": "deep"})
    by_id = await caller.ok(
        "memory.get_by_id", {"org": caller.org, "memory_id": written["memory_id"]}
    )
    listed = await caller.ok("memory.list", scope)
    bulk = await caller.ok("memory.bulk_get", {**scope, "memory_keys": ["deep"]})
    history = await caller.ok("memory.history", {**scope, "memory_key": "deep"})
    carrying = {
        "memory.get": got,
        "memory.get_by_id": by_id,
        "memory.bulk_get": bulk,
        "memory.history": history,
    }
    (entry,) = listed["entries"]
    if isinstance(entry["value"], str):
        # A list serves a preview: the first characters of a long text, which is no JSON.
        assert entry["value_truncated"] is True and "degraded" not in listed
    else:
        carrying["memory.list"] = listed
    for name, answer in carrying.items():
        assert _NOTE in answer.get("degraded", []), name
        assert _depth(answer) == _CUT_AT, name
    assert got["found"] is True and _depth(got["value"]) == _CUT_AT - 1
    assert ("memory.list" in carrying) == (depth == 300)
    over_mcp = await caller.tool("loom_memory_get", {**scope, "memory_key": "deep"})
    assert over_mcp["isError"] is False
    assert _NOTE in over_mcp["structuredContent"]["degraded"]

    # What a read kept of the value is deeper than a write accepts.
    back = await caller.post("memory.set", {**scope, "memory_key": "deep", "value": got["value"]})
    assert back.status_code == 422 and back.json()["detail"]["field"] == "value"

    deleted = await caller.ok("memory.delete", {**scope, "memory_key": "deep"})
    assert deleted["found"] is True and deleted["tombstoned"] is True
    assert (await caller.ok("memory.get", {**scope, "memory_key": "deep"}))["found"] is False

    erased = await caller.ok(
        "erasure.request",
        {
            "org": caller.org,
            "scope_type": "user_id",
            "scope_value": user,
            "requester": "ops@example.com",
            "urgency": "normal",
        },
    )
    assert erased["status"] == "completed", erased
    left = ch_client.query(
        "SELECT count() FROM loom.memory WHERE org = {org:String} AND user_id = {user:String}",
        parameters={"org": caller.org, "user": user},
    )
    assert left.result_rows[0][0] == 0


async def test_a_restore_refuses_a_snapshot_holding_a_value_nested_past_the_bound(
    caller: _Caller, ch_client: Any
) -> None:
    """Fails when a restore stores a value `memory.set` refuses, or writes before it
    refuses: the snapshot at the bound restores and reads whole, the same snapshot one
    level deeper is refused naming the memory and leaves no row."""
    written = await caller.ok(
        "memory.set", {**caller.ident, "memory_key": "kept", "value": _arrays(100)}
    )
    snapshot = await caller.ok(
        "namespace.snapshot",
        {"org": caller.org, "namespace": caller.namespace, "include_audit_tail_n": 0},
    )
    (memory,) = [m for m in snapshot["memories"] if m["memory_key"] == "kept"]
    assert json.loads(memory["value"]) == _arrays(100)

    whole = f"{caller.namespace}-whole"
    await caller.ok(
        "namespace.restore", {"org": caller.org, "target_namespace": whole, "payload": snapshot}
    )
    read = await caller.ok("memory.get", {**caller.ident, "namespace": whole, "memory_key": "kept"})
    assert read["value"] == _arrays(100) and "degraded" not in read
    assert _rows(ch_client, caller.org, whole) >= 1  # the count below sees a restore's rows

    memory["value"] = _text(101)
    refused_into = f"{caller.namespace}-refused"
    refused = await caller.post(
        "namespace.restore",
        {"org": caller.org, "target_namespace": refused_into, "payload": snapshot},
    )
    assert refused.status_code == 422, refused.text[:500]
    assert refused.json()["detail"]["message"] == (
        f"memory {written['memory_id']} ('kept'): its value is nested deeper than Loom reads"
    )
    assert _rows(ch_client, caller.org, refused_into) == 0


@pytest.mark.parametrize("field", ["memory_key", "namespace", "agent", "user_id", "session_id"])
async def test_a_deep_key_or_identity_argument_is_refused_by_name(
    caller: _Caller, field: str
) -> None:
    """Fails when the refusal of a nested `memory_key` or identity argument is not the
    422 that names it, at any depth, over HTTP or MCP: the refusal's ledger row is
    written from the same arguments."""
    for depth in (101, 1_000, 5_000):
        body = {**caller.ident, "memory_key": "k", "value": "v", field: _arrays(depth)}
        refused = await caller.post("memory.set", body)
        assert refused.status_code == 422, (depth, refused.status_code, refused.text[:300])
        detail = refused.json()["detail"]
        assert detail["code"] == "VALIDATION_FAILED" and detail["field"] == field, (depth, detail)
        over_mcp = await caller.tool("loom_memory_set", body)
        assert over_mcp["isError"] is True, (depth, over_mcp)
        told = over_mcp["structuredContent"]
        assert told["code"] == "VALIDATION_FAILED" and told["field"] == field, (depth, told)


async def _restored(caller: _Caller, suffix: str) -> str:
    """The namespace a snapshot of the caller's namespace is restored into."""
    snapshot = await caller.ok(
        "namespace.snapshot",
        {"org": caller.org, "namespace": caller.namespace, "include_audit_tail_n": 0},
    )
    target = f"{caller.namespace}-{suffix}"
    await caller.ok(
        "namespace.restore", {"org": caller.org, "target_namespace": target, "payload": snapshot}
    )
    return target


async def test_each_dot_of_an_object_key_is_a_level_of_a_value(caller: _Caller) -> None:
    """Fails when a key is not counted: a value whose key has 101 parts is refused on both
    transports and stores nothing."""
    past = {**caller.ident, "memory_key": "past", "value": _dotted(101)}
    refused = await caller.post("memory.set", past)
    assert refused.status_code == 422, refused.text[:300]
    detail = refused.json()["detail"]
    assert {name: detail[name] for name in ("code", "message", "field")} == {
        "code": "VALIDATION_FAILED",
        "message": "memory.set: argument 'value' nests arrays and objects more than 100 deep",
        "field": "value",
    }
    over_mcp = await caller.tool("loom_memory_set", past)
    assert over_mcp["isError"] is True
    assert over_mcp["structuredContent"]["code"] == "VALIDATION_FAILED"
    assert over_mcp["structuredContent"]["field"] == "value"
    assert (await caller.ok("memory.get", {**caller.ident, "memory_key": "past"}))["found"] is False


async def test_a_value_whose_key_has_as_many_parts_as_the_bound_is_stored_moved_and_restored(
    caller: _Caller,
) -> None:
    """Fails when a value whose key has 100 parts is not written on either transport,
    read back, moved, or restored from its snapshot: each read serves the object as the
    JSON column holds it, one object per part, and no note."""
    if (await caller.health()).get("storage_authority") == "postgres":
        pytest.skip("ClickHouse serves the object as its JSON column holds it under its authority")
    held, held_mcp = _rendered(100), _rendered(100, "mcp")
    await caller.ok("memory.set", {**caller.ident, "memory_key": "at", "value": _dotted(100)})
    # Another key's parts, so the write is no restatement of the first.
    written = await caller.tool(
        "loom_memory_set", {**caller.ident, "memory_key": "at-mcp", "value": _dotted(100, "mcp")}
    )
    assert written["isError"] is False and written["structuredContent"]["noop"] is False
    read = await caller.ok("memory.get", {**caller.ident, "memory_key": "at"})
    assert read["value"] == held and "degraded" not in read
    read = await caller.ok("memory.get", {**caller.ident, "memory_key": "at-mcp"})
    assert read["value"] == held_mcp and "degraded" not in read

    moved = await caller.ok("memory.move", {**caller.ident, "from_key": "at", "to_key": "moved"})
    assert moved["to_key"] == "moved", moved
    read = await caller.ok("memory.get", {**caller.ident, "memory_key": "moved"})
    assert read["value"] == held and "degraded" not in read

    target = await _restored(caller, "dotted")
    read = await caller.ok(
        "memory.get", {**caller.ident, "namespace": target, "memory_key": "moved"}
    )
    assert read["found"] is True and read["value"] == held and "degraded" not in read
    read = await caller.ok(
        "memory.get", {**caller.ident, "namespace": target, "memory_key": "at-mcp"}
    )
    assert read["found"] is True and read["value"] == held_mcp and "degraded" not in read


# Stored texts no write stores: nested deeper than the parser reads, as arrays and as
# the object of one dotted key, and a key whose parts, alone or with the arrays it
# holds, are more than the JSON column parses inside one another. The arrays are as
# many as a write accepts under a key: a client that reads the column decodes their type
# by name.
_STORED_DEEPER = {
    "arrays-20000": _text(20_000),
    "key-of-10000-parts": json.dumps(_dotted(10_000)),
    "key-of-1500-parts": json.dumps(_dotted(1_500)),
    "key-of-950-parts-holding-99-arrays": json.dumps(
        {".".join("a" for _ in range(950)): _arrays(99)}
    ),
}
# The shapes the parser reads: an answer serves them cut, with the note.
_SERVED_CUT = {"key-of-1500-parts", "key-of-950-parts-holding-99-arrays"}


@pytest.mark.parametrize("shape", sorted(_STORED_DEEPER))
async def test_a_row_stored_deeper_than_the_parser_reads_is_served_and_deleted(
    caller: _Caller, ch_client: Any, shape: str
) -> None:
    """Fails when a read of such a row does not answer, cut with the note or with the
    text; when the value an MCP read keeps is not the one HTTP serves; when a write, an
    update that sends no value or a move stores what a read served, or changes the
    row; or when the row cannot be deleted."""
    if (await caller.health()).get("storage_authority") == "postgres":
        pytest.skip("the row is planted in ClickHouse, which serves it under that authority")
    scope, text = dict(caller.ident), _STORED_DEEPER[shape]
    first = {"s": "shallow"} if text.startswith("{") else ["shallow"]
    written = await caller.ok("memory.set", {**scope, "memory_key": "deep", "value": first})
    _plant(ch_client, caller, "deep", text)

    got = await caller.ok("memory.get", {**scope, "memory_key": "deep"})
    by_id = await caller.ok(
        "memory.get_by_id", {"org": caller.org, "memory_id": written["memory_id"]}
    )
    over_mcp = await caller.tool("loom_memory_get", {**scope, "memory_key": "deep"})
    assert over_mcp["isError"] is False, over_mcp
    for name, answer in (
        ("memory.get", got),
        ("memory.get_by_id", by_id),
        ("mcp", over_mcp["structuredContent"]),
    ):
        assert answer["found"] is True, name
        assert answer["value"] == got["value"], name
        if shape in _SERVED_CUT:  # the parser reads it: cut, with the note
            assert _NOTE in answer["degraded"], name
            assert _depth(answer["value"]) == _CUT_AT - 1, name
        else:  # served as the text
            assert isinstance(answer["value"], str) and "degraded" not in answer, name
    if shape == "arrays-20000":
        assert got["value"] == text
    for op, body in (
        ("memory.list", scope),
        ("memory.bulk_get", {**scope, "memory_keys": ["deep"]}),
        ("memory.history", {**scope, "memory_key": "deep"}),
        ("memory.search", {**scope, "query": "shallow"}),
        (
            "namespace.snapshot",
            {"org": caller.org, "namespace": caller.namespace, "include_audit_tail_n": 0},
        ),
    ):
        await caller.ok(op, body)

    planted = _stored(ch_client, caller, "deep")
    assert planted[0] == text and planted[2] == hashlib.sha256(text.encode()).hexdigest()
    if shape in _SERVED_CUT:
        # What a read kept is refused when it is written back.
        back = {**scope, "memory_key": "deep", "value": over_mcp["structuredContent"]["value"]}
        assert (await caller.post("memory.set", back)).status_code == 422
        assert (await caller.tool("loom_memory_set", back))["isError"] is True
        refusals = []
    else:
        # The string served is not the stored value, so an update that sends no value,
        # which would store the string over it, is refused.
        tagged = {**scope, "memory_key": "deep", "tags": ["tagged"]}
        refusals = [await caller.post("memory.update", tagged)]
    # A move, which writes the served value at its new key, is refused too.
    refusals.append(
        await caller.post("memory.move", {**scope, "from_key": "deep", "to_key": "moved"})
    )
    for refused in refusals:
        assert refused.status_code == 422, refused.text[:300]
        assert refused.json()["detail"]["message"] == (
            "the value to store nests arrays and objects more than 100 deep"
        )
    assert (await caller.ok("memory.get", {**scope, "memory_key": "moved"}))["found"] is False
    assert _stored(ch_client, caller, "deep") == planted

    deleted = await caller.ok("memory.delete", {**scope, "memory_key": "deep"})
    assert deleted["found"] is True and deleted["tombstoned"] is True
    assert (await caller.ok("memory.get", {**scope, "memory_key": "deep"}))["found"] is False


def _objects(depth: int) -> Any:
    value: Any = "leaf"
    for _ in range(depth):
        value = {"a": value}
    return value


async def test_a_handler_that_wraps_an_argument_stores_no_value_past_the_bound(
    caller: _Caller,
) -> None:
    """Fails when `procedure.add` stores its metadata one object deeper than a restore
    accepts: metadata nested 100 is refused on both transports and stores nothing, and
    metadata nested 99 is stored and restored from its snapshot."""
    procedure = {**caller.ident, "situation": "a deploy", "steps": ["one", "two"]}
    past = {**procedure, "name": "past the bound", "metadata": _objects(100)}
    refused = await caller.post("procedure.add", past)
    assert refused.status_code == 422, refused.text[:300]
    detail = refused.json()["detail"]
    assert detail["code"] == "VALIDATION_FAILED"
    assert detail["message"] == "the value to store nests arrays and objects more than 100 deep"
    over_mcp = await caller.tool("loom_procedure_add", past)
    assert over_mcp["isError"] is True
    assert over_mcp["structuredContent"]["code"] == "VALIDATION_FAILED"
    listed = await caller.ok("memory.list", caller.ident)
    assert listed["entries"] == []

    added = await caller.ok(
        "procedure.add", {**procedure, "name": "at the bound", "metadata": _objects(99)}
    )
    target = await _restored(caller, "procedure")
    read = await caller.ok(
        "memory.get", {**caller.ident, "namespace": target, "memory_key": added["memory_key"]}
    )
    assert read["found"] is True and "degraded" not in read
    assert read["value"]["metadata"] == _objects(99) and _depth(read["value"]) == 100


async def test_a_string_of_nested_brackets_is_written_and_read_as_a_string(
    caller: _Caller,
) -> None:
    """Fails when a write of such a string answers anything but its receipt, on either
    transport, or a read does not serve the string."""
    arrays, objects = "[" * 20_000, '{"a":' * 20_000
    await caller.ok("memory.set", {**caller.ident, "memory_key": "arrays", "value": arrays})
    over_mcp = await caller.tool(
        "loom_memory_set", {**caller.ident, "memory_key": "objects", "value": objects}
    )
    assert over_mcp["isError"] is False and over_mcp["structuredContent"]["noop"] is False
    for key, text in (("arrays", arrays), ("objects", objects)):
        read = await caller.ok("memory.get", {**caller.ident, "memory_key": key})
        assert read["value"] == text and "degraded" not in read, key
