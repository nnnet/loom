"""Process admission (server/core/admission.py through server/transport/body_limit.py):
the request, held, body-byte and upload pools of one server process."""

from __future__ import annotations

import ast
import asyncio
import dataclasses
import inspect
import json
import tracemalloc
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, TypeAdapter

from server.core import admission, tenant_slots
from server.core.errors import register_exception_handler
from server.memory.api.models_import import MemoryImportInput
from server.settings import LITE_DEFAULTS, settings
from server.tasks.api.ops_task import OPERATIONS as TASK_OPERATIONS
from server.transport.body_limit import BodyLimitMiddleware

MIB = admission.MIB


@pytest.fixture(autouse=True)
def _pools(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(settings, "max_in_flight_requests", 4)
    monkeypatch.setattr(settings, "max_in_flight_held", 3)
    monkeypatch.setattr(settings, "max_in_flight_body_bytes", 4 * MIB)
    monkeypatch.setattr(settings, "max_in_flight_upload_bytes", 0)
    monkeypatch.setattr(settings, "max_in_flight_uploads", 4)
    monkeypatch.setattr(settings, "knowledge_upload_max_bytes", 2 * MIB)
    monkeypatch.setattr(settings, "storage", "clickhouse")
    yield
    # Every request gave back what it held, however it ended.
    assert admission.reading()["in_use"] == dict.fromkeys(admission.POOLS, 0)


class _Gate:
    """Requests that wait until the test opens the gate."""

    def __init__(self) -> None:
        self.open = asyncio.Event()
        self.entered = 0

    async def wait(self) -> None:
        self.entered += 1
        await self.open.wait()


def _app(gate: _Gate) -> FastAPI:
    app = FastAPI()
    register_exception_handler(app)

    @app.get("/wait")
    async def wait() -> dict[str, Any]:
        await gate.wait()
        return {}

    @app.get("/v1/health")
    async def health() -> dict[str, Any]:
        return {"ok": True}

    @app.post("/json")
    async def parse(request: Request) -> dict[str, Any]:
        body = await admission.json_body(request)
        await gate.wait()
        return {"n": len(body)}

    @app.post("/raw")
    async def raw(request: Request) -> dict[str, Any]:
        n = 0
        async for chunk in request.stream():
            n += len(chunk)
        if request.headers.get("x-wait"):
            await gate.wait()
        return {"n": n}

    @app.post("/parse")
    async def parse_only(request: Request) -> dict[str, Any]:
        return {"n": len(await admission.json_body(request))}

    @app.post(admission.UPLOAD_PATH)
    async def upload(request: Request) -> dict[str, Any]:
        body = await request.body()
        await gate.wait()
        return {"n": len(body)}

    @app.get("/v1/task/watch")
    async def watch() -> StreamingResponse:
        async def frames() -> AsyncIterator[bytes]:
            yield b"retry: 1000\n\n"
            await gate.wait()

        return StreamingResponse(frames(), media_type="text/event-stream")

    app.add_middleware(BodyLimitMiddleware, max_bytes=32 * MIB, own_limit=(admission.UPLOAD_PATH,))
    return app


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")


async def _until(predicate: Any) -> None:
    for _ in range(500):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("never happened")


def _in_use(pool: str) -> int:
    return admission.reading()["in_use"][pool]


async def test_a_request_past_the_pool_gets_429_while_health_answers() -> None:
    gate = _Gate()
    async with _client(_app(gate)) as c:
        waiting = [asyncio.create_task(c.get("/wait")) for _ in range(4)]
        await _until(lambda: gate.entered == 4)
        r = await c.get("/wait")
        assert r.status_code == 429
        detail = r.json()["detail"]
        assert detail["code"] == "SERVER_BUSY" and detail["reason"] == "requests"
        assert detail["category"] == "capacity" and detail["retryable"] is True
        assert 1 <= int(r.headers["Retry-After"]) <= 3
        assert (await c.get("/v1/health")).status_code == 200
        gate.open.set()
        assert [t.status_code for t in await asyncio.gather(*waiting)] == [200] * 4
        assert (await c.get("/wait")).status_code == 200


def test_the_defaults() -> None:
    fields = type(settings).model_fields
    assert fields["max_in_flight_requests"].default == 512
    assert fields["max_in_flight_held"].default == 1024
    assert fields["max_in_flight_body_bytes"].default == 192 * MIB
    assert fields["max_in_flight_uploads"].default == 4
    assert fields["max_in_flight_upload_bytes"].default == 0  # 5 x 64 MiB
    assert LITE_DEFAULTS["max_in_flight_uploads"] == 1


async def test_a_chunked_body_holds_only_what_arrived_and_releases_it() -> None:
    gate = _Gate()

    async def chunks(n: int) -> AsyncIterator[bytes]:
        for _ in range(n):
            yield b"x" * (MIB // 2)
            await asyncio.sleep(0)

    async with _client(_app(gate)) as c:
        first = asyncio.create_task(c.post("/raw", content=chunks(2), headers={"x-wait": "1"}))
        await _until(lambda: gate.entered == 1)
        assert _in_use("body_bytes") == MIB  # 1 MiB arrived, not the route's cap
        # 3 MiB more would pass the 4 MiB pool: refused mid-body, its bytes given back.
        r = await c.post("/raw", content=chunks(8))
        assert r.status_code == 429 and r.json()["detail"]["reason"] == "body_bytes"
        assert _in_use("body_bytes") == MIB
        gate.open.set()
        assert (await first).status_code == 200


async def test_a_chunked_body_settles_to_its_size_once_it_ends() -> None:
    gate = _Gate()

    async def small() -> AsyncIterator[bytes]:
        yield b"[1,2]"

    async with _client(_app(gate)) as c:
        sent = asyncio.create_task(c.post("/raw", content=small(), headers={"x-wait": "1"}))
        await _until(lambda: gate.entered == 1)
        assert _in_use("body_bytes") == 5  # not the 1 MiB step it took as it arrived
        gate.open.set()
        assert (await sent).status_code == 200


async def test_a_chunked_upload_under_its_cap_fits_the_default_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cap that is not a whole number of MiB: stepping never reserves past it."""
    cap = 2 * MIB - 1000
    monkeypatch.setattr(settings, "knowledge_upload_max_bytes", cap)
    gate = _Gate()

    async def chunks() -> AsyncIterator[bytes]:
        for _ in range(3):
            yield b"u" * (MIB // 2)
        yield b"u" * (MIB // 2 - 2000)

    async with _client(_app(gate)) as c:
        sent = asyncio.create_task(c.post(admission.UPLOAD_PATH, content=chunks()))
        await _until(lambda: gate.entered == 1)
        assert _in_use("upload_bytes") == admission.UPLOAD_PEAK_FACTOR * (cap - 1000)
        gate.open.set()
        assert (await sent).status_code == 200


async def test_a_cancelled_request_gives_its_bytes_and_slot_back() -> None:
    gate = _Gate()
    async with _client(_app(gate)) as c:
        task = asyncio.create_task(c.post("/json", content=b"[" + b"1," * 1000 + b"1]"))
        await _until(lambda: gate.entered == 1)
        assert _in_use("body_bytes") > 0 and _in_use("requests") == 1
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


def _shapes() -> list[tuple[str, bytes, Any]]:
    n = 20_000
    empty_objects = json.dumps([{} for _ in range(n)]).encode()
    empty_lists = json.dumps([[] for _ in range(n)]).encode()
    strings = json.dumps([f"{i % 4096:03x}"[-2:] + chr(65 + i % 26) for i in range(n)])
    scope = {"org": "o", "namespace": "n", "agent": "a"}
    small = {**scope, "entries": [{"value": f"v{i}"} for i in range(200)]}
    big = {
        **scope,
        "entries": [{"value": f"{i:04d}" + "x" * 196} for i in range(200)],
    }

    class _Empty(BaseModel):
        pass

    class _Items(BaseModel):
        items: list[_Empty]

    items = json.dumps({"items": [{} for _ in range(n)]}).encode()
    loose = TypeAdapter(list[Any])
    return [
        ("empty objects", empty_objects, loose.validate_python),
        ("empty lists", empty_lists, loose.validate_python),
        ("2-character strings", strings.encode(), loose.validate_python),
        (
            "memory.import of short values",
            json.dumps(small).encode(),
            MemoryImportInput.model_validate,
        ),
        (
            "memory.import of 200-byte values",
            json.dumps(big).encode(),
            MemoryImportInput.model_validate,
        ),
        ("a model list of empty items", items, _Items.model_validate),
    ]


@pytest.mark.parametrize(
    "name,body,validate", _shapes(), ids=[s[0].replace(" ", "-") for s in _shapes()]
)
def test_the_json_reservation_covers_the_parse_and_the_model(
    name: str, body: bytes, validate: Any
) -> None:
    """Pins JSON_BYTE_FACTOR and JSON_VALUE_BYTES: the wire copy the transport caches,
    the parsed objects and the validated model, held together, fit in the reservation."""
    tracemalloc.start()
    try:
        cached = bytes(bytearray(body))  # the body as Starlette caches it
        parsed = json.loads(cached)
        model = validate(parsed)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert model is not None
    assert peak <= admission.json_reservation(body), (name, peak, len(body))


async def test_a_body_larger_than_the_whole_pool_gets_413_and_runs_nothing() -> None:
    gate = _Gate()
    body = b"[" + b"{}," * 30_000 + b"{}]"  # 90 KB of wire, about 5 MB once parsed
    async with _client(_app(gate)) as c:
        r = await c.post("/json", content=body)
    assert r.status_code == 413 and gate.entered == 0
    detail = r.json()["detail"]
    assert detail["code"] == "PAYLOAD_TOO_LARGE" and detail["limit_bytes"] == 4 * MIB
    assert admission.reading()["refused_total"]["too_large"] >= 1


async def test_bodies_past_the_pool_get_429_and_the_admitted_fit_in_it() -> None:
    gate = _Gate()
    body = b"[" + b'"abcdefgh",' * 10_000 + b'"x"]'  # 110 KB of wire, 3.5 MB reserved
    reserve = admission.json_reservation(body)
    assert reserve < 4 * MIB < 2 * reserve
    async with _client(_app(gate)) as c:
        sent = [asyncio.create_task(c.post("/json", content=body)) for _ in range(4)]
        await _until(lambda: gate.entered == 1 and _in_use("requests") == 1)
        assert _in_use("body_bytes") <= 4 * MIB
        gate.open.set()
        answers = await asyncio.gather(*sent)
    assert sorted(r.status_code for r in answers) == [200, 429, 429, 429]
    for r in answers:
        if r.status_code == 429:
            assert r.json()["detail"]["reason"] == "body_bytes"


async def test_an_upload_reserves_its_peak_in_its_own_pool() -> None:
    gate = _Gate()
    async with _client(_app(gate)) as c:
        # The pool is one 2 MiB upload at its peak: it fills it, the JSON pool untouched.
        first = asyncio.create_task(c.post(admission.UPLOAD_PATH, content=b"u" * 2 * MIB))
        await _until(lambda: gate.entered == 1)
        assert _in_use("upload_bytes") == admission.UPLOAD_PEAK_FACTOR * 2 * MIB
        assert _in_use("body_bytes") == 0
        r = await c.post(admission.UPLOAD_PATH, content=b"u" * MIB)
        assert r.status_code == 429 and r.json()["detail"]["reason"] == "upload_bytes"
        assert (await c.post("/parse", content=b"{}")).status_code == 200
        gate.open.set()
        assert (await first).status_code == 200


async def test_at_most_max_in_flight_uploads_run_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "knowledge_upload_max_bytes", 8 * MIB)
    gate = _Gate()
    async with _client(_app(gate)) as c:
        running = [
            asyncio.create_task(c.post(admission.UPLOAD_PATH, content=b"u" * MIB)) for _ in range(4)
        ]
        await _until(lambda: gate.entered == 4)
        r = await c.post(admission.UPLOAD_PATH, content=b"u" * MIB)
        assert r.status_code == 429 and r.json()["detail"]["reason"] == "uploads"
        gate.open.set()
        assert {t.status_code for t in await asyncio.gather(*running)} == {200}


async def test_an_upload_over_its_pool_gets_413(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "max_in_flight_upload_bytes", 4 * MIB)
    gate = _Gate()
    async with _client(_app(gate)) as c:
        r = await c.post(admission.UPLOAD_PATH, content=b"u" * (2 * MIB))
    assert r.status_code == 413 and gate.entered == 0


async def test_lite_admits_one_full_size_upload_at_a_time(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "storage", "chdb")
    monkeypatch.setattr(settings, "max_in_flight_uploads", LITE_DEFAULTS["max_in_flight_uploads"])
    gate = _Gate()
    async with _client(_app(gate)) as c:
        first = asyncio.create_task(c.post(admission.UPLOAD_PATH, content=b"u" * 2 * MIB))
        await _until(lambda: gate.entered == 1)
        assert _in_use("upload_bytes") == admission.UPLOAD_PEAK_FACTOR * 2 * MIB
        r = await c.post(admission.UPLOAD_PATH, content=b"u" * 1024)
        assert r.status_code == 429
        gate.open.set()
        assert (await first).status_code == 200


async def test_streams_take_held_slots_and_leave_the_request_pool() -> None:
    gate = _Gate()
    async with _client(_app(gate)) as c:
        streams = [asyncio.create_task(c.get("/v1/task/watch")) for _ in range(3)]
        await _until(lambda: gate.entered == 3)
        assert _in_use("held") == 3 and _in_use("requests") == 0
        assert (await c.get("/v1/health")).status_code == 200
        r = await c.get("/v1/task/watch")
        assert r.status_code == 429 and r.json()["detail"]["reason"] == "held"
        gate.open.set()
        await asyncio.gather(*streams)
        assert _in_use("held") == 0  # a closed stream frees its slot


def _routes(routes: list[Any]) -> Iterator[Any]:
    for route in routes:
        included = getattr(route, "original_router", None)
        yield from _routes(included.routes) if included is not None else (route,)


def test_the_stream_paths_are_the_routes_that_stream() -> None:
    """Every route of the server whose module answers with a streamed response is held."""
    from fastapi.routing import APIRoute

    from server.main import app

    streaming = set()
    for route in _routes(app.routes):
        if not isinstance(route, APIRoute):
            continue
        tree = ast.parse(Path(inspect.getsourcefile(route.endpoint) or "").read_text())
        calls = {
            n.func.id
            for n in ast.walk(tree)
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
        }
        if calls & {"StreamingResponse", "_AnswerStream"}:
            streaming.add(route.path)
    assert streaming == admission.STREAM_PATHS


class _LongPollInput(BaseModel):
    org: str = "-"
    namespace: str = "-"
    wait_seconds: int = 0


def _long_poll_app(gate: _Gate, seen: list[str]) -> FastAPI:
    from server.operations.base import Operation, Role
    from server.transport import http as http_mod

    async def handler(payload: _LongPollInput) -> _LongPollInput:
        running = admission.current()
        seen.append(running.slot if running else "")
        if payload.wait_seconds:
            await gate.wait()
        return payload

    op = Operation(
        name="probe.long_poll",
        input_model=_LongPollInput,
        output_model=_LongPollInput,
        handler=handler,
        idempotent=True,
        required_role=Role.VIEWER,
    )
    app = FastAPI()
    register_exception_handler(app)
    app.add_api_route(op.http_path, http_mod._make_endpoint(op), methods=["POST"])
    app.add_middleware(BodyLimitMiddleware, max_bytes=32 * MIB)
    return app


@pytest.fixture
def _anonymous(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.transport import http as http_mod

    monkeypatch.setattr(http_mod, "_emit_event", lambda *_a, **_k: None)
    monkeypatch.setattr(settings, "auth_required", False)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False, raising=False)


@pytest.mark.usefixtures("_anonymous")
async def test_a_long_poll_moves_to_the_held_pool_once_its_input_validates() -> None:
    gate, seen = _Gate(), []
    async with _client(_long_poll_app(gate, seen)) as c:
        path = "/v1/probe.long_poll"
        # 30, "30" and 30.0 all validate to 30 and long-poll.
        polls = [
            asyncio.create_task(c.post(path, json={"wait_seconds": w})) for w in (30, "30", 30.0)
        ]
        await _until(lambda: gate.entered == 3)
        assert seen == ["held"] * 3 and _in_use("requests") == 0
        # The held pool is full: the next long-poll waits in the request pool, unrefused.
        fourth = asyncio.create_task(c.post(path, json={"wait_seconds": 30}))
        await _until(lambda: gate.entered == 4)
        assert seen[-1] == "requests" and _in_use("requests") == 1
        # Ordinary calls are still admitted.
        assert (await c.post(path, json={"wait_seconds": 0})).status_code == 200
        assert seen[-1] == "requests"
        # One that fails validation never moved.
        assert (await c.post(path, json={"wait_seconds": "soon"})).status_code == 422
        gate.open.set()
        assert {r.status_code for r in await asyncio.gather(*polls, fourth)} == {200}


def test_every_op_that_waits_is_a_long_poll() -> None:
    """`tenant_slots.hold_long_poll` moves an op whose input has `wait_seconds`:
    task.pull, task.updates and question.ask, on their validated input."""
    from server.operations.registry import ALL_OPERATIONS

    waits = {op.name for op in ALL_OPERATIONS if "wait_seconds" in op.input_model.model_fields}
    assert waits == {"task.pull", "task.updates", "question.ask"}
    pull = next(op for op in TASK_OPERATIONS if op.name == "task.pull")
    for value, moves in ((30, True), ("30", True), (30.0, True), (0, False)):
        held = admission.Admission()
        with admission.admitted(held):
            held.take(admission.REQUESTS)
            payload = pull.input_model.model_validate(
                {"org": "o", "namespace": "n", "inbox": "i", "wait_seconds": value}
            )
            tenant_slots.hold_long_poll(pull, payload)
            assert held.slot == (admission.HELD if moves else admission.REQUESTS)


def _mcp_app(gate: _Gate, monkeypatch: pytest.MonkeyPatch) -> FastAPI:
    """/mcp with routing and dispatch faked: a `wait` tool long-polls, others answer."""
    from server.transport import mcp as mcp_mod

    async def dispatch(req: Any, *_a: Any, **_k: Any) -> dict[str, Any]:
        running = admission.current()
        slot = running.slot if running else ""
        if req.get("params", {}).get("name") == "wait":
            assert running is not None
            running.hold()
            slot = running.slot
            await gate.wait()
        return {"jsonrpc": "2.0", "id": req.get("id"), "result": {"slot": slot}}

    monkeypatch.setattr(mcp_mod, "_dispatch_request", dispatch)
    monkeypatch.setattr(mcp_mod, "route_loom_op", lambda req, **_k: (req, None))
    monkeypatch.setattr(mcp_mod, "_effective_auth_mode", lambda: "open")
    monkeypatch.setattr(mcp_mod, "_first_method_requiring_auth", lambda *_a: None)
    app = FastAPI()
    register_exception_handler(app)
    mcp_mod.attach(app)
    app.add_middleware(BodyLimitMiddleware, max_bytes=32 * MIB)
    return app


def _call(i: int, name: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": i, "method": "tools/call", "params": {"name": name}}


@pytest.mark.usefixtures("_anonymous")
async def test_an_mcp_batch_admits_each_entry_on_its_own(monkeypatch: pytest.MonkeyPatch) -> None:
    gate = _Gate()
    gate.open.set()
    async with _client(_mcp_app(gate, monkeypatch)) as c:
        batch = [_call(1, "wait"), _call(2, "get"), _call(3, "wait"), _call(4, "get")]
        r = await c.post("/mcp", json=batch)
    assert r.status_code == 200
    assert [a["result"]["slot"] for a in r.json()] == ["held", "requests", "held", "requests"]


@pytest.mark.usefixtures("_anonymous")
async def test_a_full_request_pool_answers_inside_the_mcp_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gate = _Gate()
    app = _mcp_app(gate, monkeypatch)

    @app.get("/wait")
    async def wait() -> dict[str, Any]:
        await gate.wait()
        return {}

    async with _client(app) as c:
        busy = [asyncio.create_task(c.get("/wait")) for _ in range(4)]
        await _until(lambda: gate.entered == 4)
        init = {"jsonrpc": "2.0", "id": 9, "method": "initialize", "params": {}}
        r = await c.post("/mcp", json=[_call(1, "get"), init])
        gate.open.set()
        await asyncio.gather(*busy)
    assert r.status_code == 200
    tool, frame = r.json()
    assert tool["id"] == 1 and tool["result"]["isError"] is True
    body = tool["result"]["structuredContent"]
    assert body["code"] == "SERVER_BUSY" and body["retry_after_s"] >= 1
    assert frame["id"] == 9 and frame["error"]["data"]["code"] == "SERVER_BUSY"
    assert frame["error"]["data"]["retry_after_s"] >= 1


@pytest.mark.usefixtures("_anonymous")
async def test_an_mcp_body_the_pool_cannot_hold_is_an_http_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "max_in_flight_body_bytes", 64 * 1024)
    gate = _Gate()
    gate.open.set()
    async with _client(_mcp_app(gate, monkeypatch)) as c:
        r = await c.post("/mcp", json=[_call(i, "get") for i in range(200)])
    assert r.status_code == 413 and r.json()["detail"]["code"] == "PAYLOAD_TOO_LARGE"


async def test_a_nested_request_takes_no_slot_and_reserves_no_bytes() -> None:
    """An assistant's tool call runs through the in-process transport inside the answer:
    with the request pool full it is still served, and holds nothing of its own."""
    gate = _Gate()
    app = _app(gate)
    inner: list[dict[str, int]] = []

    @app.get("/v1/assistant/chat/completions")
    async def answer() -> dict[str, Any]:
        async with _client(app) as loop:
            r = await loop.post("/inner-json", content=b"[" + b"1," * 1000 + b"1]")
        return {"inner": r.status_code}

    @app.post("/inner-json")
    async def inner_json(request: Request) -> dict[str, Any]:
        await admission.json_body(request)
        inner.append(dict(admission.reading()["in_use"]))
        return {}

    async with _client(app) as c:
        busy = [asyncio.create_task(c.get("/wait")) for _ in range(4)]
        await _until(lambda: gate.entered == 4)
        r = await c.get("/v1/assistant/chat/completions")
        gate.open.set()
        await asyncio.gather(*busy)
    assert r.status_code == 200 and r.json() == {"inner": 200}
    # The four waiting requests and the answer's held slot; nothing of the tool call's.
    assert inner == [{**dict.fromkeys(admission.POOLS, 0), "requests": 4, "held": 1}]


def test_a_nested_request_takes_no_tenant_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tenant_slots, "inflight_cap", lambda org: 1)
    with tenant_slots.hold("acme"):
        # The answer's tool call, which the middleware marks nested: not refused.
        with admission.admitted(admission.Admission(nested=True)), tenant_slots.hold("acme"):
            assert tenant_slots._IN_FLIGHT["acme"] == 1
    assert "acme" not in tenant_slots._IN_FLIGHT


@pytest.mark.parametrize(
    "storage,workers,memory,warns",
    [
        # 192 + 5 x 64 MiB of bodies against half of the image's 1 GiB share: no warning.
        ("clickhouse", 1, 1024 * MIB, False),
        ("clickhouse", 4, 4096 * MIB, False),
        ("clickhouse", 1, 768 * MIB, True),
        ("clickhouse", 4, 2048 * MIB, True),
        # chDB: the engine takes half the process.
        ("chdb", 1, 2048 * MIB, False),
        ("chdb", 1, 1024 * MIB, True),
    ],
)
def test_the_boot_check_warns_when_the_pools_could_take_half_the_memory(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    storage: str,
    workers: int,
    memory: int,
    warns: bool,
) -> None:
    from server import boot

    monkeypatch.setattr(settings, "max_in_flight_body_bytes", 192 * MIB)
    monkeypatch.setattr(settings, "knowledge_upload_max_bytes", 64 * MIB)
    monkeypatch.setattr(settings, "storage", storage)
    monkeypatch.setattr(settings, "web_workers", workers)
    assert boot.warn_body_pools(memory) is warns
    assert ("request bodies may hold" in caplog.text) is warns


def test_the_memory_limit_reads_the_cgroup(tmp_path: Path) -> None:
    from server.core import web_workers

    (tmp_path / "pod").mkdir()
    (tmp_path / "pod" / "memory.max").write_text(str(512 * MIB))
    limit = web_workers.memory_limit(
        proc_cgroup="0::/pod", meminfo="MemTotal: 8388608 kB", root=tmp_path
    )
    assert limit == 512 * MIB


@pytest.mark.usefixtures("_anonymous")
def test_an_mcp_long_poll_moves_to_the_held_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    """A real task.pull through `_call_tool`, its inbox faked: with `wait_seconds` it
    runs in the held pool, without it in the request pool."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call, mcp_outcome

    base = OPERATIONS_BY_NAME["task.pull"]
    seen: list[str] = []

    async def inbox(payload: Any) -> Any:
        running = admission.current()
        seen.append(running.slot if running else "")
        return base.output_model.model_construct()

    op = dataclasses.replace(base, handler=inbox)
    monkeypatch.setitem(mcp_call.TOOLS_BY_NAME, op.mcp_tool_name, op)
    monkeypatch.setattr(mcp_call, "_emit_mcp_event", lambda *a, **k: None)
    monkeypatch.setattr(mcp_outcome, "_emit_mcp_event", lambda *a, **k: None)

    async def pull(wait: int) -> dict[str, Any]:
        args = {"org": "o", "namespace": "n", "inbox": "i", "wait_seconds": wait}
        with admission.admitted(admission.Admission()), admission.entry():
            return await mcp_call._call_tool(1, {"name": op.mcp_tool_name, "arguments": args})

    for wait in (30, 0):
        out = asyncio.run(pull(wait))
        assert out["result"]["isError"] is False, out
    assert seen == [admission.HELD, admission.REQUESTS]


def test_an_mcp_call_sleeps_out_its_rate_limit_in_the_held_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The wait for the namespace rate limit sleeps in the held pool, and the call goes
    back to the request pool to run its handler."""
    import server.core.ratelimit as rl_mod
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call
    from server.transport.gates import Target

    slept_in: list[str] = []

    async def sleep(_s: float) -> None:
        running = admission.current()
        slept_in.append(running.slot if running else "")

    class _Allows:
        allowed = True
        retry_after_s = 0.0

        def check(self, *_a: Any, **_k: Any) -> Any:
            return self

    monkeypatch.setattr(mcp_call.asyncio, "sleep", sleep)
    monkeypatch.setattr(rl_mod, "get_limiter", _Allows)
    monkeypatch.setattr(settings, "mcp_ratelimit_retry_max_wait_s", 2.0)
    refused = SimpleNamespace(allowed=False, retry_after_s=0.5)
    target = Target(org="o", namespace="n", named_namespace="n", register_namespace="n")

    async def retry() -> str:
        with admission.admitted(admission.Admission()) as running, admission.entry():
            await mcp_call._ratelimit_retry_once(
                refused, OPERATIONS_BY_NAME["memory.set"], None, target, traffic_class=""
            )
            return running.slot

    assert asyncio.run(retry()) == admission.REQUESTS
    assert slept_in == [admission.HELD]


def _rate_limited_pull(
    monkeypatch: pytest.MonkeyPatch, during_sleep: Any = None
) -> tuple[dict[str, Any], list[tuple[str, dict[str, int], dict[str, int]]]]:
    """A real task.pull through `_call_tool` with no token, which the namespace tier
    refuses once with a short retry hint. Returns the result and what the sleep, then the
    handler, saw: the process slot and the org in-flight and held counts."""
    import server.core.ratelimit as rl_mod
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call, mcp_outcome

    seen: list[tuple[str, dict[str, int], dict[str, int]]] = []

    def note() -> None:
        running = admission.current()
        seen.append(
            (
                running.slot if running else "",
                dict(tenant_slots._IN_FLIGHT),
                dict(tenant_slots._HELD),
            )
        )

    async def inbox(payload: Any) -> Any:
        note()
        return base.output_model.model_construct()

    async def sleep(_s: float) -> None:
        note()
        if during_sleep is not None:
            during_sleep()

    answers = [SimpleNamespace(allowed=False, retry_after_s=0.5)]

    class _Limiter:
        def check(self, *_a: Any, **_k: Any) -> Any:
            return answers.pop() if answers else SimpleNamespace(allowed=True, retry_after_s=0.0)

    base = OPERATIONS_BY_NAME["task.pull"]
    op = dataclasses.replace(base, handler=inbox)
    monkeypatch.setitem(mcp_call.TOOLS_BY_NAME, op.mcp_tool_name, op)
    monkeypatch.setattr(mcp_call, "_emit_mcp_event", lambda *a, **k: None)
    monkeypatch.setattr(mcp_outcome, "_emit_mcp_event", lambda *a, **k: None)
    monkeypatch.setattr(mcp_call.asyncio, "sleep", sleep)
    monkeypatch.setattr(rl_mod, "get_limiter", _Limiter)
    monkeypatch.setattr(settings, "mcp_ratelimit_retry_max_wait_s", 2.0)

    async def pull() -> dict[str, Any]:
        args = {"org": "o", "namespace": "n", "inbox": "i", "wait_seconds": 0}
        with admission.admitted(admission.Admission()), admission.entry():
            return await mcp_call._call_tool(1, {"name": op.mcp_tool_name, "arguments": args})

    return asyncio.run(pull()), seen


@pytest.mark.usefixtures("_anonymous")
def test_a_tokenless_mcp_call_sleeps_out_its_rate_limit_in_its_orgs_held_share(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A call whose token names no org holds its org's slot from its authorization, so
    the rate-limit wait moves both slots to the held pools and back."""
    monkeypatch.setattr(tenant_slots, "_IN_FLIGHT", {})
    monkeypatch.setattr(tenant_slots, "_HELD", {})
    out, seen = _rate_limited_pull(monkeypatch)
    assert out["result"]["isError"] is False, out
    assert seen == [(admission.HELD, {}, {"o": 1}), (admission.REQUESTS, {"o": 1}, {})]
    assert tenant_slots._IN_FLIGHT == {} and tenant_slots._HELD == {}


@pytest.mark.usefixtures("_anonymous")
def test_a_tokenless_mcp_call_whose_orgs_held_share_is_full_waits_as_a_request_and_runs_its_handler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With the org's held share full, the wait stays in both request slots, so a request
    arriving meanwhile finds no room and the admitted call's handler runs."""
    monkeypatch.setattr(settings, "max_in_flight_requests", 1)
    monkeypatch.setattr(settings, "tenant_max_concurrent_held", 1)
    monkeypatch.setattr(settings, "replica_count", 1)
    monkeypatch.setattr(settings, "web_workers", 1)
    monkeypatch.setattr(tenant_slots, "_IN_FLIGHT", {})
    monkeypatch.setattr(tenant_slots, "_HELD", {"o": 1})  # another held call of the org
    other = admission.Admission()
    took: list[str] = []

    def arrive() -> None:
        if admission._POOLS[admission.REQUESTS].admits(None):
            other.take(admission.REQUESTS)
        took.append(other.slot)

    try:
        out, seen = _rate_limited_pull(monkeypatch, arrive)
    finally:
        other.release_slot()
    assert out["result"]["isError"] is False, out
    assert took == [""]  # the request pool had no room
    assert seen == [
        (admission.REQUESTS, {"o": 1}, {"o": 1}),
        (admission.REQUESTS, {"o": 1}, {"o": 1}),
    ]
