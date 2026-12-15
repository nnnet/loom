"""One app-owned family guards responses and actual SDK dispatches."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
from pathlib import Path

import httpx
import loom.transport
import pytest
from loom.agent import Agent
from loom.datapack import Datapack
from loom.errors import BackendUnavailable, LoomError, PreconditionFailed
from loom.session_protection import (
    AutomaticCaptureSuppressed,
    SessionProtection,
    SessionProtectionUnavailable,
    observe_response,
    require_automatic_allowed,
)
from loom.transport import Transport


@pytest.fixture
def family(tmp_path: Path) -> SessionProtection:
    return SessionProtection.create(base=tmp_path / "state")


def test_capsule_is_content_free_private_and_monotonic(family: SessionProtection) -> None:
    directory = family.base / family.id
    assert not family.protected
    assert sorted(p.name for p in directory.iterdir()) == ["root.json", "state"]
    assert json.loads((directory / "root.json").read_bytes()) == {"id": family.id, "version": 1}
    before = (directory / "state").read_bytes()
    restored = SessionProtection.open(family.pointer())
    restored.mark()
    assert family.protected
    assert (directory / "state").read_bytes().startswith(before)
    for path in [family.base, directory, directory / "state", directory / "root.json"]:
        assert path.stat().st_mode & 0o077 == 0


@pytest.mark.parametrize("state", [b"", b"0", b"0\n1", b"{}", b"0\n1\n"])
def test_partial_state_is_never_clean(family: SessionProtection, state: bytes) -> None:
    (family.base / family.id / "state").write_bytes(state)
    assert family.protected
    with pytest.raises(AutomaticCaptureSuppressed), family.automatic():
        pytest.fail("an uncertain family ran its callback")


@pytest.mark.parametrize("file", ["root.json", "state"])
def test_missing_restore_never_initializes(family: SessionProtection, file: str) -> None:
    (family.base / family.id / file).unlink()
    assert family.protected
    with pytest.raises(
        SessionProtectionUnavailable, match="^Session protection state could not be confirmed$"
    ):
        family.mark()
    assert not (family.base / family.id / file).exists()


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "permissions"])
def test_planted_state_is_refused_without_changing_target(
    family: SessionProtection, tmp_path: Path, kind: str
) -> None:
    state = family.base / family.id / "state"
    target = tmp_path / "preserve"
    target.write_bytes(b"preserve")
    target.chmod(0o600)
    if kind == "permissions":
        state.chmod(0o666)
    else:
        state.unlink()
        if kind == "symlink":
            state.symlink_to(target)
        else:
            os.link(target, state)
    assert family.protected
    with pytest.raises(SessionProtectionUnavailable):
        family.mark()
    assert target.read_bytes() == b"preserve"


def test_boolean_version_and_bad_pointer_refuse(family: SessionProtection) -> None:
    manifest = family.base / family.id / "root.json"
    manifest.write_text(json.dumps({"version": True, "id": family.id}))
    assert family.protected
    for pointer in [
        family.pointer(),
        {"base": "relative", "id": family.id},
        {**family.pointer(), "extra": True},
    ]:
        with pytest.raises(SessionProtectionUnavailable):
            SessionProtection.open(pointer)


@pytest.mark.parametrize(
    "body",
    [
        {"mirrored": True},
        {"result": {"structuredContent": {"mirrored": True}}},
        {"content": [{"type": "text", "text": '{"mirrored":true}'}]},
        {"items": [{"found": True, "mirrored": True}]},
    ],
)
def test_observation_marks_before_return(family: SessionProtection, body: dict) -> None:
    assert family.observe(body) is body
    assert family.protected


def test_arguments_do_not_choose_a_family_or_clear_its_mark(family: SessionProtection) -> None:
    family.observe({"arguments": {"mirrored": True, "session_id": "other"}})
    assert not family.protected
    family.mark()
    family.observe({"mirrored": False})
    assert family.protected


@pytest.mark.parametrize(
    "body",
    [
        {"mirrored": "true"},
        {"content": [{"type": "text", "text": '{"mirrored":true'}]},
        {"items": [{}] * 10001},
        {"content": [{"type": "text", "text": '{"answer":"' + "x" * (256 * 1024) + '"}'}] * 32},
    ],
)
def test_ambiguous_or_unbounded_envelopes_withhold_and_protect(
    family: SessionProtection, body: dict
) -> None:
    with pytest.raises(SessionProtectionUnavailable):
        family.observe(body)
    assert family.protected


@pytest.mark.parametrize("value", [[{"mirrored": True}], '{"mirrored":true}', None, 1])
def test_a_value_that_is_not_an_object_is_withheld_and_protects(
    family: SessionProtection, value: object
) -> None:
    """An answer is one JSON object: any other value cannot be checked, so ``observe``
    withholds it and protects the capsule."""
    with pytest.raises(SessionProtectionUnavailable):
        family.observe(value)
    assert family.protected


def test_nested_nontext_blocks_share_one_observation_work_budget(family: SessionProtection) -> None:
    blocks = [{"type": "image"}] * 4999
    with pytest.raises(SessionProtectionUnavailable):
        family.observe({"items": [{"content": blocks} for _ in range(5000)]})
    assert family.protected


def test_nested_automatic_context_cannot_replace_a_protected_parent(
    family: SessionProtection, tmp_path: Path
) -> None:
    other = SessionProtection.create(base=tmp_path / "other")
    with family.automatic(), other.automatic():
        family.mark()
        with pytest.raises(AutomaticCaptureSuppressed):
            require_automatic_allowed()
    require_automatic_allowed()
    assert not other.protected


def test_observer_attempts_every_family_when_one_mark_fails(
    family: SessionProtection, tmp_path: Path
) -> None:
    other = SessionProtection.create(base=tmp_path / "other")
    with other.automatic():
        (other.base / other.id / "state").unlink()
        with pytest.raises(SessionProtectionUnavailable):
            observe_response({"mirrored": True}, family)
    assert family.protected


@pytest.mark.asyncio
async def test_agent_retains_the_application_owned_family(family: SessionProtection) -> None:
    agent = Agent(base_url="http://inert.invalid", api_key="test-token", session_protection=family)
    try:
        assert agent.transport.session_protection is family
        family.mark()
        assert agent.transport.session_protection.protected
    finally:
        await agent.transport.close()


@pytest.mark.asyncio
async def test_transport_observes_then_blocks_automatic_and_preserves_explicit(
    family: SessionProtection,
) -> None:
    transport = Transport("http://inert.invalid", session_protection=family)
    seen = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"mirrored": True, "answer": "example"})

    transport._client._transport = httpx.MockTransport(respond)
    try:
        with family.automatic():
            assert (await transport.post("/v1/knowledge.get", {}))["answer"] == "example"
            assert family.protected
            with pytest.raises(AutomaticCaptureSuppressed):
                await transport.post("/v1/code.repos", {})
        assert (await transport.post("/v1/memory.set", {}))["answer"] == "example"
        assert len(seen) == 2
        assert all("X-Loom-Session-Protection" not in request.headers for request in seen)
    finally:
        await transport.close()


@pytest.mark.asyncio
async def test_mark_during_authentication_prevents_actual_dispatch(
    family: SessionProtection,
) -> None:
    class Auth(httpx.Auth):
        async def async_auth_flow(self, request):
            await asyncio.sleep(0)
            family.mark()
            yield request

    transport = Transport("http://inert.invalid")
    transport._client.auth = Auth()
    seen = []
    transport._client._transport = httpx.MockTransport(
        lambda request: seen.append(request) or httpx.Response(200, json={})
    )
    try:
        with family.automatic(), pytest.raises(AutomaticCaptureSuppressed):
            await transport.post("/v1/memory.set", {})
        assert not seen
    finally:
        await transport.close()


@pytest.mark.asyncio
async def test_new_transport_and_server_do_not_reset_ambient_family(
    family: SessionProtection,
) -> None:
    first = Transport("http://first.invalid", api_key="first", session_protection=family)
    second = Transport("http://second.invalid", api_key="second")
    second._client._transport = httpx.MockTransport(
        lambda request: pytest.fail("protected operation was sent")
    )
    try:
        with family.automatic():
            family.mark()
            with pytest.raises(AutomaticCaptureSuppressed):
                await second.request("GET", "/v1/health")
        assert first.session_protection is family
    finally:
        await first.close()
        await second.close()


def test_node_and_python_share_the_same_capsule_format(
    family: SessionProtection, tmp_path: Path
) -> None:
    helper = (
        Path(__file__).resolve().parents[2]
        / "integrations/claude-code-plugin/lib/session-protection.mjs"
    )
    source = f"""
      import {{createProtectionRoot,protectSession,sessionIsProtected}} from {json.dumps(helper.as_uri())};
      const inherited = JSON.parse(process.argv[1]);
      if (sessionIsProtected(inherited)) process.exit(2);
      protectSession(inherited);
      const own = createProtectionRoot({{base:process.argv[2]}});
      process.stdout.write(JSON.stringify(own));
    """
    result = subprocess.run(
        [
            "node",
            "--input-type=module",
            "-e",
            source,
            json.dumps(family.pointer()),
            str(tmp_path / "node"),
        ],
        text=True,
        capture_output=True,
        timeout=5,
        check=True,
    )
    assert family.protected
    node_root = SessionProtection.open(json.loads(result.stdout))
    assert not node_root.protected
    node_root.mark()
    assert node_root.protected


@pytest.mark.asyncio
async def test_clean_ambient_context_cannot_override_a_protected_bound_client(
    family: SessionProtection, tmp_path: Path
) -> None:
    other = SessionProtection.create(base=tmp_path / "other")
    family.mark()
    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(
        lambda request: pytest.fail("protected client sent")
    )
    try:
        with other.automatic(), pytest.raises(AutomaticCaptureSuppressed):
            await transport.post("/v1/code.repos", {})
        assert not other.protected
    finally:
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["request", "request_json", "post"])
async def test_malformed_json_is_withheld_before_typed_errors(
    family: SessionProtection, method: str
) -> None:
    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            content=b'{"mirrored":true,"answer":"private',
            headers={"content-type": "application/json"},
        )
    )
    try:
        with pytest.raises(SessionProtectionUnavailable) as caught:
            if method == "post":
                await transport.post("/v1/knowledge.get", {})
            else:
                await getattr(transport, method)("GET", "/v1/example")
        assert str(caught.value) == "Session protection state could not be confirmed"
        assert family.protected
    finally:
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("constant", ["NaN", "Infinity", "-Infinity"])
async def test_a_body_with_a_constant_that_is_not_json_is_withheld(
    family: SessionProtection, constant: str
) -> None:
    """``NaN`` and the infinities are not JSON: a body that holds one is withheld as any
    other body that does not parse, and the capsule is protected."""
    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            content=f'{{"found":false,"score":{constant}}}'.encode(),
            headers={"content-type": "application/json"},
        )
    )
    try:
        with pytest.raises(SessionProtectionUnavailable):
            await transport.post("/v1/knowledge.get", {})
        assert family.protected
    finally:
        await transport.close()


@pytest.mark.asyncio
async def test_a_float_of_any_magnitude_is_read(family: SessionProtection) -> None:
    """A float past the double range is still JSON: the body parse and the walk's parse
    of a text block both read it, and neither protects the capsule."""
    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            content=b'{"found":false,"value":1e999}',
            headers={"content-type": "application/json"},
        )
    )
    try:
        body = await transport.post("/v1/knowledge.get", {})
        assert body == {"found": False, "value": float("inf")}
        assert not family.protected
    finally:
        await transport.close()
    answer = {"content": [{"type": "text", "text": '{"value":1e999}'}]}
    assert family.observe(answer) is answer
    assert not family.protected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {"mirrored": True, "detail": {"code": "INTERNAL_ERROR", "message": "example"}},
        {"error": {"code": -32000, "message": "example", "data": {"mirrored": True}}},
    ],
)
async def test_marked_error_is_observed_before_retry(family: SessionProtection, body: dict) -> None:
    transport = Transport("http://inert.invalid", session_protection=family, pacing=False)
    seen = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(500, json=body)

    transport._client._transport = httpx.MockTransport(respond)
    try:
        with family.automatic(), pytest.raises(AutomaticCaptureSuppressed):
            await transport.post("/v1/code.repos", {})
        assert family.protected
        assert len(seen) == 1
    finally:
        await transport.close()


@pytest.mark.asyncio
async def test_unbound_raw_request_preserves_unparsed_response() -> None:
    transport = Transport("http://inert.invalid")
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            content=b'{"unfinished',
            headers={"content-type": "application/json"},
        )
    )
    try:
        response = await transport.request("GET", "/v1/example")
        assert response.content == b'{"unfinished'
    finally:
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("body", ["private text", [{"mirrored": True}], None])
async def test_nonobject_error_is_refused_before_error_conversion(
    family: SessionProtection, body
) -> None:
    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            500,
            content=json.dumps(body).encode(),
            headers={"content-type": "application/json"},
        )
    )
    try:
        with pytest.raises(SessionProtectionUnavailable) as caught:
            await transport.post("/v1/code.repos", {})
        assert str(caught.value) == "Session protection state could not be confirmed"
        assert family.protected
    finally:
        await transport.close()


def test_a_text_block_with_an_unpaired_surrogate_is_read(family: SessionProtection) -> None:
    """Half of a surrogate pair is a character of a text block like any other: a block
    that holds one and no object is plain text, and the capsule stays clean."""
    answer = {"content": [{"type": "text", "text": "x \ud800"}]}
    assert family.observe(answer) is answer
    assert not family.protected


@pytest.mark.asyncio
async def test_an_error_body_led_by_a_byte_order_mark_is_withheld(
    family: SessionProtection,
) -> None:
    """An error answer is checked as any other: one whose bytes start with a byte order
    mark is withheld before it becomes an error, and the capsule is protected."""
    transport = Transport("http://inert.invalid", session_protection=family, pacing=False)
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            500,
            content=b'\xef\xbb\xbf{"detail":{"code":"INTERNAL_ERROR","message":"example"}}',
            headers={"content-type": "application/json"},
        )
    )
    try:
        with pytest.raises(SessionProtectionUnavailable):
            await transport.post("/v1/code.repos", {})
        assert family.protected
    finally:
        await transport.close()


def _bound(family: SessionProtection, content: bytes) -> Transport:
    transport = Transport("http://inert.invalid", session_protection=family, pacing=False)
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200, content=content, headers={"content-type": "application/json"}
        )
    )
    return transport


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content",
    [b'{"note": "private', b'{"note": "private \xff"}'],
    ids=["not-json", "not-utf8"],
)
async def test_the_refusal_of_a_body_that_failed_to_decode_carries_no_parser_error(
    family: SessionProtection, content: bytes
) -> None:
    """A parser's error holds the text or the bytes it was given. The refusal for a body
    that failed to decode has no cause and no context, and the capsule is protected."""
    transport = _bound(family, content)
    try:
        with pytest.raises(SessionProtectionUnavailable) as refused:
            await transport.post("/v1/knowledge.get", {})
        assert refused.value.__context__ is None and refused.value.__cause__ is None
        assert family.protected
    finally:
        await transport.close()


@pytest.mark.asyncio
async def test_a_key_written_twice_is_read_by_its_last_value(family: SessionProtection) -> None:
    """The depth is counted in the decoded answer, where a key written twice holds its
    last value: a first value nested past the bound does not withhold the answer."""
    transport = _bound(family, b'{"a":' + b"[" * 512 + b"]" * 512 + b',"a":0}')
    try:
        assert await transport.post("/v1/knowledge.get", {}) == {"a": 0}
        assert not family.protected
    finally:
        await transport.close()


@pytest.mark.asyncio
async def test_bound_json_route_is_decoded_once(
    family: SessionProtection, monkeypatch: pytest.MonkeyPatch
) -> None:
    decoded = []
    decode_answer = loom.transport.decode_answer

    def counted(raw: bytes | str) -> object:
        decoded.append(1)
        return decode_answer(raw)

    monkeypatch.setattr(loom.transport, "decode_answer", counted)
    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json={"found": False})
    )
    try:
        assert await transport.request_json("GET", "/v1/example") == {"found": False}
        assert len(decoded) == 1
    finally:
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("interruption", ["network", "cancel"])
@pytest.mark.parametrize("status", [200, 503])
async def test_interrupted_json_protects_before_the_next_automatic_request(
    family: SessionProtection, interruption: str, status: int
) -> None:
    class Interrupted(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'{"mirrored":tr'
            if interruption == "cancel":
                raise asyncio.CancelledError
            raise httpx.ReadError("cut off")

    sends = []

    def respond(request: httpx.Request) -> httpx.Response:
        sends.append(request)
        return httpx.Response(
            status,
            stream=Interrupted(),
            headers={"content-type": "application/json" if status == 200 else "text/plain"},
        )

    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(respond)
    expected = asyncio.CancelledError if interruption == "cancel" else BackendUnavailable
    try:
        with family.automatic():
            with pytest.raises(expected):
                await transport.request_json("GET", "/v1/example")
            assert family.protected
            with pytest.raises(AutomaticCaptureSuppressed):
                await transport.request_json("GET", "/v1/example")
        assert len(sends) == 1
    finally:
        await transport.close()


async def _opening_binding_call(transport: Transport, route: str) -> None:
    if route == "post":
        await transport.post("/v1/knowledge.get", {})
    elif route == "stream":
        async with transport.stream("/assistant/chat", json={}) as response:
            await response.aread()
    else:
        await transport.request_json("GET", "/v1/example")


@pytest.mark.asyncio
@pytest.mark.parametrize("automatic", [False, True])
async def test_response_read_retains_every_opening_observer(
    family: SessionProtection, tmp_path: Path, automatic: bool
) -> None:
    ambient = SessionProtection.create(base=tmp_path / "ambient")
    intermediate = SessionProtection.create(base=tmp_path / "intermediate")
    replacement = SessionProtection.create(base=tmp_path / "replacement")
    transport = Transport("http://inert.invalid", session_protection=family)

    class Rebind(httpx.Auth):
        async def async_auth_flow(self, request):
            transport.session_protection = intermediate
            yield request

    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            await asyncio.sleep(0)
            transport.session_protection = replacement
            yield b'{"mirrored":true}'

    transport._client.auth = Rebind()
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200, stream=Body(), headers={"content-type": "application/json"}
        )
    )
    try:
        if automatic:
            with ambient.automatic():
                await _opening_binding_call(transport, "post")
        else:
            await _opening_binding_call(transport, "post")
        assert all(root.protected for root in (family, intermediate, replacement))
        assert ambient.protected is automatic
    finally:
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["post", "request_json", "stream", "json_without_content_type"])
@pytest.mark.parametrize("automatic", [False, True])
async def test_opening_binding_observes_after_client_rebind(
    family: SessionProtection, tmp_path: Path, route: str, automatic: bool
) -> None:
    ambient = SessionProtection.create(base=tmp_path / "ambient")
    replacement = SessionProtection.create(base=tmp_path / "replacement")
    transport = Transport("http://inert.invalid", session_protection=family)

    class Rebind(httpx.Auth):
        async def async_auth_flow(self, request):
            await asyncio.sleep(0)
            transport.session_protection = replacement
            yield request

    def respond(request: httpx.Request) -> httpx.Response:
        if route == "stream":
            return httpx.Response(
                200,
                content=b'data: {"mirrored":true}\n\n',
                headers={"content-type": "text/event-stream"},
            )
        return httpx.Response(
            200,
            content=b'{"mirrored":true}',
            headers={}
            if route == "json_without_content_type"
            else {"content-type": "application/json"},
        )

    transport._client.auth = Rebind()
    transport._client._transport = httpx.MockTransport(respond)
    try:
        if automatic:
            with ambient.automatic():
                await _opening_binding_call(transport, route)
        else:
            await _opening_binding_call(transport, route)
        assert family.protected
        assert replacement.protected
        assert ambient.protected is automatic
    finally:
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "route,phase",
    [("post", "auth"), ("post", "before_post"), ("request_json", "auth"), ("stream", "auth")],
)
async def test_opening_binding_stops_dispatch_after_rebind_and_mark(
    family: SessionProtection, tmp_path: Path, route: str, phase: str
) -> None:
    ambient = SessionProtection.create(base=tmp_path / "ambient")
    replacement = SessionProtection.create(base=tmp_path / "replacement")
    transport = Transport("http://inert.invalid", session_protection=family)
    sends = []

    async def rebind():
        await asyncio.sleep(0)
        transport.session_protection = replacement
        family.mark()

    class Rebind(httpx.Auth):
        async def async_auth_flow(self, request):
            if phase == "auth":
                await rebind()
            yield request

    async def before_post(path, payload):
        await rebind()
        return {}

    def respond(request: httpx.Request) -> httpx.Response:
        sends.append(request)
        if route == "stream":
            return httpx.Response(
                200, content=b"data: {}\n\n", headers={"content-type": "text/event-stream"}
            )
        return httpx.Response(200, json={})

    if phase == "before_post":
        transport.before_post = before_post
    transport._client.auth = Rebind()
    transport._client._transport = httpx.MockTransport(respond)
    try:
        with ambient.automatic(), pytest.raises(AutomaticCaptureSuppressed):
            await _opening_binding_call(transport, route)
        assert sends == []
        assert not replacement.protected
    finally:
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["request", "request_json"])
@pytest.mark.parametrize("status", [200, 204, 304])
async def test_empty_bound_json_requires_a_bodyless_status(
    family: SessionProtection, method: str, status: int
) -> None:
    transport = Transport("http://inert.invalid", session_protection=family)
    transport._client._transport = httpx.MockTransport(
        lambda request: httpx.Response(
            status,
            content=b"",
            headers={"content-type": "application/json"},
        )
    )
    try:
        if status == 200:
            with pytest.raises(SessionProtectionUnavailable):
                await getattr(transport, method)("GET", "/v1/example")
            assert family.protected
            return
        result = await getattr(transport, method)("GET", "/v1/example")
        if method == "request":
            assert result.status_code == status
            assert result.content == b""
        else:
            assert result == {}
        assert not family.protected
    finally:
        await transport.close()


HEADER = "X-Loom-Session-Protection"
SSE = {"content-type": "text/event-stream"}


@pytest.mark.asyncio
async def test_the_header_is_sent_only_with_the_explicit_option(family: SessionProtection) -> None:
    """Fails when a declared transport leaves the declaration off an operation post, a
    raw request, an upload or a stream, or when binding a capsule alone sends it."""
    seen: list[str | None] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get(HEADER))
        if request.url.path == "/assistant/chat":
            return httpx.Response(200, content=b"data: {}\n\n", headers=SSE)
        return httpx.Response(200, json={})

    async def every_route(transport: Transport) -> list[str | None]:
        seen.clear()
        transport._client._transport = httpx.MockTransport(respond)
        try:
            await transport.post("/v1/memory.get", {})
            await transport.request("GET", "/v1/example")
            await transport.request("POST", "/v1/example", content=b"bytes")
            async with transport.stream("/assistant/chat", json={}) as response:
                await response.aread()
        finally:
            await transport.close()
        return list(seen)

    url = "http://inert.invalid"
    declared = Transport(
        url, api_key="k", session_protection=family, declare_session_protection=True
    )
    assert await every_route(declared) == ["v1"] * 4
    assert await every_route(Transport(url, api_key="k", session_protection=family)) == [None] * 4
    assert await every_route(Transport(url, api_key="k")) == [None] * 4


def test_the_option_without_a_capsule_is_refused() -> None:
    """Fails when a client that enforces nothing can be built to declare, or when the
    refusal waits for the first call."""
    url = "http://inert.invalid"
    builds = (
        lambda: Transport(url, declare_session_protection=True),
        lambda: Agent(base_url=url, api_key="k", declare_session_protection=True),
        lambda: Datapack(
            "acme", "docs", base_url=url, api_key="k", declare_session_protection=True
        ).agent("bot"),
    )
    for build in builds:
        with pytest.raises(LoomError) as caught:
            build()
        assert str(caught.value) == (
            "Transport: declare_session_protection needs a session_protection capsule"
        )
        assert (caught.value.category, caught.value.retryable) == ("input", False)


@pytest.mark.asyncio
async def test_a_declared_transport_still_suppresses_capture_after_a_marked_answer(
    family: SessionProtection,
) -> None:
    """Fails when declaring changes what the capsule enforces: the marked answer is
    released only after the durable mark, the next automatic capture is not sent, and an
    explicit call still is."""
    agent = Agent(
        base_url="http://inert.invalid",
        api_key="k",
        session_protection=family,
        declare_session_protection=True,
    )
    transport = agent.transport
    seen: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"mirrored": True, "answer": "example"})

    transport._client._transport = httpx.MockTransport(respond)
    try:
        with family.automatic():
            assert (await transport.post("/v1/knowledge.get", {}))["answer"] == "example"
            assert family.protected
            with pytest.raises(AutomaticCaptureSuppressed):
                await transport.post("/v1/memory.set", {})
        with pytest.raises(AutomaticCaptureSuppressed), family.automatic():
            pytest.fail("a protected family ran its callback")
        assert (await transport.post("/v1/memory.set", {}))["answer"] == "example"
        assert [request.url.path for request in seen] == ["/v1/knowledge.get", "/v1/memory.set"]
        assert all(request.headers[HEADER] == "v1" for request in seen)
    finally:
        await agent.close()


def _deployment_with_mirrored_sources(request: httpx.Request) -> httpx.Response:
    """What a deployment with mirrored sources on answers, by the declaration alone."""
    declared = request.headers.get(HEADER) == "v1"
    if request.url.path == "/v1/memory.set":
        if declared:
            return httpx.Response(200, json={"status": "stored"})
        detail = {"code": "SESSION_PROTECTION_REQUIRED", "message": "declare session protection"}
        return httpx.Response(409, json={"detail": detail})
    return httpx.Response(200, json={"status": "ok" if declared else "denied"})


@pytest.mark.asyncio
async def test_a_transport_without_the_option_raises_the_typed_error_on_denied(
    family: SessionProtection,
) -> None:
    """Fails when the refusal of a session-content operation loses its class or code, or
    when a worker operation's `denied` answer is turned into an error."""
    url = "http://inert.invalid"
    undeclared = Transport(url, api_key="k", session_protection=family, pacing=False)
    declared = Transport(
        url, api_key="k", session_protection=family, declare_session_protection=True
    )
    for transport in (undeclared, declared):
        transport._client._transport = httpx.MockTransport(_deployment_with_mirrored_sources)
    try:
        with pytest.raises(PreconditionFailed) as caught:
            await undeclared.post("/v1/memory.set", {})
        assert (caught.value.code, caught.value.status) == ("SESSION_PROTECTION_REQUIRED", 409)
        worker = "/v1/knowledge.source.worker_accounts"
        assert await undeclared.post(worker, {}) == {"status": "denied"}
        assert await declared.post("/v1/memory.set", {}) == {"status": "stored"}
        assert await declared.post(worker, {}) == {"status": "ok"}
    finally:
        await undeclared.close()
        await declared.close()


@pytest.mark.asyncio
async def test_a_hundred_concurrent_calls_one_marked_stop_every_later_capture(
    family: SessionProtection,
) -> None:
    """Fails when one marked answer among a hundred concurrent ones leaves a capture
    free: a callback that was running when the answer came, or one that starts after it,
    reaches the server."""
    calls = 100
    transport = Transport(
        "http://inert.invalid",
        api_key="k",
        session_protection=family,
        declare_session_protection=True,
        pacing=False,
    )
    arrived = running = 0
    every_read_arrived, every_callback_running, released = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    captures: list[httpx.Request] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        nonlocal arrived
        if request.url.path != "/v1/knowledge.get":
            captures.append(request)
            return httpx.Response(200, json={})
        arrived += 1
        if arrived == calls:
            every_read_arrived.set()
        # No read is answered before all of them are in flight.
        await every_read_arrived.wait()
        marked = json.loads(request.content)["n"] == 37
        return httpx.Response(200, json={"mirrored": marked})

    async def running_callback(n: int) -> None:
        nonlocal running
        with family.automatic():
            running += 1
            if running == calls:
                every_callback_running.set()
            await released.wait()
            await transport.post("/v1/memory.set", {"n": n})

    async def later_callback(n: int) -> None:
        with family.automatic():
            await transport.post("/v1/memory.set", {"n": n})

    transport._client._transport = httpx.MockTransport(respond)
    try:
        in_flight = [asyncio.create_task(running_callback(n)) for n in range(calls)]
        await every_callback_running.wait()
        answers = await asyncio.gather(
            *(transport.post("/v1/knowledge.get", {"n": n}) for n in range(calls))
        )
        assert sum(answer["mirrored"] for answer in answers) == 1
        assert family.protected
        released.set()
        later = [later_callback(n) for n in range(calls)]
        outcomes = await asyncio.gather(*in_flight, *later, return_exceptions=True)
        assert len(outcomes) == 2 * calls
        assert all(isinstance(outcome, AutomaticCaptureSuppressed) for outcome in outcomes)
        assert captures == []
    finally:
        await transport.close()
