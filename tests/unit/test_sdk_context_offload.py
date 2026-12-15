"""SDK: agent.context.offload / fetch post the wire shape and type the answer."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from loom.context import ContextClient, FetchedSlice, OffloadedBlob
from loom.errors import LoomError


class _Transport:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.pack: dict[str, Any] = {"rendered": "", "sections": {}}

    async def post(
        self, op_path: str, payload: dict[str, Any], *a: Any, **k: Any
    ) -> dict[str, Any]:
        self.calls.append((op_path, payload))
        if op_path.endswith("context.pack"):
            return self.pack
        if op_path.endswith("context.offload"):
            return {
                "blob_key": "blob/abc",
                "content_bytes": 12,
                "content_chars": 12,
                "sha256": "ff",
                "summary": "s",
                "expires_at": "2026-09-18T00:00:00",
                "pointer": "[offloaded 12 bytes / 1 lines → context.fetch blob_key=blob/abc] s",
            }
        return {
            "found": True,
            "blob_key": payload["blob_key"],
            "content": "12: FAILED x",
            "total_chars": 100,
            "total_lines": 20,
            "offset": 0,
            "next_offset": -1,
            "matched_lines": 1,
            "content_type": "text/plain",
            "summary": "s",
        }


class _Memory:
    def _identity(self, user_id, session_id, *, run_id=None, agent_id=None):
        return {"org": "o", "namespace": "ns", "agent": agent_id or "a"}


class _Agent:
    def __init__(self) -> None:
        self.transport = _Transport()
        self.memory = _Memory()


def test_offload_posts_content_and_returns_pointer() -> None:
    ag = _Agent()
    out = asyncio.run(ContextClient(ag).offload("hello world!", summary="s", blob_key="k"))
    op, body = ag.transport.calls[0]
    assert op == "/v1/context.offload"
    assert (
        body["content"] == "hello world!"
        and body["blob_key"] == "k"
        and body["ttl_seconds"] == 7 * 86_400
    )
    assert body["org"] == "o" and body["agent"] == "a"
    assert isinstance(out, OffloadedBlob) and out.blob_key == "blob/abc"
    assert str(out).startswith("[offloaded 12 bytes")


def test_fetch_posts_pattern_and_types_the_slice() -> None:
    ag = _Agent()
    out = asyncio.run(
        ContextClient(ag).fetch("blob/abc", pattern="FAILED", context_lines=2, limit=500)
    )
    op, body = ag.transport.calls[0]
    assert op == "/v1/context.fetch"
    assert body["pattern"] == "FAILED" and body["context_lines"] == 2 and body["limit"] == 500
    assert isinstance(out, FetchedSlice) and out.found and out.matched_lines == 1
    assert str(out) == "12: FAILED x" and out.next_offset == -1


def test_pack_sends_namespace_scope_only_when_set() -> None:
    """Fails when the helper drops the scope, or sends the field for a caller that did
    not ask: a server one release behind names an unknown field in `ignored_args`."""
    ag = _Agent()
    client = ContextClient(ag)
    asyncio.run(client.pack("can I deploy on Friday", namespace_scope="taken_up"))
    asyncio.run(client.pack("can I deploy on Friday"))
    (op, scoped), (_, plain) = ag.transport.calls
    assert op == "/v1/context.pack"
    assert scoped["namespace_scope"] == "taken_up"
    assert "namespace_scope" not in plain
    assert {k: v for k, v in scoped.items() if k != "namespace_scope"} == plain


def test_pack_sends_reviewed_only_only_when_true() -> None:
    """Fails when the helper drops the filter, or sends the field for a caller that did
    not ask: a server one release behind names an unknown field in `ignored_args`."""
    ag = _Agent()
    client = ContextClient(ag)
    asyncio.run(client.pack("can I deploy on Friday", reviewed_only=True))
    asyncio.run(client.pack("can I deploy on Friday", reviewed_only=False))
    asyncio.run(client.pack("can I deploy on Friday"))
    (op, filtered), (_, off), (_, plain) = ag.transport.calls
    assert op == "/v1/context.pack"
    assert filtered["reviewed_only"] is True
    assert "reviewed_only" not in off
    assert "reviewed_only" not in plain
    assert {k: v for k, v in filtered.items() if k != "reviewed_only"} == plain


def test_pack_raises_when_the_server_ignored_reviewed_only() -> None:
    """Fails when the helper returns the pack of a server that named the field in
    `ignored_args`: that pack is unfiltered, and `ContextPack` carries no list to check."""
    ag = _Agent()
    ag.transport.pack = {"rendered": "x", "ignored_args": ["reviewed_only"]}
    client = ContextClient(ag)
    with pytest.raises(LoomError, match="does not filter context.pack by reviewed_only"):
        asyncio.run(client.pack("can I deploy on Friday", reviewed_only=True))
    # A caller that did not ask for the filter reads the pack as before.
    assert asyncio.run(client.pack("can I deploy on Friday")).rendered == "x"


def test_pack_carries_who_said_each_meeting_line() -> None:
    """Fails when the helper drops the pack's `discussion` list: a caller would read the
    labels in `rendered` but not the speakers and turns behind them."""
    ag = _Agent()
    said = {
        "section": "knowledge",
        "citation": "knowledge:ns/zoom://m/1",
        "item_index": 1,
        "discussion": {"kind": "meeting", "speakers": ["Ben"], "turn_count": 1},
    }
    ag.transport.pack = {"rendered": "x", "discussion": [said]}
    client = ContextClient(ag)
    assert asyncio.run(client.pack("what did Ben say")).discussion == [said]
    # A pack with no line of a meeting or chat lists none.
    ag.transport.pack = {"rendered": "x"}
    assert asyncio.run(client.pack("what did Ben say")).discussion == []
