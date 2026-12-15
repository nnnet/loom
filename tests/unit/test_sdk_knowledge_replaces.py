"""The Python SDK's replaces surface: `add` and `upsert` send `replaces` only when given,
`list` sends `exclude_replaced` only when set, `get` of a deleted address a live document
replaces answers with `replaced_by` instead of None, and of an address the caller holds an
open draft at with `your_draft`, and a search hit carries its `replaced_by`.

A defect these fail on: an unlinked write that sends a field a server a release behind
names in `ignored_args`; a rename's old address read as a missing document, so the
caller never learns the new one; a hit's replacer dropped by the hand-written hit type."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from loom import Agent, NotAppliedError
from loom.knowledge import _hit

REPLACER = {"readable": True, "namespace": "n", "source_uri": "new.md", "title": "New"}
WRITTEN = {"doc_id": "d", "chunks_created": 1, "outcome": "published", "written": True}


def _call(answer: dict[str, Any], call: Callable[[Agent], Any]) -> tuple[Any, dict[str, Any]]:
    """What `call` returns over a transport that answers `answer`, and the body it sent."""
    sent: list[dict[str, Any]] = []

    def reply(request: httpx.Request) -> httpx.Response:
        sent.append(json.loads(request.content))
        return httpx.Response(200, json=answer)

    async def run() -> Any:
        agent = Agent(org="o", namespace="n", agent="a", api_key="k", base_url="http://loom.test")
        agent.transport._client = httpx.AsyncClient(
            transport=httpx.MockTransport(reply), base_url="http://loom.test"
        )
        try:
            return await call(agent)
        finally:
            await agent.close()

    return asyncio.run(run()), sent[0]


@pytest.mark.parametrize("verb", ["add", "upsert"])
def test_a_write_sends_replaces_only_when_given(verb: str) -> None:
    _, body = _call(
        WRITTEN, lambda a: getattr(a.knowledge, verb)("x", source_uri="new.md", replaces=["old.md"])
    )
    assert body["replaces"] == ["old.md"]
    _, plain = _call(WRITTEN, lambda a: getattr(a.knowledge, verb)("x", source_uri="new.md"))
    assert "replaces" not in plain and "derived_from" not in plain
    _, ended = _call(
        WRITTEN, lambda a: getattr(a.knowledge, verb)("x", source_uri="new.md", replaces=[])
    )
    assert ended["replaces"] == []


def test_list_sends_exclude_replaced_only_when_set_and_raises_when_ignored() -> None:
    _, body = _call({"rows": []}, lambda a: a.knowledge.list(exclude_replaced=True))
    assert body["exclude_replaced"] is True
    _, plain = _call({"rows": []}, lambda a: a.knowledge.list())
    assert "exclude_replaced" not in plain
    with pytest.raises(NotAppliedError):
        _call(
            {"rows": [], "ignored_args": ["exclude_replaced"]},
            lambda a: a.knowledge.list(exclude_replaced=True),
        )


def test_get_of_a_replaced_address_answers_its_replacer() -> None:
    renamed, _ = _call(
        {"found": False, "source_uri": "old.md", "replaced_by": REPLACER},
        lambda a: a.knowledge.get("old.md"),
    )
    assert renamed is not None and renamed["found"] is False
    assert renamed["replaced_by"]["source_uri"] == "new.md"
    missing, _ = _call({"found": False, "source_uri": "x.md"}, lambda a: a.knowledge.get("x.md"))
    assert missing is None


def test_get_of_a_new_address_answers_the_callers_draft_there() -> None:
    """An agent's new document that replaces a live one is held as a draft at its address:
    the read answers that draft, which the author's next write builds on."""
    draft = {"draft_id": "d1", "base_revision": 0, "replaces": ["old.md"], "state": "open"}
    held, _ = _call(
        {"found": False, "source_uri": "new.md", "your_draft": draft},
        lambda a: a.knowledge.get("new.md"),
    )
    assert held is not None and held["your_draft"]["replaces"] == ["old.md"]


def test_get_of_a_missing_address_with_a_decided_draft_is_none() -> None:
    """`your_draft` also serves the author's last decided draft for 30 days: a rejected
    new document's address is still missing, so the read answers None."""
    draft = {"draft_id": "d1", "base_revision": 0, "replaces": ["old.md"], "state": "rejected"}
    missing, _ = _call(
        {"found": False, "source_uri": "new.md", "your_draft": draft},
        lambda a: a.knowledge.get("new.md"),
    )
    assert missing is None


def test_a_search_hit_carries_its_replacer() -> None:
    base = {
        "source_uri": "old.md",
        "chunk_idx": 0,
        "content": "x",
        "tags": [],
        "distance": 0.1,
        "similarity": 0.9,
    }
    assert _hit({**base, "replaced_by": REPLACER}).replaced_by == REPLACER
    assert _hit(base).replaced_by is None
