"""`agent.knowledge.get` sends `include_turns` and `turns_cursor` only when set, and
raises `NotAppliedError` when the server that answered does not know them; so do
`search`, `search_page` and `synthesize` for `include_turns`.

A defect these fail on: a body that carries the fields when the caller did not (a server a
release behind would name them in `ignored_args`), a cursor that is not sent, or a
document read whose turns were silently dropped."""

from __future__ import annotations

import functools
import json
from typing import Any

import httpx
import pytest
from loom import Agent, NotAppliedError

ANSWER: dict[str, Any] = {"found": True, "source_uri": "zoom://m/1", "content": "x"}


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    state: dict[str, Any] = {"bodies": [], "answer": ANSWER}

    def handle(req: httpx.Request) -> httpx.Response:
        body = dict(json.loads(req.content))
        state["bodies"].append(body)
        past = "known_as_of" in body or "revision" in body
        # A read at a past time answers what it covered.
        return httpx.Response(
            200, json={**state["answer"], **({"history_coverage": {}} if past else {})}
        )

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        functools.partial(httpx.AsyncClient, transport=httpx.MockTransport(handle)),
    )
    return state


def _agent() -> Agent:
    return Agent("acme", "support", "a", base_url="http://loom.test", api_key="k", auto_run=False)


async def test_turns_are_sent_only_when_asked(server: dict[str, Any]) -> None:
    async with _agent() as a:
        await a.knowledge.get("zoom://m/1", include_turns=True, turns_cursor="c")
        await a.knowledge.get("zoom://m/1")
        await a.knowledge.get("zoom://m/1", known_as_of="2026-11-03T14:00:00Z")
        await a.knowledge.get("zoom://m/1", revision=3)
    asked, plain, then, at = server["bodies"]
    assert (asked["include_turns"], asked["turns_cursor"]) == (True, "c")
    for body in (plain, then, at):
        assert "include_turns" not in body and "turns_cursor" not in body


async def test_a_server_that_does_not_know_include_turns_raises(server: dict[str, Any]) -> None:
    server["answer"] = {**ANSWER, "ignored_args": ["include_turns"]}
    async with _agent() as a:
        with pytest.raises(NotAppliedError) as e:
            await a.knowledge.get("zoom://m/1", include_turns=True)
        assert e.value.fields == ("include_turns",)
        # Not asked, not checked.
        assert (await a.knowledge.get("zoom://m/1")) is not None


@pytest.mark.parametrize(
    ("method", "args"),
    [("search", ("cache",)), ("search_page", ("cache",)), ("synthesize", (None, "who said it"))],
)
async def test_a_hit_read_by_a_server_that_does_not_know_include_turns_raises(
    server: dict[str, Any], method: str, args: tuple[Any, ...]
) -> None:
    """A server a release behind answers without the cited turns and names the field in
    `ignored_args`: fails when the client hands back hits that list only the first and
    last turns as though every cited turn were listed."""
    server["answer"] = {"results": [], "ignored_args": ["include_turns"]}
    async with _agent() as a:
        call = getattr(a.knowledge, method)
        with pytest.raises(NotAppliedError) as e:
            await call(*args, include_turns=True)
        assert e.value.fields == ("include_turns",)
        await call(*args)  # not asked, not checked
