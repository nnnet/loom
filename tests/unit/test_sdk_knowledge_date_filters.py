"""The Python SDK's `knowledge.search` and `knowledge.list` send `since`, `until` and
`tags_every`, `knowledge.search` its `order`, `cursor`, `match` and `contains`, and
`knowledge.search` and `knowledge.synthesize` `include_turns`, when they are given and no
key for one that is not, so a server that predates a field is not sent it by a call that
does not use it. `search_page` returns a page with the cursor of the next."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from loom import Agent
from loom.errors import LoomError
from loom.knowledge import SearchPage


def _sent(method: str, *args: Any, **kwargs: Any) -> dict[str, Any]:
    agent = Agent(org="o", namespace="n", agent="a", api_key="k", base_url="http://x")
    sent: list[dict[str, Any]] = []

    async def fake_post(op_path, payload, idempotency_key=None, *, timeout_s=None):
        assert op_path == f"/v1/knowledge.{method}"
        sent.append(payload)
        return {"results": [], "rows": []}

    agent.transport.post = fake_post  # type: ignore[method-assign]
    try:
        asyncio.run(getattr(agent.knowledge, method)(*args, **kwargs))
    finally:
        asyncio.run(agent.close())
    return sent[0]


@pytest.mark.parametrize(("method", "args"), [("search", ("deploy",)), ("list", ())])
def test_a_date_range_reaches_the_request(method: str, args: tuple[str, ...]) -> None:
    """A datetime is sent as ISO 8601 with its offset and a text as it is: fails when
    the client drops a bound, or sends a time the server reads in another zone."""
    since = datetime(2024, 3, 1, 9, 0, tzinfo=timezone(timedelta(hours=2)))
    payload = _sent(method, *args, since=since, until="2024-03-31T00:00:00Z")
    assert payload["since"] == "2024-03-01T09:00:00+02:00"
    assert payload["until"] == "2024-03-31T00:00:00Z"


@pytest.mark.parametrize(("method", "args"), [("search", ("deploy",)), ("list", ())])
def test_a_call_without_the_filters_sends_none_of_their_keys(
    method: str, args: tuple[str, ...]
) -> None:
    assert not {"since", "until", "tags_every"} & set(_sent(method, *args, tags=["a"]))


def test_search_sends_the_every_tag_switch() -> None:
    payload = _sent("search", "deploy", tags=["a", "b"], tags_every=True)
    assert payload["tags"] == ["a", "b"] and payload["tags_every"] is True


def test_search_sends_the_order_only_when_it_is_recent() -> None:
    """Fails when the client drops `order`, or sends the default to a server that
    predates the field."""
    payload = _sent("search", "deploy", order="recent", search_mode="lexical")
    assert payload["order"] == "recent" and payload["search_mode"] == "lexical"
    assert "order" not in _sent("search", "deploy")
    assert "order" not in _sent("search", "deploy", order="relevance")
    # An order by date takes the one mode it is served in, and a mode the caller names
    # is sent as named; relevance order names no mode of its own.
    assert _sent("search", "deploy", order="recent")["search_mode"] == "lexical"
    assert (
        _sent("search", "deploy", order="recent", search_mode="hybrid")["search_mode"] == "hybrid"
    )
    assert "search_mode" not in _sent("search", "deploy")


def _answered(answer: dict[str, Any], *args: Any, **kwargs: Any) -> tuple[Any, dict[str, Any]]:
    """What `search_page` returns for the server's `answer`, and the body it sent."""
    agent = Agent(org="o", namespace="n", agent="a", api_key="k", base_url="http://x")
    sent: list[dict[str, Any]] = []

    async def fake_post(op_path, payload, idempotency_key=None, *, timeout_s=None):
        assert op_path == "/v1/knowledge.search"
        sent.append(payload)
        return answer

    agent.transport.post = fake_post  # type: ignore[method-assign]
    try:
        return asyncio.run(agent.knowledge.search_page(*args, **kwargs)), sent[0]
    finally:
        asyncio.run(agent.close())


_HIT = {"source_uri": "a", "chunk_idx": 0, "content": "c", "tags": [], "distance": 1.0}


def test_search_page_returns_hits_and_the_next_cursor() -> None:
    """Fails when the page drops the server's `next_cursor`, sends a cursor it was not
    given, or leaves out the one it was, or when a call with the defaults sends a
    request the server refuses: an order by date without the lexical mode."""
    hit = {**_HIT, "similarity": 0.0}
    page, sent = _answered({"results": [hit], "next_cursor": "abc"}, "deploy", top_k=1)
    assert isinstance(page, SearchPage)
    assert [h.source_uri for h in page.hits] == ["a"] and page.next_cursor == "abc"
    assert sent["order"] == "recent" and "cursor" not in sent
    assert sent["search_mode"] == "lexical"
    last, sent = _answered({"results": []}, "deploy", cursor="abc", search_mode="lexical")
    assert last == SearchPage(hits=[], next_cursor=None)
    assert sent["cursor"] == "abc" and sent["search_mode"] == "lexical"


def test_search_page_keeps_the_live_section_coverage_methods_and_degraded_notes() -> None:
    """Fails when the page drops a part of the answer a request asked for with
    `live_sources` or `known_as_of`, or hands back a copy of the answer whose hits are
    not the page's own."""
    answer = {
        "results": [{**_HIT, "similarity": 0.5, "revision": 4}],
        "live": {"results": [], "sources": [{"name": "wiki", "outcome": "ok"}], "reason": ""},
        "coverage": {"known_as_of": "2024-03-01T00:00:00Z", "complete": True, "gaps": []},
        "vector_methods": ["brute_force"],
        "lexical_methods": ["postings", "text"],
        "degraded": ["rerank: input_order_kept (ReadTimeout)"],
        "reranked_by": "cross-encoder",
    }
    page, _sent_body = _answered(answer, "deploy", order="relevance")
    assert page.live == answer["live"] and page.coverage == answer["coverage"]
    assert page.vector_methods == ("brute_force",)
    assert page.lexical_methods == ("postings", "text")
    assert page.degraded == ("rerank: input_order_kept (ReadTimeout)",)
    assert page.raw is answer and page.raw["reranked_by"] == "cross-encoder"
    assert page.raw["results"][0]["revision"] == 4
    assert page.hits[0].source_uri == page.raw["results"][0]["source_uri"]


def test_search_page_leaves_the_defaults_for_an_answer_without_them() -> None:
    """An answer of a server that predates the fields builds the page: fails when a
    missing field raises, or reads as something other than nothing."""
    page, _sent_body = _answered({"results": []}, "deploy")
    assert (page.live, page.coverage) == (None, None)
    assert (page.vector_methods, page.lexical_methods, page.degraded) == ((), (), ())
    assert page.raw == {"results": []}
    assert SearchPage([]).raw == {} and "raw" not in repr(page)


def test_search_sends_the_cursor_only_when_it_is_given() -> None:
    """Fails when `search` drops the cursor, or sends a null one to a server that
    predates the field."""
    payload = _sent("search", "deploy", order="recent", cursor="abc")
    assert payload["cursor"] == "abc"
    assert "cursor" not in _sent("search", "deploy", order="recent")


def test_a_server_that_ignores_the_cursor_is_not_read_as_the_next_page() -> None:
    """A server that predates `cursor` names it in `ignored_args` and answers the first
    page: fails when the client hands that page back as the continuation."""
    stale = {"results": [{**_HIT, "similarity": 0.0}], "ignored_args": ["cursor"]}
    with pytest.raises(LoomError, match="does not page knowledge.search"):
        _answered(stale, "deploy", cursor="abc")
    # Without a cursor nothing was ignored that the page depends on.
    page, _sent_body = _answered({**stale, "ignored_args": ["order"]}, "deploy")
    assert len(page.hits) == 1


def test_search_sends_match_and_contains_only_when_they_are_given() -> None:
    """Fails when `search` or `search_page` drops either field, or sends its default
    to a server that predates it."""
    payload = _sent("search", "deploy window", match="all", contains="max-insert-threads")
    assert payload["match"] == "all" and payload["contains"] == "max-insert-threads"
    assert not {"match", "contains"} & set(_sent("search", "deploy"))
    assert not {"match", "contains"} & set(_sent("search", "deploy", match="any"))
    _page, sent = _answered({"results": []}, "", contains="error-42")
    assert sent["contains"] == "error-42" and sent["order"] == "recent" and "match" not in sent


@pytest.mark.parametrize("field", ["match", "contains"])
def test_a_server_that_ignores_a_match_is_not_read_as_filtered(field: str) -> None:
    """A server that predates the field names it in `ignored_args` and answers without
    the filter: fails when the client hands back chunks the request left out."""
    asked = {"match": "all", "contains": "error-42"}[field]
    stale = {"results": [{**_HIT, "similarity": 0.0}], "ignored_args": [field]}
    with pytest.raises(LoomError, match=f"does not filter knowledge.search by {field}"):
        _answered(stale, "deploy", **{field: asked})
    # A call that did not send the field depends on nothing the server ignored.
    page, _sent_body = _answered(stale, "deploy")
    assert len(page.hits) == 1


@pytest.mark.parametrize(("method", "args"), [("search", ("deploy",)), ("synthesize", (None, "t"))])
def test_include_turns_is_sent_only_when_asked(method: str, args: tuple[Any, ...]) -> None:
    """Fails when `include_turns=True` does not reach the request, or when a call without
    it sends the key to a server that predates it, which would name it as ignored."""
    assert _sent(method, *args, include_turns=True)["include_turns"] is True
    if method == "search":
        assert _answered({"results": []}, "deploy", include_turns=True)[1]["include_turns"]
        assert "include_turns" not in _answered({"results": []}, "deploy")[1]
    plain = _sent(method, *args)
    assert "include_turns" not in plain
    if method == "synthesize":
        assert set(plain) == {
            "org",
            "namespace",
            "user_id",
            "source_uris",
            "task",
            "window_chars",
            "max_answer_chars",
            "max_windows",
        }


def test_a_hit_keeps_its_discussion() -> None:
    from loom.knowledge import _hit

    said = {"kind": "meeting", "speakers": ["Ben"], "turns": [], "time_precision": "turn"}
    assert _hit(_HIT | {"similarity": 0.0, "discussion": said}).discussion == said
    assert _hit(_HIT | {"similarity": 0.0, "discussion": None}).discussion is None
