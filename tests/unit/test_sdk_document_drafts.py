"""The Python SDK's `knowledge.get` sends `draft` and `draft_id`, and `namespaces.register`
sends `document_review`: each when it is given, and no key for one that is not, so a call
that does not use a field sends the request a server that predates the field knows.

A defect these fail on: a method that drops the field, sends it unasked, returns None for
the draft of a deleted document, or returns an answer whose server did not apply it."""

from __future__ import annotations

import functools
import json
from typing import Any

import httpx
import pytest
from loom import Agent, NotAppliedError, SyncAgent

DRAFT_ID = "00000000-0000-4000-8000-000000000001"
DRAFT = {"draft_id": DRAFT_ID, "state": "open", "content": "# A\n\nHeld.\n"}
ANSWERS: dict[str, dict[str, Any]] = {
    "knowledge.get": {"found": True, "source_uri": "guide.md", "content": "# A\n"},
    "namespace.register": {"registered": True, "document_rules": {"document_review": "off"}},
}


@pytest.fixture
def bodies(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    """Each op the SDK posts with its JSON body, answered from ANSWERS."""
    sent: list[tuple[str, dict[str, Any]]] = []

    def handle(req: httpx.Request) -> httpx.Response:
        op = req.url.path.removeprefix("/v1/")
        sent.append((op, dict(json.loads(req.content))))
        return httpx.Response(200, json=ANSWERS[op])

    for client in (httpx.AsyncClient, httpx.Client):
        monkeypatch.setattr(
            httpx,
            client.__name__,
            functools.partial(client, transport=httpx.MockTransport(handle)),
        )
    return sent


def _agent() -> Agent:
    return Agent("acme", "support", "a", base_url="http://loom.test", api_key="k", auto_run=False)


async def test_get_sends_draft_and_draft_id_only_when_given(
    bodies: list[tuple[str, dict[str, Any]]],
) -> None:
    async with _agent() as a:
        await a.knowledge.get("guide.md")
        await a.knowledge.get("guide.md", draft="mine")
        await a.knowledge.get("guide.md", draft_id=DRAFT_ID)
    assert [(body.get("draft"), body.get("draft_id")) for _, body in bodies] == [
        (None, None),
        ("mine", None),
        (None, DRAFT_ID),
    ]
    assert not {"draft", "draft_id"} & set(bodies[0][1])


async def test_get_returns_the_draft_of_a_deleted_document(
    bodies: list[tuple[str, dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deleted document's drafts are served with `found: False`: the answer that
    carries the draft asked for is returned, and one without a draft is None as before."""
    monkeypatch.setitem(ANSWERS, "knowledge.get", {"found": False, "draft": DRAFT})
    async with _agent() as a:
        answer = await a.knowledge.get("guide.md", draft_id=DRAFT_ID)
        monkeypatch.setitem(ANSWERS, "knowledge.get", {"found": False, "draft": None})
        assert await a.knowledge.get("guide.md", draft_id=DRAFT_ID) is None
    assert answer == {"found": False, "draft": DRAFT}


async def test_register_sends_document_review_only_when_given(
    bodies: list[tuple[str, dict[str, Any]]],
) -> None:
    async with _agent() as a:
        await a.namespaces.register(owner_email="ops@example.com")
        for rule in ("agent_drafts", "off"):
            await a.namespaces.register(owner_email="ops@example.com", document_review=rule)
    assert [body.get("document_review", "absent") for _, body in bodies] == [
        "absent",
        "agent_drafts",
        "off",
    ]


@pytest.mark.parametrize(
    ("op", "answer", "stored"),
    [
        ("knowledge.get", {"found": True, "ignored_args": ["draft_id"]}, False),
        ("namespace.register", {"registered": True}, True),  # no `document_rules`
    ],
)
async def test_a_server_that_did_not_apply_the_field_raises(
    bodies: list[tuple[str, dict[str, Any]]],
    monkeypatch: pytest.MonkeyPatch,
    op: str,
    answer: dict[str, Any],
    stored: bool,
) -> None:
    """A server a release behind answers 200 without the field: the read must not pass
    for one with no draft, nor the register for one that stored the rule."""
    monkeypatch.setitem(ANSWERS, op, answer)
    async with _agent() as a:
        with pytest.raises(NotAppliedError) as refused:
            if op == "knowledge.get":
                await a.knowledge.get("guide.md", draft_id=DRAFT_ID)
            else:
                await a.namespaces.register(
                    owner_email="ops@example.com", document_review="agent_drafts"
                )
    field = "draft_id" if op == "knowledge.get" else "document_review"
    assert (refused.value.fields, refused.value.stored) == ((field,), stored)


def test_the_sync_agent_takes_them_too(bodies: list[tuple[str, dict[str, Any]]]) -> None:
    with SyncAgent(
        "acme", "support", "a", base_url="http://loom.test", api_key="k", auto_run=False
    ) as agent:
        agent.knowledge.get("guide.md", draft="mine", draft_id=DRAFT_ID)
        agent.namespaces.register(owner_email="ops@example.com", document_review="agent_drafts")
    assert [(op, body.get("draft"), body.get("draft_id")) for op, body in bodies[:1]] == [
        ("knowledge.get", "mine", DRAFT_ID)
    ]
    assert bodies[1][1]["document_review"] == "agent_drafts"
