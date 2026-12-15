"""An agent cannot decide who is who, and can read it.

On the live MCP endpoint, an agent on a person's token, admin on the person's namespace,
gets `OP_NOT_ON_MCP` with "this needs the user" from `entity.decide` through `loom_op`,
and the refused call writes nothing; `entity.history` answers through `loom_op` with the
decision the person made over HTTP. A writer is told where a namespace admin decides, over
HTTP and over MCP; a token with no role on the namespace gets the refusal any op answers
it. Skips without LOOM_BASE_URL."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from tests.integration._eventually import eventually
from tests.integration._resources import unique_org

NS = "people"
NAMES = ("billing-svc", "payments-ledger")
POINTER = "A namespace admin decides identity in the dashboard (Graph view, select the name"


class _Person:
    """A person's admin token on `NS` of a fresh org, and a client for the server."""

    def __init__(self, http: httpx.AsyncClient, org: str, token: str) -> None:
        self.http, self.org, self.token = http, org, token

    async def post(self, name: str, **body: Any) -> httpx.Response:
        return await self.http.post(
            f"/v1/{name}",
            json={"org": self.org, "namespace": NS, **body},
            headers={"Authorization": f"Bearer {self.token}"},
        )

    async def op(self, name: str, **body: Any) -> dict[str, Any]:
        r = await self.post(name, **body)
        assert r.status_code == 200, r.text[:400]
        return dict(r.json())

    async def mcp(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        r = await self.http.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            headers={
                "Authorization": f"Bearer {self.token}",
                "Mcp-Session-Id": uuid.uuid4().hex,
                "Accept": "application/json, text/event-stream",
            },
        )
        assert r.status_code == 200, r.text[:400]
        return dict(r.json()["result"])

    async def loom_op(self, op: str, **arguments: Any) -> dict[str, Any]:
        return await self.mcp(
            "tools/call",
            {
                "name": "loom_op",
                "arguments": {"op": op, "arguments": {"namespace": NS, **arguments}},
            },
        )


@pytest.fixture
async def person(control_plane_url: str, mint_test_token: Any) -> AsyncIterator[_Person]:
    org = unique_org("entity-mcp")
    token = mint_test_token(
        org=org,
        namespaces=[NS],
        roles=["admin"],
        subject="ana@loom.test",
        is_service_account=False,
    )
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60.0) as http:
        yield _Person(http, org, token)


async def _person_decides(person: _Person) -> str:
    """The person writes a row naming both names and, over HTTP, records them as one
    entity once the map holds both."""
    await person.op(
        "memory.set",
        agent="assistant",
        memory_key="renamed",
        value="billing-svc was renamed payments-ledger.",
        entities=list(NAMES),
    )

    async def known() -> bool:
        # A dry run that takes unknown names answers which ones the map holds yet.
        preview = await person.op(
            "entity.decide", decision="same", entity=NAMES[0], other=NAMES[1], allow_unknown=True
        )
        return all(preview["known"].values())

    await eventually(known, description="both names in the alias map")
    made = await person.op(
        "entity.decide",
        decision="same",
        entity=NAMES[0],
        other=NAMES[1],
        reason="the service was renamed",
        dry_run=False,
    )
    assert made["applied"], made
    return str(made["decision_id"])


async def test_an_agent_cannot_decide_and_reads_the_history_through_loom_op(
    person: _Person,
) -> None:
    """Fails when an admin's agent reaches `entity.decide` over MCP, by name or through
    `loom_op`, or cannot read `entity.history` there."""
    decided = await _person_decides(person)

    listed = await person.mcp("tools/list", {})
    assert "loom_entity_decide" not in {t["name"] for t in listed["tools"]}, listed["tools"]

    # A revoke the handler would write if MCP passed it on.
    refused = await person.loom_op(
        "entity.decide",
        decision="revoke",
        decision_id=decided,
        reason="the agent undoes it",
        dry_run=False,
    )
    assert refused.get("isError") is True, refused
    body = refused["structuredContent"]
    assert body["code"] == "OP_NOT_ON_MCP", body
    assert body["instead"].startswith("this needs the user"), body

    read = await person.loom_op("entity.history", entity=NAMES[0])
    assert read.get("isError") is not True, read
    history = read["structuredContent"]
    # The person's decision, still in force: the refused call wrote nothing.
    assert [(d["decision_id"], d["actor"], d.get("revoked_at")) for d in history["decisions"]] == [
        (decided, "human:ana@loom.test", None)
    ]
    assert history["entity"]["display_name"] == NAMES[1]


async def test_a_writer_is_told_where_a_namespace_admin_decides_on_both_transports(
    control_plane_url: str, mint_test_token: Any
) -> None:
    """Fails when the 403 a writer gets from `entity.decide` over HTTP, or its refusal over
    MCP, does not name where a namespace admin decides identity, or when a token with no
    role on the namespace is told more than any op tells it."""
    org = unique_org("entity-refusal")

    def token(subject: str, namespace: str) -> str:
        return str(
            mint_test_token(
                org=org,
                namespaces=[namespace],
                roles=["writer"],
                subject=subject,
                is_service_account=False,
            )
        )

    decide = {"decision": "not_entity", "entity": NAMES[0]}
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60.0) as http:
        writer = _Person(http, org, token("wren@loom.test", NS))
        refused = await writer.post("entity.decide", **decide)
        assert refused.status_code == 403, refused.text[:400]
        detail = refused.json()["detail"]
        assert detail["code"] == "AUTH_INSUFFICIENT" and POINTER in detail["message"], detail

        over_mcp = await writer.loom_op("entity.decide", **decide)
        assert over_mcp.get("isError") is True, over_mcp
        body = over_mcp["structuredContent"]
        assert body["code"] == "OP_NOT_ON_MCP" and POINTER in body["instead"], body

        stranger = _Person(http, org, token("sam@loom.test", "elsewhere"))
        kept_out = await stranger.post("entity.decide", **decide)
        assert kept_out.status_code == 403, kept_out.text[:400]
        said = kept_out.json()["detail"]
        assert said["code"] == "AUTH_INSUFFICIENT" and "Entity identity" not in said["message"]
        # The words any op's refusal gives a caller kept out of the namespace.
        write = await stranger.post("memory.set", agent="a", memory_key="k", value="v")
        assert write.status_code == 403, write.text[:400]
        assert said["message"] == write.json()["detail"]["message"]
