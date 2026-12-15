"""How an agent reaches identity: `loom_op` help finds `entity.history` for the words a
user says about names and its row says a namespace admin changes identity in the
dashboard, `entity.decide` is refused and sends the agent to the user, and `blacklist.add`
says it is not how a name leaves the entity graph."""

from __future__ import annotations

import pytest

from server.operations.registry import OPERATIONS_BY_NAME
from server.operations.toolsets import _MCP_HIDDEN_OPS
from server.transport import mcp_op
from server.transport.mcp_descriptions import TOOL_DESCRIPTIONS


@pytest.mark.parametrize(
    "query",
    ["same entity", "alias", "merge names", "split names", "wrong join", "not an entity"],
)
def test_help_finds_entity_history_for_the_words_of_identity(query: str) -> None:
    rows = mcp_op.catalog(query)["ops"]
    assert rows[0]["op"] == "entity.history", [r["op"] for r in rows]
    # Help shows the first sentence alone: it says who changes identity, and where.
    assert "a namespace admin changes identity in the dashboard" in rows[0]["purpose"]


def test_the_history_description_says_identity_is_per_namespace_and_who_decides() -> None:
    text = TOOL_DESCRIPTIONS["entity.history"]
    assert "per namespace" in text and "`identity` block" in text
    assert 'decided_by: "person"' in text and "`members_total`" in text
    assert "Graph view (select the name, then Identity)" in text
    assert "Settings → Structure → Entity identity" in text
    assert len(mcp_op._purpose(OPERATIONS_BY_NAME["entity.history"])) < 140


def test_entity_decide_is_refused_and_sends_the_agent_to_the_user() -> None:
    assert "entity.decide" in _MCP_HIDDEN_OPS
    req = {
        "jsonrpc": "2.0",
        "id": 7,
        "method": "tools/call",
        "params": {
            "name": "loom_op",
            "arguments": {
                "op": "entity.decide",
                "arguments": {"decision": "same", "entity": "billing", "other": "payments"},
            },
        },
    }
    _, resp = mcp_op.route(req, toolset=None, auth=None)
    assert resp is not None
    body = resp["result"]["structuredContent"]
    assert body["code"] == "OP_NOT_ON_MCP"
    # The dashboard places come from the op, as its HTTP role refusal names them.
    pointer = OPERATIONS_BY_NAME["entity.decide"].refused_instead
    assert body["instead"].startswith(f"this needs the user. {pointer}")
    assert "Graph view, select the name, then Identity" in pointer
    assert mcp_op._NO_WORKAROUND in body["instead"]
    listed = mcp_op.catalog("entity decide", limit=500)["ops"]
    assert "entity.decide" not in {row["op"] for row in listed}


def test_blacklist_says_how_a_name_leaves_the_entity_graph() -> None:
    when_not = TOOL_DESCRIPTIONS["blacklist.add"].split("WHEN NOT:")[1].split("\n")[0]
    assert "a namespace admin marks it not an entity in the dashboard (Graph view)" in when_not
    assert "refuses every memory write that contains the pattern" in when_not
