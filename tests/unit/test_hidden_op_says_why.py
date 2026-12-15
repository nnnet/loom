"""An op kept off MCP says why and what to call instead."""

from __future__ import annotations

import asyncio
import re

import pytest

from server.operations.toolsets import _MCP_HIDDEN_OPS
from server.transport import mcp_op
from tests.unit.loom_op_marks import assert_marked_once_outside_parentheses


def _call(op: str, arguments: dict | None = None) -> dict:
    req = {
        "jsonrpc": "2.0",
        "id": 7,
        "method": "tools/call",
        "params": {"name": "loom_op", "arguments": {"op": op, "arguments": arguments or {}}},
    }
    _, resp = mcp_op.route(req, toolset=None, auth=None)
    assert resp is not None
    return resp["result"]


def test_bulk_set_names_memory_set_instead() -> None:
    res = _call("memory.bulk_set", {"items": []})
    body = res["structuredContent"]
    assert res["isError"] is True and body["code"] == "OP_NOT_ON_MCP"
    # named as the default listing names it
    assert "loom_memory_set once per fact" in body["instead"] and "did_you_mean" not in body


def test_a_refusal_names_ops_as_the_callers_listing_does() -> None:
    instead = {
        ts: mcp_op.hidden_refusal("memory.bulk_get", ts)["instead"]
        for ts in ("core", "coding", "readonly")
    }
    assert instead["core"] == (
        "call loom_memory_get per key, or memory.list (via loom_op) with a key prefix"
    )
    assert instead["coding"].startswith("call loom_memory_get per key")
    # readonly lists both reads
    assert (
        instead["readonly"] == "call loom_memory_get per key, or loom_memory_list with a key prefix"
    )


def test_a_readonly_deployment_default_routes_reads_only(monkeypatch) -> None:
    """With no ?toolset=, the deployment's readonly default governs loom_op as it
    governs the listing: a write is refused and the text says reads only."""
    from server.settings import settings

    monkeypatch.setattr(settings, "mcp_toolset", "readonly")
    assert not mcp_op.routes_writes(None)
    assert "Run a Loom read op" in mcp_op.loom_op_description(
        set(), writes=mcp_op.routes_writes(None)
    )
    body = _call("memory.set", {"memory_key": "k", "value": "v"})["structuredContent"]
    assert body["code"] == "UNKNOWN_OP" and "read-only" in body["error"]
    assert mcp_op.hidden_refusal("memory.bulk_set", None)["instead"].startswith(
        "this connection is read-only"
    )
    # a request that names another toolset keeps that toolset's routing
    assert mcp_op.routes_writes("core")
    req = {
        "jsonrpc": "2.0",
        "id": 8,
        "method": "tools/call",
        "params": {"name": "loom_op", "arguments": {"op": "memory.set", "arguments": {}}},
    }
    rewritten, early = mcp_op.route(req, toolset="core", auth=None)
    assert early is None and rewritten["params"]["name"] == "loom_memory_set"


_REPO_OPS = (
    "code.repo.remote_branches",
    "code.repo.add",
    "code.repo.add_branch",
    "code.repo.set_access",
    "code.repo.remove_all",
)


@pytest.mark.parametrize("op", _REPO_OPS)
def test_mcp_neither_adds_a_repository_nor_sets_who_reads_it(op: str) -> None:
    """Adding a repository clones, stores and embeds it, and its access setting decides
    who reads it: neither `loom_op` nor the tool name runs those over MCP."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    res = _call(op, {"org": "acme", "repo": "acme/widgets", "namespace": "code-widgets"})
    body = res["structuredContent"]
    assert res["isError"] is True and body["code"] == "OP_NOT_ON_MCP"
    assert body["error"] == f"{op} exists but is not callable on this MCP connection"
    assert body["instead"].startswith("this needs the user: ask them to do it in the dashboard")
    tool = OPERATIONS_BY_NAME[op].mcp_tool_name
    direct = asyncio.run(mcp_call._resolve_tool(9, tool, None, None, "coding"))
    assert direct["result"]["structuredContent"]["code"] == "OP_NOT_ON_MCP"
    listed = mcp_op.catalog("code repo add branch access remote", limit=500)["ops"]
    assert op not in {row["op"] for row in listed}


def test_the_repository_ops_leave_the_all_listing_and_keep_their_http_route(monkeypatch) -> None:
    """Hidden from MCP alone: `tools/list` under `all`, with the code tools listed, names
    none of them, and each is still served over HTTP."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.settings import settings
    from server.transport import mcp, mcp_primer
    from server.transport.http import build_router

    async def _no_preamble(auth, defaults=None):
        return ""

    monkeypatch.setattr(mcp_primer, "_caller_default_context", _no_preamble)
    monkeypatch.setattr(settings, "mcp_toolset", "all")
    monkeypatch.setattr(settings, "mcp_code_tools", True)
    listed = {d["name"] for d in asyncio.run(mcp._tools_descriptor())}
    assert "loom_code_repo_remove" in listed  # a repository op MCP still serves
    routes = {r.path for r in build_router().routes}
    for name in _REPO_OPS:
        op = OPERATIONS_BY_NAME[name]
        assert op.mcp_tool_name not in listed, name
        assert op.http_path in routes, name


def test_unlock_says_only_the_owner_unlocks() -> None:
    body = _call("memory.unlock")["structuredContent"]
    assert body["code"] == "OP_NOT_ON_MCP" and "only the user" in body["instead"]


@pytest.mark.parametrize(
    ("name", "arguments"),
    [
        ("skill.delete", {}),
        ("skill.decide", {"decision": "publish", "revision": 1, "approved_sha256": "0" * 64}),
    ],
)
def test_mcp_neither_deletes_nor_decides_a_skill_and_names_no_other_route(
    name: str, arguments: dict
) -> None:
    """A session must not remove a team's reviewed text, and one that read a draft must
    not publish it: neither `loom_op` nor the tool name runs `skill.delete` or
    `skill.decide`. The refusal sends the model to the user, who deletes a skill and
    decides on one in the dashboard. It names no other op, and HTTP still serves the op."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call
    from server.transport.http import build_router

    op = OPERATIONS_BY_NAME[name]
    assert op.name in _MCP_HIDDEN_OPS
    res = _call(op.name, {"org": "acme", "namespace": "team", "name": "deploy-notes", **arguments})
    body = res["structuredContent"]
    assert res["isError"] is True and body["code"] == "OP_NOT_ON_MCP"
    assert body["instead"] == mcp_op._NEEDS_THE_USER and op.name not in mcp_op._INSTEAD
    direct = asyncio.run(mcp_call._resolve_tool(9, op.mcp_tool_name, None, None, "all"))
    assert direct["result"]["structuredContent"]["code"] == "OP_NOT_ON_MCP"
    listed = mcp_op.catalog(name.replace(".", " "), limit=500)["ops"]
    assert op.name not in {row["op"] for row in listed}
    assert op.http_path in {r.path for r in build_router().routes}


@pytest.mark.parametrize("name", ["knowledge.draft_decide", "collection.document_rules_set"])
def test_a_persons_review_act_is_refused_over_mcp_and_served_over_http(name: str) -> None:
    """Deciding a document draft and setting a collection's document rules are a
    person's acts: refused by `loom_op` and by the tool name, sent to the user, and
    still served over HTTP."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call
    from server.transport.http import build_router

    op = OPERATIONS_BY_NAME[name]
    res = _call(name, {"org": "acme", "namespace": "col-arch"})
    body = res["structuredContent"]
    assert res["isError"] is True and body["code"] == "OP_NOT_ON_MCP"
    # A draft is decided in the Library; the rules are set in the dashboard.
    where = mcp_op._INSTEAD.get(name, mcp_op._NEEDS_THE_USER)
    assert body["instead"] == where and where.startswith("this needs the user")
    assert ("Library" in where) == (name == "knowledge.draft_decide")
    assert "dashboard" in OPERATIONS_BY_NAME[name].reach
    direct = asyncio.run(mcp_call._resolve_tool(9, op.mcp_tool_name, None, None, "all"))
    assert direct["result"]["structuredContent"]["code"] == "OP_NOT_ON_MCP"
    assert op.http_path in {r.path for r in build_router().routes}


def test_mcp_sends_a_decisions_confirmation_to_the_person() -> None:
    """Confirming a decision is a person's act: `loom_op` and the tool name refuse
    decision.review and name where the person confirms it, and HTTP serves it."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call
    from server.transport.http import build_router

    op = OPERATIONS_BY_NAME["decision.review"]
    res = _call(op.name, {"memory_id": "m_1", "action": "confirm"})
    body = res["structuredContent"]
    assert res["isError"] is True and body["code"] == "OP_NOT_ON_MCP"
    assert body["instead"].startswith("this needs the user")
    assert "where its panel offers Confirm" in body["instead"]
    assert "`loom review show <memory_id>`" in body["instead"]
    direct = asyncio.run(mcp_call._resolve_tool(9, op.mcp_tool_name, None, None, "all"))
    assert direct["result"]["structuredContent"]["code"] == "OP_NOT_ON_MCP"
    assert op.http_path in {r.path for r in build_router().routes}


@pytest.mark.parametrize("name", sorted(mcp_op._INSTEAD))
def test_a_readonly_refusal_says_read_only_only_for_a_write_alternative(name: str) -> None:
    """On readonly, only bulk_set, delete_version and a suite publish (whose alternative
    is a write) get the read-only text; every other refusal keeps its reason."""
    instead = mcp_op.hidden_refusal(name, "readonly")["instead"]
    expected = name in {"memory.bulk_set", "memory.delete_version", "knowledge.suites.publish"}
    assert instead.startswith("this connection is read-only") == expected, (name, instead)


@pytest.mark.parametrize("name", sorted(mcp_op._INSTEAD))
def test_a_readonly_refusal_sends_the_model_only_where_it_can_go(name: str) -> None:
    """On readonly, every op a refusal names is listed there or routed by loom_op
    (scanned on its own, not with the renderer's pattern)."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.mcp_tools import listed_tool_names

    instead = mcp_op.hidden_refusal(name, "readonly")["instead"]
    listed = listed_tool_names("readonly")
    dotted = re.findall(r"\b[a-z_]+(?:\.[a-z_]+){1,2}\b", instead)
    tools = re.findall(r"\bloom_[a-z_]+\b", instead)
    ops = [OPERATIONS_BY_NAME[n] for n in dotted if n in OPERATIONS_BY_NAME]
    ops += [mcp_op.TOOLS_BY_NAME[t] for t in tools if t in mcp_op.TOOLS_BY_NAME]
    for op in ops:
        assert op.mcp_tool_name in listed or mcp_op.reachable(op, "readonly"), (name, op.name)


@pytest.mark.parametrize("toolset", ["core", "coding", "tracker", "readonly"])
def test_a_rendered_refusal_marks_each_op_once_outside_parentheses(toolset: str) -> None:
    for name in sorted(mcp_op._INSTEAD):
        text = mcp_op.hidden_refusal(name, toolset)["instead"]
        assert_marked_once_outside_parentheses(text, (toolset, name))


def test_a_readonly_refusal_keeps_its_reason() -> None:
    instead = {
        name: mcp_op.hidden_refusal(name, "readonly")["instead"]
        for name in (
            "memory.unlock",
            "code.coverage.watch",
            "ui.vitals",
            "memory.extraction_status",
        )
    }
    assert "only the user can unlock" in instead["memory.unlock"]
    assert instead["code.coverage.watch"].endswith("call code.index_status (via loom_op)")
    assert instead["ui.vitals"].endswith("nothing to call")
    assert instead["memory.extraction_status"].startswith(
        "call memory.extraction_status_mine (via loom_op) with the queue_id"
    )


def test_every_hidden_op_gets_a_reason_and_an_unknown_op_keeps_the_old_refusal() -> None:
    from server.operations.registry import ALL_OPERATIONS

    names = {op.name for op in ALL_OPERATIONS}
    for name in sorted(_MCP_HIDDEN_OPS & names):
        body = mcp_op.hidden_refusal(name, None)
        assert body and body["instead"], name
    assert mcp_op.hidden_refusal("memory.nope", None) is None
    assert _call("memory.nope")["structuredContent"]["code"] == "UNKNOWN_OP"


def test_every_named_alternative_is_a_hidden_op() -> None:
    assert set(mcp_op._INSTEAD) <= _MCP_HIDDEN_OPS


def test_apply_says_it_never_creates_a_memory() -> None:
    from server.transport.mcp_descriptions import TOOL_DESCRIPTIONS

    assert "never creates one" in TOOL_DESCRIPTIONS["memory.apply"]


def test_a_direct_call_to_a_hidden_tool_names_ops_for_its_toolset() -> None:
    """tools/call of a hidden tool by name refuses with the same rendered text."""
    from server.transport import mcp_call

    resp = asyncio.run(mcp_call._resolve_tool(9, "loom_memory_bulk_get", None, None, "coding"))
    body = resp["result"]["structuredContent"]
    assert body["code"] == "OP_NOT_ON_MCP" and body["tool"] == "loom_memory_bulk_get"
    assert body["instead"] == mcp_op.hidden_refusal("memory.bulk_get", "coding")["instead"]
    assert body["instead"].startswith("call loom_memory_get per key")


@pytest.mark.parametrize("name", ["code.repo_group.set", "code.repo_group.delete"])
def test_a_group_edit_names_the_page_the_cli_and_the_list(name: str) -> None:
    """A group edit changes what every reader of its members searches: a maintainer
    makes it on the Repositories page or with `loom repo-group`, and the session may
    still list the groups."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.http import build_router

    body = _call(name, {"org": "acme", "repo_group": "checkout"})["structuredContent"]
    assert body["code"] == "OP_NOT_ON_MCP"
    assert body["instead"] == (
        "a maintainer of every member edits repository groups on the Repositories page or "
        "with loom repo-group set; list them with code.repo_group.list (via loom_op)"
    )
    assert "code.repo_group.list" not in _MCP_HIDDEN_OPS
    assert OPERATIONS_BY_NAME[name].http_path in {r.path for r in build_router().routes}


def _source_call(
    monkeypatch: pytest.MonkeyPatch, op_name: str, arguments: dict, *, loom_op: bool = False
) -> tuple[dict, list]:
    """One MCP call of a real source op, as an admitted writer, its handler replaced by
    one that records the input it reached; the call's result and what reached it."""
    import dataclasses

    import server.transport.mcp_call as mcp_call
    from server.core.errors import NotFoundError
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import gates
    from tests.unit.mcp_probe import serve_probe

    tokens = serve_probe(monkeypatch)["tokens"]
    reached: list = []

    async def handler(inp: object) -> None:
        reached.append(inp)
        raise NotFoundError("the handler ran")

    async def authorize(*_a: object, **_k: object) -> None:
        return None

    monkeypatch.setattr(gates, "authorize", authorize)
    op = OPERATIONS_BY_NAME[op_name]
    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME, op.mcp_tool_name, dataclasses.replace(op, handler=handler)
    )
    body = {"org": "acme", "namespace": "team", **arguments}
    params = {"name": op.mcp_tool_name, "arguments": body}
    if loom_op:
        req = {
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": {"name": "loom_op", "arguments": {"op": op_name, "arguments": body}},
        }
        rewritten, early = mcp_op.route(req, toolset=None, auth=tokens["alice"])
        assert early is None
        params = rewritten["params"]
    out = asyncio.run(mcp_call._call_tool(1, params, auth=tokens["alice"]))
    return out["result"], reached


_SOURCE_ADD = {
    "name": "eng",
    "kind": "slack",
    "links": ["https://acme.slack.com/archives/C0123ABCD"],
}


@pytest.mark.parametrize("loom_op", [False, True])
def test_an_attestation_only_a_person_gives_is_refused_on_mcp(
    monkeypatch: pytest.MonkeyPatch, loom_op: bool
) -> None:
    res, reached = _source_call(
        monkeypatch,
        "knowledge.source.add",
        {**_SOURCE_ADD, "credential": "xoxb-x", "members_notified": True},
        loom_op=loom_op,
    )
    body = res["structuredContent"]
    assert res["isError"] is True and body["code"] == "OP_NOT_ON_MCP"
    assert body["fields"] == ["members_notified"] and "--members-notified" in body["instead"]
    assert "Don't look for another route" in body["instead"] and reached == []


@pytest.mark.parametrize(
    "extra", [{"members_notified": True, "dry_run": True}, {"members_notified": False}]
)
def test_a_dry_run_or_an_add_without_the_attestation_reaches_the_handler(
    monkeypatch: pytest.MonkeyPatch, extra: dict
) -> None:
    res, reached = _source_call(
        monkeypatch, "knowledge.source.add", {**_SOURCE_ADD, "credential": "xoxb-x", **extra}
    )
    assert len(reached) == 1 and res["structuredContent"]["code"] == "RESOURCE_NOT_FOUND"


@pytest.mark.parametrize(
    ("arguments", "refused"),
    [
        ({"members_notified": True, "add_links": [_SOURCE_ADD["links"][0]]}, True),
        ({"members_notified": True}, True),
        ({"remove_items": [{"type": "channel", "id": "C0123ABCD"}]}, False),
        ({"mine_decisions": False}, False),
    ],
)
def test_an_update_with_the_attestation_is_refused_on_mcp_and_the_rest_reach_it(
    monkeypatch: pytest.MonkeyPatch, arguments: dict, refused: bool
) -> None:
    res, reached = _source_call(
        monkeypatch, "knowledge.source.update", {"name": "eng", **arguments}
    )
    code = res["structuredContent"]["code"]
    assert (code, len(reached)) == (("OP_NOT_ON_MCP", 0) if refused else ("RESOURCE_NOT_FOUND", 1))
