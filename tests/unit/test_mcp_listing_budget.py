"""The tools/list budget: the default profile carries no
outputSchema, the full inputSchema survives, no listed description points a
model at a tool it cannot call, one revision policy, and the listing stays
under a measured token ceiling (chars/4)."""

from __future__ import annotations

import asyncio
import json
import re
from types import SimpleNamespace

import pytest

from server.code.domain.bundle import MCP_EFFECTIVE_MAX, MCP_MAX
from server.code.domain.scope import reset_code_scope, set_code_scope
from server.operations.registry import ALL_OPERATIONS
from server.operations.toolsets import (
    _MCP_ATOMIC_OPS,
    _MCP_CODE_CORE_OPS,
    _MCP_CODING_OPS,
    _MCP_CORE_OPS,
    _MCP_HIDDEN_OPS,
)
from server.settings import settings
from server.transport import mcp_op
from server.transport import mcp_tools as mt
from server.transport.mcp_descriptions import (
    ASSISTANT_TOOL_DESCRIPTIONS,
    ATOMIC_TOOL_DESCRIPTIONS,
    CODING_TOOL_DESCRIPTIONS,
    OP_POINTERS,
    REVISION_POLICY,
    TOOL_DESCRIPTIONS,
    revision_policy,
)
from server.transport.mcp_op import reachable
from server.transport.mcp_schemas import (
    DEFAULT_SCHEMA_PROFILE,
    SCHEMA_PROFILES,
    apply_schema_profile,
    collapse_nullable,
)
from tests.unit.loom_op_marks import assert_marked_once_outside_parentheses, marked

OPS = {op.name: op for op in ALL_OPERATIONS}
TOOL_TO_OP = {op.mcp_tool_name: op.name for op in ALL_OPERATIONS}


def _listing(toolset: str, code: bool, profile: str | None = None) -> list[dict]:
    monkey = pytest.MonkeyPatch()
    monkey.setattr(settings, "mcp_toolset", toolset)
    monkey.setattr(settings, "mcp_code_tools", code)
    monkey.setattr(settings, "mcp_schema_profile", DEFAULT_SCHEMA_PROFILE)
    try:
        return asyncio.run(mt._tools_descriptor(schema_profile=profile))
    finally:
        monkey.undo()


def _tok(obj) -> int:
    return len(json.dumps(obj, separators=(",", ":"))) // 4


# ---------------------------------------------------------------- profiles


def test_default_profile_is_standard_and_drops_output_schema_only():
    assert DEFAULT_SCHEMA_PROFILE == "standard" and settings.mcp_schema_profile == "standard"
    assert SCHEMA_PROFILES == ("standard", "full", "compact")
    standard = _listing("core", True)
    full = _listing("core", True, "full")
    assert [t["name"] for t in standard] == [t["name"] for t in full]
    assert not any("outputSchema" in t for t in standard)
    assert all("outputSchema" in t for t in full), "?schema_profile=full keeps the old shape"
    for s, f in zip(standard, full, strict=True):
        # everything but outputSchema is byte-identical: full inputSchema, prose, annotations
        assert s == {k: v for k, v in f.items() if k != "outputSchema"}
    assert apply_schema_profile(full, "bogus") == standard, "an unknown profile is the default"


def test_collapse_nullable_folds_optional_and_inert_defaults_only():
    schema = {
        "type": "object",
        "properties": {
            "limit": {
                "anyOf": [{"type": ["integer", "string"], "minimum": 1}, {"type": "null"}],
                "default": None,
                "description": "Cap.",
            },
            "run_id": {"type": "string", "default": "-"},
            "namespace": {"type": "string", "default": ""},
            "dry_run": {"type": "boolean", "default": True},
            "min_fan_in": {"type": "integer", "default": 0},
            "mode": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
            "target": {"anyOf": [{"$ref": "#/$defs/T"}, {"type": "null"}], "default": None},
            "meta": {"type": "object", "additionalProperties": True},
            "args": {"type": "object", "additionalProperties": False},
            "fresh": {"type": "boolean", "default": False},
        },
    }
    out = collapse_nullable(schema)["properties"]
    assert out["limit"] == {"type": ["integer", "string"], "minimum": 1, "description": "Cap."}
    assert out["run_id"] == {"type": "string"} and out["namespace"] == {"type": "string"}
    assert out["dry_run"] == {"type": "boolean", "default": True}, "informative defaults stay"
    assert out["min_fan_in"] == {"type": "integer", "default": 0}
    assert out["mode"] == {"anyOf": [{"type": "string"}, {"type": "integer"}]}, "a real union stays"
    assert out["target"] == {"$ref": "#/$defs/T"}
    assert out["meta"] == {"type": "object"}, (
        "additionalProperties: true is the JSON-Schema default"
    )
    assert out["args"] == {"type": "object", "additionalProperties": False}
    assert out["fresh"] == {"type": "boolean"}, "an unset flag is off"


def test_input_schema_keeps_every_argument_and_field_description():
    """Full inputSchema: the argument tree and its prose are what the compact
    profile cuts and the standard profile keeps."""
    by = {t["name"]: t for t in _listing("core", True)}
    save = by["loom_memory_set"]["inputSchema"]
    assert {"memory_key", "value", "citations", "ttl_seconds"} <= set(save["properties"])
    assert "$defs" in save and "Citation" in save["$defs"]
    assert by["loom_search"]["inputSchema"]["properties"]["page"].get("description")
    full = {t["name"]: t for t in _listing("core", True, "full")}
    n_field_desc = lambda t: json.dumps(t["inputSchema"]).count('"description"')  # noqa: E731
    assert all(n_field_desc(by[n]) == n_field_desc(full[n]) for n in by), "no field prose is cut"

    # pydantic's title metadata is gone; a FIELD named title (task.create)
    # is an argument and stays
    def _title_metadata(node, in_props=False):
        if isinstance(node, dict):
            return any(
                (k == "title" and not in_props and isinstance(v, str))
                or _title_metadata(v, k == "properties")
                for k, v in node.items()
            )
        return isinstance(node, list) and any(_title_metadata(v) for v in node)

    assert not any(_title_metadata(t["inputSchema"]) for t in by.values())
    tasks = {t["name"]: t for t in _listing("tasks", False)}
    assert "title" in tasks["loom_task_create"]["inputSchema"]["properties"]
    # the input model's class docstring is not an argument: gone where a curated description exists
    assert "description" not in by["loom_memory_update"]["inputSchema"]


@pytest.mark.parametrize("profile", SCHEMA_PROFILES)
def test_code_read_line_pair_schema_enforces_line_bounds(profile):
    tool = next(t for t in _listing("coding", False, profile) if t["name"] == "loom_code_read")
    schema = tool["inputSchema"]
    properties = schema["properties"]
    batch = next(
        choice for choice in properties["ranges"]["anyOf"] if choice["items"].get("type") == "array"
    )
    pair = batch["items"]
    assert batch["maxItems"] == 32
    assert (pair["minItems"], pair["maxItems"]) == (2, 2)
    assert pair["items"] == {"type": "integer", "minimum": 1, "exclusiveMaximum": 2**32}
    assert properties["start_line"]["type"] == ["integer", "string"]
    assert schema["$defs"]["CodeReadRangeInput"]["properties"]["start_line"]["type"] == [
        "integer",
        "string",
    ]


@pytest.mark.parametrize("profile", [*SCHEMA_PROFILES, "plugin", "plugin-code"])
def test_code_read_describes_its_directory_bundle_on_every_profile(profile):
    """The compact and plugin profiles keep a description's first paragraph and each
    field's first sentence: the bundle, its budget over MCP and the count are in both."""
    tool = next(t for t in _listing("coding", False, profile) if t["name"] == "loom_code_read")
    assert tool["description"] == " ".join(TOOL_DESCRIPTIONS["code.read"].split())
    for name in ("path:start-end", "`prefix`", "one bundle", "`token_budget`", "`count_only`"):
        assert name in tool["description"], (profile, name)
    properties = tool["inputSchema"]["properties"]
    assert "one bundle" in properties["prefix"]["description"]
    assert f"over MCP at most {MCP_MAX}" in properties["token_budget"]["description"]
    assert f"never over {MCP_EFFECTIVE_MAX}" in properties["token_budget"]["description"]
    assert "child directory" in properties["count_only"]["description"]


# ---------------------------------------------------------------- reference lint

_OP_REF = re.compile(rf"\b{mcp_op.OP_MENTION}\b")
_TOOL_REF = re.compile(r"\bloom_[a-z_]+\b")


def _op_refs(text: str) -> set[str]:
    refs = {r for r in _OP_REF.findall(text) if r in OPS}
    refs |= {TOOL_TO_OP[r] for r in _TOOL_REF.findall(text) if r in TOOL_TO_OP}
    return refs


_TOOLSETS = [
    ("core", False),
    ("core", True),
    ("coding", False),
    ("atomic", False),
    ("tasks", False),
    ("tracker", False),
    ("readonly", False),
    ("assistant", False),
    ("all", False),
    ("all", True),
    ("coding+tracker", False),
]


@pytest.mark.parametrize(("toolset", "code"), _TOOLSETS)
def test_no_listed_text_names_a_hidden_op(toolset: str, code: bool):
    """A hidden op is refused by tools/call — naming it as a fallback sends
    the model down a dead path. `assistant` lists one hidden search, memory.search."""
    tools = _listing(toolset, code, "full")  # full: output schemas too
    listed = {TOOL_TO_OP.get(t["name"], t["name"]) for t in tools}
    for t in tools:
        for text in _texts(t):
            hidden = sorted((_op_refs(text) & _MCP_HIDDEN_OPS) - listed)
            assert not hidden, f"{toolset}: {t['name']} names hidden {hidden}"


# Every text a listing renders from, as written in the source.
_SOURCE_TEXTS = (
    TOOL_DESCRIPTIONS,
    ATOMIC_TOOL_DESCRIPTIONS,
    CODING_TOOL_DESCRIPTIONS,
    ASSISTANT_TOOL_DESCRIPTIONS,
    mcp_op._INSTEAD,
)


def _texts(tool: dict) -> list[str]:
    """What a client reads of a tool: its description and every schema description."""
    out = [tool["description"]]

    def walk(node) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "description" and isinstance(value, str):
                    out.append(value)
                else:
                    walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(tool["inputSchema"])
    walk(tool.get("outputSchema", {}))
    return out


@pytest.mark.parametrize(("toolset", "code"), _TOOLSETS)
def test_a_listed_op_is_named_by_its_tool(toolset: str, code: bool):
    """A client calls the tool name it was listed; a dotted op name for a listed
    tool reads as a different tool. loom_op's own text is about dotted names."""
    tools = _listing(toolset, code, "full")  # full: output schemas too
    listed = {TOOL_TO_OP[t["name"]] for t in tools if t["name"] in TOOL_TO_OP}
    for t in tools:
        if t["name"] == "loom_op":
            continue
        for text in _texts(t):
            dotted = {r for r in _OP_REF.findall(text) if r in listed}
            assert not dotted, f"{toolset}: {t['name']} names listed tools by op name {dotted}"


@pytest.mark.parametrize("profile", [None, "compact", "full"])
@pytest.mark.parametrize(("toolset", "code"), _TOOLSETS)
def test_an_unlisted_op_loom_op_routes_is_marked_via_loom_op(
    toolset: str, code: bool, profile: str | None
):
    """An op the listing does not carry is named by its dotted name, the one
    loom_op takes, and when loom_op routes it a mention says "(via loom_op)"
    (the renderer marks the first; test_naming_marks_only_what_loom_op_routes).
    compact cuts after rendering and must not cut between a mention and its mark."""
    tools = _listing(toolset, code, profile)
    names = {t["name"] for t in tools}
    listed = {TOOL_TO_OP.get(n, n) for n in names}
    for t in tools:
        if t["name"] == "loom_op":
            continue
        for text in _texts(t):
            for op in _op_refs(text) - listed:
                tool = re.escape(OPS[op].mcp_tool_name)
                assert not re.search(rf"\b{tool}\b", text), f"{toolset}: {t['name']} lists {op}"
                if "loom_op" in names and reachable(OPS[op], toolset):
                    # the trail the renderer writes the marker after: a backtick, a possessive
                    assert marked(op).search(text), (
                        f"{toolset}: {t['name']} names unlisted {op} without saying how to reach it"
                    )


def test_loom_search_names_the_document_search_and_the_line_grep():
    """`loom_search` passes a document search no date, folder, format, block type or
    every-tag filter, so its text names the op that takes them and the op that matches
    lines, each as the listing reaches it. A compact text is the first paragraph. Fails
    when the text drops either op or a filter, or names an op as its listing cannot
    call it."""

    def text(toolset: str, profile: str | None = None) -> str:
        tools = _listing(toolset, False, profile)
        return next(t["description"] for t in tools if t["name"] == "loom_search")

    core = text("core")
    assert "knowledge.search (via loom_op)" in core and "knowledge.grep (via loom_op)" in core
    for word in ("date", "folder", "format", "block type", "tag"):
        assert word in core.rsplit("\n\n", 1)[1], word
    listed = text("all")  # it lists the document search and leaves the line grep to loom_op
    assert "loom_knowledge_search" in listed and "knowledge.search" not in listed
    assert "knowledge.grep (via loom_op)" in listed
    compact = text("coding", "compact")
    assert "knowledge" in compact  # the store, in the first paragraph
    assert not _op_refs(compact) & {"knowledge.search", "knowledge.grep"}


def test_a_listing_of_code_tools_alone_names_no_op_it_leaves_out():
    """A listing of the code tools alone, the plugin's code mode or a compact `coding`
    listing bound to a repository, carries no `loom_op`: its texts name only the tools it
    lists, and a clause pointing at another op (`OP_POINTERS`) is left out."""
    scope = set_code_scope("acme/code-repo")
    try:
        bound = _listing("coding", False, "compact")
    finally:
        reset_code_scope(scope)
    for tools in (bound, _listing("coding", False, "plugin-code")):
        names = {t["name"] for t in tools}
        assert "loom_op" not in names and "loom_code_callers" in names
        listed = {TOOL_TO_OP[n] for n in names}
        for t in tools:
            for text in _texts(t):
                assert _op_refs(text) <= listed, (t["name"], _op_refs(text) - listed)
    for op, pointers in OP_POINTERS.items():
        for target, clause in pointers:
            assert target in OPS, (op, target)
            assert any(clause in texts.get(op, "") for texts in _SOURCE_TEXTS), (op, target)


def test_the_assistant_listing_names_only_its_own_tools():
    """With no loom_op to reach the rest, a text may name only tools the listing carries,
    the synthetic ones included."""
    tools = _listing("assistant", False)
    names = {t["name"] for t in tools}
    listed = {TOOL_TO_OP.get(n, n) for n in names}
    assert "loom_op" not in names
    for t in tools:
        for text in _texts(t):
            unlisted = _op_refs(text) - listed
            assert not unlisted, f"assistant: {t['name']} names {sorted(unlisted)}"
            synthetic = set(re.findall(r"\bloom_[a-z_]+\b", text)) & (
                mt.SYNTHETIC_TOOL_NAMES - names
            )
            assert not synthetic, f"assistant: {t['name']} names {sorted(synthetic)}"


def test_no_source_text_puts_an_op_inside_a_longer_code_span():
    """The "(via loom_op)" marker would land inside the span."""
    for texts in _SOURCE_TEXTS:
        for name, text in texts.items():
            for span in re.findall(r"`([^`]+)`", text):
                ops = [m for m in re.findall(mcp_op.OP_MENTION, span) if m in OPS]
                assert not ops or span.strip() in ops, f"{name}: `{span}`"


def test_no_source_text_writes_an_op_as_a_call():
    """`op(args)` would put the "(via loom_op)" marker between the name and `(`."""
    for texts in _SOURCE_TEXTS:
        for name, text in texts.items():
            calls = [m for m in re.findall(rf"\b({mcp_op.OP_MENTION})\(", text) if m in OPS]
            assert not calls, f"{name}: {calls}"


def test_naming_marks_only_what_loom_op_routes():
    listed = {"loom_op", "loom_memory_set"}
    text = "Save with memory.set; tidy with `memory.apply`, then memory.apply again."
    assert mcp_op.name_ops_for_listing(text, listed, writes=True) == (
        "Save with loom_memory_set; tidy with `memory.apply` (via loom_op), "
        "then memory.apply again."
    )
    # loom_op routing reads only (writes=False) leaves a write unmarked; a hidden op stays
    assert mcp_op.name_ops_for_listing("memory.apply", listed, writes=False) == "memory.apply"
    assert mcp_op.name_ops_for_listing("loom_memory_apply", listed, writes=False) == "memory.apply"
    assert mcp_op.name_ops_for_listing("memory.bulk_set", listed, writes=True) == "memory.bulk_set"
    # without loom_op on the listing nothing is marked
    assert (
        mcp_op.name_ops_for_listing("memory.apply", {"loom_memory_set"}, writes=True)
        == "memory.apply"
    )
    assert mcp_op.name_ops_for_listing("loom_memory_apply", listed, writes=True) == (
        "memory.apply (via loom_op)"
    )
    # joined text: a quoted value keeps what it spells; the first real mention keeps the mark
    joined = "x `memory.apply` (via loom_op). one key, 'memory.apply (via loom_op)', and memory.apply (via loom_op)"
    assert mcp_op.keep_first_marks(joined) == (
        "x `memory.apply` (via loom_op). one key, 'memory.apply (via loom_op)', and memory.apply"
    )
    # a dotted name that is no op, such as a response field path, stays
    assert (
        mcp_op.name_ops_for_listing("`memory.next_page`", listed, writes=True)
        == "`memory.next_page`"
    )
    # a quoted value or a path is not a reference; a possessive is
    assert mcp_op.name_ops_for_listing("('memory.delete', 'memory.*')", listed, writes=True) == (
        "('memory.delete', 'memory.*')"
    )
    assert mcp_op.name_ops_for_listing("/v1/memory.set", listed, writes=True) == "/v1/memory.set"
    assert mcp_op.name_ops_for_listing("memory.set's text", listed, writes=True) == (
        "loom_memory_set's text"
    )
    # an unlisted op's marker goes after its possessive
    assert mcp_op.name_ops_for_listing("memory.apply's limit", listed, writes=True) == (
        "memory.apply's (via loom_op) limit"
    )
    # a possessive after a code span is no opening quote: what follows is still prose
    assert mcp_op.name_ops_for_listing(
        "`memory.apply`'s limit; memory.delete takes one key; other writers' rows",
        listed,
        writes=True,
    ) == (
        "`memory.apply`'s (via loom_op) limit; memory.delete (via loom_op) takes one key; "
        "other writers' rows"
    )
    # a citation tag is not an op mention
    assert mcp_op.name_ops_for_listing("[knowledge.query#1]", listed, writes=True) == (
        "[knowledge.query#1]"
    )
    # a field path under a listed op is not an op mention and stays whole
    assert (
        mcp_op.name_ops_for_listing("`memory.set.value`", listed, writes=True)
        == "`memory.set.value`"
    )


@pytest.mark.parametrize("profile", [None, "compact", "full"])
@pytest.mark.parametrize(("toolset", "code"), _TOOLSETS)
def test_no_rendered_text_splits_a_call_or_a_code_span(
    toolset: str, code: bool, profile: str | None
):
    """Field and model texts render too: a marker before `(` or inside backticks
    means a source wrote an op as a call or inside a longer code span."""
    for t in _listing(toolset, code, profile):
        for text in _texts(t):
            assert "(via loom_op)(" not in text, (toolset, t["name"], text)
            assert "(via loom_op) (via loom_op)" not in text, (toolset, t["name"], text)
            assert_marked_once_outside_parentheses(text, (toolset, t["name"]))
            inside_spans = text.split("`")[1::2]
            assert not any("(via loom_op)" in span for span in inside_spans), (toolset, t["name"])


def test_a_listing_build_leaves_the_source_texts_as_written():
    """Rendering works on copies: a second build matches the first, and the
    source texts keep op names and carry no hand-written marker."""
    assert _listing("core", True) == _listing("core", True)
    assert "memory.update" in TOOL_DESCRIPTIONS["memory.set"]
    for texts in _SOURCE_TEXTS:
        for name, text in texts.items():
            assert "(via loom_op)" not in text, f"{name}: the listing adds the marker"


@pytest.mark.parametrize(("toolset", "code"), _TOOLSETS)
def test_listed_tool_names_is_what_the_listing_shows(toolset: str, code: bool, monkeypatch):
    """A refusal names ops by listed_tool_names; it must be the listing's own set,
    on a connection bound to a repository too."""
    listing = {t["name"] for t in _listing(toolset, code)}
    monkeypatch.setattr(settings, "mcp_toolset", toolset)
    monkeypatch.setattr(settings, "mcp_code_tools", code)
    assert mt.listed_tool_names(None) == listing
    bound = set_code_scope("acme/code-repo")
    try:
        for profile in (None, *SCHEMA_PROFILES):
            shown = {t["name"] for t in _listing(toolset, code, profile)}
            assert mt.listed_tool_names(None, profile) == shown
            # only a `coding` connection whose URL asks for the compact profile
            # narrows the listing to the code tools
            assert shown <= listing
            assert (shown == listing) != (toolset == "coding" and profile == "compact")
    finally:
        reset_code_scope(bound)


@pytest.mark.parametrize("toolset", ["core", "all", "readonly"])
def test_compact_loom_op_keeps_discovery_and_the_call(toolset: str):
    """compact keeps a description's first sentence; loom_op's must hold help and a call."""
    tools = {t["name"]: t for t in _listing(toolset, True, "compact")}
    text = tools["loom_op"]["description"]
    assert '"op": "help"' in text and '"op": "memory.related"' in text
    assert ("Run a Loom read op" in text) == (toolset == "readonly")


def test_the_compact_profile_keeps_the_tool_names():
    """compact cuts each description to its first lines; what stays is rendered text."""
    tools = _listing("core", True, "compact")
    listed = {TOOL_TO_OP[t["name"]] for t in tools if t["name"] in TOOL_TO_OP}
    for t in tools:
        if t["name"] != "loom_op":
            assert not {r for r in _OP_REF.findall(t["description"]) if r in listed}, t["name"]


def test_compact_coding_grep_advertises_full_definitions_and_batch_scope():
    compact = {t["name"]: t for t in _listing("coding", True, "compact")}
    description = compact["loom_code_grep"]["description"]
    assert "Keep default bodies for edits" in description
    assert "Batch exact code and test literals with path_globs" in description
    assert "mode=files for paths only" in description
    assert "regex=true for RE2" in description
    assert "For excerpts" in description
    assert "`include_body: false`" in description and "`context_lines`" in description

    full = {t["name"]: t for t in _listing("coding", True, "full")}
    full_description = full["loom_code_grep"]["description"]
    assert "Scope with `path_prefix` or `path_globs`" in full_description
    assert "For locations, set `include_body: false`, `context_lines: 0`" in full_description
    assert "loom_code_edit_context for a known definition" in full_description


@pytest.mark.parametrize("toolset", ["core", "all", "readonly"])
def test_compact_grep_retains_batch_scope_and_locations(toolset: str):
    tools = {t["name"]: t for t in _listing(toolset, True, "compact")}
    description = tools["loom_code_grep"]["description"]
    assert "Path filters scope the batch" in description
    assert "`context_lines: 0` for locations" in description


def test_compact_coding_grep_advertises_common_args_and_help_lists_the_rest():
    def props(profile):
        tool = next(t for t in _listing("coding", True, profile) if t["name"] == "loom_code_grep")
        return set(tool["inputSchema"]["properties"])

    advanced = {
        "related_on_miss",
        "related_on_prefix",
        "include_dependencies",
        "neighbours",
        "neighbour_k",
        "deadline_ms",
    }
    assert advanced <= props("standard") and advanced <= props("full")
    compact = props("compact")
    assert not compact & advanced
    assert {
        "pattern",
        "path_prefix",
        "path_globs",
        "regex",
        "mode",
        "cursor",
        "include_body",
        "context_lines",
    } <= compact
    help_row = next(
        op for op in mcp_op.catalog("code.grep", toolset="coding")["ops"] if op["op"] == "code.grep"
    )
    assert advanced <= set(help_row["optional"])


@pytest.mark.parametrize(
    ("profile", "listed"),
    [
        ("standard", True),
        ("full", True),
        ("compact", False),
        ("plugin", False),
        ("plugin-code", False),
    ],
)
def test_only_the_full_size_listings_advertise_repo_group_on_callers_and_impact(
    profile: str, listed: bool
):
    """A compact or plugin listing leaves `repo_group` out of code.callers and code.impact,
    which take it all the same; the coding listing shows it."""
    tools = {t["name"]: t for t in _listing("coding", False, profile)}
    for op in ("code.callers", "code.impact"):
        schema = tools[OPS[op].mcp_tool_name]["inputSchema"]
        assert ("repo_group" in schema["properties"]) is listed, (profile, op)
        assert "repo_group" in OPS[op].input_model.model_fields


@pytest.mark.parametrize("toolset", ["all", "readonly"])
def test_code_coverage_names_each_tier_and_the_languages_searched_only_as_text(toolset: str):
    """The listings that carry code.coverage describe what it answers, and `loom_op`'s
    catalog gives it a purpose."""
    tool = next(t for t in _listing(toolset, True) if t["name"] == "loom_code_coverage")
    text = tool["description"]
    for name in ("`compiler`", "`fast`", "`text_search_only`", "`text_languages`", "`next_step`"):
        assert name in text, (toolset, name)
    assert 'A name ending in "(not re-read yet)"' in text
    assert "loom_code_search and loom_code_grep find them" in text
    assert mcp_op._purpose(OPS["code.coverage"]) == (
        "What the index holds per language and how far it reads each: a language's `tier` "
        "is `compiler`, `fast` or `text_search_only`."
    )


@pytest.mark.parametrize("toolset", ["coding", "coding+tracker"])
def test_search_grep_and_symbol_say_where_repo_group_names_come_from(toolset: str):
    """A `repo_group` value names a group code.repo_group.list lists. That op is in no
    curated roster, so the clause names it with loom_op's marker."""
    tools = {t["name"]: t for t in _listing(toolset, False)}
    for op in ("code.search", "code.grep", "code.symbol"):
        text = tools[OPS[op].mcp_tool_name]["description"]
        assert "a `repo_group` from code.repo_group.list (via loom_op)" in text, (toolset, op)


def test_rename_plan_opens_with_what_it_returns_and_coding_impact_points_to_it():
    """code.rename_plan's text opens with what it returns, and the coding text of
    code.impact sends a rename to it: a trim to fit the listing ceilings keeps both."""
    assert TOOL_DESCRIPTIONS["code.rename_plan"].startswith(
        "Rename a symbol: a git-apply diff of every reference the index binds, plus what it"
        " could not bind."
    )
    tools = {t["name"]: t for t in _listing("coding", False)}
    impact = tools[OPS["code.impact"].mcp_tool_name]["description"]
    assert f"For a rename, call {OPS['code.rename_plan'].mcp_tool_name}." in impact


def test_compact_coding_grep_context_bounds_apply_to_the_advertised_type():
    def radius(profile):
        tool = next(t for t in _listing("coding", True, profile) if t["name"] == "loom_code_grep")
        return tool["inputSchema"]["properties"]["context_lines"]

    compact = radius("compact")
    assert compact["type"] == "integer"
    assert (compact["minimum"], compact["maximum"], compact["default"]) == (0, 20, 0)
    assert radius("standard") == radius("full") == {**compact, "type": ["integer", "string"]}


# ---------------------------------------------------------------- one revision policy


def test_run_begin_names_writes_for_run_id_in_every_tier():
    """A body run_id on a read filters to the run's rows, so no tier tells an agent to
    pass it on every memory call."""
    for text in (TOOL_DESCRIPTIONS["run.begin"], ATOMIC_TOOL_DESCRIPTIONS["run.begin"]):
        assert "every memory call" not in text and "memory.ask" not in text
        assert "memory.set" in text and "session's own run" in text
    assert "carries your run_id" not in ATOMIC_TOOL_DESCRIPTIONS["memory.ask"]


def test_one_revision_policy_text_everywhere():
    core_set = TOOL_DESCRIPTIONS["memory.set"]
    assert revision_policy("memory.update") in core_set
    assert revision_policy("memory.update") in TOOL_DESCRIPTIONS["memory.update"]
    assert revision_policy("memory.set") in ATOMIC_TOOL_DESCRIPTIONS["memory.set"]
    assert "revision policy" in ATOMIC_TOOL_DESCRIPTIONS["memory.delete"]
    # the contradiction is gone: a changed fact is never "a NEW memory_key"
    assert "NEW memory_key" not in core_set
    assert "under that same key" in REVISION_POLICY and "second copy" in REVISION_POLICY
    # the load-bearing sentences the trim kept
    for must in (
        "Call this proactively",
        "Don't search before saving",
        "one call per fact",
        "Auto-tag",
        "Do NOT save",
        "ttl_seconds",
        "on_expire",
        "ONE namespace",
    ):
        assert must in core_set, must


# ---------------------------------------------------------------- counts derive from the registry


def test_roster_sizes_derive_from_the_registry():
    synthetic = 3  # loom_search, loom_activate, loom_op
    assert len(_listing("core", False)) == len(_MCP_CORE_OPS) + synthetic
    assert len(_listing("core", True)) == len(_MCP_CORE_OPS | _MCP_CODE_CORE_OPS) + synthetic
    assert len(_listing("atomic", True)) == len(_MCP_ATOMIC_OPS) + synthetic
    # The coding tier carries the code tools regardless of the flag
    assert len(_listing("coding", False)) == len(_MCP_CODING_OPS | _MCP_CODE_CORE_OPS) + synthetic
    assert len(_listing("coding", True)) == len(_MCP_CODING_OPS | _MCP_CODE_CORE_OPS) + synthetic
    # `all` lists the stable surface plus every curated-tier op.
    visible_all = [
        op
        for op in ALL_OPERATIONS
        if op.name not in _MCP_HIDDEN_OPS
        and not op.name.startswith("code.")
        and (op.maturity == "stable" or op.name in _MCP_CORE_OPS | _MCP_ATOMIC_OPS)
    ]
    assert len(_listing("all", False)) == len(visible_all) + synthetic
    assert len(visible_all) + synthetic <= 120, "the `all` tier ceiling"


# ---------------------------------------------------------------- budget

# The most the coding and compact listings may reach: 704 and 352 tokens over 9,800
# and 3,700. The working ceilings below rise toward these as tools land, never past
# them; the reply size hint's 24 coding tokens, the 18 of code.callers' pointer to
# code.diagram, the 16 of code.impact's count and code.rename_plan's 285 coding and 202
# compact tokens count inside them, and so do the 12 that memory.set's `pinned` field
# description adds net on coding: the text that tells a client how to keep a standing fact.
CODING_CEILING_END = 10_504
COMPACT_CEILING_END = 4_052
CODING_CEILING = 10_175
COMPACT_CEILING = 4_034


def test_the_working_ceilings_stay_within_the_end_state():
    assert CODING_CEILING <= CODING_CEILING_END
    assert COMPACT_CEILING <= COMPACT_CEILING_END


def test_listing_budget_chars_over_four():
    """The ceilings sit a little above the current listings; a new tool or a
    long description pays for itself here."""
    # Every listing here has the write tool, whose `citations` field and the two models
    # it names cost 514 tokens (515 on `core` without code tools).
    # The write tool's text ends with the sentence on a namespace's review rule
    # (36 tokens), on every listing here: an agent whose write waits as a proposal
    # must know its next recall does not return it.
    # `loom_search`'s `include_scoped` field (40 tokens) is on every listing here: it is
    # how an agent reaches the memories kept for its own session or branch.
    # The first sentence of `loom_code_callers` names code.diagram (18 tokens), here and
    # on the coding listing: no curated listing carries the diagram op.
    # `repo_group` on code.search, code.grep and code.symbol, with the code.search
    # sentence that names it and the op its names come from (40 tokens).
    # `repo_group` on code.callers, with the clause on its `cross_repo` block (40 tokens).
    # `loom_search`'s last sentence names knowledge.grep and knowledge.search (37 tokens),
    # on every listing here: no curated listing carries the op a string or a regex in
    # documents needs, or the one that filters documents by date, folder, format, block
    # type or every tag.
    # `blacklist.add`'s WHEN NOT sentence on keeping a name out of the entity graph, with
    # the dashboard place an admin marks it in (45 tokens, 46 on the next listing): an
    # agent asked to forget a name must not refuse every write that contains it when an
    # admin can mark it not an entity.
    # `loom_search`'s `since` and `until` (71 tokens, 72 on the next listing and the atomic
    # one), on every listing here: "what did we decide last week" selects decisions by
    # when they were said, and each names the offset a bare date lacks, which the field
    # refuses. The coding listing, at its end-state ceiling, leaves them out.
    assert _tok({"tools": _listing("core", True)}) <= 8_262
    # The next two listings carry the `known_as_of` and `as_of` field descriptions of
    # memory.get (47 tokens).
    # The update tool's `entities` field (13 tokens) is on every listing that has the tool.
    # `loom_op` and `loom_code_read` carry `anthropic/maxResultSizeChars` (about 12
    # tokens each where listed): a capped reply with its note must reach the model inline.
    assert _tok({"tools": _listing("core", False)}) <= 4_795
    # `repo_group` on code.search, code.grep and code.symbol, with the clause in each
    # coding text that says which mode takes it and the op its names come from
    # (82 tokens).
    # `repo_group` on code.callers and code.impact, with the clause in each text on the
    # `cross_repo` block it adds (66 tokens).
    # `loom_code_read`'s scope bundle (`prefix`, `token_budget`, `count_only`, their
    # descriptions and the sentence that names them) costs 163 tokens here and 162 in the
    # compact listing: the description is one paragraph and each field's description one
    # sentence, so the compact and plugin listings carry them whole.
    # `loom_code_rename_plan` costs 275 tokens (201 in the compact listing), its size hint
    # included, and the coding impact text's pointer to it 10.
    # `loom_decision_record` costs 384 tokens with its coding text: a coding session
    # records its choices without asking. It took the place of the duplicate check (714),
    # which `tracker` lists and `loom_op` reaches.
    assert _tok({"tools": _listing("coding", False)}) <= CODING_CEILING
    # run.complete's `summary` (53 tokens): the agent that closes a run says what it did and
    # dropped; run.begin's `requirements` and live-state fields are a caller's and stay
    # hidden.
    # memory.set's `pinned` field description (26 tokens): how a client keeps a standing
    # fact.
    assert _tok({"tools": _listing("atomic", False)}) <= 5_250
    # every listed tool on every listing: a text's length depends on the listing,
    # since an unlisted op gains "(via loom_op)" where a listed one is renamed.
    # The longest is the core write tool's, with the review rule's sentence.
    for toolset, code in _TOOLSETS:
        for t in _listing(toolset, code):
            assert len(t["description"]) // 4 <= 516, f"{toolset}: {t['name']} is over budget"


def test_the_listing_of_code_tools_alone_stays_within_its_budget():
    """A `coding` connection bound to a repository whose URL asks for the compact
    profile: its listing, and the routing its startup instructions and primer carry."""
    from server.transport.mcp_primer import _coding_instructions

    defaults = {"org": "acme", "namespace": "home", "agent": "a"}
    bound = set_code_scope("acme/code-repo")
    try:
        assert _tok({"tools": _listing("coding", False, "compact")}) <= COMPACT_CEILING
        routing = _coding_instructions("coding", defaults, schema_profile="compact")
        assert len(routing) // 4 <= 210
    finally:
        reset_code_scope(bound)


def test_a_plugin_connection_lists_its_tools_in_the_compact_shapes():
    """A coding-agent plugin's URL names `schema_profile=plugin`. Bound to a repository
    or not, it lists the roster without the tools its hooks run, in the compact shapes,
    and loads the pre-edit read and the literal search up front: the memory tools stay
    listed for the client's tool search."""
    from server.transport.mcp_schemas import PLUGIN_SCHEMA_PROFILE, resolve_schema_profile

    assert PLUGIN_SCHEMA_PROFILE not in SCHEMA_PROFILES, "only a URL names it"
    assert resolve_schema_profile("plugin", "standard") == "plugin"
    assert resolve_schema_profile(None, "plugin") == "standard"
    unbound = _listing("coding", False, "plugin")
    scope = set_code_scope("acme/code-repo")
    try:
        bound = _listing("coding", False, "plugin")
        code_only = {t["name"] for t in _listing("coding", False, "compact")}
        assert not mt.lists_follow_code_scope("coding", "plugin")
    finally:
        reset_code_scope(scope)
    assert bound == unbound, "the listing does not follow the repository header"
    names = {t["name"] for t in bound}
    assert {t["name"] for t in _listing("coding", False)} - names == {
        "loom_activate",
        "loom_context_pack",
        "loom_working_memory_set",
    }
    assert {"loom_search", "loom_memory_set", "loom_op"} <= names - code_only
    compact = {t["name"]: t for t in _listing("coding", False, "compact")}
    upfront = [t for t in bound if t.get("_meta", {}).get("anthropic/alwaysLoad")]
    # the pre-edit read and the literal search, and the search a plugin that does not
    # load on demand may be asked for first by its project's instruction block
    assert {t["name"] for t in upfront} == {
        "loom_code_edit_context",
        "loom_code_grep",
        "loom_code_search",
    }
    assert _tok(upfront) <= 1100
    for tool in bound:
        if tool["name"] == "loom_code_search":
            # the compact shape, loaded up front on this connection alone
            shape = {k: v for k, v in tool.items() if k != "_meta"}
            assert shape == compact[tool["name"]], tool["name"]
        elif tool["name"] != "loom_code_grep":
            assert tool == compact[tool["name"]], tool["name"]
    # grep keeps `namespace`, which the session's start names for the checkout, and
    # leaves out what `path_globs` expresses and the several-repository presence check
    grep = next(t for t in bound if t["name"] == "loom_code_grep")["inputSchema"]["properties"]
    listed = set(compact["loom_code_grep"]["inputSchema"]["properties"])
    assert set(grep) == listed - {"namespaces", "path_prefix", "langs"}
    assert "namespace" in grep and "path_globs" in grep


# Every toolset that lists `loom_memory_get` but the assistant, a union included; `tasks`
# and `tracker` do not list it.
_NEXT_TOOLSETS = ["core", "coding", "atomic", "all", "readonly", "coding+tracker"]


@pytest.mark.parametrize("profile", [*SCHEMA_PROFILES, "plugin"])
@pytest.mark.parametrize("toolset", [*_NEXT_TOOLSETS, "assistant"])
def test_memory_get_describes_the_identity_a_search_hit_names_on_every_profile(
    toolset: str, profile: str
):
    """A search hit's `next` names the row's agent, user_id and session_id, and the key
    alone reads the newest row of the key. The compact shapes keep a structured
    description's WHAT and WHEN lines and one sentence of each field description, so each
    field says where its value comes from on every profile."""
    tool = next(t for t in _listing(toolset, False, profile) if t["name"] == "loom_memory_get")
    props = tool["inputSchema"]["properties"]
    for arg in ("agent", "user_id", "session_id"):
        assert "search hit" in props[arg].get("description", ""), (toolset, profile, arg)


@pytest.mark.parametrize("toolset", _NEXT_TOOLSETS)
def test_memory_get_takes_the_identity_from_next_alone(toolset: str):
    """A hit's own fields do not read its row: the lean result drops its `session_id`, and a
    shared hit's `agent` is `_shared`, which memory.get does not read. So each description
    names only the call in the hit's `next`."""
    from server.memory.api.models_search import _MemorySearchHit
    from server.memory.domain.search_types import SHARED_AGENT
    from server.transport.lean_results import lean_result

    hit = _MemorySearchHit(
        memory_key="release/checklist",
        memory_type="semantic",
        content_excerpt="The release checklist.",
        distance=0.2,
        similarity=0.8,
        session_id="s1",
    )
    hit._row_identity = ("release-bot", "-", "s1")
    served = lean_result({"results": [hit.model_dump()]}, {"query": "release checklist"})
    assert "session_id" not in served["results"][0]
    hit._row_identity = (SHARED_AGENT, "-", "-")
    assert hit.model_dump()["agent"] == SHARED_AGENT
    tool = next(t for t in _listing(toolset, False) if t["name"] == "loom_memory_get")
    props = tool["inputSchema"]["properties"]
    for arg in ("agent", "user_id", "session_id"):
        text = props[arg]["description"]
        assert text.endswith(", as a search hit's `next` names it.") and text.count("`") == 2, text


def test_the_assistant_reads_name_a_search_hit_s_own_fields():
    """An assistant result is not lean, so a hit served whole, which has no `next`, still
    carries its writer's `agent` and its `session_id`: each assistant read that lists them
    names the hit's own field, `memory.provenance` and `memory.aggregate` included, which
    refuse a missing `agent`."""
    from server.memory.api.models_search import _MemorySearchHit

    hit = _MemorySearchHit(
        memory_key="pr/7",
        memory_type="semantic",
        content_excerpt="PR 7 adds the release checklist.",
        distance=0.2,
        similarity=0.8,
        session_id="s2",
    )
    hit._row_identity = ("pr-bot", "-", "s2")
    served = hit.model_dump()
    assert (served["next"], served["agent"], served["session_id"]) == ("", "pr-bot", "s2")
    tools = {t["name"]: t for t in _listing("assistant", False)}
    for name in (
        "loom_memory_get",
        "loom_memory_provenance",
        "loom_memory_aggregate",
        "loom_memory_history",
    ):
        props = tools[name]["inputSchema"]["properties"]
        assert {arg: props[arg]["description"] for arg in ("agent", "user_id", "session_id")} == {
            "agent": "The agent the read is about: a search hit's `agent` names its row's writer.",
            "user_id": "The user the row belongs to: a search hit's `user_id`.",
            "session_id": "The session the row belongs to: a search hit's `session_id`.",
        }, name


def test_a_plugin_connection_that_loads_on_demand_lists_the_same_tools_with_none_upfront():
    """`X-Loom-Tool-Loading: on-demand` changes which schemas a plugin connection's
    `tools/list` marks to load upfront and nothing else: every tool stays listed, in the
    same shape, for the client's tool search. It marks none, also where the request is
    bound to a repository: a schema loaded upfront is in every request of a session,
    called or not. The list follows a request header, so no shared cache may keep it."""
    from server.transport.mcp_schemas import loads_on_demand, set_tool_loading

    def unmarked(tools: list[dict]) -> list[dict]:
        return [{k: v for k, v in t.items() if k != "_meta"} for t in tools]

    profiles = ("plugin", "plugin-code", "plugin-memory")
    eager = {profile: _listing("coding", False, profile) for profile in profiles}
    standard = _listing("coding", False)
    try:
        set_tool_loading("on-demand")
        for profile in profiles:
            assert loads_on_demand(profile)
            for repository in ("acme/code-app", None):
                scope = set_code_scope(repository)
                try:
                    listed = _listing("coding", False, profile)
                finally:
                    reset_code_scope(scope)
                assert not [t for t in listed if t.get("_meta", {}).get("anthropic/alwaysLoad")]
                assert unmarked(listed) == unmarked(eager[profile]), profile
            assert mt.tools_follow_loading_header(profile)
        for profile in (None, "standard", "compact", "full"):
            assert not loads_on_demand(profile)
            assert not mt.tools_follow_loading_header(profile)
        assert _listing("coding", False) == standard, "another profile reads no such header"
    finally:
        set_tool_loading(None)
    assert not loads_on_demand("plugin")
    marked = [t for t in eager["plugin-code"] if t.get("_meta", {}).get("anthropic/alwaysLoad")]
    assert len(marked) == 3
    # what the header takes out of a code-mode session's first request
    assert 900 <= _tok(marked) <= 1100


def test_a_plugin_connection_in_one_mode_lists_that_plane_alone():
    """A plugin installed for one plane adds `?mode=memory` or `?mode=code` to its URL.
    Memory mode lists the plugin's listing without its code tools; code mode lists its
    code tools alone, bound to a repository or not. Each tool is exactly as the listing
    of both planes describes it, except `loom_code_callers` and `loom_code_impact` in
    code mode: with no `loom_op` there, their texts leave out the pointer at
    code.diagram. Any other mode, and a mode on another profile, changes nothing."""
    from server.transport.mcp import _capabilities, _listing_params
    from server.transport.mcp_schemas import plugin_profile

    def selectors(**query: str) -> dict:
        return _listing_params(SimpleNamespace(query_params=query))

    both = {t["name"]: t for t in _listing("coding", False, "plugin")}
    code_names = {name for name in both if TOOL_TO_OP.get(name, "").startswith("code.")}
    assert len(both) == 21 and len(code_names) == 14
    pointers = {
        "loom_code_callers": "; code.diagram (via loom_op) kind=calls draws them as a Mermaid diagram",
        "loom_code_impact": "; code.diagram (via loom_op) kind=change draws diffs in Mermaid",
    }
    unpointed = {}
    for name, pointer in pointers.items():
        text = both[name]["description"]
        assert pointer in text, name
        unpointed[name] = {**both[name], "description": text.replace(pointer, "")}
    listed = {}
    for mode in ("memory", "code"):
        profile = selectors(toolset="coding", schema_profile="plugin", mode=mode)["schema_profile"]
        unbound = _listing("coding", False, profile)
        scope = set_code_scope("acme/code-repo")
        try:
            assert _listing("coding", False, profile) == unbound, mode
            assert not mt.lists_follow_code_scope("coding", profile), "a shared cache may keep it"
        finally:
            reset_code_scope(scope)
        listed[mode] = {t["name"]: t for t in unbound}
        for name, tool in listed[mode].items():
            if mode == "code" and name in unpointed:
                assert tool == unpointed[name], name
            else:
                assert tool == both[name], name
    assert set(listed["code"]) == code_names
    assert set(listed["memory"]) == set(both) - code_names
    assert {"loom_search", "loom_op", "loom_memory_set"} <= set(listed["memory"])
    # A plugin connection lists no resource, and in code mode no prompt: it declares
    # neither.
    assert _capabilities({}, "coding", "plugin-code") == {"tools": {}}
    for profile in ("plugin", "plugin-memory"):
        assert _capabilities({}, "coding", profile) == {"tools": {}, "prompts": {}}
    for profile in ("compact", None):
        assert set(_capabilities({}, "coding", profile)) == {"tools", "prompts", "resources"}
    scope = set_code_scope("acme/code-repo")
    try:
        # this listing follows a request header, so its capabilities stay whole
        assert set(_capabilities({}, "coding", "compact")) == {"tools", "prompts", "resources"}
    finally:
        reset_code_scope(scope)
    upfront = {
        mode: {n for n, t in tools.items() if t.get("_meta", {}).get("anthropic/alwaysLoad")}
        for mode, tools in listed.items()
    }
    assert upfront == {
        "memory": set(),
        "code": {"loom_code_edit_context", "loom_code_grep", "loom_code_search"},
    }
    # the counts the plugin's README and its integration page state are the builder's
    from server.core.paths import REPO_ROOT

    counts = {"both": len(both), "memory": len(listed["memory"]), "code": len(listed["code"])}
    for page in (
        "integrations/claude-code-plugin/README.md",
        "docs/features/integrations/claude-code.md",
    ):
        text = (REPO_ROOT / page).read_text()
        for mode, count in counts.items():
            row = re.search(rf"^\| `{mode}`[^\n]*\| (\d+) tools:", text, re.MULTILINE)
            assert row and int(row.group(1)) == count, f"{page}: {mode}"
    readme = (REPO_ROOT / "integrations/claude-code-plugin/README.md").read_text()
    stated = re.search(
        r"entry\s+lists\s+(\d+)\s+of\s+its\s+(\d+)\s+tools.*?about\s+(\d+)k\s+tokens",
        readme,
        re.DOTALL,
    )
    assert stated and stated.groups() == (
        str(len(both)),
        str(len(_listing("coding", False))),
        str(round(_tok(list(both.values())) / 1000)),
    ), "integrations/claude-code-plugin/README.md: the coding entry sentence"
    # each is strictly smaller than the listing of both planes
    assert _tok(list(listed["memory"].values())) < _tok(list(both.values()))
    assert _tok(list(listed["code"].values())) < _tok(list(both.values()))
    for mode in ("both", "cod", "", "memory code"):
        assert plugin_profile("plugin", mode) == "plugin", mode
    assert plugin_profile("Plugin", "Code") == "plugin-code"
    # read as the plugin's hooks read the option: trimmed, in any case
    assert plugin_profile("plugin", "MEMORY ") == "plugin-memory"
    assert plugin_profile("plugin", " code\n") == "plugin-code"
    for profile in ("compact", "standard", ""):
        assert selectors(schema_profile=profile, mode="code")["schema_profile"] == profile
    # the one-plane names are the server's own: a URL that gives one names no profile
    for profile in ("plugin-memory", "Plugin-Code"):
        for mode in ({}, {"mode": "code"}):
            named = selectors(toolset="coding", schema_profile=profile, **mode)
            assert named["schema_profile"] is None, (profile, mode)
    # a toolset with no `coding` part keeps its whole listing, as it keeps its own rules
    assert _listing("core", False, "plugin-memory") == _listing("core", False, "plugin")


def test_tracker_toolset_lists_the_tracker_record_bisect_pr_check_and_impact_within_its_own_budget():
    """A second MCP entry for QA work; nothing lands on core/coding."""
    from server.operations.toolsets import _MCP_CODING_OPS, _MCP_CORE_OPS, _MCP_TRACKER_OPS

    qa = {t["name"]: t for t in _listing("tracker", False)}
    for name in (
        "loom_tracker_answer",
        "loom_tracker_duplicate_check",
        "loom_tracker_similar",
        "loom_tracker_test_signal",
        "loom_code_bisect_candidates",
        "loom_code_pr_check",
        "loom_code_impact",
    ):
        assert name in qa, name
    assert "loom_memory_set" not in qa and "loom_code_symbol" not in qa, (
        "QA work, not a coding superset"
    )
    # The three QA-plane ops a coding session asks for are listed on coding too
    assert (_MCP_TRACKER_OPS & _MCP_CODING_OPS) == {
        "code.bisect_candidates",
        "code.pr_check",
        "code.impact",
    }
    # One entry may list the union, within the two budgets added
    union = _listing("core", True) and asyncio.run(mt._tools_descriptor(toolset="coding+tracker"))
    assert len(union) == len(_MCP_CODING_OPS | _MCP_CODE_CORE_OPS | _MCP_TRACKER_OPS) + 3
    # `repo_group` on code.callers and code.impact, with the clause in each text on the
    # `cross_repo` block it adds (66 tokens).
    # code.impact's pointer at code.diagram kind=change (15 tokens).
    # `loom_code_read`'s scope bundle costs the union the 163 tokens it costs coding, and
    # the clause naming code.repo_group.list 31 tokens.
    # `loom_code_rename_plan` and the impact text's pointer to it cost the union 286
    # tokens.
    # memory.set's `pinned` field description (12 tokens).
    # `loom_decision_record` with its coding text (385 tokens): on coding, it took the
    # place of the duplicate check, which this union lists from `tracker`.
    assert _tok({"tools": union}) <= 12_955
    assert "tracker.answer" not in _MCP_CORE_OPS
    assert _tok({"tools": _listing("tracker", False)}) <= 9_000


# ---------------------------------------------------------------- unlisted fields


def test_marked_fields_are_unlisted_but_still_accepted():
    """A field carrying MCP_HIDDEN is absent from every listed
    schema, the op's model still validates it (HTTP / SDK / MCP by name), and the
    fields of `keep` stay listed. A marked field a skill names is one
    `HELP_ONLY_ARGS` puts in the `loom_op` help row."""
    from server.operations.base import MCP_HIDDEN

    # `all` lists every core tool plus the stable surface.
    listed = {t["name"]: t for t in _listing("all", True)}
    marked: dict[str, set[str]] = {}
    for op in ALL_OPERATIONS:
        fields = {
            k
            for k, f in op.input_model.model_fields.items()
            if (f.json_schema_extra or {}) == MCP_HIDDEN
        }
        if fields:
            marked[op.name] = fields
            tool = listed.get(op.mcp_tool_name)
            if tool:
                props = set(tool["inputSchema"].get("properties", {}))
                assert not (props & fields), (op.name, props & fields)
                assert "x-mcp-hidden" not in json.dumps(tool["inputSchema"])
    assert {"kind_prior", "vector_shortlist", "rerank"} <= marked["code.search"]
    assert {"classify", "source_trace", "char_limit"} <= marked["memory.set"]
    # hidden is unlisted, not removed: the model still takes the argument
    m = OPS["code.search"].input_model.model_validate(
        {"org": "o", "namespace": "n", "query": "q", "kind_prior": "flat", "vector_shortlist": 50}
    )
    assert m.kind_prior == "flat" and m.vector_shortlist == 50
    # these fields, each named by a description or a skill, stay listed; a marked field
    # a skill names is in the help row instead (`HELP_ONLY_ARGS`)
    keep = {
        "code.grep": {"include_lessons"},
        "code.search": {"query", "expand", "namespaces", "top_k", "cursor"},
        "memory.set": {
            "dry_run",
            "ttl_seconds",
            "on_expire",
            "entities",
            "memory_type",
            "confidence",
            "source_resource_id",
            "if_match_sha256",
            "pinned",
        },
        "memory.set_from_messages": {"defer", "record_schema"},
        "context.pack": {"include_runs", "only_sections", "token_budget"},
        "code.callers": {"edge_kinds", "include_ambiguous", "max_nodes"},
    }
    for op_name, names in keep.items():
        props = set(listed[OPS[op_name].mcp_tool_name]["inputSchema"]["properties"])
        assert names <= props, (op_name, names - props)


@pytest.mark.parametrize("toolset", ["core", "coding", "atomic"])
def test_memory_set_explains_repository_tags_without_tagging_unrelated_facts(toolset):
    tools = {t["name"]: t for t in _listing(toolset, False)}
    description = tools["loom_memory_set"]["description"]
    assert "For a fact about the primer's repository" in description
    assert "`repo:<id>` tag" in description
    assert "omit that tag for unrelated facts" in description
