"""`loom_op`: one listed tool that reaches every op a roster leaves unlisted.

Loom's rosters list a focused subset of the registry; a listed description
names the rest by op name, marked "(via loom_op)". The server answers
`tools/call` for an unlisted op, but an MCP client can only call a tool it
was shown: Claude Code's ToolSearch finds listed tools and nothing else.
Without a listed route an agent asked for `tracker.flaky` or `task.pull` reads
Loom's source and hand-rolls `curl` against /v1 with the token from
~/.loom/config.json (10–14 turns a question).

`loom_op {op, arguments}` is rewritten, before authorization, into the
`tools/call` it names, so the target runs through exactly the path a listed
tool runs through: the dispatch-level namespace check, `_call_tool`'s identity
defaults, code scope, `check_authorized`, `ignored_args`, lean results and the
ledger. `loom_op {op: "help", query}` (or an unknown op) answers a compact
catalog: op names, required and optional args and one line of
purpose. Ops hidden from MCP (`is_hidden`) stay hidden: they are not in
the catalog and the rewritten call meets the same "not available" refusal a
direct call does. A connection whose resolved toolset is `readonly` routes
read ops only.

The module also holds the renderer every listing-facing text goes through
(`name_ops_for_listing`, `keep_first_marks`): tool and field descriptions, the
primer, refusals and mentor hints name each op as the caller's listing does.
"""

from __future__ import annotations

import difflib
import re
from collections.abc import Set
from typing import Any

from server.observability import invocation
from server.operations.base import Operation
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME, retains_no_payload
from server.operations.toolsets import hidden_from_mcp, resolve_toolset
from server.transport.arg_check import bounded_json_string_size, names_fit
from server.transport.mcp_config import _ok
from server.transport.mcp_ledger import emit_token_refusal

LOOM_OP_TOOL_NAME = "loom_op"
# The code for a name no op (or tool) answers to, direct or through loom_op.
UNKNOWN_OP = "UNKNOWN_OP"
_HELP = {"", "help", "ops", "list", "catalog", "?"}
# The keys each kind of `loom_op` call reads. Any other is an argument in the wrong place:
# dropped, the op would run on its defaults and answer for a scope nobody named.
_HELP_KEYS = frozenset({"op", "query"})
_OP_KEYS = frozenset({"op", "arguments"})
# Values that drop nothing: a client that sends every listed property sends the other
# kind's key empty.
_EMPTY: tuple[Any, ...] = (None, "", {})
_CATALOG_LIMIT = 15


def _stray(args: dict[str, Any], reads: frozenset[str]) -> list[str]:
    """The keys of `args` its kind of call does not read and that hold a value."""
    return sorted(k for k, v in args.items() if k not in reads and v not in _EMPTY)


def _purpose(op: Any) -> str:
    from server.transport.mcp_descriptions import TOOL_DESCRIPTIONS

    text = str(TOOL_DESCRIPTIONS.get(op.name) or op.input_model.__doc__ or "").strip()
    text = re.sub(r"^(WHAT:|\*\*[^*]+\*\*\s*[—-]?)\s*", "", text)
    first = re.split(r"(?<=[.!?])\s|\n", text, maxsplit=1)[0]
    return first[:140]


def _required(op: Any) -> list[str]:
    from server.transport.arg_feedback import required_args

    return required_args(op)


def _row(op: Any, purpose: str | None = None) -> dict[str, Any]:
    """One catalog row: the op, its required AND optional args, and a line of purpose.
    The row names every arg the listed schema has, then the hidden ones
    `HELP_ONLY_ARGS` names, so the call after a help call needs no second help."""
    from server.transport.arg_feedback import optional_args, shaped
    from server.transport.mcp_descriptions import HELP_ONLY_ARGS

    model = op.input_model
    row: dict[str, Any] = {"op": op.name, "required": [shaped(model, n) for n in _required(op)]}
    named = (*optional_args(op), *HELP_ONLY_ARGS.get(op.name, ()))
    optional = [shaped(model, n) for n in named]
    if optional:
        row["optional"] = optional
    row["purpose"] = _purpose(op) if purpose is None else purpose
    return row


def routes_writes(toolset: str | None) -> bool:
    """Whether `loom_op` on this connection's ``?toolset=`` routes a write op
    (a read-only connection routes read ops only). Resolved as the listing is,
    so a deployment whose default is `readonly` routes reads only too."""
    from server.settings import settings

    return resolve_toolset(toolset, settings.mcp_toolset) != "readonly"


def is_hidden(name: str) -> bool:
    """Whether this deployment keeps the op named ``name`` off MCP, neither listed nor
    callable: a hidden op, less the compiler-tier upload ops where
    `mcp_code_upload_tools` serves them."""
    from server.settings import settings

    return hidden_from_mcp(name, code_upload_tools=settings.mcp_code_upload_tools)


def reachable(op: Operation, toolset: str | None) -> bool:
    """Whether `loom_op` on this connection routes ``op``: never a hidden op."""
    return _routed(op, routes_writes(toolset))


def _routed(op: Operation, writes: bool) -> bool:
    """`reachable` for a connection whose `routes_writes` is already known."""
    return not is_hidden(op.name) and (op.read_only or writes)


def callable_on_listing(op: Operation, listed: Set[str], *, writes: bool) -> bool:
    """Whether a client of the listing whose tool names are ``listed`` can call ``op``:
    the listing carries its tool, or carries `loom_op`, which routes it."""
    return op.mcp_tool_name in listed or (LOOM_OP_TOOL_NAME in listed and _routed(op, writes))


# Tool name → op: how a `tools/call` resolves its op, and how prose naming a
# tool is read back to its op.
TOOLS_BY_NAME: dict[str, Operation] = {op.mcp_tool_name: op for op in ALL_OPERATIONS}
# A dotted op name as prose spells it (`memory.set`, `knowledge.source.add`).
OP_MENTION = r"[a-z_]+(?:\.[a-z_]+){1,2}"
# What may follow a name before its marker: a closing backtick, a possessive.
_MARK_TRAIL = r"`(?:'s?)?|(?:'s)?"
# An op named in prose. The marker "(via loom_op)" goes after the trail.
_NAMED_OP = re.compile(
    rf"""
    (?<!['"/])                      # not a quoted value or a /v1/ path
    \b(loom_[a-z_]+|{OP_MENTION})\b  # a tool name or a dotted op name
    ({_MARK_TRAIL})                  # trail
    (?!\#|"|'(?![a-z]))             # not a citation tag or a closing quote
    """,
    re.VERBOSE,
)


# A quoted value: single quotes that touch no letter, the opening one not right after
# a code span (so `op`'s is a possessive, not a quote).
_QUOTED = re.compile(r"((?<![A-Za-z`])'[^'\n]*'(?![A-Za-z]))")


def name_ops_for_listing(text: str, listed: Set[str], *, writes: bool) -> str:
    """``text`` as a client of this listing reads it: a listed op becomes its tool
    name, and an unlisted op keeps its dotted name, with "(via loom_op)" on its first
    mention when `loom_op` routes it (not a hidden op, not a write when ``writes`` is
    false). A quoted value is left as written."""
    has_loom_op = LOOM_OP_TOOL_NAME in listed
    marked: set[str] = set()

    def rename(m: re.Match[str]) -> str:
        name, trail = m.groups()
        op = TOOLS_BY_NAME.get(name) or OPERATIONS_BY_NAME.get(name)
        if op is None:
            return m.group(0)
        if op.mcp_tool_name in listed:
            return f"{op.mcp_tool_name}{trail}"
        if not has_loom_op or op.name in marked or not _routed(op, writes):
            return f"{op.name}{trail}"
        marked.add(op.name)
        return f"{op.name}{trail} (via loom_op)"

    # A quoted span is a value or the caller's own words: it keeps its op-like names.
    parts = _QUOTED.split(text)
    return "".join(p if i % 2 else _NAMED_OP.sub(rename, p) for i, p in enumerate(parts))


# A marked mention as name_ops_for_listing writes it.
_MARKED = re.compile(rf"(?<![\w.])({OP_MENTION})({_MARK_TRAIL}) \(via loom_op\)")


def keep_first_marks(text: str) -> str:
    """``text``, joined from parts rendered on their own, with each op's
    "(via loom_op)" kept on its first mention only."""
    seen: set[str] = set()

    def first(m: re.Match[str]) -> str:
        if m.group(1) in seen:
            return m.group(1) + m.group(2)
        seen.add(m.group(1))
        return m.group(0)

    # a quoted span is a value: it keeps whatever it spells, as name_ops_for_listing does
    parts = _QUOTED.split(text)
    return "".join(p if i % 2 else _MARKED.sub(first, p) for i, p in enumerate(parts))


# The ops loom_op's text offers beside its example call (memory.related). Each
# shows only on a listing that leaves it out and where loom_op routes it.
_EXAMPLES: tuple[tuple[str, str], ...] = (
    ("memory.evidence", "the source turns behind a memory"),
    ("memory.digests", "session digests"),
)


def loom_op_description(listed: Set[str], *, writes: bool) -> str:
    """`loom_op`'s text for a listing whose tool names are ``listed`` and whose
    `routes_writes` is ``writes``."""
    shown = []
    for name, what in _EXAMPLES:
        op = OPERATIONS_BY_NAME[name]
        if op.mcp_tool_name not in listed and _routed(op, writes):
            shown.append(f"{what} ({name})")
    such_as = f" Also: {'; '.join(shown)}." if shown else ""
    kind = "op" if writes else "read op"  # a read-only connection routes reads only
    # compact keeps about the first 280 chars, so the help call, the example call and
    # what this connection routes come first.
    return (
        f"Run a Loom {kind} by its dotted name: "
        '{"op": "help", "query": "<words>"} finds ops and arguments; then '
        '{"op": "memory.related", "arguments": {"memory_key": "deploy_day"}}.\n'
        f'"(via loom_op)" routes here.{such_as} '
        "Prefer a fitting listed tool; identity and a memory namespace default as usual."
    )


# Its description is built per listing: loom_op_description().
DESCRIPTOR: dict[str, Any] = {
    "name": LOOM_OP_TOOL_NAME,
    "inputSchema": {
        "type": "object",
        "properties": {
            "op": {"type": "string", "description": 'A dotted op name, or "help".'},
            "arguments": {"type": "object", "description": "The op's own arguments."},
            "query": {
                "type": "string",
                "description": 'With op="help": words matched against op names and purposes.',
            },
        },
        "required": ["op"],
    },
    # The target op's own output: one object whatever the op (strict clients
    # validate structuredContent against a declared schema).
    "outputSchema": {"type": "object"},
    "annotations": {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False},
}


def catalog(
    query: str = "", *, toolset: str | None = None, limit: int = _CATALOG_LIMIT
) -> dict[str, Any]:
    """The ops `loom_op` reaches that match any word of `query`, ranked by how
    many of its words they carry, then by the words their NAME carries (twice)
    plus those their purpose carries, capped at `limit`. "tracker similar
    flaky test_signal" asks for three ops at once, so a word need not match
    every op; "merge names" ranks the op whose purpose carries both words over
    every `namespace.*` op, whose name carries "names"."""
    words = [w for w in re.split(r"[^\w.]+", query.lower()) if w]
    hits: list[tuple[int, int, str, dict[str, Any]]] = []
    writes = routes_writes(toolset)
    for op in ALL_OPERATIONS:
        if not _routed(op, writes):  # leaves out hidden ops, and writes on readonly
            continue
        purpose = _purpose(op)
        name_l, purpose_l = op.name.lower(), purpose.lower()
        score = sum(2 * (w in name_l) + (w in purpose_l) for w in words)
        if words and score == 0:
            continue
        carried = sum(w in name_l or w in purpose_l for w in words)
        hits.append((-carried, -score, op.name, _row(op, purpose)))
    hits.sort(key=lambda h: h[:3])
    rows = [h[3] for h in hits[:limit]]
    return {"ops": rows, "matched": len(hits), "truncated": len(hits) > len(rows)}


_NO_WORKAROUND = "Don't look for another route, token or credential to do it yourself"

# What an agent does instead of an op hidden from MCP. A model that reaches
# for one ("write two facts in one call", a locked key) would otherwise read
# "no op reachable" plus look-alikes and guess: a help call, a grep of the
# source, a wrong argument name.
# One text for both writes: it names the person, as for an owner-only op below.
_COPY_RULE_PERSON = (
    "only a person saves or deletes a copy rule: tell the user; memory.copy_rule.list reads them"
)
# It names no reading op: a read-only connection routes no admin op, so none would reach.
_LEGAL_HOLD_PERSON = (
    "only a namespace admin changes or releases a legal hold, on the Legal holds page or "
    "with loom holds: tell the user"
)
# One text for both group edits: a maintainer makes them outside the chat.
_REPO_GROUP_EDIT = (
    "a maintainer of every member edits repository groups on the Repositories page or "
    "with loom repo-group set; list them with code.repo_group.list"
)
_INSTEAD: dict[str, str] = {
    "memory.append_batch": "a native session client appends its history; nothing to call",
    "memory.bulk_set": "call memory.set once per fact; a batch saves no round trip here",
    "memory.bulk_get": "call memory.get per key, or memory.list with a key prefix",
    "memory.keys": "call memory.list, which pages the namespace",
    "memory.delete_version": "call memory.delete",
    # An owner-only op names the person, never a route: naming the SDK/HTTP
    # op sends a model probing env vars and token files for a way around it.
    "memory.unlock": (
        "only the user can unlock a memory: leave the key as it is and tell them it is "
        "locked. Don't look for another route, token or credential to unlock it yourself"
    ),
    "knowledge.draft_decide": (
        "this needs the user: a person publishes or rejects document drafts in the "
        f"Library. {_NO_WORKAROUND}"
    ),
    "memory.copy_rule.set": _COPY_RULE_PERSON,
    "memory.copy_rule.delete": _COPY_RULE_PERSON,
    "knowledge.legal_hold.update": _LEGAL_HOLD_PERSON,
    "knowledge.legal_hold.release": _LEGAL_HOLD_PERSON,
    "decision.review": (
        "this needs the user: only a person confirms a decision or withdraws a confirmation. "
        "Ask them to open the decision in the dashboard, where its Unconfirmed label offers "
        "Confirm, or to run `loom review show <memory_id>`, naming its memory_id. "
        f"{_NO_WORKAROUND}"
    ),
    "memory.search": "call loom_search (memory, profile, knowledge and conversations in one call)",
    "memory.recall": "call conversation.search with phrase or thread_id, or loom_search",
    "namespace.list": "call namespace.list_mine",
    "run.list": "call run.get with a run id",
    "code.context_packs": "call code.context_pack with the pr_number you want",
    "memory.extraction_status": (
        "call memory.extraction_status_mine with the queue_id each deferred extraction returned"
    ),
    "erasure.status": "call erasure.list; each saga row carries its status",
    "memory.search_trace": (
        "call loom_search with explain=true; each memory hit carries its ranking terms"
    ),
    # Ops a client program calls, not a person: the agent's nearest op, or nothing to call.
    "ui.vitals": "the dashboard posts its own paint timings; nothing to call",
    "code.outcome": "the plugin's hooks report what was done with a code answer; nothing to call",
    "code.changed_paths": (
        "the code hook asks which files changed between two commits; nothing to call"
    ),
    "code.hook_events": "the code hook posts what it checked; nothing to call",
    "code.agent_use": "a person's report of how coding agents use the code index; nothing to call",
    "code.agent_sessions": (
        "a person's list of the coding-agent sessions on the code index; nothing to call"
    ),
    "code.session_timeline": "a person's replay of one coding-agent session; nothing to call",
    "code.coverage.watch": (
        "a bot's watch on its own inbox; for the commit the index has reached, call "
        "code.index_status"
    ),
    "code.coverage.unwatch": "a bot's watch on its own inbox; nothing to call",
    "code.scip_ingest": "a CI job uploads the SCIP index; nothing to call",
    "code.scip_status": "a CI job uploads the SCIP index and polls its batch; nothing to call",
    "code.repo_group.set": _REPO_GROUP_EDIT,
    "code.repo_group.delete": _REPO_GROUP_EDIT,
    # The answers an agent is graded against stay out of its context.
    "knowledge.suites.publish": (
        "file the case with knowledge.suites.add_draft; a maintainer publishes it"
    ),
    "knowledge.suites.get": "a maintainer keeps the suite from a file; nothing to call",
    "knowledge.suites.list": "a maintainer keeps the suite from a file; nothing to call",
    "knowledge.suites.submit_results": "a runner records results; nothing to call",
    "knowledge.suites.dismiss_drafts": "a maintainer dismisses drafts in the dashboard",
    # The dashboard places, as the op's HTTP role refusal names them.
    "entity.decide": (
        f"this needs the user. {OPERATIONS_BY_NAME['entity.decide'].refused_instead} Tell "
        "the user which names and what you believe is wrong, such as 'not the same as …'. "
        f"{_NO_WORKAROUND}"
    ),
}


_NEEDS_THE_USER = f"this needs the user: ask them to do it in the dashboard. {_NO_WORKAROUND}"
# For an op without the `dashboard` reach kind (server/operations/reach.py).
_NEEDS_AN_OPERATOR = f"this needs the user or an operator, outside this chat. {_NO_WORKAROUND}"
# The hidden ops whose alternative is a write. On a connection that routes
# reads only they get _READ_ONLY_CONNECTION instead of a route it cannot take.
_WRITE_ALTERNATIVE = frozenset(
    {"memory.bulk_set", "memory.delete_version", "knowledge.suites.publish"}
)
_READ_ONLY_CONNECTION = (
    "this connection is read-only: tell the user the change needs a connection that "
    f"can write. {_NO_WORKAROUND}"
)


# What to do instead of giving a field only a person may give (`Operation.person_fields`).
_PERSON_FIELD_INSTEAD = {
    "members_notified": (
        "A person confirms that channel members were told, in the dashboard or with "
        "`loom knowledge source add --members-notified`. Show the person the notice from a "
        f"dry run (members_notified false) and ask them. {_NO_WORKAROUND}"
    ),
}


def person_field_refusal(name: str, fields: tuple[str, ...]) -> dict[str, Any]:
    """The refusal of a call to `name` that gives `fields`, which only a person may give:
    the op stays on MCP without them."""
    return {
        "error": f"{name} with {', '.join(fields)} is not callable on this MCP connection",
        "code": "OP_NOT_ON_MCP",
        "fields": list(fields),
        "instead": _PERSON_FIELD_INSTEAD[fields[0]],
    }


def hidden_refusal(
    name: str, toolset: str | None, schema_profile: str | None = None
) -> dict[str, Any] | None:
    """The refusal for an op that exists but is kept off MCP: that it is not on
    MCP, and what to do instead, naming ops as the connection's listing does
    (its ``?toolset=`` and ``?schema_profile=``). None when `name` is not a
    hidden op."""
    from server.transport.mcp_tools import name_ops_for_toolset

    op = OPERATIONS_BY_NAME.get(name)
    if op is None or not is_hidden(name):
        return None
    if name in _WRITE_ALTERNATIVE and not routes_writes(toolset):
        instead = _READ_ONLY_CONNECTION
    else:
        default = _NEEDS_THE_USER if "dashboard" in op.reach else _NEEDS_AN_OPERATOR
        instead = name_ops_for_toolset(_INSTEAD.get(name, default), toolset, schema_profile)
    return {
        "error": f"{name} exists but is not callable on this MCP connection",
        "code": "OP_NOT_ON_MCP",
        "instead": instead,
    }


def _envelope_refusal(keys: list[str], reads: str, hint: str) -> dict[str, Any]:
    """The refusal of a `loom_op` call carrying `keys` beside the ones it `reads`. The keys
    are named only when they can be listed (`names_fit`)."""
    body: dict[str, Any] = {"code": "UNKNOWN_ARGUMENT", "hint": hint}
    if names_fit(keys):
        named = ", ".join(repr(k) for k in keys)
        return {"error": f"{reads}, not {named}; nothing ran", **body, "ignored_args": keys}
    return {
        "error": f"{reads}; a key beside them is too large or invalid to name; nothing ran",
        **body,
    }


def _result(req_id: Any, body: dict[str, Any], *, error: bool = False) -> dict[str, Any]:
    import json

    from server.core.errors import classified

    # The text block is the body as JSON, so it carries the error's class too.
    if error and body.get("code"):
        body = classified(body, 0)
    return _ok(
        req_id,
        {
            "content": [{"type": "text", "text": json.dumps(body, default=str)}],
            "isError": error,
            "structuredContent": body,
        },
    )


# not a setting: the fixed request ID allowance for an op that retains no payload.
_MAX_PRIVATE_REQUEST_ID_BYTES = 4096
PRIVATE_REQUEST_ID_ERROR = "Request ID is invalid or too large for this operation"


def private_op_name(req: dict[str, Any]) -> str | None:
    """The op that retains no payload a `tools/call` reaches, directly or through
    `loom_op`, or None."""
    params = req.get("params")
    if req.get("method") != "tools/call" or not isinstance(params, dict):
        return None
    name = params.get("name")
    if not isinstance(name, str):
        return None
    if name != LOOM_OP_TOOL_NAME:
        direct = TOOLS_BY_NAME.get(name)
        return direct.name if direct is not None and direct.retains_no_payload else None
    args = params.get("arguments")
    op = args.get("op") if isinstance(args, dict) else None
    if not isinstance(op, str):
        return None
    # The two spellings route() resolves: the exact name, then the first `_` as `.`.
    named = op.strip()
    for spelling in (named, named.replace("_", ".", 1)):
        if retains_no_payload(spelling):
            return spelling
    return None


def invalid_private_request_id(req: dict[str, Any]) -> bool:
    """Check calls that need a bounded ID before routing or refusal."""
    if private_op_name(req) is None or "id" not in req:
        # A notification has no ID to bound and gets no response.
        return False

    request_id = req.get("id")
    if isinstance(request_id, str):
        return bounded_json_string_size(request_id, _MAX_PRIVATE_REQUEST_ID_BYTES) is None
    if type(request_id) is int:
        return request_id.bit_length() > 128
    return True


def _named(name: str) -> Operation | None:
    """The op `loom_op` names `name` (`memory_get` for `memory.get` too); never a hidden
    op."""
    for candidate in (name, name.replace("_", ".", 1)):
        op = OPERATIONS_BY_NAME.get(candidate)
        if op is not None and not is_hidden(op.name):
            return op
    return None


def op_of(req: Any) -> tuple[Operation | None, Any]:
    """The op a `tools/call` names and its arguments, read without a store: `loom_op`'s
    `op` as `route` resolves it, else the tool's own op. (None, arguments) for a call
    that names no op (`loom_op` help, an unknown name, `loom_activate`)."""
    params = req.get("params") if isinstance(req, dict) else None
    if not isinstance(params, dict):
        return None, None
    name, args = params.get("name"), params.get("arguments")
    if name == LOOM_OP_TOOL_NAME and isinstance(args, dict):
        return _named(str(args.get("op") or "").strip()), args.get("arguments")
    return TOOLS_BY_NAME.get(str(name or "")), args


def route(
    req: Any, *, toolset: str | None, auth: Any, schema_profile: str | None = None
) -> tuple[Any, dict[str, Any] | None]:
    """`(req, None)` unchanged unless it is a `loom_op` call; the rewritten
    `tools/call` for a real op; or `(req, response)` for help, and for the refusal of a
    hidden, unknown or unrouted op, a key the call's kind does not read
    (`_envelope_refusal`) or a non-object `arguments`.
    `auth` is the verified token (None in open mode) a refusal is ledgered as.
    ``toolset`` and ``schema_profile`` are the URL's selectors."""
    if not isinstance(req, dict) or req.get("method") != "tools/call":
        return req, None
    params = req.get("params")
    if not isinstance(params, dict) or params.get("name") != LOOM_OP_TOOL_NAME:
        return req, None
    args = params.get("arguments") or {}
    if not isinstance(args, dict):
        return req, None  # `_call_tool` answers INVALID_PARAMS
    from server.transport.mcp_tools import assistant_connection

    if assistant_connection(toolset):
        return req, None  # `_call_tool` refuses `loom_op` on the assistant toolset
    name = str(args.get("op") or "").strip()
    if name.lower() in _HELP:
        if stray := _stray(args, _HELP_KEYS):
            reads = "loom_op help reads only op and query"
            body = _envelope_refusal(stray, reads, 'call {"op": "help", "query": "<words>"}')
            return req, _result(req.get("id"), body, error=True)
        invocation.name_call("loom_op.help")
        return req, _result(req.get("id"), catalog(str(args.get("query") or ""), toolset=toolset))
    # a hidden op is not here, so its name gets hidden_refusal
    op = _named(name)
    writes = routes_writes(toolset)
    if op is None and (hidden := hidden_refusal(name, toolset, schema_profile)) is not None:
        emit_token_refusal(name, auth, error_code="OP_NOT_ON_MCP")
        return req, _result(req.get("id"), hidden, error=True)
    if op is None or not _routed(op, writes):
        if op is not None:  # a write on a read-only connection
            emit_token_refusal(op.name, auth, error_code=UNKNOWN_OP)
        routed = [o.name for o in ALL_OPERATIONS if _routed(o, writes)]
        near = difflib.get_close_matches(name, routed, n=5, cutoff=0.6)
        body = {
            "error": f"no op {name!r} reachable here"
            + (" on a read-only connection" if op is not None else ""),
            "code": UNKNOWN_OP,
            "did_you_mean": near,
            # The near ops' args ride the refusal, so the retry needs no help
            # call.
            "ops": [_row(OPERATIONS_BY_NAME[n]) for n in near[:3]],
            "hint": 'loom_op {"op": "help", "query": "<words>"} lists ops',
        }
        return req, _result(req.get("id"), body, error=True)
    raw = args.get("arguments") or {}  # an empty value is no arguments, as for a listed tool
    stray = _stray(args, _OP_KEYS)
    if stray or not isinstance(raw, dict):
        hint = f'send its arguments as an object: {{"op": "{op.name}", "arguments": {{...}}}}'
        if stray:
            code = "UNKNOWN_ARGUMENT"
            body = _envelope_refusal(stray, "loom_op reads only op and arguments", hint)
        else:
            # A JSON string or a list the model wrote: a tool result, so it reads the hint.
            code = "VALIDATION_FAILED"
            error = "loom_op 'arguments' must be a JSON object; nothing ran"
            body = {"error": error, "code": code, "hint": hint}
        emit_token_refusal(op.name, auth, error_code=code)
        # The op's arguments ride the refusal, so the retry needs no help call.
        row = {k: v for k, v in _row(op).items() if k != "purpose"}
        return req, _result(req.get("id"), {**body, **row}, error=True)
    rewritten = {**req, "params": {**params, "name": op.mcp_tool_name, "arguments": dict(raw)}}
    return rewritten, None
