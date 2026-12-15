"""The MCP toolsets: which registry ops each listing carries.

A registry fact, not transport code: the MCP transport lists and hides by
these rosters, and the op catalogue (`ops.capabilities`, the reach census),
the mentor and the installer read them to say where an op is reachable. A
roster names op names only; the transport owns how a listing is rendered.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from server.operations.base import Operation

# Ops hidden from MCP entirely (both tools/list AND tools/call). They stay
# callable via /v1/* HTTP and the SDKs; the tools/call block is the
# `is not available` path in _call_tool. Use sparingly — every entry is a
# divergence between the registry and what clients see. Decision rule:
# would a typical end user (not an operator) reach for this in chat?
_MCP_HIDDEN_OPS: frozenset[str] = frozenset(
    {
        # Org-wide list grows unbounded (162 KB at 245 namespaces) and the
        # LLM sometimes picks it over list_mine. list_mine is always correct
        # for chat; namespace.list stays on /v1/* + SDK for operators.
        "namespace.list",
        # The dashboard's own paint telemetry — one row per page view,
        # posted by the dashboard shell; nothing an agent calls.
        "ui.vitals",
        # Dashboard-only paging over precomputed PR packs; an agent wants
        # ONE pack (code.context_pack), never the catalogue.
        "code.context_packs",
        # The repository card's "opened by agents" counts — a dashboard view
        # over the event ledger, nothing an agent asks.
        "knowledge.reads",
        # A person accepts a correction plan over HTTP or an SDK: a session that read a
        # plan must not publish it.
        "knowledge.corrections.apply",
        # A person undoes their own import from the CLI; an agent never removes imported history.
        "conversation.undo_import",
        # A decision on a document draft is a person's, made outside the chat.
        "knowledge.draft_decide",
        # A collection's document rules hold agents' writes: a person sets them.
        "collection.document_rules_set",
        # A person lets held documents go: a release runs deferred deletions.
        "knowledge.legal_hold.update",
        "knowledge.legal_hold.release",
        # A person confirms a decision or withdraws their confirmation: an agent on their
        # token is them, and a confirm says the person read it.
        "decision.review",
        # ---- Operator / admin surface ----
        # Memory housekeeping.
        "memory.dedup_list",
        "memory.dedup_resolve",
        "memory.dedup_collapse",
        "memory.outcome",
        "memory.touch",
        # Bulk conflict decisions are an administrator UI workflow and stay HTTP-only.
        "conflicts.bulk_accept",
        # Admin-only lifecycle ops: loosening a lock and forcing an expiry
        # pass are operator actions, not agent ones.
        "memory.unlock",
        "memory.sweep_expired",
        "memory.search_trace",
        # Native history clients require one indivisible episodic occurrence batch.
        "memory.append_batch",
        "memory.bulk_set",
        "memory.bulk_get",
        # A sync job's reads and deletes: one answer of every key in the namespace, and a
        # delete of one exact version (import-okf --prune).
        "memory.keys",
        "memory.delete_version",
        # Deferred-batch lifecycle across the namespace (every agent's and user's
        # batches, up to 500 a call) is an SDK/dashboard view. An agent polls the
        # batches it queued with memory.extraction_status_mine, and sees
        # `pending_extraction` on search/ask.
        "memory.extraction_status",
        # Run ledger paging is a dashboard/SDK view; an agent wants ONE run
        # (run.get), never the catalogue.
        "run.list",
        # Learnings / curation triage queue.
        "learnings.list",
        "learnings.review",
        # The Review queue's own views: the suggestions it renders and the allowlist.
        # conflicts.list and conflicts.resolve stay callable, so an agent with nobody
        # at a dashboard settles the namespace it administers or owns.
        "conflicts.propose_revision",
        "conflicts.allowlist_list",
        "conflicts.allowlist_remove",
        # Privacy filter config. blacklist.add stays visible (the in-band
        # Refuse verb — a mid-conversation consent request must be honorable
        # without sending the user to the dashboard).
        "blacklist.list",
        # A platform admin's instance transfers: whole orgs moved between deployments,
        # from the dashboard, the CLI or the SDK, never by an agent.
        "instance.export",
        "instance.import",
        "instance.transfer.get",
        "instance.transfer.list",
        "instance.transfer.delete",
        "instance.bundle.put_part",
        "instance.bundle.get_part",
        # A platform admin's org administration, from the API or an SDK, never an agent's.
        "org.create",
        "org.delete",
        "org.get",
        "org.list",
        "org.update",
        # A platform admin's billing read of every org's meters, from the API or an SDK.
        "usage.month",
        # History policy: rules are an operator surface; the dry run
        # `policy.check` stays callable so an agent can ask first.
        "policy.set",
        "policy.delete",
        "policy.decisions",
        "blacklist.remove",
        # Reaches rows written before a pattern; an operator or the add's own
        # `sweep=true`, never a chat-time tool.
        "blacklist.sweep",
        # Namespace backup/restore — operator-only; exposing tempts mis-fire.
        "namespace.snapshot",
        "namespace.restore",
        # Erasure status polling (request and export stay callable through loom_op).
        "erasure.status",
        # Audit + cost dashboards.
        "audit.list",
        "cost.summary",
        "ops.health",
        # The memory search is collapsed behind loom_search, one parallel
        # round-trip across all stores: both surfaces visible caused agent
        # indecision. SDK + HTTP keep the per-store endpoint reachable. The
        # document search is not here: no curated listing carries it beside
        # loom_search, and knowledge.search is callable by name because it
        # takes filters loom_search does not pass.
        "memory.search",
        # Raw turns: loom_search's conversation section and conversation.search read them.
        "memory.recall",
        # ---- Code plane ----
        # Feedback telemetry (plugin hooks/bots call it; chat never should).
        "code.outcome",
        # The code hook's post of what it checked.
        "code.hook_events",
        # The code hook's check of which files changed since the indexed commit.
        "code.changed_paths",
        # A person's adoption report, its session list and a session's timeline, not an
        # agent's tools.
        "code.agent_use",
        "code.agent_sessions",
        "code.session_timeline",
        # Ingest + admin surface: CI/operator only.
        "code.refresh",
        # Coverage watches: a consumer's bot subscribes its inbox.
        "code.coverage.watch",
        "code.coverage.unwatch",
        "code.scip_ingest",
        "code.scip_status",
        "code.reindex",
        "code.calibrate",
        # Adding a repository or a branch clones it, stores and embeds its files and
        # may run its build code; the remote read before it names a repository to
        # its host. No MCP tool starts that; HTTP serves the ops by their roles.
        "code.repo.remote_branches",
        "code.repo.add",
        "code.repo.add_branch",
        # Nor does an MCP tool change who may read an index.
        "code.repo.set_access",
        # Nor retire a whole repository in one call: a person does that in the dashboard.
        "code.repo.remove_all",
        # Group edits are a maintainer's action with loom repo-group; code.repo_group.list
        # stays callable by name.
        "code.repo_group.set",
        "code.repo_group.delete",
        # A copy rule feeds a namespace from another one under a person's name: a
        # person saves and deletes it. memory.copy_rule.list stays callable.
        "memory.copy_rule.set",
        "memory.copy_rule.delete",
        # A session must not remove a team's reviewed text: an administrator deletes a
        # skill or a revision outside the chat.
        "skill.delete",
        # A session that read a draft must not publish it: a decision on a skill is an
        # administrator's, made outside the chat.
        "skill.decide",
        # A person decides which names are one entity, from where a wrong join shows; an
        # agent reads the decisions with entity.history and tells the user.
        "entity.decide",
        # A regression suite holds the answers an agent is graded against: an agent on
        # its developer's admin token must not pull them into its context.
        "knowledge.suites.publish",
        "knowledge.suites.get",
        "knowledge.suites.list",
        # Nor does it record how it did on them, or read which cases it failed.
        "knowledge.suites.submit_results",
        "knowledge.suites.results",
        # It files a draft case (knowledge.suites.add_draft, called by name); whether
        # a draft joins the suite is a maintainer's call, made outside the chat.
        "knowledge.suites.dismiss_drafts",
    }
)


# The compiler-tier upload ops. Hidden with the rest of the ingest surface, except on a
# deployment whose uploader reaches Loom through MCP only (LOOM_MCP_CODE_UPLOAD_TOOLS=true):
# there both are callable by tool name and through loom_op, and `all` lists them by its
# own rules. No curated roster names them, so the default listings stay as they are.
_MCP_CODE_UPLOAD_OPS: frozenset[str] = frozenset({"code.scip_ingest", "code.scip_status"})


# Code-intelligence tools joining the core listing when the deployment
# enables them (LOOM_MCP_CODE_TOOLS=true). callees/impact/examples/history/map
# stay callable by name so the taught arbitration in the tool descriptions
# can reference them without spending listing budget.
_MCP_CODE_CORE_OPS: frozenset[str] = frozenset(
    {
        "code.search",
        "code.grep",
        "code.enclosing",
        "code.ask",
        "code.symbol",
        # The read shunt's redirect target ("what is in this file?"): an op
        # only the plugin can name is dark to every other agent, so it
        # spends one listing slot.
        "code.outline",
        "code.callers",
        "code.context_pack",
    }
)


# The "core" MCP toolset, the default listing: the memory loop only. Every other op
# runs through loom_op, since each listed tool is read on every turn.
_MCP_CORE_OPS: frozenset[str] = frozenset(
    {
        # Save, revise, forget, keep: the belief-revision verbs. Keep is
        # memory.set with `pinned=true`; memory.pin and memory.lock run through
        # loom_op: agents seldom call them.
        "memory.set",
        "memory.update",
        "memory.delete",
        # Refuse: the in-band "never remember X" consent verb.
        "blacklist.add",
        # Read by exact key; recall by meaning is loom_search. A key's versions
        # (memory.history) and a write over many rows (memory.apply) run through
        # loom_op: their schemas are large and agents seldom call them.
        "memory.get",
        # One-call task-context loader.
        "context.pack",
    }
)


# The "coding" MCP toolset: the coding-agent archetype's listing. A coding
# client saves, revises, reads, deletes memory, keeps a scratchpad, loads each
# task's context, and reaches the code plane; it does not open conversation
# threads, edit a profile, manage knowledge documents or namespaces, or file
# erasures. The listing is the memory-side ops below plus _MCP_CODE_CORE_OPS
# (the code tools ride the coding tier regardless of LOOM_MCP_CODE_TOOLS —
# they are its point) plus the three synthetic tools. It carries what coding
# clients actually call; everything else (memory.pin, blacklist.add,
# memory.lock, …) stays callable by name, since the transport reads
# the registry, not the roster. memory.update stays: it is the revision verb
# the descriptions and the planning bench's revision tasks name.
_MCP_CODING_OPS: frozenset[str] = frozenset(
    {
        "memory.set",
        "memory.update",
        "memory.get",
        "memory.delete",
        "working_memory.set",
        "context.pack",
        # "Is this already reported?" is a coding session's question — the
        # calibrated answer is listed where the session works, not behind a
        # second MCP entry.
        "tracker.duplicate_check",
        # So are "what introduced this crash", "is someone already doing this
        # PR" and "what does my diff break" (~1.5k listing tokens); the rest
        # of the tracker plane stays on `tracker`.
        "code.bisect_candidates",
        "code.pr_check",
        "code.impact",
        "code.read",
        "code.edit_context",
        "code.rename_plan",
    }
)


# What a coding-agent plugin's connection leaves out of the `coding` roster: the ops
# its hooks run for the session. The session-start and prompt hooks load the context
# pack, and the Stop, PreCompact and SessionEnd hooks write the working-memory note. A client that
# defers schemas still sends every listed tool's name with a session's first request,
# so the listing carries no call a hook has made. Each stays callable through
# `loom_op`, and a roster joined to `coding` that names one still lists it.
_MCP_PLUGIN_HOOK_OPS: frozenset[str] = frozenset({"context.pack", "working_memory.set"})
# The issue-search redirect asks the tracker record for duplicates. It is a code-plane
# hook that reads memory, so it runs only in a plugin that runs both planes.
_MCP_PLUGIN_BOTH_PLANES_HOOK_OPS: frozenset[str] = frozenset({"tracker.duplicate_check"})


def plugin_hook_ops(plane: str) -> frozenset[str]:
    """The ops a coding-agent plugin's hooks run where its connection lists ``plane``
    alone ('' for both planes): what its `coding` roster leaves out. A plugin installed
    for memory alone runs no issue-search redirect, so it keeps the duplicate check."""
    if plane == "memory":
        return _MCP_PLUGIN_HOOK_OPS
    return _MCP_PLUGIN_HOOK_OPS | _MCP_PLUGIN_BOTH_PLANES_HOOK_OPS


# The "tasks" toolset (wake-up layer): the task inbox plane
# for a session acting as an agent — pull and claim, post for another agent,
# finish / fail / decline / defer what it claimed, renew the lease, watch
# what it posted, read the board, find the inbox. Its own roster rather than
# a core addition: the default listing is what every connection without
# `?toolset=` pays for; a session that acts as an agent mounts `?toolset=tasks`
# (or is told to). The ops stay experimental until the ledger shows production
# callers.
_MCP_TASK_OPS: frozenset[str] = frozenset(
    {
        "task.pull",
        "task.create",
        "task.complete",
        "task.fail",
        "task.wont_do",
        "task.defer",
        "task.heartbeat",
        "task.updates",
        "task.list",
        "task.get",
        "inbox.list",
        # An orchestrator polls the state of the runs it started.
        "run.active",
        # A headless run asks a person and waits for the answer.
        "question.ask",
    }
)


# The "tracker" toolset: tracker record, bisect, PR duplicate
# check and blast radius for a session that works a failing test, a crash or
# a pull request. Its own roster, not a core addition: the coding listing is
# paid by every coding session, and a session that wants these mounts a
# second MCP entry on `?toolset=tracker`. Read-only on the tracker record
# (the ops read the mirrored tables with the namespace's credential).
_MCP_TRACKER_OPS: frozenset[str] = frozenset(
    {
        "tracker.answer",
        "tracker.binding",
        "tracker.component",
        "tracker.duplicate_check",
        "tracker.flaky",
        "tracker.item",
        "tracker.links",
        "tracker.release",
        "tracker.similar",
        "tracker.test_signal",
        "code.bisect_candidates",
        "code.pr_check",
        "code.impact",
    }
)


# The atomic surface: four memory verbs (create, read, update, delete) plus
# the run scratchpad and the run ledger. Create and update are one tool —
# memory.set under a key a read returned IS the update — and read is
# loom_search (the synthetic search tool, always listed) plus memory.get. The
# ops below plus the three synthetic tools: one verb creates and updates, so
# there is no revision split to choose between.
_MCP_ATOMIC_OPS: frozenset[str] = frozenset(
    {
        "memory.set",
        "memory.get",
        "memory.delete",
        "memory.ask",
        "working_memory.set",
        "working_memory.append",
        "run.begin",
        "run.complete",
    }
)


# Every toolset name `settings.mcp_toolset` and the per-request `?toolset=`
# override accept. An unknown value is the configured default (the same rule
# `?schema_profile=` follows — a bad value never widens or narrows silently).
MCP_TOOLSETS: tuple[str, ...] = (
    "core",
    "coding",
    "atomic",
    "tasks",
    "tracker",
    "readonly",
    "assistant",
    "all",
)
# `readonly` is a projection, not a curated roster: it lists the
# `all` surface minus every write / higher-than-viewer tool, computed in
# `_tools_descriptor` from each op's role. It is deliberately NOT in
# CURATED_TOOLSETS and NOT a value of the `op_toolsets` catalogue facet — it is
# a URL-selected view for a read-only registration, not a membership tier.
# Ops MCP serves through a hand-written synthetic descriptor listed on every
# toolset instead of the registry-derived one: the transport's listing skips
# their registry entry (the synthetic descriptor carries the tool name, text
# and schema clients already hold). The curated rosters above name only
# registry-listed ops; `op_toolsets` counts these on every listing.
SYNTHETIC_TOOL_OPS: frozenset[str] = frozenset({"search.query"})

# `assistant` is the connection a chat client investigates Loom through on a person's
# behalf: a small fixed set of reads, and nothing else is callable on it (`loom_op` and
# `loom_search` included), whatever the token would allow. It is not a curated roster:
# it never joins a `+` union, since a union would add another roster's writes. It carries
# the plane searches: `memory.search`, which the other listings hide in favour of
# `loom_search`, and `knowledge.search`, which the curated listings leave to `loom_op`.
# An investigation needs one plane's results at a time. On it every call
# names consumer `loom-assistant` (a token whose `consumer` claim names another keeps its
# claim), so usage reports leave the assistant's own reads out, and the reads that record
# usage as a side effect are told not to (`ASSISTANT_FORCED_ARGS`).
ASSISTANT_TOOLSET = "assistant"
MCP_ASSISTANT_OPS: frozenset[str] = frozenset(
    {
        # Inspect: what the namespace holds and how it is used.
        "namespace.get",
        "namespace.summary",
        "namespace.inventory",
        # What waits for a person's decision, by kind.
        "namespace.worklist",
        "memory.inspect",
        "knowledge.inspect",
        "namespace.tune",
        "namespace.taxonomy",
        "namespace.audit",
        "namespace.validate",
        "namespace.guide_get",
        "namespace.guide_history",
        "namespace.list_categories",
        "mentor.brief",
        # Loom's own guide to writing memory, which recommendations cite.
        "mentor.guide",
        # Loom's documentation, for how a feature works and how to do something.
        "help.search",
        "help.get",
        "grants.list",
        # Cited questions over memory, documents and code.
        "memory.search",
        "memory.ask",
        "memory.get",
        "memory.list",
        "memory.history",
        "memory.provenance",
        "memory.aggregate",
        "facts.traverse",
        "facts.path",
        "knowledge.search",
        "knowledge.get",
        "knowledge.list",
        "knowledge.grep",
        "code.search",
        "code.symbol",
        # Read-only SQL over the analysis allowlist, held to the namespace by ClickHouse.
        "insights.catalog",
        "insights.query",
    }
)
# Per op, the arguments an assistant call always carries, whatever the model sent: a
# search records no recall usage and an ask feeds no reinforcement, so inspecting a
# namespace does not change what it ranks. An assistant call's result is the op's full
# output, as HTTP returns it; a search leaves out its per-hit score breakdown.
ASSISTANT_FORCED_ARGS: dict[str, dict[str, object]] = {
    "memory.search": {"auto_touch": False, "explain": False},
    # `precedents: false` also keeps an answer from being stored for reuse.
    "memory.ask": {"reinforce": False, "precedents": False},
    # Five rows of one kind (`ASSISTANT_LIST_CAPS`) with every kind's `total` stay under
    # the built-in chat's default bound on one tool result
    # (`assistant_max_tool_result_chars`, 20,000) and still say how many wait.
    "namespace.worklist": {"limit": 5},
    # No ontology drafts: five of them citing five rows each nearly fill that bound, and a
    # person accepts or rejects them on the tune card, which calls namespace.tune itself.
    # No chat turn waits on the entity-type model call either.
    "namespace.tune": {"max_ontology_proposals": 0, "draft_entity_types": False},
}

# Per op, the list arguments an assistant call bounds, with the most values each takes:
# a worklist call lists one kind, so its answer stays under the tool result bound however
# many kinds the table holds.
ASSISTANT_LIST_CAPS: dict[str, dict[str, int]] = {"namespace.worklist": {"kinds": 1}}


def cap_assistant_lists(op_name: str, arguments: dict[str, object]) -> str | None:
    """Set each capped list an assistant call does not carry to an empty list, in place,
    and return the name of a list that holds more values than its cap, None when none
    does. A null is a list the call does not carry: the op would read it as every value.
    Any other value that is not a list is left for the op's validation."""
    over: str | None = None
    for name, cap in ASSISTANT_LIST_CAPS.get(op_name, {}).items():
        if arguments.get(name) is None:
            arguments[name] = []
        value = arguments[name]
        if isinstance(value, list) and len(value) > cap:
            over = over or name
    return over


def capped_list_properties(op_name: str, properties: dict[str, Any]) -> dict[str, Any]:
    """The `properties` of an assistant tool's input schema with each capped list shown
    as an array of at most its cap and no null alternative: the connection sets a list
    the call does not carry to an empty one."""
    out = dict(properties)
    for name, cap in ASSISTANT_LIST_CAPS.get(op_name, {}).items():
        shown = out.get(name)
        if not isinstance(shown, dict):
            continue
        arrays = [c for c in shown.get("anyOf", [shown]) if c.get("type") == "array"]
        if arrays:
            out[name] = {**arrays[0], "maxItems": cap}
    return out


# Arguments no assistant call keeps: a call's own `run_id` would file its ledger and
# exposure rows under a run of the model's choosing, not the answer's (`X-Loom-Run-Id`),
# and the answer's citations are checked by the answer's run. On memory.search it is
# also a filter (rows written under one run): the assistant gives that recall up, since
# an answer is about a namespace, not about one agent's run.
ASSISTANT_DROPPED_ARGS: frozenset[str] = frozenset({"run_id"})


# The assistant reads of one writer's rows: they match the writer exactly, so a call that
# names no `agent` is refused, and the listing marks it required.
ASSISTANT_NAMED_AGENT_OPS: frozenset[str] = frozenset({"memory.aggregate", "memory.provenance"})


def is_assistant(toolset: str | None) -> bool:
    """Whether a connection's ``?toolset=`` is the assistant toolset."""
    return toolset_parts(toolset) == (ASSISTANT_TOOLSET,)


# How an assistant answer's tool calls bear on its label (server/assistant/domain/support.py):
# a call to a CITABLE op returns rows the answer can cite and the citation check verifies; an
# UNCITABLE op's output (counts, findings) has no citation form; a NO_NAMESPACE_DATA
# op returns Loom's own guide, documentation or catalog, never the namespace's data. Every
# assistant op is in exactly one (tests/unit/test_assistant_support.py).
ASSISTANT_CITABLE_OPS: frozenset[str] = frozenset(
    {
        "memory.search",
        "memory.ask",
        "memory.get",
        "memory.list",
        "memory.inspect",
        "memory.history",
        "knowledge.search",
        "knowledge.get",
        "knowledge.list",
        "knowledge.grep",
        "code.search",
        "code.symbol",
        "insights.query",
    }
)
ASSISTANT_NO_NAMESPACE_DATA_OPS: frozenset[str] = frozenset(
    {"mentor.guide", "insights.catalog", "help.search", "help.get"}
)
ASSISTANT_UNCITABLE_OPS: frozenset[str] = (
    MCP_ASSISTANT_OPS - ASSISTANT_CITABLE_OPS - ASSISTANT_NO_NAMESPACE_DATA_OPS
)

# Whether an assistant op's call found anything, as its ledger row records it (event_args):
# the output lists whose summed length is `out_hits` (a dotted name reaches into a nested
# object). An op left out reports a miss as `found: false` (`out_found`) or always returns
# data; tests/unit/test_assistant_support.py holds every op to one of the three.
ASSISTANT_FOUND_FIELD: dict[str, tuple[str, ...]] = {
    "memory.search": ("results",),
    "memory.ask": ("results",),
    "memory.list": ("entries",),
    # The subject's own and read rows (its counts come with them either way).
    "memory.inspect": ("own.newest", "others.newest"),
    "memory.history": ("rows",),
    "memory.aggregate": ("rows",),
    "facts.traverse": ("nodes",),
    "knowledge.search": ("results",),
    # A folder's subfolders are finds too.
    "knowledge.list": ("rows", "prefixes"),
    "knowledge.grep": ("lines",),
    "knowledge.inspect": ("listed",),
    "code.search": ("results",),
    # A fuzzy candidate is no find; a presence answer is.
    "code.symbol": ("definitions", "presence"),
    "insights.query": ("rows",),
    "help.search": ("hits",),
    "grants.list": ("rows",),
    "namespace.audit": ("findings",),
    "namespace.validate": ("findings",),
    "namespace.tune": ("proposals",),
    "namespace.guide_history": ("revisions",),
    "namespace.list_categories": ("categories",),
    "namespace.taxonomy": ("tags",),
    "namespace.summary": ("type_counts",),
    # A call that names no kind answers the totals alone: a kind is a find when
    # something of it waits (`event_args._found_rows`).
    "namespace.worklist": ("kinds",),
}


def assistant_ops() -> list[Operation]:
    """The ops the assistant toolset lists, in registry order: its fixed set of reads,
    whatever their maturity or the code tools flag. The agent definition names these."""
    from server.operations.registry import ALL_OPERATIONS

    return [op for op in ALL_OPERATIONS if op.name in MCP_ASSISTANT_OPS and op.read_only]


# The tiers whose roster is a fixed frozenset (everything else is `all`).
CURATED_TOOLSETS: frozenset[str] = frozenset({"core", "coding", "atomic", "tasks", "tracker"})


# One MCP entry may list the union of curated rosters — `?toolset=coding+tracker`
# is the coding listing plus the tracker plane, paid for on purpose by the
# session that mounts it. Only curated rosters join (`all`,
# `readonly` and `assistant` are whole surfaces); an unknown part makes the whole value
# unknown, so a typo never widens a listing silently.
def toolset_parts(toolset: str | None) -> tuple[str, ...]:
    """The lower-cased, de-duplicated parts of a toolset value, in the order
    given (the first part drives tier-specific descriptions)."""
    out: list[str] = []
    # `+` is the documented separator; a query string decodes an unescaped `+`
    # to a space, and a comma is what a hand-typed URL tends to carry, so all
    # three split.
    for part in re.split(r"[+ ,]+", str(toolset or "").lower()):
        part = part.strip()
        if part and part not in out:
            out.append(part)
    return tuple(out)


def is_toolset(toolset: str | None) -> bool:
    """Whether a value names a listing: one of MCP_TOOLSETS, or a `+` union
    of two or more curated rosters."""
    parts = toolset_parts(toolset)
    if len(parts) == 1:
        return parts[0] in MCP_TOOLSETS
    return len(parts) > 1 and all(p in CURATED_TOOLSETS for p in parts)


def canonical_toolset(toolset: str | None) -> str:
    """The value as the listing names it: parts lower-cased, de-duplicated,
    joined with `+` (`Coding+Tracker+coding` → `coding+tracker`)."""
    return "+".join(toolset_parts(toolset))


def is_curated(toolset: str) -> bool:
    """Whether every part of the value is a curated roster (a fixed set)."""
    parts = toolset_parts(toolset)
    return bool(parts) and all(p in CURATED_TOOLSETS for p in parts)


def curated_roster(
    toolset: str, *, code_tools: bool, hook_ops: frozenset[str] = frozenset()
) -> frozenset[str] | None:
    """The op names a curated toolset lists, or ``None`` for ``all``.

    ``core`` gains the code tools with the deployment flag; ``coding`` always
    carries them; ``atomic`` never does. A `+` union lists the union of its
    parts' rosters. ``hook_ops`` are the ops a coding-agent plugin's hooks run
    (`plugin_hook_ops`), which its connection's ``coding`` roster leaves out.
    """
    parts = toolset_parts(toolset)
    if len(parts) > 1:
        rosters = [curated_roster(p, code_tools=code_tools, hook_ops=hook_ops) for p in parts]
        if any(r is None for r in rosters):
            return None
        return frozenset().union(*[r for r in rosters if r is not None])
    toolset = parts[0] if parts else toolset  # the normalised spelling
    if toolset == "atomic":
        return _MCP_ATOMIC_OPS
    if toolset == "tasks":
        return _MCP_TASK_OPS
    if toolset == "tracker":
        return _MCP_TRACKER_OPS
    if toolset == "coding":
        return (_MCP_CODING_OPS - hook_ops) | _MCP_CODE_CORE_OPS
    if toolset == "core":
        return _MCP_CORE_OPS | _MCP_CODE_CORE_OPS if code_tools else _MCP_CORE_OPS
    return None


def hidden_from_mcp(name: str, *, code_upload_tools: bool) -> bool:
    """Whether MCP neither lists nor calls the op named ``name``: a hidden op, less the
    compiler-tier upload ops on a deployment that serves them (``code_upload_tools``)."""
    if code_upload_tools and name in _MCP_CODE_UPLOAD_OPS:
        return False
    return name in _MCP_HIDDEN_OPS


def listed_under_all(op: Operation, *, code_upload_tools: bool = False) -> bool:
    """Whether a `tools/list` on ``all`` carries ``op``: never a hidden op,
    always a synthetic tool, else the stable surface plus every op the core
    (code tools included) or atomic roster names regardless of maturity, so
    core ⊆ all holds. The experimental remainder stays callable by name.
    The `code.*` ops also need the code tools flag; the listing applies it.
    ``code_upload_tools`` is the deployment's switch for the compiler-tier upload
    ops, which the listing passes; the catalogue describes the default, off."""
    if hidden_from_mcp(op.name, code_upload_tools=code_upload_tools):
        return False
    if op.name in SYNTHETIC_TOOL_OPS or op.maturity == "stable":
        return True
    return op.name in _MCP_CORE_OPS or op.name in _MCP_CODE_CORE_OPS or op.name in _MCP_ATOMIC_OPS


def op_toolsets(name: str) -> list[str]:
    """Every toolset whose listing carries the op named ``name`` (the
    catalogue's ``toolsets`` facet): ``all`` when `listed_under_all`,
    ``core`` (with the code tools flag for a code op), ``coding``,
    ``atomic``, ``tasks``, ``tracker``, ``assistant``. A hidden op is on the
    assistant roster or nowhere; an unknown op is nowhere. Sorted for a stable
    wire shape."""
    from server.operations.registry import OPERATIONS_BY_NAME

    op = OPERATIONS_BY_NAME.get(name)
    if op is None:
        return []
    if name in _MCP_HIDDEN_OPS:
        return [ASSISTANT_TOOLSET] if name in MCP_ASSISTANT_OPS else []
    if name in SYNTHETIC_TOOL_OPS:
        return sorted({"all", *CURATED_TOOLSETS})
    out: set[str] = set()
    if listed_under_all(op):
        out.add("all")
    if name in _MCP_CORE_OPS or name in _MCP_CODE_CORE_OPS:
        out.add("core")
    if name in _MCP_CODING_OPS or name in _MCP_CODE_CORE_OPS:
        out.add("coding")
    if name in _MCP_ATOMIC_OPS:
        out.add("atomic")
    if name in _MCP_TASK_OPS:
        out.add("tasks")
    if name in _MCP_TRACKER_OPS:
        out.add("tracker")
    if name in MCP_ASSISTANT_OPS:
        out.add(ASSISTANT_TOOLSET)
    return sorted(out)


def resolve_toolset(requested: str | None, configured: str | None) -> str:
    """The toolset a listing uses: the per-request ``?toolset=`` override when
    it names a known toolset, else the deployment's ``settings.mcp_toolset``,
    else ``core``. An unknown value on either side falls through — a bad
    query string never widens or narrows the listing silently (the rule
    ``?schema_profile=`` follows)."""
    configured_l = canonical_toolset(configured or "core")
    if not is_toolset(configured_l):
        configured_l = "core"
    requested_l = canonical_toolset(requested)
    return requested_l if requested_l and is_toolset(requested_l) else configured_l
