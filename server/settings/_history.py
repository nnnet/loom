"""Every change to a setting's default, with the release that ships it and why.

A default is behaviour: every deployment that never set the variable changes with
it. `tests/unit/test_settings_defaults.py` replays this list over the pinned
defaults in `tests/unit/snapshots/settings_defaults.json` and fails on a default
that changed without an entry here. The configuration reference lists them.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class DefaultChange:
    # The Loom release that ships the new default: the next release when the change
    # lands on main, since pyproject.toml still names the release already out.
    version: str
    name: str
    old: Any
    new: Any
    why: str


# Oldest first.
DEFAULT_CHANGES: tuple[DefaultChange, ...] = (
    DefaultChange(
        version="1.0.0",
        name="extraction_queue_max_attempts",
        old=3,
        new=8,
        why=(
            "A failed replay now waits 15 s, 1, 5, then 30 minutes before the next attempt, "
            "and an unreachable provider spends none: eight attempts span about two hours "
            "instead of three back to back."
        ),
    ),
    DefaultChange(
        version="1.2.0",
        name="clickstack_user_id_keys",
        old="user_id,user.id,enduser.id",
        new="user_id,user.id,enduser.id,loom.user_id,langfuse.user.id",
        why=(
            "A user-scoped ClickStack erasure also matches the user-id keys Loom's own "
            "child spans carry, so they are erased with the request span. A deployment "
            "that sets the variable keeps its own list and should add both keys."
        ),
    ),
    DefaultChange(
        version="1.2.0",
        name="knowledge_ingest_interval_seconds",
        old=2,
        new=0,
        why=(
            "The ingest worker takes the next job as soon as one ends instead of waiting "
            "2 s after every job, so a queue of small documents drains at the speed of its "
            "jobs; a pass that finds no job still waits "
            "`LOOM_KNOWLEDGE_INGEST_IDLE_INTERVAL_SECONDS`."
        ),
    ),
    DefaultChange(
        version="1.3.0",
        name="mcp_always_load_tools",
        old="code.search,code.symbol",
        new="",
        why=(
            "Leave tool loading to the host so sessions do not need unused code schemas "
            "upfront. Set an explicit operation list to request eager loading."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="mcp_always_load_tools",
        old="",
        new="search.query,code.search,code.symbol,loom_op",
        why=(
            "Expose search and operation discovery without a preliminary tool lookup; "
            "other schemas stay under client discovery. An explicit list selects entrypoints, "
            "and an empty value leaves loading to the host."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="code_ask_token_budget",
        old=4000,
        new=0,
        why=(
            "Return selected retrieval context without an implicit token cap; "
            "positive values opt in to a cap."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="code_result_lessons_tokens",
        old=250,
        new=0,
        why=(
            "Return selected retrieval context without an implicit token cap; "
            "positive values opt in to a cap."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="memory_ask_code_symbol_token_budget",
        old=400,
        new=0,
        why=(
            "Return selected retrieval context without an implicit token cap; "
            "positive values opt in to a cap."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="memory_ask_code_search_token_budget",
        old=1400,
        new=0,
        why=(
            "Return selected retrieval context without an implicit token cap; "
            "positive values opt in to a cap."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="code_review_brief_rationale_tokens",
        old=250,
        new=0,
        why="Return selected review rationale without an implicit token cap.",
    ),
    DefaultChange(
        version="1.4.0",
        name="mcp_always_load_tools",
        old="search.query,code.search,code.symbol,loom_op",
        new="search.query,code.search,code.symbol,code.grep,loom_op",
        why=(
            "Make literal code search callable without a preliminary tool lookup. "
            "An explicit list still replaces the defaults; an empty value leaves "
            "loading to the host."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="mcp_always_load_tools",
        old="search.query,code.search,code.symbol,code.grep,loom_op",
        new="auto",
        why=(
            "Keep source lookups upfront on the coding toolset. General search and the "
            "dispatcher are available through discovery. Other toolsets retain their "
            "entrypoints. Explicit lists and empty values retain their meaning."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="code_ingest_enabled",
        old=False,
        new=True,
        why=(
            "A configured repository is fetched and indexed after every push without a "
            "setting: a deployment that never set the variable starts polling its "
            "repositories and embedding what changed. A deployment that indexes only "
            "when CI calls `code.refresh` sets it to false."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="code_search_medium_risk_from",
        old=0.4,
        new=0.35,
        why=(
            "code.search's `retrieval_confidence` is computed on a new scale: the vector "
            "leg's best cosine read between the embedder's calibrated abstain threshold "
            "and its cosine of a confident hit. On it about half of the measured prompts "
            "sent to another repository's index scored under 0.35. A deployment that set "
            "the variable for the old scale should unset it."
        ),
    ),
    DefaultChange(
        version="1.4.0",
        name="code_search_low_risk_from",
        old=0.55,
        new=0.7,
        why=(
            "On the new `retrieval_confidence` scale low risk starts close to the cosine "
            "of a confident hit. A prompt about other code usually scores lower; about "
            "one in five sent to another repository's index still read low. A deployment "
            "that set the variable for the old scale should unset it, and one that set "
            "the plugins' `LOOM_PROMPT_PACK_MIN_CONF` should pick a value on the new scale."
        ),
    ),
    DefaultChange(
        version="1.5.0",
        name="namespace_autoregister_skip_prefixes",
        old="namespace.,code.,admin.,ops.,grants.,policy.,blacklist.,erasure.",
        new="namespace.,code.,admin.,ops.,grants.,policy.,blacklist.,erasure.,stewardship.",
        why=(
            "A refused `stewardship.assign` on a name nobody registered no longer registers "
            "the namespace: assigning a steward is an act on a namespace, as a grant is. A "
            "deployment that sets the variable keeps its own list and should add "
            "`stewardship.`."
        ),
    ),
    DefaultChange(
        version="1.5.0",
        name="pg_pool_min_size",
        old=2,
        new=0,
        why=(
            "A process opens its pooled Postgres connections when it first needs them, so "
            "a cell's connection budget counts the most each process can open, not the "
            "ones it keeps idle. The first statement after an idle spell pays the connect."
        ),
    ),
    DefaultChange(
        version="1.5.0",
        name="observe_skip_tools",
        old=(
            "mcp__loom__*,mcp__plugin_loom*,loom_memory_*,loom_knowledge_*,loom_search,"
            "loom_observe*,loom_procedure_*,loom_context_*,loom_ask,ToolSearch,ListAgents,"
            "ListMcpResourcesTool,ReadMcpResourceTool,ReadMcpResourceDirTool,AskUserQuestion,"
            "TodoWrite,Skill,EnterPlanMode,ExitPlanMode,EnterWorktree,ExitWorktree"
        ),
        new=(
            "mcp__loom__*,mcp__plugin_clickhouse-loom*,mcp__plugin_loom*,loom_memory_*,"
            "loom_knowledge_*,loom_search,loom_observe*,loom_procedure_*,loom_context_*,"
            "loom_ask,ToolSearch,ListAgents,ListMcpResourcesTool,ReadMcpResourceTool,"
            "ReadMcpResourceDirTool,AskUserQuestion,TodoWrite,Skill,EnterPlanMode,"
            "ExitPlanMode,EnterWorktree,ExitWorktree"
        ),
        why=(
            "Claude Code names this plugin's tools mcp__plugin_clickhouse-loom_loom__*, "
            "which mcp__plugin_loom* does not match. mcp__plugin_loom* stays, so "
            "mcp__plugin_loom_loom__* from the Codex plugin and from a Claude Code "
            "install recorded as loom@loom is still stored content-less. A deployment "
            "that sets LOOM_OBSERVE_SKIP_TOOLS keeps its own list and should add "
            "mcp__plugin_clickhouse-loom*."
        ),
    ),
    DefaultChange(
        version="1.5.0",
        name="conversation_search_excerpt_chars",
        old=240,
        new=200,
        why=(
            "A centred 200-character excerpt carries the match; the prompt budget holds more turns."
        ),
    ),
    DefaultChange(
        version="1.5.0",
        name="pg_held_writes_per_namespace",
        old=0,
        new=1000,
        why=(
            "Under the Postgres authority a write the embedder or the admission deadline "
            "stops is now held and admitted later, instead of answering 503: a namespace "
            "holds up to 1,000, once every live replica runs a build that admits held writes. "
            "Set 0 to answer 503 as before; a value above 0 set in the environment stops a "
            "replica of a build that accepts only 0 from starting."
        ),
    ),
    DefaultChange(
        version="1.5.0",
        name="pg_held_writes_per_org",
        old=0,
        new=10000,
        why=(
            "An org holds up to 10,000 writes across its namespaces, with the per-namespace "
            "bound. Set 0 to hold none."
        ),
    ),
)
