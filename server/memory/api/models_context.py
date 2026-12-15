"""Context packing operations.

`context.pack` builds the bounded context an agent loads at the start of
a session or a task: editable working memory, always-loaded profile,
relevant durable memories, matching procedures, and optional knowledge /
conversation snippets.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import (
    BaseModel,
    Field,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    model_serializer,
)

from server.code.domain.event_coverage import EventCoverage, OutOfDateGap
from server.core.naming import SENTINEL
from server.knowledge.api.models_discussion import DiscussionHit
from server.memory.api.models_common import IdentityName, _Identity
from server.memory.domain.event_refs import EventFlag
from server.memory.domain.use_guidance import UseGuidance
from server.operations.base import MCP_HIDDEN


class ContextPackInput(_Identity):
    # The user the pack reads for; "-" reads every user in the memories, profile,
    # procedures, runs and other_namespaces sections, and the rows filed under no user
    # in the stack and working-memory sections.
    user_id: IdentityName = Field(default=SENTINEL)
    # The session that reads: its rows fill the stack and working-memory sections ("-":
    # the rows under no session), and bound the memories, decisions and procedures
    # sections only when `read_scope` is "own_session".
    session_id: IdentityName = Field(default=SENTINEL)
    query: str = Field(
        default="",
        description="Optional task/question used to select relevant memories and docs.",
    )
    situation: str = Field(
        default="",
        description="Optional situation description used to match procedures.",
    )
    # Exploration rate for the procedures section; None = 0 (never). With
    # probability `rate` the top-matched procedure is withheld and named in
    # `procedure_keys_withheld` instead of `procedure_keys`.
    procedure_explore_rate: float | None = Field(
        default=None, ge=0.0, le=1.0, json_schema_extra=MCP_HIDDEN
    )
    # Size cap of the rendered pack in tokens (about 4 characters each), not counting
    # the `skills` section, which adds at most 200 tokens, the `other_namespaces`
    # section, which adds at most 400, and the `taken_up_memories` section, which adds
    # at most 300; a longer pack is cut and `truncated` is set. No other section is
    # shorter with those three than without.
    token_budget: int = Field(default=2000, ge=200, le=12000)
    # How many hits each search-backed section asks for (procedures and the stack's
    # knowledge layer cap it at 5).
    top_k: int = Field(default=5, ge=1, le=20)
    # Memory keys the caller already holds, for a pack with a `query`: the search behind the
    # memories and decisions sections drops them before it cuts its `top_k` hits, so the
    # next hits take their places.
    exclude_keys: list[str] = Field(
        default_factory=list, max_length=200, json_schema_extra=MCP_HIDDEN
    )
    # Same semantics as memory.search.read_scope; binds to this op's user_id /
    # session_id. The token's claim is the ceiling.
    read_scope: Literal["namespace", "own_user", "own_session"] = "namespace"
    namespace_scope: Literal["taken_up"] | None = Field(
        default=None,
        description=(
            "'taken_up': the memories recalled for `query` come with a `taken_up_memories` "
            "section, the matching accepted memories of the first three namespaces the "
            "caller took up; at most 300 tokens on top of token_budget. Unset: the "
            "deployment's default scope."
        ),
        json_schema_extra=MCP_HIDDEN,
    )
    # Section budgets and search recipe, with no LLM call in any mode: `startup` (fast
    # recall; with no query it serves pins and recent memories), `task` and `handoff`
    # (balanced), `debug` (quality). The recipe sets the search planes, never LLM steps.
    mode: Literal["startup", "task", "debug", "handoff"] = "task"
    # Add a `knowledge` section of matching document chunks; needs a `query`.
    include_knowledge: bool = False
    # Add a `conversations` section of past-session turns that match the query's rare words
    # (two in one turn, one with `history_cue`); needs a `query`.
    include_conversations: bool = False
    # The query asks about past sessions ("why did we", "last time"): the `conversations`
    # section drops the cue's own words and needs one rare word in a turn, not two.
    history_cue: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # The runs manifest — one line per recent session of this
    # identity (date, run status and goal, tool calls by kind with errors,
    # files touched, digest), newest first, `runs_limit` rows. The
    # shortlist an agent reads before it opens a session with
    # memory.evidence or memory.digests. Three indexed reads, no model.
    include_runs: bool = False
    # How many recent sessions the runs manifest lists when `include_runs` is set (1-50).
    runs_limit: int = Field(default=12, ge=1, le=50)
    # Widen the memories search's reranker pool with 20 recent candidates;
    # no effect without a reranker.
    include_chunks: bool = False
    # Per-section token budgets that override the mode's defaults, keyed by
    # section name; a section never gets fewer than 80 tokens.
    section_token_budgets: dict[str, int] = Field(
        default_factory=dict, json_schema_extra=MCP_HIDDEN
    )
    # Optional caller-specified block ordering. Values are section names: skills,
    # other_namespaces, working_memory, profile, namespace_health, namespace_guide,
    # mentor, memory_stack, memories, taken_up_memories, procedures, decisions,
    # knowledge, conversations, runs. Empty keeps Loom's default ordering. An order that
    # puts a section ahead of skills or other_namespaces lets the pack's cut fall inside
    # them; taken_up_memories follows memories by default, and the cut can fall inside it.
    block_order: list[str] = Field(
        default_factory=list, max_length=16, json_schema_extra=MCP_HIDDEN
    )
    # The caller's own session bookmark (`session:<project>`,
    # the plugin's Stop-hook note). Set, the pack leaves out every OTHER
    # project's `session:*` bookmark, so the agent-scope layer does not serve
    # one repository's goal, tree and last reply to a session in another.
    session_block: str = Field(default="", max_length=80, json_schema_extra=MCP_HIDDEN)
    # Restrict the pack to these sections. Empty = every section the mode allows.
    # A caller that already holds the session primer asks for memories, decisions, procedures.
    # `skills` lists the published skills of this namespace and of the namespaces the
    # caller took up, one line a skill.
    only_sections: list[
        Literal[
            "working_memory",
            "memory_stack",
            "profile",
            "memories",
            "procedures",
            "decisions",
            "knowledge",
            "conversations",
            "runs",
            "namespace_health",
            "namespace_guide",
            "mentor",
            "other_namespaces",
            "skills",
        ]
    ] = Field(default_factory=list, max_length=14)
    # Decision-typed hits leave the memories block and render as their own
    # tagged <decisions> section carrying the structured record (scenario,
    # outcome, realized outcome). Same search, one more plane on the wire.
    include_decisions: bool = True
    # Keep only memory rows that a person other than their writer attested at their current
    # content. The `memories` and `decisions` sections are filtered, and so is
    # `taken_up_memories`; every other section is left out and named in `section_meta` and
    # in the last line of `rendered`.
    reviewed_only: bool = False
    # How long the caller waits for the answer, in ms (0 = no deadline): a section still
    # running after three quarters of it is left out, and the answer says `partial`.
    deadline_ms: int = Field(default=0, ge=0, le=60000, json_schema_extra=MCP_HIDDEN)
    # A startup pack also counts the caller's memories kept for one session or branch of
    # this repository (`x-loom-repo`) that ended since this time (`scoped_ended`): the
    # plugin sends when it last printed that count or was answered none. It asks again a
    # week after either at the earliest. None = no count.
    scoped_ended_since: datetime | None = Field(default=None, json_schema_extra=MCP_HIDDEN)
    # Set only by a session-start hook that prints the "Loom: needs attention" section.
    # With mode "startup" and an X-Loom-Repo header, the pack carries `out_of_date` and
    # leaves the memories it lists out of its own sections, because the hook prints them
    # in slot 1. The MCP transport always sends false.
    attention_slot: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)


class ScopedEnded(BaseModel):
    # How many ended, and the newest five distinct keys.
    count: int = 0
    keys: list[str] = Field(default_factory=list)


class OutOfDateItem(BaseModel):
    """One of the caller's own out-of-date memories, as slot 1 prints it."""

    memory_key: str
    memory_id: str
    # 'Out of date: project/auth-refactor "Auth refactor in progress; …" — PR #4127 merged
    # 2026-12-09.', at most 128 characters.
    line: str
    event: EventFlag


class OutOfDateSlot(BaseModel):
    """Slot 1 of the plugins' "Loom: needs attention" section: the caller's own memories of
    the checkout's repository that a merged or closed PR or issue made out of date, or why
    none can be checked."""

    # What slot 1 prints, newest event first: one under the Codex client, else two.
    items: list[OutOfDateItem] = Field(default_factory=list)
    # The caller's own out-of-date memories of this repository, at most 50. Those not in
    # `items` stay in the pack's sections with their label.
    total: int = 0
    # The line under the items: when to ask the user and how to keep one; "" with no item.
    instruction: str = ""
    # Why out-of-date checks are off or partial and who fixes it: set only when `items` is
    # empty, coverage is not on, a fix exists, and a memory here names this repository's
    # PRs or issues or no such ref can exist yet.
    gap: OutOfDateGap | None = None
    # The coverage of the header's repository; one the caller may not read reads as one
    # not indexed here.
    coverage: EventCoverage


class ContextBlock(BaseModel):
    label: str
    section: str
    rendered: str
    tokens_estimate: int
    citations: list[str] = Field(default_factory=list)
    priority: int = 0
    truncated: bool = False
    source_count: int = 0


class ContextUseGuidance(BaseModel):
    @model_serializer(mode="wrap")
    def _omit_unchanged(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if self.upstream_changed is None:
            data.pop("upstream_changed", None)
        return data

    section: str
    citation: str
    item_index: int = Field(description="Zero-based item index within the rendered section.")
    use_guidance: UseGuidance
    # True when a memory the item rests on changed after it was written or last
    # confirmed (its line prints `(upstream changed: …)`); off the wire otherwise.
    upstream_changed: bool | None = None


class ContextDiscussion(BaseModel):
    """Who said the passage a pack line cites from a meeting or chat, and when."""

    section: str = Field(description="The rendered section the item is in (`knowledge`).")
    citation: str = Field(description="The citation the item's line prints in its bracket.")
    item_index: int = Field(description="Zero-based item index within the rendered section.")
    discussion: DiscussionHit = Field(
        description="Who said the passage the item cites and when: the meeting's or chat's "
        "fields and its first and last cited turns, their char ranges in the passage."
    )


class ContextPackOutput(BaseModel):
    # The (namespace, memory_key) of each stored row whose item line `rendered` still
    # holds, which the op records as served to the agent. Private, never on the wire.
    _served_rows: list[tuple[str, str]] = PrivateAttr(default_factory=list)
    # What a read receipt records for the lines `rendered` still holds
    # (`read_receipts.Item`): a row printed from a search hit at that hit's version, and
    # the document passage of a knowledge line, which is no served row. Private, never
    # on the wire.
    _served_items: list[Any] = PrivateAttr(default_factory=list)

    # The pack as one text: each non-empty section in a `<name>` tag, in block order,
    # cut to `token_budget` plus the `skills`, `other_namespaces` and `taken_up_memories`
    # sections (at most 200, 400 and 300 tokens).
    rendered: str
    # Each section's body by name, in block order; sections that rendered nothing are absent.
    sections: dict[str, str]
    # One entry per non-empty section: label, body, token estimate, citations,
    # source count, and `priority` (its position in block order).
    blocks: list[ContextBlock] = Field(default_factory=list)
    use_guidance: list[ContextUseGuidance] = Field(
        default_factory=list,
        description="Guidance for the cited items retained in the rendered pack.",
    )
    discussion: list[ContextDiscussion] = Field(
        default_factory=list,
        description="Who said each retained item cited from a meeting or chat, and when.",
    )
    # Per-section details by name: source count, citations, whether it was cut, its
    # size, its token budget and fill ratio (above 1.0 means it was cut). The
    # `other_namespaces` entry also names the `namespaces` it serves, the ones whose
    # pinned rows did not all fit (`pins_cut`) and its `added_chars`, the characters
    # the pack may exceed `token_budget * 4` by. The `skills` entry carries its own
    # `added_chars`, and `left_out`, the listed skills that have no line. The
    # `taken_up_memories` entry, the third section served on top of the budget (at most
    # 300 tokens), carries its own `added_chars`, the `namespaces` of its lines and the
    # taken-up `namespaces_skipped`, the ones after the third and, with no `user_id`, those
    # of the first three past `search_scope_ceiling_rows`.
    section_meta: dict[str, dict[str, Any]] = Field(default_factory=dict)
    # How many sections rendered something.
    section_count: int
    # True when any section, or the whole pack, was cut to its budget.
    truncated: bool = False
    # Echo of the input `token_budget`.
    token_budget: int
    # Echo of the input `mode`.
    mode: str = "task"
    # Budget pressure. `tokens_estimate` is the rendered
    # pack's size on the same estimator the blocks use, the `skills`,
    # `other_namespaces` and `taken_up_memories` sections included; `fill_ratio` is the
    # size without those three over `token_budget`. A harness that watches the ratio climb across
    # sessions knows the always-loaded sections are due a rewrite before the
    # pack starts truncating: a size trigger exposed as a number instead of
    # acted on server-side.
    tokens_estimate: int = 0
    # The pack's tokens without the `skills`, `other_namespaces` and `taken_up_memories`
    # sections (the third at most 300 tokens) over `token_budget`, to three places: the
    # same figure with and without them.
    fill_ratio: float = 0.0
    # The leading run of `rendered` that does not depend on `query` or
    # `situation` — the same bytes for every question this identity asks
    # until its working memory, profile or pins change. A consumer places
    # its provider cache breakpoint after `stable_prefix_chars`; the hash
    # tells it whether the prefix moved without diffing.
    stable_sections: list[str] = Field(default_factory=list)
    # Length in characters of that prefix of `rendered`; 0 when the first section
    # depends on the query.
    stable_prefix_chars: int = 0
    # SHA-256 of the stable prefix; empty when `stable_prefix_chars` is 0.
    stable_hash: str = ""
    # Procedures the pack put in front of the agent: the
    # "shown" side of the ledger a utility needs. Rides agent_events as
    # out_procedure_keys so a judged session outcome can find what it saw.
    procedure_keys: list[str] = Field(default_factory=list)
    # Procedures the pack matched and deliberately withheld:
    # the "not shown" side of the same ledger. Rides agent_events as
    # out_procedure_keys_withheld.
    procedure_keys_withheld: list[str] = Field(default_factory=list)
    # True when `deadline_ms` stopped a section: the pack holds the sections that
    # finished by then.
    partial: bool = False
    # The deadline and the sections it left out (`deadline 3000 ms: procedures not
    # finished`); empty when `partial` is false.
    partial_reason: str = ""
    # The caller's session and branch memories that ended since `scoped_ended_since`;
    # None when the request sent no such time, is not a startup pack, or the count was
    # not read in time.
    scoped_ended: ScopedEnded | None = None
    # Slot 1 of the plugins' "Loom: needs attention" section: set only on a startup pack
    # that sets `attention_slot` and carries an X-Loom-Repo header; null otherwise.
    out_of_date: OutOfDateSlot | None = None
