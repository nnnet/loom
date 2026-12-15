"""Decisions as first-class records.

`decision.record` writes a typed `decision` record (built-in schema), a
searchable memory row under the same key, and causal edges to what led to it.
`decision.precedents` is semantic search over past decisions, optionally
within a category. `decision.chain` walks caused / influenced / derived_from /
depends_on edges upstream (what led here or what it rests on) and downstream (what
this led to or what rests on it).
`decision.outcome` records what actually happened and credits the memories
the deciding run relied on. `decision.review` is a person's confirmation of a decision,
or its withdrawal. Handlers: server/memory/app/decision.py, and
server/memory/app/decision_review.py for decision.review.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.core.naming import SENTINEL
from server.knowledge.api.models_knowledge import NamedNamespaces
from server.memory.api.models_common import FileRefs, IdentityName
from server.memory.api.models_trust import Confirmation, DecisionTrustOut, QuoteOut
from server.memory.api.models_upstream import NotLive, SettledNote
from server.memory.domain.decision_schema import Stage
from server.memory.domain.provenance import DeclaredSourceClass
from server.memory.domain.review_state import MAX_NOTE_CHARS
from server.operations.base import MCP_HIDDEN


class DecisionRecordInput(BaseModel):
    org: str
    namespace: str
    agent: str
    user_id: IdentityName = Field(default=SENTINEL)
    session_id: IdentityName = Field(default=SENTINEL)
    # The run this decision was made in (run.begin). Joins the decision to the
    # ledger and lets decision.outcome credit the memories the run relied on.
    run_id: str = Field(default=SENTINEL)
    # category + scenario identify the decision: re-deciding the same scenario
    # supersedes the earlier record (history keeps it).
    category: str = Field(min_length=1, max_length=120)
    # The situation that needed deciding; `decision.precedents` matches a query against
    # the decision's statement, which opens with the scenario.
    scenario: str = Field(min_length=1, max_length=2000)
    # Why this outcome was chosen.
    reasoning: str = Field(min_length=1, max_length=4000)
    # What was decided.
    outcome: str = Field(min_length=1, max_length=1000)
    # What was considered and not chosen — the field every "why not X"
    # question needs and most decision logs omit. The record keeps each one up to 300
    # characters, a longer one cut at a space (or between two CJK characters) and ending
    # in "…".
    alternatives: list[str] = Field(default_factory=list, max_length=10)
    # The decider's confidence, 0-1; 0 records none (the memory row and edges then
    # carry 1.0).
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    # "decided" (default), or "proposed" for an option put forward and not yet chosen or
    # built (a proposal, a plan, an action item); unrelated to memory.set's `proposed`, a
    # fact on trial. A proposed decision's statement reads "Proposed ..." instead of
    # "Decided ...", and its row is tagged `decision:proposed`; recording it again as
    # "decided", or recording its outcome with decision.outcome, drops both.
    stage: Stage = "decided"
    # Who decided, a person or an agent; "" records the calling `agent`.
    decision_maker: str = Field(default="", max_length=200)
    # What prompted the decision; never flagged. Each key becomes a `caused` edge
    # (memory.link) with this call as its evidence. Direction: cause → this decision.
    caused_by: list[str] = Field(default_factory=list, max_length=20)
    # What shaped the decision without causing it; never flagged. Each key becomes an
    # `influenced` edge.
    influenced_by: list[str] = Field(default_factory=list, max_length=20)
    # Memory keys of facts that must stay true for this decision to hold: when one
    # changes, the decision is flagged. Each becomes a `depends_on` edge from the
    # decision's key, written again (settling its note) when named again; an edge an
    # earlier call wrote stays until memory.link removes it.
    depends_on: list[str] = Field(default_factory=list, max_length=20)
    # Extra tags on the memory row, beside `decision` and `decision:category:<category>`;
    # a `decision:proposed` tag here is dropped (set it with `stage`).
    tags: list[str] = Field(default_factory=list, max_length=16)
    # Real-world time the decision took effect; None = now.
    valid_at: datetime | None = None
    # The repo files this decision governs (repo-relative path or bare filename);
    # memory.for_file serves it before an edit of them. Unset = detected from the
    # decision's text; a rewrite that detects none keeps the row's; [] clears.
    files: FileRefs | None = None
    # Declare that this decision was derived from other content (`derived`) or came
    # from outside (`external`, `imported`). The server decides every other
    # class from the token and the operation; a body may only downgrade.
    source_class: DeclaredSourceClass | None = Field(default=None, json_schema_extra=MCP_HIDDEN)
    # The file path, document id or URL this decision was taken from, cited on its hits.
    source_resource_id: str = ""
    # How the person answered, `in_session` for a question your person answered in this
    # session (needs your own run in `run_id`); any other value is not stored as given.
    answered_via: str = Field(default="", max_length=32, json_schema_extra=MCP_HIDDEN)


class DecisionRecordOutput(BaseModel):
    # The decision's key, derived from category + scenario; pass it to
    # `decision.outcome` and `decision.chain`.
    memory_key: str
    # The id of the `decision` record version written.
    record_id: str
    # True when an active decision for the same category + scenario existed
    # and is now superseded by this one.
    superseded_prior: bool = False
    # How many `caused` / `influenced` edges were written; a failed link is skipped.
    edges_written: int = 0
    # The depends_on keys now linked.
    depends_on_linked: list[str] = Field(default_factory=list)
    # depends_on keys no memory has ever been written at, still linked: check them for a
    # typo. Such a key raises nothing until it is written, and its first write raises
    # nothing.
    depends_on_unknown: list[str] = Field(default_factory=list)
    # depends_on keys with memory history and no live row, still linked: rest on the
    # successor_key instead, where there is one.
    upstream_not_live: list[NotLive] = Field(default_factory=list)
    # A depends_on edge written raises a note when its upstream changes.
    watches_upstream: bool = False
    # Each upstream change this call cleared, with every row it cleared it on: a
    # depends_on edge written again clears its note on every row at the decision's key,
    # and new decision text clears every note on the decision's own row. A read in the
    # next few seconds may still show a note listed here.
    notes_settled: list[SettledNote] = Field(default_factory=list)
    # How the answer came, as stored: `in_session` when the call's run is the caller's own,
    # `mcp` over MCP, `agent_http` for a call whose consumer is `loom-cli-agent`; ''
    # otherwise.
    answered_via: str = ""
    # The person the decision is for, set by the server (the run's person for an
    # `in_session` decision); '' for anyone.
    addressed_to: str = ""
    # Request fields not applied: `answered_via` when it was not stored as sent.
    ignored_args: list[str] = Field(default_factory=list)
    # Plain-text hint naming the follow-up operations.
    next: str = ""


class DecisionRow(DecisionTrustOut):
    memory_key: str
    # The namespace the decision is recorded in.
    namespace: str = ""
    # The live row's id, content hash and version: feed memory.get_by_id without another
    # read. '' and 0 when the row was not read.
    memory_id: str = ""
    content_sha256: str = ""
    version: int = 0
    # The outcome quote and its turn; null when the decision has none (recorded, or its
    # edge holds no quote).
    quote: QuoteOut | None = None
    category: str = ""
    scenario: str = ""
    reasoning: str = ""
    outcome: str = ""
    alternatives: list[str] = Field(default_factory=list)
    confidence: float | None = None
    decision_maker: str = ""
    run_id: str = ""
    realized_outcome: str = ""
    success: bool | None = None
    # When the decision was made, ISO 8601: its valid_at (for a decision mined from a
    # meeting or a chat, when its outcome was said), else when it was recorded.
    made_at: str = ""
    # "proposed" when the decision was recorded as put forward, not yet chosen or built, and
    # no outcome is recorded.
    stage: Stage = "decided"
    # Precedent search only: cosine similarity of the decision's statement to the query.
    similarity: float = 0.0
    # How the answer came: `dashboard`, `cli` or `in_session` (a person answered), `mcp`,
    # `agent_http` or `http`; '' when not known.
    answered_via: str = ""
    # The person the decision was for (`human:…`); '' for anyone.
    addressed_to: str = ""
    # The question task this decision answers; '' for none.
    question_id: str = ""
    # The id of the record version this row reads; a later decision on the same key
    # supersedes it, and the version stays readable by this id.
    record_id: str = ""


class DecisionPrecedentsInput(BaseModel):
    org: str
    namespace: str
    agent: str = "*"
    # The scenario at hand, phrased as the deciding agent sees it.
    query: str = Field(min_length=1, max_length=2000)
    # Only decisions in this category (case-insensitive); "" searches every category.
    category: str = Field(default="", max_length=120)
    # At most this many precedents, 1-25.
    top_k: int = Field(default=5, ge=1, le=25)
    # Only decisions whose realized outcome is known (decision.outcome called).
    with_outcome_only: bool = False
    # Other namespaces to search besides `namespace`, each one you can read; up to 10.
    namespaces: Annotated[NamedNamespaces, Field(max_length=10)] = Field(default_factory=list)


class DecisionPrecedentsOutput(BaseModel):
    # Active past decisions of every namespace searched, the most similar decision
    # statement first, `top_k` in all.
    precedents: list[DecisionRow]
    # The embedder the underlying memory search used.
    embedding_model: str = ""


class DecisionChainInput(BaseModel):
    org: str
    namespace: str
    # The key to start the walk from, usually a decision's.
    memory_key: str = Field(min_length=1)
    # `upstream` follows what led here and what it rests on, `downstream` what it led to
    # and what rests on it, `both` walks each.
    direction: Literal["upstream", "downstream", "both"] = "both"
    # How many edges away to walk, 1-4.
    max_hops: int = Field(default=3, ge=1, le=4)


class ChainNodeRow(BaseModel):
    memory_key: str
    hop: int
    relation: str
    direction: str
    via: str
    # Populated when the node is itself a decision.
    decision: DecisionRow | None = None


class DecisionChainOutput(BaseModel):
    # The starting key, echoed.
    seed: str
    # The seed's decision record; null when the seed is not an active decision.
    seed_decision: DecisionRow | None = None
    # Every key reached over `caused`, `influenced`, `derived_from` or `depends_on` edges,
    # each once, nearest hop first. Upstream of a `derived_from` or `depends_on` edge is
    # its to_key: the memory the from_key rests on.
    nodes: list[ChainNodeRow]


class DecisionOutcomeInput(BaseModel):
    org: str
    namespace: str
    # The active decision to update; answers 404 when there is none, or when the record's
    # writer has no live decision row under the key.
    memory_key: str = Field(min_length=1)
    # What actually happened, stored on the decision record.
    realized_outcome: str = Field(min_length=1, max_length=2000)
    # None keeps the record's verdict; True/False sets it and credits (or marks) the
    # deciding run's memories.
    success: bool | None = None
    agent: str = Field(default="*")


class DecisionOutcomeOutput(BaseModel):
    # The decision's key, echoed.
    memory_key: str
    # Always true: a missing decision answers 404 instead.
    updated: bool
    # memories credited through the run ledger (run.complete memories_used).
    memories_credited: int = 0


class DecisionReviewInput(BaseModel):
    org: str
    # The namespace the caller works in; the decision's own namespace is found from its id.
    namespace: str
    # The decision row's memory_id (memory.get_by_id, decision.precedents).
    memory_id: str = Field(min_length=1, max_length=64)
    # confirm: you confirm the decision as written (for a meeting or Slack decision: that
    # the conversation decided it, not that you agree); withdraw: undo your own
    # confirmation.
    action: Literal["confirm", "withdraw"]
    # The content_sha256 you read (64 hex); required for confirm, ignored for withdraw.
    if_match_sha256: str = ""
    # A note kept with the review (at most 500 characters), shown to writers of the
    # namespace.
    note: str = Field(default="", max_length=MAX_NOTE_CHARS)


class DecisionReviewOutput(BaseModel):
    # False when no review record was written: a repeat of the same action by the same
    # caller (a confirm at the same content, a withdraw already made), which still
    # finishes any write an earlier attempt left undone.
    changed: bool
    memory_id: str
    # The decision's namespace (the audit row is filed under it).
    namespace: str
    # The row's version and content hash after the action.
    version: int
    content_sha256: str
    # The decision's status: active, or rejected.
    status: str
    # The decision's confirmation after the action.
    confirmation: Confirmation
    # The review record written, or for a repeat the record that stands; '' when none.
    review_id: str = ""
    # Who that record names: `human:<subject>` for a person, `process:<subject>` for a
    # service account, whose confirm is recorded as a process's check.
    actor: str = ""
    # How many open check flags this confirm marked as checked.
    check_flags_reviewed: int = 0
    # The content_sha256 the action was taken on (the hash you sent; for withdraw, the
    # row's hash when it was read).
    sha256_before: str = ""
    # True when one of your verified emails is among the recorded emails of the meeting's
    # attendees or of the people in the Slack conversation.
    participant: bool = False
