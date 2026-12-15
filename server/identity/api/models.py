"""Namespace wire models + type aliases; ops_namespace.py declares the operations."""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from server.core.past_time import Coverage
from server.knowledge.api.models_anchors import DocumentRulesOut
from server.memory.api.models_common import ChecksHeld
from server.memory.domain import curator
from server.memory.domain.classify_endpoints import ClassifyEndpoint
from server.memory.domain.code_change import CodeChangePolicy
from server.memory.domain.curator import Mode as CuratorMode
from server.memory.domain.proposal_policy import ProposalPolicy
from server.memory.domain.rerank_names import RerankName
from server.operations.base import MCP_HIDDEN, GrantRoleStr

VisibilityStr = Literal["private", "public"]
# What lives in the namespace. 'memory' is the agent-memory default; 'code'
# marks one indexed repo@branch of the code-intelligence plane (read-only
# reference data, surfaced in the dashboard's Repositories page, hidden from memory views);
# 'bench' is a throwaway harness namespace: memory-shaped in
# every view, and the namespace_gc worker erases it once idle.
NamespaceKindStr = Literal["memory", "code", "bench"]
TrafficClassStr = Literal["production", "interactive", "bench"]


# newest_wins: a write whose extracted triple names the same
# subject and single-valued relation as a live memory with a different, older
# object retires that memory (status superseded, invalid_at stamped, history
# kept). Under newest_wins and auto_reinforce, an update the conflict resolver is
# sure of retires the older row too; under manual_review it is only flagged.
# append_only: the namespace's writes are events, not claims
# — a run's report, a finding dated by its run. Every write is its own row:
# the gate answers `clear`, no merge / duplicate / conflict verdict against a
# peer, a same-key rewrite stays last-writer-wins. The writer owns dedup.
ConflictPolicyStr = Literal["auto_reinforce", "manual_review", "newest_wins", "append_only"]


class NamespaceTypeConfig(BaseModel):
    """Per-(org, namespace, memory_type) configuration.

    Unset fields fall back to namespace-level defaults.
    """

    memory_type: str = Field(..., min_length=1, max_length=64)
    retention_days: int = Field(default=0, ge=0, le=36500)
    dedup_threshold: float | None = Field(default=None, ge=0.0, le=1.0)
    hot_quota: int = Field(default=0, ge=0, le=1000)
    conflict_policy: ConflictPolicyStr | None = None


# The search modes memory.search accepts (MemorySearchInput.search_mode).
_SearchModeStr = Literal[
    "semantic", "lexical", "hybrid", "bm25_hybrid", "related", "graph", "rrf", "temporal"
]
_BodiesStr = Literal["full", "excerpt", "none", "unit", "source"]


class NamespaceRetrievalDefaults(BaseModel):
    """What an unpinned memory search on this namespace runs.

    Every knob is optional; a set one is applied to a search whose caller did
    not send that field — after a recipe (a caller choice), before the
    deployment default. A caller's explicit value always wins, and the
    planner's shape rules still run on a defaulted mode.
    `{}` clears the namespace's defaults; omitting the field on a
    re-register keeps them. Unknown keys are rejected so a misspelt knob is
    an error, not a silent no-op.
    """

    model_config = ConfigDict(extra="forbid")

    search_mode: _SearchModeStr | None = None
    top_k: int | None = Field(default=None, ge=1, le=500)
    auto_touch: bool | None = None
    include_tags: bool | None = None
    bodies: _BodiesStr | None = None
    reinforcement_weight: float | None = Field(default=None, ge=0.0, le=1.0)
    # An investigation store's "latest run" question wants the
    # newest dated candidate first; the namespace declares it once here.
    recency_pool_weight: float | None = Field(default=None, ge=0.0, le=1.0)
    # A store whose similarity band sits above the embedder's
    # calibrated floor declares where its own noise starts, and what happens
    # to a hit below it (readmit / ids_only / drop).
    min_similarity: float | None = Field(default=None, ge=0.0, le=1.0)
    floor_mode: Literal["readmit", "ids_only", "drop"] | None = None
    # A store of reports wants rows before passages in the window: the
    # share of the window verbatim chunks may take (per
    # namespace).
    chunk_max_share: float | None = Field(default=None, ge=0.0, le=1.0)


class NamespaceRegisterInput(BaseModel):
    org: str
    namespace: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="Recommend kebab-case, e.g. eng-tooling",
    )
    # not EmailStr — local-only dev may use non-email strings
    owner_email: str = Field(
        description=(
            "The namespace's owner; an account with a login (an email, or an agent's claim "
            "code) keeps its stored owner exactly, so send that value back to update settings."
        )
    )
    # Every setting left None (or omitted) keeps the stored value, and a fresh row takes the
    # default named here, so a re-register that sends only what it changes resets nothing.
    # `tags` are the exception: the list is replaced whole, since it carries the
    # `auto-registered` marker the update gate reads.
    description: str | None = None  # fresh: ''
    # None = keep the existing row's kind (a fresh row is classified by name:
    # `bench` under a bench prefix, else `memory`), so a settings-only
    # re-register never demotes a code namespace to memory.
    kind: NamespaceKindStr | None = None
    # Labels on the namespace; the list is replaced whole, so a register that omits it
    # clears the stored tags.
    tags: list[str] = Field(default_factory=list)
    # The class requests into this namespace run as when the
    # token carries no `traffic_class` claim. Stored on the row as the tag
    # `traffic_class:<value>` (the onboarding kit's spelling); a bench class
    # with no explicit `kind` registers the namespace as `kind = bench`.
    traffic_class: TrafficClassStr | None = None
    active: bool | None = None  # fresh: True; True reactivates a soft-deleted row
    # None = preserve the current value (a privacy toggle must not be silently
    # re-enabled by a settings-form re-register that omits it), and False for a
    # namespace that doesn't exist yet — transcript capture is opt-in. Set
    # explicitly here, or via conversation.set_logging.
    conversation_logging_enabled: bool | None = None
    # Consent for sending this namespace's prompt/completion text to Langfuse.
    # None = inherit the server default; False = never, whatever the server says.
    # Omitted keeps the stored choice; an explicit null returns it to inherit.
    # Token counts, cost, quality scores and prompt-version links are unaffected —
    # they carry no user content, and gating them would make a privacy choice also
    # a cost-blindness choice.
    capture_generation_io: bool | None = None
    # The extraction coverage sweep per namespace.
    # None = the density gates decide per ingest; True/False override them.
    # Omitted keeps the stored choice; an explicit null returns it to the gates.
    coverage_sweep: bool | None = None
    # False records no user correction from this namespace's session captures; None keeps
    # the stored value (a fresh row counts them).
    user_corrections: bool | None = None
    consolidation_enabled: bool | None = None  # background memory.consolidate
    # 0.0 inherits the global cap.
    daily_cost_cap_usd: float | None = Field(default=None, ge=0.0)
    # Separate daily cap for each named user_id, USD; 0 inherits the server default.
    daily_user_cost_cap_usd: float | None = Field(default=None, ge=0.0)
    # Existing task inbox owned by this namespace for budget warnings; empty disables them.
    budget_alert_inbox: str | None = Field(default=None, max_length=128)
    reminder_inbox: str | None = Field(
        default=None,
        max_length=128,
        description=(
            "Task inbox owned by this namespace that receives its weekly reminder, where "
            "every reader of the inbox sees how much waits and which accounts should act; "
            "empty turns the reminder off and None, the default, keeps the stored inbox."
        ),
    )
    # Omitted keeps the stored threshold; an explicit null inherits LOOM_CONFLICT_THRESHOLD.
    conflict_threshold: float | None = None
    # Days rows are kept, except memory, document and chunk rows under the Postgres
    # authority; 0 inherits the global retention, a positive value overrides it per
    # (org, namespace).
    retention_days: int | None = Field(default=None, ge=0, le=36500)
    # Rows older than this many days move to the warm storage tier; 0 inherits the global
    # tiering setting.
    warm_days: int | None = Field(default=None, ge=0, le=36500)
    # `private` = members-only; `public` = read-by-anyone-in-org + appears in
    # namespace.browse. Write access still requires membership.
    visibility: VisibilityStr | None = None  # fresh: private
    # Read only under `inherit`: when true, every self-join, viewer included, waits for an
    # admin.
    requires_approval: bool | None = None
    # How the namespace is joined. None keeps the stored value
    # (a settings write never resets it); `inherit` derives the rule from
    # visibility + requires_approval.
    join_policy: Literal["inherit", "open", "approval", "closed"] | None = None
    # The retrieval knobs an unpinned memory.search on this
    # namespace runs with (mode, k, auto_touch, include_tags, bodies,
    # reinforcement_weight). None keeps the stored value; `{}` clears it.
    # A namespace admin sets it (the same gate as every other field here).
    retrieval_defaults: NamespaceRetrievalDefaults | None = None
    # Optional reranker for memory.search: "builtin:openai[:<model>]",
    # "builtin:cohere[:<model>]" or the name of an endpoint in
    # LOOM_RERANK_ENDPOINTS_JSON (a URL is refused); empty ⇒ cosine + entity_boost.
    # builtin:cohere is refused while the gateway is required.
    # The prompt template is passed through opaquely, not interpreted.
    rerank_endpoint: RerankName | None = None
    # Text forwarded as `prompt_template` in every call to `rerank_endpoint`.
    rerank_prompt_template: str | None = None
    # Classifier for memory.set(classify=True): https at a public address (or a host in
    # LOOM_MEMORY_CLASSIFY_PRIVATE_HOSTS), no credentials; while the gateway is required its
    # host must be in LOOM_INFERENCE_GATEWAY_HOSTS, and at a listed gateway host it must be
    # https at the default port even while it is not. Refusals: classify_refusal.
    classify_endpoint: ClassifyEndpoint = None
    # Text forwarded as `prompt_template` in every call to `classify_endpoint`.
    classify_prompt_template: str | None = None
    # Per-tag TTL + dedup_threshold registry, matched on tags at memory.set time.
    # Empty ⇒ namespace-level defaults apply uniformly.
    tag_registry: list[NamespaceTypeConfig] = Field(default_factory=list)
    default_conflict_policy: ConflictPolicyStr | None = None  # fresh: auto_reinforce
    # What settles a conflict between two captured rows beyond `default_conflict_policy`:
    # `manual_review` adds nothing; `resolver_update` lets the resolver retire the older
    # row of an update it judged at `captured_conflict_confidence` or above.
    captured_conflict_policy: Literal["manual_review", "resolver_update"] = "manual_review"
    # The least resolver confidence `resolver_update` retires at.
    captured_conflict_confidence: float = Field(default=0.98, ge=0.5, le=1.0)
    # The repository this namespace's documents describe when they name none themselves
    # (no `repo:` tag, no `loom-repo:` frontmatter): a repository id, `owner/name` or a
    # remote URL the caller reads. '' clears it; None keeps the stored value.
    document_repo: str | None = Field(default=None, max_length=256)
    # Whether names written as code in this namespace's documents become anchors
    # (automatic anchors). None keeps the stored value; a fresh namespace has them on.
    document_auto_anchors: bool | None = None
    # The address prefixes under which only a person may change a document, created or
    # existing ('' covers every document): the whole list, replacing the stored one. A
    # person's change only. None keeps the stored list.
    protected_prefixes: list[str] | None = Field(
        default=None, max_length=20, json_schema_extra=MCP_HIDDEN
    )
    # Agent drafts: `agent_drafts` holds an agent's text edit of a published document as a
    # draft a person publishes or rejects, and refuses its other changes to one; `off`
    # publishes them. A person's change only. None keeps the stored value.
    document_review: Literal["off", "agent_drafts"] | None = Field(
        default=None, json_schema_extra=MCP_HIDDEN
    )

    @field_validator("captured_conflict_policy", "captured_conflict_confidence", mode="before")
    @classmethod
    def captured_conflict_settings_are_not_null(cls, value: Any) -> Any:
        if value is None:
            raise ValueError("captured conflict settings may be omitted but cannot be null")
        return value

    # The owner's rule for proposals (facts written with memory.set
    # proposed=true): under mode `auto`, `run.grade` rejects one once its failed
    # graded runs reach `reject_after_fails` (0 = never), and no policy accepts
    # one. A human administrator who is not its proposer accepts a proposal with
    # `memory.proposal_decide`. None keeps the stored policy; the default
    # ({"mode": "manual"}) clears it.
    proposal_policy: ProposalPolicy | None = None
    # How reads treat this namespace's code-linked memories when their code changes:
    # `retire_removed` (the default: search leaves out a memory whose code is all gone,
    # and serves it again when the code returns), `flag` (only the links are marked) or
    # `revise` (as retire_removed, and a changed claim is re-checked against the new code;
    # one that no longer holds gets a suggested correction, from the code's next edit on).
    # No policy writes the memory. None keeps the stored policy.
    code_change_policy: CodeChangePolicy | None = None
    # A mode other than `off` is refused on a person's own namespace (PERSONAL_NAMESPACE)
    # and on a namespace whose kind is not `memory`. The mode records the choice: a pass
    # also needs the deployment's own switch. The description opens with what `assist`
    # sends: the API reference prints a description's first sentence and the TypeScript
    # SDK its first 160 characters.
    curator_mode: CuratorMode | None = Field(
        default=None,
        description=(
            "`off`, `findings` or `assist`, which calls a model: "
            f"{curator.MODEL_SCOPE}: {curator.ASSIST_SENDS}. "
            "The mode says whether the curator's scheduled pass reads this namespace: "
            "none does under `off` (a fresh row), a pass under `findings` reports what "
            "`curator.status` reports and calls no model, and a pass under `assist` "
            "also asks a model whether each pending proposal fits the namespace's guide, "
            "and to draft an answer to a question people keep asking, or to an open "
            "missing-knowledge report, from a shared document that answers it, as a "
            "candidate an administrator reviews. "
            "None keeps the stored mode."
        ),
    )
    review_policy: Literal["off", "independent"] | None = Field(
        default=None,
        description=(
            "Whether new shared memory (no `user_id` and no `session_id`) from a service "
            "account or a pipeline is refused with 403 `AUTH_INSUFFICIENT`, reason "
            "`review_required`: `off` (the default) or `independent`. A person's write "
            "and a write that keeps the served content are stored either way. Only a "
            "signed-in person who administers the namespace changes it, and it turns on "
            "only on a server that requires sign-in, once every replica enforces it (503 "
            "`OVERLOADED` until then). None keeps the stored rule."
        ),
    )


class NamespaceRegisterOutput(BaseModel):
    registered: bool  # False = no change; record already matched
    namespace: str
    # When the registry row was written (UTC, whole seconds).
    updated_at: datetime
    # The visibility stored by this write (`private` for a restricted namespace).
    visibility: VisibilityStr = "private"
    # When a change of `retention_days` reaches the rows written before it, as an
    # estimate (UTC): a lengthening holds them at the next reconcile pass, a lowering
    # deletes them after their restamp and the TTL merge it schedules. Null when the
    # call changes no retention or the estimate could not be read.
    retention_applies_by: datetime | None = None
    # The review rule stored by this write: `off`, or the stored word.
    review_policy: str = "off"
    # The namespace's document rules as stored, when the call named `document_repo`,
    # `document_auto_anchors`, `protected_prefixes` or `document_review`; None otherwise.
    document_rules: DocumentRulesOut | None = None


class NamespaceListInput(BaseModel):
    org: str
    # True lists active namespaces only; false includes soft-deleted ones.
    active_only: bool = True
    tags: list[str] = Field(default_factory=list)  # ANY-match filter
    # Rows per page, in namespace-name order; 1 to 2,000.
    limit: int = Field(default=200, ge=1, le=2000)
    # Resume after the previous page with the same filters; unset for the first page.
    cursor: str | None = None


class _NamespaceEntry(BaseModel):
    namespace: str
    kind: str = "memory"
    owner_email: str
    description: str
    tags: list[str]
    active: bool
    consolidation_enabled: bool = False
    daily_cost_cap_usd: float = 0.0
    daily_user_cost_cap_usd: float = 0.0
    budget_alert_inbox: str = ""
    # Task inbox that receives the namespace's weekly reminder; empty for none.
    reminder_inbox: str = ""
    conflict_threshold: float | None = None
    retention_days: int = 0
    warm_days: int = 0
    visibility: VisibilityStr = "private"
    # Whether the curator's scheduled pass reads the namespace: the stored word, `off`
    # for a row that never set one.
    curator_mode: str = "off"
    # Whether new shared memory from a writer who is not a person is refused: `off` for
    # a row that never set the rule, else the stored word (`independent`).
    review_policy: str = "off"
    # False when user-correction counting is off here; None when never set.
    user_corrections: bool | None = None
    created_at: datetime
    updated_at: datetime


class NamespaceListOutput(BaseModel):
    # The org's registry rows matching the filters, in namespace-name order.
    rows: list[_NamespaceEntry]
    # Pass as `cursor` for the next page; None when this page is the last.
    next_cursor: str | None = None
    # True when more rows follow this page (`next_cursor` is set).
    truncated: bool = False


class NamespaceGetInput(BaseModel):
    org: str
    namespace: str


class NamespaceGetOutput(BaseModel):
    # False when the namespace has no registry row; every other field is then None, or
    # 0 and false for the recording change time and the ownership fields.
    found: bool
    namespace: str
    # `memory`, `code` (an indexed repository branch) or `bench` (a throwaway harness).
    kind: str | None = None
    # The subject named as owner when the namespace was registered.
    owner_email: str | None = None
    # Free-text description; empty when none was set.
    description: str | None = None
    # The namespace's labels, including markers such as `auto-registered`.
    tags: list[str] | None = None
    # False once the namespace is soft-deleted (its data stays in place).
    active: bool | None = None
    # True when conversation transcripts are captured; false when off or never set.
    conversation_logging_enabled: bool | None = None
    # When a build that records it last changed `conversation_logging_enabled`, or sent it
    # false where no change time was stored, in epoch milliseconds; 0 when no such build did.
    conversation_logging_set_at: int = 0
    # True only when the namespace is `own`, its recording is off and nobody ever set the
    # switch: the one case a coding-agent plugin may turn recording on by itself.
    logging_never_set: bool = False
    # True when this namespace is the caller's own: a personal or sign-up namespace this
    # credential's person owns, an agent sign-up's namespace to its agent, or any namespace
    # of a server without sign-in. Every session is readable in an own namespace.
    own: bool = False
    # True when `own` is false but the person who made this token (or whom a default
    # `loom mint-token` token names) owns the namespace: a "My coding agent" token would be
    # own here. Grants nothing.
    own_with_personal_token: bool = False
    # Whether prompt/completion text goes to Langfuse; None inherits the server default.
    capture_generation_io: bool | None = None
    # Forces the extraction coverage sweep on or off; None lets the density gates decide.
    coverage_sweep: bool | None = None
    # False when an administrator turned user-correction counting off here; None when never
    # set (counted while the server setting is on).
    user_corrections: bool | None = None
    # True when background `memory.consolidate` runs on this namespace.
    consolidation_enabled: bool | None = None
    # Upstream spend cap over the current hour and the 24 before it, in USD; 0 inherits
    # the global cap.
    daily_cost_cap_usd: float | None = None
    # Separate daily cap for each named user_id, USD; 0 inherits the server default.
    daily_user_cost_cap_usd: float | None = None
    # Task inbox owned by this namespace for budget warnings; empty disables them.
    budget_alert_inbox: str | None = None
    # Task inbox owned by this namespace that receives its weekly reminder; empty for none.
    reminder_inbox: str | None = None
    # Cosine at which a write is flagged `conflicted`; None inherits the server threshold.
    conflict_threshold: float | None = None
    # Rows older than this many days are deleted, except memory, document and chunk rows
    # under the Postgres authority; 0 inherits the global retention.
    retention_days: int | None = None
    # Effective conversation TTL in days: namespace `retention_days` when non-zero,
    # otherwise deployment `retention_conversations_days` (0 = forever).
    effective_retention_conversations_days: int | None = None
    # Rows older than this many days move to the warm tier; 0 inherits the global tiering.
    warm_days: int | None = None
    # `private` (members only) or `public` (readable org-wide, listed by `namespace.browse`).
    visibility: VisibilityStr | None = None
    # Read only under `inherit`: true makes every self-join, viewer included, wait for an
    # admin.
    requires_approval: bool | None = None
    # The stored word and the resolved one (inherit folded).
    join_policy: str | None = None
    # `open`, `approval` or `closed`: the join rule in force once `inherit` is resolved.
    effective_join_policy: str | None = None
    # The set retrieval knobs; None when the namespace has none.
    retrieval_defaults: dict[str, Any] | None = None
    # The reranker `memory.search` uses (a builtin or a configured endpoint's name);
    # empty when none.
    rerank_endpoint: str | None = None
    # URL `memory.set(classify=true)` calls to classify a write; empty when none.
    classify_endpoint: str | None = None
    # How close writes are settled: `auto_reinforce` (the default when unset),
    # `manual_review`, `newest_wins` or `append_only`.
    default_conflict_policy: str | None = None
    # What settles a conflict between two captured rows beyond the general policy:
    # `manual_review` (the default) or `resolver_update`.
    captured_conflict_policy: str | None = None
    # The least resolver confidence `resolver_update` retires at (0.98 when unset).
    captured_conflict_confidence: float | None = None
    # The owner's rule for proposals (`memory.set proposed=true`): under mode `auto`,
    # `run.grade` rejects one once its failed graded runs reach `reject_after_fails`
    # (0 = never), and no policy accepts one; the manual default when unset.
    proposal_policy: ProposalPolicy | None = None
    # How reads treat the namespace's code-linked memories when their code changes:
    # `retire_removed` (the default), `flag` or `revise`.
    code_change_policy: CodeChangePolicy | None = None
    # Whether the curator's scheduled pass reads the namespace: `off` for a row that
    # never set a mode, else the stored word (`findings`, `assist`, or a mode a newer
    # build stored, served as it is).
    curator_mode: str | None = None
    # Whether new shared memory from a writer who is not a person is refused: `off` for
    # a row that never set the rule, else the stored word (`independent`).
    review_policy: str | None = None
    # Per-tag configuration rows (retention, dedup threshold, hot quota, conflict policy);
    # empty when none are registered.
    tag_registry: list[dict[str, Any]] | None = None
    # `standard` or `restricted` (loom.namespaces.classification). A restricted row is
    # updated only by a named-namespace ADMIN token with a direct grant; clients mirror
    # that to hide settings they would be refused. None when not found.
    classification: Literal["standard", "restricted"] | None = None
    # The current revision of the namespace's guide, the `expected_revision` of its next
    # `namespace.guide_set`; 0 when it never had one.
    guide_revision: int | None = None
    # The guide's one-line summary; empty when there is no guide or it was cleared.
    guide_summary: str | None = None
    # The repository the namespace's documents describe when they name none, whether
    # their names written as code become anchors, its protected prefixes and whether
    # Agent drafts hold agents' edits. None when not found.
    document_rules: DocumentRulesOut | None = None
    # To a person whose token writes as a person where documents are protected or Agent
    # drafts is on: that neither holds that token's writes. '' otherwise.
    document_rules_note: str = ""
    # When the namespace was first registered (UTC).
    created_at: datetime | None = None
    # When the registry row was last written (UTC).
    updated_at: datetime | None = None


class NamespaceDeleteInput(BaseModel):
    org: str
    namespace: str


class NamespaceDeleteOutput(BaseModel):
    deleted: bool  # True if the row went from active=true → false
    namespace: str
    # When the soft-delete was written, or the time of the call when nothing changed.
    updated_at: datetime
    # The document sources this delete retired, also when `deleted` is false.
    sources_retired: list[str] = Field(default_factory=list)


class NamespaceBrowseInput(BaseModel):
    org: str
    # Substring match on the namespace name or description, or on a public
    # namespace's guide summary.
    query: str = ""
    # At most this many rows, most members first.
    limit: int = Field(default=50, ge=1, le=500)
    # `closed` rows (bench/scratch) are omitted unless asked for, and then listed only
    # where the caller, or a delegated token's creator, holds a grant or request, or to a
    # flat admin.
    include_closed: bool = False
    # Only these kinds (`memory`, `code`, `bench`), e.g. ["code"] for the Code view; empty
    # lists every kind.
    kinds: list[str] = Field(default_factory=list)


class _BrowseEntry(BaseModel):
    namespace: str
    kind: str = "memory"
    description: str
    owner_email: str
    member_count: int
    requires_approval: bool = False
    created_at: datetime
    # The resolved join policy (open | approval | closed), the caller's standing on the row
    # (none | pending | member) and its active role there, and for a code namespace the
    # repository and branch it indexes. A delegated token's standing is its own grant or
    # request, and its role the one its gate admits it at.
    join_policy: str = "approval"
    visibility: str = "public"
    my_status: Literal["none", "pending", "member"] = "none"
    my_role: str = ""
    repo: str = ""
    branch: str = ""
    # The current revision of the namespace's guide (the `expected_revision` of its next
    # `namespace.guide_set`) and its one-line summary, for a public row or one listed with
    # a `my_role`; 0 and "" when it never had a guide, and "" when the guide was cleared.
    guide_revision: int = 0
    guide_summary: str = ""


class NamespaceBrowseOutput(BaseModel):
    # Joinable namespaces (public rows and code namespaces), most members first, each with
    # the caller's standing.
    rows: list[_BrowseEntry]


class NamespaceJoinInput(BaseModel):
    org: str
    namespace: str
    # Role to self-grant or ask for, writer by default. Viewer on an open namespace that is
    # not restricted (by its directory row or its repository config) is active at once, and
    # a join for more than the caller holds waits for an admin's grants.approve. A closed
    # namespace takes none, nor does a restricted one from a caller with no grant or request
    # there, unless it is a repository (a code directory row) whose rule resolves to
    # approval. The creator is auto-granted admin at register time.
    role: GrantRoleStr = "writer"
    # Dev-mode override; ignored when a JWT is present.
    subject: str | None = None


class NamespaceJoinOutput(BaseModel):
    # True when this call granted access or filed a request beside a role the caller
    # holds; false for a no-op or a request that left the caller with no access yet.
    joined: bool
    namespace: str
    # The caller's role after the call, an inheriting service account's creator's where it
    # holds none of its own; while the request of a caller holding no role waits, the role
    # it asks for, which gives no access until an admin approves it.
    role: GrantRoleStr
    # `active` when the role this call asked for is in effect, `pending` while it waits for
    # an admin.
    status: str = "active"
    # The role a waiting request asks for; None when no request waits.
    requested_role: GrantRoleStr | None = None
    # Active admins who can approve the pending request; empty when nothing is pending, or
    # when the namespace has no admin and the request waits on the org's admins.
    pending_admins: list[str] = Field(default_factory=list)
    # When the call ran, which is the written row's `granted_at` when it wrote one.
    joined_at: datetime


class NamespaceLeaveInput(BaseModel):
    org: str
    namespace: str
    # Who leaves, used only when the request carries no authenticated caller (dev mode).
    subject: str | None = None


class NamespaceLeaveOutput(BaseModel):
    # True when an active grant was revoked; false when the caller held none.
    left: bool
    namespace: str
    # When the grant was revoked (UTC); None when nothing was revoked.
    left_at: datetime | None = None


class NamespaceCancelRequestInput(BaseModel):
    """Withdraw the caller's own pending elevation request.

    Keeps the current (lower) role and clears `pending_role`. Self-only;
    an admin cancels it with grants.approve and decision='reject'.
    """

    org: str
    namespace: str
    # Whose request to withdraw, used only when the request carries no authenticated
    # caller (dev mode).
    subject: str | None = None


class NamespaceCancelRequestOutput(BaseModel):
    cancelled: bool  # False if there was no pending request
    namespace: str
    # The role the withdrawn request asked for; None when nothing was cancelled.
    cleared_role: GrantRoleStr | None = None
    # When the request was withdrawn (UTC); None when nothing was cancelled.
    cancelled_at: datetime | None = None


class NamespaceListMineInput(BaseModel):
    org: str
    # Whose memberships to list, used only when the request carries no authenticated
    # caller (dev mode).
    subject: str | None = None
    # Also count, on collections and other namespaces where you can publish, their open
    # document drafts and open marks.
    include_review_counts: bool = False


class _MineEntry(BaseModel):
    namespace: str
    role: str  # 'viewer' | 'writer' | 'admin' | 'jwt'
    # 'pending' here = a no-base-access request (role IS the request); an
    # elevation request on an existing grant stays 'active' + sets pending_role.
    status: str = "active"
    # Role queued for on a gated namespace; None when no request is outstanding.
    pending_role: str | None = None
    pending_since: datetime | None = None
    # Admins who could approve; populated only when pending_role is set, and empty when the
    # namespace has no admin and the request waits on the org's admins.
    pending_admins: list[str] = Field(default_factory=list)
    visibility: VisibilityStr = "private"
    # `memory`, `code`, `tracker`, `qa`, `bench`, `collection` or `personal` (a `col-` name).
    kind: str = "memory"
    # A collection's title from the directory; '' for a namespace or an untitled collection.
    title: str = ""
    description: str = ""
    joined_at: datetime | None = None
    # True when unvisited since the grant; False for JWT-only namespaces.
    is_new: bool = False
    # True on a row a client token (`sa:` subject) reads
    # through its creator's live grant rather than a grant of its own — the
    # role shown is the creator's. Restricted namespaces are never inherited
    # and never appear this way.
    inherited: bool = False
    # True when the caller took the namespace up: a memory namespace's guide and pinned
    # memories then reach a session's context pack, and a collection's documents the coding
    # plugins' file hook. False when the caller reaches it and did not. None where nothing
    # is judged: another kind, a collection or personal kind the knowledge fan-out does not
    # read, a status that is not `active`, or a take-up state that could not be read.
    in_sessions: bool | None = None
    # With `include_review_counts`, on an active row where the caller can publish (writer
    # through any grant, whatever role this row names): the open document drafts waiting
    # for a person here, and the open marks on its documents. None when not asked, not a
    # publisher, or not read.
    open_document_drafts: int | None = None
    open_marks: int | None = None


class NamespaceListMineOutput(BaseModel):
    # The caller's grant rows (newest first), then namespaces named only by the token
    # (role `jwt`), then those a client token reads through its creator.
    rows: list[_MineEntry]


class NamespaceMarkSeenInput(BaseModel):
    org: str
    namespace: str
    # Dev-mode fallback; the JWT sub is authoritative in production.
    subject: str | None = None


class NamespaceMarkSeenOutput(BaseModel):
    namespace: str
    # When the visit was recorded (UTC).
    seen_at: datetime


# A loom.memory UInt32 column's range.
UInt32 = Annotated[int, Field(ge=0, lt=2**32)]


class _SnapshotMemoryRow(BaseModel):
    """One memory row in a snapshot payload: every persisted loom.memory
    column but org, namespace (the restore target supplies them) and
    tombstoned_at, with `version` and `created_at` kept so a restore writes
    a full version row."""

    memory_id: str
    agent: str
    user_id: str
    session_id: str
    run_id: str
    memory_key: str
    memory_type: str
    value: str  # already-serialized JSON
    confidence: float
    source_trace: str
    pinned: bool
    expires_at: datetime | None = None
    entities: list[str] = Field(default_factory=list)
    # Kept so a restore is faithful. `version` and
    # `content_sha256` also make the payload a manifest of the namespace.
    version: int = 0
    content_sha256: str = ""
    actor: str = ""
    source_class: str = ""
    source_resource_id: str = ""
    verified_by: str = ""
    verified_at: datetime | None = None
    verified_sha256: str = ""
    grounding: str = ""
    evidence: str = ""
    tags: list[str] = Field(default_factory=list)
    valid_at: datetime | None = None
    # Stated validity end; a restore never strips it.
    valid_to: datetime | None = None
    # The remaining loom.memory columns, so a restore is a
    # full version row (`MemoryRow.from_snapshot` + `build_memory_version_row`)
    # rather than a partial row with `created_at` reset to now(). None /
    # empty means "not in this payload" and lands the model default on restore.
    created_at: datetime | None = None
    updated_at: datetime | None = None
    value_json: str = "{}"
    status: Literal[
        "active", "conflicted", "tombstoned", "duplicate", "superseded", "rejected", "proposed"
    ] = "active"
    requires_review: bool | None = None
    conflict_with: list[str] = Field(default_factory=list)
    duplicate_of: str = ""
    evidence_count: UInt32 = 1
    recall_count: UInt32 = 0
    last_recalled_at: datetime | None = None
    cross_promoted_from_memory_id: str = ""
    cross_promoted_from_namespace: str = ""
    superseded_by: str = ""
    rejection_reason: str = ""
    temporal_anchor: datetime | None = None
    temporal_confidence: float = 0.0
    invalid_at: datetime | None = None
    char_limit: UInt32 | None = None
    reinforcement_count: UInt32 = 1
    last_reinforced_at: datetime | None = None
    mentioned_at: datetime | None = None
    sensitivity: str = ""
    redacted_at: datetime | None = None
    redaction_reason: str = ""
    lock_mode: str = ""
    lock_reason: str = ""
    lock_until: datetime | None = None
    locked_by: str = ""
    locked_at: datetime | None = None
    on_expire: str = ""
    expire_reason: str = ""
    files: list[str] = Field(default_factory=list)
    concepts: list[str] = Field(default_factory=list)

    @field_validator("memory_id")
    @classmethod
    def _canonical_memory_id(cls, v: str) -> str:
        """Stored as the server spells a UUID, so both authorities, and the erasure
        evidence, read back the same id."""
        return str(uuid.UUID(v))

    @field_validator("value_json", mode="before")
    @classmethod
    def _value_json_as_text(cls, v: Any) -> Any:
        """`loom.memory.value_json` is a JSON column and the
        client returns it parsed (`{}` for the placeholder a non-object value
        leaves). The payload carries its text — what the JSON column accepts
        back on restore — so a parsed object (a raw-column read, an older
        payload) is dumped and text passes through unchanged."""
        if v is None:
            return "{}"
        if isinstance(v, (dict, list)):
            return json.dumps(v)
        if isinstance(v, bytes):
            return v.decode("utf-8", errors="replace")
        return v


class _SnapshotTypeRow(BaseModel):
    memory_type: str
    retention_days: int
    dedup_threshold: float | None = None
    hot_quota: int = 0
    conflict_policy: str = ""


class _SnapshotGrantRow(BaseModel):
    subject: str
    role: str
    granted_by: str


class _SnapshotAuditRow(BaseModel):
    ts: datetime
    event_type: str
    actor: str
    subject_json: str


class NamespaceSnapshotInput(BaseModel):
    """Freeze a namespace's curated state as a portable JSON payload.

    `include_embeddings=False` lets the target re-embed under its own model;
    set True only when source + target use the same embedder.
    """

    org: str
    namespace: str
    # Recorded on the snapshot row; the payload carries no vectors either way, so the
    # target re-embeds the restored rows.
    include_embeddings: bool = False
    # Recent audit rows to include for provenance; 0 skips.
    include_audit_tail_n: int = Field(default=1000, ge=0, le=100000)


class NamespaceSnapshotOutput(BaseModel):
    # A fresh UUID; `namespace.restore` uses it to skip a payload already restored.
    snapshot_id: str
    org: str
    # The namespace the payload was read from.
    source_namespace: str
    # When the snapshot was taken (UTC, whole seconds).
    created_at: datetime
    # Number of rows in `memories`.
    memory_count: int
    # Number of rows in `types`.
    type_count: int
    # Number of rows in `grants`.
    grant_count: int
    # Number of rows in `audit_tail`.
    audit_tail_count: int
    # Echoes the request; the payload carries no vectors either way.
    include_embeddings: bool
    # Every non-tombstoned memory row, oldest first, whatever its status.
    memories: list[_SnapshotMemoryRow]
    # The namespace's per-tag configuration rows.
    types: list[_SnapshotTypeRow]
    # Active grants only; pending requests and revoked grants are left out.
    grants: list[_SnapshotGrantRow]
    # The newest audit rows of the namespace, newest first, at most `include_audit_tail_n`.
    audit_tail: list[_SnapshotAuditRow]

    @field_validator("snapshot_id")
    @classmethod
    def _canonical_snapshot_id(cls, v: str) -> str:
        """Matched against earlier restores in the server's UUID spelling."""
        return str(uuid.UUID(v))


class NamespaceRestoreInput(BaseModel):
    """Restore a snapshot payload into a target namespace.

    Idempotent: re-running with the same snapshot_id is a no-op (returns
    `restored=False`). Caller is expected to have ADMIN on the target.
    """

    org: str
    # Where the payload is written, never a collection (`col-…`, `@me`) or a mirror's or code
    # store's name (`acl-` or `crs-` and 24 hex digits); created (with the caller as admin)
    # when absent, and reactivated when soft-deleted.
    target_namespace: str
    # A `namespace.snapshot` output, unchanged.
    payload: NamespaceSnapshotOutput
    # Rebind every memory row's `agent` to this when set; default preserves source.
    rebind_agent: str | None = None


class NamespaceRestoreOutput(BaseModel):
    # False when this `snapshot_id` was already restored into the target (nothing written).
    restored: bool
    # Some memories this call wrote are committed but ClickHouse does not hold them yet
    # (Postgres authority): the delivery worker publishes them.
    publication_pending: bool = False
    # The namespace written to (echoes the request).
    target_namespace: str
    # The restored payload's id.
    snapshot_id: str
    # `memories`, `types` and `grants` as the payload counted them, and `erased_skipped`,
    # how many of its memories an erasure had removed from the target (always 0 under
    # ClickHouse); on a replay, the counts its first restore recorded.
    counts: dict[str, int]


class NamespaceRollbackInput(BaseModel):
    """Return every memory head in a namespace to the version it had at
    `as_of`.

    Head-state rollback: for each key, the highest version stamped at or
    before `as_of` (from loom.memory_versions) is re-inserted as the new
    head; keys that did not exist yet are tombstoned. Embeddings are
    regenerated from the reinstated heads by the embedding worker. Defaults
    to a dry run that reports the plan; set `dry_run=false` to apply.
    Refuses an `as_of` older than the namespace's history or in the future.
    """

    org: str
    namespace: str
    # UTC instant to return to. Naive values are read as UTC.
    as_of: datetime
    # True reports the plan and writes nothing; false applies it.
    dry_run: bool = True
    # Restrict to these keys; None = every key in the namespace.
    memory_keys: list[str] | None = Field(default=None, max_length=500)
    # Upper bound on keys changed per call; the output says when it was hit.
    max_keys: int = Field(default=5000, ge=1, le=20000)


class NamespaceRollbackOutput(BaseModel):
    # Echoes the request: true when nothing was written.
    dry_run: bool
    # The instant rolled back to, as UTC.
    as_of: datetime
    # `as_of` as an epoch-nanosecond version: the highest version a key may keep.
    version_at: int
    # Keys whose head was (or would be) replaced by an older version.
    reinstate: int
    # Keys created after as_of that were (or would be) tombstoned.
    remove: int
    # Keys with history at as_of but no live row (hard-deleted): left alone.
    skipped_no_head: int = 0
    # Keys created after as_of that are already tombstoned.
    skipped_already_gone: int = 0
    # More keys differ than max_keys; call again (or narrow memory_keys).
    truncated: bool = False
    # Up to 20 planned moves (`memory_key`, `agent`, `action`, `version_from`, `version_to`).
    sample: list[dict[str, Any]] = Field(default_factory=list)
    # When the rollback was written; None on a dry run or when no key differed.
    applied_at: datetime | None = None
    # Up to 50 reinstated keys a required regression suite holds, in plan order, each as
    # the 409 `CHECKS_REQUIRED` lists it; `content_sha256` is '' for a row graded `high`.
    # An apply with any is refused whole: record passing results for each hash, lift the
    # requirement, or narrow the rollback with `memory_keys`.
    held: list[ChecksHeld] = Field(default_factory=list)
    # How many reinstated keys are held, listed or not.
    held_total: int = 0


# ------------------------------------------------------------------
# namespace.history_coverage — what a read of the past can answer for.
# ------------------------------------------------------------------


class NamespaceHistoryCoverageInput(BaseModel):
    """State what a read of a namespace at another time can answer for, without reading
    any content: from when memory history is retained, the retention window in force,
    whether the time is settled, and the level each kind of content is answered at.
    Send one instant (`known_as_of`, `as_of`, both, or neither for now) or one period
    (`since`, with `until`)."""

    org: str
    namespace: str
    # Record time of the instant, now when unset: what the namespace held by then.
    known_as_of: datetime | None = None
    # World time of the instant: what held at that time, as recorded by `known_as_of`.
    as_of: datetime | None = None
    # Record time a period starts at, exclusive; not with `known_as_of` or `as_of`.
    since: datetime | None = None
    # Record time the period ends at, inclusive, now when unset; needs `since`.
    until: datetime | None = None


class NamespaceHistoryCoverageOutput(BaseModel):
    # What a read at the instant, or at the end of the period, covers.
    coverage: Coverage
    # What a read at the start of the period covers; null for an instant.
    coverage_start: Coverage | None = None
    # For a period, how many keys changed in it by kind (`added`, `revised`, `retired`,
    # `deleted`, `restored`), as `counts` of memory.changes; null for an instant.
    changes: dict[str, int] | None = None


# ------------------------------------------------------------------
# namespace.validate — one read-only conformance report for a namespace.
# ------------------------------------------------------------------


# ------------------------------------------------------------------
# namespace.audit — how a namespace is being USED, with the anti-patterns
# named. validate is the integrity of what was written;
# audit is the access pattern and value shape the ledger and the tables show.
# ------------------------------------------------------------------
