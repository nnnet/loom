"""Run ledger — one agent execution as a first-class object.

`run.begin` opens a run (goal, original request, expected outcome) and hands
back a `run_id` the agent passes on its writes (`memory.set`, `memory.update`,
`observe.record`); its reads are labelled through `X-Loom-Run-Id` or the MCP
session's run, since a body `run_id` on a read filters. `run.complete` closes it with the
terminal status, the memories the agent RELIED on (`memories_used` → a `used`
usage event, distinct from `recall` = returned) and an outcome that feeds the
evidence counters. `run.get` / `run.list` render the story: goal → recalled →
used → written → cost → outcome. `run.active` lists the active runs of several
namespaces, each with its state. `run.reliance` lists what a run was served beside
what its client reported. `run.retract_credit` cancels a run's labels with
compensating events.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    Field,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)

from server.code.domain.run_links import COMMITS_PER_CALL, PR_NUMBER_MAX, SUBJECT_CHARS
from server.core.naming import SENTINEL, named, names_session
from server.core.past_time import Coverage
from server.knowledge.api.models_knowledge import NamedNamespaces
from server.memory.api.models_common import IdentityName, version_number
from server.memory.api.models_decision import DecisionRow
from server.operations.base import MCP_HIDDEN
from server.operations.read_projection import ProjectedRow
from server.tasks.api.models_question import QuestionSummary
from server.tasks.domain.budgets import BudgetKind
from server.tasks.domain.intents import (
    INTENT_DIFF_CHARS,
    INTENT_PATH_CHARS,
    INTENT_PATHS,
    INTENT_SUBAGENT_CHARS,
    INTENT_SUMMARY_CHARS,
    INTENT_SYMBOL_CHARS,
    INTENT_SYMBOLS,
    IntentSource,
    OverlapDirection,
    OverlapKind,
)
from server.tasks.domain.reliance import RelianceState
from server.tasks.domain.repo_ref import REF_MAX
from server.tasks.domain.run_states import (
    BRANCH_CHARS,
    CHECK_ID_CHARS,
    CHECK_NAME_CHARS,
    CHECK_TEXT_CHARS,
    CHECKS_PER_CALL,
    CLOSED_WITHIN_TASK,
    DOING_CHARS,
    LAST_ACTION_CHARS,
    REQUIREMENT_ID_CHARS,
    SUBAGENT_CHARS,
    TASK_ID_CHARS,
    CheckResult,
    CheckSource,
    Presence,
    StateLabel,
    Waiting,
)
from server.tasks.domain.run_summary import (
    DONE_CHARS,
    DROPPED_CHARS,
    DROPPED_ITEMS,
    REQUIREMENT_CHARS,
)
from server.tasks.domain.run_visibility import Audience, VisibleKind
from server.tasks.domain.states import RunStatus


class Requirement(BaseModel):
    # The requirement's id, unique in the run ("R1", "auth.login").
    id: str = Field(min_length=1, max_length=40, pattern=r"^[A-Za-z0-9._:-]+$")
    # What it requires, one sentence.
    text: str = Field(default="", max_length=REQUIREMENT_CHARS)


class RunSummary(BaseModel):
    # What the run did.
    done: str = Field(default="", max_length=DONE_CHARS)
    # What it set out to do and dropped, each one sentence.
    dropped: list[Annotated[str, Field(max_length=DROPPED_CHARS)]] = Field(
        default_factory=list, max_length=DROPPED_ITEMS
    )


class RequirementView(BaseModel):
    # The requirement's id, as run.begin gave it.
    id: str
    # What it requires; empty when run.begin gave no text.
    text: str = ""
    # Whether a check naming it passed and no later check of that check's name failed or
    # errored; false while no check names the requirement.
    covered: bool = False


class CheckIn(BaseModel):
    # The client's id for the check, from letters, digits and `._:/-`: a replay with the
    # same id stores one check. "" derives one from the run, the name, the command and
    # `ran_at`.
    check_id: str = Field(default="", max_length=CHECK_ID_CHARS, pattern=r"^[A-Za-z0-9._:/-]*$")
    # What ran, a tool or a suite ("pytest", "ruff"): the run's checks are summed up by it.
    name: str = Field(min_length=1, max_length=CHECK_NAME_CHARS)
    # The command line; credential-shaped spans are stored as [redacted].
    command: str = Field(default="", max_length=CHECK_TEXT_CHARS)
    # How it ended: `pass`, `fail`, `error` or `skipped`.
    result: CheckResult
    # What it found, one line ("3 failed, 120 passed"); masked as `command` is.
    summary: str = Field(default="", max_length=CHECK_TEXT_CHARS)
    # The id of the run's requirement it checks; "" for none.
    requirement: str = Field(
        default="", max_length=REQUIREMENT_ID_CHARS, pattern=r"^[A-Za-z0-9._:-]*$"
    )
    # Who saw it run: `hook` (a coding plugin's hook), `agent` or `ci`.
    source: CheckSource = "agent"
    # When it ran; null, or a time over 30 days before or 5 minutes after the server
    # receives it, takes the receive time.
    ran_at: datetime | None = None
    # How long it ran, in milliseconds.
    duration_ms: int = Field(default=0, ge=0, le=86_400_000)
    # The subagent that ran it; "" for the run's own agent.
    subagent: str = Field(default="", max_length=SUBAGENT_CHARS)


class CheckSummaryView(BaseModel):
    """One check name of a run: its newest result and how many in a row ended the same.
    Keys that are null are left off the wire."""

    @model_serializer(mode="wrap")
    def _drop_none(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return {k: v for k, v in handler(self).items() if v is not None}

    # The check's name.
    name: str
    # Its newest result other than `skipped`; `skipped` when every result was.
    latest: str
    # How many results in a row, from the newest, equal `latest`, over its 50 newest
    # results with `skipped` ones left out.
    streak: int
    # How many of its checks failed or errored, all of them.
    failures: int | None = None
    # When it last ran, ISO UTC.
    last_ran_at: str | None = None
    # The requirement ids its checks named.
    requirements: list[str] | None = None


class CheckRowView(BaseModel):
    # The check's id.
    check_id: str
    # What ran.
    name: str
    # The command line, masked.
    command: str = ""
    # How it ended.
    result: str
    # What it found, masked.
    summary: str = ""
    # The requirement id it checks; "" for none.
    requirement: str = ""
    # `hook`, `agent` or `ci`.
    source: str = ""
    # The subagent that ran it; "" for the run's own agent.
    subagent: str = ""
    # When it ran, ISO UTC.
    ran_at: str = ""
    # How long it ran, in milliseconds.
    duration_ms: int = 0
    # The principal that reported it: a CI job's token, or the run's person.
    actor: str = ""


class CommitIn(BaseModel):
    # The commit's full sha, 40 or 64 hex digits; stored lower-cased.
    sha: str = Field(pattern=r"^[0-9a-fA-F]{40}([0-9a-fA-F]{24})?$")
    # The branch it was made on; "" takes the run's branch.
    branch: str = Field(default="", max_length=BRANCH_CHARS)
    # Its subject line; credential-shaped spans are stored as [redacted].
    subject: str = Field(default="", max_length=SUBJECT_CHARS)
    # When it was made; null when unknown.
    committed_at: datetime | None = None


class RunCommit(BaseModel):
    # The commit's sha, lower case.
    sha: str
    # The 10-hex id of the repository it was reported in.
    repo_id: str
    # The branch it was made on; "" when unknown.
    branch: str = ""
    # Its subject line, masked.
    subject: str = ""
    # When it was made, ISO UTC; "" when unknown.
    committed_at: str = ""
    # The pull request it belongs to; 0 while pending, and for a push straight to the trunk.
    pr_number: int = 0
    # `pending` (not resolved to a pull request yet), `linked` (to `pr_number`) or
    # `direct` (pushed straight to the trunk).
    state: Literal["pending", "linked", "direct"]
    # How it was linked: `explicit` (the run named the PR), `trailer` (a `Loom-Run:`
    # trailer), `branch`, `sha` or `direct`; "" while pending.
    source: str = ""
    # Whether its pull request merged.
    merged: bool = False
    # When its pull request merged, ISO UTC; "" when not merged.
    merged_at: str = ""


class RunPr(BaseModel):
    # The 10-hex id of its repository.
    repo_id: str
    # The pull request's number.
    pr_number: int
    # The strongest way the run is linked to it: `explicit`, `trailer`, `sha`, `branch`.
    source: str = ""
    # Whether it merged.
    merged: bool = False
    # When it merged, ISO UTC; "" when not merged.
    merged_at: str = ""
    # Its merge commit; "" when not merged or not known.
    merge_sha: str = ""


class RunPending(BaseModel):
    # The pending commit's sha.
    sha: str
    # The 10-hex id of the repository it was reported in.
    repo_id: str
    # Why it is not linked to a pull request yet: `pr_history_off` (the deployment reads
    # no PR history), `repo_not_indexed` (the repository is not in the code index the
    # caller reads) or `not_merged` (no merged pull request holds it yet).
    cause: Literal["pr_history_off", "repo_not_indexed", "not_merged"]


class RunCode(BaseModel):
    """The commits and pull requests a run produced.

    Of a repository whose code index the caller does not read, only what the run reported
    itself: a commit the PR history pass resolved reads as `pending` (`repo_not_indexed`),
    a pull request only a trailer names is left out, and no pull request carries merge
    facts."""

    # The commits the run reported, oldest first, at most 500 links.
    commits: list[RunCommit] = Field(default_factory=list)
    # The pull requests the run is linked to, by repository and number.
    prs: list[RunPr] = Field(default_factory=list)
    # Each pending commit with why it is pending.
    pending: list[RunPending] = Field(default_factory=list)


class LinkedRequirement(BaseModel):
    """A requirement of a linked run and whether it is covered.
    Keys that are null are left off the wire."""

    @model_serializer(mode="wrap")
    def _drop_none(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return {k: v for k, v in handler(self).items() if v is not None}

    # The requirement's id.
    id: str
    # Whether a check naming it passed and no later check of that name failed.
    covered: bool
    # What it requires; on a run the caller reads.
    text: str | None = None


class LinkedRun(BaseModel):
    """A run linked to a pull request or a direct push, as a code answer lists it.
    Keys that are null are left off the wire."""

    @model_serializer(mode="wrap")
    def _drop_none(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return {k: v for k, v in handler(self).items() if v is not None}

    # The run's id.
    run_id: str
    # The run's namespace.
    namespace: str
    # The pull request it is linked to; 0 for a push straight to the trunk.
    pr_number: int = 0
    # The run's agent.
    agent: str = ""
    # The run's client (`claude-code`, `codex`, `sdk-python`, ...).
    client: str = ""
    # The run's person: the principal whose run it is.
    started_by: str = ""
    # When the run started, ISO UTC.
    started_at: str = ""
    # The run's status: `active`, `completed`, `failed` or `cancelled`.
    outcome: str = ""
    # True when the caller sees only the run's presence, not the run.
    presence_only: bool = False
    # How the run is linked: `explicit`, `trailer`, `sha`, `branch` or `direct`.
    link_source: str = ""
    # The run's goal, its first 200 characters.
    goal: str | None = None
    # What the run did and dropped.
    summary: RunSummary | None = None
    # The run's requirements with their coverage.
    requirements: list[LinkedRequirement] | None = None
    # One entry per check name the run reported.
    checks: list[CheckSummaryView] | None = None
    # The decisions recorded under the run's id, newest first.
    decisions: list[DecisionRow] | None = None


class RunBeginInput(BaseModel):
    org: str
    namespace: str
    agent: str
    user_id: str = Field(default=SENTINEL)
    # The conversation this run belongs to. Joins the run to the memories,
    # observations and model turns (loom.agent_turn_usage) already keyed by
    # session — cost per run comes from here without another write. Kept on a
    # re-sent begin of the same run_id that names none.
    session_id: str = Field(default=SENTINEL)
    # The run's id; empty or "-" = the server mints one. A caller-supplied id
    # serves end-to-end tracing (re-sending the same id is a replace, not a
    # duplicate). A begin naming an id the server reserves
    # (`server/tasks/domain/session_runs.py`) is answered with an id of its own.
    run_id: str = Field(default="", max_length=128)
    # What the run sets out to do, in the agent's words; stored on the run row.
    goal: str = Field(min_length=1, max_length=2000)
    # The original request that started the run, verbatim; empty when not given.
    user_request: str = Field(default="", max_length=8000)
    # What a successful run should produce; stored for later review, empty when not given.
    expected_outcome: str = Field(default="", max_length=2000)
    # Free-text label of where the run executes (e.g. `ci`, `local`); stored as given.
    environment: str = Field(default="", max_length=128)
    # The model the agent runs on; stored as given, empty when not given.
    model: str = Field(default="", max_length=128)
    consumer: str = Field(default="", max_length=64)
    # The agent's role in a multi-agent run — planner, executor, critic, or
    # the team's own word. Stored in metadata.role; a
    # reflection written at run.complete carries the tag `role:<role>` so a
    # same-role agent's memory.search(role=...) prefers it.
    role: str = Field(default="", max_length=64)
    # Free-form key/values stored on the run, except `session_run`, which only the
    # server writes (one sent is dropped); `role`, when set, is added to it.
    # `session_run` names the run of the MCP session the run was opened in, which
    # labels that session's reads.
    metadata: dict[str, Any] = Field(default_factory=dict)
    # Model spend in USD the run may reach; needs a session_id (0 = none, kept on a
    # re-sent begin of the same run_id). Rounded to 6 places, so the smallest
    # budget is 0.000001. Hidden over MCP, which hides session_id.
    budget_usd: float = Field(default=0.0, ge=0.0, le=100_000.0, json_schema_extra=MCP_HIDDEN)
    # Seconds the run may take (0 = none, kept on a re-sent begin of the same run_id).
    budget_seconds: int = Field(default=0, ge=0, le=30 * 86400)
    # What the run must achieve, at most 20 `{id, text}` items with ids unique in the run
    # (a repeated id is refused, 422). Stored on the run; a re-sent begin that sends none
    # keeps the stored list, which no call clears. Hidden over MCP: a run's caller, not
    # the agent that runs it, sets them.
    requirements: list[Requirement] = Field(
        default_factory=list, max_length=20, json_schema_extra=MCP_HIDDEN
    )
    # The repository the run works in: `host/owner/name`, a remote URL, `repo:<id>`, the
    # 10-hex id, `owner/name` or a code namespace; stored only while the run has none, as
    # run.progress takes it. Hidden over MCP with the four fields below: a run's caller
    # sets them from its checkout, not the agent it runs.
    repo: str = Field(default="", max_length=REF_MAX, json_schema_extra=MCP_HIDDEN)
    # The branch the run works on; "" keeps the stored one.
    branch: str = Field(default="", max_length=BRANCH_CHARS, json_schema_extra=MCP_HIDDEN)
    # The commit the run's checkout is at, hex; "" keeps the stored one.
    head_sha: str = Field(
        default="", max_length=64, pattern=r"^[0-9a-fA-F]{0,64}$", json_schema_extra=MCP_HIDDEN
    )
    # The commit the run's work started from, hex; "" keeps the stored one.
    base_commit: str = Field(
        default="", max_length=64, pattern=r"^[0-9a-fA-F]{0,64}$", json_schema_extra=MCP_HIDDEN
    )
    # The task the run works on, a Loom task id or the team's own; "" keeps the stored one.
    task_id: str = Field(default="", max_length=TASK_ID_CHARS, json_schema_extra=MCP_HIDDEN)
    # Whether people outside the run's namespace may see that it runs; null keeps the
    # stored choice, and a run no begin chose for stores `off`. `on` shows the run's
    # presence (never its goal, replies, summaries or commands) to its repository's
    # maintainers, and an anonymous overlap to the readers of its code index, as
    # `LOOM_RUN_PRESENCE_SCOPE` says. Stored and answered in run.get's `state`. Forced
    # `off` when metadata says `off_record`. Hidden over MCP: the run's person chooses
    # it, not the agent.
    presence: Presence | None = Field(default=None, json_schema_extra=MCP_HIDDEN)

    @field_validator("budget_usd")
    @classmethod
    def _to_six_places(cls, v: float) -> float:
        # run.get rounds cost to 6 places, so the budget is kept to the same.
        rounded = round(v, 6)
        if v > 0 and rounded == 0:
            raise ValueError("budget_usd is kept to 6 places; the smallest is 0.000001")
        return rounded

    @model_validator(mode="after")
    def _cost_budget_has_a_session(self) -> RunBeginInput:
        if self.budget_usd > 0 and not names_session(self.session_id):
            raise ValueError("budget_usd needs a session_id: a run's spend is its session's turns")
        return self


class RunBeginOutput(BaseModel):
    run_id: str
    # Always `active` for a run just opened.
    status: RunStatus = "active"
    # When the run started, ISO UTC with a `Z`; a re-sent `run_id` keeps the first start.
    started_at: str
    # Protocol nudge: what to do with the run_id. Descriptions are read once;
    # a field on the response is read every call.
    next: str = ""


class RunReflection(BaseModel):
    """Process learning from a run — hypotheses, not facts. Stored as ONE
    memory of memory_type="reflection" (key `reflection:<run_id>`), embedded
    so a later run can find it by similarity, but excluded from an unfiltered
    search or memory.ask: a lesson must be re-validated before it is
    stated as a claim. Each list is capped at 20 items of
    500 characters."""

    what_worked: list[str] = Field(default_factory=list, max_length=20)
    what_failed: list[str] = Field(default_factory=list, max_length=20)
    assumptions: list[str] = Field(default_factory=list, max_length=20)
    lessons: list[str] = Field(default_factory=list, max_length=20)
    improvements: list[str] = Field(default_factory=list, max_length=20)
    confidence: float = Field(default=0.7, ge=0.0, le=1.0)
    # Reflection grounding: the memory_keys (or evidence ids)
    # this lesson rests on. A `what_failed` or `lessons` item without any
    # evidence is a generalisation nobody can audit, so those two lists
    # require at least one key; the reflection memory records the keys and
    # a `derived_from` edge to each so the grounding grade sees them.
    evidence: list[str] = Field(default_factory=list, max_length=50)
    # Unvalidated lessons fade: the reflection memory expires after this many
    # days unless memory.verify or a positive outcome renews it. 0 = never.
    expires_in_days: int = Field(default=90, ge=0, le=3650)

    @model_validator(mode="after")
    def _grounded(self) -> RunReflection:
        cleaned = [str(k).strip() for k in self.evidence if str(k).strip()]
        if len(cleaned) != len(self.evidence):
            self.evidence = cleaned
        generalises = any(str(x).strip() for x in (*self.what_failed, *self.lessons))
        if generalises and not cleaned:
            raise ValueError(
                "reflection.evidence is required when what_failed or lessons is "
                "given: name the memory_keys the lesson rests on"
            )
        return self

    def is_empty(self) -> bool:
        return not any(
            (self.what_worked, self.what_failed, self.assumptions, self.lessons, self.improvements)
        )


class RunCompleteInput(BaseModel):
    org: str
    namespace: str
    # The run's user and conversation, as run.begin took them: a token narrowed to
    # one session resolves its scope from these, and completes only its own run.
    user_id: str = Field(default=SENTINEL)
    session_id: str = Field(default=SENTINEL)
    run_id: str = Field(min_length=1, max_length=128)
    # How the run ended: `completed`, `failed` or `cancelled`; also picks the default `outcome`.
    status: Literal["completed", "failed", "cancelled"]
    # The agent's final answer; stored on the run row.
    final_response: str = Field(default="", max_length=8000)
    # The agent's confidence in the result (0–1), stored on the run; 0 records the
    # session outcome label at full confidence.
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    # memory_keys the agent actually relied on (a subset of what it recalled).
    # Each gets a `used` usage event; on a positive outcome, an `evidence`
    # event too — the credit-assignment signal a returned-but-ignored row
    # never earns; on a negative outcome, a `harm` event.
    memories_used: list[str] = Field(default_factory=list, max_length=500)
    # The version of each `memories_used` key, in the same order, as memory.ask answered
    # it in `memory_key_versions`; decimal text (a memory version is above 2^53, which a
    # JSON number rounds in some clients) or an integer; 0 for unknown. Empty: no version
    # is known. A non-empty list of another length than `memories_used` is refused (422).
    # No `description`: the default tool listing that carries this op has no room for it,
    # and the op's text names the field.
    used_versions: list[int | str] = Field(default_factory=list, max_length=500)
    # The memory_keys the client put in front of the model (after any prompt cap); when
    # set, only memories_used keys in it earn credit, the rest are counted in
    # `undelivered`. Unset (null) bounds nothing; [] credits nothing. At most 500 keys: a
    # client that showed more sends only the used keys among them.
    memories_delivered: list[str] | None = Field(default=None, max_length=500)
    # The memory keys the session's Loom tools SERVED (the
    # plugin's PostToolUse hook stashes them from loom_search / memory.get
    # results and hands them over at SessionEnd). Recalled, not relied on:
    # `memories_used` above stays the agent's own reliance label;
    # this list only feeds run.get's live `recalled`, whose trace-log
    # derivation cannot see MCP reads ledgered under the connection's own
    # implicit run.
    recalled_keys: list[str] = Field(default_factory=list, max_length=500)
    # Outcome applied to memories_used. "" derives from status: completed →
    # positive, failed → negative, cancelled → none. Negative charges `harm`
    # to the memories used (never to the merely recalled); the fold floors
    # the search-side reinforcement at the write-time base, so one bad run
    # takes back earned boost, never the cosine rank, and never the row.
    outcome: Literal["", "positive", "negative", "none"] = ""
    # Event count each usage, evidence or harm event for `memories_used` carries (1–100).
    weight: int = Field(default=1, ge=1, le=100)
    # Wall-clock override; 0 = computed from started_at.
    duration_ms: int = Field(default=0, ge=0)
    # Key/values merged into the run's stored metadata; keys given here win, except the
    # server's own `session_run`, `retain` and `store_writes`. Only the server writes
    # `session_run` (one sent is dropped), the close sets `retain` to the retain mode it
    # applied, and it keeps `store_writes` in its shape with the caller as owner
    # (`run_privacy`).
    metadata: dict[str, Any] = Field(default_factory=dict)
    # Optional process learning, written as a `reflection` memory (see
    # RunReflection). Omit when nothing reusable was learned.
    reflection: RunReflection | None = None
    # What happens to the rows this run wrote. '' = the
    # server default (settings.memory_run_complete_retain, `keep`). `demote`
    # lowers their confidence now; `expire` sets an expiry with on_expire=
    # demote so the expiry sweep does it when the expiry passes. Pinned,
    # verified, promoted, locked, episodic and reflection rows are retained
    # whatever the mode. Never a tombstone.
    retain: Literal["", "keep", "demote", "expire"] = ""
    # What the run did and dropped, stored on the run. Omitted keeps the stored summary,
    # which a session brief saved under the run may have filled; an empty one clears it.
    summary: RunSummary | None = None
    # The checks the run ran, at most 50, stored as `run.progress` stores them. Not listed
    # over MCP: a run's client or its CI reports them.
    checks: list[CheckIn] = Field(
        default_factory=list, max_length=CHECKS_PER_CALL, json_schema_extra=MCP_HIDDEN
    )
    # The commits the run made, at most 50, stored as `run.progress` stores them. Not
    # listed over MCP, as `checks`.
    commits: list[CommitIn] = Field(
        default_factory=list, max_length=COMMITS_PER_CALL, json_schema_extra=MCP_HIDDEN
    )
    # The pull request the run opened, as `run.progress` takes it; null for none. Not
    # listed over MCP, as `checks`.
    pr_number: int | None = Field(
        default=None, ge=1, le=PR_NUMBER_MAX, json_schema_extra=MCP_HIDDEN
    )

    @field_validator("used_versions")
    @classmethod
    def _decimal(cls, v: list[int | str]) -> list[int | str]:
        return [version_number(entry) for entry in v]


class RunCompleteOutput(BaseModel):
    run_id: str
    # The status the run was closed with.
    status: RunStatus
    # Run length in milliseconds: `duration_ms` from the call, else now minus `started_at`.
    duration_ms: int
    # memories_used keys that resolved to a live memory row (each got `used`).
    used_applied: int = 0
    # memories_used keys left uncredited because memories_delivered did not name them.
    undelivered: int = 0
    # rows that also received a positive-outcome evidence event.
    evidence_applied: int = 0
    # rows that received a negative-outcome harm event.
    harm_applied: int = 0
    # memory_keys written under this run_id (derived from loom.memory).
    memories_written: list[str] = Field(default_factory=list)
    # distinct memory_keys memory.search returned under this run_id — needs
    # LOOM_SEARCH_TRACE_LOG_ENABLED; -1 when the trace log is off.
    recalled: int = -1
    # episodic observations (observe.record) tagged with this run_id.
    observations: int = 0
    # procedural memories in memories_used that got a procedure.record_run
    # row (path empty, ok = the run's outcome) — the ledger procedure.evolve
    # reads. 0 on a `none` outcome.
    procedure_runs_recorded: int = 0
    # memory_key of the reflection written from `reflection`; "" when none.
    reflection_key: str = ""
    # Retention counts over the rows this run wrote.
    retain: str = "keep"
    # Rows this run wrote that the `demote`/`expire` mode left alone (pinned, verified, …); 0
    # under `keep`.
    retained: int = 0
    # Rows whose confidence was lowered by `retain=demote`.
    demoted: int = 0
    # Rows given an expiry by `retain=expire`.
    expiring: int = 0
    # The checks stored, one for each distinct check id the call sent.
    checks_recorded: int = 0
    # The commits stored: those of the call's distinct shas the run had not reported.
    commits_recorded: int = 0


class RunProgressInput(BaseModel):
    org: str
    namespace: str
    # The run's user and conversation, as run.begin took them (empty reads as `-`): a
    # token narrowed to one session resolves its scope from these, and reports only on
    # its own run.
    user_id: IdentityName = Field(default=SENTINEL)
    session_id: IdentityName = Field(default=SENTINEL)
    # The run to report on; it must be in this namespace. "-" names no run: a report never
    # acts on the run an X-Loom-Run-Id header names.
    run_id: str = Field(min_length=1, max_length=128)
    # What the run is doing now, one sentence; null keeps the stored value, "" clears it.
    doing: str | None = Field(default=None, max_length=DOING_CHARS)
    # True between a person's prompt and the agent's reply; false after it; null keeps.
    turn_open: bool | None = None
    # A prompt waiting on the person: `permission` or `asked_in_session`; "" clears; null
    # keeps.
    waiting: Waiting | None = None
    # When the client took the turn and wait values above, as a number that only grows
    # within a run (milliseconds since the epoch); a value older than the stored one is
    # not applied. Null: the values apply in the order they arrive.
    signal_seq: int | None = Field(default=None, ge=0, le=9_007_199_254_740_991)
    # The last action, a few words ("ran pytest"); null keeps.
    last_action: str | None = Field(default=None, max_length=LAST_ACTION_CHARS)
    # The repository, as run.begin takes it; stored only while the run has none.
    repo: str | None = Field(default=None, max_length=REF_MAX)
    # The branch the run works on now; null keeps.
    branch: str | None = Field(default=None, max_length=BRANCH_CHARS)
    # The commit the run's checkout is at now, hex; null keeps.
    head_sha: str | None = Field(default=None, max_length=64, pattern=r"^[0-9a-fA-F]{0,64}$")
    # The commit the run's work started from, hex; null keeps.
    base_commit: str | None = Field(default=None, max_length=64, pattern=r"^[0-9a-fA-F]{0,64}$")
    # The task the run works on now; null keeps.
    task_id: str | None = Field(default=None, max_length=TASK_ID_CHARS)
    # The checks the run ran, at most 50: stored whatever the run's status and whoever of
    # the namespace's writers reports them (a CI job included), one for each check id. A
    # call that holds only checks, from the run's own person, counts as the run's
    # activity.
    checks: list[CheckIn] = Field(default_factory=list, max_length=CHECKS_PER_CALL)
    # The commits the run made, at most 50: stored whatever the run's status and whoever
    # of the namespace's writers reports them, once a sha, while the run has a
    # repository. Each stays pending until the PR history resolves it to a pull request.
    commits: list[CommitIn] = Field(default_factory=list, max_length=COMMITS_PER_CALL)
    # The pull request the run opened in its repository; null for none. Links to it the
    # run's pending commits on its branch made before it merged.
    pr_number: int | None = Field(default=None, ge=1, le=PR_NUMBER_MAX)

    @field_validator("run_id")
    @classmethod
    def _names_a_run(cls, v: str) -> str:
        if named(v.strip()) is None:
            raise ValueError("run_id names no run: pass the id of the run to report on")
        return v


class RunProgressOutput(BaseModel):
    # The run the report named.
    run_id: str
    # Whether the run's live state was written.
    state_recorded: bool = False
    # The checks stored, one for each distinct check id the call sent.
    checks_recorded: int = 0
    # The commits stored: those of the call's distinct shas the run had not reported.
    commits_recorded: int = 0
    # When the run first reported live state, ISO UTC; "" before.
    live_signal_at: str = ""
    # The fields not applied, each "field: reason": `run is <status>`, `not the run's
    # person`, `older signal`, `blacklisted`, `run already has a repository` or `run has
    # no repository` (commits and a pull request need one). A check's
    # text a blacklist pattern matches is stored empty and named by its place in
    # `checks`, as `checks[2].summary: blacklisted`.
    skipped: list[str] = Field(default_factory=list)


class RunIntentInput(BaseModel):
    """Record what a run is changing (files, symbols, a diff) and hear of the other active
    runs on the same code: the same file, the same symbol, or a caller of a changed
    symbol."""

    org: str
    namespace: str
    agent: str = Field(default="", max_length=128)
    user_id: IdentityName = Field(default=SENTINEL)
    session_id: IdentityName = Field(default=SENTINEL)
    # The run; "" names the run the X-Loom-Run-Id header names (the coding plugins send
    # it), which must be active in this namespace.
    run_id: str = Field(default="", max_length=128)
    # The repository: owner/name, a remote URL or `repo:<id>`; "" is the run's.
    repo: str = Field(default="", max_length=REF_MAX)
    # The branch the change is on; "" is the run's.
    branch: str = Field(default="", max_length=BRANCH_CHARS)
    # Repository-relative paths of the files being changed. Lockfiles, generated and
    # vendored files are left out.
    paths: list[Annotated[str, Field(max_length=INTENT_PATH_CHARS)]] = Field(
        default_factory=list, max_length=INTENT_PATHS
    )
    # Qualified names of the symbols the run plans to change.
    symbols: list[Annotated[str, Field(max_length=INTENT_SYMBOL_CHARS)]] = Field(
        default_factory=list, max_length=INTENT_SYMBOLS
    )
    # A unified diff of the change, as code.impact takes it: the definitions its hunks
    # touch and their callers are recorded too.
    diff: str = Field(default="", max_length=INTENT_DIFF_CHARS)
    # What the run plans to change, one sentence; stored on declared intents only.
    summary: str = Field(default="", max_length=INTENT_SUMMARY_CHARS)
    # `declared` for what the run plans (the answer then also lists `changed_on_trunk`),
    # `edited` for what it has changed.
    source: IntentSource = "edited"
    # The host's id of the subagent that made the change; "" for the main agent.
    subagent: str = Field(
        default="", max_length=INTENT_SUBAGENT_CHARS, json_schema_extra=MCP_HIDDEN
    )


class Overlap(BaseModel):
    """Another active run working on the same code."""

    # `same_path`: the same file; `same_symbol`: the same symbol; `radius`: one side
    # changes a symbol the other side's file calls.
    kind: OverlapKind
    # On `radius`: `calls` when your file calls the symbol the other run changes,
    # `called_by` when the other run's file calls the symbol you change; "" otherwise.
    direction: OverlapDirection = ""
    # Your file the overlap is on: the file both runs change, or on `calls` your file that
    # calls the symbol; "" on `called_by` and for a symbol no code index places in a file.
    path: str = ""
    # The symbol the overlap is on; "" for a file.
    symbol: str = ""
    # True when the other run is not shown to you (you read its repository's code index
    # but not its namespace): only your own `path` or `symbol` is named, and no id,
    # person, branch or other path.
    hidden: bool = False
    # True when only the other run's presence is shown to you (you maintain its
    # repository but do not read its namespace): no `summary`.
    presence_only: bool = False
    # The other run: its id, namespace, agent, client, principal and branch, and when it
    # was last active, ISO UTC. Absent on a hidden overlap.
    run_id: str | None = None
    namespace: str | None = None
    agent: str | None = None
    client: str | None = None
    actor: str | None = None
    branch: str | None = None
    last_activity_at: str | None = None
    # The other run's files that meet yours, at most 5. Absent on a hidden overlap.
    their_paths: list[str] | None = None
    # What the other run declared it plans to change, on `run.intent`. Absent on a hidden
    # or presence overlap, and on every overlap of `run.active`'s `intents`.
    summary: str | None = None
    # True when the other run is your own (another checkout of yours). Absent on a hidden
    # overlap.
    own: bool | None = None

    @model_serializer(mode="wrap")
    def _omit_unshown(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # What is not shown is absent, not null.
        data: dict[str, Any] = handler(self)
        return {k: v for k, v in data.items() if v is not None}


class IntentSummary(BaseModel):
    """What a run listed by `run.active` reports changing."""

    # How many files the run reported changing (path intents), as kept for 30 days.
    paths: int = 0
    # Up to 10 of those files.
    sample: list[str] = Field(default_factory=list)
    # The run's overlaps with the other live runs of the listed runs' repositories, the
    # closest first, at most 20, as `run.intent` answers them but with no `summary`: a
    # live run is an active one of a namespace the call reads, or of another namespace
    # with presence and activity in the last hour. A run you see only as presence is
    # `presence_only`, one you may not see `hidden`; a run of a repository you cannot
    # read is not answered.
    overlaps: list[Overlap] = Field(default_factory=list)


class VisibleTo(BaseModel):
    # `you`; `namespace_readers`, the readers of the namespace `name`; `repo_maintainers`
    # or `repo_readers`, the maintainers (admin on its code namespace) or every reader of
    # the code index of the repository `name` (owner/name, or its id when the run gave no
    # name), who see the run's presence when the code index holds the repository.
    kind: VisibleKind
    # The namespace or the repository; "" for `you`.
    name: str = ""


class TrunkChange(BaseModel):
    # One of your files that changed on trunk since the run's base commit.
    path: str
    # The PR that changed it; 0 when it is known from the repository's history alone.
    pr_number: int = 0
    # When that PR merged, ISO UTC; "" with no PR.
    merged_at: str = ""


class RunIntentOutput(BaseModel):
    # The intent rows written: one per file, symbol and caller.
    recorded: int = 0
    # The run the intents were recorded under.
    run_id: str
    # The other active runs on the same code, the closest first, at most 20.
    overlaps: list[Overlap] = Field(default_factory=list)
    # On a `declared` call, your files that changed on trunk since the run's base commit,
    # at most 20.
    changed_on_trunk: list[TrunkChange] = Field(default_factory=list)
    # Why less was done: `off_record` (the run records nothing), `run_not_active`,
    # `no_repository` (neither the call nor the run names a repository): nothing
    # recorded; `repo_not_indexed`: files and named symbols recorded; no diff, caller or
    # trunk read.
    cause: Literal["", "repo_not_indexed", "no_repository", "run_not_active", "off_record"] = ""
    # True when an overlap read reached its row limit: the least recently seen intents of
    # other runs were left out.
    truncated: bool = False


class IntentView(BaseModel):
    # The 10-hex id of the file's repository: the run's, or for a caller of a symbol it
    # changes, another repository of its group.
    repo_id: str
    # The file, repository-relative; "" for a symbol the code index does not place.
    path: str
    # The symbol; "" for a file.
    symbol: str = ""
    # `edited` or `declared`.
    source: str
    # `path`, `symbol` or `radius` (a file that calls a symbol the run changes).
    kind: str
    # When the run first and last reported it, ISO UTC.
    first_seen: str
    last_seen: str


class RunRetractCreditInput(BaseModel):
    """Cancel the usage credit of one run, or of the caller's labels over at most 30 days.

    Name exactly one of `run_id` and `since`; `until` goes with `since`. Each label
    (`used`, `evidence`, `harm`) gets an event of the opposite count, so the totals net to
    what they were before it and the ledger keeps both. With
    retention_memory_usage_events_days above 0, only labels credited in its last N - 1
    days are found: a window that starts earlier cancels the part inside them."""

    org: str
    namespace: str
    # The run whose credit to cancel ("" = none; set it or `since`, not both): the
    # caller's own labels on it, or every principal's for an admin of the namespace, who
    # also reaches a run with labels but no ledger row there. A run with no ledger row
    # whose labels all left the usage retention answers as missing; one with a row
    # answers with nothing retracted.
    run_id: str = Field(default="", max_length=128)
    # Start of the window (UTC), from the start of its second, at most 30 days before
    # `until`; set it or `run_id`, not both: the caller's own labels credited at or after
    # it, in any run or none.
    since: datetime | None = None
    # End of the window, exclusive (UTC); unset or later than now means now, and an
    # `until` inside a second covers that whole second.
    until: datetime | None = None
    # True reports what would be cancelled and writes nothing.
    dry_run: bool = False


class RunRetractCreditOutput(BaseModel):
    # The run named, or "" for a window.
    run_id: str = ""
    # Memories whose `used` credit was cancelled (or would be, under dry_run).
    used_retracted: int = 0
    # Memories whose `evidence` credit was cancelled.
    evidence_retracted: int = 0
    # Memories whose `harm` charge was cancelled.
    harm_retracted: int = 0
    # Compensating events sent (0 under dry_run, and when the credit was already cancelled).
    events_written: int = 0
    # True when more credit is left in scope than one call cancels (or a dry run counts);
    # call again to cancel the rest.
    more: bool = False
    # True when the call only reported and wrote nothing.
    dry_run: bool = False


class RunRow(ProjectedRow):
    run_id: str
    agent: str = ""
    user_id: str = "-"
    session_id: str = "-"
    goal: str = ""
    user_request: str = ""
    expected_outcome: str = ""
    environment: str = ""
    model: str = ""
    consumer: str = ""
    status: RunStatus = "active"
    started_at: str = ""
    completed_at: str = ""
    duration_ms: int = 0
    final_response: str = ""
    confidence: float = 0.0
    # The graded outcome run.grade set after close ('' =
    # not graded). `status` says the run ended; `grade` says whether its
    # result held up.
    grade: str = ""
    grade_source: str = ""
    grade_reason: str = ""
    grade_ref: str = ""
    graded_at: str = ""
    memories_used: list[str] = Field(default_factory=list)
    # The version the client named beside each key of `memories_used`, in the same
    # order, as decimal text ("0" = none named); empty when the report named no version.
    used_versions: list[str] = Field(default_factory=list)
    memories_written: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
    # The budget run.begin set; 0 = none.
    budget_usd: float = 0.0
    budget_seconds: int = 0


class RunGradeInput(BaseModel):
    """A verdict on a CLOSED run, usually days after it —
    a maintainer confirmed the finding, CI passed, a reviewer rejected it.

    `run.complete`'s status says the run ended; the grade says whether its
    result held up. Address one run by `run_id`, or every closed run of a
    session by `session_id` (e.g. `pr_<number>`). A regrade replaces the
    run's verdict. Every memory in the run's `memories_used` is counted
    against the grade — the counts `memory.proposals` shows. Under an
    owner-set `proposal_policy` of mode `auto`, the grade rejects a proposal
    among them once its failed graded runs reach `reject_after_fails`
    (0 = never). No policy accepts a proposal; a human administrator who is
    not its proposer accepts it with `memory.proposal_decide`."""

    org: str
    namespace: str
    # The run to grade; "" or "-" = none. Name exactly one of run_id and session_id.
    run_id: str = Field(default="", max_length=128)
    # Every closed run of this session; "" or "-" = none.
    session_id: str = Field(default="", max_length=256)
    # The verdict: `pass` (the result held up) or `fail`.
    grade: Literal["pass", "fail"]
    # Who graded: `maintainer`, `ci`, `reviewer`, `judge`… (free text, short).
    source: str = Field(default="caller", min_length=1, max_length=64)
    # Why the grade was given; stored on the run as `grade_reason`.
    reason: str = Field(default="", max_length=2000)
    # What the grade rests on: a URL, a finding key, a check run id.
    ref: str = Field(default="", max_length=512)

    @model_validator(mode="after")
    def _at_most_one_target(self) -> RunGradeInput:
        # Naming neither is refused by the handler, after the read-scope gate.
        self.run_id = named(self.run_id.strip()) or ""
        self.session_id = named(self.session_id.strip()) or ""
        if self.run_id and self.session_id:
            raise ValueError("pass exactly one of run_id or session_id")
        return self


class RunGradeProposal(BaseModel):
    memory_key: str
    # Always `reject`: no policy accepts a proposal.
    decision: Literal["accept", "reject"]
    # The graded passes and fails of the proposal's current text, as `memory.proposals`
    # counts them: the runs that started at or after that text was first written.
    passes: int
    fails: int


class RunGradeOutput(BaseModel):
    # Runs whose grade was written (a closed run whose verdict changed).
    graded: int = 0
    # Ids of the runs whose grade was written.
    run_ids: list[str] = Field(default_factory=list)
    # Runs of the target left alone because they are still active (not closed).
    skipped_active: int = 0
    # Closed runs that already carried this grade, source, reason and ref.
    unchanged: int = 0
    # Distinct memories the graded runs relied on (memories_used).
    memories_counted: int = 0
    # Proposals the owner-set `auto` policy rejected on this grade, each at
    # `reject_after_fails` failed graded runs; no policy accepts a proposal.
    proposals_decided: list[RunGradeProposal] = Field(default_factory=list)


class RunGetInput(BaseModel):
    org: str
    namespace: str
    run_id: str = Field(min_length=1, max_length=128)


class RunStateView(BaseModel):
    """A run's live state and the state computed from it."""

    # `working`, `waiting_on_person`, `stuck`, `unknown` (no live signal yet), or the
    # closed status.
    state: StateLabel
    # Why: `question` (the run has an open question), `task_blocked` (the Loom task its
    # `task_id` names is blocked on a person), `permission`, `asked_in_session`,
    # `no_live_signal`, `repeated_failure` (a check failed or errored
    # `LOOM_RUN_STUCK_FAIL_STREAK` times in a row), `turn_ended`, `idle`, the closed
    # status, or "" while working.
    reason: str = ""
    # Since when the state holds, ISO UTC.
    state_since: str = ""
    # The repository as owner/name, for display; "" when none was reported.
    repo: str = ""
    # The repository's 10-hex id; "" when the reference named none Loom can identify.
    repo_id: str = ""
    # The branch the run reported; "" when none.
    branch: str = ""
    # The commit the run's checkout is at, hex; "" when not reported.
    head_sha: str = ""
    # The commit the run's work started from, hex; "" when not reported.
    base_commit: str = ""
    # The task the run works on, a Loom task id or the team's own; "" when none.
    task_id: str = ""
    # True while a turn is open, false after the agent replied; null for a client that
    # does not report turns.
    turn_open: bool | None = None
    # The prompt waiting on the person: `permission`, `asked_in_session`, or "".
    waiting: str = ""
    # When that prompt started waiting, ISO UTC; "" without one.
    waiting_since: str = ""
    # When the run first reported live state, ISO UTC; "" before.
    live_signal_at: str = ""
    # When the run last reported anything, ISO UTC.
    last_activity_at: str = ""
    # What the run said it is doing, one sentence.
    doing: str = ""
    # The run's last action, a few words.
    last_action: str = ""
    # The run's choice of whether people outside its namespace may see that it runs: `on`
    # shows its presence to its repository's maintainers (`LOOM_RUN_PRESENCE_SCOPE`).
    presence: Presence = "off"
    # The run's client (`claude-code`, `codex`, `sdk-python`, ...).
    client: str = ""
    # The principal whose run it is: the first to begin it.
    actor: str = ""


class RunGetOutput(BaseModel):
    # False when no run with this id exists in the namespace; every other field is then empty.
    found: bool
    # The run row; `None` when not found.
    run: RunRow | None = None
    # Live derivations (not stored on the row): what the run recalled, wrote,
    # observed and cost. Recalled needs the trace log (-1 = off).
    recalled: int = -1
    # Keys memory.search returned under the run plus keys the hooks reported as served;
    # empty when neither is known.
    recalled_keys: list[str] = Field(default_factory=list)
    # Keys written under this run's id, read live from `loom.memory`.
    memories_written: list[str] = Field(default_factory=list)
    # Episodic observations (`observe.record`) tagged with this run's id.
    observations: int = 0
    # The session's turns in loom.agent_turn_usage (the plugin's Stop hook writes
    # them) made while the run was open; 0 when the run has no session or the
    # hook is not installed.
    turns: int = 0
    # Those turns whose model the price table does not know: each costs 0, so
    # `cost_usd` and a cost budget leave them out.
    unpriced_turns: int = 0
    # Summed model cost in USD of those turns; 0 as for `turns`.
    cost_usd: float = 0.0
    # Seconds from started_at to completed_at (to now while active), on the
    # server's clock; not duration_ms.
    elapsed_seconds: int = 0
    # The budgets the run has gone past: `cost` (cost_usd > budget_usd) and
    # `time` (elapsed_seconds > budget_seconds). Empty when within budget or
    # when run.begin set none.
    over_budget: list[BudgetKind] = Field(default_factory=list)
    # What the run did and dropped, from run.complete or a session brief saved under the
    # run; null when it has none.
    summary: RunSummary | None = None
    # The requirements run.begin stored, in the order given.
    requirements: list[RequirementView] = Field(default_factory=list)
    # The decisions recorded under the run's id (decision.record with its run_id), newest
    # first, at most 50.
    decisions: list[DecisionRow] = Field(default_factory=list)
    # The run's live state and the state computed from it; null for an MCP session's run
    # and a curator's, which report none, and when the read fails (`run_get: state_failed`
    # in `degraded`). When what the run waits on cannot be read, the state is computed
    # without it (`run_get: waits_failed`).
    state: RunStateView | None = None
    # True when the run is the caller's own: its principal is one of the caller's spellings.
    own: bool = False
    # Each check name the run reported, by name, with its newest result and streak; empty
    # when the checks cannot be read (`run_get: checks_failed` in `degraded`).
    checks: list[CheckSummaryView] = Field(default_factory=list)
    # The run's newest checks, at most 200, newest first.
    check_runs: list[CheckRowView] = Field(default_factory=list)
    # What the run reported changing in its repository (run.intent), the most recently
    # reported first, at most 500. Its rows from the code index (a file that calls a
    # symbol it changes, a symbol at its file) are listed only when you read the code
    # index of their repository.
    intents: list[IntentView] = Field(default_factory=list)
    # True when the run began more than 30 days ago, longer than intents are kept, and it
    # lists none: any it reported have expired.
    intents_expired: bool = False
    # The commits and pull requests the run produced, and why each pending commit is
    # pending; empty when they cannot be read (`run_get: code_failed` in `degraded`).
    code: RunCode = Field(default_factory=RunCode)
    # The questions the run asked a person (question.ask), newest first, at most 50; a
    # question waiting in a namespace you cannot read is left out. Empty when they cannot
    # be read (`run_get: questions_failed` in `degraded`).
    questions: list[QuestionSummary] = Field(default_factory=list)
    # Who sees the run, on your own run only: you, the readers of its namespace and, while
    # it shows its presence, its repository's maintainers or readers; null on another's.
    visible_to: list[VisibleTo] | None = None
    # The run's working directory, as its client recorded it, on your own run only; null
    # on another's and when none was recorded.
    cwd: str | None = None


class RunActiveInput(BaseModel):
    org: str
    namespace: str
    # Other namespaces whose runs are listed beside `namespace`'s, at most 20 (`@me` is
    # the end user's personal collection). One the caller may not read is left out and
    # missing from `namespaces_read`, never refused.
    namespaces: Annotated[NamedNamespaces, Field(max_length=20)] = Field(default_factory=list)
    # Only the runs in these repositories, at most 10: `host/owner/name`, a remote URL,
    # `repo:<id>`, the 10-hex id, or an `owner/name` or code namespace the code index
    # holds. A reference that names no repository id matches no run. Also lists the
    # presence of the active runs of other namespaces in them, for each one whose
    # presence you may see: one you maintain, or, under `LOOM_RUN_PRESENCE_SCOPE=readers`,
    # one whose code index you read (`repos_read` says why not).
    repos: list[Annotated[str, Field(min_length=1, max_length=REF_MAX)]] = Field(
        default_factory=list, max_length=10
    )
    # Also list the presence of the active runs of other namespaces in the repositories of
    # your own active runs, for each one you maintain or, under
    # `LOOM_RUN_PRESENCE_SCOPE=readers`, whose code index you read (`repos_read` says why
    # not).
    my_repos: bool = False
    # Also answer each run's `intents`: how many files it changes, ten of them, and its
    # overlaps with other live runs. Without it no intent is read and `intents` is absent.
    with_intents: bool = False
    # Only the runs in these states; empty lists every state.
    states: list[StateLabel] = Field(default_factory=list, max_length=7)
    # Only the caller's own runs: those whose `actor` is one of the caller's spellings.
    mine: bool = False
    # Only the runs whose `actor` is one of these principals (`human:<subject>`,
    # `process:<subject>`), compared in any case.
    actors: list[Annotated[str, Field(min_length=1, max_length=256)]] = Field(
        default_factory=list, max_length=20
    )
    # Only the runs of these clients (`claude-code`, `codex`, `sdk-python`, ...).
    clients: list[Annotated[str, Field(min_length=1, max_length=64)]] = Field(
        default_factory=list, max_length=10
    )
    # Only the runs working on this task; "" is no filter.
    task_id: str = Field(default="", max_length=TASK_ID_CHARS)
    # Only the runs linked to this pull request of the one repository `repos` names, open
    # or merged, from every namespace the caller reads, whichever `namespaces` names; 0 is
    # no filter. With a number, `repos` holds exactly one entry (422 `ONE_REPO_REQUIRED`).
    pr_number: int = Field(default=0, ge=0, le=PR_NUMBER_MAX)
    # Also list the runs closed in this many seconds; 0 lists active runs only. Above
    # 86,400 (a day) it needs `task_id` or `pr_number`.
    closed_within_seconds: int = Field(default=0, ge=0, le=CLOSED_WITHIN_TASK)
    # Seconds with an open turn and no report after which a run reads `stuck` (`idle`),
    # for this call; null reads `LOOM_RUN_STUCK_IDLE_SECONDS`.
    stuck_idle_seconds: int | None = Field(default=None, ge=60, le=86_400)
    # At most this many runs.
    limit: int = Field(default=100, ge=1, le=500)


class QuestionRef(BaseModel):
    """An open question, by what `question.answer` needs to answer it."""

    # The question's id.
    question_id: str
    # The question inbox it waits in.
    inbox: str
    # The namespace that owns the inbox, whose writers answer it.
    namespace: str


class ActiveRun(BaseModel):
    """One run `run.active` lists. Keys that are null are left off the wire."""

    @model_serializer(mode="wrap")
    def _drop_none(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return {k: v for k, v in handler(self).items() if v is not None}

    # The run's id.
    run_id: str
    # The namespace that holds the run.
    namespace: str
    # The agent the run was begun for.
    agent: str
    # The run's client (`claude-code`, `codex`, `sdk-python`, ...).
    client: str
    # The principal whose run it is: the first to begin it.
    actor: str
    # The repository as owner/name; "" when none was reported.
    repo: str
    # The repository's 10-hex id; "" when the reference named none Loom can identify.
    repo_id: str
    # The branch the run reported; "" when none.
    branch: str
    # `working`, `waiting_on_person`, `stuck`, `unknown` (no live state reported yet), or
    # the closed status.
    state: StateLabel
    # Why, as `run.get` answers it; "" while working.
    reason: str
    # Since when the state holds, ISO UTC.
    state_since: str
    # When the run last reported anything, ISO UTC.
    last_activity_at: str
    # When the run began, ISO UTC.
    started_at: str
    # Each check name the run reported, by name, with its newest result and streak; empty
    # for an active run that has reported no live state.
    checks: list[CheckSummaryView]
    # True when the run is in a namespace you do not read and only its presence is shown:
    # its id, namespace, agent, client, person, repository, branch, state, times, checks
    # (name, latest result, streak) and intents, never its goal, replies or commands.
    presence_only: bool = False
    # What the run reports changing; only with `with_intents`.
    intents: IntentSummary | None = None
    # How many open questions the active run asked, wherever they wait: one routed with
    # `to` into a namespace you do not read counts too; 0 for a closed run.
    open_questions: int = 0
    # The run's user, as run.begin took it.
    user_id: str | None = None
    # The run's conversation, as run.begin took it.
    session_id: str | None = None
    # The commit the run's checkout is at, hex; "" when not reported.
    head_sha: str | None = None
    # The task the run works on; "" when none.
    task_id: str | None = None
    # The run's goal, its first 200 characters.
    goal: str | None = None
    # What the run said it is doing, one sentence.
    doing: str | None = None
    # The run's last action, a few words.
    last_action: str | None = None
    # When the run closed, ISO UTC; "" while it is active.
    closed_at: str | None = None
    # True when the run is the caller's own: its principal is one of the caller's
    # spellings.
    own: bool | None = None
    # The run's working directory, as its client recorded it (`metadata.cwd`); only on
    # the caller's own runs, and absent when the client recorded none.
    cwd: str | None = None
    # The pull request the call named with `pr_number`, which the run is linked to;
    # absent from a call without one.
    pr_numbers: list[int] | None = None
    # Who sees the run; only on the caller's own runs.
    visible_to: list[VisibleTo] | None = None
    # The run's oldest open question that waits in a namespace you read, to open and
    # answer; absent when it has none there, and on a presence row.
    oldest_question: QuestionRef | None = None


# Why a repository's presence was not read for the caller (`RepoRead.cause`).
PresenceCause = Literal[
    "", "scope_off", "registry_unread", "not_maintainer", "no_access", "task_filter", "pr_filter"
]


class RepoRead(BaseModel):
    # The repository: its owner/name when you read its code index, else as named.
    repo: str
    # Its 10-hex id; "" for a reference that names none.
    repo_id: str
    # `maintainer` (admin on its code namespace), `reader` (you read its code index) or
    # `none`; `none` also when no grant was asked (`scope_off`, `task_filter`,
    # `pr_filter`).
    audience: Audience = "none"
    # Why no presence was read: "" (it was: the runs of other namespaces there that the
    # call's filters keep are listed); `scope_off` (`LOOM_RUN_PRESENCE_SCOPE` is off);
    # `registry_unread` (the code registry could not be read); `not_maintainer` (you read
    # its code index, and the scope shows presence to maintainers only); `no_access` (you
    # cannot read its code index, or the code index does not hold it); `task_filter`
    # (the call filters by `task_id`, which presence does not show); `pr_filter` (the
    # call names `pr_number`, which lists the runs linked to that pull request alone).
    cause: PresenceCause = ""


class RunActiveOutput(BaseModel):
    # The runs: the caller's own first, then waiting on a person, stuck, working,
    # unknown and closed, each by last activity, newest first; at most `limit`.
    runs: list[ActiveRun] = Field(default_factory=list)
    # True when more runs match than `runs` holds: past `limit`, past the 5,000 runs one
    # call reads or the 2,000 runs of other namespaces it reads by repository, or when an
    # intents read reached its 5,000 rows.
    truncated: bool = False
    # The namespaces read: `namespace` and each of `namespaces` the caller may read.
    namespaces_read: list[str] = Field(default_factory=list)
    # The repositories whose presence was asked for (`repos`, `my_repos`), each with your
    # audience on it and why its presence was not read.
    repos_read: list[RepoRead] = Field(default_factory=list)
    # `LOOM_RUN_PRESENCE_SCOPE` as this call read it: `maintainers`, `readers` or `off`.
    presence_scope: str = ""
    # When the answer was computed, ISO UTC; each run's state holds at this time.
    generated_at: str = ""


class RunRelianceInput(BaseModel):
    """What run `run_id`, or the one request `request_id`, was served, at which revisions, and
    what the run's client reported relying on.

    Each item has one state."""

    org: str
    namespace: str
    # The run whose reads and report are listed. Send it or `request_id`, not both.
    run_id: str = Field(default="", max_length=128)
    # List what this one request served instead of a run: the id its answer carried.
    # Every item is `returned`; a request has no report.
    request_id: str = Field(default="", max_length=128)
    # Also list what the run was served from these namespaces (`@me` is the end user's
    # personal collection). Each must be one the caller may read as a viewer, else the
    # call is refused (403). Empty: the run's namespace alone. Not with `request_id` or
    # `include_content`.
    namespaces: NamedNamespaces = Field(default_factory=list)
    # True adds, to each revision, the text the run was served where the history still
    # holds it (`match`, `served`) and, to each item, what it says now (`now`); at most
    # 200 items. Default false: identifiers only.
    include_content: bool = False
    # Only the items with these keys (memory keys, document URIs, skill names), at most
    # 200; empty lists every item. Reaches an item a long run's answer cut.
    keys: list[str] = Field(default_factory=list, max_length=200)

    @model_validator(mode="after")
    def _one_label(self) -> RunRelianceInput:
        if bool(self.run_id) == bool(self.request_id):
            raise ValueError("send exactly one of run_id and request_id")
        if self.namespaces and self.request_id:
            raise ValueError(
                "namespaces lists a run's reads in other namespaces inside the run's "
                "window, which a request does not have; send request_id without namespaces"
            )
        if self.namespaces and self.include_content:
            raise ValueError(
                "include_content reads the text of the run's own namespace; send it "
                "without namespaces"
            )
        return self


class RunReliancePassage(BaseModel):
    # The chunk's index in its document.
    chunk_idx: int
    # The chunk's text as stored at the ingestion the run was served.
    text: str


class RunRelianceServed(BaseModel):
    """What the history holds of one revision a run was served."""

    # A memory's value or a skill's body; null when it is withheld, redacted, or the
    # item is a document (its text is in `passages`).
    value: dict[str, Any] | list[Any] | str | int | float | bool | None = None
    # A document: the passages the run was served, in ingestion and chunk order.
    passages: list[RunReliancePassage] = Field(default_factory=list)
    # A document: the run read the whole document; knowledge.get with `revision` returns it.
    whole_document: bool = False
    # Why `value` is null though a revision is held: `refused` (the text matches a
    # deletion), `high` (the key held a high-sensitivity version: read it by key with
    # memory.get and `version`, which is audited). "" when the value is returned.
    withheld: Literal["", "refused", "high"] = ""
    # Set when the revision was redacted or anonymized: the marker stands for the text.
    redacted_at: datetime | None = None
    redaction_reason: str = ""
    # The stored version, as decimal text; a document's revision number.
    version: str = ""
    # When that version was recorded.
    recorded_at: datetime | None = None
    # A memory's writer and source class.
    actor: str = ""
    source_class: str = ""
    status: str = ""
    # When the content starts and stops holding, and where the start came from.
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    valid_basis: str | None = None
    # Against today: `current` (unchanged), `changed`, `deleted`.
    since: Literal["current", "changed", "deleted"] | None = None
    # When the next version replaced it; null while it is the newest.
    superseded_at: datetime | None = None


class RunRelianceNow(BaseModel):
    """What an item says today, beside what a run was served."""

    # False when today's read serves nothing for the item.
    found: bool = False
    # Today's version, as decimal text; a document's or a skill's revision number.
    version: str = ""
    recorded_at: datetime | None = None
    # Today's value, only for an item that changed since; null otherwise.
    value: dict[str, Any] | list[Any] | str | int | float | bool | None = None
    # `high`: today's value is not returned here; read it by key with memory.get.
    withheld: Literal["", "high"] = ""


class RunRelianceRevision(BaseModel):
    # The stored versions under which the run was served one content, ascending, as
    # decimal text: a memory version is the write time of its stored row in nanoseconds,
    # above 2^53. A document's revision number. Empty: the record holds the content by
    # its hash alone.
    versions: list[str] = Field(default_factory=list)
    # True when every read that served this revision carried a time field (known_as_of,
    # as_of, version or revision): the run read it as recorded at another time, so it
    # was not necessarily the current revision then.
    past_time: bool = False
    # With `include_content`: how the history names the revision. `hash`: by the
    # content hash the read held. `version`: by the stored version. `nearest_version`:
    # the newest stored version at or below it. `none`: not retained, removed or
    # withheld from this read; `served` is then absent. Null without `include_content`.
    match: Literal["hash", "version", "nearest_version", "none"] | None = None
    # With `include_content` and a `match` other than `none`: the revision as held.
    served: RunRelianceServed | None = None


class RunRelianceItem(BaseModel):
    # The namespace that holds the item: the run's, or one the call named. Empty only
    # in an answer of a build that does not send it: the item is then the run's.
    namespace: str = ""
    # `memory`, `document` or `skill`. A plain string: a reader of a stored value takes
    # one it does not know.
    kind: str
    # The memory key, the document's source URI, or the skill's name.
    key: str
    # One of the four states; `items` says what each means.
    state: RelianceState
    # The revisions the run's receipts hold for the item, highest version first. Empty:
    # the record names no revision (always so for `not_recorded`).
    revisions: list[RunRelianceRevision] = Field(default_factory=list)
    # The newest receipt of the item, ISO UTC; empty for `not_recorded`.
    last_served_at: str = ""
    # The version the report named for the item, as decimal text: the client's claim,
    # among `revisions` only for `reported_and_served`. Empty when the report named no
    # version, and on a `returned` item.
    reported_version: str = ""
    # With `include_content`: what the item says today. Null without it.
    now: RunRelianceNow | None = None


class RunRelianceOutput(BaseModel):
    # False when the namespace holds no run with this id, or no receipt of the request
    # id; `items` is then empty.
    found: bool
    # One entry per item: `returned` (served, not reported), `reported` (the client's
    # claim, for an item the record holds), `reported_and_served` (the claim names a
    # version the record holds for the item), `not_recorded` (reported, no record: not a
    # mismatch). Reported items first, in the order reported; then the others, last
    # served first.
    items: list[RunRelianceItem] = Field(default_factory=list)
    # True when the answer is cut: it keeps every reported item, then the items served
    # most recently, 500 recorded items in all (200 with `include_content`), and 32
    # recorded (content hash, version) pairs of each: those of the version its report
    # names, then the highest. A version read with and without its hash is two pairs,
    # and a receipt that names no revision is one: an item past its 32 pairs can list
    # fewer than 32 versions, or every version the record holds. `keys` reaches an item
    # a cut answer left out.
    truncated: bool = False
    # What the answer covers and every reason it may be incomplete: a run with no
    # receipt is never `complete`, so an empty list is not read as "nothing was served".
    # An id that is not found carries one too, never complete. Null only from a build
    # that does not send it.
    coverage: Coverage | None = None


class RunListInput(BaseModel):
    org: str
    namespace: str
    # Only this agent's runs; "", "*" or "-" = every agent.
    agent: str = ""
    # Only this session's runs; "", "*" or "-" = every session.
    session_id: str = ""
    # Only runs in this status; "" lists every status.
    status: Literal["", "active", "completed", "failed", "cancelled"] = ""
    # At most this many runs, in `order_by` order; the server caps it at 200.
    limit: int = Field(default=50, ge=1, le=200)
    # Runs to skip before the page (0-100,000); default 0, the first page.
    offset: int = Field(default=0, ge=0, le=100_000)
    # Sort by start time, duration (0 while active) or memories relied on; default newest first.
    order_by: Literal[
        "started_desc",
        "started_asc",
        "duration_desc",
        "duration_asc",
        "relied_on_desc",
        "relied_on_asc",
    ] = "started_desc"
    # Only runs whose goal, run id or agent holds this text, in any case; "" is no filter.
    q: str = Field(default="", max_length=200)
    # The Runs page folds runs that neither relied on nor wrote a memory, unless they
    # went off the record. Folding on the client, after `limit`, can leave a chatty
    # consumer's page empty: its newest runs are all hollow while filled runs sit
    # further back. `with` keeps only runs with a relied-on or written memory or an
    # off-the-record mark (`metadata.off_record`), `without` only the rest, ""
    # (default) every run. It is a WHERE clause, so `limit` counts the rows the
    # caller will actually see.
    memory_activity: Literal["", "with", "without"] = ""
    # `ungraded` / `graded` / a verdict (`pass`, `fail`);
    # "" = every run.
    grade: Literal["", "ungraded", "graded", "pass", "fail"] = ""
    # Only the runs whose read receipts name this item: a memory key, a document's
    # source URI or a skill's name, by `served_kind`. "" is no filter. A run opened
    # inside an MCP session is found through its session's run.
    served_key: str = Field(default="", max_length=2048)
    # What `served_key` names; default `memory`.
    served_kind: Literal["memory", "document", "skill"] = "memory"
    # The output fields the caller reads (a whitelist
    # resolved against the row model; an unknown name is a 422); unset, every
    # field. Every list operation is projectable.
    fields: list[str] | None = None


class RunListOutput(BaseModel):
    # Matching runs in `order_by` order (newest `started_at` first by default),
    # projected to `fields` when given.
    runs: list[RunRow]
    # How many runs match the filters; null on a full page after the first.
    total: int | None = None
    # With `served_key`: what the receipts cover, with a `cut` gap past 1,000 runs.
    # Null without it.
    coverage: Coverage | None = None
