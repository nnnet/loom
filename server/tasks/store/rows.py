"""The rows the task inbox statements read and write.

TypedDicts, not classes: a row read here is copied forward into the next
version row column for column (the ReplacingMergeTree rule), so it stays the
dict the driver returns. ``task_id`` and ``parent_task_id`` are UUID columns:
the driver reads them as ``uuid.UUID``, the handlers write them as ``str``.
"""

from __future__ import annotations

from datetime import datetime
from typing import NotRequired, TypedDict
from uuid import UUID

from server.tasks.domain.states import Disclosure, PolicyMode, RunStatus, TaskStatus


class InboxRow(TypedDict):
    """One ``loom.task_inboxes`` version (``INBOX_COLS``)."""

    org: str
    inbox: str
    owner_agent: str
    owner_namespace: str
    description: str
    posters: list[str]
    accept_disclosure: list[str]
    default_lease_seconds: int
    max_attempts: int
    max_defers: int
    triage_escalate_after_seconds: int
    webhook_url: str
    webhook_secret_ref: str
    created_by: str
    created_at: datetime
    updated_at: datetime
    version: int
    is_deleted: int


class PolicyRow(TypedDict):
    """One ``loom.task_poster_policies`` version (``POLICY_COLS``)."""

    org: str
    inbox: str
    poster: str
    kind: str
    mode: PolicyMode
    daily_cap: int
    require_evidence: list[str]
    promote_after: int
    require_human: int
    streak: int
    set_by: str
    set_at: datetime
    version: int
    is_deleted: int


class TaskRow(TypedDict, total=False):
    """One ``loom.tasks`` version (``TASK_COLS``). Not total: a list read
    projects the columns its caller asked for."""

    org: str
    inbox: str
    namespace: str
    task_id: str | UUID
    kind: str
    priority: int
    disclosure: Disclosure
    status: TaskStatus
    reason: str
    blocked_on: str
    not_before: datetime | None
    resume_at: datetime | None
    deadline: datetime | None
    defer_count: int
    title: str
    brief: str
    from_agent: str
    from_subject: str
    origin: str
    parent_task_id: str | UUID | None
    idempotency_key: str
    owner: str
    attempt: int
    fence: int
    lease_until: datetime | None
    outcome: str
    last_actor: str
    created_at: datetime
    updated_at: datetime
    version: int
    is_deleted: int
    # A question's asking run and person, computed by ClickHouse from the brief: read
    # through TASK_READ_FIELDS and the question statements, never written.
    q_run_namespace: str
    q_run_id: str
    q_addressed_to: str


class TaskEventRow(TypedDict):
    """One ``loom.task_events`` row (``EVENT_COLS``)."""

    org: str
    inbox: str
    namespace: str
    task_id: str | UUID
    seq: int
    event: str
    from_status: str
    to_status: str
    actor: str
    agent: str
    from_subject: str
    fence: int
    version: int
    reason: str
    patch: str
    note: str
    ts: datetime
    # Ordinary task writes use the DDL defaults; budget warnings set their scope.
    user_id: NotRequired[str]
    session_id: NotRequired[str]
    source_class: NotRequired[str]


class StaleTriageRow(TypedDict):
    """A triage task past its inbox's escalation threshold."""

    org: str
    inbox: str
    namespace: str
    task_id: str | UUID
    from_subject: str
    created_at: datetime
    after_s: int


class MissingLeaseRow(TypedDict):
    """A todo or triage task with no lease row."""

    task_id: str
    org: str
    inbox: str
    fence: int


class StrayLeaseRow(TypedDict):
    """An idle or expired lease row that disagrees with its task: `found` is '' when no
    task holds the id."""

    task_id: str
    owner: str
    lease_fence: int
    found: str
    status: str
    fence: int


class SweepCandidates(TypedDict):
    """What one sweep acts on."""

    expired: list[TaskRow]
    resume: list[TaskRow]
    stale_triage: list[StaleTriageRow]


class InboxCountRow(TypedDict):
    """Tasks per (inbox, status, blocked_on, for_me) and the oldest one's age."""

    inbox: str
    status: str
    blocked_on: str
    for_me: int
    n: int
    oldest: datetime


class QuestionCountRow(TypedDict):
    """Open questions per (namespace, inbox, for_me) and the oldest one's age."""

    namespace: str
    inbox: str
    for_me: int
    n: int
    oldest: datetime


class OpenQuestionRow(TypedDict):
    """An open question as the namespace worklist lists it: no title, no brief."""

    task_id: str | UUID
    inbox: str
    from_agent: str
    addressed: str
    created_at: datetime


class OpenCountRow(TypedDict):
    """The open questions one run asked that wait in one namespace: how many, when the
    oldest was asked, and that question's id and inbox."""

    run_ns: str
    rid: str
    namespace: str
    n: int
    oldest: datetime
    oldest_q: tuple[str, str]


class TaskWaitRow(TypedDict):
    """A task blocked on a person, and when it last changed."""

    inbox: str
    tid: str
    updated_at: datetime


class ServiceAccountRow(TypedDict):
    name: str
    sa_subject: str
    namespaces: list[str]
    roles: list[str]
    ns_roles: str
    kind: str
    client: str
    created_by: str
    created_at: datetime


class GrantSubjectRow(TypedDict):
    subject: str
    namespace: str
    role: str


class WebhookInboxRow(TypedDict):
    """An inbox the delivery worker posts to."""

    org: str
    inbox: str
    owner_namespace: str
    webhook_url: str
    webhook_secret_ref: str


class WebhookCursorRow(TypedDict):
    """One ``loom.task_webhook_cursor`` version (``WEBHOOK_CURSOR_COLS``)."""

    org: str
    inbox: str
    last_seq: int
    attempts: int
    next_try_at: datetime
    last_status: int
    version: int


class RunLedgerRow(TypedDict, total=False):
    """One ``loom.agent_runs`` version. Not total: a row read from a replica
    behind the grade columns (or a test fake) lacks them."""

    org: str
    namespace: str
    agent: str
    user_id: str
    session_id: str
    run_id: str
    goal: str
    user_request: str
    expected_outcome: str
    environment: str
    model: str
    consumer: str
    status: RunStatus
    started_at: datetime
    completed_at: datetime | None
    duration_ms: int
    final_response: str
    confidence: float
    memories_used: list[str]
    memories_written: list[str]
    metadata: str
    grade: str
    grade_source: str
    grade_reason: str
    grade_ref: str
    graded_at: datetime | None
    budget_usd: float
    budget_seconds: int
    # The version named beside each key of `memories_used`; empty when none was named.
    used_versions: list[int]
    # The change summary as JSON (`done`, `dropped`); '' when the run has none.
    summary: str
    # The requirements run.begin was given, as a JSON list of `{id, text}`.
    requirements: str
    # Present when the writer sets it (a session run's first begin from its start, the
    # idle close and a session brief's summary fill from the row each read, the curator's
    # rows from `PASS_VERSION_BASE`) or the row was read with it
    # (`fetch_run(versioned=True)`, the idle sweep's picks). Every other write takes the
    # server's clock.
    version: int


class RunStateRow(TypedDict, total=False):
    """One ``loom.run_state`` version (``RUN_STATE_COLUMNS``). Not total: a write builds
    it from a stored row, a seed or a begin, and `insert_state` refuses one without
    ``version``."""

    org: str
    namespace: str
    agent: str
    user_id: str
    session_id: str
    run_id: str
    actor: str
    source_class: str
    client: str
    repo_id: str
    repo_name: str
    branch: str
    head_sha: str
    base_commit: str
    task_id: str
    task_inbox: str
    status: str
    closed_at: datetime | None
    presence: str
    turn_open: bool | None
    turn_changed_at: datetime | None
    waiting: str
    waiting_since: datetime | None
    signal_seq: int
    live_signal_at: datetime | None
    last_activity_at: datetime
    doing: str
    last_action: str
    started_at: datetime
    updated_at: datetime
    version: int


class RunCheckRow(TypedDict):
    """One ``loom.run_checks`` version (``RUN_CHECK_COLUMNS``): the run's identity tuple,
    the writer's ``actor`` and the check it reported."""

    org: str
    namespace: str
    agent: str
    user_id: str
    session_id: str
    run_id: str
    check_id: str
    actor: str
    source_class: str
    name: str
    command: str
    result: str
    summary: str
    requirement: str
    source: str
    subagent: str
    ran_at: datetime
    duration_ms: int
    recorded_at: datetime
    version: int


class RunIntentRow(TypedDict):
    """One ``loom.run_intents`` row as a write inserts it (``RUN_INTENT_COLUMNS``): every
    column, since the table merges rows of one key by the column's function and a missing
    one would read as its default."""

    org: str
    repo_id: str
    path: str
    symbol: str
    namespace: str
    run_id: str
    source: str
    kind: str
    agent: str
    user_id: str
    session_id: str
    actor: str
    source_class: str
    branch: str
    summary: str
    subagent: str
    first_seen: datetime
    last_seen: datetime
