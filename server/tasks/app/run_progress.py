"""A run's live state, its checks and its story: `run.progress`, the state rows
`run.begin` and `run.complete` write, the checks either reports, and what `run.get` shows
of the run beside its row (its state, its change summary and requirements with their
coverage, its checks, its intents, and the decisions recorded under its id). `RunCaller`
is the one check of the caller against a run's principal: the write gate of
`run.progress`, `run.begin`'s state write and `run.intent`, and `run.get`'s `own`.

`loom.run_state` holds one row per run begun with run.begin; every write reads the row it
builds on under `own_write_reads()` and takes an explicit version
(docs/architecture/run-coordination.md#the-version-rule): a begin and a client's close take
the clock, or more when a report built from the row they read could stand above it, and a
report and the idle close take the version they read plus one (plus the signal gap for a
report), so a late report never undoes a begin or a close. The run's status always comes
from its `agent_runs` row, which a build that predates `run_state` still writes.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any, NamedTuple, TypedDict

from pydantic import TypeAdapter

from server.code.app import run_links
from server.code.app.call_identity import own_actor_spellings
from server.code.domain.run_links import SUBJECT_CHARS, CommitRef, RunRef, commit_time
from server.core.ch import get_client, own_write_reads
from server.core.datetimes import iso_utc_ms, naive_utc_now_ms, to_naive_utc
from server.core.errors import RunChecksLimitError
from server.memory.api.models_decision import DecisionRow
from server.memory.app.decision import decisions_for_runs
from server.memory.app.provenance import label_actor
from server.memory.domain.provenance import source_class_for
from server.memory.domain.trust import HUMAN_PREFIX
from server.observability import degradations, metrics
from server.observability.run_context import clean_run_id
from server.settings import settings
from server.tasks.api.models_question import QuestionSummary
from server.tasks.api.models_run import (
    CheckIn,
    CheckRowView,
    CheckSummaryView,
    CommitIn,
    IntentView,
    RequirementView,
    RunBeginInput,
    RunCode,
    RunGetInput,
    RunProgressInput,
    RunProgressOutput,
    RunStateView,
    RunSummary,
    VisibleTo,
)
from server.tasks.app import repo_ref, run_text, run_visibility
from server.tasks.app.common import _readable
from server.tasks.app.linked_runs import stored_summary
from server.tasks.app.questions import questions_for_run
from server.tasks.app.run import _parse_metadata
from server.tasks.app.run_resolve import refuse_reserved, resolve_run
from server.tasks.domain.intents import from_code_index
from server.tasks.domain.run_states import (
    BRANCH_CHARS,
    CHECK_NAME_CHARS,
    CHECK_SOURCE_CLASS,
    CHECK_TEXT_CHARS,
    DOING_CHARS,
    LAST_ACTION_CHARS,
    RUN_CHECKS_MAX,
    STATE_FIELDS,
    SUBAGENT_CHARS,
    TASK_ID_CHARS,
    CheckSummary,
    StateFacts,
    Waits,
    check_ran_at,
    check_summaries,
    check_summary_views,
    derived_check_id,
    known_presence,
    known_waiting,
    lifecycle_version,
    merge_progress,
    requirement_views,
    state_of,
    state_writer_ok,
    touched,
    waits_of,
)
from server.tasks.domain.run_text import clean
from server.tasks.domain.session_runs import is_reserved_run_id
from server.tasks.store import questions as question_store
from server.tasks.store import repo as task_repo
from server.tasks.store import run_checks as checks_store
from server.tasks.store import run_intents as intent_store
from server.tasks.store import run_state as state_store
from server.tasks.store.rows import OpenCountRow, RunCheckRow, RunLedgerRow, RunStateRow

log = logging.getLogger(__name__)

# What a run's state carries before its client reports any: a begin or a seed starts here.
_NO_LIVE_STATE: RunStateRow = {
    "repo_id": "",
    "repo_name": "",
    "branch": "",
    "head_sha": "",
    "base_commit": "",
    "task_id": "",
    "task_inbox": "",
    "turn_open": None,
    "turn_changed_at": None,
    "waiting": "",
    "waiting_since": None,
    "signal_seq": 0,
    "live_signal_at": None,
    "doing": "",
    "last_action": "",
}
# The bounds `run_text.clean` cuts each reported text to; a text is also checked against
# the namespace's blacklist (`run_text.masked`).
_TEXT_LIMITS = {"doing": DOING_CHARS, "last_action": LAST_ACTION_CHARS}
# The bounds of the names a run reports, cleaned as its texts are but never emptied by
# the blacklist: a run without its branch or task is a run nobody can place.
_NAME_LIMITS = {"branch": BRANCH_CHARS, "task_id": TASK_ID_CHARS}


async def handle_run_progress(input: RunProgressInput) -> RunProgressOutput:
    """Record what the run reports: its live state, the checks it ran, the commits it
    made and the pull request it opened. State fields are accepted on an active run from
    its own person, or from any writer for a service run; the rest are named in
    `skipped`. A run begun before its namespace's server wrote live state gets its row
    from the report (the first writer owns it). Checks are stored whatever the run's
    status and whichever writer reports them; so are commits and a pull request, while
    the run has a repository."""
    org, ns, run_id = input.org, input.namespace, clean_run_id(input.run_id)
    # Before the gather, so a reserved id reads no live state either.
    refuse_reserved(run_id)
    ch, now = get_client(), naive_utc_now_ms()
    drafts = check_drafts(run_id, input.checks, now)
    # The limit is read with the run, before any write: a report that would take the run
    # past it stores nothing.
    with own_write_reads():
        resolved, stored, admitted = await asyncio.gather(
            resolve_run(org, ns, run_id),
            state_store.fetch_state(ch, org, ns, run_id),
            admit_checks(ch, org, ns, run_id, list(drafts)),
            return_exceptions=True,
        )
    # Every read has ended: a run the caller cannot reach answers as missing before a
    # failed state read or a refused check.
    if isinstance(resolved, BaseException):
        raise resolved
    if isinstance(stored, BaseException):
        raise stored
    if isinstance(admitted, BaseException):
        if isinstance(admitted, RunChecksLimitError):
            metrics.record_run_progress(part="check", accepted=False)
        raise admitted
    run = resolved.row
    out = RunProgressOutput(run_id=run_id)
    if stored is not None:
        out.live_signal_at = iso_utc_ms(stored.get("live_signal_at"))
    checks, blacklisted = await check_rows(run, drafts, now)
    if checks:
        metrics.record_run_progress(part="check", accepted=True)
    row, skipped = await _state_row(input, run, stored, checked=bool(checks))
    try:
        async with asyncio.TaskGroup() as tg:
            if row is not None:
                tg.create_task(state_store.insert_state(ch, row))
            tg.create_task(checks_store.insert_checks(ch, checks))
            # The links copy the run's state as this call leaves it: a repository the
            # call names is the links' too.
            links = tg.create_task(
                record_links(
                    run,
                    row if row is not None else stored,
                    input.commits,
                    input.pr_number,
                    repo=input.repo or "",
                )
            )
    except ExceptionGroup as eg:
        raise eg.exceptions[0] from None
    out.commits_recorded, unlinked = links.result()
    _count_link_parts(input, unlinked)
    out.skipped = skipped + blacklisted + unlinked
    out.checks_recorded = len(checks)
    if row is not None:
        out.state_recorded = True
        out.live_signal_at = iso_utc_ms(row.get("live_signal_at"))
    return out


async def _state_row(
    input: RunProgressInput,
    run: RunLedgerRow,
    stored: RunStateRow | None,
    *,
    checked: bool,
) -> tuple[dict[str, Any] | None, list[str]]:
    """The live-state row the report writes, or None, and each field it does not apply,
    as `skipped` names it. A report of checks alone writes the run's activity when it
    comes from the run's own person on an active run with a state row; from anyone else
    (a CI job) it writes none."""
    org, status = input.org, str(run.get("status") or "")
    reported = {f: v for f in STATE_FIELDS if (v := getattr(input, f)) is not None}
    if not reported:
        if checked and stored is not None and status == "active":
            if await _reports_own_run(org, stored):
                # The run row's status, as a report's merge takes it.
                return {**touched(stored, naive_utc_now_ms()), "status": status}, []
        return None, []
    refusal = await _refusal(org, status, stored)
    metrics.record_run_progress(part="state", accepted=not refusal)
    if refusal:
        return None, [f"{f}: {refusal}" for f in reported]
    now = naive_utc_now_ms()
    base = stored if stored is not None else _seed(run, now)
    changes, skipped = await _changes(org, input.namespace, reported, base)
    row, older = merge_progress(base, changes, now, signal_seq=input.signal_seq)
    row["status"] = status
    return row, skipped + older


async def _refusal(org: str, status: str, stored: RunStateRow | None) -> str:
    """Why the run's state is not the caller's to report ('' when it is): a closed run,
    or another person's run."""
    if status != "active":
        return f"run is {status}"
    if stored is None:
        return ""  # a run begun before live state: the first writer owns it
    writes = await RunCaller(org).writes(str(stored.get("actor") or ""))
    return "" if writes else "not the run's person"


async def _reports_own_run(org: str, stored: RunStateRow) -> bool:
    """Whether the caller is the principal of the run whose row is `stored`, in any of
    its spellings: a service run's other writers are not."""
    run_actor, caller = str(stored.get("actor") or ""), RunCaller(org)
    return run_actor == caller.actor or await caller.owns(run_actor)


class RunCaller:
    """The caller against a run's principal: whether it may write the run's live state and
    intents (`state_writer_ok`), and whether the run is its own. The caller's spellings are
    read at most once, and only for a person's run under a principal other than the
    caller's."""

    def __init__(self, org: str) -> None:
        self.org = org
        self.actor = label_actor()
        self._spellings: list[str] | None = None

    async def _spellings_for(self, run_actor: str) -> list[str]:
        if run_actor == self.actor or not run_actor.startswith(HUMAN_PREFIX):
            return []
        if self._spellings is None:
            self._spellings = await own_actor_spellings(self.org)
        return self._spellings

    async def writes(self, run_actor: str) -> bool:
        """Whether the caller may write the run whose principal is `run_actor`."""
        return state_writer_ok(self.actor, run_actor, await self._spellings_for(run_actor))

    async def owns(self, run_actor: str) -> bool:
        """Whether `run_actor` is one of the caller's spellings; never with no auth, where
        every caller is `-`."""
        if not run_actor or run_actor == "-":
            return False
        return run_actor == self.actor or run_actor in await self._spellings_for(run_actor)


async def _changes(
    org: str, ns: str, reported: Mapping[str, Any], stored: RunStateRow
) -> tuple[dict[str, Any], list[str]]:
    """The run_state columns a report sets, and the fields it leaves out: texts cleaned and
    checked against the blacklist, names cleaned, the repository resolved while the run
    has none, and the task's inbox read when the task changes."""
    changes = {f: v for f, v in reported.items() if f not in _TEXT_LIMITS and f != "repo"}
    texts = {f: (str(reported[f]), limit) for f, limit in _TEXT_LIMITS.items() if f in reported}
    cleaned, skipped = await run_text.masked(org, ns, texts)
    changes |= cleaned
    changes |= {
        f: clean(str(changes[f]), limit) for f, limit in _NAME_LIMITS.items() if f in changes
    }
    for sha in ("head_sha", "base_commit"):
        if sha in changes:
            changes[sha] = str(changes[sha]).lower()
    if "repo" in reported:
        if stored.get("repo_id"):
            skipped.append("repo: run already has a repository")
        else:
            ref = await repo_ref.resolve(org, str(reported["repo"]))
            changes |= {"repo_id": ref.repo_id, "repo_name": ref.name}
    if "task_id" in changes and changes["task_id"] != stored.get("task_id"):
        changes["task_inbox"] = await task_inbox_of(org, str(changes["task_id"]))
    return changes, skipped


def _seed(row: RunLedgerRow, now: datetime) -> RunStateRow:
    """The state row of a run begun before live state was written (by an older build, or
    before the migration), built from its run row. Presence stays off, since the run's
    client never chose, and the first writer owns it. Its version starts at 0, so the
    report writes it at 1 plus the signal gap: any begin or close, which takes the clock,
    stands above it."""
    return {
        **_identity(row),
        "actor": label_actor(),
        "source_class": source_class_for(default="observed"),
        "client": str(row.get("environment") or "")[:64],
        "status": str(row.get("status") or "active"),
        "closed_at": None,
        "presence": "off",
        **_NO_LIVE_STATE,
        "last_activity_at": now,
        "started_at": row.get("started_at") or now,
        "updated_at": now,
        "version": 0,
    }


def _identity(row: RunLedgerRow) -> RunStateRow:
    """The run's identity tuple, from its `agent_runs` row: every state row carries it, so
    a session or user erasure finds it."""
    return {
        "org": str(row["org"]),
        "namespace": str(row["namespace"]),
        "agent": str(row.get("agent") or ""),
        "user_id": str(row.get("user_id") or "-"),
        "session_id": str(row.get("session_id") or "-"),
        "run_id": str(row["run_id"]),
    }


class CheckDraft(NamedTuple):
    """One check id of a call before its texts meet the namespace's blacklist: the
    position of its last copy in the call's `checks`, that copy, its texts cleaned and its
    `ran_at` clamped."""

    position: int
    check: CheckIn
    name: str
    command: str
    summary: str
    ran_at: datetime


def check_drafts(run_id: str, checks: Sequence[CheckIn], now: datetime) -> dict[str, CheckDraft]:
    """The call's checks by id, the last copy of an id standing, their texts cleaned and
    `ran_at` clamped (`check_ran_at`). An id the client sent none for is derived from the
    cleaned name and command, so it never hashes a credential span `clean` masks, and not
    from the blacklist's verdict, which a pattern added before a resend would change."""
    drafts: dict[str, CheckDraft] = {}
    for i, c in enumerate(checks):
        name, command = clean(c.name, CHECK_NAME_CHARS), clean(c.command, CHECK_TEXT_CHARS)
        ran_at = check_ran_at(c.ran_at, now)
        drafts[c.check_id or derived_check_id(run_id, name, command, ran_at)] = CheckDraft(
            i, c, name, command, clean(c.summary, CHECK_TEXT_CHARS), ran_at
        )
    return drafts


async def admit_checks(ch: Any, org: str, ns: str, run_id: str, ids: Sequence[str]) -> None:
    """RunChecksLimitError when the `ids` the run does not hold yet would take it past
    `RUN_CHECKS_MAX`; the caller admits a call's checks before any write, so a refusal
    stores nothing. Read with sequential consistency, so a check stored a moment ago on
    another replica counts. Nothing orders two calls on one run: calls that land together
    are each judged without the other's ids, and can pass the limit by their own checks,
    at most 50 a call."""
    if not ids:
        return
    with own_write_reads():
        held, present = await checks_store.counts(ch, org, ns, run_id, ids)
    if held + len(ids) - present > RUN_CHECKS_MAX:
        raise RunChecksLimitError(RUN_CHECKS_MAX, held)


async def check_rows(
    run: RunLedgerRow, drafts: Mapping[str, CheckDraft], now: datetime
) -> tuple[list[RunCheckRow], list[str]]:
    """The rows the admitted `drafts` store for the run `run`, with the run's identity
    tuple and the writer as `actor`; and each command or summary a blacklist pattern of
    the run's namespace matches, stored empty and named as
    `"checks[<i>].<field>: blacklisted"`."""
    if not drafts:
        return [], []
    org, ns = str(run["org"]), str(run["namespace"])
    blocked = await run_text.blacklisted(
        org, ns, [t for d in drafts.values() for t in (d.command, d.summary)]
    )
    version, actor = time.time_ns(), label_actor()
    rows: list[RunCheckRow] = []
    skipped: list[str] = []
    for check_id, d in drafts.items():
        c, texts = d.check, {"command": d.command, "summary": d.summary}
        skipped += [
            f"checks[{d.position}].{f}: blacklisted" for f, t in texts.items() if t in blocked
        ]
        rows.append(
            {
                "org": org,
                "namespace": ns,
                "agent": str(run.get("agent") or ""),
                "user_id": str(run.get("user_id") or "-"),
                "session_id": str(run.get("session_id") or "-"),
                "run_id": str(run["run_id"]),
                "check_id": check_id,
                "actor": actor,
                "source_class": source_class_for(default=CHECK_SOURCE_CLASS[c.source]),
                "name": d.name,
                "command": "" if d.command in blocked else d.command,
                "result": c.result,
                "summary": "" if d.summary in blocked else d.summary,
                "requirement": c.requirement,
                "source": c.source,
                "subagent": clean(c.subagent, SUBAGENT_CHARS),
                "ran_at": d.ran_at,
                "duration_ms": c.duration_ms,
                "recorded_at": now,
                "version": version,
            }
        )
    return rows, skipped


async def record_close_checks(ch: Any, run: RunLedgerRow, checks: Sequence[CheckIn]) -> int:
    """Store a close's `checks` for the run `run`, admitted (`admit_checks`), and answer
    how many ids were stored. The close calls it before it writes anything, so a refusal
    or a failed insert closes nothing and counts no usage; checks stand whatever the run's
    status, so a close that fails after them leaves rows a retry with the same ids
    replaces. A text the blacklist empties is stored empty and not named: the close's
    answer has no `skipped`, as for its summary's texts."""
    if not checks:
        return 0
    now, run_id = naive_utc_now_ms(), str(run["run_id"])
    drafts = check_drafts(run_id, checks, now)
    await admit_checks(ch, str(run["org"]), str(run["namespace"]), run_id, list(drafts))
    rows, _ = await check_rows(run, drafts, now)
    await checks_store.insert_checks(ch, rows)
    return len(rows)


# Why a run's commits and pull request are not stored.
NO_REPOSITORY = "run has no repository"


def _count_link_parts(input: RunProgressInput, skipped: Sequence[str]) -> None:
    """Count the call's commits and pull request as `run.progress` parts, applied unless
    the run has no repository."""
    sent = (("commit", "commits", bool(input.commits)), ("pr", "pr_number", input.pr_number))
    for part, name, value in sent:
        if value:
            accepted = f"{name}: {NO_REPOSITORY}" not in skipped
            metrics.record_run_progress(part=part, accepted=accepted)


async def record_links(
    run: RunLedgerRow,
    state: Mapping[str, Any] | None,
    commits: Sequence[CommitIn],
    pr_number: int | None,
    *,
    repo: str = "",
) -> tuple[int, list[str]]:
    """Store the `commits` and the `pr_number` a call reports for the run `run`, and answer
    how many commits were new to the run and each part not applied, as `skipped` names
    it. The links copy the run's person, client, presence, repository and branch from its
    live state `state` whoever reports them; a run with no state row takes its client
    from its run row, the caller as its person and presence off, and a state that names
    no repository takes the one `repo` names. Nothing is stored for a run with no
    repository. A commit time far from now is stored as none (`commit_time`). A commit
    subject a blacklist pattern of the run's namespace matches is stored empty and named
    as `"commits[<i>].subject: blacklisted"`."""
    if not commits and pr_number is None:
        return 0, []
    org, ns = str(run["org"]), str(run["namespace"])
    ref = await _link_ref(run, state, commits, repo)
    if not ref.repo_id:
        parts = (["commits"] if commits else []) + (["pr_number"] if pr_number is not None else [])
        return 0, [f"{p}: {NO_REPOSITORY}" for p in parts]
    subjects = [clean(c.subject, SUBJECT_CHARS) for c in commits]
    blocked = await run_text.blacklisted(org, ns, subjects)
    now = naive_utc_now_ms()
    refs = [
        CommitRef(
            sha=c.sha.lower(),
            branch=clean(c.branch, BRANCH_CHARS),
            subject="" if subject in blocked else subject,
            committed_at=commit_time(c.committed_at, now),
        )
        for c, subject in zip(commits, subjects, strict=True)
    ]
    recorded = await run_links.record(ref, refs, pr_number)
    return recorded, [
        f"commits[{i}].subject: blacklisted" for i, t in enumerate(subjects) if t in blocked
    ]


async def _link_ref(
    run: RunLedgerRow, state: Mapping[str, Any] | None, commits: Sequence[CommitIn], repo: str
) -> RunRef:
    """What the run's links copy of it: its person, client, presence and branch from its
    live state, else the caller, its run row's client, presence off and the branch of its
    first commit that names one; its repository from its live state, else the one `repo`
    names."""
    ident = _identity(run)
    held = state or {}
    repo_id, repo_name = str(held.get("repo_id") or ""), str(held.get("repo_name") or "")
    if not repo_id and repo.strip():
        found = await repo_ref.resolve(ident["org"], repo)
        repo_id, repo_name = found.repo_id, found.name
    if state:
        actor, client = str(state.get("actor") or ""), str(state.get("client") or "")
        presence, branch = known_presence(state.get("presence")), str(state.get("branch") or "")
    else:
        actor, client = label_actor(), str(run.get("environment") or "")[:64]
        first = next((c.branch for c in commits if c.branch), "")
        presence, branch = "off", clean(first, BRANCH_CHARS)
    return RunRef(
        org=ident["org"],
        namespace=ident["namespace"],
        run_id=ident["run_id"],
        agent=ident["agent"],
        user_id=ident["user_id"],
        session_id=ident["session_id"],
        actor=actor,
        client=client,
        presence=presence,
        repo_id=repo_id,
        repo_name=repo_name,
        branch=branch,
    )


async def record_close_links(
    ch: Any, run: RunLedgerRow, commits: Sequence[CommitIn], pr_number: int | None
) -> int:
    """Store a close's `commits` and `pr_number` for the run `run` (`record_links`) and
    answer how many commits were new to the run. The close calls it before it writes
    anything, as its checks: a failed insert closes nothing, and a retry stores no sha
    twice. What it does not apply is not named: the close's answer has no `skipped`."""
    run_id = str(run["run_id"])
    if (not commits and pr_number is None) or is_reserved_run_id(run_id):
        return 0
    with own_write_reads():
        stored = await state_store.fetch_state(ch, str(run["org"]), str(run["namespace"]), run_id)
    recorded, _ = await record_links(run, stored, commits, pr_number)
    return recorded


async def task_inbox_of(org: str, task_id: str) -> str:
    """The inbox of the Loom task `task_id` names, when the caller may read it; '' for any
    other id, a task the caller may not read, and a failed read."""
    if not task_repo.is_uuid(task_id):
        return ""
    try:
        task = await task_repo.fetch_task(org, task_id)
        return str(task["inbox"]) if task is not None and await _readable(task) else ""
    except Exception as e:  # noqa: BLE001 — the run's state is written without its task's inbox
        degradations.partial("run_state", "task_unread", e)
        return ""


# The live-state columns `run_waits` reads of a row.
WAIT_KEYS = ("namespace", "run_id", "task_inbox", "task_id")


class RunWaits(NamedTuple):
    """What a run waits on, and the rows of its open questions it was summed from: one a
    namespace they wait in."""

    waits: Waits
    questions: Sequence[OpenCountRow]


async def run_waits(
    ch: Any, org: str, rows: Sequence[Mapping[str, Any]], *, concurrency: int = 1
) -> dict[tuple[str, str], RunWaits]:
    """What each run of `rows` (live-state rows) waits on, by `(namespace, run_id)`: its
    open questions wherever they wait, and the task its row names when that task is
    blocked on a person. A task is read by the inbox the row holds (`task_inbox_of`), so a
    row with none has no task wait. The two reads run side by side, `concurrency` slices
    of each at once."""
    if not rows:
        return {}
    # Each run's task as `task_waits` answers it: its inbox and its id spelled canonically.
    tasks = {
        (str(r["namespace"]), str(r["run_id"])): (
            str(r.get("task_inbox") or ""),
            task_repo.canonical_task_id(r.get("task_id")),
        )
        for r in rows
    }
    asked, blocked = await asyncio.gather(
        question_store.open_counts_by_run(
            org, [run_id for _, run_id in tasks], concurrency=concurrency, ch=ch
        ),
        task_repo.task_waits(org, list(tasks.values()), concurrency=concurrency, ch=ch),
    )
    by_run: dict[tuple[str, str], list[OpenCountRow]] = {}
    for q in asked:
        by_run.setdefault((str(q["run_ns"]), str(q["rid"])), []).append(q)
    since = {(str(t["inbox"]), str(t["tid"])): t["updated_at"] for t in blocked}
    out: dict[tuple[str, str], RunWaits] = {}
    for pair, task in tasks.items():
        questions = by_run.get(pair, ())
        out[pair] = RunWaits(waits_of(questions, since.get(task)), questions)
    return out


async def write_begin_state(
    ch: Any, input: RunBeginInput, row: RunLedgerRow, existing: RunLedgerRow | None
) -> None:
    """Write the live-state row of the run `row` opens, active again at
    `lifecycle_version`. A re-begin is a retry, so the stored reported fields carry; what
    the begin names replaces them only when the caller may set the run's state, and
    another writer's begin re-opens the run without touching its person's state or
    presence choice. `existing` is the run row the begin read: without one there is no
    state row to carry. An MCP session's run and a curator's get none."""
    run_id = str(row["run_id"])
    if is_reserved_run_id(run_id):
        return
    org = input.org
    stored: RunStateRow | None = None
    if existing is not None:
        # A new run row has no state row to read: the clock version this write takes
        # stands above any row an erased or expired run left behind.
        with own_write_reads():
            stored = await state_store.fetch_state(ch, org, input.namespace, run_id)
    prior: Mapping[str, Any] = stored or {}
    off_record = bool(_parse_metadata(row.get("metadata")).get("off_record"))
    if stored is not None and not await RunCaller(org).writes(str(stored.get("actor") or "")):
        # Another writer's begin: the run opens again, and its person's state stays theirs.
        presence = "off" if off_record else known_presence(stored.get("presence"))
        await state_store.insert_state(
            ch, {**stored, **_reopened(row, stored), "presence": presence}
        )
        return
    # Read only what the begin changes: a task other than the stored one, and the
    # repository while the run has none, as a report takes it, so a reference that
    # resolves to less (an unreadable registry) never erases a known one.
    task_id = clean(input.task_id, TASK_ID_CHARS)
    repo = "" if prior.get("repo_id") else input.repo.strip()
    task = "" if task_id == prior.get("task_id") else task_id
    ref, inbox = await asyncio.gather(repo_ref.resolve(org, repo), task_inbox_of(org, task))
    state: dict[str, Any] = {
        **_NO_LIVE_STATE,
        **{c: prior[c] for c in _NO_LIVE_STATE if c in prior},
        **_reopened(row, prior),
        # The first begin owns the run.
        "actor": str(prior.get("actor") or "") or label_actor(),
        "source_class": source_class_for(default="observed"),
        "client": (input.environment or input.consumer)[:64],
        # A begin that sends no choice keeps the stored one, and a run no begin chose for
        # stays off: a client that never asked its person publishes nothing.
        "presence": "off"
        if off_record
        else input.presence or known_presence(prior.get("presence")),
    }
    if repo:
        state |= {"repo_id": ref.repo_id, "repo_name": ref.name}
    if input.branch:
        state["branch"] = clean(input.branch, BRANCH_CHARS)
    for field in ("head_sha", "base_commit"):
        if value := getattr(input, field):
            state[field] = value.lower()
    if task:
        state |= {"task_id": task, "task_inbox": inbox}
    await state_store.insert_state(ch, state)


def _reopened(row: RunLedgerRow, prior: Mapping[str, Any]) -> dict[str, Any]:
    """The columns every begin sets over the stored row `prior`: the run row's identity,
    active, and a version that takes the clock and stands above every report built from
    `prior` (`lifecycle_version`)."""
    now = naive_utc_now_ms()
    last = to_naive_utc(prior.get("last_activity_at"))
    return {
        **_identity(row),
        "status": "active",
        "closed_at": None,
        "last_activity_at": max(last, now) if last else now,
        "started_at": row["started_at"],
        "updated_at": now,
        "version": lifecycle_version(int(prior.get("version") or 0), time.time_ns()),
    }


async def write_close_state(
    ch: Any, existing: RunLedgerRow, status: str, *, idle_since: datetime | None = None
) -> None:
    """Close the run's live state with its run row (`_closed`). Nothing for a run with no
    state row (begun by an older build). The idle close passes `idle_since`, the start of
    the idle window it judged the run in, and leaves a row written since alone: a begin
    or report that landed after the sweep's judgement keeps the run's state open. Best
    effort: by now the close has credited the run's usage, and every reader takes the
    status from the run row, so a failed write is noted and the close stands."""
    run_id = str(existing["run_id"])
    if is_reserved_run_id(run_id):
        return
    try:
        with own_write_reads():
            stored = await state_store.fetch_state(
                ch, str(existing["org"]), str(existing["namespace"]), run_id
            )
        if stored is None or _written_since(stored, idle_since):
            return
        await state_store.insert_state(ch, _closed(stored, status, idle=idle_since is not None))
    except Exception as e:  # noqa: BLE001 — the run row's close stands; readers take its status
        degradations.partial("run_state", "close_unwritten", e)


def _written_since(stored: RunStateRow, since: datetime | None) -> bool:
    """Whether `stored` was written at `since` or later; never without a `since`."""
    updated = to_naive_utc(stored.get("updated_at"))
    return since is not None and updated is not None and updated >= since


def _closed(stored: RunStateRow, status: str, *, idle: bool) -> dict[str, Any]:
    """`stored` closed with `status`: no open turn or wait. A client's close takes
    `lifecycle_version`; the idle close, which judges a row it read, takes the stored
    version + 1, so a begin that lands after its read stands."""
    now = naive_utc_now_ms()
    closed: dict[str, Any] = {
        **stored,
        "status": status,
        "closed_at": now,
        "waiting": "",
        "waiting_since": None,
        "updated_at": now,
    }
    if stored.get("turn_open") is not None:
        closed["turn_open"] = False
    version = int(stored.get("version") or 0)
    closed["version"] = version + 1 if idle else lifecycle_version(version, time.time_ns())
    return closed


def _view(
    existing: RunLedgerRow, stored: RunStateRow, summaries: list[CheckSummary], waits: Waits
) -> RunStateView:
    """The live state `run.get` shows for the run `existing` from its state row `stored`
    (`{}` for none: the view then reads from the run row alone), computed with the
    `summaries` of the run's checks and what it `waits` on."""
    label, reason, since = state_of(
        state_facts(existing, stored),
        summaries,
        waits,
        naive_utc_now_ms(),
        idle_s=settings.run_stuck_idle_seconds,
        streak_n=settings.run_stuck_fail_streak,
    )
    return RunStateView(
        state=label,
        reason=reason,
        state_since=iso_utc_ms(since),
        repo=str(stored.get("repo_name") or ""),
        repo_id=str(stored.get("repo_id") or ""),
        branch=str(stored.get("branch") or ""),
        head_sha=str(stored.get("head_sha") or ""),
        base_commit=str(stored.get("base_commit") or ""),
        task_id=str(stored.get("task_id") or ""),
        turn_open=stored.get("turn_open"),
        waiting=known_waiting(stored.get("waiting")),
        waiting_since=iso_utc_ms(stored.get("waiting_since")),
        live_signal_at=iso_utc_ms(stored.get("live_signal_at")),
        last_activity_at=iso_utc_ms(stored.get("last_activity_at") or existing.get("started_at")),
        doing=str(stored.get("doing") or ""),
        last_action=str(stored.get("last_action") or ""),
        presence=known_presence(stored.get("presence")),
        client=str(stored.get("client") or existing.get("environment") or ""),
        actor=str(stored.get("actor") or ""),
    )


def state_facts(run: Mapping[str, Any], stored: RunStateRow) -> StateFacts:
    """What `state_of` reads: the run row's status (the truth) and the state row's
    reports, unknown stored values read as their safe default."""
    started = to_naive_utc(run["started_at"])
    return StateFacts(
        status=str(run.get("status") or "active"),
        started_at=started,
        closed_at=to_naive_utc(stored.get("closed_at") or run.get("completed_at")),
        turn_open=stored.get("turn_open"),
        turn_changed_at=to_naive_utc(stored.get("turn_changed_at")),
        waiting=known_waiting(stored.get("waiting")),
        waiting_since=to_naive_utc(stored.get("waiting_since")),
        live_signal_at=to_naive_utc(stored.get("live_signal_at")),
        last_activity_at=to_naive_utc(stored.get("last_activity_at")) or started,
    )


# The decisions run.get lists for a run, newest first.
RUN_DECISIONS = 50
# The checks run.get lists for a run, newest first.
RUN_CHECK_ROWS = 200  # not a setting: the bound of one run.get answer's `check_runs`
# How long an intent is kept after it was last reported: the table's TTL.
INTENTS_KEPT = timedelta(days=30)


class RunChecks(NamedTuple):
    """A run's checks as `run.get` reads them: one summary per check name, and its newest
    checks."""

    summaries: list[CheckSummary]
    rows: list[dict[str, Any]]


_REQUIREMENTS = TypeAdapter(list[RequirementView])
# run.get's check lists, built as dicts and validated once each.
_CHECK_SUMMARIES = TypeAdapter(list[CheckSummaryView])
_CHECK_ROWS = TypeAdapter(list[CheckRowView])
_VISIBLE = TypeAdapter(list[VisibleTo])


class RunStory(TypedDict):
    """The `run.get` fields `run_story` answers."""

    summary: RunSummary | None
    requirements: list[RequirementView]
    decisions: list[DecisionRow]
    state: RunStateView | None
    own: bool
    checks: list[CheckSummaryView]
    check_runs: list[CheckRowView]
    intents: list[IntentView]
    intents_expired: bool
    code: RunCode
    questions: list[QuestionSummary]
    visible_to: list[VisibleTo] | None
    cwd: str | None


async def _optional[T](part: str, read: Awaitable[T], empty: T) -> T:
    """`read`'s answer, or `empty` noted as `<part>_failed` when it fails."""
    try:
        return await read
    except Exception as e:  # noqa: BLE001 — an optional part never fails run.get
        log.warning("run.get: the run's %s could not be read: %s", part, e)
        degradations.partial("run_get", f"{part}_failed", e)
        return empty


async def _decisions(input: RunGetInput) -> list[DecisionRow]:
    found = await decisions_for_runs(
        input.org, input.namespace, [input.run_id], per_run=RUN_DECISIONS
    )
    return found.get(input.run_id, [])


async def _checks(ch: Any, run: RunLedgerRow) -> RunChecks:
    org, ns, run_id = str(run["org"]), str(run["namespace"]), str(run["run_id"])
    found, rows = await asyncio.gather(
        checks_store.summaries(ch, org, [(ns, run_id)]),
        checks_store.recent(ch, org, ns, run_id, limit=RUN_CHECK_ROWS),
    )
    return RunChecks(check_summaries(found).get((ns, run_id), []), rows)


async def _code(
    run: RunLedgerRow,
    live: Awaitable[_LiveParts],
) -> RunCode:
    """The run's commits and pull requests, in the repository its live state names once it
    is read (every repository when it names none)."""
    org, ns, run_id = str(run["org"]), str(run["namespace"]), str(run["run_id"])
    if is_reserved_run_id(run_id):
        return RunCode()
    view, *_ = await live
    return await run_links.for_run(org, ns, run_id, view.repo_id if view is not None else "")


def _check_views(rows: Sequence[Mapping[str, Any]]) -> list[CheckRowView]:
    return _CHECK_ROWS.validate_python([{**r, "ran_at": iso_utc_ms(r.get("ran_at"))} for r in rows])


async def run_story(ch: Any, run: RunLedgerRow, input: RunGetInput) -> RunStory:
    """The summary and requirements the run's row `run` stores, each requirement with its
    coverage, the run's checks, the decisions recorded under its id, its live state
    (computed with its checks), whether it is the caller's own, its intents, its commits
    and pull requests and, on the caller's own run, who sees it and its working directory.
    The reads run concurrently, and any that fails answers empty."""
    async with asyncio.TaskGroup() as tg:
        checks = tg.create_task(_optional("checks", _checks(ch, run), RunChecks([], [])))
        decisions = tg.create_task(_optional("decisions", _decisions(input), []))
        live = tg.create_task(_optional("state", _live(ch, run, checks), _NO_LIVE))
        code = tg.create_task(_optional("code", _code(run, live), RunCode()))
        questions = tg.create_task(_optional("questions", _questions(run), []))
    found = checks.result()
    state, own, intents, visible = live.result()
    # Read from the run's row, which outlives its state and its intents: a run begun
    # longer ago than intents are kept that lists none has lost any it reported. Not
    # when the read failed, or for a run that records none (None for both).
    started = to_naive_utc(run.get("started_at"))
    kept_from = naive_utc_now_ms() - INTENTS_KEPT
    expired = intents == [] and started is not None and started < kept_from
    cwd = str(_parse_metadata(run.get("metadata")).get("cwd") or "") if own else ""
    return {
        "summary": stored_summary(run.get("summary")),
        "requirements": _REQUIREMENTS.validate_python(
            requirement_views(run.get("requirements"), found.summaries)
        ),
        "decisions": decisions.result(),
        "state": state,
        "own": own,
        "checks": _CHECK_SUMMARIES.validate_python(check_summary_views(found.summaries)),
        "check_runs": _check_views(found.rows),
        "intents": intents or [],
        "intents_expired": expired,
        "code": code.result(),
        "questions": questions.result(),
        "visible_to": visible,
        "cwd": cwd or None,
    }


async def _questions(run: RunLedgerRow) -> list[QuestionSummary]:
    if is_reserved_run_id(str(run["run_id"])):
        return []
    return await questions_for_run(str(run["org"]), str(run["namespace"]), str(run["run_id"]))


type _LiveParts = tuple[RunStateView | None, bool, list[IntentView] | None, list[VisibleTo] | None]
# What `_live` answers for a run with no live state, and when its read fails.
_NO_LIVE: _LiveParts = (None, False, None, None)


async def _live(ch: Any, run: RunLedgerRow, checks: Awaitable[RunChecks]) -> _LiveParts:
    """The live state of the run `run`, computed with its `checks` once they are read and
    what it waits on while its run row is active, whether it is the caller's own, its
    intents, from one read of the state: those in the repository the state names, else
    (no state, or one with no repository) those in any repository, and, on the caller's
    own run, who sees it. An MCP session's run and a curator's have no live state and
    record no intents: None for both. Intents that could not be read are None too, and
    waits that could not be read leave the state computed without them."""
    if is_reserved_run_id(str(run["run_id"])):
        return _NO_LIVE
    org, ns, run_id = str(run["org"]), str(run["namespace"]), str(run["run_id"])
    stored: RunStateRow = await state_store.fetch_state(ch, org, ns, run_id) or {}
    row = {**stored, "namespace": ns, "run_id": run_id}
    own, intents, waits = await asyncio.gather(
        RunCaller(org).owns(str(stored.get("actor") or "")),
        _optional("intents", _intents(ch, run, str(stored.get("repo_id") or "")), None),
        _optional("waits", run_waits(ch, org, [row] if run["status"] == "active" else []), {}),
    )
    visible = (
        _VISIBLE.validate_python(
            run_visibility.visible_for(org, ns, stored, scope=settings.run_presence_scope)
        )
        if own
        else None
    )
    found = waits.get((ns, run_id))
    view = _view(run, stored, (await checks).summaries, found.waits if found else Waits())
    return view, own, intents, visible


async def _intents(ch: Any, run: RunLedgerRow, repo_id: str) -> list[IntentView]:
    """The run's intents in repository `repo_id`, or in every repository for "". A row
    only a read of the code index writes (`from_code_index`) is listed only to a caller
    who reads its repository's code namespace, the rule run.intent's overlaps follow:
    any such row would show that the repository is indexed."""
    org = str(run["org"])
    rows = await intent_store.for_run(ch, org, repo_id, str(run["namespace"]), str(run["run_id"]))
    placed = sorted(
        {str(r["repo_id"]) for r in rows if from_code_index(str(r["kind"]), str(r["path"]))}
    )
    code_nss = await asyncio.gather(
        *(repo_ref.readable_code_namespace(org, r, noted_as="run_get") for r in placed)
    )
    indexed = {r for r, code_ns in zip(placed, code_nss, strict=True) if code_ns}
    return [
        IntentView(
            repo_id=str(r["repo_id"]),
            path=str(r["path"]),
            symbol=str(r["symbol"]),
            source=str(r["source"]),
            kind=str(r["kind"]),
            first_seen=iso_utc_ms(r["seen_first"]),
            last_seen=iso_utc_ms(r["seen_last"]),
        )
        for r in rows
        if str(r["repo_id"]) in indexed or not from_code_index(str(r["kind"]), str(r["path"]))
    ]
