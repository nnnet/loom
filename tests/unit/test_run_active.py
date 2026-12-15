"""`run.active`: the runs it lists and in what order, the filters it binds, the window
of closed runs, the idle window of one call, what it marks truncated, the runs it leaves
out (erased, closed by their run row, of a namespace the caller does not read), the runs
of a pull request, what a run waits on (its open questions, counted wherever they wait
and named only where the caller reads, and its task blocked on a person), and the
statements it sends."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

import pytest
from pydantic import ValidationError as PydanticValidationError

from server.code.app import run_links
from server.code.app.repo_scope import Repository
from server.code.domain.index.repos import RegistryUnread
from server.core import request_work
from server.core.errors import OneRepoRequiredError, ValidationError
from server.observability import degradations
from server.observability.budget_shape import current_budget_shape
from server.operations.base import Role
from server.settings import settings
from server.tasks.api.models_run import RunActiveInput, RunActiveOutput
from server.tasks.app import linked_runs, repo_ref, run_active, run_visibility
from server.tasks.domain.repo_ref import NO_REPO, RepoRef
from server.tasks.domain.run_visibility import ACTIVE_PRESENCE_KEYS
from server.tasks.store import run_intents as intent_store
from server.tasks.store import run_state as state_store
from tests.unit.ch_fake import RecordingCH

ANA, BEN = "human:ana@x.io", "human:ben@x.io"
NOW = datetime(2030, 1, 1, 12, 0, 0)
REPO_ID = "0123456789"
CODE_NS = "code-acme-api"


class _Grants:
    """Ana's grants: viewer on every namespace but those in `unread`, admin on those in
    `admin`; the namespaces in `restricted` are restricted; the code registry holds
    `acme/api` (`REPO_ID`) unless it cannot be read."""

    def __init__(self) -> None:
        self.unread = {"secret", "other"}
        self.admin: set[str] = set()
        self.restricted: set[str] = set()
        self.registry_unread = False
        self.asked: list[tuple[str, Role]] = []

    async def reach(self, org: str, ns: str, role: Role) -> bool:
        self.asked.append((ns, role))
        return ns in self.admin if role is Role.ADMIN else ns not in self.unread

    async def may_be_restricted(self, org: str, ns: str) -> bool:
        return ns in self.restricted

    def registry(self, org: str) -> dict[str, Repository]:
        if self.registry_unread:
            raise RegistryUnread("o")
        return {REPO_ID: Repository(REPO_ID, "acme/api", CODE_NS)}


@pytest.fixture(autouse=True)
def grants(monkeypatch: pytest.MonkeyPatch) -> _Grants:
    """Ana calls at NOW, reads every namespace but `secret` and `other`, stuck after 10
    idle minutes or 3 failures in a row, under the default presence scope."""

    async def spellings(org: str) -> list[str]:
        return [ANA, "human:ana"]

    async def readable(org: str, namespace: str, names: list[str]) -> list[str]:
        return [namespace, *(n for n in names if n not in held.unread)]

    held = _Grants()
    degradations.begin()
    monkeypatch.setattr(run_active, "naive_utc_now_ms", lambda: NOW)
    monkeypatch.setattr(run_active, "own_actor_spellings", spellings)
    monkeypatch.setattr(run_active, "readable_subset", readable)
    monkeypatch.setattr(run_visibility, "row_reach", held.reach)
    monkeypatch.setattr(run_visibility, "may_be_restricted", held.may_be_restricted)
    monkeypatch.setattr(run_visibility, "is_restricted_cached", lambda o, ns: ns in held.restricted)
    monkeypatch.setattr(run_visibility, "repositories_by_id", held.registry)
    monkeypatch.setattr(settings, "run_stuck_idle_seconds", 600)
    monkeypatch.setattr(settings, "run_stuck_fail_streak", 3)
    monkeypatch.setattr(settings, "run_presence_scope", "maintainers")
    return held


def _state(run_id: str, *, ago_min: float = 1, **over: Any) -> dict[str, Any]:
    """A live-state row with an open turn, last active `ago_min` minutes ago."""
    at = NOW - timedelta(minutes=ago_min)
    return {
        "org": "o",
        "namespace": "n",
        "agent": "claude",
        "user_id": "-",
        "session_id": "s1",
        "run_id": run_id,
        "actor": ANA,
        "source_class": "observed",
        "client": "claude-code",
        "repo_id": REPO_ID,
        "repo_name": "acme/api",
        "branch": "main",
        "head_sha": "",
        "task_id": "",
        "task_inbox": "",
        "status": "active",
        "presence": "on",
        "turn_open": True,
        "turn_changed_at": NOW - timedelta(hours=1),
        "waiting": "",
        "waiting_since": None,
        "signal_seq": 1,
        "live_signal_at": at,
        "last_activity_at": at,
        "doing": "editing",
        "last_action": "",
        "started_at": NOW - timedelta(hours=2),
        "closed_at": None,
        "version": 10,
        **over,
    }


def _head(row: dict[str, Any], status: str = "active", **over: Any) -> dict[str, Any]:
    """The run row `agent_runs` holds for the live-state row `row`."""
    return {
        "namespace": row["namespace"],
        "run_id": row["run_id"],
        "agent": row["agent"],
        "status": status,
        "goal_head": f"goal of {row['run_id']}",
        "started_at": NOW - timedelta(hours=2),
        "completed_at": None,
        "environment": "claude-code",
        "cwd": "/work/api",
        "requirements": [],
        "summary": "",
        "version": 1,
        **over,
    }


def _summary(row: dict[str, Any], name: str, failing: int) -> dict[str, Any]:
    """The summaries read's row of a check name with `failing` failures in a row."""
    since_ms = int((NOW - timedelta(minutes=20) - datetime(1970, 1, 1)).total_seconds() * 1000)
    return {
        "namespace": row["namespace"],
        "run_id": row["run_id"],
        "name": name,
        "last_ran_at": NOW - timedelta(minutes=5),
        "failures": failing,
        "last_fail": NOW - timedelta(minutes=5) if failing else datetime(1970, 1, 1),
        "reqs": [],
        "req_pass": ([], []),
        "latest_result": "fail" if failing else "pass",
        "streak_n": max(failing, 1),
        "failing_n": failing,
        "failing_since_ms": since_ms if failing else 0,
    }


def _by_pair(rows: list[dict[str, Any]]) -> Any:
    def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        wanted = {tuple(p) for p in params["pairs"]}
        return [r for r in rows if (r["namespace"], r["run_id"]) in wanted]

    return answer


def _asked(
    run_id: str, namespace: str, question_id: str, *, ago_min: float, n: int = 1, run_ns: str = "n"
) -> dict[str, Any]:
    """The open-counts row of run `run_ns`/`run_id`'s `n` open questions that wait in
    `namespace`, the oldest `question_id`, asked `ago_min` minutes ago."""
    return {
        "run_ns": run_ns,
        "rid": run_id,
        "namespace": namespace,
        "n": n,
        "oldest": NOW - timedelta(minutes=ago_min),
        "oldest_q": (question_id, f"questions-{namespace}"),
    }


def _by_run_id(rows: Sequence[dict[str, Any]]) -> Any:
    def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [r for r in rows if r["rid"] in params["run_ids"]]

    return answer


def _by_task(rows: Sequence[dict[str, Any]]) -> Any:
    def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        wanted = {tuple(p) for p in params["pairs"]}
        return [r for r in rows if (r["inbox"], r["tid"]) in wanted]

    return answer


# The two reads of what the runs wait on: their open questions, and their tasks.
QUESTIONS_READ = "q_run_id IN {run_ids:Array(String)}"
TASKS_READ = "(inbox, task_id) IN {pairs:Array(Tuple(String, UUID))}"


def _install(
    monkeypatch: pytest.MonkeyPatch,
    states: list[dict[str, Any]],
    *,
    heads: list[dict[str, Any]] | None = None,
    checks: Sequence[dict[str, Any]] = (),
    presence: list[dict[str, Any]] | None = None,
    first: Sequence[tuple[str, Any]] = (),
    questions: Sequence[dict[str, Any]] = (),
    tasks: Sequence[dict[str, Any]] = (),
) -> RecordingCH:
    """The fleet read answers `states` and the presence read `presence`; the run rows
    are `heads` (by default one active run row for each state row of either), the check
    summaries `checks`, the open-counts rows `questions` and the blocked tasks `tasks`.
    The routes `first` are tried before all of them."""
    ch = RecordingCH()
    for needle, answer in first:
        ch.on(needle, answer)
    if presence is not None:
        ch.on("presence = 'on'", presence)
    ch.on("FROM loom.run_state FINAL", states)
    held = heads if heads is not None else [_head(row) for row in [*states, *(presence or [])]]
    ch.on("FROM loom.agent_runs FINAL", _by_pair(held))
    ch.on("FROM loom.run_checks FINAL", _by_pair(list(checks)))
    ch.on(QUESTIONS_READ, _by_run_id(questions))
    ch.on(TASKS_READ, _by_task(tasks))
    return ch.install(monkeypatch, "server.tasks.app.run_active", "server.tasks.app.run_board")


async def _active(**fields: Any) -> RunActiveOutput:
    return await run_active.handle_run_active(RunActiveInput(org="o", namespace="n", **fields))


@pytest.mark.asyncio
async def test_own_runs_come_first_then_each_state_by_newest_activity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ana's runs first, each group in order waiting, stuck, working, unknown, and each
    group newest activity first; only her runs say `own` true and show their directory."""
    rows = [
        _state("ben-working", actor=BEN, ago_min=1),
        _state("ben-waiting", actor=BEN, ago_min=8, turn_open=False),
        _state("ana-unknown", live_signal_at=None, turn_open=None, ago_min=0.5),
        _state("ana-working-old", ago_min=6),
        _state("ana-stuck", ago_min=40),
        _state("ana-working-new", ago_min=2),
        _state("ben-unknown", actor=BEN, live_signal_at=None, turn_open=None, ago_min=3),
    ]
    ch = _install(monkeypatch, rows)
    out = await _active()
    assert [(r.run_id, r.state) for r in out.runs] == [
        ("ana-stuck", "stuck"),
        ("ana-working-new", "working"),
        ("ana-working-old", "working"),
        ("ana-unknown", "unknown"),
        ("ben-waiting", "waiting_on_person"),
        ("ben-working", "working"),
        ("ben-unknown", "unknown"),
    ]
    assert [r.own for r in out.runs] == [True] * 4 + [False] * 3
    assert {r.cwd for r in out.runs if r.own} == {"/work/api"}
    assert all("cwd" not in r.model_dump() for r in out.runs if not r.own)
    stuck = out.runs[0]
    assert (stuck.reason, stuck.state_since) == ("idle", "2030-01-01T11:30:00.000Z")
    assert (stuck.goal, stuck.repo, stuck.branch) == ("goal of ana-stuck", "acme/api", "main")
    assert (out.truncated, out.namespaces_read, out.generated_at) == (
        False,
        ["n"],
        "2030-01-01T12:00:00.000Z",
    )
    assert not ch.statements("agent_events"), "the fleet read never reads the request ledger"


@pytest.mark.asyncio
async def test_the_read_is_bound_by_the_namespaces_the_caller_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A named namespace the caller may not read is left out of the read and the answer,
    never refused."""
    ch = _install(monkeypatch, [])
    out = await _active(namespaces=["team", "secret"])
    assert out.namespaces_read == ["n", "team"] and out.runs == []
    (read,) = ch.statements("FROM loom.run_state FINAL")
    assert read.params["nss"] == ["n", "team"] and read.params["org"] == "o"
    assert ch.unused_routes() == [
        "FROM loom.agent_runs FINAL",
        "FROM loom.run_checks FINAL",
        QUESTIONS_READ,
        TASKS_READ,
    ]


@pytest.mark.asyncio
async def test_mine_binds_the_callers_spellings(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _install(monkeypatch, [])
    await _active(mine=True, actors=["HUMAN:Ana@X.io", BEN])
    (read,) = ch.statements("FROM loom.run_state FINAL")
    assert read.params["actors"] == [ANA], "mine keeps only the caller's spellings"
    assert "AND actor IN {actors:Array(String)}" in read.sql


@pytest.mark.asyncio
async def test_mine_with_no_spelling_lists_nothing_and_reads_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no auth the caller has no spelling, so `mine` matches no run."""

    async def none(org: str) -> list[str]:
        return []

    monkeypatch.setattr(run_active, "own_actor_spellings", none)
    ch = _install(monkeypatch, [_state("r1")])
    out = await _active(mine=True)
    assert out.runs == [] and not out.truncated
    assert ch.calls == []


@pytest.mark.asyncio
async def test_filters_bind_only_what_the_call_sends(monkeypatch: pytest.MonkeyPatch) -> None:
    """Actors are compared folded; repositories bind the ids they resolve to."""

    async def resolve(org: str, ref: str) -> RepoRef:
        return RepoRef(REPO_ID, "acme/api") if ref == "acme/api" else NO_REPO

    monkeypatch.setattr(repo_ref, "resolve", resolve)
    ch = _install(monkeypatch, [])
    await _active(actors=["Human:Ben@X.io"], clients=["codex"], repos=["acme/api", "nope/x"])
    (read,) = ch.statements("FROM loom.run_state FINAL")
    assert (read.params["actors"], read.params["clients"], read.params["repo_ids"]) == (
        [BEN],
        ["codex"],
        [REPO_ID],
    )
    assert "task_id" not in read.params and "AND task_id" not in read.sql
    await _active()
    bare = ch.statements("FROM loom.run_state FINAL")[1]
    assert set(bare.params) == {"org", "nss", "closed_within"}


@pytest.mark.asyncio
async def test_repositories_that_name_no_id_match_no_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def resolve(org: str, ref: str) -> RepoRef:
        return NO_REPO

    monkeypatch.setattr(repo_ref, "resolve", resolve)
    ch = _install(monkeypatch, [_state("r1")])
    out = await _active(repos=["unknown/repo"])
    assert out.runs == [] and ch.calls == []


@pytest.mark.asyncio
async def test_the_states_filter_keeps_the_states_asked(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [_state("w"), _state("s", ago_min=40), _state("u", live_signal_at=None)]
    _install(monkeypatch, rows)
    out = await _active(states=["stuck", "unknown"])
    assert [r.run_id for r in out.runs] == ["s", "u"]


@pytest.mark.asyncio
async def test_a_run_closed_by_its_run_row_lists_only_inside_the_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A build that predates live state closes the run row alone: the live-state row
    still says active, and the run row's status and close time decide."""
    row = _state("r1")
    closed = _head(row, "completed", completed_at=NOW - timedelta(minutes=10))
    ch = _install(monkeypatch, [row], heads=[closed])
    assert (await _active()).runs == []
    (run,) = (await _active(closed_within_seconds=3600)).runs
    assert (run.state, run.reason, run.closed_at) == (
        "completed",
        "completed",
        "2030-01-01T11:50:00.000Z",
    )
    assert (await _active(closed_within_seconds=300)).runs == []
    assert [s.params["closed_within"] for s in ch.statements("FROM loom.run_state")] == [
        0,
        3600,
        300,
    ]


@pytest.mark.asyncio
async def test_closed_runs_older_than_a_day_need_a_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _install(monkeypatch, [])
    with pytest.raises(ValidationError, match="needs task_id"):
        await _active(closed_within_seconds=86_401)
    assert ch.calls == []
    task = "6f1c2a7e-0d4b-4f4e-9c55-6a0a3b0d1e2f"
    await _active(closed_within_seconds=30 * 86_400, task_id=task)
    (read,) = ch.statements("FROM loom.run_state FINAL")
    assert read.params["task_id"] == task and "AND task_id = {task_id:String}" in read.sql


@pytest.mark.asyncio
async def test_one_call_sets_its_own_idle_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Thirty idle minutes read stuck under the 10-minute setting and working under an
    hour asked for one call."""
    _install(monkeypatch, [_state("r1", ago_min=30)])
    assert [r.state for r in (await _active()).runs] == ["stuck"]
    assert [r.state for r in (await _active(stuck_idle_seconds=3600)).runs] == ["working"]


@pytest.mark.asyncio
async def test_checks_are_read_for_runs_with_live_state_or_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run that reported no live state reads unknown whatever its checks, so the read
    leaves it out; a failing streak at the setting reads stuck."""
    failing = _state("failing")
    unknown = _state("quiet", live_signal_at=None)
    ended = _state("ended", status="completed", closed_at=NOW - timedelta(minutes=1))
    rows = [failing, unknown, ended]
    heads = [_head(failing), _head(unknown), _head(ended, "completed")]
    ch = _install(
        monkeypatch,
        rows,
        heads=heads,
        checks=[_summary(failing, "pytest", 3), _summary(unknown, "ruff", 3)],
    )
    out = await _active(closed_within_seconds=600)
    (read,) = ch.statements("FROM loom.run_checks FINAL")
    assert sorted(tuple(p) for p in read.params["pairs"]) == [("n", "ended"), ("n", "failing")]
    by_id = {r.run_id: r for r in out.runs}
    assert (by_id["failing"].state, by_id["failing"].reason) == ("stuck", "repeated_failure")
    assert [(c.name, c.latest, c.streak) for c in by_id["failing"].checks] == [
        ("pytest", "fail", 3)
    ]
    assert by_id["quiet"].checks == [] and by_id["quiet"].state == "unknown"


@pytest.mark.asyncio
async def test_an_erased_run_is_not_listed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Erasure removes the run row; a live-state row read in the same moment lists
    nothing."""
    kept, erased = _state("kept"), _state("erased")
    _install(monkeypatch, [kept, erased], heads=[_head(kept)])
    assert [r.run_id for r in (await _active()).runs] == ["kept"]


@pytest.mark.asyncio
async def test_more_rows_than_one_read_holds_answer_truncated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(state_store, "FLEET_ROWS", 3)
    rows = [_state(f"r{i}", ago_min=i + 1) for i in range(4)]
    ch = _install(monkeypatch, rows)
    out = await _active()
    assert out.truncated and [r.run_id for r in out.runs] == ["r0", "r1", "r2"]
    (read,) = ch.statements("FROM loom.run_state FINAL")
    assert "LIMIT 4" in read.sql
    (heads,) = ch.statements("FROM loom.agent_runs FINAL")
    assert len(heads.params["pairs"]) == 3, "the row past the bound is not read further"
    assert "requirements" not in heads.sql and "summary" not in heads.sql


@pytest.mark.asyncio
async def test_the_limit_cuts_the_sorted_list(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the runs the cut keeps are built into answers."""
    rows = [_state("ben", actor=BEN, ago_min=1), _state("ana", ago_min=5)]
    _install(monkeypatch, rows)
    built: list[str] = []
    view = run_active._view

    def counted(input: Any, run: Any, *rest: Any) -> dict[str, Any]:
        built.append(run.stored["run_id"])
        return view(input, run, *rest)

    monkeypatch.setattr(run_active, "_view", counted)
    out = await _active(limit=1)
    assert out.truncated and [r.run_id for r in out.runs] == ["ana"] and built == ["ana"]
    assert not (await _active(limit=2)).truncated


# ------------------------------------------------------------------ what a run waits on

TASK = "6f1c2a7e-0d4b-4f4e-9c55-6a0a3b0d1e2f"


@pytest.mark.asyncio
async def test_open_questions_wait_on_a_person_since_the_oldest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two open questions in two namespaces the caller reads: the run waits on a person
    since the older, and `oldest_question` names it. A run that asked none works."""
    asking, quiet = _state("asking"), _state("quiet")
    questions = [
        _asked("asking", "n", "q-new", ago_min=5),
        _asked("asking", "team", "q-old", ago_min=50),
    ]
    _install(monkeypatch, [asking, quiet], questions=questions)
    out = await _active(namespaces=["team"])
    by_id = {r.run_id: r for r in out.runs}
    run = by_id["asking"]
    assert (run.state, run.reason, run.state_since) == (
        "waiting_on_person",
        "question",
        "2030-01-01T11:10:00.000Z",
    )
    assert run.open_questions == 2 and run.oldest_question is not None
    assert run.oldest_question.model_dump() == {
        "question_id": "q-old",
        "inbox": "questions-team",
        "namespace": "team",
    }
    assert (by_id["quiet"].state, by_id["quiet"].open_questions) == ("working", 0)
    assert "oldest_question" not in by_id["quiet"].model_dump()


@pytest.mark.asyncio
async def test_a_question_in_a_namespace_the_caller_cannot_read_counts_and_is_not_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A question routed with `to` into a namespace the caller does not read counts in
    `open_questions` and in the state's start; the link names the readable one, and a run
    whose only question waits there names none. The question namespaces outside the call's
    are checked once, together."""
    both, only = _state("both"), _state("only")
    questions = [
        _asked("both", "n", "q-mine", ago_min=5),
        _asked("both", "secret", "q-hidden", ago_min=90),
        _asked("only", "secret", "q-hidden-2", ago_min=30),
        _asked("only", "team", "q-team", ago_min=20),
        _asked("only", "secret-2", "q-hidden-3", ago_min=10),
    ]
    checked: list[list[str]] = []
    readable = run_active.readable_subset

    async def recorded(org: str, namespace: str, names: list[str]) -> list[str]:
        checked.append(list(names))
        return [n for n in await readable(org, namespace, names) if n != "secret-2"]

    monkeypatch.setattr(run_active, "readable_subset", recorded)
    _install(monkeypatch, [both, only], questions=questions)
    out = await _active()
    by_id = {r.run_id: r for r in out.runs}
    assert checked == [[], ["secret", "secret-2", "team"]], "one check of the others"
    run = by_id["both"]
    assert (run.state, run.reason, run.open_questions, run.state_since) == (
        "waiting_on_person",
        "question",
        2,
        "2030-01-01T10:30:00.000Z",
    )
    assert run.oldest_question is not None and run.oldest_question.question_id == "q-mine"
    run = by_id["only"]
    assert (run.open_questions, run.state_since) == (3, "2030-01-01T11:30:00.000Z")
    assert run.oldest_question is not None and run.oldest_question.question_id == "q-team"
    body = out.model_dump_json()
    assert "secret" not in body and "q-hidden" not in body


@pytest.mark.asyncio
async def test_a_run_whose_only_question_is_unreadable_waits_and_names_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = _state("r1")
    _install(monkeypatch, [row], questions=[_asked("r1", "secret", "q-hidden", ago_min=5)])
    (run,) = (await _active()).runs
    assert (run.state, run.reason, run.open_questions) == ("waiting_on_person", "question", 1)
    assert run.oldest_question is None and "oldest_question" not in run.model_dump()


@pytest.mark.asyncio
async def test_a_question_of_another_namespaces_run_of_the_same_id_does_not_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = _state("r1")
    questions = [_asked("r1", "other", "q-other", ago_min=5, run_ns="other")]
    ch = _install(monkeypatch, [row], questions=questions)
    (run,) = (await _active()).runs
    assert (run.state, run.open_questions, run.oldest_question) == ("working", 0, None)
    (read,) = ch.statements(QUESTIONS_READ)
    assert read.params["run_ids"] == ["r1"]


@pytest.mark.asyncio
async def test_a_task_blocked_on_a_person_waits_on_a_person(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The task is read by the inbox and id the run's row holds, an id in any case; a row
    that names a task without its inbox reads none. A run its run row closed (a build that
    predates live state left its row active) reads its close and lists no question."""
    blocked = _state("blocked", task_id=TASK.upper(), task_inbox="work")
    unplaced = _state("unplaced", task_id=TASK, task_inbox="")
    ended = _state("ended", task_id=TASK, task_inbox="work")
    since = NOW - timedelta(minutes=12)
    closed = _head(ended, "completed", completed_at=NOW - timedelta(minutes=1))
    ch = _install(
        monkeypatch,
        [blocked, unplaced, ended],
        heads=[_head(blocked), _head(unplaced), closed],
        tasks=[{"inbox": "work", "tid": TASK, "updated_at": since}],
        questions=[_asked("ended", "n", "q-left", ago_min=5)],
    )
    out = await _active(closed_within_seconds=3600)
    by_id = {r.run_id: r for r in out.runs}
    assert (by_id["blocked"].state, by_id["blocked"].reason, by_id["blocked"].state_since) == (
        "waiting_on_person",
        "task_blocked",
        "2030-01-01T11:48:00.000Z",
    )
    assert (by_id["unplaced"].state, by_id["ended"].state) == ("working", "completed")
    assert (by_id["ended"].open_questions, by_id["ended"].oldest_question) == (0, None)
    (tasks,) = ch.statements(TASKS_READ)
    assert [tuple(p) for p in tasks.params["pairs"]] == [("work", TASK)]


@pytest.mark.asyncio
async def test_a_run_its_run_row_reopened_reads_its_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    """A run closed in its live state and begun again by a build that predates live state
    is active by its run row alone: inside a closed window the fleet read answers its
    closed row, its waits are read with every row's, and it reads `question`, as
    `run.get` reads it."""
    reopened = _state("reopened", status="completed", closed_at=NOW - timedelta(minutes=30))
    ch = _install(
        monkeypatch,
        [reopened],
        heads=[_head(reopened)],
        questions=[_asked("reopened", "n", "q-1", ago_min=5)],
    )
    (run,) = (await _active(closed_within_seconds=3600)).runs
    assert (run.state, run.reason, run.open_questions) == ("waiting_on_person", "question", 1)
    (asked,) = ch.statements(QUESTIONS_READ)
    assert asked.params["run_ids"] == ["reopened"]


@pytest.mark.asyncio
async def test_no_task_inbox_sends_no_task_read(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _install(monkeypatch, [_state("r1", task_id=TASK), _state("r2", task_id="JIRA-7")])
    assert [r.state for r in (await _active()).runs] == ["working", "working"]
    assert ch.statements(TASKS_READ) == []


def test_at_most_twenty_named_namespaces() -> None:
    RunActiveInput(org="o", namespace="n", namespaces=[f"n{i}" for i in range(20)])
    with pytest.raises(PydanticValidationError):
        RunActiveInput(org="o", namespace="n", namespaces=[f"n{i}" for i in range(21)])


# ------------------------------------------------------------------ the runs of a PR

PR = 851


def _link(row: dict[str, Any], source: str = "explicit", **over: Any) -> dict[str, Any]:
    """The `for_prs` row of the run of live-state row `row` on PR 851."""
    return {
        "pr_number": PR,
        "namespace": row["namespace"],
        "run_id": row["run_id"],
        "link_source": source,
        "link_actor": row["actor"],
        "link_client": row["client"],
        "link_presence": "on",
        **over,
    }


def _linked(
    monkeypatch: pytest.MonkeyPatch, links: list[dict[str, Any]], *, code_ns: str = "code-api"
) -> list[tuple[str, str, list[int]]]:
    """PR 851 of `acme/api` holds `links`; the caller reads every namespace but `secret`,
    and the repository's code namespace when `code_ns` is set. Answers the link reads."""
    read: list[tuple[str, str, list[int]]] = []

    async def resolve(org: str, ref: str) -> RepoRef:
        return RepoRef(REPO_ID, "acme/api") if ref == "acme/api" else NO_REPO

    async def for_prs(org: str, repo_id: str, prs: Sequence[int]) -> list[dict[str, Any]]:
        read.append((org, repo_id, list(prs)))
        return links

    async def readable_code(org: str, repo_id: str, *, noted_as: str) -> str:
        return code_ns

    async def in_scope(org: str, namespace: str, role: Role = Role.VIEWER) -> bool:
        assert role is Role.VIEWER
        return namespace != "secret"

    monkeypatch.setattr(repo_ref, "resolve", resolve)
    monkeypatch.setattr(repo_ref, "readable_code_namespace", readable_code)
    monkeypatch.setattr(run_links, "for_prs", for_prs)
    monkeypatch.setattr(linked_runs, "row_in_scope", in_scope)
    return read


@pytest.mark.asyncio
@pytest.mark.parametrize("repos", [[], ["acme/api", "acme/web"]])
async def test_a_pull_request_needs_exactly_one_repository(
    monkeypatch: pytest.MonkeyPatch, repos: list[str]
) -> None:
    ch = _install(monkeypatch, [])
    with pytest.raises(OneRepoRequiredError, match="name exactly one repository") as raised:
        await _active(repos=repos, pr_number=PR)
    assert (raised.value.status_code, raised.value.code) == (422, "ONE_REPO_REQUIRED")
    assert ch.calls == []


@pytest.mark.asyncio
async def test_the_runs_of_a_pull_request_are_those_the_caller_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every namespace the caller reads, named or not, and none it does not, uncounted;
    the namespaces' read is not sent, and closed runs of 30 days need no task."""
    mine = _state("mine", namespace="team", status="completed", closed_at=NOW - timedelta(days=9))
    hidden = _state("hidden", namespace="secret", actor=BEN)
    links = [_link(mine), _link(hidden)]
    read = _linked(monkeypatch, links)
    closed = _head(mine, "completed", completed_at=NOW - timedelta(days=9))
    ch = _install(monkeypatch, [mine, hidden], heads=[closed, _head(hidden)])
    out = await _active(repos=["acme/api"], pr_number=PR, closed_within_seconds=30 * 86_400)
    assert read == [("o", REPO_ID, [PR])]
    (run,) = out.runs
    assert (run.run_id, run.namespace, run.state, run.pr_numbers) == (
        "mine",
        "team",
        "completed",
        [PR],
    )
    assert (out.truncated, out.namespaces_read) == (False, ["n"])
    assert "hidden" not in out.model_dump_json()
    (states,) = ch.statements("FROM loom.run_state FINAL")
    assert [tuple(p) for p in states.params["pairs"]] == [("team", "mine")]
    assert "nss" not in states.params, "the namespaces' read is not sent"
    for read_by_pair in ("FROM loom.agent_runs FINAL", "FROM loom.run_checks FINAL"):
        (pairs,) = ch.statements(read_by_pair)
        assert [tuple(p) for p in pairs.params["pairs"]] == [("team", "mine")]
    # Inside the window it applies, and with no pull request the list carries no number.
    assert (await _active(repos=["acme/api"], pr_number=PR)).runs == []
    assert "pr_numbers" not in (await _active()).model_dump_json()


@pytest.mark.asyncio
async def test_the_filters_apply_to_the_runs_of_a_pull_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ana = _state("ana-run", task_id="t-1")
    ben = _state("ben-run", actor=BEN, client="codex")
    _linked(monkeypatch, [_link(ana), _link(ben)])
    _install(monkeypatch, [ana, ben])

    async def ids(**fields: Any) -> list[str]:
        out = await _active(repos=["acme/api"], pr_number=PR, **fields)
        return [run.run_id for run in out.runs]

    assert await ids() == ["ana-run", "ben-run"]
    assert await ids(mine=True) == ["ana-run"]
    assert await ids(actors=["Human:Ben@X.io"]) == ["ben-run"]
    assert await ids(clients=["codex"]) == ["ben-run"]
    assert await ids(task_id="t-1") == ["ana-run"]
    assert await ids(states=["unknown"]) == []


@pytest.mark.asyncio
async def test_a_linked_run_with_no_live_state_is_built_from_its_links(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run whose live-state row has expired, or that never had one, takes its person and
    client from its links, its identity, status and times from its run row, and the pull
    request's repository."""
    gone = _state("gone", actor=BEN, client="codex")
    _linked(monkeypatch, [_link(gone)])
    head = _head(
        gone,
        "completed",
        completed_at=NOW - timedelta(days=20),
        user_id="u-7",
        session_id="s-7",
        environment="sdk-python",
    )
    ch = _install(monkeypatch, [], heads=[head])
    (run,) = (
        await _active(repos=["acme/api"], pr_number=PR, closed_within_seconds=30 * 86_400)
    ).runs
    assert (run.run_id, run.actor, run.client, run.agent, run.user_id, run.session_id) == (
        "gone",
        BEN,
        "codex",
        "claude",
        "u-7",
        "s-7",
    )
    assert (run.repo, run.repo_id, run.branch, run.state, run.reason) == (
        "acme/api",
        REPO_ID,
        "",
        "completed",
        "completed",
    )
    assert (run.closed_at, run.own, run.pr_numbers) == ("2029-12-12T12:00:00.000Z", False, [PR])
    (heads,) = ch.statements("FROM loom.agent_runs FINAL")
    assert "user_id" in heads.sql and "session_id" in heads.sql
    (checks,) = ch.statements("FROM loom.run_checks FINAL")
    assert [tuple(p) for p in checks.params["pairs"]] == [("n", "gone")]


@pytest.mark.asyncio
async def test_an_active_linked_run_with_no_live_state_lists_its_open_questions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gone = _state("gone")
    _linked(monkeypatch, [_link(gone)])
    ch = _install(
        monkeypatch, [], heads=[_head(gone)], questions=[_asked("gone", "n", "q-1", ago_min=5)]
    )
    (run,) = (await _active(repos=["acme/api"], pr_number=PR)).runs
    assert (run.state, run.reason, run.open_questions) == ("waiting_on_person", "question", 1)
    (asked,) = ch.statements(QUESTIONS_READ)
    assert asked.params["run_ids"] == ["gone"]
    assert ch.statements(TASKS_READ) == []


@pytest.mark.asyncio
async def test_a_linked_run_in_another_namespace_names_a_question_there_only_once_checked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run of a pull request in a namespace outside the call's: a question waiting in
    that namespace is named only when `readable_subset` admits it, in the one check of the
    question namespaces; listing the run admits nothing."""
    linked = _state("linked", namespace="team")
    _linked(monkeypatch, [_link(linked)])
    admitted = {"team"}
    checked: list[list[str]] = []

    async def recorded(org: str, namespace: str, names: list[str]) -> list[str]:
        checked.append(list(names))
        return [namespace, *(n for n in names if n in admitted)]

    monkeypatch.setattr(run_active, "readable_subset", recorded)
    questions = [_asked("linked", "team", "q-team", ago_min=5, run_ns="team")]
    _install(monkeypatch, [linked], questions=questions)
    (run,) = (await _active(repos=["acme/api"], pr_number=PR)).runs
    assert checked == [[], ["team"]], "the run's namespace is checked with the others"
    assert run.oldest_question is not None and run.oldest_question.question_id == "q-team"
    admitted.clear()
    (run,) = (await _active(repos=["acme/api"], pr_number=PR)).runs
    assert (run.state, run.open_questions, run.oldest_question) == ("waiting_on_person", 1, None)


@pytest.mark.asyncio
async def test_a_repository_the_caller_cannot_read_lists_the_runs_that_named_the_pr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The resolver links the other runs from that repository's PR history, which would
    tell the caller its pull requests: only a run's own `pr_number` links it."""
    named, guessed = _state("named"), _state("guessed")
    links = [_link(named, "explicit"), _link(guessed, "branch")]
    _linked(monkeypatch, links, code_ns="")
    ch = _install(monkeypatch, [named, guessed])
    out = await _active(repos=["acme/api"], pr_number=PR)
    assert [run.run_id for run in out.runs] == ["named"]
    (states,) = ch.statements("FROM loom.run_state FINAL")
    assert [tuple(p) for p in states.params["pairs"]] == [("n", "named")]
    # A caller who reads the code namespace is answered every link.
    _linked(monkeypatch, links)
    out = await _active(repos=["acme/api"], pr_number=PR)
    assert {run.run_id for run in out.runs} == {"named", "guessed"}


@pytest.mark.asyncio
async def test_a_pull_request_no_readable_run_is_linked_to_answers_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing tells that unreadable runs are linked: no count, and no read of their rows."""
    _linked(monkeypatch, [_link(_state("hidden", namespace="secret"))])
    ch = _install(monkeypatch, [])
    out = await _active(repos=["acme/api"], pr_number=PR)
    assert (out.runs, out.truncated) == ([], False)
    assert "secret" not in out.model_dump_json() and ch.calls == []


@pytest.mark.asyncio
async def test_a_pull_request_reads_no_presence_and_asks_no_grant_for_it(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    """`repos_read` names the pull request's repository with `pr_filter`, though the
    caller maintains it, and no grant on it is asked. The intents of a linked run with no
    live state are counted from its run row's start, not from the epoch."""
    grants.admin = {CODE_NS}
    gone = _state("gone")
    _linked(monkeypatch, [_link(gone)])
    ch = _install(
        monkeypatch,
        [],
        heads=[_head(gone)],
        presence=[_theirs()],
        first=[("uniqExact(path) AS n", _counts)],
    )
    out = await _active(repos=["acme/api"], pr_number=PR, with_intents=True)
    assert [r.run_id for r in out.runs] == ["gone"]
    assert [r.model_dump() for r in out.repos_read] == [
        {"repo": "acme/api", "repo_id": REPO_ID, "audience": "none", "cause": "pr_filter"}
    ]
    assert not ch.statements("presence = 'on'") and grants.asked == []
    (counted,) = ch.statements("uniqExact(path) AS n")
    assert counted.params["since"] == NOW - timedelta(hours=2)


@pytest.mark.asyncio
async def test_a_repository_that_names_no_id_reads_no_link(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    read = _linked(monkeypatch, [])
    ch = _install(monkeypatch, [])
    assert (await _active(repos=["nope/x"], pr_number=PR)).runs == []
    assert read == [] and ch.calls == []


def test_a_pull_request_number_is_bounded() -> None:
    RunActiveInput(org="o", namespace="n", pr_number=2_147_483_647)
    for bad in (-1, 2_147_483_648):
        with pytest.raises(PydanticValidationError):
            RunActiveInput(org="o", namespace="n", pr_number=bad)


# ---- runs of other namespaces, by repository ----------------------------------------


def _theirs(run_id: str = "ben-run", **over: Any) -> dict[str, Any]:
    """Ben's active run in `other`, a namespace Ana does not read, with presence on."""
    return _state(run_id, **{"namespace": "other", "actor": BEN, "doing": "a plan", **over})


@pytest.fixture
def acme(monkeypatch: pytest.MonkeyPatch) -> None:
    """`acme/api` resolves to `REPO_ID`; any other reference names no repository."""

    async def resolve(org: str, ref: str) -> RepoRef:
        return RepoRef(REPO_ID, "acme/api") if ref == "acme/api" else NO_REPO

    monkeypatch.setattr(repo_ref, "resolve", resolve)


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
async def test_a_maintainer_sees_only_the_presence_of_another_namespaces_run(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    """Admin on the repository's code namespace lists Ben's run in `other` as presence:
    the allow-listed keys alone, no goal, `doing` or directory, its live state kept
    without free text as soon as it is tiered, its run row read without free text, and
    the request priced as shape `presence`."""
    grants.admin = {CODE_NS}
    ch = _install(monkeypatch, [_state("mine")], presence=[_theirs()])
    built: list[dict[str, Any]] = []
    build = run_active._build

    def spy(input: Any, plan: Any, rows: Any, *rest: Any) -> Any:
        built.extend(rows)
        return build(input, plan, rows, *rest)

    monkeypatch.setattr(run_active, "_build", spy)
    out = await _active(repos=["acme/api"])
    stored = {r["run_id"]: r for r in built}
    assert set(stored["ben-run"]) == set(state_store.PRESENCE_STATE_COLUMNS)
    assert stored["mine"]["doing"] == "editing"
    by_id = {r.run_id: r.model_dump() for r in out.runs}
    theirs = by_id["ben-run"]
    assert theirs["presence_only"] is True and set(theirs) <= ACTIVE_PRESENCE_KEYS
    assert (theirs["namespace"], theirs["actor"], theirs["state"]) == ("other", BEN, "working")
    assert by_id["mine"]["presence_only"] is False and by_id["mine"]["goal"] == "goal of mine"
    assert [r.model_dump() for r in out.repos_read] == [
        {"repo": "acme/api", "repo_id": REPO_ID, "audience": "maintainer", "cause": ""}
    ]
    assert out.presence_scope == "maintainers"
    (read,) = ch.statements("presence = 'on'")
    assert (read.params["repo_ids"], read.params["nss"]) == ([REPO_ID], ["n"])
    assert "PREWHERE org = {org:String} AND NOT has({nss:Array(String)}, namespace)" in read.sql
    heads = {tuple(map(tuple, s.params["pairs"])): s.sql for s in ch.statements("agent_runs")}
    assert "goal" not in heads[(("other", "ben-run"),)]
    assert "goal" in heads[(("n", "mine"),)]
    assert current_budget_shape() == "presence"


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
async def test_a_presence_row_waits_on_its_task_and_questions_and_names_neither(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    """A run shown as presence reads its waits from its whole live-state row, read before
    its presence facts drop its task: its blocked task reads `task_blocked`, and its
    question `question` with the count, with no `oldest_question` and no check of the
    namespace the question waits in."""
    grants.admin = {CODE_NS}
    checked: list[list[str]] = []
    readable = run_active.readable_subset

    async def recorded(org: str, namespace: str, names: list[str]) -> list[str]:
        checked.append(list(names))
        return await readable(org, namespace, names)

    monkeypatch.setattr(run_active, "readable_subset", recorded)
    blocked = _theirs(task_id=TASK, task_inbox="work-other")
    ch = _install(
        monkeypatch,
        [],
        presence=[blocked, _theirs("ben-asks")],
        tasks=[{"inbox": "work-other", "tid": TASK, "updated_at": NOW - timedelta(minutes=7)}],
        questions=[_asked("ben-asks", "other", "q-ben", ago_min=5, run_ns="other")],
    )
    out = await _active(repos=["acme/api"])
    by_id = {r.run_id: r.model_dump() for r in out.runs}
    theirs = by_id["ben-run"]
    assert (theirs["state"], theirs["reason"], theirs["state_since"]) == (
        "waiting_on_person",
        "task_blocked",
        "2030-01-01T11:53:00.000Z",
    )
    asks = by_id["ben-asks"]
    assert (asks["state"], asks["reason"], asks["open_questions"]) == (
        "waiting_on_person",
        "question",
        1,
    )
    assert all(set(r) <= ACTIVE_PRESENCE_KEYS for r in by_id.values())
    assert checked == [[]], "no question namespace of a presence row is checked"
    (tasks,) = ch.statements(TASKS_READ)
    assert [tuple(p) for p in tasks.params["pairs"]] == [("work-other", TASK)]
    body = out.model_dump_json()
    assert "q-ben" not in body and "work-other" not in body and TASK not in body


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
async def test_a_question_routed_into_a_presence_rows_namespace_is_not_named(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    """Listing a run as presence does not make its namespace readable: the caller's own
    run's question routed with `to` into `other` counts, and is not named."""
    grants.admin = {CODE_NS}
    _install(
        monkeypatch,
        [_state("mine")],
        presence=[_theirs()],
        questions=[_asked("mine", "other", "q-routed", ago_min=5)],
    )
    out = await _active(repos=["acme/api"])
    by_id = {r.run_id: r for r in out.runs}
    assert by_id["ben-run"].presence_only is True
    mine = by_id["mine"]
    assert (mine.state, mine.reason, mine.open_questions) == ("waiting_on_person", "question", 1)
    assert mine.oldest_question is None
    assert "q-routed" not in out.model_dump_json()


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
@pytest.mark.parametrize(
    ("scope", "admin", "viewer", "audience", "cause", "listed"),
    [
        ("maintainers", True, True, "maintainer", "", True),
        ("maintainers", False, True, "reader", "not_maintainer", False),
        ("readers", False, True, "reader", "", True),
        ("maintainers", False, False, "none", "no_access", False),
        ("readers", False, False, "none", "no_access", False),
        ("off", True, True, "none", "scope_off", False),
    ],
)
async def test_the_presence_read_follows_the_scope_and_the_callers_audience(
    monkeypatch: pytest.MonkeyPatch,
    grants: _Grants,
    scope: str,
    admin: bool,
    viewer: bool,
    audience: str,
    cause: str,
    listed: bool,
) -> None:
    monkeypatch.setattr(settings, "run_presence_scope", scope)
    grants.admin = {CODE_NS} if admin else set()
    if not viewer:
        grants.unread.add(CODE_NS)
    ch = _install(monkeypatch, [], presence=[_theirs()])
    out = await _active(repos=["acme/api"])
    (read,) = out.repos_read
    assert (read.audience, read.cause, out.presence_scope) == (audience, cause, scope)
    assert [r.run_id for r in out.runs] == (["ben-run"] if listed else [])
    assert len(ch.statements("presence = 'on'")) == (1 if listed else 0)
    if scope == "off":
        assert not grants.asked, "scope off asks no grant"


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
async def test_a_run_whose_person_chose_no_presence_is_dropped_uncounted(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    """The read binds presence on; a row that still says otherwise, or whose namespace
    the caller reads after all, is tiered on what it says, the latter listed whole. A
    run of a restricted namespace is shown to no one outside it."""
    grants.admin = {CODE_NS}
    grants.restricted = {"vault"}
    rows = [
        _theirs("off", presence="off"),
        _theirs("readable", namespace="team"),
        _theirs("sealed", namespace="vault"),
    ]
    grants.unread.add("vault")
    _install(monkeypatch, [], presence=rows)
    out = await _active(repos=["acme/api"])
    assert [(r.run_id, r.presence_only, r.doing) for r in out.runs] == [
        ("readable", False, "a plan")
    ]
    assert not out.truncated


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
async def test_an_unread_registry_reads_no_presence_and_says_so(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    grants.admin = {CODE_NS}
    grants.registry_unread = True
    ch = _install(monkeypatch, [_state("mine")], presence=[_theirs()])
    out = await _active(repos=["acme/api"])
    assert [r.run_id for r in out.runs] == ["mine"]
    assert [(r.audience, r.cause) for r in out.repos_read] == [("none", "registry_unread")]
    assert not ch.statements("presence = 'on'")
    assert any(d.startswith("run_presence: registry_unread") for d in degradations.current())


@pytest.mark.asyncio
async def test_my_repos_asks_for_the_repositories_of_the_callers_active_runs(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    """Ana's active run names `REPO_ID`; her closed run's repository and Ben's are not
    asked for."""
    grants.admin = {CODE_NS}
    rows = [
        _state("mine"),
        _state("closed", repo_id="1111111111", status="completed", closed_at=NOW),
        _state("bens", actor=BEN, repo_id="2222222222"),
    ]
    ch = _install(monkeypatch, rows, presence=[_theirs()])
    out = await _active(my_repos=True)
    assert [(r.repo, r.repo_id, r.audience) for r in out.repos_read] == [
        ("acme/api", REPO_ID, "maintainer")
    ]
    (read,) = ch.statements("presence = 'on'")
    assert read.params["repo_ids"] == [REPO_ID]
    assert "ben-run" in {r.run_id for r in out.runs}


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
async def test_without_my_repos_the_presence_read_runs_beside_the_namespace_read(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    """The namespace read waits here until the presence read has begun, which it does
    only side by side. The grant verdicts the presence read takes are the request's, so
    the board's reads after it ask none again."""
    grants.admin = {CODE_NS}
    request_work.begin()
    hits = [("n", "mine", "path", ""), ("other", "ben-run", "path", "")]
    _install(
        monkeypatch,
        [_state("mine")],
        presence=[_theirs()],
        first=[
            ("uniqExact(path) AS n", _counts),
            ("HAVING uniqExact", _contested([{"repo_id": REPO_ID, "k": "a.py", "hits": hits}])),
        ],
    )
    began = asyncio.Event()
    by_namespace, by_repo = state_store.namespace_states, state_store.repo_states

    async def namespace_states(*a: Any, **k: Any) -> Any:
        await asyncio.wait_for(began.wait(), 5)
        return await by_namespace(*a, **k)

    async def repo_states(*a: Any, **k: Any) -> Any:
        began.set()
        return await by_repo(*a, **k)

    monkeypatch.setattr(state_store, "namespace_states", namespace_states)
    monkeypatch.setattr(state_store, "repo_states", repo_states)
    by_id = {r.run_id: r for r in (await _active(repos=["acme/api"], with_intents=True)).runs}
    mine = by_id["mine"].intents
    assert mine is not None and [o.run_id for o in mine.overlaps] == ["ben-run"]
    assert by_id["ben-run"].presence_only
    assert len(grants.asked) == len(set(grants.asked)), "each verdict is asked once"


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
async def test_a_call_by_task_or_one_that_matches_nothing_reads_no_presence(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    """Presence never shows a run's task, so a call filtered by one reads none and says
    so (`task_filter`) whatever the caller's audience, which it does not ask; a call that
    can match no run still answers its repositories."""
    grants.admin = {CODE_NS}
    ch = _install(monkeypatch, [], presence=[_theirs()])
    out = await _active(repos=["acme/api"], task_id="T-1")
    assert out.runs == [] and not ch.statements("presence = 'on'")
    assert [(r.repo, r.audience, r.cause) for r in out.repos_read] == [
        ("acme/api", "none", "task_filter")
    ]
    assert all(ns != CODE_NS for ns, _ in grants.asked), "no audience is asked"
    monkeypatch.setattr(settings, "run_presence_scope", "off")
    out = await _active(repos=["acme/api"], task_id="T-1")
    assert [r.cause for r in out.repos_read] == ["scope_off"]
    out = await _active(repos=["nope/x"])
    assert [(r.repo, r.repo_id, r.cause) for r in out.repos_read] == [("nope/x", "", "no_access")]


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
async def test_the_presence_read_past_its_bound_answers_truncated(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    grants.admin = {CODE_NS}
    monkeypatch.setattr(state_store, "PRESENCE_ROWS", 2)
    rows = [_theirs(f"b{i}", ago_min=i + 1) for i in range(3)]
    ch = _install(monkeypatch, [], presence=rows)
    out = await _active(repos=["acme/api"])
    assert out.truncated and [r.run_id for r in out.runs] == ["b0", "b1"]
    (read,) = ch.statements("presence = 'on'")
    assert "LIMIT 3" in read.sql


@pytest.mark.asyncio
@pytest.mark.usefixtures("acme")
@pytest.mark.parametrize(
    ("scope", "kind"),
    [("maintainers", "repo_maintainers"), ("readers", "repo_readers"), ("off", None)],
)
async def test_only_the_callers_own_runs_say_who_sees_them(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants, scope: str, kind: str | None
) -> None:
    """The repository is named as the run reported it, whether or not Ana reads its code
    index."""
    monkeypatch.setattr(settings, "run_presence_scope", scope)
    grants.unread.add(CODE_NS)
    rows = [_state("mine"), _state("quiet", presence="off"), _state("bens", actor=BEN)]
    _install(monkeypatch, rows)
    out = await _active()
    by_id = {r.run_id: r.model_dump() for r in out.runs}
    expected = [{"kind": "you", "name": ""}, {"kind": "namespace_readers", "name": "n"}]
    named = [{"kind": kind, "name": "acme/api"}] if kind else []
    assert by_id["mine"]["visible_to"] == expected + named
    assert by_id["quiet"]["visible_to"] == expected
    assert "visible_to" not in by_id["bens"] and "cwd" not in by_id["bens"]


@pytest.mark.asyncio
async def test_an_own_run_of_a_restricted_namespace_names_no_repository_audience(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants
) -> None:
    """No one outside a restricted namespace sees its runs, so its person is told so."""
    grants.restricted = {"n"}
    _install(monkeypatch, [_state("mine")])
    (run,) = (await _active()).runs
    assert run.visible_to is not None
    assert [(v.kind, v.name) for v in run.visible_to] == [("you", ""), ("namespace_readers", "n")]


# ---- intents on the board ------------------------------------------------------------


def _contested(rows: list[dict[str, Any]]) -> Any:
    """The contested statement of one axis: `rows` for the path axis, none for symbols."""

    def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return rows if "GROUP BY repo_id, path" in sql else []

    return answer


def _counts(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {"namespace": ns, "run_id": rid, "n": 2, "sample": ["b.py", "a.py"]}
        for ns, rid, _ in params["runs"]
    ]


@pytest.mark.asyncio
async def test_without_with_intents_no_intent_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _install(monkeypatch, [_state("mine")])
    (run,) = (await _active()).runs
    assert run.intents is None and "intents" not in run.model_dump()
    assert not ch.statements("run_intents")


@pytest.mark.asyncio
async def test_a_board_of_closed_runs_reads_no_overlap(monkeypatch: pytest.MonkeyPatch) -> None:
    ended = _state("ended", status="completed", closed_at=NOW - timedelta(minutes=1))
    ch = _install(
        monkeypatch,
        [ended],
        heads=[_head(ended, "completed")],
        first=[("uniqExact(path) AS n", _counts)],
    )
    (run,) = (await _active(closed_within_seconds=600, with_intents=True)).runs
    assert run.intents is not None and (run.intents.paths, run.intents.sample) == (
        2,
        ["a.py", "b.py"],
    )
    assert not ch.statements("HAVING uniqExact")
    # Each run's files are counted in its own repository alone.
    (counted,) = ch.statements("uniqExact(path) AS n")
    assert counted.params["runs"] == [("n", "ended", REPO_ID)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("admin", "viewer", "shown"),
    [(True, True, "presence"), (False, True, "hidden"), (False, False, None)],
)
async def test_an_overlap_on_the_board_is_shown_at_the_other_runs_tier(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants, admin: bool, viewer: bool, shown: str | None
) -> None:
    """Ana's run and Ben's run in `other` both change a.py: a maintainer sees Ben's
    presence without a summary, a reader of the code index an overlap that names only
    her file, and a caller who reads neither nothing at all."""
    grants.admin = {CODE_NS} if admin else set()
    if not viewer:
        grants.unread.add(CODE_NS)
    hits = [("n", "mine", "path", ""), ("other", "ben-run", "path", "")]
    contested = [{"repo_id": REPO_ID, "k": "a.py", "hits": hits}]
    ch = _install(
        monkeypatch,
        [_state("mine")],
        first=[
            ("uniqExact(path) AS n", _counts),
            ("HAVING uniqExact", _contested(contested)),
            ("WHERE {live:UInt32} = 0", [_theirs()]),
        ],
    )
    (run,) = (await _active(with_intents=True)).runs
    assert run.intents is not None
    assert current_budget_shape() == "intents"
    overlaps = [o.model_dump() for o in run.intents.overlaps]
    if shown is None:
        assert overlaps == []
    elif shown == "hidden":
        assert overlaps == [
            {
                "kind": "same_path",
                "direction": "",
                "path": "a.py",
                "symbol": "",
                "hidden": True,
                "presence_only": False,
            }
        ]
    else:
        (o,) = overlaps
        assert (o["presence_only"], o["run_id"], o["actor"]) == (True, "ben-run", BEN)
        assert "summary" not in o
    paths_sql, symbols_sql = (
        s.sql for s in sorted(ch.statements("HAVING uniqExact"), key=lambda s: "path" not in s.sql)
    )
    assert "presence = 'on'" in paths_sql and "GROUP BY repo_id, symbol" in symbols_sql
    for statement in ch.statements("HAVING uniqExact"):
        assert set(statement.params) == {"org", "repo_ids", "nss", "live_s"}


def _both_axes(paths: list[dict[str, Any]], symbols: list[dict[str, Any]]) -> Any:
    """The contested statements: `paths` for the path axis, `symbols` for the symbols."""

    def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return paths if "GROUP BY repo_id, path" in sql else symbols

    return answer


@pytest.mark.asyncio
@pytest.mark.parametrize("reads_code", [True, False])
async def test_a_row_only_the_code_index_writes_counts_only_for_its_readers(
    monkeypatch: pytest.MonkeyPatch, grants: _Grants, reads_code: bool
) -> None:
    """Two's radius row on a.py (a.py calls `pkg.f`, which Two changes) and its symbol row
    for `pkg.g` at its definition file come only from a read of the code index. Ana's
    run changes a.py and `pkg.g`: she is answered both overlaps while she reads the
    repository's code namespace, and neither while she does not, though she reads Two's
    namespace: either would show that the repository is indexed."""
    if not reads_code:
        grants.unread.add(CODE_NS)
    paths = [
        {
            "repo_id": REPO_ID,
            "k": "a.py",
            "hits": [("n", "mine", "path", ""), ("n", "two", "radius", "pkg.f")],
        }
    ]
    symbols = [
        {
            "repo_id": REPO_ID,
            "k": "pkg.g",
            "hits": [("n", "mine", "symbol", ""), ("n", "two", "symbol", "src/g.py")],
        }
    ]
    _install(
        monkeypatch,
        [_state("mine"), _state("two", actor=BEN)],
        first=[
            ("uniqExact(path) AS n", _counts),
            ("HAVING uniqExact", _both_axes(paths, symbols)),
        ],
    )
    by_id = {r.run_id: r for r in (await _active(with_intents=True)).runs}
    mine = by_id["mine"].intents
    assert mine is not None
    found = {(o.kind, o.direction, o.path, o.symbol, o.run_id) for o in mine.overlaps}
    if reads_code:
        assert found == {
            ("radius", "calls", "a.py", "pkg.f", "two"),
            ("same_symbol", "", "src/g.py", "pkg.g", "two"),
        }
    else:
        assert found == set()


@pytest.mark.asyncio
async def test_a_cut_contested_read_answers_truncated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(intent_store, "CONTESTED_ROWS", 1)
    hits = [("n", "mine", "path", ""), ("n", "two", "path", "")]
    contested = [{"repo_id": REPO_ID, "k": "a.py", "hits": hits}]
    ch = _install(
        monkeypatch,
        [_state("mine"), _state("two", actor=BEN)],
        first=[("uniqExact(path) AS n", _counts), ("HAVING uniqExact", _contested(contested))],
    )
    out = await _active(with_intents=True)
    assert out.truncated
    assert any(d.startswith("run_active: contested_paths_cut") for d in degradations.current())
    by_id = {r.run_id: r for r in out.runs}
    assert by_id["mine"].intents is not None
    (overlap,) = by_id["mine"].intents.overlaps
    assert (overlap.run_id, overlap.presence_only, overlap.hidden) == ("two", False, False)
    assert all("LIMIT 1\n" in s.sql for s in ch.statements("HAVING uniqExact"))
