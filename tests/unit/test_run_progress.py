"""`run.progress`: the run a report names, who may report a run's live state, what a
report stores, the row a run begun before live state gets, the task inbox a report
records, the checks a report stores and the limit on them, the rate-limit bucket
reports draw, and what `run.get`'s state reads a run as waiting on."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

from server.core.ch import sequential_reads_active
from server.core.errors import NotFoundError, RunChecksLimitError
from server.core.ratelimit import DEFAULT_LIMITS, DEFAULT_ORG_LIMITS, Limit, Limiter, op_class_for
from server.memory.app import blacklist_guard
from server.settings import settings
from server.tasks.api.models_run import CheckIn, RunBeginInput, RunGetInput, RunProgressInput
from server.tasks.app import run_progress
from server.tasks.domain.run_states import RUN_CHECKS_MAX, derived_check_id
from tests.unit.ch_fake import RecordingCH, server_error

ANA, BEN = "human:ana@x.io", "human:ben@x.io"
START = datetime(2030, 1, 1, 9, 0, 0)
READABLE_TASK = str(uuid.uuid4())
HIDDEN_TASK = str(uuid.uuid4())
MISSING_TASK = str(uuid.uuid4())
TASKS = {
    READABLE_TASK: {"org": "o", "task_id": READABLE_TASK, "namespace": "n", "inbox": "triage"},
    HIDDEN_TASK: {"org": "o", "task_id": HIDDEN_TASK, "namespace": "secret", "inbox": "hush"},
}


@pytest.fixture(autouse=True)
def _caller(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ana reports, no blacklist pattern matches, and she reads namespace `n` alone."""
    monkeypatch.setattr(run_progress, "label_actor", lambda: ANA)
    monkeypatch.setattr(run_progress, "source_class_for", lambda **kw: kw["default"])

    async def spellings(org: str) -> list[str]:
        return [ANA, "human:ana"]

    async def no_match(**kw: Any) -> None:
        return None

    async def readable(task: dict[str, Any]) -> bool:
        return task["namespace"] == "n"

    monkeypatch.setattr(run_progress, "own_actor_spellings", spellings)
    monkeypatch.setattr(blacklist_guard, "find_match", no_match)
    monkeypatch.setattr(run_progress, "_readable", readable)


def _ledger(status: str = "active", **over: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": "claude",
        "user_id": "-",
        "session_id": "s1",
        "run_id": "r1",
        "status": status,
        "environment": "claude-code",
        "started_at": START,
        "metadata": "{}",
        **over,
    }


def _state(**over: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": "claude",
        "user_id": "-",
        "session_id": "s1",
        "run_id": "r1",
        "actor": ANA,
        "source_class": "observed",
        "client": "claude-code",
        "repo_id": "",
        "repo_name": "",
        "task_id": "",
        "task_inbox": "",
        "status": "active",
        "presence": "on",
        "turn_open": True,
        "waiting": "",
        "signal_seq": 0,
        "live_signal_at": START,
        "last_activity_at": START,
        "doing": "",
        "last_action": "",
        "started_at": START,
        "version": 10,
        **over,
    }


class _CH(RecordingCH):
    """Records whether each point read was sequentially consistent."""

    consistent: list[tuple[str, bool]]


def _install(
    monkeypatch: pytest.MonkeyPatch,
    *,
    ledger: dict[str, Any] | None,
    state: dict[str, Any] | None,
    held: tuple[int, int] = (0, 0),
) -> _CH:
    """`held`: the check ids the run holds, and how many of a report's it holds."""
    ch = _CH()
    ch.consistent = []

    def answer(table: str, row: dict[str, Any] | None) -> Any:
        def rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            ch.consistent.append((table, sequential_reads_active()))
            return [row] if row else []

        return rows

    ch.on("FROM loom.agent_runs FINAL", answer("agent_runs", ledger))
    ch.on("FROM loom.run_state FINAL", answer("run_state", state))
    ch.on("FROM loom.run_checks", answer("run_checks", {"n": held[0], "present": held[1]}))
    ch.on(
        "FROM loom.tasks FINAL",
        lambda sql, params: [TASKS[params["tid"]]] if params["tid"] in TASKS else [],
    )
    ch.install(monkeypatch, "server.tasks.app.run_progress", "server.tasks.app.run_resolve")
    return ch


async def _report(**fields: Any) -> Any:
    return await run_progress.handle_run_progress(
        RunProgressInput(org="o", namespace="n", run_id="r1", **fields)
    )


@pytest.mark.parametrize("run_id", ["-", " - ", "  "])
def test_a_report_names_its_run(run_id: str) -> None:
    """`-` is the identity sentinel, not a run: a report never falls back to the run an
    X-Loom-Run-Id header claims."""
    with pytest.raises(ValidationError, match="run_id names no run"):
        RunProgressInput(org="o", namespace="n", run_id=run_id, doing="x")


@pytest.mark.asyncio
@pytest.mark.parametrize("run_id", ["mcp-" + "0" * 40, "cur-0123456789"])
async def test_the_servers_own_runs_answer_as_missing_before_any_read(
    monkeypatch: pytest.MonkeyPatch, run_id: str
) -> None:
    """An MCP session's run and a curator's have no live state: neither the run row nor
    the state row is read."""
    ch = _install(monkeypatch, ledger=_ledger(run_id=run_id), state=_state(run_id=run_id))
    with pytest.raises(NotFoundError, match="No run you can read has this id"):
        await run_progress.handle_run_progress(
            RunProgressInput(org="o", namespace="n", run_id=run_id, doing="x")
        )
    assert ch.statements() == [] and ch.inserted("run_state") == []


@pytest.mark.asyncio
@pytest.mark.parametrize("run_id", ["mcp-" + "0" * 40, "cur-0123456789", "curq-0123456789"])
async def test_the_servers_own_runs_get_no_live_state_row(
    monkeypatch: pytest.MonkeyPatch, run_id: str
) -> None:
    """Neither a begin nor a close of an MCP session's run or a curator's writes live
    state, which is why `run.active` lists none of them without filtering their ids."""
    ch = _install(monkeypatch, ledger=_ledger(run_id=run_id), state=_state(run_id=run_id))
    begin = RunBeginInput(org="o", namespace="n", agent="claude", run_id=run_id, goal="x")
    ledger = _ledger(run_id=run_id)
    await run_progress.write_begin_state(ch, begin, ledger, ledger)
    await run_progress.write_close_state(ch, ledger, "completed")
    assert ch.statements() == [] and ch.inserted("run_state") == []


@pytest.mark.asyncio
async def test_a_run_out_of_reach_answers_as_missing_after_both_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The run row and the state row are read together; the missing run is the answer
    even when the state read fails too, and that failure is retrieved, not left behind."""

    failed: list[str] = []

    def down(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        failed.append(params["rid"])
        raise server_error("Table loom.run_state does not exist", code=60)

    ch = RecordingCH().on("FROM loom.agent_runs FINAL", []).on("FROM loom.run_state FINAL", down)
    ch.install(monkeypatch, "server.tasks.app.run_progress", "server.tasks.app.run_resolve")
    with pytest.raises(NotFoundError):
        await _report(doing="x")
    assert failed == ["r1"] and ch.inserted("run_state") == []


@pytest.mark.asyncio
async def test_the_owners_report_is_stored_one_version_above(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    out = await _report(doing="editing billing", turn_open=False, signal_seq=5, head_sha="ABC")
    assert out.state_recorded and out.skipped == []
    (row,) = ch.inserted("run_state")
    assert (row["doing"], row["turn_open"], row["head_sha"]) == ("editing billing", False, "abc")
    assert (row["version"], row["status"], row["actor"]) == (11, "active", ANA)
    assert out.live_signal_at == "2030-01-01T09:00:00.000Z"
    assert ch.consistent == [("agent_runs", True), ("run_state", True)], (
        "the version base is read with sequential consistency"
    )


@pytest.mark.asyncio
async def test_an_alias_of_the_owner_reports(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state(actor="human:ana"))
    assert (await _report(doing="x")).state_recorded
    assert len(ch.inserted("run_state")) == 1


@pytest.mark.asyncio
async def test_another_persons_report_is_skipped_with_its_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state(actor=BEN))
    out = await _report(doing="x", turn_open=False)
    assert not out.state_recorded
    assert out.skipped == ["doing: not the run's person", "turn_open: not the run's person"]
    assert ch.inserted("run_state") == []


@pytest.mark.asyncio
async def test_a_service_run_takes_any_writers_report(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state(actor="process:ci-bot"))
    assert (await _report(last_action="ran pytest")).state_recorded
    assert ch.inserted("run_state")[0]["actor"] == "process:ci-bot"


@pytest.mark.asyncio
async def test_a_closed_run_keeps_its_state(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _install(monkeypatch, ledger=_ledger("completed"), state=_state(status="completed"))
    out = await _report(doing="x")
    assert not out.state_recorded and out.skipped == ["doing: run is completed"]
    assert ch.inserted("run_state") == []


@pytest.mark.asyncio
async def test_a_report_with_no_state_field_writes_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    out = await _report()
    assert not out.state_recorded and out.skipped == []
    assert ch.inserted("run_state") == []


@pytest.mark.asyncio
async def test_a_run_begun_before_live_state_gets_a_row_from_its_report(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An older build's run: no state row. The report seeds one, presence off, owned by the
    first writer, at version 1: the run row read carries no version, and any begin or close
    takes the clock."""
    ch = _install(monkeypatch, ledger=_ledger(), state=None)
    out = await _report(turn_open=True, signal_seq=1_000)
    assert out.state_recorded
    (row,) = ch.inserted("run_state")
    assert (row["presence"], row["actor"], row["client"]) == ("off", ANA, "claude-code")
    assert (row["version"], row["turn_open"], row["signal_seq"]) == (1, True, 1_000)
    assert (row["session_id"], row["agent"], row["started_at"]) == ("s1", "claude", START)
    assert row["live_signal_at"] is not None


@pytest.mark.asyncio
async def test_the_repository_is_taken_only_while_the_run_has_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state(repo_id="e1dcaa3496"))
    out = await _report(repo="github.com/other/repo", branch="fix")
    assert out.skipped == ["repo: run already has a repository"]
    (row,) = ch.inserted("run_state")
    assert (row["repo_id"], row["branch"]) == ("e1dcaa3496", "fix")

    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    await _report(repo="github.com/acme/api")
    (row,) = ch.inserted("run_state")
    assert (row["repo_id"], row["repo_name"]) == ("e1dcaa3496", "acme/api")


@pytest.mark.asyncio
async def test_a_blacklisted_text_is_stored_empty_and_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def match(*, org: str, namespace: str, value: str) -> Any:
        if "codename" not in value:
            return None
        return blacklist_guard.BlacklistPattern(
            "p", org, namespace, "codename", "substring", "namespace", ""
        )

    async def counted(pattern_id: str) -> None:
        return None

    monkeypatch.setattr(blacklist_guard, "find_match", match)
    monkeypatch.setattr(blacklist_guard, "note_hit", counted)
    ch = _install(monkeypatch, ledger=_ledger(), state=_state(doing="before"))
    out = await _report(doing="working on codename", last_action="ran pytest")
    assert out.skipped == ["doing: blacklisted"]
    (row,) = ch.inserted("run_state")
    assert (row["doing"], row["last_action"]) == ("", "ran pytest")


@pytest.mark.asyncio
async def test_a_reported_name_is_cleaned_and_never_blacklisted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A branch or a task id loses its control characters and credential-shaped spans; the
    blacklist, which empties a text, never empties a name."""

    async def match_all(**kw: Any) -> Any:
        return blacklist_guard.BlacklistPattern("p", "o", "n", "x", "substring", "namespace", "")

    monkeypatch.setattr(blacklist_guard, "find_match", match_all)
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    out = await _report(branch="fix/\x1b[31mci", task_id="JIRA-\x0712")
    assert out.skipped == []
    (row,) = ch.inserted("run_state")
    assert (row["branch"], row["task_id"]) == ("fix/[31mci", "JIRA-12")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("task_id", "inbox"),
    [
        (READABLE_TASK, "triage"),
        (HIDDEN_TASK, ""),
        (MISSING_TASK, ""),
        ("JIRA-12", ""),
    ],
    ids=["readable", "unreadable namespace", "missing", "not a Loom task"],
)
async def test_a_new_task_records_its_inbox_when_the_caller_reads_it(
    monkeypatch: pytest.MonkeyPatch, task_id: str, inbox: str
) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    await _report(task_id=task_id)
    (row,) = ch.inserted("run_state")
    assert (row["task_id"], row["task_inbox"]) == (task_id, inbox)


@pytest.mark.asyncio
async def test_an_unchanged_task_reads_no_task(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _install(
        monkeypatch, ledger=_ledger(), state=_state(task_id=READABLE_TASK, task_inbox="triage")
    )
    await _report(task_id=READABLE_TASK, doing="x")
    assert ch.statements("FROM loom.tasks") == []
    assert ch.inserted("run_state")[0]["task_inbox"] == "triage"


@pytest.mark.asyncio
async def test_a_failed_task_read_stores_no_inbox(monkeypatch: pytest.MonkeyPatch) -> None:
    async def down(org: str, task_id: str, **kw: Any) -> Any:
        raise RuntimeError("tasks unreadable")

    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    monkeypatch.setattr(run_progress.task_repo, "fetch_task", down)
    await _report(task_id=READABLE_TASK)
    assert ch.inserted("run_state")[0]["task_inbox"] == ""


async def _no_decisions(*args: Any, **kw: Any) -> dict[str, Any]:
    return {}


@pytest.mark.parametrize(("idle_s", "state"), [(600, "stuck"), (3600, "working"), (0, "working")])
async def test_run_get_reads_the_idle_setting_for_an_open_turn(
    monkeypatch: pytest.MonkeyPatch, idle_s: int, state: str
) -> None:
    """An open turn with no activity for `run_stuck_idle_seconds` reads stuck, idle; 0
    never marks one stuck."""
    monkeypatch.setattr(run_progress, "naive_utc_now_ms", lambda: START + timedelta(minutes=30))
    monkeypatch.setattr(settings, "run_stuck_idle_seconds", idle_s)
    monkeypatch.setattr(run_progress, "decisions_for_runs", _no_decisions)
    ch = RecordingCH().on("FROM loom.run_state FINAL", [_state()]).on("FROM loom.tasks", [])
    story = await run_progress.run_story(
        ch, _ledger(), RunGetInput(org="o", namespace="n", run_id="r1")
    )
    view = story["state"]
    assert view is not None and story["own"]
    assert (view.state, view.reason) == ((state, "idle") if state == "stuck" else (state, ""))


def _asked_in(namespace: str, *, ago_min: int, run_ns: str = "n") -> dict[str, Any]:
    """The open-counts row of one open question of run `run_ns`/r1 in `namespace`."""
    return {
        "run_ns": run_ns,
        "rid": "r1",
        "namespace": namespace,
        "n": 1,
        "oldest": START - timedelta(minutes=ago_min),
        "oldest_q": (str(uuid.uuid4()), f"questions-{namespace}"),
    }


async def _state_of_run(
    monkeypatch: pytest.MonkeyPatch,
    ledger: dict[str, Any],
    stored: list[dict[str, Any]],
    *,
    questions: list[dict[str, Any]],
    tasks: list[dict[str, Any]],
) -> tuple[Any, RecordingCH]:
    monkeypatch.setattr(run_progress, "naive_utc_now_ms", lambda: START + timedelta(minutes=5))
    monkeypatch.setattr(run_progress, "decisions_for_runs", _no_decisions)
    ch = (
        RecordingCH(strict=False)
        .on("FROM loom.run_state FINAL", stored)
        .on("q_run_id IN", questions)
        .on("(inbox, task_id) IN", tasks)
        .install(monkeypatch)
    )
    story = await run_progress.run_story(
        ch, ledger, RunGetInput(org="o", namespace="n", run_id="r1")
    )
    return story["state"], ch


@pytest.mark.asyncio
async def test_run_get_counts_every_open_question_of_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run waits on a person since its oldest open question, one that waits in another
    namespace included; a question of a run of the same id in another namespace does not
    count."""
    questions = [
        _asked_in("n", ago_min=5),
        _asked_in("secret", ago_min=30),
        _asked_in("other", ago_min=90, run_ns="other"),
    ]
    view, ch = await _state_of_run(
        monkeypatch, _ledger(), [_state()], questions=questions, tasks=[]
    )
    assert (view.state, view.reason, view.state_since) == (
        "waiting_on_person",
        "question",
        "2030-01-01T08:30:00.000Z",
    )
    (read,) = ch.statements("q_run_id IN")
    assert read.params["run_ids"] == ["r1"]


@pytest.mark.asyncio
async def test_run_get_reads_the_task_its_state_names_by_inbox(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    blocked = {"inbox": "triage", "tid": READABLE_TASK, "updated_at": START}
    stored = _state(task_id=READABLE_TASK, task_inbox="triage")
    view, ch = await _state_of_run(monkeypatch, _ledger(), [stored], questions=[], tasks=[blocked])
    assert (view.state, view.reason, view.state_since) == (
        "waiting_on_person",
        "task_blocked",
        "2030-01-01T09:00:00.000Z",
    )
    (read,) = ch.statements("(inbox, task_id) IN")
    assert [tuple(p) for p in read.params["pairs"]] == [("triage", READABLE_TASK)]


@pytest.mark.asyncio
async def test_run_get_of_a_closed_run_reads_no_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    closed = _ledger("completed", completed_at=START)
    view, ch = await _state_of_run(
        monkeypatch,
        closed,
        [_state(task_id=READABLE_TASK, task_inbox="triage")],
        questions=[_asked_in("n", ago_min=5)],
        tasks=[],
    )
    assert (view.state, view.reason) == ("completed", "completed")
    assert ch.statements("q_run_id IN") == ch.statements("(inbox, task_id) IN") == []


@pytest.mark.asyncio
async def test_run_get_of_a_run_with_no_state_row_counts_its_questions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run begun by a build that predates live state has no row, and its questions still
    make it wait on a person."""
    view, _ = await _state_of_run(
        monkeypatch, _ledger(), [], questions=[_asked_in("n", ago_min=5)], tasks=[]
    )
    assert (view.state, view.reason) == ("waiting_on_person", "question")


@pytest.mark.asyncio
async def test_run_get_with_its_waits_unreadable_keeps_its_state_and_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed read of what the run waits on leaves its state computed without it, notes
    `waits_failed`, and keeps `own` and the intents."""
    from server.observability import degradations

    def down(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        raise RuntimeError("tasks unreadable")

    noted: list[tuple[str, str]] = []
    monkeypatch.setattr(degradations, "partial", lambda p, e, r="": noted.append((p, e)))
    monkeypatch.setattr(run_progress, "naive_utc_now_ms", lambda: START + timedelta(minutes=5))
    monkeypatch.setattr(run_progress, "decisions_for_runs", _no_decisions)
    intent = {"repo_id": "", "path": "src/a.py", "symbol": "", "source": "edited", "kind": "path"}
    ch = (
        RecordingCH(strict=False)
        .on("FROM loom.run_state FINAL", [_state()])
        .on("FROM loom.run_intents", [{**intent, "seen_first": START, "seen_last": START}])
        .on("q_run_id IN", down)
        .install(monkeypatch)
    )
    story = await run_progress.run_story(
        ch, _ledger(), RunGetInput(org="o", namespace="n", run_id="r1")
    )
    view = story["state"]
    assert view is not None and (view.state, view.reason) == ("working", "")
    assert story["own"] and [i.path for i in story["intents"]] == ["src/a.py"]
    assert ("run_get", "waits_failed") in noted and ("run_get", "state_failed") not in noted


def test_the_seed_starts_with_no_live_signal() -> None:
    row = run_progress._seed(_ledger(), START + timedelta(minutes=1))
    assert row["live_signal_at"] is None and row["turn_open"] is None
    assert row["version"] == 0


def test_reports_draw_their_own_rate_bucket() -> None:
    """50 reports a second for a namespace and 150 for an org; a burst of reports leaves
    the `default` bucket a run's begin and close draw from untouched."""
    assert op_class_for("run.progress") == "run.progress"
    assert DEFAULT_LIMITS["run.progress"] == Limit(capacity=100, rate=50)
    assert DEFAULT_ORG_LIMITS["run.progress"] == Limit(capacity=300, rate=150)
    assert op_class_for("run.begin") == op_class_for("run.complete") == "default"
    limiter = Limiter(clock=lambda: 0.0)
    admitted = sum(limiter.check("n", "run.progress", org="o").allowed for _ in range(150))
    assert admitted == 100
    assert limiter.check("n", "run.complete", org="o").allowed


def _check(name: str = "pytest", **over: Any) -> CheckIn:
    return CheckIn.model_validate({"name": name, "result": "pass", **over})


@pytest.mark.asyncio
async def test_checks_are_stored_with_the_runs_identity_and_the_writer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _install(monkeypatch, ledger=_ledger(user_id="u1"), state=_state())
    ran = datetime.now(UTC).replace(tzinfo=None, microsecond=0) - timedelta(minutes=3)
    out = await _report(
        checks=[
            _check(check_id="c1", result="fail", requirement="R1", source="ci", ran_at=ran),
            _check("ruff", source="hook", subagent="lint\x1b"),
        ]
    )
    assert out.checks_recorded == 2
    first, second = ch.inserted("run_checks")
    assert {k: first[k] for k in ("org", "namespace", "agent", "user_id", "session_id")} == {
        "org": "o",
        "namespace": "n",
        "agent": "claude",
        "user_id": "u1",
        "session_id": "s1",
    }
    assert (first["run_id"], first["check_id"], first["actor"]) == ("r1", "c1", ANA)
    assert (first["result"], first["requirement"], first["ran_at"]) == ("fail", "R1", ran)
    assert (first["source"], first["source_class"]) == ("ci", "external")
    assert (second["source"], second["source_class"], second["subagent"]) == (
        "hook",
        "observed",
        "lint",
    )
    assert len(second["check_id"]) == 32, "a check sent with no id gets one derived"
    (counted,) = ch.statements("FROM loom.run_checks")
    assert sorted(counted.params["ids"]) == sorted(["c1", second["check_id"]])


@pytest.mark.asyncio
async def test_a_check_past_the_runs_limit_stores_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The run holds its limit: the report's new id would be one past it, so neither the
    checks nor the report's live state are written."""
    ch = _install(monkeypatch, ledger=_ledger(), state=_state(), held=(RUN_CHECKS_MAX, 0))
    with pytest.raises(RunChecksLimitError) as raised:
        await _report(doing="x", checks=[_check(check_id="new")])
    assert raised.value.status_code == 409 and raised.value.code == "RUN_CHECKS_LIMIT"
    assert ch.inserted("run_checks") == [] and ch.inserted("run_state") == []


@pytest.mark.asyncio
async def test_the_limit_is_read_with_the_run_under_sequential_consistency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A check stored a moment ago on another replica counts against the limit."""
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    await _report(checks=[_check()])
    assert sorted(ch.consistent) == [
        ("agent_runs", True),
        ("run_checks", True),
        ("run_state", True),
    ]


def test_the_refusal_says_how_many_checks_the_run_holds() -> None:
    """A run short of its limit is not told it holds the limit: a smaller report fits."""
    err = RunChecksLimitError(RUN_CHECKS_MAX, RUN_CHECKS_MAX - 10)
    assert err.message == (
        f"this call's new check ids would take the run past {RUN_CHECKS_MAX}: it holds "
        f"{RUN_CHECKS_MAX - 10}, room for 10 more"
    )
    assert (err.extra["limit"], err.extra["held"]) == (RUN_CHECKS_MAX, RUN_CHECKS_MAX - 10)


@pytest.mark.asyncio
async def test_a_refused_report_checks_no_text_against_the_blacklist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The limit is judged on ids alone, so a refusal counts no blacklist hit for a text it
    never stores."""
    seen: list[str] = []

    async def match(*, org: str, namespace: str, value: str) -> None:
        seen.append(value)

    monkeypatch.setattr(blacklist_guard, "find_match", match)
    _install(monkeypatch, ledger=_ledger(), state=_state(), held=(RUN_CHECKS_MAX, 0))
    with pytest.raises(RunChecksLimitError):
        await _report(checks=[_check(command="pytest -q", summary="1 failed")])
    assert seen == []


@pytest.mark.asyncio
async def test_a_run_out_of_reach_answers_as_missing_before_its_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refusal by the limit would confirm the run exists: the missing run answers."""
    ch = _install(monkeypatch, ledger=None, state=None, held=(RUN_CHECKS_MAX, 0))
    with pytest.raises(NotFoundError):
        await _report(checks=[_check()])
    assert ("run_checks", True) in ch.consistent, "the limit was read beside the run"


@pytest.mark.asyncio
async def test_a_replay_at_the_limit_is_stored(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ids the run already holds take no room: a replay of them at the limit is stored."""
    ch = _install(monkeypatch, ledger=_ledger(), state=_state(), held=(RUN_CHECKS_MAX, 1))
    out = await _report(checks=[_check(check_id="held")])
    assert out.checks_recorded == 1 and len(ch.inserted("run_checks")) == 1


@pytest.mark.asyncio
async def test_a_check_sent_twice_in_one_report_is_stored_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    out = await _report(
        checks=[_check(check_id="c1", result="fail"), _check(check_id="c1", result="pass")]
    )
    (row,) = ch.inserted("run_checks")
    assert out.checks_recorded == 1 and row["result"] == "pass", "the last one sent stands"


@pytest.mark.asyncio
async def test_the_owners_checks_alone_move_the_runs_activity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A check is activity, not a live signal: the row moves one version up with its
    activity, and its live signal and state stay."""
    ch = _install(monkeypatch, ledger=_ledger(), state=_state(doing="editing"))
    out = await _report(checks=[_check()])
    assert out.state_recorded and out.live_signal_at == "2030-01-01T09:00:00.000Z"
    (row,) = ch.inserted("run_state")
    assert (row["version"], row["doing"], row["live_signal_at"]) == (11, "editing", START)
    now = datetime.now(UTC).replace(tzinfo=None)
    assert abs(row["last_activity_at"] - now) < timedelta(minutes=1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ledger", "state"),
    [
        (_ledger(), _state(actor=BEN)),
        (_ledger(), _state(actor="process:ci-bot")),
        (_ledger("completed"), _state(status="completed")),
        (_ledger(), None),
    ],
    ids=["another person's run", "a service run", "a closed run", "no state row"],
)
async def test_checks_from_anyone_else_are_stored_and_write_no_state(
    monkeypatch: pytest.MonkeyPatch, ledger: dict[str, Any], state: dict[str, Any] | None
) -> None:
    """A CI job reports on someone's run, or a run is closed: its checks are stored, and
    its live state is left as it is."""
    ch = _install(monkeypatch, ledger=ledger, state=state)
    out = await _report(checks=[_check(source="ci")])
    assert out.checks_recorded == 1 and not out.state_recorded and out.skipped == []
    assert ch.inserted("run_state") == []
    assert ch.inserted("run_checks")[0]["actor"] == ANA


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "offset",
    [timedelta(days=-40), timedelta(minutes=30)],
    ids=["older than 30 days", "in the future"],
)
async def test_a_ran_at_out_of_range_takes_the_receive_time(
    monkeypatch: pytest.MonkeyPatch, offset: timedelta
) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    now = datetime.now(UTC).replace(tzinfo=None)
    await _report(checks=[_check(ran_at=now + offset)])
    (row,) = ch.inserted("run_checks")
    assert abs(row["ran_at"] - now) < timedelta(minutes=1)
    assert row["recorded_at"] == row["ran_at"]


@pytest.mark.asyncio
async def test_a_secret_in_a_command_is_stored_masked(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    token = "ghp_" + "a" * 36
    await _report(checks=[_check(command=f"GH_TOKEN={token} pytest", summary=f"token {token}")])
    (row,) = ch.inserted("run_checks")
    assert token not in row["command"] and token not in row["summary"]
    assert row["command"].endswith(" pytest")


@pytest.mark.asyncio
async def test_a_blacklisted_check_text_is_stored_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    async def match(*, org: str, namespace: str, value: str) -> Any:
        if "codename" not in value:
            return None
        return blacklist_guard.BlacklistPattern(
            "p", org, namespace, "codename", "substring", "namespace", ""
        )

    async def counted(pattern_id: str) -> None:
        return None

    monkeypatch.setattr(blacklist_guard, "find_match", match)
    monkeypatch.setattr(blacklist_guard, "note_hit", counted)
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    out = await _report(
        checks=[_check("ruff"), _check(command="pytest tests/codename", summary="codename ok")]
    )
    ruff, pytest_row = ch.inserted("run_checks")
    assert (pytest_row["command"], pytest_row["summary"], pytest_row["name"]) == (
        "",
        "",
        "pytest",
    )
    assert out.checks_recorded == 2 and ruff["name"] == "ruff"
    assert out.skipped == ["checks[1].command: blacklisted", "checks[1].summary: blacklisted"]


@pytest.mark.asyncio
async def test_a_derived_id_hashes_the_cleaned_command_whatever_the_blacklist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The id of a check sent without one never hashes a credential span, and a resend
    after a blacklist pattern came to match its command keeps its id."""
    patterns: list[str] = []

    async def match(*, org: str, namespace: str, value: str) -> Any:
        if not any(p in value for p in patterns):
            return None
        return blacklist_guard.BlacklistPattern("p", org, namespace, "x", "substring", "", "")

    async def counted(pattern_id: str) -> None:
        return None

    monkeypatch.setattr(blacklist_guard, "find_match", match)
    monkeypatch.setattr(blacklist_guard, "note_hit", counted)
    ch = _install(monkeypatch, ledger=_ledger(), state=_state())
    ran = datetime.now(UTC).replace(tzinfo=None, microsecond=0) - timedelta(minutes=3)
    check = _check(command=f"GH_TOKEN=ghp_{'a' * 36} pytest", ran_at=ran)
    await _report(checks=[check])
    patterns.append("pytest")
    await _report(checks=[check])
    first, resent = ch.inserted("run_checks")
    assert (
        first["check_id"]
        == resent["check_id"]
        == derived_check_id("r1", "pytest", first["command"], ran)
    )
    assert "ghp_" not in first["command"] and resent["command"] == ""


def test_a_report_takes_at_most_50_checks_with_a_requirement_id() -> None:
    with pytest.raises(ValidationError, match="at most 50"):
        RunProgressInput(org="o", namespace="n", run_id="r1", checks=[_check()] * 51)
    with pytest.raises(ValidationError, match="requirement"):
        _check(requirement="R 1")


@pytest.mark.parametrize("check_id", ["build 4821", "c1\n", "c\x1b1", "café"])
def test_a_check_id_is_an_identifier(check_id: str) -> None:
    with pytest.raises(ValidationError, match="check_id"):
        _check(check_id=check_id)


@pytest.mark.parametrize(
    "check_id", ["build-4821/pytest:3.12", "build_4821", "toolu_01abc:0", "call_02exec:1"]
)
def test_a_check_id_takes_a_hosts_tool_call_id(check_id: str) -> None:
    assert _check(check_id=check_id).check_id == check_id


# ---------------------------------------------------------------- commits and PRs

COMMIT_A, COMMIT_B = "A" * 40, "b" * 40


def _links(ch: RecordingCH, monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
    """The run holds no link yet; the code plane's writes land on `ch`."""
    ch.on("FROM loom.code_run_links FINAL", [])
    return ch.install(monkeypatch, "server.code.app.run_links")


@pytest.mark.asyncio
async def test_commits_of_a_run_with_no_repository_are_named_in_skipped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _links(_install(monkeypatch, ledger=_ledger(), state=_state()), monkeypatch)
    parts: list[tuple[str, bool]] = []
    monkeypatch.setattr(
        run_progress.metrics,
        "record_run_progress",
        lambda *, part, accepted: parts.append((part, accepted)),
    )
    out = await _report(commits=[{"sha": COMMIT_A}], pr_number=12)
    assert out.commits_recorded == 0
    assert out.skipped == ["commits: run has no repository", "pr_number: run has no repository"]
    assert ch.inserted("code_run_links") == []
    assert parts == [("commit", False), ("pr", False)]


@pytest.mark.asyncio
async def test_a_reported_commit_copies_the_runs_person_whoever_reports_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A CI job's token reports Ana's run's commits: the links carry Ana, her client and
    her presence choice, as the run's live state holds them, so her erasure reaches them."""
    state = _state(repo_id="abc1234567", repo_name="acme/widgets", branch="feat/x")
    ch = _links(_install(monkeypatch, ledger=_ledger(), state=state), monkeypatch)
    monkeypatch.setattr(run_progress, "label_actor", lambda: BEN)
    parts: list[tuple[str, bool]] = []
    monkeypatch.setattr(
        run_progress.metrics,
        "record_run_progress",
        lambda *, part, accepted: parts.append((part, accepted)),
    )
    made = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=1)
    out = await _report(
        commits=[
            {"sha": COMMIT_A, "subject": "Add x", "committed_at": made.isoformat()},
            # A zero time reads as unknown: the resolver then reads when it was recorded.
            {"sha": COMMIT_B, "branch": "feat/y", "committed_at": "0001-01-01T00:00:00Z"},
        ]
    )
    assert out.commits_recorded == 2 and out.skipped == [] and not out.state_recorded
    assert parts == [("commit", True)]
    first, second = ch.inserted("code_run_links")
    assert (first["sha"], first["state"], first["branch"], first["subject"]) == (
        "a" * 40,
        "pending",
        "feat/x",
        "Add x",
    )
    assert (first["committed_at"], second["committed_at"]) == (made.replace(tzinfo=None), None)
    assert (first["actor"], first["client"], first["presence"]) == (ANA, "claude-code", "on")
    assert (first["repo_id"], first["repo_name"], first["session_id"]) == (
        "abc1234567",
        "acme/widgets",
        "s1",
    )
    assert second["branch"] == "feat/y"


@pytest.mark.asyncio
async def test_a_blacklisted_subject_is_stored_empty_and_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _state(repo_id="abc1234567")
    ch = _links(_install(monkeypatch, ledger=_ledger(), state=state), monkeypatch)

    async def match(**kw: Any) -> Any:
        return SimpleNamespace(pattern_id="p1") if "token" in kw["value"] else None

    async def noted(pattern_id: str) -> None:
        return None

    monkeypatch.setattr(blacklist_guard, "find_match", match)
    monkeypatch.setattr(blacklist_guard, "note_hit", noted)
    out = await _report(commits=[{"sha": COMMIT_B, "subject": "rotate the token"}])
    assert out.skipped == ["commits[0].subject: blacklisted"]
    (row,) = ch.inserted("code_run_links")
    assert row["subject"] == ""


@pytest.mark.asyncio
async def test_a_run_with_no_state_row_takes_the_reports_repository(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run begun before live state, reported on after it closed: no state row is
    written, and the links take the repository the report names, the caller as the
    person, the run row's client and presence off."""
    ch = _links(_install(monkeypatch, ledger=_ledger("completed"), state=None), monkeypatch)

    async def resolve(org: str, ref: str) -> Any:
        return SimpleNamespace(repo_id="abc1234567", name="acme/widgets")

    monkeypatch.setattr(run_progress.repo_ref, "resolve", resolve)
    out = await _report(repo="acme/widgets", commits=[{"sha": COMMIT_B, "branch": "fix/1"}])
    assert out.commits_recorded == 1 and not out.state_recorded
    (row,) = ch.inserted("code_run_links")
    assert (row["actor"], row["client"], row["presence"], row["branch"]) == (
        ANA,
        "claude-code",
        "off",
        "fix/1",
    )


@pytest.mark.asyncio
async def test_a_refused_state_write_still_gives_the_links_the_reports_repository(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A report on Ana's closed run, whose live state names no repository: its `repo` is
    refused as state but names the links' repository, and they keep Ana as the person
    and her branch."""
    state = _state(branch="feat/x", status="completed")
    ch = _links(_install(monkeypatch, ledger=_ledger("completed"), state=state), monkeypatch)
    monkeypatch.setattr(run_progress, "label_actor", lambda: BEN)

    async def resolve(org: str, ref: str) -> Any:
        return SimpleNamespace(repo_id="abc1234567", name="acme/widgets")

    monkeypatch.setattr(run_progress.repo_ref, "resolve", resolve)
    out = await _report(repo="acme/widgets", commits=[{"sha": COMMIT_B}])
    assert out.skipped == ["repo: run is completed"]
    assert out.commits_recorded == 1 and not out.state_recorded
    (row,) = ch.inserted("code_run_links")
    assert (row["repo_id"], row["repo_name"], row["actor"], row["branch"]) == (
        "abc1234567",
        "acme/widgets",
        ANA,
        "feat/x",
    )


def test_commits_and_a_pr_number_are_bounded_on_the_wire() -> None:
    with pytest.raises(ValidationError):
        RunProgressInput(org="o", namespace="n", run_id="r1", commits=[{"sha": "abc"}])
    with pytest.raises(ValidationError):
        RunProgressInput(org="o", namespace="n", run_id="r1", pr_number=0)
    with pytest.raises(ValidationError):
        RunProgressInput(org="o", namespace="n", run_id="r1", commits=[{"sha": COMMIT_B}] * 51)
    assert (
        RunProgressInput(
            org="o", namespace="n", run_id="r1", commits=[{"sha": "c" * 64}], pr_number=2**31 - 1
        ).pr_number
        == 2**31 - 1
    )
