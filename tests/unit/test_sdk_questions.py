"""The Python SDK's questions client over a recording transport: what `ask` sends, how
`wait` polls (the inbox the last answer named, up to 30 s a call, until the question
closes or the time runs out), `get`, `answer` and `dismiss` with the question's own
namespace, `list` from one count of the open-question inboxes, and the fallbacks for a
server a release behind. The pure helpers (`default_inbox`, `status_of`) are checked
against the server's in test_question_status_parity.py."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import loom.questions as questions_module
import pytest
from loom.errors import NotAppliedError, NotFound
from loom.questions import MAX_WAIT_SECONDS, Question, QuestionsClient, view_of
from loom.tasks import TasksClient

OPTIONS = [{"id": "a", "label": "Pin", "why": "drift"}, {"id": "b", "label": "Float"}]


class _Transport:
    def __init__(self, answer: Callable[[str, dict[str, Any]], dict[str, Any]]) -> None:
        self.answer = answer
        self.calls: list[tuple[str, dict[str, Any], float | None]] = []

    async def post(
        self, op_path: str, payload: dict[str, Any], *, timeout_s: float | None = None, **_: Any
    ) -> dict[str, Any]:
        self.calls.append((op_path, dict(payload), timeout_s))
        return self.answer(op_path, payload)


class _Agent:
    org, namespace, agent = "o", "team", "claude-code"

    def __init__(self, answer: Callable[[str, dict[str, Any]], dict[str, Any]]) -> None:
        self.transport = _Transport(answer)
        self.tasks = TasksClient(self)  # type: ignore[arg-type]
        self.questions = QuestionsClient(self)  # type: ignore[arg-type]


def _asked(status: str = "open", **over: Any) -> dict[str, Any]:
    return {
        "question_id": "q1",
        "inbox": "questions-team",
        "run_id": "run-1",
        "addressed_to": "",
        "status": status,
        "answer": None,
        "precedents": [],
        "run_ended": False,
        "next": "",
        **over,
    }


async def test_ask_sends_the_question_and_only_the_options_given() -> None:
    agent = _Agent(lambda op, body: _asked())
    q = await agent.questions.ask("Which image?", OPTIONS, "a", run_id="run-1")
    ((op, body, timeout),) = agent.transport.calls
    assert op == "/v1/question.ask" and timeout is None
    assert body == {
        "org": "o",
        "namespace": "team",
        "agent": "claude-code",
        "run_id": "run-1",
        "question": "Which image?",
        "options": OPTIONS,
        "recommended": "a",
    }
    assert isinstance(q, Question) and q.is_open and q.inbox == "questions-team"

    deadline = datetime(2026, 6, 1, tzinfo=UTC)
    await agent.questions.ask(
        "Which image?",
        OPTIONS,
        "a",
        run_id="run-1",
        to="questions-ops",
        deadline=deadline,
        wait_seconds=90,
        force=True,
    )
    _, body, timeout = agent.transport.calls[1]
    assert body["to"] == "questions-ops" and body["deadline"] == deadline.isoformat()
    assert body["wait_seconds"] == MAX_WAIT_SECONDS and body["force"] is True
    assert timeout == MAX_WAIT_SECONDS + 15


async def test_wait_polls_with_the_inbox_until_the_question_closes() -> None:
    answers = iter(
        [
            _asked(inbox="questions-team"),
            _asked("answered", answer={"choice": "a", "label": "Pin"}),
        ]
    )
    agent = _Agent(lambda op, body: next(answers))
    q = await agent.questions.wait("q1", inbox="questions-team")
    assert (q.status, q.label, q.is_open) == ("answered", "Pin", False)
    polls = [body for _, body, _ in agent.transport.calls]
    assert [(p["question_id"], p["to"], p["wait_seconds"]) for p in polls] == [
        ("q1", "questions-team", MAX_WAIT_SECONDS),
        ("q1", "questions-team", MAX_WAIT_SECONDS),
    ]
    assert all("question" not in p for p in polls)


async def test_wait_returns_an_expired_question_and_a_zero_timeout_reads_once() -> None:
    agent = _Agent(lambda op, body: _asked("expired"))
    q = await agent.questions.wait("q1")
    assert q.status == "expired" and q.is_open and len(agent.transport.calls) == 1
    agent = _Agent(lambda op, body: _asked())
    q = await agent.questions.wait("q1", timeout_s=0)
    ((_, body, timeout),) = agent.transport.calls
    assert q.status == "open" and "wait_seconds" not in body and timeout is None


async def test_a_tail_under_a_second_waits_once(monkeypatch: pytest.MonkeyPatch) -> None:
    # The server holds each poll for its wait; an answer with no wait takes 10 ms.
    clock = [0.0]

    def answer(op: str, body: dict[str, Any]) -> dict[str, Any]:
        clock[0] += body.get("wait_seconds") or 0.01
        return _asked()

    monkeypatch.setattr(questions_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    agent = _Agent(answer)
    q = await agent.questions.wait("q1", timeout_s=30.5)
    waits = [body.get("wait_seconds") for _, body, _ in agent.transport.calls]
    assert q.is_open and waits == [MAX_WAIT_SECONDS, 1]


async def test_get_answers_none_for_a_question_it_cannot_read() -> None:
    def missing(op: str, body: dict[str, Any]) -> dict[str, Any]:
        raise NotFound("No question you can read has this id")

    assert await _Agent(missing).questions.get("q1") is None


async def test_answer_and_dismiss_use_the_questions_own_namespace() -> None:
    def answer(op: str, body: dict[str, Any]) -> dict[str, Any]:
        if op == "/v1/task.get":
            return {"found": True, "task": {"task_id": "q1", "namespace": "ops"}}
        if op == "/v1/question.ask":
            return _asked("dismissed")
        return {"status": "answered"}

    agent = _Agent(answer)
    await agent.questions.answer("q1", "other", text="use a mirror")
    _, read, _ = agent.transport.calls[0]
    op, body, _ = agent.transport.calls[1]
    assert read["task_id"] == "q1"
    assert op == "/v1/question.answer" and body["namespace"] == "ops"
    assert (body["choice"], body["text"]) == ("other", "use a mirror") and "note" not in body
    agent.transport.calls.clear()
    await agent.questions.dismiss("q1", namespace="team", reason="moot")
    ((op, body, _),) = agent.transport.calls
    assert op == "/v1/task.cancel" and body["task_id"] == "q1" and body["reason"] == "moot"
    q = Question("q1", "questions-team", "run-1", "", "open", None, [], False, "", agent.questions)
    agent.transport.calls.clear()
    await q.dismiss()
    assert q.status == "dismissed"
    assert [op for op, _, _ in agent.transport.calls] == [
        "/v1/task.get",
        "/v1/task.cancel",
        "/v1/question.ask",
    ]


def _task(task_id: str, asked_at: str, addressed_to: str = "") -> dict[str, Any]:
    return {
        "task_id": task_id,
        "inbox": "questions-team",
        "namespace": "team",
        "status": "blocked",
        "created_at": asked_at,
        "q_addressed_to": addressed_to,
        "brief": {"question": "Which?", "options": OPTIONS, "recommended": "a", "run_id": "r"},
        "outcome": {},
    }


async def test_list_reads_the_inboxes_one_count_names() -> None:
    def answer(op: str, body: dict[str, Any]) -> dict[str, Any]:
        if op == "/v1/task.counts":
            return {
                "counts": [],
                "questions": [
                    {"namespace": "team", "inbox": "questions-team", "for_me": True, "n": 2},
                    {"namespace": "ops", "inbox": "questions-ops", "for_me": True, "n": 1},
                ],
                "question_namespaces_read": ["team", "ops"],
            }
        if body["inbox"] == "questions-ops":
            raise NotFound("inbox 'questions-ops' is not registered")
        return {"tasks": [_task("t2", "2026-06-02"), _task("t1", "2026-06-01")]}

    agent = _Agent(answer)
    out = await agent.questions.list(namespaces=["team", "ops", "team"])
    counted = agent.transport.calls[0][1]
    assert counted["question_namespaces"] == ["team", "ops"]
    listed = [body for op, body, _ in agent.transport.calls if op == "/v1/task.list"]
    assert {b["inbox"] for b in listed} == {"questions-team", "questions-ops"}
    assert all(b["for_me"] is True and b["kinds"] == ["question"] for b in listed)
    assert [q["question_id"] for q in out["questions"]] == ["t1", "t2"]
    assert (out["inboxes_read"], out["unreadable"]) == (["questions-team"], ["questions-ops"])
    assert out["namespaces_read"] == ["team", "ops"] and out["for_me_applied"] is True


async def test_list_against_a_server_a_release_behind_says_what_it_could_not_do() -> None:
    def answer(op: str, body: dict[str, Any]) -> dict[str, Any]:
        if "question_namespaces" in body or body.get("for_me"):
            raise NotAppliedError("not applied")
        return {"tasks": [_task("t1", "2026-06-01", addressed_to="human:sam@loom.test")]}

    agent = _Agent(answer)
    out = await agent.questions.list()
    assert out["inboxes_read"] == ["questions-team"] and out["for_me_applied"] is False
    assert out["questions"][0]["for_whom"] == "human:sam@loom.test"
    out = await agent.questions.list(all=True)
    assert out["for_me_applied"] is True


def test_a_task_row_reads_as_a_question() -> None:
    row = {
        **_task("t1", "2026-06-01"),
        "status": "done",
        "outcome": {"choice": "b", "answered_via": "dashboard", "decision_key": "decision:k"},
    }
    view = view_of(row)
    assert view["status"] == "answered" and view["for_whom"] == "anyone"
    assert view["answer"]["label"] == "Float" and view["answer"]["decision_key"] == "decision:k"
    assert view_of({**row, "status": "cancelled"})["answer"] is None


@pytest.mark.parametrize("status", ["open", "expired"])
def test_an_open_or_expired_question_is_open(status: str) -> None:
    q = Question("q1", "i", "r", "", status, None, [], False, "", None)  # type: ignore[arg-type]
    assert q.is_open and q.label == ""


async def test_a_run_scopes_question_is_bound_to_it_and_reports_its_close() -> None:
    from loom import Agent

    calls: list[tuple[str, dict[str, Any]]] = []
    polls = iter([_asked(), _asked("answered", answer={"choice": "a", "label": "Pin"})])

    async def post_once(
        op_path: str, payload: dict[str, Any], headers: dict[str, str], timeout_s: Any = None
    ) -> dict[str, Any]:
        calls.append((op_path, dict(payload)))
        if op_path == "/v1/run.begin":
            return {"run_id": "run-1", "status": "active"}
        if op_path == "/v1/question.ask":
            return next(polls)
        return {}

    agent = Agent(org="o", namespace="team", agent="ag", api_key="x", auto_run=False)
    agent.transport._post_once = post_once  # type: ignore[assignment,method-assign]
    async with agent.run_scope(goal="migrate") as run:
        q = await run.ask("Which image?", OPTIONS, "a")
        assert q._scope is run and q.run_id == "run-1"
        await q.wait()
    asked = [body for op, body in calls if op == "/v1/question.ask"]
    assert asked[0]["run_id"] == "run-1" and "_scope" not in asked[0]
    reported = [body.get("last_action") for op, body in calls if op == "/v1/run.progress"]
    assert "asked a question" in reported and "question answered" in reported
