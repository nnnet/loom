"""question.answer over an in-memory task store: who may answer, the questions it refuses,
how a choice resolves, the decision it records before the question closes, what the
question's outcome keeps (no answer text, no answerer), the decision version a served
answer reads, and how the answer came (`answer_via`)."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from fastapi import HTTPException

from server.core.errors import (
    NotFoundError,
    PreconditionFailedError,
    QuestionAnsweredError,
    QuestionDismissedError,
    ValidationError,
)
from server.memory.app import answer_provenance
from server.memory.app.answer_provenance import answer_via
from server.observability import consumer as consumer_ctx
from server.observability import invocation
from server.tasks.api.models_question import QuestionAnswerInput
from server.tasks.app import questions
from server.tasks.domain.questions import ANSWER_ACTOR, ANSWER_OUTCOME_KEYS
from tests.unit.test_questions_ask import (  # noqa: F401 — fixtures
    NS,
    OPTIONS,
    World,
    ask,
    fake,
    world,
)
from tests.unit.test_task_inbox import _caller


async def answer(question_id: str, choice: str, **over: Any) -> Any:
    body: dict[str, Any] = {
        **_caller(NS, "loom-ui"),
        "question_id": question_id,
        "choice": choice,
    }
    body.update(over)
    return await questions.handle_question_answer(QuestionAnswerInput(**body))


async def test_a_caller_who_does_not_write_the_namespace_finds_no_question(
    world: World,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked = await ask()

    async def reader_only(org: str, ns: str, *, write: bool, hides_answer: bool = True) -> bool:
        return not write

    monkeypatch.setattr(questions, "_in_scope", reader_only)
    with pytest.raises(NotFoundError) as refused:
        await answer(asked.question_id, "a")
    assert (refused.value.status_code, refused.value.message) == (404, questions.NO_QUESTION)
    assert world.recorded == []


async def test_an_unknown_id_and_a_task_of_another_kind_are_no_question(
    world: World,  # noqa: F811
) -> None:
    asked = await ask()
    world.fake.tasks[asked.question_id]["kind"] = "chore"
    for question_id in (asked.question_id, "00000000-0000-0000-0000-00000000dead", "q1"):
        with pytest.raises(NotFoundError) as refused:
            await answer(question_id, "a")
        assert (refused.value.status_code, refused.value.message) == (404, questions.NO_QUESTION)


async def test_an_answer_being_recorded_holds_off_another(
    world: World,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked = await ask()

    @asynccontextmanager
    async def busy(name: str, **_: Any) -> AsyncIterator[bool]:
        assert name == f"question.answer/{asked.question_id}"
        yield False

    monkeypatch.setattr(questions.leases, "holding", busy)
    with pytest.raises(PreconditionFailedError):
        await answer(asked.question_id, "a")
    assert world.recorded == []


async def test_a_closed_question_takes_no_answer(world: World) -> None:  # noqa: F811
    asked = await ask()
    first = await answer(asked.question_id, "a")
    with pytest.raises(QuestionAnsweredError) as answered:
        await answer(asked.question_id, "b")
    assert answered.value.status_code == 409
    assert answered.value.extra["decision_key"] == first.answer.decision_key
    other = await ask(question="Which cache?")
    world.fake.tasks[other.question_id]["status"] = "cancelled"
    with pytest.raises(QuestionDismissedError) as dismissed:
        await answer(other.question_id, "a")
    assert dismissed.value.status_code == 409
    assert len(world.recorded) == 1


async def test_a_choice_resolves_and_a_bad_one_is_a_422(world: World) -> None:  # noqa: F811
    asked = await ask()
    for choice, text in (("c", ""), ("other", " ")):
        with pytest.raises(ValidationError) as refused:
            await answer(asked.question_id, choice, text=text)
        assert refused.value.extra.get("field") == "choice"
    out = await answer(asked.question_id, "recommended")
    assert (out.answer.choice, out.answer.label) == ("a", "Pin by digest")


async def test_the_decision_lands_before_the_question_closes(
    world: World,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked = await ask()
    world.me = "human:sam@loom.test"
    insert = world.fake.insert_task_version

    async def recorded_insert(row: dict[str, Any]) -> None:
        world.calls.append(f"task:{row['status']}")
        await insert(row)

    world.fake.insert_task_version = recorded_insert  # type: ignore[method-assign]
    out = await answer(asked.question_id, "b", note="the mirror is slow")
    assert world.calls[-2:] == ["decision.record", "task:done"]
    ((decision, provenance),) = world.recorded
    assert decision.namespace == NS and decision.run_id == asked.run_id
    assert (decision.category, decision.scenario) == ("question", asked_question())
    assert decision.outcome == "Float on latest" and decision.stage == "decided"
    assert decision.alternatives == [f"{OPTIONS[0].label}: {OPTIONS[0].why}"]
    assert decision.reasoning == "the mirror is slow"
    assert (provenance.question_id, provenance.addressed_to) == (asked.question_id, "")
    assert provenance.answered_via == "http"
    row = world.fake.tasks[asked.question_id]
    assert (row["status"], row["blocked_on"]) == ("done", "")
    outcome = json.loads(row["outcome"])
    assert tuple(sorted(outcome)) == tuple(sorted(ANSWER_OUTCOME_KEYS))
    assert outcome["decision_record_id"] == out.answer.decision_record_id
    assert outcome["noted"] is True and "mirror" not in row["outcome"]
    (event,) = [e for e in world.fake.events if e["event"] == "done"]
    assert "mirror" not in event["patch"] + event["note"] + event["reason"]
    # The answerer is named in the decision alone, never on the task.
    assert provenance.decision_maker == decision.decision_maker == out.answer.answered_by
    assert event["actor"] == row["last_actor"] == ANSWER_ACTOR
    assert asked.question_id not in world.fake.leases.rows


def asked_question() -> str:
    return "Which runner image does the deploy job use?"


async def test_the_recommended_reason_stands_in_for_a_missing_note(
    world: World,  # noqa: F811
) -> None:
    asked = await ask()
    await answer(asked.question_id, "a")
    assert world.recorded[0][0].reasoning == "drift"
    other = await ask(question="Which cache?")
    await answer(other.question_id, "b")
    assert world.recorded[1][0].reasoning == "Chosen without a stated reason."


async def test_text_sent_with_an_option_is_named_and_stored_nowhere(
    world: World,  # noqa: F811
) -> None:
    asked = await ask()
    out = await answer(asked.question_id, "a", text="a stray remark")
    assert out.ignored_args == ["text"] and out.answer.text == ""
    (decision, _), row = world.recorded[0], world.fake.tasks[asked.question_id]
    assert "stray" not in decision.model_dump_json() and "stray" not in json.dumps(row, default=str)


async def test_an_other_answer_keeps_its_text_in_the_decision_alone(
    world: World,  # noqa: F811
) -> None:
    asked = await ask()
    out = await answer(asked.question_id, "other", text="use a mirror", note="faster")
    assert (out.answer.choice, out.answer.label, out.answer.text) == (
        "other",
        "use a mirror",
        "use a mirror",
    )
    assert world.recorded[0][0].outcome == "use a mirror"
    assert "mirror" not in json.dumps(world.fake.tasks[asked.question_id], default=str)
    polled = await ask(question_id=asked.question_id, to=asked.inbox)
    assert (polled.answer.label, polled.answer.text, polled.answer.note) == (
        "use a mirror",
        "use a mirror",
        "faster",
    )


async def test_a_blacklisted_answer_leaves_the_question_open(
    world: World,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked = await ask()

    async def refused(input: Any, *, provenance: Any) -> Any:
        raise HTTPException(422, {"code": "BLACKLISTED", "message": "no"})

    monkeypatch.setattr(questions, "handle_decision_record", refused)
    with pytest.raises(HTTPException) as blocked:
        await answer(asked.question_id, "other", text="the forbidden plan")
    assert blocked.value.detail["code"] == "BLACKLISTED"
    assert world.fake.tasks[asked.question_id]["status"] == "blocked"


async def test_a_served_answer_reads_the_version_its_answer_wrote(
    world: World,  # noqa: F811
) -> None:
    asked = await ask()
    world.me = "human:sam@loom.test"
    out = await answer(asked.question_id, "a", note="first")
    world.version_reads.clear()
    polled = await ask(question_id=asked.question_id, to=asked.inbox)
    assert world.version_reads == [(NS, [(out.answer.decision_key, out.answer.decision_record_id)])]
    assert polled.answer.note == "first"
    # A version gone (erased, or tombstoned) leaves what only it held empty.
    world.versions.clear()
    polled = await ask(question_id=asked.question_id, to=asked.inbox)
    answer_ = polled.answer
    assert (answer_.choice, answer_.label) == ("a", "Pin by digest")
    assert (answer_.text, answer_.note, answer_.answered_by) == ("", "", "")


@pytest.mark.parametrize(
    ("transport", "consumer", "ledger_run", "expected"),
    [
        ("mcp", "", "", "mcp"),
        ("mcp", "loom-cli", "", "mcp"),
        ("http", "loom-ui", "", "dashboard"),
        ("http", "loom-cli", "", "cli"),
        ("http", "loom-cli-agent", "", "agent_http"),
        ("http", "loom-ui", "run-1", "agent_http"),
        ("http", "", "", "http"),
    ],
)
def test_how_an_answer_came(
    monkeypatch: pytest.MonkeyPatch, transport: str, consumer: str, ledger_run: str, expected: str
) -> None:
    monkeypatch.setattr(invocation, "call_transport", lambda: transport)
    monkeypatch.setattr(answer_provenance, "current_consumer", lambda: consumer)
    monkeypatch.setattr(answer_provenance, "current_ledger_run", lambda: ledger_run)
    assert answer_via() == expected
    assert consumer_ctx.UI_CONSUMER == "loom-ui"
