"""The question task kind under the generic task ops: `task.create` posts none, and
`task.update`, `task.unblock`, `task.reopen` and `task.reassign` refuse one (its brief,
poster and inbox stay as question.ask wrote them, which the erasure predicate and the
served status read); `task.cancel` dismisses it; a request narrowed to one user or
session reads none."""

from __future__ import annotations

import json
from typing import Any

import pytest
from fastapi import HTTPException

from server.auth import context
from server.auth.jwt import AuthInfo
from server.operations.base import Role
from server.tasks.api import models_task as wire
from server.tasks.app import reads, transitions
from server.tasks.domain.questions import QUESTION_KIND
from tests.unit.test_task_inbox import (  # noqa: F401 — fixture
    ORG,
    FakeRepo,
    _caller,
    _post,
    _register,
    fake,
)

QUESTION_ONLY = "a question is answered with question.answer or dismissed with task.cancel"


async def _question(fake: FakeRepo, status: str = "blocked") -> str:  # noqa: F811
    """A question as question.ask posts one, in the inbox `private-bot`."""
    await _register(fake)
    task = (await _post(fake, **_caller("private", "private-bot"), from_subject="")).task
    brief = {
        "v": 1,
        "question": "Which image?",
        "options": [{"id": "a", "label": "x"}, {"id": "b", "label": "y"}],
        "recommended": "a",
        "run_id": "run-1",
        "run_namespace": "private",
        "addressed_to": "human:maya@loom.test",
    }
    fake.tasks[task.task_id].update(
        kind=QUESTION_KIND, status=status, blocked_on="human", brief=json.dumps(brief)
    )
    return str(task.task_id)


@pytest.fixture
def signed_out() -> Any:
    yield
    context.set_current_auth(None)


async def test_task_create_posts_no_question(fake: FakeRepo) -> None:  # noqa: F811
    await _register(fake)
    with pytest.raises(HTTPException) as refused:
        await _post(fake, kind=QUESTION_KIND)
    assert refused.value.status_code == 422
    assert "question.ask" in refused.value.detail["message"]
    assert fake.tasks == {}


async def test_a_question_is_not_edited_unblocked_reopened_or_moved(
    fake: FakeRepo,  # noqa: F811
) -> None:
    task_id = await _question(fake)
    before = dict(fake.tasks[task_id])
    who = _caller("private", "alice")
    await _register(fake, inbox="other-bot", owner_ns="private")
    for call in (
        transitions.handle_task_update(
            wire.TaskUpdateInput(
                **who, task_id=task_id, if_match_version=before["version"], title="edited"
            )
        ),
        transitions.handle_task_unblock(wire.TaskUnblockInput(**who, task_id=task_id)),
        transitions.handle_task_reassign(
            wire.TaskReassignInput(**who, task_id=task_id, to_inbox="other-bot", reason="x")
        ),
    ):
        with pytest.raises(HTTPException) as refused:
            await call
        assert (refused.value.status_code, refused.value.detail["message"]) == (
            422,
            QUESTION_ONLY,
        )
    fake.tasks[task_id]["status"] = "cancelled"
    with pytest.raises(HTTPException) as refused:
        await transitions.handle_task_reopen(
            wire.TaskReasonInput(**who, task_id=task_id, reason="again")
        )
    assert refused.value.detail["message"] == QUESTION_ONLY
    fake.tasks[task_id]["status"] = "blocked"
    assert fake.tasks[task_id] == before


async def test_task_cancel_dismisses_a_question(
    fake: FakeRepo,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    monkeypatch.setattr(transitions, "record_question_event", lambda e, via="": events.append(e))
    task_id = await _question(fake)
    await transitions.handle_task_cancel(
        wire.TaskReasonInput(**_caller("private", "alice"), task_id=task_id, reason="moot")
    )
    assert fake.tasks[task_id]["status"] == "cancelled" and events == ["dismissed"]


def _as(namespace: str, **claims: Any) -> AuthInfo:
    return AuthInfo(
        subject="alice@example.com",
        org=ORG,
        namespaces=(namespace,),
        roles=(Role.WRITER,),
        is_service_account=False,
        **claims,
    )


async def test_a_narrowed_token_gets_and_lists_no_question(
    fake: FakeRepo,  # noqa: F811
    signed_out: None,
) -> None:
    task_id = await _question(fake)
    other = (await _post(fake, **_caller("private", "private-bot"), from_subject="")).task
    who = _caller("private", "alice")

    async def read() -> tuple[bool, list[str]]:
        got = await reads.handle_task_get(wire.TaskGetInput(**who, task_id=task_id))
        listed = await reads.handle_task_list(wire.TaskListInput(**who, inbox="private-bot"))
        return got.found, sorted(t["task_id"] for t in listed.tasks)

    context.set_current_auth(_as("private"))
    assert await read() == (True, sorted([task_id, str(other.task_id)]))
    for narrowed in (
        {"read_scope": "own_user", "read_user_id": "u1"},
        {"read_scope": "own_session", "read_user_id": "u1", "session_id": "s1"},
    ):
        context.set_current_auth(_as("private", **narrowed))
        assert await read() == (False, [str(other.task_id)])
