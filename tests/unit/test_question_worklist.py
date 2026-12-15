"""The namespace worklist's `question` kind (`open_questions_for`): an entry names the
task, its inbox and its asking agent and holds no text of the question; a question for
the caller reads `for_you`, one for anyone `for_anyone`; the count stops at its cap; a
request narrowed to one user lists none."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest

from server.memory.domain.worklist import Caller
from server.tasks.app import questions

MAYA = "human:maya@loom.test"
CALLER = Caller(role="writer", subject="maya@loom.test")


@pytest.fixture
def rows(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    held = [
        {
            "task_id": "11111111-1111-1111-1111-111111111111",
            "inbox": "questions-team",
            "from_agent": "claude-code",
            "addressed": MAYA,
            "created_at": datetime(2026, 6, 1, 12),
        },
        {
            "task_id": "22222222-2222-2222-2222-222222222222",
            "inbox": "questions-team",
            "from_agent": "",
            "addressed": "",
            "created_at": datetime(2026, 6, 1, 13),
        },
    ]
    seen: dict[str, Any] = {}

    async def me(org: str) -> list[str]:
        return [MAYA]

    async def listed(org: str, ns: str, me: list[str], *, limit: int) -> list[dict[str, Any]]:
        seen["me"], seen["limit"] = me, limit
        return held[:limit]

    monkeypatch.setattr(questions, "own_actor_spellings", me)
    monkeypatch.setattr(questions.store, "open_for_namespace", listed)
    monkeypatch.setattr(questions, "request_narrowed", lambda: False)
    return [*held, {"seen": seen}]


async def test_an_entry_names_the_task_and_holds_no_text(rows: list[dict[str, Any]]) -> None:
    total, capped, entries = await questions.open_questions_for("o", "team", 10, CALLER)
    assert (total, capped) == (2, False)
    assert [(e.target_kind, e.target_key, e.state) for e in entries] == [
        ("task", rows[0]["task_id"], "for_you"),
        ("task", rows[1]["task_id"], "for_anyone"),
    ]
    assert [e.agent for e in entries] == ["claude-code", "-"]
    assert all(e.kind == "question" and e.label == "questions-team" for e in entries)
    assert rows[-1]["seen"] == {"me": [MAYA], "limit": questions.COUNT_CAP + 1}
    # A count alone lists no entry, from the same one read.
    assert await questions.open_questions_for("o", "team", 0, CALLER) == (2, False, [])
    assert await questions.open_questions_for("o", "team", 1, CALLER) == (2, False, entries[:1])


async def test_the_count_stops_at_its_cap(
    rows: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(questions, "COUNT_CAP", 1)
    total, capped, _ = await questions.open_questions_for("o", "team", 10, CALLER)
    assert (total, capped) == (1, True)


async def test_a_narrowed_request_lists_no_question(
    rows: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(questions, "request_narrowed", lambda: True)
    assert await questions.open_questions_for("o", "team", 10, CALLER) == (0, False, [])
