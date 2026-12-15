"""The Python SDK names a question's default inbox and reads its status as the server
does: `loom.questions.default_inbox` and `status_of` against
`server.tasks.domain.questions.default_inbox` and `question_status`."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from loom import questions as sdk

from server.tasks.domain import questions as server

NOW = datetime(2026, 6, 1, 12, tzinfo=UTC)


@pytest.mark.parametrize(
    "namespace",
    ["team", "a" * 118, "a" * 119, "b" * 300, "team/a", "team a", "ns_1.x:y", "é", ""],
)
def test_the_default_inbox_is_named_alike(namespace: str) -> None:
    assert sdk.default_inbox(namespace) == server.default_inbox(namespace)


@pytest.mark.parametrize(
    "status", ["blocked", "todo", "triage", "in_progress", "done", "cancelled", "wont_do", "failed"]
)
@pytest.mark.parametrize("outcome", [{}, {"choice": "a"}, {"settled_by_precedent": True}])
@pytest.mark.parametrize(
    "deadline", [None, NOW - timedelta(seconds=1), NOW, NOW + timedelta(seconds=1)]
)
def test_the_status_reads_alike(
    status: str, outcome: dict[str, object], deadline: datetime | None
) -> None:
    expected = server.question_status(status, outcome, deadline, NOW)
    assert sdk.status_of(status, outcome, deadline, NOW) == expected
    # The SDK also reads the deadline as a task row carries it: ISO text, naive UTC.
    if deadline is not None:
        text = deadline.replace(tzinfo=None).isoformat()
        assert sdk.status_of(status, outcome, text, NOW) == expected
