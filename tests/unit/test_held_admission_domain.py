"""The admission's order of checks (`server.memory.domain.held_admission`): of any two
conditions, the one it checks first decides."""

from __future__ import annotations

import itertools
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.memory.domain import held_admission as ha

HELD_AT = datetime(2030, 1, 1, tzinfo=UTC)
BEFORE, AFTER = HELD_AT - timedelta(seconds=1), HELD_AT + timedelta(seconds=1)

# Each condition, as the arguments that make it hold, in the order checked.
_CONDITIONS: list[tuple[str, dict[str, Any]]] = [
    ("drop", {"erasures": [ha.Erasure("namespace", "n", AFTER)]}),
    ("drop", {"erased_id": True}),
    ("defer", {"erasures": [ha.Erasure("namespace", "n", None)]}),
    ("superseded", {"superseded": True}),
    ("skip", {"older_waiting": True}),
]


def _outcome(**given: Any) -> ha.Outcome | None:
    facts: dict[str, Any] = {
        "erasures": [],
        "erased_id": False,
        "superseded": False,
        "older_waiting": False,
        **given,
    }
    return ha.outcome(namespace="n", user_id="u", held_at=HELD_AT, **facts)


def test_nothing_against_the_write_leaves_it_to_the_write_path() -> None:
    assert _outcome() is None


@pytest.mark.parametrize(
    ("first", "second"), list(itertools.combinations(range(len(_CONDITIONS)), 2))
)
def test_of_two_conditions_the_one_checked_first_decides(first: int, second: int) -> None:
    (expected, a), (_, b) = _CONDITIONS[first], _CONDITIONS[second]
    erasures = a.get("erasures", []) + b.get("erasures", [])
    assert _outcome(**{**a, **b, "erasures": erasures}) == expected


@pytest.mark.parametrize(
    ("erasure", "expected"),
    [
        (ha.Erasure("namespace", "n", AFTER), "drop"),
        # Ended before the hold: the write is newer than the erasure.
        (ha.Erasure("namespace", "n", BEFORE), None),
        (ha.Erasure("namespace", "other", AFTER), None),
        (ha.Erasure("namespace_list", '["other", "n"]', AFTER), "drop"),
        (ha.Erasure("namespace_list", '{"namespaces": ["other"]}', AFTER), None),
        # A list this build cannot read reaches every namespace.
        (ha.Erasure("namespace_list", "not json", AFTER), "drop"),
        (ha.Erasure("user_id", "u", AFTER), "drop"),
        (ha.Erasure("user_id", "u2", AFTER), None),
        (ha.Erasure("user_id", "u", None), "defer"),
        (ha.Erasure("user_id", "u2", None), None),
    ],
)
def test_an_erasure_reaches_the_writes_of_its_scope(
    erasure: ha.Erasure, expected: str | None
) -> None:
    assert _outcome(erasures=[erasure]) == expected


def test_an_ended_erasure_drops_even_beside_one_still_running() -> None:
    running, ended = ha.Erasure("user_id", "u", None), ha.Erasure("namespace", "n", AFTER)
    assert _outcome(erasures=[running, ended]) == "drop"
    assert _outcome(erasures=[ended, running]) == "drop"


def test_the_erasures_that_drop_a_write_are_each_one_that_ended_after_it() -> None:
    running = ha.Erasure("namespace", "n", None)
    before = ha.Erasure("user_id", "u", BEFORE)
    after = ha.Erasure("user_id", "u", AFTER)
    other = ha.Erasure("namespace", "other", AFTER)
    namespace = ha.Erasure("namespace", "n", AFTER)
    erasures = [running, before, other, after, namespace]
    dropping = ha.erasures_dropping(erasures, namespace="n", user_id="u", held_at=HELD_AT)
    assert dropping == [after, namespace]
    assert ha.erasures_dropping(erasures[:3], namespace="n", user_id="u", held_at=HELD_AT) == []
    # One that ended at the instant of the hold did not end after it.
    at = ha.Erasure("user_id", "u", HELD_AT)
    assert ha.erasures_dropping([at], namespace="n", user_id="u", held_at=HELD_AT) == []
    # The text is refused for that user, and in the write's namespace.
    assert ha.refusal_scopes(dropping) == {"u", None}
