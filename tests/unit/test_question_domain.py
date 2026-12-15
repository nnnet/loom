"""The question task's pure rules: its default inbox, the key a question asked without one
gets, its brief, how its status and an answer's choice read, and its alternatives."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta

import pytest

from server.core.errors import ValidationError
from server.tasks.domain.questions import (
    INBOX_MAX,
    Option,
    alternatives,
    build_brief,
    default_inbox,
    derived_key,
    option_labelled,
    parse_brief,
    question_status,
    reserved_for_questions,
    resolve_choice,
)

INBOX_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]*")
OPTIONS = (Option("a", "Pin by digest", "it drifted"), Option("b", "Float on latest"))


def _brief(**over: object) -> dict[str, object]:
    fields: dict[str, object] = {
        "question": "Which image?",
        "context": "",
        "options": OPTIONS,
        "recommended": "a",
        "recommended_reason": "drift",
        "links": {"files": [], "pr_number": 0, "urls": []},
        "run_id": "run-1",
        "run_namespace": "team",
        "addressed_to": "",
        "asked_via": "mcp",
    }
    fields.update(over)
    return build_brief(**fields)  # type: ignore[arg-type]


def test_a_short_namespace_names_its_inbox_plainly() -> None:
    assert default_inbox("team") == "questions-team"


def test_a_namespace_that_fits_keeps_its_name_and_one_past_it_is_hashed() -> None:
    fits = "n" * (INBOX_MAX - len("questions-"))
    assert default_inbox(fits) == f"questions-{fits}"
    past = fits + "x"
    inbox = default_inbox(past)
    assert len(inbox) == INBOX_MAX and inbox.startswith("questions-"), inbox
    assert INBOX_NAME.fullmatch(inbox), inbox
    assert default_inbox(past + "y") != inbox


def test_a_refused_character_is_hashed_and_two_spellings_never_share_an_inbox() -> None:
    a, b = default_inbox("team/a"), default_inbox("team-a")
    assert INBOX_NAME.fullmatch(a) and a != b, (a, b)
    assert b == "questions-team-a"


def test_a_question_inbox_name_is_reserved_for_the_namespace_it_spells() -> None:
    assert reserved_for_questions("questions-team", "elsewhere")
    assert not reserved_for_questions("questions-team", "team")
    long_ns = "n" * 200
    assert not reserved_for_questions(default_inbox(long_ns), long_ns)
    assert not reserved_for_questions("team-work", "elsewhere")


def test_an_option_is_found_by_its_label_spacing_and_case_aside() -> None:
    assert option_labelled(OPTIONS, "  pin BY  digest") == OPTIONS[0]
    assert option_labelled(OPTIONS, "Build from source") is None


def test_the_derived_key_ignores_spacing_case_and_option_order() -> None:
    one = derived_key("team", "run-1", "Which  image?", ["a", "b"])
    assert one == derived_key("team", "run-1", " which image? ", ["b", "a"])
    assert one.startswith("q:") and len(one) == 34
    assert one != derived_key("team", "run-2", "Which image?", ["a", "b"])
    assert one != derived_key("other", "run-1", "Which image?", ["a", "b"])


def test_a_brief_round_trips() -> None:
    raw = _brief(precedents=[{"memory_key": "decision:1", "namespace": "team", "similarity": 0.9}])
    brief = parse_brief(raw)
    assert brief is not None
    assert brief.options == OPTIONS and brief.recommended == "a"
    assert (brief.run_id, brief.run_namespace, brief.asked_via) == ("run-1", "team", "mcp")
    assert brief.precedents == (
        {"memory_key": "decision:1", "namespace": "team", "similarity": 0.9},
    )
    assert brief.option("b") == OPTIONS[1] and brief.option("c") is None


@pytest.mark.parametrize(
    "change",
    [
        {"v": 2},
        {"run_id": ""},
        {"run_namespace": ""},
        {"question": ""},
        {"options": [{"id": "a", "label": "x"}]},
        {"options": [{"id": "a", "label": "x"}, {"label": "y"}]},
        {"recommended": "c"},
    ],
)
def test_a_brief_this_build_does_not_read_is_none(change: dict[str, object]) -> None:
    assert parse_brief({**_brief(), **change}) is None


def test_a_brief_that_is_not_an_object_is_none() -> None:
    assert parse_brief("question") is None and parse_brief(None) is None


NOW = datetime(2026, 6, 1, 12, tzinfo=UTC)
PAST, FUTURE = NOW - timedelta(minutes=1), NOW + timedelta(minutes=1)


@pytest.mark.parametrize(
    ("status", "outcome", "deadline", "expected"),
    [
        ("blocked", {}, None, "open"),
        ("blocked", {}, FUTURE, "open"),
        ("blocked", {}, PAST, "expired"),
        ("blocked", {}, NOW, "expired"),
        ("todo", {}, PAST, "expired"),
        ("in_progress", {}, None, "open"),
        ("done", {}, PAST, "answered"),
        ("done", {"choice": "a"}, None, "answered"),
        ("done", {"settled_by_precedent": True}, None, "settled_by_precedent"),
        ("cancelled", {}, PAST, "dismissed"),
        ("wont_do", {}, None, "dismissed"),
        ("failed", {}, None, "dismissed"),
    ],
)
def test_a_question_reads_its_status_from_its_task(
    status: str, outcome: dict[str, object], deadline: datetime | None, expected: str
) -> None:
    assert question_status(status, outcome, deadline, NOW) == expected


def test_a_naive_deadline_reads_as_utc() -> None:
    naive = PAST.replace(tzinfo=None)
    assert question_status("blocked", {}, naive, NOW) == "expired"


def test_a_choice_resolves_to_an_option_or_the_answers_own_words() -> None:
    brief = parse_brief(_brief())
    assert brief is not None
    assert resolve_choice(brief, "recommended", "") == ("a", "Pin by digest")
    assert resolve_choice(brief, "b", "ignored") == ("b", "Float on latest")
    assert resolve_choice(brief, "other", "  use a mirror ") == ("other", "use a mirror")
    with pytest.raises(ValidationError, match="needs text") as needs:
        resolve_choice(brief, "other", "  ")
    with pytest.raises(ValidationError, match="choose one of a, b, or other") as unknown:
        resolve_choice(brief, "c", "")
    assert needs.value.extra == unknown.value.extra == {"field": "choice"}


def test_the_alternatives_are_the_options_not_chosen() -> None:
    brief = parse_brief(_brief())
    assert brief is not None
    assert alternatives(brief, "a") == ["Float on latest"]
    assert alternatives(brief, "b") == ["Pin by digest: it drifted"]
    assert alternatives(brief, "other") == ["Pin by digest: it drifted", "Float on latest"]
