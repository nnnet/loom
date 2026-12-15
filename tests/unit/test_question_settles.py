"""When an earlier decision answers a question without asking (`settles`): a decided
precedent at or above the threshold, answered by a person unless agents' answers count,
whose audience covers the question, and that no other strong precedent contests."""

from __future__ import annotations

from dataclasses import replace

import pytest

from server.tasks.domain.questions import PrecedentFacts, settles

MAYA, SAM = "human:maya@loom.test", "human:sam@loom.test"


def _p(**over: object) -> PrecedentFacts:
    base = PrecedentFacts(
        memory_key="decision:1",
        namespace="team",
        outcome="Pin by digest",
        similarity=0.9,
        stage="decided",
        decision_maker=SAM,
        answered_via="dashboard",
        addressed_to="",
        record_id="r1",
    )
    return replace(base, **over)  # type: ignore[arg-type]


def _settles(precedents: list[PrecedentFacts], addressed_to: str = "", **kw: object) -> object:
    args: dict[str, object] = {"threshold": 0.85, "from_agents": False, **kw}
    return settles(precedents, addressed_to=addressed_to, **args)  # type: ignore[arg-type]


def test_the_threshold_is_inclusive() -> None:
    at = _p(similarity=0.85)
    assert _settles([at]) is at
    assert _settles([_p(similarity=0.849)]) is None
    assert _settles([]) is None


def test_an_agents_answer_settles_only_when_agents_answers_count() -> None:
    for via in ("mcp", "agent_http", "http", ""):
        agent = _p(answered_via=via)
        assert _settles([agent]) is None, via
        assert _settles([agent], from_agents=True) is agent, via
    for via in ("dashboard", "cli", "in_session"):
        person = _p(answered_via=via)
        assert _settles([person]) is person, via


def test_an_unaddressed_precedent_settles_anyone() -> None:
    p = _p()
    assert _settles([p]) is p
    assert _settles([p], MAYA) is p


def test_a_precedent_addressed_to_a_person_and_made_by_them_settles_them_alone() -> None:
    p = _p(addressed_to=MAYA, decision_maker=MAYA)
    assert _settles([p], MAYA) is p
    assert _settles([p], SAM) is None
    assert _settles([p], "") is None


def test_a_precedent_addressed_to_a_person_and_made_by_another_settles_nobody() -> None:
    p = _p(addressed_to=MAYA, decision_maker=SAM)
    for who in (MAYA, SAM, ""):
        assert _settles([p], who) is None, who


def test_a_contested_precedent_settles_nothing() -> None:
    top = _p(similarity=0.95)
    other = _p(memory_key="decision:2", similarity=0.86, outcome="Float on latest")
    assert _settles([top, other]) is None
    # The same outcome, spaced and cased otherwise, does not contest it.
    same = _p(memory_key="decision:2", similarity=0.86, outcome=" pin  BY digest ")
    assert _settles([top, same]) is top
    # A weak precedent below the threshold contests nothing.
    assert _settles([top, _p(memory_key="decision:3", similarity=0.5, outcome="x")]) is top


def test_a_proposed_precedent_is_ignored() -> None:
    proposed = _p(stage="proposed", similarity=0.99, outcome="Something else")
    decided = _p(similarity=0.9)
    assert _settles([proposed]) is None
    assert _settles([proposed, decided]) is decided


def test_a_tie_takes_the_first() -> None:
    first, second = _p(record_id="r1"), _p(memory_key="decision:2", record_id="r2")
    assert _settles([first, second]) is first


def test_an_ask_settles_by_the_threshold_and_agent_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from server.settings import settings
    from server.tasks.app import questions

    agent = _p(similarity=0.8, answered_via="mcp")
    found = [SimpleNamespace(facts=agent)]
    monkeypatch.setattr(settings, "question_precedent_min_similarity", 0.8)
    monkeypatch.setattr(settings, "question_precedent_from_agents", False)
    assert questions._settling(found, "") is None  # type: ignore[arg-type]
    monkeypatch.setattr(settings, "question_precedent_from_agents", True)
    assert questions._settling(found, "") is agent  # type: ignore[arg-type]
    monkeypatch.setattr(settings, "question_precedent_min_similarity", 0.81)
    assert questions._settling(found, "") is None  # type: ignore[arg-type]
