"""server/memory/domain/served_label.py: the one label a printed memory line carries, its
served text, and the legend of a reply's labels."""

from __future__ import annotations

import json
import re

import pytest

from server.memory.domain import memory_stage, served_label
from server.memory.domain.event_refs import EventFlag
from server.settings import settings

UNDECIDED = "(undecided)"
SAID = "(undecided, said=assistant)"
OUT_OF_DATE = "(out of date: PR #12 merged 2026-12-09)"


def _sign_in(monkeypatch: pytest.MonkeyPatch, *, on: bool) -> None:
    """A server with sign-in (a gateway that requires a token), or one without
    (`single-user`)."""
    monkeypatch.setattr(settings, "auth_required", on)
    monkeypatch.setattr(settings, "identity_provider", "gateway" if on else "single-user")


def test_labels() -> None:
    assert served_label.label("undecided", "assistant") == SAID
    assert served_label.label("undecided", "mixed") == UNDECIDED
    assert served_label.label("undecided", "") == UNDECIDED
    assert served_label.label("decided", "assistant") == ""
    assert served_label.label("", "") == ""
    assert served_label.lead(SAID) == SAID + " "
    assert served_label.lead("") == ""


def test_out_of_date_wins() -> None:
    label = served_label.label("undecided", "assistant", out_of_date="renamed in a1b2")
    assert label == "(out of date: renamed in a1b2)"
    assert served_label.legend([label]) == f"{served_label.OUT_OF_DATE_PART}."


def test_line_label_takes_the_event_or_its_dump() -> None:
    flag = EventFlag.model_validate(
        {"ref": "#12", "kind": "pr", "state": "merged", "at": "2026-12-09T10:00:00Z", "cue": "w"}
    )
    for event in (flag, flag.model_dump(), flag.model_dump(mode="json")):
        assert served_label.line_label("undecided", "assistant", event) == OUT_OF_DATE
    assert served_label.line_label("undecided", "assistant", None) == SAID
    assert served_label.line_label("decided", "", {}) == ""


def test_legend_has_no_bare_separator() -> None:
    for p in served_label.LEGEND_PARTS:
        assert "; " not in p.sentence and not p.sentence.endswith(".")
        assert "; " not in p.writer_clause and not p.writer_clause.endswith(".")
        word = p.marker.strip("( ").split("=")[0]
        assert word in p.sentence, p.marker


def test_out_of_date_part_and_clause(monkeypatch: pytest.MonkeyPatch) -> None:
    _sign_in(monkeypatch, on=True)
    plain = served_label.legend([OUT_OF_DATE])
    assert plain == f"{served_label.OUT_OF_DATE_PART}."
    teammate = served_label.legend([OUT_OF_DATE], writer_shown=True)
    assert teammate == f"{served_label.OUT_OF_DATE_PART}{served_label.OTHERS_CLAUSE}."
    # the legend's token cost: 52 for the part, 17 more for the clause
    assert (len(served_label.OUT_OF_DATE_PART), len(served_label.OTHERS_CLAUSE)) == (207, 66)
    # the parts keep their order after the undecided ones
    both = served_label.legend([OUT_OF_DATE, SAID])
    assert both.endswith(f"; {served_label.OUT_OF_DATE_PART}.")


def test_no_writer_clause_without_sign_in(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a server without sign-in prints the someone-else clause: every row there
    is the one user's, though every line still prints `by=unknown` or a pipeline actor."""
    _sign_in(monkeypatch, on=False)
    assert served_label.legend([OUT_OF_DATE], writer_shown=True) == (
        f"{served_label.OUT_OF_DATE_PART}."
    )
    # the said part's clause is no someone-else clause: it stays in both modes
    assert served_label.WRITER_CLAUSE in served_label.legend([SAID], writer_shown=True)
    _sign_in(monkeypatch, on=True)
    assert served_label.OTHERS_CLAUSE in served_label.legend([OUT_OF_DATE], writer_shown=True)


def test_legend_once_dedupes_out_of_date_clause(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when `legend_once` does not take a legend line ending in the someone-else
    clause for a legend: each section with a teammate's labelled line would print it
    again."""
    _sign_in(monkeypatch, on=True)
    both = served_label.legend([SAID, OUT_OF_DATE], writer_shown=True)
    memories, decisions = f"{both}\n- a line", f"{both}\n- another line"
    assert served_label.legend_once([memories, decisions]) == [memories, "- another line"]
    # the first section printed only the out-of-date part: the second keeps the rest, once
    first = served_label.legend([OUT_OF_DATE], writer_shown=True)
    second = served_label.legend([SAID, UNDECIDED, OUT_OF_DATE], writer_shown=True)
    kept = served_label.legend_once([first, second])
    assert kept == [
        first,
        f"{served_label.UNDECIDED_PART}; {served_label.SAID_PART}{served_label.WRITER_CLAUSE}; "
        f"{served_label.RULE_PART}.",
    ]


def test_an_unverified_pr_authors_undecided_row_says_so() -> None:
    unverified = "(undecided, from an unverified PR author)"
    assert served_label.label("undecided", "", unverified_pr=True) == unverified
    assert served_label.label("undecided", "", unverified_pr=True, scope="(branch x only)") == (
        "(undecided, from an unverified PR author, branch x only)"
    )
    assert served_label.label("decided", "", unverified_pr=True) == ""
    legend = served_label.legend([unverified, UNDECIDED])
    parts = legend[:-1].split("; ")
    assert parts == [
        served_label.UNDECIDED_PART,
        served_label.UNVERIFIED_PR_PART,
        served_label.RULE_PART,
    ]
    said = served_label.legend([SAID, unverified])[:-1].split("; ")
    assert said.index(served_label.SAID_PART) + 1 == said.index(served_label.UNVERIFIED_PR_PART)
    assert said.index(served_label.UNVERIFIED_PR_PART) + 1 == said.index(served_label.RULE_PART)
    first, second = f"{legend}\n- a line", f"{legend}\n- another line"
    kept = served_label.legend_once([first, second])
    assert kept == [first, "- another line"]
    assert sum(k.count(served_label.UNVERIFIED_PR_PART) for k in kept) == 1


def test_writer_clause() -> None:
    assert served_label.WRITER_CLAUSE in served_label.legend([SAID], writer_shown=True)
    assert served_label.WRITER_CLAUSE not in served_label.legend([SAID])
    # no said part, no clause
    assert served_label.WRITER_CLAUSE not in served_label.legend([UNDECIDED], writer_shown=True)


def test_legend_golden() -> None:
    full = served_label.legend([SAID, UNDECIDED])
    assert full == (
        "undecided: put forward, never decided; said=assistant: said by the assistant, adopted "
        "by no user turn; lines marked undecided are not rules: ask the user before acting on "
        "one."
    )
    writer = served_label.legend([SAID], writer_shown=True)
    plain = served_label.legend([UNDECIDED])
    assert plain == (
        "undecided: put forward, never decided; lines marked undecided are not rules: ask the "
        "user before acting on one."
    )
    assert (len(writer), len(full), len(plain)) == (226, 175, 111)
    assert served_label.legend(["", ""]) == ""


MEETING = " speaker=Ben,Ana at=14:12Z offset=12:34 link=https://zoom.us/rec/share/xyz"


def test_turn_parts_print_only_with_their_labels() -> None:
    """Fails when a discussion line's legend explains a label the line does not carry: a
    line can print `at=` and `offset=` without `speaker=` (a turn with no speaker label)."""
    assert served_label.legend([" speaker=Ben"]) == f"{served_label.SPEAKER_PART}."
    assert served_label.legend([" at=14:12Z offset=12:34"]) == (
        f"{served_label.AT_PART}; {served_label.OFFSET_PART}."
    )
    # a memory line's own labels carry none of the three
    assert served_label.legend([" source=knowledge date=2026-11-03 format=json"]) == ""


def test_turn_legend_golden() -> None:
    assert served_label.legend([MEETING]) == (
        "speaker=: who speaks in the cited text, first speaker first, three at most; at=: the "
        "UTC time on date= when the first cited turn starts; offset=: how far into the "
        "recording the first cited turn starts, as m:ss, or as N/m:ss when it is in recording "
        "file N of a meeting stopped and started, while link= opens the recording at its start."
    )
    for part in (served_label.SPEAKER_PART, served_label.AT_PART, served_label.OFFSET_PART):
        assert not re.search(r"[\"'()]", part), part
    # the parts come after an undecided line's, in LEGEND_PARTS order
    assert served_label.legend([MEETING, SAID]).startswith(served_label.UNDECIDED_PART)


def test_turn_legend_once_per_reply() -> None:
    first = f"{served_label.legend([MEETING])}\n- [a{MEETING}] Ben: ship it"
    second = f"{served_label.legend([' speaker=Ana'])}\n- [b speaker=Ana] Ana: agreed"
    assert served_label.legend_once([first, second]) == [first, "- [b speaker=Ana] Ana: agreed"]


def test_text_drops_hedge_when_decided() -> None:
    value = (
        "Move CI caching to a Redis sidecar — floated by the assistant; the user said maybe later"
    )
    assert (
        served_label.text(value, "decided", json_text=False) == "Move CI caching to a Redis sidecar"
    )


def test_text_keeps_hedge_when_undecided() -> None:
    value = "Move CI caching to a Redis sidecar — floated by the assistant"
    assert served_label.text(value, "undecided", "preference", json_text=False) == value


def test_text_drops_proposed_verb() -> None:
    statement = "Pick a store. Proposed postgres because it is there."
    assert served_label.text(statement, "undecided", "decision", json_text=False) == (
        "Pick a store. Postgres because it is there."
    )
    assert served_label.text(statement, "undecided", "preference", json_text=False) == statement


def test_text_leaves_unstaged_rows() -> None:
    value = "notes — floated by the assistant"
    assert served_label.text(value, "", json_text=False) == value


def test_undecided_line_one_parenthetical() -> None:
    value = (
        "Move CI caching to a Redis sidecar — floated by the assistant; the user said maybe later"
    )
    line = served_label.lead(SAID) + served_label.text(
        value, "undecided", "decision", json_text=False
    )
    assert len(re.findall(r"\(", line)) == 1


def test_legend_once() -> None:
    full = served_label.legend([SAID])
    plain = served_label.legend([UNDECIDED])
    memories = f"{full}\n- a line"
    decisions = f"{plain}\n- another line."
    later = "the build passes; it ends in a period."
    assert served_label.legend_once([memories, decisions, later]) == [
        memories,
        "- another line.",
        later,
    ]
    # a later legend keeps only the parts no earlier one printed
    first, second = served_label.legend_once([plain, full])
    assert first == plain
    assert second == "said=assistant: said by the assistant, adopted by no user turn."


def test_text_serves_json_excerpts() -> None:
    # memory.set stores a string as JSON text; a search excerpt adds the key after it
    hedged = json.dumps("Pin exact versions — floated by the assistant") + " (#pin)"
    assert served_label.text(hedged, "decided", json_text=True) == '"Pin exact versions" (#pin)'
    assert served_label.text(hedged, "undecided", "preference", json_text=True) == hedged
    proposed = json.dumps("Proposed postgres because it is there.") + " (#store)"
    assert served_label.text(proposed, "undecided", "decision", json_text=True) == (
        '"Postgres because it is there." (#store)'
    )


def test_plain_text_opening_with_a_quote_is_no_json() -> None:
    """Fails when a decided row's plain text that opens with a quoted phrase is read as
    JSON: the hedge must be cut from its end and the rest left as written."""
    value = '"pnpm" for every package — floated by the assistant'
    assert served_label.text(value, "decided", json_text=False) == '"pnpm" for every package'


def test_served_json() -> None:
    cut = memory_stage.decided_value
    hedged = json.dumps("Redis sidecar — floated by the assistant")
    assert served_label.served_json(hedged, cut) == json.dumps("Redis sidecar")
    # a search excerpt: the JSON text, then the key
    assert (
        served_label.served_json(hedged + " (#k1)", cut) == json.dumps("Redis sidecar") + " (#k1)"
    )
    plain = json.dumps("use yarn")
    assert served_label.served_json(plain, cut) is plain
    assert served_label.served_json('{"a": "x, floated by the user"}', cut) == (
        '{"a": "x, floated by the user"}'
    )
    assert served_label.served_json("not json, floated by the user", cut) == "not json"
    assert served_label.served_json("2024 plan, floated by the user", cut) == "2024 plan"
    # a JSON text an excerpt cut short is served as it is
    assert served_label.served_json('"Redis sidecar, floated by the user', cut) == '"Redis sidecar'
    assert served_label.served_json("", cut) == ""


def test_scope_labels() -> None:
    scope = served_label.scope_label
    assert scope("session", here=True) == "(this session only)"
    assert scope("session", here=False, written="12 Dec") == "(applies to: session of 12 Dec)"
    assert scope("session", here=False) == "(applies to: another session)"
    assert scope("branch", here=True, branch="feat/x") == "(branch feat/x only)"
    assert scope("branch", here=False) == "(applies to one branch)"
    # Ended: the session idled, the branch merged; a session that has not shows its goal.
    assert scope("session", here=False, ended=True, written="12 Dec") == "(session ended)"
    assert scope("branch", here=False, branch="feat/x", ended=True) == "(branch feat/x merged)"
    assert scope("session", here=False, written="12 Dec", goal="fix flaky test") == (
        '(applies to: session of 12 Dec, "fix flaky test")'
    )
    assert scope("session", here=False, goal="fix flaky test") == (
        '(applies to: another session, "fix flaky test")'
    )
    assert scope("person", here=True, owner_is_caller=True, owner="dana") == "(applies to you)"
    assert scope("person", here=False, owner="dana") == "(applies to dana)"
    assert scope("person", here=False) == "(applies to one person)"
    assert scope("everywhere", here=True) == ""


def test_label_precedence() -> None:
    """Out of date wins over the scope; an undecided row's label carries its scope, so the
    legend still says to ask before acting on it, and the plugin's label lead reads it."""
    here = served_label.scope_label("session", here=True)
    elsewhere = served_label.scope_label("session", here=False, written="12 Dec")
    assert served_label.label("decided", "", scope=here) == here
    assert served_label.label("", "", scope="") == ""
    said = served_label.label("undecided", "assistant", scope=here)
    assert said == "(undecided, said=assistant, this session only)"
    assert served_label.label("undecided", "", scope=elsewhere) == (
        "(undecided, applies to: session of 12 Dec)"
    )
    assert served_label.label("undecided", "", out_of_date="renamed", scope=here) == (
        "(out of date: renamed)"
    )
    # No legend part for the scope: the words explain themselves.
    assert served_label.legend([here]) == ""
    assert served_label.legend([said]) == served_label.legend(["(undecided, said=assistant)"])
    assert re.fullmatch(r"\((?:undecided|out of date:)[^()]*\)", said)


def test_label_text_strips_parens_quotes_controls() -> None:
    owner = 'Dana (ops) "lead"\n[admin]\x07  x'
    shown = served_label.label_text(owner, 64)
    assert shown == "Dana ops lead admin x"
    label = served_label.scope_label("person", here=False, owner=owner)
    # The plugin's label lead reads up to the first closing parenthesis: there is one.
    assert re.fullmatch(r"\([^()]*\)", label)
    assert served_label.label_text("a" * 100, 64) == "a" * 64
    assert served_label.scope_label("person", here=False, owner="()") == "(applies to one person)"
    goal = served_label.scope_label(
        "session", here=False, written="12 Dec", goal='fix (flaky) "test"\n now' + " x" * 40
    )
    assert goal.startswith('(applies to: session of 12 Dec, "fix flaky test now x')
    assert re.fullmatch(r"\([^()]*\)", goal)
    assert len(goal) <= len('(applies to: session of 12 Dec, "")') + 40


def test_upstream_label(monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import UTC, datetime

    at = datetime(2026, 12, 3, 9, 0, tzinfo=UTC)
    label = served_label.upstream_label("decisions/db-choice", "revised", at, 2)
    assert label == "(upstream changed: decisions/db-choice revised 3 Dec, +2 more)"
    assert (
        served_label.upstream_label("a/b", "expired", at) == "(upstream changed: a/b expired 3 Dec)"
    )
    long = served_label.upstream_label("k" * 80, "superseded", at)
    assert long == f"(upstream changed: {'k' * 60}… superseded 3 Dec)"
    # a hit's flag or its dump; out of date and contradicted win, undecided and scope lose
    flag = {"key": "a/b", "change": "retired", "changed_at": "2026-12-03T09:00:00Z", "more": 0}
    assert served_label.line_label("", "", None, upstream=flag) == (
        "(upstream changed: a/b retired 3 Dec)"
    )
    assert served_label.line_label("undecided", "assistant", None, upstream=flag).startswith(
        served_label.UPSTREAM_MARK
    )
    event = {
        "ref": "#12",
        "kind": "pr",
        "state": "merged",
        "at": "2026-12-09T10:00:00Z",
        "cue": "w",
    }
    assert served_label.line_label("", "", event, upstream=flag) == OUT_OF_DATE
    assert served_label.line_label("", "", None, contradicted_on="2026-12-01", upstream=flag) == (
        "(contradicted by the user on 2026-12-01; confirm first)"
    )
    # the legend part, with the teammate clause on a server with sign-in
    _sign_in(monkeypatch, on=True)
    assert served_label.legend([label]) == f"{served_label.UPSTREAM_PART}."
    assert served_label.legend([label], writer_shown=True) == (
        f"{served_label.UPSTREAM_PART}{served_label.OTHERS_CLAUSE}."
    )
    assert served_label.legend([OUT_OF_DATE, label]).endswith(f"; {served_label.UPSTREAM_PART}.")
    # an out-of-date line and an upstream line in one section: the teammate clause once
    assert served_label.legend([OUT_OF_DATE, label], writer_shown=True) == (
        f"{served_label.OUT_OF_DATE_PART}{served_label.OTHERS_CLAUSE}; "
        f"{served_label.UPSTREAM_PART}."
    )
