"""A run's state label, computed at read time from its live-state facts, its checks and
what it waits on; how a report is merged into the stored row; who may report; and a run's
checks as their summaries read them, as requirement coverage counts them and as a report
stores them."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.tasks.domain.run_states import (
    MAX_SIGNAL_GAP,
    CheckSummary,
    StateFacts,
    Waits,
    check_ran_at,
    check_summaries,
    coverage,
    derived_check_id,
    lifecycle_version,
    merge_progress,
    oldest_question,
    signal_gap,
    state_of,
    state_writer_ok,
    touched,
    waits_of,
)

NOW = datetime(2030, 1, 1, 12, 0, 0)
START = NOW - timedelta(hours=3)
IDLE_S = 1800
STREAK_N = 3
NO_WAITS = Waits()


def _facts(**over: Any) -> StateFacts:
    """An active run with a live signal and an open turn, last active a minute ago."""
    base = StateFacts(
        status="active",
        started_at=START,
        closed_at=None,
        turn_open=True,
        turn_changed_at=NOW - timedelta(minutes=5),
        waiting="",
        waiting_since=None,
        live_signal_at=START + timedelta(seconds=10),
        last_activity_at=NOW - timedelta(minutes=1),
    )
    return replace(base, **over)


def _check(name: str, results: list[str]) -> CheckSummary:
    """The summary of `name` over `results`, oldest first, one minute apart, `skipped`
    removed (a skipped run neither passes nor breaks a streak), as the summaries read
    computes it."""
    ran = [(NOW - timedelta(minutes=len(results) - i), r) for i, r in enumerate(results)]
    kept = [(at, r) for at, r in ran if r != "skipped"]
    newest_first = list(reversed(kept))
    latest = newest_first[0][1] if newest_first else "skipped"
    streak = next((i for i, (_, r) in enumerate(newest_first) if r != latest), len(newest_first))
    failing = next(
        (i for i, (_, r) in enumerate(newest_first) if r not in ("fail", "error")),
        len(newest_first),
    )
    return CheckSummary(
        name=name,
        latest=latest,
        streak=streak,
        failing_streak=failing,
        failing_since=newest_first[failing - 1][0] if failing else None,
        failures=sum(r in ("fail", "error") for _, r in kept),
        last_ran_at=ran[-1][0],
    )


def _state(
    f: StateFacts,
    checks: tuple[CheckSummary, ...] = (),
    waits: Waits = NO_WAITS,
    *,
    idle_s: int = IDLE_S,
    streak_n: int = STREAK_N,
) -> tuple[str, str, datetime]:
    return state_of(f, checks, waits, NOW, idle_s=idle_s, streak_n=streak_n)


def test_an_open_turn_idle_for_31_minutes_is_stuck_idle_since_the_window_passed() -> None:
    last = NOW - timedelta(minutes=31)
    assert _state(_facts(last_activity_at=last)) == (
        "stuck",
        "idle",
        last + timedelta(seconds=IDLE_S),
    )


def test_an_sdk_scope_whose_turn_stays_open_reads_stuck_once_it_stops_reporting() -> None:
    """A RunScope opens its turn and never closes it until it exits: its idle time counts
    from its last report."""
    f = _facts(turn_open=True, last_activity_at=NOW - timedelta(hours=1))
    assert _state(f)[:2] == ("stuck", "idle")
    assert _state(replace(f, last_activity_at=NOW - timedelta(minutes=2)))[:2] == ("working", "")


def test_a_begin_with_no_live_signal_reads_unknown_never_stuck() -> None:
    f = _facts(live_signal_at=None, turn_open=None, last_activity_at=NOW - timedelta(hours=2))
    assert _state(f) == ("unknown", "no_live_signal", START)
    failing = _check("pytest", ["fail"] * 5)
    assert _state(f, (failing,))[:2] == ("unknown", "no_live_signal")
    assert _state(replace(f, turn_open=False))[:2] == ("unknown", "no_live_signal")


def test_a_closed_turn_waits_on_the_person_since_the_turn_ended() -> None:
    ended = NOW - timedelta(minutes=7)
    assert _state(_facts(turn_open=False, turn_changed_at=ended)) == (
        "waiting_on_person",
        "turn_ended",
        ended,
    )


@pytest.mark.parametrize("wait", ["permission", "asked_in_session"])
def test_a_prompt_waits_on_the_person_since_it_started(wait: str) -> None:
    since = NOW - timedelta(minutes=2)
    assert _state(_facts(waiting=wait, waiting_since=since)) == ("waiting_on_person", wait, since)


def test_a_client_that_reports_no_turns_is_working_however_long_it_is_idle() -> None:
    """A null turn (Cline, generic wirings) never reads turn_ended or stuck/idle."""
    f = _facts(turn_open=None, turn_changed_at=None, last_activity_at=NOW - timedelta(hours=2))
    assert _state(f) == ("working", "", f.live_signal_at)


def test_three_failures_in_a_row_are_stuck_and_a_pass_clears_it() -> None:
    failing = _check("pytest", ["pass", "fail", "error", "fail"])
    label, reason, since = _state(_facts(), (failing,))
    assert (label, reason) == ("stuck", "repeated_failure")
    assert since == failing.failing_since == NOW - timedelta(minutes=3)
    passed = _check("pytest", ["pass", "fail", "error", "fail", "pass"])
    assert _state(_facts(), (passed,))[:2] == ("working", "")


def test_ten_failures_then_a_pass_are_one_summary_that_passes() -> None:
    summary = _check("pytest", ["fail"] * 10 + ["pass"])
    assert (summary.latest, summary.streak, summary.failing_streak) == ("pass", 1, 0)
    assert summary.failures == 10
    assert _state(_facts(), (summary,))[:2] == ("working", "")


def test_skipped_results_neither_break_nor_extend_a_failing_streak() -> None:
    broken = _check("pytest", ["fail", "skipped", "fail", "skipped", "fail"])
    assert broken.failing_streak == 3
    assert _state(_facts(), (broken,))[:2] == ("stuck", "repeated_failure")
    short = _check("pytest", ["fail", "fail", "skipped", "skipped"])
    assert short.failing_streak == 2
    assert _state(_facts(), (short,))[:2] == ("working", "")


def test_the_oldest_failing_streak_names_since_when() -> None:
    older = _check("ruff", ["fail"] * 5)
    newer = _check("pytest", ["pass", "pass", "fail", "fail", "fail"])
    assert _state(_facts(), (newer, older))[2] == older.failing_since


def test_an_open_question_comes_before_a_permission_prompt() -> None:
    asked = NOW - timedelta(minutes=9)
    f = _facts(waiting="permission", waiting_since=NOW - timedelta(minutes=1))
    waits = Waits(open_questions=1, oldest_question_at=asked)
    assert _state(f, waits=waits) == ("waiting_on_person", "question", asked)


def test_a_task_blocked_on_a_person_comes_before_a_permission_prompt() -> None:
    blocked = NOW - timedelta(minutes=4)
    f = _facts(waiting="permission", waiting_since=NOW - timedelta(minutes=1))
    assert _state(f, waits=Waits(blocked_since=blocked)) == (
        "waiting_on_person",
        "task_blocked",
        blocked,
    )


def test_zero_turns_each_rule_off() -> None:
    idle = _facts(last_activity_at=NOW - timedelta(hours=5))
    assert _state(idle, idle_s=0)[:2] == ("working", "")
    failing = _check("pytest", ["fail"] * 9)
    assert _state(_facts(), (failing,), streak_n=0)[:2] == ("working", "")


def test_an_unknown_wait_from_a_newer_build_reads_working() -> None:
    assert _state(_facts(waiting="a_newer_kind_of_wait"))[:2] == ("working", "")


@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
def test_a_closed_run_reads_its_status_whatever_waits(status: str) -> None:
    closed = NOW - timedelta(minutes=3)
    f = _facts(status=status, closed_at=closed, waiting="permission", waiting_since=closed)
    waits = Waits(open_questions=2, oldest_question_at=START)
    assert _state(f, waits=waits) == (status, status, closed)


def test_a_since_that_is_not_known_reads_as_the_start() -> None:
    f = _facts(status="completed", closed_at=None)
    assert _state(f)[2] == START
    assert _state(_facts(turn_open=False, turn_changed_at=None))[2] == START


def _asked(namespace: str, n: int, ago_min: int, question_id: str) -> dict[str, Any]:
    oldest = (NOW - timedelta(minutes=ago_min)).replace(tzinfo=UTC)
    return {
        "namespace": namespace,
        "n": n,
        "oldest": oldest,
        "oldest_q": (question_id, f"questions-{namespace}"),
    }


def test_waits_count_every_open_question_wherever_it_waits() -> None:
    asked = [_asked("team", 2, 5, "q-team"), _asked("secret", 1, 40, "q-secret")]
    assert waits_of(asked, None) == Waits(
        open_questions=3, oldest_question_at=NOW - timedelta(minutes=40)
    )
    assert waits_of([], NOW) == Waits(blocked_since=NOW)


def test_the_oldest_question_is_named_only_in_a_readable_namespace() -> None:
    asked = [
        _asked("team", 2, 5, "q-team"),
        _asked("secret", 1, 40, "q-secret"),
        _asked("ops", 1, 5, "q-ops"),
    ]
    # Asked in the same second: the id breaks the tie.
    assert oldest_question(asked, {"team", "ops"}) == {
        "question_id": "q-ops",
        "inbox": "questions-ops",
        "namespace": "ops",
    }
    named = oldest_question(asked, {"secret", "team"})
    assert named is not None and named["question_id"] == "q-secret"
    assert oldest_question(asked, {"other"}) is None


# ------------------------------------------------------------------- merge


STORED: dict[str, Any] = {
    "org": "o",
    "run_id": "r",
    "doing": "reading",
    "turn_open": True,
    "turn_changed_at": START,
    "waiting": "",
    "waiting_since": None,
    "signal_seq": 1_000,
    "live_signal_at": START,
    "last_activity_at": START,
    "last_action": "",
    "version": 50,
}


def test_omitted_fields_keep_and_the_version_moves_one_above() -> None:
    row, skipped = merge_progress(STORED, {"last_action": "ran pytest", "doing": None}, NOW)
    assert skipped == []
    assert (row["doing"], row["last_action"], row["turn_open"]) == ("reading", "ran pytest", True)
    assert row["turn_changed_at"] == START, "turn_open did not change"
    assert row["version"] == 51
    assert row["live_signal_at"] == START, "the first live signal is kept"
    assert row["last_activity_at"] == row["updated_at"] == NOW


def test_the_first_report_sets_the_live_signal() -> None:
    row, _ = merge_progress({**STORED, "live_signal_at": None}, {"doing": "x"}, NOW)
    assert row["live_signal_at"] == NOW


def test_a_turn_change_is_stamped() -> None:
    row, _ = merge_progress(STORED, {"turn_open": False}, NOW, signal_seq=1_500)
    assert (row["turn_open"], row["turn_changed_at"]) == (False, NOW)


def test_a_wait_sets_its_since_and_a_clear_drops_it() -> None:
    waiting, _ = merge_progress(STORED, {"waiting": "permission"}, NOW)
    assert (waiting["waiting"], waiting["waiting_since"]) == ("permission", NOW)
    later = NOW + timedelta(minutes=1)
    again, _ = merge_progress(waiting, {"waiting": "permission"}, later)
    assert again["waiting_since"] == NOW, "the same wait keeps its start"
    cleared, _ = merge_progress(waiting, {"waiting": ""}, later)
    assert (cleared["waiting"], cleared["waiting_since"]) == ("", None)


def test_an_older_signal_keeps_the_turn_and_wait_and_still_applies_the_rest() -> None:
    row, skipped = merge_progress(
        STORED,
        {"turn_open": False, "waiting": "permission", "last_action": "ran ruff"},
        NOW,
        signal_seq=999,
    )
    assert skipped == ["turn_open: older signal", "waiting: older signal"]
    assert (row["turn_open"], row["waiting"], row["last_action"]) == (True, "", "ran ruff")
    assert row["signal_seq"] == 1_000
    assert row["version"] == 51


def test_an_equal_signal_applies() -> None:
    row, skipped = merge_progress(STORED, {"turn_open": False}, NOW, signal_seq=1_000)
    assert skipped == [] and row["turn_open"] is False
    assert row["version"] == 51


def test_a_newer_signal_moves_the_version_by_its_gap() -> None:
    row, _ = merge_progress(STORED, {"turn_open": False}, NOW, signal_seq=1_250)
    assert (row["signal_seq"], row["version"]) == (1_250, 50 + 1 + 250)


@pytest.mark.parametrize(
    ("stored_seq", "seq", "gap"),
    [
        (1_000, None, 0),  # no signal
        (0, 5_000, 0),  # the run's first signal
        (1_000, 900, 0),  # an older one
        (1_000, 1_000, 0),
        (1_000, 1_042, 42),
        (1_000, 1_000 + 3 * MAX_SIGNAL_GAP, MAX_SIGNAL_GAP),  # at most 30 days
    ],
)
def test_signal_gap(stored_seq: int, seq: int | None, gap: int) -> None:
    assert signal_gap(stored_seq, seq) == gap


def test_two_reports_read_from_one_row_order_by_their_signals() -> None:
    """A tool's report (99) and the Stop's (100) both read the row stamped 98: the Stop's
    takes the higher version, so FINAL keeps its closed turn whatever lands first."""
    stored = {**STORED, "signal_seq": 98, "version": 7}
    tool, _ = merge_progress(stored, {"turn_open": True}, NOW, signal_seq=99)
    stop, _ = merge_progress(stored, {"turn_open": False}, NOW, signal_seq=100)
    assert stop["version"] > tool["version"]


def test_two_reports_after_a_night_idle_still_order_by_their_signals() -> None:
    """A session idle overnight resumes: its Stop (S + 2 days + 100) and a late tool
    report (S + 2 days + 99) both read the row stamped S, and the closed turn stands."""
    two_days = 2 * 86_400_000
    stored = {**STORED, "signal_seq": 1_000, "version": 7}
    tool, _ = merge_progress(stored, {"turn_open": True}, NOW, signal_seq=1_000 + two_days + 99)
    stop, _ = merge_progress(stored, {"turn_open": False}, NOW, signal_seq=1_000 + two_days + 100)
    assert stop["version"] > tool["version"]


def test_a_close_stands_over_a_report_read_from_the_same_row_after_a_week_idle() -> None:
    """A run re-begun after a week idle carries its week-old signal: a report built from
    the begin's row moves the full week (about 0.6 s of the clock), and a close built
    from the same row a moment later still takes the higher version."""
    week = 7 * 86_400_000
    begun = lifecycle_version(7, 10**18)
    stored = {**STORED, "signal_seq": 1_000, "version": begun}
    report, _ = merge_progress(stored, {"turn_open": True}, NOW, signal_seq=1_000 + week)
    closed_at = begun + 1_000_000  # 1 ms after the begin, on the nanosecond clock
    assert report["version"] > closed_at, "the clock alone would leave the close below"
    assert lifecycle_version(begun, closed_at) > report["version"]


@pytest.mark.parametrize(
    ("stored", "clock", "version"),
    [
        (7, 10**18, 10**18),  # the clock
        (10**18, 10**18 + 5, 10**18 + 2 + MAX_SIGNAL_GAP),  # above any report of the row
    ],
)
def test_lifecycle_version(stored: int, clock: int, version: int) -> None:
    assert lifecycle_version(stored, clock) == version


def test_two_reports_read_from_a_row_with_no_signal_tie() -> None:
    """Before a run's first signal no gap orders two reports read from one row, so a
    client sends its next report once the first answered (the SDK's run scope does):
    built on the first's row, it takes a higher version and keeps the open turn."""
    stored = {**STORED, "signal_seq": 0, "version": 7}
    opened, _ = merge_progress(stored, {"turn_open": True}, NOW, signal_seq=5_000)
    waited, _ = merge_progress(stored, {"waiting": "permission"}, NOW, signal_seq=5_001)
    assert opened["version"] == waited["version"] == 8
    after, _ = merge_progress(opened, {"waiting": "permission"}, NOW, signal_seq=5_001)
    assert after["version"] > opened["version"]
    assert (after["turn_open"], after["waiting"]) == (True, "permission")


@pytest.mark.parametrize(
    ("caller", "run_actor", "spellings", "ok"),
    [
        ("human:ana@x.io", "human:ana@x.io", [], True),
        ("human:ana", "human:ana@x.io", ["human:ana", "human:ana@x.io"], True),
        ("human:ben@x.io", "process:ci-bot", [], True),
        ("human:ben@x.io", "human:ana@x.io", ["human:ben@x.io"], False),
    ],
    ids=["owner", "alias spelling", "service run", "other person"],
)
def test_state_writer_ok(caller: str, run_actor: str, spellings: list[str], ok: bool) -> None:
    assert state_writer_ok(caller, run_actor, spellings) is ok


_EPOCH = datetime(1970, 1, 1)


def _ms(at: datetime) -> int:
    return int((at - _EPOCH).total_seconds() * 1000)


def _summary_row(**over: Any) -> dict[str, Any]:
    """A row of the summaries read: pytest failing twice in a row since two minutes ago."""
    return {
        "namespace": "n",
        "run_id": "r1",
        "name": "pytest",
        "last_ran_at": NOW - timedelta(minutes=1),
        "failures": 3,
        "last_fail": NOW - timedelta(minutes=1),
        "reqs": ["R2", "R1"],
        "req_pass": (["R1"], [_ms(NOW - timedelta(minutes=5))]),
        "latest_result": "fail",
        "first_other": 3,
        "streak_n": 2,
        "first_ok": 3,
        "failing_n": 2,
        "failing_since_ms": _ms(NOW - timedelta(minutes=2)),
        **over,
    }


def test_check_summaries_map_each_row_to_its_run() -> None:
    other = _summary_row(namespace="m", name="ruff", latest_result="pass", failing_n=0)
    out = check_summaries([_summary_row(), other])
    (pytest_,) = out[("n", "r1")]
    assert pytest_ == CheckSummary(
        name="pytest",
        latest="fail",
        streak=2,
        failing_streak=2,
        failing_since=NOW - timedelta(minutes=2),
        failures=3,
        last_ran_at=NOW - timedelta(minutes=1),
        requirements=("R1", "R2"),
        last_failed_at=NOW - timedelta(minutes=1),
        passed={"R1": NOW - timedelta(minutes=5)},
    )
    assert [c.name for c in out[("m", "r1")]] == ["ruff"]


def test_a_time_no_row_holds_reads_as_none() -> None:
    """`maxIf` over no failure answers the epoch, and a name that is not failing answers
    0 milliseconds."""
    (summary,) = check_summaries(
        [_summary_row(last_fail=_EPOCH, failing_n=0, failing_since_ms=0, failures=0)]
    )[("n", "r1")]
    assert summary.last_failed_at is None and summary.failing_since is None


def _covering(name: str, *, passed: dict[str, int], failed: int | None) -> CheckSummary:
    """A check name whose newest passes naming each requirement were `passed` minutes ago,
    and whose newest failure was `failed` minutes ago (None: never)."""
    return CheckSummary(
        name=name,
        latest="pass",
        streak=1,
        failing_streak=0,
        failing_since=None,
        failures=0 if failed is None else 1,
        last_ran_at=NOW,
        last_failed_at=None if failed is None else NOW - timedelta(minutes=failed),
        passed={rid: NOW - timedelta(minutes=m) for rid, m in passed.items()},
    )


def test_a_pass_followed_by_a_failure_of_the_same_name_does_not_cover() -> None:
    checks = [_covering("pytest", passed={"R1": 5}, failed=2)]
    assert coverage(["R1"], checks) == {"R1": False}


def test_a_pass_after_a_failure_covers() -> None:
    checks = [_covering("pytest", passed={"R1": 2}, failed=5)]
    assert coverage(["R1", "R2"], checks) == {"R1": True, "R2": False}


def test_a_failure_of_another_name_leaves_a_requirement_covered() -> None:
    checks = [
        _covering("pytest", passed={"R1": 5}, failed=None),
        _covering("ruff", passed={}, failed=1),
    ]
    assert coverage(["R1"], checks) == {"R1": True}


def test_no_requirements_have_no_coverage() -> None:
    assert coverage([], [_covering("pytest", passed={"R1": 1}, failed=None)]) == {}


@pytest.mark.parametrize(
    ("ran_at", "stored"),
    [
        (None, NOW),
        (NOW - timedelta(days=2), NOW - timedelta(days=2)),
        (NOW - timedelta(days=31), NOW),
        (NOW + timedelta(minutes=4), NOW + timedelta(minutes=4)),
        (NOW + timedelta(minutes=6), NOW),
        (datetime(2030, 1, 1, 13, 0, tzinfo=UTC), NOW),
        (
            datetime(2030, 1, 1, 11, 0, 0, 123456, tzinfo=UTC),
            datetime(2030, 1, 1, 11, 0, 0, 123000),
        ),
    ],
)
def test_check_ran_at_keeps_a_recent_time_and_clamps_the_rest(
    ran_at: datetime | None, stored: datetime
) -> None:
    assert check_ran_at(ran_at, NOW) == stored


def test_a_derived_check_id_is_the_same_for_a_replay_and_differs_by_time() -> None:
    one = derived_check_id("r1", "pytest", "pytest -q", NOW)
    assert one == derived_check_id("r1", "pytest", "pytest -q", NOW) and len(one) == 32
    assert one != derived_check_id("r1", "pytest", "pytest -q", NOW + timedelta(milliseconds=1))
    assert one != derived_check_id("r2", "pytest", "pytest -q", NOW)


def test_touched_moves_the_activity_and_the_version_only() -> None:
    stored = {"version": 41, "doing": "x", "live_signal_at": START, "last_activity_at": START}
    row = touched(stored, NOW)
    assert row == {**stored, "version": 42, "last_activity_at": NOW, "updated_at": NOW}
