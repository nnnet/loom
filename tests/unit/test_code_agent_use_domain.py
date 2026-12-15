"""The adoption report's pure rules (`server.code.domain.agent_use`): tool kinds, net
token savings, the fold of the statements' rows, the notes, `empty_reason` and the
summary."""

from __future__ import annotations

import dataclasses
from datetime import UTC, date, datetime

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from server.code.domain import agent_use as au
from server.code.domain.clients import ALLOW_UNVERIFIED, CLIENT_IDS, HOOK_CLIENTS
from server.code.domain.hook_events import FOLLOWS
from server.code.domain.units import TOKENIZER_NOTE

WEEK = date(2026, 11, 30)
SINCE = date(2026, 11, 15)
REPOS = {"acme/api": ["ns-a", "ns-a-rel"], "acme/web": ["ns-b"]}


def funnel(
    decision: str,
    reason: str = "",
    n: int = 1,
    *,
    repo: str = "acme/api",
    client: str = "claude-code",
    tokens: int = 0,
    week: date = WEEK,
) -> au.FunnelRow:
    return au.FunnelRow(
        repo=repo,
        client=client,
        week=week,
        decision=decision,
        reason=reason,
        events=n,
        tokens=tokens,
        first_ts=datetime(2026, 12, 1, tzinfo=UTC),
    )


def answers(
    level: int,
    n: int = 1,
    *,
    tool: str = "Read",
    repo: str = "acme/api",
    client: str = "claude-code",
    size: int = 0,
    gain: int = 0,
) -> au.AnswerGroup:
    return au.AnswerGroup(
        repo=repo,
        client=client,
        week=WEEK,
        tool=tool,
        outcome_level=level,
        answers=n,
        answer_tokens=size,
        floored_gain=gain,
    )


def facts(**kw: object) -> au.NoteFacts:
    base: dict[str, object] = {
        "log_on": True,
        "reachable": True,
        "since": SINCE,
        "first_event": SINCE,
        "rows_before": 0,
        "legacy_decisions": 0,
        "sessions_visible": "all",
        "own_rows": 0,
        "shown": 1,
        "left_out": 0,
        "members_left_out": None,
    }
    return au.NoteFacts(**(base | kw))  # type: ignore[arg-type]


def fold(**kw: list[object]) -> tuple[list[au.AgentUseRow], list[au.AgentUseRow]]:
    parts: dict[str, list[object]] = {
        "funnel": [],
        "answers": [],
        "direct": [],
        "follows": [],
        "sessions": [],
    }
    return au.fold(REPOS, SINCE, **(parts | kw))  # type: ignore[arg-type]


# ---- tools ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("tool", "kind"),
    [
        ("Read", "read"),
        ("read_file", "read"),
        ("view", "read"),
        ("Grep", "search"),
        ("grep_search", "search"),
        ("search_file_content", "search"),
        ("rg", "search"),
        ("Bash:cat", "shell_read"),
        ("Shell:rg", "shell_search"),
        ("Bash:git-grep", "shell_search"),
        ("Bash", "read"),
    ],
)
def test_tool_kind(tool: str, kind: str) -> None:
    assert au.tool_kind(tool) == kind


def test_every_hook_tool_is_in_exactly_one_family() -> None:
    families = (au.READ_TOOLS, au.SEARCH_TOOLS, au.SHELL_TOOLS)
    for client in HOOK_CLIENTS.values():
        for tool in (*client.judged_tools, *client.observed_tools):
            assert sum(tool in f for f in families) == 1, (client.id, tool)


def test_only_a_tool_follow_is_not_a_checked_call() -> None:
    assert not au.is_checked("observed", "tool_follow")
    assert au.is_checked("observed", "refusal_unverified")
    assert au.is_checked("ran_locally", "tool_follow")
    assert au.is_checked("answered", "")


# ---- net tokens saved ------------------------------------------------------------


@pytest.mark.parametrize("level", [FOLLOWS.index("re_ran"), FOLLOWS.index("worked_around")])
def test_an_undone_answer_costs_its_size(level: int) -> None:
    assert (
        au.net_saved_group(outcome_level=level, tool="Read", answer_tokens=40, floored_gain=900)
        == -40
    )


def test_a_search_answer_saves_nothing_measured() -> None:
    for tool in ("Grep", "Bash:rg"):
        assert (
            au.net_saved_group(outcome_level=1, tool=tool, answer_tokens=40, floored_gain=900) == 0
        )


def test_a_read_answer_saves_its_floored_gain() -> None:
    for level in (0, 1):
        assert (
            au.net_saved_group(outcome_level=level, tool="Read", answer_tokens=40, floored_gain=0)
            == 0
        )
        assert (
            au.net_saved_group(
                outcome_level=level, tool="Bash:cat", answer_tokens=40, floored_gain=7
            )
            == 7
        )


def _one(level: int, tool: str, replaced: int, size: int, follow: int) -> int:
    """One answer's net, as the method states it."""
    if FOLLOWS[level] in ("re_ran", "worked_around"):
        return -size
    if au.tool_kind(tool) in ("search", "shell_search"):
        return 0
    return max(0, replaced - size - follow)


@settings(
    max_examples=60,
    derandomize=True,
    database=None,
    deadline=None,
    print_blob=True,
    suppress_health_check=[HealthCheck.too_slow],
)
@given(
    level=st.integers(0, 3),
    tool=st.sampled_from(["Read", "Grep", "Bash:cat", "Shell:grep", "view"]),
    each=st.lists(
        st.tuples(st.integers(0, 10**6), st.integers(0, 10**5), st.integers(0, 10**6)),
        min_size=1,
        max_size=20,
    ),
)
def test_a_groups_net_is_the_sum_of_its_answers(
    level: int, tool: str, each: list[tuple[int, int, int]]
) -> None:
    group = au.net_saved_group(
        outcome_level=level,
        tool=tool,
        answer_tokens=sum(size for _, size, _ in each),
        floored_gain=sum(max(0, r - s - f) for r, s, f in each),
    )
    assert group == sum(_one(level, tool, r, s, f) for r, s, f in each)


def test_a_client_without_verified_refusals_has_no_net() -> None:
    groups = [answers(1, gain=500)]
    assert au.client_net("claude-code", groups) == 500
    assert au.client_net("cursor", groups) is None
    assert au.client_net("unknown", groups) is None
    assert au.client_net("mcp", groups) is None


# ---- the fold -----------------------------------------------------------------------


def test_a_tool_follow_changes_neither_checked_nor_observed() -> None:
    base = [funnel("answered", n=3), funnel("observed", "refusal_unverified")]
    (row,), _ = fold(funnel=base)
    (with_follow,), _ = fold(funnel=[*base, funnel("observed", "tool_follow", n=5)])
    assert (row.checked, row.observed) == (with_follow.checked, with_follow.observed) == (4, 1)


def test_a_row_counts_its_funnel_outcomes_and_ratios() -> None:
    (row,), (total,) = fold(
        funnel=[
            funnel("answered", n=10),
            funnel("ran_locally", "modified", n=3, tokens=30),
            funnel("ran_locally", "not_indexed", n=5, tokens=10),
            funnel("no_full_answer", "index_empty", n=2),
            funnel("observed", "refusal_unverified"),
        ],
        answers=[answers(0, 6, gain=100), answers(1, 2, gain=50), answers(3, 2, size=20)],
    )
    assert (row.checked, row.eligible, row.answered, row.ran_locally) == (21, 12, 10, 8)
    assert [(r.reason, r.count, r.tokens) for r in row.ran_locally_reasons] == [
        ("not_indexed", 5, 10),
        ("modified", 3, 30),
    ]
    assert row.outcomes == au.Outcomes(followed=2, re_ran=2, none=6)
    assert row.answered_of_eligible == au.Ratio(num=10, den=12)
    assert row.answered_of_checked == au.Ratio(num=10, den=21)
    assert row.re_ran_or_worked_around == au.Ratio(num=2, den=10)
    assert row.tokens_saved_net == 100 + 50 - 20
    assert total.repo == "" and total.week == SINCE and total.checked == 21


def test_rows_order_by_repository_checked_then_client_then_week() -> None:
    rows, totals = fold(
        funnel=[
            funnel("answered", repo="acme/api", client="codex"),
            funnel("answered", n=5, repo="acme/web", client="codex"),
            funnel("answered", repo="acme/api", client="claude-code", week=date(2026, 12, 7)),
            funnel("answered", repo="acme/api", client="claude-code"),
        ]
    )
    assert [(r.repo, r.client, r.week) for r in rows] == [
        ("acme/web", "codex", WEEK),
        ("acme/api", "claude-code", WEEK),
        ("acme/api", "claude-code", date(2026, 12, 7)),
        ("acme/api", "codex", WEEK),
    ]
    assert rows[0].namespaces == ["ns-b"]
    assert [t.client for t in totals] == ["claude-code", "codex"]


def test_totals_take_distinct_sessions_from_the_per_client_rows() -> None:
    direct = [
        au.DirectCalls("acme/api", "codex", WEEK, 3, 1, 1, 2, (1, 0, 2)),
        au.DirectCalls("acme/web", "codex", WEEK, 2, 0, 0, 2, (0, 1, 0)),
        au.DirectCalls("", "codex", date(1970, 1, 1), 5, 1, 1, 3, (1, 1, 2)),
    ]
    sessions = [
        au.SessionCount("acme/api", "codex", WEEK, 2),
        au.SessionCount("acme/web", "codex", WEEK, 2),
        au.SessionCount("", "codex", date(1970, 1, 1), 3),
    ]
    follows = [au.McpFollows("acme/api", "codex", WEEK, 4, 1)]
    rows, (total,) = fold(direct=direct, sessions=sessions, follows=follows)
    assert [r.mcp.calls for r in rows] == [3, 2]
    assert (total.mcp.calls, total.mcp.sessions, total.sessions) == (5, 3, 3)
    assert (total.mcp.followed, total.mcp.fell_back) == (4, 1)
    assert total.new_ops == {"code.rename_plan": 1, "code.diagram": 1, "code.read:prefix": 2}


# ---- scope ranking --------------------------------------------------------------------


def test_labels_group_branches_by_mirror_and_tell_twins_apart() -> None:
    labels = au.repository_labels(
        [
            ("ns-a-rel", "/m/api", "acme/api"),
            ("ns-a", "/m/api", "acme/api"),
            ("fork", "/m/fork", "acme/api"),
            ("loose", "", ""),
        ]
    )
    assert labels == {
        "acme/api (fork)": ["fork"],
        "loose": ["loose"],
        "acme/api (ns-a)": ["ns-a", "ns-a-rel"],
    }


def test_keep_active_ranks_by_events_then_calls_and_drops_the_idle() -> None:
    repos = {"a": ["a1", "a2"], "b": ["b1"], "c": ["c1"], "idle": ["i1"]}
    activity = {"a1": (1, 9), "a2": (0, 0), "b1": (5, 0), "c1": (1, 20)}
    kept, left_out, capped = au.keep_active(repos, activity)
    assert list(kept) == ["b", "c", "a"]
    assert kept["a"] == ["a1"]
    assert (left_out, capped) == ([], False)


def test_keep_active_stops_at_the_scan_ceiling_but_keeps_the_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(au, "AGENT_USE_MAX_SCAN_ROWS", 100)
    repos = {"big": ["n1"], "mid": ["n2"], "small": ["n3"]}
    activity = {"n1": (150, 0), "n2": (60, 0), "n3": (1, 0)}
    kept, left_out, _ = au.keep_active(repos, activity)
    assert (list(kept), left_out) == (["big"], ["mid", "small"])


def test_keep_active_caps_repositories_and_namespaces(monkeypatch: pytest.MonkeyPatch) -> None:
    repos = {f"r{i:02d}": [f"n{i:02d}"] for i in range(60)}
    activity = {f"n{i:02d}": (i + 1, 0) for i in range(60)}
    kept, left_out, _ = au.keep_active(repos, activity)
    assert len(kept) == au.MAX_REPOSITORIES and len(left_out) == 10
    assert next(iter(kept)) == "r59"
    # The session list keeps every active repository.
    kept, left_out, _ = au.keep_active(repos, activity, max_repositories=None)
    assert (len(kept), left_out) == (60, [])
    monkeypatch.setattr(au, "MAX_SCOPE_NAMESPACES", 2)
    wide = {"one": ["x1", "x2", "x3"], "two": ["y1"]}
    counts = {"x1": (1, 0), "x2": (5, 0), "x3": (3, 0), "y1": (1, 0)}
    kept, left_out, capped = au.keep_active(wide, counts)
    assert (kept, left_out, capped) == ({"one": ["x2", "x3"]}, ["two"], True)


# ---- notes ------------------------------------------------------------------------------


def _codes(rows: list[au.AgentUseRow], totals: list[au.AgentUseRow], **kw: object) -> list[str]:
    return [n.code for n in au.build_notes(rows, totals, facts(**kw))]


def test_trace_log_off_is_noted_and_empties_the_report_first() -> None:
    assert _codes([], [], log_on=False) == ["trace_log_off"]
    assert au.empty_reason([], log_on=False, reachable=False) == "trace_log_off"
    assert au.empty_reason([], log_on=True, reachable=False) == "no_readable_repositories"
    assert au.empty_reason([], log_on=True, reachable=True) == "no_hook_events"
    rows, _ = fold(funnel=[funnel("answered")])
    assert au.empty_reason(rows, log_on=False, reachable=True) == ""
    # A session list for a caller who maintains no namespace of the scope: its own only.
    assert au.empty_reason([], log_on=True, reachable=True, maintains=False) == "no_own_sessions"
    assert au.empty_reason([], log_on=False, reachable=True, maintains=False) == "trace_log_off"
    assert au.empty_reason([], log_on=True, reachable=False, maintains=False) == (
        "no_readable_repositories"
    )


def test_no_hook_events_names_every_hook_client_and_how_to_install() -> None:
    rows, totals = fold(direct=[au.DirectCalls("acme/api", "sdk", WEEK, 1, 0, 0, 1, (0, 0, 0))])
    (note,) = au.build_notes(rows, totals, facts())
    assert note.code == "no_hook_events"
    assert "Claude Code and Codex: install or enable the Loom plugin" in note.text
    assert note.text.endswith(
        "; Cursor (Grok Build), GitHub Copilot CLI, Gemini CLI and OpenCode: "
        "loom install --client cursor|copilot|gemini|opencode."
    )
    assert _codes([], [], reachable=False) == []


def _cursor_waiting(monkeypatch: pytest.MonkeyPatch) -> None:
    """The registry with Cursor's allow output not yet confirmed by a recorded session."""
    table = dict(HOOK_CLIENTS)
    table["cursor"] = dataclasses.replace(table["cursor"], allow_verified=False)
    monkeypatch.setattr(au, "HOOK_CLIENTS", table)


def test_no_hook_events_says_why_a_waiting_client_gets_no_install_command(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _cursor_waiting(monkeypatch)
    rows, totals = fold(direct=[au.DirectCalls("acme/api", "sdk", WEEK, 1, 0, 0, 1, (0, 0, 0))])
    (note,) = au.build_notes(rows, totals, facts())
    # `loom install` writes no code hook for a client whose allow output waits.
    assert note.text.endswith(
        "; GitHub Copilot CLI, Gemini CLI and OpenCode: loom install --client "
        f"copilot|gemini|opencode; Cursor (Grok Build): {ALLOW_UNVERIFIED}."
    )


def test_mcp_without_hook_names_the_plugin_or_the_install_command() -> None:
    direct = [
        au.DirectCalls("", "codex", WEEK, 4, 0, 0, 1, (0, 0, 0)),
        au.DirectCalls("", "gemini", WEEK, 2, 0, 0, 1, (0, 0, 0)),
        au.DirectCalls("", "cursor", WEEK, 3, 0, 0, 1, (0, 0, 0)),
        au.DirectCalls("", "sdk", WEEK, 2, 0, 0, 1, (0, 0, 0)),
    ]
    rows, totals = fold(funnel=[funnel("answered")], direct=direct)
    notes = [n for n in au.build_notes(rows, totals, facts()) if n.code == "mcp_without_hook"]
    assert [(n.client, n.detail) for n in notes] == [
        ("codex", {"calls": "4"}),
        ("cursor", {"calls": "3"}),
        ("gemini", {"calls": "2"}),
    ]
    assert "install or enable the Loom plugin" in notes[0].text
    assert notes[1].text.endswith("no code hook reported: loom install --client cursor.")
    assert notes[2].text.endswith("no code hook reported: loom install --client gemini.")


def test_mcp_without_hook_names_no_command_for_a_client_whose_hook_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _cursor_waiting(monkeypatch)
    direct = [au.DirectCalls("", "cursor", WEEK, 3, 0, 0, 1, (0, 0, 0))]
    rows, totals = fold(funnel=[funnel("answered")], direct=direct)
    (note,) = [n for n in au.build_notes(rows, totals, facts()) if n.code == "mcp_without_hook"]
    assert (note.client, note.detail) == ("cursor", {"calls": "3"})
    assert note.text == (
        "Cursor (Grok Build) calls the index over MCP, but no code hook reported: "
        f"{ALLOW_UNVERIFIED}."
    )
    assert "loom install" not in note.text


def test_events_of_old_plugins_and_legacy_rows_are_noted() -> None:
    rows, totals = fold(funnel=[funnel("answered", client="unknown", n=3)])
    notes = au.build_notes(rows, totals, facts())
    (note,) = [n for n in notes if n.code == "client_unknown_events"]
    assert note.client == "unknown"
    assert note.detail == {"events": "3", "legacy_decisions": "0"}
    rows, totals = fold(funnel=[funnel("answered")])
    assert "client_unknown_events" in _codes(rows, totals, legacy_decisions=2)
    assert "client_unknown_events" not in _codes(rows, totals)


def test_data_starts_unless_older_rows_exist() -> None:
    rows, totals = fold(funnel=[funnel("answered")])
    later = date(2026, 11, 20)
    (note,) = au.build_notes(rows, totals, facts(first_event=later))
    assert (note.code, note.detail) == ("data_starts", {"first_event": "2026-11-20"})
    assert _codes(rows, totals, first_event=later, rows_before=1) == []
    assert _codes(rows, totals, first_event=SINCE) == []


def test_client_notes_follow_the_registry() -> None:
    rows, totals = fold(
        funnel=[funnel("answered", client=c) for c in ("claude-code", "codex", "cursor")]
    )
    notes = au.build_notes(rows, totals, facts())
    by_code = {(n.code, n.client) for n in notes}
    assert ("client_experimental", "cursor") in by_code
    assert ("savings_not_measured", "cursor") in by_code
    assert ("follow_by_tool_unmeasured", "cursor") in by_code
    # Codex's hook sees its MCP calls, as a recorded payload shows
    # (integrations/claude-code-plugin/tests/fixtures/hook-payloads/codex/mcp-symbol.json).
    assert ("follow_by_tool_unmeasured", "codex") not in by_code
    assert not {c for code, c in by_code if c == "claude-code"}
    experimental = next(n for n in notes if n.code == "client_experimental")
    assert experimental.detail == {"checked_versions": "3.34.14, 3.34.23"}


def test_no_own_sessions_only_for_a_reader_without_any() -> None:
    rows, totals = fold(funnel=[funnel("answered")])
    assert "no_own_sessions" in _codes(rows, totals, sessions_visible="own")
    assert "no_own_sessions" not in _codes(rows, totals, sessions_visible="own", own_rows=1)
    # Spellings that could not be read looked for no session, so none is said to be missing.
    assert "no_own_sessions" not in _codes(rows, totals, sessions_visible="own", own_rows=None)
    assert "no_own_sessions" not in _codes(rows, totals, sessions_visible="all")
    assert "no_own_sessions" not in _codes([], [], sessions_visible="own")


def test_repositories_truncated_counts_shown_and_active() -> None:
    rows, totals = fold(funnel=[funnel("answered")])
    (note,) = au.build_notes(rows, totals, facts(shown=50, left_out=4, members_left_out=2))
    assert note.code == "repositories_truncated"
    assert note.detail == {"shown": "50", "active": "54", "members_truncated": "2"}
    assert "50 most active repositories of 54" in note.text


def test_every_note_uses_a_known_code_and_no_placeholder() -> None:
    rows, totals = fold(
        funnel=[funnel("answered", client=c) for c in CLIENT_IDS if c != "dashboard"],
        direct=[au.DirectCalls("", "gemini", WEEK, 1, 0, 0, 1, (0, 0, 0))],
    )
    notes = au.build_notes(
        rows,
        totals,
        facts(
            first_event=date(2026, 11, 20), legacy_decisions=1, sessions_visible="own", left_out=1
        ),
    )
    notes += au.build_notes([], [], facts(log_on=False))
    notes += au.build_notes(
        [],
        [au.AgentUseRow.model_validate(totals[0].model_dump() | {"checked": 0, "answered": 0})],
        facts(),
    )
    assert {n.code for n in notes} <= set(au.NOTE_CODES)
    assert len({n.code for n in notes}) >= 8
    assert not [n.text for n in notes if "<" in n.text or "{" in n.text]


# ---- words ------------------------------------------------------------------------------


def test_summary_of_one_repository_and_of_many() -> None:
    _, totals = fold(
        funnel=[
            funnel("answered", n=280),
            funnel("no_full_answer", "index_empty", n=32),
            funnel("ran_locally", "modified", n=892),
        ],
        answers=[answers(3, 21), answers(0, 259)],
    )
    one = au.summary({"acme/api": ["ns-a", "ns-a-rel", "ns-x"]}, 28, totals, "")
    assert one == (
        "acme/api (3 branches), 28 days: 1,204 reads and searches checked; 280 answered "
        "from the index (280 of 312 eligible; 280 of 1,204 checked); 21 re-ran or worked "
        "around (21 of 280 answers)."
    )
    many = au.summary({f"r{i}": ["n"] for i in range(12)}, 1, totals, "")
    assert many.startswith("12 repositories, 1 day: ")


def test_summary_says_why_a_report_is_empty() -> None:
    assert "LOOM_CODE_TRACE_LOG_ENABLED" in au.summary({}, 28, [], "trace_log_off")
    assert "code.repos" in au.summary({}, 28, [], "no_readable_repositories")
    assert au.summary({}, 7, [], "no_hook_events") == (
        "No code hook events or code calls in the last 7 days."
    )


def test_method_ends_with_the_tokenizer_note() -> None:
    assert au.METHOD.startswith(au.METHOD_TEXT)
    assert au.METHOD.endswith(TOKENIZER_NOTE)


def test_the_window_is_whole_minutes() -> None:
    w = au.report_window(datetime(2026, 12, 13, 9, 41, 27, 5000, tzinfo=UTC), 28)
    assert w.until == datetime(2026, 12, 13, 9, 41, tzinfo=UTC)
    assert w.since == datetime(2026, 11, 15, 9, 41, tzinfo=UTC)
