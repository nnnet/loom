"""The statements of the run coordination page that measure use, run as the page holds
them.

Rows are written straight into the tables the statements read, for one org and a second
whose rows must change nothing, so each count is exactly the rows listed here. Every
statement runs read-only (`readonly = 1`).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from tests.integration._documented_sql import read_only_statements
from tests.integration._resources import unique_org

PAGE = "architecture/run-coordination.md"
HEADING = "Measuring use"
NS = "team"
CODE_NS = "code-acme-api"
INBOX = f"questions-{NS}"
NOW = datetime.now(UTC).replace(microsecond=0)
# Noon UTC, so two calls of one day stay on that day in the server's time zone.
NOON = NOW.replace(hour=12, minute=0, second=0)

Row = dict[str, Any]


def _ago(**delta: float) -> datetime:
    return NOW - timedelta(**delta)


def _insert(ch: Any, table: str, rows: list[Row]) -> None:
    """One insert a row, in order, so each version of a key is its own part."""
    for row in rows:
        ch.insert(table, [list(row.values())], column_names=list(row))


def _statement(index: int) -> str:
    return read_only_statements(PAGE, HEADING)[index]


def _read(ch: Any, index: int, org: str, **params: str) -> list[dict[str, Any]]:
    result = ch.query(
        _statement(index), parameters={"org": org, **params}, settings={"readonly": 1}
    )
    return [dict(zip(result.column_names, row, strict=True)) for row in result.result_rows]


def _versions() -> Callable[[], int]:
    """A rising `version`, so a later row of a key wins under FINAL."""
    counter = iter(range(1, 1_000_000))
    base = int(NOW.timestamp()) * 1_000_000
    return lambda: base + next(counter)


# --- run_state, agent_runs --------------------------------------------------------


def _run_state(org: str, run_id: str, version: int, **fields: Any) -> Row:
    row: Row = {
        "org": org,
        "namespace": NS,
        "agent": "claude-code",
        "run_id": run_id,
        "actor": "human:dev-a",
        "client": "claude-code",
        "repo_id": "",
        "branch": "",
        "status": "active",
        "live_signal_at": None,
        "last_activity_at": NOW,
        "started_at": _ago(hours=1),
        "updated_at": NOW,
        "version": version,
    }
    row.update(fields)
    return row


def _agent_run(org: str, run_id: str, version: int, status: str = "active") -> Row:
    """The `agent_runs` row a live-state row's status is read from."""
    return {
        "org": org,
        "namespace": NS,
        "agent": "claude-code",
        "run_id": run_id,
        "goal": "Fix the weekly report",
        "status": status,
        "version": version,
    }


def _write_run_states(ch: Any, org: str, other_org: str) -> None:
    v = _versions()
    _insert(
        ch,
        "loom.agent_runs",
        [
            *(_agent_run(org, rid, v()) for rid in ("cc-1", "cx-1", "py-1", "sa-1", "cc-4")),
            *(_agent_run(org, rid, v(), "completed") for rid in ("cc-2", "cc-3", "cc-4")),
            _agent_run(other_org, "cc-1", v()),
        ],
    )
    _insert(
        ch,
        "loom.run_state",
        [
            # Two versions of one run: the second reports its repository, branch and a
            # live signal, and is counted once.
            _run_state(org, "cc-1", v()),
            _run_state(org, "cc-1", v(), repo_id="0123456789", branch="feat/a", live_signal_at=NOW),
            # Active with no repository and no live signal.
            _run_state(org, "cx-1", v(), client="codex", actor="human:dev-b"),
            # Not a coding plugin's run.
            _run_state(org, "py-1", v(), client="sdk-python", actor="human:dev-e"),
            # A worker under a service account's token: an active run, not a person.
            _run_state(org, "sa-1", v(), actor="process:sa:orchestrator"),
            # Its run row closed while its live-state row still reads active: not active.
            _run_state(org, "cc-4", v(), actor="human:dev-f"),
            # Closed in the week: its person counts, the run is not active.
            _run_state(
                org,
                "cc-2",
                v(),
                status="completed",
                actor="human:dev-c",
                last_activity_at=_ago(days=2),
            ),
            # Last active before the week.
            _run_state(
                org,
                "cc-3",
                v(),
                status="completed",
                actor="human:dev-d",
                last_activity_at=_ago(days=10),
            ),
            _run_state(other_org, "cc-1", v(), repo_id="0123456789", branch="main"),
        ],
    )


def test_active_plugin_runs_and_the_people_who_run_them(ch_client: Any) -> None:
    """A run is active when its run row is, whatever its live-state row's copy says; a
    service account's run is an active run but not a person."""
    org, other_org = unique_org("run-metrics"), unique_org("run-metrics")
    _write_run_states(ch_client, org, other_org)
    assert _read(ch_client, 0, org) == [
        {"active_plugin_runs": 3, "with_repo_and_branch": 1, "without_live_signal": 2}
    ]
    assert _read(ch_client, 4, org) == [{"plugin_people": 4}]
    assert _read(ch_client, 0, other_org) == [
        {"active_plugin_runs": 1, "with_repo_and_branch": 1, "without_live_signal": 1}
    ]


# --- code_run_links, run_checks, code_pr_history ----------------------------------


def _link(org: str, repo: str, pr: int, run_id: str, version: int, **fields: Any) -> Row:
    row: Row = {
        "org": org,
        "repo_id": repo,
        "pr_number": pr,
        "namespace": NS,
        "run_id": run_id,
        "sha": f"{run_id}-{pr}".ljust(40, "0"),
        "agent": "claude-code",
        "actor": "human:dev-a",
        "client": "claude-code",
        "repo_name": f"acme/{repo}",
        "state": "linked",
        "source": "sha",
        "merged": True,
        "merged_at": _ago(days=1),
        "recorded_at": _ago(days=2),
        "version": version,
    }
    row.update(fields)
    return row


def _check(org: str, run_id: str, version: int) -> Row:
    return {
        "org": org,
        "namespace": NS,
        "agent": "claude-code",
        "run_id": run_id,
        "check_id": f"{run_id}-pytest",
        "name": "pytest",
        "result": "pass",
        "ran_at": _ago(days=2),
        "version": version,
    }


def _pr(org: str, pr: int, version: int, *, namespace: str = CODE_NS, **fields: Any) -> Row:
    row: Row = {
        "org": org,
        "namespace": namespace,
        "pr_number": pr,
        "title": f"PR {pr}",
        "merged_at": _ago(days=1),
        "tombstoned_at": None,
        "version": version,
    }
    row.update(fields)
    return row


def test_merged_pull_requests_with_a_run_by_branch_and_with_a_check(ch_client: Any) -> None:
    """A pull request counts once per repository however many runs and commits link it;
    an open one, one merged before the window, a direct push and a pending commit do not.
    A check counts only from the org's own runs."""
    org, other_org = unique_org("run-metrics"), unique_org("run-metrics")
    v = _versions()
    _insert(
        ch_client,
        "loom.code_run_links",
        [
            _link(org, "api", 10, "cc-1", v()),
            _link(org, "api", 10, "cx-1", v(), source="branch"),
            # First pending, then linked by its branch: one link.
            _link(org, "api", 11, "cc-6", v(), state="pending", merged=False, merged_at=None),
            _link(org, "api", 11, "cc-6", v(), source="branch"),
            _link(org, "api", 12, "cc-1", v(), merged=False, merged_at=None),
            _link(org, "api", 13, "cc-7", v(), merged_at=_ago(days=40)),
            _link(org, "api", 0, "cc-8", v(), state="direct", source="direct"),
            _link(org, "api", 0, "cc-9", v(), state="pending", merged=False, merged_at=None),
            _link(org, "web", 10, "cc-1", v(), merged_at=_ago(days=3)),
            _link(other_org, "api", 20, "cc-6", v()),
        ],
    )
    _insert(
        ch_client,
        "loom.run_checks",
        [_check(org, "cc-1", v()), _check(other_org, "cc-6", v())],
    )
    _insert(
        ch_client,
        "loom.code_pr_history",
        [
            _pr(org, 10, v(), title="First title"),
            _pr(org, 10, v()),
            _pr(org, 11, v(), merged_at=_ago(days=2)),
            _pr(org, 16, v(), merged_at=_ago(days=3)),
            _pr(org, 13, v(), merged_at=_ago(days=40)),
            _pr(org, 15, v(), merged_at=_ago(days=5), tombstoned_at=_ago(days=4)),
            _pr(org, 17, v(), namespace="code-acme-web"),
            _pr(other_org, 18, v()),
        ],
    )
    assert _read(ch_client, 1, org) == [
        {
            "repo_id": "api",
            "repo_name": "acme/api",
            "merged_prs_with_a_run": 2,
            "linked_by_branch": 2,
            "with_a_check": 1,
        },
        {
            "repo_id": "web",
            "repo_name": "acme/web",
            "merged_prs_with_a_run": 1,
            "linked_by_branch": 0,
            "with_a_check": 1,
        },
    ]
    assert _read(ch_client, 2, org, code_ns=CODE_NS) == [{"merged_prs": 3}]
    assert _read(ch_client, 2, other_org, code_ns=CODE_NS) == [{"merged_prs": 1}]


# --- agent_events -------------------------------------------------------------------


def _event(org: str, operation: str, subject: str, **fields: Any) -> Row:
    row: Row = {
        "ts": _ago(days=1),
        "org": org,
        "namespace": NS,
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "operation": operation,
        "request_id": uuid.uuid4().hex,
        "latency_ms": 5,
        "success": True,
        "consumer": "user",
        "subject": subject,
        "args": {},
    }
    row.update(fields)
    return row


def test_people_who_read_the_board(ch_client: Any) -> None:
    """A Runs page view and a `run.active` call that names no consumer count; the
    dashboard's badge, another page, a failed call, an old call and a service account's
    poll do not."""
    org, other_org = unique_org("run-metrics"), unique_org("run-metrics")
    runs_page = {"route": "runs"}
    _insert(
        ch_client,
        "loom.agent_events",
        [
            _event(org, "ui.vitals", "alice", consumer="loom-ui", args=runs_page),
            _event(org, "ui.vitals", "alice", consumer="loom-ui", args=runs_page),
            _event(org, "ui.vitals", "carol", consumer="loom-ui", args={"route": "tasks"}),
            _event(org, "run.active", "alice"),
            _event(org, "run.active", "bob"),
            _event(org, "run.active", "carol", consumer="loom-ui"),
            _event(org, "run.active", "dave", success=False),
            _event(org, "run.active", "erin", ts=_ago(days=10)),
            _event(org, "run.active", "sa:orchestrator", consumer="service-account"),
            _event(org, "run.active", ""),
            _event(other_org, "run.active", "frank"),
        ],
    )
    assert _read(ch_client, 3, org) == [
        {"runs_page_viewers": 1, "run_list_readers": 2, "fleet_viewers": 2}
    ]


def test_people_who_catch_up_on_two_days(ch_client: Any) -> None:
    """Two calls of one day are one day; a coding plugin's call, a service account's, a
    failed one and an old one are not counted. `loom catch-up` sends no agent or consumer,
    so the server records a person's call as agent `-`, consumer `user`."""
    org, other_org = unique_org("run-metrics"), unique_org("run-metrics")
    yesterday, three_days_ago = NOON - timedelta(days=1), NOON - timedelta(days=3)
    ui, cli = {"consumer": "loom-ui"}, {"consumer": "user"}
    _insert(
        ch_client,
        "loom.agent_events",
        [
            _event(org, "code.catch_up", "alice", ts=yesterday, **ui),
            _event(org, "code.catch_up", "alice", ts=three_days_ago, **cli),
            _event(org, "code.catch_up", "bob", ts=yesterday, **cli),
            _event(org, "code.catch_up", "bob", ts=yesterday + timedelta(seconds=1), **cli),
            _event(org, "code.catch_up", "carol", ts=yesterday, **ui),
            _event(org, "code.catch_up", "carol", ts=yesterday + timedelta(seconds=2), **ui),
            _event(
                org,
                "code.catch_up",
                "dave",
                ts=three_days_ago,
                agent="claude-code",
                consumer="claude-code",
            ),
            _event(
                org,
                "code.catch_up",
                "dave",
                ts=yesterday,
                agent="claude-code",
                consumer="claude-code",
            ),
            _event(org, "code.catch_up", "erin", ts=NOON - timedelta(days=40), **ui),
            _event(org, "code.catch_up", "erin", ts=yesterday, **ui),
            _event(org, "code.catch_up", "frank", ts=yesterday, success=False, **ui),
            _event(
                org,
                "code.catch_up",
                "sa:orchestrator",
                ts=yesterday,
                consumer="service-account",
            ),
            _event(
                org,
                "code.catch_up",
                "sa:orchestrator",
                ts=three_days_ago,
                consumer="service-account",
            ),
            _event(other_org, "code.catch_up", "gina", ts=yesterday, **ui),
            _event(other_org, "code.catch_up", "gina", ts=three_days_ago, **ui),
        ],
    )
    assert _read(ch_client, 6, org) == [{"repeat_people": 1, "people": 4}]
    assert _read(ch_client, 6, other_org) == [{"repeat_people": 1, "people": 1}]


# --- tasks --------------------------------------------------------------------------


def _question(
    org: str,
    version: int,
    status: str,
    *,
    task_id: str = "",
    asked: datetime | None = None,
    took: int = 0,
    outcome: dict[str, Any] | None = None,
    addressed_to: str = "",
    **fields: Any,
) -> Row:
    asked = asked or _ago(hours=2)
    row: Row = {
        "org": org,
        "inbox": INBOX,
        "namespace": NS,
        "task_id": task_id or str(uuid.uuid4()),
        "kind": "question",
        "status": status,
        "title": "Which retry policy should the billing job use?",
        "brief": json.dumps({"run_id": "cc-1", "run_namespace": NS, "addressed_to": addressed_to}),
        "from_agent": "claude-code",
        "outcome": json.dumps(outcome or {}),
        "created_at": asked,
        "updated_at": asked + timedelta(seconds=took),
        "version": version,
        "is_deleted": 0,
    }
    row.update(fields)
    return row


def test_questions_settled_open_answered_over_mcp_and_the_time_to_answer(ch_client: Any) -> None:
    """A settled question is neither an MCP answer nor timed, whatever its precedent's
    `answered_via`; a question for anyone answered over MCP is not one for a person; a
    question with two versions counts once, in its later status."""
    org, other_org = unique_org("run-metrics"), unique_org("run-metrics")
    v = _versions()
    settled = {"settled_by_precedent": True, "answered_via": "cli"}
    revised = str(uuid.uuid4())
    _insert(
        ch_client,
        "loom.tasks",
        [
            _question(org, v(), "done", outcome=settled, addressed_to="human:alice"),
            _question(
                org,
                v(),
                "done",
                outcome={"settled_by_precedent": True, "answered_via": "mcp"},
                addressed_to="human:carol",
            ),
            _question(org, v(), "done", took=600, outcome={"answered_via": "dashboard"}),
            _question(org, v(), "done", took=900, outcome={"answered_via": "cli"}),
            _question(
                org,
                v(),
                "done",
                took=1200,
                outcome={"answered_via": "mcp"},
                addressed_to="human:bob",
            ),
            _question(org, v(), "done", took=1800, outcome={"answered_via": "mcp"}),
            _question(org, v(), "blocked", asked=_ago(days=2)),
            _question(org, v(), "blocked", asked=_ago(hours=1)),
            _question(org, v(), "cancelled"),
            _question(org, v(), "blocked", task_id=revised, asked=_ago(hours=6)),
            _question(
                org,
                v(),
                "done",
                task_id=revised,
                asked=_ago(hours=6),
                took=300,
                outcome={"answered_via": "cli"},
            ),
            # Asked before the window, deleted, and a task that is not a question.
            _question(org, v(), "done", asked=_ago(days=40), took=60, outcome=settled),
            _question(org, v(), "done", took=60, outcome=settled, is_deleted=1),
            _question(org, v(), "todo", inbox="work", kind="bug"),
            _question(
                other_org,
                v(),
                "done",
                took=30,
                outcome={"answered_via": "mcp"},
                addressed_to="human:bob",
            ),
        ],
    )
    assert _read(ch_client, 5, org) == [
        {
            "asked": 10,
            "settled_by_precedent": 2,
            "open_over_a_day": 1,
            "mcp_answers_to_a_person": 1,
            "median_seconds_to_answer": 900,
        }
    ]
    assert _read(ch_client, 5, other_org)[0]["mcp_answers_to_a_person"] == 1
