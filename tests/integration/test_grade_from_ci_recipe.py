"""The guide "Grade runs from CI" against a live Loom + ClickHouse.

One made-up session is played as a coding-agent plugin's hooks play it: a fact in the
team namespace, a run opened in the person's namespace under an id built from the session
id, one startup context pack that names the run and the session, and the close with no
outcome. The test then runs every `$ loom call` line the guide prints, in the page's
order and word for word, so a renamed field, a changed role or a changed count on the
page fails here. The names are the guide's own, in a fresh org.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, NamedTuple

import httpx
import pytest

from tests.integration._eventually import eventually
from tests.integration._guide_commands import LoomCall, filled, printed_calls
from tests.integration._resources import past_rate_limit, unique_org

pytestmark = pytest.mark.asyncio

GUIDE = "docs/guides/grade-runs-from-ci.md"
HOME, TEAM = "alice-home", "team-metrics"
KEY, SESSION, RUN = "metric/active-users", "build-4821", "cc-build-4821"
REF = "https://ci.example.com/builds/4821"
NO_GRADES = {"pass": 0, "fail": 0, "ungraded": 0}


class _Calls(NamedTuple):
    """The guide's `$ loom call` lines, in the page's order, each named for what it does."""

    by_marker: list[str]  # run.list
    grade: list[str]  # run.grade
    check_grade: list[str]  # run.list
    revisions: list[str]  # run.revision_runs
    find_runs: list[str]  # run.list, in "Post checks from CI"
    post_check: list[str]  # run.progress
    ungraded: list[str]  # run.list


class _Session:
    """The session `build-4821` of a fresh org, opened and with its fact served, and the
    guide's commands by op and by name."""

    def __init__(self, client: httpx.AsyncClient, token: str, org: str, loom: LoomCall) -> None:
        self.client, self.token, self.org, self.loom = client, token, org, loom
        self.calls = _Calls(*printed_calls(GUIDE))

    async def post(self, op: str, namespace: str, **body: Any) -> dict[str, Any]:
        r = await past_rate_limit(
            lambda: self.client.post(
                f"/v1/{op}",
                json={"org": self.org, "namespace": namespace, "agent": "coder", **body},
                headers={"Authorization": f"Bearer {self.token}"},
            )
        )
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return dict(r.json())

    async def open(self, ch: Any) -> None:
        """The fact, the run a hook opens at the first prompt, and the session-start pack,
        whose receipt is written after its answer."""
        await self.post(
            "memory.set",
            TEAM,
            memory_key=KEY,
            value="Accounts that signed in within 28 days.",
        )
        goal = f"Fix the weekly report of {SESSION}"
        begun = await self.post("run.begin", HOME, run_id=RUN, session_id=SESSION, goal=goal)
        assert begun["run_id"] == RUN
        await self.post("context.pack", TEAM, mode="startup", run_id=RUN, session_id=SESSION)

        async def served() -> bool:
            rows = ch.query(
                "SELECT count() FROM loom.read_receipts WHERE org = {org:String}"
                " AND namespace = {ns:String} AND item_key = {key:String}"
                " AND run_id = {run:String}",
                parameters={"org": self.org, "ns": TEAM, "key": KEY, "run": RUN},
            ).result_rows
            return int(rows[0][0]) > 0

        await eventually(served, description=f"the pack's receipt of {KEY} under {RUN}")

    async def close(self) -> None:
        """The close a hook sends at the session's end: no outcome, no memory relied on."""
        await self.post(
            "run.complete", HOME, run_id=RUN, session_id=SESSION, status="completed", outcome="none"
        )

    def line(self, op: str) -> list[str]:
        """The one command of the guide that calls `op`."""
        (only,) = [line for line in self.calls if line[1] == op]
        return only


@pytest.fixture
async def session(
    control_plane_url: str,
    mint_test_token: Any,
    ch_client: Any,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
):
    org = unique_org("recipe")
    token = mint_test_token(
        org=org, namespaces=[HOME, TEAM], roles=["writer"], subject="sa:pipeline"
    )
    loom = LoomCall(control_plane_url, token, monkeypatch, tmp_path, capsys)
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as client:
        played = _Session(client, token, org, loom)
        await played.open(ch_client)
        yield played


async def test_the_recipe_grades_a_sessions_run_and_the_revision_read_shows_it(
    session: _Session,
) -> None:
    await session.close()
    calls = session.calls
    assert [line[1] for line in calls] == [
        "run.list",
        "run.grade",
        "run.list",
        "run.revision_runs",
        # Post checks from CI, run by test_a_check_from_ci_lands_on_the_closed_run_once.
        "run.list",
        "run.progress",
        "run.list",
    ]
    by_marker, graded, checked, revisions, ungraded = [
        await session.loom.run(line)
        for line in (
            calls.by_marker,
            calls.grade,
            calls.check_grade,
            calls.revisions,
            calls.ungraded,
        )
    ]

    # The marker in the first prompt finds the run.
    assert by_marker["runs"] == [{"run_id": RUN, "session_id": SESSION, "status": "completed"}]
    assert (graded["graded"], graded["run_ids"], graded["skipped_active"]) == (1, [RUN], 0)
    assert graded["unchanged"] == 0
    assert checked["runs"] == [
        {
            "run_id": RUN,
            "status": "completed",
            "grade": "pass",
            "grade_source": "ci",
            "grade_ref": REF,
        }
    ]

    assert revisions["found"] is True
    (revision,) = revisions["revisions"]
    assert (revision["runs"], revision["runs_readable"], revision["runs_elsewhere"]) == (1, 1, 0)
    assert revision["grades"] == {**NO_GRADES, "pass": 1}
    (listed,) = revision["runs_listed"]
    assert (listed["namespace"], listed["run_id"], listed["grade"], listed["grade_source"]) == (
        HOME,
        RUN,
        "pass",
        "ci",
    )
    # The session's one run is graded, so no closed run is owed a verdict.
    assert ungraded["runs"] == []


async def test_without_the_runs_namespace_the_run_counts_elsewhere(session: _Session) -> None:
    await session.close()
    assert (await session.loom.run(session.line("run.grade")))["graded"] == 1

    item_alone = [
        arg for arg in session.line("run.revision_runs") if not arg.startswith("run_namespaces")
    ]
    answer = await session.loom.run(item_alone)

    assert answer["found"] is True
    (revision,) = answer["revisions"]
    assert (revision["runs"], revision["runs_readable"], revision["runs_elsewhere"]) == (1, 0, 1)
    assert revision["grades"] == NO_GRADES
    assert revision["runs_listed"] == []


async def test_an_open_run_is_skipped_and_the_answer_says_so(session: _Session) -> None:
    answer = await session.loom.run(session.line("run.grade"))

    assert (answer["graded"], answer["run_ids"]) == (0, [])
    assert (answer["skipped_active"], answer["unchanged"]) == (1, 0)


async def test_a_check_from_ci_lands_on_the_closed_run_once(session: _Session) -> None:
    """The section on checks from CI: its list finds the session's closed run, and its
    check, posted twice as a re-run of the job would, is stored once with the requirement
    it names."""
    await session.close()
    found = await session.loom.run(session.calls.find_runs)
    assert found["runs"] == [{"run_id": RUN, "status": "completed"}]
    line = filled(session.calls.post_check, {"run_id": RUN})
    for _ in range(2):
        assert (await session.loom.run(line))["checks_recorded"] == 1

    run = await session.post("run.get", HOME, run_id=RUN)
    (check,) = run["check_runs"]
    assert (check["check_id"], check["result"], check["source"]) == (
        "build-4821-pytest",
        "pass",
        "ci",
    )
    assert (check["requirement"], check["actor"]) == ("R2", "process:sa:pipeline")
