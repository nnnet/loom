"""The coding plugins report a run's repository, branch, live state, checks, commits and pull
request. One coding session of each plugin
(`integrations/claude-code-plugin/tests/e2e/run-ledger-session.mjs`) prompts, meets a
permission prompt, runs the tests three times (failing twice, then passing), commits, opens a
pull request and replies; after each step `run.get` reads the run.

Runs against a real Control Plane + ClickHouse (LOOM_BASE_URL, LOOM_CH_*), with node and
git on PATH.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from server.code.domain.index.remote import repo_id_of
from tests.integration._resources import ch_client_from_env, ch_target, unique_org

ROOT = Path(__file__).resolve().parents[2]
DRIVER = ROOT / "integrations/claude-code-plugin/tests/e2e/run-ledger-session.mjs"
ORIGIN = "https://github.com/loom-e2e/app.git"


@pytest.fixture(scope="module", params=["claude-code", "codex"])
def session(
    request: pytest.FixtureRequest, control_plane_url: str, tmp_path_factory: Any
) -> dict[str, Any]:
    from server.auth.jwt import mint_token

    node = shutil.which("node")
    if not node or not shutil.which("git"):
        pytest.skip("the plugin session needs node and git on PATH")
    ch_target()  # skips without LOOM_CH_HOST
    plugin = request.param
    org, namespace = unique_org("runledger"), "ledger"
    token = mint_token(
        subject=f"ledger-{plugin}",
        org=org,
        namespaces=[namespace],
        roles=["writer"],
        ttl_seconds=900,
    )
    report = tmp_path_factory.mktemp(plugin) / "report.json"
    env = {"PATH": os.environ["PATH"], "LOOM_API_KEY": token}
    if "SystemRoot" in os.environ:
        env["SystemRoot"] = os.environ["SystemRoot"]
    args = ["--plugin", plugin, "--server", control_plane_url, "--org", org]
    args += ["--namespace", namespace, "--scenario", "ledger", "--report", str(report)]
    done = subprocess.run(
        [node, str(DRIVER), *args], env=env, capture_output=True, text=True, timeout=300
    )
    assert done.returncode == 0, done.stderr[-4000:]
    return {"plugin": plugin, "org": org, **json.loads(report.read_text())}


def test_the_prompt_reports_the_checkout_and_an_open_turn(session: dict[str, Any]) -> None:
    state = session["states"]["prompt"]
    assert state, f"{session['plugin']}: run.get found no state for {session['run_id']}"
    assert state["repo_id"] == repo_id_of(ORIGIN)
    assert state["branch"] == "fix/f1"
    assert len(state["head_sha"]) == 40 and len(state["base_commit"]) == 40
    assert state["head_sha"] != state["base_commit"]
    assert state["live_signal_at"]
    assert state["turn_open"] is True
    assert state["state"] == "working"


def test_a_permission_prompt_waits_on_the_person_until_the_next_tool_call(
    session: dict[str, Any],
) -> None:
    states = session["states"]
    assert states["permission"]["waiting"] == "permission"
    assert states["permission"]["state"] == "waiting_on_person"
    assert states["tool"]["waiting"] == ""
    assert states["tool"]["last_action"] == "ran pytest"


def test_each_test_run_is_a_check_and_the_close_adds_none(session: dict[str, Any]) -> None:
    plugin = session["plugin"]
    first = session["checks"]["tool"]["check_runs"]
    assert [(c["name"], c["result"]) for c in first] == [("pytest", "fail")], plugin
    after = session["checks"]["checks"]
    assert [c["name"] for c in after["checks"]] == ["pytest"], plugin
    summary = after["checks"][0]
    assert (summary["latest"], summary["streak"], summary["failures"]) == ("pass", 1, 2), plugin
    runs = after["check_runs"]
    # Newest first; the name carries no argument and the summary is the runner's line.
    assert [c["result"] for c in runs] == ["pass", "fail", "fail"], plugin
    assert {c["name"] for c in runs} == {"pytest"}
    assert {c["source"] for c in runs} == {"hook"}
    assert runs[0]["summary"] == "3 passed in 0.02s"
    assert runs[1]["summary"] == "1 failed, 2 passed in 0.03s"
    assert {c["command"] for c in runs} == {"python3 -m pytest -q"}
    # The close sends the three again under their ids, and the run still holds three.
    closes = [json.loads(r["body"]) for r in session["requests"] if r["path"] == "/v1/run.complete"]
    assert len(closes) == 1, plugin
    assert sorted(c["check_id"] for c in closes[0]["checks"]) == sorted(c["check_id"] for c in runs)
    end = session["checks"]["end"]
    assert len(end["check_runs"]) == 3, plugin
    assert (end["checks"][0]["latest"], end["checks"][0]["failures"]) == ("pass", 2)


def test_the_reply_ends_the_turn_and_says_nothing_of_it_with_recording_off(
    session: dict[str, Any],
) -> None:
    state = session["states"]["stop"]
    assert state["turn_open"] is False
    assert state["reason"] == "turn_ended"
    assert state["doing"] == ""
    # The plugin printed nothing at the permission prompt: a printed answer decides it.
    assert session["outputs"].get("PermissionRequest", "") == ""


def test_no_report_carries_the_reply_and_no_ledger_row_stores_it(session: dict[str, Any]) -> None:
    nonce = session["nonce"]
    for r in session["requests"]:
        if r["path"] == "/v1/run.progress":
            assert nonce not in r["body"], r["body"]
    ch = ch_client_from_env()
    try:
        rows = ch.query(
            "SELECT count() FROM loom.agent_events WHERE org = {org:String} "
            "AND arrayExists(v -> position(v, {nonce:String}) > 0, mapValues(args))",
            parameters={"org": session["org"], "nonce": nonce},
        ).result_rows
    finally:
        ch.close()
    assert rows == [(0,)]


def test_a_commit_and_a_pull_request_link_to_the_run(session: dict[str, Any]) -> None:
    plugin, codes = session["plugin"], session["codes"]
    assert codes["checks"]["commits"] == [], plugin
    made = codes["commit"]["commits"]
    assert [(c["branch"], c["subject"], c["state"]) for c in made] == [
        ("fix/f1", "Return two from f1", "pending")
    ], plugin
    sha = made[0]["sha"]
    assert len(sha) == 40 and made[0]["repo_id"] == repo_id_of(ORIGIN)
    assert [p["sha"] for p in codes["commit"]["pending"]] == [sha]
    assert session["states"]["commit"]["head_sha"] == sha
    # The pull request the call printed, in the run's repository, takes the pending commit
    # on its branch.
    pr = codes["pr"]
    assert [(p["pr_number"], p["source"]) for p in pr["prs"]] == [(7, "explicit")], plugin
    assert [(c["sha"], c["pr_number"], c["state"], c["source"]) for c in pr["commits"]] == [
        (sha, 7, "linked", "explicit")
    ]
    assert session["states"]["pr"]["last_action"] == "ran gh pr"
    # The close sends the commit again, which adds no row.
    closes = [json.loads(r["body"]) for r in session["requests"] if r["path"] == "/v1/run.complete"]
    assert [c["sha"] for c in closes[0]["commits"]] == [sha], plugin
    assert [c["sha"] for c in codes["end"]["commits"]] == [sha]


def test_run_active_finds_the_closed_run_by_its_pull_request(session: dict[str, Any]) -> None:
    active = session["active"]
    if "pr_number" in (active.get("ignored_args") or []):
        pytest.skip("this server's run.active does not take pr_number")
    assert [r["run_id"] for r in active["runs"]] == [session["run_id"]], session["plugin"]
    assert active["runs"][0]["closed_at"]
