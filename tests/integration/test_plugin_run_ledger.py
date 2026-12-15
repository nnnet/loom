"""The coding plugins report a run's repository, branch, live state, checks, commits and pull
request. One coding session of each plugin
(`integrations/claude-code-plugin/tests/e2e/run-ledger-session.mjs`) prompts, meets a
permission prompt, runs the tests three times (failing twice, then passing), commits, opens a
pull request and replies; after each step `run.get` reads the run.

A second session of each plugin, under a person's token on a server that checks bearers,
starts where agents asked that person and a teammate questions: the person is told of their
own alone, and under Claude Code the answer they give to the agent's question in the session
is recorded as their decision on the run.

A decision the agent records through the plugin's MCP entry, which sends the plugin's run
in `X-Loom-Run-Id`, carries that run when it is the caller's own active run, and the MCP
session's run otherwise.

Runs against a real Control Plane + ClickHouse (LOOM_BASE_URL, LOOM_CH_*), with node and
git on PATH for the plugin sessions.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from server.code.domain.index.remote import repo_id_of
from tests.integration._eventually import wait_until
from tests.integration._resources import auth_on_sync, ch_client_from_env, ch_target, unique_org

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


# ------------------------------------------------------------------ questions


TEAM = "asking-team"
MAYA, SAM = "maya@loom.test", "sam@loom.test"
OPTIONS = [
    {"id": "a", "label": "Pin the runner image", "why": "it drifted twice"},
    {"id": "b", "label": "Float on the latest tag", "why": "fewer bumps"},
]


def _call(url: str, token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
    r = httpx.post(
        f"{url}/v1/{op}",
        json=body,
        headers={"Authorization": f"Bearer {token}"},
        timeout=60.0,
        trust_env=False,
    )
    assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:500]}"
    out: dict[str, Any] = r.json()
    return out


def _ask_from_a_run(url: str, token: str, org: str, who: str, count: int) -> None:
    """`count` open questions from a run of the person's own token: theirs to answer."""
    run_id = f"seed-{who}-{os.urandom(4).hex()}"
    ident = {"org": org, "namespace": TEAM, "agent": "seed"}
    _call(url, token, "run.begin", {**ident, "run_id": run_id, "goal": "Ask the person"})
    for n in range(count):
        asked = _call(
            url,
            token,
            "question.ask",
            {
                **ident,
                "run_id": run_id,
                "question": f"Which runner image does deploy job {n} of {who} use?",
                "options": OPTIONS,
                "recommended": "a",
                "force": True,
            },
        )
        assert asked["status"] == "open" and asked["addressed_to"] == f"human:{who}", asked


@pytest.fixture(scope="module", params=["claude-code", "codex"])
def questions(
    request: pytest.FixtureRequest, control_plane_url: str, tmp_path_factory: Any
) -> dict[str, Any]:
    from server.auth.jwt import mint_token

    node = shutil.which("node")
    if not node or not shutil.which("git"):
        pytest.skip("the plugin session needs node and git on PATH")
    if not auth_on_sync(control_plane_url):
        pytest.skip("needs a server that enforces auth (LOOM_AUTH_REQUIRED=true)")
    plugin = request.param
    org = unique_org("asked")

    def person(subject: str) -> str:
        return mint_token(
            subject=subject,
            org=org,
            namespaces=[TEAM],
            roles=["writer"],
            ttl_seconds=900,
            is_service_account=False,
        )

    admin = mint_token(
        subject="ci-admin",
        org=org,
        namespaces=["*"],
        roles=["org_admin", "admin", "writer"],
        ttl_seconds=900,
    )
    # A team namespace someone else owns, whose recording nobody turned on.
    _call(
        control_plane_url,
        admin,
        "namespace.register",
        {"org": org, "namespace": TEAM, "owner_email": "owner@loom.test"},
    )
    maya = person(MAYA)
    _ask_from_a_run(control_plane_url, maya, org, MAYA, 2)
    _ask_from_a_run(control_plane_url, person(SAM), org, SAM, 3)
    report = tmp_path_factory.mktemp(f"questions-{plugin}") / "report.json"
    env = {"PATH": os.environ["PATH"], "LOOM_API_KEY": maya}
    if "SystemRoot" in os.environ:
        env["SystemRoot"] = os.environ["SystemRoot"]
    args = ["--plugin", plugin, "--server", control_plane_url, "--org", org]
    args += ["--namespace", TEAM, "--scenario", "questions", "--report", str(report)]
    done = subprocess.run(
        [node, str(DRIVER), *args], env=env, capture_output=True, text=True, timeout=300
    )
    assert done.returncode == 0, done.stderr[-4000:]
    return {"plugin": plugin, "org": org, **json.loads(report.read_text())}


def _notices(session: dict[str, Any]) -> list[str]:
    """The notice each start showed the person, in order: Claude Code's `systemMessage`,
    Codex's `Tell the user once:` line."""
    out = []
    for start in session["starts"]:
        if session["plugin"] == "claude-code":
            if start.startswith("{"):
                out.append(json.loads(start).get("systemMessage", ""))
        else:
            out += [
                line.removeprefix("Tell the user once: ")
                for line in start.splitlines()
                if line.startswith("Tell the user once: ")
            ]
    return [n for n in out if n]


def _agent_context(session: dict[str, Any]) -> str:
    """What the starts gave the agent, without the notices."""
    parts = []
    for start in session["starts"]:
        if start.startswith("{"):
            parts.append(json.loads(start)["hookSpecificOutput"]["additionalContext"])
        else:
            parts += [line for line in start.splitlines() if not line.startswith("Tell the user")]
    return "\n".join(parts)


def test_the_person_is_told_of_their_own_questions_and_the_agent_of_none(
    questions: dict[str, Any],
) -> None:
    notices = _notices(questions)
    where = "questions-asking-team"
    told = (
        f"2 agent questions for you in {where}: answer them in the Loom dashboard or with "
        "`loom questions`."
        if questions["plugin"] == "claude-code"
        else f"2 agent questions for you in {where}: answer them in the Loom dashboard."
    )
    assert told in notices, notices
    # Sam's three never count, and the agent's own lines leave the question inbox out.
    assert not any("5 agent questions" in n or "3 agent questions" in n for n in notices)
    assert where not in _agent_context(questions)


def test_an_answer_in_the_session_is_the_persons_decision_on_the_run(
    questions: dict[str, Any],
) -> None:
    if questions["plugin"] != "claude-code":
        pytest.skip("Codex has no question tool of its own")
    notices = _notices(questions)
    capture = [n for n in notices if n.startswith("Loom records the answers you give")]
    assert capture == [
        "Loom records the answers you give to an agent's questions in your sessions as team "
        "decisions every reader of asking-team sees, also while conversation recording is off. "
        "Turn this off with the plugin option capture_asked_decisions."
    ], notices
    [decision] = questions["decisions"]["asked"]
    assert (decision["category"], decision["outcome"]) == ("question", "Exponential backoff")
    assert decision["scenario"] == "Which retry policy should the export job use?"
    assert decision["alternatives"] == ["Fixed 30 s: simpler to reason about"]
    assert decision["answered_via"] == "in_session"
    assert decision["addressed_to"] == f"human:{MAYA}"
    assert decision["run_id"] == questions["run_id"]
    # The body named no person: the server set them from the run.
    sent = [
        json.loads(r["body"]) for r in questions["requests"] if r["path"] == "/v1/decision.record"
    ]
    assert len(sent) == 1 and "addressed_to" not in sent[0] and "user_id" not in sent[0]
    # A team decision, filed under no session: one live row under its key.
    assert (sent[0]["decision_maker"], sent[0]["session_id"]) == ("", "-")


DECISION = {
    "category": "storage",
    "scenario": "where the session cache lives",
    "reasoning": "one process reads it",
    "outcome": "a process-local TTL cache",
    "alternatives": ["a shared table, because every read would cross the network"],
}


def _http(c: httpx.Client, token: str, op: str, **body: Any) -> dict[str, Any]:
    r = c.post(f"/v1/{op}", json=body, headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200, r.text[:400]
    answer: dict[str, Any] = r.json()
    return answer


def _begun(c: httpx.Client, token: str, org: str, ns: str) -> str:
    """A run the token's principal begins over HTTP, as the plugin's hook does."""
    run_id = f"cc-{uuid.uuid4().hex}"
    _http(
        c,
        token,
        "run.begin",
        org=org,
        namespace=ns,
        agent="claude-code",
        run_id=run_id,
        goal="fix f1",
    )
    return run_id


def _recorded_over_mcp(c: httpx.Client, token: str, claim: str) -> str:
    """`decision.record` on the plugin's MCP entry, naming no run, with `claim` in the
    run header. Returns the decision's key."""
    request = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "loom_decision_record", "arguments": DECISION},
    }
    headers = {
        "Authorization": f"Bearer {token}",
        "Mcp-Session-Id": uuid.uuid4().hex,
        "X-Loom-Run-Id": claim,
        "Accept": "application/json, text/event-stream",
    }
    r = c.post("/mcp?toolset=coding&schema_profile=plugin", json=request, headers=headers)
    assert r.status_code == 200 and "error" not in r.json(), r.text[:400]
    result = r.json()["result"]
    assert result["isError"] is False, result
    key: str = result["structuredContent"]["memory_key"]
    return key


def test_mcp_decision_record_carries_the_claimed_run(
    control_plane_url: str, mint_test_token: Any
) -> None:
    org, ns = unique_org("claimed-run"), "ledger"
    token = mint_test_token(
        org=org,
        namespaces=[ns],
        roles=["writer"],
        subject=f"maya-{uuid.uuid4().hex[:6]}",
        ttl_seconds=900,
    )
    with httpx.Client(base_url=control_plane_url, timeout=30) as c:
        run_id = _begun(c, token, org, ns)
        key = _recorded_over_mcp(c, token, run_id)

        def listed() -> list[tuple[str, str]]:
            got = _http(c, token, "run.get", org=org, namespace=ns, run_id=run_id)
            return [(d["memory_key"], d["run_id"]) for d in got["decisions"]]

        assert wait_until(listed, description="the run's decisions") == [(key, run_id)]


def test_mcp_decision_record_ignores_another_persons_run(
    control_plane_url: str, mint_test_token: Any
) -> None:
    from server.tasks.domain.session_runs import is_reserved_run_id

    org, ns = unique_org("claimed-run"), "ledger"
    maya, omar = (
        mint_test_token(
            org=org,
            namespaces=[ns],
            roles=["writer"],
            subject=f"{name}-{uuid.uuid4().hex[:6]}",
            ttl_seconds=900,
        )
        for name in ("maya", "omar")
    )
    with httpx.Client(base_url=control_plane_url, timeout=30) as c:
        omars_run = _begun(c, omar, org, ns)
        key = _recorded_over_mcp(c, maya, omars_run)

        def recorded() -> list[str]:
            found = _http(c, maya, "decision.precedents", org=org, namespace=ns, query="cache")
            return [p["run_id"] for p in found["precedents"] if p["memory_key"] == key]

        (stamped,) = wait_until(recorded, description="the decision reads back")
        assert is_reserved_run_id(stamped) and stamped.startswith("mcp-")
        got = _http(c, omar, "run.get", org=org, namespace=ns, run_id=omars_run)
        assert got["decisions"] == []
