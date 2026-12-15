"""`loom agent-use` (the Python SDK's command): what it sends, the one line per repository
it prints, and when it exits 1 or 2.

The server is an `httpx.MockTransport` that records each body. These fail when a
repository's rows of several clients and weeks print as more than one line or do not add
up, when "not measured" shows for a repository with a measured row, and when a refusal
or a usage error exits 0.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_agent_use

from server.cli.login import SDK_COMMANDS
from server.code.domain.clients import CLIENT_IDS
from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.test_cli_curator import _wired


def _row(repo: str, client: str, week: str, **kw: Any) -> dict[str, Any]:
    checked, answered, eligible, undone = kw["counts"]
    return {
        "repo": repo,
        "namespaces": [f"code-{repo.rsplit('/', 1)[-1]}"],
        "client": client,
        "week": week,
        "checked": checked,
        "answered_of_eligible": {"num": answered, "den": eligible},
        "re_ran_or_worked_around": {"num": undone, "den": answered},
        "tokens_saved_net": kw.get("saved"),
    }


REPORT = {
    "summary": "2 repositories, 28 days: 1,200 reads and searches checked.",
    "scope": "readable",
    "rows": [
        _row("acme/app", "claude-code", "2026-11-30", counts=(500, 200, 210, 8), saved=41_000),
        _row("acme/app", "claude-code", "2026-12-07", counts=(300, 60, 60, 3), saved=20_200),
        _row("acme/app", "codex", "2026-12-07", counts=(100, 20, 30, 1)),
        _row("acme/billing", "codex", "2026-12-07", counts=(300, 30, 40, 3)),
    ],
    "totals": [],
    "notes": [
        {"code": "savings_not_measured", "client": "codex", "text": "Not measured for Codex."},
        {"code": "data_starts", "client": "", "text": "Data starts at 2026-11-20."},
    ],
    "method": "Est. tokens saved (net): how it is counted.",
}


class _Server:
    """Answers every call with `reply` (a body, or a `(status, body)` pair) and records
    the bodies sent."""

    def __init__(self, reply: Any) -> None:
        self.reply = reply
        self.sent: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/code.agent_use"
        self.sent.append(json.loads(request.content))
        status, answer = self.reply if isinstance(self.reply, tuple) else (200, self.reply)
        return httpx.Response(status, json=answer)


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Callable[[Any], _Server]:
    def wire(reply: Any) -> _Server:
        return _wired(monkeypatch, tmp_path, _Server(reply))

    return wire


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli.main(["agent-use", *argv])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_the_command_is_registered_and_offers_the_servers_clients() -> None:
    assert "agent-use" in cli.COMMANDS and "agent-use" in SDK_COMMANDS
    assert cli_agent_use.CLIENT_IDS == CLIENT_IDS


def test_one_line_per_repository_adds_up_its_clients_and_weeks(wired, capsys) -> None:
    server = wired(REPORT)
    code, out, err = _run(capsys, "--org", "acme")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "2 repositories, 28 days: 1,200 reads and searches checked.",
        "",
        "REPO          CHECKED  ANSWERED (OF ELIGIBLE)  RE-RAN OR WORKED AROUND (OF ANSWERS)  "
        "EST. TOKENS SAVED",
        "acme/app          900  280 of 300              12 of 280                                "
        "        61,200",
        "acme/billing      300  30 of 40                3 of 30                                  "
        "  not measured",
        "",
        "Notes:",
        "Not measured for Codex.",
        "Data starts at 2026-11-20.",
        "",
        "Est. tokens saved (net): how it is counted.",
    ]
    (body,) = server.sent
    assert body["org"] == "acme" and body["since_days"] == 28
    # Every repository the caller reads: no namespace (the SDK leaves out a "" one).
    assert "namespace" not in body
    assert (body["branch"], body["repo_group"], body["client"]) == ("", "", "")


def test_the_scope_and_filters_reach_the_request(wired, capsys) -> None:
    server = wired(REPORT)
    _run(capsys, "--org", "acme", "--repo-group", "platform", "--days", "7", "--client", "codex")
    argv = ("--org", "acme", "--namespace", "code-app", "--branch", "code-app-rel")
    _run(capsys, *argv)
    group, branch = server.sent
    assert (group["repo_group"], group["since_days"], group["client"]) == ("platform", 7, "codex")
    assert (branch["namespace"], branch["branch"], branch["repo_group"]) == (
        "code-app",
        "code-app-rel",
        "",
    )


def test_an_empty_report_prints_its_summary_and_exits_0(wired, capsys) -> None:
    empty = {
        "summary": "No code repository you can read is in this scope.",
        "rows": [],
        "notes": [],
        "method": "M.",
    }
    wired(empty)
    code, out, _ = _run(capsys, "--org", "acme", "--namespace", "elsewhere")
    assert code == 0
    assert out == "No code repository you can read is in this scope.\n\nM.\n"


def test_json_prints_the_answer_as_served(wired, capsys) -> None:
    wired(REPORT)
    code, out, _ = _run(capsys, "--org", "acme", "--json")
    assert code == 0 and json.loads(out) == REPORT


def test_the_report_prints_the_servers_notes_on_standard_error(wired, capsys) -> None:
    """Fails when the report is printed without what the answer says the server did not
    apply or could not read, when the notes change the report, or when `--json`, whose
    answer holds both keys, prints them a second time."""
    server = wired(REPORT)
    plain = _run(capsys, "--org", "acme")
    assert (plain[0], plain[2]) == (0, "")
    server.reply = REPORT | NOTED
    assert _run(capsys, "--org", "acme") == (0, plain[1], NOTES)
    code, out, err = _run(capsys, "--org", "acme", "--json")
    assert (code, err) == (0, "") and json.loads(out) == REPORT | NOTED


def test_a_scope_too_big_prints_the_servers_detail_and_exits_1(wired, capsys) -> None:
    message = (
        "code.agent_use: too many events to report within the op's latency budget; ask for "
        "fewer days (since_days), one branch or one client"
    )
    server = wired((422, {"detail": {"code": "SCOPE_TOO_LARGE", "message": message}}))
    code, out, err = _run(capsys, "--org", "acme")
    assert (code, out) == (1, "")
    assert err.startswith("loom agent-use: ") and message in err
    assert "private-admin-bearer" not in err
    assert server.sent


def test_a_refusal_prints_the_servers_detail_and_exits_1(wired, capsys) -> None:
    message = "code.agent_use: no repository group 'nope'"
    wired((404, {"detail": {"code": "NOT_FOUND", "message": message}}))
    code, out, err = _run(capsys, "--org", "acme", "--repo-group", "nope")
    assert (code, out) == (1, "")
    assert err.startswith("loom agent-use: ") and message in err


@pytest.mark.parametrize(
    "argv",
    [
        ("--namespace", "a", "--repo-group", "g"),
        ("--days", "0"),
        ("--days", "181"),
        ("--client", "vim"),
    ],
)
def test_a_usage_error_exits_2_before_any_request(wired, capsys, argv: tuple[str, ...]) -> None:
    server = wired(REPORT)
    with pytest.raises(SystemExit) as stopped:
        _run(capsys, "--org", "acme", *argv)
    assert stopped.value.code == 2 and server.sent == []


def test_branch_without_namespace_exits_2(wired, capsys) -> None:
    server = wired(REPORT)
    code, out, err = _run(capsys, "--org", "acme", "--branch", "code-app-rel")
    assert (code, out, server.sent) == (2, "", [])
    assert err == "loom agent-use: --branch needs --namespace, the repository it is a branch of\n"


def test_no_stored_session_and_no_org_exits_2(wired, capsys, monkeypatch) -> None:
    server = wired(REPORT)
    monkeypatch.delenv("LOOM_API_KEY")
    code, out, err = _run(capsys)
    assert (code, out, server.sent) == (2, "", [])
    assert err == "loom agent-use: not signed in; run `loom login`, or pass --org\n"


def test_the_sign_in_named_without_a_session_carries_the_server_of_the_run(
    wired, capsys, monkeypatch
) -> None:
    """Fails when the `loom login` named to a run given `--server` leaves the server out:
    copied, it signs in to the default server, not the one the run asked."""
    server = wired(REPORT)
    monkeypatch.delenv("LOOM_API_KEY")
    code, out, err = _run(capsys, "--server", "https://loom.example")
    assert (code, out, server.sent) == (2, "", [])
    assert err == (
        "loom agent-use: not signed in; run `loom login --server https://loom.example`, "
        "or pass --org\n"
    )
    login = err.split("`")[1]
    assert session_of(login) == (None, "https://loom.example", None)
    assert parsed(login).cmd == "login"


def test_the_renderer_handles_a_bare_answer() -> None:
    assert cli_agent_use.render({}) == ""
    bare = {"summary": "S.", "rows": [{"repo": "r", "tokens_saved_net": None}, "junk"]}
    assert cli_agent_use.render(bare).splitlines()[-1].split() == [
        "r",
        "0",
        "0",
        "of",
        "0",
        "0",
        "of",
        "0",
        "not",
        "measured",
    ]
