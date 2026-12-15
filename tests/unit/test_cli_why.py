"""`loom why` (the Python SDK's command): the range it parses, what it sends from a
checkout and from outside one, how it prints each verdict, and when it exits 2.

The server is an `httpx.MockTransport` that answers `ops.capabilities` and records each
`code.why` body. The words are asserted against tests/fixtures/code_words.json, which
the dashboard reads too."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_why
from loom.cli_person import TEXT

from server.cli.login import SDK_COMMANDS
from tests.unit.git_repo import git
from tests.unit.test_cli_curator import _wired

WORDS = json.loads(
    (Path(__file__).resolve().parents[1] / "fixtures" / "code_words.json").read_text()
)

FOUND = {
    "verdict": "found",
    "causes": [],
    "repo": "acme/api",
    "namespace": "code-acme",
    "path": "src/a.py",
    "range": {"start": 10, "end": 12, "truncated": False},
    "mapped": {},
    "prs": [
        {
            "pr_number": 812,
            "title": "Fix rounding",
            "author": "alice",
            "merged_at": "2026-12-03T10:00:00+00:00",
            "url": "https://github.com/acme/api/pull/812",
            "lines_blamed": 3,
            "merge_sha": "a" * 40,
        }
    ],
    "runs": [
        {
            "run_id": "run-1",
            "namespace": "team-a",
            "pr_number": 812,
            "client": "claude-code",
            "started_by": "human:bob",
            "started_at": "2026-12-02T10:00:00.000Z",
            "outcome": "completed",
            "link_source": "trailer",
            "goal": "Fix the rounding of totals",
            "summary": {"done": "Rounded half to even", "dropped": ["the currency table"]},
            "requirements": [{"id": "R1", "covered": True}, {"id": "R2", "covered": False}],
            "checks": [{"name": "pytest", "latest": "pass", "streak": 2}],
            "decisions": [
                {"memory_key": "d1", "outcome": "half to even", "alternatives": ["half up"]}
            ],
        },
        {"run_id": "run-2", "namespace": "team-a", "pr_number": 0, "link_source": "direct"},
    ],
    "related_decisions": [
        {
            "memory_key": "c1",
            "namespace": "code-acme",
            "kind": "constraint",
            "line": "Money is Decimal",
        }
    ],
    "pr_history_from": "2025-11-03",
}


class _Server:
    """Serves `ops` and answers each `code.why` with `reply` (a body, a `(status, body)`
    pair, or a function of the request body giving either), keeping the bodies."""

    def __init__(self, reply: Any, ops: tuple[str, ...] = ("code.why",)) -> None:
        self.reply, self.ops = reply, ops
        self.sent: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/ops.capabilities":
            return httpx.Response(200, json={"ops": [{"name": op} for op in self.ops]})
        assert request.url.path == "/v1/code.why"
        body = json.loads(request.content)
        self.sent.append(body)
        reply = self.reply(body) if callable(self.reply) else self.reply
        status, answer = reply if isinstance(reply, tuple) else (200, reply)
        return httpx.Response(status, json=answer)


@pytest.fixture
def outside(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """A working directory that is no checkout."""
    work = tmp_path / "plain"
    work.mkdir()
    monkeypatch.chdir(work)
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    return work


@pytest.fixture
def checkout(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> tuple[Path, str]:
    """A checkout of acme/api whose origin's default branch holds HEAD, with the current
    directory its `src`: (its root, HEAD)."""
    work = tmp_path / "work"
    git(tmp_path, "init", "-b", "main", str(work))
    (work / "src").mkdir()
    (work / "src" / "a.py").write_text("one\ntwo\n")
    git(work, "add", ".")
    git(work, "commit", "-m", "first")
    git(work, "remote", "add", "origin", "https://user:tok@github.com/Acme/Api.git")
    git(work, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(work, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main")
    monkeypatch.chdir(work / "src")
    return work, git(work, "rev-parse", "HEAD").strip()


def _why(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli.main(["why", *argv])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_the_command_is_registered() -> None:
    assert "why" in cli.COMMANDS and "why" in SDK_COMMANDS


def test_the_words_are_the_fixtures() -> None:
    causes = dict(WORDS["why_cause"])
    before = causes.pop("before_pr_history")
    assert cli_why.WHY_CAUSE_WORDS == causes
    assert TEXT["before_pr_history"] == before.removesuffix(".") + " ({since})."
    assert cli_why.WHY_FALLBACK == WORDS["fallback"]
    assert TEXT["pr_history_off"] == WORDS["pr_history_off"]
    assert TEXT["repo_not_indexed"] == WORDS["repo_not_indexed"]


@pytest.mark.parametrize("target", ["a.py", "a.py:", "a.py:0", "a.py:5-3", "a.py:x", ":4"])
def test_a_malformed_range_exits_2_before_any_request(
    monkeypatch, tmp_path, outside, capsys, target: str
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server(FOUND))
    code, out, err = _why(capsys, target, "--repo", "acme/api")
    assert (code, out) == (2, "") and "PATH:L1 or PATH:L1-L2" in err and not server.sent


def test_outside_a_checkout_the_repository_must_be_named(
    monkeypatch, tmp_path, outside, capsys
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server(FOUND))
    code, _, err = _why(capsys, "src/a.py:10-12")
    assert code == 2 and "pass --repo" in err and not server.sent


def test_a_server_without_the_op_exits_2(monkeypatch, tmp_path, outside, capsys) -> None:
    server = _wired(monkeypatch, tmp_path, _Server(FOUND, ops=()))
    code, _, err = _why(capsys, "src/a.py:10", "--repo", "acme/api")
    assert code == 2 and err == "loom why: the server does not serve code.why\n"
    assert not server.sent


def test_found_prints_each_pr_with_its_runs_then_the_related_decisions(
    monkeypatch, tmp_path, outside, capsys
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server(FOUND))
    code, out, err = _why(capsys, "src/a.py:10-12", "--repo", "acme/api", "--limit-prs", "2")
    assert (code, err) == (0, "")
    assert server.sent == [
        {"path": "src/a.py", "start_line": 10, "end_line": 12, "limit_prs": 2, "repo": "acme/api"}
    ]
    lines = out.splitlines()
    assert lines[0].startswith("#812 Fix rounding (alice, merged Dec 3") and "lines 3" in lines[0]
    assert lines[1] == "  https://github.com/acme/api/pull/812"
    assert lines[2].startswith("  run run-1 by human:bob (claude-code), started ")
    assert lines[2].endswith(", completed [trailer]")
    assert "    goal: Fix the rounding of totals" in lines
    assert "    dropped: the currency table" in lines
    assert "      alternatives: half up" in lines
    assert "    checks: pytest pass" in lines and "    not covered: R2" in lines
    assert "Pushed straight to the default branch:" in lines
    assert lines[-2:] == ["Related decisions:", "  constraint: Money is Decimal"]


def test_no_readable_run_prints_the_one_sentence(monkeypatch, tmp_path, outside, capsys) -> None:
    answer = {**FOUND, "verdict": "no_readable_run", "runs": [], "related_decisions": []}
    _wired(monkeypatch, tmp_path, _Server(answer))
    code, out, _ = _why(capsys, "src/a.py:10", "--repo", "acme/api")
    assert code == 0 and out.splitlines()[-1] == TEXT["no_readable_run"]


def test_unknown_prints_one_sentence_per_cause(monkeypatch, tmp_path, outside, capsys) -> None:
    answer = {
        "verdict": "unknown",
        "causes": ["pr_history_off", "range_past_end", "blame_failed", "before_pr_history"],
        "pr_history_from": "2025-11-03",
    }
    _wired(monkeypatch, tmp_path, _Server(answer))
    code, out, _ = _why(capsys, "src/a.py:10", "--repo", "acme/api")
    assert code == 0
    assert out.splitlines() == [
        WORDS["pr_history_off"],
        WORDS["why_cause"]["range_past_end"],
        WORDS["fallback"].format(cause="blame_failed"),
        "These lines were last changed before Loom's PR history begins (Nov 3, 2025).",
    ]


def test_json_prints_the_answer_as_served(monkeypatch, tmp_path, outside, capsys) -> None:
    _wired(monkeypatch, tmp_path, _Server(FOUND))
    code, out, _ = _why(capsys, "src/a.py:10", "--repo", "acme/api", "--json")
    assert code == 0 and json.loads(out) == FOUND


def test_a_refusal_exits_2(monkeypatch, tmp_path, outside, capsys) -> None:
    refusal = {"detail": {"message": "at_commit abc is not a commit the indexed head contains"}}
    _wired(monkeypatch, tmp_path, _Server((422, refusal)))
    code, out, err = _why(capsys, "src/a.py:10", "--repo", "acme/api")
    assert (code, out) == (2, "") and err.startswith("loom why: ")


def test_in_a_checkout_the_origin_path_and_pushed_commit_are_sent(
    monkeypatch, tmp_path, checkout, capsys
) -> None:
    work, pushed = checkout
    server = _wired(monkeypatch, tmp_path, _Server({**FOUND, "verdict": "no_readable_run"}))
    code, _, err = _why(capsys, "a.py:1-2")
    assert (code, err) == (0, "")
    (body,) = server.sent
    assert body["repo"] == "github.com/acme/api" and "tok" not in json.dumps(body)
    assert (body["path"], body["at_commit"]) == ("src/a.py", pushed)
    # an edited file: its lines may not be the ones read
    (work / "src" / "a.py").write_text("ONE\ntwo\n")
    code, _, err = _why(capsys, "a.py:1-2", "--at", pushed[:10])
    assert code == 0 and server.sent[-1]["at_commit"] == pushed[:10]
    assert err == (
        f"src/a.py differs from {pushed[:7]} in this checkout: the lines are read as of "
        f"{pushed[:7]}\n"
    )
    # the checkout's repository named by --repo, with or without its host, is the checkout's,
    # sent as its canonical remote: never a URL, which can hold a credential
    for named in ("acme/api", "https://user:s3cret@github.com/acme/api.git"):
        _why(capsys, "a.py:1-2", "--repo", named)
        sent = server.sent[-1]
        assert (sent["repo"], sent["path"], sent["at_commit"]) == (
            "github.com/acme/api",
            "src/a.py",
            pushed,
        )


def _refusal(message: str, reason: str = "") -> dict[str, Any]:
    detail = {"code": "VALIDATION_FAILED", "message": message}
    return {"detail": {**detail, "reason": reason} if reason else detail}


def test_a_pushed_commit_loom_has_not_indexed_is_read_at_the_indexed_head(
    monkeypatch, tmp_path, checkout, capsys
) -> None:
    """Right after a pull the default commit is newer than the index: the command reads
    the lines again at the indexed head and says so, on standard error and in `--json`."""
    work, pushed = checkout
    message = f"code.why: at_commit {pushed} is not a commit the indexed head contains"
    refusal = _refusal(message, "outside_indexed_head")
    answer = {**FOUND, "verdict": "no_readable_run"}
    server = _wired(
        monkeypatch,
        tmp_path,
        _Server(lambda body: (422, refusal) if body.get("at_commit") else answer),
    )
    (work / "src" / "a.py").write_text("ONE\ntwo\n")  # no differs warning for a commit not read
    code, out, err = _why(capsys, "a.py:1-2")
    assert code == 0 and out.splitlines()[-1] == "  constraint: Money is Decimal"
    assert [b.get("at_commit", "") for b in server.sent] == [pushed, ""]
    assert server.sent[1]["path"] == "src/a.py"
    assert err == (
        f"The indexed head does not contain {pushed[:7]} yet: the lines are read at the "
        "indexed head, where this checkout's line numbers may name other lines\n"
    )
    code, out, _ = _why(capsys, "a.py:1-2", "--json")
    assert code == 0
    assert json.loads(out) == {
        **answer,
        "at_commit_refused": {"at_commit": pushed, "message": message},
    }
    # a commit --at names is refused as named
    server.sent.clear()
    code, out, err = _why(capsys, "a.py:1-2", "--at", pushed)
    assert (code, out, len(server.sent)) == (2, "", 1) and err.startswith("loom why: ")


@pytest.mark.parametrize(
    "message",
    [
        "code.why: names_at_head: the change to src/a.py since 1a2b3c4 is too large to place",
        "code.why: at_commit 1a2b3c4: the commit holds no file at src/a.py",
    ],
)
def test_any_other_refusal_of_the_pushed_commit_exits_2(
    monkeypatch, tmp_path, checkout, capsys, message: str
) -> None:
    """Only a commit the indexed head does not contain is read again at the head: the
    lines of any other refusal would be read at another commit than the one named."""
    server = _wired(monkeypatch, tmp_path, _Server((422, _refusal(message))))
    code, out, err = _why(capsys, "a.py:1-2", "--json")
    assert (code, out, len(server.sent)) == (2, "", 1)
    assert err == f"loom why: {message} (VALIDATION_FAILED)\n"


def test_a_repo_other_than_the_checkouts_reads_as_outside_it(
    monkeypatch, tmp_path, checkout, capsys
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server(FOUND))
    for named, sent in (
        ("github.com/acme/other", "github.com/acme/other"),
        ("https://user:s3cret@github.com/Acme/Other.git", "github.com/acme/other"),
        ("acme/other", "acme/other"),
        ("code-acme", "code-acme"),
    ):
        code, _, err = _why(capsys, "lib/x.py:10", "--repo", named)
        assert (code, err) == (0, "")
        assert server.sent[-1] == {
            "path": "lib/x.py",
            "start_line": 10,
            "end_line": 10,
            "limit_prs": 3,
            "repo": sent,
        }


def test_a_namespace_without_a_repo_reads_as_outside_the_checkout(
    monkeypatch, tmp_path, checkout, capsys
) -> None:
    """`--namespace` names the repository: the server resolves it, so a branch namespace
    of the checkout's repository reads that branch and another repository's is not
    replaced by the checkout's trunk."""
    server = _wired(monkeypatch, tmp_path, _Server(FOUND))
    code, _, err = _why(capsys, "lib/x.py:10", "--namespace", "code-other")
    assert (code, err) == (0, "")
    assert server.sent[-1] == {
        "path": "lib/x.py",
        "start_line": 10,
        "end_line": 10,
        "limit_prs": 3,
        "namespace": "code-other",
    }
    # with --repo naming the checkout's origin, the checkout is read
    _why(capsys, "a.py:1", "--namespace", "code-acme-26-3", "--repo", "acme/api")
    sent = server.sent[-1]
    assert (sent["repo"], sent["namespace"], sent["path"]) == (
        "github.com/acme/api",
        "code-acme-26-3",
        "src/a.py",
    )


def test_a_checkout_without_an_origin_needs_the_repository_named(
    monkeypatch, tmp_path, checkout, capsys
) -> None:
    work, _ = checkout
    git(work, "remote", "remove", "origin")
    server = _wired(monkeypatch, tmp_path, _Server(FOUND))
    code, _, err = _why(capsys, "a.py:1")
    assert code == 2 and not server.sent
    assert err == "loom why: pass --repo; this checkout has no origin that names a repository\n"


def test_an_unread_link_prints_the_prs_and_notes_the_runs(
    monkeypatch, tmp_path, outside, capsys
) -> None:
    answer = {
        **FOUND,
        "verdict": "unknown",
        "causes": ["links_unread", "related_decisions_unread"],
        "runs": [],
        "related_decisions": [],
    }
    _wired(monkeypatch, tmp_path, _Server(answer))
    code, out, err = _why(capsys, "src/a.py:10-12", "--repo", "acme/api")
    assert code == 0
    lines = out.splitlines()
    assert lines[0].startswith("#812 Fix rounding (alice, merged Dec 3")
    assert lines[1:] == ["  https://github.com/acme/api/pull/812"]
    assert WORDS["fallback"].split(" (")[0] not in out
    assert err == "degraded: links_unread\ndegraded: related_decisions_unread\n"


def test_a_presence_only_run_prints_no_goal_summary_or_decisions(
    monkeypatch, tmp_path, outside, capsys
) -> None:
    hidden = {
        "run_id": "run-3",
        "namespace": "team-b",
        "pr_number": 812,
        "client": "codex",
        "started_by": "human:carol",
        "started_at": "2026-12-02T10:00:00.000Z",
        "outcome": "completed",
        "presence_only": True,
        "goal": "secret goal",
        "summary": {"done": "secret summary", "dropped": ["secret dropped"]},
        "decisions": [{"memory_key": "d9", "outcome": "secret decision"}],
        "requirements": [{"id": "R9", "covered": False}],
        "checks": [{"name": "pytest", "latest": "fail", "streak": 1}],
    }
    answer = {**FOUND, "runs": [hidden], "related_decisions": []}
    _wired(monkeypatch, tmp_path, _Server(answer))
    code, out, _ = _why(capsys, "src/a.py:10-12", "--repo", "acme/api")
    assert code == 0 and "secret" not in out and "R9" not in out
    lines = out.splitlines()
    assert lines[2].startswith("  run run-3 by human:carol (codex), started ")
    assert lines[2].endswith(", completed")
    assert lines[3:] == [
        "    checks: pytest fail",
        "    " + TEXT["details_hidden"].format(person="human:carol", namespace="team-b"),
    ]


def test_moved_lines_name_the_commit_they_were_read_at(
    monkeypatch, tmp_path, outside, capsys
) -> None:
    mapped = {
        "from_commit": "c" * 40,
        "to_commit": "e" * 40,
        "path": "src/a.py",
        "start_line": 15,
        "end_line": 17,
    }
    _wired(monkeypatch, tmp_path, _Server({**FOUND, "mapped": mapped}))
    code, out, _ = _why(capsys, "src/a.py:10-12", "--repo", "acme/api", "--at", "c" * 40)
    assert code == 0
    assert out.splitlines()[0] == (
        "Lines 10-12 at ccccccc are lines 15-17 at the indexed head (eeeeeee)"
    )
