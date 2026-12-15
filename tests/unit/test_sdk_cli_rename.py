"""`loom rename-plan` (the Python SDK's command): what it sends, what it prints on each
stream, and one exit code per outcome.

The server is an `httpx.MockTransport` that answers each call with the next reply and
records the bodies; the checkout is a real git repository in a temporary directory. These
fail when `--patch` changes a byte of the diff (a CRLF file's carriage returns, a
non-ASCII name), when it sends other paths than those that differ from `as_of` in the
checkout, when it writes a diff for a plan made against another commit than the one it
compared the checkout with, when a cause's step prints once per site, when two outcomes
share an exit code, and when a server's error text reaches the terminal unescaped.
"""

from __future__ import annotations

import contextlib
import json
import os
import shlex
import subprocess
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_declaration, cli_rename

from server.cli.login import SDK_COMMANDS
from server.code.api.models_rename import CodeRenamePlanInput
from server.code.domain.rename.causes import NEXT_STEP
from server.code.domain.rename.patch import APPLY_LINE, patch_command
from server.code.domain.rename.plan import TargetInfo
from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.test_cli_curator import _wired

NS = "code-api"
NAME = ("Foo", "Account")
STEP_DYNAMIC = "The receiver's type is not known here; if it is the target's owner, rename it."
STEP_STRING = "A lookup by name; update the string if it means this symbol."


def _git(repo: Path, *args: str) -> bytes:
    """git's output as bytes, which keep a CRLF diff's carriage returns; signing nothing
    and running no hooks, whatever the host's config says."""
    done = subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com",
         "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args],
        capture_output=True,
        check=True,
    )  # fmt: skip
    return done.stdout


def _commit(repo: Path, files: dict[str, bytes]) -> str:
    for path, body in files.items():
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_bytes(body)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "change")
    return _git(repo, "rev-parse", "HEAD").decode().strip()


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A checkout with one commit, the current directory."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    _commit(
        work,
        {"pkg/models.py": b"class Foo:\n    pass\n", "app.py": b"from pkg.models import Foo\n"},
    )
    monkeypatch.chdir(work)
    return work


def _head(repo: Path) -> str:
    return _git(repo, "rev-parse", "HEAD").decode().strip()


def _plan(verdict: str = "complete", **fields: Any) -> dict[str, Any]:
    target = {"symbol_id": "sym-1", "qualified_name": "pkg.models.Foo", "kind": "class"}
    target |= {"site": "pkg/models.py:1", "tier": "treesitter", "scope": "module"}
    return {
        "verdict": verdict,
        "causes": [],
        "next_steps": {},
        "as_of": "",
        "target": target | {"old_name": NAME[0], "new_name": NAME[1]},
        "files_count": 1,
        "edits_count": 2,
        "unresolved_count": 0,
        "mentions_count": 0,
        "unresolved": [],
        "mentions": [],
        "candidates": [],
        "files": [{"path": "pkg/models.py", "old_blob": "a", "new_blob": "b", "edits": 2}],
        "diff": "diff --git a/pkg/models.py b/pkg/models.py\n",
        "next_offset": None,
        "local_check": "",
        **fields,
    }


def _edits(path: str) -> list[dict[str, Any]]:
    """A reply's `files` that edit `path` once."""
    return [{"path": path, "old_blob": "a", "new_blob": "b", "edits": 1}]


class _Server:
    """Answers each call with the next of `replies` (a body, or a `(status, body)` pair)
    and records the bodies sent. One per test: wiring a second one keeps the first."""

    def __init__(self, replies: list[Any]) -> None:
        self.replies = list(replies)
        self.sent: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/code.rename_plan"
        self.sent.append(json.loads(request.content))
        reply = self.replies.pop(0)
        status, answer = reply if isinstance(reply, tuple) else (200, reply)
        return httpx.Response(status, json=answer)


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Callable[..., _Server]:
    def wire(*replies: Any) -> _Server:
        return _wired(monkeypatch, tmp_path, _Server(list(replies)))

    return wire


def _run(capsys: Any, *argv: str) -> tuple[int, bytes, str]:
    """Exit code, standard output as bytes, standard error."""
    code = cli.main(["rename-plan", *NAME, "--namespace", NS, *argv])
    out, err = capsys.readouterr()
    return code, out, err.decode() if isinstance(err, bytes) else err


def test_the_command_is_registered_and_sends_what_the_server_takes() -> None:
    families = [name for name, _ in cli.FAMILIES]
    assert ("rename-plan", cli_rename) in cli.FAMILIES and "rename-plan" in cli.COMMANDS
    assert families.index("rename-plan") == families.index("agent-use") + 1
    listed = list(SDK_COMMANDS)
    assert listed.index("rename-plan") == listed.index("agent-use") + 1
    assert len(SDK_COMMANDS["rename-plan"]) <= 200
    limit = CodeRenamePlanInput.model_fields["changed_paths"].metadata
    assert [m.max_length for m in limit if hasattr(m, "max_length")] == [
        cli_rename.CHANGED_PATHS_MAX
    ]


def test_the_servers_patch_command_runs_this_command() -> None:
    target = TargetInfo(
        "sym 'x'", "pkg.Foo", "class", "pkg/models.py:1", "", "module", "Foo", "Bar"
    )
    command, pipe, apply = patch_command("acme org", "code-'api", target).partition(" | ")
    assert (pipe, apply) == (" | ", APPLY_LINE)
    prog, *argv = shlex.split(command)
    args = cli.build_parser().parse_args(argv)
    assert (prog, args.cmd, args.name, args.new_name, args.patch) == (
        "loom",
        "rename-plan",
        "Foo",
        "Bar",
        True,
    )
    assert (args.org, args.namespace, args.symbol_id) == ("acme org", "code-'api", "sym 'x'")


def test_patch_makes_one_call_and_writes_the_diff_as_bytes(repo, wired, capsysbinary) -> None:
    head = _head(repo)
    server = wired(_plan(as_of=head, diff="diff --git a/x b/x\r\n+café\r\n"))
    code, out, err = _run(capsysbinary, "--org", "acme", "--patch")
    assert code == 0
    assert out == "diff --git a/x b/x\r\n+café\r\n".encode()
    assert err == f"complete: Foo -> Account at {head}: 1 file, 2 edits, 0 unresolved, 0 mentions\n"
    (body,) = server.sent
    assert body["format"] == "patch" and "changed_paths" not in body and "offset" not in body
    assert (body["org"], body["namespace"], body["name"], body["new_name"]) == (
        "acme",
        NS,
        *NAME,
    )
    assert (body["symbol_id"], body["include_mentions"]) == ("", False)


def test_a_crlf_file_and_a_non_ascii_name_reach_git_apply_unchanged(
    repo, wired, capsysbinary
) -> None:
    old = b"class Foo:\r\n    pass\r\n\r\nx = Foo()\r\n"
    new = "class Größe:\r\n    pass\r\n\r\nx = Größe()\r\n".encode()
    head = _commit(repo, {"pkg/models.py": old})
    (repo / "pkg/models.py").write_bytes(new)
    diff = _git(repo, "diff", "--full-index").decode()
    _git(repo, "checkout", "--", ".")
    wired(_plan(as_of=head, diff=diff))
    code, out, _err = _run(capsysbinary, "--patch", "--org", "acme")
    assert (code, out) == (0, diff.encode())
    subprocess.run(["sh", "-c", APPLY_LINE], cwd=repo / "pkg", input=out, check=True)
    assert (repo / "pkg/models.py").read_bytes() == new


def test_patch_sends_the_paths_that_differ_from_as_of(
    repo, wired, capsysbinary, monkeypatch
) -> None:
    head = _commit(
        repo,
        {
            ".gitignore": b"*.log\n",
            "b.py": b"b\n",
            "c.py": b"c\n",
            "d.py": b"d\n",
            "sub/f.py": b"f\n",
        },
    )
    (repo / "app.py").write_bytes(b"changed, not staged\n")
    (repo / "b.py").unlink()
    _git(repo, "mv", "c.py", "e.py")
    (repo / "d.py").write_bytes(b"staged\n")
    _git(repo, "add", "d.py")
    (repo / "sub/f.py").write_bytes(b"changed in a subdirectory\n")
    (repo / "sub/new.py").write_bytes(b"untracked\n")
    (repo / "debug.log").write_bytes(b"ignored\n")
    # A name that is not UTF-8 cannot be sent; the others still are. macOS refuses such a
    # name, and the paths expected below are the same without it.
    with contextlib.suppress(OSError):
        (repo / os.fsdecode(b"sub/caf\xe9.py")).write_bytes(b"latin-1 name\n")
    sites = [{"site": "app.py:1:from pkg.models import Foo", "cause": "changed_since_index"}]
    second = _plan(
        "review_unresolved", as_of=head, diff="second\n", unresolved=sites, unresolved_count=1
    )
    server = wired(_plan(as_of=head, diff="first\n"), second)
    monkeypatch.chdir(repo / "sub")
    code, out, _err = _run(capsysbinary, "--org", "acme", "--patch")
    assert (code, out) == (1, b"second\n")
    first, again = server.sent
    assert "changed_paths" not in first
    # Repository-relative from a subdirectory too; a rename under both names; no ignored file.
    expected = ["app.py", "b.py", "c.py", "d.py", "e.py", "sub/f.py", "sub/new.py"]
    assert again["changed_paths"] == expected
    assert {k: v for k, v in again.items() if k != "changed_paths"} == first


def test_a_plan_made_against_a_moved_index_is_made_again(repo, wired, capsysbinary) -> None:
    before = _head(repo)
    after = _commit(repo, {"app.py": b"moved\n"})
    server = wired(
        _plan(as_of=before, diff="at the old commit\n"),
        _plan(as_of=after, diff="at the new commit, without app.py\n"),
        _plan(as_of=after, diff="at the new commit\n"),
    )
    code, out, _err = _run(capsysbinary, "--patch")
    assert (code, out) == (0, b"at the new commit\n")
    assert [body.get("changed_paths") for body in server.sent] == [None, ["app.py"], []]
    # A head that keeps moving prints no diff.
    server.replies += [_plan(as_of=sha) for sha in (before, after, before)]
    code, out, err = _run(capsysbinary, "--patch")
    assert (code, out, len(server.sent)) == (5, b"", 6)
    assert err == (
        "loom rename-plan: the index's commit or the files changed in this checkout kept "
        "moving while the plan was made; run it again\n"
    )


def test_past_the_servers_limit_the_edited_files_are_sent_first(
    repo, wired, capsysbinary, monkeypatch
) -> None:
    monkeypatch.setattr(cli_rename, "CHANGED_PATHS_MAX", 2)
    before = _head(repo)
    after = _commit(repo, {"app.py": b"moved\n"})
    for name in ("a.py", "c.py", "d.py"):
        (repo / name).write_bytes(b"untracked\n")
    # The second plan, made without c.py, leaves it out of its files; it is still sent first.
    server = wired(
        _plan(as_of=before, files=_edits("c.py")),
        _plan(as_of=after, files=_edits("d.py")),
        _plan(as_of=after, diff="at the new commit\n"),
    )
    code, out, _err = _run(capsysbinary, "--patch")
    assert (code, out) == (0, b"at the new commit\n")
    assert [body.get("changed_paths") for body in server.sent] == [
        None,
        ["c.py", "a.py"],
        ["c.py", "d.py"],
    ]


def test_past_the_servers_limit_a_diff_that_edits_a_changed_file_is_not_printed(
    repo, wired, capsysbinary, monkeypatch
) -> None:
    monkeypatch.setattr(cli_rename, "CHANGED_PATHS_MAX", 2)
    names = ("a.py", "x.py", "z.py")
    before = _commit(repo, dict.fromkeys(names, b"1\n"))
    after = _commit(repo, {"x.py": b"1\nFoo\n"})
    for name in names:
        (repo / name).write_bytes(b"modified\n")
    # The checkout differs from both commits in the same three files. The plan at the new
    # commit edits x.py, which the second call left out to send z.py, edited at the old one.
    server = wired(
        _plan(as_of=before, files=_edits("z.py")),
        _plan(as_of=after, files=_edits("x.py"), diff="edits x.py\n"),
        _plan(as_of=after, diff="at the new commit\n"),
    )
    code, out, _err = _run(capsysbinary, "--patch")
    assert (code, out) == (0, b"at the new commit\n")
    assert [body.get("changed_paths") for body in server.sent] == [
        None,
        ["z.py", "a.py"],
        ["x.py", "z.py"],
    ]
    # A plan that keeps editing a changed file prints no diff.
    server.replies += [
        _plan(as_of=before, files=_edits("z.py")),
        *[_plan(as_of=after, files=_edits("x.py"), diff="edits x.py\n")] * 2,
    ]
    code, out, _err = _run(capsysbinary, "--patch")
    assert (code, out, len(server.sent)) == (5, b"", 6)


def test_patch_runs_in_a_checkout_whose_path_is_not_utf8(
    tmp_path, wired, capsysbinary, monkeypatch
) -> None:
    work = tmp_path / os.fsdecode(b"caf\xe9") / "work"
    try:
        work.mkdir(parents=True)
    except OSError:
        pytest.skip("this file system refuses a name that is not UTF-8, as macOS does")
    _git(work, "init", "-q", "-b", "main")
    head = _commit(work, {"pkg/models.py": b"class Foo:\n    pass\n"})
    monkeypatch.chdir(work / "pkg")
    server = wired(_plan(as_of=head, diff="diff --git a/pkg/models.py b/pkg/models.py\n"))
    code, out, _err = _run(capsysbinary, "--patch")
    assert (code, out) == (0, b"diff --git a/pkg/models.py b/pkg/models.py\n")
    assert len(server.sent) == 1


def test_each_cause_prints_its_step_once_above_its_sites(repo, wired, capsysbinary) -> None:
    head = _head(repo)
    unresolved = [
        {"site": "app/use.py:12:x.save()", "cause": "dynamic_dispatch"},
        {"site": "app/use.py:20:getattr(pm, 'Foo')[1:2:3]", "cause": "name_in_string"},
        {"site": "app/run.py:3:y.save()\x1b[2J", "cause": "dynamic_dispatch"},
    ]
    check = 'cd "$(git rev-parse --show-toplevel)" && grep -nw Foo'
    reply_causes = ["mentions_unlisted", "crlf_file"]
    wired(
        _plan(
            "review_unresolved",
            as_of=head,
            causes=["candidates_from_index", "dynamic_dispatch", "name_in_string", *reply_causes],
            next_steps={
                "candidates_from_index": "The index chose the files; grep after applying.",
                "dynamic_dispatch": STEP_DYNAMIC,
                "name_in_string": STEP_STRING,
            }
            | {cause: NEXT_STEP[cause] for cause in reply_causes},
            unresolved=unresolved,
            unresolved_count=3,
            mentions_count=2,
            local_check=check,
        )
    )
    code, _out, err = _run(capsysbinary, "--patch")
    assert code == 1
    assert err.splitlines() == [
        f"review_unresolved: Foo -> Account at {head}: 1 file, 2 edits, 3 unresolved, 2 mentions",
        "candidates_from_index: The index chose the files; grep after applying.",
        f"dynamic_dispatch: {STEP_DYNAMIC}",
        "  app/use.py:12  x.save()",
        "  app/run.py:3  y.save()\\x1b[2J",
        f"name_in_string: {STEP_STRING}",
        "  app/use.py:20  getattr(pm, 'Foo')[1:2:3]",
        # The command's own flag, and no step for a typed patch: it writes the bytes.
        "mentions_unlisted: run again with --include-mentions to list them",
        f"local_check: {check}",
    ]


def test_mentions_print_below_the_causes(repo, wired, capsysbinary) -> None:
    mentions = ["docs/api.md:4:the Foo class", "pkg/models.py:9:# Foo keeps state"]
    server = wired(_plan(as_of=_head(repo), mentions=mentions, mentions_count=2))
    code, _out, err = _run(capsysbinary, "--patch", "--include-mentions")
    assert (code, server.sent[0]["include_mentions"]) == (0, True)
    assert err.splitlines()[1:] == [
        "mentions: comments, strings and docs that still name it",
        "  docs/api.md:4  the Foo class",
        "  pkg/models.py:9  # Foo keeps state",
    ]


@pytest.mark.parametrize(
    ("reply", "lines"),
    [
        (
            _plan(
                "shadowing",
                as_of="0" * 40,
                causes=["shadowing"],
                next_steps={"shadowing": "Pick another name, or rename the existing Account."},
                unresolved=[{"site": "pkg/models.py:7:class Account:", "cause": "shadowing"}],
                unresolved_count=1,
                diff="",
                files=[],
            ),
            [
                "shadowing: Pick another name, or rename the existing Account.",
                "  pkg/models.py:7  class Account:",
            ],
        ),
        (
            _plan("capped", causes=["files_capped"], next_steps={"files_capped": "Too large."}),
            ["files_capped: Too large."],
        ),
        (
            _plan(
                "ambiguous",
                target=None,
                candidates=[
                    {"symbol_id": "s1", "site": "a.py:1", "qualified_name": "a.A.save"},
                    {"symbol_id": "s2", "site": "b.py:4", "qualified_name": "b.B.save"},
                ],
            ),
            [
                "candidates: run again with --symbol-id set to the one to rename",
                "  s1  a.py:1  a.A.save",
                "  s2  b.py:4  b.B.save",
            ],
        ),
    ],
)
def test_a_refusal_or_a_capped_plan_prints_no_diff_and_exits_3(
    repo, wired, capsysbinary, reply, lines
) -> None:
    server = wired(reply)
    code, out, err = _run(capsysbinary, "--patch")
    assert (code, out, len(server.sent)) == (3, b"", 1)
    first, *rest = err.splitlines()
    assert first.startswith(f"{reply['verdict']}: Foo -> Account")
    assert rest == lines


def test_patch_prints_the_notes_after_its_report(repo, wired, capsysbinary) -> None:
    """Fails when `--patch` prints the report of a reply that names a field the server
    did not apply and a part it could not read without those two lines after it, when
    they change a byte of the diff on standard output, or when a plan the server refuses
    prints its report without them."""
    plan = _plan(as_of=_head(repo), diff="diff --git a/x b/x\n+y\n")
    wired(plan, {**plan, **NOTED}, {**_plan("refused", files=[], diff=""), **NOTED})
    code, diff, report = _run(capsysbinary, "--patch")
    assert (code, diff) == (0, b"diff --git a/x b/x\n+y\n") and "zz_" not in report
    assert _run(capsysbinary, "--patch") == (0, diff, report + NOTES)
    code, out, err = _run(capsysbinary, "--patch")
    assert (code, out) == (3, b"") and err.startswith("refused: Foo -> Account")
    assert err.endswith("\n" + NOTES)


def test_an_as_of_missing_from_the_clone_exits_4(repo, wired, capsysbinary) -> None:
    server = wired(_plan(as_of="f" * 40), _plan(as_of="--help"))
    assert _run(capsysbinary, "--patch") == (
        4,
        b"",
        f"loom: {'f' * 40} is not in this clone; git fetch, then run again\n",
    )
    # A value that is no commit id is never handed to git.
    code, _out, err = _run(capsysbinary, "--patch")
    assert (code, err) == (4, "loom: --help is not in this clone; git fetch, then run again\n")
    assert len(server.sent) == 2


@pytest.mark.parametrize("listing", [(128, b""), None], ids=["git_error", "timeout"])
def test_git_that_cannot_list_the_changed_files_exits_4(
    repo, wired, capsysbinary, monkeypatch, listing
) -> None:
    head = _head(repo)
    real = cli_rename._checkout.run_git

    def run(args: Sequence[str], *rest: Any) -> tuple[int, bytes] | None:
        return listing if args[0] == "diff" else real(args, *rest)

    monkeypatch.setattr(cli_rename._checkout, "run_git", run)
    server = wired(_plan(as_of=head))
    assert _run(capsysbinary, "--patch") == (
        4,
        b"",
        f"loom rename-plan: git could not list the files that differ from {head}\n",
    )
    assert len(server.sent) == 1


def test_a_refusal_prints_its_text_escaped(repo, wired, capsys) -> None:
    ansi = "\x1b[2J"
    detail = {
        "code": "VALIDATION_FAILED",
        "message": f"bad {ansi}name",
        "reason": f"why{ansi}",
        "errors": [{"loc": ["body", "new_name"], "msg": f"not {ansi}valid"}],
    }
    wired((422, {"detail": detail}))
    code, out, err = _run(capsys, "--patch")
    assert (code, out) == (2, "")
    assert "\x1b" not in err
    assert err.splitlines() == [
        "loom rename-plan: [VALIDATION_FAILED] bad \\x1b[2Jname",
        "  reason: why\\x1b[2J",
        "  body.new_name: not \\x1b[2Jvalid",
    ]


def test_a_refusal_for_want_of_session_protection_says_how_to_declare(
    repo, wired, capsysbinary, monkeypatch
) -> None:
    # Piped, the command declares no session protection; the host decides with the variable.
    monkeypatch.delenv("LOOM_SESSION_PROTECTION", raising=False)
    refused = {"detail": {"code": "SESSION_PROTECTION_REQUIRED", "message": "not declared"}}
    wired((409, refused))
    code, out, err = _run(capsysbinary, "--patch")
    assert (code, out) == (5, b"")
    assert err.splitlines() == [
        "loom rename-plan: [SESSION_PROTECTION_REQUIRED] not declared",
        cli_declaration.HINT,
    ]


def test_a_server_error_exits_5(repo, wired, capsys) -> None:
    busy = {"detail": {"code": "OVERLOADED", "message": "retry shortly", "retry_after_s": 0}}
    wired(*[(503, busy)] * 3, (404, {"detail": {"code": "RESOURCE_NOT_FOUND", "message": "x"}}))
    code, out, err = _run(capsys, "--patch")
    assert (code, out) == (5, "")
    assert err == "loom rename-plan: [OVERLOADED] retry shortly\n"
    assert _run(capsys)[:2] == (5, "")


def test_a_refused_call_without_a_session_says_to_sign_in(repo, wired, capsys, monkeypatch):
    refused = (401, {"detail": {"code": "AUTH_INVALID", "message": "no token"}})
    server = wired(_plan(as_of=_head(repo)), *[refused] * 3)
    monkeypatch.delenv("LOOM_API_KEY")
    # A single-user server answers a call that carries no session.
    assert _run(capsys, "--patch")[0] == 0
    for argv in (("--patch",), ()):
        assert _run(capsys, *argv) == (
            5,
            "",
            "loom: not signed in to http://example.invalid; run loom login\n",
        )
    assert len(server.sent) == 3
    # A session the server refuses keeps the server's reason.
    monkeypatch.setenv("LOOM_API_KEY", "revoked")
    assert _run(capsys) == (5, "", "loom rename-plan: [AUTH_INVALID] no token\n")


def test_the_sign_in_a_refused_call_names_carries_the_server_of_the_run(
    repo, wired, capsys, monkeypatch
) -> None:
    """Fails when the `loom login` named to a run given `--server` leaves the server out
    (copied, it signs in to the default server, not the one that refused the call), when
    it carries the run's `--org`, which `loom login` reads as the cell to sign in at, or
    when the address it repeats holds a `user:password@`."""
    refused = (401, {"detail": {"code": "AUTH_INVALID", "message": "no token"}})
    server = wired(refused, refused)
    monkeypatch.delenv("LOOM_API_KEY")
    hint = (
        "loom: not signed in to https://loom.example; run loom login --server https://loom.example"
    )
    code, out, err = _run(capsys, "--org", "acme", "--server", "https://loom.example")
    assert (code, out, err) == (5, "", f"{hint}\n")
    login = err.strip().partition("run ")[2]
    assert session_of(login) == (None, "https://loom.example", None)
    assert parsed(login).cmd == "login"
    code, out, err = _run(capsys, "--server", "https://ci:s3cret@loom.example")
    assert (code, out, err) == (5, "", f"{hint}\n")
    assert len(server.sent) == 2


@pytest.mark.parametrize(
    "address,shown,option",
    [
        ("https://loom.example/base/?token=abc", "https://loom.example/base/", "{}"),
        ("https://ci:8443/s3cret@loom.example", "<server-url>", "'{}'"),
        ("https://ci?s3cret@loom.example", "<server-url>", "'{}'"),
    ],
)
def test_the_sign_in_line_shows_no_credential_of_the_server_address(
    repo, capsys, monkeypatch, tmp_path, address: str, shown: str, option: str
) -> None:
    """Fails when the line that names `loom login` shows the query of the address the
    run was given, or a byte of an address whose `@` is not the end of a
    `user:password@`, in the server it names or in the command; or when the command
    leaves `--server` out."""
    asked: list[str] = []

    def refuses(request: httpx.Request) -> httpx.Response:
        # Whatever path the client builds on such an address.
        asked.append(str(request.url))
        return httpx.Response(401, json={"detail": {"code": "AUTH_INVALID", "message": "no"}})

    _wired(monkeypatch, tmp_path, refuses)
    monkeypatch.delenv("LOOM_API_KEY")
    code, out, err = _run(capsys, "--server", address)
    login = f"loom login --server {option.format(shown)}"
    assert (code, out, err) == (5, "", f"loom: not signed in to {shown}; run {login}\n")
    assert session_of(login) == (None, shown, None) and len(asked) == 1


def test_usage_errors_exit_2(repo, wired, capsys, tmp_path, monkeypatch) -> None:
    server = wired((422, {"detail": {"code": "VALIDATION_FAILED", "message": "bad new_name"}}))
    with pytest.raises(SystemExit) as refused:
        _run(capsys, "--patch", "--offset", "40")
    assert refused.value.code == 2
    assert "not allowed with argument --patch" in capsys.readouterr().err
    with pytest.raises(SystemExit) as refused:
        _run(capsys, "--offset", "-1")
    assert refused.value.code == 2
    assert "a file offset of 0 or more, got '-1'" in capsys.readouterr().err
    # A request the server refuses as invalid.
    code, out, err = _run(capsys)
    assert (code, out, err) == (2, "", "loom rename-plan: [VALIDATION_FAILED] bad new_name\n")
    # A profile's session names its own server, so another --server is a conflict.
    login = {"server": "https://loom.example", "access_token": "t", "expires_at": time.time() + 60}
    (tmp_path / "credentials").write_text(json.dumps({"profiles": {"p": login}}))
    code, out, err = _run(capsys, "--profile", "p", "--server", "https://elsewhere.example")
    assert (code, out) == (2, "")
    assert err == (
        "loom rename-plan: profile 'p' is a session for https://loom.example; "
        "pass one or the other\n"
    )
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    code, out, err = _run(capsys, "--patch")
    assert (code, err) == (
        2,
        "loom rename-plan: --patch runs inside a checkout of the repository\n",
    )
    assert len(server.sent) == 1


@pytest.mark.parametrize(("verdict", "exit_code"), [("complete", 0), ("review_unresolved", 1)])
def test_without_patch_the_page_at_offset_prints_as_json(wired, capsys, verdict, exit_code) -> None:
    page = _plan(verdict, next_offset=80)
    server = wired(page)
    code, out, err = _run(capsys, "--offset", "40", "--symbol-id", "sym-1")
    assert (code, json.loads(out), err) == (exit_code, page, "")
    (body,) = server.sent
    assert (body["offset"], body["symbol_id"]) == (40, "sym-1")
    assert "format" not in body and "changed_paths" not in body
    server.replies.append(_plan("unavailable"))
    assert _run(capsys)[0] == 3
    assert server.sent[1]["offset"] == 0
