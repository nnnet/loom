"""`loom repo-group` (the Python SDK's command): what `list`, `set` and `delete` send,
what they print, and when they exit 1 or 2.

The server is an `httpx.MockTransport` that records each body by op. These fail when
`--add`/`--remove` sends members other than the group read plus the change or omits the
version read, when a delete runs unconfirmed, and when a refusal exits 0.
"""

from __future__ import annotations

import base64
import io
import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_repo_groups

from server.cli.login import SDK_COMMANDS
from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.test_cli_curator import _wired

PLATFORM = {
    "repo_group": "platform",
    "members": ["a", "b"],
    "description": "Checkout",
    "readable": True,
    "maintainer": True,
    "unreadable": [],
    "hidden_members": 0,
    "not_indexed": 0,
    "version": 4,
    "updated_at": "2026-01-02T03:04:05+00:00",
}
PARTIAL = PLATFORM | {
    "repo_group": "shared",
    "members": ["a", "pending"],
    "description": "",
    "readable": False,
    "maintainer": False,
    "unreadable": ["pending"],
    "hidden_members": 2,
}


class _Server:
    """Answers each op from `replies` (a body, or a `(status, body)` pair) and records
    the bodies sent."""

    def __init__(self, **replies: Any) -> None:
        self.replies = replies
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        self.sent.append((op, body))
        reply = self.replies[op.replace("code.repo_group.", "")]
        status, answer = reply if isinstance(reply, tuple) else (200, reply)
        return httpx.Response(status, json=answer)

    def bodies(self, op: str) -> list[dict[str, Any]]:
        return [b for o, b in self.sent if o == f"code.repo_group.{op}"]


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli.main(["repo-group", *argv])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Callable[..., _Server]:
    def wire(**replies: Any) -> _Server:
        return _wired(monkeypatch, tmp_path, _Server(**replies))

    return wire


def _terminal(monkeypatch: pytest.MonkeyPatch, typed: str) -> None:
    class _Tty(io.StringIO):
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr(sys, "stdin", _Tty(typed))


def test_the_command_is_registered() -> None:
    assert "repo-group" in cli.COMMANDS and "repo-group" in SDK_COMMANDS


def test_list_prints_one_line_per_group(wired, capsys) -> None:
    server = wired(list={"groups": [PLATFORM, PARTIAL]})
    code, out, err = _run(capsys, "list", "--org", "acme")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "GROUP     MEMBERS  MAINTAINER  DESCRIPTION",
        "platform  2/2      yes         Checkout",
        "shared    1/4      no          -",
    ]
    (body,) = server.bodies("list")
    assert body["org"] == "acme" and "member" not in body


def test_list_json_prints_the_answer_as_served(wired, capsys) -> None:
    answer = {"groups": [PLATFORM]}
    server = wired(list=answer)
    code, out, _ = _run(capsys, "list", "--org", "acme", "--namespace", "a", "--json")
    assert code == 0 and json.loads(out) == answer
    # The filter is `member`: the server fills an absent `namespace` with a default.
    assert server.bodies("list")[0]["member"] == "a"


def test_list_with_no_group_says_so(wired, capsys) -> None:
    wired(list={"groups": []})
    assert _run(capsys, "list", "--org", "acme")[1] == "No repository group you can see.\n"


def test_set_sends_the_members_in_order_with_the_description_and_version(wired, capsys) -> None:
    created = {"group": PLATFORM | {"members": ["c", "a", "b"]}, "created": True}
    server = wired(set=created | {"added": ["c", "a", "b"], "removed": []})
    code, out, err = _run(
        capsys,
        "set",
        "platform",
        "--org",
        "acme",
        "--member",
        "c",
        "--member",
        "a",
        "--member",
        "b",
        "--description",
        "Checkout",
        "--if-version",
        "0",
    )
    assert (code, out, err) == (0, "created platform: 3 members\n", "")
    (body,) = server.bodies("set")
    assert body["repo_group"] == "platform" and body["members"] == ["c", "a", "b"]
    assert body["description"] == "Checkout" and body["if_version"] == 0
    assert server.bodies("list") == []  # --member replaces: nothing to read first


def test_set_without_a_description_clears_it_and_sends_no_version(wired, capsys) -> None:
    server = wired(set={"group": PLATFORM, "created": False, "added": [], "removed": []})
    code, out, _ = _run(
        capsys, "set", "platform", "--org", "acme", "--member", "a", "--member", "b"
    )
    assert code == 0 and out == "updated platform (version 4): no member changed\n"
    (body,) = server.bodies("set")
    assert body["description"] == "" and "if_version" not in body


def test_add_and_remove_change_the_group_as_read_and_send_its_version(wired, capsys) -> None:
    updated = {"group": PLATFORM | {"members": ["a", "c"]}, "created": False}
    server = wired(list={"groups": [PLATFORM]}, set=updated | {"added": ["c"], "removed": ["b"]})
    code, out, err = _run(capsys, "set", "platform", "--org", "acme", "--add", "c", "--remove", "b")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "updated platform (version 4): added c; removed b",
        "removed members no longer take part in repo_group reads",
    ]
    (body,) = server.bodies("set")
    assert body["members"] == ["a", "c"] and body["if_version"] == 4
    assert body["description"] == "Checkout"  # kept: no --description given


def test_add_on_a_new_name_creates_the_group_only_if_still_absent(wired, capsys) -> None:
    created = {"group": PLATFORM | {"repo_group": "new"}, "created": True, "added": ["a", "b"]}
    server = wired(list={"groups": [PLATFORM]}, set=created | {"removed": []})
    code, out, _ = _run(capsys, "set", "new", "--org", "acme", "--add", "a", "--add", "b")
    assert code == 0 and out == "created new: 2 members\n"
    (body,) = server.bodies("set")
    assert body["members"] == ["a", "b"] and body["if_version"] == 0


def test_a_change_that_changes_nothing_sends_nothing(wired, capsys) -> None:
    server = wired(list={"groups": [PLATFORM]})
    code, out, err = _run(capsys, "set", "platform", "--org", "acme", "--add", "a", "--remove", "z")
    assert code == 0 and out == "no member changed in platform\n"
    assert err.splitlines() == [
        "a is already a member of platform",
        "z is not a member of platform",
    ]
    assert server.bodies("set") == []
    code, out, _ = _run(capsys, "set", "platform", "--org", "acme", "--add", "a", "--json")
    assert code == 0 and json.loads(out) == PLATFORM
    assert server.bodies("set") == []


def test_a_group_changed_meanwhile_exits_1(wired, capsys) -> None:
    stale = {"detail": {"code": "PRECONDITION_FAILED", "message": "changed", "current_version": 5}}
    wired(list={"groups": [PLATFORM]}, set=(409, stale))
    code, out, err = _run(capsys, "set", "platform", "--org", "acme", "--add", "c")
    assert (code, out) == (1, "")
    assert err == "platform changed meanwhile; run again\n"


def test_a_stale_if_version_prints_the_servers_detail_not_run_again(wired, capsys) -> None:
    """Running again would send the same `--if-version`: the server's answer says what
    to do instead."""
    message = "repository group changed since it was read; read it again"
    stale = {"detail": {"code": "PRECONDITION_FAILED", "message": message, "current_version": 5}}
    server = wired(list={"groups": [PLATFORM]}, set=(409, stale))
    code, out, err = _run(
        capsys, "set", "platform", "--org", "acme", "--add", "c", "--if-version", "3"
    )
    assert (code, out) == (1, "")
    assert err.startswith("loom repo-group: ") and message in err and "run again" not in err
    assert server.bodies("set")[0]["if_version"] == 3


@pytest.mark.parametrize(
    ("status", "code_name", "message"),
    [
        (
            403,
            "AUTH_INSUFFICIENT",
            "code.repo_group.set: you do not maintain these members of repository group "
            "'platform': b; ask a maintainer of those repositories to make the change",
        ),
        (
            409,
            "PRECONDITION_FAILED",
            "repository group 'platform' exists; send its version as if_version to replace "
            "it, or choose another name",
        ),
    ],
)
def test_a_refusal_prints_the_servers_detail_and_exits_1(
    wired, capsys, status: int, code_name: str, message: str
) -> None:
    wired(set=(status, {"detail": {"code": code_name, "message": message}}))
    code, out, err = _run(
        capsys, "set", "platform", "--org", "acme", "--member", "a", "--member", "b",
        "--if-version", "0",
    )  # fmt: skip
    assert (code, out) == (1, "")
    assert err.startswith("loom repo-group: ") and message in err
    assert "private-admin-bearer" not in err


def test_member_with_add_or_no_member_option_exits_2(wired, capsys) -> None:
    server = wired()
    code, _, err = _run(capsys, "set", "platform", "--org", "acme", "--member", "a", "--add", "b")
    assert code == 2 and "pass one or the other" in err
    code, _, err = _run(capsys, "set", "platform", "--org", "acme")
    assert code == 2 and "--member, --add or --remove" in err
    assert server.sent == []


def test_delete_in_a_terminal_asks_and_keeps_the_group_on_no(wired, capsys, monkeypatch) -> None:
    server = wired(list={"groups": [PARTIAL]})
    _terminal(monkeypatch, "n\n")
    code, out, err = _run(capsys, "delete", "shared", "--org", "acme")
    assert (code, out) == (1, "")
    assert err == "Delete repository group shared (4 members)? [y/N] kept shared\n"
    assert server.bodies("delete") == []


def test_delete_confirmed_prints_the_command_that_sets_it_again(wired, capsys, monkeypatch) -> None:
    gone = {"repo_group": "platform", "deleted": True, "members": ["a", "code web"]}
    server = wired(list={"groups": [PLATFORM]}, delete=gone)
    _terminal(monkeypatch, "y\n")
    code, out, _ = _run(capsys, "delete", "platform", "--org", "acme")
    assert code == 0
    assert out == (
        "deleted platform; recreate with: loom repo-group set platform --member a "
        "--member 'code web' --org acme\n"
    )
    (body,) = server.bodies("delete")
    assert body["repo_group"] == "platform" and body["org"] == "acme"


def test_the_recreate_command_carries_the_session_options(wired, capsys, monkeypatch) -> None:
    """Fails when the command that makes a deleted group again leaves out the `--org` and
    `--server` the delete was given: copied, it makes the group in the org and on the
    server of the default session. Fails too when a run given neither prints one, or
    when a group with no member ends its line with a space."""
    gone = {"repo_group": "platform", "deleted": True, "members": ["a", "code web"]}
    wired(list={"groups": [PLATFORM]}, delete=gone)
    session = ("--org", "acme", "--server", "https://loom.example")
    _, out, _ = _run(capsys, "delete", "platform", "--yes", *session)
    again = parsed(out.strip().partition("recreate with: ")[2])
    assert (again.action, again.name, again.member) == ("set", "platform", ["a", "code web"])
    assert (again.org, again.server, again.profile) == ("acme", "https://loom.example", None)
    assert cli_repo_groups.render_delete(gone) == (
        "deleted platform; recreate with: loom repo-group set platform --member a "
        "--member 'code web'"
    )
    empty = {"repo_group": "platform", "deleted": True, "members": []}
    assert cli_repo_groups.render_delete(empty, ["--org", "acme"]) == (
        "deleted platform; recreate with: loom repo-group set platform --org acme"
    )
    assert cli_repo_groups.render_delete(empty).endswith("loom repo-group set platform")


def test_delete_without_a_terminal_needs_yes(wired, capsys, monkeypatch) -> None:
    monkeypatch.setattr(sys.stdin, "isatty", lambda: False)
    server = wired(delete={"repo_group": "platform", "deleted": True, "members": ["a", "b"]})
    code, _, err = _run(capsys, "delete", "platform", "--org", "acme")
    assert code == 2 and err == "loom repo-group delete: pass --yes to delete without a terminal\n"
    assert server.sent == []
    code, out, _ = _run(capsys, "delete", "platform", "--org", "acme", "--yes")
    assert code == 0 and out.startswith("deleted platform;")
    assert [op for op, _ in server.sent] == ["code.repo_group.delete"]


def test_each_action_prints_the_servers_notes_on_standard_error(wired, capsys) -> None:
    """Fails when `list`, `set` or `delete` prints its text without what the answer says
    the server did not apply or could not read, when the notes change standard output,
    or when `--json`, whose answer holds both keys, prints them a second time. Fails too
    when a `set` that changes nothing, which prints from the group as read and sends
    nothing, prints the notes of that read."""
    updated = {"group": PLATFORM | {"members": ["a", "c"]}, "created": False}
    gone = {"repo_group": "platform", "deleted": True, "members": ["a", "b"]}
    replies = {
        "list": {"groups": [PLATFORM]},
        "set": updated | {"added": ["c"], "removed": ["b"]},
        "delete": gone,
    }
    server = wired(**replies)
    runs = [
        ("list",),
        ("set", "platform", "--member", "a", "--member", "c"),
        ("delete", "platform", "--yes"),
    ]
    plain = [_run(capsys, *argv, "--org", "acme") for argv in runs]
    server.replies = {name: reply | NOTED for name, reply in replies.items()}
    for argv, (code, out, err) in zip(runs, plain, strict=True):
        assert (code, err) == (0, "")
        assert _run(capsys, *argv, "--org", "acme") == (0, out, NOTES)
        code, out, err = _run(capsys, *argv, "--org", "acme", "--json")
        assert (code, err) == (0, "") and json.loads(out) == server.replies[argv[0]]
    code, out, err = _run(capsys, "set", "platform", "--org", "acme", "--add", "a")
    assert (code, out) == (0, "no member changed in platform\n")
    assert err == "a is already a member of platform\n"


def _jwt(org: str) -> str:
    def part(value: dict[str, Any]) -> str:
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")

    return f"{part({'alg': 'HS256'})}.{part({'sub': 'sa:ci', 'org': org})}.sig"


@pytest.mark.parametrize(("org", "sent"), [("acme", "acme"), ("*", "")])
def test_without_org_the_command_acts_in_the_tokens_org(
    wired, capsys, monkeypatch, org: str, sent: str
) -> None:
    """A token of every org names none: '' lets the server use its code org."""
    server = wired(list={"groups": []})
    monkeypatch.setenv("LOOM_API_KEY", _jwt(org))
    assert _run(capsys, "list")[0] == 0
    assert server.bodies("list")[0]["org"] == sent


def test_no_stored_session_and_no_org_exits_2(wired, capsys, monkeypatch) -> None:
    server = wired(list={"groups": []})
    monkeypatch.delenv("LOOM_API_KEY")
    code, out, err = _run(capsys, "list")
    assert (code, out) == (2, "")
    assert err == "loom repo-group: not signed in; run `loom login`, or pass --org\n"
    assert server.sent == []


def test_the_sign_in_named_without_a_session_carries_the_server_of_the_run(
    wired, capsys, monkeypatch
) -> None:
    """Fails when the `loom login` named to a run given `--server` leaves the server out:
    copied, it signs in to the default server, not the one the run asked."""
    server = wired(list={"groups": []})
    monkeypatch.delenv("LOOM_API_KEY")
    code, out, err = _run(capsys, "list", "--server", "https://loom.example")
    assert (code, out, server.sent) == (2, "", [])
    assert err == (
        "loom repo-group: not signed in; run `loom login --server https://loom.example`, "
        "or pass --org\n"
    )
    login = err.split("`")[1]
    assert session_of(login) == (None, "https://loom.example", None)
    assert parsed(login).cmd == "login"


def test_the_renderers_handle_a_bare_answer() -> None:
    assert cli_repo_groups.render_list({}) == "No repository group you can see."
    assert cli_repo_groups.render_set({"group": {"repo_group": "g", "version": 2}}) == (
        "updated g (version 2): no member changed"
    )
