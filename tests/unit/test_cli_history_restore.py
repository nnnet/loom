"""`loom history restore` (the Python SDK's command): the two reads it makes, what its
dry run prints, the one write `--apply` sends, and every refusal that writes nothing."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_history_restore
from pydantic import BaseModel

from server.memory.api.models_crud import (
    MemoryGetInput,
    MemoryGetOutput,
    MemoryUpdateByIdInput,
    MemoryUpdateByIdOutput,
)
from server.memory.api.models_instructions import InstructionRef
from server.memory.api.models_temporal import _MemoryHistoryRow
from tests.unit.cli_commands import parsed, session_of
from tests.unit.test_cli_curator import _wired
from tests.unit.test_cli_history import COVERAGE

OLDER, NEWER, WRITTEN = 1893400000000000000, 1893488400000000000, 1893500000000000000
HEAD_SHA, VERSION_SHA, GIVEN_SHA, NEW_SHA = "a" * 64, "b" * 64, "c" * 64, "d" * 64
MEMORY_ID = "6f1c0c1e-5d0b-4d5e-9a57-2a1c8a3f7b11"
ROW = {"agent": "bot", "user_id": "-", "session_id": "-"}
HEAD: dict[str, Any] = {
    "found": True,
    "memory_id": MEMORY_ID,
    "value": "ship on Tuesday\nafter the freeze",
    "version": NEWER,
    "updated_at": "2029-12-30T10:00:00Z",
    "actor": "human:ana",
    "content_sha256": HEAD_SHA,
    "char_limit": None,
    "lock_mode": "",
    **ROW,
}
VERSION: dict[str, Any] = {
    "found": True,
    "verdict": "value",
    "value": "ship on Monday\nafter the freeze",
    "version": OLDER,
    "recorded_at": "2029-12-29T09:26:40Z",
    "actor": "agent:bot",
    "content_sha256": VERSION_SHA,
    "coverage": COVERAGE,
    **ROW,
}
WROTE = {"updated": True, "new_version": WRITTEN, "content_sha256": NEW_SHA}
COMMAND = (
    f"loom history restore deploy/window --namespace team --version {OLDER} --org acme "
    f"--apply --if-match-sha256 {HEAD_SHA}"
)
DRY_RUN = [
    f"would restore version {OLDER} of deploy/window in team",
    f"  version {OLDER}  recorded 2029-12-29T09:26:40Z  by agent:bot",
    f"  current version {NEWER}  written 2029-12-30T10:00:00Z  by human:ana",
    f"  current sha256: {HEAD_SHA}",
    "",
    "text to restore:",
    "ship on Monday",
    "after the freeze",
    "",
    "current text:",
    "ship on Tuesday",
    "after the freeze",
    "",
    "nothing was sent; to write it:",
    f"  {COMMAND}",
]
APPLY = ("--apply", "--if-match-sha256", GIVEN_SHA)
UNLOCKS = (
    "  an administrator of the namespace unlocks it (memory.unlock); run this command "
    "again after that"
)


class _Server:
    """A server that keeps the calls in order, answers each operation from its own queue
    of `(status, reply)`, and reads every body through the operation's input model: a
    body the server would refuse fails the test."""

    MODELS: dict[str, type[BaseModel]] = {
        "/v1/memory.get": MemoryGetInput,
        "/v1/memory.update_by_id": MemoryUpdateByIdInput,
    }

    def __init__(self) -> None:
        self.replies: dict[str, list[tuple[int, dict[str, Any]]]] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def serve(
        self, *gets: dict[str, Any], update: tuple[int, dict[str, Any]] | None = None
    ) -> None:
        """Answer the reads with `gets`, in order, and one write with `update`; forget
        the calls of the command before."""
        self.replies = {
            "/v1/memory.get": [(200, reply) for reply in gets],
            "/v1/memory.update_by_id": [update] if update else [],
        }
        self.calls = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        path, body = request.url.path, json.loads(request.content)
        self.MODELS[path].model_validate(body)
        self.calls.append((path, body))
        status, reply = self.replies[path].pop(0)
        return httpx.Response(status, json=reply)

    @property
    def paths(self) -> list[str]:
        return [path for path, _ in self.calls]


READS = ["/v1/memory.get", "/v1/memory.get"]


@pytest.fixture
def wire(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Server:
    """The server every command of a test reaches; `serve` loads its answers."""
    return _wired(monkeypatch, tmp_path, _Server())


def _restore(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    argv = ["history", "restore", "deploy/window", "--namespace", "team", "--version", str(OLDER)]
    code = cli.main([*argv, "--org", "acme", *args])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _refused(
    wire: _Server,
    capsys: pytest.CaptureFixture[str],
    head: dict[str, Any],
    version: dict[str, Any],
) -> list[str]:
    """The lines of standard error a restore over `head` from `version` prints, the same
    without `--apply` and with it and the hash, after exiting 1 with nothing on standard
    output and no write."""
    printed = []
    for flags in ((), APPLY):
        wire.serve(head, version, update=(200, WROTE))
        code, out, err = _restore(capsys, *flags)
        assert (code, out, wire.paths) == (1, "", READS)
        printed.append(err.splitlines())
    assert printed[0] == printed[1]
    return printed[0]


def test_a_dry_run_prints_both_texts_the_hash_and_the_command_and_writes_nothing(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Without `--apply` the command reads today's row, then the version, prints both
    texts, the hash of the current one and the command that writes, and sends no write.
    Fails when `restore` is not an action, when a read carries a time field it should
    not, or when a third call is made."""
    wire.serve(HEAD, VERSION, update=(200, WROTE))
    code, out, err = _restore(capsys)
    assert (code, err) == (0, "")
    assert out.splitlines() == DRY_RUN
    assert wire.paths == READS
    (_, first), (_, second) = wire.calls
    scope = {"org": "acme", "namespace": "team", "memory_key": "deploy/window"}
    # `-` is what the client fills for a user and a session the command was not given.
    row = {"agent": "*", "user_id": "-", "session_id": "-"}
    assert {k: first[k] for k in (*scope, *row)} == {**scope, **row}
    assert not {"version", "known_as_of", "as_of"} & set(first)
    assert second == {**first, "version": OLDER}


def test_the_printed_command_names_the_flags_given(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """The identity flags reach both reads and the printed command, in the order the
    help gives; `--server` and `--profile` are kept; a key with a space is quoted."""
    named = {"agent": "bot", "user_id": "u-1", "session_id": "s-1"}
    wire.serve({**HEAD, **named}, {**VERSION, **named})
    flags = ("--agent", "bot", "--user-id", "u-1", "--session-id", "s-1")
    code, out, _ = _restore(capsys, *flags)
    assert code == 0
    for _, body in wire.calls:
        assert {k: body[k] for k in named} == named
    assert out.splitlines()[-1] == (
        f"  loom history restore deploy/window --namespace team --version {OLDER} "
        f"--agent bot --user-id u-1 --session-id s-1 --org acme "
        f"--apply --if-match-sha256 {HEAD_SHA}"
    )
    args = argparse.Namespace(
        key="deploy window",
        namespace="team",
        version=OLDER,
        agent="*",
        user_id=None,
        session_id=None,
        org=None,
        server="http://loom.example",
        profile="work",
    )
    assert cli_history_restore.command_line(args, HEAD_SHA) == (
        f"loom history restore 'deploy window' --namespace team --version {OLDER} "
        f"--server http://loom.example --profile work --apply --if-match-sha256 {HEAD_SHA}"
    )


def test_apply_without_the_hash_is_a_usage_error(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """`--apply` alone exits 2 before any request: a hash read and sent in one run would
    approve a text nobody saw."""
    wire.serve(HEAD, VERSION, update=(200, WROTE))
    code, out, err = _restore(capsys, "--apply")
    assert (code, out, wire.calls) == (2, "", [])
    assert err.startswith("loom history restore: --apply needs --if-match-sha256")


def test_apply_sends_the_versions_value_over_the_current_row_with_the_hash_given(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """The one write names the current row's id, the version's value and the hash the
    flag gave, which is not the hash this run read; the cap is passed back only when the
    row has one; a value that is not text is sent as it was read."""
    wire.serve(HEAD, VERSION, update=(200, WROTE))
    code, out, err = _restore(capsys, *APPLY)
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        f"restored version {OLDER} of deploy/window in team as version {WRITTEN}",
        f"  sha256: {NEW_SHA}",
    ]
    assert wire.paths == [*READS, "/v1/memory.update_by_id"]
    body = wire.calls[2][1]
    sent = {"memory_id": MEMORY_ID, "value": VERSION["value"], "if_match_sha256": GIVEN_SHA}
    assert {k: body[k] for k in ("org", *sent)} == {"org": "acme", **sent}
    assert not {"char_limit", "tags", "revive", "entities"} & set(body)

    capped = {**HEAD, "char_limit": 2000}
    wire.serve(capped, VERSION, update=(200, WROTE))
    assert _restore(capsys, *APPLY)[0] == 0
    assert wire.calls[2][1]["char_limit"] == 2000

    record = {"window": "Monday", "after": ["the freeze"]}
    typed = {**VERSION, "value": record}
    wire.serve(HEAD, typed, HEAD, typed, update=(200, WROTE))
    code, out, _ = _restore(capsys)
    assert code == 0
    assert json.dumps(record, indent=2) in out
    assert _restore(capsys, *APPLY)[0] == 0
    assert wire.calls[4][1]["value"] == record


def test_a_text_that_changed_since_the_read_exits_1_and_says_to_read_again(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """A 409 `PRECONDITION_FAILED` says to read again and prints no hash: the hash the
    server names would approve a text the person has not read."""
    refusal = {
        "detail": {
            "code": "PRECONDITION_FAILED",
            "message": f"if_match_sha256 does not match current row (current_sha256={NEW_SHA!r})",
            "current_sha256": NEW_SHA,
        }
    }
    wire.serve(HEAD, VERSION, update=(409, refusal))
    code, out, err = _restore(capsys, *APPLY)
    assert (code, out, len(wire.calls)) == (1, "", 3)
    assert err.splitlines() == [
        "loom history restore: the current text of 'deploy/window' changed since it was "
        "read, so nothing was restored; run the command without --apply to read it again"
    ]
    assert NEW_SHA not in err


def test_a_read_only_lock_is_refused_with_who_unlocks_it(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """A row the read shows locked `read_only` is refused before the write; a lock the
    write meets prints the same two lines from the refusal's detail and none of the
    server's message; a `no_delete` lock refuses no value, so the row is written."""
    lock = {"lock_mode": "read_only", "lock_reason": "frozen for the audit"}
    locked = {**HEAD, **lock, "locked_by": "human:ana", "lock_until": None}
    line = (
        "loom history restore: 'deploy/window' is locked read_only (frozen for the audit) "
        "by human:ana{until}; nothing was restored"
    )
    assert _refused(wire, capsys, locked, VERSION) == [
        line.format(until=""),
        UNLOCKS,
    ]
    bare = {**HEAD, "lock_mode": "read_only", "lock_reason": "", "locked_by": ""}
    assert _refused(wire, capsys, bare, VERSION) == [
        "loom history restore: 'deploy/window' is locked read_only (no reason recorded); "
        "nothing was restored",
        UNLOCKS,
    ]

    refusal = {
        "detail": {
            "code": "LOCKED",
            "message": "memory.update_by_id refused: memory 'deploy/window' is locked "
            "read_only. Only the user can unlock it: leave the key as it is.",
            **lock,
            "locked_by": "human:ana",
            "lock_until": "2030-02-01T00:00:00",
        }
    }
    wire.serve(HEAD, VERSION, update=(423, refusal))
    code, out, err = _restore(capsys, *APPLY)
    assert (code, out, len(wire.calls)) == (1, "", 3)
    assert err.splitlines() == [line.format(until=" until 2030-02-01T00:00:00"), UNLOCKS]
    assert "Only the user" not in err

    kept = {**HEAD, "lock_mode": "no_delete", "lock_reason": "kept for the audit"}
    wire.serve(kept, VERSION, update=(200, WROTE))
    assert _restore(capsys, *APPLY)[0] == 0
    assert wire.paths == [*READS, "/v1/memory.update_by_id"]


def test_a_version_with_no_text_cannot_be_restored(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """A redacted version, a withheld one, one that serves a null value and one the
    server finds no text for are each refused with their own line, and no write carries
    a null value, which the operation reads as "keep the value"."""
    shown = {**VERSION, "value": None, "content_sha256": None}
    redacted = {**shown, "verdict": "redacted", "redacted_at": "2030-01-03T08:00:00Z"}
    cases: list[tuple[dict[str, Any], str]] = [
        (
            {**redacted, "redaction_reason": "a customer's address\nsee the request"},
            f"version {OLDER} was redacted 2030-01-03T08:00:00Z (a customer's address"
            "\\nsee the request): it holds no text to restore",
        ),
        (
            {**shown, "verdict": "redacted"},
            f"version {OLDER} was redacted: it holds no text to restore",
        ),
        (
            {**shown, "withheld": "refused"},
            f"version {OLDER} is withheld (refused): its text matches a deletion and is not served",
        ),
        (shown, f"version {OLDER} holds no text to restore"),
        (
            {"found": False, "verdict": "no_recorded_assertion", "coverage": COVERAGE},
            f"version {OLDER} of 'deploy/window' serves no text (no_recorded_assertion): "
            "no such version is recorded, or it records a delete",
        ),
        (
            {"found": False, "verdict": "pending", "coverage": COVERAGE},
            f"version {OLDER} of 'deploy/window' serves no text (pending)",
        ),
    ]
    for version, why in cases:
        assert _refused(wire, capsys, HEAD, version) == [f"loom history restore: {why}"]


def test_a_version_of_another_row_is_not_written(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """The two reads settle a key that several rows carry differently. When they name
    two rows nothing is written, so one agent's or user's text never lands on another's
    row. Fails when the command compares nothing and posts the write."""
    line = (
        f"loom history restore: version {OLDER} of 'deploy/window' is of the row under "
        "agent bot, user -, session -; the current text is of another row (agent {agent}, "
        "user {user}, session -). Name the row with --agent, --user-id and --session-id"
    )
    other_agent = {**HEAD, "agent": "claude-code"}
    assert _refused(wire, capsys, other_agent, VERSION) == [
        line.format(agent="claude-code", user="-")
    ]
    other_user = {**HEAD, "user_id": "u-1"}
    assert _refused(wire, capsys, other_user, VERSION) == [line.format(agent="bot", user="u-1")]


def test_no_live_row_exits_1(wire: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    """A key with no live row has no current text to write over and no id to address."""
    assert _refused(wire, capsys, {"found": False}, VERSION) == [
        "loom history restore: no live row carries 'deploy/window' in 'team': there is no "
        "current text to restore over"
    ]


def test_a_version_that_is_the_current_text_is_not_written(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """A version whose hash is the current row's exits 0 and writes nothing, with
    `--apply` too: a write would add a version that changes no text."""
    same = {**VERSION, "value": HEAD["value"], "content_sha256": HEAD_SHA}
    for flags in ((), APPLY):
        wire.serve(HEAD, same, update=(200, WROTE))
        code, out, err = _restore(capsys, *flags)
        assert (code, err, wire.paths) == (0, "", READS)
        assert out.splitlines() == [
            f"version {OLDER} is the current text of deploy/window: nothing to restore"
        ]


def test_a_server_that_did_not_read_the_version_writes_nothing(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """An answer to the read by version that carries no coverage is today's text, not
    the version's: writing it back would restore nothing and claim it had."""
    today = {k: v for k, v in VERSION.items() if k != "coverage"}
    [line] = _refused(wire, capsys, HEAD, today)
    assert line == (
        "loom history restore: the server's answer carries no coverage, so it did not "
        f"read version {OLDER} (a server that does not read memory at another time "
        "answers today's state); nothing was sent"
    )


def test_an_id_no_writable_live_row_carries_exits_1(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """`updated: false` names the three causes without saying which holds, and no id."""
    wire.serve(HEAD, VERSION, update=(200, {"updated": False}))
    code, out, err = _restore(capsys, *APPLY)
    assert (code, out, len(wire.calls)) == (1, "", 3)
    assert err.splitlines() == [
        "loom history restore: nothing was restored: the memory id reaches no one live "
        "row this token can write. The row was deleted since it was read, the token is "
        "not a writer of 'team', or another namespace it writes holds the same id (revise "
        "that row by its key with loom call memory.update --org acme)"
    ]
    assert MEMORY_ID not in err


def test_the_call_a_restore_that_reached_no_row_names_carries_the_session_options(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `loom call memory.update` named to a restore that reached no row
    leaves out the `--org` and `--server` the run was given: completed and run, it
    revises a row in the default org on the default server. Fails too when it names the
    run's namespace, which is not the one that holds the row, or when a run given no
    session option prints one."""
    wire.serve(HEAD, VERSION, update=(200, {"updated": False}))
    code, _, err = _restore(capsys, *APPLY, "--server", "https://ci:s3cret@loom.example")
    call = err.strip().rpartition("with ")[2].removesuffix(")")
    assert code == 1 and call == "loom call memory.update --org acme --server https://loom.example"
    again = parsed(call)
    assert (again.cmd, again.target, again.namespace) == ("call", "memory.update", None)
    assert session_of(call) == ("acme", "https://loom.example", None)
    wire.serve(HEAD, VERSION, update=(200, {"updated": False}))
    argv = ["history", "restore", "deploy/window", "--namespace", "team", "--version", str(OLDER)]
    assert cli.main([*argv, *APPLY]) == 1
    assert capsys.readouterr().err.endswith("by its key with loom call memory.update)\n")


def test_any_other_refusal_prints_the_servers_words(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """A 409 of another code arrives as the class of a changed text. It is told apart by
    its code and keeps the server's own words."""
    refusal = {"detail": {"code": "PINNED_CONFLICT", "message": "a pinned memory disagrees"}}
    wire.serve(HEAD, VERSION, update=(409, refusal))
    code, out, err = _restore(capsys, *APPLY)
    assert (code, out) == (1, "")
    assert "PINNED_CONFLICT" in err and "a pinned memory disagrees" in err
    assert "changed since" not in err


def test_json_prints_the_two_reads_or_the_write(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """`--json` prints the answers of the operations the run called: the two reads under
    `head` and `version` when no write was sent, with the closing lines on standard
    error, and the write's answer when one was; the exit code follows `updated`. Fails
    when `--apply` over a version that is the current text prints no JSON."""
    wire.serve(HEAD, VERSION)
    code, out, err = _restore(capsys, "--json")
    assert code == 0 and json.loads(out) == {"head": HEAD, "version": VERSION}
    assert err.splitlines() == DRY_RUN[-2:]
    for answer, exit_code in ((WROTE, 0), ({"updated": False}, 1)):
        wire.serve(HEAD, VERSION, update=(200, answer))
        code, out, _ = _restore(capsys, *APPLY, "--json")
        assert code == exit_code and json.loads(out) == answer
    same = {**VERSION, "content_sha256": HEAD_SHA}
    for flags in ((), APPLY):
        wire.serve(HEAD, same, update=(200, WROTE))
        code, out, err = _restore(capsys, *flags, "--json")
        assert (code, wire.paths) == (0, READS)
        assert json.loads(out) == {"head": HEAD, "version": same}
        assert err.splitlines() == [
            f"version {OLDER} is the current text of deploy/window: nothing to restore"
        ]


def test_a_hash_that_is_not_the_current_one_is_named_by_the_dry_run(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """A dry run given `--if-match-sha256` says when that hash is not the current
    text's, above the command, and says nothing when it is."""
    wire.serve(HEAD, VERSION, HEAD, VERSION)
    code, out, _ = _restore(capsys, "--if-match-sha256", GIVEN_SHA)
    assert code == 0
    assert out.splitlines()[-4:] == [
        "",
        "--if-match-sha256 is not the hash of the current text",
        *DRY_RUN[-2:],
    ]
    code, out, _ = _restore(capsys, "--if-match-sha256", HEAD_SHA)
    assert code == 0 and out.splitlines() == DRY_RUN


def test_the_files_that_carry_the_memory_are_listed(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Each instruction file that carries the current text has its line under the hash;
    a file whose rewrite was declined carries no line of the memory and is not listed."""
    repo = {"repo": "github.com/acme/app", "repo_name": "acme/app"}
    refs = [
        {**repo, "path": "AGENTS.md", "state": "present", "current": True},
        {**repo, "path": "docs/CLAUDE.md", "state": "kept", "current": False},
        {**repo, "path": "CLAUDE.md", "state": "declined", "current": False},
        {"repo": "github.com/acme/api", "path": "", "state": "present", "current": True},
    ]
    wire.serve({**HEAD, "instruction_refs": refs}, VERSION)
    code, out, _ = _restore(capsys)
    assert code == 0
    assert out.splitlines() == [
        *DRY_RUN[:4],
        "  in file: AGENTS.md of acme/app",
        "  in file: docs/CLAUDE.md of acme/app (older wording)",
        "  in file: an instruction file of github.com/acme/api",
        *DRY_RUN[4:],
    ]


def test_the_servers_notes_go_to_standard_error(
    wire: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """What the server did not apply and what an answer is missing are printed after the
    text, on standard error, a line once: of the two reads when no write was sent, of
    the write's answer when one was. `--json` prints none, the answers hold them."""
    missing = {"degraded": ["recall counts not read"]}
    partial, earlier = {**HEAD, **missing}, {**VERSION, **missing}
    wire.serve(partial, earlier, partial, earlier)
    code, out, err = _restore(capsys)
    assert code == 0 and out.splitlines() == DRY_RUN
    assert err.splitlines() == ["degraded: recall counts not read"]
    code, _, err = _restore(capsys, "--json")
    assert code == 0 and err.splitlines() == DRY_RUN[-2:]
    # A version that is the current text sends no write, with `--apply` too: the
    # notes are the two reads'.
    wire.serve(partial, {**earlier, "content_sha256": HEAD_SHA}, update=(200, WROTE))
    code, _, err = _restore(capsys, *APPLY)
    assert (code, wire.paths) == (0, READS)
    assert err.splitlines() == ["degraded: recall counts not read"]

    answer = {**WROTE, "ignored_args": ["char_limit"]}
    wire.serve(partial, VERSION, update=(200, answer))
    code, _, err = _restore(capsys, *APPLY)
    assert code == 0 and err.splitlines() == ["not applied by the server: char_limit"]
    wire.serve(partial, VERSION, update=(200, answer))
    code, out, err = _restore(capsys, *APPLY, "--json")
    assert (code, err) == (0, "") and json.loads(out) == answer


def test_the_fields_the_command_reads_are_fields_of_the_ops() -> None:
    """Every name the command reads off an answer, and every key it sends, is a field of
    the operation's model: a renamed wire field fails here and not at a terminal. The
    stand-in answers above hold no name the models lack."""
    read = {
        *("found", "memory_id", "value", "version", "updated_at", "actor", "content_sha256"),
        *("char_limit", "lock_mode", "lock_reason", "locked_by", "lock_until"),
        *("instruction_refs", "agent", "user_id", "session_id"),
        *("verdict", "withheld", "redacted_at", "redaction_reason", "recorded_at", "coverage"),
    }
    served = set(MemoryGetOutput.model_fields)
    assert read <= served
    assert (set(HEAD) | set(VERSION)) <= served
    assert {"updated", "new_version", "content_sha256"} <= set(MemoryUpdateByIdOutput.model_fields)
    assert set(WROTE) <= set(MemoryUpdateByIdOutput.model_fields)
    assert {"state", "path", "repo_name", "repo", "current"} <= set(InstructionRef.model_fields)
    marks = {"valid_from", "valid_basis", "valid_to", "amend", "redacted_at", "redaction_reason"}
    assert marks | {"withheld"} <= set(_MemoryHistoryRow.model_fields)
    sent = {"memory_id", "value", "if_match_sha256", "char_limit"}
    assert sent <= set(MemoryUpdateByIdInput.model_fields)
