"""`loom guardrails` (the Python SDK's command): `rules show`, `set` and `clear` read and
change the extraction rules of an org or a namespace, and `never-save list`, `add`,
`remove` and `sweep` manage the patterns a namespace never saves.

These tests fail when a write is sent without `--apply`, when a rules request for the org
carries a namespace or one for a namespace carries none, when a rules file the server
would refuse is sent or its text is printed in a refusal, when an add names an author or
asks for a sweep, when a dry run prints a pattern other than the one named, when a
refusal exits 0 or loses the server's code, when a role refusal does not name the role,
and when a note of an answer reaches standard output.
"""

from __future__ import annotations

import argparse
import io
import json
from pathlib import Path
from typing import Any, get_args

import httpx
import pytest
from loom import cli, cli_guardrails
from pydantic import BaseModel

from server.cli.login import SDK_COMMANDS
from server.memory.api import models_blacklist, models_extraction_policy
from server.memory.api.models_blacklist import (
    BlacklistAddInput,
    BlacklistAddOutput,
    BlacklistListInput,
    BlacklistListOutput,
    BlacklistRemoveInput,
    BlacklistRemoveOutput,
    BlacklistSweepInput,
    BlacklistSweepOutput,
    PatternType,
    _BlacklistRow,
)
from server.memory.api.models_extraction_policy import (
    ExtractionPolicyClearInput,
    ExtractionPolicyGetInput,
    ExtractionPolicyOutput,
    ExtractionPolicySetInput,
    NamespacePolicy,
)
from server.memory.domain import extraction_policy
from tests.unit.cli_commands import parsed
from tests.unit.test_cli_curator import _wired

BEARER = "private-admin-bearer"
# What the session stamps on every call beside the org and the namespace.
SESSION = {"agent": "loom-cli", "user_id": "-", "session_id": "-", "run_id": "-"}
ORG = {"org": "acme"}
TEAM = {"org": "acme", "namespace": "team"}
RULES_GET, RULES_SET = cli_guardrails.RULES_GET_OP, cli_guardrails.RULES_SET_OP
RULES_CLEAR, LIST, ADD = (
    cli_guardrails.RULES_CLEAR_OP,
    cli_guardrails.LIST_OP,
    cli_guardrails.ADD_OP,
)
REMOVE, SWEEP = cli_guardrails.REMOVE_OP, cli_guardrails.SWEEP_OP
HINT = cli_guardrails.DRY_RUN_HINT
SET_AT, HIT_AT, CREATED = "2027-01-10T09:00:00Z", "2027-01-12T10:00:00Z", "2027-01-05T08:00:00Z"
ORG_RULES = "Never store credentials.\nNever store card numbers."
TEAM_RULES = "Never store patient names."
# A namespace that adds rules to the org's, as `extraction_policy.get` answers its scope.
ADDED = {
    "org_policy": ORG_RULES,
    "policy": TEAM_RULES,
    "updated_by": "human:ann",
    "updated_at": SET_AT,
    "effective": f"{ORG_RULES}\n\n{TEAM_RULES}",
}
NEW_RULES = "Never store card numbers."
ON_TEAM = ("--scope", "namespace", "--namespace", "team")
BLOCK = [
    "  pattern  sk-live-",
    "  type     substring",
    "  scope    namespace",
    "  reason   API keys",
    "  author   human:ann",
    f"  hits     12, last {HIT_AT}",
]
NOT_LISTED = "no pattern with this id is among those that apply to team (the newest 1000 are read)"
_INPUTS: dict[str, type[BaseModel]] = {
    RULES_GET: ExtractionPolicyGetInput,
    RULES_SET: ExtractionPolicySetInput,
    RULES_CLEAR: ExtractionPolicyClearInput,
}


def _row(pattern_id: str = "p-1", **more: Any) -> dict[str, Any]:
    """A namespace's substring pattern with a reason and hits, as `blacklist.list`
    serves a row."""
    fields = {
        "pattern_id": pattern_id,
        **TEAM,
        "pattern": "sk-live-",
        "pattern_type": "substring",
        "scope": "namespace",
        "reason": "API keys",
        "created_by": "human:ann",
        "hit_count": 12,
        "last_hit_at": HIT_AT,
        "created_at": CREATED,
        **more,
    }
    return _BlacklistRow(**fields).model_dump(mode="json")


class _Server:
    """A deployment's seven guardrail operations. Each body is read through the
    operation's input model and kept without what the session stamps on it, and each
    answer is its output model's. `rules` are the fields of the rules answer, `rows` the
    patterns listed, `refusals` refuses one operation while the others are served,
    `extra` lays keys over one operation's answer and `without` takes keys out of it."""

    def __init__(self) -> None:
        self.rules: dict[str, Any] = {}
        self.rows: list[dict[str, Any]] = [_row()]
        self.removed = True
        self.swept: dict[str, Any] = {"matched": 0, "tombstoned": 0, "truncated": False}
        self.refusals: dict[str, tuple[int, dict[str, Any] | str]] = {}
        self.extra: dict[str, dict[str, Any]] = {}
        self.without: dict[str, tuple[str, ...]] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]

    def _answer(self, op: str, body: dict[str, Any]) -> BaseModel:
        if op in _INPUTS:
            asked: Any = _INPUTS[op].model_validate(body)
            return ExtractionPolicyOutput(
                org=asked.org, scope=asked.scope, namespace=asked.namespace, **self.rules
            )
        if op == LIST:
            asked = BlacklistListInput.model_validate(body)
            rows = [row for row in self.rows if asked.scope in (None, row["scope"])]
            return BlacklistListOutput(rows=rows[: asked.limit])
        if op == ADD:
            BlacklistAddInput.model_validate(body)
            return BlacklistAddOutput(pattern_id="p-new", created_at=CREATED)
        if op == REMOVE:
            BlacklistRemoveInput.model_validate(body)
            return BlacklistRemoveOutput(
                removed=self.removed, removed_at=CREATED if self.removed else None
            )
        assert op == SWEEP, op
        asked = BlacklistSweepInput.model_validate(body)
        return BlacklistSweepOutput(pattern_id=asked.pattern_id, **self.swept)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        session = {name: body.pop(name, None) for name in SESSION}
        assert session == SESSION, session
        self.calls.append((op, body))
        if op in self.refusals:
            status, detail = self.refusals[op]
            return httpx.Response(status, json={"detail": detail})
        answer = self._answer(op, body).model_dump(mode="json")
        for key in self.without.get(op, ()):
            del answer[key]
        return httpx.Response(200, json={**answer, **self.extra.get(op, {})})


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Server:
    return _wired(monkeypatch, tmp_path, _Server())


@pytest.fixture
def rules_file(tmp_path: Path) -> str:
    """A file that holds one rule and a trailing line break."""
    path = tmp_path / "rules.txt"
    path.write_text(f"{NEW_RULES}\n", encoding="utf-8")
    return str(path)


def _run(capsys: pytest.CaptureFixture[str], *args: str, prog: str = "") -> tuple[int, str, str]:
    """Run `loom guardrails <args> --org acme`."""
    argv = ["guardrails", *args, "--org", "acme"]
    code = cli.main(argv, prog=prog) if prog else cli.main(argv)
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _usage(capsys: pytest.CaptureFixture[str], *args: str) -> str:
    """What argparse says on standard error when it refuses `args` with exit 2."""
    with pytest.raises(SystemExit) as refused:
        _run(capsys, *args)
    assert refused.value.code == 2
    return capsys.readouterr().err


def _subcommands(parser: argparse.ArgumentParser) -> dict[str, argparse.ArgumentParser]:
    held = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    return dict(held.choices)


def test_the_command_is_in_both_command_lists() -> None:
    assert "guardrails" in cli.COMMANDS and "guardrails" in SDK_COMMANDS
    assert ("guardrails", cli_guardrails) in cli.FAMILIES
    assert len(SDK_COMMANDS["guardrails"]) <= 200
    assert "`loom guardrails --help`" in SDK_COMMANDS["guardrails"]


def test_the_constants_are_the_servers() -> None:
    assert get_args(models_extraction_policy.Scope) == cli_guardrails.RULE_SCOPES
    assert get_args(PatternType) == cli_guardrails.PATTERN_TYPES
    assert get_args(models_blacklist.Scope) == cli_guardrails.PATTERN_SCOPES
    assert extraction_policy.MAX_CHARS == cli_guardrails.MAX_RULES_CHARS
    bounds = BlacklistListInput.model_fields["limit"].metadata
    assert [bound.le for bound in bounds if hasattr(bound, "le")] == [cli_guardrails.LIST_LIMIT]
    family = _subcommands(cli.build_parser())["guardrails"]
    registered = {
        (group, action)
        for group, parser in _subcommands(family).items()
        for action in _subcommands(parser)
    }
    assert set(cli_guardrails.NEEDS) == registered and len(registered) == 7


def test_rules_show_with_a_namespace_reads_its_scope_and_prints_three_blocks(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.rules = ADDED
    code, out, err = _run(capsys, "rules", "show", "--namespace", "team")
    assert (code, err) == (0, "")
    assert server.calls == [(RULES_GET, {**TEAM, "scope": "namespace"})]
    assert out.split("\n") == [
        "extraction rules of namespace team in acme",
        "for the org:",
        "  Never store credentials.",
        "  Never store card numbers.",
        f"added for team, set by human:ann at {SET_AT}:",
        "  Never store patient names.",
        "in force:",
        "  Never store credentials.",
        "  Never store card numbers.",
        "  ",
        "  Never store patient names.",
        "",
    ]
    # `--json` is the operation's answer, unchanged.
    code, out, err = _run(capsys, "rules", "show", "--namespace", "team", "--json")
    answer = ExtractionPolicyOutput(**TEAM, scope="namespace", **ADDED).model_dump(mode="json")
    assert (code, err) == (0, "") and json.loads(out) == answer
    # A scope with no rules says so in each block, and names nobody.
    server.rules = {}
    code, out, _ = _run(capsys, "rules", "show", "--namespace", "team")
    empty = ["added for team:", "  none added"]
    in_force = ["in force:", "  none: extraction stores what it finds", ""]
    assert code == 0 and out.split("\n") == [
        "extraction rules of namespace team in acme",
        "for the org:",
        "  none set",
        *empty,
        *in_force,
    ]
    # A server that answers no `org_policy` gets no block for it.
    server.without[RULES_GET] = ("org_policy",)
    _, out, _ = _run(capsys, "rules", "show", "--namespace", "team")
    assert out.split("\n") == ["extraction rules of namespace team in acme", *empty, *in_force]
    # A rule is its writer's text: a control character in it is shown escaped.
    server.rules = {"effective": "Never\x1b[2Jstore keys."}
    _, out, _ = _run(capsys, "rules", "show", "--namespace", "team")
    assert "  Never\\x1b[2Jstore keys." in out.split("\n") and "\x1b" not in out


def test_the_command_that_reads_one_namespaces_rules_carries_the_session_options(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `loom guardrails rules show` the org's rules name leaves out the
    `--org` and `--server` the run was given: copied, it reads a namespace of the default
    org on the default server. Fails too when a run given neither prints one."""
    server.rules = {"policy": ORG_RULES, "namespace_policies": [NamespacePolicy(namespace="team")]}
    code, out, _ = _run(capsys, "rules", "show", "--server", "https://loom.example")
    line = out.split("\n")[-2].removeprefix("read one: ")
    assert code == 0
    assert line == (
        "loom guardrails rules show --namespace NAME --org acme --server https://loom.example"
    )
    read = parsed(line)
    assert (read.cmd, read.namespace) == ("guardrails", "NAME")
    assert (read.org, read.server, read.profile) == ("acme", "https://loom.example", None)
    # A run given no session option.
    assert cli.main(["guardrails", "rules", "show"]) == 0
    assert capsys.readouterr().out.split("\n")[-2] == (
        "read one: loom guardrails rules show --namespace NAME"
    )


def test_rules_show_without_a_namespace_reads_the_org_scope(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    adds = [
        NamespacePolicy(namespace="team", updated_by="human:ann", updated_at=SET_AT),
        NamespacePolicy(namespace="ops"),
    ]
    server.rules = {
        "policy": ORG_RULES,
        "org_policy": ORG_RULES,
        "effective": ORG_RULES,
        "updated_by": "human:root",
        "updated_at": CREATED,
        "namespace_policies": adds,
    }
    code, out, err = _run(capsys, "rules", "show")
    assert (code, err) == (0, "")
    # The org's rules are asked for with no namespace: the body holds no such key.
    assert server.calls == [(RULES_GET, {**ORG, "scope": "org"})]
    assert out.split("\n") == [
        f"extraction rules of the org acme, set by human:root at {CREATED}:",
        "  Never store credentials.",
        "  Never store card numbers.",
        "namespaces that add rules: 2",
        f"  team, set by human:ann at {SET_AT}",
        "  ops",
        "read one: loom guardrails rules show --namespace NAME --org acme",
        "",
    ]
    server.rules = {}
    code, out, _ = _run(capsys, "rules", "show")
    assert code == 0 and out.split("\n") == [
        "extraction rules of the org acme:",
        "  none set",
        "no namespace adds rules",
        "",
    ]


def test_rules_set_is_a_dry_run_until_apply(
    server: _Server,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    rules_file: str,
) -> None:
    server.rules = ADDED
    code, out, err = _run(capsys, "rules", "set", *ON_TEAM, "--from", rules_file)
    # The dry run reads the scope and sends no set.
    assert server.calls == [(RULES_GET, {**TEAM, "scope": "namespace"})]
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "would set the extraction rules of namespace team in acme",
        f"now, set by human:ann at {SET_AT}:",
        "  Never store patient names.",
        "new, 25 characters:",
        "  Never store card numbers.",
        HINT,
        "",
    ]
    code, out, err = _run(capsys, "rules", "set", *ON_TEAM, "--from", rules_file, "--json")
    read = ExtractionPolicyOutput(**TEAM, scope="namespace", **ADDED).model_dump(mode="json")
    assert (code, err) == (0, f"{HINT}\n") and json.loads(out) == read
    # `--apply` sends the stripped text and reads nothing first.
    server.calls.clear()
    code, out, err = _run(capsys, "rules", "set", *ON_TEAM, "--from", rules_file, "--apply")
    assert server.calls == [(RULES_SET, {**TEAM, "scope": "namespace", "policy": NEW_RULES})]
    wrote = "set the extraction rules of namespace team in acme: 25 characters\n"
    assert (code, out, err) == (0, wrote, "")
    code, out, err = _run(
        capsys, "rules", "set", *ON_TEAM, "--from", rules_file, "--apply", "--json"
    )
    assert (code, err) == (0, "") and json.loads(out) == read
    # The org's rules: no namespace in the read, none in the write.
    server.calls.clear()
    code, out, _ = _run(capsys, "rules", "set", "--scope", "org", "--from", rules_file)
    assert code == 0 and server.calls == [(RULES_GET, {**ORG, "scope": "org"})]
    assert out.split("\n")[0] == "would set the extraction rules of the org acme"
    # Standard input is read as bytes, as a file is.
    monkeypatch.setattr("sys.stdin", io.TextIOWrapper(io.BytesIO(b"  Never store keys.\n\n")))
    code, out, _ = _run(capsys, "rules", "set", "--scope", "org", "--from", "-", "--apply")
    assert server.calls[-1] == (RULES_SET, {**ORG, "scope": "org", "policy": "Never store keys."})
    assert (code, out) == (0, "set the extraction rules of the org acme: 17 characters\n")


def test_rules_set_refuses_a_file_it_cannot_send(
    server: _Server, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    secret = "card 4111"
    missing, binary, blank, long = (tmp_path / name for name in ("no", "bin", "blank", "long"))
    binary.write_bytes(secret.encode() + b"\xff\xfe")
    blank.write_text(" \n\t\n", encoding="utf-8")
    long.write_text(secret + "x" * (4097 - len(secret)), encoding="utf-8")
    refused = {
        missing: f"cannot read {missing}: No such file or directory",
        binary: f"{binary} is not UTF-8 text",
        blank: f"{blank} holds no rules; loom guardrails rules clear removes a scope's rules",
        long: "the rules are 4097 characters; a scope holds at most 4096",
    }
    for path, why in refused.items():
        for mode in ((), ("--apply",)):
            code, out, err = _run(capsys, "rules", "set", *ON_TEAM, "--from", str(path), *mode)
            assert (code, out, err) == (2, "", f"loom guardrails rules set: {why}\n")
            # A refusal names the file, never what it holds.
            assert secret not in err
    assert server.calls == []
    # The bound is the server's: a text of exactly that many characters is sent.
    long.write_text("x" * 4096 + "\n", encoding="utf-8")
    code, out, _ = _run(capsys, "rules", "set", *ON_TEAM, "--from", str(long), "--apply")
    assert code == 0 and out.endswith(": 4096 characters\n")
    assert server.calls == [(RULES_SET, {**TEAM, "scope": "namespace", "policy": "x" * 4096})]


def test_the_scope_and_the_namespace_of_a_rules_write_must_agree(
    server: _Server, capsys: pytest.CaptureFixture[str], rules_file: str
) -> None:
    for action, more in (("set", ("--from", rules_file)), ("clear", ())):
        for mode in ((), ("--apply",)):
            code, out, err = _run(capsys, "rules", action, "--scope", "namespace", *more, *mode)
            said = f"loom guardrails rules {action}: --scope namespace needs --namespace\n"
            assert (code, out, err) == (2, "", said)
            code, out, err = _run(
                capsys, "rules", action, "--scope", "org", "--namespace", "team", *more, *mode
            )
            assert (code, out) == (2, "")
            assert err.startswith(f"loom guardrails rules {action}: --scope org ")
            assert err.endswith("; drop --namespace, or pass --scope namespace\n")
        # The scope is never taken from the namespace alone.
        assert "--scope" in _usage(capsys, "rules", action, "--namespace", "team", *more)
        both = _usage(capsys, "rules", action, *ON_TEAM, *more, "--apply", "--dry-run")
        assert "not allowed with argument" in both
    assert server.calls == []


def test_rules_clear_is_a_dry_run_until_apply(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.rules = ADDED
    code, out, err = _run(capsys, "rules", "clear", *ON_TEAM)
    assert server.calls == [(RULES_GET, {**TEAM, "scope": "namespace"})]
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "would clear the extraction rules of namespace team in acme",
        f"now, set by human:ann at {SET_AT}:",
        "  Never store patient names.",
        "the org's rules stay in force in team",
        HINT,
        "",
    ]
    code, out, err = _run(capsys, "rules", "clear", *ON_TEAM, "--json")
    assert (code, err) == (0, f"{HINT}\n") and json.loads(out)["policy"] == TEAM_RULES
    server.calls.clear()
    code, out, _ = _run(capsys, "rules", "clear", "--scope", "org")
    assert code == 0 and server.calls == [(RULES_GET, {**ORG, "scope": "org"})]
    assert out.split("\n")[0] == "would clear the extraction rules of the org acme"
    assert out.split("\n")[-3:] == ["rules added for a namespace stay in force there", HINT, ""]
    # A scope with no rules has nothing to clear, and no command to run again.
    server.rules = {}
    code, out, err = _run(capsys, "rules", "clear", *ON_TEAM)
    said = "namespace team in acme holds no extraction rules: nothing to clear\n"
    assert (code, out, err) == (0, said, "")
    # `--apply` sends the clear and reads nothing first.
    server.calls.clear()
    code, out, err = _run(capsys, "rules", "clear", *ON_TEAM, "--apply")
    assert server.calls == [(RULES_CLEAR, {**TEAM, "scope": "namespace"})]
    assert (code, out, err) == (0, "namespace team in acme holds no extraction rules now\n", "")
    code, out, _ = _run(capsys, "rules", "clear", "--scope", "org", "--apply")
    assert server.calls[-1] == (RULES_CLEAR, {**ORG, "scope": "org"})
    assert (code, out) == (0, "the org acme holds no extraction rules now\n")


def test_never_save_list_prints_each_pattern_with_its_hits_and_reason(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    card = {"pattern": "[0-9]{16}", "pattern_type": "regex", "scope": "org", "reason": ""}
    server.rows = [
        _row(),
        _row("p-2", **card, created_by="human:root", hit_count=0, namespace=""),
        _row("p-3", pattern="token\x1b[2J", scope="global", reason="", created_by="", hit_count=3),
    ]
    code, out, err = _run(capsys, "never-save", "list", "--namespace", "team")
    assert (code, err) == (0, "")
    # The op's maximum, and no scope: every pattern that applies to the namespace.
    assert server.calls == [(LIST, {**TEAM, "limit": 1000})]
    assert out.split("\n") == [
        "p-1  substring  namespace  hits 12  human:ann   sk-live-",
        "  reason: API keys",
        "p-2  regex      org        hits 0   human:root  [0-9]{16}",
        "p-3  substring  global     hits 3   -           token\\x1b[2J",
        "",
    ]
    code, out, err = _run(capsys, "never-save", "list", "--namespace", "team", "--json")
    assert (code, err) == (0, "") and json.loads(out) == {"rows": server.rows}
    code, out, _ = _run(capsys, "never-save", "list", "--namespace", "team", "--scope", "org")
    assert server.calls[-1] == (LIST, {**TEAM, "limit": 1000, "scope": "org"})
    assert code == 0 and out.startswith("p-2  regex  org  hits 0  human:root  [0-9]{16}\n")
    server.rows = []
    code, out, _ = _run(capsys, "never-save", "list", "--namespace", "team")
    assert (code, out) == (0, "No never-save pattern applies to team.\n")
    code, out, _ = _run(capsys, "never-save", "list", "--namespace", "team", "--scope", "org")
    assert (code, out) == (0, "No org never-save pattern applies to team.\n")
    # A full answer may be a cut one: the op has no count of the rest.
    server.rows = [_row(f"p-{n}", reason="") for n in range(1000)]
    code, out, _ = _run(capsys, "never-save", "list", "--namespace", "team")
    lines = out.split("\n")
    assert code == 0 and len(lines) == 1002
    assert lines[-2] == "the newest 1000 are listed; older ones may apply too"
    server.rows.pop()
    _, out, _ = _run(capsys, "never-save", "list", "--namespace", "team")
    assert "are listed" not in out and len(out.split("\n")) == 1000


def test_never_save_add_sends_the_pattern_and_never_an_author(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    add = ("never-save", "add", " sk-live ", "--namespace", "team", "--type", "substring")
    code, out, err = _run(capsys, *add, "--reason", "API keys")
    assert (code, err) == (0, "")
    # The pattern as typed, and nothing the flags do not name: no author, no sweep, no scope.
    sent = {**TEAM, "pattern": " sk-live ", "pattern_type": "substring", "reason": "API keys"}
    assert server.calls == [(ADD, sent)]
    sweep = "guardrails never-save sweep p-new --namespace team --org acme"
    assert out.split("\n") == [
        "added p-new: writes that match are refused in namespace team",
        f"what is already stored stays until swept: python -m loom {sweep}",
        "",
    ]
    # The printed command is the program as it was run, with the session flags given.
    code, out, _ = _run(capsys, *add, "--reason", "API keys", prog="loom")
    assert out.split("\n")[1] == f"what is already stored stays until swept: loom {sweep}"
    url = "http://example.invalid"
    _, out, _ = _run(capsys, *add, "--reason", "API keys", "--server", url, "--scope", "org")
    assert server.calls[-1] == (ADD, {**sent, "scope": "org"})
    assert out.split("\n")[:2] == [
        "added p-new: writes that match are refused in every namespace of acme",
        f"what is already stored stays until swept: python -m loom {sweep} --server {url}",
    ]
    _, out, _ = _run(capsys, *add, "--reason", "API keys", "--scope", "global")
    assert out.startswith("added p-new: writes that match are refused in every org of this ")
    # A value that begins with `-` stays one word, so the printed command parses.
    odd = ("never-save", "add", "x", "--namespace=-odd", "--type", "regex", "--reason", "r")
    _, out, _ = _run(capsys, *odd)
    assert out.split("\n")[1].endswith(" never-save sweep p-new --namespace=-odd --org acme")
    code, out, err = _run(capsys, *add, "--reason", "API keys", "--json")
    answer = BlacklistAddOutput(pattern_id="p-new", created_at=CREATED).model_dump(mode="json")
    assert (code, err) == (0, "") and json.loads(out) == answer
    # A blank pattern or reason is refused before any request, and so is no type.
    server.calls.clear()
    blank = ("never-save", "add", " \t", "--namespace", "team", "--type", "regex")
    code, out, err = _run(capsys, *blank, "--reason", "API keys")
    assert (code, out, err) == (2, "", "loom guardrails never-save add: PATTERN is blank\n")
    code, out, err = _run(capsys, *add, "--reason", "  ")
    why = "loom guardrails never-save add: --reason is blank: say why the pattern exists\n"
    assert (code, out, err) == (2, "", why)
    assert "--type" in _usage(capsys, *add[:5], "--reason", "API keys")
    assert "--reason" in _usage(capsys, *add)
    assert server.calls == []


def test_never_save_remove_is_a_dry_run_until_apply(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.rows = [_row("p-0", pattern="other"), _row()]
    code, out, err = _run(capsys, "never-save", "remove", "p-1", "--namespace", "team")
    # The dry run lists what applies to the namespace and sends no remove.
    assert server.calls == [(LIST, {**TEAM, "limit": 1000})]
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "would remove the never-save pattern p-1",
        *BLOCK,
        "once removed, writes that match are saved again in namespace team; memories a sweep "
        "deleted stay deleted",
        HINT,
        "",
    ]
    code, out, err = _run(capsys, "never-save", "remove", "p-1", "--namespace", "team", "--json")
    assert (code, err) == (0, f"{HINT}\n") and json.loads(out) == _row()
    # A pattern nobody hit and nobody signed: no last hit, and a dash for each blank.
    server.rows = [_row(reason="", created_by="", hit_count=0, last_hit_at=None, scope="global")]
    _, out, _ = _run(capsys, "never-save", "remove", "p-1", "--namespace", "team")
    assert out.split("\n")[3:8] == [
        "  scope    global",
        "  reason   -",
        "  author   -",
        "  hits     0",
        "once removed, writes that match are saved again in every org of this deployment; "
        "memories a sweep deleted stay deleted",
    ]
    # `--apply` sends the id and reads nothing first.
    server.calls.clear()
    apply = ("never-save", "remove", "p-1", "--namespace", "team", "--apply")
    code, out, err = _run(capsys, *apply)
    assert server.calls == [(REMOVE, {**TEAM, "pattern_id": "p-1"})]
    assert (code, out, err) == (0, "removed the never-save pattern p-1\n", "")
    # The op answers an unknown id, another org's pattern and one the caller does not
    # administer alike: the command says no more than the op does.
    server.removed = False
    refused = [
        "loom guardrails never-save remove: no live pattern with this id that you may remove; "
        "nothing was removed",
        f"loom guardrails never-save remove: {cli_guardrails.NEEDS['never-save', 'remove']}",
        "",
    ]
    code, out, err = _run(capsys, *apply)
    assert (code, out) == (1, "") and err.split("\n") == refused
    code, out, err = _run(capsys, *apply, "--json")
    assert code == 1 and json.loads(out) == {"removed": False, "removed_at": None}
    assert err.split("\n") == refused


def test_never_save_sweep_is_a_dry_run_until_apply(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    sweep = ("never-save", "sweep", "p-1", "--namespace", "team")
    reaches = {"namespace": "namespace team", "org": "every namespace of acme"}
    for scope in ("namespace", "org", "global"):
        server.rows = [_row(scope=scope)]
        code, out, err = _run(capsys, *sweep)
        assert (code, err) == (0, "")
        # A sweep with an org or a global pattern stays inside the caller's org.
        assert out.split("\n") == [
            "would delete the stored memories that match the never-save pattern p-1 in "
            f"{reaches.get(scope, reaches['org'])}",
            *BLOCK[:2],
            f"  scope    {scope}",
            *BLOCK[3:],
            "the server deletes without counting first: every stored memory the pattern "
            "matches there is deleted",
            HINT,
            "",
        ]
    code, out, err = _run(capsys, *sweep, "--json")
    assert (code, err) == (0, f"{HINT}\n") and json.loads(out) == _row(scope="global")
    assert server.ops() == [LIST] * 4
    # `--apply` sends the id and reads nothing first.
    server.calls.clear()
    code, out, err = _run(capsys, *sweep, "--apply")
    assert server.calls == [(SWEEP, {**TEAM, "pattern_id": "p-1"})]
    assert (code, out, err) == (0, "no stored memory matches the never-save pattern p-1\n", "")
    server.swept = {"matched": 7, "tombstoned": 6, "truncated": False}
    code, out, err = _run(capsys, *sweep, "--apply")
    assert (code, out, err) == (0, "deleted 6 of 7 matching memories\n", "")
    server.swept["truncated"] = True
    code, out, err = _run(capsys, *sweep, "--apply")
    again = "more match than one call takes: run the command again"
    assert (code, err) == (0, "") and out.split("\n")[1:] == [again, ""]
    # A sweep that stopped says what it deleted, then why it stopped, and exits 1.
    server.swept = {"matched": 7, "tombstoned": 2, "truncated": False, "error": "TIMEOUT: slow"}
    stopped = "loom guardrails never-save sweep: the sweep did not finish: TIMEOUT: slow\n"
    code, out, err = _run(capsys, *sweep, "--apply")
    assert (code, out, err) == (1, "deleted 2 of 7 matching memories\n", stopped)
    code, out, err = _run(capsys, *sweep, "--apply", "--json")
    assert (code, err) == (1, stopped) and json.loads(out)["error"] == "TIMEOUT: slow"
    server.swept = {"matched": 0, "tombstoned": 0, "truncated": False, "error": "bad regex"}
    code, out, err = _run(capsys, *sweep, "--apply")
    assert (code, out) == (1, "") and err.endswith("the sweep did not finish: bad regex\n")


def test_a_dry_run_of_an_id_that_is_not_listed_exits_1(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    for action in ("remove", "sweep"):
        for mode in ((), ("--json",)):
            server.calls.clear()
            code, out, err = _run(capsys, "never-save", action, "p-9", "--namespace", "team", *mode)
            assert (code, out) == (1, "")
            assert err == f"loom guardrails never-save {action}: {NOT_LISTED}\n"
            assert server.calls == [(LIST, {**TEAM, "limit": 1000})]


def test_a_403_names_the_role_needed(
    server: _Server, capsys: pytest.CaptureFixture[str], rules_file: str
) -> None:
    on_team = ("--namespace", "team")
    named = ("p-1", *on_team, "--apply")
    runs = {
        ("rules", "show"): (RULES_GET, ()),
        ("rules", "set"): (RULES_SET, ("--scope", "org", "--from", rules_file, "--apply")),
        ("rules", "clear"): (RULES_CLEAR, ("--scope", "org", "--apply")),
        ("never-save", "list"): (LIST, on_team),
        ("never-save", "add"): (ADD, ("x", *on_team, "--type", "regex", "--reason", "r")),
        ("never-save", "remove"): (REMOVE, named),
        ("never-save", "sweep"): (SWEEP, named),
    }
    assert set(runs) == set(cli_guardrails.NEEDS)
    refusal = {"code": "AUTH_INSUFFICIENT", "message": "this call needs a higher role"}
    for (group, action), (op, flags) in runs.items():
        server.refusals = {op: (403, refusal)}
        code, out, err = _run(capsys, group, action, *flags)
        assert (code, out) == (1, "") and server.ops()[-1] == op
        # The role the call needs, then the server's own line.
        assert err.split("\n") == [
            f"loom guardrails {group} {action}: {cli_guardrails.NEEDS[group, action]}",
            "loom guardrails: [AUTH_INSUFFICIENT] this call needs a higher role",
            "",
        ]
        assert BEARER not in out + err
    # The sentence is the action's, not the op's: a dry run is refused on its read.
    server.refusals = {LIST: (403, refusal)}
    code, out, err = _run(capsys, "never-save", "remove", "p-1", *on_team)
    assert (code, out) == (1, "")
    assert err.split("\n")[0] == (
        f"loom guardrails never-save remove: {cli_guardrails.NEEDS['never-save', 'remove']}"
    )
    # No other refusal is a question of role: the server's line stands alone.
    add = ("never-save", "add", "x", *on_team, "--type", "regex", "--reason", "r")
    others = (
        (ADD, add, 403, "POLICY_FORBIDDEN"),
        (ADD, add, 422, "BLACKLIST_PATTERN_INVALID"),
        (SWEEP, ("never-save", "sweep", *named), 404, "RESOURCE_NOT_FOUND"),
    )
    for op, argv, status, coded in others:
        server.refusals = {op: (status, {"code": coded, "message": "refused"})}
        code, out, err = _run(capsys, *argv)
        assert (code, out, err) == (1, "", f"loom guardrails: [{coded}] refused\n")
    # Nor is a 403 that carries no code, which a proxy in front of the server answers:
    # the SDK names it by its status, and the server said nothing of a role.
    server.refusals = {ADD: (403, "Forbidden")}
    code, out, err = _run(capsys, *add)
    assert (code, out, err) == (1, "", "loom guardrails: [AUTH_INSUFFICIENT] Forbidden\n")


def test_notes_go_to_standard_error_and_json_is_the_answer_unchanged(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.extra[LIST] = {"ignored_args": ["scope"]}
    listing = ("never-save", "list", "--namespace", "team", "--scope", "org")
    code, out, err = _run(capsys, *listing)
    assert code == 0 and out == "No org never-save pattern applies to team.\n"
    assert err == "not applied by the server: scope\n"
    code, out, err = _run(capsys, *listing, "--json")
    assert (code, err) == (0, "") and json.loads(out) == {"rows": [], "ignored_args": ["scope"]}
    # A dry run prints the notes of the read it made.
    server.extra[RULES_GET] = {"degraded": ["policy_cache_stale"]}
    code, _, err = _run(capsys, "rules", "clear", "--scope", "org")
    assert (code, err) == (0, "degraded: policy_cache_stale\n")


def test_a_leftover_field_is_refused(server: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    listing = ("never-save", "list", "--namespace", "team")
    for argv in (
        (*listing, "scope=org"),
        (*listing, "namespace=other"),
        (*listing, "org=other"),
        ("rules", "show", "org=other"),
    ):
        assert "unrecognized arguments" in _usage(capsys, *argv)
    # Without `--org` too: no token names a scope.
    with pytest.raises(SystemExit) as refused:
        cli.main(["guardrails", *listing, "org=other"])
    assert refused.value.code == 2
    assert server.calls == []
