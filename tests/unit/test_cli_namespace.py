"""`loom namespace` (the Python SDK's command): `list`, `show`, `set`, `tune` and
`take-up`, each over the operation's own wire models.

These tests fail when `list` says anything but the served `in_sessions`, prints a waiting
request as a role the caller holds or names no command that takes a namespace up; when
`show` drops or reorders a field or prints a value that is not the token that sets it;
when `set` sends a field the row already holds, loses the stored owner, tags or the keys
of a stored object, sends a null or a `tag_registry` the operation would not store as
printed, sends a prefix change from a shell with no terminal, or exits 0 for a field the
server did not apply; when `tune` sends a draft's text, a draft the operation does not
apply or the drafts of another namespace; and when `--json` prints anything but what the
server answered.
"""

from __future__ import annotations

import hashlib
import json
import shlex
import stat
import time
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_namespace
from loom.cli_apply import APPLY_HINT
from pydantic import BaseModel, ValidationError

from server.cli.login import SDK_COMMANDS
from server.identity.api.models import (
    NamespaceGetInput,
    NamespaceGetOutput,
    NamespaceListMineInput,
    NamespaceListMineOutput,
    NamespaceMarkSeenInput,
    NamespaceMarkSeenOutput,
    NamespaceRegisterInput,
    NamespaceRegisterOutput,
    _MineEntry,
)
from server.identity.api.models_namespace_tune import (
    NamespaceTuneApplyInput,
    NamespaceTuneApplyOutput,
    NamespaceTuneInput,
    NamespaceTuneOutput,
    TuneProposal,
)
from tests.unit import cli_commands
from tests.unit.test_cli_curator import _wired

# The header over rows whose widest role and kind are `viewer` and `memory`.
HEADER = "NAMESPACE  ROLE    KIND    IN YOUR SESSIONS"
TAKE_UP = "Take one up: loom namespace take-up "
CREATOR = "A namespace this token inherits is taken up by the person who made the token."

BEARER = "private-admin-bearer"
# What the session stamps on every call beside the org and the namespace.
SESSION = {"agent": "loom-cli", "user_id": "-", "session_id": "-", "run_id": "-"}
SUPPORT = {"org": "acme", "namespace": "support"}
GET, REGISTER = cli_namespace.GET_OP, cli_namespace.REGISTER_OP
TUNE, TUNE_APPLY = cli_namespace.TUNE_OP, cli_namespace.TUNE_APPLY_OP
MARK_SEEN, LIST = cli_namespace.MARK_SEEN_OP, cli_namespace.OP
MANUAL = {"mode": "manual", "min_passes": 2, "max_fails": 0, "reject_after_fails": 0}
# A registered namespace, as the fields of the `namespace.get` answer.
STORED: dict[str, Any] = {
    "found": True,
    "namespace": "support",
    "kind": "memory",
    "owner_email": "alice@example.com",
    "description": "Support team notes",
    "tags": ["team"],
    "visibility": "private",
    "retention_days": 0,
    "review_policy": "off",
    "curator_mode": "findings",
    "reminder_inbox": "",
    "proposal_policy": MANUAL,
    "user_corrections": None,
    "coverage_sweep": None,
}
READ_AT, SEEN_AT, APPLIES_BY = "2027-02-01T10:02:11Z", "2027-02-01T10:02:11", "2027-02-03T00:00:00Z"
# The longest field name `namespace.get` serves: `show` pads every name to it.
WIDEST = len("effective_retention_conversations_days")
NOT_REGISTERED = "loom namespace: namespace 'support' is not registered\n"
NOT_TAKEN = "the namespace is the first argument and the org is --org"
# A server and a profile that are not the default ones, and how a printed command
# repeats them: after the org, the profile as one shell word.
OTHER_SERVER, OTHER_PROFILE = "http://other.invalid", "second profile"
ELSEWHERE = ("--server", OTHER_SERVER, "--profile", OTHER_PROFILE)
REPEATED = " --server http://other.invalid --profile 'second profile'"
GUIDE_NOW = "# Guide\nKeys are kebab-case."
GUIDE_NEXT = f"{GUIDE_NOW}\nPrefixes: billing/, support/."


def _draft(target: str, title: str, op: str, **more: Any) -> dict[str, Any]:
    """A draft as `namespace.tune` serves it; `more` sets its other fields, and `args`
    the arguments of its write."""
    apply = {"op": op, "args": more.pop("args", {}), "required_role": "admin", "guard": "none"}
    fields = {
        # Sixteen hexadecimal characters, one id a title.
        "id": hashlib.sha256(title.encode()).hexdigest()[:16],
        "scope": "namespace acme/support",
        "rationale": "The rows show it.",
        "current": "",
        "proposed": "",
        "evidence": {},
        "historical": "Stored rows are not changed.",
        **more,
    }
    draft = TuneProposal(target=target, title=title, apply=apply, **fields)
    return draft.model_dump(mode="json")


GUIDE = _draft(
    "namespace.guide",
    "Name the key prefixes the guide leaves out",
    "namespace.guide_set",
    current=GUIDE_NOW,
    current_revision=4,
    proposed=GUIDE_NEXT,
    args={"content": GUIDE_NEXT, "expected_revision": 4},
)
CATEGORY = _draft(
    "namespace.category",
    "Register the category billing",
    "namespace.register_category",
    proposed="Invoices and refunds",
    args={"name": "billing", "description": "Invoices and refunds"},
)
ONTOLOGY = _draft(
    "namespace.ontology", "Accept the relation verb escalates_to", "namespace.register_ontology"
)
SECOND = _draft(
    "namespace.category",
    "Register the category refunds",
    "namespace.register_category",
    current="Money returned",
    proposed="Refund requests and their outcome",
    args={"name": "refunds", "description": "Refund requests and their outcome"},
)
DRAFTS = [GUIDE, CATEGORY, ONTOLOGY]
LISTED = [
    f"3 drafts for support, read {READ_AT}:",
    "  1  namespace.guide     Name the key prefixes the guide leaves out"
    "  [applies; undo available]",
    "  2  namespace.category  Register the category billing"
    "  [applies; no undo: corrected by registering it again]",
    "  3  namespace.ontology  Accept the relation verb escalates_to"
    "  [not applied here: namespace.register_ontology, admin]",
    "skipped: chunking: no live document",
]
UNDO = (
    "undo: read revision 4 with namespace.guide_get and save its content with "
    "namespace.guide_set, expected_revision 5"
)
MOVED = "A category of this name was registered after the drafts were read; read the drafts again."


def _result(draft: dict[str, Any], status: str, **more: Any) -> dict[str, Any]:
    return {"id": draft["id"], "target": draft["target"], "status": status, **more}


def _named(draft: dict[str, Any]) -> dict[str, Any]:
    """What `namespace.tune_apply` is sent of a draft."""
    return {name: draft[name] for name in ("target", "id", "current_revision")}


def _row(namespace: str, in_sessions: bool | None, **more: Any) -> dict[str, Any]:
    """A row as the server's output model serves it."""
    fields = {"role": "viewer", **more}
    entry = _MineEntry(namespace=namespace, in_sessions=in_sessions, **fields)
    served: dict[str, Any] = NamespaceListMineOutput(rows=[entry]).model_dump(mode="json")
    row: dict[str, Any] = served["rows"][0]
    return row


class _Wire:
    """A server that answers every `namespace.list_mine` with `rows` and keeps the bodies
    it was sent."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.bodies: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.method == "POST" and request.url.path == "/v1/namespace.list_mine"
        self.bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"rows": self.rows})


class _Server:
    """A deployment's six namespace operations. Each body is read through the operation's
    input model and kept without what the session stamps on it, and each answer is its
    output model's. `row` holds the fields of the `namespace.get` answer, `registered`
    those of a register's, `drafts` and `skipped` what `namespace.tune` answers,
    `results` what `namespace.tune_apply` did and `rows` the caller's namespaces.
    `refusals` refuses one operation, `extra` lays keys over one operation's answer and
    `without` takes keys out of it."""

    def __init__(self) -> None:
        self.row: dict[str, Any] = dict(STORED)
        self.registered: dict[str, Any] = {"registered": True, "updated_at": READ_AT}
        self.drafts: list[dict[str, Any]] = list(DRAFTS)
        self.skipped: list[str] = ["chunking: no live document"]
        self.results: list[dict[str, Any]] = []
        self.rows: list[dict[str, Any]] = []
        self.refusals: dict[str, tuple[int, dict[str, Any]]] = {}
        self.extra: dict[str, dict[str, Any]] = {}
        self.without: dict[str, tuple[str, ...]] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.answers: list[dict[str, Any]] = []

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]

    def _answer(self, op: str, body: dict[str, Any]) -> BaseModel:
        if op == GET:
            NamespaceGetInput.model_validate(body)
            return NamespaceGetOutput(**self.row)
        if op == REGISTER:
            sent = NamespaceRegisterInput.model_validate(body)
            return NamespaceRegisterOutput(namespace=sent.namespace, **self.registered)
        if op == TUNE:
            read = NamespaceTuneInput.model_validate(body)
            return NamespaceTuneOutput(
                org=read.org,
                namespace=read.namespace,
                computed_at=READ_AT,
                proposals=self.drafts,
                skipped=self.skipped,
            )
        if op == TUNE_APPLY:
            NamespaceTuneApplyInput.model_validate(body)
            counts = Counter(result["status"] for result in self.results)
            return NamespaceTuneApplyOutput(results=self.results, **counts)
        if op == MARK_SEEN:
            seen = NamespaceMarkSeenInput.model_validate(body)
            return NamespaceMarkSeenOutput(namespace=seen.namespace, seen_at=SEEN_AT)
        assert op == LIST, op
        NamespaceListMineInput.model_validate(body)
        return NamespaceListMineOutput(rows=self.rows)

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
        self.answers.append({**answer, **self.extra.get(op, {})})
        return httpx.Response(200, json=self.answers[-1])


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Server:
    return _wired(monkeypatch, tmp_path, _Server())


def _list(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, list[str], str]:
    code = cli.main(["namespace", "list", "--org", "acme", *args])
    printed = capsys.readouterr()
    return code, printed.out.split("\n"), printed.err


def _run(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    """Run `loom namespace <args> --org acme`."""
    code = cli.main(["namespace", *args, "--org", "acme"])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _signed_in_elsewhere(tmp_path: Path) -> None:
    """Store the sign-in a run with `ELSEWHERE` reads: a named profile sends its own
    token, never the key of the environment."""
    login = {"server": OTHER_SERVER, "access_token": "t", "expires_at": int(time.time()) + 3600}
    (tmp_path / "credentials").write_text(json.dumps({"profiles": {OTHER_PROFILE: login}}))


def _refused(capsys: pytest.CaptureFixture[str], action: str, why: str, *args: str) -> None:
    """The command stops with exit 2 and `why`, and prints nothing else."""
    assert _run(capsys, action, "support", *args) == (2, "", f"loom namespace {action}: {why}\n")


def _file(tmp_path: Path, drafts: list[dict[str, Any]], **inputs: Any) -> str:
    """A drafts file as `--out` writes it, read with `inputs`."""
    answer = NamespaceTuneOutput(**SUPPORT, computed_at=READ_AT, proposals=drafts)
    path = tmp_path / "drafts.json"
    path.write_text(json.dumps({"inputs": inputs, "answer": answer.model_dump(mode="json")}))
    return str(path)


def _shown(name: str, value: str) -> str:
    """One field of `loom namespace show`."""
    return f"  {name.ljust(WIDEST)}  {value}"


def test_the_command_is_in_both_command_lists() -> None:
    assert "namespace" in cli.COMMANDS and "namespace" in SDK_COMMANDS
    parser = cli.build_parser("loom")
    for action in ("list", "show support", "set support", "tune support", "take-up support"):
        parsed = parser.parse_args(["namespace", *action.split()])
        assert parsed.action == action.split()[0]
    said = SDK_COMMANDS["namespace"]
    assert len(said) <= 200
    assert all(part in said for part in ("settings", "tune drafts", "take a namespace up"))


def test_list_prints_the_column_from_the_served_field(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`yes` for `true`, `no` for `false` and a dash for `null`, each cell on one line and
    the columns as wide as their widest cell."""
    rows = [
        _row("team-platform", True, role="admin"),
        _row("billing", False),
        _row("col-research", None, kind="collection", role="writer"),
        # The name is its creator's text: a line break in it stays on the row's line.
        _row("odd\nname", True),
    ]
    wire = _wired(monkeypatch, tmp_path, _Wire(rows))
    code, out, err = _list(capsys)
    assert (code, err) == (0, "")
    assert wire.bodies[0]["org"] == "acme"
    assert out == [
        "NAMESPACE      ROLE    KIND        IN YOUR SESSIONS",
        "team-platform  admin   memory      yes",
        "billing        viewer  memory      no",
        "col-research   writer  collection  -",
        "odd\\nname      viewer  memory      yes",
        TAKE_UP + "billing --org acme",
        "",
    ]


def test_a_row_that_reads_no_prints_the_take_up_line(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The line names the first row the caller's own call takes up; with every row in
    the caller's sessions there is no such line."""
    rows = [_row("team", True), _row("billing", False), _row("support", False)]
    wire = _wired(monkeypatch, tmp_path, _Wire(rows))
    code, out, err = _list(capsys)
    assert (code, err) == (0, "")
    assert out[-2:] == [TAKE_UP + "billing --org acme", ""]
    assert sum(line.startswith("Take one up") for line in out) == 1
    assert CREATOR not in out
    # Run against another server and profile, the line names both: as printed, the
    # command records the visit where this one read the list.
    _signed_in_elsewhere(tmp_path)
    code, out, err = _list(capsys, *ELSEWHERE)
    assert (code, err) == (0, "")
    assert out[-2:] == [TAKE_UP + "billing --org acme" + REPEATED, ""]
    wire.rows = [_row("team", True)]
    code, out, err = _list(capsys)
    assert (code, err) == (0, "")
    assert out == [HEADER, "team       viewer  memory  yes", ""]


def test_the_take_up_line_prints_a_served_name_as_one_shell_word(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a namespace of the answer that holds a space, a `;` or a line feed
    reaches the take-up command as more than one shell word, or unescaped: copied, the
    line runs a second command."""
    _wired(monkeypatch, tmp_path, _Wire([_row("a b; id\n", False)]))
    code, out, err = _list(capsys)
    assert (code, err) == (0, "")
    assert out[-2:] == [TAKE_UP + "'a b; id\\n' --org acme", ""]
    command = shlex.split(out[-2].removeprefix("Take one up: "))
    assert command == ["loom", "namespace", "take-up", "a b; id\\n", "--org", "acme"]


def test_an_inherited_row_that_reads_no_names_the_creator(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A token's own visit does not take up what its creator did not: an inherited `no`
    gets the creator's line and is never named in the take-up command."""
    rows = [_row("team", False, inherited=True), _row("billing", False)]
    wire = _wired(monkeypatch, tmp_path, _Wire(rows))
    code, out, err = _list(capsys)
    assert (code, err) == (0, "")
    assert out[-3:] == [TAKE_UP + "billing --org acme", CREATOR, ""]
    wire.rows = [_row("team", False, inherited=True)]
    code, out, err = _list(capsys)
    assert (code, err) == (0, "")
    assert out[-2:] == [CREATOR, ""]
    assert not any(line.startswith("Take one up") for line in out)


def test_a_missing_field_prints_a_dash(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A server that serves no `in_sessions` states nothing: a dash, never `no`, and no
    line that tells the caller to take a namespace up. A row with no `status` and no
    `pending_admins`, as a build one release behind serves it, prints its role."""
    row = _row("team", None)
    for name in ("in_sessions", "status", "pending_role", "pending_admins"):
        del row[name]
    _wired(monkeypatch, tmp_path, _Wire([row]))
    code, out, err = _list(capsys)
    assert (code, err) == (0, "")
    assert out == [HEADER, "team       viewer  memory  -", ""]


def test_json_prints_the_rows_as_served(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [_row("team", True), _row("billing", False), _row("shared", False, inherited=True)]
    _wired(monkeypatch, tmp_path, _Wire(rows))
    code, out, err = _list(capsys, "--json")
    assert (code, err) == (0, "")
    assert json.loads("\n".join(out)) == rows
    assert not any(line.startswith(("Take one up", "A namespace")) for line in out)


def test_no_row_says_so(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _wired(monkeypatch, tmp_path, _Wire([]))
    code, out, err = _list(capsys)
    assert (code, err) == (0, "")
    assert out == ["You reach no namespace in acme.", ""]


def test_a_waiting_request_is_not_printed_as_a_held_role(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """A `pending` row is a request with no access: its role is the one asked for. An
    active row with a `pending_role` holds its role and waits for the higher one."""
    admins = ["ann@example.com", "bob@example.com"]
    server.rows = [
        _row("billing", None, status="pending"),
        _row("team", True, pending_role="writer", pending_admins=admins),
        _row("notes", True),
    ]
    code, out, err = _list(capsys)
    assert (code, err) == (0, "")
    held = "viewer (writer requested, waiting)"
    assert out == [
        f"NAMESPACE  {'ROLE'.ljust(len(held))}  KIND    IN YOUR SESSIONS",
        f"billing    {'viewer requested, waiting'.ljust(len(held))}  memory  -",
        f"team       {held}  memory  yes",
        f"notes      {'viewer'.ljust(len(held))}  memory  yes",
        "team: the request waits for an admin: ann@example.com, bob@example.com",
        "",
    ]


def test_list_notes_go_to_standard_error(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """What the answer could not read is said in text and with `--json`, whose output is
    the rows alone."""
    server.rows = [_row("team", True)]
    server.extra[LIST] = {"degraded": ["in_sessions_unread"]}
    code, out, err = _list(capsys)
    assert (code, err) == (0, "degraded: in_sessions_unread\n")
    assert out == [HEADER, "team       viewer  memory  yes", ""]
    code, out, err = _list(capsys, "--json")
    assert (code, err) == (0, "degraded: in_sessions_unread\n")
    assert json.loads("\n".join(out)) == server.rows


def test_show_prints_the_policy_fields_first_then_the_rest(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    assert set(cli_namespace.POLICY_FIELDS) <= set(NamespaceGetOutput.model_fields)
    assert set(cli_namespace.POLICY_FIELDS) <= set(NamespaceRegisterInput.model_fields)
    # A line break in a stored text stays on the field's line.
    server.row["description"] = "Support team notes\nand runbooks"
    code, out, err = _run(capsys, "show", "support")
    assert (code, err) == (0, "")
    lines = out.split("\n")
    assert lines[:14] == [
        "support",
        _shown("owner_email", "alice@example.com"),
        _shown("tags", '["team"]'),
        _shown("visibility", "private"),
        _shown("retention_days", "0"),
        _shown("review_policy", "off"),
        _shown("curator_mode", "findings"),
        _shown("reminder_inbox", '""'),
        _shown("proposal_policy", json.dumps(MANUAL)),
        _shown("user_corrections", "null"),
        _shown("coverage_sweep", "null"),
        "",
        _shown("kind", "memory"),
        _shown("description", "Support team notes\\nand runbooks"),
    ]
    # Then every other field of the answer, in the order served, one line each.
    (served,) = server.answers
    rest = [name for name in served if name not in cli_namespace.POLICY_FIELDS]
    rest = [name for name in rest if name not in ("found", "namespace")]
    assert [line.split()[0] for line in lines[12:-1]] == rest
    assert lines[-1] == ""
    assert server.calls == [(GET, SUPPORT)]


def test_show_prints_no_line_for_a_field_the_server_does_not_serve(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """A build that serves no `user_corrections` gets no such line, and the notes of an
    answer are said on standard error, never as a row."""
    server.without[GET] = ("user_corrections",)
    server.extra[GET] = {"degraded": ["guide_unread"]}
    code, out, err = _run(capsys, "show", "support")
    assert (code, err) == (0, "degraded: guide_unread\n")
    names = [line.split()[0] for line in out.split("\n") if line.startswith("  ")]
    assert "user_corrections" not in names and "degraded" not in names
    assert names[:9] == [n for n in cli_namespace.POLICY_FIELDS if n != "user_corrections"]
    code, out, err = _run(capsys, "show", "support", "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == server.answers[-1]
    assert server.ops() == [GET, GET]


def test_a_namespace_with_no_row_exits_1(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.row = {"found": False, "namespace": "support"}
    assert _run(capsys, "show", "support") == (1, "", NOT_REGISTERED)
    assert _run(capsys, "show", "support", "--json") == (1, "", NOT_REGISTERED)
    # `set` creates no namespace.
    assert _run(capsys, "set", "support", "retention_days=30", "--apply") == (
        1,
        "",
        NOT_REGISTERED,
    )
    assert server.ops() == [GET, GET, GET]


@pytest.mark.parametrize("flags", [(), ("--dry-run",)])
def test_set_without_apply_prints_before_and_after_and_sends_nothing(
    server: _Server, capsys: pytest.CaptureFixture[str], flags: tuple[str, ...]
) -> None:
    tokens = ("retention_days=30", "visibility=private", "traffic_class=production")
    code, out, err = _run(capsys, "set", "support", *tokens, *flags)
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "would send namespace.register for support:",
        "  retention_days  0 -> 30",
        # The answer serves no `traffic_class`: the row holds it as a tag.
        "  traffic_class   (not served) -> production",
        "already held, not sent: visibility",
        APPLY_HINT,
        "",
    ]
    assert server.calls == [(GET, SUPPORT)]


def test_set_sends_the_stored_owner_and_tags_and_only_what_changed(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.registered["retention_applies_by"] = APPLIES_BY
    tokens = ("retention_days=30", "visibility=private", "traffic_class=production")
    code, out, err = _run(capsys, "set", "support", *tokens, "--apply")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "sent namespace.register for support:",
        "  retention_days  0 -> 30",
        "  traffic_class   (not served) -> production",
        "already held, not sent: visibility",
        f"the new retention reaches the rows written before it by about {APPLIES_BY}",
        "",
    ]
    # The stored owner and tags and the two fields that differ: `visibility` is not sent,
    # so the server keeps it as it keeps every setting the command did not name.
    owner = {"owner_email": "alice@example.com", "tags": ["team"]}
    changed = {"retention_days": 30, "traffic_class": "production"}
    assert server.calls == [(GET, SUPPORT), (REGISTER, {**SUPPORT, **owner, **changed})]
    # Tags given replace the stored list, and an empty text is sent as given.
    server.row["reminder_inbox"] = "support-reviews"
    code, _, err = _run(capsys, "set", "support", "tags=x", "tags=y", "reminder_inbox=", "--apply")
    assert (code, err) == (0, "")
    sent = {**SUPPORT, **owner, "tags": ["x", "y"], "reminder_inbox": ""}
    assert server.calls[-1] == (REGISTER, sent)


def test_set_lays_an_object_over_the_stored_one(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """The operation replaces an object whole, so one key given rides with the stored
    ones; an empty object clears; a null is sent as a null."""
    server.row |= {
        "proposal_policy": {**MANUAL, "mode": "auto"},
        "retrieval_defaults": {"top_k": 5},
        "coverage_sweep": True,
    }
    code, out, _ = _run(capsys, "set", "support", "proposal_policy.reject_after_fails=3", "--apply")
    policy = server.calls[-1][1]["proposal_policy"]
    assert code == 0 and policy == {**MANUAL, "mode": "auto", "reject_after_fails": 3}
    assert type(policy["reject_after_fails"]) is int
    before, after = json.dumps({**MANUAL, "mode": "auto"}), json.dumps(policy)
    assert out.split("\n")[1] == f"  proposal_policy  {before} -> {after}"
    code, _, _ = _run(capsys, "set", "support", "retrieval_defaults:={}", "--apply")
    assert code == 0 and server.calls[-1][1]["retrieval_defaults"] == {}
    code, out, _ = _run(capsys, "set", "support", "coverage_sweep:=null", "--apply")
    assert code == 0 and out.split("\n")[1] == "  coverage_sweep  true -> null"
    sent = server.calls[-1][1]
    assert "coverage_sweep" in sent and sent["coverage_sweep"] is None
    # Over a row that inherits already there is nothing to send.
    server.row["coverage_sweep"] = None
    registers = server.ops().count(REGISTER)
    code, out, _ = _run(capsys, "set", "support", "coverage_sweep:=null", "--apply")
    assert (code, out) == (0, "no change: support already holds every value given\n")
    assert server.ops().count(REGISTER) == registers == 3


def test_set_with_nothing_to_change_sends_nothing(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    said = "no change: support already holds every value given\n"
    held = ("set", "support", "visibility=private", "retention_days=0")
    assert _run(capsys, *held) == (0, said, "")
    assert _run(capsys, *held, "--apply") == (0, said, "")
    # With `--json` standard output holds JSON or nothing.
    assert _run(capsys, *held, "--apply", "--json") == (0, "", said)
    # A single-precision column serves the 0.7 it stores as the nearest value it holds.
    server.row["conflict_threshold"] = 0.699999988079071
    assert _run(capsys, "set", "support", "conflict_threshold=0.7", "--apply") == (0, said, "")
    assert server.ops() == [GET, GET, GET, GET]


def test_set_refuses_what_is_not_a_setting(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    _refused(
        capsys,
        "set",
        "name at least one setting, as name=value; `loom call namespace.register --help` "
        "lists them",
    )
    # The keys any operation's body takes are no setting of the row.
    for name in ("namespace", "org", "agent"):
        why = f"{name} is not a field of namespace.register this command takes; {NOT_TAKEN}"
        _refused(capsys, "set", why, f"{name}=other", "--apply")
    _refused(
        capsys,
        "set",
        "tag_registry is not set here: namespace.register adds or replaces an entry by its "
        "memory_type and removes none, so no before and after can be printed; send it with "
        "loom call namespace.register --namespace support --org acme",
        "tag_registry:=[]",
    )
    for name in ("user_corrections", "retention_days"):
        _refused(
            capsys,
            "set",
            f'{name}:=null changes nothing: namespace.register reads a null there as "keep '
            'the stored value"; only capture_generation_io, coverage_sweep and '
            "conflict_threshold take null, which returns them to the inherited value",
            f"{name}:=null",
            "--apply",
        )
    # A name the operation's body lacks is refused by the parser, with the nearest field.
    with pytest.raises(SystemExit) as refused:
        _run(capsys, "set", "support", "retention=30")
    assert refused.value.code == 2 and "retention_days" in capsys.readouterr().err
    assert server.calls == []


def test_the_null_rule_and_the_applied_targets_are_the_servers() -> None:
    """Fails when the server stores a null for a setting `set` refuses one for, keeps the
    stored value where `set` sends one, applies another draft target or takes another
    number of drafts than the command holds."""
    from server.identity.app.namespace import registry_row
    from server.identity.app.namespace_tune_apply import INNER_OPS

    stored = {
        "owner_email": "alice@example.com",
        "conversation_logging_enabled": False,
        "capture_generation_io": True,
        "coverage_sweep": True,
        "conflict_threshold": 0.9,
        "user_corrections": False,
        "retention_days": 30,
    }
    now = datetime(2027, 2, 1)

    def written(name: str) -> Any:
        """What a register that sends `name` as null stores for it."""
        form = NamespaceRegisterInput(**SUPPORT, owner_email="alice@example.com", **{name: None})
        return registry_row(form, stored, now)[name]

    for name in cli_namespace.NULL_INHERITS:
        assert written(name) is None, name
    for name in ("user_corrections", "retention_days"):
        assert written(name) == stored[name], name
    assert set(cli_namespace.APPLIED_TARGETS) == set(INNER_OPS)
    fields = set(NamespaceRegisterInput.model_fields)
    assert {*cli_namespace.NOT_SET, *cli_namespace.NULL_INHERITS} <= fields

    def named(count: int) -> list[dict[str, Any]]:
        return [{"target": "namespace.category", "id": f"{at:016x}"} for at in range(count)]

    NamespaceTuneApplyInput(**SUPPORT, proposals=named(cli_namespace.MAX_APPLIED))
    with pytest.raises(ValidationError):
        NamespaceTuneApplyInput(**SUPPORT, proposals=named(cli_namespace.MAX_APPLIED + 1))


def test_set_names_assist_and_points_at_the_curator_help(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.row["curator_mode"] = "off"
    code, out, err = _run(capsys, "set", "support", "curator_mode=assist")
    assert (code, err) == (0, "")
    assert out.split("\n")[1:] == [
        "  curator_mode  off -> assist",
        "curator_mode assist sends content of this namespace to the deployment's model "
        "provider; `loom curator mode --help` lists what is sent.",
        APPLY_HINT,
        "",
    ]
    code, out, err = _run(capsys, "set", "support", "curator_mode=findings")
    assert (code, err) == (0, "")
    assert out.split("\n")[1:] == ["  curator_mode  off -> findings", APPLY_HINT, ""]


def test_set_exits_1_when_the_server_did_not_apply_a_field(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """A build that does not know a field answers the call and names the field: the
    change was not stored, so the command does not exit 0."""
    server.extra[REGISTER] = {"ignored_args": ["user_corrections"]}
    code, out, err = _run(capsys, "set", "support", "user_corrections=false", "--apply")
    assert code == 1
    assert out.split("\n") == [
        "sent namespace.register for support:",
        "  user_corrections  null -> false",
        "",
    ]
    assert err == "not applied by the server: user_corrections\n"
    code, out, err = _run(capsys, "set", "support", "user_corrections=false", "--apply", "--json")
    assert (code, err) == (1, "") and json.loads(out) == server.answers[-1]


def test_set_json_prints_the_body_then_the_answer(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = _run(capsys, "set", "support", "retention_days=30", "--json")
    assert (code, err) == (0, f"{APPLY_HINT}\n")
    body = {**SUPPORT, "owner_email": "alice@example.com", "tags": ["team"], "retention_days": 30}
    assert json.loads(out) == body
    assert server.ops() == [GET]
    code, out, err = _run(capsys, "set", "support", "retention_days=30", "--json", "--apply")
    assert (code, err) == (0, "")
    assert json.loads(out) == server.answers[-1]
    assert server.calls[-1] == (REGISTER, body)


def test_set_sends_protected_prefixes_only_from_a_persons_terminal(
    server: _Server, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A shell an agent runs may hold the person's session: a prefix change, a person's
    act, is sent only once the person at the terminal agrees; a dry run asks nothing."""
    prefixes = ('protected_prefixes:=["policies/"]',)
    monkeypatch.setattr("sys.stdin.isatty", lambda: False)
    assert _run(capsys, "set", "support", *prefixes)[0] == 0
    with pytest.raises(SystemExit) as stopped:
        cli.main(["namespace", "set", "support", *prefixes, "--apply", "--org", "acme"])
    assert stopped.value.code == 2
    assert capsys.readouterr().err == (
        "loom namespace set (it sets protected_prefixes): a person must run this in their "
        "own terminal; agents: tell the user\n"
    )
    assert server.ops() == [GET, GET]
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("sys.stdout.isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda _prompt: "y")
    stored = {"prefix": "policies/", "set_by": "human:alice", "set_at": READ_AT}
    server.registered["document_rules"] = {"namespace": "support", "protected_prefixes": [stored]}
    assert _run(capsys, "set", "support", *prefixes, "--apply")[0] == 0
    assert server.calls[-1][0] == REGISTER
    assert server.calls[-1][1]["protected_prefixes"] == ["policies/"]


def test_a_refused_register_exits_1(server: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    refusal = {"code": "AUTH_INSUFFICIENT", "message": "this call needs a higher role"}
    server.refusals = {REGISTER: (403, refusal)}
    code, out, err = _run(capsys, "set", "support", "retention_days=30", "--apply")
    assert (code, out) == (1, "")
    assert err == "loom namespace: [AUTH_INSUFFICIENT] this call needs a higher role\n"
    assert BEARER not in out + err
    # One attempt: the refusal is printed at once.
    assert server.ops() == [GET, REGISTER]


def test_curator_mode_sends_the_row_namespace_set_sends(
    server: _Server, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`loom curator mode` builds its row with this module's read and row: the two
    commands send equal bodies, and a read that fails here fails the curator's command."""
    server.row["curator_mode"] = "off"
    mode = ["curator", "mode", "--namespace", "support", "findings", "--apply", "--org", "acme"]
    assert cli.main(mode) == 0
    assert _run(capsys, "set", "support", "curator_mode=findings", "--apply")[0] == 0
    (_, _), (first, by_curator), (_, _), (second, by_set) = server.calls
    assert first == second == REGISTER and by_curator == by_set

    async def unread(agent: Any, namespace: str) -> dict[str, Any]:
        raise ValueError(f"no row of {namespace} was read")

    monkeypatch.setattr(cli_namespace, "stored_row", unread)
    assert cli.main(mode) == 1
    assert capsys.readouterr().err == "loom curator: no row of support was read\n"
    assert len(server.calls) == 4


def test_tune_lists_each_draft_with_its_index_target_and_undo(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = _run(capsys, "tune", "support")
    assert (code, err) == (0, "")
    keep = "add --out FILE to keep the drafts: --from FILE applies the ones you choose"
    assert out.split("\n") == [*LISTED, keep, ""]
    assert server.calls == [(TUNE, SUPPORT)]
    code, out, err = _run(capsys, "tune", "support", "--json")
    assert (code, err) == (0, "") and json.loads(out) == server.answers[-1]
    # No draft, and none that this command applies: no line about a file.
    server.drafts = []
    code, out, err = _run(capsys, "tune", "support")
    assert (code, err) == (0, "")
    assert out.split("\n") == ["No draft for support.", LISTED[-1], ""]
    server.drafts = [ONTOLOGY]
    code, out, _ = _run(capsys, "tune", "support")
    assert code == 0 and out.split("\n")[0] == f"1 draft for support, read {READ_AT}:"
    assert len(out.split("\n")) == 4


def test_tune_sends_its_tokens_and_out_keeps_them_with_the_answer(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    kept = tmp_path / "my drafts.json"
    # A file of that name is replaced, and with it its mode.
    kept.write_text("old")
    kept.chmod(0o644)
    tokens = ("min_rows=10", "draft_entity_types=true")
    code, out, err = _run(capsys, "tune", "support", *tokens, "--out", str(kept))
    assert (code, err) == (0, "")
    inputs = {"min_rows": 10, "draft_entity_types": True}
    assert server.calls == [(TUNE, {**SUPPORT, **inputs})]
    assert type(server.calls[0][1]["min_rows"]) is int
    assert stat.S_IMODE(kept.stat().st_mode) == 0o600
    written = kept.read_text(encoding="utf-8")
    assert written.endswith("}\n")
    assert json.loads(written) == {"inputs": inputs, "answer": server.answers[0]}
    quoted = shlex.quote(str(kept))
    assert out.split("\n") == [
        *LISTED,
        f"written to {quoted}; read the chosen drafts with "
        f"`loom namespace tune support --org acme --from {quoted} --only INDEX`, "
        "then add --apply",
        "",
    ]
    # Run against another server and profile, the `--from` command names both.
    _signed_in_elsewhere(tmp_path)
    code, out, err = _run(capsys, "tune", "support", "--out", str(kept), *ELSEWHERE)
    assert (code, err) == (0, "")
    assert out.split("\n")[-2] == (
        f"written to {quoted}; read the chosen drafts with "
        f"`loom namespace tune support --org acme{REPEATED} --from {quoted} --only INDEX`, "
        "then add --apply"
    )
    # `--json` prints the answer and still writes the file.
    kept.unlink()
    code, out, err = _run(capsys, "tune", "support", "--out", str(kept), "--json")
    assert (code, err) == (0, "") and json.loads(out) == server.answers[-1]
    assert json.loads(kept.read_text(encoding="utf-8"))["inputs"] == {}
    calls = len(server.calls)
    missing = str(tmp_path / "none" / "drafts.json")
    _refused(capsys, "tune", f"--out: the folder of {missing} does not exist", "--out", missing)
    # A folder is no file to write: refused before the request, not after the answer.
    _refused(capsys, "tune", f"--out: {tmp_path} cannot be written", "--out", str(tmp_path))
    why = f"namespace is not a field of namespace.tune this command takes; {NOT_TAKEN}"
    _refused(capsys, "tune", why, "namespace=other")
    assert len(server.calls) == calls


def test_from_prints_the_chosen_drafts_and_sends_nothing(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    file = _file(tmp_path, [GUIDE, CATEGORY, ONTOLOGY, SECOND])
    code, out, err = _run(capsys, "tune", "support", "--from", file)
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "1  namespace.guide  Name the key prefixes the guide leaves out",
        "--- current guide, revision 4",
        "+++ proposed guide",
        "@@ -1,2 +1,3 @@",
        " # Guide",
        " Keys are kebab-case.",
        "+Prefixes: billing/, support/.",
        "  undo: available",
        "2  namespace.category  Register the category billing",
        "  name      billing",
        "  current   (none)",
        "  proposed  Invoices and refunds",
        "  no undo: corrected by registering it again",
        "4  namespace.category  Register the category refunds",
        "  name      refunds",
        "  current   Money returned",
        "  proposed  Refund requests and their outcome",
        "  no undo: corrected by registering it again",
        "would send namespace.tune_apply for 3 drafts of support",
        APPLY_HINT,
        "",
    ]
    # A guide draft whose text the guide holds, and a control character in a draft.
    same = {**GUIDE, "proposed": GUIDE_NOW, "title": "Keep\x1b[2Jthe guide"}
    code, out, _ = _run(capsys, "tune", "support", "--from", _file(tmp_path, [same]), "--dry-run")
    assert code == 0 and out.split("\n") == [
        "1  namespace.guide  Keep\\x1b[2Jthe guide",
        "the guide already holds this text",
        "  undo: available",
        "would send namespace.tune_apply for 1 draft of support",
        APPLY_HINT,
        "",
    ]
    assert server.calls == []


def test_from_apply_sends_the_ids_and_the_values_the_drafts_were_read_with(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server.results = [_result(GUIDE, "applied", revision=5), _result(CATEGORY, "applied")]
    file = _file(tmp_path, DRAFTS, min_rows=10, draft_entity_types=True)
    code, out, err = _run(capsys, "tune", "support", "--from", file, "--apply")
    assert (code, err) == (0, "")
    # One call, never a read: the two drafts the operation applies, by id and revision,
    # and the `min_rows` they were read with. The read sent no `max_category_proposals`.
    body = {**SUPPORT, "proposals": [_named(GUIDE), _named(CATEGORY)], "min_rows": 10}
    assert server.calls == [(TUNE_APPLY, body)]
    assert body["proposals"][0]["current_revision"] == 4
    assert "Prefixes" not in json.dumps(server.calls) and "Invoices" not in json.dumps(server.calls)
    # The dry run's `--json` is that body, less what the session adds.
    code, out, err = _run(capsys, "tune", "support", "--from", file, "--json")
    assert (code, err) == (0, f"{APPLY_HINT}\n")
    assert json.loads(out) == {name: body[name] for name in ("proposals", "min_rows")}
    assert len(server.calls) == 1


def test_only_chooses_by_index_in_the_order_given(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server.results = [_result(CATEGORY, "applied"), _result(GUIDE, "applied", revision=5)]
    file = _file(tmp_path, DRAFTS)
    only = ("--only", "2", "--only", "1", "--only", "2")
    code, _, err = _run(capsys, "tune", "support", "--from", file, *only, "--apply")
    assert (code, err) == (0, "")
    assert server.calls == [
        (TUNE_APPLY, {**SUPPORT, "proposals": [_named(CATEGORY), _named(GUIDE)]})
    ]
    for index in ("0", "4"):
        why = f"{file} holds no draft {index}: it has 3"
        _refused(capsys, "tune", why, "--from", file, "--only", index, "--apply")
    _refused(
        capsys,
        "tune",
        "draft 3 (namespace.ontology) is not applied by this command: "
        "namespace.register_ontology applies it",
        "--from",
        file,
        "--only",
        "3",
    )
    needs_file = "--only and --apply take a drafts file: read with --out FILE, then run --from FILE"
    _refused(capsys, "tune", needs_file, "--only", "1")
    _refused(capsys, "tune", needs_file, "--apply")
    _refused(
        capsys,
        "tune",
        "--from takes the drafts and the values they were read with from the file: name no field",
        "min_rows=10",
        "--from",
        file,
    )
    many = [{**CATEGORY, "id": f"{at:016x}"} for at in range(cli_namespace.MAX_APPLIED + 1)]
    crowded = _file(tmp_path, many)
    why = "at most 20 drafts in one call: name them with --only"
    _refused(capsys, "tune", why, "--from", crowded, "--apply")
    assert len(server.calls) == 1


def test_a_file_that_is_no_drafts_file_or_of_another_namespace_is_refused(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    file = tmp_path / "drafts.json"
    no_file = f"{file} is not a drafts file written by --out"
    _refused(capsys, "tune", no_file, "--from", str(file), "--apply")
    held = json.loads(Path(_file(tmp_path, DRAFTS)).read_text())
    not_drafts: list[bytes] = [
        b"\xff\xfe not text",
        b"not json",
        b"[]",
        json.dumps({"inputs": {}, "answer": {"proposals": ["a"]}}).encode(),
        json.dumps({"answer": held["answer"]}).encode(),
    ]
    for content in not_drafts:
        file.write_bytes(content)
        _refused(capsys, "tune", no_file, "--from", str(file), "--apply")
    for scope in ({"namespace": "billing"}, {"org": "other"}):
        theirs = {**SUPPORT, **scope}
        file.write_text(json.dumps({**held, "answer": {**held["answer"], **scope}}))
        why = (
            f"{file} holds the drafts of {theirs['org']}/{theirs['namespace']}, not of acme/support"
        )
        _refused(capsys, "tune", why, "--from", str(file), "--apply")
    assert server.calls == []


def test_a_file_with_no_draft_to_apply_sends_nothing(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    file = _file(tmp_path, [ONTOLOGY])
    said = f"nothing to apply: {file} holds no guide or category draft\n"
    assert _run(capsys, "tune", "support", "--from", file, "--apply") == (0, said, "")
    assert _run(capsys, "tune", "support", "--from", file, "--apply", "--json") == (0, "", said)
    assert server.calls == []


def test_results_print_status_revision_and_undo(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    undo = {"op": "namespace.guide_set", "restore_revision": 4, "expected_revision": 5}
    server.results = [
        _result(GUIDE, "applied", revision=5, undo=undo),
        _result(CATEGORY, "refused", code="PRECONDITION_FAILED", detail=MOVED),
        _result(SECOND, "noop", detail="The category holds this description."),
    ]
    file = _file(tmp_path, [GUIDE, CATEGORY, ONTOLOGY, SECOND])
    code, out, err = _run(capsys, "tune", "support", "--from", file, "--apply")
    assert (code, err) == (1, "")
    # Each result under the draft's index in the file: the ontology draft is the third.
    assert out.split("\n") == [
        "namespace.tune_apply for support: 1 applied, 1 noop, 1 refused",
        "  1  namespace.guide     applied  revision 5",
        f"       {UNDO}",
        f"  2  namespace.category  refused  PRECONDITION_FAILED: {MOVED}",
        "  4  namespace.category  noop  The category holds this description.",
        "",
    ]
    code, out, err = _run(capsys, "tune", "support", "--from", file, "--apply", "--json")
    assert (code, err) == (1, "") and json.loads(out) == server.answers[-1]
    # A guide written where there was none is undone by clearing it.
    server.results = [_result(GUIDE, "applied", revision=1, undo={**undo, "restore_revision": 0})]
    server.extra[TUNE_APPLY] = {"degraded": ["audit_unwritten"]}
    code, out, err = _run(capsys, "tune", "support", "--from", file, "--only", "1", "--apply")
    assert (code, err) == (0, "degraded: audit_unwritten\n")
    assert out.split("\n") == [
        "namespace.tune_apply for support: 1 applied",
        "  1  namespace.guide  applied  revision 1",
        '       undo: there was no guide; clear it with namespace.guide_set, content "" and '
        "expected_revision 5",
        "",
    ]


def test_take_up_records_the_visit(server: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    code, out, err = _run(capsys, "take-up", "support")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        f"Took up support (visit recorded {SEEN_AT}).",
        "`loom namespace list --org acme` shows whether it is in your sessions: a memory "
        "namespace you hold no grant on, or a namespace a token inherits, is not.",
        "",
    ]
    assert server.calls == [(MARK_SEEN, SUPPORT)]
    code, out, err = _run(capsys, "take-up", "support", "--json")
    assert (code, err) == (0, "") and json.loads(out) == server.answers[-1]


def test_the_commands_the_output_prints_parse(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command the output tells the person to run is not one the parser
    takes, or reads another org, server or profile than the command that printed it: the
    take-up line of `list` and the `--from` line of `tune --out`."""
    server.rows = [_row("billing", False)]
    _signed_in_elsewhere(tmp_path)
    _, listed, _ = _list(capsys, *ELSEWHERE)
    take_up = next(line for line in listed if line.startswith("Take one up: "))
    kept = str(tmp_path / "my drafts.json")
    _, out, _ = _run(capsys, "tune", "support", "--out", kept, *ELSEWHERE)
    written = next(line for line in out.split("\n") if line.startswith("written to "))
    # `--only` takes a number where the line prints the placeholder.
    read = written.split("`")[1].replace("INDEX", "1")
    parser = cli.build_parser("loom")
    for command, action in ((take_up.removeprefix("Take one up: "), "take-up"), (read, "tune")):
        program, *words = shlex.split(command)
        parsed = parser.parse_args(words)
        assert (program, parsed.cmd, parsed.action) == ("loom", "namespace", action)
        assert parsed.org == "acme"
        assert ("--server", parsed.server, "--profile", parsed.profile) == ELSEWHERE
    assert (parsed.namespace, parsed.drafts, parsed.only) == ("support", kept, [1])
    # Run with no session option, the commands name none: each reads the org, the server
    # and the profile as this one did.
    assert cli.main(["namespace", "list"]) == 0
    assert TAKE_UP + "billing" in capsys.readouterr().out.split("\n")
    assert cli.main(["namespace", "tune", "support", "--out", kept]) == 0
    assert f"`loom namespace tune support --from {shlex.quote(kept)} --only INDEX`" in (
        capsys.readouterr().out
    )


def test_the_commands_set_and_take_up_name_carry_the_options_of_the_run(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command `set` or `take-up` names for the person to run next leaves
    out an option of the run that it reads: copied, the op's help is read from the
    default server, the `tag_registry` call writes to the token's first namespace in the
    default org, and the listing lists the default org. Fails too when the op's help,
    which reads no org, carries `--org`, or when a run given no option prints one."""
    # Both refusals of `set` come before any request, so the profile needs no session.
    given = ("--server", "https://loom.example", "--profile", "work")
    code, out, err = _run(capsys, "set", "support", *given)
    fields = err.split("`")[1]
    assert (code, out) == (2, "")
    assert fields == (
        "loom call namespace.register --help --server https://loom.example --profile work"
    )
    assert cli_commands.session_of(fields) == (None, "https://loom.example", "work")
    code, out, err = _run(capsys, "set", "support", "tag_registry:=[]", *given)
    call = cli_commands.parsed(err.strip().partition("send it with ")[2])
    assert (code, out) == (2, "")
    assert (call.target, call.namespace) == ("namespace.register", "support")
    assert (call.org, call.server, call.profile) == ("acme", "https://loom.example", "work")
    assert server.calls == []
    _signed_in_elsewhere(tmp_path)
    code, out, _ = _run(capsys, "take-up", "support", *ELSEWHERE)
    listing = out.split("\n")[1].split("`")[1]
    assert code == 0 and listing == f"loom namespace list --org acme{REPEATED}"
    listed = cli_commands.parsed(listing)
    assert (listed.cmd, listed.action, listed.org) == ("namespace", "list", "acme")
    assert ("--server", listed.server, "--profile", listed.profile) == ELSEWHERE
    # A run given no session option names none, and the call names the run's namespace.
    assert cli.main(["namespace", "set", "support"]) == 2
    assert "; `loom call namespace.register --help` lists them\n" in capsys.readouterr().err
    assert cli.main(["namespace", "set", "support", "tag_registry:=[]"]) == 2
    assert capsys.readouterr().err.endswith(
        "send it with loom call namespace.register --namespace support\n"
    )
    assert cli.main(["namespace", "take-up", "support"]) == 0
    assert capsys.readouterr().out.split("\n")[1].startswith("`loom namespace list` shows ")


def test_the_help_names_the_settings_and_the_two_forms_of_tune(
    capsys: pytest.CaptureFixture[str],
) -> None:
    helps = {}
    for action in ("set", "tune"):
        with pytest.raises(SystemExit) as shown:
            cli.main(["namespace", action, "--help"])
        assert shown.value.code == 0
        helps[action] = " ".join(capsys.readouterr().out.split())
    for said in ("proposal_policy", "coverage_sweep", "user_corrections", "tag_registry"):
        assert said in helps["set"], said
    assert "loom curator mode --help" in helps["set"]
    for name in cli_namespace.NULL_INHERITS:
        assert name in helps["set"], name
    for said in ("--from", "--only", "--out", "namespace.tune_apply"):
        assert said in helps["tune"], said
