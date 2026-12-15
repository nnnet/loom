"""`loom skill fork`, run against the handlers over the in-memory skill store.

The caller reads `ORIGINAL` and writes `NAMESPACE`. Without `--apply` the command only
reads and prints a plan; with it, the `expected_revision` it sends is the one given on
the command line, 0 when none is. Each test says in its docstring which defect fails it.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_output, cli_skill_fork

from server.core.errors import LoomServerError
from server.identity.api.models_skills import (
    SkillCheckInput,
    SkillFile,
    SkillForkInput,
    SkillGetInput,
    SkillListInput,
    SkillSaveOutput,
)
from server.identity.app.skill_fork import handle_skill_fork
from server.identity.app.skill_save import handle_skill_save
from server.identity.app.skills import handle_skill_check, handle_skill_get, handle_skill_list
from tests.unit import skill_store
from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES, noted
from tests.unit.principals import NAMESPACE, ORG, acting_as, principal
from tests.unit.skill_store import ORIGINAL, Skills, folder, save_input

HANDLERS = {
    "skill.check": (SkillCheckInput, handle_skill_check),
    "skill.list": (SkillListInput, handle_skill_list),
    "skill.get": (SkillGetInput, handle_skill_get),
    "skill.fork": (SkillForkInput, handle_skill_fork),
}
ALICE = principal(
    "writer",
    subject="alice@example.com",
    service_account=False,
    namespaces=(NAMESPACE, ORIGINAL),
)
NAME = "deploy-notes"
SKILL = f"{ORIGINAL}/{NAME}"
FORK = f"{NAMESPACE}/{NAME}"
MISSING = (
    f"loom skill fork: no published skill {NAME} in {ORIGINAL} that this token reads; it may "
    "not exist, may have no published revision, may be in a namespace this token cannot read, "
    "or may be a built-in skill, which is not forked\n"
)


class _Server:
    """A deployment that serves the skill ops to a reader of `ORIGINAL` who writes
    `NAMESPACE`."""

    def __init__(self, store: Skills) -> None:
        self.store = store
        self.serves = set(HANDLERS)
        self.calls: list[tuple[str, dict[str, Any]]] = []
        # A status and a body to answer in place of the handler's, by op and namespace.
        self.answers: dict[tuple[str, str], tuple[int, dict[str, Any]]] = {}

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        op = request.url.path.removeprefix("/v1/")
        if op == "ops.capabilities":
            ops = [{"name": n, "required_role": "VIEWER"} for n in sorted(self.serves)]
            return httpx.Response(
                200, json={"build_commit": "abc1234", "schema_version": "1", "ops": ops}
            )
        self.calls.append((op, body))
        if (op, body["namespace"]) in self.answers:
            status, canned = self.answers[op, body["namespace"]]
            return httpx.Response(status, json=canned)
        model, handler = HANDLERS[op]
        try:
            with acting_as(ALICE):
                answer = await handler(model(**body))
        except LoomServerError as e:
            return httpx.Response(e.status_code, json={"detail": e.to_detail()})
        return httpx.Response(200, content=answer.model_dump_json())

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Server:
    wire = _Server(skill_store.install(monkeypatch))
    for name in ("LOOM_PROFILE", "LOOM_MENTOR_BRIEF", "LOOM_AUTO_RUN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_BASE_URL", "http://example.invalid")
    monkeypatch.setenv("LOOM_API_KEY", "private-pipeline-bearer")
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    monkeypatch.setattr("loom.transport.TOKEN_FILE", tmp_path / "token")
    real_client = httpx.AsyncClient

    def client(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        kwargs["transport"] = httpx.MockTransport(wire)
        kwargs.pop("http2", None)
        return real_client(*args, **kwargs)

    monkeypatch.setattr("loom.transport.httpx.AsyncClient", client)
    return wire


def _fork(*flags: str, skill: str = SKILL, namespace: str = NAMESPACE) -> int:
    return cli.main(["skill", "fork", skill, "--namespace", namespace, "--org", ORG, *flags])


def _save_by_hand(files: list[SkillFile], expected_revision: int = 0) -> SkillSaveOutput:
    """A save of `files` into `NAMESPACE` that is no fork."""

    async def save() -> SkillSaveOutput:
        with acting_as(ALICE):
            return await handle_skill_save(save_input(files, expected_revision))

    return asyncio.run(save())


def _target(store: Skills) -> list[dict[str, Any]]:
    return [row for row in store.rows if row["namespace"] == NAMESPACE]


def test_fork_without_apply_writes_nothing(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the plan calls `skill.fork` or writes a row, or reads the original as
    anything but a person looking at it."""
    sha = server.store.original(folder())
    before = list(server.store.rows)
    assert _fork() == 0
    out = capsys.readouterr().out
    assert out == (
        f"original: {SKILL} revision 1 (content_sha256 {sha})\n"
        "next revision: 1 (a new skill)\n"
        "replaces: nothing\n"
        "nothing was saved. To fork:\n"
        f"  loom skill fork {SKILL} --namespace {NAMESPACE} --apply --org {ORG}\n"
    )
    assert server.ops() == ["skill.get", "skill.list", "skill.check"]
    assert server.store.rows == before
    first = server.calls[0][1]
    assert (first["namespace"], first["include_files"]) == (ORIGINAL, True)
    assert first["consumer"] == "loom-cli-inspect" and not first.get("revision")
    # The store records a write: the command the plan printed stores the fork.
    assert _fork("--apply") == 0
    assert [row["act"] for row in _target(server.store)] == ["save"]


def test_fork_plan_says_the_namespaces_lines_are_removed(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the diff from the target's text to the original's, the sentence that
    says the target's lines go, or the way to keep them is absent."""
    server.store.original(folder())
    _save_by_hand(folder(body="Roll back with the last tag.\nOur own line."))
    assert _fork() == 0
    out = capsys.readouterr().out
    assert f"--- {FORK}@1/SKILL.md\n+++ {SKILL}@1/SKILL.md\n" in out
    assert "\n-Our own line.\n" in out
    assert (
        f"The fork's text replaces {FORK}'s: lines {NAMESPACE} added are removed. "
        "To keep them, fork, then add them back in the draft before review.\n"
    ) in out
    assert "The text is the same" not in out
    # The original, the target's listing and latest revision, its text, then the check.
    assert server.ops() == ["skill.get", "skill.list", "skill.get", "skill.get", "skill.check"]
    read = server.calls[3][1]
    assert (read["namespace"], read["revision"], read["include_files"]) == (NAMESPACE, 1, True)
    assert len(_target(server.store)) == 1


def test_fork_plan_says_equal_text_records_the_original(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when equal text saved by hand is planned as nothing to write, or a diff is
    printed for it."""
    server.store.original(folder())
    _save_by_hand(folder())
    assert _fork() == 0
    out = capsys.readouterr().out
    assert "The text is the same; this draft records where it came from.\n" in out
    assert "next revision: 2\n" in out
    assert "---" not in out and "are removed" not in out
    assert out.endswith(
        f"  loom skill fork {SKILL} --namespace {NAMESPACE} --apply --expected-revision 1 "
        f"--org {ORG}\n"
    )


def test_fork_plan_says_nothing_to_write_when_text_and_original_are_recorded(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a command is printed for a fork the server would answer as unchanged,
    or a next revision is named for it."""
    sha = server.store.original(folder())
    assert _fork("--apply") == 0
    capsys.readouterr()
    assert _fork() == 0
    assert capsys.readouterr().out == (
        f"original: {SKILL} revision 1 (content_sha256 {sha})\n"
        f"Nothing to write: {FORK} revision 1 already holds this text and records this "
        "original.\n"
    )
    assert _fork("--json") == 0
    plan = json.loads(capsys.readouterr().out)
    assert (plan["same_text"], plan["records_original"], plan["command"]) == (True, True, "")
    # The server agrees: the fork the plan left out stores nothing.
    assert _fork("--apply", "--expected-revision", "1") == 0
    assert "unchanged: revision 1" in capsys.readouterr().out
    assert len(_target(server.store)) == 1


def test_fork_plan_prints_the_command_with_the_revision_it_read(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the printed command lacks `--apply`, `--expected-revision` is not the
    target's latest revision, the flag is printed for a new skill, or a note is not
    quoted for a shell."""
    server.store.original(folder())
    assert _fork("--note", "for the shop's team") == 0
    new = capsys.readouterr().out.splitlines()[-1]
    assert new == (
        f"  loom skill fork {SKILL} --namespace {NAMESPACE} --apply "
        f"--note 'for the shop'\"'\"'s team' --org {ORG}"
    )
    _save_by_hand(folder(body="First."))
    _save_by_hand(folder(body="Second."), 1)
    assert _fork() == 0
    out = capsys.readouterr().out
    saved_at = _target(server.store)[-1]["at"].isoformat()
    assert "next revision: 3\n" in out
    assert f"replaces: revision 2 (draft), saved by human:alice@example.com at {saved_at}\n" in out
    assert out.endswith(
        "nothing was saved. To fork:\n"
        f"  loom skill fork {SKILL} --namespace {NAMESPACE} --apply --expected-revision 2 "
        f"--org {ORG}\n"
    )


def test_the_fork_command_carries_the_session_options(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the command of a fork plan, in the text or in `command` of the `--json`
    plan, leaves out the `--org` and `--server` the plan was read with: copied, it forks
    into the org and on the server of the default session. Fails too when a plan given no
    session option prints one."""
    server.store.original(folder())
    flags = ["--note", "for the shop's team", "--server", "https://loom.example"]
    assert _fork(*flags) == 0
    line = capsys.readouterr().out.splitlines()[-1].strip()
    assert line == (
        f"loom skill fork {SKILL} --namespace {NAMESPACE} --apply "
        f"--note 'for the shop'\"'\"'s team' --org {ORG} --server https://loom.example"
    )
    again = parsed(line)
    assert (again.skill, again.namespace, again.apply) == (SKILL, NAMESPACE, True)
    assert again.note == "for the shop's team"
    assert session_of(line) == (ORG, "https://loom.example", None)
    assert _fork(*flags, "--json") == 0
    assert json.loads(capsys.readouterr().out)["command"] == line
    original = {"namespace": ORIGINAL, "name": NAME, "revision": 1, "content_sha256": "a" * 64}
    bare = cli_skill_fork.fork_plan(NAMESPACE, None, original, {}, {}, {})
    assert bare["command"] == f"loom skill fork {SKILL} --namespace {NAMESPACE} --apply"


def test_the_fork_command_holds_no_credential_of_the_server_address(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `command` of the `--json` plan, or anything else the plan prints,
    holds the `user:password@` of the `--server` the plan was read with."""
    server.store.original(folder())
    for flags in (["--json"], []):
        assert _fork("--server", "https://ci:s3cret@loom.example", *flags) == 0
        printed = capsys.readouterr()
        assert "s3cret" not in printed.out + printed.err
        if flags:
            command = json.loads(printed.out)["command"]
        else:
            command = printed.out.splitlines()[-1].strip()
        assert command == (
            f"loom skill fork {SKILL} --namespace {NAMESPACE} --apply "
            f"--org {ORG} --server https://loom.example"
        )
        assert "ci:" not in command and "@" not in command
    # An address the printer cannot show: the field holds the placeholder as one word.
    original = {"namespace": ORIGINAL, "name": NAME, "revision": 1, "content_sha256": "a" * 64}
    hidden = argparse.Namespace(server="https://ci:8443/s3cret@loom.example")
    session = cli_output.session_words(hidden)
    plan = cli_skill_fork.fork_plan(NAMESPACE, None, original, {}, {}, {}, session)
    assert plan["command"] == (
        f"loom skill fork {SKILL} --namespace {NAMESPACE} --apply --server '<server-url>'"
    )


def test_fork_plan_lists_the_originals_namespace_named_in_the_text(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a place the text names the original's namespace is missing, the
    sentence about sessions is absent, the check is sent under the target's namespace,
    or a text that names it nowhere prints either."""
    files = folder(body=f"Save to {ORIGINAL}.\nThen read {ORIGINAL} again.")
    files.append(SkillFile(path="notes.md", text=f"# Notes\n\nKept in {ORIGINAL}.\n"))
    server.store.original(files)
    assert _fork() == 0
    out = capsys.readouterr().out
    assert (
        f"names {ORIGINAL}  SKILL.md:6\n"
        f"names {ORIGINAL}  SKILL.md:7\n"
        f"names {ORIGINAL}  notes.md:3\n"
        f"Sessions of {NAMESPACE} would be told to use {ORIGINAL}. "
        "Write `{{loom.skill_namespace}}` in its place.\n"
        "nothing was saved. To fork:\n"
    ) in out
    op, sent = server.calls[-1]
    assert (op, sent["namespace"]) == ("skill.check", ORIGINAL)
    assert [f["path"] for f in sent["files"]] == ["SKILL.md", "notes.md", "reference.md"]
    assert _fork("--json") == 0
    plan = json.loads(capsys.readouterr().out)
    assert [(f["path"], f["line"]) for f in plan["names_original_namespace"]] == [
        ("SKILL.md", 6),
        ("SKILL.md", 7),
        ("notes.md", 3),
    ]
    # A text that names the namespace nowhere: no place and no sentence.
    server.store.original(folder("quiet-notes"), name="quiet-notes")
    assert _fork(skill=f"{ORIGINAL}/quiet-notes") == 0
    quiet = capsys.readouterr().out
    assert "names " not in quiet and "Sessions of" not in quiet


def test_fork_plan_json_is_one_object(server: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    """Fails when the plan's object lacks a field, or holds the target's hash or a
    command other than the one the text plan prints."""
    sha = server.store.original(folder())
    _save_by_hand(folder(body="Our own line."))
    assert _fork("--json") == 0
    plan = json.loads(capsys.readouterr().out)
    saved_at = _target(server.store)[0]["at"].isoformat()
    assert plan == {
        "original": {"namespace": ORIGINAL, "name": NAME, "revision": 1, "content_sha256": sha},
        "replaces": {
            "revision": 1,
            "state": "draft",
            "author": "human:alice@example.com",
            "saved_at": saved_at,
            "next": 2,
        },
        "same_text": False,
        "records_original": False,
        "diff": plan["diff"],
        "names_original_namespace": [],
        "command": f"loom skill fork {SKILL} --namespace {NAMESPACE} --apply "
        f"--expected-revision 1 --org {ORG}",
    }
    assert "-Our own line." in plan["diff"] and "+Roll back with the last tag." in plan["diff"]


def test_fork_prints_the_servers_notes_on_standard_error(
    server: _Server, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the plan is printed without the notes of the answers it shows (the
    original's read, the target's and the check), in text or under `--json`, whose object
    is the plan and holds neither key; when a line those answers share is printed twice;
    when the notes of the listing behind the replaced revision, which is not printed,
    are; when the line that says no published skill is read comes without the notes of
    that read or before them; when a fork prints its text without the notes of its
    answer; or when `--apply --json`, whose answer holds both keys, prints them again."""
    server.store.original(folder())
    _save_by_hand(folder(body="Our own line."))
    plain = []
    for flags in ((), ("--json",)):
        assert _fork(*flags) == 0
        plain.append(capsys.readouterr())
        assert plain[-1].err == ""
    for op in ("skill.get", "skill.check", "skill.fork"):
        noted(monkeypatch, HANDLERS, op)
    noted(monkeypatch, HANDLERS, "skill.list", {"degraded": ["the listing"]})
    for flags, before in zip(((), ("--json",)), plain, strict=True):
        assert _fork(*flags) == 0
        printed = capsys.readouterr()
        assert (printed.out, printed.err) == (before.out, NOTES)
    assert _fork(skill=f"{ORIGINAL}/no-such") == 1
    assert capsys.readouterr().err == NOTES + MISSING.replace(NAME, "no-such")
    assert _fork("--apply", "--expected-revision", "1") == 0
    printed = capsys.readouterr()
    assert printed.out.startswith(f"saved {FORK} revision 2 as a draft")
    assert printed.err == NOTES
    # The same fork again changes nothing, and its answer is printed whole.
    assert _fork("--apply", "--expected-revision", "2", "--json") == 0
    printed = capsys.readouterr()
    answer = json.loads(printed.out)
    assert printed.err == "" and {name: answer[name] for name in NOTED} == NOTED


def test_fork_plan_of_an_unreadable_original_exits_1_and_reads_no_further(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a name that does not exist, a skill with nothing published and a
    namespace the token cannot read print different sentences, or the plan reads the
    target after any of them."""
    said = []
    for seed in ("absent", "draft", "forbidden"):
        if seed == "draft":
            server.store.original(folder(), published=False)
        if seed == "forbidden":
            detail = {"code": "AUTH_INSUFFICIENT", "message": f"no role on {ORIGINAL}"}
            server.answers["skill.get", ORIGINAL] = (403, {"detail": detail})
        server.calls.clear()
        assert _fork() == 1
        printed = capsys.readouterr()
        assert printed.out == ""
        said.append(printed.err)
        assert server.ops() == ["skill.get"]
    assert said == [MISSING] * 3
    assert _target(server.store) == []


def test_fork_apply_sends_the_number_given_and_none_it_read(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `--apply` without `--expected-revision` sends anything but 0, makes a
    read to find the number, or does not send the number and the note given."""
    server.store.original(folder())
    _save_by_hand(folder(body="Our own line."))
    held = _target(server.store)[0]["content_sha256"]
    # The target is at revision 1 and no read fills the number in: the fork conflicts.
    assert _fork("--apply") == 1
    assert capsys.readouterr().out == (
        f"conflict: {FORK} is at revision 1 (content_sha256 {held}), and this save was made "
        "from revision 0. Nothing was saved.\n"
    )
    ((op, sent),) = server.calls
    assert (op, sent["expected_revision"], sent["namespace"]) == ("skill.fork", 0, NAMESPACE)
    assert (sent["from_namespace"], sent["name"]) == (ORIGINAL, NAME)
    assert "note" not in sent and "files" not in sent
    server.calls.clear()
    assert _fork("--apply", "--expected-revision", "1", "--note", "for the shop", "--json") == 0
    answer = json.loads(capsys.readouterr().out)
    assert (answer["written"], answer["revision"]) == (True, 2)
    assert answer["forked_from"]["namespace"] == ORIGINAL
    ((op, sent),) = server.calls
    assert (op, sent["expected_revision"], sent["note"]) == ("skill.fork", 1, "for the shop")
    assert _target(server.store)[-1]["note"] == "for the shop"


def test_a_draft_saved_after_the_plan_gives_a_conflict(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the command the plan printed, run after another save landed, prints a
    saved revision or exits 0."""
    server.store.original(folder())
    _save_by_hand(folder(body="First."))
    assert _fork() == 0
    assert capsys.readouterr().out.endswith(f"--apply --expected-revision 1 --org {ORG}\n")
    _save_by_hand(folder(body="Second."), 1)
    assert _fork("--apply", "--expected-revision", "1") == 1
    out = capsys.readouterr().out
    assert out.startswith(f"conflict: {FORK} is at revision 2 ")
    assert "saved " not in out.replace("Nothing was saved.", "") and "Forked from" not in out
    assert [row["revision"] for row in _target(server.store)] == [1, 2]


def test_fork_apply_prints_the_original_and_the_findings(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a written fork does not name its original and revision, or leaves
    out the server's finding for the original's namespace named in the text."""
    sha = server.store.original(folder(body=f"Save to {ORIGINAL}."))
    assert _fork("--apply") == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[:3] == [
        f"saved {FORK} revision 1 as a draft (content_sha256 {sha})",
        "Waits for an administrator other than its author, signed in as a person.",
        f"Forked from {SKILL}, revision 1.",
    ]
    assert [line.split()[:2] for line in lines[3:]] == [["finding", "original_namespace"]]
    assert "SKILL.md line 6: the name of the namespace the skill was forked from" in lines[3]
    assert server.ops() == ["skill.fork"]


def test_fork_apply_of_an_unreadable_original_prints_the_servers_404(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the server's refusal of an original it does not serve is printed as
    a saved revision or exits 0."""
    assert _fork("--apply") == 1
    printed = capsys.readouterr()
    assert printed.out == ""
    assert f"No published skill {NAME} in {ORIGINAL} that this token reads." in printed.err
    assert server.ops() == ["skill.fork"] and server.store.rows == []


def test_fork_of_a_bare_name_points_to_the_docs(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a name without a namespace, or a namespace without a name, sends a
    request or leaves out where forking is documented."""
    for skill in ("loom-memory", f"{ORIGINAL}/"):
        assert _fork(skill=skill) == 2
        assert capsys.readouterr().err == (
            "loom skill fork: name the skill <namespace>/<name>; a built-in skill is not "
            "forked: add a skill of your own beside it (docs/features/skills.md, "
            '"Fork a skill to another namespace")\n'
        )
    assert server.calls == []
    page = Path(__file__).parents[2] / "docs" / "features" / "skills.md"
    assert "\n## Fork a skill to another namespace\n" in page.read_text(encoding="utf-8")


@pytest.mark.parametrize("flags", [(), ("--apply",)], ids=["plan", "apply"])
def test_fork_into_the_originals_namespace_exits_2_before_any_request(
    server: _Server, capsys: pytest.CaptureFixture[str], flags: tuple[str, ...]
) -> None:
    """Fails when a fork into the namespace that holds the original sends a request."""
    server.store.original(folder())
    assert _fork(*flags, namespace=ORIGINAL) == 2
    assert capsys.readouterr().err == (
        "loom skill fork: --namespace is the original's namespace; a fork goes to another one\n"
    )
    assert server.calls == []


@pytest.mark.parametrize("flags", [(), ("--apply",)], ids=["plan", "apply"])
def test_fork_exits_2_on_a_server_without_the_op(
    server: _Server, capsys: pytest.CaptureFixture[str], flags: tuple[str, ...]
) -> None:
    """Fails when a server that serves the reads and not `skill.fork` is read, or is
    sent a save in the fork's place."""
    server.store.original(folder())
    server.serves.discard("skill.fork")
    assert _fork(*flags) == 2
    printed = capsys.readouterr()
    assert printed.err == "loom skill fork: this server does not serve skill.fork\n"
    assert printed.out == "" and server.calls == []


def test_a_plan_cannot_carry_terminal_escapes_into_the_output(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an escape character of the original's description, of a file's path
    or of a finding reaches the terminal."""
    _save_by_hand(folder())
    hostile = "notes\x1b[2J.md"
    original = {
        "found": True,
        "namespace": ORIGINAL,
        "name": NAME,
        "kind": "team",
        "revision": 4,
        "content_sha256": "b" * 64,
        "content": f"---\nname: {NAME}\ndescription: Deploys.\x1b[1A\n---\n",
        "files": [{"path": hostile, "bytes": 5, "sha256": "c" * 64, "text": "text\n"}],
    }
    finding = {"code": "literal_namespace", "path": hostile, "line": 1, "message": "m"}
    server.answers["skill.get", ORIGINAL] = (200, original)
    server.answers["skill.check", ORIGINAL] = (200, {"ok": True, "findings": [finding]})
    assert _fork() == 0
    out = capsys.readouterr().out
    assert "\x1b" not in out
    assert "+description: Deploys.\\x1b[1A\n" in out
    assert f"+++ {SKILL}@4/notes\\x1b[2J.md\n" in out
    assert f"names {ORIGINAL}  notes\\x1b[2J.md:1\n" in out


def test_fork_apply_reports_a_backend_error_and_exits_1(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a fork the server answered 503 prints a saved revision or exits 0."""
    server.store.original(folder())
    detail = {"code": "BACKEND_UNAVAILABLE", "message": "the store is away"}
    server.answers["skill.fork", NAMESPACE] = (503, {"detail": detail})
    assert _fork("--apply") == 1
    printed = capsys.readouterr()
    assert printed.out == ""
    assert "loom skill: " in printed.err and "the store is away" in printed.err
    assert _target(server.store) == []
