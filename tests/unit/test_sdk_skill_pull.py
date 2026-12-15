"""`loom skill pull` and `loom skill status`, and the folder writer under them.

A pull writes files a server answered into a folder a client then reads, so every check
runs before a byte is written: these tests fail when a path leaves the folder, when
files that do not hash to the revision's `content_sha256` are written, when a folder
nobody pulled is replaced, when a refusal or a failure midway leaves a file behind, when
a copy whose namespace token was replaced is sent back to the server, or when `status`
reads a skill's text, asks another server, or calls a stale copy current.

The server is a stub that answers `skill.get` and `skill.list` from what a test gives it,
in the shape of the wire models. No network and no clock.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_output, cli_skill_pull, skills
from loom.skills import LOCK_FILE, NAMESPACE_TOKEN, FolderError, Lock, PullError

from server.identity.api.models_skills import (
    SkillBinding,
    SkillFileEntry,
    SkillGetOutput,
    SkillListOutput,
    SkillRow,
)
from server.identity.domain import skill_format as sf
from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.tracked_files import ROOT

FIXTURE = json.loads((ROOT / "tests" / "fixtures" / "skill_manifest.json").read_text("utf-8"))
FILES: list[dict[str, str]] = FIXTURE["files"]
SKILL = "---\nname: {name}\ndescription: Use when deploying.\n---\n\n{body}\n"
TOKEN_FILES = [
    {"path": "SKILL.md", "text": SKILL.format(name="notes", body=f"Save to {NAMESPACE_TOKEN}.")},
    {
        "path": "references/steps.md",
        "text": f"1. Search {NAMESPACE_TOKEN}, then {NAMESPACE_TOKEN}.\n",
    },
]
NOTICE = "Revision 1 is the published revision of this skill. The caller may not write to it."
BEARER = "private-pipeline-bearer"


def _sha(files: list[dict[str, str]]) -> str:
    return sf.content_sha256([(f["path"], f["text"]) for f in files])


def _answer(
    files: list[dict[str, str]] = FILES,
    *,
    namespace: str = "team",
    name: str = "deploy-notes",
    revision: int = 1,
    state: str = "published",
    writable: bool = False,
) -> dict[str, Any]:
    """What `skill.get` answers for a revision read with `include_files`."""
    content = next(f["text"] for f in files if f["path"] == "SKILL.md")
    beside = [
        SkillFileEntry(
            path=f["path"],
            bytes=len(f["text"].encode()),
            sha256=hashlib.sha256(f["text"].encode()).hexdigest(),
            text=f["text"],
        )
        for f in files
        if f["path"] != "SKILL.md"
    ]
    served = state == "published"
    out = SkillGetOutput(
        found=True,
        namespace=namespace,
        name=name,
        kind="team",
        notice=NOTICE,
        binding=SkillBinding(namespace=namespace, writable=writable),
        content=content if served else "",
        files=beside if served else [],
        unserved_content="" if served else content,
        unserved_files=[] if served else beside,
        revision=revision,
        content_sha256=_sha(files),
        state="published",
        revision_state=state,  # type: ignore[arg-type]
    )
    return out.model_dump(mode="json")


def _row(answer: dict[str, Any], **fields: Any) -> dict[str, Any]:
    """The row `skill.list` answers for the skill of `answer` while it is published."""
    row = SkillRow(
        namespace=answer["namespace"],
        name=answer["name"],
        kind="team",
        published_revision=answer["revision"],
        latest_revision=answer["revision"],
        content_sha256=answer["content_sha256"],
    )
    return {**row.model_dump(mode="json"), **fields}


class _Server:
    """A deployment that answers the skill ops from what a test gives it."""

    def __init__(self) -> None:
        # Every request, `ops.capabilities` among them, and the op calls alone.
        self.requests = 0
        self.calls: list[tuple[str, dict[str, Any]]] = []
        # `skill.get` by `(namespace, name)`; `skill.list` rows by namespace; the
        # namespaces this caller is refused.
        self.revisions: dict[tuple[str, str], dict[str, Any]] = {}
        self.listed: dict[str, list[dict[str, Any]]] = {}
        self.refused: set[str] = set()
        # The keys every `skill.list` answer carries beside its fields.
        self.noted: dict[str, Any] = {}
        # The bearer is no longer accepted.
        self.expired = False

    def serve(self, answer: dict[str, Any]) -> dict[str, Any]:
        self.revisions[(answer["namespace"], answer["name"])] = answer
        return answer

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests += 1
        body = json.loads(request.content)
        op = request.url.path.removeprefix("/v1/")
        if op == "ops.capabilities":
            ops = [
                {"name": n, "required_role": "VIEWER"}
                for n in ("skill.get", "skill.list", "skill.check", "skill.save")
            ]
            return httpx.Response(
                200, json={"build_commit": "abc", "schema_version": "1", "ops": ops}
            )
        self.calls.append((op, body))
        if self.expired:
            detail = {"code": "AUTH_INVALID", "message": "the token expired"}
            return httpx.Response(401, json={"detail": detail})
        if body["namespace"] in self.refused:
            detail = {"code": "AUTH_INSUFFICIENT", "message": "no grant on this namespace"}
            return httpx.Response(403, json={"detail": detail})
        if op == "skill.get":
            missing = SkillGetOutput().model_dump(mode="json")
            return httpx.Response(
                200, json=self.revisions.get((body["namespace"], body["name"]), missing)
            )
        if op == "skill.list":
            rows = self.listed.get(body["namespace"], [])
            listing = SkillListOutput(total=len(rows)).model_dump(mode="json")
            return httpx.Response(200, json={**listing, "skills": rows, **self.noted})
        if op == "skill.check":
            return httpx.Response(
                200, json={"ok": True, "name": "notes", "content_sha256": "0" * 64}
            )
        assert op == "skill.save", op
        return httpx.Response(
            200, json={"written": True, "namespace": "team", "name": "x", "revision": 2}
        )


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Server:
    wire = _Server()
    for name in ("LOOM_PROFILE", "LOOM_MENTOR_BRIEF", "LOOM_AUTO_RUN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_BASE_URL", "http://example.invalid")
    monkeypatch.setenv("LOOM_API_KEY", BEARER)
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    monkeypatch.setattr("loom.transport.TOKEN_FILE", tmp_path / "token")
    real_client = httpx.AsyncClient

    def client(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        kwargs["transport"] = httpx.MockTransport(wire)
        kwargs.pop("http2", None)
        return real_client(*args, **kwargs)

    monkeypatch.setattr("loom.transport.httpx.AsyncClient", client)
    return wire


@pytest.fixture
def to(tmp_path: Path) -> Path:
    folder = tmp_path / "skills"
    folder.mkdir()
    return folder


def _pull(to: Path, *flags: str, skill: str = "team/deploy-notes") -> int:
    return cli.main(["skill", "pull", skill, "--to", str(to), *flags])


def _tree(root: Path) -> dict[str, bytes | str]:
    """Every entry under `root`: a file's bytes, a link's target, '' for a folder."""
    seen: dict[str, bytes | str] = {}
    for path in sorted(root.rglob("*")):
        rel = str(path.relative_to(root))
        if path.is_symlink():
            seen[rel] = f"-> {os.readlink(path)}"
        else:
            seen[rel] = path.read_bytes() if path.is_file() else ""
    return seen


def _lock(folder: Path) -> dict[str, Any]:
    held: dict[str, Any] = json.loads((folder / LOCK_FILE).read_text("utf-8"))
    return held


# ---------------------------------------------------------------- the SDK's rules


def test_the_token_the_hash_and_the_path_rule_are_the_servers() -> None:
    """The SDK imports no server code: fails when its copy of the token, of the manifest
    hash or of the path rule differs from the server's."""
    assert skills.NAMESPACE_TOKEN == sf.NAMESPACE_TOKEN
    assert skills.content_sha256(FILES) == FIXTURE["content_sha256"] == _sha(FILES)
    assert skills.content_sha256(list(reversed(FILES))) == FIXTURE["content_sha256"]
    lone = [{"path": "SKILL.md", "text": "a lone \ud800 surrogate"}]
    assert skills.content_sha256(lone) == _sha(lone)
    # Every path the server's rule refuses, the writer refuses, in the same words.
    for path in ("", "/abs.md", "a/../b.md", "..", "a//b.md", "a\\b.md", "a\x00.md", "a/\ud800.md"):
        assert sf._path_fault(path), path
        assert skills.path_fault(path) == sf._path_fault(path), path
    # What a folder adds: a dot segment (the lock is one) and a drive in any segment.
    for path in (LOCK_FILE, ".git/config", "a/.b/c.md", "C:x.md", "refs/C:x.md", "c:"):
        assert sf._path_fault(path) == "" and skills.path_fault(path), path
    for f in FILES:
        assert skills.path_fault(f["path"]) == "", f["path"]


def test_a_lock_of_another_format_or_shape_is_refused(tmp_path: Path) -> None:
    lock = Lock("http://example.invalid", "team", "x", 1, "a" * 64, "a" * 64, False, "published")
    assert skills.read_lock(tmp_path) is None
    (tmp_path / LOCK_FILE).write_text(json.dumps(lock.as_json()))
    assert skills.read_lock(tmp_path) == lock
    for change in (
        {"format": 2},
        {"format": "1"},
        {"format": True},
        {"revision": "1"},
        {"extra": 1},
    ):
        (tmp_path / LOCK_FILE).write_text(json.dumps({**lock.as_json(), **change}))
        with pytest.raises(FolderError, match=r"lock f"):
            skills.read_lock(tmp_path)
    for text in (
        "not json",
        "[1]",
        json.dumps({k: v for k, v in lock.as_json().items() if k != "name"}),
    ):
        (tmp_path / LOCK_FILE).write_text(text)
        with pytest.raises(FolderError):
            skills.read_lock(tmp_path)
    # A lock that is a link is not followed.
    (tmp_path / "elsewhere.json").write_text(json.dumps(lock.as_json()))
    (tmp_path / LOCK_FILE).unlink()
    (tmp_path / LOCK_FILE).symlink_to(tmp_path / "elsewhere.json")
    with pytest.raises(FolderError, match="without following a link"):
        skills.read_lock(tmp_path)


def test_the_lock_holds_no_credential(to: Path) -> None:
    """Fails when the lock records anything of the address but scheme, host, port and
    path, or a field beyond the documented ones."""
    address = "https://user:secret@Example.invalid:8443/loom/?api_key=k123#frag"
    lock = skills.write_skill(_answer(), to, server=address)
    text = (to / "deploy-notes" / LOCK_FILE).read_text("utf-8")
    assert lock.server == "https://example.invalid:8443/loom"
    assert not {"secret", "user", "k123", "frag"} & set(
        text.replace('"', " ").replace("/", " ").split()
    )
    assert "secret" not in text and "k123" not in text
    assert json.loads(text) == {
        "format": 1,
        "server": "https://example.invalid:8443/loom",
        "namespace": "team",
        "name": "deploy-notes",
        "revision": 1,
        "content_sha256": FIXTURE["content_sha256"],
        "written_sha256": FIXTURE["content_sha256"],
        "token_replaced": False,
        "revision_state": "published",
    }
    with pytest.raises(PullError, match="not an http"):
        skills.write_skill(_answer(), to, server="file:///etc", force=True)


# ---------------------------------------------------------------- pull


def test_raw_pull_then_save_is_identical(
    server: _Server, to: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a `--raw` pull writes other bytes than the server stores, or a save of
    the pulled folder sends other files or another hash than the revision's."""
    server.serve(_answer())
    assert _pull(to, "--raw") == 0
    folder = to / "deploy-notes"
    for f in FILES:
        assert (folder / f["path"]).read_bytes() == f["text"].encode("utf-8"), f["path"]
    read = skills.read_folder(folder)
    assert list(read) == FILES and read.left_out == [LOCK_FILE]
    assert skills.content_sha256(read) == FIXTURE["content_sha256"]
    held = _lock(folder)
    assert held["content_sha256"] == held["written_sha256"] == FIXTURE["content_sha256"]
    assert (held["token_replaced"], held["revision"]) == (False, 1)
    # The read named no consumer, so the server counts it as a fetch.
    ((op, sent),) = server.calls
    assert (op, sent["name"], sent["include_files"], sent["revision"]) == (
        "skill.get",
        "deploy-notes",
        True,
        0,
    )
    assert "consumer" not in sent
    assert f"content_sha256  {FIXTURE['content_sha256']}" in capsys.readouterr().out

    argv = [
        "skill",
        "save",
        str(folder),
        "--namespace",
        "team",
        "--apply",
        "--expected-revision",
        "1",
    ]
    assert cli.main(argv) == 0
    op, saved = server.calls[-1]
    assert op == "skill.save" and saved["files"] == FILES
    assert (
        sf.content_sha256([(f["path"], f["text"]) for f in saved["files"]])
        == FIXTURE["content_sha256"]
    )


def test_pull_writes_plain_files_and_a_second_pull_replaces_them(
    server: _Server, to: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a written file is executable, when the staging folder is left behind,
    or when a pull of a newer revision keeps a file the revision no longer holds."""
    first = server.serve(_answer())
    assert _pull(to) == 0
    folder = to / "deploy-notes"
    assert sorted(p.name for p in to.iterdir()) == ["deploy-notes"]
    for path in folder.rglob("*"):
        if path.is_file():
            assert stat.S_IMODE(path.stat().st_mode) & 0o111 == 0, path
    second = server.serve(_answer(FILES[:2], revision=2))
    assert _pull(to, "--json") == 0
    printed = json.loads(capsys.readouterr().out.split("\n", 2)[2])
    # The path, the lock, and no notice for a text without the namespace token.
    assert printed == {"path": str(folder), **_lock(folder), "notice": ""}
    assert (printed["revision"], printed["content_sha256"]) == (2, second["content_sha256"])
    assert first["content_sha256"] != second["content_sha256"]
    assert sorted(_tree(folder)) == [LOCK_FILE, "LICENSE", "SKILL.md"]
    assert sorted(p.name for p in to.iterdir()) == ["deploy-notes"]


def test_pull_prints_the_servers_notes_on_standard_error(
    server: _Server, to: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a pull says what it wrote without what the read says the server did not
    apply or could not read, in text or under `--json`, whose object describes the folder
    and holds neither key; when the notes change what is printed; or when a pull refused
    from the answer says so without them or before them."""
    server.serve(_answer())
    plain = []
    for flags in ((), ("--json",)):
        assert _pull(to, *flags) == 0
        plain.append(capsys.readouterr())
        assert plain[-1].err == ""
    server.serve({**_answer(), **NOTED})
    for flags, before in zip(((), ("--json",)), plain, strict=True):
        assert _pull(to, *flags) == 0
        printed = capsys.readouterr()
        assert (printed.out, printed.err) == (before.out, NOTES)
    # The answer holds no such skill; a revision that was never published; a write that
    # fails.
    server.serve({**_answer(name="none"), **NOTED, "found": False})
    assert _pull(to, skill="team/none") == 1
    refused = "loom skill pull: no such skill or revision; nothing was written\n"
    assert capsys.readouterr().err == NOTES + refused
    server.serve({**_answer(name="wip", revision=2, state="draft"), **NOTED})
    assert _pull(to, skill="team/wip") == 1
    err = capsys.readouterr().err
    assert err.startswith(NOTES + "loom skill pull: ") and err.endswith("nothing was written\n")

    def fail(path: Path, data: bytes) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(skills, "_create", fail)
    assert _pull(to) == 2
    err = capsys.readouterr().err
    assert err.startswith(NOTES + "loom skill pull: ")
    assert err.endswith("the folder was not changed\n")


def test_status_prints_the_notes_of_each_list_once(
    server: _Server, to: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the report is printed without what the lists it was made from say the
    server did not apply or could not read, in text or under `--json`, whose list of
    copies holds neither key; when a line the lists of two namespaces both carry is
    printed twice; or when the notes change the report."""
    first = server.serve(_answer())
    second = server.serve(_answer(namespace="apps", name="runbook"))
    assert _pull(to) == 0
    assert _pull(to, skill="apps/runbook") == 0
    server.listed = {"team": [_row(first)], "apps": [_row(second)]}
    capsys.readouterr()
    status = ["skill", "status", str(to)]
    plain = []
    for flags in ((), ("--json",)):
        assert cli.main([*status, *flags]) == 0
        plain.append(capsys.readouterr())
        assert plain[-1].err == ""
    server.noted = NOTED
    server.calls.clear()
    for flags, before in zip(((), ("--json",)), plain, strict=True):
        assert cli.main([*status, *flags]) == 0
        printed = capsys.readouterr()
        assert (printed.out, printed.err) == (before.out, NOTES)
    assert [sent["namespace"] for _, sent in server.calls] == ["apps", "team"] * 2


def test_pull_refusals(
    server: _Server, to: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a folder with no lock, another skill's lock, locally edited files, a
    link in the target, a draft without `--unreviewed` or an unpublished skill is
    written."""
    server.serve(_answer())
    # The writer works here: each refusal below is of a pull that would land.
    assert _pull(tmp_path) == 0 and (tmp_path / "deploy-notes" / "SKILL.md").is_file()
    folder = to / "deploy-notes"

    def refused(*flags: str, says: str, skill: str = "team/deploy-notes") -> None:
        before = _tree(tmp_path)
        capsys.readouterr()
        assert _pull(to, *flags, skill=skill) == 1, says
        err = capsys.readouterr().err
        assert says in err and "nothing was written" in err, err
        assert _tree(tmp_path) == before, says

    # A folder nobody pulled.
    folder.mkdir()
    (folder / "SKILL.md").write_text("mine")
    refused(says=f"holds no {LOCK_FILE}")
    assert _pull(to, "--force") == 0 and (folder / "SKILL.md").read_text() == FILES[1]["text"]

    # Another skill's folder: another namespace's skill of the same name, another server.
    server.serve(_answer(namespace="other"))
    refused(
        says="holds team/deploy-notes pulled from http://example.invalid",
        skill="other/deploy-notes",
    )
    refused("--server", "http://elsewhere.invalid", says="pulled from http://example.invalid")

    # Edited files: a changed byte, then a file added.
    (folder / "SKILL.md").write_text(FILES[1]["text"] + "edited\n")
    refused(says="its files differ from the ones pulled")
    assert _pull(to, "--force") == 0
    (folder / "notes.md").write_text("added")
    refused(says="its files differ from the ones pulled")
    (folder / "notes.md").unlink()

    # A link where a file goes, and a link where the folder goes: refused with --force too.
    outside = tmp_path / "outside.md"
    outside.write_text("outside the folder")
    (folder / "references" / "steps.md").unlink()
    (folder / "references" / "steps.md").symlink_to(outside)
    refused("--force", says="a link where a file of the skill goes")
    assert outside.read_text() == "outside the folder"
    (to / "linked").mkdir()
    server.serve(_answer(name="alias"))
    (to / "alias").symlink_to(to / "linked", target_is_directory=True)
    refused("--force", says="a link or a file where the skill's folder goes", skill="team/alias")
    assert list((to / "linked").iterdir()) == []

    # A revision that was never published is written only as unreviewed, and says so.
    for state in ("draft", "rejected"):
        server.serve(_answer(name="wip", revision=3, state=state))
        refused(says=f"revision 3 of team/wip is {state}: not reviewed", skill="team/wip")
    assert _pull(to, "--unreviewed", skill="team/wip") == 0
    assert _lock(to / "wip")["revision_state"] == "rejected"
    assert "Not reviewed" in capsys.readouterr().out
    # A revision that was published before holds reviewed bytes.
    server.serve(_answer(name="old", revision=2, state="superseded"))
    assert _pull(to, "--revision", "2", skill="team/old") == 0
    assert (_lock(to / "old")["revision_state"], server.calls[-1][1]["revision"]) == (
        "superseded",
        2,
    )

    # Nothing is published: the refusal prints the form that names a revision.
    unpublished = SkillGetOutput(
        found=True, namespace="team", name="new", kind="team", state="unpublished"
    )
    server.revisions[("team", "new")] = unpublished.model_dump(mode="json")
    refused(says="no revision of team/new is published", skill="team/new")
    assert _pull(to, skill="team/new") == 1
    assert f"loom skill pull team/new --to {to} --revision N" in capsys.readouterr().err
    refused(says="no such skill or revision", skill="team/missing")
    # An answer for another skill than the one asked for.
    server.revisions[("team", "asked")] = _answer(name="answered")
    refused(says="the server answered another skill", skill="team/asked")


def test_the_pull_commands_carry_the_session_options(
    server: _Server, to: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the command a refused pull names, or the `pull` line of a copy that is
    behind, in the text or in `pull` of its `--json` row, leaves out the `--org` and
    `--server` the run was given: copied, it pulls from the server and org of the default
    session."""
    session = ["--org", "acme", "--server", "https://loom.example"]
    tail = " --org acme --server https://loom.example"
    unpublished = SkillGetOutput(
        found=True, namespace="team", name="new", kind="team", state="unpublished"
    )
    server.revisions[("team", "new")] = unpublished.model_dump(mode="json")
    assert _pull(to, *session, skill="team/new") == 1
    line = capsys.readouterr().err.splitlines()[-1].strip()
    assert line == f"loom skill pull team/new --to {to} --revision N{tail}"
    # `N` stands for the number the reader picks.
    by_number = parsed(line.replace("--revision N", "--revision 1"))
    assert (by_number.skill, by_number.to, by_number.revision) == ("team/new", str(to), 1)
    assert (by_number.org, by_number.server) == ("acme", "https://loom.example")

    server.serve(_answer(name="behind"))
    assert _pull(to, *session, skill="team/behind") == 0
    server.listed["team"] = [_row(_answer(FILES[:2], name="behind", revision=2))]
    capsys.readouterr()
    assert cli.main(["skill", "status", str(to), *session]) == 1
    pull = f"loom skill pull team/behind --to {to}{tail}"
    assert f"\n  {pull}\n" in capsys.readouterr().out
    assert session_of(pull) == ("acme", "https://loom.example", None)
    assert cli.main(["skill", "status", str(to), "--json", *session]) == 1
    (report,) = json.loads(capsys.readouterr().out)
    assert report["pull"] == pull


def test_the_pull_command_of_a_status_row_holds_no_credential_of_the_server_address(
    server: _Server, to: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `pull` of a `--json` row, or anything else the status prints, holds
    the `user:password@` of the `--server` the run was given."""
    held = ["--server", "https://ci:s3cret@loom.example"]
    server.serve(_answer(name="behind"))
    assert _pull(to, *held, skill="team/behind") == 0
    server.listed["team"] = [_row(_answer(FILES[:2], name="behind", revision=2))]
    capsys.readouterr()
    pull = f"loom skill pull team/behind --to {to} --server https://loom.example"
    assert cli.main(["skill", "status", str(to), "--json", *held]) == 1
    printed = capsys.readouterr()
    (report,) = json.loads(printed.out)
    assert report["pull"] == pull and "ci:" not in pull and "@" not in pull
    assert "s3cret" not in printed.out + printed.err
    assert cli.main(["skill", "status", str(to), *held]) == 1
    printed = capsys.readouterr()
    assert f"\n  {pull}\n" in printed.out and "s3cret" not in printed.out + printed.err
    # An address the printer cannot show: the field holds the placeholder as one word.
    hidden = argparse.Namespace(server="https://ci:8443/s3cret@loom.example")
    (folder, lock), *_ = cli_skill_pull._locks([str(to)])[0]
    rows = {"team/behind": {"published_revision": 2, "content_sha256": "0" * 64}}
    session = cli_output.session_words(hidden)
    report = cli_skill_pull.copy_report(folder, lock, "https://loom.example", rows, session)
    assert report["pull"] == f"loom skill pull team/behind --to {to} --server '<server-url>'"


BAD_PATHS = [
    "../up.md",
    "references/../../up.md",
    "a\\..\\up.md",
    "C:up.md",
    "references/C:up.md",
    LOCK_FILE,
    ".hidden/x.md",
    "a//b.md",
    "ctl\x1b.md",
    # Two paths one folder cannot hold: equal after case folding, a file where a folder goes.
    "skill.MD",
    "LICENSE/x.md",
]


@pytest.mark.parametrize("path", BAD_PATHS)
def test_pull_checks_before_writing(
    server: _Server, to: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str], path: str
) -> None:
    """Fails when a path that leaves the folder, or that the folder cannot hold, leaves
    any file anywhere. The hash is the one of the files answered, so the path rule alone
    refuses."""
    server.serve(_answer())
    assert _pull(tmp_path) == 0
    before = _tree(tmp_path)
    server.serve(_answer([*FILES, {"path": path, "text": "escaped\n"}]))
    assert _pull(to) == 1
    err = capsys.readouterr().err
    assert "nothing was written" in err and "\x1b" not in err
    assert _tree(tmp_path) == before and list(to.iterdir()) == []


def test_pull_checks_the_answer_before_writing(
    server: _Server, to: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an absolute path, files that do not hash to the revision's
    `content_sha256`, or an answer with no `binding` leaves any file."""
    absolute = tmp_path / "abs.md"
    cases = {
        "the path is absolute": _answer([*FILES, {"path": str(absolute), "text": "x"}]),
        "do not hash to the answer's content_sha256": {**_answer(), "content_sha256": "0" * 64},
        "do not hash to the answer's content_sha256 ": {
            **_answer(),
            "content": FILES[1]["text"] + "\n",
        },
        "the answer has no `binding`": {k: v for k, v in _answer().items() if k != "binding"},
        "the answer has no `binding` ": {
            **_answer(),
            "binding": {"namespace": "", "writable": True},
        },
        "the answer holds no SKILL.md": {**_answer(), "content": ""},
    }
    for says, answer in cases.items():
        server.serve(answer)
        assert _pull(to) == 1, says
        assert says.strip() in capsys.readouterr().err
        assert list(to.iterdir()) == [] and not absolute.exists(), says


def test_a_pull_that_fails_midway_leaves_the_previous_folder(
    server: _Server, to: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an error after the first file leaves a partial folder, a staging
    folder, or anything but the folder that was there."""
    server.serve(_answer())
    assert _pull(to) == 0
    before = _tree(to)
    server.serve(_answer(TOKEN_FILES, revision=2))
    real, created = skills._create, []

    def fail_on_the_second(path: Path, data: bytes) -> None:
        created.append(path)
        if len(created) == 2:
            raise OSError(28, "No space left on device")
        real(path, data)

    monkeypatch.setattr(skills, "_create", fail_on_the_second)
    assert _pull(to) == 2
    assert "the folder was not changed" in capsys.readouterr().err
    assert len(created) == 2 and _tree(to) == before
    # With no folder there before, none is left.
    server.serve(_answer(TOKEN_FILES, name="fresh"))
    created.clear()
    assert _pull(to, skill="team/fresh") == 2
    assert len(created) == 2 and _tree(to) == before

    # The move into place fails: the folder that was moved aside is put back.
    monkeypatch.setattr(skills, "_create", real)
    real_rename = os.rename

    failures, interrupts = [1], [0]

    def fail_into_place(src: Any, dst: Any) -> None:
        if Path(dst) == to / "deploy-notes" and failures[0]:
            failures[0] -= 1
            raise OSError(13, "Permission denied")
        real_rename(src, dst)
        if Path(src) == to / "deploy-notes" and interrupts[0]:
            interrupts[0] -= 1
            raise KeyboardInterrupt

    monkeypatch.setattr(os, "rename", fail_into_place)
    assert _pull(to) == 2
    assert _tree(to) == before
    # An interrupt as the folder is moved aside: it is put back, with nothing beside it.
    interrupts[0] = 1
    with pytest.raises(KeyboardInterrupt):
        _pull(to)
    assert interrupts[0] == 0 and _tree(to) == before
    # Where it cannot be put back either, the one copy of it is not removed.
    failures[0] = 2
    assert _pull(to) == 2
    (staging,) = to.iterdir()
    assert staging.name.startswith(".loom-skill-")
    assert _tree(staging / ".previous") == {
        k.removeprefix("deploy-notes/"): v for k, v in before.items() if "/" in k
    }


def test_pull_replaces_the_token_and_records_it(
    server: _Server, to: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the token survives a pull, when `--raw` changes a byte, or when the lock
    does not record the replacement and the two hashes."""
    answer = server.serve(_answer(TOKEN_FILES, name="notes"))
    assert _pull(to, skill="team/notes") == 0
    out = capsys.readouterr().out
    folder = to / "notes"
    written = {f["path"]: (folder / f["path"]).read_text("utf-8") for f in TOKEN_FILES}
    assert written == {f["path"]: f["text"].replace(NAMESPACE_TOKEN, "team") for f in TOKEN_FILES}
    assert NAMESPACE_TOKEN not in "".join(written.values())
    held = _lock(folder)
    assert held["token_replaced"] is True and held["content_sha256"] == answer["content_sha256"]
    assert held["written_sha256"] == skills.content_sha256(
        [{"path": path, "text": text} for path, text in written.items()]
    )
    assert held["written_sha256"] != held["content_sha256"]
    # The folder's reader is given no notice: the server's line on a caller who may not
    # write to the namespace is printed, with what the copy is.
    assert f"{NAMESPACE_TOKEN} was replaced with team" in out and NOTICE in out
    # A job that reads the JSON is given the same line, beside the path and the lock.
    assert _pull(to, "--json", skill="team/notes") == 0
    assert json.loads(capsys.readouterr().out) == {
        "path": str(folder),
        **_lock(folder),
        "notice": NOTICE,
    }
    # A caller who may write there is told nothing more.
    server.serve(_answer(TOKEN_FILES, name="notes", writable=True))
    assert _pull(to, skill="team/notes") == 0
    assert NOTICE not in capsys.readouterr().out
    assert _pull(to, "--json", skill="team/notes") == 0
    assert json.loads(capsys.readouterr().out)["notice"] == ""

    raw = tmp_path / "raw"
    raw.mkdir()
    assert _pull(raw, "--raw", skill="team/notes") == 0
    for f in TOKEN_FILES:
        assert (raw / "notes" / f["path"]).read_bytes() == f["text"].encode("utf-8")
    held = _lock(raw / "notes")
    assert held["token_replaced"] is False
    assert held["written_sha256"] == held["content_sha256"] == answer["content_sha256"]
    # A text without the token is the stored text either way.
    server.serve(_answer())
    assert _pull(to) == 0 and _lock(to / "deploy-notes")["token_replaced"] is False


def test_replaced_copy_is_not_saved(
    server: _Server, to: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `save`, `check` or `diff` makes a request for a folder whose lock
    records the replacement, or when the lock file of any pulled folder is sent."""
    server.serve(_answer(TOKEN_FILES, name="notes"))
    assert _pull(to, skill="team/notes") == 0
    folder = str(to / "notes")
    made = server.requests
    for argv in (
        ["check", folder],
        ["save", folder, "--namespace", "team"],
        ["save", folder, "--namespace", "team", "--apply"],
        ["diff", "team/notes", folder],
    ):
        capsys.readouterr()
        assert cli.main(["skill", *argv]) == 2, argv
        err = capsys.readouterr().err
        assert "the namespace token replaced" in err and "loom skill pull --raw" in err, err
    assert server.requests == made
    # A lock this build cannot read does not say whether the token was replaced.
    (to / "notes" / LOCK_FILE).write_text(json.dumps({**_lock(to / "notes"), "format": 9}))
    assert cli.main(["skill", "check", folder]) == 2 and server.requests == made

    # The copy written with --raw is checked and saved, and its lock stays here.
    raw = tmp_path / "raw"
    raw.mkdir()
    assert _pull(raw, "--raw", skill="team/notes") == 0
    capsys.readouterr()
    assert cli.main(["skill", "check", str(raw / "notes")]) == 0
    assert f"left out   {LOCK_FILE}" in capsys.readouterr().out
    assert cli.main(["skill", "save", str(raw / "notes"), "--namespace", "team", "--apply"]) == 0
    for op, sent in server.calls[-2:]:
        assert op in ("skill.check", "skill.save") and sent["files"] == TOKEN_FILES
        assert LOCK_FILE not in json.dumps(sent) and BEARER not in json.dumps(sent)


# ---------------------------------------------------------------- status


def test_status(
    server: _Server, to: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a behind, edited or no-longer-served copy reads "current", when a lock
    of another server causes a request, when `skill.get` is called, or when the exit
    code is 0 with a copy behind."""
    names = ("current", "behind", "edited", "archived", "wip")
    answers = {n: server.serve(_answer(name=n)) for n in names[:4]}
    answers["wip"] = server.serve(_answer(name="wip", revision=2, state="draft"))
    answers["revoked"] = server.serve(_answer(namespace="gone", name="revoked"))
    for name in names[:4]:
        assert _pull(to, skill=f"team/{name}") == 0
    assert _pull(to, "--unreviewed", skill="team/wip") == 0
    assert _pull(to, skill="gone/revoked") == 0
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    assert _pull(elsewhere, "--server", "http://other.invalid", skill="team/current") == 0
    (to / "edited" / "SKILL.md").write_text("changed here")
    (to / "not-pulled").mkdir()

    # What the server lists now: `behind` moved on, `archived` is gone, `gone` is refused.
    newer = _answer(FILES[:2], name="behind", revision=2)
    server.listed["team"] = [
        _row(answers["current"]),
        _row(newer),
        _row(answers["edited"]),
        _row(_answer(name="wip")),
    ]
    server.refused = {"gone"}
    server.calls.clear()
    capsys.readouterr()
    assert cli.main(["skill", "status", str(to), str(elsewhere), "--json"]) == 1
    printed = json.loads(capsys.readouterr().out)
    other = printed.pop()
    reports = {Path(r["path"]).name: r for r in printed}
    assert {n: (r["files"], r["served"]) for n, r in reports.items()} == {
        "archived": ("unchanged", "no longer served"),
        "behind": ("unchanged", "behind"),
        "current": ("unchanged", "current"),
        "edited": ("edited locally", "current"),
        "revoked": ("unchanged", "no longer served"),
        "wip": ("unchanged", "behind"),
    }
    assert (other["path"], other["served"]) == (
        str(elsewhere / "current"),
        "pulled from another server",
    )
    assert (other["server"], other["files"]) == ("http://other.invalid", "unchanged")
    assert reports["behind"]["pull"] == f"loom skill pull team/behind --to {to}"
    assert (reports["wip"]["reviewed"], reports["behind"]["reviewed"]) == (False, True)
    assert [r["pull"] for n, r in reports.items() if n not in ("behind", "wip")] == [""] * 4
    # One page of each namespace's published skills, and no skill's text.
    assert [(op, sent["namespace"]) for op, sent in server.calls] == [
        ("skill.list", "gone"),
        ("skill.list", "team"),
    ]
    for _, sent in server.calls:
        assert (sent["namespace_scope"], sent["state"], sent["limit"]) == ("this", "published", 200)

    assert cli.main(["skill", "status", str(to), str(elsewhere)]) == 1
    out = capsys.readouterr().out
    assert (
        f"{to / 'behind'}  team/behind revision 1  unchanged, behind: revision 2 is published"
        in out
    )
    assert f"\n  loom skill pull team/behind --to {to}\n" in out
    assert (
        f"{to / 'wip'}  team/wip revision 2  unchanged, behind: revision 1 is published, not reviewed"
        in out
    )
    assert (
        "team/current revision 1  unchanged, pulled from another server (http://other.invalid)"
        in out
    )
    assert "7 pulled skills, 1 current and unchanged" in out
    assert {op for op, _ in server.calls} == {"skill.list"}

    # A copy of another server alone: nothing is asked of this one.
    made = server.requests
    assert cli.main(["skill", "status", str(elsewhere)]) == 1
    assert server.requests == made

    # Every copy current and unchanged exits 0.
    only = tmp_path / "only"
    only.mkdir()
    assert _pull(only, skill="team/current") == 0
    capsys.readouterr()
    assert cli.main(["skill", "status", str(only)]) == 0
    assert (
        "team/current revision 1  unchanged, current\n1 pulled skills, 1 current"
        in capsys.readouterr().out
    )
    # The draft was published since: its bytes are the reviewed ones.
    server.listed["team"] = [_row(answers["wip"])]
    (only / "current").rename(tmp_path / "moved")
    assert _pull(only, "--unreviewed", skill="team/wip") == 0
    assert cli.main(["skill", "status", str(only)]) == 0
    assert "not reviewed" not in capsys.readouterr().out


def test_status_without_a_session_names_the_sign_in_for_its_profile(
    server: _Server, to: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `loom login` named to a run whose `--profile` holds no session
    leaves the profile out (copied, it stores the session under the default profile), or
    carries the run's `--org`, which `loom login` reads as the cell to sign in at."""
    assert cli.main(["skill", "status", str(to), "--org", "acme", "--profile", "work"]) == 2
    out, err = capsys.readouterr()
    assert out == "" and server.requests == 0
    assert err == "loom skill status: not signed in; run `loom login --profile work`\n"
    login = err.split("`")[1]
    assert session_of(login) == (None, None, "work") and parsed(login).cmd == "login"


def test_status_exits_2_on_an_error(
    server: _Server,
    to: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when a lock that cannot be read, a folder that is not there or cannot be
    listed, or a request that failed exits as a finding would."""
    answer = server.serve(_answer())
    assert _pull(to) == 0
    server.listed["team"] = [_row(answer)]
    assert cli.main(["skill", "status", str(to), str(tmp_path / "missing")]) == 2
    assert "missing: not a folder" in capsys.readouterr().err
    (to / "newer").mkdir()
    (to / "newer" / LOCK_FILE).write_text(json.dumps({**_lock(to / "deploy-notes"), "format": 2}))
    assert cli.main(["skill", "status", str(to)]) == 2
    printed = capsys.readouterr()
    assert "lock format 2; this command reads format 1" in printed.err
    # The copies that were read are still reported.
    assert "team/deploy-notes revision 1  unchanged, current" in printed.out
    (to / "newer" / LOCK_FILE).unlink()

    # A folder that cannot be listed is an error too, and the others are still reported.
    closed = tmp_path / "closed"
    closed.mkdir()
    listed = Path.iterdir

    def refuse_closed(self: Path) -> Any:
        if self == closed:
            raise PermissionError(13, "Permission denied", str(self))
        return listed(self)

    with monkeypatch.context() as patched:
        patched.setattr(Path, "iterdir", refuse_closed)
        assert cli.main(["skill", "status", str(closed), str(to)]) == 2
    printed = capsys.readouterr()
    assert f"loom skill status: [Errno 13] Permission denied: '{closed}'" in printed.err
    assert "team/deploy-notes revision 1  unchanged, current" in printed.out

    server.expired = True
    assert cli.main(["skill", "status", str(to)]) == 2
    printed = capsys.readouterr()
    assert "loom skill status: [AUTH_INVALID]" in printed.err and printed.out == ""


def test_the_states_of_a_copy() -> None:
    lock = Lock("http://example.invalid", "team", "x", 2, "a" * 64, "a" * 64, False, "published")
    row = {"published_revision": 2, "content_sha256": "a" * 64}
    assert skills.served_state(lock, row) == skills.CURRENT
    assert skills.served_state(lock, {**row, "published_revision": 3}) == skills.BEHIND
    # The same number over other files is not this copy.
    assert skills.served_state(lock, {**row, "content_sha256": "b" * 64}) == skills.BEHIND
    assert skills.served_state(lock, None) == skills.NOT_SERVED
    assert skills.served_state(lock, {**row, "published_revision": 0}) == skills.NOT_SERVED


def test_the_actions_are_listed_and_their_help_sends_nothing(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for argv, said in (
        (["skill", "--help"], "loom skill pull team/deploy-notes --to skills"),
        (["skill", "pull", "--help"], "marks none executable"),
        (["skill", "status", "--help"], "no skill's text"),
    ):
        with pytest.raises(SystemExit) as asked:
            cli.main(argv)
        assert asked.value.code == 0
        assert said in " ".join(capsys.readouterr().out.split())
    assert cli.main(["skill", "pull", "deploy-notes", "--to", "x"]) == 2
    assert cli.main(["skill", "pull", "team/deploy-notes", "--to", "x", "--revision", "0"]) == 2
    # A pull with nowhere to write asks for nothing: it is not a fetch of the skill.
    server.serve(_answer())
    missing = str(tmp_path / "missing")
    assert cli.main(["skill", "pull", "team/deploy-notes", "--to", missing]) == 2
    assert f"{missing}: not a folder" in capsys.readouterr().err
    assert server.requests == 0
