"""`loom docs stale` over a scripted server: the header from the check states as served
with the local trunk's lead and the refresh hint for writers, the counts by trust class,
each mark's block (a page built from other documents included), the confirm line that a
shell splits back into the words it was built from and that confirms its own row from
anywhere, who is offered it, the markers a checkout of the repository adds, the saved
listing, and exit 2 for an unknown repository and for a server that cannot list."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import stat
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import httpx
import pytest
from loom import _checkout, cli
from loom._checkout import CheckoutCopies, cited_name
from loom._section_split import body_sha256
from loom.cli_docs import CLI_TEXT
from loom.cli_docs_marks import gone_names, section_ordinal

from server.code.app.repos import repo_slug
from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.docs_cli import (
    BASE_URL,
    NoRepository,
    ScriptedServer,
    Wire,
    checkout,
    docs,
    holds_user_info,
    token,
    wiring,
)

COMMIT = "a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0"
NOTE = '"<why it still holds>"'


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Wire:
    return wiring(monkeypatch, tmp_path)


def mark(
    section: str = "Token validation",
    *,
    trust: str = "possibly_stale",
    commit: str = COMMIT,
    author: str = "dana",
    note: str = "validate() changed in a1b2c3d4e5f6; fix the file and commit",
    mark_id: str = "m1",
    changed_at: str = "2026-12-01T10:00:00Z",
    **more: Any,
) -> dict[str, Any]:
    return {
        "mark_id": mark_id,
        "cause": "code",
        "section": section,
        "section_path": [section] if section else [],
        "state": "changed",
        "change_readable": True,
        "latest_commit": commit,
        "latest_commit_author": author,
        "changed_at": changed_at,
        "parts": [{"key": "k", "state": "changed", "change_kind": "signature", "closed": None}],
        "note": note,
        "trust": trust,
        "cannot_check_note": "",
        **more,
    }


def source_mark(
    *parts: dict[str, Any], trust: str = "possibly_stale", mark_id: str = "s1"
) -> dict[str, Any]:
    """A page's built-from mark: document level, no commit, one part per changed source."""
    return {
        "mark_id": mark_id,
        "cause": "source",
        "section": "",
        "section_path": [],
        "state": parts[0]["state"],
        "change_readable": all(p["source"]["readable"] or p["state"] == "gone" for p in parts),
        "latest_commit": "",
        "latest_commit_author": "",
        "changed_at": "2026-12-01T10:00:00Z",
        "parts": list(parts),
        "note": "built from a source that changed: check it before relying on this page",
        "trust": trust,
        "cannot_check_note": "",
    }


def source_part(
    state: str, namespace: str = "", uri: str = "", revision_now: int = 0, *, readable: bool = True
) -> dict[str, Any]:
    """An open part naming one source; a source no longer available names none."""
    shown = readable and state != "gone"
    source = {
        "readable": shown,
        "state": state,
        "namespace": namespace if shown else "",
        "source_uri": uri if shown else "",
        "title": "",
        "revision": 3 if shown else 0,
        "revision_now": revision_now if shown else 0,
    }
    return {
        "key": f"e:{uri}",
        "kind": "derived_from",
        "state": state,
        "closed": None,
        "source": source,
    }


def repo_doc(path: str, *marks: dict[str, Any]) -> dict[str, Any]:
    owner = {"kind": "repository", "repo": "r1", "repo_name": "widgets", "repo_path": path}
    return {
        "namespace": "widgets",
        "source_uri": f"repo-doc:r1:{path}",
        "text_owner": owner,
        "marks": list(marks),
    }


def doc(uri: str, *marks: dict[str, Any], namespace: str = "team") -> dict[str, Any]:
    return {
        "namespace": namespace,
        "source_uri": uri,
        "text_owner": {"kind": "loom"},
        "marks": list(marks),
    }


def check(note: str = "Loom has checked widgets up to a1b2c3d4e5f6", **more: Any) -> dict[str, Any]:
    return {
        "repo": "r1",
        "state": "checked",
        "reason": "",
        "name": "acme/widgets",
        "code_namespace": "widgets",
        "checked_commit": COMMIT,
        "documents_off": False,
        "note": note,
        **more,
    }


def page(*rows: dict[str, Any], checked: list[dict[str, Any]] | None = None, **more: Any) -> dict:
    return {"rows": list(rows), "checked": checked or [], "next_cursor": None, **more}


def trunk_row(my_role: str = "writer") -> dict[str, Any]:
    return {
        "org": "acme",
        "namespace": "widgets",
        "primary_namespace": "widgets",
        "repo": "acme/widgets",
        "repo_key": "github.com/acme/widgets",
        "readable": True,
        "my_role": my_role,
        "documents": {"enabled": True, "paths": ["**/*.md"], "repo_id": "r1"},
    }


def _act_lines(out: str) -> list[str]:
    return [ln.strip() for ln in out.splitlines() if ln.strip().startswith("loom docs confirm")]


def test_rows_print_note_author_and_confirm_line(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(
        ScriptedServer(
            knowledge_list=[page(repo_doc("docs/specs/auth.md", mark()), checked=[check()])],
            code_repos=[{"repos": [trunk_row("viewer")]}],
        )
    )
    code, out, err = docs(capsys, "stale", "--repo", "widgets")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "Loom has checked widgets up to a1b2c3d4e5f6",
        "1 possibly stale sections",
        "1. docs/specs/auth.md › Token validation",
        "   validate() changed in a1b2c3d4e5f6; fix the file and commit",
        "   by dana",
        "   confirming this needs writer on widgets; ask a writer of it, or an admin of it to "
        "grant you writer",
    ]
    assert server.sent("knowledge.list") == [
        {
            "org": "acme",
            "namespace": "local",
            "agent": "loom-cli",
            "user_id": "-",
            "session_id": "-",
            "run_id": "-",
            "stale": True,
            "order": "stale_since",
            "limit": 100,
            "repo": "widgets",
        }
    ]


def test_each_printed_confirm_line_runs_against_its_row(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Each line is split by a shell as printed; its words are the argv it was built from,
    and run from a checkout of another repository holding a file at the same path, under
    a token whose first namespace is not the row's, they confirm the listed row: a code
    mark with the commit listed, a built-from mark with each source at the revision
    listed (wherever the source lives, deleted or holding `@`) and its id when a source is
    no longer available."""
    rows = [
        repo_doc("docs/specs/auth.md", mark("`verifyToken`")),
        doc("guides/set up.md", mark("Paths under $HOME"), namespace="team-b"),
        doc("faq.md", mark('The "fast" path'), mark("Don't retry", mark_id="m2")),
        doc("notes.md", mark(""), mark("--dry-run", mark_id="m3")),
        doc("pages/revised.md", source_mark(source_part("revised", "team", "kb/refunds.md", 4))),
        doc("pages/other.md", source_mark(source_part("revised", "support", "kb/ship it.md", 2))),
        doc("pages/deleted.md", source_mark(source_part("deleted", "team", "kb/old.md", 7))),
        doc("pages/gone.md", source_mark(source_part("gone"), mark_id="s4")),
        doc(
            "pages/mixed.md",
            source_mark(
                source_part("revised", "team", "kb/a@b.md", 5), source_part("gone"), mark_id="s5"
            ),
        ),
    ]
    wired(ScriptedServer(knowledge_list=[page(*rows)]))
    code, out, _ = docs(capsys, "stale", "--namespace", "team")
    assert code == 0
    note = ["--org", "acme", "--note", "<why it still holds>"]
    seen = ["--seen", COMMIT[:12], *note]
    expected = [
        ["docs/specs/auth.md", "--repo", "widgets", "--section", "`verifyToken`", *seen],
        ["knowledge:team-b/guides/set up.md", "--section", "Paths under $HOME", *seen],
        ["knowledge:team/faq.md", "--section", 'The "fast" path', *seen],
        ["knowledge:team/faq.md", "--section", "Don't retry", *seen],
        ["knowledge:team/notes.md", "--document", *seen],
        ["knowledge:team/notes.md", "--section=--dry-run", *seen],
        [
            "knowledge:team/pages/revised.md",
            "--document",
            "--seen-revision",
            "knowledge:team/kb/refunds.md@4",
            *note,
        ],
        [
            "knowledge:team/pages/other.md",
            "--document",
            "--seen-revision",
            "knowledge:support/kb/ship it.md@2",
            *note,
        ],
        [
            "knowledge:team/pages/deleted.md",
            "--document",
            "--seen-revision",
            "knowledge:team/kb/old.md@7:deleted",
            *note,
        ],
        ["knowledge:team/pages/gone.md", "--document", "--mark", "s4", *note],
        [
            "knowledge:team/pages/mixed.md",
            "--document",
            "--seen-revision",
            "knowledge:team/kb/a@b.md@5",
            "--mark",
            "s5",
            *note,
        ],
    ]
    printed = _act_lines(out)
    assert [_shell_words(ln) for ln in printed] == [
        ["loom", "docs", "confirm", *w] for w in expected
    ]

    elsewhere = tmp_path / "other"
    checkout(elsewhere, "https://github.com/other/repo.git", {"docs/specs/auth.md": "# Other\n"})
    monkeypatch.chdir(elsewhere)
    monkeypatch.setenv("LOOM_API_KEY", token("scratch"))

    def code(section: str) -> list[dict[str, Any]]:
        return [{"section": section, "seen_commit": COMMIT[:12]}]

    def source(namespace: str, uri: str, revision: int, deleted: bool = False) -> dict[str, Any]:
        seen = {"namespace": namespace, "source_uri": uri, "revision": revision}
        return {"section": "", "seen_source": seen | {"deleted": deleted}}

    targets = [
        ("widgets", "repo-doc:r1:docs/specs/auth.md", code("`verifyToken`")),
        ("team-b", "guides/set up.md", code("Paths under $HOME")),
        ("team", "faq.md", code('The "fast" path')),
        ("team", "faq.md", code("Don't retry")),
        ("team", "notes.md", code("")),
        ("team", "notes.md", code("--dry-run")),
        ("team", "pages/revised.md", [source("team", "kb/refunds.md", 4)]),
        ("team", "pages/other.md", [source("support", "kb/ship it.md", 2)]),
        ("team", "pages/deleted.md", [source("team", "kb/old.md", 7, deleted=True)]),
        ("team", "pages/gone.md", [{"section": "", "mark_id": "s4"}]),
        (
            "team",
            "pages/mixed.md",
            [source("team", "kb/a@b.md", 5), {"section": "", "mark_id": "s5"}],
        ),
    ]
    for words, (namespace, uri, confirm) in zip(expected, targets, strict=True):
        server = wired(
            ScriptedServer(
                code_repos=[{"repos": [trunk_row()]}],
                knowledge_get=[{"found": True, "revision": 4, "text_owner": {"kind": "loom"}}],
                knowledge_update_metadata=[_cleared(confirm[0]["section"])],
            )
        )
        assert docs(capsys, "confirm", *words)[0] == 0, words
        (body,) = server.sent("knowledge.update_metadata")
        assert (body["namespace"], body["source_uri"]) == (namespace, uri)
        assert body["confirm"] == confirm
        assert body["expected_revision"] == 4


def test_a_confirm_line_carries_the_session_options(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the confirm command of a code mark or of a built-from mark leaves out
    the `--org` and `--server` the list was read with: copied, it confirms a section on
    the server and org of the default session. Fails too when the options follow the
    note the reader fills in, when the line is not a command the parser takes, or when
    a list read with neither option prints one."""
    rows = [
        doc("faq.md", mark("Don't retry")),
        doc("pages/revised.md", source_mark(source_part("revised", "team", "kb/refunds.md", 4))),
    ]
    wired(ScriptedServer(knowledge_list=[page(*rows)]))
    code, out, _ = docs(capsys, "stale", "--namespace", "team", "--server", BASE_URL)
    assert code == 0
    by_code, by_source = _act_lines(out)
    for line in (by_code, by_source):
        assert line.endswith(f" --org acme --server {BASE_URL} --note {NOTE}")
        assert session_of(line) == ("acme", BASE_URL, None)
    confirm = parsed(by_code)
    assert (confirm.section, confirm.note) == ("Don't retry", "<why it still holds>")
    assert parsed(by_source).seen_revision == ["knowledge:team/kb/refunds.md@4"]
    # A run given no session option: the note follows the last word of the command.
    wired(ScriptedServer(knowledge_list=[page(*rows)]))
    assert cli.main(["docs", "stale", "--namespace", "team"]) == 0
    by_code, by_source = _act_lines(capsys.readouterr().out)
    assert by_code.endswith(f" --seen {COMMIT[:12]} --note {NOTE}")
    assert by_source.endswith(f" --seen-revision knowledge:team/kb/refunds.md@4 --note {NOTE}")


def _shell_words(command: str) -> list[str]:
    """The words a POSIX shell splits `command` into."""
    if shutil.which("bash") is None:
        return shlex.split(command)
    done = subprocess.run(
        ["bash", "-c", f"printf '%s\\0' {command}"], check=True, capture_output=True, text=True
    )
    return done.stdout.split("\0")[:-1]


def _cleared(section: str) -> dict[str, Any]:
    ref = {"mark_id": "m", "section": section, "cause": "code", "parts": []}
    result = {"index": 0, "section": section, "mark_id": "m", "result": "cleared"}
    return {"outcome": "updated", "marks_cleared": [ref], "confirm_results": [result]}


DECISION = "decision:3f9a0c2e7b1d4a55"


def decision_mark(*parts: dict[str, Any]) -> dict[str, Any]:
    """A document's decision mark as a server serving decision text lists it: document
    level, no commit, one part per changed decision."""
    return {
        "mark_id": "d1",
        "cause": "decision",
        "section": "",
        "section_path": [],
        "state": "deleted",
        "change_readable": all(p["decision"]["readable"] for p in parts),
        "latest_commit": "",
        "latest_commit_author": "",
        "changed_at": "2026-12-14T09:00:00Z",
        "parts": list(parts),
        "note": "Decision superseded: this document rests on a decision that was superseded",
        "trust": "possibly_stale",
        "cannot_check_note": "",
    }


def decision_part(namespace: str, key: str, version_now: int) -> dict[str, Any]:
    decision = {"readable": True, "namespace": namespace, "key": key, "version_now": version_now}
    return {
        "key": f"{namespace}/{key}",
        "kind": "decision",
        "state": "deleted",
        "closed": None,
        "change_readable": True,
        "decision": decision,
    }


def test_confirm_line_for_a_decision_mark_runs_as_printed(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the printed line is not the PRD's, or when run as printed it does not
    send the part's decision at the version listed."""
    rows = [doc("specs/upload.md", decision_mark(decision_part("code-shop", DECISION, 4)))]
    wired(ScriptedServer(knowledge_list=[page(*rows)]))
    assert cli.main(["docs", "stale", "--namespace", "team-arch", "--cause", "decision"]) == 0
    out = capsys.readouterr().out
    (printed,) = [ln.strip() for ln in out.splitlines() if ln.strip().startswith("confirm: ")]
    assert printed == (
        "confirm: loom docs confirm knowledge:team/specs/upload.md --document --seen-decision "
        f"code-shop/{DECISION}@4 --note '…'"
    )
    words = _shell_words(printed.removeprefix("confirm: "))
    server = wired(
        ScriptedServer(
            knowledge_get=[{"found": True, "revision": 2, "text_owner": {"kind": "loom"}}],
            knowledge_update_metadata=[_cleared("")],
        )
    )
    assert docs(capsys, "confirm", *words[3:])[0] == 0
    (body,) = server.sent("knowledge.update_metadata")
    seen = {"namespace": "code-shop", "key": DECISION, "version": 4}
    assert body["confirm"] == [{"section": "", "seen_decision": seen}]


def test_stale_cause_decision_prints_the_namespace_hint(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A decision mark lists under the namespace of the document resting on the decision:
    a checkout's repository listing none says where to look."""
    checkout(tmp_path / "shop", "git@github.com:acme/shop.git", {"a": "1"})
    monkeypatch.chdir(tmp_path / "shop")
    shop = trunk_row() | {
        "namespace": "shop",
        "primary_namespace": "shop",
        "repo": "acme/shop",
        "repo_key": "github.com/acme/shop",
    }
    server = wired(ScriptedServer(code_repos=[{"repos": [shop]}], knowledge_list=[page()]))
    assert docs(capsys, "stale", "--cause", "decision") == (
        0,
        "No decision marks on acme/shop's documents; for documents in another namespace: loom "
        "docs stale --namespace <namespace> --cause decision.\n",
        "",
    )
    assert server.sent("knowledge.list")[0]["cause"] == "decision"
    wired(ScriptedServer(knowledge_list=[page()]))
    assert docs(capsys, "stale", "--namespace", "team", "--cause", "decision") == (0, "", "")


def test_viewer_gets_needs_writer_line(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A viewer row of namespace.list_mine replaces the confirm line; a claim-only row, no
    row and a failed read leave the role unknown and keep it; so does an admin claim."""
    rows = [
        doc("a.md", mark()),
        doc("b.md", mark(), namespace="jwt-ns"),
        doc("c.md", mark(), namespace="new"),
    ]
    mine = {
        "rows": [
            {"namespace": "team", "role": "viewer", "status": "active"},
            {"namespace": "jwt-ns", "role": "jwt", "status": "active"},
            {"namespace": "new", "role": "writer", "status": "pending"},
        ]
    }
    wired(ScriptedServer(knowledge_list=[page(*rows)], namespace_list_mine=[mine]))
    out = docs(capsys, "stale", "--namespace", "team")[1]
    assert "confirming this needs writer on team;" in out
    assert [ln.split()[3] for ln in _act_lines(out)] == [
        "knowledge:jwt-ns/b.md",
        "knowledge:new/c.md",
    ]

    wired(ScriptedServer(knowledge_list=[page(*rows)], namespace_list_mine=[(500, {})]))
    assert len(_act_lines(docs(capsys, "stale", "--namespace", "team")[1])) == 3

    monkeypatch.setenv("LOOM_API_KEY", token("team", roles=("org_admin",)))
    wired(ScriptedServer(knowledge_list=[page(*rows)], namespace_list_mine=[mine]))
    assert len(_act_lines(docs(capsys, "stale", "--namespace", "team")[1])) == 3


def test_unknown_repo_exits_2(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    unknown = check(
        "nope: not checked: unknown to this server, or you cannot read it",
        repo="nope",
        state="not_checked",
        reason="unknown",
        name="",
        code_namespace="",
    )
    wired(ScriptedServer(knowledge_list=[page(checked=[unknown])]))
    assert docs(capsys, "stale", "--repo", "nope") == (
        2,
        "nope: not checked: unknown to this server, or you cannot read it\n",
        "",
    )


def test_refresh_hint_only_for_writers(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    for role, hinted in (("writer", True), ("admin", True), ("viewer", False), ("", False)):
        wired(
            ScriptedServer(
                knowledge_list=[page(checked=[check()])], code_repos=[{"repos": [trunk_row(role)]}]
            )
        )
        first = docs(capsys, "stale", "--repo", "widgets")[1].splitlines()[0]
        assert first.endswith(" (--refresh checks now)") is hinted, role


def test_refused_refresh_still_lists(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    refused = {"detail": {"code": "AUTH_INSUFFICIENT", "message": "needs writer on widgets"}}
    server = wired(
        ScriptedServer(
            code_repos=[{"repos": [trunk_row("viewer")]}],
            code_refresh=[(403, refused)],
            knowledge_list=[page(repo_doc("docs/a.md", mark()), checked=[check()])],
        )
    )
    code, out, err = docs(capsys, "stale", "--repo", "widgets", "--refresh")
    assert code == 0
    assert err == (
        "loom docs stale: could not refresh widgets (needs writer on widgets); listing what "
        "Loom last checked\n"
    )
    assert "1. docs/a.md › Token validation" in out
    (refresh,) = server.sent("code.refresh")
    assert (refresh["namespace"], refresh["wait"]) == ("widgets", True)


def test_unreadable_mark_prints_cannot_check_note(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    unread = mark(
        commit="",
        author="",
        change_readable=False,
        note="The code this section names changed",
        cannot_check_note="Only someone who can read billing can check this; ask a steward who can",
    )
    wired(ScriptedServer(knowledge_list=[page(doc("a.md", unread))]))
    out = docs(capsys, "stale", "--namespace", "team")[1]
    assert out.splitlines()[1:] == [
        "1. [a.md] Token validation",
        "   The code this section names changed",
        "   Only someone who can read billing can check this; ask a steward who can",
    ]


def test_counts_by_trust_class(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    marks = [
        mark("A", trust="possibly_stale"),
        mark("B", trust="code_moved", mark_id="m2"),
        mark("C", trust="code_moved", mark_id="m3"),
        mark("D", trust="back", mark_id="m4"),
    ]
    wired(ScriptedServer(knowledge_list=[page(doc("a.md", *marks))]))
    out = docs(capsys, "stale", "--namespace", "team")[1].splitlines()
    assert out[0] == "1 possibly stale sections · 2 code moved · 1 back to anchored text"
    assert out[1] == "1. [a.md] A"
    assert "3. [a.md] C [code moved]" in out and "4. [a.md] D [code back to anchored text]" in out
    wired(ScriptedServer(knowledge_list=[page(doc("a.md", mark(trust="code_changed_body")))]))
    out = docs(capsys, "stale", "--namespace", "team")[1].splitlines()
    assert out[:2] == ["1 code changed (body)", "1. [a.md] Token validation [code changed (body)]"]


def test_a_possibly_stale_row_is_never_labelled(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every row is possibly stale unless labelled, also once the catalogue words that
    class for another command."""
    monkeypatch.setitem(CLI_TEXT, "cli.label.possibly_stale", "[possibly stale]")
    wired(ScriptedServer(knowledge_list=[page(doc("a.md", mark()))]))
    assert docs(capsys, "stale", "--namespace", "team")[1].splitlines()[1] == (
        "1. [a.md] Token validation"
    )


def test_source_rows_render(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    """A built-from mark is the page's document level, labelled when its sources are back
    to the revisions it was built from, with no author; a reader who cannot read one of
    its sources is told who can check it in place of a confirm line."""
    back = source_mark(source_part("returned", "team", "kb/a.md", 3), trust="back")
    unread = source_mark(source_part("revised", readable=False), mark_id="s2")
    unread["cannot_check_note"] = "Only someone who can read that source can check this"
    wired(ScriptedServer(knowledge_list=[page(doc("faq.md", back), doc("hub.md", unread))]))
    out = docs(capsys, "stale", "--namespace", "team")[1].splitlines()
    assert out == [
        "1 possibly stale sections · 1 back to anchored text",
        "1. [faq.md] (whole document) [source back to the revision it was built from]",
        "   built from a source that changed: check it before relying on this page",
        "   loom docs confirm knowledge:team/faq.md --document --seen-revision "
        f"knowledge:team/kb/a.md@3 --org acme --note {NOTE}",
        "2. [hub.md] (whole document)",
        "   built from a source that changed: check it before relying on this page",
        "   Only someone who can read that source can check this",
    ]


def test_default_repo_is_the_checkouts_origin(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The checkout's origin names the repository listed; the header adds how far the
    local trunk is past the commit checked."""
    commits = checkout(
        tmp_path / "widgets", "git@github.com:acme/widgets.git", {"a": "1", "b": "2", "c": "3"}
    )
    monkeypatch.chdir(tmp_path / "widgets")
    server = wired(
        ScriptedServer(
            code_repos=[{"repos": [trunk_row("viewer")]}],
            knowledge_list=[page(checked=[check(checked_commit=commits[0])])],
        )
    )
    code, out, _ = docs(capsys, "stale")
    assert code == 0
    assert out == "Loom has checked widgets up to a1b2c3d4e5f6, your main is 2 commits ahead\n"
    assert server.sent("code.repos")[0]["repo"] == "git@github.com:acme/widgets.git"
    assert server.sent("knowledge.list")[0]["repo"] == "widgets"

    # A checked commit that is not one is never handed to git, which could read it as an
    # option (`--output` writes a file).
    written = tmp_path / "written"
    wired(
        ScriptedServer(
            code_repos=[{"repos": [trunk_row("viewer")]}],
            knowledge_list=[page(checked=[check(checked_commit=f"--output={written}")])],
        )
    )
    assert docs(capsys, "stale")[1] == "Loom has checked widgets up to a1b2c3d4e5f6\n"
    assert not written.exists()

    # A checkout of a repository this server does not index lists the namespace.
    server = wired(ScriptedServer(code_repos=[{"repos": []}], knowledge_list=[page()]))
    assert docs(capsys, "stale") == (0, "", "")
    assert "repo" not in server.sent("knowledge.list")[0]


def test_the_checkouts_repository_is_asked_for_without_its_origins_user_info(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when the `repo` sent to `code.repos` holds the user info of the origin's
    URL, or when the repository that URL names is not the one listed."""
    origin = "https://ci:made-up@github.com/acme/widgets.git"
    checkout(tmp_path / "widgets", origin, {"a": "1"})
    monkeypatch.chdir(tmp_path / "widgets")
    server = wired(
        ScriptedServer(code_repos=[{"repos": [trunk_row("viewer")]}], knowledge_list=[page()])
    )
    code, out, err = docs(capsys, "stale")
    assert code == 0
    assert [b["repo"] for b in server.sent("code.repos")] == ["https://github.com/acme/widgets.git"]
    assert [b["repo"] for b in server.sent("knowledge.list")] == ["widgets"]
    assert not holds_user_info(server, out, err)


class ByOwnerName(NoRepository):
    """A server that indexes one repository, whose remote has a path of one part and so
    no repository id: `code.repos` lists its trunk row for a `repo` the server reduces to
    the repository's owner/name, `git.example/api`, and for no other. Any other op answers
    as `NoRepository` does."""

    def __call__(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        named = repo_slug(body.get("repo") or "") == "git.example/api"
        if request.url.path != "/v1/code.repos" or not named:
            return super().__call__(request)
        self.bodies.setdefault("code.repos", []).append(body)
        row = {
            **trunk_row("viewer"),
            "namespace": "api",
            "primary_namespace": "api",
            "repo": "git.example/api",
            "repo_key": "git.example/api",
            "documents": {"enabled": True, "paths": ["**/*.md"], "repo_id": ""},
        }
        return httpx.Response(200, json={"repos": [row]})


def test_an_origin_with_a_login_lists_what_the_same_url_without_it_lists(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when `loom docs stale` in a checkout whose origin is an `ssh://` URL with a
    login and a path of one part sends another request, or ends with another exit code or
    text, than in a checkout whose origin is that URL without the login."""
    bare = "ssh://git.example/api.git"
    runs = []
    for name, origin in (("login", "ssh://git@git.example/api.git"), ("bare", bare)):
        checkout(tmp_path / name, origin, {"a": "1"})
        monkeypatch.chdir(tmp_path / name)
        server = wired(ByOwnerName())
        runs.append((docs(capsys, "stale"), server.bodies))
    assert runs[0] == runs[1]
    assert [b["repo"] for b in runs[0][1]["code.repos"]] == [bare]


def test_server_refusal_exits_2(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    refused = {"detail": {"code": "AUTH_INSUFFICIENT", "message": "no grant", "reason": "denied"}}
    wired(ScriptedServer(knowledge_list=[(403, refused)]))
    assert docs(capsys, "stale", "--namespace", "team") == (
        2,
        "",
        "loom docs stale: no grant (denied)\n",
    )


def test_by_commit_groups(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    other = "b" * 40
    built = source_mark(source_part("revised", "team", "kb/a.md", 4))
    rows = [
        doc("a.md", mark("A"), mark("B", commit=other, author="lee", mark_id="m2")),
        doc("faq.md", built),
        doc("b.md", mark("C", mark_id="m3")),
    ]
    wired(ScriptedServer(knowledge_list=[page(*rows)]))
    out = docs(capsys, "stale", "--namespace", "team", "--by-commit")[1].splitlines()
    heads = [ln for ln in out if not ln.startswith(" ")]
    assert heads == [
        "4 possibly stale sections",
        "a1b2c3d4e5f6 (dana): 2 sections",
        "1. [a.md] A",
        "2. [b.md] C",
        "bbbbbbbbbbbb (lee): 1 sections",
        "3. [a.md] B",
        "built from: 1 documents",
        "4. [faq.md] (whole document)",
    ]


def test_listing_saved_for_row(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    built = source_mark(
        source_part("deleted", "kb", "old.md", 7), source_part("gone"), trust="possibly_stale"
    )
    rows = [
        doc("a.md", mark("A")),
        repo_doc("docs/b.md", mark("B", mark_id="m2")),
        doc("faq.md", built),
    ]
    wired(ScriptedServer(knowledge_list=[page(*rows)]))
    assert docs(capsys, "stale", "--namespace", "team")[0] == 0
    saved = tmp_path / "docs-stale.json"
    assert stat.S_IMODE(saved.stat().st_mode) == 0o600
    listing = json.loads(saved.read_text())
    assert (listing["server"], listing["org"]) == (BASE_URL, "acme")
    assert listing["rows"] == [
        {
            "n": 1,
            "namespace": "team",
            "source_uri": "a.md",
            "location": "[a.md] A",
            "section": "A",
            "cause": "code",
            "trust": "possibly_stale",
            "mark_id": "m1",
            "seen_commit": COMMIT,
            "seen_sources": [],
            "unavailable": False,
            "seen_decisions": [],
            "changed_at": "2026-12-01T10:00:00Z",
            "draft_ids": [],
        },
        {
            "n": 2,
            "namespace": "widgets",
            "source_uri": "repo-doc:r1:docs/b.md",
            "location": "docs/b.md › B",
            "section": "B",
            "cause": "code",
            "trust": "possibly_stale",
            "mark_id": "m2",
            "seen_commit": COMMIT,
            "seen_sources": [],
            "unavailable": False,
            "seen_decisions": [],
            "changed_at": "2026-12-01T10:00:00Z",
            "draft_ids": [],
        },
        {
            "n": 3,
            "namespace": "team",
            "source_uri": "faq.md",
            "location": "[faq.md] (whole document)",
            "section": "",
            "cause": "source",
            "trust": "possibly_stale",
            "mark_id": "s1",
            "seen_commit": "",
            "seen_sources": [
                {"namespace": "kb", "source_uri": "old.md", "revision": 7, "deleted": True}
            ],
            "unavailable": True,
            "seen_decisions": [],
            "changed_at": "2026-12-01T10:00:00Z",
            "draft_ids": [],
        },
    ]
    # A listing of nothing replaces it: no row of an older listing is confirmed.
    wired(ScriptedServer(knowledge_list=[page()]))
    docs(capsys, "stale", "--namespace", "team")
    assert json.loads(saved.read_text())["rows"] == []
    # A listing printed as JSON is not numbered: it removes the saved one.
    wired(ScriptedServer(knowledge_list=[page(*rows), page(*rows)]))
    docs(capsys, "stale", "--namespace", "team")
    assert docs(capsys, "stale", "--namespace", "team", "--json")[0] == 0
    assert not saved.exists()


def test_ignored_stale_exits_2(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    older = {"rows": [], "next_cursor": None, "ignored_args": ["stale", "order", "repo"]}
    wired(ScriptedServer(knowledge_list=[older]))
    assert docs(capsys, "stale", "--repo", "widgets") == (
        2,
        "",
        "this server does not support repo, stale; nothing was listed\n",
    )


def test_order_422_exits_2(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    error = {"loc": ["body", "order"], "msg": "Input should be 'ingested' or 'recent'"}
    refused = {
        "detail": {
            "code": "VALIDATION_FAILED",
            "message": "Input validation failed",
            "errors": [error],
        }
    }
    wired(ScriptedServer(knowledge_list=[(422, refused)]))
    assert docs(capsys, "stale", "--namespace", "team") == (
        2,
        "",
        "this server does not support order; nothing was listed\n",
    )


def test_documents_off_prints_line_not_empty_list(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    off = check(
        "widgets: repository documents are off, so its Markdown files are not checked "
        "(loom docs enable --repo widgets)",
        documents_off=True,
    )
    wired(ScriptedServer(knowledge_list=[page(checked=[off])]))
    assert docs(capsys, "stale", "--repo", "widgets") == (0, off["note"] + "\n", "")


def test_header_from_checked_notes_and_pages_up_to_the_limit(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    first = page(doc("a.md", mark()), checked=[check()], next_cursor="c1")
    second = page(doc("b.md", mark()), checked=[check(), check("billing: checks fail", repo="r2")])
    server = wired(ScriptedServer(knowledge_list=[first, second]))
    out = docs(capsys, "stale", "--namespace", "team", "--limit", "2")[1].splitlines()
    assert out[:3] == [
        "Loom has checked widgets up to a1b2c3d4e5f6",
        "billing: checks fail",
        "2 possibly stale sections",
    ]
    assert [(b["limit"], b.get("cursor")) for b in server.sent("knowledge.list")] == [
        (2, None),
        (1, "c1"),
    ]


def test_mine_lists_only_yours_and_says_why_it_is_empty(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    note = "Nothing in team is yours to act on"
    server = wired(ScriptedServer(knowledge_list=[page(mine_note=note)]))
    assert docs(capsys, "stale", "--namespace", "team", "--mine") == (0, note + "\n", "")
    assert server.sent("knowledge.list")[0]["mine"] is True


def test_repo_and_namespace_together_is_a_usage_error(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(ScriptedServer())
    assert docs(capsys, "stale", "--repo", "widgets", "--namespace", "team") == (
        2,
        "",
        "loom docs stale: name --repo or --namespace, not both\n",
    )
    assert server.bodies == {}


def test_json_prints_the_rows_and_check_states(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """With no confirm line to word, the caller's roles are not read."""
    rows = [doc("a.md", mark())]
    server = wired(ScriptedServer(knowledge_list=[page(*rows, checked=[check()])]))
    code, out, _ = docs(capsys, "stale", "--namespace", "team", "--json")
    assert (code, json.loads(out)) == (0, {"rows": rows, "checked": [check()], "mine_note": ""})
    assert server.sent("namespace.list_mine") == []


def test_stale_prints_the_notes_of_every_page_once(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Two pages of the listing that name the same part: each line once, after the rows,
    and under `--json` after the object, which the command builds. Fails when a line is
    missing or repeated for each page, or when the notes change standard output."""

    def pages(**noted: Any) -> list[dict[str, Any]]:
        more = {"degraded": ["zz_part", "zz_other"]} if noted else {}
        return [
            page(doc("a.md", mark()), checked=[check()], **{**noted, "next_cursor": "c1"}),
            page(doc("b.md", mark()), checked=[check()], **more),
        ]

    for mode in ((), ("--json",)):
        argv = ("stale", "--namespace", "team", "--limit", "2", *mode)
        wired(ScriptedServer(knowledge_list=pages()))
        code, plain, err = docs(capsys, *argv)
        assert (code, err) == (0, "") and "b.md" in plain
        wired(ScriptedServer(knowledge_list=pages(**NOTED)))
        assert docs(capsys, *argv) == (0, plain, NOTES + "degraded: zz_other\n")


def test_stale_of_an_unknown_repository_prints_the_notes_after_its_line(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """The exit for a repository the server does not know prints the listing's line for
    it: the listing's notes follow, in text and under `--json`."""
    note = "nope: not checked: unknown to this server, or you cannot read it"
    unknown = check(
        note, repo="nope", state="not_checked", reason="unknown", name="", code_namespace=""
    )
    wired(ScriptedServer(knowledge_list=[page(checked=[unknown], **NOTED)]))
    assert docs(capsys, "stale", "--repo", "nope") == (2, note + "\n", NOTES)
    wired(ScriptedServer(knowledge_list=[page(checked=[unknown], **NOTED)]))
    code, out, err = docs(capsys, "stale", "--repo", "nope", "--json")
    assert (code, err) == (2, NOTES) and json.loads(out)["checked"] == [unknown]


SPEC = "docs/specs/auth.md"
GONE = {"key": "k", "kind": "symbol", "channel": "inline", "declared": "#validateToken"}
REWORDED = "Call `validateToken` first; it rejects expired tokens."
SECTION = ["Auth", "Token validation"]


def _git(cwd: Path, *args: str) -> str:
    env = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
    argv = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args]
    return subprocess.run(
        argv, cwd=cwd, env=env, check=True, capture_output=True, text=True
    ).stdout.strip()


def _spec(body: str) -> str:
    return f"# Auth\n\nHow tokens work.\n\n## Token validation\n\n{body}\n\n## Refresh\n\nRotate.\n"


def _marked_repository(root: Path) -> tuple[str, str]:
    """A repository whose trunk wrote SPEC naming validateToken, reworded the section
    (REWORDED, trunk's text since) and then renamed the function in the commit that marked
    it; (the first commit, the marking commit)."""
    root.mkdir(parents=True)
    _git(root, "init", "-q", "-b", "main")
    _git(root, "remote", "add", "origin", "git@github.com:acme/widgets.git")
    (root / "docs" / "specs").mkdir(parents=True)
    (root / SPEC).write_text(_spec("Call `validateToken` first."))
    (root / "auth.ts").write_text("export function validateToken() {}\n")
    _git(root, "add", ".")
    _git(root, "commit", "-q", "-m", "spec")
    first = _git(root, "rev-parse", "HEAD")
    (root / SPEC).write_text(_spec(REWORDED))
    _git(root, "commit", "-q", "-am", "reword")
    (root / "auth.ts").write_text("export function verifyToken() {}\n")
    _git(root, "commit", "-q", "-am", "rename")
    return first, _git(root, "rev-parse", "HEAD")


def _worktree(root: Path, name: str, at: str, body: str = "") -> Path:
    tree = root.parent / name
    _git(root, "worktree", "add", "-q", "-b", name, str(tree), at)
    if body:
        (tree / SPEC).write_text(_spec(body))
        _git(tree, "commit", "-q", "-am", name)
    return tree


def test_checkout_markers_say_fixed_or_predates(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A copy equal to trunk's text gets no marker; a branch that changed the section and
    dropped the gone name is fixed in the checkout and gets no confirm line; one branched
    before the marking commit predates it; one that still names the gone name gets
    neither marker."""
    first, marking = _marked_repository(tmp_path / "trunk")
    trunk_sha = body_sha256(f"\n{REWORDED}\n\n")
    the_mark = mark(commit=marking, section_path=SECTION, section_sha256=trunk_sha,
                    parts=[{**GONE, "state": "missing", "closed": None}])  # fmt: skip

    def stale_in(tree: Path, *rows: dict[str, Any]) -> list[str]:
        monkeypatch.chdir(tree)
        wired(
            ScriptedServer(
                code_repos=[{"repos": [trunk_row()]}],
                knowledge_list=[page(*rows, checked=[check()])],
            )
        )
        code, out, err = docs(capsys, "stale")
        assert (code, err) == (0, "")
        return out.splitlines()[2:]

    block = [
        "1. docs/specs/auth.md › Token validation",
        "   validate() changed in a1b2c3d4e5f6; fix the file and commit",
        "   by dana",
    ]
    confirm = (
        "   loom docs confirm docs/specs/auth.md --repo widgets --section 'Token validation' "
        f"--seen {marking[:12]} --org acme --note {NOTE}"
    )
    # Trunk's own checkout, at the marking commit: the section is as trunk has it.
    current = _worktree(tmp_path / "trunk", "current", marking)
    signature = mark(commit=marking, section_path=SECTION, section_sha256=trunk_sha)
    assert stale_in(current, repo_doc(SPEC, signature)) == [*block, confirm]
    assert stale_in(current, repo_doc(SPEC, the_mark)) == [*block, confirm]
    fixed = _worktree(tmp_path / "trunk", "fixed", marking, "Call `verifyToken` first.")
    assert stale_in(fixed, repo_doc(SPEC, the_mark)) == [
        *block,
        "   fixed in your checkout",
        "   clears when your change reaches trunk; don't confirm",
    ]
    older = _worktree(tmp_path / "trunk", "older", first)
    assert stale_in(older, repo_doc(SPEC, the_mark)) == [
        *block,
        f"   your checkout predates {marking[:12]}",
        confirm,
    ]
    still = _worktree(tmp_path / "trunk", "still", marking, "Call `validateToken`, now verified.")
    assert stale_in(still, repo_doc(SPEC, the_mark)) == [*block, confirm]
    # A mark served without trunk's hash cannot rule equality out: no marker.
    unhashed = {**the_mark, "section_sha256": ""}
    assert stale_in(fixed, repo_doc(SPEC, unhashed)) == [*block, confirm]
    # A document of another repository is not a file of this checkout.
    other = {
        **repo_doc(SPEC, the_mark),
        "text_owner": {**repo_doc(SPEC)["text_owner"], "repo": "r2"},
    }
    assert stale_in(fixed, other) == [*block, confirm]


def test_a_copy_git_says_nothing_of_or_a_file_not_read_gets_no_marker(tmp_path: Path) -> None:
    """A marking commit the checkout does not know, with no origin/HEAD to read a merge
    base from, leaves the copy only different; a file the checkout does not hold compares
    nothing."""
    _marked_repository(tmp_path / "trunk")
    copies = CheckoutCopies(str(tmp_path / "trunk"))
    unknown = "0" * 40
    kw: dict[str, Any] = {"trunk_sha": "f" * 64, "commit": unknown, "gone_names": []}
    assert copies.verdict(SPEC, SECTION, 1, **kw) == "different"
    assert copies.verdict("docs/none.md", SECTION, 1, **kw) is None


def test_a_merge_base_copy_over_the_bound_is_not_compared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A file at the merge base over LOCAL_FILE_MAX_BYTES is not read, as the file hook's
    git read holds no more: with the marking commit unknown, the copy is only different."""
    root = tmp_path / "trunk"
    _marked_repository(root)
    _git(root, "update-ref", "refs/remotes/origin/HEAD", "HEAD")
    (root / SPEC).write_text(_spec("Call `verifyToken` first."))
    kw: dict[str, Any] = {"trunk_sha": "f" * 64, "commit": "0" * 40, "gone_names": []}
    at_base = len(_spec(REWORDED).encode())
    monkeypatch.setattr(_checkout, "LOCAL_FILE_MAX_BYTES", at_base)
    assert CheckoutCopies(str(root)).verdict(SPEC, SECTION, 1, **kw) == "changes"
    monkeypatch.setattr(_checkout, "LOCAL_FILE_MAX_BYTES", at_base - 1)
    assert CheckoutCopies(str(root)).verdict(SPEC, SECTION, 1, **kw) == "different"


def test_a_commit_that_is_not_a_sha_is_never_passed_to_git(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A served marking commit that is not a hex sha (git would read one starting with '-'
    as an option) marks nothing: the copy is only different, and git is not run."""
    _marked_repository(tmp_path / "trunk")
    copies = CheckoutCopies(str(tmp_path / "trunk"))
    monkeypatch.setattr(_checkout, "run_git", Mock(side_effect=AssertionError("git was run")))
    kw: dict[str, Any] = {"trunk_sha": "f" * 64, "gone_names": []}
    assert copies.verdict(SPEC, SECTION, 1, commit="--output=x", **kw) == "different"
    assert copies.verdict(SPEC, SECTION, 1, commit="HEAD~1", **kw) == "different"


def test_the_marker_finds_a_repeated_heading_by_its_address() -> None:
    assert section_ordinal({"section": "Auth > Setup [2]", "section_path": ["Auth", "Setup"]}) == 2
    assert section_ordinal({"section": "Setup [2]", "section_path": ["Setup [2]"]}) == 1
    assert section_ordinal({"section": "Setup", "section_path": ["Auth", "Setup"]}) == 1


def test_the_gone_names_are_the_open_parts_and_a_copy_cites_one_as_declared() -> None:
    """The open parts' gone names, in order: a missing or unresolved anchor's as the text
    declares it and a renamed definition's old one; a closed part and an unrenamed change
    name none."""
    renamed = {"state": "moved", "was": {"name": "a.old"}, "place": {"name": "a.new"}}
    parts = [
        {**GONE, "state": "missing", "closed": None},
        {**GONE, "state": "unresolved", "channel": "automatic", "declared": "check",
         "was": {"name": "Auth.check"}, "closed": None},
        {**renamed, "closed": None},
        {**GONE, "declared": "#closed", "state": "missing", "closed": {"how": "confirmed"}},
        {"kind": "file", "declared": "src/x.ts", "state": "missing", "closed": None},
        {"state": "changed", "was": {"name": "same"}, "place": {"name": "same"}, "closed": None},
    ]  # fmt: skip
    assert gone_names({"parts": parts}) == ["validateToken", "check", "a.old", "src/x.ts"]
    # A copy citing the declared short name still names it, though the definition's
    # qualified name is longer.
    automatic = {**GONE, "state": "missing", "channel": "automatic", "declared": "validateToken",
                 "was": {"name": "auth.validateToken"}, "closed": None}  # fmt: skip
    names = gone_names({"parts": [automatic]})
    assert cited_name("Call `validateToken` first.", names) == "validateToken"
