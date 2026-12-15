"""`loom docs confirm` over a scripted server: what was read is required and sent as
given, never filled from a fresh read. For a page built from other documents, each source
is sent at the revision named, then the mark of sources no longer available. `--row`
refuses a listing from another server or org, a mark that changed or closed since and one
whose change the caller cannot read; `--commit` confirms only the sections the commit
moved, changed in bodies or changed in code now back as the text describes it (named by
the reverted commit, not the revert), at most 50 a call with each mark's own commit, reads
a few documents at a time, leaves out what the caller cannot write and goes on past a
conflict, and under --json prints the answers of the calls it made even when a later one
is refused; the channel, the terminal a protected document needs, every output's catalogue
line and the served conflict note."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from loom import cli, cli_docs_marks

from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.docs_cli import (
    BASE_URL,
    NoRepository,
    ScriptedServer,
    Wire,
    checkout,
    docs,
    holds_user_info,
    terminal,
    wiring,
)

COMMIT = "a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0"
OTHER = "b" * 40


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Wire:
    return wiring(monkeypatch, tmp_path)


def _read(*marks: dict[str, Any], revision: int = 3, **more: Any) -> dict[str, Any]:
    return {
        "found": True,
        "revision": revision,
        "text_owner": {"kind": "loom"},
        "stale_sections": list(marks),
        **more,
    }


def _mark(section: str = "Refunds", **more: Any) -> dict[str, Any]:
    return {
        "mark_id": "m1",
        "cause": "code",
        "section": section,
        "latest_commit": COMMIT,
        "changed_at": "2026-12-01T10:00:00Z",
        "note": "refund() changed in a1b2c3d4e5f6",
        "parts": [{"state": "moved", "change_kind": "", "closed": None}],
        **more,
    }


def _answer(*cleared: str, not_open: tuple[str, ...] = (), **more: Any) -> dict[str, Any]:
    refs = [{"mark_id": "m", "section": s, "cause": "code", "parts": []} for s in cleared]
    results = [{"index": i, "section": s, "result": "cleared"} for i, s in enumerate(cleared)]
    results += [{"index": 9, "section": s, "result": "not_open"} for s in not_open]
    return {"outcome": "updated", "marks_cleared": refs, "confirm_results": results, **more}


def test_section_without_seen_is_a_usage_error(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(ScriptedServer())
    code, out, err = docs(capsys, "confirm", "guide.md", "--section", "Refunds", "--note", "x")
    assert (code, out) == (2, "")
    assert err == SEEN_USAGE
    assert server.bodies == {}


@pytest.mark.parametrize(
    "args",
    [
        ["--note", "x"],
        ["guide.md", "--seen", "a1b2c3d", "--note", "x"],
        ["guide.md", "--row", "1", "--note", "x"],
        ["--row", "1", "--section", "Refunds", "--note", "x"],
        ["--commit", "a1b2c3d", "--note", "x"],
        ["guide.md", "--commit", "a1b2c3d", "--moved", "--note", "x"],
        ["guide.md", "--document", "--seen", "a1b2c3d", "--moved", "--note", "x"],
    ],
)
def test_a_mix_of_forms_is_a_usage_error(
    wired: Wire, capsys: pytest.CaptureFixture[str], args: list[str]
) -> None:
    server = wired(ScriptedServer())
    code, _, err = docs(capsys, "confirm", *args)
    assert code == 2 and err.startswith("loom docs confirm: name one of:")
    assert server.bodies == {}


def test_a_seen_commit_is_hex(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        cli.main(["docs", "confirm", "a.md", "--document", "--seen", "HEAD~1", "--note", "x"])
    assert stopped.value.code == 2
    assert "expected a commit of 7 to 40 hex characters" in capsys.readouterr().err


def test_the_seen_commit_is_sent_as_given_never_read_fresh(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(
        ScriptedServer(
            knowledge_get=[_read(_mark())], knowledge_update_metadata=[_answer("Refunds")]
        )
    )
    args = ["guide.md", "--namespace", "team", "--section", "Refunds", "--seen", "C0FFEE1"]
    assert docs(capsys, "confirm", *args, "--note", "still true") == (
        0,
        "confirmed [guide.md] Refunds\n",
        "",
    )
    (got,) = server.sent("knowledge.get")
    assert (got["namespace"], got["source_uri"], got["lines"]) == (
        "team",
        "guide.md",
        {"start": 1, "end": 1},
    )
    (body,) = server.sent("knowledge.update_metadata")
    assert body["confirm"] == [{"section": "Refunds", "seen_commit": "c0ffee1"}]
    assert (body["note"], body["expected_revision"]) == ("still true", 3)


def _confirmed_page(*results: str) -> dict[str, Any]:
    """A built-from confirm's answer: the mark cleared, one result an entry."""
    refs = [{"mark_id": "s1", "section": "", "cause": "source", "parts": []}]
    answered = [{"index": i, "section": "", "result": r} for i, r in enumerate(results)]
    return {"outcome": "updated", "marks_cleared": refs, "confirm_results": answered}


def test_seen_revision_forms(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    """A knowledge address names the source's namespace, any other source is a source_uri
    in the page's namespace (null) ending at the last `@`; `:deleted` sends a deleted
    source's last revision; a mark follows the sources, last."""
    server = wired(
        ScriptedServer(
            knowledge_get=[_read()],
            knowledge_update_metadata=[_confirmed_page("cleared", "cleared", "cleared", "cleared")],
        )
    )
    args = ["knowledge:team/faq.md", "--document", "--note", "the FAQ quotes no window"]
    seen = ["knowledge:ns/a.md@4", "a@b.md@4", "knowledge:ns/old.md@9:deleted"]
    for value in seen:
        args += ["--seen-revision", value]
    assert docs(capsys, "confirm", *args, "--mark", "m") == (
        0,
        "confirmed [faq.md] (whole document)\n",
        "",
    )
    (body,) = server.sent("knowledge.update_metadata")
    assert (body["namespace"], body["source_uri"], body["expected_revision"]) == (
        "team",
        "faq.md",
        3,
    )
    assert body["confirm"] == [
        {
            "section": "",
            "seen_source": {
                "namespace": "ns",
                "source_uri": "a.md",
                "revision": 4,
                "deleted": False,
            },
        },
        {
            "section": "",
            "seen_source": {
                "namespace": None,
                "source_uri": "a@b.md",
                "revision": 4,
                "deleted": False,
            },
        },
        {
            "section": "",
            "seen_source": {
                "namespace": "ns",
                "source_uri": "old.md",
                "revision": 9,
                "deleted": True,
            },
        },
        {"section": "", "mark_id": "m"},
    ]


SEEN_USAGE = (
    "loom docs confirm: name what you read: --seen <commit> for a code mark, --document with "
    "--seen-revision <source>@<n> (and --mark <mark_id> for a source no longer available) for a "
    "built-from mark, or --document with --seen-decision <namespace>/decision:<hex>@<n> for a "
    "decision mark\n"
)
BAD_SEEN_REVISION = (
    "loom docs confirm: --seen-revision takes <source>@<revision>, or "
    "<source>@<revision>:deleted for a deleted source's last revision\n"
)


@pytest.mark.parametrize(
    ("args", "err"),
    [
        (["--section", "Refunds", "--seen-revision", "a.md@4"], SEEN_USAGE),
        (["--seen-revision", "a.md@4"], SEEN_USAGE),
        (["--mark", "m"], SEEN_USAGE),
        (["--document", "--seen", "a1b2c3d", "--seen-revision", "a.md@4"], SEEN_USAGE),
        (["--document", "--seen", "a1b2c3d", "--mark", "m"], SEEN_USAGE),
        (["--document", "--mark", "m", "--mark", "n"], SEEN_USAGE),
        (["--document"], SEEN_USAGE),
        (["--document", "--seen-revision", "a.md@0"], BAD_SEEN_REVISION),
        (["--document", "--seen-revision", "a.md"], BAD_SEEN_REVISION),
        (["--document", "--seen-revision", "a.md@4:gone"], BAD_SEEN_REVISION),
    ],
)
def test_seen_revision_usage_errors(
    wired: Wire, capsys: pytest.CaptureFixture[str], args: list[str], err: str
) -> None:
    server = wired(ScriptedServer())
    assert docs(capsys, "confirm", "knowledge:team/faq.md", *args, "--note", "x") == (2, "", err)
    assert server.bodies == {}


DECISION = "decision:" + "3f9a0c2e7b1d4a55"


@pytest.mark.parametrize(
    ("value", "sent"),
    [
        (f"code-shop/{DECISION}@4", {"namespace": "code-shop", "key": DECISION, "version": 4}),
        (f"code-shop/{DECISION}", None),
        (f"code-shop/{DECISION.upper().replace('DECISION', 'decision')}@4", None),
        (f"{DECISION}@4", None),
    ],
)
def test_seen_decision_value_forms(value: str, sent: dict[str, Any] | None) -> None:
    assert cli_docs_marks.seen_decision(value) == sent


def test_seen_decision_is_sent_as_given(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    refs = [{"mark_id": "d1", "section": "", "cause": "decision", "parts": []}]
    answered = {"outcome": "updated", "marks_cleared": refs, "confirm_results": []}
    server = wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[answered]))
    args = ["knowledge:team/specs/upload.md", "--document", "--note", "still holds"]
    args += ["--seen-decision", f"code-shop/{DECISION}@4"]
    assert docs(capsys, "confirm", *args) == (
        0,
        "confirmed [specs/upload.md] (whole document)\n",
        "",
    )
    (body,) = server.sent("knowledge.update_metadata")
    assert body["confirm"] == [
        {
            "section": "",
            "seen_decision": {"namespace": "code-shop", "key": DECISION, "version": 4},
        }
    ]


BAD_SEEN_DECISION = (
    "loom docs confirm: --seen-decision takes <namespace>/decision:<16 hex>@<version>\n"
)


@pytest.mark.parametrize(
    ("args", "err"),
    [
        (["--seen-decision", f"ns/{DECISION}@4"], SEEN_USAGE),
        (["--document", "--seen", "a1b2c3d", "--seen-decision", f"ns/{DECISION}@4"], SEEN_USAGE),
        (
            ["--document", "--seen-revision", "a.md@4", "--seen-decision", f"ns/{DECISION}@4"],
            SEEN_USAGE,
        ),
        (["--document", "--seen-decision", f"ns/{DECISION}"], BAD_SEEN_DECISION),
    ],
)
def test_seen_decision_usage_errors(
    wired: Wire, capsys: pytest.CaptureFixture[str], args: list[str], err: str
) -> None:
    server = wired(ScriptedServer())
    assert docs(capsys, "confirm", "knowledge:team/faq.md", *args, "--note", "x") == (2, "", err)
    assert server.bodies == {}


def test_an_older_server_that_reads_seen_decision_as_a_code_entry_exits_2(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """A server without decision marks drops the field and refuses the entry for its
    missing commit: the CLI says the server does not support it."""
    refused = {
        "detail": {
            "code": "VALIDATION_FAILED",
            "message": "confirm[0]: send seen_commit",
            "reason": "seen_commit_required",
            "index": 0,
        }
    }
    wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[(422, refused)]))
    args = ["knowledge:team/faq.md", "--document", "--seen-decision", f"ns/{DECISION}@4"]
    assert docs(capsys, "confirm", *args, "--note", "x") == (
        2,
        "",
        "this server does not support seen_decision; nothing was confirmed\n",
    )


def test_row_confirms_a_decision_row(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    listed = [{"namespace": "code-shop", "key": DECISION, "version": 4}]
    _save(
        tmp_path,
        source_uri="specs/upload.md",
        location="[specs/upload.md] (whole document)",
        section="",
        cause="decision",
        trust="possibly_stale",
        mark_id="d1",
        seen_commit="",
        seen_decisions=listed,
    )
    held = _mark("", mark_id="d1", cause="decision", latest_commit="")
    refs = [{"mark_id": "d1", "section": "", "cause": "decision", "parts": []}]
    answered = {"outcome": "updated", "marks_cleared": refs, "confirm_results": []}
    server = wired(
        ScriptedServer(knowledge_get=[_read(held)], knowledge_update_metadata=[answered])
    )
    assert docs(capsys, "confirm", "--row", "1", "--note", "x")[0] == 0
    (body,) = server.sent("knowledge.update_metadata")
    assert body["confirm"] == [{"section": "", "seen_decision": listed[0]}]


def test_a_built_from_conflict_prints_the_served_note(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    moved_on = "Not confirmed: kb/refunds.md is now at revision 5. Read that revision first."
    result = {"index": 0, "section": "", "result": "conflict", "revision_now": 5}
    conflict = {
        "outcome": "conflict",
        "conflict": True,
        "note": moved_on,
        "confirm_results": [result],
    }
    wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[conflict]))
    args = ["knowledge:team/faq.md", "--document", "--seen-revision", "kb/refunds.md@4"]
    assert docs(capsys, "confirm", *args, "--note", "x") == (1, moved_on + "\n", "")


def test_no_terminal_sends_cli_unattended(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    args = ["confirm", "knowledge:team/guide.md", "--document", "--seen", "a1b2c3d", "--note", "x"]
    server = wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[_answer("")]))
    assert docs(capsys, *args) == (0, "confirmed [guide.md] (whole document)\n", "")
    assert server.sent("knowledge.update_metadata")[0]["client_channel"] == "cli_unattended"
    terminal(monkeypatch)
    server = wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[_answer("")]))
    assert docs(capsys, *args)[0] == 0
    assert server.sent("knowledge.update_metadata")[0]["client_channel"] == "cli"


def test_a_protected_document_without_a_terminal_is_refused(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(ScriptedServer(knowledge_get=[_read(protected=True)]))
    args = ["knowledge:team/guide.md", "--section", "Refunds", "--seen", "a1b2c3d", "--note", "x"]
    assert docs(capsys, "confirm", *args) == (
        2,
        "",
        "loom docs confirm: a person must run this in their own terminal; agents: tell the user\n",
    )
    assert server.sent("knowledge.update_metadata") == []


@pytest.mark.parametrize(
    "policy",
    [
        {"document_rules": {"document_review": "agent_drafts"}},
        (403, {"detail": {"code": "FORBIDDEN", "message": "rules unread"}}),
    ],
)
def test_a_document_under_agent_drafts_or_unread_rules_needs_a_terminal(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    policy: Any,
) -> None:
    """Fails when a confirm the server would refuse an agent under Agent drafts is sent
    from no terminal, or the namespace's rules that could not be read let it through;
    on a terminal the person is asked why."""
    server = wired(ScriptedServer(knowledge_get=[_read()], namespace_get=[policy]))
    args = ["knowledge:team/guide.md", "--section", "Refunds", "--seen", "a1b2c3d", "--note", "x"]
    assert docs(capsys, "confirm", *args)[0] == 2
    assert server.sent("knowledge.update_metadata") == []
    shown = terminal(monkeypatch, "n")
    wired(ScriptedServer(knowledge_get=[_read()], namespace_get=[policy]))
    assert docs(capsys, "confirm", *args)[0] == 1
    assert shown == ["guide.md is under Agent drafts; confirm it as you? [y/N] "]


def test_an_older_server_that_ignored_confirm_exits_2(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    older = {"outcome": "unchanged", "ignored_args": ["confirm", "note", "client_channel"]}
    wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[older]))
    args = ["knowledge:team/guide.md", "--document", "--seen", "a1b2c3d", "--note", "x"]
    assert docs(capsys, "confirm", *args) == (
        2,
        "",
        "this server does not support confirm; nothing was changed\n",
    )


def test_an_unknown_document_exits_2(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    server = wired(ScriptedServer(knowledge_get=[{"found": False}]))
    args = ["knowledge:team/gone.md", "--document", "--seen", "a1b2c3d", "--note", "x"]
    assert docs(capsys, "confirm", *args) == (
        2,
        "",
        "loom docs confirm: knowledge:team/gone.md: no such document\n",
    )
    assert server.sent("knowledge.update_metadata") == []


def _save(tmp_path: Path, *, server: str = BASE_URL, org: str = "acme", **row: Any) -> None:
    listed = {
        "n": 1,
        "namespace": "team",
        "source_uri": "guide.md",
        "location": "[guide.md] Refunds",
        "section": "Refunds",
        "cause": "code",
        "trust": "code_moved",
        "mark_id": "m1",
        "seen_commit": COMMIT,
        "seen_sources": [],
        "unavailable": False,
        "changed_at": "2026-12-01T10:00:00Z",
        **row,
    }
    listing = {"server": server, "org": org, "saved_at": "", "rows": [listed]}
    (tmp_path / "docs-stale.json").write_text(json.dumps(listing))


def test_row_confirms_the_listed_section_with_what_was_listed(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    _save(tmp_path)
    server = wired(
        ScriptedServer(
            knowledge_get=[_read(_mark())], knowledge_update_metadata=[_answer("Refunds")]
        )
    )
    assert docs(capsys, "confirm", "--row", "1", "--note", "x") == (
        0,
        "confirmed [guide.md] Refunds\n",
        "",
    )
    (body,) = server.sent("knowledge.update_metadata")
    assert (body["namespace"], body["source_uri"]) == ("team", "guide.md")
    assert body["confirm"] == [{"section": "Refunds", "seen_commit": COMMIT}]


def test_row_confirms_a_built_from_row(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """One seen_source entry a listed source, then the mark when a source was no longer
    available."""
    listed = [
        {"namespace": "kb", "source_uri": "refunds.md", "revision": 4, "deleted": False},
        {"namespace": "kb", "source_uri": "old.md", "revision": 7, "deleted": True},
    ]
    _save(
        tmp_path,
        source_uri="faq.md",
        location="[faq.md] (whole document)",
        section="",
        cause="source",
        trust="possibly_stale",
        mark_id="s1",
        seen_commit="",
        seen_sources=listed,
        unavailable=True,
    )
    built = _mark("", mark_id="s1", cause="source", latest_commit="")
    server = wired(
        ScriptedServer(
            knowledge_get=[_read(built)],
            knowledge_update_metadata=[_confirmed_page("cleared", "cleared", "cleared")],
        )
    )
    assert docs(capsys, "confirm", "--row", "1", "--note", "x") == (
        0,
        "confirmed [faq.md] (whole document)\n",
        "",
    )
    (body,) = server.sent("knowledge.update_metadata")
    assert (body["source_uri"], body["expected_revision"]) == ("faq.md", 3)
    assert body["confirm"] == [
        {"section": "", "seen_source": listed[0]},
        {"section": "", "seen_source": listed[1]},
        {"section": "", "mark_id": "s1"},
    ]


@pytest.mark.parametrize("saved", [{"server": "http://other.invalid"}, {"org": "other"}, {"n": 2}])
def test_row_from_another_server_or_org_is_refused(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path, saved: dict[str, Any]
) -> None:
    _save(tmp_path, **saved)
    server = wired(ScriptedServer())
    assert docs(capsys, "confirm", "--row", "1", "--note", "x") == (
        2,
        "",
        "loom docs confirm: no row 1 in a listing from this server and org; run loom docs stale "
        "first\n",
    )
    assert server.bodies == {}


def test_row_after_a_newer_commit_refuses_and_prints_the_change(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    _save(tmp_path)
    newer = _mark(changed_at="2026-12-02T08:00:00+00:00", note="refund() changed again in bbbb")
    server = wired(ScriptedServer(knowledge_get=[_read(newer)]))
    assert docs(capsys, "confirm", "--row", "1", "--note", "x") == (
        1,
        "row 1: the mark changed since the listing; run loom docs stale and read the change "
        "first\n  now: refund() changed again in bbbb\n",
        "",
    )
    assert server.sent("knowledge.update_metadata") == []


def test_json_escapes_a_line_for_the_stream_it_reaches(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Fails when, under --json with standard output piped, a stored control sequence
    reaches a terminal on standard error, or a piped standard error gets it escaped."""
    _save(tmp_path)
    newer = _mark(changed_at="2026-12-02T08:00:00+00:00", note="moved\x1b[2K")
    args = ["confirm", "--row", "1", "--note", "x", "--json"]
    wired(ScriptedServer(knowledge_get=[_read(newer)]))
    assert docs(capsys, *args)[2].endswith("  now: moved\x1b[2K\n")
    monkeypatch.setattr("sys.stderr.isatty", lambda: True)
    wired(ScriptedServer(knowledge_get=[_read(newer)]))
    assert docs(capsys, *args)[2].endswith("  now: moved\\x1b[2K\n")


def test_row_whose_mark_changed_since_the_listing_exits_1(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """The mark is no longer open, or the document is gone: no write."""
    _save(tmp_path)
    for read in (_read(_mark(mark_id="other")), {"found": False}):
        server = wired(ScriptedServer(knowledge_get=[read]))
        code, out, _ = docs(capsys, "confirm", "--row", "1", "--note", "x")
        assert (code, out.count("\n")) == (1, 1)
        assert out.startswith("row 1: the mark changed since the listing")
        assert server.sent("knowledge.update_metadata") == []


def test_row_whose_change_the_caller_cannot_read_prints_who_can_check_it(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    _save(tmp_path, seen_commit="")
    who = "Only someone who can read billing can check this; ask a steward who can"
    unread = _mark(latest_commit="", change_readable=False, cannot_check_note=who)
    server = wired(ScriptedServer(knowledge_get=[_read(unread)]))
    assert docs(capsys, "confirm", "--row", "1", "--note", "x") == (2, who + "\n", "")
    assert server.sent("knowledge.update_metadata") == []


def _listed(uri: str, *marks: dict[str, Any], namespace: str = "team") -> dict[str, Any]:
    return {
        "namespace": namespace,
        "source_uri": uri,
        "text_owner": {"kind": "loom"},
        "marks": list(marks),
    }


def _part(state: str, change_kind: str = "", closed: Any = None) -> dict[str, Any]:
    return {"state": state, "change_kind": change_kind, "closed": closed}


def _commit_listing() -> dict[str, Any]:
    moved = [_part("moved"), _part("changed", "body", closed={"how": "text_changed"})]
    rows = [
        _listed(
            "a.md",
            _mark("Moved", parts=moved),
            _mark("Changed", mark_id="m2", parts=[_part("changed", "signature")]),
            _mark("Mixed", mark_id="m3", parts=[_part("moved"), _part("changed", "body")]),
        ),
        _listed("b.md", _mark("Elsewhere", latest_commit=COMMIT[:7] + "f" * 33)),
        _listed("c.md", _mark("Body", parts=[_part("changed", "body")])),
        _listed("d.md", _mark("Other commit", latest_commit=OTHER)),
    ]
    return {"rows": rows, "checked": [], "next_cursor": None}


def test_commit_moved_lists_and_confirms_only_moved_marks_of_that_commit(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(
        ScriptedServer(
            knowledge_list=[_commit_listing()],
            knowledge_get=[_read(revision=3), _read(revision=8)],
            knowledge_update_metadata=[_answer("Moved"), _answer("Elsewhere")],
        )
    )
    args = ["--commit", COMMIT[:7], "--moved", "--repo", "widgets", "--note", "x"]
    code, out, err = docs(capsys, "confirm", *args)
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "2 sections where a1b2c3d moved the code; each is confirmed with its own seen commit:",
        "[a.md] Moved",
        "[b.md] Elsewhere",
        "confirmed [a.md] Moved",
        "confirmed [b.md] Elsewhere",
    ]
    listed = server.sent("knowledge.list")[0]
    assert (listed["repo"], listed["stale"], listed["order"]) == ("widgets", True, "stale_since")
    bodies = server.sent("knowledge.update_metadata")
    assert [(b["source_uri"], b["confirm"], b["expected_revision"]) for b in bodies] == [
        ("a.md", [{"section": "Moved", "seen_commit": COMMIT}], 3),
        ("b.md", [{"section": "Elsewhere", "seen_commit": COMMIT[:7] + "f" * 33}], 8),
    ]


def test_commit_sends_at_most_50_sections_a_call_at_the_revision_read(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """A commit that moved the code of 51 sections of one document: two calls, both over
    the revision the confirm read, since a confirm stores no document row."""
    sections = [f"S{i}" for i in range(51)]
    marks = [_mark(s, mark_id=f"m{i}") for i, s in enumerate(sections)]
    listing = {"rows": [_listed("ref.md", *marks)], "checked": []}
    server = wired(
        ScriptedServer(
            knowledge_list=[listing],
            knowledge_get=[_read(revision=5)],
            knowledge_update_metadata=[_answer(*sections[:50]), _answer(sections[50])],
        )
    )
    args = ["--commit", COMMIT, "--moved", "--repo", "widgets", "--note", "x"]
    code, out, _ = docs(capsys, "confirm", *args)
    assert (code, out.count("confirmed [ref.md]")) == (0, 51)
    bodies = server.sent("knowledge.update_metadata")
    assert [[e["section"] for e in b["confirm"]] for b in bodies] == [sections[:50], sections[50:]]
    assert [b["expected_revision"] for b in bodies] == [5, 5]


def test_commit_goes_on_past_a_conflict(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    moved_on = "Not confirmed: A changed again in bbbbbbbbbbbb. Read that change first."
    conflict = {"outcome": "conflict", "conflict": True, "note": moved_on, "confirm_results": []}
    rows = [_listed("a.md", _mark("A")), _listed("b.md", _mark("B"))]
    server = wired(
        ScriptedServer(
            knowledge_list=[{"rows": rows, "checked": []}],
            knowledge_get=[_read(), _read()],
            knowledge_update_metadata=[conflict, _answer("B")],
        )
    )
    args = ["--commit", COMMIT, "--moved", "--repo", "widgets", "--note", "x"]
    code, out, _ = docs(capsys, "confirm", *args)
    assert code == 1
    assert out.splitlines()[-2:] == [moved_on, "confirmed [b.md] B"]
    assert [b["source_uri"] for b in server.sent("knowledge.update_metadata")] == ["a.md", "b.md"]


def test_commit_body_closes_body_marks(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    server = wired(
        ScriptedServer(
            knowledge_list=[_commit_listing()],
            knowledge_get=[_read()],
            knowledge_update_metadata=[_answer("Body")],
        )
    )
    args = ["--commit", COMMIT, "--body", "--repo", "widgets", "--note", "x"]
    code, out, _ = docs(capsys, "confirm", *args)
    assert code == 0 and out.startswith("1 sections where a1b2c3d4e5f6 changed only bodies;")
    (body,) = server.sent("knowledge.update_metadata")
    assert (body["source_uri"], body["confirm"]) == (
        "c.md",
        [{"section": "Body", "seen_commit": COMMIT}],
    )


def test_commit_returned_takes_marks_whose_code_is_back(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """`--returned` names the commit that was reverted, the mark's latest commit: the revert
    that brought the code back changes no mark's latest commit, so it matches nothing."""
    back = {"rows": [_listed("a.md", _mark("Back", parts=[_part("returned")]))], "checked": []}
    server = wired(
        ScriptedServer(
            knowledge_list=[back, back],
            knowledge_get=[_read()],
            knowledge_update_metadata=[_answer("Back")],
        )
    )
    args = ["--returned", "--repo", "widgets", "--note", "x"]
    code, out, _ = docs(capsys, "confirm", "--commit", COMMIT, *args)
    assert (code, out.splitlines()[0]) == (
        0,
        "1 sections where a1b2c3d4e5f6 changed code that is now back as the text describes "
        "it; each is confirmed with its own seen commit:",
    )
    assert server.sent("knowledge.update_metadata")[0]["confirm"][0]["section"] == "Back"
    code, out, _ = docs(capsys, "confirm", "--commit", OTHER, *args)
    assert (code, out.splitlines()[0].split(" where ")[0]) == (0, "0 sections")
    assert len(server.sent("knowledge.update_metadata")) == 1


def test_commit_reads_a_few_documents_at_a_time(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    uris = [f"d{i:02}.md" for i in range(20)]
    listing = {"rows": [_listed(u, _mark(u)) for u in uris], "checked": []}
    replies = [_answer(u) for u in uris]
    server = wired(ScriptedServer(knowledge_list=[listing], knowledge_update_metadata=replies))
    reading: set[str] = set()
    most = 0

    async def read(agent: Any, namespace: str, source_uri: str) -> dict[str, Any]:
        nonlocal most
        reading.add(source_uri)
        most = max(most, len(reading))
        await asyncio.sleep(0)
        reading.discard(source_uri)
        return _read()

    monkeypatch.setattr(cli_docs_marks, "_read", read)
    args = ["--commit", COMMIT, "--moved", "--repo", "widgets", "--note", "x"]
    assert docs(capsys, "confirm", *args)[0] == 0
    assert most == cli_docs_marks.READS_AT_ONCE
    assert [b["source_uri"] for b in server.sent("knowledge.update_metadata")] == uris


def test_commit_without_a_repository_is_a_usage_error(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(ScriptedServer())
    assert docs(capsys, "confirm", "--commit", COMMIT, "--moved", "--note", "x") == (
        2,
        "",
        "loom docs confirm: name the repository with --repo; this directory is not a checkout "
        "of one\n",
    )
    assert server.bodies == {}


def test_commit_leaves_out_documents_the_caller_cannot_write(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [_listed("a.md", _mark("A")), _listed("b.md", _mark("B"), namespace="docs")]
    mine = {"rows": [{"namespace": "docs", "role": "viewer", "status": "active"}]}
    server = wired(
        ScriptedServer(
            knowledge_list=[{"rows": rows, "checked": []}],
            namespace_list_mine=[mine],
            knowledge_get=[_read()],
            knowledge_update_metadata=[_answer("A")],
        )
    )
    args = ["--commit", COMMIT, "--moved", "--repo", "widgets", "--note", "x"]
    code, out, _ = docs(capsys, "confirm", *args)
    assert code == 1
    assert (
        "confirming this needs writer on docs; ask a writer of it, or an admin of it to grant "
        "you writer" in out.splitlines()
    )
    assert [b["namespace"] for b in server.sent("knowledge.get")] == ["team"]
    assert [b["source_uri"] for b in server.sent("knowledge.update_metadata")] == ["a.md"]


def test_commit_of_an_unknown_repository_exits_2(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    note = "nope: not checked: unknown to this server, or you cannot read it"
    unknown = {"repo": "nope", "state": "not_checked", "reason": "unknown", "note": note}
    wired(ScriptedServer(knowledge_list=[{"rows": [], "checked": [unknown]}] * 2))
    args = ["--commit", COMMIT, "--moved", "--repo", "nope", "--note", "x"]
    assert docs(capsys, "confirm", *args) == (2, note + "\n", "")
    assert docs(capsys, "confirm", *args, "--json") == (2, "", note + "\n")


@pytest.mark.parametrize(
    ("origin", "named"),
    [
        ("https://ci:made-up@git.example/acme/widgets.git", "https://git.example/acme/widgets.git"),
        ("git@git.example:acme/widgets.git", "git@git.example:acme/widgets.git"),
    ],
    ids=["url-with-user-info", "login-at-host"],
)
def test_commit_asks_for_and_names_the_checkouts_repository_without_its_origins_user_info(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    origin: str,
    named: str,
) -> None:
    """With no `--repo`, the checkout's origin names the repository. Fails when the
    `repo` sent to `knowledge.list` or `code.repos`, or the note printed for a repository
    the server does not know, holds the user info of the origin's URL, or when an origin
    in the `user@host:path` form is not sent as git prints it."""
    checkout(tmp_path / "widgets", origin, {"a.md": "# A\n"})
    monkeypatch.chdir(tmp_path / "widgets")
    server = wired(NoRepository())
    note = f"{named}: not checked: unknown to this server, or you cannot read it"
    code, out, err = docs(capsys, "confirm", "--commit", COMMIT, "--moved", "--note", "x")
    assert [b["repo"] for b in server.sent("knowledge.list")] == [named]
    assert [b["repo"] for b in server.sent("code.repos")] == [named]
    assert (code, out, err) == (2, note + "\n", "")
    assert not holds_user_info(server, out, err)


def test_outputs_are_catalogue_keys(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    args = ["knowledge:team/guide.md", "--section", "Refunds", "--seen", "a1b2c3d", "--note", "x"]
    # Not open: the mark is gone since the listing.
    wired(
        ScriptedServer(
            knowledge_get=[_read()],
            knowledge_update_metadata=[_answer(not_open=("Refunds",), outcome="unchanged")],
        )
    )
    assert docs(capsys, "confirm", *args) == (
        1,
        "[guide.md] Refunds: not confirmed; it has no open mark now (cleared, or its text "
        "changed since the listing); run loom docs stale\n",
        "",
    )
    # A conflict of the confirm prints the server's note as served.
    moved_on = "Not confirmed: Refunds changed again in bbbbbbbbbbbb. Read that change first."
    result = {"index": 0, "section": "Refunds", "result": "conflict", "latest_commit": OTHER}
    conflict = {
        "outcome": "conflict",
        "conflict": True,
        "note": moved_on,
        "confirm_results": [result],
    }
    wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[conflict]))
    assert docs(capsys, "confirm", *args) == (1, moved_on + "\n", "")
    # A conflict of the revision carries no note: the document changed since it was read.
    raced = {"outcome": "conflict", "conflict": True, "confirm_results": []}
    wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[raced]))
    assert docs(capsys, "confirm", *args) == (
        1,
        "[guide.md] Refunds: not confirmed; the document changed since it was read; run loom "
        "docs stale\n",
        "",
    )
    # A protected document asks the person at the terminal; a no changes nothing.
    shown = terminal(monkeypatch, "n", "yes")
    server = wired(
        ScriptedServer(
            knowledge_get=[_read(protected=True), _read(protected=True)],
            knowledge_update_metadata=[_answer("Refunds")],
        )
    )
    assert docs(capsys, "confirm", *args) == (1, "nothing was changed\n", "")
    assert server.sent("knowledge.update_metadata") == []
    assert docs(capsys, "confirm", *args) == (0, "confirmed [guide.md] Refunds\n", "")
    assert shown == ["guide.md is protected; confirm it as you? [y/N] "] * 2


def test_commit_json_prints_the_answers_of_the_calls_made_before_a_refusal(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [_listed("a.md", _mark("A")), _listed("b.md", _mark("B"))]
    refused = (403, {"detail": {"code": "FORBIDDEN", "message": "needs writer on team"}})
    wired(
        ScriptedServer(
            knowledge_list=[{"rows": rows, "checked": []}],
            knowledge_get=[_read(), _read()],
            knowledge_update_metadata=[_answer("A"), refused],
        )
    )
    args = ["--commit", COMMIT, "--moved", "--repo", "widgets", "--note", "x", "--json"]
    code, out, err = docs(capsys, "confirm", *args)
    assert (code, json.loads(out)) == (2, [_answer("A")])
    assert err.splitlines()[-1] == "loom docs confirm: needs writer on team (FORBIDDEN)"


def test_json_prints_the_answer_alone(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    answer = _answer("Refunds")
    wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[answer]))
    args = ["knowledge:team/guide.md", "--section", "Refunds", "--seen", "a1b2c3d", "--note", "x"]
    code, out, _ = docs(capsys, "confirm", *args, "--json")
    assert (code, json.loads(out)) == (0, answer)


def test_confirm_prints_the_notes_of_the_answer_it_reports_and_json_prints_none(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """The document form: fails when the lines made from an answer that names a field
    the server did not apply and a part it could not read are printed without those two
    lines on standard error, when they change standard output, or when `--json`, which
    prints the answer, prints a note."""
    args = ["guide.md", "--namespace", "team", "--section", "Refunds", "--seen", "a1b2c3d"]
    answer = _answer("Refunds", **NOTED)
    wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[answer]))
    assert docs(capsys, "confirm", *args, "--note", "x") == (
        0,
        "confirmed [guide.md] Refunds\n",
        NOTES,
    )
    wired(ScriptedServer(knowledge_get=[_read()], knowledge_update_metadata=[answer]))
    code, out, err = docs(capsys, "confirm", *args, "--note", "x", "--json")
    assert (code, err) == (0, "") and json.loads(out) == answer


def test_commit_prints_the_notes_of_the_listing_after_the_sections(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """`--commit` over two documents: the notes of the listing the sections were read
    from follow the list of sections, in text and under `--json`, whose answers are those
    of the confirms and not the listing's. Each document's report is followed by the
    notes of its own answer in text; under `--json` that answer is printed. Fails when
    the listing's notes are missing in either mode, or a confirm's in text."""
    rows = [_listed("a.md", _mark("A")), _listed("b.md", _mark("B"))]
    listed = [
        "2 sections where a1b2c3d moved the code; each is confirmed with its own seen commit:"
    ]
    listed += ["[a.md] A", "[b.md] B"]
    confirmed = ["confirmed [a.md] A", "confirmed [b.md] B"]
    args = ["--commit", COMMIT[:7], "--moved", "--repo", "widgets", "--note", "x"]

    def server(**noted: Any) -> ScriptedServer:
        return ScriptedServer(
            knowledge_list=[{"rows": rows, "checked": [], **NOTED}],
            knowledge_get=[_read(), _read()],
            knowledge_update_metadata=[_answer("A", **noted), _answer("B")],
        )

    wired(server())
    assert docs(capsys, "confirm", *args) == (0, "\n".join([*listed, *confirmed, ""]), NOTES)
    wired(server(degraded=["zz_other"]))
    code, out, err = docs(capsys, "confirm", *args)
    assert (code, out.splitlines()) == (0, [*listed, *confirmed])
    assert err == NOTES + "degraded: zz_other\n"
    wired(server(degraded=["zz_other"]))
    code, out, err = docs(capsys, "confirm", *args, "--json")
    assert (code, err) == (0, "\n".join([*listed, ""]) + NOTES)
    assert json.loads(out) == [_answer("A", degraded=["zz_other"]), _answer("B")]


def test_commit_of_an_unknown_repository_prints_the_notes_after_its_line(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """The exit for a repository the server does not know prints the listing's line for
    it: the listing's notes follow, in text and under `--json`."""
    note = "nope: not checked: unknown to this server, or you cannot read it"
    unknown = {"repo": "nope", "state": "not_checked", "reason": "unknown", "note": note}
    wired(ScriptedServer(knowledge_list=[{"rows": [], "checked": [unknown], **NOTED}] * 2))
    args = ["--commit", COMMIT, "--moved", "--repo", "nope", "--note", "x"]
    assert docs(capsys, "confirm", *args) == (2, note + "\n", NOTES)
    assert docs(capsys, "confirm", *args, "--json") == (2, "", note + "\n" + NOTES)


def test_a_repository_path_names_the_trunks_document(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    trunk = {
        "namespace": "widgets",
        "primary_namespace": "widgets",
        "readable": True,
        "documents": {"repo_id": "r1"},
    }
    branch = {**trunk, "namespace": "widgets-26-3"}
    owner = {"kind": "repository", "repo_path": "docs/auth.md", "repo_name": "widgets"}
    server = wired(
        ScriptedServer(
            code_repos=[{"repos": [trunk, branch]}],
            knowledge_get=[_read(text_owner=owner)],
            knowledge_update_metadata=[_answer("Refunds")],
        )
    )
    args = ["docs/auth.md", "--repo", "widgets", "--section", "Refunds", "--seen", "a1b2c3d"]
    assert docs(capsys, "confirm", *args, "--note", "x") == (
        0,
        "confirmed docs/auth.md › Refunds\n",
        "",
    )
    assert server.sent("code.repos")[0].get("repo") is None
    (body,) = server.sent("knowledge.update_metadata")
    assert (body["namespace"], body["source_uri"]) == ("widgets", "repo-doc:r1:docs/auth.md")
