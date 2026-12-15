"""`loom docs ls | cat | grep` (the Python SDK's commands) over a scripted server: grep's
output and exit codes, its pages and the context lines it does not print twice, a folder's
entries in path order, a document's raw text and numbered ranges, the knowledge address
of several namespaces, escaping on a terminal, and exit 2 on a server that does not
support what a command asked."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from loom import cli_docs_files

from server.knowledge.domain import doc_lines
from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.docs_cli import ScriptedServer, Wire, docs, wiring


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Wire:
    return wiring(monkeypatch, tmp_path)


def _docs(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    return docs(capsys, *args, "--namespace", "team")


def _line(n: int, text: str, uri: str = "a.md", **more: Any) -> dict[str, Any]:
    return {"namespace": "team", "source_uri": uri, "line": n, "text": text, **more}


def _page(*lines: dict[str, Any], cursor: str | None = None, scanned: int = 1) -> dict[str, Any]:
    return {
        "lines": list(lines),
        "truncated": cursor is not None,
        "scanned_documents": scanned,
        "next_cursor": cursor,
    }


def test_grep_prints_path_line_text_and_context_like_grep(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(
        ScriptedServer(
            knowledge_grep=[
                _page(
                    _line(2, "token here", context_before=["one"], context_after=["three"]),
                    _line(4, "token again", context_after=["five"]),
                    _line(9, "token far", context_before=["eight"]),
                    _line(1, "token: x", uri="https://host/b.md", context_after=["2"]),
                )
            ]
        )
    )
    code, out, err = _docs(capsys, "grep", "-i", "-E", "-C", "1", "tok(en)?", "docs/", "faq/")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "a.md-1-one",
        "a.md:2:token here",
        "a.md-3-three",
        "a.md:4:token again",
        "a.md-5-five",
        "--",
        "a.md-8-eight",
        "a.md:9:token far",
        "--",
        "https://host/b.md:1:token: x",
        "https://host/b.md-2-2",
        "",
    ]
    assert server.bodies["knowledge.grep"] == [
        {
            "org": "acme",
            "namespace": "team",
            "pattern": "tok(en)?",
            "mode": "regex",
            "uri_prefix": ["docs/", "faq/"],
            "ignore_case": True,
            "context": 1,
            "limit": 1000,
        }
    ]


def test_grep_exit_codes(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    wired(ScriptedServer(knowledge_grep=[_page(_line(1, "x"))]))
    assert _docs(capsys, "grep", "x")[0] == 0
    wired(ScriptedServer(knowledge_grep=[_page(scanned=12)]))
    assert _docs(capsys, "grep", "x") == (1, "", "")
    refusal = {
        "detail": {"code": "VALIDATION_FAILED", "message": "missing )", "reason": "bad_pattern"}
    }
    wired(ScriptedServer(knowledge_grep=[(422, refusal)]))
    assert _docs(capsys, "grep", "-E", "(") == (
        2,
        "",
        "loom docs grep: missing ) (bad_pattern)\n",
    )
    # A server without the op has no route for it.
    wired(ScriptedServer())
    assert _docs(capsys, "grep", "x") == (
        2,
        "",
        "this server does not support knowledge.grep; nothing was searched\n",
    )


def test_grep_follows_cursors_and_skips_context_already_printed(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(
        ScriptedServer(
            knowledge_grep=[
                _page(_line(1, "hit", context_after=["x"]), cursor="c1"),
                _page(cursor="c2", scanned=0),  # an empty page can be truncated
                # The page after a cursor may show again what the page before showed.
                _page(_line(3, "hit", context_before=["x"]), _line(4, "hit", uri="b.md")),
            ]
        )
    )
    code, out, _ = _docs(capsys, "grep", "-C", "1", "hit", "--limit", "5")
    assert code == 0
    assert out.split("\n") == ["a.md:1:hit", "a.md-2-x", "a.md:3:hit", "--", "b.md:4:hit", ""]
    sent = server.bodies["knowledge.grep"]
    assert [(b.get("cursor"), b["limit"]) for b in sent] == [(None, 5), ("c1", 4), ("c2", 4)]


def test_grep_stops_at_its_limit_and_says_so(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    wired(ScriptedServer(knowledge_grep=[_page(_line(1, "hit"), _line(2, "hit"), cursor="c1")]))
    code, out, err = _docs(capsys, "grep", "hit", "--limit", "2")
    assert (code, out) == (0, "a.md:1:hit\na.md:2:hit\n")
    assert err == (
        "loom docs grep: stopped after 2 lines; narrow the pattern or the prefix, or raise "
        "--limit\n"
    )
    wired(
        ScriptedServer(
            knowledge_grep=[_page(_line(1, "hit"), cursor="c1", scanned=3), _page(scanned=2)]
        )
    )
    code, out, _ = _docs(capsys, "grep", "hit", "--json")
    assert code == 0
    assert json.loads(out) == {
        "lines": [_line(1, "hit")],
        "scanned_documents": 5,
        "truncated": False,
    }


def _entry(prefix: str, documents: int, namespace: str = "team") -> dict[str, Any]:
    return {"namespace": namespace, "prefix": prefix, "documents": documents}


def _row(uri: str, namespace: str = "team") -> dict[str, Any]:
    return {
        "namespace": namespace,
        "source_uri": uri,
        "title": uri.upper(),
        "ingested_at": "2026-01-02T03:04:05Z",
    }


def test_ls_merges_folders_and_documents_in_path_order(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(
        ScriptedServer(
            knowledge_list=[
                {
                    "prefixes": [_entry("docs/adr/", 4)],
                    "rows": [_row("docs/adr0.md")],
                    "next_cursor": "c",
                },
                {
                    "prefixes": [],
                    "rows": [_row("docs/a.md"), _row("docs/other.md")],
                    "next_cursor": None,
                },
            ]
        )
    )
    code, out, err = _docs(capsys, "ls", "docs/")
    assert (code, err) == (0, "")
    assert out.split("\n") == ["docs/adr/", "docs/adr0.md", "docs/a.md", "docs/other.md", ""]
    sent = server.bodies["knowledge.list"]
    assert [(b["uri_prefix"], b["delimiter"], b["limit"], b.get("cursor")) for b in sent] == [
        (["docs/"], "/", 500, None),
        (["docs/"], "/", 500, "c"),
    ]
    wired(ScriptedServer(knowledge_list=[{"prefixes": [], "rows": [], "next_cursor": None}]))
    assert _docs(capsys, "ls", "empty/") == (1, "", "")


def test_ls_long_format(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    # A document's line is always five columns: a build one release behind sends neither
    # source field, and this one sends both as null for a document with none.
    rows = [
        _row("a.md"),
        {**_row("b.md"), "source_modified_at": None, "source_link": None},
        {
            **_row("c.md"),
            "source_modified_at": "2025-12-24T10:00:00Z",
            "source_link": "https://wiki.example.com/c",
        },
    ]
    page = {"prefixes": [_entry("adr/", 4)], "rows": rows, "next_cursor": None}
    wired(ScriptedServer(knowledge_list=[page]))
    assert _docs(capsys, "ls", "-l") == (
        0,
        "a.md\t2026-01-02T03:04:05Z\tA.MD\t\t\n"
        "adr/\t4 documents\n"
        "b.md\t2026-01-02T03:04:05Z\tB.MD\t\t\n"
        "c.md\t2026-01-02T03:04:05Z\tC.MD\t2025-12-24T10:00:00Z\thttps://wiki.example.com/c\n",
        "",
    )
    wired(ScriptedServer(knowledge_list=[page]))
    code, out, _ = _docs(capsys, "ls", "--json")
    assert (code, json.loads(out)) == (0, {"prefixes": page["prefixes"], "rows": page["rows"]})


def _listing(*rows: dict[str, Any], cursor: str | None = None, **more: Any) -> dict[str, Any]:
    return {"prefixes": [], "rows": list(rows), "next_cursor": cursor, **more}


def test_ls_sends_its_filters(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    server = wired(ScriptedServer(knowledge_list=[_listing(_row("docs/a.md"))]))
    filters = ("--tag", "adr", "--no-tag", "draft", "--no-tag", "generated")
    assert (
        _docs(capsys, "ls", "docs/", *filters, "--since", "2026-12-01", "--until", "2026-12-31")[0]
        == 0
    )
    sent = server.sent("knowledge.list")[0]
    assert {name: sent.get(name) for name in ("tags", "tags_none", "since", "until")} == {
        "tags": ["adr"],
        "tags_none": ["draft", "generated"],
        "since": "2026-12-01T00:00:00Z",
        "until": "2026-12-31T23:59:59Z",
    }
    assert (sent["uri_prefix"], sent["delimiter"], sent["limit"]) == (["docs/"], "/", 500)
    assert "tags_every" not in sent and "cursor" not in sent
    server = wired(ScriptedServer(knowledge_list=[_listing(_row("a.md"))]))
    _docs(capsys, "ls", "--all-tags", "a", "--all-tags", "b")
    sent = server.sent("knowledge.list")[0]
    assert (sent["tags"], sent["tags_every"]) == (["a", "b"], True)
    server = wired(ScriptedServer(knowledge_list=[_listing(_row("a.md"))]))
    _docs(capsys, "ls")
    filters_sent = {"tags", "tags_every", "tags_none", "since", "until", "order", "uri_prefix"}
    assert not filters_sent & set(server.sent("knowledge.list")[0])
    with pytest.raises(SystemExit) as refused:
        _docs(capsys, "ls", "--tag", "a", "--all-tags", "b")
    assert refused.value.code == 2
    # `ls` reads no field token: a word after the folder is not a second folder.
    with pytest.raises(SystemExit) as refused:
        _docs(capsys, "ls", "docs/", "tags_every=true")
    assert refused.value.code == 2


def test_ls_by_date_lists_documents_in_the_servers_order(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    pages = [_listing(_row("docs/b.md"), cursor="c"), _listing(_row("docs/a.md"))]
    server = wired(ScriptedServer(knowledge_list=pages))
    assert _docs(capsys, "ls", "docs/", "--order", "recent") == (0, "docs/b.md\ndocs/a.md\n", "")
    sent = server.sent("knowledge.list")
    assert [(b["order"], b["uri_prefix"], b.get("cursor")) for b in sent] == [
        ("recent", ["docs/"], None),
        ("recent", ["docs/"], "c"),
    ]
    # The operation refuses an order beside a delimiter: the list by date has no folder.
    assert not any("delimiter" in b for b in sent)
    # The operation's own order is sent when the flag names it.
    server = wired(ScriptedServer(knowledge_list=[_listing(_row("b.md"), _row("a.md"))]))
    assert _docs(capsys, "ls", "--order", "ingested")[1] == "b.md\na.md\n"
    (sent_one,) = server.sent("knowledge.list")
    assert sent_one["order"] == "ingested" and "delimiter" not in sent_one
    rows = [_row("b.md"), _row("a.md")]
    wired(ScriptedServer(knowledge_list=[_listing(*rows)]))
    code, out, _ = _docs(capsys, "ls", "--order", "recent", "--json")
    assert (code, json.loads(out)) == (0, {"prefixes": [], "rows": rows})


def test_ls_a_filter_the_server_ignored_exits_2(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    # A server a release behind lists every document and names the filter it left out.
    answer = _listing(_row("a.md"), ignored_args=["tags_none"])
    for more in ((), ("--json",)):
        wired(ScriptedServer(knowledge_list=[answer]))
        assert _docs(capsys, "ls", "--no-tag", "x", *more) == (
            2,
            "",
            "this server does not support tags_none; nothing was listed\n",
        )


def test_ls_prints_degraded_notes_once(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    def pages() -> list[dict[str, Any]]:
        note = ["namespace zeta could not be read"]
        return [
            _listing(_row("a.md"), cursor="c", degraded=note),
            _listing(_row("b.md"), degraded=note),
        ]

    wired(ScriptedServer(knowledge_list=pages()))
    assert _docs(capsys, "ls") == (
        0,
        "a.md\nb.md\n",
        "degraded: namespace zeta could not be read\n",
    )
    wired(ScriptedServer(knowledge_list=pages()))
    code, out, err = _docs(capsys, "ls", "--json")
    assert (code, err) == (0, "degraded: namespace zeta could not be read\n")
    assert json.loads(out) == {"prefixes": [], "rows": [_row("a.md"), _row("b.md")]}


def test_grep_prints_the_notes_of_every_page_once(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Two pages that name the same part: each line once, after the matches and the line
    that says the search stopped, in text and under `--json`, whose object the command
    builds. Fails when a line is missing, repeated for each page or printed between the
    matches, or when the notes change standard output."""

    def pages(**noted: Any) -> list[dict[str, Any]]:
        more = {"degraded": ["zz_part", "zz_other"]} if noted else {}
        return [
            {**_page(_line(1, "hit"), cursor="c1"), **noted},
            {**_page(_line(2, "hit"), cursor="c2"), **more},
        ]

    stopped = cli_docs_files.CLI_TEXT["cli.files.grep_stopped"].format(n=2) + "\n"
    for mode in ((), ("--json",)):
        wired(ScriptedServer(knowledge_grep=pages()))
        code, plain, err = _docs(capsys, "grep", "hit", "--limit", "2", *mode)
        assert (code, err) == (0, "" if mode else stopped)
        wired(ScriptedServer(knowledge_grep=pages(**NOTED)))
        assert _docs(capsys, "grep", "hit", "--limit", "2", *mode) == (
            0,
            plain,
            err + NOTES + "degraded: zz_other\n",
        )


def test_a_refused_field_is_named(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    refusal = {
        "detail": {
            "code": "VALIDATION_FAILED",
            "message": "Input validation failed",
            "errors": [
                {"loc": ["context"], "msg": "Input should be less than or equal to 3"},
                {"loc": ["uri_prefix", 0], "msg": "red \x1b[31m"},
            ],
        }
    }
    wired(ScriptedServer(knowledge_grep=[(422, refusal)]))
    assert _docs(capsys, "grep", "x") == (
        2,
        "",
        "loom docs grep: Input validation failed (VALIDATION_FAILED)\n"
        "  context: Input should be less than or equal to 3\n"
        "  uri_prefix.0: red \\x1b[31m\n",
    )


def test_ls_stops_after_its_entry_bound(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cli_docs_files, "LS_MAX_ENTRIES", 2)
    rows = [_row("a.md"), _row("b.md"), _row("c.md")]
    wired(ScriptedServer(knowledge_list=[{"prefixes": [], "rows": rows, "next_cursor": "c"}]))
    assert _docs(capsys, "ls") == (
        0,
        "a.md\nb.md\n",
        "loom docs ls: stopped after 2 entries; list a deeper prefix\n",
    )


def test_ls_ignored_delimiter_exits_2(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    # A server a release behind lists by time and names the field it did not apply.
    answer = {"rows": [_row("docs/a/b.md")], "next_cursor": None, "ignored_args": ["delimiter"]}
    wired(ScriptedServer(knowledge_list=[answer]))
    assert _docs(capsys, "ls", "docs/") == (
        2,
        "",
        "this server does not support delimiter; nothing was listed\n",
    )


def _got(content: str, line_count: int | None = None, **more: Any) -> dict[str, Any]:
    return {
        "found": True,
        "source_uri": "a.md",
        "content": content,
        "line_count": line_count,
        **more,
    }


def test_cat_prints_raw_text_numbered_ranges_and_exit_codes(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(ScriptedServer(knowledge_get=[_got("one\r\ntwo")]))
    assert _docs(capsys, "cat", "a.md") == (0, "one\r\ntwo\n", "")
    assert "lines" not in server.bodies["knowledge.get"][0]
    server = wired(ScriptedServer(knowledge_get=[_got("two\nthree", 5)]))
    assert _docs(capsys, "cat", "a.md", "--lines", "2:3", "-n") == (
        0,
        "a.md:2:two\na.md:3:three\n",
        "",
    )
    assert server.bodies["knowledge.get"][0]["lines"] == {"start": 2, "end": 3}
    # `A:` reads to the end, numbering from A; an empty line is a line.
    wired(ScriptedServer(knowledge_get=[_got("\nfive", 5)]))
    assert _docs(capsys, "cat", "a.md", "--lines", "4:") == (0, "\nfive\n", "")
    # The document exists, the range holds no line: 1. An empty document: 1.
    wired(ScriptedServer(knowledge_get=[_got("", 5)]))
    assert _docs(capsys, "cat", "a.md", "--lines", "9") == (1, "", "")
    wired(ScriptedServer(knowledge_get=[_got("")]))
    assert _docs(capsys, "cat", "a.md") == (1, "", "")
    # No such document, or one the caller cannot read: 2.
    wired(ScriptedServer(knowledge_get=[{"found": False, "line_count": None}]))
    assert _docs(capsys, "cat", "gone.md", "-n") == (
        2,
        "",
        "loom docs cat: gone.md: no such document\n",
    )


def test_cat_of_a_replaced_address_names_its_replacer(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    def renamed(**replacer: Any) -> dict[str, Any]:
        return {"found": False, "source_uri": "old.md", "replaced_by": replacer}

    mine = {"readable": True, "namespace": "team", "source_uri": "new.md", "title": "New"}
    wired(ScriptedServer(knowledge_get=[renamed(**mine)]))
    assert _docs(capsys, "cat", "old.md") == (
        2,
        "",
        "loom docs cat: old.md: replaced by new.md: read that one instead\n",
    )
    other = {**mine, "namespace": "ops"}
    wired(ScriptedServer(knowledge_get=[renamed(**other)]))
    assert _docs(capsys, "cat", "old.md", "-n")[2] == (
        "loom docs cat: old.md: replaced by knowledge:ops/new.md: read that one instead\n"
    )
    wired(ScriptedServer(knowledge_get=[renamed(**mine)]))
    assert _docs(capsys, "cat", "old.md", "--turns") == (
        2,
        "",
        "loom docs cat: old.md: replaced by new.md: read that one instead\n",
    )
    wired(ScriptedServer(knowledge_get=[renamed(readable=False)]))
    assert _docs(capsys, "cat", "old.md")[2] == (
        "loom docs cat: old.md: replaced by a document you cannot read\n"
    )
    wired(ScriptedServer(knowledge_get=[renamed(**mine)]))
    code, out, err = _docs(capsys, "cat", "old.md", "--json")
    assert (code, json.loads(out)["replaced_by"], err) == (2, mine, "")


def test_cat_of_an_address_only_the_callers_draft_holds_is_no_such_document(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """An agent token's own new document waits as a draft: `knowledge.get` answers the
    draft and no document, which `cat` reads as no such document, with or without
    `--lines` and `--json`. Fails when the answer is taken for a replaced address."""
    held = {"found": False, "source_uri": "new.md", "your_draft": {"state": "open"}}
    missing = "loom docs cat: new.md: no such document\n"
    for more in ((), ("-n",), ("--json",)):
        wired(ScriptedServer(knowledge_get=[held]))
        assert _docs(capsys, "cat", "new.md", *more) == (2, "", missing)


def test_cat_pages_by_the_servers_line_bound(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli_docs_files.CAT_PAGE_LINES == doc_lines.LINES_MAX
    first = "\n".join(f"l{i}" for i in range(1, cli_docs_files.CAT_PAGE_LINES + 1))
    server = wired(ScriptedServer(knowledge_get=[_got(first, 2001), _got("l2001", 2001)]))
    code, out, _ = _docs(capsys, "cat", "a.md", "-n")
    assert code == 0
    assert out.split("\n")[-2:] == ["a.md:2001:l2001", ""]
    assert [b["lines"] for b in server.bodies["knowledge.get"]] == [
        {"start": 1, "end": 2000},
        {"start": 2001, "end": 4000},
    ]


def test_cat_prints_the_notes_after_the_text_and_json_prints_none(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """The whole document: fails when the text of an answer that names a field the
    server did not apply and a part it could not read is printed without those two lines
    on standard error, when an empty document drops them, when they change standard
    output or the exit code, or when `--json`, which prints the answer, prints a note."""
    wired(ScriptedServer(knowledge_get=[_got("one\ntwo")]))
    assert _docs(capsys, "cat", "a.md") == (0, "one\ntwo\n", "")
    wired(ScriptedServer(knowledge_get=[_got("one\ntwo", **NOTED)]))
    assert _docs(capsys, "cat", "a.md") == (0, "one\ntwo\n", NOTES)
    wired(ScriptedServer(knowledge_get=[_got("", **NOTED)]))
    assert _docs(capsys, "cat", "a.md") == (1, "", NOTES)
    wired(ScriptedServer(knowledge_get=[_got("one\ntwo", **NOTED)]))
    code, out, err = _docs(capsys, "cat", "a.md", "--json")
    assert (code, err) == (0, "") and json.loads(out) == _got("one\ntwo", **NOTED)


def test_cat_lines_prints_the_notes_of_every_page_once_after_the_last_line(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """`-n` over two pages that name the same part: each line once, after the last line
    of the document. Under `--json` the first page's answer is printed and no note.
    Fails when a line is repeated for each page or printed between the pages."""
    first = "\n".join(f"l{i}" for i in range(1, cli_docs_files.CAT_PAGE_LINES + 1))

    def pages(**noted: Any) -> list[dict[str, Any]]:
        more = {"degraded": ["zz_part", "zz_other"]} if noted else {}
        return [_got(first, 2001, **noted), _got("l2001", 2001, **more)]

    wired(ScriptedServer(knowledge_get=pages()))
    code, plain, err = _docs(capsys, "cat", "a.md", "-n")
    assert (code, err) == (0, "") and plain.endswith("a.md:2001:l2001\n")
    wired(ScriptedServer(knowledge_get=pages(**NOTED)))
    assert _docs(capsys, "cat", "a.md", "-n") == (0, plain, NOTES + "degraded: zz_other\n")
    wired(ScriptedServer(knowledge_get=pages(**NOTED)))
    code, out, err = _docs(capsys, "cat", "a.md", "-n", "--json")
    assert (code, err) == (0, "") and json.loads(out) == pages(**NOTED)[0]


def test_cat_of_a_replaced_address_prints_the_notes_before_the_replacer(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """A deleted address a live document replaces ends in a line made from the answer:
    the answer's notes come before it, and under `--json`, which prints the answer,
    there is none. Fails when the notes are missing or follow the line."""
    replacer = {"readable": True, "namespace": "team", "source_uri": "new.md", "title": "New"}
    renamed = {"found": False, "source_uri": "old.md", "replaced_by": replacer, **NOTED}
    names = "loom docs cat: old.md: replaced by new.md: read that one instead\n"
    for more in ((), ("-n",)):
        wired(ScriptedServer(knowledge_get=[renamed]))
        assert _docs(capsys, "cat", "old.md", *more) == (2, "", NOTES + names)
    wired(ScriptedServer(knowledge_get=[renamed]))
    code, out, err = _docs(capsys, "cat", "old.md", "--json")
    assert (code, err) == (2, "") and json.loads(out) == renamed


def test_cat_lines_prints_the_notes_of_the_pages_read_when_a_later_page_ends_the_read(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """The document is deleted or replaced between two pages: the notes of the page
    printed come before the line that ends the read. Fails when that page loses them."""
    first = "\n".join(f"l{i}" for i in range(1, cli_docs_files.CAT_PAGE_LINES + 1))
    replacer = {"readable": True, "namespace": "team", "source_uri": "new.md", "title": "New"}
    renamed = {"found": False, "replaced_by": replacer, "degraded": ["zz_part", "zz_other"]}
    replaced = "loom docs cat: a.md: replaced by new.md: read that one instead\n"
    for gone, ends in (
        ({"found": False, "line_count": None}, "loom docs cat: a.md: no such document\n"),
        (renamed, "degraded: zz_other\n" + replaced),
    ):
        wired(ScriptedServer(knowledge_get=[_got(first, 2001, **NOTED), gone]))
        code, out, err = _docs(capsys, "cat", "a.md", "-n")
        assert code == 2 and out.endswith("a.md:2000:l2000\n")
        assert err == NOTES + ends


def test_cat_ignored_lines_exits_2(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    wired(ScriptedServer(knowledge_get=[_got("whole\ntext", None, ignored_args=["lines"])]))
    assert _docs(capsys, "cat", "a.md", "--lines", "1:1") == (
        2,
        "",
        "this server does not support lines; nothing was printed\n",
    )


def test_multi_namespace_paths_use_the_knowledge_address_and_cat_reads_it(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(
        ScriptedServer(
            knowledge_grep=[_page(_line(1, "hit"), {**_line(2, "hit"), "namespace": "zeta"})],
            knowledge_list=[
                {
                    "prefixes": [_entry("adr/", 1, "zeta")],
                    "rows": [_row("a.md")],
                    "next_cursor": None,
                }
            ],
        )
    )
    code, out, _ = _docs(capsys, "grep", "hit", "--in", "zeta")
    assert out == "knowledge:team/a.md:1:hit\nknowledge:zeta/a.md:2:hit\n"
    assert server.bodies["knowledge.grep"][0]["namespaces"] == ["zeta"]
    code, out, _ = _docs(capsys, "ls", "--in", "zeta")
    assert out == "knowledge:team/a.md\nknowledge:zeta/adr/\n"
    server = wired(ScriptedServer(knowledge_get=[_got("hit", 1)]))
    assert _docs(capsys, "cat", "knowledge:zeta/a.md", "-n") == (
        0,
        "knowledge:zeta/a.md:1:hit\n",
        "",
    )
    sent = server.bodies["knowledge.get"][0]
    assert (sent["namespace"], sent["source_uri"]) == ("zeta", "a.md")


def test_control_characters_are_escaped_only_on_a_terminal(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hostile = "red \x1b[31m\ttab\x07"
    wired(ScriptedServer(knowledge_grep=[_page(_line(1, hostile, uri="a\x1b.md"))]))
    assert _docs(capsys, "grep", "red")[1] == f"a\x1b.md:1:{hostile}\n"
    monkeypatch.setattr("sys.stdout.isatty", lambda: True)
    wired(ScriptedServer(knowledge_grep=[_page(_line(1, hostile, uri="a\x1b.md"))]))
    assert _docs(capsys, "grep", "red")[1] == "a\\x1b.md:1:red \\x1b[31m\ttab\\x07\n"
    wired(ScriptedServer(knowledge_get=[_got("a\x1b\nb\tc\n")]))
    assert _docs(capsys, "cat", "a.md")[1] == "a\\x1b\nb\tc\n"


MEETING_TEXT = "Ben: I think latency is fine.\nAnd memory too.\n\nBen: picking up where we stopped."


def _turn(n: int, start: int, end: int, ms: int | None, **more: Any) -> dict[str, Any]:
    return {
        "turn_id": n,
        "speaker": "Ben",
        "offset_start_ms": ms,
        "offset_end_ms": None,
        "recording_file": 1,
        "said_at": None,
        "permalink": "",
        "char_start": start,
        "char_end": end,
        **more,
    }


def _discussion(
    turns: list[dict[str, Any]], cursor: str | None = None, **more: Any
) -> dict[str, Any]:
    return {
        "kind": "meeting",
        "title": "Weekly",
        "time_precision": "turn",
        "recording_link": None,
        "recording_files": 1,
        "turns": turns,
        "next_turns_cursor": cursor,
        **more,
    }


def test_cat_turns_lists_a_meetings_turns_page_by_page(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    first = _turn(1, 0, 45, 754_000, said_at="2026-11-03T14:12:34Z")
    later = _turn(2, 47, 80, 5000, recording_file=2, said_at="2026-11-03T14:20:00Z")
    link = "https://zoom.us/rec/share/abc"
    pages = [
        {
            **_got(MEETING_TEXT),
            "discussion": _discussion([first], "c1", recording_link=link, recording_files=2),
        },
        {
            **_got(MEETING_TEXT),
            "discussion": _discussion([later], recording_link=link, recording_files=2),
        },
    ]
    server = wired(ScriptedServer(knowledge_get=pages))
    code, out, err = _docs(capsys, "cat", "a.md", "--turns")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        f"Ben · 12:34 into recording 1 of 2 · 2026-11-03 14:12 UTC · {link} (opens at the start)",
        "  Ben: I think latency is fine. And memory too.",
        "Ben · 0:05 into recording 2 of 2 · 2026-11-03 14:20 UTC",
        "  Ben: picking up where we stopped.",
        "",
    ]
    bodies = server.bodies["knowledge.get"]
    assert [(b.get("include_turns"), b.get("turns_cursor")) for b in bodies] == [
        (True, None),
        (True, "c1"),
    ]


def test_cat_turns_of_a_chat_links_each_message(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    text = "Ana: shipping Friday"
    message = _turn(
        1,
        0,
        len(text),
        None,
        speaker="Ana",
        recording_file=0,
        said_at="2026-12-03T09:41:00Z",
        permalink="https://acme.slack.com/archives/C0123/p1701596460000100",
    )
    page = {**_got(text), "discussion": _discussion([message], kind="chat", recording_files=0)}
    wired(ScriptedServer(knowledge_get=[page]))
    assert _docs(capsys, "cat", "a.md", "--turns") == (
        0,
        "Ana · 2026-12-03 09:41 UTC · https://acme.slack.com/archives/C0123/p1701596460000100\n"
        "  Ana: shipping Friday\n",
        "",
    )


def test_cat_turns_exit_codes(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    assert _docs(capsys, "cat", "a.md", "--turns", "--lines", "1:2") == (
        2,
        "",
        "loom docs cat: --turns takes no --lines or -n\n",
    )
    section = {**_got(MEETING_TEXT), "discussion": _discussion([], time_precision="section")}
    wired(ScriptedServer(knowledge_get=[section]))
    assert _docs(capsys, "cat", "a.md", "--turns") == (
        1,
        "",
        "loom docs cat: a.md: no turns (time_precision: section)\n",
    )
    wired(ScriptedServer(knowledge_get=[{**_got("plain"), "discussion": None}]))
    assert _docs(capsys, "cat", "a.md", "--turns") == (
        1,
        "",
        "loom docs cat: a.md: not a meeting or chat document\n",
    )
    wired(ScriptedServer(knowledge_get=[_got(MEETING_TEXT, None, ignored_args=["include_turns"])]))
    assert _docs(capsys, "cat", "a.md", "--turns") == (
        2,
        "",
        "this server does not support include_turns; nothing was printed\n",
    )
