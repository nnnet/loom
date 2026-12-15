"""`loom docs search` (the Python SDK's command) over a scripted server: each flag as the
operation's field, every other field as a `name=value` token, what is refused before any
request, a hit's block of lines, the rank line, the scores of `--explain`, the lines after
the hits, the exit codes, and escaping on a terminal."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from loom import cli_docs_search

from server.knowledge.api.models_knowledge import KnowledgeListInput, KnowledgeSearchInput
from tests.unit.docs_cli import ScriptedServer, Wire, docs, wiring

SEARCH = "knowledge.search"
# What `agent.call` adds to every body beside `org` and `namespace`.
IDENTITY = ("agent", "user_id", "session_id", "run_id")


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Wire:
    return wiring(monkeypatch, tmp_path)


def _docs(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    return docs(capsys, *args, "--namespace", "team")


def _hit(uri: str = "a.md", content: str = "text", **more: Any) -> dict[str, Any]:
    """A hit as the operation answers one for a document with no date, link or locator."""
    return {
        "namespace": "team",
        "source_uri": uri,
        "chunk_idx": 0,
        "content": content,
        "tags": [],
        "distance": 0.188,
        "similarity": 0.812,
        "ingested_at": "2026-01-02T03:04:05Z",
        "title": "",
        "source_link": None,
        "source_modified_at": None,
        "locator": None,
        "synced_from": None,
        **more,
    }


def _answer(*hits: dict[str, Any], **more: Any) -> dict[str, Any]:
    return {"results": list(hits), "embedding_model": "fake", **more}


def _sent(server: ScriptedServer) -> dict[str, Any]:
    """The one search body the server got, without the identity `agent.call` adds."""
    (body,) = server.sent(SEARCH)
    return {name: value for name, value in body.items() if name not in IDENTITY}


def _search(
    wired: Wire, capsys: pytest.CaptureFixture[str], answer: dict[str, Any], *args: str
) -> tuple[ScriptedServer, tuple[int, str, str]]:
    server = wired(ScriptedServer(knowledge_search=[answer]))
    return server, _docs(capsys, "search", *args)


def test_search_sends_each_flag_as_the_operations_field(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    flags = ("--top-k", "3", "--tag", "adr", "--tag", "security", "--since", "2026-12-01")
    more = ("--folder", "docs/", "--folder", "faq/", "--exact", "ERR_42", "--cursor", "c1")
    server, _ = _search(
        wired,
        capsys,
        _answer(_hit()),
        "token validation",
        *flags,
        "--until",
        "2026-12-31T12:00:00+01:00",
        *more,
    )
    assert _sent(server) == {
        "org": "acme",
        "namespace": "team",
        "query": "token validation",
        "top_k": 3,
        "tags": ["adr", "security"],
        "since": "2026-12-01T00:00:00Z",
        "until": "2026-12-31T12:00:00+01:00",
        "uri_prefix": ["docs/", "faq/"],
        "contains": "ERR_42",
        "cursor": "c1",
    }
    # A day given as the end of a range is that day's last second.
    server, _ = _search(wired, capsys, _answer(_hit()), "q", "--until", "2026-12-31")
    assert _sent(server)["until"] == "2026-12-31T23:59:59Z"
    server, _ = _search(wired, capsys, _answer(_hit()), "q", "--all-tags", "a", "--all-tags", "b")
    sent = _sent(server)
    assert (sent["tags"], sent["tags_every"]) == (["a", "b"], True)
    server, _ = _search(wired, capsys, _answer(_hit()), "q")
    assert _sent(server) == {"org": "acme", "namespace": "team", "query": "q"}
    with pytest.raises(SystemExit) as refused:
        _docs(capsys, "search", "q", "--tag", "a", "--all-tags", "b")
    assert refused.value.code == 2


def test_an_order_by_date_is_sent_in_lexical_mode(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server, _ = _search(wired, capsys, _answer(_hit()), "q", "--order", "recent")
    sent = _sent(server)
    assert (sent["order"], sent["search_mode"]) == ("recent", "lexical")
    # A mode the caller names is sent as given: the server decides.
    answer = _answer(_hit())
    server, _ = _search(wired, capsys, answer, "q", "search_mode=hybrid", "--order", "recent")
    assert _sent(server)["search_mode"] == "hybrid"
    server, _ = _search(wired, capsys, _answer(_hit()), "q", "--order", "relevance")
    assert not {"order", "search_mode"} & set(_sent(server))
    server, _ = _search(wired, capsys, _answer(_hit()), "q", "order=recent")
    sent = _sent(server)
    assert (sent["order"], sent["search_mode"]) == ("recent", "lexical")


def test_search_takes_any_other_field_as_a_token(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    # The tokens stand before `--namespace team --org acme`: a token typed before a
    # later option is taken.
    tokens = ("brute_force=true", "match=all", "formats=sql", "formats=toml", "rerank=none")
    server, (code, _, err) = _search(
        wired, capsys, _answer(_hit()), "q", *tokens, "namespaces=zeta"
    )
    assert (code, err) == (0, "")
    assert _sent(server) == {
        "org": "acme",
        "namespace": "team",
        "query": "q",
        "brute_force": True,
        "match": "all",
        "formats": ["sql", "toml"],
        "rerank": "none",
        "namespaces": ["zeta"],
    }
    covered = _answer(_hit(), coverage={"summary": "As recorded then.", "gaps": []})
    server, _ = _search(wired, capsys, covered, "q", "known_as_of=2026-11-01T00:00:00Z")
    assert _sent(server)["known_as_of"] == "2026-11-01T00:00:00Z"
    assert "namespaces" not in _sent(server)


@pytest.mark.parametrize(
    ("args", "field"),
    [
        (("--top-k", "3", "top_k=4"), "top_k"),
        (("--tag", "a", "tags=b"), "tags"),
        (("query=x",), "query"),
        (("namespace=other",), "namespace"),
        (("org=other",), "org"),
        (("--order", "recent", "order=relevance"), "order"),
        # The default order is sent as no field, and is still the flag's to set.
        (("--order", "relevance", "order=recent"), "order"),
        (("live_sources:=[]",), "live_sources"),
    ],
)
def test_a_field_set_twice_or_not_read_here_is_refused_before_any_request(
    wired: Wire, capsys: pytest.CaptureFixture[str], args: tuple[str, ...], field: str
) -> None:
    server, (code, out, err) = _search(wired, capsys, _answer(_hit()), "q", *args)
    assert (code, out) == (2, "")
    assert err.startswith(f"loom docs search: {field} ") and err.count("\n") == 1
    assert server.sent(SEARCH) == []


def test_a_token_the_operation_does_not_take_is_a_usage_error(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(ScriptedServer(knowledge_search=[_answer(_hit())]))
    with pytest.raises(SystemExit) as refused:
        _docs(capsys, "search", "q", "brute_forse=true")
    assert refused.value.code == 2
    assert "brute_forse" in capsys.readouterr().err
    assert server.sent(SEARCH) == []


def test_the_bodies_pass_the_operations_input_models(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    flags = ("--top-k", "3", "--tag", "adr", "--tag", "security", "--since", "2026-12-01")
    more = ("--folder", "docs/", "--exact", "ERR_42", "--order", "recent", "--cursor", "c1")
    server, _ = _search(
        wired, capsys, _answer(_hit()), "token validation", *flags, "--until", "2026-12-31", *more
    )
    searched = KnowledgeSearchInput.model_validate(server.sent(SEARCH)[0])
    # The day bounds are times with an offset, as the operation requires.
    assert searched.since is not None and searched.since.utcoffset() is not None
    assert searched.until is not None and searched.until.isoformat() == "2026-12-31T23:59:59+00:00"
    assert (searched.order, searched.search_mode, searched.top_k) == ("recent", "lexical", 3)
    server = wired(
        ScriptedServer(knowledge_list=[{"prefixes": [], "rows": [], "next_cursor": None}])
    )
    filters = ("--tag", "adr", "--no-tag", "draft", "--since", "2026-12-01")
    _docs(capsys, "ls", "docs/", *filters, "--until", "2026-12-31")
    listed = KnowledgeListInput.model_validate(server.sent("knowledge.list")[0])
    assert (listed.tags, listed.tags_none, listed.delimiter) == (["adr"], ["draft"], "/")
    assert listed.since is not None and listed.since.isoformat() == "2026-12-01T00:00:00+00:00"
    assert listed.until is not None and listed.until.utcoffset() is not None


def test_search_prints_each_hit_with_its_source_date_and_excerpt(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    passage = (
        "Tokens are validated at the edge.\n   \n"
        "A token that fails the check is refused.\nThe refusal names no id.\nFourth.\nFifth.\n"
    )
    hits = [
        _hit(
            "docs/adr/0001.md",
            passage,
            title="Token validation",
            source_modified_at="2026-11-30T09:12:00Z",
            section="Security > Tokens",
            revision=3,
            locator={"line_start": 10, "line_end": 24},
            synced_from={"name": "wiki", "document_id": "p1"},
            source_link="https://wiki.example.com/adr/1",
        ),
        # Another namespace's hit is named by its knowledge address; a document with no
        # date of its own shows its write time; no where line without a place or a link.
        _hit(
            "runbooks/rollback.md",
            "Roll back by redeploying the previous tag.",
            namespace="zeta",
            ingested_at="2026-10-02T08:00:00Z",
        ),
        _hit("deck.pdf", "x" * 200, format="pdf", locator={"page_start": 2, "page_end": 3}),
        _hit(
            "conf.toml",
            "the whole chunk",
            span="port = 7777",
            locator={"key_path": "server.port", "line_start": 3, "line_end": 3},
        ),
    ]
    _, (code, out, err) = _search(wired, capsys, _answer(*hits), "token validation")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "docs/adr/0001.md\t2026-11-30T09:12:00Z\tToken validation",
        "  Security > Tokens  revision 3, lines 10-24  from wiki  https://wiki.example.com/adr/1",
        "    Tokens are validated at the edge.",
        "    A token that fails the check is refused.",
        "    The refusal names no id. …",
        "knowledge:zeta/runbooks/rollback.md\t2026-10-02T08:00:00Z\t",
        "    Roll back by redeploying the previous tag.",
        "deck.pdf\t2026-01-02T03:04:05Z\t",
        "  pages 2-3",
        "    " + "x" * 160 + "…",
        "conf.toml\t2026-01-02T03:04:05Z\t",
        "  key server.port",
        "    port = 7777",
        "",
    ]


@pytest.mark.parametrize(
    ("hit", "place"),
    [
        ({"format": "pptx", "locator": {"page_start": 4, "page_end": 4}}, "slide 4"),
        ({"format": "pptx", "locator": {"page_start": 2, "page_end": 3}}, "slides 2-3"),
        ({"format": "pdf", "locator": {"page_start": 7}}, "page 7"),
        ({"locator": {"sheet": "Orders", "row_start": 2, "row_end": 40}}, "Orders, rows 2-40"),
        ({"locator": {"row_start": 5, "row_end": 5}}, "row 5"),
        ({"locator": {"line_start": 9}}, "line 9"),
        ({"locator": None}, ""),
        ({}, ""),
    ],
)
def test_a_hits_place_is_read_from_its_locator(hit: dict[str, Any], place: str) -> None:
    assert cli_docs_search._where(hit) == place


def test_a_meeting_or_chat_hit_says_who_spoke_where_and_when(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a transcript hit prints no speakers, offset or UTC time, lists more
    than three names, or when a hit of a meeting with no turn placed prints an empty
    line."""
    first = {"speaker": "Ben", "said_at": "2026-11-03T14:12:05+00:00", "char_start": 0}
    meeting = {
        "kind": "meeting",
        "time_precision": "turn",
        "speakers": ["Ben", "Ana", "Cy", "Dee", "Eli"],
        "offset_text": "12:34 into the recording",
        "turns": [first],
    }
    chat = {"kind": "chat", "time_precision": "turn", "speakers": ["Ana"], "turns": [first]}
    bare = {"kind": "meeting", "time_precision": "section", "speakers": [], "turns": []}
    hits = [
        _hit("zoom://m/1", "Ben: drop the cache", discussion=meeting),
        _hit("slack://t/1", "Ana: agreed", discussion=chat),
        _hit("zoom://m/2", "no map yet", discussion=bare),
    ]
    _, (code, out, _) = _search(wired, capsys, _answer(*hits), "cache")
    assert code == 0
    assert out.split("\n")[:8] == [
        "zoom://m/1\t2026-01-02T03:04:05Z\t",
        "  Ben, Ana, Cy and 2 more · 12:34 into the recording · 2026-11-03 14:12 UTC",
        "    Ben: drop the cache",
        "slack://t/1\t2026-01-02T03:04:05Z\t",
        "  Ana · 2026-11-03 14:12 UTC",
        "    Ana: agreed",
        "zoom://m/2\t2026-01-02T03:04:05Z\t",
        "    no map yet",
    ]


def test_a_hit_at_a_record_time_says_when_it_was_recorded_and_what_happened_since(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    hits = [
        _hit(
            "a.md",
            section="Intro",
            since="changed",
            recorded_at="2026-10-30T08:00:00Z",
            restored_since=True,
            source_link="https://wiki.example.com/a",
        ),
        _hit("b.md", since="current", recorded_at="2026-10-30T09:00:00Z"),
    ]
    coverage = {"complete": True, "summary": "As recorded then.", "gaps": []}
    answer = _answer(*hits, coverage=coverage)
    _, (code, out, _) = _search(wired, capsys, answer, "q", "known_as_of=2026-11-01T00:00:00Z")
    assert code == 0
    assert out.split("\n")[:6] == [
        "a.md\t2026-01-02T03:04:05Z\t",
        "  Intro  recorded 2026-10-30T08:00:00Z  changed since  may have been deleted then  "
        "https://wiki.example.com/a",
        "    text",
        "b.md\t2026-01-02T03:04:05Z\t",
        "  recorded 2026-10-30T09:00:00Z",
        "    text",
    ]


def test_a_hit_of_an_earlier_build_prints_no_none(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    # An answer of a build one release behind has none of the newer keys.
    bare = {"source_uri": "a.md", "chunk_idx": 0, "content": "text", "tags": [], "similarity": 0.5}
    _, (code, out, err) = _search(wired, capsys, _answer(bare), "q", "--explain")
    assert (code, err) == (0, "")
    assert out == "a.md\t\t\n  score 0.0000  similarity 0.500\n    text\n"


def test_the_rank_line_names_the_index_and_the_scan(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    def ranked(*args: str, **methods: Any) -> tuple[ScriptedServer, str]:
        server, (code, out, _) = _search(wired, capsys, _answer(_hit(), **methods), "q", *args)
        assert code == 0
        # One empty line stands between the hits and the lines after them.
        head, _, rest = out.partition("\n\n")
        assert head == "a.md\t2026-01-02T03:04:05Z\t\n    text"
        return server, rest

    indexed = {"vector_methods": ["hnsw"], "lexical_methods": ["postings"]}
    assert ranked(**indexed)[1] == "ranked by: vector search hnsw index; lexical search postings\n"
    scanned = {
        "vector_methods": ["brute_force"],
        "vector_index_skipped": [{"namespace": "team", "reason": "requested"}],
        "lexical_methods": ["postings"],
    }
    server, line = ranked("brute_force=true", **scanned)
    assert _sent(server)["brute_force"] is True
    assert line == (
        "ranked by: vector search brute force (team: brute force requested); "
        "lexical search postings\n"
    )
    both = {
        "vector_methods": ["hnsw", "brute_force"],
        # A reason this build has no words for is printed as the server sent it.
        "vector_index_skipped": [
            {"namespace": "team", "reason": "merging"},
            {"namespace": "zeta", "reason": "cold_start"},
        ],
        "lexical_methods": ["postings", "text"],
        "reranked_by": "cross-encoder",
        "tie_shortlisted_legs": ["lexical"],
    }
    assert ranked(**both)[1] == (
        "ranked by: vector search hnsw index and brute force (team: index merging, zeta: "
        "cold_start); lexical search postings and text; reranked by cross-encoder; more "
        "passages matched the words equally than the page holds, so the closest in meaning "
        "are shown\n"
    )
    assert ranked("--order", "recent")[1] == "ranked by: date, newest first\n"
    # A server that names no method: no line. No hit: no line.
    _, (code, out, _) = _search(wired, capsys, _answer(_hit()), "q")
    assert (code, out) == (0, "a.md\t2026-01-02T03:04:05Z\t\n    text\n")
    assert _search(wired, capsys, _answer(**indexed), "q")[1] == (1, "", "")
    assert _search(wired, capsys, _answer(), "q", "--order", "recent")[1] == (1, "", "")


def test_explain_adds_each_hits_scores(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    hits = [
        _hit(
            "a.md",
            section="Intro",
            score=0.03278,
            lexical_score=7.311,
            keys_matched=["orders.id", "orders.total"],
            siblings_folded=2,
            noise=True,
        ),
        _hit("b.md", score=0.5, lexical_score=0.0, similarity=0.4),
        _hit("c.md", source="knowledge_recent", similarity=0.0),
    ]
    plain, (_, without, _) = _search(wired, capsys, _answer(*hits), "q")
    explained, (code, out, err) = _search(wired, capsys, _answer(*hits), "q", "--explain")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "a.md\t2026-01-02T03:04:05Z\t",
        "  Intro",
        "  score 0.0328  similarity 0.812  lexical 7.31  keys orders.id, orders.total  "
        "folded 2  noise",
        "    text",
        "b.md\t2026-01-02T03:04:05Z\t",
        "  score 0.5000  similarity 0.400",
        "    text",
        "c.md\t2026-01-02T03:04:05Z\t",
        "  not scored: ordered by date",
        "    text",
        "",
    ]
    assert "score" not in without
    # The flag changes what is printed, never what is asked.
    assert _sent(plain) == _sent(explained)


def test_a_page_ordered_by_date_names_its_cursor(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    answer = _answer(_hit(source="knowledge_recent"), next_cursor="c2")
    _, (code, out, _) = _search(wired, capsys, answer, "q", "--order", "recent")
    assert code == 0
    assert out.split("\n")[-4:] == ["", "ranked by: date, newest first", "more: --cursor c2", ""]
    # A page can hold no hit and still name the next one.
    _, result = _search(wired, capsys, _answer(next_cursor="c3"), "q", "--order", "recent")
    assert result == (1, "more: --cursor c3\n", "")


def test_skipped_namespaces_coverage_and_notes(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    _, (_, out, _) = _search(wired, capsys, _answer(_hit(), namespaces_skipped=["b", "c"]), "q")
    assert out.endswith("\n\nnot searched: b, c; name one with --namespace to search it\n")
    names = [f"ns{i}" for i in range(23)]
    _, (_, out, _) = _search(wired, capsys, _answer(_hit(), namespaces_skipped=names), "q")
    assert out.endswith(
        f"\n\nnot searched: {', '.join(names[:20])} and 3 more; name one with --namespace "
        "to search it\n"
    )
    coverage = {
        "complete": False,
        "summary": "Documents as recorded at 2026-11-01; one kind is not covered.",
        "gaps": [{"reason": "written before history was kept", "count": 4}],
    }
    answer = _answer(_hit(), coverage=coverage, degraded=["lexical leg unavailable"])
    _, (code, out, err) = _search(wired, capsys, answer, "q", "known_as_of=2026-11-01T00:00:00Z")
    assert code == 0
    assert out.split("\n")[-4:] == [
        "",
        "  not covered: written before history was kept (4)",
        "Documents as recorded at 2026-11-01; one kind is not covered.",
        "",
    ]
    assert err == "degraded: lexical leg unavailable\n"
    # --json is the answer and nothing else: it holds its own notes.
    _, (code, out, err) = _search(wired, capsys, answer, "q", "--json", "--explain")
    assert (code, json.loads(out), err) == (0, answer, "")


def test_search_exit_codes(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    assert _search(wired, capsys, _answer(_hit()), "q")[1][0] == 0
    assert _search(wired, capsys, _answer(), "q")[1] == (1, "", "")
    assert _search(wired, capsys, _answer(), "q", "--json")[1][0] == 1
    refusal = {
        "detail": {
            "code": "VALIDATION_FAILED",
            "message": "Input validation failed",
            "errors": [{"loc": ["since"], "msg": "Input should have timezone info"}],
        }
    }
    wired(ScriptedServer(knowledge_search=[(422, refusal)]))
    assert _docs(capsys, "search", "q", "--since", "2026-12-01T00:00:00") == (
        2,
        "",
        "loom docs search: Input validation failed (VALIDATION_FAILED)\n"
        "  since: Input should have timezone info\n",
    )
    # A filter the server did not apply: its unfiltered answer is not shown as the answer.
    unfiltered = _answer(_hit(), ignored_args=["since"])
    for more in ((), ("--json",)):
        assert _search(wired, capsys, unfiltered, "q", "--since", "2026-12-01", *more)[1] == (
            2,
            "",
            "this server does not support since; nothing was printed\n",
        )
    # A record time the server did not read answers today's documents: refused.
    _, (code, out, err) = _search(
        wired, capsys, _answer(_hit()), "q", "known_as_of=2026-11-01T00:00:00Z"
    )
    assert (code, out) == (2, "")
    assert err.startswith("loom docs search: ")


def test_a_hostile_title_is_escaped_on_a_terminal(
    wired: Wire, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    red = "\x1b[31m"
    answer = _answer(
        _hit(f"a{red}.md", f"text{red}\x07", title=f"T{red}\x07", section=f"S{red}"),
        reranked_by=f"model{red}",
    )
    _, (_, out, _) = _search(wired, capsys, answer, "q")
    assert out.split("\n") == [
        f"a{red}.md\t2026-01-02T03:04:05Z\tT{red}\x07",
        f"  S{red}",
        f"    text{red}\x07",
        "",
        f"ranked by: reranked by model{red}",
        "",
    ]
    monkeypatch.setattr("sys.stdout.isatty", lambda: True)
    _, (_, out, _) = _search(wired, capsys, answer, "q")
    assert out.split("\n") == [
        "a\\x1b[31m.md\t2026-01-02T03:04:05Z\tT\\x1b[31m\\x07",
        "  S\\x1b[31m",
        "    text\\x1b[31m\\x07",
        "",
        "ranked by: reranked by model\\x1b[31m",
        "",
    ]
