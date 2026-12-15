"""context.pack records as served only the stored rows its rendered answer still shows
(MCP and the plugins read `rendered` alone): a section cut to its budget, or the pack cut
to its own, drops the rows past the cut."""

from __future__ import annotations

import asyncio
from datetime import datetime
from types import SimpleNamespace as NS
from typing import Any

import pytest

from server.memory.api.models_context import ContextPackInput
from server.memory.api.models_search import MemorySearchOutput
from server.memory.app.context_pack import _PackState, _render_checked_pack, handle_context_pack
from server.memory.domain.context_layout import served_rows
from server.memory.domain.read_receipts import DOCUMENT, MEMORY, Item
from server.memory.domain.use_guidance import guidance_for_row
from tests.unit.checked_pack_fakes import install_pack_stack, install_pack_target


def test_served_rows_keeps_the_rows_whose_lines_survive_each_cut() -> None:
    rendered = (
        "note\n\n<memory_stack>\n- [pinned/a] one\n  continued\n- [profile/x] two\n"
        "- [pinned/b] thr...[truncated]\n</memory_stack>\n\n<memories>\n- [memory:n/c] four"
    )
    rows = {
        "memory_stack": [("n", "a"), None, ("n", "b"), ("n", "cut")],
        "memories": [("n", "c"), ("n", "d")],
        "procedures": [("n", "p")],
    }
    # the stack's fourth line was trimmed with its section; memories' second, and all of
    # procedures, by the pack's own budget; a continuation line is no item
    shown = served_rows(rendered, ["memory_stack", "memories", "procedures"], rows)
    assert shown == [("n", "a"), ("n", "b"), ("n", "c")]


@pytest.mark.parametrize("section_cut", [False, True])
def test_pack_guidance_requires_a_complete_citation(section_cut: bool) -> None:
    state = _PackState(
        ContextPackInput(
            org="o",
            namespace="ns",
            agent="a",
            token_budget=500 if section_cut else 256,
            section_token_budgets={"memories": 256 if section_cut else 500},
        ),
        {},
    )
    complete = "memory:ns/complete"
    clipped = "memory:ns/partial-" + "x" * 1200
    guidance = guidance_for_row({"status": "active"})
    state.put(
        "memories",
        f"- [{complete}] an earlier claim\n- [{clipped}] the last claim",
        citations=[complete, clipped],
        guidance=[guidance, guidance],
    )

    out = _render_checked_pack(state, None, None)

    assert out.truncated is True
    assert out.section_meta["memories"]["truncated"] is section_cut
    assert "- [memory:ns/partial-" in out.rendered
    assert f"[{clipped}]" not in out.rendered
    assert [item.citation for item in out.use_guidance] == [complete]


def _stub_all_but_the_stack(monkeypatch: pytest.MonkeyPatch, entries: list[Any]) -> None:
    async def _dead(*a: Any, **k: Any) -> Any:
        raise RuntimeError("not in this test")

    for target in (
        "server.memory.app.working_memory.handle_working_memory_render",
        "server.memory.app.profile.handle_profile_render",
        "server.memory.app.procedure.handle_procedure_match",
        "server.memory.app.search.handle_memory_search",
        "server.knowledge.app.knowledge_search.handle_knowledge_search",
        "server.knowledge.app.session_search.search",
    ):
        install_pack_target(monkeypatch, target, _dead)

    async def _stack(*a: Any, **k: Any) -> Any:
        return NS(entries=entries, tokens_used=0, tokens_budget=0, truncated=False)

    install_pack_stack(monkeypatch, _stack)


def _entry(section: str, key: str, width: int, namespace: str = "") -> NS:
    return NS(
        section=section,
        memory_key=key,
        memory_type="fact",
        value="v" * width,
        actor="",
        namespace=namespace,
    )


def test_a_stack_section_cut_to_its_budget_records_the_rows_it_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entries = [_entry("profile", "role", 20)] + [_entry("pinned", f"p{i}", 150) for i in range(6)]
    for i, entry in enumerate(entries[1:]):
        entry.use_guidance = guidance_for_row({"status": "conflicted" if i % 2 else "active"})
    _stub_all_but_the_stack(monkeypatch, entries)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(
                org="o",
                namespace="ns",
                agent="a",
                query="q",
                token_budget=4000,
                section_token_budgets={"memory_stack": 100},  # 400 chars
            )
        )
    )
    shown = out.sections["memory_stack"]
    assert out.section_meta["memory_stack"]["truncated"] is True
    kept = [k for _ns, k in out._served_rows]
    assert kept and kept == [f"p{i}" for i in range(len(kept))]
    assert len(kept) < 6
    # every recorded row's line is in what the agent got; the profile line is no row
    assert all(f"[pinned/{k} by=" in shown for k in kept)
    assert f"[pinned/p{len(kept)} by=" not in shown
    assert [(item.citation, item.item_index, item.use_guidance) for item in out.use_guidance] == [
        (f"stack:pinned/{key}", i + 1, entries[i + 1].use_guidance) for i, key in enumerate(kept)
    ]


def test_a_chunk_the_pack_serves_records_its_parent_fact(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_all_but_the_stack(monkeypatch, [])

    async def _search(*a: Any, **k: Any) -> Any:
        hit = NS(
            namespace="ns",
            memory_key="chunk:s1:3",
            parent_memory_key="long_fact",
            content_excerpt="a part of a long value",
            source="chunk",
            source_resource_id="",
            rank_score=0.9,
            temporal_anchor="",
            valid_at="",
            memory_type="semantic",
        )
        return MemorySearchOutput.model_construct(
            results=[hit],
            abstain=False,
            abstain_reason="",
            retrieval_confidence=0.9,
            retrieval_risk="low",
            route_agreement=1.0,
        )

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", token_budget=2000)
        )
    )
    assert "a part of a long value" in out.sections["memories"]
    assert out._served_rows == [("ns", "long_fact")]
    # the read held the passage, not the row: its receipt carries no row version
    assert out._served_items == [Item(MEMORY, "ns", "long_fact", 0)]


def _fact(key: str, text: str, score: float, **fields: Any) -> NS:
    hit = {
        "namespace": "ns",
        "memory_key": key,
        "parent_memory_key": "",
        "content_excerpt": text,
        "source": "fact",
        "_row_tags": (),
        "source_resource_id": "",
        "rank_score": score,
        "temporal_anchor": "",
        "valid_at": "",
        "memory_type": "semantic",
    }
    return NS(**{**hit, **fields})


def test_a_receipt_names_the_row_a_line_was_printed_from_at_its_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A key holds a row for each session that wrote it, and the two share a citation:
    the pack prints the better one, and its receipt names that row's version, whichever
    row another leg of the search read. A whole body read after the search is the row
    the text came from, not the search document the hit was."""
    _stub_all_but_the_stack(monkeypatch, [_entry("pinned", "pin", 20)])

    async def _search(*a: Any, **k: Any) -> Any:
        return MemorySearchOutput.model_construct(
            results=[
                _fact("shared", "the other session's row", 0.4, version=5),
                _fact("shared", "the row printed", 0.9, version=7),
                _fact("body", "a whole body", 0.8, version=8, _row_version=9),
                _fact("summary", "no stored row", 0.7, version=1, source="summary"),
            ],
            abstain=False,
            abstain_reason="",
            retrieval_confidence=0.9,
            retrieval_risk="low",
            route_agreement=1.0,
        )

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", token_budget=2000)
        )
    )
    assert "the row printed" in out.rendered and "the other session's row" not in out.rendered
    assert out._served_items == [
        Item(MEMORY, "ns", "pin"),  # a stack entry: by its key, for the notes of its read
        Item(MEMORY, "ns", "shared", 7),
        Item(MEMORY, "ns", "body", 9),
    ]
    assert [row for row in out._served_rows if row[1] != "summary"] == [
        (item.namespace, item.key) for item in out._served_items
    ]


def test_a_key_holding_a_hash_is_recorded_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    """A memories citation carries `#<resource>`; the row is recorded by its key, never by
    the citation cut at a `#`."""
    _stub_all_but_the_stack(monkeypatch, [])

    async def _search(*a: Any, **k: Any) -> Any:
        hit = NS(
            namespace="ns",
            memory_key="code/app.py#main",
            parent_memory_key="",
            content_excerpt="the entry point",
            _row_tags=(),
            source="fact",
            source_resource_id="res-1",
            rank_score=0.9,
            temporal_anchor="",
            valid_at="",
            memory_type="semantic",
        )
        return MemorySearchOutput.model_construct(
            results=[hit],
            abstain=False,
            abstain_reason="",
            retrieval_confidence=0.9,
            retrieval_risk="low",
            route_agreement=1.0,
        )

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", token_budget=2000)
        )
    )
    assert out._served_rows == [("ns", "code/app.py#main")]


def test_a_pack_cut_to_its_budget_records_nothing_past_the_cut(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stack fills the pack's budget, so `rendered` ends inside it: the memories
    section the answer still carries in `sections` was never shown, and is not recorded."""
    entries = [_entry("pinned", f"p{i}", 150) for i in range(8)]
    _stub_all_but_the_stack(monkeypatch, entries)

    async def _search(*a: Any, **k: Any) -> Any:
        hit = NS(
            namespace="ns",
            memory_key="cut_off",
            parent_memory_key="",
            content_excerpt="never shown",
            _row_tags=(),
            source="fact",
            source_resource_id="",
            rank_score=0.9,
            temporal_anchor="",
            valid_at="",
            memory_type="semantic",
        )
        return MemorySearchOutput.model_construct(
            results=[hit],
            abstain=False,
            abstain_reason="",
            retrieval_confidence=0.9,
            retrieval_risk="low",
            route_agreement=1.0,
        )

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", token_budget=300)
        )
    )
    assert "memories" in out.sections and "never shown" not in out.rendered
    kept = [k for _ns, k in out._served_rows]
    assert "cut_off" not in kept
    assert kept and all(f"[pinned/{k} by=" in out.rendered for k in kept)
    assert len(kept) < 8


def test_a_pack_whose_search_abstained_serves_none_of_its_hits_and_receipts_each(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The answer marks an abstaining memories section as no answer, and a client drops
    it (the prompt-recall hook does), so its rows, and the decisions among them, do not
    count as served; the stack beside it still does. The text prints them all the same,
    so each has its receipt, as `memory.search` gives an abstaining answer's rows."""
    _stub_all_but_the_stack(monkeypatch, [_entry("pinned", "pin", 20)])

    async def _search(*a: Any, **k: Any) -> Any:
        def hit(key: str, kind: str) -> NS:
            return NS(
                namespace="ns",
                memory_key=key,
                parent_memory_key="",
                content_excerpt=f"weak match {key}",
                _row_tags=(),
                source="fact",
                source_resource_id="",
                rank_score=0.2,
                temporal_anchor="",
                valid_at="",
                memory_type=kind,
            )

        return MemorySearchOutput.model_construct(
            results=[hit("weak", "semantic"), hit("dec", "decision")],
            abstain=True,
            abstain_reason="low_confidence",
            retrieval_confidence=0.1,
            retrieval_risk="high",
            route_agreement=0.0,
        )

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    monkeypatch.setattr(
        "server.memory.app.context_pack._decision_records", _no_records, raising=False
    )
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", token_budget=4000)
        )
    )
    assert "weak match weak" in out.rendered
    assert out._served_rows == [("ns", "pin")]
    assert "weak match dec" in out.rendered
    assert out._served_items == [
        Item(MEMORY, "ns", "pin"),
        Item(MEMORY, "ns", "weak"),
        Item(MEMORY, "ns", "dec"),
    ]


async def _no_records(*a: Any, **k: Any) -> dict[str, Any]:
    return {}


def test_a_stack_procedure_from_another_namespace_records_there(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entries = [_entry("pinned", "pin", 20), _entry("procedure", "deploy", 20, namespace="proj-a")]
    _stub_all_but_the_stack(monkeypatch, entries)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", token_budget=4000)
        )
    )
    assert out._served_rows == [("ns", "pin"), ("proj-a", "deploy")]


def _passage(uri: str, idx: int, text: str, score: float, **fields: Any) -> Any:
    """A document search hit: chunk `idx` of `uri`, read at revision 4."""
    from server.knowledge.api.models_knowledge import _SearchHit

    return _SearchHit(
        **{
            "namespace": "ns",
            "source_uri": uri,
            "chunk_idx": idx,
            "content": text,
            "tags": [],
            "distance": 1 - score,
            "similarity": score,
            "score": score,
            "revision": 4,
            **fields,
        }
    )


def _pack_of_passages(
    monkeypatch: pytest.MonkeyPatch, hits: list[Any], entries: list[Any] = (), **budgets: Any
) -> Any:
    """The pack of a document search that returns `hits`, beside a stack of `entries`."""
    from server.knowledge.api.models_knowledge import KnowledgeSearchOutput
    from tests.unit.checked_pack_fakes import install_pack_knowledge

    _stub_all_but_the_stack(monkeypatch, list(entries))

    async def _documents(*a: Any, **k: Any) -> Any:
        return KnowledgeSearchOutput(results=hits, embedding_model="fake")

    install_pack_knowledge(monkeypatch, _documents)
    return asyncio.run(
        handle_context_pack(
            ContextPackInput(
                **{
                    "org": "o",
                    "namespace": "ns",
                    "agent": "a",
                    "query": "q",
                    "include_knowledge": True,
                    "only_sections": ["memory_stack", "knowledge"],
                    "token_budget": 4000,
                    **budgets,
                }
            )
        )
    )


def test_a_knowledge_line_names_its_passage_and_no_served_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A passage is no stored memory: its line is receipted as the chunk it is, under
    the namespace that holds the document, and is never a served row, also when a
    memory's key equals the document's address."""
    out = _pack_of_passages(
        monkeypatch,
        [
            _passage("doc://leave", 2, "ten days carry over", 0.9),
            _passage("doc://travel", 0, "book through the portal", 0.8, namespace="hr"),
        ],
        [_entry("pinned", "doc://leave", 20)],
    )
    assert "ten days carry over" in out.rendered and "book through the portal" in out.rendered
    assert out._served_items == [
        Item(MEMORY, "ns", "doc://leave"),
        Item(DOCUMENT, "ns", "doc://leave", 4, 2),
        Item(DOCUMENT, "hr", "doc://travel", 4, 0),
    ]
    assert out._served_rows == [("ns", "doc://leave")]  # the pinned memory alone


def test_a_passage_the_pack_cut_names_no_receipt(monkeypatch: pytest.MonkeyPatch) -> None:
    """A passage past the section's budget was never printed, and a section past the
    pack's budget was never shown: neither is receipted."""
    hits = [_passage(f"doc://d{i}", i, f"passage {i} " + "x" * 150, 0.9 - i / 10) for i in range(6)]
    out = _pack_of_passages(monkeypatch, hits, section_token_budgets={"knowledge": 100})
    kept = [item.key for item in out._served_items]
    assert kept and kept == [f"doc://d{i}" for i in range(len(kept))] and len(kept) < 6
    assert all(f"passage {i} " in out.rendered for i in range(len(kept)))
    assert f"passage {len(kept)} " not in out.rendered

    # the stack fills the pack's budget, so `rendered` ends before the knowledge section
    stack = [_entry("pinned", f"p{i}", 150) for i in range(8)]
    out = _pack_of_passages(monkeypatch, hits[:1], stack, token_budget=300)
    assert "knowledge" in out.sections and "passage 0 " not in out.rendered
    assert out._served_items and {item.kind for item in out._served_items} == {MEMORY}


def test_two_chunks_of_one_citation_receipt_the_one_printed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two chunks of one section share a citation and print one line, the first the
    search served: the receipt names the chunk whose text the line holds."""
    out = _pack_of_passages(
        monkeypatch,
        [
            _passage("doc://leave", 3, "the chunk printed", 0.4, section="Policy"),
            _passage("doc://leave", 5, "the lower chunk", 0.9, section="Policy"),
        ],
    )
    assert "the chunk printed" in out.rendered and "the lower chunk" not in out.rendered
    assert out._served_items == [Item(DOCUMENT, "ns", "doc://leave", 4, 3)]


def test_a_stack_knowledge_entry_names_its_document_and_no_served_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stack section's knowledge entry carries the passage it is; the profile entry
    beside it names nothing, and a knowledge entry is no served row."""
    from server.memory.api.models_lifecycle import _StackEntry

    knowledge = _StackEntry(
        section="knowledge", memory_key="doc://leave", memory_type="knowledge", value="v", tokens=1
    )
    knowledge._document = Item(DOCUMENT, "hr", "doc://leave", 4, 2)
    entries = [_entry("profile", "role", 20), _entry("pinned", "pin", 20), knowledge]
    _stub_all_but_the_stack(monkeypatch, entries)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", token_budget=4000)
        )
    )
    assert "[knowledge/doc://leave]" in out.rendered
    assert out._served_items == [
        Item(MEMORY, "ns", "pin"),
        Item(DOCUMENT, "hr", "doc://leave", 4, 2),
    ]
    assert out._served_rows == [("ns", "pin")]


def _link(path: str, name: str, state: str, code_namespace: str = "code-a") -> dict[str, Any]:
    return {"code_namespace": code_namespace, "path": path, "qualified_name": name, "state": state}


def _pack_of_linked_hits(
    monkeypatch: pytest.MonkeyPatch, links: dict[str, Any], homes: dict[str, str] | None = None
) -> Any:
    """The pack of a search whose hits are `links`' keys, each annotated with its links
    and read from namespace `homes[key]` (the request's own, `ns`, when not named)."""
    _stub_all_but_the_stack(monkeypatch, [])

    async def _search(*a: Any, **k: Any) -> Any:
        hits = [
            NS(
                namespace=(homes or {}).get(key, "ns"),
                memory_key=key,
                parent_memory_key="",
                content_excerpt=f"about {key}",
                _row_tags=(),
                source="fact",
                source_resource_id="",
                rank_score=0.9,
                temporal_anchor="",
                valid_at="",
                memory_type="semantic",
                _code_links=of_key,
            )
            for key, of_key in links.items()
        ]
        return MemorySearchOutput.model_construct(
            results=hits,
            abstain=False,
            abstain_reason="",
            retrieval_confidence=0.9,
            retrieval_risk="low",
            route_agreement=1.0,
        )

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    return asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", token_budget=2000)
        )
    )


def test_code_places_lists_where_each_served_record_was_found_in_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """By citation, the path, name and code namespace of each link whose code was found
    (fresh, moved or changed), once each: what a client that holds the checkout compares
    a prompt with. A link whose code was not found names no file a read could reach, and
    a record with more places than the list holds is listed with none: a part of the list
    would not say whether a prompt names the record's code."""
    out = _pack_of_linked_hits(
        monkeypatch,
        {
            "fix": [
                _link("src/b.py", "pkg.b::save", "changed"),
                _link("src/a.py", "pkg.a::load", "fresh"),
                _link("src/a.py", "pkg.a::load", "fresh"),
                _link("src/moved.py", "pkg.moved::run", "moved", "code-b"),
                _link("src/gone.py", "pkg.gone::old", "missing"),
                _link("src/guess.py", "pkg.guess::maybe", "unresolved"),
            ],
            "six": [_link(f"src/m{i}.py", "", "fresh") for i in range(6)],
            "seven": [_link(f"src/m{i}.py", "", "fresh") for i in range(7)],
            "gone": [_link("src/gone.py", "pkg.gone::old", "missing")],
            "plain": None,
        },
    )
    assert "about seven" in out.sections["memories"]
    assert out.section_meta["memories"]["code_places"] == {
        "memory:ns/fix": [
            {"path": "src/a.py", "name": "pkg.a::load", "code_namespace": "code-a"},
            {"path": "src/b.py", "name": "pkg.b::save", "code_namespace": "code-a"},
            {"path": "src/moved.py", "name": "pkg.moved::run", "code_namespace": "code-b"},
        ],
        "memory:ns/six": [
            {"path": f"src/m{i}.py", "name": "", "code_namespace": "code-a"} for i in range(6)
        ],
    }


def test_code_places_is_absent_when_no_served_record_was_found_in_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    out = _pack_of_linked_hits(
        monkeypatch,
        {"gone": [_link("src/gone.py", "pkg.gone::old", "missing")], "plain": None, "bare": []},
    )
    assert "about plain" in out.sections["memories"]
    assert "code_places" not in out.section_meta["memories"]


@pytest.mark.parametrize(
    ("home", "listed"),
    [
        ("ns", True),  # the request's own namespace
        ("code-a", True),  # the repository's code namespace, where its team's rows are
        ("other", False),  # another namespace the search read: no read of the file reads it
    ],
)
def test_a_place_is_listed_only_for_a_record_the_read_of_its_file_prints(
    monkeypatch: pytest.MonkeyPatch, home: str, listed: bool
) -> None:
    """One linked memory and the two reads a coding plugin makes of it. context.pack lists
    its place exactly when memory.for_file, asked as the plugin's file hook asks (the
    session's namespace, the repository's code namespace beside it, the path), prints the
    record: the plugin leaves a listed record to that read."""
    from server.memory.api.models_for_file import MemoryForFileInput
    from server.memory.app import code_link_reads as app_reads
    from server.memory.app.for_file import handle_memory_for_file
    from server.memory.store import code_links as store_links
    from tests.unit.ch_fake import RecordingCH

    link = _link("src/a.py", "pkg.a::load", "fresh") | {"namespace": home, "memory_id": "id-fix"}
    out = _pack_of_linked_hits(monkeypatch, {"fix": [link]}, {"fix": home})
    places = out.section_meta["memories"].get("code_places", {})
    assert (f"memory:{home}/fix" in places) is listed

    row = {
        "memory_id": "id-fix",
        "memory_key": "fix",
        "memory_type": "semantic",
        "value": '"`load` dropped the last row."',
        "tags": ["repo:0123456789"],
        "confidence": 0.7,
        "pinned": 0,
        "agent": "claude-code",
        "updated_at": datetime(2026, 9, 11, 12, 0),
        "created_at": datetime(2026, 3, 2, 9, 0),
        "matched_files": [],
    }

    def memory_rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        # The row names no file itself: only its link reaches it, in its own namespace.
        reached = params["ns"] == home and "id-fix" in params.get("linked", [])
        return [row] if reached else []

    async def for_paths(
        org: str, trunks: list[str], paths: list[str], *, namespaces: list[str], **k: Any
    ) -> list[dict[str, Any]]:
        held = link["code_namespace"] in trunks and link["path"] in paths
        return [link] if held and home in namespaces else []

    async def as_given(org: str, links: Any) -> Any:
        return links

    async def readable(*a: Any, **k: Any) -> bool:
        return True

    RecordingCH().on("FROM loom.memory FINAL", memory_rows).install(
        monkeypatch, "server.memory.app.for_file"
    )
    monkeypatch.setattr(store_links, "for_paths", for_paths)
    monkeypatch.setattr(app_reads, "current_links", as_given)
    monkeypatch.setattr(app_reads, "readable_namespaces", as_given)
    monkeypatch.setattr("server.code.app.memory_links.trunk_namespace", lambda org, ns: ns)
    monkeypatch.setattr("server.auth.authz.row_in_scope", readable)
    block = asyncio.run(
        handle_memory_for_file(
            MemoryForFileInput(
                org="o",
                namespace="ns",
                path="src/a.py",
                tags=["repo:0123456789"],
                extra_namespaces=["code-a"],
            )
        )
    ).rendered
    assert ("`load` dropped the last row." in block) is listed
