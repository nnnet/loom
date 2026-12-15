from typing import Any

import pytest

from server.knowledge.api.models_knowledge import _SearchHit
from server.memory.api.models_search import MemorySearchOutput
from server.memory.app.search_tag_filter import stamp_row_tags
from server.memory.domain.context_layout import _ordered_section_names
from tests.unit.checked_pack_fakes import (
    install_pack_knowledge,
    install_pack_stack,
    install_pack_target,
)


def test_ordered_section_names_honors_valid_custom_order_and_appends_rest() -> None:
    assert _ordered_section_names(["memories", "profile", "memories", "unknown"]) == [
        "memories",
        "profile",
        "skills",
        "other_namespaces",
        "working_memory",
        "namespace_health",
        "namespace_guide",
        "mentor",
        "memory_stack",
        "taken_up_memories",
        "procedures",
        "decisions",
        "knowledge",
        "conversations",
        "runs",
    ]


def test_filter_sections_keeps_header_and_named_sections_in_order() -> None:
    from server.code.app.index.packs import SECTION_HEADERS, filter_sections

    pack = "\n".join(
        [
            "# PR #1: title",
            "merge commit: abc · files changed: 2 · symbols touched: 1",
            "",
            SECTION_HEADERS["symbols"],
            "- DB::f  ← called by g",
            "",
            SECTION_HEADERS["co_change"],
            "- src/a.cpp",
            "",
            SECTION_HEADERS["tests"],
            "- tests/t.sql",
            "",
            SECTION_HEADERS["prs"],
            "- #2 fix",
            "",
            SECTION_HEADERS["files"],
            "- src/a.cpp",
        ]
    )
    out = filter_sections(pack, ["tests", "prs"])
    assert out.startswith("# PR #1: title\nmerge commit")
    assert SECTION_HEADERS["tests"] in out and SECTION_HEADERS["prs"] in out
    assert SECTION_HEADERS["symbols"] not in out and "← called by" not in out
    assert SECTION_HEADERS["co_change"] not in out and SECTION_HEADERS["files"] not in out
    assert filter_sections(pack, []) == pack
    assert filter_sections(pack, ["nonsense"]).count("## ") == 0  # header only


def test_context_pack_input_validates_section_names() -> None:
    import pytest
    from pydantic import ValidationError

    from server.code.api.models_context import CodeContextPackInput

    assert CodeContextPackInput(pr_number=1, sections=["tests", "prs"]).sections == ["tests", "prs"]
    with pytest.raises(ValidationError):
        CodeContextPackInput(pr_number=1, sections=["impact"])


def test_context_pack_section_order_is_independent_of_completion_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The seven sections are gathered concurrently. The dicts on the wire
    must still be keyed in block order, so two identical calls serialise
    byte-identical: provider prompt caches (and KV-cache layers in front of a
    self-hosted engine) match on a byte-identical prefix, and a reordered key
    is a miss on everything after it."""
    import asyncio
    from types import SimpleNamespace as NS

    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack
    from server.memory.domain.context_layout import _DEFAULT_SECTION_ORDER

    # First block in the default order finishes LAST.
    # `runs` is opt-in and not requested here, so it is not built;
    # `namespace_health` renders only for an unhealthy namespace, `namespace_guide`
    # only for one with a guide, `other_namespaces` only for a caller who took up
    # another namespace, `skills` only where a skill is published, `taken_up_memories`
    # only for a pack that asks with `namespace_scope`.
    skipped = (
        "runs",
        "namespace_health",
        "namespace_guide",
        "mentor",
        "other_namespaces",
        "skills",
        "taken_up_memories",
    )
    order = [n for n in _DEFAULT_SECTION_ORDER if n not in skipped]
    delay = {name: (len(order) - i) * 0.01 for i, name in enumerate(order)}

    def _stub(name: str, out: Any) -> Any:
        async def _h(*a: Any, **k: Any) -> Any:
            await asyncio.sleep(delay[name])
            return out

        return _h

    monkeypatch.setattr(
        "server.memory.app.working_memory.handle_working_memory_render",
        _stub(
            "working_memory",
            NS(rendered="<wm>x</wm>", blocks=[NS(block_key="b1", content="x")], block_count=1),
        ),
    )
    install_pack_stack(
        monkeypatch,
        _stub(
            "memory_stack",
            NS(
                entries=[NS(section="facts", memory_key="k", memory_type="fact", value="v")],
                tokens_used=3,
                tokens_budget=100,
                truncated=False,
            ),
        ),
    )
    monkeypatch.setattr(
        "server.memory.app.profile.handle_profile_render",
        _stub("profile", NS(rendered="<profile>p</profile>", labels=["p"], section_count=1)),
    )
    monkeypatch.setattr(
        "server.memory.app.search.handle_memory_search",
        _stub(
            "memories",
            MemorySearchOutput.model_construct(
                results=[
                    NS(
                        namespace="ns",
                        memory_key="m1",
                        content_excerpt="hello",
                        _row_tags=(),
                        source="fact",
                        source_resource_id="",
                        rank_score=0.9,
                        temporal_anchor="",
                        valid_at="",
                        memory_type="fact",
                    ),
                    NS(
                        namespace="ns",
                        memory_key="d1",
                        content_excerpt="chose clickhouse",
                        _row_tags=(),
                        source="fact",
                        source_resource_id="",
                        rank_score=0.8,
                        temporal_anchor="",
                        valid_at="",
                        memory_type="decision",
                    ),
                ],
                abstain=False,
                abstain_reason="",
                retrieval_confidence=0.9,
                retrieval_risk="low",
                route_agreement=1.0,
            ),
        ),
    )

    async def _records(*a: Any, **k: Any) -> Any:
        await asyncio.sleep(delay["decisions"])
        return {"d1": {"scenario": "pick a store", "outcome": "clickhouse", "stage": "decided"}}

    monkeypatch.setattr("server.memory.app.decision._decision_records", _records)
    monkeypatch.setattr(
        "server.memory.app.procedure.handle_procedure_match",
        _stub(
            "procedures",
            NS(
                matches=[
                    NS(
                        steps=["a", "b"],
                        namespace="ns",
                        memory_key="pr",
                        name="deploy",
                        situation="release",
                    )
                ]
            ),
        ),
    )
    install_pack_knowledge(
        monkeypatch,
        _stub(
            "knowledge",
            NS(
                results=[
                    _SearchHit(
                        namespace="ns",
                        source_uri="doc://1",
                        content="kn",
                        score=0.5,
                        chunk_idx=0,
                        tags=[],
                        distance=0.5,
                        similarity=0.5,
                    )
                ]
            ),
        ),
    )
    from datetime import UTC, datetime

    from server.auth.fanout import Split
    from server.knowledge.app.session_search import SessionPage
    from server.knowledge.domain.session_refs import SessionHit

    turn = SessionHit(
        namespace="ns",
        session_id="t1",
        msg_id="m1",
        content_hash=None,
        said="user",
        ts=datetime(2026, 11, 1, tzinfo=UTC),
        writer="",
        source="conversation",
        match="lexical",
        rare_matched=2,
        turn=1,
        excerpt="chat",
    )
    monkeypatch.setattr(
        "server.knowledge.app.session_search.search",
        _stub("conversations", SessionPage(hits=[turn])),
    )

    async def _ns(org: str, ns: str, scope: str | None) -> Split:
        return Split([ns], [])

    monkeypatch.setattr("server.auth.fanout.namespaces_to_search", _ns)

    inp = ContextPackInput(
        org="o",
        namespace="ns",
        agent="a",
        query="the deploy queue",
        situation="release",
        include_knowledge=True,
        include_conversations=True,
        top_k=5,
    )
    first = asyncio.run(handle_context_pack(inp))
    second = asyncio.run(handle_context_pack(inp))

    assert list(first.sections) == order
    assert list(first.section_meta) == order
    assert first.model_dump_json() == second.model_dump_json()

    # A caller-supplied block order is honoured by the dict keys as well.
    custom = asyncio.run(
        handle_context_pack(inp.model_copy(update={"block_order": ["memories", "profile"]}))
    )
    assert list(custom.sections)[:2] == ["memories", "profile"]
    assert list(custom.section_meta)[:2] == ["memories", "profile"]


def test_context_pack_cites_the_knowledge_section_when_the_hit_carries_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from types import SimpleNamespace as NS

    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    async def _dead(*a: Any, **k: Any) -> Any:
        raise RuntimeError("not in this test")

    for target in (
        "server.memory.app.working_memory.handle_working_memory_render",
        "server.memory.app.stack.handle_memory_stack",
        "server.memory.app.profile.handle_profile_render",
        "server.memory.app.search.handle_memory_search",
        "server.memory.app.procedure.handle_procedure_match",
        "server.knowledge.app.session_search.search",
    ):
        install_pack_target(monkeypatch, target, _dead)

    async def _knowledge(*a: Any, **k: Any) -> Any:
        return NS(
            results=[
                _SearchHit(
                    namespace="ns",
                    chunk_idx=0,
                    tags=[],
                    distance=0.1,
                    similarity=0.9,
                    source_uri="kb://handbook",
                    content="deploy on tuesdays",
                    score=0.9,
                    section="Ops > Deploys",
                ),
                _SearchHit(
                    namespace="ns",
                    chunk_idx=0,
                    tags=[],
                    distance=0.5,
                    similarity=0.5,
                    source_uri="kb://flat",
                    content="no headings here",
                    score=0.5,
                    section="",
                ),
            ]
        )

    install_pack_knowledge(monkeypatch, _knowledge)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(
                org="o",
                namespace="ns",
                agent="a",
                query="when do we deploy",
                include_knowledge=True,
            )
        )
    )
    cites = out.section_meta["knowledge"]["citations"]
    assert "knowledge:ns/kb://handbook#Ops > Deploys" in cites
    assert "knowledge:ns/kb://flat" in cites


def _stub_all_sections(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every section returns content; the query-shaped ones echo the query so
    a different question changes their bytes and only theirs."""
    from types import SimpleNamespace as NS

    def _stub(out_for: Any) -> Any:
        async def _h(inp: Any = None, *a: Any, **k: Any) -> Any:
            return out_for(inp) if callable(out_for) else out_for

        return _h

    monkeypatch.setattr(
        "server.memory.app.working_memory.handle_working_memory_render",
        _stub(
            NS(rendered="<wm>note</wm>", blocks=[NS(block_key="b1", content="x")], block_count=1)
        ),
    )
    monkeypatch.setattr(
        "server.memory.app.profile.handle_profile_render",
        _stub(NS(rendered="<profile>p</profile>", labels=["p"], section_count=1)),
    )
    install_pack_stack(
        monkeypatch,
        _stub(
            lambda inp: NS(
                entries=[
                    NS(
                        section="facts",
                        memory_key="k",
                        memory_type="fact",
                        value=f"stack for {inp.seed_query or 'no seed'}",
                    )
                ],
                tokens_used=3,
                tokens_budget=100,
                truncated=False,
            )
        ),
    )
    monkeypatch.setattr(
        "server.memory.app.search.handle_memory_search",
        _stub(
            lambda inp: MemorySearchOutput.model_construct(
                results=[
                    NS(
                        namespace="ns",
                        memory_key="m1",
                        content_excerpt=f"hit for {inp.query}",
                        _row_tags=(),
                        source="fact",
                        source_resource_id="",
                        rank_score=0.9,
                        temporal_anchor="",
                        valid_at="",
                        memory_type="fact",
                    )
                ],
                abstain=False,
                abstain_reason="",
                retrieval_confidence=0.9,
                retrieval_risk="low",
                route_agreement=1.0,
            )
        ),
    )
    monkeypatch.setattr(
        "server.memory.app.procedure.handle_procedure_match",
        _stub(
            lambda inp: NS(
                matches=[
                    NS(
                        steps=["a"],
                        namespace="ns",
                        memory_key="pr",
                        name="deploy",
                        situation=inp.situation,
                    )
                ]
            )
        ),
    )


def test_context_pack_stable_prefix_is_byte_identical_across_queries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pack leads with what does not depend on the
    question, and says where that part ends. Two different questions from
    the same identity share `rendered[:stable_prefix_chars]` byte for byte
    and report the same `stable_hash`; the query-shaped tail differs."""
    import asyncio

    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    _stub_all_sections(monkeypatch)
    base = dict(org="o", namespace="ns", agent="a", situation="release", top_k=5)
    a = asyncio.run(handle_context_pack(ContextPackInput(query="how do I deploy?", **base)))
    b = asyncio.run(handle_context_pack(ContextPackInput(query="what broke last night?", **base)))

    # working_memory and profile lead; memory_stack is seeded (situation) so it is volatile.
    assert a.stable_sections == ["working_memory", "profile"]
    assert list(a.sections)[:3] == ["working_memory", "profile", "memory_stack"]
    assert a.stable_prefix_chars > 0
    assert a.rendered[: a.stable_prefix_chars] == b.rendered[: b.stable_prefix_chars]
    assert a.stable_hash == b.stable_hash and len(a.stable_hash) == 64
    assert a.rendered != b.rendered
    # The prefix ends exactly at the boundary before the first volatile section.
    assert a.rendered[a.stable_prefix_chars :].startswith("<memory_stack>")
    assert a.rendered[: a.stable_prefix_chars].endswith("</profile>\n\n")


def test_context_pack_startup_without_a_query_is_entirely_stable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    _stub_all_sections(monkeypatch)
    # Zero-query startup recall is pins + recency, not a search.
    monkeypatch.setattr(
        "server.memory.store.list_by_namespace",
        _async_rows([]),
    )
    out = asyncio.run(
        handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", mode="startup"))
    )
    assert out.stable_sections == ["working_memory", "profile", "memory_stack"]
    assert out.stable_prefix_chars == len(out.rendered)
    assert out.stable_hash


def test_context_pack_volatile_first_block_order_has_no_stable_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    _stub_all_sections(monkeypatch)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(
                org="o",
                namespace="ns",
                agent="a",
                query="q",
                block_order=["memories", "profile"],
            )
        )
    )
    assert out.stable_sections == []
    assert out.stable_prefix_chars == 0 and out.stable_hash == ""


def _async_rows(rows: list[Any]) -> Any:
    async def _h(*a: Any, **k: Any) -> list[Any]:
        return rows

    return _h


def test_context_pack_marks_a_conflicted_memory_on_the_query_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The row state rides the hit's `status`; the query path marks a conflicted
    memory the way startup recall does."""
    import asyncio

    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    async def _dead(*a: Any, **k: Any) -> Any:
        raise RuntimeError("not in this test")

    for target in (
        "server.memory.app.working_memory.handle_working_memory_render",
        "server.memory.app.stack.handle_memory_stack",
        "server.memory.app.profile.handle_profile_render",
        "server.memory.app.procedure.handle_procedure_match",
        "server.knowledge.app.session_search.search",
        "server.knowledge.app.knowledge_search.handle_knowledge_search",
    ):
        install_pack_target(monkeypatch, target, _dead)

    from server.memory.api.models_search import _MemorySearchHit

    def _hit(key: str, status: str) -> Any:
        return stamp_row_tags(
            _MemorySearchHit(
                memory_key=key,
                memory_type="semantic",
                content_excerpt=f"fact {key}",
                distance=0.2,
                similarity=0.8,
                status=status,
                namespace="ns",
            ),
            (),
        )

    async def _search(*a: Any, **k: Any) -> Any:
        return MemorySearchOutput.model_construct(
            results=[_hit("a", "conflicted"), _hit("b", "active")]
        )

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    out = asyncio.run(
        handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", query="q"))
    )
    lines = [ln for ln in out.rendered.splitlines() if "] fact a" in ln or "] fact b" in ln]
    assert any("] fact a" in ln and "conflict=true" in ln for ln in lines), lines
    assert not any("] fact b" in ln and "conflict=true" in ln for ln in lines), lines


def test_a_recalled_fact_carries_only_what_its_reader_acts_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The reader's own fact about code that is as it was written against is its citation
    and its text: no source, writer, link state or second copy of the key. Another
    person's fact whose code changed carries its writer and its state in full."""
    import asyncio
    import json

    from server.memory.api.models_context import ContextPackInput
    from server.memory.api.models_search import _MemorySearchHit
    from server.memory.app.context_pack import handle_context_pack
    from server.memory.app.provenance import writer_actor
    from server.memory.domain.excerpt import build_excerpt
    from tests.unit.principals import acting_as, principal

    async def _dead(*a: Any, **k: Any) -> Any:
        raise RuntimeError("not in this test")

    for target in (
        "server.memory.app.working_memory.handle_working_memory_render",
        "server.memory.app.stack.handle_memory_stack",
        "server.memory.app.profile.handle_profile_render",
        "server.memory.app.procedure.handle_procedure_match",
        "server.knowledge.app.session_search.search",
        "server.knowledge.app.knowledge_search.handle_knowledge_search",
    ):
        install_pack_target(monkeypatch, target, _dead)

    ns, mine, theirs = "linked-records-notes", "relation_alias_storage_and_lookup_in_query", "k2"
    odd = "notes on a=b"  # a key the label escapes
    text = json.dumps("r" * 628)  # a record of 630 characters as stored
    link = {"code_rev": "ba5e" * 10, "created_at": "2026-04-01T08:00:00"}

    def _hit(key: str, **over: Any) -> Any:
        fields = {"distance": 0.1, "similarity": 0.9, "namespace": ns, **link, **over}
        return stamp_row_tags(
            _MemorySearchHit(
                memory_key=key,
                memory_type="semantic",
                content_excerpt=build_excerpt(text, memory_key=key),
                **fields,
            ),
            (),
        )

    hits = [
        _hit(mine, code_state="fresh", rank_score=0.9),
        _hit(theirs, code_state="changed", code_changed_since="c0ffee" * 4, rank_score=0.8),
        _hit(odd, rank_score=0.7),
    ]

    async def _search(*a: Any, **k: Any) -> Any:
        return MemorySearchOutput.model_construct(results=hits)

    me = principal("writer", namespaces=(ns,), subject="alice@example.com", service_account=False)
    with acting_as(me):
        writers = {mine: writer_actor(), theirs: "human:bob@example.com", odd: writer_actor()}

        async def _actors(org: str, keys: Any, **kw: Any) -> Any:
            row = {"agent": "a", "user_id": "-", "session_id": "-"}
            return {(ns, key): [row | {"actor": actor}] for key, actor in writers.items()}

        monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
        monkeypatch.setattr("server.memory.store.actors_by_key", _actors)
        pack = ContextPackInput(
            org="o", namespace=ns, agent="a", query="q", token_budget=4000, top_k=3
        )
        lines = asyncio.run(handle_context_pack(pack)).sections["memories"].splitlines()

    assert lines == [
        "code_state and rev describe the repository as indexed, not your checkout.",
        f"- [memory:{ns}/{mine}] {text}",
        f"- [memory:{ns}/{theirs} by=human:bob@example.com code_state=changed@c0ffeec0ffee"
        f" rev=ba5eba5eba5e written=2026-04-01] {text}",
        # the label escapes this key, so the text keeps the copy a reader can use
        f"- [memory:{ns}/notes%20on%20a%3Db] {text} (#{odd})",
    ]
    # 75 characters of label around the reader's own 630-character record
    assert len(lines[1]) == 75 + 630


def _said(kind: str = "meeting", **fields: Any) -> Any:
    from datetime import UTC, datetime

    from server.knowledge.api.models_discussion import DiscussionHit, Turn

    ben = Turn(
        turn_id=1,
        speaker="Ben",
        offset_start_ms=754_000,
        offset_end_ms=771_000,
        said_at=datetime(2026, 11, 3, 14, 12, 5, tzinfo=UTC),
        char_start=0,
        char_end=30,
    )
    return DiscussionHit(
        kind=kind,
        title="Weekly sync",
        item_time=datetime(2026, 11, 3, 14, 0, tzinfo=UTC),
        time_precision="turn",
        turns=[ben],
        turn_count=2,
        speakers=["Ben", "Ana"],
        **fields,
    )


def _passage(uri: str, content: str, discussion: Any = None, **fields: Any) -> _SearchHit:
    hit = _SearchHit(
        namespace="ns",
        chunk_idx=0,
        tags=[],
        distance=0.1,
        similarity=0.9,
        source_uri=uri,
        content=content,
        score=0.9,
        **fields,
    )
    hit.discussion = discussion
    return hit


_ZOOM = "https://api.zoom.us/v2/meetings/{}/recordings"


def _meeting_lines(st: Any, runbook: str = "page the on-call") -> tuple[Any, Any]:
    """A handbook passage, a meeting's, a runbook passage and a second meeting's, in that
    order of score: the two meeting lines are items 1 and 3 of the section."""
    from server.memory.app.context_pack import _put_knowledge

    first = _said(recording_link="https://zoom.us/rec/share/xyz")
    second = _said(recording_link="https://zoom.us/rec/share/uvw")
    _put_knowledge(
        st,
        [
            _passage("kb://handbook", "deploy on tuesdays"),
            _passage(_ZOOM.format("abc"), "Ben: drop the cache", first),
            _passage("kb://runbook", runbook),
            _passage(_ZOOM.format("def"), "Ben: keep the queue", second),
        ],
    )
    return first, second


def _items(section: str) -> list[str]:
    return [line for line in section.splitlines() if line.startswith("- ")]


def test_a_meeting_passage_names_who_said_it_and_when() -> None:
    """Fails when a pack line cited from a meeting leaves out the day it was said, its
    speakers, the time and offset of its first turn or its link, or when an entry of the
    output's `discussion` list does not give the index of the line it describes among
    every line of the section, plain passages counted."""
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import _PackState, _render_checked_pack

    st = _PackState(ContextPackInput(org="o", namespace="ns", agent="a"), {})
    first, second = _meeting_lines(st)
    out = _render_checked_pack(st, None, None)
    knowledge = st.sections["knowledge"]
    assert knowledge.startswith("speaker=: who speaks in the cited text")
    items = _items(knowledge)
    assert items == [
        "- [knowledge:ns/kb://handbook source=knowledge] deploy on tuesdays",
        f"- [knowledge:ns/{_ZOOM.format('abc')} source=knowledge date=2026-11-03 "
        "speaker=Ben,Ana at=14:12Z offset=12:34 link=https://zoom.us/rec/share/xyz] "
        "Ben: drop the cache",
        "- [knowledge:ns/kb://runbook source=knowledge] page the on-call",
        f"- [knowledge:ns/{_ZOOM.format('def')} source=knowledge date=2026-11-03 "
        "speaker=Ben,Ana at=14:12Z offset=12:34 link=https://zoom.us/rec/share/uvw] "
        "Ben: keep the queue",
    ]
    assert [(e.section, e.item_index, e.discussion) for e in out.discussion] == [
        ("knowledge", 1, first),
        ("knowledge", 3, second),
    ]
    for entry in out.discussion:
        assert items[entry.item_index].startswith(f"- [{entry.citation} ")


def test_a_cut_pack_lists_the_meeting_lines_it_kept() -> None:
    """The pack's budget cuts it inside the runbook passage, after the first meeting line:
    fails when `discussion` still lists the second meeting, whose line is not served."""
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import _PackState, _render_checked_pack

    asked = ContextPackInput(
        org="o",
        namespace="ns",
        agent="a",
        token_budget=500,
        section_token_budgets={"knowledge": 3000},
    )
    st = _PackState(asked, {})
    first, _ = _meeting_lines(st, runbook="page the on-call " * 200)
    out = _render_checked_pack(st, None, None)
    # The section holds all four lines; the pack prints only the first two in full.
    assert len(_items(st.sections["knowledge"])) == 4
    assert out.truncated and "Ben: keep the queue" not in out.rendered
    assert "Ben: drop the cache" in out.rendered
    assert [(e.item_index, e.discussion) for e in out.discussion] == [(1, first)]


def test_a_meet_export_passage_links_its_drive_file() -> None:
    """A Meet export has no recording link: its line links the Drive file the passage was
    read from, and its entry names the document's title and the meeting's time."""
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import _PackState, _put_knowledge, _render_checked_pack

    drive = "https://docs.google.com/document/d/1abc/edit"
    export = _said().model_copy(update={"time_precision": "marker"})
    st = _PackState(ContextPackInput(org="o", namespace="ns", agent="a"), {})
    _put_knowledge(st, [_passage("gdrive://1abc", "Ben: ship it", export, source_link=drive)])
    out = _render_checked_pack(st, None, None)
    assert f" link={drive}] Ben: ship it" in st.sections["knowledge"]
    [entry] = out.discussion
    assert entry.discussion.title == "Weekly sync" and entry.discussion.item_time is not None
