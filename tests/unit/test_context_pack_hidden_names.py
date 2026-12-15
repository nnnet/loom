"""context.pack prints nothing for the search's `identity` block but one line for each
name a person marked not an entity: first in the memories section and inside its budget,
or alone when the search served no hit. A name the identity widened prints nothing."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

import pytest

from server.memory.api.models_context import ContextPackInput, ContextPackOutput
from server.memory.api.models_identity import IdentityDecisionRef, IdentityEntry
from server.memory.api.models_search import MemorySearchOutput, _MemorySearchHit
from server.memory.app.context_pack import handle_context_pack
from server.memory.app.search_tag_filter import stamp_row_tags

HIDDEN = "('todo' is marked not an entity in this namespace)"
_REF = IdentityDecisionRef(
    decision_id="d1",
    decision="not_entity",
    actor="human:ana",
    decided_at=datetime(2026, 12, 1, tzinfo=UTC),
)
TODO = IdentityEntry(
    asked="todo",
    display_name="todo",
    members_used=["todo"],
    members_total=1,
    hidden=True,
    decision=_REF,
)
TOM = IdentityEntry(
    asked="tom", display_name="thomas", members_used=["tom", "thomas"], members_total=2
)


def _hit(key: str, text: str, rank: float = 0.9) -> _MemorySearchHit:
    return stamp_row_tags(
        _MemorySearchHit(
            namespace="ns",
            memory_key=key,
            memory_type="semantic",
            content_excerpt=text,
            distance=0.1,
            similarity=0.9,
            rank_score=rank,
        ),
        (),
    )


def _pack(
    monkeypatch: pytest.MonkeyPatch,
    hits: list[_MemorySearchHit],
    block: list[IdentityEntry],
    **more: Any,
) -> ContextPackOutput:
    """The pack's memories section over a search that answers `hits` and the identity
    block `block`."""

    async def search(*a: Any, **k: Any) -> MemorySearchOutput:
        return MemorySearchOutput.model_construct(results=hits, identity=block or None)

    async def no_writers(*a: Any, **k: Any) -> dict[Any, Any]:
        return {}

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", search)
    monkeypatch.setattr("server.memory.store.actors_by_key", no_writers)
    pack = ContextPackInput(
        org="o", namespace="ns", agent="a", query="todo", only_sections=["memories"], **more
    )
    return asyncio.run(handle_context_pack(pack))


def test_a_hidden_name_leads_the_memories_section_once(monkeypatch: pytest.MonkeyPatch) -> None:
    out = _pack(monkeypatch, [_hit("list", "Ship the list.")], [TOM, TODO])
    assert out.sections["memories"].splitlines() == [
        HIDDEN,
        "- [memory:ns/list by=unknown] Ship the list.",
    ]
    assert out.rendered.count(HIDDEN) == 1
    # the line is no item: the section's rows and citations are its hits'
    assert out.section_meta["memories"]["citations"] == ["memory:ns/list"]
    assert out._served_rows == [("ns", "list")]


def test_a_widened_name_prints_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    out = _pack(monkeypatch, [_hit("list", "Ship the list.")], [TOM])
    assert out.sections["memories"] == "- [memory:ns/list by=unknown] Ship the list."
    assert "marked not an entity" not in out.rendered


def test_a_search_that_served_no_hit_prints_the_line_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no hit the section holds the line, which names a namespace other than the
    pack's."""
    other = TODO.model_copy(update={"namespace": "team"})
    out = _pack(monkeypatch, [], [other, TOM.model_copy(update={"namespace": "team"})])
    assert out.sections["memories"] == "('todo' is marked not an entity in namespace team)"
    assert out.section_meta["memories"]["citations"] == []


def test_the_line_is_inside_the_sections_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    """The hits are fitted to what the line leaves: the section is not cut after them."""
    hits = [_hit(f"k{i}", f"fact {i} " + "x" * 120, rank=0.9 - i / 100) for i in range(3)]
    out = _pack(monkeypatch, hits, [TODO], section_token_budgets={"memories": 80})
    lines = out.sections["memories"].splitlines()
    assert lines[0] == HIDDEN and len(lines) == 2
    assert lines[1].startswith("- [memory:ns/k0 by=unknown] fact 0 ")
    assert not out.section_meta["memories"]["truncated"]
