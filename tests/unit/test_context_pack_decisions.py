"""context.pack: decision-typed hits render as their own tagged section, and
`only_sections` restricts the pack to what a per-prompt caller asked for.

One memory.search feeds two planes on the wire: facts stay in
<memories>, decisions leave it and carry their structured record."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace as NS
from typing import Any

import pytest

from server.memory.api.models_context import ContextPackInput
from server.memory.api.models_search import MemorySearchOutput
from server.memory.app.context_pack import handle_context_pack
from server.memory.domain import code_change, served_label
from tests.unit.checked_pack_fakes import install_pack_target

_FACT = NS(
    namespace="ns",
    # the row's tags, as every search leg stamps them: none, so it applies everywhere
    _row_tags=(),
    memory_key="m1",
    content_excerpt="deploys are Tue/Thu",
    source="fact",
    source_resource_id="",
    rank_score=0.9,
    temporal_anchor="",
    valid_at="",
    memory_type="fact",
)
_DECISION = NS(
    namespace="ns",
    _row_tags=(),
    memory_key="d1",
    content_excerpt="we chose clickhouse",
    source="fact",
    source_resource_id="",
    rank_score=0.8,
    temporal_anchor="",
    valid_at="",
    memory_type="decision",
)
# what a block says once when a line it renders holds a link
_INDEXED = code_change.compared(["changed"])


def _search_stub(hits: list[Any]) -> Any:
    async def _h(*a: Any, **k: Any) -> Any:
        return MemorySearchOutput.model_construct(
            results=hits,
            abstain=False,
            abstain_reason="",
            retrieval_confidence=0.9,
            retrieval_risk="low",
            route_agreement=1.0,
        )

    return _h


def _dead_other_sections(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _empty(*a: Any, **k: Any) -> Any:
        return NS(
            rendered="",
            blocks=[],
            block_count=0,
            labels=[],
            section_count=0,
            entries=[],
            tokens_used=0,
            tokens_budget=0,
            truncated=False,
            matches=[],
        )

    for target in (
        "server.memory.app.working_memory.handle_working_memory_render",
        "server.memory.app.stack.handle_memory_stack",
        "server.memory.app.profile.handle_profile_render",
        "server.memory.app.procedure.handle_procedure_match",
    ):
        install_pack_target(monkeypatch, target, _empty)


def test_decision_hits_render_as_their_own_section(monkeypatch: pytest.MonkeyPatch) -> None:
    _dead_other_sections(monkeypatch)
    monkeypatch.setattr(
        # d1 recorded in two sessions: one line
        "server.memory.app.search.handle_memory_search",
        _search_stub([_FACT, _DECISION, NS(**{**vars(_DECISION), "rank_score": 0.7})]),
    )

    async def _records(ch: Any, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        assert keys == ["d1"]
        return {
            "d1": {
                "scenario": "pick a store for agent memory",
                "outcome": "ClickHouse",
                "reasoning": "one engine for vectors, text and time",
                "realized_outcome": "p95 under budget",
                "success": True,
                "made_at": "2026-09-01T10:00:00",
                "stage": "decided",
            }
        }

    monkeypatch.setattr("server.memory.app.decision._decision_records", _records)

    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="which store")
        )
    )

    assert "decisions" in out.sections and "memories" in out.sections
    dec = out.sections["decisions"]
    assert "[ns/d1 by=unknown] 2026-09-01 pick a store for agent memory" in dec
    assert "→ decided: ClickHouse" in dec
    assert "(because one engine for vectors, text and time)" in dec
    assert "realized: p95 under budget (succeeded)" in dec
    assert out.section_meta["decisions"]["citations"] == ["decision:ns/d1"]
    # The decision left the memories block; the fact stayed.
    assert "d1" not in out.sections["memories"]
    assert "deploys are Tue/Thu" in out.sections["memories"]
    assert "<decisions>" in out.rendered
    labels = {b.section: b.label for b in out.blocks}
    assert labels["decisions"] == "governance.decisions"


def test_record_fetch_failure_falls_back_to_the_excerpt(monkeypatch: pytest.MonkeyPatch) -> None:
    _dead_other_sections(monkeypatch)
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search_stub([_DECISION]))

    async def _boom(*a: Any, **k: Any) -> Any:
        raise RuntimeError("records table missing")

    monkeypatch.setattr("server.memory.app.decision._decision_records", _boom)

    out = asyncio.run(
        handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", query="q"))
    )
    assert out.sections["decisions"] == "- [ns/d1 by=unknown] we chose clickhouse"
    assert "memories" not in out.sections  # the only hit was a decision


def test_a_decision_line_names_its_writer_also_when_the_reader_wrote_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only a memory line leaves the reader's own `by=` out: the reader's own decision
    names them, beside their own fact that names no writer."""
    from server.memory.app.provenance import writer_actor
    from tests.unit.principals import acting_as, principal

    _dead_other_sections(monkeypatch)
    monkeypatch.setattr(
        "server.memory.app.search.handle_memory_search", _search_stub([_FACT, _DECISION])
    )
    me = principal("writer", namespaces=("ns",), subject="alice@example.com", service_account=False)
    with acting_as(me):
        mine = writer_actor()

        async def _actors(org: str, keys: Any, **kw: Any) -> Any:
            row = {"agent": "a", "user_id": "-", "session_id": "-", "actor": mine}
            return {("ns", key): [row] for key in ("m1", "d1")}

        monkeypatch.setattr("server.memory.store.actors_by_key", _actors)
        out = asyncio.run(
            handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", query="q"))
        )
    assert out.sections["decisions"] == "- [ns/d1 by=human:alice@example.com] we chose clickhouse"
    assert out.sections["memories"] == "- [memory:ns/m1] deploys are Tue/Thu"


def test_include_decisions_false_keeps_them_in_memories(monkeypatch: pytest.MonkeyPatch) -> None:
    _dead_other_sections(monkeypatch)
    monkeypatch.setattr(
        "server.memory.app.search.handle_memory_search", _search_stub([_FACT, _DECISION])
    )

    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", include_decisions=False)
        )
    )
    assert "decisions" not in out.sections
    assert "we chose clickhouse" in out.sections["memories"]


def test_only_sections_skips_every_other_plane(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def _tracking(name: str) -> Any:
        async def _h(*a: Any, **k: Any) -> Any:
            calls.append(name)
            raise RuntimeError("should not have been called")

        return _h

    for target, name in (
        ("server.memory.app.working_memory.handle_working_memory_render", "working_memory"),
        ("server.memory.app.stack.handle_memory_stack", "memory_stack"),
        ("server.memory.app.profile.handle_profile_render", "profile"),
        ("server.knowledge.app.knowledge_search.handle_knowledge_search", "knowledge"),
        ("server.knowledge.app.session_search.search", "conversations"),
    ):
        install_pack_target(monkeypatch, target, _tracking(name))
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search_stub([_FACT]))

    async def _match(*a: Any, **k: Any) -> Any:
        calls.append("procedures")
        return NS(matches=[])

    monkeypatch.setattr("server.memory.app.procedure.handle_procedure_match", _match)

    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(
                org="o",
                namespace="ns",
                agent="a",
                query="q",
                include_knowledge=True,
                include_conversations=True,
                only_sections=["memories", "decisions", "procedures"],
            )
        )
    )
    assert calls == ["procedures"]
    assert list(out.sections) == ["memories"]


def test_only_sections_rejects_unknown_names() -> None:
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        ContextPackInput(org="o", namespace="ns", agent="a", only_sections=["impact"])  # type: ignore[list-item]


def test_a_decision_whose_reasoning_is_its_outcome_gives_no_because(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _dead_other_sections(monkeypatch)
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search_stub([_DECISION]))
    ban = "Client-side retries only; no server retry setting."

    async def _records(ch: Any, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        rec = {"scenario": "where requests are retried", "outcome": ban, "reasoning": ban}
        return {"d1": {**rec, "stage": "decided"}}

    monkeypatch.setattr("server.memory.app.decision._decision_records", _records)
    out = asyncio.run(
        handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", query="retries"))
    )
    dec = out.sections["decisions"]
    assert f"→ decided: {ban}" in dec and "because" not in dec


def test_a_proposed_decision_renders_as_undecided(monkeypatch: pytest.MonkeyPatch) -> None:
    _dead_other_sections(monkeypatch)
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search_stub([_DECISION]))

    async def _records(ch: Any, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        # The record read says which decisions their writers recorded as proposed.
        return {"d1": {"scenario": "pick a store", "outcome": "Postgres", "stage": "proposed"}}

    monkeypatch.setattr("server.memory.app.decision._decision_records", _records)
    out = asyncio.run(
        handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", query="store"))
    )
    dec = out.sections["decisions"]
    # The hit's tags were not read, so the line takes its record's stage.
    line = dec.splitlines()[-1]
    assert line == "- [ns/d1 by=unknown] (undecided) pick a store → Postgres"
    assert dec.splitlines()[0] == (
        "undecided: put forward, never decided; "
        "lines marked undecided are not rules: ask the user before acting on one."
    )


def test_a_line_whose_code_changed_says_so_with_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _dead_other_sections(monkeypatch)
    changed = {"code_state": "changed", "code_changed_since": "c0ffee" * 4}
    fact = NS(**{**vars(_FACT), **changed})
    gone = {"code_state": "missing", "code_changed_since": "dead" * 10}
    decision = NS(**{**vars(_DECISION), **gone})
    moved = NS(**{**vars(_FACT), "memory_key": "m2", "code_state": "moved"})
    monkeypatch.setattr(
        "server.memory.app.search.handle_memory_search", _search_stub([fact, decision, moved])
    )

    async def _records(ch: Any, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        return {}

    monkeypatch.setattr("server.memory.app.decision._decision_records", _records)
    out = asyncio.run(
        handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", query="q"))
    )
    memories = out.sections["memories"]
    assert memories.splitlines()[0] == _INDEXED
    assert "code_state=changed@c0ffeec0ffee] deploys are Tue/Thu" in memories
    assert "code_state=moved] deploys are Tue/Thu" in memories
    assert (
        "(the code it is about is gone, commit deaddeaddead: check before relying on it) "
        "we chose clickhouse"
    ) in out.sections["decisions"]


def test_a_line_whose_code_moved_names_where_it_is_now(monkeypatch: pytest.MonkeyPatch) -> None:
    """A memory line carries the place ahead of its text, beside its label; a decision
    line in its note."""
    _dead_other_sections(monkeypatch)
    link = {
        "code_namespace": "code-a",
        "path": "src/reader.py",
        "symbol": "reader::load_rows",
        "start_line": 12,
        "end_line": 40,
        "state": "moved",
        "was_path": "src/reader.py",
        "was_symbol": "reader::fetch_rows",
    }
    now = "`reader::fetch_rows` is now `reader::load_rows` at src/reader.py:12-40"
    moved = NS(**{**vars(_FACT), "code_state": "moved", "code_moved": [link]})
    edited = {"code_state": "changed", "code_changed_since": "c0ffee" * 4, "code_moved": [link]}
    changed = NS(**{**vars(_FACT), "memory_key": "m2", **edited})
    decision = NS(**{**vars(_DECISION), **edited})
    plain = NS(**{**vars(_FACT), "memory_key": "m3", "code_state": "moved"})
    monkeypatch.setattr(
        "server.memory.app.search.handle_memory_search",
        _search_stub([moved, changed, decision, plain]),
    )

    async def _records(ch: Any, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        return {}

    monkeypatch.setattr("server.memory.app.decision._decision_records", _records)
    out = asyncio.run(
        handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", query="q"))
    )
    said, *lines = out.sections["memories"].splitlines()
    assert said == _INDEXED
    assert [ln.split("] ", 1)[1] for ln in lines] == [
        f"(code moved: {now}) deploys are Tue/Thu",
        f"(code moved: {now}) deploys are Tue/Thu",
        "deploys are Tue/Thu",
    ]
    assert [ln.split("] ", 1)[0].rsplit(" ", 1)[1] for ln in lines] == [
        "code_state=moved",
        "code_state=changed@c0ffeec0ffee",
        "code_state=moved",
    ]
    assert out.sections["decisions"].splitlines()[0] == _INDEXED
    assert (
        "(its code changed since it was written, commit c0ffeec0ffee: check before relying "
        f"on it; {now}) we chose clickhouse"
    ) in out.sections["decisions"]


def test_a_line_that_names_code_says_its_state_revision_and_write_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unlinked memory says so with the day it was written and the text it was written
    with; one whose code moved names the commit its link was anchored at; a fresh one
    says nothing of its link. The `date=` label stays the date the text is about."""
    _dead_other_sections(monkeypatch)
    cause = "the cause is in src/core/print_helpers.py:8"
    written = {"content_excerpt": cause, "created_at": "2026-03-02T10:00:00"}
    unlinked = NS(**{**vars(_FACT), **written, "code_state": "unlinked"})
    anchored = {"code_rev": "ba5e" * 10, "valid_at": "2025-01-15T00:00:00"}
    moved = NS(**{**vars(_FACT), **written, **anchored, "memory_key": "m2", "code_state": "moved"})
    fresh = NS(**{**vars(_FACT), **written, **anchored, "memory_key": "m4", "code_state": "fresh"})
    plain = NS(**{**vars(_FACT), "memory_key": "m3", "created_at": "2026-03-02T10:00:00"})

    def _memories(hits: list[Any]) -> list[str]:
        monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search_stub(hits))
        pack = ContextPackInput(org="o", namespace="ns", agent="a", query="q")
        return asyncio.run(handle_context_pack(pack)).sections["memories"].splitlines()

    assert _memories([unlinked, moved, fresh, plain]) == [
        code_change.compared(["unlinked", "moved"]),
        f"- [memory:ns/m1 by=unknown code_state=unlinked written=2026-03-02] {cause}",
        "- [memory:ns/m2 by=unknown date=2025-01-15 code_state=moved"
        f" rev=ba5eba5eba5e written=2026-03-02] {cause}",
        f"- [memory:ns/m4 by=unknown date=2025-01-15] {cause}",
        "- [memory:ns/m3 by=unknown] deploys are Tue/Thu",
    ]
    assert _memories([moved, plain])[0] == _INDEXED
    # nothing is said of a link's state when no line shows one
    assert _memories([fresh, plain]) == [
        f"- [memory:ns/m4 by=unknown date=2025-01-15] {cause}",
        "- [memory:ns/m3 by=unknown] deploys are Tue/Thu",
    ]


def test_every_governed_definition_leads_the_memories_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Four governed definitions from one namespace: the per-group cap never moves one
    below an ordinary fact."""
    _dead_other_sections(monkeypatch)
    governed = [
        NS(
            **{
                **vars(_FACT),
                "memory_key": f"definition/d{i}",
                "content_excerpt": f"term {i}",
                "rank_score": 5.0 - i,
                "memory_type": "definition",
                "governed": True,
            }
        )
        for i in range(4)
    ]
    # a row of another group, which the cap would otherwise put above the fourth
    other = NS(
        **{
            **vars(_FACT),
            "memory_key": "m2",
            "content_excerpt": "a resource row",
            "source_resource_id": "doc-1",
            "rank_score": 0.5,
        }
    )
    monkeypatch.setattr(
        "server.memory.app.search.handle_memory_search", _search_stub([*governed, _FACT, other])
    )
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", top_k=6)
        )
    )
    block = out.sections["memories"]
    positions = [block.index(f"term {i}") for i in range(4)]
    assert positions == sorted(positions) and positions[-1] < block.index("a resource row")


@pytest.mark.parametrize(
    ("matches", "digest_available"), [(True, True), (False, True), (True, False)]
)
def test_guided_decision_uses_the_served_statement(
    monkeypatch: pytest.MonkeyPatch, matches: bool, digest_available: bool
) -> None:
    from server.core.hashing import served_content_sha256
    from server.memory.domain.decision_statement import memory_value
    from server.memory.domain.use_guidance import guidance_for_row

    _dead_other_sections(monkeypatch)
    record = {
        "scenario": "pick a store",
        "outcome": "use SQLite",
        "stage": "decided",
        "reasoning": "keep setup local",
        "realized_outcome": "the store opened",
    }
    selected = record if matches else {**record, "outcome": "use ClickHouse"}
    guidance = guidance_for_row({"status": "conflicted"})
    hit = NS(
        **{
            **vars(_DECISION),
            "content_excerpt": (
                selected["scenario"] if matches and digest_available else memory_value(selected)
            ),
            "_guidance_content_sha256": (
                served_content_sha256(memory_value(selected)) if digest_available else ""
            ),
            "use_guidance": guidance,
        }
    )
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search_stub([hit]))

    async def records(ch: Any, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        return {"d1": record}

    monkeypatch.setattr("server.memory.app.decision._decision_records", records)
    out = asyncio.run(
        handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", query="store"))
    )

    assert selected["outcome"] in out.sections["decisions"]
    assert ("use SQLite" in out.sections["decisions"]) is matches
    assert ("decided:" in out.sections["decisions"]) is matches
    if matches:
        assert "because keep setup local" in out.sections["decisions"]
        assert "realized: the store opened" in out.sections["decisions"]
    (item,) = out.use_guidance
    assert item.citation == "decision:ns/d1"
    assert item.use_guidance == guidance


# --- undecided hits ------------------------------------------------------------

_IDEA = "Move CI caching to a Redis sidecar — floated by the assistant; the user said maybe later"
_LEGEND = served_label.legend(["(undecided, said=assistant)"], writer_shown=True)


def _undecided(base: Any, **over: Any) -> Any:
    return NS(**{**vars(base), "stage": "undecided", "said_by": "assistant", **over})


def test_undecided_hits_are_labelled_and_the_reply_explains_each_label_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _dead_other_sections(monkeypatch)
    idea = _undecided(_DECISION, memory_key="ci_cache_redis_sidecar", content_excerpt=_IDEA)
    pref = _undecided(
        _FACT,
        memory_key="test_run_before_commit",
        memory_type="preference",
        content_excerpt="Run the unit suite with pytest -x -q before each commit",
        temporal_anchor="2026-12-09",
    )
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search_stub([pref, idea]))

    async def _records(ch: Any, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        return {}

    monkeypatch.setattr("server.memory.app.decision._decision_records", _records)
    out = asyncio.run(
        handle_context_pack(ContextPackInput(org="o", namespace="ns", agent="a", query="ci"))
    )
    # every line here names its writer (no author was read), so the said part says whose
    assert out.sections["memories"].splitlines() == [
        _LEGEND,
        "- [memory:ns/test_run_before_commit by=unknown date=2026-12-09] "
        "(undecided, said=assistant) Run the unit suite with pytest -x -q before each commit",
    ]
    assert out.sections["decisions"].splitlines() == [
        _LEGEND,
        f"- [ns/ci_cache_redis_sidecar by=unknown] (undecided, said=assistant) {_IDEA}",
    ]
    # the raw reply prints each legend part once; each section keeps its own
    assert out.rendered.count(served_label.SAID_PART) == 1
    assert "<decisions>\n- [ns/ci_cache_redis_sidecar" in out.rendered


def test_startup_leaves_undecided_hits_out_and_asks_for_more(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app.context_pack import OUT_OF_LINE_SLACK, STARTUP_UNDECIDED_SLACK

    _dead_other_sections(monkeypatch)
    idea = _undecided(_FACT, memory_key="idea", content_excerpt="an idea")
    rules = [NS(**{**vars(_FACT), "memory_key": f"r{i}", "stage": "decided"}) for i in range(3)]
    asked: list[int] = []

    async def _search(inp: Any, *a: Any, **k: Any) -> Any:
        asked.append(inp.top_k)
        return await _search_stub([idea, *rules])()

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _search)
    out = asyncio.run(
        handle_context_pack(
            ContextPackInput(org="o", namespace="ns", agent="a", query="q", mode="startup", top_k=2)
        )
    )
    assert asked == [2 + OUT_OF_LINE_SLACK + STARTUP_UNDECIDED_SLACK]
    memories = out.sections["memories"]
    assert "an idea" not in memories and "undecided" not in memories
    assert [line.split("]")[0] for line in memories.splitlines()] == [
        "- [memory:ns/r0 by=unknown",
        "- [memory:ns/r1 by=unknown",
    ]
