"""`context.pack` serves a knowledge passage as a search would: its use guidance follows
the code its section describes (never `not_applicable` for a tracked section, `unknown`
when the marks could not be read), a section an open mark ranks lower is led by its
stale note and moved below its fresh peers, in the rendered pack too, and that note is
worded for the caller's review verdict from rules read beside the passages' documents."""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

import pytest

from server.knowledge.api.models_knowledge import _SearchHit
from server.knowledge.app import document_rules, hit_marks
from server.knowledge.app.marks_read import ServedDocumentMarks
from server.knowledge.store.documents import PageDocument
from server.memory.api.models_context import ContextPackInput
from server.memory.app import context_pack
from server.memory.domain.use_guidance import document_guidance
from server.observability import degradations
from tests.unit._served_marks import check, mark

ORG, NS = "acme", "docs"


def _passage(uri: str, score: float = 0.0, content: str = "") -> _SearchHit:
    hit = _SearchHit(
        source_uri=uri,
        chunk_idx=0,
        content=content or f"what {uri} says",
        tags=[],
        distance=0.2,
        similarity=0.8,
        namespace=NS,
        section_path=["Auth"],
        source_class="asserted",
        score=score,
    )
    # what the pack's search answered before its marks were read
    hit.use_guidance = document_guidance("asserted")
    return hit


def _row(uri: str) -> PageDocument:
    return PageDocument(
        namespace=NS,
        source_uri=uri,
        title="",
        source_link="",
        source_modified_at="",
        actor="human:dana",
        metadata="{}",
        version=1,
        content_sha256="sha",
        tags=[],
        format="",
        source_class="asserted",
        protected_by="",
    )


@pytest.fixture
def marked(monkeypatch: pytest.MonkeyPatch) -> None:
    """`doc://stale`'s section `Auth` holds a demoting code mark; no other document one."""

    async def rows(_org: str, keys: list[tuple[str, str]]) -> list[PageDocument]:
        return [_row(uri) for _ns, uri in keys]

    async def read(_org: str, _hits: Any, *, op: str) -> hit_marks.ServedPage:
        key = (NS, "doc://stale")
        doc = ServedDocumentMarks(key, None, (mark(),), (), {"r1": check()})
        return hit_marks.ServedPage({key: doc}, {"r1": "widgets"})

    monkeypatch.setattr(hit_marks, "page_rows", rows)
    monkeypatch.setattr(hit_marks, "read", read)


def _pack(passages: list[_SearchHit], knowledge_tokens: int | None = None) -> str:
    budgets = {} if knowledge_tokens is None else {"knowledge": knowledge_tokens}
    st = context_pack._PackState(
        ContextPackInput(org=ORG, namespace=NS, agent="a", section_token_budgets=budgets), {}
    )
    context_pack._put_knowledge(st, passages)
    return st.sections["knowledge"]


async def _served(*passages: _SearchHit) -> list[_SearchHit]:
    return await hit_marks.mark_passages(ORG, list(passages), op="context.pack")


async def test_a_marked_section_reaches_the_pack_with_its_note_and_guidance(marked: None) -> None:
    served = await _served(_passage("doc://stale"), _passage("doc://fresh"))
    assert [h.source_uri for h in served] == ["doc://fresh", "doc://stale"]
    fresh, stale = served
    assert fresh.use_guidance is not None and fresh.use_guidance.freshness.code == "not_applicable"
    assert stale.use_guidance is not None and stale.use_guidance.freshness.code == "changed"
    assert stale.use_guidance.next_step == "recheck_source"

    text = _pack(served)
    # the note leads the passage: the line under it holds the text
    assert stale.stale_note.strip() + "\n  what doc://stale says" in text
    assert "what doc://fresh says" in text and text.count("code_state=changed") == 1


async def test_a_stale_passage_prints_after_its_fresh_peers_and_is_cut_first(marked: None) -> None:
    """Fails when the pack orders passages by their search score: the stale one, ranked
    first by the search, would print first and keep its place under a tight budget."""
    long = "x" * 80
    served = await _served(
        _passage("doc://stale", 0.9, f"stale {long}"),
        _passage("doc://fresh-a", 0.8, f"fresh-a {long}"),
        _passage("doc://fresh-b", 0.7, f"fresh-b {long}"),
    )
    text = _pack(served)
    assert text.index("fresh-a") < text.index("fresh-b") < text.index("stale x")
    tight = _pack(served, knowledge_tokens=80)  # room for two passages
    assert "fresh-a" in tight and "fresh-b" in tight and "stale x" not in tight


@pytest.mark.review_rules
async def test_an_agents_passages_are_judged_by_rules_read_beside_their_documents(
    marked: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The rules read starts with the documents and marks reads, not after them: the
    documents read here answers only once the rules read has started. A namespace whose
    every document is protected words an agent's note for a protected document."""
    started = asyncio.Event()

    async def rules(_org: str, namespaces: Any, **_: Any) -> dict[str, Any]:
        started.set()
        every = {"prefix": "", "set_by": "human:ada", "set_at": datetime(2026, 1, 2)}
        return {ns: {"protected_prefixes": [every], "document_review": "off"} for ns in namespaces}

    async def rows(_org: str, keys: list[tuple[str, str]]) -> list[PageDocument]:
        await asyncio.wait_for(started.wait(), 1)
        return [_row(uri) for _ns, uri in keys]

    monkeypatch.setattr(document_rules.document_rules, "read", rules)
    monkeypatch.setattr(document_rules, "review_actor", lambda: "process:ci-bot")
    monkeypatch.setattr(hit_marks, "page_rows", rows)
    [stale] = await _served(_passage("doc://stale"))
    assert "protected: tell the user what should change" in stale.stale_note


async def test_a_failed_marks_read_serves_the_pack_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fails(*_a: Any, **_k: Any) -> Any:
        raise ConnectionError("clickhouse is away")

    monkeypatch.setattr(hit_marks, "page_rows", fails)
    degradations.begin()
    served = await _served(_passage("doc://a"))
    assert served[0].use_guidance is not None
    assert served[0].use_guidance.freshness.code == "unknown"
    # the note names the op that served the passages
    assert "context.pack: marks_unread (ConnectionError)" in degradations.current()


@pytest.fixture
def attached(monkeypatch: pytest.MonkeyPatch) -> list[tuple[list[str], list[Any], bool]]:
    """`attach_discussion` as it answers a meeting's passages: a passage whose document
    row its caller hands over names Ben, one with no row nobody; each call logged."""
    from server.knowledge.app import discussion_hits

    calls: list[tuple[list[str], list[Any], bool]] = []

    async def attach(
        org: str, hits: Any, *, include_turns: bool, narrow: bool = False, rows: Any = None
    ) -> None:
        calls.append(([h.source_uri for h in hits], sorted(rows or {}), include_turns))
        for hit in hits:
            if (hit.namespace, hit.source_uri) in (rows or {}):
                hit.discussion = _BEN

    monkeypatch.setattr(discussion_hits, "attach_discussion", attach)
    return calls


def _ben() -> Any:
    from server.knowledge.api.models_discussion import DiscussionHit

    return DiscussionHit(
        kind="meeting", title="Weekly", time_precision="turn", speakers=["Ben"], turn_count=1
    )


_BEN = _ben()


async def test_a_pack_names_who_said_its_passages_from_the_rows_its_marks_read(
    marked: None, attached: list[tuple[list[str], list[Any], bool]]
) -> None:
    """Fails when the pack's passages read their documents again for their speakers, or
    when the marks' document read does not hand its rows to the attach."""
    await _served(_passage("doc://a"), _passage("doc://b"))
    assert attached == [(["doc://a", "doc://b"], [(NS, "doc://a"), (NS, "doc://b")], False)]


class _Pool:
    """The knowledge pool a `CheckedPack` reads: what its current and its ordinary
    selection answer, and whether the current one is still fresh."""

    lost = False

    def __init__(self, *, fresh: bool) -> None:
        self._fresh = fresh

    async def current(self) -> list[_SearchHit]:
        return [_passage("doc://a", content="the current answer")]

    async def ordinary(self) -> list[_SearchHit]:
        return [_passage("doc://a", content="the ordinary answer")]

    def fresh(self) -> bool:
        return self._fresh

    def discard(self) -> None:
        pass


@pytest.mark.parametrize(
    ("path", "fresh", "served"),
    [
        ("current", True, "the current answer"),
        ("ordinary", True, "the ordinary answer"),
        # stale once marked: the attach does not keep the stale answer from falling back
        ("current", False, "the ordinary answer"),
    ],
)
async def test_every_pack_path_names_who_said_its_passages(
    marked: None,
    attached: list[tuple[list[str], list[Any], bool]],
    path: str,
    fresh: bool,
    served: str,
) -> None:
    """Fails when `current()`, `_fallback()` (through `ordinary()`) or the fallback of a
    stale `current()` serves a passage without its speakers."""
    prefix = context_pack._PackState(ContextPackInput(org=ORG, namespace=NS, agent="a"), {})
    pack = context_pack.CheckedPack(prefix, None, _Pool(fresh=fresh), False)  # type: ignore[arg-type]
    out = await getattr(pack, path)()
    [line] = [x for x in out.rendered.splitlines() if x.startswith("- [knowledge:")]
    assert " speaker=Ben]" in line and line.endswith(served)
    assert [d.discussion for d in out.discussion] == [_BEN]


async def test_a_failed_rules_read_keeps_the_rows_that_name_the_speakers(
    marked: None,
    attached: list[tuple[list[str], list[Any], bool]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a rules read that fails throws away the document rows read beside it:
    the passages would lose their speakers with their code state."""

    async def fails(*_a: Any, **_k: Any) -> Any:
        raise ConnectionError("clickhouse is away")

    monkeypatch.setattr(hit_marks, "reader_rules", fails)
    degradations.begin()
    [hit] = await _served(_passage("doc://a"))
    assert hit.discussion == _BEN and attached[0][1] == [(NS, "doc://a")]
    assert hit.use_guidance is not None and hit.use_guidance.freshness.code == "unknown"
    assert "context.pack: marks_unread (ConnectionError)" in degradations.current()
