"""Unit tests for server/knowledge/app/search.py."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any

import pytest

from server.core import ch as ch_mod
from server.knowledge.api.models_knowledge import KnowledgeSearchInput, KnowledgeSearchOutput
from server.knowledge.app import bm25 as knowledge_bm25
from server.knowledge.app import knowledge_search, lexical_leg, pg_serving, search_legs
from server.knowledge.app.search import (
    ChunkHit,
    HybridSearchQuery,
    hybrid_search,
    keys_search,
    lexical_search,
)
from server.knowledge.domain.date_range import DateRange
from server.observability import degradations, provider_health


class StubCH:
    def __init__(self) -> None:
        self.query_all_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_all_returns: list[list[dict[str, Any]]] = []

    async def query_all(self, sql, params=None):
        self.query_all_calls.append((sql, params or {}))
        return self.query_all_returns.pop(0) if self.query_all_returns else []


def _row() -> dict[str, Any]:
    return {
        "namespace": "ns",
        "source_uri": "kb://policy.md",
        "chunk_idx": 0,
        "doc_version": 11,
        "content": "Deploy Tue/Thu.",
        "context": "Runbook\nOps > Deploys",
        "tags": ["policy"],
        "chunk_metadata": '{"section_path": ["Ops", "Deploys"], "section_depth": 2}',
        "distance": 0.21,
    }


def _q(**overrides) -> HybridSearchQuery:
    base = {
        "org": "clickhouse",
        "namespaces": ("ns",),
        "embedding_model": "text-embedding-3-small",
        "query_vec": [0.1] * 1536,
        "top_k": 10,
    }
    base.update(overrides)
    return HybridSearchQuery(**base)


@pytest.mark.asyncio
async def test_hybrid_search_emits_canonical_filters() -> None:
    ch = StubCH()
    ch.query_all_returns.append([_row()])
    dated = DateRange(datetime(2024, 3, 1), datetime(2024, 3, 31))
    out = await hybrid_search(_q(dated=dated, tags=["policy"], tags_every=True), ch=ch)
    sql, params = ch.query_all_calls[0]
    assert "doc_superseded_at IS NULL" in sql
    assert "embedding_dim > 0" in sql
    assert "embedding_model = {model:String}" in sql
    # Under a date range and the every-tag switch the bare distance is still the one
    # sort key, straight before the limit: the shape that pushes the top-k into the scan.
    assert "dated_at >= {dated_since:DateTime}" in sql
    assert re.search(r"ORDER BY distance ASC\s+LIMIT \{top_k:UInt32\}", sql)
    assert sql.count("ORDER BY") == 1
    assert params["model"] == "text-embedding-3-small"
    assert len(out) == 1 and isinstance(out[0], ChunkHit)
    # Which write inserted the chunk: what the Postgres authority's check reads.
    assert "doc_version," in sql and out[0].doc_version == 11
    assert "context," in sql and out[0].context == "Runbook\nOps > Deploys"


@pytest.mark.asyncio
async def test_tag_filter_applies_hasany() -> None:
    ch = StubCH()
    ch.query_all_returns.append([])
    await hybrid_search(_q(tags=["sec", "policy"]), ch=ch)
    sql, params = ch.query_all_calls[0]
    assert "hasAny(tags, {tags:Array(String)})" in sql
    assert params["tags"] == ["sec", "policy"]


@pytest.mark.asyncio
async def test_no_tags_omits_hasany_clause() -> None:
    ch = StubCH()
    ch.query_all_returns.append([])
    await hybrid_search(_q(), ch=ch)
    sql, params = ch.query_all_calls[0]
    assert "hasAny(tags" not in sql
    assert "tags" not in params


@pytest.mark.asyncio
async def test_recency_cutoff_filters_ingested_at() -> None:
    ch = StubCH()
    ch.query_all_returns.append([])
    await hybrid_search(_q(since_seconds=3600), ch=ch)
    sql, params = ch.query_all_calls[0]
    assert "ingested_at >= {since:DateTime}" in sql
    assert "since" in params


@pytest.mark.asyncio
async def test_hits_hydrate_with_typed_int_chunk_idx() -> None:
    """Defensive: chunk_idx from CH could be UInt32 (cast); hydration
    forces Python int so downstream comparisons don't surprise."""
    ch = StubCH()
    ch.query_all_returns.append([{**_row(), "chunk_idx": 5}])
    out = await hybrid_search(_q(), ch=ch)
    assert isinstance(out[0].chunk_idx, int)
    assert out[0].chunk_idx == 5


@pytest.mark.asyncio
async def test_hits_carry_the_section_breadcrumb_and_tolerate_missing_metadata() -> None:
    ch = StubCH()
    legacy = _row()
    legacy.pop("chunk_metadata")
    ch.query_all_returns.append([_row(), legacy, {**_row(), "chunk_metadata": "not json"}])
    out = await hybrid_search(_q(), ch=ch)
    sql, _ = ch.query_all_calls[0]
    assert "chunk_metadata," in sql
    assert out[0].section_path == ("Ops", "Deploys") and out[0].section == "Ops > Deploys"
    assert out[1].section_path == () and out[1].section == ""
    assert out[2].section_path == ()


@pytest.mark.asyncio
async def test_uri_prefix_scope_is_a_startswith_range() -> None:
    """Each prefix becomes startsWith(source_uri, …) over the
    sort-key column; several prefixes are OR-ed; empty strings are dropped."""
    ch = StubCH()
    ch.query_all_returns.append([_row()])
    await hybrid_search(_q(uri_prefixes=["kb://ops/", "", "kb://policy"]), ch=ch)
    sql, params = ch.query_all_calls[0]
    assert "(startsWith(source_uri, {pfx0:String}) OR startsWith(source_uri, {pfx1:String}))" in sql
    assert params["pfx0"] == "kb://ops/" and params["pfx1"] == "kb://policy"
    assert "pfx2" not in params


@pytest.mark.asyncio
async def test_no_uri_prefix_means_no_scope_clause() -> None:
    ch = StubCH()
    ch.query_all_returns.append([_row()])
    await hybrid_search(_q(), ch=ch)
    sql, _ = ch.query_all_calls[0]
    assert "startsWith(source_uri" not in sql


@pytest.mark.asyncio
async def test_shared_only_reads_no_user_document(monkeypatch: pytest.MonkeyPatch) -> None:
    """A read made for the namespace and not for a caller takes only chunks written for
    no one user, on every leg: a passage of a document written for one user would
    otherwise count as one of a shared document."""
    for search in (hybrid_search, lexical_search, keys_search):
        for shared_only in (True, False):
            ch = StubCH()
            query = _q(
                shared_only=shared_only,
                tokens=["refund"],
                idfs=[1.0],
                avgdl=10.0,
                keys=["refund"],
            )
            await search(query, ch=ch)
            asked_sql = [sql for sql, _ in ch.query_all_calls]
            assert asked_sql, search.__name__
            for sql in asked_sql:
                assert ("user_id = '-'" in sql) is shared_only, (search.__name__, shared_only)
    # No operation's wire model can ask for it.
    assert "shared_only" not in knowledge_search.KnowledgeSearchInput.model_fields

    # The namespace's own read asks every leg for shared chunks alone, and keeps the
    # passages that answer the question: a close one, or an exact-key match.
    asked: list[HybridSearchQuery] = []
    close = knowledge_search._close()
    ranked = [
        ChunkHit("ns", "kb://a.md", 0, "close", [], distance=1.0 - close),
        ChunkHit("ns", "kb://b.md", 0, "far", [], distance=1.0 - close + 0.01),
        ChunkHit("ns", "kb://c.md", 0, "key", [], distance=0.9, keys_matched=("refund",)),
        ChunkHit("ns", "kb://d.md", 0, "past the width", [], distance=0.0),
    ]

    class Pools:
        async def ranked(self) -> list[ChunkHit]:
            return ranked

        async def read(self, served: list[ChunkHit], keep: Any) -> tuple[list[ChunkHit], int]:
            # The rule that judges a hit taking a place keeps one hit per chunk too.
            assert keep.func is pg_serving.keep_served_chunks
            return served, 0

    async def collect(query: HybridSearchQuery, mode: str, **kw: Any) -> Pools:
        assert mode == "hybrid"
        asked.append(query)
        return Pools()

    async def served_search(org: str, fetch: Any, k: int) -> tuple[list[Any], int]:
        return await fetch(k), 0

    class Embedder:
        model_name = "fake"

        async def embed(self, text: str) -> list[float]:
            return [0.5]

    monkeypatch.setattr(search_legs, "collect", collect)
    monkeypatch.setattr(pg_serving, "served_search", served_search)
    monkeypatch.setattr(knowledge_search, "get_embedder", Embedder)
    hits = await knowledge_search.shared_passages("o", "ns", "what is the refund window", 3)
    assert [h.content for h in hits] == ["close", "key"]
    (query,) = asked
    assert query.shared_only and (query.org, query.namespaces, query.top_k) == ("o", ("ns",), 3)


class _Embedder:
    model_name = "fake"

    async def embed(self, text: str) -> list[float]:
        return [0.5]


class _LexicalStores:
    """The statements of the lexical leg, answered from chunks held here: each is
    `(namespace, source_uri, score, distance)`. The namespaces of `posted` are ranked
    from their postings, which hold `dead` ids with no chunk row above every chunk."""

    def __init__(
        self,
        chunks: list[tuple[str, str, float, float]],
        *,
        posted: tuple[str, ...] = (),
        dead: int = 0,
    ) -> None:
        self.chunks = chunks
        self.posted = frozenset(posted)
        self.dead = dead
        self.windows: list[int] = []

    def _key(self, at: int) -> tuple[str, str, int, int]:
        return (self.chunks[at][0], self.chunks[at][1], 0, 7)

    def _scored(self, at: int) -> dict[str, Any]:
        score = self.chunks[at][2]
        return {"lexical": score, "lexical_bits": int(score * 1000)}

    def _of(self, namespaces: list[str]) -> list[int]:
        return [at for at, chunk in enumerate(self.chunks) if chunk[0] in namespaces]

    def _row(self, at: int) -> dict[str, Any]:
        namespace, uri, _score, distance = self.chunks[at]
        return {
            "namespace": namespace,
            "source_uri": uri,
            "chunk_idx": 0,
            "doc_version": 7,
            "content": uri,
            "context": "",
            "tags": [],
            "distance": distance,
        }

    async def postings_namespaces(self, ch: Any, **asked: Any) -> frozenset[str]:
        return self.posted & frozenset(asked["namespaces"])

    async def text_ranked(self, ch: Any, where: Any, params: dict[str, Any], *, window: int) -> Any:
        found = sorted(self._of(params["nss"]), key=lambda at: (-self.chunks[at][2], self._key(at)))
        return [self._row(at) | self._scored(at) for at in found[:window]]

    async def tie_group(
        self, ch: Any, where: Any, params: dict[str, Any], *, bits: int, places: int, **kw: Any
    ) -> list[dict[str, Any]]:
        tied = [at for at in self._of(params["nss"]) if self._scored(at)["lexical_bits"] == bits]
        return [self._row(at) for at in sorted(tied, key=lambda at: self.chunks[at][3])[:places]]

    async def postings_ranked(
        self, ch: Any, params: dict[str, Any], *, window: int, after: Any = None, **kw: Any
    ) -> list[dict[str, Any]]:
        self.windows.append(window)
        dead = [
            {"version_id": 10_000 + i, "chunk_idx": 0, "lexical": 9.0, "lexical_bits": 9000}
            for i in range(self.dead)
        ]
        live = sorted(self._of(params["nss"]), key=lambda at: (-self.chunks[at][2], at))
        ranked = dead + [{"version_id": at, "chunk_idx": 0} | self._scored(at) for at in live]
        ids = [r["version_id"] for r in ranked]
        start = ids.index(after[1]) + 1 if after else 0
        return ranked[start : start + window]

    async def postings_keys(self, ch: Any, org: str, namespaces: Any, ids: Any) -> dict[Any, Any]:
        return {(v, c): self._key(v) for v, c in ids if v < len(self.chunks)}

    async def chunks_at(self, keys: Any, fields: str, where: Any, params: Any, *, ch: Any) -> Any:
        held = {self._key(at): self._row(at) for at in range(len(self.chunks))}
        return [held[key] for key in keys if key in held]


def _serve_search(monkeypatch: pytest.MonkeyPatch, stores: _LexicalStores) -> None:
    """`knowledge.search` over `stores`: the lexical leg runs as it is and sends its
    statements to them, the other two legs find nothing, and no provider is called."""

    async def no_hits(q: Any) -> list[ChunkHit]:
        return []

    async def stats(ch: Any, **asked: Any) -> tuple[float, list[float]]:
        return 10.0, [1.0] * len(asked["tokens"])

    async def named(org: str, namespace: str, names: list[str]) -> list[str]:
        return names

    async def every_pass(input: Any, namespaces: list[str], run: Any) -> Any:
        return await run(namespaces)

    degradations.begin()
    monkeypatch.setattr(knowledge_search, "get_embedder", _Embedder)
    monkeypatch.setattr(knowledge_search, "readable_namespaces", named)
    monkeypatch.setattr(knowledge_search, "_search_private_first", every_pass)
    monkeypatch.setattr(ch_mod, "get_client", StubCH)
    monkeypatch.setattr(search_legs.search, "hybrid_search", no_hits)
    monkeypatch.setattr(search_legs.search, "keys_search", no_hits)
    monkeypatch.setattr(knowledge_bm25, "lexical_stats", stats)
    monkeypatch.setattr(knowledge_bm25, "postings_namespaces", stores.postings_namespaces)
    monkeypatch.setattr(lexical_leg.lexical, "ranked", stores.text_ranked)
    monkeypatch.setattr(lexical_leg.lexical, "tie_group", stores.tie_group)
    monkeypatch.setattr(lexical_leg.chunk_terms, "ranked", stores.postings_ranked)
    monkeypatch.setattr(lexical_leg.chunk_terms, "group_nearest", stores.tie_group)
    monkeypatch.setattr(lexical_leg.chunk_terms, "keys", stores.postings_keys)
    monkeypatch.setattr(lexical_leg.source_candidates, "chunks_at", stores.chunks_at)


async def _answer(namespaces: list[str], **fields: Any) -> KnowledgeSearchOutput:
    asked: dict[str, Any] = {"search_mode": "lexical", "collapse_sections": False} | fields
    return await knowledge_search.handle_knowledge_search(
        KnowledgeSearchInput(
            org="o", namespace=namespaces[0], namespaces=namespaces, query="deploy", **asked
        )
    )


@pytest.mark.asyncio
async def test_the_answer_names_the_lexical_method_per_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A namespace whose postings are complete, one ranked from its text, both in one
    request, and a search with no lexical leg. Fails when the answer leaves out a
    method that ranked a namespace of the request, names one that ranked none, or names
    a method for a search that ran no lexical leg."""
    stores = _LexicalStores(
        [("posted", "kb://a.md", 3.0, 0.2), ("plain", "kb://b.md", 2.0, 0.4)], posted=("posted",)
    )
    _serve_search(monkeypatch, stores)
    for namespaces, methods, found in (
        (["posted"], ["postings"], ["kb://a.md"]),
        (["plain"], ["text"], ["kb://b.md"]),
        (["posted", "plain"], ["postings", "text"], ["kb://a.md", "kb://b.md"]),
    ):
        for mode in ("lexical", "hybrid"):
            out = await _answer(namespaces, search_mode=mode)
            assert out.lexical_methods == methods, (namespaces, mode)
            assert [hit.source_uri for hit in out.results] == found, (namespaces, mode)
            assert out.tie_shortlisted_legs == []
    semantic = await _answer(["posted", "plain"], search_mode="semantic")
    assert (semantic.lexical_methods, semantic.tie_shortlisted_legs) == ([], [])
    # Always on the wire, empty when nothing applies.
    assert semantic.model_dump()["lexical_methods"] == []
    assert semantic.model_dump()["tie_shortlisted_legs"] == []
    assert degradations.current() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("posted", [(), ("n",)])
async def test_a_shortlisted_tie_group_is_named_in_the_answer(
    monkeypatch: pytest.MonkeyPatch, posted: tuple[str, ...]
) -> None:
    """Five chunks share the score at the cut of a page of two, more than the four the
    ranking returns: the two nearest are served and the answer names the leg. Three
    such chunks end inside the ranked rows and are ordered by their own distances.
    Fails when the answer does not say that the short list chose the page's rows, or
    says so of a tie group that was read whole."""
    tied = [("n", f"kb://{i}.md", 2.0, 0.9 - i / 10) for i in range(5)]
    _serve_search(monkeypatch, _LexicalStores(tied, posted=posted))
    out = await _answer(["n"], top_k=2)
    assert [hit.source_uri for hit in out.results] == ["kb://4.md", "kb://3.md"]
    assert out.tie_shortlisted_legs == ["lexical"]

    _serve_search(monkeypatch, _LexicalStores(tied[:3], posted=posted))
    whole = await _answer(["n"], top_k=2)
    assert [hit.source_uri for hit in whole.results] == ["kb://2.md", "kb://1.md"]
    assert whole.tie_shortlisted_legs == []


@pytest.mark.asyncio
async def test_a_tie_group_below_the_merged_page_names_no_leg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page of two over a namespace ranked from postings and one ranked from text,
    whose own page ends in a tie group ordered through the short list. Two chunks of
    the first outscore the group: the merged page holds no row of it. Fails when the
    answer names a leg whose short list chose no row of the page served, or names none
    when one chunk outscores the group and a row of it takes the last place."""
    tied = [("plain", f"kb://{i}.md", 2.0, 0.9 - i / 10) for i in range(5)]
    above = [("posted", "kb://a.md", 5.0, 0.3), ("posted", "kb://b.md", 4.0, 0.3)]
    _serve_search(monkeypatch, _LexicalStores(above + tied, posted=("posted",)))
    out = await _answer(["posted", "plain"], top_k=2)
    assert [hit.source_uri for hit in out.results] == ["kb://a.md", "kb://b.md"]
    assert out.lexical_methods == ["postings", "text"] and out.tie_shortlisted_legs == []

    _serve_search(monkeypatch, _LexicalStores(above[:1] + tied, posted=("posted",)))
    split = await _answer(["posted", "plain"], top_k=2)
    assert [hit.source_uri for hit in split.results] == ["kb://a.md", "kb://4.md"]
    assert split.tie_shortlisted_legs == ["lexical"]


@pytest.mark.asyncio
async def test_a_deeper_page_replaces_the_page_fetched_before_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Five chunks of one score: a page of two is cut through the short list, and a page
    of four reads the group whole. A search fetches the page of two and then, as under
    the Postgres authority once a stale hit left a full page, the page of four, which it
    serves. Fails when its answer still names the leg of the page the deeper one
    replaced."""
    tied = [("n", f"kb://{i}.md", 2.0, 0.9 - i / 10) for i in range(5)]
    _serve_search(monkeypatch, _LexicalStores(tied))
    once = await _answer(["n"], top_k=2)
    assert once.tie_shortlisted_legs == ["lexical"]

    async def twice(org: str, fetch: Any, k: int, **_: Any) -> tuple[list[ChunkHit], int]:
        await fetch(k)
        return await fetch(2 * k), 0

    monkeypatch.setattr(pg_serving, "served_search", twice)
    out = await _answer(["n"], top_k=2)
    assert [hit.source_uri for hit in out.results] == ["kb://4.md", "kb://3.md"]
    assert (out.lexical_methods, out.tie_shortlisted_legs) == (["text"], [])


@pytest.mark.asyncio
async def test_a_short_page_adds_a_note_and_stays_out_of_provider_health(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The postings rank more ids with no chunk row than the five windows of a search
    read, above a live chunk: the page is returned short. Fails when the answer does
    not say so in `degraded`, or when the note marks a provider as failing: the state
    of a namespace's postings is no provider's fault."""
    stores = _LexicalStores([("n", "kb://a.md", 1.0, 0.1)], posted=("n",), dead=200)
    _serve_search(monkeypatch, stores)
    provider_health.reset()
    out = await _answer(["n"], top_k=2)
    assert stores.windows == [4, 8, 16, 32, 64]
    assert out.results == [] and out.lexical_methods == ["postings"]
    assert degradations.on_response(out.model_dump())["degraded"] == [
        "knowledge: lexical_page_short"
    ]
    assert provider_health.status()["providers"] == {}

    # Fewer dead ids than the windows read: the live chunk is found and nothing is noted.
    stores = _LexicalStores([("n", "kb://a.md", 1.0, 0.1)], posted=("n",), dead=100)
    _serve_search(monkeypatch, stores)
    full = await _answer(["n"], top_k=2)
    assert [hit.source_uri for hit in full.results] == ["kb://a.md"]
    assert degradations.current() == []


async def test_a_documented_page_names_the_turns_its_hits_cite(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A chunk of a meeting over three turns, with a sentence window inside the second.
    The hit's kind is known only once its document is read, and no row is found for a
    hit read before that. Fails when `_documented` serves the hit without `discussion`,
    or when `include_turns` does not list every cited turn or `narrow_spans` the
    window's."""
    from datetime import UTC, timedelta

    from server.knowledge.api.models_knowledge import _SearchHit
    from server.knowledge.app import discussion_hits, hit_documents
    from server.knowledge.domain.discussion import Turn, TurnMap

    start = datetime(2026, 11, 3, 14, 0, tzinfo=UTC)
    turns = tuple(
        Turn(
            turn_id=n,
            speaker=name,
            speaker_ref=-1,
            offset_start_ms=n * 60_000,
            offset_end_ms=n * 60_000 + 30_000,
            said_at=start + timedelta(minutes=n),
            char_start=(n - 1) * 100,
            char_end=n * 100,
            permalink="",
            asr_confidence=None,
            recording_file=1,
        )
        for n, name in enumerate(("Ben", "Ana", "Cy"), 1)
    )
    meeting = TurnMap(
        kind="meeting",
        item_type="meeting_transcript",
        item_time=start,
        time_precision="turn",
        recording_start=start,
        recording_link="",
        topic="Weekly",
        participants=(),
        turns=turns,
        low_confidence=(),
        confidence_available=False,
        recording_files=1,
    )

    async def fill(org: str, hits: list[_SearchHit]) -> dict[Any, Any]:
        for hit in hits:
            hit._discussion_kind = "meeting"  # what the hit's document row says
        return {}

    async def page_rows(org: str, keys: Any) -> list[dict[str, Any]]:
        return []

    async def turn_maps_many(org: str, keys: Any, **_: Any) -> dict[Any, TurnMap]:
        return dict.fromkeys(keys, meeting)

    monkeypatch.setattr(hit_documents, "fill", fill)
    monkeypatch.setattr(hit_documents, "page_rows", page_rows)
    monkeypatch.setattr(discussion_hits.discussion_turns, "turn_maps_many", turn_maps_many)

    async def cited(asked: KnowledgeSearchInput) -> list[int]:
        # chars 50-250 of the transcript, its window 120-170
        hit = _SearchHit(
            source_uri="zoom://m/1",
            chunk_idx=0,
            content="x" * 200,
            tags=[],
            distance=0.1,
            similarity=0.9,
            namespace="n",
            revision=2,
            span="ok",
            span_start=70,
            span_end=120,
        )
        hit._char_start = 50
        await knowledge_search._documented(asked, [hit])
        assert hit.discussion is not None
        return [turn.turn_id for turn in hit.discussion.turns]

    asked = KnowledgeSearchInput(org="o", namespace="n", query="q")
    assert await cited(asked) == [1, 3]
    assert await cited(asked.model_copy(update={"include_turns": True})) == [1, 2, 3]
    assert await cited(asked.model_copy(update={"narrow_spans": True})) == [2]


def test_include_turns_leaves_a_cursor_valid() -> None:
    """`include_turns` changes what each hit lists, not which hits a page holds: a cursor
    of a request without it pages one with it."""
    asked = KnowledgeSearchInput(org="o", namespace="n", query="q")
    turns = asked.model_copy(update={"include_turns": True})
    assert knowledge_search._cursor_digest(asked) == knowledge_search._cursor_digest(turns)
