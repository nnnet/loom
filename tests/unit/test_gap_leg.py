"""The gap leg scores a search document the search overlay carries as the fact leg scores
the same document once ClickHouse holds it, sending the documents as external tables and
never in the statement's text, and the merge drops the fact leg's rows of a key the
overlay replaces (`server.memory.app.retrieval.gap_leg`)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest

from server.memory.app.retrieval import gap_leg, vector_search
from server.memory.domain.search_types import Overlay, SearchQuery
from server.memory.store.rows import build_embedding_row
from server.settings import settings
from tests.unit.clickhouse_local import CLICKHOUSE, EMBEDDINGS, FieldBoundCH, ddl

_VECTORS = ("embedding", "memory_key_embedding")


def _table_columns() -> dict[str, str]:
    """memory_embeddings' columns by name: each one's type, or for a MATERIALIZED one its
    expression."""
    body = ddl("memory_embeddings").split("(", 1)[1]
    columns = {}
    for line in body.splitlines():
        found = re.match(r"\s+`(\w+)` (.+?),?$", line)
        if not found:
            continue
        name, rest = found.groups()
        rest = re.sub(r" CODEC\(.*\)$", "", rest)
        if " MATERIALIZED " in rest:
            columns[name] = "= " + rest.split(" MATERIALIZED ", 1)[1]
        else:
            columns[name] = rest.split(" DEFAULT ", 1)[0]
    return columns


def test_the_documents_columns_are_the_tables() -> None:
    """Every stored column but the vectors is bound by the table's type, and the
    MATERIALIZED ones are computed by the table's expressions, so the rank terms read the
    same values over a document as over its stored row."""
    table = _table_columns()
    bound = dict(re.findall(r"(\w+) ((?:[^,(]|\([^()]*(?:\([^()]*\)[^()]*)*\))+)", gap_leg.COLUMNS))
    stored = {k: v for k, v in table.items() if not v.startswith("= ") and k not in _VECTORS}
    assert {k: v.strip() for k, v in bound.items()} == stored
    derived = {k: v.removeprefix("= ") for k, v in table.items() if v.startswith("= ")}
    assert gap_leg.DERIVED == derived


def _document(key: str, vector: list[float], version: int, **extra: Any) -> dict[str, Any]:
    return build_embedding_row(
        org="o",
        namespace="n",
        agent="a",
        user_id="u",
        session_id="-",
        memory_key=key,
        memory_type="semantic",
        content_excerpt=f"the deploy window for {key} is friday",
        embedding_model="m",
        embedding_dim=len(vector),
        embedding=vector,
        memory_key_embedding=[v / 2 for v in vector],
        memory_key_embedding_dim=len(vector),
        version=version,
        tags=["ops"],
        entities=["deploy"],
        **extra,
    )


def _vector(seed: int) -> list[float]:
    return [((i * seed) % 17 - 8) / 8 for i in range(3072)]


def _query(overlay: Overlay | None, mode: str, key_axis: bool) -> SearchQuery:
    return SearchQuery(
        org="o",
        namespace="n",
        agent="a",
        user_id="u",
        scope="private",
        embedding_model="m",
        query_vec=_vector(3),
        query_text="deploy window",
        top_k=5,
        search_mode=mode,
        key_axis=key_axis,
        entity_filter=["deploy"],
        execution_planes=("fact",),
        overlay=overlay,
    )


class _Legs:
    """The fact and gap legs' statements on clickhouse-local; every other read finds no
    rows."""

    def __init__(self, ch: FieldBoundCH) -> None:
        self.ch = ch
        self.gap_reads = 0

    async def query_all(
        self, sql: str, params: Any = None, *, external_data: Any = None, **_: Any
    ) -> list[Any]:
        if "FROM gap_rows" in sql:
            self.gap_reads += 1
            return await self.ch.query_all(sql, params, external_data=external_data)
        if "FROM loom.memory_embeddings AS e" in sql:
            return await self.ch.query_all(sql, params)
        return []

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> Any:
        rows = await self.query_all(sql, params)
        return rows[0] if rows else None


def _scored(hits: list[Any]) -> list[tuple[Any, ...]]:
    return [
        (h.memory_key, h.version, round(h.distance, 6), round(h.score_components["rank_score"], 6))
        for h in hits
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
@pytest.mark.parametrize("mode", ["semantic", "rrf", "lexical"])
@pytest.mark.parametrize("key_axis", [False, True])
async def test_an_overlaid_document_scores_as_its_stored_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str, key_axis: bool
) -> None:
    monkeypatch.setattr(settings, "memory_search_scan_max_threads", 0)
    documents = [_document("k1", _vector(5), 10), _document("k2", _vector(7), 11)]
    stored = FieldBoundCH(tmp_path / "stored", *EMBEDDINGS)
    await stored.insert("loom.memory_embeddings", documents)
    published = await vector_search(_query(None, mode, key_axis), ch=_Legs(stored))

    empty = _Legs(FieldBoundCH(tmp_path / "empty", *EMBEDDINGS))
    overlay = gap_leg.overlay(documents, {("a", "u", "-", "k1"): 10, ("a", "u", "-", "k2"): 11})
    overlaid = await vector_search(_query(overlay, mode, key_axis), ch=empty)

    assert published and _scored(overlaid) == _scored(published)
    assert empty.gap_reads == 1 and all(h.overlaid for h in overlaid)
    assert not any(h.overlaid for h in published)


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_the_overlay_replaces_the_rows_of_its_keys(tmp_path: Path) -> None:
    """A key's stored document through the overlay's version is dropped for the overlay's;
    a newer stored one (a later revision published first) is kept over the overlay's."""
    stored = FieldBoundCH(tmp_path / "stored", *EMBEDDINGS)
    await stored.insert(
        "loom.memory_embeddings",
        [_document("k1", _vector(5), 10), _document("k2", _vector(7), 30)],
    )
    overlay = gap_leg.overlay(
        (_document("k1", _vector(11), 20), _document("k2", _vector(13), 20)),
        {("a", "u", "-", "k1"): 20, ("a", "u", "-", "k2"): 20, ("a", "u", "-", "k3"): 5},
    )
    hits = await vector_search(_query(overlay, "semantic", False), ch=_Legs(stored))
    served = sorted((h.memory_key, h.version, h.overlaid) for h in hits)
    assert served == [("k1", 20, True), ("k2", 30, False)]


async def test_without_an_overlay_no_gap_statement_is_sent() -> None:
    """ClickHouse alone, or a namespace with nothing owed: the fact leg reads as before."""
    sent: list[str] = []

    class _CH:
        async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
            sent.append(sql)
            return []

    await vector_search(_query(None, "semantic", False), ch=_CH())
    await vector_search(_query(gap_leg.overlay((), {}), "semantic", False), ch=_CH())
    assert sent and not any("gap_rows" in sql for sql in sent)


def _row(key: str, version: int, distance: float, rank: float) -> dict[str, Any]:
    return {
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": key,
        "version": version,
        "value_distance": distance,
        "distance": distance,
        "rank_score": rank,
    }


@pytest.mark.parametrize("mode", ["semantic", "lexical"])
def test_the_merge_keeps_the_legs_order_and_limit(mode: str) -> None:
    overlay = gap_leg.overlay((), {("a", "u", "-", "old"): 4})
    q = _query(overlay, mode, False)
    fact = [_row("old", 4, 0.1, 0.9), _row("far", 1, 0.5, 0.2), _row("near", 2, 0.3, 0.6)]
    # "near" was published at 2 after the overlay's revision 1 of it was read
    gap = [_row("old", 5, 0.2, 0.7), _row("new", 6, 0.4, 0.4), _row("near", 1, 0.05, 0.95)]
    merged = gap_leg.overlaid(overlay, fact, gap, mode=q.search_mode, limit=3)
    assert [(r["memory_key"], r.get("overlaid", False)) for r in merged] == [
        ("old", True),
        ("near", False),
        ("new", True),
    ]


@pytest.mark.parametrize("key_axis", [False, True])
def test_a_documents_content_goes_in_the_tables_and_not_in_the_statement(key_axis: bool) -> None:
    """ClickHouse writes a statement's parameters into its text in system.query_log and
    system.processes, so nothing of a document is bound as one: its row and vectors travel
    as external tables in the request's body, the key vectors only on the key axis."""
    from server.memory.app.retrieval.fact_rank import _FactRankTerms

    document = _document("secret-key", _vector(5), 10)
    overlay = gap_leg.overlay([document], {})
    t = _FactRankTerms(*["0.0"] * 12)
    gap = gap_leg.gap_leg_sql(_query(overlay, "semantic", key_axis), ["1"], t, key_axis)
    assert gap is not None
    sql, data = gap
    assert "secret-key" not in sql and "deploy window" not in sql
    assert [f.name for f in data.files] == ["gap_rows", "gap_vectors"] + ["gap_keys"] * key_axis
    assert b"secret-key" in data.files[0].data
    # Each vector as its 3,072 BFloat16 values, two bytes each, not as text.
    assert len(data.files[1].data) == 4 + 2 + 2 * 3072
