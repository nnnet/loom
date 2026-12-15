"""`knowledge.search` through a namespace's document vector index, on a real ClickHouse
and through the server: on a built index a search and the same search by brute force
return the same rows, a retired, a deleted and a moved-out document never appear, a
restored one appears in the next search, and a search the index cannot answer says why
it was ranked by brute force.

A defect these fail on: a search that does not read a ready index, one whose rows
differ from the scan's, a retired version, a deleted or a moved-out document served
from its index row, a restored document the index read leaves out, a fallback where a
spare key should have answered, and an answer that names no method or no reason.

The method row is written through the state module, to the store that holds the state,
before the first write, so the server's writes carry their index rows; the build's
turns run in the test's process.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from tests.integration import _in_process, _vector_index
from tests.integration._resources import past_rate_limit, unique_org

pytestmark = pytest.mark.oldest_clickhouse

NS = "docs"
ANIMALS = (
    "otters",
    "herons",
    "badgers",
    "lynxes",
    "marmots",
    "ibises",
    "tapirs",
    "gannets",
    "wolverines",
    "pangolins",
    "axolotls",
    "kestrels",
)
PLACES = ("north ridge", "salt marsh", "birch grove", "tidal flat", "chalk quarry")


def _text(animal: str, place: str) -> str:
    """A document's text: its animal's five documents are the nearest to it by far, so
    a page of five is the same rows however the rest of the namespace ties."""
    return f"{animal} {animal} {animal} {animal} at the {place}"


def _documents() -> list[dict[str, str]]:
    return [
        {"source_uri": f"doc://{animal}/{place.replace(' ', '-')}", "content": _text(animal, place)}
        for animal in ANIMALS
        for place in PLACES
    ]


class _Namespace:
    def __init__(self, http: httpx.AsyncClient, label: str) -> None:
        self.http, self.org = http, unique_org(label)

    async def op(self, name: str, **body: Any) -> dict[str, Any]:
        sent = {"org": self.org, "namespace": NS, **body}
        r = await past_rate_limit(lambda: self.http.post(f"/v1/{name}", json=sent))
        assert r.status_code == 200, f"{name}: {r.status_code} {r.text[:300]}"
        return r.json()

    async def search(self, query: str, **over: Any) -> dict[str, Any]:
        asked = {"search_mode": "semantic", "collapse_sections": False, "top_k": 5, **over}
        return await self.op("knowledge.search", query=query, namespace_scope="this", **asked)

    async def indexed(self) -> None:
        """Sixty documents under an index that is ready."""
        async with _in_process.stores():
            await _vector_index.set_method(self.org, NS)
        added = await self.op("knowledge.bulk_add", entries=_documents())
        assert len(added["written"]) == len(ANIMALS) * len(PLACES), added
        model = added["embedding_model"]
        async with _in_process.stores():
            state = await _vector_index.build_until_ready(self.org, NS, model=model)
        assert state.detail["rows"] == len(ANIMALS) * len(PLACES), state.detail


def _rows(answer: dict[str, Any]) -> list[tuple[str, int]]:
    return [(hit["source_uri"], hit["chunk_idx"]) for hit in answer["results"]]


def _scores(answer: dict[str, Any]) -> dict[tuple[str, int], float]:
    return {(hit["source_uri"], hit["chunk_idx"]): hit["similarity"] for hit in answer["results"]}


async def test_a_search_through_the_index_returns_the_rows_brute_force_ranks(
    control_plane_url: str,
) -> None:
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60.0) as http:
        ns = _Namespace(http, "idx-read")
        await ns.indexed()

        for query in (_text("herons", "salt marsh"), _text("kestrels", "chalk quarry")):
            through = await ns.search(query)
            exact = await ns.search(query, brute_force=True)

            assert through["vector_methods"] == ["hnsw"], through.get("degraded")
            assert through["vector_index_skipped"] == [] and "degraded" not in through
            assert exact["vector_methods"] == ["brute_force"]
            assert exact["vector_index_skipped"] == [{"namespace": NS, "reason": "requested"}]
            assert "degraded" not in exact
            assert len(_rows(exact)) == 5 and set(_rows(through)) == set(_rows(exact))
            for row, similarity in _scores(exact).items():
                assert abs(_scores(through)[row] - similarity) < 1e-5, row
        assert _rows(through)[0] == ("doc://kestrels/chalk-quarry", 0)

        # The default search fuses the same vector leg with the lexical and key legs.
        fused = await ns.search(_text("herons", "salt marsh"), search_mode="hybrid")
        assert fused["vector_methods"] == ["hnsw"] and fused["vector_index_skipped"] == []
        assert _rows(fused)[0] == ("doc://herons/salt-marsh", 0)
        # A lexical search runs no vector leg.
        lexical = await ns.search("herons", search_mode="lexical")
        assert lexical["vector_methods"] == [] and lexical["vector_index_skipped"] == []
        # A filter is applied by the scan, which ranks after it.
        tagged = await ns.search("herons", tags=["none-has-this"])
        assert tagged["results"] == [] and tagged["vector_methods"] == ["brute_force"]
        assert tagged["vector_index_skipped"] == [{"namespace": NS, "reason": "filtered"}]
        assert "degraded" not in tagged


async def test_a_retired_a_deleted_and_a_moved_document_never_appear_and_a_restored_one_does(
    control_plane_url: str,
) -> None:
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60.0) as http:
        ns = _Namespace(http, "idx-gone")
        await ns.indexed()
        retired, deleted, moved = (
            "doc://otters/north-ridge",
            "doc://badgers/birch-grove",
            "doc://lynxes/tidal-flat",
        )
        old = _text("otters", "north ridge")
        new = "Quarterly ledger of the harbour office, reconciled against the tide tables."

        async def both(query: str) -> tuple[list[str], list[str]]:
            """The addresses a search returns through the index and by brute force,
            each nearest first."""
            answer = await ns.search(query)
            assert answer["vector_methods"] == ["hnsw"], answer
            assert answer["vector_index_skipped"] == [] and "degraded" not in answer
            exact = await ns.search(query, brute_force=True)
            assert exact["vector_methods"] == ["brute_force"], exact
            return (
                [hit["source_uri"] for hit in answer["results"]],
                [hit["source_uri"] for hit in exact["results"]],
            )

        async def nearest(query: str, uri: str) -> None:
            through, exact = await both(query)
            assert (through[0], exact[0]) == (uri, uri)

        async def absent(query: str, uri: str) -> None:
            through, exact = await both(query)
            assert len(through) == 5 and uri not in through and uri not in exact

        # Each is the nearest hit of its own text while it is live.
        await nearest(old, retired)
        await nearest(_text("badgers", "birch grove"), deleted)
        await nearest(_text("lynxes", "tidal flat"), moved)

        await ns.op("knowledge.upsert", source_uri=retired, content=new)
        await ns.op("knowledge.delete", source_uri=deleted)
        out = await ns.op("knowledge.move", to_namespace="elsewhere", source_uris=[moved])
        assert [m["moved"] for m in out["results"]] == [True], out

        # The retired version's text is gone and its address serves the new text.
        hits = (await ns.search(old))["results"]
        assert len(hits) == 5 and all(hit["content"] != old for hit in hits)
        await nearest(new, retired)
        await absent(_text("badgers", "birch grove"), deleted)
        await absent(_text("lynxes", "tidal flat"), moved)

        restored = await ns.op("knowledge.restore", source_uri=deleted)
        assert restored["restored"] is True, restored
        await nearest(_text("badgers", "birch grove"), deleted)
