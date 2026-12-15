"""The build of a namespace's document vector index on a real ClickHouse: a namespace of
a few thousand chunks whose method is `hnsw` reaches `ready` with every live key in the
index once, and retiring, deleting and restoring documents and an audit leave the
index holding the namespace's live keys.

A defect these fail on: a build that never reaches `ready`, a live chunk with no index
row, a key the index holds twice, a retired or deleted chunk's vector copied by a
build, an audit that leaves a chunk a write skipped out of the index or does not count
it, dead rows past their bound that start no build, a stale index that retired
copies of one vector fail or build again, a stale index whose audit row leaves out the
rows its catch-up copied, a build that stays failed once the cache has room for its
graph, live copies of one vector that fail a sound
index, a stamp written for an index that was not checked, a recall check that goes on
with another sample than the one it began with or counts what an earlier one found, an
exact scan that names a key twice, a partition left after the method is turned off,
and a statement ClickHouse refuses.

The method row is written through the state module, to the store that holds the
state (Postgres's under the Postgres authority), and the chunks into `loom.chunks`: no
op sets the method. Each test drives its own namespace's turns, so no other namespace
of the ClickHouse is read or dropped.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import instances
from server.core.ch import get_client
from server.core.vectors.index import build as engine
from server.core.vectors.index import domain as vi
from server.core.vectors.index import state as index_state
from server.knowledge.app import vector_index_build as build
from server.knowledge.domain import vector_index as docs
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.knowledge.store import chunks as chunks_repo
from server.knowledge.store import restore as restore_repo
from server.knowledge.store import vector_index as repo
from tests.integration import _in_process, _vector_index
from tests.integration._resources import unique_org

pytestmark = pytest.mark.oldest_clickhouse

MODEL = "idx-build-model"
CHUNKS_PER_DOC = 10

# `docs` documents of ten chunks each, at version 1, their vectors pseudo-random and
# distinct. No index row goes in with them: what a write that had not yet read the
# method leaves.
_INSERT_CHUNKS = (
    "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, "
    "embedding_model, embedding_dim, embedding, doc_version, agent, user_id, session_id) "
    "SELECT {org:String}, {ns:String}, "
    "concat('doc://', {label:String}, '/', leftPad(toString(intDiv(number, 10)), 5, '0')), "
    "number % 10, concat('chunk ', toString(number)), {model:String}, {dim:UInt16}, "
    "arrayMap(i -> toFloat32(cityHash64(number, i, {label:String}) % 2000) / 1000 - 1, "
    "range({dim:UInt16})), 1, 'writer', 'u-1', 's-1' FROM numbers({docs:UInt32} * 10)"
)
_KEY = "source_uri, chunk_idx, doc_version, agent, user_id, session_id"
_SCOPE = "org = {org:String} AND namespace = {ns:String} AND embedding_model = {model:String}"
_RETIRED = (
    "(org, namespace, embedding_model, source_uri, doc_version) IN ("
    "SELECT org, namespace, embedding_model, source_uri, doc_version "
    "FROM loom.chunk_supersessions WHERE org = {org:String} AND namespace = {ns:String})"
)
_LIVE_CHUNKS = (
    f"SELECT {_KEY} FROM loom.chunks WHERE {_SCOPE} "
    f"AND doc_superseded_at IS NULL AND NOT {_RETIRED} ORDER BY {_KEY}"
)
_INDEX_ROWS = f"SELECT {_KEY} FROM loom.chunk_vectors WHERE {_SCOPE} ORDER BY {_KEY}"
# Index rows whose vector is not the vector of the chunk with the same key.
_OTHER_VECTORS = (
    "SELECT count() AS n FROM loom.chunk_vectors AS v INNER JOIN loom.chunks AS c "
    "ON c.org = v.org AND c.namespace = v.namespace AND c.embedding_model = v.embedding_model "
    "AND c.source_uri = v.source_uri AND c.chunk_idx = v.chunk_idx "
    "AND c.doc_version = v.doc_version "
    "WHERE v.org = {org:String} AND v.namespace = {ns:String} "
    "AND L2Distance(v.embedding, c.embedding) > 0.001"
)
# `versions` ingestions, from version `first`, of one document of ten chunks whose text
# did not change: every chunk of every version holds one vector, `shift` away from the
# document's own, in the chunk table and, as a write to an indexed namespace leaves it,
# in the index. The build samples by the hash of the key, and with this address four of
# its thirty vectors are retired copies.
HOT = "doc://hot/00004"
_HOT_VECTOR = (
    "arrayMap(i -> toFloat32(cityHash64(i, 'hot') % 2000) / 1000 - 1 "
    "+ if(i % 7 = 0, {shift:Float32}, 0), range({dim:UInt16}))"
)
_HOT_ROWS = "FROM numbers({first:UInt32} * 10, {versions:UInt32} * 10)"
_INSERT_HOT_CHUNKS = (
    "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, "
    "embedding_model, embedding_dim, embedding, doc_version, agent, user_id, session_id) "
    "SELECT {org:String}, {ns:String}, {uri:String}, number % 10, 'unchanged', "
    f"{{model:String}}, {{dim:UInt16}}, {_HOT_VECTOR}, intDiv(number, 10), "
    f"'writer', 'u-1', 's-1' {_HOT_ROWS}"
)
_INSERT_HOT_INDEX_ROWS = (
    "INSERT INTO loom.chunk_vectors (org, namespace, embedding_model, source_uri, chunk_idx, "
    "doc_version, agent, user_id, session_id, embedding) "
    "SELECT {org:String}, {ns:String}, {model:String}, {uri:String}, number % 10, "
    f"intDiv(number, 10), 'writer', 'u-1', 's-1', {_HOT_VECTOR} {_HOT_ROWS}"
)
# `n` live chunks under `n` addresses that hold one vector: one text in many documents.
_INSERT_COPIES = (
    "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, "
    "embedding_model, embedding_dim, embedding, doc_version, agent, user_id, session_id) "
    "SELECT {org:String}, {ns:String}, concat('doc://copy/', leftPad(toString(number), 3, '0')), "
    "0, 'the same text', {model:String}, {dim:UInt16}, "
    "arrayMap(i -> toFloat32(cityHash64(i, 'copy') % 2000) / 1000 - 1, range({dim:UInt16})), "
    "1, 'writer', 'u-1', 's-1' FROM numbers({n:UInt32})"
)


@pytest.fixture(autouse=True)
async def _stores_connected():
    async with _in_process.stores():
        yield


@pytest.fixture(autouse=True)
def _every_writer_writes_index_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """The test is the namespace's only writer, so no write is still in flight under
    a state it read before the method row or the drop: the catch-up starts at once.
    No search holds a state older than a `building` row either: the drop is the turn
    after the one that began the build."""
    monkeypatch.setattr(engine, "whole_after_ms", lambda: 0)
    monkeypatch.setattr(engine, "unread_after_ms", lambda: 0)


class _Namespace:
    def __init__(self, label: str) -> None:
        self.org, self.ns = unique_org(label), "docs"
        self.params: dict[str, Any] = {"org": self.org, "ns": self.ns, "model": MODEL}

    async def set_method(self, value: str) -> None:
        await _vector_index.set_method(self.org, self.ns, value)

    async def add_documents(self, label: str, docs: int) -> None:
        width = await index_state.declared_width(DOCUMENT_INDEX)
        assert width, "the index table declares no vector index"
        await get_client().execute(
            _INSERT_CHUNKS, {**self.params, "label": label, "dim": width, "docs": docs}
        )

    async def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return [tuple(r.values()) for r in await get_client().query_all(sql, self.params)]

    async def state(self) -> vi.IndexState:
        return await index_state.build_state(DOCUMENT_INDEX, self.org, self.ns)

    async def turn(self, *, other_graphs: int = 0) -> str:
        """One turn of the namespace, as a pass gives it. `other_graphs` is the bytes
        of the graphs the pass read for the other namespaces' ready indexes."""
        below_age_ms, below_live = await instances.read_below(
            get_client(), DOCUMENT_INDEX.migration
        )
        env = engine.Pass(
            plane=build.DOCUMENTS,
            model=MODEL,
            width=await index_state.declared_width(DOCUMENT_INDEX),
            below_age_ms=below_age_ms,
            below_live=below_live,
            ready_graphs={("loom.chunk_vectors", self.org, "another"): other_graphs}
            if other_graphs
            else {},
        )
        return await engine.advance(await self.state(), env)

    async def until_ready(self) -> vi.IndexState:
        """Turns until the build is ready: one that begins and one that builds an index
        of this size, and a wait for a merge or a second catch-up walk a few more."""
        outcomes = [await self.turn()]
        while outcomes[-1] != vi.READY and len(outcomes) < 7:
            outcomes.append(await self.turn())
        assert outcomes[-1] == vi.READY, outcomes
        return await self.state()

    async def index_is_the_live_chunks(self) -> int:
        """The index holds exactly the namespace's live keys, once each, with their
        identity columns and vectors; how many."""
        live = await self.rows(_LIVE_CHUNKS)
        indexed = await self.rows(_INDEX_ROWS)
        assert indexed == live
        assert len(set(indexed)) == len(indexed)
        assert await self.rows(_OTHER_VECTORS) == [(0,)]
        return len(live)

    async def two_hours_later(self) -> None:
        """Write the ready row again as it reads two hours on: its audit is due, and
        no fill statement of the build can still commit."""
        state = await self.state()
        assert state.build == vi.READY
        old = _vector_index.stamp(await _vector_index.store_now_ms() - 2 * 3600 * 1000)
        await index_state.write_build(
            DOCUMENT_INDEX,
            self.org,
            self.ns,
            vi.READY,
            detail=json.dumps({**state.detail, vi.AUDITED_AT: old, vi.FILL_STARTED_AT: old}),
            actor="test",
        )

    async def add_versions(self, first: int, versions: int, *, shift: float) -> None:
        """Ingestions of the hot document, each with its index rows."""
        params = {
            **self.params,
            "uri": HOT,
            "dim": await index_state.declared_width(DOCUMENT_INDEX),
        }
        params.update(first=first, versions=versions, shift=shift)
        await get_client().execute(_INSERT_HOT_CHUNKS, params)
        await get_client().execute(
            _INSERT_HOT_INDEX_ROWS, params, settings=repo.INDEX_INSERT_SETTINGS
        )

    async def found_stale(self) -> None:
        """Write the row a pass leaves that found the stamp older than ten minutes and
        ran out of budget in its catch-up walk: `building`, with the times of the ready
        row, and no fill statement of the build still able to commit."""
        state = await self.state()
        assert state.build == vi.READY
        old = _vector_index.stamp(await _vector_index.store_now_ms() - 2 * 3600 * 1000)
        walk = {"phase": vi.PHASE_CATCH_UP, "cursor": "", "inserted": 0, "walk_from": 0}
        await index_state.write_build(
            DOCUMENT_INDEX,
            self.org,
            self.ns,
            vi.BUILDING,
            detail=json.dumps({**state.detail, vi.FILL_STARTED_AT: old, **walk}),
            actor="test",
        )

    async def stamp(self) -> Any:
        """The version of the namespace's `build` row."""
        rows = await _vector_index.state_rows(self.org)
        return next(r["written_ms"] for r in rows if r["slot"] == vi.BUILD)


def _uris(label: str, docs: range) -> list[tuple[str, int]]:
    return [(f"doc://{label}/{n:05d}", 1) for n in docs]


async def test_a_namespace_of_a_few_thousand_chunks_reaches_ready() -> None:
    ns = _Namespace("idx-build")
    await ns.add_documents("a", 300)
    # A retired document and a chunk of another model: neither belongs in the index.
    await chunks_repo.retire_versions(
        ns.org, ns.ns, _uris("a", range(3)), embedding_models=[MODEL], when=datetime.now(UTC)
    )
    await get_client().execute(
        _INSERT_CHUNKS.replace("{model:String}", "'another-model'"),
        {
            **ns.params,
            "label": "other",
            "dim": await index_state.declared_width(DOCUMENT_INDEX),
            "docs": 2,
        },
    )
    await ns.set_method(vi.HNSW)

    state = await ns.until_ready()

    assert await ns.index_is_the_live_chunks() == 297 * CHUNKS_PER_DOC
    d = state.detail
    assert (d["model"], d["width"], d["reset"]) == (
        MODEL,
        await index_state.declared_width(DOCUMENT_INDEX),
        0,
    )
    assert d["rows"] == 297 * CHUNKS_PER_DOC and d["missing"] == 0 and d["dead"] == 0
    assert d["checked_recall"] >= vi.RECALL_FLOOR
    assert d["estimate"] < vi.RESCORING_BOUND_ROWS
    assert "phase" not in d and "cursor" not in d
    assert set(state.ages_ms) == set(vi.BUILD_TIMES)
    # The next turn vouches for the index again and changes nothing in it.
    stamped = await ns.stamp()
    assert await ns.turn() == vi.READY
    assert await ns.stamp() > stamped
    kept = ("reset", "model", "width", "checked_recall", *vi.BUILD_TIMES)
    assert {k: (await ns.state()).detail[k] for k in kept} == {k: d[k] for k in kept}
    assert await ns.index_is_the_live_chunks() == 297 * CHUNKS_PER_DOC


async def test_retiring_deleting_and_restoring_leave_the_index_the_live_chunks() -> None:
    ns = _Namespace("idx-audit")
    await ns.add_documents("a", 300)
    await ns.set_method(vi.HNSW)
    await ns.until_ready()
    when = datetime.now(UTC).replace(microsecond=0)

    # Thirty documents a write left out of the index, twenty retired, ten of those
    # restored: the audit copies what is missing and counts it, and the ten documents
    # that stay retired are dead rows under the bound.
    await ns.add_documents("b", 30)
    await chunks_repo.retire_versions(
        ns.org, ns.ns, _uris("a", range(20)), embedding_models=[MODEL], when=when
    )
    for uri, version in _uris("a", range(10)):
        await restore_repo.unretire(ns.org, ns.ns, uri, [version], when)
    await ns.two_hours_later()
    assert await ns.turn() == vi.READY
    audited = await ns.state()
    assert audited.detail["missing"] == 30 * CHUNKS_PER_DOC
    assert audited.detail["dead"] == 10 * CHUNKS_PER_DOC
    assert audited.ages_ms[vi.AUDITED_AT] < 60_000
    live = await ns.rows(_LIVE_CHUNKS)
    indexed = await ns.rows(_INDEX_ROWS)
    assert len(live) == 320 * CHUNKS_PER_DOC and set(live) <= set(indexed)
    assert len(indexed) == len(set(indexed)) == 330 * CHUNKS_PER_DOC

    # A hundred documents deleted: with the ten retired ones, a third of the index is
    # dead, which is past the bound, so the audit builds the index again.
    await chunks_repo.delete_versions(ns.org, ns.ns, _uris("a", range(100, 200)))
    await ns.two_hours_later()
    rebuilt = await ns.until_ready()
    assert rebuilt.detail[vi.DROPPED_AT] > audited.detail[vi.DROPPED_AT]
    assert await ns.index_is_the_live_chunks() == 220 * CHUNKS_PER_DOC

    # A second audit of the fresh index finds nothing to copy and nothing dead.
    await ns.two_hours_later()
    assert await ns.turn() == vi.READY
    again = await ns.state()
    assert (again.detail["missing"], again.detail["dead"]) == (0, 0)
    assert again.detail[vi.DROPPED_AT] == rebuilt.detail[vi.DROPPED_AT]
    assert again.ages_ms[vi.AUDITED_AT] < 60_000
    assert await ns.index_is_the_live_chunks() == 220 * CHUNKS_PER_DOC


async def test_a_stale_index_that_retired_copies_crowd_catches_up_and_is_ready() -> None:
    """A document ingested forty-one times with the same text leaves 400 retired index
    rows on one vector, under the dead-row bound. They fill the candidates of a sampled
    vector among them, so a recall check would find none of its live neighbours. An
    index nobody vouched for is not checked again: it catches up, its rows are counted,
    and it is ready as the build it was."""
    ns = _Namespace("idx-crowd")
    await ns.add_documents("a", 300)
    await ns.set_method(vi.HNSW)
    first = await ns.until_ready()
    await ns.add_versions(1, 40, shift=0.0)
    await ns.add_versions(41, 1, shift=0.05)
    await chunks_repo.retire_versions(
        ns.org,
        ns.ns,
        [(HOT, version) for version in range(1, 41)],
        embedding_models=[MODEL],
        when=datetime.now(UTC),
    )
    counts = await repo.counts(ns.org, ns.ns, model=MODEL, after="", upto=None)
    assert counts["dead"] == 400 and counts["dead"] < docs.DEAD_ROWS_SHARE * counts["n"]
    sampled = await repo.sample(ns.org, ns.ns, model=MODEL, vectors=vi.RECALL_SAMPLE_VECTORS)
    retired = [key for key in sampled if key[0] == HOT and key[2] <= 40]
    assert retired, "no sampled vector is a retired copy: a check would not see the crowd"
    # The candidates of a retired copy are retired copies, all of them, and none of
    # its nearest keys is left.
    asked: dict[str, Any] = {"model": MODEL, "of": retired[0], "count": vi.CANDIDATE_COUNT}
    asked.update(candidate_list=vi.SEARCH_CANDIDATE_LIST, seconds=vi.VERIFY_READ_SECONDS)
    crowd = await repo.candidates_of_stored(ns.org, ns.ns, **asked)
    assert len(crowd) == vi.CANDIDATE_COUNT and all(c["retired"] for c in crowd)
    assert await repo.nearest_keys(ns.org, ns.ns, **asked, keys=20) == {}

    await ns.found_stale()
    again = await ns.until_ready()

    assert again.detail[vi.DROPPED_AT] == first.detail[vi.DROPPED_AT]
    assert again.detail[vi.READY_AT] == first.detail[vi.READY_AT]
    assert again.detail["checked_recall"] == first.detail["checked_recall"]
    assert "reason" not in again.detail and "phase" not in again.detail
    assert (again.detail["missing"], again.detail["dead"]) == (0, 400)
    assert again.ages_ms[vi.AUDITED_AT] < 60_000
    live = await ns.rows(_LIVE_CHUNKS)
    indexed = await ns.rows(_INDEX_ROWS)
    assert len(live) == 301 * CHUNKS_PER_DOC and set(live) <= set(indexed)
    assert len(indexed) == len(set(indexed)) == len(live) + 400


async def test_a_stale_index_counts_the_rows_its_catch_up_copied() -> None:
    """Chunks written with no index row while nobody vouched for the index are copied
    by the catch-up, which then walks again and finds nothing missing. The audit row
    that ends it counts the rows of both walks."""
    ns = _Namespace("idx-stale-missing")
    await ns.add_documents("a", 40)
    await ns.set_method(vi.HNSW)
    first = await ns.until_ready()
    await ns.add_documents("b", 20)

    await ns.found_stale()
    assert await ns.turn() == vi.BUILDING  # the walk copied rows: it is walked again
    again = await ns.until_ready()

    assert (again.detail["missing"], again.detail["dead"]) == (20 * CHUNKS_PER_DOC, 0)
    assert again.detail[vi.READY_AT] == first.detail[vi.READY_AT]
    assert "inserted" not in again.detail and "phase" not in again.detail
    assert await ns.index_is_the_live_chunks() == 60 * CHUNKS_PER_DOC


async def test_a_build_failed_for_the_cache_is_ready_once_its_graph_fits() -> None:
    """The graphs of the other ready indexes leave no room in ClickHouse's index cache:
    the build fails with both figures, and fails again on its next turn. On the turn
    that finds the room back it goes on to the recall check, with no reset."""
    ns = _Namespace("idx-cache")
    await ns.add_documents("a", 30)
    await ns.set_method(vi.HNSW)
    cache = await engine.index_cache_bytes()
    assert cache > 0

    outcomes = [await ns.turn(other_graphs=cache)]
    while outcomes[-1] == vi.BUILDING and len(outcomes) < 6:
        outcomes.append(await ns.turn(other_graphs=cache))
    assert outcomes[-1] == vi.FAILED, outcomes
    failed = await ns.state()
    d = failed.detail
    assert (d["reason"], d["cache_bytes"]) == (vi.CACHE_TOO_SMALL, cache)
    assert d["graph_bytes"] >= cache and failed.reset == 0
    stamped = await ns.stamp()
    assert await ns.turn(other_graphs=cache) == vi.FAILED
    assert await ns.stamp() > stamped
    assert await ns.index_is_the_live_chunks() == 30 * CHUNKS_PER_DOC

    ready = await ns.until_ready()

    assert "reason" not in ready.detail and "cache_bytes" not in ready.detail
    assert ready.detail["checked_recall"] >= vi.RECALL_FLOOR and ready.reset == 0
    assert set(ready.ages_ms) == set(vi.BUILD_TIMES)
    assert await ns.index_is_the_live_chunks() == 30 * CHUNKS_PER_DOC


async def test_copies_of_one_text_under_many_addresses_do_not_fail_the_recall_check() -> None:
    """Sixty live chunks hold one vector: each is at distance zero from the others, so
    which ten are a chunk's nearest is a tie. The candidates and the exact scan break
    it the same way, and the build is ready with every neighbour found."""
    ns = _Namespace("idx-copies")
    await ns.add_documents("a", 20)
    width = await index_state.declared_width(DOCUMENT_INDEX)
    await get_client().execute(_INSERT_COPIES, {**ns.params, "dim": width, "n": 60})
    await ns.set_method(vi.HNSW)

    state = await ns.until_ready()

    assert state.detail["checked_recall"] == 1.0
    assert await ns.index_is_the_live_chunks() == 20 * CHUNKS_PER_DOC + 60
    # A copy's nearest keys are the copies before the others, in key order, as the
    # exact scan returns them.
    own = ("doc://copy/030", 0, 1)
    asked: dict[str, Any] = {"model": MODEL, "of": own}
    found = await repo.nearest_keys(
        ns.org,
        ns.ns,
        **asked,
        count=vi.CANDIDATE_COUNT,
        candidate_list=vi.SEARCH_CANDIDATE_LIST,
        seconds=vi.VERIFY_READ_SECONDS,
        keys=20,
    )
    exact = await repo.exact_neighbours(ns.org, ns.ns, **asked, dim=width, count=10)
    assert list(exact) == [(f"doc://copy/{n:03d}", 0, 1) for n in range(10)]
    assert list(found) == [(f"doc://copy/{n:03d}", 0, 1) for n in range(20)]


async def test_more_copies_of_one_vector_than_a_read_has_candidates_do_not_fail_the_check() -> None:
    """Two hundred live chunks hold one vector, more than the 160 candidates of a read.
    The candidates of a copy are some of the copies, whichever ClickHouse returns, and
    the exact scan names the ten smallest keys of them all. Every kept key is at the
    exact neighbours' distance, so the check counts each neighbour found and the build
    is ready."""
    copies = vi.CANDIDATE_COUNT + 40
    ns = _Namespace("idx-many-copies")
    await ns.add_documents("a", 20)
    width = await index_state.declared_width(DOCUMENT_INDEX)
    await get_client().execute(_INSERT_COPIES, {**ns.params, "dim": width, "n": copies})
    await ns.set_method(vi.HNSW)

    state = await ns.until_ready()

    assert state.detail["checked_recall"] == 1.0
    assert await ns.index_is_the_live_chunks() == 20 * CHUNKS_PER_DOC + copies
    sampled = await repo.sample(ns.org, ns.ns, model=MODEL, vectors=vi.RECALL_SAMPLE_VECTORS)
    of_copies = [key for key in sampled if key[0].startswith("doc://copy/")]
    assert of_copies, "no sampled vector is a copy: the check did not see the tie"
    asked: dict[str, Any] = {"model": MODEL, "of": of_copies[0]}
    found = await repo.nearest_keys(
        ns.org,
        ns.ns,
        **asked,
        count=vi.CANDIDATE_COUNT,
        candidate_list=vi.SEARCH_CANDIDATE_LIST,
        seconds=vi.VERIFY_READ_SECONDS,
        keys=20,
    )
    exact = await repo.exact_neighbours(ns.org, ns.ns, **asked, dim=width, count=10)
    assert len(found) == 20 and all(key[0].startswith("doc://copy/") for key in found)
    assert max(found.values()) <= max(exact.values())
    assert vi.neighbours_found(found, exact) == (10, 10)


# A second live row of every chunk of one document, under the same keys, its vector
# turned the other way: the farthest from where the first row's is.
_INSERT_SECOND_ROWS = (
    "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, "
    "embedding_model, embedding_dim, embedding, doc_version, agent, user_id, session_id) "
    "SELECT org, namespace, source_uri, chunk_idx, content, embedding_model, embedding_dim, "
    "arrayMap(x -> -toFloat32(x), embedding), doc_version, agent, user_id, session_id FROM loom.chunks "
    f"WHERE {_SCOPE} AND source_uri = {{uri:String}}"
)


async def test_a_recall_check_cut_between_two_vectors_scores_the_sample_it_began_with(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A check that a pass's budget cuts keeps the keys it has still to search in the
    `build` row, and the passes that follow search those: chunks written in between
    change what a new draw would hold and not what the check scores. A kept key the
    index does not hold starts the check over, with nothing counted from before. The
    exact scan names a key that two live rows hold once."""
    ns = _Namespace("idx-check-cut")
    await ns.add_documents("a", 4)
    await ns.set_method(vi.HNSW)
    width = await index_state.declared_width(DOCUMENT_INDEX)
    monkeypatch.setattr(vi, "RECALL_SAMPLE_VECTORS", 3)
    searched: list[docs.Key] = []
    in_turn: list[docs.Key] = []
    read = repo.nearest_keys

    async def nearest_keys(*args: Any, **kw: Any) -> dict[docs.Key, float]:
        searched.append(kw["of"])
        in_turn.append(kw["of"])
        return await read(*args, **kw)

    monkeypatch.setattr(repo, "nearest_keys", nearest_keys)
    # A turn's budget is spent once it searched one sampled vector.
    monkeypatch.setattr(engine.Pass, "spent", lambda self: bool(in_turn))

    async def turn() -> vi.IndexState:
        in_turn.clear()
        await ns.turn()
        return await ns.state()

    assert await ns.turn() == vi.BUILDING  # the build begins; the drop is a later turn's
    state = await turn()
    sampled = await repo.sample(ns.org, ns.ns, model=MODEL, vectors=3)
    assert state.build == vi.BUILDING and searched == sampled[:1]
    assert state.detail["recall"]["left"] == [list(key) for key in sampled[1:]]
    # Two more documents, with their index rows: a new draw holds other keys.
    await ns.add_documents("b", 2)
    await repo.fill(ns.org, ns.ns, model=MODEL, dim=width, after="", upto="doc://~", rows=1000)
    assert await repo.sample(ns.org, ns.ns, model=MODEL, vectors=3) != sampled
    assert (await turn()).build == vi.BUILDING
    state = await turn()

    assert state.build == vi.READY and state.detail["checked_recall"] == 1.0
    assert searched == sampled and "recall" not in state.detail

    # A check whose kept keys the index does not all hold: its sums are of no sample
    # the index can still be scored on.
    kept = {"left": [["doc://gone", 0, 1], list(sampled[0])], "hits": 0, "wanted": 10}
    walk = {"phase": vi.PHASE_SETTLE, "recall": kept}
    await index_state.write_build(
        DOCUMENT_INDEX,
        ns.org,
        ns.ns,
        vi.BUILDING,
        detail=json.dumps({**state.detail, **walk}),
        actor="test",
    )
    del searched[:]
    drawn = await repo.sample(ns.org, ns.ns, model=MODEL, vectors=3)
    for _ in range(3):
        state = await turn()
    assert state.build == vi.READY and state.detail["checked_recall"] == 1.0
    assert searched == drawn

    await get_client().execute(_INSERT_SECOND_ROWS, {**ns.params, "uri": "doc://a/00000"})
    own = sampled[0]
    asked = {**ns.params, "dim": width, "of_uri": own[0], "of_idx": own[1], "of_v": own[2]}
    rows = await get_client().query_all(repo.EXACT_NEIGHBOURS, {**asked, "k": 1000})
    keys = [repo._key(row) for row in rows]
    live = {key[:3] for key in await ns.rows(_LIVE_CHUNKS)}
    assert len(keys) == len(set(keys)) and set(keys) == live - {own}


async def test_turning_the_method_off_drops_the_partitions() -> None:
    ns = _Namespace("idx-off")
    await ns.add_documents("a", 20)
    await ns.set_method(vi.HNSW)
    await ns.until_ready()
    assert len(await ns.rows(_INDEX_ROWS)) == 20 * CHUNKS_PER_DOC

    await ns.set_method(vi.BRUTE_FORCE)
    # The build's last fill statement started inside its time limit: no drop yet.
    assert await engine.turn_off(build.DOCUMENTS, await ns.state()) == "waiting"
    assert len(await ns.rows(_INDEX_ROWS)) == 20 * CHUNKS_PER_DOC
    await ns.two_hours_later()
    assert await engine.turn_off(build.DOCUMENTS, await ns.state()) == vi.OFF

    assert await ns.rows(_INDEX_ROWS) == []
    state = await ns.state()
    assert (state.build, state.detail) == (vi.OFF, {})
    # Turned on again, it is a fresh build.
    await ns.set_method(vi.HNSW)
    await ns.until_ready()
    assert await ns.index_is_the_live_chunks() == 20 * CHUNKS_PER_DOC
