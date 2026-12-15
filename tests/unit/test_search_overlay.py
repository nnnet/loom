"""Under the Postgres authority a search reads its namespaces' gap, every revision
ClickHouse may not hold yet, in one statement before any leg (`pg_memory.gap`), and scores
the search documents the lanes will send for it beside the fact leg instead of waiting for
them (`server.memory.app.search.overlay`)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import server.embedding
from server.core import pg, write_stamps
from server.memory.app.retrieval import vector_search
from server.memory.app.search import overlay, pg_validation
from server.memory.domain.search_types import SearchQuery
from server.memory.store import pg_memory
from server.memory.store.rows import MemoryRow, build_memory_version_row
from server.observability import degradations
from server.settings import settings
from tests.unit.clickhouse_local import CLICKHOUSE, EMBEDDINGS, FieldBoundCH
from tests.unit.test_gap_leg import _Legs, _vector

_NOW = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)
SET = pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC | pg_memory.AUDIT_ROW
COPY = pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW
DELETE = pg_memory.MEMORY_ROW | pg_memory.OLD_VECTORS | pg_memory.AUDIT_ROW


@pytest.fixture(autouse=True)
def _embedder(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(server.embedding, "get_embedder", lambda: SimpleNamespace(model_name="m"))


def _row(key: str, version: int, **over: Any) -> dict[str, Any]:
    head = MemoryRow(
        memory_id="11111111-1111-1111-1111-111111111111",
        org="o",
        namespace="n",
        agent="a",
        user_id="u",
        session_id="-",
        memory_key=key,
        memory_type="semantic",
        value=f"the deploy window for {key} is friday",
        confidence=1.0,
        version=version,
        pinned=False,
        created_at=_NOW - timedelta(days=1),
        expires_at=None,
        content_sha256="a" * 64,
    )
    return build_memory_version_row(head, **over)


def _staged(seed: int, model: str = "m") -> pg_memory.Staged:
    return pg_memory.Staged(model, _vector(seed), _vector(seed + 1))


def _gap_row(seq: int, targets: int, row: dict[str, Any], staged: Any = None) -> Any:
    return pg_memory.GapRow(seq, targets, row, staged)


def test_an_owed_document_with_staged_vectors_is_overlaid_at_its_version() -> None:
    overlaid = overlay.overlay_of([_gap_row(1, SET, _row("k", 10), _staged(5))])
    (document,) = overlaid.documents
    assert document["memory_key"] == "k" and document["version"] == 10
    assert document["embedding"] == _vector(5) and document["embedding_model"] == "m"
    assert overlaid.replaced == {("a", "u", "-", "k"): 10}


@pytest.mark.parametrize(
    "staged", [None, _staged(5, model="another"), pg_memory.Staged("m", [], [])]
)
def test_a_document_the_lane_sends_as_a_stub_only_replaces(staged: Any) -> None:
    """Its writer staged no vectors, or under another model: the lane sends a stub, which
    ranks nowhere until the embedding worker fills it, but replaces the key's older
    document all the same."""
    overlaid = overlay.overlay_of([_gap_row(1, SET, _row("k", 10), staged)])
    assert overlaid.documents == ()
    assert overlaid.replaced == {("a", "u", "-", "k"): 10}


def test_a_copy_is_served_by_the_document_of_the_revision_it_copies() -> None:
    """A pin after a set: the set's document carries the pin's row, as the lane builds
    it; a copy whose revision is published changes no document."""
    pinned = _row("k", 11, pinned=1)
    overlaid = overlay.overlay_of(
        [_gap_row(1, SET, _row("k", 10), _staged(5)), _gap_row(2, COPY, pinned)]
    )
    (document,) = overlaid.documents
    assert document["version"] == 11
    assert overlaid.replaced == {("a", "u", "-", "k"): 11}
    assert overlay.overlay_of([_gap_row(3, COPY, _row("j", 12))]).replaced == {}


def test_a_delete_replaces_the_keys_documents_with_none() -> None:
    deleted = _row("k", 11, tombstoned_at=_NOW)
    overlaid = overlay.overlay_of(
        [_gap_row(1, SET, _row("k", 10), _staged(5)), _gap_row(2, DELETE, deleted)]
    )
    assert overlaid.documents == ()
    assert overlaid.replaced == {("a", "u", "-", "k"): 11}


class _PG:
    """Answers the gap statement with `records` and records each statement."""

    def __init__(self, records: list[dict[str, Any]]) -> None:
        self.records = records
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.calls.append((sql, args))
        return self.records


def _record(namespace: str, seq: int | None, row: dict[str, Any] | None, **over: Any) -> Any:
    """One row of the gap statement as Postgres returns it."""
    staged = _staged(5)
    record = {
        "namespace": namespace,
        "generation": 40 if seq is not None else None,
        "seq": seq,
        "targets": SET if seq is not None else None,
        "row": None if row is None else pg_memory.encode_row(row),
        "content_key": None,
        "from_head": False,
        "staged_agent": "a",
        "staged_user_id": "u",
        "staged_session_id": "-",
        "embedding_model": "m",
        "embedding": pg_memory.bfloat16_bytes(staged.embedding),
        "key_embedding": pg_memory.bfloat16_bytes(staged.key_embedding),
        "conflict_checked_at": None,
        "fresh": False,
    }
    return {**record, **over}


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> _PG:
    store = _PG([])
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", store.fetch)
    monkeypatch.setattr(settings, "ch_read_your_writes", True)
    monkeypatch.setattr(settings, "ch_read_your_writes_window_s", 20.0)
    monkeypatch.setattr(settings, "pg_admission_gap_rows", 2)

    async def _no_wait(*_: Any, **__: Any) -> None:
        raise AssertionError("a search within the cap waits for no delivery")

    monkeypatch.setattr(pg_validation, "wait_searchable", _no_wait)
    return store


async def test_the_gap_and_the_stamps_are_read_in_one_statement(postgres: _PG) -> None:
    """The owed and the parked deliveries, each through its own index, and the stamps, from
    one snapshot; a namespace with nothing owed still answers its stamp."""
    postgres.records = [
        _record("n", 3, _row("k", 10)),
        _record("m", None, None, fresh=True),
    ]
    overlays, sequential = await overlay.admit("o", ["n", "m"], None)
    ((sql, args),) = postgres.calls
    assert pg_memory._OWED_DELIVERY in sql and pg_memory._PARKED_DELIVERY in sql
    assert write_stamps.TABLE in sql
    assert args == ("o", ["n", "m"], pg_memory.SEARCHED, 3, 20.0 + write_stamps.SLACK_S)
    assert sequential is True and list(overlays) == ["n"]
    (document,) = overlays["n"].documents
    assert document["embedding"] == pg_memory.bfloat16_floats(pg_memory.bfloat16_bytes(_vector(5)))


async def test_a_pass_reading_sequentially_reads_no_stamps(postgres: _PG) -> None:
    from server.core.ch import sequential_reads

    with sequential_reads():
        assert await overlay.admit("o", ["n"], None) == ({}, False)
    ((sql, args),) = postgres.calls
    assert write_stamps.TABLE not in sql and len(args) == 4


async def test_an_erased_revision_is_not_overlaid(postgres: _PG) -> None:
    """An erasure deletes the revision and its staged vectors: the delivery it has not yet
    deleted sends nothing, and the search scores nothing for it."""
    postgres.records = [_record("n", 3, None, embedding=None, key_embedding=None)]
    assert await overlay.admit("o", ["n"], None) == ({}, False)


async def test_a_namespace_past_the_cap_waits_at_the_barrier_instead(
    postgres: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    waited: list[tuple[list[str], float | None]] = []

    async def _admit(org: str, namespaces: Any, cap_s: Any, **kw: Any) -> bool:
        assert kw == {"parked": "heads"}
        waited.append((list(namespaces), cap_s))
        return True

    monkeypatch.setattr(pg_validation, "admit", _admit)
    postgres.records = [
        *(_record("m", seq, _row(f"k{seq}", seq)) for seq in (1, 2, 3)),
        _record("n", 4, _row("k", 10)),
    ]
    overlays, sequential = await overlay.admit("o", ["n", "m"], 0.5)
    assert waited == [(["m"], 0.5)] and sequential is True and list(overlays) == ["n"]


async def test_a_parked_revision_is_overlaid_and_not_named(postgres: _PG) -> None:
    """The gap holds parked deliveries too: the search serves what they owe, so its answer
    names no parked write."""
    postgres.records = [_record("n", 3, _row("k", 10))]
    degradations.begin()
    overlays, _ = await overlay.admit("o", ["n"], None)
    assert overlays["n"].documents and degradations.current() == []


async def test_under_clickhouse_alone_nothing_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _fetch(*_: Any) -> Any:
        raise AssertionError("no Postgres statement under ClickHouse")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "fetch", _fetch)
    assert await overlay.admit("o", ["n"], None) == ({}, False)


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_a_search_scores_an_owed_row_without_waiting(postgres: _PG, tmp_path: Path) -> None:
    """ClickHouse holds nothing of the key yet: the search serves it, scored, at once."""
    postgres.records = [_record("n", 3, _row("k", 10)), _record("n", 4, None)]
    overlays, _ = await overlay.admit("o", ["n"], None)
    q = SearchQuery(
        org="o",
        namespace="n",
        agent="a",
        user_id="u",
        scope="private",
        embedding_model="m",
        query_vec=_vector(5),
        query_text="deploy window",
        top_k=5,
        search_mode="semantic",
        key_axis=False,
        execution_planes=("fact",),
        overlay=overlays["n"],
    )
    (hit,) = await vector_search(q, ch=_Legs(FieldBoundCH(tmp_path, *EMBEDDINGS)))
    assert (hit.memory_key, hit.version, hit.overlaid) == ("k", 10, True)
    assert hit.distance == pytest.approx(0.0, abs=1e-3)
