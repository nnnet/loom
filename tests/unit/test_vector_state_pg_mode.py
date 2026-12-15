"""The document vector index's state under the Postgres authority: every statement on it
goes to Postgres (`pg_state`), and ClickHouse-only and the memory index's state keep
their ClickHouse statements (server/core/vectors/index/state.py).

A defect these fail on: a document index state statement sent to ClickHouse, or read
from ClickHouse as a fallback, under the Postgres authority; a Postgres statement sent
by a ClickHouse-only deployment; the memory index's state moved off ClickHouse; a read
begun before the process forgot the org that keeps its older rows, in either mode; an
orphan sweep that drops a namespace whose method Postgres holds; a postings orphans
turn that checks only the suspect the read of every namespace kept; an erasure that
leaves the namespace's state in Postgres; a document purge's request refused or
written to ClickHouse's table; a fill wait read on ClickHouse's table; and the doctor
warning about a table nothing reads sequentially.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest

from server.cli import doctor
from server.core import pg
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index import state as index_state
from server.erasure.app import replay, saga_steps
from server.erasure.store import mutations, pg_ledger, steps_ledgers, steps_memory, steps_pg
from server.knowledge.app import vector_state_boot
from server.knowledge.domain import chunk_terms as terms
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.knowledge.store import chunk_terms as terms_store
from server.knowledge.store import vector_index as repo
from server.knowledge.workers import chunk_terms as worker
from server.memory.domain.vector_index import INDEX_SPECS, MEMORY_INDEX
from server.settings import settings
from tests.unit.ch_fake import RecordingCH
from tests.unit.pg_state_fake import FakePg, stamp

ORG = "acme"
NOW_MS = 1_800_000_000_000


@pytest.fixture(autouse=True)
def _caps(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both indexes turned on, so no statement is left out for a cap of 0."""
    monkeypatch.setattr(settings, "knowledge_vector_index_max_namespaces_per_org", 4)
    monkeypatch.setattr(settings, "memory_vector_index_max_namespaces_per_org", 4)


@pytest.fixture
def ch(monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
    """ClickHouse, answering every read with no rows."""
    return RecordingCH(strict=False).install(monkeypatch)


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> FakePg:
    """Postgres, under its authority, on a clock that stands still."""
    return FakePg(clock=lambda: NOW_MS).install(monkeypatch)


@pytest.fixture
def clickhouse_only(monkeypatch: pytest.MonkeyPatch) -> None:
    """The ClickHouse authority, with every Postgres call refused."""

    def refused(*_: Any, **__: Any) -> Any:
        raise AssertionError("a Postgres call under the ClickHouse authority")

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction", "migration_session"):
        monkeypatch.setattr(pg, name, refused)


def _on_state_table(ch: RecordingCH, table: str) -> list[str]:
    return [st.sql for st in ch.calls if table in st.sql]


async def _every_statement(spec: vi.IndexSpec) -> None:
    """Each statement of core's state module, for `spec`, in the order of
    `_in_order`."""
    await index_state.request_reset(spec, ORG, ["a"], vi.RESET_SET, actor="t")
    await index_state.write_method(spec, ORG, "a", vi.HNSW, actor="t")
    await index_state.write_build(
        spec, ORG, "a", vi.BUILDING, detail="{}", stamp=[vi.STARTED_AT], actor="t"
    )
    await index_state.request_reset_every_index(spec, vi.RESET_REEMBED, actor="t")
    await index_state.pending_drops(spec, ORG)
    await index_state.fill_wait_seconds(spec, ORG, ["a"])
    await index_state.fill_wait_seconds(spec, ORG, None)
    await index_state.build_states(spec)
    await index_state.build_state(spec, ORG, "a")
    await index_state.org_build_states(spec, ORG)
    await index_state.other_graph_bytes([spec], spec, ORG, "a")
    await index_state.state_rows(spec, ORG, fresh=True)


def _in_order(spec: vi.IndexSpec) -> list[str]:
    """ClickHouse's statements `_every_statement` sends for `spec`."""
    sql = index_state.sql(spec)
    return [
        sql.write_reset,
        sql.write_method,
        sql.write_build,
        sql.write_reset_every_index,
        sql.pending_drops,
        sql.fill_wait,
        sql.fill_wait_org,
        sql.build_states,
        sql.build_state,
        sql.org_build_states,
        sql.other_graph_bytes,
        sql.state,
    ]


async def test_the_document_index_state_is_postgres_s_alone(ch: RecordingCH, db: FakePg) -> None:
    """Fails on a ClickHouse statement on the document index's state table, or a
    Postgres statement left unsent."""
    await _every_statement(DOCUMENT_INDEX)
    assert _on_state_table(ch, DOCUMENT_INDEX.state_table) == []
    assert db.statements() == [
        pg_state.WRITE_RESET,
        pg_state.WRITE_METHOD,
        pg_state.WRITE_BUILD,
        pg_state.WRITE_RESET_EVERY_INDEX,
        pg_state.PENDING_DROPS,
        pg_state.FILL_STARTS,
        pg_state.FILL_STARTS_ORG,
        pg_state.BUILD_STATES,
        pg_state.BUILD_STATE,
        pg_state.ORG_BUILD_STATES,
        pg_state.GRAPH_BYTES,
        pg_state.STATE,
    ]
    # What the writes left, read back.
    state = await index_state.build_state(DOCUMENT_INDEX, ORG, "a")
    assert (state.method, state.build, state.reset_reason) == (vi.HNSW, vi.BUILDING, "reembed")
    assert state.ages_ms == {vi.STARTED_AT: 0}
    assert await index_state.pending_drops(DOCUMENT_INDEX, ORG) == []


async def test_the_memory_index_state_stays_in_clickhouse(ch: RecordingCH, db: FakePg) -> None:
    """Under the Postgres authority the memory index's state, which ClickHouse keeps in
    both modes, sends ClickHouse's statements and no Postgres one, its purge request and
    the `size` slot, which only it writes, included."""
    # The namespace holds a method, so its purge request is written.
    method = {"namespace": "a", "slot": vi.METHOD, "value": vi.HNSW}
    ch.on(index_state.sql(MEMORY_INDEX).state, [method])
    await _every_statement(MEMORY_INDEX)
    await index_state.write_size(MEMORY_INDEX, ORG, "a", detail="{}", actor="t")
    await index_state.request_purge(MEMORY_INDEX, ORG, "a", actor="t")
    sql = index_state.sql(MEMORY_INDEX)
    assert _on_state_table(ch, MEMORY_INDEX.state_table) == [
        *_in_order(MEMORY_INDEX),
        sql.write_size,
        sql.write_purge,
    ]
    assert db.sent == []
    with pytest.raises(ValueError):
        await index_state.write_size(DOCUMENT_INDEX, ORG, "a", detail="{}", actor="t")
    assert db.sent == []


async def test_a_document_purge_and_its_window_are_postgres_rows(
    ch: RecordingCH, db: FakePg
) -> None:
    """Under the Postgres authority the document purge's requests (`request_purge`, and
    `request_purge_within` with and without a close) write Postgres's `purge` and
    `purge_due` rows, which the build's read returns, and a request inside an open window
    reads it there and writes nothing. Fails with a request refused, or written to
    ClickHouse's table, which nothing reads in this mode: the audit would never rebuild
    the index without the purged chunks' vector copies."""
    for ns in ("a", "b", "c"):
        db.put(ORG, ns, vi.METHOD, vi.HNSW)
    soon = datetime.fromtimestamp((NOW_MS + 60_000) / 1000, UTC)
    await index_state.request_purge(DOCUMENT_INDEX, ORG, "a", actor="t")
    await index_state.request_purge_within(DOCUMENT_INDEX, ORG, "b", actor="t")
    await index_state.request_purge_within(DOCUMENT_INDEX, ORG, "c", actor="t", due_by=soon)
    await index_state.request_purge_within(DOCUMENT_INDEX, ORG, "b", actor="t")
    await index_state.request_purge(DOCUMENT_INDEX, ORG, "no-method", actor="t")
    assert _on_state_table(ch, DOCUMENT_INDEX.state_table) == []
    assert db.statements(pg_state.WRITE_PURGE, pg_state.WRITE_PURGE_DUE) == [
        pg_state.WRITE_PURGE,
        pg_state.WRITE_PURGE_DUE,
        pg_state.WRITE_PURGE_DUE,
    ]
    states = {st.namespace: st for st in await index_state.build_states(DOCUMENT_INDEX)}
    assert (states["a"].purge_age_ms, states["a"].purge_due_age_ms) == (0, None)
    assert states["a"].purged_since_start()
    assert states["b"].purge_due_past_ms == -vi.PURGE_WINDOW_SECONDS * 1000
    assert states["c"].purge_due_past_ms == -60_000
    assert states["b"].purge_pending() and not states["b"].purge_due_since_start()


async def test_clickhouse_only_writes_a_document_purge_to_clickhouse(
    ch: RecordingCH, clickhouse_only: None
) -> None:
    """With the ClickHouse authority the document purge's requests send ClickHouse's
    statements, as before, and no Postgres call."""
    sql = index_state.sql(DOCUMENT_INDEX)
    ch.on(sql.state, [{"namespace": "a", "slot": vi.METHOD, "value": vi.HNSW}])
    await index_state.request_purge(DOCUMENT_INDEX, ORG, "a", actor="t")
    await index_state.request_purge_within(DOCUMENT_INDEX, ORG, "a", actor="t")
    assert _on_state_table(ch, DOCUMENT_INDEX.state_table) == [
        sql.state,
        sql.write_purge,
        sql.build_state,
        sql.write_purge_due,
    ]


async def test_clickhouse_only_sends_its_statements_and_no_postgres_one(
    ch: RecordingCH, clickhouse_only: None
) -> None:
    """With the ClickHouse authority each document state statement is ClickHouse's
    joined one, and no Postgres call is made by core's state module, the postings'
    store, the erasure's fill wait, the orphan read, the build row's sweep or the
    boot's copy."""
    await _every_statement(DOCUMENT_INDEX)
    assert _on_state_table(ch, DOCUMENT_INDEX.state_table) == _in_order(DOCUMENT_INDEX)

    ch.calls.clear()
    await terms_store.states(model="m")
    state = await terms_store.state(ORG, "a", model="m")
    await terms_store.postings(ORG, "a", model="m")
    await terms_store.postings(ORG, None, model="m")
    await terms_store.write_terms(ORG, "a", terms.FILLING, detail="{}", actor="t")
    await terms_store.request_terms_reset(ORG, "a", actor="t")
    await steps_memory.chunk_terms_fill_wait_seconds(ORG, None)
    await repo.orphans()
    assert await vector_state_boot.copy_at_boot(ch) == 0
    assert await terms_store.whole(state) is state
    assert [st.sql for st in ch.calls] == [
        terms_store.STATES,
        terms_store.STATE,
        terms_store.POSTINGS,
        terms_store.ORG_POSTINGS,
        terms_store.WRITE_TERMS,
        terms_store.WRITE_TERMS_RESET,
        steps_memory.TERMS_FILL_WAIT_ORG,
        repo.ORPHANS,
    ]
    ch.calls.clear()
    await saga_steps.delete_chunk_vector_build_row(ORG, "a")
    assert len(ch.statements("DELETE FROM loom.chunk_vector_state")) == 1


@pytest.mark.parametrize("authority", ["postgres", "clickhouse"])
async def test_a_read_begun_before_a_forget_keeps_nothing(
    ch: RecordingCH, monkeypatch: pytest.MonkeyPatch, authority: str
) -> None:
    """The process that sets a method forgets the org. A state read and a search's read
    begun before the set, answering after the reads that follow it, neither serve the
    next search nor replace what those reads kept."""
    held_method = {"value": vi.BRUTE_FORCE}
    ch.on("newest_age_ms", [{"newest_age_ms": 10**9, "live": 0}])
    if authority == "postgres":
        FakePg(clock=lambda: NOW_MS).install(monkeypatch).put(ORG, "a", vi.METHOD, vi.BRUTE_FORCE)
        target: Any = pg
        name, reads = "fetch", (pg_state.STATE, pg_state.ORG_BUILD_STATES)
    else:
        monkeypatch.setattr(settings, "storage_authority", "clickhouse")
        sql = index_state.sql(DOCUMENT_INDEX)
        ch.on(sql.state, lambda *_: [{"namespace": "a", "slot": vi.METHOD, **held_method}])
        ch.on(
            sql.org_build_states,
            lambda *_: [{"org": ORG, "namespace": "a", "method": held_method["value"]}],
        )
        target, name, reads = ch, "query_all", (sql.state, sql.org_build_states)
    read, held, sent, gate = getattr(target, name), set(reads), [], asyncio.Event()

    async def holding(statement: str, *args: Any, **kwargs: Any) -> Any:
        rows = await read(statement, *args, **kwargs)
        sent.extend([statement] if statement in reads else [])
        if statement in held:  # the first read of each answers once the gate opens
            held.discard(statement)
            await gate.wait()
        return rows

    monkeypatch.setattr(target, name, holding)
    before = asyncio.gather(
        index_state.indexed_namespaces(DOCUMENT_INDEX, ORG),
        index_state.verified_states(DOCUMENT_INDEX, ORG),
    )
    for _ in range(5):
        await asyncio.sleep(0)
    assert not held, "both reads began before the set"
    await index_state.write_method(DOCUMENT_INDEX, ORG, "a", vi.HNSW, actor="t")
    held_method["value"] = vi.HNSW
    index_state.forget(DOCUMENT_INDEX, ORG)
    await _reads_hnsw()
    gate.set()
    await before
    await _reads_hnsw()  # from what the reads after the set kept
    assert len(sent) == 4


async def _reads_hnsw() -> None:
    assert await index_state.indexed_namespaces(DOCUMENT_INDEX, ORG) == {"a"}
    verified = await index_state.verified_states(DOCUMENT_INDEX, ORG)
    assert verified is not None and verified.states["a"].method == vi.HNSW


async def test_the_graph_bytes_sum_both_stores(ch: RecordingCH, db: FakePg) -> None:
    """The document index's ready graphs are read from Postgres, the memory index's
    from ClickHouse, and the asking namespace's own graph is left out."""
    for ns, size in (("a", 5), ("b", 7)):
        db.put(ORG, ns, vi.METHOD, vi.HNSW)
        db.put(ORG, ns, vi.BUILD, vi.READY, {"graph_bytes": size})
    ch.on("FROM loom.memory_vector_state", [{"bytes": 100}])
    assert await index_state.other_graph_bytes(INDEX_SPECS, DOCUMENT_INDEX, ORG, "a") == 107
    assert await index_state.other_graph_bytes(INDEX_SPECS, MEMORY_INDEX, ORG, "a") == 112
    assert _on_state_table(ch, DOCUMENT_INDEX.state_table) == []


async def test_an_orphan_is_a_namespace_postgres_holds_no_method_of(
    ch: RecordingCH, db: FakePg, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The partitions are read from ClickHouse first, then the method rows from
    Postgres: a namespace with a method keeps its partitions; one without, or one
    whose name Postgres cannot store, is an orphan. Fails on a read of ClickHouse's
    state table, or on the Postgres read first, which would miss a method written
    between the two."""
    db.put(ORG, "kept", vi.METHOD, vi.HNSW)
    db.put(ORG, "postings", terms.TERMS, terms.COMPLETE)
    order: list[str] = []
    indexed = [
        {"org": ORG, "namespace": "kept"},
        {"org": ORG, "namespace": "postings"},
        {"org": ORG, "namespace": "bad\x00name"},
        {"org": "other", "namespace": "kept"},
    ]
    ch.on(repo.INDEXED, lambda *_: order.append("clickhouse") or indexed)
    fetch = db.fetch

    async def logged(sql: str, *args: Any) -> list[Any]:
        order.append("postgres")
        return await fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", logged)
    found = await repo.orphans()
    assert found == [(ORG, "bad\x00name"), (ORG, "postings"), ("other", "kept")]
    assert order == ["clickhouse", "postgres"]
    assert [st.sql for st in ch.calls] == [repo.INDEXED]
    assert db.statements() == [pg_state.SLOT_ROWS]


async def test_the_build_row_sweep_deletes_the_lone_build_row_in_postgres(
    ch: RecordingCH, db: FakePg
) -> None:
    db.put(ORG, "a", vi.BUILD, vi.READY)
    db.put(ORG, "a", vi.RESET, "", {"reason": "set"})
    db.put(ORG, "b", vi.BUILD, vi.READY)
    await saga_steps.delete_chunk_vector_build_row(ORG, "a")
    assert set(db.rows) == {(ORG, "a", vi.RESET), (ORG, "b", vi.BUILD)}
    assert ch.calls == []


async def test_the_postings_fill_wait_reads_postgres_on_the_fence(
    ch: RecordingCH, db: FakePg
) -> None:
    """An erasure outwaits a fill the postings worker stamped in Postgres for the
    fence, by Postgres's clock; a build's fill start does not count."""
    started = stamp(NOW_MS - 10_000)
    db.put(ORG, "a", terms.TERMS, terms.FILLING, {vi.FILL_STARTED_AT: started})
    db.put(ORG, "b", vi.BUILD, vi.BUILDING, {vi.FILL_STARTED_AT: started})
    wait = terms.FENCE_SECONDS - 10
    assert await steps_memory.chunk_terms_fill_wait_seconds(ORG, ["a"]) == wait
    assert await steps_memory.chunk_terms_fill_wait_seconds(ORG, None) == wait
    assert await steps_memory.chunk_terms_fill_wait_seconds(ORG, ["b"]) == 0.0
    assert await index_state.fill_wait_seconds(DOCUMENT_INDEX, ORG, ["b"]) == (
        vi.FILL_TIME_LIMIT_SECONDS - 10
    )
    assert ch.calls == []


async def test_an_orphans_turn_reads_every_suspect_the_pass_s_read_cut(
    ch: RecordingCH, db: FakePg
) -> None:
    """The read of every namespace keeps a `terms` row's first suspect alone; the
    orphans turn reads the row whole first, so its second read checks every id, and
    its row drops the ids once none is found again."""
    ids = ["5", "6", "7"]
    detail = {
        terms.SUSPECTS: ids,
        terms.CHECKED_AT: stamp(NOW_MS - 1_000),
        terms.SUSPECTS_AT: stamp(NOW_MS - (terms.ORPHAN_CONFIRM_SECONDS + 1) * 1000),
        "checked": {"missing": 0, "suspects": 3},
    }
    db.put(ORG, "a", terms.TERMS, terms.COMPLETE, detail, NOW_MS - 1_000)
    ch.on(terms_store.CHUNKS, [{"org": ORG, "namespace": "a", "chunks": 3}])
    [state] = await terms_store.states(model="m")
    assert state.suspects() == [5]
    run = worker.Pass(model="m", below_age_ms=terms.CHECK_SECONDS * 1000)
    assert state.step(below_age_ms=run.below_age_ms) == terms.STEP_ORPHANS

    assert await worker.advance(state, run) == "orphans"
    [second] = ch.statements(terms_store.ORPHANS_AMONG)
    assert second.params["ids"] == [5, 6, 7]
    assert terms.SUSPECTS not in db.rows[(ORG, "a", terms.TERMS)]["detail"]
    assert _on_state_table(ch, DOCUMENT_INDEX.state_table) == []


def test_a_namespace_erasure_deletes_the_state_in_postgres_after_the_drop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the namespace saga runs `pg_vector_state.delete`
    right after `chunk_vectors.drop`, and a Postgres restore replays it; a
    ClickHouse-only saga and a user saga do not run it."""
    names = [n for n, _ in saga_steps.NAMESPACE_STEPS]
    assert names.index("pg_vector_state.delete") == names.index("chunk_vectors.drop") + 1
    assert "pg_vector_state.delete" in saga_steps.PG_ONLY_STEPS
    assert "pg_vector_state.delete" not in [n for n, _ in saga_steps.USER_STEPS]
    assert "pg_vector_state.delete" in [n for n, _ in replay._replayed("namespace", "postgres")]
    assert "pg_vector_state.delete" not in [
        n for n, _ in replay._replayed("namespace", "clickhouse")
    ]

    def ran() -> list[str]:
        return [n for n, _ in saga_steps.authority_steps(saga_steps.NAMESPACE_STEPS)]

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    assert "pg_vector_state.delete" in ran()
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    assert "pg_vector_state.delete" not in ran()


class _Conn:
    def __init__(self, db: FakePg, log: list[str]) -> None:
        self.db, self.log = db, log

    async def fetchval(self, sql: str, org: str, names: list[str]) -> int:
        assert sql.startswith("WITH gone AS (DELETE FROM loom.chunk_vector_state ")
        gone = [k for k in self.db.rows if k[0] == org and k[1] in names]
        for key in gone:
            del self.db.rows[key]
        self.log.append(f"delete {names}")
        return len(gone)


async def test_the_postgres_step_deletes_the_namespace_s_rows_and_marks_itself(
    db: FakePg, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In one transaction: the namespace's rows of every slot and no other namespace's,
    then the step's mark. A name Postgres cannot store holds none and sends nothing."""
    log: list[str] = []

    @asynccontextmanager
    async def transaction() -> AsyncIterator[_Conn]:
        log.append("begin")
        yield _Conn(db, log)
        log.append("commit")

    async def mark_step(conn: Any, org: str, saga: str, step: str) -> None:
        log.append(f"mark {step}")

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg_ledger, "mark_step", mark_step)
    monkeypatch.setattr(mutations, "current_saga", lambda: ("e1", "pg_vector_state.delete"))
    for slot in (vi.METHOD, vi.BUILD, terms.TERMS, terms.TERMS_RESET):
        db.put(ORG, "gone", slot)
    db.put(ORG, "kept", vi.METHOD)
    db.put("other", "gone", vi.METHOD)
    assert await steps_pg.delete_pg_vector_state_by_namespace(ORG, ["gone", "gone"]) == 4
    assert set(db.rows) == {(ORG, "kept", vi.METHOD), ("other", "gone", vi.METHOD)}
    assert log == ["begin", "delete ['gone']", "mark pg_vector_state.delete", "commit"]
    log.clear()
    assert await steps_pg.delete_pg_vector_state_by_namespace(ORG, "a\x00b") == 0
    assert await steps_pg.delete_pg_vector_state_by_namespace("o\x00", "gone") == 0
    assert log == []


@pytest.mark.parametrize("held", [0, 2])
async def test_the_clickhouse_step_deletes_only_rows_it_counted(held: int) -> None:
    """The namespace saga keeps its ClickHouse step in both modes, for the rows a
    ClickHouse-only deployment left: a count first, a delete only when it finds rows."""
    ch = RecordingCH(strict=False).on(
        "SELECT count() AS n FROM loom.chunk_vector_state", [{"n": held}]
    )
    n = await steps_ledgers.delete_index_state_by_namespace(ORG, "a", ch=ch)  # type: ignore[arg-type]
    assert n == held
    assert len(ch.statements("DELETE FROM loom.chunk_vector_state")) == (1 if held else 0)


def test_the_doctor_leaves_the_state_table_out_under_postgres_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[list[str]] = []

    def query(settings_: Any, sql: str, params: dict[str, Any]) -> list[Any]:
        asked.append(params["tables"])
        return []

    monkeypatch.setattr(doctor, "_doctor_ch_query", query)
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    doctor._doctor_replica_consistency_check(settings)
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    doctor._doctor_replica_consistency_check(settings)
    assert "chunk_vector_state" in doctor._SEQUENTIAL_TABLES
    assert asked == [
        list(doctor._SEQUENTIAL_TABLES),
        [t for t in doctor._SEQUENTIAL_TABLES if t != "chunk_vector_state"],
    ]


async def test_a_detail_postgres_cannot_store_is_kept_exactly(ch: RecordingCH, db: FakePg) -> None:
    """A build's cursor and sampled keys, which copy chunk keys that may hold a NUL or
    a lone surrogate, are written and read back exactly. The fake refuses such text in
    jsonb as Postgres does: unencoded, the write fails."""
    key, lone = "doc\x00one", "doc\udc80two"
    detail = {"cursor": [key, 3], "sample": [[key, 1], [lone, 2]], "model": "m"}
    await index_state.write_build(
        DOCUMENT_INDEX, ORG, "a", vi.BUILDING, detail=json.dumps(detail), actor="t"
    )
    state = await index_state.build_state(DOCUMENT_INDEX, ORG, "a")
    assert state.detail == detail
    [held] = await index_state.org_build_states(DOCUMENT_INDEX, ORG)
    assert held.detail == detail
    with pytest.raises(Exception, match="Unicode"):
        await db.execute(pg_state.WRITE_BUILD, ORG, "b", "", detail, [], [], "t")
