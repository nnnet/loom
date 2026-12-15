"""A namespace's write stamp (`server.core.write_stamps`): raised before the commit of the
transaction that clears a searched delivery, on one pooled connection. A direct ClickHouse
write raises none: on a replicated ClickHouse it leaves its unconfirmed markers in the
transaction that holds it, or in one of its own, and on one server it sends Postgres
nothing."""

from __future__ import annotations

import json
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from server.core import ch as ch_mod
from server.core import content_deliveries, lease_writes, pg, rmt_carry, unconfirmed, write_stamps
from server.core.ch_writes import partition_of
from server.memory.store import MemoryRow, pg_memory, refusals, shared
from server.settings import settings

ROOT = Path(__file__).resolve().parents[2]


class _Conn:
    """One Postgres connection that logs every statement in `log`, in order."""

    def __init__(self, log: list[tuple[str, Any]]) -> None:
        self.log = log
        self.stamp_fails: Exception | None = None
        self.mark_fails: Exception | None = None
        self.locked: list[dict[str, Any]] = []  # what `_complete_in`'s locking read returns

    def transaction(self) -> Any:
        log = self.log

        class _Tx:
            async def start(self) -> None:
                log.append(("BEGIN", None))

            async def commit(self) -> None:
                log.append(("COMMIT", None))

            async def rollback(self) -> None:
                log.append(("ROLLBACK", None))

        return _Tx()

    def is_closed(self) -> bool:
        return False

    async def execute(self, sql: str, *args: Any) -> str:
        if sql == write_stamps.RAISE_SQL:
            if self.stamp_fails:
                raise self.stamp_fails
            self.log.append(("stamp", sorted(zip(*args, strict=True))))
        elif sql == unconfirmed._INSERT:  # the witnesses go as JSON text
            if self.mark_fails:
                raise self.mark_fails
            org, namespace, tbl, witness, version, user_id = args
            witness = [json.loads(w) for w in witness]
            marks = zip(org, namespace, tbl, witness, version, user_id, strict=True)
            self.log.append(("mark", list(marks)))
        elif sql == pg_memory._mark_sql():
            self.log.append(("mark", list(zip(*args, strict=True))))
        elif sql == content_deliveries._OPEN:
            self.log.append(("open", None))
        elif sql == content_deliveries._DELETE:
            self.log.append(("close", None))
        else:
            self.log.append(("sql", sql))
        return "OK"

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.log.append(("sql", sql))
        return self.locked if "FOR UPDATE OF d" in sql else []


@pytest.fixture
def log() -> list[tuple[str, Any]]:
    return []


@pytest.fixture
def conn(monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]]) -> _Conn:
    """The Postgres authority with a pool of one connection: a second checkout while it
    is held fails the test."""
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    one = _Conn(log)
    held = []

    @asynccontextmanager
    async def connection() -> AsyncIterator[_Conn]:
        assert not held, "a second pooled connection"
        held.append(one)
        try:
            yield one
        finally:
            held.pop()

    monkeypatch.setattr(pg, "connection", connection)
    return one


@pytest.fixture
def ch(monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]]) -> ch_mod.CHClient:
    """The ClickHouse client with each batch logged instead of sent."""

    async def no_guard(*_a: Any, **_k: Any) -> None:
        return None

    async def batch(self: Any, table: str, rows: Any, *_a: Any) -> None:
        log.append(("insert", table))

    async def one_batch(_ch: Any, _table: str, rows: Any) -> Any:
        return [rows]

    monkeypatch.setattr(ch_mod, "guard_pending_schema", no_guard)
    monkeypatch.setattr(ch_mod.CHClient, "_insert_batch", batch)
    monkeypatch.setattr(rmt_carry, "carry_unknown_columns", one_batch)
    return ch_mod.CHClient()


def _kinds(log: list[tuple[str, Any]]) -> list[str]:
    return [kind for kind, _ in log if kind != "sql"]


def _stamps(log: list[tuple[str, Any]]) -> list[Any]:
    return [pairs for kind, pairs in log if kind == "stamp"]


ROW = {"org": "o", "namespace": "n"}
EVIDENCE = "3f2504e0-4f89-11d3-9a0c-0305e82c3301"
TURN = {**ROW, "agent": "a", "user_id": "-", "session_id": "-"}
# A row of each direct table that carries its table's whole key: a row that leaves a column
# of it to ClickHouse witnesses no marker (`unconfirmed.marker`).
KEYED = {
    "loom.memory_records": {
        **ROW,
        "schema_name": "s",
        "memory_key": "k",
        "record_id": EVIDENCE,
        "version": 1,
    },
    "loom.shared": {**ROW, "memory_key": "k", "version": 1},
    "loom.memory_chunks": {**ROW, "session_id": "s", "chunk_index": 0, "content_sha256": "h"},
    "loom.memory_evidence": {**TURN, "evidence_id": EVIDENCE},
    "loom.session_summaries": {**TURN, "embedding_model": "m", "version": 1},
    "loom.memory_embeddings": {
        **TURN,
        "scope": "shared",
        "embedding_model": "m",
        "memory_key": "k",
        "version": 1,
    },
}


# raise_stamps and direct_rows


async def test_raise_stamps_sends_one_statement_over_the_distinct_pairs(
    log: list[tuple[str, Any]],
) -> None:
    conn = _Conn(log)
    await write_stamps.raise_stamps(conn, [("o", "b"), ("o", "a"), ("o", "B"), ("o", "a")])
    assert _stamps(log) == [[("o", "B"), ("o", "a"), ("o", "b")]]
    sql = write_stamps.RAISE_SQL
    assert "statement_timestamp()" in sql and "now()" not in sql
    assert 'ORDER BY k.org COLLATE "C", k.namespace COLLATE "C"' in sql
    assert f"make_interval(secs => {write_stamps.SLACK_S})" in sql
    assert "GREATEST(s.stamp, EXCLUDED.stamp)" in sql
    await write_stamps.raise_stamps(conn, [])
    assert len(log) == 1


@pytest.mark.parametrize("table", sorted(write_stamps.DIRECT_TABLES))
def test_every_row_of_a_direct_table_with_a_namespace_is_direct(table: str) -> None:
    other = {"org": "o", "namespace": "m"}
    rows = [ROW, other, {"org": "o", "namespace": ""}, {"namespace": "x"}]
    assert write_stamps.direct_rows(table, rows) == [ROW, other]


def test_only_the_shared_mirror_of_the_embeddings_is_direct() -> None:
    shared_row = {**ROW, "scope": "shared"}
    rows = [shared_row, {"org": "o", "namespace": "m", "scope": ""}]
    assert write_stamps.direct_rows("loom.memory_embeddings", rows) == [shared_row]
    assert write_stamps.direct_rows("loom.memory", [ROW]) == []
    assert write_stamps.direct_rows("loom.entity_edges", [ROW]) == []


# pg.transaction()


async def test_a_blocks_notes_are_raised_on_its_connection_before_its_commit(
    conn: _Conn, log: list[tuple[str, Any]]
) -> None:
    async with pg.transaction() as c:
        assert write_stamps.note({("o", "b")}) and write_stamps.note({("o", "a")})
        await c.execute("UPDATE x")
    assert _kinds(log) == ["BEGIN", "stamp", "COMMIT"]
    assert _stamps(log) == [[("o", "a"), ("o", "b")]]
    assert log[1] == ("sql", "UPDATE x")
    assert not write_stamps.note({("o", "c")})  # no open block


async def test_a_block_that_notes_nothing_sends_no_stamp(
    conn: _Conn, log: list[tuple[str, Any]]
) -> None:
    async with pg.transaction():
        pass
    assert _kinds(log) == ["BEGIN", "COMMIT"]


async def test_a_durable_blocks_stamp_follows_its_durable_message(
    conn: _Conn, log: list[tuple[str, Any]]
) -> None:
    async with pg.durable_transaction():
        write_stamps.note({("o", "n")})
    assert _kinds(log) == ["BEGIN", "stamp", "COMMIT"]
    assert log[1] == ("sql", pg.DURABLE_MESSAGE)


async def test_a_block_that_raises_after_a_note_sends_none_and_rolls_back(
    conn: _Conn, log: list[tuple[str, Any]]
) -> None:
    with pytest.raises(ValueError):
        async with pg.transaction():
            write_stamps.note({("o", "n")})
            raise ValueError("refused")
    assert _kinds(log) == ["BEGIN", "ROLLBACK"]


async def test_a_stamp_that_fails_rolls_back_and_answers_503(
    conn: _Conn, log: list[tuple[str, Any]]
) -> None:
    conn.stamp_fails = ConnectionResetError("Postgres went away")
    with pytest.raises(pg.PostgresUnavailableError) as raised:
        async with pg.transaction():
            write_stamps.note({("o", "n")})
    assert raised.value.status_code == 503
    assert _kinds(log) == ["BEGIN", "ROLLBACK"]


async def test_a_stamp_error_that_is_no_outage_is_not_retryable(
    conn: _Conn, log: list[tuple[str, Any]]
) -> None:
    conn.stamp_fails = RuntimeError("a bug, not an outage")
    with pytest.raises(RuntimeError, match="not an outage"):
        async with pg.transaction():
            write_stamps.note({("o", "n")})
    assert _kinds(log) == ["BEGIN", "ROLLBACK"]


async def test_a_nested_blocks_notes_go_to_the_inner_block(
    monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]]
) -> None:
    @asynccontextmanager
    async def connection() -> AsyncIterator[_Conn]:
        yield _Conn(log)

    monkeypatch.setattr(pg, "connection", connection)
    async with pg.transaction():
        write_stamps.note({("o", "outer")})
        async with pg.transaction():
            write_stamps.note({("o", "inner")})
        log.append(("inner done", None))
    assert _kinds(log) == ["BEGIN", "BEGIN", "stamp", "COMMIT", "inner done", "stamp", "COMMIT"]
    assert _stamps(log) == [[("o", "inner")], [("o", "outer")]]


async def test_a_note_after_the_blocks_stamps_were_raised_is_refused(conn: _Conn) -> None:
    async with pg.transaction() as c:
        noted = write_stamps._noted.get()
        assert noted is not None
        await write_stamps.raise_noted(c, noted)
        # A task that outlived its block's stamp raises its own.
        assert not write_stamps.note({("o", "late")})


# Direct writes (`_CHClient.insert`)

DIRECT_ROWS = sorted(KEYED.items())


@pytest.mark.parametrize(("table", "row"), DIRECT_ROWS)
async def test_a_direct_write_on_one_server_sends_postgres_nothing(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]], table: str, row: Any
) -> None:
    """No stamp, and no marker: one server shows an insert at its acknowledgement."""
    await ch.insert(table, [row])
    assert _kinds(log) == ["insert"]
    async with pg.transaction():
        await ch.insert(table, [row])
    assert _kinds(log) == ["insert", "BEGIN", "insert", "COMMIT"]


@pytest.mark.usefixtures("replicated")
async def test_a_carried_insert_in_two_batches_marks_once_after_the_second(
    monkeypatch: pytest.MonkeyPatch, conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    async def two_batches(_ch: Any, _table: str, rows: Any) -> Any:
        return [rows, rows]

    monkeypatch.setattr(rmt_carry, "carry_unknown_columns", two_batches)
    assert rmt_carry.carries("loom.shared")
    await ch.insert("loom.shared", [KEYED["loom.shared"]])
    assert _kinds(log) == ["insert", "insert", "BEGIN", "mark", "COMMIT"]


@pytest.mark.parametrize("failing", [1, 2])
@pytest.mark.usefixtures("replicated")
async def test_a_failed_batch_marks_nothing(
    monkeypatch: pytest.MonkeyPatch,
    conn: _Conn,
    ch: ch_mod.CHClient,
    log: list[tuple[str, Any]],
    failing: int,
) -> None:
    async def two_batches(_ch: Any, _table: str, rows: Any) -> Any:
        return [rows, rows]

    async def batch(self: Any, table: str, rows: Any, *_a: Any) -> None:
        log.append(("insert", table))
        if len(log) == failing:
            raise RuntimeError("insert failed")

    monkeypatch.setattr(rmt_carry, "carry_unknown_columns", two_batches)
    monkeypatch.setattr(ch_mod.CHClient, "_insert_batch", batch)
    with pytest.raises(RuntimeError):
        await ch.insert("loom.shared", [KEYED["loom.shared"]])
    assert "mark" not in _kinds(log) and "BEGIN" not in _kinds(log)


@pytest.mark.usefixtures("replicated")
async def test_a_marker_that_fails_fails_the_direct_write_with_503(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    conn.mark_fails = ConnectionResetError("Postgres went away")
    with pytest.raises(pg.PostgresUnavailableError):
        await ch.insert("loom.memory_records", [KEYED["loom.memory_records"]])
    assert _kinds(log) == ["insert", "BEGIN", "ROLLBACK"]


@pytest.mark.parametrize(
    ("table", "row"),
    [
        pytest.param("loom.memory", {**TURN, "memory_key": "k", "version": 1}, id="publication"),
        pytest.param(
            "loom.memory_embeddings",
            {**KEYED["loom.memory_embeddings"], "scope": ""},
            id="unshared-embedding",
        ),
        pytest.param("loom.entity_edges", ROW, id="table-not-marked"),
        pytest.param(
            "loom.memory_records",
            {**KEYED["loom.memory_records"], "namespace": ""},
            id="no-namespace",
        ),
        pytest.param("loom.shared", ROW, id="key-left-to-clickhouse"),
    ],
)
@pytest.mark.usefixtures("replicated")
async def test_a_write_with_nothing_to_mark_marks_nothing(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]], table: str, row: Any
) -> None:
    await ch.insert(table, [row])
    assert _kinds(log) == ["insert"]


@pytest.mark.usefixtures("replicated")
async def test_the_clickhouse_authority_marks_nothing(
    monkeypatch: pytest.MonkeyPatch, conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    await ch.insert("loom.memory_records", [KEYED["loom.memory_records"]])
    assert _kinds(log) == ["insert"]


# The writers that hold a transaction: one connection, their markers before its commit


@pytest.fixture
def admitted(monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]]) -> None:
    """Refusal fences and checks that admit everything, the lock logged."""

    @asynccontextmanager
    async def fenced(*_a: Any, **_k: Any) -> AsyncIterator[Any]:
        yield lambda _on: None

    async def lock(_conn: Any, _rows: Any) -> None:
        log.append(("lock", None))

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(lease_writes, "fenced_many", fenced)
    monkeypatch.setattr(refusals, "lock_postgres", lock)
    monkeypatch.setattr(refusals, "check_postgres", nothing)


@pytest.mark.parametrize("table", ["loom.memory_chunks", "loom.memory_evidence"])
@pytest.mark.usefixtures("admitted", "replicated")
async def test_a_content_insert_marks_on_its_publications_connection(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]], table: str
) -> None:
    """The send's delivery row opens in a statement of its own before the transaction, and
    closes as the block's last statement, before the markers."""
    await refusals.insert_content_rows(ch, table, [{"agent": "a", **KEYED[table], "content": "c"}])
    assert _kinds(log) == ["open", "BEGIN", "lock", "insert", "close", "mark", "COMMIT"]


def _shared_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {c: None for c in shared.SHARED_PERSISTED_COLS}
    return {
        **row,
        **ROW,
        "memory_key": "k",
        "value": "v",
        "promoted_from": ["o/n/a/u/s/k"],
        "version": 2,
        **over,
    }


@pytest.mark.usefixtures("admitted", "replicated")
async def test_a_shared_tombstone_marks_on_its_retirements_connection(
    monkeypatch: pytest.MonkeyPatch, conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    async def not_refused(*_a: Any, **_k: Any) -> bool:
        return False

    async def head(*_a: Any, **_k: Any) -> dict[str, Any]:
        return _shared_row()

    monkeypatch.setattr(refusals, "_shared_values_refused", not_refused)
    monkeypatch.setattr(shared, "fetch_shared", head)
    await shared.insert_shared_row(_shared_row(tombstoned_at=datetime(2026, 1, 1)), ch=ch)
    assert _kinds(log) == ["BEGIN", "lock", "insert", "mark", "COMMIT"]


@pytest.mark.usefixtures("admitted", "replicated")
async def test_a_shared_vector_tombstone_marks_on_its_publications_connection(
    monkeypatch: pytest.MonkeyPatch, conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    """Demote's mirror tombstone, published with embeddings=True and no delivery."""
    from server.memory.store import inserts

    async def sources(_ch: Any, rows: Any) -> Any:
        return rows, []

    async def no_heads(*_a: Any, **_k: Any) -> dict[Any, Any]:
        return {}

    async def retirements(_ch: Any, rows: Any, *_a: Any, **_k: Any) -> Any:
        return rows

    monkeypatch.setattr(refusals, "_embedding_sources", sources)
    monkeypatch.setattr(pg_memory, "heads_on_connection", no_heads)
    monkeypatch.setattr(refusals, "_embedding_retirements", retirements)
    vector = {**KEYED["loom.memory_embeddings"], "agent": "_shared"}
    tomb = {**vector, "tombstoned_at": datetime(2026, 1, 1)}
    await inserts.insert_embedding_rows([tomb], ch=ch)
    assert _kinds(log) == ["BEGIN", "lock", "insert", "mark", "COMMIT"]


@pytest.mark.usefixtures("admitted", "replicated")
async def test_a_promotion_marks_after_both_inserts_on_its_sources_connection(
    monkeypatch: pytest.MonkeyPatch, conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    from server.memory.app import promote

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    async def heads(*_a: Any, **_k: Any) -> dict[Any, Any]:
        return {}

    monkeypatch.setattr(refusals, "_refuse_unchecked_publication", nothing)
    monkeypatch.setattr(pg_memory, "heads_by_keys", heads)
    monkeypatch.setattr(pg_memory, "heads_on_connection", heads)
    monkeypatch.setattr(pg_memory, "unchanged", lambda *_a: True)
    monkeypatch.setattr(promote, "get_client", lambda: ch)
    monkeypatch.setattr(shared, "_default_client", lambda: ch)
    monkeypatch.setattr(refusals, "assert_shared_publication", lambda *_a, **_k: None)
    monkeypatch.setattr(shared, "build_embedding_row", lambda **r: r, raising=False)
    source = MemoryRow(
        memory_id="11111111-1111-1111-1111-111111111111",
        org="o",
        namespace="ns",
        agent="a",
        user_id="-",
        session_id="-",
        memory_key="k",
        memory_type="semantic",
        value="v",
        confidence=1.0,
        version=1,
        pinned=False,
        created_at=datetime(2026, 1, 1),
        expires_at=None,
    )
    vector = {**ROW, "scope": "shared", "memory_key": "k"}
    async with promote._promotion_admission(source, "k", definition=False) as mark:
        await promote._write_shared(_shared_row(), vector, mark)
    assert _kinds(log) == ["BEGIN", "lock", "insert", "insert", "mark", "COMMIT"]


@pytest.mark.usefixtures("admitted", "replicated")
async def test_a_session_summary_marks_on_its_admissions_connection(
    monkeypatch: pytest.MonkeyPatch, conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    from server.memory.store import summary_sources

    class _Policy:
        async def enforce(self, _values: Any) -> Any:
            return None

    async def no_heads(*_a: Any, **_k: Any) -> dict[Any, Any]:
        return {}

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(summary_sources.blacklist_policy, "current_policy", _Policy)
    monkeypatch.setattr(summary_sources, "_source_heads", no_heads)
    monkeypatch.setattr(summary_sources, "_verified", lambda batch, *_a, **_k: batch)
    monkeypatch.setattr(pg_memory, "check_policy", nothing)
    monkeypatch.setattr(pg_memory, "policy_part", lambda *_a: None)
    row = {**KEYED["loom.session_summaries"], "summary_text": "s", "key_facts": []}
    assert await summary_sources.insert_verified_summaries(ch, [row]) == 1
    assert _kinds(log) == ["BEGIN", "lock", "insert", "mark", "COMMIT"]


# Delivery clears (`pg_memory._complete_in`)


def _locked(namespace: str, targets: int) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": namespace,
        "seq": 1,
        "targets": targets,
        "lease_token": pg_memory.COMMIT_TOKEN,
        "lag_ms": 1.0,
    }


@pytest.mark.parametrize("done", [pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW, pg_memory.SEARCH_DOC])
async def test_a_searched_clear_raises_its_deliveries_stamps_before_its_commit(
    conn: _Conn, log: list[tuple[str, Any]], done: int
) -> None:
    conn.locked = [_locked("n", pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC | pg_memory.AUDIT_ROW)]
    await pg_memory.complete([("o", "n", 1)], done)
    assert _kinds(log) == ["BEGIN", "stamp", "COMMIT"]
    assert _stamps(log) == [[("o", "n")]]
    # The locking read, the delete and the update come first.
    assert [s for k, s in log if k == "sql"][1].startswith("WITH emptied AS (DELETE")


@pytest.mark.parametrize("targets", [pg_memory.OLD_VECTORS, pg_memory.AUDIT_ROW])
async def test_a_clear_of_no_searched_target_raises_none(
    conn: _Conn, log: list[tuple[str, Any]], targets: int
) -> None:
    conn.locked = [_locked("n", targets | pg_memory.MEMORY_ROW)]
    await pg_memory.complete([("o", "n", 1)], targets)
    assert _stamps(log) == []


async def test_deferred_audits_raise_none(conn: _Conn, log: list[tuple[str, Any]]) -> None:
    conn.locked = [_locked("n", pg_memory.AUDIT_ROW | pg_memory.SEARCH_DOC)]
    claim = pg_memory.Claimed(
        org="o",
        namespace="n",
        seq=1,
        targets=4,
        lease_token=7,
        attempts=1,
        row={},
        audit={},
        deadline=0.0,
        replaced_lease_s=0.0,
    )
    await pg_memory.defer_audits([claim], 1.0)
    assert _stamps(log) == []


async def test_complete_each_sends_one_stamp_statement_over_every_group(
    conn: _Conn, log: list[tuple[str, Any]]
) -> None:
    conn.locked = [_locked("b", pg_memory.MEMORY_ROW), _locked("a", pg_memory.SEARCH_DOC)]
    await pg_memory.complete_each(
        [
            pg_memory.Clear(("o", "b", 1), pg_memory.MEMORY_ROW),
            pg_memory.Clear(("o", "a", 1), pg_memory.SEARCH_DOC),
        ]
    )
    assert _kinds(log) == ["BEGIN", "stamp", "COMMIT"]
    assert _stamps(log) == [[("o", "a"), ("o", "b")]]


async def test_a_delivery_another_holder_took_raises_no_stamp(
    conn: _Conn, log: list[tuple[str, Any]]
) -> None:
    conn.locked = []  # the token no longer matches: the locking read finds nothing
    await pg_memory.complete([("o", "n", 1)], pg_memory.MEMORY_ROW, tokens=9)
    assert _stamps(log) == []


async def test_a_clear_outside_a_transaction_refuses(log: list[tuple[str, Any]]) -> None:
    conn = _Conn(log)
    conn.locked = [_locked("n", pg_memory.MEMORY_ROW)]
    with pytest.raises(RuntimeError, match="outside pg.transaction"):
        await pg_memory._complete_in(conn, [("o", "n", 1)], pg_memory.MEMORY_ROW, 1)


# Unconfirmed markers on a replicated ClickHouse (`server.core.unconfirmed`)


@pytest.fixture
def replicated(monkeypatch: pytest.MonkeyPatch) -> None:
    """A listing of self-managed replicas; loom.memory_chunks partitioned by month."""
    by_month = partition_of("toYYYYMM(created_at)")
    listing = unconfirmed.Listing("c", False, {"memory_chunks": by_month, "memory_evidence": None})
    monkeypatch.setattr(unconfirmed, "_listing", listing)


def _marks(log: list[tuple[str, Any]]) -> list[Any]:
    return [rows for kind, rows in log if kind == "mark"]


def _chunk(namespace: str, month: str, index: int) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": namespace,
        "session_id": "s",
        "chunk_index": index,
        "content_sha256": f"h{index}",
        "created_at": f"2026-{month}-01 00:00:00",
    }


@pytest.mark.usefixtures("replicated")
async def test_a_direct_write_marks_each_table_namespace_and_partition_in_its_block(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    async with pg.transaction():
        await ch.insert(
            "loom.memory_chunks",
            [
                _chunk("n", "01", 1),
                _chunk("n", "01", 2),
                _chunk("n", "02", 3),
                _chunk("m", "01", 4),
            ],
        )
        # A row that leaves a column of the key to ClickHouse witnesses nothing.
        turn = {**ROW, "agent": "a", "user_id": "-", "session_id": "-"}
        await ch.insert("loom.memory_evidence", [{**turn, "evidence_id": EVIDENCE}, turn])
    assert _kinds(log) == ["BEGIN", "insert", "insert", "mark", "COMMIT"]
    (marks,) = _marks(log)
    # One per table, namespace and partition, witnessed by one row of it, at no version.
    assert sorted((m[0], m[1], m[2], tuple(m[3])) for m in marks) == [
        ("o", "m", "memory_chunks", ("s", "4", "h4")),
        ("o", "n", "memory_chunks", ("s", "1", "h1")),
        ("o", "n", "memory_chunks", ("s", "3", "h3")),
        ("o", "n", "memory_evidence", ("a", "-", "-", EVIDENCE)),
    ]
    assert {m[4] for m in marks} == {0}


@pytest.mark.usefixtures("replicated")
async def test_a_direct_write_outside_a_transaction_marks_in_a_transaction_of_its_own(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    await ch.insert("loom.shared", [{**ROW, "memory_key": "k", "version": 3}])
    assert _kinds(log) == ["insert", "BEGIN", "mark", "COMMIT"]
    assert _marks(log) == [[("o", "n", "shared", ["k"], 3, "-")]]


async def test_one_server_marks_nothing(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    await ch.insert("loom.memory_chunks", [_chunk("n", "01", 1)])
    conn.locked = [_locked("n", pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC)]
    await pg_memory.complete([("o", "n", 1)], pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC)
    assert "mark" not in _kinds(log)


@pytest.mark.usefixtures("replicated")
async def test_a_clear_marks_each_searched_target_it_clears_unless_confirmed(
    conn: _Conn, log: list[tuple[str, Any]]
) -> None:
    owed = pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC | pg_memory.AUDIT_ROW
    conn.locked = [_locked("n", owed)]
    await pg_memory.complete_each([pg_memory.Clear(("o", "n", 1), owed, model="m")])
    # The revision's key and version are read from its row by the insert itself; its
    # search document's marker names the model it was built with.
    assert _marks(log) == [[("o", "n", 1, pg_memory.SEARCHED, "m")]]
    assert _kinds(log) == ["BEGIN", "mark", "stamp", "COMMIT"]
    log.clear()
    await pg_memory.complete_each([pg_memory.Clear(("o", "n", 1), owed, confirmed=owed)])
    assert _kinds(log) == ["BEGIN", "stamp", "COMMIT"]
    log.clear()
    await pg_memory.complete_each(
        [pg_memory.Clear(("o", "n", 1), pg_memory.SEARCHED, confirmed=pg_memory.SEARCH_DOC)]
    )
    assert _marks(log) == [[("o", "n", 1, pg_memory.MEMORY_ROW, "")]]
    # A search document's marker needs its model.
    with pytest.raises(ValueError, match="model"):
        await pg_memory.complete([("o", "n", 1)], pg_memory.SEARCH_DOC)


def test_a_markers_witness_is_its_tables_key_as_rmt_carry_holds_it() -> None:
    """The witness of a delivery's search document is the table's ORDER BY after org and
    namespace (scope and model included), as the confirm looks it up."""
    key = rmt_carry.key("loom.memory_embeddings")
    assert [c for c, _ in unconfirmed.spec("memory_embeddings").columns] == list(key[2:])
    assert "scope" in key and "embedding_model" in key
    sql = pg_memory._mark_sql()
    assert "'private'::text, k.model" in sql


# Source checks

_WRITES = re.compile(r"\b(INSERT|UPDATE|DELETE|TRUNCATE)\b")


def _strings(path: Path) -> list[str]:
    import ast

    tree = ast.parse(path.read_text())
    return [
        n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str)
    ]


def test_only_the_stamp_module_writes_the_table() -> None:
    for path in sorted((ROOT / "server").rglob("*.py")):
        if path == ROOT / "server/core/write_stamps.py":
            continue
        for text in _strings(path):
            if "namespace_write_stamps" in text:
                assert not _WRITES.search(text), path
    erasure = sorted(
        p
        for p in (ROOT / "server/erasure").rglob("*.py")
        if "namespace_write_stamps" in p.read_text()
    )
    # An erasure keeps the stamps (steps_pg); only an org's deletion deletes the org's
    # (org_scope), and the org never writes again.
    store = ROOT / "server/erasure/store"
    assert erasure == [store / "org_scope.py", store / "steps_pg.py"]
    from server.erasure.store import steps_pg

    assert "loom.namespace_write_stamps" in steps_pg.PG_NO_MEMORY_CONTENT
    assert "INSERT INTO loom.namespace_write_stamps" in write_stamps.RAISE_SQL
