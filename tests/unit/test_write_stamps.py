"""A namespace's write stamp (`server.core.write_stamps`): raised before the commit of the
transaction that clears a searched delivery or holds a direct ClickHouse write, or in a
transaction of its own after a direct write that holds none, on one pooled connection."""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from server.core import ch as ch_mod
from server.core import lease_writes, pg, rmt_carry, write_stamps
from server.memory.store import MemoryRow, pg_memory, refusals, shared
from server.settings import settings

ROOT = Path(__file__).resolve().parents[2]


class _Conn:
    """One Postgres connection that logs every statement in `log`, in order."""

    def __init__(self, log: list[tuple[str, Any]]) -> None:
        self.log = log
        self.stamp_fails: Exception | None = None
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


# raise_stamps and direct_pairs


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
def test_every_row_of_a_direct_table_is_stamped(table: str) -> None:
    rows = [ROW, {"org": "o", "namespace": "m"}, {"org": "o", "namespace": ""}, {"namespace": "x"}]
    assert write_stamps.direct_pairs(table, rows) == {("o", "n"), ("o", "m")}


def test_only_the_shared_mirror_of_the_embeddings_is_direct() -> None:
    rows = [{**ROW, "scope": "shared"}, {"org": "o", "namespace": "m", "scope": ""}]
    assert write_stamps.direct_pairs("loom.memory_embeddings", rows) == {("o", "n")}
    assert write_stamps.direct_pairs("loom.memory", [ROW]) == set()
    assert write_stamps.direct_pairs("loom.entity_edges", [ROW]) == set()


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

DIRECT_ROWS = [
    ("loom.memory_records", ROW),
    ("loom.shared", ROW),
    ("loom.memory_chunks", ROW),
    ("loom.memory_evidence", ROW),
    ("loom.session_summaries", ROW),
    ("loom.memory_embeddings", {**ROW, "scope": "shared"}),
]


@pytest.mark.parametrize(("table", "row"), DIRECT_ROWS)
async def test_a_direct_write_outside_a_transaction_raises_its_stamp_before_it_returns(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]], table: str, row: Any
) -> None:
    await ch.insert(table, [row])
    assert _kinds(log) == ["insert", "BEGIN", "stamp", "COMMIT"]
    assert _stamps(log) == [[("o", "n")]]


async def test_a_carried_insert_in_two_batches_raises_one_stamp_after_the_second(
    monkeypatch: pytest.MonkeyPatch, conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    async def two_batches(_ch: Any, _table: str, rows: Any) -> Any:
        return [rows, rows]

    monkeypatch.setattr(rmt_carry, "carry_unknown_columns", two_batches)
    assert rmt_carry.carries("loom.shared")
    await ch.insert("loom.shared", [ROW])
    assert _kinds(log) == ["insert", "insert", "BEGIN", "stamp", "COMMIT"]


@pytest.mark.parametrize("failing", [1, 2])
async def test_a_failed_batch_raises_no_stamp(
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
        await ch.insert("loom.shared", [ROW])
    assert "stamp" not in _kinds(log) and "BEGIN" not in _kinds(log)


async def test_a_stamp_that_fails_fails_the_direct_write_with_503(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    conn.stamp_fails = ConnectionResetError("Postgres went away")
    with pytest.raises(pg.PostgresUnavailableError):
        await ch.insert("loom.memory_records", [ROW])
    assert _kinds(log) == ["insert", "BEGIN", "ROLLBACK"]


@pytest.mark.parametrize(
    ("table", "row"),
    [
        pytest.param("loom.memory", ROW, id="publication"),
        pytest.param("loom.memory_embeddings", {**ROW, "scope": ""}, id="unshared-embedding"),
        pytest.param("loom.entity_edges", ROW, id="table-not-stamped"),
        pytest.param("loom.memory_records", {"org": "o", "namespace": ""}, id="no-namespace"),
    ],
)
async def test_a_write_with_nothing_to_stamp_raises_no_stamp(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]], table: str, row: Any
) -> None:
    await ch.insert(table, [row])
    assert _kinds(log) == ["insert"]


async def test_the_clickhouse_authority_raises_no_stamp(
    monkeypatch: pytest.MonkeyPatch, conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    await ch.insert("loom.memory_records", [ROW])
    assert _kinds(log) == ["insert"]


async def test_a_direct_write_in_a_transaction_notes_into_it(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    async with pg.transaction():
        await ch.insert("loom.memory_chunks", [ROW])
        await ch.insert("loom.memory_evidence", [{"org": "o", "namespace": "m"}])
    assert _kinds(log) == ["BEGIN", "insert", "insert", "stamp", "COMMIT"]
    assert _stamps(log) == [[("o", "m"), ("o", "n")]]


# The writers that hold a transaction: one connection, one stamp before its commit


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
@pytest.mark.usefixtures("admitted")
async def test_a_content_insert_stamps_on_its_publications_connection(
    conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]], table: str
) -> None:
    await refusals.insert_content_rows(ch, table, [{**ROW, "agent": "a", "content": "c"}])
    assert _kinds(log) == ["BEGIN", "lock", "insert", "stamp", "COMMIT"]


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


@pytest.mark.usefixtures("admitted")
async def test_a_shared_tombstone_stamps_on_its_retirements_connection(
    monkeypatch: pytest.MonkeyPatch, conn: _Conn, ch: ch_mod.CHClient, log: list[tuple[str, Any]]
) -> None:
    async def not_refused(*_a: Any, **_k: Any) -> bool:
        return False

    async def head(*_a: Any, **_k: Any) -> dict[str, Any]:
        return _shared_row()

    monkeypatch.setattr(refusals, "_shared_values_refused", not_refused)
    monkeypatch.setattr(shared, "fetch_shared", head)
    await shared.insert_shared_row(_shared_row(tombstoned_at=datetime(2026, 1, 1)), ch=ch)
    assert _kinds(log) == ["BEGIN", "lock", "insert", "stamp", "COMMIT"]


@pytest.mark.usefixtures("admitted")
async def test_a_shared_vector_tombstone_stamps_on_its_publications_connection(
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
    vector = {**ROW, "agent": "_shared", "user_id": "-", "session_id": "-", "memory_key": "k"}
    tomb = {**vector, "scope": "shared", "tombstoned_at": datetime(2026, 1, 1)}
    await inserts.insert_embedding_rows([tomb], ch=ch)
    assert _kinds(log) == ["BEGIN", "lock", "insert", "stamp", "COMMIT"]


@pytest.mark.usefixtures("admitted")
async def test_a_promotion_raises_one_stamp_after_both_inserts_on_its_sources_connection(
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
    assert _kinds(log) == ["BEGIN", "lock", "insert", "insert", "stamp", "COMMIT"]
    assert _stamps(log) == [[("o", "n")]]


@pytest.mark.usefixtures("admitted")
async def test_a_session_summary_stamps_on_its_admissions_connection(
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
    row = {**ROW, "summary_text": "s", "key_facts": []}
    assert await summary_sources.insert_verified_summaries(ch, [row]) == 1
    assert _kinds(log) == ["BEGIN", "lock", "insert", "stamp", "COMMIT"]


# Delivery clears (`pg_memory._complete_in`)


def _locked(namespace: str, targets: int) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": namespace,
        "targets": targets,
        "lease_token": pg_memory.FIRST_TOKEN,
        "lag_ms": 1.0,
    }


@pytest.mark.parametrize("done", [pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW, pg_memory.SEARCH_DOC])
async def test_a_searched_clear_raises_its_deliveries_stamps_before_its_commit(
    conn: _Conn, log: list[tuple[str, Any]], done: int
) -> None:
    conn.locked = [_locked("n", pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC | pg_memory.AUDIT_ROW)]
    await pg_memory.complete([("o", "n", 1)], done, tokens=pg_memory.FIRST_TOKEN)
    assert _kinds(log) == ["BEGIN", "stamp", "COMMIT"]
    assert _stamps(log) == [[("o", "n")]]
    # The locking read, the delete and the update come first.
    assert [s for k, s in log if k == "sql"][1].startswith("WITH emptied AS (DELETE")


@pytest.mark.parametrize("targets", [pg_memory.OLD_VECTORS, pg_memory.AUDIT_ROW])
async def test_a_clear_of_no_searched_target_raises_none(
    conn: _Conn, log: list[tuple[str, Any]], targets: int
) -> None:
    conn.locked = [_locked("n", targets | pg_memory.MEMORY_ROW)]
    await pg_memory.complete([("o", "n", 1)], targets, tokens=pg_memory.FIRST_TOKEN)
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
