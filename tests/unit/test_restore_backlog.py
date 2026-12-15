"""The bulk republication after a ClickHouse restore (`restore_backlog`): what it reads,
in which order it publishes, and how it splits its statements."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import pg, write_stamps
from server.memory.app import restore_reconcile
from server.memory.domain.content_keys import seal_row
from server.memory.store import pg_journal, pg_memory, restore_backlog
from server.memory.store.conflict_resolver import OWED_MARK
from server.memory.store.rows import EMBEDDING_PERSISTED_COLS, MEMORY_PERSISTED_COLS
from server.settings import settings

AFTER = datetime(2026, 3, 1, 12, tzinfo=UTC)
START = AFTER - timedelta(seconds=pg_memory.LATE_DELIVERY_S)


def test_a_stub_sets_every_column_a_search_document_persists() -> None:
    assert set(restore_backlog.STUB_COLUMNS) == set(EMBEDDING_PERSISTED_COLS)


def test_the_window_starts_late_delivery_s_before_the_point_less_the_margin() -> None:
    assert restore_backlog.window_start(AFTER) == START


@pytest.mark.parametrize(
    ("through", "covered"),
    [(None, True), (START, True), (START + timedelta(seconds=1), False)],
)
def test_the_journal_covers_a_window_that_starts_at_or_after_every_floors_through_at(
    monkeypatch: pytest.MonkeyPatch, through: datetime | None, covered: bool
) -> None:
    async def lacks() -> datetime | None:
        return through

    monkeypatch.setattr(pg_journal, "lacks_through", lacks)
    assert asyncio.run(restore_reconcile.covers(AFTER)) is covered


class _Recorded:
    """A ClickHouse client that records each statement it sends."""

    def __init__(self, key: str = "", parts: int = 0) -> None:
        self.key, self.parts = key, parts
        self.sent: list[tuple[str, dict[str, Any] | None, Any]] = []

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        return {"partition_key": self.key}

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        return [{"p": f"2026{m:04d}"} for m in range(self.parts)]

    async def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Any = None,
        external_data: Any = None,
    ) -> None:
        self.sent.append((sql, params, external_data))


def test_the_table_holds_loom_memorys_columns_a_json_one_as_its_text() -> None:
    class _Schema(_Recorded):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            assert params is not None
            if params["table"] == "memory":
                return [
                    {"name": c, "type": "JSON" if c == "value_json" else "String"}
                    for c in MEMORY_PERSISTED_COLS
                ]
            return [{"name": "ts", "type": "DateTime64(3)"}, {"name": "row_hash", "type": "String"}]

        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            return None  # no ledger: the configured engine

    ch = _Schema()
    scratch = asyncio.run(restore_backlog.create(ch))  # type: ignore[arg-type]
    assert "value_json String" in scratch.columns
    assert scratch.audit == ["ts DateTime64(3)", "row_hash String"]
    [(ddl, _, _)] = ch.sent
    assert ddl.startswith(f"CREATE TABLE {restore_backlog.TABLE} (")
    assert "audit Tuple(ts DateTime64(3), row_hash String), has_audit UInt8, head UInt8" in ddl
    assert ddl.endswith(
        "ENGINE = MergeTree ORDER BY (org, namespace, agent, user_id, session_id, memory_key, "
        "version) SETTINGS non_replicated_deduplication_window = 1000"
    )


def _republished(
    monkeypatch: pytest.MonkeyPatch, steps: list[Any], *, every_head: bool, fail: bool = False
) -> restore_backlog.Republished:
    scratch = restore_backlog.Scratch(["c String"], ["a String"])

    async def drop(ch: Any) -> None:
        steps.append("drop")

    async def create(ch: Any) -> restore_backlog.Scratch:
        steps.append("create")
        return scratch

    async def fill(ch: Any, columns: Any, sql: str, *args: Any) -> int:
        steps.append(("fill", sql, args))
        return 2

    async def publish(ch: Any, got: Any, *, model: str, owed: bool) -> int:
        assert got is scratch and model == "m"
        steps.append(("publish", owed))
        if fail:
            raise RuntimeError("ClickHouse refused")
        return 1

    class _Truncated:
        async def execute(self, sql: str) -> None:
            steps.append(sql)

    monkeypatch.setattr(settings, "memory_conflict_resolver_enabled", True)
    for name, fake in (("drop", drop), ("create", create), ("_fill", fill), ("publish", publish)):
        monkeypatch.setattr(restore_backlog, name, fake)
    republished = restore_backlog.republish(_Truncated(), AFTER, every_head=every_head, model="m")  # type: ignore[arg-type]
    return asyncio.run(republished)


def test_a_covered_window_is_streamed_once_its_stubs_owing_the_resolver(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps: list[Any] = []
    assert _republished(monkeypatch, steps, every_head=False) == restore_backlog.Republished(2, 1)
    assert steps == [
        "drop",
        "create",
        ("fill", restore_backlog._WINDOW, (START, AFTER)),
        ("publish", True),
        "drop",
    ]


def test_every_head_follows_the_window_its_stubs_owing_the_resolver_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps: list[Any] = []
    assert _republished(monkeypatch, steps, every_head=True) == restore_backlog.Republished(4, 2)
    assert steps == [
        "drop",
        "create",
        ("fill", restore_backlog._WINDOW, (START, AFTER)),
        ("publish", True),
        f"TRUNCATE TABLE {restore_backlog.TABLE}",
        ("fill", restore_backlog._HEADS, ()),
        ("publish", False),
        "drop",
    ]


def test_the_table_is_dropped_when_a_publish_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    steps: list[Any] = []
    with pytest.raises(RuntimeError):
        _republished(monkeypatch, steps, every_head=False, fail=True)
    assert steps[-2:] == [("publish", True), "drop"]


def test_a_stub_owing_the_resolver_carries_its_mark() -> None:
    owed = restore_backlog._params("m", owed=True)["mark"]
    assert datetime.fromtimestamp(owed, UTC) == OWED_MARK
    assert restore_backlog._params("m", owed=False)["mark"] is None


def test_the_copies_leave_out_a_revision_parked_owing_its_memory_row() -> None:
    """ClickHouse refused it before the restore too: one row it keeps refusing fails no
    reconcile, and `loom deliveries release` sends it."""
    for sql in (restore_backlog._WINDOW, restore_backlog._HEADS):
        assert "LEFT JOIN loom.memory_deliveries d" in sql and "AND NOT d.settled" in sql
        assert sql.rstrip().endswith(
            "WHERE NOT coalesce(d.lease_until = 'infinity' AND d.targets & 1 <> 0, false)"
        )


def test_a_sealed_row_is_opened_with_its_key_and_a_plain_one_passes_as_written() -> None:
    key = bytes(range(32))
    plain = b'{"value": "plain", "org": "o"}'
    sealed = json.dumps(seal_row({"value": "secret", "org": "o"}, key)).encode()
    data = plain + b"\x1f\n" + sealed + b"\x1f" + key.hex().encode() + b"\n"
    first, second = restore_backlog._opened(data).splitlines()
    assert first == plain
    assert json.loads(second) == {"value": "secret", "org": "o"}
    assert restore_backlog._opened(plain + b"\x1f\n") == plain + b"\n"
    with pytest.raises(RuntimeError, match="without its content key"):
        restore_backlog._opened(sealed + b"\x1f-\n")


def test_namespaces_are_batched_whole_by_rows_and_by_the_parameters_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(restore_backlog, "BATCH_ROWS", 10)
    counts = [("o", "a", 4), ("o", "b", 6), ("o", "c", 11), ("o", "d", 1)]

    class _Counts:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            return [{"org": o, "namespace": n, "n": c} for o, n, c in counts]

    batches = asyncio.run(restore_backlog._batches(_Counts()))  # type: ignore[arg-type]
    assert batches == [[("o", "a"), ("o", "b")], [("o", "c")], [("o", "d")]]
    monkeypatch.setattr(restore_backlog, "BATCH_ROWS", 100)
    monkeypatch.setattr(restore_backlog, "FIELD_BYTES", 30)
    batches = asyncio.run(restore_backlog._batches(_Counts()))  # type: ignore[arg-type]
    assert batches == [[("o", "a"), ("o", "b")], [("o", "c"), ("o", "d")]]


def test_a_boot_drops_only_a_table_a_run_left(monkeypatch: pytest.MonkeyPatch) -> None:
    for left in (None, {"left": 1}):
        ch = _Recorded()

        async def found(sql: str, params: Any = None, *, row: Any = left) -> Any:
            return row

        ch.query_one = found  # type: ignore[method-assign]
        asyncio.run(restore_backlog.drop_leftover(ch))  # type: ignore[arg-type]
        dropped = [(f"DROP TABLE IF EXISTS {restore_backlog.TABLE} SYNC", None, None)]
        assert ch.sent == (dropped if left else [])


def test_the_copy_is_inserted_in_chunks_of_whole_lines(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(restore_backlog, "CHUNK_BYTES", 10)
    copied: dict[str, Any] = {}

    class _Conn:
        async def copy_from_query(self, sql: str, *args: Any, output: Any, **kw: Any) -> None:
            copied.update(sql=sql, args=args, kw=kw)
            for piece in (b'{"a":1}\n{"b"', b':2}\n{"c":3}\n', b'{"d":44444444', b"}\n{}\n"):
                await output(piece)

    @contextlib.asynccontextmanager
    async def dedicated(**kw: Any) -> AsyncIterator[_Conn]:
        assert kw == {"session_class": "long"}
        yield _Conn()

    monkeypatch.setattr(pg, "dedicated", dedicated)
    sent: list[bytes] = []

    async def insert(data: bytes) -> None:
        sent.append(data)

    assert asyncio.run(restore_backlog._stream("SELECT 1", ("x",), insert)) == 5
    # A line longer than a chunk waits for its end.
    assert sent == [b'{"a":1}\n', b'{"b":2}\n{"c":3}\n', b'{"d":44444444}\n{}\n']
    assert copied["args"] == (dict(pg_memory.SPARSE_DEFAULTS), "x")
    assert copied["kw"] == {"format": "csv", "delimiter": "\x1f", "quote": "\x1e"}


def test_an_insert_carries_at_most_a_hundred_partitions(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _Recorded("toYYYYMM(created_at)", 250)
    asyncio.run(
        restore_backlog._insert(ch, "memory", ["org"], "SELECT org FROM t", {"a": 1}, stamps=None)  # type: ignore[arg-type]
    )
    assert [len(params["parts"]) for _, params, _ in ch.sent] == [100, 100, 50]  # type: ignore[index]
    sql, params, _ = ch.sent[0]
    assert sql == (
        "INSERT INTO loom.memory (org) SELECT * FROM (SELECT org FROM t) "
        "WHERE toString(toYYYYMM(created_at)) IN {parts:Array(String)}"
    )
    assert params is not None and params["a"] == 1


def test_an_unpartitioned_table_takes_one_insert_with_the_stamps_joined() -> None:
    ch = _Recorded()
    stamps = object()
    asyncio.run(
        restore_backlog._insert(ch, "memory", ["org"], "SELECT org FROM t", {}, stamps=stamps)  # type: ignore[arg-type]
    )
    [(sql, params, external)] = ch.sent
    assert sql.startswith("INSERT INTO loom.memory (org, ")
    assert "FROM (SELECT org FROM t) AS r INNER JOIN stamps AS s" in sql
    assert params == {} and external is stamps


def test_a_publish_sends_rows_documents_audit_rows_and_retirements_then_raises_the_stamps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The memory rows in one insert, then a batch's documents at a time: the copies of
    the documents ClickHouse holds of a head's content, then the stubs, each listing its
    partitions without the join."""
    calls: list[Any] = []
    batches = [[("o", "a"), ("o", "b")], [("o", "c")]]

    async def batched(ch: Any) -> list[list[tuple[str, str]]]:
        return batches

    async def stamped(ch: Any, got: Any) -> str:
        assert got == [("o", "a"), ("o", "b"), ("o", "c")]
        return "stamps"

    async def insert(
        ch: Any, table: str, columns: Any, select: str, params: Any, **kw: Any
    ) -> None:
        if table == "memory_embeddings":
            # A document is written under the model the caller serves, with its mark.
            assert params["model"] == "m" and params["mark"] is None
            assert kw["parts_of"] == restore_backlog._DOCUMENT_PARTS
        calls.append((table, select, params.get("batch"), kw.get("stamps")))

    async def audit(ch: Any, columns: Any) -> None:
        calls.append("audit")

    async def retire(ch: Any, got: Any, params: Any, stamps: Any) -> int:
        assert got == batches and stamps == "stamps"
        calls.append("retire")
        return 3

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[str]:
        yield "conn"

    async def raise_stamps(conn: Any, got: Any) -> None:
        calls.append(("stamps raised", conn, got))

    monkeypatch.setattr(restore_backlog, "_batches", batched)
    monkeypatch.setattr(restore_backlog, "_stamps", stamped)
    monkeypatch.setattr(restore_backlog, "_insert", insert)
    monkeypatch.setattr(restore_backlog, "placeholder_width", lambda table, column: 4)
    monkeypatch.setattr(restore_backlog, "_audit_rows", audit)
    monkeypatch.setattr(restore_backlog, "_retire", retire)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(write_stamps, "raise_stamps", raise_stamps)
    scratch = restore_backlog.Scratch([], [])
    published = restore_backlog.publish(object(), scratch, model="m", owed=False)  # type: ignore[arg-type]
    assert asyncio.run(published) == 3
    recopy, stubs = restore_backlog._RECOPY, restore_backlog._STUBS
    assert calls == [
        ("memory", restore_backlog._memory_select(), None, "stamps"),
        ("memory_embeddings", recopy, batches[0], "stamps"),
        ("memory_embeddings", stubs, batches[0], "stamps"),
        ("memory_embeddings", recopy, batches[1], "stamps"),
        ("memory_embeddings", stubs, batches[1], "stamps"),
        "audit",
        "retire",
        ("stamps raised", "conn", [("o", "a"), ("o", "b"), ("o", "c")]),
    ]


def test_a_head_gets_a_copy_of_the_document_of_its_content_at_an_older_version_else_a_stub() -> (
    None
):
    """A status change, a tag or a verification keeps the content: the document
    ClickHouse holds of it is copied at the head's version with the head's mirror columns
    and its own vector. A stub goes only where no document of the head's content is."""
    recopy, stubs = restore_backlog._RECOPY, restore_backlog._STUBS
    assert "h.status AS status" in recopy and "h.invalid_at AS invalid_at" in recopy
    assert "h.verified AS verified" in recopy and "h.version AS version" in recopy
    assert "e.embedding AS embedding" in recopy and "e.created_at AS created_at" in recopy
    assert "e.conflict_checked_at AS conflict_checked_at" in recopy
    assert "AND e.content_sha256 = h.content_sha256 WHERE e.version < h.version" in recopy
    assert "m.session_id, m.memory_key, m.content_sha256) NOT IN (SELECT" in stubs
    for sql in (recopy, stubs):
        assert "FROM loom.memory_embeddings FINAL PREWHERE" in sql
        assert "embedding_model = {model:String} AND tombstoned_at IS NULL" in sql


def test_heads_that_serve_no_document_retire_their_vectors_a_batch_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bare tombstone for each document below the head, an entity vector's copy with
    its tombstone for each created no later than the head's second, then the deleted
    decisions' records a namespace's keys at a time."""
    sent: list[Any] = []
    batches = [[("o", "a")], [("o", "b")]]

    class _Retire(_Recorded):
        async def query_all(self, sql: str, params: Any = None) -> Any:
            if "system.columns" in sql:
                return [{"name": "org", "type": "String"}, {"name": "tombstoned_at", "type": "x"}]
            return [{"org": "o", "namespace": "a", "keys": ["k2", "k1"]}]

        async def query_one(self, sql: str, params: Any = None) -> Any:
            assert params["unsearchable"]
            return {"n": 5}

    async def insert(
        ch: Any, table: str, columns: Any, select: str, params: Any, **kw: Any
    ) -> None:
        sent.append((table, select, params["batch"], kw["parts_of"]))

    async def writers(org: str, ns: str, keys: list[str], *, durable: bool) -> list[Any]:
        assert durable
        return [("k1", "a", "u", "-")]

    async def tombstone(org: str, ns: str, keys: list[str], **kw: Any) -> None:
        sent.append(("records", org, ns, keys, kw["live"]))

    monkeypatch.setattr(restore_backlog, "_insert", insert)
    monkeypatch.setattr(pg_memory, "live_decision_writers", writers)
    monkeypatch.setattr(restore_backlog, "tombstone_decision_records", tombstone)
    params = {"unsearchable": ["x"]}
    retired = restore_backlog._retire(_Retire(), batches, params, "stamps")  # type: ignore[arg-type]
    assert asyncio.run(retired) == 5
    entity = restore_backlog._entity_tombstones(["org", "tombstoned_at"])
    tombstones = restore_backlog._TOMBSTONES
    docs, entities = restore_backlog._DOCUMENT_PARTS, restore_backlog._ENTITY_PARTS
    assert sent == [
        ("memory_embeddings", tombstones, batches[0], docs),
        ("entity_vectors", entity, batches[0], entities),
        ("memory_embeddings", tombstones, batches[1], docs),
        ("entity_vectors", entity, batches[1], entities),
        ("records", "o", "a", ["k1", "k2"], [("k1", "a", "u", "-")]),
    ]
    assert "h.version AS version" in tombstones and "WHERE e.version < h.version" in tombstones
    assert "e.org AS org, now() AS tombstoned_at" in entity
    assert "WHERE e.created_at <= h.cutoff" in entity


def test_no_audit_row_queues_no_window_and_inserts_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    class _NoAudit(_Recorded):
        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            return {"n": 0, "first": None, "last": None}

    async def queued(*a: Any, **k: Any) -> None:
        raise AssertionError("no window to queue")

    from server.memory.store import pg_publish

    monkeypatch.setattr(pg_publish, "queue_late_windows", queued)
    ch = _NoAudit()
    asyncio.run(restore_backlog._audit_rows(ch, ["row_hash String"]))  # type: ignore[arg-type]
    assert ch.sent == []
