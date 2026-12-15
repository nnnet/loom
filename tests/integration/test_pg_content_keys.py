"""Under the Postgres authority a stored memory row may be sealed under its memory's content
key (storage-authority.md, "Content keys"): every reader serves the same answer from a
sealed head or revision as from a plain one, and an erasure page deletes the key of each
memory it leaves no row of, in its transaction."""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime
from typing import Any

import pytest

from server.core import pg
from server.erasure.store import consent, exports, steps_pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.app.use_guidance import procedure_status_for_row
from server.memory.domain.content_keys import SEALED, seal_row
from server.memory.store import pg_memory
from server.memory.store.reads import _GUIDANCE_COLUMNS
from tests.integration._eventually import eventually
from tests.integration._pg_database import own_database
from tests.integration.test_pg_head_readers import _READERS

pytestmark = pytest.mark.asyncio

KEY = ("o", "n", "a", "u1", "s1", "k")
OTHER = ("o", "n", "a", "u1", "s2", "j")
HIGH = ("o", "n", "a", "u2", "s1", "h")
PROCEDURE = ("o", "n", "a", "u1", "s1", "p")
MEMORY_ID = uuid.UUID("00000000-0000-4000-8000-000000000001")
OTHER_ID = uuid.UUID("00000000-0000-4000-8000-000000000002")
HIGH_ID = uuid.UUID("00000000-0000-4000-8000-000000000003")
PROCEDURE_ID = uuid.UUID("00000000-0000-4000-8000-000000000004")
CREATED = datetime(2026, 1, 2, 3, 4, 5)
SHA = "c" * 64


@pytest.fixture
async def dsn() -> AsyncIterator[str]:
    async with own_database() as d:
        yield d


@pytest.fixture
async def conn(dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    import asyncpg

    c = await asyncpg.connect(dsn)

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[Any]:
        async with c.transaction():
            yield c

    try:
        await pg.init_connection(c)
        monkeypatch.setattr(pg, "enabled", lambda: True)
        monkeypatch.setattr(pg, "fetch", c.fetch)
        monkeypatch.setattr(pg, "fetchrow", c.fetchrow)
        monkeypatch.setattr(pg, "transaction", transaction)
        monkeypatch.setattr(pg, "durable_transaction", transaction)
        await _memory(c, KEY, MEMORY_ID, seq=1, evidence="seen in the logs")
        await _memory(c, OTHER, OTHER_ID, seq=2, value="x" * 50, concepts=["c"])
        await _memory(c, HIGH, HIGH_ID, seq=3, sensitivity="high", entities=["Alice"])
        await _memory(
            c,
            PROCEDURE,
            PROCEDURE_ID,
            seq=4,
            memory_type="procedural",
            value_json='{"run_stats": {"total": 3}, "template": false}',
        )
        yield c
    finally:
        await c.close()


async def _memory(
    conn: Any, key: tuple[str, ...], memory_id: uuid.UUID, *, seq: int, **over: Any
) -> None:
    """A head, its revision and its journal row as a commit stores them, with a delivery
    pointing at that row, parked or due."""
    org, namespace, agent, user_id, session_id, memory_key = key
    row = pg_memory.sparse_row(
        pg_memory.encode_row(
            {
                **dict(
                    zip(("org", "namespace", "agent", "user_id", "session_id"), key, strict=False)
                ),
                "memory_key": memory_key,
                "memory_id": str(memory_id),
                "memory_type": "semantic",
                "value": f"value of {memory_key}",
                "value_json": "{}",
                "confidence": 0.9,
                "version": 3,
                "actor": "user:a",
                "source_class": "user",
                "content_sha256": SHA,
                "created_at": CREATED,
                "updated_at": CREATED,
                **over,
            }
        )
    )
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, 3, $8, $9, $10)",
        *key,
        memory_id,
        seq,
        SHA,
        row,
    )
    await conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) "
        "VALUES ($1, $2, $3, $4, $5, 3, $6, 'user:a', 'user', $7, '{}'::jsonb)",
        org,
        namespace,
        seq,
        user_id,
        memory_id,
        SHA,
        row,
    )
    committed_at = await conn.fetchval("SELECT now()")
    await conn.execute(
        f"INSERT INTO loom.memory_journal ({pg_memory.JOURNAL_COLUMNS}) VALUES "
        "($1, $2, $3, $4, $5, $6, $7, $8, $9, 3, $10, 'user:a', 'user', '', $11)",
        org,
        namespace,
        seq,
        committed_at,
        user_id,
        agent,
        session_id,
        memory_key,
        memory_id,
        SHA,
        {"row": pg_memory.slim_row(row), "audit": {}},
    )
    # The first memory's delivery is parked, the others' are due.
    lease = "'infinity'" if seq == 1 else "now() - interval '1 second'"
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        f"fenced_until, committed_at) VALUES ($1, $2, $3, $4, {lease}, now(), $5)",
        org,
        namespace,
        seq,
        pg_memory.MEMORY_ROW,
        committed_at,
    )


async def _seal(conn: Any) -> None:
    """Every head's, revision's and journal row's row sealed under a new key of its memory;
    a cleared revision holds none."""
    memories = await conn.fetch(
        "SELECT org, namespace, memory_id FROM loom.memory_current "
        "UNION SELECT org, namespace, memory_id FROM loom.memory_revisions"
    )
    for m in memories:
        key = os.urandom(32)
        await conn.execute(
            "INSERT INTO loom.content_keys (org, namespace, key_id, key) VALUES ($1, $2, $3, $4)",
            m["org"],
            m["namespace"],
            m["memory_id"],
            key,
        )
        for table, pk in (("memory_current", "memory_key"), ("memory_revisions", "seq")):
            for r in await conn.fetch(
                f"SELECT {pk} AS pk, row FROM loom.{table} "
                "WHERE org = $1 AND namespace = $2 AND memory_id = $3 AND row IS NOT NULL",
                m["org"],
                m["namespace"],
                m["memory_id"],
            ):
                await conn.execute(
                    f"UPDATE loom.{table} SET row = $4 "
                    f"WHERE org = $1 AND namespace = $2 AND {pk} = $3",
                    m["org"],
                    m["namespace"],
                    r["pk"],
                    seal_row(r["row"], key),
                )
        for r in await conn.fetch(
            "SELECT seq, committed_at, payload->'row' AS row FROM loom.memory_journal "
            "WHERE org = $1 AND namespace = $2 AND memory_id = $3",
            m["org"],
            m["namespace"],
            m["memory_id"],
        ):
            await conn.execute(
                "UPDATE loom.memory_journal SET payload = jsonb_set(payload, '{row}', $5::jsonb) "
                "WHERE org = $1 AND namespace = $2 AND seq = $3 AND committed_at = $4",
                m["org"],
                m["namespace"],
                r["seq"],
                r["committed_at"],
                seal_row(r["row"], key),
            )
    plain = await conn.fetchval(
        f"SELECT count(*) FROM loom.memory_current WHERE NOT row ? '{SEALED}' OR row ? 'value'"
    )
    assert plain == 0


async def _same_when_sealed(conn: Any, read: Callable[[], Awaitable[Any]]) -> Any:
    plain = await read()
    assert plain
    await _seal(conn)
    assert await read() == plain
    return plain


async def _claimed(conn: Any) -> list[dict[str, Any]]:
    claimed = await pg_memory.claim_due(10, refused=[])
    # Due again, for the read after the seal.
    await conn.execute(
        "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 s' "
        "WHERE lease_until <> 'infinity'"
    )
    return sorted((c.row for c in claimed), key=lambda r: r["memory_key"])


async def _locked(conn: Any) -> dict[Any, dict[str, Any]]:
    async with conn.transaction():
        _generations, heads = await pg_memory._judge(conn, [], [KEY, OTHER])
        return heads


async def _captured(conn: Any, monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    captured: list[dict[str, Any]] = []

    class _Policy:
        async def record_postgres(self, _conn: Any, rows: Any, **_scope: Any) -> list[Any]:
            captured.extend(dict(r) for r in rows)
            return []

        async def insert_clickhouse(self, _ch: Any, rows: Any) -> None:
            assert rows == []

    monkeypatch.setattr(consent, "_policy", _Policy())
    ids = [MEMORY_ID, OTHER_ID]
    async with conn.transaction():
        await steps_pg._capture_history(
            conn,
            steps_pg._page_where("r."),
            steps_pg._page_where(""),
            ["o", ["n", "n"], ids],
            None,
        )
    return sorted(captured, key=lambda r: (r["memory_key"], "version" in r, str(r)))


_CONTENT_READERS: dict[str, Callable[[Any, pytest.MonkeyPatch], Awaitable[Any]]] = {
    **{
        f"head reader {name}": (lambda c, _m, read=read: read(c)) for name, read in _READERS.items()
    },
    "heads_by_keys within max_value_chars": lambda c, _m: pg_memory.heads_by_keys(
        [KEY, OTHER], max_value_chars=20
    ),
    "parked_heads": lambda c, _m: pg_memory.parked_heads("o", None, after=None, limit=10),
    "high_entities_by_ids": lambda c, _m: pg_memory.high_entities_by_ids(
        "o", "n", [str(HIGH_ID), str(MEMORY_ID)]
    ),
    "heads_at_values": lambda c, _m: pg_memory.heads_at_values(
        "o", "n", [(str(HIGH_ID), SHA), (str(MEMORY_ID), SHA)]
    ),
    "chunk_heads": lambda c, _m: pg_memory.chunk_heads(
        "o", [("n", "a", "u1", "k"), ("n", "a", "u2", "h")], servable=False
    ),
    "revisions_since": lambda c, _m: pg_memory.revisions_since("o", "n", 0, 10),
    "claim_due": lambda c, _m: _claimed(c),
    "the commit's locked heads": lambda c, _m: _locked(c),
    "export_memory_heads": lambda c, _m: exports.export_memory_heads(
        "o", "namespace", "n", include_tombstoned=False, limit=10
    ),
    "the erasure's history capture": _captured,
}


@pytest.mark.parametrize("reader", sorted(_CONTENT_READERS))
async def test_a_reader_serves_the_same_answer_from_a_sealed_row(
    conn: Any, monkeypatch: pytest.MonkeyPatch, reader: str
) -> None:
    await _same_when_sealed(conn, lambda: _CONTENT_READERS[reader](conn, monkeypatch))


async def test_a_value_length_filter_reads_a_sealed_heads_value_len(conn: Any) -> None:
    async def within() -> set[str]:
        heads = await pg_memory.heads_by_keys([KEY, OTHER], max_value_chars=20)
        return {h["memory_key"] for h in heads.values()}

    assert await _same_when_sealed(conn, within) == {"k"}


async def test_a_revision_read_from_history_opens_its_sealed_row(conn: Any) -> None:
    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None
    read = [pg_memory._hydrate(head)]

    async def at() -> dict[tuple[str, int], Any]:
        return await pg_memory.revisions_at("o", "n", read)

    found = await _same_when_sealed(conn, at)
    assert found[(str(MEMORY_ID), 3)].value == "value of k"


async def test_a_sealed_procedure_classifies_as_a_plain_one(conn: Any) -> None:
    async def status() -> str:
        heads = await pg_memory.guidance_heads([PROCEDURE], _GUIDANCE_COLUMNS)
        return procedure_status_for_row(heads[PROCEDURE] | {"memory_type": "procedural"})

    assert await _same_when_sealed(conn, status) == "exercised"


async def test_a_redaction_clears_a_sealed_row_as_a_plain_one(conn: Any) -> None:
    await _seal(conn)
    await pg_memory.redact(
        KEY,
        str(MEMORY_ID),
        3,
        when=CREATED,
        reason_blob="",
        head=(str(MEMORY_ID), 3),
        delivered=[],
        profiles=[],
    )
    for table, column in (
        ("memory_current", "row"),
        ("memory_revisions", "row"),
        ("memory_journal", "payload->'row'"),
    ):
        row = await conn.fetchval(
            f"SELECT {column} FROM loom.{table} WHERE org = 'o' AND memory_id = $1", MEMORY_ID
        )
        assert SEALED not in row and "value_len" not in row
        assert row["value"] == pg_memory.REDACTED_VALUE and row["evidence"] == ""
    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None and head["value"] == pg_memory.REDACTED_VALUE


async def test_a_sealed_row_read_without_its_key_fails(conn: Any) -> None:
    await _seal(conn)
    await conn.execute("DELETE FROM loom.content_keys WHERE key_id = $1", MEMORY_ID)
    with pytest.raises(RuntimeError, match="without its content key"):
        await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)


@pytest.mark.parametrize("reader", ["heads_on_connection", "_judge"])
async def test_a_locked_read_that_waited_on_a_sealing_commit_opens_its_row(
    conn: Any, dsn: str, reader: str
) -> None:
    """A row lock that waits on the commit that seals a head and inserts its key returns
    the sealed row, whose key the statement's snapshot, taken before that commit, lacks."""
    import asyncpg

    async def read() -> dict[Any, dict[str, Any]]:
        if reader == "heads_on_connection":
            return await pg_memory.heads_on_connection(conn, [KEY], lock=True)
        _generations, heads = await pg_memory._judge(conn, [], [KEY])
        return heads

    plain = await read()
    writer = await asyncpg.connect(dsn)
    try:
        await pg.init_connection(writer)
        key = os.urandom(32)
        sealing = writer.transaction()
        await sealing.start()
        row = await writer.fetchval(
            "SELECT row FROM loom.memory_current WHERE org = 'o' AND memory_id = $1", MEMORY_ID
        )
        await writer.execute(
            "UPDATE loom.memory_current SET row = $2 WHERE org = 'o' AND memory_id = $1",
            MEMORY_ID,
            seal_row(row, key),
        )
        await writer.execute(
            "INSERT INTO loom.content_keys (org, namespace, key_id, key) VALUES ('o', 'n', $1, $2)",
            MEMORY_ID,
            key,
        )
        async with conn.transaction():
            reading = asyncio.create_task(read())
            await eventually(
                lambda: writer.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)",
                    conn.get_server_pid(),
                ),
                max_wait=10,
                interval=0.01,
                description="the read waits for the sealing commit's row lock",
            )
            await sealing.commit()
            heads = await asyncio.wait_for(reading, 10)
    finally:
        await writer.close()
    assert heads == plain


async def _keys(conn: Any) -> set[tuple[str, uuid.UUID]]:
    rows = await conn.fetch("SELECT namespace, key_id FROM loom.content_keys")
    return {(r["namespace"], r["key_id"]) for r in rows}


@pytest.fixture
def erase(conn: Any, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Awaitable[None]]:
    """Runs an erasure's pages on `conn`; the history capture, which a user's scope also
    sends to ClickHouse, is the readers' case above."""

    async def no_capture(*_args: Any) -> None:
        return None

    monkeypatch.setattr(steps_pg, "_capture_history", no_capture)

    async def run(names: list[str], user_id: str | None, on: Any = conn) -> None:
        last = False
        while not last:
            _, _, last = await steps_pg._erase_page(on, "o", names, user_id, 1000)

    return run


async def test_a_namespace_erasure_deletes_its_keys_and_spares_a_restored_copys(
    conn: Any, erase: Callable[..., Awaitable[None]]
) -> None:
    # A namespace restored from this one keeps the memory id, under a key of its own.
    copy = ("o", "copy", "a", "u1", "s1", "k")
    await _memory(conn, copy, MEMORY_ID, seq=1)
    await _seal(conn)
    await erase(["n"], None)
    assert await _keys(conn) == {("copy", MEMORY_ID)}
    head = await pg_memory.head_by_key(copy, scope=WHOLE_NAMESPACE)
    assert head is not None and head["value"] == "value of k"


async def test_a_user_erasure_keeps_the_key_another_identitys_row_holds(
    conn: Any, erase: Callable[..., Awaitable[None]]
) -> None:
    # Another user's head of the first memory, which the first user's erasure leaves.
    theirs = ("o", "n", "a", "u3", "s1", "k")
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "SELECT org, namespace, agent, 'u3', session_id, memory_key, memory_id, version, 9, "
        "content_sha256, row FROM loom.memory_current WHERE memory_id = $1",
        MEMORY_ID,
    )
    await _seal(conn)
    await erase([], "u1")
    assert await _keys(conn) == {("n", MEMORY_ID), ("n", HIGH_ID)}
    head = await pg_memory.head_by_key(theirs, scope=WHOLE_NAMESPACE)
    assert head is not None and head["value"] == "value of k"


class _StopAfterKeys(Exception):
    pass


class _StopsAfterKeys:
    """`conn`, failing its transaction right after the page's key delete."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self.seen: set[tuple[str, uuid.UUID]] | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    async def execute(self, sql: str, *args: Any) -> Any:
        done = await self._conn.execute(sql, *args)
        if sql == steps_pg.DELETE_CONTENT_KEYS_SQL:
            self.seen = await _keys(self._conn)
            raise _StopAfterKeys
        return done


async def test_an_erasure_page_deletes_the_keys_in_its_transaction(
    conn: Any, erase: Callable[..., Awaitable[None]]
) -> None:
    await _seal(conn)
    before = await _keys(conn)
    stopping = _StopsAfterKeys(conn)
    with pytest.raises(_StopAfterKeys):
        await erase(["n"], None, on=stopping)
    # Gone inside the page's transaction, back with its rollback.
    assert stopping.seen == set()
    assert await _keys(conn) == before
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_current") == 4
