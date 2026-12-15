"""Under the Postgres authority a stored memory row is sealed under its memory's content key
(storage-authority.md, "Content keys"): a commit stores its rows sealed under a key
Postgres made, every reader serves the content sealed in a head or revision, a redaction
stores the cleared values sealed, an erasure page deletes the key of each memory it leaves
no row of, in its transaction, and the rewrite after it leaves no page holding the key; the
boot seals the rows stored plain once and leaves no page holding their content."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import os
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from datetime import datetime
from typing import Any

import pytest

from server.core import pg
from server.core.seal import SEALED
from server.erasure.store import consent, exports, steps_pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.app.use_guidance import procedure_status_for_row
from server.memory.domain.sealed_memory import seal_row
from server.memory.store import pg_memory
from server.memory.store.reads import _GUIDANCE_COLUMNS
from tests.integration._eventually import eventually
from tests.integration._pg_database import own_database
from tests.integration._stored_memory import seal_as_boot, stored_rows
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
PROCEDURE_BODY = '{"run_stats": {"total": 3}, "template": false}'


@pytest.fixture
async def dsn() -> AsyncIterator[str]:
    """A database its role owns, which is no superuser, as on a managed service."""
    async with own_database(owner=True) as d:
        yield d


@pytest.fixture
async def plain(dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """A session with four memories stored plain, as a build before content keys stored
    them, which no reader opens until the boot seals them."""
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
            value_json=PROCEDURE_BODY,
        )
        yield c
    finally:
        await c.close()


@pytest.fixture
async def conn(plain: Any) -> Any:
    """The four memories sealed as the boot seals them, each under a key Postgres made."""
    assert await seal_as_boot(plain) == 8
    return plain


async def _memory(
    conn: Any, key: tuple[str, ...], memory_id: uuid.UUID, *, seq: int, **over: Any
) -> None:
    """A head and its revision as a commit stores them, with a delivery parked or due."""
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
    # The first memory's delivery is parked, the others' are due.
    lease = "'infinity'" if seq == 1 else "now() - interval '1 second'"
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        f"fenced_until) VALUES ($1, $2, $3, $4, {lease}, now())",
        org,
        namespace,
        seq,
        pg_memory.MEMORY_ROW,
    )


# Text of the four memories, which no stored row holds plain once they are sealed.
_TEXT = ("value of k", "seen in the logs", "value of h", "Alice", "xxxxxxxxxx", "run_stats")
# The content each memory's rows hold sealed, by memory id: the fields the fixture set, and
# the rest at their defaults, which a sparse row leaves out.
_DEFAULTS = {"value_json": "{}", "evidence": "", "entities": [], "concepts": []}
_CONTENT = {
    str(MEMORY_ID): {"value": "value of k", "evidence": "seen in the logs"},
    str(OTHER_ID): {"value": "x" * 50, "concepts": ["c"]},
    str(HIGH_ID): {"value": "value of h", "entities": ["Alice"]},
    str(PROCEDURE_ID): {"value": "value of p", "value_json": PROCEDURE_BODY},
}
# The content fields a reader serves where it serves fewer than a row's (a value read as
# `value_text`); the others serve every one.
_SERVED = {
    "parked_heads": ("value_text",),
    "export_memory_heads": ("value",),
    "heads_at_values": ("entities",),
    "head reader guidance_heads": (),
}
# The whole answer of a reader whose rows name no memory id.
_ANSWERS = {
    "chunk_heads": {
        ("n", "a", "u1", "k"): [("value of k", "semantic")],
        ("n", "a", "u2", "h"): [("value of h", "semantic")],
    },
    "high_entities_by_ids": {str(HIGH_ID): ["Alice"]},
    # A procedure's whole body, opened; another head's row is not.
    "guidance_heads of a procedure": {KEY: None, PROCEDURE: PROCEDURE_BODY},
}


def _rows(answer: Any) -> Iterator[Mapping[str, Any]]:
    """Every row of a read's answer that names a memory id: a mapping, a model, a dataclass
    or a named tuple, at any depth."""
    if hasattr(answer, "model_dump"):
        answer = answer.model_dump()
    elif dataclasses.is_dataclass(answer) and not isinstance(answer, type):
        answer = dataclasses.asdict(answer)
    elif hasattr(answer, "_asdict"):
        answer = answer._asdict()
    if isinstance(answer, Mapping):
        if "memory_id" in answer:
            yield answer
        for value in answer.values():
            yield from _rows(value)
    elif isinstance(answer, list | tuple):
        for value in answer:
            yield from _rows(value)


def _assert_opened(reader: str, answer: Any) -> None:
    """A read's answer serves each memory's content as its rows hold it sealed, field by
    field: a field the fixture set is served at its value, and one at its default may be
    left out."""
    if reader in _ANSWERS:
        assert answer == _ANSWERS[reader], (reader, answer)
        return
    rows = list(_rows(answer))
    assert rows, (reader, answer)
    for row in rows:
        written = _CONTENT[str(row["memory_id"])]
        content = {**_DEFAULTS, **written}
        for field in _SERVED.get(reader, ("value", *_DEFAULTS)):
            name = "value" if field == "value_text" else field
            if name in written or field in row:
                assert row[field] == content[name], (reader, row["memory_id"], field, row)


async def _claimed(conn: Any) -> list[dict[str, Any]]:
    claimed = await pg_memory.claim_due(10, refused=[])
    # Due again, for the read after the seal.
    await conn.execute(
        "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 s' "
        "WHERE lease_until <> 'infinity'"
    )
    return sorted((c.row for c in claimed), key=lambda r: r["memory_key"])


async def _claimed_from_head(conn: Any) -> list[dict[str, Any]]:
    """The claim of a delivery whose revision's payload was cleared: it sends the head's
    row, opened with the key it reads through the revision."""
    await conn.execute("UPDATE loom.memory_revisions SET row = NULL WHERE seq = 1")
    await conn.execute(
        "UPDATE loom.memory_deliveries SET lease_until = now() - interval '1 s' WHERE seq = 1"
    )
    claimed = await pg_memory.claim_due(10, refused=[], scope=("o", "n"), seqs=[1])
    return [c.row for c in claimed]


async def _procedure_fields() -> dict[Any, Any]:
    heads = await pg_memory.guidance_heads([KEY, PROCEDURE], _GUIDANCE_COLUMNS)
    return {key: head.get("procedure_fields") for key, head in heads.items()}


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
    "guidance_heads of a procedure": lambda c, _m: _procedure_fields(),
    "claim_due": lambda c, _m: _claimed(c),
    "claim_due of a cleared revision": lambda c, _m: _claimed_from_head(c),
    "the commit's locked heads": lambda c, _m: _locked(c),
    "export_memory_heads": lambda c, _m: exports.export_memory_heads(
        "o", "namespace", "n", include_tombstoned=False, limit=10
    ),
    "the erasure's history capture": _captured,
}


@pytest.mark.parametrize("reader", sorted(_CONTENT_READERS))
async def test_a_reader_serves_the_content_sealed_in_its_rows(
    conn: Any, monkeypatch: pytest.MonkeyPatch, reader: str
) -> None:
    stored = await conn.fetch("SELECT row::text FROM loom.memory_current")
    assert not any(c in r["row"] for r in stored for c in _TEXT)
    _assert_opened(reader, await _CONTENT_READERS[reader](conn, monkeypatch))


async def test_a_reader_refuses_a_row_stored_plain(plain: Any) -> None:
    """The boot seals every row stored plain before anything serves; a read of one fails."""
    with pytest.raises(RuntimeError, match="a row stored plain was read; the boot seal"):
        await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)


async def test_a_value_length_filter_reads_a_sealed_heads_value_len(conn: Any) -> None:
    heads = await pg_memory.heads_by_keys([KEY, OTHER], max_value_chars=20)
    assert {h["memory_key"] for h in heads.values()} == {"k"}


async def test_a_revision_read_from_history_opens_its_sealed_row(conn: Any) -> None:
    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None
    found = await pg_memory.revisions_at("o", "n", [pg_memory._hydrate(head)])
    assert found[(str(MEMORY_ID), 3)].value == "value of k"


async def test_a_sealed_procedure_classifies_from_its_opened_body(conn: Any) -> None:
    heads = await pg_memory.guidance_heads([PROCEDURE], _GUIDANCE_COLUMNS)
    status = procedure_status_for_row(heads[PROCEDURE] | {"memory_type": "procedural"})
    assert status == "exercised"


async def test_a_redaction_stores_the_cleared_values_sealed(conn: Any) -> None:
    await pg_memory.redact(
        KEY, str(MEMORY_ID), 3, when=CREATED, reason_blob="", head=(str(MEMORY_ID), 3)
    )
    for table in ("memory_current", "memory_revisions"):
        row = await conn.fetchval(
            f"SELECT row FROM loom.{table} WHERE org = 'o' AND memory_id = $1", MEMORY_ID
        )
        assert SEALED in row and "value" not in row and "seen in the logs" not in str(row)
        assert row["value_len"] == len(pg_memory.REDACTED_VALUE)
        (opened,) = await stored_rows(conn, table, "org = 'o' AND memory_id = $1", MEMORY_ID)
        assert opened["row"]["value"] == pg_memory.REDACTED_VALUE
        assert opened["row"]["evidence"] == "" and opened["row"]["redacted_at"]
    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None and head["value"] == pg_memory.REDACTED_VALUE
    # The other memories keep their content.
    other = await pg_memory.head_by_key(OTHER, scope=WHOLE_NAMESPACE)
    assert other is not None and other["value"] == "x" * 50


async def test_a_sealed_row_read_without_its_key_fails(conn: Any) -> None:
    await conn.execute("DELETE FROM loom.content_keys WHERE key_id = $1", MEMORY_ID)
    with pytest.raises(RuntimeError, match="without its content key"):
        await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)


@pytest.mark.parametrize("reader", ["heads_on_connection", "_judge"])
async def test_a_locked_read_that_waited_on_a_sealing_commit_opens_its_row(
    conn: Any, dsn: str, reader: str
) -> None:
    """A row lock that waits on the commit that writes a new memory at the key, sealed
    under a key it inserts, returns the sealed row, whose key the statement's snapshot,
    taken before that commit, lacks."""
    import asyncpg

    async def read() -> dict[Any, dict[str, Any]]:
        if reader == "heads_on_connection":
            return await pg_memory.heads_on_connection(conn, [KEY], lock=True)
        _generations, heads = await pg_memory._judge(conn, [], [KEY])
        return heads

    before = await read()
    new_id = uuid.uuid4()
    writer = await asyncpg.connect(dsn)
    try:
        await pg.init_connection(writer)
        key = os.urandom(32)
        sealing = writer.transaction()
        await sealing.start()
        (stored,) = await stored_rows(writer, "memory_current", "memory_id = $1", MEMORY_ID)
        row = {**stored["row"], "memory_id": str(new_id)}
        await writer.execute(
            "UPDATE loom.memory_current SET memory_id = $2, row = $3 "
            "WHERE org = 'o' AND memory_id = $1",
            MEMORY_ID,
            new_id,
            seal_row(row, key),
        )
        await writer.execute(
            "INSERT INTO loom.content_keys (org, namespace, key_id, key) VALUES ('o', 'n', $1, $2)",
            new_id,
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
    assert heads[KEY] == {**before[KEY], "memory_id": str(new_id)}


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
    await seal_as_boot(conn)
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
        if sql == steps_pg._DELETE_KEYS:
            self.seen = await _keys(self._conn)
            raise _StopAfterKeys
        return done


async def test_an_erasure_page_deletes_the_keys_in_its_transaction(
    conn: Any, erase: Callable[..., Awaitable[None]]
) -> None:
    before = await _keys(conn)
    stopping = _StopsAfterKeys(conn)
    with pytest.raises(_StopAfterKeys):
        await erase(["n"], None, on=stopping)
    # Gone inside the page's transaction, back with its rollback.
    assert stopping.seen == set()
    assert await _keys(conn) == before
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_current") == 4


async def _commit(conn: Any, row: dict[str, Any]) -> None:
    from server.memory.store.pg_publish import audit_row_for

    # The fixture's revisions took seqs 1 to 4.
    await conn.execute(
        "INSERT INTO loom.scope_generations (org, scope, generation) VALUES ('o', 'n', 4) "
        "ON CONFLICT DO NOTHING"
    )
    await pg_memory.commit_versions(
        [row], [audit_row_for(row, request_id="", writer="")], writer="human:test", rules={}
    )


async def test_a_commit_stores_its_rows_sealed_under_a_key_postgres_made(conn: Any) -> None:
    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None
    before = await _keys(conn)
    # A new memory under the key, which has no content key yet.
    new_id = uuid.uuid4()
    await _commit(
        conn, {**head, "memory_id": str(new_id), "value": "the written value", "version": 4}
    )
    stored = await conn.fetch(
        "SELECT row FROM loom.memory_current WHERE memory_id = $1 "
        "UNION ALL SELECT row FROM loom.memory_revisions WHERE memory_id = $1",
        new_id,
    )
    assert len(stored) == 2
    assert all(SEALED in r["row"] and "value" not in r["row"] for r in stored)
    key = await conn.fetchval("SELECT key FROM loom.content_keys WHERE key_id = $1", new_id)
    assert len(key) == 32
    written = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert written is not None and written["value"] == "the written value"
    # The memory's next commit seals under the same key.
    await _commit(conn, {**written, "value": "written again", "version": 5})
    assert await _keys(conn) == {*before, ("n", new_id)}


async def _pages_holding(admin: Any, table: str, needle: bytes) -> int:
    """How many heap pages of `table` hold `needle`, live or in a dead row (pageinspect,
    which a superuser reads)."""
    await admin.execute("CREATE EXTENSION IF NOT EXISTS pageinspect")
    return int(
        await admin.fetchval(
            "SELECT count(*) FROM generate_series(0, pg_relation_size($1::regclass) "
            "/ current_setting('block_size')::int - 1) AS b "
            "WHERE position($2::bytea IN get_raw_page($1::text, b::int)) > 0",
            table,
            needle,
        )
    )


@pytest.fixture
async def admin(dsn: str) -> AsyncIterator[Any]:
    """A superuser's session on the test's database, which its role owns."""
    import asyncpg

    from tests.integration._pg_database import with_database

    name = dsn.rsplit("/", 1)[-1]
    session = await asyncpg.connect(with_database(os.environ["LOOM_PG_DSN"], name))
    try:
        yield session
    finally:
        await session.close()


@pytest.fixture
async def repacking(admin: Any, dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """`pg_repack` against the test's database as its owner, which is no superuser, with
    the grants postgres.md names, and the rewrite's session on it."""
    import asyncpg

    from server.settings import settings

    role = await admin.fetchval(
        "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = current_database()"
    )
    await admin.execute("CREATE EXTENSION IF NOT EXISTS pg_repack")
    await admin.execute(f'GRANT USAGE, CREATE ON SCHEMA repack TO "{role}"')
    await admin.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA repack TO "{role}"')
    monkeypatch.setattr(settings, "pg_dsn", dsn)

    @contextlib.asynccontextmanager
    async def dedicated(**_kw: Any) -> AsyncIterator[Any]:
        session = await asyncpg.connect(dsn)
        try:
            yield session
        finally:
            await session.close()

    monkeypatch.setattr(pg, "dedicated", dedicated)


async def _key_partition(conn: Any) -> tuple[str, int]:
    """The test org's key partition and its oid."""
    from server.erasure.store import key_rewrite

    part = f"loom.content_keys_{await conn.fetchval(key_rewrite._PARTITION, 'o')}"
    return part, await conn.fetchval("SELECT $1::regclass::oid", part)


async def test_after_an_erasure_and_its_rewrite_no_page_holds_the_key(
    conn: Any,
    admin: Any,
    repacking: None,
    erase: Callable[..., Awaitable[None]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.store import key_rewrite, mutations, pg_ledger

    head = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert head is not None
    await _commit(conn, {**head, "value": "the written value", "version": 4})
    key = bytes(
        await conn.fetchval("SELECT key FROM loom.content_keys WHERE key_id = $1", MEMORY_ID)
    )
    part, _ = await _key_partition(conn)
    monkeypatch.setattr(pg, "fetchval", conn.fetchval)
    sagas = {}
    for scope in ("empty", "n"):
        sagas[scope] = str(uuid.uuid4())
        await conn.execute(
            "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
            "VALUES ('o', $1, 'namespace', $2, now())",
            uuid.UUID(sagas[scope]),
            scope,
        )
        with mutations.saga_scope(sagas[scope]):
            await erase([scope], None)
    # The saga whose page deleted a key is marked in that page's transaction; one with
    # no ledger row counts as having deleted one.
    assert not await pg_ledger.keys_deleted("o", sagas["empty"])
    assert await pg_ledger.keys_deleted("o", sagas["n"])
    assert await pg_ledger.keys_deleted("o", str(uuid.uuid4()))
    assert await _keys(conn) == set()
    # Deleted, the key is still in the partition's dead row.
    assert await _pages_holding(admin, part, key) == 1
    await key_rewrite.rewrite("o")
    assert await _pages_holding(admin, part, key) == 0
    assert await conn.fetchval("SELECT count(*) FROM loom.content_key_rewrites") == 1


async def _activity(admin: Any, where: str) -> bool:
    """Whether a session matches `where` now: pg_stat_activity is read once a transaction
    unless its snapshot is cleared."""
    await admin.execute("SELECT pg_stat_clear_snapshot()")
    return bool(await admin.fetchval(f"SELECT count(*) FROM pg_stat_activity WHERE {where}"))


async def _repack_running(admin: Any) -> bool:
    return await _activity(admin, "application_name = 'pg_repack'")


async def _left_on(admin: Any, part: str, oid: int) -> list[str]:
    """What a pg_repack of `part` made that is still there."""
    return [
        r["what"]
        for r in await admin.fetch(
            "SELECT tgname::text AS what FROM pg_trigger WHERE tgrelid = $1::regclass "
            "AND tgname = 'repack_trigger' UNION ALL SELECT relname::text FROM pg_class "
            "WHERE relnamespace = 'repack'::regnamespace AND relname IN ($2, $3)",
            part,
            f"log_{oid}",
            f"table_{oid}",
        )
    ]


async def _until(check: Callable[[], Awaitable[bool]]) -> None:
    for _ in range(300):
        if await check():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("never happened")


async def test_two_rewrites_of_one_partition_both_finish(
    conn: Any, admin: Any, repacking: None, caplog: pytest.LogCaptureFixture
) -> None:
    """The second caller asks before the first's pg_repack takes its snapshot. Waiting in
    pg_advisory_lock it would hold a transaction open, which that pg_repack waits for
    before its swap while its caller holds the lock: neither would finish."""
    from server.erasure.store import key_rewrite

    caplog.set_level(logging.INFO, logger=key_rewrite.__name__)
    part, _ = await _key_partition(conn)
    async with admin.transaction():
        # pg_repack tries its first lock again and again while this holds the partition.
        await admin.execute(f"SELECT count(*) FROM {part}")
        first = asyncio.ensure_future(key_rewrite.rewrite("o"))
        await _until(lambda: _repack_running(admin))
        second = asyncio.ensure_future(key_rewrite.rewrite("o"))
        await _until(lambda: _asks_for_the_partition(admin))
    # It takes the lock now, then its snapshot, with the second caller in it.
    await asyncio.wait_for(asyncio.gather(first, second), 60)
    # The second asked after the first began, so it ran a rewrite of its own.
    assert sum("rewritten" in r.getMessage() for r in caplog.records) == 2


async def _asks_for_the_partition(admin: Any) -> bool:
    """A caller has asked for the partition's lock and not got it."""
    return await _activity(admin, "query LIKE '%advisory_lock($1, $2)'")


async def test_a_cut_off_rewrite_interrupts_its_pg_repack_which_leaves_nothing(
    conn: Any, admin: Any, repacking: None
) -> None:
    from server.erasure.store import key_rewrite

    part, oid = await _key_partition(conn)
    # An open transaction keeps pg_repack waiting after its copy, its trigger in place.
    async with admin.transaction():
        await admin.execute("SELECT txid_current()")
        run = asyncio.ensure_future(key_rewrite.rewrite("o"))
        await _until(lambda: _has_trigger(admin, part))
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        assert not await _repack_running(admin)
        assert await _left_on(admin, part, oid) == []


async def _has_trigger(admin: Any, part: str) -> bool:
    return bool(
        await admin.fetchval(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid = $1::regclass "
            "AND tgname = 'repack_trigger'",
            part,
        )
    )


async def test_a_rewrite_drops_what_a_killed_pg_repack_left(
    conn: Any, admin: Any, dsn: str, repacking: None
) -> None:
    """A pg_repack killed outright leaves its trigger, copy and log tables, which keep
    every key they took, and every later pg_repack exits 0 beside them, changing nothing."""
    import shutil
    import signal

    from server.erasure.store import key_rewrite

    part, oid = await _key_partition(conn)
    async with admin.transaction():
        await admin.execute("SELECT txid_current()")
        proc = await asyncio.create_subprocess_exec(
            shutil.which("pg_repack") or "pg_repack",
            "--no-superuser-check",
            "--no-order",
            f"--table={part}",
            env={**os.environ, "PGDATABASE": dsn},
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await _until(lambda: _has_trigger(admin, part))
        proc.send_signal(signal.SIGKILL)
        await proc.wait()
    await _until(lambda: _not(_repack_running(admin)))
    assert sorted(await _left_on(admin, part, oid)) == [
        f"log_{oid}",
        "repack_trigger",
        f"table_{oid}",
    ]
    before = await conn.fetchval("SELECT pg_relation_filenode($1::regclass)", part)
    await key_rewrite.rewrite("o")
    assert await _left_on(admin, part, oid) == []
    assert await conn.fetchval("SELECT pg_relation_filenode($1::regclass)", part) != before


async def _not(check: Awaitable[bool]) -> bool:
    return not await check


async def test_a_rewrite_that_cannot_lock_the_partition_gives_up_within_seconds(
    conn: Any, admin: Any, repacking: None
) -> None:
    """Every memory read in the cell queues behind pg_repack's lock request: a session that
    holds the partition makes each run give up after its --wait-timeout and exit 0, and
    the rewrite fail after its last run, not after minutes."""
    from server.erasure.store import key_rewrite

    part, oid = await _key_partition(conn)
    async with admin.transaction():
        await admin.execute(f"SELECT count(*) FROM {part}")
        began = asyncio.get_running_loop().time()
        with pytest.raises(
            RuntimeError, match="not rewritten in 3 tries: pg_repack could not lock the table"
        ):
            await key_rewrite.rewrite("o")
        assert asyncio.get_running_loop().time() - began < 30
    assert await _left_on(admin, part, oid) == []
    assert await conn.fetchval("SELECT count(*) FROM loom.content_key_rewrites") == 0


async def test_a_run_that_cannot_swap_exits_1_and_the_next_try_drops_what_it_left(
    conn: Any, admin: Any, repacking: None
) -> None:
    """A key read open when pg_repack comes to swap the files in keeps it from the lock:
    it asks three times (the swap, its cleanup, its exit), then exits 1 with its trigger
    and tables on the partition. Once the read ends, the rewrite drops them, and its next
    run rewrites the partition."""
    from server.erasure.store import key_rewrite

    part, oid = await _key_partition(conn)
    before = await conn.fetchval(key_rewrite._FILENODE, part)
    # An older transaction keeps pg_repack waiting before its swap, after its copy.
    older = conn.transaction()
    await older.start()
    await conn.execute("SELECT txid_current()")
    run = asyncio.ensure_future(key_rewrite.rewrite("o"))
    # Its copy is committed, so the transactions it waits for were listed before the
    # read below began.
    await _until(lambda: _has_copy(admin, oid))
    async with admin.transaction():
        await admin.execute(f"SELECT count(*) FROM {part}")
        await older.commit()
        await _until(lambda: _not(_repack_running(admin)))
        assert sorted(await _left_on(admin, part, oid)) == [
            f"log_{oid}",
            "repack_trigger",
            f"table_{oid}",
        ]
        assert not run.done()
    await asyncio.wait_for(run, 60)
    assert await _left_on(admin, part, oid) == []
    assert await conn.fetchval(key_rewrite._FILENODE, part) != before
    assert await conn.fetchval("SELECT count(*) FROM loom.content_key_rewrites") == 1


async def test_a_run_that_cannot_drop_the_old_file_has_rewritten_the_partition(
    conn: Any, dsn: str, admin: Any, repacking: None, caplog: pytest.LogCaptureFixture
) -> None:
    """A session queued behind the swap gets the partition as the swap commits, as key reads
    do. Open through pg_repack's drop, its cleanup and its exit, it makes the run exit 1
    with its log and copy tables left, the copy holding the old file. The new file shows
    the rewrite ran: the swap dropped the trigger, so the rewrite drops them while the
    session still holds the partition, and runs no other pg_repack."""
    import asyncpg

    from server.erasure.store import key_rewrite

    caplog.set_level(logging.WARNING, logger=key_rewrite.__name__)
    part, oid = await _key_partition(conn)
    before = await conn.fetchval(key_rewrite._FILENODE, part)
    # An older transaction keeps pg_repack waiting before its swap, after its copy.
    older = conn.transaction()
    await older.start()
    await conn.execute("SELECT txid_current()")
    run = asyncio.ensure_future(key_rewrite.rewrite("o"))
    await _until(lambda: _has_copy(admin, oid))
    reader = await asyncpg.connect(dsn)
    try:
        held = reader.transaction()
        await held.start()
        # SHARE waits on the lock pg_repack holds from its start to its swap, so it is
        # granted when the swap commits, before the drop asks.
        queued = asyncio.ensure_future(reader.execute(f"LOCK TABLE {part} IN SHARE MODE"))
        await _until(
            lambda: _activity(admin, "wait_event_type = 'Lock' AND query LIKE '%IN SHARE MODE'")
        )
        await older.commit()
        await asyncio.wait_for(queued, 30)
        await _until(lambda: _not(_repack_running(admin)))
        swapped = await conn.fetchval(key_rewrite._FILENODE, part)
        assert swapped != before
        await asyncio.wait_for(run, 30)
        assert any("dropped what a failed" in r.getMessage() for r in caplog.records)
        assert await _left_on(admin, part, oid) == []
        assert await conn.fetchval(key_rewrite._FILENODE, part) == swapped
        assert await conn.fetchval("SELECT count(*) FROM loom.content_key_rewrites") == 1
        await held.commit()
    finally:
        await reader.close()


async def _has_copy(admin: Any, oid: int) -> bool:
    return bool(await admin.fetchval("SELECT to_regclass($1) IS NOT NULL", f"repack.table_{oid}"))


async def test_the_boot_seals_the_plain_rows_once_and_rewrites_their_tables(
    plain: Any, admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server import boot
    from server.core import content_keys

    @contextlib.asynccontextmanager
    async def session() -> AsyncIterator[Any]:
        yield plain

    monkeypatch.setattr(pg, "migration_session", session)
    assert await _pages_holding(admin, "loom.memory_current", b"value of k") == 1
    assert await content_keys.seal_at_boot(boot.sealed_tables()) == 8
    still_plain = f"SELECT count(*) FROM loom.memory_revisions WHERE NOT row ? '{SEALED}'"
    assert await plain.fetchval(still_plain) == 0
    for name, read in _READERS.items():
        _assert_opened(f"head reader {name}", await read(plain))
    # VACUUM FULL left no page of the plain rows.
    assert await _pages_holding(admin, "loom.memory_current", b"value of k") == 0
    assert await _pages_holding(admin, "loom.memory_revisions", b"value of k") == 0
    # Marked: the next boot seals nothing, a plain row included.
    await _memory(plain, ("o", "n", "a", "u1", "s1", "late"), uuid.uuid4(), seq=5)
    assert await content_keys.seal_at_boot(boot.sealed_tables()) == 0


@pytest.mark.parametrize(
    ("elsewhere", "isolation", "statement"),
    [(False, "repeatable_read", "SELECT 1"), (True, "read_committed", "SELECT txid_current()")],
    ids=["a snapshot in this database", "an xid in another database"],
)
async def test_the_boot_rewrites_once_no_older_snapshot_can_see_the_plain_rows(
    plain: Any,
    admin: Any,
    dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    elsewhere: bool,
    isolation: str,
    statement: str,
) -> None:
    """VACUUM FULL copies a dead row version that an open snapshot can still see: a session
    whose snapshot is older than the seal, holding no lock on the tables, keeps the boot
    from rewriting until it ends, and the rewrite then leaves no page of the plain rows. So
    does a transaction in another database whose xid is older, which the rewrite's own
    snapshot counts as running. Fails when the boot rewrites and sets its mark while either
    is open."""
    import asyncpg

    from server import boot
    from server.core import content_keys

    @contextlib.asynccontextmanager
    async def session() -> AsyncIterator[Any]:
        yield plain

    async def waits() -> bool:
        return f"session {older.get_server_pid()} of" in caplog.text

    monkeypatch.setattr(pg, "migration_session", session)
    older = await asyncpg.connect(os.environ["LOOM_PG_DSN"] if elsewhere else dsn)
    try:
        held = older.transaction(isolation=isolation)
        await held.start()
        await older.fetchval(statement)  # the snapshot or the xid, taken before the seal
        with caplog.at_level(logging.WARNING, logger="server.core.content_keys"):
            sealing = asyncio.create_task(content_keys.seal_at_boot(boot.sealed_tables()))
            await eventually(waits, description="the boot names the older session")
            assert not sealing.done()
            assert not await admin.fetchval("SELECT EXISTS (SELECT 1 FROM loom.content_seal)")
            await held.rollback()
            assert await asyncio.wait_for(sealing, 30) == 8
    finally:
        await older.close()
    assert await _pages_holding(admin, "loom.memory_current", b"value of k") == 0
    assert await _pages_holding(admin, "loom.memory_revisions", b"value of k") == 0
    assert await admin.fetchval("SELECT EXISTS (SELECT 1 FROM loom.content_seal)")


async def test_the_boot_clears_the_rejection_reason_an_earlier_redaction_left(
    plain: Any,
) -> None:
    """A redaction now clears the reason, and SQL cannot find one once it is sealed: the
    boot seals a redacted row without it. A reason on a row that is not redacted stays."""
    left = "wrong: value of k"
    reason = "UPDATE loom.memory_current SET row = row || $2::jsonb WHERE memory_id = $1"
    redacted_at = "2026-01-03T00:00:00"
    await plain.execute(reason, MEMORY_ID, {"rejection_reason": left, "redacted_at": redacted_at})
    await plain.execute(reason, OTHER_ID, {"rejection_reason": left})
    await seal_as_boot(plain)
    redacted = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    kept = await pg_memory.head_by_key(OTHER, scope=WHOLE_NAMESPACE)
    assert redacted is not None and redacted["rejection_reason"] == ""
    assert kept is not None and kept["rejection_reason"] == left


async def test_the_boot_check_reads_the_extension_the_role_may_use(
    admin: Any, conn: Any, dsn: str, repacking: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.erasure.store import key_rewrite

    monkeypatch.setattr(key_rewrite, "_unusable", "")  # restored after the test
    assert await key_rewrite.check_pg_repack() == ""
    role = dsn.rsplit("/", 1)[-1]
    await admin.execute(f'REVOKE USAGE ON SCHEMA repack FROM "{role}"')
    assert "(InsufficientPrivilegeError)" in await key_rewrite.check_pg_repack()
