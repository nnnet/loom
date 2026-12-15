"""Under the Postgres authority every reader of `loom.memory_current` lays the head's typed
columns over its stored row (`pg_memory.decode_head`): each reads the same row from a head
whose `row` repeats the typed columns and from one whose `row` leaves them out."""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime
from typing import Any

import pytest

from server.core import pg
from server.erasure.store import consent, steps_pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.domain.head_row import TYPED_HEAD_FIELDS
from server.memory.store import pg_memory
from server.memory.store.reads import _GUIDANCE_COLUMNS
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

KEY = ("o", "n", "a", "u1", "s1", "k")
OTHER = ("o", "n", "a", "u1", "s2", "j")
MEMORY_ID = uuid.UUID("00000000-0000-4000-8000-000000000001")
OTHER_ID = uuid.UUID("00000000-0000-4000-8000-000000000002")
CREATED = datetime(2026, 1, 2, 3, 4, 5)
UPDATED = datetime(2026, 2, 3, 4, 5, 6)


@pytest.fixture
async def conn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    import asyncpg

    async with own_database() as dsn:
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
            await _head(c, KEY, MEMORY_ID, seq=1)
            await _head(c, OTHER, OTHER_ID, seq=2, tags=["t"])
            yield c
        finally:
            await c.close()


async def _head(
    conn: Any, key: tuple[str, ...], memory_id: uuid.UUID, *, seq: int, **over: Any
) -> None:
    """A head as a commit stores it: the whole row, sparse, at ClickHouse's precision."""
    org, namespace, agent, user_id, session_id, memory_key = key
    row = {
        **dict(zip(("org", "namespace", "agent", "user_id", "session_id"), key, strict=False)),
        "memory_key": memory_key,
        "memory_id": str(memory_id),
        "memory_type": "semantic",
        "value": f"value of {memory_key}",
        "value_json": "{}",
        "confidence": 0.9,
        "version": 3,
        "actor": "user:a",
        "source_class": "user",
        "content_sha256": "c" * 64,
        "created_at": CREATED,
        "updated_at": UPDATED,
        "last_reinforced_at": UPDATED,
        **over,
    }
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, 3, $8, $9, $10)",
        org,
        namespace,
        agent,
        user_id,
        session_id,
        memory_key,
        memory_id,
        seq,
        row["content_sha256"],
        pg_memory.sparse_row(pg_memory.encode_row(row)),
    )


async def _slim(conn: Any) -> None:
    """Every head's `row` without the typed columns."""
    await conn.execute(
        "UPDATE loom.memory_current SET row = row - $1::text[]", list(TYPED_HEAD_FIELDS)
    )
    assert not await conn.fetchval("SELECT count(*) FROM loom.memory_current WHERE row ? 'org'")


async def _same_for_slim_heads(conn: Any, read: Callable[[], Awaitable[Any]]) -> Any:
    full = await read()
    assert full
    await _slim(conn)
    assert await read() == full
    return full


_READERS: dict[str, Callable[[Any], Awaitable[Any]]] = {
    "head_by_key": lambda c: pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE),
    "head_by_key under any agent": lambda c: pg_memory.head_by_key(
        ("o", "n", "*", "-", "-", "k"), scope=WHOLE_NAMESPACE
    ),
    "heads_for_identity": lambda c: pg_memory.heads_for_identity(
        ("o", "n", "a", "*", "*"), ["k", "j"], scope=WHOLE_NAMESPACE
    ),
    "heads_by_keys": lambda c: pg_memory.heads_by_keys([KEY, OTHER], durable=True),
    "heads_on_connection": lambda c: pg_memory.heads_on_connection(c, [KEY, OTHER], lock=True),
    "heads_owing": lambda c: pg_memory.heads_owing([KEY, OTHER]),
    "head_by_id": lambda c: pg_memory.head_by_id(
        str(MEMORY_ID), scope=WHOLE_NAMESPACE, org="o", namespace="n"
    ),
    "heads_by_ids": lambda c: pg_memory.heads_by_ids("o", "n", [str(MEMORY_ID), str(OTHER_ID)]),
    "heads_holding_ids": lambda c: pg_memory.heads_holding_ids("o", [str(MEMORY_ID)]),
    "heads_holding_ids_in": lambda c: pg_memory.heads_holding_ids_in(
        [("o", "n", str(MEMORY_ID)), ("o", "n", str(OTHER_ID))]
    ),
    "active_heads_by_ids": lambda c: pg_memory.active_heads_by_ids(
        "o", ["n"], [str(MEMORY_ID)], scope=WHOLE_NAMESPACE
    ),
    "live_heads_in": lambda c: pg_memory.live_heads_in("o", "n"),
    "live_key_heads": lambda c: pg_memory.live_key_heads(
        "o", "n", ["k", "j"], scope=WHOLE_NAMESPACE
    ),
    "live_heads_of": lambda c: pg_memory.live_heads_of("o", "n", "a", "u1", "k"),
    "guidance_heads": lambda c: pg_memory.guidance_heads([KEY, OTHER], _GUIDANCE_COLUMNS),
    "head_page": lambda c: pg_memory.head_page(None, 10),
}


@pytest.mark.parametrize("reader", sorted(_READERS))
async def test_a_reader_serves_the_same_row_from_a_slim_head(conn: Any, reader: str) -> None:
    await _same_for_slim_heads(conn, lambda: _READERS[reader](conn))


async def test_a_code_link_may_name_only_an_id_a_live_head_holds(conn: Any) -> None:
    """`linkable_ids` keeps an id a live head holds, even when a deleted head in another
    namespace holds it too, and leaves out one held only by a deleted head, by an `obs:`
    head, or by no head."""
    deleted, observed, moved, missing = (uuid.UUID(int=i) for i in range(10, 14))
    await _head(conn, ("o", "n", "a", "u1", "s1", "gone"), deleted, seq=3, tombstoned_at=UPDATED)
    await _head(conn, ("o", "n", "a", "u1", "s1", "obs:tool"), observed, seq=4)
    await _head(conn, ("o", "n", "a", "u1", "s1", "here"), moved, seq=5)
    await _head(conn, ("o", "n2", "a", "u1", "s1", "here"), moved, seq=6, tombstoned_at=UPDATED)
    ids = [("o", str(i)) for i in (MEMORY_ID, deleted, observed, moved, missing)]
    assert await pg_memory.linkable_ids(ids) == {("o", str(MEMORY_ID)), ("o", str(moved))}


async def test_a_commit_judges_the_same_locked_head(conn: Any) -> None:
    async def locked() -> dict[Any, dict[str, Any]]:
        async with conn.transaction():
            judged, heads = await pg_memory._judge(conn, [("o", "n")], [KEY, OTHER])
        assert judged == {("o", "n"): 0}
        return heads

    heads = await _same_for_slim_heads(conn, locked)
    assert heads[KEY]["memory_id"] == str(MEMORY_ID) and heads[KEY]["version"] == 3


async def test_a_redaction_finds_the_live_head_it_checked(conn: Any) -> None:
    """The redaction reads the key's locked head to check it is the one the caller saw; a
    slim head is that head."""
    await _slim(conn)
    await pg_memory.redact(
        KEY, str(MEMORY_ID), 3, when=UPDATED, reason_blob="", head=(str(MEMORY_ID), 3)
    )
    scrubbed = await pg_memory.head_by_key(KEY, scope=WHOLE_NAMESPACE)
    assert scrubbed is not None and scrubbed["redacted_at"] == UPDATED
    assert scrubbed["memory_id"] == str(MEMORY_ID) and scrubbed["org"] == "o"


async def test_a_cleared_revision_sends_its_whole_head(conn: Any) -> None:
    """A delivery whose revision's payload was cleared sends the head of that version."""

    async def claim() -> list[Any]:
        await conn.execute("DELETE FROM loom.memory_deliveries")
        await conn.execute(
            "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
            "VALUES ('o', 'n', 1, $1, now() - interval '1 second')",
            pg_memory.MEMORY_ROW,
        )
        return [c.row for c in await pg_memory.claim_due(10, refused=[])]

    await conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, audit) "
        "VALUES ('o', 'n', 1, 'u1', $1, 3, $2, 'a', 'user', '{}'::jsonb)",
        MEMORY_ID,
        "c" * 64,
    )
    (row,) = await _same_for_slim_heads(conn, claim)
    assert row["memory_key"] == "k" and row["session_id"] == "s1"


async def test_an_erasure_captures_a_head_under_its_identity(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A namespace erasure records the refusal policy of each head under the head's own
    identity."""
    captured: list[list[dict[str, Any]]] = []

    class _Policy:
        async def record_postgres(self, _conn: Any, rows: Any, **_scope: Any) -> list[Any]:
            captured.append([dict(r) for r in rows])
            return []

        async def insert_clickhouse(self, _ch: Any, rows: Any) -> None:
            assert rows == []

    monkeypatch.setattr(consent, "_policy", _Policy())
    pairs = [("n", MEMORY_ID), ("n", OTHER_ID)]
    args = ["o", [ns for ns, _ in pairs], [i for _, i in pairs]]

    async def capture() -> list[list[dict[str, Any]]]:
        captured.clear()
        async with conn.transaction():
            await steps_pg._capture_history(
                conn, steps_pg._page_where("r."), steps_pg._page_where(""), args, None
            )
        return [c for c in captured if c]

    (payloads,) = await _same_for_slim_heads(conn, capture)
    assert {(p["agent"], p["session_id"], p["memory_key"]) for p in payloads} == {
        ("a", "s1", "k"),
        ("a", "s2", "j"),
    }


async def test_the_heads_leave_room_on_each_page_for_an_update(conn: Any) -> None:
    options = await conn.fetchval(
        "SELECT reloptions FROM pg_class WHERE oid = 'loom.memory_current'::regclass"
    )
    assert "fillfactor=80" in options
