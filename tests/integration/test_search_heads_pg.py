"""Under Postgres, memory.search's head reads answer what ClickHouse's `loom.memory FINAL`
statements answer over the same rows: `include_usage`'s rows (`pg_memory.usage_rows`
beside `payload._usage_rows_sql`), the set-chunk values (`pg_memory.heads_by_keys` beside
`pool._row_values`' statement) and the chunk leg's parents (`pg_memory.parent_heads`
beside the leg's `NOT IN loom.memory FINAL` and its parent dates). The rows are written to
the test ClickHouse and to a Postgres database of the test's own: a key's session copies,
another user's copy and a deleted head, read by a whole-namespace and a scoped reader; a
memory.set chunk and a chunk of a key held in other sessions. Each head is stored as a
commit stores it, without the fields at their default (`pg_memory.sparse_row`)."""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any

import pytest

from server.core import pg
from server.memory.store import pg_memory
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org
from tests.integration._stored_memory import seal_as_boot
from tests.unit.test_chunk_leg_pg_heads import _CHUNKS, _PARENTS, _SERVED, _user
from tests.unit.test_memory_search_service import _q

pytestmark = pytest.mark.asyncio

_COLUMNS = [
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "memory_key",
    "memory_id",
    "memory_type",
    "value",
    "status",
    "pinned",
    "evidence_count",
    "reinforcement_count",
    "tombstoned_at",
    "temporal_anchor",
    "valid_at",
]
_DATES = ("tombstoned_at", "temporal_anchor", "valid_at")


@pytest.fixture
async def stores(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[Any, Any]]:
    """A Postgres connection the head readers use, and the server's ClickHouse client."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    import asyncpg

    from server.core.ch import get_client

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        ch = get_client()
        await ch.connect()
        try:
            await pg.init_connection(conn)
            monkeypatch.setattr(pg, "fetch", conn.fetch)
            monkeypatch.setattr(pg, "fetchrow", conn.fetchrow)
            yield conn, ch
        finally:
            await ch.disconnect()
            await conn.close()


async def _write(ch_client: Any, conn: Any, org: str, rows: list[dict[str, Any]]) -> None:
    """Each row as its `loom.memory` row and as its key's Postgres head, sealed."""
    full = [
        {
            "org": org,
            "namespace": "n",
            "agent": "a",
            "memory_id": uuid.uuid4(),
            "memory_type": "semantic",
            "value": "v",
            "status": "active",
            "pinned": 0,
            "evidence_count": 1,
            "reinforcement_count": 1,
            "tombstoned_at": None,
            "temporal_anchor": None,
            "valid_at": None,
            **r,
        }
        for r in rows
    ]
    ch_client.insert("loom.memory", [[r[c] for c in _COLUMNS] for r in full], column_names=_COLUMNS)
    for version, r in enumerate(full, start=1):
        stored = {c: r[c] for c in _COLUMNS[6:]} | {"memory_id": str(r["memory_id"])}
        stored |= {c: r[c].isoformat() for c in _DATES if r[c] is not None}
        stored = pg_memory.sparse_row(stored)
        await conn.execute(
            "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
            "memory_key, memory_id, version, seq, content_sha256, row) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8, '', $9)",
            *(r[c] for c in _COLUMNS[:7]),
            version,
            stored | {"version": 1},
        )
    await seal_as_boot(conn)


_DELETED = datetime(2026, 1, 1)
_COPIES = [
    {"user_id": "u1", "session_id": "s1", "memory_key": "k1", "evidence_count": 2},
    # a writer may store `pinned` as a bool
    {"user_id": "u1", "session_id": "s2", "memory_key": "k1", "pinned": True, "evidence_count": 5},
    {"user_id": "u2", "session_id": "s1", "memory_key": "k1", "reinforcement_count": 7},
    {"user_id": "u1", "session_id": "s3", "memory_key": "k1", "tombstoned_at": _DELETED},
    {"user_id": "u1", "session_id": "s1", "memory_key": "k2", "reinforcement_count": 3},
    {"user_id": "u1", "session_id": "s1", "memory_key": "k2", "namespace": "n2", "pinned": 1},
]


@pytest.mark.parametrize(
    ("scope", "copies"), [({}, 3), ({"uid": "u1"}, 2), ({"uid": "u1", "sid": "s1"}, 1)]
)
async def test_usage_rows_answer_as_the_clickhouse_statement(
    stores: tuple[Any, Any], ch_client: Any, scope: dict[str, str], copies: int
) -> None:
    from server.memory.app.search.payload import _usage_rows_sql

    conn, ch = stores
    org = unique_org("search-heads-usage")
    await _write(ch_client, conn, org, _COPIES)
    nss, keys = ["n", "n2"], ["k1", "k2"]

    def by_key(rows: list[dict[str, Any]]) -> dict[Any, Any]:
        return {
            (r["namespace"], r["memory_key"]): (
                sorted(str(m) for m in r["mids"]),
                int(r["pinned"]),
                int(r["evidence_count"]),
                int(r["reinforcement_base"]),
            )
            for r in rows
        }

    on_clickhouse = await ch.query_all(
        _usage_rows_sql(scope), {"org": org, "nss": nss, "keys": keys, **scope}
    )
    on_postgres = await pg_memory.usage_rows(
        org, nss, keys, user_id=scope.get("uid"), session_id=scope.get("sid")
    )
    assert by_key(on_postgres) == by_key(on_clickhouse)
    assert len(by_key(on_clickhouse)[("n", "k1")][0]) == copies  # k1's live copies in scope


async def test_a_counter_row_raises_the_usage_rows_evidence(
    stores: tuple[Any, Any], ch_client: Any
) -> None:
    conn, _ch = stores
    org = unique_org("search-heads-counter")
    await _write(ch_client, conn, org, _COPIES[:1])
    (row,) = await pg_memory.usage_rows(org, ["n"], ["k1"])
    await conn.execute(
        "INSERT INTO loom.memory_usage_counters (org, namespace, memory_id, evidence_count, "
        "recall_count) VALUES ($1, 'n', $2, 40, 0)",
        org,
        uuid.UUID(row["mids"][0]),
    )
    (counted,) = await pg_memory.usage_rows(org, ["n"], ["k1"])
    assert (row["evidence_count"], counted["evidence_count"]) == (2, 40)


async def test_set_chunk_values_answer_as_the_clickhouse_statement(
    stores: tuple[Any, Any], ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app.retrieval.pool import _row_values

    conn, ch = stores
    org = unique_org("search-heads-values")
    await _write(
        ch_client,
        conn,
        org,
        [
            {**c, "value": f"value of {c['user_id']}/{c['session_id']}", "memory_type": "episodic"}
            for c in _COPIES[:4]
        ],
    )
    q = _q(org=org, namespace="n")
    rows = [
        {"agent": "a", "user_id": c["user_id"], "session_id": c["session_id"], "memory_key": "k1"}
        for c in _COPIES[:4]
    ] + [{"agent": "a", "user_id": "u9", "session_id": "s1", "memory_key": "k1"}]

    monkeypatch.setattr(pg, "enabled", lambda: False)
    on_clickhouse = await _row_values(ch, q, rows)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    on_postgres = await _row_values(ch, q, rows)
    assert on_postgres == on_clickhouse
    assert len(on_clickhouse) == 3  # the deleted head and the missing copy hold no value


def _vector(cos: float) -> list[float]:
    return [cos, (1 - cos * cos) ** 0.5] + [0.0] * 3070


async def test_chunk_parents_are_judged_and_dated_as_the_clickhouse_statements(
    stores: tuple[Any, Any], ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app.retrieval.chunks import _search_memory_chunks

    conn, ch = stores
    org = unique_org("search-heads-chunks")

    def when(text: str | None) -> datetime | None:
        return datetime.fromisoformat(text) if text else None

    parents = [
        {
            "agent": "bot",
            "user_id": _user(session),
            "session_id": session,
            "memory_key": key,
            "status": status,
            "tombstoned_at": _DELETED if deleted else None,
            "temporal_anchor": when(anchor),
            "valid_at": when(valid),
        }
        for session, key, status, deleted, anchor, valid in _PARENTS
    ]
    await _write(ch_client, conn, org, parents)
    ch_client.insert(
        "loom.memory_embeddings",
        [
            [org, "n", p["agent"], p["user_id"], p["session_id"], p["memory_key"], "semantic"]
            + ["private", "v", _vector(0.1), _vector(0.1), "m", 3072, p["status"]]
            + [p["tombstoned_at"], p["temporal_anchor"], p["valid_at"]]
            for p in parents
        ],
        column_names=[
            *_COLUMNS[:6],
            "memory_type",
            "scope",
            "content_excerpt",
            "embedding",
            "memory_key_embedding",
            "embedding_model",
            "embedding_dim",
            "status",
            *_DATES,
        ],
    )
    ch_client.insert(
        "loom.memory_chunks",
        [
            [org, "n", "bot", user, session, index, "a" * 64]
            + [f"harbor binoculars {session} {index}", _vector(cos), "m", 3072, parent]
            for session, index, parent, cos, user in _CHUNKS
        ],
        column_names=[
            "org",
            "namespace",
            "agent",
            "user_id",
            "session_id",
            "chunk_index",
            "content_sha256",
            "content",
            "embedding",
            "embedding_model",
            "embedding_dim",
            "parent_memory_key",
        ],
    )
    ch_client.insert(
        "loom.session_summaries",
        [[org, "n", "s5", "d", _vector(0.1), "m", 3072, datetime(2024, 6, 1)]],
        column_names=[
            "org",
            "namespace",
            "session_id",
            "summary_text",
            "summary_embedding",
            "embedding_model",
            "embedding_dim",
            "valid_at",
        ],
    )
    query = [1.0] + [0.0] * 3071
    q = _q(
        org=org,
        namespace="n",
        embedding_model="m",
        query_vec=query,
        entity_filter=[],
        query_text="harbor binoculars",
        top_k=2,
    )

    async def served() -> list[tuple[str, str, str]]:
        hits = await _search_memory_chunks(ch, q, {"q": query})
        return [(h.memory_key, h.temporal_anchor, h.valid_at) for h in hits]

    monkeypatch.setattr(pg, "enabled", lambda: False)
    on_clickhouse = await served()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert await served() == on_clickhouse == _SERVED
