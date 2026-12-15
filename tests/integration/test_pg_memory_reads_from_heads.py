"""Under the Postgres authority a duplicate's canonical, a superseded row's successor, the
ids a scoped read may name, a 'high' row's entities and a copied key's sensitivity are
read from the heads with each filter applied before the newest head of an id is picked,
as the ClickHouse statements filter before `LIMIT 1 BY`. So an id held under two keys (a
namespace restored into itself under another agent keeps its ids) answers as it does
under ClickHouse: the newest copy that matches answers, not the newest copy. The check of
an allowed pair's two texts reads the two keys' heads, and answers the fixtures of the
ClickHouse probe's test (tests/unit/test_conflict_allow_hashes.py) as it does."""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import AsyncIterator
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.app import edge_links
from server.memory.domain.search_types import RowKey
from server.memory.store import dedup, embeddings, pg_memory
from tests.integration._pg_database import own_database
from tests.integration._stored_memory import seal_as_boot

pytestmark = pytest.mark.asyncio

OWN_USER = ReadFilters(scope="own_user", user_id="u1", session_id=None)
CREATED = datetime(2026, 1, 2, 3, 4, 5)
UPDATED = datetime(2026, 2, 3, 4, 5, 6)


@pytest.fixture
def durable() -> list[bool]:
    """One entry per durable read (`pg.durable_transaction`) a test made."""
    return []


@pytest.fixture
async def conn(monkeypatch: pytest.MonkeyPatch, durable: list[bool]) -> AsyncIterator[Any]:
    import asyncpg

    async with own_database() as dsn:
        c = await asyncpg.connect(dsn)

        @contextlib.asynccontextmanager
        async def durable_transaction() -> AsyncIterator[Any]:
            durable.append(True)
            async with c.transaction():
                yield c

        try:
            await pg.init_connection(c)
            monkeypatch.setattr(pg, "enabled", lambda: True)
            monkeypatch.setattr(pg, "fetch", c.fetch)
            monkeypatch.setattr(pg, "fetchrow", c.fetchrow)
            monkeypatch.setattr(pg, "durable_transaction", durable_transaction)
            yield c
        finally:
            await c.close()


async def _head(
    conn: Any,
    key: str,
    version: int,
    *,
    memory_id: uuid.UUID,
    agent: str = "a",
    user: str = "u1",
    session: str = "s1",
    ns: str = "n",
    **over: Any,
) -> None:
    """A head as a commit stores it: the whole row, sparse, at ClickHouse's precision,
    sealed."""
    row = {
        "org": "o",
        "namespace": ns,
        "agent": agent,
        "user_id": user,
        "session_id": session,
        "memory_key": key,
        "memory_id": str(memory_id),
        "memory_type": "semantic",
        "value": f"value of {key}",
        "version": version,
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
        "VALUES ('o', $1, $2, $3, $4, $5, $6, $7, $7, $8, $9)",
        ns,
        agent,
        user,
        session,
        key,
        memory_id,
        version,
        row["content_sha256"],
        pg_memory.sparse_row(pg_memory.encode_row(row)),
    )
    await seal_as_boot(conn)


async def test_a_high_row_keeps_its_answer_under_a_newer_plain_copy(
    conn: Any, durable: list[bool]
) -> None:
    held, deleted, plain = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    await _head(conn, "k", 3, memory_id=held, sensitivity="high", entities=["Alice"])
    await _head(conn, "k", 7, memory_id=held, agent="b")
    await _head(conn, "gone", 2, memory_id=deleted, sensitivity="high", tombstoned_at=UPDATED)
    await _head(conn, "plain", 4, memory_id=plain)
    write = SimpleNamespace(org="o", namespace="n")
    ids = sorted(str(i) for i in (held, deleted, plain))
    high = await edge_links._rows_still_high(write, ids, ch=None)
    # ClickHouse's read has no tombstone filter, so a deleted 'high' row answers too.
    assert high == {str(held): {"alice"}, str(deleted): set()}
    assert durable == [True]


async def test_an_active_canonical_answers_under_a_newer_superseded_copy(
    conn: Any, durable: list[bool]
) -> None:
    held, theirs, elsewhere = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    await _head(conn, "k", 3, memory_id=held, valid_at=datetime(2025, 5, 6))
    await _head(conn, "k", 8, memory_id=held, agent="b", status="superseded")
    await _head(conn, "mine", 2, memory_id=theirs)
    await _head(conn, "theirs", 9, memory_id=theirs, user="u2")
    await _head(conn, "there", 5, memory_id=elsewhere, ns="m")
    ids = [str(held), str(theirs), str(elsewhere), "not-a-uuid"]
    rows = await dedup.canonical_rows_by_ids("o", ["n", "m"], ids, scope=OWN_USER)
    got = {(r.namespace, r.canonical_id): (r.memory_key, r.agent, r.version) for r in rows}
    assert got == {
        ("n", str(held)): ("k", "a", 3),
        # The newest copy is another user's: the read's own copy answers.
        ("n", str(theirs)): ("mine", "a", 2),
        ("m", str(elsewhere)): ("there", "a", 5),
    }
    one = next(r for r in rows if r.canonical_id == str(held))
    assert (one.value, one.created_at, one.valid_at) == (
        "value of k",
        "2026-01-02 03:04:05",
        "2025-05-06 00:00:00",
    )
    whole = await dedup.canonical_rows_by_ids("o", ["n"], [str(theirs)], scope=WHOLE_NAMESPACE)
    assert [(r.memory_key, r.version) for r in whole] == [("theirs", 9)]
    assert durable == []


async def test_an_id_is_live_in_scope_when_any_copy_inside_the_scope_is(conn: Any) -> None:
    mixed, foreign, gone = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    await _head(conn, "mine", 2, memory_id=mixed, status="superseded")
    await _head(conn, "theirs", 9, memory_id=mixed, user="u2")
    await _head(conn, "theirs-only", 4, memory_id=foreign, user="u2")
    await _head(conn, "gone", 3, memory_id=gone, tombstoned_at=UPDATED)
    ids = [str(mixed), str(foreign), str(gone), "junk"]
    assert await dedup.live_ids_in_scope("o", ["n"], ids, scope=OWN_USER) == {str(mixed)}
    whole = await dedup.live_ids_in_scope("o", ["n"], ids, scope=WHOLE_NAMESPACE)
    assert whole == {str(mixed), str(foreign)}


async def test_a_successor_is_named_by_its_copy_inside_the_scope(conn: Any) -> None:
    old, other, successor, foreign = (uuid.uuid4() for _ in range(4))
    retired = datetime(2026, 3, 1, 12, 0, 0)
    await _head(
        conn, "old", 3, memory_id=old, status="superseded", superseded_by=str(successor),
        invalid_at=retired,
    )  # fmt: skip
    await _head(conn, "old2", 3, memory_id=other, status="superseded", superseded_by=str(foreign))
    await _head(conn, "new", 4, memory_id=successor)
    await _head(conn, "new-theirs", 9, memory_id=successor, user="u2")
    await _head(conn, "foreign", 5, memory_id=foreign, user="u2")
    pooled = [RowKey("n", "a", "u1", "s1", k) for k in ("old", "old2", "absent")]
    got = await dedup.superseded_successors("o", pooled, scope=OWN_USER)
    assert sorted(
        (s.memory_key, s.superseded_by, s.successor_key, s.superseded_at) for s in got
    ) == [
        ("old", str(successor), "new", "2026-03-01 12:00:00"),
        # A successor outside the scope is unnamed; with no invalid_at, the row's update.
        ("old2", str(foreign), "", "2026-02-03 04:05:06"),
    ]


async def test_a_copied_key_reads_its_live_head_sensitivity(conn: Any, durable: list[bool]) -> None:
    await _head(conn, "high", 1, memory_id=uuid.uuid4(), sensitivity="high")
    await _head(conn, "plain", 1, memory_id=uuid.uuid4())
    await _head(conn, "gone", 1, memory_id=uuid.uuid4(), sensitivity="high", tombstoned_at=UPDATED)
    keys = [("o", "n", "a", "u1", "s1", k) for k in ("high", "plain", "gone", "absent")]
    got = await embeddings.head_sensitivities(keys)
    assert got == {keys[0]: "high", keys[1]: ""}
    assert durable == [True]


async def test_the_pair_check_finds_one_writer_holding_both_texts(
    conn: Any, durable: list[bool]
) -> None:
    one, two = "1" * 64, "2" * 64

    async def held(
        *heads: tuple[str, str, str, dict[str, Any]], texts: tuple[str, str] = (one, two)
    ) -> bool:
        """Whether one writer holds `texts` under A and B once only `heads` are stored."""
        await conn.execute("DELETE FROM loom.memory_current")
        for key, sha, user, over in heads:
            await _head(conn, key, 1, memory_id=uuid.uuid4(), user=user, content_sha256=sha, **over)
        return await pg_memory.pair_still_held("o", "n", "A", texts[0], "B", texts[1])

    assert not await held(("A", one, "u1", {}), ("B", two, "u2", {}))
    # The user holds B only under another session or another agent.
    elsewhere = (("B", two, "u1", {"session": "s2"}), ("B", two, "u1", {"agent": "b"}))
    assert not await held(("A", one, "u1", {}), *elsewhere)
    both = (("A", one, "u1", {}), ("B", two, "u1", {}), ("B", one, "u2", {}))
    assert await held(*both)
    assert not await held(*both, texts=(two, one))
    assert not await held(("A", "", "u1", {}), ("B", "", "u1", {}))
    assert not await held(("A", one, "u1", {}), ("B", two, "u1", {"status": "superseded"}))
    assert not await held(("A", one, "u1", {}), ("B", two, "u1", {"tombstoned_at": UPDATED}))
    assert not await held(("A", one, "u1", {}), ("B", two, "u1", {"ns": "m"}))
    flagged = {"status": "conflicted"}
    assert await held(("A", one, "u1", flagged), ("B", two, "u1", flagged))
    assert durable == [True] * 9
