"""The revision a correction compares a memory reference with, read from the Postgres
authority's heads (`pg_memory.live_versions_by_ids`): for every id and read scope it is
the version of the row a read by id serves (`head_by_id`, less a lapsed `high` head), or
absent exactly where that read finds none."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.store import pg_memory
from tests.integration._pg_database import own_database
from tests.integration._stored_memory import seal_as_boot

pytestmark = pytest.mark.asyncio

OWN_USER = ReadFilters(scope="own_user", user_id="u1", session_id=None)
OWN_SESSION = ReadFilters(scope="own_session", user_id="u1", session_id="s1")
PAST, AHEAD = "2000-01-01T00:00:00", "2999-01-01T00:00:00"


@pytest.fixture
async def conn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    import asyncpg

    async with own_database() as dsn:
        c = await asyncpg.connect(dsn)
        try:
            await pg.init_connection(c)
            monkeypatch.setattr(pg, "fetch", c.fetch)
            monkeypatch.setattr(pg, "fetchrow", c.fetchrow)
            yield c
        finally:
            await c.close()


async def _head(
    conn: Any,
    key: str,
    version: int,
    *,
    memory_id: uuid.UUID | None = None,
    user: str = "u1",
    ns: str = "n",
    **row: Any,
) -> str:
    memory_id = memory_id or uuid.uuid4()
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ('o', $1, 'a', $2, 's1', $3, $4, $5, $5, '', $6)",
        ns,
        user,
        key,
        memory_id,
        version,
        {"memory_id": str(memory_id), "version": version, **row},
    )
    return str(memory_id)


def _lapsed(head: dict[str, Any]) -> bool:
    expires_at = head["expires_at"]
    now = datetime.now(UTC).replace(tzinfo=None)
    return head["sensitivity"] == "high" and expires_at is not None and expires_at <= now


async def test_each_version_is_the_one_a_read_by_id_serves(conn: Any) -> None:
    live = await _head(conn, "live", 7)
    gone = await _head(conn, "gone", 3, tombstoned_at="2026-01-01T00:00:00")
    lapsed = await _head(conn, "lapsed", 2, sensitivity="high", expires_at=PAST)
    kept = await _head(conn, "kept", 5, sensitivity="high", expires_at=AHEAD)
    # past its expiry with no stored sensitivity: not `high`, so not lapsed
    expired = await _head(conn, "expired", 10, expires_at=PAST)
    theirs = await _head(conn, "theirs", 4, user="u2")
    elsewhere = await _head(conn, "elsewhere", 6, ns="m")
    # one id restored under a second key: the newest head answers
    back = uuid.uuid4()
    await _head(conn, "back-old", 3, memory_id=back)
    await _head(conn, "back-new", 8, memory_id=back)
    # the newest head is lapsed: the older live copy does not stand in for it
    shadowed = uuid.uuid4()
    await _head(conn, "shadow-old", 1, memory_id=shadowed)
    await _head(conn, "shadow-new", 9, memory_id=shadowed, sensitivity="high", expires_at=PAST)

    await seal_as_boot(conn)
    ids = [live, gone, lapsed, kept, expired, theirs, elsewhere, str(back), str(shadowed)]
    for scope in (WHOLE_NAMESPACE, OWN_USER, OWN_SESSION):
        expected = {}
        for mid in ids:
            head = await pg_memory.head_by_id(mid, scope=scope, org="o", namespace="n")
            if head is not None and not _lapsed(head):
                expected[mid] = int(head["version"])
        found = await pg_memory.live_versions_by_ids("o", "n", ids, scope=scope)
        assert found == expected, scope
    whole = await pg_memory.live_versions_by_ids("o", "n", ids, scope=WHOLE_NAMESPACE)
    assert whole == {live: 7, kept: 5, expired: 10, theirs: 4, str(back): 8}
    own = await pg_memory.live_versions_by_ids("o", "n", ids, scope=OWN_USER)
    assert own == {live: 7, kept: 5, expired: 10, str(back): 8}
