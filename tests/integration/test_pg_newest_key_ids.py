"""The row a usage credit or a served row lands on, read from the Postgres authority's
heads (`pg_memory.newest_live_ids`): the newest live head of each asked pair inside the
reader's scope. A pick reads the asked key's copies through `memory_current_by_key`, never
a scan of the namespace."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.core import pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.store import pg_memory
from tests.integration._pg_database import own_connection
from tests.integration._pg_plans import Statement, plan_nodes, record_statements

pytestmark = pytest.mark.asyncio

OWN_USER = ReadFilters(scope="own_user", user_id="u1", session_id=None)
OWN_SESSION = ReadFilters(scope="own_session", user_id="u1", session_id="s4")


@pytest.fixture
async def conn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    async with own_connection() as c:
        monkeypatch.setattr(pg, "fetch", c.fetch)
        yield c


async def _head(
    conn: Any,
    ns: str,
    identity: tuple[str, str, str],
    key: str,
    updated: str,
    org: str = "o",
    **row: Any,
) -> str:
    memory_id = uuid.uuid4()
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, 1, nextval('seqs'), '', $8)",
        org,
        ns,
        *identity,
        key,
        memory_id,
        {"updated_at": updated, **row},
    )
    return str(memory_id)


def ids(rows: list[dict[str, Any]]) -> dict[tuple[str, str], str]:
    return {(r["namespace"], r["memory_key"]): r["memory_id"] for r in rows}


async def test_the_newest_live_head_of_each_pair_inside_the_scope(conn: Any) -> None:
    # the newer head commits first, so seq alone would pick the older one
    newest = await _head(conn, "n", ("a", "u2", "s2"), "k", "2026-01-01T11:00:00")
    own = await _head(conn, "n", ("a", "u1", "s1"), "k", "2026-01-01T10:00:00")
    await _head(
        conn, "n", ("b", "u1", "s3"), "k", "2026-01-01T12:00:00", tombstoned_at="2026-01-01"
    )
    # another org's newer head of the same key is never picked
    await _head(conn, "n", ("a", "u1", "s1"), "k", "2026-01-01T14:00:00", org="p")
    other = await _head(conn, "m", ("a", "u1", "s1"), "j", "2026-01-01T09:00:00")
    await _head(conn, "m", ("a", "u1", "s1"), "k", "2026-01-01T13:00:00")  # not asked
    # two copies of one second: the later commit wins
    session = await _head(conn, "n", ("a", "u1", "s4"), "t", "2026-01-01T10:00:00")
    later = await _head(conn, "n", ("a", "u1", "s5"), "t", "2026-01-01T10:00:00")
    # an expired head is still picked
    expired = await _head(
        conn, "n", ("a", "u2", "s6"), "e", "2026-01-01T10:00:00", expires_at="2026-01-01T11:00:00"
    )
    # a key with only a deleted copy has no row to land on
    await _head(
        conn, "n", ("a", "u1", "s1"), "d", "2026-01-01T10:00:00", tombstoned_at="2026-01-01"
    )
    pairs = [("n", "k"), ("m", "j"), ("n", "t"), ("n", "e"), ("n", "d")]
    assert ids(await pg_memory.newest_live_ids("o", pairs, scope=WHOLE_NAMESPACE)) == {
        ("n", "k"): newest,
        ("m", "j"): other,
        ("n", "t"): later,
        ("n", "e"): expired,
    }
    assert ids(await pg_memory.newest_live_ids("o", pairs, scope=OWN_USER)) == {
        ("n", "k"): own,
        ("m", "j"): other,
        ("n", "t"): later,
    }
    assert ids(await pg_memory.newest_live_ids("o", pairs, scope=OWN_SESSION)) == {
        ("n", "t"): session,
    }


async def _scans(conn: Any, statement: Statement, plan: str) -> list[dict[str, Any]]:
    """The plan nodes that read `memory_current` when a sent `statement` runs again under
    `plan`, checked to be index scans of `memory_current_by_key`."""
    nodes = await plan_nodes(conn, statement, plan)
    scans = [n for n in nodes if n.get("Relation Name") == "memory_current"]
    assert scans and not [n for n in scans if n["Node Type"] == "Seq Scan"], scans
    assert {n["Index Name"] for n in nodes if "Index Name" in n} == {"memory_current_by_key"}
    return scans


async def _ten_copies_of_each_key(conn: Any, monkeypatch: pytest.MonkeyPatch) -> list[Statement]:
    """A namespace of 20,000 heads, ten live copies of each key, one session each, the newer
    copy committed later; the statements the picks then send."""
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "SELECT 'o', 'n', 'a', 'u' || (i % 100), 's' || i, 'k' || (i % 2000), "
        "gen_random_uuid(), 1, i, '', jsonb_build_object('updated_at', '2026-01-01T10:00:00') "
        "FROM generate_series(1, 20000) AS i"
    )
    await conn.execute("ANALYZE loom.memory_current")
    return record_statements(conn, monkeypatch)


@pytest.mark.parametrize("plan", ["force_custom_plan", "force_generic_plan"])
async def test_each_pair_reads_only_its_keys_copies(
    conn: Any, plan: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read takes the copies of each asked key and no other head, under the custom plan
    and under the generic one a cached statement may move to."""
    sent = await _ten_copies_of_each_key(conn, monkeypatch)
    rows = await pg_memory.newest_live_ids("o", [("n", "k1"), ("n", "k2")], scope=WHOLE_NAMESPACE)
    assert {r["memory_key"] for r in rows} == {"k1", "k2"}
    oldest = ReadFilters(scope="own_session", user_id="u1", session_id="s1")
    assert [
        r["memory_key"] for r in await pg_memory.newest_live_ids("o", [("n", "k1")], scope=oldest)
    ] == ["k1"]
    for statement, copies in zip(sent, (20, 10), strict=True):
        scans = await _scans(conn, statement, plan)
        # the ten copies of each asked key, read whether or not the scope keeps them
        read = [
            (n["Actual Rows"] + n.get("Rows Removed by Filter", 0)) * n["Actual Loops"]
            for n in scans
        ]
        assert sum(read) == copies
