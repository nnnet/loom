"""Search validation's reads of the Postgres authority's heads (`pg_memory.live_versions`,
`pg_memory.chunk_heads`): the rows each serves for every filter it applies, and that each
probes the heads one asked key at a time by index, never a scan of the org's heads, under
the custom plan and under the generic one a cached statement may move to."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.core import pg
from server.memory.store import pg_memory
from tests.integration._pg_database import own_connection
from tests.integration._pg_plans import Statement, plan_nodes, record_statements

pytestmark = pytest.mark.asyncio

PAST = "2000-01-01T00:00:00"
SHA_A, SHA_B, SHA_C = "a" * 64, "b" * 64, "c" * 64


# One column of a writer's scope other than the asked one ("o", "n", "a", "u", "s").
OTHER_SCOPES: list[dict[str, Any]] = [
    {"org": "p"},
    {"namespace": "m"},
    {"agent": "b"},
    {"user": "v"},
    {"session": "s2"},
]


@pytest.fixture
async def conn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    async with own_connection() as c:
        monkeypatch.setattr(pg, "fetch", c.fetch)
        yield c


async def _head(
    conn: Any,
    key: str,
    version: int,
    sha: str = SHA_A,
    *,
    org: str = "o",
    namespace: str = "n",
    agent: str = "a",
    user: str = "u",
    session: str = "s",
    memory_id: uuid.UUID | None = None,
    **row: Any,
) -> uuid.UUID:
    memory_id = memory_id or uuid.uuid4()
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, nextval('seqs'), $9, $10)",
        org,
        namespace,
        agent,
        user,
        session,
        key,
        memory_id,
        version,
        sha,
        {"memory_type": "semantic", "value": key, **row},
    )
    return memory_id


async def _revision(
    conn: Any,
    memory_id: uuid.UUID,
    key: str,
    version: int,
    sha: str = SHA_A,
    *,
    org: str = "o",
    namespace: str = "n",
    agent: str = "a",
    user: str = "u",
    session: str = "s",
) -> None:
    """A revision in the journal, which `live_versions` reads."""
    await conn.execute(
        f"INSERT INTO loom.memory_journal ({pg_memory.JOURNAL_COLUMNS}) VALUES ($1, $2, "
        "nextval('seqs'), now(), $3, $4, $5, $6, $7, $8, $9, 'human:test', 'user', '', "
        """'{"row": {}, "audit": {}}')""",
        org,
        namespace,
        user,
        agent,
        session,
        key,
        memory_id,
        version,
        sha,
    )


async def _written(
    conn: Any,
    key: str,
    *revisions: tuple[int, str],
    scope: dict[str, Any] | None = None,
    **row: Any,
) -> None:
    """A head of `key` in `scope` at its last revision, with the revisions it was written
    through."""
    version, sha = revisions[-1]
    memory_id = await _head(conn, key, version, sha, **(scope or {}), **row)
    for v, s in revisions:
        await _revision(conn, memory_id, key, v, s, **(scope or {}))


def _doc(key: str, version: int, sha: str = "", memory_type: str = "") -> tuple[Any, ...]:
    return ("n", "a", "u", "s", key, memory_type, version, sha)


async def test_live_versions_serve_a_document_only_while_its_head_shows_it(conn: Any) -> None:
    await _written(conn, "k", (10, SHA_B), (20, SHA_A))
    # a change of tags writes a revision with the same content
    await _written(conn, "tagged", (10, SHA_A), (20, SHA_A))
    await _written(conn, "deleted", (10, SHA_A), tombstoned_at=PAST)
    await _written(conn, "expired", (10, SHA_A), expires_at=PAST)
    await _written(conn, "rejected", (10, SHA_A), status="rejected")
    await _written(conn, "high", (10, SHA_A), sensitivity="high")
    await _written(conn, "scrubbed", (10, SHA_A), redacted_at=PAST)
    # the key written only under another org, namespace, agent, user or session
    for scope in OTHER_SCOPES:
        await _written(conn, "elsewhere", (10, SHA_A), scope=scope)
    # A document is judged by its head's id under its own key alone: the id's revisions
    # under another scope or key (a namespace restored into itself), and an earlier
    # memory's under this key, hold version 20 with the head's content.
    copied = await _head(conn, "copied", 30, SHA_A)
    await _revision(conn, copied, "copied", 10, SHA_C)
    await _revision(conn, copied, "copied", 30, SHA_A)
    for scope in OTHER_SCOPES:
        await _revision(conn, copied, "copied", 20, SHA_A, **scope)
    await _revision(conn, copied, "copy", 20, SHA_A)
    await _revision(conn, uuid.uuid4(), "copied", 20, SHA_A)
    # In a namespace whose floor stands above a document's revision, the journal no
    # longer tells that content.
    aged = await _head(conn, "aged", 30, SHA_A, namespace="aged")
    await _revision(conn, aged, "aged", 15, SHA_B, namespace="aged")
    await conn.execute(
        "INSERT INTO loom.memory_journal_floor (org, namespace, through_seq) "
        "SELECT org, namespace, seq FROM loom.memory_journal WHERE memory_id = $1",
        aged,
    )
    await _revision(conn, aged, "aged", 30, SHA_A, namespace="aged")

    served = [
        _doc("k", 20),
        _doc("k", 25, memory_type="semantic"),  # above the head's version: the head's revision
        _doc("k", 20, SHA_A),
        _doc("tagged", 10),
        _doc("copied", 30),
        ("aged", "a", "u", "s", "aged", "", 20, ""),
    ]
    refused = [
        _doc("k", 15),  # built from the revision before the head's
        _doc("k", 20, SHA_C),  # carries a hash the head does not hold
        _doc("k", 20, memory_type="episodic"),
        _doc("k", 0),  # a leg that read no version
        ("n", "a", "u", "s2", "k", "", 20, ""),  # no head in that session
        _doc("deleted", 10),
        _doc("expired", 10),
        _doc("rejected", 10),
        _doc("high", 10),
        _doc("scrubbed", 10),
        _doc("elsewhere", 10),
        _doc("copied", 25),  # built from the id's revision 10 under this key
        _doc("missing", 10),
    ]
    assert await pg_memory.live_versions("o", served + refused) == set(served)


async def test_chunk_heads_read_each_writers_heads_in_every_session(conn: Any) -> None:
    await _head(conn, "k", 1, session="s1", value="one")
    await _head(conn, "k", 2, session="s2", value="two", memory_type="episodic")
    await _head(conn, "k", 3, session="s3", value="gone", tombstoned_at=PAST)
    await _head(conn, "k", 4, session="s4", value="lapsed", expires_at=PAST)
    await _head(conn, "k", 5, session="s5", value="refused", status="rejected")
    await _head(conn, "k", 6, session="s6", value="high", sensitivity="high")
    await _head(conn, "k", 7, session="s7", value="scrubbed", redacted_at=PAST)
    # the key's heads under another org, namespace, agent or user (any session is asked)
    for scope in OTHER_SCOPES:
        if "session" not in scope:
            await _head(conn, "k", 8, value="elsewhere", **scope)
    await _head(conn, "other", 10, value="not asked")
    ident, missing = ("n", "a", "u", "k"), ("n", "a", "u", "missing")

    served = await pg_memory.chunk_heads("o", [ident, missing])
    assert list(served) == [ident]
    assert sorted(served[ident]) == [("one", "semantic"), ("two", "episodic")]
    every = await pg_memory.chunk_heads("o", [ident, missing], servable=False)
    assert list(every) == [ident]
    assert sorted(every[ident]) == [
        ("high", "semantic"),
        ("lapsed", "semantic"),
        ("one", "semantic"),
        ("refused", "semantic"),
        ("scrubbed", "semantic"),
        ("two", "episodic"),
    ]


async def _head_reads(conn: Any, statement: Statement, plan: str) -> list[dict[str, Any]]:
    """The plan nodes that read `memory_current` when a sent `statement` runs again under
    `plan`, checked to be index scans, in a plan with a nested loop and no hash or merge
    join."""
    nodes = await plan_nodes(conn, statement, plan)
    assert not [n for n in nodes if n["Node Type"] in ("Hash Join", "Merge Join")], nodes
    assert [n for n in nodes if n["Node Type"] == "Nested Loop"], nodes
    reads = [n for n in nodes if n.get("Relation Name") == "memory_current"]
    assert reads and {n["Node Type"] for n in reads} <= {"Index Scan", "Index Only Scan"}, reads
    return reads


async def _an_org_of_heads(conn: Any, monkeypatch: pytest.MonkeyPatch) -> list[Statement]:
    """An org of 20,000 heads in 20 namespaces, each written once, beside two smaller orgs;
    the statements the reads then send."""
    for org, count in (("o", 20_000), ("p", 5_000), ("q", 5_000)):
        await conn.execute(
            f"INSERT INTO loom.memory_journal ({pg_memory.JOURNAL_COLUMNS}) "
            "SELECT $1, 'n' || (i % 20), i, now(), 'u' || (i % 100), 'a', 's' || (i % 50), "
            "'k' || i, md5($1 || i)::uuid, i, md5(i::text), 'human:test', 'user', '', "
            """'{"row": {}, "audit": {}}' FROM generate_series(1, $2) AS i""",
            org,
            count,
        )
        await conn.execute(
            "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
            "memory_key, memory_id, version, seq, content_sha256, row) "
            "SELECT $1, 'n' || (i % 20), 'a', 'u' || (i % 100), 's' || (i % 50), 'k' || i, "
            "md5($1 || i)::uuid, i, i, md5(i::text), "
            "jsonb_build_object('memory_type', 'semantic', 'value', 'v' || i) "
            "FROM generate_series(1, $2) AS i",
            org,
            count,
        )
    await conn.execute("ANALYZE loom.memory_current")
    await conn.execute("ANALYZE loom.memory_journal")
    return record_statements(conn, monkeypatch)


# A page's worth of hits, spread over the org's namespaces.
_ASKED = [i * 97 % 20_000 + 1 for i in range(60)]


@pytest.mark.parametrize("plan", ["force_custom_plan", "force_generic_plan"])
async def test_live_versions_probe_one_head_per_document(
    conn: Any, plan: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent = await _an_org_of_heads(conn, monkeypatch)
    docs = [
        (f"n{i % 20}", "a", f"u{i % 100}", f"s{i % 50}", f"k{i}", "semantic", i, "") for i in _ASKED
    ]
    assert await pg_memory.live_versions("o", docs) == set(docs)
    (statement,) = sent
    reads = await _head_reads(conn, statement, plan)
    assert sum(n["Actual Rows"] * n["Actual Loops"] for n in reads) == len(docs)


@pytest.mark.parametrize("plan", ["force_custom_plan", "force_generic_plan"])
async def test_chunk_heads_probe_only_the_asked_writers_heads(
    conn: Any, plan: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent = await _an_org_of_heads(conn, monkeypatch)
    idents = [(f"n{i % 20}", "a", f"u{i % 100}", f"k{i}") for i in _ASKED]
    assert len(await pg_memory.chunk_heads("o", idents)) == len(idents)
    (statement,) = sent
    reads = await _head_reads(conn, statement, plan)
    assert sum(n["Actual Rows"] * n["Actual Loops"] for n in reads) == len(idents)
