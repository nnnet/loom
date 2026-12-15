"""The decision purge on the real schema: a mined decision loses every version and copy,
under every `memory_id` its key held, its edges are written `deleted` only once nothing
of it reads, and the other decision of the document stays.

A defect these fail on: a statement of `DECISION_PURGE_TABLES` the table refuses, an id
of an earlier incarnation left in a table, an edge written `deleted` while a row of its
key is readable, the history's mutation sent twice, and a purge that reaches another
key. Under the Postgres authority also the heads, revisions, their unconfirmed markers
and content keys, and the evidence the purge keeps (the `integration-postgres` job).
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any
from uuid import UUID

import pytest

from server.core import pg
from server.core.ch import get_client
from server.memory.app import decision_purge
from server.memory.domain.lineage import EXTRACTOR_AGENT
from tests.integration import _lineage as lineage
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

URI = "design/storage.md"


@pytest.fixture
async def org(ch_client: Any, monkeypatch: pytest.MonkeyPatch) -> str:
    """A fresh org, with this process's client connected and the fake model chosen."""
    from server.settings import Settings, settings

    await get_client().connect()
    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(Settings, "llm_provider_inferred", lambda self: False)
    return unique_org("dcpurge")


async def _purge(org: str, ns: str, key: str) -> list[int]:
    """`purge_decisions` called until it confirms the key; each call's answer. Between
    calls, an unconfirmed key keeps its edges."""
    answers: list[int] = []
    for _ in range(60):
        answers.append(
            await decision_purge.purge_decisions(
                org,
                [(ns, EXTRACTOR_AGENT, "-", "-", key)],
                cause="retention",
                pass_id="p_dc",
                vectors="now",
            )
        )
        if answers[-1]:
            return answers
        assert {e["state"] for e in await lineage.edges(org, memory_key=key)} == {"live"}
        await asyncio.sleep(0.5)
    raise AssertionError(f"the key never read clean: {answers}")


async def _count(table: str, where: str, params: dict[str, Any]) -> int:
    row = await get_client().query_one(f"SELECT count() AS n FROM {table} WHERE {where}", params)
    return int((row or {}).get("n") or 0)


async def _ids_left(org: str, ns: str, key: str, ids: list[str]) -> dict[str, int]:
    """Rows of the key in every ClickHouse table of the purge that names a memory: by its
    ids where the table holds them, else by the key under the extractor's identity."""
    named = {
        str(r["table"])
        for r in await get_client().query_all(
            "SELECT table FROM system.columns WHERE database = 'loom' AND name = 'memory_id'"
        )
    }
    out = {}
    for table in (
        "memory",
        "memory_versions",
        "memory_embeddings",
        "entity_type_rows",
        "entity_edge_rows",
        "entity_triple_rows",
        "memory_code_links",
    ):
        which = (
            "toString(memory_id) IN {ids:Array(String)}"
            if table in named
            else "agent = {agent:String} AND memory_key = {key:String}"
        )
        n = await _count(
            f"loom.{table}",
            f"org = {{org:String}} AND namespace = {{ns:String}} AND {which}",
            {"org": org, "ns": ns, "ids": ids, "key": key, "agent": EXTRACTOR_AGENT},
        )
        if n:
            out[table] = n
    return out


async def _purge_one_of_two(org: str) -> tuple[str, str, list[int]]:
    """Mine the document's two decisions, purge one and check ClickHouse: no row of the
    purged one, its edge `deleted`, a repeat that sends no second history mutation, the
    other decision live. Answers the purged memory id, the kept one and the markers put
    on the purged one's revisions (`_mark`)."""
    ns = "decisions"
    await lineage.add(org, ns, URI)
    keys = sorted(await lineage.mine(org, ns, URI))
    assert len(keys) == 2
    gone, kept = keys
    rows = await lineage.rows(org, ns)
    gone_id, kept_id = rows[gone]["memory_id"], rows[kept]["memory_id"]
    assert await _ids_left(org, ns, gone, [gone_id])

    marked = await _mark(org, [gone_id])
    answers = await _purge(org, ns, gone)
    assert answers[-1] == 1
    assert await _ids_left(org, ns, gone, [gone_id]) == {}
    (edge,) = await lineage.edges(org, memory_key=gone)
    assert (edge["state"], edge["cause"], edge["source_uri"], edge["quotes"]) == (
        "deleted",
        "retention",
        "",
        "[]",
    )
    # A repeat finds nothing left and sends no second history mutation.
    assert (
        await decision_purge.purge_decisions(
            org,
            [(ns, EXTRACTOR_AGENT, "-", "-", gone)],
            cause="retention",
            pass_id="p",
            vectors="now",
        )
        == 1
    )
    mutations = await _count(
        "system.mutations",
        "database = 'loom' AND table = 'memory_versions' AND position(command, {org:String}) > 0",
        {"org": org},
    )
    assert mutations == 1

    after = await lineage.rows(org, ns)
    assert set(after) == {kept} and after[kept]["memory_id"] == kept_id
    assert {e["state"] for e in await lineage.edges(org, memory_key=kept)} == {"live"}
    return gone_id, kept_id, marked


@pytest.mark.skipif(pg.enabled(), reason="the Postgres authority's case checks this too")
async def test_a_purged_decision_leaves_every_table_and_the_other_stays(org: str) -> None:
    await _purge_one_of_two(org)


@pytest.mark.skipif(not pg.enabled(), reason="the Postgres authority's heads and evidence")
async def test_a_purged_decision_leaves_postgres_and_its_id_stays_as_evidence(org: str) -> None:
    """Under the Postgres authority the purged decision has no head, revision, unconfirmed
    marker or content key left and its id is kept in `loom.erased_memories`; the other
    keeps its head."""
    gone_id, kept_id, marked = await _purge_one_of_two(org)
    assert marked
    assert await _pg_left(org, [gone_id], marked) == {"erased": 1}
    assert (await _pg_left(org, [kept_id]))["heads"] == 1


async def _purge_both_incarnations(org: str) -> tuple[list[str], list[int]]:
    """A key deleted and written again holds two memory ids; the purge reads both from
    the history and deletes the ClickHouse rows of both. Answers the two ids and the
    markers put on their revisions (`_mark`)."""
    ns = "decisions"
    await lineage.add(org, ns, URI)
    await lineage.mine(org, ns, URI)
    first = await lineage.rows(org, ns)
    key = sorted(first)[0]
    first_id = first[key]["memory_id"]
    await _tombstone(org, ns, key)
    await _write_again(org, ns, key)
    second_id = (await lineage.rows(org, ns))[key]["memory_id"]
    assert second_id != first_id

    ids = [first_id, second_id]
    marked = await _mark(org, ids)
    await _purge(org, ns, key)
    assert await _ids_left(org, ns, key, ids) == {}
    return ids, marked


@pytest.mark.skipif(pg.enabled(), reason="the Postgres authority's case checks this too")
async def test_every_incarnation_of_a_key_is_purged(org: str) -> None:
    await _purge_both_incarnations(org)


@pytest.mark.skipif(not pg.enabled(), reason="the Postgres authority's heads and evidence")
async def test_every_incarnation_of_a_key_leaves_postgres(org: str) -> None:
    """Under the Postgres authority neither id keeps a head, revision, unconfirmed marker
    or content key, and both are kept in `loom.erased_memories`."""
    ids, marked = await _purge_both_incarnations(org)
    assert marked
    assert await _pg_left(org, ids, marked) == {"erased": 2}


async def _write_again(org: str, ns: str, key: str) -> None:
    """The extractor's write of `key` over its tombstoned head: a new memory id."""
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app.write import handle_memory_set
    from server.memory.domain.provenance import pipeline_actor

    with pipeline_actor(SYNC_WORKER_ACTOR):
        await handle_memory_set(
            MemorySetInput(
                org=org,
                namespace=ns,
                agent=EXTRACTOR_AGENT,
                memory_key=key,
                memory_type="decision",
                value="Readers fetch two pages of rows at a time.",
                source_class="derived",
            )
        )
    await lineage.projected(org, ns)


async def _tombstone(org: str, ns: str, key: str) -> None:
    """The extractor's row of `key` tombstoned through `memory.delete`, as a person's
    delete leaves it: the next mining draws a new id."""
    from server.memory.api.models_crud import MemoryDeleteInput
    from server.memory.app.handlers import handle_memory_delete

    with lineage.as_person(org, [ns], "ana@example.com"):
        await handle_memory_delete(
            MemoryDeleteInput(org=org, namespace=ns, agent=EXTRACTOR_AGENT, memory_key=key)
        )
    await lineage.projected(org, ns)


async def _mark(org: str, ids: list[str]) -> list[int]:
    """Under the Postgres authority, the unconfirmed marker a clear on a replicated
    ClickHouse leaves on each revision of the ids (`pg_memory._mark_sql`): the markers'
    ids. On one server Loom writes no marker and neither sweeps nor waits on one, so these
    stay until a delete. Under ClickHouse none."""
    if not pg.enabled():
        return []
    from server.memory.store import pg_memory

    revisions = await pg.fetch(
        "SELECT namespace, seq, committed_at FROM loom.memory_journal WHERE org = $1"
        " AND memory_id = ANY($2::uuid[])",
        org,
        [UUID(i) for i in ids],
    )
    n = len(revisions)
    markers = await pg.fetch(
        f"{pg_memory._mark_sql()} RETURNING id",
        [org] * n,
        [r["namespace"] for r in revisions],
        [r["seq"] for r in revisions],
        [r["committed_at"] for r in revisions],
        [pg_memory.MEMORY_ROW] * n,
        [""] * n,
    )
    return [int(m["id"]) for m in markers]


async def _pg_left(org: str, ids: list[str], marked: Sequence[int] = ()) -> dict[str, int]:
    """Under the Postgres authority: heads, revisions and content keys of the ids, the
    `marked` unconfirmed markers left (`_mark`), and how many of the ids the purge kept as
    evidence."""
    async with pg.connection() as conn:
        out = {
            "heads": await conn.fetchval(
                "SELECT count(*) FROM loom.memory_current WHERE org = $1"
                " AND memory_id = ANY($2::uuid[])",
                org,
                [UUID(i) for i in ids],
            ),
            "revisions": await conn.fetchval(
                "SELECT count(*) FROM loom.memory_revisions WHERE org = $1"
                " AND memory_id = ANY($2::uuid[])",
                org,
                [UUID(i) for i in ids],
            ),
            "keys": await conn.fetchval(
                "SELECT count(*) FROM loom.content_keys WHERE org = $1"
                " AND key_id = ANY($2::uuid[])",
                org,
                [UUID(i) for i in ids],
            ),
            "markers": await conn.fetchval(
                "SELECT count(*) FROM loom.memory_unconfirmed WHERE org = $1"
                " AND id = ANY($2::bigint[])",
                org,
                list(marked),
            ),
            "erased": await conn.fetchval(
                "SELECT count(DISTINCT memory_id) FROM loom.erased_memories WHERE org = $1"
                " AND memory_id = ANY($2::uuid[])",
                org,
                [UUID(i) for i in ids],
            ),
        }
    return {k: int(v) for k, v in out.items() if v}
