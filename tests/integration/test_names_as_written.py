"""No write path stores a name the alias map resolved: rows, edges, triples, derived facts,
types and vectors hold each name as written, and only reads resolve it.

Before any write the namespace's map joins `tom` to `thomas`, and holds `acme-corp`, which
a new `acme corp` joins as a spelling variant when a write names it. A point write, a
bulk write and the replay of a failed bulk projection then name `Tom` and `Acme Corp`,
and every table that holds an entity name holds `tom` and `acme corp`, never `thomas` or
`acme-corp`. The replay's failure carries the entity map an older build recorded with
it, which the replay does not read. Run in process against a live ClickHouse; skips
without LOOM_CH_HOST."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.memory.store import entity_identity as identity
from tests.integration._eventually import eventually
from tests.integration._resources import unique_org

AGENT = "names-as-written"
WRITTEN = {"tom", "acme corp"}
RESOLVED = {"thomas", "acme-corp"}
ENTITIES = ["Tom", "Acme Corp"]
RELATION = ("Tom", "works_at", "Acme Corp")
# Above any version a write stamps now: the test's join is the name's newest map row.
_LATEST = 2**62
# Every column that holds an entity name, by table.
NAME_COLUMNS = {
    "loom.memory": "entities",
    "loom.memory_versions": "entities",
    "loom.memory_embeddings": "entities",
    "loom.entity_edges": "[entity_a, entity_b]",
    "loom.entity_edge_rows": "[entity_a, entity_b]",
    "loom.entity_edge_memories": "[entity_a, entity_b]",
    "loom.entity_degree": "[entity]",
    "loom.entity_triples": "[subject, object]",
    "loom.entity_triple_rows": "[subject, object]",
    "loom.entity_triple_memories": "[subject, object]",
    "loom.derived_facts": "[subject, object]",
    "loom.entity_type_rows": "[entity]",
    "loom.entity_vectors": "[entity_text]",
}


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


@pytest.fixture
async def ns(ch: Any) -> tuple[str, str]:
    """A fresh org's namespace whose map joins `tom` to `thomas` and holds `acme-corp`,
    each name filed under its blocking keys as a write files it."""
    org, namespace = unique_org("names-written"), "names"
    pairs = [("thomas", "thomas"), ("tom", "thomas"), ("acme-corp", "acme-corp")]
    await identity.insert_keys(ch, identity.key_rows(org, namespace, [m for m, _ in pairs]))
    await identity.insert_map_rows(
        ch,
        [
            {
                "org": org,
                "namespace": namespace,
                "mention_text": m,
                "canonical_text": c,
                "strategy": "self" if m == c else "variant",
                "version": _LATEST,
            }
            for m, c in pairs
        ],
    )
    return org, namespace


async def _stored(ch: Any, org: str, namespace: str) -> dict[str, set[str]]:
    """The entity names each table holds for the namespace."""
    out: dict[str, set[str]] = {}
    for table, names in NAME_COLUMNS.items():
        rows = await ch.query_all(
            f"SELECT DISTINCT arrayJoin({names}) AS name FROM {table}"
            " WHERE org = {org:String} AND namespace = {ns:String}"
            " SETTINGS select_sequential_consistency = 1",
            params={"org": org, "ns": namespace},
        )
        out[table] = {str(r["name"]) for r in rows}
    return out


async def _holding(ch: Any, org: str, namespace: str, tables: set[str]) -> dict[str, set[str]]:
    """The names each table holds, once every table of `tables` holds the two names."""

    async def landed() -> dict[str, set[str]] | None:
        stored = await _stored(ch, org, namespace)
        return stored if all(stored[t] >= WRITTEN for t in tables) else None

    return await eventually(landed, max_wait=20.0, description=f"names in {sorted(tables)}")


def _assert_as_written(stored: dict[str, set[str]]) -> None:
    resolved = {table: names & RESOLVED for table, names in stored.items() if names & RESOLVED}
    assert not resolved, f"a write stored a name the map resolved: {resolved}"
    assert set().union(*stored.values()) == WRITTEN, stored


async def _mapped(ch: Any, org: str, namespace: str) -> dict[str, str]:
    rows = await identity.map_rows(ch, org=org, namespace=namespace, names=sorted(WRITTEN))
    return {name: row.canonical for name, row in rows.items()}


async def _point_write(org: str, namespace: str, key: str, *, relations: bool) -> str:
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import after_write
    from server.memory.app.write import handle_memory_set

    out = await handle_memory_set(
        MemorySetInput(
            org=org,
            namespace=namespace,
            agent=AGENT,
            memory_key=key,
            value="Tom works at Acme Corp.",
            entities=ENTITIES,
            relations=[RELATION] if relations else [],
        )
    )
    await after_write.drain()
    return str(out.memory_id)


async def test_a_point_write_stores_the_names_as_written(ch: Any, ns: tuple[str, str]) -> None:
    """Fails when `memory.set` stores `thomas` for `tom` on its row, edges or triples."""
    org, namespace = ns
    await _point_write(org, namespace, "job", relations=True)
    stored = await _holding(
        ch, org, namespace, {"loom.memory", "loom.entity_edges", "loom.entity_triples"}
    )
    _assert_as_written(stored)
    # The write mapped its new spelling: the rows keep it as written all the same.
    assert await _mapped(ch, org, namespace) == {"tom": "thomas", "acme corp": "acme-corp"}


async def test_a_bulk_write_stores_the_names_as_written(ch: Any, ns: tuple[str, str]) -> None:
    """Fails when `memory.bulk_set` stores `thomas` for `tom` on its row, edges, triples,
    derived facts, type rows or vectors."""
    from server.memory.api.models_bulk import MemoryBulkSetInput, _BulkSetEntry
    from server.memory.app.bulk_set import handle_memory_bulk_set

    org, namespace = ns
    await handle_memory_bulk_set(
        MemoryBulkSetInput(
            org=org,
            namespace=namespace,
            agent=AGENT,
            entries=[
                _BulkSetEntry(
                    memory_key="job",
                    value="Tom works at Acme Corp.",
                    entities=ENTITIES,
                    relations=[RELATION],
                    derived=[{"subject": "Tom", "predicate": "works_at", "object": "Acme Corp"}],
                )
            ],
        ),
        # The types an extraction would give, as `memory.set_from_messages` hands them on.
        entity_types={"job": {"tom": "person", "acme corp": "organization"}},
    )
    tables = {
        "loom.memory",
        "loom.entity_edges",
        "loom.entity_triples",
        "loom.derived_facts",
        "loom.entity_type_rows",
        "loom.entity_vectors",
    }
    _assert_as_written(await _holding(ch, org, namespace, tables))
    assert await _mapped(ch, org, namespace) == {"tom": "thomas", "acme corp": "acme-corp"}


async def test_a_replayed_projection_stores_the_names_as_written(
    ch: Any, ns: tuple[str, str]
) -> None:
    """A point write states no relation and writes no vector; the bulk projections an
    older build recorded as failed for its row, with the entity map it resolved, replay.
    Fails when the replay stores `thomas` for `tom` on the triples, vectors or edges it
    writes."""
    from server.memory.api.models_bulk import MemoryBulkSetInput, _BulkSetEntry, _BulkSetResult
    from server.memory.app.projection_errors import bulk_projection_payload
    from server.memory.app.projection_failures import (
        record_projection_failure,
        retry_projection_failures,
    )

    org, namespace = ns
    memory_id = await _point_write(org, namespace, "job", relations=False)
    (head,) = await ch.query_all(
        "SELECT version FROM loom.memory FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String} AND memory_id = {id:UUID}"
        " SETTINGS select_sequential_consistency = 1",
        params={"org": org, "ns": namespace, "id": memory_id},
    )
    write = MemoryBulkSetInput(
        org=org,
        namespace=namespace,
        agent=AGENT,
        entries=[
            _BulkSetEntry(
                memory_key="job",
                value="Tom works at Acme Corp.",
                entities=ENTITIES,
                relations=[RELATION],
            )
        ],
    )
    results = [_BulkSetResult(memory_key="job", version=head["version"], memory_id=memory_id)]
    payload = {
        **bulk_projection_payload(write, results),
        "triples_entity_map": {"tom": "thomas", "acme corp": "acme-corp"},
    }
    for projection in ("entity_edges", "entity_triples", "entity_vectors"):
        await record_projection_failure(
            org=org,
            namespace=namespace,
            agent=AGENT,
            projection=projection,
            source_operation="memory.bulk_set",
            source_resource_id="memory.bulk_set:-:-",
            memory_keys=["job"],
            error="insert timed out",
            payload=payload,
            ch=ch,
        )
    retried = await retry_projection_failures(org=org, namespace=namespace, ch=ch)
    assert sorted((r.projection, r.resolved) for r in retried) == [
        ("entity_edges", True),
        ("entity_triples", True),
        ("entity_vectors", True),
    ], retried
    stored = await _holding(ch, org, namespace, {"loom.entity_triples", "loom.entity_vectors"})
    _assert_as_written(stored)
