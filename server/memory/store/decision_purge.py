"""The ClickHouse statements of the decision purge (`server/memory/app/decision_purge.py`):
every version and copy of the extractor's decisions, under every `memory_id` a key ever
held, removed when the document they were mined from is removed for privacy.

Each statement names the extractor's identity (`lineage.EXTRACTOR_AGENT`, user and session
`'-'`), the group's literal keys, or every id the purge read for them, so a repeat is a
no-op and nothing of another writer's goes. `loom.memory_versions`, `entity_edge_rows` and
`entity_triple_rows` carry projections, so they take a mutation (`ALTER TABLE ... DELETE`):
sent only when the table holds a row of the group and has no unfinished mutation, never
waited for; `residue` says when they are done. Every other table takes a lightweight
delete waited for on every replica.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime
from typing import Any, Final, Literal

from server.core import ch_params
from server.core.ch import sequential_reads
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.core.vectors.index import state as index_state
from server.memory.domain.lineage import CASCADE_ACTOR, EXTRACTOR_AGENT
from server.memory.domain.vector_index import MEMORY_INDEX

# Every table that holds an extractor decision's text, a copy of it, or what opens it,
# and how the purge removes it (tests/unit/test_decision_purge_coverage.py).
DECISION_PURGE_TABLES: Final = {
    "pg:loom.memory_current": "heads, in delete_pg_memory_keys",
    # pinned to pg_followers.delete_revisions_sql in tests/unit/test_pg_authority.py
    "pg:loom.memory_revisions": "the revisions an older build left, in delete_pg_memory_keys",
    "pg:loom.memory_deliveries": "the deliveries of the ids' revisions, in delete_pg_memory_keys",
    # by pg_followers.UNMARKED_CTE, checked in tests/integration/test_decision_purge.py
    "pg:loom.memory_unconfirmed": "the deleted revisions' markers, in delete_pg_memory_keys",
    "pg:loom.memory_usage_counters": "usage counters of the ids",
    # pinned equal to pg_followers.FOLLOWERS in tests/unit/test_pg_authority.py
    "pg:loom.memory_journal": "journal rows of the ids, in delete_pg_memory_keys",
    "pg:loom.memory_vector_stage": "staged vectors of the ids, in delete_pg_memory_keys",
    "pg:loom.memory_redactions": "redaction rows of the ids, in delete_pg_memory_keys",
    # pinned to pg_followers.DELETE_CONTENT_KEYS_SQL in tests/unit/test_pg_authority.py
    "pg:loom.content_keys": "the ids' content keys, in delete_pg_memory_keys",
    "pg:loom.jobs": "a transfer payload's copy of an id, scrubbed (jobs.scrub_memories)",
    "loom.memory_embeddings": "lightweight delete by identity and key, then the vectors request",
    "loom.memory_vectors": (
        "request_purge_within or request_purge(MEMORY_INDEX), by `vectors`: a purge rebuild"
        " drops the copies"
    ),
    "loom.memory_records": "the extractor identity's records of the keys",
    "loom.memory_record_versions": "the same, every version",
    "loom.memory_record_fields": "by the record ids read first",
    "loom.memory_record_conflicts": "conflicts naming the ids",
    "loom.memory_chunks": "a long value's chunks (parent_memory_key, session '-')",
    "loom.memory_doc_stats": "lexical statistics, by identity and key",
    "loom.memory_reinforcement": "reinforcement rows, by identity and key",
    "loom.entity_type_rows": "entity type rows, by memory_id",
    "loom.entity_edge_rows": "ALTER TABLE ... DELETE by memory_id (projection by_fact)",
    "loom.entity_triple_rows": "ALTER TABLE ... DELETE by memory_id (projection by_fact)",
    "loom.entity_edge_memories": "key links, only for keys no other live row holds",
    "loom.entity_triple_memories": "key links, as entity_edge_memories",
    "loom.entity_edges": "edges every link of which was a purged key (graph_owned_only, by hash)",
    "loom.entity_triples": (
        "triples every link of which was a purged key (graph_owned_only, by hash)"
    ),
    "loom.entity_vectors": "by the extractor identity and key",
    "loom.memory_categories": "key links, as entity_edge_memories",
    "loom.derived_facts": "key links, as entity_edge_memories",
    "loom.memory_code_links": "code links, by memory_id",
    "loom.memory_event_refs": "event references, by memory_id",
    "loom.memory_instruction_refs": "instruction references, by memory_id",
    "loom.memory_belief_sources": "belief sources, by memory_id",
    "loom.code_answers": "cached answers whose memory_keys name a purged key",
    "loom.memory_ask_precedents": "precedents citing a purged key",
    "loom.memory_versions": (
        "ALTER TABLE ... DELETE (projection by_key); never awaited; residue-checked before"
        " the edges"
    ),
    "loom.memory": "lightweight delete by identity and key, last",
    "loom.decision_sources": (
        "every edge of the key, in any state (refused included), written deleted with no"
        " text and no address once the residue check is clean; deleted outright for cause"
        " erasure (set_edge_state)"
    ),
}
# Tables naming a memory by key or id that the purge leaves, and why.
NOT_PURGED: Final = {
    "loom.agent_events": "event log rows name a key hash (decision:<hex>), never decision text",
    "loom.agent_events_private": "as agent_events: key hashes, never decision text",
    "loom.delete_version_checks": "bookkeeping of a delete's check, keys only, TTL",
    "loom.erasure_reversals": "an erasure's reversal record, keys only, TTL",
    "loom.knowledge_suite_results": "a regression suite's record of a key, no decision text",
    "loom.knowledge_suites": "a suite's definition names keys, no decision text",
    "loom.learnings_queue": "learning candidates are not extractor decisions",
    "loom.llm_response_cache": "7-day TTL; never served after the evidence changes",
    "loom.memory_chunk_sources": "conversation chunks' sources; extractor decisions have none",
    "loom.memory_code_link_queue": "a queue with a TTL, keys only",
    "loom.memory_projection_failures": "operator queue with a TTL, keys only",
    "loom.memory_served_daily": "usage counts by id, no content",
    "loom.memory_usage_events": "usage events by id, no content",
    "loom.memory_usage_totals": "usage totals by id, no content",
    "loom.memory_user_corrections": "a person's correction of their own memories",
    "loom.memory_webhook_outbox": "delivery queue with a TTL",
    "loom.procedure_runs": "runs of procedures, never extractor decisions",
    "loom.shared": "a promoted copy is a person's write (memory.promote)",
    "loom.shared_versions": "history of promoted copies, as loom.shared",
}
# The tables a purge deletes from by mutation: each carries a projection.
MUTATION_TABLES: Final = ("memory_versions", "entity_edge_rows", "entity_triple_rows")
GROUP_KEYS: Final = 500  # not a setting: the keys one group's statements name

_NS: Final = "org = {org:String} AND namespace = {ns:String}"
# The extractor's identity in a namespace: its decisions are never another writer's.
_MINE: Final = (
    _NS + " AND agent = {agent:String} AND user_id = '-' AND session_id = '-'"
    " AND memory_key IN {keys:Array(String)}"
)
_IDS: Final = _NS + " AND memory_id IN {ids:Array(UUID)}"
_SYNC: Final = " SETTINGS lightweight_deletes_sync = 2"
# The extractor's decision records of the keys.
_RECORDS: Final = (
    _NS + " AND schema_name = 'decision' AND identity_agent = {agent:String}"
    " AND user_id = '-' AND session_id = '-' AND memory_key IN {keys:Array(String)}"
)
# Each table a lightweight delete takes after the embeddings, in order, with its rows of
# the group: the record fields before their records, which find them.
_DELETES: Final = (
    ("loom.memory_record_fields", _NS + " AND record_id IN {record_ids:Array(UUID)}"),
    ("loom.memory_record_versions", _RECORDS),
    ("loom.memory_records", _RECORDS),
    (
        "loom.memory_record_conflicts",
        _NS + " AND (prior_memory_id IN {ids:Array(UUID)}"
        " OR incoming_memory_id IN {ids:Array(UUID)})",
    ),
    (
        "loom.memory_chunks",
        _NS + " AND agent = {agent:String} AND user_id = '-' AND session_id = '-'"
        " AND parent_memory_key IN {keys:Array(String)}",
    ),
    ("loom.memory_doc_stats", _MINE),
    (
        "loom.memory_reinforcement",
        _NS + " AND agent = {agent:String} AND user_id = '-'"
        " AND memory_key IN {keys:Array(String)}",
    ),
    ("loom.entity_type_rows", _IDS),
)
# The key-link tables, for the keys no other identity holds: a link names a key, no
# writer, so another writer's key keeps its links.
_LINKS: Final = (
    "loom.entity_edge_memories",
    "loom.entity_triple_memories",
    "loom.memory_categories",
    "loom.derived_facts",
)
# The deletes after the graph: the extractor's entity vectors, by-id refs, and the caches
# that cite a purged key.
_AFTER_GRAPH: Final = (
    (
        "loom.entity_vectors",
        _NS + " AND agent = {agent:String} AND user_id = '-'"
        " AND memory_key IN {keys:Array(String)}",
    ),
    ("loom.memory_code_links", _IDS),
    ("loom.memory_event_refs", _IDS),
    ("loom.memory_instruction_refs", _IDS),
    ("loom.memory_belief_sources", _IDS),
    ("loom.code_answers", _NS + " AND hasAny(memory_keys, {keys:Array(String)})"),
    (
        "loom.memory_ask_precedents",
        _NS + " AND hasAny(arrayConcat(window_keys, cited_keys), {keys:Array(String)})",
    ),
)
# Each graph table, its key-link table and the columns of its graph key: constants, never
# input.
GRAPH_PAIRS: Final = (
    ("loom.entity_edges", "loom.entity_edge_memories", "entity_a, entity_b"),
    ("loom.entity_triples", "loom.entity_triple_memories", "subject, relation, object"),
)


def _scope(org: str, namespace: str, keys: Sequence[str]) -> dict[str, Any]:
    return {"org": org, "ns": namespace, "agent": EXTRACTOR_AGENT, "keys": sorted(set(keys))}


def _all_ids(ids: Mapping[str, Collection[str]]) -> list[str]:
    return sorted({str(i) for held in ids.values() for i in held})


async def incarnations(
    org: str, namespace: str, keys: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, set[str]]:
    """Every `memory_id` each key held in `loom.memory_versions`, every version read (no
    FINAL): a write over a tombstoned head draws a new id, so a key mined again after a
    retire has one per incarnation. Read with sequential consistency."""
    with sequential_reads():
        rows = await query_all_sliced(
            ch or _default_client(),
            "SELECT memory_key, groupUniqArray(toString(memory_id)) AS ids"
            f" FROM loom.memory_versions WHERE {_MINE} GROUP BY memory_key",
            _scope(org, namespace, keys),
            "keys",
        )
    return {str(r["memory_key"]): {str(i) for i in r["ids"]} for r in rows}


async def record_ids(
    org: str, namespace: str, keys: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, set[str]]:
    """The decision records of each key, every version, by record id."""
    with sequential_reads():
        rows = await query_all_sliced(
            ch or _default_client(),
            "SELECT memory_key, groupUniqArray(toString(record_id)) AS ids"
            f" FROM loom.memory_record_versions WHERE {_RECORDS} GROUP BY memory_key",
            _scope(org, namespace, keys),
            "keys",
        )
    return {str(r["memory_key"]): {str(i) for i in r["ids"]} for r in rows}


async def shared_keys(
    org: str, namespace: str, keys: Sequence[str], *, ch: _CHClient | None = None
) -> set[str]:
    """Of `keys`, those another identity holds live: their links stay."""
    with sequential_reads():
        rows = await query_all_sliced(
            ch or _default_client(),
            f"SELECT DISTINCT memory_key FROM loom.memory FINAL WHERE {_NS}"
            " AND memory_key IN {keys:Array(String)} AND tombstoned_at IS NULL"
            " AND NOT (agent = {agent:String} AND user_id = '-' AND session_id = '-')",
            _scope(org, namespace, keys),
            "keys",
        )
    return {str(r["memory_key"]) for r in rows}


async def unfinished_mutations(
    *, tables: Sequence[str] = MUTATION_TABLES, ch: _CHClient | None = None
) -> dict[str, int]:
    """Unfinished mutations of each table, any writer's; a table with none is absent."""
    rows = await (ch or _default_client()).query_all(
        "SELECT table, count() AS n FROM system.mutations WHERE database = 'loom'"
        " AND is_done = 0 AND table IN {tables:Array(String)} GROUP BY table",
        {"tables": list(tables)},
    )
    return {str(r["table"]): int(r["n"]) for r in rows}


_HOLDS: Final = {
    "memory_versions": f"SELECT 1 FROM loom.memory_versions WHERE {_MINE} LIMIT 1",
    "entity_edge_rows": f"SELECT 1 FROM loom.entity_edge_rows WHERE {_IDS} LIMIT 1",
    "entity_triple_rows": f"SELECT 1 FROM loom.entity_triple_rows WHERE {_IDS} LIMIT 1",
}


async def holds_rows(
    table: str,
    org: str,
    namespace: str,
    keys: Sequence[str],
    ids: Mapping[str, Collection[str]],
    *,
    ch: _CHClient | None = None,
) -> bool:
    """Whether a mutation table still holds a row of the group: `memory_versions` by the
    keys, the entity tables by every id of every key. Sequential."""
    params = {**_scope(org, namespace, keys), "ids": _all_ids(ids)}
    if table != "memory_versions" and not params["ids"]:
        return False
    with sequential_reads():
        return bool(await (ch or _default_client()).query_all(_HOLDS[table], params))


async def delete_embeddings(
    org: str,
    namespace: str,
    keys: Sequence[str],
    *,
    vectors: Literal["now", "window"],
    due_by: datetime | None = None,
    ch: _CHClient | None = None,
) -> None:
    """The keys' embedding rows, then the request that drops their copies in the memory
    index: `window` joins the namespace's purge window (closed no later than `due_by`),
    `now` asks for the rebuild at the next audit."""
    client = ch or _default_client()
    await client.execute(
        f"DELETE FROM loom.memory_embeddings WHERE {_MINE}{_SYNC}", _scope(org, namespace, keys)
    )
    if vectors == "window":
        await index_state.request_purge_within(
            MEMORY_INDEX, org, namespace, actor=CASCADE_ACTOR, due_by=due_by, ch=client
        )
    else:
        await index_state.request_purge(
            MEMORY_INDEX, org, namespace, actor=CASCADE_ACTOR, ch=client
        )


async def delete_rows(
    org: str,
    namespace: str,
    keys: Sequence[str],
    ids: Mapping[str, Collection[str]],
    records: Collection[str],
    *,
    ch: _CHClient | None = None,
) -> int:
    """The lightweight deletes before the entity mutations: records, conflicts, chunks,
    statistics, reinforcement and entity type rows. Answers the statements sent."""
    client = ch or _default_client()
    params = {**_scope(org, namespace, keys), "ids": _all_ids(ids), "record_ids": sorted(records)}
    sent = 0
    for table, where in _DELETES:
        if ("{ids:" in where and not params["ids"]) or (
            "{record_ids:" in where and not params["record_ids"]
        ):
            continue
        await client.execute(f"DELETE FROM {table} WHERE {where}{_SYNC}", params)
        sent += 1
    return sent


async def delete_entity_rows(
    org: str, namespace: str, ids: Mapping[str, Collection[str]], *, ch: _CHClient | None = None
) -> list[str]:
    """The mutation of each entity table holding a row of the ids and running none:
    never waited for. Answers the tables sent."""
    client = ch or _default_client()
    params = {"org": org, "ns": namespace, "ids": _all_ids(ids)}
    if not params["ids"]:
        return []
    running = await unfinished_mutations(tables=MUTATION_TABLES[1:], ch=client)
    sent: list[str] = []
    if "entity_edge_rows" not in running and await holds_rows(
        "entity_edge_rows", org, namespace, [], ids, ch=client
    ):
        await client.execute(f"ALTER TABLE loom.entity_edge_rows DELETE WHERE {_IDS}", params)
        sent.append("entity_edge_rows")
    if "entity_triple_rows" not in running and await holds_rows(
        "entity_triple_rows", org, namespace, [], ids, ch=client
    ):
        await client.execute(f"ALTER TABLE loom.entity_triple_rows DELETE WHERE {_IDS}", params)
        sent.append("entity_triple_rows")
    return sent


async def graph_owned_only(
    pair: tuple[str, str, str],
    org: str,
    namespace: str,
    keys: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> list[int]:
    """The hashes of the graph keys of `pair` every link of which is one of `keys`: those
    no other key's link keeps. Read right before their delete."""
    _, links, cols = pair
    if not keys:
        return []
    with sequential_reads():
        rows = await (ch or _default_client()).query_all(
            f"SELECT cityHash64(namespace, {cols}) AS h FROM {links} FINAL WHERE {_NS}"
            f" AND ({cols}) IN (SELECT {cols} FROM {links} WHERE {_NS}"
            " AND memory_key IN {keys:Array(String)})"
            f" GROUP BY namespace, {cols}"
            " HAVING countIf(memory_key IN {keys:Array(String)}) > 0"
            " AND countIf(memory_key NOT IN {keys:Array(String)}) = 0",
            {"org": org, "ns": namespace, "keys": sorted(set(keys))},
        )
    return sorted(int(r["h"]) for r in rows)


async def delete_graph(
    pair: tuple[str, str, str],
    org: str,
    namespace: str,
    owned: Sequence[int],
    *,
    ch: _CHClient | None = None,
) -> int:
    """The graph rows `graph_owned_only` named, by hash; both graph tables carry no
    projection. Answers the statements sent."""
    table, _, cols = pair
    client = ch or _default_client()
    sent = 0
    for part in ch_params.chunks(list(owned)):
        await client.execute(
            f"DELETE FROM {table} WHERE {_NS}"
            f" AND cityHash64(namespace, {cols}) IN {{owned:Array(UInt64)}}{_SYNC}",
            {"org": org, "ns": namespace, "owned": part},
        )
        sent += 1
    return sent


async def delete_links(
    org: str, namespace: str, keys: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The key links of `keys`, the group's keys no other identity holds."""
    if not keys:
        return 0
    client = ch or _default_client()
    for table in _LINKS:
        await client.execute(
            f"DELETE FROM {table} WHERE {_NS} AND memory_key IN {{keys:Array(String)}}{_SYNC}",
            {"org": org, "ns": namespace, "keys": sorted(set(keys))},
        )
    return len(_LINKS)


async def delete_after_graph(
    org: str,
    namespace: str,
    keys: Sequence[str],
    ids: Mapping[str, Collection[str]],
    *,
    ch: _CHClient | None = None,
) -> int:
    """The extractor's entity vectors, the by-id refs and the cached answers and
    precedents citing a key. Answers the statements sent."""
    client = ch or _default_client()
    params = {**_scope(org, namespace, keys), "ids": _all_ids(ids)}
    sent = 0
    for table, where in _AFTER_GRAPH:
        if "{ids:" in where and not params["ids"]:
            continue
        await client.execute(f"DELETE FROM {table} WHERE {where}{_SYNC}", params)
        sent += 1
    return sent


async def delete_versions(
    org: str, namespace: str, keys: Sequence[str], *, ch: _CHClient | None = None
) -> None:
    """The mutation of the keys' history, never waited for: the caller sends it once no
    entity table holds a row of their ids, since until it finishes the history is what
    names every id."""
    await (ch or _default_client()).execute(
        f"ALTER TABLE loom.memory_versions DELETE WHERE {_MINE}", _scope(org, namespace, keys)
    )


async def delete_heads(
    org: str, namespace: str, keys: Sequence[str], *, ch: _CHClient | None = None
) -> None:
    """The keys' `loom.memory` rows, last."""
    await (ch or _default_client()).execute(
        f"DELETE FROM loom.memory WHERE {_MINE}{_SYNC}", _scope(org, namespace, keys)
    )


async def residue(
    org: str,
    namespace: str,
    keys: Sequence[str],
    ids: Mapping[str, Collection[str]],
    *,
    ch: _CHClient | None = None,
) -> dict[str, int]:
    """Rows each key has left in `loom.memory`, `loom.memory_versions` and the two entity
    row tables, every incarnation's id counting for its key. Sequential, no FINAL; a key
    with none is absent."""
    client = ch or _default_client()
    params = {**_scope(org, namespace, keys), "ids": _all_ids(ids)}
    owner = {str(i): key for key, held in ids.items() for i in held}
    left: dict[str, int] = defaultdict(int)
    with sequential_reads():
        for table in ("loom.memory", "loom.memory_versions"):
            for r in await client.query_all(
                f"SELECT memory_key, count() AS n FROM {table} WHERE {_MINE} GROUP BY memory_key",
                params,
            ):
                left[str(r["memory_key"])] += int(r["n"])
        if params["ids"]:
            for table in ("loom.entity_edge_rows", "loom.entity_triple_rows"):
                for r in await client.query_all(
                    f"SELECT toString(memory_id) AS id, count() AS n FROM {table}"
                    f" WHERE {_IDS} GROUP BY memory_id",
                    params,
                ):
                    if (key := owner.get(str(r["id"]))) is not None:
                        left[key] += int(r["n"])
    return {key: n for key, n in left.items() if n}
