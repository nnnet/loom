"""Reads of loom.memory heads: point lookups by key and by id, bulk reads by
key, the namespace list and count, the change watermark and the
entity-overlap neighbours. Outputs are `MemoryRow`s or plain row dicts.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from server.core import pg, usage_counters
from server.core.datetimes import naive_utc_now
from server.core.hashing import hash_text, served_content_sha256
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.core.retention_stamps import STAMP_COLUMNS
from server.core.tag_sql import TagFilter, tag_where
from server.identity.domain.read_scope import (
    WHOLE_NAMESPACE,
    ReadFilters,
    scope_and,
    scope_where,
)
from server.memory.domain import fact_scope, memory_stage
from server.memory.domain.capture_review import SIBLING_SUFFIX
from server.memory.domain.delete_marks import DELETE_VERSION_TRACE, TRACE_BODY_SQL
from server.memory.domain.expire_reasons import ANONYMIZED_REASON, SWEEP_REASON_PREFIX
from server.memory.domain.fact_scope import ServeLine
from server.memory.domain.identity_columns import IdentityColumn
from server.memory.domain.memory_types import NON_SEARCHABLE_TYPES
from server.memory.domain.temporal_sql import LIVE_STATUSES, served_status_sql, served_statuses
from server.memory.domain.transcript_rows import TRANSCRIPT_ROW_SQL
from server.memory.store import pg_memory
from server.memory.store.instructions import REF_STATE_IDS_SQL
from server.memory.store.relocate import fetch_located
from server.memory.store.rows import (
    LIVE_HEADS_IDS_MAX,
    Identity,
    IdentityKey,
    IdHead,
    MemoryRow,
    _hydrate,
    identity_key,
    parse_memory_value,
)
from server.memory.store.sql import (
    _IDENTITY_KEY_TUPLE,
    _MEMORY_FINAL_PROJECTION,
    _SEQUENTIAL,
    PINNED_KEYS_CAP,
    SERVED_VALUE,
    _is_full_row,
    read_your_writes_enabled,
)
from server.observability import degradations

# The key columns a bulk read locates its heads by before fetching the rows
# without FINAL.
_LOCATE_COLUMNS = "memory_id, version, agent, user_id, session_id, memory_key"


# The strong bulk read's fetch — the whole row by its exact (memory_id,
# version), without FINAL, for a caller that writes from it.
_BULK_FETCH_WHOLE_SQL = (
    _MEMORY_FINAL_PROJECTION.replace("FROM loom.memory FINAL", "FROM loom.memory")
    + """
        WHERE org = {org:String}
          AND namespace = {ns:String}
          AND (memory_id, version) IN {pairs:Array(Tuple(UUID, UInt64))}
        LIMIT 1 BY memory_id, version"""
)


async def _point_lookup(
    ch: _CHClient, sql: str, params: dict[str, Any], *, fresh: bool, strong: bool = False
) -> dict[str, Any] | None:
    """One point lookup; on a miss, one more with sequential consistency when
    `fresh` says the row may have been written moments ago.

    `strong` reads with sequential consistency FIRST. A miss is not the only
    way a lagging replica lies: a row that was just re-versioned can come
    back as its previous version — a hit, so the fresh-on-miss retry never
    fires. A read-modify-write that trusts that hit re-applies work already
    folded into the newer version, and the content-hash precondition that
    should catch it is checked with the same lagging read and passes. Pay
    the metadata round-trip where the answer feeds a write."""
    if strong and read_your_writes_enabled():
        return await ch.query_one(sql.rstrip() + "\n        " + _SEQUENTIAL + "\n", params=params)
    row = await ch.query_one(sql, params=params)
    if row is None and fresh and read_your_writes_enabled():
        row = await ch.query_one(sql.rstrip() + "\n        " + _SEQUENTIAL + "\n", params=params)
    return row


async def get_by_key(
    identity: Identity,
    memory_key: str,
    *,
    scope: ReadFilters,
    ch: _CHClient | None = None,
    include_tombstoned: bool = False,
    include_usage_totals: bool = False,
    fresh: bool = False,
    strong: bool = False,
    include_expired: bool = True,
) -> MemoryRow | None:
    """Return the active memory at this identity + key, or None.

    `include_expired=False` hides a row whose `expires_at` has passed, the
    way search does; the default keeps expired rows visible because most
    callers are write paths that must carry the row's columns
    forward (set, touch, lock, delete) or decide about its expiry
    (update_by_id's EXPIRED).

    FINAL because loom.memory is ReplacingMergeTree(version).

    `include_tombstoned=True` keeps tombstoned rows so callers
    (memory.restore) can rebuild a full version row via
    build_memory_version_row.

    `scope`: the request's read scope (`identity.domain.read_scope`); a
    write path that reads the row it replaces passes `WHOLE_NAMESPACE`.
    """
    ch = ch or _default_client()
    if pg.enabled():
        head = await pg_memory.head_by_key(
            (
                identity.org,
                identity.namespace,
                identity.agent,
                identity.user_id,
                identity.session_id,
                memory_key,
            ),
            scope=scope,
            include_tombstoned=include_tombstoned,
            include_expired=include_expired,
        )
        if head is None:
            return None
        hydrated = _hydrate(head)
        return await _overlay_usage_totals(hydrated, ch) if include_usage_totals else hydrated
    tomb_clause = "" if include_tombstoned else "AND tombstoned_at IS NULL"
    if not include_expired:
        tomb_clause += " AND (expires_at IS NULL OR expires_at > now())"
    params: dict[str, Any] = {
        "org": identity.org,
        "ns": identity.namespace,
        "agent": identity.agent,
        "uid": identity.user_id,
        "sid": identity.session_id,
        "key": memory_key,
    }
    # Wildcard agent ⇒ namespace-wide lookup, matching how memory.list /
    # memory.search treat `*` ("drop the per-agent filter"). Used by the
    # dashboard search re-fetch to hydrate a hit whose writer agent the caller
    # doesn't know. Ambiguity across agents sharing a key is resolved to the
    # most-recently-written row.
    if identity.agent == "*":
        identity_clause = ""
        order_clause = "ORDER BY version DESC, created_at DESC"
    else:
        identity_clause = (
            "AND agent = {agent:String} AND user_id = {uid:String} AND session_id = {sid:String}"
        )
        order_clause = ""
    identity_clause += scope_and(scope, params)
    # The sort key goes in PREWHERE, applied per
    # part before the FINAL merge, so only the granules that hold the key
    # read their remaining ~60 columns. Sort-key columns are identical across
    # a row's versions, so the filter cannot drop a newer version or
    # resurrect an older one; `tombstoned_at` and `expires_at` are not key
    # columns and stay in WHERE, after the merge.
    where_clause = f"WHERE {tomb_clause[4:]}" if tomb_clause.startswith("AND ") else ""
    # A point read's cost is the value column of the granule that holds the
    # row, whatever the statement shape (the same row read with or without
    # FINAL, located first or not, costs one granule); the table's granule is
    # small. One statement.
    row = await _point_lookup(
        ch,
        f"""{_MEMORY_FINAL_PROJECTION}
        PREWHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND memory_key = {{key:String}}
          {identity_clause}
        {where_clause}
        {order_clause}
        LIMIT 1
        """,
        params,
        fresh=fresh,
        strong=strong,
    )
    if row is None:
        return None
    hydrated = _hydrate(row)
    return await _overlay_usage_totals(hydrated, ch) if include_usage_totals else hydrated


# Each id's newest version, without FINAL: memory_id is found by its bloom-filter skip
# index, which FINAL re-expands to every granule of the key range.
_STATUSES_SQL = """
        SELECT toString(memory_id) AS id,
               argMax(status, version) AS status,
               argMax(superseded_by, version) AS superseded_by,
               -- argMax skips NULLs: take it over the flag, or a restored row reads deleted.
               argMax(tombstoned_at IS NOT NULL, version) AS deleted
        FROM loom.memory
        PREWHERE org = {org:String} AND namespace = {ns:String}
        WHERE memory_id IN {ids:Array(UUID)}%s
        GROUP BY memory_id
        SETTINGS select_sequential_consistency = 1
        """


async def statuses_by_ids(
    org: str, namespace: str, ids: list[str], *, scope: ReadFilters, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """[{memory_id, status, superseded_by}] for the ids among `ids` the namespace holds
    inside `scope`, read strongly; a tombstoned row's status is `deleted`. An id whose
    row a write of the same key replaced under another id (two first writes of a key
    racing each mint one) drops out once the table's parts merge, as a read by id
    answers found=false."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace, "ids": ids}
    sql = _STATUSES_SQL % scope_and(scope, params)
    return [
        {
            "memory_id": str(r["id"]),
            "status": "deleted" if r["deleted"] else str(r["status"]),
            "superseded_by": str(r["superseded_by"] or ""),
        }
        for r in await query_all_sliced(ch, sql, params, "ids")
    ]


# `_STATUSES_SQL`'s shape for the newest version alone. `lapsed` is a `high` row past
# its retention, which a read by id serves to nobody.
_LIVE_VERSIONS_SQL = """
        SELECT toString(memory_id) AS id,
               max(version) AS newest,
               argMax(tombstoned_at IS NOT NULL, version) AS deleted,
               argMax(sensitivity = 'high' AND ifNull(expires_at <= now(), 0), version) AS lapsed
        FROM loom.memory
        PREWHERE org = {org:String} AND namespace = {ns:String}
        WHERE memory_id IN {ids:Array(UUID)}%s
        GROUP BY memory_id
        SETTINGS select_sequential_consistency = 1
        """


async def versions_by_ids(
    org: str, namespace: str, ids: list[str], *, scope: ReadFilters, ch: _CHClient | None = None
) -> dict[str, int]:
    """The newest version of each id among `ids` whose row the namespace holds live
    inside `scope`, read strongly: a tombstoned id, one outside the scope and a `high`
    row past its retention are absent, as a read by id finds none of them. Each mode
    reads the store `get_by_id` reads, so a version compares with one read by id."""
    if pg.enabled():
        return await pg_memory.live_versions_by_ids(org, namespace, ids, scope=scope)
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace, "ids": ids}
    sql = _LIVE_VERSIONS_SQL % scope_and(scope, params)
    return {
        str(r["id"]): int(r["newest"])
        for r in await query_all_sliced(ch, sql, params, "ids")
        if not r["deleted"] and not r["lapsed"]
    }


# The rows a memory was derived from: the `derived_from` links under its key that name
# it. A tombstoned link counts too: a source an erasure removed is a source not known.
# Read-your-writes, as the history below: the row may have been written a moment ago.
_DERIVED_LINKS_SQL = """
        SELECT toString(evidence_id) AS source_id
        FROM loom.memory_belief_sources
        WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {key:String}
        GROUP BY evidence_id
        HAVING argMax(memory_id, created_at) = {mid:UUID}
           AND argMax(support_type, created_at) = 'derived_from'
        ORDER BY evidence_id
        LIMIT {limit:UInt32}
        SETTINGS select_sequential_consistency = 1
        """

# Every class each id's versions held, from the history: a merged-away source is
# tombstoned, and a row rewritten as `derived` held another class before. `AS id`, not
# `AS memory_id`: a same-name alias shadows the column the filter reads.
_VERSION_CLASSES_SQL = """
        SELECT toString(memory_id) AS id,
               argMax(memory_key, version) AS key,
               source_class
        FROM loom.memory_versions
        PREWHERE org = {org:String} AND namespace = {ns:String}
        WHERE memory_id IN {ids:Array(UUID)}
        GROUP BY memory_id, source_class
        ORDER BY id, source_class
        LIMIT {cap:UInt32}
        SETTINGS select_sequential_consistency = 1
        """
# The classes one id's versions can hold: more than the six there are.
_CLASSES_PER_ID = 8  # not a setting: the bound of the statement above


async def derived_sources(
    org: str,
    namespace: str,
    memory_id: str,
    memory_key: str,
    *,
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, str]]:
    """What a `derived` row was derived from, as [{memory_id, memory_key, source_class}]:
    one entry per class each of its `derived_from` rows ever held, and per class its own
    versions held (under its own id). A linked row the history does not hold comes with
    an empty class; the derived row itself comes with the classes the history shows,
    none while its first version is not there yet. At most `limit` linked rows are
    read."""
    ch = ch or _default_client()
    scope: dict[str, Any] = {"org": org, "ns": namespace}
    links = await ch.query_all(
        _DERIVED_LINKS_SQL, params=scope | {"key": memory_key, "mid": memory_id, "limit": limit}
    )
    ids = [memory_id, *(str(r["source_id"]) for r in links)]
    rows = await ch.query_all(
        _VERSION_CLASSES_SQL, params=scope | {"ids": ids, "cap": len(ids) * _CLASSES_PER_ID}
    )
    out = [
        {
            "memory_id": str(r["id"]),
            "memory_key": str(r["key"]),
            "source_class": str(r["source_class"] or ""),
        }
        for r in rows
    ]
    held = {r["memory_id"] for r in out}
    out += [
        {"memory_id": mid, "memory_key": "", "source_class": ""}
        for mid in ids
        if mid != memory_id and mid not in held
    ]
    return out


# One row for each key whose newest row carries one of the ids. Judged per key: a
# namespace restored into itself under another agent holds an id under two keys, one
# deleted leaves the other live, and a restore over a key replaces its id without a
# delete. An alias named as its column would shadow the column the expression reads, and
# argMax skips a null argument, so the nullable time is read through a tuple. The answer
# is bounded by the ids asked and the keys that hold them.
_LIVE_HEADS_SQL = """
        SELECT namespace,
               toString(argMax(memory_id, version)) AS id,
               argMax(tuple(tombstoned_at), version).1 AS deleted_at,
               toString(argMax(status, version)) AS head_status,
               argMax(redacted_at IS NOT NULL, version) AS redacted
        FROM loom.memory
        WHERE org = {org:String}
          AND (namespace, agent, user_id, session_id, memory_key) IN (
              SELECT namespace, agent, user_id, session_id, memory_key FROM loom.memory
              WHERE org = {org:String} AND memory_id IN {ids:Array(UUID)}
                AND (empty({namespaces:Array(String)}) OR namespace IN {namespaces:Array(String)}))
        GROUP BY namespace, agent, user_id, session_id, memory_key
        HAVING argMax(memory_id, version) IN {ids:Array(UUID)}
        ORDER BY namespace, id
        """


async def live_heads(
    org: str,
    ids: Sequence[str],
    namespaces: Sequence[str] | None = None,
    *,
    strong: bool,
    ch: _CHClient | None = None,
) -> list[IdHead]:
    """The head of each key of `org` whose newest row carries one of `ids`, deleted,
    rejected and redacted heads included: a namespace that holds an id under two keys
    answers two. `namespaces`: only heads in these; None reads every namespace of `org`,
    an empty list none. An id that is no UUID holds no head. `strong`: read with
    sequential consistency. More than `LIVE_HEADS_IDS_MAX` ids is a ValueError. On
    ClickHouse the namespaces go a form field a statement."""
    if len(ids) > LIVE_HEADS_IDS_MAX:
        raise ValueError(f"live_heads reads at most {LIVE_HEADS_IDS_MAX} ids a call")
    wanted: set[str] = set()
    for memory_id in ids:
        try:
            wanted.add(str(UUID(memory_id)))
        except ValueError:
            continue
    if not wanted:
        return []
    if pg.enabled():
        return await pg_memory.live_heads(org, sorted(wanted), namespaces)
    if namespaces is not None and not namespaces:
        return []
    ch = ch or _default_client()
    sequential = strong and read_your_writes_enabled()
    sql = _LIVE_HEADS_SQL + (_SEQUENTIAL if sequential else "")
    params: dict[str, Any] = {"org": org, "ids": sorted(wanted), "namespaces": []}
    if namespaces is None:
        rows = await ch.query_all(sql, params=params)
    else:
        # Sorted, so the slices' rows join in the statement's own order.
        params["namespaces"] = sorted(set(namespaces))
        rows = await query_all_sliced(ch, sql, params, "namespaces")
    return [
        IdHead(
            namespace=str(r["namespace"]),
            memory_id=str(r["id"]),
            tombstoned_at=r["deleted_at"],
            status=str(r["head_status"]),
            redacted=bool(r["redacted"]),
        )
        for r in rows
    ]


async def namespaces_of_id(
    org: str, memory_id: str, *, strong: bool, ch: _CHClient | None = None
) -> list[str]:
    """The namespaces of `org` whose head of `memory_id` is live (a namespace restored
    from another's snapshot keeps its memory ids). A miss is read again with sequential
    consistency, as a point read's is: the id may have been handed out moments ago.
    `strong`: read with sequential consistency at once, for a write that acts on the
    answer."""
    if pg.enabled():
        return await pg_memory.namespaces_of_id(org, memory_id)
    live = _live_namespaces(await live_heads(org, [memory_id], strong=strong, ch=ch))
    if not live and not strong and read_your_writes_enabled():
        live = _live_namespaces(await live_heads(org, [memory_id], strong=True, ch=ch))
    return live


def _live_namespaces(heads: Sequence[IdHead]) -> list[str]:
    return sorted({h.namespace for h in heads if h.tombstoned_at is None})


async def get_by_id(
    memory_id: str,
    *,
    scope: ReadFilters,
    org: str,
    namespace: str,
    ch: _CHClient | None = None,
    include_usage_totals: bool = False,
    fresh: bool = False,
    strong: bool = False,
    include_tombstoned: bool = False,
) -> MemoryRow | None:
    """Lookup by surrogate ID within `org`. Used by ops that address memories by their
    UUID rather than the (identity, key) tuple — `memory.update_by_id`,
    conflict-resolution flows, audit-log replays.

    `namespace`: the row of that namespace. A namespace restored from another's snapshot
    keeps its memory ids, so every lookup names the namespace; an op addressed by the id
    alone finds it first (`id_namespace.namespace_for_id`).

    `fresh`: the row may have been written moments ago — on a miss, read once more
    with sequential consistency (see `_point_lookup`).

    `scope`: a row outside the read scope is not found (None), never refused.
    `include_tombstoned`: a deleted row is returned too, as get_by_key's.
    """
    ch = ch or _default_client()
    if pg.enabled():
        head = await pg_memory.head_by_id(
            memory_id,
            scope=scope,
            org=org,
            namespace=namespace,
            include_tombstoned=include_tombstoned,
        )
        if head is None:
            return None
        hydrated = _hydrate(head)
        return await _overlay_usage_totals(hydrated, ch) if include_usage_totals else hydrated
    params: dict[str, Any] = {"mid": memory_id, "org": org, "in_ns": namespace}
    org_pred = "AND org = {org:String} AND namespace = {in_ns:String}"
    org_pred += scope_and(scope, params)
    # Discover the row's created_at and memory_key without FINAL, then read by them.
    # loom.memory is sorted by (org, namespace, agent, user_id, session_id, memory_key);
    # memory_id is not in the sort key and is found by its bloom-filter skip index, but
    # under FINAL the skip-index selection is re-expanded to every granule that shares
    # the primary-key range (PrimaryKeyExpand): every column of most granules, ~300 MiB
    # for one row. The key columns never change across a memory's versions, so any
    # version answers phase 1 (an id under two keys of the namespace comes from a restore,
    # which keeps `created_at`); phase 2 reads under FINAL where the key leaves nothing
    # to expand (2 granules).
    key = await _point_lookup(
        ch,
        f"""
        SELECT created_at, memory_key
        FROM loom.memory
        WHERE memory_id = {{mid:UUID}} {org_pred}
        LIMIT 1
        """,
        params,
        fresh=fresh,
        strong=strong,
    )
    if key is None:
        return None
    # The sort-key columns go in PREWHERE (per part, before the FINAL merge), the read
    # scope's among them: phase 2 picks the newest of the id's rows on the key, in scope
    # as phase 1 was. created_at, memory_id and the tombstone are not key columns and
    # stay in WHERE.
    prewhere = [
        "org = {org:String}",
        "namespace = {in_ns:String}",
        "memory_key = {k:String}",
        *scope_where(scope, params),
    ]
    where = ["created_at = {ca:DateTime}", "memory_id = {mid:UUID}"]
    if not include_tombstoned:
        where.append("tombstoned_at IS NULL")
    params = {**params, "ca": key["created_at"], "k": str(key["memory_key"])}

    row = await _point_lookup(
        ch,
        f"""{_MEMORY_FINAL_PROJECTION}
        PREWHERE {" AND ".join(prewhere)}
        WHERE {" AND ".join(where)}
        ORDER BY version DESC
        LIMIT 1
        """,
        params,
        fresh=fresh,
        strong=strong,
    )
    if row is None:
        return None
    hydrated = _hydrate(row)
    return await _overlay_usage_totals(hydrated, ch) if include_usage_totals else hydrated


# The identity keys any version of each id was written under, read without FINAL for
# the reason `get_by_id` gives.
_LOCATE_IDS_SQL = """
        SELECT DISTINCT agent, user_id, session_id, memory_key
        FROM loom.memory
        WHERE memory_id IN {ids:Array(UUID)}
          AND org = {org:String} AND namespace = {ns:String}
        """


async def heads_by_ids(
    org: str,
    namespace: str,
    memory_ids: Sequence[str],
    *,
    ch: _CHClient | None = None,
    strong: bool = False,
) -> dict[str, MemoryRow]:
    """`get_by_id` over the whole namespace for many ids: each live id's head, keyed by each
    spelling of the id given. An id that is not a UUID, deleted, or no longer the head of
    its key is absent. On ClickHouse, a statement per slice of ids locates their keys and
    one per slice of keys reads those keys' heads under FINAL, instead of two per id.
    `strong` reads both with sequential consistency, as `get_by_id(strong=True)` does."""
    canonical: dict[str, str] = {}  # each spelling given -> the id
    for mid in map(str, memory_ids):
        try:
            canonical[mid] = str(UUID(mid))
        except ValueError:
            continue
    ids = sorted(set(canonical.values()))
    if not ids:
        return {}
    if pg.enabled():
        heads = {
            mid: _hydrate(row)
            for mid, row in (await pg_memory.heads_by_ids(org, namespace, ids)).items()
        }
    else:
        heads = await _clickhouse_heads_by_ids(org, namespace, ids, ch=ch, strong=strong)
    return {given: heads[mid] for given, mid in canonical.items() if mid in heads}


async def _clickhouse_heads_by_ids(
    org: str, namespace: str, ids: list[str], *, ch: _CHClient | None, strong: bool
) -> dict[str, MemoryRow]:
    ch = ch or _default_client()
    sequential = strong and read_your_writes_enabled()
    located = await query_all_sliced(
        ch,
        _LOCATE_IDS_SQL + (_SEQUENTIAL if sequential else ""),
        {"ids": ids, "org": org, "ns": namespace},
        "ids",
    )
    keys = sorted(
        {
            (org, namespace, r["agent"], r["user_id"], r["session_id"], r["memory_key"])
            for r in located
        }
    )
    rows = await memory_rows_by_identity_keys(keys, ch=ch, sequential=sequential)
    # An id found under two keys (a restore) answers with its newer head. A key whose head
    # is another id's row is that id's head; `heads_by_ids` keeps only the ids asked.
    heads: dict[str, MemoryRow] = {}
    for row in rows.values():
        mid = str(row.memory_id)
        if mid not in heads or row.version > heads[mid].version:
            heads[mid] = row
    return heads


async def memory_rows_by_identity_keys(
    keys: Sequence[IdentityKey],
    *,
    ch: _CHClient | None = None,
    sequential: bool = False,
    include_tombstoned: bool = False,
    max_value_chars: int | None = None,
) -> dict[IdentityKey, MemoryRow]:
    """`get_by_key` for N exact identity keys, in statements whose keys each fit one form
    field (`query_all_sliced`): the same projection under FINAL, the full sort key in
    PREWHERE, tombstones filtered after the merge (kept with `include_tombstoned`). Keyed
    by the six-tuple; a key with no such row is absent. `sequential` reads with
    sequential consistency (a write decides on the answer). Under Postgres, the
    authority's heads (`pg_memory.heads_by_keys`)."""
    if not keys:
        return {}
    if pg.enabled():
        heads = await pg_memory.heads_by_keys(
            keys, include_tombstoned=include_tombstoned, max_value_chars=max_value_chars
        )
        return {k: _hydrate(h) for k, h in heads.items()}
    ch = ch or _default_client()
    # Bound a slice at a time: one parameter holds as many keys as a form field does.
    where = []
    if not include_tombstoned:
        where.append("tombstoned_at IS NULL")
    if max_value_chars is not None:
        # The stored text, named by its table: a bare `value` here reads the served alias.
        where.append(
            "length(memory.value) <= {value_cap:UInt64} AND "
            "length(toString(value_json)) <= {value_cap:UInt64}"
        )
    rows = await query_all_sliced(
        ch,
        f"""{_MEMORY_FINAL_PROJECTION}
        PREWHERE (org, namespace, agent, user_id, session_id, memory_key)
                 IN {{keys:{_IDENTITY_KEY_TUPLE}}}
        {("WHERE " + " AND ".join(where)) if where else ""}
        {_SEQUENTIAL if sequential else ""}
        """,
        {"keys": list(keys), "value_cap": max_value_chars},
        "keys",
    )
    return {identity_key(r): _hydrate(r) for r in rows}


_GUIDANCE_COLUMNS = (
    "memory_id",
    "version",
    "source_class",
    "status",
    "requires_review",
    "content_sha256",
    "verified_by",
    "verified_at",
    "verified_sha256",
    "sensitivity",
    "tombstoned_at",
    "redacted_at",
    "expires_at",
    "valid_to",
    "tags",
    "files",
    "source_resource_id",
    "source_trace",
    # The recorded writer, which a taken-up search hit names as its `author`.
    "actor",
    # A pin decides an undecided row (`memory_stage.row_stage`).
    "pinned",
)


async def count_belief_support(ch: _CHClient, org: str, keys: list[tuple[str, str]]) -> int:
    """Count live belief sources for the given namespace and memory key pairs."""
    rows = await ch.query_all(
        """
        SELECT count() AS n
        FROM (
            SELECT namespace, memory_key, evidence_id,
                   argMax(tombstoned_at, created_at) AS tomb_latest
            FROM loom.memory_belief_sources
            WHERE org = {org:String}
              AND (namespace, memory_key) IN {keys:Array(Tuple(String, String))}
            GROUP BY namespace, memory_key, evidence_id
            HAVING tomb_latest IS NULL
        )
        """,
        params={"org": org, "keys": keys},
    )
    return int(rows[0]["n"]) if rows else 0


async def evidence_turn_rows(
    ch: _CHClient, org: str, namespace: str, ids: list[str], scope: ReadFilters
) -> list[dict[str, Any]]:
    """The live `loom.memory_evidence` rows of `ids` in the caller's read `scope`, each
    with the session (`ev_session`) and the metadata `msg_id` (`turn_id`) of the turn it
    copies. Versioned, not FINAL: the latest row per id."""
    params: dict[str, Any] = {"o": org, "n": namespace, "ids": ids}
    return await ch.query_all(
        "SELECT toString(evidence_id) AS eid, argMax(role, created_at) AS role, "
        "argMax(observed_at, created_at) AS observed_at, "
        "argMax(content, created_at) AS content, "
        # Not aliased `session_id`: a narrowed scope filters that column in WHERE.
        "argMax(session_id, created_at) AS ev_session, "
        "JSONExtractString(argMax(metadata, created_at), 'msg_id') AS turn_id, "
        "argMax(tombstoned_at, created_at) AS tomb_latest "
        "FROM loom.memory_evidence "
        "WHERE org = {o:String} AND namespace = {n:String} "
        "AND evidence_id IN {ids:Array(UUID)}"
        + scope_and(scope, params)
        + " GROUP BY evidence_id HAVING tomb_latest IS NULL",
        params,
    )


async def guidance_heads(keys: Sequence[IdentityKey]) -> dict[IdentityKey, dict[str, Any]]:
    """Current guidance metadata and procedure lifecycle fields."""
    from server.memory.store.sql import PROCEDURE_GUIDANCE_FIELDS

    if not keys:
        return {}
    if pg.enabled():
        return await pg_memory.guidance_heads(keys, _GUIDANCE_COLUMNS)
    columns = ", ".join(_GUIDANCE_COLUMNS)
    rows = await query_all_sliced(
        _default_client(),
        f"""
        SELECT org, namespace, agent, user_id, session_id, memory_key,
               {columns}, {PROCEDURE_GUIDANCE_FIELDS}
        FROM loom.memory FINAL
        PREWHERE (org, namespace, agent, user_id, session_id, memory_key)
                 IN {{keys:{_IDENTITY_KEY_TUPLE}}}
        {_SEQUENTIAL if read_your_writes_enabled() else ""}
        """,
        {"keys": sorted(set(keys))},
        "keys",
    )
    return {identity_key(r): r for r in rows}


async def clickhouse_head_versions(
    keys: Sequence[IdentityKey], *, ch: _CHClient | None = None
) -> dict[IdentityKey, int]:
    """ClickHouse's head version per identity key, a tombstone included, read with
    sequential consistency: what the projections derived from `loom.memory` judge from,
    whichever store is the authority. A key with no row is absent."""
    if not keys:
        return {}
    rows = await query_all_sliced(
        ch or _default_client(),
        f"""
        SELECT org, namespace, agent, user_id, session_id, memory_key, version
        FROM loom.memory FINAL
        PREWHERE (org, namespace, agent, user_id, session_id, memory_key)
                 IN {{keys:{_IDENTITY_KEY_TUPLE}}}
        {_SEQUENTIAL}
        """,
        {"keys": list(keys)},
        "keys",
    )
    return {identity_key(r): int(r["version"]) for r in rows}


async def served_key_rows(
    org: str,
    namespace: str,
    memory_key: str,
    *,
    besides: tuple[str, str, str],
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The distinct values of `memory_key` in the namespace that search serves, under every
    user, agent and session other than `besides` (agent, user_id, session_id); a key's
    memory.set chunks are shared by all of them. A row counts when it is live, not expired,
    inside its validity, of a served status and embedded (a searchable type, not
    `sensitivity: high`). `memory_type` and `value` (the stored JSON), once per distinct
    pair. Sequentially consistent, since a delete decides on the answer. Under Postgres,
    from the authority's heads, `besides` included: its head is the delete's tombstone
    unless a write landed above it, which ClickHouse may not hold yet."""
    if pg.enabled():
        now = naive_utc_now()
        served = set(served_statuses())
        heads = await pg_memory.live_key_heads(org, namespace, [memory_key], scope=WHOLE_NAMESPACE)
        pairs = {
            (str(h["memory_type"]), str(h["value"]))
            for h in heads
            if (h.get("expires_at") is None or h["expires_at"] > now)
            and (h.get("valid_to") is None or h["valid_to"] > now)
            and h.get("status") in served
            and h.get("sensitivity") != "high"
            and h["memory_type"] not in NON_SEARCHABLE_TYPES
        }
        return [{"memory_type": t, "value": v} for t, v in sorted(pairs)]
    ch = ch or _default_client()
    agent, user_id, session_id = besides
    return await ch.query_all(
        f"""
        SELECT DISTINCT memory_type, value
        FROM loom.memory FINAL
        PREWHERE org = {{org:String}} AND namespace = {{ns:String}}
             AND memory_key = {{key:String}}
        WHERE tombstoned_at IS NULL
          AND (expires_at IS NULL OR expires_at > now())
          AND (valid_to IS NULL OR valid_to > now())
          AND {served_status_sql()}
          AND sensitivity != 'high'
          AND memory_type NOT IN {{unsearchable:Array(String)}}
          AND (agent, user_id, session_id)
              != ({{agent:String}}, {{uid:String}}, {{sid:String}})
        {_SEQUENTIAL}
        """,
        params={
            "org": org,
            "ns": namespace,
            "key": memory_key,
            "agent": agent,
            "uid": user_id,
            "sid": session_id,
            "unsearchable": sorted(NON_SEARCHABLE_TYPES),
        },
    )


async def key_heads_across_sessions(
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    memory_keys: Sequence[str],
    *,
    scope: ReadFilters,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The newest version of each of `memory_keys` across the sessions of the identity
    `(org, namespace, agent, user_id)` that `scope` may read, tombstones and every status
    included: `memory_key`, `deleted`, `head_status`, `head_sha256`, `head_sensitivity`.
    Sequentially consistent, since a write decides on the answer; under Postgres, the
    authority's heads."""
    if not memory_keys:
        return []
    if pg.enabled():
        return await pg_memory.key_heads_across_sessions(
            org, namespace, agent, user_id, memory_keys, scope=scope
        )
    ch = ch or _default_client()
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "agent": agent,
        "uid": user_id,
        "keys": sorted(set(memory_keys)),
    }
    in_scope = scope_and(scope, params)
    return await ch.query_all(
        f"""
        SELECT memory_key,
               argMax(tombstoned_at IS NOT NULL, version) AS deleted,
               argMax(status, version) AS head_status,
               argMax(content_sha256, version) AS head_sha256,
               argMax(sensitivity, version) AS head_sensitivity
        FROM loom.memory
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND agent = {{agent:String}}
          AND user_id = {{uid:String}}
          AND memory_key IN {{keys:Array(String)}}{in_scope}
        GROUP BY memory_key
        {_SEQUENTIAL}
        """,
        params=params,
    )


async def key_holds_established_fact(
    org: str, namespace: str, memory_key: str, *, ch: _CHClient | None = None
) -> bool:
    """Whether any identity of the namespace holds `memory_key`
    as a live, accepted fact (active, conflicted or duplicate) — the guard a
    proposal write takes (`keys_holding_facts`)."""
    return bool(await keys_holding_facts(org, namespace, [memory_key], ch=ch))


async def keys_holding_facts(
    org: str, namespace: str, keys: Sequence[str], *, ch: _CHClient | None = None
) -> set[str]:
    """The keys of `keys` that any identity of the namespace holds as a live, accepted
    fact (active, conflicted or duplicate), as `fact_ids_by_keys` reads them."""
    return set(await fact_ids_by_keys(org, namespace, keys, ch=ch))


# The sibling keys of one base key `fact_ids_by_keys` returns at most: a keep replaces
# its writer's siblings, so a base key holds few live ones.
_SIBLINGS_READ = 32
# `fact_ids_by_keys`' leg for the sibling keys of the base keys it is given.
_SIBLING_LEG = (
    " OR (match(memory_key, {sibling:String})"
    " AND replaceRegexpOne(memory_key, {sibling:String}, '') IN {bases:Array(String)})"
)


async def fact_ids_by_keys(
    org: str,
    namespace: str,
    keys: Sequence[str],
    *,
    bases: Sequence[str] = (),
    ch: _CHClient | None = None,
) -> dict[str, list[str]]:
    """Each key of `keys`, and each sibling key of a base key of `bases` (the base, `_r`
    and 6 hex digits, `capture_review.is_sibling`), that any identity of the namespace
    holds as a live, accepted fact (active, conflicted or duplicate), with the ids of the
    rows that hold it. Read with sequential consistency: it gates a write; under
    Postgres, from the authority's heads. No key and no base issues no statement."""
    wanted, families = sorted(set(keys)), sorted(set(bases))
    if not wanted and not families:
        return {}
    if pg.enabled():
        heads = [
            *await pg_memory.live_key_heads(org, namespace, wanted, scope=WHOLE_NAMESPACE),
            *await pg_memory.live_sibling_heads(org, namespace, families, SIBLING_SUFFIX),
        ]
        held: dict[str, list[str]] = {}
        for h in heads:
            if h.get("status") in LIVE_STATUSES:
                ids = held.setdefault(str(h["memory_key"]), [])
                if str(h["memory_id"]) not in ids:
                    ids.append(str(h["memory_id"]))
        return held
    rows = await (ch or _default_client()).query_all(
        f"""
        SELECT memory_key, groupArray(toString(memory_id)) AS ids
        FROM loom.memory FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND (memory_key IN {{keys:Array(String)}}{_SIBLING_LEG if families else ""})
          AND tombstoned_at IS NULL AND status IN ('active', 'conflicted', 'duplicate')
        GROUP BY memory_key
        LIMIT {{n:UInt32}}
        {_SEQUENTIAL if read_your_writes_enabled() else ""}
        """,
        params={
            "org": org,
            "ns": namespace,
            "keys": wanted,
            "n": len(wanted) + _SIBLINGS_READ * len(families),
            **({"sibling": SIBLING_SUFFIX, "bases": families} if families else {}),
        },
    )
    return {str(r["memory_key"]): [str(i) for i in r["ids"]] for r in rows}


async def rows_at_keys(
    org: str, namespace: str, memory_keys: Sequence[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """What the namespace holds at each of `memory_keys`, in at most two rows a key: the
    namespace's own row (no agent, user or session) first, then rows of other
    identities, live ones before deleted ones. Tombstones and every status are included,
    with no value: the identity, `memory_id`, `status`, `duplicate_of`, `tombstoned_at`,
    the stored `content_sha256` and the copy lineage. ClickHouse's rows under either
    authority: under the Postgres authority the caller reads inside the barrier
    (`pg_validation.published_reads`), which reads sequentially when a write is recent.
    Two rows tell whether the key is free, whatever number of agents, users and sessions
    hold it, so the answer never exceeds twice the keys."""
    keys = sorted({k for k in memory_keys if k})
    if not keys:
        return []
    sequential = read_your_writes_enabled() and not pg.enabled()
    rows = await (ch or _default_client()).query_all(
        f"""
        SELECT memory_id, agent, user_id, session_id, memory_key, status, duplicate_of,
               tombstoned_at, content_sha256, cross_promoted_from_memory_id,
               cross_promoted_from_namespace
        FROM loom.memory FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND memory_key IN {{keys:Array(String)}}
        ORDER BY memory_key, (agent, user_id, session_id) = ('-', '-', '-') DESC,
                 tombstoned_at IS NULL DESC
        LIMIT 2 BY memory_key
        {_SEQUENTIAL if sequential else ""}
        """,
        params={"org": org, "ns": namespace, "keys": keys},
    )
    for r in rows:
        r["content_sha256"] = hash_text(r.get("content_sha256"))
    return rows


async def served_heads_holding(
    org: str,
    namespace: str,
    said: Sequence[tuple[str, str]],
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The live, served row of each `(memory_key, content_sha256)` pair of `said` that some
    identity of the namespace holds, and of each key of `said` a row that stores no hash
    (`content_sha256` '' or the column's '0', read as ''), one row each (the namespace's
    own row first): its key, stored hash, `agent`, `memory_id` and `version`, with no
    value. ClickHouse's rows under either authority."""
    pairs = sorted(set(said))
    if not pairs:
        return []
    keys = sorted({key for key, _ in pairs})
    rows = await (ch or _default_client()).query_all(
        f"""
        SELECT memory_key, if(content_sha256 IN ('', '0'), '', toString(content_sha256)) AS sha,
               agent, memory_id, version
        FROM loom.memory FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND memory_key IN {{keys:Array(String)}}
          AND ((memory_key, content_sha256) IN {{pairs:Array(Tuple(String, String))}}
               OR content_sha256 IN ('', '0'))
          AND {served_status_sql()} AND tombstoned_at IS NULL
        ORDER BY memory_key, sha, (agent, user_id, session_id) = ('-', '-', '-') DESC
        LIMIT 1 BY memory_key, sha
        LIMIT {{n:UInt32}}
        """,
        params={
            "org": org,
            "ns": namespace,
            "keys": keys,
            "pairs": pairs,
            "n": len(pairs) + len(keys),
        },
    )
    for r in rows:
        r["content_sha256"] = hash_text(r.pop("sha"))
    return rows


async def pending_heads_by_keys(
    org: str,
    namespace: str,
    memory_keys: Sequence[str],
    *,
    cap: int,
    status: str = "proposed",
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Every live row in `status` (pending proposals by default; `rejected` for a reopen)
    under `memory_keys`, of every identity of the namespace: the key columns, the stored
    `content_sha256`, the writer's `actor` and the row's `source_class`, with no value. At
    most `cap + 1` rows, so the caller can tell that the keys hold more than `cap`.
    Sequentially consistent, since a decision is written from the answer; under Postgres,
    the authority's heads, which are whole rows."""
    keys = sorted({k for k in memory_keys if k})
    if not keys:
        return []
    if pg.enabled():
        rows = await pg_memory.live_key_heads(
            org, namespace, keys, scope=WHOLE_NAMESPACE, status=status
        )
    else:
        ch = ch or _default_client()
        rows = await ch.query_all(
            f"""
            SELECT {_LOCATE_COLUMNS}, content_sha256, actor, source_class
            FROM loom.memory FINAL
            WHERE org = {{org:String}}
              AND namespace = {{ns:String}}
              AND memory_key IN {{keys:Array(String)}}
              AND tombstoned_at IS NULL
              AND status = {{status:String}}
            LIMIT {{cap:UInt32}}
            {_SEQUENTIAL if read_your_writes_enabled() else ""}
            """,
            params={"org": org, "ns": namespace, "keys": keys, "status": status, "cap": cap + 1},
        )
    for r in rows:
        r["content_sha256"] = hash_text(r.get("content_sha256"))
    return rows


async def whole_rows(
    org: str,
    namespace: str,
    heads: Sequence[dict[str, Any]],
    *,
    ch: _CHClient | None = None,
) -> dict[str, MemoryRow]:
    """The whole row of each located head, by memory id, for a caller that writes a
    version from it: read by its exact (memory_id, version) without FINAL, sequentially
    consistent. A head that is whole already (the Postgres authority's) is not read
    again."""
    if not heads:
        return {}
    if all(_is_full_row(h) for h in heads):
        return {str(h["memory_id"]): _hydrate(h) for h in heads}
    ch = ch or _default_client()
    fetched = await ch.query_all(
        _BULK_FETCH_WHOLE_SQL + f"\n        {_SEQUENTIAL}",
        params={
            "org": org,
            "ns": namespace,
            "pairs": [(str(h["memory_id"]), int(h["version"])) for h in heads],
        },
    )
    return {str(r["memory_id"]): _hydrate(r) for r in fetched}


async def actors_by_key(
    org: str,
    keys: Sequence[tuple[str, str]],
    *,
    scope: ReadFilters,
    ch: _CHClient | None = None,
) -> dict[tuple[str, str], list[dict[str, str]]]:
    """The live rows under each (namespace, memory_key), read inside `scope`, as
    `{agent, user_id, session_id, actor}`: one entry per row, so a caller labels a recalled
    item with the writer of the row it came from, not every writer of the key. Rows with
    no recorded actor are left out."""
    if not keys:
        return {}
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "keys": sorted({(str(n), str(k)) for n, k in keys})}
    where = [
        "org = {org:String}",
        "(namespace, memory_key) IN {keys:Array(Tuple(String, String))}",
        "tombstoned_at IS NULL",
        "actor != ''",
        *scope_where(scope, params),
    ]
    rows = await ch.query_all(
        f"""
        SELECT namespace, memory_key, agent, user_id, session_id, actor
        FROM loom.memory FINAL
        WHERE {" AND ".join(where)}
        """,
        params=params,
    )
    out: dict[tuple[str, str], list[dict[str, str]]] = {}
    for r in rows:
        row = {c: str(r[c]) for c in ("agent", "user_id", "session_id", "actor")}
        out.setdefault((str(r["namespace"]), str(r["memory_key"])), []).append(row)
    return out


async def session_writers(
    keys: Sequence[tuple[str, str, str, str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str, str, str, str], str]:
    """The principal writer (`actor`) of each session's newest live memory version, by
    (org, namespace, agent, user_id, session_id): whom a job's model call over the
    session is for. FINAL, so a deleted memory or a replaced version names no one, and
    by `version`, which every write stamps (an update keeps `created_at`). A pipeline's
    own actor names no principal and is passed over; a session whose memories record
    none is absent."""
    from server.core.ch_params import chunks
    from server.memory.domain.provenance import CLI_ACTOR_PREFIX, PIPELINE_ACTORS

    if not keys:
        return {}
    ch = ch or _default_client()
    out: dict[tuple[str, str, str, str, str], str] = {}
    for part in chunks(sorted({tuple(str(x) for x in k) for k in keys})):
        out.update(await _session_writers(ch, part, PIPELINE_ACTORS, CLI_ACTOR_PREFIX))
    return out


async def _session_writers(
    ch: _CHClient, keys: list[tuple[str, ...]], pipeline: frozenset[str], cli: str
) -> dict[tuple[str, str, str, str, str], str]:
    rows = await ch.query_all(
        """
        SELECT org, namespace, agent, user_id, session_id,
               argMaxIf(actor, version,
                        actor != '' AND NOT has({pipeline:Array(String)}, actor)
                        AND NOT startsWith(actor, {cli:String})) AS writer
        FROM loom.memory FINAL
        WHERE (org, namespace, agent, user_id, session_id)
              IN {keys:Array(Tuple(String, String, String, String, String))}
          AND tombstoned_at IS NULL
        GROUP BY org, namespace, agent, user_id, session_id
        """,
        params={"keys": keys, "pipeline": sorted(pipeline), "cli": cli},
    )
    out: dict[tuple[str, str, str, str, str], str] = {}
    for r in rows:
        if writer := str(r.get("writer") or ""):
            out[(r["org"], r["namespace"], r["agent"], r["user_id"], r["session_id"])] = writer
    return out


async def get_many_by_keys(
    identity: Identity,
    memory_keys: list[str],
    *,
    scope: ReadFilters,
    ch: _CHClient | None = None,
    strong: bool = False,
    exclude_high_sensitivity: bool = False,
    max_value_chars: int | None = None,
) -> list[MemoryRow]:
    """Bulk read: one round trip for N keys under one identity tuple. Under Postgres the
    authority's heads (`pg_memory.heads_for_identity`), so a write ClickHouse has not
    published reads as memory.get reads it.

    Used by memory.bulk_get, by procedure.match and procedure.list for their
    candidate bodies, by a search's `bodies="unit"` read, by the extraction
    prompt's and by memory.proposals'. Tombstoned rows are filtered out. Empty
    `memory_keys` → empty result, no CH call. `exclude_high_sensitivity`
    (the procedure, search-body and extraction-prompt reads) leaves 'high'
    rows out of the locate, so under an open axis the newest other row of
    the key answers instead. `max_value_chars` bounds the aggregate stored body
    length before hydration; exceeding it raises TimeoutError for optional reads.

    A key written again while the read runs is returned at the version the read last
    located (`fetch_located`), and a deleted one is left out; a key written again
    before every fetch raises BackendUnavailableError.
    """
    if not memory_keys:
        return []
    if pg.enabled():
        heads = await pg_memory.heads_for_identity(
            (
                identity.org,
                identity.namespace,
                identity.agent,
                identity.user_id,
                identity.session_id,
            ),
            memory_keys,
            scope=scope,
            exclude_high_sensitivity=exclude_high_sensitivity,
            # A strong read feeds a write (memory.touch may extend the window) and sees it.
            retained_only=not strong,
        )
        return _hydrate_bulk(list(heads.values()), max_value_chars)
    ch = ch or _default_client()
    # agent="*" is the documented wildcard — fan out across agents (mirrors
    # search_sql.py); procedure.match relies on it. The "-" sentinel stays a
    # literal match (it's a real stored agent value, not a wildcard).
    params: dict[str, Any] = {
        "org": identity.org,
        "ns": identity.namespace,
        "keys": memory_keys,
    }
    agent_clause = ""
    wildcard_agent = identity.agent == "*"
    if not wildcard_agent:
        agent_clause = "AND agent = {agent:String}"
        params["agent"] = identity.agent
    # user_id="*" opens the user axis the same way: memory.demonstrate
    # resolves examples written by every user. Under the wildcard agent the
    # unset ("-") user and session
    # axes open too, as `get_by_key` reads them — agent="*" is the
    # namespace-wide lookup, so a row written under a real user_id or
    # session_id is found by bulk_get as it is by memory.get. A pinned
    # (non-sentinel) user_id or session_id still filters.
    user_clause = ""
    if identity.user_id != "*" and not (wildcard_agent and identity.user_id == "-"):
        user_clause = "AND user_id = {uid:String}"
        params["uid"] = identity.user_id
    # session_id="*" is the same wildcard on the session axis:
    # the extraction pipeline resolves the rows its vector hits name across
    # every earlier session of the identity, not only the one being written.
    session_clause = ""
    if identity.session_id != "*" and not (wildcard_agent and identity.session_id == "-"):
        session_clause = "AND session_id = {sid:String}"
        params["sid"] = identity.session_id
    # With any axis open, several identities may hold the same key: the
    # newest row per key answers, the way `get_by_key`'s wildcard read orders
    # (version DESC, created_at DESC) and takes one.
    one_per_key = (
        "ORDER BY memory_key ASC, version DESC, created_at DESC LIMIT 1 BY memory_key"
        if not (agent_clause and user_clause and session_clause)
        else ""
    )
    session_clause += scope_and(scope, params)
    if exclude_high_sensitivity:
        session_clause += " AND sensitivity != 'high'"
    if not strong:
        # This read leaves out a 'high' row past its retention window, before one row
        # per key is picked, so it hides no other identity's live row of the key. A
        # strong read feeds a write (memory.touch may extend that window) and still sees
        # it.
        session_clause += (
            " AND NOT (sensitivity = 'high' AND expires_at IS NOT NULL AND expires_at <= now())"
        )
    # Locate the heads (key columns only) under
    # FINAL, then fetch the rows by their exact (memory_id, version) without
    # FINAL — 19 MB → about 1 MB for twenty keys on a namespace of 5 KB values.
    body = f"""
        SELECT {_LOCATE_COLUMNS}, created_at
        FROM loom.memory FINAL
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND memory_key IN {{keys:Array(String)}}
          AND tombstoned_at IS NULL
          {agent_clause}
          {user_clause}
          {session_clause}
        {one_per_key}
    """
    # `strong`: the heads feed a write, so locate them with
    # sequential consistency first, as `_point_lookup` does for one key.
    sequential_sql = f"{body}\n            {_SEQUENTIAL}"
    locate_sql = sequential_sql if strong and read_your_writes_enabled() else body
    rows = await ch.query_all(locate_sql, params=params)
    # A bulk read that follows bulk writes (the OKF exporter, set_from_messages
    # → bulk_get) can miss SOME keys on a lagging replica. Same rule as
    # _point_lookup: when fewer distinct keys came back than were asked for,
    # read once more with sequential consistency. Keys the caller never wrote
    # cost that one extra read; correctness of the ones it did wins.
    wanted = {k for k in memory_keys if k}
    if len({r["memory_key"] for r in rows}) < len(wanted) and read_your_writes_enabled():
        again = await ch.query_all(sequential_sql, params=params)
        # A consistent read can only add rows; never let it shrink the answer.
        if len(again) >= len(rows):
            rows = again
    if not rows or all(_is_full_row(r) for r in rows):
        return _hydrate_bulk(rows, max_value_chars)
    # `strong`: the heads feed a write — memory.touch writes
    # a version row from each — so the fetch takes whole rows (every column
    # the builder carries forward), never bulk_get's subset: a missing column
    # is zeroed or refused. Same pairs, no FINAL.
    fetch_sql = _BULK_FETCH_WHOLE_SQL + f"\n        {_SEQUENTIAL}" if strong else _BULK_FETCH_SQL

    async def fetch(heads: list[dict[str, Any]]) -> list[dict[str, Any]]:
        pairs = [(str(r["memory_id"]), int(r["version"])) for r in heads]
        return await ch.query_all(
            fetch_sql, params={"org": identity.org, "ns": identity.namespace, "pairs": pairs}
        )

    async def relocate(keys: list[str]) -> list[dict[str, Any]]:
        # The locate itself, for the keys the fetch left out, sequentially consistent as
        # for any miss of this read: a replica that trails names no head for a live key.
        sql = sequential_sql if read_your_writes_enabled() else body
        return await ch.query_all(sql, params=params | {"keys": keys})

    # A key written again between the two statements is fetched at its newer head.
    fetched = await fetch_located(rows, fetch=fetch, relocate=relocate)
    order = {r["memory_key"]: i for i, r in enumerate(rows)}
    fetched.sort(key=lambda r: order.get(r["memory_key"], len(order)))
    return _hydrate_bulk(fetched, max_value_chars)


def _hydrate_bulk(rows: list[dict[str, Any]], max_value_chars: int | None) -> list[MemoryRow]:
    """An optional read's body budget is checked before JSON decoding and hashing."""
    if max_value_chars is not None:
        remaining = max_value_chars
        for row in rows:
            raw = row.get("value")
            if not isinstance(raw, (str, bytes)):
                # The budget applies to stored bytes, never to a serialization we just made.
                raise TimeoutError
            remaining -= len(raw)
            if remaining < 0:
                raise TimeoutError
    return [_hydrate(r) for r in rows]


# The bulk read's second statement — the located
# (memory_id, version) pairs, read without FINAL. (memory_key, version) is
# not unique in a namespace: the same key lives under several identities, and
# one write can stamp one version on rows of several identities
# (apply_entities_batch). memory_id names one identity's key, so a pair names
# one write and `LIMIT 1 BY` only guards an insert that was retried.
_BULK_FETCH_SQL = """
        SELECT
            memory_id,
            org, namespace, agent, user_id, session_id,
            memory_key, memory_type, value, confidence, version, pinned,
            created_at, updated_at, expires_at, on_expire, expire_reason,
            valid_at, valid_to, temporal_anchor, temporal_confidence,
            status, requires_review, run_id, source_trace, source_resource_id, char_limit,
            tags, entities,
            content_sha256, duplicate_of, superseded_by, recall_count, last_recalled_at,
            verified_by, verified_at, verified_sha256, sensitivity, actor, source_class,
            lock_mode, lock_reason, lock_until, locked_by, locked_at
        FROM loom.memory
        WHERE org = {org:String}
          AND namespace = {ns:String}
          AND (memory_id, version) IN {pairs:Array(Tuple(UUID, UInt64))}
        LIMIT 1 BY memory_id, version
    """


async def high_keys(
    org: str, namespace: str, keys: Sequence[str], *, ch: _CHClient | None = None
) -> set[str]:
    """The keys among `keys` with any version labelled 'high', live or deleted, under any
    memory id (a key deleted and written again gets a new one): the raw chunks and digests
    behind such a row may hold its text. memory_key follows the identity columns in
    loom.memory_versions' sort key, so this reads the namespace's memory_key and
    sensitivity columns."""
    if not keys:
        return set()
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT DISTINCT memory_key
        FROM loom.memory_versions
        WHERE org = {org:String}
          AND namespace = {ns:String}
          AND memory_key IN {keys:Array(String)}
          AND sensitivity = 'high'
        """,
        params={"org": org, "ns": namespace, "keys": sorted(set(keys))},
    )
    return {str(r["memory_key"]) for r in rows}


async def high_memory_ids(
    org: str,
    namespace: str,
    memory_key: str,
    memory_ids: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> set[str]:
    """The ids among `memory_ids` of rows of `memory_key` with any version labelled 'high'.
    The id filter is on the UUID column itself, so the memory_id_skip index applies; the
    output is aliased `mid`, since `AS memory_id` would compare the String alias against
    the UUIDs and match nothing."""
    if not memory_ids:
        return set()
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT DISTINCT toString(memory_id) AS mid
        FROM loom.memory_versions
        WHERE org = {org:String}
          AND namespace = {ns:String}
          AND memory_key = {key:String}
          AND memory_id IN {ids:Array(UUID)}
          AND sensitivity = 'high'
        """,
        params={"org": org, "ns": namespace, "key": memory_key, "ids": sorted(set(memory_ids))},
    )
    return {str(r["mid"]) for r in rows}


async def find_related_by_entities(
    identity: Identity,
    memory_key: str,
    *,
    scope: ReadFilters,
    top_k: int = 10,
    min_overlap: int = 1,
    groups: Callable[[list[str]], Awaitable[list[list[str]]]] | None = None,
    ch: _CHClient | None = None,
) -> tuple[list[str], list[dict[str, Any]]]:
    """Return (source_entities, related_rows) for `memory.related`.

    Two-step query: first fetch the source row's entities, then scan
    the namespace for active rows that intersect the source entities,
    ranked by overlap count desc. `groups` maps the source entities to the stored
    names a row may share, one group per entity (its cluster in the namespace's
    identity): a row shares a group once, whichever of its names it holds. Without it
    each source entity is its own group.

    Returns:
      - source_entities: the entity list on the source row (may be []
        if the extractor hasn't processed it or is disabled).
      - related_rows: list of {memory_key, memory_type, content_excerpt,
        overlap_count, shared_entities} for matches. Self is excluded.

    If source_entities is empty, related_rows is also empty (no query).
    Both statements stay inside `scope`. The scan and the excerpt fetch are not one
    snapshot: a match whose scanned version is gone before the fetch is left out.
    """
    ch = ch or _default_client()
    source_params: dict[str, Any] = {
        "org": identity.org,
        "ns": identity.namespace,
        "agent": identity.agent,
        "uid": identity.user_id,
        "sid": identity.session_id,
        "key": memory_key,
    }
    source_scope = scope_and(scope, source_params)
    source = await ch.query_one(
        f"""
        SELECT entities, sensitivity
        FROM loom.memory FINAL
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND agent = {{agent:String}}
          AND user_id = {{uid:String}}
          AND session_id = {{sid:String}}
          AND memory_key = {{key:String}}
          AND tombstoned_at IS NULL
          {source_scope}
        LIMIT 1
        """,
        params=source_params,
    )
    # A row labelled high after the extractor ran keeps entities mined from its value.
    if source is None or source.get("sensitivity") == "high":
        return ([], [])
    source_entities: list[str] = list(source.get("entities") or [])
    if not source_entities:
        return ([], [])
    shared = await groups(source_entities) if groups else [[e] for e in source_entities]
    if not shared:
        return (source_entities, [])

    # Rank on the columns that rank. The namespace scan reads `entities` (and
    # the key columns) for every candidate (about 1.4 MB), and the excerpts of
    # the top_k winners alone are read afterwards by their exact (memory_id,
    # version), from the stored 2 KB preview, never the
    # value column of every candidate (66 MB for four hits).
    related_params: dict[str, Any] = {
        "org": identity.org,
        "ns": identity.namespace,
        "ents": list(dict.fromkeys(n for g in shared for n in g)),
        "groups": shared,
        "key": memory_key,
        "min_overlap": int(min_overlap),
        "top_k": int(top_k),
    }
    related_scope = scope_and(scope, related_params)
    rows = await ch.query_all(
        f"""
        SELECT
            memory_id,
            memory_key,
            memory_type,
            version,
            arrayIntersect(entities, {{ents:Array(String)}}) AS shared_entities,
            arrayCount(g -> hasAny(entities, g), {{groups:Array(Array(String))}}) AS overlap_count
        FROM loom.memory FINAL
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND tombstoned_at IS NULL
          -- A 'high' row is readable by key only, not as a neighbour's excerpt.
          AND sensitivity != 'high'
          AND memory_key != {{key:String}}
          AND hasAny(entities, {{ents:Array(String)}})
          AND arrayCount(g -> hasAny(entities, g), {{groups:Array(Array(String))}})
              >= {{min_overlap:UInt32}}
          {related_scope}
        ORDER BY overlap_count DESC, created_at DESC
        LIMIT {{top_k:UInt32}}
        """,
        params=related_params,
    )
    if not rows or all("content_excerpt" in r for r in rows):
        return (source_entities, rows)
    excerpts = await ch.query_all(
        """
        SELECT memory_id, version, substring(value_preview, 1, 1200) AS content_excerpt
        FROM loom.memory
        WHERE org = {org:String}
          AND namespace = {ns:String}
          AND (memory_id, version) IN {pairs:Array(Tuple(UUID, UInt64))}
        LIMIT 1 BY memory_id, version
        """,
        params={
            "org": identity.org,
            "ns": identity.namespace,
            "pairs": [(str(r["memory_id"]), int(r["version"])) for r in rows],
        },
    )
    by_pair = {(str(e["memory_id"]), int(e["version"])): e["content_excerpt"] for e in excerpts}
    # A hit whose version the fetch did not return was merged away under a newer version
    # of its key, or erased, after the scan: it is left out, and the rest keep their order.
    hits: list[dict[str, Any]] = []
    for r in rows:
        pair = (str(r["memory_id"]), int(r["version"]))
        if pair in by_pair:
            hits.append({**r, "content_excerpt": by_pair[pair]})
    return (source_entities, hits)


# OFFSET pages need a total order: created_at is whole-second (a bulk write
# lands many rows in one second) and memory_key repeats across identities under
# a `*` axis. (memory_key, agent, user_id, session_id) is unique under FINAL with
# org + namespace fixed, so it breaks every tie.
_LIST_TIE = "memory_key, agent, user_id, session_id"
_LIST_ORDER = {
    "memory_key_asc": f"ORDER BY {_LIST_TIE}",
    "created_at_desc": f"ORDER BY created_at DESC, {_LIST_TIE}",
    "created_at_asc": f"ORDER BY created_at ASC, {_LIST_TIE}",  # anchor_first tier
}


# The keyword filter of a list: the value or the key holds the text, any case. A scan of
# the namespace's values (no text index on `value`), so it is offered on the namespace-scoped
# list only, where the primary key bounds the read to one namespace.
# The value of a 'high' row is not searched: it is readable by key only.
CONTAINS_PREDICATE = (
    "(positionCaseInsensitiveUTF8(memory_key, {contains:String}) > 0"
    " OR (sensitivity != 'high' AND positionCaseInsensitiveUTF8(value, {contains:String}) > 0))"
)


def memory_id_where(
    where: list[str],
    params: dict[str, Any],
    *,
    ref_states: Sequence[str] | None = None,
    id_prefix: str = "",
    applies: str = "",
    ended_lineages: Sequence[str] = (),
    merged: Sequence[tuple[str, str, datetime]] = (),
) -> None:
    """memory.list's id filters: only memories whose newest instruction-file ref is in one of
    `ref_states` (None = no such filter), read in ClickHouse (`REF_STATE_IDS_SQL`, which takes
    the statement's `org` and `ns`), only ids whose text starts with `id_prefix` ('' = no
    filter), and only memories kept for the scope `applies` names ('' = any,
    `fact_scope.applies_sql`); `ended` takes the lineages that ended and the merged
    branches as (repo tag, branch tag, merged at)."""
    if ref_states is not None:
        where.append(f"memory_id IN ({REF_STATE_IDS_SQL})")
        params["ref_states"] = list(ref_states)
    if id_prefix:
        where.append("startsWith(toString(memory_id), {id_prefix:String})")
        params["id_prefix"] = id_prefix
    if applies:
        where.append(fact_scope.applies_sql(applies))
    if applies == "ended":
        params["fs_ended_lineages"] = list(ended_lineages)
        params["fs_merged"] = list(merged)


def _identity_where(identity: Identity, where: list[str], params: dict[str, Any]) -> None:
    """The identity axes `list_by_namespace` and `count_by_namespace` share: `*` on an axis
    drops it from WHERE."""
    if identity.agent != "*":
        where.append("agent = {agent:String}")
        params["agent"] = identity.agent
    if identity.user_id != "*":
        where.append("user_id = {uid:String}")
        params["uid"] = identity.user_id
    if identity.session_id != "*":
        where.append("session_id = {sid:String}")
        params["sid"] = identity.session_id


# The keys of the namespace with a pinned version, found without FINAL (whose exact mode
# widens the pinned index to every key range a kept granule overlaps). A key whose newest
# version is pinned has one, so FINAL over these keys keeps the same rows.
_KEYS_WITH_A_PINNED_VERSION = """(agent, user_id, session_id, memory_key) IN (
    SELECT agent, user_id, session_id, memory_key
    FROM loom.memory
    WHERE org = {org:String} AND namespace = {ns:String} AND pinned = 1
)"""


def _content_where(
    where: list[str],
    params: dict[str, Any],
    *,
    memory_type: str | None,
    pinned_only: bool,
    conflicted_only: bool,
    undecided_only: bool,
    key_prefix: str | None,
    source_trace: str | None,
    tag_filter: TagFilter | None,
    contains: str | None,
) -> None:
    """The content filters `list_by_namespace` and `count_by_namespace` share, added to
    `where` and `params`, so a page and its count match the same rows. `pinned_only` reads
    the statement's `org` and `ns` parameters, and its statement ends with
    `PINNED_KEYS_CAP`."""
    if memory_type is not None:
        where.append("memory_type = {mt:String}")
        params["mt"] = memory_type
    if pinned_only:
        where.append("pinned = 1")
        where.append(_KEYS_WITH_A_PINNED_VERSION)
    if conflicted_only:
        where.append("status = 'conflicted'")
    if undecided_only:
        where.append(memory_stage.UNDECIDED_SQL)
    if key_prefix is not None:
        where.append("startsWith(memory_key, {prefix:String})")
        params["prefix"] = key_prefix
    if source_trace is not None:
        where.append(f"{TRACE_BODY_SQL} = {{st:String}}")
        params["st"] = source_trace
    if tag_filter is not None:
        where.append(tag_where(tag_filter, params))
    if contains:
        where.append(CONTAINS_PREDICATE)
        params["contains"] = contains


async def list_by_namespace(
    identity: Identity,
    *,
    scope: ReadFilters,
    memory_type: str | None = None,
    pinned_only: bool = False,
    conflicted_only: bool = False,
    undecided_only: bool = False,
    key_prefix: str | None = None,
    source_trace: str | None = None,
    tag_filter: TagFilter | None = None,
    contains: str | None = None,
    ref_states: Sequence[str] | None = None,
    id_prefix: str = "",
    applies: str = "",
    ended_lineages: Sequence[str] = (),
    merged: Sequence[tuple[str, str, datetime]] = (),
    order_by: str = "created_at_desc",
    limit: int = 200,
    offset: int = 0,
    include_tombstoned: bool = False,
    ch: _CHClient | None = None,
    preview: bool = False,
    exclude_high_sensitivity: bool = False,
    include_duplicates: bool = True,
    include_superseded: bool = True,
    include_proposed: bool = True,
    include_lapsed: bool = True,
    exclude_transcripts: bool = False,
    exclude_memory_types: Sequence[str] = (),
    exclude_undecided: bool = False,
    line: ServeLine | None = None,
) -> list[MemoryRow]:
    """List active memories under (org, namespace, agent, user, session).

    Filters:
      - memory_type: exact match (e.g. "preference", "procedural")
      - pinned_only: only rows where pinned=1
      - conflicted_only: only rows whose status is 'conflicted'
      - undecided_only: only rows that read undecided (`memory_stage.UNDECIDED_SQL`)
      - key_prefix:  startsWith(memory_key, prefix) — for hierarchical key spaces
      - tag_filter:  its tags matched as its `match` says: any one or every one in
                     any case, or any one exactly as memory.search matches
      - contains:    case-insensitive substring of the value or the key — the
                     keyword filter a browse page's search box applies; a
                     'high' row matches by its key only
      - ref_states, id_prefix, applies, ended_lineages, merged: memory.list's id
                     filters (`memory_id_where`)
      - include_lapsed: False leaves out a row past its `expires_at` or its
                     `valid_to`, and the shell an `anonymize` expiry left, none of
                     which search serves
      - exclude_transcripts: no trajectory transcript rows (`TRANSCRIPT_ROW_SQL`)
      - exclude_memory_types: none of these types
      - exclude_undecided: no row that reads undecided, as session start lists
      - line: only rows an automatic surface serves on that line of work
                     (`fact_scope.in_line_sql`); None = every row

    Ordering:
      - "created_at_desc" (default) — recent-first feed shape
      - "memory_key_asc"             — stable alphabetical listing shape

    Bounded by `limit` (default 200) — not unbounded. Every order ends in
    (memory_key, agent, user_id, session_id), so OFFSET pages neither skip
    nor repeat a row.
    """
    ch = ch or _default_client()
    # Wildcard `"*"` on any identity-tuple axis drops that axis from WHERE
    # (the dashboard's "everything in this namespace" view); exact-match
    # is the default so agent reads stay isolated to their own slice.
    where = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "status != 'rejected'",
    ]
    if not include_tombstoned:
        where.append("tombstoned_at IS NULL")
    params: dict[str, Any] = {
        "org": identity.org,
        "ns": identity.namespace,
        "limit": int(limit),
        "offset": int(offset),
    }
    if exclude_high_sensitivity:
        # Recency reads (startup pack) are casual retrieval; a 'high' row is
        # reachable by key only.
        where.append("sensitivity != 'high'")
    if not include_duplicates:
        # A duplicate's canonical is in the same scan.
        where.append("status != 'duplicate'")
    if not include_superseded:
        # A retired row is served only when asked.
        where.append("status != 'superseded'")
    if not include_proposed:
        # A fact on trial is served only when asked.
        where.append("status != 'proposed'")
    if not include_lapsed:
        where.append("(expires_at IS NULL OR expires_at > now())")
        where.append("(valid_to IS NULL OR valid_to > now())")
        where.append("NOT startsWith(redaction_reason, {anonymized:String})")
        params["anonymized"] = ANONYMIZED_REASON
    if exclude_undecided:
        where.append("NOT " + memory_stage.UNDECIDED_SQL)
    if line is not None:
        where.append(fact_scope.in_line_sql())
        params.update(fact_scope.in_line_params(line))
    _identity_where(identity, where, params)
    where.extend(scope_where(scope, params))
    _content_where(
        where,
        params,
        memory_type=memory_type,
        pinned_only=pinned_only,
        conflicted_only=conflicted_only,
        undecided_only=undecided_only,
        key_prefix=key_prefix,
        source_trace=source_trace,
        tag_filter=tag_filter,
        contains=contains,
    )
    memory_id_where(
        where,
        params,
        ref_states=ref_states,
        id_prefix=id_prefix,
        applies=applies,
        ended_lineages=ended_lineages,
        merged=merged,
    )
    if exclude_transcripts:
        where.append("NOT " + TRANSCRIPT_ROW_SQL)
    if exclude_memory_types:
        where.append("memory_type NOT IN {xmt:Array(String)}")
        params["xmt"] = list(exclude_memory_types)

    tail = PINNED_KEYS_CAP if pinned_only else ""
    order_clause = _LIST_ORDER.get(order_by)
    if order_clause is None:
        raise ValueError(
            f"unknown order_by: {order_by!r}; use 'created_at_desc', 'created_at_asc' "
            "or 'memory_key_asc'",
        )

    # A list reads the stored 2 KB preview and the
    # value's length, never the value column (54 MB per page of 100 on a
    # namespace of large values); a caller that needs the whole value asks
    # for it.
    if preview:
        # Locate, then read — see _locate_then_preview.
        return await _locate_then_preview(
            ch, identity, where=where, order_clause=order_clause, params=params, tail=tail
        )
    rows = await ch.query_all(
        f"""
        SELECT
            memory_id,
            org, namespace, agent, user_id, session_id,
            memory_key, memory_type, value, 0 AS value_truncated, confidence, version, pinned,
            char_limit,
            created_at, updated_at, expires_at, valid_at, tombstoned_at, redacted_at,
            status, requires_review, run_id, source_trace, tags, entities, files,
            evidence_count, recall_count, last_recalled_at, sensitivity,
            content_sha256, verified_by, verified_at, verified_sha256, actor, source_class
        FROM loom.memory FINAL
        WHERE {" AND ".join(where)}
        {order_clause}
        LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}
        {tail}
        """,
        params=params,
    )
    return [_hydrate(r) for r in rows]


async def _locate_then_preview(
    ch: _CHClient,
    identity: Identity,
    *,
    where: list[str],
    order_clause: str,
    params: dict[str, Any],
    tail: str,
) -> list[MemoryRow]:
    """The preview page in two statements. The page's ORDER BY is not the
    sort key, so under FINAL one statement sees every version of every key
    before it keeps a page — and `value_preview` would be most of what it
    reads (3.8 MB of 4.7 MB, 2,962 rows for 101). The key and card columns
    locate the page (0.7 MB); the previews come by (memory_id, version)
    pairs without FINAL, from the page's own granules.

    The two statements are not one snapshot. Every located row is returned, so a
    caller that pages by the rows read stays on the located page; a row whose version
    the fetch did not return (merged away under a newer version of its key, or erased,
    after the locate) carries no value and `value_unread`."""
    located = await ch.query_all(
        f"""
        SELECT
            memory_id,
            org, namespace, agent, user_id, session_id,
            memory_key, memory_type, value_len > 2048 AS value_truncated,
            confidence, version, pinned, char_limit,
            created_at, updated_at, expires_at, valid_at, tombstoned_at, redacted_at,
            status, requires_review, run_id, source_trace, tags, entities,
            evidence_count, recall_count, last_recalled_at, sensitivity,
            content_sha256, verified_by, verified_at, verified_sha256, actor, source_class
        FROM loom.memory FINAL
        WHERE {" AND ".join(where)}
        {order_clause}
        LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}
        {tail}
        """,
        params=params,
    )
    if not located:
        return []
    pairs = [(str(r["memory_id"]), int(r["version"])) for r in located]
    previews = await ch.query_all(
        """
        SELECT memory_id, version, value_preview
        FROM loom.memory
        WHERE org = {org:String}
          AND namespace = {ns:String}
          AND (memory_id, version) IN {pairs:Array(Tuple(UUID, UInt64))}
        LIMIT 1 BY memory_id, version
        """,
        params={"org": identity.org, "ns": identity.namespace, "pairs": pairs},
    )
    by_pair = {(str(p["memory_id"]), int(p["version"])): p["value_preview"] for p in previews}
    out: list[MemoryRow] = []
    for r in located:
        pair = (str(r["memory_id"]), int(r["version"]))
        out.append(_hydrate({**r, "value": by_pair.get(pair), "value_unread": pair not in by_pair}))
    return out


async def versions_above(
    org: str,
    namespace: str,
    rows: list[dict[str, Any]],
    *,
    ch: _CHClient | None = None,
) -> dict[tuple[str, str, str, str], list[tuple[int, bool, int, str]]]:
    """Every committed version of each row's key (agent, user_id, session_id, memory_key)
    above the lowest version among `rows`, newest first, with whether it is a delete's
    tombstone (a blacklist sweep's is not one), for memory.delete_version's tombstone the
    version it removed (0 otherwise), and the content_sha256 of a live version ('' for
    any tombstone). From loom.memory_versions, which keeps every version (a merge of
    loom.memory keeps only the newest). Read with sequential consistency, since the answer
    feeds the write."""
    if not rows:
        return {}
    ch = ch or _default_client()
    keys = sorted({(r["agent"], r["user_id"], r["session_id"], r["memory_key"]) for r in rows})
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "keys": keys,
        "v": min(int(r["version"]) for r in rows),
        "sweep": SWEEP_REASON_PREFIX,
        "dv": DELETE_VERSION_TRACE,
    }
    found = await ch.query_all(
        f"""
        SELECT agent, user_id, session_id, memory_key,
               arrayReverseSort(groupArray((version, deleted, target, live_sha))) AS versions
        FROM (
            SELECT agent, user_id, session_id, memory_key, version,
                   tombstoned_at IS NOT NULL
                       AND NOT startsWith(expire_reason, {{sweep:String}}) AS deleted,
                   if(
                       tombstoned_at IS NOT NULL AND startsWith(source_trace, {{dv:String}}),
                       toUInt64OrZero(substring(source_trace, length({{dv:String}}) + 1)),
                       0
                   ) AS target,
                   if(tombstoned_at IS NULL, toString(content_sha256), '') AS live_sha
            FROM loom.memory_versions
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND (agent, user_id, session_id, memory_key)
                  IN {{keys:Array(Tuple(String, String, String, String))}}
              AND version > {{v:UInt64}}
        )
        GROUP BY agent, user_id, session_id, memory_key
        {_SEQUENTIAL if read_your_writes_enabled() else ""}
        """,
        params=params,
    )
    return {
        (f["agent"], f["user_id"], f["session_id"], f["memory_key"]): [
            (int(v), bool(d), int(t), hash_text(sha)) for v, d, t, sha in f["versions"]
        ]
        for f in found
    }


# The columns a copy of a row may change that a write of a new value replaces from its own
# input or its insert, whatever the row it read held: the tags and confidence a label or
# demotion changes, the entities the entity worker adds (a write of new text takes its
# own, or none), the value (a copy keeps its hash) and the retention `ch.insert` stamps.
# A status, a redaction and the other verdicts a revision resets stay compared: the
# write's own checks read them.
COPY_FREE_COLUMNS = (
    "version",
    "updated_at",
    "tags",
    "confidence",
    "entities",
    "value",
    "value_json",
    *STAMP_COLUMNS,
)


async def copy_hashes(
    org: str,
    namespace: str,
    versions: Sequence[tuple[str, str, str, str, int]],
    *,
    ch: _CHClient | None = None,
) -> dict[tuple[str, str, str, str, int], int]:
    """A hash of every column but COPY_FREE_COLUMNS of each version named by (agent,
    user_id, session_id, memory_key, version), from loom.memory_versions: two versions with
    one hash differ only in what a write of a new value replaces. Read with sequential
    consistency, since the answer feeds the write."""
    if not versions:
        return {}
    ch = ch or _default_client()
    found = await ch.query_all(
        f"""
        SELECT agent, user_id, session_id, memory_key, version,
               cityHash64(tuple(* EXCEPT ({", ".join(COPY_FREE_COLUMNS)}))) AS kept
        FROM loom.memory_versions
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND (agent, user_id, session_id, memory_key, version)
              IN {{versions:Array(Tuple(String, String, String, String, UInt64))}}
        {_SEQUENTIAL if read_your_writes_enabled() else ""}
        """,
        params={"org": org, "ns": namespace, "versions": list(versions)},
    )
    return {
        (f["agent"], f["user_id"], f["session_id"], f["memory_key"], int(f["version"])): int(
            f["kept"]
        )
        for f in found
    }


async def live_keys(
    org: str,
    namespace: str,
    *,
    scope: ReadFilters,
    limit: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The identity and key of every live row of the namespace, as one statement reads
    them: the rows memory.list serves with every identity at "*" and superseded and
    duplicate rows included (a proposed row, on trial, is not). At most `limit` + 1, so a
    caller can tell it was cut."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace, "limit": int(limit) + 1}
    where = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "tombstoned_at IS NULL",
        "status != 'proposed'",
        *scope_where(scope, params),
    ]
    return await ch.query_all(
        f"""
        SELECT agent, user_id, session_id, memory_key
        FROM loom.memory FINAL
        WHERE {" AND ".join(where)}
        ORDER BY agent, user_id, session_id, memory_key
        LIMIT {{limit:UInt32}}
        """,
        params=params,
    )


async def namespace_version(org: str, namespace: str, *, ch: _CHClient | None = None) -> int:
    """The namespace's newest memory version — the change watermark for
    pollers. Every write path inserts a row with a
    higher `version`, so `max(version)` moves on any set, update, delete,
    pin or restore. No FINAL: the maximum over every version row IS the
    newest. 0 for an empty namespace."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT max(version) AS v
        FROM loom.memory
        WHERE org = {org:String} AND namespace = {ns:String}
        """,
        params={"org": org, "ns": namespace},
    )
    return int((rows[0] if rows else {}).get("v") or 0)


async def count_by_namespace(
    identity: Identity,
    *,
    scope: ReadFilters,
    memory_type: str | None = None,
    pinned_only: bool = False,
    conflicted_only: bool = False,
    undecided_only: bool = False,
    key_prefix: str | None = None,
    source_trace: str | None = None,
    tag_filter: TagFilter | None = None,
    contains: str | None = None,
    ref_states: Sequence[str] | None = None,
    id_prefix: str = "",
    applies: str = "",
    ended_lineages: Sequence[str] = (),
    merged: Sequence[tuple[str, str, datetime]] = (),
    include_tombstoned: bool = False,
    created_since: datetime | None = None,
    ch: _CHClient | None = None,
    include_duplicates: bool = True,
    include_superseded: bool = True,
    include_proposed: bool = True,
) -> int:
    """Total rows matching the same scope as `list_by_namespace` — the true
    count behind a (possibly truncated) list page, so the UI can show
    "N of TOTAL" rather than "N of <page cap>". WHERE mirrors
    `list_by_namespace` exactly; keep the two in sync.
    """
    ch = ch or _default_client()
    where = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "status != 'rejected'",
    ]
    if not include_tombstoned:
        where.append("tombstoned_at IS NULL")
    params: dict[str, Any] = {
        "org": identity.org,
        "ns": identity.namespace,
    }
    if not include_duplicates:
        where.append("status != 'duplicate'")  # as list_by_namespace
    if not include_superseded:
        where.append("status != 'superseded'")  # as list_by_namespace
    if not include_proposed:
        where.append("status != 'proposed'")  # as list_by_namespace
    _identity_where(identity, where, params)
    where.extend(scope_where(scope, params))
    _content_where(
        where,
        params,
        memory_type=memory_type,
        pinned_only=pinned_only,
        conflicted_only=conflicted_only,
        undecided_only=undecided_only,
        key_prefix=key_prefix,
        source_trace=source_trace,
        tag_filter=tag_filter,
        contains=contains,
    )
    memory_id_where(
        where,
        params,
        ref_states=ref_states,
        id_prefix=id_prefix,
        applies=applies,
        ended_lineages=ended_lineages,
        merged=merged,
    )
    if created_since is not None:
        where.append("created_at >= {since:DateTime}")
        params["since"] = created_since
    tail = PINNED_KEYS_CAP if pinned_only else ""
    row = await ch.query_one(
        f"SELECT count() AS n FROM loom.memory FINAL WHERE {' AND '.join(where)} {tail}",
        params=params,
    )
    return int(row["n"]) if row else 0


async def _overlay_usage_totals(row: MemoryRow, ch: _CHClient) -> MemoryRow:
    """The row with its usage counters raised to its usage totals (`usage_counters`). A
    failed read keeps the row's own counters and is noted (`memory: usage_totals_unread`)."""
    [raised] = await overlay_usage_totals_many([row], ch=ch)
    return raised


async def overlay_usage_totals_many(
    rows: list[MemoryRow], *, ch: _CHClient | None = None
) -> list[MemoryRow]:
    """`_overlay_usage_totals` for rows of one namespace, in one statement."""
    if not rows:
        return rows
    by_id = await usage_totals_by_id(
        rows[0].org, rows[0].namespace, [str(r.memory_id) for r in rows], ch=ch
    )
    return [
        r.model_copy(update=usage_counters.raised(dict(r), by_id.get(str(r.memory_id))))
        for r in rows
    ]


async def usage_totals_by_id(
    org: str, namespace: str, memory_ids: list[str], *, ch: _CHClient | None = None
) -> dict[str, dict[str, Any]]:
    """The summed usage totals of the namespace's `memory_ids`, by memory_id, as
    `usage_counters.raised` takes them; none when the read fails (noted as
    `memory: usage_totals_unread`)."""
    if not memory_ids:
        return {}
    try:
        totals = await (ch or _default_client()).query_all(
            usage_counters.TOTALS_BY_ID, params={"org": org, "ns": namespace, "ids": memory_ids}
        )
    except Exception as e:  # noqa: BLE001 — usage totals are optional; keep the rows
        degradations.partial("memory", "usage_totals_unread", e)
        return {}
    return {str(t["memory_id"]): t for t in totals}


# The memory rows the inventory counts: not tombstoned and in a served status
# (`served_status_sql`, as the search legs read it: not a duplicate, superseded,
# proposed or rejected row). Expiry and validity follow `memory.list` and `memory.get`:
# a row past `expires_at` or `valid_to` is served until the sweep, so it counts.
_SERVED_ROWS = f"tombstoned_at IS NULL AND {served_status_sql()}"


async def live_tally(
    org: str, namespace: str, *, scope: ReadFilters, ch: _CHClient | None = None
) -> tuple[int, datetime | None]:
    """The namespace's memory rows inside `scope` (`_SERVED_ROWS`), and the newest write
    among them."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace}
    row = await ch.query_one(
        "SELECT count() AS n, if(n = 0, NULL, max(updated_at)) AS latest FROM loom.memory FINAL "
        f"WHERE org = {{org:String}} AND namespace = {{ns:String}} AND {_SERVED_ROWS}"
        + scope_and(scope, params),
        params,
    )
    return (int(row["n"]), row["latest"]) if row else (0, None)


async def live_row_count(org: str, namespace: str, *, ch: _CHClient | None = None) -> int:
    """How many memory rows of the namespace are not tombstoned, served or not (unlike
    `live_tally`), with no read scope."""
    ch = ch or _default_client()
    row = await ch.query_one(
        "SELECT count() AS n FROM loom.memory FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL",
        {"org": org, "ns": namespace},
    )
    return int((row or {}).get("n") or 0)


# Identity column → the rows that name one. `user_id` '-' is the unset identity, never
# a user; `actor` '' is a row written before it was stamped.
_NAMED: dict[IdentityColumn, str] = {
    "agent": "agent != ''",
    "actor": "actor != ''",
    "user_id": "user_id NOT IN ('', '-')",
}


async def identity_tally(
    org: str,
    namespace: str,
    column: IdentityColumn,
    *,
    scope: ReadFilters,
    limit: int,
    ch: _CHClient | None = None,
) -> tuple[int, list[tuple[str, int]]]:
    """Distinct values of `column` (agent, actor or user_id) on the rows `live_tally`
    counts, and the `limit` that carry the most rows."""
    ch = ch or _default_client()
    # The total rides on the listed rows, so at least one is read.
    params: dict[str, Any] = {"org": org, "ns": namespace, "lim": max(1, limit)}
    rows = await ch.query_all(
        f"SELECT {column} AS name, count() AS n, count() OVER () AS total "
        "FROM loom.memory FINAL "
        f"WHERE org = {{org:String}} AND namespace = {{ns:String}} AND {_SERVED_ROWS} "
        f"AND {_NAMED[column]}{scope_and(scope, params)} "
        f"GROUP BY {column} ORDER BY n DESC, name LIMIT {{lim:UInt32}}",
        params,
    )
    total = int(rows[0]["total"]) if rows else 0
    return total, [(str(r["name"]), int(r["n"])) for r in rows][:limit]


# A memory row within its namespace: (agent, user_id, session_id, memory_key).
RowKey = tuple[str, str, str, str]
# One revision of a row: its RowKey and version.
RevisionKey = tuple[str, str, str, str, int]


async def live_revisions(
    org: str,
    namespace: str,
    *,
    scope: ReadFilters,
    memory_ids: Sequence[str],
    identities: Sequence[RowKey],
    hash_max_bytes: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The live heads of the rows named by `memory_ids` or by full identity
    (agent, user_id, session_id, memory_key), with the identifiers a citation needs
    (memory_id, version, status, content hash) and no content, inside the caller's read
    `scope`. The hash is the one memory.get serves (`_served_hashes`), for a row whose
    value is at most `hash_max_bytes`. A high-sensitivity row gets none: a short secret's
    hash can be guessed, and these reports are unaudited reads, so it is left out as
    memory.list leaves it out. `hash_withheld` says which rule left a hash out: 'high',
    'size', or '' for a row that is hashed. Under Postgres a row is cited only while it
    is its key's live head at the version read, in the same redaction state, so a delete,
    a rewrite or a redaction ClickHouse has not published is not cited."""
    if not memory_ids and not identities:
        return []
    ch = ch or _default_client()
    # Each id and identity names one row.
    params: dict[str, Any] = {"org": org, "ns": namespace, "cap": len(memory_ids) + len(identities)}
    # A branch is sent only for a list that names a row. Beside an `IN` over an empty
    # list, a server that does not fold it away cannot prune the other branch by the
    # sorting key or the memory_id index, and reads the whole namespace.
    named: list[str] = []
    if memory_ids:
        params["ids"] = list(memory_ids)
        named.append("memory_id IN {ids:Array(UUID)}")
    if identities:
        params["identities"] = list(identities)
        named.append(
            "(agent, user_id, session_id, memory_key)"
            " IN {identities:Array(Tuple(String, String, String, String))}"
        )
    # The id is selected under another name: an alias named memory_id would shadow the
    # column in WHERE.
    rows = await ch.query_all(
        f"""
        SELECT memory_key, toString(memory_id) AS id, version, sensitivity, value_len,
               redacted_at IS NOT NULL AS redacted,
               agent, user_id, session_id, memory_type, source_class, updated_at, status
        FROM loom.memory FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND tombstoned_at IS NULL
          AND ({" OR ".join(named)})
          {scope_and(scope, params)}
        LIMIT {{cap:UInt32}}
        """,
        params=params,
    )
    heads = await _authority_heads(org, namespace, rows)
    if heads is not None:
        rows = [r for r in rows if _served(r, heads.get(_row_key(r)))]
    # 0 cites no hash; otherwise every row but a high one or one over the bound.
    for r in rows:
        r["hash_withheld"] = _hash_withheld(r, hash_max_bytes)
    hashable = [r for r in rows if not r["hash_withheld"]]
    hashes = await _served_hashes(org, namespace, hashable, hash_max_bytes, ch, heads)
    for r in rows:
        r["memory_id"] = r.pop("id")
        del r["sensitivity"], r["value_len"], r["redacted"]
        r["content_sha256"] = hashes.get(_revision_key(r), "")
    return rows


def _hash_withheld(r: dict[str, Any], hash_max_bytes: int) -> str:
    """Why `live_revisions` reads no hash for the row: 'high' for a high-sensitivity
    row, 'size' for a value over the bound (every value when the bound is 0), else ''."""
    if r["sensitivity"] == "high":
        return "high"
    return "size" if hash_max_bytes <= 0 or int(r["value_len"]) > hash_max_bytes else ""


def _row_key(r: dict[str, Any]) -> RowKey:
    return (r["agent"], r["user_id"], r["session_id"], r["memory_key"])


def _revision_key(r: dict[str, Any]) -> RevisionKey:
    return (*_row_key(r), r["version"])


def _served(r: dict[str, Any], head: dict[str, Any] | None) -> bool:
    """Whether the authority's `head` of the ClickHouse row `r`'s key serves it: the same
    version in the same redaction state, as `lifecycle.served_rows` judges a listed row."""
    return (
        head is not None
        and int(head["version"]) == int(r["version"])
        and (head.get("redacted_at") is not None) == bool(r["redacted"])
    )


async def _authority_heads(
    org: str, namespace: str, rows: list[dict[str, Any]]
) -> dict[RowKey, dict[str, Any]] | None:
    """The Postgres authority's head of each row's key; None on the ClickHouse authority."""
    if not pg.enabled():
        return None
    heads = await pg_memory.heads_by_keys([(org, namespace, *_row_key(r)) for r in rows])
    return {k[2:]: h for k, h in heads.items()}


async def _served_hashes(
    org: str,
    namespace: str,
    revisions: list[dict[str, Any]],
    max_bytes: int,
    ch: _CHClient,
    heads: dict[RowKey, dict[str, Any]] | None,
) -> dict[RevisionKey, str]:
    """The hash memory.get serves for each revision, by its row key and version: the hash
    of the value it serves, not the stored column, which can differ for an object (the
    JSON column drops a null field). The value is read by each row's whole sorting key
    (the primary index prunes to their granules), hashed here and never returned. Under
    Postgres (`heads`) the value is the authority's head's, which `live_revisions` kept
    only at the version ClickHouse selected. On ClickHouse, a row revised between the two
    reads gets none rather than another revision's."""
    if not revisions:
        return {}
    if heads is not None:
        # memory.get serves the authority's head, whose value keeps a null field; every
        # revision here is its head's version (`_served`).
        return {
            _revision_key(r): served_content_sha256(
                parse_memory_value(heads[_row_key(r)].get("value"))
            )
            for r in revisions
        }
    keys = [_row_key(r) for r in revisions]
    rows = await ch.query_all(
        f"""
        SELECT agent, user_id, session_id, memory_key, version, {SERVED_VALUE} AS value
        FROM loom.memory FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND tombstoned_at IS NULL
          AND (agent, user_id, session_id, memory_key)
              IN {{keys:Array(Tuple(String, String, String, String))}}
          AND value_len <= {{max:UInt32}}
        LIMIT {{cap:UInt32}}
        """,
        params={"org": org, "ns": namespace, "keys": keys, "cap": len(keys), "max": max_bytes},
    )
    # Decoded as memory.get decodes it: a string value is stored raw, not as JSON.
    return {_revision_key(r): served_content_sha256(parse_memory_value(r["value"])) for r in rows}
