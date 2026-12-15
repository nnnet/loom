"""Repository for loom.shared — the namespace-wide promoted-memory plane.

memory.promote inserts here (with a sentinel agent='_shared' embedding
row on the embeddings side); memory.demote tombstones via RMT(version)
plus tombstones the matching scope='shared' embedding.

Embedding-row side-effects also live here (insert at promote time,
versioned re-emit tombstone at demote time) since they're tightly coupled
to the shared lifecycle — keeping them off in a separate repo would
let the two go out of sync.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.core.ch_writes import mirrored_insert_settings
from server.core.hashing import served_row_value, sha256_value
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.core.rmt_carry import register
from server.memory.domain.definitions import DEFINITION_KEY_PREFIX
from server.memory.domain.memory_types import DEFINITION
from server.memory.domain.search_types import SHARED_AGENT
from server.memory.store.sql import _SEQUENTIAL, read_your_writes_enabled

# Every persisted column of loom.shared, in DDL order. `ch.insert` takes its
# column list from the row, and FINAL serves the DDL default of a column the
# newest version omits over the value the promotion wrote.
SHARED_PERSISTED_COLS: tuple[str, ...] = (
    "org",
    "namespace",
    "memory_key",
    "value",
    "memory_type",
    "confidence",
    "promoted_from",
    "promotion_event",
    "promoted_from_candidate_id",
    "promoted_by",
    "rationale",
    "promoted_at",
    "reversible_until",
    "superseded_by",
    "tombstoned_at",
    "version",
)
register("loom.shared", key=("org", "namespace", "memory_key"), columns=SHARED_PERSISTED_COLS)


async def insert_shared_row(
    row: dict[str, Any],
    *,
    ch: _CHClient | None = None,
) -> None:
    """Insert one full loom.shared version row: promote (a new row) and
    demote (the live row again with `tombstoned_at` set and a higher
    version). A row missing a persisted column, or naming an unknown one,
    raises ValueError before anything is written.

    `loom.shared_versions_mv` copies each inserted row to the history of shared copies,
    so the insert is committed with `mirrored_insert_settings`: a retried block lands
    in the history once."""
    missing = sorted(set(SHARED_PERSISTED_COLS) - set(row))
    unknown = sorted(set(row) - set(SHARED_PERSISTED_COLS))
    if missing or unknown:
        raise ValueError(
            f"loom.shared row ({row.get('memory_key', '?')!r}) is not a full version row: "
            f"missing={missing} unknown={unknown}"
        )
    ch = ch or _default_client()
    from server.memory.store.refusals import assert_shared_publication, shared_retirement

    if row.get("tombstoned_at") is not None:
        async with shared_retirement(ch, row) as publish:
            if publish:
                await ch.insert("loom.shared", [row], settings=mirrored_insert_settings())
        return
    assert_shared_publication(row)
    await ch.insert("loom.shared", [row], settings=mirrored_insert_settings())


async def insert_shared_embedding(
    row: dict[str, Any],
    *,
    ch: _CHClient | None = None,
) -> None:
    """Insert the scope='shared' embedding mirror at promote time.

    The embedding lives in loom.memory_embeddings with agent='_shared'
    and scope='shared' (sentinels — see memory.search's WHERE filter).
    Built through `build_embedding_row` like every other embeddings write:
    a raw dict leaves the app-side lemma column empty (the lemma lexical leg
    never finds the row) and every unnamed column at its DDL default.
    """
    from server.memory.store import vector_index
    from server.memory.store.rows import build_embedding_row

    ch = ch or _default_client()
    from server.memory.store.refusals import assert_shared_publication

    assert_shared_publication(row, vector=True)
    built = build_embedding_row(**row)
    targets = await vector_index.read_targets([built])
    await vector_index.write_index_rows([built], targets, ch=ch)  # the vector copy first
    await ch.insert(
        "loom.memory_embeddings",
        [built],
        settings={"async_insert": 0, "wait_for_async_insert": 1},
    )


async def shared_embedding_source(
    row: dict[str, Any], *, ch: _CHClient
) -> tuple[dict[str, Any], Any, set[str]] | None:
    """The complete approved source behind this shared cache row, if it still agrees."""
    from server.core import pg
    from server.memory.domain.excerpt import build_excerpt
    from server.memory.domain.promotion_source import promotion_keys, promotion_users
    from server.memory.domain.temporal_sql import SERVED_STATUSES
    from server.memory.store import pg_memory
    from server.memory.store.reads import memory_rows_by_identity_keys
    from server.memory.store.rows import _hydrate

    shared = await fetch_shared(row["org"], row["namespace"], row["memory_key"], strong=True, ch=ch)
    if not shared or shared.get("tombstoned_at") is not None:
        return None
    entries = shared.get("promoted_from") or []
    users = promotion_users(entries, row["org"], row["namespace"])
    if users is None:
        return None
    keys = promotion_keys(entries, row["org"], row["namespace"])
    if keys is None:
        return None
    if pg.enabled():
        raw_heads = await pg_memory.heads_by_keys(keys, include_tombstoned=True, durable=True)
        heads = {key: _hydrate(head) for key, head in raw_heads.items()}
    else:
        heads = await memory_rows_by_identity_keys(
            keys, include_tombstoned=True, sequential=True, ch=ch
        )
    digest = sha256_value(served_row_value(shared))
    for key in keys:
        source = heads.get(key)
        if source is None or sha256_value(source.value) != digest:
            continue
        if (
            source.status not in SERVED_STATUSES
            or source.requires_review
            or source.tombstoned_at
            or source.sensitivity == "high"
        ):
            continue
        if row.get("content_excerpt") == build_excerpt(
            json.dumps(source.value, default=str), memory_key=source.memory_key
        ):
            return shared, source, users
    return None


async def repair_shared_embeddings(
    rows: list[dict[str, Any]], *, ch: _CHClient
) -> list[dict[str, Any]]:
    """Repair a shared mirror only while its full promoted source still qualifies."""
    from server.core.hashing import sha256_value
    from server.memory.domain.trust import verification_state
    from server.memory.store.refusals import source_publication

    written = []
    for row in rows:
        proof = await shared_embedding_source(row, ch=ch)
        if proof is None:
            continue
        shared, source, users = proof
        digest = sha256_value(source.value)
        async with source_publication(ch, source, row["memory_key"], refusal_users=users) as mark:
            current = await fetch_shared(
                row["org"], row["namespace"], row["memory_key"], strong=True, ch=ch
            )
            if current != shared:
                continue
            mark(True)
            await insert_shared_embedding(
                {
                    **row,
                    "content_sha256": digest,
                    "source_class": source.source_class,
                    "verified": int(
                        verification_state(source.verified_by, source.verified_sha256, digest)
                        in ("human", "process")
                    ),
                },
                ch=ch,
            )
            mark(False)
            written.append(row)
    return written


async def guidance_heads(
    org: str, keys: Sequence[tuple[str, str]]
) -> dict[tuple[str, str], dict[str, Any]]:
    """Current lifecycle of shared rows named by the authorized search window."""
    if not keys:
        return {}
    rows = await query_all_sliced(
        _default_client(),
        f"""
        SELECT namespace, memory_key, value, version, superseded_by, tombstoned_at
        FROM loom.shared FINAL
        PREWHERE org = {{org:String}}
          AND (namespace, memory_key) IN {{keys:Array(Tuple(String, String))}}
        {_SEQUENTIAL if read_your_writes_enabled() else ""}
        """,
        {"org": org, "keys": sorted(set(keys))},
        "keys",
    )
    # The body a shared hit serves is hashed as `shared_embedding_source` hashes it.
    return {
        (str(r["namespace"]), str(r["memory_key"])): {
            **{k: v for k, v in r.items() if k != "value"},
            "content_sha256": sha256_value(served_row_value(r)),
        }
        for r in rows
    }


async def fetch_shared(
    org: str,
    namespace: str,
    memory_key: str,
    *,
    strong: bool = False,
    ch: _CHClient | None = None,
) -> dict[str, Any] | None:
    """Get the latest shared row for (org, ns, memory_key). FINAL
    collapses earlier promotions/demotes. Returns the row dict; the
    caller checks `tombstoned_at` for liveness. `strong` reads every
    acknowledged write, a write another replica made just before included.

    `promoted_from_candidate_id` is NULL for the auto-promote path;
    populated by learnings.review so memory.lineage resolves the
    candidate by FK lookup instead of a time-window match.
    """
    ch = ch or _default_client()
    return await ch.query_one(
        """
        SELECT value, memory_type, confidence, promoted_from, promotion_event,
               promoted_from_candidate_id,
               promoted_by, rationale, promoted_at, reversible_until, tombstoned_at, version
        FROM loom.shared FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND memory_key = {memory_key:String}
        LIMIT 1
        """
        + (_SEQUENTIAL if strong else ""),
        params={"org": org, "ns": namespace, "memory_key": memory_key},
    )


async def tombstone_shared_embedding(
    org: str,
    namespace: str,
    memory_key: str,
    when: datetime,
    *,
    version: int,
    strong: bool = False,
    ch: _CHClient | None = None,
) -> None:
    """Mark the scope='shared' embedding tombstoned so memory.search
    stops returning the demoted memory. `version` is the loom.shared
    tombstone's: rows at or above it are a newer write's and are kept. A
    versioned re-emit of the live shared rows with `tombstoned_at` set, not
    an ALTER UPDATE: a mutation rewrites parts through Keeper, and any
    UPDATE on the vector table costs the fact leg its codes-first read. The
    insert is committed, so demote's contract holds: a read after demote sees
    the absence. `strong` reads the live vectors strongly."""
    import server.memory.store as memory_repo

    ch = ch or _default_client()
    await memory_repo.reemit_shared_embedding_rows(
        org, namespace, memory_key, ch=ch, strong=strong, tombstoned_at=when, version=int(version)
    )


async def newest_shared_vector_version(
    org: str, namespace: str, memory_key: str, *, ch: _CHClient | None = None
) -> int:
    """The newest version among the key's scope='shared' vectors, a retired one included,
    read strongly; 0 when it has none."""
    ch = ch or _default_client()
    row = await ch.query_one(
        """
        SELECT max(version) AS version FROM loom.memory_embeddings
        WHERE org = {org:String} AND namespace = {ns:String} AND agent = {agent:String}
          AND user_id = '-' AND session_id = '-' AND scope = 'shared'
          AND memory_key = {memory_key:String}
        """
        + _SEQUENTIAL,
        params={"org": org, "ns": namespace, "agent": SHARED_AGENT, "memory_key": memory_key},
    )
    return int(row["version"]) if row else 0


async def definition_rows(
    org: str, namespace: str, ceiling: int, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The live shared definitions' key, `value`, `promoted_from`, `promoted_at`,
    `promotion_event` and `total` (the count of every live shared definition), the most
    recently promoted first (`promoted_at`, then `promotion_event` as text), at most twice
    `ceiling`, read strongly. Past the first `ceiling` the value is ''."""
    ch = ch or _default_client()
    return await ch.query_all(
        """
        SELECT memory_key, if(rn <= {ceiling:UInt32}, value, '') AS value, promoted_from,
               promoted_at, promotion_event, total
        FROM (
            SELECT memory_key, value, promoted_from, promoted_at, promotion_event,
                   row_number() OVER (
                       ORDER BY promoted_at DESC, toString(promotion_event) DESC
                   ) AS rn,
                   count() OVER () AS total
            FROM loom.shared FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND memory_type = {type:String} AND startsWith(memory_key, {prefix:String})
              AND tombstoned_at IS NULL
        )
        ORDER BY rn
        LIMIT {lim:UInt32}
        """
        + _SEQUENTIAL,
        params={
            "org": org,
            "ns": namespace,
            "ceiling": ceiling,
            "lim": 2 * ceiling,
            "type": DEFINITION,
            "prefix": DEFINITION_KEY_PREFIX,
        },
    )


async def shared_definitions(
    org: str, namespace: str, limit: int, *, strong: bool = True, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The live shared definitions' keys with the `term` and `aliases` their values hold and
    their `promoted_from`, `promoted_at` and `promotion_event`, the most recently promoted
    first, at most `limit`; only those fields leave the store, whatever a value's size.
    `strong` reads with sequential consistency.

    A term that is not a string reads as '', aliases that are not an array as [], and an
    alias that is not a string as its JSON text."""
    ch = ch or _default_client()
    return await ch.query_all(
        """
        SELECT memory_key,
               if(JSONType(value, 'term') = 'String', JSONExtractString(value, 'term'), '') AS term,
               JSONExtract(value, 'aliases', 'Array(String)') AS aliases,
               promoted_from, promoted_at, promotion_event
        FROM loom.shared FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND memory_type = {type:String} AND startsWith(memory_key, {prefix:String})
          AND tombstoned_at IS NULL
        ORDER BY promoted_at DESC, toString(promotion_event) DESC
        LIMIT {lim:UInt32}
        """
        + (_SEQUENTIAL if strong else ""),
        params={
            "org": org,
            "ns": namespace,
            "lim": limit,
            "type": DEFINITION,
            "prefix": DEFINITION_KEY_PREFIX,
        },
    )


async def shared_values(
    org: str, namespace: str, keys: list[str], *, ch: _CHClient | None = None
) -> dict[str, tuple[str, int]]:
    """The stored `value` (JSON text) and the version of each live shared row under `keys`."""
    if not keys:
        return {}
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT memory_key, value, version FROM loom.shared FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND memory_key IN {keys:Array(String)} AND tombstoned_at IS NULL
        """,
        params={"org": org, "ns": namespace, "keys": keys},
    )
    return {r["memory_key"]: (r["value"], int(r["version"])) for r in rows}
