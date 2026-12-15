"""Worker scans over the memory tables: expired rows for the expiry sweep,
the embedding queue — stubs to embed and memories with no embedding row —
and the live entity_vectors rows a dead key's re-emit tombstones.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from typing import Any, NamedTuple

from server.core import org_registry, pg
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.memory.domain.memory_types import NON_SEARCHABLE_TYPES
from server.memory.domain.repair_walk import Key, KeySlice, key_of
from server.memory.store.key_slices import slice_where
from server.memory.store.rows import (
    IDENTITY_COLUMNS,
    MemoryRow,
    _hydrate,
    identity_key,
    next_version,
)
from server.memory.store.sql import (
    _INDEX_SET_MAX_KEYS,
    _MEMORY_FINAL_PROJECTION,
    _SEQUENTIAL,
    attested_sql,
)

_NOT_TTL_MANAGED = (
    " AND (org, namespace) NOT IN"
    " (SELECT org, namespace FROM loom.namespaces FINAL WHERE retention_days > 0)"
)

# A lock in force that refuses the row's post-action (memory_lock.REFUSES:
# read_only refuses every action, no_delete the tombstone — the action for
# an empty or unknown `on_expire`) keeps the row out of the batch. Filtered
# BEFORE the LIMIT: the sweep skips such a row, so a batch of them would be
# read again every pass and starve every other tenant's expiries.
_NOT_LOCKED_AGAINST_EXPIRY = (
    " AND NOT (lock_mode != '' AND (lock_until IS NULL OR lock_until > now())"
    " AND (lock_mode = 'read_only'"
    " OR (lock_mode = 'no_delete' AND on_expire NOT IN ('demote', 'anonymize'))))"
)

# loom.memory's sort key: what FINAL collapses on, and what a keyed read names
# so the primary index prunes it.
_MEMORY_KEY = ", ".join(IDENTITY_COLUMNS)


async def find_expired_candidates(
    *,
    batch_size: int = 500,
    org_filter: str | None = None,
    namespace_filter: str | None = None,
    refused: Sequence[str],
    ch: _CHClient | None = None,
) -> list[MemoryRow]:
    """Live rows whose `expires_at` has passed, oldest expiry first — the
    expiry sweep's input — outside the namespaces whose table TTL deletes
    them. An expiry is only ever the writer's
    own (`ttl_seconds` / `expires_at`, a type's or a namespace's configured
    window): loom sets none by default. Full projection so the sweep can
    write a version row without a second read. The read filter already
    hides these rows from get/search; the sweep gives them their post-action.
    The `refused` orgs' rows (`org_registry.work_refused`) wait, taking no slot.
    """
    ch = ch or _default_client()
    # Under the ClickHouse authority a namespace with `retention_days` is deleted by its
    # own table TTL (`storage.retention_overrides`, keyed on
    # coalesce(expires_at, created_at + N)); a version row the sweep writes
    # there is already past that TTL and the next merge drops it, so the live
    # row stays and every pass rewrites it. Those rows are the TTL's. Under the
    # Postgres authority loom.memory has no retention TTL: every row is the sweep's.
    extra = ("" if pg.enabled() else _NOT_TTL_MANAGED) + _NOT_LOCKED_AGAINST_EXPIRY
    params: dict[str, Any] = {"lim": int(batch_size)}
    if org_filter:
        extra += " AND org = {org_filter:String}"
        params["org_filter"] = org_filter
    if namespace_filter:
        extra += " AND namespace = {ns_filter:String}"
        params["ns_filter"] = namespace_filter
    extra += org_registry.ch_refused_sql("org", refused, params)
    due = f"""tombstoned_at IS NULL
          AND expires_at IS NOT NULL
          AND expires_at <= now(){extra}"""
    # Ask whether anything has expired before any read under FINAL. The probe
    # is narrow and not FINAL: a live version that qualifies is a physical
    # row, so an empty probe means an empty sweep; a superseded version that
    # still qualifies only costs the reads that follow.
    probe = await ch.query_all(
        f"""
        SELECT 1
        FROM loom.memory
        WHERE {due}
        LIMIT 1
        """,
        params={k: v for k, v in params.items() if k != "lim"},
    )
    if not probe:
        return []
    # The batch is read by key. Under FINAL the WHERE applies after the merge,
    # and ClickHouse reads the projection's other columns for the kept rows
    # alone only by lazy materialization, which it skips while the table
    # carries a patch part (a retention restamp writes one on loom.memory): a
    # statement that filters the projection then reads every stored value of
    # the table for one batch. This one names the batch's keys first, each
    # level restricted by the full sort key of the one inside it, so the
    # primary index prunes a FINAL read to the granules of its keys:
    #   holders  no FINAL, the probe's columns over the table: the keys that
    #            hold a qualifying physical row. Every due head is one (see
    #            the probe), and so is a version a pass superseded that waits
    #            for its merge.
    #   heads    FINAL, narrow columns: of the holders' heads the ones still
    #            due, oldest expiry first, at most the batch. A superseded
    #            version is dropped here, before the LIMIT, so however many
    #            wait for a merge they take no slot from a due row. Past
    #            _INDEX_SET_MAX_KEYS holders (the batch, when that is larger)
    #            this read is not pruned: it takes the narrow columns of the
    #            table.
    #   rows     FINAL over the batch's keys: the projection.
    rows = await ch.query_all(
        _MEMORY_FINAL_PROJECTION
        + f"""
        WHERE ({_MEMORY_KEY}) IN (
            SELECT {_MEMORY_KEY}
            FROM loom.memory FINAL
            WHERE ({_MEMORY_KEY}) IN (
                SELECT {_MEMORY_KEY}
                FROM loom.memory
                WHERE {due}
            )
              AND {due}
            ORDER BY expires_at ASC
            LIMIT {{lim:UInt32}}
        )
          AND {due}
        ORDER BY expires_at ASC
        LIMIT {{lim:UInt32}}
        {_SEQUENTIAL}
        """,
        params=params,
        # The batch's own keys always prune the read of its rows.
        settings={
            "use_index_for_in_with_subqueries_max_values": max(int(batch_size), _INDEX_SET_MAX_KEYS)
        },
    )
    return [_hydrate(r) for r in rows]


async def find_embedding_stubs(
    *,
    batch_size: int,
    max_attempts: int,
    org_filter: str | None = None,
    namespace_filter: str | None = None,
    exclude_orgs: Collection[str],
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """memory_embeddings rows with embedding_dim=0 (stubs) that haven't
    been poisoned. Used by the embedding_worker. `exclude_orgs` (orgs whose
    model calls are switched off, and those `org_registry.work_refused` lists)
    leaves their stubs where they are. Held stubs
    wait until `embed_retry_at` before taking a slot.

    `version` rides along so the worker can write its replacement at
    stub_version + 1: newer than the stub it read, older than any row a
    later memory.set wrote in the meantime (fence, see _carry_signals)."""
    from server.core.ch_params import chunks

    ch = ch or _default_client()
    extra_where = ""
    params: dict[str, Any] = {"lim": int(batch_size), "ma": int(max_attempts)}
    if org_filter is not None:
        extra_where += " AND org = {org_filter:String}"
        params["org_filter"] = org_filter
    if namespace_filter is not None:
        extra_where += " AND namespace = {ns_filter:String}"
        params["ns_filter"] = namespace_filter
    extra_where += org_registry.ch_refused_sql("org", sorted(exclude_orgs), params, "exclude_orgs")
    # Two phases. Under FINAL the WHERE is applied after the merge, so a
    # single query would read every selected column of every row (3.1 GB and
    # 488k rows per pass) to find an empty queue. Phase 1 has no FINAL: its
    # PREWHERE on the UInt16 `embedding_dim` skips every granule without a
    # stub through the column's minmax index (migration 173) and yields
    # candidate KEYS (some may be stale pre-merge versions, which is fine:
    # they only narrow phase 2). Phase 2 is the FINAL read, restricted by the
    # full sort key of the candidates so the primary index prunes to their
    # granules.
    # Newest stub version first: stale versions of since-embedded stubs and
    # old versions of poisoned ones are old, so they cannot fill the window
    # ahead of a fresh stub while they wait for a merge (such keys can
    # outnumber the window).
    candidates = await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id,
               scope, embedding_model, memory_key
        FROM loom.memory_embeddings
        PREWHERE embedding_dim = 0
        WHERE tombstoned_at IS NULL
          AND embed_failed_at IS NULL
          AND embed_attempts < {{ma:UInt16}}
          {extra_where}
        GROUP BY org, namespace, agent, user_id, session_id,
                 scope, embedding_model, memory_key
        HAVING argMax(embed_retry_at IS NULL OR embed_retry_at <= now64(3), version) = 1
        ORDER BY max(version) DESC
        LIMIT {{cand_lim:UInt32}}
        """,
        params={**params, "cand_lim": int(batch_size) * 4},
    )
    if not candidates:
        return []
    # The candidate keys go to the next reads in parameters that each fit one form
    # field (server/core/ch_params.py): a few hundred cell-shaped keys exceed it.
    confirmed: list[dict[str, Any]] = []
    for part in chunks([_stub_key(r) for r in candidates]):
        confirmed.extend(await _confirmed_stubs(ch, part, params, extra_where))
    if not confirmed:
        return []
    parts = list(chunks([_stub_key(r) for r in confirmed]))
    rows: list[dict[str, Any]] = []
    for part in parts:
        rows.extend(await _stub_rows(ch, part, params, extra_where))
    if len(parts) > 1:
        _oldest_first(rows)
    return rows[: int(batch_size)]


def _oldest_first(rows: list[dict[str, Any]]) -> None:
    """Sort the rows of several sliced reads by `created_at`, oldest first, as each
    slice's statement ordered its own."""
    rows.sort(key=lambda r: (r.get("created_at") is None, r.get("created_at") or 0))


def _stub_key(r: dict[str, Any]) -> tuple[str, ...]:
    return (
        str(r["org"]),
        str(r["namespace"]),
        str(r["agent"]),
        str(r["user_id"]),
        str(r["session_id"]),
        str(r["scope"]),
        str(r["embedding_model"]),
        str(r["memory_key"]),
    )


async def _confirmed_stubs(
    ch: _CHClient, keys: list[tuple[str, ...]], params: dict[str, Any], extra_where: str
) -> list[dict[str, Any]]:
    """Phase 1b. A stub row that was later embedded keeps its stub VERSION in the
    table until a merge collapses it, so phase 1 keeps returning it, and the FINAL
    read would read every column of every granule those keys touch, the two vectors
    included (1.17 GB a tick for a few hundred stale stubs), to return nothing. Each
    candidate is confirmed on its newest version first: a keyed GROUP BY without
    FINAL reads the narrow columns of the same granules only."""
    rows: list[dict[str, Any]] = await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id, scope,
               embedding_model, memory_key
        FROM loom.memory_embeddings
        WHERE (org, namespace, agent, user_id, session_id, scope,
               embedding_model, memory_key)
              IN {{keys:Array(Tuple(String, String, String, String,
                                    String, String, String, String))}}
          {extra_where}
        GROUP BY org, namespace, agent, user_id, session_id, scope,
                 embedding_model, memory_key
        HAVING argMax(embedding_dim, version) = 0
           -- argMax skips NULLs: test IS NULL inside it, or an older tombstoned
           -- row (a high write's fence) hides the newer live stub above it
           AND argMax(tombstoned_at IS NULL, version) = 1
           AND argMax(embed_failed_at IS NULL, version) = 1
           AND argMax(embed_attempts, version) < {{ma:UInt16}}
           AND argMax(embed_retry_at IS NULL OR embed_retry_at <= now64(3), version) = 1
        """,
        params={**params, "keys": keys},
    )
    return rows


async def _stub_rows(
    ch: _CHClient,
    keys: list[tuple[str, ...]],
    params: dict[str, Any],
    extra_where: str,
) -> list[dict[str, Any]]:
    """Read confirmed stubs oldest first, rechecking their retry time under FINAL."""
    rows: list[dict[str, Any]] = await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id, memory_key,
               memory_type, scope, content_excerpt, embedding_model, created_at,
               embed_attempts, run_id, entities, tags, files, concepts,
               valid_at, valid_to, invalid_at, expires_at,
               temporal_anchor, temporal_confidence,
               reinforcement_count, last_reinforced_at,
               mentioned_at, source_resource_id, status, confidence,
               memory_key_embedding, memory_key_embedding_dim,
               source_class, verified, conflict_checked_at, content_sha256,
               version
        FROM loom.memory_embeddings FINAL
        WHERE (org, namespace, agent, user_id, session_id, scope,
               embedding_model, memory_key)
              IN {{keys:Array(Tuple(String, String, String, String,
                                    String, String, String, String))}}
          AND embedding_dim = 0
          AND tombstoned_at IS NULL
          AND embed_failed_at IS NULL
          AND embed_attempts < {{ma:UInt16}}
          AND (embed_retry_at IS NULL OR embed_retry_at <= now64(3))
          {extra_where}
        ORDER BY created_at ASC
        LIMIT {{lim:UInt32}}
        """,
        params={**params, "keys": keys},
    )
    return rows


# The loom.memory columns an embedding row mirrors, named as loom.memory_embeddings names
# them, for `build_embedding_row(**row)`: only columns that exist on loom.memory
# (`build_embedding_row` supplies `scope`'s default). `status`, `invalid_at` and `verified`
# are carried: a default here would revive a superseded fact, or drop a current attestation,
# for every reader of the embedding row. `verified` is the attestation's current state
# (trust.verification_state human/process), as memory.verify mirrors it. `content_excerpt`
# is the whole stored value; a caller trims it. Each column's expression over the memory row
# `m` (a reconcile's bulk stubs read it too).
EMBEDDING_MIRROR: dict[str, str] = {
    **{c: f"m.{c}" for c in (*IDENTITY_COLUMNS, "memory_type")},
    "content_excerpt": "m.value",
    **{
        c: f"m.{c}"
        for c in (
            "run_id",
            "entities",
            "tags",
            "files",
            "concepts",
            "valid_at",
            "valid_to",
            "expires_at",
            "temporal_anchor",
            "temporal_confidence",
            "reinforcement_count",
            "last_reinforced_at",
            "mentioned_at",
            "source_resource_id",
            "status",
            "confidence",
            "source_class",
            "invalid_at",
        )
    },
    "verified": f"toUInt8({attested_sql('m.')})",
    "content_sha256": "m.content_sha256",
    "created_at": "m.created_at",
}
_EMBEDDING_MIRROR_COLUMNS = ", ".join(
    expr if expr == f"m.{c}" else f"{expr} AS {c}" for c, expr in EMBEDDING_MIRROR.items()
)


class ReindexPosition(NamedTuple):
    """Where a memory.reindex page ended, in its order: created_at (epoch seconds), then
    the identity tuple."""

    at: int
    agent: str
    user: str
    session: str
    key: str

    @classmethod
    def of(cls, row: dict[str, Any]) -> ReindexPosition:
        """The position of a row `find_memories_to_reindex` returned."""
        return cls(
            int(row["created_at_s"]),
            str(row["agent"]),
            str(row["user_id"]),
            str(row["session_id"]),
            str(row["memory_key"]),
        )


async def find_memories_to_reindex(
    org: str,
    namespace: str,
    *,
    embedding_model: str,
    force: bool,
    limit: int,
    after: ReindexPosition | None = None,
    ch: _CHClient | None = None,
) -> tuple[list[dict[str, Any]], ReindexPosition | None]:
    """memory.reindex's input: the namespace's live memories, newest first, below
    `after`, as embedding-mirror rows (`_EMBEDDING_MIRROR_COLUMNS`) with the epoch
    seconds of their position (`created_at_s`, `ReindexPosition.of`), and the position
    of the last one when the page is full (None once the oldest was read). Without
    `force`, only memories (by the whole identity: one key is often written per user)
    with no vector under `embedding_model`: no live embedding row of the model (the
    model is part of the embeddings sort key, so an old-model row coexists with the new
    one), or only a stub, waiting or marked failed. The rows memory.set never embeds
    are never returned: a 'high'-sensitivity row stays out of every search leg by having
    no embedding row, and episodic/profile rows are unsearchable. One statement reads the
    page whole: under `ORDER BY ... LIMIT` ClickHouse reads `m.value` only for the rows the
    limit keeps (lazy materialization, on by default for limits up to 10,000), `FINAL` too."""
    ch = ch or _default_client()
    missing_only = (
        ""
        if force
        else """
          AND (m.agent, m.user_id, m.session_id, m.memory_key) NOT IN (
              SELECT agent, user_id, session_id, memory_key FROM loom.memory_embeddings FINAL
              WHERE org = {org:String} AND namespace = {ns:String}
                AND embedding_model = {model:String}
                AND tombstoned_at IS NULL
                AND embedding_dim > 0
          )"""
    )
    below = (
        ""
        if after is None
        else """
          AND (toUnixTimestamp(m.created_at), m.agent, m.user_id, m.session_id, m.memory_key)
              < ({at:Int64}, {agent:String}, {user:String}, {session:String}, {key:String})"""
    )
    rows = await ch.query_all(
        f"""
        SELECT {_EMBEDDING_MIRROR_COLUMNS}, m.version AS version,
               toUnixTimestamp(m.created_at) AS created_at_s
        FROM loom.memory AS m FINAL
        WHERE m.org = {{org:String}} AND m.namespace = {{ns:String}}
          AND m.tombstoned_at IS NULL
          AND m.sensitivity != 'high'
          AND m.memory_type NOT IN {{unsearchable:Array(String)}}{missing_only}{below}
        ORDER BY m.created_at DESC, m.agent DESC, m.user_id DESC, m.session_id DESC,
                 m.memory_key DESC
        LIMIT {{lim:UInt32}}
        """,
        params={
            "org": org,
            "ns": namespace,
            "model": embedding_model,
            "lim": int(limit),
            "unsearchable": sorted(NON_SEARCHABLE_TYPES),
            **(after._asdict() if after else {}),
        },
    )
    if not rows:
        return [], None
    position = ReindexPosition.of(rows[-1]) if len(rows) >= limit else None
    # Each row is written one above the newest of its memory row and its key's rows of
    # this model (an embedding-only re-emit or a stub tombstone can sit above the
    # memory row), not at a version drawn after the embed call: a 'high' write that
    # lands meanwhile fences above it. Keyed reads, a form field of keys each. They can
    # also see a high write's fence landing after the row read; the reindex re-reads
    # the heads after its insert for that (`memory.reindex`).
    keys: list[tuple[str, str, str, str]] = [
        (str(r["agent"]), str(r["user_id"]), str(r["session_id"]), str(r["memory_key"]))
        for r in rows
    ]
    newest = await query_all_sliced(
        ch,
        """
        SELECT agent, user_id, session_id, memory_key, max(version) AS ev
        FROM loom.memory_embeddings
        WHERE org = {org:String} AND namespace = {ns:String}
          AND embedding_model = {model:String}
          AND (agent, user_id, session_id, memory_key)
              IN {keys:Array(Tuple(String, String, String, String))}
        GROUP BY agent, user_id, session_id, memory_key
        """,
        {"org": org, "ns": namespace, "model": embedding_model, "keys": keys},
        "keys",
    )
    ev = {
        (str(n["agent"]), str(n["user_id"]), str(n["session_id"]), str(n["memory_key"])): int(
            n["ev"]
        )
        for n in newest
    }
    return [
        {
            **r,
            "memory_version": int(r["version"]),  # the head it read; the caller re-checks it
            "version": max(int(r["version"]), ev.get(k, 0)) + 1,
        }
        for r, k in zip(rows, keys, strict=True)
    ], position


def in_flight_cutoff(version: int) -> int:
    """The version below which a repair scan drawn at `version` judges a row:
    `orphan_vector_reconcile_grace_seconds` below it, in the version's nanoseconds. The
    orphan scan judges a row at the bound too; the drift scan does not. A write stores
    its memory rows and then their embedding rows, so a younger row may have its other
    insert in flight: it is neither an orphan nor drift yet."""
    from server.settings import settings

    grace = max(0, int(settings.orphan_vector_reconcile_grace_seconds))
    return max(0, int(version) - grace * 1_000_000_000)


# The left side of both orphan scans past the join: a live head that is embedded, older
# than the grace. A 'high' row has no embedding row BY DESIGN; without its filter the
# reconcile would re-embed one right after the sensitivity sweep tombstoned its vector, and
# the stub alone would already be a live embedding row. Episodic and profile rows are never
# embedded (is_embedded()): a missing embedding row is their normal state. Under FINAL the
# version is the head's: a key whose head is younger than the grace is left alone, whatever
# the age of its older versions.
_ORPHAN_HEAD_WHERE = """m.tombstoned_at IS NULL
          AND m.sensitivity != 'high'
          AND m.memory_type NOT IN {unsearchable:Array(String)}
          AND m.version <= {cutoff:UInt64}"""

_ORPHAN_JOIN_ON = """m.org        = e.org
        AND m.namespace  = e.namespace
        AND m.agent      = e.agent
        AND m.user_id    = e.user_id
        AND m.session_id = e.session_id
        AND m.memory_key = e.memory_key"""


def _orphan_params(batch_size: int) -> dict[str, Any]:
    return {
        "lim": int(batch_size),
        "cutoff": in_flight_cutoff(next_version()),
        "unsearchable": sorted(NON_SEARCHABLE_TYPES),
    }


async def find_memories_without_embedding_rows(
    *,
    batch_size: int,
    embedding_model: str,
    since_seconds: int,
    org_filter: str | None = None,
    namespace_filter: str | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Live memories created in the last `since_seconds` whose key holds no live
    `memory_embeddings` row of their text: unfindable by search, or found by another
    text's vector. The worker runs it on every pass; `find_orphans_in_slice` walks the
    older memories. The recent-namespace set is read without FINAL: a version row of any
    age names the namespace, and a superset there only widens the pruned side.

    It returns a memory whose key holds no live embedding row, and one whose live rows in
    the served slot (scope `private`, under `embedding_model`) none carry the head's
    content hash: search serves that key by the vector and excerpt of another text.

    Only a head written more than the grace ago is an orphan (`in_flight_cutoff`): a
    write between its memory insert and its embedding insert reads the same as one that
    lost the second, and a stub for it would land at the version of the vector the
    writer is about to store, with a fill above it that carries no conflict mark. The
    predicate is on the head's version, the writer's clock, in both reads; a rewrite of a
    key carries `created_at` forward. A delivery of the Postgres authority publishes a
    revision at any age: a head whose search document one still owes is no orphan either
    (`_not_owed_a_document`).

    Distinct from `find_embedding_stubs`, which returns rows with
    `embedding_dim = 0`: those are queued and the worker drains them. These have no
    row to queue, so nothing would ever pick them up: stored, permanently
    unsearchable, while the embed backlog reads 0.

    The repair, not the path: a writer that stores a memory without its vector queues
    the stub itself (`queue_for_embedding`), and a write that failed between its memory
    insert and its stub is found here. The worker turns these into ordinary stubs
    (`queue_heads_for_embedding`) and the existing embed loop does the rest.
    """
    ch = ch or _default_client()
    extra_where = ""
    params = _orphan_params(batch_size)
    if org_filter is not None:
        extra_where += " AND m.org = {org_filter:String}"
        params["org_filter"] = org_filter
    if namespace_filter is not None:
        extra_where += " AND m.namespace = {ns_filter:String}"
        params["ns_filter"] = namespace_filter
    # Two reads. Under FINAL every selected column of every row is read, so phase 1 joins
    # the sort keys only and phase 2 reads the full rows of the few keys that came back,
    # pruned by the primary index. `length(value) > 0` moves to phase 2: it would have
    # forced the value column into phase 1. The left side is the memories of the window
    # and the right side only the embedding keys of the namespaces they live in: the
    # primary index prunes the rest (2.5 MB for a ten-minute window).
    #
    # The right side is the served slot alone, each row with the hash of the text it
    # mirrors, and the join compares that hash with the head's (loom.memory pads its own
    # with zero bytes): a key whose served slot holds another text's row, or none beside
    # a row of another scope or model, comes back with the orphans. The hash columns are
    # read for every row of the recent namespaces: 21 MB against 8 MB for one namespace
    # of 100,000 memories and as many vectors.
    orphan_keys = await ch.query_all(
        f"""
        WITH recent AS (
            SELECT DISTINCT org, namespace
            FROM loom.memory
            WHERE created_at > now() - toIntervalSecond({{since_s:UInt32}})
              AND tombstoned_at IS NULL
        )
        SELECT m.org, m.namespace, m.agent, m.user_id, m.session_id, m.memory_key
        FROM loom.memory AS m FINAL
        LEFT ANTI JOIN (
            SELECT org, namespace, agent, user_id, session_id, memory_key, content_sha256
            FROM loom.memory_embeddings FINAL
            WHERE tombstoned_at IS NULL AND (org, namespace) IN recent
              AND scope = 'private' AND embedding_model = {{model:String}}
        ) AS e
        ON  {_ORPHAN_JOIN_ON}
        AND toStringCutToZero(m.content_sha256) = e.content_sha256
        WHERE {_ORPHAN_HEAD_WHERE}
          AND (m.org, m.namespace) IN recent
          AND m.created_at > now() - toIntervalSecond({{since_s:UInt32}})
          {extra_where}
        ORDER BY m.created_at ASC
        LIMIT {{cand_lim:UInt32}}
        """,
        params={
            **params,
            "since_s": int(since_seconds),
            "model": embedding_model,
            "cand_lim": int(batch_size) * 2,
        },
    )
    # The window belongs to phase 1 only: `recent` is a CTE of that statement, and
    # phase 2 addresses exact keys.
    return await _orphan_heads(ch, orphan_keys, params, extra_where)


class SliceOrphans(NamedTuple):
    """The heads an orphan scan of one slice returned, and the key it stopped at when it
    found more than one batch of orphans (None when it read the slice to its end)."""

    heads: list[dict[str, Any]]
    stopped_at: Key | None


async def find_orphans_in_slice(
    *,
    batch_size: int,
    key_slice: KeySlice,
    namespace_filter: str | None = None,
    ch: _CHClient | None = None,
) -> SliceOrphans:
    """Live memories of `key_slice` whose key holds no live `memory_embeddings` row, at
    most `batch_size` of them, the first in key order: one step of the embedding worker's
    walk over the memories its window does not cover. The join is on the identity
    alone, so a vector of other text under an older memory stays until the key is written
    again or `memory.reindex` replaces it. The grace, the owed documents and phase 2 are
    those of `find_memories_without_embedding_rows`.

    Both sides name the slice's org and its key range, so the primary index prunes them
    to the slice: the embedding side to the slice's keys under each scope and model."""
    ch = ch or _default_client()
    params = _orphan_params(batch_size)
    left = slice_where(key_slice, params, alias="m.")
    right = slice_where(key_slice, params)
    extra_where = ""
    if namespace_filter is not None:
        extra_where = " AND m.namespace = {ns_filter:String}"
        params["ns_filter"] = namespace_filter
    orphan_keys = await ch.query_all(
        f"""
        SELECT m.org, m.namespace, m.agent, m.user_id, m.session_id, m.memory_key
        FROM loom.memory AS m FINAL
        LEFT ANTI JOIN (
            SELECT org, namespace, agent, user_id, session_id, memory_key
            FROM loom.memory_embeddings FINAL
            WHERE tombstoned_at IS NULL{right}
        ) AS e
        ON  {_ORPHAN_JOIN_ON}
        WHERE {_ORPHAN_HEAD_WHERE}{left}{extra_where}
        ORDER BY m.namespace, m.agent, m.user_id, m.session_id, m.memory_key
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    # A full batch may leave orphans further on in the slice: the next step starts
    # after the last key read.
    stopped_at = key_of(orphan_keys[-1]) if len(orphan_keys) >= int(batch_size) else None
    heads = await _orphan_heads(ch, orphan_keys, params, extra_where)
    return SliceOrphans(heads, stopped_at)


async def _orphan_heads(
    ch: _CHClient, orphan_keys: list[dict[str, Any]], params: dict[str, Any], extra_where: str
) -> list[dict[str, Any]]:
    """Phase 2 of an orphan scan: the full head rows of the keys phase 1 found, oldest
    first, less those a delivery still owes a document. The memory row's version rides
    along as the stub's: a 'high' write that lands after this read fences above it, so the
    stub (and its fill at + 1) stays hidden. The cutoff again: a key rewritten since phase
    1 has a head in flight."""
    if not orphan_keys:
        return []
    keys = [
        (
            str(r["org"]),
            str(r["namespace"]),
            str(r["agent"]),
            str(r["user_id"]),
            str(r["session_id"]),
            str(r["memory_key"]),
        )
        for r in orphan_keys
    ]
    used = ("lim", "cutoff", "org_filter", "ns_filter")
    heads = await query_all_sliced(
        ch,
        f"""
        SELECT {_EMBEDDING_MIRROR_COLUMNS}, m.version AS version
        FROM loom.memory AS m FINAL
        WHERE (m.org, m.namespace, m.agent, m.user_id, m.session_id, m.memory_key)
              IN {{keys:Array(Tuple(String, String, String, String, String, String))}}
          AND m.tombstoned_at IS NULL
          AND m.sensitivity != 'high'
          AND length(m.value) > 0
          AND m.version <= {{cutoff:UInt64}}
          {extra_where}
        ORDER BY m.created_at ASC
        LIMIT {{lim:UInt32}}
        """,
        {**{k: v for k, v in params.items() if k in used}, "keys": keys},
        "keys",
    )
    # A form field of keys at a time, each its own oldest: the oldest of them all.
    _oldest_first(heads)
    return await _not_owed_a_document(heads[: params["lim"]])


async def _not_owed_a_document(heads: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The orphan scan's heads less those a delivery of the Postgres authority still owes
    a search document (`pg_memory.keys_owed_document`); all of them on the ClickHouse
    authority. A delivery stores a revision's memory row, embeds its text, then stores
    its document, however long ago the revision's version was drawn: the grace does not
    cover it, and a stub between the two inserts is filled above that document, without
    the conflict mark it carries. Read after the scan: a document stored since is found
    by the queue's own keyed read (`queue_heads_for_embedding`)."""
    from server.memory.store import pg_memory

    if not heads or not pg.enabled():
        return heads
    owed = await pg_memory.keys_owed_document([identity_key(h) for h in heads])
    return [h for h in heads if identity_key(h) not in owed]


async def memory_mirror_rows_for_keys(
    keys: list[tuple[str, str, str, str, str, str]],
    *,
    ch: _CHClient | None = None,
    sequential: bool = False,
) -> list[dict[str, Any]]:
    """The live, embeddable memory rows of the given identity keys as embedding-mirror
    rows (`_EMBEDDING_MIRROR_COLUMNS` plus `version`): what a stub for the embed worker
    is built from, a form field of keys a statement."""
    ch = ch or _default_client()
    return await query_all_sliced(
        ch,
        f"""
        SELECT {_EMBEDDING_MIRROR_COLUMNS}, m.version AS version
        FROM loom.memory AS m FINAL
        WHERE (m.org, m.namespace, m.agent, m.user_id, m.session_id, m.memory_key)
              IN {{keys:Array(Tuple(String, String, String, String, String, String))}}
          AND m.tombstoned_at IS NULL
          AND m.sensitivity != 'high'
          AND m.memory_type NOT IN {{unsearchable:Array(String)}}
          AND length(m.value) > 0
        {_SEQUENTIAL if sequential else ""}
        """,
        {"keys": [tuple(k) for k in keys], "unsearchable": sorted(NON_SEARCHABLE_TYPES)},
        "keys",
    )


def entity_vectors_live_sql() -> str:
    """Live entity_vectors rows for a batch of dead keys in one namespace.
    `FINAL` so an already re-emitted tombstone is not selected again; every
    column, because the re-emit must carry the sort key and the vector."""
    return """
        SELECT * FROM loom.entity_vectors FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND memory_key IN {keys:Array(String)}
          AND tombstoned_at IS NULL
    """
