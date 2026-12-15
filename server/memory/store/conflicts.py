"""Repository for conflict-related reads/writes on loom.memory and
loom.conflict_allowlist.

Conflict semantics: when memory.set writes a row that's
semantically close to an existing row in the same scope, both get
`status='conflicted'` and link to each other via `conflict_with`.
The namespace's admin resolves in the dashboard's Review queue or with
`conflicts.resolve`, as does an agent of a workload trust on its own
namespace; the three decisions are `revise` (target wins), `contract` (target
loses), `allow` (both legit; remember the pair via loom.conflict_allowlist).

This repo carries the SQL for:
  - listing conflicted rows for the operator surface
  - fetching one target row + its conflict_with set
  - writing conflict-resolution state via memory_repo RMT version rows
  - allowlist CRUD (list / exists / insert / soft-delete)
  - the namespace row and allowlist reads memory.set's conflict check makes
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from server.core import pg
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.identity.domain.read_scope import ReadFilters, scope_and, scope_where
from server.memory.domain.capture_review import CAPTURE_SQL
from server.memory.domain.delete_marks import carried_trace
from server.memory.domain.webhook_events import memory_change
from server.memory.store import pg_memory
from server.memory.store.lifecycle import superseded_behind
from server.memory.store.rows import CAPTURE_ORIGIN_SQL, version_over

if TYPE_CHECKING:
    from server.memory.store.rows import MemoryRow


async def list_conflicted(
    org: str,
    namespace: str,
    *,
    scope: ReadFilters,
    before_version: int | None = None,
    limit: int = 100,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Operator-surface listing: every conflicted row in the namespace,
    newest first. `before_version` cursor for pagination.

    Every located row is returned, so the caller's cursor is that of the located page.
    `value` is None for a high row, whose value is not fetched, and for a row whose
    located version the fetch did not return (merged away under a newer version of its
    key, or erased, between the two statements); a stored empty value is `''`."""
    ch = ch or _default_client()
    where = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "status = 'conflicted'",
        "tombstoned_at IS NULL",
    ]
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "limit": int(limit),
    }
    if before_version is not None:
        where.append("version < {bv:UInt64}")
        params["bv"] = before_version
    where.extend(scope_where(scope, params))
    # Locate, then fetch. `status = 'conflicted'` is not in the sort key, so
    # under FINAL a statement that selects `value` reads every value in the
    # namespace to keep the few conflicted rows (31.4 MB for 8 rows of 1,490).
    # The key columns locate the page under FINAL; the values come by
    # (memory_id, version) pairs without FINAL, the bulk-fetch shape, reading
    # only the page's rows' granules.
    located = await ch.query_all(
        f"""
        SELECT memory_id, memory_key, memory_type, version,
               pinned, created_at, conflict_with, sensitivity,
               {CAPTURE_ORIGIN_SQL} AS capture_origin
        FROM loom.memory FINAL
        WHERE {" AND ".join(where)}
        ORDER BY version DESC
        LIMIT {{limit:UInt32}}
        """,
        params=params,
    )
    if not located:
        return []
    if scope.narrowed:
        # A peer outside the scope is not named, not even by its id; that one was left out
        # is said, so a reader does not take the list for the row's whole conflict.
        visible = await ids_in_scope(
            ch, org, namespace, [str(p) for r in located for p in r["conflict_with"]], scope
        )
        located = [
            {
                **r,
                "conflict_with": [p for p in r["conflict_with"] if str(p) in visible],
                "conflict_with_hidden": any(str(p) not in visible for p in r["conflict_with"]),
            }
            for r in located
        ]
    # A high row is listed for review, but its value is read by key only.
    pairs = [
        (str(r["memory_id"]), int(r["version"])) for r in located if r["sensitivity"] != "high"
    ]
    values: list[dict[str, Any]] = []
    if pairs:
        values = await ch.query_all(
            """
            SELECT memory_id, version, value
            FROM loom.memory
            WHERE org = {org:String}
              AND namespace = {ns:String}
              AND (memory_id, version) IN {pairs:Array(Tuple(UUID, UInt64))}
            LIMIT 1 BY memory_id, version
            """,
            params={"org": org, "ns": namespace, "pairs": pairs},
        )
    by_pair = {(str(v["memory_id"]), int(v["version"])): v["value"] for v in values}
    out: list[dict[str, Any]] = []
    for r in located:
        row = dict(r)
        row["value"] = by_pair.get((str(r["memory_id"]), int(r["version"])))
        out.append(row)
    return out


async def ids_in_scope(
    ch: _CHClient, org: str, namespace: str, memory_ids: list[str], scope: ReadFilters
) -> set[str]:
    """The ids among `memory_ids` whose rows lie inside `scope`. A row's `conflict_with`
    has no cap, so the ids are bound a slice at a time; no id, no statement."""
    if not memory_ids:
        return set()
    params: dict[str, Any] = {"org": org, "ns": namespace, "ids": sorted(set(memory_ids))}
    sql = f"""
        SELECT DISTINCT toString(memory_id) AS mid
        FROM loom.memory
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND memory_id IN {{ids:Array(UUID)}}{scope_and(scope, params)}
        """
    return {str(r["mid"]) for r in await query_all_sliced(ch, sql, params, "ids")}


async def count_review(
    org: str,
    namespace: str,
    *,
    scope: ReadFilters,
    visible_to: str | None = None,
    ch: _CHClient | None = None,
) -> tuple[int, int]:
    """The Review queue badge's numbers, live conflicted rows and pending proposals in
    the namespace, from one read under FINAL like the listings so a resolved pair or a
    decided proposal is not counted from a stale version — but without the value column,
    which reads 33 MB per tick on a namespace of large values. `visible_to` leaves out
    the captures another actor wrote, as `proposals._pending` does; None counts them."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace}
    proposed = "status = 'proposed'"
    if visible_to is not None:
        proposed += f" AND (NOT {CAPTURE_SQL} OR actor = {{viewer:String}})"
        params["viewer"] = visible_to
    rows = await ch.query_all(
        f"""
        SELECT countIf(status = 'conflicted') AS conflicted,
               countIf({proposed}) AS proposed
        FROM loom.memory FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND status IN ('conflicted', 'proposed')
          AND tombstoned_at IS NULL{scope_and(scope, params)}
        """,
        params=params,
    )
    row = rows[0] if rows else {}
    return int(row.get("conflicted") or 0), int(row.get("proposed") or 0)


async def count_conflict_backlog(
    org: str,
    namespace: str,
    *,
    scope: ReadFilters,
    ch: _CHClient | None = None,
) -> dict[str, dict[str, int]]:
    """Count conflicted rows by resolver mark and conservative source evidence.

    Counts are rows, not independent pairs: links can be reciprocal and a cluster can
    connect more than two rows. Unknown provenance stays visible as its own bucket.
    Without a current embedding mark, an unresolved memory still needs review. Both sides
    read the conflicted rows' keys alone, so the cost follows the queue, not the namespace.
    """
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace}
    scope_filters = "".join(f" AND {part}" for part in scope_where(scope, params))
    conflicted = f"""
                FROM loom.memory FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND status = 'conflicted' AND tombstoned_at IS NULL
                  {scope_filters}"""
    rows = await ch.query_all(
        f"""
        SELECT judgement, provenance, count() AS n
        FROM (
            SELECT
                multiIf(
                    ifNull(e.matched, 0) = 0, 'pending_judgement',
                    e.conflict_checked_at < toDateTime(2, 'UTC')
                        AND (toUnixTimestamp(e.conflict_checked_at) = 1
                             OR (toUnixTimestamp(e.conflict_checked_at) = 0
                                 AND m.created_at < now() - INTERVAL 60 SECOND)),
                        'pending_judgement',
                    toUnixTimestamp(e.conflict_checked_at) = 2, 'resolver_judged',
                    e.conflict_checked_at > toDateTime(2, 'UTC'), 'pending_judgement',
                    'cosine_only'
                ) AS judgement,
                multiIf(
                    m.capture_origin IN ('claude-code', 'codex'), 'plugin_captured',
                    m.source_class = 'asserted' AND startsWith(m.actor, 'human:'),
                        'caller_written',
                    'unknown'
                ) AS provenance
            FROM (
                SELECT org, namespace, agent, user_id, session_id, memory_key, content_sha256,
                       created_at, source_class, actor, {CAPTURE_ORIGIN_SQL} AS capture_origin
                {conflicted}
            ) AS m
            LEFT JOIN (
                SELECT org, namespace, agent, user_id, session_id, memory_key, content_sha256,
                       argMax(tuple(conflict_checked_at), version).1 AS conflict_checked_at,
                       1 AS matched
                FROM loom.memory_embeddings FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND scope = 'private' AND status IN ('active', 'conflicted')
                  AND tombstoned_at IS NULL
                  AND (agent, user_id, session_id, memory_key) IN (
                      SELECT agent, user_id, session_id, memory_key {conflicted}
                  )
                GROUP BY org, namespace, agent, user_id, session_id, memory_key, content_sha256
            ) AS e
            USING (org, namespace, agent, user_id, session_id, memory_key, content_sha256)
        )
        GROUP BY judgement, provenance
        """,
        params=params,
    )
    result = {
        judgement: {source: 0 for source in ("plugin_captured", "caller_written", "unknown")}
        for judgement in ("pending_judgement", "resolver_judged", "cosine_only")
    }
    for row in rows:
        judgement = str(row.get("judgement") or "")
        provenance = str(row.get("provenance") or "")
        if judgement in result and provenance in result[judgement]:
            result[judgement][provenance] = int(row.get("n") or 0)
    return result


async def conflicted_keys(
    org: str,
    namespace: str,
    *,
    scope: ReadFilters,
    limit: int = 5000,
    ch: _CHClient | None = None,
) -> list[str]:
    """The conflicted memory keys of the namespace: one FINAL read of the key
    columns for the cards' conflict chips. The row listing reads the value
    column too (49.5 MB for 2.3 kB of answer on a namespace of large values)."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace, "limit": int(limit)}
    rows = await ch.query_all(
        f"""
        SELECT memory_key
        FROM loom.memory FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND status = 'conflicted' AND tombstoned_at IS NULL{scope_and(scope, params)}
        ORDER BY version DESC
        LIMIT {{limit:UInt32}}
        """,
        params=params,
    )
    return [str(r["memory_key"]) for r in rows]


@dataclass(frozen=True, slots=True)
class ConflictTarget:
    """A live row's id, the ids it conflicts with, and its status."""

    memory_id: str
    conflict_with: tuple[str, ...]
    status: str

    @classmethod
    def from_row(cls, r: Mapping[str, Any]) -> ConflictTarget:
        return cls(
            memory_id=str(r.get("memory_id") or ""),
            conflict_with=tuple(str(p) for p in (r.get("conflict_with") or [])),
            status=str(r.get("status") or ""),
        )


async def lookup_target(
    org: str,
    namespace: str,
    memory_id: str,
    *,
    ch: _CHClient | None = None,
) -> ConflictTarget | None:
    """Fetch one target row's id + conflict_with set + status, in `namespace` (a
    namespace restored from another's snapshot keeps its memory ids).

    Used by `conflicts.propose_revision`. A resolve reads the authority's head
    instead (`conflicts_ops._sides`): its answer decides a retirement.
    """
    ch = ch or _default_client()
    r = await ch.query_one(
        """
        SELECT memory_id, conflict_with, status
        FROM loom.memory FINAL
        WHERE org = {org:String} AND namespace = {ns:String} AND memory_id = {mid:UUID}
          AND tombstoned_at IS NULL
        LIMIT 1
        """,
        params={"org": org, "ns": namespace, "mid": memory_id},
    )
    return None if r is None else ConflictTarget.from_row(r)


async def settle(
    org: str,
    *,
    namespace: str,
    retire: list[str],
    activate: list[str],
    audit_note: str,
    when: datetime,
    superseded_by: str = "",
    skip: Callable[[MemoryRow], bool] | None = None,
    expected_sha256: dict[str, str] | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]] | None:
    """A resolve's one write to `namespace`: the `retire` rows leave service, with
    `audit_note` appended to source_trace so the resolution-audit trail is queryable, and
    the `activate` rows are set status='active'. With `superseded_by` (a `revise`, which
    names the row that wins) each retired row is superseded behind that row, as the
    conflict resolver retires one; without it (a `contract`) each is tombstoned. Every
    head is read current and judged before a row is written, and the rows go in one
    insert, committed only over the heads read: a head that moves in between answers
    503. `skip(head)` raises to refuse the write, or leaves a head, which leaves them
    all: the write is whole or not made. Any `expected_sha256` guards apply to both
    activation and retirement. The ids are the rows' own, as stored.

    Returns each retired row's identity tuple, memory_key, memory_id and the version that
    retired it, for the handler's webhook events; None when nothing was written."""
    import server.memory.store as memory_repo

    if set(retire) & set(activate):
        raise ValueError("a row is on both sides of the write")

    def keep(row: MemoryRow) -> dict[str, Any]:
        return {"status": "active"}

    if not retire:
        if not activate:
            return None
        written = await memory_repo.write_versions_by_ids(
            org,
            activate,
            keep,
            ch=ch,
            namespace=namespace,
            skip=skip,
            strong=True,
            exact=True,
            whole=True,
            guard_sha256=expected_sha256,
        )
        return [] if written else None

    def _note(row: memory_repo.MemoryRow) -> dict[str, Any]:
        trace = carried_trace(row.source_trace)  # the delete_version marker is not carried
        return {"source_trace": f"{trace} | {audit_note}" if trace else audit_note}

    if superseded_by:
        retiring, keeping = set(retire), set(activate)
        superseded: list[dict[str, Any]] = []

        def _supersede(row: MemoryRow) -> dict[str, Any]:
            mid = str(row.memory_id)
            if mid in keeping:
                return keep(row)
            if mid not in retiring:
                # Asked for under another spelling of its id: a row to keep must not be
                # retired.
                raise ValueError(f"memory {mid} is on neither side of the write")
            version = version_over(row)
            superseded.append(memory_change(row, version))
            return {**superseded_behind(superseded_by, when), **_note(row), "version": version}

        # `write_versions_by_ids` mirrors the status onto memory_embeddings, so the losing
        # side leaves search; the guards refuse the write when a reviewed head moved.
        written = await memory_repo.write_versions_by_ids(
            org,
            [*retire, *activate],
            _supersede,
            ch=ch,
            namespace=namespace,
            skip=skip,
            strong=True,
            exact=True,
            whole=True,
            guard_sha256=expected_sha256,
        )
        return superseded if written else None

    def _unchanged(row: memory_repo.MemoryRow) -> bool:
        expected = (expected_sha256 or {}).get(str(row.memory_id))
        return expected is not None and str(row.content_sha256 or "") != expected

    # The tombstone must reach memory_embeddings too, or the losing side of a
    # conflict keeps surfacing in search.
    tombstoned = await memory_repo.tombstone_cascade_by_ids(
        org,
        retire,
        when=when,
        update=_note,
        skip=(
            (lambda row: _unchanged(row) or skip(row))
            if expected_sha256 is not None and skip is not None
            else _unchanged
            if expected_sha256 is not None
            else skip
        ),
        guard_sha256=expected_sha256,
        ch=ch,
        namespace=namespace,
        strong=True,
        beside={memory_id: keep for memory_id in activate},
        exact=True,
        whole=True,
    )
    return tombstoned or None


async def mark_active_by_ids(
    org: str,
    memory_ids: list[str],
    *,
    namespace: str,
    ch: _CHClient | None = None,
) -> None:
    """Flip status='active' for the listed rows of `namespace`. Empty short-circuits."""
    if not memory_ids:
        return
    import server.memory.store as memory_repo

    await memory_repo.write_versions_by_ids(
        org,
        memory_ids,
        lambda _row: {"status": "active"},
        ch=ch,
        namespace=namespace,
    )


async def allowlist_list(
    org: str,
    namespace: str,
    *,
    limit: int = 100,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Active (non-tombstoned) allowlist entries for one namespace. `bound` says the
    pair holds a content hash: it exempts only the texts it was allowed for. A
    confirmation that two definitions disagree exempts nothing and is not listed."""
    ch = ch or _default_client()
    return await ch.query_all(
        """
        SELECT memory_key_a, memory_key_b, allowed_at, allowed_by, reason,
               (content_sha256_a != '' OR content_sha256_b != '') AS bound
        FROM loom.conflict_allowlist FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND tombstoned_at IS NULL
          AND confirmed_sha256_a = '' AND confirmed_sha256_b = ''
        ORDER BY allowed_at DESC
        LIMIT {lim:UInt32}
        """,
        params={"org": org, "ns": namespace, "lim": int(limit)},
    )


async def allowlist_insert(
    rows: list[dict[str, Any]],
    *,
    ch: _CHClient | None = None,
) -> None:
    """Bulk insert allowlist rows. Caller canonicalizes the (key_a,
    key_b) pair to (min, max). Empty short-circuits."""
    if not rows:
        return
    ch = ch or _default_client()
    await ch.insert(
        "loom.conflict_allowlist",
        rows,
        settings={"async_insert": 0, "wait_for_async_insert": 1},
    )


async def allowlist_pairs(
    org: str,
    namespace: str,
    pairs: list[tuple[str, str]],
    *,
    ch: _CHClient | None = None,
) -> dict[tuple[str, str], tuple[str, str]]:
    """The content hashes each live pair of `pairs` holds, by pair: ('', '') for an
    exception by key. Each pair is in canonical (min, max) order. No pair, no
    statement."""
    if not pairs:
        return {}
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT memory_key_a, memory_key_b, content_sha256_a, content_sha256_b
        FROM loom.conflict_allowlist FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND tombstoned_at IS NULL
          AND (memory_key_a, memory_key_b) IN {pairs:Array(Tuple(String, String))}
        LIMIT {n:UInt32}
        """,
        params={"org": org, "ns": namespace, "pairs": pairs, "n": len(pairs)},
    )
    return {
        (r["memory_key_a"], r["memory_key_b"]): (r["content_sha256_a"], r["content_sha256_b"])
        for r in rows
    }


async def pair_still_held(
    org: str,
    namespace: str,
    key_a: str,
    sha256_a: str,
    key_b: str,
    sha256_b: str,
    *,
    ch: _CHClient | None = None,
) -> bool:
    """Whether one writer identity's live rows under the two keys hold the two texts
    with these stored content hashes. A row stored without a content hash matches no
    text. Under Postgres the heads answer: loom.memory may trail an edit."""
    if pg.enabled():
        return await pg_memory.pair_still_held(org, namespace, key_a, sha256_a, key_b, sha256_b)
    ch = ch or _default_client()
    row = await ch.query_one(
        """
        SELECT 1 FROM loom.memory FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND memory_key IN ({a:String}, {b:String})
          AND tombstoned_at IS NULL AND status IN ('active', 'conflicted')
        GROUP BY agent, user_id, session_id
        HAVING countIf(memory_key = {a:String} AND content_sha256 = {sha_a:String}) > 0
           AND countIf(memory_key = {b:String} AND content_sha256 = {sha_b:String}) > 0
        LIMIT 1
        """,
        params={
            "org": org,
            "ns": namespace,
            "a": key_a,
            "b": key_b,
            "sha_a": sha256_a,
            "sha_b": sha256_b,
        },
    )
    return row is not None


async def allowlist_exists(
    org: str,
    namespace: str,
    key_a: str,
    key_b: str,
    *,
    ch: _CHClient | None = None,
) -> bool:
    """True iff a live allowlist row exists for (key_a, key_b). Caller
    passes canonical (min, max) order; this function trusts that."""
    ch = ch or _default_client()
    row = await ch.query_one(
        """
        SELECT 1 FROM loom.conflict_allowlist FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND memory_key_a = {a:String} AND memory_key_b = {b:String}
          AND tombstoned_at IS NULL
        LIMIT 1
        """,
        params={"org": org, "ns": namespace, "a": key_a, "b": key_b},
    )
    return row is not None


async def allowlist_remove(
    org: str,
    namespace: str,
    key_a: str,
    key_b: str,
    audit_note: str,
    when: datetime,
    *,
    ch: _CHClient | None = None,
) -> None:
    """Soft-delete: set tombstoned_at + append audit_note. Caller
    passes canonical (min, max) pair."""
    ch = ch or _default_client()
    await ch.execute(
        """
        ALTER TABLE loom.conflict_allowlist
        UPDATE tombstoned_at = {ts:DateTime},
               reason = concat(reason, ' | ', {note:String})
        WHERE org = {org:String} AND namespace = {ns:String}
          AND memory_key_a = {a:String} AND memory_key_b = {b:String}
        SETTINGS mutations_sync=2
        """,
        params={
            "org": org,
            "ns": namespace,
            "a": key_a,
            "b": key_b,
            "ts": when,
            "note": audit_note,
        },
    )


async def namespace_write_row(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> dict[str, Any]:
    """The namespace row's three write-time conflict columns ({} when the
    namespace has no row)."""
    ch = ch or _default_client()
    row = await ch.query_one(
        "SELECT conflict_threshold, duplicate_threshold, default_conflict_policy, "
        "captured_conflict_policy, captured_conflict_confidence "
        "FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} LIMIT 1",
        params={"org": org, "ns": namespace},
    )
    return dict(row or {})


async def allowlisted_peers(
    org: str, namespace: str, memory_key: str, *, ch: _CHClient | None = None
) -> dict[str, tuple[str, str]]:
    """The keys a live allowlist pair joins to `memory_key`, each with the content
    hashes the pair holds: the one kept for `memory_key`, then the one kept for the
    peer. Both are '' on an exception by key. A confirmation that two definitions
    disagree exempts no write and is not read."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT memory_key_a, memory_key_b, content_sha256_a, content_sha256_b
        FROM loom.conflict_allowlist FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND tombstoned_at IS NULL
          AND confirmed_sha256_a = '' AND confirmed_sha256_b = ''
          AND (memory_key_a = {k:String} OR memory_key_b = {k:String})
        """,
        params={"org": org, "ns": namespace, "k": memory_key},
    )
    peers: dict[str, tuple[str, str]] = {}
    for r in rows:
        a, b = str(r["content_sha256_a"]), str(r["content_sha256_b"])
        if r["memory_key_a"] == memory_key:
            peers[r["memory_key_b"]] = (a, b)
        else:
            peers[r["memory_key_a"]] = (b, a)
    return peers
