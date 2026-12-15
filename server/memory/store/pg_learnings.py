"""The learnings queue under the Postgres authority, which keeps it in Postgres alone:
`loom.learning_candidates`, one row per candidate at its latest version, and
`loom.learning_supporters`, one row per (candidate, user, session) that backed an
assistant rule (schemas/pg_migrations/050_learnings.sql).

Every write is one transaction that holds the org's definition lock shared (`writing`):
writers never wait for each other, only for one batch of the erasure step
`pg_learnings.delete`, which holds it alone. A partial index's kinds are spelled as
literals in the statements that read it, so a generic plan matches it.

An assistant rule's support is kept on its candidate (`support_*`). The filing that
creates the candidate sets the counters from all its supporter rows, a new supporter row
adds itself, and a user's erasure subtracts the rows it deletes, so the counters equal
the aggregate of the candidate's supporter rows and no read aggregates them."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

import asyncpg

from server.core import pg
from server.core.datetimes import as_aware_utc, naive_utc_now, to_naive_utc
from server.core.errors import OverloadedError, ValidationError
from server.memory.domain.assistant_rules import SOURCE_KIND as ASSISTANT_RULE_KIND
from server.memory.domain.definitions import CURATOR_DRAFT_KIND, PRIVATE_CANDIDATE_KINDS

# The private kinds as the partial index `learning_candidates_private` spells them.
PRIVATE_KINDS_SQL = ", ".join(f"'{k}'" for k in PRIVATE_CANDIDATE_KINDS)

# A candidate's columns a writer sets, with the value a row that leaves one out stores.
# `copied_at` and the support counters are not among them: only the boot's copy sets the
# first, and the filing and the erasure keep the others.
_COLUMN_DEFAULTS: dict[str, Any] = {
    "org": None,
    "namespace": None,
    "candidate_id": None,
    "memory_key": None,
    "memory_type": None,
    "proposed_value": None,
    "supporter_count": 0,
    "confidence_avg": 0.0,
    "supporters": [],
    "rationale": "",
    "status": "pending",
    "proposed_at": None,  # now, set by `_values`
    "decided_at": None,
    "decided_by": "",
    "decision_reason": "",
    "version": None,
    "source_kind": "memory_supporters",
    "seeded_from_msg_id": None,
    "seeded_from_thread_id": None,
    "agent": "",
    "source_resource_id": "",
    "evidence": "",
}
_COLUMNS = tuple(_COLUMN_DEFAULTS)
_KEY = ("org", "namespace", "candidate_id")
_INSERT = (
    f"INSERT INTO loom.learning_candidates ({', '.join(_COLUMNS)}) "
    f"VALUES ({', '.join(f'${i + 1}' for i in range(len(_COLUMNS)))}) "
)
# ReplacingMergeTree(version)'s rule: a version no newer than the row's changes nothing.
# The conflict arm locks the row it meets either way.
UPSERT = (
    _INSERT
    + "ON CONFLICT (org, namespace, candidate_id) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in _COLUMNS if c not in _KEY)
    + " WHERE learning_candidates.version < EXCLUDED.version"
)
# A claim over a key that may not exist yet: the insert's primary-key conflict.
INSERT_FIRST = _INSERT + "ON CONFLICT (org, namespace, candidate_id) DO NOTHING RETURNING 1"

# The columns `find_candidate` returns, as ClickHouse's read.
_CANDIDATE = (
    "candidate_id, memory_key, memory_type, proposed_value, status, supporters, rationale, "
    "source_kind, source_resource_id, version, seeded_from_thread_id, seeded_from_msg_id, "
    "supporter_count, confidence_avg, proposed_at, agent, evidence, decision_reason"
)

# What an open drafted answer is (`learnings._OPEN_DRAFT_SQL`): the predicate of the
# partial index `learning_candidates_open_drafts`.
_OPEN_DRAFT = (
    f"org = $1 AND namespace = $2 AND source_kind = '{CURATOR_DRAFT_KIND}' "
    "AND status = 'pending' AND proposed_value <> ''"
)

_SUPPORTER_COLUMNS = (
    "org",
    "namespace",
    "agent",
    "candidate_id",
    "user_id",
    "session_id",
    "actor",
    "confidence",
    "asked",
    "said",
    "created_at",
)


class LearningsBusy(OverloadedError):
    """A write of the learnings queue waited past `pg_commit_lock_timeout_ms` for the
    org's definition lock, which a batch of an erasure holds, or for a candidate's row."""


def require_storable(row: Mapping[str, Any]) -> None:
    """Refuse, before any statement, a row with a text Postgres cannot store, naming its
    column."""
    for column, value in row.items():
        if pg.unstorable(value):
            raise ValidationError(
                f"`{column}` holds text Postgres cannot store: a NUL character or a lone surrogate"
            )


@asynccontextmanager
async def writing(org: str) -> AsyncIterator[Any]:
    """One transaction holding the org's definition lock shared from its first statement
    to its commit. A lock waited for past `pg_commit_lock_timeout_ms` answers
    `LearningsBusy`, a retryable 503."""
    async with pg.transaction() as conn:
        try:
            await pg.bound_lock_waits(conn)
            await conn.execute(
                f"SELECT pg_advisory_xact_lock_shared({pg.DEFINITION_LOCK_KEY})", org
            )
            yield conn
        except asyncpg.exceptions.LockNotAvailableError:
            raise LearningsBusy(
                "an erasure of this org's learnings queue holds its writes; retry shortly",
                retry_after_s=1,
            ) from None


def _uuid(value: str) -> uuid.UUID | None:
    try:
        return uuid.UUID(str(value))
    except ValueError:
        return None


def _out(record: Any) -> dict[str, Any]:
    """A row as ClickHouse answers it: times naive UTC."""
    row = dict(record)
    for column, value in row.items():
        if isinstance(value, datetime):
            row[column] = to_naive_utc(value)
    return row


def _values(row: Mapping[str, Any]) -> list[Any]:
    """`row`'s candidate columns in table order, defaults filled in, times aware UTC."""
    full = {**_COLUMN_DEFAULTS, **{c: row[c] for c in _COLUMNS if c in row}}
    if full["proposed_at"] is None:
        full["proposed_at"] = naive_utc_now()  # ClickHouse's column default
    for column in ("proposed_at", "decided_at"):
        full[column] = as_aware_utc(full[column])
    full["candidate_id"] = str(full["candidate_id"])
    full["supporters"] = list(full["supporters"] or [])
    return [full[c] for c in _COLUMNS]


def candidate_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """`row`'s candidate columns, defaults filled in: what a write stores and checks."""
    return {**_COLUMN_DEFAULTS, **{c: row[c] for c in _COLUMNS if c in row}}


# --- writes -----------------------------------------------------------------------------


async def upsert(conn: Any, row: Mapping[str, Any]) -> None:
    """The candidate `row` over its row of an older version, in `writing`'s transaction."""
    await conn.execute(UPSERT, *_values(row))


async def insert_first(conn: Any, row: Mapping[str, Any]) -> bool:
    """The candidate `row` where its id has no row: False, writing nothing, when one is
    there."""
    return await conn.fetchval(INSERT_FIRST, *_values(row)) is not None


# A claim that guards one row's change: the row's own statement, over what was read.
REWRITE_NULL_DRAFT = (
    "UPDATE loom.learning_candidates SET proposed_value = $4, rationale = $5, version = $6 "
    "WHERE org = $1 AND namespace = $2 AND candidate_id = $3 AND status = 'pending' "
    "AND proposed_value = 'null' AND version = $7 RETURNING 1"
)


async def rewrite_null_draft(conn: Any, row: Mapping[str, Any], read_version: int) -> bool:
    """A definition draft's text and rationale over its `'null'` placeholder at
    `read_version`, at `row`'s version: False, writing nothing, once the draft was decided
    or changed."""
    done = await conn.fetchval(
        REWRITE_NULL_DRAFT,
        row["org"],
        row["namespace"],
        str(row["candidate_id"]),
        row["proposed_value"],
        row["rationale"],
        int(row["version"]),
        read_version,
    )
    return done is not None


async def insert_row(row: Mapping[str, Any]) -> None:
    """`learnings.insert_row`: the upsert in a transaction of its own."""
    require_storable(candidate_row(row))
    async with writing(str(row["org"])) as conn:
        await upsert(conn, row)


async def decide(
    org: str,
    namespace: str,
    candidate_id: str,
    read_version: int,
    *,
    status: str,
    decided_at: datetime,
    decided_by: str,
    reason: str,
    version: int,
) -> str:
    """A review's decision over the candidate at `read_version`, its decision columns
    alone: 'decided', 'gone' when the row is no longer there and 'changed' when it moved
    past that version (an erasure blanked it, a redaction scrubbed it, another review
    decided it)."""
    require_storable({"decided_by": decided_by, "decision_reason": reason})
    async with writing(org) as conn:
        done = await conn.fetchval(
            "UPDATE loom.learning_candidates SET status = $5, decided_at = $6, decided_by = $7, "
            "decision_reason = $8, version = $9 "
            "WHERE org = $1 AND namespace = $2 AND candidate_id = $3 AND version = $4 "
            "RETURNING 1",
            org,
            namespace,
            candidate_id,
            read_version,
            status,
            as_aware_utc(decided_at),
            decided_by,
            reason,
            version,
        )
        if done is not None:
            return "decided"
        held = await conn.fetchval(
            "SELECT 1 FROM loom.learning_candidates "
            "WHERE org = $1 AND namespace = $2 AND candidate_id = $3",
            org,
            namespace,
            candidate_id,
        )
    return "changed" if held is not None else "gone"


async def scrub_private_candidate(org: str, namespace: str, candidate_id: str) -> None:
    """Blank a private candidate's text at the next version, so a review that read it
    before answers that it changed."""
    async with writing(org) as conn:
        await conn.execute(
            "UPDATE loom.learning_candidates SET proposed_value = '', rationale = '', "
            "decision_reason = '', evidence = '', version = version + 1 "
            "WHERE org = $1 AND namespace = $2 AND candidate_id = $3 "
            f"AND source_kind IN ({PRIVATE_KINDS_SQL})",
            org,
            namespace,
            candidate_id,
        )


async def delete_candidate_through(org: str, namespace: str, cid: str, version: int) -> None:
    async with writing(org) as conn:
        await conn.execute(
            "DELETE FROM loom.learning_candidates "
            "WHERE org = $1 AND namespace = $2 AND candidate_id = $3 AND version <= $4",
            org,
            namespace,
            cid,
            version,
        )


# --- an assistant rule's filing ------------------------------------------------------------

_INSERT_SUPPORTER = (
    f"INSERT INTO loom.learning_supporters ({', '.join(_SUPPORTER_COLUMNS)}) "
    f"VALUES ({', '.join(f'${i + 1}' for i in range(len(_SUPPORTER_COLUMNS)))}) "
    "ON CONFLICT (org, namespace, candidate_id, user_id, session_id) DO NOTHING RETURNING 1"
)
# A new supporter row ($4 user, $5 session, $6 actor, $7 confidence) of a candidate that
# was there: a session and its confidence, the user when no other row of the candidate
# names them, the writer when no other row names it.
_SUPPORT_UP = """
UPDATE loom.learning_candidates SET
    support_sessions = support_sessions + 1,
    support_confidence = support_confidence + $7,
    support_users = support_users + (NOT EXISTS (SELECT FROM loom.learning_supporters s
        WHERE s.org = $1 AND s.namespace = $2 AND s.candidate_id = $3 AND s.user_id = $4
        AND s.session_id <> $5))::int,
    support_writers = support_writers + (NOT EXISTS (SELECT FROM loom.learning_supporters s
        WHERE s.org = $1 AND s.namespace = $2 AND s.candidate_id = $3 AND s.actor = $6
        AND (s.user_id, s.session_id) <> ($4, $5)))::int
WHERE org = $1 AND namespace = $2 AND candidate_id = $3
"""
# The counters of a candidate the filing created, from all its supporter rows: the
# filing's own, a racing filing's it waited for, and one the boot's copy moved with no
# candidate.
_SUPPORT_SET = """
UPDATE loom.learning_candidates c SET
    (support_users, support_sessions, support_writers, support_confidence) = (
        SELECT count(DISTINCT s.user_id), count(*), count(DISTINCT s.actor),
            coalesce(sum(s.confidence), 0)
        FROM loom.learning_supporters s
        WHERE s.org = $1 AND s.namespace = $2 AND s.candidate_id = $3)
WHERE c.org = $1 AND c.namespace = $2 AND c.candidate_id = $3
"""


async def file_rule(conn: Any, candidate: Mapping[str, Any], supporter: Mapping[str, Any]) -> bool:
    """An assistant rule's candidate, its supporter row and the candidate's counters, in
    `writing`'s transaction: whether the supporter row is new. `candidate["found"]` says
    whether the caller's `find_candidate` in this transaction found the row. The upsert
    runs first and locks the candidate's row, so a second filing of it waits and its
    counters see the first one's supporter."""
    org, namespace, cid = candidate["org"], candidate["namespace"], str(candidate["candidate_id"])
    await upsert(conn, candidate)
    values = {**supporter, "candidate_id": cid, "created_at": as_aware_utc(supporter["created_at"])}
    inserted = await conn.fetchval(_INSERT_SUPPORTER, *[values[c] for c in _SUPPORTER_COLUMNS])
    if not candidate["found"]:
        await conn.execute(_SUPPORT_SET, org, namespace, cid)
    elif inserted is not None:
        await conn.execute(
            _SUPPORT_UP,
            org,
            namespace,
            cid,
            supporter["user_id"],
            supporter["session_id"],
            supporter["actor"],
            float(supporter["confidence"]),
        )
    return inserted is not None


# --- reads ------------------------------------------------------------------------------


async def _fetch(conn: Any | None, sql: str, *args: Any) -> list[dict[str, Any]]:
    rows = await (pg.fetch(sql, *args) if conn is None else conn.fetch(sql, *args))
    return [_out(r) for r in rows]


async def find_candidate(
    org: str, namespace: str, candidate_id: str, *, conn: Any | None = None
) -> dict[str, Any] | None:
    cid = _uuid(candidate_id)
    if cid is None:
        return None  # an id that is no UUID names no candidate
    rows = await _fetch(
        conn,
        f"SELECT {_CANDIDATE} FROM loom.learning_candidates "
        "WHERE org = $1 AND namespace = $2 AND candidate_id = $3",
        org,
        namespace,
        cid,
    )
    return rows[0] if rows else None


async def list_by_status(
    org: str,
    namespace: str,
    status: str,
    *,
    limit: int,
    source_kind: str | None,
    exclude_source_kinds: Sequence[str],
) -> list[dict[str, Any]]:
    extra, args = "", [org, namespace, status, int(limit)]
    if source_kind is not None:
        args.append(source_kind)
        extra += f" AND source_kind = ${len(args)}"
    if exclude_source_kinds:
        args.append(list(exclude_source_kinds))
        extra += f" AND source_kind <> ALL(${len(args)}::text[])"
    return await _fetch(
        None,
        "SELECT candidate_id, memory_key, memory_type, proposed_value, supporter_count, "
        "confidence_avg, supporters, rationale, source_kind, source_resource_id, agent, "
        "evidence, status, proposed_at, decided_at, decided_by, decision_reason "
        "FROM loom.learning_candidates WHERE org = $1 AND namespace = $2 AND status = $3"
        f"{extra} ORDER BY proposed_at DESC LIMIT $4",
        *args,
    )


async def open_curator_drafts(org: str, namespace: str, *, limit: int) -> int:
    n = await pg.fetchval(
        f"SELECT count(*) FROM (SELECT 1 FROM loom.learning_candidates WHERE {_OPEN_DRAFT} "
        "LIMIT $3) d",
        org,
        namespace,
        int(limit),
    )
    return int(n or 0)


async def open_curator_draft_rows(org: str, namespace: str, *, limit: int) -> list[dict[str, Any]]:
    return await _fetch(
        None,
        "SELECT candidate_id::text AS candidate_id, memory_key, agent, proposed_at "
        f"FROM loom.learning_candidates WHERE {_OPEN_DRAFT} "
        "ORDER BY proposed_at, candidate_id LIMIT $3",
        org,
        namespace,
        int(limit),
    )


async def pending_curator_drafts(
    org: str, namespace: str, *, limit: int, candidate_ids: Sequence[str] | None
) -> list[dict[str, Any]]:
    args: list[Any] = [org, namespace, int(limit)]
    narrowed = ""
    if candidate_ids is not None:
        args.append([u for u in map(_uuid, candidate_ids) if u is not None])
        narrowed = " AND candidate_id = ANY($4::uuid[])"
    return await _fetch(
        None,
        "SELECT candidate_id, memory_key, proposed_value, source_resource_id, evidence "
        f"FROM loom.learning_candidates WHERE {_OPEN_DRAFT}{narrowed} "
        "ORDER BY proposed_at DESC, candidate_id LIMIT $3",
        *args,
    )


# A rewritten draft's reason: the reserved prefix ($3), then a fact's id from character
# $4 on (`curator.rewritten_fact`).
_UUID_TEXT = "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
DRAFT_DECISIONS = f"""
SELECT count(*) FILTER (WHERE status = 'promoted') AS accepted_30d,
    count(*) FILTER (WHERE status = 'rejected' AND rewritten) AS rewritten_30d,
    count(*) FILTER (WHERE status = 'rejected' AND NOT rewritten) AS rejected_30d
FROM (
    SELECT status, starts_with(decision_reason, $3)
        AND substr(decision_reason, $4) ~ '{_UUID_TEXT}' AS rewritten
    FROM loom.learning_candidates
    WHERE org = $1 AND namespace = $2 AND source_kind = '{CURATOR_DRAFT_KIND}'
        AND status <> 'pending' AND decided_at >= now() - interval '30 days'
) d
"""


async def curator_draft_decisions(
    org: str, namespace: str, prefix: str, after: int
) -> dict[str, Any] | None:
    rows = await _fetch(None, DRAFT_DECISIONS, org, namespace, prefix, after)
    return rows[0] if rows else None


async def candidate_kinds(org: str, namespace: str, candidate_ids: list[str]) -> dict[str, str]:
    ids = [u for u in map(_uuid, candidate_ids) if u is not None]
    rows = await _fetch(
        None,
        "SELECT candidate_id::text AS cid, source_kind FROM loom.learning_candidates "
        "WHERE org = $1 AND namespace = $2 AND candidate_id = ANY($3::uuid[])",
        org,
        namespace,
        ids,
    )
    return {str(r["cid"]): str(r["source_kind"] or "") for r in rows}


async def supporter_exists(
    org: str, namespace: str, candidate_id: str, user_id: str, session_id: str
) -> bool:
    return (
        await pg.fetchval(
            "SELECT 1 FROM loom.learning_supporters WHERE org = $1 AND namespace = $2 "
            "AND candidate_id = $3 AND user_id = $4 AND session_id = $5",
            org,
            namespace,
            str(candidate_id),
            user_id,
            session_id,
        )
        is not None
    )


# Each candidate's support off its counters, its first supporters by time (the index
# `learning_supporters_by_time`, read alone) and the earliest one's quotes: at most
# `$4` supporter entries and one supporter row a candidate, whatever its support. A
# candidate no session backs answers no row, as ClickHouse's GROUP BY.
SUPPORTER_STATS = """
SELECT c.candidate_id, c.support_users AS users, c.support_sessions AS sessions,
    c.support_writers AS writers, c.support_confidence / c.support_sessions AS confidence,
    p.times, p.users AS pair_users, p.sessions AS pair_sessions, q.asked, q.said
FROM loom.learning_candidates c
CROSS JOIN LATERAL (
    SELECT array_agg(f.created_at ORDER BY f.created_at, f.user_id, f.session_id) AS times,
        array_agg(f.user_id ORDER BY f.created_at, f.user_id, f.session_id) AS users,
        array_agg(f.session_id ORDER BY f.created_at, f.user_id, f.session_id) AS sessions
    FROM (SELECT s.created_at, s.user_id, s.session_id FROM loom.learning_supporters s
        WHERE s.org = c.org AND s.namespace = c.namespace AND s.candidate_id = c.candidate_id
        ORDER BY s.created_at, s.user_id, s.session_id LIMIT $4) f
) p
CROSS JOIN LATERAL (
    SELECT s.asked, s.said FROM loom.learning_supporters s
    WHERE s.org = c.org AND s.namespace = c.namespace AND s.candidate_id = c.candidate_id
    ORDER BY s.created_at, s.user_id, s.session_id LIMIT 1
) q
WHERE c.org = $1 AND c.namespace = $2 AND c.candidate_id = ANY($3::uuid[])
    AND c.support_sessions > 0
"""


async def supporter_stats(
    org: str, namespace: str, candidate_ids: list[str], pairs: int
) -> list[dict[str, Any]]:
    """`learnings.supporter_stats`' rows: `pairs` is a list of (time, user_id,
    session_id)."""
    ids = [u for u in map(_uuid, candidate_ids) if u is not None]
    out = []
    for r in await pg.fetch(SUPPORTER_STATS, org, namespace, ids, pairs):
        times = [to_naive_utc(t) for t in r["times"] or []]
        out.append(
            {
                "candidate_id": r["candidate_id"],
                "users": int(r["users"]),
                "sessions": int(r["sessions"]),
                "writers": int(r["writers"]),
                "confidence": float(r["confidence"]),
                "pairs": list(
                    zip(times, r["pair_users"] or [], r["pair_sessions"] or [], strict=True)
                ),
                "asked": r["asked"],
                "said": r["said"],
            }
        )
    return out


async def private_candidates_after(org: str, namespace: str, after: str) -> list[dict[str, Any]]:
    past = _uuid(after) if after else None
    if after and past is None:
        return []
    return await _fetch(
        None,
        "SELECT candidate_id::text AS candidate_id, proposed_value FROM loom.learning_candidates "
        f"WHERE org = $1 AND namespace = $2 AND source_kind IN ({PRIVATE_KINDS_SQL}) "
        "AND proposed_value <> ''"
        + (" AND candidate_id > $3" if past is not None else "")
        + " ORDER BY candidate_id LIMIT 128",
        org,
        namespace,
        *([past] if past is not None else []),
    )


# Whether a live knowledge head serves an assistant rule of the bot ($3) under the key ($4),
# and the `learning://` documents with no head at all of its decided rules the boot copied
# from ClickHouse: a document written before its namespace had heads is served with none.
# A promotion under the Postgres authority commits its head first, and a rule rejected
# after its promotion keeps its document.
RULE_PROMOTED = f"""
SELECT EXISTS (
    SELECT 1 FROM loom.learning_candidates c JOIN loom.knowledge_heads h
        ON h.org = c.org AND h.namespace = c.namespace
        AND h.source_uri = 'learning://' || c.candidate_id::text
    WHERE c.org = $1 AND c.namespace = $2 AND c.memory_key = $4 AND c.agent = $3
        AND c.source_kind = '{ASSISTANT_RULE_KIND}' AND NOT h.deleted
) AS live, ARRAY(
    SELECT 'learning://' || c.candidate_id::text FROM loom.learning_candidates c
    WHERE c.org = $1 AND c.namespace = $2 AND c.memory_key = $4 AND c.agent = $3
        AND c.source_kind = '{ASSISTANT_RULE_KIND}' AND c.status <> 'pending'
        AND c.copied_at IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM loom.knowledge_heads h
            WHERE h.org = c.org AND h.namespace = c.namespace
                AND h.source_uri = 'learning://' || c.candidate_id::text)
    ORDER BY 1
) AS headless
"""


async def rule_promoted(
    org: str, namespace: str, agent: str, memory_key: str
) -> tuple[bool, list[str]]:
    """Whether a live head serves a rule of the bot under the key, and the source URIs of
    its copied decided rules that have no head."""
    row = await pg.fetchrow(RULE_PROMOTED, org, namespace, agent, memory_key)
    return bool(row["live"]), list(row["headless"] or [])


async def find_candidate_for_promotion(
    org: str, namespace: str, memory_key: str, promoted_at: datetime, window_seconds: int
) -> dict[str, Any] | None:
    rows = await _fetch(
        None,
        "SELECT candidate_id, source_kind, supporter_count, rationale, decided_at, decided_by, "
        "status, seeded_from_thread_id, seeded_from_msg_id FROM loom.learning_candidates "
        "WHERE org = $1 AND namespace = $2 AND memory_key = $3 AND status = 'promoted' "
        "AND decided_at BETWEEN $4::timestamptz - make_interval(secs => $5) "
        "AND $4::timestamptz + make_interval(secs => $5) "
        "ORDER BY abs(extract(epoch FROM decided_at - $4::timestamptz)) LIMIT 1",
        org,
        namespace,
        memory_key,
        as_aware_utc(promoted_at),
        int(window_seconds),
    )
    return rows[0] if rows else None


# A rollup's counts by namespace and by whether the kind is private. Over the named
# namespaces (`$2`) through `learning_candidates_by_kind`; over the whole org through the
# same index for every kind, and through `learning_candidates_org_kind` for one kind.
_COUNTS = (
    f"SELECT namespace, source_kind IN ({PRIVATE_KINDS_SQL}) AS private, "
    "count(*) FILTER (WHERE status = 'pending') AS pending, "
    "count(*) FILTER (WHERE status = 'promoted') AS promoted, "
    "count(*) FILTER (WHERE status = 'rejected') AS rejected "
    "FROM loom.learning_candidates WHERE org = $1"
)


async def quality_counts(
    org: str,
    namespaces: Sequence[str] | None,
    *,
    source_kind: str | None = None,
    private_drafts: bool = False,
) -> list[dict[str, Any]]:
    """Per namespace of `namespaces` (the org's every namespace for None) and per
    `private` (whether the kind is a private one), the candidates `pending`, `promoted`
    and `rejected`; of `source_kind` alone when one is named, and of the private drafts
    that hold their text alone with `private_drafts`."""
    sql = _COUNTS
    args: list[Any] = [org]
    if namespaces is not None:
        args.append(list(namespaces))
        sql += f" AND namespace = ANY(${len(args)}::text[])"
    if source_kind is not None:
        args.append(source_kind)
        sql += f" AND source_kind = ${len(args)}"
    if private_drafts:
        sql += f" AND proposed_value <> '' AND source_kind IN ({PRIVATE_KINDS_SQL})"
    sql += " GROUP BY namespace, private"
    return [dict(r) for r in await pg.fetch(sql, *args)]
