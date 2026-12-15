"""loom.erasure_ledger: Postgres's record of the erasures requested of this deployment,
beside ClickHouse's own (`loom.erasure_requests`, `ledger.py`). After a restore of
either store, the erasures the other records as completed past the restore point run
again (`loom reconcile`, docs/operations/backup-and-recovery.md). Under the Postgres
authority the readers' erasure fences read it too (`ledger_reads`).

A saga's row is written before its first ClickHouse checkpoint, and gets `completed_at`
or `abandoned_at` with its terminal one. `backfill` copies in the erasures only
ClickHouse records (an earlier build's) and the terminal states this ledger missed.
Completed rows are swept after LOOM_ERASURE_LEDGER_DAYS, unfinished ones once ClickHouse's
ledger TTL would drop them (`sweep`). How the row follows a saga that runs again:
docs/architecture/storage-authority.md, on the erasure fences."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from server.core import pg
from server.core.ch import sequential_reads
from server.core.datetimes import as_aware_utc, to_naive_utc
from server.core.repo_base import _CHClient, _default_client
from server.erasure.domain.failure_reason import ABANDONED_REASON_PREFIX
from server.erasure.domain.ledger_sql import LEDGER_TTL_DAYS, LIVE_LEDGER_DAYS
from server.erasure.store.ledger import LIVE_LEDGER
from server.settings import settings

_COLUMNS = (
    "org",
    "id",
    "scope_type",
    "scope_value",
    "purge",
    "requester",
    "urgency",
    "requested_at",
    "completed_at",
    "abandoned_at",
    "mirror_marked",
)
# ClickHouse's ledger rows in this ledger's shape: a terminal state only when it is one.
# `abandoned_at` names the column by its table: a bare `completed_at` there reads the
# alias before it, which is NULL for a failed row.
_CH_ROWS = (
    "SELECT org, id, scope_type, scope_value, purge, requester, toString(urgency) AS urgency, "
    "requested_at, mirror_marked, "
    "if(status = 'completed', completed_at, NULL) AS completed_at, "
    "if(status = 'failed' AND startsWith(failure_reason, {abandoned:String}), "
    "erasure_requests.completed_at, NULL) AS abandoned_at FROM loom.erasure_requests FINAL "
)
# A row still open here this long is checked against ClickHouse's ledger by `backfill`:
# a terminal state this ledger failed to record.
_OPEN_CHECK_AFTER = timedelta(minutes=10)


async def record(row: Mapping[str, Any]) -> None:
    """The ledger row of a saga being registered (`saga.begin_erasure`); a second
    registration keeps its fields and can only promote its privacy mark."""
    await pg.execute(
        "INSERT INTO loom.erasure_ledger AS l (org, id, scope_type, scope_value, purge, requester, "
        "urgency, requested_at, mirror_marked) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) "
        "ON CONFLICT (org, id) DO UPDATE SET "
        "mirror_marked = l.mirror_marked OR EXCLUDED.mirror_marked "
        "WHERE NOT l.mirror_marked AND EXCLUDED.mirror_marked",
        row["org"],
        UUID(str(row["id"])),
        row["scope_type"],
        row["scope_value"],
        bool(row.get("purge")),
        str(row.get("requester") or ""),
        str(row.get("urgency") or "normal"),
        as_aware_utc(row["requested_at"]),
        bool(row.get("mirror_marked")),
    )


async def mark_step(conn: Any, org: str, erasure_id: str, step: str) -> None:
    """Record on `conn`, in the transaction a Postgres step commits, that `step` of saga
    `erasure_id` ran: a copy restored from before that commit lacks it, so a replay runs
    it again, and one from after has it, so a replay leaves later writes alone."""
    await conn.execute(
        "UPDATE loom.erasure_ledger SET pg_steps = array_append(pg_steps, $3) "
        "WHERE org = $1 AND id = $2 AND NOT $3 = ANY(pg_steps)",
        org,
        UUID(erasure_id),
        step,
    )


async def unmark_steps(org: str, erasure_id: str, steps: Sequence[str]) -> None:
    """Drop `steps` from the row's `pg_steps`: a census reopened them, so until they
    commit again a replay after a restore runs them."""
    await pg.execute(
        "UPDATE loom.erasure_ledger SET pg_steps = ARRAY(SELECT unnest(pg_steps) "
        "EXCEPT SELECT unnest($3::text[])) WHERE org = $1 AND id = $2",
        org,
        UUID(erasure_id),
        list(steps),
    )


async def pg_steps(org: str, erasure_id: str) -> set[str]:
    """The Postgres steps saga `erasure_id`'s row records as committed (`mark_step`)."""
    steps = await pg.fetchval(
        "SELECT pg_steps FROM loom.erasure_ledger WHERE org = $1 AND id = $2",
        org,
        UUID(erasure_id),
    )
    return set(steps or [])


async def forget(org: str, erasure_id: str) -> None:
    """Delete the open row of a request that failed before its first checkpoint."""
    await pg.execute(
        "DELETE FROM loom.erasure_ledger WHERE org = $1 AND id = $2 "
        "AND completed_at IS NULL AND abandoned_at IS NULL",
        org,
        UUID(erasure_id),
    )


async def complete(org: str, erasure_id: str, at: datetime) -> None:
    """Mark a saga completed, at its terminal checkpoint's time, over an abandonment too."""
    await pg.execute(
        "UPDATE loom.erasure_ledger SET completed_at = $3, abandoned_at = NULL "
        "WHERE org = $1 AND id = $2 AND completed_at IS NULL",
        org,
        UUID(erasure_id),
        as_aware_utc(at),
    )


async def reopen(org: str, erasure_id: str) -> None:
    """Clear a saga's abandonment: a run of it checkpointed `in_progress` after it."""
    await pg.execute(
        "UPDATE loom.erasure_ledger SET abandoned_at = NULL "
        "WHERE org = $1 AND id = $2 AND abandoned_at IS NOT NULL",
        org,
        UUID(erasure_id),
    )


async def abandon(org: str, erasure_id: str, at: datetime) -> None:
    """Mark a saga abandoned (out of attempts): a reconcile never runs it again."""
    await pg.execute(
        "UPDATE loom.erasure_ledger SET abandoned_at = $3 "
        "WHERE org = $1 AND id = $2 AND completed_at IS NULL AND abandoned_at IS NULL",
        org,
        UUID(erasure_id),
        as_aware_utc(at),
    )


# Where `backfill` reads ClickHouse's ledger from next: (requested_at, id). It lives in
# this process, not in the store as worker cursors do, because losing it costs only a
# re-read: every copy is an idempotent upsert, so a restart, a lease handover or two
# copies at once walk the ledger again from its start and write the same rows.
_cursor: tuple[datetime, str] | None = None


def _move_cursor(rows: Sequence[Mapping[str, Any]], limit: int) -> None:
    """On past a full page; back to the start after a short one."""
    global _cursor
    _cursor = (rows[-1]["requested_at"], str(rows[-1]["id"])) if len(rows) == limit else None


async def backfill(limit: int, *, ch: _CHClient | None = None) -> int:
    """The next `limit` of ClickHouse's ledger rows (within LOOM_ERASURE_LEDGER_DAYS)
    copied in, with their terminal state: the erasures only ClickHouse records (an
    earlier build's, or one a process of the previous build ran during a rolling
    upgrade); then the terminal state of up to `limit` rows still open here after
    `_OPEN_CHECK_AFTER`, where ClickHouse records one. Returns how many rows it wrote."""
    # Sequential: an abandonment a lagging replica still reads, copied here, would undo
    # the `reopen` of a saga that runs again.
    with sequential_reads():
        return await _copy(limit, ch or _default_client())


async def _copy(limit: int, ch: _CHClient) -> int:
    after_at, after_id = _cursor or (datetime(1970, 1, 1), "00000000-0000-0000-0000-000000000000")
    rows = await ch.query_all(
        _CH_ROWS
        + "WHERE requested_at > now() - toIntervalDay({days:UInt32}) AND "
        + LIVE_LEDGER
        + " AND (requested_at, id) > ({at:DateTime}, {id:UUID}) "
        "ORDER BY requested_at, id LIMIT {limit:UInt32}",
        params={
            "abandoned": ABANDONED_REASON_PREFIX,
            "days": settings.erasure_ledger_days,
            "at": to_naive_utc(after_at),
            "id": after_id,
            "limit": limit,
        },
    )
    _move_cursor(rows, limit)
    written = await _upsert(rows)
    open_ids = await pg.fetch(
        "SELECT id FROM loom.erasure_ledger WHERE completed_at IS NULL AND abandoned_at IS NULL "
        "AND requested_at < now() - $1::interval ORDER BY requested_at LIMIT $2",
        _OPEN_CHECK_AFTER,
        limit,
    )
    if open_ids:
        ended = await ch.query_all(
            _CH_ROWS
            + "WHERE id IN {ids:Array(UUID)} AND status IN ('completed', 'failed') AND "
            + LIVE_LEDGER,
            params={"abandoned": ABANDONED_REASON_PREFIX, "ids": [r["id"] for r in open_ids]},
        )
        written += await _upsert(ended)
    return written


async def _upsert(rows: Sequence[Mapping[str, Any]]) -> int:
    """ClickHouse's `rows` written here: a terminal state fills an open row, a completion
    replaces an abandonment, and a privacy mark is promoted."""
    if not rows:
        return 0
    cols = [[r[c] for r in rows] for c in _COLUMNS]
    done = await pg.execute(
        "INSERT INTO loom.erasure_ledger AS l (org, id, scope_type, scope_value, purge, "
        "requester, urgency, requested_at, completed_at, abandoned_at, mirror_marked) "
        "SELECT * FROM unnest($1::text[], $2::uuid[], $3::text[], $4::text[], $5::bool[], "
        "$6::text[], $7::text[], $8::timestamptz[], $9::timestamptz[], $10::timestamptz[], "
        "$11::bool[]) "
        "ON CONFLICT (org, id) DO UPDATE SET "
        "completed_at = COALESCE(l.completed_at, EXCLUDED.completed_at), "
        "abandoned_at = CASE WHEN COALESCE(l.completed_at, EXCLUDED.completed_at) IS NULL "
        "THEN COALESCE(l.abandoned_at, EXCLUDED.abandoned_at) END, "
        "mirror_marked = l.mirror_marked OR EXCLUDED.mirror_marked "
        "WHERE (NOT l.mirror_marked AND EXCLUDED.mirror_marked) OR "
        "(l.completed_at IS NULL AND (EXCLUDED.completed_at IS NOT NULL "
        "OR (l.abandoned_at IS NULL AND EXCLUDED.abandoned_at IS NOT NULL)))",
        cols[0],
        [UUID(str(v)) for v in cols[1]],
        cols[2],
        cols[3],
        [bool(v) for v in cols[4]],
        [str(v or "") for v in cols[5]],
        [str(v or "normal") for v in cols[6]],
        [as_aware_utc(v) for v in cols[7]],
        [as_aware_utc(v) for v in cols[8]],
        [as_aware_utc(v) for v in cols[9]],
        [bool(v) for v in cols[10]],
    )
    return int(done.split()[-1])


async def completed_since(point: datetime) -> list[dict[str, Any]]:
    """The erasures that completed after `point`, oldest request first: those a restore
    of ClickHouse to `point` undid. From the point's whole second: a row copied from
    ClickHouse's ledger keeps whole seconds, and running again one that completed just
    before the point changes nothing its steps did not."""
    return await _rows("completed_at >= date_trunc('second', $1::timestamptz)", point)


async def still_open() -> list[dict[str, Any]]:
    """The erasures with no terminal state: a saga running, or awaiting its recovery."""
    return await _rows("completed_at IS NULL AND abandoned_at IS NULL")


async def open_namespace_scopes_on(conn: Any, org: str, namespace: str, limit: int) -> list[Any]:
    """Up to `limit` of the org's unfinished erasures, on the caller's transaction, whose
    scope is not a user's or a session's (neither deletes a collection-owned row) and may
    name `namespace`: a namespace list is judged by the caller, and an unknown scope type
    is returned."""
    return list(
        await conn.fetch(
            "SELECT scope_type, scope_value FROM loom.erasure_ledger "
            "WHERE org = $1 AND completed_at IS NULL AND abandoned_at IS NULL "
            "AND scope_type NOT IN ('user_id', 'session') "
            "AND (scope_type <> 'namespace' OR scope_value = $2) "
            "LIMIT $3",
            org,
            namespace,
            limit,
        )
    )


# The org's erasures a reader that started at $2 is fenced by: every row with no completion
# (an abandoned one too) and each completed since, the two ranges the index
# `erasure_ledger_unfinished` holds them in. A session saga deletes only raw turns, which no
# fenced reader serves.
_UNFINISHED = (
    "org = $1 AND scope_type <> 'session' AND (completed_at IS NULL OR completed_at >= $2)"
)


# The erasures of `_UNFINISHED` ($1, $2) that may reach a row of the namespace $4: its own,
# the user scopes of $5 (of every user for NULL), and every other scope; an abandoned one
# left out when $3.
_REACHING = (
    f"SELECT scope_type, scope_value FROM loom.erasure_ledger WHERE {_UNFINISHED} "
    "AND NOT ($3 AND abandoned_at IS NOT NULL) "
    "AND ((scope_type = 'namespace' AND scope_value = $4) "
    "OR (scope_type = 'user_id' AND ($5::text IS NULL OR scope_value = $5)) "
    "OR scope_type NOT IN ('namespace', 'user_id'))"
)


def _since(since_s: int, margin_s: int) -> datetime:
    """The instant a fence reads from: `since_s` (seconds) less the clock margin."""
    return datetime.fromtimestamp(since_s - margin_s, UTC)


async def unfinished_since(
    org: str, since_s: int, margin_s: int, *, limit: int | None = None
) -> list[dict[str, Any]]:
    """The org's erasures, a session's aside, that had not finished by `since_s`:
    running, abandoned, or completed after `since_s - margin_s`, at most `limit` of them
    (every one for None). Each row has `erasure_id`, `scope_type`, `scope_value` and
    `state`: `completed`, `failed` for an abandoned one, else `in_progress`."""
    rows = await pg.fetch(
        "SELECT id::text AS erasure_id, scope_type, scope_value, CASE "
        "WHEN completed_at IS NOT NULL THEN 'completed' "
        "WHEN abandoned_at IS NOT NULL THEN 'failed' ELSE 'in_progress' END AS state "
        f"FROM loom.erasure_ledger WHERE {_UNFINISHED} LIMIT $3",
        org,
        _since(since_s, margin_s),
        limit,
    )
    return [dict(r) for r in rows]


async def unfinished_reaching(
    org: str,
    namespace: str,
    user_id: str | None,
    since_s: int,
    margin_s: int,
    *,
    skip_abandoned: bool = False,
) -> list[dict[str, Any]]:
    """The erasures `unfinished_since` reads that may reach a row of `namespace`: its own,
    the user scopes of `user_id` (of every user for None), and every other scope, which
    the caller parses (namespace lists). `skip_abandoned` leaves out an abandoned one.
    Each row has `scope_type` and `scope_value`."""
    rows = await pg.fetch(
        _REACHING,
        org,
        _since(since_s, margin_s),
        skip_abandoned,
        namespace,
        user_id,
    )
    return [dict(r) for r in rows]


async def unfinished_reaching_on(
    conn: Any,
    org: str,
    namespace: str,
    user_id: str | None,
    since_s: int,
    margin_s: int,
    limit: int,
) -> list[dict[str, Any]]:
    """Up to `limit` of the erasures `unfinished_reaching` reads, an abandoned one
    included, on the caller's transaction."""
    rows = await conn.fetch(
        f"{_REACHING} LIMIT $6",
        org,
        _since(since_s, margin_s),
        False,
        namespace,
        user_id,
        limit,
    )
    return [dict(r) for r in rows]


async def open_namespace_erasures(org: str) -> list[dict[str, Any]]:
    """The org's namespace and namespace-list erasures with no terminal state: running, or
    awaiting the recovery worker or a restore's replay, which the deployment does not
    start before. Within the days the recovery worker resumes (`ledger.LIVE_LEDGER`), as
    ClickHouse's read. Each row has `scope_type` and `scope_value`."""
    rows = await pg.fetch(
        "SELECT scope_type, scope_value FROM loom.erasure_ledger "
        "WHERE org = $1 AND completed_at IS NULL AND abandoned_at IS NULL "
        "AND scope_type IN ('namespace', 'namespace_list') "
        "AND requested_at > now() - make_interval(days => $2)",
        org,
        LIVE_LEDGER_DAYS,
    )
    return [dict(r) for r in rows]


async def _rows(where: str, *args: Any) -> list[dict[str, Any]]:
    rows = await pg.fetch(
        f"SELECT {', '.join(_COLUMNS)}, pg_steps FROM loom.erasure_ledger WHERE {where} "
        "ORDER BY requested_at, org, id",
        *[as_aware_utc(a) for a in args],
    )
    return [dict(r) for r in rows]


async def sweep(limit: int) -> int:
    """Delete up to `limit` rows requested more than LOOM_ERASURE_LEDGER_DAYS ago, an
    unfinished one (running or abandoned) only once ClickHouse's ledger TTL would drop it:
    ClickHouse's fences hold on such a row until then."""
    n = await pg.fetchval(
        "WITH gone AS (DELETE FROM loom.erasure_ledger WHERE ctid IN ("
        "  SELECT ctid FROM loom.erasure_ledger "
        "  WHERE requested_at < now() - make_interval(days => $1) "
        "  AND (completed_at IS NOT NULL OR requested_at < now() - make_interval(days => $3)) "
        "  ORDER BY requested_at LIMIT $2 FOR UPDATE SKIP LOCKED) RETURNING 1) "
        "SELECT count(*) FROM gone",
        settings.erasure_ledger_days,
        limit,
        LEDGER_TTL_DAYS,
    )
    return int(n)
