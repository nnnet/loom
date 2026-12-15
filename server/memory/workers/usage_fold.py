"""Usage fold-back worker.

Folds the SummingMergeTree usage totals (`loom.memory_usage_totals`) onto
the denormalized counters ranking reads:
`loom.memory_reinforcement.reinforcement_count` / `last_reinforced_at`
(search boost; a keyed side table the fact leg reads after its fetch, so the
vector table takes no lightweight UPDATE and keeps its codes-first lazy read),
and on the same row the totals it folded for the memory named by `memory_id`
(`evidence_total`, `recall_total`, `last_recalled_at`); under the Postgres
authority, a memory's `evidence_count` / `recall_count` / `last_recalled_at`
in `loom.memory_usage_counters`, beside the heads.

Nothing here writes `loom.memory`. `memory.list` by score and the stack's
recent section order a writer's rows by the totals copied onto
`loom.memory_reinforcement`; every other reader of `loom.memory` takes the
three counters from the totals themselves (`server.core.usage_counters`).

Every target is an *absolute* value recomputed from the full totals,
never an increment — so re-running the same totals is a fixed point and
crashes/restarts/overlapping passes converge instead of double-counting:

  - reinforcement_count := max(base, base + recall_total + evidence_total
    + used_weight * used_total + used_cited_weight * used_cited_total
    - harm_weight * harm_total), base being
    memory.reinforcement_count, the write-time value (never written here),
    which is what makes the absolute target derivable with no bookkeeping
    table. Evidence (positive memory.outcome) is folded in too so outcome
    drives the search-side reinforcement boost, not just the promote gate.
    `used` (the agent relied on the row — run.complete / memory.outcome
    outcome="used") is weighted by LOOM_MEMORY_USED_REINFORCEMENT_WEIGHT: a
    returned row is not a used row, and the boost should follow use, not
    exposure. `used_cited` (memory.ask's own credit for a key
    its answer cited) is weighted by
    LOOM_MEMORY_USED_CITED_REINFORCEMENT_WEIGHT (None = the `used` weight) and
    is read from the events table beside the identity row, since the totals
    view maps only `used`. `harm` (relied on, and the run ended badly)
    is weighted by LOOM_MEMORY_HARM_REINFORCEMENT_WEIGHT and subtracts; the
    floor at base means harm can cancel earned reinforcement but never
    pushes a row below its cosine rank.
  - last_reinforced_at := the later of the last recall and the newest credit
    that still counts; for a memory with a compensation, its own last write
    too. An absolute value, so a retraction moves it back.
  - the Postgres counters := evidence 1 + evidence_total, recall
    recall_total, the last recall's time (`_counters`); `pg_memory.fold_usage`
    only ever raises a counter row.

A statement that filters on memory_id reads the string id `AS mid`, never
`AS memory_id`: a same-named alias shadows the column in a WHERE at its
level, so `memory_id IN {ids:Array(UUID)}` would compare a String alias to
UUIDs and match nothing, with green tests. `tests/unit/test_sql_alias_shadow.py`
fails the build on that pattern anywhere under server/. Writes are batched:
one Postgres statement and one INSERT into `loom.memory_reinforcement` per
chunk of memories.

Each batch folds both stores, each whatever the other does, and the
watermark moves past the batch only once both have it. A batch picks its
memories by `bumped_at` from the totals' by_bumped projection, up to a cut
that keeps the pick under the batch size, and sums the picked memories'
rows through the table's key, so a batch reads about its own memories, not
the table. A cursor on bumped_at, fixed-width identity digests, and
memory_id pages through ties; it is set after each batch and saved on the
pass's worker_status row. A cold start resumes from that saved cursor, so a
new leader folds what the last one had not reached, a retraction included
(every usage event, a compensation too, bumps its memory's totals). Digests
keep supported identity sizes within its cursor limit.

A totals row reaches the fold's read some time after its `bumped_at` was
stamped (another replica learns of a part late, and a long insert stamps
before it commits). The watermark trails the earliest read of the pass by
`usage_fold_visibility_lag_seconds`, and every cursor the pass saves keeps
that window, so the next pass, or a new leader, reads a row that appeared up
to the lag late.

The totals' `bumped_at` is the time a usage event reached ClickHouse, not the
`ts` it was recorded at, so an event that lands late (a flush requeued while
ClickHouse refused inserts) still moves its memory past the watermark and is
folded on the next pass.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Iterable
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from clickhouse_connect.driver.external import ExternalData

from server.core import ch_params, org_registry, pg
from server.core.datetimes import UNIX_EPOCH
from server.memory.store.usage import (
    LABEL_KEPT,
    USAGE_WINDOW,
    newest_key_ids,
    record_usage_for_rows,
    usage_window_params,
)
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

# Memories per write statement (a Postgres counter fold, a reinforcement insert).
WRITE_CHUNK_ROWS = 500

_UINT32_MAX = 2**32 - 1

_Cursor = tuple[datetime, str, str, str]
_START: _Cursor = (UNIX_EPOCH, "", "", "")

_watermark: datetime = UNIX_EPOCH
_watermark_resumed: bool = False


class _CHClient(Protocol):
    async def query_one(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> dict[str, Any] | None: ...

    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, Any] | None = None,
        external_data: ExternalData | None = None,
    ) -> list[dict[str, Any]]: ...

    async def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, Any] | None = None,
        external_data: ExternalData | None = None,
    ) -> None: ...

    async def insert(
        self,
        table: str,
        rows: list[dict[str, Any]],
        settings: dict[str, Any] | None = None,
        *,
        required_columns: AbstractSet[str] = ...,
    ) -> None: ...


@dataclass(frozen=True)
class UsageFoldConfig:
    max_memories_per_pass: int = field(
        default_factory=lambda: settings.memory_usage_fold_max_memories_per_pass
    )
    pass_time_budget_seconds: float = field(
        default_factory=lambda: settings.memory_usage_fold_pass_time_budget_s
    )
    write_chunk_rows: int = WRITE_CHUNK_ROWS


@dataclass
class UsageFoldResult:
    candidates: int = 0
    folded: int = 0
    # Totals rows whose memory no longer exists (tombstoned/erased) —
    # nothing to fold onto; the watermark advances past them.
    skipped_no_memory: int = 0
    batches: int = 0
    statements: int = 0
    watermark: datetime = UNIX_EPOCH
    # The earliest ClickHouse clock a batch of this pass read at: the watermark trails it
    # by `usage_fold_visibility_lag_seconds`.
    read_floor: datetime | None = None
    # The `acted` derivation of this pass — (run, key) pairs
    # the join found, events emitted, the statement's wall clock.
    acted_candidates: int = 0
    acted_emitted: int = 0
    acted_ms: int = 0


def reset_watermark() -> None:
    """Reset the process-local watermarks (boot state). Test hook."""
    global _watermark, _watermark_resumed, _acted_watermark, _acted_watermark_derived
    global _credits_warned
    _watermark = UNIX_EPOCH
    _watermark_resumed = False
    _acted_watermark = UNIX_EPOCH
    _acted_watermark_derived = False
    _acted_recent.clear()
    _credits_warned = False


def current_watermark() -> datetime:
    return _watermark


def _utc(dt: datetime | None) -> datetime:
    """Normalize a CH-returned datetime to tz-aware UTC."""
    if dt is None:
        return UNIX_EPOCH
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _u32(n: int) -> int:
    return max(0, min(int(n), _UINT32_MAX))


def _used_weight() -> int:
    """How many recall-equivalents one `used` event is worth (settings)."""
    return max(0, int(settings.memory_used_reinforcement_weight))


def _used_cited_weight() -> int:
    """How many recall-equivalents one `used_cited` event (memory.ask's own
    credit for a key its answer cited) is worth. None (the
    default) = the `used` weight, so the split changes nothing by default; an
    explicit 0 records the self-credit without letting it rank."""
    raw = settings.memory_used_cited_reinforcement_weight
    return _used_weight() if raw is None else max(0, int(raw))


def _harm_weight() -> int:
    """How many recall-equivalents one `harm` event takes away (settings).
    None (the default) = the `used` weight, so the loop is symmetric; an
    explicit 0 counts harm without charging it."""
    raw = settings.memory_harm_reinforcement_weight
    return _used_weight() if raw is None else max(0, int(raw))


def _visibility_lag() -> timedelta:
    """How long a totals row may take to show to the fold's read after its stamp."""
    return timedelta(seconds=int(settings.usage_fold_visibility_lag_seconds))


def _chunks(items: list[Any], size: int) -> list[list[Any]]:
    size = max(1, int(size))
    return [items[i : i + size] for i in range(0, len(items), size)]


@dataclass
class _Target:
    """One memory's absolute fold targets, resolved against its identity row."""

    memory_id: str
    org: str
    namespace: str
    agent: str
    user_id: str
    memory_key: str
    reinforcement: int | None  # None: no reinforcing activity, embeddings untouched
    last_activity: datetime
    # The totals as read, which the reinforcement row carries for `memory.list` by score
    # and the stack's recent section (`usage_counters.folded_join`).
    evidence_total: int
    recall_total: int
    last_recalled: datetime
    # The write-time base of a memory whose credits all left the usage window: it replaces
    # only a row folded for this memory (`_keep_own_resets`).
    resets: bool


# A row's _fold_key in SQL.
_FOLD_KEY_SQL = "(org, namespace, toString(memory_id))"
# The rows of a set of fold keys: the pairs and ids prune (by the sort key, or by
# loom.memory's memory_id skip index); the keys pick each memory's own rows.
_FOLD_SCOPE = (
    "(org, namespace) IN {pairs:Array(Tuple(String, String))} "
    "AND memory_id IN {ids:Array(UUID)} "
    f"AND {_FOLD_KEY_SQL} IN {{keys:Array(Tuple(String, String, String))}}"
)


def _fold_key(org: Any, namespace: Any, memory_id: Any) -> tuple[str, str, str]:
    """A memory's identity in the fold: a namespace restored from another's snapshot
    holds the same memory ids."""
    return str(org), str(namespace), str(memory_id)


def _cursor_identity(org: Any, namespace: Any, memory_id: Any) -> tuple[str, str, str]:
    """Fixed-width sort components fit the supervisor's bounded cursor."""
    org, namespace, memory_id = _fold_key(org, namespace, memory_id)
    return (
        hashlib.sha256(org.encode()).hexdigest().upper(),
        hashlib.sha256(namespace.encode()).hexdigest().upper(),
        memory_id,
    )


def _scope_params(
    keys: list[tuple[str, str, str]], *, now: datetime | None = None
) -> dict[str, Any]:
    """`IDENTITY_STATEMENT`'s parameters: `_FOLD_SCOPE`'s, and the usage window as of
    `now` (this process's clock by default)."""
    return {
        "pairs": sorted({(org, ns) for org, ns, _ in keys}),
        "ids": sorted({mid for _, _, mid in keys}),
        "keys": keys,
        **usage_window_params(now),
    }


def _counters(row: dict[str, Any]) -> tuple[int, int, datetime | None]:
    """A totals row's counters as the Postgres counter rows take them: evidence_count,
    recall_count and last_recalled_at, None when never recalled."""
    last_recalled = _utc(row.get("last_recalled"))
    return (
        _u32(1 + int(row.get("evidence_total") or 0)),
        _u32(int(row.get("recall_total") or 0)),
        None if last_recalled <= UNIX_EPOCH else last_recalled,
    )


def _targets(
    rows: list[dict[str, Any]], by_id: dict[tuple[str, str, str], list[dict[str, Any]]]
) -> list[_Target]:
    out: list[_Target] = []
    used_w = _used_weight()
    used_cited_w = _used_cited_weight()
    harm_w = _harm_weight()
    windowed = settings.retention_memory_usage_events_days > 0
    for row in rows:
        recall_total = int(row.get("recall_total") or 0)
        evidence_total = int(row.get("evidence_total") or 0)
        used_total = int(row.get("used_total") or 0)
        harm_total = int(row.get("harm_total") or 0)
        last_recalled = _utc(row.get("last_recalled"))
        # Every key holding the id in that namespace (one restored into itself under
        # another agent holds two): the totals cannot tell them apart.
        for ident in by_id.get(_fold_key(row["org"], row["namespace"], row["mid"]), []):
            # memory.ask's cited-key credit rides the identity row
            # (the totals view maps only `used` into used_count; `used_cited` is
            # summed from the events beside the identity read, one statement).
            used_cited_total = int(ident.get("used_cited_total") or 0)
            retracted = int(ident.get("retractions") or 0) > 0
            # Harm counts as activity so the floor below is applied, not skipped; a
            # retraction does too, so a memory whose every credit it cancelled gets
            # its base back instead of keeping the last folded boost.
            reinforcing = (
                recall_total > 0
                or evidence_total > 0
                or used_total > 0
                or used_cited_total > 0
                or harm_total > 0
                or retracted
            )
            # A memory's clock is its newest credit that still counts: neither a
            # compensation nor the label it cancelled is activity. A retracted memory's
            # clock is at least its own last write (each memory.set restamps it), so a
            # retraction never lifts the boost it lowers. The totals' `bumped_at` is when
            # the events arrived, not when they were recorded, so it is not a clock.
            credited = _utc(ident.get("last_credited"))
            if retracted:
                credited = max(credited, _utc(ident.get("written_at")))
            base_rc = int(ident.get("reinforcement_count") or 1)
            reinforcement: int | None = None
            resets = windowed and not reinforcing
            if reinforcing:
                reinforcement = _u32(
                    max(
                        base_rc,
                        base_rc
                        + recall_total
                        + evidence_total
                        + used_w * used_total
                        + used_cited_w * used_cited_total
                        - harm_w * harm_total,
                    )
                )
            elif resets:
                # Credits that left the usage window boost the memory no longer: its
                # write-time base and own write, as a memory never credited reads.
                reinforcement = base_rc
                credited = _utc(ident.get("written_at"))
            out.append(
                _Target(
                    memory_id=str(row["mid"]),
                    org=str(ident["org"]),
                    namespace=str(ident["namespace"]),
                    agent=str(ident["agent"]),
                    user_id=str(ident["user_id"]),
                    memory_key=str(ident["memory_key"]),
                    # Harm subtracts, floored at the write-time base: a memory the
                    # agent relied on in failed runs loses the reinforcement it
                    # earned, never its cosine rank, and is never deleted here.
                    reinforcement=reinforcement,
                    # Both recall AND positive-outcome (evidence) feed the
                    # search-side reinforcement signal; last_reinforced_at, which
                    # the rank's efficacy-decay term reads, is the later of the
                    # last recall and the memory's clock above.
                    last_activity=max(last_recalled, credited),
                    evidence_total=_u32(evidence_total),
                    recall_total=_u32(recall_total),
                    last_recalled=last_recalled,
                    resets=resets,
                )
            )
    return out


# The memory each fold identity's newest reinforcement row was folded for, a read by the
# table's sort key.
FOLDED_FOR_STATEMENT = """
SELECT org, namespace, agent, user_id, memory_key,
       toString(argMax(memory_id, version)) AS mid
FROM loom.memory_reinforcement
WHERE (org, namespace, agent, user_id, memory_key)
      IN {idents:Array(Tuple(String, String, String, String, String))}
GROUP BY org, namespace, agent, user_id, memory_key
"""


def _identity(t: _Target) -> tuple[str, str, str, str, str]:
    return t.org, t.namespace, t.agent, t.user_id, t.memory_key


async def _keep_own_resets(ch: _CHClient, targets: list[_Target]) -> None:
    """Drop each reset whose identity another target of the batch folds with reinforcing
    activity, or whose row was folded for another memory, or for none. A key written in
    two sessions is two memories under one identity: the one with nothing left in the
    window must not take the other's boost away."""
    # The table does not hold the boosts this batch is about to write.
    folding = {_identity(t) for t in targets if t.reinforcement is not None and not t.resets}
    for t in targets:
        if t.resets and _identity(t) in folding:
            t.reinforcement = None
    idents = sorted({_identity(t) for t in targets if t.resets and t.reinforcement is not None})
    if not idents:
        return
    folded: dict[tuple[str, str, str, str, str], str] = {}
    for part in ch_params.chunks(idents):
        for r in await ch.query_all(FOLDED_FOR_STATEMENT, params={"idents": part}):
            org, ns, agent, user, key = (
                str(r[c]) for c in ("org", "namespace", "agent", "user_id", "memory_key")
            )
            folded[(org, ns, agent, user, key)] = str(r["mid"])
    for t in targets:
        if t.resets and folded.get(_identity(t)) != t.memory_id:
            t.reinforcement = None


async def _fold_postgres_counters(rows: list[dict[str, Any]], chunk: int) -> None:
    """Raise the batch's counters in Postgres's counter rows straight from its totals
    rows, one statement per chunk. `pg_memory.fold_usage` keys them by (org, namespace,
    memory_id) and checks the live head itself, so no identity read is needed."""
    if not pg.enabled():
        return
    from server.memory.store import pg_memory

    for part in _chunks(rows, chunk):
        await pg_memory.fold_usage(
            [(str(r["org"]), str(r["namespace"]), str(r["mid"]), *_counters(r)) for r in part]
        )


async def _fold_reinforcement_rows(ch: _CHClient, targets: list[_Target], chunk: int) -> int:
    """loom.memory_reinforcement: one INSERT per chunk of the
    targets that carry reinforcing activity, one row per fold identity (org,
    namespace, agent, user_id, memory_key; every session's row of the key
    reads the same value). The row carries the ABSOLUTE target, so a re-fold collapses to
    itself under the table's ReplacingMergeTree(version). Nothing here
    touches loom.memory_embeddings: a lightweight UPDATE there leaves a
    patch part that switches the fact leg's codes-first read off."""
    from server.memory.app.reinforcement import build_reinforcement_row, insert_reinforcement_rows

    live = [t for t in targets if t.reinforcement is not None]
    if not live:
        return 0  # no reinforcing activity of any kind — nothing to fold
    statements = 0
    for part in _chunks(live, chunk):
        # One key may carry several memory_ids (versions); all targets for a
        # key are absolute so any is correct, and the newest version wins.
        rows = [
            build_reinforcement_row(
                org=t.org,
                namespace=t.namespace,
                agent=t.agent,
                user_id=t.user_id,
                memory_key=t.memory_key,
                reinforcement_count=int(t.reinforcement or 1),
                last_reinforced_at=t.last_activity.replace(tzinfo=None),
                memory_id=t.memory_id,
                evidence_total=t.evidence_total,
                recall_total=t.recall_total,
                last_recalled_at=t.last_recalled.replace(tzinfo=None),
            )
            for t in part
        ]
        await insert_reinforcement_rows(rows, ch=ch)
        statements += 1
    return statements


# The identity read of a batch: each (org, namespace, memory_id)'s keys, fold identity
# and write-time base. The totals view maps only `used` into used_count, so memory.ask's
# `used_cited` credit is summed here, beside run.retract_credit's compensations: their
# count, and the newest `credited_at` of a credit other than a recall that still counts,
# the memory's last activity beside its last recall. These read the credits inside the
# usage window (`usage.USAGE_WINDOW`); the totals keep their whole history.
IDENTITY_STATEMENT = f"""
        SELECT toString(m.memory_id) AS mid, m.org AS org, m.namespace AS namespace,
               m.agent AS agent, m.user_id AS user_id, m.memory_key AS memory_key,
               m.reinforcement_count AS reinforcement_count,
               coalesce(c.used_cited_total, 0) AS used_cited_total,
               coalesce(c.retractions, 0) AS retractions,
               coalesce(c.last_credited, toDateTime(0)) AS last_credited,
               -- the memory's own write: the clock of a retracted memory nothing else counts for
               m.last_reinforced_at AS written_at
        FROM (
            SELECT memory_id, org, namespace, agent, user_id, memory_key, reinforcement_count,
                   last_reinforced_at
            FROM loom.memory FINAL
            WHERE {_FOLD_SCOPE} AND tombstoned_at IS NULL
        ) AS m
        LEFT JOIN (
            SELECT org, namespace, memory_id,
                   sumIf(net, event_type = 'used_cited') AS used_cited_total,
                   sum(cancels) AS retractions,
                   maxIf(newest, net > 0) AS last_credited
            FROM (
                SELECT org, namespace, memory_id, event_type,
                       if((memory_id, event_type, credited_at)
                              IN (SELECT memory_id, event_type, credited_at
                                  FROM loom.memory_usage_events
                                  PREWHERE event_count < 0 OR ts > credited_at
                                  WHERE {_FOLD_SCOPE} AND {USAGE_WINDOW}),
                          credited_at,
                          toDateTime(0)) AS credit,
                       max(credited_at) AS newest,
                       sum(event_count) AS net, countIf(event_count < 0) AS cancels
                FROM loom.memory_usage_events
                -- Recalls, most of the events, are neither a credit nor a compensation, and
                -- their newest time is the totals' last_recalled, which the clock already takes.
                PREWHERE event_type != 'recall'
                WHERE {_FOLD_SCOPE} AND {USAGE_WINDOW}
                -- A credit time a compensation or a put-back names (a row other than a
                -- label) nets on its own, so a cancelled label adds no time, and counts
                -- only while it holds its label; any other event is never cancelled and
                -- sums once per memory and kind. The match is on the kind and the credit
                -- time alone: a user erasure rewrites a label's run and principal one part
                -- at a time, so a label and its compensation can differ there for a while.
                -- It leaves out org and namespace too: another scope's event of a shared id
                -- is at most netted on its own, which gives the same answer.
                GROUP BY org, namespace, memory_id, event_type, credit
                HAVING credit = toDateTime(0) OR {LABEL_KEPT}
            )
            GROUP BY org, namespace, memory_id
        ) AS c ON c.org = m.org AND c.namespace = m.namespace AND c.memory_id = m.memory_id
"""


# Past every `bumped_at` a DateTime holds: the cut of a batch that reaches the newest row.
NO_CUT = datetime(2106, 1, 1, tzinfo=UTC)

# Where a batch's pick ends: the stamp of the `lim`-th totals row from `pick_from` in the
# by_bumped projection's order, and the ClickHouse clock the batch reads at. An
# aggregate with no GROUP BY, so it always returns one row, even for no totals.
CUT_STATEMENT = """
SELECT count() AS n, max(b) AS last, now() AS read_at
FROM (SELECT bumped_at AS b FROM loom.memory_usage_totals
      WHERE bumped_at >= {pick_from:DateTime}
      ORDER BY bumped_at LIMIT {lim:UInt32})
"""

# The pick only chooses ids; the outer read sums every part row by key, so totals stay
# absolute (docs/architecture/clickhouse.md).
TOTALS_STATEMENT = """
SELECT org, namespace, toString(memory_id) AS mid,
       sum(recall_count)     AS recall_total,
       sum(evidence_count)   AS evidence_total,
       sum(used_count)       AS used_total,
       sum(harm_count)       AS harm_total,
       max(last_recalled_at) AS last_recalled,
       max(bumped_at)        AS bumped
FROM loom.memory_usage_totals
WHERE (org, namespace, memory_id) IN (
    SELECT org, namespace, memory_id FROM loom.memory_usage_totals
    WHERE bumped_at >= {pick_from:DateTime} AND bumped_at < {cut:DateTime})
GROUP BY org, namespace, memory_id
HAVING bumped < {cut:DateTime}
   AND (bumped, hex(SHA256(org)), hex(SHA256(namespace)), mid)
       > {after:Tuple(DateTime, String, String, String)}
ORDER BY bumped ASC, hex(SHA256(org)) ASC, hex(SHA256(namespace)) ASC, mid ASC
LIMIT {lim:UInt32}
"""


async def _batch_cut(ch: _CHClient, pick_from: datetime, lim: int) -> tuple[datetime, datetime]:
    """The batch's cut and its read time. The cut is the second after the `lim`-th totals
    row from `pick_from`, NO_CUT when fewer rows are left; the tie cursor pages a cut
    second that holds more than `lim` memories."""
    row = await ch.query_one(CUT_STATEMENT, params={"pick_from": pick_from, "lim": lim})
    if row is None:
        raise RuntimeError("usage fold: the cut statement returned no row")
    cut = NO_CUT
    if int(row["n"]) >= lim:
        cut = _utc(row["last"]) + timedelta(seconds=1)
    return cut, _utc(row["read_at"])


async def _fold_batch(
    ch: _CHClient,
    cfg: UsageFoldConfig,
    result: UsageFoldResult,
    after: _Cursor,
) -> _Cursor | None:
    """Fold one batch; return the cursor the next batch reads from, None when the pass
    has read every row past the watermark."""
    global _watermark
    # An org that is not active on this cell is not folded: the cursor passes its rows,
    # and a later bump folds their absolute totals. A shut gate folds nothing.
    refused = await org_registry.work_refused()
    if refused is None:
        return None
    lim = int(cfg.max_memories_per_pass)
    pick_from = max(_watermark + timedelta(seconds=1), after[0])
    cut, read_at = await _batch_cut(ch, pick_from, lim)
    # Every batch's read time counts, one that returns no rows too.
    result.read_floor = read_at if result.read_floor is None else min(result.read_floor, read_at)
    batch = await ch.query_all(
        TOTALS_STATEMENT,
        params={"pick_from": pick_from, "cut": cut, "after": after, "lim": lim},
    )
    result.candidates += len(batch)
    if batch:
        result.batches += 1
    rows = [r for r in batch if org_registry.takes_work(str(r["org"]), refused)]
    # Each store folds the batch whatever the other does: a failure of either holds the
    # watermark, and the next pass folds the batch into both again (a fixed point).
    pg_failure: Exception | None = None
    try:
        await _fold_postgres_counters(rows, cfg.write_chunk_rows)
    except Exception as e:  # noqa: BLE001 — ClickHouse still folds the batch; raised below
        log.warning("usage fold: postgres fold failed: %s", e)
        pg_failure = e

    # Resolve each (org, namespace, memory_id) to the keys holding it, with their
    # write-time reinforcement base, via loom.memory FINAL (loom.memory_reinforcement is
    # keyed by the identity tuple, not memory_id).
    by_id: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for keys in ch_params.chunks([_fold_key(r["org"], r["namespace"], r["mid"]) for r in rows]):
        for r in await ch.query_all(IDENTITY_STATEMENT, params=_scope_params(keys)):
            by_id.setdefault(_fold_key(r["org"], r["namespace"], r["mid"]), []).append(r)
    targets = _targets(rows, by_id)
    await _keep_own_resets(ch, targets)
    skipped = sum(_fold_key(r["org"], r["namespace"], r["mid"]) not in by_id for r in rows)
    result.skipped_no_memory += skipped

    if targets:
        result.statements += await _fold_reinforcement_rows(ch, targets, cfg.write_chunk_rows)
        result.folded += len(rows) - skipped
    if pg_failure is not None:
        raise pg_failure

    # The watermark moves only after every fold landed; `folded_to` is the last second
    # this batch read in full (a full batch's last second may have more ties).
    cursor: _Cursor | None = None
    folded_to = _watermark
    if len(batch) >= lim:
        cursor = max(
            (_utc(r["bumped"]), *_cursor_identity(r["org"], r["namespace"], r["mid"]))
            for r in batch
        )
        folded_to = cursor[0] - timedelta(seconds=1)
    elif cut < NO_CUT:
        cursor = (cut, "", "", "")
        folded_to = cut - timedelta(seconds=1)
    elif batch:
        folded_to = max(_utc(r["bumped"]) for r in batch) - timedelta(seconds=1)
    # A row no batch saw yet was stamped after the pass's earliest read less the lag.
    _watermark = max(UNIX_EPOCH, min(folded_to, result.read_floor - _visibility_lag()))
    return cursor


def _resume_text(after: _Cursor | None) -> str:
    """The cursor run_pass saves, which a new leader's cold start resumes from: `after`
    itself while the watermark is its boundary second (a second with more ties than one
    pass folds still moves on), else the watermark's next second, so the new leader
    re-reads the visibility window this process would."""
    if after is not None and _watermark == after[0] - timedelta(seconds=1):
        return json.dumps((after[0].isoformat(), *after[1:]))
    return json.dumps(((_watermark + timedelta(seconds=1)).isoformat(), "", "", ""))


def parse_saved_cursor(text: str) -> _Cursor | None:
    """The cursor a pass saved as `text`; None for none, or for a text cut short."""
    try:
        saved = json.loads(text or "[]")
        if isinstance(saved, list) and len(saved) == 4 and all(isinstance(v, str) for v in saved):
            at, org_hash, namespace_hash, mid = saved
            return _utc(datetime.fromisoformat(at)), org_hash, namespace_hash, mid
    except ValueError:
        pass
    return None


def _saved_cursor() -> _Cursor:
    """The cursor the last pass saved; the start of the totals when there is none (a
    truncated cursor restarts from the start)."""
    return parse_saved_cursor(pass_context.resume_cursor()) or _START


# ---------------------------------------------------------------- acted
#
# `recall` says a row was returned; `used` says the agent
# relied on it, and only memory.ask's citations and run.complete write it.
# `acted` is the server's own observation of reliance: a key a run was shown
# that the same run then rewrote (a new version, or a tombstone), named as
# the canonical of a `duplicate` row it wrote (a restatement under a run
# inserts, so the pointer exists), or superseded through a write. One
# statement per pass joins memory_exposures.returned_keys (the read side,
# keyed by run) to memory_versions(run_id) (the write side); the keys resolve to
# ids through newest_key_ids, the key→id funnel, one call per org.
# event_type is LowCardinality(String), so no DDL; the totals view ignores this
# kind, so ranking is untouched.
#
# The watermark is on the write's created_at, process-local like the fold's;
# on a cold start it is the last `acted` event's time (else a day back). The
# statement re-reads a lag window each pass, so an insert that became visible
# late is still credited. The pairs credited are committed to
# loom.usage_acted_credits before their events, so a new leader re-reading the
# window credits none of them twice (the in-process set covers a schema
# without that table).

# How far back a run's exposures are read for the writes of one pass: a
# session can be shown a key hours before it acts on it.
ACTED_EXPOSURE_LOOKBACK_SECONDS = 24 * 3600
# Writes are re-read this far behind the pass clock (async inserts, the
# events-stream flush) before the watermark moves past them.
ACTED_WRITE_LAG_SECONDS = 120

_acted_watermark: datetime = UNIX_EPOCH
_acted_watermark_derived: bool = False
# (org, namespace, run_id, key) of an acted write.
_Pair = tuple[str, str, str, str]
# The pairs credited inside the current lag window.
_acted_recent: set[_Pair] = set()
_credits_warned = False

ACTED_CREDITS_TABLE = "loom.usage_acted_credits"
ACTED_CREDITS_SQL = """
SELECT toString(pair_sha256) AS pair_sha256
FROM loom.usage_acted_credits
WHERE first_write > {since:DateTime}
"""

ACTED_STATEMENT = """
WITH
expk AS (
    SELECT org, namespace, run_id, k AS memory_key, min(ts) AS first_seen
    FROM loom.memory_exposures
    ARRAY JOIN returned_keys AS k
    WHERE ts > {since_exp:DateTime} AND run_id NOT IN ('-', '')
    GROUP BY org, namespace, run_id, k
),
w AS (
    SELECT org, namespace, run_id, agent, memory_key, toString(memory_id) AS mid,
           duplicate_of, created_at, tombstoned_at IS NOT NULL AS deleted
    FROM loom.memory_versions
    WHERE created_at > {since:DateTime} AND run_id NOT IN ('-', '')
      AND (org, namespace, run_id) IN (SELECT org, namespace, run_id FROM expk)
),
canon AS (
    SELECT org, namespace, toString(memory_id) AS mid, superseded_by, memory_key
    FROM loom.memory_versions
    WHERE (org, namespace) IN (SELECT org, namespace FROM w)
      AND (toString(memory_id) IN (SELECT duplicate_of FROM w WHERE duplicate_of != '')
           OR superseded_by IN (SELECT mid FROM w))
),
hits AS (
    SELECT w.org AS org, w.namespace AS namespace, w.run_id AS run_id,
           w.memory_key AS acted_key, if(w.deleted, 'deleted', 'revised') AS how,
           w.agent AS agent, w.created_at AS at
    FROM w
    INNER JOIN expk ON expk.org = w.org AND expk.namespace = w.namespace
                   AND expk.run_id = w.run_id AND expk.memory_key = w.memory_key
    WHERE w.created_at > expk.first_seen
    UNION ALL
    SELECT w.org, w.namespace, w.run_id, c.memory_key, 'duplicate_of', w.agent, w.created_at
    FROM w
    INNER JOIN canon AS c ON c.org = w.org AND c.namespace = w.namespace
                         AND c.mid = w.duplicate_of
    INNER JOIN expk ON expk.org = w.org AND expk.namespace = w.namespace
                   AND expk.run_id = w.run_id AND expk.memory_key = c.memory_key
    WHERE w.duplicate_of != '' AND w.created_at > expk.first_seen
    UNION ALL
    SELECT w.org, w.namespace, w.run_id, c.memory_key, 'superseded', w.agent, w.created_at
    FROM w
    INNER JOIN canon AS c ON c.org = w.org AND c.namespace = w.namespace
                         AND c.superseded_by = w.mid
    INNER JOIN expk ON expk.org = w.org AND expk.namespace = w.namespace
                   AND expk.run_id = w.run_id AND expk.memory_key = c.memory_key
    WHERE c.memory_key != w.memory_key AND w.created_at > expk.first_seen
)
SELECT h.org AS org, h.namespace AS namespace, h.run_id AS run_id,
       h.acted_key AS acted_key, any(h.how) AS how, any(h.agent) AS agent,
       min(h.at) AS first_write
FROM hits AS h
GROUP BY org, namespace, run_id, acted_key
ORDER BY first_write ASC
LIMIT {lim:UInt32}
"""


def current_acted_watermark() -> datetime:
    return _acted_watermark


async def _derive_acted_watermark(ch: _CHClient, now: datetime) -> datetime:
    """Cold start: just behind the last `acted` event ever emitted; a day back
    when none exists (nothing before this record was threaded)."""
    row = await ch.query_one(
        "SELECT max(ts) AS last FROM loom.memory_usage_events WHERE event_type = 'acted'"
    )
    last = _utc((row or {}).get("last"))
    if last <= UNIX_EPOCH:
        return now - timedelta(days=1)
    return last - timedelta(seconds=ACTED_WRITE_LAG_SECONDS)


def _warn_credits_once(what: str, e: BaseException) -> None:
    global _credits_warned
    if not _credits_warned:
        _credits_warned = True
        log.warning(
            "usage fold: %s %s failed (%s); `acted` dedup is process-local until it works",
            what,
            ACTED_CREDITS_TABLE,
            e,
        )


def _pair_sha256(pair: _Pair) -> str:
    """A credit mark names its (org, namespace, run, key) by hash only, so the
    table holds no memory content for the erasure saga to chase."""
    return hashlib.sha256("\x00".join(pair).encode()).hexdigest()


async def _lookup_org_ids(
    ch: _CHClient, pairs: Iterable[_Pair], pass_budget_s: float
) -> dict[str, list[dict[str, Any]]]:
    """The ids each org's keys resolve to, one lookup per org, none started once the lookups
    have run for a quarter of the pass's time budget. The orgs whose lookup failed are tried
    once more after the others; an org missing from the answer failed twice or was skipped
    when the budget ran out."""
    keys_by_org: dict[str, dict[str, set[str]]] = {}
    for org, ns, _run, key in pairs:
        keys_by_org.setdefault(org, {}).setdefault(ns, set()).add(key)
    deadline = time.monotonic() + pass_budget_s / 4
    ids: dict[str, list[dict[str, Any]]] = {}
    errors: dict[str, Exception] = {}

    async def look_up(orgs: Iterable[str]) -> list[str]:
        """Look each org up while the budget lasts; the orgs whose lookup failed."""
        failed = []
        for org in orgs:
            if time.monotonic() >= deadline:
                break
            pass_context.check_stop()
            try:
                ids[org] = await newest_key_ids(org, keys_by_org[org], ch=ch)
            except Exception as e:  # noqa: BLE001 — the fold goes on without this org's credits
                if not errors:  # an outage fails every org: one line, the counts below
                    log.warning("usage fold: acted id lookup failed for org %s: %s", org, e)
                errors[org] = e
                failed.append(org)
        return failed

    failed = await look_up(keys_by_org)
    failed_twice = await look_up(failed)
    for org in failed_twice:
        pass_context.note_failure(errors[org], "acted lookup")
    skipped = len(keys_by_org) - len(ids) - len(failed_twice)
    if skipped:
        spent = TimeoutError("acted lookups spent their share of the pass budget")
        pass_context.note_failure(spent, "acted lookup budget")
    if failed_twice or skipped:
        log.warning(
            "usage fold: acted pairs of %d of %d orgs left uncredited: %d failed twice, "
            "%d skipped when the budget ran out",
            len(failed_twice) + skipped,
            len(keys_by_org),
            len(failed_twice),
            skipped,
        )
    return ids


def _credits_to_give(
    pending: dict[tuple[str, str], list[tuple[_Pair, dict[str, Any]]]],
    ids_by_org: dict[str, list[dict[str, Any]]],
    taken: AbstractSet[str],
) -> tuple[list[dict[str, Any]], list[tuple[str, str, list[dict[str, Any]]]]]:
    """The credit marks to write and, per (org, agent), the ids its events carry: the
    pending pairs of the orgs whose lookup answered, less those some leader marked."""
    marks: list[dict[str, Any]] = []
    emits: list[tuple[str, str, list[dict[str, Any]]]] = []
    for (org, agent), bucket in pending.items():
        if org not in ids_by_org:
            continue
        ours = [(pair, mark) for pair, mark in bucket if mark["pair_sha256"] not in taken]
        keys = {(pair[1], pair[3]) for pair, _mark in ours}
        marks.extend(mark for _pair, mark in ours)
        ids = [r for r in ids_by_org[org] if (str(r["namespace"]), str(r["memory_key"])) in keys]
        emits.append((org, agent, ids))
    return marks, emits


async def _credited_pairs(ch: _CHClient, since: datetime) -> set[str]:
    """The pair hashes some leader already credited for writes past `since`. Read
    sequentially consistent: a new leader may reach a replica that has not seen
    the marks its predecessor committed."""
    from server.core.ch import sequential_reads

    try:
        with sequential_reads():
            rows = await ch.query_all(ACTED_CREDITS_SQL, params={"since": since})
    except Exception as e:  # noqa: BLE001 — a schema without the table falls back to memory
        _warn_credits_once("read of", e)
        return set()
    return {str(r["pair_sha256"]) for r in rows}


async def _record_credits(ch: _CHClient, marks: list[dict[str, Any]]) -> None:
    """Commit the credit marks before the (buffered) events: a leader that
    dies in between loses a credit rather than giving it twice."""
    try:
        await ch.insert(
            ACTED_CREDITS_TABLE,
            marks,
            settings={"async_insert": 0, "wait_for_async_insert": 1},
        )
    except Exception as e:  # noqa: BLE001 — the credit still goes out, deduped in-process
        _warn_credits_once("insert into", e)


async def acted_pass(
    ch: _CHClient,
    result: UsageFoldResult | None = None,
    *,
    pass_budget_s: float,
    now: datetime | None = None,
) -> UsageFoldResult:
    """Derive and emit this pass's `acted` events. One join statement, one key→id
    lookup per org (two for a failed one), none started once the lookups have run for a
    quarter of `pass_budget_s`, buffered inserts."""
    global _acted_watermark, _acted_watermark_derived, _acted_recent
    result = result or UsageFoldResult()
    now = now or datetime.now(UTC)
    started = time.monotonic()
    if not _acted_watermark_derived and _acted_watermark <= UNIX_EPOCH:
        _acted_watermark = await _derive_acted_watermark(ch, now)
        _acted_watermark_derived = True
        log.info("usage fold: acted watermark derived as %s", _acted_watermark.isoformat())
    # An org that is not active on this cell gets no credit: the watermark passes its rows.
    # A shut gate credits nothing and keeps the watermark.
    refused = await org_registry.work_refused()
    if refused is None:
        return result
    since = _acted_watermark
    rows = await ch.query_all(
        ACTED_STATEMENT,
        params={
            "since": since,
            "since_exp": since - timedelta(seconds=ACTED_EXPOSURE_LOOKBACK_SECONDS),
            "lim": settings.memory_usage_fold_acted_max_rows_per_pass,
        },
    )
    result.acted_candidates += len(rows)
    rows_taken = [r for r in rows if org_registry.takes_work(str(r["org"]), refused)]
    seen_now: set[_Pair] = set()
    # Per (org, agent): its pairs not credited by this process, each with its credit mark.
    pending: dict[tuple[str, str], list[tuple[_Pair, dict[str, Any]]]] = {}
    for r in rows_taken:
        pair = (str(r["org"]), str(r["namespace"]), str(r["run_id"]), str(r["acted_key"]))
        seen_now.add(pair)
        if pair in _acted_recent:
            continue
        mark = {
            "pair_sha256": _pair_sha256(pair),
            "first_write": _utc(r.get("first_write")).replace(tzinfo=None),
        }
        org_agent = (pair[0], str(r.get("agent") or ""))
        pending.setdefault(org_agent, []).append((pair, mark))
    new_pairs = [pair for bucket in pending.values() for pair, _mark in bucket]
    ids_by_org = await _lookup_org_ids(ch, new_pairs, pass_budget_s)
    # An org's pairs without ids stay unmarked for the next pass, which re-reads only past
    # the new watermark: ACTED_WRITE_LAG_SECONDS back, or a full page's last second if that
    # is earlier, or, once a page that one second fills is ACTED_WRITE_LAG_SECONDS old,
    # nothing of it. Its older pairs are lost.
    seen_now -= {pair for pair in new_pairs if pair[0] not in ids_by_org}
    # The marks are read after the lookups, so they also hold what a leader overlapping
    # this one marked meanwhile: those credits are its own.
    taken = await _credited_pairs(ch, since) if ids_by_org else set()
    marks, emits = _credits_to_give(pending, ids_by_org, taken)
    # A leader stopped during the lookups or the marks read writes no mark and no event: the
    # read's answer, empty when it fails, may predate a new leader's marks.
    pass_context.check_stop()
    if marks:
        await _record_credits(ch, marks)
    # A pass that stops between the marks and the events loses those credits.
    for org, agent, ids in emits:
        result.acted_emitted += await record_usage_for_rows(
            org, ids, event_type="acted", agent=agent, ch=ch
        )
    lagged = now - timedelta(seconds=ACTED_WRITE_LAG_SECONDS)
    if len(rows) >= settings.memory_usage_fold_acted_max_rows_per_pass:
        # Every pair before the last write's second is on the page; that second may be cut.
        # A page that one second fills moves past it once that second is
        # ACTED_WRITE_LAG_SECONDS old, leaving any more of its pairs uncredited.
        last_write = max(_utc(r.get("first_write")) for r in rows)
        cut = last_write - timedelta(seconds=1)
        lagged = min(lagged, cut if cut > since else last_write)
        if lagged == last_write:
            log.warning(
                "usage fold: a page of %d acted pairs all from the second at %s; any more in "
                "that second go uncredited (raise LOOM_MEMORY_USAGE_FOLD_ACTED_MAX_ROWS_PER_PASS)",
                settings.memory_usage_fold_acted_max_rows_per_pass,
                last_write.isoformat(),
            )
    _acted_watermark = max(since, lagged)
    _acted_recent = seen_now
    result.acted_ms = int((time.monotonic() - started) * 1000)
    return result


async def run_pass(
    cfg: UsageFoldConfig | None = None,
    ch: _CHClient | None = None,
) -> UsageFoldResult:
    """Fold batches from the saved cursor on, within the time budget."""
    global _watermark, _watermark_resumed
    cfg = cfg or UsageFoldConfig()
    result = UsageFoldResult(watermark=_watermark)
    started = time.monotonic()

    with record_pass("usage_fold") as rec:

        def _done(outcome: dict[str, Any]) -> UsageFoldResult:
            result.watermark = _watermark
            rec.outcome = {
                **outcome,
                "acted_candidates": result.acted_candidates,
                "acted_emitted": result.acted_emitted,
                "acted_ms": result.acted_ms,
            }
            return result

        if ch is None:
            from server.core.ch import get_client

            ch = get_client()

        # The `acted` derivation rides the same pass. It reads
        # its own tables and fails open — a broken join must not stop the
        # fold, and vice versa; a failed one makes the pass partial.
        try:
            await acted_pass(ch, result, pass_budget_s=cfg.pass_time_budget_seconds)
        except Exception as e:  # noqa: BLE001 — telemetry never stops the fold
            log.warning("usage fold: acted pass failed (non-fatal): %s", e)
            pass_context.note_failure(e, "acted")

        # A new leader starts where the last pass's saved cursor left off, and a saved
        # cursor behind this process's watermark (another leader's that stopped short of
        # it) takes the watermark back to it; a later one is skipped. A cursor at the
        # epoch (none saved, or N-1's over empty totals) saves no watermark, so it keeps
        # the one this process has.
        saved = _saved_cursor()
        if not _watermark_resumed or saved[0] - timedelta(seconds=1) <= _watermark:
            after = saved
            if saved[0] > UNIX_EPOCH:
                _watermark = saved[0] - timedelta(seconds=1)
        else:
            after = _START
        _watermark_resumed = True
        # Every cursor saved keeps the window: the supervisor writes the last one when
        # the pass ends, raises, is stopped or is cut at its deadline.
        pass_context.set_cursor(_resume_text(after))
        while True:
            pass_context.check_stop()
            cursor = await _fold_batch(ch, cfg, result, after)
            pass_context.set_cursor(_resume_text(cursor))
            if cursor is None:
                break
            after = cursor
            if time.monotonic() - started >= float(cfg.pass_time_budget_seconds):
                log.info("usage fold: time budget spent, resuming next pass")
                # A failed `acted` leg never stops the fold, so the fold keeps its pace.
                pass_context.mark_behind(despite_failures=True)
                break

        log.info(
            "usage fold pass: candidates=%d folded=%d skipped_no_memory=%d "
            "batches=%d statements=%d watermark=%s",
            result.candidates,
            result.folded,
            result.skipped_no_memory,
            result.batches,
            result.statements,
            _watermark.isoformat(),
        )
        return _done(
            {
                "candidates": result.candidates,
                "folded": result.folded,
                "skipped_no_memory": result.skipped_no_memory,
                "batches": result.batches,
                "statements": result.statements,
                "watermark": _watermark.isoformat(),
            }
        )


__all__ = [
    "ACTED_STATEMENT",
    "CUT_STATEMENT",
    "FOLDED_FOR_STATEMENT",
    "IDENTITY_STATEMENT",
    "NO_CUT",
    "TOTALS_STATEMENT",
    "UsageFoldConfig",
    "UsageFoldResult",
    "acted_pass",
    "current_acted_watermark",
    "current_watermark",
    "parse_saved_cursor",
    "reset_watermark",
    "run_pass",
]
