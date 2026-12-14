"""The publish loop of the Postgres delivery pass: the rows of a Postgres head that a
`publish` job names, sent to the head's ClickHouse projection, for every publish kind
(docs/architecture/storage-layout.md, "Deliveries").

A `Publisher` is a job kind, the projection it fills and the read of the rows its jobs
name; the loop owns the rest. Each round takes every publisher in turn: it claims up to
`pg_delivery_batch_rows` of the kind's due jobs across orgs (`jobs.claim_spread`), sends
their rows under the earliest claimed lease in committed inserts of at most
`pg_publish_insert_rows` rows, and completes the round's jobs in one statement
(`jobs.complete_many`). Rounds repeat until none claimed a job or the pass's budget ends:
half of `pg_delivery_lease_seconds` from the pass's start, which the audit outbox before
the loop spends too.

A projection row is never given up: a resend leaves the highest version, so a failed send
retries its round's jobs with no attempts cap. When ClickHouse refused nothing (it is down,
or answered with a state that clears by itself) the publishers stop for the rest of the
pass and the round's jobs are due again after `pg_delivery_interval_seconds`; any other
failure retries them after a backoff doubling from that interval up to 300 s, and the loop
goes on with the next publisher. A job whose token moved (an erasure's fence cancelled it)
is left as it is by both the completion and the retry.
"""

from __future__ import annotations

import logging
import time
from collections.abc import AsyncIterator, Callable, Hashable, Sequence
from dataclasses import dataclass
from typing import Any

from server.core import ch, ch_errors, ch_writes, jobs, org_registry, pg_lease
from server.core.ch_names import split_table
from server.core.error_summary import error_summary
from server.core.schema.table_rebuild import key_columns
from server.settings import settings
from server.workers import pass_context

log = logging.getLogger(__name__)

# Seam for the tests: the budget's clock.
_clock = time.monotonic

# not a setting: the ceiling of a refused round's backoff, as long as a slow delivery waits
_MAX_BACKOFF_S = 300.0

# Each projection's partition key, as its top-level expressions, read once per process: none
# for a table without one, whose inserts are never split.
_partition_keys: dict[str, list[str]] = {}

# The last org each kind's claims walked, kept across passes so that successive claims
# reach every org with due jobs, not only the first ones of each pass.
_after: dict[str, str] = {}


@dataclass(frozen=True)
class Publisher:
    # The job kind it claims.
    kind: str
    # The ClickHouse projection its rows go to.
    table: str
    # (jobs, page) -> pages of at most `page` projection rows, each at its head's version;
    # an id with no head gives no row.
    rows: Callable[[Sequence[jobs.Job], int], AsyncIterator[list[dict[str, Any]]]]
    # A row's partition as the projection's partition key computes it, for a key that is
    # an expression; None when the key is columns of the row.
    partition: Callable[[dict[str, Any]], Hashable] | None = None


@dataclass
class PublishRun:
    claimed: int = 0
    completed: int = 0
    # Jobs released for a retry.
    retried: int = 0


def budget_end() -> float:
    """When a delivery pass that starts now starts no more rounds: half a delivery lease
    on, on `_clock`."""
    return _clock() + settings.pg_delivery_lease_seconds / 2


async def run(publishers: Sequence[Publisher], *, until: float) -> PublishRun:
    """Rounds over `publishers` until none claims a job, ClickHouse refuses nothing, or the
    clock passes `until`. Nothing is claimed while the cell gate is shut, nor from an org
    `org_registry.work_refused` leaves out."""
    result = PublishRun()
    if not publishers:
        return result
    refused = await org_registry.work_refused()
    if refused is None:
        return result
    while _clock() < until:
        pass_context.check_stop()
        claimed = 0
        for publisher in publishers:
            if _clock() >= until:
                break
            batch = await _claim(publisher, refused)
            if not batch:
                continue
            claimed += len(batch)
            result.claimed += len(batch)
            if not await _publish(publisher, batch, result):
                return result
        if not claimed:
            break
    return result


async def _claim(publisher: Publisher, refused: Sequence[str]) -> list[jobs.Job]:
    """Up to a batch of the kind's due jobs, claimed again from the last org walked while
    the batch has room and the last claim took a job."""
    limit = settings.pg_delivery_batch_rows
    batch: list[jobs.Job] = []
    while len(batch) < limit:
        org, taken = await jobs.claim_spread(
            publisher.kind,
            limit=limit - len(batch),
            lease_s=settings.pg_delivery_lease_seconds,
            after=_after.get(publisher.kind),
            refused=refused,
        )
        if org is not None:
            _after[publisher.kind] = org
        if not taken:
            break
        batch += taken
    return batch


async def _publish(publisher: Publisher, batch: list[jobs.Job], result: PublishRun) -> bool:
    """Send the batch's rows and end its jobs; False when ClickHouse refused nothing."""
    try:
        with pg_lease.leased(min(job.deadline for job in batch)):
            async for rows in publisher.rows(batch, settings.pg_publish_insert_rows):
                await _insert(publisher, rows)
    except Exception as e:  # noqa: BLE001 — a failed send retries its jobs, never drops them
        error = error_summary(e)
        stops = await _refused_nothing(e)
        if stops:
            delays = [float(settings.pg_delivery_interval_seconds)] * len(batch)
        else:
            delays = [_backoff(job.attempts) for job in batch]
        log.warning("pg_delivery: %d %s jobs not sent: %s", len(batch), publisher.kind, error)
        result.retried += await jobs.fail_many(batch, error, delays)
        return not stops
    result.completed += await jobs.complete_many(batch)
    return True


async def _refused_nothing(e: BaseException) -> bool:
    """ClickHouse refused nothing, or the send ran out of its lease before it reached
    ClickHouse: the same rows land later."""
    if isinstance(e, pg_lease.PublicationPending | ch.LateSendError):
        return True
    return await ch_errors.refused_nothing(e, probe=True)


def _backoff(attempts: int) -> float:
    """A refused job's wait: the delivery interval, doubled at each claim it has had."""
    return min(settings.pg_delivery_interval_seconds * 2.0 ** max(attempts - 1, 0), _MAX_BACKOFF_S)


async def _insert(publisher: Publisher, rows: list[dict[str, Any]]) -> None:
    """One committed insert of `rows`, split into blocks of at most 100 partitions when the
    live table has a partition key the loop can compute for a row: the publisher's
    `partition`, or the key's columns. Unsplit otherwise, as ClickHouse takes it."""
    if not rows:
        return
    key = await _partition_key(publisher.table)
    blocks = [rows]
    if key and publisher.partition is not None:
        blocks = ch_writes.partition_blocks(rows, publisher.partition)
    elif key and all(c in rows[0] for c in key):
        blocks = ch_writes.partition_blocks(rows, lambda row: tuple(row[c] for c in key))
    client = ch.get_client()
    for block in blocks:
        await client.insert(publisher.table, block, settings=ch_writes.committed_insert_settings())


async def _partition_key(table: str) -> list[str]:
    if table not in _partition_keys:
        db, name = split_table(table)
        row = await ch.get_client().query_one(
            "SELECT partition_key FROM system.tables WHERE database = {db:String} "
            "AND name = {t:String}",
            params={"db": db, "t": name},
        )
        _partition_keys[table] = key_columns(str((row or {}).get("partition_key") or ""))
    return _partition_keys[table]
