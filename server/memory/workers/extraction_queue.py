"""Replays deferred `memory.set_from_messages` requests.

`memory.set_from_messages(defer=true)` stores the raw request in
`loom.memory_extraction_queue` and returns in tens of milliseconds. This
worker claims the oldest pending rows, rebuilds the exact input and runs the
unchanged inline handler — LLM extraction, embedding, conflict surfacing,
blacklist, evidence and chunk projections — then rewrites the row `done`.
A failure goes back to `pending` with `attempts+1`, claimed again after a
backoff (15 s, 1, 5, then 30 minutes), until `max_attempts`, then `failed`
with `last_error` for `memory.extraction_status` to show. A model provider or
gateway that cannot be reached (no connection, a timeout, 502/503/504) spends
no attempt: the row waits the same backoff. On a deployment whose
`LOOM_LLM_PROVIDER` is `local`, a read timeout from that model server, and a
replay cancelled mid-way (the pass deadline, a shutdown), spend one: the
machine is too slow for that row, and a long capture would otherwise be
claimed again forever. A held call (the org switched off, the enqueuer's
identity refused, asked to wait or unread) or an org found with no room for a
memory before the model call marks the row `held` until the hold ends, no
attempt spent.

On by default: `defer` is opt-in per call, so an enabled worker with an
empty queue costs one indexed SELECT per interval and no LLM call. Turning
the worker off while callers defer strands their saves as `pending`.

Under the Postgres authority the requests are jobs (`server/core/jobs.py`). At its turn a
claimed job is renewed and its turn recorded, which finds a job an erasure or another claim
took since, and its content checked against the refusal policy; its replay then runs while
the job is held, and its ClickHouse writes stop before the lease an erasure waits out ends.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from typing import Any

import httpx

from server.core import jobs, org_quota, org_registry, pg, pg_lease
from server.core.errors import QuotaExceededError, caller_text
from server.llm.anthropic import CacheTtl, cache_ttl
from server.llm.gateway import GatewayUnavailable
from server.memory.app import extraction_queue as q
from server.memory.store import pg_extraction_jobs as pg_jobs
from server.memory.store.refusals import ErasureUnfinished, RefusalLocked
from server.observability import cost_accumulator
from server.workers.cost_event import emit_worker_cost_event_for
from server.workers.holds import hold_seconds
from server.workers.status import record_pass

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ExtractionQueueConfig:
    # Rows claimed per pass; each is one inline extraction (10–15 s).
    max_batches_per_pass: int = 8
    # A claim older than this is reclaimable (worker died mid-extraction).
    lease_seconds: int = 600
    # Attempts before a row is parked `failed`.
    max_attempts: int = 8
    # Test scoping under shared CH state; production runs unscoped.
    org_filter: str | None = None
    namespace_filter: str | None = None
    # Namespaces replayed at once. Within ONE namespace the claimed batches
    # run serially in session-date order, so a later session's extraction
    # sees the earlier sessions' facts in `existing_memories` (
    # on multi-session conversations, date-ordered ingest lifted multi-hop 57.1 → 62.4 against
    # four-way concurrent ingest of the same sessions). Across namespaces
    # nothing links, so they run in parallel for throughput.
    namespace_concurrency: int = 4
    # Cache lifetime the `anthropic` provider is asked for on a replay's system prompt.
    prompt_cache_ttl: CacheTtl = "1h"


@dataclass
class ExtractionQueueResult:
    done: list[dict[str, Any]] = field(default_factory=list)
    written_memories: int = 0
    failures: list[str] = field(default_factory=list)
    # Claimed rows marked `held`, no attempt spent: their org's model calls were switched
    # off, the enqueuer's identity was refused, asked to wait or unread, or the org was
    # found with no room for a memory before the model call.
    skipped: int = 0
    # Claimed rows put back with no attempt spent: the model provider or gateway
    # could not be reached.
    unreachable: int = 0
    # Requests dropped on their last day before the queue's TTL, still waiting.
    expired: int = 0
    # Requests of a switched-off org dropped after LOOM_MODEL_CALLS_OFF_MAX_WAIT_DAYS.
    dropped: int = 0
    # Under the Postgres authority: jobs deleted past the queue's TTL, and claimed jobs
    # whose turn came too late, taken by another claim or an erasure, or whose scope an
    # erasure holds, left to their lease.
    swept: int = 0
    left: int = 0

    @property
    def done_count(self) -> int:
        return len(self.done)


def _observation_key(row: dict[str, Any]) -> str:
    """The session date the request carried (ISO YYYY-MM-DD), '' when none.
    Read from the stored payload so the queue table needs no new column."""
    try:
        return str(json.loads(row.get("payload") or "{}").get("observation_date") or "")
    except (ValueError, TypeError, AttributeError):
        return ""


def order_within_namespace(
    rows: list[dict[str, Any]],
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """Group claimed rows by (org, namespace); order each group by the
    session date the caller supplied, then by enqueue time. Rows without a
    date sort first (their enqueue order is the only signal), so an undated
    batch never waits behind a dated one it may precede."""
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for r in rows:
        groups.setdefault((str(r.get("org") or ""), str(r.get("namespace") or "")), []).append(r)
    for key, group in groups.items():
        group.sort(key=lambda r: (_observation_key(r), r.get("enqueued_at") or 0))
        groups[key] = group
    return groups


# What a model provider or gateway that does not answer raises: no connection, a
# timeout, an answer cut off, no gateway token to be had.
_UNREACHABLE = (
    httpx.TimeoutException,
    httpx.NetworkError,
    httpx.RemoteProtocolError,
    httpx.ProxyError,
    GatewayUnavailable,
    TimeoutError,
)


def _local_provider() -> bool:
    from server.settings import settings

    return settings.llm_provider == "local"


def _local_server_timeout(e: BaseException) -> bool:
    """A read timeout from the `local` model server itself, not from a hosted model a
    per-job setting names."""
    from server.settings import settings

    if not (_local_provider() and isinstance(e, httpx.ReadTimeout)):
        return False
    try:
        url = e.request.url
    except RuntimeError:  # raised without its request: not known to be the local server
        return False
    # Under the local root as httpx sends it (lower-case host, no default port), so a
    # hosted model behind the same gateway host is not taken for it.
    root = str(httpx.URL(settings.local_llm_base_url.rstrip("/")))
    return str(url).startswith(root + "/")


def unreachable(e: BaseException) -> bool:
    """Whether a replay's failure is the model provider or gateway not answering
    (`_UNREACHABLE`, or a 502, 503 or 504): the row is not at fault, so it spends
    no attempt. A request it cannot make at all (a bad scheme) is not this, and
    neither is a model server on the operator's machine that ran out its read
    timeout: it answered too slowly for this row, which a retry does not change."""
    if _local_server_timeout(e):
        return False
    if isinstance(e, _UNREACHABLE):
        return True
    return isinstance(e, httpx.HTTPStatusError) and e.response.status_code in (502, 503, 504)


@contextmanager
def _billed_to(row: dict[str, Any]) -> Iterator[None]:
    """Write what one replay spent as a ledger row under its request's identity,
    however the replay ends. The accumulator is the row's own: namespaces replay at
    once, and one they shared would bill a tenant for another's calls."""
    started = time.monotonic()
    cost_accumulator.begin_op()
    try:
        yield
    finally:
        emit_worker_cost_event_for(
            org=str(row.get("org") or "-"),
            namespace=str(row.get("namespace") or "-"),
            agent=str(row.get("agent") or "-"),
            user_id=str(row.get("user_id") or "-"),
            session_id=str(row.get("session_id") or "-"),
            operation="worker.extraction_queue",
            started=started,
        )


def _config_from_settings() -> ExtractionQueueConfig:
    from server.settings import settings
    from server.workers.registry import pass_deadline_seconds

    deadline = pass_deadline_seconds("extraction_queue")
    return ExtractionQueueConfig(
        max_batches_per_pass=settings.extraction_queue_max_batches_per_pass,
        # Longer than a pass, whatever an override set: a shorter lease lets another
        # worker claim a batch this pass has not reached yet.
        lease_seconds=max(settings.extraction_queue_lease_seconds, int(deadline) + 60),
        max_attempts=settings.extraction_queue_max_attempts,
        namespace_concurrency=settings.extraction_queue_namespace_concurrency,
        prompt_cache_ttl=settings.extraction_queue_prompt_cache_ttl,
    )


class _NoRoom(QuotaExceededError):
    """QUOTA_EXCEEDED before the model call: the row is held with no attempt spent. A
    refusal after it (the extraction found more facts than the org has room for) spends
    an attempt like any other failure."""


async def _replay(row: dict[str, Any]) -> int:
    try:
        await org_quota.refuse(str(row.get("org") or ""), org_quota.MEMORIES, 1)
    except QuotaExceededError as e:
        raise _NoRoom(**e.extra) from e
    return await q.replay_row(row)


async def _claim(
    cfg: ExtractionQueueConfig, ch: Any, off: frozenset[str]
) -> tuple[list[dict[str, Any]], list[str]]:
    """The pass's rows, none of the switched-off orgs in `off` or of the orgs
    `org_registry.work_refused` lists, and that list; nothing while the cell gate is shut."""
    refused = await org_registry.work_refused()
    if refused is None:
        return [], []
    rows = await q.claim_batch(
        limit=cfg.max_batches_per_pass,
        lease_seconds=cfg.lease_seconds,
        ch=ch,
        org_filter=cfg.org_filter,
        namespace_filter=cfg.namespace_filter,
        exclude_orgs=off | set(refused),
    )
    return rows, refused


async def _run_job(
    row: dict[str, Any],
    replay: Callable[[dict[str, Any]], Awaitable[None]],
    result: ExtractionQueueResult,
    lease_seconds: int,
) -> None:
    """Under the Postgres authority, a claimed job at its turn, unless the turn came past its
    claim's deadline: renewed with its turn recorded, dropped if its content is now refused,
    else replayed while held. One a fence or another claim took, at its turn or during its
    replay, is left, and the group goes on to its next job."""
    job: jobs.Job = row[q.JOB_KEY]
    if time.monotonic() >= job.deadline:
        result.left += 1
        return
    try:
        row = {**row, q.JOB_KEY: await pg_jobs.take_turn(job, lease_seconds)}
        if await q.drop_refused(row):
            result.failures.append(f"{row['queue_id']}: {q.STATUS_FAILED}")
            return
        async with jobs.renewed(row[q.JOB_KEY], lease_seconds) as hold:
            with pg_lease.leased(hold.job.deadline):
                await replay({**row, q.HELD_KEY: hold})
    except (jobs.JobLost, RefusalLocked, ErasureUnfinished) as e:
        log.info("extraction job %s left to its lease: %s", row["queue_id"], e)
        result.left += 1


async def _spend_cancelled(row: dict[str, Any], max_attempts: int, ch: Any) -> None:
    """A cancelled replay's attempt spent. A job an erasure or another claim took meanwhile
    is left to them, and the cancel goes on."""
    with suppress(jobs.JobLost):
        await q.mark_error(row, error="cancelled", max_attempts=max_attempts, ch=ch)


async def _expire(cfg: ExtractionQueueConfig, ch: Any, result: ExtractionQueueResult) -> None:
    """Whatever still waits on its last day before the table's TTL is dropped with a
    record, never removed unseen; under the Postgres authority the jobs past the TTL are
    then deleted, as the table's TTL removes its rows."""
    result.expired = await q.drop_expiring(
        ch=ch, org_filter=cfg.org_filter, namespace_filter=cfg.namespace_filter
    )
    if pg.enabled():
        result.swept = await q.sweep_jobs()


def _outcome(claimed: int, result: ExtractionQueueResult) -> dict[str, Any]:
    """What the pass's status row reports; under the Postgres authority also the jobs
    swept past the TTL and those left to their lease."""
    outcome = {
        "claimed": claimed,
        "done": result.done_count,
        "written_memories": result.written_memories,
        "failed": len(result.failures),
        "skipped": result.skipped,
        "unreachable": result.unreachable,
        "dropped": result.dropped,
        "expired": result.expired,
    }
    if pg.enabled():
        outcome.update(swept=result.swept, left=result.left)
    return outcome


async def run_pass(cfg: ExtractionQueueConfig | None = None) -> ExtractionQueueResult:
    """One pass; the supervisor calls it with no config, which reads the
    `extraction_queue_*` settings at pass time."""
    from server.core.ch import get_client
    from server.llm import customer

    cfg = cfg or _config_from_settings()
    result = ExtractionQueueResult()
    ch = get_client()
    # What holds a replay with no attempt spent: switched off after the claim, the
    # switch unread, the enqueuer's identity refused, asked to wait or unread, or its org
    # with no room for a memory. Not `HOLDS`: a request naming no customer never will,
    # so it spends its attempts.
    held: tuple[type[Exception], ...] = (customer.SwitchUnread, *customer.GROUP_HOLDS, _NoRoom)

    async def _replay_one(row: dict[str, Any]) -> None:
        try:
            written = await _replay(row)
        except asyncio.CancelledError:
            # A replay cancelled mid-way (the pass deadline, a shutdown) on a local model
            # server spends an attempt, so a capture too long for the machine ends
            # `failed` instead of being claimed again each time its lease runs out.
            if _local_provider():
                await asyncio.shield(_spend_cancelled(row, cfg.max_attempts, ch))
            raise
        except held as e:
            # Held until the org is back on, the switch or identity is read, the
            # gateway's hold is over or a count shows room; the other rows, and other
            # identities', go on.
            await q.mark_held(row, reason=caller_text(e), seconds=hold_seconds(e), ch=ch)
            result.skipped += 1
            return
        except Exception as e:
            if unreachable(e):
                log.warning(
                    "extraction_queue: the model provider could not be reached for %s/%s "
                    "queue_id=%s (%s: %s); no attempt spent",
                    row.get("org"),
                    row.get("namespace"),
                    row.get("queue_id"),
                    type(e).__name__,
                    e,
                )
                await q.mark_unreachable(row, error=caller_text(e), ch=ch)
                result.unreachable += 1
                return
            log.exception(
                "extraction_queue replay failed for %s/%s queue_id=%s",
                row.get("org"),
                row.get("namespace"),
                row.get("queue_id"),
            )
            # last_error reaches memory.extraction_status readers: the error's kind,
            # or a Loom error's code and message. The text is in the log above.
            status = await q.mark_error(
                row, error=caller_text(e), max_attempts=cfg.max_attempts, ch=ch
            )
            result.failures.append(f"{row.get('queue_id')}: {status}")
            return
        await q.mark_done(row, written=written, ch=ch)
        result.done.append(
            {
                "org": row.get("org"),
                "namespace": row.get("namespace"),
                "queue_id": row.get("queue_id"),
                "messages": int(row.get("message_count") or 0),
                "written": written,
            }
        )
        result.written_memories += written

    sem = asyncio.Semaphore(max(1, int(cfg.namespace_concurrency)))

    async def _replay_group(group: list[dict[str, Any]], refused: list[str]) -> None:
        # Serial inside the namespace: the linking dependency runs this way.
        async with sem:
            # A refused row stays running under its claim's lease: due again once the
            # org is active.
            for row in org_registry.taken(group, refused, lambda r: str(r.get("org") or "")):
                # The next replay with the same system prompts can start more than
                # five minutes later.
                with _billed_to(row), cache_ttl(cfg.prompt_cache_ttl):
                    await (
                        _run_job(row, _replay_one, result, cfg.lease_seconds)
                        if pg.enabled()
                        else _replay_one(row)
                    )

    with record_pass("extraction_queue") as rec:
        # A switched-off org's requests stay pending until it is switched back
        # on, or until they have waited LOOM_MODEL_CALLS_OFF_MAX_WAIT_DAYS
        # since the org was switched off.
        off = await customer.switched_off_orgs()
        from server.settings import settings

        result.dropped = await q.drop_waiting(
            off,
            older_than_days=settings.model_calls_off_max_wait_days,
            ch=ch,
            org_filter=cfg.org_filter,
            namespace_filter=cfg.namespace_filter,
        )
        rows, refused = await _claim(cfg, ch, off)
        groups = order_within_namespace(rows)
        # A group can still raise (its mark_done / mark_error insert failing).
        # Wait for every group before failing the pass: a bare gather raises on
        # the first error and leaves the other namespaces replaying outside
        # the pass, into the next one, with their errors never retrieved.
        outcomes = await asyncio.gather(
            *(_replay_group(g, refused) for g in groups.values()), return_exceptions=True
        )
        errors = [o for o in outcomes if isinstance(o, BaseException)]
        for (org, ns), o in zip(groups, outcomes, strict=True):
            if isinstance(o, Exception):
                log.error("extraction_queue group %s/%s failed", org, ns, exc_info=o)
        if errors:
            raise errors[0]
        await _expire(cfg, ch, result)
        rec.outcome = _outcome(len(rows), result)

    if result.done_count or result.failures:
        log.info(
            "extraction_queue: %d batches done, %d memories, %d failed",
            result.done_count,
            result.written_memories,
            len(result.failures),
        )
    return result


__all__ = [
    "ExtractionQueueConfig",
    "ExtractionQueueResult",
    "order_within_namespace",
    "run_pass",
]
