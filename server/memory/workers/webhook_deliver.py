"""Memory webhooks: POST the outbox's due events to their webhooks.

The write paths leave one loom.memory_webhook_outbox row per (event, webhook)
(server/memory/app/webhooks.py), and nothing rewrites it. Each pass:

- marks dead, in one statement each, the events of webhooks removed in the
  last few pass deadlines (`_removal_window`), the events that waited
  `SECRET_DEADLINE` for a usable secret, and those a receiver did not take
  within `DELIVERY_DEADLINE`;
- takes the due events of the webhooks it can send to (registered, with a
  usable secret, not cooling down) in turns: every webhook's oldest first, then
  every webhook's second, at most `memory_webhook_posts_per_webhook` of each
  and `memory_webhook_max_posts_per_pass` in all;
- leases them (an attempt row whose `next_attempt_at` is the lease's end, so an
  overlapping copy of the pass passes over them), then POSTs them,
  `memory_webhook_deliver_concurrency` at a time and one at a time per
  webhook, so a slow receiver holds one slot. Before each POST it checks the
  webhook's cooldown, that it was not removed since the pass began, and the
  key's history. Each body is signed as the task
  webhooks' are (`server.core.webhooks`);
- appends every outcome to loom.memory_webhook_attempts in one insert:
  `delivered` on a 2xx, else `pending` with backoff until
  `memory_webhook_max_attempts` marks it `dead`.

An attempt row holds the event id and counters only, so an erasure that
deletes an event's outbox row while a pass is in flight leaves nothing a later
pass can send. A pass skips (marks dead) an event whose key has no history left
in loom.memory_versions: an erasure removed it, possibly one run by an older
build that does not know the outbox. `webhook-id` is the event id: a repeat of
an event (two overlapping passes, a retry) carries the same id and the receiver
drops it.

Under the Postgres authority each event is a job (`server/memory/store/pg_webhook_jobs.py`)
and a pass reads neither outbox table. It gives up the events of removed, unsecured and
late webhooks in one statement each and deletes those enqueued 3 days ago, then claims
the oldest due event of each webhook it can send to (`jobs.claim_keys`, which never reads
the events of a webhook it does not name), at most `memory_webhook_max_posts_per_pass`.
Each webhook is served in turn, its event renewed when its turn comes and checked as
above, then POSTed and ended in one transaction with its counted attempts and last HTTP
status; then the webhook's next event is claimed, up to
`memory_webhook_posts_per_webhook`. A wait, a check error or the budget's end spends no
counted attempt: an unfinished event keeps its lease and goes again once it ends.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import httpx

from server.core import jobs, org_registry, pg
from server.core import webhooks as signed
from server.core.datetimes import naive_utc_now
from server.core.ttl_cache import TtlCache
from server.core.webhook_secrets import webhook_secret_org_prefix
from server.memory.app.webhooks import url_schemes
from server.memory.domain.webhook_events import backoff_seconds, event_body
from server.memory.store import pg_webhook_jobs as pg_hooks
from server.memory.store import webhooks as store
from server.memory.store.rows import next_version
from server.settings import settings
from server.settings.catalog import parse_backoff_steps
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

# Events still waiting this long are marked dead before the outbox's TTL drops them, so
# webhook.deliveries says why: for a usable secret, and for a receiver to take them (a
# receiver that is down, or one whose backlog never reached its turn).
# memory_webhook_max_attempts lets an operator give up sooner.
# not a setting: derived from the tables' 3-day TTL (store.KEEP_DAYS)
SECRET_DEADLINE = timedelta(days=store.KEEP_DAYS) - timedelta(hours=12)
# not a setting: derived from the tables' 3-day TTL (store.KEEP_DAYS)
DELIVERY_DEADLINE = timedelta(days=store.KEEP_DAYS) - timedelta(hours=6)
USER_AGENT = "loom-memory-webhook/1"
REMOVED = "the webhook was removed"
# Under the Postgres authority, events a pass deletes once enqueued 3 days ago.
_SWEEP_PER_PASS = 1000  # not a setting: the rest are deleted on the next passes


def _post_budget_seconds() -> float:
    """Seconds after the pass starts that POSTs may run: every POST waiting its full ack
    deadline, capped memory_webhook_deliver_reserve_seconds short of the pass deadline."""
    posts_per_slot = (
        settings.memory_webhook_max_posts_per_pass / settings.memory_webhook_deliver_concurrency
    )
    posts_in_a_row = max(posts_per_slot, settings.memory_webhook_posts_per_webhook)
    every_post_waits = posts_in_a_row * settings.memory_webhook_ack_timeout_seconds
    max_pass = settings.memory_webhook_deliver_max_pass_seconds
    return min(every_post_waits, max_pass - settings.memory_webhook_deliver_reserve_seconds)


def _lease_seconds() -> float:
    """How long a leased event is passed over by another copy of the pass: past the
    pass deadline, so a crashed pass's events come back."""
    return (
        settings.memory_webhook_deliver_max_pass_seconds
        + settings.memory_webhook_lease_margin_seconds
    )


def _removal_window() -> timedelta:
    """How long after a webhook.remove a pass still marks the webhook's events dead:
    several leases, so a pass that fails or runs late is caught up by the next. An
    event of a removed webhook is never due, so after the window it waits for the TTL
    at no cost instead of a statement over all its events every pass."""
    leases = settings.memory_webhook_removal_window_leases
    return timedelta(seconds=leases * _lease_seconds())


@dataclass
class _Health:
    failures: int = 0
    cooldown: int = 0
    until: datetime | None = None


# Per webhook, in this process only (best effort: a restart or another leader
# starts afresh, which costs a few more failed POSTs).
_health: TtlCache[str, _Health] = TtlCache(math.inf, name="memory.webhook_health", maxsize=10_000)

# Secret refs already reported as not usable: said once each, not on every pass.
_warned_missing_secret: set[str] = set()


def _warn_missing_secret(org: str, ref: str) -> None:
    if ref in _warned_missing_secret:
        return
    _warned_missing_secret.add(ref)
    log.warning(
        "memory webhook: no usable secret in env %r (unset, or a whsec_ value that is empty "
        "or not base64; the name must start %s); its events wait",
        ref,
        webhook_secret_org_prefix(org),
    )


def _cooling_until(webhook_id: str) -> datetime | None:
    h = _health.get(webhook_id)
    if h is None or h.until is None or naive_utc_now() >= h.until:
        return None
    return h.until


def _note_post(webhook_id: str, ok: bool) -> None:
    """A POST's outcome on the webhook's health."""
    if ok:
        _health.pop(webhook_id, None)
        return
    h = _health.get(webhook_id)
    if h is None:
        h = _Health()
        _health.put(webhook_id, h)
    h.failures += 1
    if h.failures >= settings.memory_webhook_failures_before_cooldown:
        h.cooldown = min(
            h.cooldown * 2 or settings.memory_webhook_cooldown_seconds,
            settings.memory_webhook_max_cooldown_seconds,
        )
        h.until = naive_utc_now() + timedelta(seconds=h.cooldown)


@dataclass(frozen=True)
class DeliverResult:
    delivered: int = 0
    failed: int = 0
    dead: int = 0
    # Webhooks passed over: no usable secret yet, or cooling down.
    waiting: int = 0

    @property
    def total(self) -> int:
        return self.delivered + self.failed + self.dead


def _attempt_row(
    event_id: str,
    *,
    status: str,
    attempts: int,
    next_attempt_at: datetime | None = None,
    last_status: int = 0,
    last_error: str = "",
) -> dict[str, Any]:
    """An attempt row recorded now; next_attempt_at defaults to now (a settled event)."""
    now = naive_utc_now()
    return {
        "event_id": event_id,
        "status": status,
        "attempts": attempts,
        "next_attempt_at": next_attempt_at or now,
        "last_status": last_status,
        "last_error": last_error[:512],
        "recorded_at": now,
        "version": next_version(),
    }


def _retry_after(attempts: int) -> float:
    """Seconds until the next try after `attempts` failed POSTs."""
    return backoff_seconds(
        attempts,
        parse_backoff_steps(settings.memory_webhook_backoff_steps_seconds),
        settings.memory_webhook_max_backoff_seconds,
    )


def _outcome(row: Mapping[str, Any], delivery: signed.Delivery) -> dict[str, Any]:
    """The attempt row after one POST; a retry is due a backoff after the failure."""
    attempts = int(row["attempts"]) + 1
    next_at = None
    if delivery.ok:
        status = "delivered"
    elif attempts >= settings.memory_webhook_max_attempts:
        status = "dead"
    else:
        status = "pending"
        next_at = naive_utc_now() + timedelta(seconds=_retry_after(attempts))
    return _attempt_row(
        str(row["event_id"]),
        status=status,
        attempts=attempts,
        next_attempt_at=next_at,
        last_status=delivery.status,
        last_error=delivery.error,
    )


async def _post(
    transport: httpx.AsyncBaseTransport | None,
    row: Mapping[str, Any],
    url: str,
    secret: bytes,
) -> signed.Delivery:
    body = event_body(row)
    headers = signed.signed_headers(
        secret,
        msg_id=str(row["event_id"]),
        timestamp=int(time.time()),
        body=body,
        user_agent=USER_AGENT,
    )
    try:
        return await signed.post(
            transport,
            url,
            headers,
            body,
            schemes=url_schemes(),
            private_hosts=settings.memory_webhook_private_host_set(),
            ack_timeout_seconds=settings.memory_webhook_ack_timeout_seconds,
        )
    except Exception as e:  # noqa: BLE001 — one event's bad URL must not stop the rest
        return signed.Delivery(0, type(e).__name__)


def _key(row: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(str(row[c]) for c in store.KEY_COLS)


def _hook(row: Mapping[str, Any]) -> store.Hook:
    return (str(row["org"]), str(row["namespace"]), str(row["webhook_id"]))


def _wait_row(row: Mapping[str, Any], *, until: datetime, why: str) -> dict[str, Any]:
    """An event passed over, its attempts uncounted, until `until`; the receiver's
    last status stays and `why` is the error."""
    return _attempt_row(
        str(row["event_id"]),
        status="pending",
        attempts=int(row["attempts"]),
        next_attempt_at=until,
        last_status=int(row["last_status"]),
        last_error=why,
    )


def _dead_row(row: Mapping[str, Any], why: str) -> dict[str, Any]:
    """An event given up without a POST; the receiver's last status stays."""
    return _attempt_row(
        str(row["event_id"]),
        status="dead",
        attempts=int(row["attempts"]),
        last_status=int(row["last_status"]),
        last_error=why,
    )


async def _skip(row: Mapping[str, Any], started: datetime) -> tuple[str, datetime | None] | None:
    """Why `row` is not POSTed now and until when it waits, None when it is given up (a
    cooldown wait, a webhook removed since the pass `started`, an erased key); None to
    send it."""
    until = _cooling_until(str(row["webhook_id"]))
    if until is not None:  # failed its last POSTs earlier in this pass
        return "the webhook is cooling down", until
    # The pass read the registrations once; a webhook.remove since then stops its sends.
    if await store.webhook_removed_since(_hook(row), started):
        return REMOVED, None
    # memory.erased names no key; any other event names the memory it is about.
    # Read right before the POST: only an erasure during the POST can let it out.
    if row["memory_key"] and not await store.keys_with_history([_key(row)]):
        return "the memory was erased", None
    return None


async def _skip_row(row: Mapping[str, Any], started: datetime) -> dict[str, Any] | None:
    """The attempt row to record instead of a POST (`_skip`), or None to send it."""
    skip = await _skip(row, started)
    if skip is None:
        return None
    why, until = skip
    return _dead_row(row, why) if until is None else _wait_row(row, until=until, why=why)


async def _send(
    transport: httpx.AsyncBaseTransport | None,
    due: list[dict[str, Any]],
    urls: Mapping[store.Hook, str],
    secrets: Mapping[store.Hook, bytes],
    deadline: float,
    started: datetime,
) -> tuple[list[dict[str, Any]], int]:
    """POST the leased `due` events: memory_webhook_deliver_concurrency at a time,
    one at a time per webhook, until `deadline` (event-loop time); the pass read the
    registrations at `started`. Returns the attempt rows of the events that finished
    (recorded even when the budget or an error cut the pass) and the number of POSTs
    that failed and will be retried."""
    slots = asyncio.Semaphore(settings.memory_webhook_deliver_concurrency)
    finished: list[dict[str, Any]] = []
    failed = 0

    async def one(row: Mapping[str, Any]) -> None:
        """One event: checked once it holds a slot, then POSTed or passed over."""
        nonlocal failed
        hook = _hook(row)
        async with slots:
            try:
                skipped = await _skip_row(row, started)
            except Exception as e:  # noqa: BLE001 — one event's check must not stop the pass
                # It keeps its lease and goes again once the lease ends.
                log.warning(
                    "memory_webhook_deliver: %s not checked before its POST: %s",
                    row["event_id"],
                    e,
                )
                pass_context.note_failure(e, "pre-send check")
                return
            if skipped is not None:
                finished.append(skipped)
                return
            delivery = await _post(transport, row, urls[hook], secrets[hook])
        _note_post(str(row["webhook_id"]), delivery.ok)
        outcome = _outcome(row, delivery)
        finished.append(outcome)
        if outcome["status"] == "pending":
            failed += 1

    async def in_turn(rows: list[Mapping[str, Any]]) -> None:
        """A webhook's events one after another: one POST in flight per webhook."""
        for row in rows:
            await one(row)

    by_hook: dict[store.Hook, list[Mapping[str, Any]]] = {}
    for row in due:
        by_hook.setdefault(_hook(row), []).append(row)
    try:
        # A task group: an error in one webhook's turn cancels the others' before
        # the pass returns, so no POST outlives the pass.
        async with asyncio.timeout_at(deadline), asyncio.TaskGroup() as group:
            for rows in by_hook.values():
                group.create_task(in_turn(rows))
    except TimeoutError:
        # The unfinished keep their lease and go again once it ends, under the same ids.
        log.info("memory_webhook_deliver: %d of %d finished in the budget", len(finished), len(due))
    finally:
        # One insert per pass, whatever ended it: receivers drop a re-send of an id.
        await store.insert_attempts(finished)
    return finished, failed


async def deliver_once(
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    env: Mapping[str, str] | None = None,
    org: str = "",
    namespace: str = "",
) -> DeliverResult:
    """One pass over the due events. `transport` replaces the network, `env` the
    environment the secrets are read from, and `org` / `namespace` narrow the pass
    (tests). Every time comes from `naive_utc_now()`, read when it is needed."""
    # Counted from the start of the pass: the reads below come out of the POST budget.
    deadline = asyncio.get_running_loop().time() + _post_budget_seconds()
    now = naive_utc_now()
    since = now - timedelta(days=store.KEEP_DAYS)

    def mine(hook: store.Hook) -> bool:
        return (not org or hook[0] == org) and (not namespace or hook[1] == namespace)

    # A webhook of an org that is not active on this cell sends nothing and marks nothing
    # dead: its events wait. A shut cell gate takes none.
    refused = await org_registry.work_refused()
    live = [
        h
        for h in await store.live_webhooks()
        if mine(_hook(h)) and org_registry.takes_work(str(h["org"]), refused)
    ]
    secrets = {_hook(h): signed.read_secret(str(h["org"]), str(h["secret_ref"]), env) for h in live}
    urls = {_hook(h): str(h["url"]) for h in live}
    usable = {k: s for k, s in secrets.items() if s is not None}
    unsecured = []
    for h in live:
        if secrets[_hook(h)] is None:
            unsecured.append(_hook(h))
            _warn_missing_secret(str(h["org"]), str(h["secret_ref"]))
    sendable = [
        (hook_org, hook_ns, webhook_id)
        for hook_org, hook_ns, webhook_id in usable
        if _cooling_until(webhook_id) is None
    ]

    removed = [h for h in await store.removed_webhooks(now - _removal_window()) if mine(h)]
    waiting = len(live) - len(sendable)
    if pg.enabled():
        ended = await _deliver_jobs(
            transport,
            removed=removed,
            unsecured=unsecured,
            usable=list(usable),
            sendable=sendable,
            urls=urls,
            secrets=usable,
            refused=refused or (),
            deadline=deadline,
            started=now,
        )
        return DeliverResult(
            delivered=ended["delivered"],
            failed=ended["pending"],
            dead=ended["dead"] + ended[REMOVED],
            waiting=waiting,
        )
    await store.mark_dead(
        now, since=since, hooks=removed, reason="the webhook was removed", version=next_version()
    )
    await store.mark_dead(
        now,
        since=since,
        hooks=unsecured,
        reason="no usable secret",
        before=now - SECRET_DEADLINE,
        version=next_version(),
    )
    await store.mark_dead(
        now,
        since=since,
        hooks=list(usable),
        reason="not delivered in time",
        before=now - DELIVERY_DEADLINE,
        version=next_version(),
    )
    due = await store.due_events(
        now,
        since=since,
        hooks=sendable,
        per_webhook=settings.memory_webhook_posts_per_webhook,
        limit=settings.memory_webhook_max_posts_per_pass,
    )
    if not due:
        return DeliverResult(waiting=waiting)
    lease_end = naive_utc_now() + timedelta(seconds=_lease_seconds())
    await store.insert_attempts(
        [
            # A lease keeps the last attempt's status and error for webhook.deliveries.
            _attempt_row(
                str(r["event_id"]),
                status="leased",
                attempts=int(r["attempts"]),
                next_attempt_at=lease_end,
                last_status=int(r["last_status"]),
                last_error=str(r["last_error"]),
            )
            for r in due
        ]
    )
    finished, failed = await _send(transport, due, urls, usable, deadline, now)
    return DeliverResult(
        delivered=sum(out["status"] == "delivered" for out in finished),
        failed=failed,
        dead=sum(out["status"] == "dead" for out in finished),
        waiting=waiting,
    )


async def _deliver_jobs(
    transport: httpx.AsyncBaseTransport | None,
    *,
    removed: list[store.Hook],
    unsecured: list[store.Hook],
    usable: list[store.Hook],
    sendable: list[store.Hook],
    urls: Mapping[store.Hook, str],
    secrets: Mapping[store.Hook, bytes],
    refused: Sequence[str],
    deadline: float,
    started: datetime,
) -> Counter[str]:
    """One pass under the Postgres authority (the module's docstring); returns how many
    of its events ended each way (`_run_job`)."""
    await pg_hooks.give_up(removed, REMOVED)
    await pg_hooks.give_up(
        unsecured, "no usable secret", older_than_s=SECRET_DEADLINE.total_seconds()
    )
    await pg_hooks.give_up(
        usable, "not delivered in time", older_than_s=DELIVERY_DEADLINE.total_seconds()
    )
    keep_s = timedelta(days=store.KEEP_DAYS).total_seconds()
    await jobs.sweep_enqueued(pg_hooks.KIND, keep_s, limit=_SWEEP_PER_PASS)
    hooks = {(org, webhook_id): (org, ns, webhook_id) for org, ns, webhook_id in sendable}
    lease_s = _lease_seconds()
    heads = await jobs.claim_keys(
        pg_hooks.KIND,
        list(hooks),
        limit=settings.memory_webhook_max_posts_per_pass,
        lease_s=lease_s,
        refused=refused,
    )
    claimed = len(heads)
    slots = asyncio.Semaphore(settings.memory_webhook_deliver_concurrency)
    ended: Counter[str] = Counter()

    async def in_turn(job: jobs.Job) -> None:
        """A webhook's events one after another, each claimed once the last ended."""
        nonlocal claimed
        key = (job.org, str(job.payload["webhook_id"]))
        taken = 1
        while True:
            async with slots:
                how = await _run_job(transport, job, hooks[key], urls, secrets, started)
            ended[how] += 1
            more = (
                how != REMOVED
                and _cooling_until(key[1]) is None
                and taken < settings.memory_webhook_posts_per_webhook
                and claimed < settings.memory_webhook_max_posts_per_pass
                and asyncio.get_running_loop().time() < deadline
            )
            if not more:
                return
            claimed += 1  # held while the claim runs, so no two turns overshoot the pass
            nexts = await jobs.claim_keys(
                pg_hooks.KIND, [key], limit=1, lease_s=lease_s, refused=refused
            )
            if not nexts:
                claimed -= 1
                return
            job, taken = nexts[0], taken + 1

    try:
        # A task group: an error in one webhook's turn cancels the others' before the pass
        # returns, so no POST outlives the pass.
        async with asyncio.timeout_at(deadline), asyncio.TaskGroup() as group:
            for head in heads:
                group.create_task(in_turn(head))
    except TimeoutError:
        # The unfinished keep their lease and go again once it ends, under the same ids.
        log.info("memory_webhook_deliver: %d of %d ended in the budget", ended.total(), claimed)
    return ended


async def _run_job(
    transport: httpx.AsyncBaseTransport | None,
    job: jobs.Job,
    hook: store.Hook,
    urls: Mapping[store.Hook, str],
    secrets: Mapping[store.Hook, bytes],
    started: datetime,
) -> str:
    """One claimed event at its turn: renewed, so one an erasure or another claim took
    while it waited is not sent and its lease outlasts the POST (bounded by the ack
    timeout); checked; then POSTed and ended. Returns how it ended: "delivered",
    "pending" (a failed POST, retried after its backoff), "dead", `REMOVED`, "waiting" (a
    cooldown, no attempt counted), "left" (a check failed: it keeps its lease and goes
    again once the lease ends) or "lost" (another holds it)."""
    try:
        job = await jobs.renew(job, _lease_seconds())
        row = pg_hooks.event_row(job)
        try:
            skip = await _skip(row, started)
        except Exception as e:  # noqa: BLE001 — one event's check must not stop the pass
            log.warning(
                "memory_webhook_deliver: %s not checked before its POST: %s", row["event_id"], e
            )
            pass_context.note_failure(e, "pre-send check")
            return "left"
        if skip is not None:
            why, until = skip
            if until is None:
                await jobs.fail(job, why)
                return REMOVED if why == REMOVED else "dead"
            wait = max(0.0, (until - naive_utc_now()).total_seconds())
            await jobs.fail(job, why, retry_after_s=wait)
            return "waiting"
        delivery = await _post(transport, row, urls[hook], secrets[hook])
        _note_post(hook[2], delivery.ok)
        return await _end(job, delivery)
    except jobs.JobLost as e:
        log.info("memory_webhook_deliver: event %s left to whoever took it: %s", job.id.hex, e)
        return "lost"


async def _end(job: jobs.Job, delivery: signed.Delivery) -> str:
    """The event's job after its POST, in one transaction: its counted attempts and the
    HTTP status saved, then done on a 2xx, failed at `memory_webhook_max_attempts`, else
    ready again its backoff later."""
    attempts = pg_hooks.delivery(job.summary)[0] + 1
    summary = {**job.summary, **pg_hooks.delivery_summary(attempts, delivery.status)}
    error = delivery.error[:512]
    async with pg.transaction() as conn:
        saved = await jobs.save(job, job.payload, summary=summary, conn=conn)
        if delivery.ok:
            await jobs.complete(saved, conn=conn)
            return "delivered"
        if attempts >= settings.memory_webhook_max_attempts:
            await jobs.fail(saved, error, conn=conn)
            return "dead"
        await jobs.fail(saved, error, retry_after_s=_retry_after(attempts), conn=conn)
        return "pending"


async def run_pass() -> DeliverResult:
    with record_pass("memory_webhook_deliver") as rec:
        result = await deliver_once()
        rec.outcome = {
            "delivered": result.delivered,
            "failed": result.failed,
            "dead": result.dead,
            "waiting": result.waiting,
        }
    if result.total == 0:
        pass_context.mark_idle()
    else:
        log.info(
            "memory_webhook_deliver: delivered=%d failed=%d dead=%d waiting=%d",
            result.delivered,
            result.failed,
            result.dead,
            result.waiting,
        )
    return result
