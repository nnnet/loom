"""Under the Postgres authority, sends the task events committed in `loom.task_outbox` to
ClickHouse's `loom.task_events` (server/tasks/store/pg_task_outbox.py); always on, since
every task event cursor (webhooks, task.updates, task.watch) waits at its scope's oldest
event not sent.

A round claims up to ROUND_ROWS rows of every org, oldest seq first, under a lease of
`task_event_send_lease_seconds`, and sends the rows of the orgs that take work in one
insert under that lease (`pg_lease.leased`): a guarded, synchronous insert whose every
attempt starts by the lease's deadline, so it lands within the insert bound of the
lease's end, which an erasure waits out. It then deletes the rows it sent, while its claim
still holds them. What ClickHouse refuses for the rows is sent again in halves, so a row
it refuses holds back no other; a row refused alone counts an attempt and stays leased,
parked at LOOM_PG_DELIVERY_MAX_ATTEMPTS. An insert ClickHouse did not answer, or one
the pass's deadline cut off, ends the pass and leaves the rest leased, and no claim is
made until they are claimable again: a refusing or hung ClickHouse costs one leased
batch a lease, not one a pass.

The claim walks seq from a floor, the cursor lag below the last seq it claimed, so it
does not walk the entries of rows sent and deleted before, which stay in the index until
vacuum and longer while the vacuum horizon is held. Once a lease it walks from the head
instead, which finds the rows left below the floor: a send that failed, a row refused, a
row an org's suspension left leased, one the claim skipped while an erasure held it.
"""

from __future__ import annotations

import dataclasses
import hashlib
import logging
import time
from dataclasses import dataclass, field
from typing import Any

from server.core import ch_errors, org_registry, pg, pg_lease
from server.core.error_summary import error_summary
from server.observability import pg_pipeline
from server.settings import settings
from server.tasks.domain.cursors import LAG_SECONDS
from server.tasks.store import pg_task_outbox
from server.tasks.store.pg_task_outbox import Claimed
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

# Rows one round claims and sends in one insert: one part and one Keeper commit a round,
# about one a second at the sized event rate. Not a setting: the round is what the claim,
# the insert and the delete are sized for.
ROUND_ROWS = 5000
_LAG_US = LAG_SECONDS * 1_000_000


@dataclass
class _Walk:
    """Where this process's claims start; another process starts from the head."""

    # The claim takes rows past this seq; 0 walks from the head.
    floor: int = 0
    # Monotonic times: the next walk from the head, the next backlog reading, and the
    # first claim after an insert ClickHouse did not answer.
    rescan_at: float = 0.0
    read_at: float = 0.0
    resume_at: float = 0.0


_walk = _Walk()


@dataclass
class SendResult:
    claimed: int = 0
    sent: int = 0
    # Rows ClickHouse refused alone, and those of them parked.
    refused: int = 0
    parked: int = 0
    # Rows of orgs that took no work, left leased.
    left: int = 0

    def outcome(self) -> dict[str, int]:
        return dataclasses.asdict(self)


@dataclass
class _Round:
    sent: list[Claimed] = field(default_factory=list)
    refused: list[tuple[Claimed, BaseException]] = field(default_factory=list)


async def run_pass() -> SendResult:
    with record_pass("task_event_send") as rec:
        result = SendResult()
        try:
            await send_once(result)
        finally:
            rec.outcome = result.outcome()
    if not result.claimed:
        pass_context.mark_idle()
    elif result.refused or result.left:
        log.info("task_event_send: %s", result.outcome())
    return result


async def send_once(result: SendResult, *, ch: Any = None) -> None:
    """Rounds until no row is claimable or half the pass deadline has passed. Raises what
    ClickHouse did not answer, once the rows sent before it are deleted."""
    from server.core.ch import get_client
    from server.workers.registry import pass_deadline_seconds

    lease_s = float(settings.task_event_send_lease_seconds)
    start = time.monotonic()
    refused = await org_registry.work_refused()
    if start >= _walk.read_at:
        _walk.read_at = start + lease_s
        await _read_backlog(refused or [])
    if start < _walk.resume_at or refused is None:  # None: a shut cell gate
        return
    ch = ch or get_client()
    until = start + pass_deadline_seconds("task_event_send") / 2
    while time.monotonic() < until and not pass_context.stop_requested():
        started = time.monotonic()
        if started >= _walk.rescan_at:
            _walk.floor, _walk.rescan_at = 0, started + lease_s
        claims = await pg_task_outbox.claim(
            refused, limit=ROUND_ROWS, lease_s=lease_s, after=_walk.floor
        )
        if not claims:
            return
        result.claimed += len(claims)
        # A row not committed yet has a seq less than the cursor lag behind the newest
        # claimed (the stamp-age check), so none is left below the floor.
        _walk.floor = max(_walk.floor, claims[-1].seq - _LAG_US)
        taken = list(org_registry.taken(claims, refused, lambda c: c.org))
        result.left += len(claims) - len(taken)
        done = _Round()
        try:
            await _send(ch, taken, pg_lease.lease_deadline(lease_s, started), done)
        except BaseException:
            # Unanswered, or cut off by the pass's deadline while ClickHouse hangs: the
            # rest stays leased, claimable again once no send of it can land.
            _walk.floor = 0
            _walk.resume_at = time.monotonic() + lease_s + pg.insert_bound_s()
            raise
        finally:
            await _settle(done, result)
        if len(claims) < ROUND_ROWS:
            return


async def _settle(done: _Round, result: SendResult) -> None:
    await pg_task_outbox.delete_sent(done.sent)
    result.sent += len(done.sent)
    for c, error in done.refused:
        result.refused += 1
        parked = await pg_task_outbox.count_refusal(
            c, error, max_attempts=settings.pg_delivery_max_attempts
        )
        if parked:
            result.parked += 1
            log.warning(
                "task_event_send: ClickHouse keeps refusing a task event (%s); it is "
                "parked, and a cursor may pass it: org=%s inbox=%s task=%s seq=%d",
                error_summary(error),
                c.org,
                c.inbox,
                c.task_id,
                c.seq,
            )


async def _send(ch: Any, claims: list[Claimed], deadline: float, done: _Round) -> None:
    """Send `claims` in one insert; what ClickHouse refuses for the rows is sent again in
    halves. Raises what ClickHouse did not answer."""
    if not claims:
        return
    try:
        await _insert(ch, claims, deadline)
    except Exception as e:
        if await _unanswered(e):
            raise
        if len(claims) == 1:
            done.refused.append((claims[0], e))
            return
        half = len(claims) // 2
        await _send(ch, claims[:half], deadline, done)
        await _send(ch, claims[half:], deadline, done)
        return
    done.sent += claims


async def _insert(ch: Any, claims: list[Claimed], deadline: float) -> None:
    # The same rows sent again within ClickHouse's dedup window land once.
    seqs = ",".join(str(c.seq) for c in claims)
    token = "task.events:" + hashlib.sha256(seqs.encode()).hexdigest()[:32]
    with pg_lease.leased(deadline):
        await ch.insert(
            "loom.task_events",
            [dict(c.row) for c in claims],
            settings={"insert_deduplication_token": token},
        )


async def _unanswered(e: BaseException) -> bool:
    """Nothing refused the rows: ClickHouse did not answer or answered with a state that
    clears by itself, Postgres did not answer, or the lease ended before a send."""
    if isinstance(e, TimeoutError | pg.PostgresUnavailableError | pg_lease.PublicationPending):
        return True
    return await ch_errors.refused_nothing(e, probe=True)


async def _read_backlog(refused: list[str]) -> None:
    try:
        reading = await pg_task_outbox.backlog(settings.pg_backlog_count_cap, refused)
    except Exception as e:  # noqa: BLE001 — the sends must not wait on a gauge
        log.warning("task_event_send: backlog not read: %s", error_summary(e))
        return
    pg_pipeline.set_backlog("task_outbox", reading)
