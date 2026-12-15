"""The org_delete job: it erases the rows of every org org.delete moved to `deleting`, then
moves the org to `deleted` (docs/architecture/cells.md, "Deleting an org"). One worker runs
it on each cell, and with no router on the deployment; a record per org (`org_deletions`)
keeps its place. A pass takes the steps in order:

1. Find work: a record for each org newly deleting in the deployment's own record of it.
2. Stop wait: nothing is erased before `stop_from + S + D`
   (tests/unit/test_org_stop_model.py).
3. Postgres, a cell only: each worker account's token deleted at its source worker, the
   batch tables in key order, then the org's audit outbox.
4. ClickHouse: what no `org` column reaches, then one delete a table for every org due.
   While a `loom authority migrate` pre-copy exists, the org's rows are then deleted from
   its Postgres too.
5. Count what is left, in the pre-copy too; rows found, or a failed step, send the org round
   again, ROUNDS times.
6. Close: the router, or the deployment's directory, moves the org to `deleted`.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any

from server.auth import local_orgs, tenancy
from server.core import authority_copy, org_admins, org_registry, pg
from server.core.errors import caller_text
from server.erasure.app import backends
from server.erasure.store import org_deletions as store
from server.erasure.store import org_scope
from server.erasure.store.mutations import MutationFailed, MutationStillRunning
from server.erasure.store.org_deletions import (
    CANCELLED,
    CLOSE,
    COUNT,
    DELETE,
    DONE,
    ERASE,
    PG_BATCHES,
    STUCK,
    WAIT,
    Deletion,
)
from server.erasure.store.steps_ledgers import drop_instance_transfers
from server.knowledge.app.mcp_worker_credentials import (
    REVOKE_WAIT_S,
    CleanupIncomplete,
    CleanupProgressed,
    revoke_for_org,
)
from server.observability import audit, metrics
from server.settings import settings

log = logging.getLogger(__name__)

ORGS_PER_DELETE = 1000  # not a setting: orgs one ClickHouse delete names
# A round is a count that found rows, or a failed or unconfirmed step.
ROUNDS = 3  # not a setting: rounds before a deletion stops
OUTBOX_PAGE = 500  # not a setting: audit rows one publish call takes
WORKER = "org_delete"


def serves() -> bool:
    """Whether this deployment deletes orgs: a Postgres cell, or a ClickHouse-only
    deployment with no router whose gate reads its own directory."""
    if org_admins.local():
        return org_registry.gates_locally()
    return bool(settings.cell) and pg.enabled()


async def stop_bound_s() -> float:
    """D: the largest pass deadline of the enabled workers, now or in their last passes."""
    from server.workers import registry, status_store

    names = set(registry.enabled_worker_names())
    deadlines = [registry.pass_deadline_seconds(n) for n in names]
    for row in await status_store.latest_rows(strict=True):
        if row.get("worker") in names:
            deadlines.append(float(row.get("deadline_s") or 0.0))
    return max(deadlines, default=0.0)


class _Pass:
    """One pass: its records, its clock and its time left."""

    def __init__(self, records: list[Deletion], budget_s: float, now: datetime) -> None:
        self.records = records
        self.ends = time.monotonic() + budget_s
        self.now = now  # the store's clock; read again before the count

    def left_s(self) -> float:
        return self.ends - time.monotonic()

    def due(self, step: str) -> list[Deletion]:
        return [
            r
            for r in self.records
            if r.step == step and (r.quiet_at is None or r.quiet_at <= self.now)
        ]


async def run(budget_s: float) -> dict[str, int]:
    """One pass of the job within `budget_s`; its counts."""
    if not serves():
        return {"orgs": 0}
    new, records, reactivated = await store.open_deletions()
    for record in reactivated:
        log.warning(
            "org_delete: org %r is no longer deleting: its deletion is cancelled", record.org
        )
        record.step, record.completed_at = CANCELLED, await store.clock()
        await store.save(record)
    if new and not await store.registry_required():
        # A deleted org has no live row, which only a required registry refuses.
        log.warning("org_delete: %d org(s) wait for this cell's registry to be required", len(new))
        new = []
    if new:
        d_s = await stop_bound_s()
        records += [await store.start(org, d_s) for org in new]
    if not records:
        metrics.record_org_delete(waiting=0, stuck=0)
        return {"orgs": 0}
    work = _Pass(sorted(records, key=lambda r: r.org), budget_s, await store.clock())
    await _wait(work)
    if not org_admins.local():
        await _pg_batches(work)
        await _publish(work)
    await _erase(work)
    waiting = await _delete(work)
    work.now = await store.clock()
    await _count(work)
    await _close(work)
    stuck = sum(r.step == STUCK for r in work.records)
    metrics.record_org_delete(waiting=waiting, stuck=stuck)
    return {"orgs": len(work.records), "closed": sum(r.step == DONE for r in work.records)}


async def _wait(work: _Pass) -> None:
    s = float(settings.jwt_revocation_max_stale_seconds)
    for record in work.records:
        if record.step != WAIT:
            continue
        if work.now < record.stop_from + timedelta(seconds=s + record.d_s):
            continue
        d_s = await stop_bound_s()
        if d_s > record.d_s:
            record.d_s = d_s  # a deadline raised during the wait extends it
        else:
            record.step = ERASE if org_admins.local() else PG_BATCHES
        await store.save(record)


async def _pg_batches(work: _Pass) -> None:
    """Step 3 for each org in it, in bounded transactions, until the pass's time runs out.
    An org asks its workers for an even share of the time left, and at least REVOKE_WAIT_S:
    a share for each org from it on, and one for the orgs at the erase and delete steps,
    counting an org that finished its batches earlier in this pass."""
    limit = settings.org_delete_batch_rows
    due = work.due(PG_BATCHES)
    for i, record in enumerate(due):
        if work.left_s() <= 0:
            return
        if record.cursor is None:
            later = 1 if work.due(ERASE) or work.due(DELETE) else 0
            wait_s = max(REVOKE_WAIT_S, work.left_s() / (len(due) - i + later))
            if not await _revoked(record, work, wait_s):
                continue
        place = record.cursor or {"table": 0, "after": None}
        while place["table"] < len(org_scope.PG_ORG_BATCHES):
            if work.left_s() <= 0:
                return
            batch = org_scope.PG_ORG_BATCHES[place["table"]]
            async with pg.transaction() as conn:
                n, left, last = await org_scope.delete_pg_batch(
                    conn, record.org, batch, place["after"], limit
                )
                if n < limit or last is None:
                    place = {"table": place["table"] + 1, "after": None}
                else:
                    place = {"table": place["table"], "after": last}
                record.cursor = place
                await store.save(record, conn)
                if n and batch.leased:
                    record.quiet_at = await store.raise_quiet(conn, record.org, left)
        record.step, record.cursor = ERASE, None
        if record.quiet_at is None:
            record.quiet_at = work.now
        await store.save(record)


async def _revoked(record: Deletion, work: _Pass, wait_s: float) -> bool:
    """Whether every worker account of the org is settled before any batch runs: its source
    worker confirmed the token deleted, and its row went then, or no worker can be asked
    about it, and its batch deletes it. The row is the only record of where the token is.
    The workers are asked for `wait_s`. While one is unconfirmed the org stays at this step,
    and a pass that confirmed none counts as a round. With less than REVOKE_WAIT_S left in
    the pass the org waits for the next pass, and no round is counted."""
    if work.left_s() < REVOKE_WAIT_S:
        return False
    try:
        await revoke_for_org(record.org, wait_s=wait_s)
    except CleanupProgressed:
        return False  # each pass that deletes rows leaves fewer accounts
    except CleanupIncomplete:
        why = "a source worker has not confirmed that it deleted an account's token"
        _another_round(record, {"failed": why}, why)
        await store.save(record)
        return False
    return True


async def _publish(work: _Pass) -> None:
    """The audit rows the batches moved to the outbox, each org's own, once due."""
    from server.memory.app.pg_delivery import publish_audit_outbox

    for record in work.due(ERASE):
        while await publish_audit_outbox(OUTBOX_PAGE, org=record.org) == OUTBOX_PAGE:
            if work.left_s() <= 0:
                return


async def _erase(work: _Pass) -> None:
    """The steps of step 4 that reach what no coalesced delete can, once per org."""
    for record in work.due(ERASE):
        if work.left_s() <= 0:
            return
        try:
            if not await _erase_one(record):
                continue  # its audit rows are not all published yet
        except Exception as e:  # noqa: BLE001 — one org's failure must not stop the others
            log.warning("org_delete: erasing org %r failed: %s", record.org, e)
            why = caller_text(e)  # the log line above has the whole text
            _another_round(record, {"failed": why}, why)
        await store.save(record)


async def _erase_one(record: Deletion) -> bool:
    """Step 4's own steps for one org, which then moves to DELETE; False while its audit
    outbox holds rows still to publish (a parked one is left to the count)."""
    org = record.org
    if not org_admins.local() and await org_scope.outbox_pending(org):
        return False
    if record.final_sums is None:
        record.final_sums = await store.meter_totals(org)
    await drop_instance_transfers(org, org)
    await org_scope.delete_objects(org)
    names = await store.org_namespaces(org)
    if names:
        for backend in backends.all_backends():
            await backends.delete_namespaces(backend, org, names)
    record.step = DELETE
    return True


async def _delete(work: _Pass) -> int:
    """One delete per table naming every org due, up to ORGS_PER_DELETE; the orgs left for
    the next pass."""
    due = work.due(DELETE)
    batch, waiting = due[:ORGS_PER_DELETE], len(due) - min(len(due), ORGS_PER_DELETE)
    if not batch:
        return waiting
    orgs = [r.org for r in batch]
    finished, failed = True, ""
    for table, engine in (await org_scope.org_tables()).items():
        if work.left_s() <= 0:
            finished = False
            continue
        reason = await org_scope.delete_running(table)
        if reason is not None:
            finished = False
            if reason:  # ClickHouse retries it; each pass that finds it failing is a round
                failed = f"the delete on {table} keeps failing: {reason}"
            continue
        held = await org_scope.count_orgs(table, orgs)
        if not held:
            continue
        try:
            await org_scope.delete_orgs(table, engine, sorted(held), wait_s=max(work.left_s(), 1))
        except MutationStillRunning:
            finished = False  # the next pass finds it still running, and waits
        except MutationFailed as e:
            log.error("org_delete: the delete on %s failed: %s", table, e)
            finished, failed = False, f"the delete on {table} failed"
    if finished:
        try:
            copy = await authority_copy.marker()
        except Exception as e:  # noqa: BLE001 — an unread marker holds the batch, not the pass
            await _marker_failed(batch, e)
            return waiting
        now = await store.clock()  # the insert bound runs from the ClickHouse deletes
        later = 1 if work.due(COUNT) else 0
        for i, record in enumerate(batch):
            # An even share of the time left for each org from it on, and one for the orgs
            # at the count step: one large org holds no other for its passes.
            share = _share(work, len(batch) - i + later)
            if copy is None or await _forget_copy(share, copy, record):
                record.step = COUNT
                record.quiet_at = now + timedelta(seconds=float(settings.ch_timeout_write_s))
                await store.save(record)
    elif failed:
        for record in batch:
            _another_round(record, {"failed": failed}, failed, then=_CLEAR_FIRST)
            await store.save(record)
    return waiting


# The warnings before the stuck line name the failure.
_COPY_FIRST = (
    "fix what keeps this worker from the `loom authority migrate` pre-copy first (most "
    "often LOOM_PG_DSN unset or naming another Postgres, or an unfinished `--abort`), then "
    "`loom org erase` runs it again"
)

# A ClickHouse-only deployment reads the marker whether or not a pre-copy ever ran.
_MARKER_FIRST = (
    "fix the failing read of loom.authority_copy first (the warning before this line gives "
    "its error), then `loom org erase` runs it again"
)


def _share(work: _Pass, parts: int) -> Callable[[], float]:
    """The time left of one of `parts` even shares of the pass's time left, and of no less
    than a Postgres statement's bound (`pg_statement_timeout_ms`) while the pass has that
    much: a share shorter than one batch of the removal would cancel the same batch on every
    pass, and the org would never leave the copy. An org after one that took the floor gets
    what is left, or waits for the next pass."""
    left = work.left_s()
    floor = settings.pg_statement_timeout_ms / 1000
    ends = time.monotonic() + min(left, max(left / parts, floor))
    return lambda: ends - time.monotonic()


async def _forget_copy(
    left_s: Callable[[], float], copy: authority_copy.Marker, record: Deletion
) -> bool:
    """Delete `record`'s org from the `loom authority migrate` pre-copy, now that ClickHouse
    holds none of its rows for a pass to copy back: a pass copies a deleted scope again only
    once it reads it, and never deletes a refusal. False when the org is not removed yet: a
    failure counts a round and saves it; the time `left_s` gives it running out, or every
    long Postgres session of this process in use, counts none and leaves it as it was."""
    try:
        await authority_copy.forget_org(copy, record.org, left_s)
    except (authority_copy.OutOfTime, pg.PgSessionBusyError) as e:
        _later(record, "removal", e)
        return False
    except Exception as e:  # noqa: BLE001 — one org's failure must not stop the others
        log.warning("org_delete: removing org %r from the pre-copy failed: %s", record.org, e)
        await _copy_failed(record, e)
        return False
    return True


async def _copy_residue(
    left_s: Callable[[], float], copy: authority_copy.Marker, record: Deletion
) -> dict[str, int] | None:
    """The rows the pre-copy still holds of `record`'s org. None when they are not counted,
    as for `_forget_copy`."""
    try:
        return await authority_copy.org_residue(copy, record.org, left_s)
    except (authority_copy.OutOfTime, pg.PgSessionBusyError) as e:
        _later(record, "count", e)
        return None
    except Exception as e:  # noqa: BLE001 — one org's failure must not stop the others
        log.warning("org_delete: counting org %r in the pre-copy failed: %s", record.org, e)
        await _copy_failed(record, e)
        return None


def _later(record: Deletion, step: str, e: Exception) -> None:
    """Log the org's removal from the pre-copy, or its count there, left for a later pass:
    it counts no round, and an org it keeps waiting is found by this line."""
    why = (
        "its time in this pass ran out"
        if isinstance(e, authority_copy.OutOfTime)
        else "every long Postgres session of this process is in use"
    )
    log.info(
        "org_delete: the pre-copy %s of org %r waits for a later pass: %s", step, record.org, why
    )


async def _marker_failed(batch: list[Deletion], e: Exception) -> None:
    """Count a round for each org of `batch`, and save it: its step could not read the
    `loom authority migrate` marker."""
    log.warning("org_delete: reading the `loom authority migrate` marker failed: %s", e)
    for record in batch:
        await _copy_failed(record, e, then=_MARKER_FIRST)


async def _copy_failed(record: Deletion, e: Exception, then: str = _COPY_FIRST) -> None:
    why = caller_text(e)  # the warning logged before has the whole text
    _another_round(record, {"failed": why}, why, then=then)
    await store.save(record)


async def _count(work: _Pass) -> None:
    """Step 5 for every org due: one count a table for all of them."""
    batch = work.due(COUNT)[:ORGS_PER_DELETE]
    if not batch:
        return
    orgs = [r.org for r in batch]
    left: dict[str, dict[str, int]] = {org: {} for org in orgs}
    tables = [*await org_scope.org_tables(), "loom.instance_transfer_orgs"]
    for table in tables:
        for org, n in (await org_scope.count_orgs(table, orgs)).items():
            left[org][table] = n
    # A pass reading a replica the delete had not reached may have copied some back.
    try:
        copy = await authority_copy.marker()
    except Exception as e:  # noqa: BLE001 — an unread marker holds the batch, not the pass
        await _marker_failed(batch, e)
        return
    for record in batch:
        found = left[record.org]
        if not org_admins.local():
            found.update(await org_scope.pg_counts(record.org))
        if copy is not None:
            residue = await _copy_residue(work.left_s, copy, record)
            if residue is None:
                continue
            found.update(residue)
        if objects := await org_scope.object_residue(record.org):
            found[org_scope.bucket_prefix(record.org)] = objects
        if not found:
            record.step, record.cursor = CLOSE, None
        else:
            why = "rows left in " + ", ".join(sorted(found))
            if _another_round(record, {"left": found}, why):
                record.step = ERASE if org_admins.local() else PG_BATCHES
                record.cursor = record.quiet_at = None
        await store.save(record)


# Erase alone meets the same failing delete again, so the log line says to clear it first.
_CLEAR_FIRST = (
    "clear that delete first (fix its cause, or KILL MUTATION on the table's mutation naming "
    "loom.org_delete), then `loom org erase` runs it again"
)


def _another_round(
    record: Deletion,
    cursor: dict[str, Any],
    why: str,
    then: str = "`loom org erase` runs it again",
) -> bool:
    """Count a round that left rows or failed; False once ROUNDS of them leave the org stuck,
    named in a log line, which says `then`, and the stuck gauge."""
    record.rounds += 1
    if record.rounds < ROUNDS:
        return True
    record.step, record.cursor = STUCK, cursor
    log.error(
        "org_delete: org %r is stuck after %d rounds (%s); %s",
        record.org,
        record.rounds,
        why,
        then,
    )
    return False


async def _close(work: _Pass) -> None:
    for record in work.due(CLOSE):
        org = record.org
        try:
            if org_admins.local():
                await local_orgs.mark_deleted(org)
                org_registry.note_local_change()
            else:
                await tenancy.ask_router(
                    org,
                    "org deleted",
                    "POST",
                    f"/cells/v1/cells/{settings.cell}/orgs/deleted",
                    json={"org": org},
                )
        except Exception as e:  # noqa: BLE001 — the next pass posts again
            log.warning("org_delete: org %r not closed: %s", org, e)
            continue
        record.step, record.completed_at = DONE, await store.clock()
        await store.save(record)
        await audit.emit(
            "org.deleted", org="-", namespace="-", actor=f"worker:{WORKER}", subject={"org": org}
        )


async def reopen(org: str) -> str:
    """`loom org erase`: run org `org`'s deletion again from its erase step, its stop wait
    already passed; refused for an org neither deleting nor deleted. What was done."""
    state = await store.org_state(org)
    if state not in ("deleting", "deleted"):
        raise ValueError(f"org {org!r} is {state or 'unknown here'}: only a deleted org is erased")
    step = ERASE if org_admins.local() else PG_BATCHES
    if await store.reopen(org, step):
        return f"org {org!r}: its deletion runs again at the next org_delete pass"
    return f"org {org!r}: the next org_delete pass starts its deletion, stop wait included"
