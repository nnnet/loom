"""Erasure saga engine behind `erasure.request` (the op handlers live in
`server/erasure/app/handlers.py`).

Each step is idempotent: re-running an erasure produces the same end state.
After every step we checkpoint progress into `erasure_requests` (a new
ReplacingMergeTree row with an updated `steps_completed` array). The recovery
worker (`server/erasure/workers/recovery.py`) replays sagas stuck in
`in_progress`, skipping steps already in `steps_completed` — so a Control
Plane restart mid-Saga doesn't leave a half-erased user.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from server.core import lease_writes, pg, write_deadline
from server.core.background import create_deferred_task
from server.core.error_summary import error_summary
from server.core.errors import (
    BackendUnavailableError,
    HoldsUnreadableError,
    OverloadedError,
    caller_text,
)
from server.core.naming import is_mirror_name
from server.core.pg import PostgresUnavailableError
from server.erasure.api.erasure import (
    ErasureRequestInput,
    ErasureRequestOutput,
    _ErasureStepResult,
)
from server.erasure.app import backends as erasure_backends
from server.erasure.app.backends import ErasureBackendError, ExternalEraseBackend, StubBackend
from server.erasure.app.saga_steps import (
    DOCUMENT_STEPS,
    NAMESPACE_STEPS,
    PG_ONLY_STEPS,
    SESSION_STEPS,
    USER_STEPS,
    ErasureStepError,
    _step_verify_residue,
    authority_steps,
    beside_holds,
    census_spellings,
    erased_scope,
    record_held_waits,
)
from server.erasure.domain.receipts import audit_subject, receipt_version
from server.erasure.domain.scopes import (
    census_scope_type,
    parse_external_flag,
    parse_namespace_list,
    parse_session_scope,
    shown_scope,
)
from server.erasure.domain.step_claims import StepClaimBusy
from server.erasure.store import census as erasure_census
from server.erasure.store import ledger as erasure_ledger
from server.erasure.store import mutations as erasure_mutations
from server.erasure.store import pg_ledger as erasure_pg_ledger
from server.erasure.store.provider_copies import fold_census
from server.erasure.store.rows import CheckpointRow, RequestRow, VerifyColumns, census_kept
from server.knowledge.app.mcp_worker_credentials import CleanupProgressed
from server.knowledge.domain.legal_holds import HoldsUnreadable, unreadable_message
from server.memory.app import webhooks
from server.memory.app.provenance import writer_actor
from server.observability import audit

log = logging.getLogger(__name__)

# Failures of the moment (a store that refused or timed out, a busy lease): one
# warning line, no traceback.
_TRANSIENT_FAILURES = (
    ErasureBackendError,
    BackendUnavailableError,
    PostgresUnavailableError,
    OverloadedError,
    HoldsUnreadableError,
)


def _gives_back_attempt(e: BaseException) -> bool:
    """Whether a failed run does not count its attempt: a step found a claim another
    erasure's step holds (`StepClaimBusy.by_erasure`): a namespace's credit-retraction
    claim, which that step keeps for at most one mutation wait, or its spelling rebuild
    claim, kept for one delete and fold. Claims are taken in namespace order, so no two
    wait on each other. A claim a retraction or a CLI rebuild holds counts: steady
    retraction traffic, which `take` does not queue behind, then still ends the saga
    abandoned for a person to see.
    A step that found this process's Postgres connections or sessions all in use
    (`pg.PgPoolBusyError`, `pg.PgSessionBusyError`) does not count either: their holders
    all end, and overload never abandons a deletion. Nor does a worker-credential pass
    that deleted rows and left more (`CleanupProgressed`): each such pass leaves fewer
    accounts, so the passes end. Nor does a drain that met a write fence left to expire
    (`FenceUnavailableError(kind='left_to_expire')`): the fence frees by its TTL, and
    while the erasure's ledger row is open every intake send of its scope refuses at its
    policy read, so no new one appears. Nor does a step that could not read the legal
    holds of its scope (`HoldsUnreadableError`): an outage never abandons a deletion."""
    cause = getattr(e, "cause", None)
    if isinstance(cause, StepClaimBusy) and cause.by_erasure:
        return True
    if isinstance(e, HoldsUnreadableError) or isinstance(cause, HoldsUnreadableError):
        return True
    if isinstance(cause, CleanupProgressed):
        return True
    if isinstance(cause, lease_writes.FenceUnavailableError) and cause.kind == "left_to_expire":
        return True
    busy = (pg.PgPoolBusyError, pg.PgSessionBusyError)
    return isinstance(e, busy) or isinstance(cause, busy)


def _log_transient_failure(erasure_id: str, e: ErasureStepError) -> None:
    """One warning for a step that failed for the moment: whether its attempt counts,
    the cause's kind and fence id, and for a fence left to expire the seconds until it
    frees. The message stays last, where other causes carry their detail."""
    cause = e.cause
    frees_in = ""
    if isinstance(cause, lease_writes.FenceUnavailableError) and cause.kind == "left_to_expire":
        frees_in = f" frees_in_s={cause.extra.get('retry_after_s')}"
    log.warning(
        "erasure %s failed at step %s (transient, will retry, %s): %s%s: %s",
        erasure_id,
        e.step,
        "attempt not counted" if _gives_back_attempt(e) else "attempt counted",
        lease_writes.cause_summary(cause),
        frees_in,
        cause,
    )


@asynccontextmanager
async def saga_session() -> AsyncIterator[None]:
    """The long Postgres session a saga's steps run on (`pg.reserve_long`), for the
    block: taken before the saga records anything, so a busy process answers 503
    OVERLOADED and leaves no erasure behind. Nothing under the ClickHouse authority."""
    if not pg.enabled():
        yield
        return
    async with pg.reserve_long():
        yield


async def run_on_saga_session(run: Callable[[], Awaitable[object]], *, busy_log: str) -> bool:
    """`run()` on the saga's long session (`saga_session`), True once it ran. With every
    long session of this process open, logs `busy_log` and returns False without running
    it. The errors `run()` raises pass through, a busy session among them."""
    async with AsyncExitStack() as stack:
        try:
            await stack.enter_async_context(saga_session())
        except pg.PgSessionBusyError:
            log.info(busy_log)
            return False
        await run()
        return True


def _held_by_another_run(e: BaseException) -> bool:
    """A step found its claim held by another run of this saga, still working (a recovery
    copy of a saga whose mutation outlasts the stale threshold): that run writes the saga's
    row, so this one writes nothing, no failed checkpoint, audit row or census."""
    cause = getattr(e, "cause", None)
    return isinstance(cause, StepClaimBusy) and cause.same_saga


def audit_namespace(scope_type: str, scope_value: str) -> str:
    """The namespace an erasure's audit rows carry: the scope's own for a
    single-namespace or session scope, `-` for one that spans namespaces or is a mirror."""
    if scope_type == "session":
        return parse_session_scope(scope_value).namespace
    return shown_scope(scope_type, scope_value) if scope_type == "namespace" else "-"


# ============================================================
# erasure.request
# ============================================================


def input_from_ledger_row(row: Mapping[str, Any]) -> ErasureRequestInput:
    """The request a saga's ledger row records, for a resume. `external` is
    not a ledger column: a `namespace_list` scope_value carries it, and the
    saga reads it back from there."""
    return ErasureRequestInput(
        org=row["org"],
        scope_type=row["scope_type"],
        scope_value=row["scope_value"],
        requester=row["requester"],
        urgency=row["urgency"] or "normal",
    )


# The actor the recovery worker writes as: a process, no principal.
RECOVERY_WORKER_ACTOR = "erasure-recovery-worker"


def audit_actor(row: Mapping[str, Any]) -> str:
    """The actor of a saga's failed and completed rows: the ledger row's, else (a
    row an older build wrote) the resuming process."""
    return row["actor"] or writer_actor(RECOVERY_WORKER_ACTOR)


def request_row_template(
    *,
    erasure_id: str,
    input: ErasureRequestInput,
    actor: str,
    requested_at: datetime,
    attempts: int,
    mirror_marked: bool = False,
) -> RequestRow:
    """Common columns for every erasure_requests row we write. `actor` is the
    request's audit actor (`writer_actor` at request time, '' on a row an older
    build wrote); `requester` is what the body declares."""
    return {
        "id": erasure_id,
        "org": input.org,
        "scope_type": input.scope_type,
        "scope_value": input.scope_value,
        "requester": input.requester,
        "actor": actor,
        "urgency": input.urgency,
        # Every saga deletes its scope's rows; a row an older build wrote may say it did
        # not (`loom erasure-re-verify --purge`).
        "purge": True,
        "attempts": attempts,
        "mirror_marked": mirror_marked,
        "requested_at": requested_at,
    }


async def checkpoint(
    *,
    row: RequestRow,
    status: str,
    steps_completed: list[str],
    current_step: int,
    failure_reason: str = "",
    completed_at: datetime | None = None,
    extra: VerifyColumns | None = None,
) -> None:
    """Write a state-transition row. Used after every Saga step and at terminal states.
    `extra` carries the verification columns on terminal rows."""
    ck: CheckpointRow = {
        **row,
        **(extra or VerifyColumns()),
        "status": status,
        "current_step": current_step,
        "failure_reason": failure_reason[:512],
        "completed_at": completed_at,
        "steps_completed": steps_completed,
        "last_checkpoint_at": datetime.now(UTC).replace(tzinfo=None),
        "version": receipt_version(time.time_ns(), mirror_marked=bool(row.get("mirror_marked"))),
    }
    await erasure_ledger.insert_request_checkpoint(ck)


async def _checkpoint_running(row: RequestRow, completed: set[str]) -> None:
    """The `in_progress` checkpoint of a running saga. Checkpoint before reopening
    Postgres's row: until then ClickHouse's row may read abandoned, and a recovery pass
    would copy that back over the reopened row (docs/architecture/storage-authority.md)."""
    await checkpoint(
        row=row,
        status="in_progress",
        steps_completed=sorted(completed),
        current_step=len(completed),
    )
    if pg.enabled():
        await erasure_pg_ledger.reopen(row["org"], str(row["id"]))


async def begin_erasure(
    input: ErasureRequestInput,
) -> tuple[ErasureRequestInput, RequestRow, str, datetime]:
    """Register a saga: normalise a `namespace_list` scope, write the
    `in_progress` checkpoint and the `erasure.started` audit row. Returns what
    `run_saga` needs. Authorization is the caller's — `erasure.request`
    checks admin on the target first; `code.repo.remove` has
    already passed the transport's ADMIN gate on the namespace it retires, and
    `code.repo.remove_all` checks ADMIN on each branch's namespace."""
    # A CLI process configured for another deployment's Postgres is refused here,
    # before the ledger row a recovery worker would later run.
    await pg.verify_deployment()
    erasure_id = str(uuid.uuid4())
    now = datetime.now(UTC).replace(tzinfo=None)
    if input.scope_type == "namespace_list":
        # An `external` already inside the scope_value object wins over the field
        # default, and the object keeps it for a resume.
        _external = parse_external_flag(input.scope_value, default=bool(input.external))
        input = input.model_copy(
            update={
                "external": _external,
                "scope_value": json.dumps(
                    {"namespaces": parse_namespace_list(input.scope_value), "external": _external}
                ),
            }
        )
    row = request_row_template(
        erasure_id=erasure_id,
        input=input,
        # Never '': that marks a row an older build wrote, which a resume names
        # after the resuming process.
        actor=writer_actor(input.requester) or "-",
        requested_at=now,
        attempts=1,
    )

    if pg.enabled():
        # First, so a ClickHouse restore cannot lose an erasure ClickHouse never recorded.
        await erasure_pg_ledger.record(row)
    try:
        await checkpoint(
            row=row,
            status="in_progress",
            steps_completed=[],
            current_step=0,
        )
    except Exception:
        if pg.enabled():
            # The request fails: its open ledger row goes, or a reconcile after a
            # ClickHouse restore would find it and run an erasure its caller was told had
            # failed. Not marked ended: the insert may have landed, and a saga the
            # recovery worker then resumes records the row again (`run_saga`).
            await _forget_ledger_row(input.org, erasure_id)
        raise

    await audit.emit(
        event_type="erasure.started",
        org=input.org,
        namespace=audit_namespace(input.scope_type, input.scope_value),
        actor=row["actor"],
        subject={
            "erasure_id": erasure_id,
            "scope_type": input.scope_type,
            "scope_value": shown_scope(input.scope_type, input.scope_value),
            "requester": input.requester,
        },
        request_id=erasure_id,
    )
    return input, row, erasure_id, now


# Detached sagas stay referenced until they finish — an asyncio task nothing holds can
# be collected mid-flight.
_DETACHED: set[asyncio.Task[Any]] = set()


def _detached_done(task: asyncio.Task[Any]) -> None:
    _DETACHED.discard(task)
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        log.warning("erasure: detached saga ended with %s: %s", type(exc).__name__, exc)


async def run_erasure_detached(input: ErasureRequestInput) -> str:
    """Register the saga and run it in the background; the
    caller gets the erasure id at once. Every step checkpoints, so a process
    that dies mid-saga leaves an `in_progress` row the erasure_recovery worker
    resumes; `erasure.status` follows it. Used by `code.repo.remove` and
    `code.repo.remove_all`, whose caller is a maintainer clicking a button, not
    an operator waiting on a mutation. That caller has already retired the
    repository, so the registration waits for Postgres as background work does,
    up to the statement timeout, and only then answers 503 OVERLOADED. A saga
    that finds no long session free within that wait leaves its recorded row to
    erasure_recovery, which resumes it once the row is stale. Nor is the
    registration refused past the call's write deadline (`write_deadline`): a
    retry would find no repository to purge. The saga is held to it
    (`run_saga`)."""
    with pg.background_waits(), write_deadline.lifted():
        input, row, erasure_id, now = await begin_erasure(input)

    run = run_on_saga_session(
        lambda: run_saga(
            input=input,
            row=row,
            erasure_id=erasure_id,
            requested_at=now,
            previously_completed=set(),
        ),
        busy_log=f"erasure {erasure_id}: no long Postgres session free; left to recovery",
    )
    task = create_deferred_task(run, name=f"erasure-{erasure_id[:8]}")
    _DETACHED.add(task)
    task.add_done_callback(_detached_done)
    return erasure_id


async def _reopen_checkpointed_steps(
    org: str,
    erasure_id: str,
    previously_completed: set[str],
    residue: Mapping[str, Any] | str | None,
    census_scope: str,
) -> set[str]:
    """The checkpointed steps a run of the saga skips. The census always runs again: a
    run that stopped between it and the terminal row left no census on the ledger, so a
    resume that skipped it would complete without one. A step that owns a table the last
    census found rows in runs again, and under Postgres its mark in the ledger row is
    dropped (`pg_ledger.unmark_steps`); `memory.refusals.delivered` runs again whenever
    `pg_memory.delete` does."""
    completed = set(previously_completed) - {"verify.residue"}
    reopened = erasure_census.steps_to_reopen(residue, census_scope) & completed
    if reopened:
        log.warning(
            "erasure %s: re-opening %s — the last census found rows in tables these "
            "checkpointed steps own",
            erasure_id,
            sorted(reopened),
        )
        completed -= reopened
        if pg.enabled() and reopened & PG_ONLY_STEPS:
            await erasure_pg_ledger.unmark_steps(org, erasure_id, sorted(reopened & PG_ONLY_STEPS))
    if "pg_memory.delete" not in completed:
        # Its rerun waits out the deliveries it removes again, and only the capture after it
        # finds what lands during that wait.
        completed.discard("memory.refusals.delivered")
    return completed


class MirrorMarkUnavailable(RuntimeError):
    """The scope's privacy mark could not be persisted: no census may count it."""


async def _mark_mirrored(row: RequestRow, scope: str | Sequence[str], completed: set[str]) -> None:
    if row.get("mirror_marked") or not any(
        is_mirror_name(ns) for ns in erasure_mutations.namespaces_of(scope)
    ):
        return
    # Failure paths must already be opaque if persisting the mark fails.
    row["mirror_marked"] = True
    try:
        if pg.enabled():
            await erasure_pg_ledger.record(row)
        await _checkpoint_running(row, completed)
    except Exception as e:  # no mirror count precedes its durable privacy mark
        raise MirrorMarkUnavailable from e


@dataclass
class _Run:
    """One run of the saga: its request, its ledger row, and what its steps leave for its
    answer and terminal rows."""

    input: ErasureRequestInput
    row: RequestRow
    erasure_id: str
    requested_at: datetime
    # The steps done: the checkpointed ones it does not run again, then each one it ends.
    completed: set[str]
    # What the census counts: the scope, a `namespace_list`'s names once parsed.
    scope_value: str | Sequence[str]
    # A run again of a saga the recovery worker abandoned (`run_saga`).
    resumes_abandoned: bool = False
    steps: list[_ErasureStepResult] = field(default_factory=list)
    # Filled by the verify step, or by the census tail after a step failed.
    verify: dict[str, Any] = field(default_factory=dict)


async def run_saga(
    *,
    input: ErasureRequestInput,
    row: RequestRow,
    erasure_id: str,
    requested_at: datetime,
    previously_completed: set[str],
    residue: Mapping[str, Any] | str | None = None,
    resumes_abandoned: bool = False,
) -> ErasureRequestOutput:
    """Execute (or resume) the Saga. Recovery worker calls this too.

    `residue` is the last census over this saga's scope (the ledger's `residue` column,
    or a fresh count): the steps that own its tables are re-run even if
    `previously_completed` names them. A checkpoint is a claim that a step ran; the
    census is evidence of what it left. Without this, a saga an older build tombstoned
    would fail `verify.residue` on every resume, its tombstone steps checkpointed.

    `resumes_abandoned`: a run again of a saga the recovery worker abandoned (`loom
    erasure-re-verify --resume`), whose row reads `in_progress` before any step runs.

    A saga a call runs, in its handler or in a task it spawned, is held to the call's
    write deadline (`write_deadline`). Its steps are stopped `HANDOFF_BEFORE_DEADLINE_S`
    before it, as a recovery pass is stopped at its own deadline, and do not start with
    less left. The saga then answers `in_progress` with the steps done so far, and
    erasure_recovery resumes its row from the last checkpoint once the row is stale. A
    saga whose steps ended writes its terminal rows in the time left. A worker pass and a
    CLI command have no such deadline.
    """
    run = _Run(
        input=input,
        row=row,
        erasure_id=erasure_id,
        requested_at=requested_at,
        completed=set(previously_completed),
        scope_value=input.scope_value,
        resumes_abandoned=resumes_abandoned,
    )
    left = write_deadline.left_s()
    handoff = write_deadline.HANDOFF_BEFORE_DEADLINE_S
    if left is not None and left <= handoff:
        return _handed_off(run)  # not started
    stop = asyncio.timeout(None if left is None else left - handoff)
    try:
        async with stop:
            error = await _run_steps(run, residue)
    except TimeoutError:
        if not stop.expired():
            raise  # the saga's own, not the hand-off
        return _handed_off(run)
    if error is None:
        return await _record_completed(run)
    if _held_by_another_run(error):
        log.info(
            "erasure %s: another run of the saga holds a claim; leaving the row to it", erasure_id
        )
        return _in_progress(run)
    return await _record_failed(run, error)


def _in_progress(run: _Run) -> ErasureRequestOutput:
    return ErasureRequestOutput(
        erasure_id=run.erasure_id,
        status="in_progress",
        steps=[],
        requested_at=run.requested_at,
        steps_completed=sorted(run.completed),
    )


def _handed_off(run: _Run) -> ErasureRequestOutput:
    log.warning(
        "erasure %s: stopped before its call's write deadline; left to recovery", run.erasure_id
    )
    return _in_progress(run)


async def _run_steps(run: _Run, residue: Mapping[str, Any] | str | None) -> Exception | None:
    """`run_saga`'s steps, and the census after a step that failed: what a hand-off stops.
    Returns the failure that stopped the steps, None when they all ran."""
    input, row, erasure_id = run.input, run.row, run.erasure_id
    await pg.verify_deployment()  # a resumed saga too: refused before any step writes
    if pg.enabled():
        # A saga a process of the previous build registered has no Postgres ledger row,
        # and its Postgres steps would mark none (`steps_pg._mark_step`).
        await erasure_pg_ledger.record(row)
    # What the census tail counts if a step fails before `verify.residue`.
    census_scope = census_scope_type(input.scope_type)
    run.completed = await _reopen_checkpointed_steps(
        input.org, erasure_id, run.completed, residue, census_scope
    )
    if run.resumes_abandoned:
        # Its row reads abandoned until a checkpoint: the fences would miss this run.
        await _checkpoint_running(row, run.completed)
    # The saga id names every mutation this run submits,
    # so a resumed step finds its own pending mutation instead of adding one.
    with (
        erasure_mutations.saga_scope(erasure_id),
        erasure_mutations.recorded_scope(run.requested_at),
    ):
        try:
            if input.scope_type == "user_id":
                run.steps = await _saga_user_id(
                    input.org,
                    input.scope_value,
                    completed=run.completed,
                    row=row,
                    verify=run.verify,
                )
            elif input.scope_type == "namespace":
                run.steps = await _saga_namespace(
                    input.org,
                    input.scope_value,
                    completed=run.completed,
                    row=row,
                    verify=run.verify,
                )
            elif input.scope_type == "namespace_list":
                # One saga over a list of namespaces — every step
                # runs its predicate as `namespace IN (...)`, one mutation per
                # table.
                run.scope_value = parse_namespace_list(input.scope_value)
                run.steps = await _saga_namespace(
                    input.org,
                    run.scope_value,
                    completed=run.completed,
                    row=row,
                    verify=run.verify,
                    external=parse_external_flag(input.scope_value, default=bool(input.external)),
                )
            elif input.scope_type == "session":
                run.steps = await _saga_session(
                    input.org,
                    input.scope_value,
                    completed=run.completed,
                    row=row,
                    verify=run.verify,
                )
            else:  # pragma: no cover — Pydantic enforces ScopeType
                raise ValueError(f"unsupported scope_type: {input.scope_type}")
        except Exception as e:
            if _held_by_another_run(e):
                return e
            # A backend that refused, timed out or dropped its connection is the
            # fail-closed path working: the recovery worker retries it, so log one line;
            # a traceback is for the unexpected case.
            cause = getattr(e, "cause", None)
            if isinstance(e, ErasureStepError) and (
                isinstance(cause, _TRANSIENT_FAILURES)
                or (cause is not None and pg.is_outage(cause))
            ):
                _log_transient_failure(erasure_id, e)
            else:
                log.exception("erasure %s failed mid-saga", erasure_id)
            # The census tail: the census runs whether or not the steps did, so a
            # step that fails ahead of `verify.residue` does not leave readable
            # residue under `residue_count = 0`. The tail fills the holder and
            # never replaces the step's error: the reason stays the step's, the
            # residue is evidence beside it.
            if not isinstance(getattr(e, "cause", e), MirrorMarkUnavailable):
                await _census_tail(
                    input.org,
                    census_scope,
                    run.scope_value,
                    run.verify,
                    row=row,
                    completed=run.completed,
                )
            return e
    return None


async def _record_failed(run: _Run, error: Exception) -> ErasureRequestOutput:
    """The failed row and audit row of a run whose steps `error` stopped."""
    input, row, erasure_id = run.input, run.row, run.erasure_id
    # What the requester reads: the step and `caller_text` of the cause; a failure outside
    # a step (a checkpoint's insert) is its `caller_text` alone. The text is in the log.
    reason = str(error) if isinstance(error, ErasureStepError) else caller_text(error)
    census = _census(run.verify)
    completed_at = datetime.now(UTC).replace(tzinfo=None)
    # a wait on another's work or a pass that progressed, not a failure to count
    if _gives_back_attempt(error):
        row["attempts"] = max(0, int(row["attempts"]) - 1)
    await checkpoint(
        row=row,
        status="failed",
        steps_completed=sorted(run.completed),
        current_step=len(run.completed),
        failure_reason=reason,
        completed_at=completed_at,
        extra=_verify_columns(run.verify),
    )
    await audit.emit(
        event_type="erasure.failed",
        org=input.org,
        namespace=audit_namespace(input.scope_type, input.scope_value),
        actor=audit_actor(row),
        subject=audit_subject(
            row,
            {
                "erasure_id": erasure_id,
                "requester": input.requester,
                "error": reason[:512],
                "steps_completed": sorted(run.completed),
            },
        ),
        request_id=erasure_id,
    )
    return ErasureRequestOutput(
        erasure_id=erasure_id,
        status="failed",
        steps=run.steps,
        requested_at=run.requested_at,
        completed_at=completed_at,
        residue_count=int(run.verify.get("count") or 0),
        residue={t: n for t, n in (run.verify.get("per_table") or {}).items() if n},
        verified_at=run.verify.get("verified_at"),
        census=census,
        failure_reason=reason[:512],
        steps_completed=sorted(run.completed),
    )


async def _record_completed(run: _Run) -> ErasureRequestOutput:
    """The terminal rows of a run whose steps all ran: the webhook event, the completed
    row, the Postgres ledger row and the audit receipt."""
    input, row, erasure_id = run.input, run.row, run.erasure_id
    # After the census and before the checkpoint: a crash in between reopens the saga,
    # which announces again under the same event id. The event names the erasure only,
    # never the user or a key.
    await webhooks.announce_erasure(
        input.org, _erased_namespaces(input.scope_type, run.scope_value), erasure_id
    )
    completed_at = datetime.now(UTC).replace(tzinfo=None)
    census = _census(run.verify)
    await checkpoint(
        row=row,
        status="completed",
        steps_completed=sorted(run.completed),
        current_step=99,
        completed_at=completed_at,
        extra=_verify_columns(run.verify),
    )
    if pg.enabled():
        await _complete_ledger_row(input.org, erasure_id, completed_at)

    await _audit_completed(input, row, erasure_id, run.steps, census)

    return ErasureRequestOutput(
        erasure_id=erasure_id,
        status="completed",
        steps=run.steps,
        requested_at=run.requested_at,
        completed_at=completed_at,
        residue_count=int(run.verify.get("count") or 0),
        residue={},
        verified_at=run.verify.get("verified_at"),
        census=census,
        steps_completed=sorted(run.completed),
    )


async def _audit_completed(
    input: ErasureRequestInput,
    row: RequestRow,
    erasure_id: str,
    steps: list[_ErasureStepResult],
    census: dict[str, int] | None,
) -> None:
    """The durable receipt is safe for the namespace administrator who reads it."""
    await audit.emit(
        event_type="erasure.completed",
        org=input.org,
        namespace=audit_namespace(input.scope_type, input.scope_value),
        actor=audit_actor(row),
        subject=audit_subject(
            row,
            {
                "erasure_id": erasure_id,
                "scope_type": input.scope_type,
                "scope_value": shown_scope(input.scope_type, input.scope_value),
                "requester": input.requester,
                "steps": [s.model_dump() for s in steps],
                # Counts only: a copy of the receipt that outlives the ledger row.
                "census": census,
            },
        ),
        request_id=erasure_id,
    )


async def _forget_ledger_row(org: str, erasure_id: str) -> None:
    """The open Postgres ledger row of a request that failed before its first checkpoint,
    deleted; never raises, since the request's own error is what it reports."""
    try:
        await erasure_pg_ledger.forget(org, erasure_id)
    except Exception as e:  # noqa: BLE001 — the request already fails with its own error
        log.warning(
            "erasure %s: ledger row of a failed request not closed: %s",
            erasure_id,
            error_summary(e),
        )


async def _complete_ledger_row(org: str, erasure_id: str, completed_at: datetime) -> None:
    """The Postgres ledger row marked completed, tried three times. A row left open is
    copied completed from ClickHouse's ledger by the recovery pass (`pg_ledger.backfill`),
    and a reconcile after a ClickHouse restore that finds the restored row completed
    completes it (`replay.requeue`)."""
    for attempt in range(3):
        try:
            await erasure_pg_ledger.complete(org, erasure_id, completed_at)
            return
        except Exception as e:  # noqa: BLE001 — the erasure is done; the pass copies the state
            log.warning(
                "erasure %s: ledger row not completed (attempt %d): %s",
                erasure_id,
                attempt + 1,
                error_summary(e),
            )
            if attempt < 2:
                await asyncio.sleep(0.5 * (attempt + 1))


async def _census_tail(
    org: str,
    scope_type: str,
    scope_value: str | Sequence[str],
    verify: dict[str, Any],
    *,
    row: RequestRow,
    completed: set[str],
) -> None:
    """Run the residue census after a step failure, filling `verify` as the step does
    (`verified_at` only when every store was counted), never raising: residue here is
    evidence on the failed row, not a second failure. A no-op once the verify step ran."""
    if verify:
        return
    try:
        spellings = await census_spellings(org, scope_type, scope_value)
        async with erased_scope(org, scope_type, scope_value) as scope:
            if scope_type == "namespace":
                await _mark_mirrored(row, scope, completed)
            per_table, unread = await erasure_census.evidence_census(
                org, scope_type, scope, spellings=spellings
            )
    except Exception as e:  # noqa: BLE001 — the step's error is the reason; this is a footnote
        log.warning("erasure: census tail failed after a step failure: %s", error_summary(e))
        return
    for store, error in unread.items():
        log.warning("erasure: census tail could not read %s: %s", store, error_summary(error))
    verify["per_table"] = per_table
    verify["count"] = sum(per_table.values())
    if not unread:
        verify["verified_at"] = datetime.now(UTC).replace(tzinfo=None)


def verify_columns_from_output(out: ErasureRequestOutput | None) -> VerifyColumns:
    """The verify columns of a saga's returned output, for a checkpoint written
    by someone other than the saga (the recovery worker's terminal row): a census that
    found residue is kept even when it could not count every store (`census_kept`)."""
    if out is None or not census_kept(out.verified_at, out.residue_count):
        return {}
    return {
        "residue_count": out.residue_count,
        "verified_at": out.verified_at,
        "residue": json.dumps(out.residue, sort_keys=True),
        "census": _census_column(out.census),
    }


def _verify_columns(verify: dict[str, Any]) -> VerifyColumns:
    """erasure_requests columns from the verify holder; empty when no census ran (the
    census tail raised), or when it found nothing and left a store uncounted
    (`census_kept`)."""
    if not census_kept(verify.get("verified_at"), verify.get("count")):
        return {}
    return {
        "residue_count": int(verify.get("count") or 0),
        "verified_at": verify.get("verified_at"),
        "residue": json.dumps(
            {t: n for t, n in (verify.get("per_table") or {}).items() if n}, sort_keys=True
        ),
        "census": _census_column(_census(verify)),
    }


def _erased_namespaces(scope_type: str, scope_value: str | Sequence[str]) -> list[str] | None:
    """The namespaces an erasure webhook names; None for a user's erasure (every one), none
    for a session's, which erased no memory row."""
    if scope_type == "user_id":
        return None
    if scope_type == "session":
        return []
    return [scope_value] if isinstance(scope_value, str) else list(scope_value)


def _census_column(census: dict[str, int] | None) -> str:
    """The ledger's `census` text: '' for no receipt."""
    return json.dumps(census, sort_keys=True) if census is not None else ""


def _census(verify: dict[str, Any]) -> dict[str, int] | None:
    """Every count of a census that counted every store, the rebuild copies folded
    into one key; None when a store went uncounted (`verified_at` unset)."""
    if verify.get("verified_at") is None:
        return None
    return fold_census({str(t): int(n) for t, n in (verify.get("per_table") or {}).items()})


async def _do_step(
    *,
    step_name: str,
    step_fn: Callable[[], Awaitable[int]],
    completed: set[str],
    row: RequestRow,
    stub: bool = False,
) -> _ErasureStepResult:
    """Run one Saga step unless it's already in `completed`; checkpoint after.

    `step_fn` returns rows_affected; `stub` marks an unconfigured backend's
    step, whose 0 is noted as such.
    """

    if step_name in completed:
        return _ErasureStepResult(
            step=step_name,
            rows_affected=0,
            notes="skipped (resumed from checkpoint)",
        )
    # On exception, propagate so the saga wrapper records `failed` with the green steps
    # preserved — recovery resumes past them without re-doing them. Named after the
    # step: the reason on the ledger says which step stopped the saga, whatever the
    # cause's own message.
    try:
        with erasure_mutations.step_scope(step_name):
            n = await step_fn()
    except HoldsUnreadable as e:
        # Unread holds keep every document: the step is not done, and runs again.
        unread = HoldsUnreadableError(unreadable_message("holds"))
        raise ErasureStepError(step_name, unread) from e
    except Exception as e:
        raise ErasureStepError(step_name, e) from e
    notes = ""
    if stub and n == 0:
        notes = "stub: not configured"
    result = _ErasureStepResult(step=step_name, rows_affected=n, notes=notes)
    completed.add(step_name)
    await _checkpoint_running(row, completed)
    return result


async def _saga_user_id(
    org: str,
    user_id: str,
    *,
    completed: set[str],
    row: RequestRow,
    verify: dict[str, Any] | None = None,
) -> list[_ErasureStepResult]:
    verify = verify if verify is not None else {}
    results: list[_ErasureStepResult] = []

    async def _step(name: str, fn: Callable[..., Awaitable[int]], *args: Any, **kw: Any) -> None:
        results.append(
            await _do_step(
                step_name=name, step_fn=lambda: fn(*args), completed=completed, row=row, **kw
            )
        )

    # A user erasure mutates rows in every namespace of the org; the write
    # marks' views see inserts only. Mark the org as moved first so no
    # precedent answer is served past this point without a fresh retrieval.
    # Best-effort: not a saga step, never blocks erasure.
    from server.core import namespace_write_marks as _marks

    await _marks.bump(org, _marks.ORG_WIDE, "erasure")

    for name, fn in authority_steps(USER_STEPS):
        if name in DOCUMENT_STEPS and name != "chunk_vectors.drop":
            await _step(name, _beside_holds_by_user, fn, org, user_id)
        else:
            await _step(name, fn, org, user_id)

    # External backends fail closed: they raise ErasureBackendError on a
    # transient failure and return 0 only for "nothing to erase". `_do_step`
    # lets the exception propagate, so the saga is recorded `failed` with the
    # failed step left out of `completed` for an idempotent retry.
    for backend in erasure_backends.all_backends():
        await _step(
            f"{backend.name}.delete_user",
            backend.delete_user_id,
            org,
            user_id,
            stub=isinstance(backend, StubBackend),
        )
    # The held documents the steps skipped, kept until their holds are released.
    await _step(
        "erasure_hold_waits.record",
        _record_waits,
        org,
        "user_id",
        user_id,
        row,
    )
    # Verified forgetting: the census is the last step and the
    # only one that can fail the saga on its own evidence.
    await _step("verify.residue", _step_verify_residue, org, "user_id", user_id, verify)
    return results


async def _beside_holds_by_user(
    fn: Callable[[str, str], Awaitable[int]], org: str, user_id: str
) -> int:
    return await beside_holds(org, "user_id", user_id, lambda: fn(org, user_id), user_id=user_id)


async def _record_waits(
    org: str, scope_type: str, scope: str | Sequence[str], row: RequestRow
) -> int:
    erasure_id = str(row.get("id") or "")
    stored = str(row.get("scope_type") or scope_type)
    user_id = str(scope) if scope_type == "user_id" else ""
    return await record_held_waits(org, stored, scope, erasure_id=erasure_id, user_id=user_id)


async def _saga_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    completed: set[str],
    row: RequestRow,
    verify: dict[str, Any] | None = None,
    external: bool = True,
) -> list[_ErasureStepResult]:
    verify = verify if verify is not None else {}
    results: list[_ErasureStepResult] = []

    async def _step(name: str, fn: Callable[..., Awaitable[int]], *args: Any, **kw: Any) -> None:
        results.append(
            await _do_step(
                step_name=name, step_fn=lambda: fn(*args), completed=completed, row=row, **kw
            )
        )

    async def _marked(fn: Callable[..., Awaitable[int]]) -> int:
        async with erased_scope(org, "namespace", namespace) as scope:
            await _mark_mirrored(row, scope, completed)
            return await fn(org, scope)

    def _held(fn: Callable[..., Awaitable[int]]) -> Callable[..., Awaitable[int]]:
        async def run(o: str, scope: str | Sequence[str]) -> int:
            return await beside_holds(o, "namespace", scope, lambda: fn(o, scope))

        return run

    for name, fn in authority_steps(NAMESPACE_STEPS):
        if name in DOCUMENT_STEPS and name != "chunk_vectors.drop":
            await _step(name, _marked, _held(fn))
        else:
            await _step(name, _marked, fn)

    # External backends fail closed — see _saga_user_id. A namespace_list erasure may
    # run loom-only (`external=false`): the backends erase per namespace — Langfuse
    # looks up traces by tag, ClickStack counts then mutates each OTel table — and a
    # 200-namespace GC of throwaway bench namespaces is not what they are for.
    if not external:
        log.info(
            "erasure: external backends skipped for a loom-only namespace_list saga "
            "(%d namespaces)",
            len(erasure_mutations.namespaces_of(namespace)),
        )
    for backend in erasure_backends.all_backends() if external else []:

        async def _delete_each(b: ExternalEraseBackend = backend) -> int:
            return await erasure_backends.delete_namespaces(
                b, org, erasure_mutations.namespaces_of(namespace)
            )

        await _step(
            f"{backend.name}.delete_namespace",
            _delete_each,
            stub=isinstance(backend, StubBackend),
        )
    # The held documents the steps skipped, kept until their holds are released.
    await _step(
        "erasure_hold_waits.record",
        _marked,
        lambda o, ns: _record_waits(o, "namespace", ns, row),
    )
    # Verified forgetting: the census is the last step and the
    # only one that can fail the saga on its own evidence.
    await _step(
        "verify.residue",
        _marked,
        lambda o, ns: _step_verify_residue(o, "namespace", ns, verify),
    )
    return results


async def _saga_session(
    org: str,
    scope_value: str,
    *,
    completed: set[str],
    row: RequestRow,
    verify: dict[str, Any],
) -> list[_ErasureStepResult]:
    """One session's raw turns: its steps, then the census. No external backend holds a
    session's turns, and none is an authority's own step (`SESSION_STEPS`)."""
    session = parse_session_scope(scope_value)
    results: list[_ErasureStepResult] = []

    async def _step(name: str, fn: Callable[..., Awaitable[int]], *args: Any) -> None:
        results.append(
            await _do_step(step_name=name, step_fn=lambda: fn(*args), completed=completed, row=row)
        )

    for name, fn in SESSION_STEPS:
        await _step(name, fn, org, session.namespace, session.session_id)
    await _step("verify.residue", _step_verify_residue, org, "session", scope_value, verify)
    return results
