"""Erasures after a restore (`loom reconcile`).

A restore loses what was written after its point, and with it the effect of the
erasures made after it in the restored store. Each store records them for the other:
Postgres in `loom.erasure_ledger`, ClickHouse in `loom.erasure_requests`.

- An erasure the other store records as completed after the point runs again (`replay`)
  on the restored store, with no census: it would count the other store, which holds
  the user's later writes. A step the restored copy shows ran before the point (the
  saga was still running then) is not run again, for the same reason: the restored
  checkpoint's `steps_completed`, or the `pg_steps` the Postgres ledger row records in
  each Postgres step's own transaction. After a ClickHouse restore the steps are every
  one but the Postgres authority's own (they hold, and running them again would delete
  what the user wrote after the erasure), `memory.refusals.delivered`, which
  rolling-upgrade rule 153 explains, `worker_credentials.revoke`, which would ask a
  worker about accounts written after the erasure, and `authority_copy.forget`, which
  reaches a pre-copy, something only a ClickHouse-authority deployment has. The
  erasure's ClickHouse row reads `failed` with REPLAY_PENDING_REASON while they run, a
  row the recovery worker never resumes, and the saga's `completed` row and
  `erasure.completed` audit row (actor REPLAY_ACTOR) once all ran. After a Postgres
  restore only the Postgres steps run, on the restored copy, which holds nothing written
  after the point, and the `loom.erasure_ledger` row is completed once they ran;
  ClickHouse's row and audit trail are as they were; a user erasure's `chunk_vectors.drop`
  runs then too, since its resets of the document vector index are Postgres rows the ledger
  row does not record (`PG_USER_STEPS`). Either way the replay answers' step runs too: it
  drops the org's whole cache, in both stores, as in any erasure. A step that fails is
  reported, and the reconcile is run again; the next run selects the erasure again from the
  other store.
- An erasure with no terminal state is left to the recovery worker (`requeue`): after a
  ClickHouse restore its checkpoint is written again with every step to run but the
  Postgres ones the ledger records as committed (when the restored row shows it ended,
  completed or abandoned, the ledger row is marked so instead); after a Postgres
  restore its ledger row, and its checkpoint with the Postgres steps the restore undid, a
  user erasure's `chunk_vectors.drop` and both refusal captures reopened.
- After a Postgres restore, before either runs, the refusal rows the captures of each
  erasure the other store lists recorded, or of one it records as abandoned since the
  point or left pending by a replay, are copied back from ClickHouse's
  `loom.memory_refusals`, where each capture page also writes them (`copy_refusals`): a
  capture run again reads only what ClickHouse still holds, and a replay runs none.
- An abandoned erasure (out of attempts) is not run: the operator's `loom
  erasure-re-verify` owns it. After a Postgres restore a user erasure abandoned since the
  point, or left pending by a replay, runs its `chunk_vectors.drop` again all the same
  (`drop_index_again`): the restore may have brought back its pending reset, and `--resume`
  skips the step once ClickHouse's checkpoint lists it.

External backends are not restored, so their steps are never run again. Every step is
idempotent, so a reconcile cut off is run again whole.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, Literal

from server.core import pg
from server.core.datetimes import to_naive_utc
from server.core.naming import is_mirror_name
from server.erasure.api.erasure import ErasureRequestInput
from server.erasure.app.saga import (
    RECOVERY_WORKER_ACTOR,
    audit_actor,
    audit_namespace,
    checkpoint,
    request_row_template,
)
from server.erasure.app.saga_steps import (
    CH_AUTHORITY_STEPS,
    NAMESPACE_STEPS,
    PG_AUTHORITY_STEPS,
    PG_ONLY_STEPS,
    SESSION_STEPS,
    USER_STEPS,
    ErasureStepError,
    erased_scope,
)
from server.erasure.domain.failure_reason import REPLAY_PENDING_REASON
from server.erasure.domain.scopes import parse_namespace_list, parse_session_scope, shown_scope
from server.erasure.store import ledger as erasure_ledger
from server.erasure.store import mutations as erasure_mutations
from server.erasure.store import pg_ledger
from server.erasure.store import refusals as refusal_steps
from server.erasure.store.rows import RequestRow
from server.observability import audit

# The actor a replay's ledger rows and audit row name: a command, no principal.
REPLAY_ACTOR = "loom-reconcile"

Restored = Literal["clickhouse", "postgres"]


async def completed_since(restored: Restored, point: datetime) -> list[dict[str, Any]]:
    """The erasures the other store records as completed after `point`, oldest first."""
    if restored == "clickhouse":
        return await pg_ledger.completed_since(point)
    return await erasure_ledger.completed_since(point)


async def still_open(restored: Restored) -> list[dict[str, Any]]:
    """The erasures the other store records with no terminal state."""
    if restored == "clickhouse":
        return await pg_ledger.still_open()
    return await erasure_ledger.still_open()


async def stopped_users(point: datetime) -> list[dict[str, Any]]:
    """The user erasures ClickHouse records as abandoned since `point` or left pending by a
    replay (`erasure_ledger.stopped_since`): a Postgres restore's reconcile neither runs
    them again nor requeues them, and runs only their index drop again."""
    stopped = await erasure_ledger.stopped_since(point)
    return [entry for entry in stopped if entry["scope_type"] == "user_id"]


# The steps with a Postgres side: the authority's own, and the replay answers' (a cache
# with a Postgres copy), which a Postgres restore undoes.
PG_STEPS = PG_ONLY_STEPS | {"idempotency.delete"}

# A user saga's too: its `chunk_vectors.drop` writes a `drop: pending` reset of the document
# vector index before the partition drop and a `drop: done` reset after it, Postgres rows
# that mark nothing in `pg_steps`. A restore between the two brings the pending one back,
# and the build waits on it until the step runs again.
PG_USER_STEPS = PG_STEPS | {"chunk_vectors.drop"}


def _pg_steps(scope_type: str) -> frozenset[str]:
    """The steps of a scope's saga a Postgres restore undoes."""
    return PG_USER_STEPS if scope_type == "user_id" else PG_STEPS


# The refusal captures. Under the Postgres authority their rows are Postgres rows, one
# transaction a page, so a Postgres restore can undo some while ClickHouse's checkpoint
# still lists the step.
_CAPTURES = frozenset({"memory.refusals", "memory.refusals.delivered"})


async def copy_refusals(entries: Sequence[Mapping[str, Any]], point: datetime) -> int:
    """Copy back into Postgres, from their ClickHouse twin, the refusal rows the captures
    of each erasure in `entries` recorded, and of each abandoned since `point` or left
    pending by a replay (`erasure_ledger.stopped_since`), before any step runs again: a
    Postgres restore to `point` undid those committed after it, and no capture can record
    them again once a later step removed their sources. The rows read."""
    copied = 0
    for entry in [*entries, *await erasure_ledger.stopped_since(point)]:
        org, scope_type, value = entry["org"], entry["scope_type"], entry["scope_value"]
        if scope_type == "user_id":
            copied += await refusal_steps.copy_twin(org, "user_id", value)
        elif scope_type in ("namespace", "namespace_list"):
            # As the captures ran: over each namespace of the saga's scope, its mirrors too.
            scope = parse_namespace_list(value) if scope_type == "namespace_list" else value
            async with erased_scope(org, "namespace", scope) as expanded:
                for ns in sorted(set(erasure_mutations.namespaces_of(expanded))):
                    copied += await refusal_steps.copy_twin(org, "namespace", ns)
    return copied


def _saga_steps(scope_type: str) -> tuple[tuple[str, Any], ...]:
    """The Loom steps of a scope's saga, in saga order."""
    if scope_type == "user_id":
        return USER_STEPS
    if scope_type == "session":
        return SESSION_STEPS
    return NAMESPACE_STEPS


def _replayed(scope_type: str, restored: Restored) -> list[tuple[str, Any]]:
    """The Loom steps a replay runs on the restored store, in saga order (the external
    backends and the census are never among them). A session saga's steps all reach
    ClickHouse only, so a Postgres restore replays none of them."""
    steps = _saga_steps(scope_type)
    if restored == "clickhouse":
        left_out = PG_AUTHORITY_STEPS | CH_AUTHORITY_STEPS
        return [(n, step) for n, step in steps if n not in left_out]
    return [(n, step) for n, step in steps if n in _pg_steps(scope_type)]


def _request(
    entry: Mapping[str, Any], actor: str = REPLAY_ACTOR
) -> tuple[ErasureRequestInput, RequestRow]:
    input = ErasureRequestInput(
        org=entry["org"],
        scope_type=entry["scope_type"],
        scope_value=entry["scope_value"],
        requester=str(entry.get("requester") or REPLAY_ACTOR),
        urgency="urgent" if entry.get("urgency") == "urgent" else "normal",
    )
    row = request_row_template(
        erasure_id=str(entry["id"]),
        input=input,
        actor=actor,
        requested_at=to_naive_utc(entry["requested_at"]),
        attempts=1,
        mirror_marked=bool(entry.get("mirror_marked")),
    )
    return input, row


async def _promote_mark(row: RequestRow) -> None:
    # A failed persistence must already make this run's later output opaque.
    row["mirror_marked"] = True
    if pg.enabled():
        await pg_ledger.record(row)
    await erasure_ledger.promote_mirror_mark(str(row["org"]), str(row["id"]))


async def _retain_mark(row: RequestRow) -> None:
    current = await erasure_ledger.mirror_mark(str(row["org"]), str(row["id"]))
    if current or row.get("mirror_marked"):
        await _promote_mark(row)


async def replay(entry: Mapping[str, Any], restored: Restored, point: datetime) -> str:
    """Run a completed erasure `entry` again on the restored store, restored to `point`,
    under its own id; "completed" once every step ran, else the `ErasureStepError` of the
    first that failed. Its completed row carries no census (`erasure-re-verify` reads it
    unverified): one would count the other store's later writes."""
    input, row = _request(entry)
    await _retain_mark(row)
    erasure_id = str(entry["id"])
    completed_at = to_naive_utc(entry["completed_at"])
    if restored == "postgres":
        await pg_ledger.record(row)
        # A Postgres step the restored copy records as committed ran before the point:
        # run again, it would delete what the user wrote after it.
        marked = await pg_ledger.pg_steps(input.org, erasure_id)
        steps = [s for s in _replayed(input.scope_type, restored) if s[0] not in marked]
        await _run_steps(input, erasure_id, steps, row)
        await pg_ledger.complete(input.org, erasure_id, completed_at)
        return "completed"
    # What the restored ledger says, from a row checkpointed before the point (its steps'
    # deletes are in every table the backup copied after its start) or one an earlier
    # run of the reconcile wrote: completed, nothing runs again; still running, the
    # steps it names as done do not (the saga was running at the point). The pending
    # row keeps that list for a run again.
    trusted = await erasure_ledger.trusted_row(
        input.org, erasure_id, before=point, actor=REPLAY_ACTOR
    )
    if trusted is not None and trusted.get("mirror_marked") and not row.get("mirror_marked"):
        await _promote_mark(row)
    if trusted is not None and trusted["status"] == "completed":
        return "completed"
    done = set(trusted["done"]) if trusted is not None else set()
    await checkpoint(
        row=row,
        status="failed",
        steps_completed=sorted(done),
        current_step=len(done),
        failure_reason=REPLAY_PENDING_REASON,
    )
    steps = [s for s in _replayed(input.scope_type, restored) if s[0] not in done]
    await _run_steps(input, erasure_id, steps, row)
    names = [n for n, _ in _saga_steps(input.scope_type)]
    await checkpoint(
        row=row,
        status="completed",
        steps_completed=sorted(names),
        current_step=99,  # the saga's terminal row
        completed_at=completed_at,
    )
    await audit.emit(
        event_type="erasure.completed",
        org=input.org,
        namespace=audit_namespace(input.scope_type, input.scope_value),
        actor=audit_actor(row),
        subject={
            "erasure_id": erasure_id,
            "scope_type": input.scope_type,
            "scope_value": shown_scope(input.scope_type, input.scope_value),
            "requester": input.requester,
            "replayed": True,
        },
        request_id=erasure_id,
    )
    return "completed"


async def _run_steps(
    input: ErasureRequestInput, erasure_id: str, steps: list[tuple[str, Any]], row: RequestRow
) -> None:
    """`steps` in order over the erasure's scope, as its saga runs them: each under its
    name in the mutation tag, its failure an `ErasureStepError` naming it."""
    from server.core import namespace_write_marks as marks

    # As `run_saga` sets them.
    scope: str | list[str] = input.scope_value
    if input.scope_type == "namespace_list":
        scope = parse_namespace_list(input.scope_value)
    if input.scope_type == "user_id":
        await marks.bump(input.org, marks.ORG_WIDE, "erasure")
    with (
        erasure_mutations.saga_scope(erasure_id),
        erasure_mutations.recorded_scope(row["requested_at"]),
    ):
        for name, step in steps:
            with erasure_mutations.step_scope(name):
                try:
                    if input.scope_type == "user_id":
                        await step(input.org, scope)
                    elif input.scope_type == "session":
                        # One session of one namespace: it names no mirror.
                        session = parse_session_scope(input.scope_value)
                        await step(input.org, session.namespace, session.session_id)
                    else:
                        async with erased_scope(input.org, "namespace", scope) as expanded:
                            if not row.get("mirror_marked") and any(
                                is_mirror_name(ns)
                                for ns in erasure_mutations.namespaces_of(expanded)
                            ):
                                await _promote_mark(row)
                            await step(input.org, expanded)
                except Exception as e:
                    raise ErasureStepError(name, e) from e


async def requeue(entry: Mapping[str, Any], restored: Restored, point: datetime) -> None:
    """Leave an open erasure `entry` to the recovery worker on the store restored to
    `point`."""
    # The saga the recovery worker resumes keeps this actor on every row it writes: not
    # REPLAY_ACTOR, whose rows a later reconcile trusts whatever their time.
    input, row = _request(entry, actor=RECOVERY_WORKER_ACTOR)
    await _retain_mark(row)
    if restored == "postgres":
        await pg_ledger.record(row)
        # The restore undid the Postgres steps that committed after its point; those the
        # restored copy records stay done (a step commits its mark before ClickHouse's
        # checkpoint names it), so the resume leaves later writes alone.
        kept = await pg_ledger.pg_steps(input.org, str(entry["id"]))
        done = set(entry.get("steps_completed") or [])
        # The captures run again: the scope's intake is still blocked, so a rerun refuses
        # no later write. A refusal the restore undid whose rows a later step removed is
        # among those `copy_refusals` copied back before this runs.
        steps = sorted((done - _pg_steps(input.scope_type) - _CAPTURES) | kept)
        row["attempts"] = int(entry.get("attempts") or 1)
    else:
        # The erasure ended before the point, but its Postgres ledger row missed it (a
        # completion `saga._complete_ledger_row` could not write, an abandonment
        # `recovery._abandon` could not): the restored row says so, and is left as it is.
        trusted = await erasure_ledger.trusted_row(
            input.org, str(entry["id"]), before=point, actor=REPLAY_ACTOR
        )
        if trusted is not None and trusted.get("mirror_marked") and not row.get("mirror_marked"):
            await _promote_mark(row)
        if trusted is not None and trusted["status"] in ("completed", "abandoned"):
            ended = trusted["status"]
            mark = pg_ledger.complete if ended == "completed" else pg_ledger.abandon
            await mark(input.org, str(entry["id"]), trusted["completed_at"])
            return
        # ClickHouse lost every checkpoint after its point: every step runs again but the
        # Postgres ones the live authority records as committed. The resumed saga is an
        # ordinary one: its external steps, its census and its announcement run.
        steps = sorted(set(entry.get("pg_steps") or []))
    await checkpoint(
        row=row,
        status="in_progress",
        steps_completed=steps,
        current_step=len(steps),
    )


async def drop_index_again(entry: Mapping[str, Any]) -> str:
    """Run the `chunk_vectors.drop` of a user erasure `entry` from `stopped_users` again
    after a Postgres restore; "completed" once it ran. Its two resets of the document vector
    index are Postgres rows, so the restore may have brought back its `drop: pending` one,
    on which the index build waits for good, while ClickHouse's checkpoint may list the
    step and the census finds nothing of the user in `loom.chunk_vectors` to reopen it. The
    step finds the namespace by that row (`index_state.pending_drops`) and writes its
    `drop: done` reset over it."""
    input, row = _request(entry)
    drop = [(name, step) for name, step in USER_STEPS if name == "chunk_vectors.drop"]
    await _run_steps(input, str(entry["id"]), drop, row)
    return "completed"
