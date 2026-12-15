"""Review records of decisions, written and projected (docs/architecture/memory-architecture.md,
"Decision reviews"). The records in `loom.decision_reviews` are the truth of a decision's
confirmation; `loom.memory.verified_by` is their projection, written only here
(`sync_projection`) or by memory.verify from `on_verify`'s plan.

`decision.review` (a person's confirm, or the withdrawal of their own confirmation),
`memory.verify` and `stewardship.review` of a decision write their record under the
decision's review lease, then the attestation the records project. A write that fails
after its record stands is finished by a retry (a repeat, which writes no record) or by
the review leg of the decision_cascade worker, which reconciles every decision with a new
record and stores an upgrade record for each attestation no record explains.

Records and the leg are written only once every replica runs the build that reads them
(`review_fleet_ready`)."""

from __future__ import annotations

import asyncio
import itertools
import logging
import re
import time
import uuid
from collections import defaultdict
from collections.abc import AsyncIterator, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from typing import Any, Final, Literal, NamedTuple

from server.auth import aliases, machines
from server.auth.authz import row_in_scope
from server.core import ch, leases, org_registry
from server.core.ch import own_write_reads
from server.core.datetimes import naive_utc_now, parse_iso_dt, to_naive_utc, utc_now
from server.core.errors import (
    AuthInsufficientError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.hashing import served_content_sha256
from server.erasure.app import ledger_reads
from server.erasure.domain.scopes import ERASED, may_cover
from server.knowledge.app import discussion_reads
from server.knowledge.app.discussion_reads import ItemFacts
from server.memory.api.models_decision import DecisionReviewInput, DecisionReviewOutput
from server.memory.app.decision_trust import (
    caller_aliases,
    cited_facts,
    fallback_origins,
    is_mined,
    own_edge,
    review_offer,
    row_facts,
)
from server.memory.app.id_namespace import namespace_for_id
from server.memory.app.log_once import LogOnce
from server.memory.app.provenance import deciding_actor
from server.memory.domain import trust
from server.memory.domain.lineage import LineageEdge, MemoryKey, parse_citation
from server.memory.domain.review_copy import CHANGED, ERROR_COPY, refusal_text
from server.memory.domain.review_state import (
    DECISION_REVIEW_MIGRATION,
    HASH,
    MARKED_WRONG,
    NOT_A_DECISION,
    NOTHING_TO_WITHDRAW,
    PERSON_REQUIRED,
    REVIEW_HISTORY_FULL,
    Confirmation,
    Projection,
    ReviewRecord,
    RowFacts,
    adopted,
    attestation_agrees,
    derive_confirmation,
    kind_of,
    next_at,
    next_second,
    own_standing,
    projection,
    repeat_of,
    stands_at,
)
from server.memory.store import decision_reviews as store
from server.memory.store import decision_sources
from server.memory.store.pg_memory import AdmissionContendedError, HeadMoved
from server.memory.store.reads import heads_by_ids
from server.memory.store.rows import MemoryRow
from server.observability import audit, degradations
from server.operations.base import Role
from server.workers import pass_context
from server.workers.status import set_worker_identity

log = logging.getLogger(__name__)

WORKER: Final = "decision_cascade"
REVIEW_LEASE_TTL_S: Final = 15  # not a setting: one review's reads and writes
FLEET_READY_CACHE_S: Final = 60  # not a setting: a true fleet answer is kept this long
RECONCILE_ACTOR: Final = "process:loom-review-reconcile"
PROJECTION_ATTEMPTS: Final = 3  # not a setting: re-reads of a head that moved
BACKFILL_ROWS: Final = 500  # not a setting: one statement's page per namespace per pass
BACKFILL_EVERY_S: Final = 6 * 3600  # not a setting: the backfill's period once it found none
RECONCILE_MARGIN_S: Final = 120  # not a setting: the review lease's TTL plus clock skew
PENDING_MAX: Final = 500  # not a setting: rows the leg could not repair, read again next pass
# What this build's leg repairs; a stored state naming fewer steps is read as no cursor.
CONVERGES: Final = ("projection",)
_VERIFY: Final = "memory.verify"
_STEWARD: Final = "stewardship.review"
_REVIEW: Final = "decision.review"
_ROLLOUT: Final = "not every replica records decision reviews yet; retry once the rollout is done"
_NOT_FOUND: Final = "no decision with that id"
_SHA256: Final = re.compile(r"[0-9a-f]{64}")
# The confirmation states under which a decision's check flags read as checked.
_CHECKED: Final = ("confirmed", "corrected")
_BUSY: Final = "another review of this decision is being saved; retry"
_LAPSED: Final = "the review's hold lapsed; retry it"
_CHANGED: Final = "the decision changed since it was read; read it again and review what it says"

_ready_until = 0.0
_logged = LogOnce()


class VerifyPlan(NamedTuple):
    """What memory.verify writes for a decision: the projection, and whether to write it
    (False only for a revoke that wrote no record while the stored attestation agrees)."""

    projection: Projection
    write: bool


class LegCounts(NamedTuple):
    reconciled: int = 0
    backfilled: int = 0


class ProjectionBehind(Exception):
    """The attestation still differs from what the records project: a retry of the action
    or the review leg writes it."""


# Inside `via`, the `repeat` of the op whose own records already stand while memory.verify
# writes their projection; None outside it.
_VIA_REPEAT: ContextVar[bool | None] = ContextVar("decision_review_via", default=None)


@contextmanager
def via(*, repeat: bool) -> Iterator[None]:
    """While set, `on_verify` inserts no record: the op (stewardship.review) wrote its
    own, and memory.verify writes only their projection. `repeat`: the op found its
    actor's confirmation standing and wrote none, so the projection moves `verified_at`
    past every record as a repeat's does; otherwise it takes the op's new record's time."""
    token = _VIA_REPEAT.set(repeat)
    try:
        yield
    finally:
        _VIA_REPEAT.reset(token)


async def review_fleet_ready() -> bool:
    """Every live replica runs a build that reads review records; a true answer is kept
    FLEET_READY_CACHE_S, a false one never."""
    global _ready_until
    if time.monotonic() < _ready_until:
        return True
    ready = await machines.fleet_at(ch.get_client(), DECISION_REVIEW_MIGRATION)
    if ready:
        _ready_until = time.monotonic() + FLEET_READY_CACHE_S
    return ready


@asynccontextmanager
async def review_lease(org: str, memory_id: str, *, wait_s: float = 5.0) -> AsyncIterator[None]:
    """Hold the decision's review lease for the block: one review's reads, record and
    writes at a time. Busy, unavailable or lapsed answers 503 OVERLOADED; a lapsed hold
    may leave the record standing, and the retry takes the repeat path. A lease failure
    of the block's own writes goes up as it is: a lease store outage is no contention."""
    name = f"decision_review:{org}:{memory_id}"
    held = False
    try:
        async with leases.cluster_lease(name, ttl_s=REVIEW_LEASE_TTL_S, wait_s=wait_s):
            held = True
            yield
    except (leases.LeaseBusy, leases.LeaseUnavailable) as e:
        if held:
            raise
        retry = 1 if isinstance(e, leases.LeaseBusy) else 2
        raise OverloadedError(_BUSY, retry_after_s=retry) from e
    except leases.LeaseLost as e:
        if e.args != (name,):
            raise
        raise OverloadedError(_LAPSED, retry_after_s=2) from e


def _now() -> datetime:
    return utc_now()


def _second(at: datetime | None) -> datetime | None:
    """A projection time as `loom.memory.verified_at` stores it: naive UTC, whole seconds."""
    return None if at is None else to_naive_utc(at.replace(microsecond=0))


def _identity(row: MemoryRow) -> dict[str, Any]:
    return {
        "namespace": row.namespace,
        "agent": row.agent,
        "user_id": row.user_id,
        "session_id": row.session_id,
        "memory_key": row.memory_key,
    }


def _new_record(
    row: MemoryRow,
    records: Sequence[ReviewRecord],
    *,
    action: str,
    via_op: str,
    actor: str,
    sha: str,
    participant: bool = False,
    note: str = "",
    withdraws: str = "",
) -> ReviewRecord:
    """A record of `action` on content `sha`, timed after every record."""
    newest = max((r.at for r in records), default=None)
    return ReviewRecord(
        review_id=uuid.uuid4().hex,
        memory_id=str(row.memory_id),
        action=action,
        via=via_op,
        actor=actor if actor == ERASED else trust.fold_principal(actor),
        at=next_at(_now(), newest),
        participant=participant,
        sha256_before=sha,
        sha256_after=sha,
        fields=(),
        note=note,
        withdraws=withdraws,
    )


def _stored_row(row: MemoryRow, r: ReviewRecord) -> dict[str, Any]:
    return store.record_row(
        row.org,
        _identity(row),
        r.memory_id,
        at=r.at,
        review_id=r.review_id,
        action=r.action,
        via=r.via,
        actor=r.actor,
        participant=r.participant,
        sha_before=r.sha256_before,
        sha_after=r.sha256_after,
        fields=r.fields,
        reason=r.reason,
        note=r.note,
        withdraws=r.withdraws,
    )


def _decision_records(read: store.RecordsRead, memory_id: str) -> list[ReviewRecord]:
    """The decision's records; a decision past the record limit refuses the review before
    anything is written."""
    try:
        return read.get(memory_id)
    except store.RecordsTooMany as e:
        raise ValidationError(ERROR_COPY[REVIEW_HISTORY_FULL], reason=REVIEW_HISTORY_FULL) from e


async def _records(row: MemoryRow) -> list[ReviewRecord]:
    """The row's records, read where its last record was written."""
    with own_write_reads():
        read = await store.records_of(row.org, [(row.namespace, str(row.memory_id))])
    return _decision_records(read, str(row.memory_id))


async def _spellings(org: str, subject: str) -> list[str]:
    return await aliases.spellings(org, subject) if subject else []


async def _erasure_reaching(
    org: str, namespace: str, actor: str, *, users_since: int, namespaces_since: int
) -> Literal["user", "namespace", "unreadable"] | None:
    """Which erasure an upgrade record by `actor` in `namespace` meets: a namespace erasure
    running since `namespaces_since`, else a user erasure of the actor in the ledger since
    `users_since`; "unreadable" when the ledger or the directory cannot be read."""
    margin = ledger_reads.LEDGER_CLOCK_MARGIN_S
    subject = trust.subject_of(actor) if actor.startswith(trust.HUMAN_PREFIX) else ""
    try:
        users, others, spellings = await asyncio.gather(
            ledger_reads.unfinished_reaching(org, namespace, None, users_since, margin),
            ledger_reads.unfinished_reaching(org, namespace, None, namespaces_since, margin),
            _spellings(org, subject),
        )
    except Exception as e:  # noqa: BLE001 — an unread ledger refuses the store
        log.warning("decision reviews: erasure ledger unread: %s", type(e).__name__)
        return "unreadable"
    if any(
        r["scope_type"] != "user_id"
        and may_cover(str(r["scope_type"]), str(r["scope_value"]), namespace)
        for r in others
    ):
        return "namespace"
    names = {s.casefold() for s in spellings}
    if any(
        r["scope_type"] == "user_id" and str(r["scope_value"]).casefold() in names for r in users
    ):
        return "user"
    return None


def _refused(on_unread: Literal["skip", "refuse"]) -> None:
    if on_unread == "refuse":
        raise OverloadedError(
            "a namespace erasure is running, or the erasure ledger could not be read; retry",
            retry_after_s=2,
        )


async def persist_adopted(
    org: str,
    namespace: str,
    row: MemoryRow,
    record: ReviewRecord,
    *,
    on_unread: Literal["skip", "refuse"],
) -> ReviewRecord | None:
    """Store the upgrade record `adopted` built for an attestation no record explains,
    unless an erasure forbids it, and answer the record as stored: by `<erased>` when a
    user erasure of its actor is in the ledger (it never scrubbed `verified_by`); nothing
    while a namespace erasure runs or the ledger cannot be read (`refuse`: 503, `skip`:
    None). The ledger is read again after the insert, so an erasure that began meanwhile
    deletes or scrubs what was stored."""
    started = int(time.time())
    hit = await _erasure_reaching(
        org, namespace, record.actor, users_since=0, namespaces_since=started
    )
    if hit in ("namespace", "unreadable"):
        _refused(on_unread)
        return None
    stored = replace(record, actor=ERASED) if hit == "user" else record
    await store.insert_records([_stored_row(row, stored)])
    again = await _erasure_reaching(
        org, namespace, record.actor, users_since=started, namespaces_since=started
    )
    if again is None or (again == "user" and stored.actor == ERASED):
        return stored
    await store.delete_by_review_ids(org, namespace, record.memory_id, [record.review_id])
    if again != "user":
        _refused(on_unread)
        return None
    stored = replace(record, actor=ERASED)
    await store.insert_records([_stored_row(row, stored)])
    return stored


def _unstored(
    records: Sequence[ReviewRecord], folded: Sequence[ReviewRecord]
) -> ReviewRecord | None:
    """The upgrade record `adopted` added to `records`, or None."""
    known = {r.review_id for r in records}
    return next((r for r in folded if r.review_id not in known), None)


async def _adopted_stored(row: MemoryRow, facts: RowFacts) -> list[ReviewRecord]:
    """The row's records, adopted, with the upgrade record stored first (`_store_adopted`)."""
    return adopted(await _store_adopted(row, facts, await _records(row)), facts)


async def _store_adopted(
    row: MemoryRow, facts: RowFacts, records: list[ReviewRecord]
) -> list[ReviewRecord]:
    """`records`, the row's stored records, with the upgrade record of an attestation no
    record explains stored and added: a review never writes over a confirmation it does
    not hold as a record. An erasure that forbids storing it refuses the review (503)."""
    extra = _unstored(records, adopted(records, facts))
    if extra is None:
        return records
    stored = await persist_adopted(row.org, row.namespace, row, extra, on_unread="refuse")
    return [*records, stored] if stored is not None else records


async def on_verify(row: MemoryRow, *, actor: str, revoke: bool, sha: str) -> VerifyPlan:
    """memory.verify of a decision, under its review lease: the record the call makes, if
    any, and the projection memory.verify writes. An attestation by an actor whose
    confirmation already stands at this content writes no record and still moves
    `verified_at` past every record (what clears an out-of-date mark); a revoke writes
    `cleared` only when a confirmation or a process check stands at this content. Under
    `via` the op's own records stand already and none is written. `row` is the head read
    under the lease."""
    facts = row_facts(row, current_sha256=sha)
    records = await _adopted_stored(row, facts)
    repeat = None if revoke else repeat_of(records, actor=actor, current_sha256=sha)
    new: ReviewRecord | None = None
    via_repeat = _VIA_REPEAT.get()
    if via_repeat is not None:
        if not via_repeat:
            repeat = None  # the confirm the op just wrote is what `repeat_of` found
    else:
        if revoke and stands_at(records, sha):
            new = _new_record(row, records, action="cleared", via_op=_VERIFY, actor=actor, sha=sha)
        elif repeat is None and not revoke:
            action = "process_checked" if actor.startswith(trust.PROCESS_PREFIX) else "confirm"
            new = _new_record(row, records, action=action, via_op=_VERIFY, actor=actor, sha=sha)
        if new is not None:
            await store.insert_records([_stored_row(row, new)])
    after = [*records, new] if new is not None else records
    proj = projection(after, current_sha256=sha, head_actor=facts.head_actor)
    if repeat is not None and proj.actor and repeat.action in kind_of(proj.actor):
        proj = Projection(proj.actor, next_second(_now(), max(r.at for r in after)))
    write = not revoke or new is not None or not attestation_agrees(facts, after, proj)
    return VerifyPlan(proj, write)


async def on_stewardship(row: MemoryRow, *, result: str, actor: str) -> bool:
    """stewardship.review of a decision, under its own review lease, released before the
    memory.verify that follows takes it: `confirmed` records a confirm (none for the
    steward's repeat); `correction_requested` clears a standing confirmation or process
    check; `needs_evidence` clears one and records the request unless one stands. Where
    no verify follows (a result other than `confirmed` on `row`'s columns that attest
    nothing) it writes the projection itself. The records fold the head read under the
    lease; one gone or holding other content than `row`, the content the steward
    reviewed, refuses (409) before anything is written. True for the steward's repeat of
    a confirmation (`via`'s `repeat`)."""
    async with review_lease(row.org, str(row.memory_id)):
        sha = trust.row_content_sha256(row)
        head = await _head(row.org, row.namespace, str(row.memory_id))
        live = trust.row_content_sha256(head) if head is not None else ""
        if head is None or live != sha:
            raise PreconditionFailedError(
                _CHANGED,
                # A refusal leaves no audit row, so it carries no hash of a `high` row.
                current_sha256="" if head is None or head.sensitivity == "high" else live,
            )
        facts = row_facts(head, current_sha256=sha)
        records = await _adopted_stored(head, facts)
        new: list[ReviewRecord] = []
        repeat = False

        def record(action: str) -> None:
            new.append(
                _new_record(
                    head, [*records, *new], action=action, via_op=_STEWARD, actor=actor, sha=sha
                )
            )

        if result == "confirmed":
            repeat = repeat_of(records, actor=actor, current_sha256=sha) is not None
            if not repeat:
                record("confirm")
        else:
            if stands_at(records, sha):
                record("cleared")
            folded = derive_confirmation(
                [*records, *new], current_sha256=sha, head_actor=facts.head_actor
            )
            if result == "needs_evidence" and not folded.needs_evidence:
                record("needs_evidence")
        await store.insert_records([_stored_row(head, r) for r in new])
        # `row`'s columns, as the caller's choice of whether a verify follows reads them.
        if result != "confirmed" and not trust.attests(row.verified_by, row.verified_sha256, sha):
            await _project_now(head, actor=actor, cause=result)
        return repeat


async def _project_now(row: MemoryRow, *, actor: str, cause: str) -> None:
    """The projection a stewardship result no memory.verify follows: from the records and
    head read again; one still behind is left to the leg."""
    try:
        head, records = await _reread(row.org, row.namespace, str(row.memory_id))
        if head is not None:
            await sync_projection(head, records, cause=cause, caller=actor)
    except Exception as e:  # noqa: BLE001 — the record stands; the leg finishes the rest
        log.warning("stewardship.review: projection of %s behind: %s", row.memory_id, e)
        degradations.partial("stewardship.review", "followup_behind", e)


async def _head(org: str, namespace: str, memory_id: str) -> MemoryRow | None:
    """The decision's head, read where its last write went: under the review lease, the
    version another review wrote while this one waited for it."""
    with own_write_reads():
        heads = await heads_by_ids(org, namespace, [memory_id], strong=True)
    return heads.get(memory_id)


async def _reread(
    org: str, namespace: str, memory_id: str
) -> tuple[MemoryRow | None, list[ReviewRecord]]:
    """The decision's head and records, read where their last writes went."""
    with own_write_reads():
        head, read = await asyncio.gather(
            _head(org, namespace, memory_id), store.records_of(org, [(namespace, memory_id)])
        )
    return head, read.get(memory_id)


async def sync_projection(
    row: MemoryRow, records: Sequence[ReviewRecord], *, cause: str, caller: str
) -> int | None:
    """Rewrite the attestation columns to what `adopted(records, row)` projects, when they
    disagree; the version written, None when nothing was (the columns agree, or the head
    is gone). An upgrade record (an attestation a build
    without decision reviews wrote after every record) is stored before any rewrite, which
    would otherwise erase the only trace of that confirmation. A head that moved is read
    again, at most PROJECTION_ATTEMPTS times; a memory deletion's fence raises at once."""
    from server.memory.app.verify import write_attestation

    for _ in range(PROJECTION_ATTEMPTS):
        facts = row_facts(row)
        folded = adopted(records, facts)
        proj = projection(folded, current_sha256=facts.current_sha256, head_actor=facts.head_actor)
        if attestation_agrees(facts, folded, proj):
            return None
        if (extra := _unstored(records, folded)) is not None:
            stored = await persist_adopted(row.org, row.namespace, row, extra, on_unread="skip")
            if stored is None:
                raise ProjectionBehind("an attestation no record explains could not be stored")
            records = [*records, stored]
            folded = adopted(records, facts)
            proj = projection(
                folded, current_sha256=facts.current_sha256, head_actor=facts.head_actor
            )
            if attestation_agrees(facts, folded, proj):
                return None
        try:
            version = await write_attestation(
                row, actor=proj.actor, verified_at=_second(proj.at), sha=facts.current_sha256
            )
        except (HeadMoved, AdmissionContendedError, OverloadedError):
            head, records = await _reread(row.org, row.namespace, str(row.memory_id))
            if head is None:
                return None
            row = head
            continue
        await audit.emit(
            "decision.review.projection",
            org=row.org,
            namespace=row.namespace,
            actor=caller,
            subject={
                "memory_id": str(row.memory_id),
                "cause": cause,
                "projected_actor": proj.actor,
            },
        )
        return version
    raise ProjectionBehind(f"the attestation of {row.memory_id} moved {PROJECTION_ATTEMPTS} times")


# ---------------------------------------------------------------------------------------
# decision.review


class _ReviewReads(NamedTuple):
    """What a review decides on, read under the decision's review lease."""

    head: MemoryRow | None  # gone or past its expiry: None
    records: store.RecordsRead
    edge: LineageEdge | None  # the row's own edge, for a mined decision
    cite: tuple[str, list[str]] | None  # its citation: (doc_namespace, candidate uris)
    document: ItemFacts | None  # the cited document's facts, for the participant match
    aliases: list[str]  # the caller's lower-cased spellings
    can_write: bool


async def handle_decision_review(input: DecisionReviewInput) -> DecisionReviewOutput:
    """decision.review: confirm a decision, or withdraw your own confirmation. The records
    are the source of truth; `verified_by` is their projection, rewritten through the
    memory write path. The action runs under the decision's review lease, so two reviews
    of one decision are ordered, and decides on the head read under it."""
    if not await review_fleet_ready():
        raise OverloadedError(_ROLLOUT, retry_after_s=30)
    row = await _reviewed_row(input.org, input.memory_id)
    actor = trust.fold_principal(deciding_actor())
    if not actor:
        reason = PERSON_REQUIRED
        raise AuthInsufficientError(
            refusal_text(input.action, reason, origin="recorded"), reason=reason
        )
    if input.action == "confirm":
        _check_hash(row, input.if_match_sha256)  # refused early; decided under the lease
    async with review_lease(row.org, str(row.memory_id)):
        return await _review(input, row, actor)


async def _reviewed_row(org: str, memory_id: str) -> MemoryRow:
    """The decision `memory_id` names, in the one namespace holding it that the caller
    reads: a row the caller cannot read answers as a missing one."""
    ns = await namespace_for_id(org, memory_id, Role.VIEWER, strong=True)
    row = await _live_head(org, ns, memory_id) if ns is not None else None
    if row is None:
        raise NotFoundError(_NOT_FOUND, memory_id=memory_id)
    if row.memory_type != "decision":
        message = ERROR_COPY[NOT_A_DECISION].format(memory_type=row.memory_type)
        raise ValidationError(message, reason=NOT_A_DECISION)
    return row


async def _live_head(org: str, namespace: str, memory_id: str) -> MemoryRow | None:
    """The decision's head (`_head`); None when gone or past its expiry."""
    head = await _head(org, namespace, memory_id)
    expired = (
        head is not None
        and head.expires_at is not None
        and to_naive_utc(head.expires_at) <= naive_utc_now()
    )
    return None if expired else head


def _check_hash(row: MemoryRow, if_match: str) -> str:
    """The row's content hash, which `if_match` must name: 422 for a malformed hash, 409
    for one of another content."""
    if not _SHA256.fullmatch(if_match):
        raise ValidationError(ERROR_COPY[HASH], reason=HASH, field="if_match_sha256")
    sha = served_content_sha256(row.value)
    if sha != if_match:
        # A refusal leaves no audit row, so it carries no hash of a `high` row.
        raise PreconditionFailedError(
            CHANGED, current_sha256="" if row.sensitivity == "high" else sha
        )
    return sha


async def _review(input: DecisionReviewInput, row: MemoryRow, actor: str) -> DecisionReviewOutput:
    """The review under the lease: decide on the head and records read now, record the
    action (none for a repeat), converge the attestation, and answer."""
    reads = await _review_reads(row)
    head = reads.head
    if head is None:
        raise NotFoundError(_NOT_FOUND, memory_id=input.memory_id)
    sha = (
        _check_hash(head, input.if_match_sha256)
        if input.action == "confirm"
        else served_content_sha256(head.value)
    )
    facts = row_facts(head, current_sha256=sha)
    stored = _decision_records(reads.records, str(head.memory_id))
    stored = await _store_adopted(head, facts, stored)
    records = adopted(stored, facts)
    origin = await _origin(head, reads)
    offer = review_offer(
        caller=actor,
        aliases=reads.aliases,
        can_write=reads.can_write,
        origin=origin,
        facts=reads.document,
        row=facts,
        records=records,
    )
    action = input.action
    reason = offer.refusals.get(action)
    if reason == PERSON_REQUIRED:
        raise AuthInsufficientError(refusal_text(action, reason, origin=origin), reason=reason)
    record = _repeated(action, records, actor, sha)
    changed = record is None
    if record is None:
        if reason:  # after the repeats: a retry is not refused by what changed since
            raise AuthInsufficientError(refusal_text(action, reason, origin=origin), reason=reason)
        if action not in offer.actions:
            why = MARKED_WRONG if head.status == "rejected" else NOTHING_TO_WITHDRAW
            raise ValidationError(ERROR_COPY[why], reason=why)
        record = _review_record(input, head, records, actor, sha, participant=offer.participant)
        await store.insert_records([_stored_row(head, record)])
        stored = [*stored, record]
    await _converge(head, stored, caller=actor, cause=action)
    before = derive_confirmation(records, current_sha256=sha, head_actor=facts.head_actor)
    out = await _answer(head, stored, record, changed=changed, sha=sha)
    flags = len(reads.edge.check_flags) if reads.edge is not None and origin == "meeting" else 0
    if before.state not in _CHECKED and out.confirmation.state in _CHECKED:
        out.check_flags_reviewed = flags
    return out


async def _review_reads(row: MemoryRow) -> _ReviewReads:
    """The head, the records, the row's own edge, the cited document's facts, the
    caller's spellings and whether they may write the decision's namespace, side by side,
    each read where the decision's last write went. A document in a namespace the caller
    cannot read is read for its participant emails only."""
    org, ns, mid = row.org, row.namespace, str(row.memory_id)
    key: MemoryKey = (ns, row.agent, row.user_id, row.session_id, row.memory_key)
    mined = is_mined(row)
    cite = parse_citation(row.source_resource_id or "") if mined else None
    with own_write_reads():
        head, read, edges, docs, spellings, can_write = await asyncio.gather(
            _live_head(org, ns, mid),
            store.records_of(org, [(ns, mid)]),
            decision_sources.edges_of_decisions(org, [key]) if mined else _none(),
            discussion_reads.item_facts(org, cite[0], cite[1]) if cite else _none(),
            caller_aliases(org, deciding_actor()),
            row_in_scope(org, ns, Role.WRITER),
        )
    edge = own_edge(mid, edges.get(key, []))
    by_address = {(cite[0], uri): f for uri, f in docs.items()} if cite else {}
    document = cited_facts(edge, cite, by_address)
    return _ReviewReads(head, read, edge, cite, document, spellings, can_write)


async def _none() -> dict[Any, Any]:
    return {}


async def _origin(head: MemoryRow, reads: _ReviewReads) -> str:
    """Where the decision came from: its edge's origin, else for a mined decision the one
    its cited document's head gives, else `recorded`."""
    if reads.edge is not None:
        return reads.edge.origin
    if not is_mined(head):
        return "recorded"
    mid = str(head.memory_id)
    return (await fallback_origins(head.org, {mid: reads.cite})).get(mid, "document")


def _repeated(
    action: str, records: Sequence[ReviewRecord], actor: str, sha: str
) -> ReviewRecord | None:
    """The caller's record a repeat of `action` finds standing, which it writes no record
    over: their confirmation (a process's check) at this content for a confirm; for a
    withdraw with nothing of theirs standing, their newest record when it is a withdraw."""
    if action == "confirm":
        return repeat_of(records, actor=actor, current_sha256=sha)
    if own_standing(records, actor) is not None:
        return None
    mine = [r for r in records if r.actor == actor]
    return mine[-1] if mine and mine[-1].action == "withdraw" else None


def _review_record(
    input: DecisionReviewInput,
    head: MemoryRow,
    records: Sequence[ReviewRecord],
    actor: str,
    sha: str,
    *,
    participant: bool,
) -> ReviewRecord:
    """The record of the caller's action: a person's confirm (a process's check), or the
    withdraw of their standing confirmation."""
    withdraws = ""
    if input.action == "confirm":
        action = "process_checked" if actor.startswith(trust.PROCESS_PREFIX) else "confirm"
    else:
        action, mine = "withdraw", own_standing(records, actor)
        withdraws = mine.review_id if mine is not None else ""
    return _new_record(
        head,
        records,
        action=action,
        via_op=_REVIEW,
        actor=actor,
        sha=sha,
        participant=participant,
        note=input.note,
        withdraws=withdraws,
    )


async def _converge(
    head: MemoryRow, records: Sequence[ReviewRecord], *, caller: str, cause: str
) -> None:
    """Bring the attestation in line with the records, as every action and repeat ends; a
    write still behind is the review leg's to finish."""
    try:
        await sync_projection(head, records, cause=cause, caller=caller)
    except Exception as e:  # noqa: BLE001 — the record stands; the leg finishes the rest
        log.warning("decision.review: projection of %s behind: %s", head.memory_id, e)
        degradations.partial(_REVIEW, "followup_behind", e)


async def _answer(
    head: MemoryRow,
    records: Sequence[ReviewRecord],
    record: ReviewRecord,
    *,
    changed: bool,
    sha: str,
) -> DecisionReviewOutput:
    """The answer, from the head and records read again: the projection may have written
    a version. `records` answer when the read finds the decision past the record limit."""
    try:
        fresh, read = await _reread(head.org, head.namespace, str(head.memory_id))
    except store.RecordsTooMany:
        fresh, read = None, list(records)
    now = fresh or head
    now_sha = served_content_sha256(now.value)
    facts = row_facts(now, current_sha256=now_sha)
    confirmation: Confirmation = derive_confirmation(
        adopted(read, facts), current_sha256=now_sha, head_actor=facts.head_actor
    )
    return DecisionReviewOutput(
        changed=changed,
        memory_id=str(now.memory_id),
        namespace=now.namespace,
        version=int(now.version or 0),
        content_sha256=now_sha,
        status=str(now.status or "active"),
        confirmation=confirmation,
        review_id=record.review_id,
        actor=record.actor,
        sha256_before=sha,
        participant=record.participant,
    )


def review_audit_subject(inp: DecisionReviewInput, out: dict[str, Any]) -> dict[str, Any]:
    """What a review's audit row records: ids, hashes, the action and whether the caller
    took part; never the note, which `loom.audit_log` would keep past an erasure."""
    return {
        "memory_id": str(out["memory_id"]),
        "action": inp.action,
        "via": _REVIEW,
        "participant": bool(out["participant"]),
        "sha256_before": str(out["sha256_before"]),
        "sha256_after": str(out["content_sha256"]),
        "review_id": str(out["review_id"]),
        "changed": bool(out["changed"]),
    }


# ---------------------------------------------------------------------------------------
# The review leg of the decision_cascade worker


def _iso(at: datetime) -> str:
    return at.astimezone(UTC).isoformat()


def _when(raw: Any) -> datetime | None:
    at = parse_iso_dt(raw) if isinstance(raw, str) else None
    return None if at is None else at if at.tzinfo else at.replace(tzinfo=UTC)


def _pair(raw: Any) -> tuple[str, str] | None:
    if isinstance(raw, list) and len(raw) == 2 and all(isinstance(p, str) for p in raw):
        return (raw[0], raw[1])
    return None


def _usable(state: Mapping[str, Any]) -> dict[str, Any]:
    """The stored state, read as no cursor when it names fewer repairs than this build
    makes: a build that repaired less may have passed a row this one repairs."""
    out = dict(state)
    if not set(CONVERGES) <= set(out.get("converges") or ()):
        for key in ("reconciled_through", "after", "run_started_at"):
            out.pop(key, None)
    out["converges"] = list(CONVERGES)
    return out


def _once_a_day(what: str, memory_id: str) -> bool:
    return _logged.first((what, memory_id, date.today()))


async def review_records_leg(org: str, refused: Collection[str], *, stop_at: float) -> LegCounts:
    """One org's review leg, stopping at `stop_at` (monotonic): reconcile the attestation
    of every decision with a record written since the stored cursor, then, when due, store
    an upgrade record for each attested decision that has none. Runs only on a fleet that
    reads review records, whatever decision_cascade_enabled says."""
    if not org_registry.takes_work(org, refused):
        return LegCounts()
    set_worker_identity(WORKER, org=org, namespace="")
    if not await review_fleet_ready():
        return LegCounts()
    state = _usable(await store.leg_state(org))
    reconciled = await _reconcile(org, state, stop_at)
    backfilled = 0
    done = _when(state.get("backfill_completed_at"))
    due = done is None or _now() - done >= timedelta(seconds=BACKFILL_EVERY_S)
    if due and time.monotonic() < stop_at:
        backfilled = await _backfill(org, state, stop_at)
    return LegCounts(reconciled, backfilled)


def _pending(pairs: Iterable[Sequence[str]]) -> list[list[str]]:
    """The pairs still to repair, each once, in order, cut one past PENDING_MAX: an
    overflow holds `reconciled_through` back."""
    unique = dict.fromkeys((ns, mid) for ns, mid in pairs)
    return [list(p) for p in itertools.islice(unique, PENDING_MAX + 1)]


async def _reconcile(org: str, state: dict[str, Any], stop_at: float) -> int:
    """Pending rows first, then the decisions with a record since `reconciled_through`, a
    keyset page at a time from `after`; the state is stored after each page and on stop.
    A pass that examined no row, resumed no run and left the pending rows as they were
    stores nothing and keeps the older `reconciled_through`, which the `at` minmax index
    reads from cheaply."""
    stored_pending = state.get("pending") or []
    resumed = bool(state.get("after"))
    pending = [p for raw in stored_pending if (p := _pair(raw)) is not None]
    repaired, left = await _repair_pairs(org, pending[:PENDING_MAX])
    state["pending"] = _pending(left)
    since = _when(state.get("reconciled_through")) or datetime(1970, 1, 1, tzinfo=UTC)
    if not resumed:
        state["run_started_at"] = _iso(_now())
    after = _pair(state.get("after"))
    examined_any = False

    async def save() -> None:
        if examined_any or resumed or state["pending"] != stored_pending:
            await store.save_leg_state(org, state)

    while True:
        pass_context.check_stop()
        if time.monotonic() >= stop_at:
            await save()
            return repaired
        page = await store.reviewed_since(
            org, to_naive_utc(since), after=after, limit=BACKFILL_ROWS + 1
        )
        examined = page[:BACKFILL_ROWS]
        fixed, left = await _repair_pairs(org, examined)
        repaired += fixed
        state["pending"] = _pending([*state["pending"], *left])
        if examined:
            examined_any = True
            after = examined[-1]
            state["after"] = list(after)
        if len(page) <= BACKFILL_ROWS:
            break
        await store.save_leg_state(org, state)
    started = _when(state.pop("run_started_at", None)) or _now()
    state.pop("after", None)
    if len(state["pending"]) <= PENDING_MAX:
        state["reconciled_through"] = _iso(started - timedelta(seconds=RECONCILE_MARGIN_S))
    state["pending"] = state["pending"][:PENDING_MAX]
    await save()
    return repaired


async def _repair_pairs(
    org: str, pairs: Sequence[tuple[str, str]]
) -> tuple[int, list[tuple[str, str]]]:
    """Check each decision and repair one whose attestation disagrees with its records;
    the repairs made and the pairs still to repair. Read one namespace at a time."""
    by_ns: dict[str, list[str]] = defaultdict(list)
    for ns, mid in pairs:
        by_ns[ns].append(mid)
    repaired = 0
    left: list[tuple[str, str]] = []
    for ns, ids in by_ns.items():
        heads, read = await asyncio.gather(
            heads_by_ids(org, ns, ids, strong=True), store.records_of(org, [(ns, i) for i in ids])
        )
        for mid in ids:
            head = heads.get(mid)
            if head is None:
                continue  # a gone head needs nothing
            if read.unread(mid):
                if _once_a_day("over_cap", mid):
                    log.warning("decision review leg: %s holds too many records to fold", mid)
                continue
            facts = row_facts(head)
            folded = adopted(read.get(mid), facts)
            proj = projection(
                folded, current_sha256=facts.current_sha256, head_actor=facts.head_actor
            )
            if attestation_agrees(facts, folded, proj):
                continue
            try:
                repaired += await _repair(org, ns, mid)
            except Exception as e:  # noqa: BLE001 — one row's repair must not stop the org's
                if _once_a_day("pending", mid):
                    log.warning("decision review leg: %s kept pending: %s", mid, type(e).__name__)
                left.append((ns, mid))
    return repaired, left


async def _repair(org: str, namespace: str, memory_id: str) -> int:
    """One decision's projection rewritten under its review lease, never waited for: 1
    when a version was written, 0 when the row read under the lease needed none (gone, or
    a review since wrote it)."""
    async with review_lease(org, memory_id, wait_s=0):
        head, records = await _reread(org, namespace, memory_id)
        if head is None:
            return 0
        written = await sync_projection(head, records, cause="reconcile", caller=RECONCILE_ACTOR)
    if written is None:
        return 0
    await audit.emit(
        "decision.review.reconcile",
        org=org,
        namespace=namespace,
        actor=RECONCILE_ACTOR,
        subject={
            "memory_id": memory_id,
            "review_id": records[-1].review_id if records else "",
            "cause": "projection",
        },
    )
    return 1


async def _backfill(org: str, state: dict[str, Any], stop_at: float) -> int:
    """An upgrade record for each attested decision of the org that has none; the records
    stored. A run that finds no candidate stores its completion time."""
    stored = found = 0
    for ns in await store.namespaces_with_attested_decisions(org):
        pass_context.check_stop()
        if time.monotonic() >= stop_at:
            return stored
        candidates = await store.attested_without_records(org, ns, limit=BACKFILL_ROWS)
        found += len(candidates)
        for c in candidates:
            stored += await _backfill_one(org, ns, str(c["mid"]))
    if not found:
        state["backfill_completed_at"] = _iso(_now())
        await store.save_leg_state(org, state)
    return stored


async def _backfill_one(org: str, namespace: str, memory_id: str) -> int:
    """The upgrade record of one decision that still has none and still attests: 1 when
    stored. Its id is the attestation's, so running it twice stores one record."""
    try:
        async with review_lease(org, memory_id, wait_s=0):
            head, records = await _reread(org, namespace, memory_id)
            if head is None or records:
                return 0
            folded = adopted([], row_facts(head))
            if not folded:
                return 0
            stored = await persist_adopted(org, namespace, head, folded[0], on_unread="skip")
            return int(stored is not None)
    except OverloadedError:
        return 0  # another review holds the decision: the next run tries again


__all__ = [
    "CONVERGES",
    "RECONCILE_ACTOR",
    "LegCounts",
    "ProjectionBehind",
    "VerifyPlan",
    "handle_decision_review",
    "on_stewardship",
    "on_verify",
    "persist_adopted",
    "review_fleet_ready",
    "review_audit_subject",
    "review_lease",
    "review_records_leg",
    "sync_projection",
    "via",
]
