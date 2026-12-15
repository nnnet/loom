"""What a decision's review records say: the confirmation every read serves, the
attestation projection `loom.memory.verified_by` holds, and the review actions a caller
may take. Pure: no I/O. The records are
`loom.decision_reviews` rows of one decision (docs/architecture/memory-architecture.md,
"Decision reviews").

Every fold dedups by `review_id` and reads the records in `(at, review_id)` order. A
caller folds `adopted(records, row)`, never the stored records alone, so an attestation
no record explains (made before the table existed, restored, or written by a build
without it) counts as the confirmation it is."""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, NamedTuple

from pydantic import BaseModel, Field

from server.erasure.domain.scopes import ERASED
from server.memory.domain import trust

# Tied to the migration file by
# tests/unit/test_decision_review.py::test_the_gate_names_the_migration_that_creates_the_table.
DECISION_REVIEW_MIGRATION = 251
REVIEW_ACTIONS = ("confirm", "correct", "reject", "withdraw")
RECORD_ACTIONS = (*REVIEW_ACTIONS, "cleared", "process_checked", "needs_evidence")
VIAS = ("decision.review", "memory.verify", "stewardship.review", "upgrade")
DISCUSSION_ORIGINS = ("meeting", "chat")
# The `detail.reason` values decision.review answers; their sentences are
# review_copy.REFUSAL_COPY (by action and reason) and review_copy.ERROR_COPY.
NOT_PARTICIPANT = "not_participant"
NO_PARTICIPANT_EMAILS = "no_participant_emails"
WRITER_REQUIRED = "writer_required"
PERSON_REQUIRED = "person_required"
MARKED_WRONG = "marked_wrong"
NOTHING_TO_WITHDRAW = "nothing_to_withdraw"
NOT_A_DECISION = "not_a_decision"
HASH = "hash"
# Also what memory.verify and stewardship.review answer for a decision past the record
# limit.
REVIEW_HISTORY_FULL = "review_history_full"
# not a setting: the wire contract of decision.review's note
MAX_NOTE_CHARS = 500
# The fields a correction may change, the values `ReviewRecord.fields` holds for `correct`.
CORRECTABLE_FIELDS = ("outcome", "reasoning", "alternatives")
# The one `fields` value that is not a field name: on a `withdraw`, a namespace admin
# undid another person's reject, or a rejection no record explains.
AS_ADMIN = "as_admin"
# A person's records, and a process's, by the kind of confirmation they are.
PERSON_ACTIONS = ("confirm", "correct")
_STANDING_ACTIONS = (*PERSON_ACTIONS, "process_checked")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MS = timedelta(milliseconds=1)


@dataclass(frozen=True, slots=True)
class ReviewRecord:
    review_id: str
    memory_id: str
    action: str
    via: str
    actor: str  # folded, or ERASED
    at: datetime  # aware UTC
    participant: bool
    sha256_before: str
    sha256_after: str
    fields: tuple[str, ...]  # correct: the changed fields' names; withdraw: (AS_ADMIN,) or ()
    reason: str = ""
    note: str = ""
    withdraws: str = ""


@dataclass(frozen=True, slots=True)
class RowFacts:
    """A decision head as the folds read it; `decision_trust.row_facts` builds it."""

    memory_id: str
    memory_type: str
    status: str
    pinned: bool
    head_actor: str  # folded `actor` of the current version
    current_sha256: str
    extractor_row: bool
    verified_by: str = ""  # the attestation columns as stored (unfolded)
    verified_sha256: str = ""
    verified_at: datetime | None = None


# Whether a person stands behind a decision at its current content.
ConfirmationState = Literal["unconfirmed", "confirmed", "corrected"]


class ConfirmedBy(BaseModel):
    actor: str = Field(
        description="Who confirmed: human:<subject> or process:<subject>, case-folded; "
        "<erased> once a user erasure reached them."
    )
    at: datetime = Field(description="When they confirmed, UTC.")
    participant: bool = Field(
        description="True when their verified email was on the item's participant list."
    )


class MarkedWrong(BaseModel):
    actor: str = Field(description="Who marked the decision wrong, case-folded, or <erased>.")
    at: datetime = Field(description="When, UTC.")


class Confirmation(BaseModel):
    state: ConfirmationState = Field(
        default="unconfirmed",
        description="unconfirmed: no person stands behind the decision at its current "
        "content; confirmed: one or more people do; corrected: the current content is a "
        "reviewer's correction they confirmed in the same review.",
    )
    by: list[ConfirmedBy] = Field(
        default_factory=list,
        description="The people who confirmed the current content and have not withdrawn, "
        "newest first, one entry each.",
    )
    process_checked: bool = Field(
        default=False,
        description="A service account checked the current content; not a confirmation.",
    )
    stale_review: bool = Field(
        default=False,
        description="A person confirmed an earlier content of this decision: read it again "
        "and confirm.",
    )
    needs_evidence: bool = Field(
        default=False,
        description="A steward asked for evidence after the newest confirmation.",
    )
    marked_wrong: MarkedWrong | None = Field(
        default=None,
        description="The standing mark that keeps this decision out: who marked it wrong "
        "and when; null when no mark stands.",
    )


class Projection(NamedTuple):
    actor: str  # '' = no attestation
    at: datetime | None


def _order(r: ReviewRecord) -> tuple[datetime, str]:
    return (r.at, r.review_id)


def _ordered(records: Iterable[ReviewRecord]) -> list[ReviewRecord]:
    """`records` once per review_id, in (at, review_id) order."""
    return sorted({r.review_id: r for r in records}.values(), key=_order)


def _second(at: datetime) -> datetime:
    """`at` truncated to the whole second `loom.memory.verified_at` stores."""
    return at.replace(microsecond=0)


def _aware(at: datetime | None) -> datetime | None:
    return None if at is None else at if at.tzinfo else at.replace(tzinfo=UTC)


def next_second(now: datetime, newest: datetime) -> datetime:
    """The whole second a repeat's `verified_at` takes: `now`'s, or the first whole second
    after `newest` when `now`'s does not pass it, so the attestation is newer than every
    record (what clears an out-of-date mark) at the precision the column stores."""
    at = _second(_aware(now) or now)
    newest = _aware(newest) or newest
    return at if at > newest else _second(newest) + timedelta(seconds=1)


def next_at(now: datetime, newest: datetime | None) -> datetime:
    """`now` to the millisecond, or `newest` + 1 ms when the clock has not passed it: a
    decision's records are strictly ordered by time."""
    at = _aware(now) or now
    at = at.replace(microsecond=at.microsecond // 1000 * 1000)
    newest = _aware(newest)
    return newest + _MS if newest is not None and at <= newest else at


def _withdrawn(records: Sequence[ReviewRecord]) -> set[str]:
    """The review_ids a withdraw undid: its own actor's record, or any reject when a
    namespace admin withdrew it (`AS_ADMIN`; roles are not judged again at read). Another
    person's withdraw of a record undoes nothing."""
    by_id = {r.review_id: r for r in records}
    out: set[str] = set()
    for w in records:
        target = by_id.get(w.withdraws) if w.action == "withdraw" else None
        if target is None:
            continue
        if target.actor == w.actor or (target.action == "reject" and AS_ADMIN in w.fields):
            out.add(target.review_id)
    return out


def live_reviews(records: Sequence[ReviewRecord]) -> list[ReviewRecord]:
    """The standing confirm, correct and process_checked records, oldest first: not
    withdrawn, and not cleared by a later `cleared` of the content they confirmed."""
    ordered = _ordered(records)
    withdrawn = _withdrawn(ordered)
    clears = [c for c in ordered if c.action == "cleared"]
    return [
        r
        for r in ordered
        if r.action in _STANDING_ACTIONS
        and r.review_id not in withdrawn
        and not any(c.at > r.at and c.sha256_before == r.sha256_after for c in clears)
    ]


def kind_of(actor: str) -> tuple[str, ...]:
    """The standing actions that confirm for `actor`: a process's check, a person's
    confirm or correct."""
    return ("process_checked",) if actor.startswith(trust.PROCESS_PREFIX) else PERSON_ACTIONS


def upgrade_review_id(
    memory_id: str, verified_sha256: str, actor: str, verified_at: datetime | None
) -> str:
    """The id of the upgrade record of an attestation: stable for its stored columns,
    distinct for a second attestation by one actor at one content after the first's
    record was withdrawn. `actor` is the attestation's folded actor."""
    at = _aware(verified_at)
    seconds = int(at.timestamp()) if at is not None else 0
    name = f"loom-review-upgrade:{memory_id}:{verified_sha256}:{actor}:{seconds}"
    return uuid.uuid5(uuid.NAMESPACE_URL, name).hex


def adopted(records: Sequence[ReviewRecord], row: RowFacts) -> list[ReviewRecord]:
    """`records`, in order, plus one unstored upgrade record for an attestation no record
    explains: the row's attestation binds its current content, and (a) there are no
    records, or (b) it is strictly newer than every record's second and its actor has no
    standing record of its kind at the current content. Only a build without decision
    reviews writes (b); this build's attestations carry a projection's time or a standing
    actor's repeat. A projected `<erased>` actor (`human:<erased>`) is the records'
    `<erased>`. A user erasure scrubs records but not `verified_by`, so a person's repeat
    from before their erasure is adopted beside their `<erased>` record: it reads as a
    rollback build's attestation does, which must be folded. Callers find the upgrade
    record as the one not in `records`."""
    ordered = _ordered(records)
    if not trust.attests(row.verified_by, row.verified_sha256, row.current_sha256):
        return ordered
    actor = trust.fold_principal(row.verified_by)
    recorded = _recorded(actor)
    verified_at = _aware(row.verified_at)
    if ordered:
        newest = max(_second(r.at) for r in ordered)
        if verified_at is None or verified_at <= newest:
            return ordered
        if _standing(ordered, recorded, kind_of(actor), row.current_sha256):
            return ordered
    process = actor.startswith(trust.PROCESS_PREFIX)
    record = ReviewRecord(
        review_id=upgrade_review_id(row.memory_id, row.verified_sha256, actor, verified_at),
        memory_id=row.memory_id,
        action="process_checked" if process else "confirm",
        via="upgrade",
        actor=recorded,
        at=verified_at or _EPOCH,
        participant=False,
        sha256_before=row.current_sha256,
        sha256_after=row.current_sha256,
        fields=(),
    )
    return _ordered([*ordered, record])


def newest_per_actor(records: Sequence[ReviewRecord]) -> list[ReviewRecord]:
    """One record per actor, its newest, newest first."""
    newest: dict[str, ReviewRecord] = {}
    for r in sorted(records, key=_order):
        newest[r.actor] = r
    return sorted(newest.values(), key=_order, reverse=True)


def standing_reject(records: Sequence[ReviewRecord]) -> ReviewRecord | None:
    """The newest `reject` not withdrawn by its actor or by an admin, any actor's."""
    ordered = _ordered(records)
    withdrawn = _withdrawn(ordered)
    rejects = [r for r in ordered if r.action == "reject" and r.review_id not in withdrawn]
    return rejects[-1] if rejects else None


def derive_confirmation(
    records: Sequence[ReviewRecord], *, current_sha256: str, head_actor: str
) -> Confirmation:
    """What the records say of the decision at `current_sha256`, whose current version
    `head_actor` wrote."""
    live = live_reviews(records)
    people = [r for r in live if r.action in PERSON_ACTIONS]
    current = [r for r in people if r.sha256_after == current_sha256]
    by = newest_per_actor(current)
    corrected = any(r.action == "correct" and r.actor == head_actor for r in current)
    state: ConfirmationState = "corrected" if corrected else "confirmed" if by else "unconfirmed"
    # A steward's request stands until a person confirms or corrects after it.
    marks = [r for r in _ordered(records) if r.action == "needs_evidence"] + people
    newest_mark = max(marks, key=_order, default=None)
    mark = standing_reject(records)
    return Confirmation(
        state=state,
        by=[ConfirmedBy(actor=r.actor, at=r.at, participant=r.participant) for r in by],
        process_checked=any(
            r.action == "process_checked" and r.sha256_after == current_sha256 for r in live
        ),
        stale_review=state == "unconfirmed"
        and any(r.sha256_after != current_sha256 for r in people),
        needs_evidence=newest_mark is not None and newest_mark.action == "needs_evidence",
        marked_wrong=MarkedWrong(actor=mark.actor, at=mark.at) if mark else None,
    )


def _named(actor: str, process: bool) -> str:
    """An actor as `verified_by` holds it: an erased one keeps its kind."""
    if actor != ERASED:
        return actor
    return (trust.PROCESS_PREFIX if process else trust.HUMAN_PREFIX) + ERASED


_ERASED_NAMES = frozenset(_named(ERASED, process) for process in (False, True))


def _recorded(actor: str) -> str:
    """A folded `verified_by` as records hold its actor: `_named` undone."""
    return ERASED if actor in _ERASED_NAMES else actor


def projection(
    records: Sequence[ReviewRecord], *, current_sha256: str, head_actor: str
) -> Projection:
    """The attestation the records project onto `loom.memory.verified_by`: the earliest
    standing person confirmation by someone other than `head_actor`, else the head
    actor's own, else the earliest standing process check; `at` is the newest standing
    record of the projected kind. Every reader of `verified_by` asks whether another
    person stands behind the row, so the writer comes last."""
    live = [r for r in live_reviews(records) if r.sha256_after == current_sha256]
    people = [r for r in live if r.action in PERSON_ACTIONS]
    others = [r for r in people if r.actor != head_actor]
    if people:
        chosen, process = (others or people)[0], False
        kind = people
    else:
        checks = [r for r in live if r.action == "process_checked"]
        if not checks:
            return Projection("", None)
        chosen, process, kind = checks[0], True, checks
    return Projection(_named(chosen.actor, process), max(r.at for r in kind))


def repeat_of(
    records: Sequence[ReviewRecord], *, actor: str, current_sha256: str
) -> ReviewRecord | None:
    """`actor`'s newest standing record of its kind at the current content: its confirm
    or correct for a person, its process check for a process; None when it has none. A
    new confirmation by that actor writes no record."""
    standing = _standing(records, actor, kind_of(actor), current_sha256)
    return standing[-1] if standing else None


def _standing(
    records: Sequence[ReviewRecord], actor: str, kinds: Sequence[str], current_sha256: str
) -> list[ReviewRecord]:
    """`actor`'s standing records of `kinds` at the current content, oldest first."""
    return [
        r
        for r in live_reviews(records)
        if r.actor == actor and r.action in kinds and r.sha256_after == current_sha256
    ]


def stands_at(records: Sequence[ReviewRecord], current_sha256: str) -> bool:
    """A confirmation or a process check stands at the current content: what a revoke,
    or a steward's correction request, clears."""
    return any(r.sha256_after == current_sha256 for r in live_reviews(records))


def attestation_agrees(row: RowFacts, records: Sequence[ReviewRecord], proj: Projection) -> bool:
    """The stored attestation says what `proj` says: both attest or neither, and when both,
    the same folded actor with `verified_at` at the projection's second or newer than
    every record (a standing actor's repeat)."""
    stored = trust.attests(row.verified_by, row.verified_sha256, row.current_sha256)
    if stored != bool(proj.actor):
        return False
    if not stored:
        return True
    if trust.fold_principal(row.verified_by) != proj.actor:
        return False
    at = _aware(row.verified_at)
    if at is None or proj.at is None:
        return False
    if at == _second(proj.at):
        return True
    ordered = _ordered(records)
    return bool(ordered) and at > max(_second(r.at) for r in ordered)


def own_standing(records: Sequence[ReviewRecord], caller: str) -> ReviewRecord | None:
    """`caller`'s newest standing confirm or correct, at any content."""
    mine = [r for r in live_reviews(records) if r.actor == caller and r.action in PERSON_ACTIONS]
    return mine[-1] if mine else None


def allowed_actions(
    *,
    can_write: bool,
    caller: str,
    caller_participant: bool,
    item_has_emails: bool,
    origin: str,
    row: RowFacts,
    records: Sequence[ReviewRecord],
) -> tuple[list[str], dict[str, str]]:
    """The review actions `caller` (the folded deciding actor, '' for none) may take on
    the decision, in REVIEW_ACTIONS order, and the reason each action shown refused is
    refused. An action in neither is not offered: a person whose confirmation stands at
    the current content withdraws it instead. `records` are the adopted records. A writer
    of the namespace confirms any decision; a person whose verified email is on a meeting's
    or chat's recorded participant list confirms with read access; only a person withdraws
    their own confirmation. Nothing is offered on a rejected decision."""
    if row.memory_type != "decision":
        return [], {}
    if not caller:
        return [], dict.fromkeys(("confirm", "withdraw"), PERSON_REQUIRED)
    person = caller.startswith(trust.HUMAN_PREFIX)
    actions: list[str] = []
    refused: dict[str, str] = {}
    mine = own_standing(records, caller)
    if row.status != "rejected":
        discussion = person and origin in DISCUSSION_ORIGINS
        if mine is not None and mine.sha256_after == row.current_sha256:
            pass  # already confirmed at this content
        elif can_write or (discussion and caller_participant):
            actions.append("confirm")
        elif not discussion:
            refused["confirm"] = WRITER_REQUIRED
        else:
            refused["confirm"] = NOT_PARTICIPANT if item_has_emails else NO_PARTICIPANT_EMAILS
    if not person:
        refused["withdraw"] = PERSON_REQUIRED
    elif mine is not None and row.status != "rejected":
        actions.append("withdraw")
    return actions, refused


__all__ = [
    "AS_ADMIN",
    "CORRECTABLE_FIELDS",
    "DECISION_REVIEW_MIGRATION",
    "DISCUSSION_ORIGINS",
    "HASH",
    "MARKED_WRONG",
    "MAX_NOTE_CHARS",
    "NOTHING_TO_WITHDRAW",
    "NOT_A_DECISION",
    "NOT_PARTICIPANT",
    "NO_PARTICIPANT_EMAILS",
    "PERSON_REQUIRED",
    "RECORD_ACTIONS",
    "REVIEW_ACTIONS",
    "REVIEW_HISTORY_FULL",
    "WRITER_REQUIRED",
    "Confirmation",
    "ConfirmedBy",
    "MarkedWrong",
    "Projection",
    "ReviewRecord",
    "RowFacts",
    "adopted",
    "allowed_actions",
    "attestation_agrees",
    "derive_confirmation",
    "kind_of",
    "live_reviews",
    "newest_per_actor",
    "next_at",
    "own_standing",
    "projection",
    "repeat_of",
    "standing_reject",
    "stands_at",
    "upgrade_review_id",
]
