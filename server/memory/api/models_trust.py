"""The fields a decision row carries on every read that serves it: where the decision came
from, its outcome quote with the turn it was said in, whether a person stands behind it,
and the words to check against the recording. Handlers: server/memory/app/decision_trust.py.

Its own module, imported by every model that serves memory rows: `models_decision`
imports the knowledge models, which import `models_crud`.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, SerializerFunctionWrapHandler, model_serializer

from server.memory.domain.quote_turns import LinkKind

# Defined with the folds that build them; the redundant aliases mark explicit re-exports.
from server.memory.domain.review_state import Confirmation as Confirmation
from server.memory.domain.review_state import ConfirmedBy as ConfirmedBy
from server.memory.domain.review_state import MarkedWrong as MarkedWrong
from server.memory.domain.review_state import ReviewRecord

# Where a decision came from (lineage.ORIGINS).
Origin = Literal["meeting", "chat", "document", "recorded"]


class QuoteOut(BaseModel):
    """A mined decision's quote as the document holds it, with the turn it was said in."""

    # The quoted words, as the document holds them (at most 600 characters).
    text: str
    # The turn holding the quote's first character (1-based in the document revision);
    # null when the document has no turn map or the quote was not located.
    turn_id: int | None = None
    # Who said the quoted words, as the transcript or chat labels them; '' when unknown.
    speaker: str = ""
    # Milliseconds from the start of the turn's recording file (recording_file) to the
    # turn's start and end; null for chat.
    offset_start_ms: int | None = None
    offset_end_ms: int | None = None
    # When the turn was said, ISO 8601 UTC; null when unknown.
    said_at: datetime | None = None
    # The chat message's own link; '' for meetings.
    permalink: str = ""
    # Which recording file the turn is in (1-based, ordered by recording start): a meeting
    # recorded, stopped and started again has one file per recording, each playing from
    # 0:00. 0 for chat, a Google Meet export and a quote with no turn.
    recording_file: int = 0
    # How many recording files the meeting's transcript was built from; 0 when not known
    # (no meeting recording, or the document's details could not be read).
    recording_files: int = 0
    # Where the quote starts, for people: "12:34 into the recording", "0:05 into recording
    # 2 of 2", "12:34 into the meeting", or '' with no offset.
    offset_text: str = ""
    # Where the quote can be opened: the recording's share link, the transcript's own link,
    # or the chat message; '' when none is known. A recording link opens the recording at
    # its start.
    link: str = ""
    # What `link` opens: recording, transcript or chat; '' with no link. A meeting whose
    # recording link is not kept links its transcript, where no offset applies.
    link_kind: LinkKind = ""
    # turn | marker | section: how precisely the quote's time is known.
    time_precision: Literal["turn", "marker", "section"] = "section"
    # "10:00–15:00" for a quote with no turn, from its 5-minute section heading, when the
    # meeting has one recording file; else ''.
    section_window: str = ""


class CheckFlagOut(BaseModel):
    """A word of a meeting decision to check against the recording."""

    # number | name | term | term_near: what kind of word to check.
    category: Literal["number", "name", "term", "term_near"]
    # The word as the decision holds it.
    text: str
    # The decision field the word is in.
    field: Literal["outcome", "reasoning", "scenario", "alternatives", "quote"]
    # For a `quote` flag, the index of its quote; null otherwise.
    quote_index: int | None = None
    # [char_start, char_end) of the word in its field.
    char_start: int
    char_end: int
    # Milliseconds from the start of the recording file of the quote the flag's time comes
    # from: its own quote, else the outcome quote.
    offset_ms: int | None = None
    # When the word was said, ISO 8601 UTC; null when unknown.
    said_at: datetime | None = None
    # For a term_near flag, the glossary term it is close to; '' otherwise.
    suggestion: str = ""
    # True once a person confirmed or edited the decision at its current content.
    reviewed: bool = False


class ReviewEntry(BaseModel):
    """One review record of a decision, as memory.get and memory.get_by_id serve it with
    `include_reviews`."""

    # The record's id; a withdraw names the record it undoes by it.
    review_id: str
    # confirm | correct | reject | withdraw | cleared (a revoke or a steward's correction
    # request) | process_checked (a service account's check) | needs_evidence.
    action: str
    # Where the record came from: decision.review, memory.verify, stewardship.review, or
    # upgrade (an attestation made before review records were kept).
    via: str
    # Who acted: human:<subject> or process:<subject>, case-folded; <erased> once a user
    # erasure reached them.
    actor: str
    # When, UTC.
    at: datetime
    # True when the reviewer's verified email was on the item's participant list.
    participant: bool
    # correct: the names of the fields the correction changed (outcome, reasoning,
    # alternatives); withdraw: ["as_admin"] when a namespace admin undid another's mark.
    fields: list[str] = Field(default_factory=list)
    # correct only: the decision's text before and after the correction, as memory.history
    # serves those versions (redactions applied); null when that version is no longer
    # there (deleted, past the retention window) or when the decision reads high.
    before: str | None = None
    after: str | None = None
    # A reject's reason; served to writers of the namespace only, '' otherwise.
    reason: str = ""
    # The reviewer's note; served to writers of the namespace only, '' otherwise.
    note: str = ""
    # withdraw only: the review_id it undoes.
    withdraws: str = ""

    @classmethod
    def of(cls, r: ReviewRecord, *, writer: bool, texts: Mapping[str, str | None]) -> ReviewEntry:
        """The served form of a record; `texts` maps a correction's hashes to its texts."""
        correction = r.action == "correct"
        return cls(
            review_id=r.review_id,
            action=r.action,
            via=r.via,
            actor=r.actor,
            at=r.at,
            participant=r.participant,
            fields=list(r.fields),
            before=texts.get(r.sha256_before) if correction else None,
            after=texts.get(r.sha256_after) if correction else None,
            reason=r.reason if writer else "",
            note=r.note if writer else "",
            withdraws=r.withdraws,
        )


class DecisionTrustOut(BaseModel):
    """The fields every decision row carries."""

    # Where the decision came from: meeting (a meeting transcript), chat (a Slack thread or
    # channel-day), document (any other document), recorded (decision.record by an agent or
    # a person).
    origin: Origin = "recorded"
    # Whether a person stands behind the decision at its current content, folded from its
    # review records.
    confirmation: Confirmation = Field(default_factory=Confirmation)
    # Words of a meeting decision to check against the recording: numbers, names, glossary
    # terms; [] outside meetings.
    check_flags: list[CheckFlagOut] = Field(default_factory=list)


# The trust fields a model serving rows of every type leaves out on a row that is no
# decision.
DECISION_TRUST_FIELDS = ("origin", "confirmation", "check_flags")
# Left out when unset on any row: a decision's review records, served only when asked for,
# and the review actions a read of one decision serves.
_ASKED_FOR = (
    "reviews",
    "review_actions",
    "review_refusals",
    "review_refusal_text",
    "caller_participant",
    "caller_review",
)
# The single-row reads' extra fields, left out with them: a row with no origin served.
DECISION_ROW_EXTRAS = ("quote", "source_gone")


class DecisionTrustOptional(BaseModel):
    """The decision row's fields on a model that serves rows of every type: set on a
    decision, left out of the answer for any other row. A model with a serializer of its
    own calls `without_unset_trust` in it."""

    @model_serializer(mode="wrap")
    def _omit_unset_trust(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return without_unset_trust(handler(self), self)

    # A decision's origin, as DecisionRow's: meeting, chat, document or recorded; left out
    # for a row that is no decision.
    origin: Origin | None = None
    # Whether a person stands behind a decision at its current content, as DecisionRow's;
    # left out for a row that is no decision.
    confirmation: Confirmation | None = None
    # A meeting decision's words to check against the recording; [] for another decision,
    # left out for a row that is no decision.
    check_flags: list[CheckFlagOut] | None = None


def without_unset_trust(data: dict[str, Any], row: BaseModel) -> dict[str, Any]:
    """`data`, a dump of `row`, without the trust fields `row` leaves unset, and without
    `quote` and `source_gone` when it serves no origin."""
    for name in (*DECISION_TRUST_FIELDS, *_ASKED_FOR):
        if getattr(row, name, None) is None:
            data.pop(name, None)
    if getattr(row, "origin", None) is None:
        for name in DECISION_ROW_EXTRAS:
            data.pop(name, None)
    return data
