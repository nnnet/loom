"""Wire models of a meeting's or chat's turns (docs/architecture/discussion-contract.md).

Char ranges count Unicode code points of the text they are in, never UTF-16 units or
bytes."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


class Turn(BaseModel):
    """One turn of a meeting or chat: one speaker's contiguous speech, or one message."""

    turn_id: int = Field(description="The turn's number in this revision of the document, from 1.")
    speaker: str = Field(
        default="",
        description="The speaker's label as the transcript or chat shows it; '' when the store "
        "gives none.",
    )
    offset_start_ms: int | None = Field(
        default=None,
        description="Milliseconds from the start of the recording file the turn is in "
        "(recording_file); null for chat and when only the 5-minute section is known.",
    )
    offset_end_ms: int | None = Field(
        default=None,
        description="Milliseconds from the start of the same recording file to the turn's end; "
        "null for chat and at marker precision.",
    )
    recording_file: int = Field(
        default=0,
        description="Which recording file the turn is in, from 1, when a meeting was stopped and "
        "started (each file plays from 0:00); 1 for a single recording; 0 for chat and Meet "
        "exports.",
    )
    said_at: datetime | None = Field(
        default=None,
        description="When it was said, UTC: the message time for chat, the recording start plus "
        "the offset for a meeting whose start is known; null otherwise.",
    )
    permalink: str = Field(
        default="", description="The message's link in the store, for chat; '' otherwise."
    )
    char_start: int = Field(
        description="Where the turn starts in the served text, in Unicode code points: the "
        "hit's content on a search hit, else the document's text; clipped to the served text."
    )
    char_end: int = Field(description="Where the turn ends (exclusive), counted as char_start is.")


class LowConfidenceSpan(BaseModel):
    """Words a transcript's vendor heard with low confidence."""

    char_start: int = Field(
        description="Where the low-confidence words start, counted as a turn's char_start."
    )
    char_end: int = Field(description="Where they end (exclusive).")
    asr_confidence: float = Field(description="The vendor's lowest confidence among them, 0 to 1.")
    offset_ms: int = Field(
        default=-1,
        description="Milliseconds from the recording's start to the first low-confidence word; "
        "-1 when unknown.",
    )


class DiscussionParticipant(BaseModel):
    """A person who took part in a meeting or chat."""

    name: str = Field(description="The participant's display name.")
    email: str | None = Field(
        default=None,
        description="The participant's email; served to namespace admins only, null for anyone "
        "else and when the store gives none.",
    )


class _DiscussionFields(BaseModel):
    kind: Literal["meeting", "chat"] = Field(
        description="meeting for a transcript, chat for a Slack thread or channel-day."
    )
    title: str = Field(default="", description="The document's title.")
    topic: str = Field(
        default="", description="The meeting's topic as the store names it; '' when unknown."
    )
    item_time: datetime | None = Field(
        default=None,
        description="When the meeting started or the thread's last message was sent, UTC; the "
        "store's last-modified time for a Meet export.",
    )
    recording_link: str | None = Field(
        default=None,
        description="A link to the recording with no passcode in it, which opens at its start; "
        "null when none is kept.",
    )
    recording_files: int = Field(
        default=0,
        description="How many recording files the meeting's transcript was read from: more than "
        "1 when the recording was stopped and started, and each file plays from 0:00; 0 for "
        "chat and Meet exports.",
    )
    time_precision: Literal["turn", "marker", "section"] = Field(
        description="turn: per-turn times; marker: the nearest time marker (a Meet export); "
        "section: only the 5-minute section is known."
    )
    confidence_available: bool = Field(
        default=False, description="Whether the transcript format carried confidence scores."
    )
    low_confidence_spans: list[LowConfidenceSpan] = Field(
        default_factory=list,
        description="Words below the deployment's confidence threshold, counted as turn char "
        "ranges are; empty when the format has no confidence.",
    )


class DiscussionHit(_DiscussionFields):
    """Who said the text a read cites from a meeting or chat, and when."""

    offset_text: str = Field(
        default="",
        description="Where the first cited turn starts, as a person reads it ('12:34 into the "
        "recording', or '0:05 into recording 2 of 2' for a meeting recorded in several "
        "files); '' without an offset.",
    )
    turns: list[Turn] = Field(
        default_factory=list,
        description="The first and last cited turns; every cited turn, up to 20, with "
        "include_turns or narrow_spans.",
    )
    turn_count: int = Field(default=0, description="How many turns the cited text covers.")
    speakers: list[str] = Field(
        default_factory=list,
        description="Who speaks in the cited text: each distinct speaker label of the cited "
        "turns in the order they first speak, at most 20; empty when the turns name none.",
    )
    turns_truncated: bool = Field(
        default=False,
        description="With include_turns or narrow_spans, true when over 20 turns are cited "
        "and `turns` lists 20; without them false, `turns` holding the first and last cited "
        "turns.",
    )


class DiscussionDocument(_DiscussionFields):
    """A meeting's or chat's fields on a document read."""

    participants: list[DiscussionParticipant] = Field(
        default_factory=list,
        description="The meeting's participants; emails to namespace admins only.",
    )
    turns: list[Turn] = Field(
        default_factory=list,
        description="This page of the document's turns, 200 at most, with include_turns; empty "
        "without it.",
    )
    next_turns_cursor: str | None = Field(
        default=None,
        description="Send as turns_cursor to read the next 200 turns; null on the last page.",
    )


__all__ = [
    "DiscussionDocument",
    "DiscussionHit",
    "DiscussionParticipant",
    "LowConfidenceSpan",
    "Turn",
]
