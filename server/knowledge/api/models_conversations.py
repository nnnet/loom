"""Conversations plane — append-only message-level chat history.

Loom is not the live chat UI; this plane is the queryable record other
surfaces (Claude Desktop, Cursor, custom agents) append to.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from server.core.naming import named
from server.erasure.api.erasure import ErasureStatus
from server.knowledge.domain.conversations import ConversationRole
from server.knowledge.domain.session_refs import NO_SESSION, NoSession, parse_ref
from server.operations.base import MCP_HIDDEN
from server.operations.read_projection import ProjectedRow

# A date with no time: `until` reads it as the whole day.
_BARE_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


class ConversationCreateInput(BaseModel):
    """Open a thread container. Optional — append creates the thread on
    first write either way; create just attaches title/metadata/run_id up front.
    """

    org: str
    namespace: str
    agent: str
    # The caller's id for the thread; re-creating the same id replaces its title,
    # metadata and `run_id`.
    thread_id: str
    # Display title shown in thread lists; empty = untitled.
    title: str = ""
    # Free-form JSON stored on the thread row and returned by `conversation.get`; NaN, an
    # infinity, a lone surrogate or a value deeper than 1024 levels is refused (422).
    metadata: dict[str, Any] = Field(default_factory=dict)
    run_id: str = "-"
    user_id: str = "-"


class ConversationCreateOutput(BaseModel):
    # Echo of the input `thread_id`.
    thread_id: str
    # When this call wrote the thread row.
    created_at: datetime


class ConversationAppendInput(BaseModel):
    org: str
    namespace: str
    agent: str
    # The thread to append to; it need not have been created first.
    thread_id: str
    msg_id: str = ""  # optional; server derives a content hash when omitted
    # Who spoke: `user`, `assistant`, `system` or `tool`.
    role: ConversationRole
    # The message text, stored verbatim; a user or assistant turn is also embedded for
    # `conversation.search`, unless its text reads as high.
    content: str
    # The model's reasoning for this turn, stored beside `content`; empty = none.
    reasoning: str = ""
    user_id: str = "-"
    run_id: str = "-"
    # Free-form JSON stored on the message; read back by `get` and `list`.
    metadata: dict[str, Any] = Field(default_factory=dict)
    # Token count the caller reports for the message, stored as given; 0 = not reported.
    tokens: int = Field(default=0, ge=0)


class ConversationImportInput(ConversationAppendInput):
    """Historical turn import payload (keeps `conversation.append` wire-unchanged)."""

    # Message time (UTC), stored as sent; refused over a minute ahead of the server's
    # clock. When omitted, the server stamps now.
    ts: datetime | None = None
    # Provenance class for imported turns (always "imported").
    source_class: Literal["imported"] = "imported"

    @field_validator("ts")
    @classmethod
    def _ts_in_ch_range(cls, value: datetime | None) -> datetime | None:
        if value is not None:
            try:
                norm = (
                    value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
                )
            except OverflowError as e:
                raise ValueError("ts must be 1900-01-01 or later and within UTC range") from e
            if norm.year < 1900:
                raise ValueError("ts must be 1900-01-01 or later")
        return value


class ConversationAppendOutput(BaseModel):
    # The message id: the one sent, or the content hash the server derived.
    msg_id: str
    # Server time of this call; the message's timestamp when it was written.
    ts: datetime
    # False when recording is off, a new import is older than the namespace's retention,
    # or the turn was deleted, before this call or while it ran.
    stored: bool = True
    # "" (written), "duplicate" (this msg_id already landed and is live; stored=True),
    # "logging_disabled" or "deleted" (stored=False).
    reason: Literal["", "duplicate", "logging_disabled", "deleted"] = ""
    # True when the turn holds a search vector after this call (written now, or already
    # there on a duplicate); false when it is not stored or has none.
    indexed: bool = False
    # "embed_failed": no vector under the current embedder (the embed raised or did not
    # finish; a re-sent conversation.import within retention embeds it); "high_sensitivity"
    # or "role" (system or tool turn): never embedded; "" otherwise.
    not_indexed: Literal["", "embed_failed", "high_sensitivity", "role"] = ""


class ConversationSaveMessageInput(BaseModel):
    """Save one chat message a user picked for search, whether or not the
    namespace records transcripts.

    `conversation.append` records a transcript and stores nothing while the
    namespace's logging switch (`conversation.set_logging`) is off; this op is
    one user's opt-in for one message and never changes that switch. The
    message is flagged saved for its owner, and
    `conversation.search_saved_messages` searches only flagged messages. A
    message the transcript already holds is flagged in place (its run_id and
    content stay as recorded), not written twice.
    """

    org: str
    namespace: str
    agent: str
    # The client's conversation id; this remains the thread id in Loom.
    conversation_id: str = Field(min_length=1, max_length=256)
    # The client's stable message id. Re-saving it is idempotent.
    message_id: str = Field(min_length=1, max_length=256)
    # Only selectable user and assistant messages are embedded.
    role: Literal["user", "assistant"]
    # The message text; ignored when the transcript already holds the message.
    content: str = Field(min_length=1, max_length=120_000)
    # The owner is a hard filter on the paired search operation.
    user_id: str = Field(min_length=1, max_length=256)


class ConversationSaveMessageOutput(BaseModel):
    conversation_id: str
    message_id: str
    # True when the turn is saved and has a vector the saved search ranks: a new
    # write, a re-save (finishing what an interrupted save left behind), and a
    # transcript turn that is now flagged saved. False with a `reason` otherwise,
    # never for a disabled logging switch.
    indexed: bool
    # "duplicate": already saved, nothing changed. "owner_mismatch": the stored
    # turn belongs to another user. "deleted": the stored turn was tombstoned.
    # "unsupported_role": the stored turn is a system or tool turn, which is not
    # embedded. "embed_failed": the turn is saved but its embed failed; saving it
    # again retries the embed. "high_sensitivity": the turn's text reads as high
    # (a credential, card number, SSN or stated PIN), which is never embedded, so it is
    # not indexed.
    reason: Literal[
        "",
        "duplicate",
        "owner_mismatch",
        "deleted",
        "unsupported_role",
        "embed_failed",
        "high_sensitivity",
    ] = ""
    # The stored turn's timestamp; the time of the refusal when one is refused.
    ts: datetime


class ConversationUnsaveMessageInput(BaseModel):
    """Withdraw one message from a user's saved-message search."""

    org: str
    namespace: str
    agent: str
    # The client's conversation id, as given to conversation.save_message.
    conversation_id: str = Field(min_length=1, max_length=256)
    # The client's message id, as given to conversation.save_message.
    message_id: str = Field(min_length=1, max_length=256)
    # Only this user's saved row is withdrawn.
    user_id: str = Field(min_length=1, max_length=256)


class ConversationUnsaveMessageOutput(BaseModel):
    conversation_id: str
    message_id: str
    # False when no saved row of this user exists: never saved, already
    # withdrawn, or saved by another user (which is not confirmed).
    found: bool
    # True when the turn itself was removed: the namespace does not record
    # transcripts, so the row existed only because of the save. False keeps
    # the turn in the recorded transcript, no longer flagged saved.
    removed: bool = False
    ts: datetime


class ConversationSetLoggingInput(BaseModel):
    """Toggle whether this namespace records conversation transcripts. When
    disabled, conversation.append accepts calls but stores nothing. An admin of the
    namespace may set it, and so may a writer in a namespace that is their own."""

    org: str
    namespace: str
    # True records transcripts in this namespace; False makes `append` store nothing.
    enabled: bool


class ConversationSetLoggingOutput(BaseModel):
    namespace: str
    # The logging switch as it now stands.
    enabled: bool
    # When this call changed the switch, in epoch milliseconds (`namespace.get`'s
    # `conversation_logging_set_at`).
    set_at: int = 0


class _ConversationEntry(BaseModel):
    msg_id: str
    # The agent that wrote this turn; a thread read with agent "*" holds several.
    agent: str = ""
    # Who wrote the turn: empty when it is the caller (or a token the caller made), else
    # the writer's name, `<person>(token)` for a token that acts as its maker, or `unknown`.
    by: str = ""
    role: ConversationRole
    content: str
    reasoning: str
    user_id: str
    run_id: str
    metadata: dict[str, Any]
    tokens: int
    ts: datetime


class ConversationUpdateInput(BaseModel):
    """Update one thread's title/metadata/run_id. Identity
    (org, namespace, agent, thread_id) is the key and can't be changed.
    """

    org: str
    namespace: str
    agent: str
    # The thread to update; an unknown thread returns `updated=False`.
    thread_id: str
    # Handler raises 400 if all three are absent (no-op signals a caller bug).
    title: str | None = None
    # New metadata JSON, replacing the old object whole and refused (422) as in
    # `conversation.create`; None leaves it unchanged.
    metadata: dict[str, Any] | None = None
    # The thread's new run; None or "-" leaves it unchanged, "" detaches it from its run.
    run_id: str | None = None


class ConversationUpdateOutput(BaseModel):
    # False when the thread has no thread row (never created); nothing is written then.
    updated: bool
    # Echo of the input `thread_id`.
    thread_id: str
    # The new `updated_at` of the thread; None when nothing was updated.
    updated_at: datetime | None = None


class ConversationDeleteInput(BaseModel):
    """Delete one session for good: its recorded turns, thread row and embeddings, and the
    turns kept for memory extraction, every agent's. Memories learned from it stay.

    Name the session by `thread_id` or by a search hit's `ref`. An admin of the namespace
    may delete any session; anyone else only a session every row of which they wrote (as
    themselves, or through a token they made that acts as them). A caller who wrote none of
    it gets 404; one who wrote part of it gets 403, and an admin can delete it.

    The delete runs as an erasure saga: `erasure.status` follows one that has not finished,
    and a second delete of the same session while it runs answers that saga.
    `confirm_thread_id` must equal the session id, a guard against a wrong pick in a list.
    """

    org: str
    namespace: str
    # Part of the identity tuple; the delete covers every agent's turns of the session.
    agent: str
    # The session to delete; pass it or `ref`. Never "-", which means no session.
    thread_id: str | None = Field(default=None, min_length=1, max_length=256)
    # A turn of a search hit (`session:<id>#<n>`): deletes that turn's whole session.
    ref: str | None = Field(default=None, min_length=10, max_length=600)
    # Must equal the session id (`thread_id`, or the id inside `ref`), or the call fails
    # with 400 and nothing is deleted.
    confirm_thread_id: str = Field(..., min_length=1, max_length=256)

    @field_validator("thread_id")
    @classmethod
    def _thread_id_names_a_session(cls, v: str | None) -> str | None:
        if v is not None and named(v) is None:
            raise ValueError(NO_SESSION)
        return v

    @field_validator("ref")
    @classmethod
    def _ref_names_a_turn(cls, v: str | None) -> str | None:
        if v is None:
            return None
        try:
            parse_ref(v)
        except NoSession:
            raise
        except ValueError:
            raise ValueError(
                "ref must look like session:<id>#<turn>, as a search hit gives it"
            ) from None
        return v.strip()

    @model_validator(mode="after")
    def _ref_or_thread_id(self) -> ConversationDeleteInput:
        if self.ref is not None and self.thread_id is not None:
            raise ValueError(
                "pass ref (a session:<id>#<n> from a search hit) or thread_id, not both"
            )
        if self.ref is None and self.thread_id is None:
            raise ValueError("pass ref or thread_id")
        return self

    @property
    def session_id(self) -> str:
        """The session named by `thread_id` or `ref`."""
        return parse_ref(self.ref).session_id if self.ref is not None else str(self.thread_id)


class ConversationDeleteOutput(BaseModel):
    # The session id deleted.
    thread_id: str
    # The erasure saga's id; `erasure.status` and `erasure.list` answer it.
    erasure_id: str
    # `completed`, `in_progress` (a delete of the same session already running, answered
    # as it stands, or one handed to the recovery worker) or `failed` (the recovery worker
    # retries it).
    status: ErasureStatus
    # When the delete finished (UTC); None while it has not.
    deleted_at: datetime | None = None
    # {saga step: rows it deleted}; {} for a delete already running.
    rows_affected: dict[str, int] = Field(default_factory=dict)
    # Sum of `rows_affected`.
    total: int = 0


class ConversationUndoImportInput(BaseModel):
    """Tombstone the turns one `loom ingest-transcript` run wrote, by its batch id.

    Only turns the caller wrote (its writer list) are touched; a turn someone saved stays.
    A thread left with no live turn loses its title too. The dedup key keeps tombstones,
    so importing the same turns again stores nothing."""

    org: str
    namespace: str
    # The batch id the import printed: `imp_` and 16 lowercase hex characters.
    batch_id: str = Field(..., pattern=r"^imp_[0-9a-f]{16}$")
    # True counts the batch's live turns and removes nothing; default false.
    dry_run: bool = False


class ConversationUndoImportOutput(BaseModel):
    # Echo of the input `batch_id`.
    batch_id: str
    # Distinct turns this call tombstoned; with `dry_run`, the distinct live turns the batch
    # still holds.
    turns_removed: int = 0
    # Threads this call changed: those its turns belong to, and those whose title it
    # blanked for an earlier call that stopped; with `dry_run`, those an apply would
    # change: the batch's, and up to 10 an earlier call emptied and left titled.
    threads: int = 0
    # True when more of the batch remains: call again with the same input.
    more: bool = False


class ConversationGetInput(BaseModel):
    """Fetch one thread by id, or the turns around a search hit's `ref`.

    A thread read returns the thread's metadata and, on request, its messages. A `ref` read
    finds the session in the addressed namespace, else in the caller's other namespaces in
    search's fan-out order, from its recorded conversation or, when it has none, from the
    turns kept for memory extraction. It numbers the turns as the search did, so the window
    holds the hit's turn and its neighbours, every agent's, under the caller's reach in that
    namespace. A missing session, a turn the caller may not read and a turn whose text reads
    as high all answer `found: false`."""

    org: str
    namespace: str
    # "*" or "-" reads every agent's turns in the thread (a turn two agents both logged
    # once), for a caller that has only its id, as conversation.search reads "*" and "-";
    # any other value reads that one agent's. A `ref` read reads every agent's.
    agent: str
    # The thread to fetch; pass it or `ref`.
    thread_id: str | None = None
    # A turn of a search hit (`session:<id>#<n>`): reads `window` turns on each side of it.
    ref: str | None = Field(default=None, min_length=10, max_length=600)
    # Turns read on each side of the `ref` turn (0-20).
    window: int = Field(default=3, ge=0, le=20)
    # Characters of each turn a `ref` read returns (40-8000); a longer turn is cut and
    # marked `truncated`.
    max_chars: int = Field(default=2000, ge=40, le=8000)
    # Default off: keeps the metadata lookup to two point reads. Flip on to replay.
    include_messages: bool = False
    # At most this many messages when `include_messages` is set (1-1000).
    limit: int = Field(default=100, ge=1, le=1000)
    # Messages to skip from the end `order` counts from.
    offset: int = Field(default=0, ge=0)
    # Which end of the thread the page is counted from. `asc` (default) is
    # oldest-first replay; `desc` is the tail: offset 0 / limit N returns the
    # newest N turns, newest first — one call for "the last N turns" instead
    # of fetching the whole thread and slicing client-side.
    order: Literal["asc", "desc"] = "asc"

    @field_validator("ref")
    @classmethod
    def _ref_names_a_turn(cls, v: str | None) -> str | None:
        if v is None:
            return None
        try:
            parse_ref(v)
        except NoSession:
            raise
        except ValueError:
            raise ValueError(
                "ref must look like session:<id>#<turn>, as a search hit gives it"
            ) from None
        return v.strip()

    @model_validator(mode="after")
    def _ref_or_thread_id(self) -> ConversationGetInput:
        if self.ref is not None and self.thread_id is not None:
            raise ValueError(
                "pass ref (a session:<id>#<n> from a search hit) or thread_id, not both"
            )
        if self.ref is None and self.thread_id is None:
            raise ValueError("pass ref or thread_id")
        return self


class _SessionTurn(BaseModel):
    # session:<id>#<n>: this turn's place in its session, as a search hit names it.
    ref: str
    # Who spoke the turn.
    said: Literal["user", "assistant"]
    ts: datetime
    # Who wrote the turn: empty when it is the caller (or a token the caller made), else
    # the writer's name, `<person>(token)` for a token that acts as its maker, or `unknown`.
    by: str = ""
    # The turn's text, at most `max_chars` characters.
    content: str
    # The turn was longer than `max_chars` and `content` is cut.
    truncated: bool = False


class ConversationGetOutput(BaseModel):
    # False when the thread has neither a thread row nor any live message; on a `ref`
    # read, when the ref's turn cannot be read.
    found: bool
    # Echo of the input `thread_id`; on a `ref` read, the ref's session.
    thread_id: str
    # Title from `conversation.create` or `update`; empty when none was set.
    title: str = ""
    # Thread metadata JSON; `{}` when none was set, apart from the titler's
    # `title_refused` mark.
    metadata: dict[str, Any] = Field(default_factory=dict)
    run_id: str = "-"
    user_id: str = "-"
    # The thread's owner (the agent of its thread row); for a thread built by appends
    # only, the latest writer among the messages read, so empty without `include_messages`.
    agent: str = ""
    # When the thread row was first written; None for a thread built by appends only.
    created_at: datetime | None = None
    # When the thread row last changed; None for a thread built by appends only.
    updated_at: datetime | None = None
    # Live (not tombstoned) messages in the thread, returned even without messages; on a
    # `ref` read, the session's highest turn number.
    msg_count: int = 0
    # Populated only when include_messages=True; simple limit/offset slicing
    # (cursor-paginated walks belong on conversation.list).
    messages: list[_ConversationEntry] = Field(default_factory=list)
    # With `order="asc"`, the `conversation.list` cursor for the turns after this page;
    # None when the page reaches the end, or the order is `desc`.
    next_cursor: str | None = None
    # On a `ref` read: where the turns were read from, the recorded conversation or the
    # turns kept for memory extraction; empty on a thread read.
    source: Literal["conversation", "evidence", ""] = ""
    # On a `ref` read: the namespace the session was read in; empty on a thread read.
    namespace: str = ""
    # On a `ref` read: the ref's turn and its live neighbours within `window`, in order. A
    # neighbour the caller may not read or whose text reads as high is left out, and the
    # others keep their numbers.
    turns: list[_SessionTurn] = Field(default_factory=list)
    # Whether the caller may delete this session with `conversation.delete`: an admin of
    # the namespace, or every row of the session is the caller's. The delete checks again.
    deletable: bool = False


class ConversationListInput(BaseModel):
    org: str
    namespace: str
    # "*" or "-" reads every agent's turns in the thread (a turn two agents both logged
    # once), for a caller that has only its id, as conversation.search reads "*" and "-";
    # any other value reads that one agent's.
    agent: str
    # The thread to page through, oldest message first.
    thread_id: str
    run_id: str | None = None  # optional filter; None or "-" = every run
    # At most this many messages per page (1-1000).
    limit: int = Field(default=100, ge=1, le=1000)
    cursor: str | None = None  # opaque (ts, msg_id)


class ConversationListOutput(BaseModel):
    # The page of messages in chronological order.
    rows: list[_ConversationEntry]
    # Pass as `cursor` for the next page; None when this is the last page. Read with "*",
    # two agents' different turns that share a millisecond and an id across a page
    # boundary lose the second to the cursor, which carries only (ts, msg_id).
    next_cursor: str | None = None


class ConversationSearchInput(BaseModel):
    """Find past-session user and assistant turns by words, phrase or meaning.

    Turns come from the recorded conversations and from the turns kept for memory
    extraction, which a namespace keeps with recording off too; a session in both is served
    from its recording. They rank by their words (BM25 over the whole turn), by an exact
    phrase, or by meaning (embedding similarity, recorded conversations only), each hit with
    a ref to read around it. `hybrid` fuses the words and meaning rankings by reciprocal
    rank. A turn several agents logged is one hit, and a page takes at most two hits of one
    session. No hit returns text that reads as high: the page checks each turn whole. In a
    namespace that is not the caller's own and does not record conversations, only the
    caller's own sessions are searched. An empty answer says why in `empty_note`."""

    org: str
    namespace: str
    # "*" or "-" searches every agent's turns; any other value, that one agent's.
    agent: str
    # Words to rank turns by. Empty reads by phrase, time window or thread alone, newest first.
    query: str = ""
    # An exact phrase, case-insensitive and word-bounded: every hit holds it, in every mode.
    phrase: str | None = Field(default=None, min_length=1, max_length=200)
    # hybrid = words and meaning fused; lexical = words (BM25); semantic = meaning only, over
    # recorded conversations alone.
    search_mode: Literal["hybrid", "semantic", "lexical"] = "hybrid"
    # relevance (needs a query) or recent (newest first). Unset: relevance with a query,
    # recent without.
    order: Literal["relevance", "recent"] | None = None
    # Keep turns written at or after this ISO date or time (UTC when no offset is given; a
    # bare date: its 00:00).
    since: datetime | None = None
    # Keep turns written at or before this ISO date or time (UTC when no offset is given; a
    # bare date: through that day's end).
    until: datetime | None = None
    # A repository id as the plugin tags it (`repo:<id>` or `<id>`): only turns stamped with
    # it, read by words alone. Turns written before the stamp existed never match.
    repo: str | None = Field(default=None, min_length=1, max_length=200)
    # Only the sessions the caller wrote, in every namespace searched.
    mine: bool = False
    thread_id: str | None = None  # optional: scope to one thread
    run_id: str | None = None  # optional: filter by run_id; None or "-" = every run
    # Only this speaker's turns; system and tool turns are never searched.
    role: ConversationRole | None = None
    # Optional owner filter; None or "-" = every user. Integrations that serve many
    # users from one namespace set it so a search cannot cross their user boundary.
    user_id: str | None = None
    # At most this many hits (1-200).
    top_k: int = Field(default=20, ge=1, le=200)
    # "all_mine" also reads the caller's own namespaces, up to
    # `memory_search_fanout_max_namespaces`, as knowledge.search does.
    namespace_scope: Literal["this", "all_mine"] = "all_mine"
    # Weight of the words ranking in hybrid fusion (0-1); the meaning ranking weighs 1.
    lexical_weight: float = Field(default=1.0, ge=0.0, le=1.0, json_schema_extra=MCP_HIDDEN)

    @field_validator("phrase")
    @classmethod
    def _blank_phrase_is_none(cls, v: str | None) -> str | None:
        if v is None:
            return None
        return v.strip() or None

    @field_validator("repo")
    @classmethod
    def _repo_id(cls, v: str | None) -> str | None:
        """The id a turn's metadata holds: the tag's `repo:` prefix is not part of it."""
        if v is None:
            return None
        return v.strip().removeprefix("repo:") or None

    @field_validator("until", mode="before")
    @classmethod
    def _bare_until_date_covers_the_day(cls, v: Any) -> Any:
        if isinstance(v, str) and _BARE_DATE.fullmatch(v.strip()):
            return f"{v.strip()}T23:59:59.999+00:00"
        return v

    @field_validator("since", "until")
    @classmethod
    def _naive_is_utc(cls, v: datetime | None) -> datetime | None:
        return v.replace(tzinfo=UTC) if v is not None and v.tzinfo is None else v

    @model_validator(mode="after")
    def _something_to_search(self) -> ConversationSearchInput:
        has_query = bool(self.query.strip())
        windowed = self.since is not None or self.until is not None
        if not (has_query or self.phrase or windowed or self.thread_id):
            raise ValueError(
                "conversation.search needs a query, a phrase, a since/until window or a thread_id"
            )
        if self.search_mode == "semantic" and not has_query:
            raise ValueError('search_mode "semantic" needs a query')
        if self.order == "relevance" and not has_query:
            raise ValueError('order "relevance" needs a query; use "recent" to list by time')
        if self.since is not None and self.until is not None and self.since > self.until:
            raise ValueError("since is after until")
        return self


class _ConversationHit(BaseModel):
    # session:<id>#<n>: the session and the turn's place in it, to read around the turn.
    ref: str
    # The session id: the conversation's thread for a conversation hit, the kept turn's
    # session for an evidence hit (no thread to open; see source).
    thread_id: str
    msg_id: str = ""
    # Who spoke the turn.
    said: Literal["user", "assistant"]
    ts: datetime
    # The thread's title; empty when it has none.
    title: str = ""
    # Who wrote the session: empty when it is the caller (or a token the caller made), else
    # the writer's name, `<person>(token)` for a token that acts as its maker, or `unknown`.
    by: str = ""
    # Characters of the turn (`conversation_search_excerpt_chars`) centred on the first match.
    content_excerpt: str
    # Set only when the hit is not in the addressed namespace.
    namespace: str = ""
    source: Literal["conversation", "evidence"] = "conversation"
    # Which ranking found the turn: the words, the meaning, or both.
    match: Literal["lexical", "semantic", "both"]
    # Whether the caller may delete this hit's session with `conversation.delete`: an admin
    # of its namespace, or every row of the session is the caller's. The delete checks again.
    deletable: bool = False


class ConversationSearchOutput(BaseModel):
    # Matching turns, best first (newest first under order "recent"); a meaning-only hit
    # clears the similarity floor.
    hits: list[_ConversationHit]
    # Namespaces of the caller an all_mine search did not read because it stops
    # at `memory_search_fanout_max_namespaces`; address one by name to search it.
    namespaces_skipped: list[str] = Field(default_factory=list)
    # More turns matched the words than `conversation_search_max_candidates`: the newest
    # months were scored and older matches left out.
    lexical_truncated: bool = False
    # One sentence saying why `hits` is empty; empty when there are hits.
    empty_note: str = ""


class ConversationSearchSavedMessagesInput(BaseModel):
    """Hybrid search over only the messages one user saved with
    conversation.save_message, not the whole transcript.

    `conversation.search` ranks every recorded turn of a namespace (or of all
    the caller's namespaces); this op stays in one namespace and returns only
    turns flagged saved and owned by `user_id`.
    """

    org: str
    namespace: str
    agent: str
    user_id: str = Field(min_length=1, max_length=256)
    query: str = Field(min_length=1, max_length=20_000)
    conversation_id: str | None = Field(default=None, max_length=256)
    role: Literal["user", "assistant"] | None = None
    top_k: int = Field(default=20, ge=1, le=200)
    # hybrid: the vector leg and a BM25 leg over each message's whole text,
    # fused by reciprocal rank; semantic: vector only; lexical: BM25 only.
    search_mode: Literal["hybrid", "semantic", "lexical"] = "hybrid"
    # Weight of the BM25 leg in the fusion (hybrid mode); 1.0 = equal weight.
    lexical_weight: float = Field(default=1.0, ge=0.0, le=1.0)


class _SavedMessageHit(ProjectedRow):
    conversation_id: str
    message_id: str
    role: Literal["user", "assistant"]
    # A window of the message: its opening, or the text around the first matched term
    # in a keyword hit; empty in the saved list when it reads as high.
    content_excerpt: str
    ts: datetime


class ConversationSearchSavedMessagesOutput(BaseModel):
    hits: list[_SavedMessageHit]


class ConversationListSavedMessagesInput(BaseModel):
    """Page through the messages a user saved, newest first, with no query: the
    first view of a "Saved" panel before anything is typed."""

    org: str
    namespace: str
    agent: str
    # Only this user's saved messages are listed.
    user_id: str = Field(min_length=1, max_length=256)
    # Optional: only the messages saved from one conversation.
    conversation_id: str | None = Field(default=None, max_length=256)
    # At most this many messages per page (1-200).
    limit: int = Field(default=50, ge=1, le=200)
    # Opaque; pass the previous page's `next_cursor`.
    cursor: str | None = None
    # The output fields the caller reads (a whitelist resolved against the row model;
    # an unknown name is a 422); unset, every field.
    fields: list[str] | None = None


class ConversationSavedStatusInput(BaseModel):
    """Which of a conversation's messages a user has saved, in one call: a chat
    client draws every message's saved state when it opens the conversation."""

    org: str
    namespace: str
    agent: str
    user_id: str = Field(min_length=1, max_length=256)
    # The conversation the messages belong to; message ids are unique within it.
    conversation_id: str = Field(min_length=1, max_length=256)
    # The messages to check (1-500).
    message_ids: list[str] = Field(min_length=1, max_length=500)


class ConversationSavedStatusOutput(BaseModel):
    # The subset of `message_ids` this user has saved, in the order asked.
    saved: list[str]


class ConversationListSavedMessagesOutput(BaseModel):
    # The page, most recently saved first.
    rows: list[_SavedMessageHit]
    # Pass as `cursor` for the next page; None when this is the last page.
    next_cursor: str | None = None


# conversation.threads — recent thread list (grouped over loom.conversations),
# for the Conversations page's no-query "what threads exist" entry point.
class ConversationThreadsInput(BaseModel):
    org: str
    namespace: str
    agent: str = "*"  # "*" or "-" lists every agent's threads
    # Only threads with a live message in the last this many days (1-365).
    window_days: int = Field(default=30, ge=1, le=365)
    # At most this many threads (1-200).
    limit: int = Field(default=30, ge=1, le=200)
    # Threads to skip before the page (0-100,000); default 0, the first page.
    offset: int = Field(default=0, ge=0, le=100_000)
    # The output fields the caller reads (a whitelist
    # resolved against the row model; an unknown name is a 422); unset, every
    # field. Every list operation is projectable.
    fields: list[str] | None = None


class ConversationThreadSummary(ProjectedRow):
    thread_id: str
    agent: str
    msg_count: int
    first_seen: datetime
    last_seen: datetime
    last_role: str
    # The last turn's first 240 characters; empty when it reads as high.
    last_content_excerpt: str
    # Empty when untitled or when the title reads as high.
    title: str = ""


class ConversationThreadsOutput(BaseModel):
    # Threads, most recently active first, each with its count and last message excerpt.
    threads: list[ConversationThreadSummary]


class ConversationCompactInput(BaseModel):
    """Summarize old turns into one embedded system turn and tombstone the originals.

    The turns are the oldest ones before the last `keep_recent` that fit the
    summarizer's prompt; their embeddings are tombstoned too, except a turn another
    agent of the thread still holds live with the same text, as a turn search indexes
    (user, assistant or a summary).
    The summary carries metadata.compacted_from=[msg_ids]; when its embed fails,
    no summary is written and no turn is tombstoned (`reason="embed-failed"`), and the
    same holds for a summary that reads as high (`reason="summary-high-sensitivity"`).

    Idempotent: re-running on an already-summarized window is a no-op.
    """

    org: str
    namespace: str
    agent: str
    # The thread to compact.
    thread_id: str
    # The newest this many messages stay verbatim; older ones are summarized, as many
    # as fit the summarizer's prompt.
    keep_recent: int = Field(default=10, ge=1, le=200)
    # Skip when fewer new turns than this precede the last keep_recent; an earlier
    # summary does not count.
    min_to_compact: int = Field(default=4, ge=1, le=50)


class ConversationCompactOutput(BaseModel):
    # True when a summary was written and the originals tombstoned; `reason` says why not.
    compacted: bool
    # How many older messages the summary replaced, not counting an earlier summary; 0
    # when not compacted.
    messages_summarized: int
    # Id of the synthetic `system` summary message; empty when not compacted.
    summary_msg_id: str = ""
    # Prompt tokens the summarizer LLM call used; 0 when no call was made.
    tokens_in: int = 0
    # Completion tokens of the summary; 0 when no call was made.
    tokens_out: int = 0
    # Why compacted=False: nothing-to-compact, below-min-to-compact, already-compacted,
    # summarizer-empty, embed-failed (retry once the embedder answers),
    # summary-high-sensitivity (do not retry: the same window gets the same summary).
    reason: str = ""
