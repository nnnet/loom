"""conversation.{create,append,update,delete,get,list,search,...} handlers."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

from server.auth import authz
from server.auth.fail_closed import note_answered_unverified
from server.auth.fanout import namespaces_to_search
from server.core import ch_params
from server.core.cursors import decode_cursor as _decode_cursor
from server.core.cursors import encode_cursor as _encode_cursor
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import (
    AuthInsufficientError,
    NotFoundError,
    OverloadedError,
    ValidationError,
)
from server.core.naming import SENTINEL, named
from server.core.past_time import CLOCK_MARGIN_S
from server.embedding import get_embedder
from server.embedding.documents import document_vector
from server.erasure.app import handlers as erasure_handlers
from server.erasure.app import ledger_reads
from server.erasure.app.saga_steps import SESSION_STEPS
from server.identity.app.conversation_logging import (
    check_may_set_logging,
    set_conversation_logging,
)
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import ReadFilters
from server.knowledge.api.models_conversations import (
    ConversationAppendInput,
    ConversationAppendOutput,
    ConversationCompactInput,
    ConversationCompactOutput,
    ConversationCreateInput,
    ConversationCreateOutput,
    ConversationDeleteInput,
    ConversationDeleteOutput,
    ConversationGetInput,
    ConversationGetOutput,
    ConversationImportInput,
    ConversationListInput,
    ConversationListOutput,
    ConversationListSavedMessagesInput,
    ConversationListSavedMessagesOutput,
    ConversationSavedStatusInput,
    ConversationSavedStatusOutput,
    ConversationSaveMessageInput,
    ConversationSaveMessageOutput,
    ConversationSearchInput,
    ConversationSearchOutput,
    ConversationSearchSavedMessagesInput,
    ConversationSearchSavedMessagesOutput,
    ConversationSetLoggingInput,
    ConversationSetLoggingOutput,
    ConversationThreadsInput,
    ConversationThreadsOutput,
    ConversationThreadSummary,
    ConversationUnsaveMessageInput,
    ConversationUnsaveMessageOutput,
    ConversationUpdateInput,
    ConversationUpdateOutput,
    _ConversationEntry,
    _ConversationHit,
    _SavedMessageHit,
    _SessionTurn,
)
from server.knowledge.app import session_search
from server.knowledge.app.session_reach import my_writer_list, session_reach, token_creators
from server.knowledge.app.session_search import SessionQuery
from server.knowledge.domain.conversations import (
    CLICKHOUSE_JSON_DEPTH,
    EMBEDDED_EXCERPT_CHARS,
    LISTED_MARGIN_CHARS,
    THREAD_EXCERPT_CHARS,
    clickhouse_refuses,
    metadata_object,
)
from server.knowledge.domain.session_reach import delete_verdict
from server.knowledge.domain.session_refs import (
    SessionRef,
    by_label,
    first_holder,
    format_ref,
    parse_ref,
)
from server.knowledge.store import session_lexical
from server.memory.app.provenance import session_owner
from server.memory.domain.sensitivity import (
    listed_text,
    reads_high,
    without_high,
)
from server.observability.budget_shape import note_budget_shape
from server.observability.genai import staged
from server.observability.otel import traced
from server.operations.base import Role
from server.operations.read_projection import project_rows
from server.settings.budgets import llm_max_tokens

if TYPE_CHECKING:
    from server.knowledge.domain.session_reach import Reach
    from server.knowledge.domain.session_refs import SessionHit
    from server.knowledge.store.conversations import (
        ConversationEmbeddingRow,
        MessageInsert,
        MessageRow,
        StoredEmbedding,
        StoredMessage,
    )

log = logging.getLogger(__name__)

# Why conversation.save_message did not index a turn (`indexed=False`).
SaveRefusal = Literal[
    "owner_mismatch", "deleted", "unsupported_role", "embed_failed", "high_sensitivity"
]

# Why search never embeds a turn ("" when it does): `ConversationAppendOutput.not_indexed`.
NeverEmbedded = Literal["", "role", "high_sensitivity"]


async def _never_embedded_reason(role: str, content: str) -> NeverEmbedded:
    """Why search never embeds this turn: "role" for a system or tool turn,
    "high_sensitivity" for text that reads as high, "" when it embeds it. `reads_high`
    runs off the event loop: a turn can be megabytes long."""
    if role not in ("user", "assistant"):
        return "role"
    if await asyncio.to_thread(reads_high, content):
        return "high_sensitivity"
    return ""


class _LiveTurn(NamedTuple):
    """A live stored turn a re-sent append or import found, as read under the current
    embedder."""

    message: StoredMessage
    embedding: StoredEmbedding
    never_embedded: NeverEmbedded


async def _read_duplicate(
    conversation_repo: Any,
    input: ConversationAppendInput,
    msg_id: str,
    msg_ts: datetime,
) -> tuple[ConversationAppendOutput, _LiveTurn | None]:
    """The reply to a re-sent append or import of a msg_id that already landed, judged on
    the stored turn rather than the re-sent text, and that turn when it is live.

    A turn deleted or erased since answers "deleted", not stored. A live one answers
    "duplicate" with the vector it holds under the current embedder, checked before its
    role so a compaction summary reads indexed, then why it has none. The key's one row
    is this turn's vector unless `key_other_agent` says another agent's different turn
    wrote it."""
    with traced("ch.query.conversation_message_state"):
        message = await conversation_repo.message_state(
            input.org, input.namespace, input.agent, input.thread_id, msg_id, user_id=input.user_id
        )
    if message is None or message.tombstoned:
        ts = msg_ts if message is None else to_naive_utc(message.ts)
        return ConversationAppendOutput(msg_id=msg_id, ts=ts, stored=False, reason="deleted"), None
    with traced("ch.query.conversation_embedding_state"):
        embedding = await conversation_repo.embedding_state(
            input.org,
            input.namespace,
            input.agent,
            input.thread_id,
            msg_id,
            user_id=message.user_id,
            embedding_model=get_embedder().model_name,
            role=message.role,
            content=message.content,
        )
    never_embedded = await _never_embedded_reason(message.role, message.content)
    has_vector = embedding.key_current > 0 and embedding.key_other_agent == 0
    reply = ConversationAppendOutput(
        msg_id=msg_id,
        ts=to_naive_utc(message.ts),
        reason="duplicate",
        indexed=has_vector,
        not_indexed="" if has_vector else (never_embedded or "embed_failed"),
    )
    return reply, _LiveTurn(message, embedding, never_embedded)


async def namespace_recording_enabled(org: str, namespace: str) -> bool:
    """The namespace owner's Record conversations switch. Fails closed: a namespace
    with no stored answer is not recording."""
    from server.knowledge.store import conversations as conversation_repo

    return await conversation_repo.namespace_logging_enabled(org, namespace)


async def removed_turns(
    org: str, namespace: str, agent: str, thread_id: str, msg_ids: list[str]
) -> set[str]:
    """Those of `msg_ids` whose turn in `agent`'s thread `thread_id`, written by the
    caller (`my_writer_list` of `session_owner()`, the owner a replay carries), was
    removed and left its tombstone, so conversation.import stores it no more."""
    from server.knowledge.store import conversations as conversation_repo

    writers = await my_writer_list(org, session_owner())
    return await conversation_repo.removed_msg_ids(
        org, namespace, agent, thread_id, msg_ids, writers
    )


def _refuse_unreadable_metadata(metadata: dict[str, Any] | None) -> None:
    """A 422 naming `metadata` when ClickHouse's JSON functions cannot parse it (NaN, an
    infinity, a lone surrogate, a value deeper than 1024 levels): the titler could not add
    its mark without dropping the caller's keys."""
    if clickhouse_refuses(metadata):
        raise ValidationError(
            "metadata holds NaN, an infinity or a lone surrogate (half of a UTF-16 pair), "
            f"or a value deeper than {CLICKHOUSE_JSON_DEPTH} levels, which ClickHouse cannot "
            "read as JSON",
            field="metadata",
        )


async def handle_conversation_create(
    input: ConversationCreateInput,
) -> ConversationCreateOutput:
    """Open a thread container. Idempotent: re-creating an existing
    (org, namespace, thread_id) tuple replaces title/metadata/run_id
    (ReplacingMergeTree(updated_at))."""
    from server.knowledge.store import conversations as conversation_repo

    _refuse_unreadable_metadata(input.metadata)
    now = naive_utc_now()
    await conversation_repo.insert_thread(
        {
            "org": input.org,
            "namespace": input.namespace,
            "agent": input.agent,
            "thread_id": input.thread_id,
            "title": input.title,
            "metadata": json.dumps(input.metadata, sort_keys=True),
            "run_id": input.run_id,
            "user_id": input.user_id,
            "created_at": now,
            "updated_at": now,
        }
    )
    return ConversationCreateOutput(thread_id=input.thread_id, created_at=now)


async def _conversation_retention_days(org: str, namespace: str) -> int:
    """Effective conversation retention window in days (0 = no retention limit)."""
    from server.identity.app.registration import namespace_retention_days
    from server.settings import settings

    ns_days = await namespace_retention_days(org, namespace)
    if ns_days > 0:
        return ns_days
    return max(0, int(settings.retention_conversations_days))


async def _insert_message_row(
    conversation_repo: Any,
    msg_row: Any,
    input: ConversationAppendInput,
    msg_id: str,
    *,
    once_per_identity: bool,
) -> None:
    """Append `msg_row`, rewriting without dedup if a stale ClickHouse window dropped it."""
    with traced("ch.insert.conversation", role=input.role):
        await conversation_repo.append(msg_row, once_per_identity=once_per_identity)
    if not once_per_identity:
        return
    with traced("ch.query.conversation_message_exists"):
        landed = await conversation_repo.message_exists(
            input.org, input.namespace, input.agent, input.thread_id, msg_id
        )
    if not landed:
        # The deduplication window still holds a block of this turn whose
        # rows were since erased, and dropped this one.
        note_budget_shape("rewrite")
        with traced("ch.insert.conversation", role=input.role):
            await conversation_repo.append(msg_row, once_per_identity=False)


def _raise_embedding_key_conflict(thread_id: str, msg_id: str) -> Any:
    from fastapi import HTTPException

    raise HTTPException(
        status_code=409,
        detail={
            "code": "EMBEDDING_KEY_CONFLICT",
            "message": (
                f"thread {thread_id!r} msg_id {msg_id!r} is already indexed by another agent; "
                "use a distinct thread_id or msg_id"
            ),
        },
    )


async def _store_turn_embedding(
    conversation_repo: Any,
    msg_row: Any,
    input: ConversationAppendInput,
    msg_id: str,
    msg_ts: datetime,
    embedded: EmbeddedTurn,
    *,
    guard_existing_vector: bool = False,
) -> ConversationAppendOutput:
    """Persist `embedded` under the thread lock unless the message was deleted mid-embed."""
    async with conversation_repo.saved_message_write_lock(
        input.org, input.namespace, input.thread_id
    ):
        with traced("ch.query.conversation_message_exists"):
            live = await conversation_repo.message_exists(
                input.org, input.namespace, input.agent, input.thread_id, msg_id, live_only=True
            )
        if not live:
            await conversation_repo.tombstone_embedding_if_message_gone(
                input.org, input.namespace, input.agent, input.thread_id, msg_id
            )
            return ConversationAppendOutput(
                msg_id=msg_id, ts=msg_ts, stored=False, reason="deleted"
            )
        should_store = True
        has_vector = embedded.dim > 0
        if guard_existing_vector:
            with traced("ch.query.conversation_embedding_state"):
                existing = await conversation_repo.embedding_state(
                    input.org,
                    input.namespace,
                    input.agent,
                    input.thread_id,
                    msg_id,
                    user_id=msg_row.user_id,
                    embedding_model=embedded.model,
                    role=msg_row.role,
                    content=msg_row.content,
                )
            if existing.key_other_agent > 0:
                _raise_embedding_key_conflict(input.thread_id, msg_id)
            should_store = (
                existing.current == 0 and existing.key_current == 0 and existing.key_foreign == 0
            )
            if not should_store:
                # A concurrent write stored this key's row first: report the vector it holds.
                has_vector = existing.key_current > 0
            if should_store and existing.version_ts is not None:
                ver = to_naive_utc(existing.version_ts)
                if to_naive_utc(msg_row.ts) < ver:
                    msg_row = msg_row.model_copy(update={"ts": ver})
        # A save or unsave can finish while embedding runs. Read the live saved
        # owner under the lock before writing so we never resurrect an unsaved row.
        with traced("ch.query.conversation_saved_owner"):
            owner = await conversation_repo.saved_message_owner(
                input.org, input.namespace, input.agent, input.thread_id, msg_id
            )
        if msg_row.is_saved and owner is None:
            msg_row = msg_row.model_copy(update={"is_saved": False, "saved_at": None})
        if should_store:
            await _store_embedding(msg_row, embedded)
        if owner is not None:
            await _mark_saved(
                _TurnKey(input.org, input.namespace, input.agent, input.thread_id, msg_id),
                owner,
                tables=("loom.conversation_embeddings",),
            )
    return ConversationAppendOutput(
        msg_id=msg_id,
        ts=msg_ts,
        indexed=has_vector,
        not_indexed="" if has_vector else "embed_failed",
    )


async def _replay_import_turn(
    conversation_repo: Any,
    input: ConversationAppendInput,
    msg_id: str,
    msg_ts: datetime,
    *,
    now: datetime,
    retention_days: int | None = None,
) -> ConversationAppendOutput:
    """Finish any missing embedding when an imported turn already landed (e.g.
    cancelled between message insert and embedding write), using stored content
    and ownership while preserving deletion, retention, and sensitivity checks."""
    reply, live = await _read_duplicate(conversation_repo, input, msg_id, msg_ts)
    if live is None or live.never_embedded:
        return reply
    stored, emb = live.message, live.embedding
    stored_ts = to_naive_utc(stored.ts)
    if retention_days is None:
        retention_days = await _conversation_retention_days(input.org, input.namespace)
    if retention_days > 0 and stored_ts < now - timedelta(days=retention_days):
        # Retention removes this turn, so a missing vector is not finished: no embedding
        # row may outlive the turn.
        return reply
    if emb.key_other_agent > 0:
        _raise_embedding_key_conflict(input.thread_id, msg_id)
    if emb.current > 0 or emb.key_current > 0 or emb.key_foreign > 0:
        # The key already has its row; the reply says whether it holds a vector.
        return reply

    embedded = await _embed_turn(
        stored.content,
        org=input.org,
        namespace=input.namespace,
        thread_id=input.thread_id,
        msg_id=msg_id,
    )
    replay_row = conversation_repo.MessageInsert(
        org=input.org,
        namespace=input.namespace,
        agent=input.agent,
        thread_id=input.thread_id,
        msg_id=msg_id,
        role=stored.role,
        content=stored.content,
        user_id=stored.user_id,
        run_id=stored.run_id,
        is_saved=stored.saved_at is not None,
        saved_at=stored.saved_at,
        ts=stored_ts,
        writer=stored.writer,
    )
    out = await _store_turn_embedding(
        conversation_repo,
        replay_row,
        input,
        msg_id,
        stored_ts,
        embedded,
        guard_existing_vector=True,
    )
    if not out.stored:
        return out
    return out.model_copy(update={"reason": "duplicate"})


def _resolve_append_ts(ts: datetime | None, now: datetime) -> datetime:
    """A turn's stored time: `now` for a live append, an import's own stamp unchanged.
    Each turn of an import may reach a different replica, so clamping to the receiving
    replica's clock could reverse adjacent turns; a stamp later than now by more than
    the clock margin is refused instead."""
    if ts is None:
        return now
    msg_ts = to_naive_utc(ts)  # the input model refuses a stamp outside the UTC range
    if msg_ts > now + timedelta(seconds=CLOCK_MARGIN_S):
        raise ValidationError(
            "ts is later than the server's clock; send the time the turn happened, at or before now"
        )
    return msg_ts


async def _append_turn(
    input: ConversationAppendInput,
    *,
    ts: datetime | None = None,
    source_class: str = "",
    once_per_identity: bool = False,
) -> ConversationAppendOutput:
    """Shared implementation for `conversation.append` and `conversation.import`."""
    from server.knowledge.store import conversations as conversation_repo

    now = naive_utc_now()
    msg_ts = _resolve_append_ts(ts, now)

    msg_id = (
        input.msg_id
        or hashlib.sha256(f"{input.thread_id}|{input.role}|{input.content}".encode()).hexdigest()[
            :32
        ]
    )

    with traced("ch.query.conversation_logging_enabled"):
        logging_on = await conversation_repo.namespace_logging_enabled(input.org, input.namespace)
    if not logging_on:
        return ConversationAppendOutput(
            msg_id=msg_id, ts=msg_ts, stored=False, reason="logging_disabled"
        )

    retention_days: int | None = None
    expired = False
    if ts is not None:
        retention_days = await _conversation_retention_days(input.org, input.namespace)
        expired = retention_days > 0 and msg_ts < now - timedelta(days=retention_days)

    never_embedded = await _never_embedded_reason(input.role, input.content)
    meta = dict(input.metadata)
    if source_class:
        meta["source_class"] = source_class

    msg_row = conversation_repo.MessageInsert(
        org=input.org,
        namespace=input.namespace,
        agent=input.agent,
        thread_id=input.thread_id,
        msg_id=msg_id,
        role=input.role,
        content=input.content,
        reasoning=input.reasoning,
        user_id=input.user_id,
        run_id=input.run_id,
        metadata=json.dumps(meta, sort_keys=True),
        tokens=input.tokens,
        ts=msg_ts,
        writer=session_owner(),
    )

    # For identity-deduped imports, serialize check + insert under the thread
    # lock so two concurrent callers cannot both observe absent and both retry
    # with once_per_identity=False.
    if once_per_identity:
        async with conversation_repo.saved_message_write_lock(
            input.org, input.namespace, input.thread_id
        ):
            with traced("ch.query.conversation_message_exists"):
                already = await conversation_repo.message_exists(
                    input.org, input.namespace, input.agent, input.thread_id, msg_id
                )
            if not already and not expired:
                if not never_embedded:
                    with traced("ch.query.conversation_embedding_state"):
                        existing_emb = await conversation_repo.embedding_state(
                            input.org,
                            input.namespace,
                            input.agent,
                            input.thread_id,
                            msg_id,
                            user_id=input.user_id,
                            embedding_model=get_embedder().model_name,
                            role=input.role,
                            content=input.content,
                        )
                    # Decided under the thread lock, before this turn is written: a
                    # peer's different turn whose vector is still on its way counts.
                    if existing_emb.key_other_agent > 0 or existing_emb.key_other_turn > 0:
                        _raise_embedding_key_conflict(input.thread_id, msg_id)
                await _insert_message_row(
                    conversation_repo, msg_row, input, msg_id, once_per_identity=True
                )
        if already:
            return await _replay_import_turn(
                conversation_repo,
                input,
                msg_id,
                msg_ts,
                now=now,
                retention_days=retention_days,
            )
        if expired:
            return ConversationAppendOutput(
                msg_id=msg_id, ts=msg_ts, stored=False, reason="deleted"
            )
    else:
        with traced("ch.query.conversation_message_exists"):
            already = await conversation_repo.message_exists(
                input.org, input.namespace, input.agent, input.thread_id, msg_id
            )
        if already:
            # A re-sent append writes nothing and repairs nothing; it answers at this
            # call's time.
            reply, _ = await _read_duplicate(conversation_repo, input, msg_id, msg_ts)
            return reply.model_copy(update={"ts": msg_ts})
        if expired:
            return ConversationAppendOutput(
                msg_id=msg_id, ts=msg_ts, stored=False, reason="deleted"
            )

    if never_embedded:
        if not once_per_identity:
            await _insert_message_row(
                conversation_repo, msg_row, input, msg_id, once_per_identity=False
            )
        return ConversationAppendOutput(msg_id=msg_id, ts=msg_ts, not_indexed=never_embedded)

    if once_per_identity:
        embedded = await _embed_turn(
            input.content,
            org=input.org,
            namespace=input.namespace,
            thread_id=input.thread_id,
            msg_id=msg_id,
        )
    else:
        _, embedded = await asyncio.gather(
            _insert_message_row(conversation_repo, msg_row, input, msg_id, once_per_identity=False),
            _embed_turn(
                input.content,
                org=input.org,
                namespace=input.namespace,
                thread_id=input.thread_id,
                msg_id=msg_id,
            ),
        )
    return await _store_turn_embedding(
        conversation_repo,
        msg_row,
        input,
        msg_id,
        msg_ts,
        embedded,
        guard_existing_vector=once_per_identity,
    )


async def handle_conversation_append(
    input: ConversationAppendInput,
) -> ConversationAppendOutput:
    """Insert one message row, then its embedding row once the message landed."""
    return await _append_turn(input)


async def handle_conversation_import(
    input: ConversationImportInput,
) -> ConversationAppendOutput:
    """Import one historical turn with explicit timestamp, retention check, and provenance."""
    return await _append_turn(input, ts=input.ts, source_class="imported", once_per_identity=True)


class EmbeddedTurn(NamedTuple):
    """One turn's embed: the text embedded, its vector, the model that built it, and
    the error when it failed (no vector, `dim` 0)."""

    excerpt: str
    vector: list[float]
    dim: int
    model: str
    error: str


async def _embed_turn(
    content: str, *, org: str, namespace: str, thread_id: str, msg_id: str
) -> EmbeddedTurn:
    """Embed a turn's first `EMBEDDED_EXCERPT_CHARS` characters. Fail-open: a failed
    embed returns no vector and the error. The caller checks `reads_high` first: a
    turn that reads as high is never embedded."""
    embedder = get_embedder()
    excerpt = content[:EMBEDDED_EXCERPT_CHARS]
    try:
        with traced(
            "embed.compute.conversation", model=embedder.model_name, excerpt_len=len(excerpt)
        ):
            vector = await document_vector(embedder, excerpt)
        return EmbeddedTurn(excerpt, vector, embedder.dim, embedder.model_name, "")
    except Exception as e:  # noqa: BLE001 — a failed embed is returned to the caller, not raised
        log.warning(
            "conversation embed failed (org=%s ns=%s thread=%s msg=%s): %s",
            org,
            namespace,
            thread_id,
            msg_id,
            e,
        )
        return EmbeddedTurn(excerpt, [], 0, embedder.model_name, f"{type(e).__name__}: {e}")


async def _store_embedding(msg: MessageInsert, embedded: EmbeddedTurn) -> None:
    """Store the embedding row of message `msg` from `_embed_turn`'s result, with the
    message's identity, user, writer, saved flag and `ts`, then re-check the message
    (`tombstone_embedding_if_message_gone`). A failed embed is stored too, with the
    dead-letter columns recording the error."""
    assert msg.ts is not None, "an embedded message carries its own ts"
    from server.knowledge.store import conversations as conversation_repo

    embedding_row: ConversationEmbeddingRow = {
        "org": msg.org,
        "namespace": msg.namespace,
        "agent": msg.agent,
        "thread_id": msg.thread_id,
        "msg_id": msg.msg_id,
        "role": msg.role,
        # The text the vector was built from, which a re-embed starts from again.
        "content_excerpt": embedded.excerpt,
        "embedding_model": embedded.model,
        "embedding_dim": embedded.dim,
        "embedding": embedded.vector,
        "user_id": msg.user_id,
        "run_id": msg.run_id,
        "embed_attempts": 1 if embedded.dim > 0 else 0,
        "embed_last_error": embedded.error,
        "embed_failed_at": naive_utc_now() if embedded.error else None,
        "is_saved": msg.is_saved,
        "saved_at": msg.saved_at,
        "ts": msg.ts,
        "writer": msg.writer,
    }
    with traced("ch.insert.conversation_embedding", embedded=embedded.dim > 0):
        await conversation_repo.insert_embedding(embedding_row)
    await conversation_repo.tombstone_embedding_if_message_gone(
        msg.org, msg.namespace, msg.agent, msg.thread_id, msg.msg_id
    )


@dataclass(frozen=True)
class _TurnKey:
    org: str
    namespace: str
    agent: str
    thread_id: str
    msg_id: str


async def _mark_saved(key: _TurnKey, user_id: str, *, tables: tuple[str, ...]) -> None:
    from server.knowledge.store import conversations as conversation_repo

    for table in tables:
        with traced("ch.mutate.conversation_mark_saved", table=table):
            await conversation_repo.mark_message_saved(
                table,
                key.org,
                key.namespace,
                key.agent,
                key.thread_id,
                key.msg_id,
                user_id=user_id,
            )


async def handle_conversation_save_message(
    input: ConversationSaveMessageInput,
) -> ConversationSaveMessageOutput:
    """Persist one user's explicit search opt-in without enabling transcript capture."""
    from server.knowledge.store import conversations as conversation_repo

    async with conversation_repo.saved_message_write_lock(
        input.org, input.namespace, input.conversation_id
    ):
        return await _save_message(input)


async def _save_message(input: ConversationSaveMessageInput) -> ConversationSaveMessageOutput:
    from server.knowledge.store import conversations as conversation_repo

    key = _TurnKey(input.org, input.namespace, input.agent, input.conversation_id, input.message_id)
    user_id = input.user_id
    changed = False
    embedded: EmbeddedTurn | None = None
    stored = await _stored_turn(key, user_id)
    if stored is not None:
        refusal = await asyncio.to_thread(_save_refusal, stored, user_id)
        if refusal is not None:
            return _save_refused(input, refusal)
    elif await asyncio.to_thread(reads_high, input.content):
        return _save_refused(input, "high_sensitivity")  # nothing written

    with traced("ch.query.conversation_embedding_state"):
        emb = await conversation_repo.embedding_state(
            key.org,
            key.namespace,
            key.agent,
            key.thread_id,
            key.msg_id,
            user_id=user_id,
            embedding_model=get_embedder().model_name,
            role=stored.role if stored is not None else input.role,
            content=stored.content if stored is not None else input.content,
        )
    # Ownership first: a row another user owns refuses the same way whatever turn
    # it holds.
    if emb.foreign or emb.key_foreign:
        return _save_refused(input, "owner_mismatch")
    # Another agent indexes a different turn under this key, or logged one whose
    # vector is still on its way (as an import checks under the same lease); an
    # identical turn it logged too shares the row, and the save re-embeds it under
    # this agent below.
    if emb.key_other_agent > 0 or emb.key_other_turn > 0:
        _raise_embedding_key_conflict(key.thread_id, key.msg_id)

    if stored is None:
        # The vector is needed either way, so embed while the row is written.
        _, embedded = await asyncio.gather(
            _write_saved_turn(input, once_per_identity=True),
            _embed_turn(
                input.content,
                org=key.org,
                namespace=key.namespace,
                thread_id=key.thread_id,
                msg_id=key.msg_id,
            ),
        )
        stored = await _stored_turn(key, user_id)
        if stored is None:
            # The deduplication window still holds a block of this turn whose rows
            # were since erased, and dropped this one.
            note_budget_shape("rewrite")
            await _write_saved_turn(input, once_per_identity=False)
            stored = await _stored_turn(key, user_id)
        if stored is None:
            raise RuntimeError("conversation turn vanished between its write and its re-read")
        refusal = await asyncio.to_thread(_save_refusal, stored, user_id)
        if refusal is not None:
            return _save_refused(input, refusal)
        changed = True

    if stored.unsaved:
        await _mark_saved(key, user_id, tables=("loom.conversations",))
        stored = await _stored_turn(key, user_id)
        if stored is None:
            raise RuntimeError("conversation turn vanished while it was flagged saved")
        # Another user's save claimed the turn first.
        refusal = await asyncio.to_thread(_save_refusal, stored, user_id)
        if refusal is not None:
            return _save_refused(input, refusal)
        changed = True
    if emb.current == 0:
        # A save interrupted between its two writes, a failed embed's placeholder, or
        # a transcript turn whose embedding never landed: embed the stored text.
        if embedded is None or embedded.excerpt != stored.content[:EMBEDDED_EXCERPT_CHARS]:
            embedded = await _embed_turn(
                stored.content,
                org=key.org,
                namespace=key.namespace,
                thread_id=key.thread_id,
                msg_id=key.msg_id,
            )
        await _store_embedding(
            conversation_repo.MessageInsert(
                org=key.org,
                namespace=key.namespace,
                agent=key.agent,
                thread_id=key.thread_id,
                msg_id=key.msg_id,
                role=stored.role,
                content=stored.content,
                user_id=user_id,
                run_id=stored.run_id,
                is_saved=True,
                saved_at=stored.saved_at,
                ts=max(stored.ts, emb.version_ts or stored.ts),
                writer=stored.writer,
            ),
            embedded,
        )
        if embedded.error:
            return _save_refused(input, "embed_failed")
        changed = True
    elif emb.unsaved:
        await _mark_saved(key, user_id, tables=("loom.conversation_embeddings",))
        changed = True
    return ConversationSaveMessageOutput(
        conversation_id=input.conversation_id,
        message_id=input.message_id,
        indexed=True,
        reason="" if changed else "duplicate",
        ts=stored.ts,
    )


async def _stored_turn(key: _TurnKey, user_id: str) -> StoredMessage | None:
    from server.knowledge.store import conversations as conversation_repo

    with traced("ch.query.conversation_message_state"):
        return await conversation_repo.message_state(
            key.org, key.namespace, key.agent, key.thread_id, key.msg_id, user_id=user_id
        )


async def _write_saved_turn(
    input: ConversationSaveMessageInput, *, once_per_identity: bool
) -> None:
    """The transcript row of a turn the transcript does not hold, flagged saved
    for its user. The namespace's Record conversations switch does not apply:
    saving is the user's own choice for that one turn."""
    from server.knowledge.store import conversations as conversation_repo

    with traced("ch.insert.conversation", role=input.role):
        await conversation_repo.append(
            conversation_repo.MessageInsert(
                org=input.org,
                namespace=input.namespace,
                agent=input.agent,
                thread_id=input.conversation_id,
                msg_id=input.message_id,
                role=input.role,
                content=input.content,
                user_id=input.user_id,
                is_saved=True,
                saved_at=naive_utc_now(),
                ts=naive_utc_now(),
                writer=session_owner(),
            ),
            once_per_identity=once_per_identity,
        )


def _save_refusal(stored: StoredMessage, user_id: str) -> SaveRefusal | None:
    """Why a stored turn must not be (re)claimed by `user_id`, or None. Checked
    on every save, already-saved turns included, before anything is changed."""
    if stored.tombstoned:
        return "deleted"
    # The stored role wins over the request's: only user and assistant turns are
    # embedded, so a system or tool turn cannot be found by the saved search.
    if stored.role not in ("user", "assistant"):
        return "unsupported_role"
    if any(owner not in ("-", "", user_id) for owner in stored.owners):
        return "owner_mismatch"
    # A turn that reads as high is never embedded, so the saved search could
    # never find it.
    if reads_high(stored.content):
        return "high_sensitivity"
    return None


def _save_refused(
    input: ConversationSaveMessageInput, reason: SaveRefusal
) -> ConversationSaveMessageOutput:
    return ConversationSaveMessageOutput(
        conversation_id=input.conversation_id,
        message_id=input.message_id,
        indexed=False,
        reason=reason,
        ts=naive_utc_now(),
    )


async def handle_conversation_unsave_message(
    input: ConversationUnsaveMessageInput,
) -> ConversationUnsaveMessageOutput:
    """Withdraw a message from its owner's saved-message search.

    A namespace that records transcripts keeps the turn, unflagged: the owner
    chose to record it. One that does not removes it, since the row existed
    only because of the save. A row saved by another user is reported as not
    found, never as someone else's.
    """
    from server.knowledge.store import conversations as conversation_repo

    _conversation_read_scope()
    async with conversation_repo.saved_message_write_lock(
        input.org, input.namespace, input.conversation_id
    ):
        return await _unsave_message(input)


async def _unsave_message(
    input: ConversationUnsaveMessageInput,
) -> ConversationUnsaveMessageOutput:
    from server.knowledge.store import conversations as conversation_repo

    key = _TurnKey(input.org, input.namespace, input.agent, input.conversation_id, input.message_id)
    now = naive_utc_now()
    with traced("ch.query.conversation_saved_owner"):
        owner = await conversation_repo.saved_message_owner(
            key.org, key.namespace, key.agent, key.thread_id, key.msg_id
        )
    if owner is None:
        owner = await conversation_repo.saved_message_owner(
            key.org,
            key.namespace,
            key.agent,
            key.thread_id,
            key.msg_id,
            table="loom.conversation_embeddings",
        )
    if owner != input.user_id:
        return ConversationUnsaveMessageOutput(
            conversation_id=input.conversation_id,
            message_id=input.message_id,
            found=False,
            ts=now,
        )
    with traced("ch.query.conversation_logging_enabled"):
        recording = await conversation_repo.namespace_logging_enabled(input.org, input.namespace)
    # Reconciliation needs the transcript to interpret older embedding excerpts.
    for table in reversed(conversation_repo.SAVED_MESSAGE_TABLES):
        with traced("ch.mutate.conversation_unsave", table=table):
            await conversation_repo.unsave_message(
                table,
                key.org,
                key.namespace,
                key.agent,
                key.thread_id,
                key.msg_id,
                user_id=input.user_id,
                remove=not recording,
                when=now,
            )
    return ConversationUnsaveMessageOutput(
        conversation_id=input.conversation_id,
        message_id=input.message_id,
        found=True,
        removed=not recording,
        ts=now,
    )


async def handle_conversation_set_logging(
    input: ConversationSetLoggingInput,
) -> ConversationSetLoggingOutput:
    """Set the namespace's `conversation_logging_enabled`, which the Record conversations
    switch on the dashboard's Conversations page shows; conversation.append enforces it
    (no-op when off). It lives on the namespace directory row. An admin of the namespace
    sets it, and so does a writer in their own namespace (`check_may_set_logging`)."""
    await check_may_set_logging(input.org, input.namespace)
    set_at = await set_conversation_logging(input.org, input.namespace, input.enabled)
    return ConversationSetLoggingOutput(
        namespace=input.namespace, enabled=input.enabled, set_at=set_at
    )


async def handle_conversation_update(
    input: ConversationUpdateInput,
) -> ConversationUpdateOutput:
    """Update one thread's title, metadata, and/or run_id.

    Merges new fields onto the live row and re-inserts with a fresh
    `updated_at`. Returns `updated=False` when the thread doesn't exist.
    Refuses no-op calls (all optional fields unset) with 400 rather than
    writing a no-change row.
    """
    from fastapi import HTTPException

    from server.knowledge.store import conversations as conversation_repo

    # None and the identity sentinel "-" the SDKs stamp keep the thread's run; "" clears it.
    if input.run_id == SENTINEL:
        input = input.model_copy(update={"run_id": None})
    if input.title is None and input.metadata is None and input.run_id is None:
        raise HTTPException(
            status_code=400,
            detail={
                "code": "NO_FIELDS_PROVIDED",
                "message": (
                    "conversation.update requires at least one of `title`, `metadata`, or "
                    '`run_id` (`run_id` "-" keeps the thread\'s run; "" detaches it).'
                ),
            },
        )
    _refuse_unreadable_metadata(input.metadata)

    existing = await conversation_repo.fetch_thread(
        input.org,
        input.namespace,
        input.agent,
        input.thread_id,
    )
    if existing is None:
        return ConversationUpdateOutput(updated=False, thread_id=input.thread_id)

    now = naive_utc_now()
    merged_title = input.title if input.title is not None else existing.get("title", "")
    merged_metadata = (
        json.dumps(input.metadata) if input.metadata is not None else existing.get("metadata", "{}")
    )
    if input.run_id is None:
        merged_run_id = existing.get("run_id", SENTINEL) or SENTINEL
    else:
        merged_run_id = input.run_id or SENTINEL

    await conversation_repo.insert_thread(
        {
            "org": input.org,
            "namespace": input.namespace,
            "agent": input.agent,
            "thread_id": input.thread_id,
            "title": merged_title,
            "metadata": merged_metadata,
            "run_id": merged_run_id,
            "user_id": existing.get("user_id", "-") or "-",
            "created_at": existing.get("created_at") or now,
            "updated_at": now,
            "tombstoned_at": None,
        }
    )
    return ConversationUpdateOutput(
        updated=True,
        thread_id=input.thread_id,
        updated_at=now,
    )


# Not a setting: one person's unfinished session deletes; the intake fence reads 100 open
# sagas a page (`refusals.py`), so a person cannot fill it.
SESSION_SAGAS_PER_REQUESTER = 3

# The steps that delete a session's rows; the saga's census step deletes nothing.
_SESSION_STEPS = frozenset(name for name, _ in SESSION_STEPS)


async def handle_conversation_delete(
    input: ConversationDeleteInput,
) -> ConversationDeleteOutput:
    """Delete one session for good through a session erasure saga (`erase_session`): its
    recorded turns, thread row and embeddings and the turns kept for extraction, every
    agent's. An admin of the namespace may delete any session; anyone else only one every
    row of which they wrote (`delete_verdict`). A caller who wrote none of it is answered as
    for a missing session, never with a 403 that would confirm it exists.

    Under the session's cluster lease, a saga of the session still running is answered as it
    stands, and a requester with `SESSION_SAGAS_PER_REQUESTER` unfinished session deletes is
    refused with a retryable 503 until one ends. Until every replica knows the session scope,
    `erase_session` answers a retryable 503 (rolling upgrades)."""
    from fastapi import HTTPException

    from server.knowledge.store import conversations as conversation_repo

    org, namespace, session_id = input.org, input.namespace, input.session_id
    if input.confirm_thread_id != session_id:
        raise HTTPException(
            status_code=400,
            detail={
                "code": "CONFIRM_THREAD_ID_MISMATCH",
                "message": (
                    "`confirm_thread_id` must equal the session id (`thread_id`, or the id "
                    "inside `ref`). Mid-weight defense against destructive UI-dropdown "
                    "accidents."
                ),
            },
        )
    me = session_owner()
    await _authorize_session_delete(org, namespace, session_id, me)

    requester = me or "conversation.delete"
    async with conversation_repo.saved_message_write_lock(org, namespace, session_id):
        # One read inside the lease, so two deletes of a session on two replicas open one saga.
        open_sagas = await ledger_reads.open_session_sagas(
            org, namespace, session_id, requester=requester
        )
        for saga in open_sagas:
            if (saga["namespace"], saga["session_id"]) == (namespace, session_id):
                return ConversationDeleteOutput(
                    thread_id=session_id,
                    erasure_id=str(saga["erasure_id"]),
                    status="failed" if saga["state"] == "failed" else "in_progress",
                )
        held = sum(saga["requester"] == requester for saga in open_sagas)
        if held >= SESSION_SAGAS_PER_REQUESTER:
            raise OverloadedError(
                "your earlier session deletes have not finished; retry in a minute",
                retry_after_s=60,
            )
        out = await erasure_handlers.erase_session(org, namespace, session_id, requester=requester)
    rows = {step.step: step.rows_affected for step in out.steps if step.step in _SESSION_STEPS}
    return ConversationDeleteOutput(
        thread_id=session_id,
        erasure_id=out.erasure_id,
        status=out.status,
        # A failed saga carries a completed_at too: it ended, but deleted nothing for good.
        deleted_at=out.completed_at if out.status == "completed" else None,
        rows_affected=rows,
        total=sum(rows.values()),
    )


async def _authorize_session_delete(org: str, namespace: str, session_id: str, me: str) -> None:
    """Refuse the delete unless `delete_verdict` allows it: a 404 for a caller who wrote
    none of the session (or a session with no rows), a 403 that names no other writer for
    one who wrote part of it, which they already read."""
    writers, admin = await asyncio.gather(
        session_lexical.session_writers(org, [(namespace, session_id)]),
        authz.row_reach(org, namespace, Role.ADMIN),
    )
    mine = () if admin else await my_writer_list(org, me)
    verdict = delete_verdict(writers.get((namespace, session_id), set()), mine, admin=bool(admin))
    if verdict == "allowed":
        return
    if admin is None:  # the admin check could not be read: the refusal is the server's
        note_answered_unverified()
    if verdict == "part":
        raise await authz.scope_refusal(
            f"part of session {session_id} was written by another writer or before Loom "
            f"recorded writers; an admin of {namespace} can delete it",
            Role.ADMIN,
            org,
            namespace,
        )
    raise NotFoundError(f"no session {session_id} of yours in {namespace}")


async def deletable_sessions(
    org: str, sessions: set[tuple[str, str]], mine: tuple[str, ...]
) -> set[tuple[str, str]]:
    """Those of `sessions` (namespace, session id) the caller may delete, by the rule
    `conversation.delete` applies (`delete_verdict`), with `mine` the caller's writer list:
    one statement for the writers of all of them and one admin check per namespace."""
    if not sessions:
        return set()
    namespaces = sorted({namespace for namespace, _ in sessions})
    writers, admin_flags = await asyncio.gather(
        session_lexical.session_writers(org, sorted(sessions)),
        asyncio.gather(*(authz.row_reach(org, ns, Role.ADMIN) for ns in namespaces)),
    )
    admin_of = {ns for ns, admin in zip(namespaces, admin_flags, strict=True) if admin}
    return {
        session
        for session in sessions
        if delete_verdict(writers.get(session, set()), mine, admin=session[0] in admin_of)
        == "allowed"
    }


async def handle_conversation_get(
    input: ConversationGetInput,
) -> ConversationGetOutput:
    """Fetch one thread's metadata + optional message slice, or the turns around a ref.

    The `msg_count` read is unconditional (cheap) so callers can decide
    whether to flip `include_messages` based on size.

    The reads run under `sequential_reads()`: a `get` that follows the caller's own
    `append` must see the turn, and the count and the slice must agree. Without it, on a
    multi-replica service the two statements can land on different replicas and report
    `msg_count=1` with zero messages until replication catches up (~4 s observed). One
    thread's rows are a point read, so the Keeper round-trip is cheap here.
    """
    from server.core.ch import sequential_reads

    if input.ref is not None:
        # The model checked the ref, so it parses.
        return await _read_around_ref(input, parse_ref(input.ref))
    if input.thread_id is None:  # the model refuses a call with neither
        raise ValidationError("pass ref or thread_id")
    with sequential_reads():
        return await _conversation_get_reads(input, input.thread_id)


async def _read_around_ref(input: ConversationGetInput, ref: SessionRef) -> ConversationGetOutput:
    """The live turns `input.window` either side of the ref's turn, numbered as search
    numbers them. The session is read in the first namespace that holds it, the addressed
    one and then the caller's others in fan-out order (where a search hit can come from),
    under the caller's reach in that namespace. A missing session, a turn outside the
    reach and a held-back turn answer alike, so a turn the caller may not read looks
    missing."""
    from server.core.ch import sequential_reads
    from server.knowledge.store import conversations as conversation_repo

    org, sid = input.org, ref.session_id
    missing = ConversationGetOutput(found=False, thread_id=sid)
    namespaces = (await namespaces_to_search(org, input.namespace, "all_mine")).read
    first, last = max(1, ref.turn - input.window), ref.turn + input.window
    # As on a thread read: a read right after the caller's own append sees the turn.
    with sequential_reads():
        held = first_holder(await session_lexical.session_source(org, namespaces, sid), namespaces)
        if held is None:
            return missing
        namespace, source = held
        reach = await session_reach(org, [namespace])
        readable = reach.by_ns[namespace]
        writers = None if readable.everyone else reach.mine
        thread: Mapping[str, Any] | None = None
        if source == "conversation":
            rows, thread = await asyncio.gather(
                session_lexical.conversation_window(
                    org, namespace, sid, first, last, writers=writers
                ),
                conversation_repo.fetch_thread(org, namespace, None, sid),
            )
        else:
            rows = await session_lexical.evidence_window(
                org, namespace, sid, first, last, writers=writers
            )
    # Turns can be long: the sensitivity check runs off the event loop.
    rows = await asyncio.to_thread(without_high, rows, lambda r: str(r["turn_text"]))
    if not any(int(r["n"]) == ref.turn for r in rows):
        return missing
    turns, may_delete = await asyncio.gather(
        _session_turns(org, sid, rows, reach.mine, own=readable.own, cut=input.max_chars),
        deletable_sessions(org, {(namespace, sid)}, reach.mine),
    )
    thread = thread or {}
    return ConversationGetOutput(
        found=True,
        thread_id=sid,
        namespace=namespace,
        source=source,
        title=thread.get("title", "") or "",
        created_at=thread.get("created_at"),
        updated_at=thread.get("updated_at"),
        msg_count=int(rows[0]["total"]),
        turns=turns,
        deletable=bool(may_delete),
    )


async def _session_turns(
    org: str,
    session_id: str,
    rows: list[dict[str, Any]],
    mine: tuple[str, ...],
    *,
    own: bool,
    cut: int,
) -> list[_SessionTurn]:
    """The window rows as the answer lists them: each with its ref, who wrote it as a
    search hit labels it, and its text cut to `cut` characters."""
    writers = [_turn_writer(r["writers"], mine) for r in rows]
    labels = await _writer_labels(org, set(writers), mine, own=own)
    return [
        _SessionTurn(
            ref=format_ref(session_id, int(r["n"])),
            said=r["said"],
            ts=r["ts"],
            by=labels[writer],
            content=str(r["turn_text"])[:cut],
            truncated=len(str(r["turn_text"])) > cut,
        )
        for r, writer in zip(rows, writers, strict=True)
    ]


async def _writer_labels(
    org: str, writers: set[str], mine: tuple[str, ...], *, own: bool
) -> dict[str, str]:
    """writer -> who wrote a turn, as a search hit labels it (`by_label`). Labelled once per
    distinct writer, so a long page reads the token registry once per other writer's token,
    not once per turn."""
    creators = await token_creators(org, writers.difference(mine))
    return {w: by_label(w, mine, own=own, creators=creators) for w in writers}


async def _thread_entries(
    org: str, namespace: str, rows: list[MessageRow], reach: Reach
) -> list[_ConversationEntry]:
    """A thread read's rows as `conversation.get` and `conversation.list` answer them, each
    with who wrote it, labelled as a search hit and a ref read label it."""
    own = reach.by_ns[namespace].own
    labels = await _writer_labels(org, {r.writer for r in rows}, reach.mine, own=own)
    return [
        _ConversationEntry(
            msg_id=r.msg_id,
            agent=r.agent,
            by=labels[r.writer],
            role=r.role,
            content=r.content,
            reasoning=r.reasoning,
            user_id=r.user_id,
            run_id=r.run_id,
            metadata=metadata_object(r.metadata),
            tokens=r.tokens,
            ts=r.ts,
        )
        for r in rows
    ]


def _turn_writer(writers: list[str], mine: tuple[str, ...]) -> str:
    """The writer a turn is labelled with when several logged it: the caller when they are
    one of them, else the first by name."""
    return next((w for w in writers if w in mine), min(writers, default=""))


def _thread_reader(agent: str) -> str | None:
    """The agent filter for one thread's reads: "*" or "-" reads every agent's turns
    (a caller that has only the thread id: a search hit, a memory's source), as
    conversation.search reads them."""
    return None if agent in ("*", SENTINEL) else agent


async def _conversation_get_reads(
    input: ConversationGetInput, thread_id: str
) -> ConversationGetOutput:
    from server.knowledge.store import conversations as conversation_repo

    agent = _thread_reader(input.agent)
    reach = await session_reach(input.org, [input.namespace])
    thread = await conversation_repo.fetch_thread(
        input.org,
        input.namespace,
        agent,
        thread_id,
    )

    msg_count = await conversation_repo.count_thread_msgs(
        input.org,
        input.namespace,
        agent,
        thread_id,
        reach=reach,
    )

    # A thread exists if it carries a metadata row (conversation.create) OR
    # any messages. The thread LIST is derived from messages alone
    # (handle_conversation_threads), so an append-only thread — built without
    # a prior conversation.create — is real and must be openable. The
    # metadata row is enrichment (title/run_id); absent, those default empty.
    # It records no writer, and the titler writes its title from the opening
    # turns, so where the caller reads only their own sessions a thread with
    # none of their turns is missing: its title may summarise another member's.
    if msg_count == 0 and (thread is None or not reach.by_ns[input.namespace].everyone):
        return ConversationGetOutput(found=False, thread_id=thread_id)
    thread_row: Mapping[str, Any] = thread if thread is not None else {}

    messages: list[_ConversationEntry] = []
    next_cursor: str | None = None
    writer = agent or ""
    if input.include_messages:
        # list_thread has no offset arg, so pull (offset + limit) and slice.
        # `order="desc"` counts the page from the newest turn, so offset 0
        # is the thread's tail and the messages come back newest first.
        # Oldest first, one row past the page says whether another follows.
        peek = 1 if input.order == "asc" else 0
        rows = await conversation_repo.list_thread(
            input.org,
            input.namespace,
            agent,
            thread_id,
            limit=input.offset + input.limit + peek,
            order=input.order,
            reach=reach,
        )
        page = rows[input.offset : input.offset + input.limit]
        if input.order == "asc" and page and len(rows) > input.offset + input.limit:
            next_cursor = _encode_cursor(page[-1].ts, page[-1].msg_id)
        if page and not writer:
            writer = max(page, key=lambda r: r.ts).agent
        messages = await _thread_entries(input.org, input.namespace, page, reach)

    return ConversationGetOutput(
        found=True,
        thread_id=thread_id,
        title=thread_row.get("title", "") or "",
        metadata=metadata_object(thread_row.get("metadata")),
        run_id=thread_row.get("run_id", "-") or "-",
        user_id=thread_row.get("user_id", "-") or "-",
        # The owner (the thread row's agent), else the latest writer read.
        agent=thread_row.get("agent", "") or writer,
        created_at=thread_row.get("created_at"),
        updated_at=thread_row.get("updated_at"),
        msg_count=msg_count,
        messages=messages,
        next_cursor=next_cursor,
        deletable=bool(
            await deletable_sessions(input.org, {(input.namespace, thread_id)}, reach.mine)
        ),
    )


async def handle_conversation_list(
    input: ConversationListInput,
) -> ConversationListOutput:
    """Paginate one thread's history in chronological order."""
    from server.knowledge.store import conversations as conversation_repo

    after = _decode_cursor(input.cursor) if input.cursor else None
    reach = await session_reach(input.org, [input.namespace])
    rows = await conversation_repo.list_thread(
        input.org,
        input.namespace,
        _thread_reader(input.agent),
        input.thread_id,
        run_id=named(input.run_id),
        after=after,
        limit=input.limit + 1,  # +1 to detect "more"
        reach=reach,
    )

    truncated = len(rows) > input.limit
    page = rows[: input.limit]
    entries = await _thread_entries(input.org, input.namespace, page, reach)
    next_cursor = _encode_cursor(page[-1].ts, page[-1].msg_id) if page and truncated else None
    return ConversationListOutput(rows=entries, next_cursor=next_cursor)


def _conversation_read_scope() -> ReadFilters:
    """The request's read scope for conversation rows. They carry a user but no
    session, so a session-bounded token cannot be kept to its rows and is refused."""
    scope = request_scope()
    if scope.scope == "own_session":
        raise AuthInsufficientError(
            "conversation rows carry no session_id, so read_scope=own_session cannot "
            "bound them; call with an own_user or namespace-scoped token"
        )
    return scope


async def readable_threads(
    org: str, namespace: str, thread_ids: list[str], scope: ReadFilters
) -> set[str]:
    """Those of `thread_ids` whose conversation a caller of `scope` can open in the
    namespace: a thread with a live message in the caller's session reach, as
    `conversation.get` opens one. None under a scope bounded below the namespace. It
    answers a reader outside the conversation ops that names threads: a thread it leaves
    out reads as one that does not exist. A namespace directory that cannot be read raises
    `BackendUnavailableError`, as every reach read does."""
    from server.knowledge.store import conversations as conversation_repo

    if scope.narrowed:
        return set()
    reach = await session_reach(org, [namespace])
    found: set[str] = set()
    for part in ch_params.chunks(thread_ids):
        found |= await conversation_repo.live_threads(org, namespace, part, reach=reach)
    return found


async def readable_turns(
    org: str, namespace: str, turns: dict[str, set[str]], scope: ReadFilters, reach: Reach
) -> dict[str, set[str]]:
    """Of `turns` ({thread_id: msg_ids}), each thread a caller of `scope` can open in the
    namespace, as `conversation.get` opens one: a thread with a live message in the
    caller's session `reach` (`session_reach`, which the caller reads beside its own
    reads). Each maps to those of its msg_ids that are live and in reach. {} under a scope
    bounded below the namespace, and for no turns."""
    from server.knowledge.store import conversations as conversation_repo

    if scope.narrowed or not turns:
        return {}
    # Cut by (thread, turn), "" for a thread asked with no turn: one thread can carry
    # every turn, so a cut by thread alone may not fit.
    pairs = [(t, m) for t, ids in turns.items() for m in ids or ("",)]
    live: dict[str, set[str]] = {}
    for part in ch_params.chunks_multi(
        pairs, widths=lambda pair: [ch_params.rendered_width(v) for v in pair]
    ):
        found = await conversation_repo.live_turns(
            org,
            namespace,
            list(dict.fromkeys(t for t, _ in part)),
            list(dict.fromkeys(m for _, m in part if m)),
            reach=reach,
        )
        for thread, msgs in found.items():
            live.setdefault(thread, set()).update(msgs & turns[thread])
    return live


async def handle_conversation_search(
    input: ConversationSearchInput, *, deletable: bool = True
) -> ConversationSearchOutput:
    """Past-session turns by words, phrase or meaning (`session_search`). The identity
    sentinel "-" the SDKs stamp on run_id and user_id filters nothing here. Each hit says
    whether the caller may delete its session (`deletable_sessions`), unless a caller that
    never shows it passes `deletable=False` and saves the reads."""
    scope = _conversation_read_scope()
    namespaces, skipped = await namespaces_to_search(
        input.org, input.namespace, input.namespace_scope
    )
    has_query = bool(input.query.strip())
    page = await session_search.search(
        SessionQuery(
            org=input.org,
            namespace=input.namespace,
            agent=input.agent,
            namespaces=namespaces,
            query=input.query,
            phrase=input.phrase,
            mode=input.search_mode,
            order=input.order or ("relevance" if has_query else "recent"),
            since=input.since,
            until=input.until,
            mine=input.mine,
            thread_id=input.thread_id or None,
            role=input.role or None,
            run_id=named(input.run_id),
            user_id=named(input.user_id),
            top_k=input.top_k,
            lexical_weight=input.lexical_weight,
            scope=scope,
            repo=input.repo,
        )
    )
    sessions = {(h.namespace, h.session_id) for h in page.hits}
    may_delete = await deletable_sessions(input.org, sessions, page.mine) if deletable else set()
    return ConversationSearchOutput(
        hits=[
            _wire_hit(h, home=input.namespace, deletable=(h.namespace, h.session_id) in may_delete)
            for h in page.hits
        ],
        namespaces_skipped=skipped,
        lexical_truncated=page.lexical_truncated,
        empty_note=page.empty_note,
    )


def _wire_hit(hit: SessionHit, *, home: str, deletable: bool) -> _ConversationHit:
    return _ConversationHit(
        ref=hit.ref,
        thread_id=hit.session_id,
        msg_id=hit.msg_id,
        said=hit.said,
        ts=hit.ts,
        title=hit.title,
        by=hit.by,
        content_excerpt=hit.excerpt,
        namespace="" if hit.namespace == home else hit.namespace,
        source=hit.source,
        match=hit.match,
        deletable=deletable,
    )


async def handle_conversation_search_saved_messages(
    input: ConversationSearchSavedMessagesInput,
) -> ConversationSearchSavedMessagesOutput:
    """Search only the messages this user saved through save_message, in one namespace:
    session search over the saved turns, its `user_id` kept exact (it is the owner)."""
    page = await session_search.search(
        SessionQuery(
            org=input.org,
            namespace=input.namespace,
            agent=input.agent,
            namespaces=[input.namespace],
            query=input.query,
            phrase=None,
            mode=input.search_mode,
            order="relevance",
            since=None,
            until=None,
            mine=False,
            thread_id=input.conversation_id,
            role=input.role,
            run_id=None,
            user_id=input.user_id,
            top_k=input.top_k,
            lexical_weight=input.lexical_weight,
            scope=_conversation_read_scope(),
            sources=("conversation",),
            saved_only=True,
        )
    )
    return ConversationSearchSavedMessagesOutput(
        hits=[
            _SavedMessageHit(
                conversation_id=h.session_id,
                message_id=h.msg_id,
                role=h.said,
                content_excerpt=h.excerpt,
                ts=h.ts,
            )
            for h in page.hits
        ]
    )


async def handle_conversation_list_saved_messages(
    input: ConversationListSavedMessagesInput,
) -> ConversationListSavedMessagesOutput:
    """List one user's saved messages, newest first, a page at a time."""
    from server.knowledge.store import conversations as conversation_repo
    from server.settings import settings

    # Read once, so the length read from ClickHouse and the cut agree.
    size = settings.conversation_search_excerpt_chars
    scope = _conversation_read_scope()
    before: tuple[datetime, str, str] | None = None
    if input.cursor:
        ts, ids = _decode_cursor(input.cursor)
        thread_id, _, msg_id = ids.partition("\x1f")
        before = (ts, thread_id, msg_id)
    with traced("ch.query.conversation_list_saved"):
        rows = await conversation_repo.list_saved_messages(
            input.org,
            input.namespace,
            input.agent,
            scope=scope,
            user_id=input.user_id,
            # The excerpt the listing shows and a margin past it: a key crossing the
            # cut reads as high in what is checked.
            listed=size + LISTED_MARGIN_CHARS,
            conversation_id=input.conversation_id,
            before=before,
            limit=input.limit + 1,  # +1 to detect "more"
        )
    page = rows[: input.limit]
    # Listed without the text when it reads as high, as memory.list lists a
    # 'high' row. Checking every text is CPU work; it runs off the event loop.
    listed = await asyncio.to_thread(lambda: [listed_text(r["content"]) for r in page])
    hits = [
        _SavedMessageHit(
            conversation_id=r["thread_id"],
            message_id=r["msg_id"],
            role=r["role"],
            content_excerpt=_excerpt(text, size),
            ts=r["saved_at"],
        )
        for r, text in zip(page, listed, strict=True)
        if r["role"] in ("user", "assistant")
    ]
    next_cursor = None
    if len(rows) > input.limit and page:
        last = page[-1]
        next_cursor = _encode_cursor(last["saved_at"], f"{last['thread_id']}\x1f{last['msg_id']}")
    project_rows(
        hits, _SavedMessageHit, input.fields, always=frozenset({"conversation_id", "message_id"})
    )
    return ConversationListSavedMessagesOutput(rows=hits, next_cursor=next_cursor)


async def handle_conversation_saved_status(
    input: ConversationSavedStatusInput,
) -> ConversationSavedStatusOutput:
    """Report which of one conversation's messages this user has saved."""
    from server.knowledge.store import conversations as conversation_repo

    scope = _conversation_read_scope()
    with traced("ch.query.conversation_saved_status", asked=len(input.message_ids)):
        saved = await conversation_repo.saved_message_ids(
            input.org,
            input.namespace,
            input.agent,
            input.conversation_id,
            input.message_ids,
            scope=scope,
            user_id=input.user_id,
        )
    return ConversationSavedStatusOutput(
        saved=[m for m in dict.fromkeys(input.message_ids) if m in saved]
    )


def _excerpt(content: str, size: int) -> str:
    return content[:size] + "…" if len(content) > size else content


async def handle_conversation_threads(input: ConversationThreadsInput) -> ConversationThreadsOutput:
    """Recent thread list grouped over loom.conversations.

    Group by thread_id, aggregate message count + first/last seen,
    project the most recent message's role + content excerpt so the
    Conversations page has something to click without typing a query.
    """
    from server.knowledge.store import conversations as conversation_repo

    rows = await conversation_repo.recent_threads(
        input.org,
        input.namespace,
        window_days=int(input.window_days),
        limit=input.limit,
        offset=input.offset,
        agent=_thread_reader(input.agent) if input.agent else None,
        count_turns=not input.fields or "msg_count" in input.fields,
        last_turn=not input.fields
        or bool({"agent", "last_role", "last_content_excerpt"} & set(input.fields)),
        reach=await session_reach(input.org, [input.namespace]),
    )
    # Titles live on the conversation_threads metadata table (set by
    # conversation.create), read for the listed threads only.
    titles = await conversation_repo.thread_titles(
        input.org, input.namespace, [str(r["thread_id"]) for r in rows]
    )
    # Listed across the namespace: a last turn or a title that reads as high is
    # listed without its text, as memory.list lists a 'high' row. The excerpt and
    # LISTED_MARGIN_CHARS characters past it are checked, so a key that crosses the
    # excerpt's cut is caught too. Checking every text is CPU work; it runs off the
    # event loop.
    listed = await asyncio.to_thread(
        lambda: [
            (listed_text(str(r["last_content"])), listed_text(titles.get(str(r["thread_id"]), "")))
            for r in rows
        ]
    )
    threads = [
        ConversationThreadSummary(
            thread_id=str(r["thread_id"]),
            agent=str(r["last_agent"]),
            msg_count=int(r["msg_count"]),
            first_seen=r["first_seen"],
            last_seen=r["last_seen"],
            last_role=str(r["last_role"]),
            last_content_excerpt=last_content[:THREAD_EXCERPT_CHARS],
            title=title,
        )
        for r, (last_content, title) in zip(rows, listed, strict=True)
    ]
    project_rows(threads, ConversationThreadSummary, input.fields, always=frozenset({"thread_id"}))
    return ConversationThreadsOutput(threads=threads)


# The summarizer's prompt budget, in characters of `role: content` lines.
_COMPACT_TRANSCRIPT_CHARS = 16000
# What folded earlier summaries may add to it, all of them together: a summary is at
# most 600 tokens, and normally only the one the last run wrote is in the window.
_FOLDED_SUMMARY_CHARS = 4000


def _fitting_prefix(lines: list[str], cap: int) -> int:
    """How many leading lines fit in `cap` characters joined by newlines;
    at least one, so a single oversized message is still compacted (clipped)."""
    used = 0
    for i, line in enumerate(lines):
        used += len(line) + (1 if i else 0)
        if used > cap:
            return max(1, i)
    return len(lines)


def _compaction_window(
    lines: list[str], is_summary: list[bool], stale: list[bool]
) -> tuple[list[int], str]:
    """`(replaced, transcript)`: the indices of the leading candidate lines the summary
    replaces, and the prompt transcript. `stale` marks summaries to replace unread;
    `_window_of` keeps that true only while every source is replaced."""
    # Leading summaries fold in free while each fits what is left of the allowance
    # whole. One that does not stays live and out of the prompt (tombstoning it would
    # drop text the summarizer never read), and the window still reaches the first
    # new turn. A stale summary is replaced unread: its sources, replaced too, say all
    # it says.
    k, allowance, read, dropped = 0, _FOLDED_SUMMARY_CHARS, [], []
    while k < len(lines) and is_summary[k]:
        if stale[k]:
            dropped.append(k)
        elif len(lines[k]) <= allowance:
            allowance -= len(lines[k])
            read.append(k)
        k += 1
    fit = k + _fitting_prefix(lines[k:], _COMPACT_TRANSCRIPT_CHARS)
    turns = "\n".join(lines[k:fit])[:_COMPACT_TRANSCRIPT_CHARS]
    transcript = "\n".join(part for part in (*(lines[i] for i in read), turns) if part)
    return sorted([*read, *dropped, *range(k, fit)]), transcript


def _window_of(candidates: list[dict[str, Any]], is_summary: list[bool]) -> tuple[list[int], str]:
    """`_compaction_window` over the candidate rows. A summary is stale when a failed run
    could have left it: its sources are all among the candidates (so all live), and its
    `ts` is the earliest of theirs. It stays stale only while this window replaces every
    source; otherwise it is read like any other summary, so no source loses its cover."""
    lines = [f"{r['role']}: {r['content']}" for r in candidates]
    sources = [set(_compacted_from(r)) for r in candidates]
    ts_of = {str(r["msg_id"]): r["ts"] for r in candidates}
    stale = [
        bool(s) and s <= ts_of.keys() and r["ts"] == min(ts_of[i] for i in s)
        for r, s in zip(candidates, sources, strict=True)
    ]
    while True:
        replaced, transcript = _compaction_window(lines, is_summary, stale)
        covered = {str(candidates[i]["msg_id"]) for i in replaced}
        uncovered = [i for i in replaced if stale[i] and not sources[i] <= covered]
        if not uncovered:
            return replaced, transcript
        for i in uncovered:
            stale[i] = False


def _compacted_from(row: Mapping[str, Any]) -> list[str]:
    """The msg_ids a compaction summary replaced, from its metadata.compacted_from
    list; empty for any other turn. A summary is a system turn with a non-empty list,
    the same test `_PEER_COPIES` applies in SQL."""
    if row.get("role") != "system":
        return []
    ids = metadata_object(row.get("metadata")).get("compacted_from")
    return [str(i) for i in ids] if isinstance(ids, list) else []


def _compaction_candidates(
    turns: list[dict[str, Any]], min_to_compact: int
) -> tuple[list[dict[str, Any]], list[bool]]:
    """The turns before `keep_recent` that compaction may summarize, oldest first, and
    for each whether it is an earlier summary.

    A saved turn is the user's explicit choice to keep that message findable: it stays
    verbatim, never folded into a summary and tombstoned. A turn that reads as high
    is never sent to the summarizer: it stays live, out of the window, and out of search
    (it has no embedding row). The sensitivity check stops once the window is
    full and `min_to_compact` new turns are kept: later turns never reach the
    summarizer. Summaries before the first new turn are not counted toward the window;
    every turn from the first new one on is."""
    candidates = []
    is_summary = []
    kept_chars = 0
    new_turns = 0
    counting = False
    for r in turns:
        window_full = kept_chars > _COMPACT_TRANSCRIPT_CHARS
        if window_full and new_turns >= min_to_compact:
            break
        if r.get("is_saved") or reads_high(str(r["content"])):
            continue
        summary = bool(_compacted_from(r))
        candidates.append(r)
        is_summary.append(summary)
        if not summary:
            new_turns += 1
        counting = counting or not summary
        if counting:
            kept_chars += len(f"{r['role']}: {r['content']}") + 1
    return candidates, is_summary


@staged("compact")
async def handle_conversation_compact(input: ConversationCompactInput) -> ConversationCompactOutput:
    """LLM-summarize the oldest turns before the last `keep_recent` that fit the prompt
    (`_compaction_window`), write the summary as one embedded system message, then
    tombstone the originals and their embeddings.

    The summary row's metadata.compacted_from = [msg_ids] marks it as a summary: a
    later run folds it into its window, and a window of nothing but summaries is
    already compacted. A summary that cannot be embedded compacts nothing
    (`reason="embed-failed"`). A turn that reads as high is left out of the
    window and stays live; a summary that reads as high anyway compacts nothing
    (`reason="summary-high-sensitivity"`).
    """
    import uuid as _uuid

    from server.knowledge.store import conversations as conversation_repo
    from server.llm.client import get_llm_client
    from server.memory.app import extraction_policy
    from server.memory.domain.extraction_policy import with_policy

    rows = await conversation_repo.live_messages(
        input.org, input.namespace, input.agent, input.thread_id
    )
    # A run that failed after tombstoning its turns leaves their embeddings to a retry,
    # whose window no longer holds those turns: the turns this agent's live summaries
    # name that are not live for it get an embeddings pass first. This pass leaves a
    # replaced turn that is still live alone (a run failed at or before the messages
    # mutation; the resent window replaces it), and a row a peer still holds survives.
    live_ids = {str(r["msg_id"]) for r in rows}
    replaced_earlier = sorted({mid for r in rows for mid in _compacted_from(r)} - live_ids)
    if replaced_earlier:
        async with conversation_repo.saved_message_write_lock(
            input.org, input.namespace, input.thread_id
        ):
            await conversation_repo.tombstone_embeddings(
                input.org,
                input.namespace,
                input.agent,
                input.thread_id,
                msg_ids=replaced_earlier,
                when=naive_utc_now(),
            )

    if len(rows) <= input.keep_recent:
        return ConversationCompactOutput(
            compacted=False,
            messages_summarized=0,
            reason="nothing-to-compact",
        )

    # The sensitivity check reads each candidate turn whole, so it runs off the event loop.
    candidates, is_summary = await asyncio.to_thread(
        _compaction_candidates, rows[: -input.keep_recent], input.min_to_compact
    )
    if not candidates:
        return ConversationCompactOutput(
            compacted=False,
            messages_summarized=0,
            reason="nothing-to-compact",
        )
    # A re-run: an earlier summary sits where the turns it replaced began, so it is
    # the oldest live row and falls among the candidates. A window of nothing but
    # earlier summaries has no new turn to compact.
    if all(is_summary):
        return ConversationCompactOutput(
            compacted=False,
            messages_summarized=0,
            reason="already-compacted",
        )
    # An earlier summary in the window is not a new turn: it counts toward neither
    # min_to_compact nor messages_summarized.
    if is_summary.count(False) < input.min_to_compact:
        return ConversationCompactOutput(
            compacted=False,
            messages_summarized=0,
            reason="below-min-to-compact",
        )

    replaced, transcript = _window_of(candidates, is_summary)
    candidates = [candidates[i] for i in replaced]
    candidate_ids = {str(r["msg_id"]) for r in candidates}

    llm = get_llm_client()
    # The summary replaces the turns it covers in search, so it follows the
    # operator's extraction policy as extraction does.
    system_prompt = with_policy(
        "You are a conversation-history summarizer. Produce a tight "
        "third-person summary of the conversation below, preserving: "
        "named entities, decisions made, open questions, and any "
        "promises or commitments. Drop pleasantries and filler. "
        "Target 200-400 words. No markdown headers. No bullet lists.",
        await extraction_policy.effective(input.org, input.namespace),
    )
    result = await llm.complete(
        system=system_prompt,
        user=f"Conversation excerpt:\n\n{transcript}",
        max_tokens=llm_max_tokens("conversation_compact"),
    )
    summary_text = (result.text or "").strip()
    if not summary_text:
        return ConversationCompactOutput(
            compacted=False,
            messages_summarized=0,
            reason="summarizer-empty",
            tokens_in=result.tokens_in,
            tokens_out=result.tokens_out,
        )

    # A summary that reads as high is never embedded, so it is refused before
    # anything is written. The window does not change while its turns stay live, so a
    # retry resends the same transcript and most likely gets the same refusal.
    if reads_high(summary_text):
        return ConversationCompactOutput(
            compacted=False,
            messages_summarized=0,
            reason="summary-high-sensitivity",
            tokens_in=result.tokens_in,
            tokens_out=result.tokens_out,
        )
    summary_msg_id = f"compact-{_uuid.uuid4().hex[:12]}"
    # The summary is what search finds once the turns it replaces are tombstoned, so
    # it is embedded before the summary or any turn's tombstone is written; without a
    # vector there is no summary and no turn is tombstoned.
    embedded = await _embed_turn(
        summary_text,
        org=input.org,
        namespace=input.namespace,
        thread_id=input.thread_id,
        msg_id=summary_msg_id,
    )
    if embedded.error:
        return ConversationCompactOutput(
            compacted=False,
            messages_summarized=0,
            reason="embed-failed",
            tokens_in=result.tokens_in,
            tokens_out=result.tokens_out,
        )
    # The summary restates these messages, so it carries their user_id:
    # erasure-by-user tombstones on user_id alone, and a '-' summary would
    # outlive the erased user's messages. A mixed-user window takes the most
    # frequent user; run_id is kept only when the window is one run.
    from collections import Counter

    users = Counter(str(r.get("user_id") or "-") for r in candidates)
    del users["-"]
    summary_user_id = users.most_common(1)[0][0] if users else "-"
    runs = {str(r.get("run_id") or "-") for r in candidates}
    summary_run_id = runs.pop() if len(runs) == 1 else "-"
    # The summary belongs to the window's one writer; a window of several writers'
    # turns, or of turns written before writers were recorded, is nobody's ('').
    writers = {str(r.get("writer") or "") for r in candidates}
    summary_writer = writers.pop() if len(writers) == 1 else ""
    now = naive_utc_now()
    # Place the summary where the originals were so reads see it in order.
    earliest_ts = candidates[0]["ts"]

    summary = conversation_repo.MessageInsert(
        org=input.org,
        namespace=input.namespace,
        agent=input.agent,
        thread_id=input.thread_id,
        msg_id=summary_msg_id,
        role="system",
        content=summary_text,
        user_id=summary_user_id,
        run_id=summary_run_id,
        metadata=json.dumps(
            {
                "compacted_from": sorted(candidate_ids),
                "compacted_at": now.isoformat(),
                "llm_provider": llm.provider,
                "llm_model": llm.model,
            }
        ),
        tokens=result.tokens_out,
        ts=earliest_ts,
        writer=summary_writer,
    )
    await conversation_repo.append(summary)
    await _store_embedding(summary, embedded)
    async with conversation_repo.saved_message_write_lock(
        input.org, input.namespace, input.thread_id
    ):
        await conversation_repo.tombstone_messages(
            input.org,
            input.namespace,
            input.agent,
            input.thread_id,
            sorted(candidate_ids),
            when=now,
        )

    return ConversationCompactOutput(
        compacted=True,
        messages_summarized=sum(not is_summary[i] for i in replaced),
        summary_msg_id=summary_msg_id,
        tokens_in=result.tokens_in,
        tokens_out=result.tokens_out,
    )
