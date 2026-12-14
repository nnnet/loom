"""memory.set and memory.update / update_by_id: the Expand and Revise write
path. Its helpers are imported and patched here, where they live."""

from __future__ import annotations

import json
import logging
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import HTTPException

from server.code.app.member_writes import assert_own_row
from server.core import org_quota, pg
from server.core.ch import get_client
from server.core.datetimes import naive_utc_now
from server.core.errors import ChecksRequiredError, ValidationError
from server.core.hashing import served_content_sha256
from server.core.hashing import sha256_value as _content_sha256
from server.core.nesting import MAX_NESTING, nests_past
from server.core.vectors import codes_state
from server.embedding import get_embedder
from server.identity.app.request_scope import request_scope
from server.llm import customer
from server.memory.api.models_crud import (
    MemorySetInput,
    MemorySetOutput,
)
from server.memory.app import blacklist_guard, held_writes, pg_admission, scan_ceiling
from server.memory.app import provenance as app_provenance
from server.memory.app.reused_vectors import ReusedVectors
from server.memory.app.set_commit import (
    VerdictStale,
    _set_after_write,
    _set_conflict_verdict,
    _set_dry_run_answer,
    _set_dual_write,
    _set_embed,
    _set_merge,
    _set_plain_insert,
    _SetWrite,
    count_attribute_tags,
    count_write,
    finished,
    set_peers,
    settled,
)
from server.memory.domain import lock as _lock
from server.memory.domain import review_policy
from server.memory.domain.entity_sentinels import PARSE_FAILED_SENTINEL
from server.memory.domain.expire_reasons import carried_reason
from server.memory.domain.files import files_for_set
from server.memory.domain.graph_quality import canonical_entities
from server.memory.domain.procedural_contract import retype_for as _procedural_retype
from server.memory.domain.resolved_head import stale_hash_refusal
from server.memory.domain.value_shape import value_shape_advisories
from server.memory.store import key_write_lock, pg_memory, pg_publish, review_gate
from server.memory.store.lifecycle import finish_followups
from server.memory.store.pg_memory import (
    AdmissionDeadlineError,
    ContendedBeforeCommitError,
    HeadMoved,
)
from server.memory.store.rows import next_version, version_over
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)


# Leaf module (no internal imports) shared with memory.app.retrieval to
# avoid a circular import.
from server.memory.domain.memory_types import (  # noqa: E402
    is_definition,
    is_embedded,
    is_searchable_type,
)

# Terminal failure shapes of `memory.set`, keyed by the `code` in the HTTPException detail.
# Mapped once at the handler boundary rather than counted at each raise site, so no refusal
# branch goes uncounted (a namespace whose writes are all refused must not look identical to
# one receiving no traffic). A new refusal branch is picked up here for free; only an
# unmapped code needs a line added.
_WRITE_OUTCOME_BY_ERROR_CODE: dict[str, str] = {
    "PINNED_CONFLICT": "rejected",
    "BLACKLISTED": "blacklisted",
    "CHAR_LIMIT_EXCEEDED": "too_large",
    "PRECONDITION_FAILED": "precondition_failed",
}


# Anything not in that map is not a refusal — see handle_memory_set.
_WRITE_OUTCOME_UNMAPPED = "error"


def served_sha256(row: Any) -> str:
    """The hash `if_match_sha256` is checked against: the one memory.get serves for the row."""
    return "" if row is None else served_content_sha256(row.value)


def _guard_existing_row(
    existing: Any, input: MemorySetInput, retyped_from: str
) -> tuple[bool, MemorySetOutput | None]:
    """What the live row under this key permits a memory.set to do.

    Returns ``(restated, refusal)``. A byte-identical value is a restatement: it passes every
    guard, and a restatement of a pinned row keeps the pin. A changed value meets the lock
    first, then the pin: a pinned row is never evicted by a write that does not itself pin —
    409 PINNED_CONFLICT, the same refusal a close write against a pinned peer gets, applied
    also to the same key the peer search excludes. memory.update (keeps the pin) and
    memory.set with pinned=true (re-pins) are the explicit ways to change a pinned value.
    A dry run answers the refusal as a verdict instead of raising.
    """
    assert_own_row(existing, op="memory.set")  # a code-namespace member's own rows
    if existing is None:
        return False, None
    existing_sha = getattr(existing, "content_sha256", "") or served_sha256(existing)
    restated = _content_sha256(input.value) == existing_sha
    if not restated:
        _lock.assert_unlocked(existing, "value", op="memory.set")
    if input.clear_expiry or input.ttl_seconds is not None:
        _lock.assert_unlocked(existing, "expire", op="memory.set")
    if not getattr(existing, "pinned", False) or input.pinned:
        return restated, None
    if restated:
        input.pinned = True
        return restated, None
    blocker = str(getattr(existing, "memory_id", "") or "")
    if input.dry_run:
        return restated, _pinned_dry_run_output(input, blocker, retyped_from)
    raise HTTPException(
        status_code=409,
        detail={
            "code": "PINNED_CONFLICT",
            "message": (
                f"memory.set: {input.memory_key!r} is pinned; a write that does not "
                "pin never replaces it. Change it with memory.update (keeps the pin) "
                "or memory.set with pinned=true (re-pins), or store the new fact under its own key."
            ),
            "pinned_blocker_id": blocker,
            "peer_ids": [blocker],
            "memory_key": input.memory_key,
        },
    )


def _pinned_dry_run_output(
    input: MemorySetInput, blocker: str, retyped_from: str
) -> MemorySetOutput:
    return MemorySetOutput(
        retyped_from=retyped_from,
        version=0,
        pinned=False,
        memory_id=blocker,
        content_sha256=_content_sha256(input.value),
        namespace=input.namespace,
        memory_key=input.memory_key,
        conflict_verdict="rejected",
        next=(
            f"verdict=rejected: {input.memory_key!r} is pinned; change it with "
            "memory.update or memory.set with pinned=true."
        ),
        noop=True,
        dry_run=True,
    )


def _failure_outcome(error: Exception) -> str:
    """The write outcome a failure counts as: its mapped code's, else `rejected` for a 4xx
    and `error` for anything else."""
    if not isinstance(error, HTTPException):
        return _WRITE_OUTCOME_UNMAPPED
    code = error.detail.get("code", "") if isinstance(error.detail, dict) else ""
    status = error.status_code
    outcome = _WRITE_OUTCOME_BY_ERROR_CODE.get(str(code))
    if outcome is None:
        outcome = "rejected" if 400 <= status < 500 else _WRITE_OUTCOME_UNMAPPED
    return outcome


async def handle_memory_set_op(input: MemorySetInput) -> MemorySetOutput:
    """The `memory.set` op: memory.set, holding a write that can be held
    (`held_writes`) and did not commit."""
    with pg_publish.watching():
        return await handle_memory_set(input, holds=True)


async def handle_memory_set(
    input: MemorySetInput,
    *,
    op: str = "memory.set",
    retry_what: str = "the write",
    holds: bool = False,
) -> MemorySetOutput:
    """Count the write outcome for every terminal shape, then delegate; a write that stored
    a row flags its namespace's scan ceiling (`scan_ceiling.flag_write`).

    Successful shapes are counted inside `_handle_memory_set` where the conflict
    verdict is known. Failures are counted here so a branch added later cannot
    silently stop being counted: mapped codes get their specific outcome, an
    unmapped 4xx and a required suite's refusal are a `rejected` refusal, and
    anything else — including the non-HTTPException failures a ClickHouse outage
    actually raises — is `error`. With `holds`, a write `held_writes` can hold is held
    instead of failing, and counted `held`.
    """
    try:
        out = await _handle_memory_set(input, op=op, retry_what=retry_what)
    except held_writes.HOLDABLE as e:
        if not holds:
            count_write(_failure_outcome(e))
            raise
        try:
            held = await held_writes.hold_set(input, e)
        except Exception as hold_error:  # counted, then re-raised: a hold that failed
            count_write(_failure_outcome(hold_error))
            raise
        count_write("held")
        return held  # a held answer carries its own advisories and adds no row
    except HTTPException as e:
        count_write(_failure_outcome(e))
        raise
    except ChecksRequiredError as e:
        # A required suite's refusal is the namespace's rule, not a failure of the store.
        # The request carried the held value, so the hash of a `high` row is its own.
        count_write("rejected")
        e.mark_value_carried()
        raise
    except Exception:
        # Infrastructure failures do NOT arrive as HTTPException: server/core/ch.py raises driver
        # exceptions or a bare RuntimeError, and the repository and namespace_types modules
        # raise no HTTPException at all. Counted here so a ClickHouse outage shows as
        # `error`, then re-raised untouched — this is an accounting hook, not error handling.
        count_write(_WRITE_OUTCOME_UNMAPPED)
        raise
    # A base64, double-encoded or over-cap value is stored as given (a value is a value) and
    # the response says so once per shape, so the agent can fix its side.
    advisories = value_shape_advisories(input.value, input.memory_type)
    if advisories:
        out.advisories = [*out.advisories, *advisories]
    if not out.noop:  # a merge or a dry run stores nothing
        scan_ceiling.flag_write(input.org, input.namespace)
    return out


async def _set_resolve_type(input: MemorySetInput) -> tuple[MemorySetInput, str, str]:
    """Phase 1 of memory.set: settle the memory type the write is stored under.

    Returns the (possibly rebound) input, the type resolved after the classify
    hook but before the procedural retype — the retention default and the
    non-searchable warning key off it — and the type a retype moved away from
    ("" when none).
    """
    from server.observability.otel import traced

    # Optional classify hook overrides the caller-supplied type. Fail-open:
    # any failure falls back to input.memory_type. Rebind via model_copy so
    # every downstream reference sees the resolved type.
    if input.classify:
        try:
            from server.memory.app.classify import classify as _classify
            from server.memory.app.classify import get_namespace_classify_config
            from server.memory.app.namespace_types import list_type_configs

            # Spanned so the classify hook's share of the write path's cost is attributable.
            with traced("classify.config"):
                endpoint, prompt_template = await get_namespace_classify_config(
                    input.org,
                    input.namespace,
                )
            if endpoint:
                with traced("classify.type_configs"):
                    registered = await list_type_configs(input.org, input.namespace)
                valid_types = [r["memory_type"] for r in registered]
                # An outbound HTTP call to a namespace admin's endpoint, on the write path.
                with traced("classify.call", endpoint_configured=True):
                    classified = await _classify(
                        org=input.org,
                        namespace=input.namespace,
                        endpoint=endpoint,
                        prompt_template=prompt_template,
                        value=json.dumps(input.value),
                        valid_types=valid_types,
                    )
                if classified:
                    input = input.model_copy(update={"memory_type": classified})
        except customer.HOLDS:
            raise  # a refusal or an unread switch, not a classifier fault
        except Exception as e:  # noqa: BLE001 — classify failure keeps the caller-supplied type
            degradations.partial("classify", "caller_type_kept", e)
            log.warning("classify failed (non-fatal); using caller-supplied type: %s", e)
    resolved_memory_type = input.memory_type

    # The procedural type keeps its contract at every door: a procedural declaration on a
    # value that is not a procedure body is stored as semantic, tagged with where it came
    # from, and the response says so. The value is untouched.
    retyped_from = ""
    _retype = _procedural_retype(input.memory_type, input.value)
    if _retype is not None:
        retyped_from = input.memory_type
        input = input.model_copy(
            update={
                "memory_type": _retype.memory_type,
                "tags": [
                    *(input.tags or []),
                    *[t for t in _retype.tags if t not in (input.tags or [])],
                ],
            }
        )
        log.info(
            "memory.set retyped procedural→%s key=%r ns=%s: %s",
            _retype.memory_type,
            input.memory_key,
            input.namespace,
            _retype.reason,
        )

    # Server-side non-searchable-type guard. episodic/profile carry NO embedding and never
    # surface in memory.search — durable, recallable content written there (e.g. PR
    # summaries stored as episodic) is invisible to recall. MCP strips these from the type
    # enum, but the SDK/HTTP path can still send them, so the guard belongs HERE,
    # server-side. Warn loudly (greppable + a telemetry counter) rather than reject, since a
    # caller may deliberately store a non-searchable record.
    if not is_searchable_type(resolved_memory_type):
        log.warning(
            "memory.set wrote a NON-SEARCHABLE memory_type=%r (org=%s ns=%s "
            "key=%s): it gets no embedding and will NOT appear in "
            "memory.search. Use 'semantic' for recallable memories.",
            resolved_memory_type,
            input.org,
            input.namespace,
            input.memory_key,
        )
    return input, resolved_memory_type, retyped_from


async def _set_fetch_existing(input: MemorySetInput) -> tuple[Any, Any]:
    """Phase 2 of memory.set: the row under this key and the write-config prefetch.

    Returns (the scheduled write-config task, the key's head or None): its live head, or
    under Postgres its deleted head too.
    """
    # Fetch existing up front to preserve fields that survive an update
    # (created_at, expires_at). Single read, reused below. The namespace's
    # write config rides the same round trip.
    import server.memory.store as _mr
    from server.memory.app import conflicts as _cf
    from server.observability.otel import traced

    _cfg_task = _cf.start_write_config(
        input.org, input.namespace, input.memory_type, input.memory_key
    )
    with traced("ch.query.existing_memory"):
        head = await _mr.get_by_key(
            _mr.Identity(
                org=input.org,
                namespace=input.namespace,
                agent=input.agent,
                user_id=input.user_id,
                session_id=input.session_id,
            ),
            memory_key=input.memory_key,
            fresh=True,
            strong=True,  # the guard sees the latest version
            scope=request_scope(),
            # Under Postgres a deleted head comes in the same read: the write goes above it.
            include_tombstoned=pg.enabled(),
        )
    return _cfg_task, head


async def _set_expiry(
    input: MemorySetInput, existing: Any, _cfg_task: Any, resolved_memory_type: str
) -> datetime | None:
    """Phase 3 of memory.set: the expiry the new version row carries."""
    from server.memory.app import conflicts as _cf
    from server.observability.otel import traced

    expires_at = None
    if input.clear_expiry:
        # Explicit "never expire" — skip defaults so a tag retention can't
        # immediately re-stamp an expiry.
        expires_at = None
    elif input.ttl_seconds is not None:
        expires_at = datetime.now(UTC) + timedelta(seconds=input.ttl_seconds)
    elif (
        existing is not None
        and existing.expires_at is not None
        and existing.expires_at > naive_utc_now()
    ):
        # Preserve a LIVE expiry — edits to other fields must not silently
        # change the user's expiry choice. A past expiry is not preserved:
        # re-setting an expired key is a fresh write, not a revival of a
        # row the reads already hide.
        expires_at = existing.expires_at
    elif _lock.refuses(existing, "expire"):
        # A read_only lock refuses an expiry change, so the type's retention is not applied.
        expires_at = None
    else:
        # New row (or had no expiry) — apply per-type retention default
        # if declared. NULL → table-level TTL.
        with traced("ch.query.type_config"):
            type_cfg = await _cf.type_config_for(_cfg_task, input, resolved_memory_type)
        if type_cfg.retention_days > 0:
            expires_at = datetime.now(UTC) + timedelta(days=type_cfg.retention_days)
    return expires_at


def nested_value_refusal() -> HTTPException:
    """The 422 of a write whose value nests past `MAX_NESTING`, and of one that would keep
    the string a read served in place of such a value (`rows.serves_unread_text`). An
    HTTPException because `handle_memory_set` counts any other exception as a failure of
    the store."""
    return HTTPException(
        status_code=422,
        detail=ValidationError(
            f"the value to store nests arrays and objects more than {MAX_NESTING} deep"
        ).to_detail(),
    )


async def _set_prepare_value(w: _SetWrite) -> None:
    """Phase 4 of memory.set: serialize the value and gate it before any write.

    Sets serialized_value, new_sha, the reinforcement fields, the sensitivity
    tier, the sensitive retention (expires_at, on_expire) and the label tags
    on `w.input`. Raises 422 VALIDATION_FAILED for a value nested past `MAX_NESTING`,
    CHAR_LIMIT_EXCEEDED / BLACKLISTED.
    """
    from server.observability.otel import traced

    input, existing, expires_at, restated = w.input, w.existing, w.expires_at, w.restated

    # Every `memory.set` passes here, one a handler builds around an argument too, so none
    # stores a value nested past what a restore accepts.
    if nests_past(input.value, MAX_NESTING):
        raise nested_value_refusal()
    serialized_value = json.dumps(input.value)
    new_sha = _content_sha256(input.value)

    # The set path honors the caller's key (no cross-key consolidation), so a new or changed
    # value starts at 1. A byte-identical restatement of the live value is the frequency
    # signal: the version row carries base + 1, and the usage fold propagates the base to the
    # embeddings row's search-side boost.
    reinforcement_count_for_insert = (
        int(getattr(existing, "reinforcement_count", 1) or 1) + 1 if restated else 1
    )
    last_reinforced_at_for_insert = naive_utc_now()
    # When the fact was last said, for the maintenance age rule: a restatement is a fresh
    # mention; a new value keeps the caller's/extractor's date (NULL here — the bulk path
    # sets it).
    mentioned_at_for_insert = last_reinforced_at_for_insert if restated else None

    # Server-enforced char cap, measured against the canonical JSON form
    # (what we store). NULL = no cap.
    if input.char_limit is not None and len(serialized_value) > input.char_limit:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "CHAR_LIMIT_EXCEEDED",
                "message": (
                    f"value length {len(serialized_value)} exceeds char_limit {input.char_limit}"
                ),
                "value_length": len(serialized_value),
                "char_limit": input.char_limit,
            },
        )

    # Blacklist enforcement ("Refuse") — raises 422 BLACKLISTED before any
    # write if `value` matches a global/org/namespace pattern.
    from server.memory.app.blacklist_guard import enforce_on_insert

    with traced("blacklist.enforce"):
        await enforce_on_insert(
            org=input.org,
            namespace=input.namespace,
            value=serialized_value,
            policy=w.policy if pg.enabled() else None,
        )

    # Sensitivity tier: the caller's level, else detected from the value. 'high' rows take
    # the non-embedded path below.
    from server.memory.app.sensitivity_level import decoded_text, resolve_level

    # Detected on the decoded value: in the stored JSON a token after a newline loses its
    # word boundary.
    decoded_value = await decoded_text(serialized_value)
    effective_sensitivity = await resolve_level(getattr(input, "sensitivity", ""), decoded_value)
    # A sensitive row carries its retention window: the caller's or the type's expiry stays
    # when shorter; on_expire defaults to the sensitive post-action when the caller set none.
    from server.memory.domain.sensitive_retention import sensitive_retention

    expires_at, _sens_on_expire, _sens_windowed = sensitive_retention(
        sensitivity=effective_sensitivity,
        expires_at=expires_at,
        on_expire=input.on_expire
        or ((getattr(existing, "on_expire", "") or "") if existing is not None else ""),
        now=datetime.now(UTC),
        settings=settings,
    )
    # A new expiry from the retention window is an expiry change: a read_only lock refuses
    # it as it refuses a ttl_seconds (423, refused_action 'expire'), as memory.bulk_set does.
    if expires_at != w.expires_at:
        _lock.assert_unlocked(existing, "expire", op="memory.set")
    # Protected-attribute label: a tag, never a refusal.
    from server.memory.domain.sensitivity import attribute_tags

    _attr_tags = attribute_tags(decoded_value, input.tags or [])
    if _attr_tags:
        input = input.model_copy(update={"tags": [*(input.tags or []), *_attr_tags]})
    # The sensitivity tier rides the tags too: the embeddings table has no sensitivity
    # column, and the ranking demotes labelled rows on questions that did not ask for a
    # contact detail.
    from server.memory.domain.sensitivity import sensitivity_tags

    _sens_tags = sensitivity_tags(effective_sensitivity, input.tags or [])
    if _sens_tags:
        input = input.model_copy(update={"tags": [*(input.tags or []), *_sens_tags]})
        count_attribute_tags(_attr_tags)
    w.input = input
    w.serialized_value = serialized_value
    w.new_sha = new_sha
    w.reinforcement_count = reinforcement_count_for_insert
    w.last_reinforced_at = last_reinforced_at_for_insert
    w.mentioned_at = mentioned_at_for_insert
    w.effective_sensitivity = effective_sensitivity
    w.expires_at = expires_at
    w.on_expire = _sens_on_expire


async def _set_check_if_match(w: _SetWrite) -> None:
    """Phase 5 of memory.set: the if_match_sha256 precondition (409 PRECONDITION_FAILED).

    Under Postgres a hash is checked against the strong head the guards checked, which the
    commit holds the write to (`commit_set_rows`); on ClickHouse it re-reads strongly under
    the key lock. Absence uses the head the guards checked, keeping an expired physical row
    for exact commit admission.
    """
    input, existing = w.input, w.existing
    if not input.if_match_sha256:
        return
    if input.if_match_sha256 == "absent":
        expires_at = getattr(existing, "expires_at", None)
        if existing is None or (expires_at is not None and expires_at <= naive_utc_now()):
            return
    elif not pg.enabled():
        import server.memory.store as memory_repo

        existing = await memory_repo.get_by_key(
            memory_repo.Identity(
                org=input.org,
                namespace=input.namespace,
                agent=input.agent,
                user_id=input.user_id,
                session_id=input.session_id,
            ),
            input.memory_key,
            fresh=True,
            # The precondition compares against the LATEST version; a lagging
            # replica returning the previous version would pass a stale hash
            # and let a read-modify-write land twice.
            strong=True,
            scope=request_scope(),
        )
    current_sha = served_sha256(existing)
    if current_sha != input.if_match_sha256:
        raise stale_hash_refusal(existing, current_sha)
    w.existing = existing


def _head_entities(w: _SetWrite) -> list[str]:
    """The entities a write that sends none takes from the head it replaces when it keeps
    the head's text, as a revision that keeps its value does, so the entity worker does not
    tag the same text again. The parse-failure mark is not taken: it is about the model's
    replies, not the text, and an empty list lets the worker try again."""
    existing = w.existing
    if existing is None or existing.content_sha256 != w.new_sha:
        return []
    return [e for e in existing.entities if e != PARSE_FAILED_SENTINEL]


def _set_build_memory_row(w: _SetWrite) -> None:
    """Phase 6 of memory.set: the loom.memory version row, every column filled.

    Sets memory_id, had_existing_row, the server-stamped writer_actor and
    source_class, and memory_row itself. Nothing is written here.
    """
    import uuid as _uuid

    input, existing, version = w.input, w.existing, w.version
    serialized_value, new_sha, expires_at = w.serialized_value, w.new_sha, w.expires_at
    reinforcement_count_for_insert = w.reinforcement_count
    last_reinforced_at_for_insert = w.last_reinforced_at
    mentioned_at_for_insert = w.mentioned_at
    effective_sensitivity, _sens_on_expire = w.effective_sensitivity, w.on_expire

    # Carry forward the original created_at across updates (else the RMT
    # winner takes the schema-default now() and loses the creation moment).
    # updated_at always stamps to now.
    now_naive = naive_utc_now()
    preserved_created_at = (
        existing.created_at if existing is not None and existing.created_at else now_naive
    )
    memory_id = (
        existing.memory_id
        if existing is not None and bool(getattr(existing, "memory_id", ""))
        else str(_uuid.uuid4())
    )
    # Captured here because `existing` is rebound inside the merge branch below. It
    # distinguishes a first write to this key from a new version of one that already
    # existed — both insert a row and reuse the same memory_id, but "learning something new"
    # vs "restating what we had" is the question the writes panel asks.
    had_existing_row = existing is not None

    # Server-decided provenance: the writer from the token, the class from the op +
    # source_trace convention; the body may only downgrade to external / imported.
    writer_actor = app_provenance.writer_actor()
    source_trace = app_provenance.set_source_trace(input)
    source_class = app_provenance.set_source_class(input)

    memory_row = {
        "org": input.org,
        "namespace": input.namespace,
        "agent": input.agent,
        "user_id": input.user_id,
        "session_id": input.session_id,
        "run_id": input.run_id,
        "memory_key": input.memory_key,
        "memory_type": input.memory_type,
        "value": serialized_value,
        # CH JSON type rejects primitives; populate value_json only for
        # dict-shaped values, primitives stay in `value`.
        "value_json": (serialized_value if isinstance(input.value, dict) else "{}"),
        "confidence": input.confidence,
        "source_trace": source_trace,
        "actor": writer_actor,
        "source_class": source_class,
        # The embedding row below carries it too; the row every mirror copies from must.
        "source_resource_id": input.source_resource_id,
        "version": version,
        "tombstoned_at": None,
        "expires_at": expires_at,
        "valid_at": input.valid_at,
        "valid_to": input.valid_to,
        "char_limit": input.char_limit,
        "pinned": 1 if input.pinned else 0,
        "memory_id": memory_id,
        "tags": list(input.tags or []),
        "created_at": preserved_created_at,
        "updated_at": now_naive,
        "content_sha256": new_sha,
        "reinforcement_count": reinforcement_count_for_insert,
        "last_reinforced_at": last_reinforced_at_for_insert,
        "mentioned_at": mentioned_at_for_insert,
        # A lock rides every version row: a permitted write (a no_delete value change, a
        # read_only restatement) keeps it.
        "lock_mode": getattr(existing, "lock_mode", "") or "" if existing is not None else "",
        "lock_reason": getattr(existing, "lock_reason", "") or "" if existing is not None else "",
        "lock_until": getattr(existing, "lock_until", None) if existing is not None else None,
        "locked_by": getattr(existing, "locked_by", "") or "" if existing is not None else "",
        "locked_at": getattr(existing, "locked_at", None) if existing is not None else None,
        # Expiry post-action: the caller's, else the row's.
        "on_expire": _sens_on_expire,
        "expire_reason": (input.expire_reason or "")[:512]
        or (carried_reason(getattr(existing, "expire_reason", "")) if existing is not None else ""),
        # Canonical, as search reads them; the embedding row copies them. This key must be
        # present: `ch.insert` derives its column list from `rows[0].keys()`, so an omission
        # silently writes the schema default. `find_unentitied_memories` selects on
        # `empty(loom.memory.entities)`, so a row without the caller's entities looks
        # unentitied to the entity_extractor worker, which re-extracts, finds nothing for a
        # short value, and writes its `["_none_"]` sentinel to BOTH tables — destroying the
        # caller's entities. The caller's, else the head's when the text is unchanged.
        "entities": canonical_entities(input.entities or []) or _head_entities(w),
        # The caller's files, else those the value names, else the row's.
        "files": files_for_set(input.files, input.value, serialized_value, existing),
        "concepts": [],
        "sensitivity": effective_sensitivity,
    }
    if input._grounding:
        # What the row rests on: the document an accepted curator's draft cites, or the
        # checked references of a proposal's citations.
        memory_row["grounding"] = input._grounding
        memory_row["evidence"] = input._evidence
    if existing is not None:
        # A revision: every column not set above (usage counters, lineage) comes
        # from the live row; the builder resets the ones about the old value.
        import server.memory.store as memory_repo

        memory_row = memory_repo.build_revision_row(
            existing,
            memory_row,
            capture_origin=app_provenance.revision_capture_origin(
                str(existing.content_sha256 or ""), str(memory_row.get("content_sha256") or "")
            ),
        )
    else:
        import server.memory.store as memory_repo

        memory_row = memory_repo.build_first_version_row(
            memory_row, now=now_naive, capture_origin=app_provenance.capture_origin()
        )
    w.memory_id = memory_id
    w.had_existing_row = had_existing_row
    w.writer_actor = writer_actor
    w.source_class = source_class
    w.memory_row = memory_row


async def _handle_memory_set(
    input: MemorySetInput, *, op: str = "memory.set", retry_what: str = "the write"
) -> MemorySetOutput:
    """memory.set; a conditional write and a pin hold the key's write lock from their read
    to their insert, as a resolver write does, so a retirement never lands between them
    unseen: under Postgres, one on another replica sends the write back at its commit."""
    if input.if_match_sha256 == "absent" and input.agent == "*":
        raise ValidationError("if_match_sha256='absent' requires a concrete agent")
    if input.citations:
        # Once, before any lock and any retry: the checked references ride the input.
        from server.memory.app import proposal_citations

        await proposal_citations.attach(input)
    if not (input.if_match_sha256 or input.pinned):
        return await _memory_set_phases(input)
    # A pin rewrites the row from its read: a retirement landing between the two would be
    # written over by the pinned copy, active again, so the pin holds the lock across both.
    # Under Postgres that keeps out this process's retirements; the commit's head recheck
    # sends the pin back when another replica's landed.
    if not input.if_match_sha256:  # a pin: busy, the answer says what to retry
        async with key_write_lock.key_lock_for(
            input.org,
            input.namespace,
            input.agent,
            input.user_id,
            input.session_id,
            input.memory_key,
            what=retry_what,
            operation=op,
        ):
            return await _memory_set_phases(input)
    async with key_write_lock.key_write_locks.hold(
        input.org,
        input.namespace,
        input.agent,
        input.user_id,
        input.session_id,
        input.memory_key,
    ):
        return await _memory_set_phases(input)


async def _memory_set_phases(input: MemorySetInput) -> MemorySetOutput:
    """memory.set, as its phases in order (each `_set_*` above says what it does).

    Under the Postgres authority a write whose key's head changed before its commit
    starts over (HeadMoved), reusing its vectors, at most LOOM_PG_ADMISSION_ROUNDS
    times."""
    if not pg.enabled():
        return await _memory_set_once(input)
    embedder = ReusedVectors(get_embedder())
    spent = blacklist_guard.regex_work_spent()
    for _ in range(settings.pg_admission_rounds):
        blacklist_guard.rewind_regex_work(spent)
        try:
            return await _memory_set_once(input.model_copy(), embedder=embedder)
        except HeadMoved:
            continue
    raise ContendedBeforeCommitError(f"{input.memory_key!r} kept changing during this write")


async def _verdict_generations(w: _SetWrite) -> dict[tuple[str, str], int]:
    """The generations a Postgres-authority verdict is reached at: the check must see
    every commit through them. A definition's verdict reads no peer, so it captures only
    the policy's: no commit to the namespace in between can move it."""
    if is_definition(w.input):
        return dict(w.policy)
    assert w.admission_deadline is not None  # set where its verdict rounds start
    captured = await pg_admission.capture(
        w.input.org, w.input.namespace, deadline=w.admission_deadline
    )
    return {**captured, **w.policy}


async def _memory_set_once(input: MemorySetInput, *, embedder: Any = None) -> MemorySetOutput:
    """One pass of memory.set's phases. The shared request state is `w` (_SetWrite).
    Early returns: a lock/pin refusal, the non-embedded path, a dry-run 'rejected', a
    merge, a dry run. `embedder`: one holding the vectors an earlier pass computed."""
    ch = get_client()
    version = next_version()

    input, resolved_memory_type, retyped_from = await _set_resolve_type(input)

    _cfg_task, head = await _set_fetch_existing(input)
    existing = head if head is not None and head.tombstoned_at is None else None
    if existing is None and not input.dry_run:
        # A new live head: refused at the org's limit before anything is embedded.
        await org_quota.refuse(input.org, org_quota.MEMORIES, 1)

    # Same key, same bytes → a reinforcement. A lock or a pin refuses a changed value before
    # anything is embedded.
    _restated, _pin_refusal = _guard_existing_row(existing, input, retyped_from)
    if _pin_refusal is not None:
        return _pin_refusal

    expires_at = await _set_expiry(input, existing, _cfg_task, resolved_memory_type)

    w = _SetWrite(
        input=input,
        version=version,
        retyped_from=retyped_from,
        existing=existing,
        expires_at=expires_at,
        restated=_restated,
        head=head,
    )
    if pg.enabled():
        # Before the guards: what they checked is what the commit holds the write to.
        w.policy = await pg_memory.policy_generations(input.org)
    review, rules = await _review_outcome(w, ch)
    # The commit check of this pass reads the rule no second time.
    with review_policy.known(rules):
        out = await _set_decided(w, ch, _cfg_task, embedder, review=review)
    if review and _waits_for_review(out):
        out.advisories = [review_policy.SET_ADVISORY, *out.advisories]
    return out


async def _review_outcome(w: _SetWrite, ch: Any) -> tuple[bool, review_policy.Rules]:
    """What the namespace's review rule makes of the write, once a pass: whether it
    continues as a proposal, and the rule read for it ({} for a write the rule does not
    cover). Under the rule a covered write is stored as a proposal, as a write that sent
    `proposed` is; a restatement of the served row is stored as it is. A failed read
    refuses the write with 503. A write that sent `proposed` itself reads no rule: its
    row is never one the commit check judges."""
    input = w.input
    writer = review_gate.writer()
    if input.proposed or not review_policy.decides(
        writer, input.user_id, input.session_id, dry_run=input.dry_run
    ):
        return False, {}
    rules = await review_gate.rule_of(ch, input.org, input.namespace)
    rule = rules[(input.org, input.namespace)]
    if not review_policy.proposes(rule, w.existing, w.restated):
        return False, rules
    w.input = input.model_copy(update={"proposed": True})
    return True, rules


def _waits_for_review(out: MemorySetOutput) -> bool:
    """Whether the answer is of a row stored as a proposal, or of a dry run of one: a
    merge, a duplicate and a rejection add no served content."""
    if out.dry_run:
        return out.conflict_verdict not in ("merge", "duplicate", "rejected")
    return out.status == "proposed"


async def _set_decided(
    w: _SetWrite, ch: Any, _cfg_task: Any, embedder: Any, *, review: bool
) -> MemorySetOutput:
    """The phases of a pass once the review rule's outcome is known. `review`: the rule
    stores the write as a proposal, so a key that holds a fact refuses it after the
    refusals a direct write meets."""
    input, head = w.input, w.head
    await _set_prepare_value(w)
    if input.proposed and not review:
        await _refuse_proposal_over_fact(input)
    await _set_check_if_match(w)
    if review:
        await _refuse_proposal_over_fact(input, review=True)
    if input.if_match_sha256:
        # The precondition's head was read under the key lock: the version is drawn after
        # it, so only a delete that lands after the read is above it (write_fence).
        w.version = next_version()
    # Above the head it writes over, one from a replica whose clock is ahead included:
    # under Postgres the commit keeps the newer head, a delete's tombstone too.
    if head is not None:
        w.version = version_over(head, w.version)
    _set_build_memory_row(w)

    # Non-searchable type, or a 'high' sensitivity row: single insert is the
    # only work — no embedding row means no search leg can return it.
    if not is_embedded(w.input.memory_type, w.effective_sensitivity):
        _stamp_lifecycle(w.memory_row, None, w.input)
        return await finished(w, _set_plain_insert(w, ch))

    # Searchable: prepare the embedding too, validating its width before calling
    # the embedder. Memory commits before its embedding row is published.
    await codes_state.refuse_width("memory_embeddings", get_embedder().dim)
    await _set_embed(w, embedder)

    deadline = time.monotonic() + settings.pg_admission_deadline_ms / 1000
    w.admission_deadline = deadline
    while True:
        if pg.enabled() and w.peer_rows is None:
            w.generations = await _verdict_generations(w)
        _cfg, conflict_result, peers_out, _rejected_dry_run = await _set_conflict_verdict(
            w, _cfg_task
        )
        if _rejected_dry_run is not None:
            return _rejected_dry_run

        if conflict_result.verdict == "merge":
            return await _set_merge(w, ch, _cfg, conflict_result, peers_out)

        # duplicate tier: very-high similarity, canonical-form mismatch.
        # Insert proceeds (unlike merge) with status='duplicate' +
        # duplicate_of pointing at the canonical, surfaced to the caller.
        duplicate_of_id = _stamp_lifecycle(w.memory_row, conflict_result, w.input)

        if w.input.dry_run:
            # The verdict is the answer. No loom.memory row, no embedding row, no conflict
            # marks, no supersession, no entity projection, no audit hash (that row records
            # writes; none happened), no write tick. The version is 0 so nothing can
            # mistake it for one.
            return _set_dry_run_answer(w, conflict_result, peers_out, duplicate_of_id)

        try:
            conflict_result = await settled(w, _set_dual_write(w, ch, _cfg, conflict_result))
            break
        except VerdictStale:
            # Writes that are each other's peers commit one at a time; past the deadline the
            # namespace is busier than its admissions can follow, which is the contention a
            # write is held on.
            if time.monotonic() >= deadline:
                raise AdmissionDeadlineError(
                    f"commits to {input.namespace!r} kept changing this write's verdict"
                ) from None
            _set_build_memory_row(w)  # the next verdict stamps a fresh row
    if conflict_result.verdict == "clear":
        peers_out = []  # a conflict the mark found no live peer for: none to resolve
    elif conflict_result.verdict == "conflict":
        # As it landed: a refused substitution answers with the peers left live.
        peers_out = set_peers(conflict_result)

    return await finished(
        w,
        finish_followups(
            _set_after_write(w, ch, _cfg, conflict_result, duplicate_of_id, peers_out),
            name="memory.set.after_write",
        ),
    )


def _stamp_lifecycle(
    memory_row: dict[str, Any], conflict_result: Any, input: MemorySetInput
) -> str:
    """The row's lifecycle status before either insert; returns `duplicate_of`.
    A duplicate verdict (the canonical already holds the fact) wins over
    `proposed` (a fact on trial). The plain insert checks no peer and passes no
    verdict: its proposal waits for review like any other."""
    if conflict_result is not None and conflict_result.verdict == "duplicate":
        dup = conflict_result.duplicate_of_id or ""
        memory_row["status"], memory_row["duplicate_of"] = "duplicate", dup
        return dup
    if input.proposed:
        memory_row["status"] = "proposed"
        memory_row["requires_review"] = 1
    return ""


async def _refuse_proposal_over_fact(input: MemorySetInput, *, review: bool = False) -> None:
    """A proposal may not land on a key that holds an established fact under any identity of
    the namespace — same-key supersession would retire that fact in favour of an untested
    one. `review`: the namespace's review rule made the write a proposal, and the refusal
    names the correction."""
    import server.memory.store as memory_repo

    held = await memory_repo.key_holds_established_fact(
        input.org, input.namespace, input.memory_key
    )
    if held:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "KEY_HOLDS_FACT",
                "message": review_policy.SET_OVER_FACT
                if review
                else (
                    f"{input.memory_key!r} already holds an accepted fact in "
                    f"{input.namespace}; a proposal would retire it. Propose "
                    "under a new key, or revise the fact without `proposed`; under a "
                    "required regression suite the direct write needs passing results "
                    "first."
                ),
            },
        )
