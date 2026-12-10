"""The rows one memory.bulk_set writes: each entry's memory version row (the
columns it carries forward from the live row, the skips and locks that drop
it) and its embedding row, contextualised and embedded in one batch."""

from __future__ import annotations

import json
import logging
import time
import uuid as _uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Any, cast

from fastapi import HTTPException

from server.core.datetimes import parse_iso_dt, to_naive_utc
from server.core.hashing import sha256_value as _content_sha256
from server.core.pg_lease import PublicationPending
from server.memory.api.models_bulk import (
    BLACKLISTED,
    CHECKS_REQUIRED,
    LOCKED,
    PINNED,
    REJECTED_BEFORE,
    REVIEW_REQUIRED,
    UNCHECKED,
    MemoryBulkSetInput,
    _BulkSetResult,
)
from server.memory.api.models_common import ChecksHeld
from server.memory.app.bulk_verdicts import NOT_LANDING, BulkVerdictPlan, verdict_target
from server.memory.app.projections import entity_list
from server.memory.app.provenance import capture_origin, revision_capture_origin, writer_actor
from server.memory.app.sensitivity_level import decoded_text, resolve_level
from server.memory.app.set_commit import count_attribute_tags, set_next
from server.memory.domain import fact_scope
from server.memory.domain import lock as _lock
from server.memory.domain import provenance as _prov
from server.memory.domain.embed_text import _build_embed_text, key_axis_text
from server.memory.domain.excerpt import build_excerpt
from server.memory.domain.expire_reasons import carried_reason
from server.memory.domain.memory_types import is_definition, is_embedded
from server.memory.domain.procedural_contract import retype_for as _procedural_retype
from server.memory.domain.sensitive_retention import sensitive_retention
from server.memory.store.pg_memory import policy_part
from server.memory.store.rows import MemoryRow, next_version, version_over

if TYPE_CHECKING:
    from collections.abc import Sequence

    from server.memory.app.search.clock import StageClock

log = logging.getLogger(__name__)


def _with_sensitivity_tag(tags: list[str], level: str) -> list[str]:
    """Append `sensitivity:<level>` to a batch row's tags so the label reaches the embeddings
    table the ranking reads. Never raises."""
    try:
        from server.memory.domain.sensitivity import sensitivity_tags

        return [*tags, *sensitivity_tags(level, tags)]
    except Exception:  # noqa: BLE001 — a label must not fail a write
        return list(tags)


def _with_attribute_tags(tags: Any, value: str) -> list[str]:
    """Append `attribute:<class>` labels to a batch row's tags; counts each label. Never
    raises: a label must not fail a write."""
    base = [str(t) for t in (tags or [])]
    try:
        from server.memory.domain.sensitivity import attribute_tags

        extra = attribute_tags(value, base)
        count_attribute_tags(extra)
        return [*base, *extra]
    except Exception:  # noqa: BLE001 — tagging is optional; base tags
        return base


class StepOutcome(StrEnum):
    """What a step comes to once the batch is replayed (`settle_steps`)."""

    LAND = "land"
    RELABEL = "relabel"  # lands: the same bytes with a new label, still a restatement
    UNCHANGED = "unchanged"
    PINNED = "pinned"  # refused: the key holds a pinned value
    LOCKED = "locked"  # refused: it would change a locked row's expiry
    KEPT_OUT = "kept_out"  # its verdict (`NOT_LANDING`: merge, rejected) keeps it out
    COPY = "copy"  # a repeat answering the merge or rejection of the entry it repeats


@dataclass(slots=True, eq=False)
class _Step:
    """One entry that reaches the replay: the row it built, or an exact repeat of its
    key's latest built step (`repeats`), which builds none and holds that step's row."""

    result: _BulkSetResult
    entry: Any
    row: dict[str, Any]
    repeats: _Step | None = None
    # The level the entry names or its value reads as, and its tags before the level's tag:
    # the row's labels are settled again against what its key holds when it is replayed.
    own_level: str = ""
    base_tags: list[str] = field(default_factory=list)
    embedding: dict[str, Any] | None = None
    verdict: Any = None
    stale: bool = False  # its verdict judged bytes an earlier landed row replaced
    outcome: StepOutcome | None = None


@dataclass(slots=True)
class _Held:
    """What a key holds at one point of the batch: the stored row, or the row of the
    built `step` that landed last."""

    sha: str = ""
    pinned: bool = False
    level: str = ""
    expires_at: datetime | None = None
    step: _Step | None = None


@dataclass
class BatchRetry:
    """State a bulk_set keeps across its passes (more than one only under the Postgres
    authority): the contention deadline, started at its first commit, and the contexts
    it already wrote, so its model calls are paid once (its vectors are in
    `ReusedVectors`)."""

    deadline: float | None = None
    contexts: dict[tuple[str, ...], list[str]] = field(default_factory=dict)

    def start(self) -> float:
        """The deadline, started at the first call."""
        from server.settings import settings

        if self.deadline is None:
            self.deadline = time.monotonic() + settings.pg_admission_deadline_ms / 1000
        return self.deadline

    def passed(self) -> bool:
        return self.deadline is not None and time.monotonic() >= self.deadline


@dataclass(slots=True)
class _BulkWriteState:
    """Request-scoped state that flows between the phases of
    `handle_memory_bulk_set`; created at the top of the call, never shared."""

    # False: a restatement, merge or identity duplicate records no `evidence` event.
    reinforce: bool = True
    # Entries the conflict check reaches; None reads bulk_conflict_check_max_entries.
    conflict_check_cap: int | None = None
    # Memory key -> {entity: accepted type}, the types an extraction gave each entry.
    entity_types: dict[str, dict[str, str]] = field(default_factory=dict)
    existing_ids: dict[str, str] = field(default_factory=dict)
    # Ids minted for keys with no row yet: a key written twice in one batch is one row.
    new_ids: dict[str, str] = field(default_factory=dict)
    # Live key -> denormalized content_sha256: lets the
    # per-entry loop skip rewrite+re-embed+re-project of a byte-identical
    # re-ingest. The store's view only: the batch's own rows are in `steps`.
    existing_sha: dict[str, str] = field(default_factory=dict)
    # Pin + creation-time of each live key, read in the SAME batched lookup.
    # `pinned` gates the per-entry skip; `created_at` is carried forward so an
    # overwrite (RMT FINAL winner) doesn't reset creation to insert time.
    existing_pinned: dict[str, bool] = field(default_factory=dict)
    existing_created: dict[str, Any] = field(default_factory=dict)
    # The live row's `_BULK_CARRIED_COLS`, read in the same lookup: its lock gates the
    # per-entry skip, and every written version row carries them forward.
    existing_carried: dict[str, dict[str, Any]] = field(default_factory=dict)
    # Under Postgres, the batch's keys a write is held to (`pg_held.held_keys`). An entry of
    # one is written even when it restates the stored row: the commit that moves the key's
    # head supersedes the held write, as a memory.set restatement's does.
    held_write_keys: set[str] = field(default_factory=set)
    # The live rows themselves, from the same read: a revision carries them forward.
    existing_rows: dict[str, MemoryRow] = field(default_factory=dict)
    # Under Postgres, each other key's deleted head: a write goes above it too.
    deleted_heads: dict[str, Any] = field(default_factory=dict)
    # Under the Postgres authority: the scope generations the verdicts are reached at.
    generations: dict[tuple[str, str], int] = field(default_factory=dict)
    # The memory ids of the rows the verdicts were reached on: a commit whose gap
    # changed one goes back to its verdicts (`pg_admission.batch_gap_check`).
    peer_ids: set[str] = field(default_factory=set)
    # Each memory type's (conflict threshold, reach), read once per call.
    floors: dict[str, tuple[float, float]] = field(default_factory=dict)
    # The namespace's write-time conflict columns, read once by the verdicts; None when not
    # read or the read failed (each step then reads its own).
    namespace_row: dict[str, Any] | None = None
    # Memory key -> the vector of the live value a revision replaces, from the batch's one
    # embed request: the restate probe's (`restates.bulk_retired_texts`).
    retired_vectors: dict[str, list[float]] = field(default_factory=dict)
    # A commit whose publication is left to the delivery worker: raised once the batch's
    # follow-ups ran.
    unpublished: PublicationPending | None = None
    # (earlier row, later row) of each templated pair inside the batch left unretired
    # because the earlier row outranks the later one: flagged for review after the insert.
    outranked: list[tuple[dict[str, Any], dict[str, Any]]] = field(default_factory=list)
    # What the batch carries across its passes (`bulk_set` passes one in).
    retry: BatchRetry = field(default_factory=BatchRetry)
    # Identity dedup: entry key -> the keeper key that holds its bytes, and the keepers' ids
    # to reinforce.
    identity_duplicates: dict[str, str] = field(default_factory=dict)
    identity_dup_ids: list[str] = field(default_factory=list)
    # A byte-identical restatement of the SAME key is the frequency signal: it reinforces the
    # live row instead of vanishing. These are the rows to reinforce.
    restated_ids: list[str] = field(default_factory=list)
    # One per entry that reaches the replay, in entry order, and each key's latest built step.
    steps: list[_Step] = field(default_factory=list)
    built: dict[str, _Step] = field(default_factory=dict)
    memory_rows: list[dict[str, Any]] = field(default_factory=list)
    embedding_rows: list[dict[str, Any]] = field(default_factory=list)
    # Each landing row's id -> its key, built once the verdicts fix which rows land.
    key_of: dict[str, str] = field(default_factory=dict)
    # One per entry, in order; version 0 for an entry that wrote nothing.
    results: list[_BulkSetResult] = field(default_factory=list)
    # (row_idx, embed_text, excerpt, key_text) per searchable kept entry.
    pending: list[tuple[int, str, str, str]] = field(default_factory=list)
    # (entry, serialized_value, tags, entities, expires_at) per kept entry.
    entry_metas: list[tuple[Any, str, list[str], list[str], datetime | None]] = field(
        default_factory=list
    )
    skipped_unchanged: int = 0
    # Keys of the entries the blacklist refused.
    skipped_blacklisted: list[str] = field(default_factory=list)
    # Keys with an entry the blacklist could not check: every later entry of the key is
    # answered so too, so a caller sending them again keeps their order.
    unchecked_keys: set[str] = field(default_factory=set)
    retyped: list[str] = field(default_factory=list)
    skipped_pinned: list[str] = field(default_factory=list)
    skipped_locked: list[str] = field(default_factory=list)
    # (key, content hash) of each entry a required regression suite holds, read once
    # before the entry loop, and the entries the skip gate left out for it, in order.
    checks_held: dict[tuple[str, str], ChecksHeld] = field(default_factory=dict)
    skipped_checks_required: list[ChecksHeld] = field(default_factory=list)
    # Write outcomes for `loom.memory.writes`: created / updated.
    n_created: int = 0
    n_updated: int = 0
    # The write's clock: a row's expiry is settled against it at build and at replay.
    now_utc: datetime = field(default_factory=lambda: datetime.now(UTC))
    # Keys of a step built without a vector whose labels the replay changed: its row lands
    # with none, so `_vectors_to_retire` retires the key's older vector when that row wins.
    vectorless_keys: set[str] = field(default_factory=set)
    # A distinct occurrence batch may neither skip an entry nor revise an existing key.
    strict_append: bool = False
    # The namespace's review rule decides this batch (a writer who is not a person, the
    # namespace-wide scope, the rule on): each entry lands as a proposal, but for one
    # over a key of `fact_keys`, the batch's keys that hold an accepted fact under any
    # identity of the namespace, which is skipped and listed, in order.
    review: bool = False
    fact_keys: set[str] = field(default_factory=set)
    skipped_review_required: list[str] = field(default_factory=list)
    # A capture its writer reviews (`MemoryBulkSetInput._propose`): `review` is set too,
    # and the content hashes of the batch that writer dropped in review before, read
    # once a pass, are refused (`rejected_before`).
    capture: bool = False
    rejected_shas: set[str] = field(default_factory=set)
    # A capture's sibling key -> the held rows its proposal replaces
    # (`MemoryBulkSetInput._replaces`), stored in the proposal's `conflict_with`.
    replaced: dict[str, list[str]] = field(default_factory=dict)


# Columns a bulk version row sets from the live row under its key before the rest of
# the row is carried (`memory_repo.build_revision_row`): the lock (a no_delete value
# change keeps it; it also gates the per-entry skip) and the expiry action. Every other
# column of a revision follows the builder's rule (usage and lineage carried, the old
# value's verdicts and attestation reset), as memory.set's does.
_BULK_CARRIED_COLS: tuple[str, ...] = (
    "lock_mode",
    "lock_reason",
    "lock_until",
    "locked_by",
    "locked_at",
    "on_expire",
    "expire_reason",
)
_BULK_CARRIED_DEFAULTS: dict[str, Any] = {
    "lock_mode": "",
    "lock_reason": "",
    "lock_until": None,
    "locked_by": "",
    "locked_at": None,
    "on_expire": "",
    "expire_reason": "",
}


async def _blacklisted(
    input: Any, state: _BulkWriteState, memory_key: str, serialized_value: str
) -> bool:
    """Whether the blacklist refuses this entry (a pattern matches, or the value is too
    long to check); a refused one is recorded on `state`. Under the Postgres authority
    the check covers the policy generations the batch captured before its guards."""
    from server.memory.app.blacklist_guard import find_match, note_hit

    policy = policy_part(state.generations, input.org) or None
    bl_hit = await find_match(
        org=input.org, namespace=input.namespace, value=serialized_value, policy=policy
    )
    if bl_hit is None:
        return False
    await note_hit(bl_hit.pattern_id)
    verdict = BLACKLISTED if bl_hit.pattern_id else UNCHECKED
    _refuse_entry(state, memory_key, verdict)
    log.warning(
        "bulk_set dropped entry key=%r verdict=%s pattern=%s scope=%s",
        memory_key,
        verdict,
        bl_hit.pattern_id,
        bl_hit.scope,
    )
    return True


def _bulk_carried(state: _BulkWriteState, memory_key: str) -> dict[str, Any]:
    """The `_BULK_CARRIED_COLS` a version row under `memory_key` writes: the live row's,
    else the schema defaults. Every row carries all of them — ch.insert derives its column
    list from rows[0].keys()."""
    live = state.existing_carried.get(memory_key) or {}
    carried = {
        c: (live.get(c) if live.get(c) is not None else d)
        for c, d in _BULK_CARRIED_DEFAULTS.items()
    }
    carried["expire_reason"] = carried_reason(carried["expire_reason"])
    return carried


def _full_version_row(
    state: _BulkWriteState, memory_row: dict[str, Any], now: datetime
) -> dict[str, Any]:
    """Every row carries every column (one insert, one column list): a revision
    carries the live row forward (`build_revision_row`), a first write takes the
    DDL defaults (`build_first_version_row`)."""
    import server.memory.store as memory_repo

    live = state.existing_rows.get(str(memory_row["memory_key"]))
    if live is not None:
        return memory_repo.build_revision_row(
            live,
            memory_row,
            capture_origin=revision_capture_origin(
                str(live.content_sha256 or ""), str(memory_row.get("content_sha256") or "")
            ),
        )
    return memory_repo.build_first_version_row(memory_row, now=now, capture_origin=capture_origin())


def _bulk_locked(state: _BulkWriteState, memory_key: str, action: _lock.LockAction) -> bool:
    """The live row's lock in force refuses `action` ('value' or 'expire': read_only)."""
    live = state.existing_carried.get(memory_key)
    return live is not None and _lock.refuses(_LockView(live), action)


def _refuse_locked(state: _BulkWriteState, memory_key: str) -> None:
    """The entry writes nothing: its key's lock refuses it, as memory.set's 423 does."""
    state.skipped_locked.append(memory_key)
    state.results.append(_BulkSetResult(memory_key=memory_key, version=0, conflict_verdict=LOCKED))


class _LockView:
    """Attribute view of a lookup row for `lock.refuses`."""

    __slots__ = ("lock_mode", "lock_until")

    def __init__(self, cols: dict[str, Any]) -> None:
        self.lock_mode = cols.get("lock_mode")
        self.lock_until = cols.get("lock_until")


def _note_restatement(state: _BulkWriteState, memory_id: str) -> None:
    """Reinforce `memory_id` once for a byte-identical restatement of its value."""
    if memory_id and memory_id not in state.restated_ids:
        state.restated_ids.append(memory_id)


def _refuse_entry(state: _BulkWriteState, memory_key: str, verdict: str) -> None:
    """Answer an entry the blacklist refused (`verdict` BLACKLISTED or UNCHECKED)."""
    state.skipped_blacklisted.append(memory_key)
    state.results.append(_BulkSetResult(memory_key=memory_key, version=0, conflict_verdict=verdict))
    if verdict == UNCHECKED:
        state.unchecked_keys.add(memory_key)


def _refuse_checks_required(state: _BulkWriteState, memory_key: str, entry_sha: str) -> bool:
    """Whether a required regression suite holds the entry's text, which then writes
    nothing, as memory.set's 409 does: it is listed with its suite and hash."""
    held = state.checks_held.get((memory_key, entry_sha))
    if held is None:
        return False
    state.skipped_checks_required.append(held)
    state.results.append(
        _BulkSetResult(memory_key=memory_key, version=0, conflict_verdict=CHECKS_REQUIRED)
    )
    return True


def _refuse_in_review(state: _BulkWriteState, memory_key: str, entry_sha: str) -> bool:
    """Whether a batch stored as proposals leaves the entry out: its key holds an accepted
    fact, which the entry does not change, as memory.set's 409 does not
    (`review_required`); or its writer dropped this exact text in review before, so it is
    not proposed again (`rejected_before`). Only a batch under review fills either set."""
    if memory_key in state.fact_keys:
        state.skipped_review_required.append(memory_key)
        verdict = REVIEW_REQUIRED
    elif entry_sha in state.rejected_shas:
        verdict = REJECTED_BEFORE
    else:
        return False
    state.results.append(_BulkSetResult(memory_key=memory_key, version=0, conflict_verdict=verdict))
    return True


def _bulk_skip_gate(
    entry: Any,
    entry_sha: str,
    state: _BulkWriteState,
    dup: tuple[str, str] | None,
) -> bool:
    """Phase 4a, per entry: True when the entry writes nothing — an unchanged
    restatement, an identity duplicate (`dup`, the keeper of its bytes and scope key), a
    value-locked or a pinned target, or, last, a text a required regression suite holds,
    so an entry is reported under the first refusal a point write would give it. Each
    still gets a version-0 result row so the response shape is unchanged."""
    # Repeating an earlier entry exactly is unchanged only if that entry lands:
    # `settle_steps` gives it the earlier entry's outcome after the verdicts. An entry
    # that repeats the value with other labels builds its own row.
    latest = state.built.get(entry.memory_key)
    if latest is not None and latest.row["content_sha256"] == entry_sha and latest.entry == entry:
        result = _BulkSetResult(memory_key=entry.memory_key, version=0)
        state.results.append(result)
        state.steps.append(_Step(result=result, entry=entry, row=latest.row, repeats=latest))
        return True
    restated = state.existing_sha.get(entry.memory_key) == entry_sha
    # A ttl_seconds asks to change the expiry, which a read_only lock refuses even when
    # nothing else changes (memory.set: 423, refused_action 'expire').
    if (
        restated
        and getattr(entry, "ttl_seconds", None) is not None
        and _bulk_locked(state, entry.memory_key, "expire")
    ):
        _refuse_locked(state, entry.memory_key)
        return True
    if (
        latest is None
        and restated
        and _restates_stored_row(state, entry)
        and entry.memory_key not in state.held_write_keys
    ):
        state.skipped_unchanged += 1
        _note_restatement(state, state.existing_ids.get(entry.memory_key, ""))
        state.results.append(_BulkSetResult(memory_key=entry.memory_key, version=0))
        return True
    # The same bytes already live under this identity, in another session or under another
    # key. Reinforce the keeper (an `evidence` event the usage fold turns into
    # reinforcement_count), write nothing, and tell the caller which key holds the fact.
    # Dedup only stops a new key from repeating a stored fact: a key that already has a row
    # here is being revised. A keeper the batch has built a row over may no longer hold the
    # bytes (a row of its key is a version of the keeper only in the keeper's own session).
    keeper = state.built.get(dup[0]) if dup is not None else None
    if (
        dup is not None
        # A definition never folds into another row of its bytes: its key is its identity,
        # and another session's row of that key is that session's copy.
        and not is_definition(entry)
        and entry.memory_key not in state.existing_sha
        and entry.memory_key not in state.held_write_keys
        and entry.memory_key not in state.built
        and (keeper is None or keeper.row["memory_id"] != dup[1])
    ):
        state.identity_duplicates[entry.memory_key] = dup[0]
        if dup[1] not in state.identity_dup_ids:
            state.identity_dup_ids.append(dup[1])
        state.results.append(_BulkSetResult(memory_key=entry.memory_key, version=0))
        return True
    # Pin is a write-time invariant. The point path 409s on a conflicting
    # write against a pinned peer; here (machine-extracted batch) a pinned
    # target skips just that entry — surfaced in `skipped_pinned` — rather
    # than failing the whole batch or silently overwriting (which unpins,
    # since entries default pinned=False).
    # A lock is the same kind of invariant: memory.set 423s a value change to a read_only
    # key; a batch skips just that entry, surfaced in `skipped_locked`.
    # Only the stored pin and lock refuse here; the batch's own are settled in `settle_steps`.
    if restated:
        # The stored hash again over a row its key does not serve is new served text.
        return _refuse_checks_required(state, entry.memory_key, entry_sha)
    if _bulk_locked(state, entry.memory_key, "value"):
        _refuse_locked(state, entry.memory_key)
        return True
    # A pinning write may replace a pinned value, as on memory.set.
    if state.existing_pinned.get(entry.memory_key) and not getattr(entry, "pinned", False):
        state.skipped_pinned.append(entry.memory_key)
        state.results.append(
            _BulkSetResult(
                memory_key=entry.memory_key,
                version=0,
                conflict_verdict=PINNED,
                pinned_blocker_id=state.existing_ids.get(entry.memory_key, ""),
            )
        )
        return True
    return _refuse_checks_required(state, entry.memory_key, entry_sha)


def _restates_stored_row(state: _BulkWriteState, entry: Any) -> bool:
    """Whether an entry repeating the stored value also keeps its sensitivity and pin and
    sets no expiry, so the skip gate counts it unchanged. The other fields
    `set_commit._only_reinforces` compares, status among them, are not checked: a replayed
    extraction must not revive a row a later write retired. An entry that does change one
    of the three writes the row as active, as memory.set does. Only a level the entry names
    counts: an extracted fact names none, and keeps the stored one. The same bytes under
    another scope key are a revision: the user restated the fact with another limit."""
    live = state.existing_rows.get(entry.memory_key)
    if live is not None and fact_scope.scope_key(
        entry.tags or (), live.session_id
    ) != fact_scope.scope_key(live.tags, live.session_id):
        return False
    stored_level = str(getattr(live, "sensitivity", "") or "")
    named_level = str(getattr(entry, "sensitivity", "") or "")
    adds_pin = bool(getattr(entry, "pinned", False)) and not state.existing_pinned.get(
        entry.memory_key
    )
    return (
        named_level in ("", stored_level)
        and not adds_pin
        and getattr(entry, "ttl_seconds", None) is None
    )


def _stored_held(state: _BulkWriteState, memory_key: str) -> _Held:
    """What the store holds under `memory_key`, before the batch."""
    live = state.existing_rows.get(memory_key)
    return _Held(
        sha=state.existing_sha.get(memory_key, ""),
        pinned=bool(state.existing_pinned.get(memory_key)),
        level=str(getattr(live, "sensitivity", "") or ""),
        expires_at=getattr(live, "expires_at", None),
    )


def _held_by(step: _Step) -> _Held:
    """What a key holds once the row of `step` lands."""
    row = step.row
    return _Held(
        sha=str(row["content_sha256"]),
        pinned=bool(row["pinned"]),
        level=str(row.get("sensitivity") or ""),
        expires_at=row.get("expires_at"),
        step=step,
    )


def _labels(
    state: _BulkWriteState, entry: Any, entry_sha: str, own_level: str, held: _Held
) -> tuple[str, datetime | None, str]:
    """(level, expires_at, on_expire) of an entry's row over what its key holds. Repeating
    the held bytes keeps their level when the entry names none, and their expiry, if it
    has not passed, when it sets no ttl_seconds (memory.set keeps them the same way).
    Then the sensitive retention, same rule as memory.set."""
    from server.settings import settings

    same = held.sha == entry_sha
    level = held.level if same and not getattr(entry, "sensitivity", "") else own_level
    ttl = getattr(entry, "ttl_seconds", None)
    expires_at: datetime | None
    if ttl is not None:
        expires_at = state.now_utc + timedelta(seconds=ttl)
    else:
        expires_at = _not_lapsed(held.expires_at, state.now_utc) if same else None
    expires_at, on_expire, _ = sensitive_retention(
        sensitivity=level,
        expires_at=expires_at,
        # The entry's, else the live row's — as memory.set.
        on_expire=str(getattr(entry, "on_expire", "") or "")
        or str(_bulk_carried(state, entry.memory_key)["on_expire"]),
        now=state.now_utc,
        settings=settings,
    )
    return level, expires_at, on_expire


def _not_lapsed(expires_at: datetime | None, now_utc: datetime) -> datetime | None:
    """`expires_at` as naive UTC, or None when it is unset or has passed."""
    expiry = to_naive_utc(expires_at)
    if expiry is not None and expiry > to_naive_utc(now_utc):
        return expiry
    return None


def _changes_locked_expiry(
    state: _BulkWriteState,
    entry: Any,
    entry_sha: str,
    expires_at: datetime | None,
) -> bool:
    """Whether an entry repeating a read_only row's bytes would change its expiry, by its
    `ttl_seconds` or by the sensitive retention: the lock refuses it (memory.set: 423,
    refused_action 'expire'). A new value on such a row the skip gate refuses already."""
    key = entry.memory_key
    if state.existing_sha.get(key) != entry_sha or not _bulk_locked(state, key, "expire"):
        return False
    if getattr(entry, "ttl_seconds", None) is not None:
        return True
    stored_expiry = _not_lapsed(_stored_held(state, key).expires_at, state.now_utc)
    return to_naive_utc(expires_at) != stored_expiry


def _bulk_append_pending(state: _BulkWriteState, entry: Any, serialized_value: str) -> None:
    """Phase 4b, per searchable kept entry (the one just appended to
    `state.memory_rows`): queue its embed text, clean excerpt and key-axis
    text for the one batched embed call."""
    # Embed the fact-augmented text; store the CLEAN excerpt as
    # content_excerpt. Humanized key text ("user_dog_name" -> "user dog
    # name") rides the same batch as a second vector axis, matching the
    # point path so a key embeds identically across write paths.
    # question_topic marks a genuine assistant answer: it topic-keys the
    # embed text and raises the excerpt ceiling so a long/enumerated
    # answer survives WHOLE (the reader surfaces content_excerpt).
    entry_topic = getattr(entry, "question_topic", "") or ""
    state.pending.append(
        (
            len(state.memory_rows) - 1,
            _build_embed_text(
                serialized_value,
                memory_key=entry.memory_key,
                question_topic=entry_topic,
            ),
            build_excerpt(
                serialized_value,
                memory_key=entry.memory_key,
                is_answer=bool(entry_topic.strip()),
            ),
            key_axis_text(entry.memory_key),
        )
    )


def _keep_row(
    state: _BulkWriteState,
    row: dict[str, Any],
    entry: Any,
    result: _BulkSetResult,
    *,
    own_level: str,
    base_tags: list[str],
) -> None:
    """Add a row built from `entry`, and its result, as its key's latest step. It is not
    the key's value yet: the replay may still drop it. (A batch never sets a lock: the
    row carries the stored one.)"""
    step = _Step(result=result, entry=entry, row=row, own_level=own_level, base_tags=base_tags)
    state.memory_rows.append(row)
    state.results.append(result)
    state.steps.append(step)
    state.built[str(row["memory_key"])] = step


def settle_steps(state: _BulkWriteState) -> None:
    """Replay the steps in entry order as serial memory.set calls of the same key would
    meet them, once their verdicts are known: each landed row becomes its key's value,
    pin and labels, so a later step of that key is refused, unchanged or stale as it would
    be serially. (A byte-identical value under another key is not replayed, a gap the
    serial path has too.)"""
    held: dict[str, _Held] = {}
    rewritten: set[str] = set()  # ids of the rows landed so far
    for step in state.steps:
        key = step.result.memory_key
        step.outcome = _settle_step(
            state, step, held.get(key) or _stored_held(state, key), rewritten
        )
        if step.outcome in (StepOutcome.LAND, StepOutcome.RELABEL):
            landed = step.repeats or step
            held[key] = _held_by(landed)
            rewritten.add(str(landed.row["memory_id"]))


def _settle_step(
    state: _BulkWriteState, step: _Step, held: _Held, rewritten: set[str]
) -> StepOutcome:
    """What a step comes to over what its key holds now, in the skip gate's order:
    unchanged, then pinned or locked, then the verdict. The row takes the labels and pin
    it lands with."""
    if step.repeats is not None:
        return _settle_repeat(step, step.repeats, held, rewritten)
    row = step.row
    _relabel(state, step, held)
    same_bytes = held.sha == row["content_sha256"]
    if same_bytes and held.pinned:
        row["pinned"] = 1  # the same bytes keep the pin, as on memory.set
    level = str(row.get("sensitivity") or "")
    sets_ttl = getattr(step.entry, "ttl_seconds", None) is not None
    # Over the stored row of a key a write is held to, the row lands (`held_write_keys`).
    supersedes = held.step is None and str(row["memory_key"]) in state.held_write_keys
    if (
        same_bytes
        and not sets_ttl
        and not supersedes
        and level == held.level
        and bool(row["pinned"]) == held.pinned
    ):
        return StepOutcome.UNCHANGED
    if held.pinned and not same_bytes and not row["pinned"]:
        return StepOutcome.PINNED
    sha, expires_at = str(row["content_sha256"]), row.get("expires_at")
    if _changes_locked_expiry(state, step.entry, sha, expires_at):
        return StepOutcome.LOCKED
    target = verdict_target(step.verdict)
    step.stale = bool(target) and target in rewritten
    verdict = str(getattr(step.verdict, "verdict", "") or "")
    if verdict in NOT_LANDING and not step.stale:
        return StepOutcome.KEPT_OUT
    return StepOutcome.RELABEL if same_bytes else StepOutcome.LAND


def _settle_repeat(step: _Step, src: _Step, held: _Held, rewritten: set[str]) -> StepOutcome:
    """An exact repeat takes the outcome of the entry it repeats: a repeat of a row its key
    now holds, or of one that landed, is unchanged. A merge whose target a landed row
    rewrote in between lands instead, as the repeat would serially: a copy of the earlier
    row, with its vector, lands as this entry's write and result, and the earlier entry
    keeps its merge."""
    if held.step is src:
        return StepOutcome.UNCHANGED  # src's row landed, maybe by an earlier repeat of it
    if src.outcome in (StepOutcome.PINNED, StepOutcome.LOCKED):
        return src.outcome  # refused again, as the same memory.set would be
    if src.outcome is not StepOutcome.KEPT_OUT:
        return StepOutcome.UNCHANGED
    target = verdict_target(src.verdict)
    if target and target in rewritten:
        step.row = dict(src.row)
        step.embedding, src.embedding = src.embedding, None
        # It met the new value, so it names no peer; the verdicts never see this result.
        res = step.result
        res.version, res.memory_id = src.result.version, src.result.memory_id
        res.conflict_verdict = "clear"
        res.peers = []
        res.next = set_next("clear", [])
        return StepOutcome.LAND
    return StepOutcome.COPY


def _relabel(state: _BulkWriteState, step: _Step, held: _Held) -> None:
    """Give a built row the level and expiry it takes over what its key holds now. It was
    built over the key's latest row in the batch, which may not have landed."""
    row = step.row
    labels = _labels(state, step.entry, str(row["content_sha256"]), step.own_level, held)
    if labels == (row.get("sensitivity", ""), row.get("expires_at"), row.get("on_expire", "")):
        return
    level, expires_at, on_expire = labels
    tags = _with_sensitivity_tag(step.base_tags, level)
    row.update(sensitivity=level, expires_at=expires_at, on_expire=on_expire, tags=tags)
    if step.embedding is None:
        # Built unembedded (a type search skips, or a guess of 'high'): it lands without a
        # vector, as no embed call is left to make one, and the key's old vector retires.
        state.vectorless_keys.add(str(row["memory_key"]))
        return
    if level == "high":
        # A high row has no vector, and so no conflict check.
        step.embedding, step.verdict = None, None
    else:
        step.embedding.update(tags=tags, expires_at=expires_at)


def write_step_results(state: _BulkWriteState, plan: BulkVerdictPlan) -> None:
    """Each step's result, and the lists and counters it counts in, once the replay and
    the verdicts are done. A row that reached the verdicts has its result stamped there
    (`apply_bulk_verdicts`), and a repeat that lands an earlier row by `_settle_repeat`."""
    for step in state.steps:
        res, row = step.result, step.row
        if step.repeats is None and step.outcome in (
            StepOutcome.UNCHANGED,
            StepOutcome.PINNED,
            StepOutcome.LOCKED,
        ):
            # It was built and counted as a write of a key the batch had already seen.
            res.version, res.memory_id = 0, ""
            state.n_updated -= 1
        if step.outcome in (StepOutcome.UNCHANGED, StepOutcome.RELABEL):
            # The same bytes again: a restatement, whether or not it changes a label.
            _note_restatement(state, str(row["memory_id"]))
        if step.outcome is StepOutcome.UNCHANGED:
            state.skipped_unchanged += 1
        elif step.outcome is StepOutcome.PINNED:
            res.conflict_verdict = PINNED
            res.pinned_blocker_id = str(row["memory_id"])
            state.skipped_pinned.append(res.memory_key)
        elif step.outcome is StepOutcome.LOCKED:
            res.conflict_verdict = LOCKED
            state.skipped_locked.append(res.memory_key)
        elif step.outcome is StepOutcome.COPY:
            _copy_verdict(state, plan, step)


def _copy_verdict(state: _BulkWriteState, plan: BulkVerdictPlan, step: _Step) -> None:
    """A repeat of a merged or rejected row answers that row's verdict, as the same
    memory.set again would, and is listed under it in the `plan`; a merge's repeat
    reinforces the merge target."""
    # only `_settle_repeat` gives a step COPY, so it repeats one
    repeated = cast(_Step, step.repeats)
    src, res = repeated.result, step.result
    res.conflict_verdict = src.conflict_verdict
    res.peers = list(src.peers)
    res.next = src.next
    res.pinned_blocker_id = src.pinned_blocker_id
    if src.conflict_verdict == "merge":
        plan.merged.append(res.memory_key)
        _note_restatement(state, plan.merged_into.get(id(repeated.row), ""))
    elif src.conflict_verdict == "rejected":
        plan.rejected_pinned.append(res.memory_key)


def _retyped(state: _BulkWriteState, entry: Any) -> Any:
    """The entry with the memory type and tags its procedural contract asks for: the
    procedural type keeps its contract at every door."""
    retype = _procedural_retype(entry.memory_type, entry.value)
    if retype is None:
        return entry
    state.retyped.append(entry.memory_key)
    tags = list(entry.tags or [])
    return entry.model_copy(
        update={
            "memory_type": retype.memory_type,
            "tags": [*tags, *[t for t in retype.tags if t not in tags]],
        }
    )


def _row_id(state: _BulkWriteState, memory_key: str) -> str:
    """The key's live row id, else one minted once per batch for it."""
    return state.existing_ids.get(memory_key) or state.new_ids.setdefault(
        memory_key, str(_uuid.uuid4())
    )


# content hash and scope key -> (keeper key, keeper memory_id): a keeper of an entry's
# exact bytes holds them under the entry's scope key (`bulk_set._bulk_identity_dupes`).
IdentityDupes = dict[tuple[str, tuple[str, ...]], tuple[str, str]]


async def _bulk_build_rows(
    input: MemoryBulkSetInput,
    state: _BulkWriteState,
    identity_dupes: IdentityDupes,
) -> None:
    """Phase 4: walk the entries in order — skip gate, TTL and retention,
    char_limit (raises 422), blacklist, procedural retype — and append one
    full-column memory row, a result and (when searchable) a pending embed
    item per kept entry to `state`."""

    now_utc = state.now_utc
    read = 0  # characters the sensitivity detector read for the entries before this one
    for entry in input.entries:
        if entry.memory_key in state.unchecked_keys:
            # Written, merged or skipped, it would land before the earlier entry the
            # caller sends again: it goes again with that one, after it.
            _refuse_entry(state, entry.memory_key, UNCHECKED)
            continue
        entry_sha = _content_sha256(entry.value)
        dup = identity_dupes.get(
            (entry_sha, fact_scope.scope_key(entry.tags or (), input.session_id))
        )
        if _bulk_skip_gate(entry, entry_sha, state, dup):
            continue
        version = next_version()
        head = state.existing_rows.get(entry.memory_key) or state.deleted_heads.get(
            entry.memory_key
        )
        if head is not None:
            version = version_over(head, version)  # above a head from a clock ahead too
        latest = state.built.get(entry.memory_key)
        if latest is not None:
            # A later entry of the key goes above the batch's earlier one, never ties it.
            version = max(version, int(latest.row["version"]) + 1)
        serialized_value = json.dumps(entry.value)
        decoded_value = await decoded_text(serialized_value)
        # Sensitivity tier: caller's level, the repeated value's, or detected from the
        # value; rides the row, its `sensitivity:` tag and the embed gate. Built over the
        # key's latest row in the batch; the replay settles it again (`_relabel`).
        own_level = await resolve_level(
            getattr(entry, "sensitivity", ""), decoded_value, read_before=read
        )
        read += len(decoded_value)
        held = _held_by(latest) if latest is not None else _stored_held(state, entry.memory_key)
        entry_sensitivity, expires_at, entry_on_expire = _labels(
            state, entry, entry_sha, own_level, held
        )
        if _changes_locked_expiry(state, entry, entry_sha, expires_at):
            _refuse_locked(state, entry.memory_key)
            continue
        # Per-entry char_limit enforcement — same shape as handle_memory_set.
        if entry.char_limit is not None and len(serialized_value) > entry.char_limit:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "CHAR_LIMIT_EXCEEDED",
                    "message": (
                        f"entry {entry.memory_key!r}: value length "
                        f"{len(serialized_value)} exceeds char_limit "
                        f"{entry.char_limit}"
                    ),
                    "memory_key": entry.memory_key,
                    "value_length": len(serialized_value),
                    "char_limit": entry.char_limit,
                },
            )
        # Refuse (blacklist): the point path 422s; here a match DROPS just
        # the offending entry + logs, rather than failing the whole batch.
        if await _blacklisted(input, state, entry.memory_key, serialized_value):
            continue
        # After the refusals a direct write meets first: no row is built for the entry.
        if _refuse_in_review(state, entry.memory_key, entry_sha):
            continue
        original_entry = entry  # what a later restatement is compared with
        entry = _retyped(state, entry)
        entry_tags = list(entry.tags or [])
        entry_anchor_dt = parse_iso_dt(entry.temporal_anchor)
        entry_entities = entity_list(entry.entities or [])
        # The protected-attribute and sensitivity labels ride the row's tags, and the
        # embedding row's: the ranking reads them there.
        base_tags = _with_attribute_tags(entry_tags, decoded_value)
        row_tags = _with_sensitivity_tag(base_tags, entry_sensitivity)
        state.entry_metas.append((entry, serialized_value, row_tags, entry_entities, expires_at))
        memory_row = {
            "org": input.org,
            "namespace": input.namespace,
            "agent": input.agent,
            "user_id": input.user_id,
            "session_id": input.session_id,
            "run_id": input.run_id,
            "memory_key": entry.memory_key,
            "memory_type": entry.memory_type,
            "value": serialized_value,
            "value_json": (serialized_value if isinstance(entry.value, dict) else "{}"),
            "confidence": entry.confidence,
            "source_trace": entry.source_trace,
            # Provenance: writer from the token, class from the source_trace convention
            # (pipeline:… → extracted) else asserted; the entry may only declare a downgrade.
            "actor": writer_actor(),
            "source_class": _prov.source_class_for(
                default="asserted",
                requested=getattr(entry, "source_class", None),
                source_trace=entry.source_trace,
            ),
            # Denormalized content hash — omitting it lands the
            # FixedString DEFAULT '0' and silently kills the re-ingest skip-gate.
            "content_sha256": entry_sha,
            "version": version,
            "tombstoned_at": None,
            "expires_at": expires_at,
            "valid_at": entry.valid_at,
            # Closing bound of the fact's stated validity. The extractor emits it on
            # closed-window state changes ("until 2024") and the pipeline parses it into the
            # entry; omitting it here would leave the read side's validity window NULL on
            # every row. NULL = still valid.
            "valid_to": entry.valid_to,
            "char_limit": entry.char_limit,
            "pinned": 1 if entry.pinned else 0,
            "tags": row_tags,
            "entities": entry_entities,
            # Code-native facets. Carried on every row: ch.insert
            # derives columns from rows[0].keys(), and under RMT FINAL an omitted
            # array would zero a prior facet on overwrite.
            "files": list(getattr(entry, "files", None) or []),
            "concepts": list(getattr(entry, "concepts", None) or []),
            # Grounding: the grade and quote ride on every row
            # for the same rows[0].keys() reason as the facets above.
            "grounding": str(getattr(entry, "grounding", "") or ""),
            "evidence": str(getattr(entry, "evidence", "") or "")[:400],
            # Sensitivity tier: caller's level or detected
            # from the value; 'high' skips the embedding row below.
            "sensitivity": entry_sensitivity,
            "temporal_anchor": entry_anchor_dt,
            # Grade of that anchor; meaningless without one.
            "temporal_confidence": (
                float(getattr(entry, "temporal_confidence", 0.0) or 0.0)
                if entry_anchor_dt is not None
                else 0.0
            ),
            # memory_id / created_at MUST be set on EVERY row: ch.insert derives
            # the column list from rows[0].keys(), so a batch mixing existing-key
            # rows (carry-forward) with new-key rows that omit these would either
            # KeyError or drop the carried values — rotating memory_id / resetting
            # creation on overwrite. Mirror the point path: existing when live,
            # fresh uuid4 / insert-time otherwise.
            "memory_id": _row_id(state, entry.memory_key),
            # status / duplicate_of MUST be on every row too: the bulk verdict step stamps
            # them on the duplicate rows only, and a batch whose rows disagree on their keys
            # fails ch.insert with KeyError('status'). Schema defaults, overwritten by the
            # verdict.
            "status": "active",
            "duplicate_of": "",
            "created_at": (
                state.existing_created.get(entry.memory_key) or now_utc.replace(tzinfo=None)
            ),
            # Lock and expire_reason of the live row (defaults for a new key); on_expire
            # is the resolved one above.
            **_bulk_carried(state, entry.memory_key),
            "on_expire": entry_on_expire,
            "updated_at": now_utc.replace(tzinfo=None),
        }
        memory_row = _full_version_row(state, memory_row, now_utc.replace(tzinfo=None))
        # created vs updated, decided per row rather than labelling the whole batch
        # "created". Only byte-identical restatements are diverted by the skip-gate above; an
        # entry whose key already exists with DIFFERENT content is inserted as a new version,
        # and calling that "created" would make the panel show healthy creation volume for a
        # corpus re-extracting the same keys: the same false signal the counter exists to
        # remove, with the opposite sign. `existing_ids` is the same lookup the pin and
        # skip-gate checks use.
        if entry.memory_key in state.existing_ids or entry.memory_key in state.built:
            # A key an earlier entry of this batch built is a new version, not a creation.
            state.n_updated += 1
        else:
            state.n_created += 1
        result = _BulkSetResult(
            memory_key=entry.memory_key, version=version, memory_id=str(memory_row["memory_id"])
        )
        _keep_row(
            state, memory_row, original_entry, result, own_level=own_level, base_tags=base_tags
        )

        if is_embedded(entry.memory_type, entry_sensitivity):
            _bulk_append_pending(state, entry, serialized_value)


async def _bulk_contextualize(
    input: MemoryBulkSetInput,
    pending: list[tuple[int, str, str, str]],
    clock: StageClock,
    written: dict[tuple[str, ...], list[str]],
) -> list[tuple[int, str, str, str]]:
    """Phase 5 (opt-in): the pending embed items with a model-written context
    line in front of each text and excerpt; the list unchanged when off, over
    the cap, or on any failure. `written`: the contexts an earlier pass of the
    batch wrote, reused and added to."""
    if pending and bool(input.contextualize):
        # This call's entries are one document; each embedded text and excerpt gets a
        # model-written one-line context in front. Fail-open: a missing context leaves that
        # entry as it was.
        try:
            from server.settings import settings as _cx_settings

            if bool(_cx_settings.memory_bulk_contextualize_allowed) and len(pending) <= int(
                _cx_settings.memory_bulk_contextualize_max_entries
            ):
                from server.llm.client import get_llm_client
                from server.memory.app import extraction_policy
                from server.memory.app.chunk_context import contextualize_chunks, prefixed

                document = "\n\n".join(excerpt for _, _, excerpt, _ in pending)
                excerpts = [excerpt for _, _, excerpt, _ in pending]
                memo_key = (document, *excerpts)
                if memo_key in written:
                    contexts = written[memo_key]
                else:
                    # An unreadable policy lands in the fail-open below: no context.
                    policy = await extraction_policy.effective(input.org, input.namespace)
                    contexts = await contextualize_chunks(
                        get_llm_client(),
                        document,
                        excerpts,
                        concurrency=int(_cx_settings.memory_bulk_contextualize_concurrency),
                        operator_policy=policy,
                    )
                    written[memo_key] = contexts
                contextualized = [
                    (idx, prefixed(cx, embed_text), prefixed(cx, excerpt), key_text)
                    for (idx, embed_text, excerpt, key_text), cx in zip(
                        pending, contexts, strict=False
                    )
                ]
                clock.mark("contextualize")
                return contextualized
        except Exception as e:  # noqa: BLE001 - the write proceeds without contexts
            log.warning("bulk_set contextualize skipped (non-fatal): %s", e)
    return pending


async def _bulk_embed_rows(
    input: MemoryBulkSetInput,
    state: _BulkWriteState,
    embedder: Any,
    clock: StageClock,
    *,
    retired: Sequence[tuple[str, str]] = (),
) -> tuple[list[int], list[list[float]], dict[str, list[float]]]:
    """Phase 6: ONE embed call for the value, key, entity and retired texts (`retired`:
    (memory key, the replaced value's text), into `state.retired_vectors`); one
    full-column embedding row per pending item appended to
    `state.embedding_rows`. Returns (memory-row index of each embedding row,
    the value vectors, entity -> vector)."""
    from server.memory.store import build_embedding_row

    emb_idx_of: list[int] = []
    value_vectors: list[list[float]] = []
    # The entity texts ride the same embedding batch as the values and keys, so the
    # entity-vector projection makes no provider call of its own (a separate round trip
    # would be the longest tail leg).
    entity_texts: list[str] = sorted(
        {ent for entry in input.entries for ent in entity_list(entry.entities or [])}
    )
    entity_embeddings: dict[str, list[float]] = {}
    state.pending = await _bulk_contextualize(input, state.pending, clock, state.retry.contexts)
    if state.pending:
        # ONE batched embed call: value texts first, key texts appended.
        # Search ranks on min(value_distance, key_distance), and embeddings is
        # RMT(version), so a row missing its key vector both loses that axis and
        # (on overwrite) replaces a prior real key vector with the default [].
        value_texts = [embed_text for _, embed_text, _, _ in state.pending]
        key_texts = [key_text for _, _, _, key_text in state.pending if key_text]
        retired_texts = [text for _, text in retired]
        clock.mark("prepare")
        batch_vectors = await embedder.embed_many(
            value_texts + key_texts + entity_texts + retired_texts
        )
        clock.mark("embed")
        value_vectors = [list(v) for v in batch_vectors[: len(value_texts)]]
        _n_vk = len(value_texts) + len(key_texts)
        _n_vke = _n_vk + len(entity_texts)
        key_vector_iter = iter(batch_vectors[len(value_texts) : _n_vk])
        entity_embeddings = {
            ent: list(vec)
            for ent, vec in zip(entity_texts, batch_vectors[_n_vk:_n_vke], strict=False)
        }
        state.retired_vectors = {
            key: list(vec) for (key, _), vec in zip(retired, batch_vectors[_n_vke:], strict=True)
        }
        for (idx, _embed_text, excerpt, key_text), embedding in zip(
            state.pending, batch_vectors[: len(value_texts)], strict=True
        ):
            entry, _serialized, e_tags, e_ents, e_expires = state.entry_metas[idx]
            key_embedding = next(key_vector_iter) if key_text else []
            emb_idx_of.append(idx)
            state.embedding_rows.append(
                build_embedding_row(
                    org=input.org,
                    namespace=input.namespace,
                    agent=input.agent,
                    user_id=input.user_id,
                    session_id=input.session_id,
                    run_id=input.run_id,
                    memory_key=entry.memory_key,
                    memory_type=entry.memory_type,
                    scope="private",
                    content_excerpt=excerpt,
                    source_class=_prov.source_class_for(
                        default="asserted",
                        requested=getattr(entry, "source_class", None),
                        source_trace=entry.source_trace,
                    ),
                    embedding_model=embedder.model_name,
                    embedding_dim=embedder.dim,
                    embedding=embedding,
                    memory_key_embedding=key_embedding,
                    memory_key_embedding_dim=embedder.dim if key_text else 0,
                    confidence=float(entry.confidence),
                    tombstoned_at=None,
                    created_at=state.now_utc.replace(tzinfo=None),
                    tags=e_tags,
                    entities=e_ents,
                    files=list(getattr(entry, "files", None) or []),
                    concepts=list(getattr(entry, "concepts", None) or []),
                    temporal_anchor=parse_iso_dt(entry.temporal_anchor),
                    temporal_confidence=(
                        float(getattr(entry, "temporal_confidence", 0.0) or 0.0)
                        if parse_iso_dt(entry.temporal_anchor) is not None
                        else 0.0
                    ),
                    valid_at=entry.valid_at,
                    valid_to=entry.valid_to,
                    expires_at=e_expires,
                    verified=_row_attested(state.memory_rows[idx]),
                    content_sha256=str(state.memory_rows[idx].get("content_sha256") or ""),
                    # The entry's memory version: a newer write's retire or fence
                    # outranks this vector even when the batch lands late.
                    version=int(state.memory_rows[idx]["version"]),
                )
            )
    return emb_idx_of, value_vectors, entity_embeddings


def _row_attested(row: dict[str, Any]) -> int:
    """The embedding mirror's `verified`: the version row's attestation binds
    its content (a revision of unchanged content keeps it)."""
    from server.memory.domain.trust import attests

    return int(
        attests(row.get("verified_by"), row.get("verified_sha256"), row.get("content_sha256"))
    )
