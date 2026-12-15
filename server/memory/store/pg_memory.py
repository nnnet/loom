"""Every Postgres statement of the memory authority (the Postgres storage profile).

`loom.memory_current` holds the head of each key, the row `loom.memory FINAL` would
serve, stored without its typed columns' fields and the fields at their default
(`slim_row`): a row replaces the head only when its version is not older, as
ReplacingMergeTree(version) decides. Each commit also appends the rows to
`loom.memory_revisions` and `loom.memory_journal`, numbered per namespace by the
namespace's generation, stages their search documents' vectors in
`loom.memory_vector_stage`, and records what they owe ClickHouse in
`loom.memory_deliveries`, which the publication lanes send. The transaction is short and
does no other I/O.

Lock order inside a commit: the namespaces' refusal locks and the users' `user_erasure`
locks, tried in one statement, then the users' refusal locks, sorted (shared, except a
forget's user scope, which it takes exclusively), then the policy scopes' advisory locks
(sorted, shared), then heads by key, then the namespaces' generation rows by (org,
scope), then deliveries by seq, then the idempotency key's row, then the orgs'
loom.org_usage_counts rows by org. The generation rows, which every commit of a
namespace takes, are taken by the commit's one write statement (`_WRITE`) and held
through the COMMIT after it. A write that misses keeps what it locked: a commit of one
namespace judges again holding its row and heads, taking no head another transaction
holds (NOWAIT); otherwise, or when one does, it rolls back to its savepoint, letting go
of them, before it judges again. A namespace's first commit inserts its row one
statement earlier (`_NEW_SCOPES`). A redaction and an erasure page lock their heads
before the generation rows too.
"""

from __future__ import annotations

import functools
import json
import logging
import math
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Literal, NamedTuple
from uuid import UUID

import numpy as np

from server.core import (
    jobs,
    org_quota,
    org_registry,
    pg,
    pg_lease,
    unconfirmed,
    usage_counts,
    write_stamps,
)
from server.core.datetimes import to_naive_utc, to_naive_utc_second
from server.core.error_summary import error_summary
from server.core.errors import (
    LoomServerError,
    NotFoundError,
    ValidationError,
)
from server.core.hashing import hash_text, served_row_value
from server.core.numbers import FLOAT32_MAX, float32
from server.core.pg_lease import lease_deadline
from server.identity.domain.read_scope import ReadFilters
from server.memory.domain import lock as _lock
from server.memory.domain.admission import admit
from server.memory.domain.content_keys import (
    SEALED,
    VALUE_LEN,
    fields_sql,
    key_sql,
    open_row,
)
from server.memory.domain.head_row import TYPED_HEAD_FIELDS, head_row
from server.memory.domain.memory_types import is_embedded, is_namespace_definition
from server.memory.domain.pg_followers import (
    DELETE_CONTENT_KEYS_SQL,
    UNMARKED_CTE,
    delete_followers_sql,
    evidence_cte,
)
from server.memory.domain.redaction_lineage import (
    REDACTED_VALUE,
    Version,
    is_content_hash,
    later_copies,
)
from server.memory.domain.review_policy import Rules
from server.memory.domain.search_types import RowKey
from server.memory.store import dedup, suite_gate
from server.memory.store.rows import (
    FIRST_VERSION_DEFAULTS,
    LIVE_HEADS_IDS_MAX,
    IdentityKey,
    IdHead,
    KeyInNamespace,
    MemoryRow,
    _hydrate,
    compared_value,
    identity_key,
    key_in_namespace,
    memory_head_state,
    parse_memory_value,
)
from server.memory.store.sql import (
    PROCEDURE_FIELD_MAX_BYTES,
    PROCEDURE_INTEGER_SOURCE_HEX,
    PROCEDURE_INTEGER_TARGET,
    PROCEDURE_TOTAL_MAX_DIGITS,
)
from server.observability import pg_pipeline
from server.settings import settings

log = logging.getLogger(__name__)

# Bits of memory_deliveries.targets.
MEMORY_ROW = 1
SEARCH_DOC = 2
AUDIT_ROW = 4
DECISION_RECORD = 8  # a deleted decision's record to retire, once its delete is visible
OLD_VECTORS = 16  # the vectors of the version a revision that is not embedded replaced
SEARCHED = MEMORY_ROW | SEARCH_DOC  # the targets a search reads

# A delivery still owed and not parked, on alias `d`: the predicate of the partial index
# memory_deliveries_owed, which a read can use only when it spells this out.
_OWED_DELIVERY = "NOT d.settled AND d.lease_until <> 'infinity'"
# A parked delivery, on alias `d`: the predicate of memory_deliveries_parked.
_PARKED_DELIVERY = "NOT d.settled AND d.lease_until = 'infinity'"
# Which parked deliveries a search names (`barrier`, `parked_in`). "heads": those of a
# revision still its key's live head, the rows a search of current memories misses; an
# older revision's or a delete's rows are dropped by the head check anyway. "history":
# any revision's, but one parked with PAYLOAD_CLEARED, which ClickHouse's history holds.
Parked = Literal["heads", "history"]

# The lease token a commit writes its deliveries with: no sender has held them, so nothing
# of theirs can be in flight. Each claim adds one.
UNSENT_TOKEN = 0
# The token of a delivery's first claim: no earlier holder can still be sending, so a
# completion under it deletes the delivery at once.
FIRST_TOKEN = UNSENT_TOKEN + 1
# How long after its commit a delivery is due, unless its writer holds it for follow-ups
# (`commit_versions`): the publication lanes send it from then.
# not a setting: a commit's batching delay, well under one lane pass
DUE_AFTER_S = 0.05
# A claim with no staged vectors for a version younger than this is held back for a later
# pass instead of publishing a stub: the commit wrote the stage row beside the delivery, so
# only a crash or a failover leaves none, and then retrying soon costs one more claim.
# not a setting: an age past which a missing stage row is lost, not late
STAGE_MISS_AFTER_S = 2.0

# loom.memory's DateTime and Nullable(DateTime) columns; a stored row keeps them as
# ISO text, whole seconds, naive UTC: what ClickHouse stores and reads back.
DATETIME_COLS = frozenset(
    {
        "tombstoned_at",
        "created_at",
        "expires_at",
        "redacted_at",
        "last_recalled_at",
        "temporal_anchor",
        "updated_at",
        "valid_at",
        "valid_to",
        "invalid_at",
        "last_reinforced_at",
        "mentioned_at",
        "verified_at",
        "lock_until",
        "locked_at",
    }
)
# Float32 columns, rounded as ClickHouse stores them.
_FLOAT32_COLS = frozenset({"confidence", "temporal_confidence"})


def encode_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """A loom.memory row as JSON, at ClickHouse's precision. Postgres text and jsonb
    hold no NUL character, so a row carrying one is refused here, before the commit."""
    out: dict[str, Any] = {}
    for col, val in row.items():
        if pg.unstorable(val):
            raise ValidationError(
                f"{col} holds a NUL character or a lone surrogate, which Postgres cannot store"
            )
        if isinstance(val, datetime):
            val = to_naive_utc_second(val).isoformat()
        elif isinstance(val, UUID):
            val = str(val)
        elif col in _FLOAT32_COLS and val is not None:
            if not math.isfinite(val) or abs(val) > FLOAT32_MAX:
                raise ValidationError(f"{col} is not a finite Float32 value")
            val = float32(val)
        out[col] = val
    return out


# The only fields a stored row may leave out, each at its loom.memory DDL default: those a
# first version may leave unset (`rows.FIRST_VERSION_DEFAULTS`). Every other field is
# always stored, a default-valued one included.
SPARSE_DEFAULTS: Mapping[str, Any] = FIRST_VERSION_DEFAULTS


def sparse_row(encoded: Mapping[str, Any]) -> dict[str, Any]:
    """An encoded row as it is stored: without the fields at their default
    (`SPARSE_DEFAULTS`). Review provenance stays explicit, including false, so a
    missing legacy flag cannot turn a rejected proposal into an established fact."""
    return {
        c: v
        for c, v in encoded.items()
        if c == "requires_review" or c not in SPARSE_DEFAULTS or v != SPARSE_DEFAULTS[c]
    }


def slim_row(encoded: Mapping[str, Any]) -> dict[str, Any]:
    """An encoded row as a head or a journal row stores it: its `sparse_row` without the
    fields its table keeps in typed columns (`TYPED_HEAD_FIELDS`), which every reader lays
    over it (`head_row`), and always with `tags`, which `memory_current.consolidated`
    reads, so an untagged head's flag is false and not NULL."""
    slim = {c: v for c, v in sparse_row(encoded).items() if c not in TYPED_HEAD_FIELDS}
    slim["tags"] = encoded.get("tags") or []
    return slim


def bfloat16_bytes(values: Sequence[float]) -> bytes:
    """Floats as little-endian BFloat16, as the stage stores them: each the upper half of
    its float32, as ClickHouse converts one (`bfloat16_floats` reads them back)."""
    return (np.asarray(values, dtype="<f4").view("<u4") >> 16).astype("<u2").tobytes()


def decode_row(stored: Mapping[str, Any], key: bytes | None = None) -> dict[str, Any]:
    """The insertable loom.memory row back from its JSON, opened with `key`, its content
    key, when sealed (`open_row`), each field it leaves out at its default
    (`SPARSE_DEFAULTS`), as ClickHouse fills it."""
    out = {c: list(v) if isinstance(v, list) else v for c, v in SPARSE_DEFAULTS.items()}
    out.update(open_row(stored, key))
    if "requires_review" not in stored:
        out["requires_review"] = int(out.get("status") in {"proposed", "rejected"})
    for col in DATETIME_COLS:
        val = out.get(col)
        if isinstance(val, str):
            out[col] = datetime.fromisoformat(val)
    return out


# `_HEAD_TYPED`: the typed columns of head `c`; `HEAD_COLUMNS`: those plus `c.row` and its
# content key, the select list `decode_head` reads.
_HEAD_TYPED = ", ".join(f"c.{col}" for col in TYPED_HEAD_FIELDS)
HEAD_COLUMNS = f"{_HEAD_TYPED}, c.row, {key_sql('c')} AS content_key"
# The same for journal row `j`: its typed columns, its payload's row and its content key,
# which `decode_head` reads as it reads a head's.
_JOURNAL = (
    ", ".join(f"j.{col}" for col in TYPED_HEAD_FIELDS)
    + f", j.payload->'row' AS row, {key_sql('j')} AS content_key"
)
# A journal row's columns, in a copy's insert and select (`hold`, the carry-forward).
JOURNAL_COLUMNS = (
    "org, namespace, seq, committed_at, user_id, agent, session_id, memory_key, memory_id, "
    "version, content_sha256, actor, source_class, request_id, payload"
)
# `loom.memory_journal`'s payload's row: its typed columns hold the rest.
_PAYLOAD_ROW = "(payload->'row')"
# The journal row `j` that delivery `d` points at: a commit, a hold and a carry-forward
# write the delivery and the row in one statement, at one time.
_POINTED = (
    "(j.org, j.namespace, j.seq, j.committed_at) = (d.org, d.namespace, d.seq, d.committed_at)"
)


def _floor(org: str, namespace: str) -> str:
    """The highest seq of the namespace (`org`, `namespace`: SQL) the journal may lack
    (`memory_journal_floor`): a dropped partition's, or the upgrade's that started the
    journal; 0 for none. Every revision above it is in the journal."""
    return (
        "coalesce((SELECT f.through_seq FROM loom.memory_journal_floor f "
        f"WHERE f.org = {org} AND f.namespace = {namespace}), 0)"
    )


def _dropped_through(alias: str, memory_key: str, ids: str) -> str:
    """The newest version under the key of row `alias` (its agent, user_id and session_id,
    and `memory_key`; SQL) that the journal of namespace $1, $2 may lack because a drop took
    it: at or below the key's head, and below every revision of the key the journal holds
    above the namespace's floor. A key's versions rise one commit at a time under its head's
    lock, a write over a deleted memory's included, which takes a new id, so the journal
    holds every version above such a revision. A version above this one that the journal
    lacks is a commit a failover lost. The journal is read by memory id, which its index
    leads with: only the revisions of `ids` (SQL, a uuid[]) count."""
    return (
        "least(coalesce((SELECT c.version FROM loom.memory_current c "
        "WHERE c.org = $1 AND c.namespace = $2 "
        "AND (c.agent, c.user_id, c.session_id, c.memory_key) = "
        f"({alias}.agent, {alias}.user_id, {alias}.session_id, {memory_key})), 0), "
        f"(SELECT min(j.version) FROM loom.memory_journal j WHERE j.org = $1 "
        f"AND j.memory_id = ANY({ids}) AND j.namespace = $2 "
        "AND (j.agent, j.user_id, j.session_id, j.memory_key) = "
        f"({alias}.agent, {alias}.user_id, {alias}.session_id, {memory_key}) "
        f"AND j.seq > {_floor('$1', '$2')}))"
    )


# The journal's rows of namespace $1, $2 with seqs above $3 through $4, one copy each (a
# carry-forward or a hold copies a row to a later hour), in seq order, beside whether the
# namespace's floor is above $3: a partition holding part of the range was dropped. One
# statement, so a drop cannot fall between the floor's read and the rows'.
_GAP = (
    f"SELECT f.below, j.* FROM (SELECT {_floor('$1', '$2')} > $3 AS below) f "
    f"LEFT JOIN LATERAL (SELECT DISTINCT ON (j.seq) j.seq, {_JOURNAL} "
    "FROM loom.memory_journal j WHERE j.org = $1 AND j.namespace = $2 "
    "AND j.seq > $3 AND j.seq <= $4 ORDER BY j.seq, j.committed_at DESC) j ON NOT f.below "
    "ORDER BY j.seq"
)


async def _gap_rows(
    fetch: Callable[..., Awaitable[list[Any]]], org: str, namespace: str, after: int, through: int
) -> list[dict[str, Any]] | None:
    """The journal's revisions of seqs `after` (excluded) through `through`, each decoded
    with its `seq`, or None when the namespace's journal floor is above `after`."""
    found = await fetch(_GAP, org, namespace, after, through)
    if found[0]["below"]:
        log.warning(
            "pg_memory: a gap of %s/%s from seq %d reaches below its journal floor, so its "
            "verdict is read again",
            org,
            namespace,
            after,
        )
        return None
    return [{"seq": int(r["seq"]), **decode_head(r)} for r in found if r["seq"] is not None]


def decode_head(record: Mapping[str, Any]) -> dict[str, Any]:
    """A head read's row (`HEAD_COLUMNS`) decoded, with the head's typed columns laid over
    it (`head_row`), whether or not the stored row repeats them."""
    return decode_row(head_row(record))


def encode_audit(row: Mapping[str, Any]) -> dict[str, Any]:
    """An audit row as JSON at full precision: its hash covers `ts` to the millisecond."""
    return {k: v.isoformat() if isinstance(v, datetime) else v for k, v in row.items()}


def decode_audit(stored: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(stored)
    if isinstance(out.get("ts"), str):
        out["ts"] = datetime.fromisoformat(out["ts"])
    return out


class IdempotencyFenced(LoomServerError):
    """503 — this request's idempotency claim is no longer its own: a retry with the key
    took it over, or an erasure in the org fenced it. This commit was not made.
    Retry after `retry_after_s`: the retry reads the answer of the one that took over,
    or runs the request again."""

    code = "IDEMPOTENT_TAKEN_OVER"
    status_code = 503

    def __init__(self) -> None:
        super().__init__(
            "this request's idempotency claim was taken over by a retry or fenced by an "
            "erasure; this commit was not made, retry to read the answer or run it again",
            retry_after_s=1,
        )


class HeadMoved(Exception):
    """A key's head changed after the write read it: the write starts over."""


def protection(row: Any) -> tuple[Any, ...] | None:
    """What a write built from `row` must not overwrite unseen: whether it is live, its
    pin, lock and lifecycle status, and a redaction of it. None for no live row. Takes a
    stored row (dict) or a MemoryRow."""
    if row is None or _field(row, "tombstoned_at") is not None:
        return None
    lock_until = _field(row, "lock_until")
    return (
        bool(_field(row, "pinned")),
        str(_field(row, "lock_mode") or ""),
        to_naive_utc_second(lock_until) if isinstance(lock_until, datetime) else None,
        str(_field(row, "status") or "active"),
        _field(row, "redacted_at") is not None,
    )


def _field(row: Any, col: str) -> Any:
    # Tolerates a column an older build did not store; `row_field` would raise.
    return row.get(col) if isinstance(row, dict) else getattr(row, col, None)


def heads_unchanged(
    read: Mapping[IdentityKey, Any],
) -> Callable[[IdentityKey, dict[str, Any] | None], None]:
    """An `Admission.recheck` holding each written key to the very head the write read
    (`read[key]`), even when versions tie; a key with no head read (None) is held only to
    having no live head. Raises HeadMoved."""

    def recheck(key: IdentityKey, head: dict[str, Any] | None) -> None:
        then = read.get(key)
        if then is None:
            moved = protection(head) is not None
        else:
            moved = not unchanged(then, head)
        if moved:
            raise HeadMoved()

    return recheck


def write_recheck(
    read: Any, row: Mapping[str, Any], *, compare: bool = False, restates: bool = False
) -> Callable[[dict[str, Any] | None], None]:
    """The commit's check of a `memory.set` or `memory.bulk_set` row against the head it
    read, a tombstone included (None: no row). `restates`: the caller found the row's
    value the same as the one read. A compare-and-set, and a pin that changes the value or
    adds the pin, need that very head when one was read. A pin restating a pinned row needs
    its value and protection, so restatements do not refuse each other; any other write
    needs its protection. A tombstone other than `read` refuses each one, and so does a
    copy of the live row read, above the row's version, under a write that changes
    its value (`_copy_above`). Raises HeadMoved."""
    pins = bool(row["pinned"])
    restates_pin = (
        restates and pins and protection(read) is not None and bool(_field(read, "pinned"))
    )
    exact = read is not None and (compare or (pins and not restates_pin))
    replaces = read is not None and not restates and _field(read, "tombstoned_at") is None

    def recheck(head: dict[str, Any] | None) -> None:
        if exact:
            moved = not unchanged(read, head)
        else:
            moved = (
                protection(head) != protection(read)
                or (restates_pin and _value(read) != _value(head))
                or _deleted_since(read, head)
            )
        if moved or (replaces and _copy_above(read, head, row)):
            raise HeadMoved()

    return recheck


def _copy_above(read: Any, head: Any, row: Mapping[str, Any]) -> bool:
    """Whether `head` is a live version above `row`'s that keeps the content_sha256 `read`
    held: a copy of the row the write replaces (memory.apply's label or demotion, a pin),
    drawn after the write's version, that would leave the write under it serving the
    value it replaced. A head with another value is a concurrent write, and the
    later-drawn one wins."""
    version = row.get("version")
    sha = hash_text(_field(read, "content_sha256"))
    return (
        head is not None
        and version is not None
        and len(sha) == 64
        and _field(head, "tombstoned_at") is None
        and int(_field(head, "version")) > int(version)
        and hash_text(_field(head, "content_sha256")) == sha
    )


def _deleted_since(read: Any, head: Any) -> bool:
    """Whether `head` is a tombstone other than the row `read` (None: no row)."""
    if head is None or _field(head, "tombstoned_at") is None:
        return False
    return read is None or _field(read, "version") != _field(head, "version")


def unchanged(read: Any, head: Any) -> bool:
    """Whether `head` is still the very row `read`."""
    return memory_head_state(_row(read)) == memory_head_state(_row(head))


def _value(row: Any) -> str | None:
    return None if row is None else compared_value(_row(row))


def _row(row: Any) -> Any:
    return _hydrate(row) if isinstance(row, dict) else row


class AdmissionContendedError(LoomServerError):
    """503 — commits kept landing in this write's scope faster than it could
    re-check against them. Retry after `retry_after_s`."""

    code = "ADMISSION_CONTENDED"
    status_code = 503

    def __init__(self, message: str = "") -> None:
        super().__init__(message, retry_after_s=1)


class ContendedBeforeCommitError(AdmissionContendedError):
    """503 — a write that stored no version: a `memory.set` that gave up before its
    commit, at its rounds or its verdict deadline, a `memory.set` or `memory.bulk_set`
    whose ClickHouse write fence found the row it replaces changed in place
    (`write_fence.lift_before_insert`), or a revision (`memory.update`,
    `memory.update_by_id`) refused because the head it read, or under Postgres a policy
    its guard ran at, changed before its write. An op that wrote nothing before it can
    mark the error retryable."""


class MemoryErased(NotFoundError):
    """404 — an erasure removed this memory after the write read it: the write is not
    committed, and the memory stays erased."""

    def __init__(self) -> None:
        super().__init__("the memory was erased while this write ran")


class AdmissionMoved(Exception):
    """A commit in an admission's scope landed after the admission captured it."""

    def __init__(self, generations: dict[tuple[str, str], int]) -> None:
        super().__init__("scope generation moved")
        self.generations = generations


class BelowJournalFloor(AdmissionMoved):
    """The gap a commit judges reaches below its namespace's journal floor: a partition
    holding part of it was dropped, so the verdict is read again."""


class PeerErased(AdmissionMoved):
    """The verdict links a row to a memory an erasure removed since: its peers are read
    anew. An erasure leaves no revision in the gap to show it."""

    def __init__(self) -> None:
        super().__init__({})


@dataclass
class Admission:
    """What a semantic write checked against, rechecked inside its commit.

    `generations`: each scope's generation the verdict was reached at. `recheck`
    is called with each written or guard key and its current head (a decoded row, or None)
    under the head's row lock, and raises to refuse or restart the write."""

    generations: dict[tuple[str, str], int] = field(default_factory=dict)
    recheck: Callable[[IdentityKey, dict[str, Any] | None], None] | None = None
    # Heads read only to authorize another row's write, checked under the same row locks.
    head_keys: Sequence[IdentityKey] = ()
    # Called inside the commit with the rows committed after the captured generation,
    # through the generation the commit judged: True when none can change the verdict,
    # so the commit goes ahead at that generation. It does no I/O.
    gap_check: Callable[[list[dict[str, Any]]], bool] | None = None
    # Revisions a copy brings back from its own namespace, (memory_id, version),
    # unredacted when it read them: one a redaction scrubbed since refuses the commit
    # (HeadMoved). A redaction advances the namespace's generation, so one that lands
    # after the commit judged makes its guarded write judge again.
    sources: Sequence[tuple[str, int]] = ()
    # The sources must still be their keys' live heads (a merge's), not old revisions.
    live_sources: bool = False


@dataclass
class Committed:
    """The rows as stored and their place in the journal: (org, namespace, seq)."""

    rows: list[dict[str, Any]]
    audits: list[dict[str, Any]]
    seqs: list[tuple[str, str, int]]
    # What each delivery owes, as committed.
    targets: list[int]
    # time.monotonic() past which this holder's lease may have run out: it sends
    # nothing more (an erasure waits out only the leases it removed).
    deadline: float = 0.0


# The scope names of the policy generations, which no namespace may take.
POLICY_SCOPE_NAMES = frozenset({"*", ""})


def policy_scopes(org: str) -> list[tuple[str, str]]:
    """The policy generations every write in `org` is admitted against."""
    return [("", "*"), (org, "*")]


async def capture(org: str, namespace: str) -> tuple[dict[tuple[str, str], int], int]:
    """The generations an admission in (org, namespace) is judged at, and the
    namespace's current generation from the same read. The generations are the policy
    scopes' current ones and the namespace's published watermark, the last seq below
    which every revision's memory row and search document are in ClickHouse, a parked
    revision's left out and a stub's document counted as in. What committed after it is
    the gap the commit checks (`pg_admission`)."""
    if pg.unstorable([org, namespace]):
        # Refused as the commit's `encode_row` would refuse it, before Postgres does.
        raise ValidationError(
            "the org or namespace holds a NUL character or a lone surrogate, which Postgres "
            "cannot store"
        )
    scopes = [*policy_scopes(org), (org, namespace)]
    rows = await pg.fetch(
        "SELECT g.org, g.scope, g.generation, "
        "(SELECT min(d.seq) - 1 FROM loom.memory_deliveries d "
        " WHERE d.org = g.org AND d.namespace = g.scope "
        f" AND {_OWED_DELIVERY} AND d.targets & {SEARCHED} <> 0) "
        "AS published "
        "FROM loom.scope_generations g "
        "WHERE (g.org, g.scope) IN (SELECT * FROM unnest($1::text[], $2::text[]))",
        [s[0] for s in scopes],
        [s[1] for s in scopes],
    )
    generations = dict.fromkeys(scopes, 0)
    current = 0
    for r in rows:
        scope = (r["org"], r["scope"])
        seq = int(r["generation"])
        published = r["published"]
        generations[scope] = seq if published is None else min(int(published), seq)
        if scope == (org, namespace):
            current = seq
    return generations, current


def policy_part(generations: Mapping[tuple[str, str], int], org: str) -> dict[tuple[str, str], int]:
    """The policy scopes' entries of an admission's generations."""
    scopes = set(policy_scopes(org))
    return {s: g for s, g in generations.items() if s in scopes}


async def policy_generations(org: str) -> dict[tuple[str, str], int]:
    """The policy generations a write in `org` is guarded at, alone (`capture` reads the
    namespace's watermark too)."""
    scopes = policy_scopes(org)
    rows = await pg.fetch(
        "SELECT org, scope, generation FROM loom.scope_generations "
        "WHERE (org, scope) IN (SELECT * FROM unnest($1::text[], $2::text[]))",
        [s[0] for s in scopes],
        [s[1] for s in scopes],
    )
    got = {(r["org"], r["scope"]): int(r["generation"]) for r in rows}
    return {s: got.get(s, 0) for s in scopes}


async def generation(org: str, scope: str) -> int:
    row = await pg.fetchrow(
        "SELECT generation FROM loom.scope_generations WHERE org = $1 AND scope = $2", org, scope
    )
    return int(row["generation"]) if row else 0


async def search_backlog(
    org: str,
    namespace: str,
    through: int,
    owed: int = SEARCHED,
    *,
    seqs: Sequence[int] | None = None,
) -> bool:
    """Whether a revision at or below `through` (of `seqs` alone when given) owes
    ClickHouse one of the `owed` targets (its memory row or search document): what a
    check reading ClickHouse would miss."""
    if pg.unstorable(org) or pg.unstorable(namespace):
        return False  # Postgres holds no such scope, so nothing of it is owed
    args: list[Any] = [org, namespace, through, owed]
    of_seqs = ""
    if seqs is not None:
        args.append(list(seqs))
        of_seqs = f" AND d.seq = ANY(${len(args)}::bigint[])"
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.memory_deliveries d "
            "WHERE d.org = $1 AND d.namespace = $2 AND d.seq <= $3 "
            f"AND {_OWED_DELIVERY} AND d.targets & $4 <> 0{of_seqs})",
            *args,
        )
    )


async def owing(seqs: Sequence[tuple[str, str, int]], owed: int) -> bool:
    """Whether one of these deliveries, (org, namespace, seq), still owes one of the
    `owed` targets: what a writer waiting for its commit's publication reads."""
    if not seqs:
        return False
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.memory_deliveries d "
            "JOIN unnest($1::text[], $2::text[], $3::bigint[]) AS k(org, namespace, seq) "
            "ON (d.org, d.namespace, d.seq) = (k.org, k.namespace, k.seq) "
            "WHERE NOT d.settled AND d.targets & $4 <> 0)",
            [q[0] for q in seqs],
            [q[1] for q in seqs],
            [q[2] for q in seqs],
            owed,
        )
    )


async def owed_seqs(
    org: str,
    namespace: str,
    through: int,
    owed: int,
    key: KeyInNamespace,
    *,
    except_version: int | None = None,
) -> list[int]:
    """The revisions of `key` at or below `through`, other than those at `except_version`,
    that owe ClickHouse one of the `owed` targets. One pass over the namespace's owed
    deliveries: the revisions at or below a generation read are all committed, so a wait
    reads these seqs back by primary key instead of passing over the backlog again."""
    if pg.unstorable(org) or pg.unstorable(namespace):
        return []
    args: list[Any] = [org, namespace, through, owed, *key]
    skip = ""
    if except_version is not None:
        args.append(except_version)
        skip = f" AND j.version <> ${len(args)}"
    rows = await pg.fetch(
        f"SELECT d.seq FROM loom.memory_deliveries d JOIN loom.memory_journal j ON {_POINTED} "
        "WHERE d.org = $1 AND d.namespace = $2 AND d.seq <= $3 "
        f"AND {_OWED_DELIVERY} AND d.targets & $4 <> 0 "
        "AND j.agent = $5 AND j.user_id = $6 AND j.session_id = $7 AND j.memory_key = $8"
        f"{skip} ORDER BY d.seq",
        *args,
    )
    return [int(r["seq"]) for r in rows]


@dataclass(frozen=True)
class ParkedHead:
    namespace: str
    seq: int
    memory_id: str
    value_text: str  # the stored `value`, as ClickHouse's match reads it


async def parked_heads(
    org: str, namespace: str | None, *, after: tuple[str, int] | None, limit: int
) -> list[ParkedHead]:
    """Up to `limit` live heads (in `namespace` when given) whose own memory row is parked,
    in the deliveries' key order after `after`, a (namespace, seq): ClickHouse keeps
    refusing that row, so it holds an older version of the key or none."""
    if pg.unstorable(org) or (namespace is not None and pg.unstorable(namespace)):
        return []
    args: list[Any] = [org, limit]
    where = f"d.org = $1 AND d.lease_until = 'infinity' AND d.targets & {MEMORY_ROW} <> 0"
    if namespace is not None:
        args.append(namespace)
        where += f" AND d.namespace = ${len(args)}"
    if after is not None:
        args += list(after)
        where += f" AND (d.namespace, d.seq) > (${len(args) - 1}, ${len(args)}::bigint)"
    rows = await pg.fetch(
        f"SELECT d.namespace, d.seq, j.memory_id, {fields_sql('c', ('value',))} AS content, "
        f"{key_sql('c')} AS content_key FROM loom.memory_deliveries d "
        f"JOIN loom.memory_journal j ON {_POINTED} "
        "JOIN loom.memory_current c ON c.org = j.org AND c.memory_id = j.memory_id "
        "AND c.namespace = j.namespace AND c.seq = j.seq "
        f"WHERE {where} AND c.row->>'tombstoned_at' IS NULL "
        "ORDER BY d.namespace, d.seq LIMIT $2",
        *args,
    )
    return [
        ParkedHead(
            r["namespace"],
            int(r["seq"]),
            str(r["memory_id"]),
            open_row(r["content"], r["content_key"]).get("value", ""),
        )
        for r in rows
    ]


@dataclass(frozen=True)
class Barrier:
    """What a search's barrier saw: each namespace holding a revision that still owes
    ClickHouse a target, with its current generation, whether one it reads has a write
    stamp within the read-your-writes window, whether one holds a parked delivery, and
    the newest unconfirmed marker one holds (`server.core.unconfirmed`), 0 for none."""

    behind: dict[str, int]
    fresh: bool
    parked: bool = False
    marked: int = 0


def _parked_exists(kind: Parked | None, *, scoped: bool) -> str:
    """EXISTS over the parked deliveries of org $1 owing one of the targets $2 (`kind` as
    `Parked` says; None: any), in the namespaces $3 when `scoped`, read through
    memory_deliveries_parked, which holds only parked rows."""
    if kind is None:
        joins, which = "", ""
    elif kind == "heads":
        joins = (
            f" JOIN loom.memory_journal j ON {_POINTED}"
            " JOIN loom.memory_current c ON c.org = j.org AND c.memory_id = j.memory_id"
            " AND c.namespace = j.namespace AND c.seq = j.seq"
        )
        which = " AND c.row->>'tombstoned_at' IS NULL"
    else:
        joins, which = "", f" AND d.last_error <> '{PAYLOAD_CLEARED}'"
    in_namespaces = " AND d.namespace = ANY($3::text[])" if scoped else ""
    return (
        f"EXISTS (SELECT 1 FROM loom.memory_deliveries d{joins} WHERE d.org = $1"
        f"{in_namespaces} AND {_PARKED_DELIVERY} AND d.targets & $2 <> 0{which})"
    )


async def barrier(
    org: str,
    namespaces: Sequence[str] | None,
    owed: int,
    window_s: float,
    *,
    parked: Parked | None = None,
    marked: bool = False,
) -> Barrier:
    """The namespaces (any of the org's when None) holding a revision that owes ClickHouse
    one of the `owed` targets, each with its current generation (a later commit numbers
    its revision above it), and whether one of them has a write stamp within `window_s` on
    Postgres's clock, read in one statement, so one snapshot. A stamp may trail its write
    by `write_stamps.SLACK_S`, so the window is widened by that; `window_s` <= 0 reads no
    stamps. With `parked`, also whether one of them holds a parked delivery owing one of
    `owed` (`Parked`), which no watermark covers; with `marked`, the id of the newest
    unconfirmed marker they hold, which bounds the markers a wait confirms. Whether a
    parked delivery's revision is still its key's head is read from the journal, every
    partition of which a statement on it plans: a second statement, run only once the
    first found a parked delivery."""
    if pg.unstorable(org):
        return Barrier({}, False)  # Postgres holds no such org, so nothing of it is owed
    args: list[Any] = [org, owed]
    scoped = stamped = ""
    if namespaces is not None:
        args.append([n for n in namespaces if not pg.unstorable(n)])
        scoped = " AND g.scope = ANY($3::text[])"
        stamped = " AND s.namespace = ANY($3::text[])"
    parked_args = list(args)  # what `_parked_exists` binds: $1, $2 and $3 when scoped
    # The namespace list filters scope_generations, so each listed namespace is one probe
    # of memory_deliveries_owed that stops at its first row owing one of `owed`.
    sql = (
        "SELECT 'behind' AS kind, g.scope, g.generation FROM loom.scope_generations g "
        f"WHERE g.org = $1{scoped} AND EXISTS ("
        "  SELECT 1 FROM loom.memory_deliveries d "
        "  WHERE d.org = g.org AND d.namespace = g.scope "
        f"  AND {_OWED_DELIVERY} AND d.targets & $2 <> 0)"
    )
    if window_s > 0:
        args.append(float(window_s + write_stamps.SLACK_S))
        sql += (
            " UNION ALL SELECT 'fresh', NULL, NULL WHERE EXISTS ("
            f"  SELECT 1 FROM {write_stamps.TABLE} s WHERE s.org = $1{stamped}"
            f"  AND s.stamp >= statement_timestamp() - make_interval(secs => ${len(args)}))"
        )
    if parked is not None:
        exists = _parked_exists(
            None if parked == "heads" else parked, scoped=namespaces is not None
        )
        sql += f" UNION ALL SELECT 'parked', NULL, NULL WHERE {exists}"
    if marked:
        # The newest marker of each listed namespace is one probe of the primary key, and
        # the org's newest one probe of memory_unconfirmed_newest.
        newest = f"SELECT u.id FROM {unconfirmed.TABLE} u WHERE u.org = $1"
        if namespaces is not None:
            newest = (
                "SELECT m.id FROM unnest($3::text[]) AS n(namespace) CROSS JOIN LATERAL "
                f"({newest} AND u.namespace = n.namespace ORDER BY u.id DESC LIMIT 1) m"
            )
        sql += (
            f" UNION ALL SELECT 'marked', NULL, max(id) FROM ({newest}) k "
            "HAVING max(id) IS NOT NULL"
        )
    rows = await pg.fetch(sql, *args)
    behind = {r["scope"]: int(r["generation"]) for r in rows if r["kind"] == "behind"}
    kinds = {r["kind"]: r["generation"] for r in rows}
    held = "parked" in kinds
    if held and parked == "heads":
        exists = _parked_exists("heads", scoped=namespaces is not None)
        held = bool(await pg.fetchval(f"SELECT {exists}", *parked_args))
    return Barrier(
        behind,
        fresh="fresh" in kinds,
        parked=held,
        marked=int(kinds.get("marked") or 0),
    )


async def parked_in(org: str, namespaces: Sequence[str], owed: int, kind: Parked) -> bool:
    """Whether one of `namespaces` holds a parked delivery owing one of `owed` (`Parked`):
    the barrier's probe again, for a wait that ended because what it waited for parked."""
    held = [n for n in namespaces if not pg.unstorable(n)]
    if pg.unstorable(org) or not held:
        return False  # Postgres holds no such scope, so nothing of it is parked
    exists = _parked_exists(kind, scoped=True)
    return bool(await pg.fetchval(f"SELECT {exists}", org, owed, held))


# Evidence expires by age, so a refusal never waits on the sweep, which only reclaims it.
_ERASED = """
SELECT EXISTS (SELECT 1 FROM loom.erased_memories e
JOIN unnest($1::text[], $2::text[], $3::uuid[]) AS w(org, namespace, memory_id)
USING (org, namespace, memory_id)
WHERE e.erased_at > now() - make_interval(hours => $4))
"""

# A head `c` (`HEAD_COLUMNS`) with the usage fold's counters beside it as columns
# (`fold_usage`), which `_counted` lays over the decoded row, so the stored row is sent
# through unchanged.
_COUNTED_ROW = f"{HEAD_COLUMNS}, uc.folded_evidence, uc.folded_recall, uc.folded_recalled_at"
# A subquery, so the heads' unqualified columns stay unambiguous.
_COUNTERS = """
LEFT JOIN LATERAL (
    SELECT u.evidence_count AS folded_evidence, u.recall_count AS folded_recall,
           u.last_recalled_at AS folded_recalled_at
    FROM loom.memory_usage_counters u
    WHERE u.org = c.org AND u.namespace = c.namespace AND u.memory_id = c.memory_id
) uc ON true
"""


def _counted_pick(pick: str) -> str:
    """The counted head (`_COUNTED_ROW`) of each head that `pick`, a `SELECT *` of
    `loom.memory_current`, keeps: joined after the pick, the counter table is probed once
    per head served, not once for every copy of a key the pick passes over."""
    return f"SELECT {_COUNTED_ROW} FROM ({pick}) c {_COUNTERS}"


def _counted(record: Mapping[str, Any]) -> dict[str, Any]:
    """A head read's row (`_COUNTED_ROW`) decoded (`decode_head`), each usage counter the
    greater of the row's own and its counter row's."""
    row = decode_head(record)
    if record["folded_recall"] is None:
        return row  # no counter row
    row["evidence_count"] = max(row["evidence_count"], record["folded_evidence"])
    row["recall_count"] = max(row["recall_count"], record["folded_recall"])
    recalled = record["folded_recalled_at"]
    if recalled is not None and (
        row["last_recalled_at"] is None or recalled > row["last_recalled_at"]
    ):
        row["last_recalled_at"] = recalled
    return row


# The heads of exact keys, bound as six arrays ($1..$6, `_key_arrays`).
_EXACT_KEYS = """
FROM loom.memory_current c
JOIN unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
  AS k(org, namespace, agent, user_id, session_id, memory_key)
  USING (org, namespace, agent, user_id, session_id, memory_key)
"""


def _key_arrays(keys: Sequence[IdentityKey]) -> list[list[str]]:
    """The six identity columns of `keys`, one array each, for `_EXACT_KEYS`."""
    return [[k[i] for k in keys] for i in range(6)]


# Every locker of heads takes them in this order, so no two of them deadlock (the
# erasure step, which cannot import this module, repeats it as `steps_pg._KEY_ORDER`).
_KEY_ORDER = "ORDER BY c.org, c.namespace, c.agent, c.user_id, c.session_id, c.memory_key"

_HEAD_VERSIONS = f"""
SELECT c.org, c.namespace, c.agent, c.user_id, c.session_id, c.memory_key, c.version
{_EXACT_KEYS}"""

_SETTLED_HEAD_VERSIONS = f"""{_HEAD_VERSIONS}
{_KEY_ORDER}
FOR SHARE OF c
"""

_HEADS_BY_KEYS = f"SELECT {_COUNTED_ROW} {_EXACT_KEYS} {_COUNTERS}"

# A head whose value fits `max_value_chars`, bound as $7: a sealed head's `value_len`.
_VALUE_WITHIN = (
    f"coalesce((c.row->>'{VALUE_LEN}')::int, greatest(length(coalesce(c.row->>'value','')), "
    "length(coalesce(c.row->>'value_json','{}')))) <= $7"
)

_HEADS_OWING = f"""
SELECT {_COUNTED_ROW}, coalesce(d.targets, 0) AS owed {_EXACT_KEYS} {_COUNTERS}
LEFT JOIN loom.memory_deliveries d
  ON d.org = c.org AND d.namespace = c.namespace AND d.seq = c.seq
"""

# The exact keys whose head a publisher still owes its search document: the head's own
# delivery, or that of a revision below it of the same memory and content, whose document
# is built onto the head (`newer_copy`). A parked delivery is sent by nobody.
_KEYS_OWED_DOCUMENT = f"""
SELECT DISTINCT c.org, c.namespace, c.agent, c.user_id, c.session_id, c.memory_key
{_EXACT_KEYS}
JOIN loom.memory_journal j
  ON j.org = c.org AND j.memory_id = c.memory_id AND j.namespace = c.namespace
 AND j.version <= c.version AND j.content_sha256 = c.content_sha256
JOIN loom.memory_deliveries d ON {_POINTED}
WHERE d.targets & {SEARCH_DOC} <> 0 AND d.lease_until <> 'infinity'
"""

# Lock each exact head only after its six-column key has been sorted.
# FOR UPDATE keeps the lateral probe separate from the batch's join planning.
_LOCK_HEADS = f"""
SELECT c.*
FROM (
    SELECT *
    FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
      AS k(org, namespace, agent, user_id, session_id, memory_key)
    ORDER BY k.org COLLATE "C", k.namespace COLLATE "C", k.agent COLLATE "C",
             k.user_id COLLATE "C", k.session_id COLLATE "C", k.memory_key COLLATE "C"
) k
CROSS JOIN LATERAL (
    SELECT {HEAD_COLUMNS}, c.seq
    FROM loom.memory_current c
    WHERE c.org = k.org AND c.namespace = k.namespace AND c.agent = k.agent
      AND c.user_id = k.user_id AND c.session_id = k.session_id
      AND c.memory_key = k.memory_key
    FOR UPDATE OF c
) c
{_KEY_ORDER}
"""


async def _with_keys(conn: Any, heads: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Locked heads (`HEAD_COLUMNS`), with the key of each sealed one that came back
    without it.

    A row lock that waited on a commit returns the row that commit wrote, but the key
    subquery still reads the statement's snapshot, taken before the commit inserted the
    key. A new statement, under the lock, sees it."""
    out = list(heads)
    missing = [i for i, h in enumerate(out) if SEALED in h["row"] and h["content_key"] is None]
    if not missing:
        return out
    found = await conn.fetch(
        f"SELECT {key_sql('m')} AS content_key FROM unnest($1::text[], $2::text[], $3::uuid[]) "
        "WITH ORDINALITY AS m(org, namespace, memory_id, n) ORDER BY n",
        [out[i]["org"] for i in missing],
        [out[i]["namespace"] for i in missing],
        [out[i]["memory_id"] for i in missing],
    )
    for i, f in zip(missing, found, strict=True):
        out[i] = {**dict(out[i]), "content_key": f["content_key"]}
    return out


def _generations_sql(p: int) -> str:
    """Each namespace's generation, 0 before its first commit, read with no row lock:
    one array in the order of the namespaces, whose orgs and scopes are parameters `$p`
    and `$p+1`."""
    return f"""
    SELECT coalesce(array_agg(coalesce(g.generation, 0) ORDER BY s.n), '{{}}') AS generations
    FROM unnest(${p}::text[], ${p + 1}::text[]) WITH ORDINALITY AS s(org, scope, n)
    LEFT JOIN loom.scope_generations g ON g.org = s.org AND g.scope = s.scope
    """


# A commit's judgement, one statement: each written namespace's generation ($7, $8), read
# at the statement's snapshot, and each key's head, locked in key order (`_LOCK_HEADS`),
# with its seq. It returns one row for each locked head, each carrying the generations
# array, or a single row with NULL head columns when no key has a head. A lock returns
# the head's newest version: one a commit wrote after the snapshot, which a lock that
# waited for that commit always finds, has a seq past the snapshot's generation. When
# every key has a head, the commit then reads the generations again (`_GENERATIONS`);
# a key with no head has no lock, and a commit that created it since the snapshot must
# make the write miss.
_JUDGE = f"""
SELECT g.generations, h.*
FROM ({_generations_sql(7)}) g
LEFT JOIN ({_LOCK_HEADS}) h ON true
"""
# The same, refusing a head another transaction holds (55P03) instead of waiting for it.
_JUDGE_NOWAIT = _JUDGE.replace("FOR UPDATE OF c", "FOR UPDATE OF c NOWAIT")
# The generations again, read after `_JUDGE` locked the heads.
_GENERATIONS = _generations_sql(1)

# A namespace's first commit: its generation row at 0, which `_WRITE` then advances.
_NEW_SCOPES = """
INSERT INTO loom.scope_generations (org, scope, generation)
SELECT org, scope, 0 FROM unnest($1::text[], $2::text[]) AS s(org, scope)
ORDER BY org COLLATE "C", scope COLLATE "C"
ON CONFLICT (org, scope) DO NOTHING
"""


class _WriteArgs(NamedTuple):
    """`_WRITE`'s parameters $1-$42, in their order."""

    # $1-$4, `judged`: each namespace, the generation judged and its rows in the batch.
    scope_orgs: list[str]
    scopes: list[str]
    judged: list[int]
    advances: list[int]
    # $5-$15, `heads`: each key's head.
    head_orgs: list[str]
    head_namespaces: list[str]
    head_agents: list[str]
    head_user_ids: list[str]
    head_session_ids: list[str]
    head_keys: list[str]
    head_memory_ids: list[UUID]
    head_versions: list[int]
    head_seqs: list[int]
    head_hashes: list[str]
    head_rows: list[dict[str, Any]]
    # $16-$27, `revisions`: each row.
    orgs: list[str]
    namespaces: list[str]
    seqs: list[int]
    user_ids: list[str]
    memory_ids: list[UUID]
    versions: list[int]
    hashes: list[str]
    actors: list[str]
    source_classes: list[str]
    request_ids: list[str]
    rows: list[dict[str, Any]]
    audits: list[Any]
    # $28-$29, `deliveries`: each row's targets, with $16-$18, and the seconds after the
    # commit it is due.
    targets: list[int]
    due_s: float
    # $30-$33, `idempotency`: the key, its lease token and the revisions it commits.
    idempotency_org: str | None
    key_hash: str | None
    lease_token: int | None
    committed: list[list[Any]]
    # $34-$37, `journal`: each row's identity the revisions keep in its payload, and its
    # slim row (`slim_row`), with $16-$27.
    agents: list[str]
    session_ids: list[str]
    memory_keys: list[str]
    journal_rows: list[dict[str, Any]]
    # $38-$41, `stage`: each row's search document vectors, with $16-$22, $34 and $35;
    # NULL in $38 for a row with no document.
    stage_models: list[str | None]
    stage_embeddings: list[bytes | None]
    stage_key_embeddings: list[bytes | None]
    stage_marks: list[datetime | None]
    # $42: the deliveries' lease token.
    delivery_token: int


# A commit's writes, one statement: the namespaces' generation rows that still hold the
# generation the commit judged, locked in (org, scope) order (a row another commit holds
# is waited for and compared again at its newest version); then, only if every one does
# (`held`), each advanced past the commit's revisions, the heads upserted, the revisions,
# their journal rows, their search documents' vectors (the stage), their deliveries
# (unsent, due `due_s` later, stamped with the commit's time, which names the journal
# row's partition), the idempotency key's committed state and the usage deltas written.
# Otherwise it writes nothing, but keeps the rows it locked, a row found moved after a
# wait among them; the loop in `commit_versions` says when it lets go of them. Its
# parameters are `_WriteArgs`, then `usage_counts.apply_args`. It answers a row for each
# org whose live heads it changes (`usage_counts.USAGE_ANSWER`), or one with no org when
# it changes none.
_WRITE = f"""
WITH judged AS (
    SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[])
      AS j(org, scope, generation, n)
), locked AS (
    SELECT g.org FROM loom.scope_generations g
    JOIN judged j ON j.org = g.org AND j.scope = g.scope AND j.generation = g.generation
    ORDER BY g.org, g.scope
    FOR UPDATE OF g
), held AS (
    SELECT (SELECT count(*) FROM locked) = (SELECT count(*) FROM judged) AS ok
), advanced AS (
    UPDATE loom.scope_generations g SET generation = j.generation + j.n
    FROM judged j
    WHERE (SELECT ok FROM held) AND g.org = j.org AND g.scope = j.scope
), heads AS (
    INSERT INTO loom.memory_current AS c
        (org, namespace, agent, user_id, session_id, memory_key,
         memory_id, version, seq, content_sha256, row)
    SELECT * FROM unnest($5::text[], $6::text[], $7::text[], $8::text[], $9::text[],
                         $10::text[], $11::uuid[], $12::bigint[], $13::bigint[],
                         $14::text[], $15::jsonb[])
    WHERE (SELECT ok FROM held)
    ON CONFLICT (org, namespace, agent, user_id, session_id, memory_key) DO UPDATE
    SET memory_id = EXCLUDED.memory_id, version = EXCLUDED.version, seq = EXCLUDED.seq,
        content_sha256 = EXCLUDED.content_sha256, row = EXCLUDED.row
    WHERE EXCLUDED.version >= c.version
), revisions AS (
    INSERT INTO loom.memory_revisions
        (org, namespace, seq, user_id, memory_id, version, content_sha256, actor,
         source_class, request_id, row, audit)
    SELECT * FROM unnest($16::text[], $17::text[], $18::bigint[], $19::text[], $20::uuid[],
                         $21::bigint[], $22::text[], $23::text[], $24::text[], $25::text[],
                         $26::jsonb[], $27::jsonb[])
    WHERE (SELECT ok FROM held)
), journal AS (
    INSERT INTO loom.memory_journal
        (org, namespace, seq, committed_at, user_id, agent, session_id, memory_key, memory_id,
         version, content_sha256, actor, source_class, request_id, payload)
    SELECT j.org, j.namespace, j.seq, now(), j.user_id, j.agent, j.session_id, j.memory_key,
           j.memory_id, j.version, j.content_sha256, j.actor, j.source_class, j.request_id,
           jsonb_build_object('row', j.row, 'audit', j.audit)
    FROM unnest($16::text[], $17::text[], $18::bigint[], $19::text[], $34::text[], $35::text[],
                $36::text[], $20::uuid[], $21::bigint[], $22::text[], $23::text[], $24::text[],
                $25::text[], $37::jsonb[], $27::jsonb[])
      AS j(org, namespace, seq, user_id, agent, session_id, memory_key, memory_id, version,
           content_sha256, actor, source_class, request_id, row, audit)
    WHERE (SELECT ok FROM held)
), stage AS (
    INSERT INTO loom.memory_vector_stage
        (org, namespace, agent, user_id, session_id, memory_id, version, content_sha256,
         embedding_model, embedding, key_embedding, conflict_checked_at)
    SELECT * FROM unnest($16::text[], $17::text[], $34::text[], $19::text[], $35::text[],
                         $20::uuid[], $21::bigint[], $22::text[], $38::text[], $39::bytea[],
                         $40::bytea[], $41::timestamptz[])
      AS v(org, namespace, agent, user_id, session_id, memory_id, version, content_sha256,
           embedding_model, embedding, key_embedding, conflict_checked_at)
    WHERE (SELECT ok FROM held) AND v.embedding_model IS NOT NULL
    ON CONFLICT (org, namespace, memory_id, version) DO NOTHING
), deliveries AS (
    INSERT INTO loom.memory_deliveries
        (org, namespace, seq, committed_at, targets, lease_token, lease_until)
    SELECT org, namespace, seq, now(), targets, $42::bigint, now() + make_interval(secs => $29)
    FROM unnest($16::text[], $17::text[], $18::bigint[], $28::smallint[])
      AS d(org, namespace, seq, targets)
    WHERE (SELECT ok FROM held)
), idempotency AS (
    UPDATE loom.idempotency SET state = 'committed', revisions = revisions || $33
    WHERE org = $30 AND key_hash = $31 AND lease_token = $32
      AND state IN ('running', 'committed') AND (SELECT ok FROM held)
    RETURNING 1
), {usage_counts.apply_ctes(len(_WriteArgs._fields) + 1, "(SELECT ok FROM held)")}
SELECT h.ok AS written, EXISTS (SELECT 1 FROM idempotency) AS idempotency_held, u.*
FROM held h LEFT JOIN ({usage_counts.USAGE_ANSWER}) u ON true
"""


# A commit's point before its judgement, and the way back to it, letting go of what a
# try locked.
_SAVEPOINT, _RETRY = "SAVEPOINT judged", "ROLLBACK TO SAVEPOINT judged"


async def _gap_cleared(conn: Any, admission: Admission, moved: dict[tuple[str, str], int]) -> bool:
    """Whether the admission's `gap_check` clears every row committed in `moved`'s
    scopes since it captured them, through the generations the commit judged: a commit
    that joins the gap later moves a generation, and the commit's guarded write
    (`_WRITE`) judges again. A seq missing from the gap was erased, or was an erasure's
    or a redaction's own advance (`pg_admission._gap`)."""
    if admission.gap_check is None:
        return False
    rows: list[dict[str, Any]] = []
    for (org, ns), through in moved.items():
        after = admission.generations[(org, ns)]
        if through - after > settings.pg_admission_gap_rows:
            return False
        gap = await _gap_rows(conn.fetch, org, ns, after, through)
        if gap is None:
            raise BelowJournalFloor(moved)
        rows += gap
    return admission.gap_check(rows)


async def _refuse_moved_sources(
    conn: Any, scopes: Sequence[tuple[str, str]], admission: Admission | None
) -> None:
    """Refuse a copy of a revision a redaction scrubbed after the copy read it, or, with
    `live_sources`, one no longer its key's live head (deleted or rewritten since). It
    reads after the commit judged its generation, which a redaction and a commit advance,
    so one that commits later makes the commit's guarded write judge again."""
    if admission is None or not admission.sources:
        return
    sources = admission.sources
    [(org, namespace)] = scopes  # a copy commits within its one namespace
    # A redaction writes a `memory_redactions` row for each version it scrubs, kept for
    # the journal's horizon, which the copy's read is well within.
    moved = await conn.fetchval(
        "WITH s(memory_id, version) AS (SELECT * FROM unnest($3::uuid[], $4::bigint[])) "
        "SELECT EXISTS (SELECT 1 FROM loom.memory_redactions x JOIN s "
        "ON x.memory_id = s.memory_id AND x.version = s.version "
        "WHERE x.org = $1 AND x.namespace = $2) "
        "OR ($5 AND EXISTS (SELECT 1 FROM s WHERE NOT EXISTS ("
        "SELECT 1 FROM loom.memory_current c WHERE c.org = $1 AND c.namespace = $2 "
        "AND c.memory_id = s.memory_id AND c.version = s.version "
        "AND c.row->>'tombstoned_at' IS NULL)))",
        org,
        namespace,
        [UUID(mid) for mid, _v in sources],
        [int(v) for _mid, v in sources],
        admission.live_sources,
    )
    if moved:
        raise HeadMoved()


async def _refuse_stale_rows(
    conn: Any, stored: list[dict[str, Any]], admission: Admission | None
) -> None:
    """Inside the commit, refuse rows built from what an erasure removed since their
    read: MemoryErased for a memory of the rows; PeerErased for a verdict linking one."""
    if await conn.fetchval(
        _ERASED,
        [r["org"] for r in stored],
        [r["namespace"] for r in stored],
        [UUID(str(r["memory_id"])) for r in stored],
        settings.pg_erasure_evidence_hours,
    ):
        raise MemoryErased()
    if admission is not None and admission.gap_check is not None:
        linked = [(r["org"], r["namespace"], mid) for r in stored for mid in _links(r)]
        if linked and await conn.fetchval(
            _ERASED,
            [org for org, _, _ in linked],
            [ns for _, ns, _ in linked],
            [mid for _, _, mid in linked],
            settings.pg_erasure_evidence_hours,
        ):
            raise PeerErased()


async def _held_refusal(conn: Any, stored: list[dict[str, Any]]) -> LoomServerError | None:
    """What the refused-value check answers `stored`, returned and not raised: an
    unfinished erasure's 503 or a refused value's 422. The commit raises it once it has
    admitted the rows over their locked heads, so a writer the review rule turns away
    is told that, and nothing of what the namespace refuses."""
    from server.memory.store import refusals

    try:
        await refusals.check_postgres(conn, stored)
    except LoomServerError as refusal:
        return refusal
    return None


def _links(row: Mapping[str, Any]) -> list[UUID]:
    """The memories a verdict linked the row to: its canonical and its conflicts."""
    ids = [str(row.get("duplicate_of") or ""), *(str(i) for i in row.get("conflict_with") or [])]
    return [UUID(i) for i in ids if i]


async def check_policy(conn: Any, generations: Mapping[tuple[str, str], int]) -> None:
    """Hold the admission's policy scopes shared to the commit, and refuse it
    (AdmissionMoved) when one moved since its capture."""
    policy = sorted(generations)
    if policy:
        # Shared with every writer of the scope; `pg.bump_policy` takes it exclusively.
        # The read is its own statement, after the wait.
        await conn.execute(
            f"SELECT pg_advisory_xact_lock_shared({pg.POLICY_LOCK_KEY}) "
            "FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS k(org, scope, n) "
            "ORDER BY k.n",
            [s[0] for s in policy],
            [s[1] for s in policy],
        )
        got = await conn.fetch(
            "SELECT org, scope, generation FROM loom.scope_generations "
            "WHERE (org, scope) IN (SELECT * FROM unnest($1::text[], $2::text[]))",
            [s[0] for s in policy],
            [s[1] for s in policy],
        )
        now = {(g["org"], g["scope"]): int(g["generation"]) for g in got}
        moved = {s: now.get(s, 0) for s in policy if now.get(s, 0) != generations[s]}
        if moved:
            raise AdmissionMoved(moved)


def deleted_decision(row: Mapping[str, Any]) -> bool:
    """A decision row's tombstone, whose record goes once it is visible."""
    return row.get("memory_type") == "decision" and row.get("tombstoned_at") is not None


def _batch_indexes(
    stored: list[dict[str, Any]],
) -> tuple[
    dict[tuple[str, str], int], list[tuple[str, str]], dict[IdentityKey, int], list[IdentityKey]
]:
    per_scope: dict[tuple[str, str], int] = {}
    for r in stored:
        s = (r["org"], r["namespace"])
        per_scope[s] = per_scope.get(s, 0) + 1
    scopes = sorted(per_scope)
    # The newest version of each key is its head; a batch may carry a key twice.
    # Each key's head, as its index in `stored`.
    heads: dict[IdentityKey, int] = {}
    for i, r in enumerate(stored):
        k = identity_key(r)
        if k not in heads or int(r["version"]) >= int(stored[heads[k]]["version"]):
            heads[k] = i
    keys = sorted(heads)
    return per_scope, scopes, heads, keys


def _version_delivery_targets(
    rows: Sequence[Mapping[str, Any]], targets: int | Sequence[int]
) -> list[int]:
    per_row = [targets] * len(rows) if isinstance(targets, int) else list(targets)
    return [
        target | (DECISION_RECORD if deleted_decision(row) else 0)
        for target, row in zip(per_row, rows, strict=True)
    ]


# A commit's judgement: each scope's generation, and each locked head by key.
_Judgement = tuple[dict[tuple[str, str], int], dict[IdentityKey, dict[str, Any]]]


async def _judge(
    conn: Any, scopes: list[tuple[str, str]], keys: list[IdentityKey], *, wait: bool = True
) -> _Judgement:
    """`_JUDGE`: each scope's generation, and the head of each of `keys` that has one,
    decoded, locked in key order by the commit's transaction `conn`. Without `wait`, a
    head another transaction holds raises LockNotAvailableError (`_JUDGE_NOWAIT`)."""
    orgs, names = [s[0] for s in scopes], [s[1] for s in scopes]
    got = await conn.fetch(_JUDGE if wait else _JUDGE_NOWAIT, *_key_arrays(keys), orgs, names)
    judged = dict(zip(scopes, map(int, got[0]["generations"]), strict=True))
    heads = [h for h in got if h["row"] is not None]
    newer = any(h["seq"] > judged.get((h["org"], h["namespace"]), math.inf) for h in heads)
    if newer and len(heads) == len(keys):
        # A head written after the statement's snapshot: read the generations as they
        # are now, under the heads' locks, or the write would miss for it. Not when a key
        # has no head: nothing holds it, and a newer generation could hide its creation.
        generations = await conn.fetchval(_GENERATIONS, orgs, names)
        judged = dict(zip(scopes, map(int, generations), strict=True))
    locked = await _with_keys(conn, heads)
    return judged, {identity_key(h): decode_head(h) for h in locked}


async def _judge_again(
    conn: Any, scopes: list[tuple[str, str]], keys: list[IdentityKey]
) -> tuple[_Judgement, bool]:
    """`_judge` after a write that missed, and whether the try still holds what that write
    locked. It judges holding them, taking no head another transaction holds; when one
    does, it rolls back to the savepoint (`_RETRY`) and waits for that head holding no
    generation row."""
    import asyncpg

    try:
        return await _judge(conn, scopes, keys, wait=False), True
    except asyncpg.exceptions.LockNotAvailableError:
        await conn.execute(_RETRY)
        return await _judge(conn, scopes, keys), False


async def _judge_gap(
    conn: Any,
    scopes: list[tuple[str, str]],
    judged: dict[tuple[str, str], int],
    admission: Admission | None,
) -> None:
    """Refuse a copy whose source moved (HeadMoved), and a commit whose captured
    generation moved over rows its gap check does not clear, through the generations
    judged (AdmissionMoved)."""
    await _refuse_moved_sources(conn, scopes, admission)
    if admission is None:
        return
    moved = {
        s: judged[s]
        for s in scopes
        if s in admission.generations and judged[s] != admission.generations[s]
    }
    if moved and not await _gap_cleared(conn, admission, moved):
        raise AdmissionMoved(moved)


def _numbered(
    stored: list[dict[str, Any]], judged: dict[tuple[str, str], int]
) -> list[tuple[str, str, int]]:
    """Each row's (org, namespace, seq): the next in its namespace after the generation
    judged, in the batch's order."""
    last = dict(judged)
    seqs: list[tuple[str, str, int]] = []
    for r in stored:
        s = (r["org"], r["namespace"])
        last[s] += 1
        seqs.append((s[0], s[1], last[s]))
    return seqs


class _Staging(NamedTuple):
    """A row's search document vectors, as the stage keeps them."""

    model: str
    embedding: bytes
    key_embedding: bytes
    mark: datetime | None  # the document's conflict resolver mark


def _staging(
    stored: list[dict[str, Any]], documents: Sequence[Mapping[str, Any]]
) -> list[_Staging | None]:
    """Each row's staged vectors: its writer's search document at the row's identity and
    version, None for a row with none. A document with no vector (a stub) stages empty
    vectors, which the lanes send as a stub."""
    ident = ("org", "namespace", "agent", "user_id", "session_id", "memory_key")
    by_key = {(*(str(d[c]) for c in ident), int(d["version"])): d for d in documents}
    staged: list[_Staging | None] = []
    for r in stored:
        d = by_key.get((*(str(r[c]) for c in ident), int(r["version"])))
        if d is None:
            staged.append(None)
            continue
        mark = d.get("conflict_checked_at")
        if mark is not None and mark.tzinfo is None:
            mark = mark.replace(tzinfo=UTC)
        staged.append(
            _Staging(
                str(d.get("embedding_model") or ""),
                bfloat16_bytes(d.get("embedding") or []),
                bfloat16_bytes(d.get("memory_key_embedding") or []),
                mark,
            )
        )
    return staged


async def _write(
    conn: Any,
    *,
    judged: dict[tuple[str, str], int],
    per_scope: dict[tuple[str, str], int],
    stored: list[dict[str, Any]],
    sparse: list[dict[str, Any]],
    audits: Sequence[Mapping[str, Any]],
    heads: dict[IdentityKey, int],
    keys: list[IdentityKey],
    seqs: list[tuple[str, str, int]],
    owed: list[int],
    live_change: dict[str, tuple[int, IdentityKey]],
    request_id: str,
    due_s: float,
    token: int,
    idempotency: tuple[str, str, int] | None,
    staged: list[_Staging | None],
) -> bool:
    """`_WRITE`: whether it wrote, every generation still the one judged. Raises
    IdempotencyFenced when the idempotency key moved to another request, and
    QUOTA_EXCEEDED for an org it would take past its limit (`usage_counts.settle`)."""
    scopes = list(judged)
    head_rows = [stored[heads[k]] for k in keys]
    slim = [slim_row(r) for r in stored]
    org, key_hash, key_token = idempotency if idempotency is not None else (None, None, None)
    args = _WriteArgs(
        scope_orgs=[s[0] for s in scopes],
        scopes=[s[1] for s in scopes],
        judged=[judged[s] for s in scopes],
        advances=[per_scope[s] for s in scopes],
        head_orgs=[r["org"] for r in head_rows],
        head_namespaces=[r["namespace"] for r in head_rows],
        head_agents=[r["agent"] for r in head_rows],
        head_user_ids=[r["user_id"] for r in head_rows],
        head_session_ids=[r["session_id"] for r in head_rows],
        head_keys=[r["memory_key"] for r in head_rows],
        head_memory_ids=[UUID(str(r["memory_id"])) for r in head_rows],
        head_versions=[int(r["version"]) for r in head_rows],
        head_seqs=[seqs[heads[k]][2] for k in keys],
        head_hashes=[str(r.get("content_sha256") or "") for r in head_rows],
        head_rows=[slim[heads[k]] for k in keys],
        orgs=[q[0] for q in seqs],
        namespaces=[q[1] for q in seqs],
        seqs=[q[2] for q in seqs],
        user_ids=[str(r["user_id"]) for r in stored],
        memory_ids=[UUID(str(r["memory_id"])) for r in stored],
        versions=[int(r["version"]) for r in stored],
        hashes=[str(r.get("content_sha256") or "") for r in stored],
        actors=[str(r.get("actor") or "") for r in stored],
        source_classes=[str(r.get("source_class") or "") for r in stored],
        request_ids=[request_id] * len(stored),
        rows=sparse,
        audits=[encode_audit(a) for a in audits],
        targets=owed,
        due_s=due_s,
        idempotency_org=org,
        key_hash=key_hash,
        lease_token=key_token,
        committed=[[q[0], q[1], q[2]] for q in seqs],
        agents=[str(r["agent"]) for r in stored],
        session_ids=[str(r["session_id"]) for r in stored],
        memory_keys=[str(r["memory_key"]) for r in stored],
        journal_rows=slim,
        stage_models=[s.model if s else None for s in staged],
        stage_embeddings=[s.embedding if s else None for s in staged],
        stage_key_embeddings=[s.key_embedding if s else None for s in staged],
        stage_marks=[s.mark if s else None for s in staged],
        delivery_token=token,
    )
    usage = usage_counts.apply_args(
        org_quota.MEMORIES,
        {o: (delta, "/".join(first)) for o, (delta, first) in live_change.items()},
    )
    answers = await conn.fetch(_WRITE, *args, *usage)
    if not answers[0]["written"]:
        return False
    if idempotency is not None and not answers[0]["idempotency_held"]:
        raise IdempotencyFenced()
    usage_counts.settle(org_quota.MEMORIES, [a for a in answers if a["org"] is not None])
    return True


def _checked_keys(keys: list[IdentityKey], admission: Admission | None) -> list[IdentityKey]:
    """The written keys and the admission's guard heads, each head locked once."""
    if admission is None or not admission.head_keys:
        return keys
    return sorted(set(keys) | set(admission.head_keys))


async def commit_versions(
    rows: Sequence[Mapping[str, Any]],
    audits: Sequence[Mapping[str, Any]],
    *,
    writer: str,
    rules: Rules,
    targets: int | Sequence[int] = MEMORY_ROW | AUDIT_ROW,
    admission: Admission | None = None,
    request_id: str = "",
    idempotency: tuple[str, str, int] | None = None,
    documents: Sequence[Mapping[str, Any]] = (),
    follow_ups: bool = False,
    refuse_values: bool = False,
) -> Committed:
    """Commit `rows` (full loom.memory version rows): heads, revisions with
    `audits[i]` (row i's hash-only loom.audit_log row), their journal rows, the vectors
    of their writer's search `documents` (the stage), deliveries (`targets`: one for
    every row, or row i's; a deleted decision's also owes DECISION_RECORD) and the
    idempotency key's committed state, in one transaction.

    The deliveries are unsent (`UNSENT_TOKEN`) and due `DUE_AFTER_S` later, for the
    publication lanes. With `follow_ups` the writer makes ClickHouse writes of its own
    under the commit's lease (`Committed.deadline`): it holds the deliveries for
    LOOM_PG_PUBLISH_LEASE_SECONDS as their first holder (`FIRST_TOKEN`), and hands them
    over when it is done (`hand_over`). Raises AdmissionMoved when
    a generation the admission captured has moved over rows its gap check does not clear,
    and AdmissionContendedError when commits keep landing in the rows' namespaces between
    its judgement and its write past LOOM_PG_ADMISSION_DEADLINE_MS; the admission's
    `recheck` raises whatever refusal the head at commit calls for. `writer` and `rules`:
    who the request writes as and the review rules read for the rows' namespaces before
    this call, which the admission judges under each head's lock
    (`review_policy.enforce_policy`). What the refused-value check answers is raised
    after the admission (`_held_refusal`)."""
    started = time.monotonic()
    stored = [encode_row(r) for r in rows]
    if any(r["namespace"] in POLICY_SCOPE_NAMES for r in stored):
        # A namespace's generation shares its key with the policy generations.
        raise ValidationError("'*' and '' are not namespace names")
    sparse = [sparse_row(r) for r in stored]
    per_row = _version_delivery_targets(stored, targets)
    per_scope, scopes, heads, keys = _batch_indexes(stored)
    check_keys = _checked_keys(keys, admission)
    # Before the transaction: no row lock is held across the read of the suites. The
    # commit takes no client, so the process's own reads them.
    required = await suite_gate.read(stored, None)
    async with pg.transaction() as conn:
        from server.memory.store import refusals

        # It also bounds this transaction's later lock waits.
        await refusals.lock_postgres(conn, stored, forgetting=refuse_values)
        if admission is not None:
            await check_policy(
                conn, {s: g for s, g in admission.generations.items() if s not in per_scope}
            )
        # The refusal locks taken above order these reads (storage-authority.md, "The
        # write path"); no generation row is locked yet.
        await _refuse_stale_rows(conn, stored, admission)
        refused = await _held_refusal(conn, stored)
        recheck = admission.recheck if admission is not None else None
        due_s = float(settings.pg_publish_lease_seconds) if follow_ups else DUE_AFTER_S
        staged = _staging(stored, documents)
        # What a try rolls back to (`_RETRY`) to let go of every head and generation row
        # it locked, so that the next takes them in the lock order, heads first.
        await conn.execute(_SAVEPOINT)
        kept = False  # whether this try holds what the last try's write locked
        while True:
            # Judge: the generations, read with no row lock, and each checked key's head,
            # locked, without waiting while the commit holds its locks (`_judge_again`):
            # checked against what the write read, and a row not embedded over one that
            # was owes its vectors' retirement (`_replaces_vectors`).
            if kept:
                (judged, current), kept = await _judge_again(conn, scopes, check_keys)
            else:
                judged, current = await _judge(conn, scopes, check_keys)
            admit(stored, current, writer=writer, rules=rules, suite=required)
            if refused is not None:
                # After the admission, as `checked_write` orders them: the review rule
                # first. A commit that holds a refusal writes nothing.
                raise refused
            owed = list(per_row)
            for k in check_keys:
                head = current.get(k)
                if recheck is not None:
                    recheck(k, head)
                if k in heads and _replaces_vectors(stored[heads[k]], head):
                    owed[heads[k]] |= OLD_VECTORS
            if refuse_values and not kept:  # a kept try holds the last one's records
                await refusals.record_postgres(conn, stored)
            await _judge_gap(conn, scopes, judged, admission)
            seqs = _numbered(stored, judged)
            first = [s for s in scopes if not judged[s]]
            if first:
                await conn.execute(_NEW_SCOPES, [s[0] for s in first], [s[1] for s in first])
            if await _write(
                conn,
                judged=judged,
                per_scope=per_scope,
                stored=stored,
                sparse=sparse,
                audits=audits,
                heads=heads,
                keys=keys,
                seqs=seqs,
                owed=owed,
                live_change=_live_change(stored, heads, keys, current),
                request_id=request_id,
                due_s=due_s,
                token=FIRST_TOKEN if follow_ups else UNSENT_TOKEN,
                idempotency=idempotency,
                staged=staged,
            ):
                break
            # A commit landed in a namespace since the judgement: judge again, within the
            # admission deadline.
            if time.monotonic() - started >= settings.pg_admission_deadline_ms / 1000:
                raise AdmissionContendedError(
                    "commits to this namespace kept landing during this commit"
                )
            # A write that missed keeps what it locked, the generation row too when it
            # waited for it, so a commit of one namespace judges again holding them,
            # taking no head another transaction holds: its next write then lands. A
            # batch of several namespaces lets go, since holding one row while waiting
            # for another could deadlock.
            kept = len(scopes) == 1
            if not kept:
                await conn.execute(_RETRY)
    return Committed(
        rows=[decode_row(r) for r in stored],
        audits=[dict(a) for a in audits],
        seqs=seqs,
        targets=owed,
        deadline=lease_deadline(settings.pg_publish_lease_seconds, started),
    )


def _live_change(
    stored: list[dict[str, Any]],
    heads: dict[IdentityKey, int],
    keys: list[IdentityKey],
    current: dict[IdentityKey, dict[str, Any]],
) -> dict[str, tuple[int, IdentityKey]]:
    """org → (how many more live heads `_WRITE` leaves it, its first key): a row
    written live over no head or a tombstone adds one, a tombstone over a live head takes
    one away, and a row below its head's version writes nothing."""
    change: dict[str, tuple[int, IdentityKey]] = {}
    for k in keys:
        row, head = stored[heads[k]], current.get(k)
        if head is not None and int(row["version"]) < int(head["version"]):
            continue
        was_live = head is not None and head.get("tombstoned_at") is None
        delta = int(row.get("tombstoned_at") is None) - int(was_live)
        if delta:
            total, first = change.get(k[0], (0, k))
            change[k[0]] = (total + delta, first)
    return change


def _replaces_vectors(row: dict[str, Any], head: dict[str, Any] | None) -> bool:
    """Whether `row`, not embedded, replaces a live head that was: its commit owes the
    retirement of that head's vectors, whatever version the write read."""
    if head is None or head.get("tombstoned_at") is not None:
        return False
    return not embedded(row) and embedded(head)


def embedded(row: Mapping[str, Any]) -> bool:
    """Whether a stored row gets a search document (`is_embedded`): a redacted one serves
    none, so one written over an embedded head owes its vectors' retirement too."""
    if row.get("redacted_at") is not None:
        return False
    return is_embedded(str(row.get("memory_type")), str(row.get("sensitivity") or ""))


def newer_copy(head: Mapping[str, Any], row: Mapping[str, Any]) -> bool:
    """Whether `head` is a newer copy of `row` (a pin, a touch, a status): live, embedded
    (`embedded`, which a redacted row is not: a redaction keeps the hash) and of the same
    content by hash, so `row`'s search document serves it. It is another commit than `row`'s: a
    publisher reads it again durably before sending it."""
    return (
        int(head["version"]) > int(row["version"])
        and head.get("tombstoned_at") is None
        and embedded(head)
        and is_content_hash(str(head.get("content_sha256") or ""))
        and head.get("content_sha256") == row.get("content_sha256")
    )


async def complete(
    seqs: Sequence[tuple[str, str, int]], done: int, *, tokens: Sequence[int] | int
) -> None:
    """Clear `done` from these deliveries, each held under its token (one for all, or
    one per seq); a delivery whose last target clears is deleted. A delivery a newer
    holder took (another token) is left to it. On a replicated ClickHouse each searched
    target cleared leaves its unconfirmed marker in the same transaction
    (`server.core.unconfirmed`); a search document's names the model it was built with,
    so its clear goes through `complete_each`.

    A delivery its holder took over from another sender (a token past `FIRST_TOKEN`) is
    not deleted at once: the holder it replaced may still have an insert in flight. It
    stays settled, its lease ending now, and the retention worker sweeps it once that
    sender is waited out (`sweep_settled`)."""
    if not seqs:
        return
    mark = done & await _marked()
    async with pg.transaction() as conn:
        searchable = await _complete_in(conn, seqs, done, tokens, mark=mark)
    _record_lags(searchable)


class Clear(NamedTuple):
    """Targets `done` cleared from one delivery held under `token` (a writer's own lease,
    `FIRST_TOKEN`, unless named); `confirmed`, the targets of them whose clear leaves no
    marker (`complete`); `model`, the embedding model of the search document it clears,
    which that document's marker names."""

    seq: tuple[str, str, int]
    done: int
    token: int = FIRST_TOKEN
    confirmed: int = 0
    model: str = ""


async def complete_each(clears: Sequence[Clear]) -> None:
    """`complete` for deliveries that each clear their own targets, in one transaction:
    all locked first, in seq order, as every holder locks them, then each group of the
    same targets cleared."""
    if not clears:
        return
    marked = await _marked()
    groups: dict[tuple[int, int], list[Clear]] = {}
    for c in clears:
        groups.setdefault((c.done, c.done & marked & ~c.confirmed), []).append(c)
    searchable: list[tuple[float, bool]] = []
    async with pg.transaction() as conn:
        await _lock_held(conn, _held_keys([c.seq for c in clears], [c.token for c in clears]))
        for (done, mark), group in groups.items():
            searchable += await _complete_in(
                conn,
                [c.seq for c in group],
                done,
                [c.token for c in group],
                mark=mark,
                models=[c.model for c in group],
            )
    _record_lags(searchable)


async def _marked() -> int:
    """The targets whose clear leaves an unconfirmed marker: the searched ones on a
    replicated ClickHouse, none on one server."""
    return SEARCHED if await unconfirmed.listing() is not None else 0


async def hand_over(seqs: Sequence[tuple[str, str, int]], *, returned: bool) -> None:
    """End the lease a writer with follow-ups holds (`FIRST_TOKEN`) on these deliveries
    once its follow-ups are done: the lanes, or an admission waiting on them, take them
    at once. The writer sends none of their memory or audit rows. `returned`: every
    follow-up returned, so no insert of the writer's can still land, and the lease ends
    the insert bound ago: the lane that takes them sends their audit rows at once
    (`pg_delivery._publish`), and a redaction waits nothing for the writer. Otherwise it
    ends now, and the writer's inserts that may still land are waited out."""
    if not seqs:
        return
    await pg.execute(
        "UPDATE loom.memory_deliveries d "
        "SET lease_until = LEAST(d.lease_until, now() - make_interval(secs => $5)) "
        f"FROM {_HELD_LIST} WHERE {_HELD_MATCH} AND NOT d.settled",
        *_held_keys(seqs, FIRST_TOKEN),
        pg.insert_bound_s() if returned else 0.0,
    )


# The claims ($1..$4: org, namespace, seq, token) and the delivery each holds under its
# token.
_HELD_LIST = (
    "unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[]) AS k(org, namespace, seq, token)"
)
_HELD_MATCH = "(d.org, d.namespace, d.seq, d.lease_token) = (k.org, k.namespace, k.seq, k.token)"


# A completion that delivers a revision more than this long after its commit stamps its
# `delivered_at`; one within it leaves the journal untouched, and the payload clearing
# pass counts such a revision delivered this long after `committed_at`
# (`010_revision_delivered_at.sql`).
# not a setting: unstamped revisions are judged by it, so a change breaks the stored bound
LATE_DELIVERY_S = 15 * 60.0
# The `last_error` of a delivery parked because it points at no journal row: its revision's
# payload was cleared before the upgrade that started the journal, and the revision was no
# longer its key's head then (`point_old_deliveries`).
PAYLOAD_CLEARED = "payload cleared, nothing to send"
# The journal row a claimed delivery `due` points at: the row it sends, its typed columns
# and payload's row as one object for `decode_head`, and its audit row.
_SENT = (
    "SELECT jsonb_build_object("
    + ", ".join(f"'{col}', j.{col}" for col in TYPED_HEAD_FIELDS)
    + ", 'row', j.payload->'row') AS sent, j.payload->'audit' AS audit, "
    f"{key_sql('j')} AS content_key, j.memory_id, j.version, j.content_sha256 "
    "FROM loom.memory_journal j WHERE (j.org, j.namespace, j.seq, j.committed_at) = "
    "(due.org, due.namespace, due.seq, due.committed_at)"
)
# The staged vectors of the revisions `emptied` (org, namespace, seq, committed_at: the
# journal row each delivery pointed at), published with them, then those revisions
# delivered late ($6: LATE_DELIVERY_S) stamped at this statement's time.
_STAMP_LATE = (
    ", unstaged AS (DELETE FROM loom.memory_vector_stage v USING emptied d "
    f"JOIN loom.memory_journal j ON {_POINTED} "
    "WHERE (v.org, v.namespace, v.memory_id, v.version) = "
    "(j.org, j.namespace, j.memory_id, j.version)) "
    "UPDATE loom.memory_revisions r SET delivered_at = statement_timestamp() FROM emptied e "
    "WHERE (r.org, r.namespace, r.seq) = (e.org, e.namespace, e.seq) "
    "AND r.committed_at < statement_timestamp() - make_interval(secs => $6)"
)


async def _lock_held(conn: Any, keys: tuple[list[Any], ...]) -> None:
    """Lock the deliveries these claims still hold, in seq order: a second completer of
    one (a row and its search document landing apart) waits, then reads what is left."""
    await conn.execute(
        f"SELECT 1 FROM loom.memory_deliveries d, {_HELD_LIST} WHERE {_HELD_MATCH} "
        "ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d",
        *keys,
    )


def _held_keys(
    seqs: Sequence[tuple[str, str, int]], tokens: Sequence[int] | int
) -> tuple[list[Any], ...]:
    held = [tokens] * len(seqs) if isinstance(tokens, int) else list(tokens)
    return [q[0] for q in seqs], [q[1] for q in seqs], [q[2] for q in seqs], held


async def _complete_in(
    conn: Any,
    seqs: Sequence[tuple[str, str, int]],
    done: int,
    tokens: Sequence[int] | int,
    *,
    mark: int = 0,
    models: Sequence[str] = (),
) -> list[tuple[float, bool]]:
    """`complete` in the caller's transaction, the deliveries locked first (a lock the
    transaction already holds is taken again at no cost), each target of `mark` a
    delivery still owed leaving its unconfirmed marker; a search document's names its
    model, one per seq in `models`. Returns, for each revision whose last search target
    this cleared, its projection lag and whether it was redelivered: the caller records
    them once the transaction commits."""
    keys = _held_keys(seqs, tokens)
    # `_lock_held`'s lock, with what is left of each delivery and the milliseconds since
    # its revision's commit on Postgres's clock.
    locked = await conn.fetch(
        "SELECT d.org, d.namespace, d.seq, d.committed_at, d.targets, d.lease_token, "
        "extract(epoch FROM clock_timestamp() - d.committed_at) * 1000 AS lag_ms "
        f"FROM loom.memory_deliveries d, {_HELD_LIST} "
        f"WHERE {_HELD_MATCH} ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d",
        *keys,
    )
    # Deleted when nothing is left, else updated: one dead row per delivery, not two. A
    # delivery cleared takes its staged vectors with it, and the revision a completion
    # delivers late gets its `delivered_at` (`_STAMP_LATE`).
    await conn.execute(
        "WITH emptied AS ("
        f"DELETE FROM loom.memory_deliveries d USING {_HELD_LIST} WHERE {_HELD_MATCH} "
        f"AND d.targets & ~$5::smallint = 0 AND d.lease_token <= {FIRST_TOKEN} "
        f"RETURNING d.org, d.namespace, d.seq, d.committed_at) {_STAMP_LATE}",
        *keys,
        done,
        LATE_DELIVERY_S,
    )
    await conn.execute(
        "WITH settled AS ("
        "UPDATE loom.memory_deliveries d SET targets = d.targets & ~$5::smallint, "
        "lease_until = CASE WHEN d.targets & ~$5::smallint = 0 THEN now() "
        f"ELSE d.lease_until END FROM {_HELD_LIST} WHERE {_HELD_MATCH} "
        # No dead row for a delivery that owed none of them.
        "AND d.targets & $5::smallint <> 0 "
        "RETURNING d.org, d.namespace, d.seq, d.committed_at, d.targets), "
        "emptied AS (SELECT org, namespace, seq, committed_at FROM settled WHERE targets = 0) "
        f"{_STAMP_LATE}",
        *keys,
        done,
        LATE_DELIVERY_S,
    )
    # A searched target cleared: the namespace's write stamp is raised before the commit.
    cleared = {(r["org"], r["namespace"]) for r in locked if int(r["targets"]) & done & SEARCHED}
    if cleared and not write_stamps.note(cleared):
        raise RuntimeError("a searched delivery was cleared outside pg.transaction()")
    marked = [r for r in locked if int(r["targets"]) & mark]
    if marked:
        model_of = dict(zip(seqs, models, strict=True)) if models else {}
        named = [model_of.get((r["org"], r["namespace"], r["seq"]), "") for r in marked]
        unnamed = [r for r, m in zip(marked, named, strict=True) if not m]
        if any(int(r["targets"]) & mark & SEARCH_DOC for r in unnamed):
            raise ValueError("a search document's marker names no embedding model")
        await conn.execute(
            _mark_sql(),
            [r["org"] for r in marked],
            [r["namespace"] for r in marked],
            [r["seq"] for r in marked],
            [r["committed_at"] for r in marked],
            [int(r["targets"]) & mark for r in marked],
            named,
        )
    searchable = []
    for r in locked:  # a revision whose last search target this cleared
        owed = int(r["targets"])
        if owed & SEARCHED and not owed & ~done & SEARCHED:
            searchable.append((float(r["lag_ms"]), int(r["lease_token"]) > FIRST_TOKEN))
    return searchable


def _record_lags(searchable: Sequence[tuple[float, bool]]) -> None:
    for lag_ms, redelivered in searchable:
        pg_pipeline.record_projection_lag(lag_ms, redelivered=redelivered)


@dataclass(frozen=True)
class Staged:
    """The vectors a writer staged for a version (`loom.memory_vector_stage`)."""

    embedding_model: str
    embedding: list[float]  # empty: the writer's document was a stub
    key_embedding: list[float]
    mark: datetime | None = None  # the document's conflict resolver mark


def bfloat16_floats(raw: bytes) -> list[float]:
    """Little-endian BFloat16 values, as the stage stores them, as floats: each is the
    upper half of a float32."""
    halves = np.frombuffer(raw, dtype="<u2").astype("<u4") << 16
    return list(halves.view("<f4").tolist())


@dataclass(frozen=True)
class Claimed:
    org: str
    namespace: str
    seq: int
    targets: int
    lease_token: int
    attempts: int
    row: dict[str, Any]
    audit: dict[str, Any]
    deadline: float
    # Taken over from a publish that stopped the process: published on its own.
    taken_over: bool = False
    # Seconds from the claim to the last moment the holder it replaced may send (its
    # lease, or its fence when later; negative: passed).
    replaced_lease_s: float = -math.inf
    # A send of it had no outcome, or an attempt was counted: sent apart from the rest.
    suspect: bool = False
    # A suspect that had no outcome again while other inserts landed: sent alone.
    isolate: bool = False
    # Its sends as a suspect that had no outcome while other inserts landed.
    silent_sends: int = 0
    # The vectors its writer staged for its version, when it did.
    staged: Staged | None = None
    # Seconds since its revision's commit, at the claim.
    age_s: float = 0.0


async def claim_due(
    limit: int,
    *,
    refused: Sequence[str],
    scope: tuple[str, str] | None = None,
    seqs: Sequence[int] | None = None,
    alone: int | None = None,
) -> list[Claimed]:
    """Take up to `limit` deliveries to send together whose lease ran out and, on top, up
    to `alone` to send alone (isolated, or taken over from a publish that stopped) among
    the oldest `limit` due; `alone` None takes all of those, up to twice `limit` in all.
    Oldest first, under a new lease token each, skipping locked and parked ones and those
    of the `refused` orgs and of deleted ones (`org_registry.work_refused`); one out of
    attempts is parked here or comes back for its stub, and one whose revision's payload
    was cleared sends its head's row, or is parked here when the revision is no longer
    the head (storage-authority.md, "Delivery"). `scope`: only those of one (org,
    namespace), in journal order, and of `seqs` alone when given (`seqs` needs a
    `scope`)."""
    started = time.monotonic()
    args: list[Any] = [
        limit,
        float(settings.pg_publish_lease_seconds),
        settings.pg_delivery_max_attempts,
        list(refused),
    ]
    taken = org_registry.pg_refused_sql("d.org", 4)
    if scope is None:
        # Any delivery still owing a target; one out of attempts is parked here or comes
        # back for its stub (`pg_delivery._last_attempt`).
        where = f"d.lease_until < now() AND NOT d.settled AND {taken}"
        order = "lease_until"
    else:
        # `lease_until < now()` already leaves parked rows out, but only the spelled-out
        # predicate lets the planner read the namespace through memory_deliveries_owed.
        where = (
            f"d.lease_until < now() AND {_OWED_DELIVERY} AND d.org = $5 AND d.namespace = $6 "
            f"AND {taken}"
        )
        order = "seq"
        args += list(scope)
        if seqs is not None:
            args.append(list(seqs))
            where += f" AND d.seq = ANY(${len(args)}::bigint[])"
    args.append(alone)
    # An unsent delivery replaces no sender: its commit sends nothing.
    replaced = (
        f"CASE WHEN lease_token = {UNSENT_TOKEN} THEN '-Infinity'::float8 "
        f"ELSE {pg.LEASE_LEFT_S} END"
    )
    columns = (
        f"org, namespace, seq, committed_at, held, {order} AS claim_order, "
        f"{replaced} AS replaced_lease_s, attempts + held::int >= $3 "
        f"AND (targets & {SEARCHED} <> {SEARCH_DOC} OR (held AND attempts >= $3)) AS parks"
    )
    # The alone ones are looked for only up to the newest of the oldest `limit` due, so a
    # backlog with none of them is not read to its end.
    rows = await pg.fetch(
        f"""
        WITH together AS (
            SELECT {columns} FROM loom.memory_deliveries d
            WHERE {where} AND NOT d.isolate AND NOT d.held
            ORDER BY {order}
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        ), alone AS (
            SELECT {columns} FROM loom.memory_deliveries d
            WHERE {where} AND (d.isolate OR d.held)
              AND d.{order} <= (SELECT max(w.{order}) FROM (
                  SELECT d.{order} FROM loom.memory_deliveries d
                  WHERE {where} ORDER BY d.{order} LIMIT $1) w)
            ORDER BY {order}
            LIMIT ${len(args)}
            FOR UPDATE SKIP LOCKED
        ), due AS (SELECT * FROM together UNION ALL SELECT * FROM alone)
        , claimed AS (
        UPDATE loom.memory_deliveries d
        SET lease_token = d.lease_token + 1,
            attempts = d.attempts + d.held::int,
            held = false,
            -- Parked: the last holder's send may still land within its lease. A delivery
            -- that points at no journal row has nothing to send: parked, with that reason.
            fenced_until = CASE WHEN due.parks OR s.sent IS NULL
                                THEN GREATEST(d.fenced_until, d.lease_until)
                                ELSE d.fenced_until END,
            lease_until = CASE WHEN due.parks OR s.sent IS NULL
                               THEN 'infinity'::timestamptz
                               ELSE now() + make_interval(secs => $2) END,
            last_error = CASE WHEN s.sent IS NULL THEN '{PAYLOAD_CLEARED}'
                              WHEN d.held THEN 'stopped mid-publish' ELSE d.last_error END
        FROM due LEFT JOIN LATERAL ({_SENT}) s ON true
        LEFT JOIN LATERAL ({_STAGED}) st ON true
        WHERE (d.org, d.namespace, d.seq) = (due.org, due.namespace, due.seq)
        RETURNING d.org, d.namespace, d.seq, d.targets, d.lease_token, d.attempts,
                  due.parks OR s.sent IS NULL AS parked, due.held AS taken_over,
                  s.sent AS row, s.content_key, s.audit,
                  due.claim_order, due.replaced_lease_s,
                  d.fenced_until IS NOT NULL OR d.attempts > 0 AS suspect, d.isolate,
                  d.silent_sends, st.agent AS staged_agent, st.user_id AS staged_user_id,
                  st.session_id AS staged_session_id, st.embedding_model, st.embedding,
                  st.key_embedding, st.conflict_checked_at,
                  extract(epoch FROM now() - d.committed_at) AS age_s
        )
        -- An UPDATE returns its rows in no order: the claims come back in the order taken.
        SELECT * FROM claimed ORDER BY claim_order, org, namespace, seq
        """,
        *args,
    )
    for r in rows:
        if r["parked"] and r["row"] is None:
            log.error(
                "pg_delivery: %s/%s seq %s parked: %s",
                r["org"],
                r["namespace"],
                r["seq"],
                PAYLOAD_CLEARED,
            )
        elif r["parked"]:
            log.error(
                "pg_delivery: %s/%s seq %s parked after %s attempts%s",
                r["org"],
                r["namespace"],
                r["seq"],
                r["attempts"],
                ", the last a publish that stopped the worker" if r["taken_over"] else "",
            )
    deadline = lease_deadline(settings.pg_publish_lease_seconds, started)
    return [_claimed(r, deadline) for r in rows if not r["parked"]]


def _claimed(r: Mapping[str, Any], deadline: float) -> Claimed:
    """One claim of `claim_due` from its returned row."""
    # `_SENT`: the journal row's typed columns and payload row in one object.
    row = decode_head({**r["row"], "content_key": r["content_key"]})
    return Claimed(
        org=r["org"],
        namespace=r["namespace"],
        seq=int(r["seq"]),
        targets=int(r["targets"]),
        lease_token=int(r["lease_token"]),
        attempts=int(r["attempts"]),
        row=row,
        audit=decode_audit(r["audit"]),
        deadline=deadline,
        taken_over=bool(r["taken_over"]),
        replaced_lease_s=float(r["replaced_lease_s"]),
        suspect=bool(r["suspect"]),
        isolate=bool(r["isolate"]),
        silent_sends=int(r["silent_sends"]),
        staged=_staged(r, row),
        age_s=float(r["age_s"]),
    )


# A claimed delivery's staged vectors: the stage row of the version and content of the
# journal row it sends (`_SENT`, aliased `s`).
_STAGED = (
    "SELECT v.agent, v.user_id, v.session_id, v.embedding_model, v.embedding, v.key_embedding, "
    "v.conflict_checked_at "
    "FROM loom.memory_vector_stage v WHERE (v.org, v.namespace, v.memory_id, v.version) = "
    "(due.org, due.namespace, s.memory_id, s.version) AND v.content_sha256 = s.content_sha256"
)


def _staged(r: Mapping[str, Any], row: Mapping[str, Any]) -> Staged | None:
    """The claim's staged vectors, unless it has none or they were staged under another
    identity than its row's; never for a redacted row, whose staged vectors were built
    from the text the redaction removed."""
    if r["embedding"] is None or row.get("redacted_at") is not None:
        return None
    staged_as = (r["staged_agent"], r["staged_user_id"], r["staged_session_id"])
    if staged_as != (row.get("agent"), row.get("user_id"), row.get("session_id")):
        return None
    return Staged(
        str(r["embedding_model"]),
        bfloat16_floats(bytes(r["embedding"])),
        bfloat16_floats(bytes(r["key_embedding"])),
        r["conflict_checked_at"],
    )


async def defer_audits(claims: Sequence[Claimed], bound_s: float) -> None:
    """Move these claims' audit rows to the outbox, each due `bound_s` past the lease its
    claim replaced (until then the replaced holder's own insert of it may still land, which
    the outbox's read then finds), and clear their AUDIT_ROW, in one transaction."""
    seqs = [(c.org, c.namespace, c.seq) for c in claims]
    keys = _held_keys(seqs, [c.lease_token for c in claims])
    async with pg.transaction() as conn:
        # Locked before they are read, so a fence (a new token) cannot fall between the
        # move and the clear: only a delivery the claim still holds moves.
        await _lock_held(conn, keys)
        await conn.execute(
            "INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at) "
            "SELECT j.org, j.namespace, j.payload->'audit'->>'row_hash', j.payload->'audit', "
            "  now() + make_interval(secs => greatest(k.wait, 0)) "
            "FROM unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::float8[]) "
            "  AS k(org, namespace, seq, token, wait) "
            f"JOIN loom.memory_deliveries d ON {_HELD_MATCH} "
            f"JOIN loom.memory_journal j ON {_POINTED} "
            "ON CONFLICT DO NOTHING",
            *keys,
            [c.replaced_lease_s + bound_s for c in claims],
        )
        await _complete_in(conn, seqs, AUDIT_ROW, [c.lease_token for c in claims])


# The deliveries ($1..$4: org, namespace, seq, lease token) a claimer still holds under
# their tokens, locked by seq as a commit, a redaction and an erasure lock them.
_MINE = (
    "WITH mine AS ("
    "  SELECT d.org, d.namespace, d.seq, d.targets FROM loom.memory_deliveries d "
    "  JOIN unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[]) "
    "    AS k(org, namespace, seq, token) "
    "    ON (d.org, d.namespace, d.seq, d.lease_token) = (k.org, k.namespace, k.seq, k.token) "
    "  WHERE {where} "
    "  ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d) "
)


async def release(claims: Sequence[Claimed]) -> None:
    """Forget that these claims' publishes started (a pass that stopped, or one cut
    short): taken over again, they count no attempt. Their leases run out as they are,
    since an insert may still be in flight. A settled or taken-over one is left alone."""
    if not claims:
        return
    await pg.execute(
        _MINE.format(where="d.held AND NOT d.settled")
        + "UPDATE loom.memory_deliveries d SET held = false "
        "FROM mine WHERE (d.org, d.namespace, d.seq) = (mine.org, mine.namespace, mine.seq)",
        [c.org for c in claims],
        [c.namespace for c in claims],
        [c.seq for c in claims],
        [c.lease_token for c in claims],
    )


# The `last_error` of an attempt counted on a send of the row alone that had no outcome
# while other inserts landed (`release_unanswered`).
UNANSWERED_ALONE = "no answer to a send of this row alone while other inserts landed"


async def hold_back(claims: Sequence[Claimed], *, started: bool = False) -> None:
    """Hand back claims a pass has no send out for, due again in 0.2 s, uncounted: ones it
    sent nothing for, or with `started` ones whose publish started and is still `held`, as a
    refused send's claims waiting for their split, with no outcome recorded. A settled or
    taken-over one is left alone, and with `started` one no longer held: its outcome
    recorded, or handed back after a silent send (`release_unanswered`)."""
    if not claims:
        return
    where = "d.held AND NOT d.settled" if started else "NOT d.settled"
    await pg.execute(
        _MINE.format(where=where) + "UPDATE loom.memory_deliveries d SET held = false, "
        "lease_until = now() + make_interval(secs => 0.2) "
        "FROM mine WHERE (d.org, d.namespace, d.seq) = (mine.org, mine.namespace, mine.seq)",
        [c.org for c in claims],
        [c.namespace for c in claims],
        [c.seq for c in claims],
        [c.lease_token for c in claims],
    )


async def release_unanswered(
    claims: Sequence[Claimed],
    *,
    isolate: Sequence[bool],
    silent: Sequence[bool],
    counted: Sequence[bool],
) -> None:
    """Hand these claims back after a send with no outcome. Each may still land until its
    claim's lease ends, which becomes its fence (`fenced_until`, what an erasure, a
    redaction and the next claim's audit deferral wait out), and is due again a quarter
    of its age later, 0.2 s to 5 s, or in 0.2 s when its attempt is `counted`. `isolate`:
    sent alone from now on; `silent`: one more of its `silent_sends`. A settled or
    taken-over one is left alone."""
    if not claims:
        return
    await pg.execute(
        "WITH mine AS ("
        "  SELECT d.org, d.namespace, d.seq, k.isolate, k.silent, k.counted, "
        "    extract(epoch FROM now() - d.committed_at) AS age "
        "  FROM loom.memory_deliveries d "
        "  JOIN unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::bool[], "
        "    $6::bool[], $7::bool[]) AS k(org, namespace, seq, token, isolate, silent, counted) "
        "    ON (d.org, d.namespace, d.seq, d.lease_token) = (k.org, k.namespace, k.seq, k.token) "
        "  WHERE NOT d.settled "
        "  ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d) "
        "UPDATE loom.memory_deliveries d SET held = false, "
        "fenced_until = GREATEST(d.fenced_until, d.lease_until), "
        "lease_until = now() + make_interval(secs => CASE WHEN mine.counted "
        "  THEN 0.2 ELSE LEAST(5, GREATEST(0.2, 0.25 * mine.age)) END), "
        "isolate = d.isolate OR mine.isolate, silent_sends = d.silent_sends + mine.silent::int, "
        "attempts = d.attempts + mine.counted::int, "
        "last_error = CASE WHEN mine.counted THEN $8 ELSE d.last_error END "
        "FROM mine WHERE (d.org, d.namespace, d.seq) = (mine.org, mine.namespace, mine.seq)",
        [c.org for c in claims],
        [c.namespace for c in claims],
        [c.seq for c in claims],
        [c.lease_token for c in claims],
        list(isolate),
        list(silent),
        list(counted),
        UNANSWERED_ALONE,
    )


async def renew(claims: Sequence[Claimed]) -> list[Claimed]:
    """These claims with a full lease again, under their own tokens, just before their
    publish, and with what they still owe: the ones still owing a target (another holder
    may have taken one over, an erasure deleted it, or a redaction fenced it). Marks their
    publishes started (`held`) until an outcome is recorded or they are released. Locked
    by seq, as a commit, a redaction and an erasure lock them."""
    if not claims:
        return []
    started = time.monotonic()
    rows = await pg.fetch(
        _MINE.format(where="NOT d.settled") + "UPDATE loom.memory_deliveries d "
        "SET lease_until = now() + make_interval(secs => $5), held = true "
        "FROM mine WHERE (d.org, d.namespace, d.seq) = (mine.org, mine.namespace, mine.seq) "
        "RETURNING d.org, d.namespace, d.seq, d.targets",
        [c.org for c in claims],
        [c.namespace for c in claims],
        [c.seq for c in claims],
        [c.lease_token for c in claims],
        float(settings.pg_publish_lease_seconds),
    )
    owed = {(r["org"], r["namespace"], int(r["seq"])): int(r["targets"]) for r in rows}
    deadline = lease_deadline(settings.pg_publish_lease_seconds, started)
    return [
        replace(c, targets=owed[c.org, c.namespace, c.seq], deadline=deadline)
        for c in claims
        if (c.org, c.namespace, c.seq) in owed
    ]


async def backlog(cap: int) -> pg_pipeline.Backlog:
    """The memory deliveries owed, for the pipeline gauges: those a search waits for (a
    memory row or a search document owed, not parked), counted up to `cap`; the parked
    ones; the age of the oldest of the first; and the owed ones sent alone (isolated), up
    to `cap`."""
    row = await pg.fetchrow(
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM loom.memory_deliveries "
        f"  WHERE NOT settled AND lease_until < 'infinity' AND targets & {SEARCHED} <> 0 "
        "  LIMIT $1) p) AS pending, "
        "(SELECT count(*) FROM (SELECT 1 FROM loom.memory_deliveries "
        "  WHERE lease_until = 'infinity' AND NOT settled LIMIT $1) k) AS parked, "
        "(SELECT count(*) FROM (SELECT 1 FROM loom.memory_deliveries "
        "  WHERE NOT settled AND lease_until < 'infinity' AND isolate LIMIT $1) i) AS isolated, "
        "(SELECT extract(epoch FROM clock_timestamp() - min(committed_at)) "
        "  FROM (SELECT committed_at FROM loom.memory_deliveries "
        f"    WHERE NOT settled AND lease_until < 'infinity' AND targets & {SEARCHED} <> 0 "
        "    ORDER BY lease_until LIMIT $1) d) AS oldest",
        cap + 1,  # one past the cap says the count stopped
    )
    return replace(pg_pipeline.backlog_from(row, cap), isolated=min(int(row["isolated"]), cap))


async def outbox_backlog(cap: int) -> pg_pipeline.Backlog:
    """The audit outbox's rows, for the pipeline gauges: due or waiting (up to `cap`),
    parked, and how long the oldest one past due has been."""
    row = await pg.fetchrow(
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM loom.audit_outbox "
        "  WHERE due_at < 'infinity' LIMIT $1) p) AS pending, "
        "(SELECT count(*) FROM (SELECT 1 FROM loom.audit_outbox "
        "  WHERE due_at = 'infinity' LIMIT $1) k) AS parked, "
        "(SELECT extract(epoch FROM clock_timestamp() - min(due_at)) FROM loom.audit_outbox "
        "  WHERE due_at <= now()) AS oldest",
        cap + 1,  # one past the cap says the count stopped
    )
    return pg_pipeline.backlog_from(row, cap)


async def parked_count() -> int:
    """Parked deliveries, every one with an endless lease: those past
    LOOM_PG_DELIVERY_MAX_ATTEMPTS (revisions ClickHouse keeps refusing, or, owing only
    DECISION_RECORD or OLD_VECTORS, a retirement), those parked at their claim with
    PAYLOAD_CLEARED, and those `loom reconcile` holds until it releases them
    (HELD_BY_RECONCILE); left out of claims and watermarks; an operator reads
    `last_error`."""
    return int(
        await pg.fetchval(
            # Parked is an endless lease (`claim_due`, `record_failure`) on a delivery still
            # owing a target, on the claims' index.
            "SELECT count(*) FROM loom.memory_deliveries "
            "WHERE lease_until = 'infinity' AND NOT settled"
        )
    )


# A settled delivery whose lease and fence (`fenced_until`) are both older than the insert
# bound ($1): no publisher it replaced can still land a row. From the cursor ($2) on.
_SETTLED = (
    "lease_until < now() - make_interval(secs => $1) AND settled "
    "AND (fenced_until IS NULL OR fenced_until < now() - make_interval(secs => $1)) "
    "AND lease_until >= coalesce($2::timestamptz, '-infinity')"
)


async def sweep_settled(limit: int, after: datetime | None = None) -> tuple[int, datetime | None]:
    """Delete up to `limit` settled deliveries (`complete`) past the insert bound, oldest
    lease first from `after` (the retention worker's cursor). Returns how many, and the
    latest lease deleted."""
    row = await pg.fetchrow(
        "WITH gone AS (DELETE FROM loom.memory_deliveries WHERE ctid IN ("
        f"  SELECT ctid FROM loom.memory_deliveries WHERE {_SETTLED} "
        "  ORDER BY lease_until LIMIT $3 FOR UPDATE SKIP LOCKED) RETURNING lease_until) "
        "SELECT count(*), max(lease_until) FROM gone",
        pg.insert_bound_s(),
        after,
        limit,
    )
    return int(row[0]), row[1]


async def settled_age(after: datetime | None = None) -> float:
    """Seconds since the first delivery `sweep_settled` would delete from `after` became
    deletable (its lease and fence past the insert bound); 0 for none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - greatest(lease_until, "
        "  coalesce(fenced_until, lease_until)) - make_interval(secs => $1)) "
        f"FROM loom.memory_deliveries WHERE {_SETTLED} ORDER BY lease_until LIMIT 1",
        pg.insert_bound_s(),
        after,
    )
    return float(age or 0)


# The sweep (`sweep_staged`) deletes a stage row staged at least this many seconds ago
# and owed by no delivery; a completion deletes the stage rows of the deliveries it clears
# at once.
# not a setting: only bounds what a clear that did not delete them leaves behind
STAGE_GRACE_S = 10.0
# Stage rows `v` staged past the grace ($1) from the cursor ($2) whose version no delivery
# still owes.
_STAGE_LEFT = (
    "v.staged_at < now() - make_interval(secs => $1) "
    "AND v.staged_at >= coalesce($2::timestamptz, '-infinity') "
    "AND NOT EXISTS (SELECT FROM loom.memory_journal j JOIN loom.memory_deliveries d "
    f"  ON {_POINTED} WHERE (j.org, j.memory_id, j.namespace, j.version) = "
    "  (v.org, v.memory_id, v.namespace, v.version) AND NOT d.settled)"
)


async def sweep_staged(limit: int, after: datetime | None = None) -> tuple[int, datetime | None]:
    """Delete up to `limit` staged vectors no delivery owes any more, staged at least
    `STAGE_GRACE_S` ago, oldest first from `after` (the retention worker's cursor).
    Returns how many, and the latest `staged_at` deleted."""
    row = await pg.fetchrow(
        "WITH gone AS (DELETE FROM loom.memory_vector_stage WHERE ctid IN ("
        f"  SELECT v.ctid FROM loom.memory_vector_stage v WHERE {_STAGE_LEFT} "
        "  ORDER BY v.staged_at LIMIT $3 FOR UPDATE SKIP LOCKED) RETURNING staged_at) "
        "SELECT count(*), max(staged_at) FROM gone",
        STAGE_GRACE_S,
        after,
        limit,
    )
    return int(row[0]), row[1]


async def staged_age(after: datetime | None = None) -> float:
    """Seconds since the first stage row `sweep_staged` would delete from `after` became
    deletable (past the grace); 0 for none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - v.staged_at - make_interval(secs => $1)) "
        f"FROM loom.memory_vector_stage v WHERE {_STAGE_LEFT} ORDER BY v.staged_at LIMIT 1",
        STAGE_GRACE_S,
        after,
    )
    return float(age or 0)


# A revision whose payload (`row`) the clearing pass may clear: one it has not cleared,
# other than a profile revision, which keeps its payload (the redaction's reach into the
# profiles matches on it). The predicate of `memory_revisions_payload`, word for word, so
# the reads below use that index (`010_revision_delivered_at.sql`).
CLEARABLE = "row IS NOT NULL AND NOT (row->>'agent' = '-' AND row->>'memory_type' = 'profile')"
# When ClickHouse held the revision at the latest: its stamp, or for an unstamped one its
# commit (delivered within LATE_DELIVERY_S of it, which the cut below adds).
_DELIVERED = "coalesce(delivered_at, committed_at)"
# Delivered more than $1 seconds ago (the cut adds LATE_DELIVERY_S, which an unstamped
# revision's commit may precede its delivery by), and with no delivery row: a parked,
# repaired or settled one keeps its payload until the delivery is gone.
_PAST_HORIZON = (
    f"{_DELIVERED} < statement_timestamp() - make_interval(secs => $1 + {LATE_DELIVERY_S}) "
    "AND NOT EXISTS (SELECT 1 FROM loom.memory_deliveries d "
    "WHERE (d.org, d.namespace, d.seq) = (r.org, r.namespace, r.seq))"
)


@dataclass(frozen=True)
class Clearable:
    """A revision the clearing pass may clear once ClickHouse's history shows it holds
    it: the key `memory_versions` sorts by, and what the version must match."""

    delivered: datetime
    org: str
    namespace: str
    seq: int
    agent: str
    user_id: str
    session_id: str
    memory_key: str
    version: int
    memory_id: str
    content_sha256: str

    @property
    def cursor(self) -> tuple[datetime, str, str, int]:
        return (self.delivered, self.org, self.namespace, self.seq)


async def clearable_revisions(
    horizon_s: float, after: tuple[datetime, str, str, int] | None, limit: int
) -> list[Clearable]:
    """Up to `limit` revisions whose payload may be cleared, delivered more than
    `horizon_s` ago, in the order of `memory_revisions_payload` from past `after`."""
    rows = await pg.fetch(
        f"SELECT {_DELIVERED} AS delivered, r.org, r.namespace, r.seq, r.user_id, "
        f"{_meta('agent', 'r')} AS agent, {_meta('session_id', 'r')} AS session_id, "
        f"{_meta('memory_key', 'r')} AS memory_key, r.version, r.memory_id::text AS memory_id, "
        f"r.content_sha256 FROM loom.memory_revisions r WHERE {CLEARABLE} AND {_PAST_HORIZON} "
        f"AND ({_DELIVERED}, r.org, r.namespace, r.seq) > ($2, $3, $4, $5) "
        f"ORDER BY {_DELIVERED}, r.org, r.namespace, r.seq LIMIT $6",
        float(horizon_s),
        *(after or (datetime.min.replace(tzinfo=UTC), "", "", -1)),
        limit,
    )
    return [Clearable(**dict(r)) for r in rows]


async def clear_payloads(horizon_s: float, held: Sequence[Clearable]) -> int:
    """Clear the payloads of `held`, revisions ClickHouse's history holds, that are still
    clearable; one a writer holds locked (a redaction, an erasure) is left for a later
    pass. Returns how many were cleared. The metadata stays in the typed columns
    (`003_revision_metadata.sql`)."""
    if not held:
        return 0
    n = await pg.fetchval(
        "WITH c AS (SELECT r.org, r.namespace, r.seq FROM loom.memory_revisions r, "
        "unnest($2::text[], $3::text[], $4::bigint[]) AS k(org, namespace, seq) "
        f"WHERE (r.org, r.namespace, r.seq) = (k.org, k.namespace, k.seq) AND {CLEARABLE} "
        f"AND {_PAST_HORIZON} ORDER BY r.org, r.namespace, r.seq "
        "FOR NO KEY UPDATE OF r SKIP LOCKED), "
        "gone AS (UPDATE loom.memory_revisions r SET row = NULL FROM c "
        "WHERE (r.org, r.namespace, r.seq) = (c.org, c.namespace, c.seq) RETURNING 1) "
        "SELECT count(*) FROM gone",
        float(horizon_s),
        [h.org for h in held],
        [h.namespace for h in held],
        [h.seq for h in held],
    )
    return int(n)


async def parked_audits_count() -> int:
    """Outbox audit rows parked past LOOM_PG_DELIVERY_MAX_ATTEMPTS (`claim_outbox`); an
    operator reads `last_error`."""
    return int(
        await pg.fetchval("SELECT count(*) FROM loom.audit_outbox WHERE due_at = 'infinity'")
    )


async def oldest_owed_audit_ts() -> datetime | None:
    """The oldest `ts` of an audit row Postgres owes ClickHouse and will publish, or
    None: those waiting in the outbox, and those of a delivery owing AUDIT_ROW that is
    leased, held by `loom reconcile` or parked while its last send may still land (the
    insert bound). One statement, so a row `defer_audits` moves from a delivery to the
    outbox is read in one place or the other. A migrated revision's audit has no `ts`
    and is no row."""
    value = await pg.fetchval(
        "SELECT min((audit->>'ts')::timestamptz) FROM ("
        "  SELECT o.audit FROM loom.audit_outbox o WHERE o.due_at < 'infinity' AND o.audit ? 'ts' "
        "  UNION ALL "
        "  SELECT j.payload->'audit' FROM loom.memory_deliveries d "
        f"  JOIN loom.memory_journal j ON {_POINTED} "
        f"  WHERE NOT d.settled AND d.targets & {AUDIT_ROW} <> 0 AND j.payload->'audit' ? 'ts' "
        "    AND (d.lease_until < 'infinity' OR d.last_error = $1 "
        "      OR d.fenced_until > now() - make_interval(secs => $2))) owed",
        pg_lease.HELD_BY_RECONCILE,
        pg.insert_bound_s(),
    )
    return value if isinstance(value, datetime) else None


async def oldest_owed_row_commit(refused: Sequence[str]) -> datetime | None:
    """The commit time (naive UTC) of the oldest revision whose memory row Postgres still
    owes ClickHouse, or None. Every unsettled delivery owing MEMORY_ROW counts, parked ones
    too (an operator's retry sends them), except one parked with PAYLOAD_CLEARED, which
    never sends, and those of the `refused` and deleted orgs, which no claim takes. A row
    lands dated near its commit, so a ClickHouse reader that filters on `updated_at` must
    start no later than this. A carry-forward or a hold stamps a delivery later than its
    commit, so each counts the earlier of its stamp and its row's `updated_at`."""
    value = await pg.fetchval(
        "SELECT min(least(d.committed_at, "
        "(j.payload->'row'->>'updated_at')::timestamp AT TIME ZONE 'UTC')) "
        f"FROM loom.memory_deliveries d LEFT JOIN loom.memory_journal j ON {_POINTED} "
        f"WHERE NOT d.settled AND d.targets & {MEMORY_ROW} <> 0 AND d.last_error <> $1 "
        f"AND {org_registry.pg_refused_sql('d.org', 2)}",
        PAYLOAD_CLEARED,
        list(refused),
    )
    return to_naive_utc(value) if isinstance(value, datetime) else None


async def claim_outbox(
    limit: int, *, refused: Sequence[str], org: str | None = None
) -> tuple[list[dict[str, Any]], int, float]:
    """Take up to `limit` audit rows of the outbox past their `due_at`, of the namespace
    whose unclaimed row is due first, leaving out the `refused` orgs and deleted ones
    (`org_registry.work_refused`), each pushed out by the claim's bound: its dedup read, then
    an insert that lands within the insert bound. Returns them, how many rows it parked
    (below), and the monotonic time their read and insert must start by, so no later
    claimer finds them unpublished. A row refused LOOM_PG_DELIVERY_MAX_ATTEMPTS times is
    parked here (`due_at` infinity) instead, once its last claim's bound passed: until
    then its last send may still land, and the audit verifier waits for it. With `org`,
    only that org's rows, whatever its state: the org_delete job publishes an org being
    deleted, which every other pass refuses."""
    started = time.monotonic()
    which = "audit_outbox.org = $4" if org else org_registry.pg_refused_sql("audit_outbox.org", 4)
    # 0 is no bound on a read: the claim allows it the insert bound.
    read_s = float(settings.ch_timeout_read_s) or pg.insert_bound_s()
    rows = await pg.fetch(
        "WITH first AS (SELECT org, namespace FROM loom.audit_outbox "
        f"  WHERE due_at <= now() AND {which} "
        "  ORDER BY due_at LIMIT 1 FOR UPDATE SKIP LOCKED), "
        "due AS (SELECT o.org, o.namespace, o.row_hash, o.attempts >= $3 AS parks "
        "  FROM loom.audit_outbox o "
        "  JOIN first USING (org, namespace) WHERE o.due_at <= now() "
        "  ORDER BY o.due_at LIMIT $1 FOR UPDATE OF o SKIP LOCKED) "
        "UPDATE loom.audit_outbox o SET due_at = CASE WHEN due.parks "
        "  THEN 'infinity'::timestamptz ELSE now() + make_interval(secs => $2) END FROM due "
        "WHERE (o.org, o.namespace, o.row_hash) = (due.org, due.namespace, due.row_hash) "
        "RETURNING o.audit, due.parks",
        limit,
        read_s + pg.insert_bound_s(),
        settings.pg_delivery_max_attempts,
        org if org else list(refused),
    )
    for r in rows:
        if r["parks"]:
            audit = decode_audit(r["audit"])
            log.error(
                "pg_delivery: audit outbox row %s/%s parked after %s attempts",
                audit.get("org"),
                audit.get("namespace"),
                settings.pg_delivery_max_attempts,
            )
    claimed = [decode_audit(r["audit"]) for r in rows if not r["parks"]]
    return claimed, len(rows) - len(claimed), started + read_s


def _outbox_keys(audits: Sequence[Mapping[str, Any]]) -> list[list[str]]:
    return [
        [str(a["org"]) for a in audits],
        [str(a["namespace"]) for a in audits],
        [str(a["row_hash"]) for a in audits],
    ]


async def drop_outbox(audits: Sequence[Mapping[str, Any]]) -> None:
    """Delete these published audit rows from the outbox."""
    await pg.execute(
        "DELETE FROM loom.audit_outbox o "
        "USING unnest($1::text[], $2::text[], $3::text[]) AS k(org, namespace, row_hash) "
        "WHERE (o.org, o.namespace, o.row_hash) = (k.org, k.namespace, k.row_hash)",
        *_outbox_keys(audits),
    )


async def fail_outbox(audits: Sequence[Mapping[str, Any]], error: BaseException) -> None:
    """Count a refused publish on these outbox rows, stored as the error's type and code
    (`error_summary`). Each keeps its claim's `due_at`, past which no send of the claim
    can land: one out of LOOM_PG_DELIVERY_MAX_ATTEMPTS is parked by the claim after it
    (`claim_outbox`)."""
    await pg.execute(
        "UPDATE loom.audit_outbox o SET attempts = o.attempts + 1, last_error = $4 "
        "FROM unnest($1::text[], $2::text[], $3::text[]) AS k(org, namespace, row_hash) "
        "WHERE (o.org, o.namespace, o.row_hash) = (k.org, k.namespace, k.row_hash)",
        *_outbox_keys(audits),
        error_summary(error),
    )


async def sweep_erasure_evidence(
    limit: int, after: datetime | None = None
) -> tuple[int, datetime | None]:
    """Delete up to `limit` erased memories' ids older than LOOM_PG_ERASURE_EVIDENCE_HOURS,
    oldest first from `after` (the retention worker's cursor), with the counter row of
    each that no head holds: a usage fold that raced the erasure can add one after it.
    Returns how many ids, and the latest erasure time deleted."""
    row = await pg.fetchrow(
        "WITH gone AS (DELETE FROM loom.erased_memories WHERE ctid IN ("
        "  SELECT ctid FROM loom.erased_memories "
        "  WHERE erased_at < now() - make_interval(hours => $1) "
        "  AND erased_at >= coalesce($3::timestamptz, '-infinity') "
        "  ORDER BY erased_at LIMIT $2 FOR UPDATE SKIP LOCKED) "
        "  RETURNING org, namespace, memory_id, erased_at), "
        "counters AS (DELETE FROM loom.memory_usage_counters u USING gone g "
        "  WHERE (u.org, u.namespace, u.memory_id) = (g.org, g.namespace, g.memory_id) "
        "  AND NOT EXISTS (SELECT 1 FROM loom.memory_current c WHERE c.org = u.org "
        "    AND c.memory_id = u.memory_id AND c.namespace = u.namespace)) "
        "SELECT count(*), max(erased_at) FROM gone",
        settings.pg_erasure_evidence_hours,
        limit,
        after,
    )
    return int(row[0]), row[1]


async def erasure_evidence_age(after: datetime | None = None) -> float:
    """Seconds since the first id `sweep_erasure_evidence` would delete from `after`
    passed its hours; 0 for none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - erased_at - make_interval(hours => $1)) "
        "FROM loom.erased_memories WHERE erased_at < now() - make_interval(hours => $1) "
        "AND erased_at >= coalesce($2::timestamptz, '-infinity') ORDER BY erased_at LIMIT 1",
        settings.pg_erasure_evidence_hours,
        after,
    )
    return float(age or 0)


async def record_failure(
    claims: Sequence[Claimed], error: BaseException, *, park: bool = False
) -> int:
    """Count a failed attempt on the deliveries these claims still owe a target, with
    the error's type and code (`error_summary`), never its text, and return how many.
    `park`: no claim takes it again; the failure's time moves to `fenced_until`, which
    a wait still covers (`pg.LEASE_LEFT_S`)."""
    if not claims:
        return 0
    done = await pg.execute(
        # A settled delivery is never parked out of its sweep.
        _MINE.format(where="NOT d.settled")
        + "UPDATE loom.memory_deliveries d SET attempts = d.attempts + 1, held = false, "
        "last_error = $5, "
        # Parked: the send that failed started before now, so the insert bound from now
        # covers it.
        "fenced_until = CASE WHEN $6 THEN GREATEST(d.fenced_until, LEAST(d.lease_until, now())) "
        "ELSE d.fenced_until END, "
        "lease_until = CASE WHEN $6 THEN 'infinity'::timestamptz ELSE d.lease_until END "
        "FROM mine WHERE (d.org, d.namespace, d.seq) = (mine.org, mine.namespace, mine.seq)",
        [c.org for c in claims],
        [c.namespace for c in claims],
        [c.seq for c in claims],
        [c.lease_token for c in claims],
        error_summary(error),
        park,
    )
    return int(done.split()[-1])


# ---- reads -------------------------------------------------------------------


async def _read(sql: str, *args: Any, durable: bool) -> list[Any]:
    """`pg.fetch`, or with `durable` inside `pg.durable_transaction`, for rows that go
    to ClickHouse when another session may have committed them: returned once the
    synchronous standbys hold every row read."""
    if not durable:
        return await pg.fetch(sql, *args)
    async with pg.durable_transaction() as conn:
        return list(await conn.fetch(sql, *args))


def _scope_sql(scope: Any, args: list[Any]) -> str:
    """The read scope (`identity.domain.read_scope`) as SQL over memory_current."""
    if not scope.narrowed:
        return ""
    args.append(scope.user_id)
    sql = f" AND user_id = ${len(args)}"
    if scope.scope == "own_session":
        args.append(scope.session_id)
        sql += f" AND session_id = ${len(args)}"
    return sql


# A head past its `expires_at`; false for one with none.
_EXPIRED = "coalesce((row->>'expires_at')::timestamp <= (now() AT TIME ZONE 'UTC'), false)"


def _live_sql(include_tombstoned: bool, include_expired: bool) -> str:
    sql = ""
    if not include_tombstoned:
        sql += " AND row->>'tombstoned_at' IS NULL"
    if not include_expired:
        sql += f" AND NOT {_EXPIRED}"
    return sql


async def key_heads_across_sessions(
    org: str, namespace: str, agent: str, user_id: str, memory_keys: Sequence[str], *, scope: Any
) -> list[dict[str, Any]]:
    """`reads.key_heads_across_sessions` from the authority: the newest head of each key
    across the identity's sessions in `scope`, tombstones and every status included."""
    keys = sorted({k for k in memory_keys if not pg.unstorable(k)})
    if (
        not keys
        or pg.unstorable(org)
        or pg.unstorable(namespace)
        or pg.unstorable([agent, user_id])
    ):
        return []
    args: list[Any] = [org, namespace, agent, user_id, keys]
    rows = await pg.fetch(
        "SELECT DISTINCT ON (memory_key) memory_key, "
        "row->>'tombstoned_at' IS NOT NULL AS deleted, "
        "coalesce(row->>'status', 'active') AS head_status, content_sha256 AS head_sha256, "
        "coalesce(row->>'sensitivity', '') AS head_sensitivity "
        "FROM loom.memory_current WHERE org = $1 AND namespace = $2 AND agent = $3 "
        f"AND user_id = $4 AND memory_key = ANY($5::text[]){_scope_sql(scope, args)} "
        "ORDER BY memory_key, version DESC",
        *args,
    )
    return [dict(r) for r in rows]


async def head_versions_at_keys(
    org: str, namespace: str, memory_keys: Sequence[str], *, scope: Any
) -> list[dict[str, Any]]:
    """The identity, `memory_id` and version of every head at `memory_keys` inside
    `scope`, deleted heads included: what the history must hold for a reader of the keys'
    versions to be caught up."""
    keys = sorted({k for k in memory_keys if not pg.unstorable(k)})
    if not keys or pg.unstorable(org) or pg.unstorable(namespace):
        return []
    args: list[Any] = [org, namespace, keys]
    rows = await pg.fetch(
        "SELECT agent, user_id, session_id, memory_key, memory_id::text AS memory_id, version "
        "FROM loom.memory_current WHERE org = $1 AND namespace = $2 "
        f"AND memory_key = ANY($3::text[]){_scope_sql(scope, args)}",
        *args,
    )
    return [dict(r) for r in rows]


async def head_by_key(
    key: IdentityKey,
    *,
    scope: Any,
    include_tombstoned: bool = False,
    include_expired: bool = True,
) -> dict[str, Any] | None:
    """The head of one key, or None. An agent of '*' reads the namespace's newest
    head of the key under any agent, as `memory_repo.get_by_key` does."""
    if pg.unstorable(key):
        return None  # Postgres holds no such text, so no such key
    org, ns, agent, uid, sid, memory_key = key
    args: list[Any] = [org, ns, memory_key]
    where = "org = $1 AND namespace = $2 AND memory_key = $3"
    if agent != "*":
        args += [agent, uid, sid]
        where += " AND agent = $4 AND user_id = $5 AND session_id = $6"
    where += _scope_sql(scope, args) + _live_sql(include_tombstoned, include_expired)
    row = await pg.fetchrow(
        _counted_pick(
            f"SELECT * FROM loom.memory_current WHERE {where} "
            "ORDER BY version DESC, row->>'created_at' DESC LIMIT 1"
        ),
        *args,
    )
    return _counted(row) if row else None


async def heads_for_identity(
    identity: tuple[str, str, str, str, str],
    memory_keys: Sequence[str],
    *,
    scope: Any,
    exclude_high_sensitivity: bool = False,
    retained_only: bool = False,
) -> dict[str, dict[str, Any]]:
    """The live head of each key, by memory_key, with the identity's axes opened as
    `memory_repo.get_many_by_keys` opens them: '*' opens an axis, and under the wildcard
    agent so does a user or session of '-'. Where several identities hold a key, the
    newest head answers; `retained_only` leaves out a 'high' head past its retention
    window first, as ClickHouse's bulk read does."""
    memory_keys = [k for k in memory_keys if not pg.unstorable(k)]
    if not memory_keys or pg.unstorable(identity):
        return {}  # Postgres holds no such text, so no such key
    org, ns, agent, uid, sid = identity
    args: list[Any] = [org, ns, memory_keys]
    where = "org = $1 AND namespace = $2 AND memory_key = ANY($3::text[])"
    for column, value in (("agent", agent), ("user_id", uid), ("session_id", sid)):
        if value == "*" or (agent == "*" and value == "-"):
            continue
        args.append(value)
        where += f" AND {column} = ${len(args)}"
    where += _scope_sql(scope, args) + _live_sql(include_tombstoned=False, include_expired=True)
    if exclude_high_sensitivity:
        where += " AND row->>'sensitivity' IS DISTINCT FROM 'high'"
    if retained_only:
        where += f" AND NOT (row->>'sensitivity' IS NOT DISTINCT FROM 'high' AND {_EXPIRED})"
    rows = await pg.fetch(
        _counted_pick(
            f"SELECT DISTINCT ON (memory_key) * FROM loom.memory_current WHERE {where} "
            "ORDER BY memory_key, version DESC, row->>'created_at' DESC"
        ),
        *args,
    )
    return {r["memory_key"]: _counted(r) for r in rows}


async def head_versions(keys: Sequence[IdentityKey]) -> dict[IdentityKey, int]:
    """The head version of each exact key, a deleted head's too; a key with none (erased)
    is absent."""
    keys = [k for k in keys if not pg.unstorable(k)]
    if not keys:
        return {}
    rows = await pg.fetch(_HEAD_VERSIONS, *_key_arrays(keys))
    return {identity_key(r): int(r["version"]) for r in rows}


async def settled_head_versions(keys: Sequence[IdentityKey]) -> dict[IdentityKey, int]:
    """`head_versions` once no commit still holds a head's row: a COMMIT waiting on the
    synchronous standby keeps its rows locked and is not yet visible to a plain read. The
    heads are locked in the commit's order and the read rolled back. A key with no head is
    absent, a first write still in flight included. A head's lock wait past
    `pg_commit_lock_timeout_ms` raises."""
    keys = [k for k in keys if not pg.unstorable(k)]
    if not keys:
        return {}
    async with pg.rolled_back() as conn:
        await pg.bound_lock_waits(conn)
        rows = await conn.fetch(_SETTLED_HEAD_VERSIONS, *_key_arrays(keys))
    return {identity_key(r): int(r["version"]) for r in rows}


async def heads_by_keys(
    keys: Sequence[IdentityKey],
    *,
    include_tombstoned: bool = False,
    durable: bool = False,
    max_value_chars: int | None = None,
) -> dict[IdentityKey, dict[str, Any]]:
    """The heads, expired ones included, of exact keys (a deleted one too with
    `include_tombstoned`); a key with none is absent. `durable`: read for ClickHouse
    (`_read`)."""
    keys = [k for k in keys if not pg.unstorable(k)]
    if not keys:
        return {}
    where = []
    if not include_tombstoned:
        where.append("c.row->>'tombstoned_at' IS NULL")
    args: list[Any] = _key_arrays(keys)
    if max_value_chars is not None:
        where.append(_VALUE_WITHIN)
        args.append(max_value_chars)
    sql = _HEADS_BY_KEYS + (" WHERE " + " AND ".join(where) if where else "")
    rows = await _read(sql, *args, durable=durable)
    return {identity_key(r): _counted(r) for r in rows}


# Only a head holding one of the two texts can answer, so no other head's row is read.
_PAIR_HELD = (
    "SELECT 1 FROM loom.memory_current "
    "WHERE org = $1 AND namespace = $2 AND memory_key IN ($3, $4) "
    "AND content_sha256 IN ($5, $6) "
    "AND row->>'tombstoned_at' IS NULL "
    "AND coalesce(row->>'status', 'active') IN ('active', 'conflicted') "
    "GROUP BY agent, user_id, session_id "
    "HAVING bool_or(memory_key = $3 AND content_sha256 = $5) "
    "AND bool_or(memory_key = $4 AND content_sha256 = $6) LIMIT 1"
)


async def pair_still_held(
    org: str, namespace: str, key_a: str, sha256_a: str, key_b: str, sha256_b: str
) -> bool:
    """`conflicts.pair_still_held` from the authority: whether one writer identity's live
    heads under the two keys hold these two content hashes. Read durably, since the answer
    decides the hashes `conflicts.resolve` writes to ClickHouse."""
    if pg.unstorable([org, namespace, key_a, key_b, sha256_a, sha256_b]):
        return False  # Postgres holds no such text, so no head holds it
    args = (org, namespace, key_a, key_b, sha256_a, sha256_b)
    return bool(await _read(_PAIR_HELD, *args, durable=True))


async def guidance_heads(
    keys: Sequence[IdentityKey], columns: tuple[str, ...]
) -> dict[IdentityKey, dict[str, Any]]:
    """Current-head evidence and procedure lifecycle fields for authorized exact identities."""
    keys = [k for k in keys if not pg.unstorable(k)]
    if not keys:
        return {}
    rows = await pg.fetch(
        f"""
        SELECT {_HEAD_TYPED},
               CASE WHEN c.row ? '{SEALED}' THEN c.row
                    ELSE coalesce((SELECT jsonb_object_agg(k, c.row->k)
                        FROM unnest($7::text[]) AS f(k) WHERE c.row ? k), '{{}}') END AS row,
               {key_sql("c")} AS content_key,
               CASE WHEN body.fields IS NOT NULL THEN jsonb_build_object(
                   'quarantined', CASE WHEN jsonb_typeof(body.fields->'quarantined') = 'object'
                                       THEN '{{}}'::jsonb END,
                   'template', CASE
                       WHEN octet_length((body.fields->'template')::text)
                            > {PROCEDURE_FIELD_MAX_BYTES}
                           THEN to_jsonb(body.fields->'template' <> '0'::jsonb)
                       ELSE body.fields->'template' END,
                   'run_stats', CASE
                       WHEN jsonb_typeof(body.fields->'run_stats') = 'object'
                           THEN jsonb_build_object('total', CASE
                               WHEN octet_length(total.value::text) <= {PROCEDURE_FIELD_MAX_BYTES}
                                   THEN total.value
                               WHEN total.value IS NULL THEN NULL
                               WHEN jsonb_typeof(total.value) = 'number'
                                   THEN to_jsonb((total.value >= '1'::jsonb)::int)
                               WHEN jsonb_typeof(total.value) = 'string'
                                   AND total.text ~ '^[+-]?[0-9]+(_[0-9]+)*$'
                                   AND ({PROCEDURE_TOTAL_MAX_DIGITS} = 0 OR
                                       length(translate(total.text, '+_-', ''))
                                           <= {PROCEDURE_TOTAL_MAX_DIGITS})
                                   THEN to_jsonb((left(total.text, 1) <> '-'
                                       AND total.text ~ '[1-9]')::int)
                               ELSE '"invalid"'::jsonb END)
                       WHEN octet_length((body.fields->'run_stats')::text)
                            > {PROCEDURE_FIELD_MAX_BYTES}
                           THEN 'true'::jsonb
                       ELSE body.fields->'run_stats' END,
                   'tags', CASE
                       WHEN jsonb_typeof(body.fields->'tags') IN ('array', 'object', 'string')
                           THEN CASE WHEN (body.fields->'tags') ? 'mined'
                               OR (jsonb_typeof(body.fields->'tags') = 'string'
                                   AND strpos(body.fields->>'tags', 'mined') > 0)
                               THEN '["mined"]'::jsonb ELSE '[]'::jsonb END
                       WHEN octet_length((body.fields->'tags')::text) > {PROCEDURE_FIELD_MAX_BYTES}
                           THEN 'true'::jsonb
                       ELSE body.fields->'tags' END
               )::text END AS procedure_fields
        {_EXACT_KEYS}
        CROSS JOIN LATERAL (
            SELECT CASE WHEN c.row->>'memory_type' = 'procedural' THEN
                CASE WHEN length(coalesce(c.row->>'value_json', '{{}}')) > 2
                     THEN c.row->>'value_json' ELSE c.row->>'value' END
            END AS encoded
        ) AS proc
        CROSS JOIN LATERAL (
            SELECT CASE WHEN pg_input_is_valid(proc.encoded, 'jsonb')
                              AND proc.encoded IS JSON OBJECT THEN proc.encoded::jsonb END AS fields
        ) AS body
        CROSS JOIN LATERAL (
            SELECT body.fields->'run_stats'->'total' AS value,
                   btrim(translate(body.fields->'run_stats'->>'total',
                       convert_from(decode('{PROCEDURE_INTEGER_SOURCE_HEX}', 'hex'), 'UTF8'),
                       '{PROCEDURE_INTEGER_TARGET}')) AS text
        ) AS total
        """,
        *_key_arrays(keys),
        list(columns),
    )
    evidence = {}
    for row in rows:
        decoded = decode_head(row)
        metadata = {c: decoded[c] for c in columns if c in decoded}
        fields = row["procedure_fields"]
        if SEALED in row["row"]:
            fields = _sealed_procedure_fields(decoded)  # the statement cannot read its body
        if fields is not None:
            metadata["procedure_fields"] = fields
        evidence[identity_key(row)] = metadata
    return evidence


def _sealed_procedure_fields(row: Mapping[str, Any]) -> str | None:
    """`guidance_heads`' procedure fields of a sealed head, opened: a procedure's whole
    body, which the classifier reads as it reads the capped fields of a plain one."""
    if row.get("memory_type") != "procedural":
        return None
    body = served_row_value(row)
    return json.dumps(body) if isinstance(body, dict) else None


async def heads_on_connection(
    conn: Any,
    keys: Sequence[IdentityKey],
    *,
    lock: bool = False,
    max_value_chars: int | None = None,
) -> dict[IdentityKey, dict[str, Any]]:
    """Recheck heads while the caller holds scope locks on this connection."""
    if not keys:
        return {}
    sql = _HEADS_BY_KEYS
    args: list[Any] = _key_arrays(keys)
    if max_value_chars is not None:
        sql += " WHERE " + _VALUE_WITHIN
        args.append(max_value_chars)
    if lock:
        sql += " " + _KEY_ORDER + " FOR UPDATE OF c"
    rows = await conn.fetch(sql, *args)
    if lock:
        rows = await _with_keys(conn, rows)
    return {identity_key(r): _counted(r) for r in rows}


async def heads_owing(
    keys: Sequence[IdentityKey], *, durable: bool = False
) -> dict[IdentityKey, tuple[dict[str, Any], int]]:
    """The heads of exact keys, deleted ones included, each with the targets its own
    delivery still owes (0 once settled); a key with none is absent. `durable`: read for
    ClickHouse (`_read`)."""
    keys = [k for k in keys if not pg.unstorable(k)]
    if not keys:
        return {}
    rows = await _read(_HEADS_OWING, *_key_arrays(keys), durable=durable)
    return {identity_key(r): (_counted(r), int(r["owed"])) for r in rows}


async def keys_owed_document(keys: Sequence[IdentityKey]) -> set[IdentityKey]:
    """Which of these exact keys' heads a delivery still owes ClickHouse a search document
    (`_KEYS_OWED_DOCUMENT`), in one read for the batch: the document is its publisher's
    to store until that target is complete."""
    keys = [k for k in keys if not pg.unstorable(k)]
    if not keys:
        return set()
    rows = await pg.fetch(_KEYS_OWED_DOCUMENT, *_key_arrays(keys))
    return {identity_key(r) for r in rows}


async def head_by_id(
    memory_id: str,
    *,
    scope: Any,
    org: str,
    namespace: str,
    include_tombstoned: bool = False,
) -> dict[str, Any] | None:
    """The head of (`org`, `namespace`) that carries `memory_id`, or None."""
    try:
        mid = UUID(memory_id)
    except ValueError:
        return None
    if pg.unstorable(org) or pg.unstorable(namespace):
        return None
    args: list[Any] = [mid, org, namespace]
    where = "memory_id = $1 AND org = $2 AND namespace = $3"
    where += _scope_sql(scope, args) + _live_sql(include_tombstoned, include_expired=True)
    row = await pg.fetchrow(
        _counted_pick(
            f"SELECT * FROM loom.memory_current WHERE {where} ORDER BY version DESC LIMIT 1"
        ),
        *args,
    )
    return _counted(row) if row else None


async def heads_by_ids(
    org: str, namespace: str, memory_ids: Sequence[str]
) -> dict[str, dict[str, Any]]:
    """`head_by_id` over the whole namespace for many canonical ids, in one statement:
    each live id's head, keyed by the id."""
    if not memory_ids or pg.unstorable(org) or pg.unstorable(namespace):
        return {}
    rows = await pg.fetch(
        _counted_pick(
            "SELECT DISTINCT ON (memory_id) * FROM loom.memory_current "
            "WHERE memory_id = ANY($1::uuid[]) AND org = $2 AND namespace = $3"
            + _live_sql(include_tombstoned=False, include_expired=True)
            + " ORDER BY memory_id, version DESC"
        ),
        [UUID(mid) for mid in memory_ids],
        org,
        namespace,
    )
    return {str(r["memory_id"]): _counted(r) for r in rows}


async def live_versions_by_ids(
    org: str, namespace: str, memory_ids: Sequence[str], *, scope: Any
) -> dict[str, int]:
    """The version of the head `head_by_id` picks for each id inside `scope`, keyed by
    the id, in one statement. An id with no head, or whose head is a `high` row past its
    retention, is absent: a read by id serves neither, and an older copy of the id under
    another key does not stand in for the lapsed head."""
    ids = [UUID(mid) for mid in memory_ids]
    if not ids or pg.unstorable(org) or pg.unstorable(namespace):
        return {}
    args: list[Any] = [ids, org, namespace]
    where = "memory_id = ANY($1::uuid[]) AND org = $2 AND namespace = $3"
    where += _scope_sql(scope, args) + _live_sql(include_tombstoned=False, include_expired=True)
    rows = await pg.fetch(
        "SELECT DISTINCT ON (memory_id) memory_id, version, "
        f"row->>'sensitivity' IS NOT DISTINCT FROM 'high' AND {_EXPIRED} AS lapsed "
        f"FROM loom.memory_current WHERE {where} ORDER BY memory_id, version DESC",
        *args,
    )
    return {str(r["memory_id"]): int(r["version"]) for r in rows if not r["lapsed"]}


async def _newest_in_scope(
    columns: str,
    org: str,
    namespaces: Sequence[str],
    memory_ids: Sequence[str],
    *,
    scope: Any,
    where: str = "",
) -> list[Any]:
    """`columns` of the newest live head of each id in each of `namespaces` inside `scope`
    (and `where`). The filters run before the pick, as ClickHouse's `LIMIT 1 BY` reads
    do: a newer copy of the id under another key that fails them hides no older one."""
    nss = [n for n in namespaces if not pg.unstorable(n)]
    if not memory_ids or not nss or pg.unstorable(org):
        return []
    args: list[Any] = [[UUID(mid) for mid in memory_ids], org, nss]
    filters = (
        "memory_id = ANY($1::uuid[]) AND org = $2 AND namespace = ANY($3::text[])"
        + _scope_sql(scope, args)
        + _live_sql(include_tombstoned=False, include_expired=True)
        + where
    )
    return await pg.fetch(
        f"SELECT DISTINCT ON (namespace, memory_id) {columns} FROM loom.memory_current c "
        f"WHERE {filters} ORDER BY namespace, memory_id, version DESC",
        *args,
    )


async def keys_by_ids(
    org: str, namespaces: Sequence[str], memory_ids: Sequence[str], *, scope: Any
) -> dict[tuple[str, str], str]:
    """The key of the newest live head of each id in each of `namespaces` inside `scope`,
    whatever its status, keyed by (namespace, id): the ids a scoped read may name and a
    superseded row's successor (`dedup.live_ids_in_scope`, `superseded_successors`)."""
    rows = await _newest_in_scope(
        "namespace, memory_id, memory_key", org, namespaces, memory_ids, scope=scope
    )
    return {(r["namespace"], str(r["memory_id"])): r["memory_key"] for r in rows}


async def active_heads_by_ids(
    org: str, namespaces: Sequence[str], memory_ids: Sequence[str], *, scope: Any
) -> list[dict[str, Any]]:
    """The newest live `active` head of each id in each of `namespaces` inside `scope`: the
    canonical that takes a hidden duplicate's slot (`dedup.canonical_rows_by_ids`)."""
    rows = await _newest_in_scope(
        HEAD_COLUMNS,
        org,
        namespaces,
        memory_ids,
        scope=scope,
        where=" AND coalesce(row->>'status', 'active') = 'active'",
    )
    return [decode_head(r) for r in rows]


async def superseded_heads(org: str, rows: Sequence[RowKey], *, scope: Any) -> list[dict[str, Any]]:
    """The live `superseded` head of each row a search pooled in `scope`: its identity, the
    `superseded_by` id and when it was retired (`invalid_at`, else `updated_at`, else
    `created_at`)."""
    keys = sorted({(org, *r) for r in rows if r.memory_key and not pg.unstorable((org, *r))})
    if not keys:
        return []
    args: list[Any] = _key_arrays(keys)
    found = await pg.fetch(
        "SELECT c.namespace, c.agent, c.user_id, c.session_id, c.memory_key, "
        "coalesce(c.row->>'superseded_by', '') AS superseded_by, "
        "coalesce(c.row->>'invalid_at', c.row->>'updated_at', c.row->>'created_at') "
        "AS superseded_at"
        + _EXACT_KEYS
        + "WHERE c.row->>'tombstoned_at' IS NULL AND c.row->>'status' = 'superseded'"
        + _scope_sql(scope, args),
        *args,
    )
    return [{**r, "superseded_at": datetime.fromisoformat(r["superseded_at"])} for r in found]


async def high_entities_by_ids(
    org: str, namespace: str, memory_ids: Sequence[str]
) -> dict[str, list[str]]:
    """The entities of the newest `high` head of each id in (`org`, `namespace`), a deleted
    one included, keyed by the id. Read durably (`_read`): the answer decides which links
    ClickHouse deletes."""
    if not memory_ids or pg.unstorable(org) or pg.unstorable(namespace):
        return {}
    rows = await _read(
        f"SELECT DISTINCT ON (memory_id) memory_id, {fields_sql('c', ('entities',))} AS content, "
        f"{key_sql('c')} AS content_key FROM loom.memory_current c "
        "WHERE memory_id = ANY($1::uuid[]) AND org = $2 "
        "AND namespace = $3 AND row->>'sensitivity' = 'high' "
        "ORDER BY memory_id, version DESC",
        [UUID(mid) for mid in memory_ids],
        org,
        namespace,
        durable=True,
    )
    return {
        str(r["memory_id"]): open_row(r["content"], r["content_key"]).get("entities") or []
        for r in rows
    }


async def head_sensitivities(keys: Sequence[IdentityKey]) -> dict[IdentityKey, str]:
    """The live head's sensitivity per exact key, a key with none absent. Read durably
    (`_read`): the answer decides which copied vectors ClickHouse tombstones."""
    keys = [k for k in keys if not pg.unstorable(k)]
    if not keys:
        return {}
    rows = await _read(
        "SELECT c.org, c.namespace, c.agent, c.user_id, c.session_id, c.memory_key, "
        "coalesce(c.row->>'sensitivity', '') AS sensitivity"
        + _EXACT_KEYS
        + "WHERE c.row->>'tombstoned_at' IS NULL",
        *_key_arrays(keys),
        durable=True,
    )
    return {identity_key(r): r["sensitivity"] for r in rows}


# The head fields a graph fence tests (`graph_holders`).
_FENCE_FIELDS = ("status", "tombstoned_at", "expires_at", "valid_to", "sensitivity", "entities")
# Stripping the nulls leaves a sparse field out, so `decode_row` sets its default.
_FENCE_HEAD_SQL = fields_sql("c", _FENCE_FIELDS)


def fence_head(stored: Mapping[str, Any], key: bytes | None) -> dict[str, Any]:
    """A stored head as a graph fence reads it, opened with its content key `key`: only
    `_FENCE_FIELDS`, a field left out at its default."""
    decoded = decode_row(stored, key)
    return {f: decoded[f] for f in _FENCE_FIELDS}


async def heads_at_values(
    org: str,
    namespace: str,
    versions: Sequence[tuple[str, str]],
    *,
    key: tuple[str, str, str, str] | None = None,
) -> list[dict[str, Any]]:
    """The heads of (`org`, `namespace`) whose current value is one of `versions`
    ((memory_id, content_sha256) pairs), deleted ones included, each with only the
    fields a graph fence tests (`_FENCE_FIELDS`). `key` (agent, user_id, session_id,
    memory_key) narrows the read to that one row. A plain read (storage-authority.md,
    "Only durable revisions are published")."""
    if not versions or pg.unstorable((org, namespace, *(key or ()))):
        return []
    args: list[Any] = [org, namespace, [UUID(m) for m, _ in versions], [s for _, s in versions]]
    keyed = ""
    if key is not None:
        args += list(key)
        keyed = " AND c.agent = $5 AND c.user_id = $6 AND c.session_id = $7 AND c.memory_key = $8"
    rows = await pg.fetch(
        f"SELECT c.memory_id, c.content_sha256, {_FENCE_HEAD_SQL} AS head, "
        f"{key_sql('c')} AS content_key "
        "FROM loom.memory_current c "
        "JOIN unnest($3::uuid[], $4::text[]) AS v(memory_id, content_sha256) "
        "ON c.memory_id = v.memory_id AND c.content_sha256 = v.content_sha256 "
        f"WHERE c.org = $1 AND c.namespace = $2{keyed}",
        *args,
    )
    heads = []
    for r in rows:
        head = fence_head(r["head"], r["content_key"])
        head["memory_id"] = str(r["memory_id"])
        head["content_sha256"] = r["content_sha256"]
        heads.append(head)
    return heads


async def erased_ids(org: str, namespace: str, memory_ids: Sequence[str]) -> set[str]:
    """Which of these memories (canonical ids) an erasure removed from (org, namespace)
    while their deletion evidence is kept."""
    ids = [UUID(i) for i in memory_ids]
    if not ids or pg.unstorable(org) or pg.unstorable(namespace):
        return set()
    rows = await pg.fetch(
        "SELECT memory_id FROM loom.erased_memories "
        "WHERE org = $1 AND namespace = $2 AND memory_id = ANY($3::uuid[]) "
        "AND erased_at > now() - make_interval(hours => $4)",
        org,
        namespace,
        ids,
        settings.pg_erasure_evidence_hours,
    )
    return {str(r["memory_id"]) for r in rows}


async def live_decision_writers(
    org: str, namespace: str, keys: Sequence[str], *, durable: bool = False
) -> list[tuple[str, str, str, str]]:
    """(memory_key, agent, user_id, session_id) of each live decision head of these keys.
    `durable` for a record retirement, which acts on a writer's absence (`_read`)."""
    keys = [k for k in keys if not pg.unstorable(k)]  # Postgres holds no such key
    if not keys or pg.unstorable(org) or pg.unstorable(namespace):
        return []
    rows = await _read(
        "SELECT memory_key, agent, user_id, session_id FROM loom.memory_current "
        "WHERE org = $1 AND namespace = $2 AND memory_key = ANY($3::text[]) "
        "AND row->>'memory_type' = 'decision' AND row->>'tombstoned_at' IS NULL",
        org,
        namespace,
        keys,
        durable=durable,
    )
    return [(r["memory_key"], r["agent"], r["user_id"], r["session_id"]) for r in rows]


async def profile_keys_built_from(
    org: str, namespace: str, user_id: str, memory_id: str
) -> list[dict[str, Any]]:
    """The user's profile keys with a revision in the journal built from `memory_id`,
    redacted or not, each with the newest such version: what a redaction of it reaches that
    ClickHouse may not hold yet (`redaction.profile_keys_built_from` adds ClickHouse's)."""
    try:
        mid = UUID(memory_id)
    except ValueError:
        return []
    if pg.unstorable(org) or pg.unstorable(namespace) or pg.unstorable(user_id):
        return []
    rows = await pg.fetch(
        f"SELECT agent, session_id, memory_key, max(version) AS newest {_PROFILE_ROWS} "
        "GROUP BY 1, 2, 3 ORDER BY 1, 2, 3",
        org,
        namespace,
        user_id,
        mid,
    )
    return [{**dict(r), "newest": int(r["newest"])} for r in rows]


# A revision's metadata column, or for one written before the columns existed (NULL
# there) its payload's field, with the loom.memory column's default
# (`003_revision_metadata.sql`). Read as `_meta(col)`, or `_meta(col, "r")` aliased.
_META_DEFAULTS = {
    "agent": "''",
    "session_id": "''",
    "memory_key": "''",
    "status": "'active'",
    "redaction_reason": "''",
}


def _meta(col: str, alias: str = "") -> str:
    """The journal's `col` for every revision, its typed column or its payload's field."""
    a = f"{alias}." if alias else ""
    if col == "redacted_at":
        return f"coalesce({a}redacted_at, {a}row->>'redacted_at')"
    return f"coalesce({a}{col}, {a}row->>'{col}', {_META_DEFAULTS[col]})"


@functools.cache
def _mark_sql() -> str:
    """One unconfirmed marker per cleared target ($5, a delivery's MEMORY_ROW and
    SEARCH_DOC bits) of each delivery ($1-$4), witnessed by the key and version of the
    journal row it points at (`unconfirmed.spec`); its search document's also by scope
    'private' and the model it was built with ($6)."""

    def witness(table: str) -> str:
        given = {"scope": "'private'::text", "embedding_model": "d.model"}
        columns = unconfirmed.spec(table).columns
        return f"jsonb_build_array({', '.join(given.get(c) or f'j.{c}' for c, _ in columns)})"

    return (
        f"INSERT INTO {unconfirmed.TABLE} (org, namespace, tbl, witness, version, user_id, seq) "
        f"SELECT j.org, j.namespace, t.tbl, CASE t.bit WHEN {MEMORY_ROW} THEN "
        f"{witness('memory')} ELSE {witness('memory_embeddings')} END, j.version, j.user_id, "
        "j.seq FROM unnest($1::text[], $2::text[], $3::bigint[], $4::timestamptz[], "
        "$5::int[], $6::text[]) AS d(org, namespace, seq, committed_at, bits, model) "
        f"JOIN loom.memory_journal j ON {_POINTED} "
        f"JOIN (VALUES ({MEMORY_ROW}, 'memory'), ({SEARCH_DOC}, 'memory_embeddings')) "
        "AS t(bit, tbl) ON d.bits & t.bit <> 0"
    )


async def history_target(org: str, memory_id: str, version: int) -> dict[str, Any] | None:
    """The journal's revision `(memory_id, version)`, or None when the journal does not
    hold it (`history.find_history_target` then reads ClickHouse's): the key a redaction of
    it acts on, delivered to ClickHouse or not. A namespace restored from another, or into
    itself under another agent, keeps the id under other keys and fresh versions, so the
    version names one row."""
    try:
        mid = UUID(memory_id)
    except ValueError:
        return None
    if pg.unstorable(org):
        return None
    r = await pg.fetchrow(
        "SELECT org, memory_id::text AS memory_id, namespace, agent, user_id, session_id, "
        f"memory_key, version, content_sha256, {_PAYLOAD_ROW}->>'redacted_at' AS redacted_at, "
        f"{_PAYLOAD_ROW}->>'expires_at' AS expires_at, {_PAYLOAD_ROW}->'tags' AS tags, "
        f"{_PAYLOAD_ROW}->>'source_trace' AS source_trace, "
        f"{_PAYLOAD_ROW}->>'memory_type' AS memory_type "
        "FROM loom.memory_journal WHERE org = $1 AND memory_id = $2 AND version = $3 LIMIT 1",
        org,
        mid,
        version,
    )
    if r is None:
        return None
    return dict(r)


async def status_before(
    key: IdentityKey, memory_id: str, version: int
) -> tuple[int, str, bool] | None:
    """The journal's newest revision of `key` holding `memory_id` below `version` whose
    status is not `superseded`: its version, its status, and whether it answers
    `history.status_before` alone, which a revision above its namespace's journal floor
    does (every later revision of the key is in the journal too). None for none."""
    org, namespace, agent, user_id, session_id, memory_key = key
    status = f"coalesce({_PAYLOAD_ROW}->>'status', 'active')"
    r = await pg.fetchrow(
        f"SELECT version, {status} AS status, seq > {_floor('$1', '$2')} AS whole "
        "FROM loom.memory_journal WHERE org = $1 AND memory_id = $7 AND namespace = $2 "
        "AND agent = $3 AND user_id = $4 AND session_id = $5 AND memory_key = $6 "
        f"AND version < $8 AND {status} <> 'superseded' ORDER BY version DESC LIMIT 1",
        org,
        namespace,
        agent,
        user_id,
        session_id,
        memory_key,
        UUID(memory_id),
        version,
    )
    return None if r is None else (int(r["version"]), r["status"], bool(r["whole"]))


async def revisions_at(
    org: str, namespace: str, read: Sequence[MemoryRow]
) -> dict[tuple[str, int], MemoryRow]:
    """These versions of `namespace`, read from ClickHouse's history, as the authority
    holds them, by `(memory_id, version)`: a redaction scrubs the journal and records
    itself in `memory_redactions` before it scrubs ClickHouse's copies, and an erasure
    removes the journal's rows and keeps the memory's id as deletion evidence. A version
    the journal does not hold because a drop took it (`_dropped_through`, over the memories
    of `read`) serves ClickHouse's row, scrubbed when a redaction of it is recorded, and
    nothing while its memory's id is erased; one a failover lost is not served. A rollback
    reads one version a key, so a version of a key written over a deleted memory is judged
    by its own memory's revisions alone: a lost one with no earlier revision of its memory
    above the floor is served as one a drop took."""
    if pg.unstorable([org, namespace]):
        return {}
    # A key Postgres cannot store has no revision it holds.
    by_version = {
        (str(r.memory_id), int(r.version)): r
        for r in read
        if not pg.unstorable(key_in_namespace(r))
    }
    if not by_version:
        return {}
    dropped = _dropped_through("w", "w.memory_key", "$3::uuid[]")
    rows = await pg.fetch(
        "SELECT w.memory_id::text AS wanted_id, w.version AS wanted_version, j.*, "
        "x.redacted_at AS redacted_at, x.reason AS redaction_reason, "
        "e.memory_id IS NOT NULL AS erased, "
        # Read only for a version the journal lacks.
        f"CASE WHEN j.row IS NULL THEN w.version <= {dropped} END AS dropped "
        "FROM unnest($3::uuid[], $4::bigint[], $6::text[], $7::text[], $8::text[], "
        "$9::text[]) AS w(memory_id, version, agent, user_id, session_id, memory_key) "
        f"LEFT JOIN LATERAL (SELECT {_JOURNAL} FROM loom.memory_journal j "
        "  WHERE j.org = $1 AND j.memory_id = w.memory_id AND j.namespace = $2 "
        "  AND j.version = w.version LIMIT 1) j ON true "
        "LEFT JOIN loom.memory_redactions x ON x.org = $1 AND x.memory_id = w.memory_id "
        "  AND x.version = w.version AND x.namespace = $2 "
        "LEFT JOIN loom.erased_memories e ON e.org = $1 AND e.namespace = $2 "
        "  AND e.memory_id = w.memory_id AND e.erased_at > now() - make_interval(hours => $5)",
        org,
        namespace,
        [UUID(m) for m, _v in by_version],
        [v for _m, v in by_version],
        settings.pg_erasure_evidence_hours,
        *[[key_in_namespace(r)[k] for r in by_version.values()] for k in range(4)],
    )
    out: dict[tuple[str, int], MemoryRow] = {}
    for r in rows:
        at = (r["wanted_id"], int(r["wanted_version"]))
        if r["row"] is not None:
            # Served only under the key ClickHouse's row names: a namespace restored into
            # itself holds the id under another key too.
            held = _hydrate(decode_head(r))
            if identity_key(held) == identity_key(by_version[at]):
                out[at] = held
        elif r["dropped"] and not r["erased"]:
            copy = by_version[at]
            out[at] = copy if r["redacted_at"] is None else _scrubbed(copy, r)
    return out


def _scrubbed(row: MemoryRow, redaction: Mapping[str, Any]) -> MemoryRow:
    """`row` with the text a redaction clears (`_SCRUB_VALUES`) cleared, and the
    redaction's time and reason from its `memory_redactions` row."""
    return row.model_copy(
        update={
            "value": parse_memory_value(REDACTED_VALUE),
            "value_text": REDACTED_VALUE,
            "value_json": "{}",
            "evidence": "",
            "rejection_reason": "",
            "entities": [],
            "concepts": [],
            "redacted_at": to_naive_utc_second(redaction["redacted_at"]),
            "redaction_reason": redaction["redaction_reason"],
        }
    )


async def live_heads(
    org: str, ids: Sequence[str], namespaces: Sequence[str] | None = None
) -> list[IdHead]:
    """`reads.live_heads` from the authority: the head of each key of `org` that carries
    one of `ids`, deleted, rejected and redacted heads included, in `namespaces` when
    given (an empty list reads none). An id that is no UUID and a name Postgres cannot
    store hold no row."""
    if len(ids) > LIVE_HEADS_IDS_MAX:
        raise ValueError(f"live_heads reads at most {LIVE_HEADS_IDS_MAX} ids a call")
    uuids: set[UUID] = set()
    for memory_id in ids:
        try:
            uuids.add(UUID(memory_id))
        except ValueError:
            continue
    if not uuids or pg.unstorable(org):
        return []
    args: list[Any] = [org, sorted(uuids)]
    sql = (
        "SELECT namespace, memory_id, row->>'tombstoned_at' AS deleted_at, "
        "coalesce(row->>'status', 'active') AS head_status, "
        "row->>'redacted_at' IS NOT NULL AS redacted "
        "FROM loom.memory_current WHERE org = $1 AND memory_id = ANY($2::uuid[])"
    )
    if namespaces is not None:
        storable = sorted({ns for ns in namespaces if not pg.unstorable(ns)})
        if not storable:
            return []
        args.append(storable)
        sql += " AND namespace = ANY($3::text[])"
    rows = await pg.fetch(sql + " ORDER BY namespace, memory_id", *args)
    return [
        IdHead(
            namespace=str(r["namespace"]),
            memory_id=str(r["memory_id"]),
            # the ISO text the row holds, to the second (`encode_row`)
            tombstoned_at=datetime.fromisoformat(r["deleted_at"]) if r["deleted_at"] else None,
            status=str(r["head_status"]),
            redacted=bool(r["redacted"]),
        )
        for r in rows
    ]


async def namespaces_of_id(org: str, memory_id: str) -> list[str]:
    """The namespaces of `org` whose live head carries `memory_id`."""
    heads = await live_heads(org, [memory_id])
    return sorted({h.namespace for h in heads if h.tombstoned_at is None})


# A head search may show: not rejected, and not labelled 'high' (no document of it is
# served, whatever ClickHouse still holds).
_SERVABLE = (
    " AND coalesce(c.row->>'status', 'active') <> 'rejected'"
    " AND coalesce(c.row->>'sensitivity', '') <> 'high'"
    # A scrubbed head keeps its hash, so a search document of its old text would still
    # match it.
    " AND c.row->>'redacted_at' IS NULL"
)


async def chunk_heads(
    org: str, ids: Sequence[tuple[str, str, str, str]], *, servable: bool = True
) -> dict[tuple[str, str, str, str], list[tuple[Any, str]]]:
    """For these (namespace, agent, user_id, memory_key), the (value, memory_type) of each
    live head under any session (by default only the unexpired ones search serves): what a
    chunk of that writer is checked by."""
    if not ids:
        return {}
    if servable:
        live = _live_sql(include_tombstoned=False, include_expired=False) + _SERVABLE
    else:
        live = _live_sql(include_tombstoned=False, include_expired=True)
    rows = await pg.fetch(
        "SELECT h.namespace, h.agent, h.user_id, h.memory_key, head.content, "
        "head.content_key, head.memory_type "
        "FROM unnest($2::text[], $3::text[], $4::text[], $5::text[]) "
        "AS h(namespace, agent, user_id, memory_key) "
        # Each writer's heads by index: a plain join may hash every head of the org.
        # OFFSET 0 keeps the planner from turning the probe back into that join.
        f"CROSS JOIN LATERAL (SELECT {fields_sql('c', ('value',))} AS content, "
        f"{key_sql('c')} AS content_key, c.row->>'memory_type' AS memory_type "
        "FROM loom.memory_current c WHERE c.org = $1 AND c.namespace = h.namespace "
        "AND c.memory_key = h.memory_key AND c.agent = h.agent AND c.user_id = h.user_id"
        f"{live} OFFSET 0) head",
        org,
        *[[i[k] for i in ids] for k in range(4)],
    )
    out: dict[tuple[str, str, str, str], list[tuple[Any, str]]] = {}
    for r in rows:
        key = (r["namespace"], r["agent"], r["user_id"], r["memory_key"])
        # As the writer cut it into chunks.
        value = parse_memory_value(open_row(r["content"], r["content_key"]).get("value"))
        out.setdefault(key, []).append((value, str(r["memory_type"] or "")))
    return out


@dataclass(frozen=True)
class ParentHead:
    """What the chunk leg judges a chunk's parent by (`parent_heads`)."""

    status: str
    deleted: bool


@dataclass(frozen=True)
class KeyDates:
    """The newest `temporal_anchor` and `valid_at` over a key's live heads."""

    temporal_anchor: datetime | None
    valid_at: datetime | None


@dataclass(frozen=True)
class ParentRead:
    """A `parent_heads` read: the exact keys' heads, and the parent keys' dates."""

    heads: dict[KeyInNamespace, ParentHead]
    dates: dict[str, KeyDates]


# 'head' rows: the heads of exact keys ($1..$6, `_EXACT_KEYS`). 'dates' rows: the newest
# dates over the live heads of keys $9 under any identity of org $7's namespace $8.
_PARENT_HEADS = f"""
SELECT 'head' AS kind, c.agent, c.user_id, c.session_id, c.memory_key,
       coalesce(c.row->>'status', 'active') AS status,
       c.row->>'tombstoned_at' IS NOT NULL AS deleted,
       NULL::timestamp AS temporal_anchor, NULL::timestamp AS valid_at
{_EXACT_KEYS}
UNION ALL
SELECT 'dates', NULL, NULL, NULL, c.memory_key, NULL, NULL,
       max((c.row->>'temporal_anchor')::timestamp), max((c.row->>'valid_at')::timestamp)
FROM loom.memory_current c
WHERE c.org = $7 AND c.namespace = $8 AND c.memory_key = ANY($9::text[])
  AND c.row->>'tombstoned_at' IS NULL
GROUP BY c.memory_key"""


async def parent_heads(
    org: str, namespace: str, keys: Sequence[KeyInNamespace], memory_keys: Sequence[str]
) -> ParentRead:
    """What the chunk leg reads of its chunks' parents, in one statement. `heads` holds the
    head of each (agent, user_id, session_id, memory_key) of `keys`, deleted ones included;
    a key with no head is absent. `dates` holds, for each of `memory_keys`, the newest
    `temporal_anchor` and `valid_at` over its live heads under any identity, as ClickHouse's
    parent-date join gives them; a key with no live head is absent."""
    exact = [(org, namespace, *k) for k in keys if not pg.unstorable((org, namespace, *k))]
    memory_keys = [k for k in memory_keys if not pg.unstorable(k)]
    out = ParentRead({}, {})
    if (not exact and not memory_keys) or pg.unstorable([org, namespace]):
        return out
    rows = await pg.fetch(_PARENT_HEADS, *_key_arrays(exact), org, namespace, memory_keys)
    for r in rows:
        if r["kind"] == "dates":
            out.dates[r["memory_key"]] = KeyDates(r["temporal_anchor"], r["valid_at"])
        else:
            out.heads[key_in_namespace(r)] = ParentHead(str(r["status"]), bool(r["deleted"]))
    return out


async def usage_rows(
    org: str,
    namespaces: Sequence[str],
    memory_keys: Sequence[str],
    *,
    user_id: str | None = None,
    session_id: str | None = None,
) -> list[dict[str, Any]]:
    """`memory.search`'s `include_usage` rows from the heads, by (org, namespace,
    memory_key): for each (namespace, memory_key) with a live head, every live head's
    memory_id (`mids`) and the greatest `pinned`, `evidence_count` (a head's counter row's
    when greater) and `reinforcement_count` (`reinforcement_base`) over them. Only the
    heads of `user_id` and `session_id` count when given: the copies the reader may see.
    None of those fields is sealed, so the rows are not opened."""
    namespaces = [ns for ns in namespaces if not pg.unstorable(ns)]
    memory_keys = [k for k in memory_keys if not pg.unstorable(k)]
    if not namespaces or not memory_keys or pg.unstorable([org, user_id, session_id]):
        return []
    args: list[Any] = [org, namespaces, memory_keys]
    where = (
        "c.org = $1 AND c.namespace = ANY($2::text[]) AND c.memory_key = ANY($3::text[])"
        " AND c.row->>'tombstoned_at' IS NULL"
    )
    for column, value in (("user_id", user_id), ("session_id", session_id)):
        if value is not None:
            args.append(value)
            where += f" AND c.{column} = ${len(args)}"
    # A field a row leaves out is at its default (`SPARSE_DEFAULTS`): 1 for evidence_count
    # and reinforcement_count, 0 for pinned. `pinned` is cast to boolean because writers
    # store it as 1 or as true.
    sql = f"""
SELECT c.namespace, c.memory_key, array_agg(c.memory_id::text) AS mids,
       coalesce(bool_or((c.row->>'pinned')::boolean), false)::int AS pinned,
       max(greatest(coalesce((c.row->>'evidence_count')::bigint, 1), uc.folded_evidence))
         AS evidence_count,
       max(coalesce((c.row->>'reinforcement_count')::bigint, 1)) AS reinforcement_base
FROM loom.memory_current c {_COUNTERS}
WHERE {where}
GROUP BY c.namespace, c.memory_key"""
    return [dict(r) for r in await pg.fetch(sql, *args)]


async def live_versions(
    org: str, ids: Sequence[tuple[str, str, str, str, str, str, int, str]]
) -> set[tuple[str, str, str, str, str, str, int, str]]:
    """Of these (namespace, agent, user_id, session_id, memory_key, memory_type, version,
    content_sha256) of search documents, the ones whose key has a live head of that type
    ('': any) showing the document's content: the head is at or below the document's
    version (a writer lifts a document's version above a delete's), or the document
    carries the head's content hash, or the newest revision at or below its version holds
    that hash (a change of tags, confidence or expiry writes a revision with the same
    content). A document that carries its row's content hash ('': none read) is also
    refused unless the head holds that hash: the document of a commit a failover lost
    sits above a revision the journal still holds. A version of 0 (a leg that did not
    read it) is refused.

    The newest revision below the head is read from the journal, every partition of which
    a statement on it plans, so only for the documents the heads alone do not decide. One
    whose revisions at or below its version left the journal is kept, since the journal
    no longer tells its content: a later content change publishes a document of its own,
    which replaces it in ClickHouse."""
    if not ids:
        return set()
    rows = await pg.fetch(
        "SELECT h.namespace, h.agent, h.user_id, h.session_id, h.memory_key, h.memory_type, "
        "h.version, h.content_sha256, head.memory_id, head.version AS head_version, "
        "head.content_sha256 AS head_sha FROM unnest($2::text[], $3::text[], $4::text[], "
        "$5::text[], $6::text[], $7::text[], $8::bigint[], $9::text[]) AS h(namespace, agent, "
        "user_id, session_id, memory_key, memory_type, version, content_sha256) "
        # One index probe a document for its head (the six columns are the primary key): a
        # plain join may hash every head of the org, and LIMIT 1 keeps the planner from
        # turning the probe back into that join.
        "CROSS JOIN LATERAL (SELECT c.memory_id, c.version, c.content_sha256 "
        "FROM loom.memory_current c "
        "WHERE c.org = $1 AND c.namespace = h.namespace "
        "AND c.agent = h.agent AND c.user_id = h.user_id AND c.session_id = h.session_id "
        "AND c.memory_key = h.memory_key"
        f"{_live_sql(include_tombstoned=False, include_expired=False)}{_SERVABLE} "
        "AND (h.memory_type = '' OR c.row->>'memory_type' = h.memory_type) "
        "AND (h.content_sha256 = '' OR c.content_sha256 = h.content_sha256) "
        "LIMIT 1) head WHERE h.version > 0",
        org,
        *[[i[k] for i in ids] for k in range(6)],
        [int(i[6]) for i in ids],
        [i[7] for i in ids],
    )
    live, older = [], []
    for r in rows:
        if int(r["head_version"]) <= int(r["version"]) or r["content_sha256"]:
            live.append(r)  # the head is the newest revision at or below it, or its content
        else:
            older.append(r)
    if older:
        live += await _same_content_below(org, older)
    return {
        (
            r["namespace"],
            r["agent"],
            r["user_id"],
            r["session_id"],
            r["memory_key"],
            r["memory_type"],
            int(r["version"]),
            r["content_sha256"],
        )
        for r in live
    }


async def _same_content_below(org: str, docs: Sequence[Mapping[str, Any]]) -> list[Any]:
    """Of `live_versions`' documents below their heads, those whose key's newest revision
    at or below the document's version holds the head's content hash, read from the
    journal above the namespace's floor (a revision there has every later one of its key
    beside it), or that have no such revision there."""
    found = await pg.fetch(
        "SELECT w.i FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::text[], "
        "$7::uuid[], $8::bigint[], $9::text[]) WITH ORDINALITY AS w(namespace, agent, user_id, "
        "session_id, memory_key, memory_id, version, head_sha, i) "
        "WHERE w.head_sha = coalesce((SELECT j.content_sha256 FROM loom.memory_journal j "
        "  WHERE j.org = $1 AND j.memory_id = w.memory_id AND j.namespace = w.namespace "
        "  AND j.user_id = w.user_id AND j.agent = w.agent AND j.session_id = w.session_id "
        "  AND j.memory_key = w.memory_key AND j.version <= w.version "
        f"  AND j.seq > {_floor('$1', 'w.namespace')} ORDER BY j.version DESC LIMIT 1), "
        "w.head_sha)",
        org,
        *[
            [d[col] for d in docs]
            for col in ("namespace", "agent", "user_id", "session_id", "memory_key")
        ],
        [d["memory_id"] for d in docs],
        [int(d["version"]) for d in docs],
        [d["head_sha"] for d in docs],
    )
    return [docs[int(f["i"]) - 1] for f in found]


async def duplicate_status(
    org: str, rows: Sequence[RowKey], *, scope: ReadFilters
) -> list[dedup.DuplicateStatus]:
    """The status, and the canonical a duplicate names, of the live head of each row a
    search pooled in `scope`: what the search's duplicate step hides by. An expired head
    answers too, as `dedup.status_by_rows` does."""
    keys = sorted({(org, *r) for r in rows if r.memory_key and not pg.unstorable((org, *r))})
    if not keys:
        return []
    args: list[Any] = _key_arrays(keys)
    found = await pg.fetch(
        "SELECT c.namespace, c.agent, c.user_id, c.session_id, c.memory_key, "
        "coalesce(c.row->>'status', 'active') AS row_status, "
        "c.row->>'duplicate_of' AS canonical_id"
        + _EXACT_KEYS
        + "WHERE c.row->>'tombstoned_at' IS NULL"
        + _scope_sql(scope, args),
        *args,
    )
    return [dedup.DuplicateStatus.from_row(r) for r in found]


async def fold_usage(
    targets: Sequence[tuple[str, str, str, int, int, datetime | None]],
) -> int:
    """The usage fold's counters in loom.memory_usage_counters, each only raised:
    (org, namespace, memory_id, evidence_count, recall_count, last_recalled_at), one entry
    per memory, since a duplicate fails the ON CONFLICT statement
    (docs/architecture/storage-authority.md#usage-counters). Returns the number of
    counter rows written."""
    targets = [t for t in targets if not pg.unstorable(t[:2])]
    if not targets:
        return 0
    done = await pg.execute(
        """
        -- A MATERIALIZED CTE drops covered targets before any head is read: the fold
        -- re-reads its visibility window and the reconcile walk a day of totals, so most
        -- are covered, and ON CONFLICT would lock every row it reaches, even for no change.
        WITH short AS MATERIALIZED (
            SELECT t.org, t.namespace, t.memory_id, t.ev, t.rc, t.lra
            FROM unnest($1::text[], $2::text[], $3::uuid[], $4::bigint[], $5::bigint[],
                        $6::timestamp[]) AS t(org, namespace, memory_id, ev, rc, lra)
            WHERE (t.ev > 1 OR t.rc > 0 OR t.lra IS NOT NULL)
              AND NOT EXISTS (
                SELECT 1 FROM loom.memory_usage_counters x
                WHERE x.org = t.org AND x.namespace = t.namespace
                  AND x.memory_id = t.memory_id
                  AND x.evidence_count >= t.ev AND x.recall_count >= t.rc
                  AND (t.lra IS NULL OR x.last_recalled_at >= t.lra)))
        INSERT INTO loom.memory_usage_counters AS u
            (org, namespace, memory_id, evidence_count, recall_count, last_recalled_at)
        SELECT s.org, s.namespace, s.memory_id, s.ev, s.rc, s.lra
        FROM short s
        WHERE EXISTS (
            SELECT 1 FROM loom.memory_current c
            WHERE c.org = s.org AND c.memory_id = s.memory_id AND c.namespace = s.namespace
              AND c.row->>'tombstoned_at' IS NULL)
        -- In the primary key's order, so two folds overlapping at a leader handover lock
        -- the counter rows alike and never deadlock.
        ORDER BY s.org COLLATE "C", s.namespace COLLATE "C", s.memory_id
        ON CONFLICT (org, namespace, memory_id) DO UPDATE SET
            evidence_count = greatest(u.evidence_count, EXCLUDED.evidence_count),
            recall_count = greatest(u.recall_count, EXCLUDED.recall_count),
            last_recalled_at = greatest(u.last_recalled_at, EXCLUDED.last_recalled_at)
        """,
        [t[0] for t in targets],
        [t[1] for t in targets],
        [UUID(str(t[2])) for t in targets],
        [int(t[3]) for t in targets],
        [int(t[4]) for t in targets],
        [to_naive_utc_second(t[5]) if t[5] is not None else None for t in targets],
    )
    return int(done.split()[-1])


async def live_heads_in(
    org: str,
    namespace: str,
    *,
    user_id: str | None = None,
    agent: str | None = None,
    after: IdentityKey | None = None,
    limit: int = 1000,
) -> list[dict[str, Any]]:
    """A page of a namespace's live heads (of one user and/or one agent when given) in
    key order, the next after the key `after`."""
    if pg.unstorable((org, namespace, user_id or "", agent or "")):
        return []  # no head holds what Postgres cannot store
    args: list[Any] = [org, namespace, limit]
    where = "org = $1 AND namespace = $2 AND row->>'tombstoned_at' IS NULL"
    if user_id is not None:
        args.append(user_id)
        where += f" AND user_id = ${len(args)}"
    if agent is not None:
        args.append(agent)
        where += f" AND agent = ${len(args)}"
    if after is not None:
        args += list(after[2:])
        n = len(args)
        where += (
            f" AND (agent, user_id, session_id, memory_key) > (${n - 3}, ${n - 2}, ${n - 1}, ${n})"
        )
    rows = await pg.fetch(
        f"SELECT {_COUNTED_ROW} FROM loom.memory_current c {_COUNTERS} WHERE {where} "
        "ORDER BY org, namespace, agent, user_id, session_id, memory_key LIMIT $3",
        *args,
    )
    return [_counted(r) for r in rows]


async def held_in(
    org: str,
    namespace: str,
    *,
    keys: Sequence[str],
    after: KeyInNamespace | None = None,
    limit: int = 5000,
) -> list[tuple[KeyInNamespace, bool]]:
    """A page of the namespace's heads whose key is one of `keys`, deleted ones included,
    in key order after `after`, each with whether it is a namespace definition: what the
    namespace holds or has held, its publication to ClickHouse owed or not."""
    if pg.unstorable((org, namespace)):
        return []
    args: list[Any] = [org, namespace, limit]
    where = "org = $1 AND namespace = $2"
    if after is not None:
        args += list(after)
        where += " AND (agent, user_id, session_id, memory_key) > ($4, $5, $6, $7)"
    args.append([k for k in keys if not pg.unstorable(k)])
    where += f" AND memory_key = ANY(${len(args)}::text[])"
    rows = await pg.fetch(
        "SELECT agent, user_id, session_id, memory_key, row->>'memory_type' AS memory_type "
        f"FROM loom.memory_current WHERE {where} "
        "ORDER BY org, namespace, agent, user_id, session_id, memory_key LIMIT $3",
        *args,
    )
    return [(key_in_namespace(r), is_namespace_definition(dict(r))) for r in rows]


async def unpublished_keepers(
    org: str, namespace: str, agent: str, user_id: str, shas: Sequence[str], *, scope: Any
) -> list[dict[str, Any]]:
    """The keys of one identity (any session) committed with one of the content hashes
    `shas` whose memory row ClickHouse is still owed, in `scope`: the keepers an identity
    dedup that reads ClickHouse cannot see yet (a write answered at its commit).
    `head_sha`, `session_id`, `memory_key` and `memory_id`; the caller still checks each
    against its head. Read through the namespace's deliveries still owing the row; a
    parked one (ClickHouse kept refusing it) is left out, and the connection's statement
    timeout bounds the read."""
    if not shas or pg.unstorable((org, namespace, agent, user_id)):
        return []
    args: list[Any] = [org, namespace, agent, user_id, list(shas), MEMORY_ROW]
    scoped = ""
    if scope.narrowed:
        args.append(scope.user_id)
        scoped += f" AND j.user_id = ${len(args)}"
        if scope.scope == "own_session":
            args.append(scope.session_id)
            scoped += f" AND j.session_id = ${len(args)}"
    rows = await pg.fetch(
        "SELECT DISTINCT j.content_sha256 AS head_sha, j.session_id, j.memory_key, "
        "j.memory_id::text AS memory_id "
        f"FROM loom.memory_deliveries d JOIN loom.memory_journal j ON {_POINTED} "
        "WHERE d.org = $1 AND d.namespace = $2 "
        f"AND {_OWED_DELIVERY} AND d.targets & $6 <> 0 "
        "AND j.user_id = $4 AND j.agent = $3 AND j.content_sha256 = ANY($5::text[])"
        f"{scoped}",
        *args,
    )
    return [dict(r) for r in rows]


async def live_keys(
    org: str, namespace: str, keys: Sequence[str], *, deleted: bool = False
) -> set[str]:
    """Which of `keys` have a live head in `namespace`, in any identity; with `deleted`,
    a head of any kind, a deleted one too. Each key is one probe that ends at its first
    such head, so a key every identity of the namespace holds reads one of them."""
    wanted = [k for k in keys if not pg.unstorable(k)]  # no head holds one Postgres cannot store
    if not wanted or pg.unstorable((org, namespace)):
        return set()
    live = "" if deleted else " AND c.row->>'tombstoned_at' IS NULL"
    rows = await pg.fetch(
        "SELECT w.memory_key FROM unnest($3::text[]) AS w(memory_key) WHERE EXISTS ("
        "SELECT 1 FROM loom.memory_current c WHERE c.org = $1 AND c.namespace = $2 "
        f"AND c.memory_key = w.memory_key{live})",
        org,
        namespace,
        wanted,
    )
    return {str(r["memory_key"]) for r in rows}


async def consolidated_heads(org: str, namespace: str, source_key: str) -> list[dict[str, Any]]:
    """The key and tags of each live consolidated head of `namespace` built from
    `source_key` (`src:<key>`)."""
    if pg.unstorable((org, namespace, source_key)):
        return []
    rows = await pg.fetch(
        "SELECT org, namespace, agent, user_id, session_id, memory_key, row->'tags' AS tags "
        "FROM loom.memory_current WHERE org = $1 AND namespace = $2 AND consolidated "
        "AND row->'tags' ? $3 AND row->>'tombstoned_at' IS NULL",
        org,
        namespace,
        f"src:{source_key}",
    )
    return [dict(r) for r in rows]


async def live_key_heads(
    org: str, namespace: str, keys: Sequence[str], *, scope: Any, status: str = ""
) -> list[dict[str, Any]]:
    """The live heads of `keys` in `namespace`, of every identity `scope` may read: what a
    write's same-key read decides on, current at the commit, where ClickHouse may not
    hold a write that answered at it yet. `status` keeps the heads in that status alone,
    so a caller that wants one status fetches no whole row of another."""
    wanted = sorted({k for k in keys if not pg.unstorable(k)})
    if not wanted or pg.unstorable((org, namespace)):
        return []  # no head holds what Postgres cannot store
    args: list[Any] = [org, namespace, wanted]
    in_status = ""
    if status:
        args.append(status)
        in_status = f" AND coalesce(row->>'status', 'active') = ${len(args)}"
    rows = await pg.fetch(
        f"SELECT {_COUNTED_ROW} FROM loom.memory_current c {_COUNTERS} "
        "WHERE org = $1 AND namespace = $2 "
        "AND memory_key = ANY($3::text[]) AND row->>'tombstoned_at' IS NULL"
        f"{in_status}{_scope_sql(scope, args)}",
        *args,
    )
    return [_counted(r) for r in rows]


async def live_sibling_heads(
    org: str, namespace: str, bases: Sequence[str], suffix: str
) -> list[dict[str, Any]]:
    """The heads in `namespace`, of every identity, whose key is a base key of `bases`
    followed by a match of `suffix` (a regular expression anchored at the end): each
    one's key, id and status, without its row, for `fact_ids_by_keys`."""
    wanted = sorted({b for b in bases if not pg.unstorable(b)})
    if not wanted or pg.unstorable((org, namespace)):
        return []  # no head holds what Postgres cannot store
    rows = await pg.fetch(
        "SELECT memory_key, memory_id::text AS memory_id,"
        " coalesce(row->>'status', 'active') AS status FROM loom.memory_current"
        " WHERE org = $1 AND namespace = $2 AND row->>'tombstoned_at' IS NULL"
        " AND memory_key ~ $3 AND regexp_replace(memory_key, $3, '') = ANY($4::text[])",
        org,
        namespace,
        suffix,
        wanted,
    )
    return [dict(r) for r in rows]


async def newest_live_ids(
    org: str, pairs: Iterable[tuple[str, str]], *, scope: Any
) -> list[dict[str, Any]]:
    """`usage.newest_key_ids` from the authority: for each (namespace, memory_key), the live
    head inside `scope` with the newest `updated_at`, the later commit on a tie, read through
    `memory_current_by_key` (storage-authority.md, usage credit)."""
    wanted = sorted({p for p in pairs if not pg.unstorable(p)})
    if not wanted or pg.unstorable(org):
        return []  # no head holds what Postgres cannot store
    args: list[Any] = [org, [ns for ns, _k in wanted], [k for _ns, k in wanted]]
    sql = f"""
        SELECT h.memory_id::text AS memory_id, k.ns AS namespace, k.key AS memory_key
        FROM unnest($2::text[], $3::text[]) AS k(ns, key)
        CROSS JOIN LATERAL (
            SELECT memory_id FROM loom.memory_current
            WHERE org = $1 AND namespace = k.ns AND memory_key = k.key
              AND row->>'tombstoned_at' IS NULL{_scope_sql(scope, args)}
            ORDER BY (row->>'updated_at') COLLATE "C" DESC, seq DESC
            LIMIT 1
        ) AS h
        """
    return [dict(r) for r in await pg.fetch(sql, *args)]


async def update_key_candidates(
    org: str,
    namespace: str,
    memory_key: str,
    *,
    scope: Any,
    agent: str | None = None,
    user_id: str | None = None,
    session_id: str | None = None,
) -> list[dict[str, Any]]:
    """At most ten live revision candidates, including expired heads, without values."""
    if pg.unstorable((org, namespace, memory_key, agent or "", user_id or "", session_id or "")):
        return []  # no head holds what Postgres cannot store
    args: list[Any] = [org, namespace, memory_key]
    where = (
        "org = $1 AND namespace = $2 AND memory_key = $3 "
        "AND row->>'tombstoned_at' IS NULL "
        "AND coalesce(row->>'status', 'active') IN ('active', 'duplicate', 'conflicted')"
    )
    for column, value in (("agent", agent), ("user_id", user_id), ("session_id", session_id)):
        if value is not None:
            args.append(value)
            where += f" AND {column} = ${len(args)}"
    where += _scope_sql(scope, args)
    rows = await pg.fetch(
        "SELECT memory_id, agent, user_id, session_id, version, "
        "coalesce(row->>'status', 'active') AS status FROM loom.memory_current "
        f"WHERE {where} ORDER BY version DESC LIMIT 10",
        *args,
    )
    return [
        {**dict(r), "memory_id": str(r["memory_id"]), "version": int(r["version"])} for r in rows
    ]


async def live_heads_of(
    org: str, namespace: str, agent: str, user_id: str, memory_key: str
) -> list[dict[str, Any]]:
    """Every session's live head of one user's key."""
    if pg.unstorable((org, namespace, agent, user_id, memory_key)):
        return []  # no head holds what Postgres cannot store
    rows = await pg.fetch(
        f"SELECT {_COUNTED_ROW} FROM loom.memory_current c {_COUNTERS} "
        "WHERE org = $1 AND namespace = $2 "
        "AND agent = $3 AND user_id = $4 AND memory_key = $5 "
        "AND row->>'tombstoned_at' IS NULL",
        org,
        namespace,
        agent,
        user_id,
        memory_key,
    )
    return [_counted(r) for r in rows]


# The fields a redaction matches on: the heads' key columns and `row` fields, and the
# journal's metadata (`_meta`), which holds whether or not its payload does.
_HEAD_FIELDS = {
    "agent": "agent",
    "session_id": "session_id",
    "memory_key": "memory_key",
    "memory_type": "row->>'memory_type'",
    "source_trace": "row->>'source_trace'",
    "redacted_at": "row->>'redacted_at'",
}
# The revisions' key arm's fields (the profile arm reads `_PROFILE_REVISION_FIELDS`), for
# the scrub of `loom.memory_revisions`, which its writers fill until the journal replaces it.
_REVISION_FIELDS = {f: _meta(f) for f in ("agent", "session_id", "memory_key", "redacted_at")}
# A profile revision keeps its payload for good, so the revisions' profile reach matches
# on `row`.
_PROFILE_REVISION_FIELDS = {f: f"row->>'{f}'" for f in _HEAD_FIELDS}


def _profile_built_from(f: Mapping[str, str]) -> str:
    """A profile row of the user ($3) built from the memory ($4): what a redaction of it
    reaches. The ids are read before a move's marker (`delete_marks.trace_body`)."""
    body = f"split_part({f['source_trace']}, E'\\nmoved:', 1)"
    return (
        f"user_id = $3 AND {f['agent']} = '-' AND {f['memory_type']} = 'profile' "
        f"AND starts_with({f['source_trace']}, 'profile.fold:') "
        f"AND $4::uuid::text = ANY (regexp_split_to_array({body}, '[:,]'))"
    )


# Every statement of `redact` binds a prefix of one layout: $1 org, $2 namespace, $3
# user_id, $4 memory_id, $5 agent, $6 session_id, $7 memory_key, $8 version, $9 the
# copies, $10 the redaction's time, $11 its reason.
def _redacted_in(
    f: Mapping[str, str], p: Mapping[str, str], *, row: str = "row", scrubbed_too: bool = False
) -> str:
    """The redacted version of the key and the later versions of the key that copy its
    text (`$9`, `redaction_lineage.later_copies`), and the user's profile versions folded
    from the memory: the rows `redaction._REDACTED_ROWS` chooses, in the table whose
    fields are `f` (the key arm) and `p` (the profile arm) and whose stored row is `row`.
    The named version takes the latest call's time and reason; a copy or a profile version
    already scrubbed keeps its first, and is left out unless `scrubbed_too` (a retry waits
    out its publishers all the same). One redacted with its rejection reason left, as a
    build one release behind leaves it, is not scrubbed yet (`redaction._UNSCRUBBED`)."""
    key = (
        f"user_id = $3 AND {f['agent']} = $5 AND {f['session_id']} = $6 AND {f['memory_key']} = $7"
    )
    reason_left = f"{row}->>'rejection_reason' <> ''"
    unscrubbed = "" if scrubbed_too else f" AND ({f['redacted_at']} IS NULL OR {reason_left})"
    profile_unscrubbed = (
        "" if scrubbed_too else f" AND ({p['redacted_at']} IS NULL OR {reason_left})"
    )
    return (
        f"org = $1 AND namespace = $2 AND (({key} AND memory_id = $4::uuid AND (version = $8 "
        f"OR (version = ANY($9::bigint[]){unscrubbed}))) "
        f"OR ({_profile_built_from(p)}{profile_unscrubbed}))"
    )


_REDACTED_HEADS = _redacted_in(_HEAD_FIELDS, _HEAD_FIELDS)
_REDACTED_REVISIONS = _redacted_in(_REVISION_FIELDS, _PROFILE_REVISION_FIELDS)
# `loom.memory_journal`'s rows: typed key columns, the rest in its payload's row.
_PAYLOAD_FIELDS = {
    **_HEAD_FIELDS,
    **{f: f"{_PAYLOAD_ROW}->>'{f}'" for f in ("memory_type", "source_trace", "redacted_at")},
}
_REDACTED_PAYLOADS = _redacted_in(_PAYLOAD_FIELDS, _PAYLOAD_FIELDS, row=_PAYLOAD_ROW)
_REDACTED_EVER = _redacted_in(_PAYLOAD_FIELDS, _PAYLOAD_FIELDS, row=_PAYLOAD_ROW, scrubbed_too=True)
# The journal's profile rows of the user built from the memory, redacted or not.
_PROFILE_ROWS = (
    "FROM loom.memory_journal WHERE org = $1 AND namespace = $2 AND "
    + _profile_built_from(_PAYLOAD_FIELDS)
)
# The cleared value of each column the ClickHouse scrub clears (`redaction._MEMORY_SCRUB`).
_SCRUB_VALUES = {
    "value": f"'{REDACTED_VALUE}'",
    "value_json": "'{}'",
    "evidence": "''",
    "rejection_reason": "''",
    "entities": "'[]'::jsonb",
    "concepts": "'[]'::jsonb",
}


def _scrubbed_row(row: str) -> str:
    """`row` with the columns the ClickHouse scrub clears cleared, a sealed row's
    ciphertext with them, and the redaction's time and reason ($10, $11)."""
    return (
        f"({row} - '{SEALED}' - '{VALUE_LEN}') || jsonb_build_object("
        + "".join(f"'{col}', {value}, " for col, value in _SCRUB_VALUES.items())
        + "'redacted_at', $10::text, 'redaction_reason', $11::text)"
    )


_SCRUBBED = _scrubbed_row("row")
_SCRUBBED_PAYLOAD = f"jsonb_set(payload, '{{row}}', {_scrubbed_row(_PAYLOAD_ROW)})"


# A redaction's advance of its namespace's generation, which owes ClickHouse nothing.
_ADVANCE = (
    "INSERT INTO loom.scope_generations AS g (org, scope, generation) VALUES ($1, $2, 1) "
    "ON CONFLICT (org, scope) DO UPDATE SET generation = g.generation + 1"
)


async def redact(
    key: IdentityKey,
    memory_id: str,
    version: int,
    *,
    when: datetime,
    reason_blob: str,
    head: tuple[str, int] | None,
    delivered: Sequence[Version],
    profiles: Sequence[tuple[str, str]],
) -> tuple[list[float], list[int]]:
    """`memory.redact` on the authority: the same rows' text, in the heads, the revision
    journal and `loom.memory_journal`, their staged vectors, and the memory's content in the
    jobs that carry it (`jobs.scrub_memory`), with a `loom.memory_redactions` row for each
    revision it scrubs, in one transaction. `key` is the redacted
    version's key and `head` the (memory_id, version) of its live head the caller checked,
    None for none: a head written or restored there since answers 503, and the retry checks
    it again. `delivered` are the key's versions of the memory from the redacted one on
    and `profiles` the (session_id, memory_key) of the user's profile keys built from the
    memory, both as ClickHouse holds them: the journal holds only its horizon's. Returns the
    seconds left on the leases of the scrubbed revisions' deliveries and jobs, whose holders
    may still be sending the old text (`pg.wait_out`), and the later copies of the version
    on the key, redacted now or before."""
    org, namespace, agent, user_id, session_id, memory_key = key
    mid = UUID(str(memory_id))
    checked = None if head is None else (UUID(str(head[0])), int(head[1]))
    async with pg.transaction() as conn:
        await pg.bound_lock_waits(conn)
        # The key's head and the heads of the profile keys with a revision built from the
        # memory (`profile_keys_built_from`, the handler's check), locked in key order, as
        # a commit takes them: a write or a lock since that check refuses the redact here,
        # under the row lock.
        key_args = (org, namespace, user_id, mid, agent, session_id, memory_key)
        locked = await conn.fetch(
            f"SELECT {HEAD_COLUMNS} FROM loom.memory_current c "
            "WHERE c.org = $1 AND c.namespace = $2 "
            "AND ((c.agent, c.user_id, c.session_id, c.memory_key) = ($5, $3, $6, $7) "
            "OR (c.agent = '-' AND c.user_id = $3 AND (c.session_id, c.memory_key) "
            f"IN (SELECT session_id, memory_key {_PROFILE_ROWS} "
            "UNION ALL SELECT * FROM unnest($8::text[], $9::text[])))) "
            f"{_KEY_ORDER} FOR UPDATE OF c",
            *key_args,
            [p[0] for p in profiles],
            [p[1] for p in profiles],
        )
        heads = await _with_keys(conn, locked)
        live = None
        for stored in heads:
            row = decode_head(stored)
            _lock.assert_unlocked(_hydrate(row), "delete", op="memory.redact")
            if identity_key(row) == key and row.get("tombstoned_at") is None:
                live = (UUID(str(row["memory_id"])), int(row["version"]))
        if live != checked:
            raise AdmissionContendedError("the memory was written while it was redacted")
        # Then the namespace's generation, before the deliveries, in a commit's lock order:
        # no commit lands in the namespace until this one ends, and one that judged it
        # before this advance judges again, and so sees the redaction
        # (`_refuse_moved_sources`). Its seq has no revision, as an erasure's advance has
        # none (`pg_admission._gap`).
        await conn.execute(_ADVANCE, org, namespace)
        # The key's versions from the redacted one on, the journal's and ClickHouse's: a
        # namespace restored into itself under another agent holds the same id under a
        # second key.
        journal = await conn.fetch(
            "SELECT DISTINCT version, content_sha256 FROM loom.memory_journal "
            "WHERE org = $1 AND namespace = $2 AND user_id = $3 AND memory_id = $4 "
            "AND agent = $5 AND session_id = $6 AND memory_key = $7 AND version >= $8",
            *key_args,
            int(version),
        )
        history = [Version(int(r["version"]), r["content_sha256"]) for r in journal]
        copies = later_copies(
            sorted([*history, *delivered]),
            int(version),
            live=live[1] if live and live[0] == mid else None,
        )
        redacted_args = (*key_args, int(version), copies)
        args = (*redacted_args, to_naive_utc_second(when).isoformat(), reason_blob)
        await conn.execute(
            f"UPDATE loom.memory_current SET row = {_SCRUBBED} WHERE {_REDACTED_HEADS}", *args
        )
        # Then the deliveries, before the revisions, as an erasure takes them: locked
        # before their leases are read; fenced with a new token, the ended lease kept in
        # `fenced_until` for a retry and an erasure to wait out (storage-authority.md).
        # Matched by seq, not by the journal row each points at: a carry-forward that
        # repoints one while this waits for its lock leaves it matched.
        leases = await conn.fetch(
            "WITH locked AS ("
            f"  SELECT d.org, d.namespace, d.seq, {pg.LEASE_LEFT_S} AS left_s "
            "  FROM loom.memory_deliveries d WHERE (d.org, d.namespace, d.seq) IN ("
            f"    SELECT org, namespace, seq FROM loom.memory_journal WHERE {_REDACTED_EVER}) "
            "  ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d), "
            "fenced AS ("
            "  UPDATE loom.memory_deliveries d SET lease_token = d.lease_token + 1, held = false, "
            "    fenced_until = GREATEST(d.fenced_until, NULLIF(d.lease_until, 'infinity')), "
            "    lease_until = CASE WHEN d.lease_until = 'infinity' THEN d.lease_until "
            "    ELSE LEAST(d.lease_until, now()) END FROM locked "
            "  WHERE (d.org, d.namespace, d.seq) = (locked.org, locked.namespace, locked.seq)) "
            "SELECT left_s FROM locked",
            *redacted_args,
        )
        # A payload cleared after its delivery has nothing to scrub here: its columns
        # say it is redacted, and ClickHouse's scrub reaches its text. Each revision it
        # scrubs records the redaction for ClickHouse history reads, with its identity.
        await conn.execute(
            "WITH scrubbed AS ("
            f"UPDATE loom.memory_revisions SET row = {_SCRUBBED}, redacted_at = $10, "
            f"redaction_reason = $11 WHERE {_REDACTED_REVISIONS} "
            "RETURNING org, memory_id, version, namespace, "
            f"{_meta('agent')} AS agent, user_id, {_meta('session_id')} AS session_id) "
            "INSERT INTO loom.memory_redactions (org, memory_id, version, namespace, agent, "
            "user_id, session_id, redacted_at, reason) "
            "SELECT org, memory_id, version, namespace, agent, user_id, session_id, "
            "$10::timestamp AT TIME ZONE 'UTC', $11 FROM scrubbed "
            "ON CONFLICT (org, memory_id, version) DO UPDATE "
            "SET redacted_at = EXCLUDED.redacted_at, reason = EXCLUDED.reason",
            *args,
        )
        # The same rows in the journal, so a later send of one publishes the scrubbed text,
        # and every staged vector of a version it scrubs, now or before: a send never
        # publishes vectors of the redacted text. The revisions hold every version the
        # journal does, so the redaction rows above name every version scrubbed here.
        await conn.execute(
            f"UPDATE loom.memory_journal SET payload = {_SCRUBBED_PAYLOAD} "
            f"WHERE {_REDACTED_PAYLOADS}",
            *args,
        )
        await conn.execute(
            "DELETE FROM loom.memory_vector_stage WHERE org = $1 AND namespace = $2 "
            "AND (memory_id, version) IN ("
            f"SELECT memory_id, version FROM loom.memory_journal WHERE {_REDACTED_EVER})",
            *redacted_args,
        )
        # The memory's content in the jobs that carry it; their runs may still send the old
        # text until their leases end.
        job_leases = await jobs.scrub_memory(conn, org, namespace, mid)
    return [float(r["left_s"]) for r in leases] + job_leases, copies


async def key_versions(key: IdentityKey, memory_ids: Sequence[str]) -> list[Version]:
    """The journal's versions of `key` under `memory_ids`, each with its content hash:
    `redaction.key_versions` for the revisions ClickHouse may not hold yet."""
    org, namespace, agent, user_id, session_id, memory_key = key
    rows = await pg.fetch(
        "SELECT DISTINCT version, content_sha256 FROM loom.memory_journal "
        "WHERE org = $1 AND memory_id = ANY($2::uuid[]) AND namespace = $3 AND user_id = $4 "
        "AND agent = $5 AND session_id = $6 AND memory_key = $7",
        org,
        [UUID(str(m)) for m in memory_ids],
        namespace,
        user_id,
        agent,
        session_id,
        memory_key,
    )
    return [Version(int(r["version"]), r["content_sha256"]) for r in rows]


async def held_revisions(
    org: str,
    namespace: str,
    memory_key: str,
    versions: Sequence[tuple[str, str, str, str, int]],
) -> set[tuple[str, int]]:
    """Of these (memory_id, agent, user_id, session_id, version) of `memory_key`, read
    from ClickHouse's history, the (memory_id, version) the authority holds or may have
    dropped from its journal: a commit a failover lost is a version ClickHouse alone holds.
    A version is lost when the journal lacks it and no drop can have taken it
    (`_dropped_through`, over every memory of the page). An id that is no UUID and a name
    Postgres cannot store name no revision."""
    wanted: list[tuple[UUID, str, str, str, int]] = []
    for memory_id, agent, user_id, session_id, version in versions:
        try:
            mid = UUID(memory_id)
        except ValueError:
            continue
        if not pg.unstorable((agent, user_id, session_id)):
            wanted.append((mid, agent, user_id, session_id, int(version)))
    if not wanted or pg.unstorable((org, namespace, memory_key)):
        return set()
    # Whether the journal holds each version is one read of the memories' rows, and the
    # version a drop may have taken one read for each identity over every memory of the
    # page, not one for each version. The id may sit under another key too (a namespace
    # restored into itself).
    dropped = _dropped_through("k", "$3", "$4::uuid[]")
    rows = await pg.fetch(
        "WITH w AS (SELECT * FROM unnest($4::uuid[], $5::text[], $6::text[], $7::text[], "
        "$8::bigint[]) AS w(memory_id, agent, user_id, session_id, version)), "
        "held AS MATERIALIZED (SELECT j.memory_id, j.version, j.agent, j.user_id, j.session_id "
        "FROM loom.memory_journal j WHERE j.org = $1 AND j.memory_id = ANY($4::uuid[]) "
        "AND j.namespace = $2 AND j.memory_key = $3), "
        f"keys AS MATERIALIZED (SELECT k.agent, k.user_id, k.session_id, {dropped} AS dropped "
        "FROM (SELECT DISTINCT agent, user_id, session_id FROM w) k) "
        "SELECT w.memory_id::text AS memory_id, w.version FROM w "
        "JOIN keys USING (agent, user_id, session_id) WHERE w.version <= keys.dropped "
        "OR (w.memory_id, w.version, w.agent, w.user_id, w.session_id) IN (SELECT * FROM held)",
        org,
        namespace,
        memory_key,
        *[[w[k] for w in wanted] for k in range(5)],
    )
    return {(str(r["memory_id"]), int(r["version"])) for r in rows}


async def revisions_since(
    org: str, namespace: str, after: int, through: int
) -> list[dict[str, Any]] | None:
    """The journal's revisions of seqs `after` (excluded) through `through`, or None when
    the gap reaches below the namespace's journal floor: a gap read that cannot see a row."""
    return await _gap_rows(pg.fetch, org, namespace, after, through)


# ---- reconcile after a restore ----------------------------------------------------


def republish_targets(row: Mapping[str, Any], *, is_head: bool) -> int:
    """What a revision ClickHouse may have lost owes again (`loom reconcile`): its memory
    row and audit row; and for the key's head, its search document when it is embedded,
    else the retirement of whatever vectors ClickHouse holds below it (a delete, a
    redaction, a sensitivity change), and a deleted decision's record."""
    targets = MEMORY_ROW | AUDIT_ROW
    if is_head:
        live = row.get("tombstoned_at") is None and embedded(row)
        targets |= SEARCH_DOC if live else OLD_VECTORS
        if deleted_decision(row):
            targets |= DECISION_RECORD
    return targets


# A row of `loom.memory_revisions` (`r`), or for one whose payload was cleared the head
# `c` it still is, as the journal stores it (`slim_row`).
_REVISION_SOURCE = "coalesce(r.row, c.row)"
_SLIM_REVISION = (
    f"({_REVISION_SOURCE} - '{{{','.join(TYPED_HEAD_FIELDS)}}}'::text[]) "
    f"|| jsonb_build_object('tags', coalesce({_REVISION_SOURCE}->'tags', '[]'::jsonb))"
)
# Each delivery an older build wrote (`committed_at` NULL) pointed at a journal copy of its
# revision, written now. A revision whose payload was cleared copies its key's head when
# the head is that revision; one cleared and since superseded has nothing to send, and its
# delivery points at no row, so its claim parks it (`PAYLOAD_CLEARED`). Up to $4 of them
# after ($1, $2, $3) in key order, locked first: a second process booting at once waits,
# then finds them pointed.
_POINT_AT_JOURNAL = f"""
WITH due AS (
    SELECT d.org, d.namespace, d.seq FROM loom.memory_deliveries d
    WHERE d.committed_at IS NULL AND (d.org, d.namespace, d.seq) > ($1, $2, $3)
    ORDER BY d.org, d.namespace, d.seq LIMIT $4 FOR UPDATE OF d
), copied AS (
    INSERT INTO loom.memory_journal ({JOURNAL_COLUMNS})
    SELECT r.org, r.namespace, r.seq, now(), r.user_id,
           coalesce(r.agent, r.row->>'agent', c.agent, ''),
           coalesce(r.session_id, r.row->>'session_id', c.session_id, ''),
           coalesce(r.memory_key, r.row->>'memory_key', c.memory_key, ''),
           r.memory_id, r.version, r.content_sha256, r.actor, r.source_class, r.request_id,
           jsonb_build_object('row', {_SLIM_REVISION}, 'audit', r.audit)
    FROM due JOIN loom.memory_revisions r USING (org, namespace, seq)
    LEFT JOIN loom.memory_current c ON c.org = r.org AND c.memory_id = r.memory_id
        AND c.namespace = r.namespace AND c.seq = r.seq
    WHERE {_REVISION_SOURCE} IS NOT NULL
    ON CONFLICT DO NOTHING
)
UPDATE loom.memory_deliveries d SET committed_at = now() FROM due
WHERE (d.org, d.namespace, d.seq) = (due.org, due.namespace, due.seq)
RETURNING d.org, d.namespace, d.seq
"""


async def point_old_deliveries(*, batch: int = 1000) -> int:
    """Point every delivery an older build wrote at a journal copy of its revision
    (`_POINT_AT_JOURNAL`), `batch` at a time, each batch its own transaction, so a large
    backlog stays within the statement timeout: a server's boot, once the current hour's
    partition exists (`pg_journal.prepare`), and before its workers claim one. How many
    it pointed."""
    pointed = 0
    last: tuple[str, str, int] = ("", "", -1)
    while True:
        rows = await pg.fetch(_POINT_AT_JOURNAL, *last, batch)
        if not rows:
            break
        pointed += len(rows)
        last = max((r["org"], r["namespace"], int(r["seq"])) for r in rows)
    if pointed:
        log.info("pg_memory: %d deliveries pointed at the journal", pointed)
    return pointed


async def hold_for_republish(after: datetime, *, batch: int = 1000) -> int:
    """Owe again every revision the journal holds committed after `after`, as deliveries
    held parked (`lease_until` infinity, `fenced_until` now, so an erasure waits nothing for
    them) and marked `HELD_BY_RECONCILE`; merged into a delivery the revision still owes.
    The journal keeps every revision committed after a backup the restore runbook allows
    (its horizon is twice the backup interval and an hour); a revision copied forward still
    owes its delivery and is held again too. Returns how many it held."""
    marked = 0
    last: tuple[str, str, int] = ("", "", -1)
    while True:
        rows = await pg.fetch(
            f"SELECT DISTINCT ON (j.org, j.namespace, j.seq) j.org, j.namespace, j.seq, {_JOURNAL} "
            "FROM loom.memory_journal j WHERE j.committed_at > $1 "
            "AND (j.org, j.namespace, j.seq) > ($2, $3, $4) "
            "ORDER BY j.org, j.namespace, j.seq, j.committed_at DESC LIMIT $5",
            after,
            *last,
            batch,
        )
        if not rows:
            return marked
        decoded = [decode_head(r) for r in rows]
        heads = await heads_by_keys([identity_key(d) for d in decoded], include_tombstoned=True)
        targets = []
        for d in decoded:
            head = heads.get(identity_key(d))
            is_head = head is not None and int(head["version"]) == int(d["version"])
            targets.append(republish_targets(d, is_head=is_head))
        marked += await hold([(r["org"], r["namespace"], int(r["seq"])) for r in rows], targets)
        tail = rows[-1]
        last = (tail["org"], tail["namespace"], int(tail["seq"]))


async def hold(seqs: Sequence[tuple[str, str, int]], targets: Sequence[int]) -> int:
    """Owe these revisions `targets` again, as deliveries held parked (`lease_until`
    infinity, `fenced_until` now, so an erasure waits nothing for them) and marked
    `HELD_BY_RECONCILE`, merged into a delivery a revision still owes, its attempts
    counted from none again: one parked out of attempts before the restore is sent in
    full, not as the last attempt's stub. Each held delivery is stamped with this
    statement's time and its revision's newest journal row copied at it, so the copy lives
    in a partition no drop has reached. A revision the journal no longer holds (erased, or
    older than its horizon) is left out; returns how many were held."""
    return int(
        await pg.fetchval(
            "WITH src AS (SELECT DISTINCT ON (j.org, j.namespace, j.seq) t.targets, j.* "
            "FROM unnest($1::text[], $2::text[], $3::bigint[], $4::smallint[]) "
            "AS t(org, namespace, seq, targets) JOIN loom.memory_journal j "
            "ON (j.org, j.namespace, j.seq) = (t.org, t.namespace, t.seq) "
            "ORDER BY j.org, j.namespace, j.seq, j.committed_at DESC), "
            "h AS (INSERT INTO loom.memory_deliveries AS d (org, namespace, seq, targets, "
            "lease_token, lease_until, fenced_until, last_error, committed_at) "
            f"SELECT org, namespace, seq, targets, {FIRST_TOKEN}, 'infinity', now(), $5, now() "
            "FROM src "
            "ON CONFLICT (org, namespace, seq) DO UPDATE SET "
            "targets = d.targets | EXCLUDED.targets, lease_until = 'infinity', "
            "fenced_until = GREATEST(d.fenced_until, now()), last_error = EXCLUDED.last_error, "
            "attempts = 0, held = false, committed_at = EXCLUDED.committed_at "
            "RETURNING d.org, d.namespace, d.seq), "
            f"copied AS (INSERT INTO loom.memory_journal ({JOURNAL_COLUMNS}) "
            f"SELECT {JOURNAL_COLUMNS.replace('committed_at', 'now()')} "
            "FROM h JOIN src USING (org, namespace, seq) ON CONFLICT DO NOTHING) "
            "SELECT count(*) FROM h",
            [s[0] for s in seqs],
            [s[1] for s in seqs],
            [s[2] for s in seqs],
            list(targets),
            pg_lease.HELD_BY_RECONCILE,
        )
    )


async def head_page(after: tuple[str, ...] | None, limit: int) -> list[dict[str, Any]]:
    """Up to `limit` heads, tombstoned ones included, in key order after `after` (an
    identity key): each decoded row with its `seq`."""
    args: list[Any] = [limit]
    where = ""
    if after is not None:
        args += list(after)
        where = (
            "WHERE (org, namespace, agent, user_id, session_id, memory_key) "
            "> ($2, $3, $4, $5, $6, $7)"
        )
    rows = await pg.fetch(
        f"SELECT c.seq, {HEAD_COLUMNS} FROM loom.memory_current c {where} "
        "ORDER BY org, namespace, agent, user_id, session_id, memory_key LIMIT $1",
        *args,
    )
    return [{**decode_head(r), "seq": int(r["seq"])} for r in rows]


async def release_held() -> int:
    """Make every delivery marked `HELD_BY_RECONCILE` due now (`hold_for_republish`'s and
    the heads-behind hold's); returns how many."""
    done = await pg.execute(
        "UPDATE loom.memory_deliveries SET lease_until = now(), last_error = '' "
        "WHERE lease_until = 'infinity' AND last_error = $1",
        pg_lease.HELD_BY_RECONCILE,
    )
    return int(done.split()[-1])


# The parked deliveries an operator may release ($1, $2: an org and a namespace, each
# NULL for any): not those `loom reconcile` holds, nor those whose payload was cleared,
# which have nothing to send.
_RELEASABLE = (
    "NOT settled AND lease_until = 'infinity' AND last_error NOT IN ($3, $4) "
    "AND org = coalesce($1, org) AND namespace = coalesce($2, namespace)"
)


async def parked_to_release(org: str | None = None, namespace: str | None = None) -> int:
    """How many parked deliveries `release_parked` would make due."""
    return int(
        await pg.fetchval(
            f"SELECT count(*) FROM loom.memory_deliveries WHERE {_RELEASABLE}",
            org,
            namespace,
            pg_lease.HELD_BY_RECONCILE,
            PAYLOAD_CLEARED,
        )
    )


async def release_parked(org: str | None = None, namespace: str | None = None) -> int:
    """Make the parked deliveries (of `org`, of its `namespace`) due now with their
    attempts and `silent_sends` at 0 and not isolated, once what refused them is fixed
    (`loom deliveries release`). Each keeps its fence, which covers its last send. Returns
    how many."""
    done = await pg.execute(
        "UPDATE loom.memory_deliveries SET lease_until = now(), attempts = 0, isolate = false, "
        f"silent_sends = 0, last_error = '' WHERE {_RELEASABLE}",
        org,
        namespace,
        pg_lease.HELD_BY_RECONCILE,
        PAYLOAD_CLEARED,
    )
    return int(done.split()[-1])


async def redacted_since(after: datetime) -> list[dict[str, Any]]:
    """The revisions a redaction scrubbed after `after`, from their `memory_redactions`
    rows, which the journal's horizon keeps: (org, memory_id, version, redaction_reason),
    oldest redaction first."""
    rows = await pg.fetch(
        "SELECT org, memory_id, version, reason AS redaction_reason "
        "FROM loom.memory_redactions WHERE redacted_at > $1::timestamp AT TIME ZONE 'UTC' "
        "ORDER BY redacted_at, org, memory_id, version",
        to_naive_utc(after),
    )
    return [dict(r) for r in rows]


# A purge's rows of its (namespace, memory_id) pairs ($2, $3), the id arm first so it
# reads the (org, memory_id) index, as an erasure page's (`steps_pg._page_where`).
def _pairs_where(alias: str) -> str:
    return (
        f"{alias}org = $1 AND {alias}memory_id = ANY($3::uuid[]) AND "
        f"({alias}namespace, {alias}memory_id) IN (SELECT * FROM unnest($2::text[], $3::uuid[]))"
    )


async def delete_pg_memory_keys(
    org: str, pairs: Sequence[tuple[str, str]], *, rows: Sequence[Mapping[str, Any]]
) -> int:
    """Heads, revisions (with their deliveries and unconfirmed markers), followers, usage
    counters and content keys of these (namespace, memory_id) pairs, and their content in
    the jobs that carry it, in one transaction, each id kept as evidence
    (`loom.erased_memories`); then the wait for the removed deliveries' publishers and the
    scrubbed jobs' runs. The statements and lock order of an erasure page
    (`steps_pg._erase_page`), whose content-key delete goes with a memory's last row. `rows`
    are the keys' identities, for the scope's refusal locks: `refusals.RefusalLocked` while
    an erasure holds the scope. Called inside `purge_decisions`' fence; takes none of its
    own.
    Answers the rows removed."""
    from server.memory.store import refusals

    wanted = [(ns, UUID(i)) for ns, i in sorted({(str(ns), str(i)) for ns, i in pairs})]
    if not wanted:
        return 0
    args: list[Any] = [org, [ns for ns, _ in wanted], [i for _, i in wanted]]
    where_c, where_r = _pairs_where(""), _pairs_where("r.")
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        await refusals.lock_postgres(conn, rows)
        # A commit's lock order: heads by key, then generations, then deliveries by seq.
        await conn.execute(
            f"SELECT 1 FROM loom.memory_current c WHERE {_pairs_where('c.')} {_KEY_ORDER} "
            "FOR UPDATE",
            *args,
        )
        # An admission that captured the old generation checks its gap again.
        await conn.execute(
            "INSERT INTO loom.scope_generations AS g (org, scope, generation) "
            'SELECT $1, ns, 1 FROM unnest($2::text[]) AS ns ORDER BY ns COLLATE "C" '
            "ON CONFLICT (org, scope) DO UPDATE SET generation = g.generation + 1",
            org,
            sorted({ns for ns, _ in wanted}),
        )
        # Found by the journal rows they point at, as an erasure page finds them.
        await conn.execute(
            "SELECT 1 FROM loom.memory_deliveries d JOIN loom.memory_journal r "
            "ON (r.org, r.namespace, r.seq, r.committed_at) "
            f"= (d.org, d.namespace, d.seq, d.committed_at) WHERE {where_r} "
            "ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d",
            *args,
        )
        follow = await conn.fetchval(delete_followers_sql(where_r), *args)
        await conn.execute(
            "DELETE FROM loom.memory_usage_counters WHERE (org, namespace, memory_id) IN ("
            "SELECT u.org, u.namespace, u.memory_id FROM loom.memory_usage_counters u "
            f"WHERE {_pairs_where('u.')} ORDER BY u.org, u.namespace, u.memory_id "
            "FOR UPDATE OF u)",
            *args,
        )
        bound = f"${len(args) + 1}"
        quiet_at = (
            "coalesce((SELECT now() + make_interval(secs => max(left_s) + "
            f"{bound}) FROM held HAVING count(*) > 0), now())"
        )
        removed = await conn.fetchrow(
            f"WITH gone AS (DELETE FROM loom.memory_revisions r WHERE {where_r} "
            "RETURNING org, namespace, seq, memory_id, audit), "
            f"held AS (SELECT {pg.LEASE_LEFT_S} AS left_s, d.targets, gone.org, "
            "  gone.namespace, gone.audit FROM loom.memory_deliveries d "
            f"  JOIN gone USING (org, namespace, seq) FOR UPDATE OF d), {evidence_cte(quiet_at)}, "
            f"{UNMARKED_CTE}, "
            "outbox AS (INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at) "
            "  SELECT org, namespace, audit->>'row_hash', audit, "
            f"    now() + make_interval(secs => greatest(left_s, 0) + {bound}) "
            f"  FROM held WHERE targets & {AUDIT_ROW} <> 0 ON CONFLICT DO NOTHING) "
            "SELECT (SELECT count(*) FROM gone) AS n, "
            "  coalesce((SELECT array_agg(left_s) FROM held), '{}') AS left_s",
            *args,
            pg.insert_bound_s(),
        )
        heads = await conn.fetchrow(
            f"WITH gone AS (DELETE FROM loom.memory_current WHERE {where_c} "
            "RETURNING org, namespace, memory_id, row->>'tombstoned_at' AS tombstoned_at), "
            f"{evidence_cte()} SELECT count(*) AS n, "
            "count(*) FILTER (WHERE tombstoned_at IS NULL) AS live FROM gone",
            *args,
        )
        await conn.execute(DELETE_CONTENT_KEYS_SQL, *args)
        # A transfer job's payload carrying a memory's content loses it, as at a redaction.
        job_leases = await jobs.scrub_memories(conn, org, wanted)
        await usage_counts.apply(conn, org, org_quota.MEMORIES, -int(heads["live"]), key=org)
    await pg.wait_out([*(float(x) for x in removed["left_s"]), *job_leases])
    return int(removed["n"] or 0) + int(heads["n"]) + int(follow or 0)
