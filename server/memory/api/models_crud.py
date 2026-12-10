"""memory.* CRUD + key-addressed lifecycle ops.

get / set / pin / delete / restore / clear / list / touch and the opaque-UUID
addressing pair (get_by_id / update_by_id) plus redact.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    Field,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)

from server.core.naming import present
from server.core.past_time import Coverage
from server.knowledge.api.models_citations import Citation
from server.memory.api.models_common import (
    AS_OF_HELP,
    KNOWN_AS_OF_HELP,
    FileRefs,
    IdentityName,
    MemorySetPeer,
    MemoryType,
    PastTimeItem,
    _Identity,
    version_number,
    without_past_time_fields,
    without_unscoped_fields,
)
from server.memory.api.models_instructions import InstructionRef
from server.memory.api.models_trust import (
    DecisionTrustOptional,
    QuoteOut,
    ReviewEntry,
    without_unset_trust,
)
from server.memory.api.models_upstream import UpstreamChange
from server.memory.domain import memory_stage
from server.memory.domain.code_change import CodeState
from server.memory.domain.delete_marks import caller_trace
from server.memory.domain.event_refs import EventRef
from server.memory.domain.expire_reasons import caller_reason
from server.memory.domain.fact_scope import FactScope, wire_of
from server.memory.domain.graph_quality import (
    MAX_ENTITY_CHARS,
    MAX_TRIPLES_PER_ROW,
    canonical_entity_text,
    canonical_relation,
    fits_entity,
)
from server.memory.domain.memory_stage import MemoryStage, SaidBy
from server.memory.domain.search_text import canonicalize_verb
from server.memory.domain.sensitivity import Sensitivity
from server.operations.base import MCP_HIDDEN
from server.operations.read_projection import ProjectedRow
from server.operations.read_projection import project as _project_fields


class MemoryGetInput(_Identity):
    # The key to read: tried under this identity, then the same user's row under any
    # agent. A `chunk:<session_id>:<index>` key returns that chunk and its neighbours.
    memory_key: str
    # Version precondition: the version the caller already holds. When the live row still
    # carries it, the response is `unchanged: true` with the version and no body — a poll
    # that holds the row pays one point read (under the Postgres authority, also the
    # held-write lookup while `fields` keep `held_version`) and no payload. None = always
    # return the body.
    if_version: int | None = None
    # Opt-in: the per-agent read breakdown and served_count / last_served_at; off by
    # default to keep get cheap.
    include_recall_breakdown: bool = False
    # Record time: the answer a read with no time field would have given at that instant,
    # from the key's version history. None = what is held now.
    known_as_of: datetime | None = Field(default=None, description=KNOWN_AS_OF_HELP)
    # World time: the version whose content held on that date, among those held at
    # `known_as_of` (now when it is not sent). None = no world-time question.
    as_of: datetime | None = Field(default=None, description=AS_OF_HELP)
    # That exact revision of the key, by its version stamp, whatever was written after
    # it; not with `known_as_of` or `as_of` (422 AS_OF_AMBIGUOUS). Send the answer's
    # `version_text`: a decimal string is accepted, since a nanosecond version is above
    # 2^53, which a JavaScript number rounds.
    version: int | str | None = Field(default=None, json_schema_extra=MCP_HIDDEN)

    @field_validator("version")
    @classmethod
    def _decimal_version(cls, v: int | str | None) -> int | None:
        return None if v is None else version_number(v)

    # With a time field: withhold a version whose world start was not stated by its
    # writer (the answer is `no_recorded_assertion` and the coverage counts it). Refused
    # without a time field.
    stated_dates_only: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # A whitelist of output field names (`value`, `tags`,
    # `status`, `memory_type`, `recall_count`, `created_at`, …). The response
    # carries only those plus `found` / `unchanged` (and `resolved_from` when set);
    # an unknown name is a 422.
    # Empty (the default) = every field.
    fields: list[str] = Field(default_factory=list, max_length=64)
    # Serve the live canonical a `status='duplicate'` row
    # points to (its `duplicate_of`, same org and namespace, up to three
    # hops) instead of the exact row; the response then carries
    # `resolved_from` = the key asked for and `canonical_key` = the key
    # served. Off by default: the exact row. A duplicate whose
    # canonical is gone, tombstoned or not live is served as itself.
    follow: bool = False
    # True also answers the decision's review records, oldest first, with a correction's
    # text before and after; reject reasons and notes only to writers. Unlisted on MCP:
    # every read carries `confirmation`, and the history is for a person reading it.
    include_reviews: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # Not on the wire. An in-process read-modify-write (procedure.evolve,
    # record_run, revise) sets this so the point lookup reads with sequential
    # consistency and never sees a previous version as current.
    _strong_read: bool = False


class _RecallByAgent(BaseModel):
    agent: str
    count: int
    last_at: datetime | None = None


class CodeLink(BaseModel):
    """A memory's link to code.

    `state`: `fresh`, `moved` (followed to a new place), `changed` (its code changed
    since commit `changed_since`), `unresolved` (renamed or removed and not followed)
    or `missing` (the code is gone)."""

    code_namespace: str
    path: str
    symbol: str = ""  # '' for a file link
    # The definition's first and last line at the link's last check; 0 for a file link and
    # for code that was not found.
    start_line: int = 0
    end_line: int = 0
    state: CodeState
    changed_since: str = ""
    # the `revise` policy's corrected claim; '' when none
    suggestion: str = ""
    # The path and symbol the memory was written against, when the link is now at another
    # (`was_symbol` '' for a file link): the memory's text still names these. Both '' for a
    # link where it was written, and for code that was not found.
    was_path: str = ""
    was_symbol: str = ""


class HeldVersion(BaseModel):
    """A write to the key still held for its admission (`admission: "held"`).

    Its value is not served until it is admitted; `memory.held_status` with its
    `held_id` says what became of it."""

    # The id the write answered with; memory.held_status reads its verdict.
    held_id: str
    # When the write was held.
    held_at: datetime
    # SHA-256 of the held value.
    content_sha256: str = ""
    # The op that was held: memory.set or memory.update_by_id.
    operation: str = ""


class MemoryGetOutput(ProjectedRow, PastTimeItem, DecisionTrustOptional):
    # `_projection` (a ProjectedRow) is the requested field
    # whitelist (plus `found` / `unchanged`, and `resolved_from` when set), or None =
    # every field. This row's own serializer drops two unset optionals first.
    @model_serializer(mode="wrap")
    def _omit_unset_canonical_and_project(
        self, handler: SerializerFunctionWrapHandler
    ) -> dict[str, Any]:
        # `canonical_key` is on the wire only for a row whose
        # status is `duplicate`; every other read's payload is unchanged.
        data: dict[str, Any] = handler(self)
        if self.canonical_key is None:
            data.pop("canonical_key", None)
        # `resolved_from` only on an answer given by another row.
        if self.resolved_from is None:
            data.pop("resolved_from", None)
        # An org that never synced an instruction file pays no tokens for the field.
        if not self.instruction_refs:
            data.pop("instruction_refs", None)
        # `held_version` only while a write to the key is held.
        if self.held_version is None:
            data.pop("held_version", None)
        # A memory that names no PR or issue, and every bulk_get entry, pays no tokens for it.
        if not self.events:
            data.pop("events", None)
        # A row whose upstream did not change, and every bulk_get entry, pays nothing either.
        if not self.upstream_changes:
            data.pop("upstream_changes", None)
            data.pop("upstream_changes_more", None)
        without_unscoped_fields(data)
        # The verdict and its item fields only on an answer for another time; the
        # coverage on the answer itself, not on an entry of a bulk read.
        if self.verdict is None:
            without_past_time_fields(data, "coverage")
        elif self.coverage is None:
            data.pop("coverage", None)
        without_unset_trust(data, self)
        # Then the caller's field whitelist, when one was sent.
        return _project_fields(data, self._projection)

    @model_validator(mode="after")
    def _version_text(self) -> MemoryGetOutput:
        self.version_text = None if self.version is None else str(self.version)
        return self

    # False when no live, unexpired row of this user holds the key. With a time field:
    # true when a version answers (`verdict` is `value` or `redacted`).
    found: bool
    # What an answer for another time covers and what it may leave out; only on an
    # answer to a request that sent a time field.
    coverage: Coverage | None = None
    # True when `if_version` matched the live row: version below, no body.
    unchanged: bool = False
    # The newest write to the key still held for its admission, under the reader's user in
    # any session (only its own for a token that reads its own session); on the answer only
    # while one is held, found or not.
    held_version: HeldVersion | None = None
    # Stable row id, surfaced so a key-recalled row can record an outcome
    # without a second lookup.
    memory_id: str = ""
    # The stored value as written (text, object, list or scalar).
    value: dict[str, Any] | list[Any] | str | int | float | bool | None = None
    # The row's memory type; None when not found.
    memory_type: MemoryType | None = None
    # The writer's confidence in the fact, 0..1 (a `demote` expiry lowers it).
    confidence: float | None = None
    # Nanosecond version of the live row; send it back as `if_version` to poll.
    version: int | None = None
    # The same version as a decimal string, exact for a JavaScript caller (the number is
    # above 2^53, which JSON.parse rounds): send this one to memory.delete_version. Set
    # from `version`, so every answer carrying one carries both.
    version_text: str | None = None
    # When the key was first written; kept across later versions.
    created_at: datetime | None = None
    # Last write to this key; distinct from created_at, which is preserved across updates.
    updated_at: datetime | None = None
    # When the row expires (memory.get hides it after that;
    # memory.list serves it until the expiry sweep, and memory.bulk_get does too, except a
    # high one); None = no expiry.
    expires_at: datetime | None = None
    # Post-action on expiry ('' = tombstone) and its reason.
    on_expire: str = ""
    # Why the expiry was set, as the writer gave it; '' when none.
    expire_reason: str = ""
    # Real-world time the fact became true (distinct from created_at = when recorded).
    # NULL when neither caller nor extractor supplied one.
    valid_at: datetime | None = None
    # Closing bound of the fact's stated validity ("until 2024"); NULL = open
    # interval, the common case. Read paths drop a row past its valid_to the
    # way they drop one past expires_at.
    valid_to: datetime | None = None
    # Date the fact is ABOUT (distinct from valid_at) and how precisely the
    # source pinned it (0..1 per the extraction rubric; 0 = unscored).
    temporal_anchor: datetime | None = None
    # How precisely the source pinned `temporal_anchor`, 0..1; 0 = unscored.
    temporal_confidence: float = 0.0
    # True when the row was saved pinned (`pinned=true` or `memory.pin`): a write that
    # does not pin never replaces it (409 PINNED_CONFLICT).
    pinned: bool = False
    # Who wrote the live version (`human:<subject>` / `process:<subject>`) and how
    # the content entered memory (asserted | extracted | observed | derived |
    # imported | external).
    actor: str = ""
    # How the content entered memory: asserted | extracted | observed | derived |
    # imported | external; '' when not found.
    source_class: str = ""
    # The writer's provenance pointer, e.g. "conversation:<thread_id>"; '' when none.
    # A read-then-write sends it back to keep it on the new version, unless it starts
    # with a prefix `source_trace` refuses.
    source_trace: str = ""
    # The resource the fact was lifted from (memory.provenance cites it); '' when none.
    source_resource_id: str = ""
    # Writer agent of the resolved row. Surfaced so a cross-agent read
    # (agent="*") can tell callers which agent owns the row — the dashboard's search
    # re-fetch needs it to render + re-open a hit found outside the preload.
    agent: str = ""
    # The resolved row's user and session: a write back to this row (restore, verify)
    # names them, since a key repeats across users and sessions.
    user_id: str = ""
    session_id: str = ""
    # Lifecycle state from loom.memory.status.
    status: str | None = None
    # The code this memory is linked to: each link's path, symbol, lines, state (`fresh`,
    # `moved`, `changed`, `unresolved` or `missing`), the `revise` policy's suggestion, and
    # the path and symbol it was written against when the code has since moved.
    code: list[CodeLink] = Field(default_factory=list)
    # The PRs, issues and branches this memory's current text names, each with its item's
    # state and whether it makes the memory out of date now (`marks`); only items in
    # repositories the caller may read. Left out when there is none.
    events: list[EventRef] = Field(default_factory=list)
    # The repositories whose instruction files carry this memory, or whose review declined
    # or kept its line: each ref's repository, file, commit, state and whether it is at the
    # memory's current version. Left out when there is none.
    instruction_refs: list[InstructionRef] = Field(default_factory=list)
    # The upstream rows this memory rests on (`depends_on` and `derived_from` edges) that
    # changed after it was written or last confirmed: at most 10, newest change first,
    # one per edge and changed row. Left out when none changed.
    upstream_changes: list[UpstreamChange] = Field(default_factory=list)
    # How many more changes there are than `upstream_changes` lists.
    upstream_changes_more: int = 0
    # The outcome quote of a mined decision with its turn, speaker, offset and link; null
    # for a recorded decision and one mined before quotes were recorded. Left out, with
    # `source_gone`, for a row that is no decision.
    quote: QuoteOut | None = None
    # True for a decision mined from a document that was removed, kept because a person
    # stood behind it: its quotes can no longer be checked.
    source_gone: bool = False
    # A decision's review records, oldest first, with `include_reviews`; left out otherwise
    # and for a row that is no decision.
    reviews: list[ReviewEntry] | None = None
    # For a `status='superseded'` row, the memory_id of the row
    # that replaced it ('' otherwise) — the bundle turns it into a
    # `supersedes` edge on the newer row.
    superseded_by: str = ""
    # The row this one duplicates (status='duplicate'), and the
    # verdict the row shows on read, derived from `status` (active → clear,
    # conflicted → conflict, duplicate, superseded).
    duplicate_of: str = ""
    # clear | conflict | duplicate | superseded, as described above.
    conflict_verdict: str = ""
    # For a `status='duplicate'` row, the memory_key of the
    # canonical that answers for it ("" when that row is no longer active —
    # the orphan case `memory.resolve_orphan_duplicates` repairs). Absent
    # from the payload for every other status. On a `follow: true` read that
    # served the canonical it is the key served.
    canonical_key: str | None = None
    # On an answer given by another row, the memory_key the caller asked for: a
    # `follow: true` read that served a duplicate's canonical, or a memory.bulk_get
    # chunk id answered by its parent fact. Absent otherwise.
    resolved_from: str | None = None
    # Surfaced so an in-place tag edit can preserve existing tags/entities
    # rather than clobbering them.
    tags: list[str] = Field(default_factory=list)
    # Entity names stored on the row (lowercased), internal sentinels left out.
    entities: list[str] = Field(default_factory=list)
    # SHA-256 of the live value (canonical JSON); pass back as if_match_sha256
    # for a no-clobber update against the value THIS read saw.
    content_sha256: str = ""
    # Server-enforced char cap on `value` (NULL = no cap).
    char_limit: int | None = None
    # Recall credits: reads by a credited reader (memory.search with auto_touch, from a
    # client that posts outcomes), folded from loom.memory_usage_* into the ranking signal.
    # A context pack, a memory.ask or an uncredited search adds none: see served_count.
    recall_count: int = 0
    # When a credited read last returned the row; None = no credit yet.
    last_recalled_at: datetime | None = None
    # Agent reads that recalled the key, credited or not, never below recall_count; only with
    # include_recall_breakdown=True, else None. Counted over the key's live rows inside the
    # reader's scope; which ops count: docs/features/observability/cost-and-usage.md.
    served_count: int | None = None
    # When an agent read last returned the key; None = none recorded, or not asked for.
    last_served_at: datetime | None = None
    # Attestation (memory.verify). `verification` is derived against the live
    # content hash: human | process | stale (content changed since) | none.
    verified_by: str = ""
    # When the attestation in `verified_by` was made; None = never attested, or revoked.
    verified_at: datetime | None = None
    # human | process: attested and unchanged since; stale: the content changed
    # after the attestation; none.
    verification: str = "none"
    # Who said it, from the row's `source_role:user` and `source_role:assistant` tags
    # (memory_stage.said_by_of); "" for a row with neither.
    said_by: SaidBy = ""
    # decided | undecided | "" (memory_stage.stage_of): undecided is an idea put forward and
    # never decided, which session start leaves out; "" for a row outside coding captures
    # and decisions.
    stage: MemoryStage = ""
    # The tags to write in place of `tags` when a person decides this row, which reads
    # undecided by its tags (memory_stage.adopted_tags(tags, ("user",))). [] for any other row.
    kept_tags: list[str] = Field(default_factory=list)
    # Where the row applies, from its tags (`fact_scope`): `session`, `branch` or `person`
    # for a row kept for one session, branch or person. Left out on a row that applies
    # everywhere.
    fact_scope: FactScope = "everywhere"
    # The branch a branch row is kept for; left out on any other row.
    fact_branch: str = ""
    # Whose a person row is: `(applies to you)` for the caller's, `(applies to <writer>)`
    # when its last writer is its person, else `(applies to one person)`; left out on any
    # other row.
    fact_scope_label: str = ""
    # Lock in force (memory.lock). '' = unlocked or lapsed.
    lock_mode: str = ""
    # Why the lock was set, as the locker gave it; '' when unlocked.
    lock_reason: str = ""
    # When the lock lapses; None = open-ended, or no lock.
    lock_until: datetime | None = None
    # Who set the lock (`human:<subject>` / `process:<subject>` under auth); '' when unlocked.
    locked_by: str = ""
    # Agent reads of the key per named agent (last 30 days, credited or not); populated
    # only when include_recall_breakdown=True.
    recall_by_agent: list[_RecallByAgent] = Field(default_factory=list)
    # '' | low | medium | high. A 'high' read is audited.
    sensitivity: str = ""


# A (subject, relation, object) fact a point write names: at most MAX_TRIPLES_PER_ROW a
# row, each part capped at 256, a subject or object as written and once normalised. The
# lengths the triple writer needs are checked on the canonical form it stores, so "I"
# (stored as "user") is a subject and "  " is refused rather than dropped. A bulk entry's
# `relations` stay unchecked: an extractor's surplus is cut, not refused. When the
# canonical form dropped something, the refusal says what it was stored as and why, since
# "has" and "is a" look long enough until the copula is dropped; a part that is only too
# short ("x") just says so.
def _canonical_at_least(min_chars: int, canonical: Any, dropped: str, needs: str) -> AfterValidator:
    def check(raw: str) -> str:
        stored = canonical(raw)
        if len(stored) >= min_chars:
            return raw
        if stored == raw.strip().lower():  # nothing dropped, only lowercased
            raise ValueError(f"{raw!r} is too short: {needs}")
        raise ValueError(f"{raw!r} is stored as {stored!r} ({dropped} are dropped); {needs}")

    return AfterValidator(check)


def _refuse_long_normalised(raw: str) -> str:
    if not fits_entity(raw):
        raise ValueError(f"{raw!r} is longer than {MAX_ENTITY_CHARS} characters once normalised")
    return raw


def _relation_verb(raw: str) -> str:
    return canonical_relation(canonicalize_verb(raw)).verb


_ENTITY_DROPS = "articles, possessives and punctuation"
_FactSubject = Annotated[
    str,
    Field(max_length=MAX_ENTITY_CHARS),
    AfterValidator(_refuse_long_normalised),
    _canonical_at_least(
        2,
        canonical_entity_text,
        _ENTITY_DROPS,
        "a subject needs at least 2 characters, such as a name",
    ),
]
_FactRelation = Annotated[
    str,
    Field(max_length=256),
    _canonical_at_least(
        2,
        _relation_verb,
        "copulas, auxiliaries and punctuation",
        "a relation needs at least 2 characters: name it with a content verb such as 'owns'",
    ),
]
_FactObject = Annotated[
    str,
    Field(max_length=MAX_ENTITY_CHARS),
    AfterValidator(_refuse_long_normalised),
    _canonical_at_least(
        1, canonical_entity_text, _ENTITY_DROPS, "an object needs at least 1 character"
    ),
]
Fact = tuple[_FactSubject, _FactRelation, _FactObject]

# The quotes one proposal may rest on.
MAX_PROPOSAL_CITATIONS = 10  # not a setting: the wire contract's bound


class MemorySetInput(_Identity):
    # The key to write; a write to a key that already holds a row adds a new version.
    memory_key: str
    # Coarse classification axis (drives procedural memory + tag_registry
    # policy lookups). Prefer `tags` for finer-grained discrimination.
    memory_type: MemoryType = "semantic"
    # The fact itself: plain text, or a JSON object, list or scalar.
    value: dict[str, Any] | list[Any] | str | int | float | bool
    # Flexible classification, filterable at recall via MemorySearchInput.tags;
    # per-tag retention/dedup/conflict policy via NamespaceRegisterInput.tag_registry.
    tags: list[str] = Field(default_factory=list)
    # Explicit entities for a point write. Stored (lowercased) on the embedding
    # row so memory.timeline / entity_filter can find it without waiting on LLM
    # extraction — which never tags a point write under a fake/keyless provider.
    entities: list[str] = Field(default_factory=list)
    # The (subject, relation, object) facts the value states, written to the fact
    # graph and linked to the row as a `memory.bulk_set` entry's are: a single-valued
    # fact closes the older one it replaces and, under `newest_wins`, retires the rows
    # behind it. A revision that names a fact keeps it however it is worded; one naming
    # none keeps a fact only while it repeats the old words. A 'high' row's facts, and a
    # proposal's, are not graphed. Not in the MCP listing.
    relations: list[Fact] = Field(
        default_factory=list, max_length=MAX_TRIPLES_PER_ROW, json_schema_extra=MCP_HIDDEN
    )
    # The repo files this memory is about (repo-relative path
    # or bare filename); memory.for_file serves it before an edit of them.
    # Unset = detected from the value; a rewrite that detects none keeps the
    # row's; [] clears.
    files: FileRefs | None = None
    # The writer's own confidence in the fact, 0..1 (1.0 = certain).
    confidence: float = 1.0
    # Provenance tag of the write (`conversation:<id>`, `curated_doc://…`); a known
    # prefix decides `source_class` (`conversation:` → extracted), and one starting with
    # `memory.delete_version:`, `copy_rule:` or `correction:` is refused. Not in the MCP
    # listing.
    source_trace: str = Field(default="", json_schema_extra=MCP_HIDDEN)
    # Declare that this content came from outside (a tool result, a page, a
    # document): `external`, or `imported`. The server decides every other
    # class from the token and the operation; a body may only downgrade.
    source_class: str | None = Field(default=None, json_schema_extra=MCP_HIDDEN)
    # Provenance pointer to the primary source this fact was cited from — a file
    # path, document id, or URL. Stored on the embedding row (bloom-indexed), so
    # it's filterable and surfaces in memory.provenance.
    source_resource_id: str = ""
    # Expire the row this many seconds from now. None keeps a live expiry of the row,
    # else applies the type's retention default (no expiry when it has none).
    ttl_seconds: int | None = None
    # Force expires_at=NULL, ignoring per-type/namespace retention defaults.
    clear_expiry: bool = False
    # What happens when expires_at passes: '' keeps the row's
    # current action (tombstone for a new row); 'demote' clears the expiry and
    # scales confidence down; 'anonymize' replaces the value with a marker
    # and drops the embeddings, keeping the shell row. Applied by the sweep.
    on_expire: Literal["", "tombstone", "demote", "anonymize"] = ""
    # Why the expiry is set (at most 512 chars, not starting with `blacklist.sweep:`); ''
    # keeps the row's current reason.
    expire_reason: str = Field(default="", max_length=512)
    # Real-world time the fact became true (distinct from created_at and from
    # temporal_anchor). NULL = unknown; as-of reads fall through to temporal_anchor,
    # then created_at, each only when it is before `valid_to`.
    valid_at: datetime | None = None
    # Closing bound of the fact's stated validity ("until 2024"); NULL = open
    # interval. Read paths drop a row past its valid_to the way they drop one
    # past expires_at.
    valid_to: datetime | None = None
    pinned: bool = Field(
        default=False,
        description="Keep a standing fact ('always remember X') over later conflicting "
        "writes; default false.",
    )
    # Call the namespace's classify_endpoint to derive memory_type from `value`.
    # Classifier wins iff non-empty and inside tag_registry; else caller's value. Fail-open.
    classify: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # Require the live row's SHA-256, or 'absent' for no unexpired row under this
    # exact identity (concrete agent required); mismatch is 409, empty skips checking.
    if_match_sha256: str = ""
    # Server-enforced char cap on the stringified value (422 on exceed). Persists
    # on the row so a later set without char_limit reuses the stored cap. NULL = no cap.
    char_limit: int | None = Field(default=None, json_schema_extra=MCP_HIDDEN)
    # Sensitivity tier. 'high' = never embedded, searched or in a recency pack;
    # read by key only, audited. '' = detect from the value: credentials, card
    # numbers, SSNs, PINs high; email, phone, IBAN medium.
    sensitivity: Sensitivity = ""
    # Run the conflict check and return its verdict, peers and
    # `next` WITHOUT writing — no loom.memory row, no embedding row, no audit
    # hash, no usage event, no supersession. `version` is 0, `noop` is true.
    # For "would this be a new fact, a restatement or a contradiction?" before
    # committing to a key.
    dry_run: bool = False
    # Write the fact as a PROPOSAL (`status='proposed'`): not
    # served by default, served to a read that passes `include_proposed`, and
    # live only once a human administrator who is not its proposer accepts it
    # (`memory.proposal_decide`). `memory.proposals` lists it with the graded
    # runs that used it; under an owner-set `auto` policy, `run.grade` rejects
    # it once its failed graded runs reach `reject_after_fails` (0 = never),
    # and no policy accepts it. A proposal never retires, supersedes or
    # conflict-flags an established fact; a key that already holds one is
    # refused (409 KEY_HOLDS_FACT) — propose under a new key.
    proposed: bool = False
    # The quotes a proposal rests on, checked as `knowledge.citations.check` checks them;
    # the row keeps a reference to each cited document revision and no quoted text.
    citations: list[Citation] = Field(
        default_factory=list,
        max_length=MAX_PROPOSAL_CITATIONS,
        description=(
            f"With `proposed`, up to {MAX_PROPOSAL_CITATIONS} quotes the proposal rests "
            "on, each a document reference and the quoted words; default none."
        ),
    )
    # Not on the wire: the row's `grounding` and `evidence` columns, which the review
    # that accepts a curator's draft (`learnings.review`) and a proposal's checked
    # `citations` set and no `memory.set` body can. A private attribute is no field, so
    # validation never reads either from a transport. A `memory.bulk_set` entry sets
    # both columns, so neither proves a review.
    _grounding: str = PrivateAttr(default="")
    _evidence: str = PrivateAttr(default="")
    # Not on the wire: the row's `source_trace` when the server writes one of the
    # prefixes `source_trace` refuses, as the accept of a correction plan does, or the
    # move marker, as memory.move does. The field's validator runs for a model the server
    # builds too, so the server's trace is no field.
    _trace: str = PrivateAttr(default="")

    @field_validator("expire_reason")
    @classmethod
    def _expire_reason(cls, v: str) -> str:
        return caller_reason(v)

    @field_validator("source_trace")
    @classmethod
    def _source_trace(cls, v: str) -> str:
        return caller_trace(v)


class MemorySetOutput(BaseModel):
    version: int  # nanosecond version assigned by the server
    # True when the stored row is pinned: a write with `pinned=true`, or a restatement
    # of a pinned row.
    pinned: bool = False
    memory_id: str = ""  # UUID assigned to this insert; usable with memory.get_by_id
    # SHA-256 of the row the write left, for if_match_sha256 on the next write: on a merge
    # the row it merged into, for a held write the value sent (it matches once committed).
    content_sha256: str = ""
    # The written row's lifecycle status (`active`, `duplicate`, `proposed`);
    # "" on a write that stored no row (merge, dry run).
    status: str = ""
    # Set when this write was tagged status='duplicate': memory_id of the
    # canonical semantically-identical row. Empty for non-duplicate writes.
    duplicate_of: str = ""
    # Echoed so a tool-call response carries citable factual data.
    namespace: str = ""
    # The key the request named; on a `merge` see `merged_into_key`.
    memory_key: str = ""
    # On a `merge` the store already held this content under
    # ANOTHER key; nothing was written at `memory_key`, so a get/lock/update of
    # it finds no row. This names the key that holds it ("" when it is this one).
    merged_into_key: str = ""
    # What this answer fell back on or left out (a provider, a store read or a gate),
    # each `source: effect (kind)`, such as `classify: caller_type_kept (ReadTimeout)`;
    # left out of the response when empty.
    degraded: list[str] = []
    # Set when the declared memory_type did not fit the value and the row was
    # stored under another type (currently: 'procedural' on a value that is not
    # a procedure body → 'semantic', tagged retyped_from:procedural). Empty when the
    # declared type was kept.
    retyped_from: str = ""
    # What the write-time conflict check decided about THIS
    # write — clear | merge | duplicate | conflict | refines | rejected (the
    # last only on a dry run; a real write answers 409). Empty when no check
    # ran (a non-searchable type, a 'high' sensitivity row).
    conflict_verdict: str = ""
    # The rows the verdict was reached against (closest first, at most five):
    # the key is the handle for memory.update, the excerpt what the store
    # holds. Empty on `clear`.
    peers: list[MemorySetPeer] = Field(default_factory=list)
    # A short machine hint naming the op to reach for: memory.update(key) on a
    # conflict, memory.set with pinned=true on a merge the store has seen before, ""
    # otherwise.
    next: str = ""
    # True when this call wrote nothing: a `merge` (the store already held the
    # fact; its row was reinforced instead) or a dry run.
    noop: bool = False
    # Echo of the request's dry_run so a tool-call transcript is unambiguous.
    dry_run: bool = False
    # One line per thing the writer should know about the write: a shape of the value
    # to fix on the agent's side (base64, JSON inside a string, an oversized value), and
    # `review_required: ...` when the namespace's review rule stored the write as a
    # proposal. A line may begin with its code and a colon. The write succeeded
    # regardless; this is advice, not a verdict.
    advisories: list[str] = Field(default_factory=list)
    # Verbatim chunk rows this write added to the chunk plane
    # for a long searchable value (0 for a short value, a non-searchable type,
    # a merge or a dry run). Chunks are a second way to find the row, not a
    # condition of the write: a chunk failure leaves the row in and this 0.
    chunks_written: int = 0
    # "held" when memory.set stored the write for a later admission instead of committing it
    # (`version` 0; memory.held_status says what became of it), else "". memory.pin never
    # holds, so its answer is always "".
    admission: str = ""
    # The held write's id for memory.held_status; "" unless `admission` is "held".
    held_id: str = ""


class MemoryDeleteInput(_Identity):
    # The key to delete: tried under this identity, then the same user's row under
    # any agent.
    memory_key: str


class MemoryDeleteVersionInput(_Identity):
    # The key to delete, under this exact identity: another agent's row of it is never read.
    # `agent` must be concrete, not "*".
    memory_key: str
    # The version to delete, as memory.get answered it. A row rewritten since is kept. A
    # decimal string is accepted: a nanosecond version is above 2^53, which a JavaScript
    # number rounds.
    version: int | str

    @field_validator("version")
    @classmethod
    def _decimal(cls, v: int | str) -> int:
        return version_number(v)


class MemoryUnpinInput(_Identity):
    """Remove the write-time pin from one live memory.

    This is deliberately a separate operation from ``memory.pin``: pin stays
    idempotently reinforcing, while unpin is the privileged loosening action.
    """

    # The key to unpin: tried under this identity, then the same user's row
    # under any agent, matching memory.delete's key resolution.
    memory_key: str


class MemoryUnpinOutput(BaseModel):
    unpinned: bool  # False when the key is absent or already unpinned.
    reason: str = ""  # "not_found" | "not_pinned" on an idempotent no-op.
    memory_id: str = ""
    version: int | None = None


class MemoryDeleteOutput(BaseModel):
    """Soft-deleted via tombstone (new row with `tombstoned_at = now()`).

    The 14-day grace period during which the tombstone can be reversed is
    enforced by retention TTL, not by application code.
    """

    # True when a live row was found and a tombstone version written over it.
    tombstoned: bool
    # Nanosecond version of the tombstone row; when nothing was found, a fresh
    # number that no row carries.
    version: int
    # False when no live row of this key exists in the
    # namespace under ANY identity — already deleted, or never written. The
    # delete looked past the caller's own (agent, user, session) first.
    found: bool = True
    # Consolidated summaries built from this row (tag `src:<key>`): retired
    # when none of their sources survive, else downgraded to `conflicted`.
    dependents_tombstoned: int = 0
    # Summaries built from this row that keep a live source: set to `conflicted`.
    dependents_downgraded: int = 0


class MemoryDeleteVersionOutput(BaseModel):
    # True when the row still had `version` and a tombstone was written over it.
    tombstoned: bool
    # Nanosecond version of the tombstone row; 0 when nothing was deleted.
    version: int = 0
    # False when no live row of this key exists under this identity.
    found: bool = True
    # "version_changed" when the live row no longer carries `version`, or moved on while
    # the delete ran (its tombstone then stays in the key's history, under the newer row).
    reason: str = ""
    # Consolidated summaries built from this row (tag `src:<key>`): retired
    # when none of their sources survive, else downgraded to `conflicted`.
    dependents_tombstoned: int = 0
    # Summaries built from this row that keep a live source: set to `conflicted`.
    dependents_downgraded: int = 0


class MemoryRestoreInput(_Identity):
    """Reverse automatic retirement when no deletion or erasure refusal blocks the value."""

    # The key to restore, under this exact identity (no namespace-wide fallback).
    memory_key: str
    # Precondition: restore only a row still retired behind this memory, as a
    # `memory.auto_supersede` record names it; a row deleted, revived or retired
    # behind another memory since is left as it is.
    if_superseded_by: str = ""
    # Precondition: restore only a row still retired (`superseded`), never undo a
    # delete. For a caller that cannot see which memory the row retired behind;
    # `if_superseded_by` implies it, so either is enough and both are harmless.
    only_if_superseded: bool = False


class MemoryRestoreOutput(BaseModel):
    # True when a live version was written back; False on a no-op, a miss or `expired`.
    restored: bool
    # Empty / None when nothing was tombstoned or superseded for this key (no-op).
    memory_id: str | None = None
    # Version of the restored row, or of the already-live row on a no-op.
    version: int | None = None
    # Surfaces "you missed the window" cleanly rather than 404-ing.
    expired: bool = False
    # True when the deleted row's text was redacted: there is nothing to bring back.
    redacted: bool = False
    # What the row was restored FROM: "tombstoned" (a delete undone) or
    # "superseded" (an automatic retirement reversed). Empty on a no-op.
    from_status: str = ""


class MemoryStatusesInput(BaseModel):
    """The current status of some memories, by id: which automatic retirements still
    stand (the Review queue's Auto-resolved tab reads it)."""

    org: str
    namespace: str
    # Ids this namespace does not hold are left out, including one replaced by a racing
    # first write of the same key. An id past 64 characters refuses the request; a
    # malformed one is left out.
    memory_ids: list[Annotated[str, Field(max_length=64)]] = Field(
        ..., min_length=1, max_length=5000
    )


class MemoryStatus(BaseModel):
    memory_id: str
    # The row's status now (`active`, `conflicted`, `superseded`, ...); `deleted` when
    # tombstoned.
    status: str
    # The memory a `superseded` row is retired behind; empty otherwise.
    superseded_by: str = ""


class MemoryStatusesOutput(BaseModel):
    # One entry per id the namespace holds inside the read scope.
    rows: list[MemoryStatus] = Field(default_factory=list)


class MemoryAutoRetirementsInput(BaseModel):
    """The memories Loom retired on its own (the conflict resolver, `newest_wins`),
    newest record first, inside the request's read scope."""

    org: str
    namespace: str
    # Only records written at or after this time; unset, the last 30 days.
    since: datetime | None = None
    # Retired memories per page, 1 to 200 (default 50). A record's entries are never split
    # across pages, so a page can hold more; under a narrowed read scope it can hold fewer,
    # even none, with `next_cursor` set.
    limit: int = Field(default=50, ge=1, le=200)
    # The `next_cursor` of the previous page; unset, the newest page.
    cursor: str | None = None


class MemoryAutoRetirement(BaseModel):
    # When the retirement was recorded.
    ts: datetime
    # Why it retired: `conflict_resolver`, `same_key_newest_wins`,
    # `newest_wins_contradiction`, `value_update`, or `kept_in_review` (its writer kept a
    # session memory that replaces it).
    reason: str
    memory_id: str
    memory_key: str
    agent: str = "-"
    user_id: str = "-"
    session_id: str = "-"
    # The memory it retired behind, and that memory's key.
    superseded_by: str = ""
    superseded_by_key: str = ""
    # The conflict resolver's label for the pair (`update`); empty on other paths.
    label: str = ""
    # The re-read after the write could not confirm the retirement took effect.
    unconfirmed: bool = False
    # The conflict resolver's judgement; empty (None for the confidence) on other paths.
    judge_verdict: str = ""
    judge_confidence: float | None = None
    judge_model: str = ""
    judge_prompt_version: str = ""
    # Captured-memory settlement metadata; empty on other automatic paths.
    applied_policy: str = ""
    winner_capture_origin: str = ""
    retired_capture_origin: str = ""


class MemoryAutoRetirementsOutput(BaseModel):
    # One row per retired memory, newest record first. `memory.statuses` tells which
    # still stand; `memory.restore` undoes one.
    rows: list[MemoryAutoRetirement] = Field(default_factory=list)
    # Pass back as `cursor` for the next, older page; None when this page is the last.
    next_cursor: str | None = None


class MemoryClearInput(BaseModel):
    """Bulk-tombstone memories in one scope.

    At least one of `user_id` or `agent` must name a concrete value other than `'-'`;
    anything wider is refused at the handler (use erasure.request_namespace).
    `confirm_subject` must equal one of those concrete values — guards against UI-dropdown
    accidents.
    """

    org: str
    namespace: str
    # The user whose rows are cleared (`'-'` for rows with no user); `'*'` or unset clears
    # every user's.
    user_id: str | None = None
    # The agent whose rows are cleared; `'*'` clears every agent's, and unset clears every
    # agent's over HTTP but only the calling client's over MCP.
    agent: str | None = None
    # Must equal the concrete `user_id` or `agent` being cleared (`'*'` and `'-'` never
    # confirm); anything else is a 400.
    confirm_subject: str = Field(..., min_length=1, max_length=256)


class MemoryClearOutput(BaseModel):
    """Tombstone (not hard-delete) across loom.memory + loom.memory_embeddings.
    Same 14-day grace window as memory.delete; cleared keys revive by re-writing
    the same key within the window."""

    # UTC time the clear ran.
    cleared_at: datetime
    rows_affected: dict[str, int]  # {table_name: rows_tombstoned}
    total: int  # sum across all tables
    # Live rows in scope that carried a lock in force and were left alone.
    locked_skipped: int = 0


class MemoryTouchInput(_Identity):
    """Change only a memory's expiry: set a new TTL (`ttl_seconds`) or clear
    it (`clear_expiry`), for one key or up to 1,000 (`memory_keys`), without
    rewriting its value, entities, conflict state or reinforcement. The embedding rows
    get the new expiry by a versioned re-emit."""

    # One key to touch; send it or `memory_keys`, not both.
    memory_key: str = ""
    # Many keys of the same identity in one call — one read,
    # one loom.memory insert, one batched embedding re-emit.
    memory_keys: list[str] = Field(default_factory=list, max_length=1000)
    # New expiry this many seconds from now; send it or `clear_expiry: true`, not both.
    ttl_seconds: int | None = Field(default=None, ge=1)
    # "never expire" — expires_at becomes NULL.
    clear_expiry: bool = False
    # Optionally re-declare the post-action alongside the new expiry.
    on_expire: Literal["", "tombstone", "demote", "anonymize"] = ""
    # Why the new expiry is set (at most 512 chars, not starting with `blacklist.sweep:`);
    # '' keeps the row's reason.
    expire_reason: str = Field(default="", max_length=512)

    @field_validator("expire_reason")
    @classmethod
    def _expire_reason(cls, v: str) -> str:
        return caller_reason(v)

    @model_validator(mode="after")
    def _shape(self) -> MemoryTouchInput:
        if bool(self.memory_key) == bool(self.memory_keys):
            raise ValueError("pass exactly one of `memory_key` or `memory_keys`")
        if (self.ttl_seconds is not None) == bool(self.clear_expiry):
            raise ValueError("pass exactly one of `ttl_seconds` or `clear_expiry: true`")
        return self


class MemoryTouchResult(BaseModel):
    memory_key: str
    touched: bool  # False when the key doesn't exist (or is tombstoned)
    version: int | None = None
    expires_at: datetime | None = None


class MemoryTouchOutput(BaseModel):
    touched: bool  # single key: False when it doesn't exist; many: any touched
    # Single key: the new version (None when not touched). None with `memory_keys`;
    # each result carries its own.
    version: int | None = None
    # The new expiry of the touched rows; None when cleared or none touched.
    expires_at: datetime | None = None
    # With `memory_keys`, one row per asked key.
    results: list[MemoryTouchResult] = Field(default_factory=list)
    # With `memory_keys`, how many keys were touched; 0 for one key.
    touched_count: int = 0


class MemoryListInput(_Identity):
    """List memory keys under this identity, optionally filtered.

    Capped at 1000 entries per call and paged by `offset`. `sort_by`:
    "recency" (created_at DESC) or "score" (evidence_count + recall_count*0.5 DESC).
    `quotas` enforces per-memory_type slot counts when sort_by=score, e.g.
    {"observation": 8, "principle": 5} returns at most 13 rows.

    With `known_as_of` or `as_of` the list is read from the version history: the keys
    held at that time, in key order, paged by `cursor`, with a `coverage` block.
    """

    # Only keys that start with this string; None or '' = every key.
    prefix: str | None = None
    # Only rows of this memory type; None = every type.
    memory_type: MemoryType | None = None
    # Exact-match on source_trace — e.g. "conversation:<thread_id>" to list the
    # memories a given conversation produced. A moved row matches its trace as written.
    source_trace: str | None = Field(default=None, json_schema_extra=MCP_HIDDEN)
    # At most this many entries; `truncated` says when more exist.
    limit: int = Field(default=100, ge=1, le=1000)
    # Page offset for paginated browsing (recency sort). Rows [offset, offset+limit).
    offset: int = Field(default=0, ge=0)
    # The two counts (`total`, `today`) and the
    # namespace version, no rows — for a caller that shows a number (the
    # Setup page's namespace total). Hidden from the MCP listing.
    count_only: bool = False
    # The preview length the caller shows. Each
    # entry's `value` is cut to this many characters (the stored preview is
    # 2,048); `value_truncated` says when the row holds more. Hidden from the
    # MCP listing; agents keep the full preview.
    preview_chars: int = Field(default=2048, ge=40, le=2048)
    # `recency` (newest first) or `score` (evidence_count + 0.5 × recall_count,
    # highest first).
    sort_by: Literal["recency", "score"] = "recency"
    # With `sort_by: score`, the most entries per memory type (`{"principle": 5}`);
    # a type not named, or at 0, is uncapped. Ignored for `recency`.
    quotas: dict[str, int] | None = None
    # Also return tombstoned rows (within the 14d grace window) for recovery views.
    include_tombstoned: bool = False
    # `status='duplicate'` rows are skipped (their canonical is
    # in the same scan) unless asked for.
    include_duplicates: bool = False
    # `status='superseded'` rows (a later write replaced them)
    # are skipped unless asked for; a served entry carries its `status`.
    include_superseded: bool = False
    # `status='proposed'` rows (facts on trial) are skipped
    # unless asked for; `memory.proposals` lists them with their graded counts.
    include_proposed: bool = False
    # World time: for each key, the version whose content held on that date, among those
    # held at `known_as_of` (now when it is not sent), read from the version history as
    # memory.get's `as_of` reads it. None = no world-time question.
    as_of: datetime | None = None
    # Record time: the keys a list with no time field would have returned at that
    # instant, from the version history, in key order. None = what is held now.
    known_as_of: datetime | None = Field(default=None, json_schema_extra=MCP_HIDDEN)
    # With a time field: leave out an entry whose world start was not stated by its
    # writer (the coverage counts it). Refused without a time field.
    stated_dates_only: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # The `next_cursor` of the previous page of a list at another time. Send it with
    # the same time fields and filters as the first request: every page then reads the
    # first page's record time. `limit` may change. None = the first page.
    cursor: str | None = Field(default=None, max_length=4096, json_schema_extra=MCP_HIDDEN)
    # Only rows carrying any one of these tags, in any case; empty = no tag filter.
    tags: list[str] = Field(default_factory=list, max_length=64)
    # Require every one of `tags` instead of any one; default off. Not in the MCP listing:
    # the dashboard's stacked tag chips set it.
    tags_every: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # Only rows whose value or key holds this text, any case (a high row by its key
    # only) — the keyword filter of a browse page's search box, which must find every
    # row that names a word (a ranked search returns its top k and misses the rest).
    # A scan of the namespace's values; None or '' = no filter. Hidden from
    # the MCP listing: agents search with memory.search.
    contains: str | None = Field(default=None, max_length=200, json_schema_extra=MCP_HIDDEN)
    # Only the memory whose id starts with this marker's 12 hex digits ("loom:<12>.<8>", the
    # marker an instruction-file line or a rules PR carries), in this namespace. The
    # dashboard's search box sends it for a pasted marker. '' = no filter.
    marker: str = Field(
        default="", pattern=r"^(loom:[0-9a-f]{12}\.[0-9a-f]{8})?$", json_schema_extra=MCP_HIDDEN
    )
    # Only memories a repository's instruction file carries (`present`, a kept line included)
    # or whose line a review declined (`declined`, an undone decline left out). '' = no
    # filter. Hidden from the MCP listing: the dashboard's Status select sends it.
    instruction_state: Literal["", "present", "declined"] = Field(
        default="", json_schema_extra=MCP_HIDDEN
    )
    # Only memories kept for one session, one branch or one person (`fact_scope`), or the
    # session and branch memories that `ended` (the session idled, the branch merged). '' =
    # no filter. Hidden from the MCP listing: the dashboard's Status select sends it.
    applies: Literal["", "session", "branch", "person", "ended"] = Field(
        default="", json_schema_extra=MCP_HIDDEN
    )
    # Only pinned rows. The dashboard's Pinned status reads with it so a pinned row older
    # than the rows one read returns is still listed. Hidden from the MCP listing:
    # agents get pinned rows from the session context.
    pinned_only: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # Only rows whose status is `conflicted`, each listed as its own row (another agent's or
    # user's row under the same key is not). The dashboard's Conflicted status reads with
    # it. Hidden from the MCP listing: agents read conflicts with conflicts.list.
    conflicted_only: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # Only rows that read undecided (memory_stage.UNDECIDED_SQL): an idea put forward and
    # never decided, or a coding capture's preference, decision or constraint said by the
    # assistant alone. Hidden from the MCP listing: agents meet undecided rows labelled in
    # search.
    undecided_only: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # Whitelist of entry field names; every entry carries only those plus `memory_key`,
    # `sensitivity`, `said_by`, `stage`, `instruction_refs` and the scope fields. Empty =
    # every field. See MemoryGetInput.fields.
    fields: list[str] = Field(default_factory=list, max_length=64)
    # The `namespace_version` a previous answer
    # carried. When the namespace's newest version is still that one the
    # answer is `unchanged: true` with no rows, no total and no today-count
    # — a poll that learns "nothing moved" costs one small read. Omit it
    # (agents, first loads) for the full answer.
    # A decimal STRING on the wire: the version is a nanosecond timestamp
    # above 2^53, which a JavaScript client rounds when it is a number.
    known_version: int | str | None = None


class _MemoryListEntry(ProjectedRow, PastTimeItem, DecisionTrustOptional):
    # See MemoryGetOutput._projection; `memory_key` always rides.
    @model_serializer(mode="wrap")
    def _omit_past_time_fields_and_project(
        self, handler: SerializerFunctionWrapHandler
    ) -> dict[str, Any]:
        # The verdict, its item fields and the version's provenance only on an entry of
        # a list at another time: an entry of today's list keeps its shape.
        data: dict[str, Any] = handler(self)
        if self.verdict is None:
            without_past_time_fields(data, "actor", "source_class", "valid_to")
        # An org that never synced an instruction file pays no tokens for the field.
        if not self.instruction_refs:
            data.pop("instruction_refs", None)
        without_unscoped_fields(data)
        without_unset_trust(data, self)
        return _project_fields(data, self._projection)

    memory_key: str
    # The row's id, as memory.get answers it: what knowledge.list `deleted_only` names in
    # `decisions_restorable_ids`. "" where the list does not read it (a list at another
    # time that serves no value).
    memory_id: str = ""
    memory_type: MemoryType
    confidence: float
    version: int
    # The same version as a decimal string, exact for a JavaScript caller; set from
    # `version`.
    version_text: str = ""
    # Provenance, e.g. "conversation:<thread_id>" for seeder-promoted facts.
    source_trace: str = ""
    created_at: datetime
    # Last write to this key; distinct from created_at. NULL = never updated.
    updated_at: datetime | None = None
    expires_at: datetime | None = None
    valid_at: datetime | None = None  # real-world time the fact became true; NULL = unsupplied
    tombstoned_at: datetime | None = None  # None for live rows
    # Lifecycle state from loom.memory.status, so a superseded row served on
    # request is recognisable.
    status: str = "active"
    pinned: bool = False
    verified_by: str = ""
    verification: str = "none"  # human | process | stale | none
    # Who said it and whether anyone decided it, as on memory.get; derived from `tags`,
    # `memory_type`, `pinned` and `verification`. `stage` rides every projected entry.
    said_by: SaidBy = ""
    stage: MemoryStage = ""
    # Where the row applies, from `tags`, as on memory.get; left out on a row that
    # applies everywhere.
    fact_scope: FactScope = "everywhere"
    # The branch a branch row is kept for, from `tags`; left out on any other row.
    fact_branch: str = ""
    # Whose a person row is, as on memory.get, which the list sets; left out on any other
    # row.
    fact_scope_label: str = ""
    # A session or branch row whose session idled or whose branch merged; left out
    # unless true.
    fact_scope_ended: bool = False
    evidence_count: int = 1
    recall_count: int = 0
    last_recalled_at: datetime | None = None
    tags: list[str] = Field(default_factory=list)
    entities: list[str] = Field(default_factory=list)
    # Writer's identity tuple, so cross-agent list views (agent="*") can re-issue
    # per-row memory.get with the strict identity that wrote each row.
    agent: str = ""
    user_id: str = ""
    session_id: str = ""
    # Serialized value, for the header search bar's client-side substring filter.
    value: dict[str, Any] | list[Any] | str | int | float | bool | None = None
    # The row's value is longer than the `value`
    # sent (the preview was cut), so a caller that needs the whole value
    # reads the row; the stored hash and cap ride so it need not otherwise.
    # A high row comes with no value, no hash and no entities: read it by key.
    value_truncated: bool = False
    content_sha256: str = ""
    char_limit: int | None = None
    # Sensitivity tier ('' | low | medium | high); the server withholds a high row's value.
    sensitivity: str = ""
    # Who wrote the version served and how its content came to be held, and when its
    # content stops holding; only on an entry of a list at another time.
    actor: str = ""
    source_class: str = ""
    valid_to: datetime | None = None
    # The repositories whose instruction files carry this memory, or whose review declined
    # or kept its line, as on memory.get. Comes with every entry, projected or not, and is
    # left out when there is none.
    instruction_refs: list[InstructionRef] = Field(default_factory=list)

    @model_validator(mode="after")
    def _derived(self) -> _MemoryListEntry:
        self.version_text = str(self.version)
        self.said_by = memory_stage.said_by_of(self.tags)
        self.stage = memory_stage.stage_of(
            self.memory_type,
            self.tags,
            person_attested=self.verification == "human",
            pinned=self.pinned,
        )
        self.fact_scope, self.fact_branch = wire_of(self.tags)
        return self


class MemoryListOutput(BaseModel):
    @model_serializer(mode="wrap")
    def _omit_past_time_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # `coverage` and `next_cursor` only on a list at another time.
        data: dict[str, Any] = handler(self)
        if self.coverage is None:
            data.pop("coverage", None)
            data.pop("next_cursor", None)
        return data

    # The matching rows in the requested order; empty on an `unchanged` poll.
    entries: list[_MemoryListEntry]
    # true when more rows matched than `limit`, or, on a list at another time, when the
    # page ended before the end of the scope
    truncated: bool
    # Rows this page read from `offset`, those left out included: the next page's offset is
    # `offset + rows_read`, which `len(entries)` understates when the authority dropped a
    # row or a row's listed version was gone before its value was read. Such a row's key
    # was written again, or erased, while the page was read.
    rows_read: int = 0
    # Total rows matching this scope (ignores `limit`), so callers can show
    # "N of TOTAL". 0 on an `unchanged` poll, which carries no counts.
    total: int = 0
    # Of `total`, how many were created since UTC midnight today — the true
    # "today" count (not the truncated page count the day-group headers show).
    today: int = 0
    # The namespace's newest memory version (any
    # agent, any status — every write moves it). Send it back as
    # `known_version` to learn cheaply whether anything changed. "" when the
    # namespace has no rows, the read did not compute it, or a write landed while the
    # rows were read.
    namespace_version: str = ""
    # True when `known_version` matched: entries, total and today were not
    # read and are their defaults.
    unchanged: bool = False
    # When a `prefix` listing is empty, how many rows under
    # the prefix it left out as `duplicate`/`superseded`, and the flag that
    # serves them. 0 / "" otherwise.
    # A prefix listing is a lookup by name, so an empty one names what it hid.
    hidden: int = 0
    # A sentence naming those hidden rows and the flag that lists them; '' otherwise.
    hidden_hint: str = ""
    # What a list at another time covers and what it may leave out; only on an answer
    # to a request that sent a time field. Such an answer is in key order and carries
    # no counts: `total`, `today` and `hidden` are 0.
    coverage: Coverage | None = None
    # On a list at another time, the position after this page: send it as `cursor` with
    # the same time fields and filters. Set exactly when `truncated` is true.
    next_cursor: str | None = None


# ============================================================
# memory.get_by_id / memory.update_by_id — opaque-UUID addressing
# ============================================================


# The most keys one memory.keys answer carries.
MEMORY_KEYS_MAX = 100_000  # not a setting: a wire bound the request schema and SDKs publish


class MemoryKeysInput(BaseModel):
    org: str
    namespace: str
    # The most keys to answer; `truncated` says when the namespace holds more.
    limit: int = Field(default=MEMORY_KEYS_MAX, ge=1, le=MEMORY_KEYS_MAX)


class MemoryKeyRef(BaseModel):
    agent: str
    user_id: str
    session_id: str
    memory_key: str


class MemoryKeysOutput(BaseModel):
    # Every live row's identity and key, read by one statement, so the set is the
    # namespace at one moment (memory.list's pages are read one at a time). The rows
    # memory.list serves with every identity at "*", superseded and duplicate rows included
    # and proposed rows left out.
    keys: list[MemoryKeyRef]
    # True when the namespace holds more than `limit` live rows.
    truncated: bool = False


class MemoryGetByIdInput(BaseModel):
    org: str
    memory_id: str  # UUID returned by memory.set
    # Record time and world time, as on memory.get: the answer comes from the version
    # history of the id's key and carries a verdict and a coverage block.
    known_as_of: datetime | None = Field(default=None, description=KNOWN_AS_OF_HELP)
    as_of: datetime | None = Field(default=None, description=AS_OF_HELP)
    # With a time field: withhold a version whose world start its writer did not state.
    stated_dates_only: bool = False
    # True answers a 'high' row without its value or hash, and audits no sensitive read.
    omit_high_value: bool = False
    # True also answers the decision's review records, oldest first, with a correction's
    # text before and after; reject reasons and notes only to writers. Unlisted on MCP:
    # every read carries `confirmation`, and the history is for a person reading it.
    include_reviews: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)


class MemoryGetByIdOutput(PastTimeItem, DecisionTrustOptional):
    @model_serializer(mode="wrap")
    def _omit_past_time_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if self.verdict is None:
            without_past_time_fields(data, "coverage", "status")
        if not self.instruction_refs:
            data.pop("instruction_refs", None)
        if not self.upstream_changes:
            data.pop("upstream_changes", None)
            data.pop("upstream_changes_more", None)
        return without_unset_trust(data, self)

    # False when no live row carries this id in the org, the caller cannot read its
    # namespace, or it can read more than one holding it (a restored namespace keeps the
    # ids; use memory.get by key). With a time field: true when a version of the id's
    # key answers (`verdict` is `value` or `redacted`).
    found: bool
    # What an answer for another time covers; only with a time field.
    coverage: Coverage | None = None
    # The lifecycle status of the version served; only with a time field.
    status: str | None = None
    # The id asked for; '' when not found.
    memory_id: str = ""
    namespace: str = ""
    agent: str = ""
    user_id: str = ""
    session_id: str = ""
    # The row's key; '' when not found.
    memory_key: str = ""
    # The row's memory type; None when not found.
    memory_type: MemoryType | None = None
    # The stored value as written (text, object, list or scalar).
    value: dict[str, Any] | list[Any] | str | int | float | bool | None = None
    # The writer's confidence in the fact, 0..1.
    confidence: float | None = None
    # Nanosecond version of the live row.
    version: int | None = None
    # When the key was first written; kept across later versions.
    created_at: datetime | None = None
    # When the row expires; None = no expiry.
    expires_at: datetime | None = None
    # Real-world time the fact became true; None when never supplied.
    valid_at: datetime | None = None
    # End of the fact's stated validity; None = open interval.
    valid_to: datetime | None = None
    # True when the row was saved pinned.
    pinned: bool = False
    # SHA-256 of the live value (canonical JSON); pass back as if_match_sha256
    # on the next memory.update_by_id for a no-clobber update.
    content_sha256: str = ""
    # Who attested the row (`human:<subject>` / `process:<subject>`); '' = none.
    verified_by: str = ""
    # When that attestation was made; None = none.
    verified_at: datetime | None = None
    # human | process: attested and unchanged since; stale: the content changed
    # after the attestation; none.
    verification: str = "none"
    # '' | low | medium | high. A 'high' read is audited.
    sensitivity: str = ""
    # Who wrote the live version and how it entered memory.
    actor: str = ""
    # How the content entered memory: asserted | extracted | observed | derived |
    # imported | external; '' when not found.
    source_class: str = ""
    # Lock in force and expiry post-action.
    lock_mode: str = ""
    # Why the lock was set; '' when unlocked or lapsed.
    lock_reason: str = ""
    # When the lock lapses; None = open-ended, or no lock.
    lock_until: datetime | None = None
    # Who set the lock (`human:<subject>` / `process:<subject>` under auth); '' when unlocked.
    locked_by: str = ""
    # What the expiry sweep does when `expires_at` passes: tombstone | demote |
    # anonymize; '' = tombstone.
    on_expire: str = ""
    # Why the expiry was set, as the writer gave it; '' when none.
    expire_reason: str = ""
    # The repositories whose instruction files carry this memory, or whose review declined
    # or kept its line, as on memory.get. Left out when there is none.
    instruction_refs: list[InstructionRef] = Field(default_factory=list)
    # The upstream changes, as on memory.get. Left out when none changed.
    upstream_changes: list[UpstreamChange] = Field(default_factory=list)
    # How many more changes there are than `upstream_changes` lists.
    upstream_changes_more: int = 0
    # The outcome quote of a mined decision with its turn, speaker, offset and link; null
    # for a recorded decision and one mined before quotes were recorded. Left out, with
    # `source_gone`, for a row that is no decision.
    quote: QuoteOut | None = None
    # True for a decision mined from a document that was removed, kept because a person
    # stood behind it: its quotes can no longer be checked.
    source_gone: bool = False
    # A decision's review records, oldest first, with `include_reviews`; left out otherwise
    # and for a row that is no decision.
    reviews: list[ReviewEntry] | None = None


class MemoryUpdateByIdInput(BaseModel):
    """Update a row by id; retryable 503 `ADMISSION_CONTENDED` if the row changes during the call.
    That refusal writes no memory version; read the current row before retrying."""

    org: str
    # The row's stable id (from `memory.set` or a read), org-wide.
    memory_id: str
    # None = keep the current value (a tags/concepts-only rewrite).
    value: dict[str, Any] | list[Any] | str | int | float | bool | None = None
    # Replace the row's tags / concept keys (None = keep). The whole row is
    # re-emitted either way (ReplacingMergeTree) and its embedding is
    # recomputed.
    tags: list[str] | None = None
    # Replace the row's code concepts (symbol, library and error names); None keeps
    # them.
    concepts: list[str] | None = None
    # No-clobber precondition; same shape as MemorySetInput.if_match_sha256.
    if_match_sha256: str = ""
    # Char cap, same as MemorySetInput. Write-through: pass back the row's current
    # char_limit to preserve it across updates.
    char_limit: int | None = None
    # An expired row answers 409 EXPIRED unless the caller says revive=True,
    # which also clears the expiry.
    revive: bool = False
    # Entities the new value names: [] names none, and unset keeps the row's entities the
    # new value still names.
    entities: list[str] | None = None
    # The facts the new value states, as MemorySetInput.relations; [] states none.
    relations: list[Fact] = Field(
        default_factory=list, max_length=MAX_TRIPLES_PER_ROW, json_schema_extra=MCP_HIDDEN
    )


class MemoryUpdateByIdOutput(BaseModel):
    # False when the revision was held (`admission`), when memory_id has no live row in a
    # namespace the caller can write, or has one in several (a restored namespace keeps the
    # ids; use memory.update by key there).
    updated: bool
    # Nanosecond version of the written row; 0 when nothing was written.
    new_version: int = 0
    # SHA-256 of the revision's value: the one sent, or the kept one when none is sent.
    content_sha256: str = ""
    # The semantic conflict verdict on the new value, as
    # memory.set computes it — "" when the check did not run (flag off or a
    # non-searchable type), else clear | duplicate | merge | conflict | refines.
    conflict_verdict: str = ""
    # How many existing rows the conflict check matched the new value to.
    conflict_peers: int = 0
    # Set when the new value restates or near-duplicates another row: that
    # row's memory_id (mirrors MemorySetOutput.duplicate_of).
    duplicate_of: str = ""
    # "held" when the revision was stored for a later admission (`updated` is false;
    # memory.held_status says what became of it), else "".
    admission: str = ""
    # The held revision's id for memory.held_status; "" unless `admission` is "held".
    held_id: str = ""


class MemoryApplyEverywhereInput(BaseModel):
    """Make a memory kept for one session, branch or person apply everywhere, as a new
    version that drops its scope tags; `undo` restores the scope the last one removed.
    Name the memory by `memory_id`, or by `namespace` and `memory_key`."""

    org: str
    memory_id: str = Field(
        default="", description="The memory's id; or name it by namespace and memory_key."
    )
    namespace: str = Field(
        default="", description="The namespace that holds memory_key; read only with a key."
    )
    memory_key: str = Field(
        default="", description="The memory's key, with namespace; or name it by memory_id."
    )
    agent: str = Field(
        default="",
        description="Narrows a key to one writer's agent; '*' or empty matches any writer.",
    )
    user_id: str = Field(
        default="", description="Narrows a key to this user's rows; '' or '-' matches any."
    )
    session_id: str = Field(
        default="", description="Narrows a key to this session's rows; '' or '-' matches any."
    )
    undo: bool = Field(
        default=False, description="True restores the scope the last apply-everywhere removed."
    )
    if_match_sha256: str = Field(
        default="", description="The content hash from the read; a changed memory answers 409."
    )


class MemoryApplyEverywhereOutput(BaseModel):
    # True when a new version was written.
    applied: bool
    # Why nothing was written: `not_found` (no live row the caller can write),
    # `not_scoped` (it applies everywhere already), `nothing_to_undo` (its last change was
    # not an apply everywhere) or `history_behind` (its history is not caught up: retry).
    reason: Literal["", "not_found", "not_scoped", "nothing_to_undo", "history_behind"] = ""
    # The memory's id; '' when not found.
    memory_id: str = ""
    # The memory's key; '' when not found.
    memory_key: str = ""
    # The namespace that holds the memory; '' when not found.
    namespace: str = ""
    # Where the memory applied before the call (`fact_scope`); '' when not found.
    scope_before: str = ""
    # Where it applies after the call; the same as `scope_before` when nothing was written.
    scope_after: str = ""
    # The branch of the branch scope the call removed or restored, or of the one the
    # memory keeps when nothing was written; '' for any other scope.
    fact_branch: str = ""
    # The written version; None when nothing was written.
    new_version: int | None = None
    # The SHA-256 of the written version's value; '' when nothing was written.
    content_sha256: str = ""
    # The conflict verdict of the written version, as memory.update_by_id answers it; None
    # when nothing was written.
    conflict_verdict: str | None = None
    # The memory_id of the row the written version restates, '' for none; None when
    # nothing was written.
    duplicate_of: str | None = None


class MemoryUpdateInput(BaseModel):
    """Update a fact by key; retryable 503 `ADMISSION_CONTENDED` if the row changes during the call.
    That refusal writes no memory version; read the current row before retrying. The op
    for "the fact changed or got more specific".

    Resolves `memory_key` namespace-wide when no identity field is given —
    the row's agent / user_id / session_id are whatever wrote it, which the
    caller who just read the key through search or ask usually does not
    hold. Exactly one live row → the update_by_id path (lock, expiry,
    hash precondition, new version, embedding refresh). None → updated=False
    with reason="not_found". Several → 409 AMBIGUOUS_KEY listing them, so
    the caller narrows by identity or falls back to memory.update_by_id.
    """

    org: str
    namespace: str
    # The key to update, resolved across the namespace unless an identity field
    # below narrows it.
    memory_key: str
    # None = keep the current value (a tags/concepts-only rewrite).
    value: dict[str, Any] | list[Any] | str | int | float | bool | None = None
    # Narrows the key to rows written by this agent; "", "-" or "*" = any agent.
    agent: str = ""
    # Narrows the key to this user's rows; "" or "-" = any user.
    user_id: str = ""
    # Narrows the key to this session's rows; "" or "-" = any session.
    session_id: str = ""
    # The run this revision is made under: stamped on the new
    # version's row so the run ledger and the `acted` fold see that this run
    # rewrote the key. Not a filter — the key is resolved as above. "" keeps
    # the row's own run_id.
    run_id: str = Field(default="", max_length=128)
    # Replace the row's tags (lowercased); None keeps them, [] clears them.
    tags: list[str] | None = None
    # Replace the row's code concepts (symbol, library and error names); None keeps
    # them.
    concepts: list[str] | None = None
    # New confidence for the written version (None = keep the row's).
    confidence: float | None = Field(default=None, ge=0.0, le=1.0)
    # Why the fact changed — lands in the audit row (audit=True), not on the memory.
    reason: str = Field(default="", max_length=500)
    # Content hash the live row must still carry, else 409 PRECONDITION_FAILED;
    # '' skips the check.
    if_match_sha256: str = ""
    # Char cap on the new value (422 on exceed); None = no cap on the new version,
    # so pass the row's cap back to keep it.
    char_limit: int | None = None
    # Allow updating an expired row (else 409 EXPIRED); the update clears its expiry.
    revive: bool = False
    # Entities the new value names: [] names none, and unset keeps the row's entities the
    # new value still names.
    entities: list[str] | None = None
    # The facts the new value states, as MemorySetInput.relations; [] states none.
    relations: list[Fact] = Field(
        default_factory=list, max_length=MAX_TRIPLES_PER_ROW, json_schema_extra=MCP_HIDDEN
    )


class MemoryUpdateCandidate(BaseModel):
    memory_id: str
    agent: str = ""
    user_id: str = ""
    session_id: str = ""
    version: int = 0
    status: str = ""


class MemoryUpdateOutput(BaseModel):
    # True when a new version was written; False with `reason` otherwise.
    updated: bool
    # Stable id of the updated row; '' when not found.
    memory_id: str = ""
    # The row's key (the asked key when not found).
    memory_key: str = ""
    # Nanosecond version of the written row; 0 when nothing was written.
    new_version: int = 0
    # SHA-256 of the new value; send it as `if_match_sha256` on the next write.
    content_sha256: str = ""
    # "" on success; "not_found" when no live row carries the key.
    reason: str = ""
    # Filled only when the key resolved to several rows (also in the 409 detail).
    candidates: list[MemoryUpdateCandidate] = Field(default_factory=list)
    # See MemoryUpdateByIdOutput.
    conflict_verdict: str = ""
    # How many existing rows the conflict check matched the new value to.
    conflict_peers: int = 0
    # memory_id of the row the new value restates, when the check found one.
    duplicate_of: str = ""


class MemoryAmendInput(BaseModel):
    """Correct what a memory says about a past period that is over.

    Records `value` as what the key held from `valid_from` up to, not including,
    `valid_to`. The current text is kept and stays the newest version, so a read with no
    time field answers as before. A read about a date inside the period answers `value`
    from the record time of this call onward; a read as recorded before it answers what
    was held then. When the period ends after the current text's start, or the current
    text has no known start, that start moves to the end of the period.

    The key is resolved as memory.update resolves it. The call writes nothing memory.set
    would refuse for the caller and the key (another member's row, a locked key, a
    refused value, a row held for review), and nothing to a key with no live row: a
    deleted key answers `reason: "not_found"`.
    """

    org: str
    namespace: str
    # The key to correct, resolved across the namespace unless an identity field below
    # narrows it.
    memory_key: str
    # The corrected text for the period.
    value: dict[str, Any] | list[Any] | str | int | float | bool
    # Start of the period, inclusive; a time without an offset is UTC, cut to the second.
    valid_from: datetime
    # End of the period, exclusive: after `valid_from`, not in the future and not after
    # the current text's own end. A time without an offset is UTC, cut to the second.
    valid_to: datetime
    # Narrows the key to rows written by this agent; "", "-" or "*" = any agent.
    agent: str = ""
    # Narrows the key to this user's rows; "" or "-" = any user.
    user_id: str = ""
    # Narrows the key to this session's rows; "" or "-" = any session.
    session_id: str = ""
    # Why the period is corrected: lands in the audit row, not on the memory.
    reason: str = Field(default="", max_length=500)
    # Where the corrected text came from, as MemorySetInput.source_trace.
    source_trace: str = ""
    # Content hash the current text must still carry, else 409 PRECONDITION_FAILED;
    # unset skips the check.
    if_match_sha256: str | None = None

    @field_validator("source_trace")
    @classmethod
    def _source_trace(cls, v: str) -> str:
        return caller_trace(v)


class MemoryAmendOutput(BaseModel):
    # True when the correction was written; False with `reason` otherwise.
    amended: bool
    # "" on success; "not_found" when no live row carries the key.
    reason: str = ""
    # Stable id of the corrected memory; "" when not found.
    memory_id: str = ""
    # The row's key (the asked key when not found).
    memory_key: str = ""
    # Version of the correction; null when nothing was written.
    correction_version: int | None = None
    # Version of the current text's new copy, the key's newest; null when nothing was
    # written.
    head_version: int | None = None
    # SHA-256 of the corrected value; "" when nothing was written.
    content_sha256: str = ""
    # The current text's stated start after the call; null when it states none.
    head_valid_from: datetime | None = None


class MemoryRedactInput(BaseModel):
    """Scrub the value of a historical memory row, preserving its audit entry.
    Refuses the live head (caller must memory.delete first).

    Addressed by (memory_id, version): every version of a memory shares one
    memory_id, so the version is what identifies the specific historical row.
    For secret-leak / PII scrubbing. Orthogonal to memory.delete: delete
    tombstones the memory; redact scrubs one historical row, and the later versions of
    its key that copy its text (a touch, a lock, the delete's tombstone; the live head
    left alone), so a restore of the deleted key brings no text back (it answers
    `redacted: true`).

    The version is looked up in loom.memory_versions, the history mirror, which
    keeps every version (a merge of loom.memory folds non-head versions into the
    head, but not the mirror). For a durable scrub of live data, delete and
    re-set the head.
    """

    org: str
    # The id every version of the memory shares; `version` picks the historical row.
    memory_id: str
    # The target row's version, from memory.set or memory.history. A decimal string is
    # accepted: a nanosecond version is above 2^53, which a JavaScript number rounds.
    version: int | str
    reason: str = ""  # short justification; the audit row keeps its SHA-256 and length
    redacted_by: str = ""  # actor for the audit row (caller-supplied)

    @field_validator("version")
    @classmethod
    def _decimal(cls, v: int | str) -> int:
        return version_number(v)


class MemoryRedactOutput(BaseModel):
    # False when memory_id or that version is not found, or the caller is not admin of
    # its namespace.
    redacted: bool
    refused_head: bool = False  # True when the target was the live head
    # UTC time of the scrub; None when nothing was redacted.
    redacted_at: datetime | None = None
    # The cached answers (the model response cache and code.ask's) whose window or quoted
    # memory keys held the redacted key, a profile key the redact reached or a shared
    # copy's key, deleted with it: the stored text that quoted the value. A profile key is
    # shared by every user's profile, so its rows are deleted across the org.
    cache_rows_deleted: int = 0
    # Stored `memory.ask` precedents that quoted the redacted key, a profile key the
    # redact reached or a shared copy's key, deleted with it, across the org for a
    # profile key.
    precedent_rows_deleted: int = 0
    # The typed records of a decision deleted with the redacted versions they were
    # written with: records, not rows. 0 for any other memory and on a repeat.
    records_deleted: int = 0


class MemorySweepExpiredInput(BaseModel):
    """Run one expiry-sweep pass now — the same pass the
    `memory_expiry_sweep` worker runs on its interval, scoped to one namespace.
    `dry_run=True` reports what would happen."""

    org: str
    # The namespace swept; required, so the gate checks the caller's admin role
    # there (the worker sweeps every namespace).
    namespace: str
    # At most this many expired rows handled in the pass.
    limit: int = Field(default=500, ge=1, le=5000)
    # True counts and samples what the pass would do, writing nothing.
    dry_run: bool = False

    @model_validator(mode="after")
    def _names_a_namespace(self) -> MemorySweepExpiredInput:
        # Blank or "-" reads as no namespace at the gate, and the scan as the whole
        # org. Refused, never rewritten: the gate reads the field verbatim.
        if present(self.namespace) is None:
            raise ValueError("namespace: name the namespace to sweep")
        return self


class MemorySweepExpiredOutput(BaseModel):
    # Expired live rows the pass read.
    scanned: int = 0
    # Rows tombstoned (or that would be, under `dry_run`).
    tombstoned: int = 0
    # Rows demoted: expiry cleared, confidence scaled down (or would be, under `dry_run`).
    demoted: int = 0
    # Rows anonymized: value replaced by a marker, embeddings tombstoned, the shell row
    # kept (or would be, under `dry_run`).
    anonymized: int = 0
    # Rows left as they are because a lock refuses their post-action; reads still
    # hide them.
    locked_skipped: int = 0
    # Candidates skipped after renewal, deletion or source-head contention, including
    # unchanged candidates left in a batch refused again.
    moved_skipped: int = 0
    # Echo of the request's `dry_run`.
    dry_run: bool = False
    # Up to 20 handled rows: memory_key, namespace, agent, action, expired_at.
    sample: list[dict[str, Any]] = Field(default_factory=list)
    # Errors of the pass (`scan:`, `insert:`, `mirror:`); empty on a clean run.
    failures: list[str] = Field(default_factory=list)


# ============================================================
# memory.verify — attest to one row; the attestation binds to its content.
#
# Reinforce with provenance. `pinned` protects a fact from conflict eviction
# and says nothing about who checked it; `confidence` is the writer's own
# number. `memory.verify` records an actor (`human:<subject>` or
# `process:<subject>`, decided from the caller's token, never the body) and
# the canonical content hash attested to. Readers derive a state —
# human / process / stale / none — against the current hash, so an edit after
# the attestation shows as `stale` rather than silently keeping the badge.
# ============================================================


class MemoryVerifyInput(BaseModel):
    """Attest or revoke, refusing content other than `if_match_sha256` with 409
    `PRECONDITION_FAILED` and a source that changes during the call with retryable 503
    `ADMISSION_CONTENDED`. A refusal writes no memory version; read the current row
    before retrying.

    Address the row by `memory_id`, or by `namespace` + `memory_key` with the
    writer identity (`agent`, `user_id`, `session_id`; default '-').

    Under auth the actor is the caller's token subject, prefixed `human:` or
    `process:` (service account). `actor` is read only when no auth context
    exists (dev mode) and must then be well-formed. `revoke=True` clears the
    attestation.

    """

    org: str
    # The row to attest, by id; '' = address it by `namespace` + `memory_key`.
    memory_id: str = ""
    namespace: str = ""
    agent: str = "-"
    user_id: IdentityName = "-"
    session_id: IdentityName = "-"
    # With `namespace` and the writer identity, the row to attest when no
    # `memory_id` is sent.
    memory_key: str = ""
    # True clears the attestation instead of making one.
    revoke: bool = False
    # The `content_sha256` `memory.get` or `memory.get_by_id` returned for the content
    # being attested or revoked: another live hash answers 409 `PRECONDITION_FAILED`
    # and writes nothing; '' checks nothing.
    if_match_sha256: str = ""
    # Attester recorded without auth (`human:` / `process:` + subject; '' is `human:you`
    # on a single-user server's own HTTP call), while under auth the token decides.
    actor: str = ""


class MemoryVerifyOutput(BaseModel):
    # False when the row does not exist, has expired or the caller cannot write its
    # namespace; by memory_id, also when the caller can write more than one live
    # namespace holding it (a restored namespace keeps the ids; pass namespace +
    # memory_key).
    found: bool
    # False only when revoking a row with no attestation: every attestation writes a
    # version, a repeat by the same actor too.
    changed: bool = False
    # Stable id of the attested row; '' when not found.
    memory_id: str = ""
    # The row's key; '' when not found.
    memory_key: str = ""
    namespace: str = ""
    # The attester now on the row; '' after a revoke. For a decision, the earliest person
    # other than its writer whose confirmation stands at this content (else the writer);
    # `verified_at` is the newest such confirmation, or your repeat of one.
    verified_by: str = ""
    # When the attestation was made; None after a revoke.
    verified_at: datetime | None = None
    # State against the live content hash: human | process | stale | none.
    verification: str = "none"
    # Version of the row after the call (the new row's when `changed`).
    version: int = 0
    # Canonical hash the attestation is bound to (== the row's live hash).
    content_sha256: str = ""


class MemoryHeldStatusInput(BaseModel):
    """What became of a held memory write: still held, or its admission's verdict."""

    org: str
    # The `held_id` a memory.set or memory.update_by_id answered with `admission: "held"`.
    held_id: str
    # The user a token whose read scope is its own user reads as, when the token does not
    # pin one, as on memory.get; a held write of another user answers as not found.
    user_id: str | None = None
    # The session a token whose read scope is its own session reads as, when the token does
    # not pin one; a held write of another session answers as not found.
    session_id: str | None = None


class MemoryHeldStatusOutput(BaseModel):
    # False when no held write of that id is in a namespace the caller reads and in its read
    # scope.
    found: bool
    # The id asked about, when found.
    held_id: str = ""
    # held, admitted, merged, refused or superseded; `detail` says why a write was refused
    # or superseded.
    status: str = ""
    # The namespace the write was to.
    namespace: str = ""
    # The key the write was to.
    memory_key: str = ""
    # The op that was held: memory.set or memory.update_by_id.
    operation: str = ""
    # SHA-256 of the held value.
    content_sha256: str = ""
    # Why it was held: `embedder_unreachable` or `deadline`.
    reason: str = ""
    # When the write was held.
    held_at: datetime | None = None
    # When the verdict was recorded; None while it is held.
    decided_at: datetime | None = None
    # The memory an admission committed or merged into; "" otherwise.
    memory_id: str = ""
    # The version an admission committed; 0 otherwise.
    version: int = 0
    # Why the write was refused or superseded: the code its admission answered, or the step
    # that decided it (`redacted`, `deleted`, `cleared`); "" otherwise.
    detail: str = ""
