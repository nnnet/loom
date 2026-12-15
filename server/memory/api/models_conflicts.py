"""Conflicts surface — list + resolve + allowlist management.

memory.set flags semantically-close-but-different rows `status='conflicted'`
and cross-links them via `conflict_with`. `resolve` decisions:
  - revise:   chosen memory wins; peer(s) superseded behind it
  - contract: chosen memory is wrong; tombstone it, restore peer(s)
  - allow:    both legitimate; reactivate both + allowlist the pair

`allow` with a `peer_id` the memory does not list in `conflict_with` is a decision about
two definitions of one name: both apply, and the pair is allowlisted with the content
hash each one served, so an edit to either reopens their dispute. `confirm` records for
such a pair that the two disagree, on the same two hashes: it prefers neither, exempts no
write and is listed as no exception.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

from server.operations.base import MCP_HIDDEN
from server.operations.read_projection import ProjectedRow

# What settles a marked conflict; `conflicts.propose_revision` suggests only these.
SettleDecision = Literal["revise", "contract", "allow"]
ResolveDecision = Literal["revise", "contract", "allow", "confirm"]


class ConflictsListInput(BaseModel):
    org: str
    namespace: str
    # At most this many rows, 1-500, newest version first.
    limit: int = Field(default=50, ge=1, le=500)
    # Keyset cursor — pass previous response's earliest version to paginate.
    before_version: int | None = None
    # A badge needs the numbers, not the rows. With count_only the answer is `total` and
    # `proposals` and no row (no value column read).
    count_only: bool = False
    # With count_only, count now instead of reading the minute-long cache; default off.
    fresh: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # The Memories view marks cards that have a
    # conflict and needs only the keys. With keys_only the answer is `keys`
    # from one FINAL read of the key columns — no value column.
    keys_only: bool = False
    # The output fields the caller reads (a whitelist resolved against the row model; an
    # unknown name is a 422); unset, every field. Every row keeps `memory_key` and
    # `sensitivity`. Every list operation is projectable.
    fields: list[str] | None = None


class _ConflictRow(ProjectedRow):
    memory_id: str
    memory_key: str
    memory_type: str
    # The row's value; null for a high row, whose value is read by key (memory.get).
    value: dict[Any, Any] | list[Any] | str | int | float | bool | None
    version: int
    pinned: bool
    created_at: datetime
    conflict_with: list[str]
    # True when the caller's read scope left out a peer this row names: `conflict_with`
    # then lists only the peers in that scope, and a resolve without `peer_id` still
    # writes the others flagged against the row.
    conflict_with_hidden: bool = False
    content_sha256: str = ""  # "" for a high row
    # Sensitivity tier ('' | low | medium | high); a high row comes without its value.
    sensitivity: str = ""
    # Server-stamped capture provenance; blank means caller-written or legacy/unknown.
    capture_origin: str = ""


class ConflictSourceCounts(BaseModel):
    """Conflicted row counts for one resolver state, not pair counts."""

    plugin_captured: int = 0
    caller_written: int = 0
    unknown: int = 0


class ConflictBacklog(BaseModel):
    """Conflicted rows split by resolver state and conservative provenance."""

    pending_judgement: ConflictSourceCounts = Field(default_factory=ConflictSourceCounts)
    resolver_judged: ConflictSourceCounts = Field(default_factory=ConflictSourceCounts)
    cosine_only: ConflictSourceCounts = Field(default_factory=ConflictSourceCounts)


class ConflictsListOutput(BaseModel):
    # Conflicted memories, newest version first, without a row whose listed version was
    # gone before its value was read; empty on a `count_only` or `keys_only` call. Such a
    # row's key was written again, or erased, while the page was read, so a page can hold
    # fewer rows than `limit`.
    rows: list[_ConflictRow]
    # The version of the last row the page listed, in `rows` or left out: pass it as
    # `before_version` for the next page; null on the last page.
    next_before_version: int | None = None
    # The live conflicted count for the namespace; set on a count_only call.
    total: int | None = None
    # The pending proposals in the same scope, from the same read; set on a count_only call.
    proposals: int | None = None
    # Row-based backlog split, present on `count_only`; reciprocal links are not pairs.
    backlog: ConflictBacklog | None = None
    # The conflicted memory keys of the namespace; set on a keys_only call.
    keys: list[str] | None = None


class ConflictsResolveInput(BaseModel):
    org: str
    namespace: str
    # The conflicted memory the decision is about (an org-wide id); it must live in
    # `namespace`.
    memory_id: str
    # `revise` keeps it and supersedes the peers flagged against it, whose `superseded_by`
    # then names it; `contract` tombstones it and reactivates them; `allow` reactivates it
    # and them and allowlists each key pair for the two texts it read; `confirm` records
    # that two definitions disagree. An `allow` records no pair for a peer that was
    # superseded or is a duplicate. A later edit of either memory of an allowed pair is
    # checked again, and a `confirm` settles no conflict: it takes the two definitions
    # `memory_id` and `peer_id` name as they read now.
    decision: ResolveDecision
    # Optional: scope the resolve to one specific peer (revise against just that one),
    # which must be flagged against it too: conflicted and naming it in its own
    # conflict_with. If unset, the resolve fans out across the peers flagged against it; a
    # peer flagged only against other rows is left as it is. An `allow` whose `peer_id` the
    # memory does not list in conflict_with settles no conflict: it is a decision that
    # two definitions both apply. The two must be live definitions saved for the whole
    # namespace under a `definition/` key that share a name and differ in text (the
    # claims of one `memory.definitions.disputes` dispute), or the call is refused by
    # name. It needs the admin role on `namespace` and a `reason`, changes no memory, and
    # allowlists the pair with both content hashes, so the dispute reads `allowed` until
    # either definition is edited. A `confirm` requires `peer_id` and takes the same two
    # definitions on the same terms. It refuses a peer the memory lists in conflict_with
    # and two definitions whose `applies_to` tells them apart (different teams or
    # products, or periods that share no day), and records the pair with both hashes as
    # a confirmed disagreement: the dispute reads `confirmed` until either definition is
    # edited, and no write is exempted.
    peer_id: str | None = None
    # Why; appended to the `source_trace` of the rows it supersedes or tombstones and
    # stored on allowlist rows (first 512 characters). Required for an allow of two
    # definitions and for a confirm.
    reason: str = ""
    # Who resolved it, recorded beside `reason` on a superseded or tombstoned row (first
    # 128 characters); not checked against the token. Unused by `allow` and `confirm`,
    # which record the token's actor, and then named in `ignored_args`.
    resolved_by: str = ""
    # For an allow of two definitions and for a confirm: the `content_sha256` of the
    # definition `memory_id` names, as `memory.definitions.disputes` served it. When it
    # or `peer_approved_sha256` is not the hash of the definition's current text the call
    # is refused 409 `PRECONDITION_FAILED` with both current hashes (`current_sha256`,
    # `peer_current_sha256`): read the dispute again and decide on that text. Unused by
    # every other resolve, and then named in `ignored_args`.
    approved_sha256: str = Field(default="", max_length=64)
    # The same for the definition `peer_id` names.
    peer_approved_sha256: str = Field(default="", max_length=64)


class ConflictsResolveOutput(BaseModel):
    # False when the memory or the peer named in `peer_id` is unknown, is not in
    # `namespace`, or is not one side of an unresolved conflict (a memory that is not
    # flagged, or a proposal awaiting review), also when a row the resolve would write
    # stopped being one while the call ran; no memory was written then. Without
    # `peer_id`, a peer that is not flagged or not in `namespace` is left as it is.
    # An allow of two definitions or a confirm is true once the pair is recorded, and
    # false, as for an unknown memory, when the caller lacks the admin role on
    # `namespace`.
    resolved: bool
    # The decision, echoed.
    decision: ResolveDecision
    # Every memory id this call superseded, tombstoned or reactivated; empty for an allow
    # of two definitions and for a confirm, which change no memory.
    affected_memory_ids: list[str]
    # When the resolve ran (UTC); null when nothing was resolved.
    resolved_at: datetime | None = None
    # The namespace's conflicted count under the caller's read scope, counted after the
    # writes; null when nothing was resolved or the count failed, and for an allow of two
    # definitions or a confirm.
    total: int | None = None
    # The request fields this call did not use: `resolved_by` on an `allow` or a
    # `confirm`, and the two approved hashes on a resolve that is neither an allow of two
    # definitions nor a confirm.
    ignored_args: list[str] = Field(default_factory=list)


class ConflictsResolverAcceptItem(BaseModel):
    # The row that stays (the resolver's suggested winner) and the row it supersedes.
    memory_id: str
    peer_id: str
    # The content hash of each as the person reviewed them; a row changed since is stale.
    memory_sha256: str = Field(min_length=64, max_length=64)
    peer_sha256: str = Field(min_length=64, max_length=64)


class ConflictsBulkAcceptInput(BaseModel):
    org: str
    namespace: str
    # Bounded so a request cannot monopolize the resolver or audit store.
    items: list[ConflictsResolverAcceptItem] = Field(min_length=1, max_length=100)


class _ConflictBulkResult(BaseModel):
    memory_id: str
    peer_id: str
    status: Literal["resolved", "stale", "failed"]
    reason: str = ""


class ConflictsBulkAcceptOutput(BaseModel):
    results: list[_ConflictBulkResult]
    requested: int
    resolved: int
    stale: int
    failed: int


class ConflictsProposeRevisionInput(BaseModel):
    org: str
    namespace: str
    # The conflicted memory to advise on (an org-wide id).
    memory_id: str
    # Limit the advice to this one peer from its `conflict_with`; None considers every
    # peer.
    peer_id: str | None = None


class _ConflictCandidateMemory(BaseModel):
    local_id: int
    memory_id: str
    memory_key: str
    value: dict[Any, Any] | list[Any] | str | int | float | bool | None
    pinned: bool
    created_at: datetime


class _ConflictRevisionSuggestion(BaseModel):
    decision: SettleDecision
    target_local_id: int
    peer_local_ids: list[int]
    rationale: str
    apply_operation: str = "conflicts.resolve"


class ConflictsProposeRevisionOutput(BaseModel):
    # False when the memory, or every row it names, is not live in `namespace`.
    found: bool
    # The target first (`local_id` 1), then its live peers, newest first.
    memories: list[_ConflictCandidateMemory] = Field(default_factory=list)
    # At most one suggested `conflicts.resolve`, by local id: revise when the target is
    # pinned or shares a peer's key, contract when a peer is pinned, else allow.
    suggestions: list[_ConflictRevisionSuggestion] = Field(default_factory=list)
    # Always says that nothing was applied: this operation only advises.
    note: str = "No changes were applied."


class ConflictsAllowlistListInput(BaseModel):
    org: str
    namespace: str
    # At most this many pairs, 1-1000, newest first.
    limit: int = Field(default=100, ge=1, le=1000)


class _AllowlistRow(BaseModel):
    memory_key_a: str
    memory_key_b: str
    allowed_at: datetime
    allowed_by: str
    reason: str
    # True when the pair exempts only the two texts it was allowed for; false for an
    # exception by key, which applies to any text under its two keys until removed.
    bound: bool = False


class ConflictsAllowlistListOutput(BaseModel):
    # Live allowed key pairs (`memory_key_a` sorts before `memory_key_b`), newest first.
    # A pair says whether it is bound to the texts it was allowed for; no content hash
    # is served.
    rows: list[_AllowlistRow]


class ConflictsAllowlistRemoveInput(BaseModel):
    """Revoke an allow decision; the pair will re-flag on future writes."""

    org: str
    namespace: str
    # One key of the allowed pair; the order of the two keys does not matter.
    memory_key_a: str
    # The other key of the pair.
    memory_key_b: str
    # Who revoked it; appended with `reason` to the pair's stored reason.
    removed_by: str = ""
    # Why; appended to the pair's stored reason.
    reason: str = ""


class ConflictsAllowlistRemoveOutput(BaseModel):
    # False when no live allowed pair matched.
    removed: bool
