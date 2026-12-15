"""Wire models of `knowledge.legal_hold.*`: a namespace's legal holds over sources and
documents, and the admin-only hold fields other reads carry."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, Field, field_validator

from server.knowledge.domain.legal_holds import (
    MAX_REASON,
    MAX_TARGETS,
    hold_label,
    parse_hold_label,
)

# A request's target list: twice a hold's targets, so a list with repeats still reaches
# the `target_limit` refusal once they are dropped, while the body stays bounded.
_MAX_TARGET_ITEMS = 2 * MAX_TARGETS

TargetKind = Literal["source", "document"]
Placement = Literal["open", "not_in_release", "rolling_out"]
# The hold fields a read answers only to a namespace admin, dropped when None.
HOLD_FIELDS = ("on_hold", "hold_ids", "documents_on_hold", "deferred_deletions")


def omit_none(data: dict[str, Any], names: Iterable[str]) -> dict[str, Any]:
    """`data` without the keys of `names` whose value is None: an answer to a caller who
    may not see them is byte-for-byte the answer without them."""
    for name in names:
        if data.get(name, 0) is None:
            data.pop(name)
    return data


def _hold_id(value: str) -> str:
    return hold_label(parse_hold_label(value))


# A hold's id as sent, "H-7" or "h-7", answered as "H-7".
HoldId = Annotated[str, AfterValidator(_hold_id)]


def _matter(value: str) -> str:
    if not value.strip():
        raise ValueError("reason names the matter")
    return value.strip()


class HoldTargetInput(BaseModel):
    # `source`: a source's name, whose documents are held now and while it writes;
    # `document`: one document's address (`source_uri`).
    kind: TargetKind
    # The source name or the document address.
    value: str = Field(..., min_length=1, max_length=2048)


class HoldTargetOut(BaseModel):
    kind: TargetKind
    value: str
    # `live` while a served source of that name exists, `retired` after it was removed;
    # null for a `document` target.
    source_state: Literal["live", "retired"] | None = None
    # The document's title for a `document` target ('' when untitled, null when no row has
    # the address); '' for a `source` target.
    title: str | None = None


class TargetCoverage(BaseModel):
    # "source:<name>" or "document:<address>".
    target: str
    # The documents (addresses) it covers now.
    documents: int


class WaitingErasure(BaseModel):
    # The erasure, as `erasure.status` takes it.
    erasure_id: str
    # The reference its requester gave, "" for none.
    reference: str = ""
    # Its documents the hold keeps, not erased yet.
    documents: int
    # Turns of a speaker erasure the hold keeps.
    turns: int = 0


class Hold(BaseModel):
    # "H-7"; "" on a place dry run. Hold numbers restart in each namespace: a hold is
    # named by its namespace and its id.
    hold_id: str
    namespace: str
    state: Literal["active", "released"]
    # The matter, shown to namespace admins only.
    reason: str
    targets: list[HoldTargetOut]
    placed_by: str
    placed_at: datetime | None
    updated_by: str = ""
    updated_at: datetime | None = None
    released_by: str = ""
    released_at: datetime | None = None
    # Per target, the documents it covers now.
    coverage: list[TargetCoverage]
    # The distinct documents the hold covers now.
    documents: int
    # Per cause, the documents whose deletion waits on the hold: those of its source
    # targets and of its document targets. Empty on a released hold; null on a place dry
    # run, and when the count could not be read.
    deferred_deletions: dict[str, int] | None = None
    # The erasures that skipped documents the hold keeps, each finished for them once the
    # hold is released. Empty on a released hold; null on a place dry run, and when the
    # count could not be read.
    waiting_erasures: list[WaitingErasure] | None = None


class StillHeld(BaseModel):
    hold_id: str
    documents: int


class WouldRunErasure(BaseModel):
    erasure_id: str
    reference: str
    documents: int


class WouldRun(BaseModel):
    # What a release or a target removal lets run, cause -> documents whose deletion
    # waited on the hold.
    deferred_deletions: dict[str, int] = Field(default_factory=dict)
    # Decisions mined only from those documents that the deletions delete.
    decisions_deleted: int = 0
    # Decisions retired with them (a restore within 14 days brings them back).
    decisions_retired: int = 0
    # Decisions kept: frozen by a person's confirmation.
    decisions_kept: int = 0
    # Erasures that finish for documents the change lets go.
    erasures: list[WouldRunErasure] = Field(default_factory=list)
    # Of the documents whose deletion waits, per other hold, those it keeps.
    still_held: list[StillHeld] = Field(default_factory=list)
    # True when the decision and still_held counts are over the first 1,000 documents.
    truncated: bool = False
    # The documents this change stops the hold preserving, whether or not anything waits
    # on them.
    documents_let_go: int = 0
    # Of those, per other active hold, the documents it still preserves (a document under
    # two counts under each), lowest hold first.
    let_go_kept: list[StillHeld] = Field(default_factory=list)
    # Only a dry run answers it, and only when something would run: send it with confirm.
    # Every other answer, and every refusal's detail, carries ''.
    preview_sha256: str = ""

    def empty(self) -> bool:
        """Nothing would run: the change needs no confirm."""
        return not self.deferred_deletions and not self.erasures


class HeldDocument(BaseModel):
    source_uri: str
    title: str
    # When the document's source last changed; null when it records none.
    item_time: datetime | None = None
    # The target of the hold that covers it: "source:<name>" or "document:<address>".
    target: str
    # Why its deletion waits on the hold; null when nothing waits.
    deferred_cause: str | None = None
    # Other active holds that preserve this document, lowest first; empty when releasing
    # this hold lets it go.
    also_held_by: list[str] = Field(default_factory=list)
    # The erasure waiting on this document (its reference, else its id); null when none.
    waiting_erasure: str | None = None


class KnowledgeLegalHoldPlaceInput(BaseModel):
    """Preserve a namespace's documents for a legal matter: the documents of each source
    target (now and while it writes) and each document target stay undeletable and
    unmovable until a namespace admin releases the hold. `dry_run` answers what the hold
    would cover and writes nothing. Until every server runs a release that places holds it
    answers 503 OVERLOADED `holds_not_ready`, and a server of an older release 409
    PRECONDITION_FAILED `holds_not_in_release` (a dry run is answered)."""

    org: str
    namespace: str
    # The matter, 1-500 characters, shown to namespace admins only.
    reason: str = Field(..., min_length=1, max_length=MAX_REASON)
    # What to preserve: sources by name, documents by address (1-500 once repeats are
    # dropped; more answers BAD_CONFIG `target_limit`; at most 1,000 entries sent).
    targets: list[HoldTargetInput] = Field(..., min_length=1, max_length=_MAX_TARGET_ITEMS)
    # Answer what the hold would cover; write nothing. Default false.
    dry_run: bool = False

    @field_validator("reason")
    @classmethod
    def _stripped(cls, value: str) -> str:
        return _matter(value)


class KnowledgeLegalHoldPlaceOutput(BaseModel):
    # The hold placed, or on a dry run the hold it would be (hold_id "").
    hold: Hold
    # False on a dry run.
    placed: bool


class KnowledgeLegalHoldUpdateInput(BaseModel):
    """Add or remove a hold's targets, or change its matter. When a removal lets
    deletions or erasures run, preview with `dry_run`, then send `confirm` equal to the
    hold id and the dry run's `preview_sha256`."""

    org: str
    namespace: str
    # The hold, "H-7".
    hold_id: HoldId
    # Targets to add (up to 500 on the hold; more answers BAD_CONFIG `target_limit`; at
    # most 1,000 entries sent).
    add_targets: list[HoldTargetInput] = Field(default_factory=list, max_length=_MAX_TARGET_ITEMS)
    # Targets to remove, at most 1,000 entries; a hold keeps at least one.
    remove_targets: list[HoldTargetInput] = Field(
        default_factory=list, max_length=_MAX_TARGET_ITEMS
    )
    # The new matter, 1-500 characters; null keeps it.
    reason: str | None = Field(default=None, min_length=1, max_length=MAX_REASON)
    # Answer what the change would let run, with its preview_sha256; write nothing.
    dry_run: bool = False
    # The hold id, when the change lets deletions or erasures run.
    confirm: str = ""
    # The preview_sha256 of a dry run of the same change; required with confirm when it
    # lets anything run.
    preview_sha256: str = Field(default="", max_length=64)

    @field_validator("reason")
    @classmethod
    def _stripped(cls, value: str | None) -> str | None:
        return None if value is None else _matter(value)


class KnowledgeLegalHoldUpdateOutput(BaseModel):
    hold: Hold
    # What removing the targets lets run; empty fields when nothing waits.
    would_run: WouldRun
    # False on a dry run and when nothing changed.
    changed: bool


class KnowledgeLegalHoldReleaseInput(BaseModel):
    """Release a legal hold: its documents can be deleted and moved again. When anything
    would run, preview with `dry_run`, then send `confirm` equal to the hold id and the
    dry run's `preview_sha256`."""

    org: str
    namespace: str
    # The hold, "H-7".
    hold_id: HoldId
    # Answer what the release would let run, with its preview_sha256; write nothing.
    dry_run: bool = False
    # The hold id, when anything would run.
    confirm: str = ""
    # The preview_sha256 of a dry run of the release; required with confirm when it lets
    # anything run.
    preview_sha256: str = Field(default="", max_length=64)


class KnowledgeLegalHoldReleaseOutput(BaseModel):
    # False when the hold was already released, and on a dry run.
    released: bool
    would_run: WouldRun
    hold: Hold


class KnowledgeLegalHoldListInput(BaseModel):
    """A namespace's legal holds, newest first, with what each covers."""

    org: str
    namespace: str
    # The namespaces to list, up to 50, each needing namespace admin; ["*"] lists every
    # namespace an org admin may read. Default: `namespace`.
    namespaces: list[str] = Field(default_factory=list, max_length=50)
    # List released holds too. Default false.
    include_released: bool = False
    # Holds per page, 1-200. Default 50.
    limit: int = Field(default=50, ge=1, le=200)
    # The previous page's next_cursor.
    cursor: str | None = None


class KnowledgeLegalHoldListOutput(BaseModel):
    holds: list[Hold]
    # Pass as `cursor` for the next page; null on the last.
    next_cursor: str | None = None
    # True when `namespaces: ["*"]` left out restricted namespaces or collections you
    # aren't a member of, so the list may not be complete; names none of them.
    partial: bool = False
    # Whether a hold can be placed now: `open`; `rolling_out`, once every server runs this
    # release; `not_in_release`, from a server of an older release that cannot place them.
    placement: Placement


class KnowledgeLegalHoldGetInput(BaseModel):
    """One legal hold, released ones too, and with `documents` a page of the documents it
    covers."""

    org: str
    namespace: str
    # The hold, "H-7".
    hold_id: HoldId
    # List the documents the hold covers. Default false.
    documents: bool = False
    # Only documents whose deletion or erasure waits on a legal hold; implies documents.
    # Default false.
    waiting_only: bool = False
    # List the documents these targets of the hold cover and no other target of it
    # covers, what removing them lets go, in place of the hold's documents; implies
    # documents. At most 500.
    if_removed: list[HoldTargetInput] = Field(default_factory=list, max_length=500)
    # Documents per page, 1-500. Default 100.
    limit: int = Field(default=100, ge=1, le=500)
    # The previous page's next_cursor, sent with the same filters.
    cursor: str | None = None


class KnowledgeLegalHoldGetOutput(BaseModel):
    hold: Hold
    # With `documents`: a page of the documents it covers, by address.
    documents: list[HeldDocument] = Field(default_factory=list)
    # Pass as `cursor` for the next page; null on the last.
    next_cursor: str | None = None
