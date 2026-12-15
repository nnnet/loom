"""Erasure plane wire models: subject-scoped delete and export.

Ops:
  - `erasure.request`  — run a delete saga over one scope
  - `erasure.status`   — a saga's progress and step results
  - `erasure.export`   — the subject's data as JSON (data portability)
  - `erasure.list`     — recent sagas the caller may see

Scopes (`ScopeType`): `user_id` (one user across the org's namespaces),
`namespace` (one namespace), `namespace_list` (several, one saga) and `session` (one
session's raw turns in one namespace).
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import (
    BaseModel,
    Field,
    SerializerFunctionWrapHandler,
    model_serializer,
    model_validator,
)

from server.core.hashing import valid_unicode
from server.core.naming import RESERVED_REFUSED, is_reserved_name
from server.erasure.domain.scopes import parse_namespace_list, parse_session_scope
from server.knowledge.api.models_legal_holds import omit_none
from server.operations.base import MCP_HIDDEN

ScopeType = Literal["user_id", "namespace", "namespace_list", "session"]
# An export reads a user or namespaces, never one session.
ExportScopeType = Literal["user_id", "namespace", "namespace_list"]
ErasureStatus = Literal["in_progress", "completed", "failed"]


# ============================================================
# erasure.request
# ============================================================


# The most namespaces one `namespace_list` erasure names.
# not a setting: the wire reference states it; code.repo.remove_all's request schema too
NAMESPACE_LIST_MAX = 500


class ErasureRequestInput(BaseModel):
    org: str
    # What `scope_value` names: `user_id` (one user across the org's namespaces, org admin only),
    # `namespace` (one namespace, admin on it), `namespace_list` (several, org admin only) or
    # `session` (one session's raw turns and its queued extraction, admin on its namespace).
    scope_type: ScopeType
    # The user id, namespace, (for `namespace_list`) a JSON array of 1–500 names or
    # {"namespaces": [...], "external": bool}, or (for `session`) {"namespace": ...,
    # "session_id": ...}, whose session id is never "-"; only a platform admin with auth on
    # may name a mirror or a code store (`acl-` or `crs-` and 24 hex digits), and no session
    # scope does. A list is one saga, one mutation per table.
    scope_value: str
    requester: str = Field(..., description="email or service account that requested the erasure")
    # `normal` or `urgent`; recorded on the saga's ledger row, the saga runs the same either way.
    urgency: Literal["normal", "urgent"] = "normal"
    # Removed, as every erasure deletes its scope's rows and none tombstones them: accepted,
    # unused and named in `ignored_args`, as is a `purge` key of a namespace list's object.
    purge: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # External backends (Langfuse traces by tag, ClickStack OTel rows, …) run
    # for every namespace of the scope and fail the saga closed. A
    # `namespace_list` erasure of throwaway namespaces may skip them; a
    # `user_id` or single `namespace` erasure never can (right to be
    # forgotten spans the backends). Kept in the ledger's scope_value, so a
    # resumed saga honours it.
    external: bool = True

    @model_validator(mode="after")
    def _list_scope_is_a_json_array(self) -> ErasureRequestInput:
        _check_encodable_scope(self.scope_value)
        _check_user_scope(self.scope_type, self.scope_value)
        if self.scope_type == "namespace_list":
            try:
                names = parse_namespace_list(self.scope_value)
            except ValueError as e:
                raise ValueError(f"namespace_list scope_value: {e}") from None
            if not names:
                raise ValueError("namespace_list scope_value names no namespace")
            if len(names) > NAMESPACE_LIST_MAX:
                raise ValueError(
                    f"namespace_list scope_value names more than {NAMESPACE_LIST_MAX} namespaces"
                )
        elif not self.external:
            raise ValueError("external=false is only allowed for scope_type namespace_list")
        return self

    @model_validator(mode="after")
    def _session_scope_is_valid(self) -> ErasureRequestInput:
        # `external` is not read: a session saga runs no backend, so it keeps the default,
        # which every path that rebuilds the input from a ledger row also takes.
        if self.scope_type == "session":
            scope = parse_session_scope(self.scope_value)  # its ValueError names the field
            if is_reserved_name(scope.namespace):
                raise ValueError(f"session scope_value: {RESERVED_REFUSED}")
        return self


# The user ids no person has: a row written by no end user carries `-` (or, from
# older writers, ''), so a scope of one of them would reach every such row.
_NO_USER = frozenset({"", "-", "*"})


def _check_user_scope(scope_type: str, scope_value: str) -> None:
    if scope_type == "user_id" and scope_value.strip() in _NO_USER:
        raise ValueError(f"user_id scope_value {scope_value!r} names no user")


def _check_encodable_scope(scope_value: str) -> None:
    # No stored row holds a lone surrogate and no statement can bind one, so a saga of
    # such a scope could not finish. A name spelled as an escape inside a scope's own
    # JSON passes here, as a stored saga's scope must: `erasure.request` refuses it.
    if not valid_unicode(scope_value):
        raise ValueError(
            "scope_value holds a lone surrogate, which no user id, namespace or session id can"
        )


class _ErasureStepResult(BaseModel):
    step: str
    rows_affected: int
    notes: str = ""


class ErasureRequestOutput(BaseModel):
    # Id of the saga; pass it to `erasure.status`.
    erasure_id: str
    # `completed`, `failed` when a step or the residue check failed (the recovery worker
    # retries a failed saga), or `in_progress` when another run of the saga is still at work
    # or the call stopped it a minute before its write deadline, for the recovery worker to
    # resume once its row is stale.
    status: ErasureStatus
    # Per-step row counts; empty for a withheld mirror receipt, disclosing no failed stage.
    # A step done by an earlier attempt reads `rows_affected` 0 and a `skipped` note.
    steps: list[_ErasureStepResult]
    # When the saga was registered (UTC).
    requested_at: datetime
    # When the saga reached its terminal state (UTC); `None` while it runs.
    completed_at: datetime | None = None
    # Rows left in scope; zero for a withheld mirror receipt, so zero alone does not prove absence.
    residue_count: int = 0
    # Nonzero counts by substrate; `{}` for a withheld mirror receipt does not prove absence.
    # Postgres tables use `pg:<table>`, bucket objects `objects.document_originals`, and a
    # `loom authority migrate` pre-copy's tables `copy:<table>` while it exists.
    residue: dict[str, int] = Field(default_factory=dict)
    # Census completion time (UTC), or `None` when incomplete, never run or withheld;
    # only status/list to a flat platform admin expose marked evidence.
    verified_at: datetime | None = None
    # Complete census counts including zeros, or `None` when unavailable or withheld.
    census: dict[str, int] | None = None
    # Always true: every erasure deletes its scope's rows and never tombstones them.
    purge: bool = True
    # Failure reason, or `""` on success; withheld mirror receipts use `ERASURE_FAILED`
    # for every cause. Ordinary reasons name the step and exception kind or Loom error.
    failure_reason: str = ""
    # Names of the steps finished so far, sorted; empty for a withheld mirror receipt.
    steps_completed: list[str] = Field(default_factory=list)
    # Request fields the server did not apply: the removed `purge`.
    ignored_args: list[str] = Field(default_factory=list)


# ============================================================
# erasure.status
# ============================================================


class ErasureStatusInput(BaseModel):
    # Id returned by `erasure.request`.
    erasure_id: str


class SourceWithoutReader(BaseModel):
    # The collection that holds the source.
    namespace: str
    # The source's name in that collection, as `knowledge.source.remove` takes it.
    name: str
    # The source's kind, as `knowledge.source.list` answers it (`mcp` for a worker source).
    kind: str


# The legal-hold fields of an erasure, answered only to the admins of the namespaces
# holding its skipped documents and dropped when None.
ERASURE_HOLD_FIELDS = ("held_skipped", "waiting_on_holds", "holds_partial")


class WaitingOnHold(BaseModel):
    # The hold that keeps the documents, as "H-7"; null when no active hold keeps them any
    # more: their hold was released, and the release leg erases them on its next pass.
    hold_id: str | None
    # The namespace of the hold and its documents.
    namespace: str
    # Documents of the erasure the hold keeps, not erased yet.
    documents: int
    # Turns of a speaker erasure the hold keeps.
    turns: int = 0


class ErasureStatusOutput(BaseModel):
    # False for an unknown id and for a saga the caller may not read (the two look alike).
    found: bool
    # The saga id asked about.
    erasure_id: str
    org: str | None = None
    # The saga's scope kind (`user_id`, `namespace`, `namespace_list` or `session`); `None`
    # when not found.
    scope_type: str | None = None
    # The saga's scope (user id, namespace, the JSON list, or the session's JSON object); a
    # list leaves out any mirror's or code store's name but for a platform admin.
    scope_value: str | None = None
    # Who asked for the erasure, as given in the request.
    requester: str | None = None
    # `in_progress`, `completed` or `failed`; `None` when not found.
    status: ErasureStatus | None = None
    # How many steps have finished; 99 once completed, zero for a withheld mirror receipt.
    current_step: int | None = None
    # When the saga was registered (UTC).
    requested_at: datetime | None = None
    # When the saga reached its terminal state (UTC); `None` while in progress.
    completed_at: datetime | None = None
    # Failure reason, or `None` without a failure; withheld mirror receipts use
    # `ERASURE_FAILED` for every cause. Ordinary reasons name the step, error or recovery limit.
    failure_reason: str | None = None
    # Rows left in scope; zero for a withheld mirror receipt, so zero alone does not prove absence.
    residue_count: int = 0
    # Nonzero counts by substrate; `{}` for a withheld mirror receipt does not prove absence.
    # Postgres tables use `pg:<table>`, bucket objects `objects.document_originals`, and a
    # `loom authority migrate` pre-copy's tables `copy:<table>` while it exists.
    residue: dict[str, int] = Field(default_factory=dict)
    # Census completion time (UTC), or `None` when incomplete, never run or withheld;
    # a flat platform admin retains marked evidence.
    verified_at: datetime | None = None
    # Complete census counts including zeros, or `None` when unavailable or withheld.
    census: dict[str, int] | None = None
    # Whether the saga deleted its scope's rows: true for every saga this build runs; false
    # for one an older build may have tombstoned (`loom erasure-re-verify --purge`).
    purge: bool = False
    # For a `user_id` erasure, the org's active sources (at most 100) in collections no person,
    # group, agent or everyone grant reads now; `[]` for none or another scope, `None` when it
    # could not be read. The org's state at the call and no part of the receipt: a service
    # account's grant is no reader, and the sources keep syncing.
    sources_without_reader: list[SourceWithoutReader] | None = Field(default_factory=list)
    # True when the list is not whole: the org's collections hold more than the 1000 sources
    # examined, or more than 100 of those have no reader.
    sources_without_reader_truncated: bool = False
    # Documents the erasure skipped because a legal hold covered them; namespace admins of
    # their namespaces and org admins, less the restricted namespaces and collections an
    # org admin may not read.
    held_skipped: int | None = None
    # Those not erased yet, by the hold that keeps them; the same readers.
    waiting_on_holds: list[WaitingOnHold] | None = None
    # True when the erasure's scope reaches namespaces whose legal holds you may not read,
    # so the two fields above may leave some out; the same readers.
    holds_partial: bool | None = None

    @model_serializer(mode="wrap")
    def _omit_hold_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return omit_none(handler(self), ERASURE_HOLD_FIELDS)


# ============================================================
# erasure.export — the rows about a user or namespace, as one dump
# ============================================================


class ErasureExportInput(BaseModel):
    org: str
    # `user_id` exports one user's rows across the org (org admin only); `namespace` exports
    # one namespace (admin on it). `namespace_list` is read as a namespace name; there is no
    # session export.
    scope_type: ExportScopeType
    # The user id or namespace to export; never a mirror's or code store's name (`acl-` or
    # `crs-` and 24 hex digits).
    scope_value: str
    requester: str = Field(..., description="email or service account requesting the export")
    include_tombstoned: bool = Field(
        default=True,
        description="Include tombstoned memory and conversation rows. Default True: subject "
        "has the right to know what was held about them, even if pending deletion.",
    )
    # Per-section caps. If a section exceeds, `truncated[section]=True` is set.
    # 10k rows is enough for an internal admin tool; ops can re-query CH for the rest.
    section_limit: int = Field(default=10_000, ge=1, le=100_000)

    @model_validator(mode="after")
    def _names_a_user(self) -> ErasureExportInput:
        _check_encodable_scope(self.scope_value)
        _check_user_scope(self.scope_type, self.scope_value)
        return self


class ErasureExportSection(BaseModel):
    rows: list[dict[str, object]]
    count: int
    truncated: bool = False


class ErasureExportOutput(BaseModel):
    # When the export was read (UTC).
    exported_at: datetime
    org: str
    # Echo of the requested scope kind.
    scope_type: ExportScopeType
    # Echo of the requested user id or namespace.
    scope_value: str
    # Echo of who asked for the export.
    requester: str
    # Rows returned per section (`memory`, `knowledge`, `conversations`,
    # `conversation_threads`, `agent_events`, `audit_log`): at most `section_limit`, and
    # the section's `truncated` says more exist.
    counts: dict[str, int]
    # `loom.memory` rows in scope (under the Postgres authority, its heads); tombstoned rows
    # too when `include_tombstoned`.
    memory: ErasureExportSection
    # Knowledge chunk rows of the namespace, or every one the user wrote for a `user_id` scope.
    knowledge: ErasureExportSection
    # Turns and saved messages in scope with their `sensitivity`, up to
    # `erasure_export_conversation_max_bytes` of text plus the turn that crosses it.
    # `is_saved` marks a saved message, 'high' marks text that reads as high, and
    # tombstoned rows come too when `include_tombstoned`.
    conversations: ErasureExportSection
    # Threads in scope with their title, metadata and `sensitivity`, capped by
    # `section_limit` rows only (no byte budget).
    conversation_threads: ErasureExportSection
    # Per-request ledger rows in scope, newest first.
    agent_events: ErasureExportSection
    # Audit rows in scope; for `user_id`, rows whose subject mentions the user id.
    audit_log: ErasureExportSection


class ErasureListInput(BaseModel):
    org: str
    # Sagas per page, newest first; 1 to 500.
    limit: int = Field(default=50, ge=1, le=500)
    status: ErasureStatus | None = None  # filter to one status if needed
    # Resume after the previous page with the same status; unset for the first page.
    cursor: str | None = None


class ErasureListRow(BaseModel):
    erasure_id: str
    scope_type: str
    # As `erasure.status` answers it: a list leaves out any mirror's or code store's name
    # but for a platform admin.
    scope_value: str
    requester: str
    status: ErasureStatus
    requested_at: datetime
    completed_at: datetime | None = None
    # Why a failed saga failed, `""` otherwise; the shapes `erasure.status` names.
    failure_reason: str = ""
    # Zero for a withheld mirror receipt, regardless of the failed stage.
    steps_completed_count: int = 0
    # Rows tombstoned here but later memory.restore'd; non-zero means
    # "completed" is partially un-true, so the UI surfaces it alongside status.
    reversals_count: int = 0
    # Census residue on the terminal row; zero with `verified_at` None when the
    # mirror receipt is withheld from a reader below flat platform admin.
    residue_count: int = 0
    verified_at: datetime | None = None
    # Documents the erasure skipped because a legal hold covered them; namespace admins of
    # their namespaces and org admins, less the restricted namespaces and collections an
    # org admin may not read.
    held_skipped: int | None = None
    # Those not erased yet, by the hold that keeps them; the same readers.
    waiting_on_holds: list[WaitingOnHold] | None = None
    # True when the erasure's scope reaches namespaces whose legal holds you may not read,
    # so the two fields above may leave some out; the same readers.
    holds_partial: bool | None = None

    @model_serializer(mode="wrap")
    def _omit_hold_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return omit_none(handler(self), ERASURE_HOLD_FIELDS)


class ErasureListOutput(BaseModel):
    # Recent sagas, newest first: org-wide for an org admin, otherwise only `namespace`
    # sagas on namespaces the caller belongs to and the caller's own `session` sagas there.
    # A `session` saga shows for 6 days.
    rows: list[ErasureListRow]
    # Pass as `cursor` for the next page; None when this page is the last.
    next_cursor: str | None = None
    # True when more sagas follow this page (`next_cursor` is set).
    truncated: bool = False
