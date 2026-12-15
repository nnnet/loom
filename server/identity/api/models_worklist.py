"""Wire models for the namespace worklist: what waits for a person's decision in one
namespace, by kind. A live memory row is an item, with the retrieval reads its key was
served in; anything else that waits is an entry."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field, SerializerFunctionWrapHandler, model_serializer

from server.knowledge.api.models_anchors import OpenDraftOut
from server.memory.api.models_upstream import UpstreamChange
from server.memory.domain.worklist import STALE_SECTION


class NamespaceWorklistInput(BaseModel):
    """List what waits for a person's decision in one namespace, by kind.

    An item names one memory row and carries no memory value; an entry names one waiting
    thing that is not a memory row. A kind says why its rows wait, and which operation
    and role settle them."""

    org: str
    namespace: str
    # Served reads are counted over this many UTC days, today included.
    window_days: int = Field(default=30, ge=1, le=90)
    # At most this many items or entries of each listed kind.
    limit: int = Field(default=10, ge=1, le=100)
    # The kinds whose items or entries are listed, by name: every kind when omitted, none
    # for an empty list. Without `count_only`, every kind is counted either way. A name
    # the server does not know is skipped and returned in `unknown_kinds`.
    kinds: list[Annotated[str, Field(max_length=64)]] | None = Field(default=None, max_length=20)
    # With `kinds` set to `["upstream_changed"]` only, lists the entries of the rows resting
    # on this upstream key, each with the whole count of the key's notes.
    upstream_key: str | None = None
    # Count the kinds `kinds` names (every kind when omitted) and list none, as a badge
    # asks: the answer leaves out every other kind, and reads no item, entry or served
    # read (`served_total` 0). Default off.
    count_only: bool = False


class WorklistKind(BaseModel):
    kind: str
    # Everything of the kind that waits, listed or not.
    total: int
    # True when the kind holds more than `limit` lists.
    truncated: bool
    # Why a row of this kind waits.
    reason: str
    # The operation that settles a row of this kind, and the role it takes.
    settle_op: str
    settle_role: str
    # The lowest role that may list the kind: `viewer`, `writer` or `admin`.
    listing_role: str = "viewer"
    # True when the kind's read stopped at a scan cap: `total` is a floor.
    capped: bool = False
    # Under `upstream_changed`, the changed upstream keys with an open note, a floor when
    # `capped`; None under every other kind.
    groups_total: int | None = None


class WorklistItem(BaseModel):
    """One waiting row under one kind. A key with several live copies lists each copy."""

    kind: str
    memory_key: str
    memory_id: str
    version: int
    # The rest of the row's identity: with the key it addresses the row exactly.
    agent: str
    user_id: str
    session_id: str
    source_class: str
    sensitivity: str
    updated_at: datetime
    # Retrieval reads over the window that returned any live copy of the row's key in the
    # namespace; the copies of a key share the count.
    served_count: int
    # Distinct agents among those reads.
    served_agents: int
    # The newest of those reads; None when there is none.
    last_served_at: datetime | None
    # The row's own all-time totals, not its key's: the times an agent reported using
    # it, and the times one reported harm from it.
    used_count: int
    harm_count: int
    # Who verified the row, as `human:<subject>` or `process:<subject>`; '' when nobody
    # did, or the verification was revoked.
    verified_by: str = ""
    # When that verification was made; None when there is none.
    verified_at: datetime | None = None
    # Under the kind `evidence_changed`, what happened to the row's source document:
    # `source_changed`, its title or text differs from what the row cited or, for a
    # definition, it was written after the row, or `source_gone`, it was deleted. ''
    # under every other kind. The item names no document.
    state: str = ""
    # The steward named for the row's key: an account's subject or `group:<id>`. '' when
    # nobody is named, the stewardship was ended, or the row is a user's or a session's;
    # None when the stewards could not be read.
    steward: str | None = ""
    # The account that should act: the steward, or the namespace's fallback steward when
    # the steward cannot. '' when nobody can; None when the stewards could not be read.
    responsible: str | None = ""
    # What keeps the steward from acting: `unassigned`, `steward_revoked`,
    # `steward_no_grant` or `group_inactive`. '' when nothing does; None when the
    # stewards could not be read.
    steward_problem: str | None = ""
    # The distinct runs a read of the key was served to over the window, by the read
    # receipts. A read under no run, under a session's own run or by an inspecting client
    # is no run. Exact. The copies of a key share the five run numbers; each is None
    # unless `runs_evidence` is `recorded`.
    runs: int | None = None
    # The newest of those runs whose run rows were looked for: at most 50 a key.
    runs_examined: int | None = None
    # The examined runs stored in this namespace. A run stored in another namespace is
    # examined, not readable, and has no grade here.
    runs_readable: int | None = None
    # The readable runs by grade: exactly the keys `pass`, `fail` and `ungraded`, which
    # sum to `runs_readable`. A grade is its run's, read when the call is made.
    grades: dict[str, int] | None = None
    # True when `runs_examined` is less than `runs`: the grades cover the newest runs
    # only.
    runs_sampled: bool | None = None


class WorklistEntry(BaseModel):
    """One waiting thing that is not a memory row. It carries no count and no value or
    text of the thing it names."""

    kind: str
    # What waits: `memory`, `document`, `definition`, `skill`, `suite`, `report`,
    # `correction` or `task`.
    target_kind: str
    target_key: str
    # The target's agent; '-' when it has none.
    agent: str
    # The id the settling operation takes; '' when the target's key is the address.
    ref: str
    # The revision that waits, for a target with numbered revisions; None otherwise. It
    # is never a memory version.
    revision: int | None
    # The kind's own state word.
    state: str
    # The short name a list shows.
    label: str
    # Since when it waits, in UTC.
    waiting_since: datetime
    # The steward named for the target, when the target is a memory or a document: an
    # account's subject or `group:<id>`. '' when nobody is named, the stewardship was
    # ended, or the target is of another kind; None when the stewards could not be read,
    # or when a report's key has rows under different agents with different stewards.
    steward: str | None = ""
    # The account that should act: the steward, or the namespace's fallback steward when
    # the steward cannot. '' when nobody can; None when the stewards could not be read.
    responsible: str | None = ""
    # What keeps the steward from acting: `unassigned`, `steward_revoked`,
    # `steward_no_grant` or `group_inactive`. '' when nothing does; None when the
    # stewards could not be read.
    steward_problem: str | None = ""
    # Under `upstream_changed`, the rest of the row's writer identity: with `target_key`
    # and `agent` it addresses the row that rests on the change, whose id is `ref`. This
    # field and the three after it are absent under every other kind.
    user_id: str | None = None
    session_id: str | None = None
    # Under `upstream_changed`, the newest change on the edge the entry names: the
    # upstream row, the edge's relation, what changed, when and by whom, its successor,
    # and the versions then and now. An entry is one row and edge: key it by `ref`,
    # `upstream.key` and `upstream.relation`.
    upstream: UpstreamChange | None = None
    # Under `upstream_changed`, how many rows at the upstream key changed on this edge.
    upstream_changed_rows: int | None = None
    # Under `upstream_changed`, how many entries the upstream key's change raises for the
    # caller, listed or not, a floor when the kind is `capped`.
    upstream_dependents_flagged: int | None = None
    # On a `stale_section` entry, to a writer of the namespace: the document's open
    # drafts, each with the sections publishing it clears (leave those to the draft).
    # Null to another reader and when the drafts could not be read; absent under every
    # other kind.
    open_drafts: list[OpenDraftOut] | None = None

    @model_serializer(mode="wrap")
    def _omit_other_kinds_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # An entry pays no tokens for the fields of another kind.
        data: dict[str, Any] = handler(self)
        if self.upstream is None:
            for name in _UPSTREAM_FIELDS:
                data.pop(name, None)
        if self.kind != STALE_SECTION:
            data.pop("open_drafts", None)
        return data


_UPSTREAM_FIELDS = (
    "user_id",
    "session_id",
    "upstream",
    "upstream_changed_rows",
    "upstream_dependents_flagged",
)


class WorklistNotListed(BaseModel):
    """A kind that was not read for the caller. It has no total: nothing here says
    whether anything of the kind waits."""

    kind: str
    # `role`: the kind's `listing_role` is above the caller's role on the namespace.
    # `unavailable`: the kind's read failed.
    cause: str
    listing_role: str
    # The error code of the failed read; '' when the cause is `role`.
    code: str


class NamespaceWorklistOutput(BaseModel):
    org: str
    namespace: str
    # When the reads started.
    computed_at: datetime
    # The UTC days, today included, the served reads were counted over.
    window_days: int
    # One per kind read for the caller, in a fixed order, present with a total of 0
    # when nothing waits.
    kinds: list[WorklistKind]
    # The listed memory rows: kinds in the order of `kinds`; inside a kind the most
    # served key first, then the oldest write.
    items: list[WorklistItem]
    # The listed things that are not memory rows: kinds in the order of `kinds`. Under
    # `upstream_changed` the entries are spread across the upstream keys: the keys by
    # their newest change, newest first, then by key, one entry of each key, then a
    # second each, until the limit; one key's entries together, by the upstream version
    # their row stood behind, then by key.
    entries: list[WorklistEntry] = Field(default_factory=list)
    # The kinds that were not read for the caller, in the fixed order, each with its
    # cause.
    not_listed: list[WorklistNotListed] = Field(default_factory=list)
    # The names the call gave in `kinds` that the server does not know.
    unknown_kinds: list[str] = Field(default_factory=list)
    # False when the namespace recorded no served read in the window: every count is 0
    # and the order is by last write. True exactly when `served_total` is above 0.
    served_recorded: bool
    # What the served count holds and what it leaves out.
    served_covers: str
    # Every served read the namespace recorded in the window, of any key: what an item's
    # `served_count` is a share of. Absent from an answer of a server that sums none.
    served_total: int | None = None
    # Whether the items' run numbers could be read. `recorded`: the deployment records
    # read receipts and the read answered. `not_recorded`: it records none. `unavailable`:
    # the read failed. Unless it is `recorded`, every run number is None, never 0. Absent
    # from an answer of a server that reads no run number.
    runs_evidence: Literal["recorded", "not_recorded", "unavailable"] | None = None
    # What a grade on an item says and which runs were graded.
    graded_covers: str = ""
    # The namespace's fallback steward, who acts for a steward that cannot. '' when none
    # is named; None when the stewards could not be read.
    fallback_steward: str | None = ""
    # What keeps the fallback steward from acting, in the words of an item's
    # `steward_problem`. '' when nothing does; None when the stewards could not be read.
    fallback_problem: str | None = ""
