"""The anchors of a document as writes and reads answer them: the code its sections
describe, what is wrong with the anchors it could not track, and the marks on the
sections whose code changed."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from server.core.naming import NAMESPACE_MAX_LEN
from server.knowledge.domain.anchor_grammar import AnchorKind, AutoOffBy, Channel, WarningCode
from server.knowledge.domain.drafts import DraftedFrom
from server.knowledge.domain.marks import CloseHow, PartState

AnchorState = Literal["fresh", "moved", "changed", "missing", "pending", "unresolved"]
CoverageOnly = Literal["", "glob", "file_no_names", "auto_off"]
# how a close reads on the wire: a stored close, or `interrupted` (history only, never stored)
ServedCloseHow = CloseHow | Literal["interrupted"]
ClientChannelIn = Literal["dashboard", "cli", "cli_unattended", "http"]


class AnchorWarningOut(BaseModel):
    """What is wrong with one anchor or with the document's anchors; the document is
    stored either way."""

    code: WarningCode
    # The anchor as written; '' for a document-wide warning.
    declared: str = ""
    # Where it was declared: `frontmatter`, `inline` or `automatic`; '' document-wide.
    channel: Channel | Literal[""] = ""
    # The section's address; '' for the document level.
    section: str = ""
    # A machine detail: the bad rule, the limit, the reference that named no repository.
    detail: str = ""
    # What is wrong, in one sentence.
    text: str = ""


class AnchorOut(BaseModel):
    """One anchor of a document: what a section declares it describes, and how the code
    it names stands."""

    anchor_key: str
    # The section's address; '' for the document level.
    section: str
    section_key: str
    channel: Channel
    kind: AnchorKind
    # The anchor as written.
    declared: str
    state: AnchorState
    # Why an `unresolved` anchor did not resolve: `repository_unknown`, `ambiguous`,
    # `not_found`, `not_indexed` or `no_repository_scope`; '' otherwise.
    reason: str = ""
    # True when the anchor follows code changes: a symbol, or a file whose section cites
    # names it defines.
    tracks: bool
    # Why the anchor only says which code the section covers: `glob`, a file anchor
    # whose section cites none of its names (`file_no_names`), or a file anchor where
    # automatic anchors are off (`auto_off`); '' for one that tracks.
    coverage_only: CoverageOnly = ""
    # The code details below go only to a caller who reads the repository; for any
    # other caller they are empty and `code_details` is False.
    code_details: bool = False
    repo_id: str = ""
    path: str = ""
    name: str = ""
    start_line: int = 0
    end_line: int = 0
    # The commit the anchor was taken at, and the one it was last checked at.
    anchored_commit: str = ""
    checked_commit: str = ""


class AutomaticOut(BaseModel):
    """Whether the names a document writes as code become anchors, and what turned them
    off."""

    allowed: bool
    # The first switch that turned them off: `repository`, `excluded_path`, `namespace`,
    # `document` or `frontmatter`; '' when allowed, when the document names no
    # repository, or when only a marker above its first heading turns them off ('' in
    # `off_sections`).
    off_by: AutoOffBy | Literal[""] = ""
    # The repository's exclusion glob that matched, when `off_by` is `excluded_path`.
    excluded_by: str = ""
    # The addresses of the sections a `<!-- loom:auto-anchors off -->` marker turns off
    # ('' for the whole document, when the marker sits above the first heading).
    off_sections: list[str] = []


class ProtectedPrefixOut(BaseModel):
    """An address prefix under which only a person may change a document.

    It covers created and existing documents alike; '' covers every document of the
    namespace."""

    prefix: str
    set_by: str
    set_at: datetime  # UTC


class DocumentRulesOut(BaseModel):
    """A namespace's rules for its documents' anchors and review."""

    namespace: str
    # The id of the repository this namespace's documents describe when nothing in a
    # document names one; '' for none.
    document_repo: str = ""
    # That repository's owner/name, for a caller who reads it; '' otherwise.
    document_repo_name: str = ""
    # The repository as the administrator wrote it (a URL as host/owner/name), for every
    # member.
    document_repo_ref: str = ""
    # Whether the names repository-scope documents here write as code become anchors.
    document_auto_anchors: bool = True
    # Who last switched `document_auto_anchors`, and when (UTC).
    auto_anchors_set_by: str = ""
    auto_anchors_set_at: datetime | None = None
    # The prefixes under which an agent's document act is refused (FR-48).
    protected_prefixes: list[ProtectedPrefixOut] = []
    # Whether agents' text writes to the published documents here are held as drafts for
    # a person: 'off' or 'agent_drafts'.
    document_review: Literal["off", "agent_drafts"] = "off"
    # Who last set `document_review`, and when (UTC).
    review_set_by: str = ""
    review_set_at: datetime | None = None
    # Who last changed the rules, and when (UTC).
    updated_by: str = ""
    updated_at: datetime | None = None


class DraftOut(BaseModel):
    """A draft of a document: an agent's edit held for a person under Agent drafts, or a
    document Loom drafted from code, held for a person whoever asked."""

    draft_id: str
    namespace: str
    source_uri: str
    title: str
    # Who wrote the draft: `process:...` an agent, `human:...` a person.
    author: str
    author_kind: Literal["person", "agent"]
    session_id: str
    # The revision the draft builds on; 0 for a document no write numbered, or for a new
    # document (`creates`).
    base_revision: int
    # Send as approved_sha256 to publish it, or as expected_draft_sha256 to build on it.
    content_sha256: str
    change_note: str = ""
    # open: waiting for review; outdated: a newer revision was published (or the document
    # deleted) after it was made; published; rejected.
    state: Literal["open", "outdated", "published", "rejected"]
    # The decision note, or what outdated the draft ("revision 7 was published").
    note: str = ""
    decided_by: str = ""
    decided_channel: str = ""
    decided_at: datetime | None = None
    # The revision publishing the draft made; 0 until then. A draft of the live text that
    # carries links writes none: its publish records the revision it linked, its
    # base_revision.
    published_revision: int = 0
    # The documents the draft's write named to replace, as written; at a new address
    # (`base_revision` 0) also those its text's frontmatter replaces. Served as its author
    # sent them, as its text is: an entry says nothing of a document at that address.
    replaces: list[str] = Field(default_factory=list)
    # The size of the draft's text in bytes.
    bytes: int = 0
    created_at: datetime
    updated_at: datetime
    # The draft's text: only with knowledge.get `draft_id`, or `draft: "mine"`.
    content: str | None = None
    # What publishing it does, for a person reviewing it: only with knowledge.get
    # `draft_id`, to writers of the namespace.
    review: DraftReviewOut | None = None
    # True when publishing the draft creates its document: a draft at an address with no
    # live document, a new page that replaces others or the first version of a document
    # Loom drafted from code. Its review compares it with nothing ("Not published").
    creates: bool = False
    # "code" for a draft Loom's code drafter wrote (agent loom-code-docs) at the request of
    # `author`, which only a person publishes. "" for any other draft.
    drafted_from: DraftedFrom = ""


class LastDecisionOut(BaseModel):
    """What became of your last draft of this document in the last 30 days."""

    draft_id: str
    state: Literal["outdated", "published", "rejected"]
    # The decision note, or what outdated the draft.
    note: str = ""
    decided_by: str = ""
    decided_at: datetime | None = None
    published_revision: int = 0


class PlaceOut(BaseModel):
    """Where the code is (or was): the file's path from the repository root, the
    definition's qualified name ('' for a file anchor), and its first and last line (0
    when not known)."""

    path: str
    name: str = ""
    start_line: int = 0
    end_line: int = 0


class ReplacedByOut(BaseModel):
    """The document that replaces this one, as you may know of it."""

    # Whether you can read it; false leaves out its namespace, address and title, but an
    # entry of a draft review's `replaces` names the entry as its author sent it.
    readable: bool
    namespace: str = ""
    source_uri: str = ""
    title: str = ""


class CloseOut(BaseModel):
    """How a mark or one of its parts closed."""

    # When it closed, how (text_changed, anchor_changed, auto_anchors_off, confirmed,
    # replaced, section_removed, document_deleted, source_dropped, rebuilt, moved,
    # scope_changed: the document stopped naming the repository; interrupted: a write that
    # would have closed it was cut off and a later state of the section holds), who (an
    # actor), their kind (person, agent, worker; '' with interrupted, which names no one),
    # the channel they stated (dashboard, cli, cli_unattended, http, mcp, worker) and their
    # note.
    at: datetime
    how: ServedCloseHow
    by: str
    by_kind: Literal["person", "agent", "worker", ""]
    by_channel: str = ""
    note: str = ""
    # The revision that closed it (a text change or a rebuild); 0 otherwise.
    revision: int = 0
    # For a repository document's text change: the commit and its author; '' otherwise and
    # for a caller who cannot read the repository.
    commit: str = ""
    commit_author: str = ""
    # For `replaced`: the document whose replaces link closed it (its title '' once it is
    # deleted); null for another close, and once erasure removed the link.
    replaced_by: ReplacedByOut | None = None


class DerivedFromOut(BaseModel):
    """One document a page was built from, as you may know of it."""

    # Whether you can read this source; false leaves out its namespace, address, title and
    # revisions.
    readable: bool
    # live (holds the text used), revised (a newer revision changed it), deleted, gone (no
    # longer available), returned (back to the text used; the mark stays open).
    state: Literal["live", "revised", "deleted", "gone", "returned"]
    namespace: str = ""
    source_uri: str = ""
    title: str = ""
    # The revision the page was built from.
    revision: int = 0
    # The source's revision now (revised, returned), or its last revision (deleted); 0
    # otherwise.
    revision_now: int = 0


class DerivedIntoOut(BaseModel):
    """One live document built from this one that you can read."""

    namespace: str
    source_uri: str
    title: str
    # The revision of this document the dependant was built from.
    revision: int
    state: Literal["live", "revised", "deleted"]


class ReplacesOut(BaseModel):
    """One document this one replaces, as you may know of it."""

    # Whether you can read it; false leaves out its namespace, address and title.
    readable: bool
    # Where the link is declared: the `replaces` field of a write, or the frontmatter's
    # `replaces` or `supersedes` key.
    declared_by: Literal["field", "frontmatter"]
    namespace: str = ""
    source_uri: str = ""
    title: str = ""
    # Whether the replaced document is still live (false after a rename deleted it).
    live: bool = False


class LinkWarningOut(BaseModel):
    """A frontmatter `replaces` or `supersedes` entry that was stored but not linked."""

    # replaces_unknown (no document you can write; detail `unverified` when a sync or a
    # worker wrote it and the next save by a person or an agent links it), bad_syntax
    # (not a document address; detail says why) or limit_exceeded (detail: how many were
    # declared).
    code: Literal["replaces_unknown", "bad_syntax", "limit_exceeded"]
    # The frontmatter key that declared it.
    key: Literal["replaces", "supersedes"]
    # The entry as written; '' for limit_exceeded.
    declared: str
    detail: str = ""
    # The sentence to show.
    message: str


class DerivedFromIn(BaseModel):
    """One source document a page is built from."""

    # The source's namespace or collection; omitted = this write's namespace.
    namespace: str | None = Field(default=None, max_length=NAMESPACE_MAX_LEN)
    # The source document's address.
    source_uri: str = Field(min_length=1, max_length=2048)
    # The source revision this page was built from (knowledge.get `revision`, or synthesize
    # `cited_chunks[].revision`).
    revision: int = Field(ge=1)


class SeenSource(BaseModel):
    """The revision of a changed source you read before confirming a page built from it."""

    # The source's namespace; omitted = the page's namespace.
    namespace: str | None = Field(default=None, max_length=NAMESPACE_MAX_LEN)
    source_uri: str = Field(min_length=1, max_length=2048)
    # The source's revision you read: its live revision, or its last one when deleted.
    revision: int = Field(ge=0)
    # True when the source was deleted and `revision` is its last revision.
    deleted: bool = False


class SeenDecision(BaseModel):
    """The version of a changed decision you read before confirming a document that
    rests on it."""

    # The decision's namespace and key, as the part names them.
    namespace: str = Field(min_length=1, max_length=NAMESPACE_MAX_LEN)
    key: str = Field(pattern=r"^decision:[0-9a-f]{16}$")
    # The version you read: the part's version_now.
    version: int = Field(ge=0)


class PartOut(BaseModel):
    """One anchor of a code mark, or one source of a built-from mark. `key` is opaque: it
    matches a part across reads."""

    key: str
    kind: Literal["symbol", "file", "glob", "derived_from", "decision"]
    # How the anchor was declared and the declaration as the text writes it.
    channel: Literal["frontmatter", "inline", "automatic", ""] = ""
    declared: str = ""
    # For a frontmatter anchor, the key that declared it (paths, globs, applyTo,
    # fileMatchPattern, covers); '' otherwise.
    declared_in: str = ""
    state: PartState
    # The part's repository, and whether you can read the change behind this part.
    repo: str = ""
    change_readable: bool = True
    # For a changed anchor: signature (parameters, return type or declaration head) or body.
    change_kind: Literal["", "signature", "body"] = ""
    # The commit the anchor was anchored at, the first and latest commit that changed its
    # code, and that commit's author; '' for a caller who cannot read the repository.
    anchored_commit: str = ""
    first_commit: str = ""
    latest_commit: str = ""
    latest_author: str = ""
    # Where the code is now and where it was anchored; null for a caller who cannot read
    # the repository.
    place: PlaceOut | None = None
    was: PlaceOut | None = None
    opened_at: datetime
    # When the code went back to its anchored text while the mark stays open; null
    # otherwise.
    returned_at: datetime | None = None
    # How this anchor's part closed, while the mark itself may stay open; null when open.
    closed: CloseOut | None = None
    # A built-from part: the source as you may know of it; null for a code part.
    source: DerivedFromOut | None = None


class MarkOut(BaseModel):
    """One stale episode of one section for one cause."""

    mark_id: str
    cause: Literal["code", "source", "decision"]
    # The section's address (its heading, or the heading path joined with " > ", with [n]
    # for a repeated sibling); '' for the document level. `section_path` is the heading
    # path.
    section: str
    section_path: list[str] = Field(default_factory=list)
    # The worst state of its open parts; once closed, of the parts its last close closed.
    state: PartState
    # Whether it ranks hits on the section lower, and whether it sorts after the other
    # marks of a stale list (every open part moved, or a body change a repository labels).
    demotes: bool
    sorts_last: bool
    # The repositories of a code mark's open parts (of all its parts once closed; a
    # decision mark names none), and whether you can read the change behind every part.
    repos: list[str] = Field(default_factory=list)
    change_readable: bool
    # The commit that first marked it, the latest one and that commit's author; '' for a
    # caller who cannot read every repository of the mark.
    first_commit: str = ""
    latest_commit: str = ""
    latest_commit_author: str = ""
    # When it opened and when it last changed.
    since: datetime
    changed_at: datetime
    # The section's body hash on trunk when the mark opened (as knowledge.outline serves
    # it).
    section_sha256: str = ""
    parts: list[PartOut] = Field(default_factory=list)
    # What changed, where to fix the text and what to check, worded for you.
    note: str = ""
    # How a list counts it: possibly_stale (it ranks the section lower: a signature or
    # demoted body change, a missing or unresolved anchor), code_changed_body (a body
    # change the repository labels instead of demoting), code_moved (code moved, names to
    # update), back (the code is back to the text it was written against; not counted).
    trust: Literal["possibly_stale", "code_changed_body", "code_moved", "back"] = "possibly_stale"
    # When you cannot read the change behind it: who can check it, worded for people; ''
    # otherwise.
    cannot_check_note: str = ""
    # knowledge.get only: the first line of the section's heading in the text this answer
    # serves; 0 for the document level and on other reads.
    line: int = 0
    # How the mark closed; null while open. Only on a read that asks for history
    # (knowledge.inspect's stale_history), where a closed mark has no note and its trust
    # reads `back`.
    closed: CloseOut | None = None


class CheckStateOut(BaseModel):
    """One repository's check: whether Loom has checked its documents' anchors against
    its indexed code."""

    # The repository's id (10 hex); the reference as sent when it is unknown.
    repo: str
    # `checked` (marks follow the code up to `checked_commit`), `behind` (the check trails
    # the indexed code by more than 30 minutes), `failing` (the last checks failed),
    # `backfilling` (existing documents are still being anchored) or `not_checked`.
    state: Literal["checked", "behind", "failing", "backfilling", "not_checked"]
    # Why not checked: no_mirror, worker_off, not_indexed (configured, not indexed yet) or
    # unknown (unknown to this server, or you cannot read it); '' otherwise.
    reason: Literal["", "no_mirror", "worker_off", "not_indexed", "unknown"] = ""
    # The state's reason in words, for a client to print as is; '' when checked.
    reason_text: str = ""
    # The repository's owner/name and trunk code namespace, the commit checked up to, the
    # indexed head, how far behind in seconds, and the last error; '' or 0 for a caller who
    # cannot read the repository.
    name: str = ""
    code_namespace: str = ""
    checked_commit: str = ""
    indexed_head: str = ""
    lag_s: int = 0
    error: str = ""
    # The repository's own Markdown files are not documents (turn them on with loom docs
    # enable).
    documents_off: bool = False
    # The state in one line.
    note: str = ""


class ConfirmIn(BaseModel):
    """One section to confirm still holds after its code changed, one source of a page
    built from other documents after that source changed, or one decision a document
    rests on after that decision changed."""

    # The section to confirm: its heading text when unique, else the heading path joined
    # with " > " (" › " accepted), "[2]" for a second duplicate; "" for the document level
    # (always "" with seen_source, seen_decision or mark_id).
    section: str = Field(max_length=1024)
    # The mark's latest commit as you read it (full sha or 7+ hex characters); the confirm
    # is refused as a conflict when the code changed again since.
    seen_commit: str = Field(default="", max_length=40)
    # A built-from page: the changed source and the revision of it you read; the confirm is
    # refused as a conflict when the source changed again since.
    seen_source: SeenSource | None = None
    # A built-from page: the mark whose parts naming no source (a source no longer
    # available) to close; send it after the seen_source entries of the same mark. A
    # document resting on decisions: the mark whose readable parts to close.
    mark_id: str = Field(default="", max_length=36)
    # A document resting on decisions: a changed decision and its version you read; the
    # confirm is refused 409 decision_changed when it changed again since. An entry names
    # one of seen_commit, seen_source, seen_decision and mark_id (422 forms_combined
    # otherwise).
    seen_decision: SeenDecision | None = None


class MarkRef(BaseModel):
    """One mark a write settled or left open."""

    mark_id: str
    # The section's address; "" for the document level.
    section: str
    cause: Literal["code", "source", "decision"]
    # The anchors this write settled (marks_cleared) or that stay open (marks_open), as
    # declared.
    parts: list[str] = Field(default_factory=list)


class OpenDraftOut(BaseModel):
    """An open draft of a document, waiting for a person to publish or reject it."""

    draft_id: str
    # Who wrote the draft: `process:...` an agent, `human:...` a person.
    author: str
    author_kind: Literal["person", "agent"]
    # Seconds since the draft was written.
    age_s: int
    # The section addresses of the open marks publishing it clears, as the document's
    # marks name them (`section`; "" for the document level): leave those sections to the
    # draft.
    clears_marks: list[str] = Field(default_factory=list)
    change_note: str = ""
    # The revision the draft builds on.
    base_revision: int = 0
    # The draft's size in bytes minus the live revision's.
    bytes_delta: int = 0
    # "code" for a draft Loom's code drafter wrote at `author`'s request; "" otherwise.
    drafted_from: DraftedFrom = ""


class DraftReviewOut(BaseModel):
    """What publishing a draft does, as a person reviewing it reads it."""

    # The open marks publishing clears: every open anchor of each is one the draft's dry
    # run closes.
    clears_marks: list[MarkRef] = Field(default_factory=list)
    # The open marks the draft does not address, opened or given an anchor after it was
    # written: publishing leaves them open.
    after_draft_marks: list[MarkRef] = Field(default_factory=list)
    # The documents publishing newly marks replaced: those the draft's `replaces` and its
    # text's frontmatter name that the document does not replace already. An unreadable
    # one is an entry of `replaces` you cannot replace, named as the draft's `replaces`
    # names it, which refuses your publish (422 `replaces_unknown`).
    replaces: list[ReplacedByOut] = Field(default_factory=list)
    # The sources publishing records the text as built from (the draft's `derived_from`),
    # each at the revision it names, in the state its link would take now.
    derived_from: list[DerivedFromOut] = Field(default_factory=list)
    # The documents publishing stops marking replaced, which readers then find again
    # while they are live: those the document replaces now that neither the draft's
    # `replaces` nor its text's frontmatter names (a draft that sends no `replaces` keeps
    # the field's).
    ends_replaces: list[ReplacesOut] = Field(default_factory=list)
    # The sources publishing stops recording the text as built from: those the document
    # records now that the draft's `derived_from` leaves out.
    ends_derived_from: list[DerivedFromOut] = Field(default_factory=list)
    # The other open drafts of the document publishing this one outdates.
    outdates: list[OpenDraftOut] = Field(default_factory=list)
    # Whether publishing writes a revision: false for a draft of the live text whose
    # links alone publishing applies, keeping the live revision.
    writes_revision: bool = True
    # The source the document syncs from, whose next sync replaces a published edit; ""
    # when none.
    synced_from: str = ""
    # The live revision the draft would replace, and who published it when (UTC).
    live_revision: int = 0
    published_author: str = ""
    published_author_kind: Literal["person", "agent", "worker", ""] = ""
    published_at: datetime | None = None


class ConfirmResultOut(BaseModel):
    """What one confirm entry did, in the order sent."""

    index: int
    section: str
    mark_id: str = ""
    # cleared: the mark closed; conflict: the code changed again since seen_commit;
    # skipped: the mark would have closed, but another entry's conflict stopped the call,
    # so send it again with that one; not_open: the section has no open mark. On a
    # conflict nothing of the call was written.
    result: Literal["cleared", "conflict", "skipped", "not_open"]
    # On a conflict: the commit the mark now names; read that change, then confirm with it.
    latest_commit: str = ""
    # The mark's worst state.
    state: str = ""
    # On a built-from conflict: the source's revision now (its last one when deleted) and
    # whether it was deleted; read it, then confirm with them.
    revision_now: int = 0
    deleted: bool = False
