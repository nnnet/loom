"""Agent drafts: an agent's text write to a published document, held for a person under the
namespace's `document_review: agent_drafts`, who publishes or rejects it.

A draft is stored `open` with the revision it builds on (`base_revision`); its effective
state comes from the live head, so a draft a newer revision overtook reads `outdated`
everywhere before any write persists it. Each version stores its publish dry run: the
(mark, part) pairs publishing closes, the marks it leaves open and the commit each code
namespace was anchored at, so the publish addresses what the draft addressed and nothing
else. Pure: `server.knowledge.app.drafts` reads and writes the rows.

A person reviews what the dry run stored: the open marks publishing clears whole
(`clears`), and apart the ones the draft does not address, opened or given a part after it
was written (`after_draft`). Every list of a document's open drafts (`OpenDraft`) names the
marks each clears.

A draft stores the `derived_from` and `replaces` its write sent, which its publish
resolves again. An agent's new document whose `replaces` (or frontmatter) names a live
document is a draft at the new address with base revision 0, which stores what its
frontmatter replaces too (`stored_replaces`), so that it reads as one.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, NamedTuple
from urllib.parse import urlencode

from server.knowledge.domain.marks import Mark, open_parts, section_address
from server.knowledge.domain.sections import SectionLookup

DRAFT_KEEP_DAYS = 30  # not a setting: decided drafts are kept, listed and purged by it
AUTHOR_DRAFTS_MAX = 20  # not a setting: waiting drafts per author per namespace
NAMESPACE_DRAFTS_MAX = 100  # not a setting: waiting drafts per namespace
NOTE_CHARS_MAX = 500  # not a setting: the wire bound of a change note and a decision note
DRAFTS_LISTED_MAX = 200  # not a setting: one answer's `drafts`

DraftState = Literal["open", "outdated", "published", "rejected"]
LimitRefusal = Literal["", "author_drafts_max", "namespace_drafts_max"]


@dataclass(frozen=True)
class DraftRow:
    """One `loom.document_drafts` row, decoded; `content` is '' when it was not read."""

    org: str
    namespace: str
    source_uri: str
    draft_id: str
    agent: str
    user_id: str
    session_id: str
    actor: str
    token_creator: str
    title: str
    description: str
    content: str
    tags: tuple[str, ...]
    metadata: str
    source_class: str
    content_sha256: str
    change_note: str
    base_revision: int
    replaces: tuple[str, ...]
    derived_from: str
    state: DraftState
    state_note: str
    decided_by: str
    decided_channel: str
    decided_at: datetime | None
    published_revision: int
    clears: tuple[tuple[str, str], ...]  # (mark_id, part key) the dry run closes
    keeps_open: tuple[str, ...]  # mark ids the dry run leaves open
    anchor_commits: tuple[tuple[str, str], ...]  # (code_namespace, commit) it anchored at
    created_at: datetime
    updated_at: datetime
    version: int
    bytes: int  # the size of `content` in bytes, read without the text


@dataclass(frozen=True)
class OpenRow:
    """An effective-open draft as the listers read it, without its text: its author, its
    base and change note, its size and the live revision's, and its stored dry run."""

    namespace: str
    source_uri: str
    draft_id: str
    actor: str
    session_id: str
    base_revision: int
    change_note: str
    created_at: datetime
    bytes: int
    live_bytes: int  # the live revision's text in bytes; 0 when none is live
    clears: tuple[tuple[str, str], ...]  # (mark_id, part key) the dry run closes
    keeps_open: tuple[str, ...]


class OpenCounts(NamedTuple):
    """A namespace's effective-open drafts: how many, how many one author wrote, and when
    the oldest was written."""

    total: int
    mine: int
    oldest: datetime


@dataclass(frozen=True)
class OpenDraft:
    """An open draft of a document as a list row, a stale row, a worklist entry and the
    stewardship list name it: who wrote it, how long it has waited, what it builds on and
    changes, and the open marks publishing it clears, each as (mark_id, section address),
    the address a read of the document's marks names the section by."""

    namespace: str
    source_uri: str
    draft_id: str
    author: str
    session_id: str
    age_s: int
    base_revision: int
    change_note: str
    bytes_delta: int  # the draft's bytes minus the live revision's
    clears: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class Live:
    """The document head as drafts compare it."""

    exists: bool
    revision: int


def effective_state(row: DraftRow, live: Live) -> DraftState:
    """`row.state`, unless it is stored `open` and its base no longer holds: a draft of a
    numbered revision while that revision is live; a draft of a document no write numbered
    while that document is live at revision 0; a draft at a new address that replaces
    others (`replaces`) while nothing is live there. Anything else reads `outdated`."""
    if row.state != "open":
        return row.state
    if row.base_revision > 0:
        holds = live.exists and live.revision == row.base_revision
    elif row.replaces:
        holds = not live.exists
    else:
        holds = live.exists and live.revision == 0
    return "open" if holds else "outdated"


def outdated_note(live: Live) -> str:
    """What an outdated draft's note says overtook it."""
    return f"revision {live.revision} was published" if live.exists else "the document was deleted"


def open_of(rows: Sequence[DraftRow], *, actor: str, live: Live) -> list[DraftRow]:
    """The author's effective-open drafts of the document, from every session, the newest
    first: knowledge.get serves the first as the author's draft."""
    mine = [r for r in rows if r.actor == actor and effective_state(r, live) == "open"]
    return sorted(mine, key=lambda r: (r.updated_at, r.version), reverse=True)


def builds_on(
    mine: Sequence[DraftRow], *, session_id: str, expected: str | None
) -> DraftRow | None:
    """Which of the author's effective-open drafts `mine` (`open_of`) a write replaces: the
    one its `expected_draft_sha256` names, from any session, since the author reads its
    newest one whatever the session; else the one of the write's session."""
    named = next((r for r in mine if r.content_sha256 == expected), None)
    return named or next((r for r in mine if r.session_id == session_id), None)


def stale_open(rows: Sequence[DraftRow], live: Live) -> list[DraftRow]:
    """The drafts stored `open` whose effective state is `outdated`, to persist so."""
    return [r for r in rows if r.state == "open" and effective_state(r, live) == "outdated"]


def last_decision(
    rows: Sequence[DraftRow], *, actor: str, live: Live, now: datetime
) -> DraftRow | None:
    """The author's newest draft of the document that is no longer open, decided (or
    outdated) within DRAFT_KEEP_DAYS; None when there is none."""
    since = now - timedelta(days=DRAFT_KEEP_DAYS)
    ended = [
        r
        for r in rows
        if r.actor == actor
        and effective_state(r, live) != "open"
        and (r.decided_at or r.updated_at) >= since
    ]
    return max(ended, key=lambda r: (r.decided_at or r.updated_at, r.version), default=None)


def same_proposal(
    row: DraftRow,
    *,
    content_sha256: str,
    title: str,
    description: str,
    tags: Sequence[str],
    metadata: str,
    change_note: str,
    replaces: Sequence[str],
    derived_from: str,
) -> bool:
    """Whether a write proposes exactly what the draft holds (a retry stores nothing)."""
    return (
        row.content_sha256 == content_sha256
        and row.title == title
        and row.description == description
        and list(row.tags) == list(tags)
        and row.metadata == metadata
        and row.change_note == change_note
        and list(row.replaces) == list(replaces)
        and row.derived_from == derived_from
    )


def carries_links(row: DraftRow) -> bool:
    """Whether `row` stores links its publish applies."""
    return bool(row.replaces or row.derived_from)


def creates(row: DraftRow) -> bool:
    """Whether publishing `row` creates its document: a draft at a new address, with base
    revision 0 and the documents it replaces."""
    return row.base_revision == 0 and bool(row.replaces)


def wrote_revision(row: DraftRow) -> bool:
    """Whether the publish of `row` wrote its `published_revision`: a publish that applied
    the links of a draft of the live text alone records the revision it linked, its base."""
    return row.published_revision > row.base_revision


def holds_replaces(sent: Sequence[str] | None, live: Live, *, declares: bool) -> bool:
    """Whether a draft over `live` can hold the `replaces` a write sent: `[]` only where
    it ends no link the document's field declares (`declares`), since a stored list cannot
    tell it from none sent, which keeps them; and no entry over a document no write
    numbered, which would read as a new address's (`effective_state`)."""
    if sent is None:
        return True
    if not sent:
        return not declares
    return not (live.exists and live.revision == 0)


def stored_replaces(
    sent: Sequence[str] | None, declared: Sequence[str], live: Live
) -> tuple[str, ...]:
    """What a draft over `live` stores as its `replaces`: the entries the write sent and,
    at a new address, those its text's frontmatter `declared` that it did not send, so
    that a new document replacing others only in its text reads as one."""
    entries = list(sent or ())
    if not live.exists:
        entries += [d for d in declared if d not in entries]
    return tuple(entries)


def publish_replaces(row: DraftRow, declared: Collection[str]) -> list[str] | None:
    """The `replaces` the publish of `row` sends: the stored entries, but at a new address
    those its text's frontmatter `declared` (its parse links them); None for none, which
    keeps the links the field declared."""
    new_address = creates(row)
    return [r for r in row.replaces if not (new_address and r in declared)] or None


def lands_at(row: DraftRow, revision: int) -> bool:
    """Whether the publish of `row` stores `revision`: the one after its base, or any at a
    new address, which a deleted document there numbered past 1."""
    return revision == row.base_revision + 1 or creates(row)


def limit_refusal(mine: int, total: int) -> LimitRefusal:
    """Which limit a new draft would pass, given the author's and the namespace's waiting
    drafts; '' for none."""
    if mine >= AUTHOR_DRAFTS_MAX:
        return "author_drafts_max"
    if total >= NAMESPACE_DRAFTS_MAX:
        return "namespace_drafts_max"
    return ""


def limit_count(code: LimitRefusal) -> int:
    """The limit a refusal names."""
    return AUTHOR_DRAFTS_MAX if code == "author_drafts_max" else NAMESPACE_DRAFTS_MAX


def publish_guard(row: DraftRow) -> int | None:
    """The `expected_revision` the publish of `row` writes under: its base revision; None
    for a draft of a document no write numbered, which the claimed base check alone
    guards; 0 (create only) for a new address that replaces others, as `effective_state`
    reads it."""
    if row.base_revision > 0:
        return row.base_revision
    return 0 if row.replaces else None


def publish_inputs(row: DraftRow) -> tuple[dict[str, str], frozenset[tuple[str, str]]]:
    """What the publish of `row` anchors at and closes: the commit each code namespace was
    anchored at by the dry run, and the (mark, part) pairs it closed."""
    return dict(row.anchor_commits), frozenset(row.clears)


def _closes_whole(mark: Mark, closed: set[tuple[str, str]]) -> bool:
    parts = {(mark.mark_id, p["key"]) for p in open_parts(mark)}
    return mark.open and bool(parts) and parts <= closed


def clears_of(closes: Sequence[tuple[str, str]], marks: Sequence[Mark]) -> list[Mark]:
    """The open marks of `marks` a publish that closes the (mark_id, part key) pairs
    `closes` closes: those every open part of which is in it. A mark that gained a part
    after the dry run is not one: publishing leaves that part open."""
    closed = set(closes)
    return [m for m in marks if _closes_whole(m, closed)]


def clears(row: DraftRow, marks: Sequence[Mark]) -> list[Mark]:
    """The open marks publishing `row` clears (`clears_of` its stored dry run)."""
    return clears_of(row.clears, marks)


def after_draft(row: DraftRow, marks: Sequence[Mark]) -> list[Mark]:
    """The open marks `row` does not address: neither cleared whole by its dry run nor
    left open by it, so opened (or given a part) after the draft was written."""
    addressed = {m.mark_id for m in clears(row, marks)} | set(row.keeps_open)
    return [m for m in marks if m.open and m.mark_id not in addressed]


def open_draft(
    row: OpenRow, marks: Sequence[Mark], lookup: SectionLookup | None, *, now: datetime
) -> OpenDraft:
    """`row` as the listers serve it at `now`, against its document's open `marks`, whose
    sections `lookup` (the document's sections; None for no parse record) names."""
    return OpenDraft(
        namespace=row.namespace,
        source_uri=row.source_uri,
        draft_id=row.draft_id,
        author=row.actor,
        session_id=row.session_id,
        age_s=max(0, int((now - row.created_at).total_seconds())),
        base_revision=row.base_revision,
        change_note=row.change_note,
        bytes_delta=row.bytes - row.live_bytes,
        clears=tuple(
            (m.mark_id, section_address(m.section_key, m.section_path, lookup))
            for m in clears_of(row.clears, marks)
        ),
    )


def review_path(namespace: str, source_uri: str, draft_id: str, *, collection: bool) -> str:
    """Where a person reviews the draft in the Library."""
    scope = "collection" if collection else "namespace"
    return "/library?" + urlencode({scope: namespace, "doc": source_uri, "draft": draft_id})
