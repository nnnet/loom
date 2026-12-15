"""Lineage of mined decisions: the document each extractor decision was mined from, and
the rules that decide what happens to the decision when its document leaves every read
(docs/architecture/decision-lineage.md). Pure: no I/O."""

from __future__ import annotations

import hashlib
import json
import unicodedata
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, Protocol

from server.code.domain.run_links import PR_NUMBER_MAX
from server.knowledge.domain.discussion import discussion_kind
from server.knowledge.domain.removals import PRIVACY_CAUSES
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
from server.memory.domain import trust
from server.memory.domain.decision_schema import OUTCOME_KNOWN_TAG
from server.memory.domain.delete_marks import is_cascade, is_cascade_privacy
from server.memory.domain.provenance import cli_actor

# One identity for every row the extractor writes: `loom.memory` keys rows by identity, so
# a key written from another would be a second live row beside the first.
EXTRACTOR_AGENT: Final = "loom-decisions"
# The actor read-back of merged pull request descriptions writes as.
PR_DECISIONS_ACTOR: Final = "worker:code-pr-decisions"
# The actors whose versions never freeze a row (frozen rule 3): the sync worker, the
# `loom decisions` commands, read-back, and rows written before rows carried an actor. A
# new caller of the extractor under another actor joins this set, or its rows read as
# edited by a person.
EXTRACTOR_ACTORS: Final = frozenset(
    {SYNC_WORKER_ACTOR, cli_actor("decisions"), PR_DECISIONS_ACTOR, ""}
)
CASCADE_ACTOR: Final = "worker:decision-cascade"
MemoryKey = tuple[str, str, str, str, str]  # (namespace, agent, user_id, session_id, memory_key)
# A PR description's edge reads `document`: every read serves `origin` as this closed list.
ORIGINS: Final = ("meeting", "chat", "document", "recorded")
ITEM_TYPES: Final = (
    "meeting_transcript",
    "slack_thread",
    "slack_channel_day",
    "other_document",
    "pr_description",
)
# The citation of a decision read back from a merged PR's description:
# `pr:<host>/<owner>/<name>#<n>`.
PR_CITATION_PREFIX: Final = "pr:"
# item_time_of answers None outside [ITEM_TIME_MIN, ITEM_TIME_MAX): a writer's error.
ITEM_TIME_MIN: Final = datetime(1970, 1, 1, tzinfo=UTC)
ITEM_TIME_MAX: Final = datetime(2100, 1, 1, tzinfo=UTC)
EDGE_STATES: Final = ("live", "retired", "deleted", "kept", "refused")
REMOVAL_CAUSES: Final = (
    "deleted",
    "moved",
    "ttl",
    "source_retired",
    "store_retired",
    "copy_expired",
    "excluded",
    "retention",
    "store_deleted",
    "rule",
    "channel_change",
    "optout",
    "erasure",
    "unknown",
)
KEPT_BY: Final = ("pinned", "attested", "edited", "outcome", "restored")
CASCADE_ACTIONS: Final = ("retired", "deleted", "kept", "restored")
# The cause an erasure step stamps on an edge holding text of an erased document; no
# extractor write or backfill replaces it.
ERASURE_CAUSE: Final = "erasure"
# not a setting: memory.restore answers `expired` from 14 days (server/memory/app/restore.py)
MEMORY_RESTORE_WINDOW: Final = timedelta(days=14)
QUOTES_MAX: Final = 6  # not a setting: wire contract of the edge's `quotes`
QUOTE_CHARS: Final = 600  # not a setting: a quote is cut here before it is stored
FLAGS_MAX: Final = 10  # not a setting: the most check flags one decision carries
# Statuses the cascade judges ("served" here): temporal_sql.SERVED_STATUSES plus `proposed`.
DECIDABLE_STATUSES: Final = ("active", "conflicted", "proposed")

_CITATION_PREFIX: Final = "knowledge:"
_SOURCE_TAG: Final = "source:"


@dataclass(frozen=True, slots=True)
class Quote:
    text: str
    turn_id: int | None
    speaker: str
    offset_start_ms: int | None  # from the start of the quote's recording file
    offset_end_ms: int | None
    said_at: datetime | None
    permalink: str
    # 1-based recording file the quoted turn is in: a meeting stopped and started has one
    # file per recording, each playing from 0:00, so the offsets name a position only
    # with the file. 0 for chat, exports and unlocated quotes.
    recording_file: int = 0
    # [char_start, char_end) in the edge's doc_revision text; None when not located.
    char_start: int | None = None
    char_end: int | None = None


@dataclass(frozen=True, slots=True)
class CheckFlag:
    category: str  # number | name | term | term_near
    text: str
    field: str  # outcome | reasoning | scenario | alternatives | quote
    quote_index: int | None
    char_start: int
    char_end: int
    offset_ms: int | None
    said_at: datetime | None
    suggestion: str


@dataclass(frozen=True, slots=True)
class LineageEdge:
    org: str
    key: MemoryKey
    doc_namespace: str
    source_uri: str
    memory_id: str
    section: str
    doc_revision: int
    origin: str
    item_type: str
    item_time: datetime | None
    quotes: tuple[Quote, ...]
    outcome_quote_sha256: str
    check_flags: tuple[CheckFlag, ...]
    state: str
    cause: str
    kept_by: str
    pass_id: str
    changed_at: datetime | None = None  # filled by reads; writers leave it to the store
    source_name: str = ""
    judged_version: int = 0  # head version last judged; 0 unknown
    doc_user_id: str = ""  # cited revision's user_id ('-' a sync copy); '' unknown
    # The stored version this copy was read at; 0 for an edge not read from the store. A
    # rewrite of a stored edge names it and lands only over it.
    version: int = 0

    @property
    def address(self) -> tuple[str, str]:
        """The cited document: (doc_namespace, source_uri)."""
        return (self.doc_namespace, self.source_uri)


def origin_of(md: Mapping[str, Any]) -> str:
    """Where a document's words were said: a meeting transcript, a chat, or a document."""
    return discussion_kind(md) or "document"


def item_type_of(md: Mapping[str, Any]) -> str:
    """The discussion item a document holds; the sync writer's `source_item_type` when it
    names one."""
    stated = md.get("source_item_type")
    if stated in ITEM_TYPES:
        return str(stated)
    return "meeting_transcript" if md.get("ingested_format") == "transcript" else "other_document"


def item_time_of(md: Mapping[str, Any]) -> datetime | None:
    """`source_modified_at` as a UTC time; None when absent, unreadable or out of range."""
    raw = md.get("source_modified_at")
    if not isinstance(raw, str):
        return None
    try:
        at = datetime.fromisoformat(raw.strip())
    except ValueError:
        return None
    at = at.replace(tzinfo=UTC) if at.tzinfo is None else at.astimezone(UTC)
    return at if ITEM_TIME_MIN <= at < ITEM_TIME_MAX else None


def quote_sha256(text: str) -> str:
    """The refusal key of a quote: its text normalized, case-folded, whitespace collapsed."""
    folded = " ".join(unicodedata.normalize("NFKC", text).casefold().split())
    return hashlib.sha256(folded.encode()).hexdigest()


def cut_quote(text: str) -> str:
    """A quote as it is stored: whitespace collapsed, at most QUOTE_CHARS characters, no
    space left at the cut, so a stored quote cuts to itself."""
    return " ".join(text.split())[:QUOTE_CHARS].rstrip()


def source_name_of(tags: Sequence[str]) -> str:
    """The name of a document's first `source:<name>` tag; '' when none."""
    return next((t.removeprefix(_SOURCE_TAG) for t in tags if t.startswith(_SOURCE_TAG)), "")


def parse_citation(resource_id: str) -> tuple[str, list[str]] | None:
    """`knowledge:<ns>/<rest>` → (ns, the documents `rest` may name): every prefix of
    `rest` ending right before a `#`, longest first, since a heading may hold a `#`
    (`doc#v2#Intro` → ["doc#v2", "doc"]). None for any other form."""
    if not resource_id.startswith(_CITATION_PREFIX):
        return None
    ns, _, rest = resource_id.removeprefix(_CITATION_PREFIX).partition("/")
    if not ns or not rest:
        return None
    cuts = [i for i, ch in enumerate(rest) if ch == "#" and i > 0]
    if not cuts:
        return None
    return ns, [rest[:i] for i in reversed(cuts)]


@dataclass(frozen=True, slots=True)
class PrCitation:
    repo: str  # host/owner/name
    number: int


def pr_citation(repo: str, number: int) -> str:
    """The citation of PR `number` of `repo` (host/owner/name)."""
    return f"{PR_CITATION_PREFIX}{repo}#{number}"


def parse_pr_citation(resource_id: str) -> PrCitation | None:
    """`pr:<host>/<owner>/<name>#<n>` → its parts; None for any other form: no prefix,
    fewer than three non-empty path parts, or a number that is not 1 to PR_NUMBER_MAX."""
    if not resource_id.startswith(PR_CITATION_PREFIX):
        return None
    repo, sep, number = resource_id.removeprefix(PR_CITATION_PREFIX).rpartition("#")
    parts = repo.split("/")
    # A digit run longer than PR_NUMBER_MAX's is out of range, and int() of one past
    # 4,300 digits refuses it.
    digits = number.isascii() and number.isdecimal() and len(number) <= len(str(PR_NUMBER_MAX))
    if not sep or len(parts) < 3 or not all(parts) or not digits:
        return None
    n = int(number)
    return PrCitation(repo, n) if 1 <= n <= PR_NUMBER_MAX else None


def is_pr_address(source_uri: str) -> bool:
    """Whether an edge's address is a PR description's (`pr_citation`). A merged PR's
    description stays where it is and no knowledge document backs it, so the edge never
    reads gone."""
    return source_uri.startswith(PR_CITATION_PREFIX)


def pick_cited(candidates: Sequence[str], known: Collection[str]) -> str:
    """The document a citation names: the longest candidate that has a document, live or
    deleted, else the shortest."""
    return next((c for c in candidates if c in known), candidates[-1])


def citation_prefix(doc_namespace: str, source_uri: str) -> str:
    """What every citation of a section of `source_uri` starts with."""
    return f"{_CITATION_PREFIX}{doc_namespace}/{source_uri}#"


def cited_section(resource_id: str, doc_namespace: str, source_uri: str) -> str:
    """The section heading a citation of `source_uri` names; '' when it cites another."""
    prefix = citation_prefix(doc_namespace, source_uri)
    return resource_id.removeprefix(prefix) if resource_id.startswith(prefix) else ""


def frozen_reason(
    *,
    pinned: bool,
    verified_by: str | None,
    verified_sha256: str | None,
    current_sha256: str | None,
    tags: Collection[str],
    content_author: str,
    edge_kept_by: str,
) -> str:
    """Why a person or a process stands behind the row, so a removal of its document keeps
    it: the first of pinned, attested at its current content, edited (its current content
    was first written outside `EXTRACTOR_ACTORS`), outcome recorded, restored by a person;
    '' when none. Never called for an author that was not read."""
    if pinned:
        return "pinned"
    if trust.attests(verified_by, verified_sha256, current_sha256):
        return "attested"
    if content_author not in EXTRACTOR_ACTORS:
        return "edited"
    if OUTCOME_KNOWN_TAG in tags:
        return "outcome"
    return "restored" if edge_kept_by == "restored" else ""


class _HasMemoryId(Protocol):
    @property
    def memory_id(self) -> str: ...


def own_edges[E: _HasMemoryId](memory_id: str | None, edges: Sequence[E]) -> list[E]:
    """The edges written for the key's current row (every edge when there is none)."""
    return [e for e in edges if memory_id is None or e.memory_id == memory_id]


def earlier_edges[E: _HasMemoryId](memory_id: str | None, edges: Sequence[E]) -> list[E]:
    """The edges an earlier incarnation of the key was mined from: they name another row."""
    return [e for e in edges if memory_id is not None and e.memory_id != memory_id]


class _EdgeOfRow(_HasMemoryId, Protocol):
    @property
    def state(self) -> str: ...


def deleted_by_principal(edge: _EdgeOfRow, memory_id: str, tombstoned: bool, trace: str) -> bool:
    """Whether a key's newest version (its `memory_id`, whether it is a tombstone, its
    `source_trace`) is a principal's delete of the row `edge` names. A tombstone carries
    the deleted row's own actor, so the edge and the trace tell who deleted it: the
    extractor's own retire drops the row's edge, the cascade turns it `retired` or stamps
    its tombstone `decision_cascade:`, and the decision purge blanks its address. A `live`
    edge naming the row under any other tombstone is memory.delete, memory.apply,
    memory.move or a blacklist sweep."""
    return (
        tombstoned
        and edge.state == "live"
        and memory_id == edge.memory_id
        and not is_cascade(trace)
    )


def _iso(at: datetime | None) -> str | None:
    if at is None:
        return None
    return (at.replace(tzinfo=UTC) if at.tzinfo is None else at.astimezone(UTC)).isoformat()


def _time(raw: Any) -> datetime | None:
    if not isinstance(raw, str):
        return None
    try:
        at = datetime.fromisoformat(raw)
    except ValueError:
        return None
    return at.replace(tzinfo=UTC) if at.tzinfo is None else at.astimezone(UTC)


def _int(raw: Any) -> int | None:
    return raw if isinstance(raw, int) and not isinstance(raw, bool) else None


def _str(raw: Any) -> str:
    return raw if isinstance(raw, str) else ""


def _items(text: str, cap: int) -> list[Mapping[str, Any]]:
    try:
        items = json.loads(text)
    except (TypeError, ValueError):
        return []
    if not isinstance(items, list) or not all(isinstance(i, dict) for i in items):
        return []
    return items[:cap]


def quotes_to_json(quotes: Sequence[Quote]) -> str:
    """The stored `quotes`: at most QUOTES_MAX, each cut to QUOTE_CHARS."""
    return json.dumps(
        [
            {
                "text": cut_quote(q.text),
                "turn_id": q.turn_id,
                "speaker": q.speaker,
                "offset_start_ms": q.offset_start_ms,
                "offset_end_ms": q.offset_end_ms,
                "said_at": _iso(q.said_at),
                "permalink": q.permalink,
                "recording_file": q.recording_file,
                "char_start": q.char_start,
                "char_end": q.char_end,
            }
            for q in quotes[:QUOTES_MAX]
        ]
    )


def quotes_from_json(text: str) -> tuple[Quote, ...]:
    """The stored `quotes`; a missing or ill-typed key reads as its default, a malformed
    value as no quote."""
    out = []
    for q in _items(text, QUOTES_MAX):
        recording_file = _int(q.get("recording_file"))
        out.append(
            Quote(
                text=_str(q.get("text")),
                turn_id=_int(q.get("turn_id")),
                speaker=_str(q.get("speaker")),
                offset_start_ms=_int(q.get("offset_start_ms")),
                offset_end_ms=_int(q.get("offset_end_ms")),
                said_at=_time(q.get("said_at")),
                permalink=_str(q.get("permalink")),
                recording_file=recording_file if recording_file and recording_file > 0 else 0,
                char_start=_int(q.get("char_start")),
                char_end=_int(q.get("char_end")),
            )
        )
    return tuple(out)


def flags_to_json(flags: Sequence[CheckFlag]) -> str:
    """The stored `check_flags`: at most FLAGS_MAX."""
    return json.dumps(
        [
            {
                "category": f.category,
                "text": f.text,
                "field": f.field,
                "quote_index": f.quote_index,
                "char_start": f.char_start,
                "char_end": f.char_end,
                "offset_ms": f.offset_ms,
                "said_at": _iso(f.said_at),
                "suggestion": f.suggestion,
            }
            for f in flags[:FLAGS_MAX]
        ]
    )


def flags_from_json(text: str) -> tuple[CheckFlag, ...]:
    """The stored `check_flags`, read as `quotes_from_json` reads quotes."""
    return tuple(
        CheckFlag(
            category=_str(f.get("category")),
            text=_str(f.get("text")),
            field=_str(f.get("field")),
            quote_index=_int(f.get("quote_index")),
            char_start=_int(f.get("char_start")) or 0,
            char_end=_int(f.get("char_end")) or 0,
            offset_ms=_int(f.get("offset_ms")),
            said_at=_time(f.get("said_at")),
            suggestion=_str(f.get("suggestion")),
        )
        for f in _items(text, FLAGS_MAX)
    )


# The verdicts of `decide`, one per decision key.
Action = Literal["retire", "delete", "keep", "revive", "release", "drop", "judge", "none"]
_UNSERVED_STATES: Final = ("live", "kept", "retired")  # the edges `judge` writes
MARKABLE_STATES: Final = ("live", "retired", "refused")  # the edges a delete's phase 1 marks


@dataclass(frozen=True, slots=True)
class HeadView:
    """The key's head as `decide` reads it. `served`: not tombstoned and its status in
    DECIDABLE_STATUSES; `rejected`: not tombstoned and `rejected`; neither (and not
    tombstoned): a standing `superseded` or `duplicate` row. `memory_id` names the own
    edges; `other_writer` is another identity's live record of the key, read only for a
    revive."""

    served: bool
    tombstoned: bool
    rejected: bool
    trace: str
    version: int
    memory_id: str
    other_writer: bool = False


@dataclass(frozen=True, slots=True)
class EdgeView:
    """One edge that is not `deleted`, with its document: `doc_live`, or gone for
    `doc_cause` (a privacy cause when the edge's own cause or a privacy record of the
    gone document's id says so)."""

    state: str
    cause: str
    kept_by: str
    changed_at: datetime | None
    judged_version: int
    doc_live: bool
    doc_cause: str
    memory_id: str


@dataclass(frozen=True, slots=True)
class Verdict:
    """What the cascade does to one key. `memory_write` False only for a retire that
    finishes one stopped between its tombstone and its edge write."""

    action: Action
    cause: str = ""
    kept_by: str = ""
    memory_write: bool = True


_NONE: Final = Verdict("none")


def _gone_privacy(e: EdgeView) -> bool:
    return not e.doc_live and e.doc_cause in PRIVACY_CAUSES


class _Stamped(Protocol):
    @property
    def state(self) -> str: ...
    @property
    def cause(self) -> str: ...


def privacy_marked(e: _Stamped) -> bool:
    """An own edge's privacy mark (`M`): a privacy cause on a `live`, `retired` or
    `refused` edge, which a delete has yet to act on. A `kept` edge carries one as a keep
    wrote it."""
    return e.state in MARKABLE_STATES and e.cause in PRIVACY_CAUSES


def _earlier_marked(e: EdgeView) -> bool:
    return e.cause in PRIVACY_CAUSES or _gone_privacy(e)


def privacy_cause(own: Sequence[EdgeView], earlier: Sequence[EdgeView]) -> str:
    """The privacy cause behind P or M: an own gone document's, an own edge's mark, then
    an earlier edge's mark or its document's; '' when none."""
    for e in own:
        if _gone_privacy(e):
            return e.doc_cause
        if privacy_marked(e):
            return e.cause
    for e in earlier:
        if e.cause in PRIVACY_CAUSES:
            return e.cause
        if _gone_privacy(e):
            return e.doc_cause
    return ""


def decide(
    *, head: HeadView | None, frozen: str, edges: Sequence[EdgeView], now: datetime
) -> Verdict:
    """The verdict for one key (docs/architecture/decision-lineage.md, "Deciding"):
    rules R0-R13 in order, over the own edges unless a rule names the earlier ones.
    "Every document" needs at least one own edge. `frozen` is read only for a served
    head."""
    own = own_edges(head.memory_id if head is not None else None, edges)
    earlier = earlier_edges(head.memory_id if head is not None else None, edges)
    gone = bool(own) and all(not e.doc_live for e in own)
    live = bool(own) and all(e.doc_live for e in own)
    p = any(_gone_privacy(e) for e in own)
    m = any(privacy_marked(e) for e in own) or any(_earlier_marked(e) for e in earlier)
    private = privacy_cause(own, earlier) if p or m else ""
    removed = private or next((e.doc_cause for e in own if not e.doc_live), "")
    if any(e.state == "refused" for e in own) or (head is not None and head.rejected):
        return _r0(head, own, private)
    if head is None:
        return Verdict("delete", private) if private else Verdict("drop")  # R1, R2
    if head.tombstoned:
        return _tombstoned(head, own, gone=gone, live=live, p=p, m=m, cause=removed, now=now)
    if not head.served:  # a standing superseded or duplicate row
        return _standing(head, own, gone=gone, live=live, p=p, m=m, cause=removed)
    return _served(own, frozen, gone=gone, live=live, p=p, m=m, cause=removed)


def _judge(head: HeadView | None, own: Sequence[EdgeView]) -> Verdict:
    """`judge` when a live, kept or retired own edge was judged at another version of a
    standing head; else nothing."""
    if (
        head is not None
        and not head.tombstoned
        and any(e.state in _UNSERVED_STATES and e.judged_version != head.version for e in own)
    ):
        return Verdict("judge")
    return _NONE


def _r0(head: HeadView | None, own: Sequence[EdgeView], private: str) -> Verdict:
    """R0: a row marked wrong decides by its rejection; under P' it is purged, frozen or
    not, else it and its refused edges stay."""
    return Verdict("delete", private) if private else _judge(head, own)


def _tombstoned(
    head: HeadView,
    own: Sequence[EdgeView],
    *,
    gone: bool,
    live: bool,
    p: bool,
    m: bool,
    cause: str,
    now: datetime,
) -> Verdict:
    """R2p-R5: a tombstoned head."""
    if m:
        return Verdict("delete", cause)  # R2p
    cascade = is_cascade(head.trace) and not is_cascade_privacy(head.trace)
    fresh = next(
        (
            e
            for e in own
            if e.state == "retired"
            and e.changed_at is not None
            and now - e.changed_at < MEMORY_RESTORE_WINDOW
        ),
        None,
    )
    if cascade and live and fresh is not None:
        return _NONE if head.other_writer else Verdict("revive", fresh.cause)  # R3r, R3
    if gone and p and any(e.state in ("retired", "kept", "live") for e in own):
        return Verdict("delete", cause)  # R3p
    if not is_cascade(head.trace):
        return Verdict("drop")  # R4
    if gone and any(e.state == "live" for e in own):
        return Verdict("retire", cause, memory_write=False)  # R5
    return _NONE


def _standing(
    head: HeadView,
    own: Sequence[EdgeView],
    *,
    gone: bool,
    live: bool,
    p: bool,
    m: bool,
    cause: str,
) -> Verdict:
    """R6p, R6: a standing row that is not served (superseded or duplicate)."""
    if (gone and p) or m:
        return Verdict("delete", cause)  # R6p
    if live and any(e.state in ("kept", "retired") for e in own):
        return Verdict("release")
    return _judge(head, own)


def _served(
    own: Sequence[EdgeView],
    frozen: str,
    *,
    gone: bool,
    live: bool,
    p: bool,
    m: bool,
    cause: str,
) -> Verdict:
    """R7-R13: a served head. A person's restore freezes the row only while an own
    document is gone: once every one is live the row answers to them again, so R11
    releases its edges, or under the mark R9 purges it."""
    if gone and any(e.state == "retired" for e in own):
        return Verdict("keep", cause, "restored")  # R7: a person restored the row
    if frozen == "restored" and live:
        frozen = ""
    if frozen and (gone or m):
        return Verdict("keep", cause, frozen)  # R8
    if not frozen and ((gone and p) or m):
        return Verdict("delete", cause)  # R9
    if gone:
        return Verdict("retire", cause)  # R10
    if live and any(e.state in ("kept", "retired") for e in own):
        return Verdict("release")  # R11
    return _NONE  # R12, R13
