"""Marks: a section that may be stale because the code its anchors name changed, a
source it was built from changed, or a decision it rests on changed.

A mark is one episode of one section and cause: it opens when an anchor leaves `fresh`,
holds a part per anchor (per source, per decision), and closes when every part has closed
(a text change, an anchor change, a removed section or document, a move). Every function
is pure: the caller reads the open mark under the document's claim, composes these calls
and writes at most one new version (none when every call answered None).

Pure: no I/O.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Final, Literal, Protocol, TypedDict, cast, get_args

from server.code.domain.index.repo_documents import BODY_MARKS_DEFAULT
from server.code.domain.index.repo_documents import BodyMarks as BodyMarksOption
from server.knowledge.domain.section_split import EMPTY_BODY_SHA256, SEPARATOR
from server.knowledge.domain.sections import DOCUMENT_KEY, DocSection, SectionLookup
from server.knowledge.domain.sources import REPO_DOCUMENTS_ACTOR
from server.memory.domain.review_policy import is_person
from server.memory.domain.use_guidance import CodeState

Cause = Literal["code", "source", "decision"]
PartState = Literal[
    "moved", "changed", "unresolved", "missing", "returned", "revised", "deleted", "gone"
]
CloseHow = Literal[
    "text_changed",
    "anchor_changed",
    "auto_anchors_off",
    "confirmed",
    "replaced",
    "section_removed",
    "document_deleted",
    "source_dropped",
    "rebuilt",
    "moved",
    "scope_changed",  # the document stopped naming the part's repository
    "decision_dropped",  # a revision no longer names the decision
    "decision_returned",  # the decision is back as the document last saw it
    # the decision holds no row (its namespace or only writer erased, its rows purged),
    # or an erasure deleted the edge to it
    "decision_gone",
]
ActorKind = Literal["person", "agent", "worker"]
Closer = Literal["mirror", "person", "agent", "worker"]
ClientChannel = Literal["dashboard", "cli", "cli_unattended", "http", "mcp", "worker"]
DEMOTING = frozenset({"changed", "unresolved", "missing", "revised", "deleted", "gone"})
WORKER_ACTOR = "worker:code-doc-anchors"  # what the anchor worker's versions are written as
# how history serves an episode the open table no longer holds; served only, never stored
INTERRUPTED = "interrupted"
# best to worst, per cause
CODE_ORDER: tuple[PartState, ...] = ("returned", "moved", "changed", "unresolved", "missing")
SOURCE_ORDER: tuple[PartState, ...] = ("revised", "deleted", "gone")
DECISION_ORDER: tuple[PartState, ...] = ("revised", "deleted", "gone")
_ORDER: dict[Cause, tuple[PartState, ...]] = {
    "code": CODE_ORDER,
    "source": SOURCE_ORDER,
    "decision": DECISION_ORDER,
}
# how a decision change reads as a part state
DECISION_STATE: dict[str, PartState] = {
    "superseded": "deleted",
    "retired": "deleted",
    "expired": "deleted",
    "revised": "revised",
    "outcome_recorded": "revised",
}
# precedence when one part qualifies for several closes, highest first; never derived
# from CloseHow's declaration order. An erased decision outranks a revision dropping it,
# which outranks a confirm sent with that revision; a return closes only what nothing
# else closed.
CLOSE_ORDER: tuple[CloseHow, ...] = (
    "moved",
    "document_deleted",
    "section_removed",
    "auto_anchors_off",
    "text_changed",
    "anchor_changed",
    "scope_changed",
    "decision_gone",
    "decision_dropped",
    "replaced",
    "confirmed",
    "decision_returned",
    "rebuilt",
    "source_dropped",
)
# the key prefix a scrubbed decision part takes, with the part's index in its mark
ERASED_KEY: Final = "erased:"
BodyMarks = Mapping[str, BodyMarksOption]  # repo_id -> that repository's option
# the namespace episode ids are derived in (uuid5); never changed: ids would stop matching
MARK_NAMESPACE = uuid.UUID("e2268817-d1f8-47b4-a36d-7df66c829863")


class Place(TypedDict):
    path: str
    name: str
    start_line: int
    end_line: int


class Part(TypedDict):
    key: str  # anchor_key (code), edge_id (source) or <namespace>/decision:<hex> (decision)
    kind: str  # symbol | file | glob | derived_from | decision
    def_kind: str  # code, symbol: leaf | container; '' otherwise
    channel: str  # code: frontmatter | inline | automatic; decision: frontmatter; source: ''
    declared: str  # code: the declaration (document text); source: ''
    declared_in: str  # code, frontmatter channel: the key it was declared under
    repo_id: str  # code: the anchor row's repository; '' for a source
    code_namespace: str  # code: that repository's trunk code namespace
    anchored_commit: str  # code: the anchor's anchored commit when the part opened
    state: PartState
    change_kind: str  # '' | signature | body
    first_commit: str
    latest_commit: str
    latest_author: str  # the latest commit's author name
    place: Place | None  # where the code is now
    was: Place | None  # where it was anchored
    revision_used: int  # source, decision (its version ordinal)
    revision_now: int  # source, decision
    successor: str  # decision, superseded: <namespace>/decision:<hex>; '' otherwise
    worked: bool | None  # decision, outcome_recorded: the recorded success; None otherwise
    changed_at: str  # decision: ISO 8601 UTC time of the change; '' otherwise
    opened_at: str  # ISO 8601 UTC
    returned_at: str | None  # the code is back to its anchored text; the part stays open
    closed_at: str | None
    how: str  # CloseHow or ''
    by: str
    by_kind: str
    by_channel: str
    note: str
    revision: int  # the revision that closed it
    commit: str  # a repository document: the commit of that revision
    commit_author: str
    replaced_edge: str
    format_only: bool  # a text_changed close whose section's visible words did not change


@dataclass(frozen=True)
class Close:
    how: CloseHow
    by: str
    by_kind: ActorKind
    channel: ClientChannel | Literal[""]
    at: datetime
    note: str = ""
    revision: int = 0
    commit: str = ""
    commit_author: str = ""
    replaced_edge: str = ""
    format_only: bool = False


@dataclass(frozen=True)
class Mark:
    """One episode version, decoded from either mark table."""

    mark_id: str
    namespace: str
    source_uri: str
    section_key: str
    section_path: tuple[str, ...]
    cause: Cause
    repo_ids: tuple[str, ...]
    code_namespaces: tuple[str, ...]
    open: bool
    parts: tuple[Part, ...]
    first_commit: str
    latest_commit: str
    latest_commit_author: str
    section_sha256: str
    opened_at: datetime
    changed_at: datetime
    closed_at: datetime | None = None
    closed_how: str = ""
    closed_by: str = ""
    closed_channel: str = ""
    version: int = 0  # the version of the row it was read from; 0 for a new episode


@dataclass(frozen=True)
class PartChange:
    """What a pass or a write found for one anchor."""

    key: str
    kind: str
    channel: str
    declared: str
    state: PartState
    change_kind: str
    commit: str
    author: str
    place: Place | None
    was: Place | None
    revision_used: int = 0
    revision_now: int = 0
    successor: str = ""
    worked: bool | None = None
    changed_at: str = ""
    declared_in: str = ""
    anchored_commit: str = ""
    repo_id: str = ""
    code_namespace: str = ""
    def_kind: str = ""
    # the version of the row the change was read from under the claim (the anchor row,
    # or for a write-path open the published document row)
    row_version: int = 0


def iso(at: datetime) -> str:
    """`at` (naive UTC or aware) as ISO 8601 UTC to the millisecond."""
    aware = at.astimezone(UTC) if at.tzinfo is not None else at.replace(tzinfo=UTC)
    return aware.isoformat(timespec="milliseconds")


def parsed_at(text: str) -> datetime:
    """An `iso` time back as naive UTC."""
    return datetime.fromisoformat(text).astimezone(UTC).replace(tzinfo=None)


def actor_kind(actor: str) -> ActorKind:
    """`worker` for a worker's actor, `person` for a person, else `agent`."""
    if actor.startswith("worker:"):
        return "worker"
    return "person" if is_person(actor) else "agent"


def stored_channel(text: str) -> ClientChannel | Literal[""]:
    """A channel read back from a row: '' for a value this build does not know."""
    return cast(ClientChannel, text) if text in get_args(ClientChannel) else ""


def closer_of(actor: str, channel: str) -> Closer:
    """Who closed a part, as precision splits it: the repository mirror, another worker, a
    person or an agent. A person acting through the CLI without a terminal counts as an
    agent: nobody may have read what was confirmed."""
    if actor == REPO_DOCUMENTS_ACTOR:
        return "mirror"
    kind = actor_kind(actor)
    return "agent" if kind == "person" and channel == "cli_unattended" else kind


def opened_by(change: PartChange) -> str:
    """The identity of the change that opens an episode: its part key, its commit (or the
    source revision) and the version of the row it was read from. A crash retry reads the
    same row version; any later episode of the part reads a newer one."""
    return f"{change.key}@{change.commit or 'r' + str(change.revision_now)}#{change.row_version}"


def episode_id(
    org: str, namespace: str, source_uri: str, section_key: str, cause: Cause, opener: str
) -> str:
    """The id of the episode `opener` (`opened_by`) opens: derived, so a retry of the same
    open after a crash rewrites the same episode instead of leaving an orphan."""
    name = "\0".join((org, namespace, source_uri, section_key, cause, opener))
    return str(uuid.uuid5(MARK_NAMESPACE, name))


def opening_order(changes: Sequence[PartChange], rank: Mapping[str, int]) -> list[PartChange]:
    """`changes` oldest first: by commit rank in a first-parent log (0 = newest), then
    part key; a change whose commit has no rank (a return, a write-path open) after, by
    key. Deterministic, so a re-run derives the same episode id from element 0."""

    def order(c: PartChange) -> tuple[int, int, str]:
        r = rank.get(c.commit) if c.commit else None
        return (0, -r, c.key) if r is not None else (1, 0, c.key)

    return sorted(changes, key=order)


def repositories(
    parts: Sequence[Part], *, open_only: bool
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """(repo_ids, code_namespaces) of the open parts (or of every part), sorted by
    repository; source parts are left out."""
    pairs = sorted(
        {
            (p["repo_id"], p["code_namespace"])
            for p in parts
            if p["repo_id"] and (not open_only or p["closed_at"] is None)
        }
    )
    return tuple(r for r, _ in pairs), tuple(c for _, c in pairs)


def _new_part(c: PartChange, at: datetime) -> Part:
    return Part(
        key=c.key,
        kind=c.kind,
        def_kind=c.def_kind,
        channel=c.channel,
        declared=c.declared,
        declared_in=c.declared_in,
        repo_id=c.repo_id,
        code_namespace=c.code_namespace,
        anchored_commit=c.anchored_commit,
        state=c.state,
        change_kind=c.change_kind,
        first_commit=c.commit,
        latest_commit=c.commit,
        latest_author=c.author,
        place=c.place,
        was=c.was,
        revision_used=c.revision_used,
        revision_now=c.revision_now,
        successor=c.successor,
        worked=c.worked,
        changed_at=c.changed_at,
        opened_at=iso(at),
        returned_at=None,
        closed_at=None,
        how="",
        by="",
        by_kind="",
        by_channel="",
        note="",
        revision=0,
        commit="",
        commit_author="",
        replaced_edge="",
        format_only=False,
    )


def _applied(p: Part | None, c: PartChange, at: datetime) -> Part | None:
    """The part `c` makes of the open part `p` (None: none open); None when unchanged."""
    if c.state == "returned":
        if p is None or p["state"] == "returned":
            return None
        # a returned source's revision now is the one a confirm names
        returned = {"state": "returned", "returned_at": iso(at), "revision_now": c.revision_now}
        return cast(Part, {**p, **returned})
    if p is None:
        return _new_part(c, at)
    new = cast(
        Part,
        {
            **p,
            "state": c.state,
            "change_kind": c.change_kind,
            "latest_commit": c.commit or p["latest_commit"],
            "latest_author": c.author or p["latest_author"],
            "place": c.place,
            "revision_now": c.revision_now,
            "successor": c.successor,
            "worked": c.worked,
            "changed_at": c.changed_at or p["changed_at"],
            "returned_at": None,
        },
    )
    return None if new == p else new


def raise_parts(
    mark: Mark | None,
    changes: Sequence[PartChange],
    *,
    namespace: str,
    source_uri: str,
    cause: Cause,
    section_key: str,
    section_path: tuple[str, ...],
    section_sha256: str,
    at: datetime,
    mark_id: str,
) -> Mark | None:
    """Open the section's mark (as `mark_id` when none is open) or advance it: a new part
    per new key, a known open part takes the new state, latest commit and place; a part
    whose code returned gets `returned_at` and stays open. Callers pass `changes` oldest
    first. None when nothing changed."""
    current = mark if mark is not None and mark.open else None
    parts = list(current.parts) if current else []
    first = current.first_commit if current else ""
    latest = current.latest_commit if current else ""
    author = current.latest_commit_author if current else ""
    changed = False
    for c in changes:
        i = next(
            (j for j, p in enumerate(parts) if p["key"] == c.key and p["closed_at"] is None),
            None,
        )
        new = _applied(parts[i] if i is not None else None, c, at)
        if new is None:
            continue
        if i is None:
            parts.append(new)
        else:
            parts[i] = new
        if c.commit and c.state != "returned":
            first = first or c.commit
            latest, author = c.commit, c.author
        changed = True
    if not changed:
        return None
    repo_ids, cnss = repositories(parts, open_only=True)
    return Mark(
        mark_id=current.mark_id if current else mark_id,
        namespace=namespace,
        source_uri=source_uri,
        section_key=section_key,
        section_path=section_path,
        cause=cause,
        repo_ids=repo_ids,
        code_namespaces=cnss,
        open=True,
        parts=tuple(parts),
        first_commit=first,
        latest_commit=latest,
        latest_commit_author=author,
        section_sha256=section_sha256,
        opened_at=current.opened_at if current else at,
        changed_at=at,
    )


def close_parts(mark: Mark, keys: Collection[str], close: Close) -> Mark | None:
    """Close those of the open parts whose key is in `keys`; the mark closes when no part
    is left open. None when no listed part was open."""
    fields: dict[str, Any] = {
        "closed_at": iso(close.at),
        "how": close.how,
        "by": close.by,
        "by_kind": close.by_kind,
        "by_channel": close.channel,
        "note": close.note,
        "revision": close.revision,
        "commit": close.commit,
        "commit_author": close.commit_author,
        "replaced_edge": close.replaced_edge,
        "format_only": close.format_only and close.how == "text_changed",
    }
    parts = [
        cast(Part, {**p, **fields}) if p["closed_at"] is None and p["key"] in keys else p
        for p in mark.parts
    ]
    if parts == list(mark.parts):
        return None
    still = any(p["closed_at"] is None for p in parts)
    repo_ids, cnss = repositories(parts, open_only=still)
    closed: dict[str, Any] = (
        {}
        if still
        else {
            "open": False,
            "closed_at": close.at,
            "closed_how": close.how,
            "closed_by": close.by,
            "closed_channel": close.channel,
        }
    )
    return replace(
        mark,
        parts=tuple(parts),
        repo_ids=repo_ids,
        code_namespaces=cnss,
        changed_at=close.at,
        **closed,
    )


def interrupted(mark: Mark) -> Mark:
    """An episode history reads open while the open table holds no such `mark_id` (a write
    cut off between the two inserts, then a later state of the section; an erasure of the
    open key), as served: closed `interrupted` when it last changed, naming no one."""
    fields: dict[str, Any] = {
        **_CLOSE_FIELDS,
        "closed_at": iso(mark.changed_at),
        "how": INTERRUPTED,
        "format_only": False,
    }
    parts = tuple(cast(Part, {**p, **fields}) if p["closed_at"] is None else p for p in mark.parts)
    repo_ids, cnss = repositories(parts, open_only=False)
    return replace(
        mark,
        parts=parts,
        repo_ids=repo_ids,
        code_namespaces=cnss,
        open=False,
        closed_at=mark.changed_at,
        closed_how=INTERRUPTED,
        closed_by="",
        closed_channel="",
    )


def section_address(
    section_key: str, section_path: Sequence[str], lookup: SectionLookup | None
) -> str:
    """How a person names a marked section: '' for the document level, its address in
    `lookup` (the document's sections) when that holds the key, else the mark's stored
    heading path joined with " > "."""
    if section_key == DOCUMENT_KEY:
        return ""
    if lookup is not None and (address := lookup.address(section_key)):
        return address
    return SEPARATOR.join(section_path)


class SectionMark(Protocol):
    """What text order reads of a mark: a stored one or one as a reader is told it."""

    @property
    def section_key(self) -> str: ...
    @property
    def section_path(self) -> tuple[str, ...]: ...
    @property
    def cause(self) -> str: ...


def text_order(order: Mapping[str, int], m: SectionMark) -> tuple[int, int, str, str]:
    """Where `m` sorts among its document's marks: the document level first, then sections
    in text order (`order`: section key -> its place in the record), then sections the
    record does not hold, by path; marks of one section by cause."""
    if m.section_key == DOCUMENT_KEY:
        return (0, 0, "", m.cause)
    if m.section_key in order:
        return (1, order[m.section_key], "", m.cause)
    return (2, 0, SEPARATOR.join(m.section_path), m.cause)


def refreshed(
    mark: Mark, *, section_path: tuple[str, ...], section_sha256: str, at: datetime
) -> Mark | None:
    """An open mark's new section path or text hash (a heading renamed, or a write that
    changed the section and left the mark open); None when both are equal."""
    if (mark.section_path, mark.section_sha256) == (section_path, section_sha256):
        return None
    return replace(mark, section_path=section_path, section_sha256=section_sha256, changed_at=at)


def rekeyed(mark: Mark, keys: Mapping[str, str]) -> Mark:
    """`mark` with each open part whose key is in `keys` re-keyed to `keys[key]` (a
    relocated section's anchors take new keys); closed parts keep theirs."""
    parts = tuple(
        cast(Part, {**p, "key": keys[p["key"]]})
        if p["closed_at"] is None and p["key"] in keys
        else p
        for p in mark.parts
    )
    return replace(mark, parts=parts)


def scrub_parts(parts: Sequence[Part], gone: Collection[str]) -> tuple[Part, ...]:
    """`parts` naming none of the decision addresses in `gone`: a part keyed by one, open
    or closed, is keyed `erased:<i>` (`i` its index in `parts`, so keys stay unique and
    the open row and the episode row of a mark agree), and a successor naming one is ''."""
    out: list[Part] = []
    for i, p in enumerate(parts):
        key, successor = p["key"] in gone, p["successor"] in gone
        if key or successor:
            p = cast(
                Part,
                {
                    **p,
                    "key": f"{ERASED_KEY}{i}" if key else p["key"],
                    "successor": "" if successor else p["successor"],
                },
            )
        out.append(p)
    return tuple(out)


def scrub_addresses(mark: Mark, gone: Collection[str]) -> Mark:
    """`mark` naming none of the decision addresses in `gone` (`scrub_parts`); the same
    mark when it names none."""
    parts = scrub_parts(mark.parts, gone)
    return mark if parts == mark.parts else replace(mark, parts=parts)


def carried_open(mark: Mark, *, org: str, namespace: str, source_uri: str, at: datetime) -> Mark:
    """The copy of an open mark a move writes for the document at its new address: the
    same parts, a new episode id derived from the one it carries."""
    mark_id = episode_id(
        org, namespace, source_uri, mark.section_key, mark.cause, f"carried@{mark.mark_id}"
    )
    return replace(mark, mark_id=mark_id, namespace=namespace, source_uri=source_uri, changed_at=at)


def reopened(mark: Mark, *, at: datetime) -> Mark:
    """A closed episode open again (a restore of the document its delete closed): the
    parts its last close closed reopen, the mark's close fields clear."""
    last = iso(mark.closed_at) if mark.closed_at is not None else None
    parts = tuple(
        cast(Part, {**p, **_CLOSE_FIELDS, "closed_at": None, "format_only": False})
        if last is not None and p["closed_at"] == last
        else p
        for p in mark.parts
    )
    repo_ids, cnss = repositories(parts, open_only=True)
    return replace(
        mark,
        parts=parts,
        open=True,
        repo_ids=repo_ids,
        code_namespaces=cnss,
        closed_at=None,
        closed_how="",
        closed_by="",
        closed_channel="",
        changed_at=at,
    )


def relocated(old_sha256: str, after: Sequence[DocSection], carried: Collection[str]) -> str:
    """The key of the one new (uncarried) section whose text hash is `old_sha256`, else
    '' ('' always for an empty body): a section that only moved keeps its marks and
    anchors instead of closing `section_removed`."""
    if not old_sha256 or old_sha256 == EMPTY_BODY_SHA256:
        return ""
    found = [s.key for s in after if s.key not in carried and s.text_hash == old_sha256]
    return found[0] if len(found) == 1 else ""


def raises(
    *, kind: str, tracks: bool, state: str, muted: bool, resolvable: bool, companion: bool
) -> bool:
    """Whether an anchor that left `fresh` for `state` raises a part. A companion (a
    per-section row of a frontmatter file anchor) raises only `changed`: its
    document-level row raises the move or the removal, once."""
    if muted or not resolvable or state not in ("moved", "changed", "unresolved", "missing"):
        return False
    if kind == "symbol":
        return True
    if kind == "file":
        if companion:
            return state == "changed"
        return tracks or state in ("moved", "missing")
    return kind == "glob" and state == "missing"


def change_kind(baseline_sig: str, current_sig: str) -> Literal["signature", "body"]:
    """`signature` when both heads are printed and differ, else `body`."""
    return "signature" if baseline_sig and current_sig and baseline_sig != current_sig else "body"


def open_parts(mark: Mark) -> list[Part]:
    return [p for p in mark.parts if p["closed_at"] is None]


def closed_parts(before: Mark | None, after: Mark) -> list[Part]:
    """The parts of `after` that were open in `before` and are closed: what the change
    from `before` (None for a new episode) to `after` closed."""
    if before is None:
        return []
    was = {(p["key"], p["opened_at"]) for p in open_parts(before)}
    return [
        p for p in after.parts if p["closed_at"] is not None and (p["key"], p["opened_at"]) in was
    ]


def confirm_conflict(mark: Mark, seen_commit: str) -> str:
    """'' when `seen_commit` (a full sha or a prefix of 7+ hex) names the mark's latest
    commit, else that latest commit."""
    seen = seen_commit.strip().lower()
    hexed = len(seen) >= 7 and all(c in "0123456789abcdef" for c in seen)
    return "" if hexed and mark.latest_commit.startswith(seen) else mark.latest_commit


def open_source_parts(ms: Iterable[Mark]) -> dict[str, Part]:
    """The open source parts of a document's marks, by edge id."""
    return {p["key"]: p for m in ms if m.cause == "source" for p in open_parts(m)}


def worst_state(mark: Mark) -> PartState:
    """The worst open part's state; of a closed mark, the worst among the parts its last
    close closed."""
    order = _ORDER[mark.cause]
    parts = open_parts(mark)
    if not parts and mark.closed_at is not None:
        last = iso(mark.closed_at)
        parts = [p for p in mark.parts if p["closed_at"] == last] or list(mark.parts)
    known = [p["state"] for p in parts if p["state"] in order]
    return max(known, key=order.index) if known else order[0]


def _labelled(p: Part, body_marks: BodyMarks) -> bool:
    return (
        p["state"] == "changed"
        and p["change_kind"] == "body"
        and body_marks.get(p["repo_id"], BODY_MARKS_DEFAULT) == "label"
    )


def demotes(mark: Mark, *, body_marks: BodyMarks) -> bool:
    """An open part demotes the section, except a body change its repository labels."""
    return any(p["state"] in DEMOTING and not _labelled(p, body_marks) for p in open_parts(mark))


def sorts_last(mark: Mark, *, body_marks: BodyMarks) -> bool:
    """Every open part is `moved`, `returned` or a body change its repository labels."""
    return all(
        p["state"] in ("moved", "returned") or _labelled(p, body_marks) for p in open_parts(mark)
    )


def returned_only(mark: Mark) -> bool:
    """Every open part is `returned`: served fresh, left out of open-mark age."""
    parts = open_parts(mark)
    return bool(parts) and all(p["state"] == "returned" for p in parts)


def oldest_alarm_at(mark: Mark) -> datetime | None:
    """The earliest opening of an open part that is not `returned`."""
    times = [p["opened_at"] for p in open_parts(mark) if p["state"] != "returned"]
    return parsed_at(min(times)) if times else None


class AnchorView(Protocol):
    """What a section's code state reads of an anchor row."""

    @property
    def kind(self) -> str: ...
    @property
    def tracks(self) -> int: ...
    @property
    def state(self) -> str: ...
    @property
    def muted_at(self) -> datetime | None: ...


def code_state_of(
    anchors: Sequence[AnchorView], states: Sequence[str], *, checked: bool
) -> CodeState:
    """A section's code state: `unknown` when the repository is not checked; else the
    worst of `states` (the open code parts that apply to the section), a `returned`
    part reading `fresh`; else `fresh` when a tracking anchor exists; else
    `not_applicable`."""
    if not checked:
        return "unknown"
    if states:
        worst = max(states, key=lambda s: CODE_ORDER.index(s) if s in CODE_ORDER else 0)
        return "fresh" if worst == "returned" else cast(CodeState, worst)
    tracking = any((a.kind == "symbol" or a.tracks) and a.muted_at is None for a in anchors)
    return "fresh" if tracking else "not_applicable"


# a part's keys left out of its JSON while they hold these (`decode_parts` restores them)
_OMITTED: dict[str, Any] = {
    "place": None,
    "was": None,
    "returned_at": None,
    "closed_at": None,
    "revision_used": 0,
    "revision_now": 0,
    "successor": "",
    "worked": None,
    "changed_at": "",
    "format_only": False,
}
_CLOSE_FIELDS: dict[str, Any] = {
    "how": "",
    "by": "",
    "by_kind": "",
    "by_channel": "",
    "note": "",
    "revision": 0,
    "commit": "",
    "commit_author": "",
    "replaced_edge": "",
}


def encode_parts(parts: Sequence[Part]) -> str:
    """The parts as compact JSON with sorted keys, leaving out defaults (and an open
    part's close fields): equal parts encode to equal bytes."""
    out = []
    for p in parts:
        kept = {
            k: v
            for k, v in p.items()
            if not (k in _OMITTED and v == _OMITTED[k])
            and not (p["closed_at"] is None and k in _CLOSE_FIELDS)
        }
        out.append(kept)
    return json.dumps(out, sort_keys=True, separators=(",", ":"))


def decode_parts(raw: str) -> tuple[Part, ...]:
    """`encode_parts`' JSON back, the keys it left out at their defaults."""
    return tuple(cast(Part, _OMITTED | _CLOSE_FIELDS | p) for p in json.loads(raw))
