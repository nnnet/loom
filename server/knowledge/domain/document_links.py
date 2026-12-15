"""Edges from a document: the sources a page was built from (`derived_from`), the
documents it replaces (`replaces`) and the decisions it rests on (`rests_on`).

An edge names a target address; a `derived_from` edge also the revision the declaring
document used. The rules here decide what an edge is now (`observe`), what a write that
sends `derived_from` does to the stored edges and the source mark (`plan_derived`), what
the field and frontmatter `replaces` of a document do to its replaces edges
(`plan_replaces`), what a written address names (`parse_address`), and what a reader is
told. Current edges are always keyed by `edge_id`: every erased edge has `target_key` 0.

Pure: no I/O.
"""

from __future__ import annotations

import hashlib
import json
import posixpath
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Final, Literal, Protocol, get_args

from server.code.domain.index import repo_documents
from server.core.naming import validate_namespace_name
from server.knowledge.domain import marks
from server.memory.domain.use_guidance import SourceState

Kind = Literal["derived_from", "replaces", "rests_on"]
EdgeState = Literal["live", "revised", "deleted", "gone"]
DeclaredBy = Literal["field", "frontmatter"]
# the frontmatter keys that declare replaces, and the one that names decisions
LinkKey = Literal["replaces", "supersedes", "decisions"]
LinkWarningCode = Literal[
    "replaces_unknown",
    "bad_syntax",
    "limit_exceeded",
    # a decisions: entry (`decision_links.WarningCode`)
    "unknown",
    "not_live",
    "not_a_key",
    "not_linked_yet",
    "own_namespace_only",
    "still_names_changed",
    "decision_key_in_supersedes",
]

DERIVED_FROM_MAX = 50  # not a setting: sources one write may name
REPLACES_MAX = 10  # not a setting: documents one field or one frontmatter may replace
UNVERIFIED = "unverified"  # a replaces_unknown detail: no request could check the writer
# not a setting: a rests_on edge is checked this long before its read, so a change between
# the read and the insert is after its checked_at
READ_SLACK_S: Final = 5
KNOWLEDGE_PREFIX = "knowledge:"
SOURCE_CAUSE: marks.Cause = "source"
# the open source parts whose source is gone or deleted read as missing; revised or back
# to the text used as changed
_MISSING = frozenset({"deleted", "gone"})


def target_key(org: str, namespace: str, source_uri: str) -> int:
    """The 64-bit key of a target address: the first 8 bytes of
    sha256(org \\0 namespace \\0 source_uri), big-endian; never 0, which marks a scrubbed
    edge."""
    digest = hashlib.sha256(f"{org}\0{namespace}\0{source_uri}".encode()).digest()
    return int.from_bytes(digest[:8], "big") or 1


class DecisionOwner(Protocol):
    """What the writer of a rests_on edge reads of its decision."""

    @property
    def team_live(self) -> bool: ...
    @property
    def last_user_id(self) -> str: ...


def edge_user(state: DecisionOwner) -> str:
    """The `target_user_id` of a rests_on edge, which a user erasure deletes the edge by:
    '-' while a team row is live at the key, else the user of its newest live row (with
    none live, of its newest row; '' when it holds none). One rule for every writer, so a
    user-scoped re-record beside a live team row never hands that user's erasure another
    writer's link."""
    return "-" if state.team_live else state.last_user_id


@dataclass(frozen=True)
class TargetHead:
    """A target document's head: its newest revision, live or deleted."""

    revision: int
    content_sha256: str
    user_id: str
    deleted: bool
    # the first revision of the live text and title (the current parse record's), 0 unknown
    text_since: int = 0

    def holds_live_text(self, revision: int) -> bool:
        """Whether `revision` of a live head holds its live text: the live revision, or one
        at or after the first revision of that text (a reindex or rechunk in between)."""
        if self.deleted:
            return False
        return revision == self.revision or 0 < self.text_since <= revision <= self.revision


@dataclass(frozen=True)
class EdgeFacts:
    """What the rules read of one stored edge."""

    edge_id: str
    kind: Kind
    target_namespace: str
    target_uri: str
    target_key: int  # 0 = scrubbed
    target_revision: int
    target_sha256: str
    target_user_id: str
    state: EdgeState
    target_revision_now: int
    declared_by: DeclaredBy
    row_version: int  # the stored row's version as read under the claim


@dataclass(frozen=True)
class Observed:
    state: EdgeState
    revision_now: int
    target_user_id: str
    scrub: bool  # blank the target fields in the new version (no row left)
    part: marks.PartChange | None  # the source part this transition raises, advances or returns
    changed: bool  # a new edge version is owed


@dataclass(frozen=True)
class SentSource:
    """One resolved `derived_from` entry of a write."""

    target_namespace: str
    target_uri: str
    target_key: int
    revision: int  # as named
    head: TargetHead


@dataclass(frozen=True)
class EdgeWrite:
    """One new edge version: the prior edge (None: a new link) and the columns that change."""

    prior: EdgeFacts | None
    fields: Mapping[str, object]
    end: bool = False  # the link ends: the version is a tombstone


@dataclass(frozen=True)
class LinkDiff:
    """What one plan writes: edge versions, source parts to raise (oldest first) and the
    open parts to close, by how."""

    writes: tuple[EdgeWrite, ...] = ()
    raise_parts: tuple[marks.PartChange, ...] = ()
    close: Mapping[marks.CloseHow, tuple[str, ...]] = field(default_factory=dict)

    def empty(self) -> bool:
        return not (self.writes or self.raise_parts or any(self.close.values()))

    def newly_replaced(self) -> list[tuple[str, tuple[str, str]]]:
        """(edge id, target address) of each replaces edge this diff creates: the documents
        whose open marks it closes."""
        return [
            (
                str(w.fields["edge_id"]),
                (str(w.fields["target_namespace"]), str(w.fields["target_uri"])),
            )
            for w in self.writes
            if w.prior is None and w.fields.get("kind") == "replaces"
        ]

    def __add__(self, other: LinkDiff) -> LinkDiff:
        close = {
            how: self.close.get(how, ()) + other.close.get(how, ())
            for how in {*self.close, *other.close}
        }
        return LinkDiff(self.writes + other.writes, self.raise_parts + other.raise_parts, close)


def _part(
    edge_id: str, state: marks.PartState, used: int, now: int, row_version: int
) -> marks.PartChange:
    return marks.PartChange(
        key=edge_id,
        kind="derived_from",
        channel="",
        declared="",
        state=state,
        change_kind="",
        commit="",
        author="",
        place=None,
        was=None,
        revision_used=used,
        revision_now=now,
        row_version=row_version,
    )


def _now_of(edge: EdgeFacts, head: TargetHead | None) -> tuple[EdgeState, int, str]:
    """(state, revision now, the head's writer) of `edge` against `head`."""
    if edge.target_key == 0 or head is None:
        return "gone", 0, ""
    if head.deleted:
        return "deleted", head.revision, head.user_id
    moved = head.revision > edge.target_revision
    if moved and (edge.target_sha256 == "" or head.content_sha256 != edge.target_sha256):
        return "revised", head.revision, head.user_id
    return "live", head.revision, head.user_id


def observe(edge: EdgeFacts, head: TargetHead | None) -> Observed:
    """A `derived_from` edge as the head says it is now. Gone: scrubbed (key 0) or no row
    left (scrubbed now); deleted; revised: a newer revision whose text or title differs
    from the one used (unknown when the hash is ''); live otherwise. A part is raised when
    the state turns revised, deleted or gone, or a revised source moved on again; an open
    part takes `returned` when the source is back to the text used."""
    state, now, user = _now_of(edge, head)
    scrub = state == "gone" and edge.target_key != 0
    part = None
    if state != "live" and (
        state != edge.state or (state == "revised" and now != edge.target_revision_now)
    ):
        part = _part(edge.edge_id, state, edge.target_revision, now, edge.row_version)
    elif state == "live" and edge.state in ("revised", "deleted"):
        part = _part(edge.edge_id, "returned", edge.target_revision, now, edge.row_version)
    changed = scrub or (state, now, user) != (
        edge.state,
        edge.target_revision_now,
        edge.target_user_id,
    )
    return Observed(state, now, user, scrub, part, changed)


def observed_fields(o: Observed) -> dict[str, object]:
    """The columns a transition writes."""
    out: dict[str, object] = {
        "state": o.state,
        "target_revision_now": o.revision_now,
        "target_user_id": o.target_user_id,
    }
    if o.scrub:
        out |= {"target_namespace": "", "target_uri": "", "target_key": 0, "target_sha256": ""}
    return out


def observe_all(edges: Sequence[EdgeFacts], heads: Mapping[str, TargetHead | None]) -> LinkDiff:
    """Every edge observed against its head (`heads` by edge id); only transitions write."""
    writes: list[EdgeWrite] = []
    parts: list[marks.PartChange] = []
    for e in edges:
        o = observe(e, heads.get(e.edge_id))
        if o.changed:
            writes.append(EdgeWrite(e, observed_fields(o)))
        if o.part is not None:
            parts.append(o.part)
    return LinkDiff(tuple(writes), tuple(parts))


def _matching(current: Sequence[EdgeFacts], s: SentSource) -> EdgeFacts | None:
    return next(
        (
            e
            for e in current
            if e.target_key != 0
            and e.target_key == s.target_key
            and (e.target_namespace, e.target_uri) == (s.target_namespace, s.target_uri)
        ),
        None,
    )


def _target_fields(s: SentSource, *, sha: str, state: EdgeState) -> dict[str, object]:
    return {
        "target_revision": s.revision,
        "target_sha256": sha,
        "state": state,
        "target_revision_now": s.head.revision,
        "target_user_id": s.head.user_id,
    }


def new_state(head: TargetHead, revision: int) -> EdgeState:
    """The state a new link to `revision` of the document `head` heads takes: live when
    that revision holds the live text, else deleted or revised."""
    if head.holds_live_text(revision):
        return "live"
    return "deleted" if head.deleted else "revised"


def _new_edge(s: SentSource, edge_id: str) -> LinkDiff:
    """A link the stored edges do not hold: live when the named revision holds the live
    text, else revised (or deleted) with its part opened at once (`new_state`)."""
    address = {
        "edge_id": edge_id,
        "kind": "derived_from",
        "declared_by": "field",
        "target_namespace": s.target_namespace,
        "target_uri": s.target_uri,
        "target_key": s.target_key,
    }
    state = new_state(s.head, s.revision)
    if state == "live":
        return LinkDiff(
            (EdgeWrite(None, address | _target_fields(s, sha=s.head.content_sha256, state="live")),)
        )
    part = _part(edge_id, state, s.revision, s.head.revision, 0)
    return LinkDiff((EdgeWrite(None, address | _target_fields(s, sha="", state=state)),), (part,))


def _sent_again(e: EdgeFacts, s: SentSource, open_parts: Collection[str]) -> LinkDiff:
    """A sent source the page already links: the same revision carries the edge (observed
    against the head), the live text rebuilds it (its open part closes `rebuilt`), any
    other revision re-targets it (revised, a new part)."""
    if s.revision == e.target_revision:
        return observe_all([e], {e.edge_id: s.head})
    if s.head.holds_live_text(s.revision):
        fields = _target_fields(s, sha=s.head.content_sha256, state="live")
        rebuilt = (e.edge_id,) if e.edge_id in open_parts else ()
        return LinkDiff((EdgeWrite(e, fields),), close={"rebuilt": rebuilt})
    part = _part(e.edge_id, "revised", s.revision, s.head.revision, e.row_version)
    return LinkDiff((EdgeWrite(e, _target_fields(s, sha="", state="revised")),), (part,))


def plan_derived(
    current: Sequence[EdgeFacts],
    sent: Sequence[SentSource],
    open_parts: Collection[str],
    *,
    new_id: Callable[[], str],
) -> LinkDiff:
    """A write that sent `derived_from`: `current` holds the page's live derived_from
    edges, `open_parts` the edge ids with an open part on its source mark. Each sent
    source is matched to a current edge by key and exact address; every current edge no
    sent source matches ends (a gone one matches nothing), its open part closing
    `source_dropped`."""
    diff = LinkDiff()
    matched: set[str] = set()
    for s in sent:
        e = _matching(current, s)
        if e is None:
            diff += _new_edge(s, new_id())
            continue
        matched.add(e.edge_id)
        diff += _sent_again(e, s, open_parts)
    dropped = [e for e in current if e.edge_id not in matched]
    ended = tuple(EdgeWrite(e, {}, end=True) for e in dropped)
    closed = tuple(e.edge_id for e in dropped if e.edge_id in open_parts)
    return diff + LinkDiff(ended, close={"source_dropped": closed})


@dataclass(frozen=True)
class ResolvedFacts:
    """One replaces target a declarer names, checked: its address and its writer."""

    target_namespace: str
    target_uri: str
    target_key: int
    target_user_id: str


@dataclass(frozen=True)
class LinkWarning:
    """A frontmatter replaces entry that was stored but not linked."""

    code: LinkWarningCode
    key: LinkKey  # the frontmatter key that declared it
    declared: str  # the entry as written; '' for limit_exceeded
    # bad_syntax: why; limit_exceeded: the count; replaces_unknown: '' or UNVERIFIED
    detail: str = ""


def decode_link_warnings(text: str) -> list[LinkWarning]:
    """The warnings a parse record stores, leaving out an entry whose code or key this
    build does not know (a newer build's), so a stored record never fails a read."""
    codes, keys = get_args(LinkWarningCode), get_args(LinkKey)
    return [
        LinkWarning(**w)
        for w in json.loads(text or "[]")
        if w.get("code") in codes and w.get("key") in keys
    ]


def _replaces_edge(r: ResolvedFacts, declared_by: DeclaredBy, edge_id: str) -> dict[str, object]:
    return {
        "edge_id": edge_id,
        "kind": "replaces",
        "declared_by": declared_by,
        "target_namespace": r.target_namespace,
        "target_uri": r.target_uri,
        "target_key": r.target_key,
        "target_user_id": r.target_user_id,
        "state": "live",
    }


def stored_facts(e: EdgeFacts) -> ResolvedFacts:
    return ResolvedFacts(e.target_namespace, e.target_uri, e.target_key, e.target_user_id)


def plan_replaces(
    current: Sequence[EdgeFacts],
    *,
    field: Sequence[ResolvedFacts] | None,
    frontmatter: Sequence[ResolvedFacts] | None,
    new_id: Callable[[], str],
) -> LinkDiff:
    """The replaces edges of one document: `current` its live replaces edges, `field` and
    `frontmatter` what each declarer names now (None keeps that declarer's stored
    edges). The desired set is both, by address; an address the field names is
    field-declared, so a frontmatter removal never ends a link the field still names.
    A new address is a new live edge, a stored one no declarer names ends, and a kept one
    whose declarer changed takes a new version."""
    desired: dict[tuple[str, str], tuple[ResolvedFacts, DeclaredBy]] = {}
    kept = {"field": field is None, "frontmatter": frontmatter is None}
    for e in current:
        if e.target_key and kept[e.declared_by]:
            desired[(e.target_namespace, e.target_uri)] = (stored_facts(e), e.declared_by)
    for r in frontmatter or ():
        at = (r.target_namespace, r.target_uri)
        if at not in desired or desired[at][1] != "field":
            desired[at] = (r, "frontmatter")
    for r in field or ():
        desired[(r.target_namespace, r.target_uri)] = (r, "field")
    writes: list[EdgeWrite] = []
    stored: set[tuple[str, str]] = set()
    for e in current:
        at = (e.target_namespace, e.target_uri)
        if not e.target_key or at not in desired or at in stored:
            writes.append(EdgeWrite(e, {}, end=True))
            continue
        stored.add(at)
        if desired[at][1] != e.declared_by:
            writes.append(EdgeWrite(e, {"declared_by": desired[at][1]}))
    for at, (r, declared_by) in desired.items():
        if at not in stored:
            writes.append(EdgeWrite(None, _replaces_edge(r, declared_by, new_id())))
    return LinkDiff(tuple(writes))


def end_all(current: Sequence[EdgeFacts]) -> LinkDiff:
    """Every edge of `current` ended: a deleted document replaces nothing."""
    return LinkDiff(tuple(EdgeWrite(e, {}, end=True) for e in current))


def ended(
    current: Sequence[EdgeFacts],
    *,
    sources: Collection[tuple[str, str]] | None,
    field: Collection[tuple[str, str]] | None,
    frontmatter: Collection[tuple[str, str]],
) -> list[EdgeFacts]:
    """The live edges of `current` that still name a document and that a write of the
    page ends, by address: a derived_from edge whose source the sent `sources` leave out
    (`plan_derived`), and a replaces edge whose target neither the text's `frontmatter`
    nor the `field` names, or, when the field was not sent (None), one the field did not
    declare (`plan_replaces`). `sources` None: none sent, which keeps them."""

    def ends(e: EdgeFacts) -> bool:
        at = (e.target_namespace, e.target_uri)
        if e.kind == "derived_from":
            return sources is not None and at not in sources
        if at in frontmatter:
            return False
        return at not in field if field is not None else e.declared_by != "field"

    return [e for e in current if e.target_key and ends(e)]


def _repository_path(raw: str, repo_path: str) -> str:
    """A path a repository document names, from the repository root: '/x' from the root,
    any other relative to the document's own directory; '' when it leaves the
    repository."""
    base = "" if raw.startswith("/") else posixpath.dirname(repo_path)
    path = posixpath.normpath(posixpath.join(base, raw.lstrip("/")))
    return "" if path in (".", "..") or path.startswith("../") else path


def parse_address(
    raw: str, *, namespace: str, source_uri: str, repo: str, repo_path: str
) -> tuple[str, str] | str:
    """A replaces entry as (namespace, source_uri), or why it is not a document address.
    Forms, first match wins: `knowledge:<namespace>/<source_uri>`; in a repository's own
    document (`repo` set), an absolute `repo-doc:` address, a path from the repository
    root (`/x`) or one relative to the document's directory; any other text is an address
    in the declaring document's namespace. Naming the declaring document is refused."""
    text = raw.strip(" \t\n\r\f\v")
    if not text:
        return "empty"
    at = _address_of(text, namespace=namespace, repo=repo, repo_path=repo_path)
    if isinstance(at, str):
        return at
    return "names this document" if at == (namespace, source_uri) else at


def _address_of(text: str, *, namespace: str, repo: str, repo_path: str) -> tuple[str, str] | str:
    if text.startswith(KNOWLEDGE_PREFIX):
        ns, _, uri = text.removeprefix(KNOWLEDGE_PREFIX).partition("/")
        try:
            valid = validate_namespace_name(ns) == ns
        except ValueError:
            valid = False
        if not valid:
            return "not a namespace"
        return (ns, uri) if uri else "no address after the namespace"
    if not repo or text.startswith("repo-doc:"):
        return (namespace, text)
    path = _repository_path(text, repo_path)
    return (namespace, repo_documents.address(repo, path)) if path else "leaves the repository"


def opener(parts: Sequence[marks.PartChange]) -> marks.PartChange | None:
    """The change that opens a new source episode: the first that is not a return (a
    return never opens one)."""
    ordered = marks.opening_order([p for p in parts if p.state != "returned"], {})
    return ordered[0] if ordered else None


def display(namespace: str, source_uri: str, page_namespace: str) -> str:
    """A source's address as a page's note names it: with its namespace when it is not
    the page's."""
    return source_uri if namespace == page_namespace else f"{namespace}/{source_uri}"


def served_state(edge: EdgeFacts) -> EdgeState:
    """What a reader is told an edge is: gone once scrubbed, else as stored."""
    return "gone" if edge.target_key == 0 else edge.state


def built_from_state(open_states: Collection[str], *, has_sources: bool) -> SourceState | None:
    """`freshness.source` of a document built from others: missing when an open source
    part is deleted or gone, changed when one is revised or returned, unchanged when none
    is open; None for a document built from nothing."""
    if not has_sources and not open_states:
        return None
    if _MISSING & set(open_states):
        return "missing"
    return "changed" if open_states else "unchanged"
