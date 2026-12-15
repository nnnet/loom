"""The write side of document links: every edge version and every source-mark version.

`plan_links` plans the edges and the source mark of the documents a write wave holds,
read again under their claims: the sources a write sends, the documents its field and
its frontmatter replace, the end of a deleted document's edges. A document's rests_on
edges are left as they are, except that a delete ends them, an identity move carries
them, and a revision whose frontmatter no longer has a `decisions` key ends them and
closes its decision mark's parts. The caller's one `write_plans` inserts them with the
wave's anchors and code marks. `write_effects` composes the effects on other documents
(the pages built from a source that changed, a document a new replaces edge names, the
replaces of a document no longer live, an edge whose reverse row is missing) and writes
them in claim waves of their own; what it cannot take now goes to the reconcile as focus
items. This module never inserts: every row lands through `mark_writes.write_wave`, so
two effects on one document compose into one version.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Literal

from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now_ms
from server.knowledge.api.models_anchors import MarkRef
from server.knowledge.app import link_targets, mark_refs, mark_writes
from server.knowledge.app.link_targets import LinkPlan
from server.knowledge.app.mark_writes import WavePlan
from server.knowledge.domain import document_links as rules
from server.knowledge.domain import marks
from server.knowledge.domain.document_links import (
    EdgeFacts,
    EdgeWrite,
    LinkDiff,
    LinkWarning,
    SentSource,
    TargetHead,
)
from server.knowledge.domain.marks import ClientChannel, Close, CloseHow, Mark, PartChange
from server.knowledge.domain.sections import DOCUMENT_KEY
from server.knowledge.store import document_links, document_marks
from server.knowledge.store.document_links import BOTH_KINDS, RESTS_ON, LinkRow
from server.knowledge.store.document_marks import DocIdentity
from server.knowledge.store.documents import DocumentRow

log = logging.getLogger("loom.knowledge.link_effects")

DocKey = tuple[str, str]  # (namespace, source_uri)
# The documents past this bound become reconcile focus items.
# not a setting: documents outside a route's wave its effects write inline, one claim wave
INLINE_DOCS_MAX = 100
EFFECT_WAVE_MAX = 100  # not a setting: documents one effects wave claims together
UNREADABLE = "source:unreadable"
UNAVAILABLE = "source:unavailable"
# What a write over a deleted document does to the derived_from edges its delete left
# live and inert: a restore observes them again ("revive"), a move ended them when it
# carried the moved page's own ("ended"), and any other write ends them ("end"): a new
# document names only the sources it sends.
InertEdges = Literal["end", "revive", "ended"]


@dataclass(frozen=True)
class LinkOutcome:
    """What a write answers of its source mark: the parts it closed and the mark open
    after it (parts named by edge id until `named`)."""

    marks_cleared: list[MarkRef] = field(default_factory=list)
    marks_open: list[MarkRef] = field(default_factory=list)
    changed: bool = False  # an edge or a source part changed
    link_warnings: list[LinkWarning] = field(default_factory=list)  # frontmatter replaces


Links = tuple[tuple[str, str], ...]  # a parse's frontmatter (key, entry) pairs


@dataclass(frozen=True)
class LinkItem:
    """One held document's write, as `plan_links` sees it."""

    key: DocKey
    prior: DocumentRow | None
    row: DocumentRow | None  # None for a delete
    links: LinkPlan | None  # the write's resolved derived_from and replaces; None: not sent
    actor: str
    channel: ClientChannel
    inert_edges: InertEdges = "end"
    fm_links: Links | None = None  # the parse's frontmatter replaces; None: not parsed
    previous_fm_links: Links | None = None  # the previous parse record's
    # the previous record an older parse version wrote, whose build may have left
    # frontmatter edges the text no longer names: the edges are read again
    older_record: bool = False
    # the parse has no `decisions` key while the previous record had one: its rests_on
    # edges end and its decision mark's parts close
    drops_decisions: bool = False

    @property
    def _over_deleted(self) -> bool:
        return (
            self.row is not None and self.prior is not None and self.prior.superseded_at is not None
        )

    @property
    def revived(self) -> bool:
        """A restore: the edges its delete left inert are observed again."""
        return self._over_deleted and self.inert_edges == "revive"

    def sent(self) -> list[SentSource] | None:
        """The sources the write names; None: its edges stay as they are. A write over a
        deleted document that sent none names none, so the edges the delete left end."""
        if self.links is not None and self.links.derived_from is not None:
            return [s.sent() for s in self.links.derived_from]
        return [] if self._over_deleted and self.inert_edges == "end" else None

    @property
    def identity_moved(self) -> bool:
        """The published row's identity tuple is not the prior's: its edges take it."""
        return (
            self.row is not None
            and self.prior is not None
            and _identity(self.prior) != _identity(self.row)
        )

    @property
    def quick(self) -> bool:
        """Nothing to plan, nothing to read: most writes. A delete is never quick: its
        replaces edges end."""
        return (
            self.row is not None
            and self.links is None
            and self.sent() is None
            and not self.fm_links
            and not self.previous_fm_links
            and not self.older_record
            and not self.drops_decisions
            and not self.revived
            and not self.identity_moved
        )


@dataclass(frozen=True)
class ObserveEdges:
    """A source changed: observe these derived_from edges of the document again."""

    edge_ids: frozenset[str]
    heads: Mapping[str, TargetHead | None]  # edge id -> its source's new head; absent: read


@dataclass(frozen=True)
class ReindexEdges:
    """These live edges have no reverse row: a new version with no other change, which
    the view mirrors."""

    edge_ids: frozenset[str]


@dataclass(frozen=True)
class CloseReplaced:
    """A live replaces edge names this document: every open mark of it closes."""

    edge_id: str
    close: Close


@dataclass(frozen=True)
class EndReplaces:
    """The document that declares these replaces edges is no longer live, or their target
    no longer exists: they end."""

    edge_ids: frozenset[str]


Effect = ObserveEdges | ReindexEdges | CloseReplaced | EndReplaces


@dataclass(frozen=True)
class EffectsResult:
    left: int = 0  # documents past the inline limit, queued as reconcile focus items
    busy: int = 0  # documents another holder kept, queued the same way
    written: int = 0  # documents whose wave plan wrote a row
    raised: int = 0  # source parts raised or advanced
    closed: int = 0  # mark parts closed `replaced`


def _identity(row: DocumentRow) -> DocIdentity:
    return DocIdentity(row.agent, row.user_id, row.session_id)


def _new_edge_id() -> str:
    return str(uuid.uuid4())


@dataclass
class LinkWave:
    """One wave's edges and source marks, read once and planned in memory."""

    org: str
    at: datetime
    edges: dict[DocKey, dict[str, LinkRow]] = field(default_factory=dict)  # edge id -> newest
    marks: dict[DocKey, Mark] = field(default_factory=dict)  # the source mark, as planned
    read: dict[DocKey, Mark] = field(default_factory=dict)  # the open source mark as read
    closed: list[tuple[DocKey, Mark]] = field(default_factory=list)  # closed, then reopened
    code_marks: dict[DocKey, list[Mark]] = field(default_factory=dict)  # open code marks read
    code_closed: dict[DocKey, list[tuple[Mark, Mark]]] = field(default_factory=dict)
    # the decision mark as planned, and the open one as read
    decision_marks: dict[DocKey, Mark] = field(default_factory=dict)
    decision_read: dict[DocKey, Mark] = field(default_factory=dict)
    identities: dict[DocKey, DocIdentity] = field(default_factory=dict)
    actors: dict[DocKey, str] = field(default_factory=dict)
    touched_edges: dict[DocKey, set[str]] = field(default_factory=lambda: defaultdict(set))
    touched_marks: set[DocKey] = field(default_factory=set)
    outcomes: dict[DocKey, LinkOutcome] = field(default_factory=dict)
    # what this wave's new replaces edges do to the documents they name
    effects: dict[DocKey, list[Effect]] = field(default_factory=lambda: defaultdict(list))

    async def load(
        self, docs: Collection[DocKey], open_marks: Mapping[DocKey, Sequence[Mark]] | None = None
    ) -> None:
        """The live edges and the open marks of `docs` not loaded yet: one statement each,
        with no marks read when the caller holds them (`open_marks`, every open mark of
        each document); a document whose marks are read here takes its identity from the
        first row read."""
        new = sorted(set(docs) - set(self.edges))
        if not new:
            return
        kinds = (*BOTH_KINDS, *RESTS_ON)
        if open_marks is None:
            rows, open_rows = await asyncio.gather(
                document_links.of_documents(self.org, new, kinds=kinds),
                document_marks.open_rows_of_documents(self.org, new),
            )
            for row in [*rows, *open_rows]:
                key = (row["namespace"], row["source_uri"])
                self.identities.setdefault(key, document_marks.identity_of(row))
            held = [
                ((o["namespace"], o["source_uri"]), document_marks.mark_of(o)) for o in open_rows
            ]
        else:
            rows = await document_links.of_documents(self.org, new, kinds=kinds)
            held = [(k, m) for k in new for m in open_marks.get(k, ())]
        for k in new:
            self.edges[k] = {}
        for r in rows:
            self.edges[(r["namespace"], r["source_uri"])][r["edge_id"]] = r
        for key, m in held:
            if m.cause == "source" and m.section_key == DOCUMENT_KEY:
                self.marks[key] = self.read[key] = m
            elif m.cause == "decision":
                self.decision_marks[key] = self.decision_read[key] = m
            else:
                self.code_marks.setdefault(key, []).append(m)

    def live(self, key: DocKey, kind: rules.Kind) -> list[EdgeFacts]:
        return [
            document_links.facts(r)
            for r in self.edges.get(key, {}).values()
            if r["tombstoned_at"] is None and r["kind"] == kind
        ]

    def close_every_mark(self, key: DocKey, close: Close) -> int:
        """Close every open mark of `key`, its source, decision and code marks; the parts
        closed."""
        closed = 0
        if (d := self.decision_marks.get(key)) is not None and d.open:
            keys = {p["key"] for p in marks.open_parts(d)}
            closed += len(keys)
            self.close_decisions(key, {close.how: keys}, close)
        m = self.marks.get(key)
        if m is not None and m.open:
            after = marks.close_parts(m, {p["key"] for p in marks.open_parts(m)}, close)
            if after is not None:
                closed += len(marks.open_parts(m))
                self.actors[key] = close.by
                self._set_mark(key, after)
        for before in self.code_marks.pop(key, []):
            after = marks.close_parts(before, {p["key"] for p in marks.open_parts(before)}, close)
            if after is not None:
                closed += len(marks.open_parts(before))
                self.actors[key] = close.by
                self.code_closed.setdefault(key, []).append((before, after))
        return closed

    def close_decisions(
        self, key: DocKey, closes: Mapping[CloseHow, Collection[str]], close: Close
    ) -> None:
        """Close the open parts of `key`'s decision mark each how names, as `close` with
        that how; the mark closes with its last part."""
        m = self.decision_marks.get(key)
        for how, keys in sorted(closes.items()):
            if m is not None and m.open and keys:
                if (after := marks.close_parts(m, keys, replace(close, how=how))) is not None:
                    m = self.decision_marks[key] = after
                    self.actors[key] = close.by

    def _decision_transition(self, key: DocKey) -> list[tuple[Mark | None, Mark]]:
        """The decision mark version this wave writes for `key`, with the open version
        read; none when the wave left it as read."""
        read, planned = self.decision_read.get(key), self.decision_marks.get(key)
        return [] if planned is None or planned is read else [(read, planned)]

    def open_parts(self, key: DocKey) -> set[str]:
        m = self.marks.get(key)
        return {p["key"] for p in marks.open_parts(m)} if m is not None and m.open else set()

    def compose(self, key: DocKey, diff: LinkDiff, *, actor: str, close: Close) -> None:
        """Apply `diff` to the state the wave holds for `key`: its edge versions, then the
        source parts it raises, then those it closes."""
        if diff.empty():
            return
        self.actors[key] = actor
        for w in diff.writes:
            self._write_edge(key, w, actor)
        if diff.raise_parts:
            self._raise(key, diff.raise_parts)
        for how, ids in sorted(diff.close.items()):
            m = self.marks.get(key)
            if ids and m is not None and m.open:
                if (closed := marks.close_parts(m, ids, replace(close, how=how))) is not None:
                    self._set_mark(key, closed)

    def _write_edge(self, key: DocKey, w: EdgeWrite, actor: str) -> None:
        identity = self.identities[key]
        fields = dict(w.fields) | identity._asdict() | {"actor": actor}
        if w.end:
            fields["tombstoned_at"] = self.at
        if w.prior is None:
            row = document_links.link_row(
                org=self.org, namespace=key[0], source_uri=key[1], **fields
            )
        else:
            row = document_links.link_row(self.edges[key][w.prior.edge_id], **fields)
        self.edges[key][row["edge_id"]] = row
        self.touched_edges[key].add(row["edge_id"])

    def _raise(self, key: DocKey, changes: Sequence[PartChange]) -> None:
        current = self.marks.get(key)
        opener = rules.opener(changes)
        mark_id = (
            marks.episode_id(
                self.org, *key, DOCUMENT_KEY, rules.SOURCE_CAUSE, marks.opened_by(opener)
            )
            if opener is not None
            else ""
        )
        raised = marks.raise_parts(
            current if current is not None and current.open else None,
            marks.opening_order(changes, {}),
            namespace=key[0],
            source_uri=key[1],
            cause=rules.SOURCE_CAUSE,
            section_key=DOCUMENT_KEY,
            section_path=(),
            section_sha256="",
            at=self.at,
            mark_id=mark_id,
        )
        if raised is not None:
            self._set_mark(key, raised)

    def _set_mark(self, key: DocKey, new: Mark) -> None:
        current = self.marks.get(key)
        if current is not None and current.mark_id != new.mark_id and key in self.touched_marks:
            self.closed.append((key, current))  # a new episode after one this wave closed
        self.marks[key] = new
        self.touched_marks.add(key)

    def transitions(self, key: DocKey) -> list[tuple[Mark | None, Mark]]:
        """The source mark versions this wave writes for `key`, each with the open version
        read (None for a new episode)."""
        read = self.read.get(key)
        planned = [m for k, m in self.closed if k == key]
        if key in self.touched_marks:
            planned.append(self.marks[key])
        return [
            (read if read is not None and read.mark_id == m.mark_id else None, m) for m in planned
        ]

    def outcome(self, key: DocKey, *, changed: bool) -> LinkOutcome:
        """The source and decision marks the wave settled for `key` and left open."""
        before = [m for m in (self.read.get(key), self.decision_read.get(key)) if m is not None]
        changes = [*self.transitions(key), *self._decision_transition(key)]
        cleared, still = mark_refs.settled(before, changes, [])
        return LinkOutcome(cleared, still, changed)

    def to_plan(self) -> WavePlan:
        """Each touched mark's versions and each touched edge's newest row, once."""
        plan = WavePlan()
        keys = set(self.touched_edges) | self.touched_marks | set(self.code_closed)
        for key in sorted(keys | set(self.decision_marks)):
            plan.links += [self.edges[key][eid] for eid in sorted(self.touched_edges.get(key, ()))]
            changes = [
                *self.transitions(key),
                *self._decision_transition(key),
                *self.code_closed.get(key, []),
            ]
            for before, after in changes:
                plan.marks.add(
                    self.org,
                    self.identities[key],
                    before=before,
                    after=after,
                    actor=self.actors[key],
                )
        return plan


def _rebuild_close(item: LinkItem, at: datetime) -> Close:
    return Close(
        how="rebuilt",
        by=item.actor,
        by_kind=marks.actor_kind(item.actor),
        channel=item.channel,
        at=at,
        revision=item.row.revision if item.row is not None else 0,
    )


def _derived_diff(
    wave: LinkWave, item: LinkItem, heads: Mapping[link_targets.Address, TargetHead]
) -> LinkDiff:
    """What one held write does to its derived_from edges: its sent list, or a restore's
    observation."""
    current = wave.live(item.key, "derived_from")
    if (sent := item.sent()) is not None:
        return rules.plan_derived(current, sent, wave.open_parts(item.key), new_id=_new_edge_id)
    if item.revived:
        return rules.observe_all(
            current, {e.edge_id: heads.get((e.target_namespace, e.target_uri)) for e in current}
        )
    return LinkDiff()


def _replaces_diff(
    wave: LinkWave, item: LinkItem, frontmatter: list[rules.ResolvedFacts] | None
) -> LinkDiff:
    """What one held write does to its replaces edges: a delete ends them all; the
    field it sent and its frontmatter decide them together, so the field wins a tie."""
    current = wave.live(item.key, "replaces")
    if item.row is None:
        return rules.end_all(current)
    sent = item.links.replaces if item.links is not None else None
    if sent is None and frontmatter is None:
        return LinkDiff()
    field_facts = [t.facts() for t in sent] if sent is not None else None
    return rules.plan_replaces(
        current, field=field_facts, frontmatter=frontmatter, new_id=_new_edge_id
    )


def _item_diff(
    wave: LinkWave,
    item: LinkItem,
    heads: Mapping[link_targets.Address, TargetHead],
    frontmatter: list[rules.ResolvedFacts] | None,
) -> LinkDiff:
    """What one held write does to its own edges, and the identity its live edges take. A
    delete, or a revision whose frontmatter dropped its `decisions` key, ends its rests_on
    edges; any other write leaves them to the build that links them."""
    diff = _derived_diff(wave, item, heads) + _replaces_diff(wave, item, frontmatter)
    if item.row is None or item.drops_decisions:
        diff += rules.end_all(wave.live(item.key, "rests_on"))
    if item.identity_moved:
        written = {w.prior.edge_id for w in diff.writes if w.prior is not None}
        diff += LinkDiff(
            tuple(EdgeWrite(e, {}) for e in _all_live(wave, item.key) if e.edge_id not in written)
        )
    return diff


def _replaced_close(item: LinkItem, edge_id: str, at: datetime) -> Close:
    """How a replaced document's marks close: in the replacer's writer's name, naming the
    edge (never an address)."""
    return Close(
        how="replaced",
        by=item.actor,
        by_kind=marks.actor_kind(item.actor),
        channel=item.channel,
        at=at,
        replaced_edge=edge_id,
    )


async def _frontmatter(wave: LinkWave, held: Sequence[LinkItem]) -> link_targets.FrontmatterTargets:
    """The frontmatter replaces of the held items a parse read."""
    declared = [
        link_targets.Declared(i.key, i.row.tags, i.fm_links)
        for i in held
        if i.row is not None and i.fm_links is not None
    ]
    if not declared:
        return link_targets.FrontmatterTargets({}, {})
    stored = {d.key: wave.live(d.key, "replaces") for d in declared}
    return await link_targets.frontmatter_targets(wave.org, declared, stored)


async def plan_links(
    wave: LinkWave, items: Sequence[LinkItem], open_marks: Mapping[DocKey, Sequence[Mark]]
) -> None:
    """Plan the edges and source marks of `items`, documents the caller holds, whose open
    marks it read (`open_marks`): one read of their edges, one heads read for restored
    documents and one per namespace their frontmatter replaces name, then the pure diffs,
    composed into `wave` with each item's outcome; each new replaces edge adds the close
    of its target's marks to `wave.effects`. A document a live document replaces records
    its sources and raises no source part, read only for the items whose diff raises one.
    Inserts nothing; most writes read nothing."""
    held = [i for i in items if not i.quick]
    if not held:
        return
    with sequential_reads():
        await wave.load([i.key for i in held], open_marks)
        revived = {
            (e.target_namespace, e.target_uri)
            for i in held
            if i.revived and i.sent() is None
            for e in wave.live(i.key, "derived_from")
            if e.target_key
        }
        heads = await link_targets.heads(wave.org, revived) if revived else {}
        fm = await _frontmatter(wave, held)
        planned = [(i, _item_diff(wave, i, heads, fm.resolved.get(i.key))) for i in held]
        raising = [i.key for i, diff in planned if diff.raise_parts]
        replaced = await document_links.replaced(wave.org, raising) if raising else set()
    for item, diff in planned:
        row = item.row or item.prior
        assert row is not None  # a held item names a stored or deleted document
        wave.identities[item.key] = _identity(row)
        if item.key in replaced:
            diff = replace(diff, raise_parts=())
        close = _rebuild_close(item, wave.at)
        wave.compose(item.key, diff, actor=item.actor, close=close)
        if item.drops_decisions and (d := wave.decision_marks.get(item.key)) is not None:
            dropped = {p["key"] for p in marks.open_parts(d)}
            wave.close_decisions(item.key, {"decision_dropped": dropped}, close)
        for edge_id, target in diff.newly_replaced():
            wave.effects[target].append(
                CloseReplaced(edge_id, _replaced_close(item, edge_id, wave.at))
            )
        if item.row is not None:  # a delete's marks are anchoring's to close
            outcome = wave.outcome(item.key, changed=not diff.empty())
            wave.outcomes[item.key] = replace(outcome, link_warnings=fm.warnings.get(item.key, []))


def source_changed(prior: DocumentRow | None, row: DocumentRow | None) -> bool:
    """Whether the pages built from a document must be observed: it went or came back,
    or it has a new live revision, which `observe` compares with the title and text each
    page used. The prior row's hash is no guide: a title edit (`knowledge.update_metadata`)
    changes it and keeps the revision. A first write of an address changes nothing: no
    edge names an address that never held a document (`link_targets.resolve`)."""
    if prior is None:
        return False
    was = prior.superseded_at is None
    now = row is not None and row.superseded_at is None
    if was != now:
        return True
    return now and row is not None and row.revision != prior.revision


def _new_head(item: LinkItem) -> TargetHead:
    if item.row is not None:
        r = item.row
        return TargetHead(r.revision, r.content_sha256, r.user_id, r.superseded_at is not None)
    assert item.prior is not None
    p = item.prior
    return TargetHead(p.revision, p.content_sha256, p.user_id, True)


async def source_changes(org: str, items: Sequence[LinkItem]) -> dict[DocKey, list[Effect]]:
    """The pages built from every item with a new revision or that went or came back: one
    reverse read for all of them, grouped by page, each with the source's new head."""
    changed = {i.key: _new_head(i) for i in items if source_changed(i.prior, i.row)}
    if not changed:
        return {}
    edges = await document_links.naming(
        org, list(changed), kind="derived_from", limit=document_links.NAMING_MAX
    )
    out: dict[DocKey, list[Effect]] = defaultdict(list)
    for e in edges:
        head = changed[(e["target_namespace"], e["target_uri"])]
        out[(e["namespace"], e["source_uri"])].append(
            ObserveEdges(frozenset({e["edge_id"]}), {e["edge_id"]: head})
        )
    return dict(out)


def _all_live(wave: LinkWave, key: DocKey) -> list[EdgeFacts]:
    return [
        *wave.live(key, "derived_from"),
        *wave.live(key, "replaces"),
        *wave.live(key, "rests_on"),
    ]


def _effect_diff(
    wave: LinkWave,
    key: DocKey,
    effect: ObserveEdges | ReindexEdges | EndReplaces,
    heads: Mapping[link_targets.Address, TargetHead],
) -> LinkDiff:
    """One edge effect on the state the wave holds for `key`."""
    edges = [e for e in _all_live(wave, key) if e.edge_id in effect.edge_ids]
    if isinstance(effect, ReindexEdges):
        return LinkDiff(tuple(EdgeWrite(e, {}) for e in edges))
    if isinstance(effect, EndReplaces):
        return rules.end_all([e for e in edges if e.kind == "replaces"])
    by_edge = {
        e.edge_id: effect.heads[e.edge_id]
        if e.edge_id in effect.heads
        else heads.get((e.target_namespace, e.target_uri))
        for e in edges
        if e.kind == "derived_from"
    }
    return rules.observe_all([e for e in edges if e.kind == "derived_from"], by_edge)


def _unread_targets(
    wave: LinkWave, effects: Mapping[DocKey, Sequence[Effect]]
) -> set[link_targets.Address]:
    """The sources an ObserveEdges names without a head."""
    return {
        (e.target_namespace, e.target_uri)
        for key, group in effects.items()
        for eff in group
        if isinstance(eff, ObserveEdges)
        for e in wave.live(key, "derived_from")
        if e.edge_id in eff.edge_ids and e.edge_id not in eff.heads and e.target_key
    }


@dataclass(frozen=True)
class _Standing:
    """What decides whether an effect applies to a wave's documents: which are live, which
    a live replaces edge names, and the ids of those edges."""

    live: set[DocKey]
    replaced: set[DocKey]
    replacing: set[str]

    def observes(self, d: DocKey) -> bool:
        """A page's sources are observed only while it is live and replaced by none."""
        return d in self.live and d not in self.replaced

    def closes(self, d: DocKey, edge_id: str) -> bool:
        """A replaced document's marks close while it is live and the edge still names it."""
        return d in self.live and edge_id in self.replacing


async def _standing(
    org: str, docs: list[DocKey], effects: Mapping[DocKey, Sequence[Effect]]
) -> _Standing:
    """Liveness of `docs`, and the replaces edges naming them when an effect asks."""
    live = set(await link_targets.document_heads(org, docs))
    asks = any(isinstance(e, ObserveEdges | CloseReplaced) for d in docs for e in effects[d])
    edges = (
        await document_links.naming(org, docs, kind="replaces", limit=document_links.NAMING_MAX)
        if asks
        else []
    )
    named = {(e["target_namespace"], e["target_uri"]) for e in edges}
    return _Standing(live, named, {e["edge_id"] for e in edges})


@dataclass
class _Tally:
    written: int = 0
    raised: int = 0
    closed: int = 0


async def _effects_plan(
    org: str,
    docs: list[DocKey],
    effects: Mapping[DocKey, Sequence[Effect]],
    actor: str,
    tally: _Tally,
) -> WavePlan:
    """One claimed wave of `write_effects`: read once, every effect composed. An
    observation of a page that is not live or that a live document replaces is skipped
    (its edges wait, inert); a replaced document's marks close only while it is live and
    the edge still names it."""
    wave = LinkWave(org, naive_utc_now_ms())
    await wave.load(docs)
    mine = {d: effects[d] for d in docs}
    standing = await _standing(org, docs, mine)
    unread = _unread_targets(wave, mine)
    heads = await link_targets.heads(org, unread) if unread else {}
    close = Close(
        how="rebuilt", by=actor, by_kind=marks.actor_kind(actor), channel="worker", at=wave.at
    )
    for d in docs:
        if d not in wave.identities:
            continue  # neither an edge nor an open mark: nothing to write
        for eff in mine[d]:
            if isinstance(eff, CloseReplaced):
                if standing.closes(d, eff.edge_id):
                    tally.closed += wave.close_every_mark(d, eff.close)
                continue
            if isinstance(eff, ObserveEdges) and not standing.observes(d):
                continue
            wave.compose(d, _effect_diff(wave, d, eff, heads), actor=actor, close=close)
    return wave.to_plan()


async def write_effects(
    org: str,
    effects: Mapping[DocKey, Sequence[Effect]],
    *,
    limit: int | None = INLINE_DOCS_MAX,
    actor: str,
) -> EffectsResult:
    """Write the effects on other documents: the first `limit` (None: all) in claim waves,
    each read once under its claims (a document this task already holds is planned
    without a take); those past the limit and those another holder kept go to the
    reconcile as focus items, which observes them within a pass or two."""
    targets = sorted(effects)
    inline = targets if limit is None else targets[:limit]
    tally = _Tally()

    async def plan(docs: list[DocKey]) -> WavePlan:
        p = await _effects_plan(org, docs, effects, actor, tally)
        written = {(r["namespace"], r["source_uri"]) for r in p.links}
        written |= {(t.after.namespace, t.after.source_uri) for t in p.marks.transitions}
        tally.written += len(written)
        tally.raised += p.marks.raised
        return p

    busy = await mark_writes.for_each_claimed_wave(org, inline, plan, wave_max=EFFECT_WAVE_MAX)
    queued = targets[len(inline) :] + busy
    if queued:
        # the reconcile imports document_effects, which imports this module
        from server.knowledge.app import anchor_reconcile

        log.debug("document links: %d documents queued for the reconcile", len(queued))
        await anchor_reconcile.focus(org, documents=queued)
    return EffectsResult(
        left=len(targets) - len(inline),
        busy=len(busy),
        written=tally.written,
        raised=tally.raised,
        closed=tally.closed,
    )


def _part_name(row: LinkRow | None, readable: set[link_targets.Address]) -> str:
    if row is None or not row["target_key"]:
        return UNAVAILABLE
    target = (row["target_namespace"], row["target_uri"])
    return f"knowledge:{target[0]}/{target[1]}" if target in readable else UNREADABLE


def _with_parts(ref: MarkRef, name: Callable[[str], str]) -> MarkRef:
    if ref.cause == "source":  # a code or a decision ref names no source
        return ref.model_copy(update={"parts": [name(p) for p in ref.parts]})
    return ref


def unnamed(groups: Sequence[tuple[DocKey, Sequence[MarkRef]]]) -> list[list[MarkRef]]:
    """Each group's refs, every source part named `source:unavailable`: what a write
    answers when the naming read failed, which names no source."""
    return [[_with_parts(r, lambda _: UNAVAILABLE) for r in refs] for _, refs in groups]


async def named(
    org: str,
    groups: Sequence[tuple[DocKey, Sequence[MarkRef]]],
    known: Mapping[DocKey, Mapping[str, LinkRow]],
) -> list[list[MarkRef]]:
    """Each group's refs, its source parts named as the caller may know of them: the
    source's address when they read it, else `source:unreadable`, `source:unavailable`
    once it is gone. The edges of a document `known` does not hold are read, every
    version; nothing is read when no ref is a source mark's."""
    wanted = sorted({k for k, refs in groups if any(r.cause == "source" for r in refs)})
    if not wanted:
        return [list(refs) for _, refs in groups]
    rows = {eid: r for k in wanted if k in known for eid, r in known[k].items()}
    missing = [k for k in wanted if k not in known]
    if missing:
        read = await document_links.of_documents(org, missing, include_ended=True)
        rows |= {r["edge_id"]: r for r in read}
    targets = {(r["target_namespace"], r["target_uri"]) for r in rows.values() if r["target_key"]}
    readable = await link_targets.readable(org, targets) if targets else set()

    def name(part: str) -> str:
        return _part_name(rows.get(part), readable)

    return [[_with_parts(r, name) for r in refs] for _, refs in groups]


async def carry_on_move(
    src: DocumentRow, dst: DocumentRow, *, actor: str, at: datetime
) -> tuple[list[LinkRow], dict[str, str]]:
    """knowledge.move: src's live derived_from edges as dst's, under new edge ids and
    dst's identity, every target field and state kept, with an end version of each edge
    dst still holds (a deleted document's there, inert until the move lands on it); and
    old edge id -> new, which the carried source mark's parts take.
    `anchoring.carry_code_state` writes both in its wave; src's own edges stay, inert,
    with the deleted document."""
    here, there = (src.namespace, src.source_uri), (dst.namespace, dst.source_uri)
    with sequential_reads():
        rows = await document_links.of_documents(src.org, [here, there])
    held = [r for r in rows if (r["namespace"], r["source_uri"]) == here]
    ids = {r["edge_id"]: _new_edge_id() for r in held}
    copies = [
        document_links.link_row(
            r,
            namespace=dst.namespace,
            source_uri=dst.source_uri,
            edge_id=ids[r["edge_id"]],
            actor=actor,
            **_identity(dst)._asdict(),
        )
        for r in held
    ]
    ended = [
        document_links.link_row(r, actor=actor, tombstoned_at=at)
        for r in rows
        if (r["namespace"], r["source_uri"]) == there
    ]
    return copies + ended, ids
