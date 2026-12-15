"""The write side of `derived_from`: a write plans its own edges and source mark in its
wave, and the pages built from a source that changed are observed in claim waves of
their own, the ones past the inline limit or kept by another holder left to the
reconcile.

A defect these fail on: a write without `derived_from` that reads the links tables; a
rebuild that leaves its part open or answers no cleared mark; two effects on one page
written as two versions (the second loses the first); an effect on a page that is not
live, or that a live document replaces; more than the inline limit written in the route;
an effect on a page the route holds taken again (ClaimNested), also across its effect
waves; a wave that inserts a table twice or outside its claims; a moved page whose edges
keep the old identity, are read from a replica behind, or sit beside the edges its new
address held; a new document over a deleted page that takes the page's edges; a new
revision whose pages are not observed (a reindex over a title edit); a part named by an
address its reader cannot read, or a failed naming read that fails a stored write; a link
plan that reads the open marks its wave read; a new replaces link that leaves a mark of
its target open, or closes one without naming the link; a deleted document whose replaces
links stay live; a frontmatter link an older build's edit dropped that no later write
ends; a bulk write that claims again a replaced document it holds (in the replacer's wave
or an earlier one), or leaves its marks open; a write of a document a live document
replaces (a restore, an older source revision) that opens a source mark on it."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

import pytest

from server.core import leases
from server.core.ch import sequential_reads_active
from server.knowledge.api.models_anchors import MarkRef
from server.knowledge.app import (
    anchor_reconcile,
    anchoring,
    document_effects,
    link_effects,
    link_targets,
    mark_writes,
    source_claims,
)
from server.knowledge.app.anchoring import AnchorOutcome, RevisionPlan
from server.knowledge.app.document_effects import WriteContext
from server.knowledge.app.link_effects import LinkItem, LinkWave, ObserveEdges
from server.knowledge.app.link_targets import LinkPlan, ResolvedSource
from server.knowledge.app.mark_writes import WavePlan
from server.knowledge.domain import document_links as rules
from server.knowledge.domain import marks
from server.knowledge.domain.document_links import TargetHead
from server.knowledge.domain.marks import Mark
from server.knowledge.domain.sections import DOCUMENT_KEY
from server.knowledge.store import document_anchors, document_links, document_marks, document_parses
from server.knowledge.store.document_links import LinkRow
from server.knowledge.store.document_marks import DocIdentity, DocRow, OpenMarkRow, open_row
from server.knowledge.store.documents import DocumentRow
from tests.unit.source_claims_fake import FakeLeases

ORG, NS = "acme", "docs"
PAGE = (NS, "kb/summary.md")
A, B = "kb/a.md", "kb/b.md"
AT = datetime(2026, 12, 1, 9, 0)


def _doc(uri: str = PAGE[1], *, revision: int = 2, sha: str = "p2", **over: Any) -> DocumentRow:
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": NS,
        "source_uri": uri,
        "doc_id": f"d-{uri}",
        "content": "# Page\n",
        "version": 10,
        "revision": revision,
        "content_sha256": sha,
        "ingested_at": AT,
        "user_id": "ada",
    }
    return DocumentRow(**(fields | over))


def _edge(edge_id: str, uri: str, page: tuple[str, str] = PAGE, **over: Any) -> LinkRow:
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": page[0],
        "source_uri": page[1],
        "kind": "derived_from",
        "edge_id": edge_id,
        "user_id": "ada",
        "target_namespace": NS,
        "target_uri": uri,
        "target_key": rules.target_key(ORG, NS, uri),
        "target_revision": 3,
        "target_sha256": "h3",
        "target_user_id": "-",
        "target_revision_now": 3,
    }
    return document_links.link_row(**(fields | over))


@dataclass(frozen=True)
class _Insert:
    table: str
    rows: int
    held: frozenset[str]  # the source claims held at it


class _Store:
    """The links and marks tables in memory, read by document, with the sources' heads;
    every insert is recorded with the claims held at it, and lands: an edge version
    replaces the edge's, an open-mark version the document's source mark. Source claims
    are taken in memory (`leases`) and documents the reconcile is asked to look at are
    kept (`focused`)."""

    def __init__(self) -> None:
        self.edges: list[LinkRow] = []
        self.marks: dict[tuple[str, str], list[Mark]] = {}
        self.reads: list[str] = []
        self.sequential: list[bool] = []  # whether each edges read was sequential
        self.dead: set[tuple[str, str]] = set()
        self.heads: dict[tuple[str, str], TargetHead] = {}
        self.inserts: list[_Insert] = []
        self.focused: list[tuple[str, str]] = []
        self.leases = FakeLeases()

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async def of_documents(
            org: str, docs: Any, *, include_ended: bool = False, **_: Any
        ) -> list[LinkRow]:
            self.reads.append("edges")
            self.sequential.append(sequential_reads_active())
            wanted = set(docs)
            return [
                e
                for e in self.edges
                if (e["namespace"], e["source_uri"]) in wanted
                and (include_ended or e["tombstoned_at"] is None)
            ]

        async def naming(org: str, targets: Any, *, kind: str, limit: int, **_: Any) -> Any:
            self.reads.append(f"naming {kind}")
            wanted = set(targets)
            live = [e for e in self.edges if e["tombstoned_at"] is None and e["kind"] == kind]
            return [e for e in live if (e["target_namespace"], e["target_uri"]) in wanted][:limit]

        async def open_of_documents(org: str, docs: Any) -> dict[Any, list[Mark]]:
            self.reads.append("marks")
            return {d: self.marks[d] for d in docs if d in self.marks}

        async def open_rows_of_documents(org: str, docs: Any) -> list[OpenMarkRow]:
            self.reads.append("marks")
            whose = DocRow(ORG, DocIdentity("-", "ada", "-"), "human:ada", {}, 1)
            return [open_row(m, whose) for d in docs for m in self.marks.get(d, [])]

        async def records(org: str, ns: str, uris: Any, **_: Any) -> dict[str, Any]:
            return {}  # no parse record: each document's plan reads what it needs

        async def open_key_versions(org: str, keys: Any, **_: Any) -> dict[Any, int]:
            held = {
                (m.namespace, m.source_uri, m.section_key, m.cause): m.version
                for ms in self.marks.values()
                for m in ms
            }
            return {k: held[k] for k in keys if k in held}

        async def document_heads(org: str, docs: Any) -> dict[tuple[str, str], Any]:
            return dict.fromkeys(set(docs) - self.dead)

        async def heads(org: str, targets: Any) -> dict[tuple[str, str], TargetHead]:
            return {t: self.heads[t] for t in targets if t in self.heads}

        async def focus(org: str, *, documents: Any, **_: Any) -> None:
            self.focused += list(documents)

        async def links_in(rows: Any, **_: Any) -> None:
            self._landed(document_links.TABLE, rows)
            for r in rows:
                self.edges = [e for e in self.edges if e["edge_id"] != r["edge_id"]] + [r]

        async def marks_in(table: str, rows: Any, **_: Any) -> None:
            self._landed(table, rows)
            if table == document_marks.OPEN:
                for r in rows:
                    m = document_marks.mark_of(r)
                    self.marks[(m.namespace, m.source_uri)] = [m] if m.open else []

        def rows_in(table: str) -> Callable[..., Awaitable[None]]:
            async def insert(rows: Any, **_: Any) -> None:
                self._landed(table, rows)

            return insert

        monkeypatch.setattr(leases, "holding_all", self.leases.holding_all)
        monkeypatch.setattr(document_links, "of_documents", of_documents)
        monkeypatch.setattr(document_links, "naming", naming)
        monkeypatch.setattr(document_marks, "open_of_documents", open_of_documents)
        monkeypatch.setattr(document_marks, "open_rows_of_documents", open_rows_of_documents)
        monkeypatch.setattr(document_marks, "open_key_versions", open_key_versions)
        monkeypatch.setattr(document_parses, "records", records)
        monkeypatch.setattr(link_targets, "document_heads", document_heads)
        monkeypatch.setattr(link_targets, "heads", heads)
        monkeypatch.setattr(anchor_reconcile, "focus", focus)
        monkeypatch.setattr(document_links, "insert", links_in)
        monkeypatch.setattr(document_marks, "insert", marks_in)
        monkeypatch.setattr(document_anchors, "insert", rows_in("loom.document_anchors"))
        monkeypatch.setattr(document_parses, "insert", rows_in("loom.document_parses"))

    def _landed(self, table: str, rows: Any) -> None:
        if rows:  # a store inserts nothing for no rows
            self.inserts.append(_Insert(table, len(rows), frozenset(self.leases.held)))

    def edge(self, edge_id: str) -> LinkRow:
        (row,) = [e for e in self.edges if e["edge_id"] == edge_id]
        return row

    def source_parts(self, doc: tuple[str, str]) -> list[tuple[str, str]]:
        """(edge id, state) of the open parts of the document's source mark."""
        return [
            (p["key"], p["state"])
            for m in self.marks.get(doc, [])
            if m.cause == "source" and m.open
            for p in marks.open_parts(m)
        ]

    def waves(self) -> list[list[_Insert]]:
        """The inserts grouped by the claims held at them: one group per claim wave."""
        out: dict[frozenset[str], list[_Insert]] = {}
        for i in self.inserts:
            out.setdefault(i.held, []).append(i)
        return list(out.values())


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> _Store:
    s = _Store()
    s.install(monkeypatch)
    return s


def _item(links: LinkPlan | None, *, prior: DocumentRow | None = None) -> LinkItem:
    return LinkItem(
        key=PAGE,
        prior=prior or _doc(),
        row=_doc(revision=3, sha="p3"),
        links=links,
        actor="human:ada",
        channel="cli",
    )


def _source(uri: str, revision: int, head: TargetHead, index: int = 0) -> ResolvedSource:
    return ResolvedSource(index, NS, uri, rules.target_key(ORG, NS, uri), revision, head)


def _source_mark(*edges: LinkRow, now: int = 4, page: tuple[str, str] = PAGE) -> Mark:
    changes = []
    for e in edges:
        o = rules.observe(document_links.facts(e), TargetHead(now, f"h{now}", "-", False))
        assert o.part is not None
        changes.append(o.part)
    out = marks.raise_parts(
        None,
        changes,
        namespace=page[0],
        source_uri=page[1],
        cause="source",
        section_key=DOCUMENT_KEY,
        section_path=(),
        section_sha256="",
        at=AT,
        mark_id="m1",
    )
    assert out is not None
    return out


@pytest.mark.asyncio
async def test_a_write_without_derived_from_reads_nothing(store: _Store) -> None:
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [_item(None)], store.marks)
    assert store.reads == [] and wave.to_plan().links == []


@pytest.mark.asyncio
async def test_a_rebuild_at_the_live_revision_closes_its_part_and_answers_it_cleared(
    store: _Store,
) -> None:
    edge = _edge("e1", A)
    store.edges = [edge]
    store.marks[PAGE] = [_source_mark(edge)]
    head = TargetHead(4, "h4", "-", False)
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [_item(LinkPlan((_source(A, 4, head),)))], store.marks)
    plan = wave.to_plan()
    (row,) = plan.links
    assert (row["edge_id"], row["target_revision"], row["state"]) == ("e1", 4, "live")
    assert (row["actor"], row["user_id"]) == ("human:ada", "ada")
    ((before, after),) = [(t.before, t.after) for t in plan.marks.transitions]
    assert before is not None and after.closed_at is not None
    assert [p["how"] for p in after.parts] == ["rebuilt"]
    outcome = wave.outcomes[PAGE]
    assert outcome.changed and [r.mark_id for r in outcome.marks_cleared] == ["m1"]
    assert outcome.marks_open == []
    assert store.reads == ["edges"]  # no part raised: whether it is replaced is unread


@pytest.mark.asyncio
async def test_an_older_revision_links_with_its_part_open(store: _Store) -> None:
    head = TargetHead(4, "h4", "-", False)
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [_item(LinkPlan((_source(A, 3, head),)))], store.marks)
    plan = wave.to_plan()
    (row,) = plan.links
    assert (row["state"], row["target_revision"], row["target_revision_now"]) == ("revised", 3, 4)
    (t,) = plan.marks.transitions
    assert t.before is None and t.after.cause == "source"
    assert [(p["key"], p["state"]) for p in t.after.parts] == [(row["edge_id"], "revised")]
    assert plan.marks.raised == 1


class _Waves:
    """`for_each_claimed_wave` holding every document but `busy`, each wave's plan kept."""

    def __init__(self, busy: frozenset[tuple[str, str]] = frozenset()) -> None:
        self.busy = busy
        self.waves: list[list[tuple[str, str]]] = []
        self.plans: list[WavePlan] = []
        self.focused: list[tuple[str, str]] = []

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async def for_each(
            org: str,
            docs: Any,
            plan: Callable[[list[tuple[str, str]]], Awaitable[WavePlan]],
            *,
            wave_max: int,
        ) -> list[tuple[str, str]]:
            wanted = sorted(set(docs))
            busy = [d for d in wanted if d in self.busy]
            for i in range(0, len(wanted), wave_max):
                held = [d for d in wanted[i : i + wave_max] if d not in self.busy]
                self.waves.append(held)
                self.plans.append(await plan(held))
            return busy

        async def focus(org: str, *, documents: Any) -> None:
            self.focused += list(documents)

        monkeypatch.setattr(mark_writes, "for_each_claimed_wave", for_each)
        monkeypatch.setattr(anchor_reconcile, "focus", focus)


@pytest.mark.asyncio
async def test_two_effects_on_one_page_compose_into_one_version(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    a, b = _edge("e1", A), _edge("e2", B)
    store.edges = [a, b]
    waves = _Waves()
    waves.install(monkeypatch)
    effects = {
        PAGE: [
            ObserveEdges(frozenset({"e1"}), {"e1": TargetHead(4, "h4", "-", False)}),
            ObserveEdges(frozenset({"e2"}), {"e2": TargetHead(5, "h5", "-", True)}),
        ]
    }
    result = await link_effects.write_effects(ORG, effects, actor=marks.WORKER_ACTOR)
    (plan,) = waves.plans
    assert {(r["edge_id"], r["state"]) for r in plan.links} == {
        ("e1", "revised"),
        ("e2", "deleted"),
    }
    (t,) = plan.marks.transitions
    assert sorted((p["key"], p["state"]) for p in t.after.parts) == [
        ("e1", "revised"),
        ("e2", "deleted"),
    ]
    assert (result.written, result.raised, result.left, result.busy) == (1, 2, 0, 0)
    assert waves.focused == []


@pytest.mark.asyncio
async def test_effects_past_the_inline_limit_or_kept_by_another_holder_go_to_the_reconcile(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    pages = [(NS, f"kb/p{i:03}.md") for i in range(150)]
    store.edges = [_edge(f"e{i}", A, page) for i, page in enumerate(pages)]
    waves = _Waves(busy=frozenset({pages[7]}))
    waves.install(monkeypatch)
    head = TargetHead(4, "h4", "-", False)
    effects = {
        p: [ObserveEdges(frozenset({f"e{i}"}), {f"e{i}": head})] for i, p in enumerate(pages)
    }
    result = await link_effects.write_effects(ORG, effects, actor=marks.WORKER_ACTOR)
    assert [len(w) for w in waves.waves] == [99]
    assert (result.left, result.busy, result.written) == (50, 1, 99)
    assert waves.focused == pages[100:] + [pages[7]]


@pytest.mark.asyncio
async def test_an_observation_of_a_page_that_is_not_live_is_skipped(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.edges = [_edge("e1", A)]
    store.dead = {PAGE}
    waves = _Waves()
    waves.install(monkeypatch)
    effects = {PAGE: [ObserveEdges(frozenset({"e1"}), {"e1": TargetHead(4, "h4", "-", False)})]}
    result = await link_effects.write_effects(ORG, effects, actor=marks.WORKER_ACTOR)
    assert waves.plans[0].links == [] and result.written == 0


@pytest.mark.asyncio
async def test_an_observation_of_a_page_a_live_document_replaces_is_skipped(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.edges = [_edge("e1", A), _replaces_edge("r1", (NS, "kb/new.md"), PAGE)]
    waves = _Waves()
    waves.install(monkeypatch)
    effects = {PAGE: [ObserveEdges(frozenset({"e1"}), {"e1": TargetHead(4, "h4", "-", False)})]}
    result = await link_effects.write_effects(ORG, effects, actor=marks.WORKER_ACTOR)
    assert waves.plans[0].links == [] and waves.plans[0].marks.transitions == []
    assert result.written == 0


@pytest.mark.asyncio
async def test_a_new_revision_observes_the_pages_built_from_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reindex over a title edit holds the hash the edit wrote and still differs from
    what a page used, so every new revision is observed; an edit that keeps the revision
    observes nothing."""
    named: list[Any] = []

    async def naming(org: str, targets: Any, *, kind: str, limit: int) -> list[LinkRow]:
        named.append(sorted(targets))
        return [_edge("e1", A)]

    monkeypatch.setattr(document_links, "naming", naming)
    source = LinkItem(
        key=(NS, A),
        prior=_doc(A, revision=3, sha="h3"),
        row=_doc(A, revision=4, sha="h4"),
        links=None,
        actor="human:ada",
        channel="cli",
    )
    reindexed = LinkItem(
        key=(NS, B),
        prior=_doc(B, revision=3, sha="t3"),
        row=_doc(B, revision=4, sha="t3"),
        links=None,
        actor="human:ada",
        channel="cli",
    )
    retitled = LinkItem(
        key=(NS, "kb/c.md"),
        prior=_doc("kb/c.md", revision=3, sha="c3"),
        row=_doc("kb/c.md", revision=3, sha="t3"),
        links=None,
        actor="human:ada",
        channel="cli",
    )
    effects = await link_effects.source_changes(ORG, [source, reindexed, retitled])
    assert named == [[(NS, A), (NS, B)]]
    assert effects == {
        PAGE: [ObserveEdges(frozenset({"e1"}), {"e1": TargetHead(4, "h4", "ada", False)})]
    }


@pytest.mark.asyncio
async def test_a_first_write_of_an_address_reads_no_pages_built_from_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No edge names an address that never held a document, so adding one reads nothing;
    a document written over a deleted one came back, and its pages are observed."""
    named: list[Any] = []

    async def naming(org: str, targets: Any, *, kind: str, limit: int) -> list[LinkRow]:
        named.append(sorted(targets))
        return []

    monkeypatch.setattr(document_links, "naming", naming)
    added = LinkItem((NS, A), None, _doc(A), None, "human:ada", "cli")
    assert await link_effects.source_changes(ORG, [added]) == {} and named == []
    back = LinkItem((NS, B), _doc(B, superseded_at=AT), _doc(B), None, "human:ada", "cli")
    await link_effects.source_changes(ORG, [added, back])
    assert named == [[(NS, B)]]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("inert", "written"),
    [
        ("end", [("e1", "live", True), ("e2", "live", True)]),
        ("revive", [("e2", "revised", False)]),
        ("ended", []),
    ],
)
async def test_a_write_over_a_deleted_page_ends_the_edges_it_left_unless_it_restores_it(
    store: _Store, inert: link_effects.InertEdges, written: list[tuple[str, str, bool]]
) -> None:
    """A delete leaves the page's edges live and inert. A restore observes them again, a
    move ended them when it carried its own, and any other write that sends no
    derived_from is a new document, which names no source: they end."""
    store.edges = [_edge("e1", A), _edge("e2", B)]
    store.heads = {
        (NS, A): TargetHead(3, "h3", "-", False),
        (NS, B): TargetHead(4, "h4", "-", False),
    }
    item = replace(_item(None, prior=_doc(superseded_at=AT)), inert_edges=inert)
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [item], store.marks)
    rows = wave.to_plan().links
    assert [(r["edge_id"], r["state"], r["tombstoned_at"] == AT) for r in rows] == written


@pytest.mark.asyncio
async def test_a_moved_page_carries_its_edges_under_new_ids_and_its_new_identity(
    store: _Store,
) -> None:
    store.edges = [_edge("e1", A), _edge("e2", B)]
    dst = _doc("kb/moved.md", namespace="team", user_id="-", agent="bot")
    rows, ids = await link_effects.carry_on_move(_doc(), dst, actor="human:ada", at=AT)
    assert store.sequential == [True]  # a replica behind would carry a stale version
    assert sorted(ids) == ["e1", "e2"] and len(set(ids.values())) == 2
    for row in rows:
        old = next(e for e in store.edges if ids[e["edge_id"]] == row["edge_id"])
        assert (row["namespace"], row["source_uri"]) == ("team", "kb/moved.md")
        assert (row["user_id"], row["agent"], row["actor"]) == ("-", "bot", "human:ada")
        kept = ("target_namespace", "target_uri", "target_key", "target_revision", "state")
        assert {k: row[k] for k in kept} == {k: old[k] for k in kept}  # type: ignore[literal-required]


@pytest.mark.asyncio
async def test_a_page_moved_away_and_back_holds_one_edge_per_source(store: _Store) -> None:
    """The address a page returns to still holds the edges it left there, live and inert
    with the deleted document: the move ends them, so the page does not name each source
    twice and observe it twice."""
    store.edges = [_edge("e1", A), _edge("e2", B)]
    away = _doc(namespace="team")
    for src, dst in ((_doc(), away), (away, _doc())):
        rows, _ = await link_effects.carry_on_move(src, dst, actor="human:ada", at=AT)
        await document_links.insert(rows)
    live = [e for e in store.edges if e["tombstoned_at"] is None]
    back = [e for e in live if (e["namespace"], e["source_uri"]) == PAGE]
    assert sorted(e["target_uri"] for e in back) == [A, B]
    assert {e["edge_id"] for e in back}.isdisjoint({"e1", "e2"})
    ended = [store.edge(eid) for eid in ("e1", "e2")]
    assert all((e["tombstoned_at"], e["actor"]) == (AT, "human:ada") for e in ended)


@pytest.mark.asyncio
async def test_source_parts_are_named_as_their_reader_may_know_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = {
        "e1": _edge("e1", A),
        "e2": _edge("e2", B),
        "e3": _edge("e3", "kb/gone.md", target_key=0, target_uri="", target_namespace=""),
    }

    async def readable(org: str, targets: Any) -> set[tuple[str, str]]:
        return {(NS, A)} & set(targets)

    monkeypatch.setattr(link_targets, "readable", readable)
    ref = MarkRef(mark_id="m1", section="", cause="source", parts=["e1", "e2", "e3", "e4"])
    code = MarkRef(mark_id="m2", section="s1", cause="code", parts=["src/a.py#f"])
    ((named, kept),) = await link_effects.named(ORG, [(PAGE, [ref, code])], {PAGE: rows})
    assert named.parts == [
        f"knowledge:{NS}/{A}",
        link_effects.UNREADABLE,
        link_effects.UNAVAILABLE,
        link_effects.UNAVAILABLE,
    ]
    assert kept == code


HEAD4 = TargetHead(4, "h4", "-", False)
ADA = ("human:ada", "cli")  # a person's write: actor, channel


def _pages(n: int, stem: str = "p") -> list[tuple[str, str]]:
    return [(NS, f"kb/{stem}{i:03}.md") for i in range(n)]


def _revised(uri: str = A) -> LinkItem:
    """A write of other text over the source's revision 3."""
    return LinkItem(
        (NS, uri), _doc(uri, revision=3, sha="h3"), _doc(uri, revision=4, sha="h4"), None, *ADA
    )


def _claim(doc: tuple[str, str]) -> str:
    return source_claims.claim_name(ORG, *doc)


@pytest.mark.asyncio
async def test_effects_insert_once_per_table_per_wave(store: _Store) -> None:
    """A source with 250 pages built from it: one reverse read, one claim wave of 100
    that inserts each table once while it holds those claims, the other 150 left to the
    reconcile."""
    pages = _pages(250)
    store.edges = [_edge(f"e{i}", A, page) for i, page in enumerate(pages)]
    effects = await link_effects.source_changes(ORG, [_revised()])
    result = await link_effects.write_effects(ORG, effects, actor=marks.WORKER_ACTOR)
    assert store.reads.count("naming derived_from") == 1
    (take,) = store.leases.taken()
    assert take == sorted(_claim(p) for p in pages[:100])
    (wave,) = store.waves()
    assert len(wave) <= 4 and len({i.table for i in wave}) == len(wave)
    assert {i.held for i in wave} == {frozenset(take)}
    assert (result.written, result.raised, result.left, result.busy) == (100, 100, 150, 0)
    assert store.focused == pages[100:]


@pytest.mark.asyncio
async def test_bulk_add_source_and_its_page(store: _Store) -> None:
    """A route holding a source and the page built from it marks the page under its own
    claim: the effect is planned without a take, so it raises no ClaimNested."""
    store.edges = [_edge("e1", A)]
    async with source_claims.holding_sources(ORG, NS, [A, PAGE[1]]):
        effects = await link_effects.source_changes(ORG, [_revised()])
        result = await link_effects.write_effects(ORG, effects, actor="human:ada")
    assert len(store.leases.takes) == 1  # the route's own
    assert (result.written, result.raised, result.busy) == (1, 1, 0)
    assert store.edge("e1")["state"] == "revised"
    assert store.source_parts(PAGE) == [("e1", "revised")]
    assert all(_claim(PAGE) in i.held for i in store.inserts)


@pytest.mark.asyncio
async def test_bulk_delete_pages_built_from_each_other(store: _Store) -> None:
    """Two pages built from each other, deleted by one route: the effect on each is
    planned under the route's claim and skipped (it is not live); a live page built from
    one of them is marked under a claim of its own."""
    one, two, live = (NS, "kb/one.md"), (NS, "kb/two.md"), (NS, "kb/live.md")
    store.edges = [_edge("e1", two[1], one), _edge("e2", one[1], two), _edge("e3", one[1], live)]
    store.dead = {one, two}
    deleted = [LinkItem(k, _doc(k[1], revision=3, sha="h3"), None, None, *ADA) for k in (one, two)]
    async with source_claims.holding_sources(ORG, NS, [one[1], two[1]]):
        effects = await link_effects.source_changes(ORG, deleted)
        result = await link_effects.write_effects(ORG, effects, actor="human:ada")
    assert sorted(effects) == [live, one, two]
    assert store.leases.taken()[1:] == [[_claim(live)]]
    assert result.written == 1
    assert (store.edge("e1")["state"], store.edge("e2")["state"]) == ("live", "live")
    assert store.source_parts(live) == [("e3", "deleted")]


def _no_anchoring(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each document's own anchoring plans nothing: these tests read only its links."""

    async def plan(ctx: WriteContext, at: datetime, *_: Any) -> RevisionPlan:
        return RevisionPlan(ctx.namespace, ctx.source_uri, [], None, AnchorOutcome())

    monkeypatch.setattr(document_effects, "_plan", plan)


@pytest.mark.document_anchors
@pytest.mark.asyncio
async def test_bulk_add_of_150_with_a_cross_wave_dependant(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A 150-entry load runs its effects in two waves; entry 120, built from entry 5 whose
    text changes, is marked by the first wave under the load's own claim: no take, no
    ClaimNested (which a wave raises rather than defers)."""
    _no_anchoring(monkeypatch)
    keys = _pages(150, "e")
    store.edges = [_edge("e1", keys[5][1], keys[120])]
    ctxs = [
        WriteContext(
            ORG,
            NS,
            uri,
            "knowledge.bulk_add",
            "human:ada",
            _doc(uri, revision=3, sha="h3"),
            _doc(uri, revision=4, sha="h4" if i == 5 else "h3"),  # the others reindex
        )
        for i, (_, uri) in enumerate(keys)
    ]
    async with source_claims.holding_sources(ORG, NS, [uri for _, uri in keys]):
        await document_effects.after_publish_many(ctxs)
    assert len(store.leases.takes) == 1
    assert store.edge("e1")["state"] == "revised"
    assert store.source_parts(keys[120]) == [("e1", "revised")]


@pytest.mark.document_anchors
@pytest.mark.asyncio
async def test_bulk_delete_of_150_with_a_cross_wave_dependant(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A 150-page delete of pages built from each other: entries 5 and 120 fall in two
    waves, and each wave's effect on the other is planned under the delete's own claim
    and skipped (neither is live); a live page built from entry 130 is marked deleted."""
    _no_anchoring(monkeypatch)
    keys, live = _pages(150, "e"), (NS, "kb/live.md")
    store.edges = [
        _edge("e1", keys[5][1], keys[120]),
        _edge("e2", keys[120][1], keys[5]),
        _edge("e3", keys[130][1], live),
    ]
    store.dead = set(keys)
    ctxs = [
        WriteContext.deleted(
            _doc(uri, revision=3, sha="h3"), route="knowledge.bulk_delete", actor="human:ada"
        )
        for _, uri in keys
    ]
    async with source_claims.holding_sources(ORG, NS, [uri for _, uri in keys]):
        await document_effects.after_publish_many(ctxs)
    assert store.leases.taken()[1:] == [[_claim(live)]]
    assert (store.edge("e1")["state"], store.edge("e2")["state"]) == ("live", "live")
    assert store.source_parts(live) == [("e3", "deleted")]


@pytest.mark.document_anchors
@pytest.mark.asyncio
async def test_a_failed_naming_read_answers_sources_unavailable_and_keeps_the_write(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The write is stored and its edges written: a failed read of what the caller may
    know of its sources names each part `source:unavailable` instead of failing it."""
    _no_anchoring(monkeypatch)
    edge = _edge("e1", A)
    store.edges = [edge]
    store.marks[PAGE] = [_source_mark(edge)]

    async def unread(org: str, targets: Any) -> set[tuple[str, str]]:
        raise ConnectionError("the authz read was cut off")

    monkeypatch.setattr(link_targets, "readable", unread)
    item = _item(LinkPlan((_source(A, 4, HEAD4),)))
    ctx = WriteContext(ORG, NS, PAGE[1], "knowledge.upsert", "human:ada", item.prior, item.row)
    (outcome,) = await document_effects.after_publish_many([replace(ctx, links=item.links)])
    assert [r.parts for r in outcome.marks_cleared] == [[link_effects.UNAVAILABLE]]
    assert store.edge("e1")["target_revision"] == 4


@pytest.mark.document_anchors
@pytest.mark.asyncio
async def test_a_rebuild_reads_its_page_s_open_marks_once(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The wave's one read of its documents' open marks serves their anchoring plans and
    their link plan."""
    _no_anchoring(monkeypatch)
    edge = _edge("e1", A)
    store.edges = [edge]
    store.marks[PAGE] = [_source_mark(edge)]

    async def readable(org: str, found: Any) -> set[tuple[str, str]]:
        return set(found)

    monkeypatch.setattr(link_targets, "readable", readable)
    item = _item(LinkPlan((_source(A, 4, HEAD4),)))
    ctx = WriteContext(ORG, NS, PAGE[1], "knowledge.upsert", "human:ada", item.prior, item.row)
    (outcome,) = await document_effects.after_publish_many([replace(ctx, links=item.links)])
    assert [r.mark_id for r in outcome.marks_cleared] == ["m1"]
    assert store.reads.count("marks") == 1


@pytest.mark.document_anchors
@pytest.mark.asyncio
async def test_a_text_write_without_derived_from_answers_the_open_source_mark(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A page built from sources holds its source mark without any anchor: a write of new
    text that sends no derived_from (a quick write, which plans no links) lists the mark
    open with its part named by the source, and changes neither the mark nor the edge."""
    from server.knowledge.app.document_rules import NamespaceAnchorRules

    async def rules(org: str, ns: str) -> NamespaceAnchorRules:
        return NamespaceAnchorRules()

    async def targets(org: str, repo_ids: Any) -> dict[str, Any]:
        return {}

    async def readable(org: str, found: Any) -> set[tuple[str, str]]:
        return set(found)

    monkeypatch.setattr(anchoring, "anchor_rules_of", rules)
    monkeypatch.setattr(anchoring, "anchor_targets", targets)
    monkeypatch.setattr(anchoring, "trunk_namespace_of", lambda org, ns: "")
    monkeypatch.setattr(link_targets, "readable", readable)
    edge = _edge("e1", A)
    store.edges = [edge]
    store.marks[PAGE] = [_source_mark(edge)]
    prior, row = _doc(), _doc(revision=3, sha="p3", content="# Page\n\nEdited.\n")
    ctx = WriteContext(ORG, NS, PAGE[1], "knowledge.upsert", "human:ada", prior, row)
    (outcome,) = await document_effects.after_publish_many([ctx])
    assert outcome.marks_cleared == []
    assert [(r.mark_id, r.section, r.cause, r.parts) for r in outcome.marks_open] == [
        ("m1", "", "source", [f"knowledge:{NS}/{A}"])
    ]
    assert store.source_parts(PAGE) == [("e1", "revised")]
    assert {i.table for i in store.inserts} == {"loom.document_parses"}


OLD = (NS, "kb/old.md")


def _replaces_edge(edge_id: str, declaring: tuple[str, str], target: tuple[str, str]) -> LinkRow:
    return document_links.link_row(
        org=ORG,
        namespace=declaring[0],
        source_uri=declaring[1],
        kind="replaces",
        edge_id=edge_id,
        declared_by="frontmatter",
        target_namespace=target[0],
        target_uri=target[1],
        target_key=rules.target_key(ORG, *target),
        target_user_id="-",
    )


def _code_mark(doc: tuple[str, str] = OLD) -> Mark:
    change = marks.PartChange(
        key="a1",
        kind="symbol",
        channel="declared",
        declared="billing.charge",
        state="changed",
        change_kind="body",
        commit="c2",
        author="bob",
        place=None,
        was=None,
        repo_id="r1",
        code_namespace="code-billing",
    )
    out = marks.raise_parts(
        None,
        [change],
        namespace=doc[0],
        source_uri=doc[1],
        cause="code",
        section_key="s1",
        section_path=("Billing",),
        section_sha256="x",
        at=AT,
        mark_id="m2",
    )
    assert out is not None
    return out


def _replaced(uri: str = OLD[1]) -> link_targets.ResolvedTarget:
    head = TargetHead(2, "h2", "-", False)
    return link_targets.ResolvedTarget(0, NS, uri, rules.target_key(ORG, NS, uri), head, uri)


@pytest.mark.asyncio
async def test_a_new_replaces_link_closes_every_open_mark_of_its_target_naming_the_edge(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    edge = _edge("e1", A, OLD)
    store.edges = [edge]
    store.marks[OLD] = [_source_mark(edge, page=OLD), _code_mark()]
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [_item(LinkPlan(None, (_replaced(),)))], store.marks)
    (row,) = wave.to_plan().links
    assert (row["kind"], row["declared_by"], row["target_uri"]) == ("replaces", "field", OLD[1])
    ((effect,),) = wave.effects.values()
    assert isinstance(effect, link_effects.CloseReplaced) and effect.edge_id == row["edge_id"]
    store.edges.append(row)  # the wave's insert
    waves = _Waves()
    waves.install(monkeypatch)
    result = await link_effects.write_effects(ORG, wave.effects, actor="human:ada")
    (plan,) = waves.plans
    closed = {t.after.cause: t.after for t in plan.marks.transitions}
    assert sorted(closed) == ["code", "source"]
    for m in closed.values():
        assert m.closed_at is not None and m.closed_by == "human:ada"
        assert {(p["how"], p["replaced_edge"]) for p in m.parts} == {("replaced", row["edge_id"])}
    assert result.closed == 2


@pytest.mark.asyncio
async def test_a_replaced_document_whose_link_ended_keeps_its_marks(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.marks[OLD] = [_code_mark()]
    close = marks.Close(
        how="replaced", by="human:ada", by_kind="person", channel="cli", at=AT, replaced_edge="r9"
    )
    waves = _Waves()
    waves.install(monkeypatch)
    effects = {OLD: [link_effects.CloseReplaced("r9", close)]}
    result = await link_effects.write_effects(ORG, effects, actor="human:ada")
    assert waves.plans[0].marks.transitions == [] and result.closed == 0


NEW = (NS, "kb/new.md")


@pytest.mark.asyncio
async def test_a_replaced_document_restored_records_its_changed_source_and_opens_no_mark(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A rename's old address restored while the new address replaces it: the source that
    changed meanwhile is recorded revised, and no source mark opens."""
    store.edges = [_edge("e1", A), _replaces_edge("r1", NEW, PAGE)]

    async def heads(org: str, addresses: Any) -> dict[tuple[str, str], TargetHead]:
        return {(NS, A): TargetHead(4, "h4", "-", False)}

    monkeypatch.setattr(link_targets, "heads", heads)
    restored = replace(_item(None, prior=_doc(superseded_at=AT)), inert_edges="revive")
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [restored], store.marks)
    plan = wave.to_plan()
    assert [(r["edge_id"], r["state"], r["target_revision_now"]) for r in plan.links] == [
        ("e1", "revised", 4)
    ]
    assert plan.marks.transitions == [] and wave.outcomes[PAGE].marks_open == []


@pytest.mark.asyncio
async def test_an_older_revision_on_a_replaced_page_links_with_no_part(store: _Store) -> None:
    store.edges = [_replaces_edge("r1", NEW, PAGE)]
    head = TargetHead(4, "h4", "-", False)
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [_item(LinkPlan((_source(A, 3, head),)))], store.marks)
    plan = wave.to_plan()
    (row,) = plan.links
    assert (row["state"], row["target_revision"], row["target_revision_now"]) == ("revised", 3, 4)
    assert plan.marks.transitions == [] and wave.outcomes[PAGE].marks_open == []
    assert store.reads == ["edges", "naming replaces"]


@pytest.mark.asyncio
async def test_a_deleted_document_ends_its_replaces_links(store: _Store) -> None:
    store.edges = [_replaces_edge("r1", PAGE, OLD)]
    wave = LinkWave(ORG, AT)
    gone = LinkItem(key=PAGE, prior=_doc(), row=None, links=None, actor="human:ada", channel="cli")
    await link_effects.plan_links(wave, [gone], store.marks)
    (row,) = wave.to_plan().links
    assert row["edge_id"] == "r1" and row["tombstoned_at"] is not None
    assert PAGE not in wave.outcomes and not wave.effects


DECISION = "decision:" + "a" * 16
DECISION_NS = "team-arch"


def _rests_on_edge(edge_id: str = "d1") -> LinkRow:
    return document_links.link_row(
        org=ORG,
        namespace=PAGE[0],
        source_uri=PAGE[1],
        kind="rests_on",
        edge_id=edge_id,
        user_id="ada",
        declared_by="frontmatter",
        target_namespace=DECISION_NS,
        target_uri=DECISION,
        target_key=rules.target_key(ORG, DECISION_NS, DECISION),
        target_user_id="-",
        target_revision=3,
        target_sha256="c" * 64,
        state="revised",
        target_revision_now=4,
    )


def _decision_mark() -> Mark:
    change = marks.PartChange(
        key=f"{DECISION_NS}/{DECISION}",
        kind="decision",
        channel="frontmatter",
        declared="",
        state="revised",
        change_kind="revised",
        commit="",
        author="",
        place=None,
        was=None,
        revision_used=3,
        revision_now=4,
    )
    out = marks.raise_parts(
        None,
        [change],
        namespace=PAGE[0],
        source_uri=PAGE[1],
        cause="decision",
        section_key=DOCUMENT_KEY,
        section_path=(),
        section_sha256="",
        at=AT,
        mark_id="m-decision",
    )
    assert out is not None
    return out


def _rests_on_rows(plan: WavePlan) -> list[LinkRow]:
    return [r for r in plan.links if r["kind"] == "rests_on"]


@pytest.mark.asyncio
async def test_a_later_builds_rests_on_edges_survive_revisions_end_on_delete_and_move_with_identity(
    store: _Store,
) -> None:
    """Fails when a build that writes no rests_on edge drops one a later build linked on
    a revision, leaves it live after a delete, or keeps the old identity on a move (a user
    erasure would then miss it)."""
    store.edges = [_replaces_edge("r1", PAGE, OLD), _rests_on_edge()]
    revised = replace(_item(None), older_record=True)
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [revised], store.marks)
    assert _rests_on_rows(wave.to_plan()) == []

    gone = LinkItem(key=PAGE, prior=_doc(), row=None, links=None, actor="human:ada", channel="cli")
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [gone], store.marks)
    ended = {r["edge_id"]: r["tombstoned_at"] for r in wave.to_plan().links}
    assert ended == {"r1": AT, "d1": AT}

    moved = replace(_item(None), row=_doc(revision=3, sha="p3", user_id="-", agent="bot"))
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [moved], store.marks)
    (row,) = _rests_on_rows(wave.to_plan())
    assert (row["edge_id"], row["user_id"], row["agent"]) == ("d1", "-", "bot")
    assert (row["tombstoned_at"], row["state"], row["target_revision"]) == (None, "revised", 3)


@pytest.mark.asyncio
async def test_a_revision_without_a_decisions_key_ends_rests_on_edges_and_closes_parts(
    store: _Store,
) -> None:
    """Fails when a revision that removes the whole `decisions` key leaves its edges live
    (a later build reads the record as current and never ends them) or its part open."""
    replaces = _replaces_edge("r1", PAGE, OLD)
    store.edges = [replaces, _rests_on_edge()]
    store.marks[PAGE] = [_decision_mark()]
    wave = LinkWave(ORG, AT)
    item = replace(_item(None), drops_decisions=True)
    assert not item.quick
    await link_effects.plan_links(wave, [item], store.marks)
    plan = wave.to_plan()
    assert [(r["edge_id"], r["tombstoned_at"]) for r in plan.links] == [("d1", AT)]
    (t,) = plan.marks.transitions
    assert t.before is not None and t.before.cause == "decision"
    assert t.after.closed_at is not None
    assert [p["how"] for p in t.after.parts] == ["decision_dropped"]
    assert [r.mark_id for r in wave.outcomes[PAGE].marks_cleared] == ["m-decision"]


@pytest.mark.asyncio
async def test_a_revision_keeping_the_key_leaves_rests_on_edges(store: _Store) -> None:
    store.edges = [_rests_on_edge()]
    store.marks[PAGE] = [_decision_mark()]
    wave = LinkWave(ORG, AT)
    item = replace(_item(None), older_record=True)
    await link_effects.plan_links(wave, [item], store.marks)
    plan = wave.to_plan()
    assert plan.links == [] and plan.marks.transitions == []
    assert [r.mark_id for r in wave.outcomes[PAGE].marks_open] == ["m-decision"]


@pytest.mark.asyncio
async def test_a_write_over_an_older_builds_record_ends_the_frontmatter_link_its_text_dropped(
    store: _Store,
) -> None:
    """An older build's edit dropped the `replaces` key and recorded no link: the next
    write's parse names none either, so only the older record says to read the edges."""
    store.edges = [_replaces_edge("r1", PAGE, OLD)]
    dropped = replace(_item(None), fm_links=(), previous_fm_links=())
    wave = LinkWave(ORG, AT)
    await link_effects.plan_links(wave, [dropped], store.marks)
    assert store.reads == [] and wave.to_plan().links == []
    await link_effects.plan_links(wave, [replace(dropped, older_record=True)], store.marks)
    (row,) = wave.to_plan().links
    assert row["edge_id"] == "r1" and row["tombstoned_at"] is not None


class _BulkRoute:
    """A bulk route's effects under its own hold of every entry: anchoring plans nothing,
    each write wave's edges land in the store, and the effect waves' plans are kept."""

    def __init__(self, store: _Store, monkeypatch: pytest.MonkeyPatch) -> None:
        self.claims = FakeLeases.install(monkeypatch, heads=False)
        self.waves: list[WavePlan] = []  # the route's write waves
        self.effects: list[WavePlan] = []  # the effect waves

        async def plan_revision(row: DocumentRow, **_: Any) -> RevisionPlan:
            return RevisionPlan(NS, row.source_uri, anchors=[], parse=None, outcome=AnchorOutcome())

        async def write_plans(plans: Any, *, links: WavePlan) -> None:
            self.waves.append(links)
            store.edges += links.links

        async def write_wave(plan: WavePlan) -> None:
            self.effects.append(plan)

        monkeypatch.setattr(anchoring, "plan_revision", plan_revision)
        monkeypatch.setattr(anchoring, "write_plans", write_plans)
        monkeypatch.setattr(mark_writes, "write_wave", write_wave)

    async def write(self, ctxs: list[WriteContext]) -> None:
        keys = [(c.namespace, c.source_uri) for c in ctxs]
        async with source_claims.claim_keys(ORG, keys) as held:
            assert held
            await document_effects.after_publish_many(ctxs)

    def closed(self) -> dict[tuple[str, str], set[tuple[str, str]]]:
        """Each document an effect wave closed a mark of, with its parts' (how, edge)."""
        return {
            (t.after.namespace, t.after.source_uri): {
                (p["how"], p["replaced_edge"]) for p in t.after.parts
            }
            for plan in self.effects
            for t in plan.marks.transitions
            if t.after.closed_at is not None
        }


def _written(uri: str, links: LinkPlan | None = None) -> WriteContext:
    return WriteContext(
        ORG, NS, uri, "knowledge.bulk_add", "human:ada", None, _doc(uri), None, links
    )


@pytest.mark.asyncio
@pytest.mark.document_anchors  # the route's effects run
async def test_a_bulk_wave_holding_a_replacer_and_the_document_it_replaces_closes_its_marks(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.marks[OLD] = [_code_mark()]
    route = _BulkRoute(store, monkeypatch)
    await route.write([_written(OLD[1]), _written(PAGE[1], LinkPlan(None, (_replaced(),)))])
    ((edge,),) = [w.links for w in route.waves]
    assert len(route.claims.takes) == 1  # the route's own: the held document is not taken
    assert route.closed() == {OLD: {("replaced", edge["edge_id"])}}


@pytest.mark.asyncio
@pytest.mark.document_anchors  # the route's effects run
async def test_a_bulk_of_150_closes_the_marks_of_a_document_its_second_wave_replaces(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    uris = [f"kb/e{i:03}.md" for i in range(150)]
    replaced = (NS, uris[10])
    store.marks[replaced] = [_code_mark(replaced)]
    route = _BulkRoute(store, monkeypatch)
    ctxs = [_written(u) for u in uris]
    ctxs[130] = _written(uris[130], LinkPlan(None, (_replaced(uris[10]),)))
    await route.write(ctxs)
    first, second = route.waves
    (edge,) = second.links
    assert first.links == [] and edge["source_uri"] == uris[130]
    assert len(route.claims.takes) == 1
    assert route.closed() == {replaced: {("replaced", edge["edge_id"])}}
