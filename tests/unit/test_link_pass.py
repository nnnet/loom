"""The links leg of the reconcile pass: it pages every org's live edges from its cursor,
observes the edges of live pages whose source changed, writes again an edge whose reverse
row is missing, and rests an hour only after a full cycle that wrote nothing.

A defect these fail on: a leg that rests after a cycle that still wrote (what it raised
waits an hour for the next look); one that never rests (every pass reads every edge); an
org the registry refuses paged anyway; a cursor that restarts the org after a page; a
page's edges observed for a deleted page or one a live document replaces; an unchanged
edge written again; a source's many dependants written in one wave or outside their
claims; the dependants a route left to the reconcile never marked; a cursor that fails to
read or write and takes the reconcile leg's turn with it; a replaces link of a deleted
document or to a document no longer stored left live; a mark a crash left open on a
replaced document left open."""

from __future__ import annotations

import time
from typing import Any

import pytest

from server.code.app import memory_links as code
from server.core import org_registry
from server.knowledge.app import anchor_reconcile, link_effects, link_pass, link_targets
from server.knowledge.app.anchor_pass import AnchorPassResult
from server.knowledge.app.link_effects import (
    CloseReplaced,
    EffectsResult,
    EndReplaces,
    LinkItem,
    ObserveEdges,
    ReindexEdges,
)
from server.knowledge.domain import document_links as rules
from server.knowledge.domain.anchor_check import LINKS_CURSOR
from server.knowledge.domain.document_links import TargetHead
from server.knowledge.store import document_links, document_marks
from server.knowledge.store.document_links import LinkRow
from server.knowledge.workers import doc_anchors
from tests.unit.test_link_effects import _doc, _Store

NS = "docs"


def _edge(org: str, page: str, n: int, source: str = "kb/a.md", **over: Any) -> LinkRow:
    fields: dict[str, Any] = {
        "org": org,
        "namespace": NS,
        "source_uri": page,
        "kind": "derived_from",
        "edge_id": f"00000000-0000-4000-8000-{n:012d}",
        "target_namespace": NS,
        "target_uri": source,
        "target_key": rules.target_key(org, NS, source),
        "target_revision": 3,
        "target_sha256": "h3",
        "target_revision_now": 3,
        "target_user_id": "-",
    }
    return document_links.link_row(**(fields | over))


class _World:
    def __init__(self) -> None:
        self.edges: list[LinkRow] = []
        self.heads: dict[tuple[str, str], TargetHead] = {
            (NS, "kb/a.md"): TargetHead(3, "h3", "-", False)
        }
        self.dead: set[tuple[str, str]] = set()
        self.marked: set[tuple[str, str]] = set()  # documents with an open mark
        self.unindexed: set[str] = set()
        self.refused: list[str] | None = []
        self.cursor = ""
        self.written = 0  # documents each write_effects call reports
        self.effects: list[tuple[str, dict[Any, Any]]] = []
        self.paged: list[tuple[str, Any]] = []

    def _of(self, org: str) -> list[LinkRow]:
        return sorted((e for e in self.edges if e["org"] == org), key=document_links.edge_key)

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async def link_cursor(name: str, *, namespace: str) -> str:
            assert name == LINKS_CURSOR
            return self.cursor

        async def set_link_cursor(name: str, value: str, *, namespace: str) -> None:
            self.cursor = value

        async def next_org(after: str) -> str | None:
            return min((e["org"] for e in self.edges if e["org"] > after), default=None)

        async def slice_end(org: str, after: Any, n: int) -> Any:
            keys = [document_links.edge_key(e) for e in self._of(org)]
            rest = [k for k in keys if after is None or k > after]
            return rest[n - 1] if len(rest) >= n else None

        async def page(org: str, after: Any, upto: Any, *, n: int) -> list[LinkRow]:
            self.paged.append((org, after))
            rows = [
                e
                for e in self._of(org)
                if (after is None or document_links.edge_key(e) > after)
                and (upto is None or document_links.edge_key(e) <= upto)
            ]
            return rows[:n]

        async def indexed_keys(org: str, page: list[LinkRow]) -> set[Any]:
            return {document_links.edge_key(e) for e in page if e["edge_id"] not in self.unindexed}

        async def document_heads(org: str, docs: Any) -> dict[tuple[str, str], Any]:
            return dict.fromkeys(set(docs) - self.dead)

        async def replaced(org: str, docs: Any) -> set[tuple[str, str]]:
            named = {
                (e["target_namespace"], e["target_uri"])
                for e in self._of(org)
                if e["kind"] == "replaces"
            }
            return named & set(docs)

        async def open_of_documents(org: str, docs: Any) -> dict[Any, list[Any]]:
            return {d: [object()] for d in docs if d in self.marked}

        async def heads(org: str, targets: Any) -> dict[Any, TargetHead]:
            return {t: self.heads[t] for t in targets if t in self.heads}

        async def write_effects(org: str, effects: Any, *, limit: Any, actor: str) -> EffectsResult:
            assert limit is None
            self.effects.append((org, dict(effects)))
            return EffectsResult(written=self.written if effects else 0)

        async def work_refused() -> list[str] | None:
            return self.refused

        monkeypatch.setattr(code, "link_cursor", link_cursor)
        monkeypatch.setattr(code, "set_link_cursor", set_link_cursor)
        monkeypatch.setattr(document_links, "next_org", next_org)
        monkeypatch.setattr(document_links, "slice_end", slice_end)
        monkeypatch.setattr(document_links, "page", page)
        monkeypatch.setattr(document_links, "indexed_keys", indexed_keys)
        monkeypatch.setattr(link_targets, "document_heads", document_heads)
        monkeypatch.setattr(document_links, "replaced", replaced)
        monkeypatch.setattr(document_marks, "open_of_documents", open_of_documents)
        monkeypatch.setattr(link_targets, "heads", heads)
        monkeypatch.setattr(link_effects, "write_effects", write_effects)
        monkeypatch.setattr(org_registry, "work_refused", work_refused)
        monkeypatch.setattr(
            org_registry,
            "takes_work",
            lambda org, refused: refused is not None and org not in refused,
        )


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()
    w.install(monkeypatch)
    return w


async def _pass(result: AnchorPassResult | None = None) -> AnchorPassResult:
    out = result or AnchorPassResult()
    await link_pass.verify_links(out, until=time.monotonic() + 60)
    return out


@pytest.mark.asyncio
async def test_rests_an_hour_after_a_quiet_cycle_only(world: _World) -> None:
    world.edges = [_edge("acme", "kb/s.md", 1)]
    world.heads[(NS, "kb/a.md")] = TargetHead(4, "h4", "-", False)
    world.written = 1
    result = await _pass()
    assert result.links_cycles == 1 and result.links_changed == 1
    assert '"rest_until": ""' in world.cursor
    world.written = 0
    result = await _pass()
    assert result.links_cycles == 1 and '"rest_until": "2' in world.cursor
    world.paged.clear()
    result = await _pass()
    assert result.links_cycles == 0 and world.paged == []


@pytest.mark.asyncio
async def test_a_refused_org_is_not_paged(world: _World) -> None:
    world.edges = [_edge("acme", "kb/s.md", 1), _edge("blocked", "kb/s.md", 2)]
    world.refused = ["blocked"]
    await _pass()
    assert [org for org, _ in world.paged] == ["acme"]
    world.refused = None
    world.paged.clear()
    world.cursor = ""
    await _pass()
    assert world.paged == []


@pytest.mark.asyncio
@pytest.mark.parametrize("broken", ["link_cursor", "set_link_cursor"])
async def test_a_failed_cursor_read_or_write_leaves_the_reconcile_leg_its_turn(
    world: _World, monkeypatch: pytest.MonkeyPatch, broken: str
) -> None:
    world.edges = [_edge("acme", "kb/s.md", 1)]

    async def fails(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError(f"{broken} failed")

    reconciled: list[AnchorPassResult] = []

    async def reconcile(result: AnchorPassResult, *, until: float) -> None:
        reconciled.append(result)

    monkeypatch.setattr(code, broken, fails)
    monkeypatch.setattr(anchor_reconcile, "reconcile", reconcile)
    out = await doc_anchors.run_reconcile_pass()
    assert len(reconciled) == 1 and out["errors"] == 1
    assert reconciled[0].errors == ["links -: RuntimeError"]


@pytest.mark.asyncio
async def test_the_cursor_resumes_mid_org(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(link_pass, "LINKS_PAGE", 2)
    world.edges = [_edge("acme", f"kb/s{i}.md", i) for i in range(5)]
    result = AnchorPassResult()
    cur = await link_pass._step({}, [], result)
    assert cur["org"] == "acme" and cur["after"] == list(document_links.edge_key(world.edges[1]))
    cur = await link_pass._step(cur, [], result)
    assert cur["after"] == list(document_links.edge_key(world.edges[3]))
    cur = await link_pass._step(cur, [], result)
    assert (cur["org"], cur["after"]) == (None, None)
    assert result.links_checked == 5
    assert [after for _, after in world.paged] == [
        None,
        document_links.edge_key(world.edges[1]),
        document_links.edge_key(world.edges[3]),
    ]


@pytest.mark.asyncio
async def test_a_page_observes_changed_edges_of_live_pages_and_reindexes_missing_ones(
    world: _World,
) -> None:
    unchanged = _edge("acme", "kb/same.md", 1)
    changed = _edge("acme", "kb/s.md", 2, source="kb/b.md")
    dead = _edge("acme", "kb/dead.md", 3, source="kb/b.md")
    unindexed = _edge("acme", "kb/lost.md", 4)
    world.edges = [unchanged, changed, dead, unindexed]
    world.heads[(NS, "kb/b.md")] = TargetHead(5, "h5", "-", False)
    world.dead = {(NS, "kb/dead.md")}
    world.unindexed = {unindexed["edge_id"]}
    effects = await link_pass._page_effects("acme", world.edges)
    head = world.heads[(NS, "kb/b.md")]
    assert effects == {
        (NS, "kb/s.md"): [
            ObserveEdges(frozenset({changed["edge_id"]}), {changed["edge_id"]: head})
        ],
        (NS, "kb/lost.md"): [ReindexEdges(frozenset({unindexed["edge_id"]}))],
    }


@pytest.mark.asyncio
async def test_a_rests_on_edge_is_never_observed(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the links leg reads a decision as a document: it would raise a source
    mark on a document resting on a decision, or end its edge as a source gone."""
    key = "decision:" + "a" * 16
    edge = _edge(
        "acme",
        "kb/s.md",
        1,
        kind="rests_on",
        target_namespace="team-arch",
        target_uri=key,
        target_key=rules.target_key("acme", "team-arch", key),
        target_revision=4,
        target_revision_now=4,
    )
    asked: list[Any] = []

    async def heads(org: str, targets: Any) -> dict[Any, TargetHead]:
        asked.extend(targets)
        return {}

    monkeypatch.setattr(link_targets, "heads", heads)
    effects = await link_pass._page_effects("acme", [edge])
    assert effects == {}
    assert not any("decision:" in uri for _, uri in asked)


@pytest.mark.asyncio
async def test_a_source_with_no_row_left_is_observed_with_its_head_read_again(
    world: _World,
) -> None:
    edge = _edge("acme", "kb/s.md", 1, source="kb/erased.md")
    effects = await link_pass._page_effects("acme", [edge])
    assert effects == {(NS, "kb/s.md"): [ObserveEdges(frozenset({edge["edge_id"]}), {})]}


@pytest.mark.asyncio
async def test_observe_documents_reads_their_edges_and_the_pages_built_from_them(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    own = _edge("acme", "kb/s.md", 1)
    naming = _edge("acme", "kb/other.md", 2, source="kb/s.md")
    world.heads[(NS, "kb/s.md")] = TargetHead(9, "h9", "-", False)
    calls: list[str] = []

    async def of_documents(org: str, docs: Any, *, kinds: Any) -> list[LinkRow]:
        calls.append(f"own {'+'.join(kinds)}")
        return [own]

    async def naming_of(org: str, docs: Any, *, kind: str, limit: int) -> list[LinkRow]:
        calls.append(f"naming {kind} {limit}")
        return [naming, own]

    monkeypatch.setattr(document_links, "of_documents", of_documents)
    monkeypatch.setattr(document_links, "naming", naming_of)
    result = AnchorPassResult()
    await link_pass.observe_documents("acme", [(NS, "kb/s.md")], result)
    assert calls == [
        "own derived_from+replaces",
        f"naming derived_from {document_links.NAMING_MAX}",
        f"naming replaces {document_links.NAMING_MAX}",
    ]
    assert result.links_checked == 2
    ((_, effects),) = world.effects
    assert list(effects) == [(NS, "kb/other.md")]


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> _Store:
    """The links and marks tables in memory with `write_effects` itself: every page of
    `kb/a.md` built from its revision 3, which is at 4 now."""
    out = _Store()
    out.install(monkeypatch)
    out.heads[(NS, "kb/a.md")] = TargetHead(4, "h4", "-", False)

    async def indexed_keys(org: str, page: list[LinkRow]) -> set[Any]:
        return {document_links.edge_key(e) for e in page}

    monkeypatch.setattr(document_links, "indexed_keys", indexed_keys)
    return out


def _built(store: _Store, n: int) -> list[tuple[str, str]]:
    pages = [(NS, f"kb/p{i:04}.md") for i in range(n)]
    store.edges = [_edge("acme", page[1], i) for i, page in enumerate(pages)]
    return pages


@pytest.mark.asyncio
async def test_a_source_with_1000_dependants_writes_per_claim_wave(store: _Store) -> None:
    """Ten claim waves of 100 pages, each inserting each table once while it holds those
    pages' claims, and every page marked."""
    pages = _built(store, 1000)
    result = AnchorPassResult()
    await link_pass._verify("acme", store.edges, result)
    assert [len(t) for t in store.leases.taken()] == [100] * 10
    waves = store.waves()
    assert len(waves) == 10
    for wave, take in zip(waves, store.leases.taken(), strict=True):
        assert len(wave) <= 4 and len({i.table for i in wave}) == len(wave)
        assert {i.held for i in wave} == {frozenset(take)}
    assert (result.links_changed, result.source_parts_raised) == (1000, 1000)
    assert all(store.source_parts(p) for p in pages)


@pytest.mark.asyncio
async def test_observe_documents_marks_left_over_dependants(store: _Store) -> None:
    """A route revising a source with 250 dependants writes 100 inline and queues the
    other 150 for the reconcile, whose focus step marks them in its next pass; the 100
    are not written again."""
    pages = _built(store, 250)
    source = LinkItem(
        (NS, "kb/a.md"),
        _doc("kb/a.md", revision=3, sha="h3"),
        _doc("kb/a.md", revision=4, sha="h4"),
        None,
        "human:ada",
        "cli",
    )
    effects = await link_effects.source_changes("acme", [source])
    inline = await link_effects.write_effects("acme", effects, actor="human:ada")
    assert (inline.written, inline.left) == (100, 150) and store.focused == pages[100:]
    store.leases.takes.clear()
    result = AnchorPassResult()
    await link_pass.observe_documents("acme", store.focused, result)
    assert [len(t) for t in store.leases.taken()] == [100, 50]
    assert (result.links_checked, result.links_changed) == (150, 150)
    assert all(store.source_parts(p) for p in pages)


def _replaces(org: str, page: str, n: int, target: str, **over: Any) -> LinkRow:
    fields: dict[str, Any] = {
        "kind": "replaces",
        "declared_by": "field",
        "actor": "human:ada",
        "target_revision": 0,
        "target_sha256": "",
        "target_revision_now": 0,
    }
    return _edge(org, page, n, source=target, **(fields | over))


@pytest.mark.asyncio
async def test_replaces_links_end_or_close_their_target_marks(world: _World) -> None:
    closes = _replaces("acme", "kb/new.md", 1, "kb/a.md")
    of_dead = _replaces("acme", "kb/dead.md", 2, "kb/a.md")
    to_erased = _replaces("acme", "kb/new2.md", 3, "kb/erased.md")
    quiet = _replaces("acme", "kb/new3.md", 4, "kb/b.md")
    built = _edge("acme", "kb/a.md", 5, source="kb/b.md")
    world.edges = [closes, of_dead, to_erased, quiet, built]
    world.heads[(NS, "kb/b.md")] = TargetHead(5, "h5", "-", False)
    world.dead = {(NS, "kb/dead.md")}
    world.marked = {(NS, "kb/a.md")}
    effects = await link_pass._page_effects("acme", world.edges)
    assert effects[(NS, "kb/dead.md")] == [EndReplaces(frozenset({of_dead["edge_id"]}))]
    assert effects[(NS, "kb/new2.md")] == [EndReplaces(frozenset({to_erased["edge_id"]}))]
    (close,) = effects[(NS, "kb/a.md")]
    assert isinstance(close, CloseReplaced) and close.edge_id == closes["edge_id"]
    assert (close.close.how, close.close.by, close.close.replaced_edge) == (
        "replaced",
        "human:ada",
        closes["edge_id"],
    )
    # kb/a.md is replaced: its own source's change is not observed
    assert set(effects) == {(NS, "kb/dead.md"), (NS, "kb/new2.md"), (NS, "kb/a.md")}
