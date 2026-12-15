"""What a reader is told of the documents a page was built from (FR-37, FR-37a): a source
they cannot read is named by its state alone on `knowledge.get`, in the page's source
mark and its notes, and on a search hit; `derived_into` lists only the pages they can
read, a few of each document's at most.

A defect these fail on: an unreadable source's namespace, address, title or revision in
any answer; an unreadable dependant listed or counted; a document with many dependants
taking the share of another listed beside it; a source back to the text used read as
plain `live` on `knowledge.get` or `knowledge.inspect` while its part stays open."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import pytest

from server.knowledge.api.models_knowledge import _SearchHit
from server.knowledge.app import hit_marks, link_targets, links_read, marks_read
from server.knowledge.app.links_read import PageLinks, ServedLinks
from server.knowledge.app.marks_read import DocumentMarks, PageMarks, ServedDocumentMarks
from server.knowledge.domain import document_links as rules
from server.knowledge.domain import marks
from server.knowledge.domain.document_links import TargetHead
from server.knowledge.domain.marks import Mark
from server.knowledge.domain.sections import DOCUMENT_KEY
from server.knowledge.domain.text_owner import TextOwner
from server.knowledge.store import document_links, document_marks, documents
from server.knowledge.store.document_links import LinkRow
from server.knowledge.store.document_marks import OpenRead
from server.knowledge.store.documents import PageDocument

ORG, NS, SECRET = "acme", "docs", "secret-hr"
PAGE = (NS, "kb/summary.md")
OPEN_SRC, HIDDEN_SRC = (NS, "kb/refunds.md"), (SECRET, "salaries/2026.md")
HIDDEN = (SECRET, "salaries/2026.md", "Salary bands 2026")  # what no answer may hold
AT = datetime(2026, 12, 1, 9, 0)


def _edge(
    edge_id: str, target: tuple[str, str], page: tuple[str, str] = PAGE, **over: Any
) -> LinkRow:
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": page[0],
        "source_uri": page[1],
        "kind": "derived_from",
        "edge_id": edge_id,
        "target_namespace": target[0],
        "target_uri": target[1],
        "target_key": rules.target_key(ORG, *target),
        "target_revision": 3,
        "target_sha256": "h3",
        "target_revision_now": 3,
    }
    return document_links.link_row(**(fields | over))


def _title_row(address: tuple[str, str], title: str) -> PageDocument:
    return PageDocument(
        namespace=address[0],
        source_uri=address[1],
        title=title,
        source_link="",
        source_modified_at="",
        actor="human:dana",
        metadata="{}",
        version=1,
        content_sha256="sha",
    )


@pytest.fixture(autouse=True)
def reader(monkeypatch: pytest.MonkeyPatch) -> None:
    """The caller reads `docs` only; each live document's title is known."""
    titles = {OPEN_SRC: "Refunds", HIDDEN_SRC: HIDDEN[2]}

    async def readable(org: str, targets: Any) -> set[tuple[str, str]]:
        return {t for t in targets if t[0] == NS}

    async def page_documents(org: str, addresses: Any) -> list[PageDocument]:
        return [_title_row(a, titles.get(a, f"Title of {a[1]}")) for a in addresses]

    monkeypatch.setattr(link_targets, "readable", readable)
    monkeypatch.setattr(documents, "page_documents", page_documents)
    monkeypatch.setattr(hit_marks, "repo_display_names", lambda _org: {})


def _source_mark(*parts: tuple[LinkRow, TargetHead | None], over: Mark | None = None) -> Mark:
    """The page's source mark after each edge is observed against its head, raised over
    the open mark `over`."""
    changes = []
    for edge, head in parts:
        o = rules.observe(document_links.facts(edge), head)
        assert o.part is not None
        changes.append(o.part)
    out = marks.raise_parts(
        over,
        changes,
        namespace=PAGE[0],
        source_uri=PAGE[1],
        cause="source",
        section_key=DOCUMENT_KEY,
        section_path=(),
        section_sha256="",
        at=AT,
        mark_id="m1",
    )
    assert out is not None
    return out


def _served(links: ServedLinks, *mark: Mark) -> ServedDocumentMarks:
    reads = tuple(OpenRead(m, marks.worst_state(m), True, False) for m in mark)
    page = PageMarks(
        org=ORG,
        docs={PAGE: DocumentMarks(PAGE, None, reads, ())},
        code_reads={},
        checks={},
        names={},
        links=links,
    )
    return marks_read.served(page)[PAGE]


def _no_hidden_name(answer: Any) -> None:
    text = json.dumps(answer, default=str)
    for secret in HIDDEN:
        assert secret not in text, (secret, text)


def _hit() -> _SearchHit:
    return _SearchHit(
        source_uri=PAGE[1],
        chunk_idx=0,
        content="summary",
        tags=[],
        distance=0.2,
        similarity=0.8,
        namespace=NS,
        source_class="derived",
    )


@pytest.mark.asyncio
async def test_an_unreadable_source_is_named_by_its_state_alone_on_every_read() -> None:
    """Both sources revised: the readable one is named with its title and revisions on
    get, in the mark and on the hit; the other only by its state."""
    head = TargetHead(4, "h4", "-", False)
    revised = {"state": "revised", "target_revision_now": 4}
    seen, hidden = _edge("e1", OPEN_SRC, **revised), _edge("e2", HIDDEN_SRC, **revised)
    links = await links_read.serve(ORG, PageLinks({PAGE: [seen, hidden]}))
    raised = _source_mark((_edge("e1", OPEN_SRC), head), (_edge("e2", HIDDEN_SRC), head))
    doc = _served(links, raised)

    got = [s.model_dump() for s in links_read.derived_from_out(doc.sources)]
    assert got == [
        {
            "readable": True,
            "state": "revised",
            "namespace": NS,
            "source_uri": OPEN_SRC[1],
            "title": "Refunds",
            "revision": 3,
            "revision_now": 4,
        },
        {
            "readable": False,
            "state": "revised",
            "namespace": "",
            "source_uri": "",
            "title": "",
            "revision": 0,
            "revision_now": 0,
        },
    ]
    outs = marks_read.mark_outs(doc, owner=TextOwner(kind="loom"), mode="publish")
    (mark,) = [o.model_dump(mode="json") for o in outs]
    assert [p["source"]["readable"] for p in mark["parts"]] == [True, False]
    assert "one you cannot read changed;" in mark["note"]
    hit = _hit()
    page = hit_marks.ServedPage({PAGE: doc}, {})
    hit_marks.apply([hit], {PAGE: _title_row(PAGE, "Summary")}, page, order="recent")
    assert [c.model_dump() for c in hit.derived_from_changes] == got
    _no_hidden_name([got, mark, hit.model_dump(mode="json")])


@pytest.mark.asyncio
async def test_a_source_back_to_the_text_used_reads_returned_while_its_part_is_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The edge reads live again once the source is back; its open part says `returned`
    and the revision a confirm must send, on a read of marks and on inspect's read."""
    revised = _source_mark((_edge("e1", OPEN_SRC), TargetHead(4, "h4", "-", False)))
    was_revised = _edge("e1", OPEN_SRC, state="revised", target_revision_now=4)
    returned = _source_mark((was_revised, TargetHead(5, "h3", "-", False)), over=revised)
    back = _edge("e1", OPEN_SRC, state="live", target_revision_now=5)
    links = await links_read.serve(ORG, PageLinks({PAGE: [back]}))
    doc = _served(links, returned)
    (src,) = links_read.derived_from_out(doc.sources)
    assert (src.state, src.revision, src.revision_now) == ("returned", 3, 5)
    (plain,) = links_read.derived_from_out(links.sources(PAGE))
    assert (plain.state, plain.revision_now) == ("live", 0)

    async def of_documents(org: str, docs: Any, **_: Any) -> list[LinkRow]:
        return [back]

    async def open_of_documents(org: str, docs: Any) -> dict[Any, list[Mark]]:
        assert docs == [PAGE]
        return {PAGE: [returned]}

    monkeypatch.setattr(document_links, "of_documents", of_documents)
    monkeypatch.setattr(document_marks, "open_of_documents", open_of_documents)
    assert await links_read.derived_from(ORG, [PAGE]) == {PAGE: [src]}


def _dependants(target: tuple[str, str], n: int, namespace: str = NS) -> list[LinkRow]:
    return [
        _edge(f"{target[1]}-{namespace}-{i}", target, (namespace, f"kb/{target[1]}-p{i:03}.md"))
        for i in range(n)
    ]


class _Naming:
    """`document_links.naming` over the edges a test sets, each call's bounds kept."""

    def __init__(self) -> None:
        self.edges: list[LinkRow] = []
        self.calls: list[tuple[int, int | None]] = []

    async def read(
        self, org: str, targets: Any, *, kind: str, limit: int, per_target: int | None = None
    ) -> list[LinkRow]:
        self.calls.append((limit, per_target))
        taken = dict.fromkeys(targets, 0)
        out = []
        for e in sorted(self.edges, key=lambda e: (e["namespace"], e["source_uri"])):
            t = (e["target_namespace"], e["target_uri"])
            if t in taken and (per_target is None or taken[t] < per_target):
                taken[t] += 1
                out.append(e)
        return out[:limit]


@pytest.fixture
def naming(monkeypatch: pytest.MonkeyPatch) -> _Naming:
    fake = _Naming()
    monkeypatch.setattr(document_links, "naming", fake.read)
    return fake


@pytest.mark.asyncio
async def test_derived_into_lists_readable_dependants_only(naming: _Naming) -> None:
    """The pages in a namespace the caller cannot read are neither listed nor counted:
    two readable and 20 unreadable dependants list two, with no `more`."""
    naming.edges = _dependants(OPEN_SRC, 2) + _dependants(OPEN_SRC, 20, SECRET)
    listed, more = (await links_read.derived_into(ORG, [OPEN_SRC]))[OPEN_SRC]
    assert [d.namespace for d in listed] == [NS, NS] and more is False
    _no_hidden_name([d.model_dump() for d in listed])


@pytest.mark.asyncio
async def test_derived_into_reads_a_share_of_each_document(naming: _Naming) -> None:
    """A document with 150 dependants lists 100 and says more exist; one listed beside it
    still lists its own two."""
    quiet = (NS, "kb/quiet.md")
    naming.edges = _dependants(OPEN_SRC, 150) + _dependants(quiet, 2)
    into = await links_read.derived_into(ORG, [OPEN_SRC, quiet])
    assert (len(into[OPEN_SRC][0]), into[OPEN_SRC][1]) == (100, True)
    assert (len(into[quiet][0]), into[quiet][1]) == (2, False)
    assert naming.calls == [(202, 101)]


@pytest.mark.asyncio
async def test_derived_into_reads_past_the_dependants_it_does_not_list(
    naming: _Naming, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deleted page keeps its edges live: 150 dependants whose first 101 by address hold
    20 deleted pages still list 100 and say more exist, from a second read twice as wide;
    with 140 deleted, the ten live ones are listed and no more."""
    naming.edges = _dependants(OPEN_SRC, 150)
    pages = sorted((e["namespace"], e["source_uri"]) for e in naming.edges)
    deleted = set(pages[:20])

    async def page_documents(org: str, addresses: Any) -> list[PageDocument]:
        return [_title_row(a, "Title") for a in addresses if a not in deleted]

    monkeypatch.setattr(documents, "page_documents", page_documents)
    listed, more = (await links_read.derived_into(ORG, [OPEN_SRC]))[OPEN_SRC]
    assert [(d.namespace, d.source_uri) for d in listed] == pages[20:120] and more is True
    assert naming.calls == [(101, 101), (202, 202)]
    deleted = set(pages[:140])
    listed, more = (await links_read.derived_into(ORG, [OPEN_SRC]))[OPEN_SRC]
    assert [(d.namespace, d.source_uri) for d in listed] == pages[140:] and more is False


async def test_a_drafts_review_refuses_a_source_its_publish_could_not_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A draft's review serves each source it names as its publish judges it: a deleted
    source, or one named past its head, is recorded only where a live edge of the page
    already holds it at that revision, and is otherwise served unreadable, as one the
    publish refuses, so no review lists a source whose publish answers 422. A replaces
    edge naming a source at that revision does not hold it."""
    from server.knowledge.api.models_anchors import DerivedFromIn

    kept, deleted, ahead, live = ((NS, f"kb/{n}.md") for n in ("kept", "deleted", "ahead", "live"))
    held = {
        kept: TargetHead(4, "h4", "-", True),
        deleted: TargetHead(5, "h5", "-", True),
        ahead: TargetHead(2, "h2", "-", False),
        live: TargetHead(3, "h3", "-", False),
    }

    async def readable(_org: str, targets: Any) -> set[tuple[str, str]]:
        return set(targets)

    async def heads(_org: str, targets: Any) -> dict[tuple[str, str], TargetHead]:
        return {t: held[t] for t in targets}

    async def titles(_org: str, targets: Any) -> dict[tuple[str, str], str]:
        return {}

    monkeypatch.setattr(link_targets, "readable", readable)
    monkeypatch.setattr(link_targets, "heads", heads)
    monkeypatch.setattr(links_read, "titles", titles)
    sent = [
        DerivedFromIn(source_uri=uri, revision=r)
        for (_, uri), r in ((kept, 2), (deleted, 5), (ahead, 3), (live, 3))
    ]
    edges = [
        _edge("e1", kept, target_revision=2),
        _edge("r1", deleted, kind="replaces", declared_by="field", target_revision=5),
    ]
    served = await links_read.named_sources(ORG, PAGE, sent, edges)
    assert [(s.readable, s.state, s.source_uri) for s in served] == [
        (True, "deleted", kept[1]),
        (True, "live", live[1]),
        (False, "deleted", ""),
        (False, "revised", ""),
    ]


async def test_a_drafts_review_names_the_links_its_publish_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a draft's review hides the links its publish ends: a `replaces` subset
    stops replacing the field's other documents, which readers find again, and a
    `derived_from` subset stops recording the sources it leaves out; each is served as
    the reviewer may know of it, a document they cannot read without its address. Fails
    too when a review whose publish ends nothing reads anything: the caller read the
    page's edges."""
    from server.knowledge.api.models_anchors import DerivedFromIn

    kept, dropped = (NS, "kb/kept.md"), (NS, "kb/dropped.md")
    edges = [
        _edge("r1", kept, kind="replaces", declared_by="field"),
        _edge("r2", dropped, kind="replaces", declared_by="field"),
        _edge("r3", HIDDEN_SRC, kind="replaces", declared_by="field"),
        _edge("s1", OPEN_SRC),
        _edge("s2", dropped),
    ]
    reads: list[str] = []

    async def readable(_org: str, targets: Any) -> set[tuple[str, str]]:
        reads.append("readable")
        return {t for t in targets if t != HIDDEN_SRC}

    async def page_documents(_org: str, addresses: Any) -> list[PageDocument]:
        reads.append("documents")
        return [_title_row(a, "Dropped") for a in addresses if a == dropped]

    monkeypatch.setattr(link_targets, "readable", readable)
    monkeypatch.setattr(documents, "page_documents", page_documents)
    sources = [DerivedFromIn(source_uri=OPEN_SRC[1], revision=3)]
    unreplaced, unrecorded = await links_read.ended(
        ORG, PAGE, edges, sources=sources, field={kept}, frontmatter=set()
    )
    assert [(r.readable, r.source_uri, r.title, r.live) for r in unreplaced] == [
        (True, dropped[1], "Dropped", True),
        (False, "", "", False),
    ]
    assert [(s.readable, s.source_uri, s.title) for s in unrecorded] == [
        (True, dropped[1], "Dropped")
    ]
    reads.clear()
    nothing = await links_read.ended(ORG, PAGE, edges, sources=None, field=None, frontmatter=set())
    assert (nothing, reads) == (([], []), [])
