"""What a write's `derived_from` may name: a source the caller reads, at its live revision
or an older one; a deleted source only where the page already links it at that revision.
What its `replaces` and its frontmatter may name: a document the caller can write, live,
deleted in the same namespace for no one user, or deleted and already replaced by the page.

A defect these fail on: a refusal whose text says whether the source exists (a caller
learns of a document it cannot read); a deleted source newly linked; a rebuild refused
for keeping a deleted source the page already names; an unverified permission read as a
refusal instead of a retry; a reindexed source named at its old revision read with no
first revision of its text; a namespace's addresses bound in one list past what a form
field carries; a document replaced in a namespace the writer only reads, also where a
source or another document names the same address; a link to a document deleted since
that the replacer's next save ends; a frontmatter entry that refuses its write; a worker's
parse that links another namespace's document with no caller to check."""

from __future__ import annotations

from typing import Any

import pytest

from server.auth.authz import Role
from server.core import ch_params
from server.core.errors import BackendUnavailableError, ValidationError
from server.knowledge.api.models_anchors import DerivedFromIn
from server.knowledge.app import link_targets
from server.knowledge.domain import document_links as rules
from server.knowledge.domain.document_links import TargetHead
from server.knowledge.store.documents import DocumentHead

ORG, NS, PAGE = "acme", "docs", "kb/summary.md"
HIDDEN = "private"


class _World:
    """Heads by address, namespaces the caller reads, the page's live edges."""

    def __init__(self) -> None:
        self.heads: dict[tuple[str, str], DocumentHead] = {
            (NS, "kb/a.md"): DocumentHead(41, "h3", "-", 3),
            (NS, "kb/gone.md"): DocumentHead(42, "h5", "-", 5, deleted=True),
            (HIDDEN, "kb/a.md"): DocumentHead(43, "h1", "-", 1),
        }
        self.reach: dict[str, bool | None] = {NS: True, HIDDEN: False}
        self.writes: dict[str, bool | None] = {NS: True, HIDDEN: False}
        self.edges: list[dict[str, Any]] = []
        self.parses: dict[tuple[str, str], dict[str, Any]] = {}
        self.reads: list[list[str]] = []  # the addresses of each heads read
        self.parse_reads: list[list[tuple[str, str]]] = []  # those of each parse-record read
        self.transport = "http"

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async def row_reach(org: str, ns: str, role: Role) -> bool | None:
            held = self.writes if role is Role.WRITER else self.reach
            return held.get(ns, False)

        async def served(org: str, ns: str, uris: list[str]) -> list[str]:
            return list(uris)

        async def document_heads(
            org: str, ns: str, uris: list[str], *, deleted: bool
        ) -> dict[str, DocumentHead]:
            self.reads.append(list(uris))
            found = {u: self.heads[(ns, u)] for u in uris if (ns, u) in self.heads}
            return {u: h for u, h in found.items() if deleted or not h.deleted}

        world = self

        class ParsesCH:
            async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
                keys = params["keys"]
                world.parse_reads.append(list(keys))
                found = [k for k in keys if k in world.parses]
                return [
                    {"namespace": ns, "source_uri": u, **world.parses[(ns, u)]} for ns, u in found
                ]

        async def of_documents(
            org: str, docs: list[tuple[str, str]], *, kinds: Any
        ) -> list[dict[str, Any]]:
            return [
                e
                for e in self.edges
                if (e["namespace"], e["source_uri"]) in docs and e["kind"] in kinds
            ]

        def call_transport() -> str:
            return self.transport

        monkeypatch.setattr(link_targets, "row_reach", row_reach)
        monkeypatch.setattr(link_targets.copy_freshness, "served", served)
        monkeypatch.setattr(link_targets.documents, "document_heads", document_heads)
        monkeypatch.setattr(link_targets.document_parses, "_default_client", ParsesCH)
        monkeypatch.setattr(link_targets.document_links, "of_documents", of_documents)
        monkeypatch.setattr(link_targets, "call_transport", call_transport)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()
    w.install(monkeypatch)
    return w


def _src(uri: str, revision: int, namespace: str | None = None) -> DerivedFromIn:
    return DerivedFromIn(namespace=namespace, source_uri=uri, revision=revision)


def _link(kind: str, namespace: str, uri: str, revision: int = 0) -> dict[str, Any]:
    """A live edge of the page, as the edges read returns it."""
    return {
        "namespace": NS,
        "source_uri": PAGE,
        "kind": kind,
        "target_namespace": namespace,
        "target_uri": uri,
        "target_revision": revision,
    }


async def _refusal(*sent: DerivedFromIn) -> ValidationError:
    with pytest.raises(ValidationError) as caught:
        await link_targets.resolve(ORG, NS, PAGE, derived_from=list(sent))
    return caught.value


@pytest.mark.asyncio
async def test_a_source_at_its_live_or_an_older_revision_resolves(world: _World) -> None:
    plan = await link_targets.resolve(ORG, NS, PAGE, derived_from=[_src("kb/a.md", 2)])
    assert plan is not None
    (r,) = plan.derived_from
    assert (r.index, r.namespace, r.source_uri, r.revision) == (0, NS, "kb/a.md", 2)
    assert r.head == TargetHead(3, "h3", "-", False, 0)
    assert await link_targets.resolve(ORG, NS, PAGE, derived_from=None) is None
    assert await link_targets.resolve(ORG, NS, PAGE, derived_from=[]) == link_targets.LinkPlan(())


@pytest.mark.asyncio
async def test_many_long_addresses_are_read_a_form_field_at_a_time(world: _World) -> None:
    """Fails when a namespace's addresses, or the parse records of what was found, go in
    one bound list: past ClickHouse's field limit the read fails, and the links leg fails
    on that page on every pass."""
    uris = [f"kb/{i:04d}/{'x' * 300}.md" for i in range(1000)]
    world.heads |= {
        (NS, u): DocumentHead(i, "h", "-", 1, deleted=i % 2 == 1) for i, u in enumerate(uris)
    }
    targets = [(NS, u) for u in uris]
    live = await link_targets.document_heads(ORG, targets)
    assert set(live) == set(targets[::2])
    assert len(world.reads) > 1 and all(ch_params.fits(read) for read in world.reads)
    assert sorted(u for read in world.reads for u in read) == uris
    world.reads.clear()
    assert len(await link_targets.heads(ORG, targets)) == len(uris)
    for reads in (world.reads, world.parse_reads):
        assert len(reads) > 1 and all(ch_params.fits(read) for read in reads)
    assert [k for read in world.parse_reads for k in read] == targets


@pytest.mark.asyncio
async def test_every_unusable_source_is_refused_with_one_text(world: _World) -> None:
    refusals = [
        await _refusal(_src("kb/missing.md", 1)),
        await _refusal(_src("kb/a.md", 1, HIDDEN)),
        await _refusal(_src("kb/a.md", 4)),
        await _refusal(_src("kb/gone.md", 5)),
        await _refusal(_src(PAGE, 1)),
    ]
    details = {tuple(sorted(r.to_detail().items())) for r in refusals}
    assert len(details) == 1, details
    detail = refusals[0].to_detail()
    assert (detail["reason"], detail["index"]) == ("derived_from_unknown", 0)
    assert "derived_from[0]" in detail["message"]
    assert HIDDEN not in detail["message"] and "kb/" not in detail["message"]


@pytest.mark.asyncio
async def test_a_second_entry_for_one_source_is_refused_at_its_index(world: _World) -> None:
    refusal = await _refusal(_src("kb/a.md", 3), _src("kb/a.md", 2, NS))
    assert refusal.extra["index"] == 1 and "derived_from[1]" in refusal.message


@pytest.mark.asyncio
async def test_a_deleted_source_resolves_only_where_the_page_links_it_at_that_revision(
    world: _World,
) -> None:
    world.edges = [_link("derived_from", NS, "kb/gone.md", 4)]
    plan = await link_targets.resolve(ORG, NS, PAGE, derived_from=[_src("kb/gone.md", 4)])
    assert plan is not None and plan.derived_from[0].head.deleted
    await _refusal(_src("kb/gone.md", 5))


@pytest.mark.asyncio
async def test_an_unverified_permission_is_a_retry(world: _World) -> None:
    world.reach[HIDDEN] = None
    with pytest.raises(BackendUnavailableError):
        await link_targets.resolve(ORG, NS, PAGE, derived_from=[_src("kb/a.md", 1, HIDDEN)])


@pytest.mark.asyncio
async def test_a_bulk_refusal_names_its_entry(world: _World) -> None:
    with pytest.raises(ValidationError) as caught:
        await link_targets.resolve_many(
            ORG,
            NS,
            [
                link_targets.LinkEntry("kb/one.md"),
                link_targets.LinkEntry("kb/two.md", [_src("kb/missing.md", 1)]),
            ],
        )
    assert caught.value.extra == {"reason": "derived_from_unknown", "index": 0, "entry": 1}
    assert "entries[1].derived_from[0]" in caught.value.message


@pytest.mark.asyncio
async def test_a_bulk_address_fault_is_named_before_an_earlier_entrys_unusable_source(
    world: _World,
) -> None:
    """An address fault needs no read, so it is found before any entry's source is read:
    a later entry naming its own page is refused over an earlier one's missing source."""
    with pytest.raises(ValidationError) as caught:
        await link_targets.resolve_many(
            ORG,
            NS,
            [
                link_targets.LinkEntry("kb/one.md", [_src("kb/missing.md", 1)]),
                link_targets.LinkEntry("kb/two.md", [_src("kb/two.md", 1)]),
            ],
        )
    assert caught.value.extra == {"reason": "derived_from_unknown", "index": 0, "entry": 1}


@pytest.mark.asyncio
async def test_a_bulk_refusal_names_the_first_malformed_entry_whichever_field_it_is(
    world: _World,
) -> None:
    with pytest.raises(ValidationError) as caught:
        await link_targets.resolve_many(
            ORG,
            NS,
            [
                link_targets.LinkEntry("kb/one.md", replaces=["knowledge:Not A Namespace/x.md"]),
                link_targets.LinkEntry("kb/two.md", [_src("kb/two.md", 1)]),
            ],
        )
    assert caught.value.extra == {"reason": "replaces_unknown", "index": 0, "entry": 0}


@pytest.mark.asyncio
async def test_a_reindexed_source_reads_the_first_revision_of_its_text(world: _World) -> None:
    world.heads[(NS, "kb/a.md")] = DocumentHead(44, "h3", "-", 4)
    world.parses[(NS, "kb/a.md")] = {
        "revision": 3,
        "content_sha256": "h3",
        "doc_version": 40,
        "tombstoned_at": None,
    }
    heads = await link_targets.heads(ORG, [(NS, "kb/a.md")])
    head = heads[(NS, "kb/a.md")]
    assert head == TargetHead(4, "h3", "-", False, 3)
    assert head.holds_live_text(3) and not head.holds_live_text(2)


@pytest.mark.asyncio
async def test_readable_leaves_out_what_the_caller_cannot_read(world: _World) -> None:
    world.reach["unverified"] = None
    got = await link_targets.readable(
        ORG, [(NS, "kb/a.md"), (HIDDEN, "kb/a.md"), ("unverified", "kb/x.md")]
    )
    assert got == {(NS, "kb/a.md")}
    with pytest.raises(BackendUnavailableError):
        await link_targets.readable(ORG, [("unverified", "kb/x.md")], verified=True)


async def _replaces_refusal(*sent: str) -> ValidationError:
    with pytest.raises(ValidationError) as caught:
        await link_targets.resolve(ORG, NS, PAGE, derived_from=None, replaces=list(sent))
    return caught.value


@pytest.mark.asyncio
async def test_a_replaced_document_resolves_in_its_namespace_or_one_the_writer_can_write(
    world: _World,
) -> None:
    world.writes["team"] = True
    world.heads[("team", "kb/old.md")] = DocumentHead(45, "h2", "-", 2)
    plan = await link_targets.resolve(
        ORG, NS, PAGE, derived_from=None, replaces=["kb/a.md", "knowledge:team/kb/old.md"]
    )
    assert plan is not None and plan.derived_from is None
    assert [(r.index, r.namespace, r.source_uri, r.declared, r.linked) for r in plan.replaces] == [
        (0, NS, "kb/a.md", "kb/a.md", False),
        (1, "team", "kb/old.md", "knowledge:team/kb/old.md", False),
    ]
    empty = await link_targets.resolve(ORG, NS, PAGE, derived_from=None, replaces=[])
    assert empty == link_targets.LinkPlan(None, ())


@pytest.mark.asyncio
async def test_every_unusable_replaced_document_is_refused_with_one_text(world: _World) -> None:
    world.reach["readonly"] = True
    world.writes["readonly"] = False
    world.heads[("readonly", "kb/a.md")] = DocumentHead(46, "h1", "-", 1)
    world.heads[("team", "kb/gone.md")] = DocumentHead(47, "h1", "-", 1, deleted=True)
    world.writes["team"] = True
    world.heads[(NS, "kb/mine.md")] = DocumentHead(48, "h1", "ada", 1, deleted=True)
    refusals = [
        await _replaces_refusal("kb/missing.md"),
        await _replaces_refusal("knowledge:readonly/kb/a.md"),
        await _replaces_refusal(f"knowledge:{HIDDEN}/kb/a.md"),
        await _replaces_refusal("knowledge:team/kb/gone.md"),
        await _replaces_refusal("kb/mine.md"),
        await _replaces_refusal("knowledge:Not A Namespace/kb/a.md"),
        await _replaces_refusal(PAGE),
    ]
    details = {tuple(sorted(r.to_detail().items())) for r in refusals}
    assert len(details) == 1, details
    detail = refusals[0].to_detail()
    assert (detail["reason"], detail["index"]) == ("replaces_unknown", 0)
    assert "replaces[0]" in detail["message"] and "kb/" not in detail["message"]
    second = await _replaces_refusal("kb/a.md", "kb/a.md")
    assert second.extra["index"] == 1


@pytest.mark.asyncio
async def test_a_document_deleted_first_in_a_rename_can_be_replaced(world: _World) -> None:
    plan = await link_targets.resolve(ORG, NS, PAGE, derived_from=None, replaces=["kb/gone.md"])
    assert plan is not None and plan.replaces is not None
    assert plan.replaces[0].head.deleted


@pytest.mark.asyncio
async def test_an_unverified_write_grant_is_a_retry(world: _World) -> None:
    world.writes["team"] = None
    with pytest.raises(BackendUnavailableError):
        await link_targets.resolve(
            ORG, NS, PAGE, derived_from=None, replaces=["knowledge:team/kb/a.md"]
        )


@pytest.mark.asyncio
async def test_a_source_lends_no_write_grant_to_the_document_a_write_replaces(
    world: _World,
) -> None:
    world.reach["readonly"] = True
    world.writes["readonly"] = False
    world.heads[("readonly", "kb/a.md")] = DocumentHead(46, "h1", "-", 1)
    source, target = _src("kb/a.md", 1, "readonly"), "knowledge:readonly/kb/a.md"
    with pytest.raises(ValidationError) as one:
        await link_targets.resolve(ORG, NS, PAGE, derived_from=[source], replaces=[target])
    assert one.value.extra == {"reason": "replaces_unknown", "index": 0}
    with pytest.raises(ValidationError) as bulk:
        await link_targets.resolve_many(
            ORG,
            NS,
            [
                link_targets.LinkEntry("kb/one.md", derived_from=[source]),
                link_targets.LinkEntry("kb/two.md", replaces=[target]),
            ],
        )
    assert bulk.value.extra == {"reason": "replaces_unknown", "index": 0, "entry": 1}


@pytest.mark.asyncio
async def test_a_deleted_document_the_page_already_replaces_stays_replaced(
    world: _World,
) -> None:
    world.writes["team"] = True
    world.heads[("team", "kb/gone.md")] = DocumentHead(47, "h1", "-", 1, deleted=True)
    world.heads[(NS, "kb/mine.md")] = DocumentHead(48, "h1", "ada", 1, deleted=True)
    world.edges = [_link("replaces", "team", "kb/gone.md"), _link("replaces", NS, "kb/mine.md")]
    plan = await link_targets.resolve(
        ORG, NS, PAGE, derived_from=None, replaces=["knowledge:team/kb/gone.md", "kb/mine.md"]
    )
    assert plan is not None and plan.replaces is not None
    # each is `linked`: the write closes none of its marks
    assert [(r.namespace, r.source_uri, r.head.deleted, r.linked) for r in plan.replaces] == [
        ("team", "kb/gone.md", True, True),
        (NS, "kb/mine.md", True, True),
    ]
    world.writes["team"] = False  # the grant is still needed
    await _replaces_refusal("knowledge:team/kb/gone.md")


def _declared(*links: tuple[str, str], key: tuple[str, str] = (NS, PAGE)) -> link_targets.Declared:
    return link_targets.Declared(key, (), links)


def _stored(namespace: str, uri: str) -> rules.EdgeFacts:
    """A live frontmatter replaces edge of the page."""
    return rules.EdgeFacts(
        edge_id=f"e-{uri}",
        kind="replaces",
        declared_by="frontmatter",
        target_namespace=namespace,
        target_uri=uri,
        target_key=rules.target_key(ORG, namespace, uri),
        target_user_id="-",
        target_revision=0,
        target_sha256="",
        state="live",
        target_revision_now=0,
        row_version=1,
    )


@pytest.mark.asyncio
async def test_frontmatter_entries_never_refuse_and_warn_for_each_not_linked(
    world: _World,
) -> None:
    world.writes["team"] = True
    world.heads[("team", "kb/old.md")] = DocumentHead(45, "h2", "-", 2)
    doc = _declared(
        ("replaces", "kb/a.md"),
        ("supersedes", "knowledge:team/kb/old.md"),
        ("replaces", "kb/missing.md"),
        ("supersedes", "knowledge:Bad Name/x.md"),
        ("replaces", "kb/a.md"),
    )
    got = await link_targets.frontmatter_targets(ORG, [doc], {})
    assert [(r.target_namespace, r.target_uri) for r in got.resolved[doc.key]] == [
        (NS, "kb/a.md"),
        ("team", "kb/old.md"),
    ]
    assert [(w.code, w.key, w.declared, w.detail) for w in got.warnings[doc.key]] == [
        ("bad_syntax", "supersedes", "knowledge:Bad Name/x.md", "not a namespace"),
        ("replaces_unknown", "replaces", "kb/missing.md", ""),
    ]


@pytest.mark.asyncio
async def test_frontmatter_past_the_bound_warns_once(world: _World) -> None:
    doc = _declared(*[("replaces", f"kb/{i}.md") for i in range(11)], ("supersedes", "kb/x.md"))
    got = await link_targets.frontmatter_targets(ORG, [doc], {})
    (limit,) = [w for w in got.warnings[doc.key] if w.code == "limit_exceeded"]
    assert (limit.key, limit.detail) == ("replaces", "12")


@pytest.mark.asyncio
async def test_a_worker_parse_keeps_another_namespace_link_and_never_checks_its_grant(
    world: _World,
) -> None:
    world.transport = ""
    world.writes["team"] = True
    world.heads[("team", "kb/old.md")] = DocumentHead(45, "h2", "-", 2)
    world.heads[("team", "kb/new.md")] = DocumentHead(49, "h1", "-", 1)
    doc = _declared(
        ("replaces", "knowledge:team/kb/old.md"), ("replaces", "knowledge:team/kb/new.md")
    )
    got = await link_targets.frontmatter_targets(
        ORG, [doc], {doc.key: [_stored("team", "kb/old.md")]}
    )
    assert [r.target_uri for r in got.resolved[doc.key]] == ["kb/old.md"]
    ((code, detail),) = [(w.code, w.detail) for w in got.warnings[doc.key]]
    assert (code, detail) == ("replaces_unknown", rules.UNVERIFIED)


@pytest.mark.asyncio
async def test_frontmatter_keeps_a_deleted_document_it_already_replaces(world: _World) -> None:
    world.writes["team"] = True
    world.heads[("team", "kb/gone.md")] = DocumentHead(47, "h1", "-", 1, deleted=True)
    doc = _declared(("supersedes", "knowledge:team/kb/gone.md"))
    got = await link_targets.frontmatter_targets(
        ORG, [doc], {doc.key: [_stored("team", "kb/gone.md")]}
    )
    assert [r.target_uri for r in got.resolved[doc.key]] == ["kb/gone.md"]
    assert got.warnings[doc.key] == []
    fresh = await link_targets.frontmatter_targets(ORG, [doc], {})
    assert [w.code for w in fresh.warnings[doc.key]] == ["replaces_unknown"]


@pytest.mark.asyncio
async def test_frontmatter_needs_the_write_grant_where_another_document_names_its_own(
    world: _World,
) -> None:
    world.heads[("readonly", "kb/a.md")] = DocumentHead(46, "h1", "-", 1)
    neighbour = _declared(("replaces", "kb/a.md"), key=("readonly", "kb/b.md"))
    doc = _declared(("replaces", "knowledge:readonly/kb/a.md"))
    world.writes["readonly"] = False
    got = await link_targets.frontmatter_targets(ORG, [neighbour, doc], {})
    assert [r.target_uri for r in got.resolved[neighbour.key]] == ["kb/a.md"]
    assert got.resolved[doc.key] == []
    assert [(w.code, w.detail) for w in got.warnings[doc.key]] == [("replaces_unknown", "")]


@pytest.mark.asyncio
async def test_the_review_judges_what_the_frontmatter_replaces_beside_the_field(
    world: _World,
) -> None:
    """A declaration in the text cannot pass review: `judged` adds to a write's `replaces`
    the documents its frontmatter would link, each `linked` when the page replaces it
    already, and leaves out what the field names, what its parse would not link, and a
    write whose frontmatter names nothing. A grant it cannot verify is a retry."""
    world.writes["team"] = True
    world.heads[("team", "kb/old.md")] = DocumentHead(45, "h2", "-", 2)
    world.edges = [_link("replaces", "team", "kb/old.md")]
    field = await link_targets.resolve(ORG, NS, PAGE, derived_from=None, replaces=["kb/a.md"])
    doc = _declared(
        ("replaces", "kb/a.md"),
        ("supersedes", "knowledge:team/kb/old.md"),
        ("replaces", "kb/missing.md"),
        ("replaces", f"knowledge:{HIDDEN}/kb/a.md"),
    )
    plain = _declared(key=(NS, "kb/plain.md"))
    plan, none = await link_targets.judged(ORG, [doc, plain], [field, None])
    assert none is None and plan is not None and plan.replaces is not None
    assert [(t.namespace, t.source_uri, t.declared, t.linked) for t in plan.replaces] == [
        (NS, "kb/a.md", "kb/a.md", False),
        ("team", "kb/old.md", "knowledge:team/kb/old.md", True),
    ]
    world.writes["team"] = None
    with pytest.raises(BackendUnavailableError):
        await link_targets.judged(ORG, [doc], [None])


@pytest.mark.asyncio
async def test_a_drafts_review_lists_only_what_publishing_newly_replaces(world: _World) -> None:
    """`newly_replaced` names each document the field or the frontmatter names once, and
    leaves out one the page replaces already, a deleted one its parse would not link and
    one in a namespace the reader cannot write: a typo fix of a page that replaces others
    marks nothing replaced. It names the field's entries the write could not link, which
    refuse it, and none of the frontmatter's."""
    world.writes["team"] = True
    world.heads[("team", "kb/old.md")] = DocumentHead(45, "h2", "-", 2)
    world.heads[("team", "kb/gone.md")] = DocumentHead(46, "h1", "-", 1, deleted=True)
    world.edges = [_link("replaces", "team", "kb/old.md")]
    doc = _declared(
        ("replaces", "kb/a.md"),
        ("supersedes", "knowledge:team/kb/old.md"),
        ("replaces", "knowledge:team/kb/gone.md"),
        ("replaces", "kb/gone.md"),
    )
    field = ["kb/a.md", f"knowledge:{HIDDEN}/kb/a.md", "knowledge:team/kb/old.md"]
    newly, refused = await link_targets.newly_replaced(ORG, doc, field)
    assert [(t.namespace, t.source_uri, t.linked) for t in newly] == [
        (NS, "kb/a.md", False),
        (NS, "kb/gone.md", False),
    ]
    assert refused == [(HIDDEN, "kb/a.md")]
    gone = await link_targets.newly_replaced(ORG, doc, ["knowledge:team/kb/gone.md"])
    assert gone[1] == [("team", "kb/gone.md")]
    typo_fix = _declared(("supersedes", "knowledge:team/kb/old.md"))
    assert await link_targets.newly_replaced(ORG, typo_fix, []) == ([], [])
