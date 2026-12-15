"""The read side of document links: a page of documents' edges, and what one reader may
know of the documents they name (FR-37, FR-37a, FR-39, FR-40).

`page_links` reads the edges the documents declare and, when asked, the replaces edges
naming them; `serve` decides, in one readability read for every document those name and
one read of the live ones, what each edge says to the reader: a source they cannot read,
or one that is no longer available, is named by its state alone, and so is a replacer
they cannot read. `page_served` does both for a read of marks, and a failed read serves
the page without its sources and replacers. `derived_from` serves the same sources to a
read without marks, `derived_into` lists the readable live pages built from a document,
and `replacers` each document's live replacer.
"""

from __future__ import annotations

import asyncio
from collections import Counter, defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Literal, cast

from server.core import ch_params
from server.core.error_summary import error_summary
from server.knowledge.api.models_anchors import (
    DerivedFromIn,
    DerivedFromOut,
    DerivedIntoOut,
    ReplacedByOut,
    ReplacesOut,
)
from server.knowledge.app import link_targets
from server.knowledge.app.link_targets import Address
from server.knowledge.domain import document_links as rules
from server.knowledge.domain import marks
from server.knowledge.domain.document_links import Kind
from server.knowledge.domain.mark_notes import ServedReplacer, ServedSource
from server.knowledge.domain.marks import Part
from server.knowledge.store import document_links, document_marks, documents
from server.knowledge.store.document_links import LinkRow
from server.observability import degradations

Key = tuple[str, str]  # (namespace, source_uri) of a page
Into = tuple[list[DerivedIntoOut], bool]  # the pages built from a document; more exist
_SourceState = Literal["live", "revised", "deleted", "gone", "returned"]
_UNSHOWN = ("", "", "", "", 0, 0)  # what an unreadable source leaves out
DERIVED_INTO_LISTED = 100  # not a setting: the pages built from a document inspect lists


@dataclass(frozen=True)
class PageLinks:
    """The edges a page of documents declares, by document, and the replaces edges naming
    one of them."""

    declared: Mapping[Key, Sequence[LinkRow]]
    naming: Sequence[LinkRow] = ()


@dataclass(frozen=True)
class ServedLinks:
    """A page's edges as one reader is told them."""

    by_edge: Mapping[str, ServedSource]  # derived_from edge id -> its source
    derived_from: Mapping[Key, tuple[str, ...]]  # page -> its live derived_from edges' ids
    read: bool = True  # False: the read failed: the pages' sources and replacers are unknown
    replaced_by: Mapping[Key, ServedReplacer] = field(default_factory=dict)
    replaces: Mapping[Key, tuple[ReplacesOut, ...]] = field(default_factory=dict)
    # replaces edge id -> its replacer, live or not: what a `replaced` close names
    replacer_of_edge: Mapping[str, ServedReplacer] = field(default_factory=dict)

    def sources_total(self, key: Key) -> int:
        return len(self.derived_from.get(key, ()))

    def sources(
        self, key: Key, open_parts: Mapping[str, Part] | None = None
    ) -> tuple[ServedSource, ...]:
        """The page's live edges' sources; one whose edge an open source part names
        (`open_parts`, by edge id) in the state and revisions the part holds, which only
        a part has for a source back to the text used (`returned`)."""
        parts = open_parts or {}
        return tuple(
            self.of_part(parts[e]) if e in parts else self.by_edge[e]
            for e in self.derived_from.get(key, ())
        )

    def of_part(self, p: Part) -> ServedSource:
        """A source part's source, in the state and revisions the part holds."""
        src = self.by_edge.get(p["key"])
        if src is None or not src.readable:
            return ServedSource(False, p["state"], *_UNSHOWN)
        return replace(
            src, state=p["state"], revision=p["revision_used"], revision_now=p["revision_now"]
        )


NO_LINKS = ServedLinks({}, {})
LINKS_UNREAD = ServedLinks({}, {}, read=False)


async def page_links(
    org: str,
    docs: Sequence[Key],
    *,
    include_ended: bool = False,
    replaces: bool = False,
    replaced_by: bool = False,
) -> PageLinks:
    """The derived_from edges each of `docs` declares, and with `replaces` its replaces
    edges: its live ones, or with `include_ended` each edge's newest version (a history
    names ended ones). With `replaced_by`, the replaces edges naming one of `docs`, the
    same way."""
    kinds: tuple[Kind, ...] = document_links.BOTH_KINDS if replaces else ("derived_from",)
    rows, naming = await asyncio.gather(
        document_links.of_documents(org, docs, kinds=kinds, include_ended=include_ended),
        _naming(org, docs, include_ended=include_ended) if replaced_by else _nothing(),
    )
    out: dict[Key, list[LinkRow]] = defaultdict(list)
    for r in rows:
        out[(r["namespace"], r["source_uri"])].append(r)
    return PageLinks(dict(out), naming)


async def _naming(org: str, docs: Sequence[Key], *, include_ended: bool = False) -> list[LinkRow]:
    return await document_links.naming(
        org, docs, kind="replaces", limit=document_links.NAMING_MAX, include_ended=include_ended
    )


async def _nothing() -> list[LinkRow]:
    return []


def _served(edge: LinkRow, readable: set[Address], titles: Mapping[Address, str]) -> ServedSource:
    state = rules.served_state(document_links.facts(edge))
    target = (edge["target_namespace"], edge["target_uri"])
    if state == "gone" or target not in readable:
        return ServedSource(False, state, *_UNSHOWN)
    return ServedSource(
        readable=True,
        state=state,
        namespace=target[0],
        source_uri=target[1],
        display=rules.display(*target, edge["namespace"]),
        title=titles.get(target, ""),
        revision=int(edge["target_revision"]),
        revision_now=int(edge["target_revision_now"]) if state != "live" else 0,
    )


async def titles(org: str, targets: Sequence[Address]) -> dict[Address, str]:
    """The live documents among `targets`, each with its title, a read per form field's
    worth."""
    rows = [
        r for part in ch_params.chunks(targets) for r in await documents.page_documents(org, part)
    ]
    return {(r["namespace"], r["source_uri"]): r["title"] for r in rows}


def _of_kind(rows: Sequence[LinkRow], kind: Kind) -> list[LinkRow]:
    return [e for e in rows if e["kind"] == kind]


async def serve(org: str, links: PageLinks) -> ServedLinks:
    """What the reader may know of every edge of `links`: one readability read for every
    document they name, one read of the live ones among the readable ones and the
    replacers (a replacer must be live to be served)."""
    edges = [e for rows in links.declared.values() for e in rows]
    targets = {(e["target_namespace"], e["target_uri"]) for e in edges if e["target_key"]}
    replacers = {(e["namespace"], e["source_uri"]) for e in links.naming}
    if not targets | replacers:
        readable: set[Address] = set()
        live: dict[Address, str] = {}
    else:
        readable = await link_targets.readable(org, targets | replacers)
        live = await titles(org, sorted(readable | replacers))
    derived = {k: _of_kind(rows, "derived_from") for k, rows in links.declared.items()}
    by_edge = {e["edge_id"]: _served(e, readable, live) for rows in derived.values() for e in rows}
    sources = {
        k: tuple(e["edge_id"] for e in rows if e["tombstoned_at"] is None)
        for k, rows in derived.items()
    }
    replaces = {
        k: _replaces(_of_kind(rows, "replaces"), readable, live)
        for k, rows in links.declared.items()
    }
    return ServedLinks(
        by_edge,
        {k: v for k, v in sources.items() if v},
        replaced_by=_replaced_by(links.naming, readable, live),
        replaces={k: v for k, v in replaces.items() if v},
        replacer_of_edge={e["edge_id"]: _replacer(e, readable, live) for e in links.naming},
    )


def _replaced_by(
    naming: Sequence[LinkRow], readable: set[Address], live: Mapping[Address, str]
) -> dict[Key, ServedReplacer]:
    """Each replaced document's replacer: of the live ones with a live edge, one the
    reader reads first, then the newest edge."""

    def rank(e: LinkRow) -> tuple[bool, int, str]:
        return ((e["namespace"], e["source_uri"]) in readable, int(e["version"]), e["edge_id"])

    chosen: dict[Key, LinkRow] = {}
    for e in naming:
        target = (e["target_namespace"], e["target_uri"])
        if e["tombstoned_at"] is not None or (e["namespace"], e["source_uri"]) not in live:
            continue
        if target not in chosen or rank(e) > rank(chosen[target]):
            chosen[target] = e
    return {t: _replacer(e, readable, live) for t, e in chosen.items()}


def _replacer(edge: LinkRow, readable: set[Address], live: Mapping[Address, str]) -> ServedReplacer:
    at = (edge["namespace"], edge["source_uri"])
    if at not in readable:
        return ServedReplacer(False)
    shown = rules.display(*at, edge["target_namespace"])
    return ServedReplacer(True, at[0], at[1], shown, live.get(at, ""))


def _replaces(
    rows: Sequence[LinkRow], readable: set[Address], live: Mapping[Address, str]
) -> tuple[ReplacesOut, ...]:
    """A document's live replaces edges on the wire: the readable ones by address, then
    the others."""
    out = []
    for e in rows:
        if e["tombstoned_at"] is not None:
            continue
        target = (e["target_namespace"], e["target_uri"])
        declared_by = cast(Literal["field", "frontmatter"], e["declared_by"])
        if not e["target_key"] or target not in readable:
            out.append(ReplacesOut(readable=False, declared_by=declared_by))
            continue
        out.append(
            ReplacesOut(
                readable=True,
                declared_by=declared_by,
                namespace=target[0],
                source_uri=target[1],
                title=live.get(target, ""),
                live=target in live,
            )
        )
    return tuple(sorted(out, key=lambda r: (not r.readable, r.namespace, r.source_uri)))


def replaced_by_out(r: ServedReplacer | None) -> ReplacedByOut | None:
    """A replacer on the wire."""
    if r is None:
        return None
    return ReplacedByOut(
        readable=r.readable, namespace=r.namespace, source_uri=r.source_uri, title=r.title
    )


async def replacers(org: str, docs: Sequence[Key]) -> Mapping[Key, ServedReplacer]:
    """Each of `docs` a live document replaces: that replacer, as the reader may know of
    it (`serve`). One reverse read for all of `docs`, at most `NAMING_MAX` edges; none
    when a read failed, after a degradation note."""
    if not docs:
        return {}
    try:
        return (await serve(org, PageLinks({}, await _naming(org, docs)))).replaced_by
    except Exception as e:  # noqa: BLE001 — a failed links read leaves the replacers out, never the rows
        degradations.partial("knowledge", "links_unread", error_summary(e))
        return {}


async def page_served(
    org: str,
    docs: Sequence[Key],
    *,
    include_ended: bool = False,
    replaces: bool = False,
    replaced_by: bool = False,
) -> ServedLinks:
    """`serve` of the edges `docs` declare and, with `replaced_by`, the replaces edges
    naming them (`page_links`); LINKS_UNREAD when a read failed, after a degradation
    note."""
    try:
        links = await page_links(
            org, docs, include_ended=include_ended, replaces=replaces, replaced_by=replaced_by
        )
        return await serve(org, links)
    except Exception as e:  # noqa: BLE001 — a failed links read leaves the sources out, never the marks
        degradations.partial("knowledge", "links_unread", error_summary(e))
        return LINKS_UNREAD


def source_out(s: ServedSource) -> DerivedFromOut:
    """A source on the wire."""
    return DerivedFromOut(
        readable=s.readable,
        state=cast(_SourceState, s.state),
        namespace=s.namespace,
        source_uri=s.source_uri,
        title=s.title,
        revision=s.revision,
        revision_now=s.revision_now,
    )


def derived_from_out(sources: Sequence[ServedSource]) -> list[DerivedFromOut]:
    """A page's sources on the wire: the readable ones by address, then the others."""
    ordered = sorted(sources, key=lambda s: (not s.readable, s.namespace, s.source_uri))
    return [source_out(s) for s in ordered]


async def named_sources(
    org: str, page: Key, sent: Sequence[DerivedFromIn], edges: Sequence[LinkRow]
) -> list[DerivedFromOut]:
    """The sources an agent's write of `page` names (`derived_from`, which an agent never
    names by `@me`) on the wire, as the reader may know of them: each at the revision
    named and in the state its new link would take now (`rules.new_state`; gone when
    nothing is at its address). A source the reader's write of the page could not record
    (`link_targets.usable_source`: deleted or named past its head, and no live edge of the
    page in `edges`, its live ones as `page_links` reads them, holds it at that revision)
    is unreadable, as that write refuses it. One read of their heads, then the readable
    ones' titles."""
    if not sent:
        return []
    named = [(link_targets.address(org, page[0], s.namespace, s.source_uri), s) for s in sent]
    targets = sorted({at for at, _ in named})
    readable, held = await asyncio.gather(
        link_targets.readable(org, targets), link_targets.heads(org, targets)
    )
    carried = {
        ((e["target_namespace"], e["target_uri"]), int(e["target_revision"]))
        for e in _of_kind(edges, "derived_from")
    }
    shown = await titles(org, sorted(readable)) if readable else {}
    out: list[ServedSource] = []
    for at, s in named:
        head = held.get(at)
        state = rules.new_state(head, s.revision) if head is not None else "gone"
        if (
            head is None
            or at not in readable
            or not link_targets.usable_source(head, s.revision, carried=(at, s.revision) in carried)
        ):
            out.append(ServedSource(False, state, *_UNSHOWN))
            continue
        now = head.revision if state != "live" else 0
        display = rules.display(*at, page[0])
        out.append(ServedSource(True, state, *at, display, shown.get(at, ""), s.revision, now))
    return derived_from_out(out)


async def ended(
    org: str,
    page: Key,
    edges: Sequence[LinkRow],
    *,
    sources: Sequence[DerivedFromIn] | None,
    field: Collection[Address] | None,
    frontmatter: Collection[Address],
) -> tuple[list[ReplacesOut], list[DerivedFromOut]]:
    """The links of `page` (its live `edges` of both kinds, as `page_links` reads them) a
    write ends (`rules.ended`: `sources` its `derived_from`, `field` the documents its
    `replaces` names, each None when not sent, `frontmatter` those its text names), as
    the reader may know of them: the documents the page stops replacing and the sources
    it stops recording. `serve`'s reads for the ended ones alone."""
    sent = None
    if sources is not None:
        sent = {link_targets.address(org, page[0], s.namespace, s.source_uri) for s in sources}
    ending = {
        e.edge_id
        for e in rules.ended(
            [document_links.facts(e) for e in edges],
            sources=sent,
            field=field,
            frontmatter=frontmatter,
        )
    }
    if not ending:
        return [], []
    served = await serve(org, PageLinks({page: [e for e in edges if e["edge_id"] in ending]}))
    return list(served.replaces.get(page, ())), derived_from_out(served.sources(page))


async def derived_from(org: str, docs: Sequence[Key]) -> dict[Key, list[DerivedFromOut]]:
    """Each of `docs`' sources on the wire as a read of its marks serves them: a source an
    open part names in the part's state, which only a part has for a source back to the
    text used. One edges read, then the sources and the open marks of the pages with
    edges."""
    derived = await page_links(org, docs)
    served, held = await asyncio.gather(
        serve(org, derived), document_marks.open_of_documents(org, list(derived.declared))
    )
    return {
        k: derived_from_out(served.sources(k, marks.open_source_parts(held.get(k, ()))))
        for k in docs
    }


async def derived_into(
    org: str, docs: Sequence[Key], *, limit: int = DERIVED_INTO_LISTED
) -> dict[Key, Into]:
    """Each of `docs`: the live pages built from it that the reader reads, by address,
    at most `limit` (true: more exist); the pages they cannot read are not counted, nor
    are deleted ones, whose edges stay live. One reverse read for all of `docs`, the
    first `limit + 1` edges of each; the documents it leaves short of `limit + 1` pages,
    with edges left, read twice as many again, while such a read takes at most
    NAMING_MAX edges (past that, what is listed and `more` are of the edges read)."""
    into: dict[Key, list[DerivedIntoOut]] = {k: [] for k in docs}
    seen: set[str] = set()  # the edges whose page was decided
    wanted, each = list(docs), limit + 1
    while wanted:
        edges = await document_links.naming(
            org, wanted, kind="derived_from", limit=each * len(wanted), per_target=each
        )
        fresh = [e for e in edges if e["edge_id"] not in seen]
        seen.update(e["edge_id"] for e in fresh)
        for target, page in await _dependants(org, fresh):
            into[target].append(page)
        read = Counter((e["target_namespace"], e["target_uri"]) for e in edges)
        wanted = [k for k in wanted if read[k] == each and len(into[k]) <= limit]
        each *= 2
        if each * len(wanted) > document_links.NAMING_MAX:
            break
    return {k: (sorted(into[k], key=_address)[:limit], len(into[k]) > limit) for k in docs}


async def _dependants(org: str, edges: Sequence[LinkRow]) -> list[tuple[Key, DerivedIntoOut]]:
    """The live page each edge belongs to, when the reader reads it, with the source the
    edge names."""
    pages = {(e["namespace"], e["source_uri"]) for e in edges}
    readable = await link_targets.readable(org, pages) if pages else set()
    live = await titles(org, sorted(readable)) if readable else {}
    return [
        (
            (e["target_namespace"], e["target_uri"]),
            DerivedIntoOut(
                namespace=e["namespace"],
                source_uri=e["source_uri"],
                title=live[(e["namespace"], e["source_uri"])],
                revision=int(e["target_revision"]),
                state=cast(Literal["live", "revised", "deleted"], e["state"]),
            ),
        )
        for e in edges
        if (e["namespace"], e["source_uri"]) in live
    ]


def _address(d: DerivedIntoOut) -> Key:
    return (d.namespace, d.source_uri)
