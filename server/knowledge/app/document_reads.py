"""knowledge.list / get / outline: reads of a namespace's documents (a list also reads
several), `document_chunks`, a document's served chunks in order (knowledge.synthesize
and `loom decisions extract` read through it), and `document_heads`, the stored hash of
each live document (stewardship reads a document target's head through it).

Every text these reads serve leaves out the passages the original file hid
(`hidden_text.served` for a document's text, the `hidden` flag for its chunks), unless
a person asks for them with `include_hidden` (`document_rules.require_person`)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from bisect import bisect_right
from collections.abc import Mapping, Sequence
from contextlib import nullcontext, suppress
from dataclasses import dataclass, field, replace
from datetime import datetime
from functools import partial
from typing import TYPE_CHECKING, Any, cast

from server.core.cursors import (
    decode_bound_cursor,
    decode_cursor,
    encode_bound_cursor,
    encode_cursor,
)
from server.core.diagnostics import private_work
from server.core.error_summary import error_summary
from server.core.errors import (
    CursorOrderChangedError,
    PastTimeUnsupportedError,
    ValidationError,
)
from server.core.tag_sql import list_tag_filter
from server.embedding import get_embedder
from server.knowledge.api.models_anchors import DraftOut, MarkOut
from server.knowledge.api.models_discussion import DiscussionDocument
from server.knowledge.api.models_knowledge import (
    HiddenPassageOut,
    KnowledgeGetInput,
    KnowledgeGetOutput,
    KnowledgeListInput,
    KnowledgeListOutput,
    KnowledgeOutlineInput,
    KnowledgeOutlineOutput,
    LineRange,
    _KnowledgeListEntry,
    _OutlineEntry,
)
from server.knowledge.app import (
    anchor_views,
    copy_freshness,
    discussion_hits,
    document_rules,
    drafts,
    hidden_reads,
    legal_holds,
    links_read,
    list_living,
    marks_read,
    pg_serving,
    source_publication,
)
from server.knowledge.app.code_readers import readable_repo, repo_display_names
from server.knowledge.app.document_rules import ReaderDoc, text_owner_of
from server.knowledge.app.list_living import Living, Selection, StaleBound
from server.knowledge.app.marks_read import PageMarks
from server.knowledge.app.readable import readable_namespaces
from server.knowledge.app.source_access import ReadPlan
from server.knowledge.app.source_corpus import LostCorpus, Proofs
from server.knowledge.app.source_list_proofs import ListProofs
from server.knowledge.domain import (
    doc_lines,
    document_review,
    hidden_text,
    list_filters,
    list_order,
    mark_notes,
    source_fields,
)
from server.knowledge.domain.chunk_metadata import read_structure
from server.knowledge.domain.chunking import Chunk
from server.knowledge.domain.date_range import date_range
from server.knowledge.domain.document_access import public_tags
from server.knowledge.domain.document_review import NO_RULES, ReviewRules
from server.knowledge.domain.frontmatter import read_frontmatter
from server.knowledge.domain.legal_holds import HeldSet
from server.knowledge.domain.list_order import Position
from server.knowledge.domain.mark_notes import ServedReplacer
from server.knowledge.domain.sources import json_object
from server.knowledge.domain.text_owner import text_owner
from server.knowledge.store import document_parses
from server.memory.app.read_receipts import note_document
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape
from server.operations.read_projection import resolve as _resolve_projection

if TYPE_CHECKING:
    from server.knowledge.app.copy_freshness import Withheld
    from server.knowledge.store.documents import DocumentHead, DocumentListRow, DocumentRow
    from server.memory.domain.corpus_synthesis import CorpusChunk

_LIST_ALWAYS = frozenset({"namespace", "source_uri"})
# A link, a date, anchor warnings, the properties, the living fields, a replacer and the
# protection come with a list row whatever `fields` names: a reader that asked for one by
# name would get a 422 from a replica still on a build without it. A projected row carries
# no key for one that holds null or the value of a document without it, given here (`[]`
# for `open_drafts`: no draft waits); `properties` is `{}`, not None, for a document
# parsed with no property.
_LIST_WHEN_SET: Mapping[str, object] = {
    "source_link": None,
    "source_modified_at": None,
    "anchor_warnings": 0,
    "properties": None,
    "text_owner": None,
    "marks": [],
    "tracks_code_in": [],
    "steward": None,
    "responsible": None,
    "hidden_checked": None,
    "holds_hidden_text": False,
    "hidden_new_since_review": False,
    "hidden_reviewed_by": "",
    "replaced_by": None,
    "protected": None,
    "protected_by": None,
    "protected_at": None,
    "protected_prefix": None,
    "open_drafts": [],
}
# The orders of a list: a cursor reads back only in the one it was made in.
_ORDERS = ("ingested", "recent", list_living.STALE_SINCE)
Key = tuple[str, str]  # (namespace, source_uri)


async def document_tally(org: str, namespace: str) -> tuple[int, datetime | None]:
    """How many current documents the namespace holds, and the newest ingest."""
    from server.knowledge.store import documents as documents_repo

    return await documents_repo.current_document_tally(org, namespace)


async def has_shared_document(org: str, namespace: str) -> bool:
    """Whether the namespace holds a current document written for no one user."""
    from server.knowledge.store import documents as documents_repo

    return await documents_repo.shared_document_exists(org, namespace)


async def document_heads(
    org: str, namespace: str, source_uris: list[str]
) -> dict[str, DocumentHead]:
    """Each live document's row version, stored `content_sha256`, user and revision,
    read where its last write is and without its title or text; a source with no live
    document is absent, and so is a copy of an assigned source nobody verified within
    the bound."""
    from server.knowledge.store import documents as documents_repo

    served = await copy_freshness.served(org, namespace, source_uris)
    return await documents_repo.document_heads(org, namespace, served, own_write=True)


async def document_counts(org: str, namespaces: list[str]) -> dict[str, int]:
    """Current document metadata counts for namespaces the caller already authorized."""
    from server.core.ch import own_write_reads
    from server.knowledge.store import documents as documents_repo

    with own_write_reads():
        return await documents_repo.current_document_counts(org, namespaces)


# ============================================================
# knowledge.list — paginated curation listing
# ============================================================


async def ordinary_source_uris(org: str, namespace: str, uris: set[str]) -> set[str]:
    """Currently live ordinary sources in a namespace already authorized by the caller."""
    from server.core.ch import sequential_reads
    from server.knowledge.store.documents import ordinary_live_source_uris

    served = await copy_freshness.served(org, namespace, sorted(uris))
    with sequential_reads():
        return await ordinary_live_source_uris(org, namespace, served)


@dataclass(frozen=True)
class ListRequest:
    input: KnowledgeListInput
    namespaces: tuple[str, ...]
    cursor: Position | None
    # The `repo` filter's repository; `repo_unknown` when `repo` names none the caller
    # reads (the namespaces are then empty).
    repo_id: str = ""
    repo_unknown: bool = False
    stale_after: StaleBound | None = None  # the stale_since order's cursor
    # `has_open_draft` and `my_drafts`, resolved; None when neither is sent
    drafts: drafts.ListSelection | None = None
    # With `protected`: the review rules of `namespaces`, whose prefixes the filter keeps
    rules: Mapping[str, ReviewRules] | None = None

    def protected_term(self, params: dict[str, Any]) -> str:
        """The `protected` filter's term over the listed namespaces' prefixes; '' without
        the filter."""
        from server.knowledge.store import documents as documents_repo

        if self.rules is None:
            return ""
        pairs = [(ns, p.prefix) for ns, r in self.rules.items() for p in r.protected_prefixes]
        return documents_repo.protected_term(params, pairs)

    def under_prefix(self, namespace: str, uri: str) -> bool:
        """Whether a protected prefix of `namespace` covers `uri`: the `protected` filter's
        rule for a mirrored copy, which holds no protection of its own."""
        rules = (self.rules or {}).get(namespace, NO_RULES)
        return document_review.covering_prefix(uri, rules.protected_prefixes) is not None


async def resolve_list(input: KnowledgeListInput) -> ListRequest:
    """Resolve authorized namespaces and the bound cursor before composing read plans.
    `protected` reads the namespaces' rules here, refusing 503 `rules_unread` when it
    cannot: a list of the documents agents must not write never leaves a prefix out."""
    date_range(input.since, input.until)  # refuses `until` earlier than `since`
    list_living.refuse_unpaired(input)
    input = input.model_copy(deep=True)
    repo_id, namespaces = "", []
    if input.repo:
        ref = await readable_repo(input.org, input.repo)
        if ref is None:
            return ListRequest(input, (), None, repo_unknown=True)
        repo_id = ref.repo_id
        namespaces = await marks_read.repo_namespaces(input.org, repo_id, op="knowledge.list")
    else:
        namespaces = await readable_namespaces(input.org, input.namespace, input.namespaces)
    selection = await drafts.list_selection(
        input.org, namespaces, has_open_draft=input.has_open_draft, my_drafts=input.my_drafts
    )
    rules = await document_rules.rules_for_many(input.org, namespaces) if input.protected else None
    request = ListRequest(input, tuple(namespaces), None, repo_id, drafts=selection, rules=rules)
    if not input.cursor:
        return request
    if input.order == list_living.STALE_SINCE:
        after = _stale_position(input.cursor, input.org, namespaces, repo_id)
        return replace(request, stale_after=after)
    cursor = _list_position(input.cursor, input.org, namespaces, input.order, repo_id)
    return replace(request, cursor=cursor)


@dataclass(frozen=True)
class ListFacts:
    """What the ordinary rows of a list page carry beside their columns (`list_facts`)."""

    # what the live rows' parse records add to them (`list_parses`)
    parsed: document_parses.PageParses = field(default_factory=document_parses.PageParses)
    # the live document that replaces a row
    replaced_by: Mapping[Key, ServedReplacer] = field(default_factory=dict)
    # namespace -> its review rules, whose prefixes cover rows and word an agent's notes
    rules: Mapping[str, ReviewRules] = field(default_factory=dict)
    # with a draft filter: the drafts the list answers
    drafts: Sequence[DraftOut] = ()


@dataclass(frozen=True)
class _ListRenderer:
    request: ListRequest
    facts: ListFacts = field(default_factory=ListFacts)
    living: Living | None = None
    stale_cursor: str | None = None  # the stale_since order's cursor past the page
    # The held set of each namespace of the page the caller administers; None when the
    # rows carry no hold fields.
    held: Mapping[str, HeldSet] | None = None

    def render(
        self, ordinary: list[DocumentListRow], mirrored: list[DocumentListRow]
    ) -> KnowledgeListOutput:
        output = _list_output(
            self.selected(ordinary, mirrored),
            self.request,
            self.facts,
            self.living,
            self.stale_cursor,
        )
        if self.held is not None:
            for r in output.rows:
                r.on_hold, r.hold_ids = legal_holds.document_hold_fields(
                    self.held.get(r.namespace), r.source_uri, r.tags or ()
                )
        return output

    def selected(
        self, ordinary: list[DocumentListRow], mirrored: list[DocumentListRow]
    ) -> list[DocumentListRow]:
        raw_rows = list(ordinary)
        if mirrored:
            families = {(row["namespace"], row["source_uri"]) for row in ordinary}
            raw_rows.extend(
                row for row in mirrored if (row["namespace"], row["source_uri"]) not in families
            )
            # Two pages already in the list's order, merged by the position each was
            # read in.
            order = self.request.input.order
            raw_rows.sort(
                key=lambda row: list_order.position(
                    order, row, row["namespace"], row["source_uri"]
                ),
                reverse=True,
            )
            raw_rows = raw_rows[: self.request.input.limit + 1]
        return raw_rows


@dataclass
class CheckedList:
    output: KnowledgeListOutput
    proofs: ListProofs | None
    marked: bool
    _renderer: _ListRenderer
    _ordinary: list[DocumentListRow]
    lost: bool = False
    _failed: bool = field(default=False, init=False)
    _checking: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)

    def _fallback(self) -> KnowledgeListOutput:
        if self._failed:
            raise LostCorpus()
        if self.proofs is not None:
            source_publication.discard(self.proofs)
            self.proofs, self.lost = None, True
            try:
                self.output = self._renderer.render(self._ordinary, [])
            except BaseException:
                self._failed = True
                raise
        return self.output

    async def ordinary(self) -> KnowledgeListOutput:
        async with self._checking:
            with private_work() if self.marked else nullcontext():
                return self._fallback()

    async def current(self) -> KnowledgeListOutput:
        """Return the renewed page or one complete ordinary page with its own cursor."""
        async with self._checking:
            with private_work() if self.marked else nullcontext():
                if self._failed:
                    raise LostCorpus()
                if self.proofs is not None:
                    try:
                        await self.proofs.check()
                    except LostCorpus:
                        return self._fallback()
                return self.output


async def handle_knowledge_list(input: KnowledgeListInput) -> KnowledgeListOutput:
    fault = list_filters.combination_fault(_set_fields(input))
    if fault is not None:
        raise ValidationError(
            list_filters.combination_message(*fault),
            reason="filter_combination",
            fields=list(fault),
        )
    if input.deleted_only:
        from server.knowledge.app import deleted_documents  # it imports this module

        return await deleted_documents.list_deleted(input)
    if input.delimiter is not None:
        from server.knowledge.app import list_directory

        listed = await list_directory.list_directory(input)
        await legal_holds.fill_document_rows(input.org, listed.rows)
        return listed
    checked = await checked_knowledge_list(input)
    source_publication.retain(checked.proofs)
    return checked.output


def _set_fields(input: KnowledgeListInput) -> frozenset[str]:
    """The request's fields that hold a value other than their default: an `order` sent
    as the default is not a filter."""
    fields = type(input).model_fields
    return frozenset(
        name
        for name in input.model_fields_set
        if getattr(input, name) != fields[name].get_default(call_default_factory=True)
    )


async def checked_knowledge_list(input: KnowledgeListInput) -> CheckedList:
    from server.knowledge.app import source_access

    request = await resolve_list(input)
    # A stale, `mine`, `rests_on`, hidden-text or drafts list lists the namespaces' own
    # documents: no mirrored leg (a mirrored copy holds no drafts and links no decision).
    if (
        input.stale
        or input.mine
        or input.rests_on
        or list_living.hidden_filters(input)
        or input.has_open_draft
        or input.my_drafts
    ):
        return await run_checked_list(request, ReadPlan(input.org))
    plan = await source_access.prepare(input.org, list(request.namespaces))
    return await run_checked_list(request, plan)


async def run_checked_list(
    request: ListRequest, plan: ReadPlan, *, living: bool = True
) -> CheckedList:
    """The checked list `request` asks for under `plan`. `living` False reads none of the
    rows' living fields (where the text is changed, marks, stewards, `checked`): for an
    in-process caller that serves none of them."""
    from server.core.ch import own_write_reads
    from server.knowledge.app import source_listing

    input = request.input
    if input.org != plan.org:
        raise ValueError("document read scope changed")
    # Whatever the mirror plan does: the copies of an assigned source nobody verified
    # within the bound are left out of the namespaces' own documents.
    withheld = await copy_freshness.withheld(input.org, request.namespaces)
    selection = await list_living.select(
        input, request.namespaces, repo_id=request.repo_id, unknown=request.repo_unknown
    )
    if request.drafts is not None:
        selection = replace(selection, drafts=partial(request.drafts.term, input.org))
    if request.rules is not None:
        selection = replace(selection, protected=request.protected_term)
    with private_work() if plan.marked else nullcontext():
        with own_write_reads():  # a document added a call ago
            ordinary, stale_cursor = await _ordinary_rows(request, selection, withheld)
            facts = await list_facts(
                input.org,
                ordinary,
                request.namespaces,
                request.drafts,
                input.uri_prefix,
                rules=request.rules,
            )
        proofs = None
        mirrored = []
        if plan.marked:
            listing = await source_listing.collect(
                plan,
                input,
                namespaces=list(request.namespaces),
                cursor=request.cursor,
                covered=request.under_prefix if request.rules is not None else None,
            )
            mirrored = listing.rows
            proofs = listing.proofs if listing.proofs.mirrored else None
        renderer = _ListRenderer(request, facts, stale_cursor=stale_cursor)
        merged = renderer.selected(ordinary, mirrored)
        if living:
            served = _servable(ordinary, merged, input.limit)
            # The page's namespaces, and those of the ordinary page a lost mirror falls
            # back to: one admin check and one held set each.
            places = [r["namespace"] for r in (*merged, *ordinary[: input.limit])]
            renderer = replace(
                renderer,
                living=await list_living.read_living(input.org, served, selection),
                held=await legal_holds.admin_held_sets(input.org, places),
            )
        if proofs is not None:
            mirrored_rows = {id(row) for row in mirrored}
            proofs = proofs.selected(
                {
                    (row["namespace"], row["source_uri"])
                    for row in merged
                    if id(row) in mirrored_rows
                }
            )
            if not proofs.mirrored:
                proofs = None
        output = renderer.render(ordinary, mirrored)
        lost = False
        if proofs is not None:
            try:
                await proofs.check()
            except LostCorpus:
                proofs, lost = None, True
                output = renderer.render(ordinary, [])
        return CheckedList(output, proofs, plan.marked, renderer, ordinary, lost=lost)


def _servable(
    ordinary: list[DocumentListRow], merged: list[DocumentListRow], limit: int
) -> list[DocumentListRow]:
    """The rows a page of `limit` can serve: the merged page's, and the namespaces' own
    page's, served in its place when the mirrored leg is lost."""
    own = ordinary[:limit]
    listed = {id(row) for row in own}
    return [*own, *(row for row in merged[:limit] if id(row) not in listed)]


async def _ordinary_rows(
    request: ListRequest, selection: Selection, withheld: Withheld
) -> tuple[list[DocumentListRow], str | None]:
    """The namespaces' own rows of the page (one more than `limit` by time), and for the
    stale_since order the cursor past them."""
    # served: hidden_text.served — `list_entries` cuts each preview (`hidden_text.preview`)
    from server.knowledge.store import documents as documents_repo

    input, namespaces = request.input, list(request.namespaces)
    if selection.nothing:
        return [], None
    if input.order == list_living.STALE_SINCE:
        addresses, cursor = await list_living.stale_since_page(
            input,
            namespaces,
            selection,
            after=request.stale_after,
            withheld=withheld,
            scope=_cursor_scope(input.org, namespaces, list_living.STALE_SINCE, request.repo_id),
        )
        at = await documents_repo.list_rows_at(
            input.org, addresses, include_superseded=input.include_superseded
        )
        return list_living.in_order(at, addresses), cursor
    rows = await documents_repo.list_with_chunk_counts(
        input.org,
        namespaces,
        include_superseded=input.include_superseded,
        tag_filter=list_tag_filter(input.tags, every=input.tags_every),
        tags_none=input.tags_none,
        dated=date_range(input.since, input.until),
        uri_prefixes=list(input.uri_prefix) if input.uri_prefix else None,
        order=input.order,
        cursor=request.cursor,
        limit=input.limit + 1,
        exclude_replaced=input.exclude_replaced,
        exclude=selection.exclude(input.org, namespaces, withheld.sql),
        property_equals=input.property_equals,
        hidden=list_living.hidden_filters(input),
    )
    return rows, None


async def list_facts(
    org: str,
    rows: list[DocumentListRow],
    namespaces: Sequence[str],
    selection: drafts.ListSelection | None = None,
    uri_prefixes: Sequence[str] = (),
    *,
    rules: Mapping[str, ReviewRules] | None = None,
) -> ListFacts:
    """What the parse records of the live rows of `rows` add to them (`list_parses`),
    each row's replacer, the review rules of `namespaces` (`rules` when the request read
    them) and, with a draft filter, the drafts it lists under `uri_prefixes`, in
    concurrent reads."""
    parsed, replacers, read, listed = await asyncio.gather(
        list_parses(org, rows),
        links_read.replacers(org, [(r["namespace"], r["source_uri"]) for r in rows]),
        (
            document_rules.rules_for_reader(org, namespaces, op="knowledge.list")
            if rules is None
            else asyncio.sleep(0, rules)
        ),
        selection.drafts(org, uri_prefixes) if selection is not None else asyncio.sleep(0, []),
    )
    return ListFacts(parsed, replacers, read, listed)


async def list_parses(org: str, rows: list[DocumentListRow]) -> document_parses.PageParses:
    """What the parse records of the live rows of `rows` add to them, read whatever
    `fields` names (`_LIST_WHEN_SET`): the anchor warning counts, of the warnings each
    outline serves the caller, and the properties."""
    live = [r for r in rows if r["superseded_at"] is None]
    heads = {(r["namespace"], r["source_uri"]): (r["content_sha256"], r["version"]) for r in live}
    parsed = await document_parses.page_parses(org, heads, warnings=True)
    return await anchor_views.warning_counts(org, parsed)


def _list_output(
    raw_rows: list[DocumentListRow],
    request: ListRequest,
    facts: ListFacts,
    living: Living | None = None,
    stale_cursor: str | None = None,
) -> KnowledgeListOutput:
    """The answer for `raw_rows` (one more than a page by time); a stale_since page's
    cursor is `stale_cursor`."""
    input = request.input
    page = raw_rows[: input.limit]
    next_cursor = stale_cursor
    if page and len(raw_rows) > input.limit:
        next_cursor = _list_cursor(
            page[-1], input.org, list(request.namespaces), input.order, request.repo_id
        )
    keys = [list_living.stored_at(r) for r in page]
    return KnowledgeListOutput(
        rows=list_entries(page, input, facts, living),
        next_cursor=next_cursor,
        checked=living.checked(keys) if living is not None else [],
        mine_note=living.selection.mine_note if living is not None else "",
        drafts=list(facts.drafts),
    )


def list_entries(
    page: list[DocumentListRow],
    input: KnowledgeListInput,
    facts: ListFacts,
    living: Living | None = None,
) -> list[_KnowledgeListEntry]:
    """The answer rows of `page`, in its order, each kept to the fields `input` names, with
    what `facts` (`list_facts`) adds to them and what `living` read of their marks."""
    served = [source_fields.served(r.get("source_link"), r.get("source_modified_at")) for r in page]
    rows = [
        _KnowledgeListEntry(
            namespace=r["namespace"],
            source_uri=r["source_uri"],
            title=r["title"] or "",
            description=r.get("description") or "",
            tags=list(r["tags"]),
            ingested_at=r["ingested_at"],
            chunk_count=int(r["chunk_count"]),
            superseded=r["superseded_at"] is not None,
            has_blob=bool(r.get("blob_path") or ""),
            blob_size=int(r.get("blob_size") or 0),
            blob_content_type=r.get("blob_content_type") or "",
            original_filename=r.get("original_filename") or "",
            **_hidden_fields(r),
            source_link=link,
            source_modified_at=date,
            anchor_warnings=facts.parsed.anchor_warnings.get((r["namespace"], r["source_uri"]), 0),
            properties=facts.parsed.properties.get((r["namespace"], r["source_uri"])),
            replaced_by=links_read.replaced_by_out(
                facts.replaced_by.get((r["namespace"], r["source_uri"]))
            ),
            **(living.fields(r, facts.rules) if living is not None else {}),
            **_row_protection(r, facts.rules.get(r["namespace"], NO_RULES)),
        )
        for r, (link, date) in zip(page, served, strict=True)
    ]
    return projected(rows, input.fields)


def projected(
    rows: list[_KnowledgeListEntry], fields: list[str] | None
) -> list[_KnowledgeListEntry]:
    """`rows`, each kept to the caller's `fields` and the fields that ride when set."""
    keep = _resolve_projection(_KnowledgeListEntry, fields, always=_LIST_ALWAYS)
    if keep is not None:
        for e in rows:
            e._projection = keep | {
                f for f, unset in _LIST_WHEN_SET.items() if getattr(e, f) not in (None, unset)
            }
    return rows


def _hidden_fields(r: DocumentListRow) -> dict[str, Any]:
    """A list row's preview, cut at the first passage its text hides from readers, and its
    hidden-text fields. The spans are not verified: a list reads no text past the
    preview."""
    hidden_json = r.get("hidden_json") or ""
    spans = hidden_text.spans_of(hidden_json)
    visible = r.get("hidden_visible") or []
    reviewed_by = r.get("hidden_visible_by") or ""
    checked_format = hidden_text.rendering_of(
        r.get("format") or "", {"ingested_format": r.get("ingested_format") or ""}
    )
    reviewed = r.get("hidden_reviewed") or []
    return {
        "content_preview": hidden_text.preview(
            r.get("content_preview") or "", hidden_json, visible
        ).strip(),
        "hidden_checked": bool(r.get("hidden_checked")) if checked_format else None,
        "holds_hidden_text": any(s.reason in hidden_text.DETECTED for s in spans),
        "hidden_new_since_review": bool(reviewed_by)
        and bool(hidden_text.new_since_review(spans, reviewed)),
        "hidden_reviewed_by": reviewed_by,
    }


def _row_protection(row: DocumentListRow, rules: ReviewRules) -> dict[str, Any]:
    """A list row's protection fields, none for a document no one protected and no
    prefix covers; a mirrored copy's row stores no protection of its own."""
    by = row.get("protected_by") or ""
    covering = document_review.covering_prefix(row["source_uri"], rules.protected_prefixes)
    if not by and covering is None:
        return {}
    return {
        "protected": True,
        "protected_by": by,
        "protected_at": row.get("protected_at"),
        "protected_prefix": covering.prefix if covering is not None else None,
    }


def _list_cursor(
    last: DocumentListRow,
    org: str,
    namespaces: list[str],
    order: str = "ingested",
    repo_id: str = "",
) -> str:
    """Position after `last` in a list in `order`. By write time: the plain `<ts>|<uri>`
    cursor for one namespace, else a bound one; a build without `order` issues and reads
    both. By date: a bound one for any number of namespaces, whose scope names the
    order. A `repo` list's is bound to the repository (`_cursor_scope`)."""
    at: datetime = cast("dict[str, Any]", last)[list_order.keys(order)[0]]
    if order == "ingested" and len(namespaces) == 1 and not repo_id:
        return encode_cursor(at, last["source_uri"])
    return encode_bound_cursor(
        _cursor_scope(org, namespaces, order, repo_id),
        at,
        json.dumps([last["namespace"], last["source_uri"]]),
    )


def _list_position(
    cursor: str, org: str, namespaces: list[str], order: str = "ingested", repo_id: str = ""
) -> Position:
    """`_list_cursor` read back, for the same namespaces and `order`. A cursor made under
    another order names a place in another list: it is refused as that, never read as a
    place in this one. A cursor that names no order is one by write time."""
    try:
        return _read_cursor(cursor, org, namespaces, order, repo_id)
    except ValidationError:
        _refuse_other_order(cursor, org, namespaces, order, repo_id)
        raise


def _stale_position(cursor: str, org: str, namespaces: list[str], repo_id: str) -> StaleBound:
    """A stale_since cursor read back, refused as `_list_position` refuses one."""
    try:
        return _read_stale_cursor(cursor, org, namespaces, repo_id)
    except ValidationError:
        _refuse_other_order(cursor, org, namespaces, list_living.STALE_SINCE, repo_id)
        raise


def _refuse_other_order(
    cursor: str, org: str, namespaces: list[str], order: str, repo_id: str
) -> None:
    """CURSOR_ORDER_CHANGED when `cursor` reads back under another order of this list."""
    if any(_reads_in(cursor, org, namespaces, o, repo_id) for o in _ORDERS if o != order):
        raise CursorOrderChangedError("Start again without a cursor to change the order.")


def list_cursor_reads(cursor: str, org: str, namespaces: list[str]) -> bool:
    """Whether `cursor` is one of a list of these namespaces, in any order."""
    return any(_reads_in(cursor, org, namespaces, order) for order in _ORDERS)


def _reads_in(cursor: str, org: str, namespaces: list[str], order: str, repo_id: str = "") -> bool:
    """Whether `cursor` reads back as one of this list in `order`."""
    with suppress(ValidationError):
        if order == list_living.STALE_SINCE:
            _read_stale_cursor(cursor, org, namespaces, repo_id)
        else:
            _read_cursor(cursor, org, namespaces, order, repo_id)
        return True
    return False


def _read_cursor(
    cursor: str, org: str, namespaces: list[str], order: str, repo_id: str = ""
) -> Position:
    if order == "ingested" and len(namespaces) == 1 and not repo_id:
        at, uri = decode_cursor(cursor)
        return at, namespaces[0], uri
    at, extra = decode_bound_cursor(cursor, _cursor_scope(org, namespaces, order, repo_id))
    namespace, uri = json.loads(extra)
    return at, namespace, uri


def _read_stale_cursor(cursor: str, org: str, namespaces: list[str], repo_id: str) -> StaleBound:
    scope = _cursor_scope(org, namespaces, list_living.STALE_SINCE, repo_id)
    return list_living.read_stale_cursor(cursor, scope)


def _cursor_scope(org: str, namespaces: list[str], order: str, repo_id: str = "") -> list[str]:
    """What a bound cursor holds for: the op, in its order when that is not the default,
    the org, and the namespaces listed or, for a `repo` list, the repository. A `repo`
    list derives and gates its namespaces again on every page, so its cursor holds while
    they change."""
    op = "knowledge.list" if order == "ingested" else f"knowledge.list:{order}"
    if repo_id:
        return [f"{op}:repo", org, repo_id]
    return [op, org, *sorted(namespaces)]


async def handle_knowledge_outline(input: KnowledgeOutlineInput) -> KnowledgeOutlineOutput:
    """A document's current admitted sections, including chunks awaiting embedding; the
    chunks whose text the original hid are left out unless a person asked for them."""
    # served: hidden_text.served
    from server.core.ch import own_write_reads
    from server.knowledge.app import source_access, source_documents
    from server.knowledge.store import chunks as knowledge_repo
    from server.knowledge.store import documents as documents_repo

    if input.include_hidden:  # before any read
        document_rules.require_person("include_hidden")
    plan = await source_access.prepare(input.org, [input.namespace])
    doc = None
    # A withheld copy is not read: the outline goes on as for an address that holds
    # nothing.
    if not await copy_freshness.hidden(input.org, input.namespace, input.source_uri):
        with own_write_reads():
            doc = await documents_repo.get_one(input.org, input.namespace, input.source_uri)
    if doc is not None:
        listed, anchors, marks = await asyncio.gather(
            knowledge_repo.list_for_doc(
                input.org,
                input.namespace,
                input.source_uri,
                embedding_model=get_embedder().model_name,
            ),
            anchor_views.read(doc),
            _outline_marks(doc),
        )
        rows, _ = await pg_serving.keep_served(input.org, listed)
        shown = [r for r in rows if input.include_hidden or not r.hidden]
        chunks = [_outline_chunk(r.chunk_idx, r.content, r.chunk_metadata) for r in shown]
        labels = {r.chunk_idx: r.hidden_reason for r in shown if r.hidden_reason}
        output = _outline_output(input, doc.title or "", chunks, labels)
        output.hidden_omitted = len(rows) - len(shown)
        return await anchor_views.outline(output, doc, chunks, anchors, marks)
    if not plan.marked:
        return KnowledgeOutlineOutput(found=False, source_uri=input.source_uri)
    checked = await source_documents.get(plan, input.namespace, input.source_uri)
    if checked is None:
        return KnowledgeOutlineOutput(found=False, source_uri=input.source_uri)
    admitted = await source_documents.chunks(plan, checked, model=get_embedder().model_name)
    if admitted is None:
        return KnowledgeOutlineOutput(found=False, source_uri=input.source_uri)
    kept = [item for item in admitted if input.include_hidden or not item.row["hidden"]]
    chunks = [
        _outline_chunk(
            int(item.admitted.candidate["chunk_idx"]),
            str(item.row["content"] or ""),
            str(item.row["chunk_metadata"] or "{}"),
        )
        for item in kept
    ]
    labels = {
        int(item.admitted.candidate["chunk_idx"]): str(item.row["hidden_reason"])
        for item in kept
        if item.row["hidden_reason"]
    }
    from server.knowledge.app.source_search_proofs import SearchProofs

    output = _outline_output(input, checked.row.title or "", chunks, labels)
    output.hidden_omitted = len(admitted) - len(kept)
    source_publication.retain_document(plan, checked)
    source_publication.retain(
        SearchProofs(
            plan,
            get_embedder().model_name,
            tuple(item.admitted for item in admitted),
            embedded_only=False,
        )
    )
    return output


async def _outline_marks(doc: DocumentRow) -> list[tuple[str, MarkOut]]:
    """The open marks of the live `doc` as served to the caller, each with its section
    key; none when the read failed, after a degradation note."""
    key = (doc.namespace, doc.source_uri)
    try:
        page = await marks_read.marks_for(doc.org, [key], tracking=False)
    except Exception as e:  # noqa: BLE001 — a failed marks read leaves the marks out, never fails the outline
        degradations.partial("knowledge.outline", "marks_unread", error_summary(e))
        return []
    served = marks_read.served(page)[key]
    if not served.marks:
        return []
    owner = text_owner_of(doc, uri=doc.source_uri)
    verdicts = await document_rules.read_verdicts(
        doc.org,
        [ReaderDoc(doc.namespace, doc.source_uri, owner.kind, doc.protected_by)],
        actor=document_rules.review_actor(),
        op="knowledge.outline",
    )
    mode = mark_notes.write_mode(owner, verdicts.get(key, "publish"))
    outs = marks_read.mark_outs(served, owner=owner, mode=mode)
    return [(m.section_key, out) for m, out in zip(served.marks, outs, strict=True)]


def _outline_chunk(idx: int, content: str, metadata: str) -> Chunk:
    meta = read_structure(metadata)
    return Chunk(
        idx=idx,
        text=content,
        section_path=meta.section_path,
        section_depth=meta.section_depth,
        section_idx=meta.section_idx,
        char_start=meta.char_start,
    )


def _outline_output(
    input: KnowledgeOutlineInput, title: str, chunks: list[Chunk], labels: Mapping[int, str]
) -> KnowledgeOutlineOutput:
    """The outline of `chunks`; in `section_content`, a chunk the original hid (`labels`:
    chunk index -> reason) is led by its label on a line of its own."""
    from server.knowledge.domain.chunking import outline

    by_idx = {c.idx: c for c in chunks}
    entries = [
        _OutlineEntry(
            path=e["path"],
            title=e["title"],
            depth=e["depth"],
            chunk_idxs=e["chunk_idxs"],
            chars=sum(len(by_idx[i].text) for i in e["chunk_idxs"] if i in by_idx),
        )
        for e in outline(chunks)
    ]
    section_content: str | None = None
    section_idxs: list[int] = []
    if input.section_path:
        want = tuple(input.section_path)
        for c in chunks:
            if c.section_path == want or (
                input.include_children and c.section_path[: len(want)] == want
            ):
                section_idxs.append(c.idx)
        if section_idxs:
            section_content = "\n\n".join(
                f"{hidden_text.label(labels[i])}\n{by_idx[i].text}"
                if i in labels
                else by_idx[i].text
                for i in section_idxs
            )
    return KnowledgeOutlineOutput(
        found=True,
        source_uri=input.source_uri,
        title=title,
        structured=bool(entries),
        chunk_count=len(chunks),
        sections=entries,
        section_content=section_content,
        section_chunk_idxs=section_idxs,
    )


async def handle_knowledge_get(input: KnowledgeGetInput) -> KnowledgeGetOutput:
    """Fetch an ordinary document or one current, admitted source copy, whole or the
    `lines` asked; with `known_as_of` or `revision`, the namespace's own document as
    recorded then (`past_time.get_past`). A meeting or chat document answers its
    `discussion`, with a page of turns when `include_turns`."""
    from server.knowledge.app import past_time, source_access, source_documents

    if input.include_hidden:  # before any read
        document_rules.require_person("include_hidden")
    past = input.known_as_of is not None or input.revision is not None
    _check_turns(input, past=past)
    _check_lines(input, past=past)
    if past:  # marks describe the document now: a read of the past carries none
        return await past_time.get_past(input)
    key = (input.namespace, input.source_uri)
    # Beside the row's read: the namespace's own document is the usual answer.
    marks_task = asyncio.create_task(_marks(input.org, key))
    rules_task = asyncio.create_task(
        document_rules.rules_for_reader(input.org, [input.namespace], op="knowledge.get")
    )
    drafts_task = asyncio.create_task(
        drafts.get_reads(
            input.org,
            input.namespace,
            input.source_uri,
            mine=input.draft == "mine",
            draft_id=input.draft_id,
        )
    )
    try:
        plan = await source_access.prepare(input.org, [input.namespace])
        row = await _ordinary_get_row(input)
        mirrored = False
        if row is not None or not plan.marked:
            if row is not None:
                # An ordinary document's read is receipted; a source copy's never is.
                note_document(
                    input.namespace,
                    input.source_uri,
                    revision=row.revision,
                    doc_version=row.version,
                )
            output = _get_output(
                row, input.source_uri, lines=input.lines, include_hidden=input.include_hidden
            )
        else:
            checked = await source_documents.get(plan, input.namespace, input.source_uri)
            if checked is not None:
                source_publication.retain_document(plan, checked)
            row = checked.row if checked else None
            mirrored = checked is not None
            output = _get_output(
                row,
                input.source_uri,
                mirrored=mirrored,
                lines=input.lines,
                include_hidden=input.include_hidden,
            )
        _price_turn_read(input, row)
        # A stale cursor is refused here, before any read the gather starts.
        start = discussion_hits.turns_start(row, input.turns_cursor) if row is not None else 0
        reads = None if mirrored else await _draft_reads(drafts_task)  # a copy holds none
        # The turn map is read beside the marks or the replacers, not after them.
        if row is not None and row.superseded_at is None:
            stored = (row.namespace, row.source_uri)  # a mirrored copy's marks are its own
            here = row.namespace == input.namespace
            page, rules, output.discussion = await asyncio.gather(
                _page_marks(input.org, stored, marks_task if stored == key else None),
                _review_rules(input.org, row.namespace, rules_task if here else None),
                _discussion(input, row, start),
            )
            _living(output, row, page, rules, reads)
        else:  # a deleted address names its replacer, as after a rename; it has no marks
            _drop(marks_task)
            _drop(rules_task)
            replacers, output.discussion = await asyncio.gather(
                links_read.replacers(input.org, [key]), _discussion(input, row, start)
            )
            output.replaced_by = links_read.replaced_by_out(replacers.get(key))
        if not mirrored:  # a mirrored copy holds no drafts
            await _drafts(input.org, output, row, reads)
        if row is not None and row.namespace == input.namespace:  # a mirrored copy is held by none
            await legal_holds.fill_document_rows(input.org, [output], namespace=row.namespace)
        return output
    finally:
        _drop(marks_task)
        _drop(rules_task)
        _drop(drafts_task)


async def _draft_reads(started: asyncio.Task[drafts.GetReads]) -> drafts.GetReads | None:
    """The drafts reads `started` beside the row's; None, after a degradation note, when
    they failed."""
    try:
        return await started
    except Exception as e:  # noqa: BLE001 — a failed drafts read leaves the drafts out, never fails the get
        degradations.partial("knowledge.get", "drafts_unread", error_summary(e))
        return None


async def _drafts(
    org: str, output: KnowledgeGetOutput, row: DocumentRow | None, reads: drafts.GetReads | None
) -> None:
    """Set the live revision's change note and publisher, and the drafts of the
    namespace's document at the address the caller is served, against its live head, from
    `reads`; the drafts stay null when those reads failed, after a degradation note."""
    if row is not None and row.superseded_at is None:
        output.change_note = row.change_note
        output.published_by = row.published_by
    if reads is None:
        return
    owner = output.text_owner
    synced_from = owner.source_name if owner is not None and owner.kind == "source" else ""
    try:
        served = await reads.served(org, row, synced_from=synced_from)
    except Exception as e:  # noqa: BLE001 — a failed drafts read leaves the drafts out, never fails the get
        degradations.partial("knowledge.get", "drafts_unread", error_summary(e))
        return
    output.your_draft, output.draft, output.drafts = served.your_draft, served.draft, served.drafts


async def _discussion(
    input: KnowledgeGetInput, row: DocumentRow | None, start: int
) -> DiscussionDocument | None:
    """The meeting or chat fields of the row the read answers, its turns from `start`
    with `include_turns`; None without a row. A failed map read fails a read that asked
    for turns, which an answer without them would misstate; any other read answers
    without `discussion`, and `degraded` names `discussion_unread`."""
    if row is None:
        return None
    try:
        return await discussion_hits.document_discussion(
            input.org, row, include_turns=input.include_turns, start=start
        )
    except Exception as e:  # a failed map read must not fail a get that asked for no turns
        if input.include_turns:
            raise
        degradations.partial("knowledge.get", "discussion_unread", error_summary(e))
        return None


def _price_turn_read(input: KnowledgeGetInput, row: DocumentRow | None) -> None:
    """Note the budget shape of a read of a meeting or chat document, which reads its turn
    map: `turns` with `include_turns`, else `discussion`. Any other read keeps the op's
    budget. Noted in the request's context: the gathered map read runs in a task, with its
    own."""
    if row is not None and discussion_hits.kind_of(row):
        note_budget_shape(
            discussion_hits.TURNS_SHAPE if input.include_turns else discussion_hits.DISCUSSION_SHAPE
        )


def _check_lines(input: KnowledgeGetInput, *, past: bool) -> None:
    """Refuse `lines` at a past time, and a range `doc_lines.check_range` refuses."""
    if input.lines is None:
        return
    if past:
        raise PastTimeUnsupportedError(doc_lines.LINES_PAST_TIME)
    doc_lines.check_range(input.lines.start, input.lines.end)


def _check_turns(input: KnowledgeGetInput, *, past: bool) -> None:
    """Refuse a request for turns the read cannot serve: at a past time, with `lines`
    (turn ranges count the whole text) and a cursor without `include_turns`."""
    if not input.include_turns and input.turns_cursor is None:
        return
    if past:
        raise PastTimeUnsupportedError(discussion_hits.INCLUDE_TURNS_PAST_TIME)
    if input.lines is not None:
        raise ValidationError(
            discussion_hits.INCLUDE_TURNS_WITH_LINES, reason="include_turns_with_lines"
        )
    if not input.include_turns:
        raise ValidationError(discussion_hits.TURNS_CURSOR_ALONE, reason="turns_cursor_alone")


def _drop(task: asyncio.Task[Any]) -> None:
    """Cancel a read no answer awaits; a finished one's error is retrieved, unread."""
    if not task.done():
        task.cancel()
    elif not task.cancelled():
        task.exception()


async def _marks(org: str, stored: tuple[str, str]) -> PageMarks:
    """The marks read of a get, with the documents it replaces and the one that replaces
    it: its answer names no tracking section, so none is read."""
    return await marks_read.marks_for(
        org, [stored], tracking=False, replaces=True, replaced_by=True
    )


async def _review_rules(
    org: str, namespace: str, started: asyncio.Task[dict[str, ReviewRules]] | None
) -> ReviewRules:
    """The review rules of `namespace`, where the document is stored: from the read
    `started` beside the row's, else read now (`rules_for_reader`)."""
    if started is not None:
        return (await started)[namespace]
    return (await document_rules.rules_for_reader(org, [namespace], op="knowledge.get"))[namespace]


async def _page_marks(
    org: str, stored: tuple[str, str], started: asyncio.Task[PageMarks] | None
) -> PageMarks | None:
    """The marks of the document stored at `stored`: from the read `started` beside the
    row's, else read now; None when the read failed, after a degradation note."""
    try:
        return await started if started is not None else await _marks(org, stored)
    except Exception as e:  # noqa: BLE001 — a failed marks read leaves the marks out, never fails the get
        degradations.partial("knowledge.get", "marks_unread", error_summary(e))
        return None


def _living(
    output: KnowledgeGetOutput,
    row: DocumentRow,
    page: PageMarks | None,
    rules: ReviewRules,
    reads: drafts.GetReads | None,
) -> None:
    """Set where the document's text is changed, its protection under `rules`, the line on
    how the caller changes it and, when its marks were read, its open marks with each
    section's heading line, each telling a writer to leave a section an open draft of the
    document changes (from `reads`), and, when its links were read too, the documents it
    was built from, the documents it replaces and the one that replaces it."""
    owner = text_owner(
        source_uri=row.source_uri,
        tags=row.tags,
        metadata=json_object(row.metadata),
        actor=row.actor,
        fmt=row.format,
        ingestion_id=row.ingestion_id,
        source_link=output.source_link or "",
        repo_names=page.names if page is not None else repo_display_names(row.org),
    )
    covering = document_review.covering_prefix(row.source_uri, rules.protected_prefixes)
    output.protected = bool(row.protected_by) or covering is not None
    output.protected_by = row.protected_by
    output.protected_at = row.protected_at
    output.protected_prefix = covering.prefix if covering is not None else None
    reader = ReaderDoc(row.namespace, row.source_uri, owner.kind, row.protected_by)
    verdict = document_rules.reader_verdict(reader, rules, actor=document_rules.review_actor())
    mode = mark_notes.write_mode(owner, verdict)
    output.text_owner = owner
    output.write_note = mark_notes.get_line(owner, mode, revision=row.revision)
    if page is None:
        return
    key = (row.namespace, row.source_uri)
    doc = marks_read.served(page)[key]
    index = doc.trusted(row.content_sha256, row.version)
    raw = page.docs[key].marks if key in page.docs else ()
    cleared = (
        reads.cleared(drafts.live_of(row), [r.mark for r in raw]) if reads else frozenset[str]()
    )
    lines = marks_read.section_lines(row.content, index, hidden=output._hidden_cuts)
    output.stale_sections = marks_read.mark_outs(
        doc, owner=owner, mode=mode, draft_clears=lambda m: m.mark_id in cleared, lines=lines
    )
    if doc.sources is not None:  # the links were read
        output.derived_from = links_read.derived_from_out(doc.sources)
        output.replaced_by = links_read.replaced_by_out(doc.replaced_by)
        output.replaces = list(doc.replaces)


async def document_copy(
    org: str, namespace: str, source_uri: str, copy: str | None = None, *, publish: bool
) -> tuple[DocumentRow, str] | None:
    """The document at `source_uri` as `knowledge.get` reads it, and the copy it was read
    in: '' for the namespace's own, else a mirrored copy's `<mirror>/<source id>`. With
    `copy`, that copy alone is read, so another document that later appears at the same
    address never stands in for it. `publish` retains a mirrored copy's proof for a
    response that serves what the read found, as a get does."""
    from server.knowledge.app import source_access, source_documents

    plan = await source_access.prepare(org, [namespace])
    if not copy:
        row = await _ordinary_get_row(
            KnowledgeGetInput(org=org, namespace=namespace, source_uri=source_uri)
        )
        if row is not None:
            return row, ""
        if copy == "":
            return None
    if not plan.marked:
        return None
    pair = _copy_pair(source_uri, copy) if copy else None
    checked = await source_documents.get(plan, namespace, source_uri, copy=pair)
    if checked is None:
        return None
    if publish:
        source_publication.retain_document(plan, checked)
    mirror, uri = checked.row.namespace, checked.row.source_uri
    return checked.row, f"{mirror}/{uri.rpartition('#')[2]}"


def _copy_pair(source_uri: str, copy: str) -> tuple[str, str]:
    """A mirrored copy's (mirror, source URI) pair from the name `document_copy` gives it."""
    mirror, _, source = copy.partition("/")
    return mirror, f"{source_uri}#{source}"


async def known_documents(
    org: str, namespace: str, targets: list[tuple[str, str]], *, publish: bool
) -> set[tuple[str, str]]:
    """The (source URI, copy) pairs among `targets`, copies named as `document_copy` names
    them, that the caller may know of: the namespace's own document, deleted ones included,
    as `knowledge.get` serves them to every reader, and a mirrored copy the caller's access
    list admits now, read once for all of them (`source_documents.admitted_copies`). No
    text is read or served. `publish` retains the admitted copies' proofs for a response
    that serves their addresses, so access that ends before it is sent refuses it."""
    from server.knowledge.app import source_access, source_documents
    from server.knowledge.store import documents as documents_repo

    wanted = list(dict.fromkeys(targets))
    plan = await source_access.prepare(org, [namespace])
    own = await copy_freshness.served(org, namespace, [uri for uri, copy in wanted if not copy])
    known = {(uri, "") for uri in await documents_repo.known_uris(org, namespace, own)}
    pairs = {_copy_pair(uri, copy): (uri, copy) for uri, copy in wanted if copy}
    if plan.marked and pairs:
        admitted = await source_documents.admitted_copies(plan, namespace, list(pairs))
        if publish:
            source_publication.retain(Proofs(plan, tuple(admitted)))
        known |= {pairs[(i.candidate["namespace"], i.candidate["source_uri"])] for i in admitted}
    return known


async def ordinary_get(input: KnowledgeGetInput) -> KnowledgeGetOutput:
    """Read an ordinary document for mining without preparing a mirror leg."""
    return _get_output(await _ordinary_get_row(input), input.source_uri)


async def _ordinary_get_row(input: KnowledgeGetInput) -> DocumentRow | None:
    """The namespace's own document at the address; None for an address that holds
    nothing, and for a copy of an assigned source nobody verified within the bound,
    which is not read."""
    # served: hidden_text.served
    from server.knowledge.store import documents as documents_repo

    if await copy_freshness.hidden(input.org, input.namespace, input.source_uri):
        return None
    # A get right after an add must see it.
    return await documents_repo.get_one(
        input.org,
        input.namespace,
        input.source_uri,
        include_superseded=input.include_superseded,
        own_write=True,
    )


def _get_output(
    row: DocumentRow | None,
    source_uri: str,
    *,
    mirrored: bool = False,
    lines: LineRange | None = None,
    include_hidden: bool = False,
) -> KnowledgeGetOutput:
    """The answer of a read of `row`: the one place a row's text is served, without the
    passages the original hid unless `include_hidden` (a person's read); `lines` cut
    and counted on that text."""
    if row is None:
        return KnowledgeGetOutput(found=False, source_uri=source_uri)
    s = hidden_reads.served(
        row.content, row.hidden_json, row.hidden_visible, op="knowledge.get", include=include_hidden
    )
    content = s.text
    passages = list(s.passages)
    line_count: int | None = None
    if lines is not None:
        content, line_count = doc_lines.select_lines(s.text, lines.start, lines.end)
        passages = _in_lines(s.text, passages, lines.start, lines.end)
    metadata = json_object(row.metadata)
    link, date = source_fields.served(
        metadata.get(source_fields.LINK_KEY), metadata.get(source_fields.DATE_KEY)
    )
    output = KnowledgeGetOutput(
        found=True,
        source_uri=source_uri,
        title=row.title,
        description=row.description,
        content=content,
        line_count=line_count,
        properties=None if mirrored else dict(read_frontmatter(row.content).properties),
        tags=public_tags(row.tags) if mirrored else row.tags,
        metadata=metadata,
        ingested_at=row.ingested_at,
        superseded=row.superseded_at is not None,
        doc_id=row.doc_id,
        revision=row.revision,
        format=row.format or None,
        parser=row.parser or None,
        coverage=json.loads(row.coverage) if row.coverage else None,
        content_sha256=row.content_sha256 or None,
        source_link=link,
        source_modified_at=date,
        hidden_omitted=s.omitted,
        hidden_note=mark_notes.hidden_omitted_note(s.omitted),
        hidden_passages=[
            HiddenPassageOut(
                passage_sha256=p.passage_sha256,
                reason=p.reason,
                label=p.label,
                place=p.place,
                start=p.start,
                end=p.end,
                excluded=p.excluded,
            )
            for p in passages
        ],
    )
    output._hidden_cuts = s.cuts
    return output


def _in_lines(
    text: str, passages: Sequence[hidden_text.ServedPassage], start: int, end: int
) -> list[hidden_text.ServedPassage]:
    """The passages of `text` that lie in its lines `start`..`end`, cut to them, offsets
    into those lines as `doc_lines.select_lines` joins them."""
    if not passages:
        return []
    lines = doc_lines.split_lines(text)
    first, last = start - 1, min(end, len(lines)) - 1
    if first > last:
        return []
    starts = [0]  # each line's offset in `text`, up to `last`: a line ends in '\n' or '\r\n'
    for line in lines[:last]:
        at = starts[-1] + len(line)
        starts.append(at + 1 + (text[at] == "\r"))
    base = {}
    at = 0
    for k in range(first, last + 1):
        base[k] = at
        at += len(lines[k]) + 1

    def joined(p: int) -> int:
        k = min(max(bisect_right(starts, p) - 1, first), last)
        return base[k] + min(max(p - starts[k], 0), len(lines[k]))

    lo, hi = starts[first], starts[last] + len(lines[last])
    out = []
    for p in passages:
        if p.end <= lo or p.start >= hi:
            continue
        a, b = joined(max(p.start, lo)), joined(min(p.end, hi))
        if a < b:
            out.append(dataclasses.replace(p, start=a, end=b))
    return out


async def document_chunks(
    org: str, namespace: str, source_uri: str, *, include_hidden: bool = False
) -> list[CorpusChunk]:
    """`served_chunks`' chunks alone."""
    return (await served_chunks(org, namespace, source_uri, include_hidden=include_hidden))[0]


async def served_chunks(
    org: str, namespace: str, source_uri: str, *, include_hidden: bool = False
) -> tuple[list[CorpusChunk], int]:
    """The document's served chunks for the current embedding model, in document order, each
    with its section path, the revision it was written as and its locator; and how many
    chunks the original hid were left out. A chunk the original hid is read only with
    `include_hidden` (a person's read), and any chunk with a hidden-text reason is led by
    its label for the model. Empty for a document chunked under another model, until
    `loom rechunk`, and for a copy of an assigned source nobody verified within the
    bound."""
    # served: hidden_text.served
    from server.knowledge.store import chunks as knowledge_repo

    if await copy_freshness.hidden(org, namespace, source_uri):
        return [], 0

    listed = await knowledge_repo.list_for_doc(
        org, namespace, source_uri, embedding_model=get_embedder().model_name
    )
    rows, _ = await pg_serving.keep_served(org, listed)  # as the outline's
    shown = [r for r in rows if include_hidden or not r.hidden]
    out = [
        corpus_chunk(source_uri, r.chunk_idx, r.content, r.chunk_metadata, r.hidden_reason)
        for r in shown
    ]
    return out, len(rows) - len(shown)


def corpus_chunk(
    source_uri: str,
    idx: int,
    content: object,
    chunk_metadata: object,
    hidden_reason: str,
    *,
    stored_at: tuple[str, str] | None = None,
) -> CorpusChunk:
    """One chunk as a model reads it: its text, led by its hidden-text label when the
    original hid it, and where its stored text stands in the document's text.
    `stored_at`: a mirrored copy's mirror row (`CorpusChunk.stored_at`)."""
    from server.memory.domain.corpus_synthesis import CorpusChunk

    meta = read_structure(chunk_metadata)
    text = str(content or "")
    # A chunk records its place only with a section path; without one the 0 read back
    # is no place (`search._structure`).
    start = meta.char_start if meta.section_path else -1
    return CorpusChunk(
        source_uri=source_uri,
        idx=int(idx),
        text=f"{hidden_text.label(hidden_reason)}\n{text}" if hidden_reason else text,
        section_path=meta.section_path,
        revision=meta.revision,
        locator=meta.locator,
        stored_at=stored_at,
        char_start=start,
        char_end=start + len(text) if start >= 0 else -1,
    )
