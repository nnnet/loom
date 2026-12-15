"""What a page of knowledge hits says of the code its sections describe, of the
documents it was built from and of the document that replaces it: each hit's code state,
the anchors that left fresh, its changed sources, its replacer, where its text is fixed
and the note that words it, and stale or replaced hits ranked below their fresh peers by
the memory rule (`code_change.rank_down`)."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import cast

from server.core import request_work
from server.core.error_summary import error_summary
from server.knowledge.api.models_knowledge import _SearchHit
from server.knowledge.app import (
    discussion_hits,
    document_rules,
    links_read,
    marks_read,
    synced_from,
)
from server.knowledge.app.code_readers import repo_display_names
from server.knowledge.app.document_rules import ReaderDoc
from server.knowledge.app.hit_documents import page_rows, stored_at
from server.knowledge.app.marks_read import EMPTY_VIEW, Key, SectionView, ServedDocumentMarks
from server.knowledge.domain import mark_notes
from server.knowledge.domain.document_review import ReviewRules
from server.knowledge.domain.mark_notes import ReaderVerdict, ServedPart, ServedReplacer, WriteMode
from server.knowledge.domain.sources import json_object
from server.knowledge.domain.text_owner import LOOM_OWNER, TextOwner, text_owner
from server.knowledge.store.documents import PageDocument
from server.memory.api.models_crud import CodeLink
from server.memory.domain import code_change
from server.memory.domain.use_guidance import document_guidance
from server.observability import degradations
from server.settings import settings


@dataclass(frozen=True)
class ServedPage:
    """What a page's reader is told of its documents' marks, by stored address (None when
    they could not be read), and the repositories' display names, resolved once."""

    marks: Mapping[Key, ServedDocumentMarks] | None
    names: Mapping[str, str]

    @classmethod
    def unread(cls, org: str) -> ServedPage:
        return cls(None, repo_display_names(org))


async def read(org: str, hits: Sequence[_SearchHit], *, op: str) -> ServedPage:
    """The served marks of the documents `hits` read; unread, after a degradation note
    in `op`'s name, when the read failed."""
    try:
        page = await marks_read.marks_for(org, [stored_at(h) for h in hits], replaced_by=True)
    except Exception as e:  # noqa: BLE001 — a failed marks read serves the hits as unknown, never fails the search
        degradations.partial(op, "marks_unread", error_summary(e))
        return ServedPage.unread(org)
    return ServedPage(marks_read.served(page), page.names)


def _owner(hit: _SearchHit, row: PageDocument | None, names: Mapping[str, str]) -> TextOwner:
    if row is None:
        return LOOM_OWNER
    return text_owner(
        source_uri=row["source_uri"],
        tags=hit.tags,
        metadata=json_object(row["metadata"]),
        actor=row["actor"],
        fmt=hit.format,
        ingestion_id="",
        source_link=hit.source_link or "",
        repo_names=names,
        synced_name=hit.synced_from.name if hit.synced_from else "",
    )


def _view(
    hit: _SearchHit, row: PageDocument | None, doc: ServedDocumentMarks | None
) -> SectionView:
    if row is None or doc is None:
        return EMPTY_VIEW
    return marks_read.section_view(
        doc, hit.section_path, live_sha256=row["content_sha256"], live_version=row["version"]
    )


def _worst(parts: Sequence[ServedPart]) -> ServedPart | None:
    """The worst part; of parts in one state, one whose repository the caller reads
    (it carries the commits a redacted part does not), then the first by path and name."""
    rank = code_change.STATE_RANK

    def order(p: ServedPart) -> tuple[int, bool, str, str]:
        place = p.place
        return (
            -rank[p.state],
            not p.change_readable,
            place.path if place else "",
            place.name if place else "",
        )

    return min((p for p in parts if p.state in rank), key=order, default=None)


def _moved(p: ServedPart) -> CodeLink | None:
    if p.place is None or p.was is None or p.place == p.was:
        return None
    return CodeLink(
        code_namespace=p.code_namespace,
        path=p.place.path,
        symbol=p.place.name,
        start_line=p.place.start_line,
        end_line=p.place.end_line,
        state=cast(code_change.CodeState, p.state),
        changed_since=p.latest_commit if p.state in code_change.DEMOTED else "",
        was_path=p.was.path,
        was_symbol=p.was.name,
    )


async def reader_rules(
    org: str, hits: Sequence[_SearchHit], *, op: str
) -> dict[str, ReviewRules] | None:
    """The review rules of the namespaces `hits` are stored in, read beside their
    documents and marks for `apply` (`document_rules.rules_for_agent`, degrading in
    `op`'s name); None for a person, whose write they never decide."""
    return await document_rules.rules_for_agent(org, {stored_at(h)[0] for h in hits}, op=op)


def _verdicts(
    hits: Sequence[_SearchHit],
    found: Mapping[Key, PageDocument],
    page: ServedPage,
    rules: Mapping[str, ReviewRules] | None,
) -> dict[Key, ReaderVerdict]:
    """The review verdict the caller's write would get on each hit's document under
    `rules` (`reader_rules`), by stored address: what its note tells the caller; only
    for a hit whose document holds open marks, since no other hit words a note."""
    marks = page.marks
    if rules is None or not marks:
        return {}
    readers = []
    for hit in hits:
        key = stored_at(hit)
        doc = marks.get(key)
        row = found.get(key)
        if doc is not None and doc.marks and row is not None:
            readers.append(ReaderDoc(*key, _owner(hit, row, page.names).kind, row["protected_by"]))
    return document_rules.verdicts_under(readers, rules, actor=document_rules.review_actor())


def _set_fields(
    hit: _SearchHit,
    view: SectionView,
    owner: TextOwner,
    mode: WriteMode,
    replacer: ServedReplacer | None,
) -> None:
    # a returned part reads fresh: it names nothing to check
    parts = [
        p for m in view.marks if m.cause == "code" for p in m.open_parts if p.state != "returned"
    ]
    worst = _worst(parts)
    hit.code_state = "" if view.code_state == "not_applicable" else view.code_state
    hit.code_changed_since = (
        worst.latest_commit if worst is not None and worst.state in code_change.DEMOTED else ""
    )
    hit.code_rev = worst.anchored_commit if worst is not None else ""
    hit.code_moved = [link for p in parts if (link := _moved(p)) is not None]
    hit.stale_anchors = [marks_read.part_out(p) for p in parts]
    hit.derived_from_changes = [
        links_read.source_out(p.source)
        for m in view.marks
        if m.cause == "source"
        for p in m.open_parts
        if p.source is not None
    ]
    hit.replaced_by = links_read.replaced_by_out(replacer)
    hit.stale_note = mark_notes.hit_note(
        view.marks,
        view.checks,
        owner=owner,
        mode=mode,
        draft_clears=False,
        replaced_by=replacer,
    )


def apply(
    hits: list[_SearchHit],
    found: Mapping[Key, PageDocument],
    page: ServedPage,
    *,
    order: str,
    rules: Mapping[str, ReviewRules] | None = None,
) -> list[_SearchHit]:
    """Set each hit's text owner, code fields, replacer, note (worded for the verdict the
    caller's write would get under `rules`, `publish` without them) and use guidance; in
    relevance order, move each hit whose section ranks lower, or that a live document
    replaces, below its fresh peers. A page whose marks were not read serves every hit's
    code as unknown. Answers the hits in served order."""
    marks = page.marks
    judged = _verdicts(hits, found, page, rules)
    demoted: list[bool] = []
    for hit in hits:
        key = stored_at(hit)
        row = found.get(key)
        owner = _owner(hit, row, page.names)
        hit.text_owner = owner
        if marks is None:  # never fresh nor not_applicable: nothing was read
            hit.code_state = "unknown"
            hit.use_guidance = document_guidance(
                hit.source_class, hit._source_state, code_state="unknown"
            )
            demoted.append(False)
            continue
        doc = marks.get(key)
        view = _view(hit, row, doc)
        replacer = doc.replaced_by if doc is not None and row is not None else None
        mode = mark_notes.write_mode(owner, judged.get(key, "publish"))
        _set_fields(hit, view, owner, mode, replacer)
        lowering = next((m for m in view.marks if m.demotes), None)
        hit._lowered_by = lowering.section_key if lowering is not None else None
        hit.use_guidance = document_guidance(
            hit.source_class,
            hit._source_state,
            code_state=view.code_state,
            built_from=doc.built_from if doc is not None and row is not None else None,
            replaced=replacer is not None,
        )
        demoted.append(view.demotes or replacer is not None)
    return _demoted(hits, demoted) if order == "relevance" else hits


async def _marks_and_rules(
    org: str, hits: list[_SearchHit], *, op: str
) -> tuple[ServedPage, dict[str, ReviewRules] | None]:
    """The marks (`read`) and review rules (`reader_rules`) of `hits`' documents; the
    page served as unread, after a degradation note in `op`'s name, when the rules read
    fails (the marks read degrades on its own)."""
    try:
        return await asyncio.gather(read(org, hits, op=op), reader_rules(org, hits, op=op))
    except Exception as e:  # noqa: BLE001 — a failed rules read serves the hits' code as unknown, never drops them
        degradations.partial(op, "marks_unread", error_summary(e))
        return ServedPage.unread(org), None


async def mark_passages(org: str, hits: list[_SearchHit], *, op: str) -> list[_SearchHit]:
    """`apply` for hits a surface serves as text, whose documents no pass read (`op`, as
    `context.pack`): their documents, marks and review rules read here, and from the same
    rows whether a worker copy's source is syncing (`synced_from.source_states`) and who
    said a passage of a meeting or chat (`discussion_hits`); the hits in relevance order.
    A failed document read serves every hit's code and every copy's source as unknown,
    and names no speaker; a failed marks or rules read serves the code as unknown and
    keeps the rows that were read."""
    if not hits:
        return hits
    try:
        rows, (page, rules) = await asyncio.gather(
            page_rows(org, [stored_at(h) for h in hits]), _marks_and_rules(org, hits, op=op)
        )
    except Exception as e:  # noqa: BLE001 — a failed document read serves the hits as unknown, never drops them
        degradations.partial(op, "marks_unread", error_summary(e))
        rows, page, rules = [], ServedPage.unread(org), None
    found = {(r["namespace"], r["source_uri"]): r for r in rows}
    states = await synced_from.source_states(org, hits, found)
    for hit in hits:
        hit._source_state = states.get(stored_at(hit), "")
    await discussion_hits.attach_discussion(org, hits, include_turns=False, rows=found)
    return apply(hits, found, page, order="relevance", rules=rules)


def served_key(hit: _SearchHit) -> tuple[str, str, int]:
    """How a reply's hit is matched to the render that ranked it (`note_lowered`)."""
    return (hit.namespace, hit.source_uri, hit.chunk_idx)


def note_lowered(hits: Sequence[_SearchHit]) -> None:
    """Hand the request each hit of a render and the section whose open mark ranked it
    lower: the reply names those it serves on its ledger row
    (`request_work.note_served_hits`)."""
    for hit in hits:
        request_work.note_lowered_hit(served_key(hit), stored_at(hit), hit._lowered_by)


@dataclass
class _Ranked:
    """What `code_change.rank_down` reads of a row."""

    hit: _SearchHit
    score_components: dict[str, float] = field(default_factory=dict)
    _code_ranked_down: bool = False
    below_threshold: bool = False


def _demoted(hits: list[_SearchHit], flags: Sequence[bool]) -> list[_SearchHit]:
    """`hits` with each flagged one moved below the next unflagged rows, by the memory rule:
    never past a noise row, never one an exact key placed, scores kept."""
    rows = [
        _Ranked(h, {"identifier_match": 1.0} if h.keys_matched else {}, flag, h.noise)
        for h, flag in zip(hits, flags, strict=True)
    ]
    moved = code_change.rank_down(rows, settings.memory_search_code_changed_places, rescore=False)
    return [r.hit for r in moved]


__all__ = ["ServedPage", "apply", "mark_passages", "note_lowered", "read", "served_key"]
