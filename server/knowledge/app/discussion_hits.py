"""The `discussion` object a read serves for a meeting or chat document: the fields of its
turn map and, with include_turns, a page of its turns; and for each chunk, passage or
quote a read cites from one, the turns the cited text covers, with the labels agent text
prints for them (docs/architecture/discussion-contract.md).

A document's map is read by the key of the row the read answers, so a page always
describes the text served beside it; a cited text's map by the revision the text was
read as. Participant emails go to the namespace's admins only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from server.auth import authz
from server.auth.authz import Role
from server.core import cursor_envelope
from server.core.ch import own_write_reads
from server.knowledge.api.models_citations import CitationAnswer
from server.knowledge.api.models_discussion import (
    DiscussionDocument,
    DiscussionHit,
    DiscussionParticipant,
    LowConfidenceSpan,
    Turn,
)
from server.knowledge.api.models_knowledge import _CitedChunk, _SearchHit
from server.knowledge.app import hit_documents
from server.knowledge.domain import discussion, source_fields
from server.knowledge.domain.discussion import CitedSpan
from server.knowledge.domain.sources import json_object
from server.knowledge.store import discussion_turns
from server.memory.domain.context_layout import label_part
from server.memory.domain.served_label import TURN_SPEAKERS_SHOWN

if TYPE_CHECKING:
    from server.knowledge.store.documents import DocumentRow, PageDocument

INCLUDE_TURNS_PAST_TIME = (
    "include_turns reads the document as it is now; send it without known_as_of or revision"
)
INCLUDE_TURNS_WITH_LINES = (
    "include_turns serves char ranges in the whole document's text; send it without lines"
)
TURNS_CURSOR_ALONE = "turns_cursor needs include_turns: true"
# The budget shapes of a meeting or chat document's read (OP_SHAPE_BUDGETS_P99_MS): its
# turn map's header read after the row's, and a page of turns.
DISCUSSION_SHAPE = "discussion"
TURNS_SHAPE = "turns"
_LAST_TURN = 1_000_000  # not a setting: past any map's turn count; a cursor past the end reads none


def _served_range(start: int, end: int, base: int, limit: int | None) -> tuple[int, int]:
    """A char range of the document's text in a served text that starts at `base` of it,
    clipped to the served text's `limit` chars when it has one."""
    start, end = max(0, start - base), max(0, end - base)
    return (start, end) if limit is None else (min(start, limit), min(end, limit))


def wire_turn(t: discussion.Turn, *, base: int = 0, limit: int | None = None) -> Turn:
    """A turn as the wire serves it, its char range in a served text that starts at
    `base` of the document's text and holds `limit` chars (None: the whole text)."""
    char_start, char_end = _served_range(t.char_start, t.char_end, base, limit)
    return Turn(
        turn_id=t.turn_id,
        speaker=t.speaker,
        offset_start_ms=t.offset_start_ms,
        offset_end_ms=t.offset_end_ms,
        recording_file=t.recording_file,
        said_at=t.said_at,
        permalink=t.permalink,
        char_start=char_start,
        char_end=char_end,
    )


def _digest(row: DocumentRow) -> str:
    """What a turns cursor is bound to: the revision of the document it pages."""
    key = {"namespace": row.namespace, "source_uri": row.source_uri, "revision": row.revision}
    return cursor_envelope.filters_digest(key)


def _cursor(row: DocumentRow, index: int) -> str:
    return cursor_envelope.pack({"t": index}, _digest(row))


def turns_start(row: DocumentRow, cursor: str | None) -> int:
    """The index of the first turn `cursor` reads in `row`'s revision, 0 without one.
    CursorFiltersChangedError for a cursor of another revision: a document written since
    may have no map to page, so a caller checks it before any read of the document's."""
    if not cursor:
        return 0
    checks = {"t": cursor_envelope.whole_to(_LAST_TURN)}
    fields = cursor_envelope.unpack(
        cursor, checks, _digest(row), discussion.TURNS_CURSOR_CHARS, position="t"
    )
    return int(fields["t"])


def _source_time(date: str | None) -> datetime | None:
    """A served source date (`source_fields.served`) as a time: the item time of a
    discussion document."""
    return datetime.fromisoformat(date) if date else None


def row_source(row: DocumentRow) -> tuple[str | None, datetime | None]:
    """The link and source date `row`'s metadata serves (`source_fields.served`)."""
    meta = json_object(row.metadata)
    link, date = source_fields.served(
        meta.get(source_fields.LINK_KEY), meta.get(source_fields.DATE_KEY)
    )
    return link, _source_time(date)


def _spans_in(
    tm: discussion.TurnMap, lo: int, hi: int, *, base: int = 0, limit: int | None = None
) -> list[LowConfidenceSpan]:
    """The low-confidence spans that share a char with `[lo, hi)` of the document's text,
    their ranges served as `wire_turn` serves a turn's."""
    spans = []
    for a, b, score, offset in tm.low_confidence:
        if a < hi and b > lo:
            start, end = _served_range(a, b, base, limit)
            spans.append(
                LowConfidenceSpan(
                    char_start=start, char_end=end, asr_confidence=score, offset_ms=offset
                )
            )
    return spans


def kind_of(row: DocumentRow) -> discussion.Kind | Literal[""]:
    """`meeting` or `chat` for a discussion document, else ''."""
    return discussion.discussion_kind(json_object(row.metadata))


async def document_discussion(
    org: str, row: DocumentRow, *, include_turns: bool, start: int = 0
) -> DiscussionDocument | None:
    """The meeting or chat fields of `row`'s revision; with `include_turns`, the page of
    its turns from index `start` (`turns_start`). None for a document that is no meeting
    or chat; `section` with no turns for one whose revision has no map. A failed map read
    raises."""
    kind = kind_of(row)
    if not kind:
        return None
    key = (row.namespace, row.source_uri, row.revision)
    # As the row was read: a replica that has the row but not yet its map would read
    # a revision just written as `section`.
    with own_write_reads():
        found = await discussion_turns.turn_maps_many(org, [key], with_turns=include_turns)
    tm = found.get(key)
    if tm is None:
        return DiscussionDocument(
            kind=kind, title=row.title, time_precision="section", item_time=row_source(row)[1]
        )
    page = tm.turns[start : start + discussion.TURNS_PAGE] if include_turns else ()
    after = start + len(page)
    admin = bool(tm.emails()) and bool(await authz.row_reach(org, row.namespace, Role.ADMIN))
    return DiscussionDocument(
        kind=kind,
        title=row.title,
        topic=tm.topic,
        item_time=tm.item_time,
        recording_link=tm.recording_link or None,
        recording_files=tm.recording_files,
        time_precision=tm.time_precision,
        confidence_available=tm.confidence_available,
        low_confidence_spans=_spans_in(tm, page[0].char_start, page[-1].char_end) if page else [],
        participants=[
            DiscussionParticipant(name=p.name, email=(p.email or None) if admin else None)
            for p in tm.participants
        ],
        turns=[wire_turn(t) for t in page],
        next_turns_cursor=_cursor(row, after) if include_turns and after < len(tm.turns) else None,
    )


def _search_span(h: _SearchHit, *, narrow: bool) -> CitedSpan:
    """A search hit's chunk, placed by the chunk's recorded start; a narrowed hit's
    sentence window too, with `narrow`. Its ranges are served in the hit's content."""
    namespace, uri = hit_documents.stored_at(h)
    start = h._char_start
    narrowed = None
    if narrow and start >= 0 and h.span_end > h.span_start:
        narrowed = (start + h.span_start, start + h.span_end)
    return CitedSpan(
        namespace=namespace,
        source_uri=uri,
        revision=h.revision,
        doc_start=start,
        doc_end=start + len(h.content) if start >= 0 else -1,
        narrow=narrowed,
        base=max(0, start),
        limit=len(h.content),
        kind=h._discussion_kind,
        title=h.title,
        source_link=h.source_link,
        item_time=_source_time(h.source_modified_at),
    )


def _span_of(h: Any, *, narrow: bool) -> CitedSpan | None:
    """Where the text `h` cites stands in its document: a search hit's chunk, a
    synthesized answer's cited chunk, a found quote. None for a hit that cites nothing
    placeable in a stored document."""
    if isinstance(h, _SearchHit):
        return _search_span(h, narrow=narrow)
    if isinstance(h, _CitedChunk | CitationAnswer):
        return h._cited
    return None


def _with_row(s: CitedSpan, row: PageDocument | None) -> CitedSpan:
    """`s` with what its live document row says: whether it is a meeting or chat ('' with
    no row: no `discussion`), and the title, link and date a hit read without document
    fields lacks."""
    if row is None:
        return replace(s, kind="")
    link, date = source_fields.served(row["source_link"], row["source_modified_at"])
    return replace(
        s,
        kind=discussion.discussion_kind(json_object(row["metadata"])),
        title=s.title or row["title"],
        source_link=s.source_link or link,
        item_time=s.item_time or _source_time(date),
    )


def _cited_ends(cited: Sequence[discussion.Turn]) -> tuple[discussion.Turn, ...]:
    """The first and last of `cited`, once each."""
    return tuple(cited[:1]) + tuple(cited[1:][-1:])


def hit_discussion(
    turn_map: discussion.TurnMap | None, span: CitedSpan, *, all_turns: bool
) -> DiscussionHit:
    """The `discussion` of the text `span` cites: the turns it covers (all of them, up to
    `MAX_HIT_TURNS`, with `all_turns`, else the first and last), every speaker among them
    and where the first starts. With no map (a revision no map was written for) or no
    place in the text, the document's fields alone, at `section` precision without a
    map."""
    kind = span.kind
    assert kind, "attach_discussion passes only spans of a meeting or chat"
    if turn_map is None:
        return DiscussionHit(
            kind=kind, title=span.title, item_time=span.item_time, time_precision="section"
        )
    lo, hi = span.narrow or (span.doc_start, span.doc_end)
    cited = turn_map.overlapping(lo, hi) if span.doc_start >= 0 else ()
    listed = cited[: discussion.MAX_HIT_TURNS] if all_turns else _cited_ends(cited)
    first = cited[0] if cited else None
    offset = ""
    if first is not None and first.offset_start_ms is not None:
        offset = discussion.offset_text(
            first.offset_start_ms,
            turn_map.time_precision,
            file=first.recording_file,
            files=turn_map.recording_files,
        )
    return DiscussionHit(
        kind=kind,
        title=span.title,
        topic=turn_map.topic,
        item_time=turn_map.item_time or span.item_time,
        recording_link=turn_map.recording_link or None,
        recording_files=turn_map.recording_files,
        offset_text=offset,
        time_precision=turn_map.time_precision,
        confidence_available=turn_map.confidence_available,
        low_confidence_spans=_spans_in(turn_map, lo, hi, base=span.base, limit=span.limit)
        if cited
        else [],
        turns=[wire_turn(t, base=span.base, limit=span.limit) for t in listed],
        turn_count=len(cited),
        speakers=list(discussion.speakers_of(cited)[: discussion.MAX_HIT_TURNS]),
        turns_truncated=all_turns and len(cited) > discussion.MAX_HIT_TURNS,
    )


async def _with_rows(
    org: str, spans: list[CitedSpan], rows: Mapping[tuple[str, str], PageDocument] | None
) -> list[CitedSpan]:
    """`spans` with each one whose document's metadata is not read yet (`kind` None)
    completed from its live row (`_with_row`): from `rows` when the caller read them, else
    one keyed read of the stored addresses, no text. A copy whose source passed the
    withhold bound is not read, so it gets none."""
    unread = sorted({(s.namespace, s.source_uri) for s in spans if s.kind is None})
    if not unread:
        return spans
    found = rows
    if found is None:
        found = {
            (r["namespace"], r["source_uri"]): r for r in await hit_documents.page_rows(org, unread)
        }
    return [
        _with_row(s, found.get((s.namespace, s.source_uri))) if s.kind is None else s for s in spans
    ]


async def attach_discussion(
    org: str,
    hits: Sequence[Any],
    *,
    include_turns: bool,
    narrow: bool = False,
    rows: Mapping[tuple[str, str], PageDocument] | None = None,
) -> None:
    """Set `discussion` on each of `hits` that cites a meeting or chat: search hits,
    synthesized answers' cited chunks and found quotes. One read of the documents a hit
    carries no metadata of (none when the caller passes the `rows` it read, by stored
    address), then one keyed read of the turn maps of every cited revision. A search hit
    with no link takes its document's (a Meet export's Drive file) and, a meeting's, its
    recording's. With `narrow`, a narrowed search hit names the turns of its sentence
    window. A failed read raises: an answer without its speakers would misstate who said
    the text."""
    placed = [(h, s) for h in hits if (s := _span_of(h, narrow=narrow)) is not None]
    if not placed:
        return
    spans = await _with_rows(org, [s for _, s in placed], rows)
    cited = [(h, s) for (h, _), s in zip(placed, spans, strict=True) if s.kind]
    keys = [(s.namespace, s.source_uri, s.revision) for _, s in cited if s.revision]
    # Not under own_write_reads(), unlike a document read: hits are read with the
    # consistency of the search that found them, and a replica behind a revision just
    # written serves its hit at `section` precision, never another revision's turns.
    maps = await discussion_turns.turn_maps_many(org, keys)
    for h, s in cited:
        found = maps.get((s.namespace, s.source_uri, s.revision)) if s.revision else None
        h.discussion = hit_discussion(found, s, all_turns=include_turns or s.narrow is not None)
        if isinstance(h, _SearchHit) and not h.source_link:
            h.source_link = s.source_link or h.discussion.recording_link


def evidence_labels(
    d: DiscussionHit, *, source_link: str | None = None, printed_link: str = ""
) -> str:
    """The bracket labels of an agent text line cited from a meeting or chat:
    ` speaker=` (the cited text's speakers, `TURN_SPEAKERS_SHOWN` at most), ` at=` (the
    UTC time the first cited turn starts), ` offset=` (where it starts in a meeting's
    recording, `N/m:ss` in recording file N of several) and ` link=` (the recording, a
    chat's first cited message, else `source_link`), each left out when unknown, and
    `link=` when it is the `printed_link` the line prints elsewhere. Names and links go
    through `label_part`, so a name's own comma does not split it."""
    first = d.turns[0] if d.turns else None
    labels = []
    if d.speakers:
        names = ",".join(label_part(name) for name in d.speakers[:TURN_SPEAKERS_SHOWN])
        labels.append(f" speaker={names}")
    if first is not None and first.said_at is not None:
        labels.append(f" at={first.said_at.astimezone(UTC):%H:%M}Z")
    if d.kind == "meeting" and first is not None and first.offset_start_ms is not None:
        clock = discussion.clock_text(first.offset_start_ms)
        several = d.recording_files > 1 and first.recording_file >= 1
        labels.append(f" offset={first.recording_file}/{clock}" if several else f" offset={clock}")
    permalink = first.permalink if d.kind == "chat" and first is not None else ""
    link = d.recording_link or permalink or source_link or ""
    if link and link != printed_link:
        labels.append(f" link={label_part(link)}")
    return "".join(labels)


def said_day(d: DiscussionHit) -> str:
    """When the cited text was said, ISO 8601 in UTC: the first cited turn's time, else
    the meeting's or chat's item time; '' when neither is known. A line prints its day."""
    first = d.turns[0] if d.turns else None
    at = first.said_at if first is not None and first.said_at is not None else d.item_time
    return at.astimezone(UTC).isoformat() if at is not None else ""


__all__ = [
    "DISCUSSION_SHAPE",
    "INCLUDE_TURNS_PAST_TIME",
    "INCLUDE_TURNS_WITH_LINES",
    "TURNS_CURSOR_ALONE",
    "TURNS_SHAPE",
    "attach_discussion",
    "document_discussion",
    "evidence_labels",
    "hit_discussion",
    "kind_of",
    "row_source",
    "said_day",
    "turns_start",
    "wire_turn",
]
