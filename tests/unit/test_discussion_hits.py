"""Every chunk, passage or quote a read serves from a meeting or chat names its turns: the
`discussion` a hit carries (`discussion_hits.attach_discussion`) and the labels agent text
prints for it (`evidence_labels`, `said_day`)."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.knowledge.api.models_citations import CitationAnswer
from server.knowledge.api.models_discussion import DiscussionHit
from server.knowledge.api.models_knowledge import _CitedChunk, _SearchHit
from server.knowledge.app import discussion_hits, document_reads
from server.knowledge.domain.discussion import CitedSpan, Turn, TurnMap

WHEN = datetime(2026, 11, 3, 14, 0, tzinfo=UTC)
ZOOM = {"ingested_format": "transcript"}
SLACK = {"source_kind": "slack"}


def _turn(n: int, speaker: str = "Ben", *, start: int, end: int, **over: Any) -> Turn:
    fields: dict[str, Any] = {
        "turn_id": n,
        "speaker": speaker,
        "speaker_ref": -1,
        "offset_start_ms": n * 60_000,
        "offset_end_ms": n * 60_000 + 30_000,
        "said_at": WHEN + timedelta(minutes=n),
        "char_start": start,
        "char_end": end,
        "permalink": "",
        "asr_confidence": None,
        "recording_file": 1,
    }
    return Turn(**(fields | over))


def _map(turns: list[Turn], **over: Any) -> TurnMap:
    fields: dict[str, Any] = {
        "kind": "meeting",
        "item_type": "meeting_transcript",
        "item_time": WHEN,
        "time_precision": "turn",
        "recording_start": WHEN,
        "recording_link": "",
        "topic": "Weekly",
        "participants": (),
        "turns": tuple(turns),
        "low_confidence": (),
        "confidence_available": False,
        "recording_files": 1,
    }
    return TurnMap(**(fields | over))


def _speakers(*names: str, width: int = 100) -> list[Turn]:
    """One turn per name, `width` chars each, back to back from char 0."""
    return [_turn(n, name, start=(n - 1) * width, end=n * width) for n, name in enumerate(names, 1)]


def _hit(
    start: int, length: int, *, uri: str = "zoom://m/1", ns: str = "team", **over: Any
) -> _SearchHit:
    hit = _SearchHit(
        source_uri=uri,
        chunk_idx=0,
        content="x" * length,
        tags=[],
        distance=0.1,
        similarity=0.9,
        namespace=ns,
        revision=over.pop("revision", 2),
        **over,
    )
    hit._char_start = start
    hit._discussion_kind = "meeting"
    return hit


def _span(lo: int, hi: int, **over: Any) -> CitedSpan:
    fields: dict[str, Any] = {
        "namespace": "team",
        "source_uri": "zoom://m/1",
        "revision": 2,
        "doc_start": lo,
        "doc_end": hi,
        "narrow": None,
        "base": 0,
        "limit": None,
        "kind": "meeting",
        "title": "Weekly",
        "source_link": None,
        "item_time": None,
    }
    return CitedSpan(**(fields | over))


@pytest.fixture
def stored(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Turn maps and live document rows as the reads find them, with every read logged."""
    state: dict[str, Any] = {"maps": {}, "rows": {}, "map_reads": [], "row_reads": []}

    async def turn_maps_many(org: str, keys: Any, *, with_turns: bool = True, **_: Any) -> Any:
        state["map_reads"].append(sorted(set(keys)))
        return {k: state["maps"][k] for k in keys if k in state["maps"]}

    async def page_rows(org: str, keys: Any) -> list[dict[str, Any]]:
        state["row_reads"].append(sorted(keys))
        return [state["rows"][k] for k in keys if k in state["rows"]]

    monkeypatch.setattr(discussion_hits.discussion_turns, "turn_maps_many", turn_maps_many)
    monkeypatch.setattr(discussion_hits.hit_documents, "page_rows", page_rows)
    return state


def _row(ns: str, uri: str, metadata: dict[str, Any], **over: Any) -> dict[str, Any]:
    return {
        "namespace": ns,
        "source_uri": uri,
        "title": over.get("title", "Planning"),
        "source_link": over.get("source_link", ""),
        "source_modified_at": over.get("source_modified_at", ""),
        "metadata": json.dumps(metadata),
    }


def _attach(hits: list[Any], *, include_turns: bool = False, narrow: bool = False) -> None:
    asyncio.run(
        discussion_hits.attach_discussion("acme", hits, include_turns=include_turns, narrow=narrow)
    )


# ------------------------------------------------------------------ which turns a hit names


def test_a_chunk_over_three_turns_names_the_first_and_last_in_its_own_content(
    stored: dict[str, Any],
) -> None:
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers("Ben", "Ana", "Cy", "Dee"))
    # The chunk starts inside turn 1 and ends inside turn 3.
    hit = _hit(50, 200)
    _attach([hit])
    d = hit.discussion
    assert d is not None and d.turn_count == 3
    assert [t.turn_id for t in d.turns] == [1, 3]
    # Ranges count in the hit's content, clipped to it.
    assert [(t.char_start, t.char_end) for t in d.turns] == [(0, 50), (150, 200)]
    assert d.speakers == ["Ben", "Ana", "Cy"] and not d.turns_truncated
    assert d.time_precision == "turn" and d.offset_text == "1:00 into the recording"


def test_include_turns_lists_every_cited_turn(stored: dict[str, Any]) -> None:
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers("Ben", "Ana", "Cy", "Dee"))
    hit = _hit(50, 200)
    _attach([hit], include_turns=True)
    assert hit.discussion is not None
    assert [t.turn_id for t in hit.discussion.turns] == [1, 2, 3]


def test_more_than_twenty_cited_turns_list_twenty_and_say_so(stored: dict[str, Any]) -> None:
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers(*["Ben"] * 25, width=10))
    hit = _hit(0, 250)
    _attach([hit], include_turns=True)
    d = hit.discussion
    assert d is not None and d.turn_count == 25
    assert len(d.turns) == 20 and d.turns_truncated


def test_a_narrowed_hit_names_the_turns_of_its_sentence_window(stored: dict[str, Any]) -> None:
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers("Ben", "Ana", "Cy"))
    hit = _hit(50, 200, span="ok", span_start=70, span_end=120)
    _attach([hit], narrow=True)
    d = hit.discussion
    assert d is not None and [t.turn_id for t in d.turns] == [2]
    assert d.turn_count == 1 and d.speakers == ["Ana"]
    assert d.offset_text == "2:00 into the recording"
    # Without narrow_spans the same hit names the whole chunk's turns.
    again = _hit(50, 200, span="ok", span_start=70, span_end=120)
    _attach([again])
    assert again.discussion is not None and [t.turn_id for t in again.discussion.turns] == [1, 3]


def test_a_revision_with_no_map_reads_section(stored: dict[str, Any]) -> None:
    hit = _hit(0, 100, title="Weekly", source_modified_at="2026-11-03T14:00:00+00:00")
    _attach([hit])
    d = hit.discussion
    assert d is not None and d.time_precision == "section"
    assert d.turns == [] and d.turn_count == 0 and d.title == "Weekly"
    assert d.item_time == WHEN


def test_a_chunk_that_records_no_place_serves_the_item_fields_only(stored: dict[str, Any]) -> None:
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers("Ben", "Ana"))
    hit = _hit(-1, 100)
    _attach([hit])
    d = hit.discussion
    assert d is not None and d.time_precision == "turn" and d.topic == "Weekly"
    assert d.turns == [] and d.speakers == [] and d.offset_text == ""


def test_a_hit_of_any_other_document_gets_none(stored: dict[str, Any]) -> None:
    hit = _hit(0, 100, uri="doc://plan.pdf")
    hit._discussion_kind = ""
    _attach([hit])
    assert hit.discussion is None
    assert stored["map_reads"] == [[]] and stored["row_reads"] == []


def test_fifty_hits_in_three_namespaces_read_the_maps_once(stored: dict[str, Any]) -> None:
    hits = []
    for n in range(50):
        ns = f"ns{n % 3}"
        stored["maps"][(ns, f"zoom://m/{n}", 2)] = _map(_speakers("Ben"))
        hits.append(_hit(0, 50, uri=f"zoom://m/{n}", ns=ns))
    _attach(hits)
    assert len(stored["map_reads"]) == 1 and len(stored["map_reads"][0]) == 50
    assert all(h.discussion is not None and h.discussion.turn_count == 1 for h in hits)


def test_a_hit_read_without_document_fields_takes_them_from_its_row(stored: dict[str, Any]) -> None:
    drive = "https://docs.google.com/document/d/abc/edit"
    stored["rows"][("team", "gdrive://f/1")] = _row(
        "team",
        "gdrive://f/1",
        ZOOM,
        title="Standup transcript",
        source_link=drive,
        source_modified_at="2026-11-03T14:00:00+00:00",
    )
    stored["rows"][("team", "doc://plan")] = _row("team", "doc://plan", {}, source_link=drive)
    stored["rows"][("team", "gdrive://f/2")] = _row(
        "team", "gdrive://f/2", ZOOM, source_link="http://insecure.example/x"
    )
    meet, plain, insecure, gone = (
        _hit(0, 50, uri=u) for u in ("gdrive://f/1", "doc://plan", "gdrive://f/2", "gdrive://f/3")
    )
    for h in (meet, plain, insecure, gone):
        h._discussion_kind = None  # a pass that read no document fields
    _attach([meet, plain, insecure, gone])
    # One keyed read of the four addresses, no text.
    assert len(stored["row_reads"]) == 1 and len(stored["row_reads"][0]) == 4
    d = meet.discussion
    assert d is not None and d.title == "Standup transcript" and d.item_time == WHEN
    assert d.time_precision == "section"
    # The Drive link reaches the hit, so the agent's line can print it.
    assert meet.source_link == drive
    assert plain.discussion is None and plain.source_link is None
    assert insecure.discussion is not None and insecure.source_link is None
    # A copy whose source passed the withhold bound has no row read: no `discussion`.
    assert gone.discussion is None


def test_rows_the_caller_read_are_not_read_again(stored: dict[str, Any]) -> None:
    """Fails when a pack's passages, whose rows the marks read already holds, read their
    documents a second time."""
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers("Ben"))
    hit = _hit(0, 100)
    hit._discussion_kind = None
    rows = {("team", "zoom://m/1"): _row("team", "zoom://m/1", ZOOM, title="Weekly sync")}
    asyncio.run(discussion_hits.attach_discussion("acme", [hit], include_turns=False, rows=rows))
    assert stored["row_reads"] == []
    assert hit.discussion is not None and hit.discussion.title == "Weekly sync"
    # no row for a hit: no `discussion`, as for a document the read did not find
    other = _hit(0, 100, uri="zoom://m/2")
    other._discussion_kind = None
    asyncio.run(discussion_hits.attach_discussion("acme", [other], include_turns=False, rows={}))
    assert other.discussion is None and stored["row_reads"] == []


def test_a_withheld_copy_is_not_read(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.knowledge.app import hit_documents

    asked: list[Any] = []

    class _Held:
        def hides(self, ns: str, uri: str) -> bool:
            return uri == "src://held/1"

    async def withheld(org: str, keys: Any) -> _Held:
        return _Held()

    async def page_documents(org: str, keys: Any) -> list[Any]:
        asked.append(list(keys))
        return []

    async def turn_maps_many(org: str, keys: Any, **_: Any) -> Any:
        return {}

    monkeypatch.setattr(hit_documents, "_withheld", withheld)
    monkeypatch.setattr(hit_documents.documents, "page_documents", page_documents)
    monkeypatch.setattr(discussion_hits.discussion_turns, "turn_maps_many", turn_maps_many)
    hit = _hit(0, 50, uri="src://held/1")
    hit._discussion_kind = None
    _attach([hit])
    assert asked == [[]] and hit.discussion is None


def test_a_zoom_hit_with_no_link_takes_the_recording_link(stored: dict[str, Any]) -> None:
    rec = "https://zoom.us/rec/share/xyz"
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers("Ben"), recording_link=rec)
    hit = _hit(0, 50)
    _attach([hit])
    assert hit.discussion is not None and hit.discussion.recording_link == rec
    assert hit.source_link == rec
    # A hit whose document has its own link keeps it.
    own = _hit(0, 50, source_link="https://example.com/doc")
    _attach([own])
    assert own.source_link == "https://example.com/doc"


def test_low_confidence_spans_are_served_in_the_hit_content(stored: dict[str, Any]) -> None:
    turns = _speakers("Ben", "Ana")
    stored["maps"][("team", "zoom://m/1", 2)] = _map(
        turns, low_confidence=((120, 130, 0.3, 61_000), (400, 410, 0.2, 9_000))
    )
    hit = _hit(100, 50)
    _attach([hit])
    d = hit.discussion
    assert d is not None
    assert [(s.char_start, s.char_end, s.offset_ms) for s in d.low_confidence_spans] == [
        (20, 30, 61_000)
    ]


def test_a_cited_chunk_with_no_section_path_records_no_place(stored: dict[str, Any]) -> None:
    # `document_chunks` and `source_corpus` both build through `corpus_chunk`.
    plain = document_reads.corpus_chunk("zoom://m/1", 0, "Ben: hi", "{}", "")
    assert (plain.char_start, plain.char_end) == (-1, -1)
    meta = json.dumps({"section_path": ["00:00"], "char_start": 40, "revision": 2})
    placed = document_reads.corpus_chunk("zoom://m/1", 1, "Ben: hi", meta, "")
    assert (placed.char_start, placed.char_end) == (40, 47)
    stored["rows"][("team", "zoom://m/1")] = _row("team", "zoom://m/1", ZOOM)
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers("Ben"))
    cited = _CitedChunk(source_uri="zoom://m/1", chunk_idx=0, revision=2)
    cited._cited = _span(plain.char_start, plain.char_end, kind=None, title="")
    _attach([cited])
    d = cited.discussion
    assert d is not None and d.title == "Planning" and d.turns == [] and d.time_precision == "turn"


def test_a_cited_chunk_counts_its_turns_in_the_document_text(stored: dict[str, Any]) -> None:
    stored["rows"][("team", "zoom://m/1")] = _row("team", "zoom://m/1", ZOOM)
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers("Ben", "Ana", "Cy"))
    cited = _CitedChunk(source_uri="zoom://m/1", chunk_idx=1, revision=2)
    cited._cited = _span(150, 250, kind=None, title="")
    _attach([cited])
    d = cited.discussion
    assert d is not None
    assert [(t.turn_id, t.char_start, t.char_end) for t in d.turns] == [
        (2, 100, 200),
        (3, 200, 300),
    ]


def test_a_synthesized_answer_places_each_cited_chunk_where_it_is_stored() -> None:
    """Fails when a cited chunk's place names the address read instead of the row that
    stores it (a mirrored copy's mirror), or its own range instead of the chunk's."""
    from server.knowledge.app import synthesize
    from server.memory.domain.corpus_synthesis import CorpusChunk

    by_key = {
        ("zoom://m/1", 0): CorpusChunk(
            "zoom://m/1", 0, "Ben: hi", revision=2, char_start=40, char_end=47
        ),
        ("copy://m/2", 3): CorpusChunk(
            "copy://m/2", 3, "Ana: ok", revision=5, stored_at=("mirror", "zoom://m/2")
        ),
    }
    own, copy = synthesize._located("team", by_key, list(by_key), {})
    assert own._cited is not None and copy._cited is not None
    assert (own._cited.namespace, own._cited.source_uri, own._cited.revision) == (
        "team",
        "zoom://m/1",
        2,
    )
    assert (own._cited.doc_start, own._cited.doc_end, own._cited.base, own._cited.limit) == (
        40,
        47,
        0,
        None,
    )
    assert (copy._cited.namespace, copy._cited.source_uri, copy._cited.doc_start) == (
        "mirror",
        "zoom://m/2",
        -1,
    )
    # the document's kind is read from its row: synthesize reads no document fields
    assert own._cited.kind is None and copy._cited.kind is None


def test_a_found_quote_names_the_turn_it_stands_in(stored: dict[str, Any]) -> None:
    stored["maps"][("team", "zoom://m/1", 2)] = _map(_speakers("Ben", "Ana", "Cy"))
    answer = CitationAnswer(verdict="found")
    answer._cited = _span(120, 140)
    unplaced = CitationAnswer(verdict="found")
    unplaced._cited = _span(-1, -1)
    _attach([answer, unplaced])
    assert answer.discussion is not None
    assert [t.turn_id for t in answer.discussion.turns] == [2]
    assert unplaced.discussion is not None and unplaced.discussion.turns == []
    # Ranges stay in the document's text, and no document row is read: the check holds it.
    assert answer.discussion.turns[0].char_start == 100 and stored["row_reads"] == []


# ------------------------------------------------------------------ labels


def _labels(turns: list[Turn], lo: int, hi: int, **over: Any) -> tuple[DiscussionHit, str]:
    tm = _map(turns, **over.pop("map", {}))
    d = discussion_hits.hit_discussion(tm, _span(lo, hi, **over), all_turns=False)
    return d, discussion_hits.evidence_labels(d, source_link=over.get("source_link"))


def test_two_speakers_print_in_the_order_they_first_speak() -> None:
    d, labels = _labels(_speakers("Ben", "Ana", "Ben"), 0, 300)
    assert d.speakers == ["Ben", "Ana"] and [t.turn_id for t in d.turns] == [1, 3]
    # `at=` and `offset=` are Ben's first turn's.
    assert labels == " speaker=Ben,Ana at=14:01Z offset=1:00"


def test_a_middle_speaker_is_named_though_turns_lists_the_ends() -> None:
    d, labels = _labels(_speakers("Ben", "Ben", "Cy", "Ana", "Ana"), 0, 500)
    assert [t.turn_id for t in d.turns] == [1, 5]
    assert labels.startswith(" speaker=Ben,Cy,Ana ")


def test_five_speakers_list_five_and_print_three() -> None:
    d, labels = _labels(_speakers("Ben", "Ana", "Cy", "Dee", "Eve"), 0, 500)
    assert d.speakers == ["Ben", "Ana", "Cy", "Dee", "Eve"]
    assert " speaker=Ben,Ana,Cy " in labels


def test_one_name_in_two_spellings_is_one_speaker() -> None:
    d, labels = _labels(_speakers("Ben", "ben", "Ana"), 0, 300)
    assert d.speakers == ["Ben", "Ana"]


def test_names_are_escaped_so_a_comma_only_separates() -> None:
    assert _labels(_speakers("Ana R."), 0, 100)[1].startswith(" speaker=Ana%20R. ")
    assert _labels(_speakers("a=b"), 0, 100)[1].startswith(" speaker=a%3Db ")
    assert _labels(_speakers("Ruiz, Ana", "Ben"), 0, 200)[1].startswith(
        " speaker=Ruiz%2C%20Ana,Ben "
    )


def test_a_turn_with_no_time_prints_no_at() -> None:
    turns = [_turn(1, start=0, end=100, said_at=None)]
    assert " at=" not in _labels(turns, 0, 100)[1]


def test_a_chat_prints_no_offset_and_links_its_first_message() -> None:
    link = "https://acme.slack.com/archives/C0123/p1701596460000100"
    turns = [
        _turn(1, "Ana", start=0, end=100, offset_start_ms=None, offset_end_ms=None, permalink=link),
        _turn(2, "Ben", start=100, end=200, offset_start_ms=None, permalink=link + "1"),
    ]
    d, labels = _labels(turns, 0, 200, kind="chat", map={"kind": "chat", "recording_files": 0})
    assert labels == f" speaker=Ana,Ben at=14:01Z link={link}"
    assert discussion_hits.said_day(d) == (WHEN + timedelta(minutes=1)).isoformat()


def test_a_meet_export_links_its_drive_file() -> None:
    drive = "https://docs.google.com/document/d/abc/edit"
    turns = [_turn(1, start=0, end=100, offset_end_ms=None, said_at=None, recording_file=0)]
    d, labels = _labels(
        turns, 0, 100, source_link=drive, map={"time_precision": "marker", "recording_files": 0}
    )
    assert labels == f" speaker=Ben offset=1:00 link={drive}"
    assert d.offset_text == "1:00 into the meeting"


def test_a_turn_in_a_later_recording_file_names_the_file() -> None:
    turns = [_turn(1, start=0, end=100, offset_start_ms=5000, recording_file=2)]
    d, labels = _labels(turns, 0, 100, map={"recording_files": 2})
    assert " offset=2/0:05" in labels
    assert d.offset_text == "0:05 into recording 2 of 2"
    single = [_turn(1, start=0, end=100, offset_start_ms=754_000)]
    assert " offset=12:34" in _labels(single, 0, 100)[1]


def test_a_recording_link_prints_and_wins_over_the_source_link() -> None:
    rec = "https://zoom.us/rec/share/xyz"
    _, labels = _labels(
        _speakers("Ben"), 0, 100, source_link="https://example.com/x", map={"recording_link": rec}
    )
    assert labels.endswith(f" link={rec}")


def test_a_link_the_line_prints_elsewhere_is_not_labelled_again() -> None:
    """Fails when a line that already prints the recording link prints it again as
    `link=`, or when a recording link that extends the printed link loses its label or
    keeps only its tail."""
    rec = "https://zoom.us/rec/share/xyz"

    def labels(recording_link: str) -> str:
        d = discussion_hits.hit_discussion(
            _map(_speakers("Ben"), recording_link=recording_link), _span(0, 100), all_turns=False
        )
        return discussion_hits.evidence_labels(d, printed_link=rec)

    assert labels(rec) == " speaker=Ben at=14:01Z offset=1:00"
    assert labels(rec + "/play") == f" speaker=Ben at=14:01Z offset=1:00 link={rec}/play"


def test_said_day_falls_back_to_the_item_time() -> None:
    d = discussion_hits.hit_discussion(None, _span(0, 10, item_time=WHEN), all_turns=False)
    assert discussion_hits.said_day(d) == WHEN.isoformat()
    bare = discussion_hits.hit_discussion(None, replace(_span(0, 10)), all_turns=False)
    assert discussion_hits.said_day(bare) == "" and discussion_hits.evidence_labels(bare) == ""
