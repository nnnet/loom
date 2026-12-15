"""The fields every decision row carries on every read (`server.memory.app.decision_trust`):
its origin, its outcome quote with the turn it was said in, and whether its source is gone.
One read round per page; a document in a namespace the caller may not read serves the
decision's own copy of the words and no link."""

from __future__ import annotations

import re
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, get_args

import pytest

from server.knowledge.app import discussion_reads
from server.knowledge.app.discussion_reads import ItemFacts
from server.knowledge.app.document_state import HeadFacts
from server.memory.api import models_trust
from server.memory.api.models_crud import _MemoryListEntry
from server.memory.api.models_graph import _MemoryRelatedHit
from server.memory.api.models_temporal import _MemoryTimelineEntry
from server.memory.app import decision_trust
from server.memory.app.decision_trust import (
    TrustFields,
    apply_head_trust,
    apply_page_trust,
    apply_trust,
    trust_fields,
    unread_row_origins,
)
from server.memory.domain import lineage
from server.memory.domain.lineage import EXTRACTOR_AGENT, LineageEdge, Quote
from server.memory.store import decision_reviews
from server.observability import degradations

ORG, NS, OTHER = "acme", "team", "board"
SAID = datetime(2026, 11, 3, 14, 12, tzinfo=UTC)
SECTION = "Weekly/10:00–15:00: Let us"
QUOTE = Quote(
    text="We ship the beta on Friday.",
    turn_id=4,
    speaker="Ben",
    offset_start_ms=754_000,
    offset_end_ms=760_000,
    said_at=SAID,
    permalink="",
    recording_file=1,
)
LATER = Quote(
    text="We ship the beta on Friday.",
    turn_id=9,
    speaker="Ben",
    offset_start_ms=5_000,
    offset_end_ms=9_000,
    said_at=datetime(2026, 11, 3, 14, 20, 5, tzinfo=UTC),
    permalink="",
    recording_file=2,
)
UNLOCATED = Quote(
    text="We ship the beta on Friday.",
    turn_id=None,
    speaker="",
    offset_start_ms=None,
    offset_end_ms=None,
    said_at=None,
    permalink="",
)


def _row(
    key: str = "beta-date",
    *,
    agent: str = EXTRACTOR_AGENT,
    memory_type: str = "decision",
    ns: str = NS,
    cite: str | None = "knowledge:team/zoom://m#Weekly",
) -> dict[str, Any]:
    return {
        "memory_id": f"id-{key}",
        "namespace": ns,
        "agent": agent,
        "user_id": "-",
        "session_id": "-",
        "memory_key": key,
        "memory_type": memory_type,
        "source_resource_id": cite,
    }


# The head columns a decision's confirmation is folded from, as a head read answers them.
_HEAD_COLUMNS: dict[str, Any] = {
    "content_sha256": "c" * 64,
    "actor": "agent:writer",
    "status": "active",
    "pinned": False,
    "verified_by": "",
    "verified_sha256": "",
    "verified_at": None,
}


def _edge(
    row: dict[str, Any],
    *,
    origin: str = "meeting",
    state: str = "live",
    cause: str = "",
    quotes: tuple[Quote, ...] = (QUOTE,),
    doc_ns: str = NS,
    uri: str = "zoom://m",
    memory_id: str | None = None,
) -> LineageEdge:
    return LineageEdge(
        org=ORG,
        key=_key(row),
        doc_namespace=doc_ns,
        source_uri=uri,
        memory_id=memory_id or row["memory_id"],
        section=SECTION,
        doc_revision=2,
        origin=origin,
        item_type="meeting_transcript" if origin == "meeting" else "slack_thread",
        item_time=None,
        quotes=quotes,
        outcome_quote_sha256="",
        check_flags=(),
        state=state,
        cause=cause,
        kept_by="pinned" if state == "kept" else "",
        pass_id="p",
    )


def _key(row: dict[str, Any]) -> tuple[str, str, str, str, str]:
    return (row["namespace"], row["agent"], row["user_id"], row["session_id"], row["memory_key"])


def _facts(uri: str = "zoom://m", *, files: int = 1) -> ItemFacts:
    return ItemFacts(
        source_uri=uri,
        revision=2,
        title="Weekly planning",
        topic="Weekly",
        item_time=None,
        source_name="zoom",
        source_link="https://drive.google.com/file/d/x",
        recording_link="https://zoom.us/rec/share/x",
        participant_emails=frozenset(),
        recording_files=files,
    )


def _head(metadata: dict[str, Any], *, deleted: bool = False) -> HeadFacts:
    return HeadFacts(
        version=1,
        deleted=deleted,
        superseded_at=None,
        user_id="-",
        doc_id="d",
        revision=2,
        metadata=metadata,
        tags=(),
    )


@pytest.fixture
def reads(monkeypatch):
    """The page's reads, scripted: edges by key, item facts by address, the viewer check
    and the document heads the fallback reads, each call counted."""
    state = SimpleNamespace(
        edges={},
        facts={},
        facts_error=None,
        edge_error=None,
        readable=True,
        edge_calls=0,
        facts_calls=[],
        scope_calls=[],
        heads={},
        head_calls=0,
        records={},
        record_calls=[],
        head_rows={},
    )

    async def edges_of_decisions(org, keys):
        state.edge_calls += 1
        if state.edge_error:
            raise state.edge_error
        return {k: state.edges[k] for k in keys if k in state.edges}

    async def item_facts(org, ns, uris):
        state.facts_calls.append((ns, sorted(uris)))
        if state.facts_error:
            raise state.facts_error
        return {u: f for (n, u), f in state.facts.items() if n == ns and u in uris}

    async def row_reach(org, ns, role):
        state.scope_calls.append(ns)
        return state.readable

    async def head_facts(org, ns, keys):
        state.head_calls += 1
        return {k: v for k, v in state.heads.items() if k in set(keys)}

    monkeypatch.setattr(decision_trust.decision_sources, "edges_of_decisions", edges_of_decisions)
    monkeypatch.setattr(decision_trust.discussion_reads, "item_facts", item_facts)
    monkeypatch.setattr(decision_trust, "row_reach", row_reach)

    async def records_of(org, pairs, **kw):
        state.record_calls.append(sorted(pairs))
        return decision_reviews.RecordsRead(
            {m: list(state.records[m]) for _ns, m in pairs if m in state.records}, frozenset()
        )

    async def guidance_heads(keys):
        return {k: state.head_rows[k] for k in keys if k in state.head_rows}

    monkeypatch.setattr(discussion_reads.document_state, "head_facts", head_facts)
    monkeypatch.setattr(decision_trust.decision_reviews, "records_of", records_of)
    monkeypatch.setattr(decision_trust, "guidance_heads", guidance_heads)
    return state


def _with_edge(reads: Any, row: dict[str, Any], *edges: LineageEdge) -> None:
    reads.edges[_key(row)] = list(edges)


async def _one(row: dict[str, Any], **kw: Any) -> TrustFields:
    return (await trust_fields(ORG, [row], **kw))[row["memory_id"]]


@pytest.mark.asyncio
async def test_a_meeting_edge_serves_its_outcome_quote(reads):
    row = _row()
    _with_edge(reads, row, _edge(row))
    reads.facts[(NS, "zoom://m")] = _facts()
    t = await _one(row, with_links=True)
    assert t.origin == "meeting"
    assert t.check_flags == []
    assert t.quote is not None
    assert (t.quote.text, t.quote.speaker, t.quote.turn_id) == (QUOTE.text, "Ben", 4)
    assert t.quote.offset_text == "12:34 into the recording"
    assert t.quote.time_precision == "turn"
    assert (t.quote.link, t.quote.link_kind) == ("https://zoom.us/rec/share/x", "recording")
    assert t.quote.recording_files == 1
    assert t.source_gone is False


@pytest.mark.asyncio
async def test_a_recording_whose_link_is_not_kept_links_its_transcript(reads):
    row = _row()
    _with_edge(reads, row, _edge(row))
    reads.facts[(NS, "zoom://m")] = replace(_facts(), recording_link="")
    t = await _one(row, with_links=True)
    assert t.quote is not None
    assert (t.quote.link, t.quote.link_kind) == ("https://drive.google.com/file/d/x", "transcript")


@pytest.mark.asyncio
async def test_a_later_recording_file_is_named_with_the_count(reads):
    row = _row()
    _with_edge(reads, row, _edge(row, quotes=(LATER,)))
    reads.facts[(NS, "zoom://m")] = _facts(files=2)
    t = await _one(row, with_links=True)
    assert t.quote is not None
    assert (t.quote.recording_file, t.quote.recording_files) == (2, 2)
    assert t.quote.offset_text == "0:05 into recording 2 of 2"


@pytest.mark.asyncio
@pytest.mark.parametrize("without", ["no_links", "failed_read", "no_live_head", "foreign"])
async def test_without_item_facts_a_later_file_still_names_its_number(reads, without):
    doc_ns = OTHER if without == "foreign" else NS
    row = _row(cite=f"knowledge:{doc_ns}/zoom://m#Weekly")
    _with_edge(reads, row, _edge(row, quotes=(LATER,), doc_ns=doc_ns))
    if without != "no_live_head":
        reads.facts[(doc_ns, "zoom://m")] = _facts(files=2)
    if without == "failed_read":
        reads.facts_error = RuntimeError("down")
    if without == "foreign":
        reads.readable = False
    with degradations.scoped() as noted:
        t = await _one(row, with_links=without != "no_links")
    assert t.quote is not None
    assert (t.quote.recording_file, t.quote.recording_files) == (2, 0)
    assert t.quote.offset_text == "0:05 into recording 2"
    if without == "failed_read":
        assert any("decision_trust: item_facts_unread" in n for n in noted)


@pytest.mark.asyncio
@pytest.mark.parametrize(("files", "window"), [(2, ""), (1, "10:00–15:00"), (None, "")])
async def test_an_unlocated_quote_names_its_section_in_one_file_only(reads, files, window):
    row = _row()
    _with_edge(reads, row, _edge(row, quotes=(UNLOCATED,)))
    if files is not None:
        reads.facts[(NS, "zoom://m")] = _facts(files=files)
    t = await _one(row, with_links=True)
    assert t.quote is not None
    assert t.quote.time_precision == "section"
    assert t.quote.section_window == window
    assert t.quote.offset_text == ""


@pytest.mark.asyncio
async def test_a_meeting_link_needs_the_item_facts(reads):
    row = _row()
    _with_edge(reads, row, _edge(row))
    reads.facts[(NS, "zoom://m")] = _facts()
    assert (await _one(row)).quote.link == ""  # type: ignore[union-attr]
    assert (await _one(row, with_links=True)).quote.link == "https://zoom.us/rec/share/x"  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_a_chat_quote_links_its_message_with_no_facts_read(reads):
    row = _row(cite="knowledge:team/slack://t#Thread")
    chat = Quote(
        text="Ship it Friday.",
        turn_id=2,
        speaker="Ana",
        offset_start_ms=None,
        offset_end_ms=None,
        said_at=SAID,
        permalink="https://acme.slack.com/archives/C1/p2",
    )
    _with_edge(reads, row, _edge(row, origin="chat", quotes=(chat,), uri="slack://t"))
    t = await _one(row)
    assert t.origin == "chat"
    assert t.quote is not None
    assert t.quote.link == t.quote.permalink == "https://acme.slack.com/archives/C1/p2"
    assert t.quote.link_kind == "chat"
    assert (t.quote.offset_text, t.quote.time_precision) == ("", "turn")
    assert reads.facts_calls == []


@pytest.mark.asyncio
async def test_an_edgeless_row_reads_its_origin_from_the_cited_head(reads):
    row = _row(cite="knowledge:team/zoom://m#Weekly")
    reads.heads["zoom://m"] = _head({"ingested_format": "transcript"}, deleted=True)
    t = await _one(row)
    assert (t.origin, t.quote, t.source_gone) == ("meeting", None, False)


@pytest.mark.asyncio
async def test_a_citation_with_a_hash_picks_the_head_that_answers(reads):
    row = _row(cite="knowledge:team/doc#v2#Intro")
    reads.heads["doc#v2"] = _head({"source_kind": "slack"})
    assert (await _one(row)).origin == "chat"
    reads.heads = {"doc": _head({"ingested_format": "markdown"})}
    assert (await _one(row)).origin == "document"


@pytest.mark.asyncio
async def test_a_recorded_decision_reads_nothing_and_other_rows_are_absent(reads):
    recorded = _row("by-agent", agent="claude-code")
    fact = _row("a-fact", memory_type="fact")
    got = await trust_fields(ORG, [recorded, fact])
    assert got == {recorded["memory_id"]: TrustFields(origin="recorded")}
    assert reads.edge_calls == 0  # no extractor row: no read round
    assert reads.head_calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("state", "cause", "gone"),
    [("kept", "deleted", True), ("live", "", False), ("refused", "", False)],
)
async def test_source_gone_is_a_kept_edge_with_a_removal_cause(reads, state, cause, gone):
    row = _row()
    _with_edge(reads, row, _edge(row, state=state, cause=cause))
    assert (await _one(row)).source_gone is gone


@pytest.mark.asyncio
async def test_no_edge_is_no_source_gone(reads):
    row = _row(cite="knowledge:team/zoom://m#Weekly")
    reads.heads["zoom://m"] = _head({"ingested_format": "transcript"})
    assert (await _one(row)).source_gone is False


@pytest.mark.asyncio
async def test_the_live_edge_speaks_before_a_kept_one(reads):
    row = _row()
    kept = _edge(row, state="kept", cause="deleted", origin="chat", uri="slack://t")
    _with_edge(reads, row, kept, _edge(row))
    t = await _one(row)
    assert (t.origin, t.source_gone) == ("meeting", False)


@pytest.mark.asyncio
async def test_another_rows_edge_does_not_speak_for_this_one(reads):
    row = _row(cite="knowledge:team/doc.md#Intro")
    _with_edge(reads, row, _edge(row, memory_id="id-older-copy"))
    reads.heads["doc.md"] = _head({"ingested_format": "markdown"})
    t = await _one(row)
    assert (t.origin, t.quote) == ("document", None)


@pytest.mark.asyncio
async def test_a_failed_edge_read_falls_back_and_says_so(reads):
    row = _row(cite="knowledge:team/zoom://m#Weekly")
    reads.edge_error = RuntimeError("down")
    reads.heads["zoom://m"] = _head({"ingested_format": "transcript"})
    with degradations.scoped() as noted:
        t = await _one(row)
    assert t.origin == "meeting"
    assert any("decision_trust: edges_unread" in n for n in noted)


@pytest.mark.asyncio
async def test_under_a_timeout_an_edgeless_row_is_left_out(reads):
    row = _row(cite="knowledge:team/zoom://m#Weekly")
    reads.heads["zoom://m"] = _head({"ingested_format": "transcript"})
    assert await trust_fields(ORG, [row], timeout_s=1.0) == {}
    assert reads.head_calls == 0


@pytest.mark.asyncio
async def test_a_row_whose_citation_was_not_read_is_left_out(reads):
    row = _row()
    del row["source_resource_id"]
    assert await trust_fields(ORG, [row]) == {}


@pytest.mark.asyncio
async def test_one_statement_for_a_page_with_every_row_on_an_edge(reads):
    rows = [_row("a"), _row("b")]
    for r in rows:
        _with_edge(reads, r, _edge(r))
    got = await trust_fields(ORG, rows)
    assert set(got) == {"id-a", "id-b"}
    assert (reads.edge_calls, reads.facts_calls, reads.head_calls) == (1, [], 0)
    assert reads.scope_calls == []  # the cited namespace is the page's own


@pytest.mark.asyncio
async def test_a_read_that_wants_no_trust_field_reads_nothing(reads):
    row = _row()
    assert await trust_fields(ORG, [row], want=frozenset({"value"})) == {}
    assert reads.edge_calls == 0


def _list_entry(key: str) -> _MemoryListEntry:
    return _MemoryListEntry(
        memory_key=key, memory_type="decision", confidence=1.0, version=1, created_at=SAID
    )


def test_apply_trust_sets_only_the_fields_a_model_declares():
    entry = _list_entry("beta-date")
    t = TrustFields(origin="meeting", quote=None, source_gone=True)
    apply_trust(entry, t)
    assert entry.origin == "meeting"
    assert entry.check_flags == []
    dumped = entry.model_dump(mode="json")
    assert "quote" not in dumped and "source_gone" not in dumped


def test_a_row_that_is_no_decision_leaves_the_fields_out():
    entry = _list_entry("a-fact")
    apply_trust(entry, None)
    dumped = entry.model_dump(mode="json")
    assert "origin" not in dumped and "check_flags" not in dumped


@pytest.mark.asyncio
async def test_related_and_timeline_decisions_carry_their_origin(reads, monkeypatch):
    mined, recorded = _row("beta-date"), _row("by-agent", agent="claude-code")
    _with_edge(reads, mined, _edge(mined))

    asked: list[Any] = []

    async def guidance_heads(keys):
        asked.extend(keys)
        return {
            (ORG, *_key(r)): {
                "memory_id": r["memory_id"],
                "source_resource_id": r["source_resource_id"],
                **_HEAD_COLUMNS,
            }
            for r in (mined, recorded)
        }

    monkeypatch.setattr(decision_trust, "guidance_heads", guidance_heads)
    related = [
        _MemoryRelatedHit(
            memory_key=r["memory_key"],
            memory_type="decision",
            content_excerpt="x",
            overlap_count=1,
            shared_entities=["beta"],
        )
        for r in (mined, recorded)
    ]
    no_ids = [
        {k: v for k, v in r.items() if k not in ("memory_id", "source_resource_id")}
        for r in (mined, recorded)
    ]
    await apply_head_trust(ORG, list(zip(related, no_ids, strict=True)))
    assert [h.origin for h in related] == ["meeting", "recorded"]
    # A recorded decision's head is read too, for its confirmation: one read of both.
    assert asked == [(ORG, *_key(mined)), (ORG, *_key(recorded))]
    assert [h.confirmation.state for h in related] == ["unconfirmed", "unconfirmed"]
    timeline = [
        _MemoryTimelineEntry(
            memory_key=r["memory_key"],
            memory_type="decision",
            content_excerpt="x",
            created_at=SAID,
            namespace=NS,
        )
        for r in (mined, recorded)
    ]
    await apply_head_trust(ORG, list(zip(timeline, no_ids, strict=True)))
    assert [e.origin for e in timeline] == ["meeting", "recorded"]
    fact = _MemoryTimelineEntry(
        memory_key="f", memory_type="semantic", content_excerpt="x", created_at=SAID
    )
    await apply_head_trust(ORG, [(fact, {**no_ids[0], "memory_type": "semantic"})])
    assert "origin" not in fact.model_dump(mode="json")


# A decision in one namespace citing a meeting document in another: its facts and links
# are served only to a caller who may read that namespace.


def _foreign(reads: Any) -> dict[str, Any]:
    row = _row(cite=f"knowledge:{OTHER}/zoom://m#Weekly")
    _with_edge(reads, row, _edge(row, doc_ns=OTHER))
    reads.facts[(OTHER, "zoom://m")] = _facts()
    return row


@pytest.mark.asyncio
async def test_an_unreadable_document_namespace_serves_the_words_and_no_link(reads):
    row = _foreign(reads)
    reads.readable = False
    t = await _one(row, with_links=True)
    assert t.quote is not None
    assert (t.quote.text, t.quote.speaker, t.quote.said_at) == (QUOTE.text, "Ben", SAID)
    assert (t.quote.link, t.quote.permalink, t.quote.recording_files) == ("", "", 0)
    assert t.quote.link_kind == ""
    assert reads.scope_calls == [OTHER]
    assert reads.facts_calls == []  # no fact of a namespace the caller may not read


@pytest.mark.asyncio
async def test_a_readable_document_namespace_serves_its_link(reads):
    row = _foreign(reads)
    t = await _one(row, with_links=True)
    assert t.quote is not None
    assert t.quote.link == "https://zoom.us/rec/share/x"
    assert reads.scope_calls == [OTHER]


@pytest.mark.asyncio
async def test_an_unverifiable_check_reads_as_a_refusal_named_in_degraded(reads):
    row = _foreign(reads)
    reads.readable = None
    with degradations.scoped() as noted:
        t = await _one(row, with_links=True)
    assert t.quote is not None
    assert t.quote.link == ""
    assert reads.facts_calls == []
    assert any("identity: decision_source_unverified" in n for n in noted)


@pytest.mark.asyncio
async def test_a_chat_permalink_of_an_unreadable_namespace_is_withheld(reads):
    row = _row(cite=f"knowledge:{OTHER}/slack://t#Thread")
    chat = Quote(
        text="Ship it Friday.",
        turn_id=2,
        speaker="Ana",
        offset_start_ms=None,
        offset_end_ms=None,
        said_at=SAID,
        permalink="https://acme.slack.com/archives/C1/p2",
    )
    _with_edge(reads, row, _edge(row, origin="chat", quotes=(chat,), doc_ns=OTHER, uri="slack://t"))
    reads.readable = False
    t = await _one(row)
    assert t.quote is not None
    assert (t.quote.text, t.quote.link, t.quote.permalink) == ("Ship it Friday.", "", "")


@pytest.mark.asyncio
async def test_a_page_that_serves_no_quote_reads_no_cited_document(reads):
    """A list entry declares `origin` and `check_flags` alone: no viewer check, no item
    fact, and so no unverifiable grant named in `degraded`."""
    row = _foreign(reads)
    reads.readable = None
    entry = _list_entry(row["memory_key"])
    with degradations.scoped() as noted:
        await apply_page_trust(ORG, [(entry, row)])
    assert entry.origin == "meeting"
    assert (reads.scope_calls, reads.facts_calls) == ([], [])
    assert not any("decision_source_unverified" in n for n in noted)


@pytest.mark.asyncio
async def test_a_record_whose_row_is_gone_reads_its_origin_from_its_edges(reads):
    """A decision record whose writer's row is gone: the extractor's key reads the origin
    its edges name (a refused one too), else `document`; never `recorded`. Another
    writer's key is absent."""
    gone, bare, recorded = _row("gone"), _row("bare"), _row("by-agent", agent="claude-code")
    _with_edge(reads, gone, _edge(gone, state="refused", memory_id="id-old"))
    got = await unread_row_origins(ORG, [_key(gone), _key(bare), _key(recorded)])
    assert got == {
        _key(gone): TrustFields(origin="meeting"),
        _key(bare): TrustFields(origin="document"),
    }
    assert reads.edge_calls == 1


@pytest.mark.asyncio
async def test_a_record_whose_edges_are_unread_reads_document_and_says_so(reads):
    gone = _row("gone")
    reads.edge_error = RuntimeError("down")
    with degradations.scoped() as noted:
        got = await unread_row_origins(ORG, [_key(gone)])
    assert got == {_key(gone): TrustFields(origin="document")}
    assert any("decision_trust: edges_unread" in n for n in noted)


@pytest.mark.asyncio
async def test_no_recorded_key_reads_edges(reads):
    assert await unread_row_origins(ORG, [_key(_row("by-agent", agent="claude-code"))]) == {}
    assert reads.edge_calls == 0


def test_every_origin_an_edge_can_hold_is_served():
    """An origin lineage can write must be one the served enum and the dashboard's words
    hold: an origin added to lineage alone would fail every read that serves its row."""
    words = (Path(__file__).resolve().parents[2] / "frontend/src/lib/decisionWords.ts").read_text()
    start = words.index("export const ORIGIN_WORDS")
    block = words[start : words.index("\n}", start)]
    keys = set(re.findall(r"^  ([a-z]+): \{", block, re.MULTILINE))
    assert set(get_args(models_trust.Origin)) == set(lineage.ORIGINS)
    assert keys == set(lineage.ORIGINS)
