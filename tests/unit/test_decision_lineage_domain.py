"""The lineage domain of mined decisions (`server.memory.domain.lineage`): where a
document's words were said, citations, the frozen rule, incarnations and the stored
JSON of quotes and check flags."""

from __future__ import annotations

import inspect
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.knowledge.domain.discussion import discussion_kind
from server.memory.app.decision_lineage import frozen_by
from server.memory.domain import lineage
from server.memory.domain.decision_schema import OUTCOME_KNOWN_TAG


@pytest.mark.parametrize(
    ("md", "origin", "item_type"),
    [
        ({"ingested_format": "transcript"}, "meeting", "meeting_transcript"),
        (
            {
                "ingested_format": "slack",
                "source_kind": "slack",
                "source_item_type": "slack_thread",
            },
            "chat",
            "slack_thread",
        ),
        (
            {
                "ingested_format": "slack",
                "source_kind": "slack",
                "source_item_type": "slack_channel_day",
            },
            "chat",
            "slack_channel_day",
        ),
        ({"ingested_format": "markdown"}, "document", "other_document"),
        # `item_type` is no field of a document's metadata the lineage reads
        ({"item_type": "slack_thread"}, "document", "other_document"),
        (
            {"source_item_type": "bogus", "ingested_format": "transcript"},
            "meeting",
            "meeting_transcript",
        ),
    ],
)
def test_origin_and_item_type(md: dict[str, Any], origin: str, item_type: str) -> None:
    assert (lineage.origin_of(md), lineage.item_type_of(md)) == (origin, item_type)


@pytest.mark.parametrize(
    "md",
    [
        {"ingested_format": "transcript"},
        {"source_kind": "slack", "source_item_type": "slack_thread"},
        {"source_kind": "gdrive", "ingested_format": "markdown"},
        {"source_kind": "upload"},
        {},
    ],
)
def test_the_origin_is_the_discussion_kind_else_document(md: dict[str, Any]) -> None:
    assert lineage.origin_of(md) == (discussion_kind(md) or "document")


def test_the_origin_delegates_to_the_one_discussion_test() -> None:
    assert "discussion_kind" in inspect.getsource(lineage.origin_of)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1969-12-31T23:59:59Z", None),
        ("1970-01-01T00:00:00Z", datetime(1970, 1, 1, tzinfo=UTC)),
        ("2099-12-31T23:59:59Z", datetime(2099, 12, 31, 23, 59, 59, tzinfo=UTC)),
        ("2100-01-01T00:00:00Z", None),
        ("not a time", None),
        (12, None),
    ],
)
def test_item_time_bounds(raw: Any, expected: datetime | None) -> None:
    assert lineage.item_time_of({"source_modified_at": raw}) == expected
    assert lineage.item_time_of({}) is None


def test_a_quote_hash_ignores_case_and_spacing() -> None:
    assert lineage.quote_sha256("  Ship  IT now") == lineage.quote_sha256("ship it now")
    assert lineage.quote_sha256("ship it now") != lineage.quote_sha256("ship it later")


@pytest.mark.parametrize(
    ("resource_id", "expected"),
    [
        ("knowledge:ns/doc.md#Intro", ("ns", ["doc.md"])),
        ("knowledge:ns/doc.md#C# bindings", ("ns", ["doc.md#C", "doc.md"])),
        ("knowledge:ns/doc.md#v2#Intro", ("ns", ["doc.md#v2", "doc.md"])),
        ("knowledge:ns/doc.md", None),
        ("notknowledge:x", None),
        ("knowledge:/doc.md#Intro", None),
    ],
)
def test_citation_parsing(resource_id: str, expected: Any) -> None:
    assert lineage.parse_citation(resource_id) == expected


@pytest.mark.parametrize(
    ("known", "picked"),
    [({"doc.md#v2"}, "doc.md#v2"), (set(), "doc.md"), ({"doc.md"}, "doc.md")],
)
def test_pick_cited(known: set[str], picked: str) -> None:
    assert lineage.pick_cited(["doc.md#v2", "doc.md"], known) == picked


def test_the_cited_section_follows_the_document() -> None:
    rid = "knowledge:ns/doc.md#v2#Intro"
    assert lineage.cited_section(rid, "ns", "doc.md#v2") == "Intro"
    assert lineage.cited_section(rid, "ns", "doc.md") == "v2#Intro"
    assert lineage.cited_section(rid, "other", "doc.md") == ""


def test_the_source_name_is_the_first_source_tag() -> None:
    assert lineage.source_name_of(["decision", "source:drive", "source:other"]) == "drive"
    assert lineage.source_name_of(["decision"]) == ""


def _row(**over: Any) -> SimpleNamespace:
    base: dict[str, Any] = dict(
        memory_id="m2",
        pinned=False,
        verified_by="",
        verified_sha256="",
        content_sha256="sha-now",
        value="Decided.",
        tags=["decision"],
    )
    base.update(over)
    return SimpleNamespace(**base)


@dataclass(frozen=True)
class _E:
    memory_id: str
    kept_by: str = ""


EXTRACTOR = "worker:knowledge-source-sync"


@pytest.mark.parametrize(
    ("row", "edge", "author", "reason"),
    [
        (
            _row(pinned=True, verified_by="human:ana", verified_sha256="sha-now"),
            None,
            EXTRACTOR,
            "pinned",
        ),
        (_row(verified_by="human:ana", verified_sha256="sha-now"), None, EXTRACTOR, "attested"),
        (_row(verified_by="process:x", verified_sha256="sha-now"), None, EXTRACTOR, "attested"),
        (_row(), None, "human:ana", "edited"),
        (_row(), None, EXTRACTOR, ""),
        (_row(), None, "", ""),
        (_row(tags=["decision", OUTCOME_KNOWN_TAG]), None, EXTRACTOR, "outcome"),
        (_row(), _E("m2", "restored"), EXTRACTOR, "restored"),
        # an earlier incarnation's edge says nothing of this row
        (_row(), _E("m1", "restored"), EXTRACTOR, ""),
    ],
)
def test_the_frozen_rule_in_order(row: Any, edge: Any, author: str, reason: str) -> None:
    assert frozen_by(row, edge, content_author=author) == reason


def test_a_stale_attestation_does_not_freeze() -> None:
    row = _row(verified_by="human:ana", verified_sha256="sha-older")
    assert frozen_by(row, None, content_author=EXTRACTOR) == ""


def test_own_and_earlier_edges() -> None:
    edges = [_E("m1"), _E("m2"), _E("m1")]
    assert lineage.own_edges("m2", edges) == [_E("m2")]
    assert lineage.earlier_edges("m2", edges) == [_E("m1"), _E("m1")]
    assert lineage.own_edges(None, edges) == edges
    assert lineage.earlier_edges(None, edges) == []


def _quote(text: str = "ship it", **over: Any) -> lineage.Quote:
    base: dict[str, Any] = dict(
        text=text,
        turn_id=None,
        speaker="",
        offset_start_ms=None,
        offset_end_ms=None,
        said_at=None,
        permalink="",
    )
    base.update(over)
    return lineage.Quote(**base)


def test_quotes_are_capped_cut_and_read_back() -> None:
    quotes = [_quote(f"quote {i}") for i in range(7)] + [_quote("x" * 900)]
    stored = lineage.quotes_from_json(lineage.quotes_to_json(quotes))
    assert [q.text for q in stored] == [f"quote {i}" for i in range(6)]
    (long,) = lineage.quotes_from_json(lineage.quotes_to_json([_quote("x" * 900)]))
    assert long.text == "x" * lineage.QUOTE_CHARS
    assert lineage.quotes_from_json("not json") == ()
    assert lineage.quotes_from_json('{"text": "x"}') == ()
    assert lineage.quotes_from_json("[1, 2]") == ()


def test_a_quotes_character_range_round_trips() -> None:
    located = _quote(char_start=10, char_end=42)
    assert lineage.quotes_from_json(lineage.quotes_to_json([located])) == (located,)
    (bare,) = lineage.quotes_from_json('[{"text": "x"}]')
    assert bare.char_start is None and bare.char_end is None
    (bad,) = lineage.quotes_from_json('[{"text": "x", "char_start": "x"}]')
    assert bad.char_start is None


def test_a_quotes_recording_file_round_trips() -> None:
    second = _quote(recording_file=2, said_at=datetime(2026, 3, 1, tzinfo=UTC))
    text = lineage.quotes_to_json([second])
    assert lineage.quotes_from_json(text) == (second,)
    (stored,) = json.loads(text)
    keys = list(stored)
    assert stored["recording_file"] == 2
    assert keys.index("recording_file") == keys.index("permalink") + 1
    for raw in ('[{"text": "x"}]', *(f'[{{"recording_file": {v}}}]' for v in ('"2"', -1, "true"))):
        (q,) = lineage.quotes_from_json(raw)
        assert q.recording_file == 0


def test_check_flags_round_trip_and_read_defaults() -> None:
    flag = lineage.CheckFlag(
        category="number",
        text="12",
        field="outcome",
        quote_index=0,
        char_start=1,
        char_end=3,
        offset_ms=None,
        said_at=None,
        suggestion="",
    )
    assert lineage.flags_from_json(lineage.flags_to_json([flag] * 12)) == (flag,) * 10
    (bare,) = lineage.flags_from_json('[{"text": "x"}]')
    assert bare.char_start == 0 and bare.quote_index is None
    assert lineage.flags_from_json("{}") == ()


def test_pr_citation_round_trip() -> None:
    cited = lineage.pr_citation("github.com/a/b", 7)
    assert cited == "pr:github.com/a/b#7"
    assert lineage.parse_pr_citation(cited) == lineage.PrCitation("github.com/a/b", 7)
    assert lineage.parse_pr_citation("pr:git.example.org/team/sub/repo#12") == (
        lineage.PrCitation("git.example.org/team/sub/repo", 12)
    )
    for other in (
        "pr:a/b#7",
        "pr:github.com/a/b#0",
        "pr:github.com//b#7",
        "pr:github.com/a/b#",
        "pr:github.com/a/b#-1",
        "pr:github.com/a/b#٣",
        f"pr:github.com/a/b#{2**31}",
        "pr:github.com/a/b#" + "9" * 5000,
        "knowledge:x/y#z",
    ):
        assert lineage.parse_pr_citation(other) is None, other
    # A PR citation is no knowledge citation: the cascade's backfill never meets one.
    assert lineage.parse_citation(cited) is None


def test_pr_metadata_reads_origin_document() -> None:
    md = {"source_kind": "pr", "source_item_type": "pr_description"}
    assert lineage.origin_of(md) == "document"
    assert lineage.item_type_of(md) == "pr_description"


def test_read_back_never_freezes_its_own_rows() -> None:
    assert lineage.PR_DECISIONS_ACTOR in lineage.EXTRACTOR_ACTORS


@dataclass(frozen=True)
class _Edge:
    memory_id: str
    state: str = "live"


def test_a_principals_delete_is_a_tombstone_of_the_live_edges_row_by_no_cascade() -> None:
    edge = _Edge("m1")
    assert lineage.deleted_by_principal(edge, "m1", True, "")
    assert lineage.deleted_by_principal(edge, "m1", True, "memory.delete_version:4")
    assert not lineage.deleted_by_principal(edge, "m1", False, "")  # standing
    assert not lineage.deleted_by_principal(edge, "m2", True, "")  # another row's tombstone
    assert not lineage.deleted_by_principal(edge, "m1", True, "decision_cascade:deleted")
    assert not lineage.deleted_by_principal(edge, "m1", True, "decision_cascade:privacy:erasure")
    for state in ("retired", "kept", "refused"):
        assert not lineage.deleted_by_principal(_Edge("m1", state), "m1", True, ""), state


def test_a_pr_address_is_told_by_its_prefix() -> None:
    assert lineage.is_pr_address(lineage.pr_citation("github.com/a/b", 7))
    assert not lineage.is_pr_address("design/pr.md")
