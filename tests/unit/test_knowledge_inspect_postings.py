"""The postings section of `knowledge.inspect`: the state of a namespace's postings
with its counts, and the finding on a large namespace a search ranks from its chunks' text.

The handler cases stub the store read; the statement runs on clickhouse-local over the
production tables, beside the worker that writes the `terms` row it reads.

A defect these fail on: a block that reports another state than the `terms` row, a count
that includes a retired version or a chunk with no vector or no text, a count that
differs from the one a search compares, a count that reads another org or namespace, a
reset reported as pending after the worker deleted for it, a report of a whole org that
is not ordered by size, a finding on a small namespace or on one a search ranks from its
postings, none on a large one a search ranks from its text, a remedy that sends a
reader to a command of the server host, and a failed read that answers zeros.
"""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core.vectors.index import state as index_state
from server.knowledge.app import bm25 as knowledge_bm25
from server.knowledge.app import inspect as ki
from server.knowledge.domain import chunk_terms as terms
from server.knowledge.store import chunk_terms as store
from server.settings import settings
from tests.unit import clickhouse_local
from tests.unit.clickhouse_local import ddl
from tests.unit.pg_state_fake import FakePg, stamp
from tests.unit.test_chunk_terms_view import _chunk
from tests.unit.test_chunk_terms_worker import (
    _a_process_a_statement,  # noqa: F401 — the fixture
    _db,
    _Kept,
    _step,
)
from tests.unit.test_knowledge_inspect import MODEL, POSTINGS, T1, Stubs, _inp, stubs  # noqa: F401

needs_clickhouse = pytest.mark.skipif(
    not clickhouse_local.CLICKHOUSE, reason="clickhouse binary not installed"
)
RESET_AT = datetime(2026, 1, 3)


def _row(**over: Any) -> list[dict[str, Any]]:
    return [{**POSTINGS[0], **over}]


@pytest.mark.asyncio
async def test_inspect_reports_the_postings_state_and_counts(stubs: Stubs) -> None:  # noqa: F811
    """Fails when the block carries another value than the store read, when the read
    is made for another namespace or model, when a namespace that holds nothing reads
    as anything but `none` with zero counts, or when a report of one document reads the
    namespace's postings."""
    stubs.answers["postings"] = _row(
        state="filling",
        chunk_rows=492_000,
        rankable_chunks=1_200_000,
        filled_by_last_check=7,
        orphans_found_by_last_check=2,
        reset_requested_at=RESET_AT,
    )
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.postings is not None
    assert out.postings.model_dump() == {
        "state": "filling",
        "chunk_rows": 492_000,
        "rankable_chunks": 1_200_000,
        "checked_at": T1.replace(tzinfo=UTC),
        "filled_by_last_check": 7,
        "orphans_found_by_last_check": 2,
        "reset_requested_at": RESET_AT.replace(tzinfo=UTC),
    }
    assert stubs.calls["postings"] == [("o", "ns", {"model": MODEL})]
    assert not [line for line in out.skipped if line.startswith("postings")]

    # A namespace with no documents: no row, so `none` and zero counts, and no finding.
    stubs.answers["postings"] = []
    empty = await ki.handle_knowledge_inspect(_inp())
    assert empty.postings is not None
    assert empty.postings.model_dump() == {
        "state": "none",
        "chunk_rows": 0,
        "rankable_chunks": 0,
        "checked_at": None,
        "filled_by_last_check": 0,
        "orphans_found_by_last_check": 0,
        "reset_requested_at": None,
    }
    assert ki.TEXT_RANKING not in {f.code for f in empty.findings}
    assert ki.TEXT_RANKING in empty.coverage.rules_run and empty.coverage.complete

    # A report of one document leaves the namespace's postings unread.
    stubs.calls.clear()
    one = await ki.handle_knowledge_inspect(_inp(source_uri="docs/b.md"))
    assert one.postings is None and "postings" not in stubs.calls
    assert "postings: not read for one document" in one.skipped


@pytest.mark.asyncio
async def test_a_large_namespace_that_ranks_from_text_gets_the_finding_and_a_small_one_does_not(
    stubs: Stubs,  # noqa: F811
) -> None:
    """Fails when the finding is reported at or below 100,000 rankable chunks, for a
    complete namespace that holds its chunk rows, or not at all above it; when it is a
    warning; when its count is not the rankable chunks; when its detail says a search
    ranks from text in every state; and when its text names an exact name its `refs`
    carry."""
    large = ki.TEXT_RANKING_CHUNKS + 1
    assert ki.TEXT_RANKING_CHUNKS == 100_000

    async def findings(**over: Any) -> list[Any]:
        stubs.answers["postings"] = _row(**over)
        out = await ki.handle_knowledge_inspect(_inp(sample_limit=5))
        # It follows the chunk checks, each of which is listed whether it hit or not.
        assert [f.code for f in out.findings][: len(ki._CHECKS)] == list(ki._CHECKS)
        assert ki.TEXT_RANKING in out.coverage.rules_run and out.coverage.complete
        return [f for f in out.findings if f.code == ki.TEXT_RANKING]

    for state in ("none", "filling"):
        [hit] = await findings(state=state, rankable_chunks=large, chunk_rows=40_000)
        assert (hit.kind, hit.severity, hit.source_op) == (
            "system_state",
            "info",
            "knowledge.inspect",
        )
        assert (hit.count, hit.population, hit.share) == (large, large, 1.0)
        assert (hit.samples, hit.samples_complete, hit.sample_limit) == ([], False, 5)
        assert (hit.rule_version, hit.ingested, hit.ingested_samples) == (1, 0, [])
        assert "are not complete" in hit.detail and "every state" not in hit.detail
        assert "from its postings once they are complete and from chunk text until" in hit.detail
        text = hit.detail + hit.remedy + hit.exceptions + hit.uncertainty
        assert not [r for r in hit.refs if not r.isalpha() and r in text]
        assert "loom lexical-postings-reset --org <org> --namespace <namespace>" in hit.refs
    # At the threshold, and below it, whatever the state.
    assert await findings(state="filling", rankable_chunks=ki.TEXT_RANKING_CHUNKS) == []
    assert await findings(state="none", rankable_chunks=12, chunk_rows=0) == []
    # A complete namespace of any size that holds a chunk row for each rankable chunk.
    assert await findings(state="complete", rankable_chunks=large, chunk_rows=large) == []


@pytest.mark.asyncio
async def test_a_complete_namespace_short_of_chunk_rows_is_reported(stubs: Stubs) -> None:  # noqa: F811
    """A search ranks a complete namespace from its text while it holds fewer chunk rows
    than rankable chunks. Fails when the finding reads the state alone, when its detail
    names the other reason or not the two counts, and when a complete namespace that
    holds as many chunk rows as rankable chunks, or more, is reported."""

    async def findings(chunk_rows: int) -> list[Any]:
        stubs.answers["postings"] = _row(
            state="complete", rankable_chunks=150_000, chunk_rows=chunk_rows
        )
        out = await ki.handle_knowledge_inspect(_inp(sample_limit=5))
        assert ki.TEXT_RANKING in out.coverage.rules_run and out.coverage.complete
        return [f for f in out.findings if f.code == ki.TEXT_RANKING]

    [hit] = await findings(149_999)
    assert (hit.kind, hit.severity, hit.rule_version) == ("system_state", "info", 1)
    assert (hit.count, hit.population, hit.share) == (150_000, 150_000, 1.0)
    assert "149,999 chunk rows" in hit.detail and "150,000 rankable chunks" in hit.detail
    assert "are complete" in hit.detail and "are not complete" not in hit.detail
    text = hit.detail + hit.remedy + hit.exceptions + hit.uncertainty
    assert not [r for r in hit.refs if not r.isalpha() and r in text]
    assert await findings(150_000) == []
    # Chunk rows beyond the chunks are postings whose chunk is gone: the rule is one-sided.
    assert await findings(150_001) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("state", "rankable", "chunk_rows", "reason"),
    [
        ("filling", 100_001, 40_000, terms.TEXT_NOT_COMPLETE),
        ("complete", 150_000, 149_999, terms.TEXT_CHUNK_ROWS_SHORT),
    ],
)
async def test_the_ranking_findings_remedy_sends_a_reader_to_the_operator(
    stubs: Stubs,  # noqa: F811
    state: str,
    rankable: int,
    chunk_rows: int,
    reason: str,
) -> None:
    """The status command and the reset command read and write ClickHouse from the
    server host, and no operation requests a reset, so a reader of the namespace can run
    neither. Fails when the remedy sends the reader to either command, when it does not
    name the deployment's operator as the one to ask, when it drops what a reset costs,
    when it spells a command line, when `refs` loses or reorders an exact name, and when
    the wording alone raises the rule's version."""
    assert terms.text_ranking_reason(state, rankable=rankable, chunk_rows=chunk_rows) == reason
    stubs.answers["postings"] = _row(state=state, rankable_chunks=rankable, chunk_rows=chunk_rows)
    out = await ki.handle_knowledge_inspect(_inp())
    [hit] = [f for f in out.findings if f.code == ki.TEXT_RANKING]

    assert "ask the deployment's operator" in hit.remedy
    commands = [
        sentence
        for sentence in hit.remedy.split(". ")
        if "status command" in sentence or "reset command" in sentence
    ]
    assert commands and all("server host" in sentence for sentence in commands)
    assert "no operation requests" in hit.remedy
    assert "loom " not in hit.remedy
    assert "touches no chunk" in hit.remedy and "rank from chunk text until" in hit.remedy
    assert hit.refs == [
        "knowledge.search",
        "postings.state",
        "postings.chunk_rows",
        "postings.rankable_chunks",
        "knowledge_chunk_terms",
        "loom lexical-postings-status --org <org>",
        "loom lexical-postings-reset --org <org> --namespace <namespace>",
    ]
    assert hit.rule_version == 1


class _Counted:
    """The corpus read of a search: each namespace asked holds `rankable` live chunks
    with a vector and `chunk_rows` chunk rows of versions that are not retired."""

    def __init__(self, rankable: int, chunk_rows: int) -> None:
        self.counts = {"n": rankable, "avgdl": 3.0, "rankable": rankable, "chunk_rows": chunk_rows}

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return [{"namespace": ns} | self.counts for ns in params["nss"]]


async def _ranked_from_postings(
    monkeypatch: pytest.MonkeyPatch, state: str, rankable: int, chunk_rows: int
) -> bool:
    """Whether a search ranks the namespace `ns` from its postings
    (`bm25.postings_namespaces`), with `state` in its `terms` row, no row for `none`,
    and those counts in its corpus read; nothing kept from an earlier call."""
    index_state.reset_cache()
    knowledge_bm25.reset_cache()
    rows = [{"namespace": "ns", "slot": terms.TERMS, "value": state}] if state != "none" else []

    async def read_state(*_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        return rows

    monkeypatch.setattr(index_state, "read_state", read_state)
    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    posted = await knowledge_bm25.postings_namespaces(
        _Counted(rankable, chunk_rows),  # type: ignore[arg-type]
        org="o",
        namespaces=["ns"],
        embedding_model=MODEL,
    )
    index_state.reset_cache()
    knowledge_bm25.reset_cache()
    return "ns" in posted


async def _reported(stubs: Stubs, state: str, rankable: int, chunk_rows: int) -> bool:  # noqa: F811
    """Whether `knowledge.inspect` lists the finding for a namespace whose block reads
    that state and those counts."""
    stubs.answers["postings"] = _row(state=state, rankable_chunks=rankable, chunk_rows=chunk_rows)
    out = await ki.handle_knowledge_inspect(_inp())
    return ki.TEXT_RANKING in {f.code for f in out.findings}


# A namespace above the finding's threshold, as (state, rankable chunks, chunk rows),
# and why a search ranks it from text; None when it ranks it from postings.
_RANKED = (
    ("none", 150_000, 0, terms.TEXT_NOT_COMPLETE),
    ("filling", 150_000, 60_000, terms.TEXT_NOT_COMPLETE),
    ("filling", 150_000, 150_000, terms.TEXT_NOT_COMPLETE),
    ("complete", 150_000, 149_999, terms.TEXT_CHUNK_ROWS_SHORT),
    ("complete", 150_000, 150_000, None),
    ("complete", 150_000, 150_001, None),
)


@pytest.mark.asyncio
@pytest.mark.parametrize(("state", "rankable", "chunk_rows", "reason"), _RANKED)
async def test_a_search_and_the_report_agree_on_how_a_namespace_is_ranked(
    stubs: Stubs,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    state: str,
    rankable: int,
    chunk_rows: int,
    reason: str | None,
) -> None:
    """A namespace above the threshold is ranked from its postings by a search or
    reported, and never both. Fails when the search and the finding decide by two rules,
    as a finding that reads the state alone does for a complete namespace short of chunk
    rows, and when either decides without the one function of the postings' domain."""
    assert terms.text_ranking_reason(state, rankable=rankable, chunk_rows=chunk_rows) == reason
    posted = await _ranked_from_postings(monkeypatch, state, rankable, chunk_rows)
    assert posted == (reason is None)
    assert await _reported(stubs, state, rankable, chunk_rows) == (not posted)

    # Both ask the one function: an answer it does not give for these inputs turns both.
    turned = None if reason else terms.TEXT_CHUNK_ROWS_SHORT
    monkeypatch.setattr(terms, "text_ranking_reason", lambda *_a, **_k: turned)
    posted = await _ranked_from_postings(monkeypatch, state, rankable, chunk_rows)
    assert posted == (turned is None)
    assert await _reported(stubs, state, rankable, chunk_rows) == (not posted)


def test_the_state_alone_says_whose_counts_a_search_reads() -> None:
    """Without counts the function answers for the state: a search reads the counts of
    the namespaces it does not already rule out. Fails when a namespace that is not
    complete would have its chunks counted, or a complete one would not."""
    assert terms.text_ranking_reason(terms.COMPLETE) is None
    for state in ("", terms.UNCHECKED, terms.FILLING):
        assert terms.text_ranking_reason(state) == terms.TEXT_NOT_COMPLETE
        assert terms.text_ranking_reason(state, rankable=2, chunk_rows=2) == terms.TEXT_NOT_COMPLETE


@pytest.mark.asyncio
async def test_a_failed_postings_read_leaves_the_block_null_and_the_check_skipped(
    stubs: Stubs,  # noqa: F811
) -> None:
    """Fails when a read that failed answers a block of zeros, which reads as a
    namespace with no postings, or leaves the report complete."""
    stubs.answers["postings"] = RuntimeError("boom")
    out = await ki.handle_knowledge_inspect(_inp())
    assert out.postings is None and "postings: RuntimeError" in out.skipped
    assert out.coverage.rules_skipped == [ki.TEXT_RANKING] and not out.coverage.complete
    # The chunk checks ran: their read is another one.
    assert [f.code for f in out.findings] == list(ki._CHECKS)


def _terms_row(namespace: str, version: int, idx: int, *, org: str = "o") -> str:
    """A chunk row of a posting that names no chunk of the fixture."""
    return (
        "INSERT INTO loom.chunk_terms (org, namespace, term, version_id, chunk_idx) "
        f"VALUES ('{org}', '{namespace}', '', {version}, {idx})"
    )


async def _postings(ch: _Kept, namespace: str | None = "n") -> list[dict[str, Any]]:
    return await store.postings("o", namespace, model="m", ch=ch)  # type: ignore[arg-type]


async def _searched(ch: _Kept, namespace: str = "n") -> dict[str, int]:
    """The two counts a search compares for the namespace, as its corpus read answers
    them now (`bm25._corpus`, with nothing kept)."""
    knowledge_bm25.reset_cache()
    stats = await knowledge_bm25._corpus(
        ch,  # type: ignore[arg-type]
        org="o",
        namespaces=[namespace],
        embedding_model="m",
    )
    knowledge_bm25.reset_cache()
    found = stats[namespace]
    return {"chunk_rows": found.chunk_rows, "rankable_chunks": found.rankable}


def _counts(row: dict[str, Any]) -> dict[str, int]:
    return {key: int(row[key]) for key in ("chunk_rows", "rankable_chunks")}


@needs_clickhouse
async def test_the_statement_counts_what_search_ranks_and_follows_a_reset(tmp_path: Path) -> None:
    """One chunk stored before the view has no posting, and a retired version, a chunk
    with no vector and a chunk with no text are counted on neither side. Fails when
    the block's two counts are not the live chunks with text and a vector and their
    chunk rows, when either differs from the count a search's corpus read answers over
    the same rows (a chunk row stored twice counts twice in both), when the state is
    not the `terms` row's, when the last check's counts are not that row's, and when a
    reset reads as pending before it was asked for or after the worker deleted for it."""
    ch = _db(
        tmp_path,
        before=(_chunk("old", "stored before the view"),),
        after=(
            _chunk("guide", "alpha beta alpha", context="Guide"),
            _chunk("guide", "gamma delta", context="Guide", idx=1),
            _chunk("retired", "a version a later write replaced", version=3),
            _chunk("bare", "a chunk with no vector", dim=0),
            _chunk("blank", "", context="A chunk with no text"),
        ),
    )
    ch.create(ddl("chunk_supersessions"))
    await ch.execute(
        "INSERT INTO loom.chunk_supersessions (org, namespace, embedding_model, source_uri, "
        "doc_version, superseded_at) VALUES ('o', 'n', 'm', 'retired', 3, now())"
    )
    # The guide's first chunk row once more, as a second fill of its batch leaves it.
    await ch.execute(
        "INSERT INTO loom.chunk_terms (org, namespace, term, version_id, chunk_idx, source_uri, "
        "doc_version, user_id) SELECT org, namespace, term, version_id, chunk_idx, source_uri, "
        "doc_version, user_id FROM loom.chunk_terms "
        "WHERE term = '' AND source_uri = 'guide' AND chunk_idx = 0"
    )
    stored = await ch.query_all(
        "SELECT count() AS n FROM loom.chunk_terms WHERE term = '' AND source_uri = 'guide'"
    )
    assert int(stored[0]["n"]) == 3  # the sentinel: the second row landed

    # The guide's two chunks, the first one's row twice; the old chunk has no posting.
    unchecked = {
        "namespace": "n",
        "state": "none",
        "chunk_rows": 3,
        "rankable_chunks": 3,
        "checked_at": None,
        "filled_by_last_check": 0,
        "orphans_found_by_last_check": 0,
        "reset_requested_at": None,
    }
    assert await _postings(ch) == [unchecked]
    assert await _searched(ch) == _counts(unchecked)

    assert await _step(ch) == "filled"
    [filling] = await _postings(ch)
    assert (filling["state"], filling["chunk_rows"], filling["rankable_chunks"]) == (
        "filling",
        4,
        3,
    )
    assert await _searched(ch) == _counts(filling)
    assert filling["filled_by_last_check"] == 1 and filling["checked_at"] is not None
    assert await _step(ch, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"
    [complete] = await _postings(ch)
    assert (complete["state"], complete["filled_by_last_check"]) == ("complete", 0)
    assert complete["checked_at"] >= filling["checked_at"]
    assert complete["reset_requested_at"] is None
    # A merge leaves one row of the chunk row stored twice, in the search's count too.
    await ch.execute("OPTIMIZE TABLE loom.chunk_terms FINAL")
    [merged] = await _postings(ch)
    assert _counts(merged) == {"chunk_rows": 3, "rankable_chunks": 3}
    assert await _searched(ch) == _counts(merged)

    await store.request_terms_reset("o", "n", actor="process:cli:test", ch=ch)  # type: ignore[arg-type]
    [asked] = await _postings(ch)
    assert asked["state"] == "complete" and asked["reset_requested_at"] is not None
    assert await _step(ch) == "reset"
    [marked] = await _postings(ch)
    assert (marked["state"], marked["chunk_rows"]) == ("filling", 3)
    assert marked["reset_requested_at"] == asked["reset_requested_at"]
    # The reset's row holds no check's counts, so the block reports no check.
    assert marked["checked_at"] is None
    assert await _step(ch, later_s=terms.RESET_HOLD_SECONDS) == "filled"
    [refilled] = await _postings(ch)
    assert (refilled["state"], refilled["chunk_rows"], refilled["rankable_chunks"]) == (
        "filling",
        3,
        3,
    )
    assert await _searched(ch) == _counts(refilled)
    # The sweep after the delete writes every chunk's postings, the retired version's too.
    assert refilled["reset_requested_at"] is None and refilled["filled_by_last_check"] == 4
    assert await _step(ch, later_s=terms.COMPLETE_HOLD_SECONDS) == "complete"
    [again] = await _postings(ch)
    assert (again["state"], again["reset_requested_at"]) == ("complete", None)


@needs_clickhouse
async def test_the_statement_reads_one_org_and_lists_the_largest_namespace_first(
    tmp_path: Path,
) -> None:
    """Fails when a report counts the chunk rows or reads the state of another org or,
    for one namespace, of another namespace; when the namespaces of an org are not
    ordered by their rankable chunks; and when a namespace that holds only a state row
    or only postings is left out."""
    ch = _db(
        tmp_path,
        after=(
            _chunk("guide", "alpha beta"),
            _chunk("guide", "gamma delta", idx=1),
            _chunk("notes", "epsilon zeta", namespace="small"),
        ),
    )
    ch.create(ddl("chunk_supersessions"))
    await ch.execute(_terms_row("n", 1, 0, org="other"))
    await ch.execute(_terms_row("leftover", 2, 0))
    for org, namespace, slot, value in (
        ("other", "n", terms.TERMS, terms.COMPLETE),
        ("o", "asked", terms.TERMS_RESET, ""),
    ):
        await ch.execute(
            "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, written_at) "
            f"VALUES ('{org}', '{namespace}', '{slot}', '{value}', now64(3))"
        )

    rows = await _postings(ch, None)
    assert [(r["namespace"], r["state"], r["chunk_rows"], r["rankable_chunks"]) for r in rows] == [
        ("n", "none", 2, 2),
        ("small", "none", 1, 1),
        ("asked", "none", 0, 0),
        ("leftover", "none", 1, 0),
    ]
    assert [r["reset_requested_at"] is not None for r in rows] == [False, False, True, False]
    [one] = await _postings(ch, "small")
    assert (one["namespace"], one["chunk_rows"], one["rankable_chunks"]) == ("small", 1, 1)
    assert await _postings(ch, "absent") == []
    assert await store.postings("nobody", None, model="m", ch=ch) == []  # type: ignore[arg-type]


_HOUR_MS = 3_600_000
# The columns of the report that are counts, which clickhouse-local prints as text.
_COUNTED = ("chunk_rows", "rankable_chunks", "filled_by_last_check", "orphans_found_by_last_check")


def _state_rows(base: int) -> list[tuple[str, str, str, str, dict[str, Any], int]]:
    """Rows of both slots, the first written at `base`: a namespace filling after an
    answered reset, with a check's counts, its suspects and every time; a complete one;
    a reset asked of a namespace with no chunk; a reset under way; another org's row."""
    h = _HOUR_MS
    filling = {
        "phase": terms.PHASE_SWEEP,
        "cursor": ["guide", 0],
        terms.SUSPECTS: [11, 12, 13],
        terms.FILL_STARTED_AT: stamp(base + h),
        terms.CHECKED_AT: stamp(base + 2 * h),
        terms.SUSPECTS_AT: stamp(base + 3 * h),
        "checked": {"missing": 4, "suspects": 2},
        "reset": base,
    }
    complete = {terms.CHECKED_AT: stamp(base + 5 * h), "checked": {"missing": 0, "suspects": 0}}
    resetting = {"phase": terms.PHASE_RESET, "reset": base + 7 * h}
    return [
        ("o", "n", terms.TERMS_RESET, "", {}, base),
        ("o", "n", terms.TERMS, terms.FILLING, filling, base + 4 * h),
        ("o", "done", terms.TERMS, terms.COMPLETE, complete, base + 5 * h),
        ("o", "asked", terms.TERMS_RESET, "", {}, base + 6 * h),
        ("o", "phase", terms.TERMS_RESET, "", {}, base + 7 * h),
        ("o", "phase", terms.TERMS, terms.FILLING, resetting, base + 7 * h + 1),
        ("other", "n", terms.TERMS, terms.COMPLETE, {}, base + 8 * h),
    ]


def _report(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Report rows as the driver answers them: each count a number, each time in UTC."""
    return [
        {
            k: int(v)
            if k in _COUNTED
            else v.replace(tzinfo=UTC)
            if isinstance(v, datetime) and v.tzinfo is None
            else v
            for k, v in r.items()
        }
        for r in rows
    ]


async def _reads(ch: _Kept, names: tuple[str, ...]) -> dict[str, Any]:
    """The worker's reads and the report's, of every namespace and of each of `names`."""
    return {
        "states": await store.states(model="m", ch=ch),  # type: ignore[arg-type]
        "state": [await store.state("o", n, model="m", ch=ch) for n in names],  # type: ignore[arg-type]
        "org": _report(await _postings(ch, None)),
        "one": [_report(await _postings(ch, n)) for n in names],
    }


def _agree(postgres: terms.TermsState, clickhouse: terms.TermsState) -> None:
    """The same state, each age within what the reads took apart: the times of the
    fixture are hours apart."""
    assert postgres._replace(age_ms=0, ages_ms={}) == clickhouse._replace(age_ms=0, ages_ms={})
    assert postgres.ages_ms.keys() == clickhouse.ages_ms.keys()
    for key, age in postgres.ages_ms.items():
        assert abs(age - clickhouse.ages_ms[key]) < 120_000, key
    assert abs(postgres.age_ms - clickhouse.age_ms) < 120_000


@needs_clickhouse
async def test_the_postgres_authority_reads_what_clickhouse_s_statements_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres authority the worker's read and the report read ClickHouse's
    counts alone and join Postgres's rows in Python. Fails when either answers another
    namespace, value, detail, count, time or order than ClickHouse's statement over the
    same rows, when the read of every namespace keeps more than the first suspect, or
    when `whole` does not give the others back."""
    ch = _db(
        tmp_path,
        after=(
            _chunk("guide", "alpha beta"),
            _chunk("guide", "gamma delta", idx=1),
            _chunk("extra", "epsilon zeta"),
            _chunk("a", "eta theta", namespace="done"),
            _chunk("b", "iota kappa", namespace="done"),
            _chunk("c", "lambda mu", namespace="small"),
        ),
    )
    ch.create(ddl("chunk_supersessions"))
    rows = _state_rows(int(time.time() * 1000) - 10 * _HOUR_MS)
    for org, namespace, slot, value, detail, ms in rows:
        await ch.execute(
            "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, detail, actor, "
            f"written_at) VALUES ('{org}', '{namespace}', '{slot}', '{value}', "
            f"'{json.dumps(detail)}', 'test', fromUnixTimestamp64Milli({ms}))"
        )
    names = ("n", "done", "small", "asked", "phase", "absent")
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    clickhouse = await _reads(ch, names)
    assert [(s.org, s.namespace) for s in clickhouse["states"]] == [
        ("o", "small"),
        ("o", "asked"),
        ("o", "n"),
        ("o", "phase"),
        ("o", "done"),
        ("other", "n"),
    ]

    # Postgres holds the rows; a read of ClickHouse's table would find none.
    await ch.execute("TRUNCATE TABLE loom.chunk_vector_state")
    db = FakePg().install(monkeypatch)
    for org, namespace, slot, value, detail, ms in rows:
        db.put(org, namespace, slot, value, detail, written_ms=ms)
    postgres = await _reads(ch, names)

    assert postgres["org"] == clickhouse["org"]
    assert postgres["one"] == clickhouse["one"]
    for got, want in zip(postgres["state"], clickhouse["state"], strict=True):
        _agree(got, want)
    # The read of every namespace cuts the suspects to the first; `whole` reads them all.
    assert len(postgres["states"]) == len(clickhouse["states"])
    for got, want in zip(postgres["states"], clickhouse["states"], strict=True):
        if want.suspects():
            assert got.suspects() == want.suspects()[:1]
            got = await store.whole(got)
        _agree(got, want)
