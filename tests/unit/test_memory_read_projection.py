"""What a read returns: `fields` on memory.get / bulk_get /
list, `tags` on memory.list and memory.ask, and the large-k defaults on
memory.search (excerpt bodies, no per-hit explanation unless `explain`).

Every knob is opt-in and the payload with nothing set is byte-identical to
what every existing client saw — the tests here pin that first.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import pytest

from server.core.errors import ValidationError
from server.core.tag_sql import TagFilter, tag_where
from server.memory.api.models_ask import MemoryAskInput
from server.memory.api.models_bulk import MemoryBulkGetInput
from server.memory.api.models_common import PAST_TIME_ITEM_FIELDS
from server.memory.api.models_crud import (
    MemoryGetInput,
    MemoryGetOutput,
    MemoryListInput,
    MemoryListOutput,
    _MemoryListEntry,
)
from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput, _MemorySearchHit
from server.memory.api.models_trust import DECISION_ROW_EXTRAS, DECISION_TRUST_FIELDS
from server.memory.domain.event_refs import EventRef
from server.memory.store.rows import MemoryRow
from server.operations import read_projection

# ------------------------------------------------------------- defaults


def test_new_input_fields_default_off() -> None:
    assert MemoryGetInput(org="o", namespace="n", agent="a", memory_key="k").fields == []
    assert MemoryListInput(org="o", namespace="n", agent="a").fields == []
    assert MemoryListInput(org="o", namespace="n", agent="a").tags == []
    assert MemoryBulkGetInput(org="o", namespace="n", agent="a", memory_keys=["k"]).fields == []
    assert MemorySearchInput(org="o", namespace="n", query="q").explain is None
    ask = MemoryAskInput(org="o", namespace="n", agent="a", query="q")
    assert ask.tags == [] and ask.tags_soft is False and ask.tag_boost is None


# `instruction_refs` is left out while the memory has none: an org that never synced an
# instruction file pays no tokens for it. `events` likewise while the memory names no PR
# or issue, the upstream changes while nothing it rests on changed, and the scope fields
# while it applies everywhere. A row that is no decision carries no decision trust field.
_UNSCOPED = {"fact_scope", "fact_branch", "fact_scope_label", "fact_scope_ended"}
_NOT_ON_A_PLAIN_READ = {
    "canonical_key",
    "resolved_from",
    "coverage",
    "instruction_refs",
    "events",
    "upstream_changes",
    "upstream_changes_more",
    *_UNSCOPED,
    "held_version",
    *PAST_TIME_ITEM_FIELDS,
    *DECISION_TRUST_FIELDS,
    *DECISION_ROW_EXTRAS,
}
# What an entry of a list with no time field never carries: the item fields and the
# provenance of the version a list at another time serves; `instruction_refs` while the
# memory has none; the scope fields while it applies everywhere; the decision trust fields
# on a row that is no decision.
_NOT_ON_TODAYS_LIST = {
    "canonical_key",
    "actor",
    "source_class",
    "valid_to",
    "instruction_refs",
    *_UNSCOPED,
    *PAST_TIME_ITEM_FIELDS,
    *DECISION_TRUST_FIELDS,
}


def _get_out(**kw: Any) -> MemoryGetOutput:
    return MemoryGetOutput(
        found=True,
        memory_id="m1",
        value={"a": 1},
        memory_type="semantic",
        tags=["kind:lesson", "subsystem:Storages"],
        status="active",
        recall_count=3,
        created_at=datetime(2026, 9, 1),
        **kw,
    )


def test_get_payload_without_fields_is_unchanged() -> None:
    plain = _get_out().model_dump(mode="json")
    # every declared field is on the wire, except `canonical_key` (only on a duplicate row),
    # `resolved_from` (only on a followed read), `held_version` (only while a write to the
    # key is held) and the fields of an answer for another time (only with a time field)
    assert set(plain) == set(MemoryGetOutput.model_fields) - _NOT_ON_A_PLAIN_READ
    assert "_projection" not in plain


def test_get_events_ride_only_when_the_memory_names_one() -> None:
    """A memory that names no PR or issue, and every bulk_get entry, answer with no
    `events` key, so none reads as "names no PR" while it may."""
    assert "events" not in _get_out().model_dump(mode="json")
    ref = EventRef(ref="#1", kind="pr", state="merged", marks=True)
    assert _get_out(events=[ref]).model_dump(mode="json")["events"] == [ref.model_dump(mode="json")]


def test_get_projection_keeps_found_and_requested_only() -> None:
    out = _get_out()
    out._projection = read_projection.resolve(
        MemoryGetOutput, ["value", "tags"], always=read_projection.GET_ALWAYS
    )
    dumped = out.model_dump(mode="json")
    assert dumped == {
        "found": True,
        "unchanged": False,
        "value": {"a": 1},
        "tags": ["kind:lesson", "subsystem:Storages"],
    }
    # json.dumps parity: the projection survives the transport's mode="json" dump
    assert json.loads(json.dumps(dumped)) == dumped


def test_a_projection_of_an_answer_for_another_time_keeps_what_says_how_to_read_it() -> None:
    """With a time field the whitelist also keeps the verdict, the coverage, `withheld`
    (why a `value` answer has no text) and `since` (the key was deleted after the
    version served), for a memory.get answer and a memory.bulk_get entry alike."""
    always = read_projection.GET_AT_ALWAYS
    assert always == read_projection.GET_ALWAYS | {"verdict", "coverage", "withheld", "since"}
    keep = read_projection.resolve(MemoryGetOutput, ["value"], always=always)
    refused = MemoryGetOutput(found=True, verdict="value", withheld="refused", since="changed")
    refused._projection = keep
    # a bulk entry carries no coverage of its own: the serializer drops the unset block
    assert refused.model_dump(mode="json") == {
        "found": True,
        "unchanged": False,
        "verdict": "value",
        "value": None,
        "withheld": "refused",
        "since": "changed",
    }
    served = _get_out(verdict="value", since="deleted")
    served._projection = keep
    dumped = served.model_dump(mode="json")
    assert (dumped["value"], dumped["since"], dumped["withheld"]) == ({"a": 1}, "deleted", None)
    absent = MemoryGetOutput(found=False, verdict="no_recorded_assertion")
    absent._projection = keep
    assert absent.model_dump(mode="json") == {
        "found": False,
        "unchanged": False,
        "verdict": "no_recorded_assertion",
        "value": None,
        "withheld": None,
        "since": None,
    }


def test_unknown_field_is_a_422_not_a_silent_drop() -> None:
    with pytest.raises(ValidationError) as ei:
        read_projection.resolve(
            MemoryGetOutput, ["value", "nope"], always=read_projection.GET_ALWAYS
        )
    assert ei.value.status_code == 422
    assert ei.value.extra["unknown_fields"] == ["nope"]


def test_empty_fields_means_no_projection() -> None:
    assert read_projection.resolve(MemoryGetOutput, [], always=read_projection.GET_ALWAYS) is None
    assert read_projection.resolve(MemoryGetOutput, None, always=read_projection.GET_ALWAYS) is None


def test_list_entry_projection_always_keeps_memory_key_sensitivity_and_stage() -> None:
    e = _MemoryListEntry(
        memory_key="lesson_1",
        memory_type="semantic",
        confidence=1.0,
        version=1,
        created_at=datetime(2026, 9, 1),
        tags=["kind:false_positive"],
        value="never flag X",
    )
    assert (
        set(e.model_dump(mode="json")) == set(_MemoryListEntry.model_fields) - _NOT_ON_TODAYS_LIST
    )
    e._projection = read_projection.resolve(
        _MemoryListEntry, ["value", "tags"], always=read_projection.LIST_ENTRY_ALWAYS
    )
    # `sensitivity` too: a reader never names it, so it never 422s on an older replica;
    # `said_by` and `stage` too, so a projected list still says which rows nobody decided
    assert e.model_dump(mode="json") == {
        "memory_key": "lesson_1",
        "sensitivity": "",
        "said_by": "",
        "stage": "",
        "tags": ["kind:false_positive"],
        "value": "never flag X",
    }
    # through the envelope too
    out = MemoryListOutput(entries=[e], truncated=False)
    entry = out.model_dump(mode="json")["entries"][0]
    assert set(entry) == {"memory_key", "sensitivity", "said_by", "stage", "tags", "value"}


def test_stage_always_on_list_entries() -> None:
    def entry(**kw: Any) -> _MemoryListEntry:
        return _MemoryListEntry(
            memory_key="ci_cache",
            memory_type="decision",
            confidence=1.0,
            version=1,
            created_at=datetime(2026, 9, 1),
            tags=["source:claude-code", "source_role:assistant"],
            value="Move CI caching to a Redis sidecar",
            **kw,
        )

    e = entry()
    assert (e.said_by, e.stage) == ("assistant", "undecided")
    e._projection = read_projection.resolve(
        _MemoryListEntry, ["value"], always=read_projection.LIST_ENTRY_ALWAYS
    )
    dumped = e.model_dump(mode="json")
    assert (dumped["said_by"], dumped["stage"]) == ("assistant", "undecided")
    assert entry(pinned=True).stage == "decided"
    assert entry(verification="human").stage == "decided"


# ------------------------------------------------------------- handlers


def _row(key: str, **kw: Any) -> MemoryRow:
    base = dict(
        memory_id="00000000-0000-0000-0000-000000000001",
        memory_key=key,
        value={"v": key},
        memory_type="semantic",
        confidence=0.7,
        version=5,
        created_at=datetime(2026, 9, 1),
        updated_at=None,
        expires_at=None,
        valid_at=None,
        valid_to=None,
        pinned=False,
        agent="clickgap",
        status="active",
        tags=["plane:finding", "subsystem:Types"],
        entities=[],
        char_limit=None,
        verified_by="",
        verified_at=None,
        verified_sha256="",
        sensitivity="",
        recall_count=2,
        last_recalled_at=None,
    )
    base.update(kw)
    return MemoryRow(org="o", namespace="ns", user_id="-", session_id="-", **base)


@pytest.mark.asyncio
async def test_handle_memory_get_projects_and_validates_before_the_read(monkeypatch) -> None:
    from server.memory import store as memory_repo
    from server.memory.app import handlers as H

    calls: list[str] = []

    async def fake_get_by_key(identity, key, **kw):
        calls.append(key)
        return _row(key)

    monkeypatch.setattr(memory_repo, "get_by_key", fake_get_by_key)
    inp = MemoryGetInput(
        org="o",
        namespace="n",
        agent="clickgap",
        memory_key="finding_1",
        fields=["value", "tags", "status"],
    )
    out = await H.handle_memory_get(inp)
    dumped = out.model_dump(mode="json")
    assert dumped == {
        "found": True,
        "unchanged": False,
        "value": {"v": "finding_1"},
        "tags": ["plane:finding", "subsystem:Types"],
        "status": "active",
    }
    # in-process readers still see every attribute
    assert out.memory_id and out.version == 5

    calls.clear()
    with pytest.raises(ValidationError):
        await H.handle_memory_get(
            MemoryGetInput(
                org="o", namespace="n", agent="clickgap", memory_key="k", fields=["bogus"]
            )
        )
    assert calls == []  # rejected before any statement ran

    # unset: the same row, the whole payload
    full = await H.handle_memory_get(
        MemoryGetInput(org="o", namespace="n", agent="clickgap", memory_key="finding_1")
    )
    assert (
        set(full.model_dump(mode="json"))
        == set(MemoryGetOutput.model_fields) - _NOT_ON_A_PLAIN_READ
    )


@pytest.mark.asyncio
async def test_memory_get_reads_links_only_when_its_fields_show_code(monkeypatch) -> None:
    from server.memory import store as memory_repo
    from server.memory.app import code_link_reads
    from server.memory.app import handlers as H

    read: list[str] = []

    async def get_by_key(identity, key, **kw):
        return _row(key)

    async def links_of(org, memory):
        read.append(org)
        return []

    monkeypatch.setattr(memory_repo, "get_by_key", get_by_key)
    monkeypatch.setattr(code_link_reads, "links_of", links_of)
    for fields in (["value"], [], ["value", "code"]):
        await H.handle_memory_get(
            MemoryGetInput(org="o", namespace="n", agent="a", memory_key="k", fields=fields)
        )
    assert len(read) == 2


@pytest.mark.asyncio
async def test_memory_get_reads_instruction_refs_only_when_its_fields_show_them(
    monkeypatch,
) -> None:
    from server.memory import store as memory_repo
    from server.memory.app import handlers as H
    from server.memory.app import instructions

    read: list[str] = []

    async def get_by_key(identity, key, **kw):
        return _row(key)

    async def refs_of(org, namespace, memory_id, sha, *, op):
        read.append(op)
        return []

    monkeypatch.setattr(memory_repo, "get_by_key", get_by_key)
    monkeypatch.setattr(instructions, "instruction_refs_of", refs_of)
    for fields in (["value"], [], ["value", "instruction_refs"]):
        await H.handle_memory_get(
            MemoryGetInput(org="o", namespace="n", agent="a", memory_key="k", fields=fields)
        )
    assert read == ["memory.get", "memory.get"]


@pytest.mark.asyncio
async def test_handle_memory_bulk_get_projects_every_entry(monkeypatch) -> None:
    from server.memory import store as memory_repo
    from server.memory.app import query as Q

    async def fake_get_many(identity, keys, **kw):
        return [_row(k) for k in keys if k != "missing"]

    monkeypatch.setattr(memory_repo, "get_many_by_keys", fake_get_many)
    out = await Q.handle_memory_bulk_get(
        MemoryBulkGetInput(
            org="o",
            namespace="n",
            agent="clickgap",
            memory_keys=["a", "b", "missing"],
            fields=["value"],
        )
    )
    dumped = out.model_dump(mode="json")
    assert dumped["missing"] == ["missing"]
    assert dumped["results"] == {
        "a": {"found": True, "unchanged": False, "value": {"v": "a"}},
        "b": {"found": True, "unchanged": False, "value": {"v": "b"}},
    }


class _CH:
    """Records statements; answers the list reads with two rows."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None):
        self.calls.append((sql, params or {}))
        if "FROM loom.memory FINAL" in sql and "count()" not in sql:
            return [
                {
                    # the full loom.memory column set the recency path hydrates,
                    # plus the score path's preview / counter columns
                    "memory_id": "00000000-0000-0000-0000-000000000001",
                    "org": "o",
                    "namespace": "n",
                    "agent": "clickgap",
                    "user_id": "-",
                    "session_id": "-",
                    "memory_key": "lesson_1",
                    "memory_type": "semantic",
                    "confidence": 0.7,
                    "version": 1,
                    "pinned": 0,
                    "created_at": datetime(2026, 9, 1),
                    "updated_at": None,
                    "expires_at": None,
                    "valid_at": None,
                    "tombstoned_at": None,
                    "status": "active",
                    "run_id": "-",
                    "source_trace": "",
                    "tags": ["kind:false_positive"],
                    "entities": [],
                    "value": '"never flag X"',
                    "value_truncated": 0,
                    "verified_by": "",
                    "verified_at": None,
                    "verified_sha256": "",
                    "content_sha256": "",
                    "actor": "",
                    "source_class": "",
                    "evidence_count": 1,
                    "recall_count": 4,
                    "last_recalled_at": None,
                }
            ]
        if "(memory_id, version) IN {pairs:" in sql:
            # the recency page's fetch of the located row's preview
            return [
                {
                    "memory_id": "00000000-0000-0000-0000-000000000001",
                    "version": 1,
                    "value_preview": '"never flag X"',
                }
            ]
        return []

    async def query_one(self, sql: str, params: dict[str, Any] | None = None):
        self.calls.append((sql, params or {}))
        return {"n": 1}


# memory.list's tag predicate: both sides lowercased.
_ANY_CASE_TAGS = tag_where(TagFilter(("x",), "folded_any"), {})


@pytest.mark.asyncio
async def test_list_tags_filter_is_the_any_case_predicate_on_both_paths(monkeypatch) -> None:
    from server.memory.app import query as Q
    from server.memory.store import reads

    ch = _CH()
    monkeypatch.setattr(Q, "get_client", lambda: ch)
    monkeypatch.setattr(reads, "_default_client", lambda: ch)
    monkeypatch.setattr(Q, "_record_read_exposure", lambda *a, **k: None)
    monkeypatch.setattr(Q, "_cap_viewer_list_limit", lambda i: i)

    # recency path: list + count + today all carry the predicate
    await Q.handle_memory_list(
        MemoryListInput(
            org="o",
            namespace="n",
            agent="clickgap",
            prefix="lesson_",
            limit=40,
            tags=["kind:false_positive", "kind:maintainer_preference"],
            fields=["value", "tags"],
        )
    )
    recency = [(s, p) for s, p in ch.calls if "FROM loom.memory FINAL" in s]
    assert len(recency) == 3
    for sql, params in recency:
        assert _ANY_CASE_TAGS in sql
        assert params["tags"] == ["kind:false_positive", "kind:maintainer_preference"]
        assert "PREWHERE" not in sql

    # score path
    ch.calls.clear()
    out = await Q.handle_memory_list(
        MemoryListInput(
            org="o",
            namespace="n",
            agent="clickgap",
            sort_by="score",
            limit=10,
            tags=["kind:false_positive"],
            fields=["value"],
        )
    )
    score = [(s, p) for s, p in ch.calls if "FROM loom.memory FINAL" in s]
    assert len(score) == 2 and all(_ANY_CASE_TAGS in s for s, _ in score)
    dumped = out.model_dump(mode="json")
    assert dumped["entries"] == [
        {
            "memory_key": "lesson_1",
            "value": "never flag X",
            "sensitivity": "",
            "said_by": "",
            "stage": "",
        }
    ]

    # no tags, no fields: no predicate, the whole entry
    ch.calls.clear()
    out = await Q.handle_memory_list(
        MemoryListInput(org="o", namespace="n", agent="clickgap", limit=5)
    )
    assert all("hasAny" not in s for s, _ in ch.calls)
    assert (
        set(out.model_dump(mode="json")["entries"][0])
        == set(_MemoryListEntry.model_fields) - _NOT_ON_TODAYS_LIST
    )


# ------------------------------------------------------------- search defaults


def _hit(key: str) -> _MemorySearchHit:
    return _MemorySearchHit(
        memory_key=key,
        memory_type="semantic",
        content_excerpt="x" * 400,
        distance=0.2,
        similarity=0.8,
        explanation="dense leg, rank 1",
        score_components={"rank_score": 0.8, "similarity": 0.8},
    )


def _inp(**kw: Any) -> MemorySearchInput:
    return MemorySearchInput(org="o", namespace="n", query="q", **kw)


def test_large_k_unpinned_bodies_read_the_excerpt_tier(monkeypatch) -> None:
    from server.memory.app.search import request as S
    from server.settings import settings

    monkeypatch.setattr(settings, "memory_search_excerpt_bodies_k", 15)
    assert S._apply_large_k_body_default(_inp(top_k=30)).bodies == "excerpt"
    assert S._apply_large_k_body_default(_inp(top_k=16)).bodies == "excerpt"
    # at or below the threshold: untouched
    assert S._apply_large_k_body_default(_inp(top_k=15)).bodies == "full"
    assert S._apply_large_k_body_default(_inp(top_k=5)).bodies == "full"
    # the caller pinned a tier (full included): untouched at any k
    assert S._apply_large_k_body_default(_inp(top_k=30, bodies="full")).bodies == "full"
    assert S._apply_large_k_body_default(_inp(top_k=30, bodies="unit")).bodies == "unit"
    # applied once: the copy marks bodies as set
    once = S._apply_large_k_body_default(_inp(top_k=30))
    assert S._apply_large_k_body_default(once) is once
    # 0 = never
    monkeypatch.setattr(settings, "memory_search_excerpt_bodies_k", 0)
    assert S._apply_large_k_body_default(_inp(top_k=150)).bodies == "full"


def test_explanation_leaves_the_wire_above_k_unless_explain(monkeypatch) -> None:
    from server.memory.app.search import request as S
    from server.settings import settings

    monkeypatch.setattr(settings, "memory_search_excerpt_bodies_k", 15)

    def dumped(inp: MemorySearchInput) -> dict[str, Any]:
        hits = [_hit("a")]
        S.apply_explain_default(hits, inp)
        out = MemorySearchOutput(results=hits, embedding_model="m")
        return out.model_dump(mode="json")["results"][0]

    small = dumped(_inp(top_k=10))
    assert small["explanation"] == "dense leg, rank 1" and small["score_components"]
    large = dumped(_inp(top_k=30))
    assert "explanation" not in large and "score_components" not in large
    assert large["memory_key"] == "a" and large["rank_score"] == 0.0 or "rank_score" in large
    kept = dumped(_inp(top_k=30, explain=True))
    assert kept["explanation"] == "dense leg, rank 1"
    dropped_small = dumped(_inp(top_k=5, explain=False))
    assert "explanation" not in dropped_small
    # in-process readers keep the attribute
    hits = [_hit("a")]
    S.apply_explain_default(hits, _inp(top_k=30))
    assert hits[0].explanation == "dense leg, rank 1"


def test_wire_hit_without_elision_is_unchanged() -> None:
    d = _hit("a").model_dump(mode="json")
    assert d["explanation"] == "dense leg, rank 1" and "_elide" not in d


# ------------------------------------------------------------- ask


def test_ask_tags_ride_the_retrieval_leg_as_searchs_predicate() -> None:
    from server.memory.app.ask.handler import _body_kwargs, _tag_kwargs

    plain = MemoryAskInput(org="o", namespace="n", agent="a", query="q")
    assert _tag_kwargs(plain) == {}
    hard = MemoryAskInput(org="o", namespace="n", agent="a", query="q", tags=["subsystem:Storages"])
    assert _tag_kwargs(hard) == {"tags": ["subsystem:Storages"], "tags_soft": False}
    soft = MemoryAskInput(
        org="o",
        namespace="n",
        agent="a",
        query="q",
        tags=["subsystem:Storages"],
        tags_soft=True,
        tag_boost=0.5,
    )
    assert _tag_kwargs(soft) == {
        "tags": ["subsystem:Storages"],
        "tags_soft": True,
        "tag_boost": 0.5,
    }
    # the leg the ask builds accepts them
    MemorySearchInput(org="o", namespace="n", query="q", **_tag_kwargs(soft))
    # an ask never reads the excerpt tier: unset bodies pin "full" on the leg
    assert _body_kwargs(plain) == {"bodies": "full"}
    assert _body_kwargs(
        MemoryAskInput(org="o", namespace="n", agent="a", query="q", bodies="none")
    ) == {"bodies": "none"}


def test_context_pack_pins_full_bodies() -> None:
    import inspect

    from server.memory.app import context_pack as context

    assert 'bodies="full"' in inspect.getsource(context)


@pytest.mark.asyncio
async def test_undecided_only_reaches_every_list_path(monkeypatch) -> None:
    from server.memory.app import past_time_list
    from server.memory.app import query as Q
    from server.memory.domain import memory_stage
    from server.memory.store import reads

    ch = _CH()
    monkeypatch.setattr(Q, "get_client", lambda: ch)
    monkeypatch.setattr(reads, "_default_client", lambda: ch)
    monkeypatch.setattr(Q, "_record_read_exposure", lambda *a, **k: None)
    monkeypatch.setattr(Q, "_cap_viewer_list_limit", lambda i: i)

    def listing(**kw: Any) -> MemoryListInput:
        return MemoryListInput(org="o", namespace="n", agent="a", undecided_only=True, **kw)

    # the page read and both counts
    await Q.handle_memory_list(listing(limit=5))
    reads_ = [s for s, _ in ch.calls if "FROM loom.memory FINAL" in s]
    assert len(reads_) == 3 and all(memory_stage.UNDECIDED_SQL in s for s in reads_)
    # the hidden-keys count of a prefix read that finds nothing
    ch.calls.clear()
    monkeypatch.setattr(ch, "query_one", _no_rows_count(ch))
    await Q.handle_memory_list(listing(prefix="none_", limit=5))
    counts = [s for s, _ in ch.calls if "count()" in s]
    assert len(counts) == 3 and all(memory_stage.UNDECIDED_SQL in s for s in counts)
    # the score path
    ch.calls.clear()
    await Q.handle_memory_list(listing(sort_by="score", limit=5))
    score = [s for s, _ in ch.calls if "FROM loom.memory FINAL" in s]
    assert score and all(memory_stage.UNDECIDED_SQL in s for s in score)

    # a list at another time keeps the rows `row_stage` reads undecided
    assistant = ["source:claude-code", "source_role:assistant"]
    row = MemoryRow(
        org="o",
        namespace="n",
        agent="a",
        memory_key="idea",
        memory_type="preference",
        user_id="-",
        session_id="-",
        pinned=False,
        expires_at=None,
        value="Pin exact versions",
        confidence=1,
        version=1,
        created_at=datetime(2026, 9, 1),
        memory_id="11111111-1111-1111-1111-111111111111",
        tags=assistant,
    )
    assert past_time_list._matches(listing(), None, row)
    assert not past_time_list._matches(listing(), None, row.model_copy(update={"pinned": True}))
    assert past_time_list._cursor_scope(listing()) != past_time_list._cursor_scope(
        listing().model_copy(update={"undecided_only": False})
    )


def test_a_list_without_undecided_only_binds_its_cursor_as_before() -> None:
    """Fails when a past-time list that does not set `undecided_only` digests its filters
    otherwise than a build without the field: during a rolling upgrade its cursor would
    then be refused by the other build. Setting the flag changes the digest."""
    import hashlib

    from server.memory.app import past_time_list

    before = {
        "prefix": "",
        "memory_type": "",
        "tags": [],
        "tags_every": False,
        "source_trace": "",
        "pinned_only": False,
        "conflicted_only": False,
        "include_duplicates": False,
        "include_superseded": False,
        "include_proposed": False,
        "stated_dates_only": False,
    }
    digest = hashlib.sha256(
        json.dumps(before, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    request = MemoryListInput(org="o", namespace="n", agent="a", as_of=datetime(2026, 9, 1))
    assert past_time_list._cursor_scope(request)[-1] == digest
    flagged = request.model_copy(update={"undecided_only": True})
    assert past_time_list._cursor_scope(flagged)[-1] != digest


def _no_rows_count(ch: Any) -> Any:
    async def query_one(sql: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        ch.calls.append((sql, params or {}))
        return {"n": 0}

    return query_one
