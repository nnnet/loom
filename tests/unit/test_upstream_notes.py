"""Upstream notes on the rows a read serves (`server.memory.app.upstream`) and on a search
page (`search.output.flag_upstream`): the reads behind them, what an unread or lagging
history answers, and the rank-down."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.app import upstream
from server.memory.domain import code_change
from server.memory.domain.upstream import Edge, Version
from server.memory.store import operator_edges, upstream_reads

pytestmark = pytest.mark.upstream_edges

T0 = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)
NS = "team"
DEP = upstream.RowRef(NS, "a", "-", "-", "decisions/db")


def ver(key: str, mid: str, minutes: float, sha: str, *, agent: str = "a", **kw: Any) -> Version:
    stamp = T0 + timedelta(minutes=minutes)
    return Version(
        memory_key=key,
        memory_id=mid,
        agent=agent,
        user_id="-",
        session_id="-",
        version=int(stamp.timestamp() * 1e9),
        stamped_at=stamp,
        content_sha256=sha,
        actor=kw.pop("actor", f"human:{agent}"),
        **kw,
    )


class Store:
    """The edges and versions one namespace holds, read as the store reads them."""

    def __init__(self) -> None:
        self.edges = [Edge("decisions/db", "assumption/pg", "depends_on", T0)]
        self.versions = [
            ver("decisions/db", "dep", -10, "d1"),
            ver("assumption/pg", "up", -20, "u1"),
            ver("assumption/pg", "up", 5, "u2"),
        ]
        self.heads: dict[Any, tuple[str, int]] = {}
        self.texts: dict[Any, str] = {}
        self.ladder_reads = 0
        self.delay = 0.0

    async def counted_edges(self, org: str, namespace: str, keys: list[str], **_: Any):
        await asyncio.sleep(self.delay)
        return [e for e in self.edges if e.from_key in keys]

    async def ladder_versions(self, org: str, namespace: str, keys: list[str], **_: Any):
        self.ladder_reads += 1
        found = {k: [v for v in self.versions if v.memory_key == k] for k in keys}
        return found, set()

    async def pg_head_versions(self, *_: Any, **__: Any):
        return self.heads

    async def version_rows(self, org: str, namespace: str, refs: list[Any], **_: Any):
        class Row:
            def __init__(self, text: str) -> None:
                self.value_text = text

        return {ref: Row(self.texts.get(ref, f'"text of {ref[1]}"')) for ref in refs}


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> Store:
    s = Store()
    monkeypatch.setattr(operator_edges, "counted_edges", s.counted_edges)
    monkeypatch.setattr(upstream_reads, "ladder_versions", s.ladder_versions)
    monkeypatch.setattr(upstream_reads, "pg_head_versions", s.pg_head_versions)
    monkeypatch.setattr(upstream, "version_rows", s.version_rows)
    return s


@pytest.fixture
def degraded(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, str]]:
    notes: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        upstream.degradations,
        "partial",
        lambda op, effect, reason="": notes.append((op, effect, str(reason))),
    )
    return notes


async def test_a_revised_upstream_is_listed(store: Store, degraded: list) -> None:
    found = await upstream.notes_for_rows("o", [DEP], scope=WHOLE_NAMESPACE, with_others=True)
    notes = found[DEP]
    assert notes.state == "changed"
    entries, more = upstream.change_entries(notes, NS)
    assert more == 0 and len(entries) == 1
    entry = entries[0].model_dump(mode="json")
    assert entry["key"] == "assumption/pg" and entry["change"] == "revised"
    assert entry["changed_by"] == "human:a" and entry["version_then"] is not None
    # The call that settles the note re-affirms this edge; the row was revised in place.
    assert entry["keep_call"] == {
        "op": "memory.link",
        "arguments": {
            "namespace": NS,
            "from_key": "decisions/db",
            "to_key": "assumption/pg",
            "relation": "depends_on",
            "reaffirm": True,
            "successor_key": None,
        },
    }
    flag = upstream.upstream_flag(notes)
    assert flag is not None and (flag.key, flag.change, flag.more) == (
        "assumption/pg",
        "revised",
        0,
    )
    assert degraded == []


async def test_a_row_with_no_watched_edge_costs_one_read(store: Store) -> None:
    store.edges = [Edge("decisions/db", "assumption/pg", "related_to", T0)]
    assert await upstream.notes_for_rows("o", [DEP], scope=WHOLE_NAMESPACE) == {}
    assert store.ladder_reads == 0


async def test_a_whitespace_edit_reads_the_texts_and_settles(store: Store) -> None:
    old, new = store.versions[1], store.versions[2]
    store.texts = {
        ((old.agent, "-", "-", old.memory_key), old.version): '"Rows lock."',
        ((new.agent, "-", "-", new.memory_key), new.version): '"Rows\\n lock."',
    }
    found = await upstream.notes_for_rows("o", [DEP], scope=WHOLE_NAMESPACE)
    assert found[DEP].state == "unchanged" and found[DEP].notes == ()


async def test_an_outrun_read_answers_unknown_and_says_so(store: Store, degraded: list) -> None:
    store.delay = 0.05
    found = await upstream.notes_for_rows("o", [DEP], scope=WHOLE_NAMESPACE, slice_s=0.01)
    assert found[DEP].state == "unknown"
    assert [(op, effect) for op, effect, _ in degraded] == [
        ("memory.search", "upstream_unavailable")
    ]


async def test_the_slice_scales_with_the_latency_multiplier(
    store: Store, degraded: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A deployment that scales its op budgets for a ClickHouse across a WAN scales the
    # slice too: the read that outran 10 ms ends inside 10 ms times 20.
    monkeypatch.setattr(upstream.settings, "latency_budget_multiplier", 20.0)
    store.delay = 0.05
    found = await upstream.notes_for_rows("o", [DEP], scope=WHOLE_NAMESPACE, slice_s=0.01)
    assert found[DEP].state == "changed" and degraded == []


def _publication(monkeypatch: pytest.MonkeyPatch, published: Any) -> list[tuple]:
    """The waits for a namespace's writes to reach ClickHouse; each runs `published`."""
    from server.memory.app.search import pg_validation

    waits: list[tuple] = []

    async def admit(org: str, namespaces: list[str], owed: int, *, stamps: bool) -> bool:
        waits.append((org, namespaces, owed, stamps))
        published()
        return True

    monkeypatch.setattr(pg_validation, "admit", admit)
    return waits


async def test_a_lagging_history_is_read_again_once_published(
    store: Store, degraded: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The Postgres head is a revision the ClickHouse history does not hold yet: the notes
    # wait for the namespace's writes, then name it.
    from server.memory.store import pg_memory

    revised = ver("assumption/pg", "up", 6, "u3")
    store.heads = {("a", "-", "-", "assumption/pg"): ("up", revised.version)}
    waits = _publication(monkeypatch, lambda: store.versions.append(revised))
    found = await upstream.notes_for_rows("o", [DEP], scope=WHOLE_NAMESPACE)
    assert found[DEP].state == "changed"
    assert [c.row.content_sha256 for n in found[DEP].notes for c in n.changes] == ["u3"]
    assert waits == [("o", [NS], pg_memory.MEMORY_ROW, False)]
    assert store.ladder_reads == 2 and degraded == []


async def test_a_history_lagging_past_the_wait_answers_unknown(
    store: Store, degraded: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app.pg_admission import ProjectionBehindError

    store.heads = {("a", "-", "-", "assumption/pg"): ("up", 1)}

    def behind() -> None:
        raise ProjectionBehindError("earlier writes have not reached search yet")

    waits = _publication(monkeypatch, behind)
    found = await upstream.notes_for_rows("o", [DEP], scope=WHOLE_NAMESPACE)
    assert found[DEP].state == "unknown" and len(waits) == 1
    assert [(effect, reason) for _, effect, reason in degraded] == [
        ("upstream_unavailable", "projection_lag")
    ]


async def test_a_failed_read_and_a_lagging_namespace_write_one_note(
    store: Store, degraded: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the handler of a failed read and the code after it each write a note, or
    when the note drops the failure or a namespace's own reason: a read that ends in the
    handler names both in one `upstream_unavailable` note and raises nothing."""
    store.heads = {("a", "-", "-", "assumption/pg"): ("up", 1)}
    other = upstream.RowRef("other", "a", "-", "-", "decisions/db")
    read = upstream._namespace_notes
    lagged = asyncio.Event()

    async def namespace_notes(org: str, namespace: str, *rest: Any) -> Any:
        if namespace == "other":
            await lagged.wait()
            raise RuntimeError("the statement failed")
        found = await read(org, namespace, *rest)
        lagged.set()
        return found

    monkeypatch.setattr(upstream, "_namespace_notes", namespace_notes)
    found = await upstream.notes_for_rows("o", [DEP, other], scope=WHOLE_NAMESPACE, slice_s=5.0)
    assert found[DEP].state == "unknown" and found[other].state == "unknown"
    assert degraded == [("memory.search", "upstream_unavailable", "RuntimeError, projection_lag")]


def _edge_row(to_key: str) -> dict[str, Any]:
    """A `memory.link` row from the decision, as the handler builds it."""
    return {
        "org": "o",
        "namespace": NS,
        "from_key": "decisions/db",
        "to_key": to_key,
        "relation": "depends_on",
        "label": "",
        "explanation": "the lock order rests on it",
        "evidence": [],
        "confidence": 1.0,
        "weight": 1.0,
        "author": "ana",
        "run_id": "-",
        "created_at": T0.replace(tzinfo=None),
        "tombstoned_at": None,
    }


async def test_a_key_the_history_has_not_caught_up_with_is_written_and_live(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Under the Postgres authority a first write answers at its commit, before its
    # ClickHouse flush. Fails when the link that follows at once calls the key unknown,
    # or a re-point removes the edge to a row that is live.
    from server.memory.app import upstream_settle
    from server.memory.domain.upstream import Successor

    stored: list[dict[str, Any]] = []

    async def watched_edge_rows(*_: Any, **__: Any) -> list[dict[str, Any]]:
        return stored

    monkeypatch.setattr(operator_edges, "watched_edge_rows", watched_edge_rows)
    store.heads = {("a", "-", "-", "assumption/new"): ("new", 1)}
    plan = await upstream_settle.plan_link(
        _edge_row("assumption/new"), reaffirm=False, successor_key=None
    )
    assert not plan.upstream_unknown and plan.upstream_not_live == []

    # The row the decision rested on was replaced at another key, and another writer's
    # row at the old key is committed but not flushed yet.
    replaced = replace(store.versions[2], version=store.versions[2].version + 1)
    store.versions.append(replace(replaced, status="superseded", superseded_by="s2"))
    store.heads = {("b", "-", "-", "assumption/pg"): ("up-b", 1)}
    stored.append(_edge_row("assumption/pg"))

    async def successor_chains(*_: Any, **__: Any) -> dict[str, Any]:
        return {"s2": (Successor("assumption/pg-v2", "s2", "a", "-", "-"), "human:a")}

    monkeypatch.setattr(upstream, "successor_chains", successor_chains)
    plan = await upstream_settle.plan_link(
        _edge_row("assumption/pg"), reaffirm=True, successor_key="assumption/pg-v2"
    )
    assert plan.kept_old_edge is not None and plan.kept_old_edge.reason == "live_rows_remain"
    assert [(w["to_key"], w["tombstoned_at"]) for w in plan.writes] == [
        ("assumption/pg-v2", None),
        ("assumption/pg", None),
    ]


async def test_other_writers_rows_at_the_key_are_counted(store: Store) -> None:
    store.versions.append(ver("decisions/db", "dep-b", -10, "d1", agent="b"))
    found = await upstream.notes_for_rows("o", [DEP], scope=WHOLE_NAMESPACE, with_others=True)
    assert found[DEP].others == {("assumption/pg", "depends_on"): 1}
    entries, _ = upstream.change_entries(found[DEP], NS)
    assert entries[0].also_settles_other_writers == 1


# --- search ------------------------------------------------------------------------------


def _hit(key: str, score: float, **kw: Any) -> Any:
    from server.memory.api.models_search import _MemorySearchHit

    hit = _MemorySearchHit(
        memory_key=key,
        memory_type="semantic",
        content_excerpt="x",
        distance=0.0,
        similarity=1.0,
        namespace=NS,
        **kw,
    )
    hit._row_identity = ("a", "-", "-")
    hit.rank_score = score
    return hit


def _search() -> Any:
    from server.memory.api.models_search import MemorySearchInput

    return MemorySearchInput(org="o", namespace=NS, query="q")


async def test_a_flagged_hit_moves_down_and_a_held_one_stays(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app.search import output

    monkeypatch.setattr(output, "request_scope", lambda: WHOLE_NAMESPACE)
    hits = [_hit("decisions/db", 0.05)] + [_hit(f"other/{i}", 0.04 - 0.01 * i) for i in range(4)]
    await output.flag_upstream(_search(), hits, move=True)
    flagged = hits[0]
    assert flagged.upstream_changed is True and flagged._upstream_flag == "changed"
    wire = flagged.model_dump(mode="json")
    assert wire["upstream_change"]["key"] == "assumption/pg"
    assert "upstream_changed" not in hits[1].model_dump(mode="json")
    out = code_change.rank_down(hits, 3)
    assert [h.memory_key for h in out][3] == "decisions/db"
    assert out[3].score_components["upstream_changed_places"] == -3.0
    assert "code_changed_places" not in out[3].score_components
    # a parked page only flags
    parked = [_hit("decisions/db", 0.05)]
    await output.flag_upstream(_search(), parked, move=False)
    assert parked[0].upstream_changed is True and parked[0]._upstream_ranked_down is False
    # a row a person holds (pinned, locked or verified) keeps its place
    store.versions[0] = replace(store.versions[0], held=True)
    held = [_hit("decisions/db", 0.05)]
    await output.flag_upstream(_search(), held, move=True)
    assert held[0].upstream_changed is True and held[0]._upstream_ranked_down is False


async def test_a_read_for_another_time_carries_no_note(store: Store) -> None:
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app.search import output

    hits = [_hit("decisions/db", 0.05)]
    past = MemorySearchInput(org="o", namespace=NS, query="q", as_of="2026-03-01T00:00:00Z")
    await output.flag_upstream(past, hits, move=True)
    assert hits[0].upstream_changed is None and hits[0]._upstream_flag == "not_applicable"
