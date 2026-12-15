"""The release leg's run of an erasure's waiting documents (`hold_waits.run_released`),
against fakes: a released document runs its erasure's runner and its row is made `done`
with one audit row, a document a hold still covers is not run, a runner's ReleaseLeft or
failure leaves rows waiting, the index is rebuilt once per call, a stop leaves later pages
waiting, and done rows past 90 days are deleted with every version at or below the `done`
one."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import datetime
from typing import Any

import pytest

from server.erasure.app import hold_waits
from server.erasure.domain.held_scope import FilterOverflow
from server.erasure.store import hold_waits as store
from server.knowledge.domain.legal_holds import HeldSet
from server.workers import pass_context

ORG, NS = "acme", "legal"
E1, E2 = "00000000-0000-0000-0000-0000000000e1", "00000000-0000-0000-0000-0000000000e2"


def _row(uri: str, erasure_id: str = E1, *, scope_type: str = "test", name: str = "") -> dict:
    return {
        "org": ORG,
        "namespace": NS,
        "erasure_id": erasure_id,
        "source_uri": uri,
        "source_name": name,
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "scope_type": scope_type,
        "reference": "",
        "hold_ids": [1],
        "turns": 0,
        "suppression_entry": "",
        "state": "waiting",
        "created_at": datetime(2026, 1, 2),
        "finished_at": None,
        "version": 100,
    }


class World:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.held = HeldSet(sources={}, docs={})
        self.written: list[dict[str, Any]] = []
        self.audits: list[dict[str, Any]] = []
        self.runs: list[tuple[str, list[str]]] = []
        self.finished: list[list[str]] = []
        self.rebuilds: list[str] = []
        self.vectors_left: dict[str, int] = {}
        self.expired: dict[tuple[str, str], int] = {}
        self.deleted: list[dict[tuple[str, str], int]] = []
        self.behaviour: Any = None  # what the runner does: None, an exception, or a callable


@pytest.fixture
def w(monkeypatch: pytest.MonkeyPatch) -> World:
    world = World()

    async def held_set(_org: str, _ns: str) -> HeldSet:
        return world.held

    async def free_rows(_org: str, _ns: str, _limit: int) -> list[dict[str, Any]]:
        return [dict(r) for r in world.rows]

    async def write(rows: Sequence[dict[str, Any]], **_k: Any) -> None:
        world.written.extend(rows)

    async def emit(event: str, **kw: Any) -> None:
        world.audits.append({"event": event, **kw})

    async def expired(_org: str, _ns: str, **_k: Any) -> dict[tuple[str, str], int]:
        return dict(world.expired)

    async def delete_done(_org: str, _ns: str, done: Any, **_k: Any) -> int:
        world.deleted.append(dict(done))
        return len(done)

    async def run(
        org: str, namespace: str, docs: Sequence[str], *, erasure_id: str, rows: Any
    ) -> None:
        world.runs.append((erasure_id, list(docs)))
        b = world.behaviour
        if isinstance(b, BaseException):
            raise b
        if callable(b):
            b(docs)

    async def finished(_org: str, ids: Sequence[str]) -> None:
        world.finished.append(list(ids))

    async def rebuild(_org: str, names: Sequence[str], **_k: Any) -> int:
        world.rebuilds.extend(names)
        return 1

    async def vectors_left(_org: str, _ns: str, uris: Sequence[str], **_k: Any) -> dict:
        return {u: world.vectors_left.get(u, 0) for u in uris}

    from server.erasure.app import saga_steps

    monkeypatch.setattr(hold_waits.legal_holds, "held_set", held_set)
    monkeypatch.setattr(store, "free_waiting_rows", free_rows)
    monkeypatch.setattr(store, "write", write)
    monkeypatch.setattr(store, "expired_done_keys", expired)
    monkeypatch.setattr(store, "delete_done", delete_done)
    monkeypatch.setattr(store, "released_vectors_left", vectors_left)
    monkeypatch.setattr(hold_waits.audit, "emit", emit)
    monkeypatch.setattr(saga_steps, "rebuild_document_index", rebuild)
    monkeypatch.setitem(
        hold_waits.RELEASE_RUNNERS, "test", hold_waits.ReleaseRunner(run=run, finished=finished)
    )
    return world


def _run(**kw: Any) -> int:
    return asyncio.run(hold_waits.run_released(ORG, NS, **kw))


def test_a_released_document_runs_and_is_made_done(w: World) -> None:
    w.rows = [_row("doc://a"), _row("doc://b"), _row("doc://c", E2)]
    assert _run() == 3
    assert w.runs == [(E1, ["doc://a", "doc://b"]), (E2, ["doc://c"])]
    assert all(r["state"] == "done" and r["finished_at"] is not None for r in w.written)
    assert {r["version"] for r in w.written} == {101}  # a wait recorded since outranks it
    assert [a["event"] for a in w.audits] == ["erasure.hold_wait.finished"] * 3
    subject = w.audits[0]["subject"]
    assert set(subject) == {"erasure_id", "address_sha256", "scope_type"}
    assert "doc://a" not in str(subject)
    assert w.finished == [[E1, E2]]


def test_a_document_a_hold_still_covers_is_not_run(w: World) -> None:
    w.rows = [_row("doc://a", name="planning"), _row("doc://b")]
    w.held = HeldSet(sources={"planning": (2,)}, docs={"doc://b": (3,)})
    assert _run() == 0
    assert w.runs == [] and w.written == [] and w.finished == []


def test_a_document_the_runner_left_stays_waiting(w: World) -> None:
    w.rows = [_row("doc://a"), _row("doc://b")]
    w.behaviour = hold_waits.ReleaseLeft(["doc://b"])
    assert _run() == 1
    assert [r["source_uri"] for r in w.written] == ["doc://a"]


def test_a_failing_runner_leaves_every_row_of_the_call_waiting(w: World) -> None:
    w.rows = [_row("doc://a"), _row("doc://b")]
    w.behaviour = RuntimeError("boom")
    assert _run() == 0
    assert w.written == [] and w.audits == [] and w.finished == []


def test_a_scope_type_without_a_runner_waits(w: World) -> None:
    w.rows = [_row("doc://a", scope_type="speaker")]
    assert _run() == 0 and w.runs == [] and w.written == []


def test_the_index_is_rebuilt_once_and_a_document_with_vectors_left_waits(w: World) -> None:
    w.rows = [_row("doc://a"), _row("doc://b", E2)]
    w.behaviour = lambda _docs: hold_waits.note_index_due(NS)
    w.vectors_left = {"doc://b": 2}
    assert _run() == 1
    assert w.rebuilds == [NS]
    assert [r["source_uri"] for r in w.written] == ["doc://a"]


def test_a_failed_rebuild_leaves_every_document_waiting(
    w: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.erasure.app import saga_steps

    async def fails(*_a: Any, **_k: Any) -> int:
        raise RuntimeError("rebuild")

    monkeypatch.setattr(saga_steps, "rebuild_document_index", fails)
    w.rows = [_row("doc://a")]
    w.behaviour = lambda _docs: hold_waits.note_index_due(NS)
    assert _run() == 0 and w.written == []


def test_no_rebuild_when_no_released_document_had_vectors(w: World) -> None:
    w.rows = [_row("doc://a")]
    assert _run() == 1 and w.rebuilds == []


def test_a_stop_before_a_page_leaves_it_waiting_and_keeps_what_finished(
    w: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(hold_waits, "RELEASE_PAGE", 1)
    w.rows = [_row("doc://a"), _row("doc://b")]
    calls = {"n": 0}

    def check_stop() -> None:
        calls["n"] += 1
        if calls["n"] > 1:
            raise pass_context.PassStopped

    monkeypatch.setattr(pass_context, "check_stop", check_stop)
    with pytest.raises(pass_context.PassStopped):
        _run()
    assert w.runs == [(E1, ["doc://a"])]
    assert [r["source_uri"] for r in w.written] == ["doc://a"]


def test_a_stop_marks_done_only_what_needs_no_rebuild_and_rebuilds_nothing(
    w: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pages finished before the stop: one whose runner asked for an index rebuild waits
    for the next pass, which rebuilds; the other is done. Nothing is rebuilt or deleted
    after the stop."""
    monkeypatch.setattr(hold_waits, "RELEASE_PAGE", 1)
    w.rows = [_row("doc://a"), _row("doc://b"), _row("doc://c")]
    w.expired = {(E1, "doc://old"): 7}
    w.behaviour = lambda docs: hold_waits.note_index_due(NS) if docs == ["doc://a"] else None
    calls = {"n": 0}

    def check_stop() -> None:
        calls["n"] += 1
        if calls["n"] > 2:
            raise pass_context.PassStopped

    monkeypatch.setattr(pass_context, "check_stop", check_stop)
    with pytest.raises(pass_context.PassStopped):
        _run()
    assert [d for _, d in w.runs] == [["doc://a"], ["doc://b"]]
    assert [r["source_uri"] for r in w.written] == ["doc://b"]
    assert w.rebuilds == [] and w.deleted == []


def test_a_page_past_one_filter_runs_as_halves_until_every_document_finishes(
    w: World,
) -> None:
    w.rows = [_row(f"doc://{i}") for i in range(5)]

    def overflows(docs: Sequence[str]) -> None:
        if len(docs) > 2:
            raise FilterOverflow(f"{len(docs)} documents")

    w.behaviour = overflows
    assert _run() == 5
    assert [len(d) for _, d in w.runs] == [5, 2, 3, 1, 2]
    assert sorted(r["source_uri"] for r in w.written) == [f"doc://{i}" for i in range(5)]


def test_a_document_that_overflows_alone_waits_and_the_others_finish(w: World) -> None:
    w.rows = [_row("doc://a"), _row("doc://huge"), _row("doc://c")]

    def overflows(docs: Sequence[str]) -> None:
        if "doc://huge" in docs:
            raise FilterOverflow("one document")

    w.behaviour = overflows
    assert _run() == 2
    assert sorted(r["source_uri"] for r in w.written) == ["doc://a", "doc://c"]


def test_a_runner_reads_its_keys_before_any_step_and_runs_under_their_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The include filter is read before the first step deletes anything, every document
    step runs under it as a release step, and the residue is counted after them."""
    from server.erasure.app import saga_steps
    from server.erasure.domain.held_scope import DocFilter
    from server.erasure.store import census, mutations, steps_held

    order: list[str] = []
    f = DocFilter(mode="include", doc_keys=((1,),), docs=((NS, "doc://a"),))

    async def release_keys(*_a: Any, **_k: Any) -> steps_held.ReleaseKeys:
        order.append("keys")
        return steps_held.ReleaseKeys(filter=f)

    async def no_vectors(*_a: Any, **_k: Any) -> bool:
        return False

    def step(name: str) -> Any:
        async def run(_org: str, _scope: Any) -> int:
            saga, at = mutations.current_saga()
            assert mutations.current_doc_filter() == f and saga == E1
            order.append(at)
            return 0

        return run

    async def residue(*_a: Any, **_k: Any) -> dict[str, int]:
        order.append("residue")
        return {"doc://a": 0}

    steps = [(n, step(n)) for n in ("chunks.supersede", "memory.delete", "chunk_vectors.drop")]
    monkeypatch.setattr(steps_held, "release_keys", release_keys)
    monkeypatch.setattr(steps_held, "released_have_vectors", no_vectors)
    monkeypatch.setattr(saga_steps, "authority_steps", lambda _steps: steps)
    monkeypatch.setattr(census, "document_residue", residue)
    asyncio.run(hold_waits._run_namespace_docs(ORG, NS, ["doc://a"], erasure_id=E1, rows=[]))
    assert order == ["keys", "release:chunks.supersede", "residue"]


def test_a_stop_at_already_passed_runs_nothing(w: World) -> None:
    w.rows = [_row("doc://a")]
    assert _run(stop_at=0.0) == 0 and w.runs == []


def test_done_rows_past_the_kept_days_are_deleted(w: World) -> None:
    w.expired = {(E1, "doc://old"): 7}
    _run()
    assert w.deleted == [{(E1, "doc://old"): 7}]


def test_the_runners_are_frozen_and_load_their_modules_first() -> None:
    runner = hold_waits.RELEASE_RUNNERS["namespace"]
    with pytest.raises(AttributeError):
        runner.run = None  # type: ignore[misc]
    assert {"namespace", "namespace_list", "user_id"} <= set(hold_waits.RELEASE_RUNNERS)


# ---- the store's statements ----


class _CH:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.reads: list[tuple[str, dict[str, Any]]] = []
        self.executed: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        if "system.mutations" in sql:
            return [{"mutation_id": "m", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}]
        self.reads.append((sql, params or {}))
        return self.rows

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, int]:
        return {"n": len(self.rows)}

    async def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
        self.executed.append((sql, params or {}))


def test_delete_done_takes_the_done_version_and_older_ones_only() -> None:
    ch = _CH(
        [
            {"erasure_id": E1, "source_uri": "doc://a", "version": 5},  # an older waiting
            {"erasure_id": E1, "source_uri": "doc://a", "version": 7},  # the done one
            {"erasure_id": E1, "source_uri": "doc://a", "version": 9},  # reopened since
        ]
    )
    n = asyncio.run(store.delete_done(ORG, NS, {(E1, "doc://a"): 7}, ch=ch))  # type: ignore[arg-type]
    assert n == 2
    (sql, params) = ch.executed[0]
    assert "(erasure_id, source_uri, version) IN {rows:Array(Tuple(UUID, String, UInt64))}" in sql
    assert params["rows"] == [(E1, "doc://a", 5), (E1, "doc://a", 7)]
    assert "FINAL" not in ch.reads[0][0]


def test_the_free_rows_read_leaves_out_what_a_hold_covers() -> None:
    from server.knowledge.domain.legal_holds import covered_sql

    ch = _CH([])
    asyncio.run(store.free_waiting_rows(ORG, NS, 10, ch=ch))  # type: ignore[arg-type]
    ((sql, params),) = ch.reads
    assert f"NOT {covered_sql()}" in sql and params["held_ns"] == [NS]


@pytest.mark.legal_holds  # the store's own read, which the unit fakes stub
def test_discovery_reads_no_final_and_pages_by_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(store, "WAIT_KEYS_PAGE", 2)
    pages = [
        [{"org": "a", "namespace": "x", "v": 1}, {"org": "a", "namespace": "y", "v": 2}],
        [{"org": "b", "namespace": "x", "v": 3}],
    ]
    seen: list[dict[str, Any]] = []

    class Paged:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[Any]:
            assert "FINAL" not in sql
            seen.append(params)
            return pages[len(seen) - 1]

    out = asyncio.run(store.waiting_versions(days=90, ch=Paged()))  # type: ignore[arg-type]
    assert out == {("a", "x"): 1, ("a", "y"): 2, ("b", "x"): 3}
    assert [(p["a_org"], p["a_ns"]) for p in seen] == [("", ""), ("a", "y")]
