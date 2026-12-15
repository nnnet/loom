"""A single-fact write pays for its own rows, not its side effects.

- memory.set's entity-graph projection runs beside the response (canonical
  read + insert + edge inserts, off the serial tail); supersession and the
  audit row share one round trip.
- memory.update embeds value and key in one round trip, commits memory before search
  publication, and a clear verdict drops the old value's stale mark.
- The HTTP transport's post-handler rows (budget violation, op audit,
  idempotency replay) are written concurrently.
"""

from __future__ import annotations

import asyncio
import dataclasses
from typing import Any

import pytest

from server.memory.app import after_write
from server.memory.app import set_commit as set_commit
from server.memory.app import update as update_mod
from server.memory.domain.conflicts import ConflictResult
from tests.unit.test_memory_update_conflict import _ID_A, _input, _row, wired  # noqa: F401

# The real projection, before a fixture replaces it.
_PROJECT_FAIL_OPEN = set_commit._project_set_entities_fail_open

# ---- after_write -------------------------------------------------------------


@pytest.mark.asyncio
async def test_after_write_runs_beside_the_caller_and_drains() -> None:
    gate = asyncio.Event()
    done: list[str] = []

    async def _side_effect() -> None:
        await gate.wait()
        done.append("landed")

    after_write.schedule(_side_effect(), name="t")
    assert after_write.pending() == 1 and done == []  # the caller did not wait
    gate.set()
    assert await after_write.drain(timeout_s=1.0) == 1
    assert done == ["landed"] and after_write.pending() == 0


def test_after_write_without_a_loop_closes_the_coroutine() -> None:
    async def _never() -> None:  # pragma: no cover — closed, never run
        raise AssertionError

    assert after_write.schedule(_never(), name="t") is None


# ---- memory.set post-insert ------------------------------------------------------


@pytest.fixture
def post_insert(monkeypatch: pytest.MonkeyPatch):
    from server.memory.app import key_supersession as ks
    from server.observability import audit

    seen: dict[str, Any] = {"order": [], "scheduled": []}
    gate = asyncio.Event()

    async def _project(inp: Any, **kw: Any) -> None:
        seen["project_kw"] = kw
        await gate.wait()  # a slow projection: would block an awaited tail
        seen["order"].append("entities")

    async def _supersede(**_: Any) -> int:
        seen["order"].append("supersede")
        return 0

    async def _emit(**kw: Any) -> None:
        seen["order"].append("audit")
        seen["audit"] = kw
        await asyncio.sleep(0.01)

    async def _begin(org: str, namespace: str, **_: Any) -> str:
        # Inside the tail: the audit row is being written beside it.
        seen["order"].append("begin")
        seen["begin_beside_audit"] = "audit" in seen["order"]
        return "tok"

    async def _end(*_: Any, **__: Any) -> None:
        seen["order"].append("end")

    async def _note_writes(*_: Any, **__: Any) -> None:
        seen["order"].append("write")

    real_schedule = after_write.schedule

    def _schedule(coro: Any, *, name: str, scope: Any = None) -> Any:
        seen["scheduled"].append(name)
        seen["scope"] = scope
        return real_schedule(coro, name=name, scope=scope)

    monkeypatch.setattr(set_commit, "_project_set_entities_fail_open", _project)
    monkeypatch.setattr(ks, "supersede_same_key_rows", _supersede)
    monkeypatch.setattr(audit, "emit", _emit)
    monkeypatch.setattr(audit, "emit_strict", _emit)
    monkeypatch.setattr(after_write, "schedule", _schedule)
    from server.memory.store import graph_projections

    monkeypatch.setattr(graph_projections, "begin", _begin)
    monkeypatch.setattr(graph_projections, "end", _end)
    monkeypatch.setattr(graph_projections, "note_writes", _note_writes)
    monkeypatch.setattr(graph_projections, "_default_client", lambda: None)
    return seen, gate


def _set_input(value: str = "Alice deploys Project Phoenix on Tuesday") -> Any:
    from server.memory.api.models_crud import MemorySetInput

    return MemorySetInput(org="o", namespace="n", agent="a", memory_key="deploy_day", value=value)


async def _post_insert(
    value: str = "Alice deploys Project Phoenix on Tuesday", revised: bool = False
) -> None:
    w = set_commit._SetWrite(
        input=_set_input(value),
        version=1,
        retyped_from="",
        existing=None,
        expires_at=None,
        memory_id="m1",
        new_sha="sha",
        source_class="asserted",
        writer_actor="u",
        had_existing_row=revised,
    )
    await set_commit._set_post_insert(
        w,
        ch=object(),
        cfg=type("Cfg", (), {"policy": "newest_wins"})(),
        verdict="clear",
        project=True,
    )


@pytest.mark.asyncio
async def test_a_revision_waits_for_its_entity_projection(post_insert) -> None:
    # The close of what the revision dropped runs next: the new value's edge links must
    # be in by then.
    seen, gate = post_insert
    gate.set()
    await asyncio.wait_for(_post_insert(revised=True), timeout=1.0)
    assert seen["scheduled"] == [] and "entities" in seen["order"]
    # Its edges are readable once it returns, as the projection beside a response's are.
    assert seen["project_kw"]["wait_visible"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("revised", [True, False])
async def test_a_plain_insert_projects_its_edges_as_an_embedded_write_does(
    post_insert, monkeypatch, revised
) -> None:
    # A type that is not embedded writes through the plain insert. Its edges are flushed
    # and fenced on its value as `_set_post_insert` writes them: a revision awaits them
    # (it closes what it dropped right after), a first write leaves them beside the response.
    import server.memory.store as memory_repo
    from server.memory.api.models_crud import MemorySetInput

    seen, gate = post_insert

    async def _nothing(*_: Any, **__: Any) -> None:
        if on_inserted := __.get("on_inserted"):
            on_inserted()
        return None

    monkeypatch.setattr(set_commit, "insert_memory_versions", _nothing)
    monkeypatch.setattr(set_commit, "project_stated_relations", _nothing)
    monkeypatch.setattr(memory_repo, "tombstone_vectors_of", _nothing)
    w = set_commit._SetWrite(
        input=MemorySetInput(
            org="o", namespace="n", agent="a", memory_key="k", value="Alice works with Bob"
        ),
        version=2,
        retyped_from="",
        existing=None,
        expires_at=None,
        new_sha="sha",
        memory_row={"version": 2},
        memory_id="m1",
        had_existing_row=revised,
    )
    if revised:
        gate.set()
    await asyncio.wait_for(set_commit._set_plain_insert(w, object()), timeout=1.0)
    assert seen["scheduled"] == ([] if revised else ["loom-set-entities"])
    gate.set()
    await after_write.drain(timeout_s=1.0)
    assert seen["project_kw"]["wait_visible"] is True
    assert seen["project_kw"]["content_sha256"] == "sha"
    # On ClickHouse every write answers once its row is in.
    assert seen["project_kw"]["answered_at_commit"] is False


# A write that answers at its commit (no relations, a revision too) never sees its flush
# pending.
_GRAPH_CASES = [
    (revised, relations, flush)
    for revised in (True, False)
    for relations in (True, False)
    for flush in ("landed", "pending")
    if relations or flush == "landed"
]


@pytest.mark.asyncio
@pytest.mark.parametrize("revised,relations,flush", _GRAPH_CASES)
async def test_under_postgres_a_write_projects_its_graph_after_its_flush(
    post_insert, monkeypatch, revised, relations, flush
) -> None:
    # Every edge close judges a pair by the rows in `loom.memory`. A write without
    # relations, a revision too, answers at its commit and its projection waits for the
    # flush; one with relations waits for its flush before answering. Past its lease each
    # projects all the same.
    from types import SimpleNamespace

    from server.core import pg_lease
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.store import pg_publish
    from server.settings import settings

    seen, gate = post_insert
    gate.set()
    stated: list[str] = []
    waited: list[bool] = []

    async def _commit(*_: Any, **__: Any) -> Any:
        return SimpleNamespace()

    async def _publish(*_: Any, wait: bool, **__: Any) -> None:
        waited.append(wait)
        if flush == "pending":
            raise pg_lease.PublicationPending()

    async def _relations(*_: Any, **__: Any) -> None:
        stated.append("relations")

    async def _nothing(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(set_commit, "commit_set_rows", _commit)
    monkeypatch.setattr(pg_publish, "publish", _publish)
    monkeypatch.setattr(set_commit, "_announce_set", _nothing)
    monkeypatch.setattr(set_commit, "project_stated_relations", _relations)
    w = set_commit._SetWrite(
        input=MemorySetInput(
            org="o",
            namespace="n",
            agent="a",
            memory_key="k",
            value="Alice works with Bob",
            relations=[("alice", "works_with", "bob")] if relations else [],
        ),
        version=2,
        retyped_from="",
        existing=None,
        expires_at=None,
        new_sha="sha",
        memory_row={"version": 2},
        memory_id="m1",
        had_existing_row=revised,
    )
    await asyncio.wait_for(set_commit._set_plain_insert(w, object()), timeout=1.0)
    await after_write.drain(timeout_s=1.0)
    waits = relations
    assert waited == [waits]
    assert seen["project_kw"]["content_sha256"] == "sha"
    assert seen["project_kw"]["answered_at_commit"] is not waits
    assert stated == ["relations"]


@pytest.mark.asyncio
@pytest.mark.parametrize("revised,relations,flush", _GRAPH_CASES)
async def test_under_postgres_an_embedded_write_projects_its_graph_after_its_flush(
    post_insert, monkeypatch, revised, relations, flush
) -> None:
    # A searchable type takes the embedded path. A write without relations, a revision too,
    # answers at its commit and its projection waits for the flush; past its lease any other
    # write projects its edges and its stated relations all the same. A revision's
    # projection lands before the close of what it dropped, and the follow comes after both.
    from server.core import pg_lease
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app import set_chunks
    from server.settings import settings

    seen, gate = post_insert
    gate.set()
    stated: list[str] = []

    async def _relations(*_: Any, **__: Any) -> None:
        stated.append("relations")
        seen["order"].append("relations")

    async def _no_chunks(*_: Any, **__: Any) -> int:
        return 0

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(set_commit, "project_stated_relations", _relations)
    monkeypatch.setattr(
        set_commit, "follow_beside_response", lambda **_: seen["order"].append("follow")
    )
    monkeypatch.setattr(set_chunks, "write_set_chunks_fail_open", _no_chunks)
    w = set_commit._SetWrite(
        input=MemorySetInput(
            org="o",
            namespace="n",
            agent="a",
            memory_key="k",
            value="Alice works with Bob",
            relations=[("alice", "works_with", "bob")] if relations else [],
        ),
        version=2,
        retyped_from="",
        existing=None,
        expires_at=None,
        new_sha="sha",
        memory_row={"version": 2},
        memory_id="m1",
        had_existing_row=revised,
    )
    waits = relations
    if flush == "pending":
        w.pending = pg_lease.PublicationPending()
    cfg = type("Cfg", (), {"policy": "newest_wins"})()
    clear = ConflictResult(verdict="clear", peers=[])
    await asyncio.wait_for(set_commit._set_after_write(w, object(), cfg, clear, "", []), 1.0)
    await after_write.drain(timeout_s=1.0)
    assert seen["project_kw"]["content_sha256"] == "sha"
    assert seen["project_kw"]["answered_at_commit"] is not waits
    assert stated == ["relations"]
    if revised:
        graph = [step for step in seen["order"] if step in ("entities", "relations", "follow")]
        assert graph == ["entities", "relations", "follow"]


def _revision(*, relations: bool = False, restated: bool = False, memory_type: str = "note") -> Any:
    """A memory.set over a live row of key `k`; `restated`: the same value and columns."""
    from types import SimpleNamespace

    from server.memory.api.models_crud import MemorySetInput

    head = SimpleNamespace(
        content_sha256="sha" if restated else "old",
        status="active",
        memory_type=memory_type,
        tags=[],
        expires_at=None,
        confidence=1.0,
        valid_at=None,
        valid_to=None,
        sensitivity="",
        files=[],
        source_resource_id="",
        source_class="",
    )
    return set_commit._SetWrite(
        input=MemorySetInput(
            org="o",
            namespace="n",
            agent="a",
            memory_key="k",
            value="Alice works with Bob",
            relations=[("alice", "works_with", "bob")] if relations else [],
        ),
        version=2,
        retyped_from="",
        existing=head,
        expires_at=None,
        new_sha="sha",
        memory_row={
            "org": "o",
            "namespace": "n",
            "version": 2,
            "status": "active",
            "memory_type": memory_type,
            "confidence": 1.0,
            "sensitivity": "",
            "source_class": "",
        },
        memory_id="m1",
        had_existing_row=True,
        restated=restated,
    )


def _graph_steps(seen: dict[str, Any]) -> list[str]:
    """The in-flight record, the projection and the close, in the order they ran."""
    return [step for step in seen["order"] if step in ("begin", "entities", "close")]


@pytest.fixture
def owed_delivery(post_insert, monkeypatch: pytest.MonkeyPatch):
    """Under Postgres, a commit whose delivery the lanes have not cleared until `cleared`
    is set; `polled` is set once something reads whether it is still owed. The projection
    blocks until `gate` is set, and the close of what a revision dropped appends "close"
    to the order."""
    import time
    from types import SimpleNamespace

    from server.memory.store import pg_memory
    from server.settings import settings

    seen, gate = post_insert
    owed = SimpleNamespace(seen=seen, gate=gate, cleared=asyncio.Event(), polled=asyncio.Event())

    async def _commit(*_: Any, **__: Any) -> Any:
        deadline = time.monotonic() + 5
        return pg_memory.Committed([], [], [("o", "n", 7)], [0], deadline=deadline)

    async def _owing(*_: Any) -> bool:
        owed.polled.set()
        return not owed.cleared.is_set()

    async def _close(*_: Any, revised: bool, **__: Any) -> None:
        assert revised
        seen["order"].append("close")

    async def _nothing(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(set_commit, "commit_set_rows", _commit)
    monkeypatch.setattr(pg_memory, "owing", _owing)
    monkeypatch.setattr(set_commit, "_announce_set", _nothing)
    monkeypatch.setattr(set_commit, "project_stated_relations", _close)
    return owed


@pytest.mark.asyncio
async def test_under_postgres_a_revision_answers_before_its_delivery_clears(
    owed_delivery,
) -> None:
    # A revision of the default shape answers at its commit. Its projection and the close of
    # what it dropped run beside the answer once its publication lands, recorded in flight
    # first so a walk waits for them.
    owed = owed_delivery
    owed.gate.set()
    out = await asyncio.wait_for(set_commit._set_plain_insert(_revision(), None), timeout=1.0)
    assert out.version == 2
    assert _graph_steps(owed.seen) == ["begin"] and owed.seen["scope"] == ("o", "n")
    owed.cleared.set()
    await after_write.drain(timeout_s=1.0)
    assert _graph_steps(owed.seen) == ["begin", "entities", "close"]
    assert owed.seen["project_kw"]["answered_at_commit"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("relations", "head_type", "row_type"),
    [(True, "note", "note"), (False, "profile", "profile"), (False, "profile", "semantic")],
)
async def test_under_postgres_relations_or_a_section_make_a_revision_wait(
    owed_delivery, relations: bool, head_type: str, row_type: str
) -> None:
    # Its relations are stated over its row in `loom.memory`, and `profile.render` reads
    # sections there with no barrier, so it would keep serving the section a write replaced:
    # it answers once its publication lands.
    owed = owed_delivery
    owed.gate.set()
    revision = _revision(relations=relations, memory_type=head_type)
    revision.memory_row["memory_type"] = row_type
    write = asyncio.create_task(set_commit._set_plain_insert(revision, None))
    await asyncio.wait_for(owed.polled.wait(), timeout=1.0)
    assert not write.done()
    owed.cleared.set()
    await asyncio.wait_for(write, timeout=1.0)
    assert _graph_steps(owed.seen) == ["entities", "close"]


def test_under_postgres_a_first_section_write_waits_too(monkeypatch: pytest.MonkeyPatch) -> None:
    # The profile readers would miss a new section as well as serve a replaced one.
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    first = _revision(memory_type="profile")
    first.existing, first.had_existing_row = None, False
    assert not set_commit._answers_at_commit(first)
    first.memory_row["memory_type"] = "note"
    assert set_commit._answers_at_commit(first)


@pytest.mark.asyncio
async def test_under_postgres_a_reinforcing_revision_is_not_recorded_in_flight(
    owed_delivery, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The same value and columns again moves no graph, so no walk waits for it. It answers
    # with its projection still to run, and the projection reads `loom.memory` only once
    # the publication lands.
    from server.memory.app import edge_links

    owed = owed_delivery
    projecting = asyncio.Event()

    async def _project(*_: Any, **__: Any) -> None:
        owed.seen["published_first"] = owed.cleared.is_set()
        owed.seen["order"].append("entities")
        projecting.set()
        await owed.gate.wait()

    monkeypatch.setattr(set_commit, "_project_set_entities_fail_open", _PROJECT_FAIL_OPEN)
    monkeypatch.setattr(edge_links, "project_memory_set_entities", _project)
    out = await asyncio.wait_for(
        set_commit._set_plain_insert(_revision(restated=True), None), timeout=1.0
    )
    assert out.version == 2
    await asyncio.wait_for(owed.polled.wait(), timeout=1.0)  # the projection waits for it
    assert _graph_steps(owed.seen) == []
    owed.cleared.set()
    await asyncio.wait_for(projecting.wait(), timeout=1.0)
    assert owed.seen["published_first"] is True
    owed.gate.set()
    await after_write.drain(timeout_s=1.0)
    assert _graph_steps(owed.seen) == ["entities", "close"]


@pytest.mark.asyncio
async def test_set_returns_before_its_entity_projection_lands(post_insert) -> None:
    seen, gate = post_insert
    await asyncio.wait_for(_post_insert(), timeout=1.0)  # the projection is still blocked
    assert seen["scheduled"] == ["loom-set-entities"]
    # Scoped to its namespace, so a walk there waits for it; its edges wait for their flush.
    # The entities decided once, handed to the projection rather than mined again.
    from server.memory.app.set_entities import set_entities_for_projection

    ents = set_entities_for_projection(_set_input(), _set_input().value)
    assert seen["scope"] == ("o", "n")
    # With its value's hash, so one landing after a revision of the row leaves no edge.
    want = {
        "memory_id": "m1",
        "wait_visible": True,
        "ents": ents,
        "content_sha256": "sha",
        "high": False,
        "answered_at_commit": False,  # on ClickHouse its row is in before it answers
    }
    assert seen["project_kw"] == want
    assert "entities" not in seen["order"]
    assert {"supersede", "audit"} <= set(seen["order"])
    # The audit row is the write's receipt: hashes, never the value.
    subject = seen["audit"]["subject"]
    assert subject["memory_id"] == "m1" and subject["content_sha256"] == "sha"
    assert "value" not in subject
    # Its in-flight row is written in the same gather as the audit row.
    assert seen["begin_beside_audit"] and "end" not in seen["order"]
    gate.set()
    await after_write.drain(timeout_s=1.0)
    assert "entities" in seen["order"]


@pytest.mark.asyncio
async def test_a_set_with_no_entity_pair_projects_nothing_and_marks_nothing(post_insert) -> None:
    seen, _gate = post_insert
    await asyncio.wait_for(_post_insert("Tuesday"), timeout=1.0)
    assert seen["scheduled"] == [] and "begin" not in seen["order"]


# ---- memory.update ----------------------------------------------------------------


class _OneCallEmbedder:
    model_name = "fake"
    dim = 3

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(list(texts))
        return [[0.1, 0.2, 0.3] for _ in texts]

    async def embed(self, text: str) -> list[float]:  # pragma: no cover — not the path
        self.calls.append([text])
        return [0.1, 0.2, 0.3]


@pytest.mark.asyncio
async def test_value_and_key_embed_in_one_round_trip() -> None:
    e = _OneCallEmbedder()
    value, key, _ = await update_mod._embed_value_and_key(e, "value text", "deploy day")
    assert e.calls == [["value text", "deploy day"]] and value and key

    assert await update_mod._embed_value_and_key(e, "v", "") == ([0.1, 0.2, 0.3], [], [])
    assert e.calls == [["value text", "deploy day"], ["v"]]


@pytest.mark.asyncio
async def test_a_clear_revision_drops_the_stale_mark(wired) -> None:  # noqa: F811
    ch, _calls = wired(ConflictResult(verdict="clear", peers=[]))
    out = await update_mod.handle_memory_update(_input(run_id="run-7"))
    assert out.updated and out.conflict_verdict == "clear"
    # The old value's `conflicted` mark is not carried onto the new value.
    ((_, rows),) = ch.inserts
    assert rows[0]["status"] == "active" and rows[0]["conflict_with"] == []


@pytest.mark.asyncio
async def test_update_publishes_its_embedding_after_memory_commit(wired, monkeypatch) -> None:  # noqa: F811
    ch, calls = wired(ConflictResult(verdict="clear", peers=[]))
    memory_started, memory_committed, allow_memory = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    started: list[str] = []

    async def _insert(table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        started.append(table)
        if table == "loom.memory":
            memory_started.set()
            await allow_memory.wait()
        else:
            assert memory_committed.is_set(), "search cannot publish an uncommitted value"
        ch.inserts.append((table, rows))
        if table == "loom.memory":
            memory_committed.set()

    async def _emb_rows(rows: list[dict[str, Any]], **_: Any) -> None:
        await _insert("loom.memory_embeddings", rows)
        calls.embedding_rows.extend(rows)

    monkeypatch.setattr(ch, "insert", _insert)
    monkeypatch.setattr("server.memory.store.insert_embedding_rows", _emb_rows)
    write = asyncio.create_task(update_mod.handle_memory_update(_input()))
    try:
        await asyncio.wait_for(memory_started.wait(), timeout=1.0)
        await asyncio.sleep(0)
        assert started == ["loom.memory"]
        allow_memory.set()
        out = await asyncio.wait_for(write, timeout=1.0)
        assert out.updated and started == ["loom.memory", "loom.memory_embeddings"]
    finally:
        allow_memory.set()
        if not write.done():
            write.cancel()
        await asyncio.gather(write, return_exceptions=True)


# ---- HTTP transport tail -------------------------------------------------------


def test_http_post_handler_rows_are_written_concurrently(monkeypatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.core import idempotency
    from server.operations.registry import ALL_OPERATIONS
    from server.settings import settings
    from server.transport import http as http_mod

    base = next(o for o in ALL_OPERATIONS if o.name == "memory.unlock")

    async def _handler(inp: Any) -> Any:
        await asyncio.sleep(0.02)  # over its 1 ms budget: the violation row is due
        return base.output_model.model_construct(unlocked=True)

    op = dataclasses.replace(base, handler=_handler)
    monkeypatch.setattr(http_mod, "ALL_OPERATIONS", [op])
    monkeypatch.setattr(settings, "auth_required", False)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    monkeypatch.setattr(settings, "latency_budget_multiplier", 1.0)
    monkeypatch.setattr("server.observability.budgets.effective_budget_ms", lambda name, budget: 1)
    monkeypatch.setattr(http_mod, "_emit_event", lambda *a, **k: None)

    async def _miss(*_: Any, **__: Any) -> Any:
        return idempotency.CacheResult(hit=None, conflict=False)

    live = {"now": 0, "peak": 0}

    async def _slow_row(**_: Any) -> None:
        live["now"] += 1
        live["peak"] = max(live["peak"], live["now"])
        await asyncio.sleep(0.05)
        live["now"] -= 1

    monkeypatch.setattr(idempotency, "check", _miss)
    monkeypatch.setattr(idempotency, "store", _slow_row)
    monkeypatch.setattr("server.transport._common.emit_op_audit", _slow_row)
    monkeypatch.setattr("server.transport._common.emit_budget_violation", _slow_row)
    app = FastAPI()
    app.include_router(http_mod.build_router())
    r = TestClient(app).post(
        "/v1/memory.unlock",
        json={"org": "o", "namespace": "n", "agent": "a", "memory_key": "k", "reason": "t"},
        headers={"Idempotency-Key": "idem-1"},
    )
    assert r.status_code == 200, r.text
    assert live["peak"] == 3, "budget row, audit row and replay row share one round trip"


@pytest.mark.asyncio
async def test_update_reads_its_write_config_in_one_prefetch(wired, monkeypatch) -> None:  # noqa: F811
    from server.memory.app import conflicts as cf
    from server.memory.app import key_supersession as ks
    from server.memory.domain import conflicts as conflict_rules

    ch, calls = wired(ConflictResult(verdict="clear", peers=[]))
    fetched: list[tuple[str, str, str]] = []

    async def _prefetch(org: str, namespace: str, memory_type: str, memory_key: str) -> Any:
        fetched.append((namespace, memory_type, memory_key))
        return conflict_rules.WriteConfig(
            0.9, 0.97, "newest_wins", {"allowed": ("", "")}, None, memory_type
        )

    policies: list[Any] = []

    async def _supersede(*, policy: Any = None, **_: Any) -> int:
        policies.append(policy)
        return 0

    monkeypatch.setattr(cf, "prefetch_write_config", _prefetch)
    monkeypatch.setattr(ks, "supersede_same_key_rows", _supersede)
    await update_mod.handle_memory_update(_input())
    assert fetched == [("personal", "semantic", "deploy_day")]
    kw = calls.check[0]
    assert kw["resolved_threshold"] == 0.9 and kw["resolved_duplicate_threshold"] == 0.97
    assert kw["resolved_policy"] == "newest_wins" and kw["allowlisted_keys"] == {
        "allowed": ("", "")
    }
    assert policies == ["newest_wins"], "supersession takes the prefetched policy, no re-read"


@pytest.mark.asyncio
async def test_the_projection_does_not_mine_entities_it_was_handed(monkeypatch) -> None:
    from server.memory.app import (
        edge_links,
        edge_repair,
        graph_holders,
        projections,
        set_entities,
    )

    def _mined(*_: Any) -> list[str]:
        raise AssertionError("mined twice")

    written: list[Any] = []

    async def _edges(bulk: Any, results: Any, **_: Any) -> None:
        written.append(bulk.entries[0].entities)

    monkeypatch.setattr(set_entities, "set_entities_for_projection", _mined)
    monkeypatch.setattr(projections, "write_entity_edges", _edges)

    async def _held(*_: Any, **__: Any) -> set[str]:
        return {"m"}

    async def _no_overtaken(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(graph_holders, "rows_holding", _held)
    monkeypatch.setattr(edge_repair, "end_overtaken_edges", _no_overtaken)
    monkeypatch.setattr(edge_links, "end_overtaken_edges", _no_overtaken)
    n = await edge_links.project_memory_set_entities(
        _set_input(),
        memory_key="k",
        value="v",
        ch=object(),
        ents=["alice", "bob"],
        memory_id="m",
        content_sha256="sha",
    )
    assert n == 2 and written == [["alice", "bob"]]


@pytest.mark.asyncio
async def test_a_projection_of_a_value_revised_away_writes_nothing(monkeypatch) -> None:
    from server.memory.app import edge_links, graph_holders, projections

    written: list[Any] = []

    async def _edges(bulk: Any, results: Any, **_: Any) -> None:
        written.append(bulk.entries[0].entities)

    async def _revised(*_: Any, **__: Any) -> set[str]:
        return set()  # the row holds another value now

    monkeypatch.setattr(projections, "write_entity_edges", _edges)
    monkeypatch.setattr(graph_holders, "rows_holding", _revised)
    n = await edge_links.project_memory_set_entities(
        _set_input(),
        memory_key="k",
        value="v",
        ch=object(),
        ents=["alice", "bob"],
        memory_id="m",
        content_sha256="old",
    )
    assert n == 0 and written == []
