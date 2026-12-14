"""The build of a namespace's document vector index (`knowledge_vector_index`): what a
pass decides from the state rows, through a client that keeps the state, the chunks and
the index of its namespaces and records every statement; and the statements whose
rule lives in SQL, run on clickhouse-local against the tables as schemas/schema.sql has
them.

A defect these fail on: a stamp written for an index a newer reset replaced, a
partition dropped while a fill statement can still commit or while a search may still
read the index under the state it holds, a walk that goes on after an
erasure's reset, an index called ready before a catch-up walk copied nothing, a part
without a graph counted as if it had one, a duplicate key, a graph larger than
ClickHouse's cache or a recall under the floor called ready, an index vouched for after
a process below the migration was live, a stale stamp renewed without a catch-up or
sent through the build's checks again, a build called ready in the room of an index
that is catching up, a failed build written `building` by a pass with no budget for
its check, a walk whose row counts a copied row read as one that copied nothing after
a pass ended in the middle of it, a missing chunk the audit does not copy or
count, dead rows left past their bound or past the last address that holds a chunk, a
count that reads the whole partition in one statement, a recall check that starts at
its first vector in every pass, one that goes on with another sample than the one it
began with or calls an index ready from a part of one, an exact scan that names a key
twice, a pass that may outlast a stamp's freshness, a stale
index that takes its turn before the fresh ones, a statement the client drops at its
class deadline, a stamp or a drop by a pass that was stopped, a stored vector read
into the process, a retired version or the vector's own chunk among the keys the
recall check compares, chunks of one vector that fail a sound graph, a partition kept
after the method is turned off or its namespace has no method row, a row deleted or a
merge asked for on the index table, a pass that costs more than the state read
when no namespace has an index, and, with the index turned off for the deployment, an
index that is still built or vouched for, a partition dropped while a search may still
read it, and index rows a late writer left that stay in the table. The statements run
on a real ClickHouse in tests/integration/test_vector_index_build.py.
"""

from __future__ import annotations

import json
import re
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from server.core.ch import statement_timeout_var
from server.core.schema import vector_index_ddl
from server.core.vectors.index import build as engine
from server.core.vectors.index import domain as vi
from server.core.vectors.index import state as index_state
from server.erasure.store import steps_index_vectors
from server.knowledge.app import vector_index_build as build
from server.knowledge.domain import vector_index as docs
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.knowledge.store import vector_index as repo
from server.settings import settings
from server.workers import pass_context, registry
from tests.unit.clickhouse_local import CLICKHOUSE, VECTOR, ddl, run
from tests.unit.clock_fake import ManualClock

S = index_state.sql(DOCUMENT_INDEX)
ROOT = Path(__file__).resolve().parents[2]
MODEL, WIDTH = "fake-ngram-4", 4
ORG, NS = "o", "docs"
SCOPE = (ORG, NS)
EPOCH_MS = 1_800_000_000_000  # the age ClickHouse reports for a beat that never was
Key = tuple[str, int, int]


class _Embedder:
    model_name, dim = MODEL, WIDTH


def _doc(n: int, chunks: int = 2) -> list[Key]:
    return [(f"doc://{n:03d}", i, 1) for i in range(chunks)]


class _CH:
    """The state rows, the chunks and the index rows of its namespaces, changed by the
    statements the build issues, each of which it records. Ages are numbers that
    `elapse` moves on, as ClickHouse's clock would."""

    _client = object()

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], dict[str, Any]] = {}
        self.times: dict[tuple[str, str], dict[str, int]] = {}
        self.chunks: dict[tuple[str, str], dict[Key, bool]] = {}  # key -> live
        self.index: dict[tuple[str, str], list[Key]] = {}
        self.calls: list[tuple[str, str, dict[str, Any], dict[str, Any]]] = []
        self.builds: list[tuple[str, dict[str, Any], list[str]]] = []
        self.below: tuple[int, bool] | Exception = (EPOCH_MS, False)
        self.width = WIDTH
        self.cache_bytes = 5 << 30
        self.graph_bytes: dict[tuple[str, str], int] = {}
        self.estimate: int | None = None  # None: no part holds a graph
        self.blind_index = False  # the candidate statement finds nothing
        self.twice = False  # the next fill inserts every row twice
        self.after_fill: Any = None  # called after each fill statement
        self.after_search: Any = None  # called after each read of a vector's nearest keys
        # The client's deadline scope when each statement last arrived; 0.0 with none.
        self.scoped: dict[str, float] = {}

    # -- what a test sets up --
    def method(self, value: str, *, age_s: float = 3600, scope: tuple[str, str] = SCOPE) -> None:
        row = self._row(scope)
        row.update(method=value, method_age_ms=int(age_s * 1000))

    def reset(self, version: int, *, pending: bool = False) -> None:
        self._row(SCOPE).update(reset=version, reset_pending=int(pending))

    def ready(self, *, age_s: float = 30, scope: tuple[str, str] = SCOPE, **detail: Any) -> None:
        """A ready index of every live chunk, of this model and width, built and
        audited ten minutes ago and vouched for `age_s` ago. A time in `detail` is
        its age in seconds."""
        self.index[scope] = [k for k, live in self.chunks.get(scope, {}).items() if live]
        times = {vi.STARTED_AT: 700, vi.DROPPED_AT: 690, vi.READY_AT: 600, vi.AUDITED_AT: 600}
        named = {"reset": 0, "model": MODEL, "width": WIDTH, **times, **detail}
        self.times[scope] = {k: int(named.pop(k) * 1000) for k in list(named) if k in engine._TIMES}
        self._row(scope).update(
            build=vi.READY, build_detail=json.dumps(named), build_age_ms=int(age_s * 1000)
        )

    def begun(self, *, scope: tuple[str, str] = SCOPE) -> None:
        """A build a pass began long enough ago for its drop: the `building` row that
        pass wrote, and no search left that reads the index under an older state."""
        named = {"reset": 0, "model": MODEL, "width": WIDTH, "phase": vi.PHASE_DROP}
        age_ms = int(vi.SEARCH_HOLD_SECONDS * 1000)
        self.times[scope] = {vi.STARTED_AT: age_ms}
        self._row(scope).update(
            build=vi.BUILDING, build_detail=json.dumps(named), build_age_ms=age_ms
        )

    def settling(self, *, scope: tuple[str, str] = SCOPE) -> None:
        """A build of every live chunk whose catch-up walk copied nothing and counted
        its rows: it waits for the graphs and the checks."""
        keys = [k for k, live in self.chunks.get(scope, {}).items() if live]
        self.index[scope] = keys
        counted = {"n": len(keys), "keys": len(keys), "dead": 0}
        named = {"reset": 0, "model": MODEL, "width": WIDTH, "counted": counted}
        self.times[scope] = {vi.STARTED_AT: 700_000, vi.DROPPED_AT: 690_000}
        self._row(scope).update(
            build=vi.BUILDING,
            build_detail=json.dumps({**named, "phase": vi.PHASE_SETTLE}),
            build_age_ms=30_000,
        )

    def audit_due(self) -> None:
        self.times[SCOPE][vi.AUDITED_AT] = vi.AUDIT_SECONDS * 1000

    def add(self, *docs: int, live: bool = True, scope: tuple[str, str] = SCOPE) -> None:
        for n in docs:
            self.chunks.setdefault(scope, {}).update(dict.fromkeys(_doc(n), live))

    def elapse(self, seconds: float) -> None:
        ms = int(seconds * 1000)
        for row in self.rows.values():
            row["method_age_ms"] += ms
            row["build_age_ms"] += ms
        for times in self.times.values():
            for key in times:
                times[key] += ms

    # -- what a test reads --
    def state(self, scope: tuple[str, str] = SCOPE) -> vi.IndexState:
        return vi.index_state(self._shown(scope))

    def written(self) -> list[str]:
        """The value of each `build` row written, in order."""
        return [value for value, _, _ in self.builds]

    def statements(self, text: str) -> list[dict[str, Any]]:
        return [params for _, sql, params, _ in self.calls if text in sql]

    # -- the statements --
    def _row(self, scope: tuple[str, str]) -> dict[str, Any]:
        blank = {"method": "", "method_age_ms": 0, "reset": 0, "reset_pending": 0}
        blank.update(build="", build_detail="", build_age_ms=0)
        return self.rows.setdefault(scope, {"org": scope[0], "namespace": scope[1], **blank})

    def _shown(self, scope: tuple[str, str]) -> dict[str, Any]:
        row = dict(self.rows[scope])
        for key, age in self.times.get(scope, {}).items():
            row[f"{key}_age_ms"] = age
        return row

    def _lacking(self, scope: tuple[str, str], p: dict[str, Any]) -> list[Key]:
        have = set(self.index.get(scope, []))
        return [
            key
            for key, live in sorted(self.chunks.get(scope, {}).items())
            if live and p["after"] < key[0] <= p["upto"] and key not in have
        ]

    async def query_all(self, sql: str, params: Any = None, **kw: Any) -> list[dict[str, Any]]:
        p = dict(params or {})
        self.calls.append(("read", sql, p, dict(kw.get("settings") or {})))
        self.scoped[sql] = statement_timeout_var.get()
        scope = (p.get("org", ""), p.get("ns", ""))
        if sql == S.build_states:
            return [self._shown(s) for s in sorted(self.rows)]
        if sql == S.build_state:
            return [self._shown(scope)] if scope in self.rows else []
        if sql == repo.ORPHANS:
            return [
                {"org": o, "namespace": n}
                for (o, n), keys in sorted(self.index.items())
                if keys and not self.rows.get((o, n), {}).get("method")
            ]
        if "_partition_id" in sql:  # the erasure step's read, and the parts read's
            held = len(self.index.get(scope, []))
            if not held:
                return []
            return [{"partition_id": f"{sorted(self.index).index(scope):x}", "n": held}]
        if sql in (repo.COUNTS, repo.COUNTS_TAIL):
            assert ("upto" in p) == (sql == repo.COUNTS)
            keys = [
                k
                for k in self.index.get(scope, [])
                if p["after"] < k[0] and ("upto" not in p or k[0] <= p["upto"])
            ]
            live = {k for k, alive in self.chunks.get(scope, {}).items() if alive}
            dead = sum(k not in live for k in keys)
            return [{"n": len(keys), "keys": len(set(keys)), "dead": dead}]
        if sql in (repo.SAMPLE, repo.SAMPLE_ONE):
            # A row per index row, as the statement returns: a key held twice, twice.
            keys = sorted(self.index.get(scope, []))[: p.get("n", 1)]
            return [{"source_uri": u, "chunk_idx": i, "doc_version": v} for u, i, v in keys]
        if sql in (repo.CANDIDATES_OF_STORED, repo.NEAREST_KEYS):
            assert p["idx"] == [p["ns"]]
            own = (p["of_uri"], p["of_idx"], p["of_v"])
            assert own in self.index.get(scope, []), "the reference vector is a stored one"
            keys = [] if self.blind_index else sorted(self.index.get(scope, []))
            live = self.chunks.get(scope, {})
            rows = [
                {"source_uri": k[0], "chunk_idx": k[1], "doc_version": k[2]}
                | {"retired": int(not live.get(k, False))}
                for k in keys[: p["c"]]
            ]
            if sql == repo.CANDIDATES_OF_STORED:
                return rows
            # What the statement keeps of its candidates: the live keys, each once,
            # without the vector's own chunk, up to `k` of them.
            kept = dict.fromkeys(
                (r["source_uri"], r["chunk_idx"], r["doc_version"])
                for r in rows
                if not r["retired"]
            )
            if self.after_search:
                self.after_search()
            return [self._neighbour(scope, k) for k in [k for k in kept if k != own][: p["k"]]]
        if sql == repo.EXACT_NEIGHBOURS:
            own = (p["of_uri"], p["of_idx"], p["of_v"])
            live = sorted(k for k, alive in self.chunks.get(scope, {}).items() if alive)
            return [self._neighbour(scope, k) for k in [k for k in live if k != own][: p["k"]]]
        raise AssertionError(f"a read the build should not issue: {sql}")

    def _neighbour(self, scope: tuple[str, str], key: tuple[str, int, int]) -> dict[str, Any]:
        """A key with its distance from a sampled vector: the farther along the keys,
        the farther, and the same in the candidates and in the exact scan."""
        keys = sorted({*self.index.get(scope, []), *self.chunks.get(scope, {})})
        u, i, v = key
        distance = keys.index(key) / 1000
        return {"source_uri": u, "chunk_idx": i, "doc_version": v, "distance": distance}

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any] | None:
        p = dict(params or {})
        self.calls.append(("read", sql, p, {}))
        self.scoped[sql] = statement_timeout_var.get()
        scope = (p.get("org", ""), p.get("ns", ""))
        if "FROM loom.instances" in sql:
            if isinstance(self.below, Exception):
                raise self.below
            return {"newest_age_ms": self.below[0], "live": int(self.below[1])}
        if sql == vector_index_ddl.DECLARED:
            return {"type_full": vector_index_ddl.index_type(self.width)} if self.width else None
        if sql == S.fill_wait:
            limit = vi.FILL_TIME_LIMIT_SECONDS * 1000
            started = self.times.get((p["org"], p["ns"][0]), {}).get(vi.FILL_STARTED_AT)
            return {"wait_ms": 0 if started is None else max(0, limit - started)}
        if sql == repo.BATCH_END:
            uris = sorted(k[0] for k in self.chunks.get(scope, {}) if k[0] > p["after"])
            return {"upto": uris[: p["n"]][-1] if uris else "", "n": len(uris[: p["n"]])}
        if sql == repo.MISSING:
            return {"n": len(self._lacking(scope, p))}
        if sql == repo.PARTS:
            scopes = [sorted(self.index)[int(i, 16)] for i in p["ids"]]
            held = sum(len(self.index[s]) for s in scopes)
            estimate = held if self.estimate is None else self.estimate
            graphs = sum(self.graph_bytes.get(s, 0) for s in scopes)
            return {
                "parts": 1,
                "n": held,
                "estimate": estimate,
                "graph_bytes": graphs,
                "disk_bytes": 0,
            }
        if sql == engine.INDEX_CACHE:
            return {"bytes": self.cache_bytes}
        if sql == repo.HELD_KEYS:
            return {"n": len(set(p["keys"]) & set(self.index.get(scope, [])))}
        raise AssertionError(f"a read the build should not issue: {sql}")

    async def execute(self, sql: str, params: Any = None, *, settings: Any = None) -> None:
        p = dict(params or {})
        self.calls.append(("execute", sql, p, dict(settings or {})))
        self.scoped[sql] = statement_timeout_var.get()
        scope = (p.get("org", ""), p.get("ns", ""))
        if sql == S.write_build:
            times = self.times.get(scope, {})
            kept = {k: times[k] for k in p["keep"] if k in times}
            self.times[scope] = {**kept, **dict.fromkeys(p["stamp"], 0)}
            self._row(scope).update(build=p["value"], build_detail=p["detail"], build_age_ms=0)
            self.builds.append((p["value"], json.loads(p["detail"]), list(p["stamp"])))
        elif sql == repo.FILL:
            rows = self._lacking(scope, p)[: p["rows"]]
            self.index.setdefault(scope, []).extend(rows * (2 if self.twice else 1))
            self.twice = False
            if self.after_fill:
                self.after_fill()
        elif sql == steps_index_vectors.DROP_PARTITION:
            self.index[sorted(self.index)[int(p["partition_id"], 16)]] = []
        else:
            raise AssertionError(f"a statement the build should not issue: {sql}")


def _install(monkeypatch: pytest.MonkeyPatch, client: _CH) -> _CH:
    """`client` as the build's ClickHouse, with the hooks that reach it."""
    monkeypatch.setattr("server.core.ch.get_client", lambda: client)
    monkeypatch.setattr(engine, "get_client", lambda: client)
    monkeypatch.setattr(build, "get_embedder", lambda: _Embedder())

    async def delete_build_row(org: str, namespace: str) -> None:
        client.calls.append(("delete", "build row", {"org": org, "ns": namespace}, {}))
        client.rows.pop((org, namespace), None)

    hooks = replace(build.HOOKS, delete_build_row=delete_build_row)
    monkeypatch.setattr(build, "DOCUMENTS", replace(build.DOCUMENTS, hooks=hooks))
    return client


@pytest.fixture
def ch(monkeypatch: pytest.MonkeyPatch) -> _CH:
    return _install(monkeypatch, _CH())


def _batch(monkeypatch: pytest.MonkeyPatch, rows: int) -> None:
    """Fill statements of `rows` chunk rows."""
    monkeypatch.setattr(build, "DOCUMENTS", replace(build.DOCUMENTS, batch_rows=rows))


def _drops(ch: _CH) -> int:
    return len(ch.statements("DROP PARTITION ID"))


async def _until(ch: _CH, value: str, *, passes: int = 8, step_s: float = 60) -> None:
    """Passes a minute apart until the namespace's build says `value`."""
    for _ in range(passes):
        await build.run_once()
        if ch.state().build == value:
            return
        ch.elapse(step_s)
    raise AssertionError(f"the build is {ch.state().build}, not {value}: {ch.written()}")


async def test_a_reset_newer_than_the_build_starts_a_rebuild(ch: _CH) -> None:
    """A ready build that names an older reset is not vouched for: the pass writes
    `building`, naming the newest reset, and no `ready` row."""
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.ready(reset=5)
    ch.reset(9)

    await build.run_once()

    assert ch.written()[0] == vi.BUILDING and vi.READY not in ch.written()
    _, detail, stamp = ch.builds[0]
    assert (detail["reset"], detail["model"], detail["width"]) == (9, MODEL, WIDTH)
    assert detail["phase"] == vi.PHASE_DROP and stamp == [vi.STARTED_AT]
    # Of the old build's times only the fill start is carried: the drop waits it out.
    assert ch.statements("INSERT INTO loom.chunk_vector_state")[0]["keep"] == [vi.FILL_STARTED_AT]
    await _until(ch, vi.READY)
    assert ch.state().detail["reset"] == 9


def _vouched(state: vi.IndexState) -> bool:
    """Whether the state says the namespace's index is whole, as a reader of it decides:
    the method is `hnsw`, no erasure's drop is to come, and a `ready` row written in
    the last ten minutes names the newest reset, the serving model and the width."""
    return (
        state.method == vi.HNSW
        and not state.reset_pending
        and state.build == vi.READY
        and state.names(model=MODEL, width=WIDTH)
        and state.build_age_ms <= vi.STAMP_FRESH_SECONDS * 1000
    )


def _during(ch: _CH, monkeypatch: pytest.MonkeyPatch, sql: str, write: Any) -> None:
    """Another writer's `write`, landing once, right after the pass's first read of
    `sql`: between the pass's read of the state and its next `build` row."""
    read, due = ch.query_all, [write]

    async def query_all(text: str, params: Any = None, **kw: Any) -> list[dict[str, Any]]:
        rows = await read(text, params, **kw)
        if text == sql and due:
            due.pop()()
        return rows

    monkeypatch.setattr(ch, "query_all", query_all)


# Where a pass writes `ready`, and a read it issues after its state read and before
# that write: the recall check of a build, the count of a stale index's catch-up, and
# the candidate read of the pass that vouches.
_READY_WRITES = {
    "check": (lambda ch: ch.settling(), repo.NEAREST_KEYS),
    "count": (lambda ch: ch.ready(age_s=vi.STAMP_FRESH_SECONDS + 1), repo.COUNTS_TAIL),
    "stamp": (lambda ch: ch.ready(), repo.CANDIDATES_OF_STORED),
}


@pytest.mark.parametrize("pending", [False, True])
@pytest.mark.parametrize("lands", ["before", "after"])
@pytest.mark.parametrize("at", sorted(_READY_WRITES))
async def test_a_reset_beside_a_ready_write_leaves_a_row_that_vouches_for_nothing(
    ch: _CH, monkeypatch: pytest.MonkeyPatch, at: str, lands: str, pending: bool
) -> None:
    """A `ready` row vouches for the reset it names. A reset written while the pass
    counts or checks, before its `ready` row or after it, is newer than the one that
    row names, so the row says nothing of the index a reader would search, and the
    next pass builds from an empty partition. An erasure's first reset, whose drop is
    to come, is such a reset: the build waits for its second."""
    held, read = _READY_WRITES[at]
    ch.add(1, 2)
    ch.method(vi.HNSW)
    held(ch)

    def reset() -> None:
        ch.reset(7, pending=pending)

    if lands == "before":
        _during(ch, monkeypatch, read, reset)
    await build.run_once()
    if lands == "after":
        reset()

    state = ch.state()
    assert ch.written() == [vi.READY] and state.build_age_ms == 0
    assert state.detail["reset"] == 0 and state.reset == 7
    assert not _vouched(state)
    ch.builds.clear()
    await build.run_once()
    if pending:
        assert ch.builds == [] and _drops(ch) == 0  # the erasure's drop is to come
        ch.reset(8)
        await build.run_once()
    assert ch.written()[0] == vi.BUILDING and vi.READY not in ch.written()
    assert ch.builds[0][1]["reset"] == ch.state().reset
    assert ch.builds[0][1]["phase"] == vi.PHASE_DROP
    assert not _vouched(ch.state())
    await _until(ch, vi.READY, step_s=120)
    assert _vouched(ch.state())


@pytest.mark.parametrize("back", ["after_the_drop", "inside_the_wait"])
async def test_a_method_turned_off_beside_a_ready_write_ends_in_a_new_build(
    ch: _CH, monkeypatch: pytest.MonkeyPatch, back: str
) -> None:
    """A method row turned to `brute_force` while a build is at its checks leaves the
    `ready` row the pass writes, and a namespace whose method is not `hnsw` has no
    index to read. Once every writer has read the method the pass drops the
    partitions and writes `off`, so a namespace turned on again after that is built
    from an empty partition. Turned on again inside the wait, with the reset that asks
    for a build, the row names an older reset than the newest."""
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.settling()
    _during(ch, monkeypatch, repo.NEAREST_KEYS, lambda: ch.method(vi.BRUTE_FORCE, age_s=0))

    await build.run_once()

    assert ch.written() == [vi.READY] and not _vouched(ch.state())
    if back == "after_the_drop":
        ch.elapse(120)
        await build.run_once()
        assert ch.written() == [vi.READY, vi.OFF] and ch.index[SCOPE] == []
        ch.method(vi.HNSW, age_s=0)
    else:
        ch.elapse(60)
        await build.run_once()
        assert ch.written() == [vi.READY] and _drops(ch) == 0  # writers may not have read it
        ch.method(vi.HNSW, age_s=0)
        ch.reset(7)
    assert not _vouched(ch.state())
    ch.builds.clear()
    await build.run_once()
    assert ch.written()[0] == vi.BUILDING and vi.READY not in ch.written()
    assert ch.builds[0][1]["phase"] == vi.PHASE_DROP
    await _until(ch, vi.READY, step_s=120)
    assert _vouched(ch.state()) and sorted(ch.index[SCOPE]) == sorted(_doc(1) + _doc(2))


async def test_a_namespace_with_no_build_is_built_and_called_ready(ch: _CH) -> None:
    """The whole life of a build: begin, drop once no search reads an older state,
    fill, wait until every writer writes index rows, a catch-up walk that copies
    nothing, the checks, `ready`."""
    ch.add(1, 2, 3)
    ch.add(4, live=False)  # a retired document: not copied
    ch.method(vi.HNSW, age_s=0)

    await build.run_once()  # begins: the drop and the fill are a later turn's
    assert ch.written() == [vi.BUILDING] and ch.statements("INSERT INTO loom.chunk_vectors") == []
    ch.elapse(60)
    await build.run_once()  # drops, fills; the catch-up waits out the writers
    assert ch.written() == [vi.BUILDING, vi.BUILDING, vi.BUILDING]
    assert sorted(ch.index[SCOPE]) == sorted(_doc(1) + _doc(2) + _doc(3))
    assert ch.state().detail["phase"] == vi.PHASE_CATCH_UP
    ch.elapse(60)
    await build.run_once()  # 60 s after the drop: a write may still skip its index row
    assert ch.state().build == vi.BUILDING
    ch.elapse(60)
    await build.run_once()

    state = ch.state()
    assert state.build == vi.READY
    d = state.detail
    assert (d["rows"], d["missing"], d["dead"], d["checked_recall"]) == (6, 0, 0, 1.0)
    assert "phase" not in d and "cursor" not in d and "inserted" not in d
    assert set(state.ages_ms) == set(vi.BUILD_TIMES)
    assert set(ch.times[SCOPE]) == set(engine._TIMES)  # the fill start is kept beside them
    assert ch.statements("INSERT INTO loom.chunk_vectors")[0] == {
        "org": ORG,
        "ns": NS,
        "model": MODEL,
        "dim": WIDTH,
        "after": "",
        "upto": "doc://004",
        "rows": docs.FILL_BATCH_ROWS,
    }


async def test_the_turn_that_writes_building_issues_no_drop(ch: _CH) -> None:
    """A search keeps the state it read for a cache period, and its candidate read
    runs a second: one that read the `ready` row just before the pass wrote `building`
    still reads the index. The partitions stay until that time has passed since the
    build began, and a turn that waits writes nothing."""
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.ready(reset=5)
    ch.reset(9)

    await build.run_once()
    assert ch.written() == [vi.BUILDING] and _drops(ch) == 0
    assert ch.builds[0][1]["phase"] == vi.PHASE_DROP
    assert sorted(ch.index[SCOPE]) == sorted(_doc(1) + _doc(2))
    ch.elapse(vi.SEARCH_HOLD_SECONDS - 1)
    await build.run_once()
    assert ch.written() == [vi.BUILDING] and _drops(ch) == 0
    ch.elapse(1)
    await build.run_once()
    assert _drops(ch) == 1 and ch.builds[1][2][0] == vi.DROPPED_AT
    assert vi.SEARCH_HOLD_SECONDS == vi.STATE_CACHE_SECONDS + vi.SEARCH_READ_SECONDS


async def test_no_drop_inside_the_fill_time_limit(ch: _CH) -> None:
    """A fill statement that started 30 s ago may still commit, so the rebuild drops
    nothing until its time limit has passed."""
    ch.add(1)
    ch.method(vi.HNSW)
    ch.ready(reset=1, fill_started_at=30)
    ch.reset(2)

    await build.run_once()
    assert ch.written() == [vi.BUILDING] and _drops(ch) == 0
    assert ch.index[SCOPE] == _doc(1)
    ch.elapse(60)
    await build.run_once()
    assert _drops(ch) == 0  # 90 s since the fill start
    ch.elapse(31)
    await build.run_once()
    assert _drops(ch) == 1


async def test_a_newer_reset_ends_the_walk_before_the_next_batch(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The state is read again before each batch: an erasure's reset written during
    the first batch stops the walk, and the row is not written again."""
    _batch(monkeypatch, 2)
    ch.add(1, 2, 3)
    ch.method(vi.HNSW)
    ch.begun()
    ch.after_fill = lambda: ch.reset(7, pending=True)

    await build.run_once()

    fills = ch.statements("INSERT INTO loom.chunk_vectors")
    assert [(f["after"], f["upto"]) for f in fills] == [("", "doc://001")]
    assert ch.written() == [vi.BUILDING]  # before the one batch
    assert ch.builds[-1][2] == [vi.DROPPED_AT, vi.FILL_STARTED_AT]
    # While the erasure's drop is to come the build does nothing; its second reset
    # is the one a build starts from.
    ch.after_fill = None
    await build.run_once()
    assert len(ch.builds) == 1 and len(ch.statements("INSERT INTO loom.chunk_vectors")) == 1
    ch.reset(8)
    await build.run_once()
    assert ch.builds[1][1]["reset"] == 8 and ch.builds[1][1]["phase"] == vi.PHASE_DROP


async def test_the_walk_writes_the_cursor_and_the_fill_start_before_each_batch(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    _batch(monkeypatch, 4)
    ch.add(1, 2, 3, 4, 5)
    ch.method(vi.HNSW)
    ch.begun()

    await build.run_once()

    fills = ch.statements("INSERT INTO loom.chunk_vectors")
    assert [(f["after"], f["upto"]) for f in fills] == [
        ("", "doc://002"),
        ("doc://002", "doc://004"),
        ("doc://004", "doc://005"),
    ]
    before = [(d["cursor"], stamp) for _, d, stamp in ch.builds[:3]]
    assert before == [
        ("", [vi.DROPPED_AT, vi.FILL_STARTED_AT]),
        ("doc://002", [vi.FILL_STARTED_AT]),
        ("doc://004", [vi.FILL_STARTED_AT]),
    ]
    order = [sql for _, sql, _, _ in ch.calls if sql in (S.write_build, repo.FILL)]
    assert order[:6] == [S.write_build, repo.FILL] * 3


async def test_a_pass_out_of_budget_resumes_from_the_cursor(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    _batch(monkeypatch, 2)
    ch.add(1, 2, 3)
    ch.method(vi.HNSW)
    ch.begun()
    clock = ManualClock()
    monkeypatch.setattr(engine.time, "monotonic", clock.monotonic)
    ch.after_fill = lambda: clock.advance(1000)

    await build.run_once()  # one batch, then the budget is spent
    assert ch.state().detail["cursor"] == "doc://001"
    assert ch.index[SCOPE] == _doc(1)
    ch.after_fill = None
    await build.run_once()
    assert sorted(ch.index[SCOPE]) == sorted(_doc(1) + _doc(2) + _doc(3))
    assert _drops(ch) == 0  # the partition held no row at the drop, and none after


async def test_an_address_with_more_chunks_than_a_batch_is_copied_in_several_statements(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A batch ends on an address, so one document can hold more chunks than a batch.
    No statement copies more than a batch of rows: the same range is walked again
    until it lacks nothing, and only then does the cursor move."""
    _batch(monkeypatch, 2)
    ch.chunks[SCOPE] = dict.fromkeys(_doc(1, chunks=5) + _doc(2), True)
    ch.method(vi.HNSW)
    ch.begun()
    copied: list[int] = []
    ch.after_fill = lambda: copied.append(len(ch.index[SCOPE]))

    await build.run_once()

    fills = ch.statements("INSERT INTO loom.chunk_vectors")
    assert [(f["after"], f["upto"], f["rows"]) for f in fills] == [
        ("", "doc://001", 2),
        ("", "doc://001", 2),
        ("", "doc://001", 2),
        ("doc://001", "doc://002", 2),
    ]
    assert copied == [2, 4, 5, 7]
    assert sorted(ch.index[SCOPE]) == sorted(_doc(1, chunks=5) + _doc(2))
    await _until(ch, vi.READY)


async def test_no_fill_starts_once_the_method_row_is_gone(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A namespace erasure deletes the namespace's state rows after its own waited
    drop. The walk reads the state before each fill statement, so none starts for a
    namespace with no `method` row; the sweep drops what an earlier one copied, and
    the next sweep deletes the `build` row the walk left."""
    _batch(monkeypatch, 2)
    ch.add(1, 2, 3)
    ch.method(vi.HNSW)
    ch.begun()
    ch.after_fill = lambda: ch.rows[SCOPE].update(method="", method_age_ms=0)

    await build.run_once()

    assert len(ch.statements("INSERT INTO loom.chunk_vectors")) == 1
    assert ch.index[SCOPE] == [] and _drops(ch) == 1
    ch.after_fill = None
    await build.run_once()
    assert len(ch.statements("INSERT INTO loom.chunk_vectors")) == 1
    assert SCOPE not in ch.rows


async def test_ready_needs_a_catch_up_pass_that_inserts_nothing(ch: _CH) -> None:
    """A chunk written with no index row while the build filled is copied by the
    catch-up walk, and the build is ready only after a walk that copied nothing."""
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.begun()
    await build.run_once()
    ch.add(3)  # a write that had not read the method yet
    ch.elapse(120)

    await build.run_once()
    state = ch.state()
    assert state.build == vi.BUILDING and state.detail["phase"] == vi.PHASE_CATCH_UP
    assert set(_doc(3)) <= set(ch.index[SCOPE])
    await build.run_once()
    assert ch.state().build == vi.READY
    assert len(ch.statements("INSERT INTO loom.chunk_vectors")) == 2  # the fill, the catch-up


async def test_the_build_waits_for_the_graphs(ch: _CH) -> None:
    """Over the rescoring bound the build stays `building`: ClickHouse's merges have
    graphs to build, and the pass asks for none."""
    ch.add(1)
    ch.method(vi.HNSW)
    ch.begun()
    ch.estimate = vi.RESCORING_BOUND_ROWS
    await build.run_once()
    ch.elapse(120)
    await build.run_once()
    state = ch.state()
    assert (state.build, state.detail["phase"]) == (vi.BUILDING, vi.PHASE_SETTLE)
    assert state.detail["estimate"] == vi.RESCORING_BOUND_ROWS
    ch.estimate = vi.RESCORING_BOUND_ROWS - 1
    await build.run_once()
    assert ch.state().build == vi.READY


async def test_a_duplicate_key_rebuilds(ch: _CH) -> None:
    """Two fills that both inserted a row leave a key twice: the uniqueness check
    starts the build again from an empty partition, which a later turn drops."""
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.begun()
    ch.twice = True
    await build.run_once()
    assert len(ch.index[SCOPE]) == 8
    ch.elapse(120)

    await build.run_once()

    assert _drops(ch) == 0 and ch.state().build == vi.BUILDING
    assert ch.state().detail["phase"] == vi.PHASE_DROP
    ch.elapse(vi.SEARCH_HOLD_SECONDS)
    await build.run_once()
    assert _drops(ch) == 1
    assert sorted(ch.index[SCOPE]) == sorted(_doc(1) + _doc(2))
    await _until(ch, vi.READY)


async def test_a_graph_larger_than_the_cache_fails_with_both_figures(ch: _CH) -> None:
    """The graphs of every ready namespace plus this one must fit 80% of the cache."""
    ch.add(1)
    ch.method(vi.HNSW)
    ch.method(vi.HNSW, scope=(ORG, "other"))
    ch.rows[(ORG, "other")].update(
        build=vi.FAILED, build_detail=json.dumps({"reset": 0, "graph_bytes": 10**12})
    )
    other = ("o2", "ready")  # the cache is ClickHouse's: every org's graphs share it
    ch.add(7, scope=other)
    ch.method(vi.HNSW, scope=other)
    ch.ready(scope=other, graph_bytes=500)
    ch.cache_bytes, ch.graph_bytes = 1000, {SCOPE: 301, other: 500}

    await _until(ch, vi.FAILED, step_s=120)

    d = ch.state().detail
    assert (d["reason"], d["graph_bytes"], d["cache_bytes"]) == (vi.CACHE_TOO_SMALL, 801, 1000)
    # The check is taken again on every pass: while the graphs do not fit, the row
    # says `failed` with the figures of the last check, and the recall check is not run.
    ch.elapse(300)
    ch.cache_bytes = 1001
    await build.run_once()
    state = ch.state()
    assert (state.build, state.build_age_ms) == (vi.FAILED, 0)
    assert (state.detail["graph_bytes"], state.detail["cache_bytes"]) == (801, 1001)
    assert [c for c in ch.calls if c[1] == repo.NEAREST_KEYS] == []
    # A larger cache is room no reset announces: the build goes on.
    ch.cache_bytes = 1002
    await build.run_once()
    state = ch.state()
    assert state.build == vi.READY and state.detail["graph_bytes"] == 301
    assert "reason" not in state.detail and "cache_bytes" not in state.detail
    assert state.detail["checked_recall"] == 1.0 and state.ages_ms[vi.READY_AT] == 0


def _written_of(ch: _CH, namespace: str) -> list[str]:
    """The value of each `build` row written for one namespace, in order."""
    written = ch.statements("INSERT INTO loom.chunk_vector_state")
    return [p["value"] for p in written if p["ns"] == namespace]


async def test_a_failed_build_is_left_as_it_is_by_a_pass_with_no_budget_for_the_check(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The check is work a pass starts only inside its budget. When an earlier
    namespace's fill used it, the row that failed for the cache is not written: it
    keeps `failed`, its reason and both figures of the last check."""
    filling = (ORG, "a")  # its turn comes first, in the order of the read
    ch.add(1)
    ch.method(vi.HNSW)
    ch.settling()
    ch.cache_bytes, ch.graph_bytes = 1000, {SCOPE: 801}
    await build.run_once()
    failed = ch.state()
    assert (failed.build, failed.detail["reason"]) == (vi.FAILED, vi.CACHE_TOO_SMALL)
    ch.add(1, 2, scope=filling)
    ch.method(vi.HNSW, scope=filling)
    ch.begun(scope=filling)
    clock = ManualClock()
    monkeypatch.setattr(engine.time, "monotonic", clock.monotonic)
    ch.after_fill = lambda: clock.advance(1000)
    ch.elapse(60)

    await build.run_once()

    assert ch.index[filling] == _doc(1) + _doc(2)  # the fill that used the budget
    assert _written_of(ch, NS) == [vi.FAILED]
    state = ch.state()
    assert (state.build, state.build_age_ms, state.detail) == (vi.FAILED, 60_000, failed.detail)
    # A pass with budget takes the check again.
    ch.after_fill = None
    await build.run_once()
    assert _written_of(ch, NS) == [vi.FAILED, vi.FAILED] and ch.state().build_age_ms == 0


async def test_each_build_written_as_failed_is_counted_by_index_and_reason(ch: _CH) -> None:
    """`loom.vector_index.failed_builds_total` exports these counts. Each reason of the
    index reads 0 from its first pass, so the first failure moves the rule's increase,
    and every pass that fails the check again adds one."""
    room = (DOCUMENT_INDEX.index_name, vi.CACHE_TOO_SMALL)
    recall = (DOCUMENT_INDEX.index_name, vi.RECALL_CHECK_FAILED)
    before = engine.failed_builds()
    ch.add(1)
    ch.method(vi.HNSW)
    ch.settling()
    ch.cache_bytes, ch.graph_bytes = 1000, {SCOPE: 801}

    await build.run_once()

    counts = engine.failed_builds()
    assert ch.state().build == vi.FAILED
    assert counts[room] == before.get(room, 0) + 1
    assert counts[recall] == before.get(recall, 0)
    ch.elapse(60)
    await build.run_once()
    assert engine.failed_builds()[room] == before.get(room, 0) + 2
    ch.cache_bytes = 1002
    ch.elapse(60)
    await build.run_once()
    assert ch.state().build == vi.READY
    assert engine.failed_builds()[room] == before.get(room, 0) + 2


async def test_a_build_failed_for_room_an_index_built_again_gives_back_goes_on(
    ch: _CH,
) -> None:
    """The cache check counts every ready index, among them a stale one whose turn
    comes later in the pass and builds it again. The build that failed for its graph
    takes the check again on the next pass, with no reset of its own."""
    early, late = (ORG, "a"), (ORG, "b")  # the turns of one pass, in the order of the read
    ch.add(1, scope=early)
    ch.method(vi.HNSW, scope=early)
    ch.settling(scope=early)  # a build at its checks
    ch.add(7, scope=late)
    ch.method(vi.HNSW, scope=late)
    ch.ready(scope=late, age_s=vi.STAMP_FRESH_SECONDS + 1, graph_bytes=700)
    ch.rows[late]["reset"] = 9  # an erasure reset it: it is built again
    ch.cache_bytes, ch.graph_bytes = 1000, {early: 300, late: 700}

    await build.run_once()
    assert ch.state(early).build == vi.FAILED and ch.state(late).build == vi.BUILDING
    assert ch.state(early).detail["reason"] == vi.CACHE_TOO_SMALL
    ch.elapse(60)
    await build.run_once()

    state = ch.state(early)
    assert state.build == vi.READY and "reason" not in state.detail
    assert _written_of(ch, "a") == [vi.FAILED, vi.READY]
    # The index built again finds the cache taken: the two never are ready together.
    ch.elapse(120)
    for _ in range(3):
        await build.run_once()
        ch.elapse(60)
    assert ch.state(late).build == vi.FAILED and ch.state(early).build == vi.READY
    assert ch.state(late).detail["graph_bytes"] == 1000
    assert vi.READY not in _written_of(ch, "b")


async def test_two_builds_that_together_pass_the_cache_share_are_not_both_ready(
    ch: _CH,
) -> None:
    """Each graph fits alone and the two do not: the first to reach its checks is
    ready, the other fails and stays failed on every pass while the first is ready,
    and goes on once the first is turned off: no search reads its graph any more."""
    first, second = (ORG, "a"), (ORG, "b")
    for scope in (first, second):
        ch.add(1, scope=scope)
        ch.method(vi.HNSW, scope=scope)
        ch.settling(scope=scope)
    ch.cache_bytes, ch.graph_bytes = 1000, {first: 500, second: 500}

    for _ in range(3):
        await build.run_once()
        ch.elapse(60)
        assert (ch.state(first).build, ch.state(second).build) == (vi.READY, vi.FAILED)
    assert vi.READY not in _written_of(ch, "b")
    ch.method(vi.BRUTE_FORCE, scope=first)
    await build.run_once()

    assert (ch.state(first).build, ch.state(second).build) == (vi.OFF, vi.READY)
    assert "reason" not in ch.state(second).detail


@pytest.mark.parametrize("stale", ["a", "b"])
async def test_a_stale_index_keeps_its_room_in_the_cache_while_it_catches_up(
    ch: _CH, stale: str
) -> None:
    """An index that has been ready says `ready` again when its catch-up ends, with no
    cache check. Its graph is the one it had, so the row that says `building` in
    between still takes its room: a build that failed for that room stays failed,
    whether its turn comes before the stale index's or after it."""
    # The turns of one pass come in the order of the read: `a`, then `b`.
    building, caught_up = (ORG, "b" if stale == "a" else "a"), (ORG, stale)
    ch.add(1, scope=building)
    ch.method(vi.HNSW, scope=building)
    ch.settling(scope=building)  # a build at its checks
    ch.add(7, scope=caught_up)
    ch.method(vi.HNSW, scope=caught_up)
    ch.ready(scope=caught_up, age_s=vi.STAMP_FRESH_SECONDS + 1, graph_bytes=700)
    ch.add(8, scope=caught_up)  # written while nobody vouched
    ch.cache_bytes, ch.graph_bytes = 1000, {building: 300, caught_up: 700}

    await build.run_once()
    assert (ch.state(building).build, ch.state(caught_up).build) == (vi.FAILED, vi.BUILDING)
    assert ch.state(building).detail["graph_bytes"] == 1000
    assert set(_doc(8)) <= set(ch.index[caught_up])
    for _ in range(3):
        ch.elapse(60)
        await build.run_once()
        assert (ch.state(building).build, ch.state(caught_up).build) == (vi.FAILED, vi.READY)
        assert ch.state(building).detail["graph_bytes"] == 1000

    assert vi.READY not in _written_of(ch, building[1])
    assert _written_of(ch, caught_up[1])[:3] == [vi.BUILDING, vi.BUILDING, vi.READY]


async def test_an_index_being_built_again_takes_no_room_in_the_cache(ch: _CH) -> None:
    """The cache check counts the graphs of ready indexes. One that a reset sent back
    to `building` earlier in the pass no longer counts, so it cannot fail a namespace
    whose own graph fits."""
    first = (ORG, "a")  # ready indexes take their turn first, in the order of the read
    ch.add(7, scope=first)
    ch.method(vi.HNSW, scope=first)
    ch.ready(scope=first, graph_bytes=700)
    ch.rows[first]["reset"] = 9  # an erasure reset it: it is built again
    ch.add(1)
    ch.method(vi.HNSW)
    ch.settling()  # a build at its checks
    ch.cache_bytes, ch.graph_bytes = 1000, {first: 700, SCOPE: 300}

    await build.run_once()

    assert ch.state(first).build == vi.BUILDING
    assert ch.state().build == vi.READY and "reason" not in ch.state().detail


async def test_a_recall_check_below_the_floor_fails_with_the_value(ch: _CH) -> None:
    ch.add(1, 2, 3)
    ch.method(vi.HNSW)
    ch.blind_index = True

    await _until(ch, vi.FAILED, step_s=120)

    d = ch.state().detail
    assert (d["reason"], d["checked_recall"]) == (vi.RECALL_CHECK_FAILED, 0.0)
    searched = [c for c in ch.calls if c[1] == repo.NEAREST_KEYS]
    assert len(searched) == 6  # every stored vector, up to thirty
    assert searched[0][3] == {
        "vector_search_with_rescoring": 1,
        "hnsw_candidate_list_size_for_search": vi.SEARCH_CANDIDATE_LIST,
        "max_execution_time": vi.VERIFY_READ_SECONDS,
    }
    # Each asks for the candidates of a search's default page and keeps its page and
    # the spare keys of them, without the vector's own chunk.
    params = searched[0][2]
    assert (params["c"], params["k"]) == (vi.CANDIDATE_COUNT, 20)
    assert (params["of_uri"], params["of_idx"], params["of_v"]) == _doc(1)[0]
    # The vector is named by its key: none is read into the process or sent from it.
    sent = [p for kind, _, p, _ in ch.calls if kind == "read"]
    assert not any("q" in p or "embedding" in p for p in sent)


async def test_a_stale_index_is_not_sent_through_the_checks_again(ch: _CH) -> None:
    """Nothing the time without a stamp can change is the checks': a missing row is the
    catch-up's and a dead row the audit's. So an index that was ready is not failed by
    a cache that other namespaces filled since, nor by dead rows that take a sampled
    vector's candidates: it catches up, is counted, and says `ready` again."""
    ch.add(*range(100, 200))
    ch.method(vi.HNSW)
    ch.ready(age_s=vi.STAMP_FRESH_SECONDS + 1)
    ch.add(*range(20), live=False)  # 40 retired rows, under the dead-row bound
    ch.index[SCOPE] += [key for n in range(20) for key in _doc(n)]
    ch.blind_index = True  # a recall check would read 0.0
    ch.cache_bytes, ch.graph_bytes = 1000, {SCOPE: 900}  # a cache check would fail

    await build.run_once()

    state = ch.state()
    assert ch.written() == [vi.READY] and _drops(ch) == 0
    assert (state.detail["missing"], state.detail["dead"]) == (0, 40)
    assert "reason" not in state.detail and "phase" not in state.detail
    assert state.ages_ms[vi.AUDITED_AT] == 0 and state.ages_ms[vi.READY_AT] >= 600_000
    checks = (repo.NEAREST_KEYS, repo.EXACT_NEIGHBOURS, engine.INDEX_CACHE)
    assert [c for c in ch.calls if c[1] in checks] == []
    # The parts and the one candidate read, as every pass that vouches runs them.
    assert len([c for c in ch.calls if c[1] == repo.CANDIDATES_OF_STORED]) == 1
    assert state.detail["graph_bytes"] == 900


def _cut_after_two_vectors(ch: _CH, monkeypatch: pytest.MonkeyPatch) -> None:
    """A pass's budget is spent once it searched two sampled vectors."""
    clock = ManualClock()
    monkeypatch.setattr(engine.time, "monotonic", clock.monotonic)
    ch.after_search = lambda: clock.advance(60)


def _searched(ch: _CH) -> list[tuple[str, int]]:
    return [(c[2]["of_uri"], c[2]["of_idx"]) for c in ch.calls if c[1] == repo.NEAREST_KEYS]


async def test_a_recall_check_cut_by_the_budget_goes_on_in_the_next_pass(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The check searches thirty vectors, two statements each. A pass whose budget
    runs out between two of them writes the keys still to search and what the others
    found, and the next pass goes on with those keys: no vector is searched twice."""
    ch.add(1, 2, 3)
    ch.method(vi.HNSW)
    ch.settling()
    _cut_after_two_vectors(ch, monkeypatch)
    keys = [list(key) for key in sorted(ch.index[SCOPE])]

    await build.run_once()
    state = ch.state()
    assert state.build == vi.BUILDING
    assert state.detail["recall"] == {"left": keys[2:], "hits": 10, "wanted": 10}
    await build.run_once()
    assert ch.state().detail["recall"] == {"left": keys[4:], "hits": 20, "wanted": 20}
    await build.run_once()

    state = ch.state()
    assert state.build == vi.READY and state.detail["checked_recall"] == 1.0
    assert "recall" not in state.detail and "counted" not in state.detail
    assert _searched(ch) == [(uri, idx) for uri, idx, _ in keys]
    assert len([c for c in ch.calls if c[1] == repo.EXACT_NEIGHBOURS]) == 6
    # One sample, and before each pass that went on, one read of the keys it kept.
    assert len([c for c in ch.calls if c[1] == repo.SAMPLE]) == 1
    assert [c[2]["keys"] for c in ch.calls if c[1] == repo.HELD_KEYS] == [
        [tuple(key) for key in keys[2:]],
        [tuple(key) for key in keys[4:]],
    ]


def test_a_kept_sample_that_is_not_one_reads_as_none() -> None:
    """A `detail` whose kept sample is not the keys and the two sums starts the check
    with a new sample, as a `detail` that is not a JSON object starts the build."""
    kept = {"left": [["doc://a", 0, 1], ["doc://b", 3, 2]], "hits": 7, "wanted": 10}
    assert vi.kept_sample(kept, docs.parse_key) == ([("doc://a", 0, 1), ("doc://b", 3, 2)], 7, 10)
    for other in (None, ["doc://a"], {}, {"left": [["doc://a", 0]], "hits": 1, "wanted": 1}):
        assert vi.kept_sample(other, docs.parse_key) == ([], 0, 0)


async def test_a_chunk_written_between_two_passes_of_a_check_changes_no_sampled_vector(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A check scores one sample, drawn once. A chunk written while the check waits for
    its next pass would stand among the keys of a second draw, so the passes that
    follow search the keys the first one kept: each once, and none of another sample."""
    ch.add(2, 3, 4)
    ch.method(vi.HNSW)
    ch.settling()
    _cut_after_two_vectors(ch, monkeypatch)

    await build.run_once()
    sampled = sorted(ch.index[SCOPE])
    assert ch.state().detail["recall"]["left"] == [list(key) for key in sampled[2:]]
    ch.add(1)  # a document whose keys come before every sampled one
    ch.index[SCOPE] += _doc(1)
    await _until(ch, vi.READY)

    assert ch.state().detail["checked_recall"] == 1.0
    assert _searched(ch) == [key[:2] for key in sampled]
    assert len([c for c in ch.calls if c[1] == repo.SAMPLE]) == 1


async def test_a_kept_key_the_index_no_longer_holds_starts_the_check_over(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A check whose kept keys are not all in the index it reads draws a new sample and
    scores all of it: no `ready` row is written from the vectors a cut check had
    scored, and no sum holds vectors of two samples."""
    ch.add(1, 2, 3)
    ch.method(vi.HNSW)
    ch.settling()
    _cut_after_two_vectors(ch, monkeypatch)

    await build.run_once()
    assert ch.state().build == vi.BUILDING and len(_searched(ch)) == 2
    # The index, as the next pass reads it, holds the first document's keys only.
    ch.index[SCOPE] = _doc(1)
    ch.chunks[SCOPE] = dict.fromkeys(_doc(1), True)
    await build.run_once()

    state = ch.state()
    assert state.build == vi.READY and state.detail["checked_recall"] == 1.0
    assert "recall" not in state.detail
    assert _searched(ch)[2:] == [key[:2] for key in _doc(1)]
    assert len([c for c in ch.calls if c[1] == repo.SAMPLE]) == 2


async def test_a_cut_check_goes_on_with_a_sample_that_holds_a_key_twice(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A row that landed after the walk counted its range gives the index a key twice,
    and the sample both rows. The index holds every kept key, so a check cut before
    that key goes on with the keys it kept: it draws no second sample, and ends."""
    ch.add(1, 2, 3)
    ch.method(vi.HNSW)
    ch.settling()
    ch.index[SCOPE].append(_doc(3)[0])
    _cut_after_two_vectors(ch, monkeypatch)
    sampled = sorted(ch.index[SCOPE])
    assert sampled[4] == sampled[5] == _doc(3)[0]

    await build.run_once()
    assert ch.state().detail["recall"]["left"] == [list(key) for key in sampled[2:]]
    await build.run_once()
    assert ch.state().detail["recall"]["left"] == [list(key) for key in sampled[4:]]
    await _until(ch, vi.READY)

    assert ch.state().detail["checked_recall"] == 1.0
    assert _searched(ch) == [key[:2] for key in sampled]
    assert len([c for c in ch.calls if c[1] == repo.SAMPLE]) == 1


def test_a_pass_and_the_wait_after_it_end_inside_a_stamps_freshness() -> None:
    """A ready index is stamped by one pass and read at the start of the next. The
    supervisor cuts a pass at its deadline and waits the interval, so the two together
    are shorter than a stamp stays fresh, with the longest statement to spare."""
    row = next(w for w in registry._WORKERS if w.name == build.WORKER)
    assert row.cadence_seconds() == engine.PASS_INTERVAL_SECONDS
    deadline = registry.pass_deadline_seconds(build.WORKER)
    assert deadline == engine.MAX_PASS_SECONDS
    assert engine.MAX_PASS_SECONDS + row.cadence_seconds() < vi.STAMP_FRESH_SECONDS
    longest = max(vi.FILL_TIME_LIMIT_SECONDS, repo.FILL_SECONDS, vi.VERIFY_READ_SECONDS)
    assert engine.MAX_PASS_SECONDS + row.cadence_seconds() + longest <= vi.STAMP_FRESH_SECONDS
    assert engine.PASS_BUDGET_SECONDS + longest < engine.MAX_PASS_SECONDS


async def test_a_stale_index_takes_its_turn_after_the_fresh_ones(ch: _CH) -> None:
    """A fresh stamp is renewed before a stale index is walked: the walk may use the
    pass's budget, and the indexes a search trusts must not wait behind it."""
    stale, fresh = (ORG, "a"), (ORG, "b")
    for scope in (stale, fresh):
        ch.add(1, scope=scope)
        ch.method(vi.HNSW, scope=scope)
    ch.ready(scope=stale, age_s=vi.STAMP_FRESH_SECONDS + 1)
    ch.ready(scope=fresh, age_s=vi.STAMP_FRESH_SECONDS)

    await build.run_once()

    assert [p["ns"] for p in ch.statements("INSERT INTO loom.chunk_vector_state")] == ["b", "a"]


async def test_each_long_statement_runs_under_its_own_time_limit(ch: _CH) -> None:
    """The client drops a read at its class deadline and a write at its own, whatever
    `max_execution_time` the statement carries, unless a scope names another. The
    fill, the counts and the reads of the graph each open one of their own limit."""
    ch.add(1, 2)
    ch.method(vi.HNSW)
    await _until(ch, vi.READY)
    await build.run_once()  # the pass that vouches: one candidate read

    assert ch.scoped[repo.FILL] == repo.FILL_SETTINGS["max_execution_time"] == 100
    assert ch.scoped[repo.COUNTS_TAIL] == repo.COUNTS_SETTINGS["max_execution_time"] == 120
    assert ch.scoped[repo.CANDIDATES_OF_STORED] == vi.VERIFY_READ_SECONDS
    assert ch.scoped[repo.NEAREST_KEYS] == vi.VERIFY_READ_SECONDS
    # A statement with no limit of its own runs under the class deadline.
    assert ch.scoped[S.write_build] == ch.scoped[repo.MISSING] == 0.0
    assert statement_timeout_var.get() == 0.0


@pytest.mark.parametrize("left", ["ready", "turned_off", "orphan"])
async def test_a_stopped_pass_writes_no_stamp_and_drops_nothing(ch: _CH, left: str) -> None:
    """A pass the supervisor stopped, or whose process no longer holds a fresh lease,
    may be acting on rows another process has replaced: it writes no `build` row and
    drops no partition."""
    ch.add(1)
    if left == "ready":
        ch.method(vi.HNSW)
        ch.ready()
    elif left == "turned_off":
        ch.ready(fill_started_at=3600)
        ch.method(vi.BRUTE_FORCE)
    else:
        ch.index[SCOPE] = _doc(1)
    ctx = pass_context.begin(build.WORKER)
    ctx.stopped.set()

    try:
        with pytest.raises(pass_context.PassStopped):
            await build.run_once()
    finally:
        pass_context.clear()

    assert ch.builds == [] and _drops(ch) == 0
    assert ch.index[SCOPE] == _doc(1)


def test_recall_is_the_share_of_the_exact_neighbours_found() -> None:
    assert vi.neighbours_found({1: 0.1, 2: 0.2, 3: 0.4}, {1: 0.1, 2: 0.2, 9: 0.3}) == (2, 3)
    assert vi.neighbours_found({4: 0.1}, {4: 0.1, 5: 0.2}) == (1, 2)
    assert vi.neighbours_found({}, {}) == (0, 0)
    assert vi.neighbours_found({}, {1: 0.1}) == (0, 1)
    assert vi.recall(3, 5) == 3 / 5
    assert vi.recall(0, 0) == 1.0


def test_a_found_key_as_near_as_the_farthest_exact_neighbour_stands_for_one() -> None:
    """Chunks at one distance tie, and which of them the graph returns and the exact
    scan names is each statement's own choice once there are more of them than a read
    has candidates. A found key at the distance of the farthest exact neighbour is as
    good a neighbour as the one the scan named."""
    # More copies of one vector than candidates: no found key is one the scan named.
    copies = {f"copy-{n}": 0.0 for n in range(10)}
    others = {f"copy-{n}": 0.0 for n in range(500, 520)}
    assert vi.neighbours_found(others, copies) == (10, 10)
    assert vi.neighbours_found(dict(list(others.items())[:4]), copies) == (4, 10)
    # A nearer exact neighbour is found by its key alone: the ties stand for the
    # exact neighbours at their own distance, not for one the index missed.
    exact = {"near": 0.1, "tie-1": 0.5, "tie-2": 0.5}
    ties = {"tie-7": 0.5, "tie-8": 0.5, "tie-9": 0.5}
    assert vi.neighbours_found(ties, exact) == (2, 3)
    assert vi.neighbours_found({"near": 0.1, **ties}, exact) == (3, 3)
    assert vi.neighbours_found({"near": 0.1, "tie-1": 0.5, "far": 0.6}, exact) == (2, 3)
    # A key farther than every exact neighbour stands for none.
    assert vi.neighbours_found({"far": 0.6, "farther": 0.9}, exact) == (0, 3)


async def test_a_ready_build_is_vouched_for_each_pass(ch: _CH) -> None:
    """Verify: the parts, one candidate read with a stored vector, and the row
    written again, with every time of the build carried over."""
    ch.add(1)
    ch.method(vi.HNSW)
    ch.ready(age_s=70)
    ch.graph_bytes[SCOPE] = 77

    assert await build.run_once() == {vi.READY: 1, "swept": 0}

    assert ch.written() == [vi.READY] and ch.state().build_age_ms == 0
    assert ch.builds[0][2] == [] and ch.state().detail["graph_bytes"] == 77
    assert ch.statements("INSERT INTO loom.chunk_vector_state")[0]["keep"] == list(engine._TIMES)
    (read,) = [c for c in ch.calls if c[1] == repo.CANDIDATES_OF_STORED]
    assert (read[2]["of_uri"], read[2]["of_idx"], read[2]["of_v"]) == _doc(1)[0]
    assert read[3]["max_execution_time"] == vi.VERIFY_READ_SECONDS
    assert ch.statements("INSERT INTO loom.chunk_vectors") == [] and _drops(ch) == 0
    audit = (repo.MISSING, repo.COUNTS, repo.COUNTS_TAIL)
    assert [c for c in ch.calls if c[1] in audit] == []  # no audit yet


async def test_a_heartbeat_below_the_migration_newer_than_the_stamp_rebuilds(ch: _CH) -> None:
    """A process below the migration writes chunks with no index row and erases
    without the drop. While one is live nothing is vouched for; once it is gone, an
    index it beat after is built again."""
    ch.add(1)
    ch.method(vi.HNSW)
    ch.ready(age_s=60)
    ch.below = (5_000, True)

    await build.run_once()
    assert ch.builds == []  # live: no stamp, no build
    ch.elapse(120)
    ch.below = (125_000, False)  # its last beat is older than the stamp was: 180 s
    await build.run_once()

    assert ch.written()[0] == vi.BUILDING and ch.builds[0][1]["phase"] == vi.PHASE_DROP
    assert vi.READY not in ch.written()
    # A beat older than the stamp is one the index was verified after.
    ch.ready(age_s=60)
    ch.builds.clear()
    ch.below = (61_000, False)
    await build.run_once()
    assert ch.written() == [vi.READY]


async def test_an_unreadable_fleet_writes_no_stamp(ch: _CH) -> None:
    ch.add(1)
    ch.method(vi.HNSW)
    ch.ready()
    ch.below = RuntimeError("the fleet cannot be read")

    with pytest.raises(RuntimeError):
        await build.run_once()
    assert ch.builds == []


async def test_a_stamp_older_than_ten_minutes_catches_up_first(ch: _CH) -> None:
    """Nobody vouched for the index while the worker was away, so a chunk may be
    missing: the catch-up walk runs before the row says `ready` again."""
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.ready(age_s=601)
    ch.add(3)  # written while nobody audited

    await build.run_once()

    assert ch.written()[0] == vi.BUILDING and ch.builds[0][1]["phase"] == vi.PHASE_CATCH_UP
    assert _drops(ch) == 0 and set(_doc(3)) <= set(ch.index[SCOPE])
    await build.run_once()
    state = ch.state()
    assert state.build == vi.READY
    assert state.ages_ms[vi.READY_AT] >= 600_000  # it keeps the time it was first ready
    assert state.ages_ms[vi.AUDITED_AT] == 0 and state.detail["dead"] == 0
    assert "phase" not in state.detail and "cursor" not in state.detail
    # The audit row counts what the catch-up copied, in the walk before the one that
    # found nothing missing.
    assert state.detail["missing"] == 2 and "inserted" not in state.detail
    ch.audit_due()
    await build.run_once()
    assert ch.state().detail["missing"] == 0  # the count is of one audit


async def test_a_stale_catch_up_cut_by_the_budget_counts_every_row_it_copied(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A catch-up walk that copied rows and ran out of budget goes on from its cursor
    in the next pass, and is followed by another from the first address: the index is
    `ready` only after a walk that copied nothing, and its audit row counts the rows
    of every walk since the last one."""
    _batch(monkeypatch, 2)
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.ready(age_s=vi.STAMP_FRESH_SECONDS + 1)
    ch.add(3, 4, 5)  # written while nobody vouched
    clock = ManualClock()
    monkeypatch.setattr(engine.time, "monotonic", clock.monotonic)
    ch.after_fill = lambda: clock.advance(1000)

    await build.run_once()  # copies one batch, then the budget is spent
    state = ch.state()
    assert state.build == vi.BUILDING and state.detail["cursor"] == "doc://003"
    assert sorted(ch.index[SCOPE]) == sorted(_doc(1) + _doc(2) + _doc(3))
    ch.after_fill = None
    await build.run_once()  # copies the rest, from the cursor
    state = ch.state()
    assert (state.build, state.detail["phase"]) == (vi.BUILDING, vi.PHASE_CATCH_UP)
    assert (state.detail["cursor"], state.detail["inserted"]) == ("", 6)
    assert sorted(ch.index[SCOPE]) == sorted(key for n in range(1, 6) for key in _doc(n))
    counts = (repo.COUNTS, repo.COUNTS_TAIL)
    held = len(ch.calls)
    await build.run_once()

    state = ch.state()
    assert state.build == vi.READY and state.detail["missing"] == 6
    # The walk that ends the catch-up starts at the first address and copies nothing.
    after = [(sql, p) for _, sql, p, _ in ch.calls[held:] if sql in (repo.FILL, *counts)]
    assert after[0][0] in counts and after[0][1]["after"] == ""
    assert repo.FILL not in [sql for sql, _ in after]
    assert _drops(ch) == 0


async def test_a_catch_up_walk_that_ended_after_its_second_fill_is_walked_again(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whether a walk copied rows is read from the `build` row, which holds the copied
    count the walk began with. A pass that ends right after a walk's second fill
    leaves a row with the first fill's count, so the next pass, which finds nothing
    missing from the cursor on, walks again from the first address before `ready`."""
    _batch(monkeypatch, 2)
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.ready(age_s=vi.STAMP_FRESH_SECONDS + 1)
    ch.add(3, 4)  # written while nobody vouched
    fills: list[int] = []

    def the_second_fill_is_the_pass_s_last() -> None:
        fills.append(len(ch.index[SCOPE]))
        if len(fills) == 2:
            raise RuntimeError("the client dropped the statement after it committed")

    ch.after_fill = the_second_fill_is_the_pass_s_last

    assert (await build.run_once())["errors"] == 1
    state = ch.state()
    assert (state.build, state.detail["cursor"]) == (vi.BUILDING, "doc://003")
    assert sorted(ch.index[SCOPE]) == sorted(key for n in range(1, 5) for key in _doc(n))
    ch.after_fill = None
    await build.run_once()  # nothing is missing from the cursor on

    state = ch.state()
    assert (state.build, state.detail["phase"]) == (vi.BUILDING, vi.PHASE_CATCH_UP)
    assert state.detail["cursor"] == "" and vi.READY not in ch.written()
    held = len(ch.calls)
    await build.run_once()

    state = ch.state()
    assert state.build == vi.READY and len(fills) == 2
    assert "walk_from" not in state.detail and "inserted" not in state.detail
    counts = (repo.COUNTS, repo.COUNTS_TAIL)
    walked = [p["after"] for _, sql, p, _ in ch.calls[held:] if sql in counts]
    assert walked == ["", "doc://001", "doc://002", "doc://003", "doc://004"]


async def test_the_audit_fills_a_missing_chunk_and_counts_it(ch: _CH) -> None:
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.ready(audited_at=3601)
    ch.add(3)

    await build.run_once()

    state = ch.state()
    assert state.build == vi.READY and sorted(ch.index[SCOPE]) == sorted(
        _doc(1) + _doc(2) + _doc(3)
    )
    assert (state.detail["missing"], state.detail["dead"]) == (2, 0)
    assert state.ages_ms[vi.AUDITED_AT] == 0 and "cursor" not in state.detail
    # The fill start is written before the one insert, as in a build.
    assert [stamp for _, _, stamp in ch.builds] == [[vi.FILL_STARTED_AT], [vi.AUDITED_AT]]
    # An audit that finds nothing missing issues no insert and stamps no fill start.
    ch.audit_due()
    ch.builds.clear()
    await build.run_once()
    assert [stamp for _, _, stamp in ch.builds] == [[vi.AUDITED_AT]]
    assert len(ch.statements("INSERT INTO loom.chunk_vectors")) == 1
    assert ch.state().detail["missing"] == 0


async def test_the_audit_counts_the_index_one_batch_of_addresses_at_a_time(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No statement counts the whole partition: the walk counts the index rows of
    each batch it passes, and after the last address that holds a chunk every row
    that follows, where the rows of a deleted document lie."""
    _batch(monkeypatch, 4)
    ch.add(*range(1, 11))
    ch.method(vi.HNSW)
    ch.ready(audited_at=3601)
    ch.add(2, live=False)  # retired: two dead rows
    for key in _doc(10):
        del ch.chunks[SCOPE][key]  # deleted: two dead rows past the last chunk

    await build.run_once()

    counted = [(sql == repo.COUNTS_TAIL, p["after"], p.get("upto")) for _, sql, p, _ in ch.calls
               if sql in (repo.COUNTS, repo.COUNTS_TAIL)]  # fmt: skip
    assert counted == [
        (False, "", "doc://002"),
        (False, "doc://002", "doc://004"),
        (False, "doc://004", "doc://006"),
        (False, "doc://006", "doc://008"),
        (True, "doc://008", None),
    ]
    state = ch.state()
    assert state.build == vi.READY and state.detail["dead"] == 4
    assert "counted" not in state.detail and "cursor" not in state.detail


async def test_dead_rows_over_the_bound_rebuild(ch: _CH) -> None:
    """Index rows whose chunk is no longer live: at a fifth of the partition they
    stay, past it the index is built again."""
    ch.add(1, 2, 3, 4, 5)
    ch.method(vi.HNSW)
    ch.ready(audited_at=3601)
    ch.add(1, live=False)  # 2 of 10 rows

    await build.run_once()
    assert ch.written() == [vi.READY] and ch.state().detail["dead"] == 2
    ch.add(2, live=False)  # 4 of 10
    ch.audit_due()
    await build.run_once()

    # the index a search may still read keeps its rows until a later turn drops them
    assert ch.written()[1:] == [vi.BUILDING] and _drops(ch) == 0
    assert ch.builds[1][1]["phase"] == vi.PHASE_DROP
    ch.elapse(vi.SEARCH_HOLD_SECONDS)
    await build.run_once()
    assert _drops(ch) == 1
    await _until(ch, vi.READY)
    assert sorted(ch.index[SCOPE]) == sorted(_doc(3) + _doc(4) + _doc(5))


async def test_a_dead_row_in_a_build_older_than_seven_days_rebuilds(ch: _CH) -> None:
    ch.add(1, 2, 3, 4, 5)
    ch.method(vi.HNSW)
    ch.ready(audited_at=3601, ready_at=docs.DEAD_ROWS_SECONDS - 10)
    ch.add(1, live=False)

    await build.run_once()
    assert ch.written() == [vi.READY]  # two dead rows in a build under seven days old
    ch.elapse(20)
    ch.audit_due()
    await build.run_once()

    assert ch.written()[1] == vi.BUILDING and ch.builds[1][1]["phase"] == vi.PHASE_DROP


def _counted(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    reasons: list[str] = []
    monkeypatch.setattr(engine, "_count_build", lambda spec, reason: reasons.append(reason))
    return reasons


async def test_a_purge_request_newer_than_the_build_rebuilds_at_the_audit(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A purge request is answered by the next audit: one written before the build
    began is already answered, and one after it begins the build again. A request
    written while that build runs is answered by the next audit's rebuild."""
    reasons = _counted(monkeypatch)
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.ready()  # began 700 s ago, audited 600 s ago
    ch._row(SCOPE)["purge_age_ms"] = 800_000

    ch.audit_due()
    await build.run_once()
    assert ch.written() == [vi.READY] and reasons == []

    ch._row(SCOPE)["purge_age_ms"] = 100_000  # after the build began
    await build.run_once()  # the audit is not due: the index stays ready
    assert ch.written() == [vi.READY, vi.READY] and reasons == []

    ch.audit_due()
    await build.run_once()
    assert ch.written()[2] == vi.BUILDING and reasons == [vi.BEGAN_PURGE]
    ch._row(SCOPE)["purge_age_ms"] = 0  # a second request while it runs
    ch.elapse(vi.SEARCH_HOLD_SECONDS)
    await build.run_once()
    assert _drops(ch) == 1
    await _until(ch, vi.READY)
    assert reasons == [vi.BEGAN_PURGE]
    ch.audit_due()
    await build.run_once()
    assert reasons == [vi.BEGAN_PURGE, vi.BEGAN_PURGE]


async def test_a_windowed_purge_rebuilds_at_the_first_audit_after_its_window(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A windowed request newer than the build's start waits for its `due_at`: an audit
    before it leaves the index ready, the first one after it begins the build again. A
    `due_at` that does not read counts as passed."""
    reasons = _counted(monkeypatch)
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.ready()  # began 700 s ago
    ch._row(SCOPE)["purge_due_age_ms"] = 100_000
    ch._row(SCOPE)["purge_due_past_ms"] = -60_000  # its window closes in a minute

    ch.audit_due()
    await build.run_once()
    assert ch.written() == [vi.READY] and reasons == []

    ch._row(SCOPE)["purge_due_past_ms"] = 1
    ch.audit_due()
    await build.run_once()
    assert ch.written()[1] == vi.BUILDING and reasons == [vi.BEGAN_PURGE]


async def test_a_windowed_purge_on_a_failed_index_waits_for_its_window(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    reasons = _counted(monkeypatch)
    ch.add(1, 2, 3)
    ch.method(vi.HNSW)
    ch.blind_index = True
    await _until(ch, vi.FAILED, step_s=120)
    ch._row(SCOPE)["purge_due_age_ms"] = 0
    ch._row(SCOPE)["purge_due_past_ms"] = -1000
    ch.elapse(vi.AUDIT_SECONDS)
    await build.run_once()
    assert ch.state().build == vi.FAILED and reasons == [vi.RESET_SET]
    ch._row(SCOPE)["purge_due_past_ms"] = None  # unreadable: closed
    await build.run_once()
    assert ch.state().build == vi.BUILDING and reasons == [vi.RESET_SET, vi.BEGAN_PURGE]


async def test_a_purge_request_on_a_failed_index_drops_its_partitions(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed index is never audited, and writers still copy rows into it: a purge
    request newer than its build's start begins the build again once that start is an
    audit period old, and the turn after the hold drops the partition."""
    reasons = _counted(monkeypatch)
    ch.add(1, 2, 3)
    ch.method(vi.HNSW)
    ch.blind_index = True
    await _until(ch, vi.FAILED, step_s=120)
    assert _drops(ch) == 0 and ch.index[SCOPE]  # the first drop found an empty partition
    ch._row(SCOPE)["purge_age_ms"] = 0

    await build.run_once()  # the build began under an audit period ago
    assert ch.state().build == vi.FAILED and reasons == [vi.RESET_SET]

    ch.elapse(vi.AUDIT_SECONDS)
    await build.run_once()
    assert ch.state().build == vi.BUILDING and reasons == [vi.RESET_SET, vi.BEGAN_PURGE]
    ch.elapse(vi.SEARCH_HOLD_SECONDS)
    await build.run_once()
    assert _drops(ch) == 1


async def test_dead_rows_over_the_bound_count_a_worn_build(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    reasons = _counted(monkeypatch)
    ch.add(1, 2, 3, 4, 5)
    ch.method(vi.HNSW)
    ch.ready(audited_at=3601)
    ch.add(1, 2, live=False)
    await build.run_once()
    assert ch.written()[0] == vi.BUILDING and reasons == [vi.BEGAN_WORN]


async def test_turning_off_drops_after_the_wait(ch: _CH) -> None:
    """A namespace turned to `brute_force` keeps its partitions until every writer
    has read the method and no fill statement can still commit."""
    ch.add(1)
    ch.ready(fill_started_at=3600)
    ch.method(vi.BRUTE_FORCE, age_s=89)

    assert await build.run_once() == {"waiting": 1, "swept": 0}
    assert _drops(ch) == 0 and ch.builds == []
    ch.elapse(1)
    ch.times[SCOPE][vi.FILL_STARTED_AT] = 119_000
    await build.run_once()
    assert _drops(ch) == 0  # a fill statement may still commit
    ch.elapse(1)
    await build.run_once()

    assert _drops(ch) == 1 and ch.index[SCOPE] == []
    assert ch.builds == [(vi.OFF, {}, [])]
    # Off is where it stays: the next pass reads the state and nothing else.
    held = len(ch.calls)
    await build.run_once()
    assert [sql for _, sql, _, _ in ch.calls[held:]] == [S.build_states, repo.ORPHANS]


async def test_turning_off_waits_out_the_searches_whatever_a_write_may_take(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A search that read the method as `hnsw` reads the index for a cache period and
    a candidate read more: the partitions stay that long after the method row, also
    where a write's time limit is set shorter than that read's."""
    monkeypatch.setattr(engine, "whole_after_ms", lambda: 0)
    ch.add(1)
    ch.ready()
    ch.method(vi.BRUTE_FORCE, age_s=vi.SEARCH_HOLD_SECONDS - 1)

    assert await build.run_once() == {"waiting": 1, "swept": 0}
    assert _drops(ch) == 0
    ch.elapse(1)
    await build.run_once()
    assert _drops(ch) == 1 and ch.builds == [(vi.OFF, {}, [])]


async def test_an_erased_writes_reset_rebuilds_an_index_turned_on_again_before_its_drop(
    ch: _CH,
) -> None:
    """A write that an erasure overtook leaves its index row in a namespace whose
    method was turned off and whose partitions the build has still to drop, and writes
    a reset. Turned on again before that drop, the namespace holds a `ready` row that
    names an older reset than the newest: the pass vouches for nothing and begins a
    build, whose drop removes the row."""
    erased = ("doc://erased", 0, 1)
    ch.add(1, 2)
    ch.ready()
    ch.index[SCOPE].append(erased)  # the overtaken write's row; its chunk is gone
    ch.method(vi.BRUTE_FORCE, age_s=0)
    ch.reset(7)  # the overtaken write's

    assert await build.run_once() == {"waiting": 1, "swept": 0}
    assert ch.builds == [] and _drops(ch) == 0  # a search may still read the index
    ch.elapse(60)
    ch.method(vi.HNSW, age_s=0)
    await build.run_once()

    assert ch.written() == [vi.BUILDING] and not _vouched(ch.state())
    assert ch.builds[0][1]["reset"] == 7 and ch.builds[0][1]["phase"] == vi.PHASE_DROP
    await _until(ch, vi.READY, step_s=120)
    assert _drops(ch) == 1 and erased not in ch.index[SCOPE]
    assert sorted(ch.index[SCOPE]) == sorted(_doc(1) + _doc(2))


async def test_a_partition_with_no_method_row_is_dropped(ch: _CH) -> None:
    """Hourly: index rows of a namespace with no `method` row are dropped, and a
    `build` row with no `method` row beside it is deleted."""
    ch.add(1)
    ch.index[SCOPE] = _doc(1)  # what a build wrote after an erasure deleted the state
    ch.rows[(ORG, "gone")] = {**ch._row((ORG, "gone")), "build": vi.BUILDING}
    ch.index[(ORG, "kept")] = _doc(2)
    ch.method(vi.BRUTE_FORCE, scope=(ORG, "kept"))
    ch.rows[(ORG, "kept")]["build"] = vi.OFF

    assert await build.run_once() == {"swept": 2}

    assert ch.index == {SCOPE: [], (ORG, "kept"): _doc(2)}
    assert (ORG, "gone") not in ch.rows
    assert [c[2] for c in ch.calls if c[0] == "delete"] == [{"org": ORG, "ns": "gone"}]


async def test_a_pass_with_no_indexed_namespace_is_the_state_read(ch: _CH) -> None:
    """No namespace's method is `hnsw`: the pass is one read of the state table, and
    once an hour a read of the index table's partitions."""
    ch.method(vi.BRUTE_FORCE, scope=(ORG, "plain"))
    ch.rows[(ORG, "plain")]["build"] = vi.OFF
    now = 1_000_000.0

    for last_sweep, expected in (
        (now - 60, [S.build_states]),
        (now - 3600, [S.build_states, repo.ORPHANS]),
        ("", [S.build_states, repo.ORPHANS]),
    ):
        ch.calls.clear()
        ctx = pass_context.begin(build.WORKER, resume_cursor=str(last_sweep))
        try:
            with pytest.MonkeyPatch.context() as m:
                m.setattr(engine.time, "time", lambda: now)
                assert await build.run_once() in ({}, {"swept": 0})
        finally:
            pass_context.clear()
        assert [sql for _, sql, _, _ in ch.calls] == expected
        # The cursor names the last sweep: a pass that does not sweep sets none, and
        # the supervisor keeps the one it holds.
        assert ctx.cursor == ("" if len(expected) == 1 else str(int(now)))


async def test_the_worker_issues_only_inserts_and_partition_drops_on_the_index_table(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Over a whole life (build, audit, rebuild, turning off, the sweep) every
    statement that changes `loom.chunk_vectors` is the fill's `INSERT` or the erasure
    step's `DROP PARTITION ID`: never a row delete, a mutation or a merge request."""
    _batch(monkeypatch, 2)
    ch.add(1, 2, 3, 4, 5)
    ch.method(vi.HNSW)
    await _until(ch, vi.READY)
    ch.add(1, 2, live=False)
    ch.add(6)
    ch.audit_due()
    await build.run_once()  # the audit, which starts a rebuild
    assert ch.state().build == vi.BUILDING
    await _until(ch, vi.READY)
    ch.elapse(120)
    ch.method(vi.BRUTE_FORCE)
    await build.run_once()
    ch.index[(ORG, "orphan")] = _doc(9)
    await build.run_once()

    changing = re.compile(r"\b(INSERT INTO|ALTER TABLE|DELETE FROM|OPTIMIZE TABLE|TRUNCATE)\b")
    issued = {
        sql
        for kind, sql, _, _ in ch.calls
        if kind == "execute" and "loom.chunk_vectors" in sql and changing.search(sql)
    }
    assert issued == {repo.FILL, steps_index_vectors.DROP_PARTITION}
    assert repo.FILL.startswith("INSERT INTO loom.chunk_vectors ")
    assert "DROP PARTITION ID" in steps_index_vectors.DROP_PARTITION
    assert ch.index == {SCOPE: [], (ORG, "orphan"): []}
    # And no module of the build names a row delete, a mutation or a merge of the table.
    for path in (
        "server/knowledge/store/vector_index.py",
        "server/knowledge/app/vector_index_build.py",
        "server/knowledge/workers/vector_index.py",
        "server/core/vectors/index/build.py",
        "server/core/vectors/index/state.py",
    ):
        text = (ROOT / path).read_text()
        assert not re.search(
            r"(DELETE\s+FROM|ALTER\s+TABLE|OPTIMIZE\s+TABLE|TRUNCATE(\s+TABLE)?|UPDATE)\s+"
            r"loom\.chunk_vectors\b",
            text,
        ), path


def test_the_fill_statement_carries_its_time_limit_and_builds_no_graph() -> None:
    """A drop waits 120 s from a fill start, which is stamped before the statement
    begins: the statement is stopped with time to spare, and it names a row limit."""
    assert vi.FILL_TIME_LIMIT_SECONDS == 120
    assert repo.FILL_SETTINGS["max_execution_time"] == 100 < vi.FILL_TIME_LIMIT_SECONDS
    assert repo.FILL.endswith("LIMIT {rows:UInt32}")
    assert repo.FILL_SETTINGS["materialize_skip_indexes_on_insert"] == 0
    assert "SETTINGS" not in repo.CANDIDATES  # 26.4 refuses a bound parameter there


# --- the statements, on clickhouse-local ---

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
_USE = ["USE loom"]


class _Local:
    """The tables kept under `path`, each statement a clickhouse-local run."""

    def __init__(self, path: Path, *tables: str) -> None:
        self.path = path
        run(["SET enable_quantized_codec = 1", *(ddl(t) for t in tables)], "SELECT 1", path=path)

    def run(self, sql: str, **params: Any) -> list[dict[str, Any]]:
        return run(_USE, sql, params, path=self.path)


_CHUNK = (
    "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, embedding_model, "
    "embedding_dim, embedding, doc_version, doc_superseded_at, agent, user_id, session_id) "
    "SELECT 'o', {ns:String}, {uri:String}, 0, 'text', {model:String}, {dim:UInt16}, "
    f"if({{stored:Bool}}, {VECTOR}, []), {{v:UInt64}}, "
    "if({superseded:Bool}, now(), NULL), 'a1', 'u1', 's1'"
)
_RETIRE = (
    "INSERT INTO loom.chunk_supersessions (org, namespace, embedding_model, source_uri, "
    "doc_version, superseded_at) SELECT 'o', 'docs', 'm', {uri:String}, 1, now()"
)
_INDEXED = (
    "SELECT source_uri, doc_version, agent, user_id, session_id, length(embedding) AS width "
    "FROM loom.chunk_vectors WHERE org = 'o' ORDER BY source_uri, doc_version"
)


@needs_clickhouse
def test_the_fill_copies_live_chunks_of_the_index_width_only(tmp_path: Path) -> None:
    """Only a live chunk of the namespace, the model and the index's width, inside the
    range, with no index row yet, is copied, once, with its identity columns."""
    ch = _Local(tmp_path, "chunks", "chunk_supersessions", "chunk_vectors")

    def chunk(uri: str, **over: Any) -> None:
        row = {"ns": "docs", "model": "m", "dim": 3072, "stored": True, "v": 1, "superseded": False}
        ch.run(_CHUNK, uri=uri, **{**row, **over})

    chunk("doc://b-live")
    chunk("doc://c-twice")
    chunk("doc://c-twice")  # the key in two chunk rows: one index row
    chunk("doc://d-retired")
    ch.run(_RETIRE, uri="doc://d-retired")
    chunk("doc://e-superseded", superseded=True)
    chunk("doc://f-other-model", model="m2")
    chunk("doc://g-other-width", dim=1536)
    chunk("doc://i-other-namespace", ns="other")
    chunk("doc://j-indexed")
    chunk("doc://k-new-version", v=1, superseded=True)
    chunk("doc://k-new-version", v=2)
    chunk("doc://z-past-the-range")
    span = {"org": "o", "ns": "docs", "model": "m", "dim": 3072}
    ch.run(repo.FILL, **span, after="doc://i", upto="doc://j-indexed", rows=9)  # one indexed row
    assert [r["source_uri"] for r in ch.run(_INDEXED)] == ["doc://j-indexed"]

    lacking = ch.run(repo.MISSING, **span, after="doc://a", upto="doc://y")
    # A statement copies at most `rows` of them; the next one copies the rest.
    ch.run(repo.FILL, **span, after="doc://a", upto="doc://y", rows=2)
    assert len(ch.run(_INDEXED)) == 3
    assert int(ch.run(repo.MISSING, **span, after="doc://a", upto="doc://y")[0]["n"]) == 1
    ch.run(repo.FILL, **span, after="doc://a", upto="doc://y", rows=2)

    assert int(lacking[0]["n"]) == 3
    indexed = [
        {**r, "doc_version": int(r["doc_version"]), "width": int(r["width"])}
        for r in ch.run(_INDEXED)
    ]
    assert indexed == [
        {"source_uri": uri, "doc_version": v, "agent": "a1", "user_id": "u1"}
        | {"session_id": "s1", "width": 3072}
        for uri, v in (
            ("doc://b-live", 1),
            ("doc://c-twice", 1),
            ("doc://j-indexed", 1),
            ("doc://k-new-version", 2),
        )
    ]
    # Run again, it copies nothing.
    assert int(ch.run(repo.MISSING, **span, after="doc://a", upto="doc://y")[0]["n"]) == 0
    ch.run(repo.FILL, **span, after="doc://a", upto="doc://y", rows=9)
    assert len(ch.run(_INDEXED)) == 4
    # The retired document's row would be a dead row; the counts say so.
    ch.run(_RETIRE, uri="doc://b-live")
    scope = {"org": "o", "ns": "docs", "model": "m"}
    counts = ch.run(repo.COUNTS, **scope, after="doc://a", upto="doc://j")[0]
    assert {k: int(v) for k, v in counts.items()} == {"n": 2, "keys": 2, "dead": 1}
    # The range with no end holds what follows; a row of the key a second time, and a
    # row whose chunk is gone, are counted there.
    ch.run(_TURNED, ns="docs", model="m", uri="doc://k-new-version", v=2, turn=0.0)
    ch.run(_TURNED, ns="docs", model="m", uri="doc://zz-no-chunk", v=1, turn=0.0)
    counts = ch.run(repo.COUNTS_TAIL, **scope, after="doc://j")[0]
    assert {k: int(v) for k, v in counts.items()} == {"n": 4, "keys": 3, "dead": 1}
    (end,) = ch.run(repo.BATCH_END, org="o", ns="docs", model="m", after="doc://d", n=3)
    assert (end["upto"], int(end["n"])) == ("doc://g-other-width", 3)


# An index row whose vector is `turn` away from the first axis: the larger, the farther
# from a vector along that axis.
_TURNED = (
    "INSERT INTO loom.chunk_vectors (org, namespace, embedding_model, source_uri, chunk_idx, "
    "doc_version, embedding) SELECT 'o', {ns:String}, {model:String}, {uri:String}, 0, "
    "{v:UInt64}, arrayMap(i -> toFloat32(multiIf(i = 0, 1, i = 1, {turn:Float32}, 0)), "
    "range(3072)) SETTINGS materialize_skip_indexes_on_insert = 0"
)


@needs_clickhouse
def test_the_nearest_keys_are_the_live_candidates_each_once_without_the_own_chunk(
    tmp_path: Path,
) -> None:
    """Of a vector's candidates the statement keeps the keys nearest first, each once,
    without a retired version and without the chunk the vector came from; a retired
    row still takes one of the candidates, so fewer of them leave fewer keys."""
    ch = _Local(tmp_path, "chunk_supersessions", "chunk_vectors")
    held = [
        ("doc://own", 2, 0.0),
        ("doc://own", 1, 0.0),  # the version before it, retired
        ("doc://a", 1, 0.1),
        ("doc://a", 1, 0.1),  # the key in two index rows: kept once
        ("doc://b-retired", 1, 0.2),
        ("doc://c", 1, 0.3),
        ("doc://d", 1, 0.4),
    ]
    # The namespace's rows go in with one insert. They are one part, which no merge
    # touches, so the part holds no graph and the candidates are the exact nearest.
    ch.run(
        "INSERT INTO loom.chunk_vectors (org, namespace, embedding_model, source_uri, "
        "chunk_idx, doc_version, embedding) SELECT 'o', 'docs', 'm', r.1, 0, r.2, "
        "arrayMap(i -> toFloat32(multiIf(i = 0, 1, i = 1, r.3, 0)), range(3072)) "
        f"FROM (SELECT arrayJoin({held!r}) AS r) "
        "SETTINGS materialize_skip_indexes_on_insert = 0"
    )
    ch.run(_RETIRE, uri="doc://own")
    ch.run(_RETIRE, uri="doc://b-retired")
    for other in ({"ns": "other", "model": "m"}, {"ns": "docs", "model": "m2"}):
        ch.run(_TURNED, uri="doc://other", v=1, turn=0.0, **other)
    asked = {"org": "o", "ns": "docs", "idx": ["docs"], "model": "m"}
    own = {"of_uri": "doc://own", "of_idx": 0, "of_v": 2}

    def nearest(c: int, k: int) -> list[tuple[str, int]]:
        rows = ch.run(repo.NEAREST_KEYS, **asked, **own, c=c, k=k)
        assert all(int(r["chunk_idx"]) == 0 for r in rows)
        return [(r["source_uri"], int(r["doc_version"])) for r in rows]

    assert nearest(160, 20) == [("doc://a", 1), ("doc://c", 1), ("doc://d", 1)]
    assert nearest(160, 2) == [("doc://a", 1), ("doc://c", 1)]
    # Four candidates are the two versions of the own chunk and the key held twice.
    assert nearest(4, 20) == [("doc://a", 1)]
    flagged = ch.run(repo.CANDIDATES_OF_STORED, **asked, **own, c=160)
    assert len(flagged) == 7 and sum(int(r["retired"]) for r in flagged) == 2
    assert flagged[0]["source_uri"] == "doc://own" and float(flagged[0]["distance"]) < 1e-6
    # The same rows as the candidate statement returns for that vector sent to it.
    sent = ch.run(repo.CANDIDATES, **asked, q=[1.0] + [0.0] * 3071, c=160)
    assert [(r["source_uri"], r["doc_version"], r["retired"]) for r in sent] == [
        (r["source_uri"], r["doc_version"], r["retired"]) for r in flagged
    ]
    # A key the index does not hold fails the statement: its vector reads as an empty
    # one, which no stored vector can be compared with.
    gone = {"of_uri": "doc://gone", "of_idx": 0, "of_v": 1, "c": 160, "k": 20}
    with pytest.raises(AssertionError, match="must have equal sizes"):
        ch.run(repo.NEAREST_KEYS, **asked, **gone)
    # With no row to compare, the statement is sound and returns nothing: ClickHouse
    # analyzes it on a table that holds no row of the key.
    assert ch.run(repo.NEAREST_KEYS, **{**asked, "ns": "none", "idx": ["none"]}, **gone) == []
    # So a check reads how many of the keys it kept the namespace's index holds: a key
    # in two rows once, and not one of another namespace, model or version.
    kept = [("doc://a", 0, 1), ("doc://c", 0, 1), ("doc://c", 0, 2), ("doc://other", 0, 1)]
    held = ch.run(repo.HELD_KEYS, org="o", ns="docs", model="m", keys=kept + [("doc://gone", 0, 1)])
    assert int(held[0]["n"]) == 2
    # The sample is a row per index row: the key in two rows comes twice, side by side.
    drawn = [r["source_uri"] for r in ch.run(repo.SAMPLE, org="o", ns="docs", model="m", n=30)]
    assert len(drawn) == 7 and drawn.count("doc://a") == 2
    assert drawn[drawn.index("doc://a") + 1] == "doc://a"


@needs_clickhouse
def test_chunks_of_one_vector_order_by_key_in_the_index_and_in_the_exact_scan(
    tmp_path: Path,
) -> None:
    """One text under thirty addresses is thirty chunks at distance zero from each
    other. Both statements break the tie by key, so the twenty keys kept of the
    candidates hold the exact ten, whichever chunk the vector came from."""
    ch = _Local(tmp_path, "chunks", "chunk_supersessions", "chunk_vectors")
    ch.run(
        "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, "
        "embedding_model, embedding_dim, embedding, doc_version) SELECT 'o', 'docs', "
        f"concat('doc://copy/', leftPad(toString(number), 2, '0')), 0, 'text', 'm', 3072, {VECTOR}, 1 "
        "FROM numbers(30)"
    )
    scope = {"org": "o", "ns": "docs", "model": "m"}
    ch.run(repo.FILL, **scope, dim=3072, after="", upto="doc://z", rows=100)
    uris = [f"doc://copy/{n:02d}" for n in range(30)]

    for own in (uris[0], uris[17], uris[29]):
        of = {"of_uri": own, "of_idx": 0, "of_v": 1}
        kept = ch.run(repo.NEAREST_KEYS, **scope, idx=["docs"], **of, c=160, k=20)
        exact = ch.run(repo.EXACT_NEIGHBOURS, **scope, dim=3072, **of, k=10)
        others = [uri for uri in uris if uri != own]
        assert [r["source_uri"] for r in exact] == others[:10]
        assert [r["source_uri"] for r in kept] == others[:20]
        # Both statements return the distance, and it is the same number in both.
        assert {float(r["distance"]) for r in kept} == {float(r["distance"]) for r in exact}
    assert repo.NEAREST_KEYS.startswith("SELECT source_uri, chunk_idx, doc_version, distance FROM ")
    assert repo.NEAREST_KEYS.endswith(
        "ORDER BY distance ASC, source_uri, chunk_idx, doc_version "
        "LIMIT 1 BY source_uri, chunk_idx, doc_version LIMIT {k:UInt32}"
    )
    assert repo.EXACT_NEIGHBOURS.endswith(
        "ORDER BY distance ASC, source_uri, chunk_idx, doc_version "
        "LIMIT 1 BY source_uri, chunk_idx, doc_version LIMIT {k:UInt32}"
    )


@needs_clickhouse
def test_more_copies_of_one_vector_than_candidates_still_find_every_neighbour(
    tmp_path: Path,
) -> None:
    """One text under thirty addresses, read with twelve candidates: which twelve of
    the thirty the read returns is ClickHouse's choice, and the exact scan names the
    ten smallest keys of them all. The kept keys are at the exact neighbours' distance,
    so the check counts every neighbour found, whichever copies came back."""
    ch = _Local(tmp_path, "chunks", "chunk_supersessions", "chunk_vectors")
    scope = {"org": "o", "ns": "docs", "model": "m"}
    # Two parts, the larger addresses first: the read does not meet the keys in order.
    for first in (15, 0):
        ch.run(
            "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, "
            "embedding_model, embedding_dim, embedding, doc_version) SELECT 'o', 'docs', "
            "concat('doc://copy/', leftPad(toString(number + {first:UInt32}), 2, '0')), 0, "
            f"'text', 'm', 3072, {VECTOR}, 1 FROM numbers(15)",
            first=first,
        )
        ch.run(repo.FILL, **scope, dim=3072, after="", upto="doc://z", rows=100)
    uris = [f"doc://copy/{n:02d}" for n in range(30)]

    def keyed(rows: list[dict[str, Any]]) -> dict[tuple[str, int, int], float]:
        return {repo._key(r): float(r["distance"]) for r in rows}

    for own in (uris[0], uris[17], uris[29]):
        of = {"of_uri": own, "of_idx": 0, "of_v": 1}
        kept = keyed(ch.run(repo.NEAREST_KEYS, **scope, idx=["docs"], **of, c=12, k=20))
        exact = keyed(ch.run(repo.EXACT_NEIGHBOURS, **scope, dim=3072, **of, k=10))
        assert [key[0] for key in exact] == [uri for uri in uris if uri != own][:10]
        # Twelve candidates, the vector's own chunk among them or not.
        assert len(kept) in (11, 12) and (own, 0, 1) not in kept
        assert vi.neighbours_found(kept, exact) == (10, 10)


@needs_clickhouse
def test_the_exact_scan_names_a_key_once_at_its_nearest_row(tmp_path: Path) -> None:
    """`loom.chunks` can hold one key in two live rows. The exact scan names the key
    once, at the distance of its nearer row, and the neighbour that follows takes the
    place the second row would have had. So a key the index does not return is a
    neighbour missed, whatever lies at the distance of its farther row."""
    ch = _Local(tmp_path, "chunks", "chunk_supersessions", "chunk_vectors")
    held = [
        ("doc://own", 0.0),
        ("doc://a", 0.1),
        ("doc://k-twice", 0.2),
        ("doc://b", 0.3),
        ("doc://k-twice", 0.35),  # the key's second live row, farther
        ("doc://x", 0.35),  # another chunk at that distance
        ("doc://z", 0.5),
    ]
    ch.run(
        "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, "
        "embedding_model, embedding_dim, embedding, doc_version) "
        "SELECT 'o', 'docs', r.1, 0, 'text', 'm', 3072, "
        "arrayMap(i -> toFloat32(multiIf(i = 0, 1, i = 1, r.2, 0)), range(3072)), 1 "
        f"FROM (SELECT arrayJoin({held!r}) AS r)"
    )
    ch.run(_TURNED, ns="docs", model="m", uri="doc://own", v=1, turn=0.0)
    asked = {"org": "o", "ns": "docs", "model": "m", "dim": 3072}
    own = {"of_uri": "doc://own", "of_idx": 0, "of_v": 1}

    rows = ch.run(repo.EXACT_NEIGHBOURS, **asked, **own, k=4)

    assert [r["source_uri"] for r in rows] == ["doc://a", "doc://k-twice", "doc://b", "doc://x"]
    exact = repo._distances(rows)
    twice, b = exact[("doc://k-twice", 0, 1)], exact[("doc://b", 0, 1)]
    assert exact[("doc://a", 0, 1)] < twice < b < exact[("doc://x", 0, 1)]
    # An index that returns every neighbour but the key held twice missed one of four.
    found = {key: distance for key, distance in exact.items() if key[0] != "doc://k-twice"}
    assert vi.neighbours_found(found, exact) == (3, 4)


def test_the_recall_check_filters_the_rows_the_candidate_statement_returned() -> None:
    """The candidate statement is the subquery, as it is: its `WHERE` holds
    partition-key columns only, and the retired rows leave after its `LIMIT`. A filter
    inside it would be applied after the graph and return a short page."""
    assert f" FROM ({repo.CANDIDATES_OF_STORED}) WHERE NOT retired " in repo.NEAREST_KEYS
    after_scope = repo.CANDIDATES.split("AND embedding_model = {model:String} ")[1]
    assert after_scope == "ORDER BY distance ASC LIMIT {c:UInt32}"
    # The build's read is that statement with a stored vector as its reference, taken
    # by a scalar subquery: the text after the reference is the candidate statement's.
    # The subquery is an aggregate, which has a value where no row holds the key.
    head, reference = "WITH (SELECT any(CAST(embedding AS Array(Float32))) ", "{q:Array(Float32)}"
    assert repo.CANDIDATES_OF_STORED.startswith(head)
    assert repo.CANDIDATES_OF_STORED.endswith(") AS q " + repo.CANDIDATES.replace(reference, "q"))
    assert reference not in repo.NEAREST_KEYS and reference not in repo.EXACT_NEIGHBOURS
    assert "embedding" not in repo.SAMPLE.split(" FROM ")[0]


_INDEX_ROWS = (
    "INSERT INTO loom.chunk_vectors (org, namespace, embedding_model, source_uri, chunk_idx, "
    f"doc_version, embedding) SELECT 'o', 'docs', 'm', toString(number), 0, 1, {VECTOR} "
    "FROM numbers({n:UInt32}) SETTINGS materialize_skip_indexes_on_insert = {graph:UInt8}"
)


@needs_clickhouse
def test_the_rescoring_estimate_counts_a_part_without_a_graph_at_its_full_size(
    tmp_path: Path,
) -> None:
    """A part that holds a graph adds the rows a candidate read rescores from it, at
    most; a part written without one adds every row, since ClickHouse scans it."""
    ch = _Local(tmp_path, "chunk_vectors")
    ch.run(_INDEX_ROWS, n=5, graph=1)
    ch.run(_INDEX_ROWS, n=4, graph=0)
    ids = [r["partition_id"] for r in ch.run(repo.PARTITION_IDS, org="o", ns="docs", model="m")]
    assert len(ids) == 1

    parts = ch.run(repo.PARTS, table="chunk_vectors", ids=ids, graph_rows=2)[0]

    assert (int(parts["parts"]), int(parts["n"])) == (2, 9)
    assert int(parts["estimate"]) == 2 + 4 and int(parts["graph_bytes"]) > 0
    assert int(ch.run(repo.PARTS, table="chunk_vectors", ids=ids, graph_rows=9)[0]["estimate"]) == 9
    assert vi.RESCORED_ROWS_PER_GRAPH == 2560


_STATE_ROW = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, detail, written_at) "
    "SELECT 'o', {ns:String}, {slot:String}, {value:String}, {detail:String}, "
    "now64(3) - toIntervalSecond({ago:Int32})"
)


@needs_clickhouse
def test_the_state_read_computes_every_age_and_a_write_carries_the_times(
    tmp_path: Path,
) -> None:
    """One row per namespace, each slot's newest row, with ClickHouse's own ages; a
    `build` row keeps the times of the row it replaces that the writer names, stamps
    the ones it asks for and lands as the newest."""
    ch = _Local(tmp_path, "chunk_vector_state")
    ch.run(_STATE_ROW, ns="docs", slot="method", value="hnsw", detail="{}", ago=100)
    ch.run(_STATE_ROW, ns="docs", slot="reset", value="", ago=50, detail='{"reason": "reembed"}')
    ch.run(
        _STATE_ROW,
        ns="erased",
        slot="reset",
        value="",
        ago=5,
        detail='{"drop": "pending", "reason": "erasure"}',
    )
    write = {"org": "o", "ns": "docs", "actor": "process:x"}

    ch.run(S.write_build, **write, value="building", detail='{"phase": "drop", "reset": 7}',
           keep=[], stamp=[vi.STARTED_AT, vi.FILL_STARTED_AT])  # fmt: skip
    ch.run(S.write_build, **write, value="building", detail='{"phase": "fill"}',
           keep=[vi.FILL_STARTED_AT, vi.STARTED_AT, vi.READY_AT], stamp=[vi.DROPPED_AT])  # fmt: skip

    states = {s.namespace: s for s in map(vi.index_state, ch.run(S.build_states))}
    assert set(states) == {"docs", "erased"}
    held = states["docs"]
    assert (held.method, held.build, held.reset_pending) == (vi.HNSW, vi.BUILDING, False)
    assert 99_000 <= held.method_age_ms < 160_000 and 0 <= held.build_age_ms < 60_000
    assert held.reset > 0
    assert {k: v for k, v in held.detail.items() if k not in engine._TIMES} == {"phase": "fill"}
    assert set(held.ages_ms) == {vi.STARTED_AT, vi.DROPPED_AT}
    assert 0 <= held.ages_ms[vi.DROPPED_AT] <= held.ages_ms[vi.STARTED_AT] < 60_000
    assert vi.FILL_STARTED_AT in held.detail  # carried: the drop of an erasure waits on it
    wait = ch.run(S.fill_wait, org="o", ns=["docs"])
    assert 60_000 < int(wait[0]["wait_ms"]) <= 120_000
    erased = states["erased"]
    assert (erased.method, erased.build, erased.reset_pending) == ("", "", True)
    assert erased.detail == {} and erased.ages_ms == {}
    one = vi.index_state(ch.run(S.build_state, org="o", ns="docs")[0])
    assert (one.reset, one.detail) == (held.reset, held.detail)
    assert ch.run(S.build_state, org="o", ns="none") == []
    # A write with nothing kept clears the times.
    ch.run(S.write_build, **write, value="off", detail="{}", keep=[], stamp=[])
    off = vi.index_state(ch.run(S.build_state, org="o", ns="docs")[0])
    assert (off.build, off.detail, off.ages_ms) == (vi.OFF, {}, {})


@needs_clickhouse
def test_the_orphans_are_the_namespaces_with_index_rows_and_no_method_row(
    tmp_path: Path,
) -> None:
    ch = _Local(tmp_path, "chunk_vector_state", "chunk_vectors")
    rows = (
        "INSERT INTO loom.chunk_vectors (org, namespace, embedding_model, source_uri, chunk_idx, "
        f"doc_version, embedding) SELECT {{org:String}}, {{ns:String}}, 'm', 'u', 0, 1, {VECTOR} "
        "SETTINGS materialize_skip_indexes_on_insert = 0"
    )
    for org, ns in (("o", "indexed"), ("o", "off"), ("o", "orphan"), ("o2", "indexed")):
        ch.run(rows, org=org, ns=ns)
    ch.run(_STATE_ROW, ns="indexed", slot="method", value="hnsw", detail="{}", ago=1)
    ch.run(_STATE_ROW, ns="off", slot="method", value="brute_force", detail="{}", ago=1)
    ch.run(_STATE_ROW, ns="orphan", slot="build", value="building", detail="{}", ago=1)

    assert ch.run(repo.ORPHANS) == [
        {"org": "o", "namespace": "orphan"},
        {"org": "o2", "namespace": "indexed"},
    ]


CAP = "knowledge_vector_index_max_namespaces_per_org"


async def test_the_cap_at_zero_drops_a_ready_index_after_the_wait(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the index turned off for the deployment a ready index gets no stamp. The
    pass writes a `building` row, which vouches for nothing, keeps the partitions
    while a search or a write that began before that row may still run and a fill
    statement can still commit, then drops them and writes `off`."""
    monkeypatch.setattr(settings, CAP, 0)
    ch.add(1)
    ch.method(vi.HNSW)
    ch.ready(fill_started_at=3600)
    assert _vouched(ch.state())

    assert await build.run_once() == {vi.BUILDING: 1, "swept": 0}
    assert ch.builds == [(vi.BUILDING, {"phase": vi.PHASE_DROP}, [vi.STARTED_AT])]
    assert _drops(ch) == 0 and not _vouched(ch.state())
    ch.elapse(89)
    assert await build.run_once() == {"waiting": 1, "swept": 0}
    ch.elapse(1)
    ch.times[SCOPE][vi.FILL_STARTED_AT] = 119_000
    assert await build.run_once() == {"waiting": 1, "swept": 0}  # a fill may still commit
    assert _drops(ch) == 0
    ch.elapse(1)
    assert await build.run_once() == {vi.OFF: 1, "swept": 0}

    assert _drops(ch) == 1 and ch.index[SCOPE] == []
    assert ch.written() == [vi.BUILDING, vi.OFF] and ch.state().method == vi.HNSW
    # Off is where it stays: no fleet read, no fill, no stamp and no drop while the cap is 0.
    held = len(ch.calls)
    await build.run_once()
    issued = [sql for _, sql, _, _ in ch.calls[held:]]
    assert issued[:2] == [S.build_states, repo.ORPHANS] and _drops(ch) == 1
    assert not any("loom.instances" in sql or sql in (S.write_build, repo.FILL) for sql in issued)


async def test_the_cap_at_zero_waits_from_the_row_a_build_began_with(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A build that was waiting to drop wrote the row no search trusts already: the
    wait counts from it, and no second row is written."""
    monkeypatch.setattr(settings, CAP, 0)
    ch.add(1)
    ch.method(vi.HNSW)
    ch.index[SCOPE] = _doc(1)
    ch.begun()  # 31 s ago

    assert await build.run_once() == {"waiting": 1, "swept": 0}
    assert ch.builds == [] and _drops(ch) == 0
    ch.elapse(59)
    assert await build.run_once() == {vi.OFF: 1, "swept": 0}
    assert _drops(ch) == 1 and ch.written() == [vi.OFF]


async def test_an_index_turned_on_again_is_built_from_an_empty_partition(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cap raised above 0: a namespace whose method stayed `hnsw` is built again."""
    monkeypatch.setattr(settings, CAP, 0)
    ch.add(1, 2)
    ch.method(vi.HNSW)
    ch.ready()
    await _until(ch, vi.OFF)

    monkeypatch.setattr(settings, CAP, 4)
    await _until(ch, vi.READY)

    assert sorted(ch.index[SCOPE]) == sorted(_doc(1) + _doc(2)) and _vouched(ch.state())


async def test_the_cap_at_zero_drops_again_what_a_late_writer_left(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hourly: index rows written after the drop, by a process that had not read the
    setting, are dropped. At any other cap an index that is off is left to its build."""
    ch.add(1)
    ch.method(vi.HNSW)
    ch.rows[SCOPE]["build"] = vi.OFF
    ch.index[SCOPE] = _doc(1)
    monkeypatch.setattr(settings, CAP, 0)

    assert await build.run_once() == {"swept": 0}

    assert _drops(ch) == 1 and ch.index[SCOPE] == [] and ch.builds == []


async def _life(ch: _CH) -> list[dict[str, int]]:
    """Four passes a minute apart: an index built from nothing to `ready`, one turned
    off, a `build` row whose `method` row is gone and index rows of a namespace with
    none."""
    ch.add(1, 2, 3)
    ch.method(vi.HNSW, age_s=0)
    ch.index[(ORG, "off")] = _doc(2)
    ch.method(vi.BRUTE_FORCE, scope=(ORG, "off"))
    ch.rows[(ORG, "off")]["build"] = vi.READY
    ch.rows[(ORG, "gone")] = {**ch._row((ORG, "gone")), "build": vi.BUILDING}
    ch.index[(ORG, "orphan")] = _doc(9)
    outcomes = []
    for _ in range(4):
        outcomes.append(await build.run_once())
        ch.elapse(60)
    return outcomes


async def test_a_namespace_that_holds_only_postings_rows_changes_no_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ClickHouse's build state groups every slot, so a namespace that holds only
    postings rows is an all-empty state there; Postgres's build-slot reads leave it
    out. Every pass, its own reads and its sweep answer, read and write the same with
    or without those states."""
    without = _install(monkeypatch, _CH())
    outcomes = await _life(without)
    padded = _CH()
    for scope in ((ORG, "postings"), ("p", "postings")):
        padded._row(scope)
    _install(monkeypatch, padded)

    assert await _life(padded) == outcomes
    assert [c[:3] for c in padded.calls] == [c[:3] for c in without.calls]
    assert padded.builds == without.builds and padded.index == without.index
    assert without.state().build == vi.READY and outcomes[0]["swept"] == 2
    assert padded.state((ORG, "off")).build == vi.OFF
