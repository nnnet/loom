"""A read's one read-your-writes decision under the Postgres authority: the barrier's
single statement reads, from one snapshot, the deliveries still owed and the write stamps
of each namespace the barrier captures, and the read goes sequentially when either says so
(`pg_validation.admit`, `pg_memory.barrier`). A search reads its namespaces' gap instead
(tests/unit/test_search_overlay.py) and waits here only for a namespace past the gap's
cap."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import pg, write_stamps
from server.core.ch import query_settings, sequential_reads, sequential_reads_active
from server.memory.api.models_crud import MemoryListInput
from server.memory.api.models_lifecycle import MemoryDefinitionsDisputesInput
from server.memory.app import (
    blacklist_sweep,
    definition_disputes,
    namespace_rollback,
    past_time,
    query,
)
from server.memory.app.search import pg_validation
from server.memory.store import pg_memory
from server.observability import degradations
from server.settings import settings

# The rows of the barrier's statement: a namespace behind, a stamp within the window, a
# parked delivery in a namespace it reads.
FRESH = {"kind": "fresh", "scope": None, "generation": None}
PARKED = {"kind": "parked", "scope": None, "generation": None}


def _behind(scope: str, generation: int) -> dict[str, Any]:
    return {"kind": "behind", "scope": scope, "generation": generation}


class _PG:
    """Records each statement and answers it with `rows`, or `value` for one value."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.value: Any = None
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.calls.append((sql, args))
        return self.rows

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.calls.append((sql, args))
        return self.value


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> _PG:
    store = _PG()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", store.fetch)
    monkeypatch.setattr(pg, "fetchval", store.fetchval)
    monkeypatch.setattr(settings, "ch_read_your_writes", True)
    monkeypatch.setattr(settings, "ch_read_your_writes_window_s", 20.0)
    return store


@pytest.fixture
def waits(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, int]]:
    seen: list[tuple[str, int]] = []

    async def _wait(org: str, namespace: str, through: int, **_: Any) -> None:
        seen.append((namespace, through))

    monkeypatch.setattr(pg_validation, "wait_searchable", _wait)
    return seen


@pytest.mark.asyncio
async def test_the_owed_deliveries_and_the_stamps_are_read_in_one_statement(
    fake: _PG, waits: list[tuple[str, int]]
) -> None:
    """A stamp read in a statement of its own could miss a delivery cleared between the
    two reads; the barrier reads both before any wait."""
    fake.rows = [_behind("n", 7)]
    assert await pg_validation.admit("o", ["n"]) is True
    (sql, args), *rest = fake.calls
    assert rest == [] and waits == [("n", 7)]
    assert "loom.memory_deliveries" in sql and write_stamps.TABLE in sql
    # A stamp may trail its write by SLACK_S, so the window is widened by it.
    assert args[-1] == 20.0 + write_stamps.SLACK_S
    assert f"make_interval(secs => ${len(args)})" in sql


@pytest.mark.asyncio
async def test_a_search_over_two_namespaces_reads_the_stamp_of_each(
    fake: _PG, waits: list[tuple[str, int]]
) -> None:
    """The stamps clause filters by the same namespace array as the owed probe, so a fresh
    stamp on b counts."""
    fake.rows = [FRESH]
    assert await pg_validation.admit("o", ["a", "b"]) is True
    assert waits == []  # nothing owed, nothing waited for
    ((sql, args),) = fake.calls
    assert args[2] == ["a", "b"]
    assert "g.scope = ANY($3::text[])" in sql and "s.namespace = ANY($3::text[])" in sql
    fake.calls.clear()
    assert await pg_validation.admit("o", None) is True
    ((sql, args),) = fake.calls
    assert "ANY(" not in sql and "s.org = $1" in sql  # the whole org's stamps


@pytest.mark.asyncio
async def test_with_nothing_owed_and_no_fresh_stamp_the_read_stays_plain(
    fake: _PG, waits: list[tuple[str, int]]
) -> None:
    assert await pg_validation.admit("o", ["n"]) is False
    assert waits == []


@pytest.mark.parametrize("switch", ["window", "off"])
@pytest.mark.asyncio
async def test_without_a_window_the_statement_reads_no_stamps_and_owed_still_waits(
    fake: _PG, waits: list[tuple[str, int]], monkeypatch: pytest.MonkeyPatch, switch: str
) -> None:
    if switch == "window":
        monkeypatch.setattr(settings, "ch_read_your_writes_window_s", 0.0)
    else:
        monkeypatch.setattr(settings, "ch_read_your_writes", False)
    assert await pg_validation.admit("o", ["n"]) is False
    fake.rows = [_behind("n", 3)]
    assert await pg_validation.admit("o", ["n"]) is True
    assert waits == [("n", 3)]
    assert all(write_stamps.TABLE not in sql and len(args) == 3 for sql, args in fake.calls)


class _Stopped(Exception):
    """Ends the caller once its barrier ran."""


_CALLERS = [
    pytest.param(
        lambda: query.handle_memory_list(MemoryListInput(org="o", namespace="n", agent="a")),
        id="memory.list",
    ),
    pytest.param(
        lambda: definition_disputes.handle_memory_definitions_disputes(
            MemoryDefinitionsDisputesInput(org="o", namespace="n")
        ),
        id="definitions.disputes",
    ),
    pytest.param(
        lambda: namespace_rollback.wait_published("o", "n", documents=True), id="rollback"
    ),
    pytest.param(lambda: past_time._admit("o", "n"), id="past_time"),
    pytest.param(
        lambda: blacklist_sweep.sweep_pattern(
            org="o",
            namespace="n",
            pattern_id="p",
            pattern="x",
            pattern_type="substring",
            scope="org",
            ch=object(),
        ),
        id="blacklist_sweep",
    ),
]


@pytest.mark.parametrize("caller", _CALLERS)
@pytest.mark.asyncio
async def test_a_caller_that_reads_sequentially_anyway_reads_no_stamps(
    fake: _PG, monkeypatch: pytest.MonkeyPatch, caller: Callable[[], Awaitable[Any]]
) -> None:
    """These callers read sequentially whatever the barrier says, so the stamps would be
    a Postgres probe nobody reads."""

    async def _fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        fake.calls.append((sql, args))
        raise _Stopped

    monkeypatch.setattr(pg, "fetch", _fetch)
    with pytest.raises(_Stopped):
        await caller()
    ((sql, _),) = fake.calls
    assert "loom.memory_deliveries" in sql and write_stamps.TABLE not in sql


@pytest.mark.asyncio
async def test_a_pass_already_reading_sequentially_reads_no_stamps(fake: _PG) -> None:
    """A re-read pass runs inside its parent's `sequential_reads()`."""
    with sequential_reads():
        assert await pg_validation.admit("o", ["n"]) is False
    ((sql, _),) = fake.calls
    assert write_stamps.TABLE not in sql


def _fresh_stamp(monkeypatch: pytest.MonkeyPatch, fresh: bool = True) -> None:
    async def _barrier(*_: Any, **__: Any) -> Any:
        return pg_memory.Barrier({}, fresh)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "barrier", _barrier)


def _gap(monkeypatch: pytest.MonkeyPatch, gap: pg_memory.Gap) -> None:
    """A search's gap read answers `gap`."""

    async def _read(*_: Any) -> pg_memory.Gap:
        return gap

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "gap", _read)


@pytest.mark.asyncio
async def test_a_search_with_a_fresh_stamp_launches_its_term_leg_sequential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app.search import handler, term_leg

    _gap(monkeypatch, pg_memory.Gap({}, {}, True))
    seen: list[Any] = []

    async def _leg() -> None:
        seen.append(query_settings().get("select_sequential_consistency"))

    monkeypatch.setattr(term_leg, "launch", lambda *_: asyncio.create_task(_leg()))
    run = SimpleNamespace(namespaces=["n"], sequential_scope=ExitStack())
    budget = SimpleNamespace(wall_left_s=lambda: 1.0)
    search = MemorySearchInput(org="o", namespace="n", query="q", memory_type="semantic")
    with run.sequential_scope:
        await handler._admit(search, run, budget, None, "fake-ngram-1024")
        await run.term_task
        assert sequential_reads_active()
    assert seen == [1] and not sequential_reads_active()


def _search_admit() -> Awaitable[None]:
    """A search's admission over two namespaces (`handler._admit`)."""
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app.search import handler

    run = SimpleNamespace(namespaces=["n", "m"], sequential_scope=ExitStack())
    budget = SimpleNamespace(wall_left_s=lambda: 1.0)
    search = MemorySearchInput(org="o", namespace="n", query="q", memory_type="semantic")
    return handler._admit(search, run, budget, None, "fake-ngram-1024")


@pytest.mark.parametrize(
    "rows",
    [[PARKED], [_behind("m", 4), PARKED], [], [_behind("m", 4)]],
    ids=["parked", "owed-and-parked", "none", "owed"],
)
@pytest.mark.asyncio
async def test_a_search_past_the_gap_cap_names_a_parked_write(
    fake: _PG,
    waits: list[tuple[str, int]],
    monkeypatch: pytest.MonkeyPatch,
    rows: list[dict[str, Any]],
) -> None:
    """Past the cap the search waits at the barrier, which overlays nothing. A parked
    delivery is in no namespace's watermark, so the barrier waits for none and the search
    reads without its rows: the answer names that in `degraded`, and the namespace is not
    refused."""
    from server.memory.app.search import term_leg

    monkeypatch.setattr(term_leg, "launch", lambda *_: None)
    _gap(monkeypatch, pg_memory.Gap({}, {"n": 3, "m": 4}, False))
    fake.rows, fake.value = rows, False
    degradations.begin()
    await _search_admit()
    parked = PARKED in rows
    assert degradations.current() == (["memory.search: writes_parked"] if parked else [])
    assert waits == ([("m", 4)] if _behind("m", 4) in rows else [])
    # The barrier's one statement probes the parked deliveries of the namespaces read
    # whose revision is still its key's live head.
    (sql, args), *after = fake.calls
    assert "UNION ALL SELECT 'parked'" in sql and "d.namespace = ANY($3::text[])" in sql
    assert "JOIN loom.memory_current c" in sql and pg_memory.PAYLOAD_CLEARED not in sql
    assert args == ("o", pg_memory.SEARCHED, ["m", "n"], 20.0 + write_stamps.SLACK_S)
    # A wait it did not find parked is probed again once the wait ends.
    assert len(after) == int(rows == [_behind("m", 4)])


@pytest.mark.parametrize("parked", [True, False])
@pytest.mark.asyncio
async def test_a_write_that_parks_during_the_wait_is_named(
    fake: _PG, waits: list[tuple[str, int]], monkeypatch: pytest.MonkeyPatch, parked: bool
) -> None:
    """The wait claims the namespace's due deliveries, and one out of attempts is parked
    as it is claimed, so the wait ends without it: the namespaces waited for are probed
    again, and a write parked meanwhile is named."""
    from server.memory.app.search import term_leg

    monkeypatch.setattr(term_leg, "launch", lambda *_: None)
    _gap(monkeypatch, pg_memory.Gap({}, {"m": 4}, False))
    fake.rows, fake.value = [_behind("m", 4)], parked
    degradations.begin()
    await _search_admit()
    assert waits == [("m", 4)]
    assert degradations.current() == (["memory.search: writes_parked"] if parked else [])
    _, (sql, args) = fake.calls
    assert sql.startswith("SELECT EXISTS") and "JOIN loom.memory_current c" in sql
    assert args == ("o", pg_memory.SEARCHED, ["m"])


@pytest.mark.asyncio
async def test_a_search_trace_names_a_parked_write_as_its_search_does(
    fake: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """memory.search_trace explains what a search answers, so it names the parked write
    that keeps a row out of both."""
    import server.memory.app.retrieval as retrieval
    from server.memory.api.models_search import MemorySearchTraceInput
    from server.memory.app.search import trace

    async def embed_query(*_: Any) -> Any:
        return [1.0], {}

    async def scored(_q: Any) -> list[Any]:
        return []

    monkeypatch.setattr(trace, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    monkeypatch.setattr(trace, "embed_query", embed_query)
    monkeypatch.setattr(retrieval, "vector_search_trace", scored)
    fake.rows = [PARKED]
    degradations.begin()
    traced = MemorySearchTraceInput(org="o", namespace="n", agent="a", query="q")
    await trace.handle_memory_search_trace(traced)
    assert degradations.current() == ["memory.search: writes_parked"]
    ((sql, _),) = fake.calls
    assert "UNION ALL SELECT 'parked'" in sql and "JOIN loom.memory_current c" in sql


@pytest.mark.asyncio
async def test_other_barrier_reads_send_no_parked_probe(fake: _PG) -> None:
    """Only a search names a parked write: another read at the barrier sends its
    statement as before."""
    await pg_validation.admit("o", ["n"])
    ((sql, _),) = fake.calls
    assert "'parked'" not in sql


@pytest.mark.asyncio
async def test_under_clickhouse_a_search_reads_no_parked_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ClickHouse alone has no deliveries: the search sends no Postgres statement."""
    from server.memory.app.search import term_leg

    async def _fetch(*_: Any) -> Any:
        raise AssertionError("no Postgres statement under ClickHouse")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "fetch", _fetch)
    monkeypatch.setattr(term_leg, "launch", lambda *_: None)
    degradations.begin()
    await _search_admit()
    assert degradations.current() == []


@pytest.mark.asyncio
async def test_a_failed_gap_read_fails_the_search_before_any_leg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No plain read in its place: the op answers 503 POSTGRES_UNAVAILABLE."""
    from server.memory.api.models_search import MemorySearchInput
    from server.memory.app.search import handler, term_leg

    async def _down(*_: Any, **__: Any) -> Any:
        raise pg.PostgresUnavailableError("down")

    def _leg(*_: Any) -> Any:
        raise AssertionError("no leg reads ClickHouse")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "gap", _down)
    monkeypatch.setattr(term_leg, "launch", _leg)
    run = SimpleNamespace(namespaces=["n"], sequential_scope=ExitStack())
    budget = SimpleNamespace(wall_left_s=lambda: 1.0)
    search = MemorySearchInput(org="o", namespace="n", query="q", memory_type="semantic")
    with pytest.raises(pg.PostgresUnavailableError) as failed:
        await handler._admit(search, run, budget, None, "fake-ngram-1024")
    assert failed.value.status_code == 503 and failed.value.code == "POSTGRES_UNAVAILABLE"


@pytest.mark.parametrize("fresh", [True, False])
@pytest.mark.asyncio
async def test_search_trace_reads_sequentially_on_a_fresh_stamp(
    monkeypatch: pytest.MonkeyPatch, fresh: bool
) -> None:
    import server.memory.app.retrieval as retrieval
    from server.memory.api.models_search import MemorySearchTraceInput
    from server.memory.app.search import trace

    _fresh_stamp(monkeypatch, fresh)
    seen: list[bool] = []

    async def _vector(_q: Any) -> list[Any]:
        seen.append(sequential_reads_active())
        return []

    async def _embed(*_: Any) -> Any:
        return [1.0], {}

    async def _served(_inp: Any, hits: list[Any]) -> list[Any]:
        return hits

    monkeypatch.setattr(trace, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    monkeypatch.setattr(trace, "embed_query", _embed)
    monkeypatch.setattr(trace, "_served", _served)
    monkeypatch.setattr(retrieval, "vector_search_trace", _vector)
    await trace.handle_memory_search_trace(
        MemorySearchTraceInput(org="o", namespace="ns", agent="*", query="q")
    )
    assert seen == [fresh]


@pytest.mark.asyncio
async def test_a_report_and_history_read_sequentially_on_a_fresh_stamp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.memory.store as memory_repo
    from server.memory.api.models_temporal import MemoryHistoryInput
    from server.memory.app import curation

    _fresh_stamp(monkeypatch)
    async with pg_validation.published_reads("o", ["n"]):
        assert sequential_reads_active()
    seen: list[bool] = []

    async def _history(*_: Any, **__: Any) -> list[Any]:
        seen.append(sequential_reads_active())
        return []

    monkeypatch.setattr(memory_repo, "list_history", _history)
    await curation.handle_memory_history(
        MemoryHistoryInput(org="o", namespace="n", agent="a", memory_key="k")
    )
    assert seen == [True]


@pytest.mark.asyncio
async def test_under_clickhouse_a_write_of_this_process_reads_sequentially_before_its_flush(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ClickHouse authority keeps the fold of this process's unflushed write marks."""
    from server.core import namespace_write_marks
    from server.memory.app.search import consistency

    def _no_keeper() -> Any:
        raise AssertionError("an unflushed mark answers before the key is read")

    monkeypatch.setattr(namespace_write_marks, "_default_client", _no_keeper)
    namespace_write_marks._reset_for_tests()
    try:
        namespace_write_marks.observe_insert("loom.memory", [{"org": "o", "namespace": "n"}])
        assert await consistency._written_within_window(
            "o", "n", already_sequential=False, enabled=True, window_s=20.0
        )
    finally:
        namespace_write_marks._reset_for_tests()
