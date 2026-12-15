"""The erasure compaction pass rewrites every table with masked parts, one at a time, once
an `erasure_compaction_interval_hours`, and stamps `storage_clear_at` on the receipts of
the erasures completed before it whose rows have left every table their saga deletes.

The tables go fewest masked bytes first. A table with no masked part when its turn comes
gets no statement; a table with a mutation running gets its `APPLY DELETED MASK` only once
the mutation is done, and the pass waits for the mask before the next table. A table that
fails, or outruns the pass, is left masked while the others go on; past the pass's deadline
each table left gets its mask without a wait. A table left masked holds none of a saga's
rows once a mask created after the saga completed has finished there."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from typing import Any

import pytest

from server.erasure.app import storage_clear
from server.erasure.store import ledger as erasure_ledger
from server.erasure.store import reclaim as reclaim_store
from server.erasure.workers import reclaim
from server.observability import metrics_gauges
from server.settings import settings
from server.workers import pass_context
from tests.unit.clock_fake import ManualClock

_NOW = 1_800_000_000
_DAY = 24 * 3600
_APPLY = "ALTER TABLE {} APPLY DELETED MASK SETTINGS mutations_sync = 0"


class _CH:
    """One server. system.parts lists `masked`, the fewest masked bytes (`sizes`, else 0)
    first; system.mutations answers each table's `running` counts in turn, then 0, and lists
    each mask, running for the table's `mask_polls` reads, then done, with the wall clock's
    time it was sent (`created`). A mask clears its table."""

    def __init__(
        self,
        masked: set[str],
        running: dict[str, list[int]] | None = None,
        mask_polls: dict[str, int] | None = None,
        sizes: dict[str, int] | None = None,
    ):
        self.masked = set(masked)
        self.running = running or {}
        self.mask_polls = mask_polls or {}
        self.sizes = sizes or {}
        self.masks: dict[str, dict[str, int]] = {}  # table → mask id → reads left running
        self.created: dict[tuple[str, str], int] = {}  # (table, mask id) → when it was sent
        self.ops: list[tuple[str, str]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        if "FROM system.mutations" in sql:
            assert "APPLY DELETED MASK" in sql and params is not None
            table = f"loom.{params['t']}"
            masks = self.masks.get(table, {})
            rows = [
                {
                    "mutation_id": m,
                    "running": int(left > 0),
                    "done": int(left == 0),
                    "created": self.created.get((table, m), 0),
                }
                for m, left in masks.items()
            ]
            for m in masks:
                masks[m] = max(0, masks[m] - 1)
            return rows
        assert "FROM system.parts" in sql and "ORDER BY bytes, database, table" in sql
        listed = sorted(self.masked, key=lambda t: (self.sizes.get(t, 0), t))
        return [{"database": "loom", "table": t.removeprefix("loom.")} for t in listed]

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
        if "FROM system.databases" in sql:  # an Atomic database, LOOM_CH_CLUSTER of one
            return {"replicated": 0, "n": 1}
        table = f"loom.{params['t']}"
        if "FROM system.parts" in sql:
            self.ops.append(("masked", f"{table}={table in self.masked}"))
            return {"n": int(table in self.masked)}
        assert "FROM system.mutations" in sql
        if "create_time" in sql:  # the newest finished mask
            masks = self.masks.get(table, {})
            done = [self.created.get((table, m), 0) for m, left in masks.items() if not left]
            return {"created": max(done, default=0)}
        counts = self.running.get(table, [])
        n = counts.pop(0) if counts else 0
        self.ops.append(("running", f"{table}={n}"))
        return {"n": n}

    async def execute(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> None:
        table = sql.split()[2]
        self.ops.append(("apply", table))
        assert sql == _APPLY.format(table)
        self.masked.discard(table)
        masks = self.masks.setdefault(table, {})
        mask = f"mutation_{len(masks) + 1}.txt"
        masks[mask] = self.mask_polls.get(table, 0)
        self.created[(table, mask)] = int(reclaim.time.time())


@pytest.fixture(autouse=True)
def _no_tables_left(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each test starts in a process that has run no pass."""
    monkeypatch.setattr(reclaim, "_watch", None)


@pytest.fixture
def stamps(monkeypatch: pytest.MonkeyPatch) -> list[tuple[datetime, datetime, set[str]]]:
    """The (started, ended, left) of each pass's stamp; the clock reads `_NOW`."""
    seen: list[tuple[datetime, datetime, set[str]]] = []

    async def stamp(started: datetime, ended: datetime, masks: Any, *, ch: Any) -> int:
        seen.append((started, ended, set(masks)))
        return 0

    async def no_wait(_s: float) -> None:
        return None

    monkeypatch.setattr(reclaim.storage_clear, "stamp", stamp)
    monkeypatch.setattr(reclaim.asyncio, "sleep", no_wait)
    monkeypatch.setattr(reclaim.time, "time", lambda: float(_NOW))
    return seen


def _run(
    ch: _CH, monkeypatch: pytest.MonkeyPatch, cursor: str = ""
) -> tuple[dict[str, Any], pass_context.PassContext]:
    """One look with the cursor the last pass left: its outcome and its pass."""
    import server.core.ch as ch_mod

    monkeypatch.setattr(ch_mod, "get_client", lambda: ch)
    with pass_context.ensure_pass(reclaim.WORKER) as ctx:
        ctx.resume_cursor = cursor
        return asyncio.run(reclaim.run_pass()), ctx


def _cursor(last: int, clean: int | None = None) -> str:
    return json.dumps([last, last if clean is None else clean])


def test_a_table_with_no_masked_part_gets_no_statement(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    ch = _CH(set())
    outcome, ctx = _run(ch, monkeypatch)
    assert outcome == {"tables": 0, "left": 0, "stamped": 0}
    assert ch.ops == []
    assert len(stamps) == 1  # the receipts are still stamped
    assert ctx.cursor == _cursor(_NOW)


def test_each_masked_table_is_masked_in_turn_after_its_running_mutation(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    sleeps: list[str] = []

    async def poll(_s: float) -> None:
        sleeps.append(ch.ops[-1][1])

    monkeypatch.setattr(reclaim.asyncio, "sleep", poll)
    ch = _CH(
        {"loom.chunks", "loom.entity_vectors"},
        running={"loom.chunks": [1, 1, 0]},
        mask_polls={"loom.chunks": 2},
    )
    assert _run(ch, monkeypatch)[0]["tables"] == 2
    assert ch.ops == [
        ("running", "loom.chunks=1"),
        ("running", "loom.entity_vectors=0"),
        # the table with no mutation running goes first
        ("running", "loom.entity_vectors=0"),
        ("masked", "loom.entity_vectors=True"),
        ("apply", "loom.entity_vectors"),
        # a purge still running: the mask waits for it, and its parts are still masked
        ("running", "loom.chunks=1"),
        ("running", "loom.chunks=0"),
        ("masked", "loom.chunks=True"),
        ("apply", "loom.chunks"),
    ]
    # one poll for the purge, two for the mask the pass waits for
    assert sleeps == ["loom.chunks=1", "loom.chunks", "loom.chunks"]
    [(started, ended, left)] = stamps
    assert started <= ended and left == set()


@pytest.mark.parametrize(
    "running",
    [
        [1, 1],  # a mutation the pass waits for
        [1],  # a mutation that finished before the table's turn
        [],  # a merge after the listing
    ],
)
def test_a_table_rewritten_since_the_listing_gets_no_mask(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any], running: list[int]
) -> None:
    class _Rewritten(_CH):
        async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
            if "FROM system.mutations" in sql and not self.running["loom.chunks"]:
                self.masked.discard("loom.chunks")  # the mutation or the merge finished
            return await super().query_one(sql, params)

    ch = _Rewritten({"loom.chunks"}, running={"loom.chunks": running})
    outcome, _ = _run(ch, monkeypatch)
    assert ("apply", "loom.chunks") not in ch.ops
    assert ch.ops[-1] == ("masked", "loom.chunks=False")
    assert outcome == {"tables": 0, "left": 0, "stamped": 0} and stamps[0][2] == set()


def test_a_slow_mask_masked_again_before_every_pass_holds_back_no_other_table(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    """The daily retired purge masks loom.chunk_terms again before each pass; the larger
    table after it still gets its mask in the first pass, and the next pass finds it done.
    A mask that runs on after the pass is not a failure."""
    clock = ManualClock()

    class _Slow(_CH):
        async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
            if "loom.chunk_terms" in sql:
                clock.advance(reclaim._TABLES_DEADLINE_S + 1)  # this mask outlasts the pass
            await super().execute(sql, params)

    monkeypatch.setattr(reclaim.time, "monotonic", clock.monotonic)
    sizes = {"loom.chunk_terms": 10**9, "loom.memory": 10**12, "loom.read_receipts": 10**6}
    ch = _Slow(set(sizes), sizes=sizes, mask_polls={"loom.chunk_terms": 1})
    passes = []
    for _ in range(3):
        ch.masked.add("loom.chunk_terms")
        ch.ops.clear()
        outcome, ctx = _run(ch, monkeypatch)
        passes.append(([table for op, table in ch.ops if op == "apply"], outcome))
        assert ctx.count == 0
    assert passes[0] == (
        ["loom.read_receipts", "loom.chunk_terms", "loom.memory"],
        {"tables": 1, "left": 2, "stamped": 0},
    )
    assert passes[1] == passes[2] == (["loom.chunk_terms"], {"tables": 0, "left": 1, "stamped": 0})
    # the last pass lists loom.chunk_terms alone
    assert ch.ops == [
        ("running", "loom.chunk_terms=0"),
        ("running", "loom.chunk_terms=0"),
        ("masked", "loom.chunk_terms=True"),
        ("apply", "loom.chunk_terms"),
    ]
    assert [left for _, _, left in stamps] == [
        {"loom.chunk_terms", "loom.memory"},
        {"loom.chunk_terms"},
        {"loom.chunk_terms"},
    ]


def test_a_table_masked_again_whose_mask_outlasts_every_pass_holds_receipts_one_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """loom.chunk_terms (the retired purge) and loom.memory_exposures (each user erasure)
    are masked again before every pass, and neither mask finishes within one, so the pass
    leaves both each time. Both finish before the next pass, so it stamps the receipts of
    the erasures completed before the last one started, and the gauge counts from each
    pass."""
    clock = ManualClock()
    wall = [_NOW]

    class _Slow(_CH):
        async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
            if "loom.chunk_terms" in sql:
                clock.advance(reclaim._TABLES_DEADLINE_S + 1)  # this mask outlasts the pass
            await super().execute(sql, params)

    async def no_wait(_s: float) -> None:
        return None

    monkeypatch.setattr(reclaim.asyncio, "sleep", no_wait)
    monkeypatch.setattr(reclaim.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(reclaim.time, "time", lambda: float(wall[0]))
    monkeypatch.setattr(reclaim, "naive_utc_now", lambda: _naive(wall[0]))
    seams = _Stamp(monkeypatch)
    # a user's erasure an hour before each pass
    seams.receipts = [
        _receipt(f"e{i}", "user_id", written=_NOW + i * _DAY - 3600) for i in range(4)
    ]
    slow = {"loom.chunk_terms": 100, "loom.memory_exposures": 100}  # reads it stays running
    sizes = {"loom.read_receipts": 10**6, "loom.chunk_terms": 10**9}
    ch = _Slow({"loom.read_receipts"}, sizes={**sizes, "loom.memory_exposures": 10**12})
    ch.mask_polls = slow
    cursor = ""
    for i in range(4):
        wall[0] = _NOW + i * _DAY
        ch.masked |= set(slow)
        for masks in ch.masks.values():  # each mask finished after its pass
            masks.update(dict.fromkeys(masks, 0))
        outcome, ctx = _run(ch, monkeypatch, cursor=cursor)
        cursor = ctx.cursor
        assert outcome["left"] == 2 and ctx.count == 0, i
        assert cursor == _cursor(wall[0]), i
        assert [ids for ids, _, _ in seams.stamped] == [[f"e{n}"] for n in range(i)], i


class _Outlasting(_CH):
    """Each mask outlasts the pass that sends it."""

    def __init__(self, clock: ManualClock, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.clock = clock

    async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
        self.clock.advance(reclaim._TABLES_DEADLINE_S + 1)
        await super().execute(sql, params)


def _walled(monkeypatch: pytest.MonkeyPatch) -> tuple[ManualClock, list[int]]:
    """A monotonic clock and a wall clock (`_NOW` until moved) the pass reads."""
    clock = ManualClock()
    wall = [_NOW]

    async def no_wait(_s: float) -> None:
        return None

    monkeypatch.setattr(reclaim.asyncio, "sleep", no_wait)
    monkeypatch.setattr(reclaim.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(reclaim.time, "time", lambda: float(wall[0]))
    monkeypatch.setattr(reclaim, "naive_utc_now", lambda: _naive(wall[0]))
    return clock, wall


def test_a_look_stamps_the_receipts_a_mask_that_ran_on_clears_once_it_finished(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """system.mutations keeps a table's last finished_mutations_to_keep finished mutations,
    and loom.chunk_terms gets more than that in an interval, so the next pass may find the
    pass's mask gone. A look stamps once it finds the mask finished, at its own time, and a
    finished mask ClickHouse drops stays counted. A process that ran no pass, or a look
    after another pass, stamps nothing."""
    clock, wall = _walled(monkeypatch)
    seams = _Stamp(monkeypatch)
    seams.receipts = [_receipt("e1", "namespace", written=_NOW - 3600)]
    ch = _Outlasting(clock, {"loom.chunk_terms"}, mask_polls={"loom.chunk_terms": 100})
    outcome, ctx = _run(ch, monkeypatch)
    assert outcome == {"tables": 0, "left": 1, "stamped": 0} and ctx.count == 0
    cursor = ctx.cursor
    wall[0] += 600  # the mask still runs
    assert _run(ch, monkeypatch, cursor=cursor)[0]["items_done"] == 0
    ch.masks["loom.chunk_terms"]["mutation_1.txt"] = 0  # it has finished
    wall[0] += 600
    held = reclaim._watch
    monkeypatch.setattr(reclaim, "_watch", None)
    assert _run(ch, monkeypatch, cursor=cursor)[0]["items_done"] == 0
    monkeypatch.setattr(reclaim, "_watch", held)
    assert _run(ch, monkeypatch, cursor=_cursor(_NOW + 5))[0]["items_done"] == 0
    assert seams.pages == [None]  # the pass's stamp alone read the receipts
    outcome, ctx = _run(ch, monkeypatch, cursor=cursor)
    assert outcome == {"items_done": 1, "last_pass_started": reclaim._iso(_NOW)}
    assert ctx.count == 0 and ctx.cursor == ""
    assert seams.stamped == [(["e1"], _naive(wall[0]), _naive(_NOW))]
    del ch.masks["loom.chunk_terms"]["mutation_1.txt"]
    wall[0] += 600
    assert _run(ch, monkeypatch, cursor=cursor)[0]["items_done"] == 0
    assert seams.pages == [None, None]


@pytest.mark.parametrize("masked", [{"loom.chunk_terms"}, set()])
def test_a_look_stamps_again_after_the_pass_failed_to(
    monkeypatch: pytest.MonkeyPatch, masked: set[str]
) -> None:
    """Whether the pass left a table or none. Once a stamp succeeded, a look with no mask
    finished since stamps nothing."""
    clock, wall = _walled(monkeypatch)
    calls: list[dict[str, int]] = []

    async def stamp(started: datetime, ended: datetime, masks: Any, *, ch: Any) -> int:
        calls.append(dict(masks))
        if len(calls) == 1:
            raise RuntimeError("the org registry is unreadable")
        return 3

    monkeypatch.setattr(reclaim.storage_clear, "stamp", stamp)
    # the mask finishes as the pass stops waiting for it
    ch = _Outlasting(clock, masked, mask_polls={"loom.chunk_terms": 1})
    outcome, ctx = _run(ch, monkeypatch)
    assert outcome == {"tables": 0, "left": len(masked), "stamped": 0} and ctx.count == 1
    cursor = ctx.cursor
    done = []
    for _ in range(2):
        wall[0] += 600
        outcome, ctx = _run(ch, monkeypatch, cursor=cursor)
        done.append(outcome["items_done"])
        assert ctx.count == 0
    assert done == [3, 0]
    assert calls == [dict.fromkeys(masked, _NOW)] * 2


def test_a_pass_starts_an_interval_after_the_last_one_started(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    monkeypatch.setattr(settings, "erasure_compaction_interval_hours", 12)
    ch = _CH({"loom.memory"})
    last = _NOW - 11 * 3600
    outcome, ctx = _run(ch, monkeypatch, cursor=_cursor(last))
    assert ch.ops == [] and stamps == [] and ctx.cursor == ""
    # an idle look says when the last pass ran
    assert outcome == {"items_done": 0, "last_pass_started": reclaim._iso(last)}
    _, ctx = _run(ch, monkeypatch, cursor=_cursor(_NOW - 12 * 3600))
    assert ("apply", "loom.memory") in ch.ops and len(stamps) == 1
    assert ctx.cursor == _cursor(_NOW)


def test_a_pass_with_no_cursor_runs(monkeypatch: pytest.MonkeyPatch, stamps: list[Any]) -> None:
    for cursor in ("", "not a time", "1800000000", "[1, 2, 3]"):
        ch = _CH({"loom.memory"})
        _run(ch, monkeypatch, cursor=cursor)
        assert ("apply", "loom.memory") in ch.ops, cursor


def test_a_table_dropped_since_the_listing_is_skipped(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    class _Dropped(_CH):
        async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
            if "loom.chunks" in sql:
                raise RuntimeError("Code: 60. DB::Exception: Table loom.chunks does not exist")
            await super().execute(sql, params)

    ch = _Dropped({"loom.chunks", "loom.memory"})
    outcome, ctx = _run(ch, monkeypatch)
    assert ("apply", "loom.memory") in ch.ops and stamps[0][2] == set()
    assert outcome["tables"] == 1 and ctx.count == 0


def test_a_failing_mask_leaves_its_table_and_the_pass_goes_on(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    """The cursor moves on, so the next pass is an interval later, not a backoff away,
    and the receipts of the table's scopes wait."""

    class _Failing(_CH):
        async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
            if "loom.chunks" in sql:
                raise RuntimeError("Code: 241. DB::Exception: Memory limit exceeded")
            await super().execute(sql, params)

    ch = _Failing({"loom.chunks", "loom.memory"})
    outcome, ctx = _run(ch, monkeypatch, cursor=_cursor(_NOW - _DAY))
    assert ("apply", "loom.memory") in ch.ops
    assert outcome == {"tables": 1, "left": 1, "stamped": 0}
    assert stamps[0][2] == {"loom.chunks"} and ctx.count == 1
    # the start of the last pass that left nothing masked stays the clean one
    assert ctx.cursor == _cursor(_NOW, _NOW - _DAY)


@pytest.mark.parametrize(
    "earlier_mask",
    [
        None,  # a purge's mutation
        _NOW - _DAY - 120,  # a mask sent before the last pass started
        _NOW - _DAY + 600,  # the last pass's mask
        _NOW - 3600,  # the mask of a pass a restart cut, or an operator's
    ],
)
def test_a_mutation_that_never_finishes_is_left_at_the_deadline(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any], earlier_mask: int | None
) -> None:
    """The table gets its mask behind the mutation, to run after the pass, which is not a
    failure. A mutation that is an earlier mask leaves the table with no other, a failure
    only where the mask was sent before the last pass started: it has run an interval."""
    clock = ManualClock()

    async def poll(seconds: float) -> None:
        clock.advance(600.0)  # ten minutes a poll

    monkeypatch.setattr(reclaim.asyncio, "sleep", poll)
    monkeypatch.setattr(reclaim.time, "monotonic", clock.monotonic)
    ch = _CH({"loom.chunks", "loom.memory"}, running={"loom.chunks": [1] * 100})
    if earlier_mask is not None:
        ch.masks["loom.chunks"] = {"mutation_1.txt": 100}
        ch.created[("loom.chunks", "mutation_1.txt")] = earlier_mask
    outcome, ctx = _run(ch, monkeypatch, cursor=_cursor(_NOW - _DAY))
    applied = [table for op, table in ch.ops if op == "apply"]
    assert applied == (["loom.memory", "loom.chunks"] if earlier_mask is None else ["loom.memory"])
    assert outcome["left"] == 1 and stamps[0][2] == {"loom.chunks"}
    failed = earlier_mask == _NOW - _DAY - 120
    assert ctx.count == int(failed)
    # a failed mask keeps the gauge counting from the last pass with none
    assert ctx.cursor == _cursor(_NOW, _NOW - _DAY if failed else _NOW)


def test_a_table_reached_after_the_deadline_gets_its_mask_without_a_wait(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    clock = ManualClock()

    class _Slow(_CH):
        async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
            clock.advance(reclaim._TABLES_DEADLINE_S + 1)  # this mask outlasts the pass
            self.masked.discard("loom.read_receipts")  # a merge rewrote its masked parts
            await super().execute(sql, params)

    monkeypatch.setattr(reclaim.time, "monotonic", clock.monotonic)
    ch = _Slow({"loom.chunks", "loom.memory", "loom.read_receipts"})
    ch.masks["loom.memory"] = {"mutation_1.txt": 0}  # an earlier pass's, finished
    outcome, ctx = _run(ch, monkeypatch)
    # past the deadline no read of running mutations, and no wait for the mask sent
    assert ch.ops[-3:] == [
        ("masked", "loom.memory=True"),
        ("apply", "loom.memory"),
        ("masked", "loom.read_receipts=False"),
    ]
    assert outcome == {"tables": 1, "left": 1, "stamped": 0}
    assert stamps[0][2] == {"loom.memory"} and ctx.count == 0


def test_a_mask_killed_before_it_finished_leaves_its_table(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    """A killed mutation leaves system.mutations: the table's parts may still hold the
    masked rows, and an earlier pass's finished mask does not count."""

    class _Killed(_CH):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
            rows = await super().query_all(sql, params)
            if "FROM system.mutations" in sql and len(rows) > 1:
                del self.masks["loom.memory"]["mutation_2.txt"]  # killed after one read
            return rows

    ch = _Killed({"loom.memory"}, mask_polls={"loom.memory": 5})
    ch.masks["loom.memory"] = {"mutation_1.txt": 0}  # an earlier pass's, finished
    outcome, ctx = _run(ch, monkeypatch)
    assert ("apply", "loom.memory") in ch.ops
    assert outcome == {"tables": 0, "left": 1, "stamped": 0}
    assert stamps[0][2] == {"loom.memory"} and ctx.count == 1


class _TwoServers(_CH):
    """Two servers, of which only one lists some finished masks: `once` maps (table, mask
    id) to how many reads the other server still does not list it."""

    def __init__(self, *args: Any, once: dict[tuple[str, str], int], **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.once = once

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        rows = await super().query_all(sql, params)
        if "FROM system.mutations" in sql and params is not None:
            for row in rows:
                key = (f"loom.{params['t']}", row["mutation_id"])
                if row["done"] and self.once.get(key, 0) > 0:
                    self.once[key] -= 1
                    row["done"] = 0
        return rows


def test_a_mask_one_server_lists_finished_and_another_does_not_list_neither_runs_nor_is_done(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    """The pass waits until the other server lists its mask finished too; an old finished
    mask the other server has dropped holds back no mask and fails no leg."""
    sleeps: list[float] = []

    async def poll(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(reclaim.asyncio, "sleep", poll)
    once = {("loom.chunks", "mutation_1.txt"): 100, ("loom.memory", "mutation_1.txt"): 2}
    ch = _TwoServers({"loom.chunks", "loom.memory"}, once=once)
    ch.masks["loom.chunks"] = {"mutation_1.txt": 0}
    ch.created[("loom.chunks", "mutation_1.txt")] = _NOW - 2 * _DAY
    outcome, ctx = _run(ch, monkeypatch, cursor=_cursor(_NOW - _DAY))
    assert [table for op, table in ch.ops if op == "apply"] == ["loom.chunks", "loom.memory"]
    assert outcome == {"tables": 2, "left": 0, "stamped": 0} and ctx.count == 0
    # two reads before the other server listed loom.memory's mask finished
    assert sleeps == [reclaim._POLL_S] * 2 and once[("loom.memory", "mutation_1.txt")] == 0


class _Restarting(_CH):
    """A server of the cluster restarts: after the first `answered` reads of system.parts
    and system.mutations it does not answer the next `silent` ones (`error`)."""

    def __init__(
        self,
        *args: Any,
        answered: int,
        silent: int,
        error: str = "Code: 279. DB::Exception: All connection tries failed.",
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.answered, self.silent, self.error = answered, silent, error

    def _read(self, sql: str) -> None:
        if "FROM system.parts" not in sql and "FROM system.mutations" not in sql:
            return
        if self.answered > 0:
            self.answered -= 1
        elif self.silent > 0:
            self.silent -= 1
            raise RuntimeError(self.error)

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self._read(sql)
        return await super().query_all(sql, params)

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
        self._read(sql)
        return await super().query_one(sql, params)


# The reads answered before the server restarts: the listing's and the busy listing's,
# then the turn's wait for running mutations, its count of masked parts, its read of the
# earlier masks, and its wait for its own mask.
_RESTARTS = {
    "waiting out": 2,
    "the masked parts": 3,
    "the earlier masks": 4,
    "waiting for the mask": 5,
}


@pytest.mark.parametrize("answered", _RESTARTS.values(), ids=_RESTARTS.keys())
def test_a_server_that_does_not_answer_during_a_turn_is_asked_again(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any], answered: int
) -> None:
    """Such as a replica restarting: the read is sent again a poll later, and the table gets
    its mask with no failed leg."""
    sleeps: list[float] = []

    async def poll(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(reclaim.asyncio, "sleep", poll)
    ch = _Restarting({"loom.memory"}, mask_polls={"loom.memory": 1}, answered=answered, silent=2)
    outcome, ctx = _run(ch, monkeypatch, cursor=_cursor(_NOW - _DAY))
    assert ("apply", "loom.memory") in ch.ops and ch.silent == 0
    assert outcome == {"tables": 1, "left": 0, "stamped": 0} and ctx.count == 0
    # two polls for the server, one for the mask
    assert sleeps == [reclaim._POLL_S] * 3


@pytest.mark.parametrize("answered", _RESTARTS.values(), ids=_RESTARTS.keys())
def test_a_server_that_still_does_not_answer_at_the_deadline_fails_the_leg(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any], answered: int
) -> None:
    clock = ManualClock()

    async def poll(seconds: float) -> None:
        clock.advance(600.0)  # ten minutes a poll

    monkeypatch.setattr(reclaim.asyncio, "sleep", poll)
    monkeypatch.setattr(reclaim.time, "monotonic", clock.monotonic)
    ch = _Restarting({"loom.memory"}, answered=answered, silent=10**6)
    outcome, ctx = _run(ch, monkeypatch, cursor=_cursor(_NOW - _DAY))
    assert (("apply", "loom.memory") in ch.ops) is (answered == _RESTARTS["waiting for the mask"])
    assert clock.monotonic() > reclaim._TABLES_DEADLINE_S
    assert outcome == {"tables": 0, "left": 1, "stamped": 0}
    assert ctx.cursor == _cursor(_NOW, _NOW - _DAY)
    # the stamp's read of the newest masks gets no answer either: the receipts wait
    assert ctx.count == 2 and stamps == []


def test_a_read_error_that_is_an_answer_fails_the_leg_at_once(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    sleeps: list[float] = []

    async def poll(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(reclaim.asyncio, "sleep", poll)
    denied = "Code: 497. DB::Exception: Not enough privileges."
    ch = _Restarting({"loom.memory"}, answered=_RESTARTS["waiting out"], silent=1, error=denied)
    outcome, ctx = _run(ch, monkeypatch, cursor=_cursor(_NOW - _DAY))
    assert outcome["left"] == 1 and ctx.count == 1 and sleeps == []


def test_a_stamp_that_fails_is_a_failed_leg_after_the_cursor(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    async def refused(*_: Any, **__: Any) -> int:
        raise RuntimeError("the org registry is unreadable")

    monkeypatch.setattr(reclaim.storage_clear, "stamp", refused)
    outcome, ctx = _run(_CH({"loom.memory"}), monkeypatch)
    assert outcome == {"tables": 1, "left": 0, "stamped": 0}
    assert ctx.count == 1 and ctx.cursor == _cursor(_NOW)


def test_the_gauge_counts_from_the_last_pass_that_left_nothing_masked(
    monkeypatch: pytest.MonkeyPatch, stamps: list[Any]
) -> None:
    """A mutation elsewhere renames parts and resets their write times; the cursor does not
    move with them."""
    published: list[float] = []

    def publish(due: float, *, fresh_for: float) -> None:
        published.append(due)
        assert fresh_for == 2 * reclaim.MAX_PASS_SECONDS

    monkeypatch.setattr(reclaim.metrics_gauges, "set_compaction_due", publish)
    # an idle look: the next pass is due an interval after the last clean one
    _run(_CH(set()), monkeypatch, cursor=_cursor(_NOW - 3600, _NOW - 3 * _DAY))
    assert published == [_NOW - 3 * _DAY + _DAY]
    # no cursor yet: nothing until the pass has gone through its tables
    published.clear()
    _run(_CH(set()), monkeypatch)
    assert published == [_NOW + _DAY]


def test_the_overdue_gauge_reports_until_its_reading_goes_stale(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.workers import leader

    monkeypatch.setattr(leader, "current", lambda: None)  # no lease: workers run anyway
    clock = ManualClock()
    monkeypatch.setattr(metrics_gauges.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(metrics_gauges.time, "time", lambda: 10_000.0)
    metrics_gauges.set_compaction_due(9_400.0, fresh_for=60.0)
    [reading] = metrics_gauges._compaction_overdue(None)
    assert reading.value == 600.0
    metrics_gauges.set_compaction_due(20_000.0, fresh_for=60.0)
    assert metrics_gauges._compaction_overdue(None)[0].value == 0.0  # not due yet
    clock.advance(61.0)
    assert metrics_gauges._compaction_overdue(None) == []


def test_a_process_off_the_workers_lease_reports_no_reading(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from server.workers import leader

    metrics_gauges.set_compaction_due(0.0, fresh_for=60.0)
    monkeypatch.setattr(leader, "current", lambda: SimpleNamespace(held=False))
    assert metrics_gauges._compaction_overdue(None) == []
    monkeypatch.setattr(leader, "current", lambda: SimpleNamespace(held=True))
    assert len(metrics_gauges._compaction_overdue(None)) == 1


def test_the_registry_looks_every_ten_minutes_and_cuts_a_pass_at_two_hours() -> None:
    from server.workers.registry import enabled_workers

    assert settings.erasure_reclaim_enabled is True
    assert settings.erasure_compaction_interval_hours == 24
    [spec] = [w for w in enabled_workers() if w.name == "erasure_reclaim"]
    assert spec.interval_seconds == 600 and spec.deadline_seconds() == 7200
    assert reclaim._TABLES_DEADLINE_S < reclaim.MAX_PASS_SECONDS


# ---------------------------------------------------------------------------
# storage_clear_at
# ---------------------------------------------------------------------------

_STARTED = datetime(2026, 1, 2, 3, 0, 0)
_ENDED = datetime(2026, 1, 2, 3, 30, 0)
_STARTED_S = int(_STARTED.replace(tzinfo=UTC).timestamp())


def _naive(unix: int) -> datetime:
    return datetime.fromtimestamp(unix, UTC).replace(tzinfo=None)


def _receipt(
    erasure_id: str, scope_type: str, *, purge: bool = True, written: int = _STARTED_S - 3600
) -> dict[str, Any]:
    """A completed saga's receipt; `written` is when its terminal row was written."""
    return {
        "id": erasure_id,
        "org": "o",
        "scope_type": scope_type,
        "purge": purge,
        "census": '{"loom.memory": 0}',
        "written": written,
    }


class _Stamp:
    """The ledger seams of `storage_clear.stamp`: the unstamped receipts written before the
    pass started, read by id a page at a time, and the stamps written."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.receipts: list[dict[str, Any]] = []
        self.stamped: list[tuple[list[str], datetime, datetime]] = []
        self.pages: list[str | None] = []
        self.refused: list[str] | None = []

        async def work_refused() -> list[str] | None:
            return self.refused

        async def unstamped(
            *, before: datetime, refused: list[str], after: str | None, limit: int, ch: Any
        ) -> list[dict[str, Any]]:
            self.pages.append(after)
            done = {i for ids, _, _ in self.stamped for i in ids}
            cut = before.replace(tzinfo=UTC).timestamp()
            rows = [r for r in self.receipts if r["written"] < cut and r["id"] not in done]
            rows = [r for r in rows if r["org"] not in refused]
            return [r for r in rows if after is None or r["id"] > after][:limit]

        async def stamp_storage_clear(
            ids: list[str], at: datetime, *, before: datetime, ch: Any
        ) -> None:
            if ids:
                self.stamped.append((ids, at, before))

        monkeypatch.setattr(storage_clear.org_registry, "work_refused", work_refused)
        monkeypatch.setattr(erasure_ledger, "unstamped_completed", unstamped)
        monkeypatch.setattr(erasure_ledger, "stamp_storage_clear", stamp_storage_clear)

    def run(self, left: set[str], masks: dict[str, int] | None = None) -> int:
        """One stamp after a pass that left `left`; `masks` is when the newest finished
        mask of a table was created."""
        done = {t: (masks or {}).get(t, 0) for t in left}
        return asyncio.run(storage_clear.stamp(_STARTED, _ENDED, done, ch=None))


def test_a_receipt_waits_while_the_pass_left_a_table_of_its_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """loom.memory holds rows of a user and of a namespace, and none of a session."""
    seams = _Stamp(monkeypatch)
    seams.receipts = [
        _receipt("e1-user", "user_id"),
        _receipt("e2-ns", "namespace_list"),
        _receipt("e3-session", "session"),
    ]
    assert seams.run({"loom.memory"}) == 1
    assert seams.stamped == [(["e3-session"], _ENDED, _STARTED)]
    seams.stamped.clear()
    assert seams.run({"loom.conversations"}) == 0 and seams.stamped == []


def test_a_receipt_waits_while_the_pass_left_a_table_its_steps_delete_uncounted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A step deletes tables the census leaves out: every saga drops the org's transfer
    bundles, whose parts hold the erased rows, and a user's or a namespace's drops the
    org's cached query vectors, which a session's leaves."""
    seams = _Stamp(monkeypatch)
    seams.receipts = [
        _receipt("e1-user", "user_id"),
        _receipt("e2-ns", "namespace"),
        _receipt("e3-session", "session"),
    ]
    assert seams.run({"loom.instance_transfer_parts"}) == 0 and seams.stamped == []
    assert seams.run({"loom.embedding_cache"}) == 1
    assert seams.stamped == [(["e3-session"], _ENDED, _STARTED)]


def test_a_table_left_masked_holds_no_rows_of_a_saga_completed_before_its_finished_mask(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Such as the last pass's mask, which ran on after that pass. The mask's creation is
    ClickHouse's clock, so a saga completed within the clock margin before it waits, and
    each table left needs a mask of its own."""
    seams = _Stamp(monkeypatch)
    mask = _STARTED_S - 600
    margin = storage_clear.CLOCK_MARGIN_S
    seams.receipts = [
        _receipt("e1", "user_id", written=mask - margin - 1),
        _receipt("e2", "user_id", written=mask - margin),
        _receipt("e3", "user_id", written=mask + 1),
    ]
    assert seams.run({"loom.memory"}, masks={"loom.memory": mask}) == 1
    assert seams.stamped == [(["e1"], _ENDED, _STARTED)]
    left = {"loom.memory", "loom.memory_exposures"}
    assert seams.run(left, masks={"loom.memory": _STARTED_S}) == 0
    masks = dict.fromkeys(left, _STARTED_S)
    assert seams.run(left, masks=masks) == 2
    assert seams.stamped[1:] == [(["e2", "e3"], _ENDED, _STARTED)]


def test_a_pass_that_left_nothing_stamps_every_receipt(monkeypatch: pytest.MonkeyPatch) -> None:
    seams = _Stamp(monkeypatch)
    seams.receipts = [_receipt("e1", "user_id"), _receipt("e2", "namespace")]
    assert seams.run(set()) == 2
    assert seams.stamped == [(["e1", "e2"], _ENDED, _STARTED)]


def test_the_receipts_are_stamped_a_page_at_a_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each page is written as it is read, so a pass cut midway keeps what it stamped, and
    a page of receipts that wait does not stop the next one."""
    monkeypatch.setattr(storage_clear, "_PAGE", 2)
    seams = _Stamp(monkeypatch)
    seams.receipts = [
        _receipt("e1", "user_id", purge=False),
        _receipt("e2", "user_id", purge=False),
        _receipt("e3", "user_id"),
        _receipt("e4", "namespace"),
        _receipt("e5", "user_id"),
    ]
    assert seams.run(set()) == 3
    assert seams.pages == [None, "e2", "e4"]
    assert [ids for ids, _, _ in seams.stamped] == [["e3", "e4"], ["e5"]]


def test_a_saga_an_older_build_may_have_tombstoned_is_never_stamped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its tombstones are live rows: no rewrite removes them."""
    seams = _Stamp(monkeypatch)
    no_census = {**_receipt("e-ns-old", "namespace"), "census": ""}
    seams.receipts = [_receipt("e-old", "user_id", purge=False), no_census]
    seams.receipts.append(_receipt("e-new", "user_id"))
    assert seams.run(set()) == 1
    assert seams.stamped == [(["e-new"], _ENDED, _STARTED)]


def test_a_receipt_of_an_org_that_takes_no_work_is_not_stamped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A suspended org's receipt waits for a pass after it is active again; with the cell
    gate shut no receipt is read."""
    from server.core import org_registry

    seams = _Stamp(monkeypatch)
    seams.receipts = [_receipt("e1", "user_id"), {**_receipt("e2", "user_id"), "org": "held"}]
    seams.refused = ["held"]
    monkeypatch.setattr(org_registry, "takes_work", lambda org, refused: org not in refused)
    assert seams.run(set()) == 1
    assert seams.stamped == [(["e1"], _ENDED, _STARTED)]
    seams.refused = None
    seams.pages.clear()
    assert seams.run(set()) == 0
    assert seams.pages == []


class _SQL:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self.sent.append((" ".join(sql.split()), params or {}))
        return []

    async def execute(self, sql: str, params: dict[str, Any]) -> None:
        self.sent.append((" ".join(sql.split()), params))


class _One:
    def __init__(self, n: int = 0) -> None:
        self.n = n
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
        self.sent.append((" ".join(sql.split()), params))
        return {"n": self.n}

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[Any]:
        self.sent.append((" ".join(sql.split()), params))
        return []


def test_the_newest_finished_mask_is_one_of_the_whole_table() -> None:
    """A mask of one partition rewrites that partition alone. A killed mask leaves
    system.mutations, and a running one is not done."""
    ch = _One()
    assert asyncio.run(reclaim_store.last_mask_done(ch, "loom.memory", "")) == 0
    [(sql, params)] = ch.sent
    assert sql.startswith(
        "SELECT toUnixTimestamp(min(create_time)) AS created FROM system.mutations WHERE "
    )
    assert "AND command LIKE '%APPLY DELETED MASK%' AND command NOT LIKE '%IN PARTITION%' " in sql
    assert sql.endswith(
        "GROUP BY mutation_id HAVING min(is_done) = 1 AND count() = 1 ORDER BY created DESC LIMIT 1"
    )
    assert params == {"db": "loom", "t": "memory"}


class _Database(_One):
    """system.databases says whether the Loom database is Replicated, and how many servers
    system.clusters lists for LOOM_CH_CLUSTER."""

    def __init__(self, *, replicated: bool, n: int) -> None:
        super().__init__()
        self.row = {"replicated": int(replicated), "n": n}

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
        await super().query_one(sql, params)
        return self.row


@pytest.mark.parametrize(
    ("storage", "replicated", "cluster", "n", "reads"),
    [
        # a Replicated database: the cluster it is named after lists each of its replicas
        ("clickhouse", True, "default", 1, "loom"),
        ("clickhouse", True, "", 0, "loom"),
        # ClickHouse Cloud, or a cluster LOOM_CH_CLUSTER lists
        ("clickhouse", False, "default", 3, "default"),
        # one server
        ("clickhouse", False, "default", 1, ""),
        ("clickhouse", False, "", 0, ""),
        ("chdb", False, "default", 3, ""),
    ],
)
def test_the_reads_ask_every_replica_of_a_replicated_database_else_of_the_cluster(
    monkeypatch: pytest.MonkeyPatch,
    storage: str,
    replicated: bool,
    cluster: str,
    n: int,
    reads: str,
) -> None:
    """A Replicated database's own cluster, whatever LOOM_CH_CLUSTER names, which a
    replicated deployment need not point at its replicas. chDB sends no statement."""
    monkeypatch.setattr(settings, "storage", storage)
    monkeypatch.setattr(settings, "ch_cluster", cluster)
    ch = _Database(replicated=replicated, n=n)
    assert asyncio.run(reclaim_store.cluster(ch)) == reads
    if storage == "chdb":
        assert ch.sent == []
        return
    [(sql, params)] = ch.sent
    assert sql == (
        "SELECT engine = 'Replicated' AS replicated, (SELECT count() FROM system.clusters "
        "WHERE cluster = {c:String}) AS n FROM system.databases WHERE name = {db:String}"
    )
    assert params == {"db": "loom", "c": cluster}


def test_on_a_cluster_a_mask_is_done_once_every_server_it_lists_lists_it_done() -> None:
    """A self-hosted ReplicatedMergeTree replica's parts and mutations are its own: each
    read asks every server of the cluster, and one that does not answer fails it. A server
    lists a mutation once, so a mask is done where all of them list it done, and runs where
    one lists it unfinished. The statement counts the servers itself, so one that joins or
    leaves the cluster during a pass counts at once."""
    ch = _One()
    asyncio.run(reclaim_store.masked_tables(ch, "loom"))
    asyncio.run(reclaim_store.is_masked(ch, "loom.memory", "loom"))
    asyncio.run(reclaim_store.mutations_running(ch, "loom.memory", "loom"))
    asyncio.run(reclaim_store.masks(ch, "loom.memory", "loom"))
    asyncio.run(reclaim_store.last_mask_done(ch, "loom.memory", "loom"))
    for sql, params in ch.sent:
        assert " FROM clusterAllReplicas({c:String}, system." in sql
        assert sql.endswith(" SETTINGS skip_unavailable_shards = 0") and params["c"] == "loom"
        assert "{{" not in sql and "{servers}" not in sql
    (masks, masks_params), (last, last_params) = ch.sent[3:]
    servers = "(SELECT count() FROM system.clusters WHERE cluster = {c:String})"
    assert masks.startswith(
        "SELECT mutation_id, min(is_done) = 0 AS running, "
        f"(min(is_done) = 1 AND count() = {servers}) AS done, "
    )
    assert masks.endswith(" GROUP BY mutation_id SETTINGS skip_unavailable_shards = 0")
    assert f" GROUP BY mutation_id HAVING min(is_done) = 1 AND count() = {servers} " in last
    assert masks_params == last_params == {"db": "loom", "t": "memory", "c": "loom"}


def test_the_stamp_writes_a_version_above_the_row_it_read() -> None:
    """Filtered in the inner query, on the stored columns: a run of the saga that
    completed after the pass started keeps its row."""
    ch = _SQL()
    asyncio.run(erasure_ledger.stamp_storage_clear(["e1"], _ENDED, before=_STARTED, ch=ch))  # type: ignore[arg-type]
    [(sql, params)] = ch.sent
    assert "REPLACE ({at:DateTime} AS storage_clear_at, version + 1 AS version)" in sql
    inner = sql.split("FROM (", 1)[1]
    assert "FINAL WHERE id IN {ids:Array(UUID)} AND status = 'completed' AND " in inner
    assert "storage_clear_at IS NULL AND last_checkpoint_at < {before:DateTime}" in inner
    assert params == {"ids": ["e1"], "at": _ENDED, "before": _STARTED}
    nothing = _SQL()
    asyncio.run(erasure_ledger.stamp_storage_clear([], _ENDED, before=_STARTED, ch=nothing))  # type: ignore[arg-type]
    assert nothing.sent == []


def test_the_unstamped_read_takes_a_page_by_id_of_terminal_rows_of_an_earlier_second() -> None:
    """The terminal row's own write time: a replay after a restore keeps the first run's
    `completed_at` and deletes again."""
    ch = _SQL()
    read = erasure_ledger.unstamped_completed(
        before=_STARTED,
        refused=["held"],
        after=None,
        limit=1000,
        ch=ch,  # type: ignore[arg-type]
    )
    asyncio.run(read)
    asyncio.run(
        erasure_ledger.unstamped_completed(
            before=_STARTED,
            refused=[],
            after="e1",
            limit=1000,
            ch=ch,  # type: ignore[arg-type]
        )
    )
    [(first, params), (second, after)] = ch.sent
    assert "status = 'completed' AND storage_clear_at IS NULL" in first
    assert "last_checkpoint_at < {before:DateTime} AND" in first and "id > " not in first
    assert "AND org NOT IN {refused:Array(String)} ORDER BY id LIMIT {limit:UInt32}" in first
    assert params == {"before": _STARTED, "refused": ["held"], "limit": 1000}
    assert "AND id > {after:UUID} AND" in second and after["after"] == "e1"
    # what `may_have_tombstoned` reads, and the write's Unix second
    assert first.startswith(
        "SELECT id, org, scope_type, purge, census, toUnixTimestamp(last_checkpoint_at) AS "
        "written FROM"
    )
