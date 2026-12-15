"""The publication lanes (`server.memory.app.pg_lanes`): how the processes of a cell share
the lane slots, the outage mode a pass sets, what each check reports for the gauges, what
runs in ClickHouse-only mode, the sends alone a process keeps in flight, and the partition
blocks a send's inserts go in."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import ch_writes, leases, pg, pg_profile
from server.memory.app import pg_delivery, pg_lanes
from server.memory.store import pg_memory, pg_publish
from server.observability import pg_pipeline
from server.settings import settings
from tests.unit.clock_fake import ManualClock


class _Leases:
    """loom.leases as the lanes use it: a name is taken while no live row holds it, and a
    process that dies leaves its rows to expire."""

    def __init__(self) -> None:
        self.rows: dict[str, Any] = {}

    async def take(self, name: str, *, holder: str, **_: Any) -> Any:
        if name in self.rows:
            return None
        lease = SimpleNamespace(name=name, holder=holder, held=True, lost=False)

        async def release() -> None:
            if self.rows.get(name) is lease:
                del self.rows[name]

        lease.release = release
        self.rows[name] = lease
        return lease

    async def live_rows(self, prefix: str) -> int:
        return sum(name.startswith(prefix) for name in self.rows)

    async def live_named(self, names: Any) -> int:
        return sum(name in self.rows for name in names)

    def die(self, holder: str) -> None:
        """`holder`'s process stops: its rows expire, and its leases read lost."""
        for name, lease in list(self.rows.items()):
            if lease.holder == holder:
                del self.rows[name]
                lease.held, lease.lost = False, True


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> _Leases:
    rows = _Leases()

    async def release_shielded(lease: Any) -> None:
        await lease.release()

    async def standbys() -> tuple[str, int]:
        return "FIRST 1 (standby)", 1

    async def lane_pass(*, outage: bool = False, lane: int = 0) -> pg_delivery.LanePass:
        return pg_delivery.LanePass()

    monkeypatch.setattr(leases, "take", rows.take)
    monkeypatch.setattr(leases, "live_rows", rows.live_rows)
    monkeypatch.setattr(leases, "live_named", rows.live_named)
    monkeypatch.setattr(pg_pipeline, "_lane_checks", {})  # not the module's own
    monkeypatch.setattr(leases, "release_shielded", release_shielded)
    monkeypatch.setattr(pg_profile, "standby_state", standbys)
    monkeypatch.setattr(pg_delivery, "lane_pass", lane_pass)
    monkeypatch.setattr(settings, "pg_publish_lanes", 2)
    monkeypatch.setattr(settings, "pg_publish_interval_ms", 10)
    return rows


async def test_two_processes_hold_a_lane_each_and_one_takes_both_when_the_other_dies(
    table: _Leases,
) -> None:
    a, b = pg_lanes.Lanes("a"), pg_lanes.Lanes("b")
    try:
        await a.balance()
        assert sorted(a.slots) == [0, 1]  # alone in the cell
        await b.balance()
        assert b.slots == {}  # its share is one, and none is free
        await a.balance()
        assert sorted(a.slots) == [0]  # over its share: one given back
        await b.balance()
        assert sorted(b.slots) == [1]
        assert {n: r.holder for n, r in table.rows.items() if n.startswith("publish_lane/")} == {
            "publish_lane/0": "a",
            "publish_lane/1": "b",
        }
        table.die("b")
        await a.balance()
        assert sorted(a.slots) == [0, 1]
    finally:
        await a.stop(timeout_s=1)
        await b.stop(timeout_s=1)
    assert table.rows == {}  # a stop deletes the slot and presence rows


async def test_a_held_lane_passes_and_a_lane_given_back_stops(
    table: _Leases, monkeypatch: pytest.MonkeyPatch
) -> None:
    passes: list[bool] = []

    async def lane_pass(*, outage: bool = False, lane: int = 0) -> pg_delivery.LanePass:
        passes.append(outage)
        return pg_delivery.LanePass()

    monkeypatch.setattr(pg_delivery, "lane_pass", lane_pass)
    monkeypatch.setattr(settings, "pg_publish_lanes", 1)
    lanes = pg_lanes.Lanes("a")
    try:
        await lanes.balance()
        for _ in range(100):
            if passes:
                break
            await asyncio.sleep(0.01)
        assert passes and not any(passes)
        tasks = set(lanes.tasks)
        await lanes._give_back(0)
        seen = len(passes)
        await asyncio.wait(tasks, timeout=1)
        assert len(passes) == seen and all(t.done() for t in tasks)
    finally:
        await lanes.stop(timeout_s=1)


async def test_a_lane_with_no_flush_interval_still_pauses_between_passes(
    table: _Leases, monkeypatch: pytest.MonkeyPatch
) -> None:
    """LOOM_PG_PUBLISH_INTERVAL_MS 0 asks for no pause; a lane still waits `MIN_PAUSE_S`
    between passes rather than claiming back to back."""
    passes: list[bool] = []

    async def lane_pass(*, outage: bool = False, lane: int = 0) -> pg_delivery.LanePass:
        passes.append(outage)
        return pg_delivery.LanePass()

    monkeypatch.setattr(pg_delivery, "lane_pass", lane_pass)
    monkeypatch.setattr(settings, "pg_publish_lanes", 1)
    monkeypatch.setattr(settings, "pg_publish_interval_ms", 0)
    lanes = pg_lanes.Lanes("a")
    try:
        await lanes.balance()
        await asyncio.sleep(0.3)
    finally:
        await lanes.stop(timeout_s=1)
    assert 1 <= len(passes) <= 0.3 / pg_lanes.MIN_PAUSE_S + 2


@pytest.mark.parametrize(
    ("done", "outage", "after"),
    [
        (pg_delivery.LanePass(claimed=5, unanswered=5), False, True),
        (pg_delivery.LanePass(claimed=5, published=1, unanswered=4), True, False),
        (pg_delivery.LanePass(claimed=5, unanswered=5), True, True),
        (pg_delivery.LanePass(), True, True),  # nothing due: still waiting on ClickHouse
        (pg_delivery.LanePass(), False, False),
    ],
)
async def test_a_pass_that_lands_nothing_and_gets_no_answer_starts_the_outage_mode(
    monkeypatch: pytest.MonkeyPatch, done: pg_delivery.LanePass, outage: bool, after: bool
) -> None:
    async def lane_pass(*, outage: bool = False, lane: int = 0) -> pg_delivery.LanePass:
        return done

    monkeypatch.setattr(pg_delivery, "lane_pass", lane_pass)
    assert await pg_lanes._pass(0, outage) is after


async def test_a_failed_pass_keeps_the_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    async def lane_pass(*, outage: bool = False, lane: int = 0) -> pg_delivery.LanePass:
        raise pg.PostgresUnavailableError("failover")

    monkeypatch.setattr(pg_delivery, "lane_pass", lane_pass)
    assert await pg_lanes._pass(0, True) is True
    assert await pg_lanes._pass(0, False) is False


async def test_the_check_logs_an_error_once_the_standbys_are_dropped(
    table: _Leases, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    names = ["FIRST 1 (standby)"]

    async def standbys() -> tuple[str, int]:
        return names[0], 1

    monkeypatch.setattr(pg_profile, "standby_state", standbys)
    lanes = pg_lanes.Lanes("a")
    try:
        with caplog.at_level(logging.INFO, logger=pg_lanes.__name__):
            await lanes.balance()
            names[0] = ""
            await lanes.balance()
            await lanes.balance()
            names[0] = "FIRST 1 (standby)"
            await lanes.balance()
    finally:
        await lanes.stop(timeout_s=1)
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1 and "synchronous_standby_names is empty" in errors[0].message
    assert any("names standbys again" in r.message for r in caplog.records)


def _lane_check() -> pg_pipeline.LaneCheck:
    ((reading, _),) = pg_pipeline._lane_checks.values()
    return reading


async def test_the_check_times_a_slot_with_no_live_row_from_when_it_first_saw_one(
    table: _Leases, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = ManualClock(t=100.0)
    monkeypatch.setattr(pg_lanes, "time", clock)
    a, b = pg_lanes.Lanes("a"), pg_lanes.Lanes("b")
    try:
        for lanes in (a, b, a, b, a):
            await lanes.balance()
        assert sorted(a.slots) == [0] and sorted(b.slots) == [1]
        assert _lane_check() == pg_pipeline.LaneCheck(0.0, False)
        # b's slot row expires and b's checks fail, so b does not take it back, while b's
        # presence row still renews: a holds its share, one, and nobody holds slot 1.
        del table.rows["publish_lane/1"]
        await a.balance()
        assert _lane_check() == pg_pipeline.LaneCheck(0.0, False)
        clock.advance(21)
        await a.balance()
        assert _lane_check() == pg_pipeline.LaneCheck(21.0, False)
        table.rows.pop("publisher/b")
        clock.advance(1)
        await a.balance()  # b's presence expired: a's share is two, and it takes the slot
        assert sorted(a.slots) == [0, 1] and _lane_check() == pg_pipeline.LaneCheck(0.0, False)
    finally:
        await a.stop(timeout_s=1)
        await b.stop(timeout_s=1)


@pytest.mark.parametrize(
    ("names", "durability", "dropped"),
    [
        ("FIRST 1 (standby)", "synchronous", False),
        ("", "synchronous", True),
        # A deployment that accepts commits the primary alone holds names none on purpose.
        ("", "local", False),
    ],
)
async def test_the_check_reports_dropped_standbys_only_under_synchronous_durability(
    table: _Leases, monkeypatch: pytest.MonkeyPatch, names: str, durability: str, dropped: bool
) -> None:
    async def standbys() -> tuple[str, int]:
        return names, 0

    monkeypatch.setattr(pg_profile, "standby_state", standbys)
    monkeypatch.setattr(settings, "pg_durability", durability)
    lanes = pg_lanes.Lanes("a")
    try:
        await lanes.balance()
    finally:
        await lanes.stop(timeout_s=1)
    assert _lane_check() == pg_pipeline.LaneCheck(0.0, dropped)


async def test_clickhouse_only_and_delivery_off_run_no_lanes_and_a_web_replica_runs_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def forbidden(*_: Any, **__: Any) -> Any:
        raise AssertionError("no lease is read or taken")

    monkeypatch.setattr(leases, "take", forbidden)
    monkeypatch.setattr(leases, "live_rows", forbidden)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert pg_lanes.start() is None
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "pg_delivery_enabled", False)
    assert pg_lanes.start() is None
    # A replica that runs no background work runs them: they send what its requests commit.
    ran: list[bool] = []

    async def run(self: pg_lanes.Lanes) -> None:
        ran.append(True)

    monkeypatch.setattr(pg_lanes.Lanes, "run", run)
    monkeypatch.setattr(settings, "pg_delivery_enabled", True)
    monkeypatch.setattr(settings, "background_workers", "off")
    task = pg_lanes.start()
    assert task is not None
    await task
    await pg_lanes.stop()
    assert ran == [True]


def _claim(seq: int) -> Any:
    return SimpleNamespace(
        org="o",
        namespace="n",
        seq=seq,
        attempts=0,
        taken_over=False,
        suspect=False,
        isolate=True,
        deadline=time.monotonic() + 30,
    )


async def test_a_process_keeps_at_most_four_sends_alone_in_flight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each isolated claim goes in a task beside the pass, at most four in flight a process:
    a pass claims no more to send alone than there is room for, and hands back unsent, due
    again soon and uncounted, any that another pass took the room from."""
    hang = asyncio.Event()
    started: list[int] = []
    held_back: list[int] = []
    alone: list[int] = []

    async def beside(c: Any, refused: Any) -> None:
        started.append(c.seq)
        await hang.wait()

    async def hold_back(claims: list[Any]) -> None:
        held_back.extend(c.seq for c in claims)

    async def claim_due(limit: int, **kw: Any) -> list[Any]:
        alone.append(kw["alone"])
        return [_claim(seq) for seq in range(min(kw["alone"], 6))]

    monkeypatch.setattr(pg_delivery, "_beside", beside)
    monkeypatch.setattr(pg_memory, "hold_back", hold_back)
    monkeypatch.setattr(pg_memory, "claim_due", claim_due)
    done = await pg_delivery.lane_pass()
    await asyncio.sleep(0)
    assert done.claimed == 4 and started == [0, 1, 2, 3] and held_back == []
    # With four in flight, the next pass claims none to send alone.
    assert (await pg_delivery.lane_pass()).claimed == 0
    assert alone == [4, 0]
    # Claims another pass took the room from are handed back.
    await pg_delivery._publish_pass([_claim(4), _claim(5)], refused=[], worker=True, beside=True)
    assert held_back == [4, 5] and started == [0, 1, 2, 3]
    hang.set()
    await pg_delivery.drain_alone(1)
    assert not pg_delivery._alone


def test_a_send_goes_in_blocks_of_at_most_100_partitions() -> None:
    month = ch_writes.partition_of("toYYYYMM(created_at)")
    assert month is not None
    rows = [
        {"created_at": datetime(2000 + i // 12, i % 12 + 1, 1), "org": f"o{i}"} for i in range(150)
    ]
    sent = pg_publish.blocks(rows, month)
    assert [len(b) for b in sent] == [100, 50]
    assert all(len({month(r) for r in b}) <= 100 for b in sent)
    # Rows of one month go in one insert, whatever else differs.
    same = [{"created_at": f"2026-12-{d:02d}T00:00:00", "org": f"o{d}"} for d in range(1, 29)]
    assert pg_publish.blocks(same, month) == [same]
    # A key over columns: each value its own partition; no key: one insert.
    by_org = ch_writes.partition_of("cityHash64(org, namespace) % 16")
    assert by_org is not None and len(pg_publish.blocks(rows, by_org)) == 2
    assert ch_writes.partition_of("tuple()") is None
    assert pg_publish.blocks(rows, None) == [rows]
