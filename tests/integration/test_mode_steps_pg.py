"""The one-time steps of the first boot under the Postgres authority, against Postgres, on
a database of the test's own (LOOM_PG_DSN): a step copies once, two processes booting
together copy once, a copy stopped after a page resumes at the next with its record
holding the last committed key, a passed record keeps no cursor, and the CLI refuses a
saga until every step has passed (server/core/mode_steps.py, server/cli/_ch.py)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from server import boot
from server.cli import _ch
from server.core import mode_steps, pg
from server.erasure.store import pg_ledger
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

STEP = "queue_carried:test_queue"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            await pg.execute("CREATE TABLE public.carried (k int PRIMARY KEY)")
            yield target
        finally:
            await pg.close_pool()


class _Source:
    """A ClickHouse table of keys 1..n, two a page; `stop_after` pages are read before a
    read fails, as a stopped process's would. `reading` is set once a read starts, and
    with `hold` each read waits for it."""

    def __init__(
        self, n: int, *, stop_after: int | None = None, hold: asyncio.Event | None = None
    ) -> None:
        self.keys = list(range(1, n + 1))
        self.stop_after = stop_after
        self.hold = hold
        self.reading = asyncio.Event()
        self.reads = 0
        self.clears = 0

    async def page(self, after: Any) -> mode_steps.Page:
        if self.reads == self.stop_after:
            raise ConnectionError("stopped")
        self.reads += 1
        self.reading.set()
        if self.hold is not None:
            await self.hold.wait()
        keys = [k for k in self.keys if after is None or k > after][:2]
        if not keys:
            return mode_steps.Page(None, None)

        async def insert(conn: Any) -> int:
            status = await conn.execute(
                "INSERT INTO public.carried SELECT unnest($1::int[]) ON CONFLICT DO NOTHING",
                keys,
            )
            return int(status.split()[-1])

        return mode_steps.Page(insert, keys[-1])

    async def clear(self) -> None:
        self.clears += 1
        self.keys = []

    def step(self) -> mode_steps.Step:
        return mode_steps.Step(self.page, self.clear)


async def _carried() -> list[int]:
    return [r["k"] for r in await pg.fetch("SELECT k FROM public.carried ORDER BY k")]


async def _record() -> Any:
    return await pg.fetchrow(
        "SELECT cursor, passed_at FROM loom.mode_step_passes WHERE step = $1", STEP
    )


async def test_a_step_copies_once_and_resumes_after_a_stop(dsn: str) -> None:
    stopped = _Source(5, stop_after=2)
    with pytest.raises(ConnectionError):
        await mode_steps.run_once(STEP, stopped.step())
    record = await _record()
    assert record["cursor"] == 4 and record["passed_at"] is None
    assert await _carried() == [1, 2, 3, 4] and stopped.clears == 0

    resumed = _Source(5)
    assert await mode_steps.run_once(STEP, resumed.step()) == 1
    assert resumed.reads == 2 and resumed.clears == 1
    record = await _record()
    assert record["cursor"] is None and record["passed_at"] is not None
    assert await _carried() == [1, 2, 3, 4, 5]

    again = _Source(5)
    assert await mode_steps.run_once(STEP, again.step()) == 0
    assert again.reads == 0 and again.clears == 0


async def _advisory_waiters() -> int:
    return int(
        await pg.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
            "AND wait_event_type = 'Lock' AND wait_event = 'advisory'"
        )
    )


async def test_two_processes_booting_together_copy_once(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Two long places, so the second boot opens its own session and waits on the advisory
    # lock, as a second process would, not on this process's one place.
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 2)
    hold = asyncio.Event()
    first, second = _Source(5, hold=hold), _Source(5)
    one = asyncio.create_task(mode_steps.run_once(STEP, first.step()))
    await asyncio.wait_for(first.reading.wait(), 10)
    two = asyncio.create_task(mode_steps.run_once(STEP, second.step()))
    for _ in range(200):
        if await _advisory_waiters():
            break
        await asyncio.sleep(0.05)
    assert await _advisory_waiters() == 1
    hold.set()
    assert list(await asyncio.gather(one, two)) == [5, 0]
    assert first.clears == 1 and second.clears == 0 and second.reads == 0
    assert await _carried() == [1, 2, 3, 4, 5]


async def test_a_cli_saga_waits_for_every_step(dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(boot, "MODE_STEPS", {STEP: lambda _ch, _left_out: _Source(0).step()})
    with pytest.raises(_ch.ModeStepsOpen, match=STEP):
        await _ch.check_mode_steps()  # no record yet
    stopped = _Source(5, stop_after=1)
    with pytest.raises(ConnectionError):
        await mode_steps.run_once(STEP, stopped.step())
    with pytest.raises(_ch.ModeStepsOpen, match=STEP):
        await _ch.check_mode_steps()  # an open record
    done = _Source(5)
    await mode_steps.run_once(STEP, done.step())
    await _ch.check_mode_steps()
    # A Postgres the migration has not reached refuses too.
    await pg.execute("DROP TABLE loom.mode_step_passes")
    assert await mode_steps.open_steps([STEP]) == [STEP]
    with pytest.raises(_ch.ModeStepsOpen, match=STEP):
        await _ch.check_mode_steps()


async def test_the_uncompleted_scopes_include_abandoned_sagas(dsn: str) -> None:
    now = datetime.now(UTC)
    for scope, completed, abandoned in (
        ("open", None, None),
        ("abandoned", None, now),
        ("completed", now, None),
    ):
        await pg.execute(
            "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
            "completed_at, abandoned_at) VALUES ('o', $1, 'user_id', $2, $3, $4, $5)",
            uuid4(),
            scope,
            now,
            completed,
            abandoned,
        )
    found = {r["scope_value"] for r in await pg_ledger.uncompleted_scopes()}
    assert found == {"open", "abandoned"}
