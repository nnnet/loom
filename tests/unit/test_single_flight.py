"""Callers that ask for a key while its task runs share that task's answer, and one that
stops waiting does not cancel the task the others share (`server.core.single_flight`)."""

from __future__ import annotations

import asyncio

from server.core.single_flight import SingleFlight


def test_concurrent_callers_of_one_key_share_one_task() -> None:
    calls: list[str] = []
    flights: SingleFlight[str, str] = SingleFlight()

    async def make() -> str:
        calls.append("x")
        await asyncio.sleep(0.01)
        return "answer"

    async def run() -> list[str]:
        return list(await asyncio.gather(*(flights.run("k", make) for _ in range(5))))

    assert asyncio.run(run()) == ["answer"] * 5 and calls == ["x"]
    asyncio.run(run())
    assert calls == ["x", "x"], "nothing is kept past the task"


def test_a_cancelled_first_caller_does_not_cancel_the_task_the_others_share() -> None:
    """A caller whose deadline passed is cancelled mid-task; a caller sharing that task must
    still get the answer, not a CancelledError."""
    flights: SingleFlight[str, str] = SingleFlight()

    async def make() -> str:
        await asyncio.sleep(0.02)
        return "answer"

    async def run() -> str:
        first = asyncio.ensure_future(flights.run("k", make))
        await asyncio.sleep(0)
        second = asyncio.ensure_future(flights.run("k", make))
        await asyncio.sleep(0)
        first.cancel()
        got = await second
        assert first.cancelled()
        assert not flights._running, "the finished task leaves the table"
        return got

    assert asyncio.run(run()) == "answer"


def test_a_started_task_runs_without_its_starter_waiting_and_is_shared() -> None:
    calls: list[str] = []
    flights: SingleFlight[str, str] = SingleFlight()

    async def make() -> str:
        calls.append("x")
        return "answer"

    async def run() -> str:
        started = flights.start("k", make)
        assert flights.start("k", make) is started  # running: the same task
        return await flights.run("k", make)

    assert asyncio.run(run()) == "answer" and calls == ["x"]
