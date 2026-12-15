"""The worker child owns a cell-only producer before it starts supervised work."""

from __future__ import annotations

import asyncio
import contextlib
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from server import boot, worker_main
from server.core import ch as ch_module
from server.core import instances, pg, retirement
from server.insights.app import provider_barrier
from server.memory.app import embedder_calibration
from server.settings import settings
from server.workers import child, leader


@pytest.fixture
async def worker_boot(monkeypatch):
    events = []
    tasks = []
    producers = []
    expected = RuntimeError("first cell write failed")
    fail = [False]
    first_error = [expected]
    sent = []  # the child's Postgres statements
    cleanup_errors = {}
    gate = retirement.get_gate()

    async def state_loop():
        try:
            await asyncio.Event().wait()  # _serve owns and gathers this cell-state service.
        finally:
            events.append("state stopped")

    async def state():
        events.append("cell state")
        task = asyncio.create_task(state_loop())
        tasks.append(task)
        return [task]

    async def enroll():
        gate.enrolled = True

    async def execute(sql, *_args):
        sent.append(sql)
        if sql == instances._UPSERT_CELL:
            events.append("cell beat")
            if fail[0]:
                raise first_error[0]
        return "OK"

    @contextlib.asynccontextmanager
    async def transaction():
        yield SimpleNamespace(execute=execute)

    async def services(_ch):
        events.append("services")
        return []

    async def drain():
        events.append("drain")

    async def leave(_ch, **_kwargs):
        events.append("retire")
        assert all(task.done() for task in producers)
        if "leave" in cleanup_errors:
            raise cleanup_errors["leave"]

    async def close():
        events.append("close")
        if "close" in cleanup_errors:
            raise cleanup_errors["close"]

    class Thread:
        def __init__(self, *, target, args, **_kwargs):
            self.target, self.args = target, args

        def start(self):
            if self.target is child.read_deadlines:
                self.args[2]()  # Parent EOF requests normal shutdown without a real thread.

    class Supervisor:
        def start_all(self):
            events.append("supervisor")
            producers.extend(gate.producers)

        async def stop_all(self, **_kwargs):
            events.append("supervisor stopped")

    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", lambda *_args: None)
    monkeypatch.setattr(worker_main.threading, "Thread", Thread)
    monkeypatch.setattr(settings, "cell", "eu-2")
    monkeypatch.setattr(settings, "serves_traffic", True)
    monkeypatch.setattr(settings, "instance_heartbeat_seconds", 10.0)
    monkeypatch.setattr(leader, "_CURRENT", None)
    ch = SimpleNamespace(connect=AsyncMock())
    monkeypatch.setattr(ch_module, "get_client", lambda: ch)
    monkeypatch.setattr(boot, "open_storage_authority", AsyncMock())
    monkeypatch.setattr(boot, "close_storage_authority", close)
    monkeypatch.setattr(boot, "start_cell_state", state)
    monkeypatch.setattr(boot, "leave_deployment", leave)
    monkeypatch.setattr(provider_barrier, "register_process", enroll)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(worker_main, "_start_services", services)
    monkeypatch.setattr(worker_main, "get_supervisor", Supervisor)
    monkeypatch.setattr(worker_main, "_drain", drain)
    monkeypatch.setattr(child, "beat", AsyncMock())
    monkeypatch.setattr(embedder_calibration, "stop_refresh_loop", lambda: None)
    # The real freeze collects the whole test process's heap, which takes seconds once other
    # tests have filled it; test_workers_child.py runs the real one.
    monkeypatch.setattr(boot, "build_embedder", lambda: events.append("embedder built"))
    monkeypatch.setattr(boot, "freeze_startup_heap", lambda: events.append("heap frozen"))
    return SimpleNamespace(
        events=events,
        tasks=tasks,
        producers=producers,
        expected=expected,
        fail=fail,
        first_error=first_error,
        sent=sent,
        cleanup_errors=cleanup_errors,
        gate=gate,
    )


@pytest.mark.asyncio
async def test_worker_acknowledges_own_cell_before_work_and_stops_it_before_retirement(worker_boot):
    value = worker_boot
    try:
        async with asyncio.timeout(1.0):
            await worker_main._serve(-1, -1)
        assert "cell beat" in value.events
        # Committed after the local flush, so a stalled synchronous standby holds no boot.
        assert value.sent[:2] == [instances.org_registry.LOCAL_COMMIT, instances._UPSERT_CELL]
        assert value.events.index("cell state") < value.events.index("cell beat")
        assert value.events.index("cell beat") < value.events.index("services")
        assert value.events.index("services") < value.events.index("embedder built")
        assert value.events.index("embedder built") < value.events.index("supervisor")
        assert value.events.index("supervisor") < value.events.index("heap frozen")
        assert value.producers and all(task.done() for task in value.producers)
        assert all(task.done() for task in value.tasks)
        assert value.events.index("drain") < value.events.index("retire")
        assert value.gate.producers_stopped is True
        assert settings.serves_traffic is True
    finally:
        for task in value.tasks + value.producers:
            task.cancel()
        await asyncio.gather(*value.tasks, *value.producers, return_exceptions=True)


@pytest.mark.asyncio
async def test_first_worker_cell_write_failure_retains_cause_and_never_starts_work(worker_boot):
    value = worker_boot
    value.fail[0] = True
    try:
        async with asyncio.timeout(1.0):
            with pytest.raises(RuntimeError) as caught:
                await worker_main._serve(-1, -1)
        assert caught.value is value.expected
        assert "cell state" in value.events and "cell beat" in value.events
        assert "services" not in value.events and "supervisor" not in value.events
        assert all(task.done() for task in value.tasks)
    finally:
        for task in value.tasks + value.producers:
            task.cancel()
        await asyncio.gather(*value.tasks, *value.producers, return_exceptions=True)


@pytest.mark.asyncio
async def test_worker_without_cell_keeps_its_existing_no_observation_boot(worker_boot, monkeypatch):
    value = worker_boot
    monkeypatch.setattr(settings, "cell", "")
    try:
        async with asyncio.timeout(1.0):
            await worker_main._serve(-1, -1)
        assert "cell state" not in value.events and "cell beat" not in value.events
        assert "supervisor" in value.events
        assert value.producers == []
    finally:
        for task in value.tasks + value.producers:
            task.cancel()
        await asyncio.gather(*value.tasks, *value.producers, return_exceptions=True)


class _FalseFailure(RuntimeError):
    def __bool__(self):
        return False


# Fresh exceptions per case, so one case's notes and traceback never reach another.
_ERRORS = {
    "first": lambda: RuntimeError("first cell write failed"),
    "cancelled": lambda: asyncio.CancelledError("first cell write cancelled"),
    "false": lambda: _FalseFailure("first cell write false-valued failure"),
    "leave": lambda: asyncio.CancelledError("leave cancelled"),
    "close": lambda: RuntimeError("pool close failed"),
}
_CLOSE_NOTE = "workers child storage close cleanup also failed: RuntimeError"
_LEAVE_NOTE = "workers child deployment leave cleanup also failed: CancelledError"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("original_name", "leave_name", "close_name", "expected_name", "notes"),
    [
        pytest.param("first", None, "close", "first", [_CLOSE_NOTE], id="error-close"),
        pytest.param("cancelled", None, "close", "cancelled", [_CLOSE_NOTE], id="cancel-close"),
        pytest.param("false", None, "close", "false", [_CLOSE_NOTE], id="false-close"),
        pytest.param("first", "leave", None, "first", [_LEAVE_NOTE], id="error-leave-cancel"),
        pytest.param(None, None, "close", "close", [], id="healthy-close"),
        pytest.param(None, "leave", "close", "leave", [_CLOSE_NOTE], id="healthy-both"),
    ],
)
async def test_worker_cleanup_preserves_first_failure_and_attempts_both_closings(
    worker_boot, original_name, leave_name, close_name, expected_name, notes
):
    made = {name: _ERRORS[name]() for name in (original_name, leave_name, close_name) if name}
    original = made.get(original_name)
    leave_error, close_error = made.get(leave_name), made.get(close_name)
    expected = made[expected_name]
    value = worker_boot
    healthy = original is None
    value.fail[0] = not healthy
    value.first_error[0] = original
    if leave_error is not None:
        value.cleanup_errors["leave"] = leave_error
    if close_error is not None:
        value.cleanup_errors["close"] = close_error
    try:
        async with asyncio.timeout(1.0):
            with pytest.raises(BaseException) as caught:
                await worker_main._serve(-1, -1)
        assert "retire" in value.events and "close" in value.events
        assert value.events.index("retire") < value.events.index("close")
        assert caught.value is expected
        assert getattr(caught.value, "__notes__", []) == notes
        assert all(task.done() for task in value.tasks + value.producers)
        assert value.gate.producers_stopped is healthy
        if not healthy:
            assert "services" not in value.events and "supervisor" not in value.events
    finally:
        for task in value.tasks + value.producers:
            task.cancel()
        await asyncio.gather(*value.tasks, *value.producers, return_exceptions=True)


@pytest.mark.asyncio
async def test_worker_child_opens_the_source_worker_directory_around_its_work(
    worker_boot, monkeypatch
):
    from contextlib import asynccontextmanager

    from server.knowledge.app import mcp_worker_runtime

    value = worker_boot
    routes = SimpleNamespace()

    @asynccontextmanager
    async def opened(loaded):
        assert loaded == ("route",)
        value.events.append("routes opened")
        try:
            yield routes
        finally:
            value.events.append("routes closed")

    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(settings, "knowledge_source_worker_routes_file", "/routes.json")
    monkeypatch.setattr(mcp_worker_runtime.pg, "enabled", lambda: True)
    monkeypatch.setattr(mcp_worker_runtime, "load_worker_routes", lambda path: ("route",))
    monkeypatch.setattr(mcp_worker_runtime, "open_worker_routes", opened)
    monkeypatch.setattr(mcp_worker_runtime, "live_directory", lambda r: ("directory", r))
    seen = []
    start = worker_main.get_supervisor().start_all

    class Supervisor:
        def start_all(self):
            seen.append(mcp_worker_runtime.current_directory())
            start()

        async def stop_all(self, **_kwargs):
            value.events.append("supervisor stopped")

    monkeypatch.setattr(worker_main, "get_supervisor", Supervisor)
    try:
        async with asyncio.timeout(1.0):
            await worker_main._serve(-1, -1)
        # The sync's turns see the directory; its channels close after the work stops.
        assert seen == [("directory", routes)]
        assert value.events.index("routes opened") < value.events.index("supervisor")
        assert value.events.index("supervisor stopped") < value.events.index("routes closed")
        assert mcp_worker_runtime.current_directory() is None
    finally:
        for task in value.tasks + value.producers:
            task.cancel()
        await asyncio.gather(*value.tasks, *value.producers, return_exceptions=True)
