"""Cell observations report this process without changing comparable fingerprints."""

from __future__ import annotations

import asyncio
import contextlib
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from server.cli import cell_attach_beats, cell_update_participants
from server.core import (
    cell,
    cell_router,
    deployment_config,
    instances,
    pg,
    provider_process,
    retirement,
)
from server.core.ch import current_query_tag
from server.settings import settings

IDENTITY = UUID("00000000-0000-0000-0000-000000000019")
PROOF = "host|boot|container|77|123|901|||cell-retirement-v1"


@pytest.fixture
def own_process(monkeypatch):
    monkeypatch.setattr(provider_process, "process_identity", lambda: IDENTITY)
    monkeypatch.setattr(
        provider_process, "host_proof", lambda: PROOF.removesuffix("|cell-retirement-v1")
    )
    monkeypatch.setattr(settings, "instance_heartbeat_seconds", 1.001)
    monkeypatch.setattr(settings, "serves_traffic", True)
    monkeypatch.setattr(cell, "gate_reason", lambda: "")
    # A process on a first cell whose state read landed: what the readers accept.
    monkeypatch.setattr(cell, "marked", lambda: True)
    monkeypatch.setattr(cell_router, "router_key", lambda: {"router": True, "router_why": ""})
    return retirement.get_gate()


async def _readers_accept(row: dict) -> None:
    """The readers of the whole heartbeat value take a row carrying attach_observation."""
    value = json.loads(row["fingerprint"])
    accepted = cell.as_value(cell.mine())
    assert cell.matches(value["fields"], accepted)
    assert "attach_observation" not in value["fields"]
    beat = cell_attach_beats.Beat(
        instance_id="p1",
        live=True,
        stopped=False,
        keys_fp="k",
        last_beat="2026-01-01 00:00:00.000",
        cell="first",
        mode="recording",
        value=value,
    )
    verdict = cell_attach_beats.judge([beat], "first", (accepted,), "refuse")
    assert (verdict.refusals, list(verdict.booting), verdict.live) == ([], [], 1)
    if value["serves"] is not True:
        return
    live = [{"instance_id": "p1", "serving": True}]
    stored = {**row, "instance_id": "p1", "cell": "first", "tenancy_mode": "enforced"}
    ch = SimpleNamespace()
    run = SimpleNamespace(
        args=SimpleNamespace(cell="first"),
        row={"is_first": True},
        owner=SimpleNamespace(conn=SimpleNamespace(fetch=AsyncMock(return_value=[stored]))),
    )
    rows = {str(IDENTITY): {"state": "running", "host_proof": PROOF}}
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(instances, "read_live", AsyncMock(return_value=live))
        found = await cell_update_participants.replacement(ch, run, rows, set(), accepted)
    assert found is True


@pytest.mark.asyncio
@pytest.mark.parametrize("role", ["server", "worker"])
async def test_the_observation_binds_the_actual_guarded_process(own_process, role):
    own_process.install(role)
    row = instances.cell_row()
    reported = json.loads(row["fingerprint"])
    assert reported.get("attach_observation") == {
        "protocol": 1,
        "role": role,
        "participant_id": str(IDENTITY),
        "host_proof": PROOF,
        "keys_fp": deployment_config.fingerprints(settings)["keys_fp"],
        "accepting": True,
        "period_ms": 1001,
    }
    assert reported["participant_id"] == str(IDENTITY)
    assert reported["v"] == cell.FINGERPRINT_VERSION
    assert reported["fields"] == cell.mine()
    assert reported["serves"] is (role == "server")
    assert settings.serves_traffic is True
    await _readers_accept(row)


def test_observation_acceptance_is_the_actual_cell_gate(own_process, monkeypatch):
    own_process.install("worker")
    monkeypatch.setattr(cell, "gate_reason", lambda: "cell state not read")
    reported = json.loads(instances.cell_row()["fingerprint"])
    assert reported["attach_observation"]["accepting"] is False


def test_a_long_integral_interval_remains_a_truthful_normal_observation(own_process, monkeypatch):
    own_process.install("server")
    monkeypatch.setattr(settings, "instance_heartbeat_seconds", 75.125)
    reported = json.loads(instances.cell_row()["fingerprint"])
    assert reported["attach_observation"]["period_ms"] == 75125


@pytest.mark.parametrize(
    "fault",
    [
        "uninstalled",
        "command",
        "birth",
        "malformed-birth",
        "fraction",
        "inf",
    ],
)
@pytest.mark.asyncio
async def test_unsupported_process_observation_never_invents_capability(
    own_process, monkeypatch, fault
):
    if fault != "uninstalled":
        own_process.install("command" if fault == "command" else "server")
    if fault in {"birth", "malformed-birth"}:
        monkeypatch.setattr(
            provider_process, "host_proof", lambda: "" if fault == "birth" else "unsupported"
        )
    if fault in {"fraction", "inf"}:
        period = 1.0005 if fault == "fraction" else float("inf")
        monkeypatch.setattr(settings, "instance_heartbeat_seconds", period)
    row = instances.cell_row()
    reported = json.loads(row["fingerprint"])
    assert "attach_observation" in reported and reported["attach_observation"] is None
    assert reported["participant_id"] == str(IDENTITY)
    assert reported["fields"] == cell.mine()
    await _readers_accept(row)


@pytest.mark.asyncio
async def test_cell_only_loop_retries_a_missed_beat_and_stops_its_owned_task(monkeypatch):
    beats = []
    outcomes = iter([None, RuntimeError("missed heartbeat"), None])

    async def execute(sql, *_args):
        if sql == instances._UPSERT_CELL:
            beats.append(sql)
            if error := next(outcomes):
                raise error
        return "OK"

    @contextlib.asynccontextmanager
    async def transaction():
        yield SimpleNamespace(execute=execute)

    monkeypatch.setattr(pg, "transaction", transaction)
    entered = asyncio.Event()
    resume = asyncio.Event()
    period = settings.instance_heartbeat_seconds
    sleeps = []
    tags = []

    async def sleep(delay):
        sleeps.append(delay)
        tags.append(current_query_tag())
        if len(sleeps) == 3:
            entered.set()
            await resume.wait()  # The test owns this blocked timer and releases it below.

    monkeypatch.setattr(instances.asyncio, "sleep", sleep)
    task = None
    try:
        task = await instances.start_cell_heartbeat()
        async with asyncio.timeout(0.5):
            await entered.wait()
        assert sleeps == [period, period, period]
        assert tags == [instances.QUERY_TAG] * 3
        assert len(beats) == 3
        assert current_query_tag() == ""
    finally:
        if task is not None:
            task.cancel()
        resume.set()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
