"""Placement opens once every live replica runs HOLD_WAITS_MIGRATION, the first build in
which every deleting path, erasures included, skips held documents: one replica below it
keeps `place` answering 503 OVERLOADED `holds_not_ready` and `list` answering
`rolling_out`; with every replica at it, `place` writes H-1."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from server.auth.machines import fleet_at as _REAL_FLEET_AT
from server.core import instances
from server.core.errors import OverloadedError
from server.erasure.domain.scopes import HOLD_WAITS_MIGRATION
from server.knowledge.api.models_legal_holds import (
    HoldTargetInput,
    KnowledgeLegalHoldListInput,
    KnowledgeLegalHoldPlaceInput,
)
from server.knowledge.app import legal_holds
from tests.unit.legal_holds_fake import NS, ORG, HoldsWorld
from tests.unit.legal_holds_fake import world as world  # the fixture


@pytest.fixture
def fleet(world: HoldsWorld, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The schema version each live replica reports, read by the real `fleet_at`."""
    from server.auth import machines

    versions: list[int] = []

    async def read_live(_ch: Any, *, all_deployments: bool = False) -> list[dict[str, Any]]:
        assert all_deployments
        return [{"schema_version": v} for v in versions]

    monkeypatch.setattr(instances, "read_live", read_live)
    monkeypatch.setattr(machines, "fleet_at", _REAL_FLEET_AT)  # the world fakes it
    world.source("a")
    return versions


def _place() -> Any:
    body = KnowledgeLegalHoldPlaceInput(
        org=ORG,
        namespace=NS,
        reason="Matter 2026-14",
        targets=[HoldTargetInput(kind="source", value="a")],
    )
    return asyncio.run(legal_holds.handle_knowledge_legal_hold_place(body))


def _placement() -> str:
    out = asyncio.run(
        legal_holds.handle_knowledge_legal_hold_list(
            KnowledgeLegalHoldListInput(org=ORG, namespace=NS)
        )
    )
    return out.placement


def test_a_replica_below_the_migration_keeps_placement_closed(
    world: HoldsWorld, fleet: list[int]
) -> None:
    fleet[:] = [HOLD_WAITS_MIGRATION, HOLD_WAITS_MIGRATION - 1, HOLD_WAITS_MIGRATION + 3]
    assert asyncio.run(legal_holds.place_ready()) is False
    with pytest.raises(OverloadedError) as e:
        _place()
    assert e.value.extra == {"retry_after_s": 30, "reason": "holds_not_ready"}
    assert e.value.message == legal_holds.PLACE_NOT_READY
    assert _placement() == "rolling_out"
    assert world.writes == []


def test_no_live_replica_read_keeps_placement_closed(fleet: list[int]) -> None:
    assert asyncio.run(legal_holds.place_ready()) is False


def test_every_replica_at_the_migration_opens_placement(
    world: HoldsWorld, fleet: list[int]
) -> None:
    fleet[:] = [HOLD_WAITS_MIGRATION, HOLD_WAITS_MIGRATION]
    assert asyncio.run(legal_holds.place_ready()) is True
    assert _placement() == "open"
    out = _place()
    assert out.placed is True and out.hold.hold_id == "H-1"
