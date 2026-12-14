"""The boot copy of the KeeperMap mirror latch under the Postgres authority, and its repair
after a Postgres restore (server/knowledge/app/latch_boot.py); under the ClickHouse
authority, nothing."""

from __future__ import annotations

import asyncio
import weakref
from unittest.mock import AsyncMock

import asyncpg
import pytest

from server import boot
from server.core import pg
from server.identity.app import transfers_boot
from server.knowledge.app import latch_boot, suites_boot
from server.knowledge.store import mirror_latch, pg_mirror_latch
from server.settings import settings
from tests.unit.lifespan_calls import lifespan_calls
from tests.unit.pg_latch_fake import READ, Pool, Table

DURABLE_COPY = ["BEGIN", pg_mirror_latch._COPY, pg.DURABLE_MESSAGE, "COMMIT"]
DURABLE_MARKER = ["BEGIN", pg_mirror_latch._COPIED, pg.DURABLE_MESSAGE, "COMMIT"]


def erase(table: Table) -> None:
    """What an eraser's upsert leaves (`pg_mirror_latch`'s docstring)."""
    row = table.row or {"copied": "now"}
    table.row = {"set_at": None, "copied": row["copied"] or "now"}


@pytest.fixture
def table(monkeypatch: pytest.MonkeyPatch) -> Table:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "_pool_places_by_loop", weakref.WeakKeyDictionary())
    latch = Table()

    async def _pool() -> Pool:
        return latch.pool

    monkeypatch.setattr(pg, "_pool_for_loop", _pool)
    monkeypatch.setattr(pg_mirror_latch, "read", READ)
    return latch


def keeper(monkeypatch: pytest.MonkeyPatch, answer: bool | BaseException) -> AsyncMock:
    proof = AsyncMock(side_effect=answer) if isinstance(answer, BaseException) else None
    proof = proof or AsyncMock(return_value=answer)
    monkeypatch.setattr(mirror_latch, "keeper_enabled", proof)
    return proof


async def test_clickhouse_only_sends_nothing_and_opens_no_pool(
    monkeypatch: pytest.MonkeyPatch, mirror_latch_world
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(settings, "pg_dsn", "postgresql://unused.invalid/loom")
    monkeypatch.setattr(pg, "_pool_for_loop", AsyncMock(side_effect=AssertionError("no pool")))
    assert await latch_boot.copy_at_boot(mirror_latch_world) is False
    assert mirror_latch_world.calls == [] and mirror_latch_world.pg_calls == []


@pytest.mark.parametrize("keeper_set", [True, False], ids=["set", "fresh"])
async def test_a_first_boot_copies_the_keeper_latch_and_sets_the_marker(
    monkeypatch: pytest.MonkeyPatch, table: Table, keeper_set: bool
) -> None:
    proof = keeper(monkeypatch, keeper_set)
    assert await latch_boot.copy_at_boot(object()) is True
    assert table.row == {"set_at": "now" if keeper_set else None, "copied": "now"}
    assert table.sent == DURABLE_MARKER + DURABLE_COPY
    assert proof.await_count == 1
    assert await mirror_latch.enabled(ch=mirror_latch.get_client()) is keeper_set


async def test_a_marked_boot_sends_no_clickhouse_statement(
    monkeypatch: pytest.MonkeyPatch, table: Table
) -> None:
    table.row = {"set_at": None, "copied": "earlier"}
    proof = keeper(monkeypatch, True)
    assert await latch_boot.copy_at_boot(object()) is False
    proof.assert_not_awaited()
    # The marker read waits for the standbys too: a marker on the primary alone is not
    # trusted.
    assert table.sent == DURABLE_MARKER
    assert table.row == {"set_at": None, "copied": "earlier"}


async def test_a_latch_the_eraser_cleared_stays_absent_after_another_boot(
    monkeypatch: pytest.MonkeyPatch, table: Table
) -> None:
    keeper(monkeypatch, True)
    await latch_boot.copy_at_boot(object())
    erase(table)
    assert await latch_boot.copy_at_boot(object()) is False
    assert table.row == {"set_at": None, "copied": "now"}


async def test_two_boots_racing_an_erasure_never_set_the_latch_again(
    monkeypatch: pytest.MonkeyPatch, table: Table
) -> None:
    """Fails when the copy reads the marker, then writes whatever it finds: the boot that
    read Keeper first lands its copy after the other boot's copy and the erasure."""
    first_read = asyncio.Event()
    go_on = asyncio.Event()

    async def slow_keeper(ch: object) -> bool:
        if not first_read.is_set():
            first_read.set()
            await go_on.wait()
        return True

    monkeypatch.setattr(mirror_latch, "keeper_enabled", slow_keeper)
    slow = asyncio.create_task(latch_boot.copy_at_boot(object()))
    await first_read.wait()
    assert await latch_boot.copy_at_boot(object()) is True
    erase(table)
    go_on.set()
    assert await slow is True
    assert table.row == {"set_at": None, "copied": "now"}


async def test_a_keeper_proof_that_refuses_fails_the_boot_and_leaves_no_marker(
    monkeypatch: pytest.MonkeyPatch, table: Table
) -> None:
    keeper(monkeypatch, mirror_latch.LatchUnreadable())
    with pytest.raises(latch_boot.LatchCopyError, match="knowledge mirror latch"):
        await latch_boot.copy_at_boot(object())
    assert table.row is None
    assert table.sent == DURABLE_MARKER


@pytest.mark.parametrize("statement", ["marker", "copy"])
@pytest.mark.parametrize("found", [False, True], ids=["writes", "matches_nothing"])
async def test_a_standby_wait_that_failed_fails_the_boot(
    monkeypatch: pytest.MonkeyPatch, table: Table, statement: str, found: bool
) -> None:
    """Fails when the boot trusts a marker or a copy whose commit's standby wait failed,
    a marker found set and a copy that matched no row included."""
    keeper(monkeypatch, True)
    if found and statement == "marker":
        table.row = {"set_at": None, "copied": "earlier"}
    if statement == "marker":
        table.commit_fails = asyncpg.exceptions.ConnectionDoesNotExistError("lost")
    else:
        real_copy = pg_mirror_latch.copy

        async def copy_fails(keeper_set: bool) -> None:
            if found:
                # Another boot copied between this boot's marker read and its statement.
                table.row = {"set_at": "now", "copied": "other"}
            table.commit_fails = asyncpg.exceptions.ConnectionDoesNotExistError("lost")
            await real_copy(keeper_set)

        monkeypatch.setattr(pg_mirror_latch, "copy", copy_fails)
    with pytest.raises(latch_boot.LatchCopyError) as caught:
        await latch_boot.copy_at_boot(object())
    assert isinstance(caught.value.__cause__, pg.PostgresUnavailableError)
    assert caught.value.__cause__.extra["outcome_unknown"]
    assert pg.DURABLE_MESSAGE in table.sent


@pytest.mark.parametrize("live", [True, False])
async def test_a_postgres_restore_sets_the_latch_again_beside_a_live_mirror(
    monkeypatch: pytest.MonkeyPatch, table: Table, live: bool
) -> None:
    """Fails when a Postgres restore to before the first `ensure` leaves the latch absent
    while ClickHouse holds a mirror's documents."""
    table.row = {"set_at": None, "copied": "earlier"}

    class CH:
        async def query_one(self, sql: str, params: object = None) -> object:
            assert sql.startswith("SELECT 1 AS live FROM loom.knowledge_mirrors FINAL")
            assert "WHERE NOT deleted" in sql
            return {"live": 1} if live else None

    assert await latch_boot.reassert_after_restore(CH()) is live
    if live:
        assert table.row == {"set_at": "now", "copied": "earlier"}
        assert table.sent == ["BEGIN", pg_mirror_latch._SET, pg.DURABLE_MESSAGE, "COMMIT"]
    else:
        assert table.row == {"set_at": None, "copied": "earlier"} and table.sent == []


async def test_the_lifespan_copies_the_latch_before_it_sets_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a boot's `ensure` reads the Postgres latch before the copy filled it."""
    wanted = ["boot.carry_clickhouse_only_rows", "boot.require_session_protection"]
    assert [c for c in lifespan_calls() if c in wanted] == wanted
    copy = AsyncMock(return_value=False)
    monkeypatch.setattr(suites_boot, "copy_at_boot", AsyncMock(return_value=0))
    monkeypatch.setattr(transfers_boot, "carry_at_boot", AsyncMock(return_value=0))
    monkeypatch.setattr(latch_boot, "copy_at_boot", copy)
    ch = object()
    await boot.carry_clickhouse_only_rows(ch)
    copy.assert_awaited_once_with(ch)
