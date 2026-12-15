"""Under the Postgres authority the code-link queue's view stays until the link worker's
first pass and is gone after it, so a `loom.memory` insert then queues no row, with a
repository configured or none; a migrate run or a boot with nothing pending drops the view
again when a ClickHouse restore brings it back. Against a live ClickHouse migrated from
this checkout and a Postgres database of the test's own. The worker's keys live in a
state namespace of the test's own, which the boot and migrate step reads its marker from,
and the view is created again after each test, as the migration creates it, for the
tests that read the queue. Skips without LOOM_CH_HOST or LOOM_PG_DSN."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.core.paths import MIGRATIONS_DIR
from server.core.schema import link_queue_view
from server.core.schema.journal import split_statements
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

# The repositories the queue reader's last pass saw, and still configured: none to rescan.
_CONFIGURED = [["linkview-pg", "code-linkview"]]


def _view_ddl() -> str:
    """The view's CREATE as migration 026 runs it."""
    sql = (MIGRATIONS_DIR / "026_memory_code_links.sql").read_text()
    (stmt,) = [s for s in split_statements(sql) if f"loom.{link_queue_view.VIEW} " in s]
    return stmt


@dataclass
class World:
    ch: Any
    org: str
    ns: str  # the worker's state namespace


@pytest.fixture
async def world(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[World]:
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    import asyncpg

    from server.code.app import memory_links
    from server.core.ch import get_client
    from server.memory.app import code_link_cursors

    async with own_database() as dsn:
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2, init=pg.init_connection)

        @contextlib.asynccontextmanager
        async def transaction() -> AsyncIterator[Any]:
            async with pool.acquire() as conn, conn.transaction():
                yield conn

        ch = get_client()
        await ch.connect()
        try:
            monkeypatch.setattr(pg, "enabled", lambda: True)
            for name in ("fetch", "fetchrow", "fetchval", "execute"):
                monkeypatch.setattr(pg, name, getattr(pool, name))
            monkeypatch.setattr(pg, "transaction", transaction)
            monkeypatch.setattr(pg, "durable_transaction", transaction)
            state_ns = f"memory_code_links_{os.urandom(4).hex()}"
            monkeypatch.setattr(code_link_cursors, "NS", state_ns)
            # where the boot and migrate step reads the worker's marker
            monkeypatch.setattr(link_queue_view, "STATE_NAMESPACE", state_ns)
            org = unique_org("linkview-pg")
            await memory_links.set_link_cursor("repos", json.dumps(_CONFIGURED), namespace=state_ns)
            await ch.execute(_view_ddl())  # a test before this one may have dropped it
            yield World(ch, org, state_ns)
        finally:
            await ch.execute(_view_ddl())
            await ch.disconnect()
            await pool.close()


async def _listed() -> bool:
    from server.memory.store import code_links

    return await code_links.queue_view_listed()


async def _publish(world: World, key: str) -> None:
    """A `loom.memory` row of `world.org`, as a publication inserts it."""
    await world.ch.insert(
        "loom.memory",
        [
            {
                "org": world.org, "namespace": "notes", "agent": "a", "user_id": "-",
                "session_id": "-", "memory_key": key, "memory_id": uuid.uuid4(),
                "memory_type": "semantic", "value": "a note", "version": 1,
                "updated_at": datetime.now(UTC).replace(tzinfo=None, microsecond=0),
            }
        ],
    )  # fmt: skip


async def _queued(world: World, key: str) -> int:
    row = await world.ch.query_one(
        "SELECT count() AS n FROM loom.memory_code_link_queue "
        "WHERE org = {org:String} AND memory_key = {key:String}",
        {"org": world.org, "key": key},
    )
    return int((row or {}).get("n") or 0)


async def _first_pass(world: World) -> None:
    from server.memory.app import code_link_cursors, code_link_pass

    result = code_link_pass.PassResult()
    await code_link_cursors.link_revisions(
        100, result, refused=[], configured=_CONFIGURED, deadline=time.monotonic() + 60
    )
    assert not result.errors, result.errors


async def test_the_view_goes_with_the_first_pass_and_a_write_then_queues_nothing(
    world: World,
) -> None:
    from server.code.app import memory_links

    assert await _listed()
    await _publish(world, "before")
    assert await _queued(world, "before") == 1
    await _first_pass(world)
    assert "revisions" in await memory_links.worker_cursors("", namespace=world.ns)
    assert not await _listed()
    await _publish(world, "after")
    assert await _queued(world, "after") == 0


async def test_with_no_repository_configured_the_first_pass_still_drops_the_view(
    world: World,
) -> None:
    from server.code.app import memory_links
    from server.memory.app import code_link_cursors

    assert await _listed()
    await code_link_cursors.hand_over(100)
    assert "revisions" in await memory_links.worker_cursors("", namespace=world.ns)
    assert not await _listed()


async def test_a_boot_or_migrate_run_with_nothing_pending_drops_a_view_a_restore_brought_back(
    world: World, capsys: pytest.CaptureFixture[str]
) -> None:
    from server.code.app import memory_links
    from server.core.schema import migrate

    assert await _listed()  # as the migration, or a restore, created it
    # no marker: the first pass has not run, and the view stays
    assert await asyncio.to_thread(migrate.main, [], check_server=False) == 0
    assert "no pending migrations" in capsys.readouterr().out
    await asyncio.to_thread(migrate.drop_link_queue_view)  # the boot's step
    assert await _listed()
    await memory_links.set_link_cursor("revisions", "1", namespace=world.ns)
    assert await asyncio.to_thread(migrate.main, [], check_server=False) == 0
    out = capsys.readouterr().out
    assert "dropped loom.memory_code_link_queue_mv" in out and "no pending migrations" in out
    assert not await _listed()
    await world.ch.execute(_view_ddl())  # brought back again
    await asyncio.to_thread(migrate.drop_link_queue_view)
    assert not await _listed()
