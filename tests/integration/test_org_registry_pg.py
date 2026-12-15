"""The org registry against a real Postgres (server/core/org_registry.py, migration 022):
the load reads live rows only and starts its cursor below a write that lands between
pages; one `cell.refresh` through the pool reads the delta in the transaction of its
cell-state read, which writes nothing, then acknowledges on the database's clock in a
transaction of its own, and a database that refuses writes fails the read once its map is
applied; the sweep drops rows not read for a day; and the point read a CLI makes, a
deleted row read as none. Each test runs in a database of its own (`_pg_database`)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.core import background, cell, election_fence, org_registry, pg
from server.core.provider_process import process_identity
from server.settings import settings
from tests.integration._pg_database import own_database


async def _state(org: str) -> str | None:
    return (await org_registry.lookup(org)).state


# A writer's upsert, taking the next change_seq; the tests write one row at a time.
_WRITE = (
    "INSERT INTO loom.orgs (org, state, change_seq) "
    "VALUES ($1, $2, (SELECT coalesce(max(change_seq), 0) + 1 FROM loom.orgs)) "
    "ON CONFLICT (org) DO UPDATE SET state = excluded.state, change_seq = excluded.change_seq"
)


async def _connect(dsn: str) -> Any:
    import asyncpg

    conn = await asyncpg.connect(dsn)
    await pg.init_connection(conn)
    return conn


@pytest.fixture
async def writer(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """A connection to a migrated database of the test's own, which the pool of this
    process, a cell's server process that holds the registry, also opens."""
    org_registry._reset_for_tests()
    cell._reset_for_tests()
    org_registry.hold()
    async with own_database() as dsn:
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(settings, "cell", "eu-1")
        monkeypatch.setattr(pg, "_expected", None)
        monkeypatch.setattr(cell, "_view", cell._View())
        await pg.close_pool()
        conn = await _connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()
            org_registry._reset_for_tests()
            cell._reset_for_tests()


class _BetweenPages:
    """The read's connection, with `writer`'s writes run after the first load page."""

    def __init__(self, conn: Any, writer: Any) -> None:
        self.conn, self.writer = conn, writer

    def __getattr__(self, name: str) -> Any:
        return getattr(self.conn, name)

    async def fetch(self, sql: str, *args: Any) -> Any:
        rows = await self.conn.fetch(sql, *args)
        if sql == org_registry._LOAD and args == ("", 1):
            await self.writer.execute(_WRITE, "a", "suspended")  # seq 4
            await self.writer.execute(_WRITE, "b", "active")  # seq 5, read by page 2
        return rows


async def test_the_load_reads_live_rows_from_a_cursor_below_a_write_between_pages(
    writer: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the cursor is the largest seq the pages returned (5): a's suspension at
    seq 4 would never be read."""
    monkeypatch.setattr(org_registry, "PAGE", 1)
    for org, state in [("a", "active"), ("b", "active"), ("gone", "deleted")]:
        await writer.execute(_WRITE, org, state)
    transaction = pg.transaction

    @contextlib.asynccontextmanager
    async def _transaction() -> AsyncIterator[Any]:
        async with transaction() as conn:
            yield _BetweenPages(conn, writer)

    monkeypatch.setattr(pg, "transaction", _transaction)
    assert await cell.refresh()
    assert [await _state(o) for o in ("a", "b", "gone")] == ["suspended", "active", None]
    # The load's cursor (3), then the delta's seqs 4 and 5, applied before the ack.
    assert await writer.fetchval("SELECT orgs_seq FROM loom.cell_readers") == 5


async def test_a_refresh_reads_the_delta_writing_nothing_then_acknowledges(
    writer: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    await writer.execute(_WRITE, "a", "active")
    assert await cell.refresh()  # loads a at seq 1, then acknowledges seq 1
    await writer.execute(_WRITE, "a", "suspended")
    await writer.execute("INSERT INTO loom.org_registry_state (required_at) VALUES (now())")
    read = org_registry.read
    read_in: list[Any] = []

    async def _read(conn: Any) -> Any:
        delta = await read(conn)
        # The read's transaction time, and no transaction id: it wrote nothing.
        read_in.append(await conn.fetchrow("SELECT now(), txid_current_if_assigned() AS id"))
        return delta

    monkeypatch.setattr(org_registry, "read", _read)
    assert await cell.refresh()
    assert cell.rows_read()
    assert read_in[0]["id"] is None
    assert await _state("a") == "suspended"
    assert (await org_registry.lookup("nobody")).missing  # required now
    row = await writer.fetchrow("SELECT participant, orgs_seq, read_at FROM loom.cell_readers")
    # The seq just applied, stamped with the database's time after the read.
    assert (row["participant"], row["orgs_seq"]) == (str(process_identity()), 2)
    assert row["read_at"] > read_in[0]["now"]


async def test_the_load_and_the_delta_read_the_legacy_mark(writer: Any) -> None:
    """An org host is served for a held org only while its row is not marked legacy_name:
    the load and the delta both read the column a directory sync writes."""
    mark = (
        "UPDATE loom.orgs SET legacy_name = $2, "
        "change_seq = (SELECT max(change_seq) + 1 FROM loom.orgs) WHERE org = $1"
    )
    await writer.execute(_WRITE, "acme", "active")
    await writer.execute(_WRITE, "old", "active")
    await writer.execute(mark, "old", True)
    assert await cell.refresh()
    assert org_registry.org_host_org("acme") and not org_registry.org_host_org("old")
    await writer.execute(mark, "acme", True)
    await writer.execute(mark, "old", False)
    assert await cell.refresh()
    assert not org_registry.org_host_org("acme") and org_registry.org_host_org("old")
    assert await _state("acme") == "active"


async def test_a_database_that_refuses_writes_applies_the_map_but_keeps_the_view(
    writer: Any,
) -> None:
    """The read lands and its map is applied, but the acknowledgement is refused, so the
    process keeps the last read a fence can see: its gate closes at the stale bound from
    there, before a fence's window passes the row."""
    await writer.execute(_WRITE, "a", "active")
    assert await cell.refresh()
    acknowledged = cell._view
    database = await writer.fetchval("SELECT current_database()")
    await writer.execute(f'ALTER DATABASE "{database}" SET default_transaction_read_only = on')
    await pg.close_pool()  # new sessions start read-only
    await writer.execute(_WRITE, "a", "suspended")
    assert not await cell.refresh()
    assert await _state("a") == "suspended"
    assert cell._view.read_at == acknowledged.read_at
    assert await writer.fetchval("SELECT orgs_seq FROM loom.cell_readers") == 1


async def test_the_sweep_drops_rows_not_read_for_a_day(writer: Any) -> None:
    await writer.execute(
        "INSERT INTO loom.cell_readers VALUES ('old', now() - interval '2 days', 4), "
        "('recent', now() - interval '1 hour', 0)"
    )
    org_registry.sweep_readers(election_fence.UNFENCED)
    assert await background.drain_task_sets(timeout_s=10)
    assert await writer.fetchval("SELECT array_agg(participant) FROM loom.cell_readers") == [
        "recent"
    ]


async def test_the_point_read_answers_the_state_and_whether_required(writer: Any) -> None:
    # No cell-state read has loaded the map, so `lookup` reads the one row, as a CLI does.
    await writer.execute(_WRITE, "a", "suspended")
    await writer.execute(_WRITE, "gone", "deleted")
    assert await _state("a") == "suspended"
    assert await _state("gone") is None  # a deleted row reads as none, as in the map
    assert not (await org_registry.lookup("nobody")).missing
    await writer.execute("INSERT INTO loom.org_registry_state (required_at) VALUES (now())")
    assert (await org_registry.lookup("nobody")).missing


async def test_the_registry_state_has_one_row(writer: Any) -> None:
    import asyncpg

    await writer.execute("INSERT INTO loom.org_registry_state (required_at) VALUES (now())")
    with pytest.raises(asyncpg.UniqueViolationError):
        await writer.execute("INSERT INTO loom.org_registry_state (required_at) VALUES (now())")
    # A state a later build adds is stored; the gate refuses it.
    await writer.execute(_WRITE, "later", "a-later-state")
    assert (await org_registry.lookup("later")).suspended
