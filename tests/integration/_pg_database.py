"""A Postgres database of a test's own, migrated from empty and dropped afterwards, for
tests that write the cell state rows: in the shared database they would gate the
integration server (server/core/cell.py)."""

from __future__ import annotations

import contextlib
import os
import uuid
from collections.abc import AsyncIterator, Mapping
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

from server.core import pg
from server.core.schema import pg_migrate


def require_pg_dsn(authority: str, environ: Mapping[str, str]) -> None:
    """Refuse a run of the Postgres authority whose environment has no LOOM_PG_DSN.

    The fixtures read the DSN from the environment only, while the mode may come from
    the dotenv or settings file too: without this check every Postgres test of such a
    run skips and the run passes."""
    if authority == "postgres" and not environ.get("LOOM_PG_DSN"):
        raise pytest.UsageError(
            "the run is of the Postgres authority (LOOM_STORAGE_AUTHORITY=postgres from the "
            "environment, the dotenv file or the settings file) but LOOM_PG_DSN is not in "
            "the environment: export LOOM_PG_DSN"
        )


def with_database(dsn: str, name: str) -> str:
    return urlunsplit(urlsplit(dsn)._replace(path=f"/{name}"))


async def create_database(admin_dsn: str) -> tuple[str, str]:
    """A new, empty database on `admin_dsn`'s server: its name and its DSN."""
    import asyncpg

    name = f"loom_it_{uuid.uuid4().hex[:10]}"
    admin = await asyncpg.connect(admin_dsn)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        await admin.close()
    return name, with_database(admin_dsn, name)


async def drop_database(admin_dsn: str, name: str, *, force: bool = True) -> None:
    """Drop `name`; without `force`, an open backend refuses the drop instead."""
    import asyncpg

    admin = await asyncpg.connect(admin_dsn)
    try:
        await admin.execute(
            f'DROP DATABASE IF EXISTS "{name}"' + (" WITH (FORCE)" if force else "")
        )
    finally:
        await admin.close()


async def _journal_partitions(conn: Any) -> None:
    """The memory journal's partitions of this hour and the next, which a commit writes
    into and a server's boot adds (`pg_journal.prepare`)."""
    from server.memory.store import pg_journal

    for hour in pg_journal.hours_ahead(await conn.fetchval("SELECT now()"))[:2]:
        await conn.execute(
            f"CREATE TABLE loom.{pg_journal.partition_name(hour)} PARTITION OF "
            f"loom.memory_journal FOR VALUES FROM ('{hour.isoformat()}') "
            f"TO ('{(hour + timedelta(hours=1)).isoformat()}')"
        )


@contextlib.asynccontextmanager
async def own_database(*, journal: bool = True) -> AsyncIterator[str]:
    """The DSN of a new database holding every Postgres migration and, with `journal`, the
    journal partitions a commit needs."""
    dsn = os.environ.get("LOOM_PG_DSN") or pytest.skip("LOOM_PG_DSN not set")
    import asyncpg

    name, target = await create_database(dsn)
    try:

        @contextlib.asynccontextmanager
        async def _connect() -> AsyncIterator[Any]:
            conn = await asyncpg.connect(target)
            try:
                yield conn
            finally:
                await conn.close()

        await pg_migrate.migrate(connect=_connect)
        if journal:
            async with _connect() as conn:
                await _journal_partitions(conn)
        yield target
    finally:
        await drop_database(dsn, name)


@contextlib.asynccontextmanager
async def own_connection() -> AsyncIterator[Any]:
    """A connection to an `own_database` with the server's JSON codecs, and a temporary
    sequence `seqs` for the commit order a test's heads stamp."""
    import asyncpg

    async with own_database() as dsn:
        conn = await asyncpg.connect(dsn)
        try:
            await pg.init_connection(conn)
            await conn.execute("CREATE TEMP SEQUENCE seqs")
            yield conn
        finally:
            await conn.close()
