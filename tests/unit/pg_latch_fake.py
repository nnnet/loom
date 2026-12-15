"""The Postgres latch table under `server.knowledge.store.pg_mirror_latch`'s real
statements, through pg's own pool and transaction code, with no Postgres behind it."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from server.core import pg
from server.knowledge.store import mirror_latch, pg_mirror_latch


class Table:
    """The Postgres latch table and what each connection sent, in order."""

    def __init__(self) -> None:
        self.row: dict[str, Any] | None = None
        self.sent: list[str] = []
        self.commit_fails: BaseException | None = None
        self.commit_hold: asyncio.Event | None = None
        self.read_fails: BaseException | None = None
        self.pool = Pool(self)


class Conn:
    def __init__(self, table: Table) -> None:
        self.table = table

    def is_closed(self) -> bool:
        return False

    def terminate(self) -> None:
        self.table.sent.append("TERMINATE")

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.table.sent.append(sql)
        if self.table.read_fails is not None:
            raise self.table.read_fails
        row = self.table.row
        if sql == pg_mirror_latch._READ:
            return None if row is None else {"latched": row["set_at"] is not None}
        if sql == pg_mirror_latch._COPIED:
            return None if row is None else {"copied": row["copied"] is not None}
        raise AssertionError(sql)

    async def execute(self, sql: str, *args: Any) -> str:
        self.table.sent.append(sql)
        row = self.table.row
        if sql == pg_mirror_latch._SET:
            if row is None:
                self.table.row = {"set_at": "now", "copied": None}
            elif row["set_at"] is None:
                row["set_at"] = "now"
        elif sql == pg_mirror_latch._COPY:
            if row is None:
                self.table.row = {"set_at": "now" if args[0] else None, "copied": "now"}
            elif row["copied"] is None:
                row["set_at"] = row["set_at"] or ("now" if args[0] else None)
                row["copied"] = "now"
        elif sql != pg.DURABLE_MESSAGE:
            raise AssertionError(sql)
        return "OK"

    def transaction(self) -> Any:
        table = self.table

        class Tx:
            async def start(self) -> None:
                table.sent.append("BEGIN")

            async def commit(self) -> None:
                table.sent.append("COMMIT")
                if table.commit_hold is not None:
                    await table.commit_hold.wait()
                if table.commit_fails is not None:
                    raise table.commit_fails

            async def rollback(self) -> None:
                table.sent.append("ROLLBACK")

        return Tx()


class Pool:
    """asyncpg's pool as `pg._acquire` uses it; `out` counts its connections out, and
    `peak` the most out at once."""

    def __init__(self, table: Table) -> None:
        self.table = table
        self.out = self.peak = 0

    async def acquire(self, *, timeout: float) -> Conn:  # noqa: ASYNC109 — asyncpg's API
        self.out += 1
        self.peak = max(self.peak, self.out)
        return Conn(self.table)

    async def release(self, conn: Conn, *, timeout: float) -> None:  # noqa: ASYNC109
        self.out -= 1


def installed(monkeypatch: pytest.MonkeyPatch) -> Table:
    """A `Table` behind pg's own pool code, with `mirror_latch` calling the real
    `pg_mirror_latch` again in place of the autouse `mirror_latch_world` fixture's fakes."""
    latch = Table()

    async def _pool() -> Pool:
        return latch.pool

    monkeypatch.setattr(pg, "_pool_for_loop", _pool)
    monkeypatch.setattr(mirror_latch, "pg_mirror_latch", pg_mirror_latch)
    return latch
