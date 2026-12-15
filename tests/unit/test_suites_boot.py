"""The boot's copy of the regression suites a ClickHouse-only deployment left: under the
Postgres authority, once, before the process serves, a page at a time under the
namespace's suite lock, resumable from the last namespace its walk recorded; under the
ClickHouse authority, nothing (server/knowledge/app/suites_boot.py)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.core.ch import sequential_reads_active
from server.knowledge.app import suites_boot
from server.knowledge.domain.suites import PG_TABLES
from server.knowledge.store import pg_suites, suite_copies

STARTED = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
SUITES = "loom.knowledge_suites"


class _Conn:
    """The boot's session: each transaction, statement and lock in `log`."""

    def __init__(self, log: list[str]) -> None:
        self.log = log

    def transaction(self) -> Any:
        log = self.log

        class _Tx:
            async def __aenter__(self) -> None:
                log.append("begin")

            async def __aexit__(self, kind: Any, *_: Any) -> None:
                log.append("rollback" if kind else "commit")

        return _Tx()

    async def execute(self, sql: str, *args: Any, **_: Any) -> str:
        if "idle_in_transaction" in sql:
            self.log.append("idle")
        elif "pg_advisory_xact_lock_shared" in sql:
            self.log.append("lock shared")
        else:
            raise AssertionError(sql)
        return "OK"

    async def fetch(self, sql: str, *args: Any, **_: Any) -> list[Any]:
        assert "loom.suites/" in args
        return [{"k": 1}]


class _Boot:
    """A boot under the Postgres authority over ClickHouse rows the test sets: `rows`
    by `(org, namespace)` and table, the walk's row in `walk`."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.log: list[str] = []
        self.conn = _Conn(self.log)
        self.rows: dict[tuple[str, str], dict[str, list[dict[str, Any]]]] = {}
        self.walk: pg_suites.Walk | None = pg_suites.Walk(STARTED, ("", ""))
        self.ended_elsewhere_after: tuple[str, str] | None = None
        self.sessions = 0

        @asynccontextmanager
        async def session() -> AsyncIterator[Any]:
            self.sessions += 1
            yield self.conn

        async def open_walk(conn: Any) -> pg_suites.Walk | None:
            self.log.append("open walk")
            return self.walk

        async def advance_walk(conn: Any, walk: pg_suites.Walk, org: str, ns: str) -> bool:
            assert walk == self.walk
            self.log.append(f"walked {org}/{ns}")
            return (org, ns) != self.ended_elsewhere_after

        async def end_walk(conn: Any, walk: pg_suites.Walk) -> None:
            self.log.append("end walk")

        async def copy(conn: Any, table: str, org: str, ns: str, rows: list[Any]) -> int:
            self.log.append(f"copy {table} {org}/{ns} {len(rows)}")
            return len(rows)

        async def namespaces(after: tuple[str, str], *, ch: Any = None) -> list[Any]:
            self.log.append(f"namespaces after {after}")
            return [name for name in sorted(self.rows) if name > after][:2]

        async def page(table: str, org: str, ns: str, after: Any, *, ch: Any = None) -> Any:
            self.log.append(f"page {table} {org}/{ns} after {after}")
            rows = self.rows[(org, ns)].get(table, [])
            past = [r for r in rows if after is None or suite_copies.key_of(table, r) > after]
            return past[: suite_copies.TABLES[table].page_rows]

        monkeypatch.setattr(pg, "enabled", lambda: True)
        monkeypatch.setattr(pg, "migration_session", session)
        monkeypatch.setattr(pg, "idle_across_ch_read_ms", lambda: 1234)
        monkeypatch.setattr(pg_suites, "open_walk", open_walk)
        monkeypatch.setattr(pg_suites, "advance_walk", advance_walk)
        monkeypatch.setattr(pg_suites, "end_walk", end_walk)
        monkeypatch.setattr(pg_suites, "copy", copy)
        monkeypatch.setattr(suite_copies, "namespaces", namespaces)
        monkeypatch.setattr(suite_copies, "page", page)


@pytest.fixture
def boot(monkeypatch: pytest.MonkeyPatch) -> _Boot:
    return _Boot(monkeypatch)


def _revisions(n: int) -> list[dict[str, Any]]:
    return [{"suite": "billing", "revision": r} for r in range(1, n + 1)]


def _copy() -> int:
    return asyncio.run(suites_boot.copy_at_boot(object()))


def test_the_clickhouse_authority_copies_nothing(
    boot: _Boot, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    boot.rows = {("o", "a"): {SUITES: _revisions(1)}}
    assert _copy() == 0
    assert boot.log == [] and boot.sessions == 0


def test_a_copy_that_ended_is_not_run_again(boot: _Boot) -> None:
    boot.walk = None
    boot.rows = {("o", "a"): {SUITES: _revisions(1)}}
    assert _copy() == 0
    assert boot.log == ["open walk"] and boot.sessions == 1


def _pages(org: str, ns: str, tables: list[str]) -> list[str]:
    """One empty page of each of `tables`, each in its transaction under the lock."""
    return [
        line
        for table in tables
        for line in (
            "begin",
            "idle",
            "lock shared",
            f"page {table} {org}/{ns} after None",
            f"copy {PG_TABLES[table]} {org}/{ns} 0",
            "commit",
        )
    ]


def test_every_namespace_is_copied_a_page_at_a_time_under_its_lock(boot: _Boot) -> None:
    per_page = suite_copies.TABLES[SUITES].page_rows
    boot.rows = {("o", "a"): {SUITES: _revisions(per_page + 1)}, ("o", "b"): {}}
    assert _copy() == per_page + 1
    rest = list(suite_copies.TABLES)[1:]
    assert boot.log == [
        "open walk",
        "namespaces after ('', '')",
        "begin",
        "idle",
        "lock shared",
        f"page {SUITES} o/a after None",
        f"copy loom.suite_revisions o/a {per_page}",
        "commit",
        # a full page: the next starts past its last key
        "begin",
        "idle",
        "lock shared",
        f"page {SUITES} o/a after ('billing', {per_page})",
        "copy loom.suite_revisions o/a 1",
        "commit",
        *_pages("o", "a", rest),
        "walked o/a",
        *_pages("o", "b", list(suite_copies.TABLES)),
        "walked o/b",
        "namespaces after ('o', 'b')",
        "end walk",
    ]


def test_the_transaction_stays_idle_across_the_clickhouse_read(
    boot: _Boot, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[str] = []
    real = _Conn.execute

    async def execute(self: Any, sql: str, *args: Any, **kw: Any) -> str:
        seen.append(sql)
        return await real(self, sql, *args, **kw)

    boot.rows = {("o", "a"): {}}
    monkeypatch.setattr(_Conn, "execute", execute)
    _copy()
    idle = [q for q in seen if "idle_in_transaction" in q]
    assert idle and all(q.endswith("= 1234") for q in idle)


def test_a_walk_cut_short_goes_on_from_the_last_namespace_it_recorded(boot: _Boot) -> None:
    boot.walk = pg_suites.Walk(STARTED, ("o", "b"))
    boot.rows = {("o", "a"): {SUITES: _revisions(1)}, ("o", "c"): {SUITES: _revisions(2)}}
    assert _copy() == 2
    assert boot.log[:2] == ["open walk", "namespaces after ('o', 'b')"]
    assert "walked o/a" not in boot.log and "walked o/c" in boot.log
    assert boot.log[-1] == "end walk"


def test_a_walk_another_process_ended_stops_without_ending_it_again(boot: _Boot) -> None:
    boot.rows = {("o", "a"): {}, ("o", "b"): {}, ("o", "c"): {}}
    boot.ended_elsewhere_after = ("o", "a")
    _copy()
    assert "walked o/a" in boot.log and "walked o/b" not in boot.log
    assert "end walk" not in boot.log


def test_a_name_postgres_cannot_store_is_passed_over(boot: _Boot) -> None:
    boot.rows = {("o", "bad\x00name"): {SUITES: _revisions(1)}, ("o", "c"): {}}
    _copy()
    assert not any("bad" in line for line in boot.log if not line.startswith("namespaces"))
    assert "walked o/c" in boot.log and boot.log[-1] == "end walk"


class _Reads:
    """A ClickHouse client that records whether each read was sequentially consistent."""

    def __init__(self) -> None:
        self.sequential: list[bool] = []

    async def query_all(self, sql: str, **_: Any) -> list[Any]:
        self.sequential.append(sequential_reads_active())
        return []


def test_the_copys_clickhouse_reads_are_sequentially_consistent() -> None:
    """Fails when a read of the copy may miss what a lagging replica has not fetched: the
    copy runs once, so a namespace or a row it misses is never copied."""
    reads: Any = _Reads()
    asyncio.run(suite_copies.namespaces(("", ""), ch=reads))
    asyncio.run(suite_copies.page(SUITES, "o", "a", None, ch=reads))
    assert reads.sequential == [True, True]
