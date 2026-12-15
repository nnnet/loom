"""An erasure's Postgres step removes its scope in pages of at most
`pg_erasure_page_rows` heads and revisions, a user's dependents in the page with the
rows that fed them. Each id counts its head and its revisions."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.core import pg
from server.erasure.store import steps_pg
from server.settings import settings
from tests.unit.memory_rows import CONTENT_KEY, sealed


def test_the_cut_is_the_longest_prefix_within_the_limit() -> None:
    candidates = [("a", 1), ("b", 5), ("c", 1)]
    assert steps_pg._within(candidates, 4) == ["a"]
    assert steps_pg._within(candidates, 8) == ["a", "b"]
    assert steps_pg._within(candidates, 100) == ["a", "b", "c"]
    assert steps_pg._within([], 4) == []


def test_a_memory_with_more_revisions_than_the_limit_is_a_page_of_its_own() -> None:
    assert steps_pg._within([("a", 10), ("b", 0)], 4) == ["a"]


def test_a_user_page_takes_the_dependents_first() -> None:
    cut = [("a", 1), ("b", 1)]
    assert steps_pg._page([("d", 1)], cut, 6) == (["d"], ["a", "b"])
    # Trimmed: b waits for a later page.
    assert steps_pg._page([("d", 3)], cut, 6) == (["d"], ["a"])
    # The dependents alone pass the limit: none of the user's rows.
    assert steps_pg._page([("d", 7)], cut, 6) == (["d"], [])
    assert steps_pg._page([("d", 2), ("e", 2)], cut, 4) == (["d"], [])
    assert steps_pg._page([], cut, 6) == ([], ["a", "b"])


async def test_each_run_reads_the_page_size_anew(monkeypatch: pytest.MonkeyPatch) -> None:
    limits: list[int] = []

    @contextlib.asynccontextmanager
    async def dedicated(**_: Any) -> AsyncIterator[None]:
        yield None

    async def page(*args: Any) -> tuple[int, list[float], bool]:
        limits.append(args[-1])
        return 0, [], True

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_erase_page", page)
    for rows in (3, 7):
        monkeypatch.setattr(settings, "pg_erasure_page_rows", rows)
        await steps_pg._erase_once("o", ["ns"], None)
    assert limits == [3, 7]


@pytest.mark.parametrize("found", ["in no part", "in the first part", "in every part"])
async def test_a_user_page_sends_postgres_a_statement_within_its_idle_limit(
    monkeypatch: pytest.MonkeyPatch, found: str
) -> None:
    """A user page of 1000 memories, whose keys take several parts, traced through
    `_erase_page` with fake I/O: every run of ClickHouse calls between two Postgres
    statements fits the idle limit then in force, the pool's until the page sets its own."""
    from types import SimpleNamespace
    from uuid import UUID

    from server.core import ch
    from server.erasure.store import consent, refusals

    monkeypatch.setattr(ch, "class_timeout_s", lambda cls: {"read": 30.0, "write": 60.0}[cls])
    monkeypatch.setattr(settings, "ch_replica_bound_retries", 2)
    monkeypatch.setattr(refusals, "_PAGE", 2)
    events: list[tuple[str, str]] = []
    first_reads: list[str] = []
    identity = {"org": "o", "namespace": "n", "agent": "a", "user_id": "u"}
    sources = [
        {
            **identity,
            "memory_key": f"notes/decision/{n:06d}",
            "row": sealed({"value": f'"fact {n}"'}),
            "content_key": CONTENT_KEY,
        }
        for n in range(1000)
    ]

    class Connection:
        @contextlib.asynccontextmanager
        async def transaction(self) -> AsyncIterator[None]:
            yield
            events.append(("pg", "COMMIT"))

        async def cursor(self, sql: str, *args: Any) -> AsyncIterator[dict[str, Any]]:
            if "loom.memory_revisions" in sql:
                for source in sources:
                    yield source

        async def execute(self, sql: str, *args: Any) -> None:
            events.append(("pg", sql))

        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            events.append(("pg", sql))
            return []

        async def fetchval(self, sql: str, *args: Any) -> int:
            events.append(("pg", sql))
            return 0

        async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
            events.append(("pg", sql))
            return {"n": 0, "live": 0, "left_s": []}

    class ClickHouse:
        async def query_all(self, sql: str, params: dict[str, Any], **_: Any) -> list[Any]:
            events.append(("read", sql))
            # In the parts `found` names, the first chunk read fills a page; the next finds none.
            if "loom.memory_chunks" in sql and "after0" not in params:
                first_reads.append(sql)
                if found == "in every part" or (
                    found == "in the first part" and len(first_reads) == 1
                ):
                    return [{"value": '"a chunk"', "page_key": ("k", n)} for n in range(2)]
            return []

    async def record(conn: Any, rows: Any, **_: Any) -> list[Any]:
        if rows:
            events.append(("pg", "INSERT INTO loom.memory_refusals"))
        return [dict(row) for row in rows]

    async def twin(ch: Any, rows: Any) -> None:
        if rows:
            events.append(("write", "INSERT INTO loom.memory_refusals"))

    async def nothing(*_: Any, **__: Any) -> list[Any]:
        return []

    async def candidates(*_: Any) -> tuple[list[Any], bool]:
        return [(("n", UUID(int=1)), 0)], True

    policy = SimpleNamespace(
        lock_erasure=nothing,
        lock_namespaces=nothing,
        record_postgres=record,
        insert_clickhouse=twin,
    )
    monkeypatch.setattr(consent, "_policy", policy)
    monkeypatch.setattr(refusals, "_default_client", ClickHouse)
    monkeypatch.setattr(steps_pg, "_candidates", candidates)
    monkeypatch.setattr(steps_pg, "_earlier_run", nothing)
    monkeypatch.setattr(steps_pg.usage_counts, "apply", nothing)
    await steps_pg._erase_page(Connection(), "o", ["n"], "u", 10)

    limit = int(pg.idle_timeout_ms())
    gaps: list[tuple[int, int]] = []
    reads = writes = 0
    for kind, sql in events:
        if kind == "pg":
            assert pg.idle_across_ch_ms(reads=reads, writes=writes) <= limit, events
            gaps.append((reads, writes))
            if "idle_in_transaction_session_timeout" in sql:
                limit = int(sql.rsplit("= ", 1)[1])
            reads = writes = 0
        elif kind == "read":
            reads += 1
        else:
            writes += 1
    # The keys took several parts, and each part's statement ends a gap after at most its
    # two reads and the twin insert of a page they found.
    assert len(first_reads) > 2
    assert max(gaps) == ((2, 0) if found == "in no part" else (2, 1))
