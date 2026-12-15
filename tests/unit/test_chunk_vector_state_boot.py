"""The boot's copy of the document vector index state a ClickHouse-only deployment left:
under the Postgres authority, once, before the process serves, one walker under an
advisory lock and a page at a time, resumable from the last key a page committed; under
the ClickHouse authority, nothing (server/knowledge/app/vector_state_boot.py).

A defect these fail on: a row copied twice, left out, or copied with another version
than ClickHouse's millisecond; a page read or inserted by more than one booting process;
a process that serves before the copy ended; a walk cut short that starts over or skips
rows; a row whose name, detail, value or actor Postgres cannot store failing every boot;
a skipped row taken for the cursor; and the copy run after the process registers or
starts its workers.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server import boot
from server.core import pg
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index import state as index_state
from server.identity.app import transfers_boot
from server.knowledge.app import suites_boot, vector_state_boot
from server.knowledge.domain.chunk_terms import TERMS
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.knowledge.store import vector_state_copy
from tests.unit import clickhouse_local
from tests.unit.lifespan_calls import lifespan_calls
from tests.unit.pg_state_fake import FakePg, Session

ROOT = Path(__file__).resolve().parents[2]
Key = tuple[str, str, str]
START: Key = ("", "", "")
BASE_MS = 1_765_000_000_123


def row(org: str, ns: str, slot: str, value: str = "", detail: Any = None, **kw: Any) -> dict:
    """A row of the ClickHouse table as the page read answers it."""
    return {
        "org": org,
        "namespace": ns,
        "slot": slot,
        "value": value,
        "detail": detail if isinstance(detail, str) else json.dumps(detail or {}),
        "actor": kw.get("actor", "process:x"),
        "written_ms": kw.get("written_ms", BASE_MS),
    }


def key(r: dict[str, Any]) -> Key:
    return (r["org"], r["namespace"], r["slot"])


class PagedCH:
    """The ClickHouse table, answering the copy's page read alone, as its statement
    does: the rows after the key in key order, at most `n`. `fail` is the read numbers
    (from 0) that raise."""

    def __init__(self, rows: list[dict[str, Any]], *, fail: tuple[int, ...] = ()) -> None:
        self.rows = sorted(rows, key=key)
        self.pages: list[Key] = []
        self.fail = fail

    async def query_all(
        self, sql: str, params: dict[str, Any], *, settings: dict[str, Any]
    ) -> list[dict[str, Any]]:
        assert sql == vector_state_copy.PAGE
        assert settings == {"select_sequential_consistency": 1}
        after = (params["org"], params["ns"], params["slot"])
        read = len(self.pages)
        self.pages.append(after)
        await asyncio.sleep(0)
        if read in self.fail:
            raise ConnectionError("the replica went away")
        return [dict(r) for r in self.rows if key(r) > after][: params["n"]]


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> FakePg:
    monkeypatch.setattr(vector_state_boot, "PAGE_ROWS", 2)
    monkeypatch.setattr(vector_state_boot, "POLL_SECONDS", 0)
    return FakePg().install(monkeypatch)


@pytest.fixture
def sessions(db: FakePg, monkeypatch: pytest.MonkeyPatch) -> list[Session]:
    """Every boot session opened, in order; each one closes with its boot."""
    made: list[Session] = []

    @asynccontextmanager
    async def migration_session() -> AsyncIterator[Session]:
        session = Session(db)
        made.append(session)
        try:
            yield session
        finally:
            session.close()

    monkeypatch.setattr(pg, "migration_session", migration_session)
    return made


def _sent(sessions: list[Session], sql: str) -> int:
    return sum(s.sent.count(sql) for s in sessions)


def _cursor(db: FakePg) -> Key:
    assert db.marker is not None
    return (db.marker["after_org"], db.marker["after_namespace"], db.marker["after_slot"])


# In key order.
FIVE = [
    row("a", "n1", vi.BUILD, vi.READY, {"reset": BASE_MS + 1, "rows": 9}, written_ms=BASE_MS + 2),
    row("a", "n1", vi.METHOD, vi.HNSW, written_ms=BASE_MS),
    row("a", "n1", vi.RESET, "", {"reason": "set"}, written_ms=BASE_MS + 1),
    row("a", "n2", TERMS, "complete", {"cursor": ["doc://x", 3]}, written_ms=BASE_MS + 3),
    row("b", "n1", "terms_reset", "", written_ms=BASE_MS + 4),
]


@pytest.mark.parametrize(
    ("rows", "pages"),
    [
        # A short last page ends the walk.
        (FIVE, [START, key(FIVE[1]), key(FIVE[3])]),
        # A full last page is followed by an empty one, which ends it.
        (FIVE[:4], [START, key(FIVE[1]), key(FIVE[3])]),
    ],
)
async def test_every_row_is_copied_once_with_its_millisecond(
    db: FakePg, sessions: list[Session], rows: list[dict[str, Any]], pages: list[Key]
) -> None:
    ch = PagedCH(rows)
    assert await vector_state_boot.copy_at_boot(ch) == len(rows)
    assert ch.pages == pages
    assert db.rows == {
        key(r): {
            "value": r["value"],
            "detail": json.loads(r["detail"]),
            "actor": r["actor"],
            "written_ms": r["written_ms"],
        }
        for r in rows
    }
    assert db.marker is not None and db.marker["ended_at"] is not None
    assert _cursor(db) == key(rows[-1])
    assert _sent(sessions, pg_state.COPY_ROWS) == (len(rows) + 1) // 2
    assert db.lock_holder is None
    # The copied build row still names its reset: the build does not begin again.
    state = await index_state.build_state(DOCUMENT_INDEX, "a", "n1")
    assert state.reset == BASE_MS + 1 == state.detail["reset"]


async def test_a_boot_after_the_copy_ended_reads_one_marker(
    db: FakePg, sessions: list[Session]
) -> None:
    ch = PagedCH(FIVE)
    await vector_state_boot.copy_at_boot(ch)
    ch.pages.clear()
    assert await vector_state_boot.copy_at_boot(ch) == 0
    assert sessions[-1].sent == [pg_state.OPEN_COPY, pg_state.READ_COPY]
    assert ch.pages == []


async def test_a_walk_cut_short_goes_on_after_its_last_committed_page(
    db: FakePg, sessions: list[Session]
) -> None:
    ch = PagedCH(FIVE, fail=(1,))
    with pytest.raises(ConnectionError):
        await vector_state_boot.copy_at_boot(ch)
    assert set(db.rows) == {key(FIVE[0]), key(FIVE[1])}
    assert _cursor(db) == key(FIVE[1])
    assert db.marker is not None and db.marker["ended_at"] is None
    assert db.lock_holder is None
    assert await vector_state_boot.copy_at_boot(ch) == 3
    assert ch.pages == [START, key(FIVE[1]), key(FIVE[1]), key(FIVE[3])]
    assert set(db.rows) == {key(r) for r in FIVE}


async def test_booters_together_read_and_insert_each_page_once(
    db: FakePg, sessions: list[Session]
) -> None:
    """Eight processes boot at once: one walks, each page is read and inserted once,
    and none returns before the copy ended."""
    ch = PagedCH(FIVE)

    async def boot() -> int:
        copied = await vector_state_boot.copy_at_boot(ch)
        assert db.marker is not None and db.marker["ended_at"] is not None
        return copied

    copied = await asyncio.gather(*(boot() for _ in range(8)))
    assert sorted(copied) == [0] * 7 + [5]
    assert ch.pages == [START, key(FIVE[1]), key(FIVE[3])]
    assert _sent(sessions, pg_state.COPY_ROWS) == 3
    assert _sent(sessions, pg_state.END_COPY) == 1
    assert len(db.rows) == 5


async def test_a_dead_walker_s_successor_goes_on_from_the_cursor(
    db: FakePg, sessions: list[Session]
) -> None:
    """The walker's second read fails and its session ends, which frees the lock; a
    process that waited takes it and walks on from the last committed page."""
    ch = PagedCH(FIVE, fail=(1,))
    first, second = await asyncio.gather(
        vector_state_boot.copy_at_boot(ch),
        vector_state_boot.copy_at_boot(ch),
        return_exceptions=True,
    )
    assert isinstance(first, ConnectionError) or isinstance(second, ConnectionError)
    assert 3 in (first, second)
    assert ch.pages == [START, key(FIVE[1]), key(FIVE[1]), key(FIVE[3])]
    assert {key(r) for r in FIVE} == set(db.rows)
    assert db.marker is not None and db.marker["ended_at"] is not None


async def test_a_process_that_takes_the_lock_after_the_end_reads_no_page(
    db: FakePg, sessions: list[Session], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The copy ends between this process's marker read and its lock: it reads the
    marker again and returns, and frees the lock."""
    fetchval = Session.fetchval

    async def lock_after_the_end(self: Session, sql: str, *args: Any) -> Any:
        if sql == pg_state.TRY_COPY_LOCK and db.marker is not None:
            db.marker["ended_at"] = datetime.now(UTC)
        return await fetchval(self, sql, *args)

    monkeypatch.setattr(Session, "fetchval", lock_after_the_end)
    ch = PagedCH(FIVE)
    assert await vector_state_boot.copy_at_boot(ch) == 0
    assert ch.pages == []
    assert sessions[0].sent == [
        pg_state.OPEN_COPY,
        pg_state.READ_COPY,
        pg_state.TRY_COPY_LOCK,
        pg_state.READ_COPY,
        pg_state.COPY_UNLOCK,
    ]
    assert db.lock_holder is None


async def test_an_empty_table_ends_the_copy(db: FakePg, sessions: list[Session]) -> None:
    ch = PagedCH([])
    assert await vector_state_boot.copy_at_boot(ch) == 0
    assert ch.pages == [START]
    assert db.marker is not None and db.marker["ended_at"] is not None
    assert _cursor(db) == START
    assert _sent(sessions, pg_state.COPY_ROWS) == 0


# A row whose names Postgres cannot store, between storable ones: the first page ends on
# one, the second holds two alone.
SKIPPED = [
    row("a", "n1", vi.METHOD, vi.HNSW),
    row("a", "n2\x00", vi.METHOD, vi.HNSW),
    row("a", "n3", "s\x00", ""),
    row("a\x00", "n4", vi.RESET, ""),
    row("b", "n5", vi.METHOD, vi.BRUTE_FORCE),
]


async def test_a_row_postgres_cannot_name_is_left_out_and_never_the_cursor(
    db: FakePg, sessions: list[Session]
) -> None:
    ch = PagedCH(SKIPPED)
    assert await vector_state_boot.copy_at_boot(ch) == 2
    rows = sorted(SKIPPED, key=key)
    # Each page is read after the last key read, skipped or not.
    assert ch.pages == [START, key(rows[1]), key(rows[3])]
    assert set(db.rows) == {("a", "n1", vi.METHOD), ("b", "n5", vi.METHOD)}
    advanced = [a for s in sessions for a in s.sent if a == pg_state.ADVANCE_COPY]
    assert len(advanced) == 2  # the page of skipped rows alone moves no cursor
    assert _cursor(db) == ("b", "n5", vi.METHOD)


async def test_a_walker_after_a_skipped_tail_reads_it_again(
    db: FakePg, sessions: list[Session]
) -> None:
    """The cursor stays at the last copied key, so a walk cut after a page of skipped
    rows reads them again, and skips them again."""
    rows = sorted(SKIPPED, key=key)
    ch = PagedCH(SKIPPED, fail=(2,))
    with pytest.raises(ConnectionError):
        await vector_state_boot.copy_at_boot(ch)
    assert _cursor(db) == key(rows[0])
    assert await vector_state_boot.copy_at_boot(ch) == 1
    resumed = [key(rows[0]), key(rows[2]), key(rows[4])]
    assert ch.pages == [START, key(rows[1]), key(rows[3]), *resumed]
    assert set(db.rows) == {("a", "n1", vi.METHOD), ("b", "n5", vi.METHOD)}


async def test_a_detail_postgres_cannot_store_is_copied_exactly(
    db: FakePg, sessions: list[Session]
) -> None:
    """A build cursor and sample and a postings cursor that copy a chunk key holding a
    NUL or a lone surrogate (as JSON escapes in ClickHouse's text) read back exactly."""
    build = {"cursor": ["doc\x00one", 3], "sample": [["doc\udc80two", 1, 2]], "rows": 4}
    terms = {"cursor": ["doc\x00one", 7]}
    ch = PagedCH(
        [
            row("a", "n", vi.METHOD, vi.HNSW),
            row("a", "n", vi.BUILD, vi.BUILDING, json.dumps(build)),
            row("a", "n", TERMS, "filling", json.dumps(terms)),
        ]
    )
    assert await vector_state_boot.copy_at_boot(ch) == 3
    state = await index_state.build_state(DOCUMENT_INDEX, "a", "n")
    assert state.detail == build
    held, _now_ms = await pg_state.read_slots((TERMS,), org="a", namespace="n")
    assert [r["detail"] for r in held] == [terms]


@pytest.mark.parametrize(
    "detail", ["[1, 2]", '"text"', "not json", "", '{"a\\u0000b": 1}', '{"k": {"\\udc80": 1}}']
)
async def test_a_detail_that_is_no_object_or_has_a_bad_key_is_copied_as_empty(
    db: FakePg, sessions: list[Session], detail: str
) -> None:
    ch = PagedCH([row("a", "n", vi.BUILD, vi.READY, detail)])
    assert await vector_state_boot.copy_at_boot(ch) == 1
    assert db.rows[("a", "n", vi.BUILD)]["detail"] == {}


async def test_a_value_or_actor_postgres_cannot_store_is_copied_as_empty(
    db: FakePg, sessions: list[Session]
) -> None:
    ch = PagedCH(
        [
            row("a", "n", vi.METHOD, "hn\x00sw"),
            row("a", "n", vi.BUILD, vi.READY, actor="process:\udc80"),
        ]
    )
    assert await vector_state_boot.copy_at_boot(ch) == 2
    assert db.rows[("a", "n", vi.METHOD)]["value"] == ""
    assert db.rows[("a", "n", vi.BUILD)]["actor"] == ""
    assert db.rows[("a", "n", vi.BUILD)]["value"] == vi.READY


async def test_the_walker_reads_no_clock_and_waits_for_nothing(
    db: FakePg, sessions: list[Session], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The lone walker sends ClickHouse its page reads alone (the client answers no
    other statement) and never sleeps: it returns once its last page commits."""
    waits: list[float] = []
    sleep = asyncio.sleep

    async def recorded(delay: float, *args: Any) -> Any:
        if delay:
            waits.append(delay)
        return await sleep(delay, *args)

    monkeypatch.setattr(vector_state_boot, "POLL_SECONDS", 0.1)
    monkeypatch.setattr(asyncio, "sleep", recorded)
    assert await vector_state_boot.copy_at_boot(PagedCH(FIVE)) == 5
    assert waits == []


async def test_clickhouse_only_copies_nothing_and_sends_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    def refused(*_: Any, **__: Any) -> Any:
        raise AssertionError("a Postgres call under the ClickHouse authority")

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(pg, "migration_session", refused)
    ch = PagedCH(FIVE)
    assert await vector_state_boot.copy_at_boot(ch) == 0
    assert ch.pages == []


async def test_the_copy_runs_before_the_process_registers_or_starts_its_workers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The orphan sweep of a worker this process leads drops the partitions of a
    namespace whose method row is not copied yet."""
    calls = lifespan_calls()
    carry = calls.index("boot.carry_clickhouse_only_rows")
    assert carry < calls.index("register_process")
    assert carry < calls.index("_workers_child.worker_runner")

    copied: list[Any] = []

    async def copy(ch: Any) -> int:
        copied.append(ch)
        return 0

    async def nothing(_: Any) -> int:
        return 0

    monkeypatch.setattr(vector_state_boot, "copy_at_boot", copy)
    monkeypatch.setattr(suites_boot, "copy_at_boot", nothing)
    monkeypatch.setattr(transfers_boot, "carry_at_boot", nothing)
    ch = object()
    await boot.carry_clickhouse_only_rows(ch)
    assert copied == [ch]


def test_the_storage_layout_cites_the_rule_s_number() -> None:
    """Fails when a rebase renumbers the rolling-upgrade rule and the storage layout's row
    still cites the old number, which is then another rule's."""
    page = (ROOT / "docs/architecture/rolling-upgrades.md").read_text()
    rule = re.search(r"^(\d+)\. \*\*The document vector index state in Postgres\*\*", page, re.M)
    assert rule is not None
    layout = (ROOT / "docs/architecture/storage-layout.md").read_text()
    assert f"[rolling upgrades](rolling-upgrades.md), rule {rule.group(1)})" in layout


def _ms(at: str) -> int:
    return int(datetime.fromisoformat(at).replace(tzinfo=UTC).timestamp() * 1000)


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_the_page_read_runs_on_the_table(tmp_path: Path) -> None:
    """The page statement on the production table: the newest version of each slot,
    in the bytes' key order after the key (a NUL first), its version to the
    millisecond, at most `n`."""
    kept = clickhouse_local.KeptCH(tmp_path, clickhouse_local.ddl("chunk_vector_state"))
    stored = [
        ("a", "n1", vi.METHOD, vi.BRUTE_FORCE, "{}", "2026-01-01 00:00:00.001"),
        ("a", "n1", vi.METHOD, vi.HNSW, "{}", "2026-01-01 00:00:00.123"),
        ("a", "n1", vi.BUILD, vi.READY, '{"cursor": ["doc\\u0000x", 1]}', "2026-01-01 00:00:01.5"),
        ("a", "n\x002", vi.RESET, "", '{"reason": "set"}', "2026-01-01 00:00:02.000"),
        ("b", "n", TERMS, "complete", "{}", "2026-01-01 00:00:03.999"),
    ]
    columns = ("org", "namespace", "slot", "value", "detail", "written_at")
    await kept.insert(
        "loom.chunk_vector_state",
        [dict(zip(columns, r, strict=True)) | {"actor": "t"} for r in stored],
    )

    async def page(after: Key, n: int) -> list[dict[str, Any]]:
        return await vector_state_copy.page(after, n, ch=kept)

    first = await page(START, 2)
    assert [(*key(r), r["value"], int(r["written_ms"])) for r in first] == [
        ("a", "n\x002", vi.RESET, "", _ms("2026-01-01 00:00:02.000")),
        ("a", "n1", vi.BUILD, vi.READY, _ms("2026-01-01 00:00:01.500")),
    ]
    assert json.loads(first[1]["detail"]) == {"cursor": ["doc\x00x", 1]}
    rest = await page(key(first[-1]), 2)
    assert [(*key(r), r["value"], int(r["written_ms"])) for r in rest] == [
        ("a", "n1", vi.METHOD, vi.HNSW, _ms("2026-01-01 00:00:00.123")),
        ("b", "n", TERMS, "complete", _ms("2026-01-01 00:00:03.999")),
    ]
    assert await page(key(rest[-1]), 2) == []
