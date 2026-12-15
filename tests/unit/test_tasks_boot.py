"""The first Postgres-authority boot's task copy (server/tasks/app/tasks_boot.py, the
chunked run in server/core/mode_steps.py `run_split`): every live task is copied once
with its lease, chunks are taken by the processes booting together and a stopped one goes
on from its cursor, a duplicate key stays on the first task, unstorable text is replaced
or its inbox skipped, ended and escalated times come from the row, the retention and the
unfinished erasures leave tasks out, and the finish truncates the lease KeeperMap and
moves the task stamps past ClickHouse's before the pass, after which a boot reads
nothing. The 16 chunks of a large inbox split random uuid4 ids in ClickHouse's own order
(clickhouse-local)."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from server.core import mode_steps, pg
from server.erasure.domain.scopes import Unfinished, unfinished
from server.settings import settings
from server.tasks.app import tasks_boot
from server.tasks.domain.reminders import REMINDER_KIND, REMINDER_SUBJECT
from server.tasks.store import pg_tasks, tasks_copy
from server.tasks.store.repo import TASK_COLS, TASK_FIELDS
from tests.unit import clickhouse_local

STEP = tasks_boot.STEP
NOW = datetime(2030, 1, 2, 3, 4, 5)


def _ch_order(task_id: str) -> tuple[int, int]:
    """ClickHouse's UUID order: the second 64-bit half first."""
    n = uuid.UUID(task_id).int
    return (n & ((1 << 64) - 1), n >> 64)


def _task(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": "acme",
        "inbox": "work",
        "namespace": "team",
        "task_id": str(uuid.uuid4()),
        "kind": "fix",
        "priority": 3,
        "disclosure": "internal",
        "status": "todo",
        "reason": "",
        "blocked_on": "",
        "not_before": None,
        "resume_at": None,
        "deadline": None,
        "defer_count": 0,
        "title": "a task",
        "brief": "{}",
        "from_agent": "bot",
        "from_subject": "alice@example.com",
        "origin": "",
        "parent_task_id": None,
        "idempotency_key": "",
        "owner": "",
        "attempt": 0,
        "fence": 0,
        "lease_until": None,
        "outcome": "{}",
        "last_actor": "process:bot",
        "created_at": NOW,
        "updated_at": NOW,
        "version": 1_893_553_445_000_000,
        "is_deleted": 0,
    }
    row.update(over)
    return row


class _ClickHouse:
    """`loom.tasks` as the copy's statements read it, in ClickHouse's task_id order."""

    def __init__(self, rows: list[dict[str, Any]], *, events_high: int = 0) -> None:
        self.rows = rows
        self.events_high = events_high
        self.reads: list[str] = []
        self.truncates = 0
        self.stop_at: int | None = None  # the page read that fails, as a stopped process's

    def live(self, org: str, inbox: str) -> list[dict[str, Any]]:
        return [
            r for r in self.rows if (r["org"], r["inbox"]) == (org, inbox) and not r["is_deleted"]
        ]

    async def inbox_sizes(self, ch: Any) -> list[dict[str, Any]]:
        self.reads.append("sizes")
        sizes: dict[tuple[str, str], int] = {}
        for r in self.rows:
            sizes[r["org"], r["inbox"]] = sizes.get((r["org"], r["inbox"]), 0) + 1
        return [{"org": o, "inbox": i, "n": n} for (o, i), n in sizes.items()]

    async def duplicate_keys(self, ch: Any, org: str, inbox: str) -> dict[tuple[str, str], str]:
        self.reads.append("keys")
        held: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for r in self.live(org, inbox):
            if r["idempotency_key"]:
                held.setdefault((r["from_subject"], r["idempotency_key"]), []).append(r)
        return {
            k: str(min(rs, key=lambda r: (r["created_at"], _ch_order(r["task_id"])))["task_id"])
            for k, rs in held.items()
            if len(rs) > 1
        }

    async def page(
        self, ch: Any, org: str, inbox: str, *, lo: Any, hi: Any, after: Any, limit: int
    ) -> list[dict[str, Any]]:
        if self.stop_at is not None and self.reads.count("page") == self.stop_at:
            raise ConnectionError("stopped")
        self.reads.append("page")
        rows = sorted(self.live(org, inbox), key=lambda r: _ch_order(r["task_id"]))
        rows = [
            r
            for r in rows
            if (lo is None or _ch_order(r["task_id"]) >= _ch_order(lo))
            and (hi is None or _ch_order(r["task_id"]) < _ch_order(hi))
            and (after is None or _ch_order(r["task_id"]) > _ch_order(after))
        ]
        return [dict(r, task_id=uuid.UUID(r["task_id"])) for r in rows[:limit]]

    async def truncate_task_leases(self, ch: Any) -> None:
        self.truncates += 1

    async def highest_stamp(self, ch: Any) -> int:
        self.reads.append("stamp")
        return max([r["version"] for r in self.rows] + [self.events_high])


class _Postgres:
    """The step and chunk records, the session advisory locks and loom.tasks; a statement
    inside a transaction lands at its commit."""

    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}
        self.tasks: dict[str, dict[str, Any]] = {}
        self.holders: dict[str, Any] = {}
        self.freed = asyncio.Condition()
        self.seq_floor: list[int] = []

    @asynccontextmanager
    async def session(self) -> AsyncIterator[_Conn]:
        conn = _Conn(self)
        try:
            yield conn
        finally:
            async with self.freed:
                for name in [n for n, c in self.holders.items() if c is conn]:
                    del self.holders[name]
                self.freed.notify_all()


class _Conn:
    def __init__(self, db: _Postgres) -> None:
        self.db = db
        self.staged: list[Any] | None = None
        self.copy: list[tuple[Any, ...]] = []

    def _apply(self, change: Any) -> None:
        if self.staged is None:
            change()
        else:
            self.staged.append(change)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        self.staged = []
        try:
            yield
        except BaseException:
            self.staged = None
            raise
        staged, self.staged = self.staged, None
        for change in staged:
            change()
        self.copy = []  # ON COMMIT DELETE ROWS

    async def execute(self, sql: str, *args: Any) -> str:
        db, records = self.db, self.db.records
        if sql == mode_steps._LOCK:
            async with db.freed:
                await db.freed.wait_for(lambda: db.holders.get(args[0], self) is self)
                db.holders[args[0]] = self
        elif sql == mode_steps._UNLOCK:
            async with db.freed:
                assert db.holders.pop(args[0]) is self
                db.freed.notify_all()
        elif sql == mode_steps._ADVANCE:
            step, cursor = args
            self._apply(lambda: records.setdefault(step, {"passed_at": None}).update(cursor=cursor))
        elif sql == mode_steps._PASS:
            self._apply(lambda: records.__setitem__(args[0], {"cursor": None, "passed_at": "now"}))
        elif sql == mode_steps._PASS_CHUNK:
            self._apply(lambda: records[args[0]].update(passed_at="now"))
        elif sql == mode_steps._DROP_CHUNKS:

            def drop() -> None:
                for name in [n for n in records if n.startswith(args[0] + "/")]:
                    del records[name]

            self._apply(drop)
        elif sql == pg_tasks._STAGE:
            pass
        elif sql == pg_tasks._INSERT_COPIED:
            rows = [dict(zip(pg_tasks._COPIED, r, strict=True)) for r in self.copy]
            new = [r for r in rows if str(r["task_id"]) not in db.tasks]
            keys = {
                (r["org"], r["inbox"], r["from_subject"], r["idempotency_key"])
                for r in db.tasks.values()
                if r["idempotency_key"]
            }
            for r in new:
                key = (r["org"], r["inbox"], r["from_subject"], r["idempotency_key"])
                assert not (r["idempotency_key"] and key in keys), "tasks_key violated"
                keys.add(key)
            self._apply(lambda: db.tasks.update({str(r["task_id"]): r for r in new}))
            return f"INSERT 0 {len(new)}"
        else:
            raise AssertionError(sql)
        return "OK"

    async def fetchval(self, sql: str, name: str) -> Any:
        assert sql == mode_steps._TRY_LOCK
        if self.db.holders.get(name, self) is not self:
            return False
        self.db.holders[name] = self
        return True

    async def fetch(self, sql: str, step: str) -> list[Any]:
        assert sql == mode_steps._CHUNKS
        return [
            {"step": n}
            for n, r in sorted(self.db.records.items())
            if n.startswith(step + "/") and r["passed_at"] is None
        ]

    async def fetchrow(self, sql: str, step: str) -> Any:
        assert sql == mode_steps._READ
        return self.db.records.get(step)

    async def copy_records_to_table(self, table: str, *, records: Any, columns: Any) -> None:
        assert table == "tasks_copy" and tuple(columns) == pg_tasks._COPIED
        self.copy += list(records)


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> _Postgres:
    db = _Postgres()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "migration_session", db.session)

    async def raise_seq(floor: int) -> None:
        db.seq_floor.append(floor)

    monkeypatch.setattr(pg_tasks, "raise_seq", raise_seq)
    monkeypatch.setattr(mode_steps, "POLL_S", 0.01)
    monkeypatch.setattr(settings, "retention_ended_tasks_days", 0)
    return db


def _source(monkeypatch: pytest.MonkeyPatch, ch: _ClickHouse) -> None:
    for name in ("inbox_sizes", "duplicate_keys", "page", "truncate_task_leases", "highest_stamp"):
        monkeypatch.setattr(tasks_copy, name, getattr(ch, name))


async def _boot(left_out: Unfinished | None = None) -> int:
    return await mode_steps.run_split(STEP, tasks_boot.mode_step(None, left_out or Unfinished()))


@pytest.mark.asyncio
async def test_every_live_task_is_copied_once_with_its_lease_and_a_second_boot_reads_nothing(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    held = _task(status="in_progress", owner="bot", fence=4, attempt=2, lease_until=NOW)
    rows = [held, _task(inbox="other"), _task(is_deleted=1), *[_task() for _ in range(3)]]
    ch = _ClickHouse(rows, events_high=2_000_000_000_000_000)
    _source(monkeypatch, ch)
    monkeypatch.setattr(tasks_boot, "PAGE", 2)
    assert await _boot() == 5
    assert set(db.tasks) == {r["task_id"] for r in rows if not r["is_deleted"]}
    copied = db.tasks[held["task_id"]]
    assert (copied["owner"], copied["fence"], copied["attempt"]) == ("bot", 4, 2)
    assert copied["lease_until"] == pg_tasks._second(NOW)
    # The finish: the KeeperMap emptied, the stamps moved past ClickHouse's, then the pass
    # with no chunk row left.
    assert ch.truncates == 1 and db.seq_floor == [2_000_000_000_000_000]
    assert db.records == {STEP: {"cursor": None, "passed_at": "now"}}
    reads = len(ch.reads)
    assert await _boot() == 0
    assert len(ch.reads) == reads and ch.truncates == 1


@pytest.mark.asyncio
async def test_a_process_stopped_mid_chunk_goes_on_from_its_cursor(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = [_task() for _ in range(5)]
    ch = _ClickHouse(rows)
    _source(monkeypatch, ch)
    monkeypatch.setattr(tasks_boot, "PAGE", 2)
    ch.stop_at = 2  # pages 1-2 and 3-4 committed
    with pytest.raises(ConnectionError):
        await _boot()
    chunk = db.records[f"{STEP}/0"]
    assert chunk["passed_at"] is None and len(db.tasks) == 4
    assert chunk["cursor"]["last"] == max(db.tasks, key=_ch_order)
    assert db.records[STEP]["passed_at"] is None and ch.truncates == 0
    ch.stop_at = None
    assert await _boot() == 1
    assert set(db.tasks) == {r["task_id"] for r in rows}
    assert ch.truncates == 1


@pytest.mark.asyncio
async def test_processes_booting_together_copy_a_large_inbox_in_16_chunks_once(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = [_task() for _ in range(200)]
    ch = _ClickHouse(rows)
    _source(monkeypatch, ch)
    monkeypatch.setattr(tasks_boot, "SPLIT_ROWS", 100)
    monkeypatch.setattr(tasks_boot, "PAGE", 5)
    copied = await asyncio.gather(_boot(), _boot(), _boot())
    assert sum(copied) == 200 and set(db.tasks) == {r["task_id"] for r in rows}
    assert ch.truncates == 1 and db.records == {STEP: {"cursor": None, "passed_at": "now"}}


@pytest.mark.asyncio
async def test_the_chunks_of_a_large_inbox_are_key_ranges(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tasks_boot, "SPLIT_ROWS", 2)
    split = tasks_boot.mode_step(None, Unfinished())
    _source(monkeypatch, _ClickHouse([_task(), _task(), _task(), _task(inbox="small")]))
    chunks = await split.plan()
    large = [c for c in chunks if c["inbox"] == "work"]
    assert [(c["lo"], c["hi"]) for c in large] == tasks_boot.BOUNDS
    assert tasks_boot.BOUNDS[0] == (None, "00000000-0000-0000-8400-000000000000")
    assert tasks_boot.BOUNDS[-1] == ("00000000-0000-0000-bc00-000000000000", None)
    assert [(c["lo"], c["hi"]) for c in chunks if c["inbox"] == "small"] == [(None, None)]


@pytest.mark.asyncio
async def test_a_duplicate_key_stays_on_the_first_task_and_the_others_copy_without_it(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _task(idempotency_key="k", created_at=NOW - timedelta(seconds=5))
    later = [_task(idempotency_key="k") for _ in range(2)]
    other_poster = _task(idempotency_key="k", from_subject="bob@example.com")
    _source(monkeypatch, _ClickHouse([*later, first, other_poster]))
    monkeypatch.setattr(tasks_boot, "PAGE", 1)  # the walk meets a later task first
    assert await _boot() == 4
    assert db.tasks[first["task_id"]]["idempotency_key"] == "k"
    assert all(db.tasks[r["task_id"]]["idempotency_key"] == "" for r in later)
    assert db.tasks[other_poster["task_id"]]["idempotency_key"] == "k"


@pytest.mark.asyncio
async def test_unstorable_text_is_replaced_or_its_inbox_left_out(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    nul_title = _task(title="a\x00b", idempotency_key="k1")
    nul_poster = _task(from_subject="x\x00y", idempotency_key="k2")
    surrogate = _task(brief='{"a": "\ud800"}')
    bad_namespace = _task(namespace="ns\x00")
    bad_org = _task(org="ac\x00me")
    _source(monkeypatch, _ClickHouse([nul_title, nul_poster, surrogate, bad_namespace, bad_org]))
    assert await _boot() == 3
    assert db.tasks[nul_title["task_id"]]["title"] == "a�b"
    assert db.tasks[nul_title["task_id"]]["idempotency_key"] == "k1"
    assert db.tasks[nul_poster["task_id"]]["from_subject"] == "x�y"
    assert db.tasks[nul_poster["task_id"]]["idempotency_key"] == ""
    assert db.tasks[surrogate["task_id"]]["brief"] == '{"a": "�"}'
    assert bad_namespace["task_id"] not in db.tasks and bad_org["task_id"] not in db.tasks


@pytest.mark.asyncio
async def test_ended_and_escalated_times_come_from_the_row(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    ended = _task(status="done", updated_at=NOW - timedelta(hours=1))
    escalated = _task(status="triage", outcome='{"escalated_at": "2030-01-01T00:00:00"}')
    waiting = _task(status="triage")
    _source(monkeypatch, _ClickHouse([ended, escalated, waiting]))
    await _boot()
    assert db.tasks[ended["task_id"]]["ended_at"] == pg_tasks._second(NOW - timedelta(hours=1))
    assert db.tasks[escalated["task_id"]]["escalated_at"] == pg_tasks._second(datetime(2030, 1, 1))
    assert db.tasks[escalated["task_id"]]["ended_at"] is None
    assert db.tasks[waiting["task_id"]]["escalated_at"] is None


@pytest.mark.asyncio
async def test_the_retention_leaves_out_tasks_ended_before_it(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "retention_ended_tasks_days", 30)
    now = datetime.now()
    old = _task(status="done", updated_at=now - timedelta(days=40))
    recent = _task(status="cancelled", updated_at=now - timedelta(days=2))
    open_old = _task(status="blocked", updated_at=now - timedelta(days=400))
    _source(monkeypatch, _ClickHouse([old, recent, open_old]))
    monkeypatch.setattr(tasks_boot, "PAGE", 1)
    assert await _boot() == 2
    assert set(db.tasks) == {recent["task_id"], open_old["task_id"]}
    assert db.tasks[recent["task_id"]]["ended_at"] is not None


@pytest.mark.asyncio
async def test_an_unfinished_erasures_scope_is_left_out(
    db: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    left_out = unfinished(
        [
            {"org": "acme", "scope_type": "namespace", "scope_value": "gone"},
            {"org": "acme", "scope_type": "user_id", "scope_value": "erased"},
        ]
    )
    erased_ns = _task(namespace="gone")
    reminder = _task(kind=REMINDER_KIND, from_subject=REMINDER_SUBJECT)
    other_org_reminder = _task(org="beta", kind=REMINDER_KIND, from_subject=REMINDER_SUBJECT)
    kept = _task()
    _source(monkeypatch, _ClickHouse([erased_ns, reminder, other_org_reminder, kept]))
    assert await _boot(left_out) == 2
    assert set(db.tasks) == {kept["task_id"], other_org_reminder["task_id"]}


def test_the_finish_truncates_a_lease_keepermap_that_may_not_exist() -> None:
    import inspect

    assert 'TRUNCATE TABLE IF EXISTS loom.task_leases"' in inspect.getsource(
        tasks_copy.truncate_task_leases
    )


# --- the chunks in ClickHouse's order ----------------------------------------------------


class _Recording:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self.sent.append((sql, dict(params or {})))
        return []


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="needs clickhouse-local")
@pytest.mark.asyncio
async def test_the_16_chunks_split_random_uuid4_ids_as_key_ranges(tmp_path: Path) -> None:
    total = 160_000
    clickhouse_local.run(
        [clickhouse_local.ddl("tasks")],
        "INSERT INTO loom.tasks (org, inbox, namespace, task_id, kind, status, title, "
        "from_agent, version) SELECT 'acme', 'work', 'team', generateUUIDv4(number), 'fix', "
        f"'todo', 't', 'bot', 1 FROM numbers({total})",
        path=tmp_path,
    )
    recording = _Recording()
    for lo, hi in tasks_boot.BOUNDS:
        await tasks_copy.page(recording, "acme", "work", lo=lo, hi=hi, after=None, limit=10_000)
    counts = []
    for sql, params in recording.sent:
        assert "toString" not in sql
        head, _, _ = sql.partition(" ORDER BY")
        counting = head.replace(f"SELECT {TASK_COLS} ", "SELECT count() AS n ")
        assert counting != head
        counts.append(int(clickhouse_local.run([], counting, params, path=tmp_path)[0]["n"]))
    assert all(n > 0 for n in counts), counts
    assert sum(counts) == total
    # Each chunk's bounds are on task_id itself, the key's third column.
    middle = recording.sent[1][0]
    assert "task_id >= {lo:UUID}" in middle and "task_id < {hi:UUID}" in middle


def test_the_copy_writes_every_task_column() -> None:
    assert set(pg_tasks._COPIED) == (set(TASK_FIELDS) - {"is_deleted"}) | {
        "escalated_at",
        "ended_at",
    }
