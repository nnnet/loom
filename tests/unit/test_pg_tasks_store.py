"""The tasks store's statements under the Postgres authority
(server/tasks/store/pg_tasks.py, schemas/pg_migrations/053_tasks.sql), on a fake
connection: each write is one guarded statement that stamps every row it changes, the
rows map to TaskRow as ClickHouse-only reads them, a heartbeat sets no indexed column,
text Postgres cannot store answers 422 before any statement, the reads walk bounded
ranges, a write transaction bounds its lock waits and refuses a stale stamp at COMMIT, the
sweeps move a batch a transaction, and the namespace erasure waits the insert bound only
after deleting a task in progress. CH-free and Postgres-free.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import pg
from server.core.errors import ValidationError
from server.erasure.store import steps_pg
from server.tasks.domain.cursors import LAG_SECONDS
from server.tasks.store import pg_tasks, repo
from tests.unit import test_task_claims_model, test_task_stamp_model

MIGRATION = Path(__file__).parents[2] / "schemas/pg_migrations/053_tasks.sql"
ORG = "acme"
NOW = datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)


def _record(**over: Any) -> dict[str, Any]:
    """A loom.tasks row as asyncpg returns it, with its stamp's lag."""
    row: dict[str, Any] = {
        "org": ORG,
        "inbox": "work",
        "namespace": "team",
        "task_id": uuid.uuid4(),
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
        "stamp_lag_us": 0,
    }
    row.update(over)
    return row


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class _Conn:
    """A connection that records each statement and answers it with `answer`."""

    def __init__(self, answer: Callable[[str, tuple[Any, ...]], list[Any]]) -> None:
        self.answer = answer
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        return "SET"

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self.sent.append((sql, args))
        return self.answer(sql, args)


class _Store:
    """pg.transaction over one fake connection: each transaction's statements, whether
    it committed, and a COMMIT that takes `commit_s` on the clock."""

    def __init__(self, clock: _Clock) -> None:
        self.clock = clock
        self.commit_s = 0.0
        self.answer: Callable[[str, tuple[Any, ...]], list[Any]] = lambda sql, args: []
        self.txns: list[tuple[_Conn, str]] = []

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[_Conn]:
        conn = _Conn(lambda sql, args: self.answer(sql, args))
        try:
            yield conn
        except BaseException:
            self.txns.append((conn, "rolled back"))
            raise
        self.clock.now += self.commit_s
        self.txns.append((conn, "committed"))

    def writes(self) -> list[str]:
        """The statements sent, lock_timeout's SET LOCAL left out."""
        return [sql for conn, _ in self.txns for sql, _ in conn.sent if "lock_timeout" not in sql]


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    c = _Clock()
    monkeypatch.setattr(pg_tasks, "_clock", c)
    return c


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch, clock: _Clock) -> _Store:
    s = _Store(clock)
    monkeypatch.setattr(pg, "transaction", s.transaction)
    return s


def _one_update(sql: str) -> None:
    assert sql.startswith(("UPDATE loom.tasks t SET", "INSERT INTO loom.tasks"))
    assert sql.count("UPDATE loom.tasks") + sql.count("INSERT INTO loom.tasks") == 1
    assert "version = loom.task_stamp()" in sql or "loom.task_stamp()," in sql
    assert "RETURNING" in sql and "stamp_lag_us" in sql


def test_the_table_holds_clickhouse_onlys_columns_and_statuses() -> None:
    sql = MIGRATION.read_text()
    table = sql.split("CREATE TABLE IF NOT EXISTS loom.tasks (", 1)[1].split("PRIMARY KEY", 1)[0]
    columns = re.findall(r"^    ([a-z_]+) ", table, re.M)
    assert columns == [*pg_tasks.COLUMNS, "escalated_at", "ended_at"]
    assert "is_deleted" not in columns
    statuses = re.search(r"CHECK \(status IN \(([^)]*)\)\)", table)
    assert statuses is not None
    assert re.findall(r"'([a-z_]+)'", statuses[1]) == list(pg_tasks.STATUSES)


def test_the_models_check_the_stores_constants() -> None:
    assert test_task_claims_model.DEADLOCK_RETRIES == pg_tasks.DEADLOCK_RETRIES
    assert test_task_stamp_model.LAG_SECONDS == LAG_SECONDS
    assert test_task_stamp_model.STAMP_AGE_S == pg_tasks.STAMP_AGE_S == LAG_SECONDS - 1


async def test_a_claim_is_one_update_guarded_on_todo_and_the_fence_read(
    store: _Store,
) -> None:
    claimed = _record(status="in_progress", fence=5, owner="bot", attempt=1)
    store.answer = lambda sql, args: [claimed]
    async with pg_tasks.writing() as w:
        got = await pg_tasks.claim(
            w, ORG, str(claimed["task_id"]), fence=4, owner="bot", lease_seconds=60, actor="a"
        )
    [sql] = store.writes()
    _one_update(sql)
    assert "t.status = 'todo' AND t.fence = $6" in sql
    assert "fence = t.fence + 1" in sql and "attempt = t.attempt + 1" in sql
    assert "not_before IS NULL OR t.not_before <= now()" in sql
    conn = store.txns[0][0]
    assert conn.sent[1][1] == (ORG, str(claimed["task_id"]), "bot", 60.0, "a", 4)
    assert got is not None and got["fence"] == 5 and store.txns[0][1] == "committed"


async def test_a_pull_is_one_update_over_rows_no_other_pull_holds(store: _Store) -> None:
    first = _record(priority=1, created_at=NOW + timedelta(seconds=1))
    second = _record(priority=1, created_at=NOW)
    store.answer = lambda sql, args: [first, second]
    async with pg_tasks.writing() as w:
        got = await pg_tasks.pull(
            w, ORG, "work", limit=5, owner="bot", lease_seconds=60, actor="a", kinds=["fix"]
        )
    [sql] = store.writes()
    _one_update(sql)
    assert "FOR UPDATE SKIP LOCKED" in sql
    assert "ORDER BY priority, created_at, task_id LIMIT $6" in sql
    assert "WHERE t.org = c.org AND t.task_id = c.task_id AND t.status = 'todo'" in sql
    # The claimed rows come back in the pull's order.
    assert [g["task_id"] for g in got] == [second["task_id"], first["task_id"]]


async def test_a_pull_for_a_kind_no_task_can_hold_sends_nothing(store: _Store) -> None:
    async with pg_tasks.writing() as w:
        got = await pg_tasks.pull(
            w, ORG, "work", limit=5, owner="bot", lease_seconds=60, actor="a", kinds=["a\x00"]
        )
    assert got == [] and store.writes() == []


async def test_the_owners_writes_are_guarded_on_the_fence_and_the_owner(store: _Store) -> None:
    store.answer = lambda sql, args: [_record(status="in_progress")]
    async with pg_tasks.writing() as w:
        await pg_tasks.heartbeat(
            w, ORG, str(uuid.uuid4()), fence=2, agent="bot", lease_seconds=30, actor="a"
        )
        await pg_tasks.owner_write(
            w,
            ORG,
            str(uuid.uuid4()),
            fence=2,
            agent="bot",
            actor="a",
            changes={"status": "done", "outcome": "{}"},
        )
    for sql in store.writes():
        _one_update(sql)
        assert (
            "t.status = 'in_progress' AND t.fence = $3 "
            "AND ($4::text = '-' OR t.owner IN ('', $4::text))"
        ) in sql


async def test_a_transition_is_guarded_on_the_version_read(store: _Store) -> None:
    task = _record(version=77)
    store.answer = lambda sql, args: []
    async with pg_tasks.writing() as w:
        got = await pg_tasks.transition(w, task, {"status": "cancelled"}, actor="a")
    [sql] = store.writes()
    _one_update(sql)
    assert "WHERE t.org = $1 AND t.task_id = $2 AND t.version = $3" in sql
    assert got is None


async def test_a_terminal_write_sets_ended_at_and_a_reopen_clears_it(store: _Store) -> None:
    store.answer = lambda sql, args: [_record()]
    async with pg_tasks.writing() as w:
        await pg_tasks.transition(w, _record(), {"status": "done"}, actor="a")
        await pg_tasks.transition(w, _record(), {"status": "todo"}, actor="a")
        await pg_tasks.transition(w, _record(), {"reason": "a note"}, actor="a")
        await pg_tasks.create(w, _record(status="done"))
    done, reopened, note, created = store.writes()
    ended = (
        "ended_at = CASE WHEN $4::text IN ('cancelled', 'done', 'failed', 'wont_do') "
        "THEN date_trunc('second', clock_timestamp()) END"
    )
    # The status is the fourth parameter; a terminal one sets the end and any other
    # clears it, so a reopened task leaves tasks_ended.
    assert ended in done and ended in reopened
    assert "ended_at" not in note
    assert "CASE WHEN $8::text IN ('cancelled', 'done', 'failed', 'wont_do')" in created


async def test_a_change_to_a_column_no_transition_sets_is_refused(store: _Store) -> None:
    async with pg_tasks.writing() as w:
        with pytest.raises(ValueError, match="version"):
            await pg_tasks.transition(w, _record(), {"version": 3}, actor="a")


def _index_columns() -> set[str]:
    """Every identifier in loom.tasks' index keys and partial-index predicates."""
    sql = MIGRATION.read_text()
    found: set[str] = set()
    for m in re.finditer(r"CREATE (?:UNIQUE )?INDEX[^;]* ON loom\.tasks ([^;]*);", sql):
        found |= set(re.findall(r"[a-z_]+", m.group(1)))
    return found


def test_no_column_a_heartbeat_sets_is_indexed() -> None:
    sets = pg_tasks._HEARTBEAT.split(" SET ", 1)[1].split(" WHERE ", 1)[0]
    columns = set(re.findall(r"(?:^|, )([a-z_]+) =", sets))
    assert columns == {"lease_until", "last_actor", "version", "updated_at"}
    indexed = _index_columns()
    assert {"org", "status", "created_at", "ended_at", "escalated_at"} <= indexed
    assert not columns & indexed


def test_the_counter_shard_is_the_task_ids_low_four_bits() -> None:
    sql = MIGRATION.read_text()
    assert "shard smallint NOT NULL CHECK (shard BETWEEN 0 AND 15)" in sql
    shards = re.findall(r"hashtext\((?:\w+\.)?task_id::text\) & 15", sql)
    assert len(shards) == 4  # insert, delete, and the update's two arms
    assert "% 16" not in sql


async def test_unstorable_text_is_refused_naming_its_column(store: _Store) -> None:
    texts = [c for c, v in _record().items() if isinstance(v, str)]
    assert len(texts) >= 15
    for column in texts:
        for bad in ("a\x00b", "a\ud800b"):
            async with pg_tasks.writing() as w:
                with pytest.raises(ValidationError) as e:
                    await pg_tasks.create(w, _record(**{column: bad}))
            assert column in str(e.value) and bad not in str(e.value)
    async with pg_tasks.writing() as w:
        with pytest.raises(ValidationError, match="owner"):
            await pg_tasks.claim(w, ORG, "x", fence=0, owner="\x00", lease_seconds=1, actor="a")
        with pytest.raises(ValidationError, match="outcome"):
            await pg_tasks.transition(w, _record(), {"outcome": "\x00"}, actor="a")
    assert store.writes() == []


def test_a_row_maps_to_taskrow_as_clickhouse_only_reads_it() -> None:
    parent = uuid.uuid4()
    record = _record(
        lease_until=datetime(2030, 1, 2, 4, 0, 0, tzinfo=UTC),
        parent_task_id=parent,
        deadline=datetime(2031, 1, 1),
    )
    row = pg_tasks._task(record)
    assert set(row) == set(repo.TASK_FIELDS)
    assert row["created_at"] == datetime(2030, 1, 2, 3, 4, 5)
    assert row["lease_until"] == datetime(2030, 1, 2, 4, 0, 0)
    assert all(row[c] is None or row[c].tzinfo is None for c in pg_tasks._TIMES)
    assert row["task_id"] == record["task_id"] and row["parent_task_id"] == parent
    assert row["is_deleted"] == 0 and row["deadline"] == datetime(2031, 1, 1)
    # A time is written at the second ClickHouse's DateTime holds, a naive one as UTC.
    naive = datetime(2030, 1, 2, 3, 4, 5, 999_999)
    assert pg_tasks._bind("not_before", naive) == datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert pg_tasks._bind("parent_task_id", "") is None


async def test_every_write_transaction_bounds_its_lock_waits(store: _Store) -> None:
    async with pg_tasks.writing():
        pass
    conn, outcome = store.txns[0]
    assert conn.sent[0][0].startswith("SET LOCAL lock_timeout = ")
    assert outcome == "committed"


async def test_a_stamp_older_than_two_seconds_at_commit_rolls_back(
    store: _Store, clock: _Clock
) -> None:
    store.answer = lambda sql, args: [_record(stamp_lag_us=500_000)]
    with pytest.raises(pg.PostgresUnavailableError):
        async with pg_tasks.writing() as w:
            await pg_tasks.transition(w, _record(), {"status": "done"}, actor="a")
            clock.now += 1.6  # 0.5 s behind when it returned, 2.1 s at the commit
    assert store.txns[-1][1] == "rolled back"
    async with pg_tasks.writing() as w:
        await pg_tasks.transition(w, _record(), {"status": "done"}, actor="a")
        clock.now += 1.4
    assert store.txns[-1][1] == "committed"


async def test_a_commit_visible_past_the_lag_is_logged_and_counted(
    store: _Store, clock: _Clock, monkeypatch: pytest.MonkeyPatch, caplog: Any
) -> None:
    counted: list[None] = []
    monkeypatch.setattr(
        pg_tasks.metrics, "record_task_event_late_commit", lambda: counted.append(None)
    )
    store.answer = lambda sql, args: [_record(stamp_lag_us=200_000)]
    store.commit_s = 3.8  # a standby's acknowledgement: 4 s after the stamp
    with caplog.at_level("WARNING", logger=pg_tasks.__name__):
        async with pg_tasks.writing() as w:
            await pg_tasks.transition(w, _record(), {"status": "done"}, actor="a")
    assert store.txns[-1][1] == "committed"
    assert len(counted) == 1
    assert "a cursor may have passed it" in caplog.text and "seq=" in caplog.text
    # A commit within the lag counts nothing.
    store.commit_s = 1.0
    async with pg_tasks.writing() as w:
        await pg_tasks.transition(w, _record(), {"status": "done"}, actor="a")
    assert len(counted) == 1


class _Deadlock(Exception):
    sqlstate = "40P01"


async def test_a_deadlocked_transaction_runs_again(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[None] = []

    async def attempt(fail: int, cause: Exception) -> str:
        calls.append(None)
        if len(calls) <= fail:
            raise pg.PostgresUnavailableError("deadlock") from cause
        return "done"

    assert await pg_tasks.retry_deadlocks(lambda: attempt(3, _Deadlock())) == "done"
    assert len(calls) == 4
    calls.clear()
    with pytest.raises(pg.PostgresUnavailableError):
        await pg_tasks.retry_deadlocks(lambda: attempt(9, _Deadlock()))
    assert len(calls) == pg_tasks.DEADLOCK_RETRIES + 1
    calls.clear()
    with pytest.raises(pg.PostgresUnavailableError):
        await pg_tasks.retry_deadlocks(lambda: attempt(9, TimeoutError()))
    assert len(calls) == 1


async def test_a_reassign_cancels_and_creates_in_one_transaction(store: _Store) -> None:
    store.answer = lambda sql, args: [_record()]
    got = await pg_tasks.reassign(
        _record(), cancel={"status": "cancelled"}, child=_record(), actor="a"
    )
    assert got is not None and len(store.txns) == 1
    cancel, create = store.writes()
    assert "t.version = $3" in cancel and create.startswith("INSERT INTO loom.tasks")


async def _list_sql(store: _Store, monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> str:
    sent: list[str] = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        sent.append(sql)
        return []

    monkeypatch.setattr(pg, "fetch", fetch)
    await pg_tasks.list_tasks(ORG, **kwargs)
    [sql] = sent
    return sql


async def test_each_list_walks_bounded_ranges(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    sql = await _list_sql(store, monkeypatch, inbox="work", limit=51)
    assert "FROM unnest($4::text[]) AS s(status) CROSS JOIN LATERAL" in sql
    assert "ORDER BY priority, created_at, task_id LIMIT $2" in sql
    sql = await _list_sql(store, monkeypatch, inbox="work", newest_first=True)
    assert "FROM loom.task_counts" in sql and "HAVING sum(n) > 0" in sql
    assert "blocked_on = g.blocked_on" in sql and "ORDER BY created_at DESC, task_id" in sql
    sql = await _list_sql(store, monkeypatch, inbox="work", posted_by="carol", limit=501)
    assert sql.count("SELECT") == 3 and " UNION " in sql
    assert "from_subject = $4" in sql and "from_agent = $4" in sql
    sql = await _list_sql(store, monkeypatch, inbox="work", from_subject="carol@example.com")
    assert " UNION " not in sql and "from_agent" not in sql.split("FROM loom.tasks", 1)[1]
    sql = await _list_sql(store, monkeypatch, from_subject="Carol@example.com")
    assert "lower(from_subject) = lower($3::text) AND from_subject = $3" in sql
    with pytest.raises(ValueError):
        await pg_tasks.list_tasks(ORG)


async def test_a_list_or_count_with_unstorable_text_reads_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fetch(sql: str, *args: Any) -> list[Any]:
        raise AssertionError(sql)

    monkeypatch.setattr(pg, "fetch", fetch)
    assert await pg_tasks.list_tasks(ORG, inbox="a\x00") == []
    assert await pg_tasks.inbox_counts(ORG, inbox="a\x00") == []
    assert await pg_tasks.fetch_task(ORG, "not a uuid") is None


async def test_a_write_guard_with_unstorable_text_sends_nothing(store: _Store) -> None:
    """No stored task is in an org or an inbox, or owned by an agent, whose text Postgres
    cannot store: the guard fails before any statement."""
    task_id = str(uuid.uuid4())
    async with pg_tasks.writing() as w:
        for agent in ("bot\x00x", "bot\ud800"):
            beat = await pg_tasks.heartbeat(
                w, ORG, task_id, fence=1, agent=agent, lease_seconds=30, actor="a"
            )
            owned = await pg_tasks.owner_write(
                w, ORG, task_id, fence=1, agent=agent, actor="a", changes={"reason": "r"}
            )
            assert beat is None and owned is None
        for org, inbox in ((ORG, "work\x00"), ("acme\x00", "work")):
            pulled = await pg_tasks.pull(
                w, org, inbox, limit=5, owner="bot", lease_seconds=60, actor="a"
            )
            assert pulled == []
        claimed = await pg_tasks.claim(
            w, "acme\x00", task_id, fence=0, owner="bot", lease_seconds=60, actor="a"
        )
        assert claimed is None
    assert store.writes() == []


async def _sent(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, tuple[Any, ...]]]:
    """Each read pg.fetch is sent, answered with no row."""
    sent: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return []

    monkeypatch.setattr(pg, "fetch", fetch)
    return sent


async def test_a_list_drops_only_the_kinds_no_task_can_hold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent = await _sent(monkeypatch)
    await pg_tasks.list_tasks(ORG, inbox="work", kinds=["fix", "x\x00"])
    [(sql, args)] = sent
    assert "kind = ANY($2::text[])" in sql and args[1] == ["fix"]
    sent.clear()
    assert await pg_tasks.list_tasks(ORG, inbox="work", kinds=["x\x00"]) == []
    assert sent == []


async def test_a_namespaces_count_finds_the_oldest_task_of_the_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent = await _sent(monkeypatch)
    await pg_tasks.inbox_counts(ORG, namespace="team")
    await pg_tasks.inbox_counts(ORG, inbox="work")
    (team, team_args), (inbox, _) = sent
    assert "t.namespace = $2" in team.split("CROSS JOIN LATERAL", 1)[1]
    assert team_args == (ORG, "team")
    assert "namespace" not in inbox


async def test_a_count_sums_the_counter_rows_above_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[str] = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        sent.append(sql)
        return [
            {"inbox": "work", "status": "todo", "blocked_on": "", "n": 3, "oldest": NOW},
        ]

    monkeypatch.setattr(pg, "fetch", fetch)
    [count] = await pg_tasks.inbox_counts(ORG, inbox="work")
    assert count == {
        "inbox": "work",
        "status": "todo",
        "blocked_on": "",
        "n": 3,
        "oldest": datetime(2030, 1, 2, 3, 4, 5),
    }
    [sql] = sent
    assert "FROM loom.task_counts" in sql and "HAVING sum(n) > 0" in sql
    assert "CROSS JOIN LATERAL" in sql and "ORDER BY t.created_at LIMIT 1" in sql


async def test_the_sweeps_move_a_batch_a_transaction_until_one_comes_back_short(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    def answer(sql: str, args: tuple[Any, ...]) -> list[Any]:
        if sql == pg_tasks._RESUME:
            left = sizes.pop(0)
            return [_record() for _ in range(left)]
        return [_record() for _ in args[1]]  # one row per task id

    store.answer = answer
    batches: list[tuple[int, int]] = []

    async def note(w: pg_tasks.Write, rows: list[Any]) -> None:
        batches.append((id(w), len(rows)))

    due = [pg_tasks.Expiry(ORG, str(uuid.uuid4()), 1, False, "expired") for _ in range(2345)]
    moved = await pg_tasks.expire(due, actor="s", until=float("inf"), on_batch=note)
    assert moved == 2345 and [n for _, n in batches] == [1000, 1000, 345]
    assert len({w for w, _ in batches}) == 3
    assert [s == pg_tasks._EXPIRE for s in store.writes()] == [True] * 3

    store.txns.clear()
    batches.clear()
    sizes = [1000, 1000, 7]
    assert await pg_tasks.resume([], actor="s", until=float("inf"), on_batch=note) == 2007
    assert [n for _, n in batches] == [1000, 1000, 7] and len(store.writes()) == 3

    store.txns.clear()
    batches.clear()
    due_triage = [pg_tasks.Escalation(ORG, str(uuid.uuid4()), 1, "{}") for _ in range(1001)]
    moved = await pg_tasks.escalate(
        due_triage, escalated_at=NOW, actor="s", until=float("inf"), on_batch=note
    )
    assert moved == 1001 and [n for _, n in batches] == [1000, 1]
    for sql in store.writes():
        _one_update(sql)


async def test_a_sweep_stops_at_its_deadline(store: _Store, clock: _Clock) -> None:
    store.answer = lambda sql, args: [_record() for _ in range(pg_tasks.BATCH)]
    assert await pg_tasks.resume([], actor="s", until=clock.now) == pg_tasks.BATCH


def test_the_sweep_statements_keep_their_guards() -> None:
    assert "t.status = 'in_progress' AND t.fence = u.fence" in pg_tasks._EXPIRE
    assert "t.lease_until < now()" in pg_tasks._EXPIRE
    assert "FOR UPDATE SKIP LOCKED" in pg_tasks._RESUME
    assert "t.version = u.version" in pg_tasks._ESCALATE
    assert "t.escalated_at IS NULL" in pg_tasks._ESCALATE


def test_the_retention_deletes_through_tasks_ended_oldest_first() -> None:
    sql = pg_tasks._DELETE_ENDED
    assert "ended_at IS NOT NULL" in sql and "ORDER BY ended_at LIMIT $1" in sql
    assert "CREATE INDEX IF NOT EXISTS tasks_ended ON loom.tasks (ended_at) " in (
        MIGRATION.read_text()
    )


async def test_the_retention_sends_its_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[Any, ...]] = []

    async def fetchrow(sql: str, *args: Any) -> Any:
        sent.append(args)
        return (1000, NOW)

    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    assert await pg_tasks.delete_ended(1000, None, days=30) == (1000, NOW)
    assert sent == [(1000, None, 30)]


class _ErasureConn:
    """A dedicated session over a namespace's tasks, `leased` marking those in progress;
    `created` is created in the namespace after the first page is deleted."""

    def __init__(
        self, ids: list[uuid.UUID], leased: set[uuid.UUID], created: tuple[uuid.UUID, ...] = ()
    ) -> None:
        self.ids, self.leased, self.created = sorted(ids), leased, list(created)
        self.deleted: list[uuid.UUID] = []

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        yield

    async def execute(self, sql: str, *args: Any) -> str:
        return "OK"

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        if sql == steps_pg._DELETE_TASKS:
            self.deleted += args[1]
            self.ids = sorted(set(self.ids) - set(args[1]) | set(self.created))
            self.created = []
            return [{"leased": i in self.leased} for i in args[1]]
        assert sql == steps_pg._TASK_PAGE
        return [{"task_id": i} for i in self.ids[: args[2]]]


@pytest.mark.parametrize("in_progress", [False, True])
async def test_the_namespace_erasure_waits_the_insert_bound_after_a_task_in_progress(
    monkeypatch: pytest.MonkeyPatch, in_progress: bool
) -> None:
    ids = [uuid.uuid4() for _ in range(17)]
    # Created during the erasure below the first page's last id: a page read from where
    # the last one ended would leave it.
    late = uuid.UUID(int=0)
    conn = _ErasureConn(ids, {ids[5]} if in_progress else set(), [late])
    order: list[str] = []

    @asynccontextmanager
    async def dedicated(**_: Any) -> AsyncIterator[_ErasureConn]:
        yield conn

    @asynccontextmanager
    async def transaction() -> AsyncIterator[_ErasureConn]:
        order.append("counts and mark")
        yield conn

    async def sleep(seconds: float) -> None:
        order.append(f"wait {seconds}")

    monkeypatch.setattr(steps_pg.settings, "pg_erasure_page_rows", 5)
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 2.5)
    monkeypatch.setattr(steps_pg, "asyncio", SimpleNamespace(sleep=sleep))
    monkeypatch.setattr(steps_pg, "_mark_step", lambda conn, org: _nothing())
    assert await steps_pg.delete_pg_tasks_by_namespace(ORG, "team") == 18
    assert sorted(conn.deleted) == sorted([*ids, late]) and conn.ids == []
    expected = ["wait 2.5", "counts and mark"] if in_progress else ["counts and mark"]
    assert order == expected


async def _nothing() -> None:
    return None


async def test_the_user_erasure_deletes_the_reminders_naming_the_user(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    named = [uuid.uuid4() for _ in range(3)]
    reminders = sorted(
        [{"task_id": i, "brief": '{"accounts": ["bob", "alice"]}'} for i in named]
        + [{"task_id": uuid.uuid4(), "brief": '{"accounts": ["bob"]}'}]
        + [{"task_id": uuid.uuid4(), "brief": "not json"}],
        key=lambda r: r["task_id"],
    )
    deleted: list[uuid.UUID] = []
    marked: list[str] = []

    class _Conn(_ErasureConn):
        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            if sql == steps_pg._DELETE_TASKS:
                deleted.extend(args[1])
                return [{"leased": False} for _ in args[1]]
            assert sql == steps_pg._REMINDER_PAGE
            assert args[1:3] == ("process:namespace_reminder", "namespace_reminder")
            after = args[3]
            return [r for r in reminders if after is None or r["task_id"] > after][: args[4]]

    @asynccontextmanager
    async def dedicated(**_: Any) -> AsyncIterator[_Conn]:
        yield _Conn([], set())

    async def mark(conn: Any, org: str) -> None:
        marked.append(org)

    monkeypatch.setattr(steps_pg.settings, "pg_erasure_page_rows", 2)
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_mark_step", mark)
    assert await steps_pg.delete_pg_tasks_by_user(ORG, ["alice", "a\x00"]) == 3
    assert sorted(deleted) == sorted(named) and marked == [ORG]
