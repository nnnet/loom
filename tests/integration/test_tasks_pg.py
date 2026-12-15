"""The tasks store's statements against Postgres, on a database of the test's own
(LOOM_PG_DSN; server/tasks/store/pg_tasks.py, migration 053_tasks.sql): a stamp's
catch-up holds its lock only while it runs, concurrent pulls take each task once with
distinct stamps, a claim, a heartbeat and the expiry sweep race on the fence and the
lease, a heartbeat is a HOT update, text no task can hold matches nothing, a key holds
one task, the counter rows follow every write, lists, counts and the triage read stay
within their index ranges over a long history, the erasure step leaves no residue,
opposite reassigns all complete, the retention and expiry sweeps move what is due, and
an org's deletion takes its tasks before their counts."""

from __future__ import annotations

import asyncio
import json
import random
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from server.core import pg
from server.erasure.store import org_scope, steps_pg
from server.settings import settings
from server.tasks.domain.reminders import REMINDER_KIND, REMINDER_SUBJECT
from server.tasks.domain.states import TERMINAL
from server.tasks.store import pg_tasks
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

ORG = "acme"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


def _row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": ORG,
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
        "created_at": datetime.now(UTC),
    }
    row.update(over)
    return row


async def _create(**over: Any) -> Any:
    async with pg_tasks.writing() as w:
        return await pg_tasks.create(w, _row(**over))


async def _claim(task: Any, owner: str = "bot") -> Any:
    async with pg_tasks.writing() as w:
        return await pg_tasks.claim(
            w,
            ORG,
            str(task["task_id"]),
            fence=int(task["fence"]),
            owner=owner,
            lease_seconds=60,
            actor="process:bot",
        )


async def _bulk(n: int, **cols: str) -> None:
    """`n` tasks in one statement, each column given as an SQL expression of `g`."""
    values = {
        "org": f"'{ORG}'",
        "inbox": "'work'",
        "namespace": "'team'",
        "task_id": "gen_random_uuid()",
        "kind": "'fix'",
        "status": "'todo'",
        "title": "'t'",
        "from_agent": "'bot'",
        "from_subject": "'alice@example.com'",
        "created_at": "now() - make_interval(secs => g)",
        "updated_at": "now()",
        "version": "loom.task_stamp()",
        **cols,
    }
    await pg.execute(
        f"INSERT INTO loom.tasks ({', '.join(values)}) "
        f"SELECT {', '.join(values.values())} FROM generate_series(1, {n}) g"
    )


async def _counts_match() -> None:
    counted = await pg.fetch(
        "SELECT inbox, namespace, status, blocked_on, sum(n) AS n FROM loom.task_counts "
        "WHERE org = $1 GROUP BY 1, 2, 3, 4 HAVING sum(n) <> 0 ORDER BY 1, 2, 3, 4",
        ORG,
    )
    actual = await pg.fetch(
        "SELECT inbox, namespace, status, blocked_on, count(*) AS n FROM loom.tasks "
        "WHERE org = $1 GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4",
        ORG,
    )
    assert [tuple(r) for r in counted] == [tuple(r) for r in actual]


_CLOCK_US = "(extract(epoch FROM clock_timestamp()) * 1000000)::bigint"
# The stamp's catch-up lock in this test's database: the server shares the Postgres in CI
# and takes advisory locks of its own. A bigint key is held as (classid, objid).
_ADVISORY = (
    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 1 "
    "AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) "
    "AND ((classid::bigint << 32) | objid::bigint) = hashtextextended('loom.task_stamp', 0)"
)


async def test_a_catch_up_in_an_open_transaction_holds_back_no_other_stamp(dsn: str) -> None:
    """A draw's catch-up releases its lock as it returns: while the transaction that
    caught up stays open, another session's draw catches up in its turn, so its write
    is not rolled back for a stale stamp."""
    await pg.execute(f"SELECT setval('loom.task_seq', {_CLOCK_US} - 1000000)")
    async with pg.dedicated() as held, held.transaction():
        assert await held.fetchval(f"SELECT {_CLOCK_US} - loom.task_stamp()") < 100_000
        await asyncio.sleep(0.5)
        assert await pg.fetchval(f"SELECT {_CLOCK_US} - loom.task_stamp()") < 100_000
        assert await pg.fetchval(_ADVISORY) == 0


async def test_a_catch_up_that_fails_releases_its_lock(dsn: str) -> None:
    # The sequence cannot reach the clock, so the setval under the lock fails.
    await pg.execute(f"SELECT setval('loom.task_seq', {_CLOCK_US} - 1000000)")
    top = await pg.fetchval(f"SELECT {_CLOCK_US} - 500000")
    await pg.execute(f"ALTER SEQUENCE loom.task_seq MAXVALUE {int(top)}")
    async with pg.dedicated() as conn:
        with pytest.raises(asyncpg.PostgresError, match="out of bounds"):
            await conn.fetchval("SELECT loom.task_stamp()")
        assert await conn.fetchval(_ADVISORY) == 0


async def test_concurrent_pulls_take_each_task_once_with_distinct_stamps(dsn: str) -> None:
    for _ in range(20):
        await _create()

    async def pull() -> list[Any]:
        async with pg_tasks.writing() as w:
            return await pg_tasks.pull(
                w, ORG, "work", limit=5, owner="bot", lease_seconds=60, actor="process:bot"
            )

    pulls = await asyncio.gather(*(pull() for _ in range(8)))
    taken = [str(t["task_id"]) for got in pulls for t in got]
    assert len(taken) == len(set(taken)) == 20
    versions = [int(t["version"]) for got in pulls for t in got]
    assert len(set(versions)) == 20
    assert all(len({int(t["version"]) for t in got}) == len(got) for got in pulls)
    assert all(t["status"] == "in_progress" and int(t["fence"]) == 1 for got in pulls for t in got)
    await _counts_match()


async def test_a_claim_a_heartbeat_and_the_expiry_race_on_the_fence(dsn: str) -> None:
    task = await _create()
    first, second = await asyncio.gather(_claim(task, "a"), _claim(task, "b"))
    assert (first is None) != (second is None)
    held = first or second

    async def beat(held: Any) -> Any:
        async with pg_tasks.writing() as w:
            return await pg_tasks.heartbeat(
                w,
                ORG,
                str(task["task_id"]),
                fence=int(held["fence"]),
                agent=held["owner"],
                lease_seconds=60,
                actor="process:bot",
            )

    for _ in range(10):
        await pg.execute(
            "UPDATE loom.tasks SET lease_until = now() - interval '1 second' WHERE task_id = $1",
            str(task["task_id"]),
        )
        expiry = pg_tasks.Expiry(ORG, str(task["task_id"]), int(held["fence"]), False, "expired")
        beaten, expired = await asyncio.gather(
            beat(held), pg_tasks.expire([expiry], actor="process:sweep", until=float("inf"))
        )
        assert (beaten is None) == (expired == 1)
        if expired:
            held = await _claim(await pg_tasks.fetch_task(ORG, str(task["task_id"])))
            assert held is not None
    # A stale fence renews nothing.
    async with pg_tasks.writing() as w:
        assert (
            await pg_tasks.heartbeat(
                w,
                ORG,
                str(task["task_id"]),
                fence=int(held["fence"]) - 1,
                agent="-",
                lease_seconds=60,
                actor="process:bot",
            )
            is None
        )
    await _counts_match()


async def test_a_heartbeat_is_a_hot_update_and_writes_no_counter_row(dsn: str) -> None:
    held = await _claim(await _create())
    # The backend's counts not yet flushed include its earlier transactions: the
    # heartbeat's are the difference across it.
    stats = (
        "SELECT pg_stat_get_xact_tuples_updated('loom.tasks'::regclass), "
        "pg_stat_get_xact_tuples_hot_updated('loom.tasks'::regclass), "
        "pg_stat_get_xact_tuples_updated('loom.task_counts'::regclass) "
        "+ pg_stat_get_xact_tuples_inserted('loom.task_counts'::regclass)"
    )
    for _ in range(20):
        async with pg_tasks.writing() as w:
            before = await w.conn.fetchrow(stats)
            beaten = await pg_tasks.heartbeat(
                w,
                ORG,
                str(held["task_id"]),
                fence=int(held["fence"]),
                agent="bot",
                lease_seconds=60,
                actor="process:bot",
            )
            after = await w.conn.fetchrow(stats)
        assert beaten is not None
        # One row updated, in place (HOT), and no counter row written.
        assert [a - b for a, b in zip(after, before, strict=True)] == [1, 1, 0]


async def test_text_no_task_can_hold_matches_nothing(dsn: str) -> None:
    """A guard or a filter holding text Postgres cannot store matches no task and sends
    no statement; a namespace's count finds the oldest task of that namespace."""
    team = await _create()
    await _create(namespace="other", created_at=datetime.now(UTC) - timedelta(days=10))
    [count] = await pg_tasks.inbox_counts(ORG, namespace="team")
    assert (count["n"], count["oldest"]) == (1, team["created_at"])
    assert len(await pg_tasks.list_tasks(ORG, inbox="work", kinds=["fix", "x\x00"])) == 2
    held = await _claim(team)
    async with pg_tasks.writing() as w:
        beaten = await pg_tasks.heartbeat(
            w,
            ORG,
            str(held["task_id"]),
            fence=int(held["fence"]),
            agent="bot\x00x",
            lease_seconds=60,
            actor="process:bot",
        )
        pulled = await pg_tasks.pull(
            w, ORG, "work\x00", limit=5, owner="bot", lease_seconds=60, actor="process:bot"
        )
    assert beaten is None and pulled == []


async def test_two_creates_under_one_key_store_one_task(dsn: str) -> None:
    for round_ in range(10):
        key = f"k-{round_}"
        got = await asyncio.gather(_create(idempotency_key=key), _create(idempotency_key=key))
        assert sum(t is not None for t in got) == 1
        stored = await pg_tasks.fetch_task_by_key(ORG, "work", "alice@example.com", key)
        assert stored is not None and stored == next(t for t in got if t is not None)
    # Another poster's same key is its own task.
    assert await _create(idempotency_key="k-0", from_subject="bob@example.com") is not None
    count = await pg.fetchval("SELECT count(*) FROM loom.tasks WHERE org = $1", ORG)
    assert count == 11


async def test_a_created_row_reads_back_as_written(dsn: str) -> None:
    row = _row(
        priority=1,
        disclosure="public_ok",
        status="triage",
        not_before=datetime(2031, 5, 6, 7, 8, 9, 123456, tzinfo=UTC),
        deadline=datetime(2032, 1, 2, 3, 4, 5),
        title="fix it",
        brief=json.dumps({"q": "a \x00 b"}),
        origin="slack",
        parent_task_id=str(uuid.uuid4()),
        idempotency_key="key",
    )
    async with pg_tasks.writing() as w:
        created = await pg_tasks.create(w, row)
    read = await pg_tasks.fetch_task(ORG, row["task_id"])
    assert read == created
    assert read is not None
    for column, value in row.items():
        if column in ("not_before", "created_at"):
            assert read[column] == value.astimezone(UTC).replace(tzinfo=None, microsecond=0)
        elif column == "deadline":
            assert read[column] == value
        elif column in ("task_id", "parent_task_id"):
            assert read[column] == uuid.UUID(value)
        else:
            assert read[column] == value, column
    assert read["is_deleted"] == 0


async def test_the_counter_rows_follow_a_random_mix_of_writes(dsn: str) -> None:
    rng = random.Random(7)
    tasks = []
    for _ in range(60):
        tasks.append(
            await _create(
                inbox=rng.choice(["i1", "i2", "i3"]), status=rng.choice(["todo", "triage"])
            )
        )
    for _ in range(80):
        task = await pg_tasks.fetch_task(ORG, str(rng.choice(tasks)["task_id"]))
        if task is None:
            continue
        move = rng.choice(["status", "block", "delete", "reassign"])
        if move == "delete":
            await pg.execute("DELETE FROM loom.tasks WHERE task_id = $1", str(task["task_id"]))
        elif move == "reassign" and task["status"] not in TERMINAL:
            child = _row(inbox="i4", namespace="other", parent_task_id=str(task["task_id"]))
            moved = await pg_tasks.reassign(
                task, cancel={"status": "cancelled"}, child=child, actor="process:bot"
            )
            assert moved is not None
            tasks.append(moved[1])
        else:
            changes = (
                {"status": "blocked", "blocked_on": "human"}
                if move == "block"
                else {"status": rng.choice(["todo", "done", "failed", "deferred"])}
            )
            async with pg_tasks.writing() as w:
                assert await pg_tasks.transition(w, task, changes, actor="process:bot")
    await _counts_match()
    counts = await pg_tasks.inbox_counts(ORG, inbox="i1")
    expected = await pg.fetch(
        "SELECT status, blocked_on, count(*) AS n, min(created_at) AS oldest FROM loom.tasks "
        "WHERE org = $1 AND inbox = 'i1' GROUP BY 1, 2 ORDER BY 1, 2",
        ORG,
    )
    assert [(c["status"], c["blocked_on"], c["n"]) for c in counts] == [
        (r["status"], r["blocked_on"], r["n"]) for r in expected
    ]
    assert [c["oldest"] for c in counts] == [
        r["oldest"].astimezone(UTC).replace(tzinfo=None) for r in expected
    ]
    namespace = await pg_tasks.inbox_counts(ORG, namespace="other")
    assert {c["inbox"] for c in namespace} <= {"i4"}


def _rows_read(plan: dict[str, Any], relation: str = "tasks") -> int:
    """The rows each scan of `relation` produced or filtered out, over its loops."""
    read = 0
    if plan.get("Relation Name") == relation:
        rows = plan["Actual Rows"] + plan.get("Rows Removed by Filter", 0)
        read += rows * plan["Actual Loops"]
    for child in plan.get("Plans", []):
        read += _rows_read(child, relation)
    return read


def _indexes(plan: dict[str, Any]) -> set[str]:
    found = {plan["Index Name"]} if "Index Name" in plan else set()
    for child in plan.get("Plans", []):
        found |= _indexes(child)
    return found


class _Captured:
    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []


async def _plans(monkeypatch: pytest.MonkeyPatch, call: Any) -> list[dict[str, Any]]:
    """The executed plans of the reads `call` sends."""
    captured = _Captured()
    fetch = pg.fetch

    async def record(sql: str, *args: Any) -> list[Any]:
        captured.sent.append((sql, args))
        return await fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", record)
    await call()
    monkeypatch.setattr(pg, "fetch", fetch)
    plans = []
    for sql, args in captured.sent:
        # The pool's codec decodes the JSON plan.
        rows = await pg.fetch(f"EXPLAIN (ANALYZE, FORMAT JSON) {sql}", *args)
        plans.append(rows[0][0][0]["Plan"])
    return plans


async def test_reads_stay_in_their_index_ranges_over_a_long_history(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _bulk(10_000, status="'done'", ended_at="now()")
    await _bulk(40, status="'todo'")
    await _bulk(30, status="'triage'", created_at="now() - interval '2 days'")
    # Escalated tasks wait in triage for a person, as many as nobody answered.
    await _bulk(
        500,
        status="'triage'",
        created_at="now() - interval '2 days'",
        escalated_at="now()",
    )
    await _bulk(3, status="'done'", from_subject="'carol@example.com'", from_agent="'carol'")
    await _bulk(
        2,
        status="'blocked'",
        kind=f"'{REMINDER_KIND}'",
        from_subject=f"'{REMINDER_SUBJECT}'",
        from_agent="'namespace_reminder'",
    )
    await pg.execute("ANALYZE loom.tasks")
    await pg.execute("ANALYZE loom.task_counts")
    limit = 51

    [plan] = await _plans(monkeypatch, lambda: pg_tasks.list_tasks(ORG, inbox="work", limit=limit))
    assert _rows_read(plan) <= 9 * limit
    [plan] = await _plans(
        monkeypatch, lambda: pg_tasks.list_tasks(ORG, inbox="work", limit=limit, newest_first=True)
    )
    assert _rows_read(plan) <= 9 * 4 * limit
    # The dashboard's list for an opened triage task: its poster, every status, 500.
    [plan] = await _plans(
        monkeypatch, lambda: pg_tasks.list_tasks(ORG, inbox="work", posted_by="carol", limit=501)
    )
    assert _rows_read(plan) <= 2 * 4
    assert {"tasks_inbox_subject", "tasks_inbox_agent"} <= _indexes(plan)
    # The newest reminder of a namespace (`reminders.last_reminder`).
    [plan] = await _plans(
        monkeypatch,
        lambda: pg_tasks.list_tasks(
            ORG,
            inbox="work",
            namespace="team",
            kinds=[REMINDER_KIND],
            from_subject=REMINDER_SUBJECT,
            limit=1,
            newest_first=True,
        ),
    )
    assert _rows_read(plan) <= 2
    [plan] = await _plans(
        monkeypatch,
        lambda: pg_tasks.list_tasks(ORG, from_subject="carol@example.com", limit=limit),
    )
    assert _rows_read(plan) <= 3
    assert "tasks_poster" in _indexes(plan)
    # A count reads the counter rows and one task per group.
    [plan] = await _plans(monkeypatch, lambda: pg_tasks.inbox_counts(ORG, inbox="work"))
    groups = len(await pg_tasks.inbox_counts(ORG, inbox="work"))
    assert _rows_read(plan) <= groups
    assert _rows_read(plan, "task_counts") <= 16 * groups
    # The triage sweep reads the unescalated tasks past the threshold alone.
    [plan] = await _plans(
        monkeypatch, lambda: pg_tasks.stale_triage([(ORG, "work", 3600)], [], limit=1000)
    )
    assert _rows_read(plan) == 30
    assert "tasks_triage" in _indexes(plan)


async def test_the_erasure_step_leaves_no_residue(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 7)
    await _bulk(40, namespace="'team'")
    await _bulk(5, namespace="'other'", inbox="'elsewhere'")

    def reminder(accounts: list[str]) -> dict[str, Any]:
        return _row(
            namespace="other",
            inbox="elsewhere",
            kind=REMINDER_KIND,
            status="blocked",
            from_subject=REMINDER_SUBJECT,
            from_agent="namespace_reminder",
            brief=json.dumps({"accounts": accounts, "week": "2026-W01"}),
        )

    async with pg_tasks.writing() as w:
        for accounts in (["alice@example.com"], ["bob@example.com", "alice@example.com"]):
            for _ in range(5):
                await pg_tasks.create(w, reminder(accounts))
        await pg_tasks.create(w, reminder(["bob@example.com"]))
    namespace = await steps_pg.pg_residue(ORG, "namespace", ["team"])
    user = await steps_pg.pg_residue(ORG, "user_id", "alice", spellings=["alice@example.com"])
    assert (namespace["pg:loom.tasks"], user["pg:loom.tasks"]) == (40, 10)

    assert await steps_pg.delete_pg_tasks_by_namespace(ORG, "team") == 40
    assert await steps_pg.delete_pg_tasks_by_user(ORG, ["alice@example.com"]) == 10
    assert (await steps_pg.pg_residue(ORG, "namespace", ["team"]))["pg:loom.tasks"] == 0
    after = await steps_pg.pg_residue(ORG, "user_id", "alice", spellings=["alice@example.com"])
    assert after["pg:loom.tasks"] == 0
    left = await pg.fetchval("SELECT count(*) FROM loom.tasks WHERE org = $1", ORG)
    assert left == 6  # the other namespace's tasks and bob's reminder
    gone = await pg.fetchval(
        "SELECT count(*) FROM loom.task_counts WHERE org = $1 AND namespace = 'team'", ORG
    )
    assert gone == 0
    await _counts_match()


async def _shard(ids: list[str]) -> dict[str, int]:
    rows = await pg.fetch(
        "SELECT u::text AS id, hashtext(u::text) & 15 AS shard FROM unnest($1::uuid[]) u", ids
    )
    return {r["id"]: r["shard"] for r in rows}


async def test_opposite_reassigns_all_complete(dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    deadlocks = []
    deadlocked = pg_tasks._deadlocked

    def seen(e: BaseException) -> bool:
        deadlocks.append(deadlocked(e))
        return deadlocks[-1]

    monkeypatch.setattr(pg_tasks, "_deadlocked", seen)
    for _ in range(10):
        a = await _create(inbox="i1")
        b = await _create(inbox="i2", namespace="other")
        # Each replacement lands on the shard of the task leaving its inbox, so the two
        # transactions take the same counter rows in opposite orders.
        pool = [str(uuid.uuid4()) for _ in range(200)]
        shards = await _shard([str(a["task_id"]), str(b["task_id"]), *pool])
        a_child = next(i for i in pool if shards[i] == shards[str(b["task_id"])])
        b_child = next(i for i in pool if shards[i] == shards[str(a["task_id"])] and i != a_child)
        got = await asyncio.gather(
            pg_tasks.reassign(
                a,
                cancel={"status": "cancelled"},
                child=_row(inbox="i2", namespace="other", task_id=a_child),
                actor="process:bot",
            ),
            pg_tasks.reassign(
                b,
                cancel={"status": "cancelled"},
                child=_row(inbox="i1", task_id=b_child),
                actor="process:bot",
            ),
        )
        assert all(g is not None for g in got)
    assert sum(deadlocks) > 0  # the retry ran
    await _counts_match()


async def test_the_retention_deletes_tasks_ended_past_it(dsn: str) -> None:
    tasks = [await _create() for _ in range(12)]
    for task in tasks[:8]:
        async with pg_tasks.writing() as w:
            done = await pg_tasks.transition(w, task, {"status": "done"}, actor="process:bot")
        assert done is not None
    ended = await pg.fetchval("SELECT count(*) FROM loom.tasks WHERE ended_at IS NOT NULL")
    assert ended == 8
    reopened = await pg_tasks.fetch_task(ORG, str(tasks[0]["task_id"]))
    async with pg_tasks.writing() as w:
        assert await pg_tasks.transition(w, reopened, {"status": "todo"}, actor="process:bot")
    await pg.execute(
        "UPDATE loom.tasks SET ended_at = now() - interval '2 days' WHERE ended_at IS NOT NULL"
    )
    assert await pg_tasks.ended_age(None, days=1) > 0
    deleted, last = await pg_tasks.delete_ended(1000, None, days=1)
    assert deleted == 7 and last is not None
    assert await pg_tasks.ended_age(last, days=1) == 0
    assert await pg.fetchval("SELECT count(*) FROM loom.tasks") == 5
    await _counts_match()


async def test_the_shards_stay_in_range(dsn: str) -> None:
    await _bulk(10_000)
    row = await pg.fetchrow(
        "SELECT min(shard) AS lo, max(shard) AS hi, max(rows) AS widest FROM ("
        "SELECT shard, count(*) OVER (PARTITION BY org, inbox, namespace, status, blocked_on) "
        "AS rows FROM loom.task_counts) g"
    )
    assert (row["lo"], row["hi"], row["widest"]) == (0, 15, 16)


async def test_ended_leases_go_back_to_todo_in_one_pass(dsn: str) -> None:
    await _bulk(
        5_000,
        status="'in_progress'",
        owner="'bot'",
        fence="1",
        attempt="1",
        lease_until="now() - make_interval(secs => g)",
    )
    due = await pg_tasks.due_leases([], limit=10_000)
    assert len(due) == 5_000
    seen: list[str] = []

    async def note(w: pg_tasks.Write, rows: list[Any]) -> None:
        seen.extend(str(r["task_id"]) for r in rows)

    expiries = [
        pg_tasks.Expiry(d["org"], str(d["task_id"]), d["fence"], False, "expired") for d in due
    ]
    moved = await pg_tasks.expire(
        expiries, actor="process:sweep", until=float("inf"), on_batch=note
    )
    assert moved == 5_000 and len(set(seen)) == 5_000
    statuses = await pg.fetch("SELECT status, count(*) FROM loom.tasks GROUP BY 1")
    assert [tuple(r) for r in statuses] == [("todo", 5_000)]
    await _counts_match()


async def test_deferred_tasks_resume_in_batches(dsn: str) -> None:
    await _bulk(2_345, status="'deferred'", resume_at="now() - make_interval(secs => g)")
    await _bulk(5, status="'deferred'", resume_at="now() + interval '1 day'")
    moved = await pg_tasks.resume([], actor="process:sweep", until=float("inf"))
    assert moved == 2_345
    left = await pg.fetchval("SELECT count(*) FROM loom.tasks WHERE status = 'deferred'")
    assert left == 5
    await _counts_match()


async def test_an_orgs_deletion_walks_its_tasks_then_their_counts(dsn: str) -> None:
    await _bulk(7)
    await _bulk(5, status="'done'", ended_at="now()", inbox="'other'")
    kept = await _create(org="stays")
    tables = ("loom.tasks", "loom.task_counts")
    batches = [b for b in org_scope.PG_ORG_BATCHES if b.table in tables]
    assert [b.table for b in batches] == list(tables)
    for batch in batches:
        after = None
        while True:
            async with pg.transaction() as conn:
                _, _, after = await org_scope.delete_pg_batch(conn, ORG, batch, after, 2)
            if after is None:
                break
    assert not set(tables) & set(await org_scope.pg_counts(ORG))
    assert await pg_tasks.fetch_task("stays", str(kept["task_id"])) == kept
    assert await pg_tasks.inbox_counts("stays") == [
        {"inbox": "work", "status": "todo", "blocked_on": "", "n": 1, "oldest": kept["created_at"]}
    ]
