"""The check memory.delete_version owes after its tombstone, under each authority.

Under Postgres it is a job of kind `delete_version_check` that the tombstone's commit
inserts (`server/memory/store/pg_delete_checks.py`): no statement names
loom.delete_version_checks, a finished check deletes its ready jobs by its dedup key, a
retry finds an open job, and the worker claims each job and runs it under the job's lease,
failing a run that outlasted it. ClickHouse-only records each check in
loom.delete_version_checks before its tombstone and reads the owed ones from there. The
statements run against Postgres in tests/integration/test_delete_version_jobs_pg.py.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

import server.memory.store as memory_repo
from server.core import jobs, pg, rmt_carry
from server.memory.api.models_crud import MemoryDeleteVersionInput, MemoryDeleteVersionOutput
from server.memory.app import handlers
from server.memory.store import delete_checks, key_write_lock, pg_delete_checks, pg_memory, rows
from server.memory.workers import delete_version_check
from server.settings import settings
from tests.unit.ch_fake import RecordingCH

STANDS = MemoryDeleteVersionOutput(tombstoned=True, version=20)


def _head(value: str = "first", version: int = 10) -> rows.MemoryRow:
    return rows.MemoryRow(
        org="org",
        namespace="ns",
        agent="agent",
        user_id="u1",
        session_id="-",
        memory_key="key",
        memory_type="semantic",
        value=value,
        confidence=1.0,
        version=version,
        created_at=datetime(2026, 1, 1),
        memory_id="00000000-0000-0000-0000-000000000001",
        pinned=False,
        expires_at=None,
    )


def _check(**over: Any) -> dict[str, Any]:
    check = {
        "org": "org",
        "namespace": "ns",
        "agent": "agent",
        "user_id": "u1",
        "session_id": "-",
        "memory_key": "key",
        "checked": 10,
        "tombstone": 20,
        "checked_state_sha256": delete_checks.checked_state_sha256(_head()),
    }
    return {**check, **over}


def _delete() -> MemoryDeleteVersionInput:
    return MemoryDeleteVersionInput(
        org="org", namespace="ns", agent="agent", user_id="u1", memory_key="key", version=10
    )


def _identity() -> rows.Identity:
    return rows.Identity(org="org", namespace="ns", agent="agent", user_id="u1")


def _job(
    check: dict[str, Any] | None = None,
    *,
    left_s: float = 60,
    org: str = "org",
    age: timedelta = timedelta(0),
) -> jobs.Job:
    spec = pg_delete_checks.job(check or _check())
    return jobs.Job(
        org=org,
        id=uuid4(),
        kind=spec.kind,
        namespace=spec.namespace,
        payload=dict(spec.payload),
        attempts=1,
        token=1,
        created_at=datetime.now(UTC) - age,
        deadline=time.monotonic() + left_s,
    )


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)


@pytest.fixture
def ch(monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
    return RecordingCH(strict=False).install(monkeypatch)


@pytest.fixture
def tombstones(monkeypatch: pytest.MonkeyPatch) -> list[list[jobs.Spec]]:
    """The jobs each tombstone's commit carries; the head read finds `_head()`."""
    caused: list[list[jobs.Spec]] = []

    async def insert(rows: Any, read: Any, **kw: Any) -> int:
        caused.append(list(kw.get("caused", ())))
        return 0

    async def head(*_: Any, **__: Any) -> rows.MemoryRow:
        return _head()

    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", insert)
    monkeypatch.setattr(memory_repo, "get_by_key", head)
    return caused


def _closed(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    closed: list[dict[str, Any]] = []

    async def close(check: dict[str, Any]) -> int:
        closed.append(check)
        return 1

    monkeypatch.setattr(pg_delete_checks, "close", close)
    return closed


# ------------------------------------------------------------------ the delete's own check


@pytest.mark.usefixtures("postgres")
async def test_the_tombstones_commit_carries_the_check_and_clickhouse_takes_no_record(
    monkeypatch: pytest.MonkeyPatch, ch: RecordingCH, tombstones: list[list[jobs.Spec]]
) -> None:
    async def finish(existing: Any, check: dict[str, Any], **_: Any) -> Any:
        return STANDS

    monkeypatch.setattr(handlers, "finish_delete_check", finish)
    monkeypatch.setattr(settings, "delete_version_check_grace_seconds", 45)
    assert await handlers._delete_version_locked(_delete(), _identity()) == STANDS
    ((spec,),) = tombstones
    assert (spec.org, spec.kind, spec.namespace, spec.fair_key, spec.delay_s) == (
        "org",
        "delete_version_check",
        "ns",
        "ns",
        45,
    )
    owed = spec.payload["users"]["u1"]
    assert owed["tombstone"] > 10
    check = _check(tombstone=owed["tombstone"])
    assert owed == {k: v for k, v in check.items() if k not in ("org", "namespace", "user_id")}
    assert spec.dedup_key == pg_delete_checks.dedup_key(check)
    assert ch.calls == []


async def test_clickhouse_only_records_the_check_before_the_tombstone(
    monkeypatch: pytest.MonkeyPatch, ch: RecordingCH, tombstones: list[list[jobs.Spec]]
) -> None:
    insert = memory_repo.insert_versions_over_heads
    at_tombstone: list[list[int]] = []

    async def after_the_record(rows: Any, read: Any, **kw: Any) -> int:
        at_tombstone.append([r["done"] for r in ch.inserted(delete_checks.TABLE)])
        return await insert(rows, read, **kw)

    async def finish(existing: Any, check: dict[str, Any], **_: Any) -> Any:
        await handlers._close_check(check)
        return STANDS

    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", after_the_record)
    monkeypatch.setattr(handlers, "finish_delete_check", finish)
    assert await handlers._delete_version_locked(_delete(), _identity()) == STANDS
    # The tombstone, which carries no job, is sent once the done = 0 row is in.
    assert at_tombstone == [[0]] and tombstones == [[]]
    assert [s.table for s in ch.calls] == [delete_checks.TABLE] * 2
    assert [r["done"] for r in ch.inserted(delete_checks.TABLE)] == [0, 1]
    record = ch.calls[0].rows[0]
    assert record == {**_check(tombstone=record["tombstone"]), "done": 0}


@pytest.mark.usefixtures("postgres")
async def test_a_check_that_fails_after_the_commit_answers_503_and_leaves_its_job(
    monkeypatch: pytest.MonkeyPatch, tombstones: list[list[jobs.Spec]]
) -> None:
    closed = _closed(monkeypatch)

    async def finish(*_: Any, **__: Any) -> Any:
        raise RuntimeError("ClickHouse is away")

    monkeypatch.setattr(handlers, "finish_delete_check", finish)
    with pytest.raises(handlers._DeleteDeferred):
        await handlers._delete_version_locked(_delete(), _identity())
    assert len(tombstones) == 1 and len(tombstones[0]) == 1
    assert closed == []


@pytest.mark.usefixtures("postgres")
async def test_a_finished_check_closes_its_jobs_by_its_dedup_key(
    monkeypatch: pytest.MonkeyPatch, ch: RecordingCH
) -> None:
    closed = _closed(monkeypatch)

    async def nothing(*_: Any, **__: Any) -> Any:
        return None

    async def retired(*_: Any, **__: Any) -> tuple[int, int]:
        return 0, 0

    monkeypatch.setattr(handlers, "_key_moved_on", nothing)
    monkeypatch.setattr(handlers, "_history_in_clickhouse", nothing)
    monkeypatch.setattr(handlers, "_retire_derived", retired)
    monkeypatch.setattr(handlers.webhooks, "announce", nothing)
    out = await handlers.finish_delete_check(_head(), _check())
    assert out.tombstoned and closed == [_check()]
    assert ch.inserted(delete_checks.TABLE) == []


@pytest.mark.usefixtures("postgres")
async def test_a_refused_tombstone_owes_its_job_to_the_replacement_tombstone(
    monkeypatch: pytest.MonkeyPatch, tombstones: list[list[jobs.Spec]]
) -> None:
    """The refused commit rolled its job back with it, so the replacement's commit carries
    the job; a retry's and the worker's replacement carry none, since their job exists."""
    insert = memory_repo.insert_versions_over_heads
    refused = [True]

    async def refuse_once(rows: Any, read: Any, **kw: Any) -> int:
        await insert(rows, read, **kw)
        if refused and refused.pop():
            raise pg_memory.AdmissionContendedError("head changed")
        return 0

    async def history(*_: Any, **__: Any) -> list[rows.MemoryRow]:
        return [_head()]

    async def nothing_after(*_: Any, **__: Any) -> tuple[list[int], list[int]]:
        return [], []

    async def finish(existing: Any, check: dict[str, Any], **kw: Any) -> Any:
        return STANDS

    async def nothing(*_: Any, **__: Any) -> None:
        return None

    async def recovered(*_: Any, **__: Any) -> Any:
        return _head().model_copy(
            update={
                "tombstoned_at": datetime(2026, 1, 2),
                "source_trace": handlers.delete_version_trace(10),
            }
        )

    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", refuse_once)
    monkeypatch.setattr(memory_repo, "fetch_version_rows", history)
    monkeypatch.setattr(handlers, "_after_checked", nothing_after)
    monkeypatch.setattr(handlers, "_history_in_clickhouse", nothing)
    monkeypatch.setattr(handlers, "_version_row", recovered)
    monkeypatch.setattr(handlers, "finish_delete_check", finish)
    monkeypatch.setattr(handlers, "_above_lift_band", lambda v: v + 1)
    assert await handlers._delete_version_locked(_delete(), _identity()) == STANDS
    key = pg_delete_checks.dedup_key(_check())
    assert [[s.dedup_key for s in c] for c in tombstones] == [[key], [key]]

    tombstones.clear()
    await handlers.rerun_delete_check(_check())
    assert tombstones == [[]]


# ------------------------------------------------------------------------- a retry


@pytest.mark.usefixtures("postgres")
@pytest.mark.parametrize("found", [True, False])
async def test_a_retry_runs_the_check_of_an_open_job(
    monkeypatch: pytest.MonkeyPatch, ch: RecordingCH, found: bool
) -> None:
    looked: list[tuple[Any, ...]] = []
    ran: list[dict[str, Any]] = []

    async def gone(*_: Any, **__: Any) -> None:
        return None

    async def fetchrow(sql: str, *args: Any) -> Any:
        looked.append((sql, *args))
        spec = pg_delete_checks.job(_check())
        return {"namespace": "ns", "payload": spec.payload} if found else None

    async def rerun(check: dict[str, Any], **kw: Any) -> Any:
        ran.append(check)
        return STANDS

    monkeypatch.setattr(memory_repo, "get_by_key", gone)
    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    monkeypatch.setattr(handlers, "rerun_delete_check", rerun)
    out = await handlers._delete_version_locked(_delete(), _identity())
    ((sql, *args),) = looked
    assert args == ["org", pg_delete_checks.dedup_key(_check()), "ns"]
    assert "state IN ('ready', 'running')" in sql and "ORDER BY created_at, id LIMIT 1" in sql
    if found:
        assert out == STANDS and ran == [{**_check(), "done": 0}]
    else:
        assert out == MemoryDeleteVersionOutput(tombstoned=False, found=False) and ran == []
    assert ch.calls == []


async def test_a_key_postgres_cannot_store_has_no_open_job(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fetchrow(*_: Any) -> Any:
        raise AssertionError("no statement for a key Postgres cannot store")

    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    found = await pg_delete_checks.find_open("org", "ns", "a", "u1", "-", "k\x00", checked=1)
    assert found is None


# --------------------------------------------------------------------- the statements


async def test_the_close_binds_the_insert_bound_where_quiet_reads_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[tuple[Any, ...]] = []

    async def fetchval(sql: str, *args: Any) -> int:
        sent.append((sql, *args))
        return 2

    monkeypatch.setattr(pg, "fetchval", fetchval)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 7.5)
    assert await pg_delete_checks.close(_check()) == 2
    ((sql, *args),) = sent
    assert args == ["org", 7.5, pg_delete_checks.dedup_key(_check())]
    assert jobs.QUIET in sql and "$2::float8" in jobs.QUIET
    assert "j.dedup_key = $3 AND j.state = 'ready'" in sql


def test_a_checks_name_is_its_key_version_and_identity() -> None:
    key = pg_delete_checks.dedup_key(_check())
    assert key == pg_delete_checks.dedup_key(_check(tombstone=99))
    for other in ({"checked": 11}, {"user_id": "u2"}, {"namespace": "n2"}, {"session_id": "s"}):
        assert pg_delete_checks.dedup_key(_check(**other)) != key


def test_a_jobs_payload_reads_back_as_its_check() -> None:
    spec = pg_delete_checks.job(_check())
    assert pg_delete_checks.check_of("org", "ns", spec.payload) == {**_check(), "done": 0}


async def test_clickhouse_only_closes_with_its_done_row_and_reads_with_final(
    ch: RecordingCH,
) -> None:
    await handlers._close_check(_check())
    assert [r["done"] for r in ch.inserted(delete_checks.TABLE)] == [1]
    await memory_repo.find_delete_check("org", "ns", "agent", "u1", "-", "key", checked=10)
    await memory_repo.pending_delete_checks(older_than_seconds=60, limit=5)
    reads = ch.statements(delete_checks.TABLE)
    assert len(reads) == 2 and all(f"{delete_checks.TABLE} FINAL" in s.sql for s in reads)


# ----------------------------------------------------------------------- the worker


class _Jobs:
    """The jobs table as the worker sees it: the claims it makes and how it ends each."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, queued: list[jobs.Job]) -> None:
        self.queued = list(queued)
        self.claims: list[dict[str, Any]] = []
        self.ended: list[tuple[str, jobs.Job, dict[str, Any]]] = []
        self.lost: set[Any] = set()
        monkeypatch.setattr(jobs, "claim", self.claim)
        monkeypatch.setattr(jobs, "complete", self.complete)
        monkeypatch.setattr(jobs, "fail", self.fail)

        async def no_sweep(*_: Any, **__: Any) -> int:
            raise AssertionError("the worker's pass sweeps nothing")

        monkeypatch.setattr(jobs, "sweep", no_sweep)
        monkeypatch.setattr(jobs, "sweep_enqueued", no_sweep)

    async def claim(self, kind: str, **kw: Any) -> tuple[str | None, list[jobs.Job]]:
        self.claims.append({"kind": kind, **kw})
        if not self.queued:
            return None, []
        job = self.queued.pop(0)
        return job.org, [job]

    async def complete(self, job: jobs.Job, **_: Any) -> None:
        self._end("complete", job, {})

    async def fail(self, job: jobs.Job, error: str, **kw: Any) -> None:
        self._end("fail", job, {"error": error, **kw})

    def _end(self, how: str, job: jobs.Job, kw: dict[str, Any]) -> None:
        if job.id in self.lost:
            raise jobs.JobLost(str(job.id))
        self.ended.append((how, job, kw))


@pytest.fixture
def worker(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    """Postgres; the key locks each run takes, and no ClickHouse table of checks read."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    locks: list[str] = []

    def hold(*key: str) -> Any:
        locks.append(key[-1])
        return contextlib.nullcontext()

    async def no_owed(**_: Any) -> Any:
        raise AssertionError("no ClickHouse table of checks is read")

    monkeypatch.setattr(key_write_lock.key_write_locks, "hold", hold)
    monkeypatch.setattr(memory_repo, "pending_delete_checks", no_owed)
    yield locks


async def test_a_pass_claims_one_job_at_a_time_and_runs_each_under_its_lease(
    monkeypatch: pytest.MonkeyPatch, worker: list[str]
) -> None:
    queued = [_job(org="a"), _job(_check(memory_key="k2"), org="b"), _job(org="c")]
    table = _Jobs(monkeypatch, queued)
    monkeypatch.setattr(settings, "delete_version_check_batch_size", 2)
    monkeypatch.setattr(settings, "pg_projection_wait_ms", 600_000)
    runs: list[tuple[Any, ...]] = []

    async def rerun(check: dict[str, Any], **kw: Any) -> Any:
        runs.append((check["memory_key"], kw["deadline"], rmt_carry._lease_end.get()))
        return STANDS

    monkeypatch.setattr(handlers, "rerun_delete_check", rerun)
    assert await delete_version_check.run_pass() == 2
    assert [(c["kind"], c["limit"], c["lease_s"], c["after"]) for c in table.claims] == [
        ("delete_version_check", 1, 120.0, None),
        ("delete_version_check", 1, 120.0, "a"),
    ]
    assert worker == ["key", "k2"]
    # The wait is the job's deadline when it comes first, and every insert is held to it.
    assert runs == [
        (k, j.deadline, j.deadline) for k, j in zip(["key", "k2"], queued[:2], strict=True)
    ]
    assert [(how, job) for how, job, _ in table.ended] == [("complete", j) for j in queued[:2]]


async def test_a_run_that_starts_past_its_lease_sends_nothing_and_runs_again(
    monkeypatch: pytest.MonkeyPatch, worker: list[str]
) -> None:
    table = _Jobs(monkeypatch, [_job(left_s=-1)])
    monkeypatch.setattr(settings, "delete_version_check_interval_seconds", 33)

    async def rerun(*_: Any, **__: Any) -> Any:
        raise AssertionError("ran past its lease")

    monkeypatch.setattr(handlers, "rerun_delete_check", rerun)
    assert await delete_version_check.run_pass() == 0
    ((how, _, kw),) = table.ended
    assert how == "fail" and kw["retry_after_s"] == 33


async def test_a_run_that_outlasts_its_lease_is_failed_not_completed(
    monkeypatch: pytest.MonkeyPatch, worker: list[str]
) -> None:
    """Every insert of a run is best-effort: one its lease's end refused is logged and the
    run returns normally, so the worker reads the clock and the check runs again."""
    job = _job()
    table = _Jobs(monkeypatch, [job])
    monkeypatch.setattr(settings, "delete_version_check_interval_seconds", 33)
    now = [time.monotonic()]
    monkeypatch.setattr(delete_version_check, "time", SimpleNamespace(monotonic=lambda: now[0]))

    async def rerun(*_: Any, **__: Any) -> Any:
        now[0] = job.deadline + 1  # its later inserts were refused
        return STANDS

    monkeypatch.setattr(handlers, "rerun_delete_check", rerun)
    assert await delete_version_check.run_pass() == 0
    ((how, _, kw),) = table.ended
    assert (how, kw) == ("fail", {"error": "the run outlasted its lease", "retry_after_s": 33})


async def test_a_failed_run_is_retried_and_a_lost_job_is_skipped(
    monkeypatch: pytest.MonkeyPatch, worker: list[str]
) -> None:
    broken, fenced = _job(_check(memory_key="broken")), _job()
    table = _Jobs(monkeypatch, [broken, fenced])
    table.lost.add(fenced.id)
    monkeypatch.setattr(settings, "delete_version_check_interval_seconds", 33)

    async def rerun(check: dict[str, Any], **_: Any) -> Any:
        if check["memory_key"] == "broken":
            raise RuntimeError("ClickHouse is away")
        return STANDS

    monkeypatch.setattr(handlers, "rerun_delete_check", rerun)
    # A run whose job an erasure fenced is not counted as finished.
    assert await delete_version_check.run_pass() == 0
    ((how, job, kw),) = table.ended
    assert (how, job, kw["retry_after_s"]) == ("fail", broken, 33)


@pytest.mark.parametrize(
    ("age", "retry"),
    [(pg_delete_checks.KEPT - timedelta(hours=1), 33), (pg_delete_checks.KEPT, None)],
)
async def test_a_run_that_fails_once_its_job_is_kept_long_fails_it_for_good(
    monkeypatch: pytest.MonkeyPatch, worker: list[str], age: timedelta, retry: int | None
) -> None:
    """Retried every interval, a check that fails at every run would never go quiet for the
    retention sweep: once its job is `KEPT` old the failure is final, and the sweep deletes
    it, as ClickHouse-only's TTL drops an owed row."""
    table = _Jobs(monkeypatch, [_job(age=age)])
    monkeypatch.setattr(settings, "delete_version_check_interval_seconds", 33)

    async def rerun(*_: Any, **__: Any) -> Any:
        raise RuntimeError("the recovered tombstone no longer matches its check")

    monkeypatch.setattr(handlers, "rerun_delete_check", rerun)
    assert await delete_version_check.run_pass() == 0
    ((how, _, kw),) = table.ended
    assert (how, kw["retry_after_s"]) == ("fail", retry)


async def test_clickhouse_only_reads_its_table_and_claims_no_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owed: list[dict[str, Any]] = []

    async def pending(**kw: Any) -> list[dict[str, Any]]:
        owed.append(kw)
        return []

    async def no_claim(*_: Any, **__: Any) -> Any:
        raise AssertionError("ClickHouse-only has no jobs")

    monkeypatch.setattr(memory_repo, "pending_delete_checks", pending)
    monkeypatch.setattr(jobs, "claim", no_claim)
    assert await delete_version_check.run_pass() == 0
    assert owed == [
        {
            "older_than_seconds": settings.delete_version_check_grace_seconds,
            "limit": settings.delete_version_check_batch_size,
        }
    ]


# -------------------------------------------------------------------- the retention


async def test_the_retention_sweeps_walk_finished_and_expired_checks_from_their_cursors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[Any, ...]] = []
    after, last = datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC)

    def sweeper(name: str, n: int) -> Any:
        async def sweep(kind: str, keep_s: float, **kw: Any) -> tuple[int, datetime]:
            calls.append((name, kind, keep_s, kw))
            return n, last

        return sweep

    monkeypatch.setattr(jobs, "sweep", sweeper("finished", 2))
    monkeypatch.setattr(jobs, "sweep_enqueued", sweeper("enqueued", 3))
    assert await pg_delete_checks.sweep_finished(5, after) == (2, last)
    assert await pg_delete_checks.sweep_expired(5, after) == (3, last)
    assert calls == [
        ("finished", "delete_version_check", 0, {"limit": 5, "after": after}),
        ("enqueued", "delete_version_check", 30 * 86400.0, {"limit": 5, "after": after}),
    ]


async def test_each_sweeps_backlog_is_read_from_its_cursor(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[Any, ...]] = []

    async def fetchval(sql: str, *args: Any) -> None:
        sent.append(args)

    monkeypatch.setattr(pg, "fetchval", fetchval)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 80.0)
    after = datetime(2026, 1, 1, tzinfo=UTC)
    assert await pg_delete_checks.finished_age(after) == 0
    assert await pg_delete_checks.expired_age(after) == 0
    assert sent == [(80.0, after), (30 * 86400.0, after)]
