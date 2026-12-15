"""The memory.delete_version check jobs against Postgres, on a database of the test's own
(LOOM_PG_DSN; `server/memory/store/pg_delete_checks.py`): the commit that carries a check
inserts its job and a refused one leaves none, a retry finds the check's job ready or
running, a finished check deletes only its ready jobs no run may still send under, both
statements use `jobs_delete_checks_open` under a generic plan, the retention worker
deletes finished and expired checks whatever the delete_version_check switch says, each
from its own cursor, the finished checks' backlog counts from when the sweep may delete one,
and the erasure step reaches the kind's jobs with no residue."""

from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import jobs, pg
from server.erasure.store import steps_pg
from server.memory.store import pg_delete_checks, pg_memory, rows
from server.memory.workers import pg_retention_sweep
from server.settings import settings
from server.workers import pass_context
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

KIND = pg_delete_checks.KIND


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        await pg.close_pool()
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "delete_version_check_grace_seconds", 0)
        try:
            yield target
        finally:
            await pg.close_pool()


def _check(**over: Any) -> dict[str, Any]:
    check = {
        "org": "o",
        "namespace": "ns",
        "agent": "a",
        "user_id": "u1",
        "session_id": "-",
        "memory_key": "k",
        "checked": 10,
        "tombstone": 20,
        "checked_state_sha256": "c" * 64,
    }
    return {**check, **over}


async def _enqueue(check: dict[str, Any]) -> None:
    async with pg.transaction() as conn:
        await jobs.enqueue_all([pg_delete_checks.job(check)], conn=conn)


async def _jobs(org: str = "o") -> list[Any]:
    return await pg.fetch(
        "SELECT id, state, dedup_key, namespace, payload FROM loom.jobs "
        "WHERE org = $1 AND kind = $2 ORDER BY created_at",
        org,
        KIND,
    )


async def _job_users(org: str = "o") -> list[str]:
    found = await pg.fetch("SELECT user_id FROM loom.job_users WHERE org = $1", org)
    return [r["user_id"] for r in found]


def _row(key: str, value: str) -> dict[str, Any]:
    return rows.build_first_version_row(
        {
            "org": "o",
            "namespace": "ns",
            "agent": "a",
            "user_id": "u1",
            "session_id": "-",
            "memory_key": key,
            "memory_type": "semantic",
            "value": value,
            "confidence": 0.9,
            "content_sha256": hashlib.sha256(value.encode()).hexdigest(),
            "actor": "user:a",
            "source_class": "user",
            "version": rows.next_version(),
        },
        now=datetime.now(UTC),
    )


async def test_a_commit_inserts_its_job_and_a_refused_commit_leaves_none(dsn: str) -> None:
    kept = _check(memory_key="kept")
    await pg_memory.commit_versions(
        [_row("kept", "the deploy window is friday")],
        [{}],
        writer="human:test",
        rules={},
        caused=[pg_delete_checks.job(kept)],
    )
    (job,) = await _jobs()
    assert (job["state"], job["namespace"], job["dedup_key"]) == (
        "ready",
        "ns",
        pg_delete_checks.dedup_key(kept),
    )
    assert await _job_users() == ["u1"]

    def moved(key: Any, head: Any) -> None:
        raise pg_memory.HeadMoved()

    refused = _row("refused", "the deploy window is monday")
    with pytest.raises(pg_memory.HeadMoved):
        await pg_memory.commit_versions(
            [refused],
            [{}],
            writer="human:test",
            rules={},
            admission=pg_memory.Admission(recheck=moved),
            caused=[pg_delete_checks.job(_check(memory_key="refused"))],
        )
    assert [j["id"] for j in await _jobs()] == [job["id"]]
    assert await pg.fetchval("SELECT count(*) FROM loom.memory_current WHERE org = 'o'") == 1


async def test_a_retry_finds_its_checks_job_ready_or_running(dsn: str) -> None:
    ident = ("o", "ns", "a", "u1", "-", "k")
    assert await pg_delete_checks.find_open(*ident, checked=10) is None
    await _enqueue(_check())
    expected = {**_check(), "done": 0}
    assert await pg_delete_checks.find_open(*ident, checked=10) == expected
    assert await pg_delete_checks.find_open(*ident, checked=11) is None
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    assert await pg_delete_checks.find_open(*ident, checked=10) == expected
    # A newer ready job of the same check, enqueued while the first runs.
    await _enqueue(_check())
    assert [j["state"] for j in await _jobs()] == ["running", "ready"]
    assert await pg_delete_checks.find_open(*ident, checked=10) == expected
    await jobs.complete(run)
    assert await pg_delete_checks.close(_check()) == 1
    assert await pg_delete_checks.find_open(*ident, checked=10) is None


async def test_the_close_leaves_a_running_job_and_one_whose_run_may_still_send(dsn: str) -> None:
    await _enqueue(_check())
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await _enqueue(_check())  # ready, beside the running one
    await _enqueue(_check(memory_key="other"))
    assert await pg_delete_checks.close(_check()) == 1
    assert [j["state"] for j in await _jobs()] == ["running", "ready"]
    # The failed run's sends may still land until its `fenced_until` plus the insert bound.
    await jobs.fail(run, "transient", retry_after_s=0)
    assert await pg_delete_checks.close(_check()) == 0
    await pg.execute(
        "UPDATE loom.jobs SET fenced_until = now() - interval '1 hour' WHERE id = $1", run.id
    )
    assert await pg_delete_checks.close(_check()) == 1
    (left,) = await _jobs()
    assert left["dedup_key"] == pg_delete_checks.dedup_key(_check(memory_key="other"))
    assert await _job_users() == ["u1"]


async def test_the_lookup_and_the_close_use_their_index_under_a_generic_plan(dsn: str) -> None:
    import asyncpg

    # Many open checks in one org, and jobs of another kind beside them.
    await pg.execute(
        "INSERT INTO loom.jobs (org, id, kind, namespace, dedup_key) "
        "SELECT 'o', gen_random_uuid(), CASE WHEN g % 2 = 0 THEN $1 ELSE 'other' END, 'ns', "
        "md5(g::text) FROM generate_series(1, 4000) g",
        KIND,
    )
    await pg.execute("ANALYZE loom.jobs")
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        for name, sql, types, args in (
            ("open", pg_delete_checks._OPEN, "text, text, text", "'o', 'k', 'ns'"),
            ("close", pg_delete_checks._CLOSE, "text, float8, text", "'o', 1.0, 'k'"),
        ):
            await conn.execute(f"PREPARE {name}({types}) AS {sql}")
            plan = "\n".join(r[0] for r in await conn.fetch(f"EXPLAIN EXECUTE {name}({args})"))
            assert "jobs_delete_checks_open" in plan, plan
            assert "$1" in plan, plan  # the generic plan, its parameters unbound
    finally:
        await conn.close()


async def _retention_pass() -> tuple[Any, pass_context.PassContext]:
    ctx = pass_context.begin(pg_retention_sweep.WORKER)
    try:
        return await pg_retention_sweep.run_pass(), ctx
    finally:
        pass_context.clear()


async def test_retention_deletes_finished_and_expired_checks_with_the_worker_off(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "delete_version_check_enabled", False)
    for key in ("finished", "expired", "young", "sending", "held"):
        await _enqueue(_check(memory_key=key, namespace=f"ns-{key}", user_id=f"u-{key}"))
    _, taken = await jobs.claim(KIND, limit=5, lease_s=60)
    by_key = {j.namespace.removeprefix("ns-"): j for j in taken}
    await jobs.complete(by_key["finished"])
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 hour', "
        "finished_at = now() - interval '1 hour' WHERE id = $1",
        by_key["finished"].id,
    )
    # Never finished, enqueued over 30 days ago: one no run holds, one whose run may still
    # send, and one a run holds.
    await jobs.fail(by_key["expired"], "transient", retry_after_s=0)
    await jobs.fail(by_key["sending"], "transient", retry_after_s=0)
    await pg.execute(
        "UPDATE loom.jobs SET fenced_until = now() - interval '1 hour' WHERE id = $1",
        by_key["expired"].id,
    )
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '31 days' WHERE id = ANY($1)",
        [by_key[k].id for k in ("expired", "sending", "held")],
    )
    await jobs.fail(by_key["young"], "transient", retry_after_s=0)
    await pg.execute(
        "UPDATE loom.jobs SET fenced_until = now() - interval '1 hour' WHERE id = $1",
        by_key["young"].id,
    )
    assert await steps_pg.pg_holds_namespace("o", "ns-expired")

    run, ctx = await _retention_pass()
    assert run.deleted["swept_delete_checks"] == run.deleted["expired_delete_checks"] == 1
    assert not ctx.idle
    left = {j["namespace"] for j in await _jobs()}
    assert left == {"ns-young", "ns-sending", "ns-held"}
    assert sorted(await _job_users()) == ["u-held", "u-sending", "u-young"]
    assert not await steps_pg.pg_holds_namespace("o", "ns-expired")
    assert not await steps_pg.pg_holds_namespace("o", "ns-finished")


async def test_the_finished_backlog_counts_from_when_the_sweep_may_delete(dsn: str) -> None:
    await _enqueue(_check())
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    # Cancelled while running, so its run's lease outlives the finish.
    assert await jobs.cancel("o", run.id)
    assert await pg_delete_checks.finished_age() == 0
    assert await pg_delete_checks.sweep_finished(10) == (0, None)
    await pg.execute(
        "UPDATE loom.jobs SET finished_at = now() - interval '1 hour', "
        "lease_until = now() - interval '30 seconds' WHERE id = $1",
        run.id,
    )
    assert await pg_delete_checks.finished_age() == 0
    assert await pg_delete_checks.sweep_finished(10) == (0, None)
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 hour' WHERE id = $1", run.id
    )
    deletable = 3600 - pg.insert_bound_s()
    assert deletable - 5 < await pg_delete_checks.finished_age() < deletable + 5
    assert (await pg_delete_checks.sweep_finished(10))[0] == 1
    assert await pg_delete_checks.finished_age() == 0


@pytest.mark.parametrize("scope", ["namespace", "user_id"])
async def test_an_erasure_deletes_the_kinds_jobs_with_no_residue(
    dsn: str, monkeypatch: pytest.MonkeyPatch, scope: str
) -> None:
    waits: list[list[float]] = []

    async def wait_out(leases: list[float]) -> None:
        waits.append(leases)

    monkeypatch.setattr(pg, "wait_out", wait_out)
    await _enqueue(_check())
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await _enqueue(_check())
    await _enqueue(_check(namespace="kept", user_id="u2"))
    if scope == "namespace":
        await steps_pg.delete_pg_cell_jobs_by_namespace("o", "ns")
        residue = await pg.fetchval(jobs.NAMESPACE_RESIDUE, "o", ["ns"])
    else:
        await steps_pg.delete_pg_cell_jobs_by_user("o", "u1")
        residue = await pg.fetchval(jobs.USER_RESIDUE, "o", "u1")
    assert residue == 0
    # The fence waited out the running check's lease before the ClickHouse steps.
    assert len(waits) == 1 and max(waits[0]) > 50
    assert [j["namespace"] for j in await _jobs()] == ["kept"]
    with pytest.raises(jobs.JobLost):
        await jobs.complete(run)
