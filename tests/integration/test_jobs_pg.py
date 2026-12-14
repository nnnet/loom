"""The jobs table's statements against Postgres, on a database of the test's own
(LOOM_PG_DSN): orgs and fairness keys take turns, an expired running job is claimed again in
place, a stale token's write is refused, dedup folds only into a job no run has started, a
serial key runs one job at a time, concurrent claimers never take one job twice, and
erasure, redaction and the sweeps reach what they should (server/core/jobs.py, the
`pg_cell_jobs.delete` step in server/erasure/store/steps_pg.py)."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest

from server.core import jobs, pg
from server.erasure.store import org_scope, steps_pg
from server.memory.store import pg_memory, rows
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

KIND = "test_kind"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


async def _row(org: str, job_id: UUID) -> Any:
    return await pg.fetchrow("SELECT * FROM loom.jobs WHERE org = $1 AND id = $2", org, job_id)


async def _users(org: str, job_id: UUID) -> list[str]:
    rows = await pg.fetch(
        "SELECT user_id FROM loom.job_users WHERE org = $1 AND job_id = $2 ORDER BY 1",
        org,
        job_id,
    )
    return [r["user_id"] for r in rows]


async def _memories(org: str, job_id: UUID) -> list[tuple[str, UUID, str]]:
    rows = await pg.fetch(
        "SELECT namespace, memory_id, user_id FROM loom.job_memories "
        "WHERE org = $1 AND job_id = $2 ORDER BY 1, 2",
        org,
        job_id,
    )
    return [(r["namespace"], r["memory_id"], r["user_id"]) for r in rows]


def _record_waits(monkeypatch: pytest.MonkeyPatch) -> list[list[float]]:
    """The leases each `pg.wait_out` was given, the wait itself skipped."""
    waits: list[list[float]] = []

    async def wait_out(leases: list[float]) -> None:
        waits.append(leases)

    monkeypatch.setattr(pg, "wait_out", wait_out)
    return waits


async def test_orgs_take_turns_and_wrap_past_the_last(dsn: str) -> None:
    for org in ("a", "b", "c"):
        for _ in range(2):
            await jobs.enqueue(org, KIND, {})
    served = []
    after = None
    for _ in range(4):
        after, taken = await jobs.claim(KIND, limit=1, lease_s=60, after=after)
        assert len(taken) == 1 and taken[0].org == after
        served.append(after)
    assert served == ["a", "b", "c", "a"]
    # A refused org is passed over.
    next_org, taken = await jobs.claim(KIND, limit=1, lease_s=60, after="a", refused=["b"])
    assert next_org == "c" and len(taken) == 1


async def test_inside_an_org_each_fairness_key_takes_its_turn(dsn: str) -> None:
    busy = [await jobs.enqueue("o", KIND, {"n": n}, fair_key="busy") for n in range(3)]
    quiet = await jobs.enqueue("o", KIND, {"n": 9}, fair_key="quiet")
    _, taken = await jobs.claim(KIND, limit=2, lease_s=60)
    # The busy key's oldest, then the quiet key's, though two busy jobs are older.
    assert {j.id for j in taken} == {busy[0], quiet}


async def test_an_expired_running_job_is_claimed_again_in_place(dsn: str) -> None:
    job_id = await jobs.enqueue("o", KIND, {"step": 1})
    _, (first,) = await jobs.claim(KIND, limit=1, lease_s=0.2)
    assert (first.id, first.attempts) == (job_id, 1)
    assert (await jobs.claim(KIND, limit=1, lease_s=60))[1] == []  # its lease holds it
    await asyncio.sleep(0.3)
    _, (second,) = await jobs.claim(KIND, limit=1, lease_s=60)
    assert (second.id, second.attempts, second.token) == (job_id, 2, first.token + 1)
    # The first run's writes are refused; the second's land.
    for stale in (
        jobs.save(first, {"step": 2}),
        jobs.renew(first, 60),
        jobs.complete(first),
        jobs.fail(first, "boom"),
    ):
        with pytest.raises(jobs.JobLost):
            await stale
    await jobs.save(second, {"step": 2})
    await jobs.complete(second)
    row = await _row("o", job_id)
    assert (row["state"], row["payload"]) == ("done", {"step": 2})


async def test_a_cancel_fences_the_run_and_a_retry_makes_the_job_due_again(dsn: str) -> None:
    job_id = await jobs.enqueue("o", KIND, {})
    _, (job,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await jobs.fail(job, "transient", retry_after_s=0)
    _, (again,) = await jobs.claim(KIND, limit=1, lease_s=60)
    assert again.id == job_id and again.attempts == 2
    assert await jobs.cancel("o", job_id)
    with pytest.raises(jobs.JobLost):
        await jobs.complete(again)
    row = await _row("o", job_id)
    assert row["state"] == "cancelled" and row["last_error"] == "transient"
    assert not await jobs.cancel("o", job_id)  # ended already


async def test_dedup_folds_only_into_a_job_no_run_has_started(dsn: str) -> None:
    first = await jobs.enqueue("o", KIND, {"v": 1}, dedup_key="k")
    assert await jobs.enqueue("o", KIND, {"v": 2}, dedup_key="k") == first
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    assert run.payload == {"v": 1}
    # Work enqueued once the run has started is a job of its own, and so is work enqueued
    # while a failed attempt waits to run again.
    second = await jobs.enqueue("o", KIND, {"v": 3}, dedup_key="k")
    assert second != first
    await jobs.fail(run, "transient", retry_after_s=60)
    assert await jobs.enqueue("o", KIND, {"v": 4}, dedup_key="k") == second


async def test_a_fold_holds_the_job_until_the_enqueuing_commit(dsn: str) -> None:
    first = await jobs.enqueue("o", KIND, {}, dedup_key="k")
    async with pg.transaction() as conn:
        assert await jobs.enqueue("o", KIND, {}, dedup_key="k", conn=conn) == first
        # A claim meanwhile skips the job: its run would read inputs before the commit.
        assert (await jobs.claim(KIND, limit=1, lease_s=60))[1] == []
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    assert run.id == first


async def test_a_serial_key_runs_one_job_at_a_time(dsn: str) -> None:
    first = await jobs.enqueue("o", KIND, {}, serial_key="hook-1")
    second = await jobs.enqueue("o", KIND, {}, serial_key="hook-1")
    other = await jobs.enqueue("o", KIND, {}, serial_key="hook-2")
    _, taken = await jobs.claim(KIND, limit=5, lease_s=60)
    assert {j.id for j in taken} == {first, other}
    assert await jobs.claim(KIND, limit=5, lease_s=60) == (None, [])
    # The partial unique index refuses a second running job of the key.
    with pytest.raises(pg.PostgresRefusedError, match="jobs_serial"):
        await pg.execute("UPDATE loom.jobs SET state = 'running' WHERE id = $1", second)
    await jobs.complete(next(j for j in taken if j.id == first))
    _, (after,) = await jobs.claim(KIND, limit=5, lease_s=60)
    assert after.id == second


async def test_concurrent_claimers_never_take_one_job_twice(dsn: str) -> None:
    ids = set()
    for n in range(120):
        ids.add(
            await jobs.enqueue(
                f"org{n % 4}",
                KIND,
                {"n": n},
                fair_key=f"f{n % 3}",
                serial_key=f"s{n % 10}" if n % 2 else None,
            )
        )
    taken: list[UUID] = []

    # A claim that took a second running job of a serial key fails on `jobs_serial`.
    async def runner() -> None:
        after = None
        idle = 0
        while idle < 3:
            after, got = await jobs.claim(KIND, limit=3, lease_s=60, after=after)
            idle = idle + 1 if not got else 0
            for job in got:
                taken.append(job.id)
                await asyncio.sleep(0)
                await jobs.complete(job)

    await asyncio.gather(*(runner() for _ in range(8)))
    assert len(taken) == len(set(taken)) == len(ids)


async def test_a_users_erasure_deletes_a_job_of_the_user_alone_and_scrubs_a_shared_one(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    waits = _record_waits(monkeypatch)
    alone = await jobs.enqueue("o", KIND, {"users": {"u1": {"messages": ["hi"]}}})
    shared = await jobs.enqueue(
        "o", KIND, {"args": 1, "users": {"u1": {"m": "a"}, "u2": {"m": "b"}}}
    )
    others = await jobs.enqueue("o", KIND, {"users": {"u2": {"m": "c"}}})
    _, running = await jobs.claim(KIND, limit=3, lease_s=60)
    run = next(j for j in running if j.id == shared)
    assert (await steps_pg.pg_residue("o", "user_id", "u1"))["pg:loom.jobs"] == 2

    assert await steps_pg.delete_pg_cell_jobs_by_user("o", "u1") == 2
    assert await _row("o", alone) is None
    row = await _row("o", shared)
    assert row["payload"] == {"args": 1, "users": {"u2": {"m": "b"}}}
    assert await _users("o", shared) == ["u2"]
    assert row["token"] > run.token  # the run in flight writes nothing more
    with pytest.raises(jobs.JobLost):
        await jobs.save(run, {"users": {"u1": {"m": "a"}}})
    assert (await _row("o", others))["payload"] == {"users": {"u2": {"m": "c"}}}
    # The step waited out the leases of the runs it fenced.
    (leases,) = waits
    assert len(leases) == 2 and all(50 < s <= 60 for s in leases)
    assert (await steps_pg.pg_residue("o", "user_id", "u1"))["pg:loom.jobs"] == 0


async def test_a_run_of_the_step_after_a_crash_between_its_transactions_waits_again(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    waits = _record_waits(monkeypatch)
    job_id = await jobs.enqueue("o", KIND, {"users": {"u1": {}}})
    await jobs.claim(KIND, limit=1, lease_s=60)
    async with pg.transaction() as conn:
        await jobs.fence_user(conn, "o", "u1")  # then the process stops
    assert (await _row("o", job_id))["state"] == "cancelled"
    assert await steps_pg.delete_pg_cell_jobs_by_user("o", "u1") == 1
    (leases,) = waits
    assert len(leases) == 1 and leases[0] > 50  # the cancelled run's lease, again
    assert await _row("o", job_id) is None


async def test_an_erasure_waits_out_a_run_that_failed_with_a_retry(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The failed run's insert may still land for the insert bound after it failed; a job no
    run has held adds no wait."""
    waits = _record_waits(monkeypatch)
    await jobs.enqueue("o", KIND, {"users": {"u1": {}}})
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await jobs.fail(run, "the insert timed out", retry_after_s=30)
    await jobs.enqueue("o", KIND, {"users": {"u1": {}}})
    assert await steps_pg.delete_pg_cell_jobs_by_user("o", "u1") == 2
    (leases,) = waits
    assert len(leases) == 1 and -5 < leases[0] <= 0


async def test_a_users_erasure_scrubs_the_users_memories_from_a_job(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _record_waits(monkeypatch)
    mine, theirs = uuid4(), uuid4()
    shared = await jobs.enqueue(
        "o",
        KIND,
        {
            "users": {"u2": {"m": "b"}},
            "memories": {"ns": {"u1": {str(mine): "u1's text"}, "u2": {str(theirs): "u2's"}}},
        },
        namespace="ns",
    )
    alone = await jobs.enqueue(
        "o", KIND, {"memories": {"ns": {"u1": {str(uuid4()): "only u1's"}}}}, namespace="ns"
    )
    assert (await steps_pg.pg_residue("o", "user_id", "u1"))["pg:loom.jobs"] == 2

    assert await steps_pg.delete_pg_cell_jobs_by_user("o", "u1") == 2
    assert await _row("o", alone) is None
    assert (await _row("o", shared))["payload"] == {
        "users": {"u2": {"m": "b"}},
        "memories": {"ns": {"u2": {str(theirs): "u2's"}}},
    }
    assert await _memories("o", shared) == [("ns", theirs, "u2")]
    assert (await steps_pg.pg_residue("o", "user_id", "u1"))["pg:loom.jobs"] == 0


async def test_content_a_run_saves_again_during_the_wait_stays_indexed(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The scrubbed job stays claimable while the step waits: a run that saves the user's
    content again keeps its index row, which the census counts, and the step run again
    fences that run and scrubs it."""
    shared = await jobs.enqueue("o", KIND, {"users": {"u1": {"m": "a"}, "u2": {"m": "b"}}})
    runs: list[jobs.Job] = []

    async def claim_and_save(leases: list[float]) -> None:
        _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
        assert run.payload == {"users": {"u2": {"m": "b"}}}
        runs.append(await jobs.save(run, {"users": {"u1": {"m": "read again"}, "u2": {}}}))

    monkeypatch.setattr(pg, "wait_out", claim_and_save)
    await steps_pg.delete_pg_cell_jobs_by_user("o", "u1")
    assert await _users("o", shared) == ["u1", "u2"]
    assert (await steps_pg.pg_residue("o", "user_id", "u1"))["pg:loom.jobs"] == 1

    waits = _record_waits(monkeypatch)
    assert await steps_pg.delete_pg_cell_jobs_by_user("o", "u1") == 1
    assert (await _row("o", shared))["payload"] == {"users": {"u2": {}}}
    assert (await steps_pg.pg_residue("o", "user_id", "u1"))["pg:loom.jobs"] == 0
    (leases,) = waits
    assert len(leases) == 1 and leases[0] > 50
    with pytest.raises(jobs.JobLost):
        await jobs.complete(runs[0])


async def test_memories_a_run_saves_again_during_a_namespaces_erasure_stay_indexed(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    mid = uuid4()
    payload = {"memories": {"ns1": {"u1": {str(mid): "v"}}}}
    job_id = await jobs.enqueue("o", KIND, payload, namespace="ns2")

    async def claim_and_save(leases: list[float]) -> None:
        _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
        await jobs.save(run, payload)

    monkeypatch.setattr(pg, "wait_out", claim_and_save)
    assert await steps_pg.delete_pg_cell_jobs_by_namespace("o", "ns1") == 0
    assert await _memories("o", job_id) == [("ns1", mid, "u1")]
    assert (await steps_pg.pg_residue("o", "namespace", ["ns1"]))["pg:loom.jobs"] == 1


async def test_a_namespaces_erasure_deletes_its_jobs_and_scrubs_its_memories_elsewhere(
    dsn: str,
) -> None:
    gone, kept = uuid4(), uuid4()
    own = await jobs.enqueue("o", KIND, {"x": 1}, namespace="ns1")
    elsewhere = await jobs.enqueue(
        "o",
        KIND,
        {"memories": {"ns1": {"u1": {str(gone): "erased"}}, "ns2": {"u1": {str(kept): "stays"}}}},
        namespace="ns2",
    )
    assert await steps_pg.pg_holds_namespace("o", "ns1")
    assert (await steps_pg.pg_residue("o", "namespace", ["ns1"]))["pg:loom.jobs"] == 2

    assert await steps_pg.delete_pg_cell_jobs_by_namespace("o", "ns1") == 2
    assert await _row("o", own) is None
    assert (await _row("o", elsewhere))["payload"] == {
        "memories": {"ns2": {"u1": {str(kept): "stays"}}}
    }
    left = await pg.fetch("SELECT namespace FROM loom.job_memories WHERE job_id = $1", elsewhere)
    assert [r["namespace"] for r in left] == ["ns2"]
    assert (await steps_pg.pg_residue("o", "namespace", ["ns1"]))["pg:loom.jobs"] == 0
    assert not await steps_pg.pg_holds_namespace("o", "ns1")


async def test_a_redaction_scrubs_the_memory_from_the_jobs_naming_it(dsn: str) -> None:
    mid, other = uuid4(), uuid4()
    job_id = await jobs.enqueue(
        "o",
        KIND,
        {"memories": {"ns": {"u1": {str(mid).upper(): "secret", str(other): "fine"}}}},
        namespace="ns",
    )
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    elsewhere = await jobs.enqueue("o", KIND, {"memories": {"ns2": {"u1": {str(mid): "same"}}}})
    async with pg.transaction() as conn:
        leases = await jobs.scrub_memory(conn, "o", "ns", mid)
    assert len(leases) == 1 and leases[0] > 50
    row = await _row("o", job_id)
    assert row["payload"] == {"memories": {"ns": {"u1": {str(other): "fine"}}}}
    assert row["token"] == run.token + 1
    # Matched by namespace and id: the same id in another namespace is another memory.
    assert (await _row("o", elsewhere))["payload"] == {
        "memories": {"ns2": {"u1": {str(mid): "same"}}}
    }
    # The index row stays, so a retry of the redaction finds the job and waits out its run
    # again.
    async with pg.transaction() as conn:
        assert len(await jobs.scrub_memory(conn, "o", "ns", mid)) == 1


async def test_one_statement_scrubs_many_memories_from_every_job_naming_them(dsn: str) -> None:
    """The decision purge's scrub: every pair taken out of each job naming it, the job
    locked once and its token raised once, what it names besides kept."""
    a, b, kept = uuid4(), uuid4(), uuid4()
    both = await jobs.enqueue(
        "o",
        KIND,
        {
            "memories": {
                "ns": {"u1": {str(a): "one", str(kept): "fine"}, "u2": {str(b): "two"}},
                "ns2": {"u1": {str(a): "another namespace"}},
            }
        },
    )
    one = await jobs.enqueue("o", KIND, {"memories": {"ns": {"u3": {str(b): "three"}}}})
    untouched = await jobs.enqueue("o", KIND, {"memories": {"ns": {"u1": {str(kept): "x"}}}})
    tokens = {j: (await _row("o", j))["token"] for j in (both, one, untouched)}
    async with pg.transaction() as conn:
        leases = await jobs.scrub_memories(conn, "o", [("ns", a), ("ns", b)])
    assert leases == []  # no run holds either job
    assert (await _row("o", both))["payload"] == {
        "memories": {
            "ns": {"u1": {str(kept): "fine"}, "u2": {}},
            "ns2": {"u1": {str(a): "another namespace"}},
        }
    }
    assert (await _row("o", one))["payload"] == {"memories": {"ns": {"u3": {}}}}
    assert (await _row("o", untouched))["payload"] == {"memories": {"ns": {"u1": {str(kept): "x"}}}}
    for job, step in ((both, 1), (one, 1), (untouched, 0)):
        assert (await _row("o", job))["token"] == tokens[job] + step
    async with pg.transaction() as conn:
        assert await jobs.scrub_memories(conn, "o", []) == []


async def test_memory_redact_scrubs_the_memory_from_a_job_in_its_transaction(dsn: str) -> None:
    """`pg_memory.redact` scrubs the jobs too, and waits out their runs' leases."""
    now = datetime.now(UTC)
    value = "the badge pin is 4321"
    row = rows.build_first_version_row(
        {
            "org": "o",
            "namespace": "ns",
            "agent": "a",
            "user_id": "u1",
            "session_id": "-",
            "memory_key": "k",
            "memory_type": "semantic",
            "value": value,
            "confidence": 0.9,
            "content_sha256": hashlib.sha256(value.encode()).hexdigest(),
            "actor": "user:a",
            "source_class": "user",
            "version": rows.next_version(),
        },
        now=now,
    )
    await pg_memory.commit_versions([row], [{}], writer="human:test", rules={})
    mid = row["memory_id"]
    payload = {"memories": {"ns": {"u1": {mid: value}}}}
    job_id = await jobs.enqueue("o", KIND, payload, namespace="ns")
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    leases, _ = await pg_memory.redact(
        ("o", "ns", "a", "u1", "-", "k"),
        mid,
        int(row["version"]),
        when=now,
        reason_blob="",
        head=(mid, int(row["version"])),
    )
    assert any(left > 50 for left in leases)
    assert (await _row("o", job_id))["payload"] == {"memories": {"ns": {"u1": {}}}}
    with pytest.raises(jobs.JobLost):
        await jobs.complete(run)


async def test_a_save_indexes_the_users_and_memories_of_its_payload_again(dsn: str) -> None:
    mid = uuid4()
    job_id = await jobs.enqueue("o", KIND, {"users": {"u1": {}}})
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await jobs.save(run, {"users": {"u2": {}}, "memories": {"ns": {"u3": {str(mid): "v"}}}})
    assert await _users("o", job_id) == ["u2"]
    assert await _memories("o", job_id) == [("ns", mid, "u3")]
    # A memory saved under another user is indexed under that user.
    await jobs.save(run, {"memories": {"ns": {"u4": {str(mid): "v"}}}})
    assert await _users("o", job_id) == []
    assert await _memories("o", job_id) == [("ns", mid, "u4")]


async def test_the_sweep_deletes_a_kinds_jobs_finished_before_their_retention(dsn: str) -> None:
    old = await jobs.enqueue("o", KIND, {})
    cancelled = await jobs.enqueue("o", KIND, {})
    waiting = await jobs.enqueue("o", KIND, {}, delay_s=3600)
    _, runs = await jobs.claim(KIND, limit=2, lease_s=60)
    await jobs.fail(next(j for j in runs if j.id == old), "for good")
    assert await jobs.cancel("o", cancelled)  # its run may still send until its lease ends
    await pg.execute(
        "UPDATE loom.jobs SET finished_at = now() - interval '2 days', "
        "lease_until = now() - interval '2 days' WHERE id = $1",
        old,
    )
    await pg.execute(
        "UPDATE loom.jobs SET finished_at = now() - interval '2 days' WHERE id = $1", cancelled
    )
    assert await jobs.sweep(KIND, 86400, limit=10, states=("done",)) == (0, None)  # failed kept
    finished_old = (await _row("o", old))["finished_at"]
    assert await jobs.sweep(KIND, 86400, limit=10) == (1, finished_old)
    assert await _row("o", old) is None and await _row("o", waiting) is not None
    assert await _row("o", cancelled) is not None
    # The cancelled job's run may send until its lease ends; then it is deletable, and the
    # sweep from the cursor past it, a key larger than its own, finds nothing.
    assert await jobs.finished_age(KIND, 86400) == 0
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 day' WHERE id = $1", cancelled
    )
    assert await jobs.finished_age(KIND, 86400) > 0
    finished_cancelled = (await _row("o", cancelled))["finished_at"]
    past = finished_cancelled + timedelta(microseconds=1)
    assert await jobs.sweep(KIND, 86400, limit=10, after=past) == (0, None)
    assert await jobs.sweep(KIND, 86400, limit=10, after=finished_cancelled) == (
        1,
        finished_cancelled,
    )


async def test_the_enqueue_sweep_deletes_a_kinds_old_jobs_once_no_run_can_send(dsn: str) -> None:
    """A kind kept for a time after its enqueue: a job that never finished goes too, once no
    run of it can still send. Until then its row holds that run's lease, which an erasure
    waits out, and a running job's serial key."""
    retrying = await jobs.enqueue("o", KIND, {"users": {"u1": {}}})
    held = await jobs.enqueue("o", KIND, {}, serial_key="s")
    _, runs = await jobs.claim(KIND, limit=2, lease_s=60)
    await jobs.fail(next(j for j in runs if j.id == retrying), "transient", retry_after_s=3600)
    never_run = await jobs.enqueue("o", KIND, {"users": {"u1": {}}})
    behind = await jobs.enqueue("o", KIND, {}, serial_key="s")
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '2 days' WHERE id = ANY($1)",
        [retrying, held, never_run],
    )
    assert await jobs.sweep_enqueued(KIND, 86400, limit=10) == 1
    assert await _row("o", never_run) is None and await _users("o", never_run) == []
    # The job behind the running one of its key still waits.
    assert await jobs.claim(KIND, limit=1, lease_s=60) == (None, [])

    # The failed run stopped sending, and the running one's lease ended, a day ago.
    await pg.execute(
        "UPDATE loom.jobs SET fenced_until = now() - interval '1 day' WHERE id = $1", retrying
    )
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 day' WHERE id = $1", held
    )
    assert await jobs.sweep_enqueued(KIND, 86400, limit=10) == 2
    assert await _row("o", retrying) is None and await _row("o", held) is None
    assert await _row("o", behind) is not None
    # The run of a swept job writes nothing more.
    with pytest.raises(jobs.JobLost):
        await jobs.complete(next(j for j in runs if j.id == held))


@pytest.mark.parametrize("dropped_low", [False, True], ids=["dropped-high", "dropped-low"])
async def test_the_second_transaction_locks_the_fenced_jobs_in_id_order(
    dsn: str, dropped_low: bool
) -> None:
    """A fence or a redaction holding the first job, then taking the second, does not
    deadlock with the step: the step locks both in id order before it deletes either,
    whichever of the two the fence cancelled."""
    low, high = sorted([await jobs.enqueue("o", KIND, {}), await jobs.enqueue("o", KIND, {})])
    dropped, kept = (low, high) if dropped_low else (high, low)
    fenced = jobs.Fenced(dropped=[dropped], kept=[kept], leases=[])
    lock = "SELECT 1 FROM loom.jobs WHERE org = 'o' AND id = $1 FOR UPDATE"

    async def erase() -> int:
        async with pg.dedicated(session_class="long") as conn, conn.transaction():
            return await jobs.erase_fenced(conn, "o", fenced, user_id="u1")

    async with pg.transaction() as other:
        await other.execute(lock, low)
        erasing = asyncio.create_task(erase())
        pid = await other.fetchval("SELECT pg_backend_pid()")
        for _ in range(200):  # until the step waits on the first job
            if await pg.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))", pid
            ):
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError("the step does not wait on the first job's lock")
        await other.execute("SET LOCAL lock_timeout = '5s'")
        await other.execute(lock, high)  # the step holds neither yet
    assert await erasing == 1
    assert await _row("o", dropped) is None and await _row("o", kept) is not None


async def test_an_orgs_deletion_walks_its_jobs_in_batches(dsn: str) -> None:
    for n in range(3):
        await jobs.enqueue(
            "gone", KIND, {"users": {f"u{n}": {}}, "memories": {"ns": {"u": {str(uuid4()): "v"}}}}
        )
    kept = await jobs.enqueue("stays", KIND, {"users": {"u0": {}}})
    tables = ("loom.jobs", "loom.job_users", "loom.job_memories")
    for batch in [b for b in org_scope.PG_ORG_BATCHES if b.table in tables]:
        after = None
        while True:
            async with pg.transaction() as conn:
                _, _, after = await org_scope.delete_pg_batch(conn, "gone", batch, after, 2)
            if after is None:
                break
    assert not set(tables) & set(await org_scope.pg_counts("gone"))
    assert await _users("stays", kept) == ["u0"]


async def test_a_spread_claim_gives_each_org_an_equal_share_in_one_statement(dsn: str) -> None:
    for org in ("a", "b", "c"):
        for _ in range(4):
            await jobs.enqueue(org, KIND, {})
    last, taken = await jobs.claim_spread(KIND, limit=6, lease_s=60)
    assert last == "c" and sorted(j.org for j in taken) == ["a", "a", "b", "b", "c", "c"]
    for job in taken:
        row = await _row(job.org, job.id)
        assert (row["state"], row["attempts"], row["token"]) == ("running", 1, job.token)
        assert job.token == 1 and job.attempts == 1
    # Past the last org none follows: the claim starts again from the first.
    last, again = await jobs.claim_spread(KIND, limit=6, lease_s=60, after="c")
    assert last == "c" and len(again) == 6 and not {j.id for j in again} & {j.id for j in taken}
    assert await jobs.claim_spread(KIND, limit=6, lease_s=60, after="c") == (None, [])
    # An org alone takes the whole limit.
    for _ in range(5):
        await jobs.enqueue("solo", KIND, {})
    last, alone = await jobs.claim_spread(KIND, limit=4, lease_s=60)
    assert last == "solo" and len(alone) == 4


async def test_a_spread_claim_takes_no_more_than_its_limit(dsn: str) -> None:
    """Shares that do not divide the limit add up to it: the first orgs walked take one
    more."""
    for org in ("a", "b", "c"):
        for _ in range(3):
            await jobs.enqueue(org, KIND, {})
    last, taken = await jobs.claim_spread(KIND, limit=4, lease_s=60)
    assert last == "c" and sorted(j.org for j in taken) == ["a", "a", "b", "c"]
    last, taken = await jobs.claim_spread(KIND, limit=2, lease_s=60, after="a")
    assert last == "c" and sorted(j.org for j in taken) == ["b", "c"]


async def test_a_spread_claim_starts_past_its_cursor_and_leaves_out_refused_and_deleted_orgs(
    dsn: str,
) -> None:
    for org in ("a", "b", "c", "d"):
        await jobs.enqueue(org, KIND, {})
    await pg.execute("INSERT INTO loom.orgs (org, state, change_seq) VALUES ('d', 'deleted', 1)")
    last, taken = await jobs.claim_spread(KIND, limit=1, lease_s=60, after="a")
    assert last == "b" and [j.org for j in taken] == ["b"]
    last, taken = await jobs.claim_spread(KIND, limit=5, lease_s=60, after="b", refused=["c"])
    # Past b only c and d hold a job, refused and deleted: the walk wraps to a.
    assert last == "a" and [j.org for j in taken] == ["a"]


async def test_a_spread_claim_skips_a_held_job_and_a_job_with_a_serial_key(dsn: str) -> None:
    held = await jobs.enqueue("a", KIND, {})
    free = await jobs.enqueue("a", KIND, {})
    await jobs.enqueue("a", KIND, {}, serial_key="s")
    async with pg.transaction() as other:
        await other.execute("SELECT 1 FROM loom.jobs WHERE org = 'a' AND id = $1 FOR UPDATE", held)
        last, taken = await jobs.claim_spread(KIND, limit=5, lease_s=60)
    assert last == "a" and [j.id for j in taken] == [free]
    # The walk still names the org whose every due job another claimer holds.
    async with pg.transaction() as other:
        await other.execute("SELECT 1 FROM loom.jobs WHERE org = 'a' AND id = $1 FOR UPDATE", held)
        assert await jobs.claim_spread(KIND, limit=5, lease_s=60) == ("a", [])


async def test_a_batch_ends_every_job_it_holds_and_leaves_a_fenced_one(dsn: str) -> None:
    for _ in range(3):
        await jobs.enqueue("o", KIND, {})
    _, batch = await jobs.claim_spread(KIND, limit=3, lease_s=60)
    fenced = batch[0]
    assert await jobs.cancel("o", fenced.id)  # a namespace fence raised its token
    assert await jobs.complete_many(batch) == 2
    assert (await _row("o", fenced.id))["state"] == "cancelled"
    assert {(await _row("o", j.id))["state"] for j in batch[1:]} == {"done"}

    for _ in range(2):
        await jobs.enqueue("o", KIND, {})
    _, batch = await jobs.claim_spread(KIND, limit=2, lease_s=60)
    assert await jobs.cancel("o", batch[1].id)
    assert await jobs.fail_many(batch, "refused", [3600.0, 0.0]) == 1
    row = await _row("o", batch[0].id)
    assert (row["state"], row["last_error"]) == ("ready", "refused")
    assert await pg.fetchval(
        "SELECT lease_until > now() + interval '50 minutes' FROM loom.jobs WHERE id = $1",
        batch[0].id,
    )
    assert (await _row("o", batch[1].id))["state"] == "cancelled"
    assert await jobs.complete_many([]) == 0 and await jobs.fail_many([], "x", []) == 0


async def test_the_backlog_counts_due_jobs_up_to_its_cap(dsn: str) -> None:
    assert await jobs.backlog([KIND], 10) == (0, None)
    for _ in range(4):
        await jobs.enqueue("o", KIND, {})
    _, (done,) = await jobs.claim_spread(KIND, limit=1, lease_s=60)
    await jobs.complete(done)
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '1 hour' WHERE kind = $1", KIND
    )
    pending, oldest = await jobs.backlog([KIND, "other"], 10)
    assert pending == 3 and oldest is not None and oldest >= 3600
    assert (await jobs.backlog([KIND], 2))[0] == 3  # past the cap: the count stopped


async def test_the_backlog_age_reaches_a_late_orgs_job_past_the_cap(dsn: str) -> None:
    """The count stops at the cap within the first org; the age still reads the queue of
    every org, so a stuck job behind them shows."""
    for _ in range(5):
        await jobs.enqueue("a", KIND, {})
    stuck = await jobs.enqueue("z", KIND, {})
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '2 hours' WHERE id = $1", stuck
    )
    pending, oldest = await jobs.backlog([KIND], 2)
    assert pending == 3 and oldest is not None and oldest >= 7200
