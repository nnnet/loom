"""What the queues moving onto `loom.jobs` share, against Postgres on a database of the
test's own (LOOM_PG_DSN): jobs of given ids, one at a time or many in one statement, the
copy of a moved queue's rows, the identity columns and the summary, the claim's org skip
scan, `claim_keys`, `claim_ids`, `withdraw`, an erasure's batched first phase over
finished jobs and its reach into the identity columns, and the kind-predicated indexes
(server/core/jobs.py, schemas/pg_migrations/052_jobs_identity.sql)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest

from server.core import jobs, pg
from server.erasure.store import steps_pg
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

WEBHOOK = "webhook"  # a kind `jobs_due_by_key` holds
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


async def _lease_passed(job_id: UUID) -> None:
    """The job due now: a ready job's due time or a running job's lease, set in the past."""
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 second' WHERE id = $1", job_id
    )


def _nodes(plan: Any) -> list[dict[str, Any]]:
    """Every node of an EXPLAIN (FORMAT JSON) plan."""
    found, todo = [], [plan[0]["Plan"]]
    while todo:
        node = todo.pop()
        found.append(node)
        todo.extend(node.get("Plans", []))
    return found


async def _explain(sql: str, *args: Any, options: str = "FORMAT JSON") -> Any:
    """The plan of `sql` with `args`, run (ANALYZE) in a transaction rolled back."""
    async with pg.dedicated(session_class="long") as conn:
        tx = conn.transaction()
        await tx.start()
        try:
            plan = await conn.fetchval(f"EXPLAIN ({options}) {sql}", *args)
        finally:
            await tx.rollback()
    return json.loads(plan) if isinstance(plan, str) else plan


def _literal(value: Any) -> str:
    """`value` as SQL text, for an EXECUTE, which takes no bound parameters."""
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, list):
        return f"ARRAY[{', '.join(map(_literal, value))}]" if value else "'{}'"
    if isinstance(value, datetime):
        return f"'{value.isoformat()}'"
    return str(value)


async def _generic_index(sql: str, types: str, *args: Any) -> set[str]:
    """The indexes the generic plan of `sql` reads: the plan Postgres keeps for a statement
    once it stops planning per call, where a bound kind proves no partial index."""
    async with pg.dedicated(session_class="long") as conn:
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        await conn.execute("SET enable_seqscan = off")
        await conn.execute(f"PREPARE probe({types}) AS {sql}")
        try:
            values = ", ".join(map(_literal, args))
            plan = await conn.fetchval(f"EXPLAIN (FORMAT JSON) EXECUTE probe({values})")
        finally:
            await conn.execute("DEALLOCATE probe")
            await conn.execute("RESET ALL")
    plan = json.loads(plan) if isinstance(plan, str) else plan
    return {n["Index Name"] for n in _nodes(plan) if "Index Name" in n}


async def test_a_job_of_a_given_id_is_enqueued_once_and_its_id_returned_both_times(
    dsn: str,
) -> None:
    job_id = uuid4()
    first = await jobs.enqueue(
        "o",
        KIND,
        {"users": {"u1": {"m": 1}}},
        job_id=job_id,
        agent="a",
        user_id="u1",
        session_id="s",
        summary={"n": 1},
    )
    again = await jobs.enqueue("o", KIND, {"users": {"u2": {}}}, job_id=job_id, summary={"n": 2})
    assert first == again == job_id
    row = await _row("o", job_id)
    assert (row["payload"], row["summary"]) == ({"users": {"u1": {"m": 1}}}, {"n": 1})
    assert (row["agent"], row["user_id"], row["session_id"]) == ("a", "u1", "s")
    assert await _users("o", job_id) == ["u1"]
    # A job of no identity keeps '-', as an instance transfer does.
    plain = await _row("o", await jobs.enqueue("o", KIND, {}))
    assert (plain["agent"], plain["user_id"], plain["session_id"], plain["summary"]) == (
        "-",
        "-",
        "-",
        {},
    )


class _Counting:
    """A transaction's connection that counts the statements sent through it."""

    def __init__(self, conn: Any) -> None:
        self.conn, self.sent = conn, 0

    async def fetchval(self, *args: Any) -> Any:
        self.sent += 1
        return await self.conn.fetchval(*args)


async def test_enqueue_many_inserts_jobs_with_their_index_rows_in_one_statement(dsn: str) -> None:
    mids = [uuid4() for _ in range(3)]
    new = [
        jobs.NewJob(
            "o",
            uuid4(),
            KIND,
            {
                "event": n,
                "users": {f"u{n}": {"key": f"k{n}"}},
                "memories": {"ns": {f"u{n}": {str(mids[n]): "v"}}},
            },
            namespace="ns",
            user_id=f"u{n}",
            summary={"delivery": {"attempts": 0}},
        )
        for n in range(3)
    ]
    async with pg.transaction() as conn:
        counting = _Counting(conn)
        assert await jobs.enqueue_many(new, conn=counting) == 3
    assert counting.sent == 1
    for n, job in enumerate(new):
        row = await _row("o", job.id)
        assert row["summary"] == {"delivery": {"attempts": 0}} and row["user_id"] == f"u{n}"
        assert await _users("o", job.id) == [f"u{n}"]
        assert await _memories("o", job.id) == [("ns", mids[n], f"u{n}")]
    # A repeat inserts nothing and changes nothing; a new id in the same call lands.
    changed = jobs.NewJob("o", new[0].id, KIND, {"event": "other"}, summary={"x": 1})
    extra = jobs.NewJob("o", uuid4(), KIND, {"event": 9})
    assert await jobs.enqueue_many([*new, changed, extra]) == 1
    assert (await _row("o", new[0].id))["payload"]["event"] == 0
    assert await jobs.enqueue_many([]) == 0


async def test_copy_carries_rows_at_their_state_and_times_and_replaces_none(dsn: str) -> None:
    """Three rows of one serial key, two of them claimed by a pass of the build before, are
    carried ready, so `jobs_serial` refuses none; two dead ones are carried failed. A row
    whose id Postgres holds is left as it is, and one whose identity Postgres cannot store
    is skipped and counted, so the page still lands."""
    now = datetime.now(UTC)
    hook = [
        jobs.NewJob("o", uuid4(), WEBHOOK, {"n": n}, fair_key="h", serial_key="h") for n in range(3)
    ]
    dead = [
        jobs.NewJob("o", uuid4(), WEBHOOK, {"n": n}, summary={"delivery": {"attempts": 60}})
        for n in (3, 4)
    ]
    rows = [
        jobs.Carried(job, "ready", due_at=now, created_at=now - timedelta(minutes=10 - n))
        for n, job in enumerate(hook)
    ] + [
        jobs.Carried(job, "failed", created_at=now - timedelta(days=1), last_error="dead")
        for job in dead
    ]
    unstorable = jobs.NewJob("o", uuid4(), WEBHOOK, {}, user_id="u\x00", fair_key="x")
    async with pg.transaction() as conn:
        assert await jobs.copy(conn, [*rows, jobs.Carried(unstorable, "ready")]) == (5, 1)
    assert await _row("o", unstorable.id) is None
    for n, job in enumerate(hook):
        row = await _row("o", job.id)
        assert (row["state"], row["attempts"], row["finished_at"]) == ("ready", 0, None)
        assert row["created_at"] == now - timedelta(minutes=10 - n)
    for job in dead:
        row = await _row("o", job.id)
        assert (row["state"], row["last_error"]) == ("failed", "dead")
        assert row["summary"] == {"delivery": {"attempts": 60}} and row["finished_at"]
    # Copied again, as a resumed or repeated page would be: nothing is replaced.
    again = [jobs.Carried(dataclasses.replace(hook[0], payload={"n": "new"}), "failed")]
    async with pg.transaction() as conn:
        assert await jobs.copy(conn, again) == (0, 0)
    assert (await _row("o", hook[0].id))["payload"] == {"n": 0}
    # The serial key's oldest runs, alone.
    taken = await jobs.claim_keys(WEBHOOK, [("o", "h")], limit=5, lease_s=60)
    assert [j.id for j in taken] == [hook[0].id]


async def test_a_save_replaces_the_summary_under_its_token(dsn: str) -> None:
    job_id = await jobs.enqueue("o", KIND, {"users": {"u1": {}}}, summary={"spent": 0})
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    assert run.summary == {"spent": 0} and run.user_id == "-"
    saved = await jobs.save(run, {"users": {"u1": {}}}, summary={"spent": 1})
    assert saved.summary == {"spent": 1}
    assert (await _row("o", job_id))["summary"] == {"spent": 1}
    # A save without one keeps it.
    await jobs.save(run, {"users": {"u1": {"m": 2}}})
    assert (await _row("o", job_id))["summary"] == {"spent": 1}
    await _lease_passed(job_id)
    _, (again,) = await jobs.claim(KIND, limit=1, lease_s=60)
    with pytest.raises(jobs.JobLost):
        await jobs.save(run, {}, summary={"spent": 9})
    assert again.summary == {"spent": 1}


async def test_a_claim_passes_a_refused_orgs_backlog_with_one_probe(dsn: str) -> None:
    """A refused org holding 10,000 due jobs between two served orgs costs the claim one
    `jobs_due` entry, not a read of each of its jobs. A deleted org is never claimed, and
    the served orgs take turns."""
    for org in ("a", "c", "z", "gone"):
        await jobs.enqueue(org, KIND, {})
        await jobs.enqueue(org, KIND, {})
    await pg.execute(
        "INSERT INTO loom.jobs (org, id, kind) "
        "SELECT 'm', gen_random_uuid(), $1 FROM generate_series(1, 10000)",
        KIND,
    )
    await pg.execute("INSERT INTO loom.orgs (org, state, change_seq) VALUES ('gone', 'deleted', 1)")
    await pg.execute("ANALYZE loom.jobs")
    found, taken = await jobs.claim(KIND, limit=1, lease_s=60, after="c", refused=["m"])
    assert found == "z" and len(taken) == 1
    plan = await _explain(jobs._NEXT_ORG, KIND, ["m"], "c", options="ANALYZE, BUFFERS, FORMAT JSON")
    read = sum(
        (n["Actual Rows"] + n.get("Rows Removed by Filter", 0)) * n["Actual Loops"]
        for n in _nodes(plan)
        if n.get("Relation Name") == "jobs"
    )
    assert read <= 10, read
    top = plan[0]["Plan"]
    assert top["Shared Hit Blocks"] + top["Shared Read Blocks"] < 100
    served = []
    after = None
    for _ in range(4):
        after, taken = await jobs.claim(KIND, limit=1, lease_s=60, after=after, refused=["m"])
        served.append(after)
    # The deleted org and the refused one are passed over.
    assert served == ["a", "c", "z", "a"]


async def test_claim_keys_takes_the_named_keys_oldest_heads_one_a_serial_key(dsn: str) -> None:
    async def event(org: str, hook: str, minutes_ago: float) -> UUID:
        job_id = await jobs.enqueue(org, WEBHOOK, {}, fair_key=hook, serial_key=hook)
        await pg.execute(
            "UPDATE loom.jobs SET created_at = now() - make_interval(mins => $2) WHERE id = $1",
            job_id,
            float(minutes_ago),
        )
        return job_id

    heads = {f"h{n}": await event("o", f"h{n}", 100 - n) for n in range(50)}
    for n in range(50):
        await event("o", f"h{n}", 10)  # each key's second, never a head
    unnamed = await event("o", "other", 500)
    refused = await event("off", "h0", 900)
    taken = await jobs.claim_keys(
        WEBHOOK,
        [("o", f"h{n}") for n in range(50)] + [("off", "h0")],
        limit=5,
        lease_s=60,
        refused=["off"],
    )
    # The five oldest heads, one a key, among the 50 keys named.
    assert {j.id for j in taken} == {heads[f"h{n}"] for n in range(5)}
    assert unnamed not in {j.id for j in taken} and refused not in {j.id for j in taken}
    # A key whose serial key runs a job under a live lease is left out.
    again = await jobs.claim_keys(WEBHOOK, [("o", "h0"), ("o", "h5")], limit=5, lease_s=60)
    assert [j.id for j in again] == [heads["h5"]]
    # Its plan probes `jobs_due_by_key` once a named key.
    keys = [("o", f"h{n}") for n in range(10, 30)]
    plan = await _explain(
        jobs._PICK_KEYS,
        WEBHOOK,
        [k[0] for k in keys],
        [k[1] for k in keys],
        [],
        5,
        options="ANALYZE, FORMAT JSON",
    )
    probes = [n for n in _nodes(plan) if n.get("Index Name") == "jobs_due_by_key"]
    assert len(probes) == 1 and probes[0]["Actual Loops"] == len(keys)


async def test_claim_keys_sends_a_retried_job_first_once_due(dsn: str) -> None:
    """Within a key, due jobs go by when they were enqueued: a job retried after later ones
    were enqueued goes first once due, and while it waits it holds back none."""
    first = await jobs.enqueue("o", WEBHOOK, {}, fair_key="h", serial_key="h")
    (run,) = await jobs.claim_keys(WEBHOOK, [("o", "h")], limit=1, lease_s=60)
    second = await jobs.enqueue("o", WEBHOOK, {}, fair_key="h", serial_key="h")
    await jobs.fail(run, "503", retry_after_s=3600)
    (now,) = await jobs.claim_keys(WEBHOOK, [("o", "h")], limit=1, lease_s=60)
    assert now.id == second
    await jobs.complete(now)
    await _lease_passed(first)
    third = await jobs.enqueue("o", WEBHOOK, {}, fair_key="h", serial_key="h")
    (retried,) = await jobs.claim_keys(WEBHOOK, [("o", "h")], limit=1, lease_s=60)
    assert retried.id == first and third != first


async def test_claim_keys_takes_a_running_job_again_once_its_lease_passed(dsn: str) -> None:
    """A pass that crashed, or left a job to its lease end, does not hold its key back for
    good: once the lease passes, the key's running job is taken again in place, even when
    an older job of the key fell due meanwhile."""
    older = await jobs.enqueue("o", WEBHOOK, {}, fair_key="h", serial_key="h", delay_s=3600)
    running = await jobs.enqueue("o", WEBHOOK, {}, fair_key="h", serial_key="h")
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '1 hour' WHERE id = $1", older
    )
    (run,) = await jobs.claim_keys(WEBHOOK, [("o", "h")], limit=1, lease_s=60)
    assert run.id == running
    assert await jobs.claim_keys(WEBHOOK, [("o", "h")], limit=1, lease_s=60) == []
    await _lease_passed(older)
    await _lease_passed(running)
    (again,) = await jobs.claim_keys(WEBHOOK, [("o", "h")], limit=1, lease_s=60)
    assert (again.id, again.attempts, again.token) == (running, 2, run.token + 1)
    await jobs.complete(again)
    (then,) = await jobs.claim_keys(WEBHOOK, [("o", "h")], limit=1, lease_s=60)
    assert then.id == older


async def test_two_key_claims_straddling_a_due_time_take_one_job_of_the_key(dsn: str) -> None:
    """Each claim reads a key's head at its own `now()`. One that starts once an older
    retried job fell due picks that job while another claim's take of a later job of the key
    is not committed yet; the key's advisory lock leaves the key to that claim, so the
    second neither waits on it nor meets `jobs_serial`."""
    retried = await jobs.enqueue("o", WEBHOOK, {}, fair_key="h", serial_key="h", delay_s=3600)
    later = await jobs.enqueue("o", WEBHOOK, {}, fair_key="h", serial_key="h")
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '1 hour' WHERE id = $1", retried
    )
    async with pg.transaction() as first:
        picks = await first.fetch(jobs._PICK_KEYS, WEBHOOK, ["o"], ["h"], [], 1)
        (taken,) = await jobs._take(first, WEBHOOK, picks, 60, time.monotonic())
        assert taken.id == later
        await _lease_passed(retried)
        claim = jobs.claim_keys(WEBHOOK, [("o", "h")], limit=1, lease_s=60)
        assert await asyncio.wait_for(claim, 10) == []
    assert (await _row("o", retried))["state"] == "ready"
    assert (await _row("o", later))["state"] == "running"


async def test_claim_ids_skips_a_job_another_claim_holds(dsn: str) -> None:
    held_id, free_id, later_id = [
        await jobs.enqueue("o", KIND, {}, delay_s=d) for d in (0, 0, 3600)
    ]
    async with pg.transaction() as conn:
        await conn.execute("SELECT 1 FROM loom.jobs WHERE id = $1 FOR UPDATE", held_id)
        taken = await jobs.claim_ids("o", KIND, [held_id, free_id, later_id], lease_s=60)
    assert [j.id for j in taken] == [free_id]
    # A job a claim took is not due again until its lease passes.
    assert await jobs.claim_ids("o", KIND, [free_id], lease_s=60) == []
    assert [j.id for j in await jobs.claim_ids("o", KIND, [held_id], lease_s=60)] == [held_id]


async def test_withdraw_deletes_an_unstarted_job_and_cancels_a_running_one(dsn: str) -> None:
    running = await jobs.enqueue("o", KIND, {"users": {"w": {}}})
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    unstarted = await jobs.enqueue("o", KIND, {"users": {"w": {}}}, delay_s=20)
    retrying = await jobs.enqueue("o", KIND, {})
    _, (retry,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await jobs.fail(retry, "transient", retry_after_s=60)
    done = await jobs.enqueue("o", KIND, {})
    _, (finish,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await jobs.complete(finish)
    ids = [running, unstarted, retrying, done]
    assert await jobs.withdraw("o", KIND, ids) == 3
    assert await _row("o", unstarted) is None and await _users("o", unstarted) == []
    row = await _row("o", running)
    assert row["state"] == "cancelled" and row["lease_until"] > datetime.now(UTC) + timedelta(
        seconds=50
    )
    assert (await _row("o", retrying))["state"] == "cancelled"
    assert (await _row("o", done))["state"] == "done"
    with pytest.raises(jobs.JobLost):
        await jobs.complete(run)
    # The cancelled jobs' rows stay while their runs may still send, then the sweep takes
    # them.
    assert await jobs.sweep(KIND, 0, limit=10, states=("cancelled",)) == 0
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 day' WHERE state = 'cancelled'"
    )
    assert await jobs.sweep(KIND, 0, limit=10, states=("cancelled",)) == 2


async def _waiting(count: int) -> None:
    """Until `count` statements of this database wait on a lock."""
    for _ in range(200):
        waiting = await pg.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
            "AND cardinality(pg_blocking_pids(pid)) > 0"
        )
        if waiting >= count:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"fewer than {count} statements wait on a lock")


async def test_a_withdraw_and_a_users_erasure_never_deadlock(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A withdraw locks its jobs in id order, as the erasure's fence does: it holds the
    lower job and waits on the higher one another transaction holds, the fence waits on the
    lower one, and once the holder ends both finish."""
    low, high = UUID(int=1), UUID(int=2)
    await jobs.enqueue("o", KIND, {}, job_id=low, user_id="u1")
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    assert run.id == low
    await jobs.enqueue("o", KIND, {}, job_id=high, user_id="u1", delay_s=3600)
    monkeypatch.setattr(pg, "wait_out", lambda leases: asyncio.sleep(0))
    async with pg.transaction() as holder:
        await holder.execute("SELECT 1 FROM loom.jobs WHERE id = $1 FOR UPDATE", high)
        withdraw = asyncio.create_task(jobs.withdraw("o", KIND, [low, high]))
        await _waiting(1)
        erase = asyncio.create_task(steps_pg.delete_pg_cell_jobs_by_user("o", "u1"))
        await _waiting(2)
    assert await asyncio.wait_for(withdraw, 10) == 2
    assert await asyncio.wait_for(erase, 10) == 1
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs") == 0


async def test_a_users_erasure_reaches_the_jobs_written_under_their_identity(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A job written under a user names that user in `users`, though it carries none of the
    user's content and through each save, so the user's erasure drops it; one that names
    another user too is scrubbed and keeps none of the erased user's identity."""
    alone = await jobs.enqueue("o", KIND, {"step": 1}, user_id="u1", session_id="s1")
    shared = await jobs.enqueue(
        "o", KIND, {"users": {"u2": {"m": "c"}}}, agent="a", user_id="u1", session_id="s1"
    )
    other = await jobs.enqueue("o", KIND, {"users": {"u1": {"m": "d"}}}, user_id="u2")
    _, taken = await jobs.claim(KIND, limit=3, lease_s=60)
    await jobs.save(next(j for j in taken if j.id == alone), {"step": 2})
    assert await _users("o", alone) == ["u1"]
    monkeypatch.setattr(pg, "wait_out", lambda leases: asyncio.sleep(0))
    await steps_pg.delete_pg_cell_jobs_by_user("o", "u1")
    assert await _row("o", alone) is None
    row = await _row("o", shared)
    assert (row["agent"], row["user_id"], row["session_id"]) == ("a", "-", "-")
    assert row["payload"] == {"users": {"u2": {"m": "c"}}}
    row = await _row("o", other)
    assert (row["user_id"], row["payload"]) == ("u2", {"users": {"u2": {}}})
    assert (await steps_pg.pg_residue("o", "user_id", "u1"))["pg:loom.jobs"] == 0


async def _done_jobs(org: str, namespace: str, count: int) -> None:
    await pg.execute(
        "INSERT INTO loom.jobs (org, id, kind, namespace, state, lease_until, finished_at) "
        "SELECT $1, gen_random_uuid(), 'extraction', $2, 'done', now() - interval '1 day', "
        "now() - interval '1 day' FROM generate_series(1, $3)",
        org,
        namespace,
        count,
    )


async def test_an_erasure_deletes_quiet_finished_jobs_in_batches_before_its_fence(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """5,000 quiet done jobs go in batches of 1,000; the fence then locks the 3 open jobs
    and the one finished inside the insert bound, whose run may still send."""
    await _done_jobs("o", "ns", 5000)
    for _ in range(3):
        await jobs.enqueue("o", KIND, {}, namespace="ns", delay_s=3600)
    recent = await jobs.enqueue("o", KIND, {}, namespace="ns")
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await jobs.complete(run)
    assert run.id == recent
    sent: list[int] = []
    fenced: list[jobs.Fenced] = []
    fetchval, fence = pg.fetchval, jobs.fence_namespaces

    async def counted(sql: str, *args: Any) -> Any:
        if sql == jobs._ERASE_FINISHED_NAMESPACES:
            sent.append(int(await fetchval(sql, *args)))
            return sent[-1]
        return await fetchval(sql, *args)

    async def recorded(conn: Any, org: str, namespaces: Any) -> jobs.Fenced:
        fenced.append(await fence(conn, org, namespaces))
        return fenced[-1]

    monkeypatch.setattr(pg, "fetchval", counted)
    monkeypatch.setattr(jobs, "fence_namespaces", recorded)
    monkeypatch.setattr(pg, "wait_out", lambda leases: asyncio.sleep(0))
    assert await steps_pg.delete_pg_cell_jobs_by_namespace("o", "ns") == 5004
    assert sent == [1000, 1000, 1000, 1000, 1000, 0]
    (fence_result,) = fenced
    assert len(fence_result.dropped) == 4 and recent in fence_result.dropped
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs") == 0


async def test_a_users_shared_job_and_a_held_one_are_left_to_the_fence(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The first phase deletes the user's finished job alone; one shared with another user
    is the fence's to scrub, and one another transaction holds is skipped, then fenced."""
    alone = await jobs.enqueue("o", KIND, {"users": {"u1": {"m": "a"}}})
    shared = await jobs.enqueue("o", KIND, {"users": {"u1": {"m": "b"}, "u2": {"m": "c"}}})
    held = await jobs.enqueue("o", KIND, {"users": {"u1": {"m": "d"}}})
    await pg.execute(
        "UPDATE loom.jobs SET state = 'done', lease_until = now() - interval '1 day', "
        "finished_at = now() - interval '1 day'"
    )
    first: list[int] = []
    fenced: list[jobs.Fenced] = []
    erase, fence = jobs.erase_finished, jobs.fence_user

    async def counted(*args: Any, **kwargs: Any) -> int:
        first.append(await erase(*args, **kwargs))
        return first[-1]

    async def recorded(conn: Any, org: str, user_id: str) -> jobs.Fenced:
        fenced.append(await fence(conn, org, user_id))
        return fenced[-1]

    monkeypatch.setattr(jobs, "erase_finished", counted)
    monkeypatch.setattr(jobs, "fence_user", recorded)
    monkeypatch.setattr(pg, "wait_out", lambda leases: asyncio.sleep(0))
    async with pg.transaction() as other:
        await other.execute("SELECT 1 FROM loom.jobs WHERE id = $1 FOR UPDATE", held)
        step = asyncio.create_task(steps_pg.delete_pg_cell_jobs_by_user("o", "u1"))
        pid = await other.fetchval("SELECT pg_backend_pid()")
        for _ in range(200):  # until the fence waits on the held job
            if await pg.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))", pid
            ):
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError("the fence does not wait on the held job")
    assert await step == 3  # the job alone, the held one, and the shared one's index row
    assert first == [1] and await _row("o", alone) is None
    (fence_result,) = fenced
    assert (fence_result.dropped, fence_result.kept) == ([held], [shared])
    assert await _row("o", held) is None
    assert (await _row("o", shared))["payload"] == {"users": {"u2": {"m": "c"}}}
    assert (await steps_pg.pg_residue("o", "user_id", "u1"))["pg:loom.jobs"] == 0


async def test_each_kind_writes_only_the_indexes_that_read_it(dsn: str) -> None:
    """An intent (`projection_repair`) row is in none of the extraction and webhook indexes,
    and an extraction row is in each of its own: a row has an entry in a partial index
    exactly when it meets the index's predicate."""
    intent = await jobs.enqueue("o", "projection_repair", {"users": {"w": {}}}, delay_s=20)
    request = await jobs.enqueue("o", "extraction", {}, namespace="ns", user_id="u")

    async def indexes(job_id: UUID) -> set[str]:
        rows = await pg.fetch(
            "SELECT c.relname, pg_get_expr(i.indpred, i.indrelid) AS pred FROM pg_index i "
            "JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = 'loom.jobs'::regclass"
        )
        found = set()
        for r in rows:
            pred = r["pred"] or "true"
            sql = f"SELECT ({pred}) FROM loom.jobs WHERE org = 'o' AND id = $1"
            if await pg.fetchval(sql, job_id):
                found.add(r["relname"])
        return found

    kinds = {
        "jobs_repair_by_org",
        "jobs_open_identity",
        "jobs_by_session",
        "jobs_due_by_key",
        "jobs_open_by_age",
    }
    shared = {"jobs_pkey", "jobs_due", "jobs_created", "jobs_by_namespace_kind"}
    assert await indexes(intent) & kinds == {"jobs_repair_by_org"}
    assert await indexes(intent) >= shared
    assert await indexes(request) & kinds == kinds - {"jobs_repair_by_org"}
    assert "jobs_by_namespace" not in await indexes(request)  # replaced


async def test_each_kind_predicated_index_serves_a_read_that_repeats_its_predicate(
    dsn: str,
) -> None:
    """Under a generic plan a bound kind proves no partial index, so a read repeats the
    predicate as literal SQL. `claim_keys`'s pick is the one such statement this module
    runs; the other reads are written here in the shape a kind's statement takes, to show
    each index can serve it, and each kind's own tests plan its real statement."""
    for n in range(200):
        await jobs.enqueue(
            "o", "extraction", {}, namespace="ns", user_id=f"u{n % 7}", session_id=f"s{n}"
        )
        await jobs.enqueue("o", WEBHOOK, {}, fair_key=f"h{n % 5}", serial_key=f"h{n % 5}")
        await jobs.enqueue("o", "projection_repair", {})
    await pg.execute("ANALYZE loom.jobs")
    assert "jobs_due_by_key" in await _generic_index(
        jobs._PICK_KEYS,
        "text, text[], text[], text[], integer",
        WEBHOOK,
        ["o"],
        ["h1"],
        [],
        5,
    )
    # The pending count every search reads.
    assert "jobs_open_identity" in await _generic_index(
        "SELECT count(*) FROM loom.jobs j WHERE j.org = $1 AND j.namespace = $2 "
        "AND j.user_id = $3 AND j.agent = $4 AND j.kind = 'extraction' "
        "AND j.state IN ('ready', 'running')",
        "text, text, text, text",
        "o",
        "ns",
        "u1",
        "-",
    )
    # A session's extraction jobs, for its erasure.
    assert "jobs_by_session" in await _generic_index(
        "SELECT j.id FROM loom.jobs j WHERE j.org = $1 AND j.namespace = $2 "
        "AND j.session_id = $3 AND j.kind = $4 AND j.kind = 'extraction'",
        "text, text, text, text",
        "o",
        "ns",
        "s1",
        "extraction",
    )
    # The deadlines, oldest open jobs first.
    assert "jobs_open_by_age" in await _generic_index(
        "SELECT j.id FROM loom.jobs j WHERE j.kind = $1 AND j.kind IN ('webhook', 'extraction') "
        "AND j.state IN ('ready', 'running') AND j.created_at < $2 ORDER BY j.created_at "
        "LIMIT 100",
        "text, timestamptz",
        WEBHOOK,
        datetime.now(UTC),
    )
    # The org's projection failures, newest first.
    assert "jobs_repair_by_org" in await _generic_index(
        "SELECT j.id FROM loom.jobs j WHERE j.org = $1 AND j.kind = 'projection_repair' "
        "ORDER BY j.created_at DESC LIMIT 50",
        "text",
        "o",
    )
    # A kind's status list in a namespace, newest first.
    assert "jobs_by_namespace_kind" in await _generic_index(
        "SELECT j.id FROM loom.jobs j WHERE j.org = $1 AND j.namespace = $2 AND j.kind = $3 "
        "ORDER BY j.created_at DESC LIMIT 50",
        "text, text, text",
        "o",
        "ns",
        "extraction",
    )
