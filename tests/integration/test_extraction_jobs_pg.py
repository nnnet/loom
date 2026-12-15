"""Deferred extraction under the Postgres authority (server/memory/app/extraction_queue.py,
server/memory/store/pg_extraction_jobs.py), on a database of the test's own (LOOM_PG_DSN):
a request is stored as a job, claimed by the worker's claim and read back at each state;
two claims at once never take one job; a replay whose job is taken mid-way stops and its
group goes on; an error backs off, then fails, and its owner retries it; a hold defers its
identity's other jobs; a request waiting too long is dropped with a record, its request
kept, at most 500 a pass, and one past the queue's TTL is deleted; a session's, a user's and
a namespace's erasure delete their jobs, which the residue counts, a session's waiting only
for what a run may still send, and a claimed job they fence before its turn never starts;
the refusal capture refuses a scope's requests; and the first boot copies the open
ClickHouse requests, whose two reads, and the refusal capture's twin, run against the
ClickHouse of the run (LOOM_CH_HOST)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from server.core import jobs, mode_steps, org_registry, pg
from server.core.ch import get_client
from server.core.errors import ValidationError
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import refusals as capture
from server.erasure.store import steps_pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.llm import customer
from server.memory.api.models_bulk import MemorySetFromMessagesInput, _Message
from server.memory.app import drops, extraction_boot, pending_evidence
from server.memory.app import extraction_queue as q
from server.memory.store import pg_extraction_jobs as pg_jobs
from server.memory.store import refusals as policy
from server.memory.workers import extraction_queue as worker
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

ORG, NS = "o", "n"
BOT = "sa:bot"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr("server.memory.app.provenance.writer_actor", lambda: BOT)
        try:
            yield target
        finally:
            await pg.close_pool()


def _input(**kw: Any) -> MemorySetFromMessagesInput:
    return MemorySetFromMessagesInput(
        **{
            "org": ORG,
            "namespace": NS,
            "agent": "a",
            "user_id": "u1",
            "session_id": "s1",
            "messages": [_Message(role="user", content="I moved to Lisbon last week")],
            "defer": True,
            **kw,
        }
    )


async def _enqueue(**kw: Any) -> str:
    return await q.enqueue(_input(**kw), scope=WHOLE_NAMESPACE)


async def _job(queue_id: str) -> dict[str, Any]:
    row = await pg.fetchrow("SELECT * FROM loom.jobs WHERE id = $1", UUID(queue_id))
    assert row is not None
    return dict(row)


async def _statuses() -> dict[str, str]:
    rows = await q.list_status(org=ORG, namespace=NS, scope=WHOLE_NAMESPACE)
    return {r["queue_id"]: r["status"] for r in rows}


async def _claim(limit: int = 10, lease_seconds: int = 60) -> list[dict[str, Any]]:
    """The worker's claim: every org of the test's database, none refused."""
    return await q.claim_batch(limit=limit, lease_seconds=lease_seconds, exclude_orgs=())


async def _age(queue_ids: list[str], age: str) -> None:
    await pg.execute(
        f"UPDATE loom.jobs SET created_at = now() - interval '{age}' WHERE id = ANY($1)",
        [UUID(i) for i in queue_ids],
    )


def _recorded_drops(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    recorded: list[Any] = []

    async def _write(items: list[Any], worker: str, reason: str, *, ch: Any) -> None:
        recorded.append((sorted(items), worker, reason))

    monkeypatch.setattr(drops, "write_drops", _write)
    return recorded


async def test_a_request_is_stored_as_a_job_and_reads_back_at_each_state(dsn: str) -> None:
    queue_id = await _enqueue()
    stored, messages, chars = q.payload_for(_input(), scope=WHOLE_NAMESPACE)
    job = await _job(queue_id)
    assert {k: job[k] for k in ("org", "kind", "namespace", "agent", "user_id", "session_id")} == {
        "org": ORG,
        "kind": "extraction",
        "namespace": NS,
        "agent": "a",
        "user_id": "u1",
        "session_id": "s1",
    }
    assert job["payload"] == q._job_payload(json.loads(stored), "u1")
    assert job["summary"] == {
        "message_count": messages,
        "content_chars": chars,
        "written": 0,
        "spent": 0,
        "enqueued_by": BOT,
    }
    assert (job["state"], job["fair_key"], job["last_error"]) == (
        "ready",
        json.dumps([NS, "u1", BOT], separators=(",", ":")),
        "",
    )
    assert await _statuses() == {queue_id: "pending"}
    assert await q.pending_count(org=ORG, namespace=NS, agent="a", user_id="u1") == 1
    assert await q.pending_count(org=ORG, namespace=NS, user_id="u2") == 0
    (batch,) = await pending_evidence.pending_batches(org=ORG, namespace=NS)
    assert json.loads(batch["payload"])["messages"][0]["content"] == "I moved to Lisbon last week"

    (row,) = await _claim()
    assert row["queue_id"] == queue_id and json.loads(row["payload"]) == json.loads(stored)
    assert row["enqueued_at"] == job["created_at"]
    assert q.rebuild_input(row) == _input(defer=False)
    assert await _statuses() == {queue_id: "running"}
    await q.mark_done(row, written=2)

    done = await _job(queue_id)
    assert done["state"] == "done" and done["payload"]["users"] == {"u1": {}}
    assert done["summary"]["written"] == 2
    owned = await q.list_own_status(
        org=ORG,
        namespace=NS,
        queue_ids=[queue_id, "q-none"],
        enqueued_by=BOT,
        scope=WHOLE_NAMESPACE,
    )
    assert [(r["status"], r["written"], r["last_error"]) for r in owned] == [("done", 2, "")]
    assert await q.pending_count(org=ORG, namespace=NS) == 0
    # The user's erasure still finds the job whose request was cleared.
    users = await pg.fetch("SELECT user_id FROM loom.job_users WHERE job_id = $1", done["id"])
    assert [u["user_id"] for u in users] == ["u1"]


async def test_a_name_postgres_cannot_store_reads_no_job(dsn: str) -> None:
    await _enqueue()
    assert await q.list_status(org=ORG, namespace="n\x00", scope=WHOLE_NAMESPACE) == []
    assert await q.list_status(org=ORG, namespace=NS, agent="\ud800", scope=WHOLE_NAMESPACE) == []
    assert await q.pending_count(org=ORG, namespace=NS, user_id="u\x00") == 0
    assert await pending_evidence.pending_batches(org=ORG, namespace="n\x00") == []
    with pytest.raises(ValidationError):
        await _enqueue(session_id="s\x00")


async def test_the_claim_serves_each_org_in_turn(dsn: str) -> None:
    ids = [await _enqueue(org=org) for org in ("a", "b", "a")]
    first = await _claim(limit=1)
    second = await _claim(limit=1)
    assert [r["org"] for r in first + second] in (["a", "b"], ["b", "a"])
    rest = await q.claim_batch(limit=5, lease_seconds=60, exclude_orgs=("a",))
    assert rest == []
    assert {r["queue_id"] for r in first + second} < set(ids)
    with pytest.raises(ValueError):
        await q.claim_batch(limit=1, lease_seconds=60, org_filter="a", exclude_orgs=())


async def test_two_claims_at_once_never_take_one_job(dsn: str) -> None:
    ids = {await _enqueue(user_id=f"u{n % 3}") for n in range(20)}
    first, second = await asyncio.gather(_claim(limit=15), _claim(limit=15))
    one = [r["queue_id"] for r in first]
    other = [r["queue_id"] for r in second]
    assert not set(one) & set(other)
    assert len(set(one)) == len(one) and len(set(other)) == len(other)
    assert set(one) | set(other) <= ids
    rest = await _claim(limit=20)
    assert {r["queue_id"] for r in rest} == ids - set(one) - set(other)


async def test_a_replay_whose_job_is_taken_stops_and_its_group_goes_on(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The run's renewal finds the job cancelled mid-replay: the replay is cancelled and
    writes nothing, the job is left as the cancel left it, and the next job of its
    namespace runs."""
    taken, next_up = await _enqueue(), await _enqueue(session_id="s2")
    replayed: list[str] = []

    async def _replay(row: dict[str, Any]) -> int:
        replayed.append(row["queue_id"])
        if row["queue_id"] == taken:
            assert await jobs.cancel(ORG, UUID(taken))
            await asyncio.sleep(30)  # until the renewal finds the job lost
        return 1

    @contextlib.contextmanager
    def _pass(name: str) -> Iterator[Any]:
        yield SimpleNamespace(outcome=None)

    async def _no_orgs() -> frozenset[str]:
        return frozenset()

    async def _none_refused() -> list[str]:
        return []

    monkeypatch.setattr(worker, "_replay", _replay)
    monkeypatch.setattr(worker, "record_pass", _pass)
    monkeypatch.setattr(worker, "_billed_to", lambda row: contextlib.nullcontext())
    monkeypatch.setattr(worker, "_local_provider", lambda: False)
    monkeypatch.setattr(customer, "switched_off_orgs", _no_orgs)
    monkeypatch.setattr(org_registry, "work_refused", _none_refused)

    result = await asyncio.wait_for(
        worker.run_pass(worker.ExtractionQueueConfig(lease_seconds=6)), 20
    )

    assert replayed == [taken, next_up]
    assert (result.left, [d["queue_id"] for d in result.done]) == (1, [next_up])
    assert (await _job(taken))["state"] == "cancelled"
    assert (await _job(taken))["payload"]["users"]["u1"]["messages"]
    assert (await _job(next_up))["state"] == "done"


async def test_an_error_backs_off_then_fails_and_its_owner_retries_it(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _on(org: str) -> bool:
        return False

    monkeypatch.setattr(customer, "switched_off", _on)
    queue_id = await _enqueue()
    (row,) = await _claim()
    assert await q.mark_error(row, error="boom\x00", max_attempts=3) == q.STATUS_PENDING
    backing_off = await _job(queue_id)
    assert backing_off["state"] == "ready" and backing_off["summary"]["spent"] == 1
    assert backing_off["last_error"] == "boom?"
    assert backing_off["lease_until"] > datetime.now(UTC) + timedelta(seconds=10)
    assert await _claim() == []  # not due yet

    await pg.execute("UPDATE loom.jobs SET lease_until = now() WHERE id = $1", UUID(queue_id))
    (row,) = await _claim()
    assert row["attempts"] == 1
    assert await q.mark_error(row, error="ExtractionError", max_attempts=2) == q.STATUS_FAILED
    failed = await _job(queue_id)
    assert failed["state"] == "failed" and failed["summary"]["spent"] == 2
    assert failed["payload"]["users"]["u1"]["messages"]  # kept for the retry

    stranger = await q.requeue_own_failed(
        org=ORG,
        namespace=NS,
        queue_ids=[queue_id],
        enqueued_by="sa:other",
        scope=WHOLE_NAMESPACE,
        max_attempts=8,
    )
    assert stranger == q.Requeued([], [], [], [])
    retried = await q.requeue_own_failed(
        org=ORG,
        namespace=NS,
        queue_ids=[queue_id, "q-none"],
        enqueued_by=BOT,
        scope=WHOLE_NAMESPACE,
        max_attempts=8,
    )
    assert retried == q.Requeued([queue_id], [], [], [])
    ready = await _job(queue_id)
    assert (ready["state"], ready["summary"]["spent"], ready["finished_at"]) == ("ready", 7, None)
    assert [r["queue_id"] for r in await _claim()] == [queue_id]


async def test_a_hold_defers_its_identity_s_other_jobs_until_it_ends(dsn: str) -> None:
    held_id = await _enqueue()
    same = await _enqueue()
    other = await _enqueue(user_id="u2")
    (row,) = await _claim(limit=1)
    assert row["queue_id"] == held_id
    await q.mark_held(row, reason="org off", seconds=120)

    assert (await _statuses())[held_id] == "held"
    assert (await _job(held_id))["summary"]["spent"] == 0
    assert [r["queue_id"] for r in await _claim()] == [other]
    deferred = await _job(same)
    assert deferred["state"] == "ready"
    assert deferred["lease_until"] > datetime.now(UTC) + timedelta(seconds=100)


async def test_a_request_waiting_too_long_is_dropped_with_its_record(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded = _recorded_drops(monkeypatch)
    old, held, young = await _enqueue(), await _enqueue(user_id="u2"), await _enqueue()
    lapsed, leased = await _enqueue(session_id="s2"), await _enqueue(session_id="s3")
    await _age([old, held, lapsed, leased], "29 days 1 hour")
    await pg.execute("UPDATE loom.jobs SET last_error = 'held: org off' WHERE id = $1", UUID(held))
    running = await jobs.claim_ids(ORG, pg_jobs.KIND, [UUID(lapsed), UUID(leased)], lease_s=60)
    assert len(running) == 2
    # A running job past its lease has no run left: it waits like a ready one.
    await pg.execute("UPDATE loom.jobs SET lease_until = now() WHERE id = $1", UUID(lapsed))

    assert await q.drop_expiring(ch=None) == 3
    assert sorted(recorded, key=lambda r: r[2]) == [
        ([(ORG, NS, held)], "extraction_queue", "held_past_ttl"),
        (sorted([(ORG, NS, old), (ORG, NS, lapsed)]), "extraction_queue", "waited_past_ttl"),
    ]
    for queue_id in (old, held, lapsed):
        dropped = await _job(queue_id)
        assert dropped["state"] == "failed"
        assert dropped["last_error"].startswith("dropped: still waiting after 29 days")
        assert dropped["payload"]["users"]["u1" if queue_id != held else "u2"]["messages"]
    assert (await _job(young))["state"] == "ready"
    assert (await _job(leased))["state"] == "running"

    # A record that cannot be written leaves the request waiting.
    async def _down(*_: Any, **__: Any) -> None:
        raise RuntimeError("ClickHouse is down")

    monkeypatch.setattr(drops, "write_drops", _down)
    await _age([young], "29 days 1 hour")
    with pytest.raises(RuntimeError):
        await q.drop_expiring(ch=None)
    assert (await _job(young))["state"] == "ready"


async def test_a_request_of_an_org_long_switched_off_is_dropped_and_its_owner_retries_it(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded = _recorded_drops(monkeypatch)
    switched: list[bool] = [True]

    async def _off_since(ch: Any, orgs: frozenset[str], days: int) -> list[str]:
        return sorted(orgs) if switched[0] else []

    async def _off(org: str) -> bool:
        return switched[0]

    monkeypatch.setattr(q, "_switched_off_since", _off_since)
    monkeypatch.setattr(customer, "switched_off", _off)
    queue_id, fresh = await _enqueue(), await _enqueue()
    await _age([queue_id], "4 days")

    assert await q.drop_waiting(frozenset({ORG}), older_than_days=3, ch=None) == 1
    assert recorded == [([(ORG, NS, queue_id)], "extraction_queue", "model_calls_off")]
    dropped = await _job(queue_id)
    assert dropped["state"] == "failed" and dropped["payload"]["users"]["u1"]["messages"]
    assert (await _job(fresh))["state"] == "ready"

    switched[0] = False
    retried = await q.requeue_own_failed(
        org=ORG,
        namespace=NS,
        queue_ids=[queue_id],
        enqueued_by=BOT,
        scope=WHOLE_NAMESPACE,
        max_attempts=8,
    )
    assert retried == q.Requeued([queue_id], [], [], [])
    rows = {r["queue_id"]: r for r in await _claim()}
    assert q.rebuild_input(rows[queue_id]) == _input(defer=False)


async def test_a_pass_drops_at_most_500_requests(dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    recorded = _recorded_drops(monkeypatch)
    ids = [await _enqueue(session_id=f"s{n}") for n in range(501)]
    await _age(ids, "29 days 1 hour")

    assert await q.drop_expiring(ch=None) == 500
    assert sum(len(items) for items, _, _ in recorded) == 500
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs WHERE state = 'ready'") == 1
    assert await q.drop_expiring(ch=None) == 1
    assert await q.drop_expiring(ch=None) == 0


async def test_a_job_past_the_queue_s_ttl_is_deleted(dsn: str) -> None:
    gone, kept = await _enqueue(), await _enqueue()
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '31 days', state = 'failed', "
        "lease_until = now() - interval '31 days', finished_at = now() - interval '31 days' "
        "WHERE id = $1",
        UUID(gone),
    )
    assert await q.sweep_jobs() == 1
    rows = await pg.fetch("SELECT id FROM loom.jobs")
    assert [r["id"].hex for r in rows] == [kept]


async def test_a_session_s_erasure_deletes_its_jobs_alone(dsn: str) -> None:
    ours = [await _enqueue(), await _enqueue(agent="b")]
    theirs = await _enqueue(session_id="s2")
    scope = json.dumps({"namespace": NS, "session_id": "s1"})
    assert await steps_pg.pg_residue(ORG, "session", scope) == {"pg:loom.jobs": 2}

    assert await steps_pg.delete_pg_cell_jobs_by_session(ORG, NS, "s1") == 2

    assert await steps_pg.pg_residue(ORG, "session", scope) == {"pg:loom.jobs": 0}
    assert set(await _statuses()) == {theirs}
    left = await pg.fetchval(
        "SELECT count(*) FROM loom.jobs WHERE id = ANY($1)", [UUID(i) for i in ours]
    )
    assert left == 0


async def test_a_session_s_erasure_waits_only_for_a_replay_under_way(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Three claimed jobs of the session: one at its turn, whose replay may call a model
    until its lease ends, which the erasure waits out; one still waiting its turn, which
    the erasure does not wait for and which then never starts; and one waiting its turn
    whose last run failed a moment ago, whose send the erasure waits out. None commits
    after the delete."""
    waited: list[list[float]] = []

    async def _wait_out(leases: list[float]) -> None:
        waited.append(leases)

    monkeypatch.setattr(pg, "wait_out", _wait_out)
    retried_id = await _enqueue()
    (failing,) = await _claim()
    failing = {**failing, q.JOB_KEY: await pg_jobs.take_turn(failing[q.JOB_KEY], 60)}
    assert await q.mark_error(failing, error="boom", max_attempts=8) == q.STATUS_PENDING
    await pg.execute("UPDATE loom.jobs SET lease_until = now() WHERE id = $1", UUID(retried_id))
    started_id, waiting_id = await _enqueue(), await _enqueue()
    rows = {r["queue_id"]: r for r in await _claim(lease_seconds=600)}
    assert set(rows) == {retried_id, started_id, waiting_id}
    turn = await pg_jobs.take_turn(rows[started_id][q.JOB_KEY], 60)
    started = {**rows[started_id], q.JOB_KEY: turn}

    assert await steps_pg.delete_pg_cell_jobs_by_session(ORG, NS, "s1") == 3

    ((just_failed, under_way),) = [sorted(leases) for leases in waited]
    assert -5 < just_failed <= 0 and 50 < under_way <= 60
    with pytest.raises(jobs.JobLost):
        await q.mark_done(started, written=1)
    replayed: list[dict[str, Any]] = []

    async def _replay(row: dict[str, Any]) -> None:
        replayed.append(row)

    result = worker.ExtractionQueueResult()
    await worker._run_job(rows[waiting_id], _replay, result, 60)
    assert (replayed, result.left) == ([], 1)
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs") == 0


async def test_a_user_s_erasure_fences_a_claimed_job_still_waiting_its_turn(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The user's job claimed in a pass, its turn not yet come, when the user's erasure
    runs: at its turn the job is found fenced, so no replay starts, no model is called and
    no memory of the user is written after the step returns."""

    async def _wait_out(leases: list[float]) -> None:
        assert leases  # the claim's lease, which a run of the job could still send under

    monkeypatch.setattr(pg, "wait_out", _wait_out)
    await _enqueue()
    (row,) = await _claim(lease_seconds=600)

    assert await steps_pg.delete_pg_cell_jobs_by_user(ORG, "u1") == 1

    replayed: list[dict[str, Any]] = []

    async def _replay(row: dict[str, Any]) -> None:
        replayed.append(row)

    result = worker.ExtractionQueueResult()
    await worker._run_job(row, _replay, result, 60)
    assert (replayed, result.left) == ([], 1)
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs") == 0


async def test_a_user_s_and_a_namespace_s_erasure_delete_their_jobs(dsn: str) -> None:
    await _enqueue()
    bob = await _enqueue(user_id="u2")
    elsewhere = await _enqueue(namespace="m", user_id="u2")
    assert (await steps_pg.pg_residue(ORG, "user_id", "u1"))["pg:loom.jobs"] == 1
    await steps_pg.delete_pg_cell_jobs_by_user(ORG, "u1")
    assert (await steps_pg.pg_residue(ORG, "user_id", "u1"))["pg:loom.jobs"] == 0
    assert set(await _statuses()) == {bob}

    await steps_pg.delete_pg_cell_jobs_by_namespace(ORG, NS)
    assert (await steps_pg.pg_residue(ORG, "namespace", NS))["pg:loom.jobs"] == 0
    left = await pg.fetch("SELECT id FROM loom.jobs")
    assert [r["id"].hex for r in left] == [elsewhere]


async def test_the_refusal_capture_refuses_a_scope_s_requests(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The capture of a user's requests, with the wired consent policy: its refusals are in
    Postgres and their twin in ClickHouse, a job of the user's still waiting is dropped at
    its turn, its request kept, and the same content cannot be deferred again."""
    org = unique_org("ext-refusal")
    ch = get_client()
    await ch.connect()
    monkeypatch.setattr(capture, "_default_client", lambda: ch)
    monkeypatch.setattr(policy, "_writer", lambda: "process:test")
    monkeypatch.setattr(capture, "_PAGE", 2)
    try:
        said = [f"I moved to Lisbon in spring {uuid.uuid4().hex}" for _ in range(3)]
        ids = [
            await _enqueue(org=org, messages=[_Message(role="user", content=text)]) for text in said
        ]
        theirs = await _enqueue(org=org, user_id="u2")
        await pg.execute("UPDATE loom.jobs SET last_error = 'boom' WHERE id = $1", UUID(ids[0]))

        assert await capture._record_jobs(org, "user_id", "u1") == 4

        found = await pg.fetch(
            "SELECT DISTINCT digest FROM loom.memory_refusals WHERE org = $1 "
            "AND scope_kind = 'user_id' AND scope_value = 'u1'",
            org,
        )
        twins = await ch.query_all(
            "SELECT DISTINCT digest FROM loom.memory_refusals WHERE org = {org:String}",
            params={"org": org},
        )
        # ClickHouse reads its FixedString digest as bytes.
        assert twins and {r["digest"].decode() for r in twins} <= {r["digest"] for r in found}
        rows = {r["queue_id"]: r for r in await _claim()}
        assert await q.drop_refused(rows[ids[1]])
        assert not await q.drop_refused(rows[theirs])
        dropped = await _job(ids[1])
        assert (dropped["state"], dropped["last_error"]) == ("failed", "dropped: refusal policy")
        assert dropped["payload"]["users"]["u1"]["messages"]
        with pytest.raises(ValidationError):
            await _enqueue(org=org, messages=[_Message(role="user", content=said[2])])
        # The four requests and the two errors, the drop's among them.
        assert await capture._record_jobs(org, "namespace", NS) == 6
    finally:
        await ch.disconnect()


def _queue_row(org: str, n: int, status: str, **kw: Any) -> dict[str, Any]:
    stored, _, _ = q.payload_for(_input(org=org), scope=WHOLE_NAMESPACE, enqueued_by=BOT)
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    return {
        "org": org,
        "namespace": NS,
        "agent": "a",
        "user_id": "u1",
        "session_id": f"s{n}",
        "queue_id": uuid.UUID(int=n + 1).hex,
        "payload": stored,
        "message_count": 1,
        "content_chars": 27,
        "status": status,
        "attempts": 1,
        "lease_until": datetime(1970, 1, 1),
        "last_error": "",
        "written": 0,
        "enqueued_at": now - timedelta(minutes=10 - n),
        "updated_at": now,
        "version": 1,
        "enqueued_by": BOT,
        **kw,
    }


async def test_the_first_boot_copies_the_open_requests_once(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = [
        _queue_row(ORG, 0, "pending"),
        _queue_row(ORG, 1, "done"),
        _queue_row(ORG, 2, "running", last_error="held: org off", lease_until=datetime(2100, 1, 1)),
        _queue_row(ORG, 3, "failed", last_error="boom\x00"),
        _queue_row(ORG, 4, "pending", session_id="erased"),
        # Postgres cannot store its session, which a page's cursor still names.
        _queue_row(ORG, 5, "pending", session_id="s3\x00"),
        _queue_row(ORG, 6, "pending"),
    ]
    rows.sort(key=lambda r: tuple(str(r[c]) for c in q.KEY))
    clears: list[bool] = []

    async def _states(ch: Any, after: Any, limit: int) -> list[dict[str, Any]]:
        keys = [tuple(str(r[c]) for c in q.KEY) for r in rows]
        start = 0 if after is None else next(i for i, k in enumerate(keys) if k > tuple(after))
        return [{k: v for k, v in r.items() if k != "payload"} for r in rows[start : start + limit]]

    async def _payloads(ch: Any, keys: list[tuple[str, ...]]) -> dict[Any, Any]:
        found = {tuple(str(r[c]) for c in q.KEY): r for r in rows}
        return {k: found[k] for k in keys}

    async def _clear(ch: Any) -> None:
        clears.append(True)

    monkeypatch.setattr(q, "carried_states", _states)
    monkeypatch.setattr(q, "carried_payloads", _payloads)
    monkeypatch.setattr(q, "clear_queue", _clear)
    monkeypatch.setattr(extraction_boot, "_ROWS", 2)
    step = extraction_boot.mode_step(None, Unfinished(sessions=frozenset({(ORG, NS, "erased")})))

    copied = await mode_steps.run_once("queue_carried:memory_extraction_queue", step)
    again = await mode_steps.run_once("queue_carried:memory_extraction_queue", step)

    assert (copied, again, clears) == (4, 0, [True])
    by_session = {r["session_id"]: r for r in await pg.fetch("SELECT * FROM loom.jobs")}
    assert sorted(by_session) == ["s0", "s2", "s3", "s6"]
    assert by_session["s0"]["state"] == "ready"
    assert by_session["s2"]["last_error"] == "held: org off"
    assert by_session["s2"]["lease_until"] == datetime(2100, 1, 1, tzinfo=UTC)
    assert (by_session["s3"]["state"], by_session["s3"]["last_error"]) == ("failed", "boom?")
    statuses = await _statuses()
    assert sorted(statuses.values()) == ["failed", "held", "pending", "pending"]
    claimed = {r["queue_id"]: r for r in await _claim()}
    assert set(claimed) == {uuid.UUID(int=1).hex, uuid.UUID(int=7).hex}
    pending = claimed[uuid.UUID(int=1).hex]
    assert q.rebuild_input(pending) == q.rebuild_input({"payload": rows[0]["payload"]})


async def test_the_copy_s_two_reads_read_the_newest_version_of_each_request() -> None:
    """Against the run's ClickHouse, in an org of the test's own: the first read leaves
    the payload out, and the second reads the newest version's payload of the keys
    asked."""
    org = f"ext-copy-{uuid.uuid4().hex[:8]}"
    ch = get_client()
    await ch.connect()
    try:
        first = [_queue_row(org, n, "pending") for n in range(3)]
        newer = {**first[1], "status": "done", "version": 2}
        await ch.insert(q.TABLE, [*first, newer], settings={"async_insert": 0})
        start = [org, "", "", "", "", ""]
        read = [r for r in await q.carried_states(ch, start, 100) if r["org"] == org]
        assert [r["status"] for r in read] == ["pending", "done", "pending"]
        assert all("payload" not in r for r in read)
        assert read[1]["version"] == 2
        keys = [tuple(str(r[c]) for c in q.KEY) for r in read]
        payloads = await q.carried_payloads(ch, keys[:2])
        assert sorted(payloads) == sorted(keys[:2])
        assert payloads[keys[1]]["version"] == 2
        assert payloads[keys[0]]["payload"] == first[0]["payload"]
        past = await q.carried_states(ch, list(keys[0]), 2)
        assert [r["queue_id"] for r in past][:2] == [first[1]["queue_id"], first[2]["queue_id"]]
    finally:
        await ch.execute(
            "DELETE FROM loom.memory_extraction_queue WHERE org = {org:String}",
            params={"org": org},
        )
        await ch.disconnect()
