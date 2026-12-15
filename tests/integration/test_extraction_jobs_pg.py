"""Deferred extraction under the Postgres authority (server/memory/app/extraction_queue.py,
server/memory/store/pg_extraction_jobs.py), on a database of the test's own (LOOM_PG_DSN):
a request is stored as a job and reads back at each state; an error backs off, then fails,
and its owner retries it; a hold defers its identity's other jobs; a request waiting too
long is dropped with a record, and one past the queue's TTL is deleted; a session's,
a user's and a namespace's erasure delete their jobs, which the residue counts; the refusal
capture reads a scope's requests; and the first boot copies the open ClickHouse requests,
whose two reads run against the ClickHouse of the run (LOOM_CH_HOST)."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

from server.core import mode_steps, pg
from server.core.ch import get_client
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import refusals as capture
from server.erasure.store import steps_pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.llm import customer
from server.memory.api.models_bulk import MemorySetFromMessagesInput, _Message
from server.memory.app import drops, extraction_boot, pending_evidence
from server.memory.app import extraction_queue as q
from server.settings import settings
from tests.integration._pg_database import own_database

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


async def _claim(limit: int = 10, **kw: Any) -> list[dict[str, Any]]:
    return await q.claim_batch(limit=limit, lease_seconds=60, org_filter=ORG, exclude_orgs=(), **kw)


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


async def test_the_claim_serves_each_org_in_turn(dsn: str) -> None:
    ids = [await _enqueue(org=org) for org in ("a", "b", "a")]
    first = await q.claim_batch(limit=1, lease_seconds=60, exclude_orgs=())
    second = await q.claim_batch(limit=1, lease_seconds=60, exclude_orgs=())
    assert [r["org"] for r in first + second] in (["a", "b"], ["b", "a"])
    rest = await q.claim_batch(limit=5, lease_seconds=60, exclude_orgs=("a",))
    assert rest == []
    assert {r["queue_id"] for r in first + second} < set(ids)


async def test_an_error_backs_off_then_fails_and_its_owner_retries_it(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _on(org: str) -> bool:
        return False

    monkeypatch.setattr(customer, "switched_off", _on)
    queue_id = await _enqueue()
    (row,) = await _claim()
    assert await q.mark_error(row, error="ExtractionError", max_attempts=3) == q.STATUS_PENDING
    backing_off = await _job(queue_id)
    assert backing_off["state"] == "ready" and backing_off["summary"]["spent"] == 1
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
    recorded: list[Any] = []

    async def _write(items: list[Any], worker: str, reason: str, *, ch: Any) -> None:
        recorded.append((sorted(items), worker, reason))

    monkeypatch.setattr(drops, "write_drops", _write)
    old, held, young = await _enqueue(), await _enqueue(user_id="u2"), await _enqueue()
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '29 days 1 hour' WHERE id = ANY($1)",
        [UUID(old), UUID(held)],
    )
    await pg.execute("UPDATE loom.jobs SET last_error = 'held: org off' WHERE id = $1", UUID(held))

    assert await q.drop_expiring(ch=None, org_filter=ORG) == 2
    assert sorted(recorded, key=lambda r: r[2]) == [
        ([(ORG, NS, held)], "extraction_queue", "held_past_ttl"),
        ([(ORG, NS, old)], "extraction_queue", "waited_past_ttl"),
    ]
    dropped = await _job(old)
    assert dropped["state"] == "failed" and dropped["payload"]["users"] == {"u1": {}}
    assert dropped["last_error"].startswith("dropped: still waiting after 29 days")
    assert (await _job(young))["state"] == "ready"

    # A record that cannot be written leaves the request waiting.
    async def _down(*_: Any, **__: Any) -> None:
        raise RuntimeError("ClickHouse is down")

    monkeypatch.setattr(drops, "write_drops", _down)
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '29 days 1 hour' WHERE id = $1",
        UUID(young),
    )
    with pytest.raises(RuntimeError):
        await q.drop_expiring(ch=None, org_filter=ORG)
    assert (await _job(young))["state"] == "ready"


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


async def test_the_refusal_capture_reads_a_scope_s_requests_and_errors(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    pages: list[list[dict[str, Any]]] = []

    class _Policy:
        async def record_postgres(self, conn: Any, rows: list[Any], **scope: Any) -> list[Any]:
            pages.append(rows)
            return rows

        async def insert_clickhouse(self, ch: Any, rows: list[Any]) -> None:
            return None

    monkeypatch.setattr(capture, "current_policy", lambda: _Policy())
    monkeypatch.setattr(capture, "_default_client", lambda: None)
    monkeypatch.setattr(capture, "_PAGE", 2)
    ids = [await _enqueue() for _ in range(3)]
    await _enqueue(user_id="u2")
    await pg.execute("UPDATE loom.jobs SET last_error = 'boom' WHERE id = $1", UUID(ids[0]))

    assert await capture._record_jobs(ORG, "user_id", "u1") == 4
    keys = sorted(r["memory_key"] for page in pages for r in page)
    assert keys == sorted([*(f"queue:{i}" for i in ids), f"queue-error:{ids[0]}"])
    first = next(r for page in pages for r in page if r["memory_key"] == f"queue:{ids[0]}")
    assert json.loads(first["value"])["messages"][0]["content"] == "I moved to Lisbon last week"
    pages.clear()
    assert await capture._record_jobs(ORG, "namespace", NS) == 5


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
        _queue_row(ORG, 3, "failed", last_error="boom"),
        _queue_row(ORG, 4, "pending", session_id="erased"),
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

    copied = await mode_steps.run_once(
        "queue_carried:memory_extraction_queue", step.page, step.clear
    )
    again = await mode_steps.run_once(
        "queue_carried:memory_extraction_queue", step.page, step.clear
    )

    assert (copied, again, clears) == (3, 0, [True])
    by_session = {r["session_id"]: r for r in await pg.fetch("SELECT * FROM loom.jobs")}
    assert sorted(by_session) == ["s0", "s2", "s3"]
    assert by_session["s0"]["state"] == "ready"
    assert by_session["s2"]["last_error"] == "held: org off"
    assert by_session["s2"]["lease_until"] == datetime(2100, 1, 1, tzinfo=UTC)
    assert by_session["s3"]["state"] == "failed"
    statuses = await _statuses()
    assert sorted(statuses.values()) == ["failed", "held", "pending"]
    (pending,) = await _claim()
    assert pending["queue_id"] == uuid.UUID(int=1).hex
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
