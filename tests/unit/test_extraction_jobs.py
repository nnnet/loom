"""Deferred extraction under the Postgres authority: a request is a job of kind
`extraction` (server/memory/app/extraction_queue.py, server/memory/store/pg_extraction_jobs.py).

- a job holds the request under `users[user_id]` and the server's stamps beside it, and
  the replay reads them back as the queue row held them;
- the enqueue, a run's end and a hold each run in one transaction, a hold deferring its
  identity's other jobs, and a run's end stops its renewals first;
- the worker renews a job at its turn, drops one whose content is now refused, and leaves
  one it lost to its lease;
- a status read shows a job as a queue row; an id that is not a queue id names none;
- the first boot's step copies the open requests a bounded page at a time;
- a session erasure deletes the session's jobs under the Postgres authority alone.

The ClickHouse-only paths are test_extraction_queue.py's. The statements run against
Postgres in tests/integration/test_extraction_jobs_pg.py.
"""

from __future__ import annotations

import contextlib
import json
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

from server.core import jobs, pg
from server.erasure.app import saga, saga_steps
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import census, steps_pg
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_bulk import MemorySetFromMessagesInput, _Message
from server.memory.app import extraction_boot, pending_evidence
from server.memory.app import extraction_queue as q
from server.memory.store import pg_extraction_jobs as pg_jobs
from server.memory.store import refusals
from server.memory.workers import extraction_queue as worker

JOB_ID = UUID("00000000-0000-4000-8000-0000000000ab")
NOW = datetime(2026, 9, 12, 10, 0, tzinfo=UTC)


def _input(**kw: Any) -> MemorySetFromMessagesInput:
    return MemorySetFromMessagesInput(
        **{
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "user_id": "u1",
            "session_id": "s1",
            "messages": [_Message(role="user", content="I moved to Lisbon last week")],
            "observation_date": "2026-09-10",
            "defer": True,
            **kw,
        }
    )


def _job(payload: dict[str, Any], **kw: Any) -> jobs.Job:
    fields: dict[str, Any] = {
        "org": "o",
        "id": JOB_ID,
        "kind": "extraction",
        "namespace": "n",
        "payload": payload,
        "attempts": 1,
        "token": 4,
        "deadline": time.monotonic() + 600,
        "agent": "a",
        "user_id": "u1",
        "session_id": "s1",
        "summary": {
            "message_count": 1,
            "content_chars": 27,
            "written": 0,
            "spent": 0,
            "enqueued_by": "sa:bot",
        },
        "created_at": NOW,
        **kw,
    }
    return jobs.Job(**fields)


def _stored() -> dict[str, Any]:
    stored, _, _ = q.payload_for(_input(), scope=WHOLE_NAMESPACE, enqueued_by="sa:bot")
    return dict(json.loads(stored))


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The Postgres authority with a fake transaction: each statement a run sends, in
    order, with "begin" and "commit" around a transaction's."""
    sent: list[Any] = []
    monkeypatch.setattr(pg, "enabled", lambda: True)

    class _Conn:
        async def execute(self, sql: str, *args: Any) -> None:
            sent.append(("execute", sql.split()[0], args))

    @contextlib.asynccontextmanager
    async def _transaction(**_: Any) -> AsyncIterator[_Conn]:
        sent.append("begin")
        yield _Conn()
        sent.append("commit")

    monkeypatch.setattr(pg, "transaction", _transaction)
    return sent


def _recorded(monkeypatch: pytest.MonkeyPatch, sent: list[Any], *names: str) -> None:
    """Each named jobs function records its name and keyword arguments."""
    for name in names:

        async def _call(*args: Any, _name: str = name, **kw: Any) -> Any:
            sent.append((_name, {k: v for k, v in kw.items() if k != "conn"}))
            return args[0] if _name in ("save", "renew") else None

        monkeypatch.setattr(jobs, name, _call)


# ---------------------------------------------------------------- the payload


def test_a_job_holds_the_request_under_its_user_and_the_replay_reads_it_back() -> None:
    """Fails when a stamp lands inside the request a run clears, or when the row the
    worker replays differs from the payload the queue table held."""
    stored = _stored()
    payload = q._job_payload(stored, "u1")
    request = payload["users"]["u1"]
    assert not set(q._STAMPS) & set(request)
    assert request["messages"] and request["observation_date"] == "2026-09-10"
    assert payload[q.ENQUEUED_BY_KEY] == "sa:bot"
    assert json.loads(q._stored_payload(payload, "u1")) == stored
    row = q._row_of(_job(payload))
    assert q.rebuild_input(row) == q.rebuild_input({"payload": json.dumps(stored)})
    assert q.replay_actor(row) == "sa:bot"
    assert row["enqueued_at"] == NOW and row["queue_id"] == JOB_ID.hex


@pytest.mark.parametrize(
    ("given", "named"),
    [
        (JOB_ID.hex, JOB_ID),
        (str(JOB_ID), None),
        (JOB_ID.hex.upper(), None),
        ("q-none", None),
        ("", None),
    ],
)
def test_only_a_queue_id_as_its_caller_holds_it_names_a_job(given: str, named: Any) -> None:
    assert pg_jobs.job_id(given) == named


# ---------------------------------------------------------------- enqueue and ends


async def test_an_enqueue_checks_and_inserts_in_one_transaction(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the job is inserted outside the transaction that holds the scope's
    refusal locks and found its content not refused, or under another id than the one
    returned."""

    async def _lock(conn: Any, rows: Any) -> None:
        postgres.append("lock")

    async def _check(conn: Any, rows: Any) -> None:
        assert rows[0]["session_id"] == "s1"
        postgres.append("check")

    monkeypatch.setattr(refusals, "lock_postgres", _lock)
    monkeypatch.setattr(refusals, "check_postgres", _check)
    _recorded(monkeypatch, postgres, "enqueue")
    monkeypatch.setattr("server.memory.app.provenance.writer_actor", lambda: "sa:bot")

    queue_id = await q.enqueue(_input(), scope=WHOLE_NAMESPACE)

    assert postgres[:3] == ["begin", "lock", "check"] and postgres[-1] == "commit"
    name, kw = postgres[3]
    assert name == "enqueue" and kw["job_id"].hex == queue_id
    assert kw["fair_key"] == pg_jobs.fair_key("n", "u1", "sa:bot")
    assert kw["summary"] == {
        "message_count": 1,
        "content_chars": 27,
        "written": 0,
        "spent": 0,
        "enqueued_by": "sa:bot",
    }
    assert (kw["agent"], kw["user_id"], kw["session_id"]) == ("a", "u1", "s1")


async def test_a_done_run_stops_its_renewals_then_clears_the_request_in_one_transaction(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _recorded(monkeypatch, postgres, "save", "complete")
    held = jobs.Held(_job(q._job_payload(_stored(), "u1")))
    row = {**q._row_of(held.job), q.HELD_KEY: held}

    await q.mark_done(row, written=2)

    assert held.stopped
    assert postgres[0] == "begin" and postgres[-1] == "commit"
    (save, saved), (complete, _) = postgres[1:3]
    assert (save, complete) == ("save", "complete")
    assert saved["summary"]["written"] == 2


async def test_a_job_lost_before_its_end_is_left_as_it_is(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _lost(*_: Any, **__: Any) -> None:
        raise jobs.JobLost("taken")

    monkeypatch.setattr(jobs, "save", _lost)
    row = q._row_of(_job(q._job_payload(_stored(), "u1")))
    await q.mark_done(row, written=1)  # no raise: an erasure or another claim has it


@pytest.mark.parametrize(("attempts", "failed"), [(0, False), (7, True)])
async def test_an_error_spends_an_attempt_and_keeps_the_request(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch, attempts: int, failed: bool
) -> None:
    sent: list[Any] = []

    async def _save(job: jobs.Job, payload: Any, **kw: Any) -> jobs.Job:
        sent.append(("save", payload, kw["summary"]))
        return job

    async def _fail(job: jobs.Job, error: str, **kw: Any) -> None:
        sent.append(("fail", error, kw["retry_after_s"]))

    monkeypatch.setattr(jobs, "save", _save)
    monkeypatch.setattr(jobs, "fail", _fail)
    job = _job(q._job_payload(_stored(), "u1"))
    row = {**q._row_of(job), "attempts": attempts}

    status = await q.mark_error(row, error="boom", max_attempts=8)

    assert status == (q.STATUS_FAILED if failed else q.STATUS_PENDING)
    assert sent[0] == ("save", job.payload, {**job.summary, "spent": attempts + 1})
    assert sent[1] == ("fail", "boom", None if failed else q.backoff_s(attempts + 1))


async def test_a_hold_defers_its_identity_s_other_jobs_in_its_transaction(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _fail(job: jobs.Job, error: str, **kw: Any) -> None:
        postgres.append(("fail", error, kw["retry_after_s"]))

    monkeypatch.setattr(jobs, "fail", _fail)
    job = _job(q._job_payload(_stored(), "u1"))

    await q.mark_held(q._row_of(job), reason="org off", seconds=90)

    assert postgres[0] == "begin" and postgres[-1] == "commit"
    assert postgres[1] == ("fail", "held: org off", 90.0)
    defer = postgres[2]
    assert defer[1] == "UPDATE" and defer[2] == (
        "o",
        pg_jobs.fair_key("n", "u1", "sa:bot"),
        90.0,
        JOB_ID,
    )


# ---------------------------------------------------------------- the worker


async def _run(
    monkeypatch: pytest.MonkeyPatch, row: dict[str, Any]
) -> worker.ExtractionQueueResult:
    """One pass over `row` as a claim of the Postgres authority returned it."""
    from server.llm import customer

    async def _none(*_: Any, **__: Any) -> Any:
        return frozenset()

    async def _refused() -> list[str]:
        return []

    async def _claim(**_: Any) -> list[dict[str, Any]]:
        return [row]

    async def _zero(*_: Any, **__: Any) -> int:
        return 0

    monkeypatch.setattr(customer, "switched_off_orgs", _none)
    monkeypatch.setattr(worker.org_registry, "work_refused", _refused)
    monkeypatch.setattr(q, "claim_batch", _claim)
    monkeypatch.setattr(q, "drop_waiting", _zero)
    monkeypatch.setattr(q, "drop_expiring", _zero)
    monkeypatch.setattr(q, "sweep_jobs", _zero)
    monkeypatch.setattr(worker, "_billed_to", lambda row: contextlib.nullcontext())
    monkeypatch.setattr("server.core.ch.get_client", lambda: None)
    return await worker.run_pass(worker.ExtractionQueueConfig(lease_seconds=600))


async def test_a_run_renews_its_job_and_replays_it_while_held(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    replayed: list[Any] = []
    renewed = _job(q._job_payload(_stored(), "u1"), token=5)

    async def _renew(job: jobs.Job, lease_s: float, **_: Any) -> jobs.Job:
        return renewed

    async def _not_refused(row: dict[str, Any]) -> bool:
        assert row[q.JOB_KEY] is renewed
        return False

    async def _replay(row: dict[str, Any]) -> int:
        replayed.append(row[q.HELD_KEY].job)
        return 1

    async def _done(row: dict[str, Any], *, written: int, ch: Any = None) -> None:
        assert row[q.HELD_KEY].job is renewed and written == 1

    monkeypatch.setattr(jobs, "renew", _renew)
    monkeypatch.setattr(q, "drop_refused", _not_refused)
    monkeypatch.setattr(worker, "_replay", _replay)
    monkeypatch.setattr(q, "mark_done", _done)

    result = await _run(monkeypatch, q._row_of(_job(q._job_payload(_stored(), "u1"))))

    assert replayed == [renewed] and result.done_count == 1 and result.left == 0


async def test_a_turn_past_the_claim_s_deadline_leaves_the_job_to_its_lease(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _never(*_: Any, **__: Any) -> Any:
        raise AssertionError("a late turn renews nothing")

    monkeypatch.setattr(jobs, "renew", _never)
    late = _job(q._job_payload(_stored(), "u1"), deadline=time.monotonic() - 1)
    result = await _run(monkeypatch, q._row_of(late))
    assert (result.left, result.done_count) == (1, 0)


async def test_a_job_lost_at_its_turn_is_not_replayed(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _lost(*_: Any, **__: Any) -> Any:
        raise jobs.JobLost("an erasure cancelled it")

    async def _never(*_: Any) -> int:
        raise AssertionError("a lost job is not replayed")

    monkeypatch.setattr(jobs, "renew", _lost)
    monkeypatch.setattr(worker, "_replay", _never)
    result = await _run(monkeypatch, q._row_of(_job(q._job_payload(_stored(), "u1"))))
    assert (result.left, result.done_count, result.failures) == (1, 0, [])


async def test_a_job_whose_content_is_now_refused_is_dropped_unrun(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _renew(job: jobs.Job, lease_s: float, **_: Any) -> jobs.Job:
        return job

    async def _refused(row: dict[str, Any]) -> bool:
        return True

    async def _never(*_: Any) -> int:
        raise AssertionError("a refused request is not replayed")

    monkeypatch.setattr(jobs, "renew", _renew)
    monkeypatch.setattr(q, "drop_refused", _refused)
    monkeypatch.setattr(worker, "_replay", _never)
    result = await _run(monkeypatch, q._row_of(_job(q._job_payload(_stored(), "u1"))))
    assert result.failures == [f"{JOB_ID.hex}: failed"] and result.done_count == 0


async def test_a_refused_drop_clears_the_request(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.errors import ValidationError

    async def _lock(conn: Any, rows: Any) -> None:
        return None

    async def _check(conn: Any, rows: Any) -> None:
        raise ValidationError("refused", reason="forgotten")

    monkeypatch.setattr(refusals, "lock_postgres", _lock)
    monkeypatch.setattr(refusals, "check_postgres", _check)
    sent: list[Any] = []

    async def _save(job: jobs.Job, payload: Any, **kw: Any) -> jobs.Job:
        sent.append(("save", payload))
        return job

    async def _fail(job: jobs.Job, error: str, **kw: Any) -> None:
        sent.append(("fail", error, kw.get("retry_after_s")))

    monkeypatch.setattr(jobs, "save", _save)
    monkeypatch.setattr(jobs, "fail", _fail)
    job = _job(q._job_payload(_stored(), "u1"))

    assert await q.drop_refused(q._row_of(job))
    assert sent[0] == ("save", {**job.payload, "users": {"u1": {}}})
    assert sent[1] == ("fail", "dropped: refusal policy", None)


# ---------------------------------------------------------------- reads


def _status_row(state: str, error: str = "") -> dict[str, Any]:
    return {
        "id": JOB_ID,
        "agent": "a",
        "user_id": "u1",
        "session_id": "s1",
        "state": state,
        "last_error": error,
        "summary": {"spent": 2, "message_count": 3, "content_chars": 40, "written": 1},
        "created_at": NOW,
        "updated_at": NOW + timedelta(minutes=1),
    }


@pytest.mark.parametrize(
    ("state", "error", "status", "shown"),
    [
        ("ready", "", "pending", True),
        ("ready", "held: org off", "held", True),
        ("ready", "unreachable: ConnectError", "pending", True),
        # A claim cleared the queue row's error, and so does a run's end.
        ("running", "ExtractionError", "running", False),
        ("done", "ExtractionError", "done", False),
        ("failed", "ExtractionError", "failed", True),
    ],
)
def test_a_job_reads_as_its_queue_row(state: str, error: str, status: str, shown: bool) -> None:
    got = q._job_status(_status_row(state, error))
    assert got == {
        "queue_id": JOB_ID.hex,
        "agent": "a",
        "user_id": "u1",
        "session_id": "s1",
        "status": status,
        "attempts": 2,
        "message_count": 3,
        "content_chars": 40,
        "written": 1,
        "last_error": q.caller_last_error(error) if shown else "",
        "enqueued_at": NOW.replace(tzinfo=None),
        "updated_at": (NOW + timedelta(minutes=1)).replace(tzinfo=None),
    }


async def test_a_status_read_of_a_malformed_id_reads_nothing(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _never(*_: Any, **__: Any) -> Any:
        raise AssertionError("no read for an id that names no job")

    monkeypatch.setattr(pg_jobs, "status_page", _never)
    monkeypatch.setattr(pg_jobs, "own_status", _never)
    assert await q.list_status(org="o", namespace="n", scope=WHOLE_NAMESPACE, queue_id="x") == []
    got = await q.list_own_status(
        org="o", namespace="n", queue_ids=["x"], enqueued_by="sa:bot", scope=WHOLE_NAMESPACE
    )
    assert got == []


async def test_pending_evidence_reads_the_identity_s_open_jobs(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    request = q._job_payload(_stored(), "u1")["users"]["u1"]
    asked: list[Any] = []

    async def _pending(org: str, namespace: str, **kw: Any) -> list[dict[str, Any]]:
        asked.append(kw)
        return [{"id": JOB_ID, "session_id": "s1", "request": request, "created_at": NOW}]

    monkeypatch.setattr(pg_jobs, "pending_requests", _pending)
    got = await pending_evidence.pending_batches(org="o", namespace="n", agent="*", user_id="-")
    assert asked == [{"agent": None, "user_id": None, "limit": 20}]
    assert got == [
        {
            "queue_id": JOB_ID.hex,
            "session_id": "s1",
            "payload": json.dumps(request, ensure_ascii=False),
            "enqueued_at": "2026-09-12 10:00:00",
        }
    ]
    turns = pending_evidence.rank_pending_turns("Which week was Lisbon", got, max_turns=1)
    assert turns and "Lisbon" in turns[0].content


# ---------------------------------------------------------------- the first boot


def _queue_row(n: int, status: str = "pending", **kw: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u1",
        "session_id": "s1",
        "queue_id": UUID(int=n + 1).hex,
        "message_count": 1,
        "content_chars": 27,
        "status": status,
        "attempts": 2,
        "lease_until": datetime(1970, 1, 1),
        "last_error": "",
        "written": 0,
        "enqueued_at": datetime(2026, 9, 1) + timedelta(minutes=n),
        "updated_at": datetime(2026, 9, 2),
        "version": 7,
        "enqueued_by": "sa:bot",
        **kw,
    }


HOLD_END = datetime(2026, 9, 12, 11, 0)


@pytest.mark.parametrize(
    ("row", "state", "due_at", "error"),
    [
        (_queue_row(0), "ready", None, ""),
        (_queue_row(0, lease_until=HOLD_END), "ready", HOLD_END, ""),
        (_queue_row(0, "running", last_error="x", lease_until=HOLD_END), "ready", None, ""),
        (
            _queue_row(0, "running", last_error="held: org off", lease_until=HOLD_END),
            "ready",
            HOLD_END,
            "held: org off",
        ),
        (_queue_row(0, "failed", last_error="boom"), "failed", None, "boom"),
    ],
    ids=["pending", "backing off", "claimed", "held", "failed"],
)
def test_a_queue_row_is_carried_at_its_state(
    row: dict[str, Any], state: str, due_at: datetime | None, error: str
) -> None:
    carried = q.carried_job(row, json.dumps(_stored()))
    assert carried is not None
    assert (carried.state, carried.last_error) == (state, error)
    assert carried.due_at == (None if due_at is None else due_at.replace(tzinfo=UTC))
    assert carried.created_at == row["enqueued_at"].replace(tzinfo=UTC)
    assert carried.finished_at == (datetime(2026, 9, 2, tzinfo=UTC) if state == "failed" else None)
    assert carried.job.id == UUID(row["queue_id"]) and carried.job.summary["spent"] == 2
    assert carried.job.payload == q._job_payload(_stored(), "u1")


def test_a_done_request_is_not_carried() -> None:
    assert q.carried_job(_queue_row(0, "done"), json.dumps(_stored())) is None


def _boot(
    monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, Any]], payload: str
) -> tuple[Any, list[Any]]:
    """The step over `rows` in key order, each request's payload `payload`."""
    reads: list[Any] = []

    async def _states(ch: Any, after: Any, limit: int) -> list[dict[str, Any]]:
        keys = [tuple(str(r[c]) for c in q.KEY) for r in rows]
        start = 0 if after is None else next(i for i, k in enumerate(keys) if k > tuple(after))
        reads.append(("states", after))
        return rows[start : start + limit]

    async def _payloads(ch: Any, keys: list[tuple[str, ...]]) -> dict[Any, Any]:
        reads.append(("payloads", len(keys)))
        found = {tuple(str(r[c]) for c in q.KEY): r for r in rows}
        return {k: {"version": found[k]["version"], "payload": payload} for k in keys}

    monkeypatch.setattr(q, "carried_states", _states)
    monkeypatch.setattr(q, "carried_payloads", _payloads)
    return extraction_boot.mode_step(None, Unfinished()), reads


async def test_a_boot_page_keeps_a_bounded_number_of_open_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a page reads the payload of a done request, or reads the payloads of
    more open requests than a page keeps."""
    monkeypatch.setattr(extraction_boot, "_ROWS", 4)
    monkeypatch.setattr(extraction_boot, "_OPEN", 2)
    statuses = ["done", "pending", "done", "failed", "pending", "running", "done"]
    rows = [_queue_row(n, s) for n, s in enumerate(statuses)]
    step, reads = _boot(monkeypatch, rows, json.dumps(_stored()))

    first = await step.page(None)
    # Two open requests kept: the page ends at the second, the fourth row.
    assert first.last == [rows[3][c] for c in q.KEY] and reads[-1] == ("payloads", 2)
    second = await step.page(first.last)
    assert second.last == [rows[5][c] for c in q.KEY]
    third = await step.page(second.last)
    assert third.last is None and reads[-1] == ("payloads", 0)


async def test_a_boot_page_stops_at_its_payload_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = json.dumps(_stored())
    monkeypatch.setattr(extraction_boot, "_PAYLOAD_BYTES", len(payload) * 2)
    rows = [_queue_row(n) for n in range(3)]
    step, _ = _boot(monkeypatch, rows, payload)
    copied: list[Any] = []

    async def _copy(conn: Any, carried: list[jobs.Carried]) -> int:
        copied.extend(carried)
        return len(carried)

    monkeypatch.setattr(jobs, "copy", _copy)
    page = await step.page(None)
    assert page.insert is not None and await page.insert(None) == 2
    assert page.last == [rows[1][c] for c in q.KEY]


async def test_a_boot_page_leaves_out_what_it_cannot_carry(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [
        _queue_row(0),
        _queue_row(1, user_id="u\x00"),
        _queue_row(2, queue_id="not-a-queue-id"),
        _queue_row(3, session_id="erased"),
    ]
    rows.sort(key=lambda r: tuple(str(r[c]) for c in q.KEY))
    step, _ = _boot(monkeypatch, rows, json.dumps(_stored()))
    step = extraction_boot.mode_step(None, Unfinished(sessions=frozenset({("o", "n", "erased")})))
    copied: list[Any] = []

    async def _copy(conn: Any, carried: list[jobs.Carried]) -> int:
        copied.extend(carried)
        return len(carried)

    monkeypatch.setattr(jobs, "copy", _copy)
    page = await step.page(None)
    assert page.insert is not None
    await page.insert(None)
    assert [c.job.id for c in copied] == [UUID(int=1)] and page.last is None


async def test_a_request_changed_between_a_page_s_reads_fails_the_boot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [_queue_row(0)]
    step, _ = _boot(monkeypatch, rows, json.dumps(_stored()))

    async def _newer(ch: Any, keys: list[tuple[str, ...]]) -> dict[Any, Any]:
        return {k: {"version": 8, "payload": "{}"} for k in keys}

    monkeypatch.setattr(q, "carried_payloads", _newer)
    with pytest.raises(RuntimeError, match="changed while the boot copied it"):
        await step.page(None)


# ---------------------------------------------------------------- session erasure


def test_a_session_saga_deletes_its_jobs_first_under_postgres_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    names = [n for n, _ in saga_steps.SESSION_STEPS]
    assert names[0] == "pg_cell_jobs.delete"
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert "pg_cell_jobs.delete" not in [
        n for n, _ in saga_steps.authority_steps(saga_steps.SESSION_STEPS)
    ]
    assert "pg:loom.jobs" not in census.census_tables("session")
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert [n for n, _ in saga_steps.authority_steps(saga_steps.SESSION_STEPS)] == names
    assert census.step_owners("session")["pg_cell_jobs.delete"] == ("pg:loom.jobs",)
    assert steps_pg.pg_census("session") == {"pg:loom.jobs": "pg_cell_jobs.delete"}


async def test_the_session_step_fences_waits_then_deletes_and_marks_itself(
    postgres: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        postgres.append(("ids", args))
        return [{"id": JOB_ID}]

    async def _fence(org: str, kind: str, ids: list[UUID]) -> list[float]:
        postgres.append(("fence", kind, ids))
        return [12.5]

    async def _wait(leases: list[float]) -> None:
        postgres.append(("wait", leases))

    async def _delete(org: str, kind: str, ids: list[UUID], *, conn: Any) -> int:
        postgres.append(("delete", ids))
        return 1

    async def _mark(conn: Any, org: str) -> None:
        postgres.append("mark")

    monkeypatch.setattr(pg, "fetch", _fetch)
    monkeypatch.setattr(jobs, "fence_ids", _fence)
    monkeypatch.setattr(pg, "wait_out", _wait)
    monkeypatch.setattr(jobs, "delete_ids", _delete)
    monkeypatch.setattr(steps_pg, "_mark_step", _mark)

    assert await steps_pg.delete_pg_cell_jobs_by_session("o", "n", "s1") == 1
    assert postgres == [
        ("ids", ("o", "n", "s1")),
        ("fence", "extraction", [JOB_ID]),
        ("wait", [12.5]),
        "begin",
        ("delete", [JOB_ID]),
        "mark",
        "commit",
    ]
    postgres.clear()
    assert await steps_pg.delete_pg_cell_jobs_by_session("o", "n", "s\x00") == 0
    assert postgres == []


async def test_a_session_saga_under_postgres_runs_the_jobs_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ran: list[str] = []

    def record(name: str) -> tuple[str, Any]:
        async def step(*args: Any) -> int:
            ran.append(name)
            return 0

        return name, step

    async def _do_step(*, step_name: str, step_fn: Any, **_: Any) -> Any:
        if step_name != "verify.residue":  # the census reads the stores: not this test's
            await step_fn()

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(
        saga, "SESSION_STEPS", tuple(record(n) for n, _ in saga_steps.SESSION_STEPS)
    )
    monkeypatch.setattr(saga, "_do_step", _do_step)
    scope = json.dumps({"namespace": "n", "session_id": "s1"})
    await saga._saga_session("o", scope, completed=set(), row=None, verify={})  # type: ignore[arg-type]
    assert ran == [n for n, _ in saga_steps.SESSION_STEPS]
