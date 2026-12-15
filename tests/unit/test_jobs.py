"""The jobs module's own logic (server/core/jobs.py) and its place in erasure: a payload's
index rows, the `pg_cell_jobs.delete` step's order and its two transactions around the wait,
and no such step in a ClickHouse-only saga. The statements run against Postgres in
tests/integration/test_jobs_pg.py."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID

import pytest

from server.core import jobs, pg
from server.core.errors import ValidationError
from server.erasure.app import saga_steps
from server.erasure.store import steps_pg

MEMORY_ID = UUID("00000000-0000-4000-8000-0000000000ab")


def test_a_payload_is_indexed_by_its_users_and_its_memories() -> None:
    payload = {
        "users": {"u2": "x", "u1": "y"},
        "memories": {"ns": {"u3": {str(MEMORY_ID).upper(): "text"}}},
        "step": 1,
    }
    index = jobs._indexed(payload, "-")
    # The id spelled as a redaction matches it.
    assert index.payload == {**payload, "memories": {"ns": {"u3": {str(MEMORY_ID): "text"}}}}
    assert index.users == ["u1", "u2"]
    assert (index.memory_namespaces, index.memory_users, index.memory_ids) == (
        ["ns"],
        ["u3"],
        [MEMORY_ID],
    )
    assert jobs._indexed({"step": 1}, "-") == jobs._Indexed({"step": 1}, [], [], [], [])


def test_a_jobs_own_user_is_named_in_its_users() -> None:
    """A job written under a user names that user in `users`, an empty map when it carries
    none of the user's content, so the user's erasure finds it through `job_users`."""
    assert jobs._indexed({"step": 1}, "u1") == jobs._Indexed(
        {"step": 1, "users": {"u1": {}}}, ["u1"], [], [], []
    )
    index = jobs._indexed({"users": {"u2": {"m": 1}}}, "u1")
    assert index.payload == {"users": {"u2": {"m": 1}, "u1": {}}}
    assert index.users == ["u1", "u2"]
    assert jobs._indexed({"users": {"u1": {"m": 1}}}, "u1").payload == {"users": {"u1": {"m": 1}}}


@pytest.mark.parametrize(
    "payload",
    [
        {"users": ["u1"]},
        {"users": []},
        {"users": None},
        {"memories": []},
        {"memories": {"ns": [str(MEMORY_ID)]}},
        {"memories": {"ns": {str(MEMORY_ID): "text"}}},
        {"memories": {"ns": {"u1": [str(MEMORY_ID)]}}},
        {"memories": {"ns": {"u1": {"not-a-uuid": "text"}}}},
        # One memory under two users: a redaction would scrub one copy only.
        {"memories": {"ns": {"u1": {str(MEMORY_ID): "a"}, "u2": {str(MEMORY_ID): "b"}}}},
    ],
)
def test_a_payload_of_another_shape_is_refused(payload: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        jobs._indexed(payload, "-")


def test_encoded_replaces_what_jsonb_refuses_in_content_and_never_in_identity() -> None:
    lone = "\ud800"
    payload = {
        "note": f"a{lone}b\x00",
        "nested": [{f"k\x00{lone}": ["x\x00"]}],
        "users": {"u1": {"messages": [f"hi\x00{lone}"], f"key{lone}": "v"}},
        "memories": {"ns": {"u1": {str(MEMORY_ID): "text\x00"}}},
    }
    assert jobs.encoded(payload) == {
        "note": "a?b?",
        "nested": [{"k??": ["x?"]}],
        "users": {"u1": {"messages": ["hi??"], "key?": "v"}},
        "memories": {"ns": {"u1": {str(MEMORY_ID): "text?"}}},
    }
    assert jobs.encoded({"delivery": {"last_error": "bad\x00"}}) == {
        "delivery": {"last_error": "bad?"}
    }
    # A user or namespace key is identity: left as it is, for the enqueue to refuse.
    named = {"users": {"u\x00": {}}, "memories": {f"n{lone}": {"u\x00": {}}}}
    assert jobs.encoded(named) == named


@pytest.mark.parametrize(
    "identity",
    [
        {"user_id": "u\x00"},
        {"session_id": "s\x00"},
        {"agent": "a\ud800"},
        {"namespace": "n\x00"},
        {"payload": {"users": {"u\x00": {"messages": []}}}},
        {"payload": {"memories": {"n\x00": {"u": {str(MEMORY_ID): "v"}}}}},
        {"payload": {"memories": {"n": {"u\ud800": {str(MEMORY_ID): "v"}}}}},
    ],
)
def test_a_job_whose_identity_postgres_cannot_store_is_refused(
    identity: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rewritten to `?`, its content would run and stay outside that user's erasure. Refused
    before any statement by each way a request writes a job, and skipped and counted by a
    moved queue's copy, so the step's page still passes."""

    def no_postgres() -> None:
        raise AssertionError("no statement is sent")

    monkeypatch.setattr(pg, "transaction", no_postgres)
    payload = identity.pop("payload", {"users": {"u": {}}})
    with pytest.raises(ValidationError):
        asyncio.run(jobs.enqueue("o", "k", payload, **identity))
    with pytest.raises(ValidationError):
        asyncio.run(jobs.enqueue("o", "k", payload, job_id=MEMORY_ID, **identity))
    new = jobs.NewJob("o", MEMORY_ID, "k", payload, **identity)
    with pytest.raises(ValidationError):
        asyncio.run(jobs.enqueue_many([new]))
    assert asyncio.run(jobs.copy(object(), [jobs.Carried(new, "ready")])) == (0, 1)


def test_a_copied_row_is_never_running() -> None:
    """No run survives the move, and two running rows of one serial key would fail every
    boot on `jobs_serial`."""
    new = jobs.NewJob("o", MEMORY_ID, "k", {}, serial_key="s")
    for state in ("running", "cancelled"):
        with pytest.raises(ValueError):
            asyncio.run(jobs.copy(object(), [jobs.Carried(new, state)]))


def test_claim_keys_refuses_a_kind_its_index_does_not_hold() -> None:
    """`jobs_due_by_key` holds the webhook and extraction kinds alone: another kind's keys
    would never be found, so its claims would starve."""
    with pytest.raises(ValueError):
        asyncio.run(jobs.claim_keys("instance_transfer", [("o", "k")], limit=1, lease_s=60))


def test_a_job_of_a_given_id_takes_no_dedup_key() -> None:
    with pytest.raises(ValueError):
        asyncio.run(jobs.enqueue("o", "k", {}, job_id=MEMORY_ID, dedup_key="d"))


def test_the_finished_sweep_refuses_an_unfinished_state() -> None:
    """A ready or running job has no `finished_at`: `sweep_enqueued` reaches it."""
    with pytest.raises(ValueError):
        asyncio.run(jobs.sweep("k", 60, limit=1, states=("done", "ready")))


@pytest.mark.parametrize("steps", [saga_steps.USER_STEPS, saga_steps.NAMESPACE_STEPS])
def test_the_jobs_step_runs_under_postgres_only_before_the_clickhouse_steps(
    steps: tuple[tuple[str, Any], ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    names = [s[0] for s in steps]
    assert names.index("pg_knowledge.delete") < names.index("pg_cell_jobs.delete")
    assert names.index("pg_cell_jobs.delete") < names.index("memory.tombstone")
    assert "pg_cell_jobs.delete" in saga_steps.PG_ONLY_STEPS
    assert steps_pg.PG_CENSUS["pg:loom.jobs"] == "pg_cell_jobs.delete"
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert "pg_cell_jobs.delete" in [s[0] for s in saga_steps.authority_steps(steps)]
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert "pg_cell_jobs.delete" not in [s[0] for s in saga_steps.authority_steps(steps)]


def _record(monkeypatch: pytest.MonkeyPatch, fenced: jobs.Fenced) -> list[Any]:
    """Each transaction, fence, wait, erase and step mark of a `pg_cell_jobs.delete` run."""
    done: list[Any] = []

    class _Conn:
        def transaction(self) -> contextlib.nullcontext[None]:
            return contextlib.nullcontext()

    @contextlib.asynccontextmanager
    async def _dedicated(**_: Any) -> AsyncIterator[_Conn]:
        done.append("begin")
        yield _Conn()
        done.append("commit")

    async def _fence(conn: Any, org: str, scope: Any) -> jobs.Fenced:
        done.append(("fence", scope))
        return fenced

    async def _wait(leases: list[float]) -> None:
        done.append(("wait", leases))

    async def _erase(conn: Any, org: str, got: jobs.Fenced, **scope: Any) -> int:
        assert got is fenced
        done.append(("erase", scope))
        return 3

    async def _mark(conn: Any, org: str) -> None:
        done.append("mark")

    async def _finished(org: str, **scope: Any) -> int:
        done.append(("finished", scope))
        return 2

    monkeypatch.setattr(pg, "dedicated", _dedicated)
    monkeypatch.setattr(jobs, "erase_finished", _finished)
    monkeypatch.setattr(pg, "wait_out", _wait)
    monkeypatch.setattr(jobs, "fence_user", _fence)
    monkeypatch.setattr(jobs, "fence_namespaces", _fence)
    monkeypatch.setattr(jobs, "erase_fenced", _erase)
    monkeypatch.setattr(steps_pg, "_mark_step", _mark)
    return done


def test_the_step_fences_waits_out_the_runs_then_erases_and_marks_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The scope's quiet finished jobs go first, in batches of their own, so the fence locks
    only what is left. The fence commits before the wait, and the step is marked only in
    the transaction that erases: a run of the step after a crash between the two fences
    and waits again."""
    fenced = jobs.Fenced(dropped=[UUID(int=1)], kept=[UUID(int=2)], leases=[12.5])
    done = _record(monkeypatch, fenced)
    assert asyncio.run(steps_pg.delete_pg_cell_jobs_by_user("o", "u1")) == 5
    assert done == [
        ("finished", {"namespaces": None, "user_id": "u1"}),
        "begin",
        ("fence", "u1"),
        "commit",
        ("wait", [12.5]),
        "begin",
        ("erase", {"namespaces": None, "user_id": "u1"}),
        "mark",
        "commit",
    ]
    done.clear()
    assert asyncio.run(steps_pg.delete_pg_cell_jobs_by_namespace("o", ["b", "a", "b"])) == 5
    assert done[0] == ("finished", {"namespaces": ["a", "b"], "user_id": None})
    assert done[2] == ("fence", ["a", "b"])
    assert done[6] == ("erase", {"namespaces": ["a", "b"], "user_id": None})


def _job(deadline: float) -> jobs.Job:
    return jobs.Job("o", MEMORY_ID, "k", "", {}, 1, 1, deadline)


async def test_a_run_whose_renewal_finds_its_job_lost_is_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The fence a lease gives: the block stops at the renewal that finds the token moved."""
    renewals: list[jobs.Job] = []

    async def renew(job: jobs.Job, lease_s: float, **_: Any) -> jobs.Job:
        renewals.append(job)
        if len(renewals) == 2:
            raise jobs.JobLost("taken")
        return job

    monkeypatch.setattr(jobs, "renew", renew)
    reached = []
    with pytest.raises(jobs.JobLost):
        async with jobs.renewed(_job(time.monotonic() + 60), 0.06):
            await asyncio.sleep(1)
            reached.append("end")  # never: the second renewal cancels the block
    assert reached == [] and len(renewals) == 2


async def test_a_run_keeps_renewing_through_an_outage_until_half_its_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Renewals are tried again through an outage, every twelfth of the lease after the
    first fails, and the run is given up half a lease after its last renewal: before its
    lease ends, so no other claim takes the job while it still runs."""
    renewals: list[float] = []

    async def renew(job: jobs.Job, lease_s: float, **_: Any) -> jobs.Job:
        renewals.append(time.monotonic())
        raise pg.PostgresUnavailableError("down")

    monkeypatch.setattr(jobs, "renew", renew)
    lease_s = 1.2
    started = time.monotonic()
    with pytest.raises(jobs.JobLost):
        async with jobs.renewed(_job(started + lease_s), lease_s):
            await asyncio.sleep(5)
    ran = time.monotonic() - started
    # Tried at a sixth of the lease, then each twelfth until half of it: 0.2, 0.3, 0.4, 0.5.
    assert len(renewals) >= 3
    assert lease_s / 2 - 0.05 <= ran < lease_s
    # A block that ends before a renewal is lost is left as it ended.
    async with jobs.renewed(_job(time.monotonic() + 60), 60) as held:
        pass
    assert not held.lost


async def test_a_run_past_half_its_lease_is_given_up_without_waiting_out_a_pause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A renewal pause (a sixth of the lease, 20 s here) never carries the run past the
    point where it is given up."""

    async def renew(job: jobs.Job, lease_s: float, **_: Any) -> jobs.Job:
        raise pg.PostgresUnavailableError("down")

    monkeypatch.setattr(jobs, "renew", renew)
    started = time.monotonic()
    with pytest.raises(jobs.JobLost):
        # Its last renewal was a little under half a lease ago.
        async with jobs.renewed(_job(started + 60.3), 120):
            await asyncio.sleep(30)
    assert time.monotonic() - started < 5


async def test_a_renewal_the_run_made_itself_keeps_it_going_through_an_outage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A part's send renews the job too (`instance_jobs._JobRun.put_part`): the run is given
    up half a lease after that renewal, not after the last one the renewer made."""

    async def renew(job: jobs.Job, lease_s: float, **_: Any) -> jobs.Job:
        raise pg.PostgresUnavailableError("down")

    monkeypatch.setattr(jobs, "renew", renew)
    lease_s = 12
    # Half a lease passes 0.5 s from now: the renewer sleeps until then.
    async with jobs.renewed(_job(time.monotonic() + lease_s / 2 + 0.5), lease_s) as held:
        await asyncio.sleep(0.1)
        held.job = _job(time.monotonic() + lease_s)  # the send's renewal
        await asyncio.sleep(0.6)
    assert not held.lost


async def test_a_run_that_stopped_renewing_is_not_cancelled_once_its_job_ended(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run writes its job's end, then still drops what it must: no renewal finding the
    job ended cancels that."""

    renewals = []

    async def renew(job: jobs.Job, lease_s: float, **_: Any) -> jobs.Job:
        renewals.append(job)
        await asyncio.sleep(0.03)
        raise jobs.JobLost("ended")

    monkeypatch.setattr(jobs, "renew", renew)
    async with jobs.renewed(_job(time.monotonic() + 60), 0.6) as held:
        await asyncio.sleep(0.11)  # the first renewal, at 0.1 s, is under way
        held.stop()  # then the run writes its job's end, which that renewal finds
        await asyncio.sleep(0.1)
    assert len(renewals) == 1 and not held.lost
