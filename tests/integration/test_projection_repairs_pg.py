"""Projection failures under the Postgres authority (server/memory/app/projection_failures.py,
server/memory/store/pg_projection_repairs.py), on a database of the test's own
(LOOM_PG_DSN): a failure is recorded as a job and listed as the failure it holds; an
intent waits for its writer's flush, which withdraws it; a resolve ends a run's job under
it; the op's retry leaves a failure the worker runs; a run ends its job by its outcome; a
user's erasure deletes the writer's failures; the org-wide list reads its index; an intent
writes little WAL; and the first boot copies the active and abandoned failures, whose read
runs against the ClickHouse of the run (LOOM_CH_HOST)."""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.auth.context import OrgScopeFilter
from server.core import jobs, mode_steps, pg
from server.core.ch import get_client
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import steps_pg
from server.memory.app import projection_failures as pf
from server.memory.app import projection_repair_boot
from server.memory.store import pg_projection_repairs as pg_repairs
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

ORG, NS = "o", "n"
KIND = pg_repairs.KIND


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")

        async def not_erasing(*_: Any, **__: Any) -> bool:
            return False

        monkeypatch.setattr("server.memory.store.conflict_resolver.under_erasure", not_erasing)
        try:
            yield target
        finally:
            await pg.close_pool()


async def _record(projection: str = pf.EDGES_CLOSE, **kw: Any) -> str:
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": NS,
        "agent": "a",
        "projection": projection,
        "source_operation": "memory.set",
        "source_resource_id": "src",
        "memory_keys": ["k"],
        "error": RuntimeError("boom"),
        "payload": {"memory_id": "m"},
        "user_id": "u1",
        **kw,
    }
    return await pf.record_projection_failure(**fields)


async def _job(failure_id: str) -> dict[str, Any]:
    row = await pg.fetchrow("SELECT * FROM loom.jobs WHERE id = $1", uuid.UUID(failure_id))
    assert row is not None
    return dict(row)


async def _claim(limit: int = 10) -> list[jobs.Job]:
    _, taken = await jobs.claim(KIND, limit=limit, lease_s=60)
    return taken


async def test_a_failure_is_recorded_as_a_job_and_listed_as_it(dsn: str) -> None:
    failure_id = await _record()
    await _record(pf.FOLLOW_ROWS, namespace="m", payload={"pairs": [["a", "b"]]})

    job = await _job(failure_id)
    assert {k: job[k] for k in ("org", "kind", "namespace", "agent", "user_id", "state")} == {
        "org": ORG,
        "kind": KIND,
        "namespace": NS,
        "agent": "a",
        "user_id": "u1",
        "state": "ready",
    }
    assert job["summary"] == {
        "projection": pf.EDGES_CLOSE,
        "error_type": "RuntimeError",
        "source_operation": "memory.set",
    }
    assert job["payload"]["users"] == {"u1": {"memory_id": "m", "user_id": "u1"}}
    users = await pg.fetch("SELECT user_id FROM loom.job_users WHERE job_id = $1", job["id"])
    assert [u["user_id"] for u in users] == ["u1"]

    (listed,) = await pf.list_projection_failures(org=ORG, namespace=NS)
    assert listed == pf.ProjectionFailureRow(
        failure_id=failure_id,
        org=ORG,
        namespace=NS,
        agent="a",
        projection=pf.EDGES_CLOSE,
        source_operation="memory.set",
        source_resource_id="src",
        memory_keys=["k"],
        error_type="RuntimeError",
        error_message="boom",
        payload={"memory_id": "m", "user_id": "u1"},
        status="active",
        created_at=listed.created_at,
    )
    assert "-" in failure_id  # dashed, as the ClickHouse row's
    org_wide = await pf.list_projection_failures(org=ORG, projection=pf.FOLLOW_ROWS)
    assert [r.namespace for r in org_wide] == ["m"]
    assert await pf.list_projection_failures(org=ORG, status="resolved") == []


async def test_an_intent_waits_for_its_writer_s_flush(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app import intent_marks

    monkeypatch.setattr(intent_marks, "FLUSH_S", 10.0)  # the conftest shortens it
    plain = await _record()
    intent = await _record(pf.EDGES_DROP_UNDECLARED, payload={"versions": {"m": 1}}, intent=True)
    graced = await _record(pf.FOLLOW_OWED, payload={"pairs": [["a", "b"]]})

    (taken,) = await _claim()
    assert str(taken.id) == plain
    for failure_id, wait in ((intent, 20), (graced, pf.OWED_GRACE_S)):
        job = await _job(failure_id)
        assert job["lease_until"] - job["created_at"] == pytest.approx(
            timedelta(seconds=wait), abs=timedelta(seconds=2)
        )


async def test_the_flush_deletes_unstarted_intents_and_cancels_a_running_one(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app import intent_marks

    monkeypatch.setattr(intent_marks, "FLUSH_S", 0)
    unstarted = await _record(pf.EDGES_DROP_UNDECLARED, intent=True)
    running = await _record(pf.EDGES_DROP_UNDECLARED, intent=True)
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() + interval '1 hour' WHERE id = $1",
        uuid.UUID(unstarted),
    )
    (taken,) = await _claim()
    assert str(taken.id) == running

    await pf.withdraw_intents({ORG: {unstarted, running}})

    left = {str(r["id"]): r["state"] for r in await pg.fetch("SELECT id, state FROM loom.jobs")}
    assert left == {running: "cancelled"}
    with pytest.raises(jobs.JobLost):
        await jobs.complete(taken)
    # A flushed intent does not list as resolved.
    assert await pf.list_projection_failures(org=ORG, status="") == []
    assert await pf.sweep_repairs() == 0  # its run may still send until its lease ends
    await pg.execute("UPDATE loom.jobs SET lease_until = now() - interval '1 day'")
    assert await pf.sweep_repairs() == 1


async def test_a_resolve_ends_the_job_a_run_holds(dsn: str) -> None:
    failure_id = await _record()
    (taken,) = await _claim()

    assert await pf.mark_projection_failures_resolved(org=ORG, failure_ids=[failure_id]) == 1

    job = await _job(failure_id)
    assert (job["state"], job["token"]) == ("done", taken.token + 1)
    with pytest.raises(jobs.JobLost):
        await jobs.complete(taken)
    claimed = pf._claimed(taken)
    with pytest.raises(jobs.JobLost):
        await pf._update_payload(claimed, {"landed": True}, ch=None)
    (resolved,) = await pf.list_projection_failures(org=ORG, status="resolved")
    assert resolved.failure_id == failure_id and resolved.resolved_at is not None


async def test_a_scope_leaves_out_a_namespace_it_hides(dsn: str) -> None:
    hidden = await _record(namespace="priv")
    shown = await _record(namespace="open")
    scope = OrgScopeFilter(accessible=True, where="", params={"ns_hidden": ["priv"]})
    named = OrgScopeFilter(accessible=True, where="", params={"ns_list": ["open"]})

    for one in (scope, named):
        listed = await pf.list_projection_failures(org=ORG, scope=one)
        assert [r.failure_id for r in listed] == [shown]
        assert await pf.list_projection_failures(org=ORG, namespace="priv", scope=one) == []
    await pf.mark_projection_failures_resolved(org=ORG, failure_ids=[hidden, shown], scope=scope)

    states = {str(r["id"]): r["state"] for r in await pg.fetch("SELECT id, state FROM loom.jobs")}
    assert states == {hidden: "ready", shown: "done"}


async def test_the_op_retries_a_waiting_failure_at_once_and_leaves_a_running_one(
    dsn: str,
) -> None:
    held = await _record(pf.FOLLOW_ROWS, payload={"pairs": []})
    (taken,) = await _claim()
    waiting = await _record(pf.FOLLOW_ROWS, payload={"pairs": []})
    await pg.execute(  # backing off after a failed run
        "UPDATE loom.jobs SET lease_until = now() + interval '1 hour' WHERE id = $1",
        uuid.UUID(waiting),
    )

    results = await pf.retry_projection_failures(org=ORG)

    by_id = {r.failure_id: (r.retried, r.reason) for r in results}
    assert by_id == {waiting: (True, "malformed_payload"), held: (False, "pending")}
    assert (await _job(waiting))["state"] == "failed"
    left = await _job(held)
    assert (left["state"], left["token"]) == ("running", taken.token)


async def test_a_run_ends_its_job_by_its_outcome(dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "projection_repair_interval_seconds", 300)
    malformed = await _record(pf.FOLLOW_ROWS, payload={"pairs": []})
    unsupported = await _record("memory_evidence")

    results = await pf.repair_due(10, refused=[], ch=object())

    assert sorted((r.failure_id, r.reason) for r in results) == sorted(
        [(malformed, "malformed_payload"), (unsupported, "unsupported_projection")]
    )
    given_up = await _job(malformed)
    assert (given_up["state"], given_up["last_error"]) == ("failed", "malformed_payload")
    waiting = await _job(unsupported)
    assert (waiting["state"], waiting["last_error"]) == ("ready", "unsupported_projection")
    assert waiting["lease_until"] > datetime.now(UTC) + timedelta(seconds=290)
    (abandoned,) = await pf.list_projection_failures(org=ORG, status="abandoned")
    assert abandoned.error_message == "boom; abandoned: malformed_payload"
    assert await pf.repair_due(10, refused=[], ch=object()) == []


async def test_a_user_erasure_deletes_the_writer_s_failures(dsn: str) -> None:
    await _record()
    bob = await _record(user_id="u2")
    await steps_pg.delete_pg_cell_jobs_by_user(ORG, "u1")
    assert (await steps_pg.pg_residue(ORG, "user_id", "u1"))["pg:loom.jobs"] == 0
    assert [r.failure_id for r in await pf.list_projection_failures(org=ORG)] == [bob]


async def test_the_list_reads_its_index(dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    for n in range(300):
        await _record(namespace=f"n{n % 30}")
    await pg.execute("ANALYZE loom.jobs")
    sent: list[tuple[str, tuple[Any, ...]]] = []
    fetch = pg.fetch

    async def capture(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return await fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", capture)
    assert len(await pf.list_projection_failures(org=ORG, limit=10)) == 10
    assert len(await pf.list_projection_failures(org=ORG, namespace="n3", limit=5)) == 5
    monkeypatch.setattr(pg, "fetch", fetch)

    plans = []
    for sql, args in sent:
        async with pg.transaction() as conn:
            # A table this small is read whole; the plan shows which index fits the read.
            await conn.execute("SET LOCAL enable_seqscan = off")
            plans.append(str(await conn.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", *args)))
    assert "jobs_repair_by_org" in plans[0]
    assert "jobs_by_namespace_kind" in plans[1]


async def test_an_intent_writes_little_wal(dsn: str) -> None:
    await pg.execute("CHECKPOINT")
    start = await pg.fetchval("SELECT pg_current_wal_lsn()")
    ids = [
        await _record(pf.EDGES_DROP_UNDECLARED, payload={"versions": {"m": 1}}, intent=True)
        for _ in range(1000)
    ]
    await pf.withdraw_intents({ORG: set(ids)})
    written = await pg.fetchval("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1)", start)
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs") == 0
    assert written / len(ids) <= 3 * 1024, written / len(ids)


def _ch_row(org: str, n: int, status: str, **kw: Any) -> dict[str, Any]:
    return {
        "failure_id": uuid.UUID(int=n),
        "org": org,
        "namespace": NS,
        "agent": "a",
        "projection": kw.pop("projection", pf.EDGES_CLOSE),
        "source_operation": "memory.set",
        "source_resource_id": "src",
        "memory_keys": ["k"],
        "error_type": "RuntimeError",
        "error_message": kw.pop("error_message", "boom"),
        "payload": json.dumps({"user_id": kw.pop("user_id", "u1"), "memory_id": "m"}),
        "status": status,
        "created_at": datetime(2026, 9, 12, 10, 0) + timedelta(seconds=n),
        **kw,
    }


async def test_the_first_boot_copies_the_active_and_abandoned_failures_once(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = [
        _ch_row(ORG, 1, "active"),
        _ch_row(ORG, 2, "resolved"),
        _ch_row(ORG, 3, "abandoned", error_message="boom; abandoned: malformed_payload"),
        _ch_row(ORG, 4, "active", projection=pf.FOLLOW_OWED),
        _ch_row(ORG, 5, "active", user_id="erased"),
    ]
    clears: list[bool] = []

    async def carried(ch: Any, after: Any, limit: int) -> list[dict[str, Any]]:
        kept = [
            r
            for r in rows
            if r["status"] != "resolved"
            and (after is None or r["failure_id"] > uuid.UUID(after[4]))
        ]
        return kept[:limit]

    async def clear(ch: Any) -> None:
        clears.append(True)

    monkeypatch.setattr(pf, "carried_failures", carried)
    monkeypatch.setattr(pf, "clear_failures", clear)
    monkeypatch.setattr(projection_repair_boot, "_PAGE", 2)
    step = projection_repair_boot.mode_step(None, Unfinished(users=frozenset({(ORG, "erased")})))
    name = "queue_carried:memory_projection_failures"

    copied = await mode_steps.run_once(name, step.page, step.clear)
    again = await mode_steps.run_once(name, step.page, step.clear)

    assert (copied, again, clears) == (3, 0, [True])
    by_id = {r["id"].int: r for r in await pg.fetch("SELECT * FROM loom.jobs")}
    assert sorted(by_id) == [1, 3, 4]
    assert by_id[1]["state"] == "ready"
    assert (by_id[3]["state"], by_id[3]["last_error"]) == ("failed", "malformed_payload")
    assert by_id[4]["lease_until"] == datetime(2026, 9, 12, 10, 0, 4, tzinfo=UTC) + timedelta(
        seconds=pf.OWED_GRACE_S
    )
    statuses = {
        r.failure_id: r.status for r in await pf.list_projection_failures(org=ORG, status="")
    }
    assert statuses == {
        str(uuid.UUID(int=1)): "active",
        str(uuid.UUID(int=3)): "abandoned",
        str(uuid.UUID(int=4)): "active",
    }


async def test_the_copy_reads_the_active_and_abandoned_failures_in_key_order() -> None:
    """Against the run's ClickHouse, in an org of the test's own."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("needs LOOM_CH_HOST")
    org = f"pf-copy-{uuid.uuid4().hex[:8]}"
    ch = get_client()
    await ch.connect()
    try:
        rows = [_ch_row(org, n, s) for n, s in enumerate(("active", "resolved", "abandoned"), 1)]
        await ch.insert("loom.memory_projection_failures", rows, settings={"async_insert": 0})
        start = [org, "", "", "1970-01-01 00:00:00", str(uuid.UUID(int=0))]
        read = [r for r in await pf.carried_failures(ch, start, 100) if r["org"] == org]
        assert [(r["failure_id"], r["status"]) for r in read] == [
            (uuid.UUID(int=1), "active"),
            (uuid.UUID(int=3), "abandoned"),
        ]
        past = await pf.carried_failures(ch, pf.carried_key(read[0]), 1)
        assert [r["failure_id"] for r in past] == [uuid.UUID(int=3)]
    finally:
        await ch.execute(
            "DELETE FROM loom.memory_projection_failures WHERE org = {org:String}",
            params={"org": org},
        )
        await ch.disconnect()
