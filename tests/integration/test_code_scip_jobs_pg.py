"""Compiler-tier uploads kept as Postgres jobs, on a database of the test's own
(LOOM_PG_DSN), with the ClickHouse side (the parts, the watermark, the apply's writes) in
memory: an upload is a `code_scip` job that falls due with its last part, a hash row per
part, the upload's lease reported to an erasure in every state, the byte cap, the status,
the apply's claim, its lease per write phase, its longer lease on a running job when a store
does not answer, its hand-back at the pass's end and its attempts cap, the retry, the
retention sweep, the org deletion, and a batch the first boot carried: its later parts, and
the size its apply reads before any part
(server/code/store/index/pg_scip_jobs.py, server/code/app/ingest.py,
server/code/workers/scip_apply.py, server/code/workers/pg_retention_sweep.py)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import threading
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from typing import Any

import pytest

from server.code.api.models_ingest import CodeScipIngestInput, CodeScipStatusInput
from server.code.app import ingest as h
from server.code.app.index import erasing, scip_delta
from server.code.domain.index.scip_jobs import KIND, job_id
from server.code.store import index as store_index
from server.code.store.index import pg_scip_jobs
from server.code.workers import scip_apply
from server.core import jobs, org_registry, pg, rmt_carry
from server.core.errors import (
    BackendTimeoutError,
    ErasureRunningError,
    LoomServerError,
    NotFoundError,
    OverloadedError,
    ValidationError,
)
from server.erasure.store import org_scope, steps_pg
from server.settings import settings
from server.workers import pass_context, registry
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

_REACHED = erasing._reached  # the ledger read, which the fixture replaces

ORG, NS = "o", "code-x"
SHA = "a" * 40
DELTA = '{"commit": "' + SHA + '", "files": []}'


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


class _ClickHouse:
    """The parts as code_scip_parts holds them (every upload kept), the watermark writes and
    the apply's write phases, each with the lease end its inserts were sent under."""

    def __init__(self) -> None:
        self.parts: list[dict[str, Any]] = []
        self.reads = 0
        self.states: list[tuple[str, str, str]] = []
        self.sent_by: list[float | None] = []  # `lease_writes_end` of each part write
        self.phase_ends: list[float | None] = []  # of each apply write phase
        self.phases = 1
        self.hold: asyncio.Event | None = None  # a part write waits here when set
        self.held = asyncio.Event()
        self.arrived: asyncio.Queue[int] = asyncio.Queue()  # each held write's seq
        self.between: Callable[[int], Awaitable[None]] | None = None  # after each phase
        self.decoded_in: list[bool] = []  # whether each decode ran off the main thread
        self.sized: list[dict[int, str]] = []  # the parts each size read named

    async def insert_scip_part(
        self, org: str, ns: str, batch_id: str, seq: int, payload: str, payload_hash: str
    ) -> None:
        self.sent_by.append(rmt_carry.lease_writes_end())
        if self.hold is not None:
            self.held.set()
            self.arrived.put_nowait(seq)
            await self.hold.wait()
        self.parts.append(
            {"ns": ns, "batch_id": batch_id, "seq": seq, "payload": payload, "hash": payload_hash}
        )

    async def scip_parts_named(
        self, org: str, ns: str, batch_id: str, hashes: list[str]
    ) -> list[dict[str, Any]]:
        self.reads += 1
        return [
            {"seq": p["seq"], "payload": p["payload"], "payload_hash": p["hash"]}
            for p in self.parts
            if p["ns"] == ns and p["batch_id"] == batch_id and p["hash"] in hashes
        ]

    async def scip_parts_bytes(
        self, org: str, ns: str, batch_id: str, parts: dict[int, str]
    ) -> int:
        self.sized.append(dict(parts))
        stored = {
            (p["seq"], p["hash"]): len(p["payload"].encode())
            for p in self.parts
            if p["ns"] == ns and p["batch_id"] == batch_id
        }
        return sum(n for (seq, digest), n in stored.items() if parts.get(seq) == digest)

    async def set_state(self, org: str, ns: str, key: str, value: str, **_: Any) -> None:
        self.states.append((ns, key, value))

    async def apply_delta(
        self,
        repo: Any,
        org: str,
        ns: str,
        delta: Any,
        *,
        tier: str,
        leased: Callable[[], AbstractAsyncContextManager[Any]],
    ) -> scip_delta.ScipApplyStats:
        for n in range(self.phases):
            async with leased():
                self.phase_ends.append(rmt_carry.lease_writes_end())
            if self.between is not None:
                await self.between(n)
        return scip_delta.ScipApplyStats(files=1)


@pytest.fixture
async def ch(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_ClickHouse]:
    fake = _ClickHouse()
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "code_intel_enabled", True)
        monkeypatch.setattr(h, "CodeRepo", lambda: fake)
        monkeypatch.setattr(store_index, "CodeRepo", lambda: fake)
        monkeypatch.setattr(scip_delta, "apply_delta", fake.apply_delta)
        decode = scip_apply._decode

        def _decode(parts: Any) -> Any:
            fake.decoded_in.append(threading.current_thread() is not threading.main_thread())
            return decode(parts)

        monkeypatch.setattr(scip_apply, "_decode", _decode)

        async def not_erased(org: str, ns: str) -> bool:
            return False

        async def work_refused() -> list[str]:
            return []

        monkeypatch.setattr(erasing, "_reached", not_erased)
        monkeypatch.setattr(org_registry, "work_refused", work_refused)
        try:
            yield fake
        finally:
            await pg.close_pool()


def _batch() -> str:
    return str(uuid.uuid4())


async def _upload(
    batch: str,
    seq: int,
    total: int = 2,
    payload: str | None = None,
    ns: str = NS,
    org: str = ORG,
    commit: str = SHA,
) -> Any:
    if payload is None:
        payload = _parts(total)[seq]
    return await h.handle_code_scip_ingest(
        CodeScipIngestInput(
            org=org,
            namespace=ns,
            batch_id=batch,
            seq=seq,
            total_parts=total,
            commit_sha=commit,
            payload=payload,
        )
    )


def _parts(total: int) -> list[str]:
    """DELTA cut into `total` parts."""
    size = -(-len(DELTA) // total)
    return [DELTA[i * size : (i + 1) * size] for i in range(total)]


async def _status(batch: str, ns: str = NS, org: str = ORG) -> Any:
    return await h.handle_code_scip_status(
        CodeScipStatusInput(org=org, namespace=ns, batch_id=batch)
    )


async def _job(batch: str, ns: str = NS, org: str = ORG) -> Any:
    return await pg.fetchrow(
        "SELECT * FROM loom.jobs WHERE org = $1 AND id = $2", org, job_id(KIND, batch, ns)
    )


async def _due(batch: str, ns: str = NS, org: str = ORG) -> str:
    """The job's `lease_until` as Postgres writes it ('infinity': never due)."""
    return str(
        await pg.fetchval(
            "SELECT lease_until::text FROM loom.jobs WHERE org = $1 AND id = $2",
            org,
            job_id(KIND, batch, ns),
        )
    )


async def _hashes(batch: str, ns: str = NS) -> dict[int, tuple[str, int | None]]:
    rows = await pg.fetch(
        "SELECT seq, payload_hash, bytes FROM loom.job_part_hashes WHERE org = $1 AND job_id = $2",
        ORG,
        job_id(KIND, batch, ns),
    )
    return {r["seq"]: (r["payload_hash"], r["bytes"]) for r in rows}


async def _claim() -> list[jobs.Job]:
    return (await jobs.claim(KIND, limit=1, lease_s=60))[1]


async def _apply_pass() -> scip_apply.CodeScipApplyResult:
    result = scip_apply.CodeScipApplyResult()
    await scip_apply._run(result)
    return result


async def _supervised_pass(
    cursor: str = "",
) -> tuple[scip_apply.CodeScipApplyResult, pass_context.PassContext]:
    """A pass as the supervisor runs it, given the cursor the last one left."""
    ctx = pass_context.begin(scip_apply.WORKER, resume_cursor=cursor)
    try:
        return await _apply_pass(), ctx
    finally:
        pass_context.clear()


async def _carry(ch: _ClickHouse, batch: str, parts: dict[int, str], total: int = 2) -> None:
    """A batch a ClickHouse-only build staged with these parts, carried by the boot."""
    for seq, payload in parts.items():
        ch.parts.append(
            {"ns": NS, "batch_id": batch, "seq": seq, "payload": payload, "hash": _sha(payload)}
        )
    carried = pg_scip_jobs.Carried(
        org=ORG,
        namespace=NS,
        state="ready",
        batch=pg_scip_jobs.Batch(batch, SHA, "", total, ""),
        error="",
        created_at=datetime.now(UTC),
        parts={seq: _sha(payload) for seq, payload in parts.items()},
    )
    async with pg.transaction() as conn:
        assert await pg_scip_jobs.carry(conn, [carried]) == 1
        assert await pg_scip_jobs.carry(conn, [carried]) == 0  # a page done again


def _lease_left(fenced: jobs.Fenced) -> list[float]:
    return sorted(fenced.leases)


async def _fence(ns: str = NS) -> jobs.Fenced:
    """An erasure's fence, rolled back: only the leases it reports are read."""
    async with pg.transaction() as conn:
        fenced = await jobs.fence_namespaces(conn, ORG, [ns])
        raise _RolledBack(fenced)


class _RolledBack(Exception):
    def __init__(self, fenced: jobs.Fenced) -> None:
        self.fenced = fenced


async def _leases(ns: str = NS) -> list[float]:
    try:
        await _fence(ns)
    except _RolledBack as e:
        return _lease_left(e.fenced)
    raise AssertionError("unreachable")


async def test_an_upload_is_a_job_due_once_its_last_part_is_recorded(ch: _ClickHouse) -> None:
    batch = _batch()
    first = await _upload(batch, 0)
    assert (first.parts_received, first.total_parts, first.complete) == (1, 2, False)
    job = await _job(batch)
    assert (job["kind"], job["namespace"], job["state"]) == (KIND, NS, "ready")
    assert job["serial_key"] == job["fair_key"] == NS
    assert await _due(batch) == "infinity"
    assert job["payload"] == {
        "batch_id": batch,
        "commit_sha": SHA,
        "base_sha": "",
        "total_parts": 2,
        "producer": "",
        "parts_in": "clickhouse",
        "received": 1,
        "bytes": len(_parts(2)[0]),
        "handed_back": 0,
    }
    assert await _claim() == []  # an incomplete batch is not due

    last = await _upload(batch, 1)
    assert (last.parts_received, last.complete) == (2, True)
    job = await _job(batch)
    assert job["lease_until"] == job["created_at"]  # due in the order batches were created
    assert (await _status(batch)).status == "pending"
    result = await _apply_pass()
    assert result.batches_applied == 1 and ch.decoded_in == [True]
    assert ch.states == [(NS, "scip_commit", SHA)]
    status = await _status(batch)
    assert (status.status, status.parts_received, status.total_parts) == ("applied", 2, 2)
    assert status.applied_at and status.commit_sha == SHA
    with pytest.raises(NotFoundError):
        await _status(batch, ns="code-y")


async def test_the_kinds_name_two_jobs_and_another_kinds_row_is_not_touched(
    ch: _ClickHouse,
) -> None:
    batch = _batch()
    assert job_id("code_scip", batch, NS) != job_id("code_paths", batch, NS)
    assert job_id("code_scip", batch, NS) != job_id("code_scip", batch, "code-y")
    await pg.execute(
        "INSERT INTO loom.jobs (org, id, kind, namespace, payload, state) "
        "VALUES ($1, $2, 'code_paths', $3, '{}', 'failed')",
        ORG,
        job_id(KIND, batch, NS),
        NS,
    )
    with pytest.raises(NotFoundError):
        await _upload(batch, 0)
    with pytest.raises(NotFoundError):
        await _status(batch)
    assert not await pg_scip_jobs.retry(ORG, NS, batch)
    job = await _job(batch)
    assert (job["kind"], job["state"], job["payload"]) == ("code_paths", "failed", {})
    assert ch.parts == [] and await _hashes(batch) == {}


async def test_hash_rows_follow_reuploads_and_the_batchs_part_count(ch: _ClickHouse) -> None:
    batch = _batch()
    await _upload(batch, 0, total=3, payload="aa")
    size_one = len(str((await _job(batch))["payload"]))
    await _upload(batch, 1, total=3, payload="bbb")
    await _upload(batch, 1, total=3, payload="cccc")  # a re-upload: its row, not a new one
    assert await _hashes(batch) == {0: (_sha("aa"), 2), 1: (_sha("cccc"), 4)}
    job = await _job(batch)
    assert (job["payload"]["received"], job["payload"]["bytes"]) == (2, 6)
    assert len(str(job["payload"])) == size_one  # no map of parts: one size at any count

    # A smaller part count drops the parts past it; a larger one keeps the counts.
    done = await _upload(batch, 0, total=1, payload="aa")
    assert (done.parts_received, done.total_parts, done.complete) == (1, 1, True)
    assert await _hashes(batch) == {0: (_sha("aa"), 2)}
    assert (await _job(batch))["payload"]["bytes"] == 2
    # A re-upload with a larger part count takes the due job out of the claim's reach.
    again = await _upload(batch, 0, total=2, payload="aa")
    assert (again.parts_received, again.complete) == (1, False)
    assert await _due(batch) == "infinity"
    assert await _claim() == []

    # Outside ready, a part past the batch's count is not recorded.
    await _upload(batch, 1, total=2, payload="dd")
    (run,) = await _claim()
    late = await _upload(batch, 2, total=3, payload="ee")
    assert (late.parts_received, late.total_parts) == (2, 2)
    assert sorted(await _hashes(batch)) == [0, 1]
    await jobs.complete(run)


async def test_the_upload_lease_is_reported_in_every_state(ch: _ClickHouse) -> None:
    """A part write held between its lease and its record: the fence reports the upload's
    lease for a ready, a running and a done job, and the write is sent under it."""
    ready, running, done = _batch(), _batch(), _batch()
    for batch in (running, done):
        await _upload(batch, 0, total=1, payload=DELTA)
    claimed = await jobs.claim(KIND, limit=1, lease_s=1)
    await jobs.complete(claimed[1][0])
    (run,) = await _claim()
    assert {str(claimed[1][0].payload["batch_id"]), str(run.payload["batch_id"])} == {
        done,
        running,
    }
    for batch in (ready, running, done):
        ch.hold, ch.held = asyncio.Event(), asyncio.Event()
        upload = asyncio.create_task(_upload(batch, 0, total=2))
        await ch.held.wait()
        leases = await _leases()
        ch.hold.set()
        await upload
        # the run's lease (60 s) and the upload's (60 s); the done job's upload (60 s)
        assert leases and all(50 < s <= 60 for s in leases), (batch, leases)
    assert all(end is not None for end in ch.sent_by)
    await jobs.complete(run)


async def test_a_write_its_lease_no_longer_covers_is_refused_unsent(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_scip_jobs, "UPLOAD_LEASE_S", 0.0)
    with pytest.raises(OverloadedError) as e:
        await _upload(_batch(), 0)
    assert e.value.extra["retry_after_s"] == 1
    assert "do not repeat" not in str(e.value)
    assert ch.parts == []


async def test_a_reupload_during_a_run_keeps_the_runs_lease_and_batch(ch: _ClickHouse) -> None:
    batch = _batch()
    await _upload(batch, 0, total=1, payload=DELTA)
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=120)
    before = await _job(batch)
    for payload in ("{}", DELTA):
        reply = await _upload(batch, 0, total=3, payload=payload)
        assert (reply.parts_received, reply.total_parts) == (1, 1)
        assert (await _hashes(batch))[0][0] == _sha(payload)
    after = await _job(batch)
    assert after["lease_until"] == before["lease_until"]
    assert after["payload"]["total_parts"] == 1
    assert await _claim() == []
    assert all(110 < s <= 120 for s in await _leases())  # the run's lease, not the upload's
    await jobs.complete(run)
    ended = await _job(batch)
    await _upload(batch, 0, total=1, payload=DELTA)
    assert (await _job(batch))["lease_until"] == ended["lease_until"]


async def test_the_byte_cap_holds_before_the_job_and_at_the_record(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "code_scip_max_batch_bytes", 10)
    alone = _batch()
    with pytest.raises(ValidationError, match="10 bytes.*LOOM_CODE_SCIP_MAX_BATCH_BYTES"):
        await _upload(alone, 0, total=1, payload="x" * 11)
    assert ch.parts == [] and await _job(alone) is None  # no empty job left behind

    # A re-upload that shrinks the batch is checked against the parts left in it.
    shrunk = _batch()
    for seq in (0, 1):
        await _upload(shrunk, seq, total=2, payload="s" * 5)
    reply = await _upload(shrunk, 0, total=1, payload="t" * 6)
    assert (reply.parts_received, reply.complete) == (1, True)
    assert (await _job(shrunk))["payload"]["bytes"] == 6

    batch = _batch()
    ch.hold = asyncio.Event()
    racing = [asyncio.create_task(_upload(batch, seq, total=2, payload="y" * 6)) for seq in (0, 1)]
    for _ in racing:  # both are storing their part
        await ch.arrived.get()
    ch.hold.set()
    replies = await asyncio.gather(*racing, return_exceptions=True)
    assert sum(isinstance(r, ValidationError) for r in replies) == 1
    assert len(await _hashes(batch)) == 1
    assert (await _job(batch))["payload"]["bytes"] == 6


async def test_an_upload_to_a_namespace_being_erased_is_refused_and_leaves_its_lease(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = 0

    async def reached(org: str, ns: str) -> bool:
        nonlocal calls
        calls += 1
        return calls > 1  # recorded between the job's lease and the part's write

    monkeypatch.setattr(erasing, "_reached", reached)
    batch = _batch()
    with pytest.raises(ErasureRunningError):
        await _upload(batch, 0)
    assert ch.parts == [] and await _hashes(batch) == {}
    # The job stays, under the refused upload's lease, which the fence waits out.
    assert all(50 < s <= 60 for s in await _leases())
    with pytest.raises(ErasureRunningError):  # refused before any Postgres write
        await _upload(_batch(), 0)
    assert len(await pg.fetch("SELECT 1 FROM loom.jobs")) == 1


async def test_with_postgres_down_an_upload_answers_503_and_writes_nothing(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    await pg.close_pool()
    monkeypatch.setattr(settings, "pg_dsn", "postgresql://loom@127.0.0.1:9/none")
    monkeypatch.setattr(erasing, "_reached", _REACHED)
    with pytest.raises(LoomServerError) as e:
        await _upload(_batch(), 0)
    assert e.value.status_code == 503
    assert ch.parts == [] and ch.sent_by == []


async def test_one_apply_per_namespace_at_a_time_and_none_while_the_gate_is_shut(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    older, newer, other = _batch(), _batch(), _batch()
    for batch, ns in ((older, NS), (newer, NS), (other, "code-y")):
        await _upload(batch, 0, total=1, payload=DELTA, ns=ns)

    async def shut() -> None:
        return None

    monkeypatch.setattr(org_registry, "work_refused", shut)
    assert (await _apply_pass()).batches_applied == 0
    assert (await _job(older))["attempts"] == 0
    monkeypatch.setattr(org_registry, "work_refused", _open_gate)

    _, (first,) = await jobs.claim(KIND, limit=1, lease_s=60)
    assert first.payload["batch_id"] == older  # a namespace's oldest first
    _, (second,) = await jobs.claim(KIND, limit=1, lease_s=60)
    assert second.payload["batch_id"] == other  # another namespace is not held back
    assert await _claim() == []  # the newer one waits for the older
    await jobs.complete(first)
    (third,) = await _claim()
    assert third.payload["batch_id"] == newer


async def _open_gate() -> list[str]:
    return []


async def test_two_appliers_apply_a_batch_once_and_read_the_recorded_part(
    ch: _ClickHouse,
) -> None:
    batch = _batch()
    await _upload(batch, 0, total=1, payload="{}")
    await _upload(batch, 0, total=1, payload=DELTA)  # the recorded content
    assert len(ch.parts) == 2
    results = await asyncio.gather(_apply_pass(), _apply_pass())
    assert sum(r.batches_applied for r in results) == 1
    assert not any(r.batches_failed for r in results)
    assert (await _status(batch)).status == "applied"


async def test_a_missing_part_fails_the_batch_naming_it(ch: _ClickHouse) -> None:
    batch = _batch()
    await _upload(batch, 0, total=1, payload=DELTA)
    ch.parts.clear()  # past code_scip_parts' TTL
    assert (await _apply_pass()).batches_failed == 1
    status = await _status(batch)
    assert status.status == "failed" and "part 0" in status.error


async def _lease_s(batch: str) -> float:
    """Seconds left on the job's `lease_until`."""
    return float(
        await pg.fetchval(
            "SELECT extract(epoch FROM lease_until - now()) FROM loom.jobs "
            "WHERE org = $1 AND id = $2",
            ORG,
            job_id(KIND, batch, NS),
        )
    )


async def _lease_passed(batch: str) -> None:
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() WHERE org = $1 AND id = $2",
        ORG,
        job_id(KIND, batch, NS),
    )


async def test_a_store_that_does_not_answer_runs_the_batch_again(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A renewal that finds the pool busy is not the batch's fault: the job stays running
    under a lease of its own, so the namespace's newer batch, though due, waits for it, and
    once that lease passes the two apply in the order they were uploaded."""
    older, newer = _batch(), _batch()
    await _upload(older, 0, total=1, payload=DELTA, commit="1" * 40)
    await _upload(newer, 0, total=1, payload=DELTA, commit="2" * 40)
    renew, leases = jobs.renew, []

    async def busy_once(job: jobs.Job, lease_s: float, **kw: Any) -> jobs.Job:
        leases.append(lease_s)
        if len(leases) == 1:  # the older batch's first write phase
            raise pg.PgPoolBusyError("every pooled Postgres connection is in use")
        return await renew(job, lease_s, **kw)

    monkeypatch.setattr(jobs, "renew", busy_once)
    result = await _apply_pass()
    assert (result.batches_applied, result.batches_failed) == (0, 0)
    assert ch.states == []  # the newer batch did not go ahead of it
    job = await _job(older)
    assert job["state"] == "running" and job["attempts"] == 1
    assert leases[1:] == [scip_apply._LEASE_S]  # one run: one lease
    assert scip_apply._LEASE_S - 10 < await _lease_s(older) <= scip_apply._LEASE_S
    assert max(await _leases()) > scip_apply._LEASE_S - 10  # an erasure waits it out
    status = await _status(older)
    assert (status.status, status.error) == ("pending", "")
    assert await _claim() == []  # the older is not due, and the newer waits for it

    await _lease_passed(older)
    assert (await _apply_pass()).batches_applied == 2
    assert [commit for _, _, commit in ch.states] == ["1" * 40, "2" * 40]
    assert (await _status(older)).status == (await _status(newer)).status == "applied"


async def test_runs_a_store_does_not_answer_wait_longer_each_time_until_the_cap(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read past ClickHouse's statement deadline at every run: each run before the last
    leaves the job running under a longer lease, and the last fails the batch with the
    store's answer."""
    batch = _batch()
    await _upload(batch, 0, total=1, payload=DELTA)

    async def too_slow(*args: Any) -> list[dict[str, Any]]:
        raise BackendTimeoutError("read past its deadline", statement_class="read", timeout_s=30)

    monkeypatch.setattr(ch, "scip_parts_named", too_slow)
    for run in (1, 2):
        result = await _apply_pass()
        assert (result.batches_applied, result.batches_failed) == (0, 0)
        job = await _job(batch)
        assert job["state"] == "running" and job["attempts"] == run
        lease = scip_apply._LEASE_S * run
        assert lease - 10 < await _lease_s(batch) <= lease
        assert (await _status(batch)).status == "pending"
        await _lease_passed(batch)
    result = await _apply_pass()
    assert (result.batches_applied, result.batches_failed) == (0, 1)
    assert (await _job(batch))["state"] == "failed"
    status = await _status(batch)
    assert status.error == "BACKEND_TIMEOUT: read past its deadline"


async def test_the_lease_is_renewed_for_each_write_phase_and_a_fence_stops_the_run(
    ch: _ClickHouse,
) -> None:
    batch = _batch()
    await _upload(batch, 0, total=1, payload=DELTA)
    ch.phases = 3

    async def between(n: int) -> None:
        await asyncio.sleep(0.05)
        if n == 1:  # an erasure fences the job between the second and the third round
            async with pg.transaction() as conn:
                await jobs.fence_namespaces(conn, ORG, [NS])

    ch.between = between
    result = await _apply_pass()
    assert len(ch.phase_ends) == 2  # no write phase after the fence
    ends = [e for e in ch.phase_ends if e is not None]
    assert len(ends) == 2 and ends[0] < ends[1]  # each its own renewal's end
    assert result.batches_applied == 0 and result.batches_failed == 0
    job = await _job(batch)
    assert job["state"] == "cancelled" and "do not repeat" not in job["last_error"]


async def test_a_pass_hands_a_run_back_at_its_end_and_the_next_takes_it_first(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run claimed late in its pass reaches a write phase too close to the deadline: it is
    handed back, due at once and first in its org, with `handed_back` raised. The pass's
    cursor names that org, so the next pass applies it first, before the org its claims
    would reach next. A backlog fails no healthy batch."""
    now = [0.0]
    monkeypatch.setattr(scip_apply, "_clock", lambda: now[0])
    monkeypatch.setattr(registry, "pass_deadline_seconds", lambda name: 240.0)
    early, late, other = _batch(), _batch(), _batch()
    for batch, ns, org in ((early, "code-a", "a"), (late, "code-b", "b"), (other, "code-c", "a")):
        await _upload(batch, 0, total=1, payload=DELTA, ns=ns, org=org)

    async def between(n: int) -> None:
        # Each run's round takes 115 s: the second run starts at 115, inside the half of
        # the pass that claims, and reaches its watermark write at 230, past 240 - 30.
        now[0] += 115

    ch.between = between
    first, ctx = await _supervised_pass()
    assert first.batches_applied == 1
    handed = await _job(late, ns="code-b", org="b")
    assert handed["state"] == "ready" and await _due(late, ns="code-b", org="b") == "-infinity"
    assert handed["payload"]["handed_back"] == 1 and handed["attempts"] == 1
    assert handed["last_error"] == "handed back at the pass end"
    assert handed["fenced_until"] is not None
    assert json.loads(ctx.cursor) == ["b", True]

    # Past org b the claims would wrap to org a's other batch: the cursor serves b first.
    now[0], ch.between = 1000.0, None
    second, ctx = await _supervised_pass(ctx.cursor)
    assert second.batches_applied == 2
    assert [ns for ns, _, _ in ch.states] == ["code-a", "code-b", "code-c"]
    assert (await _status(late, ns="code-b", org="b")).status == "applied"
    assert json.loads(ctx.cursor) == ["a", False]


async def test_a_batch_no_whole_pass_applies_fails_after_three_runs(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [0.0]
    monkeypatch.setattr(scip_apply, "_clock", lambda: now[0])
    monkeypatch.setattr(registry, "pass_deadline_seconds", lambda name: 240.0)
    batch = _batch()
    await _upload(batch, 0, total=1, payload=DELTA)
    ch.phases = 5

    async def between(n: int) -> None:
        now[0] += 60

    ch.between = between
    for n in range(3):
        now[0] = 1000.0 * (n + 1)
        result = await _apply_pass()
        assert result.batches_applied == 0 and result.batches_failed == 0
        job = await _job(batch)
        assert job["state"] == "ready" and job["payload"]["handed_back"] == 0
    reads = ch.reads
    now[0] = 9000.0
    result, ctx = await _supervised_pass()
    assert result.batches_failed == 1 and ctx.count == 1
    assert ch.reads == reads  # failed before it read a part
    status = await _status(batch)
    assert status.status == "failed"
    assert status.error == "VALIDATION_FAILED: " + scip_apply._STOPPED

    # A retry starts the count again, and keeps the failed run's wait for an erasure.
    assert await pg_scip_jobs.retry(ORG, NS, batch)
    job = await _job(batch)
    assert (job["attempts"], job["payload"]["handed_back"]) == (0, 0)
    assert job["lease_until"] == job["created_at"] and job["fenced_until"] is not None
    assert await _leases()
    ch.phases, ch.between = 1, None
    assert (await _apply_pass()).batches_applied == 1


async def test_a_run_cut_off_leaves_the_job_to_its_lease_and_the_next_claim_counts_it(
    ch: _ClickHouse,
) -> None:
    batch = _batch()
    await _upload(batch, 0, total=1, payload=DELTA)
    _, (run,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 second', attempts = 3 "
        "WHERE id = $1",
        run.id,
    )
    assert (await _apply_pass()).batches_failed == 1
    assert (await _status(batch)).status == "failed"
    with pytest.raises(jobs.JobLost):
        await jobs.complete(run)


async def test_a_carried_batch_takes_its_later_parts_and_its_apply_sizes_the_unsized(
    ch: _ClickHouse,
) -> None:
    batch, parts = _batch(), _parts(2)
    await _carry(ch, batch, {0: parts[0]})
    assert await _due(batch) == "infinity"
    last = await _upload(batch, 1)
    assert (last.parts_received, last.complete) == (2, True)
    payload = (await _job(batch))["payload"]
    assert (payload["received"], payload["bytes"]) == (2, len(parts[1]))
    assert await _hashes(batch) == {0: (_sha(parts[0]), None), 1: (_sha(parts[1]), len(parts[1]))}
    result = await _apply_pass()
    assert result.batches_applied == 1
    assert ch.sized == [{0: _sha(parts[0])}]  # only the part carried without a size
    assert (await _status(batch)).status == "applied"


async def test_a_carried_batch_past_the_cap_fails_naming_it_before_reading_a_part(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch, parts = _batch(), _parts(2)
    await _carry(ch, batch, dict(enumerate(parts)))
    cap = len(DELTA) - 1
    monkeypatch.setattr(settings, "code_scip_max_batch_bytes", cap)
    result = await _apply_pass()
    assert result.batches_failed == 1 and ch.reads == 0 and ch.decoded_in == []
    status = await _status(batch)
    assert status.status == "failed"
    assert status.error == (
        f"VALIDATION_FAILED: the batch's parts are {len(DELTA)} bytes, past {cap} "
        "(code_scip_max_batch_bytes); an operator can raise LOOM_CODE_SCIP_MAX_BATCH_BYTES, "
        "with about 20 times it in the apply worker's memory, then run `loom code scip-retry` "
        "on the batch"
    )


async def test_the_retention_sweep_deletes_old_jobs_bounded_by_rows(ch: _ClickHouse) -> None:
    large, small, leased, young = _batch(), _batch(), _batch(), _batch()
    for batch, parts in ((large, 512), (leased, 1)):
        await _upload(batch, 0, total=parts, payload="p")
    await _upload(small, 0, total=1, payload=DELTA)
    await _upload(young, 0, total=1, payload=DELTA)
    big = job_id(KIND, large, NS)
    await pg.execute(
        "INSERT INTO loom.job_part_hashes (org, job_id, seq, payload_hash, bytes) "
        "SELECT $1, $2, s, 'h', 1 FROM generate_series(1, 511) AS s",
        ORG,
        big,
    )
    await pg.execute(
        "UPDATE loom.jobs SET payload = jsonb_set(payload, '{received}', '512') WHERE id = $1",
        big,
    )
    old = [job_id(KIND, b, NS) for b in (large, small, leased)]
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '31 days', "
        "fenced_until = now() - interval '1 hour' WHERE id = ANY($1)",
        old,
    )
    await pg.execute(  # the large one first
        "UPDATE loom.jobs SET created_at = created_at - interval '1 minute' WHERE id = $1", big
    )
    await pg.execute(  # an upload of this one holds its lease
        "UPDATE loom.jobs SET fenced_until = now() + interval '60 seconds' WHERE id = $1",
        job_id(KIND, leased, NS),
    )
    # The large job's rows reach the bound: the statement takes no more, and its count,
    # the job and its 512 hash rows, says the sweep is not caught up.
    n, last = await pg_scip_jobs.sweep(500, None)
    assert n == 513 and await _job(large) is None and await _job(small) is not None
    assert await _hashes(large) == {}
    n, last = await pg_scip_jobs.sweep(500, last)
    assert n == 2 and await _job(small) is None  # the job and its one hash row
    assert await _job(leased) is not None and await _job(young) is not None
    assert await pg_scip_jobs.due_age(None) > 0


async def test_an_orgs_deletion_deletes_hash_rows_in_batches_before_its_jobs(
    ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "code_scip_max_parts", 600)
    batch = _batch()
    await _upload(batch, 0, total=600, payload="p")
    await pg.execute(
        "INSERT INTO loom.job_part_hashes (org, job_id, seq, payload_hash, bytes) "
        "SELECT $1, $2, s, 'h', 1 FROM generate_series(1, 599) AS s",
        ORG,
        job_id(KIND, batch, NS),
    )
    order = [b.table for b in org_scope.PG_ORG_BATCHES]
    assert order.index("loom.job_part_hashes") < order.index("loom.jobs")
    (hashes,) = [b for b in org_scope.PG_ORG_BATCHES if b.table == "loom.job_part_hashes"]
    rounds, after = 0, None
    while True:
        async with pg.transaction() as conn:
            _, _, after = await org_scope.delete_pg_batch(conn, ORG, hashes, after, 100)
        if after is None:
            break
        rounds += 1
    assert rounds == 6 and await _hashes(batch) == {}
    assert await _job(batch) is not None


async def test_a_namespace_erasure_deletes_the_jobs_with_their_hash_rows(
    ch: _ClickHouse,
) -> None:
    batch = _batch()
    await _upload(batch, 0, total=2)
    await pg.execute("UPDATE loom.jobs SET fenced_until = now() - interval '1 hour'")
    assert (await steps_pg.pg_residue(ORG, "namespace", [NS]))["pg:loom.jobs"] == 1
    assert await steps_pg.delete_pg_cell_jobs_by_namespace(ORG, NS) == 1
    assert await _job(batch) is None and await _hashes(batch) == {}
    with pytest.raises(NotFoundError):
        await _status(batch)
