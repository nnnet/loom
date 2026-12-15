"""The first boot under the Postgres authority carries the compiler-tier batches a
ClickHouse-only build staged into `code_scip` jobs, on a live ClickHouse and a Postgres
database of the test's own: the pending and the failed ones, each with a hash row per part
and no size; not the applied ones, nor one an unfinished erasure reaches; once, and from its
last page after a stop, under the step's query tag and reading no payload
(server/code/app/scip_boot.py, server/boot.py `MODE_STEPS`). The carried jobs apply from the
parts ClickHouse holds: a complete one at once, a half one once its last part is uploaded, a
failed one after `loom code scip-retry` (server/code/workers/scip_apply.py). The size a
carried batch's apply reads before its parts counts each named part once
(`scip_parts_bytes`). Skips without LOOM_CH_HOST or LOOM_PG_DSN."""

from __future__ import annotations

import argparse
import hashlib
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server import boot
from server.cli import code_scip
from server.code.api.models_ingest import CodeScipIngestInput, CodeScipStatusInput
from server.code.app import ingest, scip_boot
from server.code.domain.index.scip_jobs import KIND, job_id
from server.code.store.index import CodeRepo
from server.code.workers import scip_apply
from server.core import mode_steps, org_registry, pg
from server.core.ch import get_client
from server.erasure.domain.scopes import Unfinished
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

SHA = "c" * 40
NIL = "00000000-0000-0000-0000-000000000000"
DELTA = '{"commit": "' + SHA + '", "files": []}'
HALVES = (DELTA[:20], DELTA[20:])


@pytest.fixture
async def stores(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    """This process under the Postgres authority on a database of the test's own; a
    fresh org on the shared ClickHouse."""
    if not os.environ.get("LOOM_CH_HOST"):
        pytest.skip("LOOM_CH_HOST not set")
    async with own_database() as dsn:
        await pg.close_pool()  # one an earlier test opened points at the shared database
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        await get_client().connect()
        try:
            yield unique_org("scipcarry")
        finally:
            await get_client().disconnect()
            await pg.close_pool()


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _ago(days: float) -> datetime:
    return (datetime.now(UTC) - timedelta(days=days)).replace(microsecond=0, tzinfo=None)


async def _stage(
    org: str, ns: str, status: str, total: int, *, at: datetime | None = None, error: str = ""
) -> str:
    batch = str(uuid.uuid4())
    await CodeRepo().upsert_scip_batch(
        org,
        ns,
        batch,
        commit_sha=SHA,
        total_parts=total,
        status=status,
        error=error,
        producer="scip-python",
        created_at=at or _ago(0),
    )
    return batch


async def _part(org: str, ns: str, batch: str, seq: int, payload: str, *, days: float = 0) -> str:
    await get_client().insert(
        "loom.code_scip_parts",
        [
            {
                "org": org,
                "namespace": ns,
                "batch_id": batch,
                "seq": seq,
                "payload": payload,
                "payload_hash": _sha(payload),
                "created_at": _ago(days),
            }
        ],
    )
    return _sha(payload)


def _ch_order(batch: str) -> tuple[int, int]:
    """ClickHouse orders UUIDs by their last 8 bytes, then their first."""
    n = uuid.UUID(batch).int
    return n & (2**64 - 1), n >> 64


async def _jobs(org: str) -> dict[str, Any]:
    rows = await pg.fetch(
        "SELECT *, lease_until::text AS due FROM loom.jobs WHERE org = $1 AND kind = $2",
        org,
        KIND,
    )
    return {r["payload"]["batch_id"]: r for r in rows}


async def _hashes(org: str, ns: str, batch: str) -> dict[int, tuple[str, int | None]]:
    rows = await pg.fetch(
        "SELECT seq, payload_hash, bytes FROM loom.job_part_hashes WHERE org = $1 AND job_id = $2",
        org,
        job_id(KIND, batch, ns),
    )
    return {r["seq"]: (r["payload_hash"], r["bytes"]) for r in rows}


async def test_the_boot_carries_the_batches_still_to_apply_or_retry(stores: str) -> None:
    org = stores
    created = _ago(1)
    complete = await _stage(org, "ns", "pending", 2, at=created)
    await _part(org, "ns", complete, 0, "old", days=1)
    newest = await _part(org, "ns", complete, 0, "new")
    second = await _part(org, "ns", complete, 1, "two")
    partial = await _stage(org, "ns", "pending", 3)
    first = await _part(org, "ns", partial, 0, "one")
    await _part(org, "ns", partial, 5, "outside an earlier, larger batch")
    failed = await _stage(org, "ns", "failed", 1, at=_ago(2), error="VALIDATION_FAILED: bad delta")
    await _part(org, "ns", failed, 0, "kept", days=2)
    # Failed ten days ago, its part uploaded again since: scip-retry can still apply it.
    stale = await _stage(org, "ns", "failed", 1, at=_ago(10), error="old")
    again = await _part(org, "ns", stale, 0, "again", days=1)
    applied = await _stage(org, "ns", "pending", 1)
    await CodeRepo().upsert_scip_batch(org, "ns", applied, total_parts=1, status="applied")
    erased = await _stage(org, "erased", "pending", 1)
    await _part(org, "erased", erased, 0, "erased")
    await pg.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
        "VALUES ($1, $2, 'namespace', 'erased', now())",
        org,
        uuid.uuid4(),
    )

    await boot.carry_moved_queues(get_client())

    carried = await _jobs(org)
    assert set(carried) == {complete, partial, failed, stale}
    due = carried[complete]
    assert (due["state"], due["namespace"], due["serial_key"], due["fair_key"]) == (
        "ready",
        "ns",
        "ns",
        "ns",
    )
    assert due["created_at"] == created.replace(tzinfo=UTC)  # the batch's, for its retention
    assert due["lease_until"] == due["created_at"]  # complete: due in creation order
    assert (due["attempts"], due["fenced_until"], due["last_error"], due["dedup_key"]) == (
        0,
        None,
        "",
        None,
    )
    assert due["finished_at"] is None
    assert due["payload"] == {
        "batch_id": complete,
        "commit_sha": SHA,
        "base_sha": "",
        "total_parts": 2,
        "producer": "scip-python",
        "parts_in": "clickhouse",
        "received": 2,
        "bytes": 0,
        "handed_back": 0,
    }
    assert await _hashes(org, "ns", complete) == {0: (newest, None), 1: (second, None)}

    waiting = carried[partial]
    assert (waiting["state"], waiting["due"], waiting["payload"]["received"]) == (
        "ready",
        "infinity",
        1,
    )
    assert await _hashes(org, "ns", partial) == {0: (first, None)}

    ended = carried[failed]
    assert (ended["state"], ended["last_error"]) == ("failed", "VALIDATION_FAILED: bad delta")
    assert ended["finished_at"] is not None and ended["payload"]["received"] == 1
    assert (carried[stale]["state"], carried[stale]["last_error"]) == ("failed", "old")
    assert await _hashes(org, "ns", stale) == {0: (again, None)}
    assert applied not in carried and erased not in carried
    assert await mode_steps.open_steps([scip_boot.STEP]) == []

    # A passed step is not run again.
    await _stage(org, "ns", "pending", 1)
    await boot.carry_moved_queues(get_client())
    assert set(await _jobs(org)) == {complete, partial, failed, stale}


async def test_a_carry_stopped_mid_way_resumes_from_its_last_page(
    stores: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = stores
    staged = sorted([await _stage(org, "ns", "pending", 1) for _ in range(4)], key=_ch_order)
    monkeypatch.setattr(scip_boot, "_PAGE", 1)
    step = scip_boot.mode_step(get_client(), Unfinished())

    def from_org(stop_at: int | None) -> Any:
        reads = 0

        async def page(after: Any) -> mode_steps.Page:
            nonlocal reads
            if reads == stop_at:
                raise ConnectionError("stopped")
            reads += 1
            # Start at this test's org: the shared table holds other tests' batches.
            return await step.page(after or scip_boot._cursor((org, "", NIL)))

        return mode_steps.Step(page)

    with pytest.raises(ConnectionError):
        await mode_steps.run_once(scip_boot.STEP, from_org(2))
    assert set(await _jobs(org)) == set(staged[:2])
    record = await pg.fetchrow(
        "SELECT cursor FROM loom.mode_step_passes WHERE step = $1", scip_boot.STEP
    )
    assert record["cursor"] == [org.encode().hex(), b"ns".hex(), staged[1]]

    await mode_steps.run_once(scip_boot.STEP, from_org(None))
    assert set(await _jobs(org)) == set(staged)


async def test_a_carried_batchs_size_counts_each_named_part_once(stores: str) -> None:
    org = stores
    batch = await _stage(org, "ns", "pending", 3)
    zero = await _part(org, "ns", batch, 0, "abc")
    await _part(org, "ns", batch, 0, "abc")  # the same content sent twice
    one = await _part(org, "ns", batch, 1, "é" * 4)  # 8 bytes
    await _part(org, "ns", batch, 2, "not named")
    await _part(org, "ns", batch, 1, "an older upload of seq 1")
    size = await CodeRepo().scip_parts_bytes(org, "ns", batch, {0: zero, 1: one})
    assert size == 3 + 8
    assert await CodeRepo().scip_parts_bytes(org, "ns", batch, {2: zero}) == 0


def _only(org: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """The carry reads only this test's org: the shared table holds other tests' batches,
    which the apply would otherwise take."""
    read = CodeRepo.scip_batches_to_carry

    async def own(self: CodeRepo, after: Any, limit: int) -> list[dict[str, Any]]:
        rows = await read(self, max(after or (org, "", NIL), (org, "", NIL)), limit)
        return [r for r in rows if r["org"] == org]

    monkeypatch.setattr(CodeRepo, "scip_batches_to_carry", own)


async def _apply() -> scip_apply.CodeScipApplyResult:
    result = scip_apply.CodeScipApplyResult()
    await scip_apply._run(result)
    assert result.errors == []
    return result


async def _status(org: str, ns: str, batch: str) -> str:
    out = await ingest.handle_code_scip_status(
        CodeScipStatusInput(org=org, namespace=ns, batch_id=batch)
    )
    return out.status


async def _tagged_reads(since: datetime) -> list[dict[str, Any]]:
    """The reads of the scip tables since `since` that the carry's statements make, as
    query_log formats them."""
    ch = get_client()
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    return await ch.query_all(
        "SELECT log_comment, tables, columns FROM system.query_log "
        "WHERE type = 'QueryFinish' AND event_time_microseconds >= {since:DateTime64(6)} "
        "AND (position(query, {parts:String}) > 0 "
        "     OR (position(query, {batches:String}) > 0 AND position(query, {states:String}) > 0))",
        {
            "since": since,
            "parts": "GROUP BY org, namespace, batch_id, seq",
            "batches": "FROM loom.code_scip_batches FINAL",
            "states": "status IN ('pending', 'failed')",
        },
    )


async def test_carried_batches_apply_from_the_parts_clickhouse_holds(
    stores: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = stores
    _only(org, monkeypatch)
    monkeypatch.setattr(settings, "code_intel_enabled", True)

    async def work_refused() -> list[str]:
        return []

    async def connected(*_: Any) -> None:
        return None  # the test's client is connected already

    monkeypatch.setattr(org_registry, "work_refused", work_refused)
    monkeypatch.setattr(code_scip, "connect_code_plane", connected)
    # To the microsecond on the server's clock: an earlier test of this file reads the same
    # tables, untagged, within the same second.
    now = await get_client().query_one("SELECT now64(6) AS since")
    assert now is not None
    since = now["since"]
    complete = await _stage(org, "ns", "pending", 2)
    half = await _stage(org, "half", "pending", 2)
    failed = await _stage(org, "failed", "failed", 2, error="VALIDATION_FAILED: bad delta")
    for seq, part in enumerate(HALVES):
        await _part(org, "ns", complete, seq, part)
        await _part(org, "failed", failed, seq, part)
    await _part(org, "half", half, 0, HALVES[0])

    await boot.carry_moved_queues(get_client())

    reads = await _tagged_reads(since)
    assert {t for r in reads for t in r["tables"]} == {
        "loom.code_scip_batches",
        "loom.code_scip_parts",
    }
    assert all(r["log_comment"].startswith(f"boot.{scip_boot.STEP}") for r in reads), reads
    assert not [c for r in reads for c in r["columns"] if c.endswith(".payload")]

    assert (await _apply()).batches_applied == 1  # the half batch waits, the failed one ended
    assert await _status(org, "ns", complete) == "applied"
    assert await CodeRepo().get_state(org, "ns", "scip_commit_py") == SHA

    last = await ingest.handle_code_scip_ingest(
        CodeScipIngestInput(
            org=org,
            namespace="half",
            batch_id=half,
            seq=1,
            total_parts=2,
            commit_sha=SHA,
            producer="scip-python",
            payload=HALVES[1],
        )
    )
    assert (last.parts_received, last.complete) == (2, True)
    retry = argparse.Namespace(org=org, namespace="failed", batch_id=failed)
    assert await code_scip._scip_retry(retry) == 0
    assert await _status(org, "failed", failed) == "pending"
    assert (await _apply()).batches_applied == 2
    assert [await _status(org, ns, b) for ns, b in (("half", half), ("failed", failed))] == [
        "applied",
        "applied",
    ]


async def test_a_page_ending_at_a_namespace_postgres_cannot_store_passes_it_over(
    stores: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = stores
    _only(org, monkeypatch)
    kept = await _stage(org, "a", "pending", 1)
    await _stage(org, "zz\x00evil", "pending", 1)  # the page's last batch
    await boot.carry_moved_queues(get_client())
    assert set(await _jobs(org)) == {kept}
    assert await mode_steps.open_steps([scip_boot.STEP]) == []
