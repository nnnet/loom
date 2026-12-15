"""The first boot under the Postgres authority carries the compiler-tier batches a
ClickHouse-only build staged into `code_scip` jobs, on a live ClickHouse and a Postgres
database of the test's own: the pending ones and those failed within 7 days, each with a
hash row per part and no size; not the applied ones, nor one an unfinished erasure
reaches; once, and from its last page after a stop (server/code/app/scip_boot.py,
server/boot.py `MODE_STEPS`). The size a carried batch's apply reads before its parts
counts each named part once (`scip_parts_bytes`). Skips without LOOM_CH_HOST or
LOOM_PG_DSN."""

from __future__ import annotations

import hashlib
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server import boot
from server.code.app import scip_boot
from server.code.domain.index.scip_jobs import KIND, job_id
from server.code.store.index import CodeRepo
from server.core import mode_steps, pg
from server.core.ch import get_client
from server.erasure.domain.scopes import Unfinished
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

SHA = "c" * 40
NIL = "00000000-0000-0000-0000-000000000000"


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
    stale = await _stage(org, "ns", "failed", 1, at=_ago(10), error="old")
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
    assert set(carried) == {complete, partial, failed}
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
        "carried": True,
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
    assert stale not in carried and applied not in carried and erased not in carried
    assert await mode_steps.open_steps([scip_boot.STEP]) == []

    # A passed step is not run again.
    await _stage(org, "ns", "pending", 1)
    await boot.carry_moved_queues(get_client())
    assert set(await _jobs(org)) == {complete, partial, failed}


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
            return await step.page(after or [org, "", NIL])

        return page

    with pytest.raises(ConnectionError):
        await mode_steps.run_once(scip_boot.STEP, from_org(2))
    assert set(await _jobs(org)) == set(staged[:2])
    record = await pg.fetchrow(
        "SELECT cursor FROM loom.mode_step_passes WHERE step = $1", scip_boot.STEP
    )
    assert record["cursor"] == [org, "ns", staged[1]]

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
