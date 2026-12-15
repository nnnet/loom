"""The erasure compaction pass: after a user's or a namespace's erasure, its rows stay
masked in their parts (a lightweight delete), and one pass rewrites those parts, so a
count that reads masked rows (`apply_deleted_mask = 0`) finds none, and the erasure's
receipt carries `storage_clear_at`. Rows outside the scope stay, and a pass that left a
table the saga deletes masked does not stamp the receipt until a mask of the whole table,
created after the saga completed, has finished there. In-process against a live
ClickHouse; skips without LOOM_CH_HOST."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.core.ch import get_client
from server.core.datetimes import naive_utc_now
from server.erasure.api.erasure import ErasureRequestInput, ErasureStatusInput
from server.erasure.app import storage_clear
from server.erasure.app.handlers import handle_erasure_status
from server.erasure.app.saga import begin_erasure, run_saga
from server.erasure.store import reclaim as reclaim_store
from server.erasure.workers import reclaim
from server.settings import settings
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

_MEMORY_COLS = ["org", "namespace", "agent", "user_id", "session_id", "memory_key"]
_MEMORY_COLS += ["memory_type", "value", "version", "memory_id"]
_EXPOSURE_COLS = ["org", "namespace", "actor", "user_id", "operation", "returned_keys"]
# What the erasure deletes with a lightweight delete, among the tables it seeds.
_TABLES = ("loom.memory", "loom.memory_exposures")


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


def _seed(ch_client: Any, org: str) -> None:
    rows = [
        [org, "ns", "a", "alice", "-", "alice-diet", "fact", "alice is vegetarian", 1]
        + ["00000000-0000-4000-8000-00000000000a"],
        [org, "ns2", "a", "bob", "-", "bob-diet", "fact", "bob eats fish", 1]
        + ["00000000-0000-4000-8000-00000000000b"],
    ]
    ch_client.insert("loom.memory", rows, column_names=_MEMORY_COLS)
    exposures = [
        [org, "ns", "alice", "alice", "memory.search", ["alice-diet"]],
        [org, "ns2", "bob", "bob", "memory.search", ["bob-diet"]],
    ]
    ch_client.insert("loom.memory_exposures", exposures, column_names=_EXPOSURE_COLS)


async def _stamp(ch: Any, left: str) -> None:
    """The stamp of a pass that left `left` masked, at the end of the pass."""
    done = await storage_clear.masks_done([left], await reclaim_store.servers(ch), ch=ch)
    await storage_clear.stamp(naive_utc_now(), naive_utc_now(), done, ch=ch)


def _count(ch_client: Any, table: str, org: str, user: str, *, masked: bool) -> int:
    """`user`'s rows of `table`: with `masked`, also those a lightweight delete masked and
    no rewrite has removed yet."""
    settings = {"apply_deleted_mask": 0} if masked else {}
    sql = f"SELECT count() FROM {table} WHERE org = {{org:String}} AND user_id = {{u:String}}"
    rows = ch_client.query(sql, parameters={"org": org, "u": user}, settings=settings)
    return int(rows.result_rows[0][0])


# Alice's rows are in namespace ns, bob's in ns2: each scope takes alice's alone.
@pytest.mark.parametrize(("scope_type", "scope_value"), [("user_id", "alice"), ("namespace", "ns")])
async def test_one_pass_after_an_erasure_leaves_no_masked_row_and_stamps_the_receipt(
    ch_client: Any, ch: Any, scope_type: str, scope_value: str
) -> None:
    org = unique_org("ercompact")
    _seed(ch_client, org)
    request, ledger_row, erasure_id, now = await begin_erasure(
        ErasureRequestInput(org=org, scope_type=scope_type, scope_value=scope_value, requester="it")
    )
    out = await run_saga(
        input=request,
        row=ledger_row,
        erasure_id=erasure_id,
        requested_at=now,
        previously_completed=set(),
    )
    assert out.status == "completed", out.residue
    # A lightweight delete: no read sees alice's rows, and their bytes are still there.
    for table in _TABLES:
        assert _count(ch_client, table, org, "alice", masked=False) == 0, table
        assert _count(ch_client, table, org, "alice", masked=True) == 1, table
    # The ledger keeps whole seconds: a pass stamps the sagas completed in an earlier one.
    await asyncio.sleep(1.1)
    # A pass that left loom.memory masked does not stamp the saga, nor does one that left
    # the transfer bundles' parts, which the saga's step deletes outside the census.
    for left in ("loom.memory", "loom.instance_transfer_parts"):
        await _stamp(ch, left)
        status = await handle_erasure_status(ErasureStatusInput(erasure_id=erasure_id))
        assert status.storage_clear_at is None, left

    await reclaim.run_pass()

    for table in _TABLES:
        assert _count(ch_client, table, org, "alice", masked=True) == 0, table
        assert _count(ch_client, table, org, "bob", masked=False) == 1, table
    status = await handle_erasure_status(ErasureStatusInput(erasure_id=erasure_id))
    assert status.completed_at is not None and status.storage_clear_at is not None
    assert status.storage_clear_at > status.completed_at


async def test_a_table_left_masked_counts_once_a_later_mask_of_it_finished(
    ch_client: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Such as the last pass's mask, which ran on after that pass. A mask of one partition
    rewrites that partition alone, so it does not count."""
    org = unique_org("ercompact")
    _seed(ch_client, org)
    request, ledger_row, erasure_id, now = await begin_erasure(
        ErasureRequestInput(org=org, scope_type="user_id", scope_value="alice", requester="it")
    )
    out = await run_saga(
        input=request,
        row=ledger_row,
        erasure_id=erasure_id,
        requested_at=now,
        previously_completed=set(),
    )
    assert out.status == "completed", out.residue
    # The masks below are created a second after the saga's terminal row, on one clock.
    monkeypatch.setattr(storage_clear, "CLOCK_MARGIN_S", 0)
    await asyncio.sleep(1.1)
    [(partition,)] = ch_client.query(
        "SELECT any(partition_id) FROM system.parts WHERE database = 'loom' "
        "AND table = 'memory' AND active AND has_lightweight_delete"
    ).result_rows
    sync = {"mutations_sync": 2}
    ch_client.command(
        f"ALTER TABLE loom.memory APPLY DELETED MASK IN PARTITION ID '{partition}'", settings=sync
    )
    await _stamp(ch, "loom.memory")
    status = await handle_erasure_status(ErasureStatusInput(erasure_id=erasure_id))
    assert status.storage_clear_at is None

    ch_client.command("ALTER TABLE loom.memory APPLY DELETED MASK", settings=sync)
    newest = await reclaim_store.last_mask_done(ch, "loom.memory", reclaim_store.Servers())
    assert newest > 0
    # Through clusterAllReplicas the mask is done once every server lists it done: with one
    # server more than the cluster lists, none would list it, and it is neither.
    known = ch_client.query(
        "SELECT count() FROM system.clusters WHERE cluster = {c:String}",
        parameters={"c": settings.ch_cluster},
    ).result_rows[0][0]
    if known:
        every = reclaim_store.Servers(settings.ch_cluster, known)
        more = reclaim_store.Servers(settings.ch_cluster, known + 1)
        assert await reclaim_store.last_mask_done(ch, "loom.memory", every) == newest
        assert await reclaim_store.last_mask_done(ch, "loom.memory", more) < newest
        for servers, done in ((every, True), (more, False)):
            masks = await reclaim_store.masks(ch, "loom.memory", servers)
            whole = [m for m in masks.values() if m.created == newest]
            assert whole and all(not m.running and m.done is done for m in whole)
    await _stamp(ch, "loom.memory")
    status = await handle_erasure_status(ErasureStatusInput(erasure_id=erasure_id))
    assert status.storage_clear_at is not None
