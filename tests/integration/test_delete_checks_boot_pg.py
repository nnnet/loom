"""The first boot under the Postgres authority carries the checks loom.delete_version_checks
still owes into jobs (server/memory/app/delete_checks_boot.py), on a live ClickHouse and
a Postgres database of the test's own: rows written as a build before this one writes
them are carried by the step `queue_carried:delete_version_checks` as one job per owed
check whose key has a head, over pages of two, with every ClickHouse read under the
step's tag, no ClickHouse write and no cursor recorded; a second boot reads nothing, one
that starts while the first carries waits for it, a carry cut short carries again with
one unstarted job per check, and a check carried again while its job runs gets a second
job that its close deletes. Skips without LOOM_CH_HOST or LOOM_PG_DSN."""

from __future__ import annotations

import asyncio
import hashlib
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server import boot
from server.core import jobs, pg
from server.core.ch import current_query_tag, get_client
from server.memory.app import delete_checks_boot
from server.memory.store import delete_checks, pg_delete_checks, pg_memory, rows
from server.settings import settings
from tests.integration._eventually import eventually
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

STEP = delete_checks_boot.STEP


@pytest.fixture
async def org(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    """This process runs the Postgres authority on a database of the test's own, two
    checks a page; the org of the test's ClickHouse rows, deleted after."""
    if not os.environ.get("LOOM_CH_HOST"):
        pytest.skip("LOOM_CH_HOST not set")
    org = unique_org("dvcboot")
    async with own_database() as dsn:
        # A pool an earlier test opened on this loop still points at the shared database.
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(delete_checks_boot, "_PAGE", 2)
        await get_client().connect()
        try:
            yield org
        finally:
            await get_client().execute(
                "DELETE FROM loom.delete_version_checks WHERE org = {org:String}", {"org": org}
            )
            await get_client().disconnect()
            await pg.close_pool()


class _Reads:
    """The boot's ClickHouse client, its calls kept with their query tag; `hold` pauses
    the first read until set."""

    def __init__(self, hold: asyncio.Event | None = None) -> None:
        self.calls: list[tuple[str, str]] = []
        self.hold = hold
        self.held = asyncio.Event()

    async def query_all(self, sql: str, params: Any = None, **kw: Any) -> Any:
        self.calls.append(("query_all", current_query_tag()))
        if self.hold is not None and not self.held.is_set():
            self.held.set()
            await self.hold.wait()
        return await get_client().query_all(sql, params, **kw)

    def __getattr__(self, name: str) -> Any:
        self.calls.append((name, current_query_tag()))
        return getattr(get_client(), name)


def _check(org: str, key: str, **over: Any) -> dict[str, Any]:
    check = {
        "org": org,
        "namespace": "ns",
        "agent": "a",
        "user_id": "u1",
        "session_id": "-",
        "memory_key": key,
        "checked": 10,
        "tombstone": 20,
        "checked_state_sha256": "c" * 64,
    }
    return {**check, **over}


async def _owed(*checks: dict[str, Any], done: bool = False) -> None:
    """The checks as a build before this one records them, before its tombstones."""
    for check in checks:
        await delete_checks.record_delete_check(check, done=done)


async def _head(check: dict[str, Any]) -> None:
    value = f"the value of {check['memory_key']}"
    row = rows.build_first_version_row(
        {
            **{k: check[k] for k in pg_delete_checks.IDENTITY},
            "memory_type": "semantic",
            "value": value,
            "confidence": 0.9,
            "content_sha256": hashlib.sha256(value.encode()).hexdigest(),
            "actor": "user:a",
            "source_class": "user",
            "version": rows.next_version(),
        },
        now=datetime.now(UTC),
    )
    await pg_memory.commit_versions([row], [{}], writer="human:test", rules={})


async def _jobs(org: str) -> list[Any]:
    return await pg.fetch(
        "SELECT id, state, attempts, dedup_key, payload, lease_until <= now() AS due "
        "FROM loom.jobs WHERE org = $1 AND kind = $2 ORDER BY dedup_key, created_at",
        org,
        pg_delete_checks.KIND,
    )


async def _record() -> Any:
    return await pg.fetchrow(
        "SELECT cursor, passed_at FROM loom.mode_step_passes WHERE step = $1", STEP
    )


async def test_the_first_boot_carries_each_owed_check_and_a_second_boot_reads_nothing(
    org: str,
) -> None:
    carried = [_check(org, f"k{n}", user_id=f"u{n % 2}") for n in range(1, 6)]
    finished, erased = _check(org, "finished"), _check(org, "erased")
    for check in [*carried, finished, erased]:
        await _head(check)
    # The erasure's page deleted the key's head; Postgres holds no head of a NUL key.
    await pg.execute(
        "DELETE FROM loom.memory_current WHERE org = $1 AND memory_key = 'erased'", org
    )
    await _owed(*carried, finished, erased, _check(org, "bad\x00key"))
    await _owed(finished, done=True)

    reads = _Reads()
    await boot.carry_moved_queues(reads)
    found = await _jobs(org)
    assert sorted(j["dedup_key"] for j in found) == sorted(
        pg_delete_checks.dedup_key(c) for c in carried
    )
    assert all((j["state"], j["attempts"], j["due"]) == ("ready", 0, True) for j in found)
    by_key = {j["dedup_key"]: j for j in found}
    for check in carried:
        payload = by_key[pg_delete_checks.dedup_key(check)]["payload"]
        assert pg_delete_checks.check_of(org, "ns", payload) == {**check, "done": 0}
    assert {name for name, _ in reads.calls} == {"query_all"}
    assert {tag for _, tag in reads.calls} == {f"boot.{STEP}"}
    record = await _record()
    assert record["cursor"] is None and record["passed_at"] is not None

    again = _Reads()
    await boot.carry_moved_queues(again)
    assert again.calls == []
    assert len(await _jobs(org)) == len(carried)


async def test_a_second_boot_waits_for_the_first_and_reads_nothing(
    org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Each booting process has a long session of its own; this one plays two.
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 2)
    checks = [_check(org, f"k{n}") for n in range(3)]
    for check in checks:
        await _head(check)
    await _owed(*checks)
    hold = asyncio.Event()
    first, second = _Reads(hold), _Reads()
    booting = asyncio.create_task(boot.carry_moved_queues(first))
    await asyncio.wait_for(first.held.wait(), 30)
    waiting = asyncio.create_task(boot.carry_moved_queues(second))

    async def on_the_lock() -> bool:
        return bool(
            await pg.fetchval(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
            )
        )

    try:
        await eventually(on_the_lock, max_wait=30, description="the second boot waits")
    finally:
        hold.set()
    await asyncio.wait_for(asyncio.gather(booting, waiting), 60)
    assert second.calls == []
    assert len(await _jobs(org)) == len(checks)


async def test_a_carry_cut_short_carries_again_with_one_unstarted_job_per_check(
    org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    checks = [_check(org, f"k{n}") for n in range(3)]
    for check in checks:
        await _head(check)
    await _owed(*checks)
    read = delete_checks.owed_after
    cut_short: list[dict[str, Any]] = []

    # Another test's owed rows may sort first in the shared ClickHouse, so the read after
    # the first page holding this test's checks is the one that fails.
    async def stops_after_a_page(after: Any, **kw: Any) -> Any:
        if cut_short:
            raise ConnectionError("stopped")
        owed = await read(after, **kw)
        cut_short.extend(c for c in owed if c["org"] == org)
        return owed

    monkeypatch.setattr(delete_checks, "owed_after", stops_after_a_page)
    with pytest.raises(ConnectionError):
        await boot.carry_moved_queues(get_client())
    assert await _record() is None
    assert 0 < len(cut_short) < len(checks)
    assert sorted(j["dedup_key"] for j in await _jobs(org)) == sorted(
        pg_delete_checks.dedup_key(c) for c in cut_short
    )

    monkeypatch.setattr(delete_checks, "owed_after", read)
    await boot.carry_moved_queues(get_client())
    found = await _jobs(org)
    assert sorted(j["dedup_key"] for j in found) == sorted(
        pg_delete_checks.dedup_key(c) for c in checks
    )
    assert all((j["state"], j["attempts"]) == ("ready", 0) for j in found)


async def test_a_check_carried_again_while_its_job_runs_gets_a_job_its_close_deletes(
    org: str,
) -> None:
    check = _check(org, "k")
    await _head(check)
    await _owed(check)
    await boot.carry_moved_queues(get_client())
    _, (run,) = await jobs.claim(pg_delete_checks.KIND, limit=1, lease_s=60)
    # A Postgres restored to before the step's record carries again.
    await pg.execute("DELETE FROM loom.mode_step_passes")
    await boot.carry_moved_queues(get_client())
    assert [j["state"] for j in await _jobs(org)] == ["running", "ready"]
    # The running job's run closes the check: the ready one goes, a second run of it
    # being harmless either way.
    assert await pg_delete_checks.close(check) == 1
    assert [j["id"] for j in await _jobs(org)] == [run.id]
