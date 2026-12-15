"""Attempt limits and the upgrade's copy on a real Postgres (LOOM_PG_DSN), each test in a
database of its own: counts per kind and hashed key in 10-second buckets on the Postgres
clock, a count that reads only its window's buckets, a release in its admission's bucket, a
failed attempt's record that lands only on a key holding a row; the new-key slots, which
never admit more than their limit in a window across concurrent processes, keep a block left
unused counted, drop the slots past the window and are taken once for a burst of new keys in
one process; the retention sweeps per kind on the bucket index; the doctor's bounded probes;
the boot's copy (`server/core/pg_copy.py`): once, resumable from the last key, shared by
processes booting together, two tables at once, its after-copy step run again until it
succeeds, and its rate on a million attempt buckets read from ClickHouse
(`server/auth/pg_attempts.py`, `server/auth/attempts.py`)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import time
import uuid
from collections.abc import AsyncIterator, Sequence
from typing import Any

import pytest

from server.auth import attempts, pg_attempts
from server.core import pg, pg_copy
from server.core.single_flight import SingleFlight
from server.settings import settings
from server.workers import pass_context
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The server's pool on a migrated database of the test's own, and a connection to it."""
    import asyncpg

    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        monkeypatch.setattr(attempts, "_blocks", {})
        monkeypatch.setattr(attempts, "_takes", SingleFlight())
        monkeypatch.setattr(attempts, "_refused_at", {})
        attempts._known_over.clear()
        conn = await asyncpg.connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()


async def _rows(admin: Any) -> list[tuple[str, str, int]]:
    rows = await admin.fetch(
        "SELECT kind, key_sha256, n FROM loom.auth_attempts ORDER BY kind, key_sha256, bucket"
    )
    return [(r["kind"], r["key_sha256"], r["n"]) for r in rows]


async def test_counts_in_buckets_on_the_postgres_clock(admin: Any) -> None:
    before = await admin.fetchval("SELECT clock_timestamp()")
    at = await pg_attempts.insert([("login.address", "k1"), ("login.address", "k1")])
    assert at > before
    await pg_attempts.insert([("login.address", "k1"), ("login.address", "k2")], at)
    assert await _rows(admin) == [("login.address", "k1", 3), ("login.address", "k2", 1)]
    pairs = [("login.address", "k1"), ("login.address", "k2"), ("login.address", "k3")]
    assert await pg_attempts.counts(pairs, 900) == {
        ("login.address", "k1"): 3,
        ("login.address", "k2"): 1,
    }
    # A bucket that ended before the window began no longer counts.
    await admin.execute("UPDATE loom.auth_attempts SET bucket = bucket - interval '911 seconds'")
    assert await pg_attempts.counts(pairs, 900) == {}
    assert await pg_attempts.counts(pairs, 3600) != {}


async def test_an_admission_and_its_release_share_a_bucket(admin: Any) -> None:
    gate = attempts.Attempts("login.identifier", 2, 900)
    admission = await attempts.admit([(gate, "alice")])
    assert admission is not None
    await asyncio.sleep(0.05)
    await attempts.release(admission)
    buckets = await admin.fetch("SELECT kind, bucket, n FROM loom.auth_attempts ORDER BY kind")
    assert [b["kind"] for b in buckets] == ["login.identifier", "login.identifier.ok"]
    assert buckets[0]["bucket"] == buckets[1]["bucket"]
    for _ in range(2):
        assert await attempts.admit([(gate, "alice")]) is not None
    assert await attempts.admit([(gate, "alice")]) is None


async def test_record_lands_only_on_a_key_holding_a_row(admin: Any) -> None:
    assert not await pg_attempts.record_held("device.wrong_code", "k", 900)
    assert await _rows(admin) == []
    await pg_attempts.insert([("device.wrong_code", "k")])
    assert await pg_attempts.record_held("device.wrong_code", "k", 900)
    assert await _rows(admin) == [("device.wrong_code", "k", 2)]


async def _slots(admin: Any, kind: str) -> list[int]:
    return list(
        await admin.fetchval("SELECT admitted FROM loom.auth_attempt_slots WHERE kind = $1", kind)
    )


async def test_a_take_grants_up_to_the_room_left_and_keeps_an_unused_block(admin: Any) -> None:
    granted, left_s = await pg_attempts.take("oidc.start", 5, 8, 60.0)
    assert granted == 5 and 59 < left_s <= 60
    # The five stay counted, used or not: three are left.
    assert await pg_attempts.take("oidc.start", 5, 8, 60.0) == (3, pytest.approx(left_s, abs=1))
    assert (await pg_attempts.take("oidc.start", 5, 8, 60.0))[0] == 0
    assert sum(await _slots(admin, "oidc.start")) == 8
    # Another kind has its own row and limit.
    assert (await pg_attempts.take("oauth.register.all", 2, 10, 60.0))[0] == 2


async def test_slots_past_the_window_drop_out(admin: Any) -> None:
    assert (await pg_attempts.take("oidc.start", 8, 8, 60.0))[0] == 8
    # Three slots on: the take lands in a new slot, the first one's count still in.
    await admin.execute(
        "UPDATE loom.auth_attempt_slots SET slot_start = slot_start - interval '180 s'"
    )
    assert (await pg_attempts.take("oidc.start", 1, 8, 60.0))[0] == 0
    assert await _slots(admin, "oidc.start") == [0] * 12 + [8, 0, 0, 0]
    # Sixteen slots on, everything has left the window.
    await admin.execute(
        "UPDATE loom.auth_attempt_slots SET slot_start = slot_start - interval '960 s'"
    )
    granted, left_s = await pg_attempts.take("oidc.start", 3, 8, 60.0)
    assert granted == 3 and await _slots(admin, "oidc.start") == [0] * 15 + [3]
    assert 0 < left_s <= 60


async def test_concurrent_processes_never_admit_past_the_limit(admin: Any) -> None:
    """Twenty processes, each with its own blocks and takes in flight, admit new keys at
    once, so Postgres sees their takes on the kind's row together."""
    limit = 300

    async def process() -> int:
        admitted = 0
        blocks: dict[str, attempts._Block] = {}
        takes: SingleFlight[str, None] = SingleFlight()
        for _ in range(40):
            attempts._blocks, attempts._takes = blocks, takes  # this process's state
            if await attempts.admit_new("login.address", 900, limit):
                admitted += 1
            await asyncio.sleep(0)
        return admitted

    totals = await asyncio.gather(*(process() for _ in range(20)))
    held = sum(await _slots(admin, "login.address"))
    assert sum(totals) <= held <= limit
    # Blocks of one at this limit: nothing is left unused.
    assert sum(totals) == limit


async def test_concurrent_new_keys_in_one_process_take_one_block(admin: Any) -> None:
    """A busy process's calls that find its block empty at once share one take."""
    attempts._blocks["login.address"] = attempts._Block(ends=math.inf, used_before=400)
    admitted = await asyncio.gather(
        *(attempts.admit_new("login.address", 900, 500_000) for _ in range(8))
    )
    assert all(admitted)
    assert sum(await _slots(admin, "login.address")) == 64
    assert attempts._blocks["login.address"].left == 64 - 8


async def test_a_count_reads_only_the_windows_buckets(admin: Any) -> None:
    """The window's bound is part of the index condition, so a busy key's check reads the
    buckets of its window, not every bucket the key still keeps."""
    await admin.execute(
        "INSERT INTO loom.auth_attempts SELECT 'oauth.exchange', 'busy', "
        "date_bin('10 seconds', now(), TIMESTAMPTZ 'epoch') - make_interval(secs => 10 * g), 5 "
        "FROM generate_series(0, 359) g"
    )
    await admin.execute(
        "INSERT INTO loom.auth_attempts SELECT 'oauth.exchange', 'k' || g, now(), 1 "
        "FROM generate_series(1, 5000) g"
    )
    await admin.execute("ANALYZE loom.auth_attempts")
    plan = "\n".join(
        r[0]
        for r in await admin.fetch(
            "EXPLAIN (ANALYZE) " + pg_attempts._COUNTS, ["oauth.exchange"], ["busy"], 600.0
        )
    )
    assert "bucket >" in plan.split("Index Cond:", 1)[1].split("\n", 1)[0], plan
    assert "Rows Removed by Filter" not in plan, plan


async def test_failed_callbacks_from_many_networks_write_at_most_the_bound(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One pending cookie replayed with `error=` from a thousand /64s."""
    monkeypatch.setattr(settings, "auth_attempts_new_keys_per_window", 50)
    callbacks = attempts.Attempts("oidc.failed_callback", 30, 900)
    for i in range(1000):
        await callbacks.record(f"2001:db8:{i:x}::/64")
    keys = await admin.fetchval(
        "SELECT count(DISTINCT key_sha256) FROM loom.auth_attempts WHERE kind = $1",
        "oidc.failed_callback",
    )
    assert keys == 50
    assert await callbacks.blocked("2001:db8:ffff::/64")  # a new network: refused at once
    assert not await callbacks.blocked("2001:db8:0::/64")  # one that holds a row: counted
    assert attempts.full_kinds() == ["oidc.failed_callback"]


async def _seed_bucket(admin: Any, kind: str, key: str, ago_s: int) -> None:
    await admin.execute(
        "INSERT INTO loom.auth_attempts VALUES ($1, $2, now() - make_interval(secs => $3), 1)",
        kind,
        key,
        float(ago_s),
    )


async def test_the_sweeps_keep_each_kind_its_window(admin: Any) -> None:
    from server.auth import pg_retention_sweep

    for i, ago in enumerate((60, 3700, 3800, 3900)):
        await _seed_bucket(admin, "login.address", f"k{i}", ago)
    for i, ago in enumerate((3700, 86000, 86500)):
        await _seed_bucket(admin, "invite.mail.address", f"d{i}", ago)
    await _seed_bucket(admin, "invite.mail.address.ok", "d1", 86500)
    hour, day = pg_retention_sweep.sweeps()
    assert await hour.due_age(None) == pytest.approx(3900 - 3610, abs=5)
    # Oldest first, in batches from the cursor.
    n, last = await hour.delete(2, None)
    assert n == 2 and last is not None
    n, latest = await hour.delete(10, last)
    assert n == 1 and latest is not None and latest > last
    assert await hour.delete(10, latest) == (0, None)
    assert await hour.due_age(None) == 0
    assert await day.due_age(None) == pytest.approx(86500 - 86410, abs=5)
    assert (await day.delete(10, None))[0] == 2
    left = await _rows(admin)
    assert [r[:2] for r in left] == [
        ("invite.mail.address", "d0"),
        ("invite.mail.address", "d1"),
        ("login.address", "k0"),
    ]


async def test_a_sweep_deletes_on_the_bucket_index(admin: Any) -> None:
    await admin.execute(
        "INSERT INTO loom.auth_attempts SELECT 'login.address', 'k' || g, "
        "now() - make_interval(secs => g), 1 FROM generate_series(1, 20000) g"
    )
    await admin.execute("ANALYZE loom.auth_attempts")
    plan = "\n".join(
        r[0]
        for r in await admin.fetch(
            "EXPLAIN " + pg_attempts._expire_sql(False), ["invite.mail.address"], None, 100
        )
    )
    assert "auth_attempts_bucket" in plan, plan


async def test_the_doctor_probes_are_bounded(admin: Any) -> None:
    kinds = ["login.address", "signup.human"]
    assert await pg_attempts.address_spread(admin, kinds, 1000) == (0, "", False)
    for _ in range(25):
        await pg_attempts.insert([("login.address", "balancer")])
    n, top, other = await pg_attempts.address_spread(admin, kinds, 1000)
    assert (n, top, other) == (25, "balancer", False)
    await pg_attempts.insert([("signup.human", "someone")])
    assert (await pg_attempts.address_spread(admin, kinds, 1000))[2]
    # Rows past the hour are not read.
    await admin.execute("UPDATE loom.auth_attempts SET bucket = bucket - interval '2 hours'")
    assert await pg_attempts.address_spread(admin, kinds, 1000) == (0, "", False)


# -- the boot's copy --------------------------------------------------------------------


class _Source:
    """A ClickHouse table in memory: `rows` keyed by an int, read a page at a time."""

    def __init__(self, n: int, *, fail_after: int | None = None, delay_s: float = 0.0) -> None:
        self.rows = [{"id": i} for i in range(n)]
        self.reads: list[Any] = []
        self.fail_after = fail_after
        self.delay_s = delay_s
        self.in_flight = 0

    async def page(self, _ch: Any, after: Any, limit: int) -> list[dict[str, Any]]:
        if self.fail_after is not None and len(self.reads) >= self.fail_after:
            raise ConnectionError("ClickHouse went away")
        self.reads.append(after)
        self.in_flight += 1
        try:
            await asyncio.sleep(self.delay_s)
        finally:
            self.in_flight -= 1
        start = 0 if after is None else after + 1
        return self.rows[start : start + limit]


async def _copy_insert(conn: Any, rows: Sequence[dict[str, Any]], table: str) -> None:
    await conn.execute(
        f"INSERT INTO {table} SELECT unnest($1::bigint[]) ON CONFLICT DO NOTHING",
        [r["id"] for r in rows],
    )


def _copy(name: str, source: _Source, *, after_copy: Any = None) -> pg_copy.Copy:
    async def insert(conn: Any, rows: Sequence[dict[str, Any]]) -> None:
        await _copy_insert(conn, rows, f"copied_{name}")

    return pg_copy.Copy(name, f"source_{name}", source.page, insert, lambda r: r["id"], after_copy)


@contextlib.asynccontextmanager
async def _tables(admin: Any, *names: str) -> AsyncIterator[None]:
    for name in names:
        await admin.execute(f"CREATE TABLE copied_{name} (id bigint PRIMARY KEY)")
    yield


async def _marker(admin: Any, name: str) -> Any:
    return await admin.fetchrow("SELECT * FROM loom.pg_copies WHERE name = $1", name)


async def test_a_boot_copies_once_and_the_next_copies_none(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_copy, "PAGE_ROWS", 4)
    source = _Source(10)
    async with _tables(admin, "a"):
        assert await pg_copy.copy_at_boot(None, [_copy("a", source)]) == 10
        assert source.reads == [None, 3, 7]
        assert await admin.fetchval("SELECT count(*) FROM copied_a") == 10
        marker = await _marker(admin, "a")
        assert marker["walked"] and marker["done_at"] is not None
        assert await pg_copy.copy_at_boot(None, [_copy("a", source)]) == 0
        assert len(source.reads) == 3


async def test_a_cut_short_copy_goes_on_from_the_last_page(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_copy, "PAGE_ROWS", 4)
    source = _Source(10, fail_after=2)
    async with _tables(admin, "a"):
        with pytest.raises(ConnectionError):
            await pg_copy.copy_at_boot(None, [_copy("a", source)])
        assert json.loads((await _marker(admin, "a"))["after"]) == 7
        source.fail_after = None
        assert await pg_copy.copy_at_boot(None, [_copy("a", source)]) == 2
        assert source.reads == [None, 3, 7]


async def test_an_after_copy_step_that_fails_runs_again_before_the_copy_is_done(
    admin: Any,
) -> None:
    runs: list[str] = []

    async def step(_ch: Any) -> None:
        runs.append("step")
        if len(runs) == 1:
            raise ConnectionError("ClickHouse went away")

    source = _Source(3)
    async with _tables(admin, "a"):
        with pytest.raises(ConnectionError):
            await pg_copy.copy_at_boot(None, [_copy("a", source, after_copy=step)])
        marker = await _marker(admin, "a")
        assert marker["walked"] and marker["done_at"] is None
        assert await pg_copy.copy_at_boot(None, [_copy("a", source, after_copy=step)]) == 0
        assert runs == ["step", "step"] and len(source.reads) == 1
        assert (await _marker(admin, "a"))["done_at"] is not None


async def test_processes_booting_together_share_each_walk_and_copy_two_tables_at_once(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_copy, "PAGE_ROWS", 5)
    # Two boots in this process, each with the session a process's boot holds.
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 2)
    a, b = _Source(40, delay_s=0.05), _Source(40, delay_s=0.05)
    both = 0

    async def watch() -> None:
        nonlocal both
        while True:
            both = max(both, int(a.in_flight > 0 and b.in_flight > 0))
            await asyncio.sleep(0.005)

    watcher = asyncio.ensure_future(watch())
    async with _tables(admin, "a", "b"):
        copies = [_copy("a", a), _copy("b", b)]
        counts = await asyncio.gather(
            pg_copy.copy_at_boot(None, copies), pg_copy.copy_at_boot(None, copies)
        )
        watcher.cancel()
        assert sum(counts) == 80
        # Each page was read once, by one process or the other.
        assert len(a.reads) == len(set(map(str, a.reads))) == 9
        assert len(b.reads) == len(set(map(str, b.reads))) == 9
        assert both == 1
        # Neither returned before both tables were copied.
        for name in ("a", "b"):
            assert (await _marker(admin, name))["done_at"] is not None


async def test_clickhouse_only_copies_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    source = _Source(3)
    assert await pg_copy.copy_at_boot(None, [_copy("a", source)]) == 0
    assert source.reads == []


# The attempt buckets the rate test copies, two attempts each.
_BUCKETS = 1_000_000


@pytest.mark.slow
async def test_the_copy_rate(
    admin: Any, ch_client: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The buckets a second one walk copies: a million, read from a ClickHouse table of
    the production definition by the copy's own page statement and inserted into this
    Postgres. The operations docs size the copy with lower assumed rates."""
    from server.core import ch as ch_core
    from tests.unit.clickhouse_local import ddl

    database = f"loom_it_attempts_{uuid.uuid4().hex[:10]}"
    ch_client.command(f"CREATE DATABASE {database}")
    try:
        table = f"{database}.auth_attempts"
        ch_client.command(ddl("auth_attempts").replace("loom.auth_attempts", table, 1))
        # Each key's two attempts share a time, so a bucket, within the last hour.
        ch_client.command(
            f"INSERT INTO {table} (kind, key_sha256, at) SELECT 'login.address', "
            f"lower(hex(SHA256(toString(number % {_BUCKETS})))), "
            f"now64(3) - toIntervalSecond(number % {_BUCKETS} % 3000) "
            f"FROM numbers({2 * _BUCKETS})"
        )
        monkeypatch.setattr(attempts, "TABLE", table)
        ch = ch_core.CHClient()
        await ch.connect()
        try:
            started = time.monotonic()
            assert await pg_copy.copy_at_boot(ch, [attempts.COPY]) == _BUCKETS
            rate = _BUCKETS / (time.monotonic() - started)
        finally:
            await ch.disconnect()
    finally:
        ch_client.command(f"DROP DATABASE IF EXISTS {database} SYNC")
    assert await admin.fetchval("SELECT sum(n) FROM loom.auth_attempts") == 2 * _BUCKETS
    with capsys.disabled():
        print(f"\ncopy rate: {rate:,.0f} attempt buckets/s")
    assert rate > 30_000


async def test_the_auth_sweep_worker_runs_a_pass(admin: Any) -> None:
    from server.auth import pg_retention_sweep

    await _seed_bucket(admin, "login.address", "old", 4000)
    pass_context.begin(pg_retention_sweep.WORKER, resume_cursor="")
    try:
        result = await pg_retention_sweep.run_pass()
    finally:
        pass_context.clear()
    assert result.deleted == {"expired_attempts": 1, "expired_day_attempts": 0}
    assert await _rows(admin) == []
