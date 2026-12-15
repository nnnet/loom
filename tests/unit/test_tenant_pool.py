"""The tenant reserve every per-process pool keeps (server/core/tenant_pool.py). With
LOOM_TENANT_POOL_RESERVE above 0 an org holding every unit outside the reserve takes no
more, an org holding little still enters it, a freed unit goes to the waiting org holding
the fewest, one body past the pool less its reserve gets 413 and an org's own request cap
is held to that much; at 0 every pool admits as a plain counter or semaphore does."""

from __future__ import annotations

import ast
import asyncio
import random
import weakref
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path
from typing import Any

import pytest

from server.core import admission, ch, pg, retirement, tenant_pool, tenant_slots
from server.core.admission import Admission, PayloadTooLargeError, ServerBusyError
from server.core.errors import OverloadedError, RateLimitedError
from server.core.tenant_pool import TenantPool
from server.settings import settings
from tests.unit.pg_pool_fake import FakePool

ROOT = Path(__file__).resolve().parents[2]
MIB = admission.MIB


@pytest.fixture
def reserve(monkeypatch: pytest.MonkeyPatch) -> None:
    """A process serving requests, keeping a quarter of each pool in reserve."""
    monkeypatch.setattr(tenant_pool, "serving", lambda: True)
    monkeypatch.setattr(settings, "tenant_pool_reserve", 0.25)


@pytest.fixture(autouse=True)
def _pools(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(settings, "max_in_flight_requests", 8)
    monkeypatch.setattr(settings, "max_in_flight_held", 8)
    monkeypatch.setattr(settings, "max_in_flight_body_bytes", 8 * MIB)
    monkeypatch.setattr(settings, "max_in_flight_upload_bytes", 64 * MIB)
    monkeypatch.setattr(settings, "max_in_flight_uploads", 4)
    monkeypatch.setattr(settings, "tenant_max_concurrent_requests", 0)
    monkeypatch.setattr(tenant_slots, "_IN_FLIGHT", {})
    monkeypatch.setattr(tenant_slots, "_HELD", {})
    monkeypatch.setattr(tenant_slots, "_inflight_overrides", {})
    monkeypatch.setattr(pg, "_pool_places_by_loop", weakref.WeakKeyDictionary())
    monkeypatch.setattr(pg, "_class_places_by_loop", weakref.WeakKeyDictionary())
    yield
    # Every request gave back what it held, however it ended.
    assert admission.reading()["in_use"] == dict.fromkeys(admission.POOLS, 0)
    assert all(not pool.held for pool in admission._POOLS.values())


# ---------------------------------------------------------------- the rule


def test_without_a_reserve_a_pool_admits_on_room_alone() -> None:
    pool = TenantPool(lambda: 4)
    assert all(pool.take("noisy") for _ in range(4))
    assert not pool.take("quiet") and not pool.take()
    pool.give("noisy")
    assert pool.take("quiet")


def test_a_light_key_enters_the_reserve_and_a_heavy_one_cannot() -> None:
    pool = TenantPool(lambda: 16, reserve=lambda _size: 8)  # f = 1
    assert all(pool.take("noisy") for _ in range(8))
    assert not pool.take("noisy")
    assert pool.take("quiet") and not pool.take("quiet")
    assert all(pool.take(f"light {i}") for i in range(7))
    assert not pool.take("late")  # light keys filled the reserve, heavy keys never did
    assert pool.held["noisy"] == 8 and pool.in_use == 16


def test_a_unit_taken_before_its_key_is_claimed_under_the_rule() -> None:
    pool = TenantPool(lambda: 4, reserve=lambda _size: 1)  # f = 1
    for _ in range(3):
        assert pool.take()
        assert pool.claimable("noisy", 1)
        pool.claim("noisy", 1)
    assert pool.take()  # room alone: the key is not known yet
    assert not pool.claimable("noisy", 1) and pool.claimable("quiet", 1)


async def test_a_freed_unit_goes_to_the_waiter_holding_the_fewest() -> None:
    pool = TenantPool(lambda: 4, reserve=lambda _size: 2, floor=2)
    assert pool.take("noisy") and pool.take("noisy")  # every unit outside the reserve
    assert pool.take("early") and pool.take("other")  # the reserve, by two light keys
    early = asyncio.create_task(pool.enter(None, "early"))  # holds 1, asks first
    noisy = asyncio.create_task(pool.enter(None, "noisy"))  # holds 2: not admitted
    quiet = asyncio.create_task(pool.enter(None, "quiet"))  # holds 0, asks last
    await asyncio.sleep(0)
    assert pool.waiters == 3
    pool.give("other")
    await asyncio.sleep(0)
    assert quiet.done() and not early.done()
    pool.give("noisy")  # noisy holds 1 now and is admitted too: early is older
    await asyncio.sleep(0)
    assert early.done() and not noisy.done()
    assert pool.held == {"noisy": 1, "early": 2, "quiet": 1}
    noisy.cancel()
    await asyncio.gather(noisy, return_exceptions=True)
    assert pool.waiters == 0


async def test_without_a_reserve_a_freed_unit_goes_to_the_oldest_waiter() -> None:
    pool = TenantPool(lambda: 2)
    assert pool.take("noisy") and pool.take("noisy")
    first = asyncio.create_task(pool.enter(None, "noisy"))
    second = asyncio.create_task(pool.enter(None, "quiet"))
    await asyncio.sleep(0)
    pool.give("noisy")
    await asyncio.sleep(0)
    assert first.done() and not second.done()
    second.cancel()
    await asyncio.gather(second, return_exceptions=True)
    assert pool.waiters == 0 and pool.held == {"noisy": 2}


async def test_a_wait_that_ends_gives_nothing_away() -> None:
    pool = TenantPool(lambda: 1)
    assert pool.take("noisy")
    assert not await pool.enter(0.01, "quiet")
    waiting = asyncio.create_task(pool.enter(None, "quiet"))
    await asyncio.sleep(0)
    pool.give("noisy")  # handed to the waiter, which is cancelled before it runs
    waiting.cancel()
    await asyncio.gather(waiting, return_exceptions=True)
    assert pool.in_use == 0 and pool.held == {} and pool.waiters == 0


@pytest.mark.parametrize("reserve", [0, 2])
async def test_a_hand_off_reads_a_few_waiters_however_many_orgs_wait(
    monkeypatch: pytest.MonkeyPatch, reserve: int
) -> None:
    """An overloaded pool works on the event loop: an arrival at a full pool reads no
    waiter, and a freed unit reads the oldest, or with a reserve, once the heap is built,
    at most two keys' queues, never one per waiting key."""
    read: list[Any] = []

    def first_waiting(queue: Any) -> Any:
        read.append(queue)
        return next((w for w in queue if not w.future.done()), None)

    monkeypatch.setattr(tenant_pool, "_first_waiting", first_waiting)
    pool = TenantPool(lambda: 4, reserve=lambda _size: reserve)
    assert pool.take("noisy") and pool.take("noisy") and pool.take("a") and pool.take("b")
    noisy = [asyncio.create_task(pool.enter(None, "noisy")) for _ in range(100)]
    quiet = [asyncio.create_task(pool.enter(None, f"quiet {i}")) for i in range(100)]
    await asyncio.sleep(0)
    assert pool.waiters == 200 and not pool.take("late") and pool.full("late")
    assert read == []
    pool.give("a")  # with a reserve, the first hand-off builds the heap
    await asyncio.sleep(0)
    served = quiet if reserve else noisy
    assert served[0].done() and pool.waiters == 199
    for i in range(1, 50):
        read.clear()
        pool.give(f"quiet {i - 1}" if reserve else "noisy")
        await asyncio.sleep(0)
        assert served[i].done() and len(read) <= (2 if reserve else 1)
    for task in (*noisy, *quiet):
        task.cancel()
    await asyncio.gather(*noisy, *quiet, return_exceptions=True)
    assert pool.waiters == 0 and not pool._by_key and not pool._heap


def _by_reading_every_key(pool: TenantPool) -> Any:
    """The waiter a free unit goes to, by the rule applied to every waiting key's oldest."""
    bounds = pool.bounds()
    if bounds.size and pool.in_use >= bounds.size:
        return None
    heads = [next((w for w in q if not w.future.done()), None) for q in pool._by_key.values()]
    waiting = [w for w in heads if w is not None]
    if not bounds.reserve:
        return min(waiting, key=lambda w: w.order, default=None)
    admitted = [w for w in waiting if pool.admits(w.key)]
    return min(admitted, key=lambda w: (pool._held(w.key), w.order), default=None)


async def test_the_heap_picks_the_waiter_reading_every_key_would(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Seeded random takes, waits, gives, cancels and reserve changes: each waiter the heap
    picks is the one the rule picks over every waiting key's oldest."""
    rng = random.Random(3)
    reserve = [2]
    pool = TenantPool(lambda: 6, reserve=lambda _size: reserve[0], floor=2)
    keys = [None, *(f"org {i}" for i in range(8))]
    next_waiter = pool._next_waiter

    def checked() -> Any:
        want = _by_reading_every_key(pool)
        got = next_waiter()
        assert got is want
        assert len(pool._heap) <= 2 * len(keys) + 1  # replaced entries are dropped
        return got

    monkeypatch.setattr(pool, "_next_waiter", checked)
    held: list[str | None] = []  # one key per unit held
    waiting: list[tuple[str | None, asyncio.Task[bool]]] = []
    for _ in range(3000):
        roll = rng.random()
        if roll < 0.4:
            key = rng.choice(keys)
            waiting.append((key, asyncio.create_task(pool.enter(None, key))))
        elif roll < 0.75 and held:
            pool.give(held.pop(rng.randrange(len(held))))
        elif roll < 0.85 and waiting:
            rng.choice(waiting)[1].cancel()
        elif roll < 0.9:
            reserve[0] = rng.choice([0, 2, 3])
        elif pool.take(key := rng.choice(keys)):
            held.append(key)
        await asyncio.sleep(0)
        for key, task in [item for item in waiting if item[1].done()]:
            waiting.remove((key, task))
            if not task.cancelled():
                held.append(key)
    for _, task in waiting:
        task.cancel()
    await asyncio.gather(*(task for _, task in waiting), return_exceptions=True)
    for key in held:
        pool.give(key)
    assert pool.in_use == 0 and pool.held == {} and pool.waiters == 0 and not pool._heap


def test_only_a_process_serving_requests_keeps_the_reserve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "tenant_pool_reserve", 0.25)
    monkeypatch.setattr(settings, "pg_pool_max_size", 2)
    gate = retirement.get_gate()
    for role, fraction, connections in (("server", 0.25, 4), ("worker", 0.0, 2), ("", 0.0, 2)):
        monkeypatch.setattr(gate, "role", role)
        assert tenant_pool.reserve_fraction() == fraction, role
        assert pg._pool_size() == connections, role


# ---------------------------------------------------------------- the admission pools


def _admit(key: str, slot: str) -> Admission:
    """A request that took `slot` on arrival and then learned its org."""
    adm = Admission()
    try:
        adm.take(slot)
        adm.identify(key)
    except ServerBusyError:
        adm.release()
        raise
    return adm


def _body(key: str, total: int, *, upload: bool = False) -> Admission:
    adm = Admission(upload=upload)
    adm.identify(key)
    try:
        adm.reserve(total)
    except ServerBusyError:
        adm.release()
        raise
    return adm


@pytest.mark.usefixtures("reserve")
@pytest.mark.parametrize("slot", [admission.REQUESTS, admission.HELD])
def test_a_quiet_org_enters_a_slot_pools_reserve_and_the_noisy_one_cannot(slot: str) -> None:
    with ExitStack() as held:
        for _ in range(6):  # a pool of 8 keeps 2
            held.callback(_admit("noisy", slot).release)
        with pytest.raises(ServerBusyError) as refused:
            _admit("noisy", slot)
        assert refused.value.status_code == 429 and refused.value.extra["reason"] == slot
        held.callback(_admit("quiet", slot).release)
        with pytest.raises(ServerBusyError):
            _admit("quiet", slot)  # the floor: one unit of the reserve
        held.callback(_admit("other", slot).release)


@pytest.mark.usefixtures("reserve")
def test_a_refusal_by_the_reserve_says_so_and_counts_apart() -> None:
    """A pool with room that turns an org away says it keeps the rest for light orgs, and
    counts as tenant_reserve, not as the pool being full."""
    before = dict(admission.reading()["refused_total"])
    with ExitStack() as held:
        for _ in range(6):
            held.callback(_admit("noisy", admission.REQUESTS).release)
            held.callback(_body("noisy", MIB).release)
        with pytest.raises(ServerBusyError) as slot:
            _admit("noisy", admission.REQUESTS)  # refused as it claims its slot
        with pytest.raises(ServerBusyError) as body:
            _body("noisy", MIB)  # refused as it takes its bytes
        for refused in (slot, body):
            assert "for orgs that hold little of them" in refused.value.message
        held.callback(_admit("a", admission.REQUESTS).release)
        held.callback(_admit("b", admission.REQUESTS).release)
        with pytest.raises(ServerBusyError) as full:
            _admit("c", admission.REQUESTS)
        assert full.value.message.startswith("this server is at its limit of in-flight requests")
    after = admission.reading()["refused_total"]
    assert after[admission.TENANT_RESERVE] - before[admission.TENANT_RESERVE] == 2
    assert after[admission.REQUESTS] - before[admission.REQUESTS] == 1


@pytest.mark.usefixtures("reserve")
def test_each_entry_of_a_batch_holds_its_slot_as_its_own_orgs() -> None:
    """A `POST /mcp` batch whose entries act in different orgs (a wildcard-org token): its
    body counts as its first entry's org's, and each entry's request slot as that entry's
    org's, so the reserve judges each entry by its own org."""
    with ExitStack() as held, admission.admitted(Admission()) as batch:
        batch.reserve(MIB)  # read before any entry's org is known
        with admission.entry():
            batch.identify("light")
        for _ in range(6):
            held.callback(_admit("noisy", admission.REQUESTS).release)
        held.callback(_admit("light", admission.REQUESTS).release)
        with admission.entry():
            batch.identify("quiet")  # as light's, which holds 1, it would be refused
            assert admission._POOLS[admission.REQUESTS].held == {
                "noisy": 6,
                "light": 1,
                "quiet": 1,
            }
        assert admission._POOLS[admission.BODY_BYTES].held == {"light": MIB}


@pytest.mark.parametrize("slot", [admission.REQUESTS, admission.HELD])
def test_without_a_reserve_the_noisy_org_fills_a_slot_pool(slot: str) -> None:
    with ExitStack() as held:
        for _ in range(8):
            held.callback(_admit("noisy", slot).release)
        with pytest.raises(ServerBusyError):
            _admit("quiet", slot)


@pytest.mark.usefixtures("reserve")
def test_a_long_poll_moves_to_the_held_pool_only_within_its_orgs_reserve() -> None:
    with ExitStack() as held:
        for _ in range(6):
            held.callback(_admit("noisy", admission.HELD).release)
        moving = _admit("noisy", admission.REQUESTS)
        held.callback(moving.release)
        assert not moving.hold() and moving.slot == admission.REQUESTS
        quiet = _admit("quiet", admission.REQUESTS)
        held.callback(quiet.release)
        assert quiet.hold() and quiet.slot == admission.HELD


@pytest.mark.usefixtures("reserve")
def test_a_quiet_org_enters_the_body_pools_reserve_and_the_noisy_one_cannot() -> None:
    with ExitStack() as held:
        for _ in range(6):  # 8 MiB keeps 2 MiB, and an org up to 256 KiB of them
            held.callback(_body("noisy", MIB).release)
        with pytest.raises(ServerBusyError) as refused:
            _body("noisy", MIB)
        assert refused.value.extra["reason"] == admission.BODY_BYTES
        held.callback(_body("quiet", 200 * 1024).release)
        with pytest.raises(ServerBusyError):
            _body("quiet", 100 * 1024)
        # A body read before its token, as a POST /mcp is, is claimed for its org later.
        early = Admission()
        held.callback(early.release)
        early.reserve(100 * 1024)
        with pytest.raises(ServerBusyError):
            early.identify("noisy")


@pytest.mark.usefixtures("reserve")
def test_a_quiet_org_enters_the_upload_pools_reserve_and_the_noisy_one_cannot() -> None:
    with ExitStack() as held:
        for _ in range(3):  # 4 uploads keep 1
            held.callback(_body("noisy", MIB, upload=True).release)
        with pytest.raises(ServerBusyError) as refused:
            _body("noisy", MIB, upload=True)
        assert refused.value.extra["reason"] == admission.UPLOADS
        held.callback(_body("quiet", MIB, upload=True).release)


@pytest.mark.usefixtures("reserve")
def test_upload_bytes_keep_no_reserve() -> None:
    """One full-size upload's peak is the whole pool, so the pool keeps none."""
    upload = _body("noisy", 64 * MIB, upload=True)
    upload.release()


@pytest.mark.usefixtures("reserve")
def test_one_body_past_the_pool_less_its_reserve_gets_413() -> None:
    with pytest.raises(PayloadTooLargeError) as caught:
        _body("quiet", 6 * MIB + 1)
    assert caught.value.status_code == 413 and caught.value.extra["limit_bytes"] == 6 * MIB
    _body("quiet", 6 * MIB).release()


def test_without_a_reserve_the_413_bound_is_the_whole_pool() -> None:
    with pytest.raises(PayloadTooLargeError) as caught:
        _body("quiet", 8 * MIB + 1)
    assert caught.value.extra["limit_bytes"] == 8 * MIB
    _body("quiet", 8 * MIB).release()


# ---------------------------------------------------------------- an org's own cap


@contextmanager
def _request(org: str) -> Iterator[None]:
    """One request: its arrival slot, then its org's tenant slot."""
    with admission.admitted(Admission()) as adm:
        adm.take(admission.REQUESTS)
        with tenant_slots.hold(org):
            yield


@pytest.mark.usefixtures("reserve")
def test_an_override_above_the_unreserved_pool_is_held_to_it_and_a_quiet_org_enters() -> None:
    tenant_slots.set_inflight_cap("noisy", 100)
    assert tenant_slots.inflight_cap("noisy") == 6  # 8 less a reserve of 2
    with ExitStack() as held:
        for _ in range(6):
            held.enter_context(_request("noisy"))
        with pytest.raises(RateLimitedError), _request("noisy"):
            pass
        with _request("quiet"):
            assert tenant_slots._IN_FLIGHT == {"noisy": 6}


def test_without_a_reserve_an_override_is_held_to_the_whole_pool() -> None:
    tenant_slots.set_inflight_cap("noisy", 100)
    assert tenant_slots.inflight_cap("noisy") == 8
    tenant_slots.set_inflight_cap("noisy", 3)
    assert tenant_slots.inflight_cap("noisy") == 3


# ---------------------------------------------------------------- ClickHouse slots


class _Result:
    column_names = ("value",)
    result_rows = [(1,)]


class _Driver:
    """A ClickHouse driver whose reads naming `hold` wait for `release`."""

    def __init__(self) -> None:
        self.release = asyncio.Event()

    async def query(self, sql: str, parameters: Any = None, settings: Any = None) -> Any:
        if "hold" in sql:
            await self.release.wait()
        return _Result()

    async def close(self) -> None:
        return None


def _ch(monkeypatch: pytest.MonkeyPatch) -> tuple[ch.CHClient, _Driver]:
    monkeypatch.setattr(settings, "ch_pool_maxsize", 8)
    monkeypatch.setattr(settings, "ch_pool_wait_ms", 100)
    monkeypatch.setattr(settings, "ch_timeout_read_s", 0.5)
    client = ch.CHClient()
    driver = _Driver()
    client._client = driver  # type: ignore[assignment]
    return client, driver


async def _read(client: ch.CHClient, org: str, sql: str, *, share: bool = False) -> Any:
    with tenant_slots.hold(org), ch.bulk_share() if share else nullcontext():
        return await client.query_all(sql)


@pytest.mark.usefixtures("reserve")
async def test_a_quiet_org_enters_the_clickhouse_pools_reserve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, driver = _ch(monkeypatch)
    noisy = [asyncio.create_task(_read(client, "noisy", "SELECT hold")) for _ in range(6)]
    await asyncio.sleep(0.01)
    assert client._slots is not None and client._slots.held == {"noisy": 6}
    with pytest.raises(OverloadedError):
        await _read(client, "noisy", "SELECT 1")  # waits out ch_pool_wait_ms, refused
    assert await asyncio.wait_for(_read(client, "quiet", "SELECT 1"), 0.05) == [{"value": 1}]
    driver.release.set()
    await asyncio.gather(*noisy)
    assert client._slots.in_use == 0 and client._slots.held == {}


async def test_without_a_reserve_the_noisy_org_fills_the_clickhouse_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, driver = _ch(monkeypatch)
    noisy = [asyncio.create_task(_read(client, "noisy", "SELECT hold")) for _ in range(8)]
    await asyncio.sleep(0.01)
    with pytest.raises(OverloadedError):
        await _read(client, "quiet", "SELECT 1")
    driver.release.set()
    await asyncio.gather(*noisy)


@pytest.mark.usefixtures("reserve")
async def test_a_quiet_org_enters_the_clickhouse_shares_reserve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, driver = _ch(monkeypatch)  # a share of 4 keeps 1
    noisy = [
        asyncio.create_task(_read(client, "noisy", "SELECT hold", share=True)) for _ in range(3)
    ]
    await asyncio.sleep(0.01)
    late = asyncio.create_task(_read(client, "noisy", "SELECT 1", share=True))
    quiet = await asyncio.wait_for(_read(client, "quiet", "SELECT 1", share=True), 0.05)
    assert quiet == [{"value": 1}] and not late.done()
    driver.release.set()
    await asyncio.gather(*noisy, late)


# ---------------------------------------------------------------- Postgres connections


@contextmanager
def _as(org: str) -> Iterator[None]:
    before = tenant_pool.set_key(org)
    try:
        yield
    finally:
        tenant_pool.set_key(before)


async def _connection(pool: FakePool, org: str, leave: asyncio.Event) -> None:
    with _as(org):
        async with pg._acquire(pool):
            await leave.wait()


async def _checkout(pool: FakePool, org: str) -> None:
    with _as(org):
        async with pg._acquire(pool):
            pass


@pytest.mark.usefixtures("reserve")
async def test_a_quiet_org_takes_the_two_reserved_postgres_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "pg_pool_max_size", 2)
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 100)
    pool, leave = FakePool(), asyncio.Event()
    noisy = [asyncio.create_task(_connection(pool, "noisy", leave)) for _ in range(2)]
    await asyncio.sleep(0.01)
    with pytest.raises(pg.PgPoolBusyError):
        await _checkout(pool, "noisy")
    quiet = [asyncio.create_task(_connection(pool, "quiet", leave)) for _ in range(2)]
    await asyncio.sleep(0.01)
    assert pg.pool_reading()["in_use"] == 4 and pg.pool_reading()["max"] == 4
    with pytest.raises(pg.PgPoolBusyError):
        await _checkout(pool, "other")  # light orgs filled the reserve
    leave.set()
    await asyncio.gather(*noisy, *quiet)
    assert pg._pool_places().held == {}


async def test_without_a_reserve_the_noisy_org_fills_the_postgres_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "pg_pool_max_size", 2)
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 100)
    pool, leave = FakePool(), asyncio.Event()
    noisy = [asyncio.create_task(_connection(pool, "noisy", leave)) for _ in range(2)]
    await asyncio.sleep(0.01)
    assert pg.pool_reading()["max"] == 2
    with pytest.raises(pg.PgPoolBusyError):
        await _checkout(pool, "quiet")
    leave.set()
    await asyncio.gather(*noisy)


# ---------------------------------------------------------------- census

# The per-process gates outside the reserve, and why each stays outside it.
OUTSIDE_RESERVE = {
    ("server/core/ch.py", "_stream_slots"): "a streamed read runs in a held call, which the held "
    "pool's reserve admits",
    ("server/core/ch.py", "_heartbeat_slots"): "the process's own liveness statements: no org's",
    ("server/core/ch.py", "_proof_slots"): "a coordination proof is shared by every request "
    "waiting on it",
    ("server/core/pg.py", "_latch_proof_places_by_loop"): "a Postgres session-protection proof is "
    "shared by every request waiting on it",
}
FILES = (
    "server/core/admission.py",
    "server/core/ch.py",
    "server/core/pg.py",
    "server/core/tenant_slots.py",
)


def _semaphore_lines(path: str) -> list[tuple[int, str]]:
    text = (ROOT / path).read_text()
    lines = text.splitlines()
    found = []
    for node in ast.walk(ast.parse(text)):
        if isinstance(node, ast.Call) and ast.unparse(node.func).endswith("Semaphore"):
            found.append((node.lineno, lines[node.lineno - 1]))
    return found


def test_every_per_process_pool_keeps_the_reserve(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails on a pool a request takes from that bypasses `TenantPool`: an admission pool,
    the ClickHouse slots or their share, or the Postgres places, or a new semaphore in the
    files that hold them that OUTSIDE_RESERVE does not name with its reason."""
    monkeypatch.setattr(settings, "ch_pool_maxsize", 8)
    client = ch.CHClient()
    pools: dict[str, Any] = {name: admission._POOLS[name] for name in admission.POOLS}
    pools["clickhouse slots"] = client._slots
    pools["clickhouse share"] = client._share_slots

    async def postgres() -> None:
        pools["postgres pool"] = pg._pool_places()
        for name in pg._class_caps():
            pools[f"postgres {name} sessions"] = pg._class_places(name)

    asyncio.run(postgres())
    for name, pool in pools.items():
        assert isinstance(pool, TenantPool), name
    seen = set()
    for path in FILES:
        for lineno, line in _semaphore_lines(path):
            named = [key for key in OUTSIDE_RESERVE if key[0] == path and key[1] in line]
            assert named, f"{path}:{lineno} builds a pool outside the tenant reserve: {line}"
            seen.update(named)
    assert seen == set(OUTSIDE_RESERVE), f"stale entries: {set(OUTSIDE_RESERVE) - seen}"


@pytest.mark.usefixtures("reserve")
def test_optional_work_counts_only_the_unreserved_slots_as_free(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Taken-up reads start only with free slots (`ch.pool_has_room`): the reserve is not
    theirs to fill."""
    monkeypatch.setattr(settings, "ch_pool_maxsize", 8)
    monkeypatch.setattr(settings, "ch_pool_wait_ms", 100)
    assert ch.pool_has_room(6) and not ch.pool_has_room(7)
