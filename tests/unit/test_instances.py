"""loom.instances: each process's heartbeat row, the live replica count the rate
limiter divides by, and the beat's drift check and leader publish."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import deployment_config as dc
from server.core import election_fence, instances, org_registry, pg, ratelimit
from server.core.ch import _heartbeat_slot_var
from server.core.election_fence import NO_TERM
from server.core.ratelimit import Limit, Limiter
from server.settings import settings

# The term `leader.leading_term()` gives an `auto` process that leads the deployment under
# ClickHouse-only, as here: fenced, with no token, since only a Postgres take draws one.
_LEADING = NO_TERM


class _Ch:
    """Holds instance rows by key, as KeeperMap does, and the config row."""

    def __init__(self, live: list[dict[str, Any]] | None = None) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.extra_live = live or []
        self.executed: list[str] = []
        self.config: dict[str, Any] | None = None

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        if "system.tables" in sql:
            return {"engine": "KeeperMap"}
        if self.config is None:
            return None
        import json

        return {"value": json.dumps(self.config), "published_by": "", "published_at": ""}

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        assert params is not None
        mine = [
            {**r, "last_stopped": r["stopped"]}
            for r in self.rows.values()
            if r["deployment"] == params["dep"] and not r["stopped"]
        ]
        return mine + self.extra_live

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        if table == instances.TABLE:
            for r in rows:
                self.rows[r["instance_id"]] = r
        elif table == instances.CELL_TABLE:
            raise AssertionError("a cell row went to ClickHouse")
        else:
            self.config = json.loads(str(rows[0]["value"]))

    async def execute(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> None:
        self.executed.append(sql)


class _Postgres:
    """The Postgres authority: a beat's transactions land their upserts in `rows`, and the
    pooled statements outside a transaction (the leader's sweep) are recorded in `pooled`.
    With `fail_beat` set every transaction is refused, as a pool whose connections stay held
    refuses one; with `held` set every statement waits for it."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.transactions: list[list[str]] = []
        self.pooled: list[tuple[Any, ...]] = []
        self.fail_beat = False
        self.held: asyncio.Event | None = None
        monkeypatch.setattr(settings, "storage_authority", "postgres")

        @contextlib.asynccontextmanager
        async def transaction() -> AsyncIterator[Any]:
            if self.fail_beat:
                raise pg.PgPoolBusyError("every pooled connection is in use")
            if self.held is not None:
                await self.held.wait()
            sent: list[str] = []
            self.transactions.append(sent)

            async def execute(sql: str, *args: Any) -> str:
                assert not _heartbeat_slot_var.get(), "the cell beat took a ClickHouse slot"
                sent.append(sql)
                if sql == instances._UPSERT_CELL:
                    instance_id, cell, mode, fingerprint = args
                    self.rows[instance_id] = {
                        "cell": cell,
                        "tenancy_mode": mode,
                        "fingerprint": json.loads(fingerprint),
                    }
                return "OK"

            yield SimpleNamespace(execute=execute)

        async def pooled(sql: str, *args: Any) -> str:
            if self.held is not None:
                await self.held.wait()
            self.pooled.append((sql, *args))
            return "DELETE 0"

        monkeypatch.setattr(pg, "transaction", transaction)
        monkeypatch.setattr(pg, "execute", pooled)


async def _its_tasks() -> None:
    """Wait for the Postgres tasks a beat started (the cell upsert, the leader's sweep)."""
    await asyncio.gather(*(asyncio.all_tasks() - {asyncio.current_task()}))


def _beat(ch: Any, term: election_fence.Term | None = None) -> None:
    """One beat, then the tasks it started."""

    async def run() -> None:
        await instances.tick(ch, term=term)
        await _its_tasks()

    asyncio.run(run())


@pytest.fixture(autouse=True)
def _fresh(monkeypatch: pytest.MonkeyPatch) -> Any:
    instances._reset_for_tests()
    monkeypatch.setattr(settings, "deployment", True)
    monkeypatch.setattr(settings, "replica_count", 1)
    monkeypatch.setattr(settings, "web_workers", 1)
    monkeypatch.setitem(dc.STATE, "drift", [])
    yield
    instances._reset_for_tests()


def test_a_beat_writes_this_process_row_with_its_fingerprints() -> None:
    ch = _Ch()
    asyncio.run(instances.tick(ch, term=None))
    row = ch.rows[instances.instance_id()]
    assert row["deployment"] == 1 and row["stopped"] == 0
    assert row["build_commit"] == settings.build_commit
    assert row["config_fp"] == dc.fingerprints(settings)["config_fp"]
    assert {"settings_fp", "keys_fp", "started_at", "host", "pid"} <= set(row)
    assert row["serving"] == 1 and row["schema_version"] == instances.schema_version() > 0


def test_a_postgres_beat_upserts_its_cell_row_committed_locally(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One transaction that commits after the local flush, so a stalled synchronous standby
    holds no beat, and outside ClickHouse's heartbeat slot."""
    postgres = _Postgres(monkeypatch)
    ch = _Ch()
    _beat(ch)
    assert postgres.transactions == [[org_registry.LOCAL_COMMIT, instances._UPSERT_CELL]]
    row = instances.cell_row()
    assert postgres.rows[instances.instance_id()] == {
        "cell": row["cell"],
        "tenancy_mode": row["tenancy_mode"],
        "fingerprint": json.loads(row["fingerprint"]),
    }
    assert postgres.pooled == [] and list(ch.rows) == [instances.instance_id()]


def test_the_next_beat_carries_a_changed_mode_and_the_first_cell_state_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    postgres = _Postgres(monkeypatch)
    mode, marked = ["recording"], [None]
    monkeypatch.setattr(instances.cell, "reported_mode", lambda: mode[0])
    monkeypatch.setattr(instances.cell, "marked", lambda: marked[0])
    ch = _Ch()
    _beat(ch)
    row = postgres.rows[instances.instance_id()]
    assert (row["tenancy_mode"], row["fingerprint"]["marked"]) == ("recording", None)
    mode[0], marked[0] = "enforced", True
    _beat(ch)
    row = postgres.rows[instances.instance_id()]
    assert (row["tenancy_mode"], row["fingerprint"]["marked"]) == ("enforced", True)


def test_a_failed_cell_beat_leaves_the_rest_of_the_beat_to_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The beat still checks the configuration and, on the leader, publishes and sweeps;
    the next beat writes the row."""
    postgres = _Postgres(monkeypatch)
    postgres.fail_beat = True
    ran: list[str] = []

    async def check(_ch: Any) -> None:
        ran.append("check")

    async def publish(_ch: Any, **_: Any) -> None:
        ran.append("publish")

    monkeypatch.setattr(dc, "check", check)
    monkeypatch.setattr(dc, "publish", publish)
    monkeypatch.setattr(instances.org_registry, "sweep_readers", lambda _t: ran.append("readers"))
    ch = _Ch()
    _beat(ch, _LEADING)
    assert ran == ["check", "publish", "readers"] and postgres.rows == {}
    assert [sql for sql, *_ in postgres.pooled] == [instances._SWEEP_CELL_ROWS]
    postgres.fail_beat = False
    _beat(ch)
    assert instances.instance_id() in postgres.rows


def test_the_leader_sweeps_old_cell_rows_in_postgres_in_its_term(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    postgres = _Postgres(monkeypatch)
    ch = _Ch()
    _beat(ch, election_fence.Term(7))
    assert postgres.pooled == [(instances._SWEEP_CELL_ROWS, instances.PRUNE_AFTER_S, False, 7)]
    assert [sql.split()[2] for sql in ch.executed] == ["loom.instances"]


def test_a_cell_upsert_waiting_for_the_pool_holds_no_instance_beat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `tick` awaits the upsert or the leader's sweep: with request work holding
    the pool, each instance row would go out an acquire wait late and could leave the live
    window. While one upsert waits, the next beat starts none."""
    postgres = _Postgres(monkeypatch)
    ch = _Ch()

    async def run() -> None:
        postgres.held = asyncio.Event()
        await asyncio.wait_for(instances.tick(ch, term=election_fence.Term(7)), timeout=1)
        await asyncio.wait_for(instances.tick(ch, term=None), timeout=1)
        assert list(ch.rows) == [instances.instance_id()] and postgres.transactions == []
        postgres.held.set()
        await _its_tasks()

    asyncio.run(run())
    assert postgres.transactions == [[org_registry.LOCAL_COMMIT, instances._UPSERT_CELL]]
    assert [sql for sql, *_ in postgres.pooled] == [instances._SWEEP_CELL_ROWS]


def test_a_clickhouse_only_beat_sends_no_cell_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    touched: list[str] = []

    def postgres(name: str) -> Any:
        # Records the call itself, so a transaction never entered counts too.
        def call(*_a: Any, **_k: Any) -> Any:
            touched.append(name)
            raise AssertionError(f"pg.{name} called under ClickHouse-only")

        return call

    for name in ("transaction", "execute", "fetch", "fetchrow", "fetchval"):
        monkeypatch.setattr(pg, name, postgres(name))
    ch = _Ch()
    _beat(ch, _LEADING)
    assert touched == [] and list(ch.rows) == [instances.instance_id()]
    assert not any("cell_heartbeats" in sql for sql in ch.executed)


@pytest.mark.parametrize("why", ["draining", "drifted"])
def test_a_draining_or_drifted_process_takes_no_rate_limit_share(
    monkeypatch: pytest.MonkeyPatch, why: str
) -> None:
    """It answers no traffic, so the live replicas' shares leave it out."""
    if why == "draining":
        monkeypatch.setattr("server.core.readiness.draining", lambda: True)
    else:
        monkeypatch.setattr(dc, "drift", lambda: ["LOOM_EMBEDDING_MODEL differs"])
    assert instances.row(stopped=False)["serving"] == 0


def test_a_stopped_process_stops_counting() -> None:
    ch = _Ch()
    asyncio.run(instances.tick(ch, term=None))
    assert asyncio.run(instances.read_live(ch))
    asyncio.run(instances.stop(ch))
    assert asyncio.run(instances.read_live(ch)) == []


def test_the_replica_count_is_the_live_hosts() -> None:
    """Three hosts live: each one's cap is a third, though the setting says 1."""
    others = [
        {"instance_id": f"i{n}", "host": f"h{n}", "config_fp": "", "serving": 1} for n in (1, 2)
    ]
    asyncio.run(instances.tick(_Ch(others), term=None))
    assert instances.live_hosts() == 3
    assert ratelimit.replica_count() == 3
    assert ratelimit.effective_divisor(shared=True) == 3


def test_two_workers_of_one_host_are_one_replica(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "web_workers", 2)
    twin = [{"instance_id": "w2", "host": instances._host(), "config_fp": "", "serving": 1}]
    asyncio.run(instances.tick(_Ch(twin), term=None))
    assert ratelimit.replica_count() == 1
    assert ratelimit.effective_replicas() == 2


def test_a_workers_host_that_serves_no_traffic_is_not_a_replica() -> None:
    """One web host and one workers-only host: the web host keeps its whole cap."""
    workers = [{"instance_id": "w", "host": "workers-host", "config_fp": "", "serving": 0}]
    asyncio.run(instances.tick(_Ch(workers), term=None))
    assert instances.live_hosts() == 1
    assert ratelimit.effective_divisor(shared=True) == 1
    assert ratelimit.effective_divisor(shared=False) == 1


def test_a_process_that_serves_no_traffic_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "serves_traffic", False)
    ch = _Ch()
    asyncio.run(instances.tick(ch, term=None))
    assert ch.rows[instances.instance_id()]["serving"] == 0
    assert instances.live_hosts() is None  # nothing serving was read: the setting counts


def test_each_beat_names_the_lease_the_process_contends_for_then(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    contends = ["workers_supervisor"]
    monkeypatch.setattr(instances, "_workers_lease", lambda: contends[0])
    ch = _Ch()
    asyncio.run(instances.tick(ch, term=None))
    assert ch.rows[instances.instance_id()]["workers_lease"] == "workers_supervisor"
    contends[0] = ""  # it gave the lease up, or began draining
    asyncio.run(instances.tick(ch, term=None))
    assert ch.rows[instances.instance_id()]["workers_lease"] == ""


def test_the_setting_is_the_floor_and_the_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "replica_count", 4)
    assert ratelimit.replica_count() == 4  # never read
    asyncio.run(instances.tick(_Ch(), term=None))
    assert ratelimit.replica_count() == 4  # one live host, floored
    read_at, rows = instances._live or (0.0, [])
    instances._live = (read_at - instances.live_window_s() - 1, rows * 9)
    assert instances.live_hosts() is None  # stale: the setting again
    assert ratelimit.replica_count() == 4


def test_outside_the_deployment_the_setting_alone_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "deployment", False)
    others = [{"instance_id": "x", "host": "elsewhere", "config_fp": "", "serving": 1}]
    asyncio.run(instances.tick(_Ch(others), term=None))
    assert ratelimit.replica_count() == 1


def test_live_buckets_follow_a_replica_joining(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "ratelimit_shared", "off")
    lim = Limiter()
    lim.set_namespace_limit("ns", "memory", Limit(capacity=100, rate=10))
    assert lim.check("ns", "memory.set").limit == 100
    bucket = lim._ns_buckets[("", "ns", "memory")]
    assert bucket.rate == 10
    monkeypatch.setattr(instances, "live_hosts", lambda: 2)
    res = lim.check("ns", "memory.set")
    assert bucket.rate == 5  # the rate is shared, the capacity is each replica's
    assert res.limit == 100


@pytest.mark.parametrize("shared", ["off", "on"])
def test_a_one_request_limit_stays_usable_when_a_replica_joins(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, shared: str
) -> None:
    """A 1/1 limit keeps its one-request burst when a replica joins, refilled at
    half the rate."""
    now = [1000.0]
    monkeypatch.setattr(settings, "ratelimit_shared", shared)
    monkeypatch.setattr(settings, "ratelimit_shared_path", str(tmp_path / "rl"))
    monkeypatch.setattr(settings, "web_workers", 1)
    lim = Limiter(clock=lambda: now[0])
    lim.set_namespace_limit("ns", ratelimit.op_class_for("memory.set"), Limit(capacity=1, rate=1))
    assert lim.check("ns", "memory.set").allowed
    monkeypatch.setattr(instances, "live_hosts", lambda: 2)
    admitted = 0
    for _ in range(600):  # ten minutes, one request a second
        now[0] += 1.0
        admitted += lim.check("ns", "memory.set").allowed
    assert admitted >= 290  # half the rate, one per two seconds


def test_a_beat_flags_drift_and_the_leader_replaces_only_a_snapshot_it_agrees_with() -> None:
    ch = _Ch()
    stored = dc.snapshot(settings.model_copy(update={"embedding_dim": 7}))
    ch.config = stored
    asyncio.run(instances.tick(ch, term=None))
    assert any("LOOM_EMBEDDING_DIM" in p for p in dc.drift())
    # A drifted leader keeps the deployment's snapshot: `loom deployment publish` replaces it.
    asyncio.run(instances.tick(ch, term=_LEADING))
    assert ch.config == stored and dc.drift()
    # The leader sweeps old instance keys. The cell rows are Postgres rows, and nothing
    # writes ClickHouse's loom.cell_heartbeats, so no sweep of it runs in either mode.
    assert any("loom.instances DELETE" in sql for sql in ch.executed)
    assert not any("cell_heartbeats" in sql for sql in ch.executed)
    # No other live instance runs the stored one: the leader adopts its own.
    ch.config = {**dc.snapshot(settings), "note": "another build's snapshot"}
    asyncio.run(instances.tick(ch, term=_LEADING))
    assert ch.config == dc.snapshot(settings) and dc.drift() == []


def test_a_failed_beat_never_raises() -> None:
    class _Down(_Ch):
        async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
            raise ConnectionError("down")

    asyncio.run(instances.tick(_Down(), term=_LEADING))
    asyncio.run(instances.stop(_Down()))


def test_a_forked_worker_gets_its_own_id(monkeypatch: pytest.MonkeyPatch) -> None:
    first = instances.instance_id()
    monkeypatch.setattr(instances.os, "getpid", lambda: -1)
    assert instances.instance_id() != first


def test_the_boot_beat_and_the_stop_carry_the_heartbeat_tag() -> None:
    """They run in the lifespan's context: tagged for the call only."""
    from server.core.ch import current_query_tag

    tags: list[str] = []

    class _Tagged(_Ch):
        async def insert(self, table: str, rows: list[dict[str, Any]], **kw: Any) -> None:
            tags.append(current_query_tag())
            await super().insert(table, rows, **kw)

    async def _boot_and_stop() -> str:
        ch = _Tagged()
        task = await instances.start(ch, lambda: None, label="t")
        task.cancel()
        await instances.stop(ch)
        return current_query_tag()

    assert asyncio.run(_boot_and_stop()) == ""
    assert tags and set(tags) == {instances.QUERY_TAG}


def test_a_failing_beat_read_is_logged_once_and_the_beat_goes_on(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    checked: list[bool] = []

    async def fails(_ch: Any) -> None:
        raise TimeoutError()

    async def quiet(*_: Any, **__: Any) -> Any:
        return []

    async def check(_ch: Any) -> None:
        checked.append(True)

    monkeypatch.setattr(instances, "_on_beat", fails)
    monkeypatch.setattr(instances, "beat", quiet)
    monkeypatch.setattr(instances, "read_live", quiet)
    monkeypatch.setattr(dc, "check", check)
    with caplog.at_level("WARNING"):
        asyncio.run(instances.tick(object(), term=None))
    assert checked == [True]
    (failed,) = [r.getMessage() for r in caplog.records if "beat read failed" in r.getMessage()]
    assert "TimeoutError" in failed


def test_a_beat_that_missed_clickhouse_runs_no_beat_read(monkeypatch: pytest.MonkeyPatch) -> None:
    reads: list[bool] = []

    async def read(_ch: Any) -> None:
        reads.append(True)

    async def down(*_: Any, **__: Any) -> Any:
        raise RuntimeError("Code: 210. Connection refused")

    async def quiet(*_: Any, **__: Any) -> Any:
        return None

    monkeypatch.setattr(instances, "_on_beat", read)
    monkeypatch.setattr(instances, "beat", down)
    monkeypatch.setattr(dc, "check", quiet)
    asyncio.run(instances.tick(object(), term=None))
    assert reads == []


def test_the_lifespan_reads_the_workers_lease_on_each_beat() -> None:
    # The other lifespan wiring tests read the source too: running the lifespan needs a server.
    import inspect

    from server import main

    assert "on_beat=boot.refresh_instance_state" in inspect.getsource(main.lifespan)


def test_tick_and_stop_keep_beating_when_the_request_pool_is_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Heartbeat writes and live reads use their own reserved slot beside the pool, so a
    saturated request pool cannot starve liveness or move the `loom.ch.pool.*` gauges."""
    import server.core.ch as ch_mod
    from server.core.errors import OverloadedError

    class _Result:
        column_names = ("instance_id", "schema_version", "serving", "host")
        result_rows = [("another-process", 121, 1, "replica-b")]

    class _Driver:
        def __init__(self) -> None:
            self.sent: list[str] = []

        async def query(self, sql: str, **_: Any) -> Any:
            self.sent.append(" ".join(sql.split())[:28])
            return _Result()

        async def insert(self, table: str, data: Any, **_: Any) -> None:
            self.sent.append(f"INSERT {table}")

    monkeypatch.setattr(settings, "deployment", False)
    monkeypatch.setattr(settings, "ch_pool_maxsize", 2)
    monkeypatch.setattr(settings, "ch_pool_wait_ms", 20)
    monkeypatch.setattr(settings, "instance_heartbeat_seconds", 0.05)

    async def _run() -> None:
        client = ch_mod.CHClient()
        driver = _Driver()
        client._client = driver  # type: ignore[assignment]
        await instances.tick(client, term=None)
        assert len(instances.live_rows()) == 1

        # Hold every request pool slot.
        for _ in range(settings.ch_pool_maxsize):
            assert await client._acquire_slot("request read", "-")
        try:
            reading_before = ch_mod.pool_reading()
            # A regular request statement still hits 503 OVERLOADED when the pool is full.
            with pytest.raises(OverloadedError):
                await client.query_all("SELECT 1")
            reading_after_request = ch_mod.pool_reading()
            assert (
                reading_after_request["overloaded_total"] == reading_before["overloaded_total"] + 1
            )

            # Heartbeat ticks still write and read live rows past the 3-beat window without
            # disturbing pool gauges.
            for _ in range(3):
                driver.sent.clear()
                await asyncio.sleep(settings.instance_heartbeat_seconds + 0.02)
                await instances.tick(client, term=None)
                assert len(instances.live_rows()) == 1
                assert f"INSERT {instances.TABLE}" in driver.sent
                assert ch_mod.pool_reading() == reading_after_request

            # Shutdown stop beat also succeeds while the request pool is full.
            driver.sent.clear()
            await instances.stop(client)
            assert f"INSERT {instances.TABLE}" in driver.sent
            assert ch_mod.pool_reading() == reading_after_request
        finally:
            for _ in range(settings.ch_pool_maxsize):
                client._release_slot("-")

    asyncio.run(_run())


def test_configuration_read_overlap_does_not_starve_heartbeat_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deployment configuration read held open while the request pool is idle uses the
    request pool, never the single heartbeat permit, so overlapping liveness writes land."""
    import server.core.ch as ch_mod

    class _Result:
        def __init__(self, cols: tuple[str, ...], rows: list[tuple[Any, ...]]) -> None:
            self.column_names = cols
            self.result_rows = rows

    config_entered = asyncio.Event()
    release_config = asyncio.Event()

    class _Driver:
        def __init__(self) -> None:
            self.inserts: list[str] = []

        async def query(self, sql: str, **_: Any) -> Any:
            if "loom.deployment_config" in sql:
                config_entered.set()
                await release_config.wait()
                return _Result(("value", "published_by", "published_at"), [])
            return _Result(
                ("instance_id", "schema_version", "serving", "host"),
                [("another-process", 121, 1, "replica-b")],
            )

        async def insert(self, table: str, data: Any, **_: Any) -> None:
            self.inserts.append(table)

    monkeypatch.setattr(settings, "deployment", True)
    monkeypatch.setattr(settings, "ch_pool_maxsize", 4)
    monkeypatch.setattr(settings, "ch_pool_wait_ms", 30)

    async def _run() -> None:
        client = ch_mod.CHClient()
        driver = _Driver()
        client._client = driver  # type: ignore[assignment]

        # Hold a deployment configuration read open across a tick and a stop write.
        config_task = asyncio.create_task(instances.publish_config(client))
        await asyncio.wait_for(config_entered.wait(), timeout=2.0)
        try:
            # Disable deployment check inside tick so tick itself does not also block on
            # the held deployment_config read while we assert the heartbeat write lands.
            monkeypatch.setattr(settings, "deployment", False)
            await instances.tick(client, term=None)
            assert instances.TABLE in driver.inserts
            assert len(instances.live_rows()) == 1

            driver.inserts.clear()
            await instances.stop(client)
            assert instances.TABLE in driver.inserts
        finally:
            release_config.set()
            await config_task

    asyncio.run(_run())


def test_stale_publish_config_read_does_not_clobber_newer_live_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An older concurrent `read_live` (e.g. from `publish_config`) finishing after a newer
    heartbeat `read_live` must not replace `_live` with its stale snapshot."""
    stale_started = asyncio.Event()
    release_stale = asyncio.Event()
    calls = 0

    class _RacingCh(_Ch):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            nonlocal calls
            calls += 1
            if calls == 1:
                stale_started.set()
                await release_stale.wait()
                return []  # stale empty snapshot
            return [{"instance_id": "fresh", "host": "replica-b", "serving": 1}]

    monkeypatch.setattr(settings, "deployment", False)

    async def _run() -> None:
        ch = _RacingCh()
        publish_task = asyncio.create_task(instances.publish_config(ch))
        await asyncio.wait_for(stale_started.wait(), timeout=2.0)
        try:
            await instances.tick(ch, term=None)
            assert [r["instance_id"] for r in instances.live_rows()] == ["fresh"]
        finally:
            release_stale.set()
            await publish_task
        # Stale empty result from publish_config must not overwrite the newer tick's snapshot.
        assert [r["instance_id"] for r in instances.live_rows()] == ["fresh"]

    asyncio.run(_run())
