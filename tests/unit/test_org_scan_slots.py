"""Under the Postgres authority an org's search statements run under scan slots counted
across the cell in loom.org_scan_slots (server/core/scan_slots.py): a request's concurrent
statements share one claim, which lingers after its last statement and is then released by
token; an org adds its missing rows before it reads the pool and claims the pool past its
own rows; a first claim past the pool answers 429, while a later one, or one outside a
request, polls until no statement waits for it; each statement waits for one of its
request's permits, carries the slot's `max_threads`, ends inside the hold and is sent
read-only. Under the ClickHouse authority nothing of it runs.

Postgres is an in-memory stand-in for the table that answers the module's four statements
as the table would (tests/integration/test_org_scan_slots_pg.py runs them on Postgres);
ClickHouse is a driver stand-in behind the real client."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest

import server.core.ch as ch_mod
from server.core import pg, request_work, scan_slots, tenant_slots
from server.core.diagnostics import private_work
from server.core.errors import RateLimitedError
from server.core.pg import PostgresUnavailableError
from server.settings import settings


class _Table:
    """loom.org_scan_slots in memory: (org, slot) -> [holder, holder_org, held_until], with
    `held_until` on this process's monotonic clock, and each statement's kind as sent."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, int], list[Any]] = {}
        self.sent: list[str] = []
        self.released: list[tuple[str, int, int]] = []
        self.down = False
        self.yields = False  # each statement lets other tasks run before it is applied

    def seed(self, org: str, base: int, pool: int) -> None:
        for key in [*((org, s) for s in range(base)), *(("", s) for s in range(pool))]:
            self.rows.setdefault(key, [0, "", float("-inf")])

    def hold(self, org: str, slot: int, holder: int = 999) -> None:
        self.rows[(org, slot)] = [holder, org, time.monotonic() + scan_slots.HOLD_S]

    def holder(self, org: str, slot: int) -> int:
        return int(self.rows[(org, slot)][0])

    async def _answer_or_fail(self) -> None:
        if self.yields:
            await asyncio.sleep(0)
        if self.down:
            raise PostgresUnavailableError("Postgres did not answer")

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        await self._answer_or_fail()
        now = time.monotonic()
        if sql == scan_slots.CLAIM_SQL:
            self.sent.append("claim")
            org, base, pool, token = args
            owners = [(org, base)]
            if sum(o == org and s < base for o, s in self.rows) >= base:
                owners.append(("", pool))  # the pool only once all the org's rows exist
            for owner, size in owners:
                free = sorted(
                    s for (o, s), r in self.rows.items() if o == owner and s < size and r[2] < now
                )
                if free:
                    self.rows[(owner, free[0])] = [token, org, now + scan_slots.HOLD_S]
                    return [{"org": owner, "slot": free[0]}]
            return []
        if sql == scan_slots.RENEW_SQL:
            self.sent.append("renew")
            org, slot, token = args
            row = self.rows.get((org, slot))
            if row is None or row[0] != token:
                return []
            row[2] = now + scan_slots.HOLD_S
            return [{"slot": slot}]
        raise AssertionError(f"unexpected statement: {sql}")

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        rows = await self.fetch(sql, *args)
        return rows[0] if rows else None

    async def execute(self, sql: str, *args: Any) -> str:
        await self._answer_or_fail()
        if sql == scan_slots.SEED_SQL:
            self.sent.append("seed")
            self.seed(*args)
            return "INSERT 0 0"
        assert sql == scan_slots.RELEASE_SQL
        self.sent.append("release")
        org, slot, token = args
        self.released.append((org, slot, token))
        row = self.rows[(org, slot)]
        if row[0] == token:
            row[2] = float("-inf")
        return "UPDATE 1"


class _Result:
    column_names = ("n",)
    result_rows = [(1,)]
    summary: dict[str, Any] = {}


class _Driver:
    """ClickHouse stand-in: each query records its settings and how many ran at once, sets
    `reached` once `want` run at once, and waits for `gate` when one is set."""

    def __init__(self) -> None:
        self.settings: list[dict[str, Any]] = []
        self.running = 0
        self.most = 0
        self.gate: asyncio.Event | None = None
        self.want = 0
        self.reached = asyncio.Event()

    async def query(self, sql: str, parameters: Any = None, settings: Any = None) -> Any:
        self.settings.append(dict(settings or {}))
        self.running += 1
        self.most = max(self.most, self.running)
        if self.want and self.running >= self.want:
            self.reached.set()
        try:
            if self.gate is not None:
                await self.gate.wait()
            return _Result()
        finally:
            self.running -= 1

    async def close(self) -> None:
        pass


@pytest.fixture
async def table(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Table]:
    from server.core import ch_schema_guard

    async def _nothing_pending(**_kw: Any) -> dict[str, str]:
        return {}

    monkeypatch.setattr(ch_schema_guard, "pending_tables", _nothing_pending)
    ch_mod.describe_cache_clear()
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 2)
    monkeypatch.setattr(settings, "memory_search_cell_pool_slots", 0)
    monkeypatch.setattr(settings, "memory_search_slot_linger_ms", 25)
    monkeypatch.setattr(settings, "memory_search_slot_statements", 0)
    monkeypatch.setattr(settings, "memory_search_scan_max_threads", 0)
    fake = _Table()
    monkeypatch.setattr(pg, "fetch", fake.fetch)
    monkeypatch.setattr(pg, "fetchrow", fake.fetchrow)
    monkeypatch.setattr(pg, "execute", fake.execute)
    yield fake
    # Every claim the test left lingering, at the linger it set, is released into its own
    # table rather than the next test's.
    await asyncio.sleep(int(settings.memory_search_slot_linger_ms) / 1000 + 0.035)
    await _released()


def _client() -> tuple[ch_mod.CHClient, _Driver]:
    driver = _Driver()
    client = ch_mod.CHClient()
    client._client = driver  # type: ignore[assignment]
    return client, driver


async def _released() -> None:
    """Let the release task a linger spawned run."""
    for _ in range(5):
        await asyncio.sleep(0)


async def test_concurrent_statements_share_one_claim_that_lingers_then_is_released(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "memory_search_slot_linger_ms", 200)
    table.seed("acme", 2, 0)
    client, driver = _client()
    driver.gate, driver.want = asyncio.Event(), 2
    with scan_slots.counting("acme"):
        both = asyncio.gather(client.query_all("SELECT 1"), client.query_all("SELECT 2"))
        await driver.reached.wait()
        driver.gate.set()
        await both
        assert table.sent == ["claim"]
        token = table.holder("acme", 0)
        # Inside the linger the next statement takes the claim back: no statement is sent.
        await client.query_all("SELECT 3")
        assert table.sent == ["claim"]
        await asyncio.sleep(0.3)
        await _released()
    assert table.sent == ["claim", "release"]
    assert table.released == [("acme", 0, token)]
    # The release freed the row: the next request claims it again.
    with scan_slots.counting("acme"):
        await client.query_all("SELECT 4")
    assert table.sent == ["claim", "release", "claim"]


async def test_a_released_claim_is_not_reused(table: _Table) -> None:
    table.seed("acme", 2, 0)
    client, _ = _client()
    with scan_slots.counting("acme"):
        await client.query_all("SELECT 1")
        await asyncio.sleep(0.06)
        await _released()
        await client.query_all("SELECT 2")
    assert table.sent == ["claim", "release", "claim"]
    assert table.released[0][2] != table.holder("acme", 0)


async def test_an_empty_table_is_filled_by_the_first_claim(table: _Table) -> None:
    client, _ = _client()
    with scan_slots.counting("acme"):
        await client.query_all("SELECT 1")
    assert table.sent == ["claim", "seed", "claim"]
    assert sorted(table.rows) == [("acme", 0), ("acme", 1)]


async def test_an_org_whose_rows_are_missing_adds_them_rather_than_take_the_pool(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "memory_search_cell_pool_slots", 2)
    table.seed("acme", 2, 2)  # another org's first claim added the pool's rows
    client, _ = _client()
    with scan_slots.counting("beta"):
        await client.query_all("SELECT 1")
    assert table.sent == ["claim", "seed", "claim"]
    assert table.holder("beta", 0) != 0
    assert table.holder("", 0) == 0
    assert scan_slots.pool_held() == 0
    await asyncio.sleep(0.06)
    await _released()
    # A base raised live: the org's new row is added and claimed before the pool.
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 3)
    table.hold("beta", 0)
    table.hold("beta", 1)
    with scan_slots.counting("beta"):
        await client.query_all("SELECT 2")
    assert table.sent[-3:] == ["claim", "seed", "claim"]
    assert table.holder("beta", 2) not in (0, 999)
    assert table.holder("", 0) == 0


async def test_two_first_claims_that_find_the_rows_missing_each_get_an_own_row(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "memory_search_cell_pool_slots", 2)
    table.seed("acme", 2, 2)
    table.yields = True
    client, _ = _client()

    async def _request(sql: str) -> None:
        with tenant_slots.hold("beta"), scan_slots.counting("beta"):
            await client.query_all(sql)

    await asyncio.gather(_request("SELECT 1"), _request("SELECT 2"))
    # Both claims missed before either seeded; the seed that added nothing claims again.
    assert table.sent[:4] == ["claim", "claim", "seed", "seed"]
    assert table.sent[4:6] == ["claim", "claim"]
    assert table.holder("beta", 0) != 0 and table.holder("beta", 1) != 0
    assert table.holder("", 0) == 0 and table.holder("", 1) == 0


async def test_past_its_own_rows_an_org_claims_the_pool_and_then_answers_429(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 1)
    monkeypatch.setattr(settings, "memory_search_cell_pool_slots", 1)
    table.seed("acme", 1, 1)
    table.seed("quiet", 1, 1)
    table.hold("acme", 0)
    client, _ = _client()
    with scan_slots.counting("acme"):
        await client.query_all("SELECT 1")
    assert table.rows[("", 0)][1] == "acme"  # the pool row names the org holding it
    assert scan_slots.pool_held() == 1
    await asyncio.sleep(0.06)
    await _released()
    assert scan_slots.pool_held() == 0
    table.hold("", 0)
    with (
        tenant_slots.hold("acme"),
        scan_slots.counting("acme"),
        pytest.raises(RateLimitedError),
    ):
        await client.query_all("SELECT 2")
    # An org within its own rows is never refused because another holds the pool.
    with scan_slots.counting("quiet"):
        await client.query_all("SELECT 3")
    assert table.rows[("quiet", 0)][1] == "quiet"


async def test_an_admitted_requests_claim_polls_from_20_to_500_ms(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    table.seed("acme", 2, 0)
    table.hold("acme", 0)
    table.hold("acme", 1)
    waits: list[float] = []

    async def _sleep(seconds: float) -> None:
        waits.append(seconds)
        if len(waits) == 7:
            table.rows[("acme", 1)][2] = float("-inf")  # another request released it
        await asyncio.sleep(0)

    monkeypatch.setattr(scan_slots, "_sleep", _sleep)
    client, _ = _client()
    with tenant_slots.hold("acme"):
        tenant_slots.admit_vector_scans("acme")  # an assistant answer, admitted at its start
        with scan_slots.counting("acme"):
            await client.query_all("SELECT 1")
    assert waits == [0.02, 0.04, 0.08, 0.16, 0.32, 0.5, 0.5]
    assert table.rows[("acme", 1)][0] != 999


async def test_a_waiting_claim_answers_429_at_the_statement_bound(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "ch_timeout_read_s", 0.1)
    table.seed("acme", 2, 0)
    table.hold("acme", 0)
    table.hold("acme", 1)
    client, driver = _client()
    with tenant_slots.hold("acme"):
        tenant_slots.admit_vector_scans("acme")
        with scan_slots.counting("acme"), pytest.raises(RateLimitedError):
            await client.query_all("SELECT 1")
    assert driver.settings == []


async def test_a_poller_stops_once_no_statement_waits_for_it(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    table.seed("acme", 2, 0)
    table.hold("acme", 0)
    table.hold("acme", 1)

    async def _sleep(_seconds: float) -> None:
        await asyncio.sleep(0)

    monkeypatch.setattr(scan_slots, "_sleep", _sleep)
    client, driver = _client()
    with tenant_slots.hold("acme"):
        tenant_slots.admit_vector_scans("acme")
        with scan_slots.counting("acme"):
            statement = asyncio.ensure_future(client.query_all("SELECT 1"))
            for _ in range(10):
                await asyncio.sleep(0)
            assert table.sent.count("claim") > 2  # polling
            statement.cancel()  # the request's deadline cut its only statement
            with pytest.raises(asyncio.CancelledError):
                await statement
            for _ in range(5):
                await asyncio.sleep(0)
            sent = len(table.sent)
            for _ in range(10):
                await asyncio.sleep(0)
            assert len(table.sent) == sent
            account = scan_slots.ACCOUNT.get()
            assert account is not None and account.pending is None
    lock = scan_slots._pollers.get("acme")
    assert lock is None or not lock.locked()
    assert driver.settings == []


async def test_a_search_outside_a_request_waits_for_a_row(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    table.seed("acme", 2, 0)
    table.hold("acme", 0)
    table.hold("acme", 1)
    waits: list[float] = []

    async def _sleep(seconds: float) -> None:
        waits.append(seconds)
        table.rows[("acme", 1)][2] = float("-inf")  # another request released it
        await asyncio.sleep(0)

    monkeypatch.setattr(scan_slots, "_sleep", _sleep)
    client, _ = _client()
    with scan_slots.counting("acme"):  # a worker's search: no request to answer 429 to
        await client.query_all("SELECT 1")
    assert waits == [0.02]
    assert table.holder("acme", 1) != 999


async def test_each_statement_takes_a_permit_and_carries_the_pin(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "memory_search_slot_statements", 2)
    monkeypatch.setattr(settings, "memory_search_scan_max_threads", 2)
    table.seed("acme", 2, 0)
    client, driver = _client()
    driver.gate = asyncio.Event()
    with scan_slots.counting("acme"):
        three = asyncio.gather(*(client.query_all(f"SELECT {n}") for n in range(3)))
        for _ in range(20):
            await asyncio.sleep(0)
        assert driver.running == 2  # the third waits for a permit
        driver.gate.set()
        await three
    assert driver.most == 2
    assert [s["max_threads"] for s in driver.settings] == [2, 2, 2]
    # Read-only: ClickHouse stops a statement its search cut.
    assert [s["readonly"] for s in driver.settings] == [2, 2, 2]
    assert table.sent == ["claim"]


async def test_a_counted_statement_ends_its_log_comment_with_the_mark(table: _Table) -> None:
    # The cell check (scripts/gates/scan_slots_check.py) tells counted statements by it.
    table.seed("acme", 2, 0)
    client, driver = _client()
    with ch_mod.query_tag("memory.search r1"):
        await client.query_all("SELECT 0")
        with scan_slots.counting("acme"):
            await client.query_all("SELECT 1")
            with scan_slots.listing():
                await client.query_all("SELECT 2")
            with private_work():
                await client.query_all("SELECT 3")
    assert [s["log_comment"] for s in driver.settings] == [
        "memory.search r1",
        "memory.search r1 scan_slot",
        "memory.search r1",
        "scan_slot",  # private work logs the mark alone
    ]


async def test_a_knowledge_search_keeps_its_request_on_every_counted_read(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    # On a cell that requires auth, a search first reads its namespaces' mirrored sources;
    # its counted reads, that one and every later one, still carry the request's tag and
    # query id, by which the cell check groups a request's statements.
    from server.auth.jwt import AuthInfo
    from server.knowledge.app import knowledge_search, source_access
    from server.operations.base import Role

    table.seed("acme", 2, 0)
    client, driver = _client()
    auth = AuthInfo(
        subject="alice",
        org="acme",
        namespaces=("ns",),
        roles=(Role.VIEWER,),
        is_service_account=False,
    )

    async def _authorized(*_args: Any) -> None:
        return None

    async def _no_mirrored_sources(*_args: Any, **_kw: Any) -> list[dict[str, Any]]:
        await client.query_all("SELECT 'sources'")
        return []

    async def _scope(input: Any) -> Any:
        return knowledge_search.SearchRequest(input, ("ns",), ())

    async def _search(*_args: Any) -> Any:
        await client.query_all("SELECT 'search'")
        raise LookupError

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(source_access, "current_auth", lambda: auth)
    monkeypatch.setattr(source_access, "check_authorized", _authorized)
    monkeypatch.setattr(source_access.store, "active_sources", _no_mirrored_sources)
    monkeypatch.setattr(knowledge_search, "resolve_search", _scope)
    monkeypatch.setattr(knowledge_search, "_run_search", _search)
    search = _with_org(
        "acme", include_hidden=False, known_as_of=None, glossary=False, live_sources=[]
    )
    with request_work.bind(request_work.RequestWork()), ch_mod.query_tag("knowledge.search r1"):
        with pytest.raises(LookupError):
            await knowledge_search.handle_knowledge_search(search)
    assert [(s["log_comment"], s.get("query_id", "").split(":")[0]) for s in driver.settings] == [
        ("knowledge.search r1 scan_slot", "r1"),
        ("knowledge.search r1 scan_slot", "r1"),
    ]


async def test_with_the_defaults_no_statement_is_pinned_or_held_back(table: _Table) -> None:
    table.seed("acme", 2, 0)
    client, driver = _client()
    driver.gate, driver.want = asyncio.Event(), 3
    with scan_slots.counting("acme"):
        three = asyncio.gather(*(client.query_all(f"SELECT {n}") for n in range(3)))
        await driver.reached.wait()
        driver.gate.set()
        await three
    assert all("max_threads" not in s for s in driver.settings)
    assert all(s["max_execution_time"] == settings.ch_timeout_read_s for s in driver.settings)


async def test_the_clickhouse_authority_counts_nothing(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(settings, "memory_search_scan_max_threads", 2)
    monkeypatch.setattr(settings, "memory_search_slot_statements", 1)
    client, driver = _client()
    with scan_slots.counting("acme"):
        assert scan_slots.ACCOUNT.get() is None
        await asyncio.gather(client.query_all("SELECT 1"), client.query_all("SELECT 2"))
    assert table.sent == []
    assert all("max_threads" not in s and "readonly" not in s for s in driver.settings)
    assert not any(scan_slots.MARK in s.get("log_comment", "") for s in driver.settings)


async def test_a_renewal_that_finds_the_row_taken_ends_the_hold(table: _Table) -> None:
    table.seed("acme", 2, 0)
    client, _ = _client()
    with scan_slots.counting("acme"):
        await client.query_all("SELECT 1")
        account = scan_slots.ACCOUNT.get()
        assert account is not None
        account.confirmed_at -= scan_slots.RENEW_AFTER_S  # the hold is 10 s old
        table.hold("acme", 0, holder=7)  # it lapsed, and another request took the row
        await client.query_all("SELECT 2")
        assert table.sent == ["claim", "renew", "claim"]
        assert account.row == ("acme", 1)
        account.confirmed_at -= scan_slots.RENEW_AFTER_S
        await client.query_all("SELECT 3")  # still its row: renewed, not claimed
    assert table.sent == ["claim", "renew", "claim", "renew"]


async def test_a_statement_ends_a_second_before_its_hold(table: _Table) -> None:
    table.seed("acme", 2, 0)
    client, driver = _client()
    with scan_slots.counting("acme"):
        await client.query_all("SELECT 1")
        account = scan_slots.ACCOUNT.get()
        assert account is not None
        account.confirmed_at -= 9.5  # 30.5 s of the hold are left
        await client.query_all("SELECT 2", settings={"max_execution_time": 60})
    first, second = (float(s["max_execution_time"]) for s in driver.settings)
    assert first == settings.ch_timeout_read_s
    assert second <= scan_slots.HOLD_S - 9.5 - scan_slots.END_MARGIN_S
    assert table.sent == ["claim"]


async def test_a_claim_postgres_does_not_answer_fails_every_waiting_statement(
    table: _Table,
) -> None:
    table.down = True
    client, driver = _client()
    with scan_slots.counting("acme"):
        results = await asyncio.gather(
            client.query_all("SELECT 1"), client.query_all("SELECT 2"), return_exceptions=True
        )
        assert scan_slots.ACCOUNT.get().running == 0  # type: ignore[union-attr]
    assert all(isinstance(r, PostgresUnavailableError) for r in results)
    assert driver.settings == []


async def test_shared_work_counts_on_no_request(table: _Table) -> None:
    client, _ = _client()
    with scan_slots.counting("acme"), ch_mod.shared_work():
        await client.query_all("SELECT 1")
    assert table.sent == []


async def test_the_per_process_share_refuses_nothing_under_postgres(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 1)
    monkeypatch.setattr(settings, "replica_count", 1)
    with tenant_slots.hold("acme"):
        with tenant_slots.vector_scan("acme"):
            pass
        assert not tenant_slots.admitted("acme")
    with tenant_slots.hold("acme"), tenant_slots.vector_scan("acme"):
        with tenant_slots.hold("acme"), tenant_slots.vector_scan("acme"):
            tenant_slots.check_vector_scan("acme")
    assert tenant_slots._VECTOR_SCANS == {}


def _with_org(org: str, **fields: Any) -> Any:
    return type("In", (), {"org": org, **fields})()


@pytest.fixture
def accounts(table: _Table, monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The account each search's first read runs on: every search is stopped there."""
    from server.auth import authz
    from server.auth import fanout as auth_fanout
    from server.core.errors import ValidationError
    from server.knowledge.app import knowledge_search, session_search
    from server.memory.app.loom_search import fanout
    from server.memory.app.search import handler

    seen: list[Any] = []

    async def _stop(*_args: Any, **_kw: Any) -> Any:
        seen.append(scan_slots.ACCOUNT.get())
        raise LookupError

    async def _stop_the_fanout(*_args: Any, **_kw: Any) -> Any:
        seen.append(scan_slots.ACCOUNT.get())
        raise ValidationError("stop")  # a reviewed_only fan-out raises its memory leg's

    async def _scope(*_args: Any) -> tuple[list[str], list[str]]:
        return ["ns"], []

    async def _readable(*_args: Any) -> bool:
        return True

    monkeypatch.setattr(handler, "_memory_search", _stop)
    monkeypatch.setattr(knowledge_search, "_knowledge_search", _stop)
    monkeypatch.setattr(knowledge_search, "_run_search", _stop)
    monkeypatch.setattr(session_search, "session_reach", _stop)
    monkeypatch.setattr(fanout, "memory_with_repo_decisions", _stop_the_fanout)
    monkeypatch.setattr(auth_fanout, "namespaces_to_search", _scope)
    monkeypatch.setattr(authz, "row_reach", _readable)
    return seen


async def _memory_search() -> None:
    from server.memory.app.search import handler

    with pytest.raises(LookupError):
        await handler.handle_memory_search(_with_org("acme"))


async def _knowledge_search() -> None:
    from server.knowledge.app import knowledge_search

    with pytest.raises(LookupError):
        await knowledge_search.handle_knowledge_search(_with_org("acme", include_hidden=False))


async def _conversation_search() -> None:
    from server.knowledge.app import session_search

    with pytest.raises(LookupError):
        await session_search.search(_with_org("acme", mode="hybrid", namespaces=[]))


async def _document_search() -> None:
    """memory.ask and the source passages search documents through run_checked_search."""
    from server.knowledge.app import knowledge_search

    request = type("Request", (), {"input": _with_org("acme")})()
    with pytest.raises(LookupError):
        await knowledge_search.run_checked_search(request, _with_org("acme", marked=False))


async def _loom_search() -> None:
    from server.core.errors import ValidationError
    from server.memory.app.loom_search import fanout

    with pytest.raises(ValidationError):
        await fanout.search_sections(
            org="acme",
            namespace="ns",
            agent="a",
            query="why",
            top_k=5,
            tags=[],
            kinds_first=[],
            namespace_scope="this",
            recipe="",
            bodies="full",
            page="",
            explain=False,
            repo_namespace="",
            tracker_plan=None,
            reviewed_only=True,
        )


@pytest.mark.parametrize(
    "search",
    [_memory_search, _knowledge_search, _conversation_search, _document_search, _loom_search],
    ids=["memory.search", "knowledge.search", "conversations", "documents", "loom_search"],
)
async def test_each_search_counts_its_reads_on_the_org(
    accounts: list[Any], search: Callable[[], Awaitable[None]]
) -> None:
    await search()
    assert [account.org for account in accounts] == ["acme"]


async def test_code_ask_counts_its_enrichment_on_the_asking_org(
    accounts: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.code.app import answers

    monkeypatch.setattr(settings, "code_ask_memory_namespace", "decisions")
    monkeypatch.setattr(settings, "code_ask_memory_org", "bound")
    # The enrichment searches the bound org on the asking org's slots and drops a failed
    # search. Inside the ask its first claim is refused rather than wait for a slot.
    with tenant_slots.hold("asking"):
        await answers._inject_memory_context("why is it so", "asking")
    assert [account.org for account in accounts] == ["asking"]
    assert not accounts[0].admitted


def _pack_input(**fields: Any) -> Any:
    from server.memory.api.models_context import ContextPackInput

    fields.setdefault("query", "why")
    return ContextPackInput(org="acme", namespace="ns", agent="a", **fields)


async def test_a_context_pack_counts_its_search_sections_on_one_account(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app import context_pack

    seen: dict[str, Any] = {}

    def _section(name: str) -> Callable[..., Awaitable[None]]:
        async def _read(*_args: Any) -> None:
            seen[name] = scan_slots.current_account()

        return _read

    searches = ["memories", "procedures", "knowledge", "conversations"]
    listings = ["working_memory", "runs", "scoped_ended"]
    for name in [*searches, *listings]:
        monkeypatch.setattr(context_pack, f"_pack_{name}", _section(name))
    await context_pack.handle_context_pack(_pack_input(only_sections=["memories"]))
    account = seen["memories"]
    assert account is not None and account.org == "acme"
    # The listings' own reads take no slot, as outside a pack.
    assert seen == {**dict.fromkeys(searches, account), **dict.fromkeys(listings, None)}


async def test_the_stacks_searches_count_on_the_packs_claim(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app import context_pack, stack, stack_knowledge
    from server.memory.app.search import handler

    table.seed("acme", 2, 0)
    table.hold("acme", 0)  # one row left for the whole pack
    client, driver = _client()
    # Each statement waits until all three run at once: a stack search refused for a claim
    # of its own would leave the others waiting.
    driver.gate, driver.want = driver.reached, 3
    seen: dict[str, Any] = {}

    async def _memories(_st: Any) -> None:
        seen["memories"] = scan_slots.current_account()
        await client.query_all("SELECT 'memories'")

    async def _profile(*_args: Any) -> None:
        seen["profile"] = scan_slots.current_account()

    async def _no_rows(*_args: Any) -> str:
        return ""

    def _stack_search(name: str) -> Callable[..., Awaitable[Any]]:
        async def _search(*_args: Any) -> Any:
            seen[name] = scan_slots.current_account()
            await client.query_all(f"SELECT '{name}'")
            raise LookupError  # the stack leaves the layer out and serves the rest

        return _search

    monkeypatch.setattr(context_pack, "_pack_memories", _memories)
    monkeypatch.setattr(stack, "_stack_profile", _profile)
    monkeypatch.setattr(stack, "_stack_pinned", _no_rows)
    monkeypatch.setattr(stack, "_stack_recent", _no_rows)
    monkeypatch.setattr(handler, "_memory_search", _stack_search("procedure match"))
    monkeypatch.setattr(stack_knowledge, "collect", _stack_search("knowledge"))
    with tenant_slots.hold("acme"):
        async with asyncio.timeout(10):
            await context_pack.handle_context_pack(
                _pack_input(only_sections=["memories", "memory_stack"], include_knowledge=True)
            )
    account = seen["memories"]
    assert account is not None
    # The stack is a listing, but the searches it runs join the pack's claim.
    assert seen == {
        "memories": account,
        "profile": None,
        "procedure match": account,
        "knowledge": account,
    }
    assert [s.get("readonly") for s in driver.settings] == [2, 2, 2]
    await asyncio.sleep(0.06)
    await _released()
    assert table.sent == ["claim", "release"]


async def test_a_memory_stacks_two_searches_share_one_claim(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.api.models_lifecycle import MemoryStackInput
    from server.memory.app import stack, stack_knowledge
    from server.memory.app.search import handler

    table.seed("acme", 2, 0)
    table.hold("acme", 0)  # one row left for the stack
    client, driver = _client()
    # Each statement waits until both run at once: a layer refused for a claim of its own
    # would leave the other waiting.
    driver.gate, driver.want = driver.reached, 2
    seen: dict[str, Any] = {}

    async def _profile(*_args: Any) -> None:
        seen["profile"] = scan_slots.current_account()

    async def _no_rows(*_args: Any) -> str:
        return ""

    def _stack_search(name: str) -> Callable[..., Awaitable[Any]]:
        async def _search(*_args: Any) -> Any:
            seen[name] = scan_slots.current_account()
            await client.query_all(f"SELECT '{name}'")
            raise LookupError  # the stack leaves the layer out and serves the rest

        return _search

    monkeypatch.setattr(stack, "_stack_profile", _profile)
    monkeypatch.setattr(stack, "_stack_pinned", _no_rows)
    monkeypatch.setattr(stack, "_stack_recent", _no_rows)
    monkeypatch.setattr(handler, "_memory_search", _stack_search("procedure match"))
    monkeypatch.setattr(stack_knowledge, "collect", _stack_search("knowledge"))
    with tenant_slots.hold("acme"):
        async with asyncio.timeout(10):
            await stack.handle_memory_stack(
                MemoryStackInput(
                    org="acme", namespace="ns", agent="a", include_knowledge=True, seed_query="why"
                )
            )
    account = seen["procedure match"]
    assert account is not None and account.org == "acme"
    # The procedure match and the knowledge layer count on one claim; the profile on none.
    assert seen == {"profile": None, "procedure match": account, "knowledge": account}
    assert [s.get("readonly") for s in driver.settings] == [2, 2]
    await asyncio.sleep(0.06)
    await _released()
    assert table.sent == ["claim", "release"]


async def test_a_memory_stack_on_a_full_org_drops_its_knowledge_and_serves_the_rest(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.api.models_lifecycle import MemoryStackInput, _StackEntry
    from server.memory.app import stack, stack_knowledge
    from server.observability import degradations

    table.seed("acme", 2, 0)
    table.hold("acme", 0)
    table.hold("acme", 1)
    client, driver = _client()
    seen: dict[str, Any] = {}

    async def _profile(_input: Any, fill: Any) -> None:
        fill.add(_StackEntry(section="profile", value="prefers short answers", tokens=5))

    async def _no_rows(*_args: Any) -> str:
        return ""

    async def _knowledge(*_args: Any) -> Any:
        seen["knowledge"] = scan_slots.current_account()
        await client.query_all("SELECT 'knowledge'")

    monkeypatch.setattr(stack, "_stack_profile", _profile)
    monkeypatch.setattr(stack, "_stack_pinned", _no_rows)
    monkeypatch.setattr(stack, "_stack_recent", _no_rows)
    monkeypatch.setattr(stack, "_stack_procedures", _no_rows)
    monkeypatch.setattr(stack_knowledge, "collect", _knowledge)
    with tenant_slots.hold("acme"):
        out = await stack.handle_memory_stack(
            MemoryStackInput(
                org="acme", namespace="ns", agent="a", include_knowledge=True, seed_query="why"
            )
        )
    # The stack's claim finds no slot and is refused: the knowledge layer is dropped and
    # the rest is served.
    assert seen["knowledge"] is not None and seen["knowledge"].org == "acme"
    assert table.sent == ["claim", "seed", "claim"]
    assert driver.settings == []
    assert [entry.value for entry in out.entries] == ["prefers short answers"]
    assert any(n.startswith("memory.stack: knowledge_dropped") for n in degradations.current())


async def test_a_context_pack_on_a_full_org_still_serves_its_listings(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app import context_pack

    table.seed("acme", 2, 0)
    table.hold("acme", 0)
    table.hold("acme", 1)
    client, driver = _client()

    async def _memories(_st: Any) -> None:
        await client.query_all("SELECT 'memories'")

    async def _working_memory(st: Any) -> None:
        await client.query_all("SELECT 'working memory'")
        st.put("working_memory", "where was I")

    monkeypatch.setattr(context_pack, "_pack_memories", _memories)
    monkeypatch.setattr(context_pack, "_pack_working_memory", _working_memory)
    with tenant_slots.hold("acme"):
        out = await context_pack.handle_context_pack(
            _pack_input(only_sections=["memories", "working_memory"])
        )
    # The memory search's first claim finds no slot and is refused; the working memory's
    # read takes none and is served.
    assert table.sent == ["claim", "seed", "claim"]
    assert len(driver.settings) == 1
    assert out.sections == {"working_memory": "where was I"}


async def test_a_startup_pack_on_a_full_org_still_serves_its_recall(
    table: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app import context_pack

    table.seed("acme", 2, 0)
    table.hold("acme", 0)
    table.hold("acme", 1)
    client, driver = _client()

    async def _recall(st: Any) -> None:
        await client.query_all("SELECT 'pinned and recent'")
        st.put("memories", "the pinned and recent memories")

    monkeypatch.setattr(context_pack, "_pack_startup_recall", _recall)
    with tenant_slots.hold("acme"):
        out = await context_pack.handle_context_pack(
            _pack_input(query="", mode="startup", only_sections=["memories"])
        )
    # The recall is a listing inside the memories section: its read takes no slot.
    assert table.sent == []
    assert [s.get("readonly") for s in driver.settings] == [None]
    assert out.sections == {"memories": "the pinned and recent memories"}
