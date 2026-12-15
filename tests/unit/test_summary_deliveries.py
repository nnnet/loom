"""Under Postgres a verified session digest is sent through a delivery row that the
transaction checking it commits, not under a refusal fence
(`summary_sources.insert_verified_summaries`), and an erasure's Postgres step waits out the
leases of its scope's rows (`steps_pg._erase_page`). With ClickHouse alone the digest keeps
its fence."""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.core import lease_writes, pg, pg_lease, rmt_carry
from server.core.errors import BackendUnavailableError
from server.erasure.store import consent, steps_pg
from server.memory.store import blacklist_policy, pg_memory, refusals, summary_sources
from server.settings import settings

ROW = {
    "org": "o",
    "namespace": "n",
    "agent": "a",
    "user_id": "u",
    "session_id": "s",
    "summary_text": "a fact",
    "key_facts": ["a fact"],
    "derived_from": ["k"],
}


class _Conn:
    """One pooled Postgres connection that logs its transactions and statements."""

    def __init__(self, log: list[tuple[str, Any]]) -> None:
        self.log = log

    def transaction(self) -> Any:
        log = self.log

        class _Tx:
            async def start(self) -> None:
                log.append(("BEGIN", None))

            async def commit(self) -> None:
                log.append(("COMMIT", None))

            async def rollback(self) -> None:
                log.append(("ROLLBACK", None))

        return _Tx()

    def is_closed(self) -> bool:
        return False

    async def execute(self, sql: str, *args: Any) -> str:
        kind = {summary_sources._OPEN_DELIVERY: "open", summary_sources._CLOSE_DELIVERY: "close"}
        if sql.startswith("SET LOCAL idle_in_transaction_session_timeout"):
            self.log.append(("idle", int(sql.rsplit(" ", 1)[1])))
        else:
            self.log.append((kind.get(sql, "sql"), args))
        return "OK"


class _CH:
    """A ClickHouse client that logs each insert, whether it ran under a lease, and raises
    `fails` when set."""

    def __init__(self, log: list[tuple[str, Any]], fails: Exception | None = None) -> None:
        self.log, self.fails = log, fails

    async def insert(self, table: str, rows: Any, **_: Any) -> None:
        self.log.append(("insert", (table, rmt_carry.sent_under_lease())))
        if self.fails is not None:
            raise self.fails


@pytest.fixture
def log() -> list[tuple[str, Any]]:
    return []


@pytest.fixture
def fences(monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]]) -> list[Any]:
    """Every refusal fence taken, logged as it is entered."""
    taken: list[Any] = []

    @contextlib.asynccontextmanager
    async def fenced(names: Any, **kwargs: Any) -> AsyncIterator[Any]:
        taken.append(kwargs.get("slots"))
        log.append(("fence", None))
        yield lambda _uncertain: None

    monkeypatch.setattr(lease_writes, "fenced_many", fenced)
    return taken


@pytest.fixture
def admitted(monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]]) -> None:
    """Sources that verify every digest, a blacklist that refuses none, and the refusal
    locks and checks logged."""

    class _Policy:
        async def enforce(self, _values: Any) -> Any:
            return None

    async def heads(*_a: Any, **_k: Any) -> dict[Any, Any]:
        return {}

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    async def lock(_conn: Any, _rows: Any) -> None:
        log.append(("lock", None))

    async def check(*args: Any) -> None:
        log.append(("check", args[-1]))

    monkeypatch.setattr(blacklist_policy, "current_policy", _Policy)
    monkeypatch.setattr(summary_sources, "_source_heads", heads)
    monkeypatch.setattr(summary_sources, "_verified", lambda batch, *_a, **_k: batch)
    monkeypatch.setattr(pg_memory, "check_policy", nothing)
    monkeypatch.setattr(pg_memory, "policy_part", lambda *_a: None)
    monkeypatch.setattr(refusals, "lock_postgres", lock)
    monkeypatch.setattr(refusals, "check_postgres", check)
    monkeypatch.setattr(refusals, "check_clickhouse", check)


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]]) -> None:
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    one = _Conn(log)

    @contextlib.asynccontextmanager
    async def connection() -> AsyncIterator[_Conn]:
        yield one

    monkeypatch.setattr(pg, "connection", connection)


def _kinds(log: list[tuple[str, Any]]) -> list[str]:
    return [kind for kind, _ in log if kind != "sql"]


def _args(log: list[tuple[str, Any]], kind: str) -> Any:
    return next(args for k, args in log if k == kind)


@pytest.mark.usefixtures("postgres", "admitted")
async def test_a_digest_commits_its_delivery_with_its_checks_and_then_sends_unfenced(
    log: list[tuple[str, Any]], fences: list[Any]
) -> None:
    """The transaction that locks the scope and checks the refusals and the open erasures
    commits a delivery row for each user of the digests; the insert follows under their
    lease, in a block allowed to sit idle as long as the insert may run, and the rows are
    deleted once the insert has landed. No refusal fence is taken."""
    rows = [{**ROW, "user_id": "v"}, ROW, {**ROW, "session_id": "t"}]
    assert await summary_sources.insert_verified_summaries(_CH(log), rows) == 3
    assert fences == []
    assert _kinds(log) == [
        "BEGIN",
        "lock",
        "check",
        "open",
        "COMMIT",
        "BEGIN",
        "idle",
        "insert",
        "close",
        "COMMIT",
    ]
    assert _args(log, "idle") == pg.idle_across_ch_ms(writes=1)
    assert _args(log, "insert") == ("loom.session_summaries", True)
    org, namespace, token, lease_s, bound_s, users = _args(log, "open")
    assert (org, namespace, lease_s, users) == (
        "o",
        "n",
        settings.pg_request_lease_seconds,
        ["u", "v"],
    )
    assert isinstance(token, uuid.UUID) and bound_s == pg.insert_bound_s()
    assert _args(log, "close") == ("o", "n", token)


@pytest.mark.usefixtures("postgres", "admitted")
async def test_an_open_erasure_refuses_a_digest_before_its_delivery(
    monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]], fences: list[Any]
) -> None:
    """The erasure check runs in the transaction that would commit the delivery, so an
    erasure's Postgres step either finds the delivery or the digest is refused."""

    async def unfinished(*_a: Any) -> None:
        log.append(("check", None))
        raise refusals.ErasureUnfinished("an erasure is running", whole_namespace=True)

    monkeypatch.setattr(refusals, "check_postgres", unfinished)
    with pytest.raises(refusals.ErasureUnfinished):
        await summary_sources.insert_verified_summaries(_CH(log), [ROW])
    assert fences == []
    assert _kinds(log) == ["BEGIN", "lock", "check", "ROLLBACK"]


@pytest.mark.usefixtures("postgres", "admitted")
async def test_a_failed_send_leaves_its_delivery_until_its_lease_and_the_insert_bound_pass(
    log: list[tuple[str, Any]], fences: list[Any]
) -> None:
    """An insert with no answer may still land, so its delivery row stays for an erasure to
    wait out."""
    unanswered = BackendUnavailableError("ClickHouse did not answer", outcome_unknown=True)
    with pytest.raises(BackendUnavailableError):
        await summary_sources.insert_verified_summaries(_CH(log, unanswered), [ROW])
    assert fences == []
    assert _kinds(log) == [
        "BEGIN",
        "lock",
        "check",
        "open",
        "COMMIT",
        "BEGIN",
        "idle",
        "insert",
        "ROLLBACK",
    ]


@pytest.mark.usefixtures("postgres", "admitted")
async def test_a_digest_whose_lease_ended_before_its_send_sends_nothing(
    monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]]
) -> None:
    monkeypatch.setattr(pg_lease, "lease_deadline", lambda *_a: 0.0)
    with pytest.raises(BackendUnavailableError, match="nothing was sent"):
        await summary_sources.insert_verified_summaries(_CH(log), [ROW])
    assert "insert" not in _kinds(log) and "close" not in _kinds(log)


@pytest.mark.usefixtures("postgres", "admitted")
async def test_a_digest_its_sources_no_longer_prove_commits_no_delivery(
    monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]]
) -> None:
    monkeypatch.setattr(summary_sources, "_verified", lambda *_a, **_k: [])
    assert await summary_sources.insert_verified_summaries(_CH(log), [ROW]) == 0
    assert _kinds(log) == ["BEGIN", "lock", "check", "COMMIT"]


@pytest.mark.usefixtures("admitted")
async def test_with_clickhouse_alone_a_digest_keeps_its_refusal_fence(
    monkeypatch: pytest.MonkeyPatch, log: list[tuple[str, Any]], fences: list[Any]
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")

    def no_postgres() -> Any:
        raise AssertionError("a ClickHouse-only digest opened a Postgres connection")

    monkeypatch.setattr(pg, "connection", no_postgres)
    assert await summary_sources.insert_verified_summaries(_CH(log), [ROW]) == 1
    assert len(fences) == 1 and fences[0]
    assert _kinds(log) == ["fence", "check", "insert"]
    assert _args(log, "insert") == ("loom.session_summaries", False)


# The erasure's Postgres step


class _PageConn:
    """The erasure page's connection: logs each statement, and answers the digest sends'
    read with `left_s`."""

    def __init__(self, log: list[tuple[str, Any]], left_s: float | None) -> None:
        self.log, self.left_s = log, left_s

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        yield

    async def execute(self, sql: str, *args: Any) -> None:
        self.log.append(("sql", sql))

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self.log.append(("sql", sql))
        return []

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if "loom.summary_deliveries" in sql:
            self.log.append(("sends", (sql, args)))
            return self.left_s
        self.log.append(("sql", sql))
        return 0

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
        self.log.append(("sql", sql))
        return {"n": 1, "live": 1, "left_s": [2.0]}


@pytest.mark.parametrize("user_id", [None, "u"])
@pytest.mark.parametrize("left_s", [12.5, None])
async def test_an_erasure_page_waits_out_the_digest_sends_of_its_scope(
    monkeypatch: pytest.MonkeyPatch,
    log: list[tuple[str, Any]],
    user_id: str | None,
    left_s: float | None,
) -> None:
    """The page reads the latest lease of the digest sends in flight in its scope and adds
    it to the leases the step waits out. A namespace's page reads its namespaces' rows once
    it holds their locks, and a user's page the user's rows once it holds the user's erasure
    lock: the lock a digest's checking transaction shares."""
    memory_id = uuid.uuid4()

    class _Policy:
        async def lock_erasure(self, *_a: Any) -> None:
            log.append(("erasure-lock", None))

        async def lock_namespaces(self, *_a: Any) -> None:
            log.append(("namespace-lock", None))

    async def candidates(*_a: Any) -> tuple[list[Any], bool]:
        return [(("n", memory_id), 1)], True

    async def nothing(*_a: Any, **_k: Any) -> Any:
        return []

    monkeypatch.setattr(consent, "_policy", _Policy())
    monkeypatch.setattr(steps_pg, "_candidates", candidates)
    monkeypatch.setattr(steps_pg, "_earlier_run", nothing)
    monkeypatch.setattr(steps_pg, "_capture_history", nothing)
    monkeypatch.setattr(steps_pg.usage_counts, "apply", nothing)
    _, leases, _ = await steps_pg._erase_page(_PageConn(log, left_s), "o", ["n"], user_id, 100)
    assert leases == [2.0] + ([12.5] if left_s is not None else [])
    sql, args = _args(log, "sends")
    if user_id is None:
        assert args == ("o", ["n"]) and "namespace = ANY($2::text[])" in sql
    else:
        assert args == ("o", "u") and sql.endswith("user_id = $2")
    kinds = _kinds(log)
    held = "namespace-lock" if user_id is None else "erasure-lock"
    assert kinds.index("sends") > kinds.index(held)
