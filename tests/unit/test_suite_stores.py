"""A namespace's regression suites in each mode. Under the Postgres authority every read
and write is Postgres's alone: each write one transaction under the namespace's lock,
with no KeeperMap claim and no ClickHouse insert, and the erasure deletes the ClickHouse
rows a ClickHouse-only deployment left and the Postgres rows under the same lock. Under
the ClickHouse authority every statement is ClickHouse's, as before Postgres held the
suites (docs/architecture/rolling-upgrades.md, "The regression suites in Postgres")."""

from __future__ import annotations

import asyncio
import re
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest

from server.core import ch, leases, pg, rmt_carry
from server.core.errors import OverloadedError
from server.erasure.store import steps_ledgers, steps_pg
from server.knowledge.api.models_suites import (
    KnowledgeSuitesAddDraftInput,
    KnowledgeSuitesDismissDraftsInput,
    KnowledgeSuitesPublishInput,
    KnowledgeSuitesSubmitResultsInput,
)
from server.knowledge.app import suite_drafts as drafts_app
from server.knowledge.app import suite_results as results_app
from server.knowledge.app import suite_stores
from server.knowledge.app import suites as suites_app
from server.knowledge.store import pg_suites, suite_drafts, suite_results
from server.knowledge.store import suites as suites_repo
from tests.unit.principals import acting_as, principal

ADMIN = principal("admin", namespaces=("ns",), subject="lead@example.com", service_account=False)
AT = datetime(2026, 12, 1, 12, 0, 0)
KEY = "billing/refunds"
SHA = "a" * 64
# The real claim: `_Stores` replaces it with one that raises, and the ClickHouse-only
# publish puts it back.
_HOLDING = leases.holding


def _head(revision: int, **fields: Any) -> dict[str, Any]:
    return {
        "suite": "billing",
        "revision": revision,
        "required": 0,
        "source_uris": [],
        "source_uri_prefixes": [],
        "memory_keys": [KEY],
        "memory_key_prefixes": [],
        "case_kinds": ["expect"],
        "case_ids": ["refund-window"],
        "written_by": "human:lead@example.com",
        "written_at": AT,
        "cases": '[{"case_id":"refund-window","kind":"expect","origin":[],"prompt":"p"}]',
        **fields,
    }


def _no_clickhouse(*a: Any, **k: Any) -> Any:
    raise AssertionError("a suite statement reached ClickHouse")


# --- the write's transaction ----------------------------------------------------------


class _T:
    """A dedicated session: records each statement in `log` and each inserted row in
    `inserted`; `busy` refuses the lock past lock_timeout; `commit_lost` ends the
    backend at the commit."""

    def __init__(self, log: list[str]) -> None:
        self.log = log
        self.busy = False
        self.lost = False
        self.commit_lost = False
        self.timeouts: list[float | None] = []
        self.settings: tuple[Any, ...] = ()
        self.inserted: list[dict[str, Any]] = []
        self.after_insert: Any = None

    def is_closed(self) -> bool:
        return self.lost

    async def execute(self, sql: str, *args: Any, **kw: Any) -> str:
        self.timeouts.append(kw.get("timeout"))
        if self.commit_lost and sql == "COMMIT":
            self.lost = True
        if self.lost:
            raise asyncpg.ConnectionDoesNotExistError("connection was closed")
        if "set_config" in sql:
            self.settings = args
            self.log.append("pg: SET LOCAL")
        elif "pg_advisory_xact_lock" in sql:
            if self.busy:
                raise asyncpg.LockNotAvailableError("lock timeout")
            self.log.append("pg: lock shared" if "_shared" in sql else "pg: lock")
        elif sql.startswith("INSERT INTO loom.suite_"):
            columns = re.search(r"\(([^)]*)\) VALUES", sql)
            assert columns is not None
            self.inserted.append(dict(zip(columns.group(1).split(", "), args, strict=True)))
            self.log.append("pg: INSERT " + sql.split()[2])
            if self.after_insert:
                await self.after_insert()
        else:
            self.log.append("pg: " + sql)
        return "OK"

    async def fetch(self, sql: str, *args: Any, **kw: Any) -> list[Any]:
        self.timeouts.append(kw.get("timeout"))
        return [{"k": 1}]


class _Stores:
    """The store a write sees: the session and the reads of `suite_stores`, in one
    `log`. Under the Postgres authority every ClickHouse suite insert and the KeeperMap
    claim raise; a test of the ClickHouse authority puts its own in."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.log: list[str] = []
        self.conn = _T(self.log)
        self.classes: list[str] = []
        self.heads: list[dict[str, Any]] = []

        @asynccontextmanager
        async def dedicated(*, session_class: str = "short", **_: Any) -> AsyncIterator[Any]:
            self.classes.append(session_class)
            yield self.conn

        async def read(*a: Any, **k: Any) -> Any:
            self.log.append("read")
            return list(self.heads)

        async def head(*a: Any, **k: Any) -> Any:
            self.log.append("read")
            return self.heads[-1] if self.heads else None

        async def nothing(*a: Any, **k: Any) -> Any:
            return []

        async def counts(*a: Any, **k: Any) -> dict[str, int]:
            return {}

        async def ids(org: str, ns: str, suite: str, case_ids: Any, **k: Any) -> list[str]:
            self.log.append("read")
            return list(case_ids)

        async def fleet(*a: Any, **k: Any) -> bool:
            return True

        monkeypatch.setattr(pg, "enabled", lambda: True)
        monkeypatch.setattr(pg, "dedicated", dedicated)
        monkeypatch.setattr(pg, "is_outage", lambda e: False)
        for name in ("heads", "heads_with_ids", "selections"):
            monkeypatch.setattr(suite_stores, name, read)
        monkeypatch.setattr(suite_stores, "head", head)
        monkeypatch.setattr(suite_stores, "pending", nothing)
        monkeypatch.setattr(suite_stores, "pending_counts", counts)
        monkeypatch.setattr(suite_stores, "pending_ids", ids)
        for store in (suites_repo, suite_results, suite_drafts):
            monkeypatch.setattr(store, "insert_rows", _no_clickhouse)
        monkeypatch.setattr(suites_app.leases, "holding", _no_clickhouse)
        monkeypatch.setattr(suites_app.machines, "fleet_at", fleet)
        monkeypatch.setattr(suites_app, "get_client", lambda: object())
        monkeypatch.setattr(results_app, "get_client", lambda: object())
        monkeypatch.setattr(drafts_app, "get_client", lambda: object())
        monkeypatch.setattr(suites_app, "existing_run_ids", nothing)


@pytest.fixture
def stores(monkeypatch: pytest.MonkeyPatch) -> _Stores:
    return _Stores(monkeypatch)


def _publish(expected: int = 0) -> Any:
    body = KnowledgeSuitesPublishInput(
        org="o",
        namespace="ns",
        suite="billing",
        expected_revision=expected,
        memory_keys=[KEY],
        memory_key_prefixes=[],
        cases=[{"case_id": "refund-window", "kind": "expect", "prompt": "p", "expectation": "e"}],
    )
    with acting_as(ADMIN):
        return asyncio.run(suites_app.handle_knowledge_suites_publish(body))


def _submit_body() -> KnowledgeSuitesSubmitResultsInput:
    return KnowledgeSuitesSubmitResultsInput(
        org="o",
        namespace="ns",
        suite="billing",
        revision=1,
        memory_key=KEY,
        content_sha256=SHA,
        outcomes=[{"case_id": "refund-window", "candidate": "pass"}],
        config={"model": "m"},
    )


def _submit() -> Any:
    with acting_as(ADMIN):
        return asyncio.run(results_app.handle_knowledge_suites_submit_results(_submit_body()))


def _add_draft() -> Any:
    body = KnowledgeSuitesAddDraftInput(
        org="o",
        namespace="ns",
        memory_key=KEY,
        case={"kind": "expect", "prompt": "p", "expectation": "e"},
    )
    with acting_as(ADMIN):
        return asyncio.run(drafts_app.handle_knowledge_suites_add_draft(body))


def _dismiss() -> Any:
    body = KnowledgeSuitesDismissDraftsInput(
        org="o", namespace="ns", suite="billing", case_ids=["draft-0123456789ab"]
    )
    with acting_as(ADMIN):
        return asyncio.run(drafts_app.handle_knowledge_suites_dismiss_drafts(body))


def _shape(log: list[str]) -> list[str]:
    return [line.rsplit(" loom.", 1)[0] for line in log]


def test_a_publish_takes_no_claim_and_writes_postgres_alone(stores: _Stores) -> None:
    out = _publish()
    assert (out.written, out.revision) == (True, 1)
    assert stores.classes == ["short"]
    assert _shape(stores.log) == [
        "pg: BEGIN",
        "pg: SET LOCAL",
        "pg: lock",
        "read",
        "read",
        "pg: INSERT",
        "pg: COMMIT",
    ]
    assert "pg: INSERT loom.suite_revisions" in stores.log
    (row,) = stores.conn.inserted
    assert row["id"] and row["copied"] is False


def test_a_publish_numbers_its_revision_above_the_postgres_head(stores: _Stores) -> None:
    stores.heads = [_head(2)]
    out = _publish(expected=2)
    assert (out.written, out.revision) == (True, 3)
    assert _publish(expected=1).conflict is True


@pytest.mark.parametrize("write", [_submit, _add_draft, _dismiss])
def test_results_and_drafts_take_the_lock_shared_before_their_insert(
    stores: _Stores, write: Any
) -> None:
    stores.heads = [_head(1)]
    write()
    assert stores.classes == ["short"]
    # shared: writes of these kinds to one namespace do not wait for each other
    shape = _shape(stores.log)
    assert shape[:3] == ["pg: BEGIN", "pg: SET LOCAL", "pg: lock shared"]
    assert shape[-2:] == ["pg: INSERT", "pg: COMMIT"]


def test_the_transaction_sets_its_bounds(stores: _Stores) -> None:
    _publish()
    idle, lock, statement = stores.conn.settings
    assert idle == f"{pg_suites._idle_ms()}ms"
    assert lock == f"{pg_suites.SUITES_LOCK_WAIT_MS}ms"
    assert statement == f"{pg_suites.SUITES_LOCK_WAIT_MS + 1000}ms"
    # every statement on the session has a client bound past the server's
    assert stores.conn.timeouts and all(
        t is not None and t > (pg_suites.SUITES_LOCK_WAIT_MS + 1000) / 1000
        for t in stores.conn.timeouts
    )


def test_the_idle_bound_outlasts_a_publish_audit_insert() -> None:
    """A publish that changes the requirement waits on its audit row's ClickHouse insert
    inside the transaction: the server must not end the transaction under it."""
    assert pg_suites._idle_ms() >= (rmt_carry.send_bound_s() + 10) * 1000
    assert pg_suites._idle_ms() >= int(pg.idle_timeout_ms())


@pytest.mark.parametrize("write", [_publish, _submit, _add_draft, _dismiss])
def test_a_lock_wait_past_its_bound_answers_503_and_writes_nothing(
    stores: _Stores, write: Any
) -> None:
    stores.heads = [_head(1)]
    stores.conn.busy = True
    with pytest.raises(OverloadedError):
        write()
    assert not any(line.startswith("pg: INSERT") for line in stores.log)


def test_a_lost_commit_answer_is_503_with_its_outcome_unknown(stores: _Stores) -> None:
    stores.heads = [_head(1)]
    stores.conn.commit_lost = True
    with pytest.raises(pg.PostgresUnavailableError) as raised:
        _submit()
    assert raised.value.extra["outcome_unknown"]


def test_a_request_cancelled_after_its_insert_still_commits(stores: _Stores) -> None:
    stores.heads = [_head(1)]

    async def run() -> None:
        started = asyncio.Event()

        async def hold() -> None:
            started.set()
            await asyncio.sleep(0.05)

        stores.conn.after_insert = hold
        with acting_as(ADMIN):
            task = asyncio.create_task(
                results_app.handle_knowledge_suites_submit_results(_submit_body())
            )
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(run())
    assert stores.log[-1] == "pg: COMMIT"


@pytest.mark.parametrize(
    ("write", "module", "stamp"),
    [
        (_publish, suites_app, "written_at"),
        (_submit, results_app, "recorded_at"),
        (_add_draft, drafts_app, "drafted_at"),
        (_dismiss, drafts_app, "drafted_at"),
    ],
)
def test_every_write_stamps_whole_milliseconds_in_utc(
    stores: _Stores, monkeypatch: pytest.MonkeyPatch, write: Any, module: Any, stamp: str
) -> None:
    """A suite row copied from ClickHouse keeps milliseconds: a write here stamps them
    too, so the sets of one millisecond order as they did there."""
    monkeypatch.setattr(module, "naive_utc_now_ms", lambda: AT.replace(microsecond=123000))
    if write is not _publish:
        stores.heads = [_head(1)]
    write()
    assert stores.conn.inserted[0][stamp] == AT.replace(microsecond=123000, tzinfo=UTC)


# --- the ClickHouse authority ---------------------------------------------------------


def test_the_clickhouse_authority_writes_as_before(
    stores: _Stores, monkeypatch: pytest.MonkeyPatch
) -> None:
    inserted: list[dict[str, Any]] = []

    @asynccontextmanager
    async def claim(*a: Any, **k: Any) -> AsyncIterator[bool]:
        stores.log.append("claim")
        yield True

    async def ch_insert(rows: list[dict[str, Any]]) -> None:
        stores.log.append("ch: insert")
        inserted.extend(rows)

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(suites_app.leases, "holding", claim)
    monkeypatch.setattr(suites_repo, "insert_rows", ch_insert)
    _publish()
    assert stores.log == ["claim", "read", "read", "ch: insert"]
    assert stores.classes == [] and "id" not in inserted[0]


class _Lease:
    """A claim the fake take hands out: its release notes its ClickHouse bound."""

    def __init__(self, name: str, bounds: list[float]) -> None:
        self.name = name
        self.bounds = bounds
        self.renewed_at = time.monotonic()

    def let_expire(self) -> None:
        pass

    async def release(self) -> None:
        self.bounds.append(ch.class_timeout_s("ddl"))  # an ALTER ... DELETE


def test_a_clickhouse_only_publish_takes_and_releases_its_claim_at_the_class_defaults(
    stores: _Stores, monkeypatch: pytest.MonkeyPatch
) -> None:
    bounds: list[float] = []

    async def take(name: str, **_: Any) -> _Lease:
        bounds.append(ch.class_timeout_s("write"))
        return _Lease(name, bounds)

    async def ch_insert(rows: list[dict[str, Any]]) -> None:
        stores.log.append("ch: insert")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(leases, "holding", _HOLDING)
    monkeypatch.setattr(leases, "take", take)
    monkeypatch.setattr(suites_repo, "insert_rows", ch_insert)
    _publish()
    assert bounds == [ch.class_timeout_s("write"), ch.class_timeout_s("ddl")]
    assert stores.classes == []


# --- the session class ----------------------------------------------------------------


def test_a_fourth_suite_write_with_three_places_answers_503(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "pg_dedicated_max_sessions", 3)
    # a request's wait for a place, `pg_acquire_wait_ms` at its default
    monkeypatch.setattr(pg, "acquire_wait_s", lambda: 0.25)
    opened: list[_T] = []
    release = asyncio.Event()

    async def connect(**_: Any) -> Any:
        conn = _T([])
        opened.append(conn)
        return conn

    async def close(conn: Any) -> None:
        return None

    monkeypatch.setattr(pg, "connect_dedicated", connect)
    monkeypatch.setattr(pg, "_close", close)

    async def held() -> None:
        async with pg_suites.writing("o", "ns", exclusive=False):
            await release.wait()

    async def run() -> float:
        writers = [asyncio.create_task(held()) for _ in range(3)]
        await asyncio.sleep(0.05)
        began = time.monotonic()
        with pytest.raises(pg.PgSessionBusyError):
            async with pg_suites.writing("o", "ns", exclusive=False):
                pass
        took = time.monotonic() - began
        release.set()
        await asyncio.gather(*writers, return_exceptions=True)
        return took

    took = asyncio.run(run())
    assert took < 0.25 + 0.1 and len(opened) == 3


# --- the reads ------------------------------------------------------------------------


class _Postgres:
    """The Postgres suite reads of one namespace, over rows the test sets; every
    ClickHouse suite read raises."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.heads: list[dict[str, Any]] = []
        self.counts: list[dict[str, Any]] = []
        self.drafts: list[dict[str, Any]] = []
        self.suites: list[dict[str, Any]] = []
        self.asked: list[tuple[str, tuple[Any, ...]]] = []
        monkeypatch.setattr(pg, "enabled", lambda: True)

        async def heads(org: str, ns: str, columns: Any, **k: Any) -> Any:
            self.asked.append(("heads", (k.get("suite", ""), k.get("revision", 0))))
            return list(self.heads)

        async def newest_counts(org: str, ns: str, keys: Any, kind: str, lim: int) -> Any:
            self.asked.append(("counts", (kind, *keys)))
            return [r for r in self.counts if r["memory_key"] in keys]

        async def pending(org: str, ns: str, suite: str, lim: int, ids: Any = None, **k: Any):
            self.asked.append(("pending", (suite, lim)))
            rows = [r for r in self.drafts if ids is None or r["case_id"] in ids]
            return rows[:lim]

        async def pending_ids(org: str, ns: str, suite: str, ids: Any, **k: Any) -> Any:
            self.asked.append(("pending_ids", (suite, *ids)))
            return [r["case_id"] for r in self.drafts if r["case_id"] in ids]

        async def pending_counts(org: str, ns: str, suite: str, **k: Any) -> Any:
            return {"billing": len(self.drafts)}

        async def pending_suites(org: str, ns: str, lim: int, **k: Any) -> Any:
            self.asked.append(("pending_suites", (org, ns, lim)))
            return self.suites[:lim]

        monkeypatch.setattr(pg_suites, "heads", heads)
        monkeypatch.setattr(pg_suites, "newest_counts", newest_counts)
        monkeypatch.setattr(pg_suites, "pending", pending)
        monkeypatch.setattr(pg_suites, "pending_ids", pending_ids)
        monkeypatch.setattr(pg_suites, "pending_counts", pending_counts)
        monkeypatch.setattr(pg_suites, "pending_suites", pending_suites)
        for name in ("heads", "selections", "heads_with_ids", "head"):
            monkeypatch.setattr(suites_repo, name, _no_clickhouse)
        for name in ("newest_counts", "sets_for"):
            monkeypatch.setattr(suite_results, name, _no_clickhouse)
        for name in ("pending", "pending_counts", "pending_ids", "pending_suites"):
            monkeypatch.setattr(suite_drafts, name, _no_clickhouse)


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> _Postgres:
    return _Postgres(monkeypatch)


def _counted(key: str, failed: int = 0) -> dict[str, Any]:
    return {
        "memory_key": key,
        "suite": "billing",
        "content_sha256": SHA,
        "suite_revision": 1,
        "sets": 1,
        "passed": 3 - failed,
        "failed": failed,
        "unavailable": 0,
    }


def test_the_required_suite_read_of_a_memory_write_is_postgres_alone(
    postgres: _Postgres,
) -> None:
    from server.knowledge.app import suite_checks
    from server.memory.app import suite_holds

    postgres.heads = [_head(1, required=1)]
    postgres.counts = [_counted(KEY)]
    assert asyncio.run(suite_checks.required_cover("o", "ns")).covers(KEY)
    answer = asyncio.run(suite_holds.read_required("o", "ns", [(KEY, SHA)], ch=None))
    (check,) = answer.checks.values()
    assert (check.suite, check.revision, check.passed) == ("billing", 1, 3)
    assert postgres.asked == [
        ("heads", ("", 0)),
        ("heads", ("", 0)),
        ("counts", ("memory", KEY)),
    ]


@pytest.mark.suite_gate
def test_the_required_suite_read_of_a_document_write_is_postgres_alone(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.app import document_gate, suite_checks

    async def no_heads(*a: Any, **k: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(document_gate.documents_repo, "document_heads", no_heads)

    address = "https://docs.example.com/handbook/leave"
    postgres.heads = [_head(1, required=1, source_uris=[address])]
    postgres.counts = [_counted(address, failed=1)]
    read = asyncio.run(suite_checks.for_documents("o", "ns", [(address, SHA), (KEY, SHA)]))
    assert read == {(address, SHA): suite_checks.Checks("billing", 1, "failed", 2, 1, 0, True)}
    assert postgres.asked == [("heads", ("", 0)), ("counts", ("document", address))]
    postgres.asked.clear()
    admission = asyncio.run(document_gate.admit("o", "ns", [(address, SHA)]))
    assert admission.held and postgres.asked[-1] == ("counts", ("document", address))


def test_a_head_at_a_revision_postgres_does_not_hold_is_none(postgres: _Postgres) -> None:
    postgres.heads = [_head(2)]
    assert asyncio.run(suite_stores.head("o", "ns", "billing", 3)) is None
    head = asyncio.run(suite_stores.head("o", "ns", "billing", 2))
    assert head is not None and head["revision"] == 2


def test_pending_drafts_are_one_bounded_postgres_read(postgres: _Postgres) -> None:
    postgres.drafts = [
        {"suite": "billing", "case_id": f"draft-{i}", "content": "{}", "drafted_at": AT}
        for i in range(3)
    ]
    rows = asyncio.run(suite_stores.pending("o", "ns", "billing"))
    assert [r["case_id"] for r in rows] == ["draft-0", "draft-1", "draft-2"]
    assert postgres.asked == [("pending", ("billing", suite_drafts.MAX_SERVED))]
    ids = asyncio.run(suite_stores.pending_ids("o", "ns", "billing", ["draft-1", "draft-z"]))
    assert ids == ["draft-1"]
    assert asyncio.run(suite_stores.pending_counts("o", "ns")) == {"billing": 3}


def test_the_suites_with_pending_drafts_are_one_postgres_read_in_naive_utc(
    postgres: _Postgres,
) -> None:
    """Fails when the read under the Postgres authority reaches ClickHouse, where the
    drafts are not, or serves a time with a zone, which no ClickHouse row has."""
    filed = datetime(2026, 12, 1, 14, 0, 0, tzinfo=UTC)
    postgres.suites = [{"suite": "billing", "pending": 2, "oldest_at": filed, "total": 1}]
    rows = asyncio.run(suite_stores.pending_suites("o", "ns", limit=10))
    assert rows == [
        {
            "suite": "billing",
            "pending": 2,
            "oldest_at": datetime(2026, 12, 1, 14, 0, 0),
            "total": 1,
        }
    ]
    assert postgres.asked == [("pending_suites", ("o", "ns", 10))]


def test_the_suites_with_pending_drafts_are_read_from_clickhouse_under_its_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the read is sent to Postgres on a deployment that keeps the suites in
    ClickHouse."""
    asked: list[tuple[str, str, int]] = []
    row = {"suite": "billing", "pending": 1, "oldest_at": AT, "total": 1}

    async def pending_suites(org: str, ns: str, *, limit: int) -> list[dict[str, Any]]:
        asked.append((org, ns, limit))
        return [row]

    async def no_postgres(*a: Any, **k: Any) -> Any:
        raise AssertionError("a Postgres suite read under the ClickHouse authority")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(suite_drafts, "pending_suites", pending_suites)
    monkeypatch.setattr(pg_suites, "pending_suites", no_postgres)
    assert asyncio.run(suite_stores.pending_suites("o", "ns", limit=3)) == [row]
    assert asked == [("o", "ns", 3)]


class _Recorded:
    """A transaction that records each statement it is sent."""

    def __init__(self) -> None:
        self.sql: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, sql: str, *args: Any, **_: Any) -> list[Any]:
        self.sql.append((sql, args))
        return []


def test_the_ids_a_dismissal_names_are_read_without_their_text() -> None:
    conn = _Recorded()
    asyncio.run(pg_suites.pending_ids("o", "ns", "billing", ["draft-a"], conn=conn))
    ((sql, args),) = conn.sql
    assert sql.startswith("SELECT d.suite, d.case_id FROM loom.suite_drafts d ")
    assert args == ("o", "ns", "billing", ["draft-a"])


def test_the_suites_with_pending_drafts_are_read_without_a_drafts_text() -> None:
    """Fails when a select list of the statement holds `content`, the draft's text, or
    when the scope is not the two bound arguments."""
    conn = _Recorded()
    asyncio.run(pg_suites.pending_suites("o", "ns", 10, conn=conn))
    ((sql, args),) = conn.sql
    assert args == ("o", "ns")
    assert sql.endswith(" ORDER BY s.oldest_at, s.suite LIMIT 10")
    # The `WHERE` compares `content` with ''; no select list names it.
    lists = re.findall(r"SELECT (.*?) FROM", sql)
    assert lists[:3] == [
        "s.suite, s.pending, s.oldest_at, count(*) OVER () AS total",
        "p.suite, count(*) AS pending, min(p.drafted_at) AS oldest_at",
        "d.suite, d.case_id, d.drafted_at",
    ]
    assert not [picked for picked in lists if "content" in picked]


def test_a_head_at_a_revision_binds_the_suite_and_the_revision() -> None:
    conn = _Recorded()
    asyncio.run(
        pg_suites.heads("o", "ns", ("memory_keys",), suite="billing", revision=2, conn=conn)
    )
    asyncio.run(pg_suites.heads("o", "ns", ("memory_keys",), conn=conn))
    (one, one_args), (every, every_args) = conn.sql
    assert "r.revision <= $4" in one and one_args == ("o", "ns", "billing", 2)
    assert "$3" not in every and every_args == ("o", "ns")


# --- the erasure ----------------------------------------------------------------------


class _EraseConn:
    def __init__(self, log: list[str]) -> None:
        self.log = log

    def transaction(self) -> Any:
        log = self.log

        class _Tx:
            async def __aenter__(self) -> None:
                log.append("begin")

            async def __aexit__(self, kind: Any, *_: Any) -> None:
                log.append("rollback" if kind else "commit")

        return _Tx()

    async def execute(self, sql: str, *args: Any, **_: Any) -> str:
        if "pg_advisory_xact_lock(" in sql:
            self.log.append(f"lock {args[0]}")
        elif "loom.erasure_ledger" in sql:
            self.log.append(f"mark {args[2]}")
        else:
            self.log.append("pg delete " + sql.split()[2])
        return "DELETE 2"

    async def fetch(self, sql: str, *args: Any, **_: Any) -> list[Any]:
        # two namespaces, one key collides with another: each distinct key once, ascending
        return [{"k": -5}, {"k": 9}]


def _erasure(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    log: list[str] = []
    conn = _EraseConn(log)

    @asynccontextmanager
    async def dedicated(*, session_class: str = "short", **_: Any) -> AsyncIterator[Any]:
        assert session_class == "long"
        yield conn

    async def ch_delete(table: str, **k: Any) -> int:
        log.append(f"ch delete {table} {k['params']['ns']}")
        return 1

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_ledgers, "delete_scoped", ch_delete)
    return log


def test_the_postgres_suites_step_deletes_under_the_locks_and_marks_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One transaction: the locks, the three tables' rows and the step's mark in the
    erasure's ledger row, so a Postgres restore's replay runs it again exactly when the
    restore undid it."""
    from server.erasure.store import mutations

    log = _erasure(monkeypatch)
    erasure_id = "00000000-0000-0000-0000-000000000001"
    with mutations.saga_scope(erasure_id), mutations.step_scope("pg_suites.delete"):
        removed = asyncio.run(steps_pg.delete_pg_suites_by_namespace("o", ["b", "a", "c\x00"]))
    assert removed == 3 * 2
    assert log == [
        "begin",
        "lock -5",
        "lock 9",
        "pg delete loom.suite_revisions",
        "pg delete loom.suite_result_sets",
        "pg delete loom.suite_drafts",
        "mark pg_suites.delete",
        "commit",
    ]


def test_the_postgres_suites_step_needs_no_connection_for_what_postgres_cannot_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _erasure(monkeypatch)
    assert asyncio.run(steps_pg.delete_pg_suites_by_namespace("o", "a\x00")) == 0
    assert asyncio.run(steps_pg.delete_pg_suites_by_namespace("o\x00", "a")) == 0
    assert log == []


@pytest.mark.parametrize("postgres", [True, False])
def test_the_clickhouse_suites_step_deletes_clickhouse_alone(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    log = _erasure(monkeypatch)
    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    asyncio.run(steps_ledgers.delete_knowledge_suites_by_namespace("o", "a"))
    assert log == [
        "ch delete loom.knowledge_suites a",
        "ch delete loom.knowledge_suite_results a",
        "ch delete loom.knowledge_suite_drafts a",
    ]


def test_a_namespace_census_counts_the_postgres_suite_tables() -> None:
    tables = ("pg:loom.suite_revisions", "pg:loom.suite_result_sets", "pg:loom.suite_drafts")
    assert all(steps_pg.pg_census("namespace")[t] == "pg_suites.delete" for t in tables)
    assert not set(tables) & set(steps_pg.pg_census("user_id"))
