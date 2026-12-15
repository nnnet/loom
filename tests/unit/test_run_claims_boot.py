"""The first boot under the Postgres authority copies the run-id claims the KeeperMap
`loom.agent_run_claims` holds into `loom.run_claims` once, truncates the KeeperMap and
only then records the step `run_claims_copied` (server/tasks/app/run_claims_boot.py,
through `mode_steps.run_once`). A boot cut after the copy truncates at the next boot, one
cut after the truncate records the pass, a claim Postgres cannot store is counted and not
copied, a ClickHouse with no KeeperMap passes the step with nothing copied, a second boot
sends ClickHouse nothing, and a ClickHouse-only boot runs none of it. CH-free and
Postgres-free.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

import pytest

from server import boot
from server.core import mode_steps, pg
from server.erasure.domain.scopes import Unfinished
from server.tasks.app import run_claims_boot
from server.tasks.store import pg_run_claims

STEP = run_claims_boot.STEP
_AT = datetime(2026, 1, 2, 3, 4, 5, 678000)


def _claim(run_id: str, user_id: str = "u", org: str = "o", namespace: str = "n") -> dict:
    return {
        "claim_key": f'["{org}", "{namespace}", "{run_id}"]',
        "org": org,
        "namespace": namespace,
        "run_id": run_id,
        "user_id": user_id,
        "session_id": "-",
        "claimed_at": _AT,
    }


class _Keeper:
    """ClickHouse with the KeeperMap, or without it (`exists=False`). Every statement
    goes to `sent`, and `log` holds the truncate beside the Postgres pass."""

    def __init__(self, claims: list[dict], log: list[str], *, exists: bool = True) -> None:
        self.claims = {c["claim_key"]: c for c in claims}
        self.exists = exists
        self.log = log
        self.sent: list[str] = []
        self.fail_truncate = 0

    async def query_one(self, sql: str, params: Any = None) -> Any:
        self.sent.append(sql)
        assert sql == "EXISTS TABLE loom.agent_run_claims"
        return {"result": int(self.exists)}

    async def query_all(self, sql: str, params: Any = None) -> list[dict]:
        self.sent.append(sql)
        assert self.exists, "a read of a KeeperMap that does not exist"
        keys = sorted(k for k in self.claims if k > params["after"])[: params["limit"]]
        return [self.claims[k] for k in keys]

    async def execute(self, sql: str, params: Any = None) -> None:
        self.sent.append(sql)
        assert sql == "TRUNCATE TABLE IF EXISTS loom.agent_run_claims"
        if self.fail_truncate:
            self.fail_truncate -= 1
            raise ConnectionError("stopped")
        self.claims.clear()
        self.log.append("truncate")


class _Postgres:
    """The step's record and loom.run_claims; a transaction's statements land at its
    commit."""

    def __init__(self, log: list[str]) -> None:
        self.log = log
        self.record: dict[str, Any] | None = None
        self.claims: dict[tuple[str, str, str], tuple[str, ...]] = {}
        self.inserts = 0
        self.fail_pass = 0

    @asynccontextmanager
    async def session(self) -> AsyncIterator[_Conn]:
        yield _Conn(self)


class _Conn:
    def __init__(self, db: _Postgres) -> None:
        self.db = db
        self.staged: list[Any] | None = None

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        self.staged = []
        yield
        staged, self.staged = self.staged, None
        for change in staged:
            change()

    async def fetchrow(self, sql: str, step: str) -> Any:
        assert sql == mode_steps._READ and step == STEP
        return self.db.record

    async def execute(self, sql: str, *args: Any) -> str:
        db = self.db
        if sql == mode_steps._LOCK:
            return "OK"
        if sql == mode_steps._ADVANCE:
            assert self.staged is not None
            self.staged.append(
                lambda: db.__setattr__("record", {"cursor": args[1], "passed_at": None})
            )
            return "OK"
        if sql == mode_steps._PASS:
            if db.fail_pass:
                db.fail_pass -= 1
                raise ConnectionError("stopped")
            db.record = {"cursor": None, "passed_at": "now"}
            db.log.append("pass")
            return "OK"
        assert sql == pg_run_claims._COPY and self.staged is not None
        orgs, namespaces, run_ids, users, sessions, claimed = args
        assert all(isinstance(t, datetime) and t.tzinfo is not None for t in claimed)
        rows = list(zip(orgs, namespaces, run_ids, users, sessions, strict=True))
        new = [r for r in rows if r[:3] not in db.claims]

        def commit() -> None:
            db.inserts += len(new)
            db.claims.update({r[:3]: r[3:] for r in new})

        self.staged.append(commit)
        return f"INSERT 0 {len(new)}"


@pytest.fixture
def stores(monkeypatch: pytest.MonkeyPatch) -> tuple[_Postgres, list[str]]:
    log: list[str] = []
    db = _Postgres(log)
    monkeypatch.setattr(pg, "migration_session", db.session)
    return db, log


async def _boot(ch: _Keeper, left_out: Unfinished | None = None) -> int:
    step = run_claims_boot.mode_step(ch, left_out or Unfinished())
    return await mode_steps.run_once(STEP, step.page, step.clear)


def test_the_step_is_one_of_the_boots(monkeypatch: pytest.MonkeyPatch) -> None:
    assert boot.MODE_STEPS[STEP] == run_claims_boot.__name__


def test_leftovers_are_copied_once_and_the_keepermap_truncated_before_the_pass(stores) -> None:
    db, log = stores
    ch = _Keeper([_claim("a", "u1"), _claim("b", "u2"), _claim("c", "u3")], log)
    assert asyncio.run(_boot(ch)) == 3
    assert db.claims == {
        ("o", "n", "a"): ("u1", "-"),
        ("o", "n", "b"): ("u2", "-"),
        ("o", "n", "c"): ("u3", "-"),
    }
    assert log == ["truncate", "pass"] and ch.claims == {}
    assert db.record == {"cursor": None, "passed_at": "now"}
    # A second boot finds the step passed and sends ClickHouse nothing.
    sent = len(ch.sent)
    assert asyncio.run(_boot(ch)) == 0
    assert len(ch.sent) == sent and db.inserts == 3


def test_a_boot_cut_after_the_copy_truncates_at_the_next_boot(stores) -> None:
    db, log = stores
    ch = _Keeper([_claim("a"), _claim("b")], log)
    ch.fail_truncate = 1
    with pytest.raises(ConnectionError):
        asyncio.run(_boot(ch))
    assert db.record == {"cursor": _claim("b")["claim_key"], "passed_at": None}
    assert len(ch.claims) == 2 and log == []
    asyncio.run(_boot(ch))
    assert log == ["truncate", "pass"] and ch.claims == {}
    assert db.inserts == 2 and len(db.claims) == 2


def test_a_boot_cut_after_the_truncate_records_the_pass_at_the_next_boot(stores) -> None:
    db, log = stores
    ch = _Keeper([_claim("a")], log)
    db.fail_pass = 1
    with pytest.raises(ConnectionError):
        asyncio.run(_boot(ch))
    assert log == ["truncate"] and db.record["passed_at"] is None
    asyncio.run(_boot(ch))
    assert log == ["truncate", "truncate", "pass"] and db.inserts == 1


def test_a_claim_postgres_cannot_store_is_counted_and_not_copied(stores, caplog) -> None:
    db, log = stores
    ch = _Keeper([_claim("a"), _claim("b\x00"), _claim("c", "u\ud800")], log)
    with caplog.at_level(logging.WARNING, logger=run_claims_boot.__name__):
        assert asyncio.run(_boot(ch)) == 1
    assert list(db.claims) == [("o", "n", "a")] and ch.claims == {}
    assert "2 claims not copied: 2 hold text Postgres cannot store, 0 are" in caplog.text


def test_a_claim_of_an_unfinished_erasure_is_left_out_and_truncated(stores) -> None:
    db, log = stores
    ch = _Keeper([_claim("a", "erased"), _claim("b", org="o", namespace="gone"), _claim("c")], log)
    left_out = Unfinished(users=frozenset({("o", "erased")}), namespaces=frozenset({("o", "gone")}))
    assert asyncio.run(_boot(ch, left_out)) == 1
    assert list(db.claims) == [("o", "n", "c")] and ch.claims == {}


def test_a_clickhouse_without_the_keepermap_passes_the_step_with_nothing_copied(stores) -> None:
    db, log = stores
    ch = _Keeper([], log, exists=False)
    assert asyncio.run(_boot(ch)) == 0
    assert ch.sent == [
        "EXISTS TABLE loom.agent_run_claims",
        "TRUNCATE TABLE IF EXISTS loom.agent_run_claims",
    ]
    assert db.record == {"cursor": None, "passed_at": "now"} and db.inserts == 0


def test_a_clickhouse_only_boot_runs_none_of_it(monkeypatch: pytest.MonkeyPatch) -> None:
    async def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("a statement under the ClickHouse authority")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "fetch", refuse)
    monkeypatch.setattr(pg, "migration_session", refuse)
    ch = _Keeper([_claim("a")], [])
    asyncio.run(boot.carry_moved_queues(ch))
    assert ch.sent == [] and len(ch.claims) == 1
