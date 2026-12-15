"""Deployment-wide claims and leases held in process memory, for tests whose
ClickHouse fake has no lock table: `memory_claims(monkeypatch)` for claims
(`server.core.leases.holding`), `held_leases(monkeypatch)` for `server.core.leases.take`,
`keys_one_by_one(monkeypatch)` to send a fence's waves to a stubbed `take`, and
`fake_key_locks(monkeypatch)` for the memory keys' write locks. `FakeLockTable` plays the
lock table itself, and `ClockedLockTable` with `use_fence_clock(monkeypatch)` plays it on a
fake clock, for the memory refusal fences' waits. `lease_rows(monkeypatch)` puts the
process in Postgres mode with `FakeLeaseRows` playing `loom.leases`."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

from server.core import election_fence, leases, pg
from server.core.pg import PostgresUnavailableError
from tests.unit.clock_fake import ManualClock


class MemoryClaims:
    def __init__(self) -> None:
        self.held: set[str] = set()
        self.taken: list[str] = []

    async def take(self, name: str, *, wait_s: float = 0.0, **_: Any) -> Any:
        until = time.monotonic() + wait_s
        while name in self.held:
            if time.monotonic() >= until:
                return None
            await asyncio.sleep(0.01)
        self.held.add(name)
        self.taken.append(name)
        return _MemoryClaim(self, name)


class _MemoryClaim:
    def __init__(self, claims: MemoryClaims, name: str) -> None:
        self.claims = claims
        self.name = name
        self.renewed_at = time.monotonic()
        self.expiring = False

    def let_expire(self) -> None:
        self.expiring = True  # held until its TTL: a release deletes nothing

    async def release(self) -> None:
        if not self.expiring:
            self.claims.held.discard(self.name)


def memory_claims(monkeypatch: Any) -> MemoryClaims:
    claims = MemoryClaims()
    monkeypatch.setattr(leases, "take", claims.take)
    return claims


class HeldLease:
    """A lease that stays held until a test sets `lost`."""

    def __init__(self, name: str = "lease") -> None:
        self.name = name
        self.holder = f"test-host:1:{name}"
        self.lost = False
        self.released = False
        self.renewed_at = time.monotonic()

    @property
    def held(self) -> bool:
        return not self.lost

    async def release(self) -> None:
        self.released = True

    def keep_renewed(self, on_lost: Any = None) -> None:
        return None

    @asynccontextmanager
    async def renewed(self) -> AsyncIterator[HeldLease]:
        try:
            yield self
        finally:
            await self.release()


def held_leases(monkeypatch: Any) -> list[HeldLease]:
    """Every `leases.take` answers a fresh `HeldLease`; the list holds them in order."""
    taken: list[HeldLease] = []

    async def take(name: str, **_: Any) -> HeldLease:
        taken.append(HeldLease(name))
        return taken[-1]

    monkeypatch.setattr(leases, "take", take)
    keys_one_by_one(monkeypatch)
    return taken


def keys_one_by_one(monkeypatch: Any) -> None:
    """Send every wave of a fence through `leases.take`, for tests that stub it: the
    batched `take_free` answers that the wave must go key by key."""

    async def take_free(names: list[str], **_: Any) -> None:
        return None

    monkeypatch.setattr(leases, "take_free", take_free)


class FakeLockTable:
    """The lease table as ClickHouse keeps it, for `server.core.leases`:
    `loom._migration_lock` under strict mode (an INSERT of a held key fails "Node
    exists", an UPDATE evaluates its WHERE on the current key). Expiry is judged on
    `now()`, which `advance` moves, or on `clock` when given. While `down`, every
    statement but the engine read fails. `statements` holds each statement with its
    parameters; the next `refuse_inserts` inserts fail "Node exists" without landing.

    A key keeps only its `renewed` time and TTL: the columns `LOCK_HELD` reads are
    derived from them as the SQL derives them, so a test cannot build a row the server
    would never return."""

    def __init__(self, clock: Callable[[], float] | None = None) -> None:
        self.keys: dict[str, dict[str, Any]] = {}
        self.sql: list[str] = []
        self.statements: list[tuple[str, dict[str, Any]]] = []
        self.offset = 0.0
        self.down = False
        self._clock = clock
        self.refuse_inserts = 0

    def now(self) -> float:
        import time

        return (self._clock() if self._clock is not None else time.monotonic()) + self.offset

    def advance(self, s: float) -> None:
        self.offset += s

    def seed(
        self,
        name: str,
        holder: str,
        *,
        ttl: int = 60,
        stale: bool = False,
        idle_s: float | None = None,
    ) -> None:
        """Hold `name` for `holder`, renewed `idle_s` ago (or just past its TTL when
        `stale`, or now)."""
        idle = idle_s if idle_s is not None else ttl + 1 if stale else 0
        self.keys[name] = {"holder": holder, "renewed": self.now() - idle, "ttl": ttl}

    def acquired_at(self, key: dict[str, Any]) -> datetime:
        """The key's `acquired_at` as the server reads it: its last renewal, on the wall
        clock (a take and a renewal stamp both here)."""
        return datetime.now(UTC) - timedelta(seconds=self.now() - key["renewed"])

    def holder(self, name: str) -> str | None:
        key = self.keys.get(name)
        return None if key is None else str(key["holder"])

    def _stale(self, key: dict[str, Any]) -> bool:
        return bool(key["renewed"] + key["ttl"] < self.now())

    def _fail(self, sql: str, params: dict[str, Any] | None = None) -> None:
        self.sql.append(sql)
        self.statements.append((sql, dict(params or {})))
        if self.down:
            raise RuntimeError("Code: 999. Coordination error: connection loss (KEEPER_EXCEPTION)")

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        rows = await self.query_all(sql, params)
        return rows[0] if rows else None

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        p = params or {}
        if "FROM system.tables" in sql:
            return [{"engine": "KeeperMap"}] if p.get("table") == "_migration_lock" else []
        self._fail(sql, p)
        if "idle_ms" in sql:  # LOCK_HELD: each held name with its state's columns
            now = self.now()
            return [
                {
                    "name": n,
                    "stale": self._stale(key),
                    "idle_ms": (now - key["renewed"]) * 1000,
                    "left_ms": (key["renewed"] + key["ttl"] - now) * 1000,
                    "ttl_s": key["ttl"],
                }
                for n in p["names"]
                if (key := self.keys.get(n)) is not None
            ]
        if "FROM loom._migration_lock WHERE name IN" in sql:  # a wave's holder read
            held = [
                {"name": n, "stale": self._stale(self.keys[n])}
                for n in p["names"]
                if n in self.keys
            ]
            return sorted(held, key=lambda r: r["stale"])[:1]
        if "FROM loom._migration_lock" in sql:
            key = self.keys.get(p["name"])
            if key is None:
                return []
            return [
                {
                    "holder": key["holder"],
                    "acquired_at": self.acquired_at(key),
                    "ttl_s": key["ttl"],
                    "stale": self._stale(key),
                }
            ]
        raise AssertionError(sql)

    async def execute(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> None:
        self._fail(sql, params)
        p = params or {}
        key = self.keys.get(p.get("name", ""))
        if sql.startswith("INSERT") and self.refuse_inserts > 0:
            self.refuse_inserts -= 1
            raise RuntimeError("Code: 999. Transaction failed (Node exists). (KEEPER_EXCEPTION)")
        if sql.startswith("INSERT INTO loom._migration_lock") and "arrayJoin" in sql:
            if any(n in self.keys for n in p["names"]):  # strict: every key or none
                raise RuntimeError(
                    "Code: 999. Transaction failed (Node exists). (KEEPER_EXCEPTION)"
                )
            for n in p["names"]:
                self.keys[n] = {"holder": p["me"], "renewed": self.now(), "ttl": p["ttl"]}
        elif "DELETE WHERE name IN" in sql:  # a wave's release
            for n in p["names"]:
                if self.holder(n) == p["me"]:
                    del self.keys[n]
        elif sql.startswith("INSERT INTO loom._migration_lock"):
            if key is not None:
                raise RuntimeError(
                    "Code: 999. Transaction failed (Node exists). (KEEPER_EXCEPTION)"
                )
            self.keys[p["name"]] = {"holder": p["me"], "renewed": self.now(), "ttl": p["ttl"]}
        elif " UPDATE holder = " in sql:
            if key and key["holder"] == p["old"] and self._stale(key):
                self.keys[p["name"]] = {"holder": p["me"], "renewed": self.now(), "ttl": p["ttl"]}
        elif " UPDATE renewed_at = " in sql:
            if key and key["holder"] == p["me"]:
                key["renewed"] = self.now()
        elif "DELETE WHERE name = " in sql:
            if key and key["holder"] == p["me"]:
                del self.keys[p["name"]]
        elif "ALTER TABLE loom._migration_lock DELETE" in sql:  # the sweep
            for name in [
                n for n, k in self.keys.items() if k["renewed"] + k["ttl"] + 3600 < self.now()
            ]:
                del self.keys[name]
        elif "ALTER TABLE loom.graph_projections DELETE" in sql:  # the sweep's other table
            pass
        else:
            raise AssertionError(sql)


@dataclass
class FenceClock(ManualClock):
    """The fake clock of `use_fence_clock`: each sleep as (when it started, seconds)."""

    naps: list[tuple[float, float]] = field(default_factory=list)
    on_sleep: Callable[[], None] | None = None


def use_fence_clock(monkeypatch: Any, *, ttl_s: float) -> FenceClock:
    """`server.core.leases` and `lease_writes` on a fake clock: `asyncio.sleep` advances
    it, records what it slept and yields once, so a wait of minutes runs at once. Every
    fence lease gets `ttl_s`, and waves hold 16 names."""
    from server.core import lease_writes

    clock = FenceClock(t=1000.0)
    real_sleep = asyncio.sleep

    async def sleep(seconds: float, result: Any = None) -> Any:
        if seconds > 0:
            clock.naps.append((clock.t, seconds))
            if clock.on_sleep is not None:
                clock.on_sleep()
            clock.sleep(seconds)
        await real_sleep(0)
        return result

    on_clock = SimpleNamespace(monotonic=clock.monotonic)
    monkeypatch.setattr(leases, "time", on_clock)
    monkeypatch.setattr(lease_writes, "time", on_clock)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(lease_writes, "lease_ttl_s", lambda send_bound_s: ttl_s)
    monkeypatch.setattr(lease_writes.settings, "ch_write_fence_concurrency", 16)
    monkeypatch.setattr(lease_writes.settings, "ch_pool_maxsize", 64)
    return clock


class ClockedLockTable(FakeLockTable):
    """The lock table on a `FenceClock`, with each statement's time in `timeline`.
    Another holder's keys (`hold`) go at the times it sets; `on_statement` hears each
    statement before it runs."""

    OTHER = "another-holder"

    def __init__(self, clock: FenceClock) -> None:
        super().__init__(clock=clock.monotonic)
        self.release_at: dict[str, float] = {}
        self.timeline: list[tuple[float, str, dict[str, Any]]] = []
        self.on_statement: Callable[[str, dict[str, Any]], None] | None = None

    def hold(self, name: str, *, until: float | None = None, idle_s: float = 0.0) -> None:
        """Another holder keeps `name` (TTL 141 s), renewed `idle_s` ago, until `until`."""
        self.seed(name, self.OTHER, ttl=141, idle_s=idle_s)
        if until is not None:
            self.release_at[name] = until

    def _fail(self, sql: str, params: dict[str, Any] | None = None) -> None:
        for name, at in list(self.release_at.items()):
            if self.now() >= at:
                del self.release_at[name]
                if self.holder(name) == self.OTHER:
                    del self.keys[name]
        self.timeline.append((self.now(), sql, dict(params or {})))
        if self.on_statement is not None:
            self.on_statement(sql, params or {})
        super()._fail(sql, params)

    def mine(self) -> set[str]:
        """The names the code under test holds: every key another holder does not."""
        return {name for name, key in self.keys.items() if key["holder"] != self.OTHER}

    def kinds(self, name: str | None = None) -> list[str]:
        """The kind of each statement (`statement_kind`), of those naming `name` if given."""
        return [
            statement_kind(sql)
            for _, sql, params in self.timeline
            if name is None or name in (params.get("names") or [params.get("name")])
        ]


def statement_kind(sql: str) -> str:
    """A lease statement's kind: 'held' (`LOCK_HELD`), 'insert_wave', 'insert',
    'takeover', 'release_wave', 'release' or 'holder'."""
    if "idle_ms" in sql:
        return "held"
    if "arrayJoin" in sql:
        return "insert_wave"
    if sql.startswith("INSERT"):
        return "insert"
    if " UPDATE holder = " in sql:
        return "takeover"
    if "DELETE WHERE name IN" in sql:
        return "release_wave"
    if "DELETE WHERE name = " in sql:
        return "release"
    if "SELECT holder" in sql:
        return "holder"
    return sql


def fake_key_locks(monkeypatch: Any, *, wait_s: float = 0.3) -> None:
    """The keys' write locks (Keeper leases) over a `FakeLockTable`, for a test that
    takes one, as an Undo does. `wait_s`: how long a take waits before the key reads
    busy; a test that never holds a key wants it long, so a loaded runner is not busy."""
    from server.memory.store import key_write_lock as kl

    locks = kl.KeyWriteLocks(FakeLockTable(), wait_s=wait_s)  # type: ignore[arg-type]
    monkeypatch.setattr(kl, "key_write_locks", locks)


def no_erasure(monkeypatch: Any) -> None:
    """No org under erasure: the projection repair reads it first."""
    from server.memory.store import conflict_resolver as queue

    async def no(org: str, **kw: Any) -> bool:
        return False

    monkeypatch.setattr(queue, "under_erasure", no)


class FakeLeaseRows:
    """`loom.leases` in process memory, for `server.core.leases` in Postgres mode: it
    answers the module's `ROW_*` statements as Postgres would, with expiry judged on
    `now()`, which `advance` moves, and a transaction rolls its rows back when its block
    raises. `sent` holds each statement's kind; while `lose_answer`, a take or a wave's
    commit lands and raises."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.seq = 0
        self.offset = 0.0
        self.sent: list[str] = []
        self.waves: list[list[str]] = []
        self.lose_answer = False

    def now(self) -> float:
        return time.monotonic() + self.offset

    def advance(self, s: float) -> None:
        self.offset += s

    def seed(self, name: str, holder: str, *, ttl: float = 60, idle_s: float = 0) -> None:
        """Hold `name` for `holder`, renewed `idle_s` ago."""
        self._write(name, holder, uuid.uuid4(), ttl)
        self.rows[name]["renewed"] -= idle_s

    def age(self, name: str, seconds: float) -> None:
        """Move the row's last renewal `seconds` into the past."""
        self.rows[name]["renewed"] -= seconds

    def holder(self, name: str) -> str | None:
        row = self.rows.get(name)
        return None if row is None else str(row["holder"])

    def token(self, name: str) -> int:
        return int(self.rows[name]["token"])

    def live(self, name: str) -> bool:
        row = self.rows.get(name)
        return row is not None and row["renewed"] + row["ttl"] >= self.now()

    def _write(self, name: str, holder: str, nonce: Any, ttl: float) -> int:
        self.seq += 1
        now = self.now()
        self.rows[name] = {
            "holder": holder,
            "nonce": nonce,
            "token": self.seq,
            "renewed": now,
            "acquired": now,
            "ttl": ttl,
        }
        return self.seq

    def _landed(self, token: int) -> list[dict[str, Any]]:
        if self.lose_answer:
            raise PostgresUnavailableError("the connection closed")
        return [{"token": token}]

    def _answer(self, sql: str, args: tuple[Any, ...]) -> list[dict[str, Any]]:
        if sql == leases.ROW_TAKE:
            self.sent.append("take")
            name, holder, nonce, ttl = args
            before = self.holder(name)
            if self.live(name):
                return [{"token": None, "holder": before}]
            token = self._write(name, holder, nonce, ttl)
            return [{**self._landed(token)[0], "holder": before}]
        if sql == leases.ROW_STATE:
            self.sent.append("state")
            row = self.rows.get(args[0])
            if row is None:
                return []
            acquired = datetime.now(UTC) - timedelta(seconds=self.now() - row["acquired"])
            return [{**row, "acquired_at": acquired, "stale": not self.live(args[0])}]
        if sql == leases.ROW_INSERT:
            self.sent.append("insert")
            name, holder, nonce, ttl = args
            return [] if name in self.rows else self._landed(self._write(name, holder, nonce, ttl))
        if sql == leases.ROW_TAKEOVER:
            self.sent.append("takeover")
            name, holder, nonce, ttl, old = args
            row = self.rows.get(name)
            if row is None or row["nonce"] != old or self.live(name):
                return []
            return self._landed(self._write(name, holder, nonce, ttl))
        if sql == leases.ROW_RENEW:
            self.sent.append("renew")
            row = self.rows.get(args[0])
            if row is None or row["nonce"] != args[1]:
                return []
            row["renewed"] = self.now()
            return [{"?column?": 1}]
        if sql == leases.ROW_HOLDER:
            self.sent.append("holder")
            return [{"holder": self.holder(args[0])}] if self.live(args[0]) else []
        if sql == leases.ROW_ANY_HELD:
            self.sent.append("any_held")
            held = [{"name": n, "stale": not self.live(n)} for n in args[0] if n in self.rows]
            return sorted(held, key=lambda r: r["stale"])[:1]
        if sql == leases.ROW_HELD:
            self.sent.append("held")
            now = self.now()
            return [
                {
                    "name": n,
                    "stale": not self.live(n),
                    "idle_ms": (now - row["renewed"]) * 1000,
                    "left_ms": (row["renewed"] + row["ttl"] - now) * 1000,
                    "ttl_s": row["ttl"],
                }
                for n in args[0]
                if (row := self.rows.get(n)) is not None
            ]
        if sql == leases.ROW_TAKE_WAVE:
            self.sent.append("take_wave")
            names, holder, nonce, ttl = args
            self.waves.append(list(names))
            free = [n for n in names if n not in self.rows]
            return [{"name": n, "token": self._write(n, holder, nonce, ttl)} for n in free]
        raise AssertionError(f"not a lease statement: {sql}")

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        return self._answer(sql, args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        rows = self._answer(sql, args)
        return rows[0] if rows else None

    async def fetchval(self, sql: str, *args: Any) -> Any:
        rows = self._answer(sql, args)
        return next(iter(rows[0].values())) if rows else None

    async def execute(self, sql: str, *args: Any) -> str:
        if sql == leases.ROW_RELEASE:
            self.sent.append("release")
            name, nonce = args
            if name in self.rows and self.rows[name]["nonce"] == nonce:
                del self.rows[name]
        elif sql == leases.ROW_RELEASE_AS:
            self.sent.append("release_as")
            name, holder = args
            if self.holder(name) == holder:
                del self.rows[name]
        elif sql == leases.ROW_RELEASE_WAVE:
            self.sent.append("release_wave")
            names, nonce = args
            for name in names:
                if name in self.rows and self.rows[name]["nonce"] == nonce:
                    del self.rows[name]
        elif sql == leases.ROW_SWEEP:
            self.sent.append("sweep")
            unfenced, token = args
            election = self.rows.get(election_fence.ELECTION)
            if not unfenced and (election is None or election["token"] != token):
                return "DELETE 0"  # the fence matched nothing
            now = self.now()
            for name, row in list(self.rows.items()):
                if row["renewed"] + row["ttl"] < now - 3600:
                    del self.rows[name]
        elif sql == "DELETE FROM loom.leases":
            self.sent.append("forget")
            self.rows.clear()
        elif sql == leases.ROW_TOKENS_PAST_RESTORE:
            self.sent.append("tokens_past_restore")
            self.seq = max(self.seq, int(time.time() * 1_000_000))
        else:
            raise AssertionError(f"not a lease statement: {sql}")
        return "OK"

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[FakeLeaseRows]:
        """A transaction on this table: rolled back when the block raises (the sequence
        keeps what it drew), its commit's answer lost while `lose_answer`."""
        kept = {name: dict(row) for name, row in self.rows.items()}
        try:
            yield self
        except BaseException:
            self.rows = kept
            raise
        if self.lose_answer:
            raise PostgresUnavailableError("the commit's answer was lost")


class _LeasePg:
    """`server.core.pg` as `server.core.leases` sees it: its statements go to the lease
    table, anything else (`enabled`, the error classes) to the module."""

    def __init__(self, table: FakeLeaseRows) -> None:
        self.fetch = table.fetch
        self.fetchrow = table.fetchrow
        self.fetchval = table.fetchval
        self.execute = table.execute
        self.transaction = table.transaction

    def __getattr__(self, name: str) -> Any:
        return getattr(pg, name)


def install_lease_rows(monkeypatch: Any) -> FakeLeaseRows:
    """A `FakeLeaseRows` behind every lease statement, in whichever mode the test sets."""
    table = FakeLeaseRows()
    monkeypatch.setattr(leases, "pg", _LeasePg(table))
    return table


def lease_rows(monkeypatch: Any) -> FakeLeaseRows:
    """Postgres mode, with a fresh `FakeLeaseRows` answering the lease statements."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    return install_lease_rows(monkeypatch)
