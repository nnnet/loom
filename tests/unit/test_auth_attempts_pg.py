"""Attempt limits under the Postgres authority (`server/auth/attempts.py` over
`server/auth/pg_attempts.py`): counts, records and releases go to Postgres alone, on its
clock; a key with no row in its window spends one of its process's new-key admissions,
taken a block at a time; a refused take refuses new keys, never a key that holds a row;
`/v1/health` names the kind. Under ClickHouse-only the statements are main's. The
statements themselves run on a real Postgres in
tests/integration/test_auth_attempts_pg.py; here `pg_attempts` is faked."""

from __future__ import annotations

import asyncio
import math
import traceback
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.auth import attempts, pg_attempts
from server.core import pg
from server.observability.problems import HealthState, collect_problems
from server.settings import settings

T0 = datetime(2030, 1, 1, tzinfo=UTC)


class _Postgres:
    """pg_attempts in memory: rows of (kind, digest, at), the Postgres clock `now`, and
    each kind's new-key admissions; every call in `calls`."""

    def __init__(self) -> None:
        self.now = T0
        self.rows: list[tuple[str, str, datetime]] = []
        self.admitted: dict[str, int] = {}
        self.left_s = 60.0
        self.calls: list[tuple[str, Any]] = []

    def _n(self, kind: str, digest: str, window_s: int) -> int:
        since = self.now - timedelta(seconds=window_s)
        return sum(r[:2] == (kind, digest) and r[2] > since for r in self.rows)

    async def counts(self, pairs: Any, window_s: int) -> dict[tuple[str, str], int]:
        self.calls.append(("counts", list(pairs)))
        return {p: n for p in pairs if (n := self._n(*p, window_s))}

    async def insert(self, pairs: Any, at: datetime | None = None) -> datetime:
        self.calls.append(("insert", list(pairs)))
        at = at or self.now
        self.rows += [(k, d, at) for k, d in pairs]
        return at

    async def record_held(self, kind: str, digest: str, window_s: int) -> bool:
        self.calls.append(("record_held", kind))
        if not self._n(kind, digest, window_s):
            return False
        self.rows.append((kind, digest, self.now))
        return True

    async def take(self, kind: str, want: int, limit: int, slot_s: float) -> tuple[int, float]:
        self.calls.append(("take", (kind, want)))
        granted = max(0, min(want, limit - self.admitted.get(kind, 0)))
        self.admitted[kind] = self.admitted.get(kind, 0) + granted
        return granted, self.left_s


class _NoClickHouse:
    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"a ClickHouse call under Postgres: {name}")


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> _Postgres:
    fake = _Postgres()
    for name in ("counts", "insert", "record_held", "take"):
        monkeypatch.setattr(pg_attempts, name, getattr(fake, name))
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(attempts, "_default_client", lambda: _NoClickHouse())
    monkeypatch.setattr(attempts, "_at", lambda: pytest.fail("the ClickHouse clock"))
    monkeypatch.setattr(attempts, "_blocks", {})
    monkeypatch.setattr(attempts, "_refused_at", {})
    monkeypatch.setattr(settings, "auth_attempts_new_keys_per_window", 1000)
    attempts._known_over.clear()
    return fake


def _run(coro: Any) -> Any:
    return asyncio.run(coro)


LOGIN = attempts.Attempts("login.identifier", 3, 900)


def test_admit_counts_and_releases_in_postgres_at_its_clock(postgres: _Postgres) -> None:
    admission = _run(attempts.admit([(LOGIN, "alice")]))
    assert admission is not None and admission.at == T0
    postgres.now += timedelta(seconds=5)
    _run(attempts.release(admission))
    # The release repeats the admission's time, so both leave the window together.
    assert [r[2] for r in postgres.rows] == [T0, T0]
    assert [r[0] for r in postgres.rows] == ["login.identifier", "login.identifier.ok"]
    # Released, the attempt no longer counts: three more are admitted, the fourth not.
    for _ in range(3):
        assert _run(attempts.admit([(LOGIN, "alice")])) is not None
    assert _run(attempts.admit([(LOGIN, "alice")])) is None


def test_the_window_slides(postgres: _Postgres) -> None:
    signup = attempts.Attempts("signup.human", 2, 3600)
    assert _run(signup.allow("10.0.0.1")) and _run(signup.allow("10.0.0.1"))
    assert not _run(signup.allow("10.0.0.1"))
    postgres.now += timedelta(seconds=3601)
    attempts._known_over.clear()
    assert _run(signup.allow("10.0.0.1"))


def test_a_new_key_spends_an_admission_and_a_held_key_none(postgres: _Postgres) -> None:
    assert _run(attempts.admit([(LOGIN, "alice")]))
    takes = [c for c in postgres.calls if c[0] == "take"]
    assert takes == [("take", ("login.identifier", 1))]  # an idle process takes one
    postgres.calls.clear()
    assert _run(attempts.admit([(LOGIN, "alice")]))  # alice holds a row now
    assert [c[0] for c in postgres.calls] == ["counts", "insert", "counts"]


def test_the_bound_refuses_new_keys_only(postgres: _Postgres, monkeypatch) -> None:
    monkeypatch.setattr(settings, "auth_attempts_new_keys_per_window", 2)
    many = attempts.Attempts("login.address", 50, 900)
    assert _run(many.allow("10.0.0.1")) and _run(many.allow("10.0.0.2"))
    assert not _run(many.allow("10.0.0.3"))  # a third new address: refused
    assert _run(many.allow("10.0.0.1"))  # a key that holds a row is let in
    assert attempts.full_kinds() == ["login.address"]
    # A refused take is not taken again within its slot.
    takes = sum(c[0] == "take" for c in postgres.calls)
    assert not _run(many.allow("10.0.0.4"))
    assert sum(c[0] == "take" for c in postgres.calls) == takes


def test_blocked_refuses_a_new_key_while_its_kind_is_refused(postgres: _Postgres) -> None:
    callbacks = attempts.Attempts("oidc.failed_callback", 30, 900)
    assert not _run(callbacks.blocked("2001:db8::/64"))
    postgres.admitted["oidc.failed_callback"] = 1000  # every admission spent elsewhere
    _run(callbacks.record("2001:db8:1::/64"))
    assert not [r for r in postgres.rows if r[0] == "oidc.failed_callback"]
    assert _run(callbacks.blocked("2001:db8:2::/64"))


def test_record_lands_on_a_held_key_and_spends_an_admission_on_a_new_one(
    postgres: _Postgres,
) -> None:
    wrong = attempts.Attempts("device.wrong_code", 10, 900)
    _run(wrong.record("10.0.0.1"))
    assert [c[0] for c in postgres.calls] == ["record_held", "take", "insert"]
    postgres.calls.clear()
    _run(wrong.record("10.0.0.1"))
    assert [c[0] for c in postgres.calls] == ["record_held"]
    assert len(postgres.rows) == 2


def test_a_block_is_a_quarter_of_the_last_slot_within_its_caps(
    postgres: _Postgres, monkeypatch
) -> None:
    clock = [0.0]
    monkeypatch.setattr(attempts.time, "monotonic", lambda: clock[0])
    kind, window = "oidc.start", 900

    def spend(n: int) -> None:
        for _ in range(n):
            assert _run(attempts.admit_new(kind, window, 100_000))

    spend(400)  # one at a time: an idle process's block is one
    assert {c[1][1] for c in postgres.calls if c[0] == "take"} == {1}
    clock[0] += postgres.left_s  # the next slot
    postgres.calls.clear()
    spend(1)
    # A quarter of 400, capped at 64 and at a 256th of the limit (390).
    assert [c[1] for c in postgres.calls] == [(kind, 64)]
    clock[0] += 2 * postgres.left_s  # a slot passed with no use: back to one
    postgres.calls.clear()
    spend(1)
    assert [c[1] for c in postgres.calls] == [(kind, 1)]
    assert _run(attempts.admit_new("tiny", 900, 100)) and [
        c[1] for c in postgres.calls if c[1][0] == "tiny"
    ] == [("tiny", 1)]


def test_concurrent_new_keys_share_one_take(postgres: _Postgres, monkeypatch) -> None:
    """Calls that find a busy process's block empty while its take is in flight wait for
    that take and spend what it was given: one take, nothing it granted lost."""
    take = postgres.take

    async def slow_take(*args: Any) -> tuple[int, float]:
        await asyncio.sleep(0.01)
        return await take(*args)

    monkeypatch.setattr(pg_attempts, "take", slow_take)
    attempts._blocks["oidc.start"] = attempts._Block(ends=math.inf, used_before=400)

    async def burst() -> list[bool]:
        return await asyncio.gather(
            *(attempts.admit_new("oidc.start", 900, 100_000) for _ in range(8))
        )

    assert all(_run(burst()))
    assert [c for c in postgres.calls if c[0] == "take"] == [("take", ("oidc.start", 64))]
    assert attempts._blocks["oidc.start"].left == 64 - 8


def test_calls_waiting_on_a_refused_take_are_refused_without_another(
    postgres: _Postgres, monkeypatch
) -> None:
    monkeypatch.setattr(settings, "auth_attempts_new_keys_per_window", 1)
    postgres.admitted["oidc.start"] = 1  # spent elsewhere
    take = postgres.take

    async def slow_take(*args: Any) -> tuple[int, float]:
        await asyncio.sleep(0.01)
        return await take(*args)

    monkeypatch.setattr(pg_attempts, "take", slow_take)

    async def burst() -> list[bool]:
        return await asyncio.gather(*(attempts.admit_new("oidc.start", 900, 1) for _ in range(4)))

    assert not any(_run(burst()))
    assert sum(c[0] == "take" for c in postgres.calls) == 1


def test_calls_waiting_on_a_failed_take_fail_with_it(postgres: _Postgres, monkeypatch) -> None:
    """A take that fails (a statement timeout) fails the calls waiting on it at once, rather
    than each taking again in turn; the next call takes again."""
    take = postgres.take
    started = []

    async def failing_take(*args: Any) -> tuple[int, float]:
        started.append(args[0])
        await asyncio.sleep(0.01)
        raise TimeoutError("statement timeout")

    monkeypatch.setattr(pg_attempts, "take", failing_take)

    async def burst() -> list[Any]:
        return await asyncio.gather(
            *(attempts.admit_new("oidc.start", 900, 100_000) for _ in range(8)),
            return_exceptions=True,
        )

    errors = _run(burst())
    assert all(isinstance(e, TimeoutError) for e in errors)
    # Each call raises it on the take's traceback, without the frames of the calls before.
    assert [f.name for f in traceback.extract_tb(errors[-1].__traceback__)].count("admit_new") == 1
    assert started == ["oidc.start"]
    monkeypatch.setattr(pg_attempts, "take", take)
    assert _run(attempts.admit_new("oidc.start", 900, 100_000))


def test_a_cancelled_call_leaves_its_take_to_the_call_waiting_on_it(
    postgres: _Postgres, monkeypatch
) -> None:
    """The take runs on when the call that started it is cancelled, and the waiter spends
    what it gave: one take, no admission left unused."""
    take = postgres.take
    started = []

    async def slow_take(*args: Any) -> tuple[int, float]:
        started.append(args[0])
        await asyncio.sleep(0.01)
        return await take(*args)

    monkeypatch.setattr(pg_attempts, "take", slow_take)

    async def run() -> bool:
        first = asyncio.create_task(attempts.admit_new("oidc.start", 900, 100_000))
        await asyncio.sleep(0)  # its take is in flight
        second = asyncio.create_task(attempts.admit_new("oidc.start", 900, 100_000))
        await asyncio.sleep(0)  # it waits on that take
        first.cancel()
        return await second

    assert _run(run())
    assert started == ["oidc.start"]


def test_health_names_the_refused_kinds() -> None:
    (problem,) = [
        p
        for p in collect_problems(settings, HealthState(auth_attempts_full=("login.address",)))
        if p.code == "auth_attempts_full"
    ]
    assert "login.address" in problem.message and problem.severity == "warn"
    assert not [
        p for p in collect_problems(settings, HealthState()) if p.code == "auth_attempts_full"
    ]


# -- ClickHouse-only: main's statements ----------------------------------------------------


class _Recorder:
    def __init__(self) -> None:
        self.sql: list[str] = []

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.sql.append(sql)
        return []

    async def insert(self, table: str, rows: Any, settings: Any = None) -> None:
        self.sql.append(f"INSERT {table} {sorted(rows[0])}")


_MAIN_COUNT = (
    "SELECT kind, key_sha256, count() AS n FROM loom.auth_attempts "
    "WHERE (kind, key_sha256) IN {pairs:Array(Tuple(String, String))} "
    "AND at > now64(3) - toIntervalSecond({window:UInt32}) "
    "GROUP BY kind, key_sha256"
)
_MAIN_INSERT = "INSERT loom.auth_attempts ['at', 'key_sha256', 'kind']"


def test_clickhouse_only_sends_mains_statements_and_no_postgres_one(monkeypatch) -> None:
    recorder = _Recorder()
    monkeypatch.setattr(attempts, "_default_client", lambda: recorder)
    monkeypatch.setattr(attempts, "_at", lambda: T0.replace(tzinfo=None))
    monkeypatch.setattr(pg, "enabled", lambda: False)
    for name in ("counts", "insert", "record_held", "take"):
        monkeypatch.setattr(pg_attempts, name, lambda *a, **k: pytest.fail("Postgres"))
    attempts._known_over.clear()
    admission = _run(attempts.admit([(LOGIN, "alice")]))
    assert admission is not None
    _run(attempts.release(admission))
    _run(LOGIN.record("alice"))
    _run(LOGIN.blocked("alice"))
    _run(attempts.Attempts("signup.human", 5, 3600).allow("10.0.0.1"))
    assert recorder.sql == [
        _MAIN_COUNT,
        _MAIN_INSERT,
        _MAIN_COUNT,
        _MAIN_INSERT,
        _MAIN_INSERT,
        _MAIN_COUNT,
        _MAIN_COUNT,
        _MAIN_INSERT,
        _MAIN_COUNT,
    ]


# -- the boot's copy ------------------------------------------------------------------------


def test_the_boot_copies_before_it_serves_or_leads_workers() -> None:
    """After the storage authority's check, which the copy's tables need, and before the
    cell gate and the supervisor lease, so no request or worker reads a table not copied."""
    from tests.unit.lifespan_calls import lifespan_calls

    wanted = [
        "boot.require_storage_authority",
        "boot.copy_tables",
        "boot.start_cell_gate",
        "_leader.decide_supervisor",
    ]
    assert [c for c in lifespan_calls() if c in wanted] == wanted


def test_the_boot_copies_the_moved_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    from server import boot
    from server.core import pg_copy

    ran: list[Any] = []

    async def tables(ch: object, copies: list[pg_copy.Copy]) -> int:
        ran.append((ch, [c.name for c in copies]))
        return 0

    monkeypatch.setattr(pg_copy, "copy_at_boot", tables)
    ch = object()
    asyncio.run(boot.copy_tables(ch))
    assert ran == [(ch, ["auth_attempts", "oauth_signin_state"])]
