"""Conditional writes (`if_match_sha256`) to one memory key are serialized: across processes
by a Keeper lease under the ClickHouse authority, within one process under Postgres."""

from __future__ import annotations

import asyncio
import itertools
import time
from contextlib import nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

import server.memory.store as memory_repo
from server.core import jobs
from server.core.errors import BackendUnavailableError, PreconditionFailedError
from server.memory.api.models_crud import MemorySetInput
from server.memory.app import update as update_mod
from server.memory.app import write as write_mod
from server.memory.store import key_write_lock as kl
from server.memory.store import pg_delete_checks
from server.observability import provider_health
from tests.unit.claims_fake import FakeLockTable

_IDENT = ("org", "ns", "agent", "-", "-", "proc/deploy/steps")
_ROW_ID = "33333333-3333-3333-3333-333333333333"


class FakeKeeper(FakeLockTable):
    def __init__(self, *, fail: bool = False) -> None:
        super().__init__()
        self.down = fail


def _locks(ch: FakeKeeper, monkeypatch: pytest.MonkeyPatch) -> kl.KeyWriteLocks:
    locks = kl.KeyWriteLocks(ch, wait_s=0.3)  # type: ignore[arg-type]
    monkeypatch.setattr(kl, "key_write_locks", locks)
    return locks


def _owed(key: str) -> dict[str, Any]:
    return {
        "org": "org",
        "namespace": "ns",
        "agent": "agent",
        "user_id": "-",
        "session_id": "-",
        "memory_key": key,
    }


def _claims(
    monkeypatch: pytest.MonkeyPatch, keys: list[str]
) -> tuple[list[jobs.Job], list[jobs.Job]]:
    """Under Postgres a pass claims a job of each key's owed check, one at a time, each
    leased for ten minutes: the jobs, and those the pass completed."""
    queued = [
        jobs.Job(
            org="org",
            id=uuid4(),
            kind=pg_delete_checks.KIND,
            namespace="ns",
            payload=dict(pg_delete_checks.job({**_owed(k), "checked": 7, "tombstone": 8}).payload),
            attempts=1,
            token=1,
            created_at=datetime.now(UTC),
            deadline=time.monotonic() + 600,
        )
        for k in keys
    ]
    left, completed = list(queued), []

    async def claim(kind: str, **kw: Any) -> tuple[str | None, list[jobs.Job]]:
        return ("org", [left.pop(0)]) if left else (None, [])

    async def complete(job: jobs.Job, **kw: Any) -> None:
        completed.append(job)

    monkeypatch.setattr(jobs, "claim", claim)
    monkeypatch.setattr(jobs, "complete", complete)
    return queued, completed


def test_lock_name_is_per_identity_and_key() -> None:
    assert kl.lock_name(*_IDENT) == kl.lock_name(*_IDENT)
    assert kl.lock_name(*_IDENT) != kl.lock_name("org", "ns", "agent-b", "-", "-", _IDENT[5])


async def test_writers_of_one_key_never_overlap(monkeypatch: pytest.MonkeyPatch) -> None:
    locks = _locks(FakeKeeper(), monkeypatch)
    inside: list[int] = []
    overlap = False

    async def writer() -> None:
        nonlocal overlap
        async with locks.hold(*_IDENT):
            inside.append(1)
            overlap = overlap or len(inside) > 1
            await asyncio.sleep(0.02)
            inside.pop()

    await asyncio.gather(writer(), writer(), writer())
    assert not overlap
    assert len(locks) == 0


async def test_keeper_key_is_taken_and_released(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = FakeKeeper()
    locks = _locks(ch, monkeypatch)
    async with locks.hold(*_IDENT):
        assert ch.holder(kl.lock_name(*_IDENT))
    assert ch.keys == {}


async def test_held_key_times_out_as_precondition_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = FakeKeeper()
    ch.seed(kl.lock_name(*_IDENT), "other")
    with pytest.raises(PreconditionFailedError):
        async with _locks(ch, monkeypatch).hold(*_IDENT):
            pytest.fail("entered a held lock")


async def test_stale_holder_is_taken_over(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = FakeKeeper()
    name = kl.lock_name(*_IDENT)
    ch.seed(name, "crashed", stale=True)
    async with _locks(ch, monkeypatch).hold(*_IDENT):
        assert ch.holder(name) != "crashed"
    assert name not in ch.keys


async def test_keeper_failure_refuses_the_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    notes: list[tuple[str, str]] = []
    monkeypatch.setattr(kl.degradations, "note", lambda p, e, r="": notes.append((p, e)))
    with pytest.raises(BackendUnavailableError):
        async with _locks(FakeKeeper(fail=True), monkeypatch).hold(*_IDENT):
            pytest.fail("wrote under a lock only this process held")
    assert notes == [("memory_key_lock", "keeper_unavailable")]


@pytest.mark.parametrize("body_fails", [False, True])
async def test_key_lock_health_recovers_when_the_lease_is_acquired(
    monkeypatch: pytest.MonkeyPatch, body_fails: bool
) -> None:
    monkeypatch.setattr(provider_health, "_state", {})
    ch = FakeKeeper(fail=True)
    locks = _locks(ch, monkeypatch)
    with pytest.raises(BackendUnavailableError):
        async with locks.hold(*_IDENT):
            pytest.fail("entered without a lease")
    assert provider_health.status()["providers"]["memory_key_lock"]["failing"] is True

    provider_health.record_failure("other_provider", "still unavailable")
    ch.down = False
    with pytest.raises(ValueError, match="body failed") if body_fails else nullcontext():
        async with locks.hold(*_IDENT):
            assert provider_health.status()["providers"]["memory_key_lock"]["failing"] is False
            if body_fails:
                raise ValueError("body failed")
    assert provider_health.status()["providers"]["other_provider"]["failing"] is True
    assert ch.keys == {} and len(locks) == 0


async def test_a_busy_key_does_not_clear_the_last_acquisition_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(provider_health, "_state", {})
    ch = FakeKeeper(fail=True)
    locks = _locks(ch, monkeypatch)
    with pytest.raises(BackendUnavailableError):
        async with locks.hold(*_IDENT):
            pytest.fail("entered without a lease")
    ch.down = False
    ch.seed(kl.lock_name(*_IDENT), "other")
    with pytest.raises(PreconditionFailedError):
        async with locks.hold(*_IDENT):
            pytest.fail("entered a held lock")
    assert provider_health.status()["providers"]["memory_key_lock"]["failing"] is True


async def test_racing_conditional_sets_let_one_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _locks(FakeKeeper(), monkeypatch)
    stored = {"sha": "v1"}

    async def phases(input: Any) -> str:
        if stored["sha"] != input.if_match_sha256:
            raise PreconditionFailedError("stale", current_sha256=stored["sha"])
        await asyncio.sleep(0.02)
        stored["sha"] = input.value
        return str(input.value)

    monkeypatch.setattr(write_mod, "_memory_set_phases", phases)
    results = await asyncio.gather(
        write_mod._handle_memory_set(_set_input("from-a", "v1")),
        write_mod._handle_memory_set(_set_input("from-b", "v1")),
        return_exceptions=True,
    )
    assert sorted(type(r).__name__ for r in results) == ["PreconditionFailedError", "str"]


async def test_unconditional_set_takes_no_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    locks = _locks(FakeKeeper(), monkeypatch)
    seen: list[int] = []

    async def phases(input: Any) -> str:
        seen.append(len(locks))
        return "written"

    monkeypatch.setattr(write_mod, "_memory_set_phases", phases)
    assert await write_mod._handle_memory_set(_set_input("x", "")) == "written"
    assert seen == [0]


async def test_a_pin_holds_the_keys_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    """A retirement takes the key's lock too: a pin landing beside it waits for it."""
    locks = _locks(FakeKeeper(), monkeypatch)
    seen: list[int] = []

    async def phases(input: Any) -> str:
        seen.append(len(locks))
        return "written"

    monkeypatch.setattr(write_mod, "_memory_set_phases", phases)
    assert await write_mod._handle_memory_set(_set_input("x", "", pinned=True)) == "written"
    assert seen == [1]


async def test_conditional_update_rereads_the_head_under_the_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    locks = _locks(FakeKeeper(), monkeypatch)
    stale, head = _row(version=1), _row(version=2)
    held_during_read: list[int] = []
    written: list[Any] = []

    async def get_by_id(memory_id: str, **kw: Any) -> Any:
        held_during_read.append(len(locks))
        return head

    async def write_revision(
        input: Any,
        existing: Any,
        ch: Any,
        *,
        op: str,
        pipeline: bool = False,
        files: Any = None,
        owed_ok: bool = False,
    ) -> str:
        written.append(existing)
        return "ok"

    monkeypatch.setattr(memory_repo, "get_by_id", get_by_id)
    monkeypatch.setattr(update_mod, "_write_revision", write_revision)
    conditional = SimpleNamespace(org="org", if_match_sha256="h")
    assert await update_mod._update_live_row(conditional, stale, None, op="memory.update") == "ok"
    assert held_during_read == [1] and written == [head]

    written.clear()
    plain = SimpleNamespace(org="org", if_match_sha256="")
    assert await update_mod._update_live_row(plain, stale, None, op="memory.update") == "ok"
    assert held_during_read == [1] and written == [stale]


def _set_input(value: str, if_match_sha256: str, pinned: bool = False) -> MemorySetInput:
    return MemorySetInput(
        org="org",
        namespace="ns",
        agent="agent",
        memory_key=_IDENT[5],
        value=value,
        if_match_sha256=if_match_sha256,
        pinned=pinned,
    )


def _row(*, version: int) -> Any:
    return SimpleNamespace(
        memory_id=_ROW_ID,
        namespace="ns",
        agent="agent",
        user_id="-",
        session_id="-",
        memory_key=_IDENT[5],
        version=version,
    )


async def test_a_held_lease_is_busy_and_the_body_errors_are_its_own(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = FakeKeeper()
    ch.seed("job", "other")
    locks = _locks(ch, monkeypatch)
    with pytest.raises(kl.LeaseBusy):
        async with locks.lease("job"):
            pytest.fail("entered a held lease")
    # a refusal raised inside the body is not mistaken for a busy lease
    with pytest.raises(PreconditionFailedError):
        async with locks.lease("other-job"):
            raise PreconditionFailedError("the body's own")
    assert "other-job" not in ch.keys  # released


async def test_a_hold_cancelled_after_its_insert_landed_releases_the_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class SlowReply(FakeKeeper):
        landed = asyncio.Event()

        async def execute(self, sql: str, params: Any = None, **kw: Any) -> None:
            await super().execute(sql, params, **kw)
            if sql.startswith("INSERT"):
                self.landed.set()
                await asyncio.sleep(5)

    ch = SlowReply()
    locks = _locks(ch, monkeypatch)

    async def take() -> None:
        async with locks.hold(*_IDENT):
            pytest.fail("entered before the insert answered")

    taking = asyncio.create_task(take())
    await ch.landed.wait()
    taking.cancel()
    with pytest.raises(asyncio.CancelledError):
        await taking
    assert ch.keys == {} and len(locks) == 0


async def test_a_writer_queued_in_this_process_past_its_wait_asks_no_keeper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = FakeKeeper()
    locks = kl.KeyWriteLocks(ch, wait_s=0.2)  # type: ignore[arg-type]
    entered = asyncio.Event()

    async def first() -> None:
        async with locks.hold(*_IDENT):
            entered.set()
            await asyncio.sleep(0.4)

    holding = asyncio.create_task(first())
    await entered.wait()
    sent = len(ch.sql)
    with pytest.raises(PreconditionFailedError):
        async with locks.hold(*_IDENT):
            pytest.fail("entered a held lock")
    assert len(ch.sql) == sent
    await holding


@pytest.mark.parametrize(("op", "what"), [("memory.pin", "the pin"), ("memory.set", "the write")])
async def test_a_busy_key_names_what_to_retry(
    monkeypatch: pytest.MonkeyPatch, op: str, what: str
) -> None:
    """memory.pin, or a memory.set with pinned=true: each says to retry itself."""
    from server.core.errors import PreconditionFailedError
    from server.memory.app.handlers import handle_memory_pin
    from server.memory.store import key_write_lock as kl

    handler = {"memory.pin": handle_memory_pin, "memory.set": write_mod.handle_memory_set}[op]
    _locks(FakeKeeper(), monkeypatch)

    async def phases(input: Any) -> str:
        return "written"

    monkeypatch.setattr(write_mod, "_memory_set_phases", phases)
    held = _set_input("x", "", pinned=True)
    async with kl.key_write_locks.hold("org", "ns", "agent", "-", "-", _IDENT[5]):
        with pytest.raises(PreconditionFailedError, match=f"retry {what}"):
            await handler(held)


@pytest.mark.parametrize("postgres", [False, True], ids=["clickhouse", "postgres"])
@pytest.mark.parametrize(
    ("if_match_sha256", "pinned"), [("v1", False), ("absent", False), ("", True)]
)
async def test_a_conditional_set_or_pin_takes_the_lease_under_clickhouse_alone(
    monkeypatch: pytest.MonkeyPatch, postgres: bool, if_match_sha256: str, pinned: bool
) -> None:
    """Under Postgres the commit refuses a head that moved since the read, so the write
    holds this process's lock alone and sends Keeper nothing (rolling-upgrades rule 151)."""
    ch = FakeKeeper()
    locks = _locks(ch, monkeypatch)
    monkeypatch.setattr(write_mod.pg, "enabled", lambda: postgres)
    seen: list[int] = []

    async def phases(input: Any) -> str:
        seen.append(len(locks))
        return "written"

    monkeypatch.setattr(write_mod, "_memory_set_phases", phases)
    held = _set_input("x", if_match_sha256, pinned=pinned)
    assert await write_mod._handle_memory_set(held) == "written"
    assert seen == [1]
    assert bool(ch.sql) is not postgres


async def test_under_postgres_two_replicas_hold_one_key_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Replicas share no key lock under Postgres: the commit's lock on the head orders their
    writes (`tests/integration/test_pg_authority.py`)."""
    monkeypatch.setattr(kl.pg, "enabled", lambda: True)
    ch = FakeKeeper()
    one, two = (kl.KeyWriteLocks(ch, wait_s=0.2) for _ in range(2))  # type: ignore[arg-type]
    async with one.hold(*_IDENT), two.hold(*_IDENT):
        assert len(one) == len(two) == 1
    assert ch.sql == [] and len(one) == len(two) == 0


@pytest.mark.parametrize("postgres", [False, True], ids=["clickhouse", "postgres"])
async def test_delete_version_and_its_owed_check_take_the_lease_under_clickhouse_alone(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """Under Postgres the tombstone, and a copy the check writes back, commit only over the
    head they read, so the delete and the worker running its owed check send Keeper nothing
    (rolling-upgrades rule 151)."""
    from server.memory.api.models_crud import MemoryDeleteVersionInput
    from server.memory.app import handlers
    from server.memory.workers import delete_version_check

    ch = FakeKeeper()
    locks = _locks(ch, monkeypatch)
    monkeypatch.setattr(handlers.pg, "enabled", lambda: postgres)
    seen: list[int] = []

    async def checked(input: Any, identity: Any) -> str:
        seen.append(len(locks))
        return "deleted"

    async def rerun(check: Any, **kw: Any) -> None:
        seen.append(len(locks))

    async def owed(**kw: Any) -> list[dict[str, Any]]:
        return [_owed(_IDENT[5])]

    monkeypatch.setattr(handlers, "_delete_version_locked", checked)
    monkeypatch.setattr(handlers, "rerun_delete_check", rerun)
    monkeypatch.setattr(memory_repo, "pending_delete_checks", owed)
    _claims(monkeypatch, [_IDENT[5]])
    delete = MemoryDeleteVersionInput(
        org="org", namespace="ns", agent="agent", memory_key=_IDENT[5], version=7
    )
    assert await handlers.handle_memory_delete_version(delete) == "deleted"
    assert await delete_version_check.run_pass() == 1
    assert seen == [1, 1]
    assert bool(ch.sql) is not postgres


async def test_the_owed_checks_of_one_pass_share_one_wait_for_clickhouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under Postgres, while ClickHouse lags, each check would wait out the whole budget
    under its key's lock, one after another: the pass hands every check the same deadline
    instead, here before either job's own."""
    from server.memory.app import handlers
    from server.memory.workers import delete_version_check

    _locks(FakeKeeper(), monkeypatch)
    monkeypatch.setattr(handlers.pg, "enabled", lambda: True)
    # A second passes at each reading, so a deadline read per check would differ.
    start, ticks = time.monotonic(), itertools.count()
    clock = SimpleNamespace(monotonic=lambda: start + next(ticks))
    monkeypatch.setattr(delete_version_check, "time", clock)
    deadlines: list[float] = []

    async def rerun(check: Any, *, deadline: float) -> None:
        deadlines.append(deadline)

    monkeypatch.setattr(handlers, "rerun_delete_check", rerun)
    claimed, completed = _claims(monkeypatch, ["a", "b"])
    assert await delete_version_check.run_pass() == 2
    assert len(deadlines) == 2 and deadlines[0] == deadlines[1]
    assert deadlines[0] < min(job.deadline for job in claimed) and completed == claimed


@pytest.mark.parametrize(
    ("head_version", "head_gone", "copied"),
    [(9, True, True), (5, False, False), (12, False, False), (12, True, False), (9, False, False)],
    ids=["own-tombstone", "never-committed", "newer-write", "newer-tombstone", "tied-write"],
)
async def test_under_postgres_a_delete_copies_a_row_back_only_over_its_own_tombstone(
    monkeypatch: pytest.MonkeyPatch, head_version: int, head_gone: bool, copied: bool
) -> None:
    """The copy commits only over the very head it found, and only when that head is the
    delete's tombstone (version 9 here). Any other head is the newer row itself or a write
    after it, a pin or another delete's tombstone included, which a copy would overwrite."""
    from server.memory.app import handlers

    monkeypatch.setattr(handlers.pg, "enabled", lambda: True)
    org, ns, agent, user_id, session_id, key = _IDENT
    row = SimpleNamespace(
        org=org, namespace=ns, agent=agent, user_id=user_id, session_id=session_id, memory_key=key
    )
    head = SimpleNamespace(version=head_version, tombstoned_at="then" if head_gone else None)
    over: list[list[Any]] = []

    async def get_by_key(*args: Any, **kw: Any) -> Any:
        return head

    async def insert_over(rows: Any, read: list[Any], **kw: Any) -> None:
        over.append(read)

    async def unchecked(*args: Any, **kw: Any) -> None:
        raise AssertionError("a copy committed with no head check")

    monkeypatch.setattr(memory_repo, "build_memory_version_row", lambda r, **kw: dict(kw))
    monkeypatch.setattr(memory_repo, "get_by_key", get_by_key)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", insert_over)
    monkeypatch.setattr(handlers, "insert_memory_versions", unchecked)
    monkeypatch.setattr(handlers, "get_client", lambda: None)
    await handlers._write_above(row, tombstone=9)
    assert over == ([[head]] if copied else [])
