"""The org registry a cell's processes hold (server/core/org_registry.py): the load and
its cursor, the enrollment before a read, the delta inside the cell-state read
and the acknowledgement after it, reads run one at a time, the early read, the gate's
answers in `tenancy.ensure_held`, the router's placement read, the CLI's point read,
`loom cell place` under the required registry, the acknowledgement sweep, and the marker
migration (docs/architecture/cells.md, "The org registry")."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from server.auth import tenancy
from server.auth.jwt import AuthInfo
from server.core import background, cell, election_fence, instances, org_registry, pg
from server.core.errors import (
    BackendUnavailableError,
    OrgNotFoundError,
    OrgSuspendedError,
    WrongCellError,
)
from server.core.paths import MIGRATIONS_DIR
from server.core.schema import journal, migrate
from server.operations.base import Role
from server.settings import settings
from tests.unit.clock_fake import ManualClock
from tests.unit.pg_pool_fake import FakePool

_read_row = org_registry._read_row  # conftest stubs it for every other test


def _auth(org: str, *roles: Role) -> AuthInfo:
    return AuthInfo(
        subject="alice",
        org=org,
        namespaces=("ns",),
        roles=roles or (Role.WRITER,),
        is_service_account=False,
    )


def _row(org: str, state: str, seq: int = 0, legacy: bool = False) -> dict[str, Any]:
    return {"org": org, "state": state, "legacy_name": legacy, "change_seq": seq}


class _Orgs:
    """`loom.orgs` and the registry's state row as the statements see them."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.seq = 0
        self.required = False
        self.acks: list[tuple[str, int]] = []
        # loom.cell_readers: participant -> (read_at on `clock`, orgs_seq)
        self.readers: dict[str, tuple[float, int]] = {}
        self.statements: list[str] = []  # every execute, in order
        self.transactions: list[list[str]] = []  # the executes of each transaction
        self.held: set[str] = set()  # loom.tenancy
        self.holds_reads = 0
        self.cell_reads = 0
        # Run after the max read and after each load page: a write landing between them.
        self.between_pages: list[Any] = []
        # Set to hold a read between its delta and its commit (`paused`) or before its delta.
        self.paused: asyncio.Event | None = None
        self.before_delta: asyncio.Event | None = None
        self.clock = ManualClock(t=1000.0)  # the early read's

    def write(self, org: str, state: str, legacy: bool = False) -> None:
        self.seq += 1
        self.rows[org] = _row(org, state, self.seq, legacy)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if sql == org_registry._MAX_SEQ:
            return max((r["change_seq"] for r in self.rows.values()), default=0)
        if sql == org_registry._REQUIRED:
            required = self.required
            if self.paused is not None:
                await self.paused.wait()
            return required
        if sql == tenancy._HOLDS:
            self.holds_reads += 1
            return 1 if args[0] in self.held else None
        raise AssertionError(sql)

    async def fetch(self, sql: str, after: Any, limit: int = 0) -> list[dict[str, Any]]:
        if sql == org_registry._CHANGED:
            return [{"org": o} for o, r in sorted(self.rows.items()) if r["change_seq"] > after]
        if sql == org_registry._LOAD:
            live = sorted(o for o, r in self.rows.items() if r["state"] != "deleted" and o > after)
            page = [dict(self.rows[o]) for o in live[:limit]]
            if self.between_pages:
                self.between_pages.pop(0)()
            return page
        if sql == org_registry._DELTA:
            if self.before_delta is not None:
                await self.before_delta.wait()
            changed = sorted(
                (r for r in self.rows.values() if r["change_seq"] > after),
                key=lambda r: r["change_seq"],
            )
            return [dict(r) for r in changed[:limit]]
        raise AssertionError(sql)

    async def execute(self, sql: str, *args: Any) -> str:
        self.statements.append(sql)
        if self.transactions:
            self.transactions[-1].append(sql)
        if sql in ("RESET ALL", org_registry.LOCAL_COMMIT):
            return "SET"
        if sql == org_registry._ENROLL:
            self.readers[args[0]] = (self.clock.t, 0)
            return "INSERT 0 1"
        assert sql == org_registry._ACK
        self.acks.append((args[0], args[1]))
        self.readers[args[0]] = (self.clock.t, args[1])
        return "INSERT 0 1"

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        if sql == cell.READ:
            self.cell_reads += 1
            return {
                "first": {"is_first": True, "cell": "eu-1"},
                "mode": "enforced",
                "own": {"current_fp": {"v": 1, "fields": {}}, "next_fp": None},
                "tenancy": True,
                "marked": True,
            }
        assert sql == org_registry._ROW
        found = self.rows.get(args[0])
        live = found is not None and found["state"] != "deleted"
        return {"required": self.required, "state": found["state"] if live else None}

    def seqs_acknowledged(self) -> list[int]:
        return [seq for _participant, seq in self.acks]

    def fence_waits(self, seq: int) -> bool:
        """Whether a writer's fence for `seq`, reading `loom.cell_readers` now, waits for a
        reader: one acknowledged below it whose `read_at` is inside the window."""
        window = org_registry.fence_window()
        return any(s < seq and self.clock.t - at <= window for at, s in self.readers.values())


@pytest.fixture
def orgs(monkeypatch: pytest.MonkeyPatch) -> _Orgs:
    """A cell's server process that holds the registry, not loaded yet."""
    fake = _Orgs()
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(org_registry, "_holds", True)
    monkeypatch.setattr(pg, "fetchval", fake.fetchval)

    @contextlib.asynccontextmanager
    async def _transaction() -> AsyncIterator[_Orgs]:
        fake.transactions.append([])
        yield fake

    monkeypatch.setattr(pg, "transaction", _transaction)
    monkeypatch.setattr(cell, "_view", cell._View())
    monkeypatch.setattr(cell, "_now", fake.clock.monotonic)
    monkeypatch.setattr(cell, "_sleep", fake.clock.async_sleep)
    monkeypatch.setattr(org_registry, "_now", fake.clock.monotonic)
    return fake


async def _state(org: str) -> str | None:
    return (await org_registry.lookup(org)).state


def test_the_gate_migration_is_the_marker_file() -> None:
    marker = MIGRATIONS_DIR / f"{org_registry.GATE_MIGRATION}_org_registry_gate.sql"
    assert marker.exists()
    # It carries no statement: it only raises the build's schema version, and the runner
    # applies it as no statement (and then records it, as every file).
    assert not [line for line in marker.read_text().splitlines() if not line.startswith("--")]
    ch = MagicMock()
    migrate._apply_file(ch, marker, dry=False)
    assert journal.split_statements(marker.read_text()) == [] and not ch.mock_calls
    assert instances.schema_version() >= org_registry.GATE_MIGRATION


@pytest.mark.asyncio
async def test_the_first_read_loads_the_map_and_acknowledges_the_cursor(orgs: _Orgs) -> None:
    orgs.write("acme", "active")
    orgs.write("hold", "suspended")
    orgs.write("gone", "deleted")
    assert await cell.refresh()
    assert cell.rows_read()
    assert [await _state(o) for o in ("acme", "hold", "gone")] == ["active", "suspended", None]
    assert orgs.seqs_acknowledged() == [3]
    orgs.write("acme", "suspended")
    assert await cell.refresh()
    assert await _state("acme") == "suspended"
    # Each read acknowledges what the process applied once it has applied it.
    assert await cell.refresh()
    assert orgs.seqs_acknowledged() == [3, 4, 4]
    assert len({participant for participant, _seq in orgs.acks}) == 1


@pytest.mark.asyncio
async def test_a_pass_judges_orgs_at_its_maps_seq_and_reads_the_rows_changed_past_it(
    orgs: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails when the seq a pass judges orgs by is not its map's, or the orgs whose row
    # changed are read from another seq: an org suspended while a relink sweep passed
    # it, then active again, would not be read whole.
    monkeypatch.setattr(pg, "fetch", orgs.fetch)
    orgs.write("acme", "active")
    orgs.write("paused", "suspended")
    assert await cell.refresh()
    seq = org_registry.work_seq()
    assert seq == 2
    orgs.write("paused", "active")
    assert await org_registry.changed_since(seq, datetime(2031, 5, 1)) == ["paused"]
    assert org_registry.work_seq() == seq  # the map has not read the change yet
    assert await cell.refresh()
    assert org_registry.work_seq() == 3
    # A process that holds no map judges by no seq: every row is past it.
    monkeypatch.setattr(org_registry, "_holds", False)
    assert org_registry.work_seq() == 0


@pytest.mark.asyncio
async def test_the_load_and_the_delta_carry_the_legacy_mark(orgs: _Orgs) -> None:
    """An org host is served only for a held org outside the legacy mark; the mark comes
    with the load and every delta, and the states `lookup` answers do not change."""
    orgs.write("acme", "active")
    orgs.write("old", "active", legacy=True)
    orgs.write("hold", "suspended")
    assert not org_registry.org_host_org("acme")  # nothing loaded yet
    assert await cell.refresh()
    assert [org_registry.org_host_org(o) for o in ("acme", "old", "hold", "none")] == [
        True,
        False,
        True,
        False,
    ]
    orgs.write("acme", "active", legacy=True)
    orgs.write("old", "active")
    assert await cell.refresh()
    assert not org_registry.org_host_org("acme") and org_registry.org_host_org("old")
    assert [await _state(o) for o in ("acme", "old", "hold")] == ["active", "active", "suspended"]
    orgs.write("old", "deleted")
    assert await cell.refresh()
    assert not org_registry.org_host_org("old")


@pytest.mark.asyncio
async def test_a_write_between_load_pages_reaches_the_map(
    orgs: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the cursor is the largest seq the pages returned: org a, read active on
    page 1, is suspended at seq 50 and z written at 51 before page 2."""
    monkeypatch.setattr(org_registry, "PAGE", 1)
    orgs.rows = {"a": _row("a", "active", 10), "z": _row("z", "active", 20)}
    orgs.seq = 49

    def _suspend_a() -> None:
        orgs.write("a", "suspended")  # seq 50
        orgs.write("z", "active")  # seq 51, returned by page 2

    orgs.between_pages = [_suspend_a]
    assert await cell.refresh()
    assert await _state("a") == "suspended"
    assert orgs.seqs_acknowledged() == [51]  # the delta's seqs, applied before the ack


@pytest.mark.asyncio
async def test_an_early_read_waits_for_the_read_in_flight(orgs: _Orgs) -> None:
    """The refresh loop's read is held after its delta while an org is suspended, then an
    early read starts. Fails when the early read runs beside it: the loop's older read
    lands last, and the map says active again."""
    orgs.write("x", "active")
    assert await cell.refresh()
    orgs.paused = asyncio.Event()
    loop_read = asyncio.create_task(cell.refresh())
    for _ in range(5):
        await asyncio.sleep(0)
    orgs.write("x", "suspended")
    early = asyncio.create_task(cell.read_again())
    for _ in range(5):
        await asyncio.sleep(0)
    assert orgs.cell_reads == 2  # the early read has not begun
    orgs.paused.set()
    await asyncio.gather(loop_read, early)
    assert orgs.cell_reads == 3
    assert await _state("x") == "suspended"
    assert orgs.seqs_acknowledged() == [1, 1, 2]


@pytest.mark.asyncio
async def test_the_cell_state_read_writes_nothing_and_the_ack_commits_locally(
    orgs: _Orgs,
) -> None:
    """The read's transaction only reads. The acknowledgement is a transaction of its own,
    committed after the local flush, so a stalled synchronous standby cannot hold it. The
    enrollment before the first read commits as every write does."""
    assert await cell.refresh()
    assert await cell.refresh()
    ack = [org_registry.LOCAL_COMMIT, org_registry._ACK]
    enroll = [org_registry._ENROLL]
    assert orgs.transactions == [enroll, ["RESET ALL"], ack, ["RESET ALL"], ack]


@pytest.mark.asyncio
async def test_a_fence_that_reads_during_the_first_read_waits_for_its_process(
    orgs: _Orgs,
) -> None:
    """A writer commits seq S while a new process's first read is between its delta and its
    acknowledgement, and its fence then reads `loom.cell_readers`. Fails when the process
    has no row until it acknowledges: the fence would not wait for it, and the process
    would serve the org's old state until its next read."""
    orgs.write("acme", "active")
    orgs.paused = asyncio.Event()
    first_read = asyncio.create_task(cell.refresh())
    for _ in range(5):
        await asyncio.sleep(0)
    orgs.write("acme", "suspended")  # seq S = 2, after the read's delta
    assert len(orgs.readers) == 1 and orgs.fence_waits(orgs.seq)
    orgs.paused.set()
    assert await first_read
    assert orgs.seqs_acknowledged() == [1]  # the read did not see S: still waited for
    orgs.paused = None
    assert await cell.refresh()
    assert [seq for _at, seq in orgs.readers.values()] == [orgs.seq]
    assert await _state("acme") == "suspended"


@pytest.mark.asyncio
async def test_a_process_whose_acknowledgement_failed_enrolls_again(
    orgs: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Acknowledgements fail for longer than a fence's window, then a write lands between a
    read's delta and its commit. Fails when only the first read enrolls: the fence finds
    the process's old row and passes it, and the process serves the org's old state."""
    orgs.write("acme", "active")
    assert await cell.refresh()
    execute = orgs.execute

    async def _read_only(sql: str, *args: Any) -> str:
        if sql == org_registry._ACK:
            raise RuntimeError("cannot execute INSERT in a read-only transaction")
        return await execute(sql, *args)

    monkeypatch.setattr(orgs, "execute", _read_only)
    orgs.clock.advance(settings.jwt_revocation_max_stale_seconds + 60)
    assert not await cell.refresh()
    monkeypatch.setattr(orgs, "execute", execute)
    orgs.clock.advance(settings.tenancy_mode_cache_s)
    orgs.paused = asyncio.Event()
    read = asyncio.create_task(cell.refresh())
    for _ in range(5):
        await asyncio.sleep(0)
    orgs.write("acme", "suspended")
    assert orgs.fence_waits(orgs.seq)
    orgs.paused.set()
    assert await read
    assert orgs.seqs_acknowledged()[-1] < orgs.seq  # the read missed the write: waited for
    orgs.paused = None
    assert await cell.refresh()
    assert await _state("acme") == "suspended" and not orgs.fence_waits(orgs.seq)


@pytest.mark.asyncio
async def test_a_slow_read_after_a_failed_acknowledgement_is_waited_for(
    orgs: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The process's row is just under the stale bound old when an acknowledgement fails,
    and the next read then waits past one refresh before its delta. Fails when that read
    skips enrolling because the row is younger than the stale bound: by the delta the row
    is outside the fence's window, and the fence passes the process."""
    orgs.write("acme", "active")
    assert await cell.refresh()
    execute = orgs.execute

    async def _read_only(sql: str, *args: Any) -> str:
        if sql == org_registry._ACK:
            raise RuntimeError("cannot execute INSERT in a read-only transaction")
        return await execute(sql, *args)

    monkeypatch.setattr(orgs, "execute", _read_only)
    orgs.clock.advance(settings.jwt_revocation_max_stale_seconds - 2)
    assert not await cell.refresh()
    monkeypatch.setattr(orgs, "execute", execute)
    orgs.before_delta = asyncio.Event()
    read = asyncio.create_task(cell.refresh())
    for _ in range(5):
        await asyncio.sleep(0)
    orgs.clock.advance(2 * settings.tenancy_mode_cache_s + 2)
    orgs.write("acme", "suspended")
    assert orgs.fence_waits(orgs.seq)
    orgs.before_delta.set()
    assert await read
    assert await _state("acme") == "suspended"


@pytest.mark.asyncio
async def test_a_failed_enrollment_fails_the_first_read(
    orgs: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A process a fence cannot see never reads: it stays gated and enrolls again."""

    async def _refused(sql: str, *_a: Any) -> str:
        if sql == org_registry._ENROLL:
            raise RuntimeError("cannot execute INSERT in a read-only transaction")
        return "SET"

    monkeypatch.setattr(orgs, "execute", _refused)
    assert not await cell.refresh()
    assert orgs.cell_reads == 0 and not org_registry._loaded


@pytest.mark.asyncio
async def test_a_failed_acknowledgement_fails_the_read(
    orgs: _Orgs, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A cell Postgres that answers reads but refuses writes: the process applies the
    fresh map but keeps the last view, so its gate closes at the stale bound counted from
    the last read a fence can see. Fails when the read stands: the gate would stay open
    while the fence's window passes this process's last acknowledgement."""
    orgs.write("acme", "active")
    assert await cell.refresh()
    acknowledged = cell._view

    async def _read_only(sql: str, *_a: Any) -> str:
        if sql == org_registry._ACK:
            raise RuntimeError("cannot execute INSERT in a read-only transaction")
        return "SET"

    monkeypatch.setattr(orgs, "execute", _read_only)
    orgs.write("acme", "suspended")
    assert not await cell.refresh()
    assert cell._view.read_at == acknowledged.read_at and cell._view.error
    assert await _state("acme") == "suspended"
    assert "acknowledgement not written" in caplog.text


@pytest.mark.asyncio
async def test_a_failed_read_keeps_the_view_and_the_map(
    orgs: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    orgs.write("acme", "active")
    assert await cell.refresh()
    view = cell._view

    async def _down(*_a: Any) -> Any:
        raise ConnectionError("postgres is down")

    fetch = orgs.fetch
    monkeypatch.setattr(orgs, "fetch", _down)
    orgs.write("acme", "suspended")
    assert not await cell.refresh()
    assert cell._view.read_at == view.read_at
    assert await _state("acme") == "active"
    # The read after a failed one enrolls, however soon it starts.
    monkeypatch.setattr(orgs, "fetch", fetch)
    orgs.statements.clear()
    assert await cell.refresh()
    assert org_registry._ENROLL in orgs.statements


@pytest.mark.asyncio
async def test_a_read_long_after_an_acknowledged_one_enrolls(orgs: _Orgs) -> None:
    """The process stops past a fence's window after an acknowledged read, then reads
    again and a write lands before that read's delta. Fails when the read skips enrolling
    because the read before it was acknowledged: the fence finds the old row outside its
    window and passes the process, which misses the write."""
    orgs.write("acme", "active")
    assert await cell.refresh()
    orgs.clock.advance(settings.jwt_revocation_max_stale_seconds + 100)
    orgs.before_delta = asyncio.Event()
    read = asyncio.create_task(cell.refresh())
    for _ in range(5):
        await asyncio.sleep(0)
    orgs.write("acme", "suspended")
    assert orgs.fence_waits(orgs.seq)
    orgs.before_delta.set()
    assert await read


@pytest.mark.asyncio
async def test_a_read_just_past_the_skip_window_enrolls(orgs: _Orgs) -> None:
    """The next read starts just past one refresh and one statement timeout after an
    acknowledgement, then stalls before its delta for the stale bound while a write lands.
    Fails when a read skips enrolling for longer: the fence finds the acknowledgement's
    row outside its window and passes the process, whose gate stays open on a map that
    misses the write."""
    orgs.write("acme", "active")
    assert await cell.refresh()
    orgs.clock.advance(org_registry.skip_window() + 1)
    orgs.before_delta = asyncio.Event()
    read = asyncio.create_task(cell.refresh())
    for _ in range(5):
        await asyncio.sleep(0)
    orgs.clock.advance(settings.jwt_revocation_max_stale_seconds)
    orgs.write("acme", "suspended")
    assert orgs.fence_waits(orgs.seq)
    orgs.before_delta.set()
    assert await read


@pytest.mark.asyncio
async def test_the_stale_bound_counts_from_the_start_of_a_read(orgs: _Orgs) -> None:
    """A read starts late in the skip window, so it skips enrolling, and stalls after its
    delta, the process stopped or its loop blocked, until a fence passed its row and the
    write landed. Fails when the view's time is taken after the read, or when the fence's
    window leaves out `skip_window`: the gate would then be open on a map that misses the
    fence's write."""
    orgs.write("acme", "active")
    assert await cell.refresh()
    orgs.clock.advance(org_registry.skip_window() - 1)
    orgs.statements.clear()
    orgs.paused = asyncio.Event()
    read = asyncio.create_task(cell.refresh())
    for _ in range(5):
        await asyncio.sleep(0)
    assert org_registry._ENROLL not in orgs.statements
    # The first moment the fence passes the acknowledgement's row.
    orgs.clock.advance(org_registry.fence_window() + 1 - (org_registry.skip_window() - 1))
    orgs.write("acme", "suspended")
    assert not orgs.fence_waits(orgs.seq)
    orgs.paused.set()
    assert await read
    assert await _state("acme") == "active"
    assert "LOOM_JWT_REVOCATION_MAX_STALE_SECONDS" in cell.gate_reason()


@pytest.mark.asyncio
async def test_a_process_that_holds_no_registry_reads_as_before(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A CLI on a cell, and every process with LOOM_CELL unset, reads no `loom.orgs` row."""
    fake = _Orgs()
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(cell, "_view", cell._View())
    monkeypatch.setattr(pg, "fetchrow_reset", fake.fetchrow)
    monkeypatch.setattr(pg, "transaction", None)
    assert await cell.refresh()
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(pg, "fetchrow", fake.fetchrow)
    assert await cell.refresh()
    assert fake.acks == []


@pytest.mark.asyncio
async def test_only_an_active_row_admits(orgs: _Orgs) -> None:
    for org, state in [("ok", "active"), ("off", "suspended"), ("new", "provisioning")]:
        orgs.write(org, state)
    orgs.write("x", "deleted")
    assert await cell.refresh()
    assert await org_registry.lookup("ok") == org_registry.RegistryAnswer("active", required=False)
    assert (await org_registry.lookup("ok")).admits
    # A state this build does not know is refused as a suspension is.
    for org, state in [("off", "suspended"), ("new", "provisioning")]:
        found = await org_registry.lookup(org)
        assert (found.state, found.suspended, found.admits) == (state, True, False)
    # Not required: an org with no row, a deleted one included, is a token claim as before.
    for org in ("x", "other"):
        assert (await org_registry.lookup(org)).admits


@pytest.mark.asyncio
async def test_a_required_registry_finds_an_org_with_no_row_missing(orgs: _Orgs) -> None:
    orgs.required = True
    orgs.write("ok", "active")
    orgs.write("gone", "active")
    assert await cell.refresh()
    orgs.write("gone", "deleted")
    assert await cell.refresh()
    assert not (await org_registry.lookup("ok")).missing
    for org in ("gone", "never"):
        assert (await org_registry.lookup(org)).missing


@pytest.mark.asyncio
async def test_early_reads_are_shared_and_at_most_one_a_window(orgs: _Orgs) -> None:
    assert await cell.refresh()
    await asyncio.gather(*(cell.read_again() for _ in range(1_000)))
    assert orgs.cell_reads == 2
    await asyncio.gather(*(cell.read_again() for _ in range(1_000)))
    assert orgs.cell_reads == 3
    # The first starts at once, the second waits out the window from the first's start.
    assert orgs.clock.sleeps == [0.0, cell.EARLY_READ_EVERY_S]


@pytest.mark.asyncio
async def test_early_reads_do_not_pile_up_behind_a_slow_read(orgs: _Orgs) -> None:
    """The loop's read stays open for several windows while a caller arrives in each.
    Fails when an early read gives up its place before it holds the lock: each window
    then queues one more read behind the slow one."""
    assert await cell.refresh()
    orgs.paused = asyncio.Event()
    loop_read = asyncio.create_task(cell.refresh())
    callers = []
    for _ in range(6):
        callers.append(asyncio.create_task(cell.read_again()))
        orgs.clock.advance(cell.EARLY_READ_EVERY_S * 1.5)
        for _ in range(5):
            await asyncio.sleep(0)
    waiting = [t for t in asyncio.all_tasks() if t.get_name() == "cell-early-read"]
    assert len(waiting) == 1
    orgs.paused.set()
    assert await asyncio.gather(loop_read, *callers) == [True] * 7
    assert orgs.cell_reads == 3  # the first, the loop's, and one early read for every caller


@pytest.mark.asyncio
async def test_a_cli_reads_the_one_row_it_needs(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _Orgs()
    fake.write("off", "suspended")
    fake.write("gone", "deleted")
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(org_registry, "_read_row", _read_row)
    monkeypatch.setattr(pg, "fetchrow", fake.fetchrow)
    assert not (await org_registry.lookup("new")).missing
    assert (await org_registry.lookup("off")).suspended
    # A deleted row reads as none, as a server process's map has none: served while the
    # registry is not required, missing once it is.
    assert await org_registry.lookup("gone") == org_registry.RegistryAnswer(None, required=False)
    fake.required = True
    assert (await org_registry.lookup("new")).missing
    assert (await org_registry.lookup("gone")).missing

    async def _down(*_a: Any) -> Any:
        raise ConnectionError("postgres is down")

    monkeypatch.setattr(pg, "fetchrow", _down)
    with pytest.raises(BackendUnavailableError, match="org registry"):
        await org_registry.lookup("new")


class _Router:
    """The router's placement read: `placed` orgs answer their cell, any other null."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.placed: dict[str, str] = {}
        self.answer: httpx.Response | None = None
        self.calls: list[httpx.Request] = []
        real = httpx.AsyncClient
        transport = httpx.MockTransport(self._answer)
        monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real(transport=transport, **kw))
        monkeypatch.setattr(settings, "cell_router_url", "https://router.test")
        monkeypatch.setattr(settings, "cell_router_token", "lcr_" + "0" * 128)

    def _answer(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        assert (request.method, request.url.path) == ("GET", "/cells/v1/cells/eu-1/placement")
        if self.answer is not None:
            return self.answer
        org = request.url.params["org"]
        return httpx.Response(200, json={"org": org, "cell": self.placed.get(org)})


@pytest.fixture
def router(monkeypatch: pytest.MonkeyPatch) -> _Router:
    return _Router(monkeypatch)


@pytest.fixture
def held_cell(orgs: _Orgs, router: _Router, monkeypatch: pytest.MonkeyPatch) -> _Orgs:
    """`orgs`, with the tenancy check holding `acme`, `off`, `home` and `gone`, a router
    placement recorded and answering that this cell places the org, and the router's
    placement read."""
    orgs.held = {"acme", "off", "home", "gone"}
    monkeypatch.setattr(tenancy, "_held", set())
    tenancy._elsewhere.clear()
    tenancy._absent.clear()
    monkeypatch.setattr(tenancy, "_place_once", AsyncMock(return_value=("eu-1", "dep-a")))
    monkeypatch.setattr(pg, "execute", AsyncMock(return_value="INSERT 0 1"))
    monkeypatch.setattr(cell, "_deployment_id", "dep-a")
    return orgs


@pytest.mark.asyncio
async def test_ensure_held_refuses_a_suspended_org_it_holds(held_cell: _Orgs) -> None:
    held_cell.write("acme", "active")
    held_cell.write("off", "suspended")
    held_cell.write("new", "provisioning")  # a state this build does not know
    assert await cell.refresh()
    await tenancy.ensure_held("acme", _auth("acme"))
    for auth in (_auth("off"), None, _auth("*"), _auth("home", Role.PLATFORM_ADMIN)):
        with pytest.raises(OrgSuspendedError) as refused:
            await tenancy.ensure_held("off", auth)
        assert (refused.value.code, refused.value.status_code) == ("ORG_SUSPENDED", 403)
    with pytest.raises(OrgSuspendedError, match="provisioning"):
        await tenancy.ensure_held("new", _auth("new"))


@pytest.mark.asyncio
async def test_a_required_registry_refuses_a_held_org_with_no_row(held_cell: _Orgs) -> None:
    held_cell.required = True
    held_cell.write("gone", "deleted")
    assert await cell.refresh()
    for auth in (_auth("gone"), None, _auth("home", Role.PLATFORM_ADMIN)):
        with pytest.raises(OrgNotFoundError) as refused:
            await tenancy.ensure_held("gone", auth)
        assert (refused.value.code, refused.value.status_code) == ("ORG_NOT_FOUND", 404)


@pytest.mark.asyncio
async def test_an_org_created_inside_the_early_read_window_serves(held_cell: _Orgs) -> None:
    """An early read for one org has just run when another org's row lands. Fails when the
    second call, inside the window, answers from the map instead of waiting for the next
    read."""
    held_cell.required = True
    held_cell.held |= {"fresh"}
    assert await cell.refresh()
    with pytest.raises(OrgNotFoundError):
        await tenancy.ensure_held("gone", _auth("gone"))  # one early read, then 404
    held_cell.write("fresh", "active")
    await tenancy.ensure_held("fresh", _auth("fresh"))
    assert held_cell.cell_reads == 3


def _pass_the_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Move `time.monotonic` LOOM_TENANCY_MODE_CACHE_S on: an org noted absent is due."""
    real_now = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_now() + settings.tenancy_mode_cache_s)


@pytest.mark.asyncio
async def test_an_org_an_early_read_found_absent_costs_one_read_a_window(
    held_cell: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when every call naming a deleted org waits for an early read of its own."""
    held_cell.required = True
    held_cell.write("gone", "deleted")
    assert await cell.refresh()
    for _ in range(3):
        with pytest.raises(OrgNotFoundError):
            await tenancy.ensure_held("gone", _auth("gone"))
    assert held_cell.cell_reads == 2  # the first, and one early read
    _pass_the_window(monkeypatch)
    with pytest.raises(OrgNotFoundError):
        await tenancy.ensure_held("gone", _auth("gone"))
    assert held_cell.cell_reads == 3


@pytest.mark.asyncio
async def test_a_failed_early_read_answers_503_not_org_not_found(
    held_cell: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An org created a moment ago may be in the read that failed: a final 404 would tell
    its caller to stop retrying."""
    held_cell.required = True
    assert await cell.refresh()

    async def _down(*_a: Any) -> Any:
        raise ConnectionError("postgres is down")

    monkeypatch.setattr(held_cell, "fetch", _down)
    with pytest.raises(BackendUnavailableError, match="org registry") as refused:
        await tenancy.ensure_held("gone", _auth("gone"))
    assert refused.value.extra["operation"] == "org_registry"


@pytest.mark.asyncio(loop_scope="function")
async def test_a_request_on_a_full_pool_stops_waiting_for_the_early_read(
    held_cell: _Orgs, monkeypatch: pytest.MonkeyPatch, pg_clock: ManualClock
) -> None:
    """The early read waits for connections as background work does. Fails when a request
    waits with it, a statement timeout per connection, instead of answering 503 within its
    own bound."""
    held_cell.required = True
    assert await cell.refresh()
    monkeypatch.setattr(settings, "pg_pool_max_size", 2)
    monkeypatch.setattr(settings, "pg_acquire_wait_ms", 250)
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 5_000)
    pool = FakePool()
    real_transaction = pg.transaction

    @contextlib.asynccontextmanager
    async def _pooled() -> AsyncIterator[_Orgs]:
        async with pg._acquire(pool), real_transaction() as conn:
            yield conn

    monkeypatch.setattr(pg, "transaction", _pooled)
    leave = asyncio.Event()

    async def _hold() -> None:
        async with pg.transaction():
            await leave.wait()

    holders = [asyncio.create_task(_hold()) for _ in range(2)]
    await asyncio.sleep(0)

    async def _call() -> None:
        pg.answer_request()
        await tenancy.ensure_held("new", _auth("new"))

    started = pg_clock()
    with pytest.raises(BackendUnavailableError, match="org registry"):
        await asyncio.create_task(_call())
    assert pg_clock() - started == pytest.approx(cell.EARLY_READ_EVERY_S + 3 * 0.25)
    [early] = [t for t in asyncio.all_tasks() if t.get_name() == "cell-early-read"]
    leave.set()
    await asyncio.gather(*holders)
    assert await early  # the read went on, and lands once a connection frees


@pytest.mark.asyncio
async def test_another_cells_org_answers_wrong_cell_under_the_required_registry(
    held_cell: _Orgs, router: _Router, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The registry holds only orgs placed on this cell: an org placed on eu-2 has no row
    here. Fails when the no-row refusal runs before the cell decides where the org is."""
    held_cell.required = True
    assert await cell.refresh()
    monkeypatch.setattr(cell, "is_first", lambda: False)
    with pytest.raises(WrongCellError):  # a principal that places none: `_refuse_unscoped`
        await tenancy.ensure_held("far", _auth("home", Role.PLATFORM_ADMIN))
    with pytest.raises(WrongCellError):
        await tenancy.ensure_held("far", _auth("*"))
    assert router.calls == []
    router.placed["far"] = "eu-2"
    for _ in range(2):  # the token's own org: the placement read's cell, read once
        with pytest.raises(WrongCellError) as refused:
            await tenancy.ensure_held("far", _auth("far"))
        assert refused.value.extra["cell"] == "eu-2"
    assert len(router.calls) == 1
    assert held_cell.cell_reads == 1  # another cell's org reads no cell state early
    tenancy._place_once.assert_not_awaited()


@pytest.mark.asyncio
async def test_requests_for_one_unregistered_org_share_one_placement_read(
    held_cell: _Orgs, router: _Router
) -> None:
    held_cell.required = True
    assert await cell.refresh()
    refused = await asyncio.gather(
        *(tenancy.ensure_held("nobody", _auth("nobody")) for _ in range(50)),
        return_exceptions=True,
    )
    assert all(isinstance(e, OrgNotFoundError) for e in refused)
    assert len(router.calls) == 1


@pytest.mark.asyncio
async def test_calls_one_after_another_for_an_unregistered_org_read_its_placement_once(
    held_cell: _Orgs, router: _Router, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when only concurrent calls share the placement read: a client retrying one
    call at a time would spend the router's placement reads for the cell."""
    held_cell.required = True
    assert await cell.refresh()
    for _ in range(5):
        with pytest.raises(OrgNotFoundError):
            await tenancy.ensure_held("nobody", _auth("nobody"))
    assert len(router.calls) == 1 and held_cell.holds_reads == 1
    _pass_the_window(monkeypatch)
    with pytest.raises(OrgNotFoundError):
        await tenancy.ensure_held("nobody", _auth("nobody"))
    assert len(router.calls) == 2


@pytest.mark.asyncio
async def test_the_placement_read_places_nothing_and_carries_the_routers_wait(
    router: _Router, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "cell", "eu-1")
    router.placed["far"] = "eu-2"
    assert await tenancy._read_placement("far") == "eu-2"
    assert await tenancy._read_placement("nowhere") is None
    assert router.calls[0].headers["authorization"] == "Bearer lcr_" + "0" * 128
    router.answer = httpx.Response(429, json={"error": "busy"}, headers={"Retry-After": "7"})
    with pytest.raises(BackendUnavailableError, match=r"\(429\)") as refused:
        await tenancy._read_placement("far")
    assert refused.value.extra["retry_after_s"] == 7
    router.answer = httpx.Response(200, text="<html>")
    with pytest.raises(BackendUnavailableError, match="not a JSON object"):
        await tenancy._read_placement("far")


@pytest.mark.asyncio
async def test_a_new_org_with_no_row_is_refused_before_it_is_placed_or_recorded(
    held_cell: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    held_cell.required = True
    held_cell.write("fresh", "active")
    assert await cell.refresh()
    with pytest.raises(OrgNotFoundError):  # placed nowhere
        await tenancy.ensure_held("nobody", _auth("nobody"))
    tenancy._place_once.assert_not_awaited()  # the placement call would place it
    await tenancy.ensure_held("fresh", _auth("fresh"))  # a row: placed as on main
    tenancy._place_once.assert_awaited_once_with("fresh")
    monkeypatch.setattr(cell, "mode", lambda: "recording")
    with pytest.raises(OrgNotFoundError):  # `_Orgs.fetchval` fails on the recording insert
        await tenancy.ensure_held("nobody", None)


@pytest.mark.asyncio
async def test_a_cross_org_caller_is_judged_by_the_org_it_acts_in(held_cell: _Orgs) -> None:
    """Only the target's row decides: a cell holds no row for an org placed elsewhere, so
    the caller's own org could be judged only on its own cell."""
    held_cell.write("acme", "active")
    held_cell.write("home", "suspended")
    assert await cell.refresh()
    await tenancy.ensure_held("acme", _auth("home", Role.PLATFORM_ADMIN))


@pytest.mark.asyncio
@pytest.mark.parametrize("home", ["suspended", None])
async def test_a_cross_org_caller_provisions_nothing_in_a_refused_home_org(
    held_cell: _Orgs, monkeypatch: pytest.MonkeyPatch, home: str | None
) -> None:
    """A platform admin of a suspended org, or of one the required registry has no row
    for, still acts in another org, and the gate writes no personal namespace in its own,
    deciding from the map: the call is judged by its target, so it waits for no read."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import gates

    provisioned: list[str] = []

    async def _provision(*, org: str, **_k: Any) -> None:
        provisioned.append(org)

    monkeypatch.setattr("server.auth.authz.check_acted_for", AsyncMock())
    monkeypatch.setattr(
        "server.auth.personal_namespace.ensure_personal_namespace_cached", _provision
    )
    monkeypatch.setattr("server.code.app.member_writes.authorize_op", AsyncMock())
    monkeypatch.setattr(gates, "admitted", AsyncMock())
    held_cell.required = True
    held_cell.write("acme", "active")
    if home is not None:
        held_cell.write("home", home)
    assert await cell.refresh()
    op = OPERATIONS_BY_NAME["memory.set"]
    target = gates.Target(org="acme", namespace="ns", named_namespace="ns", register_namespace="ns")
    admin = _auth("home", Role.PLATFORM_ADMIN)
    reads = held_cell.cell_reads
    await gates.authorize(op, admin, target, transport="http")
    assert provisioned == []
    assert held_cell.cell_reads == reads  # skipped from the map, with no early read
    held_cell.write("home", "active")
    assert await cell.refresh()
    await gates.authorize(op, admin, target, transport="http")
    assert provisioned == ["home"]


@pytest.mark.asyncio
async def test_with_loom_cell_unset_the_registry_is_never_asked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Off a cell the registry is asked only where the deployment's own directory suspends
    orgs: no router under the ClickHouse authority with auth on (test_org_suspension.py)."""
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    monkeypatch.setattr(org_registry, "lookup", AsyncMock(side_effect=AssertionError("asked")))
    await tenancy.ensure_held("acme", _auth("acme"))
    await tenancy.ensure_held("acme", None)


@pytest.mark.asyncio
async def test_cell_place_refuses_every_org_while_the_registry_is_required(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.cli import cell_place

    class _Conn:
        required = False

        async def fetchval(self, sql: str, *_a: Any) -> Any:
            if sql == org_registry._REQUIRED:
                return self.required
            assert "loom.authority" in sql
            return "dep-a"

        async def fetchrow(self, sql: str, *_a: Any) -> Any:
            return None

    monkeypatch.setattr(cell, "read_state_if_present", AsyncMock(return_value=("enforced", "eu-1")))
    conn = _Conn()
    with pytest.raises(cell_place.PlacementRefused, match="no local cell fingerprint"):
        await cell_place._identity(conn, "eu-1")  # not required: the checks of main
    conn.required = True
    with pytest.raises(cell_place.PlacementRefused, match="registry is required"):
        await cell_place._identity(conn, "eu-1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("org", "answer", "refusal"),
    [
        ("off", org_registry.RegistryAnswer("suspended", required=False), "is suspended"),
        ("held", org_registry.RegistryAnswer(None, required=True), "has no row"),
        ("new", org_registry.RegistryAnswer(None, required=True), "has no row"),
    ],
)
async def test_a_cli_declaring_an_org_the_registry_refuses_is_refused_and_places_nothing(
    monkeypatch: pytest.MonkeyPatch, org: str, answer: org_registry.RegistryAnswer, refusal: str
) -> None:
    """`check_orgs` answers the registry's refusal as its own: for an org this cell holds,
    and for a new one a first cell in `recording` would record. Fails when the refusal
    escapes as the server error it is, or when anything is recorded or placed first."""
    from server.cli import _ch
    from server.core import pg_profile

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "cell_router_token", "")
    monkeypatch.setattr(pg_profile, "deployment_id", AsyncMock(return_value="dep-a"))
    monkeypatch.setattr(cell, "refresh", AsyncMock(return_value=True))
    monkeypatch.setattr(cell, "cli_gate_reason", lambda: "")
    monkeypatch.setattr(cell, "mode", lambda: "recording")
    monkeypatch.setattr(tenancy, "_held", set())
    tenancy._elsewhere.clear()
    tenancy._absent.clear()
    monkeypatch.setattr(tenancy, "_place_once", AsyncMock(side_effect=AssertionError("placed")))
    monkeypatch.setattr(org_registry, "_read_row", AsyncMock(return_value=answer))
    reads: list[str] = []

    async def _fetchval(sql: str, *args: Any) -> Any:
        reads.append(sql)
        assert sql == tenancy._HOLDS, "recorded"
        return 1 if args[0] == "held" else None

    monkeypatch.setattr(pg, "fetchval", _fetchval)
    monkeypatch.setattr(pg, "execute", AsyncMock(side_effect=AssertionError("written")))
    with pytest.raises(_ch.OrgNotHeld, match=f"^refusing: .*{refusal}"):
        await _ch.check_orgs([org])
    assert reads == ([] if answer.suspended else [tenancy._HOLDS])


@pytest.mark.asyncio
async def test_the_registry_replica_places_no_org_and_carries_no_org_trigger() -> None:
    """A registry row shows no data of the org on this cell: a deleted or suspended org
    has one too. Attach's scan, and the org triggers, leave the table alone."""
    from server.cli import cell_scan
    from server.core import cell_triggers

    class _Catalog:
        async def fetch(self, sql: str) -> list[dict[str, Any]]:
            assert sql == cell_triggers.ORG_TABLES
            return [{"relname": n, "relkind": "r"} for n in ("memory_current", "orgs")]

        async def fetchval(self, sql: str, name: str) -> bool:
            return True  # every classified table the listing leaves out has an org column

    names, refusals = await cell_scan.list_postgres(_Catalog())
    assert "loom.orgs" not in names and "loom.memory_current" in names
    assert not [r for r in refusals if "loom.orgs" in str(r)]
    rows = [{"relname": "orgs", "relkind": "r", "owned": True}]
    assert cell_triggers.planned_names(rows) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["", "eu-1"])
async def test_a_server_process_holds_the_registry_only_on_a_cell(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    from server import boot
    from server.core import cell_router

    monkeypatch.setattr(settings, "cell", name)
    monkeypatch.setattr(cell, "_awaiting_first_read", False)
    monkeypatch.setattr(cell, "gated_by_state", lambda: True)
    monkeypatch.setattr(cell, "refresh", AsyncMock(return_value=True))
    monkeypatch.setattr(cell, "start_refresh_loop", lambda: None)
    monkeypatch.setattr(cell_router, "start_reader", lambda: None)
    monkeypatch.setattr(boot, "_require_cell_scim_settings", lambda: None)
    await boot.start_cell_gate()
    assert org_registry.holds() is bool(name)


@pytest.mark.asyncio
async def test_the_workers_child_of_a_cell_holds_the_registry_before_its_first_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server import boot

    async def _refresh() -> bool:
        assert org_registry.holds()  # so the first read loads the map
        return True

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(cell, "_deployment_id", "dep-a")
    monkeypatch.setattr(cell, "refresh", _refresh)
    monkeypatch.setattr(cell, "start_refresh_loop", lambda: None)
    monkeypatch.setattr(boot, "_require_cell_scim_settings", lambda: None)
    await boot.start_cell_state()
    assert org_registry.holds()


class _Keeper:
    """ClickHouse for a heartbeat: the beat's insert, the live read and the sweeps."""

    def __init__(self, *, up: bool) -> None:
        self.up = up
        self.swept: list[str] = []

    async def insert(self, table: str, rows: list[Any]) -> None:
        if not self.up:
            raise ConnectionError("keeper")

    async def query_all(self, *_a: Any, **_k: Any) -> list[Any]:
        return []

    async def execute(self, sql: str) -> None:
        self.swept.append(sql.split()[2])


@pytest.mark.asyncio
@pytest.mark.parametrize("clickhouse_up", [True, False])
@pytest.mark.parametrize("holds", [False, True])
async def test_the_leader_sweeps_reader_rows_on_a_cell_whatever_clickhouse_does(
    monkeypatch: pytest.MonkeyPatch, holds: bool, clickhouse_up: bool
) -> None:
    """A failed Postgres sweep leaves the ClickHouse sweeps alone, and a failed ClickHouse
    beat leaves the Postgres sweep to run; a failed sweep waits for the next window."""
    swept: list[str] = []
    fences: list[tuple[Any, ...]] = []

    class _Down:
        async def fetchval(self, sql: str, *args: Any) -> bool:
            swept.append("fence")
            fences.append(args)
            return True

        async def execute(self, sql: str) -> str:
            swept.append(sql)
            if sql == org_registry._SWEEP_READERS:
                raise ConnectionError("postgres is down")
            return "SET"

    @contextlib.asynccontextmanager
    async def _transaction() -> AsyncIterator[_Down]:
        yield _Down()

    monkeypatch.setattr(org_registry, "_holds", holds)
    monkeypatch.setattr(pg, "transaction", _transaction)
    monkeypatch.setattr(instances.deployment_config, "check", AsyncMock())
    monkeypatch.setattr(instances.deployment_config, "publish", AsyncMock())
    instances._reset_for_tests()
    keeper = _Keeper(up=clickhouse_up)
    await instances.tick(keeper, term=election_fence.Term(7))
    assert await background.drain_task_sets(timeout_s=1)
    # Fenced by the beat's term first; the delete commits without waiting for a synchronous
    # standby.
    sweep = ["fence", org_registry.LOCAL_COMMIT, org_registry._SWEEP_READERS]
    assert swept == (sweep if holds else [])
    assert fences == ([(False, 7)] if holds else [])
    assert keeper.swept == (["loom.instances", "loom.cell_heartbeats"] if clickhouse_up else [])
    await instances.tick(keeper, term=election_fence.Term(7))
    await instances.tick(keeper, term=None)
    assert await background.drain_task_sets(timeout_s=1)
    assert len(swept) == (3 if holds else 0)


@pytest.mark.asyncio
async def test_a_reader_sweep_whose_term_has_ended_deletes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The deferred sweep carries the token of the beat that decided to sweep, read when
    the beat started: once a later term has taken the election's row, its fence matches
    nothing and it rolls back before the delete."""
    sent: list[Any] = []

    class _Taken:
        async def fetchval(self, sql: str, *args: Any) -> bool:
            sent.append(args)
            return False

        async def execute(self, sql: str) -> str:
            sent.append(sql)
            return "DELETE 1"

    @contextlib.asynccontextmanager
    async def _transaction() -> AsyncIterator[_Taken]:
        yield _Taken()

    monkeypatch.setattr(org_registry, "_holds", True)
    monkeypatch.setattr(pg, "transaction", _transaction)
    monkeypatch.setattr(instances.deployment_config, "check", AsyncMock())
    monkeypatch.setattr(instances.deployment_config, "publish", AsyncMock())
    instances._reset_for_tests()
    await instances.tick(_Keeper(up=True), term=election_fence.Term(41))
    assert await background.drain_task_sets(timeout_s=1)
    assert sent == [(False, 41)]


@pytest.mark.asyncio
async def test_a_stalled_sweep_never_holds_the_beat(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the tick awaits the delete: a Postgres that does not answer would age the
    leader's heartbeat past liveness."""
    stalled = asyncio.Event()

    @contextlib.asynccontextmanager
    async def _transaction() -> AsyncIterator[Any]:
        await stalled.wait()
        yield AsyncMock()

    monkeypatch.setattr(org_registry, "_holds", True)
    monkeypatch.setattr(pg, "transaction", _transaction)
    monkeypatch.setattr(instances.deployment_config, "check", AsyncMock())
    monkeypatch.setattr(instances.deployment_config, "publish", AsyncMock())
    instances._reset_for_tests()
    await asyncio.wait_for(instances.tick(_Keeper(up=True), term=election_fence.Term(7)), timeout=1)
    stalled.set()
    assert await background.drain_task_sets(timeout_s=1)


_REFUSED = [
    pytest.param(OrgSuspendedError("beta", "suspended"), "ORG_SUSPENDED", id="suspended"),
    pytest.param(OrgNotFoundError("beta"), "ORG_NOT_FOUND", id="no-row"),
]


@pytest.mark.parametrize(("error", "code"), _REFUSED)
def test_over_mcp_a_refused_org_is_a_tool_error_in_its_batch(
    monkeypatch: pytest.MonkeyPatch, error: Exception, code: str
) -> None:
    """Through the endpoint, so the pre-dispatch namespace screen runs too: the refusal is
    a tool error and the batch's other answers arrive. Fails when it escapes as a bare HTTP
    error with no JSON-RPC frame."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.auth.jwt import mint_token
    from server.transport import mcp as mcp_mod

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(settings, "identity_provider", "")
    monkeypatch.setattr(settings, "mcp_auth_mode", "required")
    monkeypatch.setattr(settings, "oauth_enabled", False)
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(cell, "gate_reason", lambda: "")
    monkeypatch.setattr(tenancy, "ensure_held", AsyncMock(side_effect=error))
    app = FastAPI()
    mcp_mod.attach(app)
    client = TestClient(app, raise_server_exceptions=False)
    token = mint_token(
        subject="alice@beta", org="beta", namespaces=["ns"], roles=["writer"], ttl_seconds=300
    )
    call = {"name": "loom_memory_get", "arguments": {"namespace": "ns", "memory_key": "k"}}
    batch = [
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": call},
        {"jsonrpc": "2.0", "id": 2, "method": "ping"},
    ]
    r = client.post("/mcp", json=batch, headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200, r.text
    frames = {f["id"]: f for f in r.json()}
    assert frames[1]["result"]["isError"] is True
    assert frames[1]["result"]["structuredContent"]["code"] == code
    assert "error" not in frames[2]


@pytest.mark.parametrize(("error", "code"), _REFUSED)
def test_over_mcp_the_own_org_check_counts_a_registry_refusal_as_the_callers(
    monkeypatch: pytest.MonkeyPatch, error: Exception, code: str
) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "acted_for_and_held", AsyncMock(side_effect=error))
    faults: list[bool] = []
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda *_a, server_fault=False, **_k: faults.append(server_fault),
    )
    op = OPERATIONS_BY_NAME["memory.get"]
    answer = asyncio.run(mcp_call._another_cells_org(7, op, {"org": "beta"}, _auth("beta")))
    assert answer is not None and answer["result"]["structuredContent"]["code"] == code
    assert faults == [False]


@pytest.mark.parametrize(("error", "code"), _REFUSED)
def test_over_mcp_the_gates_registry_refusal_is_a_tool_error(
    monkeypatch: pytest.MonkeyPatch, error: Exception, code: str
) -> None:
    """The gate's own check (`gates.authorize`), reached by a call acting in another org."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    monkeypatch.setattr(mcp_call.gates, "authorize", AsyncMock(side_effect=error))
    refusals: list[dict[str, Any]] = []
    monkeypatch.setattr(mcp_call, "_emit_refused", lambda *_a, **k: refusals.append(k))
    op = OPERATIONS_BY_NAME["memory.get"]
    obj = op.input_model.model_validate(
        {"org": "beta", "namespace": "ns", "agent": "a", "memory_key": "k"}
    )
    answer = asyncio.run(mcp_call._authorize_call(7, op, obj, {}, _auth("beta"), "req-1"))
    assert isinstance(answer, dict) and answer["id"] == 7
    assert answer["result"]["structuredContent"]["code"] == code
    assert refusals == [{"error_code": code, "request_id": "req-1"}]


def _suspended_held_org(monkeypatch: pytest.MonkeyPatch) -> None:
    """A cell that holds `acme`, whose registry row is suspended."""
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "is_held", AsyncMock(return_value=True))
    monkeypatch.setattr(org_registry, "_loaded", True)
    monkeypatch.setattr(org_registry, "_orgs", {"acme": "suspended"})


def test_a_suspended_held_orgs_source_push_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.knowledge.app import source_push_routes

    _suspended_held_org(monkeypatch)
    received = AsyncMock()
    monkeypatch.setattr(source_push_routes, "receive", received)
    app = FastAPI()
    source_push_routes.attach(app)
    path = f"/hooks/knowledge/ns/{'0' * 8}-0000-0000-0000-{'0' * 12}/{'1' * 8}-0000-0000-0000-{'1' * 12}"
    r = TestClient(app).post(path, params={"org": "acme"}, content=b"{}")
    assert r.status_code == 403
    received.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_suspended_held_orgs_account_callback_stores_no_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from starlette.requests import Request

    from server.knowledge.app import connected_accounts, connection_routes

    _suspended_held_org(monkeypatch)
    monkeypatch.setattr(
        connected_accounts,
        "verified_callback_pending",
        AsyncMock(return_value=("key", {"org": "acme"})),
    )
    stored = AsyncMock()
    monkeypatch.setattr(connected_accounts, "callback", stored)
    request = Request(
        {"type": "http", "method": "GET", "query_string": b"state=s&code=c", "headers": []}
    )
    with pytest.raises(OrgSuspendedError):
        await connection_routes._callback("google", request)
    stored.assert_not_awaited()


@pytest.mark.parametrize(
    ("error", "status", "told"),
    [
        pytest.param(OrgSuspendedError("acme", "suspended"), 403, "is suspended", id="suspended"),
        pytest.param(OrgNotFoundError("acme"), 404, "does not exist", id="no-row"),
    ],
)
def test_an_agent_claim_in_a_refused_org_is_told_so_not_to_retry(
    monkeypatch: pytest.MonkeyPatch, error: Exception, status: int, told: str
) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.identity.app import agent_claim

    monkeypatch.setattr(settings, "oauth_login_provider", "")

    async def _unthrottled(_namespace: str, _address: str, check: Any) -> Any:
        return await check()

    monkeypatch.setattr(agent_claim, "throttled", _unthrottled)
    monkeypatch.setattr(agent_claim, "_proven", AsyncMock(return_value=("acme", "hash")))
    monkeypatch.setattr(tenancy, "ensure_held", AsyncMock(side_effect=error))
    claim = AsyncMock()
    monkeypatch.setattr(agent_claim, "claim_shielded", claim)
    app = FastAPI()
    app.include_router(agent_claim.router)
    password = "a-password-long-enough-1"
    form = {"namespace": "ns", "code": "the-code", "password": password, "repeat": password}
    r = TestClient(app).post("/oauth/agent-claim", data=form)
    assert r.status_code == status
    assert told in r.text and "submit again" not in r.text
    claim.assert_not_awaited()


@pytest.fixture
def serving(orgs: _Orgs, monkeypatch: pytest.MonkeyPatch) -> _Orgs:
    """`orgs` whose cell row matches this process's configuration, so its gate opens once
    a read lands."""
    fetchrow = orgs.fetchrow

    async def _fetchrow(sql: str, *args: Any) -> Any:
        row = await fetchrow(sql, *args)
        if sql == cell.READ:
            row["own"] = {"current_fp": cell.as_value(cell.mine()), "next_fp": None}
        return row

    monkeypatch.setattr(orgs, "fetchrow", _fetchrow)
    return orgs


# The worker check: `work_refused` before a pass's pick reads, `takes_work` per item.


@pytest.mark.asyncio
async def test_takes_work_admits_only_an_active_row_in_a_holding_process(
    serving: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert not org_registry.takes_work("acme", [])  # no read landed yet
    assert org_registry.gate_shut()
    serving.write("acme", "active")
    serving.write("hold", "suspended")
    serving.write("next", "deleting")  # a state this build does not know
    assert await cell.refresh()
    assert org_registry.takes_work("acme", [])
    assert not org_registry.takes_work("hold", [])
    assert not org_registry.takes_work("next", [])
    assert not org_registry.gate_shut()  # refused for their state, the gate open
    assert org_registry.takes_work("new", [])  # no row, the registry not required yet
    assert not org_registry.takes_work("acme", None)  # the list read with the gate shut
    assert list(org_registry.taken(["acme"], None, str)) == []
    assert all(org_registry.takes_work(free, ["acme"]) for free in cell.ORG_FREE)
    serving.required = True
    assert await cell.refresh()
    assert not org_registry.takes_work("new", [])
    # Off a cell nothing is refused, but where the deployment's own directory suspends
    # orgs (test_org_suspension.py).
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_dsn", "postgresql:///loom")
    assert not org_registry.gates_locally()
    refused = await org_registry.work_refused()
    assert refused == [] and org_registry.takes_work("hold", refused)
    assert not org_registry.gate_shut()


@pytest.mark.asyncio
async def test_a_suspension_applied_after_the_list_was_read_refuses_the_next_item(
    serving: _Orgs,
) -> None:
    serving.write("acme", "active")
    assert await cell.refresh()
    refused = await org_registry.work_refused()
    assert refused == []
    serving.write("acme", "suspended")
    assert await cell.refresh()  # the refresh loop's read, mid-pass
    assert not org_registry.takes_work("acme", refused)


@pytest.mark.asyncio
async def test_a_view_older_than_the_stale_bound_refuses_every_org(serving: _Orgs) -> None:
    serving.write("acme", "active")
    assert await cell.refresh()
    serving.clock.advance(settings.jwt_revocation_max_stale_seconds + 1)
    assert not org_registry.takes_work("acme", [])
    assert org_registry.gate_shut()
    assert await org_registry.work_refused() is None
    assert await cell.refresh()
    assert org_registry.takes_work("acme", [])
    assert not org_registry.gate_shut()
    assert await org_registry.work_refused() == []


@pytest.mark.asyncio
async def test_the_views_age_counts_from_the_reads_start(serving: _Orgs) -> None:
    """A read that starts at t0 and lands 5 s later: at t0 + S + 1 the view is too old,
    although its answer arrived less than S ago."""
    serving.write("acme", "active")
    serving.paused = asyncio.Event()
    read = asyncio.create_task(cell.refresh())
    for _ in range(5):
        await asyncio.sleep(0)
    serving.clock.advance(5)
    serving.paused.set()
    assert await read
    assert org_registry.takes_work("acme", [])
    serving.clock.advance(settings.jwt_revocation_max_stale_seconds + 1 - 5)
    assert not org_registry.takes_work("acme", [])


@pytest.mark.asyncio
async def test_work_refused_lists_the_live_orgs_that_are_not_active(
    serving: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    serving.write("acme", "active")
    serving.write("gone", "deleted")
    assert await cell.refresh()
    assert await org_registry.work_refused() == []
    serving.write("zeta", "suspended")
    serving.write("beta", "deleting")
    assert await cell.refresh()
    reads = serving.cell_reads
    assert await org_registry.work_refused() == ["beta", "zeta"]
    assert serving.cell_reads == reads  # from the map, with no read
    serving.write("zeta", "active")
    serving.write("beta", "deleted")
    assert await cell.refresh()
    assert await org_registry.work_refused() == []
    # A deleted org is never listed; its leftover items are refused once required.
    serving.required = True
    assert await cell.refresh()
    assert not org_registry.takes_work("gone", []) and not org_registry.takes_work("beta", [])
    monkeypatch.setattr(settings, "cell", "")
    assert await org_registry.work_refused() == []


@pytest.mark.asyncio
async def test_a_process_that_does_not_hold_the_map_reads_the_list_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(org_registry, "_holds", False)
    sent: list[str] = []

    async def _fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        sent.append(sql)
        return [{"org": "hold"}]

    monkeypatch.setattr(pg, "fetch", _fetch)
    refused = await org_registry.work_refused()
    assert refused == ["hold"] and sent == [org_registry._REFUSED]
    assert "state <> 'deleted'" in org_registry._REFUSED
    assert not org_registry.takes_work("hold", refused)
    assert org_registry.takes_work("acme", refused)
    assert len(sent) == 1  # the item checks answer from the list

    async def _down(sql: str, *args: Any) -> list[dict[str, Any]]:
        raise ConnectionError("pg down")

    monkeypatch.setattr(pg, "fetch", _down)
    with pytest.raises(BackendUnavailableError):
        await org_registry.work_refused()


@pytest.mark.asyncio
async def test_an_item_of_an_org_with_no_row_is_warned_of_once_per_pass(
    serving: _Orgs, caplog: pytest.LogCaptureFixture
) -> None:
    serving.required = True
    assert await cell.refresh()
    org_registry.begin_pass("embedding_worker")
    with caplog.at_level("WARNING", logger=org_registry.__name__):
        assert not org_registry.takes_work("gone", [])
        assert not org_registry.takes_work("gone", [])
        org_registry.begin_pass("embedding_worker")
        assert not org_registry.takes_work("gone", [])
    warned = [r.getMessage() for r in caplog.records if "no live registry row" in r.getMessage()]
    assert len(warned) == 2 and warned[0].startswith("embedding_worker: refused an item of org")


@pytest.mark.asyncio
async def test_a_pass_run_inside_a_request_leaves_its_warnings_behind(
    serving: _Orgs, caplog: pytest.LogCaptureFixture
) -> None:
    from server.workers import pass_context

    serving.required = True
    assert await cell.refresh()
    with caplog.at_level("WARNING", logger=org_registry.__name__):
        with pass_context.ensure_pass("code_ingest"):
            assert not org_registry.takes_work("gone", [])
        assert not org_registry.takes_work("gone", [])  # warned again, by no worker
    warned = [r.getMessage() for r in caplog.records if "no live registry row" in r.getMessage()]
    assert [w.split(":")[0] for w in warned] == ["code_ingest", "-"]


@pytest.mark.asyncio
async def test_a_cleared_pass_leaves_no_worker_on_later_warnings(
    serving: _Orgs, caplog: pytest.LogCaptureFixture
) -> None:
    """`pass_context.clear` after `begin` unbinds the pass, so a later item is not
    charged to it or silenced as already warned."""
    from server.workers import pass_context

    serving.required = True
    assert await cell.refresh()
    with caplog.at_level("WARNING", logger=org_registry.__name__):
        pass_context.begin("code_ingest")
        assert not org_registry.takes_work("gone", [])
        pass_context.clear()
        assert not org_registry.takes_work("gone", [])
    warned = [r.getMessage() for r in caplog.records if "no live registry row" in r.getMessage()]
    assert [w.split(":")[0] for w in warned] == ["code_ingest", "-"]


def test_a_clickhouse_pick_binds_a_long_list_in_several_parameters() -> None:
    from server.core import ch_params

    refused = [f"org-{n:06d}" for n in range(20_000)]
    params: dict[str, Any] = {}
    term = org_registry.ch_refused_sql("org", refused, params, "xo")
    assert len(params) > 1 and term.count("NOT IN") == len(params)
    assert sorted(o for chunk in params.values() for o in chunk) == refused
    assert all(ch_params.fits(chunk) for chunk in params.values())
    assert org_registry.ch_refused_sql("org", [], params := {}, "xo") == "" and not params


@pytest.mark.asyncio
async def test_the_workers_child_judges_items_from_its_own_map(
    serving: _Orgs, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server import boot

    async def _no_point_read(*_: Any) -> list[Any]:
        raise AssertionError("a process that holds the map reads no list")

    serving.write("acme", "active")
    serving.write("hold", "suspended")
    monkeypatch.setattr(org_registry, "_holds", False)
    monkeypatch.setattr(pg, "fetch", _no_point_read)
    monkeypatch.setattr(cell, "_deployment_id", "dep-a")
    monkeypatch.setattr(cell, "start_refresh_loop", lambda: None)
    monkeypatch.setattr(boot, "_require_cell_scim_settings", lambda: None)
    await boot.start_cell_state()
    assert org_registry.takes_work("acme", ["acme"])  # the map, not the list it was given
    assert not org_registry.takes_work("hold", [])
    assert await org_registry.work_refused() == ["hold"]
