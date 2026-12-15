"""The memory journal's partition worker (server/memory/workers/pg_journal_partitions.py)
and its DDL (server/memory/store/pg_journal.py): the partitions 48 hours ahead, a refused
DDL left to the next pass, the partitions past the horizon dropped once what still points
into them is carried forward, and the reading each pass reports for the gauges."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from server.core import pg, settings_overrides
from server.memory.store import payload_horizon, pg_journal
from server.memory.workers import pg_journal_partitions
from server.observability import pg_pipeline
from server.settings import settings

NOW = datetime(2030, 3, 4, 5, 6, 7, tzinfo=UTC)


def test_the_partitions_run_from_the_current_hour_to_48_hours_ahead() -> None:
    hours = pg_journal.hours_ahead(NOW)
    assert hours[0] == datetime(2030, 3, 4, 5, tzinfo=UTC)
    assert hours[-1] == datetime(2030, 3, 6, 5, tzinfo=UTC)
    assert len(hours) == 49
    assert [pg_journal.partition_name(h) for h in hours[:2]] == [
        "memory_journal_2030030405",
        "memory_journal_2030030406",
    ]
    assert pg_journal.hour_of("memory_journal_2030030405") == hours[0]
    # Named by the UTC hour, whatever zone the clock reads in.
    east = NOW.astimezone(datetime.fromisoformat("2030-01-01T00:00+09:00").tzinfo)
    assert pg_journal.hours_ahead(east) == hours


def test_a_partition_is_behind_once_its_hour_ended_the_horizon_ago() -> None:
    names = {
        "memory_journal_2030030402",  # ended 03:00
        "memory_journal_2030030403",  # ended 04:00, 1 h 6 min ago
        "memory_journal_2030030404",  # ended 05:00, 6 min ago
        "memory_journal_2030030405",
    }
    hour = timedelta(hours=1)
    assert pg_journal.behind(NOW, names, hour) == [
        "memory_journal_2030030402",
        "memory_journal_2030030403",
    ]
    assert pg_journal.behind(datetime(2030, 3, 4, 5, tzinfo=UTC), names, hour) == [
        "memory_journal_2030030402",
        "memory_journal_2030030403",
    ]
    assert pg_journal.behind(datetime(2030, 3, 4, 4, 59, tzinfo=UTC), names, hour) == [
        "memory_journal_2030030402"
    ]
    assert pg_journal.behind(NOW, names, 2 * hour) == ["memory_journal_2030030402"]
    assert pg_journal.behind(NOW, names, 3 * hour) == []


@pytest.mark.parametrize(
    ("configured", "interval", "expected"),
    [
        (0, 1440, 2 * 1440 + 60),  # auto: covers one failed backup
        (10, 1440, 1440 + 60),  # under the backup interval plus the margin: raised
        (5000, 1440, 5000),
    ],
)
def test_the_horizon_is_never_under_the_backup_interval_plus_the_margin(
    monkeypatch: pytest.MonkeyPatch, configured: int, interval: int, expected: int
) -> None:
    monkeypatch.setattr(settings, "pg_payload_restore_horizon_minutes", configured)
    monkeypatch.setattr(settings, "ch_backup_interval_minutes", interval)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 60.0)
    assert payload_horizon.effective_horizon_minutes() == expected


def test_the_horizon_is_never_under_the_insert_bound_plus_the_margin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "pg_payload_restore_horizon_minutes", 1)
    monkeypatch.setattr(settings, "ch_backup_interval_minutes", 1)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 3 * 3600.0 + 1)
    assert payload_horizon.effective_horizon_minutes() == 181 + 60


@pytest.mark.parametrize(("horizon_min", "kept_h"), [(780, 24), (1500, 25)])
def test_the_journal_keeps_the_horizon_and_no_less_than_a_stored_answer(
    monkeypatch: pytest.MonkeyPatch, horizon_min: int, kept_h: int
) -> None:
    """A committed request's retry reads its revisions from the journal for as long as its
    answer is stored (`idempotency.TTL`), whatever the horizon."""
    monkeypatch.setattr(pg_journal_partitions, "effective_horizon_minutes", lambda: horizon_min)
    assert pg_journal_partitions.keep() == timedelta(hours=kept_h)


def test_the_partitions_run_ahead_to_the_first_hour_missing() -> None:
    hours = pg_journal.hours_ahead(NOW)
    names = set(map(pg_journal.partition_name, hours))
    to_hour = timedelta(minutes=53, seconds=53)  # from NOW to the next hour
    assert pg_journal.ahead(NOW, names) == timedelta(hours=48) + to_hour
    names.discard(pg_journal.partition_name(hours[25]))
    assert pg_journal.ahead(NOW, names) == timedelta(hours=24) + to_hour
    # The current hour has none: commits fail now.
    assert pg_journal.ahead(NOW, names - {pg_journal.partition_name(hours[0])}) < timedelta(0)
    assert pg_journal.oldest_end(set()) is None
    assert pg_journal.oldest_end(names | {"memory_journal_2030030102"}) == datetime(
        2030, 3, 1, 3, tzinfo=UTC
    )


class _Journal:
    """The store as the pass sees it: the partitions that exist, an `add_partition` that
    refuses the hours in `refuse` once each, and a `drop_past` that keeps those a delivery
    points at (`pointed`)."""

    def __init__(
        self,
        names: set[str],
        refuse: frozenset[datetime] = frozenset(),
        pointed: frozenset[str] = frozenset(),
        refuse_drop: str = "",
    ) -> None:
        self.names = set(names)
        self.refuse = set(refuse)
        self.pointed = pointed
        self.refuse_drop = refuse_drop
        self.tried: list[datetime] = []
        self.dropping: list[list[str]] = []
        self.trimmed: list[timedelta] = []

    async def existing(self) -> pg_journal.Partitions:
        return pg_journal.Partitions(NOW, set(self.names), set(self.names))

    async def add_partition(self, hour: datetime) -> bool:
        self.tried.append(hour)
        if hour in self.refuse:
            self.refuse.discard(hour)
            return False
        self.names.add(pg_journal.partition_name(hour))
        return True

    async def drop_past(self, names: Sequence[str]) -> tuple[int, str]:
        self.dropping.append(list(names))
        dropped = 0
        for name in names:
            if name == self.refuse_drop:
                self.refuse_drop = ""
                return dropped, name
            if name not in self.pointed:
                self.names.discard(name)
                dropped += 1
        return dropped, ""

    async def trim_redactions(self, keep: timedelta) -> int:
        self.trimmed.append(keep)
        return 0


def _store(
    monkeypatch: pytest.MonkeyPatch, journal: _Journal, keep: timedelta = timedelta(hours=1)
) -> None:
    for name in ("existing", "add_partition", "drop_past", "trim_redactions"):
        monkeypatch.setattr(pg_journal, name, getattr(journal, name))
    monkeypatch.setattr(pg_journal_partitions, "keep", lambda: keep)
    monkeypatch.setattr(settings_overrides, "adopted", lambda: True)


async def test_a_pass_adds_every_missing_hour_and_drops_the_past_ones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hours = pg_journal.hours_ahead(NOW)
    old, written, last_hour = (
        "memory_journal_2030030105",  # three days old: dropped
        "memory_journal_2030030205",  # a delivery still points into it: kept
        "memory_journal_2030030404",  # ended 6 min ago: not yet behind
    )
    journal = _Journal(
        {old, written, last_hour, pg_journal.partition_name(hours[0])},
        pointed=frozenset({written}),
    )
    _store(monkeypatch, journal)
    assert await pg_journal_partitions.run_pass() == {"added": 48, "dropped": 1, "refused": 0}
    assert journal.tried == hours[1:]
    assert journal.dropping == [[old, written]]
    assert journal.trimmed == [timedelta(hours=1)]
    assert journal.names == {written, last_hour, *map(pg_journal.partition_name, hours)}
    # The next pass adds nothing and looks at the kept partition again.
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 0}
    assert journal.tried == hours[1:]
    assert journal.dropping[-1] == [written]


async def test_a_process_drops_nothing_before_it_adopted_the_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The horizon's settings are LIVE: before the overrides are adopted a pass adds the
    hours ahead and drops no partition, however old."""
    old = "memory_journal_2030030105"
    journal = _Journal({old, *map(pg_journal.partition_name, pg_journal.hours_ahead(NOW)[1:])})
    _store(monkeypatch, journal)
    monkeypatch.setattr(settings_overrides, "adopted", lambda: False)
    assert await pg_journal_partitions.run_pass() == {"added": 1, "dropped": 0, "refused": 0}
    assert journal.dropping == [] and journal.trimmed == [] and old in journal.names


async def test_a_caught_up_journal_takes_no_step(monkeypatch: pytest.MonkeyPatch) -> None:
    journal = _Journal(set(map(pg_journal.partition_name, pg_journal.hours_ahead(NOW))))
    _store(monkeypatch, journal)
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 0}
    assert journal.tried == [] and journal.dropping == []


async def test_a_refused_partition_ends_the_pass_and_the_next_pass_adds_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hours = pg_journal.hours_ahead(NOW)
    old = "memory_journal_2030030105"
    journal = _Journal(
        {old, *map(pg_journal.partition_name, hours[:40])}, refuse=frozenset({hours[42]})
    )
    _store(monkeypatch, journal)
    assert await pg_journal_partitions.run_pass() == {"added": 2, "dropped": 0, "refused": 1}
    assert journal.tried == hours[40:43]
    assert journal.dropping == []
    assert await pg_journal_partitions.run_pass() == {"added": 7, "dropped": 1, "refused": 0}
    assert journal.names == set(map(pg_journal.partition_name, hours))


@pytest.mark.parametrize("migrated", [True, False])
async def test_a_boot_adds_the_partitions_ahead_before_any_commit(
    monkeypatch: pytest.MonkeyPatch, migrated: bool
) -> None:
    """A server's boot adds what the worker would, so a replica's first commit finds its
    hour's partition whether or not any process runs the worker; nothing before the
    journal's migration."""
    journal = _Journal(set())
    _store(monkeypatch, journal)

    async def fetchval(sql: str) -> bool:
        assert "loom.memory_journal" in sql
        return migrated

    monkeypatch.setattr(pg, "fetchval", fetchval)
    await pg_journal.prepare()
    assert journal.tried == (pg_journal.hours_ahead(NOW) if migrated else [])


@pytest.mark.parametrize("hour", [0, 1])
async def test_a_boot_refuses_only_when_the_current_hour_has_no_partition(
    monkeypatch: pytest.MonkeyPatch, hour: int
) -> None:
    """A refused later hour is left to the worker; a refused current hour would fail every
    commit, so the boot raises."""
    journal = _Journal(set(), refuse=frozenset({pg_journal.hours_ahead(NOW)[hour]}))
    _store(monkeypatch, journal)

    async def fetchval(sql: str) -> bool:
        return True

    monkeypatch.setattr(pg, "fetchval", fetchval)
    if hour == 0:
        with pytest.raises(RuntimeError, match="memory_journal_2030030405"):
            await pg_journal.prepare()
    else:
        await pg_journal.prepare()
    assert len(journal.tried) == hour + 1


async def test_a_refused_drop_is_tried_again_by_the_next_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ahead = set(map(pg_journal.partition_name, pg_journal.hours_ahead(NOW)))
    old = ["memory_journal_2030030100", "memory_journal_2030030101", "memory_journal_2030030102"]
    journal = _Journal({*ahead, *old}, refuse_drop=old[1])
    _store(monkeypatch, journal)
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 1, "refused": 1}
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 2, "refused": 0}
    assert journal.dropping == [old, old[1:]]
    assert journal.names == ahead


@pytest.fixture
def reading(monkeypatch: pytest.MonkeyPatch) -> None:
    """The worker's reading, kept apart from the module's own."""
    monkeypatch.setattr(pg_pipeline, "_journal", {})


# The journal's horizon in the reading's tests: the default payload horizon.
HORIZON = timedelta(hours=49)


def _journal_reading() -> pg_pipeline.Journal:
    ((found, _),) = pg_pipeline._journal.values()
    return found


# From NOW to the hour after the 48 ahead of the current one: how far ahead a caught-up
# journal runs.
CAUGHT_UP_S = timedelta(hours=48, minutes=53, seconds=53).total_seconds()


@pytest.mark.usefixtures("reading")
async def test_each_pass_reports_how_far_ahead_and_past_the_horizon_the_partitions_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ahead = set(map(pg_journal.partition_name, pg_journal.hours_ahead(NOW)))
    # Kept by a delivery 52 h after its hour ended: 3 h past the 49 h horizon.
    kept = "memory_journal_2030030200"
    _store(monkeypatch, _Journal({*ahead, kept}, pointed=frozenset({kept})), HORIZON)
    await pg_journal_partitions.run_pass()
    found = _journal_reading()
    assert found.ahead_s == CAUGHT_UP_S
    assert found.past_horizon_s == timedelta(hours=3, minutes=6, seconds=7).total_seconds()


@pytest.mark.usefixtures("reading")
async def test_a_fresh_journal_reads_as_the_pass_s_adds_left_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pass read no partition, then added all 49: the reading counts them, so a new
    deployment does not read as short."""
    _store(monkeypatch, _Journal(set()), HORIZON)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    found = _journal_reading()
    assert found.ahead_s == CAUGHT_UP_S
    assert found.past_horizon_s is not None and found.past_horizon_s < 0


@pytest.mark.usefixtures("reading")
async def test_a_refused_add_reads_as_how_far_ahead_the_partitions_still_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No timer: with no partition added, the reading falls a second each second."""
    hours = pg_journal.hours_ahead(NOW)
    journal = _Journal(
        set(map(pg_journal.partition_name, hours[:40])), refuse=frozenset({hours[42]})
    )
    _store(monkeypatch, journal)
    assert (await pg_journal_partitions.run_pass())["refused"] == 1
    to_hour = timedelta(minutes=53, seconds=53)  # from NOW to the next hour
    assert _journal_reading().ahead_s == (timedelta(hours=41) + to_hour).total_seconds()


@pytest.mark.usefixtures("reading")
async def test_a_pass_that_fails_still_reports_what_it_read_and_added(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hours = pg_journal.hours_ahead(NOW)
    journal = _Journal(set(map(pg_journal.partition_name, hours[:40])))

    async def add_partition(hour: datetime) -> bool:
        if hour == hours[41]:
            raise PermissionError("must be owner of table memory_journal")
        return await journal.add_partition(hour)

    _store(monkeypatch, journal)
    monkeypatch.setattr(pg_journal, "add_partition", add_partition)
    with pytest.raises(PermissionError):
        await pg_journal_partitions.run_pass()
    to_hour = timedelta(minutes=53, seconds=53)
    assert _journal_reading().ahead_s == (timedelta(hours=40) + to_hour).total_seconds()


class _Conn:
    """A connection that records statements. `state` is what the state read answers (a
    dict answers by table), `pointed` whether a delivery points into the partition (a list
    answers each read in turn), `pending` the table whose detach is pending, `locked`
    whether another session holds the drop lock, and `refuse_at` raises a lock timeout on
    the statement that contains it."""

    def __init__(
        self,
        *,
        state: str | None | dict[str, str] = None,
        pointed: bool | list[bool] = False,
        pending: str | None = None,
        locked: bool = False,
        refuse_at: str = "",
    ) -> None:
        self.sql: list[str] = []
        self.args: dict[str, tuple[Any, ...]] = {}
        self.state = state
        self.pointed = pointed if isinstance(pointed, list) else [pointed] * 4
        self.pending = pending
        self.locked = locked
        self.refuse_at = refuse_at
        self.committed = 0

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        self.sql.append("BEGIN")
        yield
        self.sql.append("COMMIT")
        self.committed += 1

    async def execute(self, sql: str, *args: Any) -> str:
        self.sql.append(sql)
        self.args[sql] = args
        if self.refuse_at and self.refuse_at in sql:
            raise asyncpg.exceptions.LockNotAvailableError("canceling statement due to lock")
        return ""

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.sql.append(sql)
        if self.refuse_at and self.refuse_at in sql:
            raise asyncpg.exceptions.LockNotAvailableError("canceling statement due to lock")
        if "pg_try_advisory_lock" in sql:
            return not self.locked
        if "SELECT EXISTS" in sql:
            return self.pointed.pop(0)
        if sql == pg_journal._PENDING:
            return self.pending
        if isinstance(self.state, dict):
            return self.state[args[0].removeprefix("loom.")]
        return self.state


def _pool(monkeypatch: pytest.MonkeyPatch, conn: _Conn) -> None:
    @contextlib.asynccontextmanager
    async def connection(**_kw: Any) -> AsyncIterator[_Conn]:
        yield conn

    monkeypatch.setattr(pg, "connection", connection)
    monkeypatch.setattr(pg, "dedicated", connection)


_NAME = "memory_journal_2030030405"
_CREATE = (
    f"CREATE TABLE loom.{_NAME} (LIKE loom.memory_journal INCLUDING DEFAULTS) "
    "WITH (autovacuum_vacuum_insert_threshold = -1)"
)
_ATTACH = (
    f"ALTER TABLE loom.memory_journal ATTACH PARTITION loom.{_NAME} "
    "FOR VALUES FROM ('2030-03-04T05:00:00+00:00') TO ('2030-03-04T06:00:00+00:00')"
)
_DETACH = f"ALTER TABLE loom.memory_journal DETACH PARTITION loom.{_NAME}"


async def test_a_partition_is_created_and_attached_under_the_lock_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn()
    _pool(monkeypatch, conn)
    assert await pg_journal.add_partition(datetime(2030, 3, 4, 5, tzinfo=UTC)) is True
    assert conn.committed == 1
    assert conn.sql[1] == "SET LOCAL lock_timeout = '100ms'"
    assert conn.sql[-3:] == [_CREATE, _ATTACH, "COMMIT"]
    assert not any(word in s for s in conn.sql for word in ("DROP", "DETACH"))


async def test_a_partition_another_pass_made_is_left_as_it_is(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn(state="attached")
    _pool(monkeypatch, conn)
    assert await pg_journal.add_partition(NOW.replace(minute=0, second=0)) is True
    assert not any("CREATE TABLE" in s or "ATTACH" in s for s in conn.sql)


async def test_a_table_left_out_of_the_journal_is_attached_as_it_is(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A table of the hour's name that is not attached (an operator's detach) is no
    partition: the hour's commits would find none."""
    conn = _Conn(state="detached")
    _pool(monkeypatch, conn)
    assert await pg_journal.add_partition(datetime(2030, 3, 4, 5, tzinfo=UTC)) is True
    assert conn.sql[-2:] == [_ATTACH, "COMMIT"]
    assert _CREATE not in conn.sql
    conn = _Conn(state="pending")
    _pool(monkeypatch, conn)
    assert await pg_journal.add_partition(datetime(2030, 3, 4, 5, tzinfo=UTC)) is True
    assert conn.sql[-3:] == [f"{_DETACH} FINALIZE", _ATTACH, "COMMIT"]


@pytest.mark.parametrize("step", ["pg_advisory_xact_lock", "ATTACH PARTITION"])
async def test_a_lock_not_taken_in_time_refuses_the_partition(
    monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    conn = _Conn(refuse_at=step)
    _pool(monkeypatch, conn)
    assert await pg_journal.add_partition(NOW + timedelta(hours=1)) is False
    assert not conn.committed


_LOCK = pg_journal._LOCK_POINTING
_CARRY = pg_journal._carry_forward(_NAME)
_MARKED = pg_journal._marked(_NAME)
_POINTED = (
    "SELECT EXISTS (SELECT 1 FROM loom.memory_deliveries d "
    f"WHERE d.committed_at >= $1 AND d.committed_at < $2) OR EXISTS ({_MARKED})"
)
_FLOOR = pg_journal._raise_floor(_NAME)
_HOUR = (datetime(2030, 3, 4, 5, tzinfo=UTC), datetime(2030, 3, 4, 6, tzinfo=UTC))


async def test_a_past_partition_is_carried_forward_floored_detached_then_dropped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn(state="attached")
    _pool(monkeypatch, conn)
    assert await pg_journal.drop_past([_NAME]) == (1, "")
    assert conn.sql[0] == "SET lock_timeout = '100ms'"
    assert conn.sql[conn.sql.index(_LOCK) - 1 :] == [
        "BEGIN",
        _LOCK,
        _CARRY,
        "COMMIT",
        _POINTED,
        _FLOOR,
        f"{_DETACH} CONCURRENTLY",
        "BEGIN",
        _POINTED,
        _FLOOR,
        f"DROP TABLE loom.{_NAME}",
        "COMMIT",
    ]
    # The carry-forward and the checks read the partition's hour.
    assert conn.args[_LOCK] == conn.args[_CARRY] == _HOUR


def test_the_carry_forward_copies_the_pointed_rows_into_the_current_hour() -> None:
    """Each delivery pointing into the partition is locked in seq order by a statement of
    its own, so the copy is read on a snapshot taken after any wait for those locks; its
    row is copied from the partition's own table at the transaction's time, and the
    delivery pointed at the copy."""
    assert _LOCK == (
        "SELECT 1 FROM loom.memory_deliveries d "
        "WHERE d.committed_at >= $1 AND d.committed_at < $2 "
        "ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d"
    )
    assert _CARRY.startswith(
        "WITH owed AS (SELECT d.org, d.namespace, d.seq, d.committed_at FROM "
        "loom.memory_deliveries d WHERE d.committed_at >= $1 AND d.committed_at < $2), "
        "copied AS (INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, "
    )
    assert "SELECT j.org, j.namespace, j.seq, now(), j.user_id" in _CARRY
    assert f"FROM loom.{_NAME} j JOIN owed o" in _CARRY
    # And the marked revisions the partition alone holds.
    assert " UNION ALL SELECT j.org, j.namespace, j.seq, now(), " in _CARRY
    assert f"FROM ({_MARKED}) j ON CONFLICT DO NOTHING" in _CARRY
    assert _CARRY.endswith(
        "UPDATE loom.memory_deliveries d SET committed_at = now() FROM owed o "
        "WHERE (d.org, d.namespace, d.seq) = (o.org, o.namespace, o.seq)"
    )
    # A marked revision's newest row in the partition, unless a later hour holds a copy.
    assert _MARKED == (
        f"SELECT DISTINCT ON (j.org, j.namespace, j.seq) j.* FROM loom.{_NAME} j "
        "WHERE EXISTS (SELECT 1 FROM loom.memory_unconfirmed u "
        "WHERE (u.org, u.namespace, u.seq) = (j.org, j.namespace, j.seq)) "
        "AND NOT EXISTS (SELECT 1 FROM loom.memory_journal x "
        "WHERE (x.org, x.namespace, x.seq) = (j.org, j.namespace, j.seq) "
        "AND x.committed_at >= $2) ORDER BY j.org, j.namespace, j.seq, j.committed_at DESC"
    )
    assert _FLOOR == (
        "INSERT INTO loom.memory_journal_floor AS f (org, namespace, through_seq) "
        f"SELECT org, namespace, max(seq) FROM loom.{_NAME} GROUP BY org, namespace "
        "ON CONFLICT (org, namespace) DO UPDATE "
        "SET through_seq = GREATEST(f.through_seq, EXCLUDED.through_seq)"
    )


async def test_a_partition_a_delivery_still_points_at_after_its_carry_forward_is_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No foreign key refuses the detach: the check after the carry-forward does, and the
    next pass carries forward and checks again."""
    conn = _Conn(state="attached", pointed=True)
    _pool(monkeypatch, conn)
    assert await pg_journal.drop_past([_NAME]) == (0, "")
    assert conn.sql.index(_CARRY) < conn.sql.index(_POINTED)
    assert not any("DETACH" in s or "DROP" in s for s in conn.sql)
    assert _FLOOR not in conn.sql


async def test_a_partition_pointed_at_during_its_detach_is_attached_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn(state="attached", pointed=[False, True])
    _pool(monkeypatch, conn)
    assert await pg_journal.drop_past([_NAME]) == (0, "")
    assert conn.sql[-3:] == [_POINTED, _ATTACH, "COMMIT"]
    assert not any("DROP" in s for s in conn.sql)


async def test_a_detach_left_pending_is_finished_then_dropped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn(state="pending")
    _pool(monkeypatch, conn)
    assert await pg_journal.drop_past([_NAME]) == (1, "")
    statements = [s for s in conn.sql if not s.startswith("SELECT")]
    assert statements[1:] == [
        "BEGIN",
        f"{_DETACH} FINALIZE",
        _FLOOR,
        f"DROP TABLE loom.{_NAME}",
        "COMMIT",
    ]
    assert _CARRY not in conn.sql


async def test_a_detach_left_pending_is_finished_before_any_other_begins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Postgres refuses a second detach while one is pending, so the pending one goes
    first, ahead of an older empty partition, and none begins while it cannot finish."""
    older = "memory_journal_2030030404"
    state = {older: "attached", _NAME: "pending"}
    conn = _Conn(state=state, pending=_NAME)
    _pool(monkeypatch, conn)
    assert await pg_journal.drop_past([older, _NAME]) == (2, "")
    assert [s for s in conn.sql if "DETACH" in s] == [
        f"{_DETACH} FINALIZE",
        f"ALTER TABLE loom.memory_journal DETACH PARTITION loom.{older} CONCURRENTLY",
    ]
    # Left out of the names another pass read on an earlier clock, it still goes first.
    conn = _Conn(state=state, pending=_NAME)
    _pool(monkeypatch, conn)
    assert await pg_journal.drop_past([older]) == (2, "")
    assert f"{_DETACH} FINALIZE" in conn.sql
    # An older snapshot still open: the finish times out and ends the step.
    conn = _Conn(state=state, pending=_NAME, refuse_at="FINALIZE")
    _pool(monkeypatch, conn)
    assert await pg_journal.drop_past([older, _NAME]) == (0, _NAME)
    assert not any("CONCURRENTLY" in s or "DROP" in s for s in conn.sql)


async def test_a_refused_detach_ends_the_step(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _Conn(state="attached", refuse_at="CONCURRENTLY")
    _pool(monkeypatch, conn)
    assert await pg_journal.drop_past([_NAME, "memory_journal_2030030406"]) == (0, _NAME)
    assert not any("DROP" in s for s in conn.sql)


async def test_drops_wait_for_none_while_another_session_holds_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn(state="attached", locked=True)
    _pool(monkeypatch, conn)
    # Skipped, not refused: no lock timed out, and the other session's pass drops them.
    assert await pg_journal.drop_past([_NAME]) == (0, "")
    assert not any("DETACH" in s or "EXISTS" in s or "INSERT" in s for s in conn.sql)


async def test_the_redaction_rows_past_the_horizon_are_deleted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(sql: str, *args: Any) -> str:
        seen.append((sql, args))
        return "DELETE 3"

    monkeypatch.setattr(pg, "execute", execute)
    assert await pg_journal.trim_redactions(timedelta(hours=25)) == 3
    assert seen == [
        (
            "DELETE FROM loom.memory_redactions WHERE redacted_at < now() - $1::interval",
            (timedelta(hours=25),),
        )
    ]


@pytest.mark.parametrize(
    ("required", "checked", "steps"),
    [
        (
            False,
            False,
            [
                "ADD CONSTRAINT memory_deliveries_committed_at_set "
                "CHECK (committed_at IS NOT NULL) NOT VALID",
                "VALIDATE CONSTRAINT memory_deliveries_committed_at_set",
                "ALTER COLUMN committed_at SET NOT NULL",
                "DROP CONSTRAINT memory_deliveries_committed_at_set",
            ],
        ),
        (
            False,
            True,
            [
                "VALIDATE CONSTRAINT memory_deliveries_committed_at_set",
                "ALTER COLUMN committed_at SET NOT NULL",
                "DROP CONSTRAINT memory_deliveries_committed_at_set",
            ],
        ),
        (True, True, ["DROP CONSTRAINT memory_deliveries_committed_at_set"]),
        (True, False, []),
    ],
)
def test_a_deliverys_commit_time_becomes_required_from_where_a_boot_stopped(
    required: bool, checked: bool, steps: list[str]
) -> None:
    """A boot stopped after any step resumes at the next: a CHECK left behind is
    validated, or dropped once the column is NOT NULL, and a required column with no CHECK
    takes no step."""
    assert pg_journal.commit_time_steps(required, checked) == [
        f"ALTER TABLE loom.memory_deliveries {step}" for step in steps
    ]


async def test_a_commit_time_step_refused_past_its_tries_leaves_the_rest_to_the_next_boot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each step waits the lock timeout and is tried five times; a lock still refused
    after that is reported, not raised, and the migrations' lock is released."""
    sent: list[str] = []
    locks: list[str] = []

    class _Conn:
        async def fetchrow(self, sql: str, *args: Any) -> dict[str, bool]:
            return {"required": False, "checked": False}

        async def execute(self, sql: str, *args: Any) -> str:
            sent.append(sql)
            if sql.startswith("ALTER TABLE"):
                raise asyncpg.exceptions.LockNotAvailableError("canceling statement")
            return ""

    @contextlib.asynccontextmanager
    async def session() -> AsyncIterator[_Conn]:
        yield _Conn()

    from server.core.schema import pg_migrate

    async def lock(_conn: Any, key: int) -> None:
        locks.append("lock")

    async def unlock(_conn: Any, key: int) -> None:
        locks.append("unlock")

    async def no_wait(_: float) -> None:
        return None

    monkeypatch.setattr(pg, "migration_session", session)
    monkeypatch.setattr(pg, "sleep", no_wait)
    monkeypatch.setattr(pg_migrate, "lock", lock)
    monkeypatch.setattr(pg_migrate, "unlock", unlock)
    assert await pg_journal.require_commit_times() is False
    assert sent[0] == f"SET lock_timeout = '{pg_journal.LOCK_TIMEOUT}'"
    assert sent[1:] == [pg_journal.commit_time_steps(False, False)[0]] * 5
    assert locks == ["lock", "unlock"]
