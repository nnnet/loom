"""`loom authority migrate --abort`: what it refuses, the order of its steps, a run resumed
after a stop, and the command around it."""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from server.cli import _ch, authority_migrate
from server.cli import authority_mover as mover
from server.core import authority_copy, cell_ch, pg, pg_profile
from server.core.ch import current_query_tag
from server.core.errors import BackendTimeoutError, BackendUnavailableError, OverloadedError
from server.settings import settings

# These tests answer the marker themselves (`tests/unit/conftest.py`).
pytestmark = pytest.mark.authority_copy

_RECORD = {"authority": "clickhouse", "epoch": 4, "deployment_id": "d1"}
_MIGRATING = {"authority": "migrating", "deployment_id": "d1"}
_ABORTING_RECORD = {"authority": "aborting", "deployment_id": "d1"}
_HELD = "SELECT authority, deployment_id FROM loom.authority"


class _PG:
    """A Postgres holding the copy `copy` and the record `held`; each statement but the
    reads of the copy id and of which tables exist is appended to `events`. `migrated`: its
    Loom tables exist; `tables`: which of the tables `--abort` empties exist."""

    def __init__(self, events: list[Any], copy: str | None, held: Any) -> None:
        self.events, self.copy, self.held = events, copy, held
        self.migrated = True
        self.tables = set(mover.ABORT_TABLES)
        self.locked: Any = None  # what the FOR UPDATE read finds instead, if set
        self.rebound: str | None = None  # the copy id read once the record is locked
        self.took_lock = False
        self.sessions: list[dict[str, Any]] = []  # the arguments of each dedicated session
        self.contended = False  # another session holds a table past the TRUNCATE's wait
        # The copy's row as `to_jsonb` reads it: no fence columns, as a pass of an earlier
        # build left it, unless a test sets them.
        self.row: dict[str, Any] = {"id": True, "copy_id": copy}

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if sql == mover._EXISTING:
            return [t for t in args[0] if t in self.tables]
        if "to_regclass" in sql:
            return self.migrated
        assert sql == "SELECT copy_id FROM loom.authority_mover_copy", sql
        if self.took_lock and self.rebound is not None:
            return self.rebound
        return self.copy

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        assert self.migrated, "loom.authority does not exist"
        self.events.append(("pg", sql))
        if sql == mover._COPY_ROW:
            assert args == (self.copy,)
            return {"r": self.row} if self.copy else None
        if sql.endswith(" FOR UPDATE"):
            self.took_lock = True
            if self.locked is not None:
                return self.locked
        return self.held

    @asynccontextmanager
    async def transaction(self) -> Any:
        self.events.append(("pg", "BEGIN"))
        yield
        self.events.append(("pg", "COMMIT"))

    async def execute(self, sql: str, *args: Any) -> str:
        self.events.append(("pg", sql))
        if sql.startswith("TRUNCATE "):
            named = [t.removeprefix("loom.") for t in sql.removeprefix("TRUNCATE ").split(", ")]
            if missing := [t for t in named if t not in self.tables]:
                raise asyncpg.exceptions.UndefinedTableError(
                    f'relation "loom.{missing[0]}" does not exist'
                )
        if sql == _TRUNCATE and self.contended:
            raise asyncpg.exceptions.LockNotAvailableError(
                "canceling statement due to lock timeout"
            )
        if sql == _ABORTING and self.held is not None:
            self.held = {**self.held, "authority": "aborting"}
        if sql == _DROP_RECORD and self.held is not None and self.held["authority"] == "aborting":
            self.held = None
        if sql == _DROP_ID and args == (self.copy,):
            self.copy = None
        return "OK"


class _CH:
    """A ClickHouse whose marker names `marked` (deployment, copy) pairs, read on the
    replica `r1`, and on `r2` too for `lagging` reads of a copy after its row is deleted.
    `database`: the name and engine of the current database. Each statement but the marker's
    read is appended to `events`."""

    def __init__(
        self,
        events: list[Any],
        marked: list[tuple[str, str]],
        lagging: int = 0,
        database: tuple[str, str] = ("loom", "Atomic"),
        unquorate: bool = False,
    ) -> None:
        self.events, self.marked, self.lagging = events, marked, lagging
        self.database = database
        # The marker's row is short of its quorum: a read of every replica sees it, and a
        # sequentially consistent one (`marker`'s, the wait's on one server) does not.
        # ClickHouse applies the delete once the row reaches its quorum, here at once; a
        # delete that times out first raises, as `undeleted` does.
        self.unquorate = unquorate
        self.down: Exception | None = None  # what a replica not answering the wait raises
        # What a replica that goes down once the marker's delete ran raises at the wait.
        self.drops: Exception | None = None
        self.deleted = False  # the marker's delete ran
        self.unread: Exception | None = None  # what the marker's read raises, if set
        self.unnamed: Exception | None = None  # what the Replicated database's read raises
        self.undeleted: Exception | None = None  # what the marker's delete raises, if set
        self.unchecked: Exception | None = None  # what a grant's check raises, if set
        self.denied: set[str] = set()  # the grants the mover's user lacks
        # What the marker's delete of a copy id no row holds raises, if set: a replica
        # read-only or without its Keeper session, or a profile that refuses it.
        self.unprobed: Exception | None = None
        self.deletes: list[str] = []  # the copy id of each marker delete, in order
        self.tags: set[str] = set()  # the query tag of each statement
        self.record: dict[str, Any] = dict(_RECORD)  # the authority record ClickHouse holds
        self.record_unread: Exception | None = None  # what a read of the record raises
        self.record_unwritten: Exception | None = None  # what a write of it raises
        self.record_lost = False  # a write of it acknowledged and not read back
        self.record_reread: Exception | None = None  # what a read raises once one landed
        self.hosts = dict(_NO_HOSTS)  # where Loom's user `u` may connect from

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        self.tags.add(current_query_tag())
        if "groupUniqArray" in sql:
            if self.unread:
                raise self.unread
            return {"m": [] if self.unquorate else self.marked}
        self.events.append(("ch", sql))
        if self.unnamed:
            raise self.unnamed
        assert sql == _REPLICATED, sql
        name, engine = self.database
        return {"name": name} if engine == "Replicated" else None

    async def raw_bytes(self, sql: str) -> bytes:
        self.events.append(("ch", sql))
        self.tags.add(current_query_tag())
        if self.unchecked:
            raise self.unchecked
        assert sql.startswith("CHECK GRANT "), sql
        return b"0\n" if sql.removeprefix("CHECK GRANT ") in self.denied else b"1\n"

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.tags.add(current_query_tag())
        if "FROM system.users" in sql:
            self.events.append(("ch", "read users"))
            return [{"h": "r1", "n": 1, **self.hosts}]
        self.events.append(("ch", sql, params))
        assert len(self.events) < 100, "a wait that never ends"
        if self.down:
            raise self.down
        if self.drops and self.deleted:
            raise self.drops
        seen = not (self.unquorate and "select_sequential_consistency" in sql)
        marked = seen and any(c == params["copy"] for _, c in self.marked)
        lags = self.lagging and self.deleted
        hosts = (["r1"] if marked else []) + (["r2"] if lags else [])
        self.lagging -= 1 if lags else 0
        return [{"h": h} for h in hosts]

    async def execute(self, sql: str, params: Any = None, *, settings: Any = None) -> None:
        self.events.append(("ch", sql))
        self.tags.add(current_query_tag())
        if sql == _UNMARK:
            self.deletes.append(params["copy"])
        if sql == _UNMARK and params["copy"] == "":
            if self.unprobed:
                raise self.unprobed
            return
        if sql == _LIFT:
            self.hosts = dict(_HOSTS)
            return
        if sql == _UNMARK and self.undeleted:
            raise self.undeleted
        if sql == _UNMARK:
            self.deleted = True
            self.marked = [m for m in self.marked if m[1] != params["copy"]]


def _deployment(
    monkeypatch: pytest.MonkeyPatch,
    store: _PG,
    *,
    entries: tuple[Any, ...] = (),
    topology: cell_ch.Topology | None = None,
) -> None:
    """`store` as the deployment's Postgres, and `topology` as what `read_topology` answers,
    its cluster the one configured (`LOOM_CH_CLUSTER`, '' for none): by default the cluster
    `c` listing `entries`."""
    answered = topology or cell_ch.Topology("c", 1, entries)
    monkeypatch.setattr(settings, "ch_cluster", answered.cluster)

    @asynccontextmanager
    async def connection() -> Any:
        yield store

    async def read_topology(ch: Any, *, tag: str) -> cell_ch.Topology:
        assert tag == "authority.migrate.abort"  # not filed under another command's reads
        store.events.append(("ch", _TOPOLOGY))
        return answered

    async def sleep(_s: float) -> None:
        store.events.append(("sleep",))

    async def ch_record_if_migrated(ch: Any, *, warn: bool = True) -> Any:
        if ch.record_unread:
            raise ch.record_unread
        if ch.record_reread and any(str(e[-1]).startswith("record ") for e in ch.events):
            raise ch.record_reread
        return dict(ch.record)

    async def write_ch_record(
        ch: Any, authority: str, epoch: int, deployment_id: str, *, quorum: bool = False
    ) -> None:
        # On a majority of the replicas, as `--apply`'s freeze: a read elsewhere finds it.
        assert quorum
        if ch.record_unwritten:
            raise ch.record_unwritten
        ch.events.append(("ch", f"record {authority} at {epoch} for {deployment_id}"))
        if not ch.record_lost:
            ch.record = {"authority": authority, "epoch": epoch, "deployment_id": deployment_id}

    monkeypatch.setattr(pg, "enabled", lambda: False)  # the mover refuses otherwise
    monkeypatch.setattr(pg_profile, "ch_record_if_migrated", ch_record_if_migrated)
    monkeypatch.setattr(pg_profile, "write_ch_record", write_ch_record)

    @asynccontextmanager
    async def dedicated(**kwargs: Any) -> Any:
        store.sessions.append(kwargs)
        yield store

    monkeypatch.setattr(pg, "connection", connection)
    monkeypatch.setattr(pg, "transaction", None)  # the pool's statement timeout
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(cell_ch, "read_topology", read_topology)
    monkeypatch.setattr(mover.asyncio, "sleep", sleep)


_TRUNCATE = "TRUNCATE " + ", ".join(f"loom.{t}" for t in mover.ABORT_TABLES)
_NO_LOCK_WAIT = "SET LOCAL lock_timeout = 0"
_LOCK_WAIT = "SET LOCAL lock_timeout = '5s'"
_TOPOLOGY = "read_topology"
_REPLICATED = (
    "SELECT name FROM system.databases WHERE name = currentDatabase() "
    f"AND engine = 'Replicated' SETTINGS {cell_ch.WHOLE_SETTINGS}"
)
_DELETE_GRANT = "CHECK GRANT ALTER DELETE ON loom.authority_copy"
_REMOTE_GRANT = "CHECK GRANT READ ON REMOTE"
_UNMARK = (
    f"DELETE FROM {authority_copy.MARKER} WHERE copy_id = {{copy:String}} "
    "SETTINGS lightweight_deletes_sync = 2, enable_lightweight_delete = 1"
)
_DROP_ID = "DELETE FROM loom.authority_mover_copy WHERE copy_id = $1"
_ABORTING = "UPDATE loom.authority SET authority = 'aborting'"
_DROP_RECORD = "DELETE FROM loom.authority WHERE authority = 'aborting'"
_NO_HOSTS = {c: [] for c in mover.HOST_LISTS}
_HOSTS = {**_NO_HOSTS, "host_ip": ["10.0.0.0/8"], "host_names": ["a.example"]}
_LIFT = "ALTER USER `u` HOST IP '10.0.0.0/8', NAME 'a.example'"
_FROZEN = {"authority": "migrating", "epoch": 5, "deployment_id": "d1"}
_TWO_SERVERS = (("a", 9000), ("b", 9000))
_ONE_SERVER = (
    f"SELECT DISTINCT hostName() AS h FROM {authority_copy.MARKER} "
    "WHERE copy_id = {copy:String} "
    f"SETTINGS select_sequential_consistency = 1, {cell_ch.WHOLE_SETTINGS}"
)
_EVERY_REPLICA = (
    f"SELECT DISTINCT hostName() AS h FROM clusterAllReplicas({{c:String}}, "
    f"{authority_copy.MARKER}) WHERE copy_id = {{copy:String}} {cell_ch.CLUSTER_SQL}"
)
# What `--abort` runs before it changes anything, on one server (the wait's read, then the
# marker's delete of no copy, last), then what it changes first.
_FIRST_STEPS = [
    *[_HELD, mover._COPY_ROW, _TOPOLOGY, _REPLICATED, _DELETE_GRANT, _ONE_SERVER, _UNMARK],
    *["BEGIN", _NO_LOCK_WAIT],
]


def _steps(events: list[Any]) -> list[Any]:
    return [e[1] if len(e) > 1 else e[0] for e in events]


@pytest.mark.asyncio
async def test_an_abort_empties_the_copy_before_it_unmarks_it_and_drops_its_id_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the marker goes before the copy is empty (an erasure, a redaction or an
    org deletion would skip a copy holding memory), the copy's tables go before the record
    is locked (a removal from the copy and a pass's transaction hold it first), the copy's
    id goes before every replica stopped reading the marker (a run that stopped there could
    not tell its Postgres again), or a replica still reading the marker is not waited for.
    """
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")], lagging=1)
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")
    assert _steps(events) == [
        *_FIRST_STEPS,
        _HELD + " FOR UPDATE",
        mover._COPY_ROW,  # under the record's lock: a fence `--apply` set holding it is seen
        _LOCK_WAIT,
        _TRUNCATE,
        _ABORTING,
        "COMMIT",
        _UNMARK,
        _ONE_SERVER,  # r2 still reads it
        "sleep",
        _ONE_SERVER,
        "BEGIN",
        _DROP_ID,
        _DROP_RECORD,
        "COMMIT",
    ]
    assert ch.marked == [] and store.copy is None and store.held is None
    # The delete before the emptying names no copy: the marker stays until the copy is
    # empty.
    assert ch.deletes == ["", "c1"]
    # The read before the emptying and the wait's two read the connected server (no cluster)
    # for this copy's id alone.
    reads = [e[2] for e in events if e[0] == "ch" and len(e) == 3]
    assert reads == [{"c": "", "copy": "c1"}] * 3
    # Short places with no statement timeout: the emptying waits for a removal from the copy
    # to commit.
    assert store.sessions == [{}, {}]
    # Every statement under the abort's own tag, so system.query_log files them together.
    assert ch.tags == {"authority.migrate.abort"}


def _marked_after_the_read(ch: _CH, marked: list[tuple[str, str]]) -> None:
    """`marked` is what ClickHouse marks once the abort has read the marker."""
    query_one = ch.query_one

    async def marked_since(sql: str, params: Any = None) -> Any:
        answer = await query_one(sql, params)
        if "groupUniqArray" in sql:
            ch.marked = marked
        return answer

    ch.query_one = marked_since  # type: ignore[method-assign]


@pytest.mark.asyncio
@pytest.mark.parametrize("seen", ["marked since", "short of its quorum"])
async def test_an_abort_deletes_a_marker_its_first_read_did_not_see(
    monkeypatch: pytest.MonkeyPatch, seen: str
) -> None:
    """Fails when an abort deletes the marker only if its first read saw it: a pass that
    lost its lock may mark the copy before the abort's transaction takes the record, and on
    several replicas a row short of its quorum is one the wait reads and that read does not.
    Either way the marker would outlive the copy, and the abort would wait on it on every
    run."""
    events: list[Any] = []
    _deployment(monkeypatch, _PG(events, "c1", dict(_MIGRATING)), entries=_TWO_SERVERS)
    if seen == "marked since":
        ch = _CH(events, [])
        _marked_after_the_read(ch, [("d1", "c1")])
    else:
        ch = _CH(events, [("d1", "c1")], unquorate=True)
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")
    assert _UNMARK in _steps(events)
    assert ch.marked == []


@pytest.mark.asyncio
async def test_an_abort_deletes_only_the_marker_of_the_copy_it_emptied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort deletes every marker row: a first pass on another Postgres, which
    the pass lock of this one does not hold back, may mark its own copy after the abort read
    the marker, and its erasures, redactions and org deletions would skip that copy from
    then on."""
    events: list[Any] = []
    _deployment(monkeypatch, _PG(events, "c1", dict(_MIGRATING)))
    ch = _CH(events, [("d1", "c1")])
    _marked_after_the_read(ch, [("d1", "c1"), ("d1", "c2")])
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")
    assert ch.marked == [("d1", "c2")]


_UNANSWERED: list[Exception] = [
    DatabaseError(
        "Code: 279. DB::Exception: All connection tries failed. (ALL_CONNECTION_TRIES_FAILED)"
    ),
    BackendTimeoutError("ClickHouse read statement exceeded 30 s"),
    BackendUnavailableError("ClickHouse is unavailable"),
    OverloadedError("ClickHouse is busy"),
]
_UNANSWERED_IDS = ["clickhouse", "deadline", "gone", "busy"]


@pytest.mark.asyncio
async def test_an_abort_refuses_a_delete_the_replicas_would_refuse_before_it_changes_anything(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort empties the copy before it has run the marker's delete once: a
    replica read-only or without its Keeper session answers reads, and a profile's
    constraint or `readonly` passes the grant's check, but each refuses the delete, which
    would fail after the copy emptied."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store, entries=_TWO_SERVERS)
    ch = _CH(events, [("d1", "c1")])
    ch.unprobed = DatabaseError("Code: 242. DB::Exception: Table is in readonly mode")
    with pytest.raises(
        mover.Refused,
        match=r"^ClickHouse refused or did not answer \(.*readonly mode\), and nothing was "
        "changed: .* then run --abort again$",
    ):
        await mover.abort(ch, _RECORD)
    assert "BEGIN" not in _steps(events) and _steps(events)[-1] == _UNMARK
    assert store.copy == "c1" and store.held == _MIGRATING and ch.marked == [("d1", "c1")]
    ch.unprobed = None
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")


@pytest.mark.asyncio
async def test_a_stopped_abort_run_again_against_another_deployment_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort that stopped after emptying the copy, run again with ClickHouse
    settings naming another deployment, deletes that deployment's markers of the copy (none)
    and drops the copy's id: the marker on the deployment it emptied would name no Postgres,
    and its erasures would fail closed for good."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_ABORTING_RECORD))
    _deployment(monkeypatch, store)
    ch = _CH(events, [])
    with pytest.raises(
        mover.Refused, match="^this Postgres records aborting for deployment d1: there is no"
    ):
        await mover.abort(ch, {**_RECORD, "deployment_id": "d2"})
    assert _steps(events) == [_HELD] and store.copy == "c1"
    # Against its own deployment, the run again finishes without reading the marker.
    events.clear()
    ch.unread = AssertionError("a run again after the emptying reads the marker")
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")
    assert store.copy is None and store.held is None
    assert _steps(events)[:3] == [_HELD, mover._COPY_ROW, _TOPOLOGY]


@pytest.mark.asyncio
@pytest.mark.parametrize("error", _UNANSWERED, ids=_UNANSWERED_IDS)
async def test_an_abort_refuses_when_a_replica_does_not_answer_the_wait(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """Fails when a replica the wait cannot reach, that runs the read past the client's
    deadline, or that the client finds too busy, ends the abort with the error alone, or as
    if it no longer read the marker: it may still send its erasures, redactions and org
    deletions to the copy. The replica answers the read the abort runs before it changes
    anything, and goes down once the marker's delete ran."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store, entries=_TWO_SERVERS)
    ch = _CH(events, [("d1", "c1")])
    ch.drops = error
    with pytest.raises(
        mover.Refused,
        match=r"a replica did not answer .* of c1 \(.+\): fix what the error names, or wait "
        "until ClickHouse answers, then run --abort again$",
    ):
        await mover.abort(ch, _RECORD)
    assert store.copy == "c1"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        DatabaseError("Code: 341. DB::Exception: Mutation is not finished. (UNFINISHED)"),
        BackendTimeoutError("ClickHouse write statement exceeded 60 s"),
        *_UNANSWERED[2:],
    ],
    ids=_UNANSWERED_IDS,
)
async def test_an_abort_whose_marker_delete_fails_refuses_and_finishes_when_run_again(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """Fails when a marker delete that fails (a replica down or with no Keeper session,
    which ClickHouse reports at once, a row short of its quorum past the client's deadline,
    or a pool that stays busy) ends the abort with the error alone instead of saying to run
    it again, or drops the copy's id, so a run again could not tell its Postgres."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.undeleted = error
    with pytest.raises(
        mover.Refused,
        match=r"marker of c1 was not deleted on every replica \(.+\): fix what the error "
        "names, or wait until ClickHouse answers, then run --abort again$",
    ):
        await mover.abort(ch, _RECORD)
    assert store.copy == "c1" and store.held == _ABORTING_RECORD
    assert ch.marked == [("d1", "c1")]
    ch.undeleted = None
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")
    assert store.copy is None and ch.marked == []


@pytest.mark.asyncio
async def test_an_abort_refuses_a_copy_bound_since_its_first_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort empties a copy other than the one it read first: an `--abort`
    beside it, its lock gone with its session, may have finished that copy, and a
    `--precopy` bound another, whose rows this one would empty and whose marker and id it
    would leave behind."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    store.rebound = "c2"
    _deployment(monkeypatch, store)
    with pytest.raises(
        mover.Refused,
        match="holds the pre-copy c2 now, not c1: another `loom authority migrate` ran beside "
        "this one; run --abort again$",
    ):
        await mover.abort(_CH(events, [("d1", "c1")]), _RECORD)
    assert _TRUNCATE not in _steps(events) and store.held is not None


_CLUSTER = cell_ch.Topology("c", 1, _TWO_SERVERS)
_NO_CLUSTER = cell_ch.Topology("", 0)  # LOOM_CH_CLUSTER empty


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("topology", "database", "cluster"),
    [
        (_CLUSTER, ("loom", "Atomic"), "c"),
        (_CLUSTER, ("loom", "Shared"), "c"),
        (cell_ch.Topology("c", 1), ("loomdb", "Replicated"), "loomdb"),
        (_NO_CLUSTER, ("loomdb", "Replicated"), "loomdb"),
    ],
    ids=[
        "configured cluster",
        "shared database, configured cluster",
        "replicated database",
        "replicated database, no cluster configured",
    ],
)
async def test_an_abort_on_several_replicas_waits_for_every_one(
    monkeypatch: pytest.MonkeyPatch,
    topology: cell_ch.Topology,
    database: tuple[str, str],
    cluster: str,
) -> None:
    """Fails when an abort on more than one server reads the marker on one replica alone,
    instead of through the configured cluster when it lists several servers, else the one a
    Replicated database is named after, a cluster configured or not: another that still
    holds it sends its erasures, redactions and org deletions to a copy that is gone. The
    read runs once before it changes anything too, after the checks that its user may delete
    the marker and read every replica."""
    events: list[Any] = []
    _deployment(monkeypatch, _PG(events, "c1", dict(_MIGRATING)), topology=topology)
    await mover.abort(_CH(events, [("d1", "c1")], database=database), _RECORD)
    reads = [e[1:] for e in events if e[0] == "ch" and len(e) == 3]
    assert reads == [(_EVERY_REPLICA, {"c": cluster, "copy": "c1"})] * 2
    steps = _steps(events)
    first = steps[: steps.index("BEGIN")]
    assert first[-4:] == [_DELETE_GRANT, _REMOTE_GRANT, _EVERY_REPLICA, _UNMARK]
    assert first[2:-4] == ([_TOPOLOGY] if topology.multi else [_TOPOLOGY, _REPLICATED])


@pytest.mark.asyncio
async def test_an_abort_on_a_shared_database_with_no_cluster_reads_the_connected_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort on ClickHouse Cloud's `Shared` database with no cluster
    configured reads the marker without sequential consistency, which may answer from the
    parts loaded before the delete, or through a cluster it has no name for, or asks for a
    grant to read other replicas that it does not read."""
    events: list[Any] = []
    _deployment(monkeypatch, _PG(events, "c1", dict(_MIGRATING)), topology=_NO_CLUSTER)
    ch = _CH(events, [("d1", "c1")], database=("loom", "Shared"))
    ch.denied = {"READ ON REMOTE"}
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")
    reads = [e[1:] for e in events if e[0] == "ch" and len(e) == 3]
    assert reads == [(_ONE_SERVER, {"c": "", "copy": "c1"})] * 2
    assert _REMOTE_GRANT not in _steps(events)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("database", "entries", "denied", "named"),
    [
        (
            "loom",
            (),
            {"ALTER DELETE ON loom.authority_copy"},
            "ALTER DELETE ON loom.authority_copy",
        ),
        ("loom", _TWO_SERVERS, {"READ ON REMOTE"}, "READ ON REMOTE"),
        (
            "loom",
            _TWO_SERVERS,
            {"ALTER DELETE ON loom.authority_copy", "READ ON REMOTE"},
            "ALTER DELETE ON loom.authority_copy and READ ON REMOTE",
        ),
        (
            "prod",
            (),
            {"ALTER DELETE ON loom.authority_copy"},
            "ALTER DELETE ON prod.authority_copy",
        ),
    ],
    ids=["delete", "remote", "both", "configured database"],
)
async def test_an_abort_refuses_a_user_without_its_grants_before_it_changes_anything(
    monkeypatch: pytest.MonkeyPatch,
    database: str,
    entries: tuple[Any, ...],
    denied: set[str],
    named: str,
) -> None:
    """Fails when an abort whose ClickHouse user may not delete the marker, or on several
    replicas read each of them, empties the copy first: the copy would be empty and the
    marker left on every replica, so every erasure, redaction and org deletion would fail
    until someone added the grant. It names each missing grant as the operator must grant
    it, on the configured database (the client checks the grant there), and a run again once
    they are granted finishes."""
    monkeypatch.setattr(settings, "ch_database", database)
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store, entries=entries)
    ch = _CH(events, [("d1", "c1")])
    ch.denied = set(denied)
    with pytest.raises(
        mover.Refused,
        match=rf"^the mover's ClickHouse user lacks {named}, which --abort needs, and nothing "
        "was changed: grant what it lacks and run --abort again$",
    ):
        await mover.abort(ch, _RECORD)
    assert [e for e in events if e[0] == "pg"] == [("pg", _HELD), ("pg", mover._COPY_ROW)]
    assert store.copy == "c1" and store.held == _MIGRATING and ch.marked == [("d1", "c1")]
    ch.denied = set()
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")


@pytest.mark.asyncio
async def test_an_abort_refuses_once_a_replica_reads_the_marker_past_the_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort drops the copy's id while a replica still reads the marker, waits
    for it without end, does not name the replicas that lag, or, run again once the marker
    is gone, drops the id without waiting again."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    monkeypatch.setattr(mover, "UNMARK_WAIT_S", -1.0)
    with pytest.raises(
        mover.Refused, match="^r2 still read the marker of c1 .* run --abort again$"
    ):
        await mover.abort(_CH(events, [("d1", "c1")], lagging=5), _RECORD)
    assert store.copy == "c1"
    # Run again: the marker is gone, and r2 lags still; the id waits for it.
    events.clear()
    monkeypatch.setattr(mover, "UNMARK_WAIT_S", 60.0)
    assert await mover.abort(_CH(events, [], lagging=1), _RECORD) == mover.Aborted("c1")
    assert _steps(events)[-7:] == [
        _ONE_SERVER,
        "sleep",
        _ONE_SERVER,
        "BEGIN",
        _DROP_ID,
        _DROP_RECORD,
        "COMMIT",
    ]
    assert store.copy is None and store.held is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("copy", "held", "marked", "reason"),
    [
        ("c1", _MIGRATING, [("d0", "c0")], "marks a pre-copy of deployment d0"),
        (
            "c1",
            _MIGRATING,
            [("d1", "c2")],
            "marks the pre-copy c2, and this Postgres holds c1: point LOOM_PG_DSN at the "
            "Postgres that holds it, or, if that Postgres is gone, delete its row of "
            "loom.authority_copy by its copy_id",
        ),
        (None, None, [("d1", "c2")], "marks the pre-copy c2, and this Postgres holds none"),
        ("c1", _MIGRATING, [("d1", "c8"), ("d1", "c9")], r"more than one pre-copy \(c8, c9\)"),
        ("c1", {"authority": "postgres", "deployment_id": "d1"}, [], "records postgres"),
        (None, {"authority": "postgres", "deployment_id": "d1"}, [], "records postgres"),
        ("c1", {"authority": "migrating", "deployment_id": "d2"}, [], "for deployment d2"),
    ],
)
async def test_an_abort_refuses_a_copy_it_does_not_hold_before_it_changes_anything(
    monkeypatch: pytest.MonkeyPatch, copy: Any, held: Any, marked: Any, reason: str
) -> None:
    """Fails when an abort empties a Postgres other than the copy the marker names (the
    operator meant that one, which would stay marked), one that serves as the authority
    (with or without the copy's id) or holds another deployment's copy."""
    events: list[Any] = []
    _deployment(monkeypatch, _PG(events, copy, held))
    with pytest.raises(mover.Refused, match=reason):
        await mover.abort(_CH(events, marked), _RECORD)
    assert not [e for e in events if e[1].startswith(("TRUNCATE", "DELETE"))]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("held", "marked"),
    [
        (_ABORTING_RECORD, [("d1", "c2")]),
        (_ABORTING_RECORD, [("d1", "c1"), ("d1", "c2")]),
        (_MIGRATING, [("d1", "c0"), ("d1", "c1")]),
    ],
    ids=["stopped, own deleted", "stopped, own not yet", "first run"],
)
async def test_an_abort_finishes_beside_another_copys_marker(
    monkeypatch: pytest.MonkeyPatch, held: Any, marked: list[tuple[str, str]]
) -> None:
    """Fails when an abort refuses a marker another Postgres's first pass wrote, beside its
    own copy's row or, once the copy emptied, alone: a run again of a stopped abort could
    not finish (`--precopy` and `--status` on this Postgres say to run `--abort` again), and
    the operator of two raced first passes would be told to delete a row by hand. It deletes
    its own copy's row and keeps the other."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(held))
    _deployment(monkeypatch, store)
    ch = _CH(events, list(marked))
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")
    assert store.copy is None and ch.marked == [m for m in marked if m[1] != "c1"]
    # A run again's statements too, though it reads no marker.
    assert ch.tags == {"authority.migrate.abort"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("locked", "reason"),
    [
        ({"authority": "postgres", "deployment_id": "d1"}, "records postgres"),
        ({"authority": "migrating", "deployment_id": "d2"}, "for deployment d2"),
    ],
)
async def test_an_abort_checks_the_record_again_under_its_lock(
    monkeypatch: pytest.MonkeyPatch, locked: Any, reason: str
) -> None:
    """Fails when the abort's transaction empties the copy on what it read before it locked
    the record: a switch, or another deployment's mover, may have written it in between."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    store.locked = locked
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    with pytest.raises(mover.Refused, match=reason):
        await mover.abort(ch, _RECORD)
    # Only the marker's delete of no copy, before the lock, ran.
    assert not [e for e in events if e[0] == "pg" and e[1].startswith(("TRUNCATE", "DELETE"))]
    assert ch.deletes == [""] and ch.marked == [("d1", "c1")]


def test_a_copy_refusal_names_the_marker_in_the_configured_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the refusal of a Postgres that is not the marked copy names
    `loom.authority_copy` while the client reads the marker in another database."""
    monkeypatch.setattr(settings, "ch_database", "prod")
    with pytest.raises(mover.Refused, match=r"delete its row of prod\.authority_copy by its "):
        mover._check_copy("c1", authority_copy.Marker("d1", "c2"))


def _stopping_at(execute: Any, statement: str) -> Any:
    async def stopping(sql: str, *args: Any) -> str:
        if sql == statement:
            raise RuntimeError("stopped")
        return str(await execute(sql, *args))

    return stopping


def _frozen(store: _PG) -> None:
    """The copy's row as `--apply`'s freeze leaves it: the epoch it wrote `migrating` at."""
    store.row["frozen_epoch"] = _FROZEN["epoch"]


def _fenced(store: _PG) -> None:
    store.row.update(fenced_user="u", fenced_hosts=_HOSTS, fenced_at="2026-01-01T00:00:00+00:00")


@pytest.mark.asyncio
async def test_an_abort_after_the_freeze_lifts_the_fence_then_thaws_then_drops_the_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort after `--apply`'s freeze and fence leaves Loom's ClickHouse user
    locked, gives it other hosts than the fence recorded, records `clickhouse` before the
    user can connect (a process booting on it would fail), at the epoch of `migrating` (the
    older record could win), or drops the copy's row, and the fence with it, before both: a
    run that stopped could not finish them."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _fenced(store)
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.record = dict(_FROZEN)
    _frozen(store)
    assert await mover.abort(ch, _FROZEN) == mover.Aborted("c1", "u", 6)
    assert _steps(events)[-8:] == [
        _ONE_SERVER,
        _LIFT,
        "read users",
        "record clickhouse at 6 for d1",
        "BEGIN",
        _DROP_ID,
        _DROP_RECORD,
        "COMMIT",
    ]
    assert ch.hosts == _HOSTS and store.copy is None and store.held is None


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["lift", "thaw"])
async def test_an_abort_after_the_freeze_that_stopped_finishes_when_run_again(
    monkeypatch: pytest.MonkeyPatch, stop: str
) -> None:
    """Fails when an abort that stopped after lifting the fence, or after recording
    `clickhouse`, cannot be finished by running it again, or writes the record twice, moving
    the epoch."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _fenced(store)
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.record = dict(_FROZEN)
    _frozen(store)

    async def stopped(*_: Any, **__: Any) -> None:
        raise RuntimeError("stopped")

    with monkeypatch.context() as m:
        if stop == "lift":
            m.setattr(mover, "_thaw", stopped)
        else:
            m.setattr(store, "execute", _stopping_at(store.execute, _DROP_ID))
        with pytest.raises(RuntimeError, match="stopped"):
            await mover.abort(ch, _FROZEN)
    assert store.copy == "c1" and ch.hosts == _HOSTS
    assert ch.record["authority"] == ("migrating" if stop == "lift" else "clickhouse")
    again = await mover.abort(ch, ch.record)
    assert again == mover.Aborted("c1", "u", 6 if stop == "lift" else None)
    assert ch.record == {"authority": "clickhouse", "epoch": 6, "deployment_id": "d1"}
    assert store.copy is None and store.held is None


@pytest.mark.asyncio
@pytest.mark.parametrize("error", _UNANSWERED, ids=_UNANSWERED_IDS)
@pytest.mark.parametrize(
    ("step", "what"),
    [
        ("record_unread", "the read of its authority record"),
        ("record_unwritten", "the write of `clickhouse`"),
    ],
)
async def test_an_abort_whose_thaw_clickhouse_does_not_answer_refuses_and_finishes_again(
    monkeypatch: pytest.MonkeyPatch, step: str, what: str, error: Exception
) -> None:
    """Fails when a read or a write of ClickHouse's record that is not answered ends the
    abort with the error alone instead of saying to run it again, drops the copy's row
    before the record says `clickhouse`, or when the run again does not finish."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _fenced(store)
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.record = dict(_FROZEN)
    _frozen(store)
    setattr(ch, step, error)
    with pytest.raises(
        mover.Refused,
        match=f"^ClickHouse refused or did not answer {what} "
        + r"\(.+\): fix what the error names, or wait until it answers, then run the command "
        "again$",
    ):
        await mover.abort(ch, _FROZEN)
    assert store.copy == "c1" and ch.hosts == _HOSTS and ch.record == _FROZEN
    setattr(ch, step, None)
    assert await mover.abort(ch, ch.record) == mover.Aborted("c1", "u", 6)
    assert ch.record["authority"] == "clickhouse" and store.copy is None


@pytest.mark.asyncio
async def test_an_abort_whose_record_does_not_read_back_refuses_and_finishes_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort drops the copy's row while ClickHouse does not read back the
    `clickhouse` record it wrote: the deployment would still record `migrating`, with no
    copy left for a run again to finish from."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _fenced(store)
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.record = dict(_FROZEN)
    _frozen(store)
    ch.record_lost = True
    with pytest.raises(
        mover.Refused,
        match="^ClickHouse does not read back the `clickhouse` record just written: run "
        "--abort again$",
    ):
        await mover.abort(ch, _FROZEN)
    assert store.copy == "c1" and ch.record == _FROZEN
    ch.record_lost = False
    assert await mover.abort(ch, ch.record) == mover.Aborted("c1", "u", 6)
    assert ch.record["authority"] == "clickhouse" and store.copy is None


@pytest.mark.asyncio
@pytest.mark.parametrize("error", _UNANSWERED, ids=_UNANSWERED_IDS)
async def test_an_abort_whose_thaw_is_not_read_back_refuses_and_finishes_again(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """Fails when the read of the `clickhouse` record the thaw wrote, unanswered, ends the
    abort with the error alone or under another step's name, or drops the copy's row."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.record = dict(_FROZEN)
    _frozen(store)
    ch.record_reread = error
    with pytest.raises(
        mover.Refused,
        match=r"^ClickHouse refused or did not answer the read of `clickhouse` \(.+\): fix "
        "what the error names, or wait until it answers, then run the command again$",
    ):
        await mover.abort(ch, _FROZEN)
    assert store.copy == "c1" and ch.record["epoch"] == 6
    ch.record_reread = None
    assert await mover.abort(ch, ch.record) == mover.Aborted("c1", None, None)
    assert store.copy is None


@pytest.mark.asyncio
async def test_an_abort_of_a_freeze_refuses_a_mover_that_could_not_thaw_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort of a copy `--apply` froze empties it with a mover user that may
    not write ClickHouse's record: the abort would stop at the thaw with the copy gone and
    the deployment still frozen."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.record = dict(_FROZEN)
    _frozen(store)
    ch.denied = {"INSERT ON loom.storage_authority"}
    with pytest.raises(
        mover.Refused,
        match=r"^the mover's ClickHouse user lacks INSERT ON loom\.storage_authority, which "
        "--abort needs, and nothing was changed: grant what it lacks and run --abort again$",
    ):
        await mover.abort(ch, _FROZEN)
    assert "BEGIN" not in _steps(events) and store.copy == "c1"
    ch.denied = set()
    assert await mover.abort(ch, _FROZEN) == mover.Aborted("c1", None, 6)


@pytest.mark.asyncio
async def test_an_abort_after_a_freeze_with_no_fence_thaws_and_lifts_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort lifts a fence no `--apply` recorded (a copy a pass of an earlier
    build bound has no fence columns), or leaves the freeze of an `--apply` that stopped
    before its fence."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.record = dict(_FROZEN)
    _frozen(store)
    assert await mover.abort(ch, _FROZEN) == mover.Aborted("c1", None, 6)
    assert not [e for e in events if str(e[1]).startswith("ALTER USER")]


@pytest.mark.asyncio
@pytest.mark.parametrize("frozen", [None, 4], ids=["none", "another epoch"])
async def test_an_abort_refuses_a_freeze_its_copy_did_not_write_before_it_changes_anything(
    monkeypatch: pytest.MonkeyPatch, frozen: int | None
) -> None:
    """Fails when an abort thaws a `migrating` record its copy's `--apply` did not write
    (another Postgres's `--apply` froze the deployment for its own copy, which would then
    switch on a deployment booting on ClickHouse), or refuses only after the copy emptied.
    """
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    store.row["frozen_epoch"] = frozen
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.record = dict(_FROZEN)
    with pytest.raises(
        mover.Refused,
        match="^ClickHouse records `migrating` at epoch 5, which this Postgres's copy did not "
        "write: point LOOM_PG_DSN at the Postgres whose `--apply` froze the deployment$",
    ):
        await mover.abort(ch, _FROZEN)
    assert "BEGIN" not in _steps(events) and store.copy == "c1" and ch.record == _FROZEN
    # The thaw checks it too, at the end: a record ClickHouse holds then at another epoch.
    with pytest.raises(mover.Refused, match="at epoch 5, which this Postgres's copy did not"):
        await mover._thaw(ch, "d1", 4)
    assert ch.record == _FROZEN


@pytest.mark.asyncio
async def test_an_abort_refuses_a_freeze_that_lands_after_its_first_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort whose first read saw `clickhouse` empties the copy after another
    Postgres records `migrating` while this run waits for the record: the deployment would
    stay `migrating` with no copy of that freeze left to undo."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    ch.record = dict(_FROZEN)
    with pytest.raises(
        mover.Refused,
        match="^ClickHouse records `migrating` at epoch 5, which this Postgres's copy did not "
        "write: point LOOM_PG_DSN at the Postgres whose `--apply` froze the deployment$",
    ):
        await mover.abort(ch, _RECORD)
    assert store.copy == "c1" and ch.record == _FROZEN
    assert not any(str(step).startswith("TRUNCATE") for step in _steps(events))


@pytest.mark.asyncio
async def test_an_abort_thaws_a_freeze_clickhouse_does_not_read_yet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort drops the row of a copy whose freeze ClickHouse does not read yet
    (its quorum write failed to answer and can land later) without recording `clickhouse`
    above it: the late `migrating` would hold every process off with no copy left to undo
    it. Or when it drops the row although that write failed (a quorum still pending refuses
    it)."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    _frozen(store)  # ClickHouse still reads `clickhouse` at 4
    ch.record_unwritten = DatabaseError(
        "Code: 286. DB::Exception: Quorum for previous write has not been satisfied yet"
    )
    with pytest.raises(
        mover.Refused, match=r"^ClickHouse refused or did not answer the write of `clickhouse`"
    ):
        await mover.abort(ch, _RECORD)
    assert store.copy == "c1" and ch.record == _RECORD
    ch.record_unwritten = None
    # A write that does not land: ClickHouse still reads the record from before the freeze,
    # which is not the thaw's.
    ch.record_lost = True
    with pytest.raises(mover.Refused, match="does not read back the `clickhouse` record"):
        await mover.abort(ch, _RECORD)
    assert store.copy == "c1" and ch.record == _RECORD
    ch.record_lost = False
    assert await mover.abort(ch, ch.record) == mover.Aborted("c1", None, 6)
    assert ch.record == {"authority": "clickhouse", "epoch": 6, "deployment_id": "d1"}
    assert store.copy is None
    # Once above the freeze, a run again writes nothing.
    assert await mover._thaw(ch, "d1", 5) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("since", ["freeze", "fence"])
async def test_an_abort_refuses_a_freeze_or_a_fence_recorded_after_its_first_read(
    monkeypatch: pytest.MonkeyPatch, since: str
) -> None:
    """Fails when an abort goes on with what it read of the copy's row before it locked the
    record: an `--apply` whose pass lock went with its connection can freeze or fence the
    copy in between, and the abort would then thaw nothing, or lift with no check that it
    may (`ALTER USER`)."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    read = store.fetchrow

    async def recorded_meanwhile(sql: str, *args: Any) -> Any:
        if sql.endswith(" FOR UPDATE"):
            (_frozen if since == "freeze" else _fenced)(store)
        return await read(sql, *args)

    with monkeypatch.context() as m:
        m.setattr(store, "fetchrow", recorded_meanwhile)
        with pytest.raises(
            mover.Refused,
            match="^`--apply` froze or fenced the pre-copy c1 while this run read it, and "
            "nothing was changed: run --abort again$",
        ):
            await mover.abort(ch, _RECORD)
    assert not [e for e in events if str(e[1]).startswith("TRUNCATE")]
    assert store.copy == "c1" and store.held == _MIGRATING and ch.marked == [("d1", "c1")]
    # Run again, it reads the freeze or the fence first, and undoes it.
    thawed, lifted = (6, None) if since == "freeze" else (None, "u")
    assert await mover.abort(ch, ch.record) == mover.Aborted("c1", lifted, thawed)
    assert store.copy is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("entries", "denied"),
    [((), "ALTER USER ON *.*"), (_TWO_SERVERS, "CLUSTER ON *.*")],
    ids=["alter user", "on cluster"],
)
async def test_an_abort_of_a_fence_refuses_a_mover_that_could_not_lift_it(
    monkeypatch: pytest.MonkeyPatch, entries: tuple[Any, ...], denied: str
) -> None:
    """Fails when an abort of a copy `--apply` fenced empties it with a mover user that may
    not give Loom's user its hosts back (`ALTER USER`, and on a cluster `CLUSTER` for
    `ON CLUSTER`): the abort would stop at the lift with the copy gone, and every Loom
    process locked out."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _fenced(store)
    _deployment(monkeypatch, store, entries=entries)
    ch = _CH(events, [("d1", "c1")])
    ch.denied = {denied}
    with pytest.raises(
        mover.Refused,
        match=f"^the mover's ClickHouse user lacks {re.escape(denied)}, which --abort needs, "
        "and nothing was changed: grant what it lacks and run --abort again$",
    ):
        await mover.abort(ch, _RECORD)
    assert "BEGIN" not in _steps(events) and store.copy == "c1"
    if not entries:  # granted, the run again finishes
        ch.denied = set()
        assert await mover.abort(ch, _RECORD) == mover.Aborted("c1", "u", None)


@pytest.mark.asyncio
async def test_an_abort_refuses_a_freeze_with_no_copy_on_this_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort on a Postgres holding no copy ends well while ClickHouse records
    `migrating`: the freeze, and any fence, belong to the copy `--apply` bound, which
    another Postgres holds, and nothing would undo them."""
    events: list[Any] = []
    _deployment(monkeypatch, _PG(events, None, None))
    ch = _CH(events, [])
    ch.record = dict(_FROZEN)
    with pytest.raises(mover.Refused, match="records `migrating`, and this Postgres holds no"):
        await mover.abort(ch, _FROZEN)
    assert ch.record == _FROZEN


@pytest.mark.asyncio
async def test_an_abort_refuses_a_table_another_session_holds_past_its_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the TRUNCATE waits without a bound for a session that holds a table of the
    copy (a dump, an open query), with the record held FOR UPDATE so every erasure step,
    redaction and org deletion waits too, or when the wait past its bound ends the abort
    with the error alone, or after a change a run again would not find."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    store.contended = True
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    with pytest.raises(
        mover.Refused,
        match=r"^another session \(a dump, an open query\) held a table of the pre-copy c1 "
        r"past 5 s \(.+\), and nothing was changed: end it and run --abort again$",
    ):
        await mover.abort(ch, _RECORD)
    # The bound comes after the record's lock, which waits for a removal from the copy (an
    # erasure's, a redaction's or an org deletion's).
    assert _steps(events) == [
        *_FIRST_STEPS,
        _HELD + " FOR UPDATE",
        mover._COPY_ROW,
        _LOCK_WAIT,
        _TRUNCATE,
    ]
    assert store.held == _MIGRATING and store.copy == "c1" and ch.marked == [("d1", "c1")]
    store.contended = False
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")


@pytest.mark.asyncio
async def test_an_abort_with_nothing_to_undo_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort on a Postgres that holds no copy, with no marker set, writes
    anything or reads past the record, instead of answering that there is nothing to undo.
    """
    events: list[Any] = []
    _deployment(monkeypatch, _PG(events, None, None))
    assert await mover.abort(_CH(events, []), _RECORD) is None
    assert _steps(events) == [_HELD]


@pytest.mark.asyncio
async def test_an_abort_empties_only_the_tables_its_postgres_has(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort on a Postgres an earlier build bound names in its TRUNCATE a
    table that Postgres lacks, which refuses the whole statement so the copy never empties,
    or applies the migrations first, which could build an index on a full copy before it
    empties."""
    events: list[Any] = []
    store = _PG(events, "c1", None)
    store.tables -= {"knowledge_heads", "knowledge_datasets", "memory_refusals"}
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    assert await mover.abort(ch, _RECORD) == mover.Aborted("c1")
    kept = [t for t in mover.ABORT_TABLES if t in store.tables]
    assert "TRUNCATE " + ", ".join(f"loom.{t}" for t in kept) in _steps(events)
    assert store.copy is None and ch.marked == []


@pytest.mark.asyncio
async def test_an_abort_on_a_postgres_with_no_loom_tables_reads_no_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when an abort reads `loom.authority` on a Postgres no Loom migration has run on
    (a LOOM_PG_DSN naming a fresh database), so it fails on the missing table instead of
    answering that there is nothing to undo, or of refusing a marked copy this Postgres does
    not hold."""
    events: list[Any] = []
    store = _PG(events, None, None)
    store.migrated = False
    _deployment(monkeypatch, store)
    assert await mover.abort(_CH(events, []), _RECORD) is None
    with pytest.raises(mover.Refused, match="c1"):
        await mover.abort(_CH(events, [("d1", "c1")]), _RECORD)
    assert events == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "statement", ["marker", "topology", "replicated", "grant", "wait", "delete"]
)
@pytest.mark.parametrize("error", _UNANSWERED, ids=_UNANSWERED_IDS)
async def test_an_abort_refuses_a_statement_clickhouse_does_not_answer_before_it_changes_anything(
    monkeypatch: pytest.MonkeyPatch, statement: str, error: Exception
) -> None:
    """Fails when the marker's read, the read of the replicas the wait goes through (the
    cell's servers, else the Replicated database), a grant's check, the wait's own read (a
    replica down, a login the replicas refuse) or the marker's delete of no copy ends the
    abort with the error alone, or comes once the copy is emptied: a run again finds nothing
    changed."""
    events: list[Any] = []
    store = _PG(events, "c1", dict(_MIGRATING))
    _deployment(monkeypatch, store)
    ch = _CH(events, [("d1", "c1")])
    if statement == "marker":
        ch.unread = error
    elif statement == "replicated":
        ch.unnamed = error
    elif statement == "grant":
        ch.unchecked = error
    elif statement == "wait":
        ch.down = error
    elif statement == "delete":
        ch.unprobed = error
    else:

        async def read_topology(ch: Any, *, tag: str) -> cell_ch.Topology:
            raise error

        monkeypatch.setattr(cell_ch, "read_topology", read_topology)
    with pytest.raises(
        mover.Refused,
        match=r"^ClickHouse refused or did not answer \(.+\), and nothing was changed: fix "
        "what the error names, or wait until it answers, then run --abort again$",
    ):
        await mover.abort(ch, _RECORD)
    assert [e for e in events if e[0] == "pg"] == [("pg", _HELD), ("pg", mover._COPY_ROW)]
    assert store.copy == "c1" and store.held == _MIGRATING and ch.marked == [("d1", "c1")]


def test_an_abort_empties_every_table_a_move_fills_and_keeps_the_copy_id() -> None:
    """Fails when a table a pass, the window or the switch fills is left out of the abort,
    so a later pass would find rows nothing copied; when the copy's id goes with the tables
    (a run that stopped before the marker went could not tell its Postgres again); or when a
    new class of table is not sorted here."""
    emptied = {
        "copied, scope unit",
        "copied, org unit",
        "copied in the window",
        "copied in the window, org unit",
        "derived at the switch",
        "mover state",
    }
    # The record goes by its own DELETE, with the copy's id; nothing fills the others.
    kept = {"mover record", "empty by design", "drained first"}
    assert set(authority_copy.TABLE_CLASSES.values()) <= emptied | kept
    # Empty before the switch, and named because its rows reference the revisions.
    referencing = {"memory_deliveries"}
    for table, kind in authority_copy.TABLE_CLASSES.items():
        if table == "authority_mover_copy":
            assert table not in mover.ABORT_TABLES
        else:
            assert (table in mover.ABORT_TABLES) == (kind in emptied or table in referencing), table


_UNDONE = mover.Aborted("c1")


def _command(
    monkeypatch: pytest.MonkeyPatch,
    calls: list[str],
    record: Any,
    undone: mover.Aborted | None = _UNDONE,
) -> None:
    async def ch_record(_ch: Any, *, migrating: bool = False) -> Any:
        assert migrating  # `--abort` undoes the freeze too
        calls.append("ch_record")
        if isinstance(record, Exception):
            raise record
        return record

    async def abort(_ch: Any, ch_authority: Any) -> mover.Aborted | None:
        calls.append("abort")
        assert ch_authority is record
        return undone

    @asynccontextmanager
    async def pass_lock() -> Any:
        calls.append("lock")
        try:
            yield
        finally:
            calls.append("unlock")

    monkeypatch.setattr(mover, "check_postgres_settings", lambda: calls.append("settings"))
    monkeypatch.setattr(mover, "check_settings", lambda: calls.append("pass settings"))
    monkeypatch.setattr(mover, "ch_record", ch_record)
    monkeypatch.setattr(mover, "abort", abort)
    monkeypatch.setattr(mover, "pass_lock", pass_lock)


@pytest.mark.asyncio
async def test_the_abort_command_checks_its_settings_and_the_record_then_aborts_under_the_lock(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `--abort` runs without the pass lock, where a `--precopy` beside it could
    mark a copy it empties; reads the record or checks its settings after it changed
    something, or refuses the `migrating` record it undoes; asks for a pass's settings (a
    read timeout or a TTL), which nothing it does depends on; or reports what it did not do,
    or leaves out the fence it lifted and the record it wrote."""
    calls: list[str] = []
    _command(monkeypatch, calls, _RECORD)
    assert await authority_migrate._abort(None) == 0
    assert calls == ["settings", "ch_record", "lock", "abort", "unlock"]
    assert capsys.readouterr().out == (
        "abort: the pre-copy c1 undone: this Postgres holds none of it, and ClickHouse "
        "marks it no more\n"
    )
    calls.clear()
    _command(monkeypatch, calls, _FROZEN, mover.Aborted("c1", "u", 6))
    assert await authority_migrate._abort(None) == 0
    assert capsys.readouterr().out == (
        "abort: the pre-copy c1 undone: this Postgres holds none of it, and ClickHouse "
        "marks it no more\n"
        "abort: u may connect from the hosts it could before the fence\n"
        "abort: ClickHouse records clickhouse again, at epoch 6\n"
    )
    calls.clear()
    _command(monkeypatch, calls, _RECORD, None)
    assert await authority_migrate._abort(None) == 0
    assert capsys.readouterr().out == (
        "abort: no pre-copy to undo: this Postgres holds none and ClickHouse marks none\n"
    )


@pytest.mark.asyncio
async def test_the_abort_command_refused_by_the_record_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the command goes on to take the pass lock or abort once ClickHouse's
    record refuses it."""
    calls: list[str] = []
    _command(monkeypatch, calls, mover.Refused("ClickHouse records `migrating`"))
    with pytest.raises(mover.Refused):
        await authority_migrate._abort(None)
    assert calls == ["settings", "ch_record"]


@pytest.mark.asyncio
async def test_abort_runs_connected_as_a_write_of_every_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `--abort` does not reach `_abort`, runs as a read or for no org (on a cell
    it must be refused on another cell's stores, as a write is), or cannot connect while
    ClickHouse records `migrating`, the freeze it undoes. Its Postgres pool is closed after
    it."""
    import argparse

    seen: dict[str, Any] = {}
    calls: list[Any] = []

    def run_connected(work: Any, *, org_free: _ch.OrgFree, migrating: bool) -> int:
        seen["org_free"], seen["work"], seen["migrating"] = org_free, work("ch"), migrating
        return 0

    async def abort(ch: Any) -> int:
        calls.append(("abort", ch))
        return 0

    async def close_pool() -> None:
        calls.append("closed")

    monkeypatch.setattr(authority_migrate, "run_connected", run_connected)
    monkeypatch.setattr(authority_migrate, "_abort", abort)
    monkeypatch.setattr(pg, "close_pool", close_pool)
    parser = argparse.ArgumentParser()
    authority_migrate.add_parser(parser.add_subparsers(dest="cmd"))
    args = parser.parse_args(["authority", "migrate", "--abort"])
    assert args.func(args) == 0
    assert seen["org_free"] == _ch.writes("empties the pre-copy of every org's memory")
    assert seen["migrating"]  # it connects while ClickHouse records `migrating`
    assert await seen["work"] == 0
    assert calls == [("abort", "ch"), "closed"]
