"""The task-event outbox under the Postgres authority (server/tasks/store/pg_task_outbox.py,
schemas/pg_migrations/054_task_outbox.sql), its send worker
(server/tasks/workers/task_event_send.py), its erasure step and the reads that consult
it (`repo.events_since`, `repo.task_history`), on fakes: a row round-trips an event
whole, a claim takes only rows no earlier send can land, a round is one insert under the
claim's lease whose rows are deleted guarded by that claim, a refusal is narrowed to its
row and parks it at the attempt limit with its fence, a send ClickHouse did not answer or
the pass's deadline cut off ends the pass and holds off the next claim, a cursor page
stops before its scope's bound, read first, and the erasure step deletes what nobody can
send and waits out the rest. ClickHouse-only reads send nothing to Postgres. CH-free and
Postgres-free.
"""

from __future__ import annotations

import asyncio
import re
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core import org_registry, pg, pg_lease, rmt_carry
from server.erasure.store import steps_pg
from server.observability import pg_pipeline
from server.tasks.domain.cursors import LAG_SECONDS
from server.tasks.store import pg_task_outbox, repo
from server.tasks.store.pg_task_outbox import Claimed
from server.tasks.workers import task_event_send
from tests.unit.ch_fake import RecordingCH, server_error

MIGRATION = Path(__file__).parents[2] / "schemas/pg_migrations/054_task_outbox.sql"
ORG = "acme"
TS = datetime(2030, 1, 2, 3, 4, 5, 678000, tzinfo=UTC)
LEASE_END = datetime(2030, 1, 2, 3, 5, tzinfo=UTC)


def _event(seq: int, **over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": ORG,
        "inbox": "work",
        "namespace": "team",
        "task_id": uuid.UUID(int=seq),
        "seq": seq,
        "event": "status",
        "from_status": "todo",
        "to_status": "in_progress",
        "actor": "process:bot",
        "agent": "bot",
        "from_subject": "alice@example.com",
        "fence": 1,
        "version": seq,
        "reason": "",
        "patch": "{}",
        "note": "",
        "ts": TS,
    }
    row.update(over)
    return row


def _claimed(seq: int, org: str = ORG) -> Claimed:
    row = pg_task_outbox.decode(pg_task_outbox.encode(_event(seq, org=org)))
    return Claimed(org, seq, "work", str(uuid.UUID(int=seq)), LEASE_END, row)


class _Pg:
    """The module-level pg reads and writes, recorded; a read answers `rows`, or their
    first for a one-row read."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.rows: list[Any] = []
        for name in ("fetch", "fetchrow", "fetchval", "execute"):
            monkeypatch.setattr(pg, name, self._recorder(name))

    def _recorder(self, name: str) -> Any:
        async def call(sql: str, *args: Any) -> Any:
            self.sent.append((sql, args))
            if name == "fetch":
                return self.rows
            if name == "execute":
                return "OK"
            return self.rows[0] if self.rows else None

        return call


# ---------------------------------------------------------------- the table and its rows


def test_the_table_leads_its_keys_with_org_and_keeps_the_claim_walk_on_seq() -> None:
    ddl = MIGRATION.read_text()
    assert "PRIMARY KEY (org, seq)" in ddl
    assert re.search(r"CREATE INDEX IF NOT EXISTS outbox_seq\s+ON loom.task_outbox \(seq\)", ddl)
    assert "lease_until timestamptz," in ddl and "lease_until timestamptz NOT" not in ddl
    # A parked row always keeps the time its last send started by.
    assert "CHECK (lease_until <> 'infinity' OR fenced_until IS NOT NULL)" in ddl
    for index in ("(org, inbox, seq)", "(org, from_subject, seq)", "(org, task_id, seq)"):
        assert index in ddl
    # The backlog counts the parked rows by this index, which a claim leaves out.
    assert re.search(r"\(seq\)\s+WHERE fenced_until IS NOT NULL;", ddl)


def test_an_event_round_trips_whole_with_the_defaults_task_events_fills() -> None:
    event = _event(7, note="a\x00b \U0001f600", reason="r\ud800")
    text = pg_task_outbox.encode(event)
    assert text.isascii() and "\x00" not in text  # Postgres stores it
    row = pg_task_outbox.decode(text)
    assert row["note"] == "a\x00b \U0001f600"  # a NUL is ClickHouse's to keep
    assert row["reason"] == "r?"  # a lone surrogate encodes in no insert
    assert row["ts"] == TS and row["task_id"] == str(uuid.UUID(int=7))
    assert (row["user_id"], row["session_id"], row["source_class"]) == ("-", "-", "")
    for column in set(event) - {"note", "reason", "task_id"}:
        assert row[column] == event[column], column  # type: ignore[literal-required]


def test_an_event_reads_with_the_milliseconds_task_events_keeps() -> None:
    stamped = TS.replace(microsecond=678901)  # a seq's microseconds
    row = pg_task_outbox.decode(pg_task_outbox.encode(_event(7, ts=stamped)))
    assert row["ts"] == TS


async def test_the_events_are_inserted_in_the_writers_transaction() -> None:
    sent: list[tuple[str, tuple[Any, ...]]] = []

    class _Conn:
        async def execute(self, sql: str, *args: Any) -> None:
            sent.append((sql, args))

    events = [_event(1), _event(2, inbox="other")]
    await pg_task_outbox.insert(_Conn(), events)  # type: ignore[arg-type]
    await pg_task_outbox.insert(_Conn(), [])
    [(sql, args)] = sent
    assert sql.startswith("INSERT INTO loom.task_outbox") and "unnest(" in sql
    assert args[1] == [1, 2] and args[3] == ["work", "other"]
    assert [pg_task_outbox.decode(t)["seq"] for t in args[6]] == [1, 2]


# ---------------------------------------------------------------- the store's statements


async def test_a_claim_takes_rows_no_earlier_send_can_land_past_its_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _Pg(monkeypatch)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 80.0)
    fake.rows = [
        {
            "org": org,
            "seq": seq,
            "inbox": "work",
            "task_id": uuid.UUID(int=seq),
            "lease_until": LEASE_END,
            "row": pg_task_outbox.encode(_event(seq, org=org)),
        }
        for org, seq in (("b", 9), ("a", 3), ("c", 5))
    ]
    claims = await pg_task_outbox.claim(["gone"], limit=5000, lease_s=30, after=2)
    assert [(c.org, c.seq) for c in claims] == [("a", 3), ("c", 5), ("b", 9)]
    [(sql, args)] = fake.sent
    assert "t.seq > $4" in sql and "ORDER BY t.seq LIMIT $2 FOR UPDATE SKIP LOCKED" in sql
    # test_task_outbox_model's claimable rule: never claimed, or the lease or a retried
    # row's fence ended the insert bound ago; a parked row's lease is 'infinity'.
    assert (
        "COALESCE(GREATEST(t.lease_until, t.fenced_until), '-infinity') "
        "<= now() - make_interval(secs => $5)"
    ) in sql
    assert org_registry.pg_refused_sql("t.org", 1) in sql
    assert args == (["gone"], 5000, 30.0, 2, 80.0)


async def test_a_delete_and_a_refusal_match_the_claims_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _Pg(monkeypatch)
    await pg_task_outbox.delete_sent([_claimed(1), _claimed(2)])
    await pg_task_outbox.delete_sent([])
    fake.rows = [True]
    parked = await pg_task_outbox.count_refusal(
        _claimed(3), server_error("Cannot parse input", code=27), max_attempts=10
    )
    assert parked
    (delete, delete_args), (refusal, refusal_args) = fake.sent
    assert "o.lease_until = d.lease_until" in delete
    assert delete_args == ([ORG, ORG], [1, 2], [LEASE_END, LEASE_END])
    assert "AND lease_until = $3" in refusal and "'infinity'" in refusal
    assert "attempts + 1 >= $5" in refusal
    # Parking keeps when its send started by: before now and by the lease's end.
    assert "fenced_until = CASE WHEN attempts + 1 >= $5 THEN LEAST(lease_until, now())" in refusal
    assert refusal_args[:3] == (ORG, 3, LEASE_END) and refusal_args[4] == 10
    assert "27" in refusal_args[3] and "parse" not in refusal_args[3]


async def test_a_page_end_is_the_scopes_oldest_unsent_or_the_lag_behind_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _Pg(monkeypatch)
    now_us = 1_900_000_000_000_000
    lag_us = LAG_SECONDS * 1_000_000
    fake.rows = [{"oldest": None, "now_us": now_us}]
    assert await pg_task_outbox.page_end(
        ORG, inbox="work", from_subject=None, since=5, lag_s=LAG_SECONDS
    ) == (now_us - lag_us + 1)
    fake.rows = [{"oldest": 40, "now_us": now_us}]
    assert (
        await pg_task_outbox.page_end(
            ORG, inbox="work", from_subject="alice", since=5, lag_s=LAG_SECONDS
        )
        == 40
    )
    (one, one_args), (both, both_args) = fake.sent
    assert one.count("SELECT seq FROM loom.task_outbox") == 1 and "inbox = $3" in one
    assert both.count("SELECT seq FROM loom.task_outbox") == 2 and "from_subject = $4" in both
    # Each probe starts past the cursor and passes over a parked row.
    assert both.count("seq > $2") == 2
    assert both.count("lease_until IS DISTINCT FROM 'infinity'") == 2
    assert "statement_timestamp()" in both
    assert one_args == (ORG, 5, "work") and both_args == (ORG, 5, "work", "alice")


async def test_a_page_end_past_bigints_range_probes_at_its_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _Pg(monkeypatch)
    fake.rows = [{"oldest": None, "now_us": 1_900_000_000_000_000}]
    await pg_task_outbox.page_end(ORG, inbox="work", from_subject=None, since=2**64, lag_s=2)
    [(_, args)] = fake.sent
    assert args == (ORG, 2**63 - 1, "work")


async def test_a_page_end_needs_a_scope_and_one_postgres_cannot_store_holds_no_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _Pg(monkeypatch)
    with pytest.raises(ValueError):
        await pg_task_outbox.page_end(ORG, inbox=None, from_subject=None, since=0, lag_s=2)
    end = await pg_task_outbox.page_end(ORG, inbox="a\x00", from_subject=None, since=0, lag_s=2)
    assert end is None and not fake.sent


async def test_history_reads_the_tasks_unsent_events(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _Pg(monkeypatch)
    fake.rows = [{"row": pg_task_outbox.encode(_event(4))}]
    assert await pg_task_outbox.history(ORG, "not-a-uuid", limit=5) == []
    [row] = await pg_task_outbox.history(ORG, str(uuid.UUID(int=4)), limit=5)
    assert row["seq"] == 4
    [(sql, args)] = fake.sent
    assert "org = $1 AND task_id = $2 ORDER BY seq LIMIT $3" in sql
    assert args == (ORG, str(uuid.UUID(int=4)), 5)


async def test_the_backlog_counts_waiting_and_parked_and_ages_the_oldest_waiting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _Pg(monkeypatch)
    fake.rows = [{"pending": 6, "parked": 1, "oldest": 12.5}]
    reading = await pg_task_outbox.backlog(5, ["held"])
    assert (reading.pending, reading.parked, reading.oldest_age_s, reading.capped) == (
        5,
        1,
        12.5,
        True,
    )
    [(sql, args)] = fake.sent
    assert sql.count("lease_until IS DISTINCT FROM 'infinity'") == 2 and args == (6, ["held"])
    # The parked count reads the fenced rows' index alone.
    assert "fenced_until IS NOT NULL AND lease_until = 'infinity'" in sql
    # The oldest leaves out what no claim takes: a suspended, deleting or deleted org's,
    # by an ordered walk of outbox_seq.
    assert f"{org_registry.pg_refused_sql('t.org', 2)} ORDER BY t.seq LIMIT 1" in sql


# ---------------------------------------------------------------- the send worker


class _CH:
    """ClickHouse's inserts: each one recorded with its lease, refusing the rows whose
    seq is in `refuse` and raising `down` while it is set."""

    def __init__(self) -> None:
        self.inserts: list[tuple[list[int], dict[str, Any], bool]] = []
        self.refuse: set[int] = set()
        self.down: BaseException | None = None
        self.hangs = False

    async def insert(self, table: str, rows: list[dict[str, Any]], *, settings: Any) -> None:
        assert table == "loom.task_events"
        seqs = [int(r["seq"]) for r in rows]
        self.inserts.append((seqs, settings, rmt_carry.sent_under_lease()))
        if self.hangs:
            await asyncio.Event().wait()
        if self.down is not None:
            raise self.down
        if self.refuse & set(seqs):
            raise server_error("Cannot parse input", code=27)


class _Outbox:
    """pg_task_outbox's statements over an in-memory table: seq -> org of the rows a claim
    may take."""

    def __init__(self, rows: dict[int, str]) -> None:
        self.rows = rows
        self.claims: list[tuple[list[str], int]] = []
        self.reads: list[list[str]] = []
        self.deleted: list[int] = []
        self.refusals: list[int] = []
        self.parks: set[int] = set()

    async def claim(
        self, refused: list[str], *, limit: int, lease_s: float, after: int
    ) -> list[Claimed]:
        self.claims.append((list(refused), after))
        seqs = sorted(s for s, org in self.rows.items() if s > after and org not in refused)
        return [_claimed(s, self.rows.pop(s)) for s in seqs[:limit]]

    async def delete_sent(self, claims: list[Claimed]) -> None:
        self.deleted += [c.seq for c in claims]

    async def count_refusal(self, c: Claimed, error: BaseException, *, max_attempts: int) -> bool:
        self.refusals.append(c.seq)
        return c.seq in self.parks

    async def backlog(self, cap: int, refused: list[str]) -> pg_pipeline.Backlog:
        self.reads.append(list(refused))
        return pg_pipeline.Backlog(len(self.rows), 0, None)

    def install(self, monkeypatch: pytest.MonkeyPatch) -> _Outbox:
        for name in ("claim", "delete_sent", "count_refusal", "backlog"):
            monkeypatch.setattr(pg_task_outbox, name, getattr(self, name))
        return self


@pytest.fixture
def walk(monkeypatch: pytest.MonkeyPatch) -> task_event_send._Walk:
    """The worker's walk, fresh; a test moves its times to the moment a lease passed."""
    w = task_event_send._Walk()
    monkeypatch.setattr(task_event_send, "_walk", w)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 80.0)
    return w


def _refusing(monkeypatch: pytest.MonkeyPatch, refused: list[str] | None) -> None:
    async def work_refused() -> list[str] | None:
        return refused

    monkeypatch.setattr(org_registry, "work_refused", work_refused)


async def test_a_round_sends_every_orgs_rows_in_one_insert_under_the_claims_lease(
    monkeypatch: pytest.MonkeyPatch, walk: task_event_send._Walk
) -> None:
    outbox = _Outbox({1: "a", 2: "b", 3: "c", 4: "gone"}).install(monkeypatch)
    _refusing(monkeypatch, ["gone"])
    ch = _CH()
    result = task_event_send.SendResult()
    await task_event_send.send_once(result, ch=ch)
    [(seqs, settings, leased)] = ch.inserts
    assert seqs == [1, 2, 3] and leased
    assert settings["insert_deduplication_token"].startswith("task.events:")
    assert outbox.claims[0] == (["gone"], 0)
    assert outbox.deleted == [1, 2, 3] and outbox.rows == {4: "gone"}
    assert (result.claimed, result.sent, result.refused, result.left) == (3, 3, 0, 0)


async def test_a_round_leaves_the_rows_of_an_org_suspended_since_its_claim(
    monkeypatch: pytest.MonkeyPatch, walk: task_event_send._Walk
) -> None:
    outbox = _Outbox({1: "a", 2: "b"}).install(monkeypatch)
    _refusing(monkeypatch, [])
    monkeypatch.setattr(org_registry, "takes_work", lambda org, refused: org != "b")
    ch = _CH()
    result = task_event_send.SendResult()
    await task_event_send.send_once(result, ch=ch)
    assert [seqs for seqs, _, _ in ch.inserts] == [[1]]
    assert outbox.deleted == [1] and result.left == 1


async def test_a_shut_cell_gate_claims_nothing(
    monkeypatch: pytest.MonkeyPatch, walk: task_event_send._Walk
) -> None:
    outbox = _Outbox({1: "a"}).install(monkeypatch)
    _refusing(monkeypatch, None)
    await task_event_send.send_once(task_event_send.SendResult(), ch=_CH())
    assert outbox.claims == [] and outbox.reads == [[]]  # the backlog is still read


async def test_a_refusal_is_narrowed_to_its_row_and_parks_it_at_the_limit(
    monkeypatch: pytest.MonkeyPatch, walk: task_event_send._Walk, caplog: pytest.LogCaptureFixture
) -> None:
    outbox = _Outbox({s: ORG for s in range(1, 6)}).install(monkeypatch)
    outbox.parks = {4}
    _refusing(monkeypatch, [])
    ch = _CH()
    ch.refuse = {2, 4}
    result = task_event_send.SendResult()
    await task_event_send.send_once(result, ch=ch)
    sent = [seqs for seqs, _, _ in ch.inserts]
    assert sent[0] == [1, 2, 3, 4, 5] and [2] in sent and [4] in sent
    assert all(leased for _, _, leased in ch.inserts)
    assert sorted(outbox.deleted) == [1, 3, 5]
    assert sorted(outbox.refusals) == [2, 4]
    assert (result.sent, result.refused, result.parked) == (3, 2, 1)
    assert "parked, and a cursor may pass it" in caplog.text and "seq=4" in caplog.text


async def test_a_send_clickhouse_did_not_answer_ends_the_pass_and_holds_off_the_next_claim(
    monkeypatch: pytest.MonkeyPatch, walk: task_event_send._Walk
) -> None:
    outbox = _Outbox({1: ORG, 2: ORG}).install(monkeypatch)
    _refusing(monkeypatch, [])
    ch = _CH()
    ch.down = TimeoutError()
    before = time.monotonic()
    with pytest.raises(TimeoutError):
        await task_event_send.send_once(task_event_send.SendResult(), ch=ch)
    assert len(ch.inserts) == 1 and outbox.deleted == [] and outbox.refusals == []
    # The rows stay leased: no claim until a lease and the insert bound have passed.
    assert walk.resume_at >= before + 30 + 80
    outbox.rows[3] = ORG
    await task_event_send.send_once(task_event_send.SendResult(), ch=ch)
    assert len(outbox.claims) == 1
    walk.resume_at = time.monotonic()
    ch.down = None
    await task_event_send.send_once(task_event_send.SendResult(), ch=ch)
    assert len(outbox.claims) == 2 and outbox.claims[1][1] == 0 and outbox.deleted == [3]


async def test_a_send_the_pass_deadline_cuts_off_holds_off_the_next_claim(
    monkeypatch: pytest.MonkeyPatch, walk: task_event_send._Walk
) -> None:
    outbox = _Outbox({1: ORG, 2: ORG}).install(monkeypatch)
    _refusing(monkeypatch, [])
    ch = _CH()
    ch.hangs = True  # accepts the insert and never answers
    before = time.monotonic()
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):  # the supervisor's pass deadline
            await task_event_send.send_once(task_event_send.SendResult(), ch=ch)
    assert walk.resume_at >= before + 30 + 80
    outbox.rows[3] = ORG
    await task_event_send.send_once(task_event_send.SendResult(), ch=ch)
    assert len(outbox.claims) == 1 and len(ch.inserts) == 1


async def test_a_lease_that_ends_before_the_send_refuses_no_row(
    monkeypatch: pytest.MonkeyPatch, walk: task_event_send._Walk
) -> None:
    outbox = _Outbox({1: ORG}).install(monkeypatch)
    _refusing(monkeypatch, [])
    # The claim's statement outlasted its lease.
    monkeypatch.setattr(pg_lease, "lease_deadline", lambda lease_s, started: started)
    ch = _CH()
    with pytest.raises(pg_lease.PublicationPending):
        await task_event_send.send_once(task_event_send.SendResult(), ch=ch)
    assert ch.inserts == [] and outbox.refusals == [] and outbox.deleted == []


async def test_the_claim_walks_from_below_its_last_seq_and_from_the_head_once_a_lease(
    monkeypatch: pytest.MonkeyPatch, walk: task_event_send._Walk
) -> None:
    lag_us = LAG_SECONDS * 1_000_000
    first = 10 * lag_us
    outbox = _Outbox({first: ORG}).install(monkeypatch)
    _refusing(monkeypatch, [])
    ch = _CH()
    await task_event_send.send_once(task_event_send.SendResult(), ch=ch)
    assert walk.rescan_at > time.monotonic() + 29  # a lease from the first claim
    await task_event_send.send_once(task_event_send.SendResult(), ch=ch)
    walk.rescan_at = time.monotonic()
    await task_event_send.send_once(task_event_send.SendResult(), ch=ch)
    assert [after for _, after in outbox.claims] == [0, first - lag_us, 0]


async def test_the_backlog_is_read_once_a_lease_without_the_refused_orgs_and_sends_on(
    monkeypatch: pytest.MonkeyPatch, walk: task_event_send._Walk
) -> None:
    outbox = _Outbox({}).install(monkeypatch)
    _refusing(monkeypatch, ["held"])
    reads: list[list[str]] = []

    async def backlog(cap: int, refused: list[str]) -> Any:
        reads.append(refused)
        raise pg.PostgresUnavailableError("down")

    monkeypatch.setattr(pg_task_outbox, "backlog", backlog)
    await task_event_send.send_once(task_event_send.SendResult(), ch=_CH())
    assert walk.read_at > time.monotonic() + 29
    await task_event_send.send_once(task_event_send.SendResult(), ch=_CH())
    walk.read_at = time.monotonic()
    await task_event_send.send_once(task_event_send.SendResult(), ch=_CH())
    assert reads == [["held"], ["held"]] and len(outbox.claims) == 3


# ---------------------------------------------------------------- the reads


def _page_route(ch: RecordingCH, rows: list[dict[str, Any]]) -> None:
    ch.on(
        "FROM loom.task_events",
        lambda sql, params: [r for r in rows if r["seq"] > params.get("since", 0)],
    )


async def test_a_cursor_page_stops_before_its_bound_read_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = RecordingCH()
    order: list[str] = []
    rows = [_event(3), _event(3), _event(4)]  # seq 3 sent twice

    def serve_page(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        order.append("page")
        return [r for r in rows if r["seq"] > params["since"]]

    ch.on("FROM loom.task_events", serve_page)

    async def page_end(org: str, **kw: Any) -> int:
        order.append("bound")
        assert kw == {"inbox": "work", "from_subject": None, "since": 2, "lag_s": 2}
        return 9

    monkeypatch.setattr(pg_task_outbox, "page_end", page_end)
    got = await repo.events_since(
        ORG, since_seq=2, lag_s=2, warning_scope=None, inbox="work", limit=10, ch=ch
    )
    assert [r["seq"] for r in got] == [3, 4]
    assert order == ["bound", "page"]
    [page] = ch.statements("FROM loom.task_events")
    assert "seq < {end:UInt64}" in page.sql and page.params["end"] == 9


async def test_a_cursor_names_a_scope_under_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    with pytest.raises(ValueError):
        await repo.events_since(ORG, since_seq=0, lag_s=2, warning_scope=None, ch=RecordingCH())


async def test_clickhouse_only_reads_send_nothing_to_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)

    async def refused(*args: Any, **kw: Any) -> Any:
        raise AssertionError("a ClickHouse-only read reached the outbox")

    monkeypatch.setattr(pg_task_outbox, "page_end", refused)
    monkeypatch.setattr(pg_task_outbox, "history", refused)
    ch = RecordingCH()
    rows = [_event(3), _event(3)]
    _page_route(ch, rows)
    got = await repo.events_since(
        ORG, since_seq=0, lag_s=2, warning_scope=None, inbox="work", limit=10, ch=ch
    )
    assert [r["seq"] for r in got] == [3, 3]  # as before: no dedup, no bound
    assert "{end:UInt64}" not in ch.calls[0].sql
    history = await repo.task_history(ORG, str(uuid.UUID(int=3)), ch=ch)
    assert [r["seq"] for r in history] == [3, 3]


async def test_history_serves_an_unsent_event_once(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    task = str(uuid.UUID(int=1))
    order: list[str] = []

    async def history(org: str, task_id: str, *, limit: int) -> list[Any]:
        order.append("outbox")
        return [_event(5, task_id=task), _event(7, task_id=task)]

    monkeypatch.setattr(pg_task_outbox, "history", history)
    ch = RecordingCH()

    def landed(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        order.append("clickhouse")
        return [_event(2, task_id=task, event="created"), _event(5, task_id=task)]

    ch.on("FROM loom.task_events", landed)
    got = await repo.task_history(ORG, task, limit=3, ch=ch)
    assert [r["seq"] for r in got] == [2, 5, 7]
    assert order == ["outbox", "clickhouse"]  # one deleted after the first read landed


# ---------------------------------------------------------------- the erasure step


class _ErasureConn:
    """An outbox of `free` rows nobody can send and of rows a send may still land
    (`held`: the seconds left on each lease or fence); a wait lets `freed` of the held ones
    go. `late` rows commit after the first delete read, with no send."""

    def __init__(self, free: int, held: list[float], freed: int = 0, late: int = 0) -> None:
        self.free, self.held, self.freed, self.late = free, held, freed, late

    async def execute(self, sql: str, *args: Any) -> str:
        return "SET"

    async def fetchval(self, sql: str, *args: Any) -> Any:
        assert sql == steps_pg._DELETE_UNSENT and args == (ORG, ["team"], 80.0)
        gone, self.free = self.free, 0
        return gone

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        assert sql == steps_pg._LEFT and args == (ORG, ["team"])
        self.free, self.late = self.free + self.late, 0
        return {"n": self.free + len(self.held), "left_s": max(self.held, default=None)}

    def waited(self) -> None:
        self.free += self.freed
        self.held = self.held[self.freed :]


async def _erase(monkeypatch: pytest.MonkeyPatch, conn: _ErasureConn) -> tuple[Any, list[str]]:
    """The step's answer, or what it raised, and what it did in order."""
    order: list[str] = []

    @asynccontextmanager
    async def transaction() -> AsyncIterator[_ErasureConn]:
        yield conn
        order.append("commit")

    async def wait_out(left: list[float]) -> None:
        order.append(f"wait {left}")
        conn.waited()

    async def mark(c: Any, org: str) -> None:
        order.append("mark")

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg, "wait_out", wait_out)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 80.0)
    monkeypatch.setattr(steps_pg, "_mark_step", mark)
    try:
        return await steps_pg.delete_pg_task_outbox_by_namespace(ORG, ["team", "a\x00"]), order
    except RuntimeError as e:
        return e, order


def test_the_erasure_step_waits_for_a_parked_rows_send_and_never_for_infinity() -> None:
    # A parked row's lease is 'infinity': its fence is what a send of it started before.
    sends_until = "GREATEST(NULLIF(lease_until, 'infinity'), fenced_until)"
    assert f"COALESCE({sends_until}, '-infinity') <= now()" in steps_pg._DELETE_UNSENT
    assert f"max({sends_until}) - now()" in steps_pg._LEFT
    assert "lease_until = 'infinity'" not in steps_pg._DELETE_UNSENT


async def test_the_erasure_step_deletes_rows_nobody_can_send_and_marks_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    removed, order = await _erase(monkeypatch, _ErasureConn(4, []))
    assert removed == 4 and order == ["mark", "commit"]


async def test_the_erasure_step_marks_itself_only_once_no_row_is_left(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    removed, order = await _erase(monkeypatch, _ErasureConn(1, [], late=1))
    assert removed == 2 and order == ["commit", "wait []", "mark", "commit"]


async def test_the_erasure_step_waits_out_a_held_row_and_deletes_it_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    removed, order = await _erase(monkeypatch, _ErasureConn(2, [12.5], freed=1))
    assert removed == 3
    # Nothing is kept across the wait: a step cut off there deletes and waits again.
    assert order == ["commit", "wait [12.5]", "mark", "commit"]


async def test_the_erasure_step_fails_for_the_saga_to_retry_while_a_pass_keeps_its_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result, order = await _erase(monkeypatch, _ErasureConn(0, [5.0]))
    assert isinstance(result, RuntimeError)
    assert order.count("wait [5.0]") == steps_pg._OUTBOX_WAITS and "mark" not in order


async def test_the_erasure_step_sends_nothing_for_a_scope_postgres_cannot_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    @asynccontextmanager
    async def transaction() -> AsyncIterator[Any]:
        raise AssertionError("no statement")
        yield

    monkeypatch.setattr(pg, "transaction", transaction)
    assert await steps_pg.delete_pg_task_outbox_by_namespace(ORG, "a\x00") == 0
    assert await steps_pg.delete_pg_task_outbox_by_namespace("o\x00", "team") == 0
