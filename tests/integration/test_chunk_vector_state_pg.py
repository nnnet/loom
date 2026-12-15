"""The document vector index's state in Postgres (server/core/vectors/index/pg_state.py),
on a database of the test's own (LOOM_PG_DSN), beside the test's ClickHouse for the
parity checks.

A defect these fail on: a reset written over an erasure's pending drop because the
condition read the held row before another writer's commit, or read a missing key as
NULL; a layered write that loses a fill start another writer stamped; a version that is
not newer than the held row's or not a whole millisecond; two resets that lock their rows
in different orders and deadlock; a read whose rows or ages differ from ClickHouse's on
the same rows; a purge window whose close differs from the one ClickHouse's statement
writes; a build-slot read that walks the postings rows; a detail holding a NUL or a
lone surrogate that Postgres refuses or reads back changed; a boot copy of the
ClickHouse table that copies a row twice, loses its version or its detail, or fails on a
name Postgres cannot store; and a build whose chunk keys hold a NUL that never reaches
`ready`.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.core.ch import get_client
from server.core.datetimes import as_aware_utc
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index import state as index_state
from server.erasure.store import steps_memory
from server.knowledge.app import vector_state_boot
from server.knowledge.domain import chunk_terms as terms
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.knowledge.store import chunk_terms as terms_store
from server.settings import settings
from tests.integration import _vector_index
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

_PENDING = json.dumps({"reason": vi.RESET_ERASURE, "drop": vi.DROP_PENDING})
_PG_ROW = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, detail, actor, "
    "written_at) VALUES ($1, $2, $3, $4, $5::jsonb, 'test', "
    "'epoch'::timestamptz + $6::bigint * interval '1 millisecond')"
)
_CH_ROW = (
    "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, detail, actor, "
    "written_at) SELECT {org:String}, {ns:String}, {slot:String}, {value:String}, "
    "{detail:String}, 'test', fromUnixTimestamp64Milli({ms:Int64})"
)


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    client = get_client()
    await client.connect()
    try:
        yield client
    finally:
        await client.disconnect()


@contextlib.contextmanager
def _clickhouse_authority() -> Iterator[None]:
    """The ClickHouse authority for the statements inside: the state module's ClickHouse
    side of a parity check, while `pg_state` still reaches the test's database."""
    held = settings.storage_authority
    settings.storage_authority = "clickhouse"
    try:
        yield
    finally:
        settings.storage_authority = held


@contextlib.asynccontextmanager
async def _session(dsn: str) -> AsyncIterator[Any]:
    """A connection of its own, for a transaction the test holds open."""
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        await pg.init_connection(conn)
        yield conn
    finally:
        await conn.close()


async def _waiting(dsn: str, n: int) -> None:
    """Return once `n` sessions of the database wait on a lock."""
    async with _session(dsn) as conn:
        for _ in range(400):
            got = await conn.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() AND wait_event_type = 'Lock'"
            )
            if got >= n:
                return
            await asyncio.sleep(0.025)
    raise AssertionError(f"{n} sessions never waited on a lock")


async def _rows(org: str) -> dict[tuple[str, str], Any]:
    rows = await pg.fetch(
        "SELECT namespace, slot, value, detail, written_at FROM loom.chunk_vector_state "
        "WHERE org = $1",
        org,
    )
    return {(r["namespace"], r["slot"]): r for r in rows}


def _stamp(ms: int) -> str:
    """A time as a writer stamps it."""
    at = datetime.fromtimestamp(ms / 1000, UTC)
    return at.strftime("%Y-%m-%d %H:%M:%S.") + f"{ms % 1000:03d}"


async def test_a_reset_waits_for_an_erasures_pending_drop_and_is_not_written(dsn: str) -> None:
    org = unique_org("cvs")
    async with _session(dsn) as erasure:
        tx = erasure.transaction()
        await tx.start()
        await erasure.execute(
            pg_state.WRITE_RESET, org, ["a"], pg_state.encoded(_PENDING), "erasure"
        )
        set_reset = asyncio.create_task(
            pg_state.write_reset(org, ["a"], detail='{"reason": "set"}', actor="op")
        )
        await _waiting(dsn, 1)
        assert not set_reset.done()
        await tx.commit()
        await set_reset
    held = await _rows(org)
    assert held[("a", "reset")]["detail"] == json.loads(_PENDING)
    # The erasure's own reset, which carries `drop`, is written over it.
    done = json.dumps({"reason": vi.RESET_ERASURE, "drop": vi.DROP_DONE})
    await pg_state.write_reset(org, ["a"], detail=done, actor="erasure")
    assert (await _rows(org))[("a", "reset")]["detail"] == json.loads(done)


async def test_a_reset_is_written_over_any_reset_but_a_pending_drop(dsn: str) -> None:
    """A held `{"reason": "erasure"}` (a raced write's reset) and a held `{}` are not
    pending: a condition that compared `->>` values would read NULL there and skip."""
    org, at = unique_org("cvs"), int(time.time() * 1000) - 60_000
    held = {"plain": {"reason": vi.RESET_ERASURE}, "empty": {}, "pending": json.loads(_PENDING)}
    for ns, detail in held.items():
        await pg.execute(_PG_ROW, org, ns, vi.METHOD, vi.HNSW, {}, at)
        await pg.execute(_PG_ROW, org, ns, vi.RESET, "", detail, at)
    await pg_state.write_reset(org, list(held), detail='{"reason": "set"}', actor="op")
    rows = await _rows(org)
    assert {ns: rows[(ns, vi.RESET)]["detail"] for ns in held} == {
        "plain": {"reason": "set"},
        "empty": {"reason": "set"},
        "pending": json.loads(_PENDING),
    }
    await pg_state.write_reset_every_index(detail='{"reason": "reembed"}', actor="rebuild")
    rows = await _rows(org)
    assert {ns: rows[(ns, vi.RESET)]["detail"] for ns in held} == {
        "plain": {"reason": "reembed"},
        "empty": {"reason": "reembed"},
        "pending": json.loads(_PENDING),
    }


async def test_a_layered_write_keeps_a_fill_start_another_writer_committed(dsn: str) -> None:
    org = unique_org("cvs")
    await pg_state.write_build(
        org, "a", vi.BUILDING, detail='{"phase": "drop"}', stamp=[vi.STARTED_AT], actor="build"
    )
    fill = pg_state.encoded('{"phase": "fill"}')
    async with _session(dsn) as filler:
        tx = filler.transaction()
        await tx.start()
        await filler.execute(
            pg_state.WRITE_BUILD,
            org,
            "a",
            vi.BUILDING,
            fill,
            list(vi.BUILD_TIMES),
            [vi.FILL_STARTED_AT],
            "build",
        )
        other = asyncio.create_task(
            pg_state.write_build(
                org,
                "a",
                vi.BUILDING,
                detail='{"phase": "catch_up"}',
                keep=(vi.FILL_STARTED_AT, *vi.BUILD_TIMES),
                actor="build",
            )
        )
        await _waiting(dsn, 1)
        stamped = await filler.fetchrow(
            "SELECT detail FROM loom.chunk_vector_state WHERE org = $1", org
        )
        await tx.commit()
        await other
    detail = (await _rows(org))[("a", vi.BUILD)]["detail"]
    assert detail["phase"] == "catch_up"
    assert detail[vi.FILL_STARTED_AT] == stamped["detail"][vi.FILL_STARTED_AT]
    assert detail[vi.STARTED_AT] == stamped["detail"][vi.STARTED_AT]
    assert vi.stamp_ms(detail[vi.FILL_STARTED_AT]) is not None


async def test_a_version_follows_a_held_row_ahead_of_the_clock(dsn: str) -> None:
    org = unique_org("cvs")
    ahead = int(time.time() * 1000) + 3_600_000
    await pg.execute(_PG_ROW, org, "a", vi.METHOD, vi.HNSW, {}, ahead)
    await pg_state.write_method(org, "a", vi.BRUTE_FORCE, actor="op")
    await pg_state.write_method(org, "a", vi.HNSW, actor="op")
    rows, _now = await pg_state.read_slots([vi.METHOD], org=org)
    assert [(r["value"], r["written_ms"]) for r in rows] == [(vi.HNSW, ahead + 2)]
    await pg_state.write_reset(org, ["a", "b"], detail='{"reason": "set"}', actor="op")
    held = await pg.fetch(
        "SELECT extract(microseconds FROM written_at)::bigint % 1000 AS sub "
        "FROM loom.chunk_vector_state WHERE org = $1",
        org,
    )
    assert {r["sub"] for r in held} == {0}  # every version a whole millisecond


async def test_a_purge_window_closes_as_clickhouses_and_is_only_ever_pulled_in(
    dsn: str, ch: Any
) -> None:
    """The same requests through Postgres's statement and ClickHouse's: a window from
    now, a sooner `due_by`, a later one and none that leave the held close, a held close
    that has passed or is no time, which a new window replaces, and a `due_by` already
    past, which is the close written."""
    org, now = unique_org("cvs"), int(time.time() * 1000)
    hour = 3_600_000
    # A `due_by` of whole seconds: ClickHouse's driver binds a time to the second.
    second = now // 1000 * 1000

    async def request(ns: str, due_by_ms: int | None) -> None:
        due_by = None if due_by_ms is None else vi.from_epoch_ms(due_by_ms)
        await pg_state.write_purge_due(org, ns, window_s=3_600, due_by=due_by, actor="w")
        await ch.execute(
            index_state.sql(DOCUMENT_INDEX).write_purge_due,
            params={"org": org, "ns": ns, "window": 3_600, "due_by": due_by, "actor": "w"},
            settings=index_state.STATE_WRITE_SETTINGS,
        )

    async def closes(ns: str) -> tuple[str, str]:
        held = await ch.query_one(
            "SELECT argMax(detail, written_at) AS d FROM loom.chunk_vector_state "
            "WHERE org = {org:String} AND namespace = {ns:String} AND slot = 'purge_due'",
            {"org": org, "ns": ns},
        )
        pg_due = (await _rows(org))[(ns, vi.PURGE_DUE)]["detail"]["due_at"]
        return pg_due, json.loads(held["d"])["due_at"]

    await request("a", None)
    pg_due, ch_due = await closes("a")
    assert len(pg_due) == len(ch_due) == len("2026-01-01 00:00:00.000")
    elapsed = int(time.time() * 1000) - now
    assert abs(vi.stamp_ms(pg_due) - vi.stamp_ms(ch_due)) <= elapsed
    assert 0 <= vi.stamp_ms(pg_due) - (now + hour) <= elapsed
    for due_by in (second + hour // 6, second + hour // 3, None):  # pulled in, then left
        await request("a", due_by)
        assert await closes("a") == (_stamp(second + hour // 6),) * 2

    for ns, held in (("b", _stamp(now - 1_000)), ("c", "no time")):
        await _write_both(ch, org, [(ns, vi.PURGE_DUE, "", {"due_at": held}, now - 5_000)])
        await request(ns, None)
        pg_due, ch_due = await closes(ns)
        assert abs(vi.stamp_ms(pg_due) - vi.stamp_ms(ch_due)) <= int(time.time() * 1000) - now
        assert vi.stamp_ms(pg_due) >= now + hour

    await request("a", second - hour)  # a removal past its deadline
    assert await closes("a") == (_stamp(second - hour),) * 2

    await pg_state.write_purge(org, "a", actor="w")
    state = await pg_state.build_state(org, "a")
    assert state.purge_age_ms is not None and 0 <= state.purge_age_ms < 60_000
    assert state.purge_due_past_ms is not None and state.purge_due_past_ms >= hour


@contextlib.asynccontextmanager
async def _holding(dsn: str, org: str, namespace: str) -> AsyncIterator[Any]:
    """A transaction that holds the namespace's reset row locked until it commits."""
    async with _session(dsn) as session:
        await session.execute("BEGIN")
        await session.execute(
            "SELECT 1 FROM loom.chunk_vector_state WHERE org = $1 AND namespace = $2 "
            "AND slot = 'reset' FOR UPDATE",
            org,
            namespace,
        )
        yield session


async def test_resets_of_one_set_in_either_order_queue_without_a_deadlock(dsn: str) -> None:
    """The statement is sent with the names in both orders, as `write_reset` would not
    send them. The reset of "a", "b" queues first on "a"; the reset of "b", "a" then
    queues behind it. Locked in the order given, the second would hold "b" while the
    first, given "a", waits for it, and Postgres would abort one with 40P01."""
    org = unique_org("cvs")
    detail = pg_state.encoded('{"reason": "set"}')
    await pg_state.write_reset(org, ["a", "b"], detail='{"reason": "set"}', actor="op")
    async with _holding(dsn, org, "a") as holder:
        first = asyncio.create_task(pg.execute(pg_state.WRITE_RESET, org, ["a", "b"], detail, "op"))
        await _waiting(dsn, 1)
        second = asyncio.create_task(
            pg.execute(pg_state.WRITE_RESET, org, ["b", "a"], detail, "op")
        )
        await _waiting(dsn, 2)
        await holder.execute("COMMIT")
        await asyncio.gather(first, second)


async def test_a_reset_of_an_org_and_of_every_index_lock_in_one_order(dsn: str) -> None:
    """Two names that the database's default collation and "C" sort apart: the reset of
    the org's names and the reset of every index both lock in "C" order, so neither
    holds the row the other waits on."""
    org = unique_org("cvs")
    names = ["ab", "a-c"]
    default = [
        r[0] for r in await pg.fetch("SELECT n FROM unnest($1::text[]) AS n ORDER BY n", names)
    ]
    in_c = sorted(names, key=lambda n: n.encode())
    assert default != in_c, "the database's collation sorts these names as C does"
    for ns in names:
        await pg_state.write_method(org, ns, vi.HNSW, actor="op")
    await pg_state.write_reset(org, names, detail='{"reason": "set"}', actor="op")
    async with _holding(dsn, org, in_c[0]) as holder:
        every = asyncio.create_task(
            pg_state.write_reset_every_index(detail='{"reason": "reembed"}', actor="rebuild")
        )
        await _waiting(dsn, 1)
        one_org = asyncio.create_task(
            pg_state.write_reset(org, default, detail='{"reason": "erasure"}', actor="erasure")
        )
        await _waiting(dsn, 2)
        await holder.execute("COMMIT")
        await asyncio.gather(every, one_org)


# --- Parity with ClickHouse's statements on the same rows ---


def _parity_rows(now: int) -> list[tuple[str, str, str, dict[str, Any], int]]:
    """(namespace, slot, value, detail, written_ms): every slot and the edge cases."""
    reset_a = now - 90_000
    return [
        ("a", vi.METHOD, vi.HNSW, {}, now - 100_000),
        ("a", vi.RESET, "", {"reason": vi.RESET_SET}, reset_a),
        (
            "a",
            vi.BUILD,
            vi.READY,
            {
                "reset": reset_a,
                "model": "m",
                "width": 3,
                "graph_bytes": 1000,
                vi.STARTED_AT: _stamp(now - 95_000),
                vi.READY_AT: _stamp(now - 80_000),
                vi.FILL_STARTED_AT: _stamp(now - 85_000),
                vi.AUDITED_AT: "not a time",
                "cursor": "doc-9",
                "recall": {"left": ["k1", "k2"], "hits": 3, "wanted": 10},
            },
            now - 10_000,
        ),
        ("b", vi.METHOD, vi.BRUTE_FORCE, {}, now - 50_000),
        ("b", vi.BUILD, vi.OFF, {}, now - 40_000),
        ("c", vi.METHOD, vi.HNSW, {}, now - 200_000),
        ("c", vi.RESET, "", json.loads(_PENDING), now - 30_000),
        ("d", vi.RESET, "", {"reason": vi.RESET_ERASURE}, now - 20_000),
        ("e", vi.METHOD, vi.HNSW, {}, now - 300_000),
        (
            "e",
            vi.BUILD,
            vi.BUILDING,
            {
                "phase": vi.PHASE_FILL,
                vi.FILL_STARTED_AT: _stamp(now - 30_000),
                vi.DROPPED_AT: _stamp(now - 40_000),
                "graph_bytes": 5,
            },
            now - 25_000,
        ),
        ("f", vi.METHOD, vi.HNSW, {}, now - 300_000),
        (
            "f",
            vi.BUILD,
            vi.BUILDING,
            {vi.READY_AT: _stamp(now - 1_000), "graph_bytes": 12, vi.FILL_STARTED_AT: "garbage"},
            now - 5_000,
        ),
        ("g", vi.BUILD, vi.READY, {"graph_bytes": 7, vi.READY_AT: _stamp(now)}, now - 5_000),
        ("a", vi.PURGE, "", {}, now - 50_000),
        ("a", vi.PURGE_DUE, "", {"due_at": _stamp(now + 60_000)}, now - 40_000),
        ("e", vi.PURGE_DUE, "", {"due_at": "no time"}, now - 3_000),
        ("h", vi.PURGE, "", {}, now - 1_000),  # a purge row alone
        # Postings only: ClickHouse's build read gives each an all-empty IndexState.
        (
            "t",
            terms.TERMS,
            terms.COMPLETE,
            {
                "reset": now - 70_000,
                "phase": terms.PHASE_SWEEP,
                terms.CHECKED_AT: _stamp(now - 60_000),
                vi.FILL_STARTED_AT: _stamp(now - 125_000),
                "checked": {"missing": 0, "suspects": 0},
            },
            now - 60_000,
        ),
        ("t", terms.TERMS_RESET, "", {}, now - 70_000),
        (
            "u",
            terms.TERMS,
            terms.FILLING,
            {
                "reset": 0,
                "phase": terms.PHASE_SWEEP,
                "cursor": ["doc-1", 3],
                "suspects": ["11", "12", "13"],
                terms.SUSPECTS_AT: _stamp(now - 1_000),
                vi.FILL_STARTED_AT: "garbage",
            },
            now - 2_000,
        ),
    ]


async def _write_both(
    ch: Any, org: str, rows: list[tuple[str, str, str, dict[str, Any], int]]
) -> None:
    for ns, slot, value, detail, ms in rows:
        await pg.execute(_PG_ROW, org, ns, slot, value, detail, ms)
        params = {"org": org, "ns": ns, "slot": slot, "value": value, "ms": ms}
        await ch.execute(_CH_ROW, params | {"detail": json.dumps(detail)})


def _assert_close(a: Any, b: Any, slack_ms: int, ages: tuple[str, ...]) -> None:
    """Two states equal but for their ages, each within `slack_ms` of the other's."""
    blank = {f: 0 for f in ages} | {"ages_ms": {}}
    if "build_written_at" in a._fields:
        purges = ("purge_age_ms", "purge_due_age_ms", "purge_due_past_ms")
        blank |= {"build_written_at": None} | dict.fromkeys(purges)
        assert as_aware_utc(a.build_written_at) == as_aware_utc(b.build_written_at)
        for field in purges:
            x, y = getattr(a, field), getattr(b, field)
            assert (x is None) == (y is None), field
            assert x is None or abs(x - y) <= slack_ms, field
    assert a._replace(**blank) == b._replace(**blank)
    for field in ages:
        assert abs(getattr(a, field) - getattr(b, field)) <= slack_ms, field
    assert a.ages_ms.keys() == b.ages_ms.keys()
    for key in a.ages_ms:
        assert abs(a.ages_ms[key] - b.ages_ms[key]) <= slack_ms, key


async def test_the_reads_answer_as_clickhouses_statements_on_the_same_rows(
    dsn: str, ch: Any
) -> None:
    org, now = unique_org("cvs"), int(time.time() * 1000)
    rows = _parity_rows(now)
    await _write_both(ch, org, rows)
    names = sorted({r[0] for r in rows})
    index_slots = (vi.METHOD, vi.RESET, vi.BUILD, vi.PURGE, vi.PURGE_DUE)
    built = sorted({r[0] for r in rows if r[1] in index_slots})
    ages = ("method_age_ms", "build_age_ms")

    started = time.monotonic()
    with _clickhouse_authority():
        ch_one = {ns: await index_state.build_state(DOCUMENT_INDEX, org, ns) for ns in names}
        ch_org = await index_state.org_build_states(DOCUMENT_INDEX, org)
        ch_all = [s for s in await index_state.build_states(DOCUMENT_INDEX) if s.org == org]
    pg_one = {ns: await pg_state.build_state(org, ns) for ns in names}
    pg_org = await pg_state.org_build_states(org)
    pg_all = await pg_state.build_states()
    slack = int((time.monotonic() - started) * 1000) + 5

    for ns in names:  # a postings-only namespace is the empty state in both
        _assert_close(ch_one[ns], pg_one[ns], slack, ages)
    for ch_states, pg_states in ((ch_org, pg_org), (ch_all, pg_all)):
        # ClickHouse also gives an all-empty state for each postings-only namespace.
        assert {s.namespace for s in ch_states} == set(names)
        kept = [s for s in ch_states if s.namespace in built]
        assert [s.namespace for s in pg_states] == [s.namespace for s in kept] == built
        for a, b in zip(kept, pg_states, strict=True):
            _assert_close(a, b, slack, ages)
    assert pg_one["c"].reset_pending and not pg_one["d"].reset_pending
    assert pg_one["a"].names(model="m", width=3)
    assert pg_one["a"].purge_due_past_ms is not None and pg_one["a"].purge_due_past_ms < 0
    assert pg_one["e"].purge_due_age_ms is not None and pg_one["e"].purge_due_past_ms is None
    assert pg_one["h"].purge_age_ms is not None

    with _clickhouse_authority():
        assert await index_state.read_pending_drops(DOCUMENT_INDEX, org) == ["c"]
    assert await pg_state.pending_drops(org) == ["c"]

    started = time.monotonic()
    with _clickhouse_authority():
        waits = [
            await index_state.read_fill_wait(DOCUMENT_INDEX, org, None),
            await index_state.read_fill_wait(DOCUMENT_INDEX, org, ["a", "e"]),
            await index_state.read_fill_wait(DOCUMENT_INDEX, org, ["f"]),
            await steps_memory.chunk_terms_fill_wait_seconds(org, None),
            await steps_memory.chunk_terms_fill_wait_seconds(org, ["t"]),
        ]
    limit = vi.FILL_TIME_LIMIT_SECONDS
    pg_waits = [
        await pg_state.fill_wait_seconds(org, None, slot=vi.BUILD, limit_s=limit),
        await pg_state.fill_wait_seconds(org, ["a", "e"], slot=vi.BUILD, limit_s=limit),
        await pg_state.fill_wait_seconds(org, ["f"], slot=vi.BUILD, limit_s=limit),
        await pg_state.fill_wait_seconds(org, None, slot=terms.TERMS, limit_s=terms.FENCE_SECONDS),
        await pg_state.fill_wait_seconds(org, ["t"], slot=terms.TERMS, limit_s=terms.FENCE_SECONDS),
    ]
    slack_s = time.monotonic() - started + 0.005
    assert waits[2] == pg_waits[2] == limit  # a fill start that is no time
    assert waits[3] == pg_waits[3] == terms.FENCE_SECONDS  # nor is "garbage"
    assert 0 < pg_waits[4] <= 5.0  # what is left of the fence since "t"'s fill start
    for a, b in zip(waits, pg_waits, strict=True):
        assert abs(a - b) <= slack_s

    # The graph bytes of the ready hnsw indexes: "a" and "f"; "g" has no method row.
    scoped = index_state.sql(DOCUMENT_INDEX).graph_bytes + " AND org = {org:String}"
    assert int((await ch.query_one(scoped, {"org": org}))["bytes"]) == 1012
    assert await pg_state.graph_bytes_held() == 1012
    assert await pg_state.graph_bytes_held(leave_out=(org, "a")) == 12

    started = time.monotonic()
    model = "m"
    with _clickhouse_authority():
        ch_terms = {ns: await terms_store.state(org, ns, model=model) for ns in ("t", "u")}
    pg_rows, pg_now = await pg_state.read_slots((terms.TERMS, terms.TERMS_RESET), org=org)
    slack = int((time.monotonic() - started) * 1000) + 5
    pg_terms = {r["namespace"]: terms.terms_state(r) for r in terms.terms_rows(pg_rows, pg_now)}
    for ns in ("t", "u"):
        _assert_close(ch_terms[ns], pg_terms[ns], slack, ("age_ms",))
    assert pg_terms["t"].reset == now - 70_000
    assert pg_terms["u"].suspects() == [11, 12, 13]

    # The pass's read of every namespace samples the suspects: the step is the same.
    sampled, sampled_now = await pg_state.read_slots(
        (terms.TERMS, terms.TERMS_RESET), sample="suspects"
    )
    brief = {r["namespace"]: terms.terms_state(r) for r in terms.terms_rows(sampled, sampled_now)}
    assert brief["u"].detail["suspects"] == ["11"]
    for ns in ("t", "u"):
        assert brief[ns].step(below_age_ms=10**9) == pg_terms[ns].step(below_age_ms=10**9)


async def test_a_layered_detail_is_clickhouses_merge(dsn: str, ch: Any) -> None:
    """keep, then the writer's detail, then the stamps, nested objects and nulls kept as
    the writer wrote them, for a `build` and a `terms` row."""
    org = unique_org("cvs")
    first = {"phase": "drop", "keep_me": "x"}
    second = {
        "phase": "fill",
        "recall": {"left": ["k1", None], "hits": 3, "wanted": 10},
        "cursor": "doc-2",
        "nothing": None,
        vi.STARTED_AT: "overwritten by the writer",
        "nested": {"a": None, "b": {"c": 1.5}},
    }
    keep = (vi.FILL_STARTED_AT, vi.STARTED_AT, vi.READY_AT, "keep_me", "absent")
    for slot in (vi.BUILD, terms.TERMS):
        for detail, kept, stamped in (
            (first, (), (vi.STARTED_AT, vi.FILL_STARTED_AT)),
            (second, keep, (vi.READY_AT,)),
        ):
            args = {"detail": json.dumps(detail), "keep": kept, "stamp": stamped, "actor": "w"}
            if slot == vi.BUILD:
                await pg_state.write_build(org, slot, "v", **args)
                with _clickhouse_authority():
                    await index_state.write_build(DOCUMENT_INDEX, org, slot, "v", **args)
            else:
                await pg_state.write_terms(org, slot, "v", **args)
                with _clickhouse_authority():
                    await terms_store.write_terms(org, slot, "v", **args)
        pg_detail = (await _rows(org))[(slot, slot)]["detail"]
        held = await ch.query_one(
            "SELECT argMax(detail, written_at) AS d FROM loom.chunk_vector_state "
            "WHERE org = {org:String} AND namespace = {ns:String}",
            {"org": org, "ns": slot},
        )
        ch_detail = json.loads(held["d"])
        stamps = (vi.FILL_STARTED_AT, vi.READY_AT)
        for d in (pg_detail, ch_detail):
            assert all(vi.stamp_ms(d.pop(key)) is not None for key in stamps)
        want = {**second, "keep_me": "x", vi.STARTED_AT: "overwritten by the writer"}
        assert pg_detail == ch_detail == want


async def test_the_build_slot_reads_walk_no_postings_row(dsn: str) -> None:
    org, at = unique_org("cvs"), int(time.time() * 1000)
    for i in range(1000):
        await pg.execute(_PG_ROW, org, f"p{i:04d}", terms.TERMS, terms.COMPLETE, {}, at)
    await pg.execute(_PG_ROW, org, "a", vi.METHOD, vi.HNSW, {}, at)
    await pg.execute(_PG_ROW, org, "a", vi.RESET, "", {"reason": "set"}, at)
    await pg.execute(_PG_ROW, org, "a", vi.BUILD, vi.READY, {"graph_bytes": 9}, at)
    await pg.execute("ANALYZE loom.chunk_vector_state")
    assert [s.namespace for s in await pg_state.build_states()] == ["a"]
    assert [s.namespace for s in await pg_state.org_build_states(org)] == ["a"]
    assert await pg_state.graph_bytes_held() == 9
    for statement, args in (
        (pg_state.BUILD_STATES, ()),
        (pg_state.ORG_BUILD_STATES, (org,)),
        (pg_state.BUILD_STATE, (org, "a")),
        (pg_state.PENDING_DROPS, (org,)),
        (pg_state.GRAPH_BYTES, ()),
    ):
        plan = "\n".join(r[0] for r in await pg.fetch(f"EXPLAIN {statement}", *args))
        assert "chunk_vector_state_build" in plan, plan
    state = await pg_state.read_state(org)
    assert len(state) == 1003 and set(state[0]) == {"namespace", "slot", "value"}


async def test_a_chunk_key_postgres_cannot_store_is_kept_exactly(dsn: str, ch: Any) -> None:
    """A NUL and a lone surrogate in a cursor and in sampled keys. ClickHouse keeps the
    NUL alike; its merge refuses a lone surrogate, which Postgres keeps too."""
    org = unique_org("cvs")
    nul, lone = "doc\x00one", "doc\ud800two"
    build = {"cursor": nul, "recall": {"left": [nul, lone, "plain"], "hits": 1, "wanted": 2}}
    walked = {"reset": 0, "phase": terms.PHASE_SWEEP, "cursor": [nul, 3]}
    await pg_state.write_build(
        org, "a", vi.BUILDING, detail=json.dumps(build), stamp=[vi.STARTED_AT], actor="build"
    )
    await pg_state.write_terms(org, "a", terms.FILLING, detail=json.dumps(walked), actor="w")
    pg_build = (await pg_state.build_state(org, "a")).detail
    assert vi.stamp_ms(pg_build.pop(vi.STARTED_AT)) is not None
    assert pg_build == build
    with_nul = {"cursor": nul, "recall": {"left": [nul, "plain"], "hits": 1, "wanted": 2}}
    text = json.dumps(with_nul)
    await pg_state.write_build(org, "n", vi.BUILDING, detail=text, actor="b")
    with _clickhouse_authority():
        await index_state.write_build(DOCUMENT_INDEX, org, "n", vi.BUILDING, detail=text, actor="b")
        assert (await index_state.build_state(DOCUMENT_INDEX, org, "n")).detail == with_nul
    assert (await pg_state.build_state(org, "n")).detail == with_nul
    rows, now = await pg_state.read_slots([terms.TERMS], org=org, namespace="a")
    assert terms.terms_state(terms.terms_rows(rows, now)[0]).cursor() == (nul, 3)
    # Written again over the encoded row, beside the times it keeps and stamps.
    await pg_state.write_build(
        org,
        "a",
        vi.BUILDING,
        detail=json.dumps(build),
        keep=[vi.STARTED_AT],
        stamp=[vi.FILL_STARTED_AT],
        actor="build",
    )
    again = (await pg_state.build_state(org, "a")).detail
    assert again[vi.STARTED_AT] and again[vi.FILL_STARTED_AT]
    assert {
        k: v for k, v in again.items() if k not in vi.BUILD_TIMES + (vi.FILL_STARTED_AT,)
    } == build
    await pg_state.write_reset(org, ["a"], detail='{"reason": "set"}', actor="op")
    assert (await pg_state.build_state(org, "a")).reset_reason == vi.RESET_SET


async def test_a_name_postgres_cannot_store_has_no_state(dsn: str) -> None:
    org, bad = unique_org("cvs"), "ns\x00"
    await pg_state.write_reset(org, [bad, "a"], detail='{"reason": "set"}', actor="actor\x00")
    await pg_state.write_method(org, bad, vi.HNSW, actor="op")
    await pg_state.write_build(org, bad, vi.READY, detail="{}", actor="b")
    await pg_state.write_terms(org, bad, terms.COMPLETE, detail="{}", actor="w")
    await pg_state.write_terms_reset(org, bad, actor="w")
    rows = await _rows(org)
    assert list(rows) == [("a", vi.RESET)]
    assert (await pg_state.build_state(org, bad)).reset == 0
    assert await pg_state.fill_wait_seconds(org, [bad], slot=vi.BUILD, limit_s=120) == 0.0
    assert await pg_state.read_state("org\x00") == []


async def test_booting_processes_copy_the_clickhouse_state_once(dsn: str, ch: Any) -> None:
    """Eight processes boot together on the state a ClickHouse-only deployment left: one
    walks, each copied row holds ClickHouse's newest version to the millisecond and its
    detail exactly, a row whose names Postgres cannot store is left out, every boot
    returns once the copy has ended, and a later boot copies nothing."""
    org, now = unique_org("cvs-copy"), int(time.time() * 1000)
    nul = "doc\x00one"
    build = {"reset": now - 4000, "cursor": [nul, 3], "rows": 2}
    left = [
        ("a", vi.METHOD, vi.BRUTE_FORCE, {}, now - 9000),  # an older version of the slot
        ("a", vi.METHOD, vi.HNSW, {}, now - 5000),
        ("a", vi.RESET, "", {"reason": "set"}, now - 4000),
        ("a", vi.BUILD, vi.READY, build, now - 3000),
        ("a", terms.TERMS, terms.COMPLETE, {"cursor": [nul, 7]}, now - 2000),
        ("b\x00", vi.METHOD, vi.HNSW, {}, now - 1000),
    ]
    for ns, slot, value, detail, ms in left:
        params = {"org": org, "ns": ns, "slot": slot, "value": value, "ms": ms}
        await ch.execute(_CH_ROW, params | {"detail": json.dumps(detail)})

    copied = await asyncio.gather(*(vector_state_boot.copy_at_boot(ch) for _ in range(8)))

    assert len([n for n in copied if n]) == 1  # one walker; the others waited
    held, _now_ms = await pg_state.read_slots(
        (vi.METHOD, vi.RESET, vi.BUILD, terms.TERMS, terms.TERMS_RESET), org=org
    )
    assert [
        (r["namespace"], r["slot"], r["value"], r["detail"], r["written_ms"]) for r in held
    ] == [
        ("a", vi.BUILD, vi.READY, build, now - 3000),
        ("a", vi.METHOD, vi.HNSW, {}, now - 5000),
        ("a", vi.RESET, "", {"reason": "set"}, now - 4000),
        ("a", terms.TERMS, terms.COMPLETE, {"cursor": [nul, 7]}, now - 2000),
    ]
    # The copied build row still names its reset: the build does not begin again.
    state = await pg_state.build_state(org, "a")
    assert state.reset == build["reset"] and state.build == vi.READY
    marker = await pg.fetchrow("SELECT ended_at FROM loom.chunk_vector_state_copy WHERE id")
    assert marker["ended_at"] is not None
    assert await vector_state_boot.copy_at_boot(ch) == 0


# Chunks of one namespace whose every source_uri holds a NUL, ten to a document.
_NUL_CHUNKS = (
    "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, "
    "embedding_model, embedding_dim, embedding, doc_version, agent, user_id, session_id) "
    "SELECT {org:String}, {ns:String}, concat('doc://', char(0), toString(intDiv(number, 10))), "
    "number % 10, concat('chunk ', toString(number)), {model:String}, {dim:UInt16}, "
    "arrayMap(i -> toFloat32(cityHash64(number, i) % 2000) / 1000 - 1, range({dim:UInt16})), "
    "1, 'writer', '-', '-' FROM numbers({n:UInt32})"
)


async def test_a_namespace_whose_chunk_keys_hold_a_nul_builds_to_ready(dsn: str, ch: Any) -> None:
    """The build's cursor and recall sample copy chunk keys: a NUL in every one is kept
    in Postgres, and the build reaches `ready` with every chunk in the index."""
    org, model = unique_org("cvs-nul"), "cvs-nul-model"
    width = await index_state.declared_width(DOCUMENT_INDEX)
    assert width, "the index table declares no vector index"
    params = {"org": org, "ns": "docs", "model": model, "dim": width, "n": 300}
    await ch.execute(_NUL_CHUNKS, params)
    await _vector_index.set_method(org, "docs")

    state = await _vector_index.build_until_ready(org, "docs", model=model)

    assert state.build == vi.READY and state.detail["rows"] == 300
    held = await pg_state.build_state(org, "docs")
    assert held.build == vi.READY and held.detail == state.detail
