"""Under the Postgres authority a commit judges with no generation lock and takes its
namespace's generation row only in its one write statement, while the row still holds
the generation the commit judged (`pg_memory._JUDGE`, `pg_memory._WRITE`). A write that
misses judges again holding the row, and rolls back to before the judgement to wait for
a head another commit holds; a redaction locks the key's head before it advances the
row. On a Postgres database of the test's own (LOOM_PG_DSN)."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.memory.domain import suite_gate as suites
from server.memory.store import pg_memory, suite_gate
from server.memory.store.pg_publish import audit_row_for
from server.memory.store.rows import build_first_version_row, next_version
from server.settings import settings
from tests.integration._eventually import eventually
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

ORG, NS = "o", "ns"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async def no_suites(rows: Any, ch: Any) -> Any:
        return suites.SuiteAnswer(answered=frozenset(suites.pairs(suites.newest(rows))))

    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "cell", "")
        # Three commits at once and the test's own reads.
        monkeypatch.setattr(settings, "pg_pool_max_size", 6)
        # Wide enough that only the test's own holds decide the order.
        monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 20_000)
        monkeypatch.setattr(settings, "pg_admission_deadline_ms", 30_000)
        monkeypatch.setattr(suite_gate, "read", no_suites)  # no required suite covers these keys
        try:
            yield target
        finally:
            await pg.close_pool()


def _row(key: str, **over: Any) -> dict[str, Any]:
    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    new = {
        "org": ORG,
        "namespace": NS,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": key,
        "memory_type": "episodic",
        "value": f'"{key}"',
        "confidence": 0.9,
        "actor": "human:test",
        "source_class": "user",
        "content_sha256": hashlib.sha256(key.encode()).hexdigest(),
        "version": next_version(),
        **over,
    }
    return build_first_version_row(new, now=now)


async def _commit(
    *keys: str, request: str = "", admission: pg_memory.Admission | None = None, **over: Any
) -> pg_memory.Committed:
    """Commit a new version of each of `keys` together, as request `request` (the first
    key when empty)."""
    rows = [_row(key, **over) for key in keys]
    audits = [audit_row_for(row, request_id="", writer="") for row in rows]
    return await pg_memory.commit_versions(
        rows,
        audits,
        writer="human:test",
        rules={},
        admission=admission,
        request_id=request or keys[0],
    )


def _around_writes(
    monkeypatch: pytest.MonkeyPatch,
    before: Callable[[str], Awaitable[None]],
    after: Callable[[str], Awaitable[None]] | None = None,
) -> None:
    """Await `before(request)` ahead of each commit's write statement and `after(request)`
    once it answered, inside the commit's transaction; `request` is the commit's request
    id."""
    transaction = pg.transaction

    class Held:
        def __init__(self, conn: Any) -> None:
            self.conn = conn

        def __getattr__(self, name: str) -> Any:
            return getattr(self.conn, name)

        async def fetch(self, sql: str, *args: Any) -> Any:
            if sql != pg_memory._WRITE:
                return await self.conn.fetch(sql, *args)
            fields = len(pg_memory._WriteArgs._fields)
            request = pg_memory._WriteArgs(*args[:fields]).request_ids[0]
            await before(request)
            answer = await self.conn.fetch(sql, *args)
            if after is not None:
                await after(request)
            return answer

    @contextlib.asynccontextmanager
    async def held_transaction(*a: Any, **kw: Any) -> AsyncIterator[Any]:
        async with transaction(*a, **kw) as conn:
            yield Held(conn)

    monkeypatch.setattr(pg, "transaction", held_transaction)


async def _seqs() -> dict[str, int]:
    """Each request's last revision seq."""
    rows = await pg.fetch(
        "SELECT request_id, max(seq) AS seq FROM loom.memory_revisions "
        "WHERE org = $1 AND namespace = $2 GROUP BY request_id",
        ORG,
        NS,
    )
    return {r["request_id"]: int(r["seq"]) for r in rows}


async def _waiting_on(table: str) -> bool:
    """Whether a statement on `table` waits for a lock."""
    return bool(
        await pg.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
            "AND wait_event_type = 'Lock' AND position($1 IN query) > 0",
            f"loom.{table}",
        )
    )


async def test_a_commit_another_lands_beside_writes_at_the_next_generation(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another commit of the namespace lands between this one's judgement and its write:
    the write finds the generation moved and writes nothing, and the commit judges again
    in its transaction and lands at the next generation."""
    await _commit("first")
    writes: list[str] = []

    async def before(key: str) -> None:
        writes.append(key)
        if writes == ["late"]:
            await _commit("between")

    _around_writes(monkeypatch, before)
    await _commit("late")
    assert writes == ["late", "between", "late"]
    assert await _seqs() == {"first": 1, "between": 2, "late": 3}
    assert await pg_memory.generation(ORG, NS) == 3


async def test_three_writers_of_a_new_key_land_in_turn(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`late` judges key k, which has no head, at generation 1. `holder` then writes k,
    holding the generation row and k's new head uncommitted, and late's write waits on
    the row. Once holder commits, late's write finds the row moved and writes nothing,
    but keeps it locked; meanwhile `third` judges k, locking the head holder created, and
    its write waits on that row. late judges again holding the row, finds k held and
    rolls back to before its judgement, so third lands. late's next judgement waits on
    the head third holds, reads the generation again once it has it, and lands on its
    next write. Had late waited for k holding the row, it would wait on the head third
    holds while third waits on the row: a deadlock, and a 503 for one of them."""
    await _commit("first")
    writes: list[str] = []
    late_judged, holder_wrote, holder_ends = asyncio.Event(), asyncio.Event(), asyncio.Event()
    third: list[asyncio.Task[Any]] = []

    async def before(request: str) -> None:
        writes.append(request)
        if writes == ["late"]:
            late_judged.set()
            await holder_wrote.wait()

    async def after(request: str) -> None:
        if request == "holder":
            holder_wrote.set()
            await holder_ends.wait()
        elif request == "late" and not third:
            # late's write missed after its wait and still holds the row.
            third.append(asyncio.create_task(_commit("k", request="third")))
            await eventually(lambda: _waiting_on("scope_generations"), description="a wait")

    _around_writes(monkeypatch, before, after)
    late = asyncio.create_task(_commit("k", request="late"))
    try:
        await asyncio.wait_for(late_judged.wait(), 30)
        holder = asyncio.create_task(_commit("k", request="holder"))
        await asyncio.wait_for(holder_wrote.wait(), 30)
        await eventually(lambda: _waiting_on("scope_generations"), description="late waits")
    finally:
        holder_ends.set()
    await asyncio.wait_for(asyncio.gather(late, holder), 60)
    await asyncio.wait_for(third[0], 60)
    assert writes == ["late", "holder", "third", "late"]
    assert await _seqs() == {"first": 1, "holder": 2, "third": 3, "late": 4}
    assert await pg_memory.generation(ORG, NS) == 4


async def test_a_commit_that_finds_a_head_held_lets_go_of_its_heads_before_it_waits(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`batch` writes k2, which has no head, and k3, which has one, and its judgement
    locks k3. `new` creates k2 and lands before batch's write, which then misses; and
    `other`, judging k2 and k3, locks the head new created and waits on k3. batch judges
    again holding k3 and finds k2 held, so it rolls back to before its judgement, letting
    go of k3, and other lands; batch's next judgement waits on other's heads, reads the
    generation again once it has them, and lands on its next write. Had batch waited for
    k2 holding k3, it would wait on other while other waits on it."""
    await _commit("k3")
    writes: list[str] = []
    other: list[asyncio.Task[Any]] = []

    async def before(request: str) -> None:
        writes.append(request)
        if writes == ["batch"]:
            await _commit("k2", request="new")
            other.append(asyncio.create_task(_commit("k2", "k3", request="other")))
            await eventually(lambda: _waiting_on("memory_current"), description="other waits")

    _around_writes(monkeypatch, before)
    await asyncio.wait_for(_commit("k2", "k3", request="batch"), 60)
    await asyncio.wait_for(other[0], 60)
    assert writes == ["batch", "new", "other", "batch"]
    assert await _seqs() == {"k3": 1, "new": 2, "other": 4, "batch": 6}
    assert await pg_memory.generation(ORG, NS) == 6


async def test_a_judgement_that_waits_for_a_head_lands_on_its_first_write(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`holder` has written k, holding k's head and the generation row uncommitted, when
    `waiter` judges k: its judgement waits for the head and reads the generation at a
    snapshot from before holder's commit. The head it then locks is the one holder
    wrote, newer than that generation, so waiter reads the generation again and its
    first write lands. Fails when the commit writes at the generation of its judgement's
    snapshot, which always misses."""
    await _commit("k")
    writes: list[str] = []
    waiter: list[asyncio.Task[Any]] = []

    async def before(request: str) -> None:
        writes.append(request)

    async def after(request: str) -> None:
        if request == "holder":
            waiter.append(asyncio.create_task(_commit("k", request="waiter")))
            await eventually(lambda: _waiting_on("memory_current"), description="a wait")

    _around_writes(monkeypatch, before, after)
    await asyncio.wait_for(_commit("k", request="holder"), 60)
    await asyncio.wait_for(waiter[0], 60)
    assert writes == ["holder", "waiter"]
    assert await _seqs() == {"k": 1, "holder": 2, "waiter": 3}


async def test_a_judgement_that_waits_for_a_head_beside_a_new_key_judges_again(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`holder` has judged k, holding its head, when `batch` judges a, which has no head,
    and k: its judgement reads generation 1 and waits on k. `new` then creates a, and
    holder lands after it. batch's lock returns holder's head, newer than the generation
    it read, but a had no head at that snapshot and nothing holds it, so batch does not
    read the generation again: its write misses, and its next judgement finds new's head
    of a, which its recheck sees. The org's live count stays its two heads. Fails when
    batch reads the generation again and writes over a as a key with no head."""
    await _commit("k")
    seen: dict[str, list[str | None]] = {}
    writes: list[str] = []
    holder_judged, holder_writes = asyncio.Event(), asyncio.Event()

    def recheck(key: tuple[str, ...], head: dict[str, Any] | None) -> None:
        seen.setdefault(key[-1], []).append(None if head is None else str(head["memory_id"]))

    async def before(request: str) -> None:
        writes.append(request)
        if writes == ["holder"]:
            holder_judged.set()
            await holder_writes.wait()

    _around_writes(monkeypatch, before)
    holder = asyncio.create_task(_commit("k", request="holder"))
    await asyncio.wait_for(holder_judged.wait(), 30)
    admission = pg_memory.Admission(recheck=recheck)
    batch = asyncio.create_task(_commit("a", "k", request="batch", admission=admission))
    try:
        await eventually(lambda: _waiting_on("memory_current"), description="batch waits")
        new = await _commit("a", request="new")
    finally:
        holder_writes.set()
    await asyncio.wait_for(asyncio.gather(holder, batch), 60)
    assert seen["a"] == [None, str(new.rows[0]["memory_id"])]
    live = await pg.fetchval(
        "SELECT count(*) FROM loom.memory_current WHERE org = $1 AND row->>'tombstoned_at' IS NULL",
        ORG,
    )
    counted = await pg.fetchval(
        "SELECT sum(n) FROM loom.org_usage_counts WHERE org = $1 AND unit = 'memories'", ORG
    )
    assert live == counted == 2
    assert writes == ["holder", "new", "holder", "batch", "batch"]
    assert await _seqs() == {"k": 1, "new": 2, "holder": 3, "batch": 5}


async def test_a_write_that_waited_for_the_generation_row_keeps_it_and_lands_next(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`holder` holds the namespace's generation row uncommitted when `waiter`'s write, of
    another key, waits for it. Once holder commits, waiter's write finds the row moved and
    writes nothing, holding the row; `third`, of a third key, then judges and its write
    queues on the row. waiter judges again holding the row, so its next write lands
    before third's, which misses once and lands after it. Fails when waiter lets go of
    the row, which third then takes first: every write queued on the row would miss in
    turn."""
    await _commit("first")
    writes: list[str] = []
    waiter_judged, holder_wrote, holder_ends = asyncio.Event(), asyncio.Event(), asyncio.Event()
    third: list[asyncio.Task[Any]] = []

    async def before(request: str) -> None:
        writes.append(request)
        if writes == ["waiter"]:
            waiter_judged.set()
            await holder_wrote.wait()

    async def after(request: str) -> None:
        if request == "holder":
            holder_wrote.set()
            await holder_ends.wait()
        elif request == "waiter" and not third:
            third.append(asyncio.create_task(_commit("c", request="third")))
            await eventually(lambda: _waiting_on("scope_generations"), description="a wait")

    _around_writes(monkeypatch, before, after)
    waiter = asyncio.create_task(_commit("b", request="waiter"))
    try:
        await asyncio.wait_for(waiter_judged.wait(), 30)
        holder = asyncio.create_task(_commit("a", request="holder"))
        await asyncio.wait_for(holder_wrote.wait(), 30)
        await eventually(lambda: _waiting_on("scope_generations"), description="waiter waits")
    finally:
        holder_ends.set()
    await asyncio.wait_for(asyncio.gather(waiter, holder), 60)
    await asyncio.wait_for(third[0], 60)
    assert writes == ["waiter", "holder", "third", "waiter", "third"]
    assert await _seqs() == {"first": 1, "holder": 2, "waiter": 3, "third": 4}


async def test_a_redaction_waits_on_the_head_a_commit_judged_and_the_commit_lands(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A commit of a key judged it, its head locked, and has not written yet when a
    redaction of the key starts: the redaction waits on the head, not holding the
    generation row, so the commit's write takes the row and lands, and the redaction then
    finds the head moved. A redaction that took the row before the heads would hold what
    the commit's write waits for while it waits on the head."""
    first = await _commit("k")
    memory_id, version = str(first.rows[0]["memory_id"]), int(first.rows[0]["version"])
    judged, redacting = asyncio.Event(), asyncio.Event()

    async def before(key: str) -> None:
        judged.set()
        await redacting.wait()

    _around_writes(monkeypatch, before)
    commit = asyncio.create_task(_commit("k", memory_id=memory_id))
    await asyncio.wait_for(judged.wait(), 30)
    redaction = asyncio.create_task(
        pg_memory.redact(
            (ORG, NS, "a", "-", "-", "k"),
            memory_id,
            version,
            when=datetime.now(UTC),
            reason_blob="",
            head=(memory_id, version),
            delivered=[],
            profiles=[],
        )
    )
    try:
        await eventually(lambda: _waiting_on("memory_current"), description="the redaction")
    finally:
        redacting.set()
    second = await asyncio.wait_for(commit, 30)
    with pytest.raises(pg_memory.AdmissionContendedError):
        await asyncio.wait_for(redaction, 30)
    assert second.seqs == [(ORG, NS, 2)]
    assert await pg_memory.generation(ORG, NS) == 2


async def test_a_commit_that_judged_before_a_redaction_judges_again(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction lands between a commit's judgement and its write. It advanced the
    namespace's generation with no revision of its own, so the commit's write misses and
    the commit judges again and lands after it."""
    first = await _commit("k")
    memory_id, version = str(first.rows[0]["memory_id"]), int(first.rows[0]["version"])
    writes: list[str] = []

    async def before(key: str) -> None:
        writes.append(key)
        if writes == ["other"]:
            await pg_memory.redact(
                (ORG, NS, "a", "-", "-", "k"),
                memory_id,
                version,
                when=datetime.now(UTC),
                reason_blob="",
                head=(memory_id, version),
                delivered=[],
                profiles=[],
            )

    _around_writes(monkeypatch, before)
    other = await _commit("other")
    assert writes == ["other", "other"]
    assert other.seqs == [(ORG, NS, 3)]
    assert await _seqs() == {"k": 1, "other": 3}
    assert await pg_memory.generation(ORG, NS) == 3


async def test_a_copy_whose_source_a_redaction_scrubs_before_its_write_is_refused(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A copy of k's revision judges, and a redaction of that revision lands before the
    copy's write. The redaction advanced the namespace's generation, so the write misses,
    and the copy's new judgement finds its source scrubbed and refuses it (HeadMoved),
    with nothing written."""
    first = await _commit("k")
    memory_id, version = str(first.rows[0]["memory_id"]), int(first.rows[0]["version"])
    writes: list[str] = []

    async def before(request: str) -> None:
        writes.append(request)
        await pg_memory.redact(
            (ORG, NS, "a", "-", "-", "k"),
            memory_id,
            version,
            when=datetime.now(UTC),
            reason_blob="",
            head=(memory_id, version),
            delivered=[],
            profiles=[],
        )

    _around_writes(monkeypatch, before)
    admission = pg_memory.Admission(sources=[(memory_id, version)])
    with pytest.raises(pg_memory.HeadMoved):
        await _commit("copy", admission=admission)
    assert writes == ["copy"]
    assert await _seqs() == {"k": 1}
    assert await pg_memory.generation(ORG, NS) == 2
