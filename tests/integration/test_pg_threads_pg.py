"""The conversation thread heads' statements against Postgres, on a database of the test's
own (LOOM_PG_DSN), whose time zone is a half hour off UTC: a write sets only its own fields
and never brings back a deleted head, `updated_at` rises by whole seconds, the titler's
write is a compare-and-set, `projected` decides which commits publish, the retention
delete keeps a head written after its read, and erasure reaches the heads and their
publish jobs in every scope, in pages, under the census's thread locks
(server/knowledge/store/pg_threads.py, `pg_threads.delete` in
server/erasure/store/steps_pg.py, `jobs.fence_thread`)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from server.core import jobs, pg
from server.erasure.store import mutations, org_scope, pg_ledger, steps_pg
from server.knowledge.domain.conversations import THREAD_PUBLISH_KIND as KIND
from server.knowledge.store import pg_threads
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

STEP = "pg_threads.delete"
TABLE = "pg:loom.conversation_threads"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        # A zone a half hour off UTC: a time the session's zone entered would show it.
        conn = await asyncpg.connect(target)
        try:
            await conn.execute(
                "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET TimeZone = %L', "
                "current_database(), 'Asia/Kolkata'); END $$"
            )
        finally:
            await conn.close()
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


async def _create(thread_id: str = "t", **over: Any) -> pg_threads.Head:
    fields: dict[str, Any] = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "title": "",
        "metadata": "{}",
        "run_id": "-",
        "user_id": "u",
        **over,
    }
    org, namespace = fields.pop("org"), fields.pop("namespace")
    return await pg_threads.create(org, namespace, thread_id, **fields)


async def _jobs(org: str = "o", thread_id: str | None = None) -> list[Any]:
    rows = await pg.fetch(
        "SELECT id, state, namespace, payload, dedup_key FROM loom.jobs "
        "WHERE org = $1 AND kind = $2 ORDER BY created_at, id",
        org,
        KIND,
    )
    return [r for r in rows if thread_id is None or r["payload"]["thread_id"] == thread_id]


async def _heads(org: str = "o") -> set[tuple[str, str]]:
    rows = await pg.fetch(
        "SELECT namespace, thread_id FROM loom.conversation_threads WHERE org = $1", org
    )
    return {(r["namespace"], r["thread_id"]) for r in rows}


def _record_waits(monkeypatch: pytest.MonkeyPatch) -> list[list[float]]:
    """The leases each `pg.wait_out` was given, the wait itself skipped."""
    waits: list[list[float]] = []

    async def wait_out(leases: list[float]) -> None:
        waits.append(leases)

    monkeypatch.setattr(pg, "wait_out", wait_out)
    return waits


@contextlib.asynccontextmanager
async def _saga(scope_type: str, scope_value: str) -> AsyncIterator[str]:
    """A ledger row for an erasure and its saga and step scopes, so the step marks itself."""
    erasure_id = str(uuid.uuid4())
    await pg_ledger.record(
        {
            "org": "o",
            "id": erasure_id,
            "scope_type": scope_type,
            "scope_value": scope_value,
            "requested_at": datetime.now(UTC),
        }
    )
    with mutations.saga_scope(erasure_id), mutations.step_scope(STEP):
        yield erasure_id


# --- the writes ---------------------------------------------------------------------------


async def test_an_update_sets_only_its_fields_and_two_updates_keep_both(dsn: str) -> None:
    """Fails on a merge of a read: the later write would drop the earlier one's field."""
    created = await _create(metadata='{"a": 1}', run_id="r0")
    first, second = await asyncio.gather(
        pg_threads.update("o", "n", "t", "a", title="Refunds"),
        pg_threads.update("o", "n", "t", "a", metadata='{"b": 2}'),
    )
    assert first is not None and second is not None
    head = await pg_threads.fetch_head("o", "n", "t")
    assert head is not None
    assert (head.title, head.metadata, head.run_id) == ("Refunds", '{"b": 2}', "r0")
    assert (head.agent, head.user_id, head.created_at) == ("a", "u", created.created_at)
    # Another agent's update finds no head of its own.
    assert await pg_threads.update("o", "n", "t", "other", title="x") is None
    assert await pg_threads.fetch_head("o", "n", "t", agent="other") is None
    assert (await pg_threads.fetch_head("o", "n", "t", agent="a")) == head


async def test_an_update_of_a_missing_or_erased_head_changes_nothing(dsn: str) -> None:
    """Fails on a write that inserts a version: it would bring the erased thread back."""
    assert await pg_threads.update("o", "n", "t", "a", title="x") is None
    await _create(title="Refunds")
    assert await steps_pg.delete_pg_threads_by_session("o", "n", "t") == 2  # the head and its job
    assert await pg_threads.update("o", "n", "t", "a", title="x") is None
    assert await _heads() == set()


async def test_updated_at_rises_by_whole_seconds_in_any_time_zone(dsn: str) -> None:
    head = await _create()
    times = [head.updated_at]
    for n in range(3):
        updated = await pg_threads.update("o", "n", "t", "a", title=f"v{n}")
        assert updated is not None
        times.append(updated.updated_at)
    assert all(t.microsecond == 0 for t in [head.created_at, *times])
    assert all(b - a >= timedelta(seconds=1) for a, b in zip(times, times[1:], strict=False))
    # Read in UTC: the database's zone, 5:30 off, did not enter.
    assert abs(head.created_at - datetime.now(UTC)) < timedelta(seconds=30)


async def test_the_titlers_write_skips_a_head_changed_since_its_read(dsn: str) -> None:
    read = await _create(metadata='{"k": 1}')
    await pg_threads.update("o", "n", "t", "a", run_id="r1")
    async with pg.transaction() as conn:
        assert (
            await pg_threads.set_title(
                conn, "o", "n", "t", seen=read.updated_at, title="Old", metadata=read.metadata
            )
            is None
        )
        current = await pg_threads.fetch_head("o", "n", "t")
        assert current is not None
        titled = await pg_threads.set_title(
            conn, "o", "n", "t", seen=current.updated_at, title="New", metadata=current.metadata
        )
        assert titled is not None and titled.projected
        assert (titled.title, titled.metadata, titled.run_id) == ("New", '{"k": 1}', "r1")
        # A thread that has a head gets no second one; one that had none gets the titler's.
        args = {"agent": "a", "user_id": "u2", "created_at": read.created_at, "metadata": "{}"}
        assert await pg_threads.add_titled(conn, "o", "n", "t", title="x", **args) is None
        added = await pg_threads.add_titled(conn, "o", "n", "t2", title="Fresh", **args)
    assert added is not None
    assert (added.title, added.user_id, added.run_id, added.projected) == ("Fresh", "u2", "-", True)
    assert added.created_at == read.created_at
    # The titler enqueues its publication itself, after its checks.
    assert await _jobs() == []


async def test_projected_decides_which_commits_publish(dsn: str) -> None:
    """A head that never showed the titler's work publishes nothing; one that did
    publishes every commit, folded while no run has started."""
    head = await _create()  # the SDK's create at a session's start
    assert not head.projected and await _jobs() == []
    head = await pg_threads.update("o", "n", "t", "a", metadata='{"k": 1}')  # type: ignore[assignment]
    assert not head.projected and await _jobs() == []
    head = await pg_threads.update("o", "n", "t", "a", title="Refunds")  # type: ignore[assignment]
    assert head.projected
    (job,) = await _jobs()
    assert (job["state"], job["namespace"]) == ("ready", "n")
    assert job["payload"] == {"thread_id": "t", "users": {"u": {}}}
    assert json.loads(job["dedup_key"]) == ["n", "t", "u"]
    await pg_threads.update("o", "n", "t", "a", title="")  # folds into the ready job
    assert [j["id"] for j in await _jobs()] == [job["id"]]
    # A create that moves the head to another user keeps it projected, and its job names
    # the new user.
    moved = await _create(user_id="-")
    assert moved.projected and moved.title == ""
    assert [j["payload"]["users"] for j in await _jobs()] == [{"u": {}}, {}]
    # A refusal mark shows the titler's work too; a create with a title publishes at once.
    refused = await _create("t3", metadata='{"title_refused": true}')
    titled = await _create("t4", title="Billing")
    assert refused.projected and titled.projected
    assert {j["payload"]["thread_id"] for j in await _jobs()} == {"t", "t3", "t4"}


async def test_untitle_blanks_the_titlers_work_and_publishes_it(dsn: str) -> None:
    await _create("t1", title="Refunds")
    await _create("t2", metadata='{"k": 1, "title_refused": true}')
    plain = await _create("t3", metadata='{"k": 2}')
    blanked = await pg_threads.untitle("o", "n", ["t1", "t2", "t3", "gone"])
    assert [(h.thread_id, h.title, h.metadata, h.projected) for h in blanked] == [
        ("t1", "", "{}", True),
        ("t2", "", '{"k": 1}', True),
    ]
    assert await pg_threads.fetch_head("o", "n", "t3") == plain
    assert {j["payload"]["thread_id"] for j in await _jobs()} == {"t1", "t2"}


async def test_expire_keeps_a_head_written_after_its_read_and_removes_projected_rows(
    dsn: str,
) -> None:
    plain = await _create("t1")
    titled = await _create("t2", title="Refunds", user_id="-")
    written = await _create("t3")
    await pg_threads.update("o", "n", "t3", "a", run_id="r")  # after the walk's read
    seen = [(h.thread_id, h.updated_at) for h in (plain, titled, written)]
    expired = await pg_threads.expire("o", "n", seen)
    assert [h.thread_id for h in expired] == ["t1", "t2"]
    assert await _heads() == {("n", "t3")}
    publish, removal = await _jobs()
    assert publish["payload"] == {"thread_id": "t2", "users": {}}
    # Its own job, never folded into the ready publication of the key.
    assert removal["dedup_key"] is None and removal["namespace"] == "n"
    assert removal["payload"] == {
        "thread_id": "t2",
        "users": {},
        "gone": {
            "agent": "a",
            "created_at": titled.created_at.isoformat(),
            "at": (titled.updated_at + timedelta(seconds=1)).isoformat(),
        },
    }


async def test_the_reads(dsn: str) -> None:
    first = await _create("t1", title="One")
    second = await _create("t2", namespace="m", title="Two")
    assert await pg_threads.fetch_heads([("o", "n", "t1"), ("o", "m", "t2"), ("o", "n", "x")]) == {
        ("o", "n", "t1"): first,
        ("o", "m", "t2"): second,
    }
    pairs = [("n", "t1"), ("m", "t2"), ("m", "t1")]
    assert await pg_threads.titles("o", pairs) == {("n", "t1"): "One", ("m", "t2"): "Two"}
    for n in range(3, 6):
        await _create(f"t{n}")
    later = datetime.now(UTC) + timedelta(seconds=5)
    page = await pg_threads.aged("o", "n", changed_before=later, after=None, limit=2)
    rest = await pg_threads.aged(
        "o", "n", changed_before=later, after=(page[-1].created_at, page[-1].thread_id), limit=9
    )
    assert [h.thread_id for h in page + rest] == ["t1", "t3", "t4", "t5"]
    assert (
        await pg_threads.aged("o", "n", changed_before=first.updated_at, after=None, limit=9) == []
    )


# --- erasure ------------------------------------------------------------------------------


@pytest.mark.parametrize("scope", ["namespace", "user_id", "session"])
async def test_an_erasure_deletes_its_scopes_heads_and_marks_its_step(dsn: str, scope: str) -> None:
    await _create("t1", user_id="u")
    await _create("t2", user_id="v")
    await _create("t1", namespace="m", user_id="u")
    session = json.dumps({"namespace": "n", "session_id": "t1"})
    value, left = {
        "namespace": ("n", {("m", "t1")}),
        "user_id": ("u", {("n", "t2")}),
        "session": (session, {("n", "t2"), ("m", "t1")}),
    }[scope]
    assert (await steps_pg.pg_residue("o", scope, value))[TABLE] == 3 - len(left)
    async with _saga(scope, value) as erasure_id:
        if scope == "namespace":
            await steps_pg.delete_pg_threads_by_namespace("o", ["n"])
        elif scope == "user_id":
            await steps_pg.delete_pg_threads_by_user("o", "u")
        else:
            await steps_pg.delete_pg_threads_by_session("o", "n", "t1")
        assert await pg_ledger.pg_steps("o", erasure_id) == {STEP}
    assert await _heads() == left
    assert (await steps_pg.pg_residue("o", scope, value))[TABLE] == 0


class _Pages:
    """A step's connection that counts its transactions and fails the one at `fail`."""

    def __init__(self, conn: Any, pages: list[int], fail: int) -> None:
        self._conn, self._pages, self._fail = conn, pages, fail

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    def transaction(self) -> Any:
        self._pages.append(len(self._pages) + 1)
        if len(self._pages) == self._fail:
            raise RuntimeError("the process stopped between two pages")
        return self._conn.transaction()


@pytest.mark.parametrize("scope", ["namespace", "user_id"])
async def test_a_large_scope_is_deleted_in_pages_and_only_the_last_marks(
    dsn: str, scope: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run cut between two pages leaves the step unmarked, so a Postgres restore runs it
    again whole; the run after it leaves no head of the scope."""
    for n in range(5):
        await _create(f"t{n}", user_id="u")
    for n in range(2):
        await _create(f"t{n}", namespace="m", user_id="u")
    await _create("other", namespace="x", user_id="v")
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 2)
    real = pg.dedicated
    pages: list[int] = []
    fail = 2

    @contextlib.asynccontextmanager
    async def counted(**kw: Any) -> AsyncIterator[Any]:
        async with real(**kw) as conn:
            yield _Pages(conn, pages, fail)

    monkeypatch.setattr(pg, "dedicated", counted)

    def step() -> Any:
        if scope == "namespace":
            return steps_pg.delete_pg_threads_by_namespace("o", ["n", "m"])
        return steps_pg.delete_pg_threads_by_user("o", "u")

    async with _saga(scope, "n" if scope == "namespace" else "u") as erasure_id:
        with pytest.raises(RuntimeError):
            await step()
        assert await pg_ledger.pg_steps("o", erasure_id) == set()
        assert len(await _heads()) == 6  # the first page's two went
        pages.clear()
        fail = 0
        assert await step() == 5
        assert await pg_ledger.pg_steps("o", erasure_id) == {STEP}
    assert await _heads() == {("x", "other")}
    # Pages of two, the last part's short page marking: the user's 2, 2, 1; the
    # namespaces' m, emptied by the cut run, then n's 2, 2, 1.
    assert len(pages) == (3 if scope == "user_id" else 4)


async def test_the_session_step_fences_waits_out_and_deletes_the_threads_jobs(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every ready, running and retried publish job of the thread is cancelled and deleted
    once its run can no longer send; a done one, another thread's and another kind's stay."""
    waits = _record_waits(monkeypatch)
    await _create(title="Refunds", user_id="r")  # a job for user r
    _, (retried,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await jobs.fail(retried, "the insert timed out", retry_after_s=30)
    await _create(title="Refunds", user_id="d")  # a job for user d, run to its end
    _, (done,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await jobs.complete(done)
    await _create(title="Refunds", user_id="u")  # a job for user u, running
    _, (running,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await pg_threads.update("o", "n", "t", "a", title="Later")  # a ready job, no run yet
    ready = [j["id"] for j in await _jobs() if j["state"] == "ready" and j["id"] != retried.id]
    await _create("t2", title="Other")
    other_kind = await jobs.enqueue("o", "other_kind", {"thread_id": "t"}, namespace="n")

    removed = await steps_pg.delete_pg_threads_by_session("o", "n", "t")
    assert removed == 1 + 3  # the head and three jobs
    left = {j["id"]: j for j in await _jobs()}
    assert set(left) == {done.id} | {j["id"] for j in await _jobs(thread_id="t2")}
    assert left[done.id]["state"] == "done"
    assert retried.id not in left and running.id not in left and ready[0] not in left
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs WHERE id = $1", other_kind) == 1
    with pytest.raises(jobs.JobLost):
        await jobs.complete(running)
    # The running job's lease, and the retried one's failed send.
    (leases,) = waits
    assert sorted(leases)[-1] > 50 and len(leases) == 2


async def test_the_session_step_waits_out_a_run_another_erasure_cancelled(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A namespace erasure's fence cancels a running job and keeps its lease, since its run
    may still send: the thread's erasure waits it out too, and leaves the job to that
    erasure. A read of the ready and running jobs alone misses it."""
    waits = _record_waits(monkeypatch)
    await _create(title="Refunds")
    _, (running,) = await jobs.claim(KIND, limit=1, lease_s=60)
    async with pg.transaction() as conn:
        await jobs.fence_namespaces(conn, "o", ["n"])
    assert await steps_pg.delete_pg_threads_by_session("o", "n", "t") == 1
    (leases,) = waits
    assert len(leases) == 1 and leases[0] > 50
    (job,) = await _jobs()
    assert (job["id"], job["state"]) == (running.id, "cancelled")


async def test_the_session_step_waits_out_the_send_of_a_job_that_failed(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run that gave its job up after its insert timed out ends it with no lease left,
    while that insert may still land within the insert bound: the thread's erasure waits
    it out, and leaves the failed job as it is."""
    waits = _record_waits(monkeypatch)
    await _create(title="Refunds")
    _, (failed,) = await jobs.claim(KIND, limit=1, lease_s=60)
    await jobs.fail(failed, "the insert timed out")
    assert await steps_pg.delete_pg_threads_by_session("o", "n", "t") == 1
    (leases,) = waits
    assert len(leases) == 1 and -5 < leases[0] <= 0
    (job,) = await _jobs()
    assert (job["id"], job["state"]) == (failed.id, "failed")


async def test_the_thread_fence_reads_its_jobs_by_one_probe(dsn: str) -> None:
    """Fails on a fence that reads the org's jobs of the kind, or the namespace's of every
    kind: its plan probes `jobs_by_thread` beside thousands of other jobs."""
    await _create(title="Refunds")
    await pg.execute(
        "INSERT INTO loom.jobs (org, id, kind, namespace, state, finished_at, payload) "
        "SELECT 'o', gen_random_uuid(), k, 'n', s, CASE WHEN s = 'done' THEN now() END, "
        "jsonb_build_object('thread_id', 'x' || n) FROM generate_series(1, 3000) AS n, "
        "(VALUES ('other_kind', 'done'), ($1, 'ready')) AS v(k, s)",
        KIND,
    )
    await pg.execute("ANALYZE loom.jobs")
    # A plain EXPLAIN plans the statement without running it.
    plan = await pg.fetch("EXPLAIN " + jobs._FENCE_THREAD, "o", KIND, "n", "t", pg.insert_bound_s())
    assert "jobs_by_thread" in "\n".join(r[0] for r in plan)


@pytest.mark.parametrize("scope", ["namespace", "user_id", "session"])
async def test_the_census_waits_for_a_title_in_flight_and_counts_its_head(
    dsn: str, scope: str
) -> None:
    """A titler write holds its namespace's thread lock shared, and its head's user's: the
    census count takes its scope's exclusive, so the head committed after the count began
    is counted, not left behind the census."""
    session = json.dumps({"namespace": "n", "session_id": "t"})
    value = {"namespace": "n", "user_id": "u", "session": session}[scope]
    holder_ready = asyncio.Event()
    release = asyncio.Event()

    async def title_in_flight() -> None:
        async with pg.transaction() as conn:
            await pg.lock_threads(conn, "o", ["n"], exclusive=False)
            await pg.lock_thread_user(conn, "o", "u", exclusive=False)
            await pg_threads.add_titled(
                conn,
                "o",
                "n",
                "t",
                agent="a",
                user_id="u",
                created_at=datetime.now(UTC),
                title="Refunds",
                metadata="{}",
            )
            holder_ready.set()
            await release.wait()

    holder = asyncio.create_task(title_in_flight())
    await holder_ready.wait()
    count = asyncio.create_task(steps_pg.pg_residue("o", scope, value))
    await asyncio.sleep(0.5)
    assert not count.done()
    release.set()
    await holder
    assert (await count)[TABLE] == 1


async def test_a_namespace_holding_only_a_head_is_in_use(dsn: str) -> None:
    assert not await steps_pg.pg_holds_namespace("o", "n")
    await _create()
    assert await steps_pg.pg_holds_namespace("o", "n")


async def test_an_orgs_deletion_walks_its_thread_heads(dsn: str) -> None:
    for n in range(3):
        await _create(f"t{n}", org="gone")
    await _create(org="stays")
    assert (await org_scope.pg_counts("gone"))[TABLE] == 3
    (batch,) = [b for b in org_scope.PG_ORG_BATCHES if b.table == "loom.conversation_threads"]
    after: list[str] | None = None
    while True:
        async with pg.transaction() as conn:
            _, _, after = await org_scope.delete_pg_batch(conn, "gone", batch, after, 2)
        if after is None:
            break
    assert TABLE not in await org_scope.pg_counts("gone")
    assert await _heads("stays") == {("n", "t")}
