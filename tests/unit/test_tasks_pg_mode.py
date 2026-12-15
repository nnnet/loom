"""The task handlers under the Postgres authority, over a store that checks each write's
guard as its statement's WHERE does (server/tasks/store/pg_tasks.py) beside the in-memory
ClickHouse repository of test_task_inbox: a transition commits its event's outbox row and
no lease row, a create takes no key lease and a key another create stored answers with
that task, a pull and a claim name `postgres` as their arbiter, a heartbeat's event is
sent with no outbox row, a write whose guard finds the task moved runs again from a new
read, text Postgres cannot store answers 422 before any statement, the claim, heartbeat,
pull and defer read the inbox once per task_inbox_cache_seconds, and the sweep moves
expired leases, deferred and stale triage tasks in batches with their events and repairs
no lease row. ClickHouse-only reads the inbox every call and sends no Postgres statement.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException

from server.core import pg
from server.core.errors import PreconditionFailedError, ValidationError
from server.settings import settings
from server.tasks.api import models_task as wire
from server.tasks.app import common, inboxes, reminders, sweep, transitions
from server.tasks.store import pg_tasks, repo
from server.tasks.store import reminders as reminder_store
from server.tasks.workers import lease_sweep, pg_retention_sweep
from server.workers import pass_context
from tests.unit.test_task_inbox import (
    HANDLER_MODULES,
    FakeRepo,
    _caller,
    _post,
    _register,
    patch_handlers,
)

pytestmark = pytest.mark.asyncio

ORG = "acme"


def _now() -> datetime:
    return datetime.now().replace(microsecond=0)


class FakePg:
    """loom.tasks and loom.task_outbox over FakeRepo's task dict: each write applies only
    where its guard holds and stamps a new version, and returns None otherwise."""

    BATCH = pg_tasks.BATCH
    Expiry = pg_tasks.Expiry
    Escalation = pg_tasks.Escalation
    refuse_unstorable = staticmethod(pg_tasks.refuse_unstorable)

    def __init__(self, fake: FakeRepo) -> None:
        self.fake = fake
        self.outbox: list[dict[str, Any]] = []
        self.statements = 0
        self.before_write: Any = None  # a write another caller lands first

    @asynccontextmanager
    async def writing(self) -> AsyncIterator[Any]:
        yield SimpleNamespace(conn=self)

    async def insert(self, conn: Any, events: list[dict[str, Any]]) -> None:
        self.outbox += [dict(e) for e in events]

    def _write(self, row: dict[str, Any], **changes: Any) -> dict[str, Any]:
        self.statements += 1
        new = {**row, **changes, "version": repo.next_version(), "updated_at": _now()}
        self.fake.tasks[str(new["task_id"])] = new
        return dict(new)

    def _get(self, task_id: Any) -> dict[str, Any] | None:
        if self.before_write is not None:
            land, self.before_write = self.before_write, None
            land()
        return self.fake.tasks.get(str(task_id))

    async def create(self, w: Any, row: dict[str, Any]) -> dict[str, Any] | None:
        self.statements += 1
        key = row.get("idempotency_key")
        for r in self.fake.tasks.values():
            if key and (r["org"], r["inbox"], r["from_subject"], r["idempotency_key"]) == (
                row["org"],
                row["inbox"],
                row["from_subject"],
                key,
            ):
                return None
        return self._write(dict(row))

    async def claim(
        self,
        w: Any,
        org: str,
        task_id: str,
        *,
        fence: int,
        owner: str,
        lease_seconds: int,
        actor: str,
    ) -> dict[str, Any] | None:
        row = self._get(task_id)
        if row is None or row["status"] != "todo" or int(row["fence"]) != fence:
            self.statements += 1
            return None
        return self._claimed(row, owner, lease_seconds, actor)

    def _claimed(self, row: dict[str, Any], owner: str, lease_seconds: int, actor: str) -> Any:
        return self._write(
            row,
            status="in_progress",
            owner=owner,
            fence=int(row["fence"]) + 1,
            attempt=int(row["attempt"]) + 1,
            lease_until=_now() + timedelta(seconds=lease_seconds),
            reason="",
            blocked_on="",
            last_actor=actor,
        )

    async def pull(
        self,
        w: Any,
        org: str,
        inbox: str,
        *,
        limit: int,
        owner: str,
        lease_seconds: int,
        actor: str,
        kinds: Any = None,
        exclude_kinds: Any = None,
    ) -> list[dict[str, Any]]:
        self.statements += 1
        todo = [
            r
            for r in self.fake.tasks.values()
            if (r["org"], r["inbox"], r["status"]) == (org, inbox, "todo")
            and (not kinds or r["kind"] in kinds)
            and r["kind"] not in (exclude_kinds or ())
        ]
        todo.sort(key=lambda r: (r["priority"], r["created_at"]))
        return [self._claimed(r, owner, lease_seconds, actor) for r in todo[:limit]]

    def _owned(self, row: dict[str, Any] | None, fence: int, agent: str) -> bool:
        return (
            row is not None
            and row["status"] == "in_progress"
            and int(row["fence"]) == fence
            and (agent == "-" or row["owner"] == agent)
        )

    async def heartbeat(
        self,
        w: Any,
        org: str,
        task_id: str,
        *,
        fence: int,
        agent: str,
        lease_seconds: int,
        actor: str,
    ) -> dict[str, Any] | None:
        row = self._get(task_id)
        if not self._owned(row, fence, agent):
            return None
        assert row is not None
        lease_until = _now() + timedelta(seconds=lease_seconds)
        return self._write(row, lease_until=lease_until, last_actor=actor)

    async def owner_write(
        self, w: Any, org: str, task_id: str, *, fence: int, agent: str, actor: str, changes: Any
    ) -> dict[str, Any] | None:
        row = self._get(task_id)
        if not self._owned(row, fence, agent):
            return None
        assert row is not None
        return self._write(row, **changes, last_actor=actor)

    async def transition(
        self, w: Any, task: dict[str, Any], changes: Any, *, actor: str
    ) -> dict[str, Any] | None:
        row = self._get(task["task_id"])
        if row is None or int(row["version"]) != int(task["version"]):
            return None
        return self._write(row, **changes, last_actor=actor)

    async def reassign(
        self, task: Any, *, cancel: Any, child: Any, actor: str, on_written: Any = None
    ) -> Any:
        async with self.writing() as w:
            old = await self.transition(w, task, cancel, actor=actor)
            if old is None:
                return None
            new = self._write(dict(child))
            if on_written is not None:
                await on_written(w, old, new)
        return old, new

    async def triage_waiting(self, org: str, inbox: str) -> int:
        return sum(
            1
            for r in self.fake.tasks.values()
            if (r["org"], r["inbox"], r["status"]) == (org, inbox, "triage")
        )

    # the sweep
    async def due_leases(self, refused: Any, *, limit: int) -> list[dict[str, Any]]:
        now = _now()
        return [
            {k: r[k] for k in ("org", "task_id", "inbox", "fence", "attempt", "owner")}
            for r in self.fake.tasks.values()
            if r["status"] == "in_progress" and r["lease_until"] < now
        ][:limit]

    async def expire(self, due: Any, *, actor: str, until: float, on_batch: Any) -> int:
        async with self.writing() as w:
            rows = []
            for e in due:
                row = self._get(e.task_id)
                if row is None or row["status"] != "in_progress" or int(row["fence"]) != e.fence:
                    continue
                rows.append(
                    self._write(
                        row,
                        status="blocked" if e.blocked else "todo",
                        blocked_on="human" if e.blocked else row["blocked_on"],
                        owner="",
                        lease_until=None,
                        reason=e.reason,
                        last_actor=actor,
                    )
                )
            if rows:
                await on_batch(w, rows)
        return len(rows)

    async def resume(self, refused: Any, *, actor: str, until: float, on_batch: Any) -> int:
        async with self.writing() as w:
            rows = [
                self._write(r, status="todo", resume_at=None, reason="", last_actor=actor)
                for r in list(self.fake.tasks.values())
                if r["status"] == "deferred" and r["resume_at"] <= _now()
            ]
            if rows:
                await on_batch(w, rows)
        return len(rows)

    async def stale_triage(self, inboxes: Any, refused: Any, *, limit: int) -> list[Any]:
        after = {(o, i): s for o, i, s in inboxes}
        return [
            (dict(r), after[r["org"], r["inbox"]])
            for r in self.fake.tasks.values()
            if r["status"] == "triage"
            and "escalated_at" not in r["outcome"]
            and (r["org"], r["inbox"]) in after
            and r["created_at"] < _now() - timedelta(seconds=after[r["org"], r["inbox"]])
        ]

    async def escalate(
        self, due: Any, *, escalated_at: datetime, actor: str, until: float, on_batch: Any
    ) -> int:
        async with self.writing() as w:
            rows = [
                self._write(self.fake.tasks[e.task_id], outcome=e.outcome, last_actor=actor)
                for e in due
                if int(self.fake.tasks[e.task_id]["version"]) == e.version
            ]
            if rows:
                await on_batch(w, rows)
        return len(rows)


class PgRepo(FakeRepo):
    """FakeRepo as the Postgres authority uses it: the heartbeat's event is sent by
    itself, and the inbox is read through the real process cache."""

    def __init__(self) -> None:
        super().__init__()
        self.sent: list[dict[str, Any]] = []
        self.inbox_reads = 0

    async def fetch_inbox_row(self, org: str, inbox: str) -> Any:
        self.inbox_reads += 1
        return await super().fetch_inbox_row(org, inbox)

    async def send_heartbeat_event(self, row: dict[str, Any]) -> None:
        self.sent.append(dict(row))

    async def inbox_limits(self) -> list[dict[str, Any]]:
        return [
            {
                "org": o,
                "inbox": i,
                "max_attempts": r["max_attempts"],
                "triage_escalate_after_seconds": r.get("triage_escalate_after_seconds") or 14_400,
            }
            for (o, i), r in self.inboxes.items()
        ]

    fetch_inbox_row_cached = staticmethod(repo.fetch_inbox_row_cached)
    forget_inbox_row = staticmethod(repo.forget_inbox_row)


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> PgRepo:
    from tests.unit.claims_fake import memory_claims

    fr = PgRepo()
    patch_handlers(monkeypatch, "repo", fr)
    for m in (reminders,):
        monkeypatch.setattr(m, "repo", fr)
    # The real cache reads the inbox through the fake.
    monkeypatch.setattr(repo, "fetch_inbox_row", fr.fetch_inbox_row)
    repo._inbox_rows.pop_where(lambda k, v: True)
    memory_claims(monkeypatch)
    monkeypatch.setattr("server.tasks.domain.cursors.LAG_SECONDS", -1)
    return fr


@pytest.fixture
def store(fake: PgRepo, monkeypatch: pytest.MonkeyPatch) -> FakePg:
    """The Postgres authority, its tasks in `FakePg`."""
    db = FakePg(fake)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    for m in (*HANDLER_MODULES, reminders):
        if hasattr(m, "pg_tasks"):
            monkeypatch.setattr(m, "pg_tasks", db)
        if hasattr(m, "pg_task_outbox"):
            monkeypatch.setattr(m, "pg_task_outbox", db)
    return db


def _events(db: FakePg, task_id: str) -> list[str]:
    return [e["event"] for e in db.outbox if str(e["task_id"]) == task_id]


async def _todo(fake: PgRepo, **over: Any) -> Any:
    return (await _post(fake, **_caller("private", "private-bot"), from_subject="", **over)).task


async def test_a_task_lives_in_postgres_and_each_move_commits_its_event(
    fake: PgRepo, store: FakePg
) -> None:
    await _register(fake)
    t = await _todo(fake)
    pulled = await transitions.handle_task_pull(
        wire.TaskPullInput(**_caller("private", "bot-a"), inbox="private-bot")
    )
    assert pulled.backend == "postgres" and pulled.tasks[0].fence == 1
    hb = await transitions.handle_task_heartbeat(
        wire.TaskHeartbeatInput(**_caller("private", "bot-a"), task_id=t.task_id, fence=1)
    )
    assert hb.task.lease_until is not None
    await transitions.handle_task_complete(
        wire.TaskCompleteInput(
            **_caller("private", "bot-a"), task_id=t.task_id, fence=1, outcome={"pr": 7}
        )
    )
    assert _events(store, t.task_id) == ["created", "claimed", "done"]
    claimed = store.outbox[1]
    assert json.loads(claimed["patch"])["backend"] == "postgres"
    assert claimed["from_status"] == "todo" and claimed["to_status"] == "in_progress"
    # The heartbeat's event goes by itself, after its commit; no ClickHouse task row, no
    # ClickHouse event and no lease row are written.
    assert [e["event"] for e in fake.sent] == ["heartbeat"]
    assert fake.events == [] and fake.leases.rows == {} and fake.leases.deleted == []
    assert fake.tasks[t.task_id]["status"] == "done"


async def test_a_create_takes_no_key_lease_and_a_stored_key_answers_with_its_task(
    fake: PgRepo, store: FakePg, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def no_lease(*_: Any, **__: Any) -> Any:
        raise AssertionError("a create lease under the Postgres authority")

    monkeypatch.setattr(transitions.leases, "take", no_lease)
    await _register(fake)
    first = await _post(fake, idempotency_key="k")
    again = await _post(fake, idempotency_key="k", title="other")
    assert first.created and not again.created
    assert again.task.task_id == first.task.task_id and again.task.title == "UB in Parser"
    assert _events(store, first.task.task_id) == ["created"]


async def test_two_claims_at_one_fence_give_the_task_once(fake: PgRepo, store: FakePg) -> None:
    await _register(fake)
    t = await _todo(fake)

    def bot_a_claims_first() -> None:
        row = fake.tasks[t.task_id]
        fake.tasks[t.task_id] = {**row, "status": "in_progress", "owner": "bot-a", "fence": 1}

    store.before_write = bot_a_claims_first
    with pytest.raises(HTTPException) as e:
        await transitions.handle_task_claim(
            wire.TaskClaimInput(**_caller("private", "bot-b"), task_id=t.task_id)
        )
    assert e.value.detail["code"] == "TASK_ALREADY_CLAIMED"
    assert fake.tasks[t.task_id]["owner"] == "bot-a"
    assert _events(store, t.task_id) == ["created"]


async def test_a_write_whose_guard_finds_the_task_moved_runs_again_and_answers_after_it(
    fake: PgRepo, store: FakePg
) -> None:
    await _register(fake)
    t = await _todo(fake)
    await transitions.handle_task_claim(
        wire.TaskClaimInput(**_caller("private", "bot-a"), task_id=t.task_id)
    )

    def the_sweep_ends_the_lease() -> None:
        row = fake.tasks[t.task_id]
        fake.tasks[t.task_id] = {
            **row,
            "status": "todo",
            "owner": "",
            "lease_until": None,
            "version": repo.next_version(),
        }

    store.before_write = the_sweep_ends_the_lease
    with pytest.raises(HTTPException) as e:
        await transitions.handle_task_complete(
            wire.TaskCompleteInput(**_caller("private", "bot-a"), task_id=t.task_id, fence=1)
        )
    # The second run read the task back in todo and answered as a call made after the
    # sweep: the lease is gone.
    assert e.value.detail["code"] == "TASK_NOT_IN_PROGRESS"
    assert _events(store, t.task_id) == ["created", "claimed"]


async def test_a_task_that_moves_under_every_run_answers_409() -> None:
    runs = 0

    async def handler(input: Any) -> Any:
        nonlocal runs
        runs += 1
        raise common.TaskMoved

    wrapped = common.task_write(handler)
    with pytest.MonkeyPatch.context() as m:
        m.setattr(pg, "enabled", lambda: True)
        with pytest.raises(PreconditionFailedError):
            await wrapped(SimpleNamespace(title="t"))
    assert runs == common.MOVED_RUNS


async def test_unstorable_text_answers_422_before_any_statement(
    fake: PgRepo, store: FakePg
) -> None:
    await _register(fake)
    with pytest.raises(ValidationError, match="title"):
        await _post(fake, title="a\x00b")
    assert store.statements == 0 and fake.tasks == {}
    # A user id goes to the event alone, as JSON text: never refused.
    called = []

    async def handler(input: Any) -> str:
        called.append(input)
        return "ok"

    assert await common.task_write(handler)(SimpleNamespace(user_id="u\x00")) == "ok"
    assert called


async def test_clickhouse_only_refuses_no_text_and_sends_no_postgres_statement(
    fake: PgRepo, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    monkeypatch.setattr(pg_tasks, "writing", refuse)
    monkeypatch.setattr(pg_tasks, "refuse_unstorable", refuse)
    await _register(fake)
    t = await _todo(fake, title="a\x00b")
    assert fake.tasks[t.task_id]["title"] == "a\x00b"
    pulled = await transitions.handle_task_pull(
        wire.TaskPullInput(**_caller("private", "bot-a"), inbox="private-bot")
    )
    assert pulled.backend == "fake" and t.task_id in fake.leases.rows


async def test_a_reassign_commits_the_cancel_and_the_replacement_together(
    fake: PgRepo, store: FakePg
) -> None:
    await _register(fake)
    await inboxes.handle_inbox_register(
        wire.InboxRegisterInput(
            **_caller("public", "admin"),
            inbox="public-bot",
            owner_agent="public-reviewer",
            accept_disclosure=["public_ok", "internal", "confidential"],
        )
    )
    t = (await _post(fake)).task
    out = await transitions.handle_task_reassign(
        wire.TaskReassignInput(
            **_caller("private", "alice"), task_id=t.task_id, to_inbox="public-bot", reason="up"
        )
    )
    assert out.task.status == "cancelled" and out.task.reason == "up"
    assert out.replacement.parent_task_id == t.task_id and out.replacement.status == "triage"
    assert _events(store, t.task_id) == ["created", "reassigned"]
    assert _events(store, out.replacement.task_id) == ["created"]
    assert fake.leases.rows == {}


async def test_claim_heartbeat_pull_and_defer_read_the_inbox_once_per_ttl(
    fake: PgRepo, store: FakePg, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "task_inbox_cache_seconds", 60)
    await _register(fake)
    tasks = [await _todo(fake, title=f"t{n}") for n in range(20)]
    fake.inbox_reads = 0
    for t in tasks:
        await transitions.handle_task_claim(
            wire.TaskClaimInput(**_caller("private", "bot"), task_id=t.task_id)
        )
    for t in tasks:
        await transitions.handle_task_heartbeat(
            wire.TaskHeartbeatInput(**_caller("private", "bot"), task_id=t.task_id, fence=1)
        )
    for _ in tasks:
        await transitions.handle_task_pull(
            wire.TaskPullInput(**_caller("private", "bot"), inbox="private-bot")
        )
    for t in tasks:
        await transitions.handle_task_defer(
            wire.TaskDeferInput(
                **_caller("private", "bot"), task_id=t.task_id, fence=1, reason="later"
            )
        )
    assert fake.inbox_reads == 1
    assert {r["status"] for r in fake.tasks.values()} == {"deferred"}
    # A registration in this process drops its copy.
    await _register(fake)
    fake.inbox_reads = 0
    await transitions.handle_task_pull(
        wire.TaskPullInput(**_caller("private", "bot"), inbox="private-bot")
    )
    assert fake.inbox_reads == 1


async def test_clickhouse_only_reads_the_inbox_on_every_call(fake: PgRepo) -> None:
    await _register(fake)
    fake.inbox_reads = 0
    for _ in range(20):
        await transitions.handle_task_pull(
            wire.TaskPullInput(**_caller("private", "bot"), inbox="private-bot")
        )
    assert fake.inbox_reads == 20


async def test_the_sweep_moves_each_kind_in_batches_with_its_events(
    fake: PgRepo, store: FakePg, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def none_refused() -> list[str]:
        return []

    monkeypatch.setattr(sweep.org_registry, "work_refused", none_refused)
    monkeypatch.setattr(sweep.pg_sweep, "budget_end", lambda worker: float("inf"))

    async def no_reconcile(*_: Any, **__: Any) -> Any:
        raise AssertionError("no lease row to reconcile under the Postgres authority")

    monkeypatch.setattr(fake, "lease_strays", no_reconcile)
    monkeypatch.setattr(fake, "sweep_candidates", no_reconcile)
    await _register(fake)  # max_attempts 2
    first, second = await _todo(fake, title="a"), await _todo(fake, title="b")
    for t in (first, second):
        await transitions.handle_task_claim(
            wire.TaskClaimInput(**_caller("private", "bot"), task_id=t.task_id)
        )
    fake.tasks[second.task_id]["attempt"] = 2
    for t in (first, second):
        fake.tasks[t.task_id]["lease_until"] = datetime(2000, 1, 1)
    deferred = await _todo(fake, title="d")
    fake.tasks[deferred.task_id].update({"status": "deferred", "resume_at": datetime(2000, 1, 1)})
    stale = (await _post(fake, title="s")).task
    fake.tasks[stale.task_id]["created_at"] = datetime(2000, 1, 1)
    counts = await sweep.sweep_once()
    assert counts == {"expired": 1, "blocked": 1, "resumed": 1, "escalated": 1, "leases": 0}
    assert fake.tasks[first.task_id]["status"] == "todo"
    assert fake.tasks[second.task_id]["blocked_on"] == "human"
    by_task = {str(e["task_id"]): e for e in store.outbox if e["actor"] == sweep.SWEEP_ACTOR}
    assert by_task[first.task_id]["reason"] == "lease of 'bot' expired"
    assert by_task[second.task_id]["reason"] == "lease expired 2 times; owner 'bot'"
    assert by_task[deferred.task_id]["event"] == "resumed"
    escalated = by_task[stale.task_id]
    assert escalated["event"] == "triage_escalated" and escalated["from_status"] == "triage"
    assert escalated["reason"] == "unreviewed for more than 14400 s"
    assert "escalated_at" in json.loads(fake.tasks[stale.task_id]["outcome"])
    assert (await sweep.sweep_once())["escalated"] == 0


async def test_a_pass_that_found_nothing_keeps_the_busy_interval_only_under_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    idle: list[bool] = []
    monkeypatch.setattr(pass_context, "mark_idle", lambda: idle.append(True))

    async def nothing() -> dict[str, int]:
        return {"expired": 0, "blocked": 0, "resumed": 0, "escalated": 0, "leases": 0}

    monkeypatch.setattr(sweep, "sweep_once", nothing)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    await lease_sweep.run_pass()
    assert idle == []
    monkeypatch.setattr(pg, "enabled", lambda: False)
    await lease_sweep.run_pass()
    assert idle == [True]


async def test_the_retention_sweeps_ended_tasks_only_once_days_are_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "retention_ended_tasks_days", 0)
    assert pg_retention_sweep.sweeps() == []
    monkeypatch.setattr(settings, "retention_ended_tasks_days", 90)
    (ended,) = pg_retention_sweep.sweeps()
    assert (ended.name, ended.table) == ("ended_tasks", "tasks")
    assert ended.delete.keywords == {"days": 90} and ended.due_age.keywords == {"days": 90}


# --- reminders ----------------------------------------------------------------------------


@pytest.fixture
def fenced(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    marks: list[bool] = []

    @asynccontextmanager
    async def fence(name: str) -> AsyncIterator[Any]:
        yield marks.append

    monkeypatch.setattr(reminders.lease_writes, "fenced", fence)

    async def owned(*_: Any) -> bool:
        return True

    async def no_erasure(*_: Any) -> bool:
        return False

    monkeypatch.setattr(reminders, "inbox_owned_by", owned)
    monkeypatch.setattr(reminders.gaps, "erasure_since", no_erasure)
    return marks


async def _post_reminder(key: str = "2030-W01") -> bool:
    return await reminders.post_weekly(
        ORG, "team", "work", key=key, title="waiting", brief={"accounts": []}, read_at_s=0
    )


async def test_a_reminder_posts_with_its_created_event_in_one_commit(
    fake: PgRepo, store: FakePg, fenced: list[bool]
) -> None:
    assert await _post_reminder()
    (task,) = fake.tasks.values()
    assert task["status"] == "blocked" and task["blocked_on"] == "human"
    (created,) = store.outbox
    assert created["event"] == "created" and created["source_class"] == "derived"
    assert fenced == [True, False] and fake.leases.rows == {}
    assert not await _post_reminder()  # the week's key holds it
    assert not await reminders.finish_post(task)


async def test_a_reminder_cancel_that_finds_it_moved_writes_nothing(
    fake: PgRepo, store: FakePg, fenced: list[bool]
) -> None:
    await _post_reminder()
    (task,) = fake.tasks.values()
    task_id = str(task["task_id"])

    def taken_up() -> None:
        fake.tasks[task_id] = {**fake.tasks[task_id], "version": repo.next_version()}

    store.before_write = taken_up
    assert not await reminders.cancel_reminder(task, "superseded")
    assert fenced[-2:] == [True, False]
    assert await reminders.cancel_reminder(fake.tasks[task_id], "superseded")
    assert fake.tasks[task_id]["status"] == "cancelled"


async def test_a_posted_reminder_is_removed_from_postgres_then_its_events_from_clickhouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[str] = []

    class Conn:
        async def execute(self, sql: str, *args: Any) -> str:
            sent.append(sql)
            return "DELETE 1"

        async def fetchval(self, sql: str, *args: Any) -> Any:
            sent.append(sql)
            return None

    @asynccontextmanager
    async def transaction() -> AsyncIterator[Conn]:
        yield Conn()

    async def bound(conn: Any) -> None:
        pass

    class CH:
        async def execute(self, sql: str, **_: Any) -> None:
            sent.append(sql)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg, "bound_lock_waits", bound)
    await reminder_store.remove_posted(ORG, "work", "00000000-0000-0000-0000-000000000001", ch=CH())
    assert sent[:3] == [
        reminder_store._DELETE_PG_TASK,
        reminder_store._DELETE_UNSENT,
        reminder_store._SENDING,
    ]
    assert sent[3].startswith("DELETE FROM loom.task_events ") and len(sent) == 4


# --- what reads tasks outside the plane ---------------------------------------------------


class _ExportCH:
    def __init__(self) -> None:
        self.sent: list[str] = []

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.sent.append(sql)
        if "UNION ALL" not in sql:
            return []
        return [{"kind": "conversations", "org": ORG, "namespace": "team", "n": 2}]


async def test_an_export_counts_the_tasks_it_leaves_behind_where_they_live(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.cli import instance_export

    async def counts(orgs: list[str], keys: list[str] | None) -> list[dict[str, Any]]:
        assert orgs == [ORG] and keys == [f"{ORG}/team", f"{ORG}/"]
        return [{"org": ORG, "namespace": "team", "n": 3}]

    monkeypatch.setattr(instance_export.pg_tasks, "namespace_counts", counts)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = _ExportCH()
    left = await instance_export._left_behind(ch, [ORG], {ORG: ["team"]})
    assert "loom.tasks" not in ch.sent[-1]
    assert left["rows"] == [
        {"kind": "conversations", "org": ORG, "namespace": "team", "n": 2},
        {"kind": "tasks", "org": ORG, "namespace": "team", "n": 3},
    ]
    # ClickHouse-only counts them in ClickHouse, with no Postgres read.
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(instance_export.pg_tasks, "namespace_counts", None)
    ch = _ExportCH()
    await instance_export._left_behind(ch, [ORG], None)
    assert "FROM loom.tasks FINAL WHERE" in ch.sent[-1]
