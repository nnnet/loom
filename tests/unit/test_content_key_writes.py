"""Under the Postgres authority a commit stores its rows sealed under content keys Postgres
makes (`server.core.content_keys`), an erasure rewrites its org's key partition
after the steps that delete keys (`server.erasure.store.key_rewrite`), and a boot seals
the rows stored plain once (`content_keys.seal_at_boot`). Under ClickHouse alone none
of it runs."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import contextvars
import itertools
import os
import re
import stat
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from server import boot
from server.core import content_keys, pg
from server.core.seal import SEALED
from server.erasure.app import saga_steps
from server.erasure.store import key_rewrite, steps_pg
from server.memory import store
from server.memory.domain.sealed_memory import open_row
from server.memory.store import pg_memory
from tests.unit.test_memory_verify import _row

ROOT = Path(__file__).resolve().parents[2]
KEY = os.urandom(32)


def test_postgres_alone_makes_a_content_key() -> None:
    """Fails when a statement writes a key's bytes from a parameter, or when another
    statement than the commit's inserts or changes a key."""
    insert = content_keys._INSERT_KEYS
    assert "gen_random_bytes(32)" in insert and "ON CONFLICT DO NOTHING" in insert
    assert set(re.findall(r"\$\d+::(\w+\[\])", insert)) == {"text[]", "uuid[]"}
    writers = [
        path.relative_to(ROOT).as_posix()
        for path in (ROOT / "server").rglob("*.py")
        for _ in re.finditer(
            r"(INSERT INTO|UPDATE|COPY)\s+loom\.content_keys\b", path.read_text(), re.IGNORECASE
        )
    ]
    assert writers == ["server/core/content_keys.py"]


class _Conn:
    """A Postgres connection that answers a commit's statements, keeping each one sent
    with its arguments; it reads the head of no key."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.sent.append((sql, args))
        if sql == content_keys._READ_KEYS:
            return [
                {"org": o, "namespace": n, "key_id": k, "key": KEY}
                for o, n, k in zip(*args, strict=True)
            ]
        if sql == pg_memory._JUDGE:
            return [{"generations": [5] * len(args[-1]), "row": None}]
        if sql == pg_memory._WRITE:
            return [{"written": True, "idempotency_held": False, "org": None}]
        return []

    async def fetchval(self, sql: str, *args: Any) -> bool:
        self.sent.append((sql, args))
        return "pg_try_advisory" in sql

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
        self.sent.append((sql, args))
        return {"n": 0, "applied": True, "counted_at": None}  # the org's live-head count

    async def execute(self, sql: str, *args: Any) -> None:
        self.sent.append((sql, args))

    def first(self, sql: str) -> int:
        return next(i for i, (s, _) in enumerate(self.sent) if s == sql)

    def args(self, sql: str) -> tuple[Any, ...]:
        return self.sent[self.first(sql)][1]


async def test_a_commit_makes_its_keys_after_the_head_locks_and_stores_sealed_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn()

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[_Conn]:
        yield conn

    monkeypatch.setattr(pg, "transaction", transaction)
    row = store.build_memory_version_row(_row(), value="the written value")
    await pg_memory.commit_versions([row], [{}], writer="human:alice", rules={})
    assert (
        conn.first(pg_memory._JUDGE)
        < conn.first(content_keys._INSERT_KEYS)
        < conn.first(content_keys._READ_KEYS)
        < conn.first(pg_memory._WRITE)
    )
    org, namespace, memory_id = conn.args(content_keys._INSERT_KEYS)
    assert (org, namespace, memory_id) == (["o"], ["ns"], [UUID(str(row["memory_id"]))])
    write = pg_memory._WriteArgs(*conn.args(pg_memory._WRITE)[: len(pg_memory._WriteArgs._fields)])
    for stored in (write.head_rows, write.rows):
        (sealed,) = stored
        assert SEALED in sealed and "value" not in sealed
        assert open_row(sealed, KEY)["value"] == "the written value"


class _Session:
    """The rewrite's session: partition 7 (oid 700), whose last finished rewrite started
    at `last`, the partition's file before and after each `pg_repack`, and how many tries
    of the partition's lock find it taken. Its clock reads `asked`, then 5 s later at
    each read."""

    def __init__(self, last: datetime | None, files: list[int], *, busy: int = 0) -> None:
        self.last, self.files, self.busy = last, files, busy
        self.asked = datetime(2026, 1, 1, 12, 0, 0)
        self.clock = (self.asked + timedelta(seconds=5 * n) for n in itertools.count())
        self.recorded: list[tuple[Any, ...]] = []
        self.statements: list[str] = []
        # Whether a pg_repack still runs on the partition, what one left on it at each look
        # (nothing once the list runs out), whether that includes its trigger, and how many
        # tries of a drop's first lock (the partition's, or the left tables') time out.
        self.repacking = False
        self.left: list[bool] = []
        self.trigger = True
        self.locked = 0
        self.blocked = "LOCK TABLE"

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.statements.append(sql)
        if "satisfies_hash_partition" in sql:
            assert args == ("o",)
            return 7
        if "clock_timestamp" in sql:
            return next(self.clock)
        if "pg_try_advisory_lock($1, $2)" in sql:
            assert args == (key_rewrite._LOCK_CLASS, 7)
            self.busy -= 1
            return self.busy < 0
        if sql == key_rewrite._TRY_REPACK_LOCK:
            assert args == (700,)
            return not self.repacking
        if sql == key_rewrite._REPACK_UNLOCK:
            return True
        if sql == key_rewrite._LEFT_BEHIND:
            assert args == (700,)
            return self.left.pop(0) if self.left else False
        if sql == key_rewrite._TRIGGER:
            assert args == (700,)
            return self.trigger
        if "::regclass::oid" in sql:
            return 700
        if "content_key_rewrites" in sql:
            return self.last
        assert sql == key_rewrite._FILENODE and args == ("loom.content_keys_7",)
        return self.files.pop(0)

    async def execute(self, sql: str, *args: Any) -> None:
        import asyncpg

        self.statements.append(sql)
        if "content_key_rewrites" in sql:
            self.recorded.append(args)
        if sql.startswith(self.blocked) and self.locked:
            self.locked -= 1
            raise asyncpg.exceptions.LockNotAvailableError("canceling statement")

    def transaction(self) -> Any:
        @contextlib.asynccontextmanager
        async def block() -> AsyncIterator[None]:
            self.statements.append("BEGIN")
            try:
                yield
            except BaseException:
                self.statements.append("ROLLBACK")
                raise
            self.statements.append("COMMIT")

        return block()

    def dropped(self) -> int:
        """How many drops of what a pg_repack left committed."""
        return sum(
            1
            for n, sql in enumerate(self.statements)
            if sql == "COMMIT" and self.statements[n - 1].startswith("DROP TYPE")
        )


@pytest.fixture
def rewriting(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The tables `pg_repack` is run on, each run exiting 0; no pause between tries."""
    repacked: list[str] = []

    async def pg_repack(table: str) -> str:
        repacked.append(table)
        return ""

    monkeypatch.setattr(key_rewrite, "_pg_repack", pg_repack)
    monkeypatch.setattr(key_rewrite, "_REPACK_PAUSE_S", (0, 0))
    return repacked


def _on(monkeypatch: pytest.MonkeyPatch, session: _Session) -> None:
    @contextlib.asynccontextmanager
    async def dedicated(**_kw: Any) -> AsyncIterator[_Session]:
        yield session

    monkeypatch.setattr(pg, "dedicated", dedicated)


@pytest.mark.parametrize("last", [None, -1])
async def test_a_rewrite_runs_pg_repack_and_records_when_it_started(
    monkeypatch: pytest.MonkeyPatch, rewriting: list[str], last: int | None
) -> None:
    """No rewrite yet, or the last one started before this caller asked."""
    session = _Session(None, [10, 11])
    if last is not None:
        session.last = session.asked + timedelta(seconds=last)
    _on(monkeypatch, session)
    await key_rewrite.rewrite("o")
    assert rewriting == ["loom.content_keys_7"]
    assert session.recorded == [(7, session.asked + timedelta(seconds=5))]
    # Nothing was left on the partition: no exclusive lock, nothing dropped.
    assert not any("LOCK TABLE" in s or "DROP" in s for s in session.statements)


async def test_a_rewrite_tries_the_partition_lock_and_never_waits_in_postgres(
    monkeypatch: pytest.MonkeyPatch, rewriting: list[str]
) -> None:
    """A session waiting in pg_advisory_lock holds a transaction open, which the holder's
    pg_repack waits for before its swap: the lock is tried until it is free."""
    session = _Session(None, [10, 11], busy=2)
    _on(monkeypatch, session)
    monkeypatch.setattr(key_rewrite, "_LOCK_RETRY_S", 0)
    await key_rewrite.rewrite("o")
    tries = [s for s in session.statements if "advisory_lock($1, $2)" in s]
    assert tries == ["SELECT pg_try_advisory_lock($1, $2)"] * 3
    assert rewriting == ["loom.content_keys_7"]


async def test_a_rewrite_that_started_after_the_ask_serves_it(
    monkeypatch: pytest.MonkeyPatch, rewriting: list[str]
) -> None:
    """Another erasure's rewrite of the partition began after this one asked, and has
    finished once the lock is taken: its copy holds none of this erasure's keys."""
    session = _Session(None, [])
    session.last = session.asked + timedelta(milliseconds=1)
    _on(monkeypatch, session)
    await key_rewrite.rewrite("o")
    assert rewriting == [] and session.recorded == []


async def test_a_rewrite_drops_what_a_killed_pg_repack_left_first(
    monkeypatch: pytest.MonkeyPatch, rewriting: list[str]
) -> None:
    """Its trigger and tables keep copying keys, an erased one included, and the next
    pg_repack refuses to start beside them: dropped under pg_repack's own lock, the
    partition locked first as pg_repack's cleanup locks it."""
    session = _Session(None, [10, 11])
    session.left = [True]
    _on(monkeypatch, session)
    await key_rewrite.rewrite("o")
    dropped = session.statements[session.statements.index("BEGIN") :]
    assert dropped[:7] == [
        "BEGIN",
        "SET LOCAL lock_timeout = 1000",
        "LOCK TABLE loom.content_keys_7 IN ACCESS EXCLUSIVE MODE",
        "DROP TRIGGER IF EXISTS repack_trigger ON loom.content_keys_7",
        "DROP TABLE IF EXISTS repack.log_700, repack.table_700",
        "DROP TYPE IF EXISTS repack.pk_700",
        "COMMIT",
    ]
    assert dropped[7] == key_rewrite._REPACK_UNLOCK
    assert rewriting == ["loom.content_keys_7"]


async def test_a_pg_repack_still_running_on_the_partition_fails_the_rewrite(
    monkeypatch: pytest.MonkeyPatch, rewriting: list[str]
) -> None:
    session = _Session(None, [10, 11])
    session.repacking = True
    _on(monkeypatch, session)
    with pytest.raises(RuntimeError, match="pg_repack of loom.content_keys_7 is still running"):
        await key_rewrite.rewrite("o")
    assert rewriting == [] and session.recorded == []


def _runs(monkeypatch: pytest.MonkeyPatch, failures: list[str]) -> list[str]:
    """`pg_repack` runs that answer `failures` in turn ('' for exit 0)."""
    ran: list[str] = []

    async def pg_repack(table: str) -> str:
        ran.append(table)
        return failures.pop(0)

    monkeypatch.setattr(key_rewrite, "_pg_repack", pg_repack)
    monkeypatch.setattr(key_rewrite, "_REPACK_PAUSE_S", (0, 0))
    return ran


# How a run that gave up its swap or its drop lock ends: its cleanup cannot lock the table
# either.
_EXITED_1 = "pg_repack exited 1: lock_exclusive failed in connection during cleanup"


async def test_a_rewrite_runs_pg_repack_again_until_it_rewrites_the_partition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run that could not take its swap lock exits 1 and leaves its trigger and tables,
    which the next try drops first; one that gave up its first lock exits 0 and changes
    nothing. The third run swaps a new file in."""
    session = _Session(None, [10, 10, 10, 10, 10, 11])
    session.left = [False, True, False]
    _on(monkeypatch, session)
    ran = _runs(monkeypatch, [_EXITED_1, "", ""])
    await key_rewrite.rewrite("o")
    assert ran == ["loom.content_keys_7"] * 3
    assert session.dropped() == 1
    # The clock read at the ask, then at each run's start: the third's is recorded.
    assert session.recorded == [(7, session.asked + timedelta(seconds=15))]


async def test_a_rewrite_whose_runs_all_fail_drops_what_the_last_left_and_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The trigger the last run left would copy every key write in the partition into
    its log table until the next rewrite: it goes before the partition's lock does."""
    session = _Session(None, [10] * 6)
    session.left = [False, True, True, True]
    _on(monkeypatch, session)
    ran = _runs(monkeypatch, [_EXITED_1] * 3)
    with pytest.raises(
        RuntimeError, match=f"loom.content_keys_7 was not rewritten in 3 tries: {_EXITED_1}"
    ):
        await key_rewrite.rewrite("o")
    assert len(ran) == key_rewrite._REPACK_RUNS == 3
    assert session.dropped() == 3 and session.left == []
    assert session.recorded == []


async def test_a_run_that_gave_up_its_first_lock_is_tried_again_then_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """pg_repack exits 0 when it gives up the lock at its start: the unchanged file shows
    it."""
    session = _Session(None, [10] * 6)
    session.left = [False] * 4
    _on(monkeypatch, session)
    _runs(monkeypatch, ["", "", ""])
    with pytest.raises(RuntimeError, match="pg_repack could not lock the table at its start"):
        await key_rewrite.rewrite("o")
    assert session.dropped() == 0 and session.recorded == []


async def test_a_run_that_swapped_in_and_could_not_drop_has_rewritten_the_partition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read that queued behind the swap holds the partition when pg_repack comes to drop
    the old file: it exits 1, its copy table holding the old file. The new file shows the
    rewrite ran: what it left is dropped, and no other run starts. The swap dropped the
    trigger, so the drop does not ask for the partition the read still holds."""
    session = _Session(None, [10, 11])
    session.left = [False, True]
    session.trigger = False
    session.locked = key_rewrite._DROP_TRIES
    _on(monkeypatch, session)
    ran = _runs(monkeypatch, [_EXITED_1])
    await key_rewrite.rewrite("o")
    assert ran == ["loom.content_keys_7"]
    assert not any(s.startswith(("LOCK TABLE", "DROP TRIGGER")) for s in session.statements)
    assert session.dropped() == 1 and session.left == []
    assert session.recorded == [(7, session.asked + timedelta(seconds=5))]


async def test_a_swapped_in_run_whose_old_file_cannot_be_dropped_fails_the_rewrite(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The copy table holds the erased keys' dead rows: the rewrite is not done, and not
    recorded, until it is dropped."""
    import asyncpg

    session = _Session(None, [10, 11])
    session.left = [False, True]
    session.trigger = False
    session.blocked = "DROP TABLE"
    session.locked = key_rewrite._DROP_TRIES
    _on(monkeypatch, session)
    _runs(monkeypatch, [_EXITED_1])
    with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
        await key_rewrite.rewrite("o")
    assert session.dropped() == 0 and session.recorded == []


async def test_a_last_drop_that_cannot_lock_still_fails_with_why_the_rewrite_did(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncpg

    session = _Session(None, [10] * 6)
    session.left = [False, False, False, True]
    session.locked = key_rewrite._DROP_TRIES
    _on(monkeypatch, session)
    _runs(monkeypatch, [_EXITED_1] * 3)
    with pytest.raises(RuntimeError, match=f"not rewritten in 3 tries: {_EXITED_1}") as e:
        await key_rewrite.rewrite("o")
    assert isinstance(e.value.__cause__, asyncpg.exceptions.LockNotAvailableError)
    assert session.dropped() == 0 and session.recorded == []


@pytest.mark.parametrize("locked", [1, 2, 3])
async def test_a_drop_tries_the_partitions_lock_a_few_times(
    monkeypatch: pytest.MonkeyPatch, rewriting: list[str], locked: int
) -> None:
    """A session that holds the partition times out the drop's exclusive lock after a
    second; the drop tries again, and raises after its last try, letting go of
    pg_repack's own lock either way."""
    import asyncpg

    session = _Session(None, [10, 11])
    session.left = [True]
    session.locked = locked
    _on(monkeypatch, session)
    if locked < key_rewrite._DROP_TRIES:
        await key_rewrite.rewrite("o")
        assert session.dropped() == 1 and rewriting == ["loom.content_keys_7"]
    else:
        with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
            await key_rewrite.rewrite("o")
        assert session.dropped() == 0 and rewriting == []
    assert session.statements.count("ROLLBACK") == locked
    assert session.statements.count(key_rewrite._REPACK_UNLOCK) == session.statements.count(
        key_rewrite._TRY_REPACK_LOCK
    )


def _fake_pg_repack(tmp_path: Path, code: int, *, body: str = "") -> Path:
    out = tmp_path / "ran"
    script = tmp_path / "pg_repack"
    script.write_text(
        f'#!/bin/sh\necho "$@" > {out}\necho "$PGDATABASE" >> {out}\n{body}'
        f"echo 'it went wrong' >&2\nexit {code}\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return out


async def test_pg_repack_takes_the_dsn_from_its_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from server.settings import settings

    out = _fake_pg_repack(tmp_path, 0)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setattr(settings, "pg_dsn", "postgres://loom:secret@db/loom")
    assert await key_rewrite._pg_repack("loom.content_keys_7") == ""
    argv, env = out.read_text().splitlines()
    assert argv == (
        "--no-superuser-check --no-kill-backend --wait-timeout=1 --no-order "
        "--table=loom.content_keys_7 --elevel=WARNING"
    )
    assert env == "postgres://loom:secret@db/loom"


async def test_pg_repack_that_fails_says_why_and_one_missing_fails_the_rewrite(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _fake_pg_repack(tmp_path, 3)
    monkeypatch.setenv("PATH", str(tmp_path))
    assert await key_rewrite._pg_repack("loom.content_keys_7") == (
        "pg_repack exited 3: it went wrong"
    )
    monkeypatch.setenv("PATH", str(tmp_path / "none"))
    with pytest.raises(RuntimeError, match="pg_repack is not installed"):
        await key_rewrite._pg_repack("loom.content_keys_7")


async def test_a_cut_off_pg_repack_is_interrupted_and_waited_for(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Only SIGINT makes pg_repack drop its trigger and tables, and the partition's lock
    goes with the session once the step lets go: the step waits for it to end."""
    import asyncio

    cleaned = tmp_path / "cleaned"
    started = tmp_path / "started"
    _fake_pg_repack(
        tmp_path,
        0,
        body=(
            f"trap 'sleep 0.2; touch {cleaned}; exit 1' INT\n"
            f"touch {started}\nwhile :; do sleep 0.05; done\n"
        ),
    )
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    run = asyncio.ensure_future(key_rewrite._pg_repack("loom.content_keys_7"))
    while not started.exists():  # noqa: ASYNC110 — the child process writes it
        await asyncio.sleep(0.01)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run
    assert cleaned.exists()


@pytest.mark.parametrize("steps", [saga_steps.USER_STEPS, saga_steps.NAMESPACE_STEPS])
def test_the_rewrite_step_follows_the_steps_that_delete_keys_under_postgres_only(
    steps: tuple[tuple[str, Any], ...],
) -> None:
    # The statements that delete a key by name: a memory erasure page's
    # (`pg_memory.delete`), a source's (`pg_knowledge.delete`, and a drop of a source's
    # last row) and a replay answer's (`idempotency.delete`, and an answer's expiry). A new
    # one an erasure runs names its step in KEY_DELETING_STEPS.
    deleting = sorted(
        p.relative_to(ROOT).as_posix()
        for p in (ROOT / "server").rglob("*.py")
        if "DELETE FROM loom.content_keys" in p.read_text()
    )
    assert deleting == [
        "server/core/idempotency.py",
        "server/erasure/store/steps_pg.py",
        "server/knowledge/domain/sealed_documents.py",
    ]
    assert saga_steps.KEY_DELETING_STEPS == {
        "pg_memory.delete",
        "pg_knowledge.delete",
        "idempotency.delete",
    }
    names = [n for n, _ in steps]
    rewrite = names.index("content_keys.rewrite")
    for deletes in saga_steps.KEY_DELETING_STEPS:
        assert names.index(deletes) < rewrite
    assert "content_keys.rewrite" in saga_steps.PG_ONLY_STEPS
    assert "content_keys.rewrite" in saga_steps.PG_AUTHORITY_STEPS


@pytest.fixture
def rewrite_step(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """What the rewrite step does: the rewrite, the ledger read and its mark."""
    from server.erasure.store import pg_ledger

    done: list[str] = []

    async def rewrite(org: str) -> None:
        done.append(f"rewrite {org}")

    async def mark(conn: Any, org: str) -> None:
        done.append(f"mark {org}")

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[None]:
        yield None

    monkeypatch.setattr(key_rewrite, "rewrite", rewrite)
    monkeypatch.setattr(steps_pg, "_mark_step", mark)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg_ledger, "keys_deleted", _keys_deleted)
    return done


_DELETED: dict[str, bool] = {"deleted": True, "kept": False}


async def _keys_deleted(org: str, erasure_id: str) -> bool:
    return _DELETED[erasure_id]


async def test_the_rewrite_step_marks_itself_after_the_rewrite(rewrite_step: list[str]) -> None:
    from server.erasure.store import mutations

    with mutations.saga_scope("deleted"):
        assert await steps_pg.rewrite_keys_by_user("o", "u") == 0
        assert await steps_pg.rewrite_keys_by_namespace("o", ["n"]) == 0
    assert rewrite_step == ["rewrite o", "mark o"] * 2


async def test_a_saga_that_deleted_no_key_marks_the_step_without_a_rewrite(
    rewrite_step: list[str],
) -> None:
    """A repository's removal or a user with no Postgres row deletes no key: no partition
    is rewritten, and no read in the cell queues behind its lock."""
    from server.erasure.store import mutations

    with mutations.saga_scope("kept"):
        assert await steps_pg.rewrite_keys_by_namespace("o", ["n"]) == 0
    assert rewrite_step == ["mark o"]


async def test_an_erasure_page_that_deletes_a_key_marks_its_saga(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The running saga's ledger row, on the page's connection; outside a saga nothing.
    That a page's delete sets it is the integration case's."""
    from server.erasure.store import mutations, pg_ledger

    marked: list[tuple[Any, ...]] = []

    async def mark(conn: Any, org: str, erasure_id: str) -> None:
        marked.append((conn, org, erasure_id))

    monkeypatch.setattr(pg_ledger, "mark_keys_deleted", mark)
    with mutations.saga_scope("s1"):
        await steps_pg._mark_keys_deleted("conn", "o")
    await steps_pg._mark_keys_deleted("conn", "o")  # outside a saga
    assert marked == [("conn", "o", "s1")]


async def test_a_census_that_reopens_a_key_deleting_step_reopens_the_rewrite(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rerun of `pg_memory.delete` deletes the keys its first run left, and only a
    rewrite that starts after it leaves them out: the rewrite runs again, unmarked."""
    from server.erasure.app import saga
    from server.erasure.store import pg_ledger

    unmarked: list[list[str]] = []

    async def unmark(org: str, erasure_id: str, steps: list[str]) -> None:
        unmarked.append(sorted(steps))

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "unmark_steps", unmark)
    done = {
        *saga_steps.KEY_DELETING_STEPS,
        "memory.refusals.delivered",
        "content_keys.rewrite",
        "x",
    }
    completed = await saga._reopen_checkpointed_steps(
        "o", "e1", done, {"pg:loom.memory_current": 1}, "user_id"
    )
    assert completed == {"pg_knowledge.delete", "idempotency.delete", "x"}
    assert unmarked == [["pg_memory.delete"], ["content_keys.rewrite"]]
    # A census that reopens no key-deleting step leaves the rewrite done.
    unmarked.clear()
    assert await saga._reopen_checkpointed_steps("o", "e1", done, {}, "user_id") == done
    assert unmarked == []


async def test_check_pg_repack_compares_the_client_with_the_extension(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """pg_repack refuses to run unless the database's library and extension are its own
    version: the boot names a mismatch, a missing client or an unreadable extension."""
    monkeypatch.setattr(key_rewrite, "_unusable", "")  # restored after the test
    script = tmp_path / "pg_repack"
    script.write_text("#!/bin/sh\necho 'pg_repack 1.5.3'\n")
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", str(tmp_path))
    installed = {"lib": "pg_repack 1.5.3", "sql": "pg_repack 1.5.3"}

    async def fetchrow(sql: str) -> dict[str, str]:
        assert sql == "SELECT repack.version() AS lib, repack.version_sql() AS sql"
        if not installed:
            raise RuntimeError("permission denied for schema repack")
        return installed

    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    assert await key_rewrite.check_pg_repack() == "" == key_rewrite.unusable()
    installed["sql"] = "pg_repack 1.5.2"
    assert await key_rewrite.check_pg_repack() == (
        "the client is pg_repack 1.5.3, the database's SQL extension is pg_repack 1.5.2"
    )
    installed["lib"] = "pg_repack 1.5.2"
    assert await key_rewrite.check_pg_repack() == (
        "the client is pg_repack 1.5.3, the database's library is pg_repack 1.5.2 "
        "and its SQL extension is pg_repack 1.5.2"
    )
    assert key_rewrite.unusable().startswith("the client is")
    installed.clear()
    # The error's kind alone: `/v1/health` serves the answer, and the error's text is
    # logged.
    assert await key_rewrite.check_pg_repack() == (
        "the database's pg_repack extension cannot be read (RuntimeError)"
    )
    monkeypatch.setenv("PATH", str(tmp_path / "none"))
    assert await key_rewrite.check_pg_repack() == "pg_repack is not on the PATH"


async def test_check_pg_repack_names_a_client_that_cannot_run_without_refusing_the_boot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A file that is no program, and a client its loader cannot start: the problem names
    the OS error or the exit code, and the log has the client's error output, which can
    name a host path `/v1/health` must not serve."""
    monkeypatch.setattr(key_rewrite, "_unusable", "")  # restored after the test
    script = tmp_path / "pg_repack"
    script.write_bytes(b"\x7fELF not a program")
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", str(tmp_path))
    assert await key_rewrite.check_pg_repack() == "pg_repack cannot be run (OSError)"
    script.write_text(
        f"#!/bin/sh\necho '{tmp_path}/pg_repack: libpq.so.5: cannot open' >&2\nexit 127\n"
    )
    assert await key_rewrite.check_pg_repack() == (
        "pg_repack --version exited 127 without a version (its output is logged)"
    )
    assert f"{tmp_path}/pg_repack: libpq.so.5: cannot open" in caplog.text


async def test_a_clickhouse_only_boot_seals_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_session() -> Any:
        raise AssertionError("a ClickHouse-only boot opened a Postgres session")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "migration_session", no_session)
    assert await content_keys.seal_at_boot(boot.sealed_tables()) == 0


def test_ci_runs_the_pg_repack_build_the_image_ships() -> None:
    """pg_repack runs only where its client is the database's extension version: CI's
    client and extension are the image's build, from the archive that keeps it."""
    dockerfile = (ROOT / "Dockerfile").read_text()
    (image,) = re.findall(r"^ARG PG_REPACK_VERSION=(\S+)$", dockerfile, re.M)
    ci = (ROOT / ".github/workflows/ci.yml").read_text()
    start = (ROOT / "dev/ci_start_postgres.sh").read_text()
    assert re.findall(r"PG_REPACK_VERSION: (\S+)", ci) == [image]
    assert re.findall(r"PG_REPACK_VERSION:-([^}]+)\}", start) == [image]
    for text in (dockerfile, ci, start):
        assert "apt-archive.postgresql.org/pub/repos/apt" in text
        assert "-repack=$PG_REPACK_VERSION" in text or "-repack=${PG_REPACK_VERSION}" in text


def test_health_names_a_pg_repack_its_erasures_cannot_run() -> None:
    from server.observability.problems import HealthState, collect_problems
    from server.settings import settings

    def codes(state: HealthState) -> dict[str, str]:
        return {p.code: p.severity for p in collect_problems(settings, state)}

    assert "pg_repack_unusable" not in codes(HealthState())
    found = codes(HealthState(pg_repack_unusable="pg_repack is not on the PATH"))
    assert found["pg_repack_unusable"] == "error"


class _AnswerConn:
    """A Postgres connection that stores an answer: its key made, and the update of the
    claim's row answering `updated`."""

    def __init__(self, updated: str = "UPDATE 1") -> None:
        self.updated = updated
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        return self.updated if sql.startswith("UPDATE loom.idempotency") else "INSERT 0 1"

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.sent.append((sql, args))
        assert sql == content_keys._READ_KEYS
        return [
            {"org": o, "namespace": n, "key_id": k, "key": KEY}
            for o, n, k in zip(*args, strict=True)
        ]


@pytest.fixture
def answers(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The answer store's transaction on a `_AnswerConn`, and whether it rolled back."""
    from server.core import idempotency

    box: dict[str, Any] = {"conn": _AnswerConn(), "rolled_back": False}

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[_AnswerConn]:
        try:
            yield box["conn"]
        except BaseException:
            box["rolled_back"] = True
            raise

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(idempotency, "_bound", contextvars.ContextVar("b", default=("o", "k", 3)))
    return box


async def test_a_stored_answer_is_sealed_under_a_key_postgres_made(answers: dict[str, Any]) -> None:
    from server.core import idempotency
    from server.core.seal import name_key_id, unseal

    body = {"memory_id": "m", "value": "the written value"}
    await idempotency._pg_store("o", "k", 200, body, {"X-H": "1"})
    conn = answers["conn"]
    sent = [s for s, _ in conn.sent]
    assert sent[:2] == [content_keys._INSERT_KEYS, content_keys._READ_KEYS]
    assert conn.sent[0][1] == (["o"], [""], [name_key_id("k")])
    stored = conn.sent[2][1][4]
    assert set(stored) == {SEALED} and "written" not in str(stored)
    assert unseal(stored[SEALED], KEY) == body
    assert not answers["rolled_back"]
    # A replay opens it with its key, read in a statement of its own.
    row = {"response_body": stored, "status_code": 200, "response_headers": {"X-H": "1"}}
    owner = idempotency.Scope(key="k", org="o", subject="s")
    hit = await idempotency._done_hit(conn, owner, row)
    assert (hit.body, hit.headers) == (body, {"X-H": "1"})


async def test_an_answer_whose_claim_moved_on_stores_nothing_and_takes_back_its_key(
    answers: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    """An erasure fenced the claim, or a retry took it over: the key made for the answer
    is rolled back with it, and nothing is logged as a failure."""
    from server.core import idempotency

    answers["conn"] = _AnswerConn("UPDATE 0")
    await idempotency._pg_store("o", "k", 200, {"value": "v"}, None)
    assert answers["rolled_back"]
    assert "idempotency.store failed" not in caplog.text


def test_an_answer_replays_only_opened() -> None:
    """The boot seals the answers stored plain before anything serves: a replay opens
    the stored answer, and one stored plain fails."""
    from server.core import idempotency
    from server.core.seal import seal

    owner = idempotency.Scope(key="k", org="o", subject="s")
    row = {"response_body": {SEALED: seal({"value": "v"}, KEY)}, "status_code": 201}
    hit = asyncio.run(
        idempotency._done_hit(_AnswerConn(), owner, {**row, "response_headers": None})
    )
    assert (hit.status_code, hit.body) == (201, {"value": "v"})
    for body in ({"value": "v"}, ["v"], "v"):
        plain = {"response_body": body, "status_code": 201, "response_headers": None}
        with pytest.raises(RuntimeError, match="a row stored plain was read; the boot seal"):
            asyncio.run(idempotency._done_hit(_AnswerConn(), owner, plain))


def _sealed_table_name(call: ast.Call, path: Path) -> str:
    """The table a `SealedTable(...)` call names (`table=`)."""
    arg = next((k.value for k in call.keywords if k.arg == "table"), None)
    assert isinstance(arg, ast.Constant) and isinstance(arg.value, str), (
        f"{path}:{call.lineno} names its SealedTable's table by no string literal"
    )
    return arg.value


def test_the_boot_seals_every_table_a_sealing_module_declares() -> None:
    """A module that uses the seal primitives (`seal`, `seal_fields`) declares the tables
    it seals for the boot (`SealedTable`), and the boot seals every table declared. A
    store that seals through such a module's helpers (`seal_document`, `sealed_rows`) is
    not checked itself: that module's declared tables stand for it."""
    declared: set[str] = set()
    for path in (ROOT / "server").rglob("*.py"):
        if path == ROOT / "server/core/seal.py":
            continue
        tree = ast.parse(path.read_text())
        seals = any(
            isinstance(n, ast.ImportFrom)
            and n.module == "server.core.seal"
            and {a.name for a in n.names} & {"seal", "seal_fields"}
            for n in ast.walk(tree)
        )
        tables = {
            _sealed_table_name(n, path)
            for n in ast.walk(tree)
            if isinstance(n, ast.Call)
            and isinstance(n.func, ast.Name)
            and n.func.id == "SealedTable"
        }
        assert tables or not seals, f"{path} seals, and declares no table for the boot"
        declared |= tables
    assert {t.table for t in boot.sealed_tables()} == declared
    assert len(declared) == 5


async def test_a_seal_page_reads_no_document_to_find_its_rows() -> None:
    """The page's keys come from their stored sizes alone, and past its first row it takes
    rows only while those before them store under the byte bound; whether a row is
    sealed, which reads the whole value, is asked only of the rows the bound let in."""
    from server.knowledge.domain import sealed_documents

    table = sealed_documents.HEADS
    page = content_keys._page(table, None)
    assert f"? '{SEALED}'" not in page
    sealed = f"jsonb_typeof(t.row) = 'object' AND t.row ? '{SEALED}'"
    plain = content_keys._plain_rows(table)
    assert f"WHERE NOT ({sealed})" in plain and plain.endswith("FOR UPDATE OF t")
    sent: list[tuple[str, tuple[Any, ...]]] = []

    class _PageConn:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            sent.append((sql, args))
            if sql == page:
                return [{"org": "o", "namespace": "n", "source_uri": u, "size": 10} for u in "abc"]
            return []  # both rows let in are sealed already

    assert await content_keys.seal_plain(_PageConn(), table, None, 1000, 15) == (
        0,
        ("o", "n", "b"),
    )
    assert sent[0][1] == (1000,)
    assert sent[1][1] == (["o", "o"], ["n", "n"], ["a", "b"])
