"""The one-time steps of the first boot under the Postgres authority: a step copies once,
resumes from its last committed page, submits its clear before its pass is recorded and
leaves an unfinished saga's scope out; the boot runs the steps under the Postgres
authority only; the CLI refuses a saga, and only a saga, until every step has passed
(server/core/mode_steps.py, server/boot.py `carry_moved_queues`, server/cli/_ch.py
`check_mode_steps`)."""

from __future__ import annotations

import argparse
import ast
import asyncio
import importlib
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from server import boot
from server.cli import _ch, hygiene
from server.core import mode_steps, pg
from server.core.ch import sequential_reads_active
from server.erasure.domain.scopes import Unfinished, unfinished
from server.erasure.store import pg_ledger
from tests.unit.lifespan_calls import lifespan_calls

ROOT = Path(__file__).resolve().parents[2]
STEP = "queue_carried:test_queue"
PAGE_ROWS = 2


class _Postgres:
    """The step records, the rows the steps copied and the step lock; a statement
    inside a transaction lands at its commit, and none of it after a rollback."""

    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}
        self.copied: list[int] = []
        self.lock = asyncio.Lock()
        self.fail_pass = 0  # the next records of a pass that fail, as a stopped process's

    @asynccontextmanager
    async def session(self) -> AsyncIterator[_Conn]:
        conn = _Conn(self)
        try:
            yield conn
        finally:
            if conn.locked:
                self.lock.release()


class _Conn:
    def __init__(self, db: _Postgres) -> None:
        self.db = db
        self.locked = False
        self.staged: list[Callable[[], None]] | None = None

    def _apply(self, change: Callable[[], None]) -> None:
        if self.staged is None:
            change()
        else:
            self.staged.append(change)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        self.staged = []
        try:
            yield
        except BaseException:
            self.staged = None
            raise
        staged, self.staged = self.staged, None
        for change in staged:
            change()

    async def execute(self, sql: str, *args: Any) -> str:
        records = self.db.records
        if sql == mode_steps._LOCK:
            await self.db.lock.acquire()
            self.locked = True
        elif sql == mode_steps._ADVANCE:
            step, cursor = args
            self._apply(lambda: records.setdefault(step, {"passed_at": None}).update(cursor=cursor))
        elif sql == mode_steps._PASS:
            if self.db.fail_pass:
                self.db.fail_pass -= 1
                raise ConnectionError("stopped")
            records[args[0]] = {"cursor": None, "passed_at": "now"}
        else:
            raise AssertionError(sql)
        return "OK"

    async def fetchrow(self, sql: str, step: str) -> Any:
        assert sql == mode_steps._READ
        return self.db.records.get(step)

    def copy(self, keys: list[int]) -> None:
        self._apply(lambda: self.db.copied.extend(keys))


class _Source:
    """A ClickHouse table a step copies, a page of `PAGE_ROWS` rows at a time in key
    order; the rows a covering scope names are left out of each page."""

    def __init__(self, rows: list[dict[str, Any]], left_out: Unfinished | None = None) -> None:
        self.rows = rows
        self.left_out = left_out or Unfinished()
        self.reads: list[Any] = []
        self.sequential: list[bool] = []
        self.clears = 0
        self.stop_at: int | None = None  # the read that fails, as a stopped process's

    async def page(self, after: Any) -> mode_steps.Page:
        await asyncio.sleep(0)  # a read yields, as a ClickHouse read does
        if self.stop_at is not None and len(self.reads) == self.stop_at:
            raise ConnectionError("stopped")
        self.reads.append(after)
        self.sequential.append(sequential_reads_active())
        rows = [r for r in self.rows if after is None or r["k"] > after][:PAGE_ROWS]
        if not rows:
            return mode_steps.Page(None, None)
        kept = [
            r["k"]
            for r in rows
            if not self.left_out.covers(r["org"], r["namespace"], r["user_id"], r["session_id"])
        ]

        async def insert(conn: _Conn) -> int:
            conn.copy(kept)
            return len(kept)

        return mode_steps.Page(insert, rows[-1]["k"])

    async def clear(self) -> None:
        self.clears += 1
        self.rows = []

    def step(self) -> mode_steps.Step:
        return mode_steps.Step(self.page, self.clear)


def _rows(n: int, **identity: str) -> list[dict[str, Any]]:
    base = {"org": "o", "namespace": "ns", "user_id": "u", "session_id": "-"}
    return [{"k": k, **base, **identity} for k in range(1, n + 1)]


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> _Postgres:
    db = _Postgres()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "migration_session", db.session)
    return db


async def _run(source: _Source) -> int:
    return await mode_steps.run_once(STEP, source.step())


@pytest.mark.asyncio
async def test_a_step_copies_once_and_a_second_boot_copies_nothing(db: _Postgres) -> None:
    source = _Source(_rows(5))
    assert await _run(source) == 5
    assert db.copied == [1, 2, 3, 4, 5]
    assert source.reads == [None, 2, 4, 5]
    assert all(source.sequential)
    assert db.records[STEP] == {"cursor": None, "passed_at": "now"}
    again = _Source(_rows(5))
    assert await _run(again) == 0
    assert again.reads == [] and again.clears == 0 and db.copied == [1, 2, 3, 4, 5]


@pytest.mark.asyncio
async def test_a_copy_stopped_after_a_page_resumes_at_the_next(db: _Postgres) -> None:
    source = _Source(_rows(5))
    source.stop_at = 2  # the third read: pages 1-2 and 3-4 committed
    with pytest.raises(ConnectionError):
        await _run(source)
    # Read mid-copy, the record holds the last committed page's key.
    assert db.records[STEP] == {"passed_at": None, "cursor": 4}
    assert db.copied == [1, 2, 3, 4] and source.clears == 0
    resumed = _Source(_rows(5))
    assert await _run(resumed) == 1
    assert resumed.reads == [4, 5]
    assert db.copied == [1, 2, 3, 4, 5]


@pytest.mark.asyncio
async def test_two_processes_booting_together_copy_once(db: _Postgres) -> None:
    # Each page read yields, so without the lock both boots would read no record and copy
    # every row.
    first, second = _Source(_rows(5)), _Source(_rows(5))
    assert list(await asyncio.gather(_run(first), _run(second))) == [5, 0]
    assert db.copied == [1, 2, 3, 4, 5]
    assert first.clears == 1 and second.clears == 0 and second.reads == []


@pytest.mark.asyncio
async def test_the_clear_is_submitted_before_the_pass_and_again_after_a_stop(
    db: _Postgres,
) -> None:
    source = _Source(_rows(3))
    db.fail_pass = 1
    with pytest.raises(ConnectionError):
        await _run(source)
    # Stopped between the clear and the record: the step is still open.
    assert source.clears == 1 and source.rows == []
    assert db.records[STEP]["passed_at"] is None
    again = _Source([])
    assert await _run(again) == 0
    assert again.clears == 1 and again.reads == [3]
    assert db.records[STEP] == {"cursor": None, "passed_at": "now"}
    assert db.copied == [1, 2, 3]


@pytest.mark.asyncio
async def test_a_step_leaves_an_unfinished_sagas_scope_out_and_clears_it(
    db: _Postgres,
) -> None:
    left_out = unfinished(
        [
            {"org": "o", "scope_type": "user_id", "scope_value": "erased"},
            {"org": "o", "scope_type": "namespace", "scope_value": "gone"},
            {
                "org": "o",
                "scope_type": "session",
                "scope_value": '{"namespace": "ns", "session_id": "s1"}',
            },
        ]
    )
    rows = [
        {"k": 1, "org": "o", "namespace": "ns", "user_id": "kept", "session_id": "-"},
        {"k": 2, "org": "o", "namespace": "ns", "user_id": "erased", "session_id": "-"},
        {"k": 3, "org": "o", "namespace": "gone", "user_id": "kept", "session_id": "-"},
        {"k": 4, "org": "o", "namespace": "ns", "user_id": "kept", "session_id": "s1"},
        {"k": 5, "org": "o", "namespace": "ns", "user_id": "kept", "session_id": "s2"},
        {"k": 6, "org": "p", "namespace": "gone", "user_id": "erased", "session_id": "s1"},
    ]
    source = _Source(rows, left_out)
    assert await _run(source) == 3
    assert db.copied == [1, 5, 6]
    assert source.rows == []  # the clear took the rows left out with the rest


def test_the_unfinished_scopes_of_the_ledger() -> None:
    found = unfinished(
        [
            {"org": "o", "scope_type": "user_id", "scope_value": "u"},
            {"org": "o", "scope_type": "namespace_list", "scope_value": '["a", "b"]'},
            {"org": "o", "scope_type": "session", "scope_value": "{"},
            {"org": "p", "scope_type": "namespace_list", "scope_value": "not json"},
            {"org": "q", "scope_type": "something new", "scope_value": "x"},
        ]
    )
    assert found.users == {("o", "u")}
    assert found.namespaces == {("o", "a"), ("o", "b")}
    # An unreadable or unknown scope leaves its whole org out.
    assert found.orgs == {"o", "p", "q"}
    assert Unfinished(users=frozenset({("o", "u")})).covers("o", "any", "u")
    assert not Unfinished(users=frozenset({("o", "u")})).covers("p", "any", "u")


@pytest.mark.asyncio
async def test_a_step_record_read_before_the_migration_counts_every_step_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncpg

    async def fetch(sql: str, *args: Any) -> list[Any]:
        raise asyncpg.exceptions.UndefinedTableError("relation does not exist")

    monkeypatch.setattr(pg, "fetch", fetch)
    assert await mode_steps.open_steps(["a", "b"]) == ["a", "b"]

    async def passed(sql: str, steps: list[str]) -> list[Any]:
        assert sql == mode_steps._PASSED and steps == ["a", "b"]
        return [{"step": "b"}]

    monkeypatch.setattr(pg, "fetch", passed)
    assert await mode_steps.open_steps(["a", "b"]) == ["a"]


# --- the boot -----------------------------------------------------------------------------


def _register(monkeypatch: pytest.MonkeyPatch, source: Callable[[Unfinished], _Source]) -> None:
    """One step in `boot.MODE_STEPS`, made from the test's source."""
    monkeypatch.setattr(boot, "MODE_STEPS", {STEP: lambda _ch, left_out: source(left_out).step()})


@pytest.mark.asyncio
async def test_the_boot_runs_no_statement_under_the_clickhouse_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def refuse(*_: Any) -> Any:
        raise AssertionError("a statement under the ClickHouse authority")

    _register(monkeypatch, lambda _: _Source(_rows(1)))
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "fetch", refuse)
    monkeypatch.setattr(pg, "migration_session", refuse)
    await boot.carry_moved_queues(object())


@pytest.mark.asyncio
async def test_the_boot_with_no_step_sends_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    async def refuse(*_: Any) -> Any:
        raise AssertionError("a statement with no step")

    monkeypatch.setattr(boot, "MODE_STEPS", {})
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", refuse)
    await boot.carry_moved_queues(object())


@pytest.mark.asyncio
async def test_the_boot_runs_an_open_step_with_the_ledgers_unfinished_scopes(
    monkeypatch: pytest.MonkeyPatch, db: _Postgres
) -> None:
    sources: list[_Source] = []

    def source(left_out: Unfinished) -> _Source:
        erased = {"k": 3, "org": "o", "namespace": "ns", "user_id": "erased", "session_id": "-"}
        sources.append(_Source([*_rows(2), erased], left_out))
        return sources[-1]

    async def open_steps(steps: list[str]) -> list[str]:
        return [s for s in steps if s not in db.records]

    async def scopes() -> list[Any]:
        return [{"org": "o", "scope_type": "user_id", "scope_value": "erased"}]

    _register(monkeypatch, source)
    monkeypatch.setattr(mode_steps, "open_steps", open_steps)
    monkeypatch.setattr(pg_ledger, "uncompleted_scopes", scopes)
    await boot.carry_moved_queues(object())
    # The erased user's row is read and left out.
    assert db.copied == [1, 2] and sources[0].reads == [None, 2, 3] and sources[0].clears == 1
    # A passed step is not made again.
    await boot.carry_moved_queues(object())
    assert len(sources) == 1


@pytest.mark.asyncio
async def test_the_boot_carries_the_suites_and_transfers_then_the_steps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.identity.app import transfers_boot
    from server.knowledge.app import suites_boot

    ran: list[str] = []

    async def suites(ch: Any) -> None:
        ran.append("suites")

    async def transfers(ch: Any) -> None:
        ran.append("transfers")

    async def steps(ch: Any) -> None:
        ran.append("steps")

    monkeypatch.setattr(suites_boot, "copy_at_boot", suites)
    monkeypatch.setattr(transfers_boot, "carry_at_boot", transfers)
    monkeypatch.setattr(boot, "carry_moved_queues", steps)
    await boot.carry_clickhouse_only_rows(object())
    assert ran == ["suites", "transfers", "steps"]


def test_the_lifespan_runs_the_steps_before_it_serves_or_starts_workers() -> None:
    wanted = [
        "boot.require_storage_authority",
        "boot.carry_clickhouse_only_rows",
        "_instances.start",
        "_leader.decide_supervisor",
        "_workers_child.worker_runner",
    ]
    assert [c for c in lifespan_calls() if c in wanted] == wanted


# --- the CLI ------------------------------------------------------------------------------


def _steps_open(monkeypatch: pytest.MonkeyPatch, pending: list[str]) -> None:
    async def open_steps(steps: list[str]) -> list[str]:
        assert steps == [STEP]
        return pending

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(boot, "MODE_STEPS", {STEP: lambda _ch, _left_out: _Source([]).step()})
    monkeypatch.setattr(mode_steps, "open_steps", open_steps)


@pytest.mark.asyncio
async def test_a_cli_saga_waits_for_every_step(monkeypatch: pytest.MonkeyPatch) -> None:
    _steps_open(monkeypatch, [STEP])
    with pytest.raises(_ch.ModeStepsOpen, match=STEP):
        await _ch.check_mode_steps()
    _steps_open(monkeypatch, [])
    await _ch.check_mode_steps()


@pytest.mark.asyncio
async def test_an_unread_step_record_refuses_a_cli_saga(monkeypatch: pytest.MonkeyPatch) -> None:
    async def down(steps: list[str]) -> list[str]:
        raise ConnectionRefusedError("no answer")

    _steps_open(monkeypatch, [])
    monkeypatch.setattr(mode_steps, "open_steps", down)
    with pytest.raises(_ch.ModeStepsOpen, match="could not be read"):
        await _ch.check_mode_steps()


@pytest.mark.asyncio
async def test_a_step_record_read_with_no_answer_refuses_within_the_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def hangs(steps: list[str]) -> list[str]:
        await asyncio.sleep(60)
        return []

    _steps_open(monkeypatch, [])
    monkeypatch.setattr(mode_steps, "open_steps", hangs)
    monkeypatch.setattr(_ch, "_STATE_READ_S", 0.01)
    with pytest.raises(_ch.ModeStepsOpen, match="no answer within 0.01 s"):
        await _ch.check_mode_steps()


@pytest.mark.asyncio
async def test_the_clickhouse_authority_reads_no_step_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _steps_open(monkeypatch, [STEP])
    monkeypatch.setattr(pg, "enabled", lambda: False)
    await _ch.check_mode_steps()


@pytest.mark.asyncio
async def test_a_cli_write_that_runs_no_saga_runs_while_a_step_is_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The chart's upgrade hooks (`loom deployment publish`, `loom signing-key
    record-root`) write before any process of the new build boots."""
    from server.settings import settings

    async def state() -> tuple[str, str]:
        return ("open", "")

    _steps_open(monkeypatch, [STEP])
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(_ch, "_read_state", state)
    await _ch.check_acceptance(org_free=_ch.writes("publishes the deployment's configuration"))
    await _ch.check_acceptance(orgs=("o",))


def _gc(monkeypatch: pytest.MonkeyPatch, *, erase: bool) -> list[str]:
    """`loom namespaces-gc`, its connect and its run replaced: what it ran."""
    ran: list[str] = []

    def run_connected(run: Callable[[Any], Coroutine[Any, Any, int]], **_: Any) -> int:
        return asyncio.run(run(object()))

    async def gc_run(*_: Any, **__: Any) -> int:
        ran.append("gc")
        return 0

    monkeypatch.setattr(hygiene, "run_connected", run_connected)
    monkeypatch.setattr(hygiene, "_bucket_client_installed", lambda: True)
    monkeypatch.setattr(hygiene, "_gc_run", gc_run)
    args = argparse.Namespace(
        erase=erase, prefix=["bench-"], namespace=None, worker_pass=False, org="o"
    )
    hygiene._cmd_namespaces_gc(args)
    return ran


def test_namespaces_gc_erase_is_refused_while_a_step_is_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _steps_open(monkeypatch, [STEP])
    with pytest.raises(_ch.ModeStepsOpen):
        _gc(monkeypatch, erase=True)
    # Its dry run only lists.
    assert _gc(monkeypatch, erase=False) == ["gc"]
    _steps_open(monkeypatch, [])
    assert _gc(monkeypatch, erase=True) == ["gc"]


def _re_verify(monkeypatch: pytest.MonkeyPatch, *, resume: bool, erase: bool) -> list[str]:
    """`loom erasure-re-verify`, its connect and its run replaced: what it ran."""
    ran: list[str] = []

    def run_connected(run: Callable[[Any], Coroutine[Any, Any, int]], **_: Any) -> int:
        return asyncio.run(run(object()))

    async def re_verify_run(*_: Any) -> int:
        ran.append("re-verify")
        return 0

    monkeypatch.setattr(hygiene, "run_connected", run_connected)
    monkeypatch.setattr(hygiene, "_bucket_client_installed", lambda: True)
    monkeypatch.setattr(hygiene, "_re_verify_run", re_verify_run)
    hygiene._cmd_erasure_re_verify(argparse.Namespace(resume=resume, erase=erase))
    return ran


def test_erasure_re_verify_resume_and_erase_are_refused_while_a_step_is_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _steps_open(monkeypatch, [STEP])
    for flags in ({"resume": True, "erase": False}, {"resume": False, "erase": True}):
        with pytest.raises(_ch.ModeStepsOpen):
            _re_verify(monkeypatch, **flags)
    # Without either it only reads.
    assert _re_verify(monkeypatch, resume=False, erase=False) == ["re-verify"]
    _steps_open(monkeypatch, [])
    assert _re_verify(monkeypatch, resume=True, erase=True) == ["re-verify"]


# The functions that run an erasure saga, by module.
SAGA_ENTRIES = {
    ("server.erasure.app.saga", "run_saga"),
    ("server.erasure.app.saga", "begin_erasure"),
    ("server.erasure.app.handlers", "handle_erasure_request"),
    ("server.erasure.app.namespace_purge", "erase_namespaces"),
    ("server.erasure.app.namespace_purge", "erase_namespaces_detached"),
    ("server.identity.workers.namespace_gc", "run_pass"),
    ("server.erasure.app.replay", "replay"),
}

# The commands that reach a saga and run without the check, and why.
UNGATED = {
    "restore.py:_cmd_reconcile": (
        "an erasure it runs again was completed by a build that already deleted the rows "
        "in the ClickHouse tables, a step that runs again after a Postgres-only restore "
        "copies nothing, since its clear emptied the live ClickHouse tables, and a step "
        "without a clear carries again, ordered against the replay by its own locks "
        "(`pg_delete_checks`)"
    ),
}


def _calls(fn: ast.AST, funcs: dict[str, ast.AST]) -> set[tuple[str, str]]:
    """What `fn` calls, through the functions of its module it calls: a bare name as
    `("", name)`, a module's function as `(module alias, name)`."""
    found: set[tuple[str, str]] = set()
    todo, seen = [fn], {id(fn)}
    while todo:
        for node in ast.walk(todo.pop()):
            if not isinstance(node, ast.Call):
                continue
            if isinstance(node.func, ast.Name):
                found.add(("", node.func.id))
                callee = funcs.get(node.func.id)
                if callee is not None and id(callee) not in seen:
                    seen.add(id(callee))
                    todo.append(callee)
            elif isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name):
                found.add((node.func.value.id, node.func.attr))
    return found


def _command_names(func: ast.expr) -> list[str]:
    """The command a `set_defaults(func=...)` registers: the function it names, or the one
    a wrapper is called with (`func=_noted(_cmd_list)`)."""
    names = func.args if isinstance(func, ast.Call) else [func]
    return [name.id for name in names if isinstance(name, ast.Name)]


def test_every_cli_command_that_runs_a_saga_waits_for_the_steps() -> None:
    """Each command (`set_defaults(func=...)`) whose calls reach a saga calls the check,
    unless `UNGATED` names it; `test_namespaces_gc_erase_is_refused_while_a_step_is_open`
    and `test_erasure_re_verify_resume_and_erase_are_refused_while_a_step_is_open` pin which
    of its runs it holds back."""
    for module, name in SAGA_ENTRIES:
        assert hasattr(importlib.import_module(module), name), (module, name)
    gated: set[str] = set()
    ungated: set[str] = set()
    for path in sorted((ROOT / "server" / "cli").glob("*.py")):
        tree = ast.parse(path.read_text())
        funcs: dict[str, ast.AST] = {
            n.name: n
            for n in ast.walk(tree)
            if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)
        }
        # The saga entries as this module calls them: by the name it imported, or as an
        # attribute of the module it imported.
        sagas: set[tuple[str, str]] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                sagas.update(
                    (alias.asname, entry)
                    for alias in node.names
                    for mod, entry in SAGA_ENTRIES
                    if alias.asname and mod == alias.name
                )
            if isinstance(node, ast.ImportFrom) and node.module:
                for alias in node.names:
                    local = alias.asname or alias.name
                    if (node.module, alias.name) in SAGA_ENTRIES:
                        sagas.add(("", local))
                    sagas.update(
                        (local, entry)
                        for mod, entry in SAGA_ENTRIES
                        if mod == f"{node.module}.{alias.name}"
                    )
        commands = {
            name
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "set_defaults"
            for kw in node.keywords
            if kw.arg == "func"
            for name in _command_names(kw.value)
        }
        for command in sorted(commands & funcs.keys()):
            called = _calls(funcs[command], funcs)
            where = f"{path.name}:{command}"
            if not called & sagas:
                continue
            if where in UNGATED:
                ungated.add(where)
            else:
                assert ("", "check_mode_steps") in called, where
                gated.add(where)
    assert {"hygiene.py:_cmd_namespaces_gc", "hygiene.py:_cmd_erasure_re_verify"} <= gated
    # Each exemption names a command that still reaches a saga.
    assert ungated == UNGATED.keys()
