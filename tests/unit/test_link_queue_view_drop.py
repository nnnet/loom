"""Under the Postgres authority a non-dry `loom migrate` run, with files pending or not,
and a boot with none pending drop the code-link queue's view once the link worker's first
pass has written its marker, outside the migration lease, each drop's wait for the
replicas bounded (`server.core.schema.link_queue_view`). ClickHouse-only sends none of
the step's statements. The worker's own call is in
tests/unit/test_memory_code_link_cursors_pg.py, and the statements run on a live
ClickHouse in tests/integration/test_code_link_view_drop_pg.py."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import pytest

from server.code.app import memory_links
from server.core import pg
from server.core.schema import link_queue_view
from server.core.schema import migrate as _migrate
from server.core.schema.replicated_mergetree import LEDGER_ENGINE_SQL
from server.memory.app import code_link_cursors
from server.settings import settings

_DROP = "DROP VIEW IF EXISTS loom.memory_code_link_queue_mv"


def _bounded() -> dict[str, Any]:
    return {"distributed_ddl_task_timeout": link_queue_view.wait_s()}


class _Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.result_rows = rows


class _CH:
    """The runner's client: a ledger, whether `system.tables` lists the view and whether
    the marker is written; every statement recorded with its settings."""

    def __init__(self, ledger: dict[str, str], *, listed: bool, marked: bool) -> None:
        self.ledger, self.listed, self.marked = ledger, listed, marked
        self.reads: list[tuple[str, dict[str, Any] | None]] = []
        self.commands: list[tuple[str, dict[str, Any] | None]] = []
        self.closed = False
        self.fail: Exception | None = None

    def query(self, sql: str, parameters: Any = None, settings: Any = None, **_: Any) -> _Result:
        self.reads.append((sql, settings))
        if sql == LEDGER_ENGINE_SQL:
            return _Result([("ReplacingMergeTree",)])
        if sql == link_queue_view.LISTED_SQL:
            assert parameters == {"view": "memory_code_link_queue_mv"}
            return _Result([(int(self.listed),)])
        if "code_index_state" in sql:
            assert parameters == {"ns": "memory_code_links", "key": "revisions"}
            return _Result([(int(self.marked),)])
        if "_migrations" in sql and "WHERE filename" not in sql:
            return _Result(list(self.ledger.items()))
        return _Result([])

    def command(self, stmt: str, settings: Any = None) -> None:
        if stmt == _DROP and self.fail is not None:
            raise self.fail
        self.commands.append((stmt, settings))

    def insert(self, *a: Any, **k: Any) -> None: ...

    def close(self) -> None:
        self.closed = True

    def drops(self) -> list[tuple[str, dict[str, Any] | None]]:
        return [c for c in self.commands if c[0] == _DROP]

    def view_reads(self) -> list[str]:
        return [
            sql
            for sql, _ in self.reads
            if sql == link_queue_view.LISTED_SQL or "code_index_state" in sql
        ]


class _Lease:
    outcome, held, waited_s = "held", True, 0.0

    def __init__(self, log: list[str]) -> None:
        self.log = log
        log.append("lease")

    def renew_if_due(self) -> None: ...

    def release(self) -> None:
        self.log.append("released")


@pytest.fixture
def mig_dir(tmp_path: Path) -> Path:
    d = tmp_path / "migrations"
    d.mkdir()
    (d / "000_init.sql").write_text("CREATE TABLE a (x Int8) ENGINE = Memory;\n")
    (d / "010_two.sql").write_text("ALTER TABLE a ADD COLUMN y Int8;\n")
    return d


def _ledger(d: Path, *, pending: bool) -> dict[str, str]:
    files = sorted(d.glob("*.sql"))[: -1 if pending else None]
    return {f.name: hashlib.sha256(f.read_text().encode()).hexdigest() for f in files}


@pytest.fixture
def run(monkeypatch: pytest.MonkeyPatch, mig_dir: Path):
    """`loom migrate` on `ch`, under the Postgres authority unless `postgres` is False;
    returns its code and the order of the lease's take and release against the drop."""
    log: list[str] = []
    monkeypatch.setattr(_migrate, "_nlp_available", lambda ch: True)
    monkeypatch.setattr(_migrate, "_codec_settings", lambda ch: _migrate.NO_CODEC)
    monkeypatch.setattr(_migrate, "_acquire_lease", lambda ch: _Lease(log))

    def go(ch: _CH, *args: str, postgres: bool = True) -> tuple[int, list[str]]:
        monkeypatch.setattr(pg, "enabled", lambda: postgres)
        real = ch.command

        def command(stmt: str, settings: Any = None) -> None:
            if stmt == _DROP:
                log.append("drop")
            real(stmt, settings)

        ch.command = command  # type: ignore[method-assign]
        monkeypatch.setattr(_migrate, "client", lambda **_: ch)  # the drop's own one too
        rc = _migrate.main(["--migrations-dir", str(mig_dir), *args], check_server=False)
        return rc, log

    return go


def test_with_nothing_pending_the_run_drops_the_view_and_takes_no_lease(
    run, mig_dir: Path, capsys
) -> None:
    # Fails before the step: nothing pending sends no statement after the ledger read.
    ch = _CH(_ledger(mig_dir, pending=False), listed=True, marked=True)
    rc, log = run(ch)
    assert rc == 0
    assert ch.drops() == [(_DROP, _bounded())]
    assert log == ["drop"]  # no lease: one idempotent statement
    marker = [s for sql, s in ch.reads if "code_index_state" in sql]
    assert marker == [{"select_sequential_consistency": 1}]
    assert "dropped loom.memory_code_link_queue_mv" in capsys.readouterr().out


def test_with_files_pending_the_drop_follows_them_outside_the_lease(run, mig_dir: Path) -> None:
    ch = _CH(_ledger(mig_dir, pending=True), listed=True, marked=True)
    rc, log = run(ch)
    assert rc == 0
    assert [c for c, _ in ch.commands] == ["ALTER TABLE a ADD COLUMN y Int8", _DROP]
    assert log == ["lease", "released", "drop"]


@pytest.mark.parametrize(("listed", "marked"), [(False, True), (True, False)])
def test_without_the_view_or_the_marker_nothing_is_dropped(
    run, mig_dir: Path, listed: bool, marked: bool
) -> None:
    ch = _CH(_ledger(mig_dir, pending=False), listed=listed, marked=marked)
    assert run(ch)[0] == 0
    assert ch.commands == []
    if not listed:  # the marker is read only for a view that is there
        assert ch.view_reads() == [link_queue_view.LISTED_SQL]


def test_a_dry_run_says_it_would_drop_and_sends_no_drop(run, mig_dir: Path, capsys) -> None:
    ch = _CH(_ledger(mig_dir, pending=False), listed=True, marked=True)
    assert run(ch, "--dry-run")[0] == 0
    assert ch.commands == []
    assert (
        "loom.memory_code_link_queue_mv: dropped by a run that applies" in capsys.readouterr().out
    )


def test_a_failed_drop_is_reported_and_the_run_succeeds(run, mig_dir: Path, capsys, caplog) -> None:
    ch = _CH(_ledger(mig_dir, pending=False), listed=True, marked=True)
    ch.fail = RuntimeError("replica down")
    assert run(ch)[0] == 0
    assert "not dropped (RuntimeError); the next run drops it" in capsys.readouterr().err
    assert "memory_code_link_queue_mv not dropped: replica down" in caplog.text


@pytest.mark.parametrize("pending", [False, True])
def test_clickhouse_only_sends_none_of_the_step_s_statements(
    run, mig_dir: Path, pending: bool
) -> None:
    ch = _CH(_ledger(mig_dir, pending=pending), listed=True, marked=True)
    assert run(ch, postgres=False)[0] == 0
    assert ch.view_reads() == [] and ch.drops() == []


def test_the_worker_s_drop_bounds_the_replicas_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _CH({}, listed=True, marked=False)
    opened: list[dict[str, Any]] = []

    def client(**kw: Any) -> _CH:
        opened.append(kw)
        return ch

    monkeypatch.setattr(_migrate, "client", client)
    link_queue_view.drop_within(60)
    # the worker has just written the marker: no read, wherever the step looks for it
    assert ch.reads == []
    assert ch.drops() == [(_DROP, {"distributed_ddl_task_timeout": 60})]
    # one attempt, no session, a read that outlasts the server's own wait
    assert opened == [{"receive_timeout_s": 70, "retries": False, "session": False}]
    assert ch.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("postgres", [True, False])
async def test_a_boot_with_nothing_pending_runs_the_step_alone_under_postgres(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    # Fails before the fix: a boot with nothing pending never reached the step, so a view
    # a ClickHouse restore brought back stayed until a release shipped a migration file.
    from server import boot

    ch = _CH({}, listed=True, marked=True)
    opened: list[dict[str, Any]] = []

    def client(**kw: Any) -> _CH:
        opened.append(kw)
        return ch

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(settings, "memory_code_links_interval_seconds", 30)
    monkeypatch.setattr(_migrate, "client", client)

    def migrate(argv: list[str]) -> int:
        raise AssertionError("no migration runs")

    rc = await boot.run_fenced_boot_migrations(object(), migrate, enabled=True, pending=lambda: [])
    assert rc == 0
    # a replica that does not answer holds the boot 30 s, not the server's 180 s
    assert ch.drops() == ([(_DROP, {"distributed_ddl_task_timeout": 30})] if postgres else [])
    reads = {"receive_timeout_s": 40, "retries": False, "session": False}
    assert opened == ([{}, reads] if postgres else [])  # ClickHouse-only opens no client
    assert ch.closed is postgres


def test_the_boot_s_step_leaves_the_view_when_clickhouse_does_not_answer(
    monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    def client() -> _CH:
        raise ConnectionError("refused")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(_migrate, "client", client)
    _migrate.drop_link_queue_view()
    assert "memory_code_link_queue_mv not dropped: refused" in caplog.text


def test_the_step_reads_the_worker_s_marker() -> None:
    assert link_queue_view.STATE_NAMESPACE == memory_links.MEMORY_CURSOR_NS
    assert link_queue_view.MARKER == code_link_cursors.MARKER
