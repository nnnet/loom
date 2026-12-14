"""`loom migrate` applies its files under the provider fence: never while a model change
is pending, and with the configuration lock held until the files end."""

from __future__ import annotations

import argparse
import asyncio
import json
import threading
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest

from server.cli import _ch, serve
from server.core import ch as core_ch
from server.core import pg_profile
from server.core.ch import sequential_reads_active
from server.core.schema import migrate
from server.insights.store import provider_configuration, provider_lock


@pytest.fixture(autouse=True)
def _keep_sigint():
    """`_to_the_end` ignores Ctrl-C after a cancellation; no test may leave it so."""
    import signal

    handler = signal.getsignal(signal.SIGINT)
    yield
    signal.signal(signal.SIGINT, handler)


class _Lock:
    held, lost = True, False


@pytest.fixture
def fence(monkeypatch: pytest.MonkeyPatch):
    client = AsyncMock()
    client.query_one.return_value = {"n": 1}
    monkeypatch.setattr(core_ch, "get_client", lambda: client)
    held: list[bool] = []
    waits_on: list[str] = []
    client.waits_on = waits_on
    # The discard's store gate, recorded; its own tests make it refuse.
    client.gated = []
    monkeypatch.setattr(
        pg_profile, "check_configured", AsyncMock(side_effect=lambda ch: client.gated.append(ch))
    )
    monkeypatch.setattr(
        _ch, "check_org_free", AsyncMock(side_effect=lambda free: client.gated.append(free))
    )

    @asynccontextmanager
    async def lock(*, wait_s: float = 5, on_wait=None):
        assert wait_s == 7
        if waits_on:
            on_wait(waits_on[0])
        held.append(True)
        try:
            yield _Lock()
        finally:
            held.pop()

    monkeypatch.setattr(provider_lock, "configuration_lock", lock)
    rows: list[dict] = []

    async def configurations(*, ch):
        assert ch is client and sequential_reads_active()
        return rows

    monkeypatch.setattr(provider_configuration, "configurations", configurations)
    return client, held, rows


@pytest.mark.parametrize("state", ["queued", "rebuilding", "validating", "failed"])
def test_a_pending_model_change_refuses_the_files(fence, state, capsys) -> None:
    client, held, rows = fence
    rows.append({"state": state, "progress": ""})
    apply = Mock(return_value=0)
    assert _ch.run_fenced_migrations(apply, wait_s=7) == 1
    apply.assert_not_called()
    assert "A model change is pending" in capsys.readouterr().err
    client.disconnect.assert_awaited_once()


def test_the_files_run_with_the_lock_held(fence) -> None:
    client, held, _ = fence

    def apply() -> int:
        assert held and threading.current_thread() is not threading.main_thread()
        return 3

    assert _ch.run_fenced_migrations(apply, wait_s=7) == 3
    assert not held
    client.disconnect.assert_awaited_once()


def _migrate_args(**flags: object) -> argparse.Namespace:
    return argparse.Namespace(
        **{
            "status": False,
            "dry_run": False,
            "strict": False,
            "target": None,
            "migrations_dir": None,
            "discard_failed_model_change": False,
            **flags,
        }
    )


@pytest.fixture
def postgres_step(monkeypatch: pytest.MonkeyPatch):
    from server.core.schema import pg_migrate

    client = AsyncMock()
    monkeypatch.setattr(core_ch, "get_client", lambda: client)
    order: list[str] = []

    async def check(ch) -> None:
        assert ch is client
        order.append("checked")

    async def apply() -> list[str]:
        order.append("applied")
        return ["046_more.sql"]

    monkeypatch.setattr(pg_profile, "check_recorded_deployment", check)
    monkeypatch.setattr(pg_migrate, "migrate", apply)
    return client, order


def test_the_postgres_step_checks_the_deployment_before_its_files(postgres_step, capsys) -> None:
    client, order = postgres_step
    assert _ch.run_postgres_migrations() == 0
    assert order == ["checked", "applied"]
    assert "Postgres: 1 migration(s) applied" in capsys.readouterr().out
    client.disconnect.assert_awaited_once()


def test_the_postgres_step_on_another_deployment_applies_nothing(
    postgres_step, monkeypatch, capsys
) -> None:
    from server.core import pg
    from server.core.schema import pg_migrate

    client, _ = postgres_step
    monkeypatch.setattr(
        pg_profile,
        "check_recorded_deployment",
        AsyncMock(side_effect=pg.AuthorityMismatch("records no authority")),
    )
    monkeypatch.setattr(pg_migrate, "migrate", Mock(side_effect=AssertionError))
    assert _ch.run_postgres_migrations() == 1
    assert "records no authority" in capsys.readouterr().err
    client.disconnect.assert_awaited_once()


def test_a_failed_postgres_file_says_so(postgres_step, monkeypatch, capsys) -> None:
    from server.core.schema import pg_migrate

    monkeypatch.setattr(pg_migrate, "migrate", AsyncMock(side_effect=OSError("refused")))
    assert _ch.run_postgres_migrations() == 1
    assert "the Postgres migrations failed: refused" in capsys.readouterr().err


def test_a_database_before_provider_configuration_takes_no_lock(fence) -> None:
    client, held, _ = fence
    client.query_one.return_value = {"n": 0}

    def apply() -> int:
        assert not held
        return 0

    assert _ch.run_fenced_migrations(apply, wait_s=7) == 0


def test_a_lock_held_elsewhere_refuses(fence, monkeypatch, capsys) -> None:
    @asynccontextmanager
    async def missed(**kwargs):
        raise provider_lock.ConfigurationLockUnavailable("provider_configuration_lock_unavailable")
        yield

    monkeypatch.setattr(provider_lock, "configuration_lock", missed)
    apply = Mock(return_value=0)
    assert _ch.run_fenced_migrations(apply, wait_s=7) == 1
    apply.assert_not_called()
    assert "loom provider-lock clear" in capsys.readouterr().err


@pytest.mark.asyncio
async def test_an_interrupt_waits_for_the_files_before_it_ends_the_block() -> None:
    """Released at Ctrl-C, the lock would let a rebuild start under a running file."""
    done = threading.Event()
    run = asyncio.ensure_future(asyncio.to_thread(lambda: done.wait(5) and 0))
    task = asyncio.ensure_future(_ch._to_the_end(run, lost=lambda: False))
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.sleep(0.01)
    assert not task.done()
    done.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert run.done()


@pytest.fixture
def runner(monkeypatch: pytest.MonkeyPatch, tmp_path):
    """`migrate.main` on a journal of one file; `order` records its preflight, its
    connect and its files."""
    (tmp_path / "900_new.sql").write_text("SELECT 1;\n")
    order: list[str] = []

    def connect() -> object:
        order.append("client")
        return object()

    monkeypatch.setattr(migrate, "client", connect)
    monkeypatch.setattr(migrate, "_check_server", lambda args: order.append("preflight"))
    monkeypatch.setattr(migrate, "_plain_install_refused", lambda ch: False)
    monkeypatch.setattr(migrate, "ledger_uses_replicated_mergetree", Mock(return_value=False))
    applied: dict[str, str] = {}
    monkeypatch.setattr(migrate, "applied_migrations", lambda ch: applied)
    monkeypatch.setattr(migrate, "_apply_pending", Mock(return_value=0))

    def files(*args: object) -> int:
        order.append("files")
        return 0

    apply = Mock(side_effect=files)
    monkeypatch.setattr(migrate, "_apply_under_lease", apply)
    return tmp_path, applied, apply, order


@pytest.mark.parametrize("flag", ["--status", "--dry-run"])
def test_a_read_only_run_needs_no_fence(runner, flag) -> None:
    mig_dir, _, apply, _ = runner
    fence = Mock(side_effect=AssertionError)
    assert migrate.main(["--migrations-dir", str(mig_dir), flag], fence=fence) == 0
    fence.assert_not_called()
    apply.assert_not_called()


def test_nothing_pending_needs_no_fence(runner) -> None:
    mig_dir, applied, apply, _ = runner
    applied["900_new.sql"] = ""
    fence = Mock(side_effect=AssertionError)
    assert migrate.main(["--migrations-dir", str(mig_dir)], fence=fence) == 0
    fence.assert_not_called()


def test_pending_files_apply_inside_the_fence(runner) -> None:
    mig_dir, _, apply, _ = runner
    inside: list[bool] = []

    def fence(run):
        inside.append(True)
        try:
            return run()
        finally:
            inside.pop()

    apply.side_effect = lambda *a: 5 if inside else 0
    assert migrate.main(["--migrations-dir", str(mig_dir)], fence=fence) == 5


@pytest.mark.parametrize("postgres", [False, True])
@pytest.mark.parametrize("pending", [False, True])
def test_loom_migrate_applies_postgres_files_after_the_clickhouse_preflight(
    runner, monkeypatch, postgres, pending
) -> None:
    """After the preflight, which creates a missing database and refuses a server the
    files cannot run on; whether a ClickHouse file is pending or not, as a release may
    add a Postgres file alone. The copies of moved tables the boot would make run last.
    ClickHouse-only has no Postgres step."""
    from server.core import pg

    mig_dir, applied, _, order = runner
    if not pending:
        applied["900_new.sql"] = ""

    def postgres_files() -> int:
        order.append("postgres")
        return 0

    def fenced(apply, **_) -> int:
        order.append("fence")
        return apply()

    def copies() -> int:
        order.append("copies")
        return 0

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(_ch, "run_postgres_migrations", postgres_files)
    monkeypatch.setattr(_ch, "run_fenced_migrations", fenced)
    monkeypatch.setattr(_ch, "run_table_copies", copies)
    assert serve._cmd_migrate(_migrate_args(migrations_dir=str(mig_dir))) == 0
    assert order == [
        "preflight",
        "client",
        *(["postgres"] if postgres else []),
        *(["fence", "files"] if pending else []),
        *(["copies"] if postgres else []),
    ]


@pytest.mark.parametrize("flag", ["status", "dry_run"])
def test_a_read_only_loom_migrate_applies_no_postgres_file(runner, monkeypatch, flag) -> None:
    from server.core import pg

    mig_dir, _, _, _ = runner
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(_ch, "run_postgres_migrations", Mock(side_effect=AssertionError))
    monkeypatch.setattr(_ch, "run_table_copies", Mock(side_effect=AssertionError))
    assert serve._cmd_migrate(_migrate_args(migrations_dir=str(mig_dir), **{flag: True})) == 0


def test_a_failed_clickhouse_file_or_a_target_copies_nothing(runner, monkeypatch) -> None:
    """The copies run only once every file applied: a failed fence, or a migration to a
    target version, leaves them to the boot."""
    from server.core import pg

    mig_dir, _, _, _ = runner
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(_ch, "run_postgres_migrations", lambda: 0)
    monkeypatch.setattr(_ch, "run_table_copies", Mock(side_effect=AssertionError))
    monkeypatch.setattr(_ch, "run_fenced_migrations", lambda apply, **_: 1)
    assert serve._cmd_migrate(_migrate_args(migrations_dir=str(mig_dir))) == 1
    monkeypatch.setattr(_ch, "run_fenced_migrations", lambda apply, **_: apply())
    assert serve._cmd_migrate(_migrate_args(migrations_dir=str(mig_dir), target=1)) == 0


def test_a_failed_postgres_step_applies_no_clickhouse_file(runner, monkeypatch) -> None:
    from server.core import pg

    mig_dir, _, _, order = runner
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(_ch, "run_postgres_migrations", lambda: 1)
    monkeypatch.setattr(_ch, "run_fenced_migrations", Mock(side_effect=AssertionError))
    assert serve._cmd_migrate(_migrate_args(migrations_dir=str(mig_dir))) == 1
    assert order == ["preflight", "client"]


def test_a_refused_preflight_applies_no_postgres_file(runner, monkeypatch, capsys) -> None:
    from server.core import pg
    from server.core.schema import preflight

    mig_dir, _, _, _ = runner

    def refuse(args) -> None:
        raise preflight.PreflightError("the server has no Keeper configured")

    monkeypatch.setattr(migrate, "_check_server", refuse)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(_ch, "run_postgres_migrations", Mock(side_effect=AssertionError))
    assert serve._cmd_migrate(_migrate_args(migrations_dir=str(mig_dir))) == 1
    assert "no Keeper configured" in capsys.readouterr().err


def test_loom_migrate_fences_with_the_boot_wait(monkeypatch) -> None:
    seen: dict = {}

    def main(argv, *, fence, prepare):
        seen["argv"] = argv
        return fence(lambda: 4)

    monkeypatch.setattr(migrate, "main", main)
    monkeypatch.setattr(
        _ch,
        "run_fenced_migrations",
        lambda apply, *, wait_s, discard_failed: (wait_s, discard_failed, apply()),
    )
    ns = argparse.Namespace(
        status=False,
        dry_run=False,
        strict=False,
        target=None,
        migrations_dir=None,
        discard_failed_model_change=True,
    )
    from server.settings import settings

    assert serve._cmd_migrate(ns) == (settings.boot_migrate_lease_wait_s, True, 4)
    assert seen["argv"] == []


@pytest.mark.asyncio
async def test_after_the_first_interrupt_ctrl_c_is_ignored(monkeypatch) -> None:
    """A second Ctrl-C would stop the loop and the lock's renewal under a running file."""
    import signal

    handlers: list = []
    monkeypatch.setattr(signal, "signal", lambda sig, h: handlers.append((sig, h)))
    done = threading.Event()
    run = asyncio.ensure_future(asyncio.to_thread(lambda: done.wait(5) and 0))
    task = asyncio.ensure_future(_ch._to_the_end(run, lost=lambda: False))
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.sleep(0.01)
    done.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert handlers == [(signal.SIGINT, signal.SIG_IGN)]


def test_an_unanswered_lock_store_names_its_cause(fence, monkeypatch, capsys) -> None:
    @asynccontextmanager
    async def unanswered(**kwargs):
        raise provider_lock.ConfigurationLockUnavailable("x") from OSError("keeper down")
        yield

    monkeypatch.setattr(provider_lock, "configuration_lock", unanswered)
    assert _ch.run_fenced_migrations(Mock(return_value=0), wait_s=7) == 1
    err = capsys.readouterr().err
    assert "keeper down" in err and "provider-lock clear" not in err


def _failed(phase: str) -> dict:
    return {"state": "failed", "config_id": "c1", "progress": json.dumps({"phase": phase})}


@pytest.fixture
def discarded(monkeypatch: pytest.MonkeyPatch) -> list:
    from server.insights.app import provider_discard

    calls: list = []

    async def discard_held(config_id, lock):
        calls.append((config_id, lock.held))

    monkeypatch.setattr(provider_discard, "discard_held", discard_held)
    return calls


@pytest.mark.parametrize("phase", ["drain", "snapshot", "rebuild", "verify"])
def test_a_change_failed_before_publication_is_discarded_after_the_files(
    fence, discarded, phase, capsys
) -> None:
    _, held, rows = fence
    rows.append(_failed(phase))
    order: list[str] = []

    def apply() -> int:
        order.append("files")
        return 0

    assert _ch.run_fenced_migrations(apply, wait_s=7, discard_failed=True) == 0
    assert order == ["files"] and discarded == [("c1", True)]
    assert "discarded the failed model change c1" in capsys.readouterr().out


def test_a_failed_file_keeps_the_change_pending(fence, discarded, capsys) -> None:
    _, _, rows = fence
    rows.append(_failed("verify"))
    assert _ch.run_fenced_migrations(Mock(return_value=1), wait_s=7, discard_failed=True) == 1
    assert discarded == []
    assert "never retry it" in capsys.readouterr().err


@pytest.mark.parametrize("phase", ["publish", "cleanup", "activate"])
def test_a_change_failed_at_publication_or_later_still_refuses(
    fence, discarded, phase, capsys
) -> None:
    _, _, rows = fence
    rows.append(_failed(phase))
    apply = Mock(return_value=0)
    assert _ch.run_fenced_migrations(apply, wait_s=7, discard_failed=True) == 1
    apply.assert_not_called()
    err = capsys.readouterr().err
    assert "A model change is pending" in err and "--discard-failed-model-change" not in err


def test_without_the_flag_a_discardable_change_refuses_and_names_it(fence, capsys) -> None:
    _, _, rows = fence
    rows.append(_failed("rebuild"))
    apply = Mock(return_value=0)
    assert _ch.run_fenced_migrations(apply, wait_s=7) == 1
    apply.assert_not_called()
    assert "loom migrate --discard-failed-model-change" in capsys.readouterr().err


def test_a_refused_discard_says_never_to_retry(fence, monkeypatch, capsys) -> None:
    from fastapi import HTTPException

    from server.insights.app import provider_discard

    _, _, rows = fence
    rows.append(_failed("snapshot"))

    async def refused(config_id, lock):
        raise HTTPException(409, "copies in use")

    monkeypatch.setattr(provider_discard, "discard_held", refused)
    assert _ch.run_fenced_migrations(Mock(return_value=0), wait_s=7, discard_failed=True) == 1
    err = capsys.readouterr().err
    assert "copies in use" in err and "never retry it" in err


def test_a_discard_cut_short_after_the_files_says_never_to_retry(
    fence, monkeypatch, capsys
) -> None:
    from server.insights.app import provider_discard

    _, _, rows = fence
    rows.append(_failed("rebuild"))

    async def lapsed(config_id, lock):
        raise provider_lock.ConfigurationLockUnavailable("provider_configuration_lock_lost")

    monkeypatch.setattr(provider_discard, "discard_held", lapsed)
    assert _ch.run_fenced_migrations(Mock(return_value=0), wait_s=7, discard_failed=True) == 1
    assert "c1 is still pending" in capsys.readouterr().err


@pytest.mark.asyncio
async def test_a_lock_lost_after_ctrl_c_is_still_reported(monkeypatch, capsys) -> None:
    import signal

    monkeypatch.setattr(signal, "signal", lambda sig, h: None)
    lost = [False]
    done = threading.Event()
    run = asyncio.ensure_future(asyncio.to_thread(lambda: done.wait(5) and 0))
    task = asyncio.ensure_future(_ch._to_the_end(run, lost=lambda: lost[0]))
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.sleep(0.01)
    lost[0] = True
    task.cancel()
    await asyncio.sleep(0.01)
    done.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert "lock was lost" in capsys.readouterr().err


def test_a_plain_run_reports_a_lost_lock(fence, monkeypatch, capsys) -> None:
    """Lost, the lease cancels the block: reported, and Ctrl-C ignored until the files end."""
    import signal

    handlers: list = []
    monkeypatch.setattr(signal, "signal", lambda sig, h: handlers.append((sig, h)))
    _, held, _ = fence
    monkeypatch.setattr(_Lock, "lost", True)

    async def lose(task_ref):
        await asyncio.sleep(0.01)
        task_ref.cancel()

    def apply() -> int:
        threading.Event().wait(0.1)
        return 0

    real = _ch._to_the_end

    async def cancelled_once(run, *, lost):
        asyncio.get_running_loop().create_task(lose(asyncio.current_task()))
        return await real(run, lost=lost)

    monkeypatch.setattr(_ch, "_to_the_end", cancelled_once)
    # The real lease turns this cancellation into LeaseLost; the fake lock leaves it.
    with pytest.raises(asyncio.CancelledError):
        _ch.run_fenced_migrations(apply, wait_s=7)
    assert (signal.SIGINT, signal.SIG_IGN) in handlers
    assert "lock was lost" in capsys.readouterr().err


def test_the_discard_flag_with_nothing_pending_still_discards(monkeypatch) -> None:
    """A rerun after a discard cut short finds every file applied: the flag still acts."""
    monkeypatch.setattr(migrate, "main", lambda argv, *, fence, prepare: 0)
    calls: list = []

    def fenced(apply, *, wait_s, discard_failed):
        calls.append((apply(), discard_failed))
        return 0

    monkeypatch.setattr(_ch, "run_fenced_migrations", fenced)
    ns = argparse.Namespace(
        status=False,
        dry_run=False,
        strict=False,
        target=None,
        migrations_dir=None,
        discard_failed_model_change=True,
    )
    assert serve._cmd_migrate(ns) == 0
    assert calls == [(0, True)]


def test_a_failed_run_with_the_discard_flag_discards_nothing(monkeypatch) -> None:
    monkeypatch.setattr(migrate, "main", lambda argv, *, fence, prepare: 1)
    monkeypatch.setattr(_ch, "run_fenced_migrations", Mock(side_effect=AssertionError))
    ns = argparse.Namespace(
        status=False,
        dry_run=False,
        strict=False,
        target=None,
        migrations_dir=None,
        discard_failed_model_change=True,
    )
    assert serve._cmd_migrate(ns) == 1


@pytest.mark.parametrize(
    "preview",
    [{"status": True}, {"dry_run": True}, {"target": 12}, {"migrations_dir": "/old/journal"}],
)
def test_the_discard_flag_refuses_a_preview_a_target_or_another_journal(
    monkeypatch, preview, capsys
) -> None:
    monkeypatch.setattr(migrate, "main", Mock(side_effect=AssertionError))
    monkeypatch.setattr(_ch, "run_fenced_migrations", Mock(side_effect=AssertionError))
    ns = argparse.Namespace(
        **{
            "status": False,
            "dry_run": False,
            "strict": False,
            "target": None,
            "migrations_dir": None,
            "discard_failed_model_change": True,
            **preview,
        }
    )
    assert serve._cmd_migrate(ns) == 2
    assert "goes without --status, --dry-run, --target and --migrations-dir" in (
        capsys.readouterr().err
    )


def test_a_discarding_run_is_gated_before_the_lock(fence, discarded) -> None:
    """A discard commits settings and drops tables: the org-free write gate, first."""
    client, held, rows = fence
    rows.append(_failed("verify"))
    order: list[str] = []
    client.gated = order  # the gate records into the same list as the files

    def apply() -> int:
        order.append("files")
        return 0

    assert _ch.run_fenced_migrations(apply, wait_s=7, discard_failed=True) == 0
    configured, free, files = order
    assert configured is client and free.kind == "write" and files == "files"


def test_a_discard_on_another_deployments_stores_refuses_before_the_lock(
    fence, discarded, monkeypatch, capsys
) -> None:
    from server.core import pg

    _, held, rows = fence
    rows.append(_failed("verify"))
    monkeypatch.setattr(
        pg_profile,
        "check_configured",
        AsyncMock(side_effect=pg.AuthorityMismatch("records no Postgres authority")),
    )
    entered = Mock()
    monkeypatch.setattr(provider_lock, "configuration_lock", entered)
    apply = Mock(return_value=0)
    assert _ch.run_fenced_migrations(apply, wait_s=7, discard_failed=True) == 1
    apply.assert_not_called()
    entered.assert_not_called()
    assert discarded == [] and "records no Postgres authority" in capsys.readouterr().err


def test_a_discard_on_another_cells_stores_refuses_before_the_lock(
    fence, discarded, monkeypatch
) -> None:
    _, _, rows = fence
    rows.append(_failed("verify"))
    monkeypatch.setattr(
        _ch, "check_org_free", AsyncMock(side_effect=_ch.OrgNotHeld("refusing: cell b"))
    )
    entered = Mock()
    monkeypatch.setattr(provider_lock, "configuration_lock", entered)
    apply = Mock(return_value=0)
    with pytest.raises(_ch.OrgNotHeld):
        _ch.run_fenced_migrations(apply, wait_s=7, discard_failed=True)
    apply.assert_not_called()
    entered.assert_not_called()
    assert discarded == []


def test_a_plain_run_is_not_gated(fence) -> None:
    """The files alone write schema, not settings: a fresh install has nothing to check."""
    client, _, _ = fence
    assert _ch.run_fenced_migrations(Mock(return_value=0), wait_s=7) == 0
    assert client.gated == []


def test_the_holder_waited_on_is_named_with_its_clear_command(fence, capsys) -> None:
    client, _, _ = fence
    client.waits_on.append("other/1")
    assert _ch.run_fenced_migrations(Mock(return_value=0), wait_s=7) == 0
    err = capsys.readouterr().err
    assert "held by other/1" in err and "loom provider-lock clear --holder other/1" in err


def test_a_busy_lock_refusal_names_the_holder(fence, monkeypatch, capsys) -> None:
    @asynccontextmanager
    async def busy(*, wait_s, on_wait=None):
        on_wait("other/1")
        raise provider_lock.ConfigurationLockUnavailable("provider_configuration_lock_unavailable")
        yield

    monkeypatch.setattr(provider_lock, "configuration_lock", busy)
    assert _ch.run_fenced_migrations(Mock(return_value=0), wait_s=7) == 1
    assert "`loom provider-lock clear --holder other/1`)" in capsys.readouterr().err


@pytest.mark.asyncio
@pytest.mark.parametrize("cancels", [1, 2])  # the loss and Ctrl-C as one, or one after
async def test_a_lost_lock_waits_and_ignores_ctrl_c(monkeypatch, capsys, cancels) -> None:
    """After a loss the key still names this command; a Ctrl-C would only put a
    traceback where the exit code goes, since the file's thread is joined at exit."""
    import signal

    handlers: list = []
    monkeypatch.setattr(signal, "signal", lambda sig, h: handlers.append((sig, h)))
    done = threading.Event()
    run = asyncio.ensure_future(asyncio.to_thread(lambda: done.wait(5) and 0))
    task = asyncio.ensure_future(_ch._to_the_end(run, lost=lambda: True))
    for _ in range(cancels):
        await asyncio.sleep(0.01)
        task.cancel()
    await asyncio.sleep(0.01)
    done.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert handlers == [(signal.SIGINT, signal.SIG_IGN)]
    err = capsys.readouterr().err
    assert err.count("lock was lost; waiting for the running migration files") == 1
