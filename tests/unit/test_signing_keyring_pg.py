"""The signing keyring under the Postgres authority, with `pg_keyring` faked; its statements
run on a real Postgres in tests/integration/test_signing_keys_pg.py."""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import hashlib
import hmac
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from server.auth import keyring, pg_keyring
from server.cli import doctor, signing_keys
from server.cli import secrets as secrets_cli
from server.cli.app import main
from server.core import leases, pg, pg_copy
from server.core.secrets_at_rest import seal, unseal
from server.observability import problems
from server.observability.problems import HealthState
from server.settings import settings

ROOT = Path(__file__).resolve().parents[2]
ROOT_SECRET = "r" * 40


def _record(secret: str) -> str:
    mac = hmac.new(secret.encode(), keyring._ROOT_LABEL, hashlib.sha256).hexdigest()
    return keyring._ROOT_PREFIX + mac


class _Postgres:
    """pg_keyring in memory: rows by kid, each with its times, on a clock of its own."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.clock = datetime(2026, 1, 1, 12, 0, 0)
        self.calls: list[str] = []
        self.fail = False

    def _call(self, name: str) -> None:
        self.calls.append(name)
        if self.fail:
            raise ConnectionError("Postgres went away")

    def add(self, kid: str, secret: str = "s" * 40, **row: Any) -> None:
        self.rows[kid] = {
            "kid": kid,
            "algorithm": "HS256",
            "sealed_key": seal("signing_key", secret),
            "public_pem": "",
            "created_at": self.clock,
            "activate_at": self.clock - timedelta(minutes=5),
            "retired_at": None,
            **row,
        }

    async def rows_(self, conn: Any = None) -> list[dict[str, Any]]:
        self._call("rows")
        return [
            {
                "kid": r["kid"],
                "algorithm": r["algorithm"],
                "sealed_key": r["sealed_key"],
                "public_pem": r["public_pem"],
                "activate_at": r["activate_at"],
                "retired": r["retired_at"] is not None,
                "server_now": self.clock,
            }
            for r in self.rows.values()
        ]

    async def get(self, kid: str) -> dict[str, Any] | None:
        self._call("get")
        return self.rows.get(kid)

    async def listing(self) -> list[dict[str, Any]]:
        self._call("listing")
        return sorted(self.rows.values(), key=lambda r: r["activate_at"])

    async def now(self) -> datetime:
        self._call("now")
        return self.clock

    async def record_root(self, kid: str, record: str, *, force: bool) -> None:
        self._call("record_root")
        row = self.rows.get(kid)
        if row is None:
            self.rows[kid] = {
                "kid": kid,
                "algorithm": "HS256",
                "sealed_key": record,
                "public_pem": "",
                "created_at": self.clock,
                "activate_at": datetime(1970, 1, 1),
                "retired_at": None,
            }
        elif force or not row["sealed_key"]:
            row["sealed_key"] = record

    async def insert(self, row: dict[str, Any]) -> None:
        self._call("insert")
        assert row["kid"] not in self.rows
        self.rows[row["kid"]] = dict(row)

    async def retire(self, kid: str, at: datetime, *, root_record: str) -> None:
        self._call("retire")
        if kid not in self.rows:
            await self.record_root(kid, root_record, force=True)
        self.rows[kid]["retired_at"] = at

    async def root_record(self, kid: str) -> str:
        self._call("root_record")
        return str(self.rows.get(kid, {}).get("sealed_key", ""))


class _Recorder:
    """A ClickHouse client that records each statement; a statement on anything but
    loom.keyring_readers fails under Postgres."""

    def __init__(self, *, strict: bool = True, rows: list[dict[str, Any]] | None = None) -> None:
        self.statements: list[str] = []
        self.strict = strict
        self.rows = rows or []

    def _note(self, sql: str) -> None:
        self.statements.append(sql)
        if self.strict:
            assert "loom.keyring_readers" in sql, f"a ClickHouse statement under Postgres: {sql}"

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self._note(sql)
        return list(self.rows) if "loom.signing_keys" in sql else []

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        self._note(sql)
        if "now64(3) AS now" in sql:
            return {"now": keyring._now()}
        return {"s": 0} if "loom.keyring_readers" in sql else None

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        self._note(f"INSERT INTO {table}")

    async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
        self._note(sql)


class _HeldLease:
    held = True

    @asynccontextmanager
    async def renewed(self) -> AsyncIterator[_HeldLease]:
        yield self


async def _always_held(*_: Any, **__: Any) -> _HeldLease:
    return _HeldLease()


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> _Postgres:
    fake = _Postgres()
    monkeypatch.setattr(settings, "jwt_secret", ROOT_SECRET)
    monkeypatch.setattr(leases, "take", _always_held)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    for name in ("get", "listing", "now", "record_root", "insert", "retire", "root_record"):
        monkeypatch.setattr(pg_keyring, name, getattr(fake, name))
    monkeypatch.setattr(pg_keyring, "rows", fake.rows_)
    keyring._reset_for_tests()
    yield fake
    keyring._reset_for_tests()


async def test_the_refresh_reads_postgres_on_its_clock(postgres: _Postgres) -> None:
    """The keyring and the clock its activations are judged on are Postgres's: a key
    Postgres's clock says is active signs, whatever this host's clock says."""
    postgres.clock = keyring._now() + timedelta(minutes=10)  # this host runs behind
    postgres.add("k1", activate_at=postgres.clock - timedelta(minutes=1))
    ch = _Recorder()
    assert await keyring.refresh(ch=ch)
    assert keyring.signing_key().kid == "k1"
    assert abs(keyring.server_now() - postgres.clock) < timedelta(seconds=5)
    assert ch.statements == [] and postgres.calls == ["rows"]


async def test_rotate_and_retire_write_postgres_on_its_clock_and_clickhouse_not_at_all(
    postgres: _Postgres,
) -> None:
    """Rotate's activation and a retire's time are on Postgres's clock (here an hour
    behind this host's, as ClickHouse's would be anything): ClickHouse is sent nothing
    but keyring_readers' read, `SELECT now64(3)` included."""
    postgres.clock = keyring._now() - timedelta(hours=1)
    postgres.add("default", sealed_key=_record(ROOT_SECRET), activate_at=datetime(1970, 1, 1))
    ch = _Recorder()
    assert await keyring.too_soon(300, ch=ch) is None
    key = await keyring.rotate("HS256", activate_in_s=300, ch=ch)
    assert key.activate_at == postgres.clock + timedelta(seconds=300)
    assert postgres.rows[key.kid]["created_at"] == postgres.clock
    assert unseal("signing_key", postgres.rows[key.kid]["sealed_key"], warn=False) == key.secret
    postgres.add("k-old")
    assert await keyring.retire("k-old", ch=ch)
    assert postgres.rows["k-old"]["retired_at"] == postgres.clock
    assert not await keyring.retire("k-none", ch=ch)
    assert await keyring.retire_refusal("k-old", ch=ch) is None
    assert ch.statements and all("loom.keyring_readers" in s for s in ch.statements)


async def test_retiring_default_with_no_row_writes_the_roots_record_retired(
    postgres: _Postgres,
) -> None:
    postgres.add("k1")
    assert await keyring.retire("default", ch=_Recorder())
    root = postgres.rows["default"]
    assert root["retired_at"] == postgres.clock
    assert keyring.records_root(root["sealed_key"], ROOT_SECRET)


async def test_record_root_writes_the_record_in_place_and_keeps_a_retirement(
    postgres: _Postgres,
) -> None:
    await keyring.record_root(ch=_Recorder())
    assert keyring.records_root(postgres.rows["default"]["sealed_key"], ROOT_SECRET)
    postgres.rows["default"]["retired_at"] = postgres.clock
    settings.jwt_secret = "n" * 40
    await keyring.record_root(ch=_Recorder())  # one is there: kept
    assert keyring.records_root(postgres.rows["default"]["sealed_key"], ROOT_SECRET)
    await keyring.record_root(ch=_Recorder(), force=True)
    assert keyring.records_root(postgres.rows["default"]["sealed_key"], "n" * 40)
    assert postgres.rows["default"]["retired_at"] == postgres.clock


async def test_a_change_under_another_root_is_refused_as_under_clickhouse(
    postgres: _Postgres,
) -> None:
    postgres.add("default", sealed_key=_record("o" * 40), activate_at=datetime(1970, 1, 1))
    with pytest.raises(ValueError, match="not the servers' root secret"):
        await keyring.rotate("HS256", activate_in_s=300, ch=_Recorder())
    assert "insert" not in postgres.calls


async def test_a_postgres_that_cannot_be_read_leaves_the_process_unready(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    postgres.add("k1")
    assert await keyring.refresh(ch=_Recorder())
    assert keyring.readiness_check().ok
    postgres.fail = True
    assert not await keyring.refresh(ch=_Recorder())
    assert keyring.signing_key().kid == "k1"  # the last read is kept, while fresh
    monkeypatch.setattr(settings, "jwt_revocation_max_stale_seconds", 30)
    keyring._view = dataclasses.replace(keyring._view, read_at=keyring.time.monotonic() - 31)
    assert not keyring.readiness_check().ok


@pytest.mark.parametrize("stopping", [False, True])
def test_an_offline_mint_reads_postgres_and_closes_the_pool_it_opened(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch, stopping: bool
) -> None:
    """The read runs on a loop of its own thread, so the pool it opens there is closed
    before that loop ends; a process stopping meanwhile does not fail the mint."""
    from server.core import ch as ch_module
    from server.core.retirement import ProcessStopping

    class _Client:
        async def connect(self) -> None:
            pass

        async def disconnect(self) -> None:
            pass

    closed: list[bool] = []

    async def close_pool() -> None:
        closed.append(True)
        if stopping:
            raise ProcessStopping("this process is stopping")

    postgres.add("k1")
    monkeypatch.setattr(ch_module, "CHClient", _Client)
    monkeypatch.setattr(pg, "close_pool", close_pool)
    assert keyring.load_for_offline_mint()
    assert keyring.signing_key().kid == "k1"
    assert closed == [True] and postgres.calls == ["rows"]


async def test_the_listing_reads_postgres(postgres: _Postgres) -> None:
    postgres.add("k1")
    listed = await keyring.listing(ch=_Recorder())
    assert [r["kid"] for r in listed] == ["k1"]


def _copy(monkeypatch: pytest.MonkeyPatch, *, done: bool) -> None:
    async def require_copied(name: str) -> None:
        assert name == "signing_keys"
        if not done:
            raise pg_copy.CopyPending(name)

    monkeypatch.setattr(pg_copy, "require_copied", require_copied)


@pytest.mark.parametrize("command", [["record-root"], ["rotate"], ["retire", "k1"], ["list"]])
def test_the_keyring_commands_refuse_while_the_copy_is_pending(
    postgres: _Postgres,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    """A command run before the upgrade's boot copied the keyring would read a keyring
    without ClickHouse's rows, and record-root (which a publish hook runs) would record a
    root over the one the copy brings."""
    _copy(monkeypatch, done=False)
    monkeypatch.setattr(
        signing_keys, "run_connected", lambda run, **_: asyncio.run(run(_Recorder()))
    )
    assert main(["signing-key", *command]) == 1
    err = capsys.readouterr().err
    assert "has not finished" in err and "loom migrate" in err
    assert ("publish a root change with a later upgrade" in err) == (command == ["record-root"])
    assert postgres.calls == []


def test_record_root_runs_once_the_copy_is_done(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    _copy(monkeypatch, done=True)
    monkeypatch.setattr(
        signing_keys, "run_connected", lambda run, **_: asyncio.run(run(_Recorder()))
    )
    assert main(["signing-key", "record-root"]) == 0
    assert keyring.records_root(postgres.rows["default"]["sealed_key"], ROOT_SECRET)


@pytest.mark.parametrize("dry_run, check", [(True, False), (False, True), (False, False)])
def test_reseal_refuses_while_the_copy_is_pending_naming_a_later_publish(
    postgres: _Postgres,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    dry_run: bool,
    check: bool,
) -> None:
    """The full-stop upgrade's publish hook runs `reseal --dry-run` before any process of
    the new build has copied the keyring: it fails there, saying why."""
    _copy(monkeypatch, done=False)
    monkeypatch.setattr(settings, "jwt_secret_previous", "p" * 40)
    monkeypatch.setattr(secrets_cli, "run_connected", lambda go, **_: asyncio.run(go(_Recorder())))
    assert secrets_cli._cmd_reseal(argparse.Namespace(dry_run=dry_run, check=check)) == 1
    err = capsys.readouterr().err
    assert "loom.signing_keys" in err and "publish a root change with a later upgrade" in err
    assert postgres.calls == []


@pytest.mark.parametrize(
    "command", [["signing-key", "record-root"], ["secrets", "reseal", "--dry-run"]]
)
def test_a_postgres_not_yet_migrated_refuses_as_a_pending_copy(
    postgres: _Postgres,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    """The publish hook runs these before any process of the new build has applied the
    Postgres migrations, so the copy's marker table is missing."""
    import asyncpg

    async def no_table(sql: str, *args: Any) -> Any:
        raise asyncpg.exceptions.UndefinedTableError('relation "loom.pg_copies" does not exist')

    monkeypatch.setattr(pg, "fetchval", no_table)
    monkeypatch.setattr(settings, "jwt_secret_previous", "p" * 40)
    for module in (signing_keys, secrets_cli):
        monkeypatch.setattr(module, "run_connected", lambda go, **_: asyncio.run(go(_Recorder())))
    assert main(command) == 1
    err = capsys.readouterr().err
    assert "has not finished" in err and "publish a root change with a later upgrade" in err
    assert postgres.calls == []


async def test_reseal_checks_the_postgres_root_record_and_filters_default(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SEALED's signing_keys entry is skipped there; PG_SEALED's leaves out `default`,
    whose value is the root's record, never reported as opening with neither root."""
    previous, current = "p" * 40, "c" * 40
    monkeypatch.setattr(settings, "jwt_secret", previous)
    postgres.add("default", sealed_key=_record(previous), activate_at=datetime(1970, 1, 1))
    postgres.add("k1", secret="k" * 40)
    monkeypatch.setattr(settings, "jwt_secret", current)
    monkeypatch.setattr(settings, "jwt_secret_previous", previous)
    ch = _Recorder(strict=False)
    assert await secrets_cli._check_previous(ch)
    assert not any("signing_keys" in s for s in ch.statements)
    monkeypatch.setattr(settings, "jwt_secret_previous", "m" * 40)  # mistyped
    with pytest.raises(secrets_cli.NotTheRoot):
        await secrets_cli._check_previous(ch)
    entry = next(e for e in secrets_cli.PG_SEALED if e[0] == "loom.signing_keys")
    assert entry == ("loom.signing_keys", ("kid",), "sealed_key", "signing_key", "kid <> 'default'")


async def test_reseal_all_skips_the_clickhouse_signing_keys_under_postgres(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(secrets_cli, "SEALED", secrets_cli.SEALED[:1])
    assert secrets_cli.SEALED[0][0] == "loom.signing_keys"

    async def no_pending(ch: Any) -> None:
        return None

    monkeypatch.setattr(secrets_cli, "_refuse_pending_model_change", no_pending)
    ch = _Recorder(strict=False)
    counts, lost, _ = await secrets_cli.reseal_all(ch, dry_run=True)
    assert counts == {} and lost == {}
    assert not any("signing_keys" in s for s in ch.statements)


def test_the_doctor_line_reads_postgres(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    postgres.add("default", sealed_key=_record(ROOT_SECRET), activate_at=datetime(1970, 1, 1))
    postgres.add("k1")

    def no_clickhouse(*_: Any) -> list[dict[str, Any]]:
        raise AssertionError("doctor read the keyring from ClickHouse under Postgres")

    def read(fn: Any) -> Any:
        assert fn is pg_keyring.rows
        return asyncio.run(fn(object()))

    monkeypatch.setattr(doctor, "_doctor_ch_query", no_clickhouse)
    monkeypatch.setattr(doctor, "_doctor_pg_read", read)
    assert doctor._doctor_keyring_check(settings) == (
        "signing_keyring",
        doctor.PASS,
        "signs as k1; 2 row(s)",
    )

    def down(fn: Any) -> Any:
        raise ConnectionError("Postgres went away")

    monkeypatch.setattr(doctor, "_doctor_pg_read", down)
    _, grade, detail = doctor._doctor_keyring_check(settings)
    assert grade == doctor.WARN and "in Postgres" in detail


def test_keyring_texts_name_the_store_by_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    def hint() -> str:
        (p,) = problems._keyring_problems(HealthState(keyring={"loaded": False}))
        assert p.code == "keyring_not_loaded"
        return p.fix

    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert "ClickHouse user can SELECT loom.signing_keys" in hint()
    assert "migration 033" in hint()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert "Postgres" in hint() and "ClickHouse" not in hint()
    migration = problems._KEYRING_PG_MIGRATION
    assert migration in hint()
    assert "loom.signing_keys" in (ROOT / "schemas/pg_migrations" / migration).read_text()


# -- the copy at the upgrade's boot --------------------------------------------------------


async def test_the_copy_reads_every_row_by_kid_and_deletes_what_postgres_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ch = _Recorder(strict=False)
    await keyring._copy_page(ch, None, 500)
    await keyring._copy_page(ch, "k1", 500)
    assert all(
        "FROM loom.signing_keys FINAL WHERE kid > {after:String}" in s for s in ch.statements
    )

    async def kids() -> list[str]:
        return ["default", "k1"]

    monkeypatch.setattr(pg_keyring, "kids", kids)
    ch.statements.clear()
    await keyring._forget_copied(ch)
    assert ch.statements == ["DELETE FROM loom.signing_keys WHERE kid IN {kids:Array(String)}"]
    assert keyring.COPY.after_copy is keyring._forget_copied
    assert keyring.COPY.key({"kid": "k1"}) == "k1"


async def test_the_boot_copies_the_keyring(monkeypatch: pytest.MonkeyPatch) -> None:
    from server import boot

    passed: list[pg_copy.Copy] = []

    async def copy_at_boot(ch: object, copies: list[pg_copy.Copy]) -> int:
        passed.extend(copies)
        return 0

    monkeypatch.setattr(pg_copy, "copy_at_boot", copy_at_boot)
    await boot.copy_tables(object())
    assert keyring.COPY in passed


async def test_the_copy_leaves_out_a_row_postgres_cannot_store(
    caplog: pytest.LogCaptureFixture,
) -> None:
    inserted: list[list[Any]] = []

    class _Conn:
        async def execute(self, sql: str, *args: Any) -> str:
            inserted.append(args[0])
            return f"INSERT 0 {len(args[0])}"

    at = datetime(2026, 1, 1)
    row = {
        "kid": "k1",
        "algorithm": "HS256",
        "sealed_key": "x",
        "public_pem": "",
        "created_at": at,
        "activate_at": at,
        "retired_at": None,
    }
    assert await pg_keyring.copy_rows(_Conn(), [row, {**row, "kid": "k\x002"}]) == 1
    assert inserted == [["k1"]]
    assert "cannot store" in caplog.text
    inserted.clear()
    assert await pg_keyring.copy_rows(_Conn(), [{**row, "kid": "k\x002"}]) == 0
    assert inserted == []


# -- ClickHouse-only: main's statements ----------------------------------------------------


async def test_under_clickhouse_only_the_statements_are_mains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No Postgres statement, and the ClickHouse statements as before."""

    def no_postgres(*_: Any, **__: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    for name in ("rows", "get", "listing", "now", "record_root", "insert", "retire", "kids"):
        monkeypatch.setattr(pg_keyring, name, no_postgres)
    monkeypatch.setattr(pg_copy, "require_copied", no_postgres)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(settings, "jwt_secret", ROOT_SECRET)
    monkeypatch.setattr(leases, "take", _always_held)
    keyring._reset_for_tests()
    signer = {
        "kid": "k1",
        "algorithm": "HS256",
        "sealed_key": seal("signing_key", "s" * 40),
        "public_pem": "",
        "activate_at": keyring._now() - timedelta(minutes=5),
        "retired": False,
    }
    root = {**signer, "kid": "default", "sealed_key": _record(ROOT_SECRET)}
    ch = _Recorder(strict=False, rows=[root, signer])
    await keyring.require_copied()
    await keyring.refresh(ch=ch)
    await keyring.record_root(ch=ch)
    await keyring.rotate("HS256", activate_in_s=300, ch=ch)
    assert await keyring.retire("default", ch=ch)
    await keyring.listing(ch=ch)
    read = (
        "SELECT kid, algorithm, sealed_key, public_pem, activate_at, "
        "retired_at IS NOT NULL AS retired, now64(3) AS server_now "
        "FROM loom.signing_keys FINAL"
    )
    one = (
        "SELECT kid, algorithm, sealed_key, public_pem, created_at, activate_at, retired_at, "
        "version FROM loom.signing_keys FINAL WHERE kid = {kid:String}"
    )
    point = (
        "SELECT kid, algorithm, sealed_key, public_pem, created_at, activate_at, retired_at "
        "FROM loom.signing_keys FINAL WHERE kid = {kid:String}"
    )
    assert ch.statements == [
        read,
        one,  # record_root
        "INSERT INTO loom.signing_keys",
        read,  # rotate
        "SELECT now64(3) AS now",
        "INSERT INTO loom.signing_keys",
        read,  # retire
        point,
        "SELECT now64(3) AS now",
        "INSERT INTO loom.signing_keys",
        "SELECT kid, algorithm, created_at, activate_at, retired_at "
        "FROM loom.signing_keys FINAL ORDER BY activate_at",
    ]
    keyring._reset_for_tests()
