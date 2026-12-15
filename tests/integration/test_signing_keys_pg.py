"""The signing keyring under the Postgres authority on a real Postgres (LOOM_PG_DSN), each
test in a database of its own, and ClickHouse (LOOM_CH_HOST): the upgrade's copy, the
keyring's statements and `loom secrets reseal`."""

from __future__ import annotations

import secrets
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.auth import keyring, pg_keyring
from server.cli import secrets as secrets_cli
from server.core import pg, pg_copy
from server.core.ch import query_tag
from server.core.secrets_at_rest import seal, unseal
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import ch_client_from_env

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    """A ClickHouse whose keyring holds only rows these tests seeded: the copy reads every
    ClickHouse row and deletes what it copied, so a keyring a server signs with there would
    be lost. A test stopped before its copy leaves its rows; they go at the end."""
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    held = await client.query_one(
        "SELECT count() AS n FROM loom.signing_keys FINAL WHERE NOT startsWith(kid, 'test-')"
    )
    if held and held["n"]:
        await client.disconnect()
        pytest.skip("this ClickHouse holds a keyring a server may sign with; the copy deletes it")
    try:
        yield client
    finally:
        await client.execute(
            "DELETE FROM loom.signing_keys WHERE kid = 'default' OR startsWith(kid, 'test-')"
        )
        await client.disconnect()


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch, ch: Any) -> AsyncIterator[Any]:
    """The server's pool on a migrated database of the test's own, a connection to it, and
    a keyring this process has not read."""
    import asyncpg

    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        monkeypatch.setattr(keyring, "_view", keyring._View())
        conn = await asyncpg.connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()


def _at(minutes: int) -> datetime:
    """A time `minutes` from now, naive UTC to the millisecond, as ClickHouse keeps it."""
    now = datetime.now(UTC).replace(tzinfo=None) + timedelta(minutes=minutes)
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


async def _seed(
    ch: Any, prefix: str, count: int, *, root: str | None = None
) -> dict[str, dict[str, Any]]:
    """`count` keys in ClickHouse, every other one retired by a later version, and the record
    of this root (or of `root`): the latest version of each row by kid."""
    rows: dict[str, dict[str, Any]] = {
        "default": {
            "kid": "default",
            "algorithm": "HS256",
            "sealed_key": keyring._root_record(root),
            "public_pem": "",
            "created_at": _at(-60),
            "activate_at": datetime(1970, 1, 1),
            "retired_at": None,
        }
    }
    for i in range(count):
        kid = f"{prefix}{i:02d}"
        rows[kid] = {
            "kid": kid,
            "algorithm": "HS256",
            "sealed_key": seal("signing_key", secrets.token_urlsafe(32)),
            "public_pem": "",
            "created_at": _at(-30),
            "activate_at": _at(-20),
            "retired_at": None,
        }
    # Above any version a server of the deployment wrote before.
    version = time.time_ns()
    first = [{**row, "version": version} for row in rows.values()]
    retired = [
        {**rows[kid], "retired_at": _at(-10), "version": version + 1}
        for i, kid in enumerate(sorted(k for k in rows if k != "default"))
        if i % 2
    ]
    for row in retired:
        rows[row["kid"]] = {k: v for k, v in row.items() if k != "version"}
    for batch in (first, retired):
        await ch.insert("loom.signing_keys", batch, settings={"async_insert": 0})
    return rows


async def _postgres_rows(admin: Any) -> dict[str, dict[str, Any]]:
    found = await admin.fetch(
        "SELECT kid, algorithm, sealed_key, public_pem, created_at, activate_at, retired_at "
        "FROM loom.signing_keys"
    )
    return {
        r["kid"]: {
            **dict(r),
            **{
                k: r[k].astimezone(UTC).replace(tzinfo=None)
                for k in ("created_at", "activate_at", "retired_at")
                if r[k] is not None
            },
        }
        for r in found
    }


async def _clickhouse_kids(ch: Any, kids: list[str]) -> list[str]:
    rows = await ch.query_all(
        "SELECT kid FROM loom.signing_keys FINAL WHERE kid IN {kids:Array(String)} ORDER BY kid",
        params={"kids": kids},
    )
    return [r["kid"] for r in rows]


async def _logged(tag: str) -> list[str]:
    """The ClickHouse statements this process sent under `tag`."""
    client = ch_client_from_env()
    try:
        client.command("SYSTEM FLUSH LOGS query_log")
        rows = client.query(
            "SELECT query FROM system.query_log WHERE type = 'QueryFinish' "
            "AND event_date >= yesterday() AND position(log_comment, {tag:String}) > 0",
            parameters={"tag": tag},
        ).result_rows
    finally:
        client.close()
    return [str(q) for (q,) in rows]


async def _copied(ch: Any, *, root: str | None = None) -> dict[str, dict[str, Any]]:
    """The keyring copied as the upgrade's boot copies it, with one key that signs."""
    held = set(await pg_keyring.kids())
    rows = await _seed(ch, f"test-{uuid.uuid4().hex[:8]}-", 2, root=root)
    assert await pg_copy.copy_at_boot(ch, [keyring.COPY]) == len(rows.keys() - held)
    return rows


# -- the copy at the upgrade's boot -----------------------------------------------------


async def test_the_copy_moves_every_key_and_leaves_clickhouse_none(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_copy, "PAGE_ROWS", 2)
    seeded = await _seed(ch, f"test-{uuid.uuid4().hex[:8]}-", 5)
    with pytest.raises(pg_copy.CopyPending):
        await keyring.require_copied()
    assert await pg_copy.copy_at_boot(ch, [keyring.COPY]) == len(seeded)
    assert await _postgres_rows(admin) == seeded
    assert await _clickhouse_kids(ch, sorted(seeded)) == []
    marker = await admin.fetchrow(
        "SELECT walked, done_at FROM loom.pg_copies WHERE name = $1", keyring.COPY_NAME
    )
    assert marker["walked"] and marker["done_at"] is not None
    await keyring.require_copied()
    assert await pg_copy.copy_at_boot(ch, [keyring.COPY]) == 0


async def test_a_keyring_command_before_the_copy_refuses(admin: Any) -> None:
    with pytest.raises(pg_copy.CopyPending, match="loom migrate"):
        await keyring.require_copied()


# -- the keyring in Postgres --------------------------------------------------------------


async def test_the_keyring_reads_and_writes_postgres_on_its_clock(admin: Any, ch: Any) -> None:
    seeded = await _copied(ch)
    tag = f"test.keyring_pg.{uuid.uuid4().hex[:8]}"
    with query_tag(tag):
        assert await ch.query_one("SELECT 1 AS one")  # the tag reaches the log
        assert await keyring.refresh(ch=ch)
        view = keyring._view
        before = (await admin.fetchval("SELECT clock_timestamp()")).astimezone(UTC)
        key = await keyring.rotate("HS256", activate_in_s=3600, ch=ch)
        after = (await admin.fetchval("SELECT clock_timestamp()")).astimezone(UTC)
        assert await keyring.retire(key.kid, ch=ch)
        listed = {r["kid"]: r for r in await keyring.listing(ch=ch)}
        assert not await keyring.retire("no-such-key", ch=ch)
        await keyring.record_root(ch=ch)
        assert await keyring.refresh(ch=ch)

    assert view.root_row == "match"
    assert {k for k in seeded if k != "default"} <= set(keyring._keys(view)) | set(view.retired)
    assert {k for k, row in seeded.items() if row["retired_at"]} <= view.retired
    row = (await _postgres_rows(admin))[key.kid]
    created = row["created_at"].replace(tzinfo=UTC)
    assert before <= created <= after
    assert row["activate_at"] - row["created_at"] == timedelta(seconds=3600)
    assert unseal("signing_key", row["sealed_key"]) == key.secret
    assert row["retired_at"] is not None
    assert listed[key.kid]["retired_at"] is not None
    assert key.kid in keyring._view.retired
    assert await _clickhouse_kids(ch, [key.kid]) == []
    statements = await _logged(tag)
    assert statements and not [q for q in statements if "signing_keys" in q], statements


async def test_the_root_record_is_written_in_place_and_keeps_its_retirement(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _copied(ch)
    assert await keyring.refresh(ch=ch)
    assert await keyring.retire("default", ch=ch)
    retired = (await _postgres_rows(admin))["default"]
    assert retired["retired_at"] is not None

    monkeypatch.setattr(settings, "jwt_secret", secrets.token_urlsafe(48))
    await keyring.record_root(ch=ch)
    assert (await _postgres_rows(admin))["default"] == retired
    await keyring.record_root(ch=ch, force=True)
    replaced = (await _postgres_rows(admin))["default"]
    assert replaced["sealed_key"] == keyring._root_record()
    assert replaced["retired_at"] == retired["retired_at"]


async def test_a_root_recorded_before_the_copy_stays(admin: Any, ch: Any) -> None:
    """A process of this build records its root before another's boot copies: the copy
    leaves that record, and ClickHouse's row, here another root's, goes."""
    await keyring.record_root(ch=ch)
    recorded = (await _postgres_rows(admin))["default"]
    seeded = await _copied(ch, root=secrets.token_urlsafe(48))
    assert (await _postgres_rows(admin))["default"] == recorded
    assert await _clickhouse_kids(ch, sorted(seeded)) == []


# -- `loom secrets reseal` ----------------------------------------------------------------


async def test_reseal_seals_the_keys_again_and_leaves_the_root_record(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    old = settings.jwt_secret
    seeded = await _copied(ch)
    plain = {
        kid: unseal("signing_key", row["sealed_key"])
        for kid, row in seeded.items()
        if kid != "default"
    }
    new = secrets.token_urlsafe(48)
    monkeypatch.setattr(settings, "jwt_secret", new)
    monkeypatch.setattr(settings, "jwt_secret_previous", secrets.token_urlsafe(48))
    with pytest.raises(secrets_cli.NotTheRoot):
        await secrets_cli._check_previous(ch)
    monkeypatch.setattr(settings, "jwt_secret_previous", old)
    assert await secrets_cli._check_previous(ch)

    counts, lost = await secrets_cli.reseal_postgres(dry_run=False)
    assert counts["loom.signing_keys.sealed_key"] == len(plain)
    assert "loom.signing_keys.sealed_key" not in lost
    rows = await _postgres_rows(admin)
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    for kid, value in plain.items():
        assert unseal("signing_key", rows[kid]["sealed_key"], warn=False) == value
    assert rows["default"]["sealed_key"] == seeded["default"]["sealed_key"]
    # Nothing sealed under the old root is left in either store.
    monkeypatch.setattr(settings, "jwt_secret", old)
    assert not [kid for kid in plain if unseal("signing_key", rows[kid]["sealed_key"], warn=False)]
    assert await _clickhouse_kids(ch, sorted(plain)) == []
    monkeypatch.setattr(settings, "jwt_secret", new)
    assert (await secrets_cli.reseal_postgres(dry_run=True))[0]["loom.signing_keys.sealed_key"] == 0
