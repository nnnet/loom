"""The knowledge mirror latch under the Postgres authority, on a live ClickHouse with its
Keeper and a live Postgres: a proof reads Postgres and sends no ClickHouse statement, and a
boot copies the KeeperMap latch once (docs/architecture/rolling-upgrades.md, "The mirror
latch in Postgres").

No case sets the latch where the server under test or a later test reads it: a set latch
refuses every later undeclared session-content call. The server under test is checked
while its latch stays absent; the copy runs in a child with a ClickHouse database and a
Postgres database of its own, as `test_mirror_session_latch_native.py` runs its cases.
Skips without LOOM_CH_HOST or LOOM_PG_DSN.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import uuid
from typing import Any

import httpx
import pytest

from server.core.ch_names import database
from server.core.ch_target import ch_secure
from server.knowledge.store import mirror_latch
from server.settings import settings
from tests.integration._eventually import eventually
from tests.integration._pg_database import own_database
from tests.integration._redact import redact
from tests.integration._resources import unique_org

pytestmark = [
    pytest.mark.usefixtures("ch_target_required"),
    pytest.mark.lite_zero_server_uuid,
]

TAGS = ("knowledge.mirror.latch", "knowledge.mirror.latch_set")


def _pg_dsn() -> str:
    return os.environ.get("LOOM_PG_DSN") or pytest.skip("LOOM_PG_DSN not set")


async def _latch_scans(dsn: str) -> int:
    """The scans of the Postgres latch table so far, read in a transaction of its own."""
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        value = await conn.fetchval(
            "SELECT coalesce(seq_scan, 0) + coalesce(idx_scan, 0) FROM pg_stat_user_tables "
            "WHERE schemaname = 'loom' AND relname = 'knowledge_mirror_latch'"
        )
    finally:
        await conn.close()
    return int(value or 0)


def _latch_statements(ch_client: Any, db: str, since_us: int) -> int:
    ch_client.command("SYSTEM FLUSH LOGS query_log")
    return int(
        ch_client.query(
            "SELECT count() FROM system.query_log "
            "WHERE event_time >= toDateTime(fromUnixTimestamp64Micro({since_us:Int64})) "
            "AND event_time_microseconds >= fromUnixTimestamp64Micro({since_us:Int64}) "
            "AND log_comment IN {tags:Array(String)} AND current_database = {db:String}",
            parameters={"since_us": since_us, "tags": list(TAGS), "db": db},
        ).first_row[0]
    )


@pytest.mark.asyncio
async def test_the_server_under_test_proves_the_latch_in_postgres_alone(
    control_plane_url: str, mint_test_token: Any, ch_client: Any
) -> None:
    """Fails when an undeclared request's proof sends a KeeperMap statement, or reads no
    Postgres, under the Postgres authority."""
    dsn = _pg_dsn()
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as client:
        health = (await client.get("/v1/health")).json()
        if health.get("storage_authority") != "postgres":
            pytest.skip("the server under test runs the ClickHouse authority")
        before = await _latch_scans(dsn)
        # No web process keeps an answer past this: each request below waits for a proof
        # that starts after it arrived. Nothing else reaches the latch meanwhile: the
        # storage step runs its files one after another, with background workers off.
        await asyncio.sleep(mirror_latch.KEPT_SECONDS + 1)
        since_us = ch_client.query("SELECT toUnixTimestamp64Micro(now64(6))").first_row[0]
        org = unique_org("latchpg")
        token = mint_test_token(org=org, namespaces=["*"])

        async def search(number: int) -> int:
            response = await client.post(
                "/v1/knowledge.search",
                headers={"Authorization": f"Bearer {token}"},
                json={"org": org, "namespace": f"empty-{number}", "query": "nothing here"},
            )
            return response.status_code

        statuses = await asyncio.gather(*(search(n) for n in range(20)))
    assert statuses == [200] * 20
    assert _latch_statements(ch_client, database(), since_us) == 0

    async def scanned() -> bool:
        # A backend reports its table counters once it goes idle, within seconds.
        return await _latch_scans(dsn) > before

    await eventually(scanned, max_wait=15, interval=0.5, description="a Postgres latch read")


@pytest.mark.parametrize("mode", ["copy", "fresh", "cleared"])
def test_a_boot_copies_the_keeper_latch_once(ch_client: Any, mode: str) -> None:
    """Fails when a Postgres-mode boot loses a KeeperMap latch, copies it again over an
    erasure, or sends a latch statement to ClickHouse once the row is marked, and when the
    copy statement writes over a marked row or clears a latch the row holds."""
    _pg_dsn()
    name = "it_latch_pg_" + uuid.uuid4().hex

    async def child() -> subprocess.CompletedProcess[str]:
        async with own_database() as dsn:
            env = {
                **os.environ,
                "LOOM_ENV_FILE": "",
                "LOOM_STORAGE_AUTHORITY": "postgres",
                "LOOM_PG_DSN": dsn,
                "LOOM_CH_DATABASE": name,
                "LOOM_CH_TELEMETRY_DATABASE": name + "_telemetry",
                "LOOM_CH_HOST": str(settings.ch_host),
                "LOOM_CH_PORT": str(settings.ch_port),
                "LOOM_CH_USER": str(settings.ch_user),
                "LOOM_CH_PASSWORD": str(settings.ch_password),
                "LOOM_CH_SECURE": str(ch_secure()).lower(),
            }
            return await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-m", __name__, mode],
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )

    try:
        ch_client.command("CREATE DATABASE {db:Identifier}", parameters={"db": name})
        result = asyncio.run(child())
        assert result.returncode == 0, redact(result.stdout + result.stderr)
    finally:
        ch_client.command("DROP DATABASE IF EXISTS {db:Identifier} SYNC", parameters={"db": name})


# What an eraser sends (`server/knowledge/store/pg_mirror_latch.py`'s docstring).
ERASE = (
    "INSERT INTO loom.knowledge_mirror_latch AS l (id, set_at, keeper_copied_at) "
    "VALUES (0, NULL, now()) ON CONFLICT (id) DO UPDATE "
    "SET set_at = NULL, keeper_copied_at = COALESCE(l.keeper_copied_at, now())"
)
ROW = (
    "SELECT set_at IS NOT NULL AS latched, keeper_copied_at IS NOT NULL AS copied "
    "FROM loom.knowledge_mirror_latch WHERE id = 0"
)


async def _now_us(client: Any) -> int:
    row = await client.query_one("SELECT toUnixTimestamp64Micro(now64(6)) AS t")
    return int(row["t"])


async def _sent_since(client: Any, since_us: int) -> int:
    await client.execute("SYSTEM FLUSH LOGS query_log")
    row = await client.query_one(
        "SELECT count() AS n FROM system.query_log "
        "WHERE event_time >= toDateTime(fromUnixTimestamp64Micro({since_us:Int64})) "
        "AND event_time_microseconds >= fromUnixTimestamp64Micro({since_us:Int64}) "
        "AND log_comment IN {tags:Array(String)} AND current_database = {db:String}",
        {"since_us": since_us, "tags": list(TAGS), "db": database()},
    )
    return int(row["n"])


async def _reboot(client: Any) -> None:
    from server.core import pg

    await client.disconnect()
    await pg.close_pool()
    await client.connect()


async def _copy(mode: str) -> None:
    from server.core import pg
    from server.core.ch import get_client
    from server.core.errors import SessionProtectionRequiredError
    from server.core.paths import MIGRATIONS_DIR
    from server.core.schema.migrate_lease import LOCK_DDL
    from server.knowledge.app import latch_boot, session_admission
    from server.knowledge.store import pg_mirror_latch

    client = get_client()
    await client.connect()
    try:
        await client.execute(LOCK_DDL)
        migration = MIGRATIONS_DIR / "108_knowledge_mirror_latch.sql"
        await client.execute(migration.read_text(encoding="utf-8"))
        if mode in ("copy", "cleared"):
            # A latch 1.4 or the ClickHouse authority set.
            settings.storage_authority = "clickhouse"
            await mirror_latch.ensure(ch=client)
            settings.storage_authority = "postgres"
            client.kept_answers.clear()
        assert await latch_boot.copy_at_boot(client) is True
        assert await mirror_latch.enabled() is (mode != "fresh")
        if mode == "cleared":
            await pg.execute(ERASE)
            await _reboot(client)
            since_us = await _now_us(client)
            assert await latch_boot.copy_at_boot(client) is False
            assert await mirror_latch.enabled() is False
            assert await _sent_since(client, since_us) == 0
            # A boot whose KeeperMap read went stale (another boot copied, and the eraser
            # cleared the latch since) writes nothing over the marked row.
            await pg_mirror_latch.copy(True)
            assert dict(await pg.fetchrow(ROW)) == {"latched": False, "copied": True}
            return
        if mode == "fresh":
            # A latch set in Postgres before any copy stays set through a copy of an absent
            # KeeperMap latch.
            await pg.execute(
                "UPDATE loom.knowledge_mirror_latch "
                "SET set_at = now(), keeper_copied_at = NULL WHERE id = 0"
            )
            await pg_mirror_latch.copy(False)
            assert dict(await pg.fetchrow(ROW)) == {"latched": True, "copied": True}
            return
        since_us = await _now_us(client)
        refusals = await asyncio.gather(
            *(session_admission.require(None) for _ in range(20)), return_exceptions=True
        )
        assert all(isinstance(r, SessionProtectionRequiredError) for r in refusals), refusals
        settings.knowledge_mirrored_sources_enabled = True
        await asyncio.gather(*(mirror_latch.ensure(reuse_kept=True) for _ in range(20)))
        settings.knowledge_mirrored_sources_enabled = False
        await _reboot(client)
        assert await latch_boot.copy_at_boot(client) is False
        assert await mirror_latch.enabled() is True
        assert await _sent_since(client, since_us) == 0
    finally:
        await client.disconnect()
        await pg.close_pool()


if __name__ == "__main__":
    asyncio.run(_copy(sys.argv[1]))
