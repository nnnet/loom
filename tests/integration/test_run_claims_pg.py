"""The run-id claim statements against Postgres, on a database of the test's own
(LOOM_PG_DSN): of concurrent claims of one id by different users exactly one wins and
the rest read its holder, a released id can be claimed again, the boot copy inserts each
claim once, and the erasure step deletes a namespace's or a user's claims and no other's
(server/tasks/store/pg_run_claims.py, server/erasure/store/steps_pg.py)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest

from server.core import pg
from server.erasure.store import steps_pg
from server.settings import settings
from server.tasks.store import pg_run_claims
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

_AT = datetime(2026, 1, 2, 3, 4, 5, 678000, tzinfo=UTC)


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


async def _held(org: str) -> dict[tuple[str, str], tuple[str, str]]:
    rows = await pg.fetch(
        "SELECT namespace, run_id, user_id, session_id FROM loom.run_claims WHERE org = $1",
        org,
    )
    return {(r["namespace"], r["run_id"]): (r["user_id"], r["session_id"]) for r in rows}


async def test_one_of_concurrent_claims_wins_and_the_rest_read_its_holder(dsn: str) -> None:
    for round_ in range(10):
        run_id = f"shared-{round_}"
        got = await asyncio.gather(
            *(pg_run_claims.claim("acme", "ns", run_id, f"user-{i}", f"s{i}") for i in range(8))
        )
        winners = [i for i, (won, _, _) in enumerate(got) if won]
        assert len(winners) == 1, got
        holder = (f"user-{winners[0]}", f"s{winners[0]}")
        assert {(user, session) for _, user, session in got} == {holder}
        assert (await _held("acme"))[("ns", run_id)] == holder
    # A later claim of a held id reads its holder.
    assert await pg_run_claims.claim("acme", "ns", "shared-0", "user-x", "-") == (
        False,
        *(await _held("acme"))[("ns", "shared-0")],
    )


async def test_a_released_id_is_claimed_again_and_other_ids_stay(dsn: str) -> None:
    assert (await pg_run_claims.claim("acme", "ns", "r", "u", "-"))[0]
    assert (await pg_run_claims.claim("acme", "ns", "other", "u", "-"))[0]
    assert (await pg_run_claims.claim("acme", "ns2", "r", "u", "-"))[0]
    assert (await pg_run_claims.claim("beta", "ns", "r", "u", "-"))[0]
    await pg_run_claims.release("acme", "ns", "r")
    assert set(await _held("acme")) == {("ns", "other"), ("ns2", "r")}
    assert await pg_run_claims.claim("acme", "ns", "r", "v", "s") == (True, "v", "s")
    claimed_at = await pg.fetchval(
        "SELECT claimed_at FROM loom.run_claims WHERE org = 'acme' AND run_id = 'r' "
        "AND namespace = 'ns'"
    )
    assert claimed_at.tzinfo is not None


async def test_the_boot_copy_inserts_each_claim_once(dsn: str) -> None:
    rows = [
        {
            "org": "acme",
            "namespace": "ns",
            "run_id": run_id,
            "user_id": "u",
            "session_id": "-",
            # A naive time, as ClickHouse answers a DateTime64(3).
            "claimed_at": _AT.replace(tzinfo=None),
        }
        for run_id in ("a", "b")
    ]
    assert (await pg_run_claims.claim("acme", "ns", "b", "other", "-"))[0]
    async with pg.migration_session() as conn, conn.transaction():
        assert await pg_run_claims.copy(conn, rows) == 1
    async with pg.migration_session() as conn, conn.transaction():
        assert await pg_run_claims.copy(conn, rows) == 0
    assert await _held("acme") == {("ns", "a"): ("u", "-"), ("ns", "b"): ("other", "-")}
    copied = await pg.fetchval(
        "SELECT claimed_at FROM loom.run_claims WHERE org = 'acme' AND run_id = 'a'"
    )
    assert copied == _AT


async def test_the_erasure_step_deletes_the_scopes_claims_alone(dsn: str) -> None:
    for org, namespace, run_id, user in [
        ("acme", "a", "1", "alice"),
        ("acme", "a", "2", "bob"),
        ("acme", "b", "3", "alice"),
        ("acme", "c", "4", "bob"),
        ("beta", "a", "5", "alice"),
    ]:
        assert (await pg_run_claims.claim(org, namespace, run_id, user, "-"))[0]
    assert await steps_pg.delete_pg_run_claims_by_namespace("acme", ["a", "b"]) == 3
    assert set(await _held("acme")) == {("c", "4")}
    assert await steps_pg.delete_pg_run_claims_by_user("beta", "alice") == 1
    assert await _held("beta") == {}
    assert await steps_pg.delete_pg_run_claims_by_user("acme", "bob") == 1
    assert await _held("acme") == {}
