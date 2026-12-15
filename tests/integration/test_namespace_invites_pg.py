"""Invitations under the Postgres authority, on a real Postgres (LOOM_PG_DSN) and
ClickHouse (LOOM_CH_HOST), each test in a Postgres database of its own: the upgrade's copy
moves the invitations the ClickHouse TTL keeps and no more, and a read before it refuses;
a write, the reads and a user erasure's grant step are Postgres statements and send
ClickHouse none on the table; the identity retention worker deletes an invitation a week
past its expiry on its index; and a namespace's open invitations and a person's are read
on theirs (`server/identity/store/invites.py`, `server/identity/store/pg_invites.py`)."""

from __future__ import annotations

import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import pg, pg_copy
from server.core.ch import query_tag
from server.erasure.app import saga_steps
from server.identity.domain.invites import Invite
from server.identity.store import invites, pg_invites
from server.identity.workers import pg_retention_sweep
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import ch_client_from_env, unique_org

pytestmark = pytest.mark.asyncio

DAY = 86400


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch, ch: Any) -> AsyncIterator[Any]:
    """The server's pool on a migrated database of the test's own, and a connection to it."""
    import asyncpg

    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        monkeypatch.setattr(pg_copy, "_done", set())
        conn = await asyncpg.connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()


@pytest.fixture
async def copied(admin: Any) -> None:
    """The invitations' copy done, as the boot of this build leaves it."""
    await admin.execute(
        "INSERT INTO loom.pg_copies (name, walked, done_at) VALUES ($1, true, now())",
        pg_invites.COPY_NAME,
    )


def _invite(org: str, invite_id: str, *, expires_in: int = 30 * DAY, **fields: Any) -> Invite:
    # To the millisecond, as ClickHouse keeps created_at.
    made = datetime.now(UTC).replace(microsecond=123000) - timedelta(days=1)
    row: dict[str, Any] = {
        "org": org,
        "namespace": "team",
        "invite_id": invite_id,
        "email": "m@example.com",
        "role": "writer",
        "created_by": "user:ann",
        "created_at": made,
        "expires_at": int(time.time()) + expires_in,
        **fields,
    }
    return Invite(**row)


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


async def _plan(admin: Any, sql: str, *args: Any) -> str:
    rows = await admin.fetch("EXPLAIN " + sql, *args)
    return "\n".join(r[0] for r in rows)


# -- the copy at the upgrade's boot --------------------------------------------------------


async def test_the_copy_moves_the_invitations_the_ttl_keeps_and_no_more(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_copy, "PAGE_ROWS", 2)
    orgs = [unique_org("inv-copy"), unique_org("inv-copy")]
    kept = [
        _invite(orgs[0], "a" * 64),
        _invite(orgs[0], "b" * 64).accepted("user:lee"),
        _invite(orgs[0], "c" * 64, namespace="ops").cancelled(),
        # Expired, and still kept by the TTL for a week.
        _invite(orgs[1], "d" * 64, expires_in=-6 * DAY),
        _invite(orgs[1], "e" * 64, created_by=""),
    ]
    gone = _invite(orgs[1], "f" * 64, expires_in=-8 * DAY)
    await ch.insert(
        invites.TABLE,
        [{**i.row(), "version": time.time_ns()} for i in (*kept, gone)],
        settings={"async_insert": 0},
    )
    with pytest.raises(pg_copy.CopyPending):
        await invites.made_by(orgs[0], "user:ann")
    assert await pg_copy.copy_at_boot(ch, [invites.COPY]) >= len(kept)

    for invite in kept:
        assert await invites.get(invite.org, invite.namespace, invite.invite_id) == invite
    assert await invites.get(gone.org, gone.namespace, gone.invite_id) is None
    assert await pg_copy.copy_at_boot(ch, [invites.COPY]) == 0


# -- invitations in Postgres ---------------------------------------------------------------


async def test_a_write_and_every_read_are_postgres_and_clickhouse_is_sent_none(
    copied: None, ch: Any
) -> None:
    org = unique_org("inv-pg")
    first = _invite(org, "1" * 64)
    newer = _invite(org, "2" * 64, created_at=first.created_at + timedelta(seconds=1))
    newest = _invite(org, "3" * 64, created_at=first.created_at + timedelta(seconds=2))
    lapsed = _invite(org, "4" * 64, expires_in=-60)
    other = _invite(org, "5" * 64, namespace="ops", created_by="user:bea")
    tag = f"test.invites_pg.{uuid.uuid4().hex[:8]}"
    with query_tag(tag):
        assert await ch.query_one("SELECT 1 AS one")  # the tag reaches the log
        for invite in (first, newer, newest, lapsed, other):
            await invites.put(invite)
        await invites.put(newest.accepted("user:lee"))
        assert await invites.get(org, "team", newest.invite_id) == newest.accepted("user:lee")
        assert await invites.get(org, "ops", newest.invite_id) is None
        now = int(time.time())
        page = await invites.open_on(org, "team", now, 1)
        assert page == [newer]
        after = (page[-1].created_at, page[-1].invite_id)
        assert await invites.open_on(org, "team", now, 5, after=after) == [first]
        made = await invites.made_by(org, "user:ann")
        assert sorted(i.invite_id for i in made) == ["1" * 64, "2" * 64, "3" * 64, "4" * 64]
    logged = await _logged(tag)
    assert logged
    assert not [q for q in logged if "namespace_invites" in q]


async def test_a_user_erasures_grant_step_takes_the_user_off_their_invitations(
    copied: None, ch: Any
) -> None:
    org = unique_org("inv-erase")
    user = f"u-{uuid.uuid4().hex[:6]}"
    opened = _invite(org, "a" * 64, created_by=f"user:{user}")
    accepted = _invite(org, "b" * 64, created_by=f"user:{user}").accepted("user:lee")
    other = _invite(org, "c" * 64, created_by="user:bea")
    for invite in (opened, accepted, other):
        await invites.put(invite)
    tag = f"test.invites_erase.{uuid.uuid4().hex[:8]}"
    with query_tag(tag):
        assert await ch.query_one("SELECT 1 AS one")  # the tag reaches the log
        await saga_steps._step_revoke_grants_by_user(org, user)
    assert await invites.get(org, "team", opened.invite_id) == opened.forgotten()
    assert await invites.get(org, "team", accepted.invite_id) == accepted.forgotten()
    assert await invites.get(org, "team", other.invite_id) == other
    logged = await _logged(tag)
    assert logged
    assert not [q for q in logged if "namespace_invites" in q]


# -- the identity retention worker and the indexes -----------------------------------------


async def test_an_invitation_is_swept_a_week_past_its_expiry(admin: Any, copied: None) -> None:
    org = unique_org("inv-sweep")
    week_past = _invite(org, "a" * 64, expires_in=-8 * DAY)
    days_past = _invite(org, "b" * 64, expires_in=-6 * DAY)
    for invite in (week_past, days_past):
        await invites.put(invite)
    (sweep,) = pg_retention_sweep.sweeps()
    # Deletable for about a day: eight days past its expiry, a week of which it is kept.
    assert 0.9 * DAY < await sweep.due_age(None) < 1.1 * DAY
    deleted, last = await sweep.delete(50, None)
    assert deleted == 1 and last == datetime.fromtimestamp(week_past.expires_at, UTC)
    assert await sweep.delete(50, last) == (0, None)
    assert await sweep.due_age(last) == 0
    assert await invites.get(org, "team", week_past.invite_id) is None
    assert await invites.get(org, "team", days_past.invite_id) == days_past
    plan = await _plan(admin, pg_invites.EXPIRE_SQL, 50, last)
    assert "namespace_invites_expires" in plan, plan


async def test_the_open_page_and_the_makers_read_use_their_indexes(
    admin: Any, copied: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """20,000 invitations over 200 namespaces and 2,000 makers: a namespace's open page,
    with and without a bound, and a maker's read each read their index."""
    await admin.execute(
        "INSERT INTO loom.namespace_invites (org, namespace, invite_id, role, created_by, "
        "created_at, expires_at, state) "
        "SELECT 'acme', 'ns-' || (i % 200), md5(i::text), 'writer', 'user:' || (i % 2000), "
        "now() - make_interval(secs => i), now() + interval '1 day', "
        "CASE WHEN i % 4 = 0 THEN 'accepted' ELSE 'open' END "
        "FROM generate_series(1, 20000) AS i"
    )
    await admin.execute("ANALYZE loom.namespace_invites")
    sent: list[tuple[str, tuple[Any, ...]]] = []
    real_fetch = pg.fetch

    async def fetch(sql: str, *args: Any) -> list[Any]:
        if "FROM loom.namespace_invites" in sql:  # not the copy's marker read
            sent.append((sql, args))
        return await real_fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", fetch)
    now = int(time.time())
    first = await invites.open_on("acme", "ns-7", now, 20)
    await invites.open_on(
        "acme", "ns-7", now, 20, after=(first[-1].created_at, first[-1].invite_id)
    )
    await invites.made_by("acme", "user:7")
    assert len(first) == 20
    (page, page_args), (bounded, bounded_args), (made, made_args) = sent
    for sql, args in ((page, page_args), (bounded, bounded_args)):
        plan = await _plan(admin, sql, *args)
        assert "namespace_invites_open" in plan and "Sort" not in plan, plan
    plan = await _plan(admin, made, *made_args)
    assert "namespace_invites_made_by" in plan, plan
