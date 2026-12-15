"""SCIM users under the Postgres authority, on a real Postgres (LOOM_PG_DSN) and ClickHouse
(LOOM_CH_HOST), each test in a Postgres database of its own: the upgrade's copy moves every
SCIM user, deactivated and deleted ones too, and stops the boot when a user did not land; a
deactivated row whose email and userName hold a NUL still keeps that email out and is found
by its userName in any case; SCIM's create, patch, deactivation, reactivation and delete
write Postgres alone; the person check of a SCIM-enforced cell admits a person provisioned
after the copy and refuses one deactivated after it; `_held_by_another_inactive` answers as
on ClickHouse with its halves in the two stores; the export carries a person deactivated
after the upgrade; the cell token's deactivation still reaches every org; and the reads use
their indexes (`server/auth/pg_scim.py`)."""

from __future__ import annotations

import contextlib
import json
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import pytest

from server.auth import account_lifecycle, authz, pg_scim, revocation, scim
from server.cli import instance_export
from server.core import cell, pg, pg_copy
from server.core.ch import query_tag
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import ch_client_from_env, unique_org

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def ch() -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    yield client
    await client.disconnect()


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch, ch: Any) -> AsyncIterator[Any]:
    """The server's pool on a migrated database of the test's own and a connection to it,
    with SCIM's downstream steps that are not this table's recorded instead of run, and
    this process's revocation snapshot put back afterwards."""
    import asyncpg

    for name, empty in (
        ("_revoked_jtis", frozenset()),
        ("_revoked_folded", frozenset()),
        ("_revoked_before", {}),
        ("_cut_off", {}),
        ("_recent", []),
        ("_loaded", False),
        ("_loaded_at", 0.0),
    ):
        monkeypatch.setattr(revocation, name, empty)

    @contextlib.asynccontextmanager
    async def unserialized(subject: str) -> AsyncIterator[None]:
        yield

    async def no_wait(cutoff: datetime) -> None:
        return None

    async def stopped(subjects: list[str], **_: Any) -> None:
        return None

    # The subject lease is the leases module's; these tests write one subject at a time.
    monkeypatch.setattr(revocation, "subject_change", unserialized)
    monkeypatch.setattr(revocation, "wait_out", no_wait)
    # The connected-account stop is the knowledge plane's, not this table's.
    monkeypatch.setattr(account_lifecycle, "_stopper", stopped)
    monkeypatch.setattr(settings, "scim_token", "s" * 40)
    authz._ENDED.clear()
    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        conn = await asyncpg.connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()
            authz._ENDED.clear()


@pytest.fixture
async def seeded(ch: Any) -> AsyncIterator[list[str]]:
    """The SCIM user ids a test writes to ClickHouse, deleted from it afterwards."""
    ids: list[str] = []
    yield ids
    if ids:
        await ch.execute(
            "DELETE FROM loom.scim_users WHERE id IN {ids:Array(String)}", params={"ids": ids}
        )


def _row(email: str, **row: Any) -> dict[str, Any]:
    """A `loom.scim_users` row as ClickHouse holds it."""
    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    return {
        "id": scim.user_id(email),
        "user_name": email,
        "email": email,
        "emails": json.dumps([{"value": email, "type": "work", "primary": True}]),
        "addresses": [email],
        "work_addresses": [email],
        "active": 1,
        "deleted": 0,
        "subjects": [],
        "created_at": now,
        "updated_at": now,
        "version": 1,
        **row,
    }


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


async def _account(ch: Any, org: str, owner: str, email: str) -> None:
    """An SSO account of `owner` in `org` whose contact is `email`, as JIT makes one."""
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    await ch.insert(
        "loom.namespaces",
        [
            {
                "org": org,
                "namespace": f"ns-{uuid.uuid4().hex[:8]}",
                "owner_email": owner,
                "contact_email": email,
                "password_hash": "",
                "description": "",
                "tags": [],
                "active": True,
                "visibility": "private",
                "created_at": now,
                "updated_at": now,
            }
        ],
        settings={"async_insert": 0},
    )


async def _create(email: str, **kw: Any) -> dict[str, Any]:
    entry = [{"value": email, "type": "work", "primary": True}]
    return await scim.create(email, email, active=kw.pop("active", True), emails=entry)


# -- the copy at the upgrade's boot --------------------------------------------------------


async def test_the_copy_moves_every_user_and_a_deactivated_one_keeps_its_email_out(
    admin: Any, ch: Any, seeded: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_copy, "PAGE_ROWS", 2)
    u = uuid.uuid4().hex[:8]
    alice = f"alice-{u}@example.com"
    bob = f"bob-{u}\x00@example.com"
    carol = f"carol-{u}@example.com"
    rows = [
        _row(alice),
        _row(bob, user_name=f"Bob\x00-{u}", active=0, subjects=[f"bob-{u}"]),
        _row(carol, active=0, deleted=1, emails="[]", subjects=[f"carol-{u}\x00"]),
    ]
    seeded.extend(r["id"] for r in rows)
    await ch.insert("loom.scim_users", rows, settings={"async_insert": 0})

    assert await pg_copy.copy_at_boot(ch, [scim.COPY]) >= len(rows)
    for want in rows:
        got = await scim._row(want["id"])
        assert got is not None, want["email"]
        for field in ("user_name", "email", "emails", "addresses", "work_addresses", "subjects"):
            assert got[field] == want[field], field
        assert (got["active"], got["deleted"]) == (want["active"], want["deleted"])
        assert got["created_at"] == want["created_at"].replace(tzinfo=UTC)
    stored = await admin.fetchrow(
        "SELECT org, user_name, email FROM loom.scim_users WHERE id = $1", rows[1]["id"]
    )
    assert tuple(stored) == ("", f"Bob\x010-{u}", f"bob-{u}\x010@example.com")
    # The deactivated row keeps its email out, deleted ones too; a userName in any case finds it.
    assert await scim.deactivated(bob) and await scim.deactivated(carol)
    assert not await scim.deactivated(alice)
    assert (await scim.find(f"BOB\x00-{u.upper()}") or {}).get("email") == bob
    assert await scim.find(carol) is None
    assert await scim.deleted_subjects([f"carol-{u}\x00", f"bob-{u}"]) == {f"carol-{u}\x00"}
    assert await pg_copy.copy_at_boot(ch, [scim.COPY]) == 0


async def test_a_user_the_copy_lost_stops_the_boot(admin: Any, ch: Any, seeded: list[str]) -> None:
    u = uuid.uuid4().hex[:8]
    lost = _row(f"lost-{u}@example.com", active=0)
    seeded.append(lost["id"])
    await ch.insert("loom.scim_users", [lost], settings={"async_insert": 0})
    # Postgres drops the one row, as a lost write would.
    await admin.execute(
        "CREATE FUNCTION loom.lose_one() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
        f"IF NEW.id = '{lost['id']}' THEN RETURN NULL; END IF; RETURN NEW; END $$"
    )
    await admin.execute(
        "CREATE TRIGGER lose_one BEFORE INSERT ON loom.scim_users "
        "FOR EACH ROW EXECUTE FUNCTION loom.lose_one()"
    )
    with pytest.raises(RuntimeError, match="the boot stops so that none is lost"):
        await pg_copy.copy_at_boot(ch, [scim.COPY])
    with pytest.raises(pg_copy.CopyPending):
        await scim.require_copied()


# -- SCIM in Postgres ------------------------------------------------------------------------


async def test_create_patch_deactivate_reactivate_and_delete_write_postgres_alone(
    admin: Any, ch: Any
) -> None:
    u = uuid.uuid4().hex[:8]
    email = f"dana-{u}@example.com"
    uid = scim.user_id(email)
    tag = f"test.scim_pg.{u}"
    await pg_copy.copy_at_boot(ch, [scim.COPY])

    async def stored() -> dict[str, Any]:
        row = await admin.fetchrow("SELECT * FROM loom.scim_users WHERE id = $1", uid)
        return dict(row)

    with query_tag(tag):
        made = await _create(email)
        row = await stored()
        assert row["org"] == "" and row["active"] and not row["deleted"]
        assert row["user_name"] == email and row["addresses"] == row["work_addresses"] == [email]
        assert (row["created_at"], row["updated_at"]) == (made["created_at"], made["updated_at"])
        assert await scim.get(uid) == {k: v for k, v in row.items() if k != "org"}

        home = [{"value": f"Home-{u}@example.com", "type": "home"}]
        await scim.update(uid, user_name=f"Dana-{u}", emails=[*json.loads(row["emails"]), *home])
        row = await stored()
        assert row["user_name"] == f"Dana-{u}" and row["updated_at"] > made["updated_at"]
        assert row["addresses"] == [email, f"home-{u}@example.com"]
        assert row["work_addresses"] == [email]
        assert (await scim.find(f"dana-{u.upper()}") or {}).get("id") == uid
        assert await scim.page(1, 10, email=f"HOME-{u}@example.com") == (1, [await scim.get(uid)])
        assert await scim.page(1, 10, email=f"home-{u}@example.com", work=True) == (0, [])

        await scim.update(uid, active=False)
        assert not (await stored())["active"] and await scim.deactivated(email)
        await scim.update(uid, active=True)
        assert (await stored())["active"] and not await scim.deactivated(email)

        assert await scim.delete(uid)
        row = await stored()
        assert row["deleted"] and not row["active"] and row["emails"] == "[]"
        assert await scim.get(uid) is None and await scim.deactivated(email)
        assert await scim.find(f"Dana-{u}") is None
    assert not [q for q in await _logged(tag) if "scim_users" in q]


async def test_a_scim_enforced_cell_admits_a_person_provisioned_after_the_copy(
    admin: Any, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "cell", "first")
    monkeypatch.setattr(settings, "scim_token", "lsc_first_" + "a" * 64)
    monkeypatch.setattr(cell, "mode", lambda: "enforced")
    monkeypatch.setattr(cell, "deployment_id", lambda: "it-deployment")
    await pg_copy.copy_at_boot(ch, [scim.COPY])
    u = uuid.uuid4().hex[:8]
    erin = f"erin-{u}@example.com"
    frank = f"frank-{u}@example.com"

    async def refused(subject: str, verified: str = "") -> bool:
        authz._ENDED.clear()  # a decision is remembered for a moment
        return await scim.refuses_subject(subject, org="-", verified_email=verified)

    assert await refused(erin)  # not provisioned
    made = await _create(erin)
    assert not await refused(erin)
    await scim.update(made["id"], active=False)
    assert await refused(erin)
    # An address with no user of its own is provisioned by a work entry of the live user
    # whose verified email the sign-in carries, and by no other entry.
    alias, home = f"alias-{u}@example.com", f"home-{u}@example.com"
    await scim.create(
        frank,
        frank,
        active=True,
        emails=[
            {"value": frank, "type": "work", "primary": True},
            {"value": alias, "type": "work"},
            {"value": home, "type": "home"},
        ],
    )
    assert not await refused(alias, frank)
    assert await refused(home, frank)


async def test_another_inactive_user_answers_as_on_clickhouse(
    admin: Any, ch: Any, seeded: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    u = uuid.uuid4().hex[:8]
    org = unique_org("scim-held")
    subject = f"gina-{u}"
    email = f"gina-{u}@example.com"
    other = scim.user_id(f"someone-{u}@example.com")
    await _account(ch, org, subject, email)
    seeded.append(scim.user_id(email))

    async def answers(active: int) -> tuple[bool, bool]:
        row = {k: v for k, v in _row(email, active=active).items() if k != "version"}
        monkeypatch.setattr(settings, "storage_authority", "clickhouse")
        await scim._write(dict(row))
        on_clickhouse = await scim._held_by_another_inactive(other, subject)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        await pg_scim.upsert(row)
        return on_clickhouse, await scim._held_by_another_inactive(other, subject)

    assert await answers(0) == (True, True)
    assert await answers(1) == (False, False)
    # The user itself is not another.
    await pg_scim.upsert({**_row(email, active=0)})
    assert not await scim._held_by_another_inactive(scim.user_id(email), subject)
    assert not await scim._held_by_another_inactive(other, f"nobody-{u}")


async def test_the_export_carries_a_person_deactivated_after_the_upgrade(
    admin: Any, ch: Any
) -> None:
    await pg_copy.copy_at_boot(ch, [scim.COPY])
    u = uuid.uuid4().hex[:8]
    email = f"hana-{u}@example.com"
    made = await _create(email)
    assert await instance_export.revocations(ch, [email]) == []
    await scim.update(made["id"], active=False)
    assert await instance_export.revocations(ch, [email]) == [
        {"subject": email, "reason": "deactivated by SCIM"}
    ]


async def test_the_cell_tokens_deactivation_reaches_every_org(admin: Any, ch: Any) -> None:
    await pg_copy.copy_at_boot(ch, [scim.COPY])
    u = uuid.uuid4().hex[:8]
    email = f"ivan-{u}@example.com"
    orgs = [unique_org("scim-a"), unique_org("scim-b")]
    owners = [f"ivan-a-{u}", f"ivan-b-{u}"]
    for org, owner in zip(orgs, owners, strict=True):
        await _account(ch, org, owner, email)
    made = await _create(email, active=False)
    assert made["subjects"] == sorted(owners)
    assert (await scim._row(made["id"]) or {})["subjects"] == sorted(owners)
    rows = await revocation.scim_revocations(owners)
    assert set(rows) == set(owners) and all(r["issued_before"] is None for r in rows.values())


# -- the indexes -----------------------------------------------------------------------------


async def _statements(call: Callable[[], Awaitable[Any]]) -> list[tuple[str, tuple[Any, ...]]]:
    """Each Postgres statement `call` sends, with its arguments, run as it is (`fetchrow`
    and `fetchval` run theirs through `fetch`)."""
    sent: list[tuple[str, tuple[Any, ...]]] = []
    real = pg.fetch

    async def recording(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return await real(sql, *args)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(pg, "fetch", recording)
        await call()
    return sent


async def test_the_reads_use_their_indexes(admin: Any) -> None:
    await admin.execute(
        "INSERT INTO loom.scim_users (org, id, user_name, email, addresses, active, deleted, "
        "subjects) SELECT '', 'id-' || n, 'User' || n || '@x.io', 'u' || n || '@x.io', "
        "ARRAY['u' || n || '@x.io'], n % 100 <> 0, n % 1000 = 0, "
        "CASE WHEN n % 1000 = 0 THEN ARRAY['s' || n] ELSE '{}' END "
        "FROM generate_series(1, 20000) AS n"
    )
    await admin.execute("ANALYZE loom.scim_users")
    reads = {
        "find": await _statements(lambda: scim.find("user77@X.io")),
        "page by address": await _statements(lambda: scim.page(1, 100, email="u77@x.io")),
        "first page": await _statements(lambda: scim.page(1, 100)),
        "inactive": await _statements(lambda: pg_scim.inactive_among("id-1", ["u300@x.io"])),
        "deleted subjects": await _statements(lambda: scim.deleted_subjects(["s3000"])),
        "by id": await _statements(lambda: scim.any_deactivated(["u5@x.io"])),
    }
    wanted = {
        "find": ["scim_users_user_name_folded"],
        "page by address": ["scim_users_addresses", "scim_users_addresses"],
        "first page": [None, "scim_users_user_name"],
        "inactive": ["scim_users_inactive"],
        "deleted subjects": ["scim_users_subjects"],
        "by id": ["scim_users_pkey"],
    }
    for read, statements in reads.items():
        for (sql, args), index in zip(statements, wanted[read], strict=True):
            if index is None:  # the count of every live user reads them all
                continue
            plan = "\n".join(r[0] for r in await admin.fetch("EXPLAIN " + sql, *args))
            assert re.search(rf"\b{index}\b", plan), (read, plan)
