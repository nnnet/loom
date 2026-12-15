"""Restore drills over worker sources: a store put back to an earlier point, then
`loom reconcile`.

Each drill seeds worker accounts in Postgres and their registrations in the ClickHouse
source registry, takes a copy of one org's rows of the store it restores (the backup),
deletes an owner as a directory deletion does, puts the copy back (the restore), and
reconciles. Then nothing the deletion removed is left, and what it did not remove is as
the copy held it.

`loom reconcile` acts on the whole deployment, so this file runs with the reconcile
drills, after the storage tests, with no background workers. A Postgres drill runs it
with `--allow-live` (the server under test is up); a ClickHouse drill, which refuses it,
runs it as with every worker stopped.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest

from tests.integration._resources import remove_worker_sources, worker_history_orgs
from tests.integration.test_mcp_worker_pg_erasure import _expected, _Fleet, _rows
from tests.integration.test_mcp_worker_pg_erasure import fleet as fleet
from tests.integration.test_mcp_worker_pg_erasure import stores as stores
from tests.integration.test_pg_authority import pg_authority as pg_authority
from tests.integration.test_pg_authority import pg_conn as pg_conn

pytestmark = pytest.mark.asyncio

_TEAM = "team"
# The Postgres tables keyed by a sign-in subject, the copy a Postgres drill restores.
_PG_TABLES = (
    "loom.mcp_worker_enrollment_challenges",
    "loom.mcp_worker_accounts",
    "loom.mcp_worker_source_readers",
)


def _source(org: str, name: str, *, owner: str, connection: str, **columns: Any) -> dict[str, Any]:
    """A raw registry row of a worker source: a registration when it names an owner."""
    return {
        "org": org,
        "namespace": _TEAM,
        "name": name,
        "source_id": str(uuid4()),
        "kind": "",
        "source_kind": "mcp",
        "credential_mode": "worker",
        "owner_subject": owner,
        "connection_id": connection,
        "access": "mirrored",
        "config_json": '{"opaque": 1}',
        "items_json": '[{"id": "doc:one"}]',
        "created_by": owner or "host",
        "active": True,
        "worker_subject": "",
        **columns,
    }


def _assignment(org: str) -> dict[str, Any]:
    return _source(
        org,
        "assigned",
        owner="",
        connection="host-ref-1",
        access="namespace",
        worker_subject="sa:fleet:scout",
    )


async def _registry(org: str) -> list[dict[str, Any]]:
    """Every raw registry row of the org, as every replica wrote it."""
    from server.core.ch import get_client, sequential_reads

    with sequential_reads():
        return await get_client().query_all(
            "SELECT * FROM loom.knowledge_sources WHERE org = {org:String} "
            "ORDER BY namespace, name, version",
            params={"org": org},
        )


async def _restore_registry(org: str, backup: list[dict[str, Any]]) -> None:
    """The restore of a ClickHouse drill: the org's registry rows as the copy held them."""
    from server.core.ch import get_client

    await get_client().execute(
        "DELETE FROM loom.knowledge_sources WHERE org = {org:String}",
        params={"org": org},
        settings={"lightweight_deletes_sync": 2},
    )
    await get_client().insert("loom.knowledge_sources", backup)
    assert await _registry(org) == backup


async def _queued(org: str) -> list[tuple[str, str, str, str, str]]:
    """Each pending retirement entry of the org as the retirement worker reads it: its
    home, namespace, name, source id and kind."""
    from server.core.ch import get_client
    from server.knowledge.store import source_retirements as queue

    rows = await get_client().query_all(
        f"SELECT org, namespace, state_key, detail FROM {queue.TABLE} FINAL "
        "WHERE org = {org:String} AND startsWith(state_key, {prefix:String}) "
        "AND state_value = 'pending' ORDER BY state_key",
        params={"org": org, "prefix": queue.PREFIX},
    )
    entries = [queue.from_row(dict(row)) for row in rows]
    return [(e.home, e.namespace, e.name, e.source_id, e.kind) for e in entries]


async def _reconcile(restored: str, point: datetime, *, apply: bool) -> int:
    from server.cli import restore as cli_restore
    from server.core.ch import get_client

    return await cli_restore.reconcile(
        restored, point, apply=apply, live=restored == "postgres", ch=get_client(), steps=[]
    )


async def test_an_owners_deletion_is_run_again_in_a_restored_registry(
    fleet: _Fleet, ch_client: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """After a ClickHouse restore the deleted owner's registration is back while Postgres
    holds no account for it: the reconcile removes it again and queues its copies for
    retirement under the namespace's mirror, and leaves the other owner's registration
    and the assignment byte for byte."""
    from server.core.ch import get_client
    from server.core.naming import new_mirror_name
    from server.knowledge.store import mirrors
    from server.knowledge.store import source_retirements as queue

    org = fleet.org
    erased, kept = f"erased-{uuid4().hex[:8]}", f"kept-{uuid4().hex[:8]}"
    accounts = await fleet.seed(_TEAM, (erased, kept))
    mirror, handbook = new_mirror_name(), ""
    try:
        await get_client().insert(
            "loom.knowledge_sources",
            [
                _source(org, "handbook", owner=erased, connection=str(accounts[erased])),
                _source(org, "wiki", owner=kept, connection=str(accounts[kept])),
                _assignment(org),
            ],
        )
        backup = await _registry(org)
        assert [row["name"] for row in backup] == ["assigned", "handbook", "wiki"]
        point = datetime.now(UTC)

        await fleet.erase_owner(erased)
        untouched = [row for row in backup if row["owner_subject"] != erased]
        assert await _registry(org) == untouched
        await _restore_registry(org, backup)
        # The namespace has a mirror by the reconcile: the home of a registration's copies.
        await mirrors.add_mirror(org, _TEAM, mirror)
        handbook = next(str(row["source_id"]) for row in backup if row["name"] == "handbook")
        assert await _queued(org) == []

        capsys.readouterr()
        assert await _reconcile("clickhouse", point, apply=False) == 0, worker_history_orgs(
            ch_client
        )
        dry = capsys.readouterr().out
        assert "worker sources whose owner's account is gone, to remove: 1 in 1 namespaces" in dry
        # A dry run changes nothing.
        assert await _registry(org) == backup and await _queued(org) == []

        assert await _reconcile("clickhouse", point, apply=True) == 0
        applied = capsys.readouterr().out
        assert f"worker sources removed: 1 in org {org}, namespace {_TEAM}" in applied
        assert "worker sources whose owner's account is gone, removed: 1 in 1 namespaces" in applied
        # No line names the owner, the source or the account.
        for stored in (erased, "handbook", str(accounts[erased])):
            assert stored not in dry + applied
        assert await _registry(org) == untouched
        # The removed registration's copies are queued under the mirror, and nothing is
        # queued for the kept registration or the assignment.
        retirement = [(mirror, _TEAM, "handbook", handbook, "mcp")]
        assert await _queued(org) == retirement

        # A second run finds nothing to remove.
        assert await _reconcile("clickhouse", point, apply=True) == 0
        assert "removed: 0 in 0 namespaces" in capsys.readouterr().out
        assert await _registry(org) == untouched and await _queued(org) == retirement
    finally:
        remove_worker_sources(ch_client, [org])
        # No worker runs here: end the entry as a retirement does, the mirror as an erasure does.
        if handbook:
            ended = queue.Retirement(org, _TEAM, "handbook", handbook, "mcp", mirror)
            await queue.write(ended, pending=False)
            await mirrors.forget_mirrors(org, {mirror: _TEAM})


async def test_a_registration_bound_to_a_revoked_account_is_kept(
    fleet: _Fleet, ch_client: Any, pg_conn: Any
) -> None:
    """An account row that exists, revoked or not, vouches for its registration."""
    from server.core.ch import get_client

    org = fleet.org
    owner = f"owner-{uuid4().hex[:8]}"
    accounts = await fleet.seed(_TEAM, (owner,))
    await pg_conn.execute(
        "UPDATE loom.mcp_worker_accounts SET active = false WHERE org = $1 AND connection_id = $2",
        org,
        accounts[owner],
    )
    try:
        await get_client().insert(
            "loom.knowledge_sources",
            [_source(org, "handbook", owner=owner, connection=str(accounts[owner]))],
        )
        backup = await _registry(org)
        assert await _reconcile("clickhouse", datetime.now(UTC), apply=True) == 0
        assert await _registry(org) == backup
    finally:
        remove_worker_sources(ch_client, [org])


async def test_a_worker_row_no_account_can_vouch_for_refuses_and_changes_nothing(
    fleet: _Fleet, ch_client: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    from server.core.ch import get_client

    org = fleet.org
    try:
        await get_client().insert(
            "loom.knowledge_sources",
            [_source(org, "damaged", owner="owner", connection="not-an-account")],
        )
        backup = await _registry(org)
        capsys.readouterr()
        for apply in (False, True):
            assert await _reconcile("clickhouse", datetime.now(UTC), apply=apply) == 2
            captured = capsys.readouterr()
            assert "1 source worker rows name no owner or no worker account" in captured.err
            assert "not-an-account" not in captured.err + captured.out
            assert "held for publication" not in captured.out
            assert await _registry(org) == backup
    finally:
        remove_worker_sources(ch_client, [org])


async def test_a_cleanup_with_one_store_runs_beside_an_assignment_and_leaves_it(
    fleet: _Fleet, ch_client: Any
) -> None:
    """`loom restore-cleanup` has no second store to verify a registration against, and an
    assignment needs none: the worker step, the connected-account cleanup and the crawl
    cleanup run, dry and applied, and the assignment's raw rows are as they were."""
    from server.cli import restore as cli_restore
    from server.core.ch import get_client
    from server.knowledge.domain.restore import RestoreRefused
    from server.knowledge.store import sources
    from tests.integration.test_assigned_source_ch import _row as assigned

    org = fleet.org
    try:
        await sources.insert_assigned_source(assigned(org))
        stored = await _registry(org)
        assert len(stored) == 1
        for apply in (False, True):
            await cli_restore._restore_private_sources(get_client(), apply=apply, restored=None)
            assert await _registry(org) == stored

        # A registration beside it refuses the cleanup, which names `loom reconcile`.
        await get_client().insert(
            "loom.knowledge_sources",
            [_source(org, "handbook", owner="owner", connection=str(uuid4()))],
        )
        with pytest.raises(RestoreRefused, match="run loom reconcile"):
            await cli_restore._restore_private_sources(get_client(), apply=True, restored=None)
    finally:
        remove_worker_sources(ch_client, [org])


async def _directory_row(uid: str, subject: str, *, deleted: bool, version: int) -> None:
    """The directory's row of a user it deactivated (`deleted` false) or deleted."""
    from server.core.ch import get_client

    row = {
        "id": uid,
        "user_name": f"{subject}@example.test",
        "email": f"{subject}@example.test",
        "emails": "[]",
        "active": 0,
        "deleted": int(deleted),
        "subjects": [subject],
        "version": version,
    }
    await get_client().insert("loom.scim_users", [row])


async def _worker_rows(conn: Any, org: str) -> dict[str, list[Any]]:
    """The org's rows of the subject-keyed worker tables, each in a stable order."""
    return {
        table: await conn.fetch(
            f"SELECT * FROM {table} WHERE org = $1 ORDER BY subject, connection_id, namespace",
            org,
        )
        for table in _PG_TABLES
    }


async def _restore_worker_rows(conn: Any, org: str, backup: dict[str, list[Any]]) -> None:
    """The restore of a Postgres drill: the org's rows as the copy held them."""
    async with conn.transaction():
        for table, rows in backup.items():
            await conn.execute(f"DELETE FROM {table} WHERE org = $1", org)
            columns = list(rows[0].keys())
            await conn.executemany(
                f"INSERT INTO {table} ({', '.join(columns)}) "
                f"VALUES ({', '.join(f'${n}' for n in range(1, len(columns) + 1))})",
                [tuple(row.values()) for row in rows],
            )
    assert await _worker_rows(conn, org) == backup


async def test_a_deleted_owners_worker_rows_are_deleted_again_in_a_restored_postgres(
    fleet: _Fleet, ch_client: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """After a Postgres restore the deleted owner's accounts, challenges and reader links
    are back: the reconcile deletes them again from the directory's deletion and the
    owner's revocation, asks no worker, and keeps the other owner's rows. An owner the
    directory only deactivated keeps every row."""
    org, conn = fleet.org, fleet.conn
    erased, kept = f"erased-{uuid4().hex[:8]}", f"kept-{uuid4().hex[:8]}"
    uid = f"worker-restore-{uuid4().hex}"
    await fleet.seed(_TEAM, (erased, kept))
    backup = await _worker_rows(conn, org)
    point = datetime.now(UTC)
    try:
        await _directory_row(uid, erased, deleted=True, version=1)
        await fleet.erase_owner(erased)  # stubs the owner's outright revocation
        assert await _rows(conn, org, _TEAM, erased) == _expected(0, 1)
        await _restore_worker_rows(conn, org, backup)
        asked = list(fleet.worker.calls)

        capsys.readouterr()
        assert await _reconcile("postgres", point, apply=False) == 0
        assert "worker rows of deleted owners, to delete again: 1 owners" in capsys.readouterr().out
        assert await _worker_rows(conn, org) == backup

        assert await _reconcile("postgres", point, apply=True) == 0
        out = capsys.readouterr().out
        assert "worker rows of deleted owners, deleted again: 4 of 1 owners" in out
        assert erased not in out
        assert await _rows(conn, org, _TEAM, erased) == _expected(0, 1)
        left = await _worker_rows(conn, org)
        for table, rows in backup.items():
            assert left[table] == [row for row in rows if row["subject"] != erased]
        # A replay asks no worker to delete a token.
        assert fleet.worker.calls == asked

        # A deactivation is no deletion: the same owner, revoked, keeps every row.
        await _restore_worker_rows(conn, org, backup)
        await _directory_row(uid, erased, deleted=False, version=2)
        assert await _reconcile("postgres", point, apply=True) == 0
        assert "deleted again: 0 of 0 owners" in capsys.readouterr().out
        assert await _worker_rows(conn, org) == backup
    finally:
        ch_client.command(
            "DELETE FROM loom.scim_users WHERE id = {id:String}",
            parameters={"id": uid},
            settings={"lightweight_deletes_sync": 2},
        )


async def test_a_link_in_flight_is_an_account_row_to_each_restore_step(
    fleet: _Fleet, ch_client: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """The row a finish writes before it sends the worker the code, inside its deadline
    or past it, is an account row to every restore step. After a ClickHouse restore it
    answers as held, so a registration naming it would be kept as one bound to a
    disconnected account is, and the row is not written. After a Postgres restore a
    deleted owner's is deleted again with the owner's other rows, another owner's is as
    the copy held it, for the pass that undoes a link past its deadline, and no worker
    is asked. A cleanup with one store reads no account row."""
    from server.cli import restore as cli_restore
    from server.core.ch import get_client

    org, conn = fleet.org, fleet.conn
    erased, kept = f"erased-{uuid4().hex[:8]}", f"kept-{uuid4().hex[:8]}"
    uid = f"worker-restore-{uuid4().hex}"
    await fleet.seed(_TEAM, (erased, kept))
    links = {
        owner: [await fleet.linking(_TEAM, owner) for _ in range(2)] for owner in (erased, kept)
    }
    # Each owner's first link is past its deadline, as one a restore finds in flight is.
    await conn.execute(
        "UPDATE loom.mcp_worker_accounts SET link_until = link_until - 3600 "
        "WHERE org = $1 AND connection_id = ANY($2::uuid[])",
        org,
        [links[erased][0], links[kept][0]],
    )
    backup = await _worker_rows(conn, org)
    in_flight = {
        row["connection_id"]
        for row in backup["loom.mcp_worker_accounts"]
        if row["link_until"] is not None and not row["active"]
    }
    assert in_flight == {*links[erased], *links[kept]}
    point = datetime.now(UTC)
    try:
        # No flow registers a source on such a row: these show what the account read
        # answers for one.
        await get_client().insert(
            "loom.knowledge_sources",
            [
                _source(org, f"handbook-{n}", owner=kept, connection=str(connection))
                for n, connection in enumerate(links[kept])
            ],
        )
        registry = await _registry(org)
        capsys.readouterr()
        assert await _reconcile("clickhouse", point, apply=True) == 0, worker_history_orgs(
            ch_client
        )
        assert "account is gone, removed: 0 in 0 namespaces" in capsys.readouterr().out
        assert await _registry(org) == registry and await _worker_rows(conn, org) == backup
        remove_worker_sources(ch_client, [org])

        await _directory_row(uid, erased, deleted=True, version=1)
        await fleet.erase_owner(erased)  # stubs the owner's outright revocation
        assert not await fleet.accounts() & set(links[erased])
        await _restore_worker_rows(conn, org, backup)
        asked = list(fleet.worker.calls)

        assert await _reconcile("postgres", point, apply=False) == 0
        assert "worker rows of deleted owners, to delete again: 1 owners" in capsys.readouterr().out
        assert await _worker_rows(conn, org) == backup

        assert await _reconcile("postgres", point, apply=True) == 0
        # Two challenges, an account and a reader link, and the two links in flight.
        out = capsys.readouterr().out
        assert "worker rows of deleted owners, deleted again: 6 of 1 owners" in out
        left = await _worker_rows(conn, org)
        for table, rows in backup.items():
            assert left[table] == [row for row in rows if row["subject"] != erased]
        # The other owner's links keep their deadlines: neither completed nor undone here.
        assert {
            row["connection_id"]
            for row in left["loom.mcp_worker_accounts"]
            if row["link_until"] is not None
        } == set(links[kept])
        assert fleet.worker.calls == asked

        # With one store the step reads the registry alone, which holds no row for a link.
        for apply in (False, True):
            await cli_restore._restore_private_sources(get_client(), apply=apply, restored=None)
            assert await _worker_rows(conn, org) == left
    finally:
        remove_worker_sources(ch_client, [org])
        ch_client.command(
            "DELETE FROM loom.scim_users WHERE id = {id:String}",
            parameters={"id": uid},
            settings={"lightweight_deletes_sync": 2},
        )


async def test_the_account_read_answers_only_the_connections_postgres_does_not_hold(
    fleet: _Fleet,
) -> None:
    """Asked under another org, an account is absent: it is looked up under its own org."""
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    held = (await fleet.seed(_TEAM, ("owner",)))["owner"]
    gone = UUID("8f14e45f-ceea-467f-a0e6-2b1f3c9d0a11")
    assert await worker_accounts.absent_accounts(fleet.org, [held, gone]) == [str(gone)]
    assert await worker_accounts.absent_accounts("another-org", [held]) == [str(held)]
    assert await worker_accounts.absent_accounts(fleet.org, []) == []
