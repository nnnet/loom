"""Instance transfers over the API against a real ClickHouse, the handlers and the worker
in this process: a platform admin's export is stored in parts and downloads byte for byte,
uploads as another transfer named by its manifest's orgs, and imports into a new org under
a map, a plan first. An erasure of the org drops every stored bundle that carries it.

The round trip runs under the Postgres authority too (the `integration-postgres` job names
it), where each transfer is a job and only its parts and org rows are in ClickHouse."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import yaml

from server.auth import machines
from server.cli import instance_jobs
from server.core import pg
from server.core.ch import get_client
from server.core.datetimes import to_naive_utc
from server.core.errors import OverloadedError, PreconditionFailedError
from server.erasure.store.census import table_residue
from server.erasure.store.steps_ledgers import drop_instance_transfers
from server.identity.api.models_instance import (
    BundleGetPartInput,
    BundlePutPartInput,
    InstanceExportInput,
    InstanceImportInput,
    Transfer,
    TransferDeleteInput,
    TransferGetInput,
    TransferListInput,
)
from server.identity.app import instance_transfers as h
from server.identity.app import transfers_boot
from server.identity.store import instance_transfers as store
from server.identity.store import pg_transfers
from server.operations.base import Role
from server.settings import settings
from tests.integration._resources import unique_org
from tests.unit.principals import acting_as, principal

# A server on this ClickHouse recorded the deployment id an export names as its source.
pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.usefixtures("ch_target_required", "control_plane_url"),
]

ADMIN = principal(
    Role.PLATFORM_ADMIN, org="ops", namespaces=(), subject="root@example.com", service_account=False
)
HASH = "$argon2id$v=19$m=65536,t=3,p=4$c2FsdA$aGFzaA"


@pytest.fixture(autouse=True)
async def ch(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    # The handlers serve a platform admin on an auth-on server, once every replica runs the
    # migration: no replica heartbeats into this ClickHouse.
    async def fleet_at(_ch: Any, migration: int) -> bool:
        return migration <= h.TRANSFERS_MIGRATION

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    client = get_client()
    await client.connect()
    with acting_as(ADMIN):
        yield client
    await client.disconnect()
    if pg.enabled():
        # A later test opens its own pool: on another loop, or on a database of its own.
        await pg.close_pool()


async def _account(ch: Any, org: str, name: str, active: bool = True) -> dict[str, Any]:
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    row = {
        "org": org,
        "namespace": name,
        "owner_email": name,
        "contact_email": f"{name}@{org}.test",
        "password_hash": HASH,
        "description": "the source's account",
        "tags": ["team"],
        "active": active,
        "visibility": "private",
        "created_at": now,
        "updated_at": now,
    }
    await ch.insert("loom.namespaces", [row])
    return row


async def _settled(tid: str) -> Transfer:
    """Run worker passes, as no request's caller, until the transfer is no longer open."""
    for _ in range(10):
        t = await h.handle_get(TransferGetInput(transfer_id=tid))
        if t.status not in ("queued", "running"):
            return t
        with acting_as(None):
            await instance_jobs.run_pass()
    raise AssertionError(f"transfer {tid} still {t.status}: {t.error}")


async def _download(tid: str) -> bytes:
    first = await h.handle_get_part(BundleGetPartInput(transfer_id=tid, seq=0))
    rest = [
        await h.handle_get_part(BundleGetPartInput(transfer_id=tid, seq=s))
        for s in range(1, first.parts)
    ]
    return b"".join(base64.b64decode(p.data_b64) for p in (first, *rest))


async def _upload(data: bytes, part: int) -> str:
    tid = ""
    for seq, start in enumerate(range(0, len(data), part)):
        last = start + part >= len(data)
        t = await h.handle_put_part(
            BundlePutPartInput(
                transfer_id=tid,
                seq=seq,
                data_b64=base64.b64encode(data[start : start + part]).decode(),
                last=last,
                sha256=hashlib.sha256(data).hexdigest() if last else "",
            )
        )
        tid = t.id
    return tid


async def _named(ch: Any, transfer_id: str) -> list[dict[str, Any]]:
    return await ch.query_all(
        "SELECT org FROM loom.instance_transfer_orgs WHERE transfer_id = {id:String}",
        params={"id": transfer_id},
    )


async def _erase(
    ch: Any, org: str, ago: timedelta = timedelta(), status: str = "queued", erasure_id: str = ""
) -> str:
    """An erasure of the org requested `ago`, or with `erasure_id` that erasure's next version."""
    at = datetime.now(UTC).replace(tzinfo=None, microsecond=0) - ago
    erasure_id = erasure_id or str(uuid.uuid4())
    row = {"id": erasure_id, "org": org, "scope_type": "org", "scope_value": org}
    row |= {"requester": "test", "status": status, "failure_reason": "", "version": time.time_ns()}
    await ch.insert("loom.erasure_requests", [row | {"requested_at": at, "last_checkpoint_at": at}])
    return erasure_id


@asynccontextmanager
async def _merges_held(ch: Any) -> AsyncIterator[None]:
    """An older version a test writes stays until the sweep's read lists it: a merge would
    drop it first. Held for the read only: the sweep's own `DELETE` is a mutation, which a
    table whose merges are stopped never runs."""
    await ch.execute("SYSTEM STOP MERGES loom.instance_transfers")
    try:
        yield
    finally:
        await ch.execute("SYSTEM START MERGES loom.instance_transfers")


async def _versions(ch: Any, ids: list[str]) -> dict[str, list[int]]:
    """Every stored version of each transfer, read without FINAL."""
    rows = await ch.query_all(
        "SELECT id, groupArray(version) AS v FROM loom.instance_transfers "
        "WHERE id IN {ids:Array(String)} GROUP BY id",
        params={"ids": ids},
    )
    return {r["id"]: sorted(r["v"]) for r in rows}


async def test_an_org_exports_downloads_uploads_and_imports(
    ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    src, dst = unique_org("xsrc"), unique_org("xdst")
    alice = await _account(ch, src, "alice")

    queued = await h.handle_export(InstanceExportInput(orgs=[src]))
    exported = await _settled(queued.id)
    assert exported.status == "ready", exported.error
    assert exported.requested_by == "human:root@example.com"
    assert exported.result["namespaces"] == {src: ["alice"]}
    tar = await _download(exported.id)
    assert (len(tar), hashlib.sha256(tar).hexdigest()) == (exported.size, exported.sha256)
    assert await store.held_parts(exported.id) == list(range(exported.parts))
    # A source is another deployment: its accounts do not sign in to this one.
    await _account(ch, src, "alice", active=False)

    # Three parts for a bundle a few kB long: each stored and read back in its order.
    uploaded = await _settled(await _upload(tar, len(tar) // 3 + 1))
    assert uploaded.kind == "upload" and uploaded.status == "ready", uploaded.error
    assert (uploaded.parts, uploaded.orgs, uploaded.sha256) == (3, [src], exported.sha256)
    assert await _download(uploaded.id) == tar

    mapping = yaml.safe_dump({"orgs": {src: dst}})
    planned = await _settled(
        (await h.handle_import(InstanceImportInput(bundle_id=uploaded.id, map_yaml=mapping))).id
    )
    assert planned.status == "done", planned.result
    assert (
        await ch.query_all(
            "SELECT namespace FROM loom.namespaces FINAL WHERE org = {org:String}",
            params={"org": dst},
        )
        == []
    )

    applied = await _settled(
        (
            await h.handle_import(
                InstanceImportInput(
                    bundle_id=uploaded.id,
                    map_yaml=mapping,
                    apply=True,
                    expect_plan=planned.result["digest"],
                )
            )
        ).id
    )
    assert applied.status == "done", applied.error
    landed = await ch.query_all(
        "SELECT * FROM loom.namespaces FINAL WHERE org = {org:String}", params={"org": dst}
    )
    assert len(landed) == 1
    # The import's own stamp on the row it writes, so the row outlives an older copy.
    assert landed[0]["updated_at"] >= alice["updated_at"]
    assert {k: landed[0][k] for k in alice} == alice | {
        "org": dst,
        "updated_at": landed[0]["updated_at"],
    }

    # A list reads no map or result; a delete keeps no map, in a ledger transfer no older
    # version either.
    listed = {t.id: t for t in (await h.handle_list(TransferListInput(limit=200))).transfers}
    assert (listed[applied.id].map_yaml, listed[applied.id].result) == ("", {})
    assert (await h.handle_get(TransferGetInput(transfer_id=applied.id))).map_yaml == mapping
    await h.handle_delete(TransferDeleteInput(transfer_id=applied.id))
    if pg.enabled():
        job = await pg_transfers.get(applied.id)
        assert job is not None and (job["status"], job["map_yaml"]) == ("deleted", "")
        assert await store.get(applied.id) is None  # a job only
    else:
        assert await _versions(ch, [applied.id]) == {applied.id: [2**64 - 1]}

    # The bundle the import applied holds what landed in the target: the saga's step for
    # the target org drops it.
    assert dst in {r["org"] for r in await _named(ch, uploaded.id)}
    leases: list[float] = []

    async def wait_out(left: list[float]) -> None:
        leases.extend(left)

    if pg.enabled():
        # The runs the step fences have all ended: the real wait would sleep out the send
        # bound for nothing.
        monkeypatch.setattr(pg, "wait_out", wait_out)
    await drop_instance_transfers(dst, dst, ch=ch)
    assert await store.held_parts(uploaded.id) == []
    gone = await h.read(uploaded.id)
    if pg.enabled():
        assert gone is None  # the job is deleted
        assert len(leases) == 3 and max(leases) <= 0  # the upload's and both imports'
    else:
        assert gone is not None and gone["status"] == "deleted"


async def test_a_boot_under_the_postgres_authority_carries_the_ledger_into_jobs(
    ch: Any,
) -> None:
    """Each transfer a ClickHouse-only build left in the ledger becomes a job of its id
    holding its latest version, and every version of it leaves the ledger. Runs in the
    `integration-postgres` job; skipped where this process is of another authority."""
    if not pg.enabled():
        pytest.skip("this process is not of the Postgres authority")
    admin = "human:root@example.com"
    first = store.new_row("export", "queued", admin, 72, orgs=[unique_org("xcar")])
    await store.write(first)
    result = '{"source": {}}'
    await store.write(
        store.next_row(first, status="ready", parts=1, sha256="ab" * 32, result=result)
    )
    receiving = store.new_row("upload", "receiving", admin, 72, parts=2)
    await store.write(receiving)
    ids = [first["id"], receiving["id"]]
    left = {t: await store.get(t) for t in ids}
    # The whole ledger is carried, rows other tests left included.
    assert await transfers_boot.carry_at_boot(ch) >= 2
    assert await _versions(ch, ids) == {}
    for t, row in left.items():
        assert row is not None
        expected = {k: v for k, v in row.items() if k != "version"}
        for k in ("created_at", "updated_at", "expires_at"):
            expected[k] = to_naive_utc(expected[k])
        assert await pg_transfers.get(t) == expected
    states = await pg.fetch(
        "SELECT id, state FROM loom.jobs WHERE org = '' AND id = ANY($1::uuid[])",
        [uuid.UUID(t) for t in ids],
    )
    assert {str(r["id"]): r["state"] for r in states} == {
        first["id"]: "done",
        receiving["id"]: "ready",
    }


async def test_an_erasure_of_the_org_drops_every_transfer_that_names_it(ch: Any) -> None:
    """The bundles that carry the org, and the import whose map and plan name its subjects
    and the target's."""
    src, dst = unique_org("xera"), unique_org("xert")
    await _account(ch, src, "alice")
    exported = await _settled((await h.handle_export(InstanceExportInput(orgs=[src]))).id)
    assert exported.status == "ready", exported.error
    uploaded = await _settled(await _upload(await _download(exported.id), 1 << 20))
    assert uploaded.status == "ready", uploaded.error
    mapping = yaml.safe_dump({"orgs": {src: dst}})
    planned = await _settled(
        (await h.handle_import(InstanceImportInput(bundle_id=uploaded.id, map_yaml=mapping))).id
    )
    assert planned.result["plan"]  # refused or not, it names the source's account
    assert {r["org"] for r in await _named(ch, planned.id)} == {src, dst}
    # Not the bundle it read: nothing of it landed in the target.
    assert {r["org"] for r in await _named(ch, uploaded.id)} == {src}

    # An import is named by the target org its map lands in from when it is queued, and
    # one an erasure there reached before the worker ran it ends unapplied, with no
    # version of its row keeping the map.
    late = (await h.handle_import(InstanceImportInput(bundle_id=uploaded.id, map_yaml=mapping))).id
    assert {r["org"] for r in await _named(ch, late)} == {src, dst}
    await _erase(ch, dst)
    ended = await _settled(late)
    assert (ended.status, ended.map_yaml, ended.result) == ("failed", "", {}), ended.error
    assert len((await _versions(ch, [late]))[late]) == 1
    # One its run could not delete (a timeout, a crash) goes at the next pass.
    outcome = await store.get(late)
    assert outcome is not None
    async with _merges_held(ch):
        await ch.insert("loom.instance_transfers", [{**outcome, "version": 7, "map_yaml": mapping}])
        left = {"id": late, "kind": "import", "status": "failed", "version": outcome["version"]}
        assert left in await store.leftovers(200)
    with acting_as(None):
        await instance_jobs.run_pass()
    assert await _versions(ch, [late]) == {late: [outcome["version"]]}

    # A request served after the erasure is queued finds the export's bytes gone.
    await _erase(ch, src)
    with pytest.raises(PreconditionFailedError):
        await h.handle_get_part(BundleGetPartInput(transfer_id=exported.id, seq=0))
    assert await store.held_parts(exported.id) == []
    assert (await h.handle_get(TransferGetInput(transfer_id=exported.id))).status == "failed"

    # The saga's step drops the upload too, and leaves every transfer naming the org
    # deleted, with no map, plan or result, at the version no later write replaces.
    await drop_instance_transfers(src, src, ch=ch)
    assert await store.held_parts(uploaded.id) == []
    for t in (exported, uploaded, planned):
        row = await store.get(t.id)
        assert row is not None and row["status"] == "deleted", t.id
        assert (row["map_yaml"], row["result"], row["error"]) == ("", "", "")
        assert row["version"] == 2**64 - 1
    ids = [exported.id, uploaded.id, planned.id]
    assert await _versions(ch, ids) == {i: [2**64 - 1] for i in ids}  # no older version

    # What a run cut off after the step stored, a part and an older version, goes at the
    # worker's next pass.
    deleted = await store.get(uploaded.id)
    assert deleted is not None
    stale = await store.get(planned.id)
    assert stale is not None and await store.held_parts(planned.id) == []
    async with _merges_held(ch):
        await store.put_part(uploaded.id, 0, b"late", deleted["expires_at"])
        await ch.insert("loom.instance_transfers", [{**deleted, "version": 7, "status": "done"}])
        # An older version alone, written by a run cut off between its outcome and its re-read.
        await ch.insert("loom.instance_transfers", [{**stale, "version": 7, "status": "done"}])
        left = {r["id"]: (r["kind"], r["status"], r["version"]) for r in await store.leftovers(200)}
        assert left[uploaded.id] == ("upload", "deleted", 2**64 - 1)
        assert left[planned.id] == ("import", "deleted", 2**64 - 1)
    with acting_as(None):
        await instance_jobs.run_pass()
    assert await store.held_parts(uploaded.id) == []
    assert await _versions(ch, [uploaded.id, planned.id]) == {
        uploaded.id: [2**64 - 1],
        planned.id: [2**64 - 1],
    }
    assert (
        await ch.query_all(
            "SELECT transfer_id FROM loom.instance_transfer_orgs WHERE org = {org:String}",
            params={"org": src},
        )
        == []
    )


async def test_an_export_waits_for_an_erasure_and_one_after_it_ends_it_queued(ch: Any) -> None:
    """An erasure of the org that has not completed, however old, may yet reach an export
    queued now: the queue waits for it. One run after the export is queued finds it by the
    org index before any pass ran it, and the worker leaves the deleted row as it is."""
    org = unique_org("xque")
    await _account(ch, org, "alice")
    erasure = await _erase(ch, org, ago=timedelta(hours=1))
    with pytest.raises(OverloadedError, match=erasure):
        await h.handle_export(InstanceExportInput(orgs=[org]))
    await _erase(ch, org, timedelta(hours=1), status="completed", erasure_id=erasure)
    queued = (await h.handle_export(InstanceExportInput(orgs=[org]))).id
    await drop_instance_transfers(org, org, ch=ch)
    with acting_as(None):
        await instance_jobs.run_pass()
    row = await store.get(queued)
    assert row is not None and (row["status"], row["error"]) == ("deleted", "")
    assert await _versions(ch, [queued]) == {queued: [2**64 - 1]}
    assert await store.held_parts(queued) == [] and await _named(ch, queued) == []


async def test_a_bundle_indexed_after_the_step_read_the_index_fails_the_census(ch: Any) -> None:
    """An import that begins to apply after an erasure's step read the org's transfers
    names its bundle there: the step's deletes, named by the transfers it read, leave that
    row, the census counts it, and the saga's retry drops the bundle."""
    org, other = unique_org("xlat"), unique_org("xlbo")
    await _account(ch, org, "alice")
    await _account(ch, other, "bob")
    found = await _settled((await h.handle_export(InstanceExportInput(orgs=[org]))).id)
    late = await _settled((await h.handle_export(InstanceExportInput(orgs=[other]))).id)
    assert (found.status, late.status) == ("ready", "ready"), (found.error, late.error)
    stored = await store.get(late.id)
    assert stored is not None

    class _AfterRead:
        """The client, with the late bundle named by the org right after the step's read."""

        def __init__(self) -> None:
            self.done = False

        def __getattr__(self, name: str) -> Any:
            return getattr(ch, name)

        async def query_all(self, sql: str, *args: Any, **kw: Any) -> Any:
            rows = await ch.query_all(sql, *args, **kw)
            if not self.done and "FROM loom.instance_transfer_orgs" in sql:
                self.done = True
                await store.index_orgs(late.id, [org], stored["expires_at"])
            return rows

    async def left() -> int:
        return (await table_residue(org, "namespace", "alice", ch=ch))[
            "loom.instance_transfer_orgs"
        ]

    await drop_instance_transfers(org, "alice", ch=_AfterRead())
    dropped, kept = await store.get(found.id), await store.get(late.id)
    assert dropped is not None and dropped["status"] == "deleted"
    assert kept is not None and kept["status"] == "ready"
    assert await left() == 1
    await drop_instance_transfers(org, "alice", ch=ch)  # the saga's retry
    kept = await store.get(late.id)
    assert kept is not None and kept["status"] == "deleted"
    assert await store.held_parts(late.id) == [] and await left() == 0


async def _namespace(ch: Any, org: str, name: str, **over: Any) -> None:
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    row = {"org": org, "namespace": name, "owner_email": "", "visibility": "private"}
    await ch.insert("loom.namespaces", [{**row, "created_at": now, "updated_at": now, **over}])


async def _moved(src: str, dst: str) -> Transfer:
    """`src` exported, planned and applied into `dst` through the ledger."""
    exported = await _settled((await h.handle_export(InstanceExportInput(orgs=[src]))).id)
    assert exported.status == "ready", exported.error
    uploaded = await _settled(await _upload(await _download(exported.id), 1 << 20))
    mapping = yaml.safe_dump({"orgs": {src: dst}})
    ask = InstanceImportInput(bundle_id=uploaded.id, map_yaml=mapping)
    planned = await _settled((await h.handle_import(ask)).id)
    assert planned.status == "done", planned.result
    digest = planned.result["digest"]
    ask = InstanceImportInput(
        bundle_id=uploaded.id, map_yaml=mapping, apply=True, expect_plan=digest
    )
    applied = await _settled((await h.handle_import(ask)).id)
    assert applied.status == "done", applied.error
    return applied


async def test_a_created_namespace_lands_its_retention_with_times_of_the_landing(
    ch: Any,
) -> None:
    """The source judged its change times against its own defaults: the row lands with
    the landing's. A warm_days this ClickHouse has no warm volume for is cleared, and the
    next reconcile pass installs a TTL that names the namespace on every table."""
    from server.core.retention_stamps import EPOCH
    from server.storage import retention_overrides, retention_state

    src, dst = unique_org("xret"), unique_org("xrett")
    before = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    old = before - timedelta(days=400)
    times = {f"retention_{c}_at": old for c in ("changed", "lowered", "lengthened")}
    await _namespace(ch, src, "kept", retention_days=30, warm_days=7, **times)
    warm = await retention_overrides.warm_volume_tables(ch, settings)
    try:
        applied = await _moved(src, dst)
    finally:
        # The source is another deployment: its warm_days is not this ClickHouse's.
        await _namespace(
            ch, src, "kept", retention_days=30, **times, updated_at=before + timedelta(days=1)
        )
    [row] = await ch.query_all(
        "SELECT retention_days, warm_days, retention_changed_at, retention_lowered_at, "
        "retention_lengthened_at FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = 'kept'",
        params={"org": dst},
    )
    assert (row["retention_days"], row["warm_days"]) == (30, 7 if warm else 0)
    assert row["retention_changed_at"] >= before
    assert row["retention_lengthened_at"] == EPOCH
    cleared = applied.result["receipt"]["counts"][f"{dst}/kept"].get("warm_days_cleared", 0)
    assert cleared == (0 if warm else 1)
    await retention_overrides.apply(settings, ch, leader=True)
    assert set(retention_state.readings("ttl_unapplied").values()) <= {0.0}
    for target in retention_overrides.TARGETS:
        if not retention_overrides.namespace_retention_applies(target.table):
            continue
        case = await retention_overrides.retention_case(ch, target.table, dst, "kept", 30)
        installed = await retention_overrides.installed_ttl(ch, target.table)
        assert retention_overrides.carries(installed, case), target.table


async def test_memories_that_outlive_the_default_land_once_the_ttl_carries_their_value(
    ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With a 30-day memory default, a namespace that keeps its memories 365 days lands
    them, 100 days old, only once the reconcile pass installed its value: a TTL merge after
    the import deletes none of them."""
    import asyncio

    from server.storage import retention_overrides

    src, dst = unique_org("xlong"), unique_org("xlongt")
    old = datetime.now(UTC).replace(tzinfo=None, microsecond=0) - timedelta(days=100)
    await _namespace(ch, src, "long", retention_days=365)
    keys = [f"fact-{i}" for i in range(3)]
    rows = [
        {
            "org": src,
            "namespace": "long",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_key": key,
            "memory_type": "semantic",
            "value": f"the {key} the team kept",
            "content_sha256": hashlib.sha256(f"the {key} the team kept".encode()).hexdigest(),
            "version": 1,
            "memory_id": str(uuid.uuid4()),
            "created_at": old,
            "updated_at": old,
        }
        for key in keys
    ]
    await ch.insert("loom.memory", rows)

    count = "SELECT count() AS n FROM loom.memory WHERE org = {org:String}"

    async def passes() -> None:
        """The leader's reconcile pass every second, each after a TTL merge of whatever
        memories the import wrote by then."""
        while True:
            if (await ch.query_one(count, params={"org": dst}))["n"]:
                await ch.execute("OPTIMIZE TABLE loom.memory FINAL")
            await retention_overrides.apply(settings, ch, leader=True)
            await asyncio.sleep(1)

    default = settings.retention_memory_days
    monkeypatch.setattr(settings, "retention_memory_days", 30)
    await retention_overrides.apply(settings, ch, leader=True)  # the source keeps its own
    leader = asyncio.create_task(passes())
    try:
        await _moved(src, dst)
        await ch.execute("OPTIMIZE TABLE loom.memory FINAL")
        landed = await ch.query_all(
            "SELECT memory_key FROM loom.memory FINAL WHERE org = {org:String} ORDER BY memory_key",
            params={"org": dst},
        )
        assert [r["memory_key"] for r in landed] == keys
    finally:
        leader.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await leader
        monkeypatch.setattr(settings, "retention_memory_days", default)
        await retention_overrides.apply(settings, ch, leader=True)
