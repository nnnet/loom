"""Instance transfers kept as Postgres jobs, on a database of the test's own (LOOM_PG_DSN),
with the ClickHouse side (the ledger, a bundle's parts and the org index) in memory: the
handlers queue new transfers as jobs, the worker claims a transfer job once and runs it
under its token, a run whose token was taken writes nothing more, a boot carries each
ledger transfer into a job of its id and every path serves the jobs after it, an erasure
refuses while the ledger holds a transfer no boot carried yet, an org's erasure fences a
job, waits out its run and deletes it, and the sweep keeps a job as long as the ledger's
TTL keeps a row (server/identity/store/pg_transfers.py,
server/identity/app/transfers_boot.py, server/cli/instance_jobs.py,
`drop_instance_transfers` in server/erasure/store/steps_ledgers.py). An export's round trip
through jobs, and the carry, on a real ClickHouse are in test_instance_transfers_ch.py."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import io
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from server.auth import machines
from server.cli import instance_export, instance_jobs
from server.cli.instance_bundle import SECTIONS, BundleWriter, TransferRefused, pack
from server.core import jobs, org_registry, pg
from server.core.datetimes import naive_utc_now
from server.core.errors import BackendUnavailableError, NotFoundError, PreconditionFailedError
from server.erasure.store import steps_ledgers
from server.identity.api.models_instance import (
    BundleGetPartInput,
    BundlePutPartInput,
    InstanceExportInput,
    InstanceImportInput,
    TransferDeleteInput,
    TransferGetInput,
    TransferListInput,
)
from server.identity.app import instance_transfers as h
from server.identity.app import transfers_boot
from server.identity.domain import transfer_jobs
from server.identity.store import instance_transfers as store
from server.identity.store import pg_transfers
from server.operations.base import Role
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.unit.principals import acting_as, principal

pytestmark = pytest.mark.asyncio

ADMIN = principal(
    Role.PLATFORM_ADMIN, org="ops", namespaces=(), subject="root@example.com", service_account=False
)


class _ClickHouse:
    """The ledger's latest version per id, which the boot's carry reads and an erasure
    checks, a bundle's parts and the org index, in memory; `refused` stands in for the org
    registry. It is also the client the boot and the erasure step are given, which answers
    the step's two reads and refuses a write."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.parts: dict[tuple[str, int], bytes] = {}
        self.orgs: set[tuple[str, str]] = set()
        self.refused: list[str] = []
        self.dropped: list[list[str]] = []  # the ledger's deletes, a call each
        self.drop_fails = False

    async def query_all(self, sql: str, *, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert "FROM loom.instance_transfer_orgs" in sql, sql
        return [{"transfer_id": t} for o, t in sorted(self.orgs) if o == params["org"]]

    async def query_one(self, sql: str, *, params: dict[str, Any]) -> dict[str, Any]:
        assert "FROM loom.instance_transfers " in sql, sql
        return {"n": len(set(params["ids"]) & set(self.rows))}

    async def execute(self, sql: str, **_: Any) -> None:
        raise AssertionError(sql)

    async def page(self, after: str, limit: int, **_: Any) -> list[dict[str, Any]]:
        return [dict(self.rows[i]) for i in sorted(self.rows) if i > after][:limit]

    async def drop_transfers(self, transfer_ids: list[str], **_: Any) -> None:
        if self.drop_fails:
            raise BackendUnavailableError("the ledger's delete failed")
        self.dropped.append(sorted(transfer_ids))
        for i in transfer_ids:
            self.rows.pop(i, None)

    async def put_part(self, transfer_id: str, seq: int, data: bytes, expires_at: Any) -> None:
        self.parts[(transfer_id, seq)] = data

    async def part(self, transfer_id: str, seq: int) -> bytes:
        return self.parts.get((transfer_id, seq), b"")

    async def held_parts(self, transfer_id: str) -> list[int]:
        return sorted(seq for t, seq in self.parts if t == transfer_id)

    async def holding_parts(self, transfer_ids: list[str]) -> list[str]:
        return sorted({t for t, _ in self.parts if t in transfer_ids})

    async def index_orgs(self, transfer_id: str, orgs: list[str], expires_at: Any) -> None:
        self.orgs |= {(o, transfer_id) for o in orgs}

    async def drop_parts(self, transfer_id: str) -> None:
        self.parts = {k: v for k, v in self.parts.items() if k[0] != transfer_id}

    async def erased_since(self, orgs: list[str], since: Any, **_: Any) -> list[str]:
        return []


@pytest.fixture
async def clickhouse(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> AsyncIterator[_ClickHouse]:
    fake = _ClickHouse()
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "instance_transfer_work_dir", str(tmp_path / "scratch"))
        monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
        for name in (
            "page",
            "drop_transfers",
            "put_part",
            "part",
            "held_parts",
            "holding_parts",
            "index_orgs",
            "drop_parts",
            "erased_since",
        ):
            monkeypatch.setattr(store, name, getattr(fake, name))

        def clickhouse_only(*_: Any, **__: Any) -> Any:
            raise AssertionError("a ClickHouse-only path ran under the Postgres authority")

        for name in (
            "write",
            "get",
            "recent",
            "open_transfers",
            "leftovers",
            "drop_older_versions",
        ):
            monkeypatch.setattr(store, name, clickhouse_only)

        async def fleet_at(ch: Any, migration: int) -> bool:
            return True

        async def retired_orgs(orgs: list[str]) -> list[str]:
            return []

        async def work_refused() -> list[str]:
            return fake.refused

        from server.core import leases
        from server.erasure.store import org_deletions

        monkeypatch.setattr(machines, "fleet_at", fleet_at)
        monkeypatch.setattr(org_deletions, "retired_orgs", retired_orgs)
        monkeypatch.setattr(org_registry, "work_refused", work_refused)
        monkeypatch.setattr(leases, "take", clickhouse_only)
        try:
            with acting_as(ADMIN):
                yield fake
        finally:
            await pg.close_pool()


def _bundle(out: Path, orgs: list[str]) -> dict[str, Any]:
    w = BundleWriter(out)
    w.original(b"# Runbook\n")
    for name in sorted(SECTIONS):
        with w.section(name):
            pass
    return w.finish(
        {
            "source": {"deployment_id": "dep-1", "authority": "postgres"},
            "exported_at": "2026-01-01T00:00:00+00:00",
            "orgs": orgs,
            "namespaces": {o: ["n"] for o in orgs},
            "content": {o: ["n"] for o in orgs},
            "counts": {},
            "left_behind": {"code_repos": [], "knowledge_sources": [], "rows": []},
        }
    )


async def _export(*orgs: str) -> str:
    """An export as `instance.export` queues it."""
    return (await h.handle_export(InstanceExportInput(orgs=list(orgs)))).id


def _part(seq: int, data: bytes, transfer_id: str = "", **fields: Any) -> BundlePutPartInput:
    data_b64 = base64.b64encode(data).decode()
    return BundlePutPartInput(transfer_id=transfer_id, seq=seq, data_b64=data_b64, **fields)


async def _state(job_id: str) -> Any:
    return await pg.fetchrow(
        "SELECT state, token, payload, last_error FROM loom.jobs WHERE org = $1 AND id = $2",
        transfer_jobs.ORG,
        UUID(job_id),
    )


async def _due(job_id: str) -> None:
    """The job due now, as a receiving upload is once an hour passed since its last part."""
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 second' WHERE id = $1",
        UUID(job_id),
    )


async def _pass() -> int:
    with acting_as(None):
        return await instance_jobs.run_pass()


async def _download(tid: str) -> bytes:
    first = await h.handle_get_part(BundleGetPartInput(transfer_id=tid, seq=0))
    rest = [
        await h.handle_get_part(BundleGetPartInput(transfer_id=tid, seq=s))
        for s in range(1, first.parts)
    ]
    return b"".join(base64.b64decode(p.data_b64) for p in (first, *rest))


async def test_an_export_is_a_job_two_runners_take_once_and_it_downloads_as_stored(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    ran: list[list[str]] = []

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        ran.append(orgs)
        await asyncio.sleep(0.2)  # the other runner's claim comes while this one runs
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    monkeypatch.setattr(instance_jobs, "BUNDLE_PART_BYTES", 1024)
    tid = await _export("acme")
    # A job, which an erasure of its org finds through the org index from the start.
    assert clickhouse.rows == {} and clickhouse.orgs == {("acme", tid)}
    assert sorted(await asyncio.gather(_pass(), _pass())) == [0, 1]
    assert ran == [["acme"]]
    row = await _state(tid)
    assert (row["state"], row["token"]) == ("done", 1)
    done = await h.handle_get(TransferGetInput(transfer_id=tid))
    assert (done.status, done.attempts) == ("ready", 1) and done.parts > 1
    data = await _download(tid)
    assert (len(data), hashlib.sha256(data).hexdigest()) == (done.size, done.sha256)
    assert await _pass() == 0  # nothing left due


async def test_a_run_whose_token_was_taken_writes_no_part_and_no_outcome(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        # Another claim takes the job, as one past a lease that lapsed would.
        await pg.execute("UPDATE loom.jobs SET token = token + 1 WHERE id = $1", UUID(tid))
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    tid = await _export("acme")
    assert await _pass() == 1
    row = await _state(tid)
    # The run's `running` landed under its token; nothing after the token moved did.
    assert (row["state"], row["payload"]["status"], row["token"]) == ("running", "running", 2)
    assert clickhouse.parts == {}


def _left(kind: str, status: str, minutes_ago: int, **fields: Any) -> dict[str, Any]:
    """A transfer a ClickHouse-only build left in the ledger, queued `minutes_ago`."""
    at = naive_utc_now() - timedelta(minutes=minutes_ago)
    row = store.new_row(kind, status, "human:root@example.com", 72, **fields)
    return {**row, "created_at": at, "updated_at": at + timedelta(seconds=1)}


async def _jobs() -> dict[str, Any]:
    rows = await pg.fetch(
        "SELECT id, state, token, lease_until, created_at, updated_at, finished_at, last_error "
        "FROM loom.jobs WHERE org = $1 AND kind = $2",
        transfer_jobs.ORG,
        transfer_jobs.KIND,
    )
    return {str(r["id"]): r for r in rows}


def _utc(at: datetime) -> datetime:
    return at.replace(tzinfo=UTC)


async def test_the_boot_carries_each_ledger_transfer_into_a_job_of_its_id(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    monkeypatch.setattr(transfers_boot, "_PAGE", 2)  # three pages
    queued = _left("export", "queued", 50, orgs=["beta"])
    receiving = _left("upload", "receiving", 40, parts=1)
    sha256 = hashlib.sha256(b"tar").hexdigest()
    stored = _left("export", "ready", 30, orgs=["beta"], parts=1, size=3, sha256=sha256)
    failed = _left("import", "failed", 20, map_yaml="orgs: {a: t}", error="refused \x00")
    deleted = _left("export", "deleted", 10)
    left = [queued, receiving, stored, failed, deleted]
    clickhouse.rows = {r["id"]: r for r in left}
    clickhouse.parts[(stored["id"], 0)] = b"tar"
    assert await transfers_boot.carry_at_boot(clickhouse) == 5
    assert clickhouse.rows == {} and len(clickhouse.dropped) == 3
    # Each job holds its ledger row but the version, every field as it was.
    for row in left:
        expected = {k: v for k, v in row.items() if k != "version"}
        if row is failed:
            expected["error"] = "refused ?"  # jsonb holds no NUL
        assert await pg_transfers.get(row["id"]) == expected
    carried = await _jobs()
    assert {t: (j["state"], j["token"]) for t, j in carried.items()} == {
        queued["id"]: ("ready", 0),
        receiving["id"]: ("ready", 0),
        stored["id"]: ("done", 0),
        failed["id"]: ("failed", 0),
        deleted["id"]: ("cancelled", 0),
    }
    # Due in the order queued, a receiving upload once it took no part for an hour; a
    # finished one ended when its row was last written.
    assert carried[queued["id"]]["lease_until"] == _utc(queued["created_at"])
    assert carried[receiving["id"]]["lease_until"] == _utc(receiving["updated_at"]) + timedelta(
        hours=1
    )
    for row in left:
        job = carried[row["id"]]
        assert (job["created_at"], job["updated_at"]) == (
            _utc(row["created_at"]),
            _utc(row["updated_at"]),
        )
        finished = row in (stored, failed, deleted)
        assert job["finished_at"] == (_utc(row["updated_at"]) if finished else None)
    assert carried[failed["id"]]["last_error"] == "refused ?"
    assert await transfers_boot.carry_at_boot(clickhouse) == 0  # the next boot finds nothing

    # From here every path serves the jobs, and none reads or writes the ledger.
    listed = await h.handle_list(TransferListInput(limit=10))
    assert [t.id for t in listed.transfers] == [
        failed["id"],
        stored["id"],
        receiving["id"],
        queued["id"],
    ]
    assert await _download(stored["id"]) == b"tar"
    with pytest.raises(NotFoundError):
        await h.handle_get(TransferGetInput(transfer_id=deleted["id"]))
    assert await _pass() == 1  # the queued export, by its claim
    assert (await h.handle_get(TransferGetInput(transfer_id=queued["id"]))).status == "ready"
    assert await _pass() == 0  # the upload is not idle for an hour yet
    t = await h.handle_put_part(_part(1, b"x", receiving["id"], last=True, sha256="0" * 64))
    assert (t.status, t.parts) == ("queued", 2)
    gone = await h.handle_delete(TransferDeleteInput(transfer_id=stored["id"]))
    assert gone.status == "deleted" and not await store.held_parts(stored["id"])
    # A transfer no job holds is missing: the ledger is not asked.
    missing = str(uuid4())
    with pytest.raises(NotFoundError):
        await h.handle_get(TransferGetInput(transfer_id=missing))
    with pytest.raises(NotFoundError):
        await h.handle_delete(TransferDeleteInput(transfer_id=missing))


async def test_a_carry_cut_off_before_the_ledgers_delete_inserts_nothing_twice(
    clickhouse: _ClickHouse,
) -> None:
    row = _left("export", "queued", 5, orgs=["beta"])
    clickhouse.rows = {row["id"]: row}
    clickhouse.drop_fails = True
    with pytest.raises(BackendUnavailableError):
        await transfers_boot.carry_at_boot(clickhouse)
    run = await pg_transfers.claim(60)  # the job changed since, as a run would change it
    assert run is not None and str(run.id) == row["id"]
    clickhouse.drop_fails = False
    assert await transfers_boot.carry_at_boot(clickhouse) == 0
    assert clickhouse.rows == {}
    job = (await _jobs())[row["id"]]
    assert (job["state"], job["token"]) == ("running", run.token)  # kept as it was


async def test_a_boot_carries_only_once_another_boots_carry_ended(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One that read the ledger while another carried could insert again a job an erasure
    deleted since."""
    row = _left("export", "queued", 5, orgs=["beta"])
    clickhouse.rows = {row["id"]: row}
    # The other boot's session is another process's: it takes no place of this one's.
    monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 2)
    async with pg.migration_session() as conn:
        await pg_transfers.lock_carry(conn)
        waiting = asyncio.create_task(transfers_boot.carry_at_boot(clickhouse))
        await asyncio.sleep(0.5)
        assert not waiting.done() and clickhouse.rows and await _jobs() == {}
    assert await waiting == 1 and clickhouse.rows == {}


async def test_a_delete_waits_for_a_live_run_and_ends_one_cut_off(
    clickhouse: _ClickHouse,
) -> None:
    tid = await _export("acme")
    live = await pg_transfers.claim(60)
    assert live is not None and str(live.id) == tid
    with pytest.raises(PreconditionFailedError, match="is running"):
        await h.handle_delete(TransferDeleteInput(transfer_id=tid))
    # Its lease lapsed (its process died): deleted as a queued one is, its token raised.
    await _due(tid)
    assert (await h.handle_delete(TransferDeleteInput(transfer_id=tid))).status == "deleted"
    with pytest.raises(jobs.JobLost):
        await pg_transfers.save(live, {**pg_transfers.row_of(live), "status": "running"})
    assert await pg_transfers.claim(60) is None


async def test_a_job_an_org_holds_goes_back_and_the_queue_moves_on(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    held = await _export("acme")
    other = await _export("beta")
    clickhouse.refused = ["acme"]
    assert await _pass() == 1
    row = await _state(held)
    assert (row["state"], row["payload"]["status"], row["payload"]["attempts"]) == (
        "ready",
        "queued",
        0,
    )
    assert (await _state(other))["state"] == "done"


async def test_an_upload_job_counts_its_parts_and_fails_once_idle(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    passes: list[int] = []

    async def put_part(*args: Any) -> None:
        passes.append(await _pass())  # one between the upload's job and its first part
        await clickhouse.put_part(*args)

    monkeypatch.setattr(store, "put_part", put_part)
    tid = (await h.handle_put_part(_part(0, b"x"))).id
    monkeypatch.setattr(store, "put_part", clickhouse.put_part)
    assert clickhouse.rows == {}
    # Not due until an hour passed with no part, from the job's start as from each part.
    assert passes == [0] and await _pass() == 0
    for seq in (1, 0):  # a part sent again replaces its copy
        t = await h.handle_put_part(_part(seq, b"x", tid))
    assert (t.status, t.parts) == ("receiving", 2)
    assert await pg_transfers.claim(60) is None
    await _due(tid)
    assert await _pass() == 1
    failed = await _state(tid)
    assert (failed["state"], failed["payload"]["status"]) == ("failed", "failed")
    assert clickhouse.parts == {}


async def test_a_part_that_comes_once_the_idle_check_took_the_upload_is_refused(
    clickhouse: _ClickHouse,
) -> None:
    tid = (await h.handle_put_part(_part(0, b"x"))).id
    await _due(tid)
    assert await pg_transfers.claim(60) is not None  # the idle check, which fails it
    with pytest.raises(PreconditionFailedError, match="being ended"):
        await h.handle_put_part(_part(1, b"y", tid, last=True))
    assert clickhouse.parts == {}
    assert (await _state(tid))["payload"]["parts"] == 1


async def test_an_upload_and_its_import_run_as_jobs(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from server.auth import tenancy
    from server.cli import instance_import

    async def plan_import(ch: Any, bundle: Any, rules: Any) -> Any:
        assert bundle.manifest["orgs"] == ["a"] and rules.orgs == {"a": "t"}
        plan = SimpleNamespace(problems=[], digest="d1" * 8)
        return SimpleNamespace(plan=plan, targets={}, orgs=["t"], lines=["namespace a/n"])

    async def apply(ch: Any, bundle: Any, p: Any, targets: Any) -> dict[str, Any]:
        return {"namespaces": 1}

    async def ensure_held(org: str, auth: Any) -> None:
        pass

    monkeypatch.setattr(instance_import, "plan_import", plan_import)
    monkeypatch.setattr(instance_import, "apply", apply)
    monkeypatch.setattr(tenancy, "ensure_held", ensure_held)
    _bundle(tmp_path / "src", ["a"])
    buf = io.BytesIO()
    pack(tmp_path / "src", buf)
    data = buf.getvalue()
    chunks = [data[i : i + 4096] for i in range(0, len(data), 4096)]
    bundle = ""
    for seq, chunk in enumerate(chunks):
        last = seq == len(chunks) - 1
        sha256 = hashlib.sha256(data).hexdigest() if last else ""
        bundle = (await h.handle_put_part(_part(seq, chunk, bundle, last=last, sha256=sha256))).id
    assert await _pass() == 1  # the last part made it due at once
    stored = await h.handle_get(TransferGetInput(transfer_id=bundle))
    assert (stored.status, stored.orgs, stored.parts) == ("ready", ["a"], len(chunks))
    imp = InstanceImportInput(
        bundle_id=bundle, map_yaml="orgs: {a: t}", apply=True, expect_plan="d1" * 8
    )
    tid = (await h.handle_import(imp)).id
    assert tid not in clickhouse.rows and {("a", tid), ("t", tid)} <= clickhouse.orgs
    assert await _pass() == 1
    done = await h.handle_get(TransferGetInput(transfer_id=tid))
    assert done.status == "done" and done.result["receipt"] == {"namespaces": 1}
    assert (await _state(tid))["state"] == "done"


@pytest.mark.parametrize(
    ("raised", "state"),
    [(TransferRefused, "failed"), (BackendUnavailableError, "ready")],
    ids=["refused", "outage"],
)
async def test_an_error_jsonb_cannot_hold_is_stored_with_a_mark_for_it(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch, raised: type[Exception], state: str
) -> None:
    """A refusal may echo a bundle's text; a NUL or a lone surrogate in it would refuse the
    whole save of the outcome."""

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        raise raised("bad \x00 name \udc80")

    monkeypatch.setattr(instance_export, "export", export)
    tid = await _export("acme")
    assert await _pass() == 1
    row = await _state(tid)
    assert row["state"] == state
    assert "bad ? name ?" in row["last_error"] and "bad ? name ?" in row["payload"]["error"]
    assert "bad ? name ?" in (await h.handle_get(TransferGetInput(transfer_id=tid))).error


async def test_an_erasure_fences_a_job_waits_out_its_run_and_deletes_it_with_no_ledger_write(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = await _export("acme")
    run = await pg_transfers.claim(60)
    assert run is not None
    order: list[str] = []

    async def wait_out(leases: list[float]) -> None:
        row = await _state(tid)
        assert row["state"] == "cancelled" and row["token"] == run.token + 1
        assert len(leases) == 1 and 50 < leases[0] <= 60
        order.append("wait")

    async def count_then_mutate(table: str, **_: Any) -> int:
        order.append(table)
        return 0

    async def delete_scoped(table: str, **_: Any) -> int:
        assert await _state(tid) is None  # the job goes before the rows that find it
        order.append(table)
        return 1

    monkeypatch.setattr(pg, "wait_out", wait_out)
    monkeypatch.setattr(steps_ledgers, "count_then_mutate", count_then_mutate)
    monkeypatch.setattr(steps_ledgers, "delete_scoped", delete_scoped)
    assert await steps_ledgers.drop_instance_transfers("acme", "acme", ch=clickhouse) == 1
    assert order == ["wait", "loom.instance_transfer_parts", "loom.instance_transfer_orgs"]
    with pytest.raises(jobs.JobLost):
        await pg_transfers.save(run, {**pg_transfers.row_of(run), "status": "running"})


async def test_an_erasure_before_the_boot_carried_the_ledger_refuses_and_deletes_nothing(
    clickhouse: _ClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As one run from the CLI in the upgrade's stop, before the first boot: it would find no
    job of the queued import, and the boot would then carry the import's map into a job no
    org row finds."""
    row = _left("import", "queued", 5, map_yaml="orgs: {acme: t}")
    clickhouse.rows = {row["id"]: row}
    clickhouse.orgs = {("acme", row["id"]), ("t", row["id"])}
    deleted: list[str] = []

    async def wait_out(leases: list[float]) -> None:
        pass  # no run of the queued import to wait for

    async def count_then_mutate(table: str, **_: Any) -> int:
        deleted.append(table)
        return 0

    async def delete_scoped(table: str, *, org: str, **_: Any) -> int:
        deleted.append(table)
        clickhouse.orgs = {(o, t) for o, t in clickhouse.orgs if o != org}
        return 1

    monkeypatch.setattr(pg, "wait_out", wait_out)
    monkeypatch.setattr(steps_ledgers, "count_then_mutate", count_then_mutate)
    monkeypatch.setattr(steps_ledgers, "delete_scoped", delete_scoped)
    with pytest.raises(BackendUnavailableError, match="until a server boots"):
        await steps_ledgers.drop_instance_transfers("acme", "acme", ch=clickhouse)
    assert deleted == [] and ("acme", row["id"]) in clickhouse.orgs
    assert await transfers_boot.carry_at_boot(clickhouse) == 1
    assert await steps_ledgers.drop_instance_transfers("acme", "acme", ch=clickhouse) == 1
    assert deleted == ["loom.instance_transfer_parts", "loom.instance_transfer_orgs"]
    assert await _jobs() == {} and clickhouse.rows == {}
    assert clickhouse.orgs == {("t", row["id"])}


async def test_a_job_is_kept_as_long_as_the_ledger_ttl_keeps_a_row(
    clickhouse: _ClickHouse,
) -> None:
    """30 days past its expiry whatever its state, as the ledger's TTL: a day before the org
    index row an erasure finds it by. A delete or a failure does not push it later."""
    deleted, running, recent = await _export("a"), await _export("b"), await _export("c")
    now = datetime.now(UTC)
    for tid, days in ((deleted, 31), (running, 31), (recent, 29)):
        await pg.execute(
            "UPDATE loom.jobs SET payload = jsonb_set(payload, '{expires_at}', to_jsonb($2::text))"
            " WHERE id = $1",
            UUID(tid),
            (now - timedelta(days=days)).isoformat(),
        )
    # Deleted an hour ago, its finish stamped then, which a sweep by finish time would wait
    # 30 days past.
    await h.handle_delete(TransferDeleteInput(transfer_id=deleted))
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 hour', "
        "finished_at = now() - interval '1 hour' WHERE id = $1",
        UUID(deleted),
    )
    claimed = await pg_transfers.claim(60)  # a run may still send under its lease
    assert claimed is not None and str(claimed.id) == running
    assert await pg_transfers.sweep(limit=10) == 1
    assert await _state(deleted) is None
    assert await _state(running) is not None and await _state(recent) is not None
