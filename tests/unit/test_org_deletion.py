"""Deleting an org (docs/architecture/cells.md, "Deleting an org"): org.delete on the first
cell and with no router; the router's deleted post; what the deletion does to each table;
and the org_delete job's steps, on a fake store. The statements run against real stores in
tests/integration/test_org_directory_pg.py (a cell) and
tests/integration/test_org_owner_claims_ch.py (no router)."""

from __future__ import annotations

import asyncio
import copy
import logging
import re
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import local_orgs, tenancy
from server.core import authority_copy, instances, org_registry, pg
from server.core.errors import (
    BackendUnavailableError,
    OrgDeleteGraceError,
    OrgNameRetiredError,
    OrgNotSuspendedError,
    OrgRegistryRequiredError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.paths import MIGRATIONS_DIR, PG_MIGRATIONS_DIR
from server.erasure.app import org_delete
from server.erasure.store import org_deletions, org_scope
from server.erasure.store.mutations import MutationFailed, MutationStillRunning
from server.erasure.store.org_deletions import Deletion
from server.identity.api.models_org import OrgDeleteInput
from server.identity.app import orgs as handlers
from server.identity.store import org_replica
from server.knowledge.app.mcp_worker_credentials import CleanupIncomplete, CleanupProgressed
from server.operations.base import Role
from server.router.org_routes import OrgRoutes
from server.settings import settings
from tests.unit.principals import acting_as, principal
from tests.unit.schema_ddl import columns, tables
from tests.unit.test_org_suspension import _Reads, _Suspending, _Table
from tests.unit.test_org_suspension import local as local
from tests.unit.test_org_suspension import router_directory as router_directory
from tests.unit.test_org_suspension import table as table

ADMIN = principal(Role.PLATFORM_ADMIN, org="ops")


# -- what the deletion does to each table ----------------------------------------------------


def _ch_tables() -> dict[str, bool]:
    """Every `loom.*` table of the schema dump, and whether it has an `org` column."""
    return {f"loom.{t}": "org" in columns(t) for t in tables()}


def test_every_clickhouse_table_has_an_org_scope_class() -> None:
    found = _ch_tables()
    named = (
        org_scope.ORG_KEPT.keys()
        | org_scope.ORG_STEP.keys()
        | org_scope.ORG_DERIVED.keys()
        | org_scope.ORG_LESS.keys()
    )
    assert not named - found.keys(), "a class names a table the schema does not hold"
    # An org-keyed table is class `org` by default; an org-less one needs its class.
    org_less = {t for t, keyed in found.items() if not keyed}
    assert org_less - org_scope.ORG_STEP.keys() == set(org_scope.ORG_LESS)
    assert not set(org_scope.ORG_LESS) & {t for t, keyed in found.items() if keyed}
    for table_name in org_scope.ORG_KEPT.keys() | org_scope.ORG_DERIVED.keys():
        assert found[table_name], table_name
    for reason in [*org_scope.ORG_KEPT.values(), *org_scope.ORG_DERIVED.values()]:
        assert len(reason) >= 20, reason
    for kind, reason in org_scope.ORG_LESS.values():
        assert kind in ("expiry", "deployment", "dropped") and len(reason) >= 20, reason


def test_the_org_less_tables_named_by_the_design_keep_their_class() -> None:
    assert org_scope.ORG_LESS["loom.scim_users"][0] == "deployment"
    assert org_scope.ORG_LESS["loom.namespace_write_keys"][0] == "dropped"
    assert org_scope.ORG_LESS["loom.revoked_tokens"][0] == "expiry"
    # The audit trail and the tombstone outlive the org.
    assert {"loom.audit_log", "loom.org_directory", "loom.org_deletions"} <= set(org_scope.ORG_KEPT)


def _pg_tables() -> dict[str, list[str]]:
    """Every Postgres table and its primary key's columns."""
    out: dict[str, list[str]] = {}
    for f in sorted(PG_MIGRATIONS_DIR.glob("*.sql")):
        for name, body in re.findall(
            r"CREATE (?:UNLOGGED )?TABLE IF NOT EXISTS (loom\.\w+) \((.*?)\n\)[^;\n]*;",
            f.read_text(),
            re.S,
        ):
            key = re.search(r"PRIMARY KEY \(([^)]*)\)", body)
            inline = re.findall(r"^\s*(\w+) [^,\n]*PRIMARY KEY", body, re.M)
            cols = [c.strip() for c in key.group(1).split(",")] if key else inline
            out[name] = cols if re.search(r"^\s*org ", body, re.M) else []
    return out


def test_every_org_keyed_postgres_table_has_an_org_scope_class() -> None:
    keyed = {t: pk for t, pk in _pg_tables().items() if pk}
    batches = {b.table: b for b in org_scope.PG_ORG_BATCHES}
    classes = [set(batches), set(org_scope.PG_ORG_KEPT), {org_scope.PG_ORG_PUBLISHED}]
    assert set().union(*classes) == set(keyed)
    assert sum(len(c) for c in classes) == len(keyed), "a table has two classes"
    for reason in org_scope.PG_ORG_KEPT.values():
        assert len(reason) >= 20, reason
    # A batch walks its table's primary key in order: org, then the batch's keys.
    for name, batch in batches.items():
        assert keyed[name] == ["org", *(k for k, _ in batch.keys)], name


def test_a_batch_reads_one_org_in_key_order_past_its_cursor() -> None:
    revisions = org_scope.PG_ORG_BATCHES[0]
    first = org_scope._batch_sql(revisions, None)
    assert "WHERE org = $1 ORDER BY org, namespace, seq LIMIT $2" in first
    assert "make_interval(secs => greatest(left_s, 0) + $3)" in first
    after = org_scope._batch_sql(revisions, ["ns", "7"])
    assert "(namespace, seq) > ($3::text::text, $4::text::bigint)" in after
    assert "+ $5)" in after  # the insert bound follows the cursor
    fences = next(b for b in org_scope.PG_ORG_BATCHES if not b.keys)
    assert "DELETE FROM loom.idempotency_fences WHERE org = $1" in org_scope._batch_sql(
        fences, None
    )


def test_the_batch_moves_audit_rows_by_the_deliveries_audit_bit() -> None:
    from server.memory.store import pg_memory

    assert org_scope.AUDIT_ROW == pg_memory.AUDIT_ROW


def test_the_deletion_migration_is_the_file_that_adds_its_columns() -> None:
    path = MIGRATIONS_DIR / f"{local_orgs.DELETE_MIGRATION}_org_deletion.sql"
    text = path.read_text()
    assert "ADD COLUMN IF NOT EXISTS deleting_at" in text
    assert "CREATE TABLE IF NOT EXISTS loom.org_deletions" in text


# -- org.delete on the first cell --------------------------------------------------------------


class _Deleting(_Suspending):
    """The router's routes, with org.delete as the router answers it."""

    def __init__(self) -> None:
        super().__init__()
        self.sent: list[dict[str, Any]] = []

    async def ask(self, org: str, what: str, method: str, path: str, **kw: Any) -> dict[str, Any]:
        if path.endswith("/orgs/delete"):
            body = kw["json"]
            self.sent.append(body)
            row = self.rows[body["name"]]
            if row["state"] in ("deleting", "deleted"):
                return self._answer(row)
            if row["state"] != "suspended":
                raise OrgNotSuspendedError("not suspended", body["name"])
            row["state"] = "deleting"
            return self._answer(row)
        return await super().ask(org, what, method, path, **kw)


@pytest.fixture
def first_cell(
    router_directory: _Suspending, monkeypatch: pytest.MonkeyPatch
) -> Iterator[_Deleting]:
    fake = _Deleting()
    fake.rows = router_directory.rows
    monkeypatch.setattr(tenancy, "ask_router", fake.ask)

    async def _required() -> org_replica.RegistryState:
        return org_replica.RegistryState(datetime.now(UTC), None)

    monkeypatch.setattr(org_replica, "registry_state", _required)
    yield fake


async def _suspended(first_cell: _Deleting) -> None:
    from server.identity.api.models_org import OrgCreateInput, OrgUpdateInput

    await handlers.handle_create(OrgCreateInput(name="acme"))
    await handlers.handle_update(OrgUpdateInput(name="acme", version=1, state="suspended"))


async def test_org_delete_asks_the_router_with_the_grace_and_the_reason(
    first_cell: _Deleting, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.observability import audit

    emitted: list[str] = []

    async def _emit(action: str, **_: Any) -> None:
        emitted.append(action)

    monkeypatch.setattr(audit, "emit", _emit)
    monkeypatch.setattr(settings, "org_delete_grace_days", 30)
    with acting_as(ADMIN):
        await _suspended(first_cell)
        row = await handlers.handle_delete(
            OrgDeleteInput(name="acme", immediate=True, reason="  legal request ")
        )
        assert row.state == "deleting"
        assert first_cell.sent[-1] == {
            "name": "acme",
            "actor": first_cell.sent[-1]["actor"],
            "grace_s": 30 * 86400,
            "immediate": True,
            "reason": "legal request",
        }
        # A resend answers the deletion under way.
        again = await handlers.handle_delete(OrgDeleteInput(name="acme"))
        assert again.state == "deleting"
    # The router writes the deletion's audit row; the cell writes none, resend or not.
    assert emitted == []


async def test_an_immediate_delete_states_its_reason(first_cell: _Deleting) -> None:
    with acting_as(ADMIN):
        with pytest.raises(ValidationError, match="reason"):
            await handlers.handle_delete(OrgDeleteInput(name="acme", immediate=True, reason=" "))
    assert not first_cell.sent


async def test_org_delete_waits_for_the_cells_registry_to_be_required(
    first_cell: _Deleting, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _not_required() -> org_replica.RegistryState:
        return org_replica.RegistryState(None, None)

    monkeypatch.setattr(org_replica, "registry_state", _not_required)
    with acting_as(ADMIN), pytest.raises(OrgRegistryRequiredError):
        await handlers.handle_delete(OrgDeleteInput(name="acme"))
    assert not first_cell.sent


async def test_the_routers_refusals_reach_the_caller_by_code() -> None:
    for code, error in (
        ("ORG_NOT_SUSPENDED", OrgNotSuspendedError),
        ("ORG_DELETE_GRACE", OrgDeleteGraceError),
        ("ORG_NAME_RETIRED", OrgNameRetiredError),
    ):
        with pytest.raises(error):
            tenancy._raise_router_refusal("acme", 409, {"code": code, "error": "x"}, None)
    for sent, reason in ({"reason": "state"}, "state"), ({}, "version"):
        answer = {"code": "PRECONDITION_FAILED", "error": "x", **sent}
        with pytest.raises(PreconditionFailedError) as refused:
            tenancy._raise_router_refusal("acme", 409, answer, None)
        assert refused.value.extra["reason"] == reason


def test_the_router_routes_of_a_deletion_check_their_bodies() -> None:
    from starlette.applications import Starlette
    from starlette.routing import Route
    from starlette.testclient import TestClient

    # Each body here is refused before the cell's credential is read.
    routes = OrgRoutes(None, lambda _cell: "")  # type: ignore[arg-type]
    at = "/cells/v1/cells/{cell}/orgs"
    client = TestClient(
        Starlette(
            routes=[
                Route(f"{at}/delete", routes.delete, methods=["POST"]),
                Route(f"{at}/deleted", routes.deleted, methods=["POST"]),
            ]
        )
    )
    body = {"name": "acme", "actor": "a", "grace_s": 0, "immediate": False, "reason": ""}
    url = "/cells/v1/cells/eu-1/orgs"
    r = client.post(f"{url}/delete", json={k: v for k, v in body.items() if k != "reason"})
    assert r.status_code == 400 and "reason" in r.json()["error"]
    r = client.post(f"{url}/delete", json={**body, "grace_s": 1.5})
    assert r.status_code == 400 and "grace_s" in r.json()["error"]
    r = client.post(f"{url}/delete", json={**body, "immediate": True, "reason": " "})
    assert (r.status_code, r.json()["code"]) == (400, "VALIDATION_FAILED")
    for bad in ({}, {"org": "acme", "extra": 1}, {"org": "-"}, {"org": 7}):
        r = client.post(f"{url}/deleted", json=bad)
        assert r.status_code == 400 and "names its org" in r.json()["error"]


# -- org.delete with no router -------------------------------------------------------------------


def _suspend(table: _Table, *, days_ago: float = 40) -> None:
    table.row.update(
        state="suspended",
        suspended_at=local_orgs._now() - timedelta(days=days_ago),
    )


@pytest.fixture
def deleting(table: _Table, monkeypatch: pytest.MonkeyPatch) -> _Table:
    monkeypatch.setattr(instances, "every_live_replica_at", lambda m: True)
    inserted: list[dict[str, Any]] = []

    class _Client:
        async def insert(self, name: str, rows: list[dict[str, Any]]) -> None:
            inserted.extend(rows)
            table.row = dict(rows[-1])

    monkeypatch.setattr(local_orgs, "get_client", lambda: _Client())
    return table


async def test_with_no_router_a_suspended_org_moves_to_deleting(deleting: _Table) -> None:
    _suspend(deleting)
    row = await local_orgs.delete("acme", "admin", grace_s=30 * 86400, immediate=False, reason="")
    assert row["state"] == "deleting" and row["deleting_at"]
    assert deleting.audited[-1] == {"immediate": False, "reason": ""}
    # A resend answers the row as it is.
    again = await local_orgs.delete("acme", "admin", grace_s=0, immediate=False, reason="")
    assert again["version"] == row["version"]


async def test_with_no_router_org_delete_refuses_an_active_org_and_one_in_its_grace(
    deleting: _Table,
) -> None:
    with pytest.raises(OrgNotSuspendedError):
        await local_orgs.delete("acme", "admin", grace_s=0, immediate=False, reason="")
    _suspend(deleting, days_ago=1)
    with pytest.raises(OrgDeleteGraceError) as refused:
        await local_orgs.delete("acme", "admin", grace_s=30 * 86400, immediate=False, reason="")
    assert refused.value.extra["deletable_at"]
    row = await local_orgs.delete("acme", "admin", grace_s=30 * 86400, immediate=True, reason="x")
    assert row["state"] == "deleting"


async def test_with_no_router_a_deletion_waits_for_every_replica_to_know_it(
    deleting: _Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    _suspend(deleting)
    monkeypatch.setattr(
        instances, "every_live_replica_at", lambda m: m < local_orgs.DELETE_MIGRATION
    )
    with pytest.raises(BackendUnavailableError, match="rollout"):
        await local_orgs.delete("acme", "admin", grace_s=0, immediate=False, reason="")
    assert deleting.row["state"] == "suspended"


async def test_with_no_router_a_deleting_org_is_never_changed_again_and_its_name_is_retired(
    deleting: _Table,
) -> None:
    _suspend(deleting)
    await local_orgs.delete("acme", "admin", grace_s=0, immediate=False, reason="")
    version = deleting.row["version"]
    with pytest.raises(PreconditionFailedError) as refused:
        await local_orgs.update("acme", version, "admin", state="active")
    assert refused.value.extra["reason"] == "state"  # no retry at another version helps
    row = await local_orgs.mark_deleted("acme")
    assert (row["state"], row["display_name"], row["request_hash"]) == ("deleted", "", None)
    assert row["deleted_at"] and row["owner_claim_sha256"] is None
    assert (await local_orgs.mark_deleted("acme"))["version"] == row["version"]
    with pytest.raises(OrgNameRetiredError):
        await local_orgs.create(
            "acme", "Acme", "admin", "admin", nonce="", claim_hash=b"\0" * 32, claim_ttl_s=60
        )


async def test_with_no_router_org_delete_runs_through_the_handler(
    deleting: _Table, local: _Reads
) -> None:
    _suspend(deleting)
    with acting_as(ADMIN):
        row = await handlers.handle_delete(OrgDeleteInput(name="acme"))
    assert (row.state, row.cell) == ("deleting", "")
    local.states = {"acme": "deleting"}
    org_registry.note_local_change()
    assert await org_registry.work_refused() == ["acme"]


# -- the org_delete job ---------------------------------------------------------------------------


NOW = datetime(2026, 1, 1, tzinfo=UTC)


class _Store:
    """The job's records and the deployment's own record of its orgs, on dicts. A pass works
    on copies of the records, as on rows it read: a change it does not save is lost."""

    def __init__(self) -> None:
        self.states: dict[str, str] = {}
        self.records: dict[str, Deletion] = {}
        self.now = NOW
        self.required = True
        self.saved: list[tuple[str, str]] = []
        self.closed: list[str] = []
        self.d_s = 3600.0  # D, as stop_bound_s answers it

    async def open_deletions(self) -> tuple[list[str], list[Deletion], list[Deletion]]:
        retired = {o for o, s in self.states.items() if s in ("deleting", "deleted")}
        new = [
            o
            for o in sorted(retired)
            if o not in self.records or self.records[o].step == "cancelled"
        ]
        open_ = [copy.copy(r) for r in self.records.values() if r.completed_at is None]
        return (
            new,
            [r for r in open_ if r.org in retired],
            [r for r in open_ if r.org not in retired],
        )

    async def start(self, org: str, d_s: float) -> Deletion:
        self.records[org] = Deletion(org=org, stop_from=self.now, d_s=d_s, step="wait")
        return copy.copy(self.records[org])

    async def save(self, record: Deletion, conn: Any = None) -> None:
        self.records[record.org] = copy.copy(record)
        self.saved.append((record.org, record.step))

    async def clock(self) -> datetime:
        return self.now

    async def registry_required(self) -> bool:
        return self.required

    async def meter_totals(self, org: str) -> dict[str, dict[str, int]]:
        return {"2026-01-01": {"requests.write": 3}}

    async def org_namespaces(self, org: str) -> list[str]:
        return []


class _Tables:
    """ClickHouse's org-keyed tables, each org's rows by table."""

    def __init__(self, names: list[str]) -> None:
        self.rows: dict[str, dict[str, int]] = {t: {} for t in names}
        self.deletes: list[tuple[str, list[str]]] = []
        self.running: set[str] = set()
        self.still_running: set[str] = set()
        self.failing: set[str] = set()  # its delete is issued, then keeps failing
        self.after_delete: dict[str, int] = {}  # rows that land in a table after its delete

    async def org_tables(self) -> dict[str, str]:
        return dict.fromkeys(self.rows, "MergeTree")

    async def count_orgs(self, table: str, orgs: list[str]) -> dict[str, int]:
        held = self.rows.get(table, {})
        return {o: held[o] for o in orgs if held.get(o)}

    async def delete_running(self, table: str) -> str | None:
        if table not in self.running:
            return None
        return "Code: 241" if table in self.failing else ""

    async def delete_orgs(self, table: str, engine: str, orgs: list[str], *, wait_s: float) -> None:
        self.deletes.append((table, list(orgs)))
        if table in self.still_running:
            raise MutationStillRunning(table)
        if table in self.failing:
            self.running.add(table)  # ClickHouse keeps the failed mutation and retries it
            raise MutationFailed(table)
        for o in orgs:
            self.rows[table].pop(o, None)
        self.rows[table].update(self.after_delete)


@pytest.fixture
def job(local: _Reads, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[_Store, _Tables]]:
    """The job with no router, on fakes: S = 600 s, D = 3600 s and an insert bound of 60 s."""
    store, chs = _Store(), _Tables(["loom.memory", "loom.chunks"])
    monkeypatch.setattr(settings, "jwt_revocation_max_stale_seconds", 600.0)
    monkeypatch.setattr(settings, "ch_timeout_write_s", 60)
    for name in ("open_deletions", "start", "save", "registry_required", "meter_totals"):
        monkeypatch.setattr(org_deletions, name, getattr(store, name))
    monkeypatch.setattr(org_deletions, "org_namespaces", store.org_namespaces)
    monkeypatch.setattr(org_deletions, "clock", store.clock)
    for name in ("org_tables", "count_orgs", "delete_running", "delete_orgs"):
        monkeypatch.setattr(org_scope, name, getattr(chs, name))

    async def _none(*_a: Any, **_k: Any) -> int:
        return 0

    async def _no_copy() -> None:
        return None

    monkeypatch.setattr(authority_copy, "marker", _no_copy)  # no `loom authority migrate` copy
    monkeypatch.setattr(org_scope, "object_residue", _none)
    monkeypatch.setattr(org_scope, "delete_objects", _none)
    monkeypatch.setattr(org_delete, "drop_instance_transfers", _none)
    monkeypatch.setattr(org_delete.backends, "all_backends", lambda: [])

    async def _mark(org: str) -> dict[str, Any]:
        store.closed.append(org)
        store.states[org] = "deleted"
        return {}

    monkeypatch.setattr(local_orgs, "mark_deleted", _mark)

    async def _d() -> float:
        return store.d_s

    monkeypatch.setattr(org_delete, "stop_bound_s", _d)
    yield store, chs


async def _passes(store: _Store, *after_s: float) -> None:
    for s in after_s:
        store.now = NOW + timedelta(seconds=s)
        await org_delete.run(600)


async def test_nothing_is_erased_before_the_stop_wait_ends(job: tuple[_Store, _Tables]) -> None:
    store, chs = job
    store.states = {"acme": "deleting"}
    chs.rows["loom.memory"] = {"acme": 5, "other": 2}
    await _passes(store, 0)
    assert store.records["acme"].stop_from == NOW and store.records["acme"].d_s == 3600
    await _passes(store, 4199)  # S + D is 4200 s
    assert not chs.deletes and store.records["acme"].step == "wait"
    await _passes(store, 4200)
    assert chs.deletes == [("loom.memory", ["acme"])]
    assert chs.rows["loom.memory"] == {"other": 2}  # another org is untouched


async def test_a_deadline_raised_during_the_wait_extends_it(job: tuple[_Store, _Tables]) -> None:
    store, chs = job
    store.states = {"acme": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1}
    await _passes(store, 0)
    store.d_s = 7200.0
    await _passes(store, 4200)
    assert store.records["acme"].d_s == 7200 and not chs.deletes
    await _passes(store, 7799)
    assert not chs.deletes
    await _passes(store, 7800)
    assert chs.deletes


async def test_a_restarted_job_keeps_its_stop_from(job: tuple[_Store, _Tables]) -> None:
    store, _ = job
    store.states = {"acme": "deleting"}
    await _passes(store, 0, 100, 200)
    assert store.records["acme"].stop_from == NOW


async def test_nothing_starts_while_the_registry_is_not_required(
    job: tuple[_Store, _Tables],
) -> None:
    store, _ = job
    store.states = {"acme": "deleting"}
    store.required = False
    await _passes(store, 0)
    assert not store.records


async def test_the_count_closes_a_clean_org_once_the_insert_bound_passed(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    store, chs = job
    monkeypatch.setattr(settings, "ch_timeout_write_s", 60)
    store.states = {"acme": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1}
    await _passes(store, 0, 4200)
    record = store.records["acme"]
    assert record.step == "count" and record.quiet_at == NOW + timedelta(seconds=4260)
    assert record.final_sums == {"2026-01-01": {"requests.write": 3}}
    await _passes(store, 4259)
    assert store.records["acme"].step == "count"
    await _passes(store, 4260)
    record = store.records["acme"]
    assert record.step == "done" and record.completed_at == store.now
    assert store.closed == ["acme"]


async def test_rows_found_by_the_count_send_the_org_back_until_it_is_stuck(
    job: tuple[_Store, _Tables],
) -> None:
    store, chs = job
    store.states = {"acme": "deleting"}
    chs.rows["loom.chunks"] = {"acme": 1}
    chs.after_delete = {"acme": 1}  # a row lands after every delete
    await _passes(store, 0)
    steps = []
    for n in range(1, 8):
        await _passes(store, 4200 + n * 100)
        steps.append(store.records["acme"].step)
    # Each count finds the row and sends the org back through another delete.
    assert steps[:6] == ["count", "erase", "count", "erase", "count", "stuck"]
    assert [t for t, _ in chs.deletes] == ["loom.chunks"] * 3
    record = store.records["acme"]
    assert record.rounds == 3 and record.cursor == {"left": {"loom.chunks": 1}}
    assert store.closed == []


_COPY = authority_copy.Marker("d-1", "c-1")


async def test_a_deleted_org_leaves_a_pre_copy_once_clickhouse_holds_none_of_it(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an org's deletion leaves its rows in a `loom authority migrate` pre-copy,
    where a pass never removes its refusals; when it removes them before ClickHouse's delete
    has finished, when a pass could still copy them back; or when the removal waits on the
    org's lock by a clock other than the pass's own."""
    store, chs = job
    store.states = {"acme": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1}
    chs.rows["loom.chunks"] = {"acme": 1}
    chs.still_running = {"loom.chunks"}
    forgotten: list[tuple[str, dict[str, dict[str, int]]]] = []
    monkeypatch.setattr(org_delete, "time", SimpleNamespace(monotonic=lambda: 0.0))

    async def marker() -> authority_copy.Marker:
        return _COPY

    async def forget_org(copy: authority_copy.Marker, org: str, left_s: Any) -> None:
        assert copy == _COPY
        assert left_s() == 600  # the pass's own time left, all of it for the one org
        forgotten.append((org, {t: dict(rows) for t, rows in chs.rows.items()}))

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget_org", forget_org)
    await _passes(store, 0, 4200)
    assert forgotten == [] and store.records["acme"].step == "delete"
    chs.still_running = set()
    await _passes(store, 4300)
    assert forgotten == [("acme", {"loom.memory": {}, "loom.chunks": {}})]
    assert store.records["acme"].step == "count"


@pytest.mark.parametrize(
    ("counting", "quick", "shares_s"),
    [
        (False, False, (300.0, 300.0)),
        (True, False, (200.0, 200.0)),
        (False, True, (300.0, 600.0)),
        (True, True, (200.0, 300.0)),
    ],
)
async def test_each_org_leaves_the_pre_copy_in_a_share_of_the_pass(
    job: tuple[_Store, _Tables],
    monkeypatch: pytest.MonkeyPatch,
    counting: bool,
    quick: bool,
    shares_s: tuple[float, float],
) -> None:
    """Fails when one org's removal from the pre-copy may take all the time a pass has left:
    an org of tens of millions of rows would hold every org after it, and every org at the
    count step, for each of the passes its removal takes. Fails too when an org's share is
    not taken from the time left when it starts, so the time an org that finished at once
    (`quick`) left goes to no other, or when a share does not end once its time is spent."""
    clock = [0.0]
    monkeypatch.setattr(org_delete, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    shares: list[tuple[str, float]] = []
    ended: list[float] = []

    async def marker() -> authority_copy.Marker:
        return _COPY

    async def forget_org(copy: authority_copy.Marker, org: str, left_s: Any) -> None:
        shares.append((org, left_s()))
        if quick and org == "acme":
            return  # removed at once
        clock[0] += left_s()  # the removal takes all of its share
        ended.append(left_s())  # an assert here would count as the removal failing
        raise authority_copy.OutOfTime(org)

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget_org", forget_org)
    records = [Deletion(org=o, stop_from=NOW, d_s=0.0, step="delete") for o in ("acme", "beta")]
    if counting:
        records.append(Deletion(org="gamma", stop_from=NOW, d_s=0.0, step="count"))
    await org_delete._delete(org_delete._Pass(records, 600, NOW))
    assert shares == [("acme", shares_s[0]), ("beta", shares_s[1])]
    assert ended and all(left <= 0 for left in ended)  # a share ends, the pass's time or not
    assert [r.step for r in records[:2]] == ["count" if quick else "delete", "delete"]


async def test_an_orgs_share_of_the_pass_is_a_statements_bound_at_least(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an org's share of the pass can be shorter than one Postgres statement's
    bound: with up to 1,000 orgs due, a share could be shorter than one batch of the
    removal, the share's statement_timeout would cancel that batch on every pass, and the
    org would never leave the pre-copy. Fails too when that floor gives an org more time
    than the pass has left."""
    clock = [0.0]
    monkeypatch.setattr(org_delete, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(settings, "pg_statement_timeout_ms", 400_000)
    shares: list[float] = []

    async def marker() -> authority_copy.Marker:
        return _COPY

    async def forget_org(copy: authority_copy.Marker, org: str, left_s: Any) -> None:
        shares.append(left_s())
        clock[0] += left_s()
        raise authority_copy.OutOfTime(org)

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget_org", forget_org)
    records = [Deletion(org=o, stop_from=NOW, d_s=0.0, step="delete") for o in ("acme", "beta")]
    await org_delete._delete(org_delete._Pass(records, 600, NOW))
    # The first takes the floor over its half; the second gets what is left, not the floor.
    assert shares == [400.0, 200.0]


@pytest.mark.parametrize(
    ("step", "failing"),
    [("delete", "marker"), ("delete", "copy"), ("count", "marker"), ("count", "copy")],
)
async def test_an_org_the_pre_copy_may_still_hold_is_not_closed_and_ends_stuck(
    job: tuple[_Store, _Tables],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    step: str,
    failing: str,
) -> None:
    """Fails when an org whose removal from the pre-copy, or whose count in it, failed (the
    marker unread, or LOOM_PG_DSN naming another Postgres) moves on and is closed while the
    copy may hold its rows, or is retried forever instead of stuck; or when its stuck line
    names the fix for the other failure."""
    store, chs = job
    store.states = {"acme": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1}
    reads = 0

    async def marker() -> authority_copy.Marker:
        nonlocal reads
        reads += 1  # the delete step reads it first, then each count
        if failing == "marker" and (step == "delete" or reads > 1):
            raise RuntimeError("the marker could not be read")
        return _COPY

    async def forget_org(copy: authority_copy.Marker, org: str, left_s: Any) -> None:
        if step == "delete":
            raise RuntimeError("LOOM_PG_DSN does not name the pre-copy")

    async def org_residue(copy: authority_copy.Marker, org: str, left_s: Any) -> dict[str, int]:
        raise RuntimeError("LOOM_PG_DSN does not name the pre-copy")

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget_org", forget_org)
    monkeypatch.setattr(authority_copy, "org_residue", org_residue)
    first = [0, 4200] if step == "delete" else [0, 4200, 4300]
    await _passes(store, *first)
    assert (store.records["acme"].step, store.records["acme"].rounds) == (step, 1)
    await _passes(store, first[-1] + 100, first[-1] + 200)
    record = store.records["acme"]
    assert record.step == "stuck" and record.rounds == 3
    assert record.cursor == {"failed": "RuntimeError"}
    # The warning names the failure, and the stuck line what to fix before running it again:
    # an unread marker is a ClickHouse read, whether or not a pre-copy ever ran.
    if failing == "marker":
        why = "reading the `loom authority migrate` marker failed: the marker could not be read"
        fix = "fix the failing read of loom.authority_copy first"
    else:
        doing = "removing org 'acme' from" if step == "delete" else "counting org 'acme' in"
        why = f"{doing} the pre-copy failed: LOOM_PG_DSN does not"
        fix = (
            "fix what keeps this worker from the `loom authority migrate` pre-copy first "
            "(most often LOOM_PG_DSN unset or naming another Postgres, or an unfinished "
            "`--abort`), then `loom org erase` runs it again"
        )
    assert why in caplog.text
    assert f"is stuck after 3 rounds (RuntimeError); {fix}" in caplog.text
    assert store.closed == []


_LATER = {
    "out of time": "its time in this pass ran out",
    "sessions busy": "every long Postgres session of this process is in use",
}


@pytest.mark.parametrize("held", ["out of time", "sessions busy"])
async def test_an_org_the_pass_could_not_remove_from_the_pre_copy_goes_on_with_no_round(
    job: tuple[_Store, _Tables],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    held: str,
) -> None:
    """Fails when an org whose removal from the pre-copy ran out of the pass's time, or
    found every long Postgres session of the process in use, moves on to its count, counts a
    round for it, or is written again unchanged: a large org, or a busy process, would end
    stuck, and every org a pass had no time for would be rewritten in its deadline's margin.
    Fails too when no line says so: with no round counted, it is the only sign of an org
    that keeps waiting."""
    caplog.set_level(logging.INFO, logger=org_delete.log.name)
    store, chs = job
    store.states = {"acme": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1}
    held_back = [True, True, False]

    async def marker() -> authority_copy.Marker:
        return _COPY

    async def forget_org(copy: authority_copy.Marker, org: str, left_s: Any) -> None:
        if held_back.pop(0):
            if held == "out of time":
                raise authority_copy.OutOfTime(org)
            raise pg.PgSessionBusyError("every long Postgres session of this process is open")

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget_org", forget_org)
    await _passes(store, 0, 4200)
    assert (store.records["acme"].step, store.records["acme"].rounds) == ("delete", 0)
    line = f"the pre-copy removal of org 'acme' waits for a later pass: {_LATER[held]}"
    assert [r.levelno for r in caplog.records if line in r.getMessage()] == [logging.INFO]
    saved = len(store.saved)
    await _passes(store, 4300)
    assert len(store.saved) == saved
    assert (store.records["acme"].step, store.records["acme"].rounds) == ("delete", 0)
    await _passes(store, 4400)
    assert (store.records["acme"].step, store.records["acme"].rounds) == ("count", 0)


@pytest.mark.parametrize("step", ["forget_org", "org_residue"])
async def test_a_pass_cut_short_keeps_the_orgs_it_finished(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    """Fails when the org deletion saves its records only once a whole batch is through: a
    pass cut short at its deadline in one org's removal from the pre-copy, or in its count
    there, would lose every org it had finished before it."""
    store, chs = job
    store.states = {"acme": "deleting", "beta": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1, "beta": 1}

    async def marker() -> authority_copy.Marker:
        return _COPY

    async def forget_org(copy: authority_copy.Marker, org: str, left_s: Any) -> None:
        if step == "forget_org" and org == "beta":
            raise asyncio.CancelledError

    async def org_residue(copy: authority_copy.Marker, org: str, left_s: Any) -> dict[str, int]:
        if step == "org_residue" and org == "beta":
            raise asyncio.CancelledError
        return {}

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget_org", forget_org)
    monkeypatch.setattr(authority_copy, "org_residue", org_residue)
    await _passes(store, 0)
    if step == "org_residue":
        await _passes(store, 4200)
    with pytest.raises(asyncio.CancelledError):
        await _passes(store, 4200 if step == "forget_org" else 4300)
    finished, cut = ("count", "delete") if step == "forget_org" else ("close", "count")
    assert (store.records["acme"].step, store.records["beta"].step) == (finished, cut)


async def test_rows_the_pre_copy_still_holds_at_the_count_send_the_org_back(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the count leaves the pre-copy out: a pass that read a replica the delete
    had not reached yet may have copied the org's refusals back after their removal, and the
    org would be closed with the copy holding them. Fails too when the count waits on the
    org's lock by a clock other than the pass's own."""
    store, chs = job
    # Two orgs, so an org's share of the pass (300 s) is not the pass's time (600 s).
    store.states = {"acme": "deleting", "beta": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1, "beta": 1}
    residue = {"acme": [{"copy:loom.memory_refusals": 2}, {}], "beta": [{}]}
    forgotten: list[str] = []
    clock = [0.0]
    monkeypatch.setattr(org_delete, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    left: list[tuple[float, float]] = []

    async def marker() -> authority_copy.Marker:
        return _COPY

    async def forget_org(copy: authority_copy.Marker, org: str, left_s: Any) -> None:
        forgotten.append(org)

    async def org_residue(copy: authority_copy.Marker, org: str, left_s: Any) -> dict[str, int]:
        assert copy == _COPY
        before = left_s()
        clock[0] += 100  # the count's lock wait
        left.append((before, left_s()))
        clock[0] -= 100  # so the next org's count in this pass starts where this one did
        return residue[org].pop(0)

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget_org", forget_org)
    monkeypatch.setattr(authority_copy, "org_residue", org_residue)
    await _passes(store, 0, 4200, 4300)
    record = store.records["acme"]
    assert (record.step, record.rounds) == ("erase", 1)
    assert store.closed == ["beta"]
    await _passes(store, 4400, 4500)
    assert forgotten == ["acme", "beta", "acme"]  # acme removed again before its next count
    assert store.records["acme"].step == "done" and store.closed == ["beta", "acme"]
    # The pass's own time left, not an org's share of it (300 s), read live: what the
    # count's wait spent is gone from the statements after it.
    assert left and set(left) == {(600.0, 500.0)}


@pytest.mark.parametrize("failing", ["failed", "out of time", "sessions busy"])
async def test_an_org_the_count_cannot_read_in_the_pre_copy_holds_no_other_org(
    job: tuple[_Store, _Tables],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    failing: str,
) -> None:
    """Fails when an org whose rows in the pre-copy could not be counted stops the count of
    the others, which then never close, or is closed itself; when such a failure counts no
    round, so a Postgres that stays unreachable never leaves the org stuck; or when the
    pass's time running out, or every long Postgres session of the process in use, counts
    one, writes the org again unchanged, or logs no line saying so."""
    caplog.set_level(logging.INFO, logger=org_delete.log.name)
    store, chs = job
    store.states = {"acme": "deleting", "beta": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1, "beta": 1}

    async def marker() -> authority_copy.Marker:
        return _COPY

    async def forget_org(copy: authority_copy.Marker, org: str, left_s: Any) -> None:
        return None

    async def org_residue(copy: authority_copy.Marker, org: str, left_s: Any) -> dict[str, int]:
        if org != "acme":
            return {}
        if failing == "failed":
            raise RuntimeError("the pre-copy's Postgres is unreachable")
        if failing == "sessions busy":
            raise pg.PgSessionBusyError("every long Postgres session of this process is open")
        raise authority_copy.OutOfTime(org)

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget_org", forget_org)
    monkeypatch.setattr(authority_copy, "org_residue", org_residue)
    await _passes(store, 0, 4200, 4300)
    assert store.records["beta"].step == "done" and store.closed == ["beta"]
    record = store.records["acme"]
    assert (record.step, record.rounds) == ("count", 1 if failing == "failed" else 0)
    # Written again only when its round was counted.
    assert store.saved.count(("acme", "count")) == (2 if failing == "failed" else 1)
    unreachable = "counting org 'acme' in the pre-copy failed: the pre-copy's Postgres"
    assert (unreachable in caplog.text) == (failing == "failed")
    if failing != "failed":
        line = f"the pre-copy count of org 'acme' waits for a later pass: {_LATER[failing]}"
        assert [r.levelno for r in caplog.records if line in r.getMessage()] == [logging.INFO]


async def test_a_count_that_cannot_read_the_marker_counts_a_round_for_each_org_logged_once(
    job: tuple[_Store, _Tables],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Fails when an unread marker at the count fails the pass, closing no org and counting
    no round, so the orgs never end stuck; when it closes an org the pre-copy may still
    hold; or when it logs a line for each org of the batch."""
    store, chs = job
    store.states = {"acme": "deleting", "beta": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1, "beta": 1}
    reads = iter([_COPY, None])

    async def marker() -> authority_copy.Marker:
        if (copy := next(reads)) is None:
            raise RuntimeError("the marker could not be read")
        return copy

    async def forget_org(copy: authority_copy.Marker, org: str, left_s: Any) -> None:
        return None

    monkeypatch.setattr(authority_copy, "marker", marker)
    monkeypatch.setattr(authority_copy, "forget_org", forget_org)
    await _passes(store, 0, 4200, 4300)
    assert [(r.step, r.rounds) for r in store.records.values()] == [("count", 1)] * 2
    assert caplog.text.count("reading the `loom authority migrate` marker failed") == 1
    assert store.closed == []


async def test_a_failed_delete_counts_as_a_round_until_the_org_is_stuck(
    job: tuple[_Store, _Tables], caplog: pytest.LogCaptureFixture
) -> None:
    store, chs = job
    store.states = {"acme": "deleting"}
    chs.rows["loom.chunks"] = {"acme": 1}
    chs.failing = {"loom.chunks"}
    await _passes(store, 0, 4200, 4300)
    assert store.records["acme"].step == "delete"
    with caplog.at_level("ERROR", logger=org_delete.log.name):
        await _passes(store, 4400)
    record = store.records["acme"]
    assert record.step == "stuck" and record.rounds == 3
    assert "loom.chunks keeps failing: Code: 241" in record.cursor["failed"]
    assert "clear that delete first" in caplog.text  # erase alone would go stuck again
    assert chs.deletes == [("loom.chunks", ["acme"])]  # later passes found it failing


async def test_on_a_cell_the_erase_waits_for_a_pending_audit_row_but_not_a_parked_one(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(org_delete.org_admins, "local", lambda: False)
    pending = {"acme": 1}

    async def _pending(org: str) -> int:
        return pending.get(org, 0)

    monkeypatch.setattr(org_scope, "outbox_pending", _pending)
    record = Deletion(org="acme", stop_from=NOW, d_s=0.0, step="erase")
    assert not await org_delete._erase_one(record) and record.step == "erase"
    pending.clear()  # only a parked row is left
    assert await org_delete._erase_one(record) and record.step == "delete"


async def test_on_a_cell_an_org_holding_a_parked_audit_row_ends_stuck(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A row parked after its attempts never publishes: the count names it, round after
    round, until the org is stuck."""
    store, _ = job
    store.states = {"acme": "deleting"}
    monkeypatch.setattr(org_delete.org_admins, "local", lambda: False)
    monkeypatch.setattr(org_delete, "serves", lambda: True)

    async def _batches(work: Any) -> None:
        for record in work.due("pg"):
            record.step = "erase"  # the batch tables hold nothing of the org

    async def _publish(work: Any) -> None:
        return None

    async def _pending(org: str) -> int:
        return 0

    async def _counts(org: str) -> dict[str, int]:
        return {"pg:loom.audit_outbox": 1}

    monkeypatch.setattr(org_delete, "_pg_batches", _batches)
    monkeypatch.setattr(org_delete, "_publish", _publish)
    monkeypatch.setattr(org_scope, "outbox_pending", _pending)
    monkeypatch.setattr(org_scope, "pg_counts", _counts)
    await _passes(store, 0, *(4200 + n * 100 for n in range(8)))
    record = store.records["acme"]
    assert record.step == "stuck" and record.rounds == 3
    assert record.cursor == {"left": {"pg:loom.audit_outbox": 1}}
    assert store.closed == []


class _Accounts:
    """The org's source worker accounts, each pass's revocation answering in turn: rows its
    workers confirmed and deleted, then whether one is left unconfirmed."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *answers: tuple[int, bool]) -> None:
        self.answers = list(answers)
        self.walked: list[str] = []
        monkeypatch.setattr(org_delete.org_admins, "local", lambda: False)
        monkeypatch.setattr(org_delete, "revoke_for_org", self.revoke)
        monkeypatch.setattr(org_scope, "delete_pg_batch", self.batch)
        monkeypatch.setattr(org_delete.pg, "transaction", self.transaction)

    async def revoke(self, org: str, *, wait_s: float) -> int:
        assert wait_s > 0
        deleted, pending = self.answers.pop(0)
        if pending:
            kind = CleanupProgressed if deleted else CleanupIncomplete
            raise kind("worker-credential cleanup is incomplete; retry", retry_after_s=1)
        return deleted

    async def batch(
        self, conn: Any, org: str, batch: org_scope.Batch, after: Any, limit: int
    ) -> tuple[int, None, None]:
        self.walked.append(batch.table)
        return 0, None, None

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        yield None


async def _pg_pass(record: Deletion) -> None:
    await org_delete._pg_batches(org_delete._Pass([record], 60, NOW))


async def test_on_a_cell_the_batches_start_once_every_workers_token_is_deleted(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An account row is the only record of where its token is: no batch runs while one is
    unconfirmed. A pass that deleted rows counts no round; one that deleted none does."""
    accounts = _Accounts(monkeypatch, (2, True), (0, True), (1, False))
    record = Deletion(org="acme", stop_from=NOW, d_s=0.0, step="pg")
    await _pg_pass(record)
    assert (record.step, record.rounds, accounts.walked) == ("pg", 0, [])
    await _pg_pass(record)
    assert (record.step, record.rounds, record.cursor, accounts.walked) == ("pg", 1, None, [])
    await _pg_pass(record)
    assert (record.step, record.rounds) == ("erase", 1)
    # The accounts no worker could be asked about go with their batch.
    assert accounts.walked == [b.table for b in org_scope.PG_ORG_BATCHES]


async def test_on_a_cell_a_worker_that_never_confirms_leaves_the_org_stuck(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    accounts = _Accounts(monkeypatch, *[(0, True)] * 3)
    record = Deletion(org="acme", stop_from=NOW, d_s=0.0, step="pg")
    with caplog.at_level("ERROR", logger=org_delete.log.name):
        for _ in range(3):
            await _pg_pass(record)
    assert (record.step, record.rounds, accounts.walked) == ("stuck", 3, [])
    assert "has not confirmed" in record.cursor["failed"]
    assert "org 'acme' is stuck after 3 rounds" in caplog.text
    await _pg_pass(record)  # a stuck org is not asked again
    assert not accounts.answers and record.step == "stuck"


async def test_on_a_cell_a_busy_pool_while_revoking_counts_no_round(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    _Accounts(monkeypatch)

    async def _busy(org: str, *, wait_s: float) -> int:
        raise org_delete.pg.PgPoolBusyError("every pooled Postgres connection is in use")

    monkeypatch.setattr(org_delete, "revoke_for_org", _busy)
    record = Deletion(org="acme", stop_from=NOW, d_s=0.0, step="pg")
    with pytest.raises(org_delete.pg.PgPoolBusyError):
        await _pg_pass(record)
    assert (record.step, record.rounds) == ("pg", 0)


async def test_on_a_cell_a_worker_that_never_answers_counts_no_round_for_another_org(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two orgs in a 45 s pass ask their workers for REVOKE_WAIT_S, the least an org asks
    for, and an org reached with less than that left in the pass waits for the next pass
    with no round counted."""
    _Accounts(monkeypatch)
    clock = [0.0]
    asked: list[tuple[str, float]] = []

    async def _revoke(org: str, *, wait_s: float) -> int:
        asked.append((org, wait_s))
        if org == "beta" and wait_s >= 0.5:
            clock[0] += 0.5  # beta's worker answers in half a second
            return 0
        # acme's worker answers `overloaded` until just before the window ends, and beta's
        # answer comes too late for a shorter window
        clock[0] += max(wait_s - 0.2, 0.0)
        raise CleanupIncomplete("worker-credential cleanup is incomplete; retry", retry_after_s=1)

    monkeypatch.setattr(org_delete, "revoke_for_org", _revoke)
    monkeypatch.setattr(org_delete, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    acme, beta = (Deletion(org=o, stop_from=NOW, d_s=0.0, step="pg") for o in ("acme", "beta"))
    for _ in range(3):
        await org_delete._pg_batches(org_delete._Pass([acme, beta], 45, NOW))
    assert (acme.step, acme.rounds, beta.step, beta.rounds) == ("stuck", 3, "pg", 0)
    await org_delete._pg_batches(org_delete._Pass([acme, beta], 45, NOW))
    assert (beta.step, beta.rounds) == ("erase", 0)
    # Alone in the last pass, beta asks for all of it.
    assert asked == [("acme", org_delete.REVOKE_WAIT_S)] * 3 + [("beta", 45)]


async def test_on_a_cell_the_orgs_share_the_pass_for_their_workers(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each org at the step asks its workers for an even share of what is left of the pass:
    a lone org takes the whole pass, and time an org's workers did not need goes to the orgs
    after it and to the erase step acme reached."""
    _Accounts(monkeypatch)
    clock = [0.0]
    asked: list[tuple[str, float]] = []

    async def _revoke(org: str, *, wait_s: float) -> int:
        asked.append((org, wait_s))
        if org == "acme":
            clock[0] += 10.0  # acme's workers confirm every account in 10 s
            return 0
        # the others' workers confirm accounts until the window ends, and leave more
        clock[0] += wait_s
        raise CleanupProgressed("worker-credential cleanup is incomplete; retry", retry_after_s=1)

    monkeypatch.setattr(org_delete, "revoke_for_org", _revoke)
    monkeypatch.setattr(org_delete, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    acme, beta, gamma = (
        Deletion(org=o, stop_from=NOW, d_s=0.0, step="pg") for o in ("acme", "beta", "gamma")
    )
    await org_delete._pg_batches(org_delete._Pass([acme, beta, gamma], 300, NOW))
    assert asked == [
        ("acme", 100),
        ("beta", pytest.approx(290 / 3)),
        ("gamma", pytest.approx(290 / 3)),
    ]
    assert [(r.step, r.rounds) for r in (acme, beta, gamma)] == [
        ("erase", 0),
        ("pg", 0),
        ("pg", 0),
    ]
    asked.clear()
    await org_delete._pg_batches(org_delete._Pass([beta], 300, NOW))
    assert asked == [("beta", 300)]


class _Workers:
    """The orgs' source workers in a `run` pass on a cell: an org in `fast` has its workers
    confirm every account in a second, and any other org's take all the time they are given
    and leave more."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *fast: str) -> None:
        from server.memory.app import pg_delivery

        self.accounts = _Accounts(monkeypatch)
        self.fast = fast
        self.clock = 0.0
        self.asked: list[tuple[str, float]] = []
        monkeypatch.setattr(org_delete, "serves", lambda: True)
        monkeypatch.setattr(org_delete, "revoke_for_org", self.revoke)
        monkeypatch.setattr(org_delete, "time", SimpleNamespace(monotonic=lambda: self.clock))
        monkeypatch.setattr(pg_delivery, "publish_audit_outbox", self.none)
        monkeypatch.setattr(org_scope, "outbox_pending", self.none)

    async def revoke(self, org: str, *, wait_s: float) -> int:
        self.asked.append((org, wait_s))
        if org in self.fast:
            self.clock += 1.0
            return 0
        self.clock += wait_s
        raise CleanupProgressed("worker-credential cleanup is incomplete; retry", retry_after_s=1)

    async def none(self, *_a: Any, **_k: Any) -> int:
        return 0


async def test_on_a_cell_a_slow_worker_leaves_the_other_steps_of_the_pass_their_share(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An org whose workers take all the time they are given asks for one share of the
    pass, and the orgs mid-batch and at the erase step share the rest: in the same pass
    beta walks its batches, and beta and gamma reach their delete."""
    store, chs = job
    workers = _Workers(monkeypatch)
    store.states = dict.fromkeys(("acme", "beta", "gamma"), "deleting")
    mid_batch = {"table": 1, "after": None}
    store.records = {
        "acme": Deletion(org="acme", stop_from=NOW, d_s=0.0, step="pg"),
        "beta": Deletion(org="beta", stop_from=NOW, d_s=0.0, step="pg", cursor=mid_batch),
        "gamma": Deletion(org="gamma", stop_from=NOW, d_s=0.0, step="erase"),
    }
    chs.rows["loom.memory"] = {"beta": 1, "gamma": 1}
    await org_delete.run(600)
    # a share each for acme, beta and the steps after
    assert workers.asked == [("acme", 200)]
    assert workers.accounts.walked == [b.table for b in org_scope.PG_ORG_BATCHES[1:]]
    assert chs.deletes == [("loom.memory", ["beta", "gamma"])]
    steps = [(r.org, r.step, r.rounds) for r in store.records.values()]
    assert steps == [("acme", "pg", 0), ("beta", "count", 0), ("gamma", "count", 0)]


async def test_on_a_cell_an_org_that_finishes_its_batches_keeps_a_share_for_its_delete(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    """acme's workers confirm at once and acme reaches the erase step in the pass, so beta's
    slow workers are asked for half of what is left, and acme's delete runs in the same
    pass."""
    store, chs = job
    workers = _Workers(monkeypatch, "acme")
    store.states = dict.fromkeys(("acme", "beta"), "deleting")
    store.records = {
        o: Deletion(org=o, stop_from=NOW, d_s=0.0, step="pg") for o in ("acme", "beta")
    }
    chs.rows["loom.memory"] = {"acme": 1}
    await org_delete.run(600)
    assert workers.asked == [("acme", 300), ("beta", 299.5)]
    assert chs.deletes == [("loom.memory", ["acme"])]
    steps = [(r.org, r.step, r.rounds) for r in store.records.values()]
    assert steps == [("acme", "count", 0), ("beta", "pg", 0)]


async def test_one_orgs_failed_erase_stops_no_other_org(
    job: tuple[_Store, _Tables], monkeypatch: pytest.MonkeyPatch
) -> None:
    store, chs = job
    store.states = {"acme": "deleting", "beta": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1, "beta": 1}

    async def _drop(org: str, _scope: str) -> None:
        if org == "acme":
            raise RuntimeError("the transfer table is away")

    monkeypatch.setattr(org_delete, "drop_instance_transfers", _drop)
    await _passes(store, 0, 4200)
    assert chs.deletes == [("loom.memory", ["beta"])]
    assert (store.records["acme"].step, store.records["acme"].rounds) == ("erase", 1)
    await _passes(store, 4300, 4400)
    acme = store.records["acme"]
    assert acme.step == "stuck" and acme.cursor["failed"] == "RuntimeError"
    assert store.records["beta"].step == "done"


async def test_an_org_made_active_again_cancels_its_deletion_and_a_new_one_waits_again(
    job: tuple[_Store, _Tables],
) -> None:
    store, chs = job
    store.states = {"acme": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1}
    await _passes(store, 0)
    # A build before this one reactivated it after a rollback.
    store.states = {"acme": "active"}
    await _passes(store, 4200, 4300)
    assert not chs.deletes and store.records["acme"].step == "cancelled"
    assert store.saved.count(("acme", "cancelled")) == 1
    # Deleted again: a new record, whose stop wait counts from now.
    store.states = {"acme": "deleting"}
    await _passes(store, 5000)
    assert store.records["acme"].step == "wait"
    await _passes(store, 9199)
    assert not chs.deletes
    await _passes(store, 9200)
    assert chs.deletes == [("loom.memory", ["acme"])]


async def test_one_delete_a_table_names_every_org_due_up_to_a_thousand(
    job: tuple[_Store, _Tables],
) -> None:
    store, chs = job
    orgs = [f"o{n:04d}" for n in range(1200)]
    store.states = dict.fromkeys(orgs, "deleting")
    chs.rows["loom.memory"] = dict.fromkeys(orgs, 1)
    await _passes(store, 0, 4200)
    assert len(chs.deletes) == 1 and chs.deletes[0][1] == orgs[:1000]
    await _passes(store, 4300)
    assert len(chs.deletes) == 2 and chs.deletes[1][1] == orgs[1000:]


async def test_no_delete_is_issued_while_the_tables_last_one_runs(
    job: tuple[_Store, _Tables],
) -> None:
    store, chs = job
    store.states = {"acme": "deleting"}
    chs.rows["loom.memory"] = {"acme": 1}
    chs.running = {"loom.memory"}
    await _passes(store, 0, 4200, 4300)
    assert not chs.deletes and store.records["acme"].step == "delete"
    chs.running = set()
    await _passes(store, 4400)
    assert chs.deletes == [("loom.memory", ["acme"])]


async def test_the_job_writes_no_erasure_request_or_ledger_row() -> None:
    """The build before this one reads those; it could not judge an org's deletion."""
    import inspect

    from server.erasure.app import org_delete as job_module

    for module in (job_module, org_deletions, org_scope):
        source = inspect.getsource(module)
        assert "erasure_requests (" not in source and "erasure_ledger (" not in source


async def test_where_no_org_is_deleted_a_pass_reads_its_record_only(
    job: tuple[_Store, _Tables],
) -> None:
    store, chs = job
    assert await org_delete.run(600) == {"orgs": 0}
    assert not chs.deletes and not store.saved


@pytest.mark.parametrize("case", ["auth_off", "postgres_no_router"])
async def test_a_deployment_with_no_directory_runs_no_deletion(
    local: _Reads, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    if case == "auth_off":
        monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    else:
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", "postgresql:///loom")
    assert not org_delete.serves()
    assert await org_delete.run(600) == {"orgs": 0}


async def test_the_stop_bound_is_the_largest_deadline_of_the_enabled_workers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.workers import registry, status_store

    monkeypatch.setattr(registry, "enabled_worker_names", lambda: ["a", "b"])
    monkeypatch.setattr(registry, "pass_deadline_seconds", {"a": 900.0, "b": 60.0}.__getitem__)

    async def _rows(**_k: Any) -> list[dict[str, Any]]:
        # b's last pass ran under a higher deadline; c is disabled.
        return [{"worker": "b", "deadline_s": 1800.0}, {"worker": "c", "deadline_s": 99999.0}]

    monkeypatch.setattr(status_store, "latest_rows", _rows)
    assert await org_delete.stop_bound_s() == 1800.0


def test_the_job_runs_hourly_and_never_more_often_than_every_ten_minutes() -> None:
    from pydantic import ValidationError

    from server.settings.catalog import ErasureSettings

    assert ErasureSettings().org_delete_interval_seconds == 3600
    with pytest.raises(ValidationError):
        ErasureSettings.model_validate({"org_delete_interval_seconds": 599})


async def test_loom_org_erase_refuses_an_org_that_is_not_deleted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _state(org: str) -> str:
        return {"acme": "suspended", "gone": "deleted"}[org]

    reopened: list[tuple[str, str]] = []

    async def _reopen(org: str, step: str) -> bool:
        reopened.append((org, step))
        return True

    monkeypatch.setattr(org_deletions, "org_state", _state)
    monkeypatch.setattr(org_deletions, "reopen", _reopen)
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "pg_dsn", "postgresql:///loom")
    with pytest.raises(ValueError, match="suspended"):
        await org_delete.reopen("acme")
    assert "runs again" in await org_delete.reopen("gone")
    assert reopened == [("gone", "pg")]


async def test_a_carried_deletion_goes_only_to_a_router_that_answers_deleting_at(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.identity.workers import org_directory_sync

    sent: list[dict[str, Any]] = []

    async def _ask(what: str, method: str, path: str, **kw: Any) -> dict[str, Any]:
        sent.append(kw["json"])
        return {}

    monkeypatch.setattr(org_directory_sync, "ask", _ask)
    mine = {"org": "acme", "version": 4, "state": "deleted"}
    await org_directory_sync._carry(mine, {"org": "acme", "suspended_at": None})
    await org_directory_sync._carry(
        mine, {"org": "acme", "suspended_at": None, "deleting_at": None}
    )
    assert sent == [{"org": "acme", "version": 4}, mine]


# -- what a deleted org's clients still send -------------------------------------------------


def _request(org: str) -> Any:
    from server.observability import events

    return events.AgentEvent(
        ts=NOW,
        org=org,
        namespace="ns",
        agent="a",
        user_id="u",
        session_id="-",
        operation="memory.get",
        request_id="r",
        latency_ms=0,
        success=False,
        kind="request",
    )


async def test_with_no_router_a_deleted_orgs_refused_calls_leave_no_row_keyed_by_it(
    local: _Reads,
) -> None:
    from server.core.errors import OrgSuspendedError
    from server.observability.events import for_this_cell

    local.states = {"acme": "deleting", "gone": "deleted", "held": "suspended"}
    for org in ("acme", "gone", "held"):
        with pytest.raises(OrgSuspendedError):
            await tenancy.ensure_held(org, principal(Role.WRITER, org=org))
    # Rows of a deleting org would be found by its deletion's count, round after round.
    assert [for_this_cell(_request(o)).org for o in ("acme", "gone")] == ["-", "-"]
    assert for_this_cell(_request("acme")).user_id == "-"
    assert [for_this_cell(_request(o)).org for o in ("held", "other")] == ["held", "other"]


async def test_with_no_router_a_deleted_orgs_items_are_refused(local: _Reads) -> None:
    local.states = {"acme": "deleting", "gone": "deleted", "held": "suspended"}
    # A deleted org stays out of the picks' list, and every item of it is refused.
    refused = await org_registry.work_refused()
    assert refused == ["acme", "held"]
    assert not org_registry.takes_work("gone", refused)
    assert org_registry.takes_work("other", refused)


def test_on_a_cell_a_deleted_orgs_refused_calls_leave_no_row_keyed_by_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "_held", {"acme", "gone", "kept"})
    org_registry._reset_for_tests()
    try:
        found = org_registry.RegistryRead(
            {"acme": "deleting", "kept": "active"}, frozenset(), 0, [], True
        )
        org_registry.apply(found)
        # A deleted org has left the map, which a required registry refuses.
        assert not tenancy.attributable("acme") and not tenancy.attributable("gone")
        assert tenancy.attributable("kept")
    finally:
        org_registry._reset_for_tests()


async def test_a_restore_loads_the_org_feed_to_its_end_or_says_it_did_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.cli import cell_restore
    from server.identity.workers import org_directory_sync

    reads: list[tuple[int, bool]] = []

    async def _read(cell: str) -> tuple[int, bool]:
        return reads.pop(0)

    monkeypatch.setattr(org_directory_sync, "read_feed", _read)
    monkeypatch.setattr(settings, "cell_router_token", "lcr_x")
    # A round that applied no row but did not reach the end reads on.
    reads[:] = [(5, False), (0, False), (0, True)]
    assert await cell_restore._load_orgs("eu-1") and not reads
    monkeypatch.setattr(cell_restore, "_LOAD_ROUNDS", 2)
    reads[:] = [(0, False), (0, False)]
    assert not await cell_restore._load_orgs("eu-1")

    async def _away(cell: str) -> tuple[int, bool]:
        raise RuntimeError("the router is away")

    monkeypatch.setattr(org_directory_sync, "read_feed", _away)
    assert not await cell_restore._load_orgs("eu-1")
    monkeypatch.setattr(settings, "cell_router_token", "")
    assert not await cell_restore._load_orgs("eu-1")
