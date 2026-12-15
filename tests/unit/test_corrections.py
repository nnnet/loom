"""Corrections: the id, the reference rules, the fleet gate, opening and resuming, who
reads and lists them, cancelling one, recording a stage and closing with a result, with
the store, the leases and the reference reads replaced."""

from __future__ import annotations

import ast
import asyncio
import json
import re
import typing
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError as PydanticValidationError

from server.auth.jwt import AuthInfo
from server.core.cursors import encode_bound_cursor
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    ErasureRunningError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.hashing import served_content_sha256
from server.identity.domain.read_scope import honours_read_scope
from server.knowledge.api.models_corrections import (
    CorrectionCostSourceWire,
    CorrectionResultWire,
    KnowledgeCorrectionsCancelInput,
    KnowledgeCorrectionsCheckpointInput,
    KnowledgeCorrectionsCloseInput,
    KnowledgeCorrectionsGetInput,
    KnowledgeCorrectionsListInput,
    KnowledgeCorrectionsOpenInput,
)
from server.knowledge.app import corrections as corrections_app
from server.knowledge.app import record_writes, report_refs
from server.knowledge.app.report_refs import Inspected, RefRead
from server.knowledge.domain import corrections as rules
from server.knowledge.store import corrections as corrections_store
from server.memory.app.provenance import acting_actor
from server.memory.domain.provenance import CURATOR_ACTOR
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from tests.unit.memory_rows import CONTENT_KEY, sealed
from tests.unit.single_user import NOT_LOCAL, NOT_THE_USER, from_peer, serve
from tests.unit.test_knowledge_reports import _Fleet

ORG, NS = "o", "ns"
MEMORY = f"memory:{uuid.UUID(int=7)}"
ROOT = Path(__file__).resolve().parents[2]
MOVED = ("_require_rollout", "_stamped", "_person", "_maintainer", "_claim", "_fenced_insert")
_EVERY_REPLICA = corrections_app.every_replica_stores_corrections


class _Store:
    """loom.corrections as its latest versions, and what each reference reads as."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.inserts: list[dict[str, Any]] = []
        self.fences: list[list[str]] = []
        self.claims: list[str] = []
        # A reference nobody reads, and one only an admin reads.
        self.missing: set[str] = set()
        self.admin_only: set[str] = set()
        self.reads: list[list[str]] = []
        self.listings: list[dict[str, Any]] = []
        # What each reference's revision reads as now; 3, the revision a read stores, unless set.
        self.revisions: dict[str, int] = {}
        self.inspections: list[list[str]] = []

    async def latest(self, org: str, namespace: str, correction_id: str, **_: Any) -> Any:
        row = self.rows.get(correction_id)
        return dict(row) if row else None

    async def newest_attempt(self, org: str, namespace: str, low: str, high: str, **_: Any) -> Any:
        ids = sorted(i for i in self.rows if low <= i < high)
        return dict(self.rows[ids[-1]]) if ids else None

    async def insert_version(self, row: dict[str, Any], **_: Any) -> None:
        stored = {c: row[c] for c in corrections_store.COLUMNS}
        self.inserts.append(stored)
        self.rows[row["correction_id"]] = stored

    async def list_corrections(self, org: str, namespace: str, **asked: Any) -> Any:
        """Every stored row, newest id first, cut at the limit: the statement's filters
        are its own and run as SQL in test_corrections_list_sql.py."""
        self.listings.append(asked)
        rows = sorted(self.rows.values(), key=lambda r: r["correction_id"], reverse=True)
        return [{**r, "interrupted": False} for r in rows][: asked["limit"]]

    async def read_each(
        self, scope: dict[str, Any], refs: list[str], *, admin: bool, person: str | None
    ) -> list[RefRead | None]:
        self.reads.append(list(refs))
        return [
            None
            if ref in self.missing or (ref in self.admin_only and not admin)
            else RefRead(3, "a" * 64, "bob" if ref.startswith("report:") else "")
            for ref in refs
        ]

    def _unread(self, ref: str, admin: bool) -> bool:
        return ref in self.missing or (ref in self.admin_only and not admin)

    async def inspect_each(
        self, scope: dict[str, Any], refs: list[str], *, admin: bool, person: str | None
    ) -> list[Inspected]:
        self.inspections.append(list(refs))
        return [
            Inspected("unreadable", 0, "", "")
            if self._unread(ref, admin)
            else Inspected("read", 3, "a" * 64, "bob" if ref.startswith("report:") else "")
            for ref in refs
        ]

    async def revisions_now(
        self, scope: dict[str, Any], refs: list[str], *, admin: bool, person: str | None
    ) -> dict[str, int | None]:
        return {
            ref: None if self._unread(ref, admin) else self.revisions.get(ref, 3) for ref in refs
        }


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> _Store:
    s = _Store()
    for name in ("latest", "newest_attempt", "insert_version", "list_corrections"):
        monkeypatch.setattr(corrections_store, name, getattr(s, name))
    for name in ("read_each", "inspect_each", "revisions_now"):
        monkeypatch.setattr(report_refs, name, getattr(s, name))
    monkeypatch.setattr(
        corrections_app, "every_replica_stores_corrections", AsyncMock(return_value=True)
    )

    @asynccontextmanager
    async def holding(name: str, **_: Any) -> AsyncIterator[bool]:
        s.claims.append(name)
        yield True

    monkeypatch.setattr(record_writes.leases, "holding", holding)

    @asynccontextmanager
    async def fenced(names: list[str], **_: Any) -> AsyncIterator[Any]:
        s.fences.append(names)
        yield lambda _uncertain: None

    monkeypatch.setattr(record_writes.lease_writes, "fenced_many", fenced)

    async def same(org: str, subject: str) -> str:
        return subject

    monkeypatch.setattr(record_writes, "folded_person", same)

    async def no_grant(org: str, namespace: str, subject: str) -> None:
        """The namespace holds no grant row, so a token's claim decides its role."""

    monkeypatch.setattr("server.auth.authz.grant_role_for", no_grant)
    _erasure(monkeypatch, False)
    return s


def _erasure(monkeypatch: pytest.MonkeyPatch, running: bool) -> list[set[str] | None]:
    asked: list[set[str] | None] = []

    async def since(org: str, namespace: str, since_s: int, people: set[str] | None) -> bool:
        asked.append(people)
        return running

    monkeypatch.setattr("server.knowledge.app.gaps.erasure_since", since)
    return asked


def _as(
    monkeypatch: pytest.MonkeyPatch,
    subject: str | None,
    role: Role = Role.WRITER,
    *,
    service_account: bool = False,
) -> None:
    auth = (
        None
        if subject is None
        else AuthInfo(
            subject=subject,
            org=ORG,
            namespaces=(NS,),
            roles=(role,),
            is_service_account=service_account,
        )
    )
    monkeypatch.setattr("server.auth.context.current_auth", lambda: auth)


def _open(**kw: Any) -> Any:
    body = {"org": ORG, "namespace": NS, "inputs": ["report:r1", MEMORY], **kw}
    return asyncio.run(
        corrections_app.handle_knowledge_corrections_open(KnowledgeCorrectionsOpenInput(**body))
    )


def _get(correction_id: str) -> Any:
    return asyncio.run(
        corrections_app.handle_knowledge_corrections_get(
            KnowledgeCorrectionsGetInput(org=ORG, namespace=NS, correction_id=correction_id)
        )
    )


def test_the_id_is_the_same_for_the_same_opener_and_inputs_in_any_order() -> None:
    base = rules.base_id(ORG, NS, "human:alice", ["report:r1", MEMORY])
    assert base == rules.base_id(ORG, NS, "human:alice", [MEMORY, "report:r1"])
    assert base.startswith("cor-") and len(base) == 24
    others = {
        rules.base_id(ORG, NS, "human:bob", ["report:r1", MEMORY]),
        rules.base_id(ORG, "other", "human:alice", ["report:r1", MEMORY]),
        rules.base_id("p", NS, "human:alice", ["report:r1", MEMORY]),
        rules.base_id(ORG, NS, "human:alice", ["report:r1"]),
    }
    assert base not in others and len(others) == 4
    cid = rules.correction_id(base, 3)
    assert cid == f"{base}-03" and re.fullmatch(rules.ID_PATTERN, cid)
    low, high = rules.attempt_range(base)
    # Every attempt of the base, and no id of a base that only starts the same.
    assert all(low <= rules.correction_id(base, n) < high for n in (1, 20))
    assert not low <= f"{base}0-01" < high


def test_interrupted_is_computed_from_idle_time(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    at = datetime(2030, 1, 1, 12, 0, 0)
    assert not rules.interrupted("open", at, 60, at + timedelta(seconds=60))
    assert rules.interrupted("open", at, 60, at + timedelta(seconds=61))
    assert not rules.interrupted("closed", at, 60, at + timedelta(days=1))
    assert not rules.interrupted("cancelled", at, 60, at + timedelta(days=1))
    # Through the read: the clock moves and nothing is written.
    clock = [at]
    monkeypatch.setattr(corrections_app, "naive_utc_now", lambda: clock[0])
    _as(monkeypatch, "alice")
    cid = _open(limits={"max_idle_s": 120}).correction.correction_id
    assert not _get(cid).correction.interrupted
    clock[0] = at + timedelta(seconds=121)
    assert _get(cid).correction.interrupted
    assert len(store.inserts) == 1
    store.rows[cid]["state"] = "closed"
    assert not _get(cid).correction.interrupted


def test_the_report_record_still_writes_through_the_shared_helpers() -> None:
    tree = ast.parse((ROOT / "server/knowledge/app/reports.py").read_text(encoding="utf-8"))
    defined = {
        n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)
    }
    assert not defined & set(MOVED)
    shared = {name.lstrip("_") for name in MOVED}
    assert shared <= set(vars(record_writes))


def test_the_migration_constant_names_the_table_s_file() -> None:
    migrations = ROOT / "schemas" / "migrations"
    assert (migrations / f"{rules.CORRECTIONS_MIGRATION:03d}_corrections.sql").exists()


@pytest.mark.parametrize("deployment", [False, True])
def test_writes_wait_for_the_fleet(
    store: _Store, monkeypatch: pytest.MonkeyPatch, deployment: bool
) -> None:
    from server.core import ch, instances
    from server.settings import settings

    at = rules.CORRECTIONS_MIGRATION
    fleet = _Fleet(
        [
            {"deployment": int(deployment), "schema_version": at},
            {"deployment": int(not deployment), "schema_version": at - 1},
        ]
    )
    monkeypatch.setattr(settings, "deployment", deployment)
    monkeypatch.setattr(ch, "get_client", lambda: fleet)
    monkeypatch.setattr(instances, "live_rows", lambda: [{"schema_version": at}])
    monkeypatch.setattr(corrections_app, "every_replica_stores_corrections", _EVERY_REPLICA)
    _as(monkeypatch, "alice")
    with pytest.raises(OverloadedError) as refused:
        _open()
    assert refused.value.extra["retry_after_s"] == 30 and store.inserts == []
    # A replica of this deployment kind one migration behind holds the open too.
    fleet.rows[0]["schema_version"], fleet.rows[1]["schema_version"] = at - 1, at
    with pytest.raises(OverloadedError):
        _open()
    # No fleet view is no fleet.
    fleet.rows.clear()
    with pytest.raises(OverloadedError):
        _open()
    assert store.inserts == []
    fleet.rows.extend({"deployment": d, "schema_version": at} for d in (0, 1))
    assert _open().correction.state == "open"


@pytest.mark.parametrize(
    "inputs",
    [
        ["suite:s1"],
        ["report:r1", "report:r1"],
        [f"run:r{n}" for n in range(11)],
        ["memory:not-a-uuid"],
        ["memory:ABCDEF00-0000-4000-8000-000000000007"],
        ["report:" + "r" * 65],
        ["document:" + "d" * 513],
        ["run:"],
        ["no-kind"],
        [],
    ],
)
def test_a_reference_of_an_unknown_kind_or_form_is_refused(
    store: _Store, monkeypatch: pytest.MonkeyPatch, inputs: list[str]
) -> None:
    with pytest.raises(rules.CorrectionRefused):
        rules.check_inputs(inputs)
    _as(monkeypatch, "alice")
    with pytest.raises((ValidationError, PydanticValidationError)):
        _open(inputs=inputs)
    assert store.inserts == [] and store.reads == []


def test_each_kind_is_a_reference_and_a_document_keeps_its_address_whole() -> None:
    refs = [
        "report:r1",
        MEMORY,
        "document:https://example.com/a:b",
        "gap:g1",
        "run:r1",
        "reflection:r1",
    ]
    rules.check_inputs(refs)  # refuses none of the six kinds
    assert rules.split_ref(refs[2]) == ("document", "https://example.com/a:b")


def test_a_limit_out_of_range_is_refused() -> None:
    for limits in ({"max_stages": 21}, {"max_refs": 0}, {"max_usd": 1001}, {"max_idle_s": 59}):
        with pytest.raises(PydanticValidationError):
            KnowledgeCorrectionsOpenInput(org=ORG, namespace=NS, inputs=["run:r1"], limits=limits)


def test_open_stores_the_row_and_a_repeat_resumes_it(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    asked = _erasure(monkeypatch, False)
    out = _open(user_id="carol", run_id="-", limits={"max_usd": 2.5})
    first = out.correction
    assert not out.resumed and (first.version, first.attempt, first.state) == (1, 1, "open")
    row = store.rows[first.correction_id]
    assert (row["opened_by"], row["actor"], row["source_class"]) == (
        "human:alice",
        "human:alice",
        "asserted",
    )
    # The caller's person, the report's filer and the row's own user.
    assert row["people"] == ["alice", "bob", "carol"] and asked == [{"alice", "bob", "carol"}]
    assert row["report_ids"] == ["r1"] and row["run_id"] == ""
    assert json.loads(row["limits"]) == {"max_stages": 20, "max_refs": 50, "max_usd": 2.5}
    assert json.loads(row["inputs"]) == [
        {"ref": "report:r1", "kind": "report", "revision": 3, "sha256": "a" * 64},
        {"ref": MEMORY, "kind": "memory", "revision": 3, "sha256": "a" * 64},
    ]
    assert store.fences == [[rules.writer_lease_name(ORG)]]
    assert first.inputs[1].revision_text == "3" and first.limits.max_idle_s == 3600
    assert (first.actions, first.action_reasons) == (["cancel"], {"apply": "state"})
    # The repeat names the inputs in another order, other limits and a run: all ignored.
    again = _open(inputs=[MEMORY, "report:r1"], user_id="carol", run_id="r9", limits={})
    assert again.resumed and again.correction == first
    assert len(store.inserts) == 1 and len(store.reads) == 1
    assert store.claims[0] == store.claims[1] == rules.claim_name(ORG, NS, first.correction_id[:-3])


def test_a_finished_correction_is_followed_by_the_next_attempt_until_the_twentieth(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    first = _open().correction
    store.rows[first.correction_id]["state"] = "closed"
    store.rows[first.correction_id]["plan_state"] = "awaiting_review"
    # A plan that waits for review is still the opener's: the same attempt comes back.
    assert _open().resumed
    store.rows[first.correction_id]["plan_state"] = "applied"
    second = _open()
    assert not second.resumed and second.correction.attempt == 2
    assert second.correction.correction_id == first.correction_id[:-2] + "02"
    last = dict(store.rows[second.correction.correction_id], state="cancelled", attempt=20)
    last["correction_id"] = first.correction_id[:-2] + "20"
    store.rows[last["correction_id"]] = last
    store.rows[second.correction.correction_id]["state"] = "closed"
    before = len(store.inserts)
    with pytest.raises(PreconditionFailedError) as refused:
        _open()
    assert refused.value.to_detail()["reason"] == "attempts_exhausted"
    assert len(store.inserts) == before


def test_an_unreadable_input_refuses_the_open_as_an_absent_one(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    details = []
    for hidden in (store.missing, store.admin_only):
        hidden.add(MEMORY)
        with pytest.raises(ValidationError) as refused:
            _open()
        details.append(refused.value.to_detail())
        hidden.clear()
    assert details[0] == details[1]
    assert (details[0]["reason"], details[0]["index"]) == ("input_not_found", 1)
    assert store.inserts == []


def test_a_blank_opener_is_refused(store: _Store, monkeypatch: pytest.MonkeyPatch) -> None:
    _as(monkeypatch, None)
    with pytest.raises(ValidationError) as refused:
        _open()
    assert refused.value.to_detail()["reason"] == "signed_out"
    assert store.inserts == [] and store.reads == []


def test_a_token_spelled_as_a_pipeline_actor_is_no_opener(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The curator's job opens a correction as its own actor.
    job = corrections_app.Caller(CURATOR_ACTOR, "", True)
    body = KnowledgeCorrectionsOpenInput(org=ORG, namespace=NS, inputs=["report:r1", MEMORY])
    cid = asyncio.run(corrections_app.open_correction(body, job)).correction.correction_id
    assert store.rows[cid]["opened_by"] == "process:curator"
    written = len(store.inserts)
    # A service account named `curator` is spelled as that actor and is not the job.
    _as(monkeypatch, "curator", service_account=True)
    assert acting_actor() == CURATOR_ACTOR
    assert asyncio.run(corrections_app.token_caller(ORG, NS, reads=False)).opener == ""
    with pytest.raises(ValidationError) as refused:
        _open()
    assert refused.value.to_detail()["reason"] == "signed_out"
    assert _get(cid).model_dump() == {"found": False, "correction": None}
    assert _list().items == [] and store.listings == []
    with pytest.raises(NotFoundError):
        _cancel(cid)
    assert len(store.inserts) == written
    # An admin so named reads it as any admin does, and is still no opener.
    _as(monkeypatch, "curator", Role.ADMIN, service_account=True)
    assert asyncio.run(corrections_app.token_caller(ORG, NS, reads=True)) == (
        corrections_app.Caller("", "curator", True)
    )
    assert _get(cid).found


def test_an_erasure_that_reaches_the_row_stores_nothing(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    _erasure(monkeypatch, True)
    with pytest.raises(ErasureRunningError):
        _open()
    assert store.inserts == []


def test_a_contended_claim_asks_for_a_retry(store: _Store, monkeypatch: pytest.MonkeyPatch) -> None:
    @asynccontextmanager
    async def held_elsewhere(name: str, **_: Any) -> AsyncIterator[bool]:
        yield False

    monkeypatch.setattr(record_writes.leases, "holding", held_elsewhere)
    _as(monkeypatch, "alice")
    with pytest.raises(OverloadedError) as refused:
        _open()
    assert refused.value.extra["retry_after_s"] == 1 and store.inserts == []


def test_only_the_opener_and_an_admin_read_a_correction(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    store.admin_only.add("report:r1")
    store.missing.add(MEMORY)
    # The opener reads the inputs as stored; whether one changed is not known where
    # they read nothing now.
    mine = _get(cid).correction
    assert [i.ref for i in mine.inputs] == ["report:r1", MEMORY]
    assert [i.changed_since for i in mine.inputs] == [None, None]
    _as(monkeypatch, "bob")
    assert (
        _get(cid).model_dump()
        == _get(cid[:-2] + "09").model_dump()
        == {
            "found": False,
            "correction": None,
        }
    )
    _as(monkeypatch, "erin", Role.ADMIN)
    seen = _get(cid).correction
    assert seen.opened_by == "human:alice"
    # The admin reads the report now; the memory is gone, so only its kind is served.
    assert seen.inputs[0].model_dump() == {**mine.inputs[0].model_dump(), "changed_since": False}
    assert seen.inputs[1].model_dump() == {
        "ref": "",
        "kind": "memory",
        "revision": 0,
        "revision_text": "0",
        "sha256": "",
        "changed_since": None,
    }


def test_an_admin_whose_person_cannot_be_resolved_still_reads(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.app.people import PersonUnresolved

    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id

    async def unfolded(org: str, subject: str) -> str:
        raise PersonUnresolved("the directory could not be read")

    monkeypatch.setattr(record_writes, "folded_person", unfolded)
    _as(monkeypatch, "erin", Role.ADMIN)
    assert _get(cid).found
    _as(monkeypatch, "bob")
    with pytest.raises(BackendUnavailableError):
        _get(cid)


def test_a_memory_is_read_by_id_without_being_served(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.memory.store as memory_repo
    from server.memory.app import handlers

    live = SimpleNamespace(
        version=9,
        value="The plan is $10.",
        agent="cli",
        user_id="carol",
        session_id="-",
        status="active",
        requires_review=False,
        sensitivity="",
        expires_at=None,
    )
    past = datetime(2000, 1, 1)
    rows = {"live": live, "expired": SimpleNamespace(**{**vars(live), "sensitivity": "high"})}
    rows["expired"].expires_at = past
    asked: list[dict[str, Any]] = []

    async def get_by_id(memory_id: str, **kw: Any) -> Any:
        asked.append(kw)
        return rows.get(memory_id)

    monkeypatch.setattr(memory_repo, "get_by_id", get_by_id)
    found = asyncio.run(handlers.readable_by_id(ORG, NS, "live"))
    assert found is not None and (found.version, found.user_id) == (9, "carol")
    assert found.content_sha256 == served_content_sha256(live.value)
    # A tombstoned or absent row, and a `high` row past its retention, read as nothing.
    assert asyncio.run(handlers.readable_by_id(ORG, NS, "absent")) is None
    assert asyncio.run(handlers.readable_by_id(ORG, NS, "expired")) is None
    # Read in the named namespace, inside the request's read scope.
    assert all(kw["org"] == ORG and kw["namespace"] == NS and "scope" in kw for kw in asked)


def test_a_server_job_opens_with_its_own_actor(store: _Store) -> None:
    caller = corrections_app.Caller("pipeline:curator", "", True)
    body = KnowledgeCorrectionsOpenInput(org=ORG, namespace=NS, inputs=["gap:g1"])
    out = asyncio.run(corrections_app.open_correction(body, caller))
    row = store.rows[out.correction.correction_id]
    assert (row["opened_by"], row["people"]) == ("pipeline:curator", [])
    read = asyncio.run(
        corrections_app.read_correction(ORG, NS, out.correction.correction_id, caller)
    )
    assert read.found and read.correction == out.correction


def test_the_ops_are_writer_ops_a_narrowed_token_cannot_reach() -> None:
    for name in ("open", "get", "list", "cancel", "checkpoint", "close"):
        op = OPERATIONS_BY_NAME[f"knowledge.corrections.{name}"]
        assert (op.required_role, op.idempotent, op.maturity) == (Role.WRITER, True, "experimental")
        # A cancel is a decision on a record and is audited; no other op of the family is.
        assert op.audit == (name == "cancel")
        assert not honours_read_scope(op.name)


def test_a_conflict_carries_its_free_fields_beside_the_hash() -> None:
    detail = PreconditionFailedError("no", reason="attempts_exhausted").to_detail()
    assert (detail["reason"], detail["current_sha256"]) == ("attempts_exhausted", "")
    assert "reason" not in PreconditionFailedError("no", current_sha256="a").to_detail()


# ---- the listing and the cancel


def _list(**kw: Any) -> Any:
    return asyncio.run(
        corrections_app.handle_knowledge_corrections_list(
            KnowledgeCorrectionsListInput(org=ORG, namespace=NS, **kw)
        )
    )


def _cancel(correction_id: str, reason: str = "The host stopped.") -> Any:
    return asyncio.run(
        corrections_app.handle_knowledge_corrections_cancel(
            KnowledgeCorrectionsCancelInput(
                org=ORG, namespace=NS, correction_id=correction_id, reason=reason
            )
        )
    )


def test_actions_name_only_registered_ops() -> None:
    assert rules._REVIEW_ACTIONS, "the table lists the review calls"
    for name, states in rules._REVIEW_ACTIONS.items():
        assert f"knowledge.corrections.{name}" in OPERATIONS_BY_NAME, name
        assert states <= {"open", "closed", "cancelled"}
    for state in ("open", "closed", "cancelled"):
        offered, refused = rules.actions({"state": state})
        assert set(offered) | set(refused) == set(rules._REVIEW_ACTIONS)
    # A host's steps are registered ops too, and are never listed as review calls.
    assert set(rules._HOST_STEPS) == {"checkpoint", "close"}
    for name in rules._HOST_STEPS:
        assert f"knowledge.corrections.{name}" in OPERATIONS_BY_NAME, name
    assert not set(rules._HOST_STEPS) & set(rules._REVIEW_ACTIONS)


def test_cancel_is_offered_to_the_opener_and_an_admin_while_open(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert rules.actions({"state": "open"}) == (["cancel"], {"apply": "state"})
    for state in ("closed", "cancelled"):
        assert rules.actions({"state": state}) == ([], {"cancel": "state", "apply": "state"})
    # A plan that takes a decision offers both, and `apply` only to who may accept it.
    for plan_state in ("awaiting_review", "partly_applied"):
        planned = {"state": "closed", "plan_state": plan_state}
        assert rules.actions(planned) == (["cancel", "apply"], {})
        assert rules.actions(planned, "actor") == (["cancel"], {"apply": "actor"})
    for plan_state in ("applied", "stale", "rejected"):
        ended = {"state": "closed", "plan_state": plan_state}
        assert rules.actions(ended, "actor")[1] == {"cancel": "state", "apply": "state"}
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    assert _get(cid).correction.actions == ["cancel"]
    _as(monkeypatch, "erin", Role.ADMIN)
    seen = _get(cid).correction
    assert (seen.actions, seen.action_reasons) == (["cancel"], {"apply": "state"})
    _cancel(cid)
    after = _get(cid).correction
    assert (after.actions, after.action_reasons) == (
        [],
        {"cancel": "state", "apply": "state"},
    )


def test_a_cancel_writes_the_next_version_inside_the_fence(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A second between the open and the cancel gives the cancel a later stored time, and
    # the clock's sub-millisecond start shows that the stored time is cut to the millisecond.
    clock = [datetime(2030, 1, 1, 12, 0, 0, microsecond=123456)]
    monkeypatch.setattr(corrections_app, "naive_utc_now", lambda: clock[0])
    _as(monkeypatch, "alice")
    opened = _open().correction
    first = dict(store.rows[opened.correction_id])
    asked = _erasure(monkeypatch, False)
    _as(monkeypatch, "erin", Role.ADMIN)
    clock[0] += timedelta(seconds=1)
    out = _cancel(opened.correction_id, "  The host stopped.\n").correction
    second = store.inserts[-1]
    assert {k for k in second if second[k] != first[k]} == {
        "version",
        "state",
        "reason",
        "decided_by",
        "actor",
        "updated_at",
    }
    assert (second["version"], second["state"], second["reason"]) == (
        2,
        "cancelled",
        "The host stopped.",
    )
    assert (second["decided_by"], second["actor"], second["source_class"]) == (
        "erin",
        "human:erin",
        "asserted",
    )
    assert second["updated_at"] == datetime(2030, 1, 1, 12, 0, 1, microsecond=123000)
    assert (out.version, out.state, out.reason, out.decided_by) == (
        2,
        "cancelled",
        "The host stopped.",
        "erin",
    )
    # The claim is the open's, on the id base; the fence is the organisation's, and the
    # erasure check names the row's people and the canceller.
    base = rules.base_of(opened.correction_id)
    assert rules.correction_id(base, 1) == opened.correction_id
    assert store.claims[-1] == rules.claim_name(ORG, NS, base) == store.claims[0]
    assert store.fences[-1] == [rules.writer_lease_name(ORG)]
    assert asked == [{"alice", "bob", "erin"}]
    # A repeat answers the stored correction and writes nothing, whatever its reason.
    written = len(store.inserts)
    again = _cancel(opened.correction_id, "Another reason.").correction
    assert again.model_dump() == out.model_dump() and len(store.inserts) == written


def test_a_rejected_plan_is_served_with_the_rejecter_s_reason(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    closing, rejection = "The handbook has the new price.", "The handbook is out of date."
    _as(monkeypatch, "alice")
    opened = _open().correction
    cid = opened.correction_id
    assert opened.decision_reason == ""
    store.rows[cid] = {
        **store.rows[cid],
        "version": 2,
        "state": "closed",
        "result": "awaiting_review",
        "reason": closing,
        "plan_state": "awaiting_review",
    }
    _as(monkeypatch, "erin", Role.ADMIN)
    out = _cancel(cid, f"  {rejection}\n").correction
    stored = store.inserts[-1]
    assert (stored["plan_state"], stored["decision_reason"], stored["reason"]) == (
        "rejected",
        rejection,
        closing,
    )
    # The closing reason keeps its field; the rejecter's words are served beside it.
    assert (out.plan_state, out.decided_by, out.reason, out.decision_reason) == (
        "rejected",
        "erin",
        closing,
        rejection,
    )
    # A repeat answers the stored reason and writes nothing, whatever reason it sends.
    written = len(store.inserts)
    assert _cancel(cid, "Another reason.").correction.decision_reason == rejection
    assert len(store.inserts) == written
    for subject, role in (("alice", Role.WRITER), ("erin", Role.ADMIN)):
        _as(monkeypatch, subject, role)
        assert _get(cid).correction.decision_reason == rejection
    # The field is the column: what the rejecter's erasure and a redaction leave is served.
    store.rows[cid]["decision_reason"] = ""
    assert _get(cid).correction.decision_reason == ""
    # A correction cancelled while open holds the canceller's words in `reason` alone.
    other = _open(inputs=["report:r2"]).correction.correction_id
    ended = _cancel(other, "The host stopped.").correction
    assert (ended.state, ended.reason, ended.decision_reason) == (
        "cancelled",
        "The host stopped.",
        "",
    )


def test_a_closed_correction_refuses_a_cancel_with_its_state(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    store.rows[cid] = {**store.rows[cid], "version": 2, "state": "closed"}
    written = len(store.inserts)
    with pytest.raises(PreconditionFailedError) as refused:
        _cancel(cid)
    detail = refused.value.to_detail()
    assert (refused.value.status_code, detail["reason"], detail["state"]) == (
        409,
        "state",
        "closed",
    )
    assert len(store.inserts) == written


def test_a_stranger_is_answered_as_for_a_missing_id_before_any_claim(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    claims, written = len(store.claims), len(store.inserts)
    _as(monkeypatch, "bob")
    answers = []
    for target in (cid, cid[:-2] + "09"):
        with pytest.raises(NotFoundError) as refused:
            _cancel(target)
        answers.append((refused.value.status_code, refused.value.to_detail()))
    assert answers[0] == answers[1] and answers[0][0] == 404
    assert (len(store.claims), len(store.inserts)) == (claims, written)

    # A busy correction asks its reader for a retry, and still answers a stranger 404.
    @asynccontextmanager
    async def busy(name: str, **_: Any) -> AsyncIterator[bool]:
        yield False

    monkeypatch.setattr(record_writes.leases, "holding", busy)
    with pytest.raises(NotFoundError):
        _cancel(cid)
    _as(monkeypatch, "alice")
    with pytest.raises(OverloadedError) as retry:
        _cancel(cid)
    assert retry.value.extra["retry_after_s"] == 1 and len(store.inserts) == written


def test_a_cancel_waits_for_the_fleet_and_needs_a_person(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.app.people import PersonUnresolved

    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    written = len(store.inserts)
    monkeypatch.setattr(
        corrections_app, "every_replica_stores_corrections", AsyncMock(return_value=False)
    )
    for write in (
        lambda: _cancel(cid),
        lambda: _stage(cid),
        lambda: _close(cid, "no_correction_needed"),
    ):
        with pytest.raises(OverloadedError) as refused:
            write()
        assert refused.value.extra["retry_after_s"] == 30
    monkeypatch.setattr(
        corrections_app, "every_replica_stores_corrections", AsyncMock(return_value=True)
    )

    async def unfolded(org: str, subject: str) -> str:
        raise PersonUnresolved("the directory could not be read")

    monkeypatch.setattr(record_writes, "folded_person", unfolded)
    # An admin's read goes on without a person; a cancel stores one, so it refuses.
    _as(monkeypatch, "erin", Role.ADMIN)
    with pytest.raises(BackendUnavailableError):
        _cancel(cid)
    assert len(store.inserts) == written


@pytest.mark.parametrize(
    ("reason", "code"),
    [("", ""), ("   ", ""), ("x" * 501, ""), ('{"password": "hunter2xyz"}', "sensitive_text")],
)
def test_a_reason_is_trimmed_bounded_and_screened(
    store: _Store, monkeypatch: pytest.MonkeyPatch, reason: str, code: str
) -> None:
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    written = len(store.inserts)
    with pytest.raises(ValidationError) as refused:
        _cancel(cid, reason)
    detail = refused.value.to_detail()
    assert (refused.value.status_code, detail["field"]) == (422, "reason")
    assert detail.get("reason", "") == code and "hunter2" not in json.dumps(detail)
    assert len(store.inserts) == written
    assert corrections_app.screened(f" {'x' * 500} ", "label") == "x" * 500


def test_a_writer_lists_their_own_and_an_admin_every_correction(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    out = _list(states=["open"], plan_states=["applied"], interrupted=True, report_id="r1", limit=7)
    assert [i.correction_id for i in out.items] == [cid] and out.next_cursor == ""
    assert store.listings[-1] == {
        "limit": 8,
        "opener": "human:alice",
        "states": ["open"],
        "plan_states": ["applied"],
        "interrupted": True,
        "report_id": "r1",
        "after": None,
    }
    # No filter sent is no filter bound; an admin's statement names no opener.
    _as(monkeypatch, "erin", Role.ADMIN)
    _list(states=[], plan_states=[])
    assert store.listings[-1] == {
        "limit": 51,
        "opener": None,
        "states": None,
        "plan_states": None,
        "interrupted": None,
        "report_id": "",
        "after": None,
    }
    # A caller no token names, who administers nothing, reads an empty list unasked.
    asked = len(store.listings)
    nobody = corrections_app.Caller("", None, False)
    listed = asyncio.run(
        corrections_app.list_corrections(
            KnowledgeCorrectionsListInput(org=ORG, namespace=NS), nobody
        )
    )
    assert listed.model_dump() == {"items": [], "next_cursor": ""} and len(store.listings) == asked


def test_the_cursor_is_the_last_row_and_reads_back_in_its_namespace_only(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    ids = sorted(
        (_open(inputs=[f"run:{n}"]).correction.correction_id for n in range(3)), reverse=True
    )
    first = _list(limit=2)
    assert [i.correction_id for i in first.items] == ids[:2] and first.next_cursor
    _list(limit=2, cursor=first.next_cursor)
    at, after_id = store.listings[-1]["after"]
    assert after_id == ids[1] and at == store.rows[ids[1]]["updated_at"]
    # The last page carries no cursor.
    assert _list(limit=3).next_cursor == ""
    other = encode_bound_cursor([corrections_app.LIST_OP, ORG, "another"], at, after_id)
    for bad in ("bm90LWEtY3Vyc29y", other):
        with pytest.raises(ValidationError):
            _list(cursor=bad)
    with pytest.raises(PydanticValidationError):
        _list(limit=101)


# ---- stages and results

RUN = "run:r7"


def _stage(correction_id: str, stage: str = "read", **kw: Any) -> Any:
    body = {"org": ORG, "namespace": NS, "correction_id": correction_id, "stage": stage}
    return asyncio.run(
        corrections_app.handle_knowledge_corrections_checkpoint(
            KnowledgeCorrectionsCheckpointInput(**{**body, "outcome": "completed", **kw})
        )
    )


def _close(correction_id: str, result: str, reason: str = "Nothing is wrong.") -> Any:
    return asyncio.run(
        corrections_app.handle_knowledge_corrections_close(
            KnowledgeCorrectionsCloseInput(
                org=ORG, namespace=NS, correction_id=correction_id, result=result, reason=reason
            )
        )
    )


def _conflict(call: Any) -> dict[str, Any]:
    with pytest.raises(PreconditionFailedError) as refused:
        call()
    assert refused.value.status_code == 409
    return dict(refused.value.to_detail())


def test_a_stage_is_the_next_version_with_the_server_s_cost_source(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    # As in the cancel's test: the stage comes a second after the open, so its version
    # shows a later time to the millisecond the row keeps.
    clock = [datetime(2030, 1, 1, 12, 0, 0, microsecond=123456)]
    monkeypatch.setattr(corrections_app, "naive_utc_now", lambda: clock[0])
    _as(monkeypatch, "alice")
    cid = _open(inputs=[RUN], limits={"max_usd": 5}).correction.correction_id
    first = dict(store.rows[cid])
    asked = _erasure(monkeypatch, False)
    store.missing.add(MEMORY)
    clock[0] += timedelta(seconds=1)
    out = _stage(
        cid,
        "read:1",
        reason="  Read both.\n",
        inspected=["report:r1", MEMORY, "document:docs/a.md@3"],
        external=[
            {"label": " The page ", "address": "https://u:p@h.example/a?q=1", "state": "read"}
        ],
        outputs=[RUN],
        cost={"usd": 0.5, "input_tokens": 9, "model": "m"},
    ).correction
    second = store.inserts[-1]
    assert {k for k in second if second[k] != first[k]} == {
        "version",
        "people",
        "stages",
        "cost_usd",
        "updated_at",
    }
    assert second["updated_at"] == datetime(2030, 1, 1, 12, 0, 1, microsecond=123000)
    (kept,) = json.loads(second["stages"])
    assert kept == {
        "stage": "read:1",
        "outcome": "completed",
        "reason": "Read both.",
        "inspected": [
            {
                "ref": "report:r1",
                "kind": "report",
                "revision": 3,
                "sha256": "a" * 64,
                "state": "read",
            },
            {"ref": MEMORY, "kind": "memory", "revision": 0, "sha256": "", "state": "unreadable"},
            {
                "ref": "document:docs/a.md@3",
                "kind": "document",
                "revision": 3,
                "sha256": "a" * 64,
                "state": "read",
            },
        ],
        "external": [{"label": "The page", "address": "https://h.example/a", "state": "read"}],
        "outputs": [RUN],
        "cost": {
            "usd": 0.5,
            "input_tokens": 9,
            "output_tokens": 0,
            "model": "m",
            "source": "reported",
        },
        "at": second["updated_at"].isoformat(timespec="milliseconds"),
    }
    assert (second["version"], second["cost_usd"], second["state"]) == (2, 0.5, "open")
    assert (second["actor"], second["source_class"]) == ("human:alice", "asserted")
    # The filer of the report the stage read is a person the row rests on, and the
    # erasure check inside the fence names them.
    assert second["people"] == ["alice", "bob"] and asked == [{"alice", "bob"}]
    assert store.fences[-1] == [rules.writer_lease_name(ORG)]
    assert store.claims[-1] == rules.claim_name(ORG, NS, rules.base_of(cid))
    served = out.stages[0]
    assert [i.changed_since for i in served.inspected] == [False, None, False]
    assert served.external[0].verified is False and served.cost.source == "reported"
    # A repeat is answered without a read or a write; other content is refused.
    written, read = len(store.inserts), len(store.inspections)
    body = {
        "reason": "Read both.",
        "inspected": ["report:r1", MEMORY, "document:docs/a.md@3"],
        "external": [{"label": "The page", "address": "https://h.example/a", "state": "read"}],
        "outputs": [RUN],
        "cost": {"usd": 0.5, "input_tokens": 9, "model": "m"},
    }
    assert _stage(cid, "read:1", **body).correction.model_dump() == out.model_dump()
    detail = _conflict(lambda: _stage(cid, "read:1", **{**body, "outputs": []}))
    assert detail["reason"] == "stage_differs" and "state" not in detail
    assert (len(store.inserts), len(store.inspections)) == (written, read)


def test_a_server_job_s_stage_is_metered_and_no_request_field_says_so(store: _Store) -> None:
    caller = corrections_app.Caller("pipeline:curator", "", True)
    opened = asyncio.run(
        corrections_app.open_correction(
            KnowledgeCorrectionsOpenInput(
                org=ORG, namespace=NS, inputs=[RUN], limits={"max_usd": 1}
            ),
            caller,
        )
    )
    body = KnowledgeCorrectionsCheckpointInput(
        org=ORG,
        namespace=NS,
        correction_id=opened.correction.correction_id,
        stage="draft",
        outcome="completed",
        cost={"usd": 0.2},
    )
    out = asyncio.run(
        corrections_app.checkpoint_correction(body, caller, cost_source=rules.COST_METERED)
    )
    assert out.correction.stages[0].cost.source == "metered"
    assert typing.get_args(CorrectionCostSourceWire) == (rules.COST_REPORTED, rules.COST_METERED)
    assert (
        "source"
        not in KnowledgeCorrectionsCheckpointInput.model_fields["cost"].annotation.model_fields
    )


def test_spend_above_the_limit_closes_the_correction_in_the_stage_s_version(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open(inputs=[RUN], limits={"max_usd": 0.5}).correction.correction_id
    assert _stage(cid, "one", cost={"usd": 0.5}).correction.state == "open"
    closed = _stage(cid, "two", cost={"usd": 0.01}).correction
    assert (closed.version, closed.state, closed.result, closed.cost_usd) == (
        3,
        "closed",
        "budget_exhausted",
        0.51,
    )
    assert closed.reason == rules.BUDGET_REASON and len(closed.stages) == 2
    # The stage that closed it is answered again; the default limit of 0 closes at once.
    assert _stage(cid, "two", cost={"usd": 0.01}).correction == closed
    other = _open(inputs=["run:r8"]).correction.correction_id
    assert _stage(other, "free").correction.state == "open"
    assert _stage(other, "paid", cost={"usd": 0.001}).correction.result == "budget_exhausted"


def test_spend_at_the_limit_keeps_the_correction_open(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open(inputs=[RUN], limits={"max_usd": 0.3}).correction.correction_id
    # Three times 0.1 sums to the double above 0.3: the limit itself is not past it.
    for name in ("one", "two", "three"):
        assert _stage(cid, name, cost={"usd": 0.1}).correction.state == "open"
    assert store.rows[cid]["cost_usd"] > 0.3
    closed = _stage(cid, "four", cost={"usd": 0.01}).correction
    assert (closed.state, closed.result, len(closed.stages)) == ("closed", "budget_exhausted", 4)


def test_an_input_document_is_read_at_its_address_whole(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    whole = "document:docs/a.md@7"
    # No document is at the address without its ending.
    store.missing.add("document:docs/a.md")
    cid = _open(inputs=[whole]).correction.correction_id
    # A stage's reference of that form names revision 3 of the address before it.
    store.revisions["document:docs/b.md"] = 4
    _stage(cid, inspected=["document:docs/b.md@3"])
    for subject, role in (("alice", Role.WRITER), ("erin", Role.ADMIN)):
        _as(monkeypatch, subject, role)
        served = _get(cid).correction
        assert [(i.ref, i.revision, i.changed_since) for i in served.inputs] == [(whole, 3, False)]
        assert [(i.ref, i.changed_since) for i in served.stages[0].inspected] == [
            ("document:docs/b.md@3", True)
        ]
    _as(monkeypatch, "alice")
    assert _open(inputs=[whole]).correction.inputs[0].changed_since is False


def test_the_results_are_distinct_and_final(store: _Store, monkeypatch: pytest.MonkeyPatch) -> None:
    assert len(set(rules.RESULTS)) == 3 and "awaiting_review" not in rules.RESULTS
    assert typing.get_args(CorrectionResultWire) == (*rules.RESULTS, "awaiting_review")
    asked = {"stage": "s", "outcome": "completed", "reason": "", "inspected": [], "external": []}
    asked |= {"outputs": [], "cost": {}}
    limits = json.dumps({"max_stages": 20, "max_refs": 50, "max_usd": 0})
    for state in ("closed", "cancelled"):
        row = {"state": state, "result": "", "stages": "[]", "limits": limits}
        with pytest.raises(rules.CorrectionRefused) as no_stage:
            rules.takes_stage(row, asked)
        with pytest.raises(rules.CorrectionRefused) as no_result:
            rules.takes_result(row, "no_correction_needed")
        assert (no_stage.value.reason, no_result.value.reason) == ("state", "state")
    for result in rules.RESULTS:
        assert rules.takes_result({"state": "open", "result": ""}, result)
        assert not rules.takes_result({"state": "closed", "result": result}, result)
    # Through the ops: a closed correction takes no stage and no second result.
    _as(monkeypatch, "alice")
    cid = _open(inputs=[RUN]).correction.correction_id
    closed = _close(cid, "no_correction_needed", "  Nothing is wrong.\n").correction
    assert (closed.version, closed.state, closed.result, closed.reason) == (
        2,
        "closed",
        "no_correction_needed",
        "Nothing is wrong.",
    )
    written = len(store.inserts)
    assert _close(cid, "no_correction_needed", "Said again.").correction == closed
    detail = _conflict(lambda: _close(cid, "evidence_unavailable"))
    assert (detail["reason"], detail["state"], detail["result"]) == (
        "state",
        "closed",
        "no_correction_needed",
    )
    assert _conflict(lambda: _stage(cid))["state"] == "closed"
    # A cancelled one takes neither.
    other = _open(inputs=["run:r8"]).correction.correction_id
    _cancel(other)
    inserts = len(store.inserts)
    for call in (lambda: _stage(other), lambda: _close(other, "budget_exhausted")):
        detail = _conflict(call)
        assert (detail["reason"], detail["state"]) == ("state", "cancelled")
        assert "result" not in detail
    assert len(store.inserts) == inserts == written + 2
    # The fourth result takes a plan, and a plan goes with no other result.
    with pytest.raises(ValidationError):
        _close(cid, "awaiting_review")
    with pytest.raises(PydanticValidationError):
        _close(cid, "applied")


def test_only_the_opener_records_a_stage_and_closes(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open(inputs=[RUN]).correction.correction_id
    claims, written = len(store.claims), len(store.inserts)
    calls = (_stage, lambda target: _close(target, "no_correction_needed"))
    _as(monkeypatch, "bob")
    for call in calls:
        answers = []
        for target in (cid, cid[:-2] + "09"):
            with pytest.raises(NotFoundError) as absent:
                call(target)
            answers.append(absent.value.to_detail())
        assert answers[0] == answers[1]
    _as(monkeypatch, "erin", Role.ADMIN)
    for call in calls:
        with pytest.raises(AuthInsufficientError) as refused:
            call(cid)
        assert refused.value.status_code == 403 and "opener" in str(refused.value)
        with pytest.raises(NotFoundError):
            call(cid[:-2] + "09")
    assert (len(store.claims), len(store.inserts), store.inspections) == (claims, written, [])


def test_a_stage_body_is_validated_before_the_correction_is_read(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    absent = "cor-" + "0" * 20 + "-01"
    key = "sk-" + "proj-" + uuid.uuid4().hex + uuid.uuid4().hex[:8]
    source = {"label": "A page", "state": "read"}
    refused: list[tuple[dict[str, Any], str, str]] = [
        ({"outcome": "skipped"}, "", "reason"),
        ({"outcome": "failed", "reason": "   "}, "", "reason"),
        ({"reason": "x" * 501}, "", "reason"),
        ({"reason": f"The key is {key}."}, "sensitive_text", "reason"),
        ({"external": [{**source, "label": f"Behind {key}"}]}, "sensitive_text", "external.label"),
        ({"external": [{**source, "label": "x" * 201}]}, "", "external.label"),
        ({"external": [{**source, "address": "h.example/a"}]}, "address_form", ""),
        ({"inspected": [RUN, RUN]}, "", ""),
        ({"inspected": ["page:1"]}, "", ""),
        ({"outputs": ["memory:not-an-id"]}, "", ""),
    ]
    for body, reason, field in refused:
        with pytest.raises(ValidationError) as bad:
            _stage(absent, **body)
        detail = bad.value.to_detail()
        assert (detail.get("reason", ""), detail.get("field", "")) == (reason, field), body
        assert key not in json.dumps(detail)
    for body in (
        {"stage": "has space"},
        {"stage": "x" * 65},
        {"stage": ""},
        {"outcome": "done"},
        {"outputs": [RUN] * 11},
        {"cost": {"usd": 1000.01}},
        {"cost": {"input_tokens": -1}},
        {"cost": {"model": "m" * 129}},
        {"external": [{**source, "state": "seen"}]},
        {"external": [{**source, "address": "https://h.example/" + "a" * 500}]},
    ):
        with pytest.raises(PydanticValidationError):
            _stage(absent, **body)
    # A completed stage needs no reason, and a body that passes is answered for the id.
    with pytest.raises(NotFoundError):
        _stage(absent, "ok.stage_1:a-b")
    assert store.inserts == [] and store.claims == []


def test_the_limits_refuse_the_next_stage_and_the_next_source(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open(inputs=[RUN], limits={"max_stages": 2, "max_refs": 3}).correction.correction_id
    source = {"label": "A page", "state": "read"}
    _stage(cid, "one", inspected=[RUN], external=[source])
    for body in ({"inspected": [RUN, MEMORY], "external": [source]}, {"external": [source] * 3}):
        with pytest.raises(ValidationError) as over:
            _stage(cid, "two", **body)
        assert over.value.to_detail()["reason"] == "refs_exhausted"
    _stage(cid, "two", inspected=[RUN])
    with pytest.raises(ValidationError) as full:
        _stage(cid, "three")
    assert (full.value.status_code, full.value.to_detail()["reason"]) == (422, "stages_exhausted")
    assert store.rows[cid]["version"] == 3


def test_a_document_reference_splits_its_revision_only_from_trailing_digits() -> None:
    split = rules.split_document_ref
    assert split("docs/a.md") == ("docs/a.md", None)
    assert split("docs/a.md@7") == ("docs/a.md", 7)
    assert split("mail:user@host.example") == ("mail:user@host.example", None)
    # An address that ends in @ and digits is written with its revision.
    assert split("mail:user@42") == ("mail:user", 42)
    assert split("mail:user@42@3") == ("mail:user@42", 3)
    assert split("docs/a.md@" + "9" * 20) == ("docs/a.md", int("9" * 20))
    assert split("docs/a.md@" + "9" * 21) == ("docs/a.md@" + "9" * 21, None)
    for whole in ("docs/a.md@", "@7", "docs/a.md@7a", "docs/a.md@-7", "docs/a.md@ 7"):
        assert split(whole) == (whole, None), whole
    assert rules.read_ref("document:docs/a.md@7") == ("document:docs/a.md", 7)
    # Only a document names a revision: any other kind is read as written.
    assert rules.read_ref("run:r@7") == ("run:r@7", None)
    assert rules.read_ref(MEMORY) == (MEMORY, None)


def test_an_address_keeps_scheme_host_port_and_path() -> None:
    strip = rules.stripped_address
    assert strip("https://user:pw@Host.Example:8443/a/b?token=t#frag") == (
        "https://host.example:8443/a/b"
    )
    assert strip("  https://host.example  ") == "https://host.example"
    assert strip("s3://bucket/key/file.pdf?versionId=1") == "s3://bucket/key/file.pdf"
    assert strip("http://[2001:db8::1]:80/x") == "http://[2001:db8::1]:80/x"
    assert strip("") == strip("   ") == ""
    for bad in ("host.example/a", "/a/b", "https://", "mailto:a@b.example", "https://h:port/"):
        with pytest.raises(rules.CorrectionRefused) as refused:
            strip(bad)
        assert refused.value.reason == "address_form", bad


def test_a_reference_is_served_by_what_its_reader_reads_now() -> None:
    read = {"ref": "memory:m", "kind": "memory", "revision": 3, "sha256": "a" * 64, "state": "read"}
    hidden = {**read, "ref": "", "revision": 0, "sha256": ""}
    assert rules.shown(read, 3, own=False) == {**read, "changed_since": False}
    assert rules.shown(read, 4, own=True) == {**read, "changed_since": True}
    # A record the reader cannot read: the opener keeps the reference, another reader
    # gets its kind and state alone, and neither learns whether it changed.
    assert rules.shown(read, None, own=True) == {**read, "changed_since": None}
    assert rules.shown(read, None, own=False) == {**hidden, "changed_since": None}
    # A run or a document that is gone has changed: every reader reads those kinds.
    document = {**read, "ref": "document:d", "kind": "document"}
    assert rules.shown(document, None, own=True)["changed_since"] is True
    assert rules.shown(document, None, own=False) == {
        **document,
        "ref": "",
        "revision": 0,
        "sha256": "",
        "changed_since": True,
    }
    # A gap stays a gap, also when the record can be read now; an input has no state.
    gap = {"ref": "report:r", "kind": "report", "revision": 0, "sha256": "", "state": "unreadable"}
    assert rules.shown(gap, 5, own=True)["changed_since"] is None
    lost = {
        "ref": "document:d",
        "kind": "document",
        "revision": 0,
        "sha256": "",
        "state": "missing",
    }
    assert rules.shown(lost, None, own=True)["changed_since"] is None
    opened = {"ref": "run:r", "kind": "run", "revision": 0, "sha256": ""}
    assert rules.shown(opened, 0, own=True) == {**opened, "changed_since": False}


def test_an_inspected_reference_is_read_missing_or_unreadable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[str] = []
    open_reads = [0, 0]

    async def read(scope: Any, ref: str, **_: Any) -> RefRead | None:
        asked.append(ref)
        open_reads[0] += 1
        open_reads[1] = max(open_reads)
        await asyncio.sleep(0)
        open_reads[0] -= 1
        if ref.endswith("down"):
            raise ConnectionError("the store did not answer")
        return None if ref.endswith("gone") else RefRead(4, "b" * 64, "carol")

    monkeypatch.setattr(report_refs, "_read", read)
    refs = [
        "memory:m",
        "report:gone",
        "memory:gone",
        "gap:gone",
        "reflection:gone",
        "run:gone",
        "document:gone",
        "run:down",
        "document:down",
        "document:d@3",
        "document:d@4",
        "document:d@5",
        *(f"run:r{n}" for n in range(20)),
    ]
    found = asyncio.run(report_refs.inspect_each({}, refs, admin=False, person="alice"))
    gap, missing = Inspected("unreadable", 0, "", ""), Inspected("missing", 0, "", "")
    assert found[:12] == [
        Inspected("read", 4, "b" * 64, "carol"),
        gap,
        gap,
        gap,
        gap,
        missing,
        missing,
        # A read that failed is a gap, never read and never a statement that nothing is there.
        gap,
        gap,
        # The head is revision 4: an older one keeps its number alone, a newer one is not there.
        Inspected("read", 3, "", ""),
        Inspected("read", 4, "b" * 64, "carol"),
        missing,
    ]
    # A document is read at its address, and no more than eight reads are open at once.
    assert asked[9:12] == ["document:d"] * 3 and open_reads[1] == report_refs.READS_AT_ONCE


def test_the_revisions_now_are_read_once_a_kind(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.knowledge.store import documents as documents_store
    from server.knowledge.store import reports as reports_store
    from server.memory.app import handlers

    calls: list[tuple[str, Any]] = []
    ids = [str(uuid.UUID(int=n)) for n in range(1, 4)]

    async def latest_many(org: str, namespace: str, report_ids: list[str], **_: Any) -> Any:
        calls.append(("reports", report_ids))
        return [
            {"report_id": "r1", "version": 2, "reporter": "alice"},
            {"report_id": "r2", "version": 5, "reporter": "bob"},
        ]

    async def versions(org: str, namespace: str, asked: list[str]) -> dict[str, int]:
        calls.append(("memory", asked))
        return {ids[0]: 7}

    async def heads(org: str, namespace: str, uris: list[str], **_: Any) -> Any:
        calls.append(("documents", uris))
        return {"docs/a.md": documents_store.RevisionHead(9, 1, 10)}

    async def read(scope: Any, ref: str, **_: Any) -> RefRead | None:
        calls.append(("point", ref))
        return RefRead(0, "", "") if ref == "run:r1" else None

    monkeypatch.setattr(reports_store, "latest_many", latest_many)
    monkeypatch.setattr(handlers, "live_versions_by_ids", versions)
    monkeypatch.setattr(documents_store, "revision_heads", heads)
    monkeypatch.setattr(report_refs, "_read", read)
    refs = [
        "report:r1",
        "report:r2",
        "report:r3",
        *(f"memory:{i}" for i in ids),
        "document:docs/a.md",
        "document:docs/b.md",
        "run:r1",
        "gap:g1",
        "report:r1",
    ]
    scope = {"org": ORG, "namespace": NS}
    now = asyncio.run(report_refs.revisions_now(scope, refs, admin=False, person="alice"))
    assert now == {
        # A report is its filer's and an admin's: another person's reads as an absent one.
        "report:r1": 2,
        "report:r2": None,
        "report:r3": None,
        f"memory:{ids[0]}": 7,
        f"memory:{ids[1]}": None,
        f"memory:{ids[2]}": None,
        "document:docs/a.md": 9,
        "document:docs/b.md": None,
        "run:r1": 0,
        "gap:g1": None,
    }
    assert sorted(calls, key=lambda c: c[0]) == [
        ("documents", ["docs/a.md", "docs/b.md"]),
        ("memory", ids),
        ("point", "run:r1"),
        ("point", "gap:g1"),
        ("reports", ["r1", "r2", "r3"]),
    ]
    admin = asyncio.run(report_refs.revisions_now(scope, refs[:3], admin=True, person=None))
    assert admin == {"report:r1": 2, "report:r2": 5, "report:r3": None}


def test_a_failed_revision_read_stops_the_reads_beside_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.store import reports as reports_store

    stopped: list[str] = []

    async def latest_many(org: str, namespace: str, report_ids: list[str], **_: Any) -> Any:
        raise ConnectionError("the store did not answer")

    async def read(scope: Any, ref: str, **_: Any) -> RefRead | None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            stopped.append(ref)
            raise
        return None

    monkeypatch.setattr(reports_store, "latest_many", latest_many)
    monkeypatch.setattr(report_refs, "_read", read)

    async def failed() -> list[str]:
        refs = ["report:r1", "run:r1", "run:r2"]
        with pytest.raises(ConnectionError):
            await report_refs.revisions_now(
                {"org": ORG, "namespace": NS}, refs, admin=False, person="alice"
            )
        # Read before the loop closes, which would stop them itself.
        return sorted(stopped)

    assert asyncio.run(failed()) == ["run:r1", "run:r2"]


def test_the_correction_modules_import_no_model_client() -> None:
    modules = (
        "server/knowledge/domain/corrections.py",
        "server/knowledge/store/corrections.py",
        "server/knowledge/app/corrections.py",
        "server/knowledge/domain/correction_plan.py",
        "server/knowledge/app/correction_plan.py",
        "server/knowledge/app/citation_passage.py",
        "server/knowledge/app/record_writes.py",
        "server/knowledge/app/report_refs.py",
        "server/knowledge/api/models_corrections.py",
        "server/knowledge/api/ops_corrections.py",
    )
    banned = ("server.llm", "server.embedding", "server.clients")
    for module in modules:
        tree = ast.parse((ROOT / module).read_text(encoding="utf-8"))
        imported = [
            name
            for node in ast.walk(tree)
            for name in (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
                if isinstance(node, ast.ImportFrom)
                else []
            )
        ]
        assert imported, module
        model = [n for n in imported if any(n == b or n.startswith(b + ".") for b in banned)]
        assert not model, (module, model)


def test_the_newest_correction_on_each_report_is_read_with_sequential_consistency() -> None:
    """Fails when a replica behind a reject, a close or an open can answer the read: a
    reported fact would show its correction's earlier state beside a report that is
    read sequentially."""
    asked: list[tuple[str, dict[str, Any]]] = []

    class _Ch:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            asked.append((sql, params))
            return []

    assert asyncio.run(corrections_store.newest_by_reports(ORG, NS, ["r1", "r2"], ch=_Ch())) == []
    ((sql, params),) = asked
    assert sql.endswith(" LIMIT 1 BY report_id SETTINGS select_sequential_consistency = 1")
    assert params == {"org": ORG, "ns": NS, "ids": ["r1", "r2"]}


def test_the_live_versions_leave_out_a_deleted_row_and_one_past_its_retention() -> None:
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.store import reads

    asked: list[tuple[str, dict[str, Any]]] = []
    ids = [str(uuid.UUID(int=n)) for n in range(1, 4)]

    class _Ch:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            asked.append((sql, params))
            return [
                {"id": ids[0], "newest": 7, "deleted": 0, "lapsed": 0},
                {"id": ids[1], "newest": 9, "deleted": 1, "lapsed": 0},
                {"id": ids[2], "newest": 4, "deleted": 0, "lapsed": 1},
            ]

    found = asyncio.run(reads.versions_by_ids(ORG, NS, ids, scope=WHOLE_NAMESPACE, ch=_Ch()))
    # A read by id serves neither a tombstoned row nor a `high` row past its retention.
    assert found == {ids[0]: 7}
    ((sql, params),) = asked
    assert "FINAL" not in sql and "select_sequential_consistency = 1" in sql
    assert (params["org"], params["ns"], params["ids"]) == (ORG, NS, ids)


def test_the_live_versions_send_no_postgres_statement_on_clickhouse_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg
    from server.identity.domain.read_scope import WHOLE_NAMESPACE
    from server.memory.store import reads

    async def no_postgres(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Postgres was read")

    for name in ("fetch", "fetchrow", "execute"):
        monkeypatch.setattr(pg, name, no_postgres)
    mid = str(uuid.UUID(int=1))

    class _Ch:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            return [{"id": mid, "newest": 7, "deleted": 0, "lapsed": 0}]

    assert not pg.enabled()
    found = asyncio.run(reads.versions_by_ids(ORG, NS, [mid], scope=WHOLE_NAMESPACE, ch=_Ch()))
    assert found == {mid: 7}


def test_a_stage_read_from_postgres_is_unchanged_when_clickhouse_lags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority a stage reads a memory row from Postgres; the revision
    it is compared with now comes from Postgres too, not from ClickHouse, which still
    holds the version before it."""
    from server.core import pg
    from server.memory.store import pg_memory, reads

    mid = str(uuid.UUID(int=1))
    ref = f"memory:{mid}"
    head = {
        "org": ORG,
        "namespace": NS,
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
        "memory_key": "k",
        "memory_id": mid,
        "memory_type": "semantic",
        "value": "v",
        "version": 8,
        "confidence": 1.0,
        "pinned": False,
        "created_at": datetime(2026, 1, 1),
    }
    newest: dict[str, int] = {mid: 8}

    async def fetchrow(sql: str, *args: Any) -> dict[str, Any]:
        record = {"folded_evidence": None, "folded_recall": None, "folded_recalled_at": None}
        row = sealed(pg_memory.encode_row(head))
        return {**record, **head, "content_sha256": "", "row": row, "content_key": CONTENT_KEY}

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        return [
            {"memory_id": uuid.UUID(m), "version": v, "lapsed": False} for m, v in newest.items()
        ]

    class _Lagging:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            return [{"id": mid, "newest": 7, "deleted": 0, "lapsed": 0}]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(reads, "_default_client", _Lagging)
    scope = {"org": ORG, "namespace": NS}

    async def served(own: bool) -> dict[str, Any]:
        read = await report_refs._read(scope, ref, admin=False, person="u")
        assert read is not None
        entry = {"ref": ref, "kind": "memory", "revision": read.revision, "sha256": read.sha256}
        now = await report_refs.revisions_now(scope, [ref], admin=False, person="u")
        return rules.shown(entry, now[ref], own=own)

    assert asyncio.run(served(own=True))["changed_since"] is False
    newest[mid] = 9  # revised in Postgres after the stage read it
    assert asyncio.run(served(own=True))["changed_since"] is True
    newest.clear()  # deleted in Postgres
    blanked = asyncio.run(served(own=False))
    assert (blanked["ref"], blanked["revision"], blanked["changed_since"]) == ("", 0, None)


def test_the_local_single_user_opens_as_you(store: _Store, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a call without a token on a single-user server only this machine
    reaches cannot open a correction, or the row names someone else than `human:you`;
    or when any other server opens one for a call without a token."""
    _as(monkeypatch, None)
    _erasure(monkeypatch, False)
    for posture in NOT_LOCAL.values():
        serve(monkeypatch, **posture)
        with from_peer(), pytest.raises(ValidationError) as refused:
            _open()
        assert refused.value.to_detail()["reason"] == "signed_out"
    assert store.inserts == []
    serve(monkeypatch)
    with from_peer():
        first = _open().correction
    row = store.rows[first.correction_id]
    assert (row["opened_by"], row["actor"], row["source_class"]) == (
        "human:you",
        "human:you",
        "asserted",
    )
    # The user's erasure finds the correction through `people`.
    assert "you" in row["people"]


@pytest.mark.parametrize("peer", NOT_THE_USER.values())
def test_a_correction_the_single_user_s_agent_opens_is_the_agent_s(
    store: _Store, monkeypatch: pytest.MonkeyPatch, peer: str
) -> None:
    """Fails when a correction opened without a token over MCP (no HTTP peer) or from
    another host of a local single-user server is recorded as the person `human:you`:
    only the user's own call over HTTP from this machine is the person; the agent's is
    `process:you`, and a listing from there matches the agent's own corrections; or when
    the agent's cancel stores `decided_by` as `-` instead of `you`."""
    _as(monkeypatch, None)
    _erasure(monkeypatch, False)
    serve(monkeypatch)
    with from_peer(peer):
        opened = _open().correction
    row = store.rows[opened.correction_id]
    assert (row["opened_by"], row["actor"]) == ("process:you", "process:you")
    assert "you" in row["people"]
    with from_peer(peer):
        assert corrections_app._opened(row, corrections_app.Caller("process:you", None, False))
        _cancel(opened.correction_id)
    # The canceller's person is the subject `you`, as an agent's own account stores its own.
    assert store.rows[opened.correction_id]["decided_by"] == "you"


@pytest.mark.parametrize("single_user", [True, False])
async def test_an_accept_the_single_user_makes_says_so_in_each_audit_row(
    monkeypatch: pytest.MonkeyPatch, single_user: bool
) -> None:
    """Fails when an accept whose independence test was waived for the single user
    (`Reviewer.single_user`) leaves an audit row without `single_user: true`: the op's
    own row, a definition's promotion and a report's resolution. A reviewer held to the
    test leaves no mark."""
    from server.identity.app.reviewers import Reviewer
    from server.knowledge.api.models_corrections import KnowledgeCorrectionsApplyInput
    from server.knowledge.app import corrections_apply
    from server.knowledge.app import reports as reports_app
    from server.memory.app import promote
    from server.observability import audit

    reviewer = Reviewer(frozenset({"you" if single_user else "erin"}), single_user=single_user)

    async def ready(*_: Any, **__: Any) -> None:
        return None

    async def reviewing(*_: Any, **__: Any) -> Reviewer:
        return reviewer

    async def caller(*_: Any, **__: Any) -> corrections_app.Caller:
        return corrections_app.Caller("human:you", "", True)

    async def gone(*_: Any, **__: Any) -> None:
        return None

    emitted: list[dict[str, Any]] = []

    async def emit(event_type: str, **kw: Any) -> None:
        emitted.append({"event": event_type, **kw["subject"]})

    async def promoted(*_: Any, **__: Any) -> Any:
        return SimpleNamespace(promotion_event="p1")

    async def resolved(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(record_writes, "require_rollout", ready)
    monkeypatch.setattr(corrections_apply, "reviewer_subjects", reviewing)
    monkeypatch.setattr(corrections_app, "token_caller", caller)
    monkeypatch.setattr(corrections_store, "latest", gone)
    monkeypatch.setattr(audit, "emit", emit)
    monkeypatch.setattr(promote, "handle_memory_promote", promoted)
    monkeypatch.setattr(reports_app, "handle_knowledge_reports_update", resolved)
    body = KnowledgeCorrectionsApplyInput(
        org=ORG, namespace=NS, correction_id="cor-" + "0" * 20 + "-01", approved_sha256="a" * 64
    )
    with pytest.raises(NotFoundError):
        await corrections_apply.handle_knowledge_corrections_apply(body)
    op = OPERATIONS_BY_NAME["knowledge.corrections.apply"]
    assert op.audit_subject is not None
    rows = [op.audit_subject(body, {})]
    row = {"org": ORG, "namespace": NS, "correction_id": "c1"}
    item = {"item": "i1", "target": {"memory_key": "definition/returns"}}
    written = SimpleNamespace(memory_id="m1", version=1, content_sha256="b" * 64)
    await corrections_apply._promote(row, item, written)
    await corrections_apply._resolve(row, {"report_id": "r1", "version": 1}, 2)
    rows += emitted
    assert [r.get("single_user", False) for r in rows] == [single_user] * 3


@pytest.mark.parametrize(("subject", "reviewer"), [(None, "human:you"), ("erin", "human:erin")])
async def test_an_accept_writes_its_rows_as_the_reviewer(
    monkeypatch: pytest.MonkeyPatch, subject: str | None, reviewer: str
) -> None:
    """Fails when a row a correction accept writes (`memory.set`) or the promotion it
    makes is stamped with anyone but the reviewer: the token's actor, else the single
    user deciding over the HTTP op transport of a local single-user server, whom no token
    names (`human:you`)."""
    from server.identity.app.reviewers import Reviewer
    from server.knowledge.api.models_corrections import KnowledgeCorrectionsApplyInput
    from server.knowledge.app import correction_plan as plans
    from server.knowledge.app import corrections_apply
    from server.knowledge.domain import correction_plan as plan_rules
    from server.memory.app import promote, write
    from server.memory.app.provenance import writer_actor
    from server.observability import audit

    _as(monkeypatch, subject, Role.ADMIN)
    serve(monkeypatch)
    stored = {"org": ORG, "namespace": NS, "correction_id": "c1"}
    item = {"item": "i1", "target": {"memory_key": "definition/returns"}}
    stamped: list[tuple[str, str]] = []

    async def ready(*_: Any, **__: Any) -> None:
        return None

    async def reviewing(*_: Any, **__: Any) -> Reviewer:
        return Reviewer(frozenset({subject or "you"}), single_user=subject is None)

    async def caller(*_: Any, **__: Any) -> corrections_app.Caller:
        return corrections_app.Caller(reviewer, "", True)

    async def latest(*_: Any, **__: Any) -> dict[str, Any]:
        return stored

    async def independent(*_: Any, **__: Any) -> str:
        return ""

    @asynccontextmanager
    async def claim(*_: Any, **__: Any) -> AsyncIterator[bool]:
        yield True

    async def put(_: Any) -> Any:
        # The actor `memory.set` stamps the row with.
        stamped.append(("memory.set", writer_actor()))
        return SimpleNamespace(noop=False, memory_id="m1", version=1, content_sha256="b" * 64)

    async def promoted(_: Any) -> Any:
        # The `promoted_by` `memory.promote` records.
        stamped.append(("memory.promote", writer_actor("explicit")))
        return SimpleNamespace(promotion_event="p1")

    async def emit(*_: Any, **__: Any) -> None:
        return None

    async def accept(row: dict[str, Any], *_: Any) -> tuple[dict[str, Any], list[Any]]:
        await corrections_apply._promote(row, item, await corrections_apply._write(row, item, None))
        return row, []

    async def served(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(record_writes, "require_rollout", ready)
    monkeypatch.setattr(corrections_apply, "reviewer_subjects", reviewing)
    monkeypatch.setattr(corrections_app, "token_caller", caller)
    monkeypatch.setattr(corrections_app, "not_independent", independent)
    monkeypatch.setattr(corrections_app, "served_to", served)
    monkeypatch.setattr(corrections_app, "served_outcomes", lambda row: [])
    monkeypatch.setattr(corrections_app, "served_reports", lambda row: [])
    monkeypatch.setattr(corrections_store, "latest", latest)
    monkeypatch.setattr(corrections_apply, "_check_plan", lambda *_: None)
    monkeypatch.setattr(corrections_apply, "_accept", accept)
    monkeypatch.setattr(corrections_apply, "KnowledgeCorrectionsApplyOutput", dict)
    monkeypatch.setattr("server.core.leases.holding", claim)
    monkeypatch.setattr(plans, "item_write", lambda *_, **__: SimpleNamespace())
    monkeypatch.setattr(plan_rules, "references", lambda *_: [])
    monkeypatch.setattr(write, "handle_memory_set", put)
    monkeypatch.setattr(promote, "handle_memory_promote", promoted)
    monkeypatch.setattr(audit, "emit", emit)
    body = KnowledgeCorrectionsApplyInput(
        org=ORG, namespace=NS, correction_id="cor-" + "0" * 20 + "-01", approved_sha256="a" * 64
    )
    with from_peer():
        await corrections_apply.handle_knowledge_corrections_apply(body)
    assert stamped == [("memory.set", reviewer), ("memory.promote", reviewer)]
