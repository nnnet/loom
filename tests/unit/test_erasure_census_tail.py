"""The residue census runs whether or not the steps did, a
failed saga names its step, the recovery worker's terminal row keeps both,
and `loom.entity_vectors` joins the saga and the census. CH-free, but for the count
of a curator's draft whose report is gone, which runs the census's statement on
clickhouse-local."""

from __future__ import annotations

import argparse
import json
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

import server.erasure.app.saga as h
from server.erasure.api.erasure import ErasureRequestInput
from server.erasure.app import saga_steps
from server.erasure.store import census as erasure_census
from server.erasure.store import health as erasure_health
from server.erasure.store import ledger as erasure_ledger
from server.erasure.store import mutations as erasure_mutations
from server.erasure.store import stamped as stamped_rows
from server.erasure.store import steps_graph as graph_steps
from server.erasure.store import steps_ledgers as ledger_steps
from server.erasure.store import steps_lineage as lineage_steps
from server.erasure.store import steps_living_documents as living_steps
from server.erasure.store import steps_memory as memory_steps
from server.memory.domain import curator as curator_codes
from server.memory.domain.definitions import CURATOR_DRAFT_KIND
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run

pytestmark = pytest.mark.usefixtures("no_mirrors")


class _CH:
    """Records every statement; counts come from `count`, mutations poll done."""

    def __init__(self, count: int = 3, rows: list[dict[str, Any]] | None = None) -> None:
        self.count = count
        self.rows = rows or []  # every read but a system.mutations poll
        self.queries: list[tuple[str, dict[str, Any]]] = []
        self.commands: list[tuple[str, dict[str, Any]]] = []

    async def query_one(self, sql, params=None):
        self.queries.append((" ".join(sql.split()), dict(params or {})))
        return {"n": self.count}

    async def query_all(self, sql, params=None):
        if "startsWith(t.name, '_provider_rebuild_')" in sql or "'consolidated'" in sql:
            return []
        if "system.mutations" not in sql:
            return self.rows
        return [{"mutation_id": "m", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}]

    async def execute(self, sql, params=None):
        self.commands.append((" ".join(sql.split()), dict(params or {})))


def _now():
    return h.datetime.now(h.UTC).replace(tzinfo=None)


async def _run(
    monkeypatch,
    *,
    saga,
    scope_type="namespace_list",
    scope_value='{"namespaces": ["lme-1", "lme-2"]}',
    census=None,
    audits: list[dict[str, Any]] | None = None,
):
    """Drive `run_saga` with a fake namespace saga, recording the order of the
    census, the checkpoints and the audit rows (each row's arguments into `audits`)."""
    calls: list[str] = []
    checkpoints: list[dict[str, Any]] = []

    async def fake_checkpoint(**kw):
        calls.append(f"checkpoint:{kw.get('status')}")
        checkpoints.append(kw)

    async def fake_emit(**kw):
        calls.append(f"audit:{kw.get('event_type')}")
        if audits is not None:
            audits.append(kw)

    async def fake_census(org, st, sv, *, ch=None, spellings=()):
        calls.append(f"census:{st}")
        if census is not None:
            return census(org, st, sv)
        return {"loom.memory": 0, "loom.entity_edges": 177999, "loom.entity_vectors": 12}

    async def fake_saga(org, namespace, *, completed, row, verify=None, external=True):
        calls.append("saga")
        return await saga(org, namespace, completed=completed, row=row, verify=verify)

    monkeypatch.setattr(h, "_saga_namespace", fake_saga)
    monkeypatch.setattr(h, "checkpoint", fake_checkpoint)
    monkeypatch.setattr(h.audit, "emit", fake_emit)
    monkeypatch.setattr(erasure_census, "residue_census", fake_census)
    monkeypatch.setattr(erasure_census, "table_residue", fake_census)
    inp = ErasureRequestInput(
        org="o", scope_type=scope_type, scope_value=scope_value, requester="t"
    )
    out = await h.run_saga(
        input=inp,
        row={"id": "e1", "actor": "human:t"},
        erasure_id="e1",
        requested_at=_now(),
        previously_completed=set(),
    )
    return out, calls, checkpoints


async def _failing_external_step(org, namespace, *, completed, row, verify=None):
    """Two green steps, then the external step dies with an EMPTY message —
    the shape of the eight abandoned sagas."""
    results = []
    for name in ("memory.tombstone", "entity_graph.delete"):

        async def _ok() -> int:
            return 5

        results.append(await h._do_step(step_name=name, step_fn=_ok, completed=completed, row=row))

    async def _boom() -> int:
        raise RuntimeError("")

    results.append(
        await h._do_step(
            step_name="external.delete_namespace", step_fn=_boom, completed=completed, row=row
        )
    )
    return results


async def test_the_census_runs_after_a_step_failure_and_before_the_failed_checkpoint(
    monkeypatch,
) -> None:
    out, calls, checkpoints = await _run(monkeypatch, saga=_failing_external_step)
    assert out.status == "failed"
    # ordering: the step checkpoints, the failing step, THEN the census, THEN the terminal row
    assert calls == [
        "saga",
        "checkpoint:in_progress",
        "checkpoint:in_progress",
        "census:namespace",
        "checkpoint:failed",
        "audit:erasure.failed",
    ]
    terminal = checkpoints[-1]
    # the reason is the step's, not the census's
    assert terminal["failure_reason"] == "external.delete_namespace: RuntimeError"
    assert out.failure_reason == "external.delete_namespace: RuntimeError"
    # …and the verify columns are on the same row
    assert terminal["extra"]["residue_count"] == 178011
    assert json.loads(terminal["extra"]["residue"]) == {
        "loom.entity_edges": 177999,
        "loom.entity_vectors": 12,
    }
    assert terminal["extra"]["verified_at"] is not None
    assert out.residue_count == 178011 and out.verified_at is not None
    # the green steps stay green for the resume; the failed one is not among them
    assert terminal["steps_completed"] == ["entity_graph.delete", "memory.tombstone"]
    assert out.steps_completed == ["entity_graph.delete", "memory.tombstone"]
    assert (
        "verify.residue" not in terminal["steps_completed"]
    )  # the tail is evidence, not a completed step


async def test_a_step_error_names_its_step_even_with_a_message(monkeypatch) -> None:
    async def saga(org, namespace, *, completed, row, verify=None):
        async def _boom() -> int:
            raise ValueError("Network Error: Timeout on reading data from socket")

        await h._do_step(step_name="memory.tombstone", step_fn=_boom, completed=completed, row=row)
        return []

    audits: list[dict[str, Any]] = []
    out, _calls, checkpoints = await _run(monkeypatch, saga=saga, audits=audits)
    # the driver's text (a statement, an address) stays in the log; the requester
    # reads the step and the error's kind
    assert checkpoints[-1]["failure_reason"] == "memory.tombstone: ValueError"
    (failed,) = [a for a in audits if a["event_type"] == "erasure.failed"]
    assert failed["subject"]["error"] == "memory.tombstone: ValueError"
    err = saga_steps.ErasureStepError("x.step", KeyError("k"))
    assert (
        err.step == "x.step" and isinstance(err.cause, KeyError) and str(err) == "x.step: KeyError"
    )


async def test_the_tail_does_not_rerun_a_census_the_verify_step_already_did(monkeypatch) -> None:
    async def saga(org, namespace, *, completed, row, verify=None):
        # the real verify step: fills the holder and raises on residue
        return [
            await h._do_step(
                step_name="verify.residue",
                step_fn=lambda: saga_steps._step_verify_residue(
                    org, "namespace", namespace, verify
                ),
                completed=completed,
                row=row,
            )
        ]

    out, calls, checkpoints = await _run(monkeypatch, saga=saga)
    assert calls.count("census:namespace") == 1  # once, by the step; the tail saw a full holder
    assert checkpoints[-1]["failure_reason"].startswith(
        "verify.residue: ErasureResidueError: residue after erasure"
    )
    assert checkpoints[-1]["extra"]["residue_count"] == 178011


async def test_a_census_that_fails_in_the_tail_leaves_the_step_reason_alone(monkeypatch) -> None:
    def broken(org, st, sv):
        raise RuntimeError("Code: 241. MEMORY_LIMIT_EXCEEDED")

    out, calls, checkpoints = await _run(monkeypatch, saga=_failing_external_step, census=broken)
    assert out.status == "failed"
    assert checkpoints[-1]["failure_reason"] == "external.delete_namespace: RuntimeError"
    assert checkpoints[-1]["extra"] == {} and out.verified_at is None


async def test_a_completed_saga_reports_its_completed_steps(monkeypatch) -> None:
    async def saga(org, namespace, *, completed, row, verify=None):
        async def _ok() -> int:
            return 1

        await h._do_step(step_name="memory.tombstone", step_fn=_ok, completed=completed, row=row)
        return []

    out, calls, _ = await _run(monkeypatch, saga=saga)
    assert out.status == "completed" and out.steps_completed == ["memory.tombstone"]
    assert not any(c.startswith("census") for c in calls)  # no failure → no tail


async def test_a_user_scope_tail_counts_by_user(monkeypatch) -> None:
    async def saga(org, namespace, *, completed, row, verify=None):
        raise AssertionError("not the user saga")

    calls: list[str] = []

    async def fake_user_saga(org, user_id, *, completed, row, verify=None):
        async def _boom() -> int:
            raise RuntimeError("x")

        await h._do_step(step_name="memory.tombstone", step_fn=_boom, completed=completed, row=row)
        return []

    async def fake_census(org, st, sv, *, ch=None, spellings=()):
        calls.append(f"{st}:{sv}")
        counted_to.append(erasure_mutations.recorded_at())
        return {"loom.memory": 0}

    async def noop(**kw):
        return None

    async def spellings(org, user_id):
        return [user_id]

    counted_to: list[Any] = []
    # Not now: outside the saga's scope `recorded_at()` is the present second.
    recorded = h.datetime(2026, 3, 4, 5, 6, 7)

    monkeypatch.setattr(h, "_saga_user_id", fake_user_saga)
    monkeypatch.setattr(h, "checkpoint", noop)
    monkeypatch.setattr("server.erasure.app.saga_steps.folded_spellings", spellings)
    monkeypatch.setattr(h.audit, "emit", noop)
    monkeypatch.setattr(erasure_census, "residue_census", fake_census)
    monkeypatch.setattr(erasure_census, "table_residue", fake_census)
    inp = ErasureRequestInput(org="o", scope_type="user_id", scope_value="alice", requester="t")
    out = await h.run_saga(
        input=inp,
        row={"actor": "human:t"},
        erasure_id="e2",
        requested_at=recorded,
        previously_completed=set(),
    )
    assert out.status == "failed" and calls == ["user_id:alice"]
    # The census counts a user's read receipts up to when the erasure was recorded.
    assert counted_to == [recorded]


# ---------------------------------------------------------------------------
# the recovery worker's terminal row
# ---------------------------------------------------------------------------


_DRIVER_TEXT = "Code: 210. Connection refused (ch-internal-7:9440) ALTER TABLE loom.memory"


def _ledger_row(**over) -> dict[str, Any]:
    row = {
        "id": "e9",
        "org": "o",
        "scope_type": "namespace_list",
        "scope_value": '{"namespaces": ["lme-1"], "external": true}',
        "requester": "cli",
        "actor": "",
        "urgency": "normal",
        "attempts": 4,
        "steps_completed": ["memory.tombstone"],
        "requested_at": _now(),
        "failure_reason": "external.delete_namespace: ErasureBackendError: x transport error",
    }
    row.update(over)
    return row


async def test_the_terminal_row_keeps_the_last_step_reason_and_the_verify_columns(
    monkeypatch,
) -> None:
    from server.erasure.workers import recovery as w

    checkpoints: list[dict[str, Any]] = []
    audits: list[dict[str, Any]] = []
    verified_at = _now()

    async def fake_run_saga(
        *, input, row, erasure_id, requested_at, previously_completed, residue=None
    ):
        # the attempt completed one more step, then died on the external step,
        # and its tail counted residue
        return SimpleNamespace(
            status="failed",
            steps=[],
            residue_count=41,
            residue={"loom.entity_edges": 41},
            verified_at=verified_at,
            failure_reason="external.delete_namespace: ErasureBackendError",
            steps_completed=["entity_graph.delete", "memory.tombstone"],
            census=None,
        )

    async def fake_checkpoint(**kw):
        checkpoints.append(kw)

    async def fake_emit(**kw):
        audits.append(kw)

    monkeypatch.setattr(h, "run_saga", fake_run_saga)
    monkeypatch.setattr(h, "checkpoint", fake_checkpoint)
    monkeypatch.setattr(w.audit, "emit", fake_emit)
    res = w.RecoveryResult()
    ledger_row = _ledger_row()
    await w._recover_one(row=ledger_row, cfg=w.RecoveryConfig(max_attempts=5), result=res)
    assert res.failed_permanently == 1 and len(checkpoints) == 1
    t = checkpoints[0]
    assert t["status"] == "failed" and t["row"]["attempts"] == 5
    # the terminal row carries the columns every saga row carries
    assert t["row"] == h.request_row_template(
        erasure_id="e9",
        input=h.input_from_ledger_row(ledger_row),
        actor="",  # the ledger row names no actor, and the terminal row keeps none
        requested_at=ledger_row["requested_at"],
        attempts=5,
    )
    assert t["failure_reason"] == (
        "max_attempts (5) exceeded; last: external.delete_namespace: ErasureBackendError"
    )
    assert t["steps_completed"] == [
        "entity_graph.delete",
        "memory.tombstone",
    ]  # this attempt's, not the stale set
    assert t["extra"] == {
        "residue_count": 41,
        "verified_at": verified_at,
        "residue": '{"loom.entity_edges": 41}',
        "census": "",  # the saga's output carried none
    }
    assert audits[-1]["event_type"] == "erasure.abandoned"
    assert audits[-1]["subject"]["last_error"] == "external.delete_namespace: ErasureBackendError"
    assert audits[-1]["subject"]["residue_count"] == 41


async def test_the_terminal_row_falls_back_to_the_ledgers_reason_when_the_saga_raises(
    monkeypatch,
) -> None:
    from server.erasure.workers import recovery as w

    checkpoints: list[dict[str, Any]] = []

    async def fake_run_saga(**kw):
        raise RuntimeError("client disconnected")

    async def fake_checkpoint(**kw):
        checkpoints.append(kw)

    async def fake_emit(**kw):
        return None

    monkeypatch.setattr(h, "run_saga", fake_run_saga)
    monkeypatch.setattr(h, "checkpoint", fake_checkpoint)
    monkeypatch.setattr(w.audit, "emit", fake_emit)
    res = w.RecoveryResult()
    await w._recover_one(row=_ledger_row(), cfg=w.RecoveryConfig(max_attempts=5), result=res)
    t = checkpoints[0]
    # the requester reads the kind; the text is in the server log
    assert t["failure_reason"] == "max_attempts (5) exceeded; last: RuntimeError"
    assert t["extra"] == {} and t["steps_completed"] == ["memory.tombstone"]
    assert res.errors and res.errors[0]["error"] == "RuntimeError: client disconnected"


async def test_a_saga_that_completes_on_its_last_attempt_is_not_abandoned(monkeypatch) -> None:
    from server.erasure.workers import recovery as w

    checkpoints: list[dict[str, Any]] = []
    audits: list[str] = []

    async def fake_run_saga(**kw):
        return SimpleNamespace(
            status="completed",
            steps=[],
            residue_count=0,
            residue={},
            verified_at=_now(),
            failure_reason="",
            steps_completed=["a"],
        )

    async def fake_checkpoint(**kw):
        checkpoints.append(kw)

    async def fake_emit(**kw):
        audits.append(kw["event_type"])

    monkeypatch.setattr(h, "run_saga", fake_run_saga)
    monkeypatch.setattr(h, "checkpoint", fake_checkpoint)
    monkeypatch.setattr(w.audit, "emit", fake_emit)
    res = w.RecoveryResult()
    await w._recover_one(row=_ledger_row(), cfg=w.RecoveryConfig(max_attempts=5), result=res)
    assert res.completed == 1 and res.failed_permanently == 0
    assert checkpoints == [] and audits == ["erasure.recovered"]


async def test_a_failed_abandonment_write_does_not_stop_the_next_sagas_recovery(
    monkeypatch,
) -> None:
    """The permanent-fail checkpoint and audit sit outside the saga's own
    try; before, one failed write there ended the pass and every saga after
    it in the batch waited for the next interval."""
    from server.erasure.store import ledger as erasure_ledger
    from server.erasure.workers import recovery as w
    from server.workers import pass_context

    async def fake_stuck(**kw):
        return [_ledger_row(id="e1"), _ledger_row(id="e2", attempts=0)]

    ran: list[str] = []

    async def fake_run_saga(*, erasure_id, **kw):
        ran.append(erasure_id)
        return SimpleNamespace(
            status="completed" if erasure_id == "e2" else "failed",
            steps=[],
            residue_count=0,
            residue={},
            verified_at=_now(),
            failure_reason="x",
            steps_completed=[],
        )

    async def failing_checkpoint(**kw):
        raise RuntimeError("insert timed out")

    async def fake_emit(**kw):
        return None

    async def none_exhausted(**kw):
        return []

    monkeypatch.setattr(erasure_ledger, "list_stuck_in_progress", fake_stuck)
    monkeypatch.setattr(erasure_ledger, "list_unabandoned_exhausted", none_exhausted)
    monkeypatch.setattr(h, "run_saga", fake_run_saga)
    monkeypatch.setattr(h, "checkpoint", failing_checkpoint)
    monkeypatch.setattr(w.audit, "emit", fake_emit)
    ctx = pass_context.begin("erasure_recovery")
    try:
        res = await w.run_pass(w.RecoveryConfig(max_attempts=5))
    finally:
        pass_context.clear()
    assert ran == ["e1", "e2"] and res.completed == 1
    assert res.errors[-1]["erasure_id"] == "e1" and ctx.count == 1


async def test_a_saga_whose_abandonment_never_landed_is_abandoned_next_pass(
    monkeypatch,
) -> None:
    """Fail closed: the last attempt failed and its terminal write failed
    too. The row is past the attempts budget the stuck scan reads within;
    the next pass writes the audit row and then the terminal checkpoint,
    carrying the verify columns the saga already stored, without re-running
    the saga."""
    from server.erasure.store import ledger as erasure_ledger
    from server.erasure.workers import recovery as w

    verified_at = _now()
    # a saga that failed before the upgrade stored the driver's text after the kind
    stored = _ledger_row(
        attempts=5,
        residue_count=3,
        residue='{"loom.memory": 3}',
        verified_at=verified_at,
        failure_reason=f"external.delete_namespace: ErasureBackendError: {_DRIVER_TEXT}",
    )
    order: list[str] = []
    subjects: list[dict[str, Any]] = []
    checkpoints: list[dict[str, Any]] = []

    async def no_stuck(**kw):
        return []

    async def exhausted(**kw):
        assert kw["max_attempts"] == 5
        return [stored]

    async def no_saga(**kw):
        raise AssertionError("an exhausted saga is not re-run")

    async def fake_emit(**kw):
        order.append(kw["event_type"])
        subjects.append(kw["subject"])

    async def fake_checkpoint(**kw):
        order.append("checkpoint")
        checkpoints.append(kw)

    monkeypatch.setattr(erasure_ledger, "list_stuck_in_progress", no_stuck)
    monkeypatch.setattr(erasure_ledger, "list_unabandoned_exhausted", exhausted)
    monkeypatch.setattr(h, "run_saga", no_saga)
    monkeypatch.setattr(h, "checkpoint", fake_checkpoint)
    monkeypatch.setattr(w.audit, "emit", fake_emit)
    res = await w.run_pass(w.RecoveryConfig(max_attempts=5))
    assert order == ["erasure.abandoned", "checkpoint"]  # the marker lands last
    (t,) = checkpoints
    assert t["failure_reason"].startswith(erasure_ledger.ABANDONED_REASON_PREFIX)
    assert t["failure_reason"].endswith("last: external.delete_namespace: ErasureBackendError")
    assert subjects[-1]["last_error"] == "external.delete_namespace: ErasureBackendError"
    assert t["row"]["attempts"] == 5 and t["steps_completed"] == ["memory.tombstone"]
    assert t["extra"] == {
        "residue_count": 3,
        "residue": '{"loom.memory": 3}',
        "verified_at": verified_at,
    }
    assert res.failed_permanently == 1


def test_an_exhausted_row_without_a_census_abandons_with_no_verify_columns() -> None:
    """A saga that never reached the census has no verify columns to carry:
    its terminal row writes none, rather than a `residue_count = 0` that
    would read as verified."""
    from server.erasure.workers import recovery as w

    unverified = _ledger_row(attempts=5, residue_count=0, residue="", verified_at=None)
    assert w._ledger_verify(unverified) == {}
    verified_at = _now()
    partial = _ledger_row(attempts=5, verified_at=verified_at)  # no residue columns read
    assert w._ledger_verify(partial) == {"verified_at": verified_at}


@pytest.mark.parametrize("ch_residue", [{"loom.memory": 3}, {}], ids=["residue", "clean"])
async def test_a_failed_saga_with_postgres_down_records_what_its_census_counted(
    monkeypatch, ch_residue: dict[str, int]
) -> None:
    """The failed checkpoint keeps the ClickHouse residue its tail found, unverified, and
    writes no census at all when it found nothing."""

    async def pg_down(*_: Any, **__: Any) -> dict[str, int]:
        raise ConnectionError("the authority is unreachable")

    monkeypatch.setattr(erasure_census, "pg_residue", pg_down)
    out, _, checkpoints = await _run(
        monkeypatch, saga=_failing_external_step, census=lambda *_: dict(ch_residue)
    )
    assert out.status == "failed" and out.verified_at is None
    # residue kept as evidence; no receipt, as the authority went uncounted
    kept = {
        "residue_count": 3,
        "verified_at": None,
        "residue": '{"loom.memory": 3}',
        "census": "",
    }
    assert checkpoints[-1]["extra"] == (kept if ch_residue else {})


def test_a_census_that_left_a_store_uncounted_keeps_the_residue_it_found() -> None:
    """No `verified_at`, as a store could not be counted, but residue found: the terminal
    row keeps it, from the ledger and from a saga's output alike."""
    from server.erasure.api.erasure import ErasureRequestOutput
    from server.erasure.workers import recovery as w

    uncounted = _ledger_row(attempts=5, residue_count=3, residue='{"loom.memory": 3}')
    kept = {"residue_count": 3, "residue": '{"loom.memory": 3}', "verified_at": None}
    # A ledger row read without a census column carries none forward.
    assert w._ledger_verify(uncounted | {"verified_at": None}) == kept
    out = ErasureRequestOutput.model_construct(
        residue_count=3, residue={"loom.memory": 3}, verified_at=None
    )
    # An uncounted store: no receipt.
    assert h.verify_columns_from_output(out) == kept | {"census": ""}
    assert h.verify_columns_from_output(out.model_copy(update={"residue_count": 0})) == {}


def test_the_exhausted_scan_skips_abandoned_rows() -> None:
    import inspect

    from server.erasure.store import ledger as erasure_ledger

    src = inspect.getsource(erasure_ledger.list_unabandoned_exhausted)
    assert "attempts >= {ma:UInt16}" in src
    assert "NOT startsWith(failure_reason, {pfx:String})" in src
    assert erasure_ledger.ABANDONED_REASON_PREFIX == "max_attempts ("


def test_the_stuck_scan_reads_the_ledgers_reason() -> None:
    import inspect

    src = inspect.getsource(erasure_ledger.list_stuck_in_progress)
    assert "failure_reason" in src.split("FROM loom.erasure_requests")[0]


# ---------------------------------------------------------------------------
# entity_vectors joins the saga and the census
# ---------------------------------------------------------------------------


def test_entity_vectors_is_in_the_census_for_both_scopes() -> None:
    assert "loom.entity_vectors" in erasure_census.census_tables("namespace")
    assert "loom.entity_vectors" in erasure_census.census_tables("user_id")
    # every table an erasure deletes lightweight and reads by namespace is counted
    for t in erasure_mutations.LIGHTWEIGHT_PURGE_TABLES - {
        "loom.chunks",
        "loom.code_chunks",
        "loom.code_summaries",
        "loom.conversation_embeddings",
        "loom.document_rules",  # configuration its step deletes, uncounted (STEP_ONLY_TABLES)
        "loom.embedding_cache",  # deleted org-wide, uncounted: traffic refills it
        "loom.erasure_hold_waits",  # held addresses an erasure skipped (STEP_ONLY_TABLES)
        "loom.instance_transfer_parts",  # dropped with its transfer, counted by its org rows
        "loom.instance_transfers",
    }:
        assert t in erasure_census.census_tables("namespace"), t


def test_code_hook_events_are_counted_in_both_scopes_and_deleted_lightweight() -> None:
    assert "loom.code_hook_events" in erasure_census.census_tables("namespace")
    assert "loom.code_hook_events" in erasure_census.census_tables("user_id")
    assert "loom.code_hook_events" in erasure_mutations.LIGHTWEIGHT_PURGE_TABLES
    # the two code telemetry MergeTree tables keep their mutation
    assert not {"loom.code_search_trace", "loom.code_search_outcome"} & (
        erasure_mutations.LIGHTWEIGHT_PURGE_TABLES
    )


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_census_counts_a_draft_of_an_erased_report(tmp_path) -> None:
    """Fails when a draft stored by a pass that raced the erasure is not residue: the
    census would pass with the answer to an erased report still in the review queue,
    and no step would be reopened to remove it. A draft whose report is held, and a
    decided one that already lost its text, are not counted."""

    def draft(n: int, report_id: str, value: str = '"a drafted answer"') -> str:
        return (
            f"('o', 'ns', '00000000-0000-0000-0000-00000000000{n}', '{value}', "
            f"'{CURATOR_DRAFT_KIND}', '{curator_codes.report_source(report_id)}', 'pending', 1)"
        )

    run(
        [
            ddl("learnings_queue"),
            ddl("learnings_supporters"),
            ddl("knowledge_reports"),
            "INSERT INTO loom.learnings_queue (org, namespace, candidate_id, proposed_value, "
            "source_kind, source_resource_id, status, version) VALUES "
            + ", ".join([draft(1, "erased"), draft(2, "held"), draft(3, "erased-before", "")]),
            "INSERT INTO loom.knowledge_reports (org, namespace, report_id, version, kind) "
            "VALUES ('o', 'ns', 'held', 1, 'missing')",
        ],
        "SELECT 1",
        path=tmp_path,
    )

    class _Local(_CH):
        """The census's count of the review queue runs on the tables above; every
        other table counts none."""

        async def query_one(self, sql, params=None):
            if "FROM loom.learnings_queue" not in sql:
                return {"n": 0}
            named = {k: v for k, v in (params or {}).items() if f"{{{k}:" in sql}
            return run([], sql, named, path=tmp_path)[0]

    residue = await erasure_census.table_residue(
        "o", "user_id", "alice", ch=_Local(rows=[]), spellings=["alice"]
    )
    assert residue["loom.learnings_queue"] == 1
    assert "learnings_queue.delete" in erasure_census.steps_to_reopen(residue, "user_id")


def test_the_namespace_census_counts_a_code_answer_row_holding_only_its_question() -> None:
    # an abstain's negative entry has no answer, citations or memory keys
    sub = next(s for s in erasure_census._CENSUS if s.table == "loom.code_answers")
    assert sub.ns_pred is not None and "question != ''" in sub.ns_pred


async def test_entity_vectors_delete_is_lightweight() -> None:
    ch = _CH(count=7)
    n = await graph_steps.delete_entity_vectors_by_namespace("o", ["lme-1", "lme-2"], ch=ch)
    assert n == 7
    csql, cparams = ch.queries[0]
    assert (
        "FROM loom.entity_vectors WHERE org = {org:String} AND namespace IN {ns:Array(String)}"
        in csql
    )
    assert "FINAL" not in csql and cparams["ns"] == ["lme-1", "lme-2"]
    msql, _ = ch.commands[0]
    assert msql.startswith("DELETE FROM loom.entity_vectors")
    assert "namespace IN {ns:Array(String)}" in msql and "ALTER TABLE" not in msql

    ch = _CH(count=0)
    assert (
        await graph_steps.delete_entity_vectors_by_namespace("o", "lme-1", ch=ch) == 0
        and ch.commands == []
    )


async def test_entity_vectors_delete_by_user_reaches_both_identities() -> None:
    ch = _CH(count=2, rows=[{"namespace": "ns", "memory_key": "k"}])
    await graph_steps.delete_entity_vectors_by_user("o", "alice", ch=ch)
    msql, params = ch.commands[0]
    assert msql.startswith("DELETE FROM loom.entity_vectors")
    assert "user_id = {uid:String}" in msql and params["uid"] == "alice"
    assert "(namespace, memory_key) IN {keys:Array(Tuple(String, String))}" in msql
    assert params["keys"] == [("ns", "k")] and "SELECT" not in msql
    # a user with no memory keys still loses the vectors stamped with their id
    ch = _CH(count=2)
    await graph_steps.delete_entity_vectors_by_user("o", "alice", ch=ch)
    ((msql, params),) = ch.commands
    assert params["uid"] == "alice" and params["keys"] == []


async def test_the_graph_deletes_of_narrow_tables_stay_alter_delete() -> None:
    ch = _CH(count=2)
    await graph_steps.delete_entity_graph_by_namespace("o", "lme-1", ch=ch)
    assert all(c[0].startswith("ALTER TABLE") for c in ch.commands)


def _record_steps(monkeypatch) -> list[str]:
    calls: list[str] = []

    async def fake_do_step(*, step_name, step_fn, completed, row, **kw):
        calls.append(step_name)
        return SimpleNamespace(step=step_name, rows_affected=0)

    monkeypatch.setattr(h, "_do_step", fake_do_step)
    return calls


async def _async_noop(*a, **kw):
    return None


async def test_entity_vectors_delete_sits_beside_the_graph_steps(monkeypatch) -> None:
    calls = _record_steps(monkeypatch)
    await h._saga_namespace("o", ["lme-1"], completed=set(), row={}, external=False)
    assert calls.index("entity_vectors.delete") == calls.index("entity_graph.delete") + 1, calls
    assert calls[-1] == "verify.residue"

    import server.erasure.app.backends as eb

    monkeypatch.setattr(eb, "all_backends", list)
    monkeypatch.setattr("server.core.namespace_write_marks.bump", _async_noop)
    calls = _record_steps(monkeypatch)
    await h._saga_user_id("o", "alice", completed=set(), row={})
    # the user saga's graph rows and communities go in graph_links.delete, which reads
    # ownership from the links first
    assert "entity_graph.delete" not in calls and "entity_communities.delete" not in calls
    # the prune between them reads the names the links below still hold
    assert calls.index("entity_vectors.delete") == calls.index("entity_names.prune") - 1
    assert calls.index("entity_names.prune") == calls.index("graph_links.delete") - 1
    assert calls[-1] == "verify.residue"


# ---------------------------------------------------------------------------
# the operator CLI and the compliance bench
# ---------------------------------------------------------------------------


def test_re_verify_input_rewrites_external_only_for_a_namespace_list() -> None:
    from server.cli import hygiene

    row = _ledger_row()
    inp = hygiene._re_verify_input(row, skip_external=True)
    assert inp.external is False
    assert json.loads(inp.scope_value) == {"namespaces": ["lme-1"], "external": False}
    kept = hygiene._re_verify_input(row, skip_external=False)
    assert kept.external is True and kept.scope_value == row["scope_value"]
    with pytest.raises(ValueError, match="namespace_list"):
        hygiene._re_verify_input(
            _ledger_row(scope_type="namespace", scope_value="ns"), skip_external=True
        )
    assert hygiene._re_verify_scope(_ledger_row(scope_type="user_id", scope_value="alice")) == (
        "user_id",
        "alice",
        True,
    )
    one_ns = _ledger_row(scope_type="namespace", scope_value="ns")
    assert hygiene._re_verify_scope(one_ns) == ("namespace", "ns", True)


async def test_re_verify_run_lists_censuses_and_resumes_from_the_checkpoint(monkeypatch) -> None:
    from server.cli import hygiene

    calls: list[Any] = []
    # Not now: outside the scope `recorded_at()` is the present second.
    recorded = h.datetime(2026, 3, 4, 5, 6, 7)
    row = _ledger_row(attempts=5, requested_at=recorded)

    async def fake_list(*, org=None, ch=None):
        calls.append(("list", org))
        return [row]

    async def fake_census(org, st, sv, *, ch=None, spellings=()):
        calls.append(("census", st, sv, erasure_mutations.recorded_at()))
        return {"loom.entity_edges": 3, "loom.memory": 0}

    async def fake_counts(*, ch=None):
        return {"orphan_entity_vectors": 0, "orphan_graph_namespaces": 0}

    async def fake_run_saga(
        *,
        input,
        row,
        erasure_id,
        requested_at,
        previously_completed,
        residue=None,
        resumes_abandoned,
    ):
        calls.append(
            ("resume", erasure_id, row["attempts"], sorted(previously_completed), input.external)
        )
        return SimpleNamespace(
            status="completed",
            steps=[],
            residue_count=0,
            residue={},
            verified_at=_now(),
            failure_reason="",
            steps_completed=[],
        )

    monkeypatch.setattr(erasure_ledger, "list_failed_requests", fake_list)
    monkeypatch.setattr(erasure_census, "residue_census", fake_census)
    monkeypatch.setattr(erasure_census, "table_residue", fake_census)
    monkeypatch.setattr(erasure_health, "integrity_counts", fake_counts)
    monkeypatch.setattr(h, "run_saga", fake_run_saga)
    args = argparse.Namespace(
        org="o",
        id=None,
        resume=False,
        skip_external=False,
        orphan_graph=False,
        erase=False,
        batch=200,
        show=20,
        requester="t",
        purge=False,
        completed_since=None,
    )
    assert await hygiene._re_verify_run(object(), args) == 1  # residue found, nothing resumed
    # as the saga counted: up to when the erasure was recorded
    assert calls == [("list", "o"), ("census", "namespace", ["lme-1"], recorded)]

    calls.clear()
    args.resume = True
    args.skip_external = True
    assert await hygiene._re_verify_run(object(), args) == 0
    assert calls[-1] == (
        "resume",
        "e9",
        6,
        ["memory.tombstone"],
        False,
    )  # past the worker's budget, loom-only


async def test_re_verify_run_fails_when_a_store_cannot_be_read(monkeypatch, capsys) -> None:
    """No ClickHouse residue is no verdict while Postgres cannot be counted: the run says
    so and exits 1."""
    from server.cli import hygiene

    async def fake_list(*, org=None, ch=None):
        return [_ledger_row(attempts=5)]

    async def no_tables(org, st, sv, *, ch=None, spellings=()):
        return {"loom.memory": 0}

    async def pg_down(*args: Any, **kw: Any) -> dict[str, int]:
        raise ConnectionError("the authority is unreachable")

    async def fake_counts(*, ch=None):
        return {"orphan_entity_vectors": 0, "orphan_graph_namespaces": 0}

    monkeypatch.setattr(erasure_ledger, "list_failed_requests", fake_list)
    monkeypatch.setattr(erasure_census, "table_residue", no_tables)
    monkeypatch.setattr(erasure_census, "pg_residue", pg_down)
    monkeypatch.setattr(erasure_health, "integrity_counts", fake_counts)
    args = argparse.Namespace(
        org="o",
        id=None,
        resume=False,
        skip_external=False,
        orphan_graph=False,
        erase=False,
        batch=200,
        show=20,
        requester="t",
        purge=False,
        completed_since=None,
    )
    assert await hygiene._re_verify_run(object(), args) == 1
    assert "postgres: could not be read (ConnectionError" in capsys.readouterr().out


async def test_re_verify_orphan_graph_lists_and_erases_in_loom_only_sagas(
    monkeypatch, capsys
) -> None:
    from server.cli import hygiene

    calls: list[Any] = []

    async def fake_list(*, org=None, ch=None):
        return []

    async def fake_orphans(*, org=None, ch=None):
        return [{"org": org, "namespace": f"lme-{i}", "edges": 10 - i} for i in range(3)]

    async def fake_counts(*, ch=None):
        return {"orphan_entity_vectors": 5, "orphan_graph_namespaces": 3}

    async def fake_erase(inp):
        calls.append((inp.scope_type, json.loads(inp.scope_value), inp.external))
        return SimpleNamespace(erasure_id="x", status="completed", steps=[], residue_count=0)

    monkeypatch.setattr(erasure_ledger, "list_failed_requests", fake_list)
    monkeypatch.setattr(erasure_health, "orphan_graph_namespaces", fake_orphans)
    monkeypatch.setattr(erasure_health, "integrity_counts", fake_counts)
    monkeypatch.setattr("server.erasure.app.handlers.handle_erasure_request", fake_erase)
    args = argparse.Namespace(
        org="o",
        id=None,
        resume=False,
        skip_external=False,
        orphan_graph=True,
        erase=False,
        batch=2,
        show=20,
        requester="t",
        purge=False,
        completed_since=None,
    )
    # Ordinary deletes leave orphan graphs too: the listing is no failure and no prompt.
    assert await hygiene._re_verify_run(object(), args) == 0
    assert calls == []
    out = capsys.readouterr().out
    assert "nobody asked to erase" in out
    assert "restorable memories" in out
    args.erase = True
    assert await hygiene._re_verify_run(object(), args) == 0
    assert calls == [
        ("namespace_list", {"namespaces": ["lme-0", "lme-1"], "external": False}, False),
        ("namespace_list", {"namespaces": ["lme-2"], "external": False}, False),
    ]
    args.org = ""
    assert await hygiene._re_verify_run(object(), args) == 2


def _completed_args(since: Any, *, resume: bool = False) -> argparse.Namespace:
    return argparse.Namespace(
        org="o",
        id=None,
        resume=resume,
        skip_external=False,
        orphan_graph=False,
        erase=False,
        batch=200,
        show=20,
        requester="t",
        purge=False,
        completed_since=since,
    )


async def _no_orphan_links(org, st, sv, *, verified_at, ch=None):
    return {"loom.entity_triple_rows": 0, "loom.entity_edge_rows": 0}


async def _no_failed_sagas(*, org=None, ch=None):
    return []


def _no_shared_history(monkeypatch) -> None:
    """The scope holds no row of the history of shared copies: the count is 0 and each
    bounded step deletes nothing."""

    async def none_counted(org, st, sv, *, verified_at, ch=None):
        return 0

    async def none_deleted(org, scope, *, before=None, ch=None):
        assert before is not None  # never the unbounded step: it would delete later writes
        return 0

    monkeypatch.setattr(memory_steps, "count_shared_versions_before", none_counted)
    monkeypatch.setattr(memory_steps, "delete_shared_versions_by_namespace", none_deleted)
    monkeypatch.setattr(memory_steps, "delete_shared_versions_by_user", none_deleted)


def _no_living_documents(monkeypatch) -> None:
    """The scope holds no parse record, anchor, draft or turn map written before the
    census, and no document naming the user as its publisher or protector since
    before it."""
    from server.erasure.store import steps_discussion_turns

    async def none_counted(org, st, sv, *, spellings, verified_at, ch=None):
        return 0

    async def none_naming(org, spellings, *, verified_at, ch=None):
        return 0

    monkeypatch.setattr(living_steps, "count_before", none_counted)
    monkeypatch.setattr(living_steps, "count_drafts_before", none_counted)
    monkeypatch.setattr(living_steps, "count_document_people_before", none_naming)
    monkeypatch.setattr(steps_discussion_turns, "count_before", none_counted)


def _no_lineage_edges(monkeypatch) -> None:
    """The scope holds no lineage edge written before the census."""

    async def none_counted(org, st, sv, *, verified_at, ch=None):
        return 0

    monkeypatch.setattr(lineage_steps, "count_before", none_counted)


async def _zero_gauges(*, ch=None):
    return {"orphan_entity_vectors": 0, "orphan_graph_namespaces": 0}


async def test_completed_since_deletes_only_what_the_saga_left_before_its_census(
    monkeypatch,
) -> None:
    # A saga an N-1 replica completed during a rollout never erased the tables N added
    # (entity_triple_rows, entity_edge_rows, shared_versions), and a read receipt can land
    # after any saga's census. Everything else in its scope may have been written since,
    # so the saga is not run again: only the orphan links, the receipts and the rows of
    # the history of shared copies stamped before its census go.
    from datetime import datetime

    from server.cli import hygiene

    since = datetime(2026, 10, 17, 8, 0)
    done = ["memory.tombstone", "graph_links.delete", "verify.residue"]
    left = _ledger_row(id="c1", steps_completed=done, failure_reason="", verified_at=since)
    clean = _ledger_row(
        id="c2",
        verified_at=since,
        scope_value='{"namespaces": ["lme-2"], "external": true}',
        steps_completed=done,
        failure_reason="",
    )
    asked: list[Any] = []
    deleted: list[Any] = []
    receipt_counts: list[Any] = []
    receipt_steps: list[Any] = []
    history_counts: list[Any] = []
    history_steps: list[Any] = []

    async def fake_completed(*, since, org=None, ch=None):
        asked.append((since, org))
        return [left, clean]

    async def fake_history(org, st, sv, *, verified_at, ch=None):
        assert (st, verified_at) == ("namespace", since)
        history_counts.append((org, sv))
        return 4 if sv == ["lme-1"] and not history_steps else 0

    async def fake_history_step(org, namespace, *, before=None, ch=None):
        # The saga's own step, named after it, and bounded by its census time.
        history_steps.append((org, namespace, before, erasure_mutations.current_saga()))
        return 4 if namespace == ["lme-1"] else 0

    async def no_user_history_step(*a, **k):
        raise AssertionError("neither saga is a user's")

    async def fake_orphans(org, st, sv, *, verified_at, ch=None):
        n = 2 if sv == ["lme-1"] and not deleted else 0
        return {"loom.entity_triple_rows": n, "loom.entity_edge_rows": 0}

    async def fake_delete(org, st, sv, *, verified_at, ch=None):
        assert verified_at == since  # the saga's own census time is the cut
        deleted.append((org, st, sv))
        return 2

    async def fake_late(org, st, sv, *, spellings, verified_at, ch=None):
        assert (st, list(spellings), verified_at) == ("namespace", [], since)
        receipt_counts.append((org, sv))
        return 3 if sv == ["lme-1"] and not receipt_steps else 0

    async def fake_ns_step(org, namespace, *, before=None, ch=None):
        # The saga's own step, named after it, and bounded by its census time.
        receipt_steps.append((org, namespace, before, erasure_mutations.current_saga()))
        return 3 if namespace == ["lme-1"] else 0

    async def no_user_step(*a, **k):
        raise AssertionError("neither saga is a user's")

    async def no_census(*a, **k):
        raise AssertionError("a completed saga gets no full census")

    async def no_saga(**k):
        raise AssertionError("a completed saga is not run again")

    monkeypatch.setattr(erasure_ledger, "list_failed_requests", _no_failed_sagas)
    monkeypatch.setattr(erasure_ledger, "list_completed_requests", fake_completed)
    monkeypatch.setattr(graph_steps, "count_orphan_row_links", fake_orphans)
    monkeypatch.setattr(graph_steps, "delete_orphan_row_links", fake_delete)
    monkeypatch.setattr(ledger_steps, "count_late_read_receipts", fake_late)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_namespace", fake_ns_step)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_user", no_user_step)
    monkeypatch.setattr(memory_steps, "count_shared_versions_before", fake_history)
    _no_living_documents(monkeypatch)
    _no_lineage_edges(monkeypatch)
    monkeypatch.setattr(memory_steps, "delete_shared_versions_by_namespace", fake_history_step)
    monkeypatch.setattr(memory_steps, "delete_shared_versions_by_user", no_user_history_step)
    monkeypatch.setattr(erasure_census, "residue_census", no_census)
    monkeypatch.setattr(erasure_census, "table_residue", no_census)
    monkeypatch.setattr(erasure_health, "integrity_counts", _zero_gauges)
    monkeypatch.setattr(h, "run_saga", no_saga)
    args = _completed_args(since)
    assert await hygiene._re_verify_run(object(), args) == 1  # found, read-only
    assert asked == [(since, "o")] and deleted == [] and receipt_steps == []
    assert receipt_counts == [("o", ["lme-1"]), ("o", ["lme-2"])]
    assert history_counts == [("o", ["lme-1"]), ("o", ["lme-2"])] and history_steps == []

    receipt_counts.clear()
    history_counts.clear()
    args.resume = True
    assert await hygiene._re_verify_run(object(), args) == 0
    # Only the saga with orphans deletes, and only in its own scope.
    assert deleted == [("o", "namespace", ["lme-1"])]
    assert receipt_steps == [
        ("o", ["lme-1"], since, ("c1", "read_receipts.delete")),
        ("o", ["lme-2"], since, ("c2", "read_receipts.delete")),
    ]
    # One recount, for the saga whose step deleted.
    assert receipt_counts == [("o", ["lme-1"])]
    assert history_steps == [
        ("o", ["lme-1"], since, ("c1", "shared_versions.delete")),
        ("o", ["lme-2"], since, ("c2", "shared_versions.delete")),
    ]
    assert history_counts == [("o", ["lme-1"])]
    assert erasure_mutations.current_saga() == ("", "")


async def test_completed_since_bounds_a_users_late_receipts_by_the_recorded_second(
    monkeypatch, capsys
) -> None:
    """A user's late receipts are those its census counts: the reader's, under the
    directory's spellings, stamped up to the second the erasure was recorded in."""
    from server.cli import hygiene

    # Not now: outside the scope `recorded_at()` is the present second.
    recorded = h.datetime(2026, 3, 4, 5, 6, 7)
    verified = h.datetime(2026, 3, 4, 5, 9, 0)
    row = _ledger_row(
        id="u1",
        scope_type="user_id",
        scope_value="Alice",
        requested_at=recorded,
        verified_at=verified,
        failure_reason="",
    )
    directory = ["alice", "alice@example.com"]
    counts: list[Any] = []
    steps: list[Any] = []

    async def fake_completed(*, since, org=None, ch=None):
        return [row]

    async def fake_spellings(org, user_id):
        assert (org, user_id) == ("o", "Alice")
        return directory

    async def fake_late(org, st, sv, *, spellings, verified_at, ch=None):
        counts.append((org, st, sv, list(spellings), erasure_mutations.recorded_at()))
        return 0 if steps else 2

    async def fake_user_step(org, spellings, *, up_to_recorded=False, ch=None):
        bound = (up_to_recorded, erasure_mutations.recorded_at())
        steps.append((org, list(spellings), *bound, erasure_mutations.current_saga()))
        return 2

    async def no_ns_step(*a, **k):
        raise AssertionError("a user saga runs the user step")

    history: list[Any] = []

    async def fake_history(org, st, sv, *, verified_at, ch=None):
        history.append(("count", org, st, sv, verified_at))
        return 0

    async def fake_history_step(org, user_id, *, before=None, ch=None):
        history.append(("step", org, user_id, before, erasure_mutations.current_saga()))
        return 0

    monkeypatch.setattr(memory_steps, "count_shared_versions_before", fake_history)
    _no_living_documents(monkeypatch)
    _no_lineage_edges(monkeypatch)
    monkeypatch.setattr(memory_steps, "delete_shared_versions_by_user", fake_history_step)
    monkeypatch.setattr(memory_steps, "delete_shared_versions_by_namespace", no_ns_step)
    monkeypatch.setattr(erasure_ledger, "list_completed_requests", fake_completed)
    monkeypatch.setattr("server.erasure.app.saga_steps.folded_spellings", fake_spellings)
    monkeypatch.setattr(graph_steps, "count_orphan_row_links", _no_orphan_links)
    monkeypatch.setattr(ledger_steps, "count_late_read_receipts", fake_late)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_user", fake_user_step)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_namespace", no_ns_step)
    monkeypatch.setattr(erasure_health, "integrity_counts", _zero_gauges)
    args = _completed_args(recorded)
    assert await hygiene._re_verify_run(object(), args) == 1
    assert counts == [("o", "user_id", "Alice", directory, recorded)] and steps == []
    assert history == [("count", "o", "user_id", "Alice", verified)]
    out = capsys.readouterr().out
    assert "    late read_receipts: 2\n" in out
    assert "    shared_versions before the census: 0\n" in out

    counts.clear()
    args.resume = True
    assert await hygiene._re_verify_run(object(), args) == 0
    assert steps == [("o", directory, True, recorded, ("u1", "read_receipts.delete"))]
    assert counts == [("o", "user_id", "Alice", directory, recorded)]  # the recount
    assert "    late read_receipts: deleted 2; left 0\n" in capsys.readouterr().out
    # The user's history step, bounded by the census time; it deleted nothing, so no recount.
    assert history[1:] == [("step", "o", "Alice", verified, ("u1", "shared_versions.delete"))]


async def test_completed_since_exits_1_while_late_receipts_are_left(monkeypatch) -> None:
    from datetime import datetime

    from server.cli import hygiene

    since = datetime(2026, 10, 17, 8, 0)
    row = _ledger_row(id="c1", failure_reason="", verified_at=since)
    recount = [1]

    async def fake_completed(*, since, org=None, ch=None):
        return [row]

    async def fake_late(org, st, sv, *, spellings, verified_at, ch=None):
        return 2

    async def fake_recount(org, st, sv, *, spellings, verified_at, ch=None):
        return recount[0]

    async def fake_ns_step(org, namespace, *, before=None, ch=None):
        return 2

    _no_shared_history(monkeypatch)
    _no_living_documents(monkeypatch)
    _no_lineage_edges(monkeypatch)
    monkeypatch.setattr(erasure_ledger, "list_completed_requests", fake_completed)
    monkeypatch.setattr(graph_steps, "count_orphan_row_links", _no_orphan_links)
    monkeypatch.setattr(ledger_steps, "count_late_read_receipts", fake_late)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_namespace", fake_ns_step)
    monkeypatch.setattr(erasure_health, "integrity_counts", _zero_gauges)
    # Read-only: the receipts are counted and stay.
    assert await hygiene._re_verify_run(object(), _completed_args(since)) == 1
    # A receipt that landed during the run is left for the next one.
    monkeypatch.setattr(ledger_steps, "count_late_read_receipts", fake_recount)
    assert await hygiene._re_verify_run(object(), _completed_args(since, resume=True)) == 1
    recount[0] = 0
    assert await hygiene._re_verify_run(object(), _completed_args(since, resume=True)) == 0


async def test_completed_since_reports_an_unread_directory_and_deletes_nothing(
    monkeypatch, capsys
) -> None:
    """A user saga whose directory cannot be read is reported, and neither its orphan links
    nor its receipts are counted or deleted; the run still re-verifies the next saga."""
    from datetime import datetime

    from server.cli import hygiene

    since = datetime(2026, 10, 17, 8, 0)
    user = _ledger_row(
        id="u1", scope_type="user_id", scope_value="alice", failure_reason="", verified_at=since
    )
    named = _ledger_row(id="c2", failure_reason="", verified_at=since)
    scopes: list[Any] = []

    async def fake_completed(*, since, org=None, ch=None):
        return [user, named]

    async def directory_down(org, user_id):
        raise ConnectionError("directory unreachable")

    async def fake_orphans(org, st, sv, *, verified_at, ch=None):
        scopes.append(("orphans", st, sv))
        return {"loom.entity_triple_rows": 0, "loom.entity_edge_rows": 0}

    async def no_orphan_delete(*a, **k):
        raise AssertionError("no orphan link was found")

    async def fake_ns_step(org, namespace, *, before=None, ch=None):
        scopes.append(("step", "namespace", namespace))
        return 0

    async def no_user_step(*a, **k):
        raise AssertionError("the user's directory was not read")

    async def no_count(*a, **k):
        raise AssertionError("the namespace step deleted nothing: no recount")

    _no_shared_history(monkeypatch)
    _no_living_documents(monkeypatch)
    _no_lineage_edges(monkeypatch)
    monkeypatch.setattr(erasure_ledger, "list_completed_requests", fake_completed)
    monkeypatch.setattr("server.erasure.app.saga_steps.folded_spellings", directory_down)
    monkeypatch.setattr(graph_steps, "count_orphan_row_links", fake_orphans)
    monkeypatch.setattr(graph_steps, "delete_orphan_row_links", no_orphan_delete)
    monkeypatch.setattr(ledger_steps, "count_late_read_receipts", no_count)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_namespace", fake_ns_step)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_user", no_user_step)
    monkeypatch.setattr(erasure_health, "integrity_counts", _zero_gauges)
    assert await hygiene._re_verify_run(object(), _completed_args(since, resume=True)) == 1
    out = capsys.readouterr().out
    assert "u1 o/user_id: directory unreadable (ConnectionError" in out
    assert "u1 o/user_id completed" not in out and "c2 o/namespace_list completed" in out
    # Nothing was read or deleted in the user's scope.
    assert scopes == [("orphans", "namespace", ["lme-1"]), ("step", "namespace", ["lme-1"])]


async def test_completed_since_refuses_a_row_with_no_census_time(monkeypatch) -> None:
    """Without a census time the namespace step is the saga's own, which deletes every
    receipt of the namespace: the row is refused before any read."""
    from server.cli import hygiene

    async def no_store_call(*a, **k):
        raise AssertionError("a row with no census time is refused before any read")

    monkeypatch.setattr(graph_steps, "count_orphan_row_links", no_store_call)
    monkeypatch.setattr(graph_steps, "delete_orphan_row_links", no_store_call)
    monkeypatch.setattr(ledger_steps, "count_late_read_receipts", no_store_call)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_namespace", no_store_call)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_user", no_store_call)
    monkeypatch.setattr(memory_steps, "count_shared_versions_before", no_store_call)
    monkeypatch.setattr(memory_steps, "delete_shared_versions_by_namespace", no_store_call)
    monkeypatch.setattr(memory_steps, "delete_shared_versions_by_user", no_store_call)
    monkeypatch.setattr(living_steps, "count_before", no_store_call)
    monkeypatch.setattr(living_steps, "delete_by_namespace", no_store_call)
    monkeypatch.setattr(living_steps, "delete_by_user", no_store_call)
    monkeypatch.setattr(living_steps, "count_drafts_before", no_store_call)
    monkeypatch.setattr(living_steps, "delete_drafts_by_namespace", no_store_call)
    monkeypatch.setattr(living_steps, "delete_drafts_by_user", no_store_call)
    monkeypatch.setattr(living_steps, "count_document_people_before", no_store_call)
    monkeypatch.setattr(living_steps, "scrub_document_people", no_store_call)
    monkeypatch.setattr("server.erasure.app.saga_steps.folded_spellings", no_store_call)
    for row in (
        _ledger_row(verified_at=None),
        _ledger_row(scope_type="user_id", scope_value="alice", verified_at=None),
    ):
        with pytest.raises(ValueError, match="e9 has no census time"):
            await hygiene._re_verify_completed(object(), row, resume=True)


@pytest.mark.parametrize("scope_type", ["namespace", "user"])
async def test_completed_since_deletes_parse_records_and_anchors_up_to_the_census(
    monkeypatch, capsys, scope_type
) -> None:
    """A saga a build with no step for them completed left the parse records, anchors and
    marks in its scope: a namespace's and a user's go up to the census under the saga's
    step name, then a recount."""
    from datetime import datetime

    from server.cli import hygiene

    since = datetime(2026, 10, 17, 8, 0)
    scope: Any = ["lme-1"] if scope_type == "namespace" else "alice"
    spellings = [] if scope_type == "namespace" else ["alice", "alice@example.com"]
    counts = iter([5, 0])
    steps: list[Any] = []

    async def counted(org, st, sv, *, spellings: list[str], verified_at, ch=None):
        assert (org, st, sv, verified_at) == ("o", scope_type, scope, since)
        return next(counts)

    async def by_namespace(org, namespace, *, before=None, ch=None):
        steps.append((org, namespace, before, erasure_mutations.current_saga()))
        return 5, {("notes", "doc://built.md")}

    async def by_user(org, folded, *, before=None, ch=None):
        steps.append((org, list(folded), before, erasure_mutations.current_saga()))
        return 5, {("docs", "doc://a.md")}

    focused: list[Any] = []

    async def focus(org, *, documents, live_only=False):
        focused.append((org, list(documents), live_only))

    from server.knowledge.app import anchor_reconcile

    monkeypatch.setattr(living_steps, "count_before", counted)
    monkeypatch.setattr(living_steps, "delete_by_namespace", by_namespace)
    monkeypatch.setattr(living_steps, "delete_by_user", by_user)
    monkeypatch.setattr(anchor_reconcile, "focus", focus)
    row = {"org": "o", "id": "c1"}
    left = await hygiene._living_documents_left(
        object(), row, scope_type, scope, spellings, since, resume=True
    )
    assert left == 0
    named = scope if scope_type == "namespace" else spellings
    assert steps == [("o", named, since, ("c1", "living_documents.delete"))]
    # a user's repair has the reconcile parse the touched documents still live again, a
    # namespace's observe the pages whose edges to its documents were scrubbed
    touched = ("docs", "doc://a.md") if scope_type == "user" else ("notes", "doc://built.md")
    assert focused == [("o", [touched], True)]
    assert "parse records, anchors, marks and links before the census: deleted 5; left 0" in (
        capsys.readouterr().out
    )
    assert erasure_mutations.current_saga() == ("", "")


@pytest.mark.parametrize("scope_type", ["namespace", "user"])
async def test_completed_since_deletes_document_drafts_up_to_the_census(
    monkeypatch, capsys, scope_type
) -> None:
    """A saga a build with no drafts step completed left the drafts in its scope: a
    namespace's and a user's versions go up to the census under the saga's drafts step,
    then a recount."""
    from datetime import datetime

    from server.cli import hygiene

    since = datetime(2026, 10, 17, 8, 0)
    scope: Any = ["lme-1"] if scope_type == "namespace" else "alice"
    spellings = [] if scope_type == "namespace" else ["alice", "alice@example.com"]
    counts = iter([3, 0])
    steps: list[Any] = []

    async def counted(org, st, sv, *, spellings: list[str], verified_at, ch=None):
        assert (org, st, sv, verified_at) == ("o", scope_type, scope, since)
        return next(counts)

    async def by_namespace(org, namespace, *, before=None, ch=None):
        steps.append((org, namespace, before, erasure_mutations.current_saga()))
        return 3

    async def by_user(org, folded, *, before=None, ch=None):
        steps.append((org, list(folded), before, erasure_mutations.current_saga()))
        return 3

    monkeypatch.setattr(living_steps, "count_drafts_before", counted)
    monkeypatch.setattr(living_steps, "delete_drafts_by_namespace", by_namespace)
    monkeypatch.setattr(living_steps, "delete_drafts_by_user", by_user)
    left = await hygiene._document_drafts_left(
        object(), {"org": "o", "id": "c1"}, scope_type, scope, spellings, since, resume=True
    )
    assert left == 0
    named = scope if scope_type == "namespace" else spellings
    assert steps == [("o", named, since, ("c1", "document_drafts.delete"))]
    assert "document drafts before the census: deleted 3; left 0" in capsys.readouterr().out
    assert erasure_mutations.current_saga() == ("", "")


@pytest.mark.parametrize("resume", [True, False])
async def test_completed_since_rewrites_the_documents_naming_the_user_up_to_the_census(
    monkeypatch, capsys, resume
) -> None:
    """A user saga a build with no rewrite for them completed left the documents of other
    writers naming the user as their publisher or protector: with `resume` the versions
    published or protected before the census are rewritten under the saga's documents
    step, in the Postgres authority's heads and owed rows first, then counted again;
    without it they are only counted. A namespace's go whole."""
    from datetime import datetime

    from server.cli import hygiene
    from server.erasure.store import steps_pg

    since = datetime(2026, 10, 17, 8, 0)
    spellings = ["alice", "alice@example.com"]
    counts = iter([2, 0])
    steps: list[Any] = []

    async def counted(org, folded, *, verified_at, ch=None):
        assert (org, list(folded), verified_at) == ("o", spellings, since)
        return next(counts)

    async def scrubbed(org, folded, *, before=None, ch=None):
        steps.append(("ch", org, list(folded), before, erasure_mutations.current_saga()))
        return 2

    async def pg_scrubbed(org, folded, *, before=None):
        steps.append(("pg", org, list(folded), before, erasure_mutations.current_saga()))
        return 1

    monkeypatch.setattr(living_steps, "count_document_people_before", counted)
    monkeypatch.setattr(living_steps, "scrub_document_people", scrubbed)
    monkeypatch.setattr(steps_pg, "scrub_pg_document_people", pg_scrubbed)
    row = {"org": "o", "id": "c1"}
    left = await hygiene._document_people_left(
        object(), row, "user", "alice", spellings, since, resume=resume
    )
    if resume:
        assert left == 0
        assert steps == [
            (store, "o", spellings, since, ("c1", "documents.tombstone")) for store in ("pg", "ch")
        ]
        assert "documents naming the user before the census: rewrote 2; left 0" in (
            capsys.readouterr().out
        )
    else:
        assert (left, steps) == (2, [])
    assert erasure_mutations.current_saga() == ("", "")
    assert (
        await hygiene._document_people_left(object(), row, "namespace", "n", [], since, resume=True)
        == 0
    )


async def test_completed_since_only_counts_parse_records_and_anchors_without_resume(
    monkeypatch,
) -> None:
    from datetime import datetime

    from server.cli import hygiene

    async def counted(*a, **k):
        return 2

    async def no_step(*a, **k):
        raise AssertionError("read-only without --resume")

    monkeypatch.setattr(living_steps, "count_before", counted)
    monkeypatch.setattr(living_steps, "delete_by_namespace", no_step)
    since = datetime(2026, 10, 17, 8, 0)
    left = await hygiene._living_documents_left(
        object(), {"org": "o", "id": "c1"}, "namespace", ["lme-1"], [], since, resume=False
    )
    assert left == 2


@pytest.mark.parametrize("scope_type", ["namespace", "user"])
async def test_completed_since_repairs_lineage_edges_up_to_the_census(
    monkeypatch, capsys, scope_type
) -> None:
    """A saga a build with no step for them completed left the lineage edges in its
    scope: a namespace's are deleted and other namespaces' quoting its documents stamped,
    a user's stamped, each up to the census under the saga's step name, then a recount."""
    from datetime import datetime

    from server.cli import hygiene

    since = datetime(2026, 10, 17, 8, 0)
    scope: Any = ["lme-1"] if scope_type == "namespace" else "alice"
    counts = iter([3, 0])
    steps: list[Any] = []

    async def counted(org, st, sv, *, verified_at, ch=None):
        assert (org, st, sv, verified_at) == ("o", scope_type, scope, since)
        return next(counts)

    def step(name: str, n: int):
        async def run(org, value, *, before=None, ch=None):
            steps.append((name, org, value, before, erasure_mutations.current_saga()))
            return n

        return run

    monkeypatch.setattr(lineage_steps, "count_before", counted)
    monkeypatch.setattr(lineage_steps, "delete_edges_by_namespace", step("delete", 2))
    monkeypatch.setattr(lineage_steps, "scrub_cross_edges", step("cross", 1))
    monkeypatch.setattr(lineage_steps, "scrub_user_edges", step("user", 3))
    left = await hygiene._decision_sources_left(
        object(), {"org": "o", "id": "c1"}, scope_type, scope, since, resume=True
    )
    assert left == 0
    if scope_type == "namespace":
        named = ("c1", "decision_sources.delete")
        assert steps == [
            ("delete", "o", scope, since, named),
            ("cross", "o", scope, since, named),
        ]
    else:
        assert steps == [("user", "o", "alice", since, ("c1", "decision_sources.scrub"))]
    assert "decision lineage edges before the census: deleted 3; left 0" in (
        capsys.readouterr().out
    )
    assert erasure_mutations.current_saga() == ("", "")


async def test_completed_since_only_counts_lineage_edges_without_resume(monkeypatch) -> None:
    from datetime import datetime

    from server.cli import hygiene

    async def counted(*a, **k):
        return 4

    async def no_step(*a, **k):
        raise AssertionError("read-only without --resume")

    monkeypatch.setattr(lineage_steps, "count_before", counted)
    monkeypatch.setattr(lineage_steps, "delete_edges_by_namespace", no_step)
    monkeypatch.setattr(lineage_steps, "scrub_user_edges", no_step)
    since = datetime(2026, 10, 17, 8, 0)
    left = await hygiene._decision_sources_left(
        object(), {"org": "o", "id": "c1"}, "user", "alice", since, resume=False
    )
    assert left == 4


async def test_completed_since_takes_only_completed_sagas(monkeypatch, capsys) -> None:
    # A failed saga is the no-flag mode's: --completed-since must not resume it too.
    from datetime import datetime

    from server.cli import hygiene

    failed = _ledger_row(id="f1")
    done = _ledger_row(
        id="c1", steps_completed=["verify.residue"], failure_reason="", verified_at=_now()
    )

    async def fake_failed(*, org=None, ch=None):
        return [failed]

    async def fake_completed(*, since, org=None, ch=None):
        return [done]

    async def fake_orphans(org, st, sv, *, verified_at, ch=None):
        return {"loom.entity_triple_rows": 0, "loom.entity_edge_rows": 0}

    async def no_late_receipts(org, namespace, *, before=None, ch=None):
        return 0  # the bounded step found none, so nothing is recounted

    async def no_saga(**k):
        raise AssertionError("no saga runs: the failed one is not taken")

    async def fake_counts(*, ch=None):
        return {"orphan_entity_vectors": 0, "orphan_graph_namespaces": 0}

    _no_shared_history(monkeypatch)
    _no_living_documents(monkeypatch)
    _no_lineage_edges(monkeypatch)
    monkeypatch.setattr(erasure_ledger, "list_failed_requests", fake_failed)
    monkeypatch.setattr(erasure_ledger, "list_completed_requests", fake_completed)
    monkeypatch.setattr(graph_steps, "count_orphan_row_links", fake_orphans)
    monkeypatch.setattr(ledger_steps, "delete_read_receipts_by_namespace", no_late_receipts)
    monkeypatch.setattr(erasure_health, "integrity_counts", fake_counts)
    monkeypatch.setattr(h, "run_saga", no_saga)
    args = argparse.Namespace(
        org="o",
        id=None,
        resume=True,
        skip_external=False,
        orphan_graph=False,
        erase=False,
        batch=200,
        show=20,
        requester="t",
        purge=False,
        completed_since=datetime(2026, 10, 17, 8, 0),
    )
    assert await hygiene._re_verify_run(object(), args) == 0
    out = capsys.readouterr().out
    assert "c1" in out and "f1" not in out


async def test_completed_since_refuses_skip_external(monkeypatch, capsys) -> None:
    # --skip-external changes how a failed saga resumes; a completed one is not resumed,
    # so the flag would do nothing. Refuse it before reading the ledger.
    from datetime import datetime

    from server.cli import hygiene

    async def no_ledger(**k):
        raise AssertionError("the combination is refused before any read")

    monkeypatch.setattr(erasure_ledger, "list_completed_requests", no_ledger)
    monkeypatch.setattr(erasure_ledger, "list_failed_requests", no_ledger)
    args = argparse.Namespace(
        org="o",
        id=None,
        resume=True,
        skip_external=True,
        orphan_graph=False,
        erase=False,
        batch=200,
        show=20,
        requester="t",
        purge=False,
        completed_since=datetime(2026, 10, 17, 8, 0),
    )
    assert await hygiene._re_verify_run(object(), args) == 2
    assert "--skip-external" in capsys.readouterr().err


def test_an_orphan_row_link_is_one_whose_memory_has_no_live_row_and_no_later_one() -> None:
    from datetime import datetime

    cut = datetime(2026, 10, 17, 8, 0)
    orphans = graph_steps._orphan_row_links("loom.entity_triple_rows", "namespace", ["a", "b"], cut)
    where, params = orphans.where, orphans.params
    assert where.startswith("namespace IN {ns:Array(String)} AND memory_id NOT IN (")
    assert "FROM loom.memory FINAL" in where and "tombstoned_at IS NULL" in where
    # A memory with any row written since the census keeps its link, tombstoned or not.
    assert "AND memory_id NOT IN (SELECT memory_id FROM loom.memory WHERE " in where
    assert "updated_at >= {verified_at:DateTime}" in where
    assert params == {"ns": ["a", "b"], "verified_at": cut}
    orphans = graph_steps._orphan_row_links("loom.entity_triple_rows", "user_id", "u1", cut)
    where, params = orphans.where, orphans.params
    assert where.startswith("user_id = {uid:String} AND memory_id NOT IN (")
    assert "updated_at >= {verified_at:DateTime}" in where
    assert params == {"uid": "u1", "verified_at": cut}


def test_a_user_scope_reads_only_the_memories_its_links_name() -> None:
    from datetime import datetime

    cut = datetime(2026, 10, 17, 8, 0)
    for table in graph_steps.ROW_LINK_TABLES:
        where = graph_steps._orphan_row_links(table, "user_id", "u1", cut).where
        bound = (
            f"AND memory_id IN (SELECT memory_id FROM {table} "
            "WHERE org = {org:String} AND user_id = {uid:String})"
        )
        # Both the live-row and the later-row reads, not the whole org.
        assert where.count(bound) == 2


async def test_list_completed_requests_takes_sagas_verified_since() -> None:
    from datetime import datetime

    seen: list[Any] = []

    class _CH:
        async def query_all(self, sql, params=None):
            seen.append((" ".join(sql.split()), params))
            return []

    since = datetime(2026, 10, 17, 8, 0)
    await erasure_ledger.list_completed_requests(since=since, org="o", ch=_CH())
    sql, params = seen[0]
    assert "status = 'completed' AND verified_at >= {since:DateTime}" in sql
    assert "org = {org:String}" in sql and params == {"since": since, "org": "o"}


def test_completed_since_reads_an_iso_instant_as_utc(monkeypatch) -> None:
    from datetime import datetime

    import server.cli as cli
    from server.cli import hygiene

    seen: list[argparse.Namespace] = []

    def fake_cmd(args: argparse.Namespace) -> int:
        seen.append(args)
        return 0

    monkeypatch.setattr(hygiene, "_cmd_erasure_re_verify", fake_cmd)
    assert cli.main(["erasure-re-verify", "--completed-since", "2026-10-17T10:00+02:00"]) == 0
    assert cli.main(["erasure-re-verify", "--completed-since", "2026-10-17 08:00"]) == 0
    assert [a.completed_since for a in seen] == [datetime(2026, 10, 17, 8, 0)] * 2


def test_the_cli_registers_the_command(monkeypatch) -> None:
    import server.cli as cli
    from server.cli import hygiene

    seen: list[argparse.Namespace] = []

    def fake_cmd(args: argparse.Namespace) -> int:
        seen.append(args)
        return 0

    monkeypatch.setattr(hygiene, "_cmd_erasure_re_verify", fake_cmd)
    assert cli.main(["erasure-re-verify", "--org", "o", "--resume", "--skip-external"]) == 0
    ns = seen[0]
    assert ns.org == "o" and ns.resume and ns.skip_external and not ns.orphan_graph
    assert ns.batch == 200 and ns.requester == "cli:erasure-re-verify"


def test_bench_census_coverage_names_the_census_tables_the_scan_misses() -> None:
    from bench.erasure_compliance import CanaryReport, census_coverage

    census = erasure_census.census_tables("namespace")
    assert "loom.entity_vectors" in census
    plan = {"memory", "memory_embeddings", "entity_vectors"}
    gaps = census_coverage(plan, census)
    assert "entity_vectors" not in gaps and "entity_edges" in gaps
    assert census_coverage({t.split(".", 1)[1] for t in census}, census) == []
    rep = CanaryReport(token="t", namespace="n", census_gaps=["entity_vectors"])
    assert rep.to_json()["census_gaps"] == ["entity_vectors"]


def test_the_probe_and_the_cli_read_the_same_orphan_residue() -> None:
    # The census reads the orphaned graph namespaces of each slice; an integration test
    # holds a finished walk equal to this CLI statement on real rows. Entity vectors are
    # the CLI's alone: no slice of the memory key holds them.
    from server.knowledge.domain.live_chunks import live_chunk_sql
    from server.observability import integrity_census

    sql = integrity_census.graph_sql("1")
    assert "FROM loom.entity_edges" in sql and "entity_vectors" not in sql
    # knowledge-only namespaces are not orphans, in either statement
    assert (
        live_chunk_sql(namespace_set="candidates") in sql
        and "doc_superseded_at IS NULL" in erasure_health.ORPHAN_GRAPH_NAMESPACES_SQL
    )
    assert (
        "LEFT ANTI JOIN" in erasure_health.ORPHAN_GRAPH_NAMESPACES_SQL
        and "LEFT ANTI JOIN" in erasure_health.ORPHAN_ENTITY_VECTORS_SQL
    )
    for col in ("agent", "user_id", "memory_key"):
        assert f"e.{col} = m.{col}" in erasure_health.ORPHAN_ENTITY_VECTORS_SQL


async def test_the_evidence_census_passes_a_refusal_through(monkeypatch) -> None:
    """A Postgres of another deployment is not a store that could not be read."""
    from server.core.pg import AuthorityMismatch

    async def _tables(*_a, **_k):
        return {}

    async def _refused(*_a, **_k):
        raise AuthorityMismatch("LOOM_PG_DSN names a database that records no authority")

    monkeypatch.setattr(erasure_census, "table_residue", _tables)
    monkeypatch.setattr(erasure_census, "pg_residue", _refused)
    with pytest.raises(AuthorityMismatch):
        await erasure_census.evidence_census("o", "namespace", "ns")


async def test_a_failure_outside_a_step_names_its_kind_only(monkeypatch) -> None:
    """A failure the step wrapper does not see (here, the saga itself) reaches the
    requester as its kind; the driver's text stays in the log."""

    async def saga(org, namespace, *, completed, row, verify=None):
        raise RuntimeError("Code: 210. Connection refused (ch-internal-7:9440)")

    audits: list[dict[str, Any]] = []
    out, _calls, checkpoints = await _run(monkeypatch, saga=saga, audits=audits)
    assert checkpoints[-1]["failure_reason"] == "RuntimeError"
    assert out.failure_reason == "RuntimeError"
    (failed,) = [a for a in audits if a["event_type"] == "erasure.failed"]
    assert failed["subject"]["error"] == "RuntimeError"


def test_a_stored_reason_keeps_its_step_and_kind_only() -> None:
    """A reason read back from the ledger (a saga from before the upgrade kept the
    driver's text) keeps the step and the kind, a Loom error's code and message, a
    residue failure's counts, and an abandoned saga's head with its cut last reason."""
    from server.erasure.domain.failure_reason import caller_reason

    residue = "verify.residue: ErasureResidueError: residue after erasure: {'loom.memory': 3}"
    typed = "memory.tombstone: BACKEND_UNAVAILABLE: ClickHouse is unavailable; retry"
    abandoned = "max_attempts (5) exceeded"
    assert {
        reason: caller_reason(reason)
        for reason in (
            "",
            "RuntimeError",
            "memory.tombstone: ValueError",
            f"memory.tombstone: ValueError: {_DRIVER_TEXT}",
            f"RuntimeError: {_DRIVER_TEXT}",
            "Connection refused (ch-internal-7:9440)",
            "Code: 241. DB::Exception: Memory limit (total) exceeded",
            "memory.tombstone: Code: 241. DB::Exception: Memory limit (total) exceeded",
            residue,
            typed,
            "OVERLOADED: the server is busy; retry",
            "external.delete_namespace: gaierror",
            "external.delete_namespace: ConnectTimeout",
            abandoned,
            f"{abandoned}; last: memory.tombstone: ValueError: {_DRIVER_TEXT}",
            f"{abandoned}; last: RuntimeError: {_DRIVER_TEXT}",
            f"{abandoned}; last: {typed}",
            f"{abandoned}; last: Connection refused (ch-internal-7:9440)",
        )
    } == {
        "": "",
        "RuntimeError": "RuntimeError",
        "memory.tombstone: ValueError": "memory.tombstone: ValueError",
        f"memory.tombstone: ValueError: {_DRIVER_TEXT}": "memory.tombstone: ValueError",
        f"RuntimeError: {_DRIVER_TEXT}": "RuntimeError",
        "Connection refused (ch-internal-7:9440)": "",
        "Code: 241. DB::Exception: Memory limit (total) exceeded": "",
        "memory.tombstone: Code: 241. DB::Exception: Memory limit (total) exceeded": (
            "memory.tombstone"
        ),
        residue: residue,
        typed: typed,
        "OVERLOADED: the server is busy; retry": "OVERLOADED: the server is busy; retry",
        # What this build writes for a kind that is not `...Error`: kept.
        "external.delete_namespace: gaierror": "external.delete_namespace: gaierror",
        "external.delete_namespace: ConnectTimeout": "external.delete_namespace: ConnectTimeout",
        abandoned: abandoned,
        f"{abandoned}; last: memory.tombstone: ValueError: {_DRIVER_TEXT}": (
            f"{abandoned}; last: memory.tombstone: ValueError"
        ),
        f"{abandoned}; last: RuntimeError: {_DRIVER_TEXT}": f"{abandoned}; last: RuntimeError",
        f"{abandoned}; last: {typed}": f"{abandoned}; last: {typed}",
        f"{abandoned}; last: Connection refused (ch-internal-7:9440)": abandoned,
    }


async def test_erasure_status_cuts_a_reason_stored_before_the_upgrade(monkeypatch) -> None:
    """A saga that failed under an older build and was never resumed: `erasure.status`
    shows the step and the kind, not the driver's text the ledger holds."""
    from server.auth.context import set_current_auth
    from server.erasure.api.erasure import ErasureStatusInput
    from server.erasure.app import handlers

    async def _row(erasure_id: str) -> dict[str, Any]:
        return {
            "id": erasure_id,
            "org": "o",
            "scope_type": "namespace",
            "scope_value": "ns",
            "requester": "r",
            "status": "failed",
            "current_step": 3,
            "requested_at": None,
            "completed_at": None,
            "failure_reason": (
                f"max_attempts (5) exceeded; last: memory.tombstone: ValueError: {_DRIVER_TEXT}"
            ),
        }

    set_current_auth(None)
    monkeypatch.setattr(erasure_ledger, "fetch_request_status", _row)
    out = await handlers.handle_erasure_status(ErasureStatusInput(erasure_id="e1"))
    assert out.failure_reason == "max_attempts (5) exceeded; last: memory.tombstone: ValueError"


async def test_a_reason_in_no_known_shape_reads_as_a_fixed_reason(monkeypatch) -> None:
    """A failed saga always says it failed: a stored reason the cut leaves nothing of
    reads as the fixed reason, never as `None` or `""`."""
    from server.auth.context import set_current_auth
    from server.erasure.api.erasure import ErasureListInput, ErasureStatusInput
    from server.erasure.app import handlers
    from server.erasure.domain.failure_reason import UNSHOWN_REASON

    # A driver's lead word (`Code`) is not a kind: nothing of this reason is shown.
    raw = "Code: 241. DB::Exception: Memory limit (total) exceeded (ch-internal-7:9440)"
    row = {
        "id": "e1",
        "org": "o",
        "scope_type": "namespace",
        "scope_value": "ns",
        "requester": "r",
        "status": "failed",
        "current_step": 3,
        "requested_at": _now(),
        "completed_at": None,
        "failure_reason": raw,
    }

    async def _row(erasure_id: str) -> dict[str, Any]:
        return row

    async def _rows(org, **_kw) -> list[dict[str, Any]]:
        return [row]

    set_current_auth(None)
    monkeypatch.setattr(erasure_ledger, "fetch_request_status", _row)
    monkeypatch.setattr(erasure_ledger, "list_requests", _rows)
    status = await handlers.handle_erasure_status(ErasureStatusInput(erasure_id="e1"))
    listed = await handlers.handle_erasure_list(ErasureListInput(org="o"))
    assert status.failure_reason == UNSHOWN_REASON
    assert [r.failure_reason for r in listed.rows] == [UNSHOWN_REASON]


async def test_erasure_list_cuts_a_reason_stored_before_the_upgrade(monkeypatch) -> None:
    from server.auth.context import set_current_auth
    from server.erasure.api.erasure import ErasureListInput
    from server.erasure.app import handlers

    async def _rows(org, **_kw) -> list[dict[str, Any]]:
        return [
            {
                "id": "e1",
                "scope_type": "namespace",
                "scope_value": "ns",
                "requester": "r",
                "status": "failed",
                "requested_at": _now(),
                "completed_at": None,
                "failure_reason": f"external.delete_namespace: ErasureBackendError: {_DRIVER_TEXT}",
            }
        ]

    set_current_auth(None)
    monkeypatch.setattr(erasure_ledger, "list_requests", _rows)
    out = await handlers.handle_erasure_list(ErasureListInput(org="o"))
    assert [r.failure_reason for r in out.rows] == [
        "external.delete_namespace: ErasureBackendError"
    ]


async def test_erasure_export_cuts_an_erasure_failure_written_before_the_upgrade(
    monkeypatch,
) -> None:
    """`erasure.export` returns the scope's audit rows: an `erasure.failed` subject an
    older build wrote with the driver's text shows the step and the kind."""
    from server.erasure.app import handlers
    from server.erasure.store import exports as erasure_exports

    failed = {"erasure_id": "e1", "error": f"memory.tombstone: ValueError: {_DRIVER_TEXT}"}
    other = {"key": "k", "note": _DRIVER_TEXT}

    async def _rows(org, namespace, *, limit, shown) -> list[dict[str, Any]]:
        return [
            {"event_type": "erasure.failed", "subject": json.dumps(failed)},
            {"event_type": "memory.set", "subject": json.dumps(other)},
        ]

    monkeypatch.setattr(erasure_exports, "export_audit_namespace", _rows)
    rows, _n, _more = await handlers._export_audit_log(
        "o", "namespace", "ns", limit=10, shown=erasure_exports._EVERY
    )
    assert json.loads(str(rows[0]["subject"]))["error"] == "memory.tombstone: ValueError"
    assert rows[1]["subject"] == json.dumps(other)  # another event as stored


def test_a_step_failing_with_a_loom_error_keeps_its_code_and_message() -> None:
    from server.core.errors import BackendUnavailableError

    err = saga_steps.ErasureStepError(
        "memory.tombstone", BackendUnavailableError("ClickHouse is unavailable; retry")
    )
    assert str(err) == "memory.tombstone: BACKEND_UNAVAILABLE: ClickHouse is unavailable; retry"


async def test_re_verify_run_reports_an_unread_directory_and_goes_on(monkeypatch, capsys) -> None:
    """A user saga whose directory cannot be read is reported; the run still reports the
    next saga."""
    from server.cli import hygiene

    async def fake_list(*, org=None, ch=None):
        user = _ledger_row(id="e1", scope_type="user_id", scope_value="alice")
        return [user, _ledger_row(id="e2", attempts=5)]

    async def no_tables(org, st, sv, *, ch=None, spellings=()):
        return {"loom.memory": 0}

    async def no_pg(*args: Any, **kw: Any) -> dict[str, int]:
        return {}

    async def directory_down(org, user_id):
        raise ConnectionError("directory unreachable")

    async def fake_counts(*, ch=None):
        return {"orphan_entity_vectors": 0, "orphan_graph_namespaces": 0}

    monkeypatch.setattr(erasure_ledger, "list_failed_requests", fake_list)
    monkeypatch.setattr(erasure_census, "table_residue", no_tables)
    monkeypatch.setattr(erasure_census, "pg_residue", no_pg)
    monkeypatch.setattr(erasure_health, "integrity_counts", fake_counts)
    monkeypatch.setattr("server.erasure.app.saga_steps.folded_spellings", directory_down)
    args = argparse.Namespace(
        org="o",
        id=None,
        resume=False,
        skip_external=False,
        orphan_graph=False,
        erase=False,
        batch=200,
        show=20,
        requester="t",
        purge=False,
        completed_since=None,
    )
    assert await hygiene._re_verify_run(object(), args) == 1
    out = capsys.readouterr().out
    assert "e1 o/user_id: directory unreadable" in out and "e2 o/namespace_list" in out


_SESSION = '{"namespace": "team", "session_id": "s1"}'


async def test_re_verify_counts_session_tables(monkeypatch) -> None:
    """A failed session saga is counted by its session, as its saga counted."""
    from server.cli import hygiene

    row = _ledger_row(scope_type="session", scope_value=_SESSION, purge=1)
    assert hygiene._re_verify_scope(row) == ("session", _SESSION, True)
    counted: list[Any] = []

    async def fake_list(*, org=None, ch=None):
        return [row]

    async def fake_census(org, st, sv, *, ch=None, spellings=()):
        counted.append((st, sv, list(spellings)))
        return {"loom.memory_evidence": 2}

    async def fake_counts(*, ch=None):
        return {"orphan_entity_vectors": 0, "orphan_graph_namespaces": 0}

    monkeypatch.setattr(erasure_ledger, "list_failed_requests", fake_list)
    monkeypatch.setattr(erasure_census, "table_residue", fake_census)
    monkeypatch.setattr(erasure_health, "integrity_counts", fake_counts)
    args = argparse.Namespace(
        org="o",
        id=None,
        resume=False,
        skip_external=False,
        orphan_graph=False,
        erase=False,
        batch=200,
        show=20,
        requester="t",
        purge=False,
        completed_since=None,
    )
    assert await hygiene._re_verify_run(object(), args) == 1
    assert counted == [("session", _SESSION, [])]


async def test_re_verify_completed_skips_session_saga(capsys) -> None:
    """A completed session saga is never re-checked: its checks are of tables a session
    saga never reaches, and its session may hold turns written after it."""
    from server.cli import hygiene

    row = _ledger_row(scope_type="session", scope_value=_SESSION, status="completed")
    assert await hygiene._re_verify_completed(object(), row, resume=True) == 0
    assert "o/session completed: nothing to re-check" in capsys.readouterr().out


def _purge_args(*, resume: bool) -> argparse.Namespace:
    return argparse.Namespace(
        org="o",
        id=None,
        resume=resume,
        skip_external=False,
        orphan_graph=False,
        erase=False,
        batch=200,
        show=20,
        requester="t",
        purge=True,
        completed_since=None,
    )


def _purge_world(monkeypatch, *, stamped: dict[str, int]) -> tuple[list[Any], list[Any], list[Any]]:
    """Four completed sagas: one an older build tombstoned (its row says no delete), one
    that deleted, a single-namespace one an older build recorded as deleting but
    tombstoned (no census column), and a single-namespace one this build ran. Each scope
    holds `stamped` rows stamped at or before its census until a delete takes them."""
    cut = datetime(2026, 1, 2, 3, 4, 5)
    tombstoned = _ledger_row(
        id="t1", steps_completed=["memory.tombstone"], failure_reason="", verified_at=cut
    )
    tombstoned["purge"] = False
    deleted = _ledger_row(id="d1", failure_reason="", verified_at=cut, purge=True)
    one_ns = _ledger_row(
        id="n1",
        scope_type="namespace",
        scope_value="lme-9",
        failure_reason="",
        verified_at=cut,
        purge=True,
    )
    one_ns_new = {**one_ns, "id": "n2", "census": '{"loom.memory": 0}'}
    asked: list[Any] = []
    counted: list[Any] = []
    deletes: list[Any] = []
    left = {"t1": dict(stamped), "n1": dict(stamped)}

    async def fake_completed(*, since, org=None, ch=None):
        asked.append(since)
        return [tombstoned, deleted, one_ns, one_ns_new]

    async def no_mirrors(org, names, *, live_only=False, ch=None):
        return {}

    async def count(org, scope_type, scope_value, *, before, ch=None):
        counted.append((scope_type, scope_value, before))
        return dict(left["t1" if scope_value == ["lme-1"] else "n1"])

    async def delete(org, scope_type, scope_value, *, before, ch=None):
        saga = erasure_mutations.current_saga()
        deletes.append((saga, scope_type, scope_value, before))
        left[saga[0]] = dict.fromkeys(stamped, 0)
        return sum(stamped.values())

    monkeypatch.setattr(erasure_ledger, "list_completed_requests", fake_completed)
    monkeypatch.setattr("server.erasure.app.saga_steps._mirrors_of", no_mirrors)
    monkeypatch.setattr(stamped_rows, "count_stamped", count)
    monkeypatch.setattr(stamped_rows, "delete_stamped", delete)
    monkeypatch.setattr(erasure_health, "integrity_counts", _zero_gauges)
    return asked, counted, deletes


async def test_purge_deletes_what_the_sagas_an_older_build_tombstoned_stamped(
    monkeypatch, capsys
) -> None:
    from server.cli import hygiene

    stamped = {"loom.memory": 4, "loom.memory_embeddings": 4, "loom.entity_summaries": 0}
    asked, counted, deletes = _purge_world(monkeypatch, stamped=stamped)
    cut = datetime(2026, 1, 2, 3, 4, 5)
    # read-only: counted and listed, nothing deleted, exit 1 while rows are left
    assert await hygiene._re_verify_run(object(), _purge_args(resume=False)) == 1
    assert deletes == [] and asked[0].year == 1970  # every completed saga the ledger holds
    # the two an older build may have tombstoned, each by its own census time
    assert counted == [("namespace", ["lme-1"], cut), ("namespace", "lme-9", cut)]
    out = capsys.readouterr().out
    assert "2 completed saga(s) an older build may have tombstoned" in out
    line = 'completed: 8 stamped by 2026-01-02 03:04:05 {"memory": 4, "memory_embeddings": 4}'
    assert line in out
    assert "d1" not in out and "n2" not in out
    # resumed: each saga's own id names its deletes, bounded by its census time
    assert await hygiene._re_verify_run(object(), _purge_args(resume=True)) == 0
    assert deletes == [
        (("t1", "stamped.delete"), "namespace", ["lme-1"], cut),
        (("n1", "stamped.delete"), "namespace", "lme-9", cut),
    ]
    assert "deleted 8; left 0" in capsys.readouterr().out


async def test_purge_exits_1_while_stamped_rows_are_left(monkeypatch, capsys) -> None:
    from server.cli import hygiene

    _, _, deletes = _purge_world(monkeypatch, stamped={"loom.memory": 5})

    async def stuck(org, scope_type, scope_value, *, before, ch=None):
        deletes.append(scope_value)
        return 0

    monkeypatch.setattr(stamped_rows, "delete_stamped", stuck)
    assert await hygiene._re_verify_run(object(), _purge_args(resume=True)) == 1
    assert len(deletes) == 2
    assert "deleted 0; left 5" in capsys.readouterr().out


async def test_purge_leaves_a_scope_with_nothing_stamped_alone(monkeypatch) -> None:
    from server.cli import hygiene

    _, counted, deletes = _purge_world(monkeypatch, stamped={"loom.memory": 0})
    assert await hygiene._re_verify_run(object(), _purge_args(resume=True)) == 0
    assert len(counted) == 2 and deletes == []


async def test_purge_refuses_a_row_with_no_census_time(monkeypatch) -> None:
    from server.cli import hygiene

    _purge_world(monkeypatch, stamped={"loom.memory": 1})
    row = _ledger_row(id="t9", failure_reason="", verified_at=None, purge=False)
    with pytest.raises(ValueError, match="no census time"):
        await hygiene._re_verify_purge(object(), row, resume=True)


async def test_purge_takes_no_skip_external(monkeypatch, capsys) -> None:
    from server.cli import hygiene

    args = _purge_args(resume=True)
    args.skip_external = True
    assert await hygiene._re_verify_run(object(), args) == 2
    assert "not --completed-since or --purge" in capsys.readouterr().err


async def test_turn_maps_left_before_the_census_are_counted_and_deleted(capsys) -> None:
    """A saga a build with no turn map step completed leaves the maps written before its
    census: the repair counts them and, resuming, deletes those versions only."""
    from datetime import datetime

    from server.cli import hygiene
    from server.erasure.store import steps_discussion_turns

    counts = iter([2, 0])
    deleted: list[Any] = []

    async def count_before(org, st, sv, *, spellings, verified_at, ch=None):
        return next(counts)

    async def delete_by_user(org, spellings, *, before=None, ch=None):
        deleted.append((org, list(spellings), before))
        return 2

    since = datetime(2026, 10, 17, 8, 0)
    mp = pytest.MonkeyPatch()
    try:
        mp.setattr(steps_discussion_turns, "count_before", count_before)
        mp.setattr(steps_discussion_turns, "delete_by_user", delete_by_user)
        left = await hygiene._discussion_turns_left(
            object(), {"org": "o", "id": "c1"}, "user", "ana", ["ana"], since, resume=True
        )
    finally:
        mp.undo()
    assert left == 0 and deleted == [("o", ["ana"], since)]
    assert "turn maps before the census: deleted 2; left 0" in capsys.readouterr().out
