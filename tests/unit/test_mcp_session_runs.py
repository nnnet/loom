"""One implicit run per MCP session.

The transport mints a run on a session's first run-scoped tool call, stamps
it into writes' `run_id`, labels reads through the ledger ContextVar (never
the filtering `run_id` field), closes it on DELETE /mcp or idle, and never
fails a tool call on a ledger error. Handlers are stubbed; no ClickHouse.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from server.observability import run_context
from server.observability.ledger import run_id_of
from server.operations.registry import OPERATIONS_BY_NAME
from server.tasks.domain.session_runs import session_run_id
from server.transport import mcp_call, mcp_runs

DEFAULTS = {"org": "clickhouse", "namespace": "ns-a", "agent": "cursor"}


CALLER = mcp_runs.Caller()


def rid(session_id: str) -> str:
    """The implicit run id of `session_id` under DEFAULTS' org, for an unpinned caller."""
    return session_run_id("clickhouse", CALLER.subject, session_id)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    from server.settings import settings

    monkeypatch.setattr(settings, "mcp_session_run_idle_seconds", 1800)
    mcp_runs.reset()
    run_context.set_ledger_run("")
    run_context.set_session_run("")
    yield
    mcp_runs.reset()
    run_context.set_ledger_run("")
    run_context.set_session_run("")


async def _call(
    op: Any, arguments: dict[str, Any], defaults: dict[str, str] | None = None
) -> tuple[mcp_runs.Caller | None, bool]:
    """One admitted `tools/call` of session `s`, as the transport runs it. It starts
    with no run bound, as `begin_call` leaves it: what a test reads after the call is
    what this call bound, not what the call before it did. Returns what the stamp did."""
    run_context.set_ledger_run("")
    run_context.set_session_run("")
    defaults = DEFAULTS if defaults is None else defaults
    caller, stamped = mcp_call._stamp_session_run(op, arguments, defaults, "s")
    await mcp_call._bind_session_run(op, defaults, "s", caller)
    await mcp_runs.drain_ledger_writes()
    return caller, stamped


class _Ledger:
    """Records begin/complete calls; mints predictable ids."""

    def __init__(self) -> None:
        self.begins: list[Any] = []
        self.completes: list[Any] = []
        self.fail_begin = False
        # run_id -> the namespace its row was begun in.
        self.active: dict[str, str] = {}

    async def active_runs(self, org: str, run_id: str) -> list[dict[str, Any]]:
        if run_id not in self.active:
            return []
        return [{"org": org, "namespace": self.active[run_id], "run_id": run_id}]

    async def begin(self, inp: Any, *, started_at: Any) -> None:
        if self.fail_begin:
            raise RuntimeError("ledger down")
        self.begins.append(inp)
        self.active[inp.run_id] = inp.namespace

    async def fetch(self, ch: Any, org: str, ns: str, run_id: str) -> dict[str, Any] | None:
        return {"status": "active", "metadata": "{}"} if run_id in self.active else None

    async def complete(self, ch: Any, inp: Any, existing: Any, **_: Any) -> None:
        self.completes.append(inp)
        self.active.pop(inp.run_id, None)


@pytest.fixture
def ledger(monkeypatch) -> _Ledger:
    import server.tasks.app.run as h

    led = _Ledger()
    monkeypatch.setattr(h, "begin_session_run", led.begin)
    monkeypatch.setattr(h, "active_session_runs", led.active_runs)
    monkeypatch.setattr(h, "_complete", led.complete)
    monkeypatch.setattr(h.runs_store, "fetch_run", led.fetch)
    return led


# ---- which ops take / stamp the session run ----


def test_a_viewer_op_that_writes_is_stamped_like_any_write() -> None:
    """The read/write split is `Operation.read_only`, the rule readOnlyHint
    reads: an idempotent VIEWER op that is audited or marked `writes`
    changes state, so its `run_id` is provenance, not a filter."""
    import dataclasses

    search = OPERATIONS_BY_NAME["memory.search"]
    assert not mcp_runs.stamps_run(search)
    assert mcp_runs.stamps_run(dataclasses.replace(search, audit=True))
    assert mcp_runs.stamps_run(dataclasses.replace(search, writes=True))


def test_a_conversation_update_keeps_the_threads_run() -> None:
    """A thread's `run_id` is its binding: an update that names none keeps it, so the
    session run is not stamped on it."""
    assert not mcp_runs.stamps_run(OPERATIONS_BY_NAME["conversation.update"])


def test_a_brief_save_that_names_no_run_is_labelled_and_fills_none(ledger: _Ledger) -> None:
    """A brief save's `run_id` names the run whose change summary the save fills, which
    the session's run is not: a save over MCP that names no run still names none, so no
    summary is filled, and the call is labelled with the session's run."""
    save = OPERATIONS_BY_NAME["session.brief_save"]

    async def _run() -> None:
        arguments = {"sections": {"done": [{"what": "pinned the runner image"}]}}
        _, stamped = await _call(save, arguments)
        assert not stamped and "run_id" not in arguments
        assert run_context.current_ledger_run() == rid("s")
        assert [b.run_id for b in ledger.begins] == [rid("s")]

    asyncio.run(_run())


def test_writes_stamp_reads_label_ledger_and_code_never() -> None:
    ops = OPERATIONS_BY_NAME
    assert mcp_runs.stamps_run(ops["memory.set"])
    assert mcp_runs.stamps_run(ops["memory.update"])
    assert mcp_runs.stamps_run(ops["observe.record"])
    # Reads take the run (labelled) but are never stamped: run_id filters them.
    for name in ("memory.search", "memory.ask", "memory.get"):
        assert mcp_runs.takes_run(ops[name]), name
        assert not mcp_runs.stamps_run(ops[name]), name
    # The ledger's own verbs and the code plane are outside the session run.
    for name in ("run.begin", "run.complete", "run.get"):
        assert not mcp_runs.takes_run(ops[name]), name
    code = [o for n, o in ops.items() if n.startswith("code.")]
    assert code and not any(mcp_runs.takes_run(o) for o in code)
    # A question is asked on the run the call names or claims, never the session's.
    assert not mcp_runs.takes_run(ops["question.ask"])


def test_the_label_is_the_id_of_the_sessions_run_and_empty_where_it_has_none() -> None:
    """One derivation: a call is labelled, and `run.begin` records a label, under the
    conditions the session has a run under."""
    assert mcp_runs.session_label("s", DEFAULTS, CALLER.subject) == rid("s")
    assert mcp_runs.session_label("s", DEFAULTS, "sa:t") == session_run_id(
        "clickhouse", "sa:t", "s"
    )
    without = [
        ("", DEFAULTS),
        (None, DEFAULTS),
        ("s", None),
        ("s", {**DEFAULTS, "org": "-"}),
        ("s", {**DEFAULTS, "namespace": ""}),
        ("s", {"org": "clickhouse", "agent": "cursor"}),
        ("s", {**DEFAULTS, "agent": "-"}),
    ]
    for session_id, defaults in without:
        assert mcp_runs.session_label(session_id, defaults, CALLER.subject) == ""
        assert mcp_runs.run_id_for(session_id, defaults, CALLER) is None
    assert mcp_runs.run_id_for("s", DEFAULTS, CALLER) == rid("s")
    assert mcp_runs.run_id_for("s", DEFAULTS, None) is None


def test_a_run_begin_in_the_wait_after_a_failed_begin_still_records_the_session_run(
    ledger: _Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The wait after a failed first begin is this process's alone: its reads of the
    session go unlabelled meanwhile, but another process labels them, and this one does
    again after the wait. A run opened in the wait therefore names the session's run."""
    import json

    import server.tasks.app.run as h
    from server.tasks.api.models_run import RunBeginInput
    from tests.unit.ch_fake import RecordingCH

    begin, read = OPERATIONS_BY_NAME["run.begin"], OPERATIONS_BY_NAME["knowledge.get"]
    ch = RecordingCH()
    ch.on("FROM loom.run_state FINAL", [])  # the run has no live state yet
    monkeypatch.setattr(h, "get_client", lambda: ch)

    async def _run() -> None:
        ledger.fail_begin = True
        await _call(read, {"source_uri": "doc://runbooks/backup"})
        assert ledger.begins == [] and mcp_runs.run_id_for("s", DEFAULTS, CALLER) is None

        await _call(read, {"source_uri": "doc://runbooks/backup"})
        assert run_context.current_ledger_run() == ""

        await _call(begin, {"goal": "g"})
        assert run_context.current_session_run() == rid("s")
        await h.handle_run_begin(
            RunBeginInput(org="clickhouse", namespace="ns-a", agent="cursor", goal="g")
        )

    asyncio.run(_run())
    (row,) = ch.inserted("agent_runs")
    assert json.loads(row["metadata"]) == {"session_run": rid("s")}


def test_a_tokens_reads_and_its_run_begin_carry_the_id_bound_to_its_subject(
    ledger: _Ledger,
) -> None:
    """The session run's id binds the token's subject. The read's label and the id
    `run.begin` records take it from the same token, so they are one id."""
    from tests.unit.principals import acting_as, principal

    begin, read = OPERATIONS_BY_NAME["run.begin"], OPERATIONS_BY_NAME["knowledge.get"]
    label = session_run_id("clickhouse", "sa:t", "s")
    assert label != rid("s")

    async def _run() -> None:
        await _call(read, {"source_uri": "doc://runbooks/backup"})
        assert run_context.current_ledger_run() == label
        assert [b.run_id for b in ledger.begins] == [label]

        await _call(begin, {"goal": "g"})
        assert run_context.current_ledger_run() == ""
        assert run_context.current_session_run() == label

    token = principal("writer", org="clickhouse", namespaces=("ns-a",), subject="sa:t")
    with acting_as(token):
        asyncio.run(_run())


def test_a_procedure_match_files_its_search_under_the_sessions_run(
    ledger: _Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`procedure.match` runs a memory search, which writes an exposure row and a trace
    row under `ledger_run_for` of its own `run_id`. The match's input has no `run_id`, so
    the search names none and both rows take the session's run. The search is stubbed;
    the exposure row is the one the search's own writer stores for the hit it is given."""
    from types import SimpleNamespace

    import server.core.ch as ch_module
    from server.memory.api.models_procedure import ProcedureMatchInput
    from server.memory.app import after_write, procedure
    from server.memory.app.search import telemetry
    from server.settings import settings
    from tests.unit.ch_fake import RecordingCH

    match = OPERATIONS_BY_NAME["procedure.match"]
    ch = RecordingCH()
    monkeypatch.setattr(ch_module, "get_client", lambda: ch)
    monkeypatch.setattr(settings, "memory_exposure_ledger_enabled", True)
    filed_under: list[str] = []

    async def search(search_in: Any) -> Any:
        filed_under.append(run_context.ledger_run_for(search_in.run_id))
        telemetry._schedule_exposure(search_in, [SimpleNamespace(memory_key="procedure_rollback")])
        return SimpleNamespace(results=[])

    monkeypatch.setattr("server.memory.app.search.handle_memory_search", search)

    async def _run() -> None:
        arguments = {"situation": "a deploy fails"}
        _, stamped = await _call(match, arguments)
        assert not stamped and "run_id" not in arguments
        await procedure.handle_procedure_match(
            ProcedureMatchInput(org="clickhouse", namespace="ns-a", agent="cursor", **arguments)
        )
        await after_write.drain()

    asyncio.run(_run())
    assert filed_under == [rid("s")]
    (exposure,) = ch.inserted("memory_exposures")
    assert (exposure["run_id"], exposure["returned_keys"]) == (rid("s"), ["procedure_rollback"])


def test_a_run_begin_carries_the_sessions_label_and_begins_no_run(ledger: _Ledger) -> None:
    """`run.begin` takes no session run, so its call begins none. It still carries the
    id the session's reads are labelled with, which the run it opens records: the id a
    labelled read of the session is filed under."""
    begin, read = OPERATIONS_BY_NAME["run.begin"], OPERATIONS_BY_NAME["knowledge.get"]

    async def _run() -> None:
        caller, stamped = await _call(begin, {"goal": "g"})
        assert caller is None and not stamped
        assert run_context.current_session_run() == rid("s")
        assert run_context.current_ledger_run() == "" and ledger.begins == []

        arguments = {"source_uri": "doc://runbooks/backup"}
        _, stamped = await _call(read, arguments)
        assert not stamped and "run_id" not in arguments
        assert run_context.current_ledger_run() == run_context.current_session_run() == rid("s")
        assert [b.run_id for b in ledger.begins] == [rid("s")]

    asyncio.run(_run())


def test_a_run_begin_from_a_token_with_no_default_namespace_carries_no_label(
    ledger: _Ledger,
) -> None:
    """Such a session has no run, so its reads are filed under none: a `run.begin`
    there must not record an id that no receipt carries."""
    begin, read = OPERATIONS_BY_NAME["run.begin"], OPERATIONS_BY_NAME["knowledge.get"]
    defaults = {"org": "clickhouse", "namespace": "", "agent": "cursor"}

    async def _run() -> None:
        await _call(read, {"source_uri": "doc://runbooks/backup"}, defaults)
        assert run_context.current_ledger_run() == "" and ledger.begins == []

        await _call(begin, {"goal": "g"}, defaults)
        assert run_context.current_session_run() == ""

    asyncio.run(_run())


def test_a_call_with_no_session_carries_no_label(ledger: _Ledger) -> None:
    async def _run() -> str:
        run_context.set_session_run(rid("an-earlier-call"))
        await mcp_call._bind_session_run(OPERATIONS_BY_NAME["run.begin"], DEFAULTS, "", None)
        return run_context.current_session_run()

    assert asyncio.run(_run()) == ""


def test_an_assistant_call_carries_no_session_label() -> None:
    """An assistant call opens no session run: its reads are filed under its answer."""
    from server.transport.assistant_call import set_answer_run, set_assistant_call

    async def _run() -> tuple[str, str]:
        set_assistant_call(True)
        set_answer_run("chatcmpl-1")
        await mcp_call._bind_session_run(OPERATIONS_BY_NAME["memory.search"], DEFAULTS, "s", None)
        return run_context.current_ledger_run(), run_context.current_session_run()

    assert asyncio.run(_run()) == ("chatcmpl-1", "")


def test_each_call_of_a_batch_starts_with_no_session_label() -> None:
    """A batch runs its entries in one task: an entry that is refused before it is
    admitted must not carry the label the entry before it bound."""
    import contextvars

    from server.transport._common import begin_call

    def _second_entry() -> str:
        run_context.set_session_run(rid("s"))
        begin_call()
        return run_context.current_session_run()

    # In a copy: `begin_call` binds request state the next test must not inherit.
    assert contextvars.copy_context().run(_second_entry) == ""


# ---- ensure: one run per session, begun once ----


def test_ensure_mints_one_run_per_session_and_reuses_it(ledger: _Ledger) -> None:
    async def _run() -> None:
        r1 = await mcp_runs.ensure("sess-1", DEFAULTS, CALLER, now=100.0)
        r2 = await mcp_runs.ensure("sess-1", DEFAULTS, CALLER, now=101.0)
        r3 = await mcp_runs.ensure("sess-2", DEFAULTS, CALLER, now=102.0)
        assert r1 is not None and r2 is r1 and r1.run_id == rid("sess-1")
        assert r3 is not None and r3.run_id == rid("sess-2")
        assert rid("sess-1") in mcp_runs._RUNS and rid("sess-2") in mcp_runs._RUNS
        await mcp_runs.drain_ledger_writes()  # run.begin lands off the call's path
        b = ledger.begins[0]
        assert b.run_id == rid("sess-1")
        assert (b.org, b.namespace, b.agent, b.session_id) == (
            "clickhouse",
            "ns-a",
            "cursor",
            "sess-1",
        )
        # A label: a read's query may reach any namespace the caller reads.
        assert b.goal == "mcp session (cursor)"
        assert b.environment == "mcp" and b.consumer == "cursor"
        assert b.metadata == {"implicit": True, "transport": "mcp", "subject": ""}
        assert len(mcp_runs._RUNS) == 2

    asyncio.run(_run())


def test_a_sibling_worker_does_not_begin_the_sessions_run_again(ledger: _Ledger) -> None:
    """Another web process serving the same session finds the run active and
    joins it; once the run is closed, a later call reopens it."""

    async def _run() -> None:
        await mcp_runs.ensure("sess-1", DEFAULTS, CALLER, now=100.0)
        await mcp_runs.drain_ledger_writes()
        mcp_runs.reset()  # the next call lands on a sibling worker
        await mcp_runs.ensure("sess-1", DEFAULTS, CALLER, now=101.0)
        await mcp_runs.drain_ledger_writes()
        assert len(ledger.begins) == 1
        await mcp_runs.close_session("sess-1", "clickhouse", "-")
        await mcp_runs.ensure("sess-1", DEFAULTS, CALLER, now=103.0)
        await mcp_runs.drain_ledger_writes()
        assert len(ledger.begins) == 2

    asyncio.run(_run())


def test_ensure_needs_a_session_and_an_identity(ledger: _Ledger) -> None:
    async def _run() -> None:
        assert await mcp_runs.ensure(None, DEFAULTS, CALLER) is None
        assert await mcp_runs.ensure("s", None, CALLER) is None
        assert (
            await mcp_runs.ensure("s", {"org": "-", "namespace": "-", "agent": "-"}, CALLER) is None
        )
        assert ledger.begins == []

    asyncio.run(_run())


def test_begin_failure_is_swallowed_and_not_retried_every_call(ledger: _Ledger) -> None:
    async def _run() -> None:
        ledger.fail_begin = True
        # The call gets its run at once; the failed begin forgets it.
        assert await mcp_runs.ensure("s", DEFAULTS, CALLER, now=10.0) is not None
        await mcp_runs.drain_ledger_writes()
        assert mcp_runs.current(rid("s")) is None
        ledger.fail_begin = False
        # Within a check interval the failed session is not retried (no
        # run.begin per tool call while the ledger is down) …
        assert await mcp_runs.ensure("s", DEFAULTS, CALLER, now=20.0) is None
        assert ledger.begins == []
        # … and after it, it is.
        r = await mcp_runs.ensure("s", DEFAULTS, CALLER, now=10.0 + mcp_runs.CHECK_INTERVAL_S)
        assert r is not None and r.run_id == rid("s")

    asyncio.run(_run())


def test_failed_begins_are_capped_like_the_runs(ledger: _Ledger, monkeypatch) -> None:
    monkeypatch.setattr(mcp_runs._BEGIN_FAILED_AT, "_maxsize", 2)

    async def _run() -> None:
        ledger.fail_begin = True
        for session in ("a", "b", "c"):
            await mcp_runs.ensure(session, DEFAULTS, CALLER, now=10.0)
        await mcp_runs.drain_ledger_writes()
        failed = [s for s in "abc" if rid(s) in mcp_runs._BEGIN_FAILED_AT]
        assert failed == ["b", "c"]

    asyncio.run(_run())


# ---- close: DELETE /mcp; the cache cap ----


def test_close_session_completes_with_outcome_none(ledger: _Ledger) -> None:
    async def _run() -> None:
        await mcp_runs.ensure("s", DEFAULTS, CALLER, now=100.0)
        assert await mcp_runs.close_session("s", "clickhouse", "-") is True
        assert await mcp_runs.close_session("s", "clickhouse", "-") is False  # already gone
        assert await mcp_runs.close_session("never-seen", "clickhouse", "-") is False
        c = ledger.completes[0]
        assert (c.org, c.namespace, c.run_id) == ("clickhouse", "ns-a", rid("s"))
        assert c.status == "completed" and c.outcome == "none" and c.memories_used == []
        assert c.duration_ms == 0  # from the run's start, which every process shares
        assert c.metadata == {"closed_by": "mcp_session_end"}  # the ledger holds the calls
        assert len(mcp_runs._RUNS) == 0

    asyncio.run(_run())


def test_the_cap_forgets_the_idlest_run_without_closing_it(ledger: _Ledger, monkeypatch) -> None:
    """A cap, not a sign the session ended: the evicted session's next call joins
    its run, which only the idle sweep or a DELETE closes."""
    monkeypatch.setattr(mcp_runs._RUNS, "_maxsize", 2)

    async def _run() -> None:
        await mcp_runs.ensure("a", DEFAULTS, CALLER, now=0.0)
        await mcp_runs.ensure("b", DEFAULTS, CALLER, now=5.0)
        await mcp_runs.ensure("a", DEFAULTS, CALLER, now=10.0)  # a is now the fresher one
        await mcp_runs.ensure("c", DEFAULTS, CALLER, now=20.0)
        assert len(mcp_runs._RUNS) == 2 and mcp_runs.current(rid("b")) is None
        await mcp_runs.ensure("b", DEFAULTS, CALLER, now=30.0)
        await mcp_runs.drain_ledger_writes()
        assert ledger.completes == [] and len(ledger.begins) == 3  # b joined, not begun again

    asyncio.run(_run())


# ---- the ledger ContextVar: label without filtering ----


def test_ledger_run_labels_agent_events_and_exposures_but_not_the_hint() -> None:
    from server.memory.api.models_common import run_next_hint
    from server.memory.app import exposure_ledger

    declared = OPERATIONS_BY_NAME["memory.search"].input_model.model_fields
    undeclared = OPERATIONS_BY_NAME["knowledge.get"].input_model.model_fields
    assert "run_id" in declared and "run_id" not in undeclared
    assert run_id_of({"query": "q"}, declared) == ""
    token = run_context.set_ledger_run("run-9")
    try:
        # A read with no run of its own is labelled …
        assert run_id_of({"query": "q"}, declared) == "run-9"
        assert run_id_of({"run_id": "-"}, declared) == "run-9"
        # … an explicit run still wins where the op's input has the field …
        assert run_id_of({"run_id": "explicit"}, declared) == "explicit"
        # … and names nothing where it has none: the receipt reads the input.
        assert run_id_of({"run_id": "explicit"}, undeclared) == "run-9"
        assert run_context.ledger_run_for("-") == "run-9"
        assert run_context.ledger_run_for("explicit") == "explicit"
        # … and the run nudge is not produced by the implicit run: the read's
        # own run_id is what the handlers hand run_next_hint.
        assert run_next_hint(None) == "" and run_next_hint("-") == ""
        row = exposure_ledger.build_row(
            operation="memory.search",
            org="o",
            namespace="n",
            keys=["k"],
            run_id=run_context.ledger_run_for(None),
        )
        assert row["run_id"] == "run-9"
    finally:
        run_context.reset_ledger_run(token)
    assert run_id_of({"query": "q"}, declared) == ""
    assert (
        run_context.clean_run_id(" x" * 200).startswith("x")
        and len(run_context.clean_run_id("y" * 500)) == run_context.RUN_ID_MAX_CHARS
    )


# ---- _call_tool wiring (source-level, like the identity-order guard) ----


def test_call_tool_stamps_writes_only_and_binds_the_ledger_run() -> None:
    import inspect

    import server.transport.mcp_call as mcp_call

    call = inspect.getsource(mcp_call._call_tool)
    stamp_at = call.index("_stamp_session_run(op, arguments, defaults, mcp_session_id)")
    validate_at = call.index("_named_input(")
    authorized_at = call.index("await _authorize_call(")
    slot_at = call.index("_hold_tenant_slot(call, slots)")
    admitted_at = call.index("await _admission_refusal(call)")
    begin_at = call.index("input_obj = await _input_with_session_run(call, defaults, run_caller)")
    handler_at = call.index("result = await op.handler(input_obj)")
    # Stamped before validation; a call whose token names no org takes its org's slot once
    # authorized and before admission; begun only once the call is admitted, and before
    # the handler.
    assert stamp_at < validate_at < authorized_at < slot_at < admitted_at < begin_at < handler_at
    src = inspect.getsource(mcp_call._stamp_session_run)
    assert src.count('arguments["run_id"] =') == 1
    assert "set_ledger_run(session_run_id)" in inspect.getsource(mcp_call._bind_session_run)
    # Reads are never stamped, and a run the caller names is kept: the only assignment
    # follows both checks.
    named_at = src.index('if not run_id or named(str(arguments.get("run_id") or "")):')
    guard_at = src.index("if _mcp_runs.stamps_run(op, at_home=")
    assert named_at < guard_at < src.index('arguments["run_id"] = run_id')


@pytest.mark.parametrize("admitted", [False, True], ids=["refused", "admitted"])
def test_a_decision_reads_its_claimed_run_only_once_admitted(
    ledger: _Ledger, monkeypatch: pytest.MonkeyPatch, admitted: bool
) -> None:
    """A `decision.record` the gates refuse reads no claimed run; an admitted one that
    names no run hands its handler the run the header claims, in place of the session's."""
    import dataclasses

    checked: list[str] = []
    served: list[Any] = []

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return DEFAULTS

    async def _admission(call: Any) -> dict[str, Any] | None:
        return None if admitted else {"jsonrpc": "2.0", "id": call.req_id, "result": {}}

    async def _claimed(org: str, namespace: str, run_id: str) -> bool:
        checked.append(run_id)
        return True

    base = OPERATIONS_BY_NAME["decision.record"]

    async def _handler(inp: Any) -> Any:
        served.append(inp)
        return base.output_model.model_construct()

    op = dataclasses.replace(base, handler=_handler)
    monkeypatch.setitem(mcp_call.TOOLS_BY_NAME, op.mcp_tool_name, op)
    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr("server.transport.mcp_identity.caller_org", lambda auth: DEFAULTS["org"])
    monkeypatch.setattr(mcp_call, "_admission_refusal", _admission)
    monkeypatch.setattr(mcp_call, "claimed_active_run", _claimed)
    decision = {"category": "c", "scenario": "s", "reasoning": "r", "outcome": "o"}
    params = {"name": op.mcp_tool_name, "arguments": decision}

    async def _run() -> None:
        run_context.set_claimed_run("cc-1")
        await mcp_call._call_tool(1, params, mcp_session_id="s")
        await mcp_runs.drain_ledger_writes()

    asyncio.run(_run())
    if admitted:
        assert checked == ["cc-1"] and [inp.run_id for inp in served] == ["cc-1"]
    else:
        assert checked == [] and served == []


# ---- an op that reads its run in the call's namespace ----

REPORT_OP = "knowledge.reports.submit"
REPORT = {"org": "clickhouse", "namespace": "ns-a", "kind": "missing", "problem": "no runbook"}
MEMORY = {"org": "clickhouse", "namespace": "ns-b", "agent": "cursor", "memory_key": "k"}


def test_only_the_report_op_reads_its_run_and_it_is_one_the_session_stamps() -> None:
    """The set is the one place that names such ops. A name in it that no stamped op
    carries would guard nothing."""
    ops = OPERATIONS_BY_NAME
    assert {name for name, op in ops.items() if mcp_runs.reads_run(op)} == {REPORT_OP}
    assert mcp_runs.stamps_run(ops[REPORT_OP])
    assert not mcp_runs.stamps_run(ops[REPORT_OP], at_home=False)
    # Every other stamped op takes the run wherever its call is addressed.
    others = [op for op in ops.values() if mcp_runs.stamps_run(op) and op.name != REPORT_OP]
    assert others and all(mcp_runs.stamps_run(op, at_home=False) for op in others)


def test_a_report_takes_the_sessions_run_only_where_the_run_is_filed(ledger: _Ledger) -> None:
    """The session's run is filed in the default org and namespace, and a report's run
    is read in the report's namespace. Stamped into a report addressed elsewhere it
    names a run that namespace does not hold, which the handler refuses, and the caller
    cannot opt out: '-' and the empty string name no run either."""
    report, write = OPERATIONS_BY_NAME[REPORT_OP], OPERATIONS_BY_NAME["memory.set"]

    async def _run() -> None:
        # A padded name is the default one, as the gates read it.
        for at_home in ({}, {"namespace": " ns-a "}, {"org": " clickhouse"}):
            home = {**REPORT, **at_home}
            assert (await _call(report, home))[1] is True and home["run_id"] == rid("s")
        for away in ({"namespace": "ns-b"}, {"org": "other"}, {"namespace": "ns-b", "run_id": "-"}):
            arguments = {**REPORT, **away}
            assert (await _call(report, arguments))[1] is False
            assert arguments.get("run_id") == away.get("run_id")
            # The call is still a call of the session: its ledger row names the run.
            assert run_context.current_ledger_run() == rid("s")
        # A run the caller names is the caller's, at home or away: the handler reads it.
        named = {**REPORT, "namespace": "ns-b", "run_id": "run-9"}
        assert (await _call(report, named))[1] is False and named["run_id"] == "run-9"
        # A memory written in another namespace carries the session's run.
        memory = {**MEMORY, "value": "v"}
        assert (await _call(write, memory))[1] is True and memory["run_id"] == rid("s")

    asyncio.run(_run())
    assert [(b.namespace, b.run_id) for b in ledger.begins] == [("ns-a", rid("s"))]


async def _admitted(
    op_name: str, arguments: dict[str, Any], monkeypatch: pytest.MonkeyPatch, *, left_s: float
) -> Any:
    """A call of session `s` stamped, validated and bound as `_call_tool` does it, with
    `left_s` seconds of its latency budget left, up to where the handler would run. The
    begin it starts is not awaited."""
    op = OPERATIONS_BY_NAME[op_name]
    monkeypatch.setattr(mcp_call, "request_time_left_s", lambda _op: left_s)
    caller, stamped = mcp_call._stamp_session_run(op, arguments, DEFAULTS, "s")
    input_obj = op.input_model.model_validate(arguments)
    call = mcp_call._AdmittedCall(
        1, op, input_obj, arguments, None, "r", "s", "", "", SimpleNamespace(), stamped
    )
    await mcp_call._bind_session_run(op, DEFAULTS, "s", caller)
    return call


@pytest.fixture
def held_begin(ledger: _Ledger, monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """The run's first begin writes its row only once the event is set."""
    import server.tasks.app.run as h

    release = asyncio.Event()

    async def begin(inp: Any, *, started_at: Any) -> None:
        await release.wait()
        await ledger.begin(inp, started_at=started_at)

    monkeypatch.setattr(h, "begin_session_run", begin)
    return release


def test_a_report_that_is_the_sessions_first_call_waits_for_the_runs_row(
    ledger: _Ledger, held_begin: asyncio.Event, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The run's row is written beside the first call. A report that goes on to its
    handler at once has its run read before the row lands, and is refused."""

    async def _run() -> None:
        call = await _admitted(REPORT_OP, dict(REPORT), monkeypatch, left_s=float("inf"))
        assert call.stamped_run and call.input_obj.run_id == rid("s")
        waiting = asyncio.ensure_future(mcp_call._input_with_readable_run(call))
        for _ in range(5):
            await asyncio.sleep(0)
        assert not waiting.done() and ledger.active == {}
        held_begin.set()
        held = await waiting
        # The row is there before the handler is given the input that names it.
        assert ledger.active == {rid("s"): "ns-a"}
        assert held is call.input_obj and held.run_id == call.arguments["run_id"] == rid("s")

    asyncio.run(_run())


@pytest.mark.parametrize("left_s", [0.0, 0.01])
def test_a_report_whose_runs_row_is_not_written_in_time_names_no_run(
    ledger: _Ledger, held_begin: asyncio.Event, monkeypatch: pytest.MonkeyPatch, left_s: float
) -> None:
    """The wait is the request's: with its budget spent, or spent while waiting, the
    report is filed without the run. The begin is the session's and goes on. The call
    stays a stamped one, so a retry under one idempotency key hashes the same whether or
    not its run was kept."""

    async def _run() -> None:
        call = await _admitted(REPORT_OP, dict(REPORT), monkeypatch, left_s=left_s)
        held = await mcp_call._input_with_readable_run(call)
        assert held is call.input_obj and held.run_id == "" and "run_id" not in call.arguments
        assert held == OPERATIONS_BY_NAME[REPORT_OP].input_model.model_validate(REPORT)
        assert call.stamped_run and ledger.begins == []
        held_begin.set()
        await mcp_runs.drain_ledger_writes()
        assert [b.run_id for b in ledger.begins] == [rid("s")]
        # The session's next report finds the row and keeps the run, with no wait.
        later = await _admitted(REPORT_OP, dict(REPORT), monkeypatch, left_s=0.0)
        assert (await mcp_call._input_with_readable_run(later)).run_id == rid("s")

    asyncio.run(_run())


def test_a_report_after_a_failed_begin_names_no_run(
    ledger: _Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A begin that fails writes no row: the report that waited for it is filed without
    the run, as one on a process that does not hold the run is."""
    ledger.fail_begin = True

    async def _run() -> None:
        call = await _admitted(REPORT_OP, dict(REPORT), monkeypatch, left_s=float("inf"))
        assert call.stamped_run
        held = await mcp_call._input_with_readable_run(call)
        assert held.run_id == "" and "run_id" not in call.arguments
        assert mcp_runs.current(rid("s")) is None
        assert await mcp_runs.row_written(rid("s"), float("inf")) is False

    asyncio.run(_run())


def test_a_write_that_does_not_read_its_run_does_not_wait_for_the_row(
    ledger: _Ledger, held_begin: asyncio.Event, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A memory write's run is provenance nobody reads back in the call: it carries the
    session's run in another namespace, and the first call is not held for the begin."""

    async def _run() -> None:
        arguments = {**MEMORY, "value": "v"}
        call = await _admitted("memory.set", arguments, monkeypatch, left_s=float("inf"))
        held = await mcp_call._input_with_readable_run(call)
        assert held is call.input_obj and held.run_id == arguments["run_id"] == rid("s")
        assert ledger.begins == []
        held_begin.set()
        await mcp_runs.drain_ledger_writes()

    asyncio.run(_run())


def test_a_refused_call_begins_no_run(ledger: _Ledger, monkeypatch) -> None:
    """A call the gates refuse (here: a rate limit) carries the stamped id but
    writes no run row, so rotating Mcp-Session-Id cannot fill the ledger."""
    from server.transport import mcp_call

    stamped: list[str] = []

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return DEFAULTS

    async def _refuse(call: Any) -> dict[str, Any]:
        stamped.append(call.arguments.get("run_id"))
        return {"jsonrpc": "2.0", "id": call.req_id, "result": {"isError": True}}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr("server.transport.mcp_identity.caller_org", lambda auth: DEFAULTS["org"])
    monkeypatch.setattr(mcp_call, "_admission_refusal", _refuse)
    params = {"name": "loom_memory_set", "arguments": {"memory_key": "k", "value": "v"}}

    async def _run() -> None:
        await mcp_call._call_tool(1, params, mcp_session_id="s")
        await mcp_runs.drain_ledger_writes()

    asyncio.run(_run())
    assert stamped == [rid("s")]
    assert ledger.begins == [] and mcp_runs.current(rid("s")) is None


def test_delete_route_is_wired() -> None:
    import inspect

    import server.transport.mcp as mcp

    src = inspect.getsource(mcp.attach)
    assert '@router.delete("/mcp"' in src
    assert "_mcp_runs.close_session(" in src and "_mcp_runs.subject_of(auth)" in src
    assert src.index("set_current_auth(auth)") < src.index("_mcp_runs.close_session(")


def test_loom_search_labels_the_read_and_emits_the_run() -> None:
    """`search.query` (the loom_search tool) has no `run_id` field, yet the
    session run labels it: it is a read, so the run is never stamped."""
    import inspect

    op = OPERATIONS_BY_NAME["search.query"]
    assert mcp_runs.takes_run(op) and not mcp_runs.stamps_run(op)
    assert "run_id" not in op.input_model.model_fields
    # The search input itself never carries the session run (it would filter).
    from server.memory.app.loom_search import fanout

    fan = inspect.getsource(fanout.search_sections)
    mem_input = fan[fan.index("mem_input = MemorySearchInput(") : fan.index("know_input = ")]
    assert "run_id" not in mem_input
    assert "run_id" not in fan[: fan.index("mem_input = ")].split(")", 1)[0]


def test_working_memory_is_labelled_but_never_stamped() -> None:
    """A working-memory block's run_id is its scope. Stamped
    with the MCP session's run, `set`/`append` would land at `mcp-<session>`,
    where `replace` addressed without it answers 404 and no other connection
    or primer reads the note."""
    ops = OPERATIONS_BY_NAME
    wm = [n for n in ops if n.startswith("working_memory.")]
    assert {"working_memory.set", "working_memory.append", "working_memory.replace"} <= set(wm)
    for name in wm:
        if mcp_runs.takes_run(ops[name]):
            assert not mcp_runs.stamps_run(ops[name]), name
    assert mcp_runs.takes_run(ops["working_memory.set"])  # still labelled on the ledger


def test_a_delete_reaching_a_sibling_closes_the_run_by_id(ledger: _Ledger) -> None:
    async def _run() -> None:
        await mcp_runs.ensure("s", DEFAULTS, CALLER, now=0.0)
        await mcp_runs.drain_ledger_writes()
        mcp_runs.reset()  # the DELETE lands on a web process that never served it
        assert await mcp_runs.close_session("s", "", "-") is False  # no org, no lookup
        assert await mcp_runs.close_session("s", "clickhouse", "-") is True
        assert [(c.run_id, c.namespace) for c in ledger.completes] == [(rid("s"), "ns-a")]

    asyncio.run(_run())


def test_a_cached_run_is_checked_with_the_ledger_once_a_minute(ledger: _Ledger) -> None:
    """The idle sweep or a DELETE on another web process may close the run: the
    next check re-opens it, and joins it while it is active."""

    async def _run() -> None:
        first = await mcp_runs.ensure("s", DEFAULTS, CALLER, now=0.0)
        await mcp_runs.drain_ledger_writes()
        ledger.active.pop(rid("s"))  # a sibling closed it
        await mcp_runs.ensure("s", DEFAULTS, CALLER, now=10.0)  # within the minute
        await mcp_runs.drain_ledger_writes()
        assert len(ledger.begins) == 1
        again = await mcp_runs.ensure("s", DEFAULTS, CALLER, now=61.0)
        await mcp_runs.drain_ledger_writes()
        assert again is first and len(ledger.begins) == 2 and rid("s") in ledger.active
        await mcp_runs.ensure("s", DEFAULTS, CALLER, now=130.0)
        await mcp_runs.drain_ledger_writes()
        assert len(ledger.begins) == 2  # still active: joined

    asyncio.run(_run())


def test_a_session_run_lives_in_the_callers_org() -> None:
    """A DELETE knows only the caller, never a call's arguments, so the run sits
    in the caller's org and default namespace whatever a call names."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    arguments = {"org": "other", "namespace": "ns-b", "memory_key": "k", "value": "v"}
    mcp_call._stamp_session_run(OPERATIONS_BY_NAME["memory.set"], arguments, DEFAULTS, "s")
    assert arguments["run_id"] == rid("s")  # the caller's org, not the call's


def test_two_callers_sending_one_session_id_hold_two_runs(ledger: _Ledger) -> None:
    """The id binds the caller's principal: one's writes never carry the other's
    run, and one's DELETE never closes the other's."""

    async def _run() -> None:
        alice, bob = mcp_runs.Caller(subject="alice"), mcp_runs.Caller(subject="bob")
        a = await mcp_runs.ensure("shared", DEFAULTS, alice, now=0.0)
        b = await mcp_runs.ensure("shared", {**DEFAULTS, "namespace": "ns-b"}, bob, now=1.0)
        await mcp_runs.drain_ledger_writes()
        assert a is not None and b is not None and a.run_id != b.run_id
        assert [x.namespace for x in ledger.begins] == ["ns-a", "ns-b"]
        assert await mcp_runs.close_session("shared", "clickhouse", "bob") is True
        assert [c.run_id for c in ledger.completes] == [b.run_id]
        assert mcp_runs.current(a.run_id) is a

    asyncio.run(_run())


def test_a_failed_check_keeps_the_run_and_tries_again(ledger: _Ledger, monkeypatch) -> None:
    """Only a failed first begin waits a check interval; a check that cannot
    reach the ledger leaves the session's run in place."""
    import server.tasks.app.run as h

    async def _run() -> None:
        run = await mcp_runs.ensure("s", DEFAULTS, CALLER, now=0.0)
        await mcp_runs.drain_ledger_writes()

        async def _down(org: str, run_id: str) -> Any:
            raise RuntimeError("ledger down")

        monkeypatch.setattr(h, "active_session_runs", _down)
        assert await mcp_runs.ensure("s", DEFAULTS, CALLER, now=61.0) is run
        await mcp_runs.drain_ledger_writes()
        assert await mcp_runs.ensure("s", DEFAULTS, CALLER, now=62.0) is run
        monkeypatch.setattr(h, "active_session_runs", ledger.active_runs)
        assert await mcp_runs.ensure("s", DEFAULTS, CALLER, now=125.0) is run
        await mcp_runs.drain_ledger_writes()
        assert len(ledger.begins) == 1  # still active: joined, never begun twice

    asyncio.run(_run())


def test_a_delete_after_this_processs_begin_failed_still_asks_the_ledger(
    ledger: _Ledger,
) -> None:
    """A sibling began the run for the session's later calls; the client's DELETE
    lands on the process whose own begin failed."""

    async def _run() -> None:
        ledger.fail_begin = True
        await mcp_runs.ensure("s", DEFAULTS, CALLER, now=0.0)
        await mcp_runs.drain_ledger_writes()
        ledger.fail_begin = False
        ledger.active[rid("s")] = "ns-a"  # the sibling's begin
        assert await mcp_runs.close_session("s", "clickhouse", "-") is True
        assert [c.run_id for c in ledger.completes] == [rid("s")]

    asyncio.run(_run())


def _token(**claims: str) -> Any:
    """A service account's token with these read scope claims."""
    from server.auth.jwt import AuthInfo

    return AuthInfo(
        subject="sa:t",
        org="o",
        namespaces=("n",),
        roles=("writer",),
        is_service_account=True,
        **claims,
    )


_OWN_SESSION = {"read_scope": "own_session", "read_user_id": "u"}


@pytest.mark.parametrize(
    ("claims", "op_name", "arguments", "expected"),
    [
        # `memory.search` declares a user, a session and a read scope.
        ({}, "memory.search", {"user_id": "u"}, ("sa:t", "-", "-")),  # namespace-wide: no owner
        ({"read_user_id": "u"}, "memory.search", {}, ("sa:t", "u", "-")),  # a pinned user
        # The session the call names, not the MCP one.
        (_OWN_SESSION, "memory.search", {"session_id": "app-1"}, ("sa:t", "u", "app-1")),
        # The scope does not resolve: no session for an `own_session` token, another
        # user than the pin.
        (_OWN_SESSION, "memory.search", {}, None),
        ({"read_user_id": "u"}, "memory.search", {"user_id": "v"}, None),
        # `knowledge.get` declares none of the three, so none of them, named, changes
        # the caller: another user than the pin leaves the pin, a named session
        # completes no `own_session` scope, a named read scope narrows nothing.
        ({"read_user_id": "u"}, "knowledge.get", {"user_id": "v"}, ("sa:t", "u", "-")),
        (_OWN_SESSION, "knowledge.get", {"session_id": "app-1"}, None),
        ({}, "knowledge.get", {"read_scope": "own_user"}, ("sa:t", "-", "-")),
        ({}, "knowledge.get", {}, ("sa:t", "-", "-")),
    ],
)
def test_the_caller_is_the_one_the_calls_read_scope_resolves(
    claims: dict[str, str], op_name: str, arguments: dict[str, str], expected: Any
) -> None:
    """The caller is resolved from the arguments the op's input declares, the keys the
    read scope gate reads from that input. None is a call with no run, not a refused
    call: the gate admits `knowledge.get`, which is outside `SCOPED_OPS`, under a scope
    it cannot complete. A caller read from every argument answers None for the pin and
    the named read scope on `knowledge.get`, and a caller for its named session."""
    caller = mcp_runs.Caller.of_call(_token(**claims), OPERATIONS_BY_NAME[op_name], arguments)
    got = None if caller is None else (caller.subject, caller.user_id, caller.session_id)
    assert got == expected


def _gate_resolves(op: Any, auth: Any, arguments: dict[str, Any]) -> bool:
    """Whether the read scope gate binds a scope for a call with these arguments. It
    reads the op's input, which holds the declared keys and the defaults of the rest."""
    from server.core.errors import AuthInsufficientError, IdentityIncompleteError
    from server.identity.domain import read_scope
    from server.transport import gates

    fields = op.input_model.model_fields
    input_obj = op.input_model.model_construct(
        **{k: v for k, v in arguments.items() if k in fields}
    )
    try:
        gates.read_scope(op, auth, input_obj)
    except (AuthInsufficientError, IdentityIncompleteError):
        pass  # the op refused under this token; what the gate bound says why
    try:
        read_scope.request_read_filters(auth)
    except (AuthInsufficientError, IdentityIncompleteError):
        return False
    finally:
        read_scope.clear_request_read_filters()
    return True


_TOKEN_SHAPES: dict[str, dict[str, str]] = {
    "namespace-wide": {},
    "pinned to a user": {"read_scope": "own_user", "read_user_id": "erin"},
    "own_user with no pin": {"read_scope": "own_user"},
    "own_session, pinned": {"read_scope": "own_session", "read_user_id": "erin"},
    "own_session with no pin": {"read_scope": "own_session"},
}
# A call names nothing; another user than the pin, with a session and the narrowest
# scope; the pin's own user and a session; a scope with neither.
_NAMED: list[dict[str, str]] = [
    {},
    {"read_scope": "own_session", "user_id": "dana", "session_id": "app-1"},
    {"read_scope": "own_session", "user_id": "erin", "session_id": "app-1"},
    {"read_scope": "own_user"},
]


@pytest.mark.parametrize("claims", list(_TOKEN_SHAPES.values()), ids=list(_TOKEN_SHAPES))
def test_an_argument_the_ops_input_does_not_declare_never_changes_the_caller(
    claims: dict[str, str],
) -> None:
    """On every op that takes the session's run, the caller of a call is the caller of
    the same call naming only the keys the op's input declares, and it is None exactly
    when the gate, given that input, binds no scope. A caller read from every argument
    differs from both on an op that declares none of the keys: it has no run where the
    gate serves the call, and a run where the gate bound no scope."""
    auth = _token(**claims)
    taking = [op for op in OPERATIONS_BY_NAME.values() if mcp_runs.takes_run(op)]
    assert len(taking) > 50
    for op in taking:
        fields = op.input_model.model_fields
        for named in _NAMED:
            declared = {k: v for k, v in named.items() if k in fields}
            caller = mcp_runs.Caller.of_call(auth, op, named)
            assert caller == mcp_runs.Caller.of_call(auth, op, declared), (op.name, named)
            assert (caller is not None) == _gate_resolves(op, auth, named), (op.name, named)


def test_a_write_naming_a_read_scope_its_input_does_not_declare_is_stamped() -> None:
    """`memory.set` has no `read_scope` field: one a call names narrows no read, the
    answer reports it as ignored, and the write carries the session's run like the same
    write without it. A caller read from every argument finds a scope that lacks its
    user, so the write would carry no run."""
    from server.transport.arg_check import unknown_args

    op = OPERATIONS_BY_NAME["memory.set"]
    arguments = {"memory_key": "k", "value": "v", "read_scope": "own_user"}
    assert unknown_args(op.input_model, arguments) == ["read_scope"]
    caller, stamped = mcp_call._stamp_session_run(op, arguments, DEFAULTS, "s")
    assert (caller, stamped, arguments.get("run_id")) == (CALLER, True, rid("s"))


class _Session:
    """MCP session `c` of a token, served by registry ops whose handler is replaced by
    one that notes a document: what its calls leave in the receipts and the op ledger."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *op_names: str, **claims: str) -> None:
        import dataclasses

        from server.core import instances
        from server.memory.app import read_receipts
        from server.memory.store import read_receipts as receipts_store
        from server.observability import ledger as op_ledger
        from server.settings import settings
        from server.transport import mcp_outcome, mcp_tools
        from tests.unit.mcp_probe import serve_probe

        probe = serve_probe(monkeypatch)
        self.tools: dict[str, str] = {}
        for name in op_names:
            base = OPERATIONS_BY_NAME[name]

            @read_receipts.records_receipts()
            async def handler(input: Any, base: Any = base) -> Any:
                read_receipts.note_document("n", "doc://a", revision=3)
                return base.output_model.model_construct()

            op = dataclasses.replace(base, handler=handler)
            monkeypatch.setitem(mcp_call.TOOLS_BY_NAME, op.mcp_tool_name, op)
            self.tools[name] = op.mcp_tool_name

        async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
            return {"org": "acme", "namespace": "n", "agent": "planner"}

        monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
        self.receipts: list[dict[str, Any]] = []
        monkeypatch.setattr(read_receipts.RECEIPTS, "enqueue", self.receipts.extend)
        monkeypatch.setattr(settings, "read_receipts_enabled", True)
        live = [{"schema_version": receipts_store.MIGRATION}]
        monkeypatch.setattr(instances, "live_rows", lambda: live)
        # The op ledger row of each call, as the transport's emitter builds it.
        self.events: list[Any] = []
        emitter = SimpleNamespace(emit=self.events.append)
        monkeypatch.setattr(op_ledger, "get_emitter", lambda: emitter)
        monkeypatch.setattr(op_ledger, "_event_hold", None)
        monkeypatch.setattr(mcp_outcome, "_emit_mcp_event", mcp_tools._emit_mcp_event)
        self.token = dataclasses.replace(probe["tokens"]["alice"], subject="svc-reader", **claims)
        self.label = session_run_id("acme", "svc-reader", "c")

    async def call(self, op_name: str, **more: str) -> None:
        """One served call of `op_name`, naming `more` beside the document."""
        arguments = {"org": "acme", "namespace": "n", "source_uri": "doc://a", **more}
        call = {"name": self.tools[op_name], "arguments": arguments}
        out = await mcp_call._call_tool(1, call, auth=self.token, mcp_session_id="c")
        await mcp_runs.drain_ledger_writes()
        assert out["result"]["isError"] is False, out

    def filed(self) -> list[tuple[str, str, str]]:
        """The actor, user and run of each receipt, in order."""
        return [(r["actor"], r["user_id"], r["run_id"]) for r in self.receipts]

    def ledger_runs(self) -> list[str]:
        """The run of each call's op ledger row, in order ('' is no run there)."""
        return [event.run_id for event in self.events]


@pytest.mark.parametrize(
    ("claims", "named", "user"),
    [
        pytest.param(
            {"read_scope": "own_user", "read_user_id": "erin"},
            {"user_id": "dana"},
            "erin",
            id="a pinned token names another user",
        ),
        pytest.param({}, {"read_scope": "own_user"}, "-", id="a scope is named without its user"),
    ],
)
def test_a_read_naming_what_its_input_does_not_declare_is_filed_under_the_sessions_run(
    ledger: _Ledger,
    monkeypatch: pytest.MonkeyPatch,
    claims: dict[str, str],
    named: dict[str, str],
    user: str,
) -> None:
    """The input of `knowledge.get` has no user, session or read scope field, so the
    read scope gate, which reads the input, resolves the token's own scope and serves
    the read. The session's run takes its caller from the same declared keys: the call
    begins the run, filed under the user the gate bound, and its receipt and its op
    ledger row name it, like the same call without those arguments. A caller read from
    every argument is None here (the pin refuses another user, the named scope lacks
    its user): the read would begin no run and be filed under `-`."""
    base = OPERATIONS_BY_NAME["knowledge.get"]
    assert {"user_id", "session_id", "read_scope"}.isdisjoint(base.input_model.model_fields)
    session = _Session(monkeypatch, "knowledge.get", **claims)

    async def _run() -> None:
        await session.call("knowledge.get", **named)
        assert [b.run_id for b in ledger.begins] == [session.label]
        await session.call("knowledge.get")
        assert [b.run_id for b in ledger.begins] == [session.label]  # joined, not begun again

    asyncio.run(_run())
    assert ledger.begins[0].user_id == user
    assert session.filed() == [("svc-reader", user, session.label)] * 2
    assert session.ledger_runs() == [session.label] * 2


@pytest.mark.parametrize(
    ("claims", "named", "owner"),
    [
        pytest.param(
            {"read_scope": "own_session", "read_user_id": "erin"},
            {"session_id": "app-1"},
            ("erin", "app-1"),
            id="an own_session token names its session",
        ),
        pytest.param(
            {"read_scope": "own_user"},
            {"user_id": "dana"},
            ("dana", "c"),
            id="an own_user token with no pin names its user",
        ),
    ],
)
def test_a_document_read_under_a_scope_the_gate_cannot_complete_has_no_run(
    ledger: _Ledger,
    monkeypatch: pytest.MonkeyPatch,
    claims: dict[str, str],
    named: dict[str, str],
    owner: tuple[str, str],
) -> None:
    """`knowledge.get` takes no user or session, so no call completes the scope of an
    `own_session` token, or of an `own_user` token with no pin. The gate serves the read
    with no scope bound, and its receipt is filed under the token's subject with user
    `-` and no run. The user or session it names changes nothing, since the input
    declares neither: the call begins and joins no session run and its op ledger row
    names none. The session's run begins at the token's first call
    whose op declares them, filed under the user and session the gate bound. A caller
    read from every argument begins the run at the document read, under a session or a
    user the gate never bound."""
    session = _Session(monkeypatch, "knowledge.get", "memory.get", **claims)

    async def _run() -> None:
        await session.call("knowledge.get", **named)
        assert ledger.begins == []
        await session.call("memory.get", memory_key="k", **named)
        assert [b.run_id for b in ledger.begins] == [session.label]

    asyncio.run(_run())
    assert (ledger.begins[0].user_id, ledger.begins[0].session_id) == owner
    # The document read is filed under the subject alone and under no run, on its
    # receipt and on its row; the second read under the user the gate bound.
    assert session.filed() == [
        ("svc-reader", "-", "-"),
        ("svc-reader", owner[0], session.label),
    ]
    assert session.receipts[0]["session_id"] == "-"
    assert session.ledger_runs() == ["", session.label]


def test_a_run_named_where_the_input_declares_none_is_not_the_calls_run(
    ledger: _Ledger, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The receipts and the op ledger row of one call read the run from one place, the
    op's declared input. `knowledge.get` declares no `run_id`: both name the session's
    run, whatever run the arguments name. `memory.get` declares it: both name the run
    the call names. A row that read the raw arguments names `other-run` for the
    document read, a run none of that call's receipts has."""
    assert "run_id" not in OPERATIONS_BY_NAME["knowledge.get"].input_model.model_fields
    assert "run_id" in OPERATIONS_BY_NAME["memory.get"].input_model.model_fields
    session = _Session(monkeypatch, "knowledge.get", "memory.get")

    async def _run() -> None:
        await session.call("knowledge.get", run_id="other-run")
        await session.call("memory.get", memory_key="k", run_id="other-run")

    asyncio.run(_run())
    assert [run for _, _, run in session.filed()] == [session.label, "other-run"]
    assert session.ledger_runs() == [session.label, "other-run"]


def test_a_pinned_token_naming_another_user_has_a_caller_where_the_input_has_no_user() -> None:
    """The gate refuses a pinned token that names another user where the op's input has
    a user field, and the call has no caller there. Where the token's scope is not
    `own_session`, the gate serves the call on an op that takes the session's run, has
    no such field and may be called by a token narrowed below the namespace: on each of
    these four the caller is the pin. `knowledge.search` is one: every listing that
    carries `loom_op` calls it by name, and the assistant toolset's sessions have no run."""
    from server.identity.domain.read_scope import honours_read_scope

    reached = {
        name
        for name, op in OPERATIONS_BY_NAME.items()
        if mcp_runs.takes_run(op)
        and "user_id" not in op.input_model.model_fields
        and honours_read_scope(name)
    }
    assert reached == {"knowledge.get", "knowledge.search", "memory.get_by_id", "search.query"}
    pinned = _token(read_scope="own_user", read_user_id="erin")
    for name in sorted(reached):
        caller = mcp_runs.Caller.of_call(pinned, OPERATIONS_BY_NAME[name], {"user_id": "dana"})
        assert caller is not None and caller.user_id == "erin", name
    refused = mcp_runs.Caller.of_call(pinned, OPERATIONS_BY_NAME["memory.get"], {"user_id": "dana"})
    assert refused is None


@pytest.mark.parametrize("warm", [True, False])
def test_a_delete_closes_a_run_whose_calls_named_another_org(
    ledger: _Ledger, monkeypatch, warm: bool
) -> None:
    """The run sits in the caller's org, which the DELETE names too, whatever org
    the calls named; the ledger counts those calls by run id."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    async def _run() -> None:
        op = OPERATIONS_BY_NAME["memory.set"]
        arguments = {"org": "other", "namespace": "ns-b", "memory_key": "k", "value": "v"}
        caller, _ = mcp_call._stamp_session_run(op, arguments, DEFAULTS, "s")
        await mcp_call._bind_session_run(op, DEFAULTS, "s", caller)
        await mcp_runs.drain_ledger_writes()
        assert arguments["run_id"] == rid("s")
        if not warm:
            mcp_runs.reset()  # the DELETE lands on a process that never served it
        assert await mcp_runs.close_session("s", "clickhouse", "-") is True
        assert [(c.org, c.run_id) for c in ledger.completes] == [("clickhouse", rid("s"))]

    asyncio.run(_run())


def test_a_delete_the_ledger_did_not_answer_leaves_the_run_open(
    ledger: _Ledger, monkeypatch
) -> None:
    """The idle sweep closes it later, from the ledger."""
    import server.tasks.app.run as h

    async def _run() -> None:
        await mcp_runs.ensure("s", DEFAULTS, CALLER, now=0.0)
        await mcp_runs.drain_ledger_writes()

        async def _down(org: str, run_id: str) -> Any:
            raise ConnectionError("ledger down")

        monkeypatch.setattr(h, "active_session_runs", _down)
        assert await mcp_runs.close_session("s", "clickhouse", "-") is False
        assert ledger.completes == [] and rid("s") in ledger.active
        assert mcp_runs.current(rid("s")) is None

    asyncio.run(_run())


def test_the_run_names_the_subject_the_idle_sweep_counts(ledger: _Ledger) -> None:
    async def _run() -> None:
        await mcp_runs.ensure("s", DEFAULTS, mcp_runs.Caller(subject="sa:t"), now=0.0)
        await mcp_runs.ensure("t", DEFAULTS, CALLER, now=0.0)
        await mcp_runs.drain_ledger_writes()
        assert [b.metadata["subject"] for b in ledger.begins] == ["sa:t", ""]

    asyncio.run(_run())


def test_the_detached_begin_counts_against_the_callers_quota(ledger: _Ledger, monkeypatch) -> None:
    import server.tasks.app.run as h
    from server.core.ch import current_query_tag, quota_key_var, set_quota_key

    seen: list[tuple[str, str]] = []

    async def begin(inp: Any, *, started_at: Any) -> None:
        seen.append((quota_key_var.get(), current_query_tag()))

    monkeypatch.setattr(h, "begin_session_run", begin)

    async def _run() -> None:
        set_quota_key("tenant-a")
        await mcp_runs.ensure("s", DEFAULTS, CALLER, now=0.0)
        await mcp_runs.drain_ledger_writes()

    asyncio.run(_run())
    assert seen == [("tenant-a", "mcp.session_run")]


def test_a_delete_closes_against_the_callers_quota(ledger: _Ledger, monkeypatch) -> None:
    import server.tasks.app.run as h
    from server.core.ch import quota_key_var, set_quota_key

    seen: list[str] = []
    complete = ledger.complete

    async def counted(ch: Any, inp: Any, existing: Any, **_: Any) -> None:
        seen.append(quota_key_var.get())
        await complete(ch, inp, existing)

    monkeypatch.setattr(h, "_complete", counted)

    async def _run() -> None:
        await mcp_runs.ensure("s", DEFAULTS, CALLER, now=0.0)
        await mcp_runs.drain_ledger_writes()
        set_quota_key("tenant-a")  # as the DELETE route sets it from the token
        assert await mcp_runs.close_session("s", "clickhouse", "-") is True

    asyncio.run(_run())
    assert seen == ["tenant-a"]


def test_the_idle_window_is_no_shorter_than_a_processs_check() -> None:
    """A run closed sooner than a web process re-checks it would still be stamped."""
    from pydantic import ValidationError

    from server.settings import Settings

    assert Settings(mcp_session_run_idle_seconds=60).mcp_session_run_idle_seconds == 60
    with pytest.raises(ValidationError):
        Settings(mcp_session_run_idle_seconds=59)
    assert mcp_runs.CHECK_INTERVAL_S == 60


def test_a_loop_of_deletes_is_rate_limited_before_it_reads_the_ledger(monkeypatch) -> None:
    """DELETE names no namespace, so it draws run.complete's buckets under the caller."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.core.ratelimit import Limit, get_limiter
    from server.settings import settings
    from server.transport import mcp as mcp_mod

    monkeypatch.setattr(settings, "auth_required", False)
    monkeypatch.setattr(settings, "mcp_auth_mode", "open")
    monkeypatch.setattr(settings, "web_workers", 1)
    monkeypatch.setattr(settings, "ratelimit_shared", "off")
    closes: list[str] = []

    async def close_session(session_id: Any, org: str, subject: str) -> bool:
        closes.append(session_id)
        return False

    monkeypatch.setattr(mcp_runs, "close_session", close_session)
    limiter = get_limiter()
    limiter.reset_all()
    limiter.set_namespace_limit("mcp-session-end:", "default", Limit(capacity=1, rate=0.0))
    app = FastAPI()
    mcp_mod.attach(app)
    try:
        c = TestClient(app)
        assert c.delete("/mcp", headers={"Mcp-Session-Id": "a"}).status_code == 200
        r = c.delete("/mcp", headers={"Mcp-Session-Id": "b"})
        assert r.status_code == 429 and r.headers["Retry-After"]
        assert r.json()["code"] == "RATE_LIMITED"
        assert closes == ["a"]
    finally:
        limiter.reset_all()


def test_one_subjects_deletes_do_not_spend_anothers(monkeypatch) -> None:
    from server.auth.jwt import AuthInfo
    from server.core.ratelimit import Limit, get_limiter
    from server.settings import settings
    from server.transport import gates

    monkeypatch.setattr(settings, "web_workers", 1)
    monkeypatch.setattr(settings, "ratelimit_shared", "off")

    def token(subject: str) -> AuthInfo:
        return AuthInfo(
            subject=subject, org="acme", namespaces=(), roles=(), is_service_account=False
        )

    limiter = get_limiter()
    limiter.reset_all()
    limiter.set_namespace_limit("mcp-session-end:alice", "default", Limit(capacity=1, rate=0.0))
    try:
        assert gates.session_end_rate_limit(token("alice"), "acme").allowed
        assert not gates.session_end_rate_limit(token("alice"), "acme").allowed
        assert gates.session_end_rate_limit(token("bob"), "acme").allowed
    finally:
        limiter.reset_all()
