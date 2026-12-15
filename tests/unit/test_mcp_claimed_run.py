"""An MCP `decision.record` that names no run carries the run the `X-Loom-Run-Id` header
claims, when that run is an active run of the caller in the connection's default
namespace; any other claim, any other op and a named run keep what the session stamp
left. The check runs once the call is admitted and a positive answer is kept per MCP
session and token. Handlers and the run read are stubbed; no ClickHouse."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from server.observability import run_context
from server.operations.registry import OPERATIONS_BY_NAME
from server.tasks.domain.session_runs import is_reserved_run_id
from server.transport import gates, mcp_call, mcp_runs

DEFAULTS = {"org": "acme", "namespace": "home", "agent": "claude-code"}
CLAIM = "cc-1"
DECISION = {
    "category": "storage",
    "scenario": "where the run cache lives",
    "reasoning": "one process reads it",
    "outcome": "a process-local TTL cache",
}
MAYA = SimpleNamespace(subject="sa:maya")


class _Checks:
    """The stubbed `claimed_active_run`: answers `answer` (or raises it) and records each
    (org, namespace, run) it was asked."""

    def __init__(self, answer: bool | Exception) -> None:
        self.answer = answer
        self.asked: list[tuple[str, str, str]] = []

    async def __call__(self, org: str, namespace: str, run_id: str) -> bool:
        self.asked.append((org, namespace, run_id))
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


@pytest.fixture(autouse=True)
def _fresh() -> Any:
    mcp_runs.reset()
    token = run_context.claimed_run_var.set("")
    yield
    run_context.claimed_run_var.reset(token)
    mcp_runs.reset()


def _checks(monkeypatch: pytest.MonkeyPatch, answer: bool | Exception) -> _Checks:
    checks = _Checks(answer)
    monkeypatch.setattr(mcp_call, "claimed_active_run", checks)
    return checks


def _call(
    op_name: str,
    arguments: dict[str, Any],
    *,
    claim: str = CLAIM,
    session: str = "s",
    auth: Any = MAYA,
) -> tuple[str, dict[str, Any]]:
    """One admitted `tools/call` of `op_name` in MCP session `session`, whose request
    claims `claim`: the session stamp, then the claim step, as `_call_tool` runs them.
    Returns the `run_id` of the input the handler gets, and the call's arguments."""
    op = OPERATIONS_BY_NAME[op_name]
    arguments = {**DEFAULTS, **arguments}
    run_context.set_claimed_run(claim)
    _, stamped = mcp_call._stamp_session_run(op, arguments, DEFAULTS, session)
    admitted = mcp_call._AdmittedCall(
        req_id=1,
        op=op,
        input_obj=op.input_model.model_validate(arguments),
        arguments=arguments,
        auth=auth,
        request_id="rq",
        mcp_session_id=session,
        rl_ns="home",
        rl_org="acme",
        target=gates.Target("acme", "home", "home", "home"),
        stamped_run=stamped,
    )
    served = asyncio.run(mcp_call._input_with_claimed_run(admitted, DEFAULTS))
    return served.model_dump()["run_id"], arguments


def test_claimed_active_run_replaces_the_session_run(monkeypatch: pytest.MonkeyPatch) -> None:
    checks = _checks(monkeypatch, True)
    served, arguments = _call("decision.record", DECISION)
    assert served == arguments["run_id"] == CLAIM
    assert checks.asked == [("acme", "home", CLAIM)]


@pytest.mark.parametrize("answer", [False, RuntimeError("run_state unreachable")])
def test_inactive_or_foreign_run_keeps_the_session_run(
    monkeypatch: pytest.MonkeyPatch, answer: bool | Exception
) -> None:
    """A claim that is no active run of the caller, or a check that fails, leaves the
    session's `mcp-` run, and no answer is kept: the next call checks again."""
    checks = _checks(monkeypatch, answer)
    for _ in range(2):
        served, arguments = _call("decision.record", DECISION)
        stamped = arguments["run_id"]
        assert is_reserved_run_id(stamped) and stamped.startswith("mcp-")
        assert served == stamped
    assert len(checks.asked) == 2
    assert len(mcp_call._CLAIMED) == 0


@pytest.mark.parametrize("claim", ["", "mcp-" + "0" * 40])
def test_no_claim_or_a_reserved_one_reads_nothing(
    monkeypatch: pytest.MonkeyPatch, claim: str
) -> None:
    checks = _checks(monkeypatch, True)
    served, arguments = _call("decision.record", DECISION, claim=claim)
    assert served == arguments["run_id"] != claim
    assert checks.asked == []


def test_named_run_is_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    checks = _checks(monkeypatch, True)
    served, arguments = _call("decision.record", {**DECISION, "run_id": "cx-7"})
    assert served == arguments["run_id"] == "cx-7"
    assert checks.asked == []


def test_other_ops_are_not_claimed(monkeypatch: pytest.MonkeyPatch) -> None:
    checks = _checks(monkeypatch, True)
    served, arguments = _call("memory.set", {"memory_key": "k", "value": "v"})
    assert arguments["run_id"].startswith("mcp-")
    assert served == arguments["run_id"]
    assert checks.asked == []


def test_positive_answer_is_cached_per_session(monkeypatch: pytest.MonkeyPatch) -> None:
    """One check per MCP session and token: another session, or another token sending
    the same session id, is checked on its own."""
    checks = _checks(monkeypatch, True)
    for _ in range(2):
        served, _ = _call("decision.record", DECISION)
        assert served == CLAIM
    assert len(checks.asked) == 1
    _call("decision.record", DECISION, session="s2")
    assert len(checks.asked) == 2
    _call("decision.record", DECISION, auth=SimpleNamespace(subject="sa:omar"))
    assert len(checks.asked) == 3
