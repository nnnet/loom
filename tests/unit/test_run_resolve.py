"""Which run a call acts on: the run its run_id names, else the run the X-Loom-Run-Id header
claims, read with sequential consistency. A named run the caller cannot reach answers as
missing, with one message; a claimed run that is not an active one answers RUN_REQUIRED."""

from __future__ import annotations

from typing import Any

import pytest

from server.core.ch import sequential_reads_active
from server.core.errors import NotFoundError, RunRequiredError
from server.observability.run_context import claimed_run_var, set_claimed_run
from server.tasks.app import run_resolve
from tests.unit.ch_fake import RecordingCH

SESSION_RUN = "mcp-" + "0" * 40
CURATOR_RUN = "cur-0123456789"

# Whether each run read was sequentially consistent, in order.
CONSISTENT: list[bool] = []


@pytest.fixture(autouse=True)
def _no_claim() -> Any:
    """No header claims a run unless the case sets one."""
    token = claimed_run_var.set("")
    yield
    claimed_run_var.reset(token)


def _runs(monkeypatch: pytest.MonkeyPatch, rows: dict[str, dict[str, Any]]) -> RecordingCH:
    CONSISTENT.clear()

    def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        CONSISTENT.append(sequential_reads_active())
        row = rows.get(params["rid"])
        return [row] if row else []

    ch = RecordingCH().on("FROM loom.agent_runs FINAL", answer)
    monkeypatch.setattr(run_resolve, "get_client", lambda: ch)
    return ch


def _run(run_id: str, status: str = "active", user_id: str = "-") -> dict[str, Any]:
    return {"org": "o", "namespace": "n", "run_id": run_id, "status": status, "user_id": user_id}


@pytest.mark.asyncio
async def test_a_named_run_resolves_with_sequential_consistency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _runs(monkeypatch, {"r1": _run("r1")})
    resolved = await run_resolve.resolve_run("o", "n", "r1")
    assert (resolved.run_id, resolved.row["run_id"], resolved.claimed) == ("r1", "r1", False)
    assert CONSISTENT == [True]


@pytest.mark.asyncio
async def test_an_absent_run_is_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    _runs(monkeypatch, {})
    with pytest.raises(NotFoundError, match="No run you can read has this id"):
        await run_resolve.resolve_run("o", "n", "r1")


@pytest.mark.asyncio
async def test_a_closed_run_resolves(monkeypatch: pytest.MonkeyPatch) -> None:
    _runs(monkeypatch, {"r1": _run("r1", "completed")})
    assert (await run_resolve.resolve_run("o", "n", "r1")).row["status"] == "completed"


@pytest.mark.asyncio
@pytest.mark.parametrize("run_id", [SESSION_RUN, CURATOR_RUN])
async def test_the_servers_own_runs_are_not_found(
    monkeypatch: pytest.MonkeyPatch, run_id: str
) -> None:
    ch = _runs(monkeypatch, {run_id: _run(run_id)})
    with pytest.raises(NotFoundError, match="No run you can read has this id"):
        await run_resolve.resolve_run("o", "n", run_id)
    assert ch.statements() == [], "no read for an id the server reserves"


@pytest.mark.asyncio
async def test_a_run_outside_a_narrowed_scope_is_not_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _runs(monkeypatch, {"r1": _run("r1", user_id="someone-else")})
    monkeypatch.setattr(run_resolve, "_run_in_scope", lambda row: row["user_id"] == "me")
    with pytest.raises(NotFoundError, match="No run you can read has this id"):
        await run_resolve.resolve_run("o", "n", "r1")


@pytest.mark.asyncio
async def test_a_named_run_wins_over_the_claim(monkeypatch: pytest.MonkeyPatch) -> None:
    _runs(monkeypatch, {"r1": _run("r1"), "r2": _run("r2")})
    set_claimed_run("r2")
    assert (await run_resolve.resolve_run("o", "n", "r1")).run_id == "r1"


@pytest.mark.asyncio
@pytest.mark.parametrize("explicit", ["", "-", "  "])
async def test_an_active_claimed_run_resolves(
    monkeypatch: pytest.MonkeyPatch, explicit: str
) -> None:
    _runs(monkeypatch, {"cc-1": _run("cc-1")})
    set_claimed_run("cc-1")
    assert run_resolve.requested_run_id(explicit) == "cc-1"
    resolved = await run_resolve.resolve_run("o", "n", explicit)
    assert (resolved.run_id, resolved.claimed) == ("cc-1", True)
    assert CONSISTENT == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("claim", "rows"),
    [
        ("", {}),
        ("cc-absent", {}),
        ("cc-1", {"cc-1": _run("cc-1", "completed")}),
        (SESSION_RUN, {SESSION_RUN: _run(SESSION_RUN)}),
    ],
    ids=["none", "absent", "closed", "reserved"],
)
async def test_a_claim_that_names_no_active_run_requires_run_id(
    monkeypatch: pytest.MonkeyPatch, claim: str, rows: dict[str, dict[str, Any]]
) -> None:
    _runs(monkeypatch, rows)
    set_claimed_run(claim)
    with pytest.raises(RunRequiredError, match="pass run_id"):
        await run_resolve.resolve_run("o", "n", "")


@pytest.mark.asyncio
async def test_a_claimed_run_outside_a_narrowed_scope_requires_run_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _runs(monkeypatch, {"cc-1": _run("cc-1", user_id="someone-else")})
    monkeypatch.setattr(run_resolve, "_run_in_scope", lambda row: row["user_id"] == "me")
    set_claimed_run("cc-1")
    with pytest.raises(RunRequiredError):
        await run_resolve.resolve_run("o", "n", "")


def _states(
    monkeypatch: pytest.MonkeyPatch, actors: dict[str, str], status: str = "active"
) -> RecordingCH:
    """The live-state rows of `actors` (run id: actor), all with `status`, each read
    recording whether it was sequentially consistent."""
    CONSISTENT.clear()

    def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        CONSISTENT.append(sequential_reads_active())
        actor = actors.get(params["rid"])
        row = {"run_id": params["rid"], "actor": actor, "status": status}
        return [] if actor is None else [row]

    ch = RecordingCH().on("FROM loom.run_state FINAL", answer)
    monkeypatch.setattr(run_resolve, "get_client", lambda: ch)
    return ch


@pytest.mark.asyncio
async def test_a_runs_person_is_the_actor_of_its_live_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _states(monkeypatch, {"r1": "human:maya@example.com", "r2": ""})
    assert await run_resolve.run_person("o", "n", "r1") == "human:maya@example.com"
    assert await run_resolve.run_person("o", "n", "r2") == ""
    assert CONSISTENT == [True, True]


@pytest.mark.asyncio
async def test_a_run_without_live_state_vouches_for_no_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _states(monkeypatch, {})
    assert await run_resolve.run_person("o", "n", "r1") == ""


@pytest.mark.asyncio
@pytest.mark.parametrize("run_id", [SESSION_RUN, CURATOR_RUN])
async def test_the_servers_own_runs_have_no_person(
    monkeypatch: pytest.MonkeyPatch, run_id: str
) -> None:
    ch = _states(monkeypatch, {run_id: "human:maya@example.com"})
    assert await run_resolve.run_person("o", "n", run_id) == ""
    assert ch.statements() == [], "no read for an id the server reserves"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("run_id", "status", "actor", "claimed"),
    [
        ("cc-1", "active", "human:maya@example.com", True),
        ("cc-1", "active", "sa:maya-bot", True),
        ("cc-1", "completed", "human:maya@example.com", False),
        ("cc-1", "active", "human:omar@example.com", False),
        ("cc-absent", "active", "human:maya@example.com", False),
        ("", "active", "human:maya@example.com", False),
    ],
    ids=["own", "own-alias", "closed", "another-actor", "none-held", "no-id"],
)
async def test_claimed_active_run_rules(
    monkeypatch: pytest.MonkeyPatch, run_id: str, status: str, actor: str, claimed: bool
) -> None:
    """A claim holds for an active run whose live state names one of the caller's
    spellings, read with sequential consistency; a closed run, another principal's run,
    a run with no live state and no id hold none."""

    async def spellings(org: str) -> list[str]:
        return ["human:maya@example.com", "sa:maya-bot"]

    monkeypatch.setattr(run_resolve, "own_actor_spellings", spellings)
    ch = _states(monkeypatch, {"cc-1": actor}, status)
    assert await run_resolve.claimed_active_run("o", "n", run_id) is claimed
    assert CONSISTENT == ([True] if run_id else [])
    assert len(ch.statements()) == (1 if run_id else 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("run_id", [SESSION_RUN, CURATOR_RUN])
async def test_a_reserved_id_is_never_a_claimed_run(
    monkeypatch: pytest.MonkeyPatch, run_id: str
) -> None:
    ch = _states(monkeypatch, {run_id: "human:maya@example.com"})
    assert await run_resolve.claimed_active_run("o", "n", run_id) is False
    assert ch.statements() == [], "no read for an id the server reserves"
