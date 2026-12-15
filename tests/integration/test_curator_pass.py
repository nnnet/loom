"""The curator's scheduled pass against a live Loom + ClickHouse: a namespace whose
mode is `findings` gets one pass a cadence, recorded as a row `run.list` serves; a
namespace whose mode is `off` gets none; two ticks at once over a namespace whose
last pass died leave one completed pass and the dead one closed; and `curator.status`
says whether the pass runs in the namespace, when the next is due and how the newest
ended. A namespace whose mode is `assist` also gets a model's opinion on each pending
proposal a model may be sent, stored in the pass row and served by `curator.status`
while the proposal's content is the one the model read, and the calls are recorded as
the namespace's spend, which `curator.status` shows against the curator's share of the
namespace's daily cost cap. A namespace in `assist` mode without a guide gets no call,
and the `setup` list of `curator.status` says the guide is what it lacks. An `assist`
pass also decides each question people keep asking: one a shared document answers is
counted as `draftable`, one that only a user's own document answers is not, and one a
definition draft claims is left to it; no pass writes a fact for any of them. A stored
request for opinions on chosen proposals is served by the next tick, before its passes:
its row holds the opinions and the spend, `curator.status` reports its state, and
`run.list` and `run.get` leave the row out. `curator.opinions_request` answers the plan
for chosen proposals and stores nothing, files the request the next tick serves, and
leaves one row when two are filed at once. An open missing-knowledge report is a
question too, with gap recording off: one a shared document answers gets one private
draft that names the report and holds none of its words, one no document answers gets
none, a pass stopped after its write and two passes at once leave one draft, and fifty
open reports cost a pass ten questions and its limit of calls. Accepting a report's
draft answers the report's id and leaves the report open; the resolve that names the
accepted fact closes it. A person's acceptance of a proposal the pass said does not fit
is counted by `curator.status` as one decision against the model's opinion, and the
review policy's rejection of one it said fits as none.

The tick runs in-process, as the supervisor would call it, on the store the server
under test writes to. It reads every namespace of the store that set a mode, so each
test asserts on its own org. The mode is set over HTTP; a dead pass's row is planted
through `ch_client`, since no op writes one. An `assist` tick asks a scripted model in
place of the deployment's, so no test calls a provider. A request's row is written
in-process, by its filer's helpers or by the handler of `curator.opinions_request`: the
server under test runs without the curator's switch and without a provider, so over
HTTP the op refuses before it reads a proposal.

The state depends on the deployment's switch, which a server reads at start and CI's
runs without. `curator.status` is therefore read twice: in-process with the switch on,
as a replica of a deployment that runs the worker answers it, and over HTTP from the
server under test, whose state is the same one with its switch on and `deployment_off`
for every namespace that is on without it.
"""

from __future__ import annotations

import asyncio
import functools
import json
import math
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from server.core import pg
from server.core.errors import OverloadedError, PreconditionFailedError
from server.knowledge.app import gaps as gaps_app
from server.knowledge.domain.gaps import gap_id, normalize_query
from server.knowledge.workers import knowledge_gaps
from server.memory.api.models_curator import CuratorOpinionsRequestInput, CuratorStatusInput
from server.memory.app import (
    curator_draft_review,
    curator_drafts,
    curator_gates,
    curator_opinions,
    curator_questions,
    curator_requests,
    curator_status,
    definition_drafts,
)
from server.memory.domain import curator as codes
from server.memory.domain.definitions import CURATOR_DRAFT_KIND
from server.memory.store import curator as curator_store
from server.memory.workers import curator as worker
from server.observability import cost_accumulator
from server.observability.events import get_emitter
from server.settings import settings
from server.settings.catalog import OP_BUDGETS_P99_MS
from server.tasks.app import run
from server.tasks.domain.session_runs import (
    PASS_AGENT,
    PASS_GOAL,
    PASS_VERSION_BASE,
    pass_run_id,
    pass_started_s,
)
from tests.integration._curator import OWNER, _asks, _Model, _opinion_counts, _Org, _propose
from tests.integration._eventually import eventually
from tests.integration._resources import past_rate_limit

pytestmark = pytest.mark.asyncio

# What `last_pass` says of the model work and the repeated questions of a pass that
# called no model, decided no question and took up no reported fact.
NO_MODEL_WORK = {
    "model": "not_called",
    "llm_calls": 0,
    "spend_usd": 0.0,
    "questions": [],
    "corrections": [],
}
# The `opinions` section of a namespace where no verdict is served and none is withheld.
NO_OPINIONS: dict[str, Any] = {"items": [], "withheld": [], "unavailable": "", "request": None}


@pytest.fixture
async def org(control_plane_url: str, mint_test_token: Any):
    """A fresh org over HTTP, with the in-process client the tick reads through."""
    from server.core.ch import get_client

    ch = get_client()
    await ch.connect()
    try:
        async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as client:
            yield _Org(client, mint_test_token)
    finally:
        await ch.disconnect()


def _plant(
    ch_client: Any, org: _Org, namespace: str, started: int, status: str, metadata: str
) -> str:
    """Write a pass row no op writes: one a dead worker left, or one a tick closed.
    Returns its id."""
    run_id = pass_run_id(started)
    ch_client.insert(
        "loom.agent_runs",
        [
            [
                org.org,
                namespace,
                PASS_AGENT,
                run_id,
                PASS_GOAL,
                status,
                datetime.fromtimestamp(started, UTC),
                metadata,
                PASS_VERSION_BASE,
            ]
        ],
        column_names=[
            "org",
            "namespace",
            "agent",
            "run_id",
            "goal",
            "status",
            "started_at",
            "metadata",
            "version",
        ],
    )
    return run_id


async def _with_the_switch_on(
    org: _Org, namespace: str, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    """`curator.status` of the namespace as a replica with the deployment's switch on
    answers it: the handler in-process, on the store the server under test writes to."""
    monkeypatch.setattr(settings, "curator_enabled", True)
    out = await curator_status.handle_curator_status(
        CuratorStatusInput(org=org.org, namespace=namespace, sections=["proposals"])
    )
    return out.model_dump()


def _setup_served(answer: dict[str, Any], switch: bool) -> dict[str, Any]:
    """`answer` of a replica with the switch on, as the server under test answers it:
    the entry of the deployment's switch follows that server's own."""
    setup = [
        {**entry, "met": switch} if entry["code"] == "deployment_on" else entry
        for entry in answer["setup"]
    ]
    return {**answer, "setup": setup}


def _served(state: str, switch: bool) -> str:
    """The state the server under test answers for a namespace a replica with the switch
    on answers `state` for."""
    return state if switch or state == "off" else "deployment_off"


def _at(epoch_s: int) -> str:
    """`epoch_s` as the run ledger serves a time."""
    return datetime.fromtimestamp(epoch_s, UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _epoch(served: str) -> float:
    """The epoch second of a time the run ledger served."""
    return datetime.fromisoformat(served.removesuffix("Z")).replace(tzinfo=UTC).timestamp()


async def test_an_opted_in_namespace_gets_one_pass_per_cadence(org: _Org) -> None:
    """A second tick inside the cadence that wrote a second row would count the
    namespace every 300 s, and a pass `run.list` does not serve leaves a member no way
    to see that it ran."""
    team = await org.namespace("findings")
    began = int(time.time())
    first = await worker.run_pass()
    assert first["passes"] >= 1 and first["failed"] == 0, first

    (row,) = await org.passes(team)
    assert began <= int(row["run_id"].removeprefix("cur-")) <= int(time.time())
    assert (row["agent"], row["user_id"], row["session_id"]) == (PASS_AGENT, "-", "-")
    assert (row["environment"], row["goal"], row["status"]) == ("worker", PASS_GOAL, "completed")
    assert (row["memories_used"], row["memories_written"]) == ([], [])
    # A namespace with nothing to find: every section counted, each at zero.
    meta = row["metadata"]
    assert (meta["mode"], meta["outcome"], meta["unavailable"]) == ("findings", "ok", {})
    assert meta["counts"] == dict.fromkeys(codes.SECTIONS, 0)
    got = await org.call("run.get", namespace=team, run_id=row["run_id"])
    assert got["run"]["status"] == "completed"

    await worker.run_pass()
    assert [r["run_id"] for r in await org.passes(team)] == [row["run_id"]]
    # A pass used and wrote no memory: the fold that keeps runs with memory activity
    # leaves it out, and the one that keeps the rest serves it.
    assert await org.passes(team, memory_activity="with") == []
    assert [r["run_id"] for r in await org.passes(team, memory_activity="without")] == [
        row["run_id"]
    ]


async def test_the_selection_leaves_out_a_refused_orgs_namespaces(
    org: _Org, mint_test_token: Any
) -> None:
    """A suspended org's namespaces left in the read would take slots under its limit
    and be dropped after it. The limit is above any the suite reaches, so other tests'
    namespaces cannot push these two out."""
    other = _Org(org.client, mint_test_token)
    kept, waiting = await org.namespace("assist"), await other.namespace("assist")

    async def selected(refused: list[str]) -> set[tuple[str, str]]:
        rows = await curator_store.opted_in(limit=1_000_000, refused=refused)
        return {(r["org"], r["namespace"]) for r in rows if r["org"] in (org.org, other.org)}

    assert await selected([other.org]) == {(org.org, kept)}
    assert await selected([]) == {(org.org, kept), (other.org, waiting)}


async def test_a_namespace_set_to_off_gets_none(org: _Org) -> None:
    """The mode is the namespace's consent to be read: a pass on a namespace that
    turned it off, or never set it, reads what nobody allowed."""
    never, turned_off, on = (
        await org.namespace("off"),
        await org.namespace("findings"),
        await org.namespace("findings"),
    )
    await org.call(
        "namespace.register", namespace=turned_off, owner_email=OWNER, curator_mode="off"
    )
    await worker.run_pass()
    # The tick ran in this org: the namespace that is on has its pass.
    assert len(await org.passes(on)) == 1
    assert await org.passes(never) == [] and await org.passes(turned_off) == []


async def test_two_ticks_and_a_dead_pass_leave_one_pass(org: _Org, ch_client: Any) -> None:
    """A replica that died in a pass leaves its row active and its lease to lapse. Two
    replicas then tick at once: without the lease and the read under it both would run
    the pass, and without the abandon rule the dead row would block the namespace."""
    team = await org.namespace("findings")
    started = int(time.time()) - codes.PASS_ABANDONED_SECONDS - 1
    dead = _plant(ch_client, org, team, started, "active", '{"mode":"findings","outcome":""}')
    (planted,) = await org.passes(team)
    assert (planted["run_id"], planted["status"]) == (dead, "active")

    ticks = await asyncio.gather(worker.run_pass(), worker.run_pass())
    assert all(t["failed"] == 0 for t in ticks), ticks

    closed, *later = await org.passes(team)
    assert (closed["run_id"], closed["status"]) == (dead, "failed")
    assert closed["metadata"]["outcome"] == "abandoned"
    assert [(r["status"], r["metadata"]["outcome"]) for r in later] == [("completed", "ok")]


async def test_status_follows_a_pass(org: _Org, monkeypatch: pytest.MonkeyPatch) -> None:
    """An admin who turned the curator on reads the state to learn whether it runs. A
    state that stays `off` after the mode is set, or `waiting` after a pass ran, or a
    last pass that is not the row `run.list` serves, tells them the wrong thing."""
    switch = await org.switch_on()
    team = await org.namespace("off")
    off = await org.status(team)
    assert (off["mode"], off["state"], off["next_due_at"], off["last_pass"]) == (
        "off",
        "off",
        None,
        None,
    )
    assert _setup_served(await _with_the_switch_on(org, team, monkeypatch), switch) == off

    await org.call("namespace.register", namespace=team, owner_email=OWNER, curator_mode="findings")
    before = time.time()
    waiting = await _with_the_switch_on(org, team, monkeypatch)
    assert (waiting["mode"], waiting["state"], waiting["last_pass"]) == (
        "findings",
        "waiting",
        None,
    )
    # The first pass is due at the time of the call, which the ledger serves in seconds.
    assert int(before) <= _epoch(waiting["next_due_at"]) <= time.time()
    served = await org.status(team)
    assert (served["mode"], served["state"], served["last_pass"]) == (
        "findings",
        _served("waiting", switch),
        None,
    )
    assert (served["next_due_at"] is not None) == switch

    assert (await worker.run_pass())["failed"] == 0
    (row,) = await org.passes(team)
    last = {
        "run_id": row["run_id"],
        "started_at": row["started_at"],
        "status": "completed",
        "outcome": "ok",
        "duration_ms": row["duration_ms"],
        "mode": "findings",
        "counts": dict.fromkeys(codes.SECTIONS, 0),
        **NO_MODEL_WORK,
    }
    due = _at(int(row["run_id"].removeprefix("cur-")) + int(settings.curator_cadence_seconds))
    ok = await _with_the_switch_on(org, team, monkeypatch)
    assert (ok["mode"], ok["state"], ok["next_due_at"], ok["last_pass"]) == (
        "findings",
        "ok",
        due,
        last,
    )
    served = await org.status(team)
    assert (served["mode"], served["state"], served["last_pass"]) == (
        "findings",
        _served("ok", switch),
        last,
    )
    assert served["next_due_at"] == (due if switch else None)

    # Off again: no pass is due, and the pass that ran is still the last one.
    await org.call("namespace.register", namespace=team, owner_email=OWNER, curator_mode="off")
    served = await org.status(team)
    assert (served["mode"], served["state"], served["next_due_at"], served["last_pass"]) == (
        "off",
        "off",
        None,
        last,
    )


async def test_a_failed_pass_is_reported_with_its_outcome(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tick that closes a dead pass and stops before the pass that follows leaves the
    namespace's newest pass `failed` and `abandoned`. Read as `ok`, a namespace whose
    passes keep dying looks like one that is counted every day."""
    switch = await org.switch_on()
    team = await org.namespace("findings")
    started = int(time.time()) - 300
    closed = _plant(
        ch_client,
        org,
        team,
        started,
        "failed",
        '{"mode":"findings","outcome":"abandoned","counts":{},"unavailable":{},"duration_ms":0}',
    )
    (row,) = await org.passes(team)
    assert (row["run_id"], row["status"]) == (closed, "failed")
    last = {
        "run_id": closed,
        "started_at": row["started_at"],
        "status": "failed",
        "outcome": "abandoned",
        "duration_ms": 0,
        "mode": "findings",
        "counts": {},
        **NO_MODEL_WORK,
    }
    failed = await _with_the_switch_on(org, team, monkeypatch)
    assert (failed["state"], failed["last_pass"]) == ("failed", last)
    assert failed["next_due_at"] == _at(started + int(settings.curator_cadence_seconds))
    served = await org.status(team)
    assert (served["state"], served["last_pass"]) == (_served("failed", switch), last)

    # The next tick runs the pass the close was to be followed by, and the state follows.
    assert (await worker.run_pass())["failed"] == 0
    after = await _with_the_switch_on(org, team, monkeypatch)
    assert after["state"] == "ok"
    assert (after["last_pass"]["status"], after["last_pass"]["outcome"]) == ("completed", "ok")
    assert after["last_pass"]["run_id"] > closed


GUIDE = "GUIDE-MARK This namespace holds how the team deploys."


async def _advice(org: _Org, namespace: str) -> dict[str, Any]:
    """What `memory.proposals` advises for each pending proposal, by key."""
    listed = await org.call("memory.proposals", namespace=namespace)
    return {p["memory_key"]: (p["advice"], p["advice_reasons"]) for p in listed["proposals"]}


async def test_an_assist_pass_stores_opinions_and_status_serves_the_current_ones(
    org: _Org, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an opinion on a since-edited proposal is served, when a proposal a
    model may not be sent reaches a prompt, when the pass row holds a value, or when
    `advice` changes with an opinion."""
    model = _Model('{"verdict": "does_not_fit", "reason": "not_durable"}')
    _asks(monkeypatch, model)
    team = await org.namespace("assist")
    await org.call("namespace.guide_set", namespace=team, content=GUIDE, expected_revision=0)
    kept = await _propose(org, team, "deploy-window", "KEPT-MARK Deploys wait for a second review.")
    await _propose(org, team, "lunch-order", "EDITED-MARK The team orders lunch at noon.")
    await _propose(org, team, "rollback-rule", {"rule": "OBJECT-MARK roll back first"})
    # Two a model may not be sent: a `high` row, and a row of one user's scope.
    await _propose(org, team, "payroll-note", "SECRET-MARK payroll.", sensitivity="high")
    await _propose(org, team, "own-note", "PRIVATE-MARK a note.", user_id="alice")
    # And one whose label lets it through: its writer called a credential `low`.
    labelled = await _propose(
        org, team, "db-login", "LOW-MARK the deploy password=hunter2xyzzy42", sensitivity="low"
    )
    advice = await _advice(org, team)

    assert (await worker.run_pass())["failed"] == 0
    (row,) = await org.passes(team)
    meta = row["metadata"]
    assert (row["status"], meta["mode"], meta["outcome"]) == ("completed", "assist", "ok")
    assert (meta["model"], meta["llm_calls"], meta["spend_usd"]) == ("ok", 3, 0.0)
    assert meta["prompt_version"] == 1
    sent = "\n".join(model.prompts)
    assert all(mark in sent for mark in ("GUIDE-MARK", "KEPT-MARK", "EDITED-MARK", "OBJECT-MARK"))
    assert "SECRET-MARK" not in sent and "PRIVATE-MARK" not in sent
    # The text is read, whatever the row is marked: the row says the proposal got no opinion.
    assert "LOW-MARK" not in sent and "hunter2" not in sent
    (passed_over,) = meta["unanswered"]
    assert set(passed_over) == {"memory_id", "hash_prefix", "guide_revision"}
    assert (passed_over["memory_id"], passed_over["guide_revision"]) == (labelled["memory_id"], 1)
    # The row holds ids and codes: no value, and no word of the model's.
    assert all(
        set(o) == {"memory_id", "hash_prefix", "verdict", "reason", "guide_revision"}
        and (o["verdict"], o["reason"], o["guide_revision"]) == ("does_not_fit", "not_durable", 1)
        for o in meta["opinions"]
    ), meta["opinions"]
    assert "MARK" not in str(meta) and "hunter2" not in str(meta)

    served = await org.call("curator.status", namespace=team, sections=["proposals", "opinions"])
    # The newest proposal first.
    assert [o["memory_key"] for o in served["opinions"]["items"]] == [
        "rollback-rule",
        "lunch-order",
        "deploy-window",
    ]
    assert served["opinions"]["items"][2] == {
        "memory_id": kept["memory_id"],
        "memory_key": "deploy-window",
        "verdict": {"code": "does_not_fit", "title": "Does not fit the guide"},
        "reason": {
            "code": "not_durable",
            "title": "True for a moment, a task or one person only",
        },
        "guide_revision": 1,
        "prompt_version": 1,
    }
    assert served["opinions"]["withheld"] == []
    assert _opinion_counts(served) == (3, 0)
    last = served["last_pass"]
    assert (last["mode"], last["model"], last["llm_calls"], last["spend_usd"]) == (
        "assist",
        "ok",
        3,
        0.0,
    )
    named = await org.call(
        "curator.status", namespace=team, sections=["opinions"], memory_ids=[kept["memory_id"]]
    )
    assert [o["memory_key"] for o in named["opinions"]["items"]] == ["deploy-window"]

    # An opinion changes no advice: the listing reads as it did before the pass.
    assert await _advice(org, team) == advice
    # The proposal is edited: the model read other content, so its opinion is not served.
    await _propose(org, team, "lunch-order", "The team orders lunch at one.")
    after = await org.call("curator.status", namespace=team, sections=["proposals", "opinions"])
    assert [o["memory_key"] for o in after["opinions"]["items"]] == [
        "rollback-rule",
        "deploy-window",
    ]
    assert _withheld(after) == {"lunch-order": "proposal_changed"}
    assert _opinion_counts(after) == (2, 1)
    # A newer guide: no verdict answers it, so none is served.
    await org.call(
        "namespace.guide_set", namespace=team, content=GUIDE + " Two.", expected_revision=1
    )
    newer = await org.call("curator.status", namespace=team, sections=["opinions"])
    assert newer["opinions"]["items"] == []
    assert _withheld(newer) == {
        "rollback-rule": "evidence_changed",
        "lunch-order": "proposal_changed",
        "deploy-window": "evidence_changed",
    }
    # `findings` again: the namespace no longer asks a model, and no opinion is served.
    await org.call("namespace.register", namespace=team, owner_email=OWNER, curator_mode="findings")
    off = await org.call("curator.status", namespace=team, sections=["proposals", "opinions"])
    assert off["opinions"] == NO_OPINIONS
    assert _opinion_counts(off) == (0, 0)


def _withheld(answer: dict[str, Any]) -> dict[str, str]:
    """Why each withheld opinion of a `curator.status` answer is withheld, by key, in
    the order listed."""
    return {w["memory_key"]: w["reason"] for w in answer["opinions"]["withheld"]}


class _ByMark(_Model):
    """A model that says a proposal fits when its prompt holds `FITS-MARK`, and answers
    as scripted otherwise."""

    async def complete(self, system: str, user: str, **kw: Any) -> Any:
        self.prompts.append(user)
        return SimpleNamespace(text=FITS if "FITS-MARK" in user else self.answer)


async def test_a_person_who_accepts_a_does_not_fit_proposal_is_counted_once(
    org: _Org, mint_test_token: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a person's acceptance of a proposal the model said does not fit is
    not counted as one decision against its opinion, on every read, or when the review
    policy's rejection of a proposal the model said fits is counted as one."""
    model = _ByMark('{"verdict": "does_not_fit", "reason": "not_durable"}')
    _asks(monkeypatch, model)
    team = await org.namespace("assist")
    await org.call("namespace.guide_set", namespace=team, content=GUIDE, expected_revision=0)
    doubted = await _propose(org, team, "lunch-order", "The team orders lunch at noon.")
    await _propose(org, team, "deploy-window", "FITS-MARK Deploys wait for a second review.")
    assert (await worker.run_pass())["failed"] == 0
    (row,) = await org.passes(team)
    assert sorted(o["verdict"] for o in row["metadata"]["opinions"]) == ["does_not_fit", "fits"]
    before = (await org.status(team))["proposals"]
    # No decision yet, and the stored opinions reach back to the pass.
    assert (before["overridden_30d"], before["overridden_unavailable"]) == (0, "")
    assert before["overridden_since"] == _at(pass_started_s(row["run_id"]))

    async def decided(accepted: int, rejected: int) -> dict[str, Any] | None:
        # The audit row lands after the decision's write.
        section = (await org.status(team))["proposals"]
        counted = (section["accepted_30d"], section["rejected_30d"])
        return section if counted == (accepted, rejected) else None

    # The namespace's review policy rejects the proposal the model said fits, on the
    # first failed run that used it.
    policy = {"mode": "auto", "min_passes": 2, "max_fails": 0, "reject_after_fails": 1}
    await org.call(
        "namespace.register",
        namespace=team,
        owner_email=OWNER,
        curator_mode="assist",
        proposal_policy=policy,
    )
    begun = await org.call(
        "run.begin", namespace=team, agent="bot", goal="a graded run", session_id="graded-1"
    )
    await org.call(
        "run.complete",
        namespace=team,
        run_id=begun["run_id"],
        status="completed",
        memories_used=["deploy-window"],
    )
    graded = await org.call(
        "run.grade", namespace=team, run_id=begun["run_id"], grade="fail", source="reviewer"
    )
    assert [(d["memory_key"], d["decision"]) for d in graded["proposals_decided"]] == [
        ("deploy-window", "reject")
    ]
    by_policy = await eventually(lambda: decided(0, 1), description="the policy's rejection")
    assert by_policy["overridden_30d"] == 0

    # A person who administers the namespace and proposed neither.
    alice = mint_test_token(
        org=org.org, namespaces=[team], roles=["admin"], subject="alice", is_service_account=False
    )
    accepted = await org.client.post(
        "/v1/memory.proposal_decide",
        json={
            "org": org.org,
            "namespace": team,
            "decision": "accept",
            "memory_keys": ["lunch-order"],
            "approved_sha256": {"lunch-order": doubted["content_sha256"]},
        },
        headers={"Authorization": f"Bearer {alice}"},
    )
    assert accepted.status_code == 200 and accepted.json()["decided"] == 1, accepted.text
    by_person = await eventually(lambda: decided(1, 1), description="the person's acceptance")
    assert by_person["overridden_30d"] == 1
    again = (await org.status(team))["proposals"]
    assert (again["overridden_30d"], again["overridden_since"]) == (1, before["overridden_since"])


async def test_editing_a_proposal_withholds_its_opinion_with_the_reason(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a proposal whose opinion stopped applying reads as one no model was
    asked about, when a verdict given under an earlier revision of the guide is served,
    or when an entry outlives the pass that asked again."""
    _asks(monkeypatch, _Model('{"verdict": "fits", "reason": "in_scope"}'))
    team = await org.namespace("assist")
    await org.call("namespace.guide_set", namespace=team, content=GUIDE, expected_revision=0)
    await _propose(org, team, "deploy-window", "Deploys wait for a second review.")
    await _propose(org, team, "rollback-rule", "Roll back before you debug.")
    # The proposal edited below is filed last, so it is the newest and the last written:
    # the lists have one order whichever second each proposal was filed in.
    edited = await _propose(org, team, "lunch-order", "The team orders lunch at noon.")
    assert (await worker.run_pass())["failed"] == 0
    sections = ["proposals", "opinions"]
    served = await org.call("curator.status", namespace=team, sections=sections)
    assert (_opinion_counts(served), served["opinions"]["withheld"]) == ((3, 0), [])

    # Proposed again with other text: the model read text the proposal no longer holds.
    await _propose(org, team, "lunch-order", "The team orders lunch at one.")
    after = await org.call("curator.status", namespace=team, sections=sections)
    assert [o["memory_key"] for o in after["opinions"]["items"]] == [
        "rollback-rule",
        "deploy-window",
    ]
    assert after["opinions"]["withheld"] == [
        {
            "memory_id": edited["memory_id"],
            "memory_key": "lunch-order",
            "reason": "proposal_changed",
            "title": "Text changed since opinion",
        }
    ]
    assert _opinion_counts(after) == (2, 1)

    # A new revision of the guide: the others answer a guide the namespace no longer has.
    await org.call(
        "namespace.guide_set", namespace=team, content=GUIDE + " Two.", expected_revision=1
    )
    newer = await org.call("curator.status", namespace=team, sections=sections)
    assert newer["opinions"]["items"] == []
    assert _withheld(newer) == {
        "rollback-rule": "evidence_changed",
        "lunch-order": "proposal_changed",
        "deploy-window": "evidence_changed",
    }
    assert {w["title"] for w in newer["opinions"]["withheld"]} == {
        "Text changed since opinion",
        "Guide changed since opinion",
    }
    assert _opinion_counts(newer) == (0, 3)
    # `limit` and `memory_ids` bound the entries as they bound the verdicts.
    cut = await org.call("curator.status", namespace=team, sections=sections, limit=1)
    assert (list(_withheld(cut)), _opinion_counts(cut)) == (["lunch-order"], (0, 3))
    named = await org.call(
        "curator.status", namespace=team, sections=sections, memory_ids=[edited["memory_id"]]
    )
    assert list(_withheld(named)) == ["lunch-order"]

    # The next pass asks about each again, and every verdict is served. Only this
    # namespace is made due: its newest pass reads as closed abandoned, which a tick
    # follows with a pass whatever its age. A clock moved a cadence ahead would make
    # every namespace of the store due.
    last = (await org.passes(team))[-1]["run_id"]
    _plant(
        ch_client,
        org,
        team,
        pass_started_s(last) + 1,
        "failed",
        '{"mode":"assist","outcome":"abandoned","counts":{},"unavailable":{},"duration_ms":0}',
    )
    assert (await worker.run_pass())["failed"] == 0
    # The pass row of this namespace: a count of prompts would hold every namespace's.
    newest = (await org.passes(team))[-1]["metadata"]
    assert (newest["llm_calls"], {o["guide_revision"] for o in newest["opinions"]}) == (3, {2})
    again = await org.call("curator.status", namespace=team, sections=sections)
    assert [(o["memory_key"], o["guide_revision"]) for o in again["opinions"]["items"]] == [
        ("lunch-order", 2),
        ("rollback-rule", 2),
        ("deploy-window", 2),
    ]
    assert (again["opinions"]["withheld"], _opinion_counts(again)) == ([], (3, 0))


async def test_a_deleted_or_erased_proposal_serves_no_withheld_entry(
    org: _Org, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an entry names a proposal that is no longer pending: a rejected, a
    deleted or an erased one would be listed, and counted, as waiting for an opinion."""
    _asks(monkeypatch, _Model('{"verdict": "fits", "reason": "in_scope"}'))
    team, erased = await org.namespace("assist"), await org.namespace("assist")
    for namespace in (team, erased):
        await org.call(
            "namespace.guide_set", namespace=namespace, content=GUIDE, expected_revision=0
        )
    for key in ("kept-rule", "rejected-rule", "deleted-rule"):
        await _propose(org, team, key, f"The {key} holds for every deploy.")
    await _propose(org, erased, "erased-rule", "The erased rule holds for every deploy.")
    assert (await worker.run_pass())["failed"] == 0
    # A new revision of each guide: every stored opinion is withheld.
    for namespace in (team, erased):
        await org.call(
            "namespace.guide_set",
            namespace=namespace,
            content=GUIDE + " Two.",
            expected_revision=1,
        )
    sections = ["proposals", "opinions"]
    before = await org.call("curator.status", namespace=team, sections=sections)
    assert set(_withheld(before)) == {"kept-rule", "rejected-rule", "deleted-rule"}
    assert _opinion_counts(before) == (0, 3)
    there = await org.call("curator.status", namespace=erased, sections=sections)
    assert (list(_withheld(there)), _opinion_counts(there)) == (["erased-rule"], (0, 1))

    listed = await org.call("memory.proposals", namespace=team)
    hashes = {p["memory_key"]: p["content_sha256"] for p in listed["proposals"]}
    rejected = await org.call(
        "memory.proposal_decide",
        namespace=team,
        memory_keys=["rejected-rule"],
        decision="reject",
        approved_sha256={"rejected-rule": hashes["rejected-rule"]},
    )
    assert [d["decided"] for d in rejected["results"]] == [True], rejected
    await org.call("memory.delete", namespace=team, agent="bot", memory_key="deleted-rule")
    erasure = await org.call(
        "erasure.request", scope_type="namespace", scope_value=erased, requester="sa:ops"
    )
    assert erasure["status"] == "completed", erasure

    after = await org.call("curator.status", namespace=team, sections=sections)
    assert (_withheld(after), _opinion_counts(after)) == (
        {"kept-rule": "evidence_changed"},
        (0, 1),
    )
    gone = await org.call("curator.status", namespace=erased, sections=sections)
    assert (gone["opinions"], _opinion_counts(gone)) == (NO_OPINIONS, (0, 0))


async def test_spend_is_recorded_for_the_namespace_under_the_curator_operation(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a call's cost is missing from the namespace's spend or recorded under
    another operation, or when the calls go on more than one call past the curator's
    share of the namespace's daily cost cap."""
    cap, per_call, filed = 0.40, 0.04, 6
    share = float(settings.curator_cap_share)
    model = _Model('{"verdict": "fits", "reason": "in_scope"}', cost_usd=per_call)
    _asks(monkeypatch, model)
    team = f"team-{uuid.uuid4().hex[:8]}"
    await org.call(
        "namespace.register",
        namespace=team,
        owner_email=OWNER,
        curator_mode="assist",
        daily_cost_cap_usd=cap,
    )
    await org.call("namespace.guide_set", namespace=team, content=GUIDE, expected_revision=0)
    for i in range(filed):
        await _propose(org, team, f"rule-{i}", f"Rule {i} of the deploy checklist.")

    await get_emitter().start()
    try:
        assert (await worker.run_pass())["failed"] == 0
    finally:
        await get_emitter().flush_now()
    (row,) = await org.passes(team)
    meta = row["metadata"]
    # The share ends the model work and leaves the pass completed.
    assert (row["status"], meta["outcome"], meta["model"]) == ("completed", "ok", "over_cap")
    calls = meta["llm_calls"]
    assert calls == len(model.prompts) == len(meta["opinions"]) < filed
    # The calls stop at the first read that finds the share spent: at most one call past it.
    assert share * cap <= calls * per_call < share * cap + per_call + 1e-9
    assert meta["spend_usd"] == pytest.approx(calls * per_call)

    spent = ch_client.query(
        "SELECT operation, agent, user_id, session_id, toFloat64(sum(upstream_cost_usd)) AS usd, "
        "sum(llm_calls) AS calls FROM loom.agent_events WHERE org = {org:String} "
        "AND namespace = {ns:String} AND upstream_cost_usd > 0 "
        "GROUP BY operation, agent, user_id, session_id",
        parameters={"org": org.org, "ns": team},
    ).result_rows
    assert [r[:4] for r in spent] == [("worker.curator", PASS_AGENT, "-", "-")], spent
    assert (spent[0][4], spent[0][5]) == (pytest.approx(calls * per_call), calls)

    # `curator.status` shows that spend against the curator's share of the cap, and
    # lists the share as what the opinions wait for.
    served = await org.call("curator.status", namespace=team, sections=["budget"])
    assert served["budget"] == {
        "cap_usd": cap,
        "spent_24h_usd": pytest.approx(calls * per_call),
        "curator_cap_usd": pytest.approx(share * cap),
        "curator_spent_24h_usd": pytest.approx(calls * per_call),
        "unavailable": "",
    }
    met = {entry["code"]: entry["met"] for entry in served["setup"]}
    assert (met["under_cap"], met["guide"], met["mode"]) == (False, True, True)


async def test_setup_says_why_no_opinion_was_given(
    org: _Org, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `guide` reads met for a namespace without one, or when the pass of
    such a namespace says anything but that no model was called."""
    model = _Model('{"verdict": "fits", "reason": "in_scope"}')
    _asks(monkeypatch, model)
    team = await org.namespace("assist")
    await _proposed(org, team, "deploy-window", 1)

    assert (await worker.run_pass())["failed"] == 0
    (row,) = await org.passes(team)
    meta = row["metadata"]
    assert (row["status"], meta["mode"], meta["outcome"]) == ("completed", "assist", "ok")
    assert (meta["model"], meta["llm_calls"], meta["opinions"]) == ("not_called", 0, [])
    # The tick also asks about the proposals other namespaces of the store hold.
    assert _sent(model, team) == []

    served = await org.call("curator.status", namespace=team, sections=["opinions", "budget"])
    assert served["last_pass"]["model"] == "not_called"
    assert served["opinions"] == NO_OPINIONS
    # Every prerequisite is listed, with who can change it; the guide is the one the
    # namespace's admin has left.
    assert [entry["code"] for entry in served["setup"]] == [p.code for p in codes.SETUP]
    setup = {entry["code"]: entry for entry in served["setup"]}
    assert setup["guide"] == {
        "code": "guide",
        "title": "The namespace has a guide",
        "needed_for": "opinions",
        "met": False,
        "changed_by": "namespace_admin",
    }
    assert (setup["mode"]["met"], setup["model_on"]["met"], setup["under_cap"]["met"]) == (
        True,
        True,
        True,
    )
    # The deployment's switch is the server's own: the entry and the state agree on it.
    assert setup["deployment_on"]["met"] is await org.switch_on()
    assert (served["state"] == "deployment_off") is not setup["deployment_on"]["met"]
    # Nothing was spent, and the curator's cap is its share of the namespace's.
    budget = served["budget"]
    assert (budget["unavailable"], budget["curator_spent_24h_usd"]) == ("", 0.0)
    assert budget["curator_cap_usd"] == pytest.approx(
        float(settings.curator_cap_share) * budget["cap_usd"]
    )

    # With a guide the entry is met, in every section the call asks for.
    await org.call("namespace.guide_set", namespace=team, content=GUIDE, expected_revision=0)
    after = await org.call("curator.status", namespace=team, sections=["proposals"])
    assert {entry["code"]: entry["met"] for entry in after["setup"]}["guide"] is True
    assert after["budget"] is None


# ---- a stored request for opinions on chosen proposals ----

FITS = '{"verdict": "fits", "reason": "in_scope"}'
# A model the price table lists: a call charged under it has a known cost.
PRICED = next(iter(cost_accumulator.PRICE_PER_1K_TOKENS))
RAN = '{"mode":"assist","outcome":"ok"}'


async def _assist(org: _Org) -> str:
    """A namespace in `assist` mode with a guide."""
    team = await org.namespace("assist")
    await org.call("namespace.guide_set", namespace=team, content=GUIDE, expected_revision=0)
    return team


async def _proposed(org: _Org, namespace: str, prefix: str, count: int) -> list[str]:
    """The ids of `count` proposals filed in the namespace, in the order filed. Each
    text names the namespace, so `_sent` tells the prompts about them from any other."""
    filed = [
        await _propose(org, namespace, f"{prefix}-{i}", f"Rule {prefix}-{i} of {namespace}.")
        for i in range(count)
    ]
    return [str(f["memory_id"]) for f in filed]


def _sent(model: _Model, namespace: str) -> list[str]:
    """The prompts the model was sent about the namespace's proposals. A tick reads
    every namespace of the store, so the count is taken of the test's own."""
    return [p for p in model.prompts if f"of {namespace}." in p]


async def _file(org: _Org, namespace: str, ids: list[str], filed_s: int | None = None) -> str:
    """Store a request for opinions on the proposals `ids`, as its filer writes it: each
    id with the keyed prefix of the content hash the proposal holds now. Returns the
    request's id."""
    rows = await curator_store.opinion_rows(org.org, namespace, limit=len(ids), ids=ids)
    prefix = {r["id"]: curator_opinions.hash_prefix(r["content_sha256"]) for r in rows}
    metadata = codes.request_open_metadata([(i, prefix[i]) for i in ids])
    row = await run.open_request(org.org, namespace, filed_s or int(time.time()), metadata)
    return str(row["run_id"])


async def _requests(org: _Org, namespace: str) -> list[tuple[str, str, dict[str, Any]]]:
    """The namespace's request rows, newest first: each as its id, status and metadata."""
    rows = await run.request_rows(org.org, [namespace], 0, 200)
    return [(str(r["run_id"]), str(r["status"]), run.pass_metadata(r)) for r in rows]


async def _opinions(org: _Org, namespace: str, **more: Any) -> dict[str, Any]:
    """The `opinions` section the server under test answers for the namespace."""
    served = await org.call("curator.status", namespace=namespace, sections=["opinions"], **more)
    return dict(served["opinions"])


def _named(opinions: list[dict[str, Any]]) -> list[str]:
    return sorted(str(o["memory_id"]) for o in opinions)


async def test_a_request_is_served_within_one_tick_and_its_row_records_the_spend(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a tick leaves a queued request unserved, when its row lacks an
    opinion, a call or its cost, when the closed row keeps the id list, when the cost is
    recorded under another operation, or when the scheduled pass of the same tick asks
    again."""
    per_call = 0.04
    model = _Model(FITS, cost_usd=per_call, charged_as=PRICED)
    _asks(monkeypatch, model)
    team = await _assist(org)
    ids = await _proposed(org, team, "rule", 3)
    filed_s = int(time.time())
    request_id = await _file(org, team, ids, filed_s)
    reported = {
        "request_id": request_id,
        "state": "queued",
        "filed_at": _at(filed_s),
        "asked": 3,
        "answered": 0,
        "calls": 0,
        "usd": 0.0,
        "model": "",
        "model_title": "",
    }
    queued = await _opinions(org, team)
    assert (queued["request"], queued["items"]) == (reported, [])

    await get_emitter().start()
    try:
        tick = await worker.run_pass()
    finally:
        await get_emitter().flush_now()
    assert tick["failed"] == 0 and tick["requests"] >= 1, tick
    ((served_id, status, meta),) = await _requests(org, team)
    assert (served_id, status) == (request_id, "completed")
    assert set(meta) == {
        "asked",
        "taken_s",
        "outcome",
        "priced",
        "prompt_version",
        "model",
        "llm_calls",
        "spend_usd",
        "opinions",
        "unanswered",
    }
    assert (meta["asked"], meta["outcome"], meta["priced"]) == (3, "done", True)
    assert (meta["model"], meta["llm_calls"], meta["unanswered"]) == ("ok", 3, [])
    assert meta["spend_usd"] == pytest.approx(3 * per_call)
    assert filed_s <= meta["taken_s"] <= int(time.time())
    # The opinions are stored in the request's order, as ids and codes.
    assert [o["memory_id"] for o in meta["opinions"]] == ids
    assert all((o["verdict"], o["reason"]) == ("fits", "in_scope") for o in meta["opinions"])
    # The scheduled pass of the tick came after the request and asked nothing again.
    (passed,) = await org.passes(team)
    assert (passed["metadata"]["llm_calls"], passed["metadata"]["opinions"]) == (0, [])
    assert len(_sent(model, team)) == 3

    done = await _opinions(org, team)
    assert done["request"] == reported | {
        "state": "done",
        "answered": 3,
        "calls": 3,
        "usd": pytest.approx(3 * per_call),
    }
    assert _named(done["items"]) == sorted(ids)
    spent = ch_client.query(
        "SELECT operation, agent, toFloat64(sum(upstream_cost_usd)) AS usd, sum(llm_calls) AS calls "
        "FROM loom.agent_events WHERE org = {org:String} AND namespace = {ns:String} "
        "AND upstream_cost_usd > 0 GROUP BY operation, agent",
        parameters={"org": org.org, "ns": team},
    ).result_rows
    assert spent == [("worker.curator", PASS_AGENT, pytest.approx(3 * per_call), 3)], spent


class _Erasing(_Model):
    """A model during whose first call an erasure of the namespace opens."""

    def __init__(self, org: str, namespace: str) -> None:
        super().__init__(FITS)
        self.org, self.namespace = org, namespace

    async def complete(self, system: str, user: str, **kw: Any) -> Any:
        from server.core.ch import get_client

        if not self.prompts:
            erasure = {
                "id": uuid.uuid4(),
                "org": self.org,
                "scope_type": "namespace",
                "scope_value": self.namespace,
                "requester": "test",
                "status": "in_progress",
                "failure_reason": "",
                "version": time.time_ns(),
            }
            await get_client().insert("loom.erasure_requests", [erasure])
        return await super().complete(system, user, **kw)


async def test_a_namespace_erasure_during_a_request_empties_its_opinions(
    org: _Org, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a request an erasure reached stores an opinion: the row outlives the
    proposal the erasure deletes, and an opinion names it."""
    from server.core.ch import get_client

    team = await _assist(org)
    model = _Erasing(org.org, team)
    _asks(monkeypatch, model)
    ids = await _proposed(org, team, "rule", 3)
    request_id = await _file(org, team, ids)
    try:
        assert (await worker.run_pass())["failed"] == 0
        ((served_id, status, meta),) = await _requests(org, team)
        served = await _opinions(org, team)
    finally:
        # A recovery worker would otherwise run this saga.
        await get_client().execute(
            "DELETE FROM loom.erasure_requests WHERE org = {org:String}", {"org": org.org}
        )
    assert (served_id, status, meta["outcome"]) == (request_id, "completed", "done")
    # The calls were made and are counted; what they answered is not kept.
    assert meta["llm_calls"] == 3 and len(model.prompts) >= 3
    assert (meta["opinions"], meta["unanswered"]) == ([], [])
    assert (served["request"]["state"], served["request"]["answered"]) == ("done", 0)
    assert served["items"] == []


def _untimed(answer: dict[str, Any]) -> dict[str, Any]:
    """An answer without the time its call was read at, which no two calls share."""
    coverage = answer.get("coverage")
    if not coverage:
        return answer
    return {**answer, "coverage": {**coverage, "known_as_of": None}}


async def test_run_list_and_run_get_leave_a_request_row_out(org: _Org, ch_client: Any) -> None:
    """Fails when a reader of the namespace's runs is served a request's row, which
    holds the ids of proposals its role may not read, or when an op tells the request's
    id from one no run holds."""
    team = await _assist(org)
    request_id = await _file(org, team, await _proposed(org, team, "rule", 1))
    a_pass = _plant(ch_client, org, team, int(time.time()) - 5, "completed", RAN)

    for filters in ({}, {"agent": PASS_AGENT}, {"status": "active"}):
        listed = await org.call("run.list", namespace=team, **filters)
        expected = [] if filters.get("status") else [a_pass]
        assert [r["run_id"] for r in listed["runs"]] == expected, filters
        assert listed["total"] == len(expected), filters
    missing = f"r-{uuid.uuid4().hex}"
    for op in ("run.get", "run.reliance"):
        answered = await org.call(op, namespace=team, run_id=request_id)
        assert answered["found"] is False, op
        unheld = await org.call(op, namespace=team, run_id=missing)
        assert _untimed(answered) == _untimed(unheld), op
    assert (await org.call("run.get", namespace=team, run_id=a_pass))["found"] is True
    # The row is there, and `curator.status` is where its state is read.
    ((stored_id, status, _),) = await _requests(org, team)
    assert (stored_id, status) == (request_id, "active")
    assert (await _opinions(org, team))["request"]["request_id"] == request_id
    # Closed, so the tick of a test that follows has no request of this one to serve.
    (row,) = await run.request_rows(org.org, [team], 0, 1)
    await run.close_request(row, failed=True, metadata={"asked": 1, "outcome": "expired"})


_STRESS_REQUESTS = 150
_STRESS_READS = 20


async def test_150_requests_keep_the_scheduled_opinions_served_and_ask_none_again(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """150 requests are served one after another in a namespace whose pass range holds
    its 100 rows. Fails when an opinion a pass stored is no longer served, as it would
    be if the requests' rows pushed the pass's row out of one shared lookback; when the
    model is sent one content twice at one guide revision; or when `curator.status` is
    over its budget at the 95th percentile of 20 calls with 100 rows in each range."""
    model = _Model(FITS)
    _asks(monkeypatch, model)
    team = await _assist(org)
    now = int(time.time())
    # With the scheduled pass below, the pass range holds every row its lookback reads.
    for i in range(codes.OPINION_LOOKBACK_ROWS - 1):
        _plant(ch_client, org, team, now - 40 * 86400 - i, "completed", RAN)
    scheduled = await _proposed(org, team, "kept", 3)
    assert (await worker.run_pass())["failed"] == 0
    assert len(_sent(model, team)) == 3
    asked = await _proposed(org, team, "asked", _STRESS_REQUESTS)

    # A second apart, the last one in the past: each request has its own id.
    first = int(time.time()) - _STRESS_REQUESTS
    for i, memory_id in enumerate(asked):
        # Each names a proposal the pass answered and one no row answers.
        await _file(org, team, [scheduled[i % 3], memory_id], first + i)
        # The worker's serving of one namespace, as a tick calls it.
        assert await worker._request(org.org, team) == (1, 0), i

    sent = _sent(model, team)
    assert len(sent) == 3 + _STRESS_REQUESTS == len(set(sent))
    stored = await _requests(org, team)
    assert len(stored) == _STRESS_REQUESTS > codes.REQUEST_LOOKBACK_ROWS
    assert all((status, meta["llm_calls"]) == ("completed", 1) for _, status, meta in stored)
    passes = await run.pass_rows(org.org, [team], 0, 2 * codes.OPINION_LOOKBACK_ROWS)
    assert len(passes) == codes.OPINION_LOOKBACK_ROWS

    took = []
    for _ in range(_STRESS_READS):
        started = time.perf_counter()
        served = await _opinions(org, team)
        took.append(time.perf_counter() - started)
        assert (served["request"]["state"], served["request"]["answered"]) == ("done", 1)
    p95 = sorted(took)[math.ceil(len(took) * 0.95) - 1]
    budget = OP_BUDGETS_P99_MS["curator.status"] * settings.latency_budget_multiplier / 1000
    print(
        f"\ncurator.status, {_STRESS_REQUESTS} requests and {len(passes)} passes,"
        f" {_STRESS_READS} calls: p50 {sorted(took)[len(took) // 2] * 1000:.0f} ms,"
        f" p95 {p95 * 1000:.0f} ms, budget {budget * 1000:.0f} ms"
    )
    assert p95 <= budget, f"p95 {p95 * 1000:.0f} ms, budget {budget * 1000:.0f} ms"
    # The pass's opinions are served after more requests than the request range reads.
    kept = await _opinions(org, team, memory_ids=scheduled)
    assert _named(kept["items"]) == sorted(scheduled)


async def test_two_replicas_tick_at_once_and_the_request_is_served_once(
    org: _Org, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two replicas tick at once over one queued request. Fails when both take the row:
    without the namespace's lease and the read under it each would ask the model about
    every proposal the request names."""
    model = _Model(FITS)
    _asks(monkeypatch, model)
    team = await _assist(org)
    # The namespace's scheduled pass ran: the two ticks have the request alone to serve.
    assert (await worker.run_pass())["failed"] == 0
    ids = await _proposed(org, team, "rule", 3)
    request_id = await _file(org, team, ids)

    ticks = await asyncio.gather(worker.run_pass(), worker.run_pass())
    assert all(t["failed"] == 0 for t in ticks), ticks

    ((served_id, status, meta),) = await _requests(org, team)
    assert (served_id, status, meta["outcome"]) == (request_id, "completed", "done")
    assert (meta["llm_calls"], _named(meta["opinions"])) == (3, sorted(ids))
    sent = _sent(model, team)
    assert len(sent) == 3 == len(set(sent))


class _Stalling(_Model):
    """A model whose second call about the proposals of `namespace` does not answer
    while `stalled`: a request's first opinion is in hand and its second is not."""

    def __init__(self) -> None:
        super().__init__(FITS)
        self.stalled = True
        self.namespace = ""
        self.second = asyncio.Event()

    async def complete(self, system: str, user: str, **kw: Any) -> Any:
        answer = await super().complete(system, user, **kw)
        if self.stalled and self.namespace and len(_sent(self, self.namespace)) == 2:
            self.second.set()
            await asyncio.Event().wait()
        return answer


async def test_a_worker_stopped_mid_request_stores_no_partial_opinion(
    org: _Org, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tick is cancelled between two calls of a request, as the supervisor stops a
    worker. Fails when the opinion in hand is stored or served, when the stopped worker
    closes the row, when the row does not read `abandoned` once its taker is the pass
    age gone, or when it blocks the request filed after it."""
    model = _Stalling()
    _asks(monkeypatch, model)
    team = model.namespace = await _assist(org)
    assert (await worker.run_pass())["failed"] == 0
    ids = await _proposed(org, team, "rule", 3)
    stopped = await _file(org, team, ids, int(time.time()) - 2)

    tick = asyncio.create_task(worker.run_pass())
    await asyncio.wait_for(model.second.wait(), timeout=60)
    tick.cancel()
    with pytest.raises(asyncio.CancelledError):
        await tick

    served = await _opinions(org, team)
    assert served["items"] == []
    taken = served["request"]
    assert (taken["request_id"], taken["state"]) == (stopped, "running")
    assert (taken["answered"], taken["calls"]) == (0, 0)
    ((_, status, meta),) = await _requests(org, team)
    assert (status, meta["outcome"], "opinions" in meta) == ("active", "", False)
    # The row as a worker that took it the pass age ago left it: no worker closed it,
    # and it reads `abandoned`.
    (row,) = await run.request_rows(org.org, [team], 0, 1)
    await run.take_request(row, int(time.time()) - codes.PASS_ABANDONED_SECONDS - 1)
    assert (await _opinions(org, team))["request"]["state"] == "abandoned"

    # A later tick closes it and takes the request filed since.
    model.stalled = False
    later = await _file(org, team, ids)
    assert (await worker.run_pass())["failed"] == 0
    (newest, newest_status, answered), (dead, dead_status, left) = await _requests(org, team)
    assert (dead, dead_status, left["outcome"], left["opinions"]) == (
        stopped,
        "failed",
        "abandoned",
        [],
    )
    assert (newest, newest_status, answered["outcome"]) == (later, "completed", "done")
    assert _named(answered["opinions"]) == sorted(ids)
    after = await _opinions(org, team)
    assert (after["request"]["request_id"], after["request"]["state"]) == (later, "done")
    assert _named(after["items"]) == sorted(ids)


async def _ask(
    org: _Org, namespace: str, ids: list[str], monkeypatch: pytest.MonkeyPatch, *, dry_run: bool
) -> Any:
    """`curator.opinions_request` as a replica of a deployment with the curator's switch
    on and a model provider answers it: the handler in-process, on the store the server
    under test writes to. `_asks` stands in for the provider."""
    monkeypatch.setattr(settings, "curator_enabled", True)
    return await curator_requests.handle_curator_opinions_request(
        CuratorOpinionsRequestInput(
            org=org.org, namespace=namespace, memory_ids=ids, dry_run=dry_run
        )
    )


def _request_audits(ch_client: Any, org: _Org, namespace: str) -> list[dict[str, Any]]:
    """The subject of each audit row a filed request left in the namespace."""
    rows = ch_client.query(
        "SELECT subject FROM loom.audit_log WHERE org = {org:String} AND namespace = {ns:String} "
        "AND event_type = 'curator.opinions_request' ORDER BY ts",
        parameters={"org": org.org, "ns": namespace},
    ).result_rows
    return [json.loads(subject) for (subject,) in rows]


async def test_three_chosen_proposals_get_opinions_within_one_tick(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the plan writes a row or an audit row, names another cost than the
    prompts' at the model's price, or takes longer than the op's budget for 20 ids;
    when the filed request does not read `queued`; or when the next tick leaves the
    three proposals without an opinion or the request row without its calls and spend."""
    per_call = 0.04
    model = _Model(FITS, cost_usd=per_call, charged_as=PRICED)
    _asks(monkeypatch, model)
    monkeypatch.setattr(settings, "llm_model", PRICED)
    team = await _assist(org)
    ids = await _proposed(org, team, "rule", 3)
    # Twenty ids, the most a request names: the three proposals and ids that name none.
    absent = [str(uuid.uuid4()) for _ in range(17)]

    began = time.monotonic()
    plan = await _ask(org, team, [*ids, *absent], monkeypatch, dry_run=True)
    elapsed = time.monotonic() - began
    budget = OP_BUDGETS_P99_MS["curator.opinions_request"] * settings.latency_budget_multiplier
    print(f"\ncurator.opinions_request, a plan of 20 ids: {elapsed * 1000:.0f} ms")
    assert elapsed * 1000 < budget, f"the plan took {elapsed:.3f} s"
    assert [a.memory_id for a in plan.asked] == ids
    assert [(p.memory_id, p.memory_key, p.code) for p in plan.passed_over] == [
        (i, "", "not_pending") for i in absent
    ]
    assert (plan.estimate.calls, plan.estimate.priced) == (3, True)
    assert plan.estimate.usd is not None and plan.estimate.usd > 0
    assert (plan.request_id, plan.state, plan.starts_within_s) == ("", "", 300)
    # The plan stored nothing: no request row and no audit row.
    assert await _requests(org, team) == []
    assert _request_audits(ch_client, org, team) == []

    sent = await _ask(org, team, ids, monkeypatch, dry_run=False)
    assert (sent.state, [a.memory_id for a in sent.asked]) == ("queued", ids)
    queued = await _opinions(org, team)
    assert (queued["request"]["request_id"], queued["request"]["state"]) == (
        sent.request_id,
        "queued",
    )
    assert (queued["request"]["asked"], queued["items"]) == (3, [])
    ((filed_id, status, meta),) = await _requests(org, team)
    assert (filed_id, status, meta["asked"]) == (sent.request_id, "active", 3)
    assert [i["memory_id"] for i in meta["ids"]] == ids
    assert _request_audits(ch_client, org, team) == [
        {
            "request_id": sent.request_id,
            "asked": 3,
            "passed_over": 0,
            "estimate_calls": 3,
            "estimate_usd": sent.estimate.usd,
            "priced": True,
        }
    ]
    # A second request while the first is open is refused with the first one's id.
    with pytest.raises(PreconditionFailedError) as refused:
        await _ask(org, team, ids, monkeypatch, dry_run=True)
    assert (refused.value.extra["request_id"], refused.value.extra["state"]) == (
        sent.request_id,
        "queued",
    )

    await get_emitter().start()
    try:
        tick = await worker.run_pass()
    finally:
        await get_emitter().flush_now()
    assert tick["failed"] == 0 and tick["requests"] >= 1, tick
    done = await _opinions(org, team)
    assert _named(done["items"]) == sorted(ids)
    assert (done["request"]["state"], done["request"]["answered"]) == ("done", 3)
    assert (done["request"]["calls"], done["request"]["usd"]) == (3, pytest.approx(3 * per_call))
    ((_, status, meta),) = await _requests(org, team)
    assert (status, meta["llm_calls"]) == ("completed", 3)
    assert meta["spend_usd"] == pytest.approx(3 * per_call)
    assert len(_sent(model, team)) == 3
    # Each proposal has its opinion now: a plan for the same ids asks about none.
    again = await _ask(org, team, ids, monkeypatch, dry_run=True)
    assert (again.asked, [p.code for p in again.passed_over]) == ([], ["has_opinion"] * 3)


async def test_two_requests_at_once_write_one_row(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two filings of one namespace sent together. Fails when both are answered
    `queued`: without the read of the newest request under the namespace's lease the
    second would write over the first one's row, or beside it."""
    _asks(monkeypatch, _Model(FITS))
    monkeypatch.setattr(settings, "llm_model", PRICED)
    team = await _assist(org)
    ids = await _proposed(org, team, "rule", 2)

    answers = await asyncio.gather(
        _ask(org, team, ids[:1], monkeypatch, dry_run=False),
        _ask(org, team, ids[1:], monkeypatch, dry_run=False),
        return_exceptions=True,
    )
    filed = [a for a in answers if not isinstance(a, Exception)]
    refused = [a for a in answers if isinstance(a, Exception)]
    assert len(filed) == 1 and len(refused) == 1, answers
    (sent,), (other,) = filed, refused
    assert sent.state == "queued"
    ((row_id, status, meta),) = await _requests(org, team)
    assert (row_id, status) == (sent.request_id, "active")
    assert [i["memory_id"] for i in meta["ids"]] == [a.memory_id for a in sent.asked]
    assert len(_request_audits(ch_client, org, team)) == 1
    # The other met the open request, or the lease while the first held it.
    if isinstance(other, PreconditionFailedError):
        assert other.extra["request_id"] == sent.request_id
    else:
        assert isinstance(other, OverloadedError), other
        assert other.extra["retry_after_s"] == 5
    # A retry of it meets the open request.
    asked_by_other = ids[1:] if [a.memory_id for a in sent.asked] == ids[:1] else ids[:1]
    with pytest.raises(PreconditionFailedError) as retried:
        await _ask(org, team, asked_by_other, monkeypatch, dry_run=False)
    assert (retried.value.extra["request_id"], retried.value.extra["state"]) == (
        sent.request_id,
        "queued",
    )
    assert len(await _requests(org, team)) == 1


QUESTION = "what is the refund window for annual plans"
ANSWERS = (
    "What is the refund window for annual plans? The refund window for annual plans is "
    "thirty days from the day of purchase."
)
OTHER = "The office kitchen is cleaned on Fridays and the dishwasher runs overnight."


async def _asked(org: _Org, namespace: str, monkeypatch: pytest.MonkeyPatch) -> str:
    """Three people asked `QUESTION` in the namespace and found nothing, on a
    deployment that records knowledge gaps and keeps query text, and the gap build
    grouped them. Returns the gap's id."""
    from server.core.ch import get_client

    monkeypatch.setattr(settings, "knowledge_gaps_enabled", True)
    monkeypatch.setattr(settings, "langfuse_capture_io_level", "query")
    monkeypatch.setattr(gaps_app, "every_replica_erases_gaps", lambda: True)
    head = normalize_query(QUESTION)
    await get_client().insert(
        "loom.search_misses",
        [
            {"org": org.org, "namespace": namespace, "asker": user, "normalized": head}
            for user in ("u1", "u2", "u3")
        ],
    )
    assert await knowledge_gaps.build_namespace(org.org, namespace) == 1
    return gap_id(org.org, namespace, head)


async def _document(
    org: _Org, namespace: str, uri: str, content: str, mint_test_token: Any = None, user: str = ""
) -> None:
    """Add a document to the namespace: one written for no one user, or with `user`
    one written for that user."""
    token = (
        mint_test_token(org=org.org, namespaces=["*"], roles=["writer"], read_user_id=user)
        if user
        else org.token
    )
    r = await org.client.post(
        "/v1/knowledge.add",
        json={"org": org.org, "namespace": namespace, "source_uri": uri, "content": content},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert r.status_code == 200 and r.json()["chunks_created"] >= 1, r.text[:400]


async def _walked(org: _Org, namespace: str, gap: str) -> dict[str, Any]:
    """Run one tick and return the questions its pass row holds for the namespace:
    the one question, by the keyed hash the row names it with."""
    assert (await worker.run_pass())["failed"] == 0
    (row,) = await org.passes(namespace)
    questions = row["metadata"]["questions"]
    assert list(questions["by_hash"]) == [curator_questions.question_hash(gap)]
    # The row holds counts, hashes and codes: no question, no gap id and no draft key.
    stored = str(row["metadata"])
    assert "refund" not in stored and gap not in stored
    assert curator_questions.draft_key(gap) not in stored
    return questions


def _written(ch_client: Any, org: _Org, namespace: str) -> tuple[int, int]:
    """How many memory rows the namespace holds, in any status, and how many
    candidates wait in its review queue."""
    scope = {"org": org.org, "ns": namespace}
    where = "WHERE org = {org:String} AND namespace = {ns:String}"
    memory = ch_client.query(f"SELECT count() FROM loom.memory {where}", parameters=scope)
    queued = ch_client.query(f"SELECT count() FROM loom.learnings_queue {where}", parameters=scope)
    return int(memory.result_rows[0][0]), int(queued.result_rows[0][0])


async def test_a_repeated_question_with_a_shared_document_is_draftable(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a question a shared document answers is not counted as `draftable`,
    when the count is not 1, or when the pass writes a fact for it."""
    # On a deployment without a model provider the pass drafts no answer, so the
    # question keeps the walk's code (the draft step: tests/integration/test_curator.py).
    monkeypatch.setattr(curator_gates, "no_model_error", lambda: "no provider is set")
    team = await org.namespace("assist")
    await _document(org, team, "kb://refunds.md", ANSWERS)
    gap = await _asked(org, team, monkeypatch)

    questions = await _walked(org, team, gap)
    assert questions["counts"] == {"draftable": 1}
    assert list(questions["by_hash"].values()) == ["draftable"]
    assert _written(ch_client, org, team) == (0, 0)
    stored = await curator_questions.memory_repo.get_by_key(
        curator_questions.memory_repo.Identity(org=org.org, namespace=team, agent=PASS_AGENT),
        curator_questions.draft_key(gap),
        scope=curator_questions.WHOLE_NAMESPACE,
        strong=True,
        include_tombstoned=True,
    )
    assert stored is None
    # `curator.status` serves the count with the code's title, and every prerequisite
    # of a draftable question as met.
    served = await org.call("curator.status", namespace=team, sections=["proposals"])
    assert served["last_pass"]["questions"] == [
        {"code": "draftable", "title": "A shared document could answer it", "count": 1}
    ]
    setup = {entry["code"]: entry for entry in served["setup"]}
    assert setup["shared_documents"] == {
        "code": "shared_documents",
        "title": "The namespace holds a document written for no one user",
        "needed_for": "drafts",
        "met": True,
        "changed_by": "namespace_admin",
    }
    # A mirrored source is no prerequisite, and this namespace has none: the answer
    # sends no note.
    assert "no_mirrored_source" not in setup
    assert (served["mirrored_source"], served["mirrored_source_note"]) == (False, "")


async def test_a_question_answered_only_by_a_users_own_document_has_no_evidence(
    org: _Org, mint_test_token: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a passage of a document written for one user counts as one of a
    shared document: the namespace's shared document says nothing on the question."""
    team = await org.namespace("assist")
    await _document(org, team, "kb://kitchen.md", OTHER)
    await _document(org, team, "kb://my-notes.md", ANSWERS, mint_test_token, user="alice")
    gap = await _asked(org, team, monkeypatch)

    questions = await _walked(org, team, gap)
    assert questions["counts"] == {"draftable": 0, "no_evidence": 1}
    served = await org.call("curator.status", namespace=team, sections=["proposals"])
    assert served["last_pass"]["questions"] == [
        {"code": "draftable", "title": "A shared document could answer it", "count": 0},
        {"code": "no_evidence", "title": "No shared document answers it", "count": 1},
    ]


async def test_a_question_with_a_definition_draft_is_left_to_it(
    org: _Org, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a question whose gap a definition draft claims is counted as
    `draftable`: two drafts would then answer one question."""
    from server.knowledge.api.models_gaps import KnowledgeGapsDraftInput
    from server.knowledge.app.gap_drafts import handle_gap_draft
    from server.llm import client
    from server.llm.fake import FakeLLMClient

    monkeypatch.setattr(client, "get_llm_client", FakeLLMClient)
    team = await org.namespace("assist")
    await _document(org, team, "kb://refunds.md", ANSWERS)
    gap = await _asked(org, team, monkeypatch)
    await handle_gap_draft(KnowledgeGapsDraftInput(org=org.org, namespace=team, gap_id=gap))
    assert await definition_drafts.already_claimed(org.org, team, "knowledge_gap", gap)

    questions = await _walked(org, team, gap)
    assert questions["counts"] == {"draftable": 0, "definition_draft_exists": 1}


async def test_a_question_whose_accepted_draft_left_only_its_fact_is_already_drafted(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the walk reads the gap's draft key under another identity than the
    one a promotion writes its fact under: with no candidate row, the fact is the one
    record of the accepted draft, and the question would be drafted a second time."""
    team = await org.namespace("assist")
    await _document(org, team, "kb://refunds.md", ANSWERS)
    gap = await _asked(org, team, monkeypatch)
    # The write a promotion sends for a draft of the gap, and no candidate row.
    draft = {
        "candidate_id": str(uuid.uuid4()),
        "memory_key": curator_questions.draft_key(gap),
        "proposed_value": json.dumps("Annual plans are refunded within thirty days."),
        "evidence": json.dumps({"kind": "document", "key": "kb://refunds.md"}),
    }
    write = curator_draft_review.fact(org.org, team, draft)
    assert (write.agent, write.user_id, write.session_id) == (PASS_AGENT, "-", "-")
    await org.call("memory.set", **write.model_dump(exclude_unset=True, exclude={"org"}))
    assert _written(ch_client, org, team) == (1, 0)

    questions = await _walked(org, team, gap)
    assert questions["counts"] == {"draftable": 0, "already_drafted": 1}


def _finding_counts_rows(ch_client: Any, org: _Org, namespace: str) -> int:
    """The rows `loom.namespace_finding_counts` holds of the namespace."""
    found = ch_client.query(
        "SELECT count() FROM loom.namespace_finding_counts"
        " WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org.org, "ns": namespace},
    )
    return int(found.result_rows[0][0])


async def test_an_erasure_opened_during_the_pass_stores_no_counts(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a pass an erasure reached keeps the finding counts it took: the
    reports ran before the erasure was read and may count what it deleted since, and
    the table's rows outlive the namespace."""
    from server.core.ch import get_client

    erased, kept = await org.namespace("findings"), await org.namespace("findings")
    count_sections = curator_status.count_sections
    opened: list[str] = []

    async def opening(o: str, namespace: str, sections: Any, limit: int) -> Any:
        # The erasure opens once the pass is under way, before its reports run.
        if (o, namespace) == (org.org, erased) and not opened:
            opened.append(namespace)
            erasure = {
                "id": uuid.uuid4(),
                "org": org.org,
                "scope_type": "namespace",
                "scope_value": erased,
                "requester": "test",
                "status": "in_progress",
                "failure_reason": "",
                "version": time.time_ns(),
            }
            await get_client().insert("loom.erasure_requests", [erasure])
        return await count_sections(o, namespace, sections, limit)

    monkeypatch.setattr(curator_status, "count_sections", opening)
    try:
        assert (await worker.run_pass())["failed"] == 0
        (row,) = await org.passes(erased)
    finally:
        # A recovery worker would otherwise run this saga.
        await get_client().execute(
            "DELETE FROM loom.erasure_requests WHERE org = {org:String}", {"org": org.org}
        )
    assert opened == [erased]
    assert (row["status"], row["metadata"]["outcome"]) == ("completed", "erasure")
    assert (row["metadata"]["counts"], row["metadata"]["findings_stored"]) == ({}, False)
    assert _finding_counts_rows(ch_client, org, erased) == 0
    # The counts were there to store: the other namespace's pass of the tick kept its own.
    (other,) = await org.passes(kept)
    assert (other["metadata"]["outcome"], other["metadata"]["findings_stored"]) == ("ok", True)
    assert _finding_counts_rows(ch_client, org, kept) == 1


async def test_a_restricted_namespace_that_is_not_served_stores_no_counts(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the reports of a pass read a restricted namespace on a deployment
    that does not serve restricted namespaces to its workers: the counts would be a
    read of it that no audit row records."""
    secret, plain = await org.namespace("findings"), await org.namespace("findings")
    # An operator's change to the directory row, written as a later version of it: no
    # op of this test's token classifies a namespace.
    ch_client.command(
        "INSERT INTO loom.namespaces SELECT * REPLACE ('restricted' AS classification,"
        " updated_at + 1 AS updated_at) FROM loom.namespaces FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org.org, "ns": secret},
    )

    def pass_rows(namespace: str) -> int:
        found = ch_client.query(
            "SELECT uniqExact(run_id) FROM loom.agent_runs WHERE org = {org:String}"
            " AND namespace = {ns:String} AND agent = {agent:String}",
            parameters={"org": org.org, "ns": namespace, "agent": PASS_AGENT},
        )
        return int(found.result_rows[0][0])

    monkeypatch.setattr(settings, "restricted_serve", False)
    assert (await worker.run_pass())["failed"] == 0
    assert (pass_rows(secret), _finding_counts_rows(ch_client, org, secret)) == (0, 0)
    # The tick ran in this org: the namespace beside it has its pass and its counts.
    assert (pass_rows(plain), _finding_counts_rows(ch_client, org, plain)) == (1, 1)

    # Served, the namespace is read by a pass like any other, after its access row.
    monkeypatch.setattr(settings, "restricted_serve", True)
    assert (await worker.run_pass())["failed"] == 0
    assert (pass_rows(secret), _finding_counts_rows(ch_client, org, secret)) == (1, 1)


# --- an open missing-knowledge report as a question ---

# Twelve reports, each with the one document of its namespace and the answer a model
# gives when shown both: six the document answers and six it does not.
CASES: list[dict[str, Any]] = json.loads(
    (
        Path(__file__).resolve().parents[1] / "fixtures" / "curator" / "missing_reports.json"
    ).read_text()
)["cases"]
NO_ANSWER = json.dumps({"answer": "none", "value": "", "quotes": []})
_DRAFTS = (
    "SELECT toString(candidate_id), status, source_kind, source_resource_id, agent, "
    "memory_key, proposed_value, rationale, evidence "
    "FROM loom.learnings_queue FINAL WHERE org = {org:String} AND namespace = {ns:String} "
    "ORDER BY candidate_id"
)


class _ByReport(_Model):
    """A model that answers a draft call by the report its prompt shows: `answers` maps a
    report's text to the answer, and a call that shows none of them is answered that the
    passages state no answer."""

    def __init__(self, answers: dict[str, str]) -> None:
        super().__init__(NO_ANSWER)
        self.answers = answers

    async def complete(self, system: str, user: str, **kw: Any) -> Any:
        self.prompts.append(user)
        for problem, answer in self.answers.items():
            if problem in user:
                return SimpleNamespace(text=answer)
        return SimpleNamespace(text=self.answer)

    def asked(self, problem: str) -> int:
        """How many calls showed the report's text."""
        return sum(problem in prompt for prompt in self.prompts)


def _drafting(monkeypatch: pytest.MonkeyPatch, model: _Model) -> None:
    """The pass asks `model` for its opinions and its drafts, on a deployment that
    records no knowledge gap and keeps no query text: a report is the one source of a
    question."""
    _asks(monkeypatch, model)
    monkeypatch.setattr(curator_drafts.llm_client, "get_llm_client", lambda: model)
    monkeypatch.setattr(settings, "knowledge_gaps_enabled", False)
    monkeypatch.setattr(settings, "langfuse_capture_io_level", "off")


def _scripted(case: dict[str, Any]) -> str:
    return json.dumps(case["scripted"])


async def _report(org: _Org, namespace: str, problem: str, token: str = "") -> str:
    """File a missing-knowledge report in the namespace over HTTP, as the org's admin
    or as the holder of `token`. Returns the report's id."""
    r = await past_rate_limit(
        lambda: org.client.post(
            "/v1/knowledge.reports.submit",
            json={"org": org.org, "namespace": namespace, "kind": "missing", "problem": problem},
            headers={"Authorization": f"Bearer {token or org.token}"},
        )
    )
    assert r.status_code == 200 and r.json()["state"] == "open", r.text[:400]
    return str(r.json()["report_id"])


async def _reported(org: _Org, case: dict[str, Any]) -> tuple[str, str]:
    """A namespace in `assist` that holds the case's document and its report. Returns
    the namespace and the report's id."""
    team = await org.namespace("assist")
    document = case["document"]
    r = await org.client.post(
        "/v1/knowledge.add",
        json={"org": org.org, "namespace": team, **document},
        headers={"Authorization": f"Bearer {org.token}"},
    )
    assert r.status_code == 200 and r.json()["chunks_created"] >= 1, r.text[:400]
    return team, await _report(org, team, case["problem"])


def _report_drafts(ch_client: Any, org: _Org, namespace: str) -> list[tuple[Any, ...]]:
    scope = {"org": org.org, "ns": namespace}
    return [tuple(r) for r in ch_client.query(_DRAFTS, parameters=scope).result_rows]


# `_DRAFTS` of the Postgres authority's queue.
_PG_DRAFTS = (
    "SELECT candidate_id::text, status, source_kind, source_resource_id, agent, memory_key, "
    "proposed_value, rationale, evidence FROM loom.learning_candidates "
    "WHERE org = $1 AND namespace = $2 ORDER BY candidate_id"
)


async def _held_drafts(ch_client: Any, org: _Org, namespace: str) -> list[tuple[Any, ...]]:
    """`_report_drafts` of the queue the storage authority keeps."""
    if pg.enabled():
        return [tuple(r) for r in await pg.fetch(_PG_DRAFTS, org.org, namespace)]
    return _report_drafts(ch_client, org, namespace)


def _draft_id(org: _Org, namespace: str, report: str) -> str:
    """The id of the one candidate a report's draft is stored under."""
    return curator_drafts.candidate_id(
        org.org, namespace, CURATOR_DRAFT_KIND, codes.report_source(report)
    )


async def _next_pass(org: _Org, namespace: str) -> dict[str, Any]:
    """Run the namespace's next `assist` pass, a second later than its newest, as the
    tick of a later cadence would. Returns the questions its row holds."""
    newest = (await org.passes(namespace))[-1]
    started_s = pass_started_s(newest["run_id"]) + 1
    await worker._recorded_pass(org.org, namespace, "assist", started_s, True)
    row = (await org.passes(namespace))[-1]
    assert row["run_id"] == pass_run_id(started_s)
    return dict(row["metadata"]["questions"])


async def test_a_missing_report_a_shared_document_answers_gets_a_private_draft(
    org: _Org, ch_client: Any, mint_test_token: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an open missing-knowledge report gets no draft in a namespace that
    records no gap, when the candidate does not name the report and cite the document,
    when a column of it or the pass row holds a word of the report or its id, or when a
    viewer of the namespace is served the draft."""
    case = CASES[0]
    model = _ByReport({case["problem"]: _scripted(case)})
    _drafting(monkeypatch, model)
    team, report = await _reported(org, case)

    assert (await worker.run_pass())["failed"] == 0

    (row,) = _report_drafts(ch_client, org, team)
    cid, status, kind, source, agent, key, value, rationale, evidence = row
    assert cid == _draft_id(org, team, report)
    assert (status, kind, agent) == ("pending", CURATOR_DRAFT_KIND, PASS_AGENT)
    assert source == f"report:{report}"
    assert key == curator_questions.report_draft_key(report) and key.startswith("curator/report/")
    assert json.loads(value) == case["scripted"]["value"]
    assert rationale == "Drafted from a shared document; requires admin review."
    pointer = json.loads(evidence)
    assert (pointer["kind"], pointer["key"]) == ("document", case["document"]["source_uri"])
    assert pointer["namespace"] == team and len(pointer["recheck"]) == 1
    # The reporter's words stay in the report: no column of the candidate holds them.
    stored = " ".join(str(column) for column in row)
    assert case["problem"] not in stored and "Nothing says" not in stored
    # One call, which was shown the report's text and the document's passage.
    assert model.asked(case["problem"]) == 1
    (prompt,) = [p for p in model.prompts if case["problem"] in p]
    assert case["scripted"]["quotes"][0]["text"] in prompt

    (passed,) = await org.passes(team)
    questions = passed["metadata"]["questions"]
    question = curator_questions.report_question_hash(report)
    assert questions["counts"] == {"draftable": 0, "drafted": 1}
    assert questions["by_hash"] == {question: "drafted"}
    # The row every viewer reads names no report, question, document or draft key.
    row_text = json.dumps(passed["metadata"])
    for private in (report, "report:", "refund", key, case["document"]["source_uri"]):
        assert private not in row_text

    # An administrator's status names the report beside the draft, and says that only a
    # draft from a repeated question needs gap recording.
    served = await org.call("curator.status", namespace=team, sections=["drafts"])
    (draft,) = served["drafts"]["items"]
    assert (draft["candidate_id"], draft["report_id"]) == (cid, report)
    assert (draft["memory_key"], draft["question"]) == (key, None)
    setup = {entry["code"]: entry for entry in served["setup"]}
    assert setup["gaps_on"]["needed_for"] == "repeated_questions"
    assert setup["capture_on"]["needed_for"] == "repeated_questions"
    listed = await org.call("learnings.list", namespace=team)
    (entry,) = [r for r in listed["rows"] if r["source_kind"] == CURATOR_DRAFT_KIND]
    assert (entry["candidate_id"], entry["source_resource_id"]) == (cid, f"report:{report}")
    # A viewer finds it nowhere: it is no fact, and the queue hides it from them.
    vik = mint_test_token(
        org=org.org, namespaces=[team], roles=["viewer"], subject="vik", is_service_account=False
    )
    headers = {"Authorization": f"Bearer {vik}"}
    hidden = await org.client.post(
        "/v1/learnings.list", json={"org": org.org, "namespace": team}, headers=headers
    )
    assert hidden.status_code == 200 and hidden.json()["rows"] == [], hidden.text[:400]
    found = await org.client.post(
        "/v1/memory.search",
        json={"org": org.org, "namespace": team, "query": case["problem"], "agent": "*"},
        headers=headers,
    )
    assert found.status_code == 200 and found.json()["results"] == [], found.text[:400]


async def test_a_missing_report_no_shared_document_answers_gets_no_draft(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a report gets a draft in a namespace whose one shared document is
    about something else, or in a namespace with no document at all, or when the pass
    row does not say why."""
    case = CASES[6]
    model = _ByReport({})
    _drafting(monkeypatch, model)
    team, report = await _reported(org, case)
    bare = await org.namespace("assist")
    unread = await _report(org, bare, case["problem"])

    assert (await worker.run_pass())["failed"] == 0

    assert _report_drafts(ch_client, org, team) == []
    assert _report_drafts(ch_client, org, bare) == []
    (passed,) = await org.passes(team)
    decided = passed["metadata"]["questions"]["by_hash"]
    assert list(decided) == [curator_questions.report_question_hash(report)]
    # No passage of the document is near the report: no call was made for it.
    assert list(decided.values()) == ["no_evidence"] and model.asked(case["problem"]) == 0
    # Without a shared document no search is made either.
    (other,) = await org.passes(bare)
    assert other["metadata"]["questions"]["by_hash"] == {
        curator_questions.report_question_hash(unread): "no_evidence"
    }


async def test_the_missing_report_cases_pass_with_the_scripted_model(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a report its document answers gets no draft, or another draft than
    the one the model wrote from that document, or when a report no document answers
    gets a draft: twelve namespaces, one tick."""
    assert [c["expect"] for c in CASES] == ["drafted"] * 6 + ["no_draft"] * 6
    assert all(c["answerable"] == (c["expect"] == "drafted") for c in CASES)
    model = _ByReport({case["problem"]: _scripted(case) for case in CASES})
    _drafting(monkeypatch, model)
    filed = [await _reported(org, case) for case in CASES]

    assert (await worker.run_pass())["failed"] == 0

    for case, (team, report) in zip(CASES, filed, strict=True):
        drafts = _report_drafts(ch_client, org, team)
        (passed,) = await org.passes(team)
        (code,) = passed["metadata"]["questions"]["by_hash"].values()
        if case["expect"] == "no_draft":
            assert drafts == [] and code in ("no_evidence", "answer_none"), (case["name"], code)
            continue
        assert code == "drafted", (case["name"], code)
        (row,) = drafts
        assert (row[0], row[1], row[3]) == (
            _draft_id(org, team, report),
            "pending",
            f"report:{report}",
        ), case["name"]
        assert json.loads(row[6]) == case["scripted"]["value"], case["name"]
        assert json.loads(row[8])["key"] == case["document"]["source_uri"], case["name"]
        assert model.asked(case["problem"]) == 1, case["name"]


async def test_a_pass_stopped_after_the_model_call_drafts_the_report_once(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tick is cancelled after the model answered and the candidate was stored, before
    the pass row says so, as the supervisor stops a worker. Fails when the next pass
    asks the model again or stores a second candidate: it finds the one the stopped
    pass left, by the id a report's draft always has."""
    case = CASES[1]
    model = _ByReport({case["problem"]: _scripted(case)})
    _drafting(monkeypatch, model)
    team, report = await _reported(org, case)
    stored = asyncio.Event()
    write = curator_drafts.write

    async def stopped_after(row: dict[str, Any], began: float) -> str:
        answer = await write(row, began)
        if row["namespace"] == team:
            stored.set()
            await asyncio.Event().wait()
        return answer

    monkeypatch.setattr(curator_drafts, "write", stopped_after)
    tick = asyncio.create_task(worker.run_pass())
    await asyncio.wait_for(stored.wait(), timeout=60)
    tick.cancel()
    with pytest.raises(asyncio.CancelledError):
        await tick
    monkeypatch.setattr(curator_drafts, "write", write)

    # The stopped pass left its row open, with no word of what it decided.
    (left,) = await org.passes(team)
    assert left["status"] == "active" and not left["metadata"].get("questions")
    ((cid, status, *_),) = _report_drafts(ch_client, org, team)
    assert (cid, status) == (_draft_id(org, team, report), "pending")

    questions = await _next_pass(org, team)
    assert questions["by_hash"] == {
        curator_questions.report_question_hash(report): "already_drafted"
    }
    assert model.asked(case["problem"]) == 1
    assert [(r[0], r[1]) for r in _report_drafts(ch_client, org, team)] == [(cid, "pending")]


async def test_two_passes_at_once_draft_a_report_once(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two passes of one namespace run at once, as two replicas whose lease did not
    hold them apart. Fails when they leave two candidates for one report, or when
    neither says it drafted it."""
    case = CASES[2]
    model = _ByReport({case["problem"]: _scripted(case)})
    _drafting(monkeypatch, model)
    team, report = await _reported(org, case)
    started_s = int(time.time())

    await asyncio.gather(
        worker._recorded_pass(org.org, team, "assist", started_s, True),
        worker._recorded_pass(org.org, team, "assist", started_s + 1, True),
    )

    ((cid, status, *_),) = _report_drafts(ch_client, org, team)
    assert (cid, status) == (_draft_id(org, team, report), "pending")
    first, second = await org.passes(team)
    question = curator_questions.report_question_hash(report)
    codes_of = sorted(row["metadata"]["questions"]["by_hash"][question] for row in (first, second))
    assert codes_of == ["already_drafted", "drafted"]
    assert 1 <= model.asked(case["problem"]) <= 2


async def test_fifty_missing_reports_cost_the_pass_its_call_limit(
    org: _Org, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fifty open reports that one document is near. Fails when a pass decides more than
    ten of them or makes more draft calls than its limit, when a second pass of the
    same day reads other reports, or when it asks again about a report it decided on
    the same passages."""
    case = CASES[0]
    model = _ByReport({})
    _drafting(monkeypatch, model)
    team, _ = await _reported(org, case)
    problems = [f"{case['problem']} Asked a {n}th time." for n in range(49)]
    for problem in problems:
        await _report(org, team, problem)
    day = datetime.now(UTC).date()
    monkeypatch.setattr(
        worker.curator_questions, "walk", functools.partial(curator_questions.walk, day=day)
    )

    def calls() -> int:
        return model.asked(case["problem"])

    assert (await worker.run_pass())["failed"] == 0
    (passed,) = await org.passes(team)
    first = passed["metadata"]["questions"]
    assert len(first["by_hash"]) == codes.REPORT_QUESTIONS_A_PASS
    assert first["counts"] == {"draftable": 5, "answer_none": codes.DRAFT_CALLS_A_PASS}
    assert calls() == codes.DRAFT_CALLS_A_PASS

    # The same day's window holds the same ten: the five the model answered are not
    # asked again on the passages it read, and the other five are.
    second = await _next_pass(org, team)
    assert list(second["by_hash"]) == list(first["by_hash"])
    assert second["counts"] == {"draftable": 0, "unchanged": 5, "answer_none": 5}
    assert calls() == 2 * codes.DRAFT_CALLS_A_PASS
    third = await _next_pass(org, team)
    assert third["counts"] == {"draftable": 0, "unchanged": 10}
    assert calls() == 2 * codes.DRAFT_CALLS_A_PASS
    # No call showed one report twice, and no draft was stored.
    shown = [p for p in model.prompts if case["problem"] in p]
    assert len(set(shown)) == len(shown) == 10
    assert _report_drafts(ch_client, org, team) == []


async def test_accepting_a_report_s_draft_then_resolving_closes_the_report(
    org: _Org, mint_test_token: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A person accepts the draft of a report, then resolves the report with the fact,
    as the review's answer says. Fails when the acceptance alone closes the report or
    names another one, when the reference the list serves for the draft (its key and
    agent) is refused, or when the resolved report does not hold that reference with
    the fact's revision."""
    case = CASES[3]
    model = _ByReport({case["problem"]: _scripted(case)})
    _drafting(monkeypatch, model)
    team, report = await _reported(org, case)
    assert (await worker.run_pass())["failed"] == 0

    alice = mint_test_token(
        org=org.org, namespaces=[team], roles=["admin"], subject="alice", is_service_account=False
    )

    async def as_alice(op: str, **body: Any) -> dict[str, Any]:
        r = await org.client.post(
            f"/v1/{op}",
            json={"org": org.org, "namespace": team, **body},
            headers={"Authorization": f"Bearer {alice}"},
        )
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return dict(r.json())

    (draft,) = (await as_alice("learnings.list"))["rows"]
    assert draft["source_resource_id"] == f"report:{report}"
    assert (draft["memory_key"], draft["agent"]) == (
        curator_questions.report_draft_key(report),
        PASS_AGENT,
    )
    reviewed = await as_alice(
        "learnings.review",
        candidate_id=draft["candidate_id"],
        decision="promote",
        approved_sha256=draft["content_sha256"],
    )
    assert (reviewed["new_status"], reviewed["report_id"]) == ("promoted", report)
    # The acceptance wrote the fact and left the report as it was.
    fact = await org.call(
        "memory.get", namespace=team, agent=draft["agent"], memory_key=draft["memory_key"]
    )
    assert fact["value"] == case["scripted"]["value"]
    read = (await as_alice("knowledge.reports.get", report_id=report))["report"]
    assert (read["state"], read["resolution_kind"]) == ("open", "")

    # The second call, with the reference the list served and no revision.
    resolved = await as_alice(
        "knowledge.reports.update",
        report_id=reviewed["report_id"],
        action="resolve",
        resolution_kind="memory",
        resolution_key=draft["memory_key"],
        resolution_agent=draft["agent"],
        expected_version=read["version"],
    )
    assert resolved["state"] == "resolved"
    closed = (await as_alice("knowledge.reports.get", report_id=report))["report"]
    assert closed["state"] == "resolved"
    assert (closed["resolution_kind"], closed["resolution_key"], closed["resolution_agent"]) == (
        "memory",
        draft["memory_key"],
        PASS_AGENT,
    )
    assert closed["resolution_revision"] == fact["version_text"]
    # A repeat of the review names the report again and changes nothing of it.
    again = await as_alice(
        "learnings.review",
        candidate_id=draft["candidate_id"],
        decision="promote",
        approved_sha256=draft["content_sha256"],
    )
    assert (again["new_status"], again["report_id"]) == ("promoted", report)
    after = (await as_alice("knowledge.reports.get", report_id=report))["report"]
    assert (after["state"], after["version"]) == ("resolved", closed["version"])
