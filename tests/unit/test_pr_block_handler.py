"""`decision.pr_block`'s handler over stubbed reads: the repository, the runs, the
namespaces read, the record's writer, degraded parts, the length trim and the logs.
CH-free."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.code.app import history, run_links
from server.core.errors import NotFoundError
from server.memory.api.models_decision import DecisionRow
from server.memory.api.models_pr_block import DecisionPrBlockInput, DecisionPrBlockOutput
from server.memory.app import decision as decision_app
from server.memory.app import pr_block as app
from server.memory.app.decision import AtKey
from server.memory.domain import pr_block as pb
from server.memory.domain.pr_block_select import KeyRowFacts
from server.memory.store import records
from server.memory.store.records import DecisionRecord
from server.tasks.app import branch_runs, linked_runs, repo_ref
from server.tasks.app.branch_runs import BranchRun
from server.tasks.domain.repo_ref import NO_REPO, RepoRef

RID = "0123456789"
NS = "coding"
T0 = datetime(2026, 3, 2, 9, 0)
TEAM = ("claude", "-", "-")


def _key(n: int) -> str:
    return f"decision:{n:016x}"


@dataclass
class World:
    """What every stubbed read answers, and the calls they took."""

    ref: RepoRef = field(default_factory=lambda: RepoRef(RID, ""))
    readable: Any = None
    links: list[dict[str, Any]] = field(default_factory=list)  # run_links.for_prs rows
    linked: list[tuple[str, str]] = field(default_factory=list)  # (ns, run) views
    branch: list[BranchRun] = field(default_factory=list)
    keys: dict[str, list[tuple[str, str]]] = field(default_factory=dict)  # ns -> (run, key)
    at: dict[str, dict[str, AtKey]] = field(default_factory=dict)  # ns -> key -> AtKey
    facts: dict[str, list[KeyRowFacts]] = field(default_factory=dict)  # ns -> rows
    failing: set[str] = field(default_factory=set)  # namespaces whose read raises
    readable_nss: set[str] | None = None  # None: every namespace is readable
    calls: dict[str, list[Any]] = field(default_factory=dict)

    def note(self, name: str, value: Any) -> None:
        self.calls.setdefault(name, []).append(value)

    def decide(
        self,
        n: int,
        *,
        ns: str = NS,
        run: str = "r1",
        minutes: int = 0,
        writer: tuple[str, str, str] = TEAM,
        outcome: str = "",
        **row: Any,
    ) -> str:
        key = _key(n)
        if run:
            self.keys.setdefault(ns, []).append((run, key))
        made = (T0 + timedelta(minutes=minutes)).isoformat()
        decided = DecisionRow(
            memory_key=key,
            namespace=ns,
            scenario=f"Scenario {n}",
            outcome=outcome or f"Outcome {n}",
            reasoning=f"Because {n}",
            made_at=made,
            run_id=run,
        )
        self.at.setdefault(ns, {})[key] = AtKey(decided, writer)
        agent, user, session = writer
        facts: dict[str, Any] = {
            "memory_key": key,
            "agent": agent,
            "user_id": user,
            "session_id": session,
            "tags": (),
            "sensitivity": "low",
            "files": (),
            "live": True,
        }
        self.facts.setdefault(ns, []).append(KeyRowFacts(**(facts | row)))
        return key


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    w = World()

    async def resolve(org: str, ref: str) -> RepoRef:
        w.note("resolve", ref)
        return w.ref

    async def readable_repository(org: str, *, repo: str, namespace: str) -> Any:
        return w.readable

    async def for_prs(org: str, repo_id: str, prs: list[int]) -> list[dict[str, Any]]:
        return w.links

    async def views_for_links(org: str, repo_id: str, links: Any, **_: Any) -> Any:
        w.note("views_for_links", list(links))
        views = [{"namespace": ns, "run_id": rid, "presence_only": False} for ns, rid in w.linked]
        return linked_runs.LinkedViews({7: views}, 0, ())

    async def runs_on_branch(org: str, names: Any, *, repo_id: str, branch: str) -> Any:
        w.note("runs_on_branch", (list(names), branch))
        return w.branch

    async def readable_subset(org: str, namespace: str, names: list[str]) -> list[str]:
        out = list(dict.fromkeys([namespace, *names]))
        return [n for n in out if w.readable_nss is None or n in w.readable_nss]

    async def prs_of_runs(org: str, repo_id: str, pairs: Any) -> dict[Any, Any]:
        return {}

    async def merged_prs_files(org: str, ns: str, prs: Any) -> dict[int, list[str]]:
        w.note("merged_prs_files", list(prs))
        return {}

    async def keys_for_runs(org: str, ns: str, run_ids: Any, **_: Any) -> list[tuple[str, str]]:
        if ns in w.failing:
            raise RuntimeError("timeout")
        return [p for p in w.keys.get(ns, []) if p[0] in run_ids]

    async def departed(org: str, ns: str, run_ids: Any, **_: Any) -> list[tuple[str, str]]:
        return []

    async def key_row_facts(org: str, ns: str, keys: Any, *, scope: Any) -> list[KeyRowFacts]:
        w.note("key_row_facts", (ns, scope))
        return [f for f in w.facts.get(ns, []) if f.memory_key in keys]

    async def decisions_at_keys(org: str, ns: str, keys: Any) -> dict[str, AtKey]:
        return {k: a for k, a in w.at.get(ns, {}).items() if k in keys}

    async def key_states(org: str, ns: str, keys: Any, **_: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(repo_ref, "resolve", resolve)
    monkeypatch.setattr(app, "readable_repository", readable_repository)
    monkeypatch.setattr(app, "registry_unread", lambda: False)
    monkeypatch.setattr(app, "readable_subset", readable_subset)
    monkeypatch.setattr(app, "decisions_at_keys", decisions_at_keys)
    monkeypatch.setattr(app, "key_states", key_states)
    monkeypatch.setattr(run_links, "for_prs", for_prs)
    monkeypatch.setattr(run_links, "prs_of_runs", prs_of_runs)
    monkeypatch.setattr(linked_runs, "views_for_links", views_for_links)
    monkeypatch.setattr(branch_runs, "runs_on_branch", runs_on_branch)
    monkeypatch.setattr(history, "merged_prs_files", merged_prs_files)
    monkeypatch.setattr(records, "decision_keys_for_runs", keys_for_runs)
    monkeypatch.setattr(records, "departed_decision_keys_for_runs", departed)
    monkeypatch.setattr(records, "key_row_facts", key_row_facts)
    return w


def _call(**over: Any) -> DecisionPrBlockOutput:
    args: dict[str, Any] = {"org": "o", "namespace": NS, "repo": "github.com/acme/shop"}
    return asyncio.run(app.handle_decision_pr_block(DecisionPrBlockInput(**(args | over))))


def test_unresolvable_repo_is_404(world: World) -> None:
    world.ref = NO_REPO
    with pytest.raises(NotFoundError):
        _call(repo="me/shop")


def test_unreadable_repo_is_served_as_unindexed(world: World) -> None:
    world.links = [
        {"pr_number": 7, "namespace": NS, "run_id": "r1", "link_source": "explicit"},
        {"pr_number": 7, "namespace": NS, "run_id": "r2", "link_source": "trailer"},
    ]
    world.linked = [(NS, "r1")]
    world.decide(1)
    out = _call(pr_number=7)
    (links,) = world.calls["views_for_links"]
    assert [link["run_id"] for link in links] == ["r1"]  # explicit links only
    assert "merged_prs_files" not in world.calls
    assert out.runs == ["r1"] and out.runs_from == ["linked"]
    assert [d.key for d in out.decisions] == [_key(1)] and out.forge == "github"


def test_reserved_run_id_is_ignored(world: World) -> None:
    out = _call(run_id="mcp-" + "a" * 40)
    assert out.ignored_args == ["run_id"] and out.runs == []


def test_branch_fallback_ignores_block_runs(world: World) -> None:
    body = "Intro.\n\n" + pb.render_empty(["r9"]).text + "\n"
    world.branch = [BranchRun(NS, "r1", T0)]
    out = _call(body=body, branch="feat/x")
    assert world.calls["runs_on_branch"] == [([NS], "feat/x")]
    assert out.runs == ["r1", "r9"] and out.runs_from == ["branch", "block"]


def test_offer_hash_equals_bodyless_hash(world: World) -> None:
    world.decide(1, run="r1")
    world.decide(2, run="r1", minutes=5)
    bodyless = _call(run_id="r1")
    applied = _call(run_id="r1", body="Intro.\n")
    assert bodyless.hash and applied.offer_hash == bodyless.hash == bodyless.offer_hash
    resent = _call(run_id="r1", body=applied.body)
    assert resent.changed is False and resent.offer_hash == bodyless.hash


def test_offer_hash_ignores_branch_runs(world: World) -> None:
    world.branch = [BranchRun(NS, "r1", T0)]
    world.decide(1, run="r1")
    for body in (None, "Intro.\n"):
        out = _call(branch="feat/x", body=body)
        assert out.offer_hash == "" and [d.key for d in out.decisions] == [_key(1)]
    assert _call().offer_hash == ""


def test_key_row_facts_gets_the_request_scope(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    scope = object()
    monkeypatch.setattr(app, "request_scope", lambda: scope)
    world.decide(1, ns=NS)
    world.decide(2, ns="team")
    _call(run_id="r1", namespaces=["team"])
    assert {ns for ns, _ in world.calls["key_row_facts"]} == {NS, "team"}
    assert all(seen is scope for _, seen in world.calls["key_row_facts"])


def test_the_served_records_writer_comes_with_the_record(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """D's one active record was written by B's user-scoped row: the team row A holds at
    the same key does not clear B's text, and the writer comes with the record read."""
    monkeypatch.setattr(app, "decisions_at_keys", decision_app.decisions_at_keys)
    key = _key(1)
    world.keys[NS] = [("r1", key)]
    world.facts[NS] = [
        KeyRowFacts(key, "a", "-", "-", (), "low", (), True),
        KeyRowFacts(key, "b", "bob", "-", (), "low", (), True),
    ]

    async def active(org: str, ns: str, keys: Any, **_: Any) -> list[DecisionRecord]:
        record = '{"scenario": "S", "outcome": "B text", "reasoning": "R", "run_id": "r1"}'
        return [DecisionRecord(key, record, T0, False, "rec-1", ("b", "bob", "-"))]

    async def never(*_: Any, **__: Any) -> Any:
        raise AssertionError("read the writer again")

    monkeypatch.setattr(decision_app, "active_decision_records", active)
    monkeypatch.setattr(decision_app, "decision_record_versions", never)
    monkeypatch.setattr(decision_app, "decisions_for_runs", never)
    monkeypatch.setattr("server.memory.app.decision_trust.trust_fields", never)
    out = _call(run_id="r1")
    assert out.withheld.private == 1 and out.decisions == [] and "B text" not in out.block
    assert [k.key for k in out.withheld.private_keys] == [key]


def test_namespace_failure_keeps_sent_entries(world: World) -> None:
    k1 = world.decide(1, ns="team")
    sent = _call(run_id="r1", namespaces=["team"], body="Intro.\n")
    assert [d.key for d in sent.decisions] == [k1] and sent.body is not None
    world.failing = {"team"}
    world.decide(2, ns=NS)
    out = _call(run_id="r1", namespaces=["team"], body=sent.body)
    assert out.degraded == ["decisions_unread:1"]
    (fold,) = (e.raw for e in pb.find_block(sent.body).entries)  # type: ignore[union-attr]
    assert fold in out.block and _key(2) in out.block


def test_length_trim_drops_new_entries_then_refuses(world: World) -> None:
    for n in range(1, 4):
        world.decide(n, minutes=n)
    full = len(_call(run_id="r1").block)
    body = "x" * (pb.MAX_BODY_CHARS - full - 2)  # one character too many with all three
    out = _call(run_id="r1", body=body)
    assert out.degraded == [] and out.changed and out.more == 1
    assert len(out.body or "") <= pb.MAX_BODY_CHARS
    assert [d.key for d in out.decisions] == [_key(2), _key(3)]  # the oldest dropped
    # The shown decisions grow: with the new one dropped, the sent ones still do not fit.
    for n in (2, 3):
        world.at[NS][_key(n)].row.outcome = f"Outcome {n} " + "longer " * 40
    refused = _call(run_id="r1", body=out.body)
    assert refused.degraded == ["body_too_long"] and refused.body == out.body
    assert not refused.changed and refused.body_chars == len(body) + 3


def test_broken_markers(world: World) -> None:
    world.decide(1)
    body = "Intro.\n<!-- loom:decisions-start v1 keys= sha256=000000000000 -->\nno end\n"
    out = _call(run_id="r1", body=body)
    assert out.degraded == ["block_markers_broken"] and out.body == body and not out.changed


def test_logs_hold_no_body_text(world: World, caplog: pytest.LogCaptureFixture) -> None:
    world.decide(1)
    with caplog.at_level(logging.DEBUG):
        _call(run_id="r1", body="Zanzibar quokka migration notes.\n")
    assert caplog.records and not any(
        w in caplog.text for w in ("Zanzibar", "quokka", "Outcome 1", "Scenario 1")
    )


def test_merged_lists_at_the_read_cap_are_partial(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def stored(org: str, ns: str, prs: Any) -> dict[int, list[str]]:
        return {8: [f"a/{i}" for i in range(599)], 9: [f"b/{i}" for i in range(600)]}

    monkeypatch.setattr(history, "merged_prs_files", stored)
    run_prs = {"r1": [(8, T0), (9, T0)]}
    degraded: list[str] = []
    inp = DecisionPrBlockInput(org="o", namespace=NS, pr_number=7, pr_files=["c/x"])
    paths, complete = asyncio.run(app._pr_paths("o", "code-acme", inp, run_prs, degraded))
    assert set(paths) == {7, 8, 9} and complete == {7, 8}
    partial = inp.model_copy(update={"pr_files_complete": False})
    _, complete = asyncio.run(app._pr_paths("o", "code-acme", partial, run_prs, degraded))
    assert complete == {8} and degraded == []
