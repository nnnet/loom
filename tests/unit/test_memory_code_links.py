"""The code link pass's decisions without a store: which memories search hides, which
the `revise` policy re-checks or leaves due, how long a pending name is retried, which
stored memory a search hit is, and the worker row and table it runs on."""

from __future__ import annotations

import contextlib
import errno
import json
import logging
import re
import struct
import subprocess
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app import anchor_follow, anchor_reads
from server.code.domain import anchor_rows
from server.code.domain.anchor import NO_BASELINE, Definition, Shape
from server.code.domain.declaration import edit_pattern, fingerprint_version
from server.erasure.store import steps_memory
from server.memory.app import (
    code_link_pass,
    code_link_policy,
    code_link_reads,
    code_link_recheck,
    code_link_rehash,
    code_links,
)
from server.memory.app.code_link_recheck import MEMORY_LINKS
from server.memory.domain import code_change
from server.settings import settings

# the policy's own texts and judge, which the `world` fixture stubs
_TEXTS, _JUDGE = code_link_policy._texts, code_link_policy._judge
# the mirror search and the read of a range's new and removed definitions, which autouse
# fixtures stub
_REAL_CONTAINING = anchor_reads.RepoReads.containing
_REAL_TURNOVER = anchor_reads.RepoReads.turnover
# the mirror's line search, which `_renaming_world` answers from its fake history
_REAL_GREP_LINES = code_links.code.grep_lines


@pytest.fixture(autouse=True)
def _no_remembered_anchors():
    anchor_follow._anchors.clear()  # tests reuse the commit names c0, c1, …
    yield
    anchor_follow._anchors.clear()


@pytest.fixture(autouse=True)
def _free_leases(monkeypatch):
    # no ClickHouse here: every repository lease is free
    @contextlib.asynccontextmanager
    async def lease(name, *, wait_s=None):
        yield

    monkeypatch.setattr(code_link_pass.repository_locks, "lease", lease)


@pytest.fixture(autouse=True)
def _mirror_is_on_this_host(monkeypatch):
    # the fakes' repositories have no mirror directory: a pass asks whether this host
    # has one before it links or rechecks, and a test of a host without it says so
    async def mirror_gap(org, namespace):
        return ""

    monkeypatch.setattr(code_links.code, "mirror_gap", mirror_gap)


@pytest.fixture(autouse=True)
def _mirror_holds_every_commit(monkeypatch):
    async def has(self, commit):
        return True

    monkeypatch.setattr(anchor_reads.RepoReads, "has", has)


@pytest.fixture(autouse=True)
def _mirror_names_nothing_else(monkeypatch):
    # the fakes' history lives in their index and file reads: a search of the mirror for
    # a lost name finds nothing more unless a test says so
    async def containing(self, base, head, literal, *, limit):
        return []

    monkeypatch.setattr(anchor_reads.RepoReads, "containing", containing)


@pytest.fixture(autouse=True)
def _ranges_rename_nothing_across_files(monkeypatch):
    # likewise: a lost name is looked for under another name only where a test says so.
    # Searched, with nothing brought in: a range not searched keeps an unresolved link
    async def turnover(self, base, head, *, limit):
        return anchor_reads.Turnover([], [], [])

    monkeypatch.setattr(anchor_reads.RepoReads, "turnover", turnover)


def _full(link: dict[str, Any]) -> dict[str, Any]:
    """A link row with every column: `link` over the table's defaults."""
    return code_links.store.LINK_COLS | {"fingerprint_version": fingerprint_version()} | link


def _row(mid: str, **kw: Any) -> dict[str, Any]:
    base = {
        "mid": mid,
        "org": "o",
        "namespace": kw.pop("namespace", "agent-a"),
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": mid,
        "status": "active",
        "tombstoned_at": None,
        "tags": [],
        "files": [],
        "value": "claim",
        "pinned": 0,
        "lock_mode": "",
        "lock_until": None,
        "verified_by": "",
        "verified_sha256": "",
        "sha": "s",
    }
    return base | kw


def _inputs(row: dict[str, Any]) -> str:
    return code_link_reads.inputs_hash(row["sha"], row["files"], "code-a", row["user_id"])


@pytest.fixture
def world(monkeypatch):
    rows: dict[str, dict[str, Any]] = {}
    states: dict[str, list[str]] = {}
    stale: set[str] = set()
    policy: dict[str, str] = {}
    judged: list[str] = []
    cleared: list[dict[str, Any]] = []

    async def policy_due(org, cns, version, *, limit):
        return list(states)

    async def for_memories(org, ids):
        return [
            _full(
                {
                    "memory_id": m,
                    "code_namespace": "code-a",
                    "state": s,
                    "path": "a.py",
                    "qualified_name": f"a.f{i}",
                    "policy_due": 1,
                    "complete": 1,
                    "inputs_hash": "old" if m in stale else _inputs(rows[m]),
                    "version": 1,
                }
            )
            for m in ids
            for i, s in enumerate(states.get(m, []))
        ]

    async def memory_heads(org, ids):
        return [rows[m] for m in ids if m in rows]

    async def policies(org, nss):
        return {ns: policy[ns] for ns in nss if ns in policy}

    async def insert(out):
        cleared.extend(out)

    async def judge(claim, link, texts, head, budget, *, writer=""):
        budget.judgements -= 1  # the judge was asked
        judged.append(str(link["memory_id"]))
        return {**link, "suggestion": "the fix"}

    monkeypatch.setattr(code_links.store, "policy_due", policy_due)
    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links.store, "memory_heads", memory_heads)
    monkeypatch.setattr(code_links.store, "code_change_policies", policies)
    monkeypatch.setattr(code_links.store, "insert", insert)
    monkeypatch.setattr(code_link_reads, "code_namespace_for", lambda org, ns, tags: "code-a")

    async def checked_head(org, cns):
        return "c2"

    async def texts(files, claim, link, head):
        return code_link_policy._Texts("old", "new", Definition("a.py", "a.f", "f"))

    monkeypatch.setattr(code_link_policy, "_judge", judge)
    monkeypatch.setattr(code_link_policy, "_texts", texts)
    monkeypatch.setattr(code_links.code, "checked_head", checked_head)
    return SimpleNamespace(
        rows=rows, states=states, stale=stale, policy=policy, judged=judged, cleared=cleared
    )


async def _apply(budget: int = 5) -> code_link_pass.PassResult:
    result = code_link_pass.PassResult()
    files = code_link_pass.repo_reads("o", "code-a")
    await code_link_policy.apply_policies(
        "o", "code-a", "c2", files, code_link_pass.Budget(budget), result
    )
    return result


def _cleared(world) -> list[str]:
    return sorted({r["memory_id"] for r in world.cleared if r["policy_due"] == 0})


def _stub_reads(monkeypatch, read) -> None:
    """Route the store's link reads by path, code namespace and commit to `read`, a
    fake taking them as keywords."""

    async def for_paths(org, cns, paths, **kw):
        return await read(org, cns, paths=paths, **kw)

    async def in_code_namespace(org, cns):
        return await read(org, [cns])

    async def for_commits(org, cns, commits):
        return await read(org, cns, checked_commits=commits)

    for fn in (for_paths, in_code_namespace, for_commits):
        monkeypatch.setattr(code_links.store, fn.__name__, fn)


async def _none_lost(org, cns, *, days):
    return []


@pytest.mark.asyncio
async def test_only_revise_judges_and_every_other_policy_just_clears_the_mark(world) -> None:
    world.rows.update(
        gone=_row("gone"),
        flagged=_row("flagged", namespace="agent-f"),
        edited=_row("edited"),
        older=_row("older"),
        deleted=_row("deleted", tombstoned_at="2026-01-01"),
    )
    world.states.update(
        gone=["missing"], flagged=["changed"], edited=["changed"], older=["changed"]
    )
    world.states["deleted"] = ["changed"]
    world.stale.add("older")  # links made for an older value: relinking comes first
    world.policy["agent-f"] = code_change.FLAG
    await _apply()
    assert world.judged == []  # Loom writes no memory: the default only marks links
    assert _cleared(world) == ["edited", "flagged", "gone"]
    # `older`'s links were made for an earlier value, and `deleted`'s memory is gone:
    # dropped, not left due forever
    for mid in ("older", "deleted"):
        dropped = [r for r in world.cleared if r["memory_id"] == mid]
        assert dropped and all(r["tombstoned_at"] is not None for r in dropped)


@pytest.mark.asyncio
async def test_links_of_a_head_committed_and_not_yet_published_wait_for_it(
    world, monkeypatch
) -> None:
    """Under the Postgres authority a revision of the link pass's own is linked once it
    is committed, before ClickHouse holds its row. A pass in that window reads the old
    head: the links are of the memory as it is and stay as written, `changed` and due.
    Dropped, the queue would make them again, and they would read `fresh`."""
    committed = _row("pending", sha="s2")
    reads = code_links.store.for_memories
    asked: list[str] = []

    async def for_memories(org, ids):
        ahead = {"inputs_hash": _inputs(committed)}
        return [a | (ahead if a["memory_id"] == "pending" else {}) for a in await reads(org, ids)]

    async def get_by_id(memory_id, **kw):
        asked.append(memory_id)
        head = {"memory_id": memory_id, "content_sha256": "s2", "tags": [], "files": []}
        return SimpleNamespace(namespace=kw["namespace"], user_id="-", **head)

    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_link_policy.pg, "enabled", lambda: True)
    monkeypatch.setattr("server.memory.store.get_by_id", get_by_id)
    world.rows.update(pending=_row("pending"), older=_row("older"), current=_row("current"))
    world.states.update(pending=["changed"], older=["changed"], current=["changed"])
    world.stale.add("older")  # links made for a text neither store holds any more
    world.policy["agent-a"] = code_change.REVISE
    await _apply()
    # the authority is read only for links of another text than ClickHouse's head
    assert asked == ["pending", "older"]
    assert [r for r in world.cleared if r["memory_id"] == "pending"] == []
    dropped = [r for r in world.cleared if r["memory_id"] == "older"]
    assert dropped and all(r["tombstoned_at"] is not None for r in dropped)
    assert world.judged == ["current"]
    # published: the links are of the head read, and the judge reads the revised claim
    world.rows["pending"] = committed
    world.judged.clear()
    await _apply()
    assert world.judged == ["pending", "current"]
    (kept,) = [r for r in world.cleared if r["memory_id"] == "pending"]
    assert (kept["state"], kept["tombstoned_at"]) == ("changed", None)


@pytest.mark.asyncio
async def test_a_memory_due_for_a_followed_rename_has_its_text_revised_under_every_policy(
    world, monkeypatch
) -> None:
    asked: list[tuple[str, list[str]]] = []

    async def revise(org, head, links, files, result):
        assert (files.org, files.cns) == ("o", "code-a")  # the pass's own reads
        assert all(a["inputs_hash"] == _inputs(head) for a in links)
        asked.append((head["mid"], sorted(a["state"] for a in links)))
        return head["mid"] != "prose"  # its plan withholds

    monkeypatch.setattr(code_link_policy.code_renames, "revise", revise)
    world.rows.update(
        renamed=_row("renamed"),
        prose=_row("prose"),
        flagged=_row("flagged", namespace="agent-f"),
        still=_row("still"),
        older=_row("older"),
    )
    world.states.update(
        renamed=["moved", "pending"],
        prose=["moved"],
        flagged=["fresh", "moved"],
        still=["fresh"],
        older=["moved"],
    )
    world.stale.add("older")  # links made for an older value: relinking comes first
    world.policy["agent-f"] = code_change.FLAG
    result = await _apply()
    # planned over every link made from the memory as it is, a waiting name included;
    # never for a memory with no moved link
    assert asked == [
        ("renamed", ["moved", "pending"]),
        ("prose", ["moved"]),
        ("flagged", ["fresh", "moved"]),
    ]
    assert result.renamed == 2 and result.as_dict()["renamed"] == 2
    # withheld, the mark goes: its text is the report's to list. Written, the links are
    # of the text it replaced: none is written again, the link pass makes them anew
    assert _cleared(world) == ["prose", "still"]
    assert {r["memory_id"] for r in world.cleared} == {"prose", "still", "older"}
    assert all(r["state"] != "pending" for r in world.cleared)  # no link of the policy's
    assert world.judged == []


@pytest.mark.asyncio
async def test_a_changed_link_elsewhere_than_its_text_says_has_the_text_revised_first(
    world, monkeypatch
) -> None:
    asked: list[str] = []

    async def revise(org, head, links, files, result):
        asked.append(head["mid"])
        return head["mid"] == "followed"

    reads = code_links.store.for_memories

    async def for_memories(org, ids):
        # each written against `a.old`, but `edited`: against the name it is at
        return [
            a
            | {"anchored_path": "a.py"}
            | {"anchored_name": a["qualified_name"] if a["memory_id"] == "edited" else "a.old"}
            for a in await reads(org, ids)
        ]

    monkeypatch.setattr(code_link_policy.code_renames, "revise", revise)
    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    for m in ("followed", "prose", "edited", "lost"):
        world.rows[m] = _row(m)
    world.states.update(followed=["changed"], prose=["changed"], edited=["changed"])
    world.states["lost"] = ["unresolved"]
    result = await _apply()
    # never for a link edited where it is, nor for one not found
    assert asked == ["followed", "prose"] and result.renamed == 1
    # written: its links were made again by the revision, none is written here. Withheld,
    # or nothing to revise: the mark goes, as under any policy but `revise`
    assert _cleared(world) == ["edited", "lost", "prose"]
    assert {r["memory_id"] for r in world.cleared} == {"edited", "lost", "prose"}
    assert world.judged == []


@pytest.mark.asyncio
async def test_a_link_judged_against_the_code_it_is_at_is_not_judged_again(
    world, monkeypatch
) -> None:
    """A judged link that moved is due for its memory's text alone: where the text is
    withheld, the claim and the code are those the judge has read."""

    async def revise(org, head, links, files, result):
        return False

    reads = code_links.store.for_memories

    async def for_memories(org, ids):
        judged = {"judged_hash": "h2", "suggestion": "the fix"}
        return [
            a
            | {"checked_hash": "h2", "anchored_path": "a.py", "anchored_name": "a.old"}
            | (judged if a["memory_id"] == "judged" else {})
            for a in await reads(org, ids)
        ]

    monkeypatch.setattr(code_link_policy.code_renames, "revise", revise)
    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    for m in ("judged", "unjudged"):
        world.rows[m] = _row(m)
        world.policy["agent-a"] = code_change.REVISE
    world.states.update(judged=["changed"], unjudged=["changed"])
    await _apply()
    assert world.judged == ["unjudged"]
    kept = [r for r in world.cleared if r["memory_id"] == "judged"]
    assert [(r["policy_due"], r["suggestion"]) for r in kept] == [(0, "the fix")]


@pytest.mark.asyncio
async def test_a_recheck_in_a_callers_request_revises_no_text_and_leaves_it_due(
    world, monkeypatch
) -> None:
    async def revise(org, head, links, files, result):
        raise AssertionError("the link worker revises, as itself")

    monkeypatch.setattr(code_link_policy.code_renames, "revise", revise)
    world.rows.update(renamed=_row("renamed"), gone=_row("gone"))
    world.states.update(renamed=["moved", "fresh"], gone=["missing"])
    result = code_link_pass.PassResult()
    files = code_link_pass.repo_reads("o", "code-a")
    budget = code_link_pass.Budget(judgements=0, revises=False)
    await code_link_policy.apply_policies("o", "code-a", "c2", files, budget, result)
    assert _cleared(world) == ["gone"] and result.renamed == 0
    assert [r for r in world.cleared if r["memory_id"] == "renamed"] == []


@pytest.mark.asyncio
async def test_a_revision_that_fails_leaves_its_memory_due_and_the_pass_goes_on(
    world, monkeypatch
) -> None:
    from server.core.errors import ModelCallRefused

    failures = {
        "a": RuntimeError("the embedder is away"),
        "held": ModelCallRefused("the writer's model calls are refused"),
    }

    async def revise(org, head, links, files, result):
        if head["mid"] in failures:
            raise failures[head["mid"]]
        return head["mid"] == "b"

    monkeypatch.setattr(code_link_policy.code_renames, "revise", revise)
    then = _checked_long_ago(monkeypatch)
    for m in ("a", "held", "b", "prose"):
        world.rows[m] = _row(m)
        world.states[m] = ["moved", "changed"]
    result = await _apply()
    assert _cleared(world) == ["prose"] and result.renamed == 1
    # a held model call is no error: the writer's calls are refused, nothing failed
    assert result.errors == ["policy o/a: the embedder is away"]
    # failed or held, every mark stays, stamped now: `policy_due` reads the memories
    # still due before these, so they never fill the head of its page
    for m in ("a", "held"):
        stamped = [r for r in world.cleared if r["memory_id"] == m]
        assert [(r["state"], r["policy_due"]) for r in stamped] == [("moved", 1), ("changed", 1)]
        assert all(r["checked_at"] > then and r["version"] == 2 for r in stamped)
    assert all(r["checked_at"] == then for r in world.cleared if r["memory_id"] == "prose")


@pytest.mark.asyncio
async def test_a_callers_recheck_asks_for_no_judgement_and_no_revision(monkeypatch) -> None:
    asked: list[code_link_pass.Budget] = []

    async def recheck(org, cns, budget, result):
        asked.append(budget)

    async def namespaces(*_a, **_kw):
        return [("o", "code-a")]

    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    monkeypatch.setattr(code_links.store, "code_namespaces", namespaces)
    monkeypatch.setattr(settings, "memory_code_links_enabled", True)
    assert await code_link_recheck.recheck_repository("o", "code-a") is not None
    assert asked == [code_link_pass.Budget(judgements=0, revises=False)]
    assert code_link_pass.Budget(judgements=3).revises  # the worker's own pass


@pytest.mark.asyncio
async def test_revise_suggests_within_the_budget_and_the_rest_stays_due(world, monkeypatch) -> None:
    monkeypatch.setattr(settings, "memory_code_links_revise_per_pass", 1)
    for m in ("a", "b"):
        world.rows[m] = _row(m)
        world.states[m] = ["changed"]
    world.rows["held"] = _row("held", pinned=1)
    world.rows["obj"] = _row("obj", value='{"not": "text"}')
    world.states.update(held=["changed"], obj=["changed"])
    world.policy["agent-a"] = code_change.REVISE
    result = await _apply(budget=settings.memory_code_links_revise_per_pass)
    assert world.judged == ["a"] and result.suggested == 1
    # b waits for the next pass's budget; the held and non-text rows are decided
    assert _cleared(world) == ["a", "held", "obj"]
    (judged,) = [r for r in world.cleared if r["memory_id"] == "a"]
    assert judged["suggestion"] == "the fix"  # the cleared row is the one the policy wrote


@pytest.mark.asyncio
async def test_a_pass_with_no_judgement_leaves_a_changed_revise_claim_due(world) -> None:
    for m, state in (("edited", "changed"), ("gone", "missing")):
        world.rows[m] = _row(m)
        world.states[m] = [state]
    world.policy["agent-a"] = code_change.REVISE
    await _apply(budget=0)
    # the model is not asked: the edited claim waits for a pass that may judge it
    assert world.judged == [] and _cleared(world) == ["gone"]


def _checked_long_ago(monkeypatch) -> datetime:
    """Every link the world reads last checked at one old time, which it returns."""
    reads, then = code_links.store.for_memories, datetime(2026, 1, 1)

    async def for_memories(org, ids):
        return [a | {"checked_at": then} for a in await reads(org, ids)]

    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    return then


@pytest.mark.asyncio
async def test_a_failed_judgement_stays_due_behind_the_rest(world, monkeypatch) -> None:
    async def judge(claim, link, texts, head, budget, *, writer=""):
        budget.judgements -= 1
        if link["qualified_name"] == "a.f0":
            raise RuntimeError("provider 400")
        return None

    monkeypatch.setattr(code_link_policy, "_judge", judge)
    then = _checked_long_ago(monkeypatch)
    world.rows["a"] = _row("a")
    world.states["a"] = ["changed", "changed"]
    world.policy["agent-a"] = code_change.REVISE
    result = await _apply()
    assert result.errors
    # the failed link stays due, stamped now: `policy_due` reads it after older ones
    rows = {r["qualified_name"]: r for r in world.cleared}
    assert rows["a.f0"]["policy_due"] == 1 and rows["a.f0"]["checked_at"] > then
    assert (rows["a.f1"]["policy_due"], rows["a.f1"]["checked_at"]) == (0, then)


@pytest.mark.asyncio
async def test_a_malformed_verdict_stays_due_and_an_unsure_one_does_not(world, monkeypatch) -> None:
    from server.llm import client as llm_client

    reply = ""

    class _LLM:
        async def complete(self, *a: Any, **kw: Any) -> Any:
            return SimpleNamespace(text=reply)

    monkeypatch.setattr(llm_client, "get_llm_client_for_model", lambda model: _LLM())
    monkeypatch.setattr(code_link_policy, "_judge", _JUDGE)
    world.rows["a"] = _row("a")
    world.states["a"] = ["changed"]
    world.policy["agent-a"] = code_change.REVISE
    for reply, due in (("not json", 1), ('{"verdict": "maybe"}', 1), ('{"verdict": "unsure"}', 0)):
        world.cleared.clear()
        result = await _apply()
        assert [r["policy_due"] for r in world.cleared] == [due], reply
        assert bool(result.errors) == bool(due)


@pytest.mark.asyncio
async def test_a_memory_labelled_high_while_its_code_is_read_never_reaches_the_judge(
    world, monkeypatch
) -> None:
    from server.code.domain.anchor import Definition
    from server.memory.app import code_link_judge

    async def defs(self, commit, path, qn):
        world.rows["a"]["sensitivity"] = "high"  # labelled while git reads the code
        return [Definition(path, qn, "f", body_hash=commit, shown=f"code at {commit}")]

    sent: list[str] = []

    async def judge_claim(claim, before, after):
        sent.append(claim)
        return "unsure", ""

    monkeypatch.setattr(anchor_reads.RepoReads, "defs", defs)
    monkeypatch.setattr(code_link_judge, "judge_claim", judge_claim)
    monkeypatch.setattr(code_link_policy, "_texts", _TEXTS)
    monkeypatch.setattr(code_link_policy, "_judge", _JUDGE)
    world.rows["a"] = _row("a", value='"secret claim"')
    world.states["a"] = ["changed"]
    world.policy["agent-a"] = code_change.REVISE
    budget = code_link_pass.Budget(5)
    await code_link_policy.apply_policies(
        "o",
        "code-a",
        "c2",
        code_link_pass.repo_reads("o", "code-a"),
        budget,
        code_link_pass.PassResult(),
    )
    assert (sent, budget.judgements) == ([], 5)


def test_search_hides_only_a_complete_unheld_memory_whose_code_is_all_gone() -> None:
    hidden = code_change.hidden
    assert hidden(["missing", "missing"], True, code_change.RETIRE_REMOVED, False)
    assert hidden(["missing"], True, code_change.REVISE, False)
    assert not hidden(["missing", "fresh"], True, code_change.RETIRE_REMOVED, False)
    assert not hidden(["missing"], False, code_change.RETIRE_REMOVED, False)  # cut by the caps
    assert not hidden(["missing"], True, code_change.FLAG, False)
    assert not hidden(["missing"], True, code_change.RETIRE_REMOVED, True)
    assert not hidden([], True, code_change.RETIRE_REMOVED, False)


def test_the_held_rows() -> None:
    assert code_change.held(_row("p", pinned=1))
    assert code_change.held(_row("l", lock_mode="read_only"))
    assert code_change.held(_row("t", lock_mode="no_delete", lock_until=datetime(2999, 1, 1)))
    assert not code_change.held(_row("z", lock_mode="read_only", lock_until=datetime(2020, 1, 1)))
    assert code_change.held(_row("v", verified_by="human:ann", verified_sha256="s"))
    assert not code_change.held(_row("x", verified_by="human:ann", verified_sha256="old"))
    assert not code_change.held(_row("n"))


@pytest.mark.asyncio
async def test_a_pending_name_is_retried_until_the_pending_days_pass(monkeypatch) -> None:
    pending = [
        _full(
            {"qualified_name": "pkg.Planner.plan", "expired": 1, "version": 1, "memory_id": "m1"}
        ),
        _full(
            {"qualified_name": "pkg.Router.route", "expired": 0, "version": 1, "memory_id": "m2"}
        ),
    ]
    written: list[Any] = []

    async def insert(out):
        written.extend(out)

    async def candidates(org, cns, *, names):
        assert names == ["route"]
        return []

    async def heads(org, ids):
        return []

    monkeypatch.setattr(code_links.store, "insert", insert)
    monkeypatch.setattr(code_links.store, "memory_heads", heads)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    files = code_link_pass.repo_reads("o", "code-a")
    assert (
        await code_link_recheck._resolve_pending(
            "o", "code-a", "c2", files, code_link_pass.PassResult(), pending
        )
        == []
    )
    assert [(r["qualified_name"], r["tombstoned_at"] is not None) for r in written] == [
        ("pkg.Planner.plan", True)
    ]


@pytest.mark.asyncio
async def test_the_recheck_never_links_a_raw_tool_observation_that_waits(monkeypatch) -> None:
    # an observation's waiting rows: a `*` marker and a pending name
    waiting = [
        _full(
            {
                "memory_id": mid,
                "memory_key": f"obs:s1:{mid}",
                "qualified_name": name,
                "state": "pending",
                "expired": 0,
                "version": 1,
            }
        )
        for mid, name in (("marker", code_links.AWAITING_INDEX), ("name", "Reader.get"))
    ]
    written: list[Any] = []

    async def insert(out):
        written.extend(out)

    async def read(*args, **kwargs):
        raise AssertionError("read an observation to link it")

    monkeypatch.setattr(code_links.store, "insert", insert)
    monkeypatch.setattr(code_links.store, "memory_heads", read)
    monkeypatch.setattr(code_links.code, "candidates", read)
    files = code_link_pass.repo_reads("o", "code-a")
    assert (
        await code_link_recheck._resolve_pending(
            "o", "code-a", "c2", files, code_link_pass.PassResult(), waiting
        )
        == []
    )
    assert [(r["qualified_name"], r["tombstoned_at"] is not None) for r in written] == [
        (code_links.AWAITING_INDEX, True),
        ("Reader.get", True),
    ]


@pytest.mark.asyncio
async def test_the_pending_scan_retries_writes_and_wraps_despite_new_links(monkeypatch) -> None:
    monkeypatch.setattr(settings, "memory_code_links_batch", 1)
    monkeypatch.setattr(settings, "memory_code_links_pending_days", 3)
    clock = iter((100, 101, 103))
    monkeypatch.setattr(code_link_recheck, "time_ns", clock.__next__)
    first = (99, "B" * 32)
    earlier = (99, "A" * 32)
    later = (102, "C" * 32)
    keys = [first]
    reads, events, cursors = [], [], {}

    async def load_cursor(name, *, namespace):
        return cursors.get(name, "")

    async def write_cursor(name, value, *, namespace):
        cursors[name] = value
        events.append(("cursor", json.loads(value)))

    async def pending(org, cns, *, days, after, before, limit):
        assert (org, cns, limit, days) == ("o", "code-a", 1, 3)
        reads.append((after, before))
        eligible = sorted(key for key in keys if key > (after or ()) and key[0] < before)
        return [], eligible[0] if eligible else None

    async def indexed(*_args, **_kwargs):
        return "head"

    async def publish(*_args):
        events.append(("publish", None))
        if len(reads) == 1:
            raise RuntimeError("write unavailable")

    async def nothing(*_args, **_kwargs):
        pass

    for name, callback in (
        ("link_cursor", load_cursor),
        ("set_link_cursor", write_cursor),
        ("indexed_head", indexed),
        ("checked_head", indexed),
    ):
        monkeypatch.setattr(code_links.code, name, callback)
    monkeypatch.setattr(code_links.store, "pending", pending)
    monkeypatch.setattr(code_links.store, "insert", nothing)
    monkeypatch.setattr(code_link_recheck, "_write_moves", publish)
    monkeypatch.setattr(anchor_follow, "retry_unparsed", nothing)
    monkeypatch.setattr(anchor_follow, "catch_up", nothing)
    monkeypatch.setattr(code_link_rehash, "refingerprint", nothing)
    monkeypatch.setattr(code_link_policy, "apply_policies", nothing)

    result = code_link_pass.PassResult()
    budget = code_link_pass.Budget(judgements=0)
    with pytest.raises(RuntimeError, match="write unavailable"):
        await code_link_recheck._recheck_repository("o", "code-a", budget, result)
    assert not cursors
    await code_link_recheck._recheck_repository("o", "code-a", budget, result)
    keys.extend([earlier, later])
    await code_link_recheck._recheck_repository("o", "code-a", budget, result)
    await code_link_recheck._recheck_repository("o", "code-a", budget, result)
    assert reads == [(None, 100), (None, 101), (first, 101), (None, 103)]
    assert events == [
        ("publish", None),
        ("publish", None),
        ("cursor", {"before": 101, "after": list(first)}),
        ("publish", None),
        ("cursor", {}),
        ("publish", None),
        ("cursor", {"before": 103, "after": list(earlier)}),
    ]


@pytest.mark.asyncio
async def test_relinking_a_preindex_marker_plans_its_names_off_the_loop(monkeypatch) -> None:
    from threading import get_ident

    loop_thread = get_ident()
    observed = []
    plan = code_links._plan

    def checked_plan(*args, **kwargs):
        observed.append(get_ident())
        return plan(*args, **kwargs)

    async def indexed(*_args):
        return "head"

    async def candidates(*_args, **_kwargs):
        return []

    monkeypatch.setattr(code_links.code, "indexed_head", indexed)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    monkeypatch.setattr(code_links, "_plan", checked_plan)
    memory = _row("m1", value="`Reader.not_defined`", inputs="input")
    rows, gone, unparsed = await code_links.link_each(
        "o", "code-a", [memory], {}, code_link_pass.repo_reads("o", "code-a")
    )
    assert observed and all(thread != loop_thread for thread in observed)
    assert [(row["qualified_name"], row["state"]) for row in rows] == [
        ("Reader.not_defined", "pending")
    ]
    assert gone == unparsed == []


def test_the_worker_row_and_its_table() -> None:
    from server.memory.store.code_links import TABLE
    from server.workers.registry import _WORKERS

    (row,) = [w for w in _WORKERS if w.name == "memory_code_links"]
    assert (row.module, row.enabled, row.interval) == (
        "server.memory.workers.code_links",
        "memory_code_links_enabled",
        "memory_code_links_interval_seconds",
    )
    assert settings.memory_code_links_enabled and settings.memory_code_links_batch >= 1
    assert TABLE == "loom.memory_code_links"


def test_the_queue_records_every_memory_insert_when_it_runs() -> None:
    from tests.unit.schema_ddl import ddl

    view = ddl("memory_code_link_queue_mv")
    assert "TO loom.memory_code_link_queue" in view and "FROM loom.memory" in view
    assert "DEFAULT now64(6)" in ddl("memory_code_link_queue")


def test_the_policy_word_defaults_to_retire_removed() -> None:
    from server.identity.api.models import NamespaceGetOutput, NamespaceRegisterInput

    for model in (NamespaceRegisterInput, NamespaceGetOutput):
        field = model.model_fields["code_change_policy"]
        assert field.annotation == code_change.CodeChangePolicy | None
    assert code_change.policy_of("") == code_change.RETIRE_REMOVED
    assert code_change.policy_of("bogus") == code_change.RETIRE_REMOVED
    assert code_change.policy_of("flag") == code_change.FLAG
    assert code_change.POLICIES == ("retire_removed", "flag", "revise")
    assert code_change.code_removed(["missing", "missing"])
    assert not code_change.code_removed(["missing", "moved"]) and not code_change.code_removed([])


def test_the_repo_tag_matches_the_plugins_for_every_remote_shape() -> None:
    from server.code.domain.index.remote import repo_tag

    # the id the coding plugins stamp for ClickHouse/loom (their repoIdentity)
    for remote in (
        "https://github.com/ClickHouse/loom.git",
        "git@github.com:ClickHouse/loom.git",
        "ssh://git@github.com:22/ClickHouse/Loom/",
    ):
        assert repo_tag(remote) == "repo:2b362b4d78", remote
    assert repo_tag("owner/name") == ""


@pytest.mark.asyncio
async def test_a_path_renamed_with_an_edit_is_traced_back_past_the_rename_limit(tmp_path) -> None:
    from server.code.app.index.gitrepo import renamed_from

    git, _ = _repo(tmp_path)
    git("config", "diff.renameLimit", "1")
    names = (":rows.py", "other.py", "gone.py")  # pathspec magic in a name is a plain path
    for name in names:
        (tmp_path / name).write_text("\n".join(f"{name} line {i}" for i in range(40)) + "\n")
    git("add", ".")
    git("commit", "-q", "-m", "one")
    base = git("rev-parse", "HEAD")
    git("mv", ":rows.py", "pkg_rows.py")
    git("mv", "other.py", "pkg_other.py")
    git("rm", "-q", "gone.py")
    for name in ("pkg_rows.py", "pkg_other.py"):
        with (tmp_path / name).open("a") as f:
            f.write("more\n")
    git("add", ".")
    git("commit", "-q", "-m", "two")
    head = git("rev-parse", "HEAD")
    old = await renamed_from(str(tmp_path / ".git"), base, head, ["pkg_rows.py", "keep.py"])
    assert old == {"pkg_rows.py": ":rows.py"}


def test_name_status_records_keep_both_paths_of_a_rename_or_copy_only() -> None:
    from server.code.app.index.gitrepo import name_status_z

    out = "M\0a.py\0C075\0b.py\0c.py\0T\0l\0R100\0d.py\0e.py\0D\0f.py\0A\0g.py\0"
    assert name_status_z(out) == [
        ("M", "a.py", "a.py"),
        ("C", "b.py", "c.py"),
        ("T", "l", "l"),
        ("R", "d.py", "e.py"),
        ("D", "f.py", "f.py"),
        ("A", "g.py", "g.py"),
    ]
    assert name_status_z("") == []


def _rename_beside_a_deleted_tree(root: Path, files: int) -> tuple[str, str]:
    """(base, head) of a repository at `root` whose head renames rows.py to pkg_rows.py
    with an edit, adds new.py and deletes `files` vendored files."""
    git, _ = _repo(root)
    rows = "\n".join(f"rows line {i}" for i in range(40)) + "\n"
    (root / "rows.py").write_text(rows)
    (root / "vendored.c").write_text("int vendored;\n")
    git("add", "rows.py")
    blob = git("hash-object", "-w", "vendored.c")
    vendored = "".join(
        f"100644 {blob}\tvendor/{i // 1000:03d}/{i:06d}{'x' * 40}.c\0" for i in range(files)
    )
    subprocess.run(
        ["git", "update-index", "-z", "--index-info"], cwd=root, input=vendored.encode(), check=True
    )
    base = git("commit-tree", "-m", "one", git("write-tree"))
    git("read-tree", "--empty")
    for name, text in (("pkg_rows.py", rows + "more\n"), ("new.py", "x = 1\n")):
        (root / name).write_text(text)
        git("add", name)
    return base, git("commit-tree", "-p", base, "-m", "two", git("write-tree"))


@pytest.mark.asyncio
async def test_a_rename_is_traced_past_more_deleted_files_than_an_argv_holds(tmp_path) -> None:
    from server.code.app.index.gitrepo import renamed_from

    base, head = _rename_beside_a_deleted_tree(tmp_path, 100_000)
    old = await renamed_from(str(tmp_path / ".git"), base, head, ["pkg_rows.py", "new.py"])
    assert old == {"pkg_rows.py": "rows.py"}


@pytest.mark.asyncio
async def test_a_commit_range_maps_each_changed_path_to_where_it_is_now(tmp_path) -> None:
    from server.code.app.index.gitrepo import diff_paths_renamed

    git, _ = _repo(tmp_path)
    git("config", "diff.renameLimit", "1")  # past the limit git drops edited renames
    for name in ("moved.py", "carried.py", "edited.py", "gone.py"):
        (tmp_path / name).write_text("\n".join(f"{name} line {i}" for i in range(40)) + "\n")
    git("add", ".")
    git("commit", "-q", "-m", "one")
    base = git("rev-parse", "HEAD")
    git("mv", "moved.py", "renamed.py")
    git("mv", "carried.py", "pkg_carried.py")
    for name in ("edited.py", "renamed.py", "pkg_carried.py"):
        with (tmp_path / name).open("a") as f:
            f.write("more\n")
    git("rm", "-q", "gone.py")
    (tmp_path / "new.py").write_text("x = 1\n")
    git("add", ".")
    git("commit", "-q", "-m", "two")
    kept = await diff_paths_renamed(str(tmp_path / ".git"), base, git("rev-parse", "HEAD"))
    assert kept == {
        "moved.py": "renamed.py",
        "carried.py": "pkg_carried.py",
        "edited.py": "edited.py",
        "gone.py": "",
        "new.py": "new.py",
    }


@pytest.mark.asyncio
async def test_a_repository_that_fails_parks_its_memories_and_the_cursor_moves_on(
    monkeypatch,
) -> None:
    def mem(v: int, repo: str) -> dict[str, Any]:
        return {
            "org": "o",
            "namespace": "agent-a",
            "agent": "a",
            "user_id": "-",
            "session_id": "-",
            "memory_key": f"k{v}",
            "mid": f"m{v}",
            "sha": f"s{v}",
            "value": "`Reader.read_rows` leaks",
            "tags": [f"repo:{repo}"],
            "files": [],
            "status": "active",
            "tombstoned_at": None,
        }

    heads = [mem(10, "ok"), mem(11, "bad"), mem(12, "ok")]
    # one bulk write: three entries with one queue time, ordered by version
    positions = [(5, v, "o", "agent-a", "a", "-", "-", f"k{v}") for v in (10, 11, 12)]

    async def queued(after, limit, code_namespaces, *, lag_s):
        return heads, positions, (9, 0, "", "", "", "", "", "")

    async def for_memories(org, ids):
        return []

    written: list[dict[str, Any]] = []

    async def insert(rows):
        written.extend(rows)

    async def link(org, cns, memories, existing, files, head=None):
        if cns == "code-bad":
            raise RuntimeError("down")
        return [], []

    async def memory_heads(org, ids):
        return [h for h in heads if h["mid"] in ids]

    monkeypatch.setattr(code_links.store, "queued_memories", queued)
    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links.store, "memory_heads", memory_heads)
    monkeypatch.setattr(code_links.store, "insert", insert)

    async def indexed_head(org, cns):
        return "h"

    monkeypatch.setattr(code_links.code, "indexed_head", indexed_head)
    monkeypatch.setattr(code_links, "_link", link)
    monkeypatch.setattr(
        code_links, "code_namespace_for", lambda org, ns, tags: f"code-{tags[0][5:]}"
    )

    async def no_refs(org, heads, result):
        return None

    monkeypatch.setattr(code_links.event_refs, "extract_org", no_refs)
    result = code_link_pass.PassResult()
    cursor = await code_links.link_queued(None, 100, result, refused=[])
    # k11's repository failed: it waits behind the `*` marker, retried every pass
    assert cursor == positions[-1] and result.errors
    assert [(r["memory_key"], r["qualified_name"], r["state"]) for r in written] == [
        ("k11", "*", "pending")
    ]


@pytest.mark.asyncio
async def test_memories_of_a_repository_whose_mirror_is_not_here_wait_and_the_pass_says_why(
    monkeypatch,
) -> None:
    """Linking reads each named file in the mirror. On a host without it nothing of the
    repository is read: its memories wait behind the `*` marker for a pass on a host
    that has the mirror, and the pass names the repository and why once, as no error."""
    gap = "no_git_mirror: cloning o/code-a"

    async def mirror_gap(org, cns):
        return gap

    async def link(*_a, **_kw):
        raise AssertionError("a repository whose mirror is not here is not read")

    monkeypatch.setattr(code_links.code, "mirror_gap", mirror_gap)
    monkeypatch.setattr(code_links, "_link", link)
    result = code_link_pass.PassResult()
    memory = _row("m1", tags=["repo:a"]) | {"inputs": "i"}
    for _ in range(2):  # two pages of the queue name the repository
        waiting, linked = await code_links._link_repository("o", "code-a", [memory], {}, result)
        assert linked == []
        assert [(r["memory_id"], r["qualified_name"], r["state"]) for r in waiting] == [
            ("m1", "*", "pending")
        ]
    assert result.skipped == [f"link o/code-a: {gap}"] and not result.errors


@pytest.mark.asyncio
async def test_an_empty_queue_moves_the_cursor_to_the_reads_cutoff(monkeypatch) -> None:
    cutoff = (9, 0, "", "", "", "", "", "")

    async def queued(after, limit, code_namespaces, *, lag_s):
        return [], [], cutoff

    monkeypatch.setattr(code_links.store, "queued_memories", queued)
    old = (1, 1, "o", "n", "a", "-", "-", "k")
    assert await code_links.link_queued(old, 100, code_link_pass.PassResult(), refused=[]) == cutoff


@pytest.mark.asyncio
async def test_links_name_only_repositories_the_caller_may_read(monkeypatch) -> None:
    rows = [
        _full(
            {
                "memory_id": "m",
                "code_namespace": cns,
                "path": f"{cns}.py",
                "qualified_name": "f",
                "state": "fresh",
                "inputs_hash": _inputs(_row("m")),
            }
        )
        for cns in ("code-open", "code-secret")
    ]

    async def for_memories(org, ids):
        return rows

    async def readable(org, nss):
        return nss - {"code-secret"}

    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links.code, "code_namespaces", lambda: ["code-a"])
    monkeypatch.setattr(code_link_reads, "readable_namespaces", readable)
    monkeypatch.setattr(code_link_reads, "code_namespace_for", lambda org, ns, tags: "code-a")
    links = await code_link_reads.links_of("o", _row("m"))
    assert [x.code_namespace for x in links] == ["code-open"]


def test_a_memory_naming_more_than_the_cap_is_marked_incomplete() -> None:
    from server.code.domain.anchor import Definition, Mention

    defs = [Definition("a.py", f"a::fn_{i:02d}_x", f"fn_{i:02d}_x") for i in range(40)]
    names = [Mention(d.name, in_prose=False) for d in defs]
    by_name = {d.name: [d] for d in defs}
    links, _, complete = code_links._plan(names, by_name, [], {})
    assert len(links) == code_links._MAX_LINKS and not complete
    links, _, complete = code_links._plan(names[:3], by_name, [], {})
    assert len(links) == 3 and complete


def test_a_qualified_mention_finds_its_candidates_under_the_bare_name() -> None:
    from server.code.domain.anchor import Definition, Mention

    fn = Definition("a.py", "a::fn", "fn")
    links, waiting, _ = code_links._plan([Mention("a::fn", in_prose=False)], {"fn": [fn]}, [], {})
    assert links == [fn] and waiting == []


@pytest.mark.asyncio
async def test_a_qualified_mention_links_through_the_candidates_the_index_names(
    monkeypatch,
) -> None:
    from server.code.domain.anchor import Definition

    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        return _file(path, "def fetch_rows(n):\n    return n\n") if path == "pkg/a.py" else None

    async def candidates(org, cns, *, names):
        assert names == ["fetch_rows"]
        return [Definition("pkg/a.py", "pkg.a::fetch_rows", "fetch_rows")]

    async def indexed_head(org, cns):
        return "c1"

    _reads(monkeypatch, files, at)
    monkeypatch.setattr(code_links.code, "indexed_head", indexed_head)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    memory = _row("m", value="`pkg.a::fetch_rows` reads one page")
    memory["inputs"] = "i"
    rows, gone = await code_links._link("o", "code-a", [memory], {}, files)
    assert [(r["path"], r["qualified_name"], r["state"]) for r in rows] == [
        ("pkg/a.py", "pkg.a::fetch_rows", "fresh")
    ]
    assert gone == []


def test_exactly_the_cap_of_mentions_is_not_cut() -> None:
    from server.code.domain.anchor import Mention

    cap = code_links._MAX_MENTIONS
    names = [Mention(f"fn_{i:03d}_x", in_prose=False) for i in range(cap + 1)]
    assert code_links._plan(names[:cap], {}, [], {})[2]
    assert not code_links._plan(names, {}, [], {})[2]


def test_definitions_come_from_the_file_with_every_overload_in_one_fingerprint() -> None:
    from server.code.app.memory_links import file_definitions

    source = b"""class Reader:
    def read_rows(self, n):
        return self.fetch(n)

def helper():
    return 1
"""
    defs = {d.qualified_name: d for d in file_definitions("pkg/io.py", source)}
    assert {"pkg.io::Reader", "pkg.io::Reader::read_rows", "pkg.io::helper"} <= set(defs)
    method = defs["pkg.io::Reader::read_rows"]
    assert (method.start_line, method.end_line) == (2, 3) and method.body_hash
    edited = source.replace(b"self.fetch(n)", b"self.fetch(n + 1)")
    again = {d.qualified_name: d for d in file_definitions("pkg/io.py", edited)}
    assert again["pkg.io::Reader::read_rows"].body_hash != method.body_hash
    assert again["pkg.io::helper"].body_hash == defs["pkg.io::helper"].body_hash
    renamed = source.replace(b"def helper", b"def assist")
    (assist,) = [d for d in file_definitions("pkg/io.py", renamed) if d.name == "assist"]
    assert assist.shape == defs["pkg.io::helper"].shape


def _hit(key: str, **kw: Any) -> Any:
    from server.memory.api.models_search import _MemorySearchHit

    hit = _MemorySearchHit(
        memory_key=key, memory_type="semantic", content_excerpt="x", distance=0.0, similarity=1.0
    )
    hit._row_identity = kw.pop("who", ("a", "-", "-"))
    for k, v in kw.items():
        setattr(hit, k, v)
    return hit


def _search(**kw: Any) -> Any:
    from server.memory.api.models_search import MemorySearchInput

    return MemorySearchInput(org="o", namespace="agent-a", query="q", **kw)


@pytest.fixture
def served(monkeypatch):
    heads: list[dict[str, Any]] = []
    links: dict[str, list[dict[str, Any]]] = {}
    policy: dict[str, str] = {}

    async def live_links(org, idents):
        made = {h["mid"]: _inputs(h) for h in heads}
        return [
            _full({"inputs_hash": made[h["mid"]], **a, **{c: h[c] for c in IDENT}})
            for h in heads
            if tuple(h[c] for c in IDENT) in set(idents)
            for a in links.get(h["mid"], [])
        ]

    async def served_heads(org, keys):
        return [h for h in heads if (h["namespace"], h["memory_key"]) in set(keys)]

    async def policies(org, nss):
        return {ns: policy[ns] for ns in nss if ns in policy}

    async def readable(org, nss):
        return set(nss)

    monkeypatch.setattr(code_links.store, "live_links", live_links)
    monkeypatch.setattr(code_links.store, "served_heads", served_heads)
    monkeypatch.setattr(code_links.code, "code_namespaces", lambda: ["code-a"])
    monkeypatch.setattr(code_links.store, "code_change_policies", policies)
    monkeypatch.setattr(code_link_reads, "readable_namespaces", readable)
    monkeypatch.setattr(code_link_reads, "code_namespace_for", lambda org, ns, tags: "code-a")
    return SimpleNamespace(heads=heads, links=links, policy=policy)


IDENT = ("namespace", "agent", "user_id", "session_id", "memory_key")


def _link(mid: str, state: str, complete: int = 1) -> dict[str, Any]:
    return {"memory_id": mid, "code_namespace": "code-a", "state": state, "complete": complete}


@pytest.mark.asyncio
async def test_a_hit_is_the_stored_memory_its_leg_read(served) -> None:
    served.heads += [
        _row("mine", memory_key="k", user_id="ann", session_id="s1"),
        _row("theirs", memory_key="k", user_id="bob", session_id="s2"),
    ]
    served.links.update(mine=[_link("mine", "changed")], theirs=[_link("theirs", "fresh")])
    hits = [_hit("k", who=("a", "ann", "s1")), _hit("k", who=("a", "bob", "s2"))]
    await code_link_reads.annotate_hits(_search(), hits)
    assert [h.code_state for h in hits] == ["changed", "fresh"]
    unknown = [_hit("k", who=None), _hit("k", who=("a", "cy", "s3"))]
    await code_link_reads.annotate_hits(_search(), unknown)
    assert [h.code_state for h in unknown] == ["", ""]


@pytest.mark.asyncio
async def test_a_hit_carries_the_commit_of_its_worst_readable_link(served, monkeypatch) -> None:
    served.heads += [_row(mid, memory_key=mid) for mid in ("both", "edited", "live")]
    served.links.update(
        both=[
            {**_link("both", "changed"), "path": "a.py", "changed_since": "c1"},
            {**_link("both", "missing"), "path": "b.py", "changed_since": "c2"},
        ],
        edited=[{**_link("edited", "changed"), "path": "a.py", "changed_since": "c1"}],
        live=[{**_link("live", "moved"), "path": "a.py", "changed_since": "c0"}],
    )
    hits = [_hit(mid) for mid in ("both", "edited", "live", "unlinked")]
    await code_link_reads.annotate_hits(_search(), hits)
    assert [(h.code_state, h.code_changed_since) for h in hits] == [
        ("missing", "c2"),
        ("changed", "c1"),
        ("moved", ""),  # a state no read notes names no commit
        ("", ""),
    ]

    async def readable(org, nss):
        return set()

    # code the caller may not read gives neither a state nor a commit
    monkeypatch.setattr(code_link_reads, "readable_namespaces", readable)
    unread = [_hit("edited")]
    await code_link_reads.annotate_hits(_search(), unread)
    assert (unread[0].code_state, unread[0].code_changed_since) == ("", "")


@pytest.mark.asyncio
async def test_a_key_several_agents_share_is_the_memory_its_row_names(served) -> None:
    served.heads += [_row("a1", memory_key="k", agent="a1"), _row("a2", memory_key="k", agent="a2")]
    served.links.update(a1=[_link("a1", "fresh")], a2=[_link("a2", "missing")])
    hits = [_hit("k", who=("a1", "-", "-")), _hit("k", who=("a2", "-", "-"))]
    await code_link_reads.annotate_hits(_search(), hits)
    # a2's code is all gone: its hit goes
    assert [(h._row_identity[0], h.code_state) for h in hits] == [("a1", "fresh")]


@pytest.mark.asyncio
async def test_a_shared_search_reads_code_state_as_a_private_one_does(served) -> None:
    served.heads += [
        _row("g", memory_key="g", agent="_shared"),
        _row("f", memory_key="f", agent="_shared"),
    ]
    served.links.update(g=[_link("g", "missing")], f=[_link("f", "changed")])
    hits = [_hit(k, who=("_shared", "-", "-")) for k in ("g", "f")]
    await code_link_reads.annotate_hits(_search(scope="shared"), hits)
    assert [(h.memory_key, h.code_state) for h in hits] == [("f", "changed")]


@pytest.mark.asyncio
async def test_the_heads_policies_and_readability_are_read_at_once(served, monkeypatch) -> None:
    import asyncio

    started: list[str] = []
    gate = asyncio.Event()

    def waits(name, read):
        async def run(*a, **k):
            started.append(name)
            if len(started) == 3:
                gate.set()
            await asyncio.wait_for(gate.wait(), 1)
            return await read(*a, **k)

        return run

    for name in ("served_heads", "code_change_policies"):
        monkeypatch.setattr(code_links.store, name, waits(name, getattr(code_links.store, name)))
    monkeypatch.setattr(
        code_link_reads,
        "readable_namespaces",
        waits("readable_namespaces", code_link_reads.readable_namespaces),
    )
    served.heads.append(_row("m", memory_key="k"))
    served.links["m"] = [_link("m", "changed")]
    hits = [_hit("k")]
    await code_link_reads.annotate_hits(_search(), hits)
    assert sorted(started) == ["code_change_policies", "readable_namespaces", "served_heads"]
    assert hits[0].code_state == "changed"


@pytest.mark.asyncio
async def test_search_drops_a_hit_whose_code_is_all_gone_unless_kept(served) -> None:
    served.heads += [
        _row("gone", memory_key="gone"),
        _row("pinned", memory_key="pinned", pinned=1),
        _row("capped", memory_key="capped"),
        _row("flagged", memory_key="flagged", namespace="agent-f"),
        _row("partly", memory_key="partly"),
    ]
    served.links.update(
        gone=[_link("gone", "missing")],
        pinned=[_link("pinned", "missing")],
        capped=[_link("capped", "missing", complete=0)],
        flagged=[_link("flagged", "missing")],
        partly=[_link("partly", "missing"), _link("partly", "fresh")],
    )
    served.policy["agent-f"] = code_change.FLAG
    hits = [_hit(k) for k in ("gone", "pinned", "capped", "partly")]
    hits.append(_hit("flagged", namespace="agent-f"))
    await code_link_reads.annotate_hits(_search(), hits)
    assert [(h.memory_key, h.code_state) for h in hits] == [
        ("pinned", "missing"),
        ("capped", "missing"),
        ("partly", "missing"),
        ("flagged", "missing"),
    ]


@pytest.mark.asyncio
async def test_code_the_caller_may_not_read_never_hides_a_hit(served, monkeypatch) -> None:
    async def readable(org, nss):
        return set()

    monkeypatch.setattr(code_link_reads, "readable_namespaces", readable)
    served.heads.append(_row("gone", memory_key="gone"))
    served.links["gone"] = [_link("gone", "missing")]
    hits = [_hit("gone")]
    await code_link_reads.annotate_hits(_search(), hits)
    assert [(h.memory_key, h.code_state) for h in hits] == [("gone", "")]


@pytest.mark.asyncio
async def test_links_made_for_an_older_value_neither_hide_nor_annotate(served) -> None:
    served.heads.append(_row("m", memory_key="lunch", sha="rewritten"))
    served.links["m"] = [{**_link("m", "missing"), "inputs_hash": _inputs(_row("m"))}]
    hits = [_hit("lunch")]
    await code_link_reads.annotate_hits(_search(), hits)
    assert [(h.memory_key, h.code_state) for h in hits] == [("lunch", "")]


@pytest.mark.asyncio
async def test_a_pending_link_keeps_a_memory_whose_other_code_is_gone(served) -> None:
    served.heads.append(_row("m", memory_key="k"))
    served.links["m"] = [_link("m", "missing"), _link("m", "pending")]
    hits = [_hit("k")]
    await code_link_reads.annotate_hits(_search(), hits)
    assert [h.code_state for h in hits] == ["missing"]


async def _startup_lines(monkeypatch, served, *, pinned=(), recent=(), top_k=2) -> list[str]:
    """The memory lines of a zero-query startup pack whose two listings return the served
    heads with these ids."""
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    rows = {
        h["mid"]: SimpleNamespace(
            **h,
            confidence=1.0,
            valid_at=datetime(2026, 1, 1),  # what the text is about
            created_at=datetime(2026, 1, 9),  # its first write
            updated_at=datetime(2026, 2, 3),  # an unpin or a lock since
        )
        for h in served.heads
    }

    async def listing(ident, *, pinned_only=False, **kw):
        return [rows[mid] for mid in (pinned if pinned_only else recent)]

    class NoClickHouse:
        def __getattr__(self, name):
            async def refuse(*a, **k):
                raise RuntimeError("no ClickHouse in a unit test")

            return refuse

    monkeypatch.setattr("server.memory.store.list_by_namespace", listing)
    monkeypatch.setattr("server.core.ch._ch", NoClickHouse())
    out = await handle_context_pack(
        ContextPackInput(
            org="o",
            namespace="agent-a",
            agent="a",
            mode="startup",
            top_k=top_k,
            only_sections=["memories"],
        )
    )
    return out.sections.get("memories", "").splitlines()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("held", "state", "policy", "kept_current", "label"),
    [
        ({}, "missing", "", True, None),  # the code is gone and nobody holds the memory
        (
            {"pinned": 1},
            "missing",
            "",
            True,
            "code_state=missing@c0ffeec0ffee first_written=2026-01-09]",
        ),
        ({}, "changed", "", True, "code_state=changed@c0ffeec0ffee first_written=2026-01-09]"),
        (
            {},
            "missing",
            code_change.FLAG,
            True,
            "code_state=missing@c0ffeec0ffee first_written=2026-01-09]",
        ),
        ({}, "missing", "", False, "code_state=missing@c0ffeec0ffee first_written=2026-01-09]"),
    ],
)
async def test_a_startup_pack_with_no_query_reads_code_state_as_a_search_does(
    served, monkeypatch, held, state, policy, kept_current, label
) -> None:
    monkeypatch.setattr(settings, "memory_code_links_enabled", kept_current)
    served.heads += [_row("m", **held), _row("other")]
    served.links["m"] = [{**_link("m", state), "changed_since": "c0ffee" * 7}]
    if policy:
        served.policy["agent-a"] = policy
    lines = await _startup_lines(
        monkeypatch, served, pinned=["m"] if held else [], recent=["m", "other"]
    )
    mine = [ln for ln in lines if "memory:agent-a/m " in ln]
    if label is None:
        assert mine == []
    else:
        assert len(mine) == 1 and label in mine[0]
    # a memory with no link reads as it did
    assert [ln for ln in lines if "memory:agent-a/other " in ln and "code_state" not in ln]


@pytest.mark.asyncio
async def test_a_startup_pack_names_where_a_memorys_moved_code_is_now(served, monkeypatch) -> None:
    served.heads += [_row("m"), _row("edited"), _row("other")]
    served.links["m"] = [_moved_link("m")]
    served.links["edited"] = [_moved_link("edited", "changed", changed_since="c0ffee" * 7)]
    lines = await _startup_lines(monkeypatch, served, recent=["m", "edited", "other"], top_k=3)
    by_key = {ln.split()[1]: ln.split("] ", 1) for ln in lines}
    label, text = by_key["[memory:agent-a/m"]
    # the day beside the state is the row's first write, which no later unpin or lock
    # moves; the `date=` label is the day the text is about
    assert label.endswith(" date=2026-01-01 code_state=moved first_written=2026-01-09")
    assert text == f"(code moved: {_NOW}) claim"
    label, text = by_key["[memory:agent-a/edited"]
    assert "code_state=changed@c0ffeec0ffee" in label and text == f"(code moved: {_NOW}) claim"
    assert by_key["[memory:agent-a/other"][1] == "claim"


@pytest.mark.asyncio
async def test_a_startup_pack_serves_its_rows_unlabelled_when_the_links_cannot_be_read(
    served, monkeypatch
) -> None:
    async def down(org, idents):
        raise RuntimeError("link store down")

    monkeypatch.setattr(code_links.store, "live_links", down)
    served.heads.append(_row("gone"))
    served.links["gone"] = [_link("gone", "missing")]
    lines = await _startup_lines(monkeypatch, served, recent=["gone"])
    assert len(lines) == 1 and "memory:agent-a/gone " in lines[0]
    assert "code_state" not in lines[0]


@pytest.mark.asyncio
async def test_a_startup_row_left_out_for_gone_code_gives_its_place_to_the_next(
    served, monkeypatch
) -> None:
    served.heads += [_row("gone"), _row("a"), _row("b"), _row("c")]
    served.links["gone"] = [_link("gone", "missing")]
    lines = await _startup_lines(monkeypatch, served, recent=["gone", "a", "b", "c"], top_k=2)
    assert [ln.split()[1] for ln in lines] == ["[memory:agent-a/a", "[memory:agent-a/b"]


@pytest.mark.asyncio
async def test_a_startup_key_two_agents_hold_is_served_from_the_row_whose_code_is_there(
    served, monkeypatch
) -> None:
    served.heads += [
        _row("newer", memory_key="k", agent="a1", value="newer"),
        _row("older", memory_key="k", agent="a2", value="older"),
    ]
    served.links["newer"] = [_link("newer", "missing")]
    lines = await _startup_lines(monkeypatch, served, recent=["newer", "older"])
    assert len(lines) == 1 and "memory:agent-a/k " in lines[0] and lines[0].endswith(" older")


@pytest.mark.asyncio
async def test_a_startup_pack_reads_no_link_where_no_repository_is_indexed(
    served, monkeypatch
) -> None:
    async def unread(org, idents):
        raise AssertionError("no link read without an indexed repository")

    monkeypatch.setattr(code_links.store, "live_links", unread)
    monkeypatch.setattr(code_links.code, "code_namespaces", list)
    served.heads.append(_row("m"))
    lines = await _startup_lines(monkeypatch, served, recent=["m"])
    assert len(lines) == 1 and "memory:agent-a/m " in lines[0]


@pytest.mark.asyncio
async def test_revise_judges_every_changed_definition_and_keeps_the_unjudged_due(
    world, monkeypatch
) -> None:
    asked: list[str] = []

    async def judge(claim, link, texts, head, budget, *, writer=""):
        budget.judgements -= 1  # the judge was asked
        asked.append(link["qualified_name"])
        return None if link["qualified_name"] == "a.f0" else {**link, "suggestion": "fix"}

    monkeypatch.setattr(code_link_policy, "_judge", judge)
    world.rows["m"] = _row("m")
    world.states["m"] = ["changed", "changed"]
    world.policy["agent-a"] = code_change.REVISE
    await _apply()
    assert asked == ["a.f0", "a.f1"]  # an unjudgeable first link does not stop the second
    assert {(r["qualified_name"], r["policy_due"], r["suggestion"]) for r in world.cleared} == {
        ("a.f0", 0, ""),
        ("a.f1", 0, "fix"),
    }
    world.cleared.clear()
    asked.clear()
    await _apply(budget=1)
    assert asked == ["a.f0"]
    assert {(r["qualified_name"], r["policy_due"]) for r in world.cleared} == {
        ("a.f0", 0),
        ("a.f1", 1),  # not examined: due again next pass
    }


@pytest.mark.asyncio
async def test_a_policy_write_follows_the_version_it_read(world) -> None:
    """One version above the row read: a relink or recheck written meanwhile has a newer
    version and keeps its state whichever insert lands last."""
    world.rows["m"] = _row("m")
    world.states["m"] = ["changed"]
    world.policy["agent-a"] = code_change.REVISE
    result = await _apply()
    assert not result.errors
    assert [(r["version"], r["suggestion"]) for r in world.cleared] == [(2, "the fix")]


@pytest.mark.asyncio
async def test_a_hold_taken_during_judgement_only_flags(world, monkeypatch) -> None:
    async def judge(claim, link, texts, head, budget, *, writer=""):
        budget.judgements -= 1  # the judge was asked
        world.rows["m"]["lock_mode"] = "read_only"  # a person locked it meanwhile
        return {**link, "suggestion": "the fix"}

    monkeypatch.setattr(code_link_policy, "_judge", judge)
    world.rows["m"] = _row("m")
    world.states["m"] = ["changed"]
    world.policy["agent-a"] = code_change.REVISE
    await _apply()
    assert [(r["suggestion"], r["policy_due"]) for r in world.cleared] == [("", 0)]


@pytest.mark.asyncio
async def test_only_links_still_due_spend_the_budget(world, monkeypatch) -> None:
    asked: list[str] = []

    async def judge(claim, link, texts, head, budget, *, writer=""):
        budget.judgements -= 1  # the judge was asked
        asked.append(link["qualified_name"])
        return {**link, "suggestion": "fix"}

    reads = code_links.store.for_memories

    async def first_done(org, ids):
        return [
            {**a, "policy_due": int(a["qualified_name"] != "a.f0")} for a in await reads(org, ids)
        ]

    monkeypatch.setattr(code_link_policy, "_judge", judge)
    monkeypatch.setattr(code_links.store, "for_memories", first_done)
    world.rows["m"] = _row("m")
    world.states["m"] = ["changed", "changed"]
    world.policy["agent-a"] = code_change.REVISE
    await _apply(budget=1)
    assert asked == ["a.f1"]


@pytest.mark.asyncio
async def test_a_repository_another_host_holds_is_skipped(monkeypatch) -> None:
    from contextlib import asynccontextmanager

    from server.memory.store.key_write_lock import LeaseBusy

    async def namespaces():
        return [("o", "code-a"), ("o", "code-b")]

    ran: list[str] = []

    async def recheck(org, cns, budget, result):
        ran.append(cns)

    @asynccontextmanager
    async def lease(name):
        if name == code_link_pass.lock_name("o", "code-a"):
            raise LeaseBusy(name)
        yield

    monkeypatch.setattr(code_links.store, "code_namespaces", namespaces)
    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    monkeypatch.setattr(code_link_pass.repository_locks, "lease", lease)
    monkeypatch.setattr(code_link_recheck, "repo_for_namespace", lambda org, cns: object())
    result = code_link_pass.PassResult()
    await code_link_recheck.recheck_all(result)
    assert ran == ["code-b"] and not result.errors


@pytest.mark.asyncio
async def test_a_repository_whose_recheck_fails_makes_the_pass_partial(monkeypatch) -> None:
    """A repository whose recheck raises keeps its links at the head last checked: the
    pass lists the error, rechecks the next repository, and is a partial failure to the
    supervisor (its failure streak and `loom.worker.partial_failures`), not a clean pass."""
    import itertools
    from contextlib import asynccontextmanager

    from server.workers import pass_context

    async def namespaces():
        return [("o", "code-a"), ("o", "code-b")]

    ran: list[str] = []

    async def recheck(org, cns, budget, result):
        ran.append(cns)
        if cns == "code-a":
            raise RuntimeError("mirror unreadable")

    @asynccontextmanager
    async def lease(name):
        yield

    monkeypatch.setattr(code_links.store, "code_namespaces", namespaces)
    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    monkeypatch.setattr(code_link_pass.repository_locks, "lease", lease)
    monkeypatch.setattr(code_link_recheck, "repo_for_namespace", lambda org, cns: object())
    monkeypatch.setattr(code_link_recheck, "_passes", itertools.count())
    result = code_link_pass.PassResult()
    ctx = pass_context.begin("memory_code_links")
    try:
        await code_link_recheck.recheck_all(result)
    finally:
        pass_context.clear()
    assert ran == ["code-a", "code-b"]
    assert result.errors == ["recheck o/code-a: mirror unreadable"]
    assert ctx.count == 1
    assert ctx.first() == ("code-a:recheck", "RuntimeError", "mirror unreadable")


@pytest.mark.asyncio
async def test_a_repository_whose_mirror_is_not_on_this_host_is_skipped_not_failed(
    monkeypatch,
) -> None:
    """Every step of a recheck reads the mirror. A host without one takes no lease and
    rechecks nothing of that repository: the pass names it and why, rechecks the next,
    and is a clean pass to the supervisor. So does the recheck `code.refresh` asks for.
    The links stay at the head last checked, which `memory_links_behind` reads."""
    import itertools
    from contextlib import asynccontextmanager

    from server.workers import pass_context

    gap = "no_git_history: this host keeps no git mirrors (LOOM_GIT_HISTORY=none)"

    async def namespaces():
        return [("o", "code-a"), ("o", "code-b")]

    async def mirror_gap(org, cns):
        return gap if cns == "code-a" else ""

    ran: list[str] = []
    leased: list[str] = []

    async def recheck(org, cns, budget, result):
        ran.append(cns)

    @asynccontextmanager
    async def lease(name):
        leased.append(name)
        yield

    monkeypatch.setattr(code_links.store, "code_namespaces", namespaces)
    monkeypatch.setattr(code_links.code, "mirror_gap", mirror_gap)
    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    monkeypatch.setattr(code_link_pass.repository_locks, "lease", lease)
    monkeypatch.setattr(code_link_recheck, "repo_for_namespace", lambda org, cns: object())
    monkeypatch.setattr(code_link_recheck, "_passes", itertools.count())
    monkeypatch.setattr(settings, "memory_code_links_enabled", True)
    result = code_link_pass.PassResult()
    ctx = pass_context.begin("memory_code_links")
    try:
        await code_link_recheck.recheck_all(result)
    finally:
        pass_context.clear()
    assert ran == ["code-b"] and leased == [code_link_pass.lock_name("o", "code-b")]
    assert result.skipped == [f"recheck o/code-a: {gap}"] and not result.errors
    assert result.as_dict()["skipped"] == result.skipped and ctx.count == 0
    refreshed = await code_link_recheck.recheck_repository("o", "code-a")
    assert refreshed is not None and refreshed.skipped == result.skipped
    assert ran == ["code-b"] and len(leased) == 1


@pytest.mark.asyncio
async def test_links_of_a_repository_no_longer_configured_are_left_alone(monkeypatch) -> None:
    async def namespaces():
        return [("o", "code-gone"), ("o", "code-a")]

    ran: list[str] = []

    async def recheck(org, cns, budget, result):
        ran.append(cns)

    monkeypatch.setattr(code_links.store, "code_namespaces", namespaces)
    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    configured = {"code-a"}
    monkeypatch.setattr(
        code_link_recheck,
        "repo_for_namespace",
        lambda org, cns: object() if cns in configured else None,
    )
    result = code_link_pass.PassResult()
    await code_link_recheck.recheck_all(result)
    assert ran == ["code-a"] and not result.errors


@pytest.mark.asyncio
async def test_one_repository_is_rechecked_now_with_no_judgement(monkeypatch) -> None:
    """What `code.refresh` runs after its pass: the repository's recheck under its lease,
    judging nothing, and nothing at all where the link worker would recheck nothing."""
    from contextlib import asynccontextmanager

    from server.memory.store.key_write_lock import LeaseBusy

    async def namespaces():
        return [("o", "code-a"), ("o", "code-held")]

    ran: list[tuple[str, int]] = []
    held: list[str] = []

    async def recheck(org, cns, budget, result):
        ran.append((cns, budget.judgements))
        result.rechecked += 1

    @asynccontextmanager
    async def lease(name):
        if name == code_link_pass.lock_name("o", "code-held"):
            raise LeaseBusy(name)
        held.append(name)
        yield

    monkeypatch.setattr(code_links.store, "code_namespaces", namespaces)
    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    monkeypatch.setattr(code_link_pass.repository_locks, "lease", lease)
    result = await code_link_recheck.recheck_repository("o", "code-a")
    assert result is not None and result.rechecked == 1
    assert ran == [("code-a", 0)] and held == [code_link_pass.lock_name("o", "code-a")]
    with pytest.raises(LeaseBusy):  # another pass is checking it
        await code_link_recheck.recheck_repository("o", "code-held")
    # no memory links to it, or links are off: no lease taken, nothing read of it
    assert await code_link_recheck.recheck_repository("o", "code-b") is None
    monkeypatch.setattr(settings, "memory_code_links_enabled", False)
    assert await code_link_recheck.recheck_repository("o", "code-a") is None
    assert ran == [("code-a", 0)] and len(held) == 1


def test_decorators_and_template_heads_are_part_of_the_definition() -> None:
    from server.code.app.memory_links import file_definitions

    py = b"""import functools


@functools.lru_cache(
    maxsize=128,
)
def cached():
    return 1


x = [1]
def plain():
    return 2
"""
    defs = {d.name: d for d in file_definitions("m.py", py)}
    assert (defs["cached"].start_line, defs["plain"].start_line) == (4, 12)
    off = {d.name: d for d in file_definitions("m.py", py.replace(b"128", b"0"))}
    assert off["cached"].body_hash != defs["cached"].body_hash
    assert off["plain"].body_hash == defs["plain"].body_hash
    cpp = b"namespace a {\ntemplate <int N = 1>\nint f() { return N; }\n}\n"
    (f,) = [d for d in file_definitions("m.cpp", cpp) if d.name == "f"]
    (g,) = [d for d in file_definitions("m.cpp", cpp.replace(b"N = 1", b"N = 2")) if d.name == "f"]
    assert f.start_line == 2 and f.body_hash != g.body_hash


@pytest.mark.asyncio
async def test_a_mirror_git_cannot_read_raises_and_a_missing_file_does_not(tmp_path) -> None:
    from server.code.app.index.gitrepo import GitError, file_at

    git, _ = _repo(tmp_path)
    (tmp_path / "a.py").write_text("x = 1\n")
    git("add", ".")
    git("commit", "-q", "-m", "one")
    head, gd = git("rev-parse", "HEAD"), str(tmp_path / ".git")
    assert await file_at(gd, head, "a.py") == b"x = 1\n"
    assert await file_at(gd, head, "gone.py") is None
    with pytest.raises(GitError):
        await file_at(str(tmp_path / "nowhere"), head, "a.py")
    with pytest.raises(GitError):
        await file_at(gd, "0" * 40, "a.py")


@pytest.mark.asyncio
async def test_a_directory_or_submodule_at_a_path_is_no_file(tmp_path) -> None:
    from server.code.app.index.gitrepo import file_at

    git, commit = _repo(tmp_path)
    first = commit({"lib/b.py": "y = 2\n"})
    git("update-index", "--add", "--cacheinfo", f"160000,{first},sub")
    git("commit", "-q", "-m", "submodule")
    head, gd = git("rev-parse", "HEAD"), str(tmp_path / ".git")
    assert await file_at(gd, head, "lib/b.py") == b"y = 2\n"
    assert await file_at(gd, head, "lib") is None
    assert await file_at(gd, head, "sub") is None


@pytest.mark.asyncio
async def test_a_recheck_cut_short_resumes_after_the_last_path_it_wrote(monkeypatch) -> None:
    paths = [f"src/f{i:03d}.py" for i in range(2 * anchor_follow._PATHS_PER_WRITE + 5)]
    rows = [_full({"path": p, "qualified_name": "f", "memory_id": p}) for p in paths]
    cursor: dict[str, str] = {}
    seen: list[str] = []

    async def kept_paths(org, cns, checked, head):
        return {p: p for p in paths}

    async def for_code(org, cns, *, paths=None, states=None, **kw):
        return [] if states else rows

    async def recheck(subject, org, cns, part, changed, head, files):
        seen.extend(a["path"] for a in part)
        if len(seen) > anchor_follow._PATHS_PER_WRITE:
            raise TimeoutError("the pass deadline")
        return []

    async def get(name, *, namespace):
        return cursor.get(name, "")

    async def put(name, value, *, namespace):
        cursor[name] = value

    async def nothing(*a, **k):
        return []

    monkeypatch.setattr(code_links.code, "kept_paths", kept_paths)
    _stub_reads(monkeypatch, for_code)
    monkeypatch.setattr(code_links.store, "lost", _none_lost)
    monkeypatch.setattr(anchor_follow, "_recheck", recheck)
    monkeypatch.setattr(code_link_recheck, "_current_moves", nothing)
    monkeypatch.setattr(code_link_recheck, "_write_moves", nothing)
    monkeypatch.setattr(code_links.code, "link_cursor", get)
    monkeypatch.setattr(code_links.code, "set_link_cursor", put)
    files = code_link_pass.repo_reads("o", "code-a")
    with pytest.raises(TimeoutError):
        await anchor_follow.follow(
            MEMORY_LINKS, "o", "code-a", "c1", "c2", files, code_link_pass.PassResult()
        )
    first = list(seen)
    seen.clear()
    monkeypatch.setattr(anchor_follow, "_recheck", lambda *a, **_: _record(seen, a[3]))
    await anchor_follow.follow(
        MEMORY_LINKS, "o", "code-a", "c1", "c2", files, code_link_pass.PassResult()
    )
    # the first part was written: the next pass starts after it, and ends clean
    assert seen == paths[anchor_follow._PATHS_PER_WRITE :] and first[0] == paths[0]
    assert cursor["recheck/o/code-a"] == ""


async def _record(seen: list[str], part: list[dict[str, Any]]) -> list[Any]:
    seen.extend(a["path"] for a in part)
    return []


@pytest.mark.asyncio
async def test_a_finished_sweep_waits_before_its_next_cycle(monkeypatch) -> None:
    import time

    pages: list[Any] = []

    async def sweep_page(after, limit, *, table):
        pages.append(after)
        return None, 0

    monkeypatch.setattr(code_links.store, "sweep_page", sweep_page)
    done, _ = await code_links.sweep_unlinkable({}, 10, code_link_pass.PassResult())
    assert pages == [None] and "done_at" in done
    assert await code_links.sweep_unlinkable(done, 10, code_link_pass.PassResult()) == (done, 0)
    stale = {"done_at": time.time() - settings.memory_code_links_sweep_interval_s - 1}
    await code_links.sweep_unlinkable(stale, 10, code_link_pass.PassResult())
    assert pages == [None, None]


@pytest.mark.asyncio
async def test_new_fingerprint_rules_rehash_links_from_their_own_commits(monkeypatch) -> None:
    from server.code.domain.anchor import Definition
    from server.code.domain.declaration import fingerprint_version

    def link(state: str) -> dict[str, Any]:
        return _full(
            {
                "org": "o",
                "code_namespace": "code-a",
                "path": "src/a.py",
                "qualified_name": "a::f",
                "anchored_name": "a::f",
                "anchored_path": "src/a.py",
                "anchored_commit": "c0" if state == "changed" else "c1",
                "checked_commit": "c2",
                "anchored_hash": "old1",
                "checked_hash": "old2",
                "body_hash": "old1" if state == "changed" else "old2",
                "state": state,
                "memory_id": state,
                "version": 7,
                "fingerprint_version": "0-old",
            }
        )

    async def stale(org, cns, version, *, after, limit):
        assert version == fingerprint_version() and after is None
        return [link("fresh"), link("changed")], None

    # c1 and c2 hold the same code; c0 older code
    async def defs(commit, path, qn):
        return [Definition(path, qn, "f", body_hash="new-c0" if commit == "c0" else "new-c2")]

    written: list[dict[str, Any]] = []

    async def insert(rows):
        written.extend(rows)

    monkeypatch.setattr(code_links.store, "stale_fingerprints", stale)
    monkeypatch.setattr(code_links.store, "insert", insert)
    files = code_link_pass.repo_reads("o", "code-a")
    monkeypatch.setattr(files, "defs", defs)
    await code_link_rehash.refingerprint("o", "code-a", files, code_link_pass.PassResult())
    fresh, changed = written
    # an unchanged link's baseline is its checked text; a changed one's its anchored text
    assert (fresh["body_hash"], fresh["checked_hash"]) == ("new-c2", "new-c2")
    assert (changed["body_hash"], changed["checked_hash"]) == ("new-c0", "new-c2")
    assert {r["fingerprint_version"] for r in written} == {fingerprint_version()}
    assert fresh["state"] == "fresh" and changed["state"] == "changed"


@pytest.mark.asyncio
async def test_a_missing_link_named_in_a_changed_file_and_every_unresolved_one_are_rechecked(
    monkeypatch,
) -> None:
    from server.code.domain.anchor import Definition

    lost = [
        _full({"path": "src/A.cpp", "qualified_name": "DB::fetch_rows", "memory_id": "m1"}),
        _full({"path": "src/C.cpp", "qualified_name": "DB::other_rows", "memory_id": "m2"}),
    ]
    lost = [a | {"state": "missing"} for a in lost]
    # an unresolved link is rechecked every pass: a rival candidate may go anywhere
    lost.append(
        _full(
            {
                "path": "src/D.cpp",
                "qualified_name": "DB::d",
                "memory_id": "m3",
                "state": "unresolved",
            }
        )
    )

    async def read_lost(org, cns, *, days):
        assert days == anchor_follow._LOST_SEARCHED_DAYS
        return lost

    async def candidates(org, cns, *, names):
        return [Definition("src/B.cpp", "DB::fetch_rows", "fetch_rows")]

    monkeypatch.setattr(code_links.store, "lost", read_lost)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    found = await anchor_follow._lost(MEMORY_LINKS, "o", "code-a", {"src/B.cpp"})
    assert [a["memory_id"] for a in found] == ["m3", "m1"]


@pytest.mark.asyncio
async def test_a_hash_whose_code_is_gone_is_cleared_and_every_page_is_rehashed(
    monkeypatch,
) -> None:
    from server.code.domain.declaration import fingerprint_version

    def link(mid: str, state: str, body: str, checked: str) -> dict[str, Any]:
        return _full(
            {
                "org": "o",
                "code_namespace": "code-a",
                "path": "src/a.py",
                "qualified_name": "a::f",
                "anchored_name": "a::f",
                "anchored_path": "src/a.py",
                "anchored_commit": "c1",
                "checked_commit": "c2",
                "anchored_hash": "old-a",
                "checked_hash": checked,
                "body_hash": body,
                "state": state,
                "memory_id": mid,
                "version": 1,
                "fingerprint_version": "0-old",
            }
        )

    pages = [
        [link("m1", "missing", "old-a", "old-a"), link("m2", "missing", "old-a", "old-c")],
        [link("m3", "unresolved", "old-a", "old-c")],
    ]

    starts: list[Any] = []

    async def stale(org, cns, version, *, after, limit):
        starts.append(after)
        return pages.pop(0), ("m1",) if pages else None

    async def defs(commit, path, qn):
        return []  # neither commit has the code any more

    written: list[dict[str, Any]] = []

    async def insert(rows):
        written.extend(rows)

    monkeypatch.setattr(code_links.store, "stale_fingerprints", stale)
    monkeypatch.setattr(code_links.store, "insert", insert)
    monkeypatch.setattr(code_link_rehash, "_REFINGERPRINT_PAGE", 2)
    files = code_link_pass.repo_reads("o", "code-a")
    monkeypatch.setattr(files, "defs", defs)
    result = code_link_pass.PassResult()
    await code_link_rehash.refingerprint("o", "code-a", files, result)
    # a link that last matched its baseline adopts what the next check finds; one that
    # had changed keeps a baseline no fingerprint matches, whatever it reads now
    assert {r["memory_id"]: r["body_hash"] for r in written} == {
        "m1": "",
        "m2": NO_BASELINE,
        "m3": NO_BASELINE,
    }
    assert {r["fingerprint_version"] for r in written} == {fingerprint_version()}
    assert result.errors == []
    assert starts == [None, ("m1",)]  # each page starts at the last one's end


@pytest.mark.asyncio
async def test_stale_links_read_only_repositories_the_caller_may_read(monkeypatch) -> None:
    asked: dict[str, Any] = {}

    async def stale_of_served(org, ns, states, memory_keys, **kw):
        asked.update(kw, states=states, keys=memory_keys)
        return [{"memory_key": "k"}]

    async def readable(org, nss):
        return {n for n in nss if n != "code-secret"}

    cfgs = [
        SimpleNamespace(org="o", repo="acme/a", git_remote="", namespace="code-a"),
        SimpleNamespace(org="x", repo="acme/x", git_remote="", namespace="code-x"),
        SimpleNamespace(org="o", repo="acme/s", git_remote="", namespace="code-secret"),
    ]
    monkeypatch.setattr(code_links.store, "stale_of_served", stale_of_served)
    monkeypatch.setattr(code_link_reads, "readable_namespaces", readable)
    monkeypatch.setattr(code_link_reads, "configured_repos", lambda: cfgs)
    monkeypatch.setattr(code_link_reads, "repo_tag", lambda r: f"repo:{r}")
    monkeypatch.setattr(
        code_link_reads.code, "trunk_namespace", lambda org, ns: "" if ns == "ns" else ns
    )
    assert await code_link_reads.stale_links("o", "ns", ["k"], limit=3) == [{"memory_key": "k"}]
    assert asked["states"] == ["changed", "unresolved", "missing"] and asked["keys"] == ["k"]
    assert asked["trunk"] == "" and asked["readable"] == ["code-a"] and asked["limit"] == 3
    assert asked["tag_namespaces"] == [("repo:acme/a", "code-a"), ("repo:acme/s", "code-secret")]
    # the states asked for, under the same scope
    await code_link_reads.stale_links("o", "ns", limit=3, states=("moved",))
    assert asked["states"] == ["moved"] and asked["readable"] == ["code-a"]
    monkeypatch.setattr(code_link_reads, "readable_namespaces", lambda org, nss: _async(set()))
    assert await code_link_reads.stale_links("o", "ns", limit=3) == []  # nothing readable


async def _async(value: Any) -> Any:
    return value


@pytest.mark.asyncio
async def test_stale_links_read_served_heads_and_only_the_columns_they_need() -> None:
    from server.memory.store import code_links as store

    class _Rec:
        sql = ""
        params: Any = None

        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            self.sql, self.params = sql, params
            return []

    ch = _Rec()
    kw: dict[str, Any] = {
        "trunk": "",
        "tag_namespaces": [],
        "readable": ["c"],
        "limit": 0,
    }
    assert await store.stale_of_served("o", "ns", ["missing"], ["k"], ch=ch, **kw) == []
    assert "SELECT *" not in ch.sql and "value" not in ch.sql
    assert "status IN ('active', 'conflicted')" in ch.sql and "tombstoned_at IS NULL" in ch.sql
    assert ch.sql.count("memory_key IN {mks:Array(String)}") == 2 and ch.params["mks"] == ["k"]
    assert "ORDER BY l.checked_at DESC" in ch.sql and ch.params["lim"] == 1  # the count rides it
    await store.stale_of_served("o", "ns", ["missing"], ch=ch, **kw)
    assert "mks:" not in ch.sql


@pytest.mark.asyncio
async def test_a_memory_get_reads_no_links_where_no_repository_is_configured(monkeypatch) -> None:
    async def for_memories(org, ids):
        raise AssertionError("no link is read")

    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links.code, "code_namespaces", lambda: [])
    assert await code_link_reads.links_of("o", _row("m")) == []


@pytest.mark.asyncio
async def test_a_memory_get_reads_no_links_of_a_memory_naming_no_repository(monkeypatch) -> None:
    async def for_memories(org, ids):
        raise AssertionError("no link is read")

    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links.code, "code_namespaces", lambda: ["code-a"])
    monkeypatch.setattr(code_link_reads, "code_namespace_for", lambda org, ns, tags: "")
    assert await code_link_reads.links_of("o", _row("m")) == []


@pytest.mark.asyncio
async def test_a_change_only_new_rules_see_reads_changed(monkeypatch) -> None:
    from server.code.domain.anchor import Definition

    # fresh under the old rules, which did not see `if True` become `if False`
    a = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "src/a.py",
            "qualified_name": "a::f",
            "anchored_name": "a::f",
            "anchored_path": "src/a.py",
            "anchored_commit": "c1",
            "checked_commit": "c2",
            "anchored_hash": "old",
            "checked_hash": "old",
            "body_hash": "old",
            "state": "fresh",
            "memory_id": "m",
            "version": 1,
        }
    )

    async def defs(commit, path, qn):
        return [
            Definition(
                path, qn, "f", body_hash=f"new-{commit}", shape=Shape(f"shape-{commit}", "", "")
            )
        ]

    files = code_link_pass.repo_reads("o", "code-a")
    monkeypatch.setattr(files, "defs", defs)
    out = await code_link_rehash._rehashed(a, files)
    assert (out["body_hash"], out["checked_hash"]) == ("new-c1", "new-c2")
    assert (out["state"], out["changed_since"]) == ("changed", "c2")


async def _differs_by_commit(commit, path, qn):
    """Another text at every commit."""
    from server.code.domain.anchor import Definition

    return [Definition(path, qn, "f", body_hash=f"new-{commit}")]


async def _same_everywhere(commit, path, qn):
    from server.code.domain.anchor import Definition

    return [Definition(path, qn, "f", body_hash="same")]


@pytest.mark.asyncio
async def test_a_rehash_trusts_the_old_match_once_the_anchored_commit_is_gone(monkeypatch) -> None:
    a = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "src/a.py",
            "qualified_name": "a::f",
            "anchored_name": "a::f",
            "anchored_path": "src/a.py",
            "anchored_commit": "rewritten",
            "checked_commit": "c2",
            "body_hash": "old",
            "checked_hash": "old",
            "state": "fresh",
        }
    )

    async def has(commit):
        return commit != "rewritten"

    files = code_link_pass.repo_reads("o", "code-a")
    monkeypatch.setattr(files, "has", has)
    monkeypatch.setattr(files, "defs", _differs_by_commit)
    out = await code_link_rehash._rehashed(a, files)
    assert out["body_hash"] == out["checked_hash"] == "new-c2" and "state" not in out


def _changed_link(**change: Any) -> dict[str, Any]:
    """A link the old rules read changed, with a correction judged for it."""
    return (
        _full(
            {
                "org": "o",
                "namespace": "ns",
                "code_namespace": "code-a",
                "path": "src/a.py",
                "qualified_name": "a::f",
                "anchored_name": "a::f",
                "anchored_path": "src/a.py",
                "anchored_commit": "c1",
                "checked_commit": "c2",
                "body_hash": "old-1",
                "checked_hash": "old-2",
                "judged_hash": "old-2",
                "suggestion": "`f` returns two",
                "policy_due": 1,
                "state": "changed",
                "changed_since": "c2",
            }
        )
        | change
    )


async def _refingerprinted(monkeypatch, row, policies, defs, has=None) -> dict[str, Any]:
    """`row` as one re-hash pass writes it, its namespace under `policies`."""

    async def stale(org, cns, version, *, after, limit):
        return [row], None

    async def policies_of(org, nss):
        return policies

    written: list[dict[str, Any]] = []

    async def insert(rows):
        written.extend(rows)

    monkeypatch.setattr(code_links.store, "stale_fingerprints", stale)
    monkeypatch.setattr(code_links.store, "code_change_policies", policies_of)
    monkeypatch.setattr(code_links.store, "insert", insert)
    files = code_link_pass.repo_reads("o", "code-a")
    monkeypatch.setattr(files, "defs", defs)
    if has is not None:
        monkeypatch.setattr(files, "has", has)
    await code_link_rehash.refingerprint("o", "code-a", files, code_link_pass.PassResult())
    (link,) = written
    return link


@pytest.mark.asyncio
@pytest.mark.parametrize(("change", "state"), [({}, "fresh"), ({"path": "src/b.py"}, "moved")])
async def test_a_change_only_old_rules_saw_reads_fresh_again(monkeypatch, change, state) -> None:
    row = _changed_link(memory_id="m", version=1, **change)
    link = await _refingerprinted(monkeypatch, row, {"ns": "revise"}, _same_everywhere)
    assert (link["state"], link["changed_since"], link["body_hash"]) == (state, "", "same")
    assert (link["suggestion"], link["judged_hash"], link["policy_due"]) == ("", "", 0)


@pytest.mark.asyncio
async def test_a_method_its_renamed_class_carried_stays_changed(monkeypatch) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    monkeypatch.setattr(files, "defs", _same_everywhere)
    assert "state" not in await code_link_rehash._rehashed(_changed_link(carried=1), files)


@pytest.mark.asyncio
@pytest.mark.parametrize(("policies", "due"), [({"ns": "revise"}, 1), ({}, 0)])
async def test_a_link_new_rules_read_changed_is_due_under_revise(
    monkeypatch, policies, due
) -> None:
    row = _changed_link(
        memory_id="m", version=1, state="fresh", body_hash="old", checked_hash="old"
    )
    link = await _refingerprinted(monkeypatch, row, policies, _differs_by_commit)
    assert (link["state"], link["policy_due"]) == ("changed", due)


@pytest.mark.asyncio
async def test_a_link_still_changed_keeps_its_due_mark(monkeypatch) -> None:
    row = _changed_link(memory_id="m", version=1, judged_hash="")
    link = await _refingerprinted(monkeypatch, row, {"ns": "revise"}, _differs_by_commit)
    assert (link["state"], link["policy_due"]) == ("changed", 1)


@pytest.mark.asyncio
async def test_a_judged_link_is_due_again_after_a_re_hash(monkeypatch) -> None:
    row = _changed_link(policy_due=0, memory_id="m", version=1)
    link = await _refingerprinted(monkeypatch, row, {"ns": "revise"}, _differs_by_commit)
    assert (link["state"], link["judged_hash"], link["policy_due"]) == ("changed", "", 1)


@pytest.mark.asyncio
async def test_a_missing_link_is_rehashed_from_the_commit_it_was_last_read_at(monkeypatch) -> None:
    from server.code.domain.anchor import Definition

    # missing at the head: its row keeps c2, the commit that last had the code
    a = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "src/a.py",
            "qualified_name": "a::f",
            "anchored_name": "a::f",
            "anchored_path": "src/a.py",
            "anchored_commit": "c1",
            "checked_commit": "c2",
            "anchored_hash": "old-a",
            "checked_hash": "old-c",
            "body_hash": "old-c",
            "state": "missing",
            "memory_id": "m",
            "version": 1,
        }
    )

    async def defs(commit, path, qn):
        return [Definition(path, qn, "f", body_hash=f"new-{commit}", shape=Shape("same", "", ""))]

    files = code_link_pass.repo_reads("o", "code-a")
    monkeypatch.setattr(files, "defs", defs)
    # a shape the new rules agree on (a rename): rebased on the checked text
    assert await code_link_rehash._rehashed(a, files) == {
        "anchored_hash": "new-c1",
        "checked_hash": "new-c2",
        "body_hash": "new-c2",
        "judged_hash": "",
        "former": [],
    }
    # a judgement, current under the old rules or not, is dropped: they may have missed a
    # change since it was made
    for judged in ("old-c", "older"):
        assert (await code_link_rehash._rehashed(a | {"judged_hash": judged}, files))[
            "judged_hash"
        ] == ""


def _python_re(posix: str) -> str:
    """A POSIX ERE from `edit_pattern` as Python's re reads it."""
    return posix.replace("[:alnum:]", "A-Za-z0-9").replace("[[:space:]]", r"\s")


def _reads(monkeypatch, files, at) -> None:
    """`files` reading through the fake `at`, its names-only reads too."""

    async def names(commit, path):
        found = await at(commit, path)
        return {d.qualified_name for d in found.defs} if found is not None else None

    monkeypatch.setattr(files, "at", at)
    monkeypatch.setattr(files, "names", names)


def _history(monkeypatch, files, commits, renames=None, *, traceable=True) -> None:
    """Answer `files`' history questions from `commits` ((commit, path) -> text; a file
    a commit does not list is not there), the commits in name order; `renames` (old ->
    new) are the range's renames, none that git can tell when not `traceable`."""
    order = sorted({c for c, _ in commits})

    def named(commit, path, name):
        # the lines gitrepo.edits_of's git log -G weighs
        pattern = edit_pattern(name, path)
        text = commits.get((commit, path)) or ""
        found = re.compile(_python_re(pattern)) if pattern else None
        return [line for line in text.splitlines() if not found or found.search(line)]

    async def edits_of(base, head, path, name):
        out, prev = [], base
        for c in (c for c in order if base < c <= head):
            if named(c, path, name) != named(prev, path, name):
                out.append((c, prev))
            prev = c
        return out

    async def touched(base, head):
        now = {p for c, p in commits if c == head}
        return {p for p in now if commits.get((head, p)) != commits.get((base, p))}

    async def renamed_from(base, head, paths):
        if not traceable:
            return None
        return {new: old for old, new in (renames or {}).items() if new in paths and new != old}

    monkeypatch.setattr(files, "edits_of", edits_of)
    monkeypatch.setattr(files, "touched", touched)
    monkeypatch.setattr(files, "renamed_from", renamed_from)


def _file(path: str, src: str) -> Any:
    from server.code.app.memory_links import FileAt, file_definitions

    return FileAt(src.split("\n"), file_definitions(path, src.encode()))


@pytest.mark.asyncio
async def test_a_missing_link_is_not_handed_to_a_definition_added_later(monkeypatch) -> None:
    keep = "def keep():\n    return 0\n"
    c1 = keep + "\n\ndef fetch_rows(n):\n    return n + 1\n"
    c3 = keep + "\n\ndef load_rows(n):\n    return n * 2\n"
    commits = {"c1": c1, "c2": keep, "c3": c3}
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        return _file(path, commits[commit])

    async def candidates(org, cns, **kw):
        return []

    _reads(monkeypatch, files, at)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    # deleted at c2: missing, still holding c1, the commit it was last read at
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "m.py",
            "qualified_name": "m::fetch_rows",
            "body_hash": "h",
            "checked_hash": "h",
            "state": "missing",
            "changed_since": "c2",
            "checked_commit": "c1",
            "memory_id": "m1",
            "version": 1,
        }
    )
    moves = await anchor_follow._recheck(
        MEMORY_LINKS, "o", "code-a", [row], anchor_reads.Range("c1", {"m.py": "m.py"}), "c3", files
    )
    assert moves == []  # `load_rows`, added later, is not it


@pytest.mark.asyncio
async def test_code_not_found_keeps_the_commit_it_was_last_read_at(monkeypatch) -> None:
    from server.code.domain.anchor import Link

    written: list[dict[str, Any]] = []

    async def insert(rows):
        written.extend(rows)

    async def revised(links):
        return set()

    monkeypatch.setattr(code_links.store, "insert", insert)
    monkeypatch.setattr(code_link_policy, "revised_namespaces", revised)
    row = _full(
        {
            "org": "o",
            "namespace": "ns",
            "code_namespace": "code-a",
            "path": "m.py",
            "qualified_name": "m::f",
            "checked_commit": "c1",
            "memory_id": "m1",
            "version": 1,
        }
    )
    moves = [
        anchor_rows.Move({**row, "memory_id": state}, Link("m.py", "m::f", "h", state))
        for state in ("missing", "unresolved", "fresh", "changed")
    ]
    await code_link_recheck._write_moves(moves, "c2")
    assert {r["memory_id"]: r["checked_commit"] for r in written} == {
        "missing": "c1",
        "unresolved": "c1",
        "fresh": "c2",
        "changed": "c2",
    }


@pytest.mark.asyncio
async def test_a_search_with_no_linked_hits_reads_no_memory_heads(monkeypatch) -> None:
    asked: list[Any] = []

    async def live_links(org, idents):
        asked.append(idents)
        return []

    async def no_read(*a, **k):
        raise AssertionError("nothing more is read for hits without links")

    monkeypatch.setattr(code_links.store, "live_links", live_links)
    for name in ("served_heads", "code_change_policies"):
        monkeypatch.setattr(code_links.store, name, no_read)
    monkeypatch.setattr(code_link_reads, "readable_namespaces", no_read)
    monkeypatch.setattr(code_links.code, "code_namespaces", lambda: ["code-a"])
    hits = [_hit("k1"), _hit("k2", who=None)]  # the second hit's leg read no identity
    assert await code_link_reads.hit_memories(_search(), hits) == [None, None]
    assert asked == [[("agent-a", "a", "-", "-", "k1")]]
    await code_link_reads.annotate_hits(_search(), hits)
    assert [h.code_state for h in hits] == ["", ""] and len(asked) == 2
    # no repository configured: nothing is read at all
    monkeypatch.setattr(code_links.code, "code_namespaces", lambda: [])
    assert await code_link_reads.hit_memories(_search(), hits) == [None, None]
    assert len(asked) == 2


@pytest.mark.asyncio
async def test_live_links_are_read_by_identity_through_the_key_index() -> None:
    import uuid

    from server.memory.store import code_links as store

    class _Rec:
        def __init__(self) -> None:
            self.sql: list[tuple[str, Any]] = []

        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            self.sql.append((sql, params))
            return [{"memory_id": uuid.UUID(int=1), "memory_key": "k"}]

    ch = _Rec()
    assert await store.live_links("o", [], ch=ch) == [] and not ch.sql
    ident = ("n", "a", "-", "-", "k")
    (row,) = await store.live_links("o", [ident, ident], ch=ch)
    assert row["memory_id"] == str(uuid.UUID(int=1))
    ((sql, params),) = ch.sql
    assert params["ids"] == [ident] and params["mks"] == ["k"]  # the memory_key index narrows
    assert "FINAL WHERE tombstoned_at IS NULL" in sql


def test_links_off_never_hide_a_memory(monkeypatch) -> None:
    from server.settings import settings

    memory = {"namespace": "ns", "pinned": 0, "lock_mode": "", "verified_by": "", "sha": ""}
    gone = [{"state": "missing", "complete": 1}]
    assert code_link_reads._hidden(memory, gone, {})
    monkeypatch.setattr(settings, "memory_code_links_enabled", False)
    assert not code_link_reads._hidden(memory, gone, {})


@pytest.mark.asyncio
async def test_a_resumed_recheck_reads_the_links_a_cut_pass_already_moved(monkeypatch) -> None:
    read: list[Any] = []

    async def kept_paths(org, cns, checked, head):
        return {"a.py": "b.py", "gone.py": ""}

    async def for_code(org, cns, *, paths=None, states=None, **kw):
        read.append(paths)
        return []

    async def get(name, *, namespace):
        return ""

    async def put(name, value, *, namespace):
        return None

    monkeypatch.setattr(code_links.code, "kept_paths", kept_paths)
    _stub_reads(monkeypatch, for_code)
    monkeypatch.setattr(code_links.store, "lost", _none_lost)
    monkeypatch.setattr(code_links.code, "link_cursor", get)
    monkeypatch.setattr(code_links.code, "set_link_cursor", put)
    await anchor_follow.follow(
        MEMORY_LINKS,
        "o",
        "code-a",
        "c0",
        "h2",
        code_link_pass.repo_reads("o", "code-a"),
        code_link_pass.PassResult(),
    )
    assert read[0] == ["a.py", "b.py", "gone.py"]


def _repository(monkeypatch, *, head: str, checked: str, cursor: str, diffs: dict) -> Any:
    """A repository at `head`, checked at `checked`, with the recheck cursor `cursor`
    and `diffs` (from, to) -> kept paths; the state it ends in, and what was rechecked."""
    state: dict[str, Any] = {"checked": checked, "cursor": cursor, "rechecked": [], "read": []}

    async def nothing(*a, **k):
        return []

    async def kept_paths(org, cns, base, to):
        return diffs[(base, to)]

    async def for_code(org, cns, *, paths=None, states=None, **kw):
        if states:
            return []
        state["read"].append(paths)
        return [_full({"path": p, "qualified_name": "m::f", "memory_id": p}) for p in paths or []]

    async def recheck(subject, org, cns, part, changed, at, files):
        state["rechecked"].append((at, [a["path"] for a in part]))
        return []

    async def get(name, *, namespace):
        return state["cursor"]

    async def put(name, value, *, namespace):
        state["cursor"] = value

    async def indexed_head(org, cns):
        return head

    async def checked_head(org, cns, *, mark):
        return state["checked"]

    async def set_checked_head(org, cns, at, *, mark):
        state["checked"] = at

    for module, name in (
        (code_link_recheck, "_recheck_pending"),
        (code_link_recheck, "_write_moves"),
        (code_link_recheck, "_current_moves"),
        (anchor_follow, "retry_unparsed"),
        (anchor_follow, "catch_up"),
        (code_link_rehash, "refingerprint"),
        (code_link_policy, "apply_policies"),
    ):
        monkeypatch.setattr(module, name, nothing)
    monkeypatch.setattr(anchor_follow, "_recheck", recheck)
    _stub_reads(monkeypatch, for_code)
    monkeypatch.setattr(code_links.store, "lost", _none_lost)
    for name, fn in (
        ("kept_paths", kept_paths),
        ("link_cursor", get),
        ("set_link_cursor", put),
        ("indexed_head", indexed_head),
        ("checked_head", checked_head),
        ("set_checked_head", set_checked_head),
    ):
        monkeypatch.setattr(code_links.code, name, fn)
    return state


@pytest.mark.asyncio
async def test_a_pass_cut_at_another_head_finishes_there_before_the_next(monkeypatch) -> None:
    # cut at h2 after b.py; h3 has landed since
    state = _repository(
        monkeypatch,
        head="h3",
        checked="c0",
        cursor=json.dumps({"head": "h2", "after": "b.py"}),
        diffs={
            ("c0", "h2"): {"a.py": "a.py", "b.py": "b.py", "c.py": "c.py"},
            ("h2", "h3"): {"a.py": "a.py"},
        },
    )
    await code_link_recheck._recheck_repository(
        "o", "code-a", code_link_pass.Budget(0), code_link_pass.PassResult()
    )
    # h2 resumes after b.py; then h3 is followed from its start
    assert state["rechecked"] == [("h2", ["c.py"]), ("h3", ["a.py"])]
    assert (state["checked"], state["cursor"]) == ("h3", "")


@pytest.mark.asyncio
async def test_a_cut_head_the_mirror_lost_is_dropped_not_followed(monkeypatch) -> None:
    state = _repository(
        monkeypatch,
        head="h3",
        checked="c0",
        cursor=json.dumps({"head": "gone", "after": "b.py"}),
        diffs={("c0", "h3"): {"a.py": "a.py"}},
    )

    async def has(self, commit):
        return commit != "gone"

    monkeypatch.setattr(anchor_reads.RepoReads, "has", has)
    await code_link_recheck._recheck_repository(
        "o", "code-a", code_link_pass.Budget(0), code_link_pass.PassResult()
    )
    # what that pass wrote is in no diff: every link is read again, as after a force-push
    assert state["read"] == [None] and state["checked"] == "h3"


@pytest.mark.asyncio
async def test_a_link_whose_last_read_commit_is_gone_is_unresolved(monkeypatch) -> None:
    async def has(self, commit):
        return False

    monkeypatch.setattr(anchor_reads.RepoReads, "has", has)
    files = code_link_pass.repo_reads("o", "code-a")
    row = _full({"checked_commit": "gone", "path": "m.py", "qualified_name": "m::f"})
    found = await anchor_follow._renamed(files, anchor_reads.link_of(row), row, "m.py", "h3")
    assert found.definition is None and found.uncertain


def _repo(root: Path) -> tuple[Callable[..., str], Callable[[dict[str, str | None]], str]]:
    """A new git repository at `root`, for tests that read real history: `git` (its
    output) and `commit(files)`, which writes them (None deletes one) and commits."""

    def git(*args: str) -> str:
        done = subprocess.run(["git", *args], cwd=root, check=True, capture_output=True, text=True)
        return done.stdout.strip()

    def commit(files: dict[str, str | None]) -> str:
        for name, text in files.items():
            path = root / name
            if text is None:
                path.unlink()
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
        git("add", "-A")
        git("commit", "-q", "-m", "c")
        return git("rev-parse", "HEAD")

    root.mkdir(parents=True, exist_ok=True)
    git("init", "-q", "-b", "main")
    git("config", "user.email", "t@example.com")
    git("config", "user.name", "t")
    return git, commit


def _one_commit_repo(root: Any) -> tuple[str, str]:
    """A repository with one commit under `root`: (its git dir, the commit)."""
    _, commit = _repo(root / "w")
    return str(root / "w" / ".git"), commit({"f.py": "x = 1\n"})


@pytest.mark.asyncio
async def test_the_mirror_tells_a_commit_it_lost_from_a_mirror_it_cannot_read(tmp_path) -> None:
    from server.code.app.index import gitrepo

    git_dir, sha = _one_commit_repo(tmp_path)
    assert await gitrepo.has_commit(git_dir, sha)
    assert not await gitrepo.has_commit(git_dir, "d" * 40)
    with pytest.raises(gitrepo.GitError):
        await gitrepo.has_commit(str(tmp_path / "nowhere"), sha)


@pytest.mark.asyncio
async def test_a_rehash_with_no_baseline_text_left_adopts_the_next_check(
    monkeypatch,
) -> None:
    async def has(self, commit):
        return commit == "c1"  # the anchored commit is still held; the checked one is gone

    monkeypatch.setattr(anchor_reads.RepoReads, "has", has)
    files = code_link_pass.repo_reads("o", "code-a")
    monkeypatch.setattr(files, "defs", _differs_by_commit)
    link = _full(
        {
            "path": "a.py",
            "qualified_name": "a::f",
            "anchored_name": "a::f",
            "anchored_path": "a.py",
            "anchored_commit": "c1",
            "checked_commit": "c2",
            "body_hash": "old",
            "checked_hash": "old",
            "state": "fresh",
        }
    )
    assert (await code_link_rehash._rehashed(link, files))["body_hash"] == "new-c1"
    gone = link | {"anchored_commit": "c0"}  # both lost: the next check finds its baseline
    assert (await code_link_rehash._rehashed(gone, files))["body_hash"] == ""
    changed = gone | {"checked_hash": "older", "state": "changed"}
    assert (await code_link_rehash._rehashed(changed, files))["body_hash"] == NO_BASELINE


@pytest.mark.asyncio
async def test_a_rehash_that_finds_no_anchor_definition_keeps_a_fresh_link_fresh(
    monkeypatch,
) -> None:
    async def has(commit):
        return True

    async def defs(commit, path, qn):
        return [] if commit == "c1" else await _differs_by_commit(commit, path, qn)

    files = code_link_pass.repo_reads("o", "code-a")
    monkeypatch.setattr(files, "has", has)
    monkeypatch.setattr(files, "defs", defs)
    link = _full(
        {
            "path": "a.py",
            "qualified_name": "a::f",
            "anchored_name": "a::f",
            "anchored_path": "a.py",
            "anchored_commit": "c1",
            "checked_commit": "c2",
            "body_hash": "old",
            "checked_hash": "old",
            "state": "fresh",
        }
    )
    out = await code_link_rehash._rehashed(link, files)
    assert out["body_hash"] == "new-c2" and "state" not in out


def _judged_files(monkeypatch, texts: dict[str, str], path: str = "a.ts"):
    """`RepoReads` reading `texts` (commit -> source of `path`), and the judge's calls."""
    from server.memory.app import code_link_judge

    async def at(commit, p):
        return _file(p, texts[commit]) if p == path and commit in texts else None

    async def has(commit):
        return commit in texts

    calls: list[tuple[str, str]] = []

    async def judge(claim, before, after):
        calls.append((before, after))
        return "holds", ""

    files = code_link_pass.repo_reads("o", "code-a")
    _reads(monkeypatch, files, at)
    monkeypatch.setattr(files, "has", has)
    monkeypatch.setattr(code_link_judge, "judge_claim", judge)
    return files, calls


async def _judged(files, claim, link, head, budget) -> Any:
    """`link` judged as the policy judges it: its texts read, then the judge asked."""
    texts = await code_link_policy._texts(files, claim, link, head)
    return texts and await code_link_policy._judge(claim, link, texts, head, budget)


def _judged_link(qn: str, path: str = "a.ts") -> dict[str, Any]:
    return _full(
        {
            "path": path,
            "qualified_name": qn,
            "anchored_commit": "c1",
            "anchored_path": path,
            "anchored_name": qn,
            "state": "changed",
        }
    )


@pytest.mark.asyncio
async def test_a_method_its_renamed_class_carried_is_left_changed(monkeypatch) -> None:
    texts = {
        "c1": "class Reader {\n  f() { return 1; }\n}\n",
        "c2": "class Writer {\n  f() { return 2; }\n}\n",
    }
    files, calls = _judged_files(monkeypatch, texts)
    link = _judged_link("a::Writer::f") | {"carried": 1}
    budget = code_link_pass.Budget(judgements=1)
    assert await _judged(files, "claim", link, "c2", budget) is None
    assert (calls, budget.judgements) == ([], 1)


@pytest.mark.asyncio
async def test_the_judge_reads_an_overload_signature_the_index_does_not_list(monkeypatch) -> None:
    signatures = "export function f(a: number): number;\nexport function f(a: string): string;\n"
    body = "export function f(a: any): any {\n  return a;\n}\n"
    texts = {"c1": signatures + body, "c2": signatures.split("\n")[0] + "\n" + body}
    files, calls = _judged_files(monkeypatch, texts)
    budget = code_link_pass.Budget(judgements=1)
    await _judged(files, "claim", _judged_link("a::f"), "c2", budget)
    ((before, after),) = calls
    assert "f(a: string)" in before and "f(a: string)" not in after


@pytest.mark.asyncio
async def test_the_same_text_on_both_sides_is_not_judged(monkeypatch) -> None:
    from server.code.domain.anchor import Definition

    async def defs(commit, path, qn):
        return [Definition(path, qn, "f", body_hash=f"new-{commit}", shown="int f();")]

    files, calls = _judged_files(monkeypatch, {"c1": "", "c2": ""})
    monkeypatch.setattr(files, "defs", defs)
    budget = code_link_pass.Budget(judgements=1)
    assert await _judged(files, "claim", _judged_link("a::f"), "c2", budget) is None
    assert (calls, budget.judgements) == ([], 1)


@pytest.mark.asyncio
async def test_a_link_the_judge_cannot_read_costs_no_judgement(monkeypatch) -> None:
    async def has(self, commit):
        return False

    monkeypatch.setattr(anchor_reads.RepoReads, "has", has)
    budget = code_link_pass.Budget(judgements=1)
    link = _full({"path": "a.py", "qualified_name": "a::f", "anchored_commit": "gone"})
    assert await _judged(code_link_pass.repo_reads("o", "c"), "claim", link, "h", budget) is None
    assert budget.judgements == 1


@pytest.mark.asyncio
async def test_the_judge_reads_an_overload_that_was_removed(monkeypatch) -> None:
    from server.memory.app import code_link_judge

    texts = {
        "c1": "int f(double a) { return 0; }\n#ifdef FAST\nint f(int a) { return a; }\n#endif\n",
        "c2": "int f(int a) { return a + 1; }\n",
    }

    async def at(commit, path):
        return _file(path, texts[commit])

    async def has(commit):
        return True

    seen = []

    async def judge(claim, before, after):
        seen.append((before, after))
        return "unsure", ""

    files = code_link_pass.repo_reads("o", "code-a")
    _reads(monkeypatch, files, at)
    monkeypatch.setattr(files, "has", has)
    monkeypatch.setattr(code_link_judge, "judge_claim", judge)
    link = _full(
        {
            "path": "a.cpp",
            "qualified_name": "f",
            "anchored_commit": "c1",
            "anchored_path": "a.cpp",
            "anchored_name": "f",
        }
    )
    assert await _judged(files, "claim", link, "c2", code_link_pass.Budget(judgements=1)) is None
    old = (
        "int f(double a) { return 0; }\n\n(selected when: #ifdef FAST)\nint f(int a) { return a; }"
    )
    assert seen == [(old, "int f(int a) { return a + 1; }")]
    # no such definition where it was written: nothing to judge, no judgement spent
    budget = code_link_pass.Budget(judgements=1)
    assert await _judged(files, "claim", link | {"anchored_name": "g"}, "c2", budget) is None
    assert len(seen) == 1 and budget.judgements == 1


@pytest.mark.asyncio
async def test_a_full_recheck_after_a_lost_head_resumes_as_one(monkeypatch) -> None:
    paths = [f"p{i:03d}.py" for i in range(2 * anchor_follow._PATHS_PER_WRITE)]
    state = _repository(
        monkeypatch,
        head="h3",
        checked="c0",
        cursor=json.dumps({"head": "gone", "after": "a.py"}),
        diffs={("c0", "h3"): {"p099.py": "p099.py"}},
    )

    async def every(org, cns, *, paths=None, states=None, **kw):
        listed = paths if paths is not None else [p for p in globals_paths]
        return (
            []
            if states
            else [_full({"path": p, "qualified_name": "m::f", "memory_id": p}) for p in listed]
        )

    globals_paths = paths
    cuts = {"left": 1}

    async def recheck(subject, org, cns, part, changed, at, files):
        state["rechecked"].append((at, [a["path"] for a in part]))
        if len(state["rechecked"]) == 2 and cuts["left"]:
            cuts["left"] -= 1
            raise TimeoutError("the pass deadline")
        return []

    async def has(self, commit):
        return commit != "gone"

    async def no_cover(org, rows, head):
        return None

    _stub_reads(monkeypatch, every)
    monkeypatch.setattr(anchor_follow, "_recheck", recheck)
    monkeypatch.setattr(code_link_recheck, "_write_covered", no_cover)
    monkeypatch.setattr(anchor_reads.RepoReads, "has", has)
    budget, result = code_link_pass.Budget(0), code_link_pass.PassResult()
    with pytest.raises(TimeoutError):
        await code_link_recheck._recheck_repository("o", "code-a", budget, result)
    state["rechecked"].clear()
    await code_link_recheck._recheck_repository("o", "code-a", budget, result)
    # the second pass goes on with every link after the cut, not only the c0..h3 diff
    assert state["rechecked"] == [("h3", paths[anchor_follow._PATHS_PER_WRITE :])]
    assert state["checked"] == "h3"


_ROWS = "def fetch_rows(n):\n    out = []\n    for i in range(n):\n        out.append(i)\n    return out\n"


@pytest.mark.parametrize(
    ("moved_to", "state"),
    [
        ({"pkg/b.py": _ROWS.replace("append(i)", "append(i * 2)")}, "changed"),  # close
        ({"pkg/b.py": "def fetch_rows(n):\n    return {'unrelated': n}\n"}, "unresolved"),
        (
            {
                "pkg/b.py": _ROWS.replace("append(i)", "append(i * 2)"),
                "pkg/c.py": _ROWS.replace("append(i)", "append(i * 3)"),
            },
            "unresolved",  # two may be it
        ),
    ],
)
@pytest.mark.asyncio
async def test_a_function_moved_into_another_module_and_edited(
    monkeypatch, moved_to, state
) -> None:
    from server.code.domain.anchor import Definition

    keep = "def keep():\n    return 0\n"
    commits = {("c1", "pkg/a.py"): _ROWS + "\n\n" + keep, ("c2", "pkg/a.py"): keep}
    commits |= {("c2", p): src for p, src in moved_to.items()}
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [
            Definition(p, p[:-3].replace("/", ".") + "::fetch_rows", "fetch_rows") for p in moved_to
        ]

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": "pkg.a::fetch_rows",
            "body_hash": "h",
            "checked_hash": "h",
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c1",
            "memory_id": "m1",
            "version": 1,
        }
    )
    # the range lists what it added, as git does
    changed = anchor_reads.Range("c1", {"pkg/a.py": "pkg/a.py"} | {p: p for p in moved_to})
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files)
    assert [m.link.state for m in moves] == [state]


_EXPORTS = '__all__ = ["keep"]\n'
_EDITED = _ROWS.replace("append(i)", "append(i * 2)")
# two new definitions in the old file, each close to the old text
_TWO_CLOSE = (
    _ROWS.replace("fetch_rows", "load_rows").replace("append(i)", "append(i + 1)")
    + "\n\n"
    + _ROWS.replace("fetch_rows", "read_rows").replace("append(i)", "append(i + 2)")
)


@pytest.mark.parametrize(
    ("added", "moved_to", "was", "ends"),
    [
        # an export list is new where it was: not it, so the move is still followed
        (_EXPORTS, {"pkg/b.py": _EDITED}, "fresh", [("changed", "pkg/b.py", "pkg.b::fetch_rows")]),
        # new definitions close to it stay in its file: it may be one of them
        (
            _TWO_CLOSE,
            {"pkg/b.py": _EDITED},
            "fresh",
            [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")],
        ),
        # one new definition there has a close text under an unrelated name: it may be it
        (
            _ROWS.replace("fetch_rows", "warm_up").replace("append(i)", "append(i + 1)"),
            {"pkg/b.py": _EDITED},
            "fresh",
            [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")],
        ),
        # the close text is the second declaration of a new name, after a stub
        (
            "def warm_up(n):\n    raise NotImplementedError\n\n\n"
            + _ROWS.replace("fetch_rows", "warm_up").replace("append(i)", "append(i + 1)"),
            {"pkg/b.py": _EDITED},
            "fresh",
            [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")],
        ),
        # deleted beside an added export list, its name nowhere else: unsure, not removed
        (_EXPORTS, {}, "fresh", [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")]),
        # its name is new in another module over an unrelated text: unsure
        (
            _EXPORTS,
            {"pkg/b.py": "def fetch_rows(n):\n    return {'unrelated': n}\n"},
            "fresh",
            [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")],
        ),
        # a link already missing is not handed to it
        (_EXPORTS, {"pkg/b.py": _EDITED}, "missing", []),
    ],
)
@pytest.mark.asyncio
async def test_a_moved_and_edited_function_is_followed_past_unrelated_new_definitions(
    monkeypatch, added, moved_to, was, ends
) -> None:
    from server.code.domain.anchor import Definition

    keep = "def keep():\n    return 0\n"
    commits = {
        ("c1", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c2", "pkg/a.py"): keep + "\n\n" + added,
    }
    commits |= {("c2", p): src for p, src in moved_to.items()}
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [
            Definition(p, p[:-3].replace("/", ".") + "::fetch_rows", "fetch_rows") for p in moved_to
        ]

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": "pkg.a::fetch_rows",
            "body_hash": "h",
            "checked_hash": "h",
            "state": was,
            "changed_since": "" if was == "fresh" else "c2",
            "checked_commit": "c1",
            "memory_id": "m1",
            "version": 1,
        }
    )
    changed = anchor_reads.Range("c1", {"pkg/a.py": "pkg/a.py"} | {p: p for p in moved_to})
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files)
    assert [(m.link.state, m.link.path, m.link.qualified_name) for m in moves] == ends


@pytest.mark.asyncio
async def test_a_link_an_earlier_pass_left_unresolved_is_followed_by_a_later_one(
    monkeypatch,
) -> None:
    from server.code.domain.anchor import Definition

    # c2 moved it to pkg/b.py with an edit and left an export list where it was; the
    # pass at c2 read it unresolved. c3 edits another file.
    left = "def keep():\n    return 0\n\n\n" + _EXPORTS
    commits = {
        ("c1", "pkg/a.py"): _ROWS + "\n\ndef keep():\n    return 0\n",
        ("c2", "pkg/a.py"): left,
        ("c2", "pkg/b.py"): _EDITED,
        ("c3", "pkg/a.py"): left,
        ("c3", "pkg/b.py"): _EDITED,
        ("c3", "pkg/c.py"): "c = 1\n",
    }
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")]

    async def is_ancestor(ancestor, descendant):
        return ancestor <= descendant  # one line of history

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(files, "is_ancestor", is_ancestor)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": "pkg.a::fetch_rows",
            "body_hash": "h",
            "checked_hash": "h",
            "state": "unresolved",
            "changed_since": "c2",
            "checked_commit": "c1",  # a lost link keeps the commit its code was last read at
            "memory_id": "m1",
            "version": 2,
        }
    )
    changed = anchor_reads.Range("c2", {"pkg/c.py": "pkg/c.py"})
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c3", files)
    assert [(m.link.state, m.link.path, m.link.qualified_name) for m in moves] == [
        ("changed", "pkg/b.py", "pkg.b::fetch_rows")
    ]


@pytest.mark.parametrize(
    "theirs",
    [
        _ROWS.replace("append(i)", "append(i + 1)"),  # close text
        "def fetch_rows(db):\n    return db.query('select 1')\n",  # unrelated
    ],
)
@pytest.mark.asyncio
async def test_a_namesake_already_in_another_module_never_takes_a_deleted_function(
    monkeypatch, theirs
) -> None:
    from server.code.domain.anchor import Definition

    keep = "def keep():\n    return 0\n"
    commits = {
        ("c1", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c2", "pkg/a.py"): keep,
        ("c1", "pkg/b.py"): theirs,  # there before the deletion: another definition
        ("c2", "pkg/b.py"): theirs,
    }
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")]

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": "pkg.a::fetch_rows",
            "body_hash": "h",
            "checked_hash": "h",
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c1",
            "memory_id": "m1",
            "version": 1,
        }
    )
    moves = await anchor_follow._recheck(
        MEMORY_LINKS,
        "o",
        "code-a",
        [row],
        anchor_reads.Range("c1", {"pkg/a.py": "pkg/a.py"}),
        "c2",
        files,
    )
    assert [(m.link.state, m.link.path) for m in moves] == [("missing", "pkg/a.py")]
    # and once missing, a later edit of b.py hands it nothing either
    gone = row | {"state": "missing", "changed_since": "c2"}
    commits[("c3", "pkg/b.py")] = theirs + "\n\ndef x():\n    return 1\n"
    later = await anchor_follow._recheck(
        MEMORY_LINKS,
        "o",
        "code-a",
        [gone],
        anchor_reads.Range("c2", {"pkg/b.py": "pkg/b.py"}),
        "c3",
        files,
    )
    assert later == []


@pytest.mark.asyncio
async def test_a_namesake_carried_in_by_a_file_rename_is_not_new(monkeypatch) -> None:
    from server.code.domain.anchor import Definition

    keep = "def keep():\n    return 0\n"
    theirs = _ROWS.replace("append(i)", "append(i + 1)")
    commits = {
        ("c1", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c1", "pkg/c.py"): theirs,  # there at the check, as pkg/c.py
        ("c2", "pkg/a.py"): keep,
        ("c2", "pkg/b.py"): theirs,  # c.py renamed to b.py in the same commit
    }
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")]

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits, {"pkg/c.py": "pkg/b.py"})
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": "pkg.a::fetch_rows",
            "body_hash": "h",
            "checked_hash": "h",
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c1",
            "memory_id": "m1",
            "version": 1,
        }
    )
    kept = {"pkg/a.py": "pkg/a.py", "pkg/c.py": "pkg/b.py"}
    moves = await anchor_follow._recheck(
        MEMORY_LINKS, "o", "code-a", [row], anchor_reads.Range("c1", kept), "c2", files
    )
    assert [(m.link.state, m.link.path) for m in moves] == [("missing", "pkg/a.py")]


async def _recheck_across(
    monkeypatch, commits, state, since, renames=None, checked="c0", traceable=True
) -> list[tuple[str, str]]:
    """A link on pkg/a.py::fetch_rows, last read at `checked`, rechecked at c2 over the
    range from `since` that changed a.py and b.py, with every namesake there at c2;
    `renames` (old -> new) are those from the link's check to c2. Commits run c0..c3."""
    from server.code.domain.anchor import Definition

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def descends(ancestor, descendant):
        return ancestor <= descendant

    async def range_from(base, head):
        return None if renames is None else anchor_reads.Range(base, renames)

    async def candidates(org, cns, *, names=None, qualified_names=None):
        paths = sorted({p for c, p in commits if c == "c2"} - {"pkg/a.py"})
        return [Definition(p, f"pkg.{p[4]}::fetch_rows", "fetch_rows") for p in paths]

    files = code_link_pass.repo_reads("o", "code-a")
    _reads(monkeypatch, files, at)
    monkeypatch.setattr(files, "is_ancestor", descends)
    monkeypatch.setattr(files, "range", range_from)
    _history(monkeypatch, files, commits, renames, traceable=traceable)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": "pkg.a::fetch_rows",
            "body_hash": "h",
            "checked_hash": "h",
            "state": state,
            "changed_since": "",
            "checked_commit": checked,
            "memory_id": "m1",
            "version": 1,
        }
    )
    kept = {"pkg/a.py": "pkg/a.py", "pkg/b.py": "pkg/b.py"}
    changed = anchor_reads.Range(since, kept) if since else None
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files)
    return [(m.link.state, m.link.path) for m in moves]


@pytest.mark.asyncio
async def test_a_namesake_there_when_the_range_starts_is_not_new(monkeypatch) -> None:
    # the link was last written at c0 and this pass covers c1 -> c2 only; b.py's
    # fetch_rows came between, outside the range, while a.py still had its own
    keep = "def keep():\n    return 0\n"
    theirs = _ROWS.replace("append(i)", "append(i + 1)")
    commits = {
        ("c0", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c1", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c1", "pkg/b.py"): theirs,
        ("c2", "pkg/a.py"): keep,
        ("c2", "pkg/b.py"): theirs,
    }
    assert await _recheck_across(monkeypatch, commits, "fresh", "c1") == [("missing", "pkg/a.py")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "found",
    [
        {"pkg/b.py": _ROWS.replace("append(i)", "append(i * 2)"), "pkg/c.py": _ROWS},  # several
        {"pkg/b.py": "def fetch_rows(n):\n    return {'unrelated': n}\n"},  # not close
    ],
    ids=["several", "not-close"],
)
async def test_an_unresolved_link_keeps_its_candidates_over_a_later_range(
    monkeypatch, found
) -> None:
    # fetch_rows left a.py between c0 and c1, an earlier pass left the link unresolved;
    # an unrelated edit to b.py in c1 -> c2 must not make its candidates "already there"
    commits = {("c0", "pkg/a.py"): _ROWS, ("c1", "pkg/a.py"): "", ("c2", "pkg/a.py"): ""}
    for path, src in found.items():
        commits[("c1", path)] = src
        commits[("c2", path)] = src + ("\nX = 1\n" if path == "pkg/b.py" else "")
    assert await _recheck_across(monkeypatch, commits, "unresolved", "c1") == []


_CLOSE_ROWS = _ROWS.replace("append(i)", "append(i * 2)")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("state", "since", "later", "renames", "after"),
    [
        # unresolved at c0 over c.py and d.py; z.py -> b.py came with them, so b.py's
        # namesake was there at the check, and once c.py and d.py go nothing is new
        (
            "unresolved",
            "c1",
            {("c1", "pkg/c.py"): _CLOSE_ROWS, ("c1", "pkg/d.py"): _CLOSE_ROWS},
            {"pkg/a.py": "pkg/a.py", "pkg/z.py": "pkg/b.py"},
            [("missing", "pkg/a.py")],
        ),
        # a full recheck maps the same rename from the link's check
        (
            "fresh",
            "",
            {},
            {"pkg/a.py": "pkg/a.py", "pkg/z.py": "pkg/b.py"},
            [("missing", "pkg/a.py")],
        ),
        # and without a range from the check (a force-push) it cannot tell
        ("fresh", "", {}, None, [("unresolved", "pkg/a.py")]),
    ],
    ids=["unresolved", "full-recheck", "no-range"],
)
async def test_a_namesake_renamed_since_the_check_is_not_new(
    monkeypatch, state, since, later, renames, after
) -> None:
    commits = {
        ("c0", "pkg/a.py"): _ROWS,
        ("c0", "pkg/z.py"): _CLOSE_ROWS,
        ("c1", "pkg/a.py"): "",
        ("c1", "pkg/b.py"): _CLOSE_ROWS,
        ("c2", "pkg/a.py"): "",
        ("c2", "pkg/b.py"): _CLOSE_ROWS + "\nX = 1\n",
    } | later
    found = await _recheck_across(
        monkeypatch, commits, state, since, renames=renames, traceable=renames is not None
    )
    assert found == after


@pytest.mark.asyncio
async def test_a_namesake_there_when_a_newer_link_was_made_is_not_new(monkeypatch) -> None:
    # linked at c1 while the repository was still checked at c0: b.py's fetch_rows was
    # already beside it, so when a.py's goes it is another definition
    commits = {
        ("c0", "pkg/a.py"): _ROWS,
        ("c1", "pkg/a.py"): _ROWS,
        ("c1", "pkg/b.py"): _CLOSE_ROWS,
        ("c2", "pkg/a.py"): "",
        ("c2", "pkg/b.py"): _CLOSE_ROWS,
    }
    found = await _recheck_across(
        monkeypatch, commits, "fresh", "c0", renames={"pkg/a.py": "pkg/a.py"}, checked="c1"
    )
    assert found == [("missing", "pkg/a.py")]


@pytest.mark.asyncio
async def test_a_link_made_at_a_later_head_is_not_rechecked_back_to_this_one(monkeypatch) -> None:
    commits = {("c2", "pkg/a.py"): "", ("c3", "pkg/a.py"): _ROWS}
    assert await _recheck_across(monkeypatch, commits, "fresh", "c1", checked="c3") == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("story", "after"),
    [
        ("deleted", ("missing", "p.py")),
        ("renamed", ("changed", "q.py")),
        ("reverted", ("changed", "p.py")),
    ],
)
async def test_a_link_made_inside_the_range_follows_its_own_commit(
    monkeypatch, tmp_path, story, after
) -> None:
    git, commit = _repo(tmp_path)
    # the repository was checked at B; the memory was linked at C, which the index
    # reached first; B..H does not name p.py (or names only where it went)
    first = "def fetch_rows(n):\n    return n\n"
    edited = "def fetch_rows(n):\n    return n + 1\n"
    base = commit(
        {"keep.py": "def keep():\n    return 0\n"}
        | ({"p.py": first} if story == "reverted" else {})
    )
    made = commit({"p.py": edited})
    if story == "deleted":
        head = commit({"p.py": None})
    elif story == "renamed":
        commit({"p.py": edited.replace("n + 1", "n * 100")})
        git("mv", "p.py", "q.py")
        git("commit", "-q", "-m", "c")
        head = git("rev-parse", "HEAD")
    else:
        head = commit({"p.py": first})
    monkeypatch.setattr(
        code_links.code,
        "repo_for_namespace",
        lambda org, ns: SimpleNamespace(git_dir=str(tmp_path / ".git")),
    )
    linked = await code_links.code.parsed("o", "code-a", made, "p.py")
    (d,) = linked.defs
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "p.py",
            "qualified_name": d.qualified_name,
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": made,
            "memory_id": "m1",
            "version": 1,
        }
    )
    cursor: dict[str, str] = {}
    moves: list[Any] = []

    async def for_code(org, cns, *, paths=None, states=None, checked_commits=None, **kw):
        on_paths = paths is not None and row["path"] in paths
        return [row] if on_paths or made in (checked_commits or []) else []

    async def get(name, *, namespace):
        return cursor.get(name, "")

    async def put(name, value, *, namespace):
        cursor[name] = value

    async def none(*a, **k):
        return []

    async def write(found, at):
        moves.extend(found)

    async def current(org, found):
        return found

    _stub_reads(monkeypatch, for_code)
    monkeypatch.setattr(code_links.store, "lost", _none_lost)
    monkeypatch.setattr(code_links.code, "candidates", none)
    monkeypatch.setattr(code_links.code, "link_cursor", get)
    monkeypatch.setattr(code_links.code, "set_link_cursor", put)
    monkeypatch.setattr(code_link_recheck, "_write_moves", write)
    monkeypatch.setattr(code_link_recheck, "_current_moves", current)
    files = code_link_pass.repo_reads("o", "code-a")
    await anchor_follow.follow(
        MEMORY_LINKS, "o", "code-a", base, head, files, code_link_pass.PassResult()
    )
    assert [(m.link.state, m.link.path) for m in moves] == [after]


@pytest.mark.asyncio
async def test_a_pass_keeps_only_the_files_it_read_last(monkeypatch) -> None:
    reads: list[str] = []

    async def parsed(org, cns, commit, path, **kw):
        reads.append(path)
        return _file(path, "x = 1\n")

    monkeypatch.setattr(code_links.code, "parsed", parsed)
    monkeypatch.setattr(anchor_reads, "_FILES_CACHED", 2)
    files = code_link_pass.repo_reads("o", "code-a")
    for path in ("a.py", "b.py", "a.py", "c.py", "a.py", "b.py"):
        await files.at("c1", path)
    assert reads == ["a.py", "b.py", "c.py", "b.py"]  # a.py, read most, stays


@pytest.mark.asyncio
async def test_an_unresolved_link_follows_its_renamed_file_on_a_later_pass(monkeypatch) -> None:
    keep = "def keep():\n    return 0\n"
    moved = (
        _ROWS.replace("fetch_rows", "load_rows").replace("append(i)", "append(i * 2)")
        + "\n\n"
        + _ROWS.replace("fetch_rows", "load_more_rows").replace("append(i)", "append(i * 3)")
        + "\n\n"
        + keep
    )
    # c0 -> c1 renames a.py to b.py with two edited candidates in it: unresolved, and on
    # b.py now; c1 -> c2 edits only o.py
    commits = {
        ("c0", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c1", "pkg/b.py"): moved,
        ("c2", "pkg/b.py"): moved,
        ("c2", "pkg/o.py"): "X = 1\n",
    }
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def descends(ancestor, descendant):
        return ancestor <= descendant

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return []

    _reads(monkeypatch, files, at)
    monkeypatch.setattr(files, "is_ancestor", descends)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": "pkg.a::fetch_rows",
            "body_hash": "h",
            "checked_hash": "h",
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c0",
            "memory_id": "m1",
            "version": 1,
        }
    )
    renamed = anchor_reads.Range("c0", {"pkg/a.py": "pkg/b.py"})
    (move,) = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], renamed, "c1", files)
    after = move.link
    assert (after.state, after.path, after.checked_path) == ("unresolved", "pkg/b.py", "pkg/a.py")
    # written as the pass writes it: on b.py, still read at a.py at c0
    row |= {"state": after.state, "path": after.path, "checked_path": after.checked_path}
    unrelated = anchor_reads.Range("c1", {"pkg/o.py": "pkg/o.py"})
    assert (
        await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], unrelated, "c2", files)
        == []
    )


@pytest.mark.asyncio
async def test_a_judged_change_that_only_shifted_lines_is_not_due_again(monkeypatch) -> None:
    from dataclasses import replace

    written: list[dict[str, Any]] = []

    async def revised(links):
        return {("o", "n")}

    async def insert(rows):
        written.extend(rows)

    monkeypatch.setattr(code_link_policy, "revised_namespaces", revised)
    monkeypatch.setattr(code_links.store, "insert", insert)
    judged = code_links.store.link_row(
        org="o",
        namespace="n",
        memory_id="m1",
        path="a.py",
        qualified_name="a::f",
        state="changed",
        checked_hash="h2",
        start_line=3,
        end_line=4,
        policy_due=0,
        suggestion="f now returns two",
        version=5,
    )
    shifted = replace(anchor_reads.link_of(judged), start_line=5, end_line=6)
    edited = replace(shifted, checked_hash="h3")
    await code_link_recheck._write_moves(
        [anchor_rows.Move(judged, shifted), anchor_rows.Move(judged, edited)], "c2"
    )
    assert [r["policy_due"] for r in written] == [0, 1]


@pytest.mark.asyncio
async def test_a_pending_name_resolves_by_the_files_its_memory_names(monkeypatch) -> None:
    from threading import get_ident

    from server.code.domain.anchor import Definition, resolve

    reader = "class Reader:\n    def get(self):\n        return 1\n"
    found = [
        Definition("src/reader.py", "src.reader::Reader::get", "get"),
        Definition("tests/fake.py", "tests.fake::Reader::get", "get"),
    ]

    pending = [
        _full({"qualified_name": "Reader.get", "expired": 0, "version": 1, "memory_id": mid})
        for mid in ("m1", "m2", "m3")
    ]

    async def heads(org, ids):
        text = {"value": '"`Reader.get` returns one"', "tags": []}
        return [
            {"mid": "m1", "files": ["src/reader.py"], **text},
            {"mid": "m2", "files": ["src/reader.py"], **text},
            {"mid": "m3", "files": ["tests/fake.py"], **text},
        ]

    main_thread = get_ident()
    resolved = []

    def resolve_match(mention, definitions, hints):
        assert get_ident() != main_thread
        resolved.append(hints)
        return resolve(mention, definitions, hints)

    async def candidates(org, cns, *, names):
        return found

    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        return _file(path, reader)

    monkeypatch.setattr(code_link_recheck, "resolve", resolve_match)
    monkeypatch.setattr(code_links.store, "memory_heads", heads)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    _reads(monkeypatch, files, at)
    moves = await code_link_recheck._resolve_pending(
        "o", "code-a", "c2", files, code_link_pass.PassResult(), pending
    )
    assert [m.link.path for m in moves] == ["src/reader.py", "src/reader.py", "tests/fake.py"]
    assert resolved == [("src/reader.py",), ("tests/fake.py",)]


def test_the_definitions_a_fix_record_changed_wait_whatever_trunk_defines() -> None:
    from server.code.domain.anchor import mentions

    text = (
        "`Request.__init__` in http/request.py indexed the result of `parse_header` in "
        "http/parse.py without a None check. Fixed in `parse_header` in http/parse.py and "
        "`test_empty_header`."
    )
    memory = {"value": json.dumps(text), "tags": ["fix-record", "code", "repo:r1"]}
    by_name = {
        "parse_header": [Definition("http/parse.py", "http.parse::parse_header", "parse_header")],
        "__init__": [Definition("http/request.py", "http.request::Request::__init__", "__init__")],
    }
    files = ["http/request.py", "http/parse.py"]

    def plan(memory: dict[str, Any], linked: list[Any]) -> tuple[list[tuple[str, str]], list[str]]:
        links, waiting, complete = code_links._plan(
            mentions(text),
            by_name,
            files,
            dict(zip(files, files, strict=True)),
            waits=code_links._waits(memory, linked),
        )
        assert complete
        return [(d.path, d.qualified_name) for d in links], waiting

    # Trunk defines `parse_header`, as it was before the session's change: it waits, a
    # name trunk lacks waits though it is not qualified, and the file gets a link.
    cause = ("http/request.py", "http.request::Request::__init__")
    assert plan(memory, []) == (
        [cause, ("http/parse.py", "")],
        ["parse_header", "test_empty_header"],
    )
    # A record rewritten after its change landed is linked like any memory: the change
    # is one event for the record, so a name of it that trunk still lacks does not wait.
    fixed = ("http/parse.py", "http.parse::parse_header")
    linked = [_full({"path": fixed[0], "qualified_name": fixed[1]})]
    assert plan(memory, linked) == ([cause, fixed], [])
    # The same text without the record's tag links what trunk defines.
    assert plan({**memory, "tags": ["code", "repo:r1"]}, []) == ([cause, fixed], [])
    # So does the record at a head that holds the commit it names.
    links, waiting, _ = code_links._plan(
        mentions(text),
        by_name,
        files,
        dict(zip(files, files, strict=True)),
        waits=code_links._waits(memory, [], landed=True),
    )
    assert ([(d.path, d.qualified_name) for d in links], waiting) == ([cause, fixed], [])


@pytest.mark.asyncio
async def test_a_head_holds_a_fix_records_change_when_it_has_the_commit_the_record_names(
    monkeypatch,
) -> None:
    asked: list[tuple[str, str]] = []

    async def descends(org: str, namespace: str, ancestor: str, descendant: str) -> bool:
        asked.append((ancestor, descendant))
        return ancestor == "a" * 40

    monkeypatch.setattr(code_links.code, "descends", descends)

    async def holds(tags: list[str], head: str = "h1") -> bool:
        return await code_links.holds_change("o", "code-a", head, {"tags": tags})

    record = ["fix-record", "code", "session-change"]
    assert await holds([*record, f"change:{'a' * 40}"])
    # a commit the head lacks, or the mirror does not have
    assert not await holds([*record, f"change:{'b' * 40}"])
    assert asked == [("a" * 40, "h1"), ("b" * 40, "h1")]
    # no commit named, no head indexed, a tag that is no commit id: git is not asked
    assert not await holds(record)
    assert not await holds([*record, f"change:{'a' * 40}"], head="")
    assert not await holds([*record, "change:main"])
    # the cause of a record that was not written names the commit too: nothing of it waits
    assert not await holds(["code", "session-change", f"change:{'a' * 40}"])
    assert len(asked) == 2


def test_a_fix_records_change_is_shown_once_one_of_its_names_is_linked() -> None:
    names = frozenset({"parse_header", "test_empty_header"})
    cause = _full({"path": "http/request.py", "qualified_name": "http.request::Request::__init__"})
    file = _full({"path": "http/parse.py", "qualified_name": ""})
    waiting = _full({"path": "", "qualified_name": "parse_header", "state": "pending"})
    assert not code_links.change_shown(names, [cause, file, waiting])
    fixed = _full({"path": "http/parse.py", "qualified_name": "http.parse::parse_header"})
    assert code_links.change_shown(names, [cause, fixed])
    assert not code_links.change_shown(frozenset(), [fixed])


_JSON_TESTS = (
    "import flask\n\n\ndef test_jsonify_uuid_types(app):\n    assert flask.json.dumps(1)\n"
)
_TIMEDELTA_TEST = "\n\ndef test_jsonify_timedelta():\n    assert flask.json.dumps(td) == '60.5'\n"


def _file_link_world(
    monkeypatch, memory: dict[str, Any], commits: dict[str, str], index=(), linked=()
):
    """A memory's file link on its first file, written at c1, in a repository whose
    commits each hold that one file's text; `index` is what the index names elsewhere,
    `linked` the links the memory has beside it. Returns the pass's reads and the
    link's row."""
    from server.code.domain.anchor import cited_fingerprint, cited_names, mentions

    path = memory["files"][0]

    async def at(commit, file):
        return _file(file, commits[commit]) if file == path else None

    async def heads(org, ids):
        return [memory]

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [d for d in index if d.name in (names or [])]

    async def for_memories(org, ids):
        return list(linked)

    files = code_link_pass.repo_reads("o", "code-a")
    _reads(monkeypatch, files, at)
    monkeypatch.setattr(code_links.store, "memory_heads", heads)
    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    cited = cited_names(mentions(json.loads(memory["value"])))
    written = cited_fingerprint(commits["c1"].split("\n"), cited)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": path,
            "body_hash": written,
            "checked_hash": written,
            "anchored_path": path,
            "anchored_commit": "c1",
            "checked_commit": "c1",
            "memory_id": memory["mid"],
            "version": 1,
        }
    )
    return files, row


@pytest.mark.asyncio
async def test_a_file_link_becomes_a_link_to_the_definition_its_memory_names(monkeypatch) -> None:
    # written while the function was not on trunk: the file held none of its names
    path = "tests/test_json.py"
    memory = _row(
        "m1",
        value=json.dumps(f"Added `test_jsonify_timedelta` in {path}; it checks `60.5`."),
        files=[path],
    )
    commits = {"c1": _JSON_TESTS, "c2": _JSON_TESTS + _TIMEDELTA_TEST}
    files, row = _file_link_world(monkeypatch, memory, commits)
    changed = anchor_reads.Range("c1", {path: path})
    (move,) = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files)
    assert (move.link.path, move.link.qualified_name, move.link.state) == (
        path,
        "tests.test_json::test_jsonify_timedelta",
        "fresh",
    )
    assert move.link.body_hash and move.row["anchored_commit"] == "c2"
    assert (move.row["path"], move.row["qualified_name"]) == (path, "")  # the link it replaces

    # a link the memory already has to that definition keeps its own state, and the
    # file link is dropped: none beside a finer link
    held = _full(row | {"qualified_name": move.link.qualified_name, "state": "changed"})
    files, row = _file_link_world(monkeypatch, memory, commits, linked=[held])
    (dropped,) = await anchor_follow._recheck(
        MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files
    )
    assert dropped.row == row and dropped.link is None


@pytest.mark.asyncio
async def test_a_file_link_is_dropped_once_the_pending_name_of_its_memory_is_linked(
    monkeypatch,
) -> None:
    from server.code.domain.anchor import mentions

    path, name = "pkg/mod.py", "pkg.mod::dump_delta"
    claim = "`pkg.mod.dump_delta` returns seconds"
    # a qualified name trunk does not define waits as pending beside the file link
    planned = code_links._plan(mentions(claim), {}, [path], {path: path})
    assert ([d.qualified_name for d in planned[0]], planned[1]) == ([""], ["pkg.mod.dump_delta"])
    src = "def dump(o):\n    return str(o)\n"
    commits = {"c1": src, "c2": src + "\n\ndef dump_delta(o):\n    return o.total_seconds()\n"}
    memory = _row("m1", value=json.dumps(claim), files=[path])
    # the pending name has its definition link: read beside it, the file link goes
    link = {"org": "o", "code_namespace": "code-a", "memory_id": "m1", "path": path}
    resolved = _full(link | {"qualified_name": name, "anchored_path": path, "anchored_name": name})
    files, row = _file_link_world(monkeypatch, memory, commits, linked=[resolved])
    changed = anchor_reads.Range("c1", {path: path})
    (dropped,) = await anchor_follow._recheck(
        MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files
    )
    assert dropped.row == row and dropped.link is None
    written = await _moves_written(monkeypatch, [dropped])
    assert [(r["qualified_name"], r["tombstoned_at"] is None) for r in written] == [("", False)]


@pytest.mark.asyncio
async def test_a_pending_name_that_resolves_drops_the_file_link_beside_it(monkeypatch) -> None:
    from server.code.domain.anchor import Link

    # its page may be read passes after the merge commit was followed: whenever the
    # name resolves, the memory's link to the file its definition is in goes
    link = {"org": "o", "code_namespace": "code-a", "memory_id": "m1", "path": "pkg/mod.py"}
    beside = _full(link)
    kept = [
        _full(link | {"path": "pkg/other.py"}),
        _full(link | {"qualified_name": "pkg.mod::dump"}),
        _full(link | {"code_namespace": "code-b"}),
    ]
    read: list[list[str]] = []

    async def for_memories(org, ids):
        read.append(ids)
        return [beside, *kept]

    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    pending = _full(link | {"path": "", "qualified_name": "pkg.mod.dump_delta"})
    resolved = anchor_rows.Move(pending, Link("pkg/mod.py", "pkg.mod::dump_delta", "h"))
    drops = await code_link_recheck._file_links_beside("o", "code-a", [resolved])
    assert [(m.row, m.link) for m in drops] == [(beside, None)]
    assert await code_link_recheck._file_links_beside("o", "code-a", []) == []
    assert read == [["m1"]]  # nothing resolved: nothing read


@pytest.mark.asyncio
async def test_a_file_link_leaves_a_name_with_the_link_made_for_it(monkeypatch) -> None:
    # `helper` was defined in c.py alone when the memory was linked; a.py now defines one
    memory = _row("m1", value=json.dumps("`helper` returns one"), files=["a.py"])
    commits = {"c1": "from c import helper\n", "c2": "def helper():\n    return 2\n"}
    index = [Definition("c.py", "c::helper", "helper")]
    link = {"org": "o", "code_namespace": "code-a", "memory_id": "m1", "path": "c.py"}
    made = {"anchored_path": "c.py", "anchored_name": "c::helper"}
    changed = anchor_reads.Range("c1", {"a.py": "a.py"})
    # where the link is now does not matter: it followed a rename since
    for now in ("c::helper", "c::helper_v2"):
        held = _full(link | made | {"qualified_name": now})
        files, row = _file_link_world(monkeypatch, memory, commits, index=index, linked=[held])
        (move,) = await anchor_follow._recheck(
            MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files
        )
        # still the file's link, reading the lines that hold the name
        assert (move.link.qualified_name, move.link.state) == ("", "changed")
    # with no link made for the name, the one in the memory's file is linked
    files, row = _file_link_world(monkeypatch, memory, commits, index=index)
    (move,) = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files)
    assert move.link.qualified_name == "a::helper"


async def _moves_written(monkeypatch, moves, revise=()) -> list[dict[str, Any]]:
    """The rows `_write_moves` writes for `moves`, the (org, namespace) pairs in `revise`
    under that policy."""
    written: list[dict[str, Any]] = []

    async def insert(rows):
        written.extend(rows)

    async def revised(links):
        return set(revise)

    monkeypatch.setattr(code_links.store, "insert", insert)
    monkeypatch.setattr(code_link_policy, "revised_namespaces", revised)
    await code_link_recheck._write_moves(moves, "c2")
    return written


@pytest.mark.asyncio
async def test_a_link_that_reads_moved_is_due_for_its_memorys_text(monkeypatch) -> None:
    """Under any policy: the pass that follows a rename or a file's move leaves the link
    due, so its memory's text is planned once, by this pass or the one that resumes it."""
    from server.code.domain.anchor import Link

    at = {"org": "o", "namespace": "ns", "memory_id": "m1", "version": 4}
    at |= {"body_hash": "h1", "checked_hash": "h1", "anchored_path": "m.py"}
    symbol = _full(at | {"path": "m.py", "qualified_name": "m::f", "anchored_name": "m::f"})
    file = _full(at | {"path": "m.py", "qualified_name": ""})
    moves = [
        anchor_rows.Move(symbol, Link("m.py", "m::g", "h1", "moved", checked_hash="h1")),
        anchor_rows.Move(file, Link("n.py", "", "h1", "moved", checked_hash="h1")),
        # its lines shifted: it is where its memory says
        anchor_rows.Move(symbol, Link("m.py", "m::f", "h1", start_line=3, end_line=9)),
    ]
    written = await _moves_written(monkeypatch, moves)
    live = [r for r in written if r["tombstoned_at"] is None]
    assert [(r["path"], r["qualified_name"], r["state"], r["policy_due"]) for r in live] == [
        ("m.py", "m::g", "moved", 1),
        ("n.py", "", "moved", 1),
        ("m.py", "m::f", "fresh", 0),
    ]


@pytest.mark.asyncio
async def test_a_definition_followed_with_its_text_changed_is_due_for_its_memorys_text(
    monkeypatch,
) -> None:
    """Under any policy, as a `moved` link is: its memory's text names the old place
    whatever the body did. One edited where it is stays the `revise` policy's alone, and
    a file link is never kept under a revised text."""
    from server.code.domain.anchor import Link

    at = {"org": "o", "namespace": "ns", "memory_id": "m1", "version": 4, "path": "m.py"}
    at |= {"body_hash": "h1", "checked_hash": "h1", "anchored_path": "m.py"}
    symbol = _full(at | {"qualified_name": "m::f", "anchored_name": "m::f"})
    file = _full(at | {"qualified_name": ""})

    def changed(path: str, name: str, **kw: Any) -> Link:
        return Link(path, name, "h1", "changed", changed_since="c2", checked_hash="h2", **kw)

    moves = [
        anchor_rows.Move(symbol, changed("m.py", "m::g")),  # renamed with an edit
        anchor_rows.Move(symbol, changed("n.py", "n::f")),  # moved with an edit
        anchor_rows.Move(symbol, changed("m.py", "m::K::f", carried=True)),
        anchor_rows.Move(symbol, changed("m.py", "m::f")),  # edited where it is
        anchor_rows.Move(file, changed("n.py", "")),
    ]
    written = await _moves_written(monkeypatch, moves)
    live = [r for r in written if r["tombstoned_at"] is None]
    assert [(r["path"], r["qualified_name"], r["policy_due"]) for r in live] == [
        ("m.py", "m::g", 1),
        ("n.py", "n::f", 1),
        ("m.py", "m::K::f", 1),
        ("m.py", "m::f", 0),
        ("n.py", "", 0),
    ]


@pytest.mark.asyncio
async def test_a_changed_link_due_for_its_memorys_text_stays_due_when_rewritten(
    monkeypatch,
) -> None:
    """A recheck in a caller's request leaves the mark to the link worker: the next one,
    which rewrites the link where it is, keeps it under any policy."""
    from server.code.domain.anchor import Link

    at = {"org": "o", "namespace": "ns", "memory_id": "m1", "version": 4, "path": "m.py"}
    at |= {"qualified_name": "m::g", "state": "changed", "body_hash": "h1", "checked_hash": "h2"}
    shifted = Link("m.py", "m::g", "h1", "changed", changed_since="c1", checked_hash="h2")
    moves = [
        anchor_rows.Move(_full(at | {"policy_due": 1}), shifted),
        anchor_rows.Move(_full(at | {"policy_due": 0}), shifted),  # read, and left
    ]
    written = await _moves_written(monkeypatch, moves)
    assert [r["policy_due"] for r in written] == [1, 0]


@pytest.mark.asyncio
async def test_a_changed_file_link_is_never_due_for_its_policy(monkeypatch) -> None:
    from server.code.domain.anchor import Link

    row = {"org": "o", "namespace": "ns", "path": "m.py", "memory_id": "m1", "version": 4}
    moves = [
        anchor_rows.Move(
            _full(row | {"qualified_name": qn, "body_hash": "h1", "checked_hash": "h1"}),
            Link("m.py", qn, "h1", state="changed", changed_since="c2", checked_hash="h2"),
        )
        for qn in ("", "m::f")
    ]
    written = await _moves_written(monkeypatch, moves, revise=[("o", "ns")])
    # `revise` judges definitions: a file link left due would be read and written for nothing
    assert [(r["qualified_name"], r["policy_due"]) for r in written] == [("", 0), ("m::f", 1)]


@pytest.mark.asyncio
async def test_a_file_link_is_rehashed_from_the_lines_its_memory_cites(monkeypatch) -> None:
    from server.code.domain.anchor import cited_fingerprint

    path = "src/provider.py"
    src = "from http import http_date\n\n\ndef _default(o):\n    return http_date(o)\n"
    edited = src.replace("return http_date(o)", "return http_date(o).lower()")
    memory = _row("m1", value=json.dumps("Dates are serialized by `http_date`."), files=[path])
    commits = {"c0": src.replace("http_date", "format"), "c1": src, "c2": edited, "c3": src}
    files, row = _file_link_world(monkeypatch, memory, commits)
    then, now = (cited_fingerprint(text.split("\n"), ["http_date"]) for text in (src, edited))
    # hashed under other rules, which read no change at c2
    old = row | {"body_hash": "old", "checked_hash": "old", "checked_commit": "c2"}
    old |= {"namespace": "ns", "fingerprint_version": "other"}
    assert await code_link_rehash._file_rehashed(old, ["http_date"], files) == {
        "anchored_hash": then,
        "body_hash": then,
        "checked_hash": now,
        "state": "changed",
        "changed_since": "c2",
    }
    # and a change they read at c3 that these rules do not
    marked = old | {"checked_hash": "old-3", "checked_commit": "c3"}
    marked |= {"state": "changed", "changed_since": "c3"}
    out = await code_link_rehash._file_rehashed(marked, ["http_date"], files)
    assert (out["body_hash"], out["state"], out["changed_since"]) == (then, "fresh", "")
    # a file that is gone stays gone, its hashes those of the commit it was last read at
    out = await code_link_rehash._file_rehashed(old | {"state": "missing"}, ["http_date"], files)
    assert out == {"anchored_hash": then, "body_hash": then, "checked_hash": now}
    # one written at c0 against no cited line, which took c1's: they stay its baseline
    took = marked | {"anchored_commit": "c0", "baseline_commit": "c1", "baseline_path": path}
    took |= {"checked_commit": "c2"}
    out = await code_link_rehash._file_rehashed(took, ["http_date"], files)
    assert (out["anchored_hash"], out["body_hash"], "state" in out) == ("", then, False)
    # one stored with no hash, written at c0 and last read at c1, takes c1's lines and
    # names their commit: re-hashed again once c2 changed it, it keeps them
    bare = old | {"body_hash": "", "checked_hash": "", "anchored_commit": "c0"}
    bare |= {"checked_commit": "c1"}
    out = await code_link_rehash._file_rehashed(bare, ["http_date"], files)
    assert (out["body_hash"], out["baseline_commit"], out["baseline_path"]) == (then, "c1", path)
    again = bare | out | {"state": "changed", "checked_hash": now, "checked_commit": "c2"}
    out = await code_link_rehash._file_rehashed(again, ["http_date"], files)
    assert (out["body_hash"], out["checked_hash"], "state" in out) == (then, now, False)

    async def stale(org, cns, version, *, after, limit):
        return [old | {"body_hash": "", "checked_hash": ""}], None  # one that holds no hash

    async def policies(org, nss):
        return {"ns": "revise"}

    written: list[dict[str, Any]] = []

    async def insert(rows):
        written.extend(rows)

    monkeypatch.setattr(code_links.store, "stale_fingerprints", stale)
    monkeypatch.setattr(code_links.store, "code_change_policies", policies)
    monkeypatch.setattr(code_links.store, "insert", insert)
    await code_link_rehash.refingerprint("o", "code-a", files, code_link_pass.PassResult())
    (link,) = written  # the names are the memory's; a file link is not due under `revise`
    assert (link["body_hash"], link["checked_hash"], link["state"]) == (then, now, "changed")
    assert (link["policy_due"], link["fingerprint_version"]) == (0, fingerprint_version())

    # the commit it was written at went with a rewrite: one that matched takes the
    # lines last read, a changed one stays changed
    async def has(commit):
        return commit != "c1"

    monkeypatch.setattr(files, "has", has)
    out = await code_link_rehash._file_rehashed(old, ["http_date"], files)
    assert (out["body_hash"], out["checked_hash"], "state" in out) == (now, now, False)
    out = await code_link_rehash._file_rehashed(marked, ["http_date"], files)
    assert (out["body_hash"], "state" in out) == (NO_BASELINE, False)

    # the commit it was last read at went instead: lines that cannot be read are no
    # edit, so a link that matched stays fresh against the lines it was written at
    async def kept(commit):
        return commit != "c2"

    monkeypatch.setattr(files, "has", kept)
    out = await code_link_rehash._file_rehashed(old, ["http_date"], files)
    assert out == {"anchored_hash": then, "body_hash": then, "checked_hash": ""}
    # while one last read at a commit whose file holds no cited line reads changed
    out = await code_link_rehash._file_rehashed(
        old | {"checked_commit": "c0"}, ["http_date"], files
    )
    assert (out["body_hash"], out["checked_hash"], out["state"]) == (then, "", "changed")


@pytest.mark.asyncio
async def test_a_file_link_stays_one_while_two_of_the_memorys_files_define_the_name(
    monkeypatch,
) -> None:
    path = "tests/test_json.py"
    memory = _row(
        "m1",
        value=json.dumps("`test_jsonify_timedelta` covers the timedelta branch."),
        files=[path, "tests/test_old_json.py"],
    )
    twin = Definition(
        "tests/test_old_json.py",
        "tests.test_old_json::test_jsonify_timedelta",
        "test_jsonify_timedelta",
    )
    commits = {"c1": _JSON_TESTS, "c2": _JSON_TESTS + _TIMEDELTA_TEST}
    files, row = _file_link_world(monkeypatch, memory, commits, index=[twin])
    changed = anchor_reads.Range("c1", {path: path})
    (move,) = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files)
    # as when it is linked, a name defined twice is linked to neither: the file link
    # follows the lines that now hold the name
    assert (move.link.qualified_name, move.link.state) == ("", "fresh")
    assert move.link.body_hash == move.link.checked_hash != ""


@pytest.mark.asyncio
async def test_a_file_link_reads_changed_when_a_line_its_memory_cites_is_edited(
    monkeypatch,
) -> None:
    path = "src/provider.py"
    src = "from http import http_date\n\n\ndef _default(o):\n    return http_date(o)\n"
    memory = _row("m1", value=json.dumps("Dates are serialized by `http_date`."), files=[path])
    commits = {
        "c1": src,
        "c2": src + "\n\ndef other():\n    return 0\n",  # an edit to lines it does not cite
        "c3": src.replace("return http_date(o)", "return http_date(o).lower()"),
        "c4": src,
    }
    files, row = _file_link_world(monkeypatch, memory, commits)
    changed = anchor_reads.Range("c1", {path: path})
    assert (
        await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files) == []
    )
    (move,) = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c3", files)
    assert (move.link.state, move.link.changed_since) == ("changed", "c3")
    assert move.link.body_hash == row["body_hash"] != move.link.checked_hash
    edited = _full(row | {"state": "changed", "changed_since": "c3", "checked_commit": "c3"})
    edited |= {"checked_hash": move.link.checked_hash}
    (back,) = await anchor_follow._recheck(
        MEMORY_LINKS, "o", "code-a", [edited], anchor_reads.Range("c3", {path: path}), "c4", files
    )
    assert (back.link.state, back.link.changed_since) == ("fresh", "")


@pytest.mark.asyncio
async def test_a_file_link_is_written_against_the_lines_its_memory_cites(monkeypatch) -> None:
    from server.code.domain.anchor import cited_fingerprint

    src = "from http import http_date\n\n\ndef _default(o):\n    return http_date(o)\n"
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        return _file(path, src) if path == "src/provider.py" else None

    _reads(monkeypatch, files, at)
    file = Definition("src/provider.py", "", "")
    here = await code_links.at_head(files, "c1", file, ["http_date"])
    assert here.body_hash == cited_fingerprint(src.split("\n"), ["http_date"]) != ""
    assert (await code_links.at_head(files, "c1", file)).body_hash == ""  # it cites nothing
    assert await code_links.at_head(files, "c1", Definition("src/gone.py", "", "")) is None


@pytest.mark.asyncio
async def test_a_file_link_that_becomes_two_definitions_is_dropped_once(monkeypatch) -> None:
    from server.code.domain.anchor import Link

    row = _full({"org": "o", "namespace": "ns", "path": "m.py", "memory_id": "m1", "version": 4})
    moves = [anchor_rows.Move(row, Link("m.py", qn, "h")) for qn in ("m::f", "m::g")]
    written = await _moves_written(monkeypatch, moves)
    assert [(r["qualified_name"], r["tombstoned_at"] is None, r["version"]) for r in written] == [
        ("", False, 5),
        ("m::f", True, 5),
        ("m::g", True, 5),
    ]
    # nor is it a former identity of either: a read matches one by its name
    assert [r["former"] for r in written] == [[], [], []]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("repositories", "spends", "granted"),
    [
        (2, [20, 20], [10, 10]),  # each a share, a backlog taking all of its own
        (3, [0, 20, 20], [7, 10, 10]),  # what an idle one leaves goes to the next
        (30, [1] * 30, [1] * 20 + [0] * 10),  # never past the cap
    ],
)
async def test_each_repository_gets_its_share_of_the_judgements(
    monkeypatch, repositories, spends, granted
) -> None:
    seen: list[int] = []

    async def namespaces():
        return [("o", f"code-{i}") for i in range(repositories)]

    async def recheck(org, cns, budget, result):
        seen.append(budget.judgements)
        budget.judgements -= min(budget.judgements, spends[len(seen) - 1])

    monkeypatch.setattr(settings, "memory_code_links_revise_per_pass", 20)
    monkeypatch.setattr(code_links.store, "code_namespaces", namespaces)
    monkeypatch.setattr(code_link_recheck, "repo_for_namespace", lambda org, cns: object())
    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    monkeypatch.setattr(code_link_recheck, "_passes", iter([0]))
    await code_link_recheck.recheck_all(code_link_pass.PassResult())
    assert seen == granted and sum(min(g, s) for g, s in zip(seen, spends, strict=True)) <= 20


@pytest.mark.asyncio
async def test_each_pass_starts_the_judgements_one_repository_further(monkeypatch) -> None:
    order: list[str] = []

    async def namespaces():
        return [("o", "code-a"), ("o", "code-b"), ("o", "code-c")]

    async def recheck(org, cns, budget, result):
        order.append(cns)

    monkeypatch.setattr(code_links.store, "code_namespaces", namespaces)
    monkeypatch.setattr(code_link_recheck, "repo_for_namespace", lambda org, cns: object())
    monkeypatch.setattr(code_link_recheck, "_recheck_repository", recheck)
    monkeypatch.setattr(code_link_recheck, "_passes", iter([0, 1]))
    await code_link_recheck.recheck_all(code_link_pass.PassResult())
    await code_link_recheck.recheck_all(code_link_pass.PassResult())
    assert order == ["code-a", "code-b", "code-c", "code-b", "code-c", "code-a"]


@pytest.mark.asyncio
@pytest.mark.parametrize("followed", [False, True], ids=["in-place", "file-renamed-first"])
async def test_a_lost_link_whose_file_moved_is_found_in_another_module(
    monkeypatch, followed
) -> None:
    from server.code.domain.anchor import Definition

    src = "def fetch_rows():\n    return 1\n"
    (d,) = _file("src/w.py", src).defs
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        if path == "src/w.py":  # added at c2, with the text the link was read with
            return _file(path, src) if commit == "c2" else None
        if path == "src/u.py" and commit == "c1":
            return _file(path, src)  # where it was before it went
        return _file(path, "X = 1\n")

    async def renamed_from(base, head, paths):
        return {}

    async def touched(base, head):
        return {"src/w.py"}

    async def edits_of(base, head, path, name):
        return [("c2", "c1")]

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("src/w.py", d.qualified_name, "fetch_rows")]

    _reads(monkeypatch, files, at)
    monkeypatch.setattr(files, "renamed_from", renamed_from)
    monkeypatch.setattr(files, "touched", touched)
    monkeypatch.setattr(files, "edits_of", edits_of)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "src/v.py" if followed else "src/u.py",
            "checked_path": "src/u.py" if followed else "",
            "qualified_name": "src.u::fetch_rows",
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "missing",
            "changed_since": "c1",
            "checked_commit": "c1",
            "memory_id": "m1",
            "version": 1,
        }
    )
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], None, "c2", files)
    assert [(m.link.state, m.link.path) for m in moves] == [("moved", "src/w.py")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ours", "theirs", "src", "deleted"),
    [
        ("pkg/a.py", "pkg/b.py", "def fetch_rows():\n    return 1\n", False),
        ("pkg/a.py", "pkg/b.py", "def fetch_rows():\n    return 1\n", True),
        ("src/A.cpp", "src/B.cpp", "static int roundUp(int n) { return n + 1; }\n", True),
    ],
    ids=["py-removed", "py-file-deleted", "cpp-file-deleted"],
)
async def test_an_identical_copy_there_all_along_never_takes_a_removed_definition(
    monkeypatch, ours, theirs, src, deleted
) -> None:
    from server.code.domain.anchor import Definition

    keep = "int keep() { return 0; }\n" if ours.endswith(".cpp") else "def keep():\n    return 0\n"
    commits = {("c1", ours): src + "\n" + keep, ("c1", theirs): src, ("c2", theirs): src}
    if not deleted:
        commits[("c2", ours)] = keep
    (mine,) = [d for d in _file(ours, src).defs]
    (copy,) = _file(theirs, src).defs
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        text = commits.get((commit, path))
        return _file(path, text) if text is not None else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition(theirs, copy.qualified_name, copy.name)]

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": ours,
            "qualified_name": mine.qualified_name,
            "body_hash": mine.body_hash,
            "checked_hash": mine.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c1",
            "memory_id": "m1",
            "version": 1,
        }
    )
    changed = anchor_reads.Range("c1", {ours: "" if deleted else ours})
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files)
    assert [(m.link.state, m.link.path) for m in moves] == [("missing", ours)]


def _common_name_world(monkeypatch, files, changed_paths, moved_text=None, touch_all=False):
    """A link to tests/a/test.py::started_cluster, a name 33 other files define with
    their own text, over the range c1 -> c2 that changed `changed_paths` (and every one
    of those files with `touch_all`); `moved_text` adds tests/b/test.py with it at c2."""
    from server.code.domain.anchor import Definition

    others = [f"tests/t{i}/test.py" for i in range(anchor_follow._MAX_ELSEWHERE + 1)]
    mine = "def started_cluster():\n    return 1\n"
    texts = {p: "def started_cluster():\n    return 2\n" for p in others}
    if moved_text is not None:
        texts["tests/b/test.py"] = moved_text
    read: list[str] = []

    async def at(commit, path):
        read.append(path)
        if path == "tests/a/test.py":
            return _file(path, mine + "\n\ndef keep():\n    return 0\n") if commit == "c1" else None
        if path == "tests/b/test.py" and commit == "c1":
            return None
        return _file(path, texts[path]) if path in texts else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [
            Definition(p, p[:-3].replace("/", ".") + "::started_cluster", "started_cluster")
            for p in texts
        ]

    if touch_all:
        changed_paths = changed_paths | {p: p for p in others}

    async def touched(base, head):
        return {p for p in changed_paths.values() if p}

    async def edits_of(base, head, path, name):
        return [("c2", "c1")]

    async def renamed_from(base, head, paths):
        return {}

    _reads(monkeypatch, files, at)
    monkeypatch.setattr(files, "touched", touched)
    monkeypatch.setattr(files, "edits_of", edits_of)
    monkeypatch.setattr(files, "renamed_from", renamed_from)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    (d,) = _file("tests/a/test.py", mine).defs
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "tests/a/test.py",
            "qualified_name": d.qualified_name,
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c1",
            "memory_id": "m1",
            "version": 1,
        }
    )
    return row, anchor_reads.Range("c1", changed_paths), others, read


@pytest.mark.asyncio
@pytest.mark.parametrize("moved", [False, True], ids=["file-deleted", "moved-unchanged"])
async def test_a_name_many_untouched_files_define_is_followed_as_any_other(
    monkeypatch, moved
) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    changed = {"tests/a/test.py": ""} | ({"tests/b/test.py": "tests/b/test.py"} if moved else {})
    text = "def started_cluster():\n    return 1\n" if moved else None
    row, rng, others, read = _common_name_world(monkeypatch, files, changed, text)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], rng, "c2", files)
    want = ("moved", "tests/b/test.py") if moved else ("missing", "tests/a/test.py")
    assert [(m.link.state, m.link.path) for m in moves] == [want]
    assert not set(read) & set(others)  # files the range did not touch are never read


@pytest.mark.asyncio
async def test_a_name_too_many_touched_files_define_is_never_weighed(monkeypatch) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, rng, others, read = _common_name_world(
        monkeypatch,
        files,
        {"tests/a/test.py": ""},
        touch_all=True,  # all of them edited
    )
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], rng, "c2", files)
    assert [m.link.state for m in moves] == ["unresolved"]
    assert not set(read) & set(others)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changed",
    [
        anchor_reads.Range("c0", {"pkg/a.py": "pkg/a.py", "pkg/b.py": "pkg/b.py"}),  # one pass
        anchor_reads.Range("c1", {"pkg/a.py": "pkg/a.py"}),  # a pass ran between the commits
    ],
    ids=["one-pass", "two-passes"],
)
async def test_the_state_a_history_ends_in_does_not_depend_on_when_passes_ran(
    monkeypatch, changed
) -> None:
    from server.code.domain.anchor import Definition

    # c1 copies fetch_rows into b.py; c2 deletes it from a.py: the copy was there when the
    # original went, so it is another definition however the passes fell
    keep = "def keep():\n    return 0\n"
    commits = {
        ("c0", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c1", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c1", "pkg/b.py"): _ROWS,
        ("c2", "pkg/a.py"): keep,
        ("c2", "pkg/b.py"): _ROWS,
    }
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")]

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    (d,) = [x for x in _file("pkg/a.py", _ROWS).defs if x.name == "fetch_rows"]
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": d.qualified_name,
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c0",
            "memory_id": "m1",
            "version": 1,
        }
    )
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c2", files)
    assert [(m.link.state, m.link.path) for m in moves] == [("missing", "pkg/a.py")]


@pytest.mark.asyncio
async def test_the_commits_that_edited_a_name_in_a_file_are_read_from_its_history(tmp_path) -> None:
    from server.code.app.index.gitrepo import edits_of

    _, commit = _repo(tmp_path)
    rows = "def fetch_rows():\n    return 1\n\n"
    base = commit({"a.py": rows + "def keep():\n    return 0\n"})
    commit({"a.py": rows + "def keep():\n    return 5\n"})  # an edit elsewhere in the file
    other = commit({"b.py": "b = 1\n"})
    gone = commit({"a.py": "def keep():\n    return 5\n"})
    gd = str(tmp_path / ".git")
    assert await edits_of(gd, base, gone, "a.py", edit_pattern("fetch_rows", "a.py")) == [
        (gone, other)
    ]
    assert len(await edits_of(gd, base, gone, "a.py", None)) == 2  # every edit


@pytest.mark.asyncio
@pytest.mark.parametrize("base", ["c0", "c1", "c2"], ids=["one-pass", "pass-at-c1", "pass-at-c2"])
async def test_an_earlier_edit_to_the_file_does_not_move_where_its_code_was_last(
    monkeypatch, base
) -> None:
    from server.code.domain.anchor import Definition

    # c1 edits keep in a.py, c2 copies fetch_rows into b.py, c3 deletes it from a.py: the
    # copy was there when the original went, however the passes fell
    keep, kept = "def keep():\n    return 0\n", "def keep():\n    return 1\n"
    commits = {
        ("c0", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c1", "pkg/a.py"): _ROWS + "\n\n" + kept,
        ("c2", "pkg/a.py"): _ROWS + "\n\n" + kept,
        ("c2", "pkg/b.py"): _ROWS,
        ("c3", "pkg/a.py"): kept,
        ("c3", "pkg/b.py"): _ROWS,
    }
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")]

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    (d,) = [x for x in _file("pkg/a.py", _ROWS).defs if x.name == "fetch_rows"]
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": d.qualified_name,
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": base,  # a pass that reached it rechecked the link there
            "memory_id": "m1",
            "version": 1,
        }
    )
    paths = {"pkg/a.py": "pkg/a.py"} | ({"pkg/b.py": "pkg/b.py"} if base < "c2" else {})
    moves = await anchor_follow._recheck(
        MEMORY_LINKS, "o", "code-a", [row], anchor_reads.Range(base, paths), "c3", files
    )
    assert [(m.link.state, m.link.path) for m in moves] == [("missing", "pkg/a.py")]


@pytest.mark.asyncio
@pytest.mark.parametrize("separate", [False, True], ids=["one-pass", "separate-passes"])
async def test_where_its_code_was_last_follows_its_file_through_a_rename(
    monkeypatch, separate
) -> None:
    from server.code.domain.anchor import Definition

    # c1 renames a.py to c.py, c2 copies fetch_rows into b.py, c3 deletes it from c.py
    keep = "def keep():\n    return 0\n"
    commits = {
        ("c0", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c1", "pkg/c.py"): _ROWS + "\n\n" + keep,
        ("c2", "pkg/c.py"): _ROWS + "\n\n" + keep,
        ("c2", "pkg/b.py"): _ROWS,
        ("c3", "pkg/c.py"): keep,
        ("c3", "pkg/b.py"): _ROWS,
    }
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def range_of(base, head):
        renames = {"pkg/a.py": "pkg/c.py"} if (base, head) == ("c0", "c1") else {}
        return anchor_reads.Range(base, renames)

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")]

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(files, "range", range_of)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    (d,) = [x for x in _file("pkg/a.py", _ROWS).defs if x.name == "fetch_rows"]
    # separate passes: the link followed the rename to c.py and was checked at c2
    path, qualified_name, checked = (
        ("pkg/c.py", "pkg.c::fetch_rows", "c2")
        if separate
        else ("pkg/a.py", d.qualified_name, "c0")
    )
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": path,
            "qualified_name": qualified_name,
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": checked,
            "memory_id": "m1",
            "version": 1,
        }
    )
    paths = (
        {"pkg/c.py": "pkg/c.py"} if separate else {"pkg/a.py": "pkg/c.py", "pkg/b.py": "pkg/b.py"}
    )
    moves = await anchor_follow._recheck(
        MEMORY_LINKS, "o", "code-a", [row], anchor_reads.Range(checked, paths), "c3", files
    )
    assert [m.link.state for m in moves] == ["missing"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("old", "new", "before", "after"),
    [
        (
            "pkg/a.py",
            "pkg/b.py",
            "class Foo:\n    def fetch_rows(self):\n        return 1\n",
            "class LegacyFoo:\n    def fetch_rows(self):\n        return 1\n",
        ),
        (
            "src/a.cpp",
            "src/b.cpp",
            "namespace io {\nint fetch_rows() { return 1; }\n}\n",
            "namespace legacy {\nint fetch_rows() { return 1; }\n}\n",
        ),
        (
            "pkg/a.py",
            "pkg/b.py",
            "def outer():\n    def fetch_rows():\n        return 1\n    return fetch_rows\n",
            "def legacy_outer():\n    def fetch_rows():\n        return 1\n    return fetch_rows\n",
        ),
        (
            "src/a.rs",
            "src/b.rs",
            "mod io {\n    pub fn fetch_rows() -> u32 { 1 }\n}\n",
            "mod legacy {\n    pub fn fetch_rows() -> u32 { 1 }\n}\n",
        ),
    ],
    ids=["py-class", "cpp-namespace", "py-nested", "rs-mod"],
)
async def test_code_whose_scope_was_renamed_away_as_it_moved_is_followed(
    monkeypatch, tmp_path, old, new, before, after
) -> None:
    # the commit renames only the scope line in the old file (no line with the method's
    # name changes there) and adds the method under its old scope in another file
    _, commit = _repo(tmp_path)
    base = commit({old: before})
    head = commit({old: after, new: before})
    monkeypatch.setattr(
        code_links.code,
        "repo_for_namespace",
        lambda org, ns: SimpleNamespace(git_dir=str(tmp_path / ".git")),
    )
    (d,) = [
        x
        for x in (await code_links.code.parsed("o", "c", base, old)).defs
        if x.name == "fetch_rows"
    ]
    (theirs,) = [
        x
        for x in (await code_links.code.parsed("o", "c", head, new)).defs
        if x.name == "fetch_rows"
    ]

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [theirs]

    monkeypatch.setattr(code_links.code, "candidates", candidates)
    row = _full(
        {
            "org": "o",
            "code_namespace": "c",
            "path": old,
            "qualified_name": d.qualified_name,
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": base,
            "memory_id": "m1",
            "version": 1,
        }
    )
    files = code_link_pass.repo_reads("o", "c")
    changed = await files.range(base, head)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "c", [row], changed, head, files)
    assert [(m.link.state, m.link.path) for m in moves] == [("moved", new)]


@pytest.mark.asyncio
async def test_code_gone_in_a_way_the_edit_filter_missed_is_unsure(monkeypatch) -> None:
    from server.code.domain.anchor import Definition

    commits = {
        ("c0", "pkg/a.py"): _ROWS,
        ("c1", "pkg/a.py"): "# nothing defined here now\n",
        ("c1", "pkg/b.py"): _ROWS,
    }
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def no_edits(base, head, path, name):
        return []  # a scope declared with a word the filter does not know

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")]

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(files, "edits_of", no_edits)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    (d,) = _file("pkg/a.py", _ROWS).defs
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": d.qualified_name,
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c0",
            "memory_id": "m1",
            "version": 1,
        }
    )
    changed = anchor_reads.Range("c0", {"pkg/a.py": "pkg/a.py", "pkg/b.py": "pkg/b.py"})
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, "c1", files)
    assert [m.link.state for m in moves] == ["unresolved"]


@pytest.mark.parametrize(
    ("path", "line", "matches"),
    [
        ("src/a.cpp", "void f(const Reader & r)", False),  # a type qualifier, not a binding
        ("src/a.cpp", "class DLL_EXPORT Reader : public Base", True),
        ("src/a.rs", "let r = Reader::new(path);", False),
        ("src/a.rs", "mod Reader {", True),
        ("src/a.ts", "const r = new Reader(src);", False),
        ("src/a.ts", "const Reader = class {", True),
        ("pkg/a.py", "def Reader():", True),
        ("pkg/a.py", "x = read()", True),  # its own part, anywhere
        ("pkg/a.py", "class Foo(Reader):", False),  # a first Python base class
        ("pkg/a.py", "class Foo(Base, Reader):", True),  # a later one over-matches
        ("src/a.cpp", "struct alignas(64) Reader {", True),
        ("src/a.cpp", "class alignas(alignof(int)) Reader {", True),
        ("src/a.cpp", "struct __attribute__((packed)) Reader {", True),
        ("src/a.cpp", "struct __attribute__((aligned(8))) Reader {", True),
        ("src/a.rs", "impl{Reader", False),
    ],
)
def test_a_scope_counts_only_where_it_is_declared(tmp_path, path, line, matches) -> None:
    pattern = edit_pattern("Reader.read", path)
    assert pattern is not None
    git = ["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@t"]
    subprocess.run([*git, "init", "-q"], check=True)
    (tmp_path / "f").write_text(line + "\n")
    subprocess.run([*git, "add", "f"], check=True)
    subprocess.run([*git, "commit", "-qm", "c"], check=True)
    found = subprocess.run(
        [*git, "log", "-G", pattern, "--format=%H"], check=True, capture_output=True
    )
    assert bool(found.stdout.strip()) is matches  # as git's own regcomp reads it


def test_a_name_beyond_ascii_reads_every_edit_of_its_file() -> None:
    assert edit_pattern("café", "pkg/a.py") is None  # git's word boundaries follow its locale


@pytest.mark.asyncio
async def test_a_remembered_anchor_counts_only_in_the_history_it_came_from(monkeypatch) -> None:
    from server.code.domain.anchor import Link

    def files_over(commits, history):
        files = code_link_pass.repo_reads("o", "code-a")

        async def at(commit, path):
            src = commits.get((commit, path))
            return _file(path, src) if src is not None else None

        async def descends(ancestor, descendant):
            return ancestor in history

        _reads(monkeypatch, files, at)
        _history(monkeypatch, files, commits)
        monkeypatch.setattr(files, "is_ancestor", descends)
        return files

    link = Link("pkg/a.py", "pkg.a::fetch_rows")
    kept = _ROWS.replace("append(i)", "append(i + 1)")
    gone_at_c2 = {("c0", "pkg/a.py"): _ROWS, ("c1", "pkg/a.py"): _ROWS, ("c2", "pkg/a.py"): ""}
    first = files_over(gone_at_c2, {"c0", "c1", "c2"})
    assert await anchor_follow._last_in_place(first, link, "c0", "c2", "fetch_rows") == "c1"

    # the same history again: the remembered answer, without reading git
    async def unread(*args):
        raise AssertionError("read again")

    again = files_over(gone_at_c2, {"c0", "c1", "c2"})
    monkeypatch.setattr(again, "edits_of", unread)
    assert await anchor_follow._last_in_place(again, link, "c0", "c2", "fetch_rows") == "c1"
    # a force-push kept c1 but replaced c2: c3 edits the code, c4 removes it
    rewritten = {
        ("c0", "pkg/a.py"): _ROWS,
        ("c1", "pkg/a.py"): _ROWS,
        ("c3", "pkg/a.py"): kept,
        ("c4", "pkg/a.py"): "",
    }
    second = files_over(rewritten, {"c0", "c1", "c3", "c4"})
    assert await anchor_follow._last_in_place(second, link, "c0", "c4", "fetch_rows") == "c3"


@pytest.mark.asyncio
async def test_where_its_code_was_last_is_unknown_when_it_went_unseen(monkeypatch) -> None:
    from server.code.domain.anchor import Link

    # c1 wraps it in a string (no line with its name changes), c2 mentions it in a comment
    code = "def fetch_rows():\n    return 1\n"
    commits = {
        ("c0", "pkg/a.py"): code,
        ("c1", "pkg/a.py"): '_ = """\n' + code + '"""\n',
        ("c2", "pkg/a.py"): '_ = """\n' + code + '"""\n# fetch_rows is gone\n',
    }
    files = code_link_pass.repo_reads("o", "code-a")

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    link = Link("pkg/a.py", "pkg.a::fetch_rows")
    assert await anchor_follow._last_in_place(files, link, "c0", "c2", "fetch_rows") is None


def test_the_edit_pattern_is_plain_posix() -> None:
    # git log -G compiles it with the platform's regcomp: no \b, \s or \w there
    for name, path in [
        ("fetch_rows", "pkg/a.py"),
        ("Reader.read", "src/a.rs"),
        ("io.read", "a.cpp"),
    ]:
        pattern = edit_pattern(name, path)
        assert pattern is not None and not re.search(r"\\[bswBSW]", pattern)


def test_a_carried_link_serves_no_suggestion_its_hashes_still_match(monkeypatch) -> None:
    monkeypatch.setattr(code_link_reads, "inputs_now", lambda org, memory: "i")
    monkeypatch.setattr(code_link_reads.code_change, "held", lambda row: False)
    link = _full({"inputs_hash": "i", "suggestion": "returns three", "judged_hash": "h"})
    link["checked_hash"] = "h"
    served = code_link_reads.current("o", {"mid": "m"}, [link, {**link, "carried": 1}])
    assert [a["suggestion"] for a in served] == ["returns three", ""]


@pytest.mark.asyncio
async def test_the_revise_judge_runs_on_its_own_model(monkeypatch) -> None:
    from server.llm import client as llm_client
    from server.memory.app import code_link_judge

    picked: list[str | None] = []

    class _LLM:
        async def complete(self, *a: Any, **kw: Any) -> Any:
            return SimpleNamespace(text='{"verdict": "holds"}')

    def for_model(model: str | None) -> _LLM:
        picked.append(model)
        return _LLM()

    monkeypatch.setattr(llm_client, "get_llm_client_for_model", for_model)
    monkeypatch.setattr(settings, "code_link_revise_model", "fake-revise-1")
    assert await code_link_judge.judge_claim("returns rows", "a", "b") == ("holds", "")
    assert picked == ["fake-revise-1"]


@pytest.mark.asyncio
async def test_a_memory_that_links_nothing_is_linked_once(monkeypatch) -> None:
    head = {
        "org": "o",
        "namespace": "agent-a",
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "mid": "m",
        "sha": "s",
        "value": "raise the retry_budget before a deploy",  # a word of the prose only
        "tags": ["repo:r"],
        "files": [],
        "status": "active",
        "tombstoned_at": None,
    }
    calls: list[str] = []

    async def record(name, out):
        calls.append(name)
        return out

    monkeypatch.setattr(code_links.store, "for_memories", lambda org, ids: record("links", []))
    monkeypatch.setattr(code_links.store, "memory_heads", lambda org, ids: record("heads", [head]))
    monkeypatch.setattr(code_links.store, "insert", lambda rows: record("insert", None))
    monkeypatch.setattr(code_links.code, "indexed_head", lambda org, cns: record("head", "h"))
    monkeypatch.setattr(code_links.code, "candidates", lambda *a, **k: record("candidates", []))
    for module in (code_links, code_link_reads):
        monkeypatch.setattr(module, "code_namespace_for", lambda org, ns, tags: "code-r")
    await code_links._link_org("o", [head], code_link_pass.PassResult())
    assert calls == ["links", "head", "insert", "heads"]  # one read back, nothing relinked


def _observed(mid: str) -> dict[str, Any]:
    # a tool call's row: its session's `repo:` tag, and output that names code
    return _row(mid, memory_key=f"obs:s1:{mid}", tags=["repo:r"], value="`Reader.read_rows` leaks")


def _deleted(mid: str) -> dict[str, Any]:
    return _row(mid, tags=["repo:r"], value="`Reader.read_rows` leaks", tombstoned_at="2026-01-01")


@pytest.mark.asyncio
@pytest.mark.parametrize("memory", [_observed, _deleted], ids=["observation", "deleted"])
async def test_an_unlinkable_memory_is_never_linked_and_its_links_are_tombstoned(
    monkeypatch, memory: Callable[[str], dict[str, Any]]
) -> None:
    """A raw tool observation or a deleted memory loses its links through tombstones in
    the pass's one insert, never a DELETE: the sweep deletes them later, in pages."""
    # a stored link made from the memory as it is: a lesson's would still hold
    held = _full(
        {
            "memory_id": "held",
            "code_namespace": "code-r",
            "inputs_hash": code_link_reads.memory_inputs(memory("held"), "code-r"),
            "suggestion": "rewrite",
            "version": 7,
        }
    )
    written: list[dict[str, Any]] = []
    executed: list[str] = []

    class Client:
        async def insert(self, table, rows):
            written.extend(rows)

        async def execute(self, sql, params=None):
            executed.append(sql)

        async def query_all(self, sql, params=None):
            return []  # no org is erasing

    async def for_memories(org, ids):
        return [held]

    async def link(org, cns, memories, existing, files, head=None):
        raise AssertionError(f"linked {[m['memory_key'] for m in memories]}")

    monkeypatch.setattr(code_links.store, "_default_client", Client)
    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links, "_link", link)
    for module in (code_links, code_link_reads):
        monkeypatch.setattr(module, "code_namespace_for", lambda org, ns, tags: "code-r")
    result = code_link_pass.PassResult()
    await code_links._link_org("o", [memory("new"), memory("held")], result)
    assert executed == []
    assert [(r["memory_id"], r["version"], r["suggestion"]) for r in written] == [("held", 8, "")]
    assert written[0]["tombstoned_at"] is not None
    assert (result.linked, result.unlinked) == (0, 1)


@pytest.mark.asyncio
async def test_the_policy_drops_the_links_of_a_memory_that_is_gone(world) -> None:
    world.rows["deleted"] = _row("deleted", tombstoned_at="2026-01-01")
    world.states.update(erased=["changed"], deleted=["changed"])  # "erased" has no head
    world.stale.add("erased")
    await _apply()
    assert {(r["memory_id"], r["tombstoned_at"] is not None) for r in world.cleared} == {
        ("erased", True),
        ("deleted", True),
    }


async def _no_event_backfill(batch, result, *, refused):
    return None


@pytest.mark.asyncio
async def test_a_stalled_queue_is_backfilled_once_while_it_catches_up(monkeypatch) -> None:
    from server.memory.workers import code_links as worker

    cursors = {"queue": json.dumps([100, 0, "", "", "", "", "", ""]), "repos": '[["o", "c"]]'}
    horizon = [10_000]  # the queue's cursor is behind its TTL

    async def link_cursor(name, *, namespace):
        return cursors.get(name, "")

    async def set_link_cursor(name, value, *, namespace):
        cursors[name] = value

    async def queue_horizon():
        return horizon[0]

    async def link_queued(position, batch, result, *, refused):
        return (int(position[0]) + 1, *position[1:])  # catching up, slowly

    scans: list[Any] = []

    async def backfill(after, limit, result, *, refused):
        scans.append(after)
        return None  # one page: done

    async def sweep_unlinkable(cursor, limit, result, **_):
        return cursor, 0

    monkeypatch.setattr(code_links.code, "link_cursor", link_cursor)
    monkeypatch.setattr(code_links.code, "set_link_cursor", set_link_cursor)
    monkeypatch.setattr(code_links.code, "configured_code_namespaces", lambda: [["o", "c"]])
    monkeypatch.setattr(code_links.store, "queue_horizon", queue_horizon)
    monkeypatch.setattr(code_links.event_refs, "event_backfill", _no_event_backfill)
    for fn in (link_queued, backfill, sweep_unlinkable):
        monkeypatch.setattr(code_links, fn.__name__, fn)
    for _ in range(5):
        await worker._link_writes(10, code_link_pass.PassResult())
    assert scans == [None]
    horizon[0] = 0  # caught up: the next stall scans again
    await worker._link_writes(10, code_link_pass.PassResult())
    assert json.loads(cursors["backfill"]) == {"done": True}
    horizon[0] = 10_000
    await worker._link_writes(10, code_link_pass.PassResult())
    assert scans == [None, None]


@pytest.mark.asyncio
async def test_an_unread_registry_links_nothing_but_still_sweeps(
    monkeypatch,
) -> None:
    from server.code.domain.index import repos
    from server.memory.workers import code_links as worker

    cursors = {"queue": json.dumps([100, 0, "", "", "", "", "", ""]), "repos": '[["o", "c"]]'}
    calls: list[str] = []

    async def link_cursor(name, *, namespace):
        return cursors.get(name, "")

    async def set_link_cursor(name, value, *, namespace):
        cursors[name] = value

    async def queue_horizon():
        return 0

    async def link_queued(position, batch, result, *, refused):
        calls.append("link")
        return position

    async def sweep_unlinkable(cursor, limit, result, *, table=code_links.store.TABLE):
        calls.append(f"sweep {table}")
        return cursor, 0

    def unread() -> list[list[str]]:
        raise repos.RegistryUnread("not read")

    monkeypatch.setattr(code_links.code, "link_cursor", link_cursor)
    monkeypatch.setattr(code_links.code, "set_link_cursor", set_link_cursor)
    monkeypatch.setattr(code_links.code, "configured_code_namespaces", unread)
    monkeypatch.setattr(code_links.store, "queue_horizon", queue_horizon)
    monkeypatch.setattr(code_links, "link_queued", link_queued)
    monkeypatch.setattr(code_links, "sweep_unlinkable", sweep_unlinkable)
    await worker._link_writes(10, code_link_pass.PassResult())
    # both sweeps run: the links' and the event refs'
    assert calls == ["sweep loom.memory_code_links", "sweep loom.memory_event_refs"]
    assert cursors["repos"] == '[["o", "c"]]'


@pytest.mark.asyncio
async def test_a_pass_runs_the_event_backfill_and_sweeps_refs_on_their_own_cursor(
    monkeypatch,
) -> None:
    from server.memory.workers import code_links as worker

    cursors = {
        "queue": json.dumps([100, 0, "", "", "", "", "", ""]),
        "backfill": '{"done": true}',
        "repos": '[["o", "c"]]',
        "sweep": '{"after": ["links"]}',
        "event_sweep": '{"after": ["refs"]}',
    }
    refused_seen: list[Any] = []
    sweeps: list[tuple[Any, str]] = []

    async def link_cursor(name, *, namespace):
        return cursors.get(name, "")

    async def set_link_cursor(name, value, *, namespace):
        cursors[name] = value

    async def queue_horizon():
        return 0

    async def link_queued(position, batch, result, *, refused):
        return position

    async def event_backfill(batch, result, *, refused):
        refused_seen.append(refused)

    async def sweep_unlinkable(cursor, limit, result, *, table=code_links.store.TABLE):
        sweeps.append((cursor["after"], table))
        return {"after": [table]}, {code_links.store.TABLE: 2}.get(table, 3)

    monkeypatch.setattr(code_links.code, "link_cursor", link_cursor)
    monkeypatch.setattr(code_links.code, "set_link_cursor", set_link_cursor)
    monkeypatch.setattr(code_links.code, "configured_code_namespaces", lambda: [["o", "c"]])
    monkeypatch.setattr(code_links.store, "queue_horizon", queue_horizon)
    monkeypatch.setattr(code_links.event_refs, "event_backfill", event_backfill)
    monkeypatch.setattr(code_links, "link_queued", link_queued)
    monkeypatch.setattr(code_links, "sweep_unlinkable", sweep_unlinkable)
    result = code_link_pass.PassResult()
    await worker._link_writes(10, result)
    assert len(refused_seen) == 1
    assert sweeps == [(["links"], "loom.memory_code_links"), (["refs"], "loom.memory_event_refs")]
    # each sweep's count lands in its own field
    assert (result.unlinked, result.event_refs_dropped) == (2, 3)
    assert json.loads(cursors["sweep"]) == {"after": ["loom.memory_code_links"]}
    assert json.loads(cursors["event_sweep"]) == {"after": ["loom.memory_event_refs"]}


@pytest.mark.asyncio
async def test_a_shut_cell_gate_links_nothing_and_keeps_every_cursor(monkeypatch) -> None:
    from server.core import org_registry
    from server.memory.workers import code_links as worker

    async def shut() -> None:
        return None

    async def untouched(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a pass whose gate is shut reads and writes nothing")

    monkeypatch.setattr(org_registry, "work_refused", shut)
    monkeypatch.setattr(code_links.code, "link_cursor", untouched)
    monkeypatch.setattr(code_links.code, "set_link_cursor", untouched)
    for name in ("link_queued", "backfill", "sweep_unlinkable"):
        monkeypatch.setattr(code_links, name, untouched)
    await worker._link_writes(10, code_link_pass.PassResult())


@pytest.mark.asyncio
async def test_a_linking_failure_still_rechecks_every_repository(monkeypatch) -> None:
    import contextlib

    from server.memory.workers import code_links as worker

    async def refresh_repos():
        return None

    @contextlib.asynccontextmanager
    async def queue_lease():
        yield

    async def link_writes(batch, result):
        raise TimeoutError("backfill page timed out")

    rechecked: list[Any] = []

    async def recheck_all(result):
        rechecked.append(result)

    monkeypatch.setattr(code_links.code, "refresh_repos", refresh_repos)
    monkeypatch.setattr(code_links, "queue_lease", queue_lease)
    monkeypatch.setattr(worker, "_link_writes", link_writes)
    monkeypatch.setattr(code_link_recheck, "recheck_all", recheck_all)
    from server.workers import pass_context

    ctx = pass_context.begin("memory_code_links")
    try:
        assert (await worker.run_pass())["errors"] == 1
    finally:
        pass_context.clear()
    assert len(rechecked) == 1 and "TimeoutError" in rechecked[0].errors[0]
    # the failed linking leg is the supervisor's partial failure, not a clean pass
    assert ctx.count == 1 and ctx.first() == ("link", "TimeoutError", "backfill page timed out")


@pytest.mark.asyncio
async def test_an_empty_registry_snapshot_neither_links_nor_restarts_the_backfill(
    monkeypatch,
) -> None:
    from server.memory.workers import code_links as worker

    cursors = {
        "queue": json.dumps([100, 0, "", "", "", "", "", ""]),
        "repos": '[["o", "c"]]',
        "backfill": '{"done": true}',
    }
    configured: list[list[list[str]]] = [[], [["o", "c"]]]

    async def link_cursor(name, *, namespace):
        return cursors.get(name, "")

    async def set_link_cursor(name, value, *, namespace):
        cursors[name] = value

    async def queue_horizon():
        return 0

    async def link_queued(position, batch, result, *, refused):
        return position

    scans: list[Any] = []

    async def backfill(after, limit, result, *, refused):
        scans.append(after)
        return None

    async def sweep_unlinkable(cursor, limit, result, **_):
        return cursor, 0

    monkeypatch.setattr(code_links.code, "link_cursor", link_cursor)
    monkeypatch.setattr(code_links.code, "set_link_cursor", set_link_cursor)
    monkeypatch.setattr(code_links.code, "configured_code_namespaces", lambda: configured.pop(0))
    monkeypatch.setattr(code_links.store, "queue_horizon", queue_horizon)
    monkeypatch.setattr(code_links.event_refs, "event_backfill", _no_event_backfill)
    for fn in (link_queued, backfill, sweep_unlinkable):
        monkeypatch.setattr(code_links, fn.__name__, fn)
    await worker._link_writes(10, code_link_pass.PassResult())  # the registry read failed
    assert json.loads(cursors["repos"]) == [["o", "c"]]
    await worker._link_writes(10, code_link_pass.PassResult())  # and is back
    assert scans == [] and json.loads(cursors["backfill"]) == {"done": True}


def test_the_backfill_cursor_reads_back_what_it_wrote() -> None:
    from server.memory.workers.code_links import Backfill

    for state in (Backfill(), Backfill(after=("o", "n"), stall=True), Backfill(done=True)):
        assert Backfill.from_json(json.loads(json.dumps(state.to_json()))) == state
    assert Backfill().to_json() == {} and Backfill(done=True).to_json() == {"done": True}
    stalled = Backfill(after=("o", "n"), stall=True)
    assert stalled.restarted() == Backfill(stall=True)
    assert stalled.read_to(None) == Backfill(done=True, stall=True)


@pytest.mark.asyncio
async def test_a_link_not_rehashed_to_these_rules_is_not_rechecked(monkeypatch) -> None:
    def link(mid: str, version: str) -> dict[str, Any]:
        return _full({"path": "a.py", "qualified_name": "a::f", "memory_id": mid}) | (
            {"fingerprint_version": version} if version else {}
        )

    ours, old = link("m1", ""), link("m2", "0-old")
    seen: list[list[str]] = []

    async def recheck(subject, org, cns, rows, changed, head, files):
        seen.append([a["memory_id"] for a in rows])
        return []

    monkeypatch.setattr(anchor_follow, "_recheck", recheck)
    unparsed: set[str] = set()
    await anchor_follow._recheck_paths(
        MEMORY_LINKS,
        "o",
        "code-a",
        {"a.py": [ours, old]},
        ["a.py"],
        None,
        "c2",
        code_link_pass.repo_reads("o", "code-a"),
        unparsed,
        set(),
    )
    # its path is retried from the link's own commit once the re-hash succeeds
    assert seen == [["m1"]] and unparsed == {"a.py"}


@pytest.mark.asyncio
async def test_a_link_not_rehashed_to_these_rules_stays_due_unjudged() -> None:
    old = _full(
        {
            "path": "a.py",
            "qualified_name": "a::f",
            "state": "changed",
            "policy_due": 1,
            "fingerprint_version": "0-old",
        }
    )
    budget = code_link_pass.Budget(judgements=5)
    out = await code_link_policy._revise(
        "o",
        _row("m1"),
        [old],
        code_change.REVISE,
        "c2",
        code_link_pass.repo_reads("o", "code-a"),
        budget,
        code_link_pass.PassResult(),
    )
    assert out is None and budget.judgements == 5  # deferred whole: nothing written


@pytest.mark.asyncio
@pytest.mark.parametrize("gone", [{"tombstoned_at": datetime(2026, 1, 1)}, {"status": "deleted"}])
async def test_a_move_of_a_memory_gone_since_it_was_read_is_dropped(monkeypatch, gone) -> None:
    head = _row("m1") | gone

    async def memory_heads(org, ids):
        return [head]

    monkeypatch.setattr(code_links.store, "memory_heads", memory_heads)
    inputs = code_link_reads.inputs_now("o", head)
    row = _full({"memory_id": "m1", "code_namespace": "code-a", "inputs_hash": inputs})
    move = anchor_rows.Move(row, anchor_reads.link_of(row))
    assert await code_link_recheck._current_moves("o", [move]) == []
    head = _row("m1")
    assert await code_link_recheck._current_moves("o", [move]) == [move]


@pytest.mark.asyncio
async def test_move_validation_checks_each_memory_off_the_event_loop(monkeypatch) -> None:
    from threading import get_ident

    heads = [_row("m1"), _row("m2")]
    inputs_now = code_link_reads.inputs_now
    inputs = {head["mid"]: inputs_now("o", head) for head in heads}
    main_thread = get_ident()
    checked = []

    def read_inputs(org, head):
        assert get_ident() != main_thread
        checked.append(head["mid"])
        return inputs_now(org, head)

    async def memory_heads(org, ids):
        return heads

    monkeypatch.setattr(code_link_reads, "inputs_now", read_inputs)
    monkeypatch.setattr(code_links.store, "memory_heads", memory_heads)
    moves = []
    for mid, path, stamp in (
        ("m1", "a.py", inputs["m1"]),
        ("m2", "b.py", inputs["m2"]),
        ("m1", "c.py", "stale"),
        ("m1", "d.py", inputs["m1"]),
    ):
        row = _full({"memory_id": mid, "path": path, "inputs_hash": stamp})
        moves.append(anchor_rows.Move(row, anchor_reads.link_of(row)))

    assert await code_link_recheck._current_moves("o", moves) == [moves[0], moves[1], moves[3]]
    assert sorted(checked) == ["m1", "m2"]


def test_the_settle_window_has_a_floor() -> None:
    from pydantic import ValidationError

    from server.settings import Settings

    with pytest.raises(ValidationError):
        Settings(memory_code_links_settle_seconds=5)


@pytest.mark.asyncio
async def test_elsewhere_finds_the_same_name_and_the_same_name_in_another_module(
    monkeypatch,
) -> None:
    # the same qualified name; its path gives it another local name
    same = Definition("lib/a.py", "pkg.a::fn", "fn")
    moved = Definition("pkg/b.py", "pkg.b::fn", "fn")  # the same local name in another module
    other = Definition("pkg/b.py", "pkg.b::gn", "gn")

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [same] if qualified_names else [moved, other]

    monkeypatch.setattr(code_link_recheck.code, "candidates", candidates)
    found = await anchor_follow._elsewhere("o", "code-a", {"pkg.a::fn": "pkg/a.py"})
    assert dict(found) == {"pkg.a::fn": [same, moved]}


def _moved_module_world(
    monkeypatch,
    files,
    indexed: bool,
    copied_first: bool = False,
    stale_source: bool = False,
    edited: bool = False,
):
    """c0: `fetch_rows` in pkg/a.py. c1: pkg/a.py is deleted and pkg/b.py, a new module,
    defines it (with `copied_first`, b.py already held a copy at c0). c2: an unrelated
    edit to pkg/c.py. The mirror has every commit; the code index holds b.py only when
    `indexed` (a commit past the ingest's per-commit cap leaves it out until a backfill),
    and with `stale_source` it still holds a.py's old definition (that file was past the
    cap too). With `edited`, b.py's copy is edited on the way. Returns the fresh link row
    and the mirror searches made."""
    from server.code.domain.anchor import Definition

    keep = "def keep():\n    return 0\n"
    moved = _ROWS.replace("out.append(i)", "out.append(i * 2)") if edited else _ROWS
    commits = {
        ("c0", "pkg/a.py"): _ROWS + "\n\n" + keep,
        ("c0", "pkg/c.py"): "c = 0\n",
        ("c1", "pkg/b.py"): moved,
        ("c1", "pkg/c.py"): "c = 0\n",
        ("c2", "pkg/b.py"): moved,
        ("c2", "pkg/c.py"): "c = 1\n",
    }
    if copied_first:  # there before, then edited elsewhere in the file: the mirror finds it
        commits[("c0", "pkg/b.py")] = _ROWS
        commits[("c1", "pkg/b.py")] = commits[("c2", "pkg/b.py")] = _ROWS + "\n# touched\n"
    searched: list[tuple[str, str, str]] = []

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def candidates(org, cns, *, names=None, qualified_names=None):
        held = [Definition("pkg/a.py", "pkg.a::fetch_rows", "fetch_rows")] if stale_source else []
        return held + (
            [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")] if indexed else []
        )

    async def containing(base, head, literal, *, limit):
        # as `RepoReads.containing`: the changed files naming it, none from `limit` on
        searched.append((head, literal, base))
        changed = {p for c, p in commits if c == head and commits[(c, p)] != commits.get((base, p))}
        hits = sorted(p for p in changed if literal in commits[(head, p)])
        return [] if len(hits) >= limit else hits

    async def is_ancestor(ancestor, descendant):
        return ancestor <= descendant  # one line of history: c0, c1, c2

    async def range_of(base, head):
        paths = {p for c, p in commits if c in (base, head)}
        changed = {p for p in paths if commits.get((base, p)) != commits.get((head, p))}
        return anchor_reads.Range(base, {p: p if (head, p) in commits else "" for p in changed})

    _reads(monkeypatch, files, at)
    _history(monkeypatch, files, commits)
    monkeypatch.setattr(files, "containing", containing)
    monkeypatch.setattr(files, "is_ancestor", is_ancestor)
    monkeypatch.setattr(files, "range", range_of)
    monkeypatch.setattr(code_links.code, "candidates", candidates)
    (d,) = [x for x in _file("pkg/a.py", _ROWS).defs if x.name == "fetch_rows"]
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": d.qualified_name,
            "anchored_path": "pkg/a.py",
            "anchored_name": d.qualified_name,
            "anchored_commit": "c0",
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c0",
            "memory_id": "m1",
            "version": 1,
        }
    )
    return row, searched


_MOVED = anchor_reads.Range("c0", {"pkg/a.py": "", "pkg/b.py": "pkg/b.py"})


@pytest.mark.asyncio
@pytest.mark.parametrize("indexed", [True, False], ids=["indexed", "index-behind-the-mirror"])
async def test_a_name_moved_into_a_new_module_is_followed_whether_or_not_the_index_has_it(
    monkeypatch, indexed
) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, searched = _moved_module_world(monkeypatch, files, indexed)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], _MOVED, "c1", files)
    assert [(m.link.state, m.link.path) for m in moves] == [("moved", "pkg/b.py")]
    assert searched == [("c1", "fetch_rows", "c0")]


@pytest.mark.asyncio
async def test_a_move_is_followed_while_the_index_still_holds_the_old_definition(
    monkeypatch,
) -> None:
    # both files past the cap: the index still has a.py's definition and lacks b.py
    files = code_link_pass.repo_reads("o", "code-a")
    row, _ = _moved_module_world(monkeypatch, files, indexed=False, stale_source=True)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], _MOVED, "c1", files)
    assert [(m.link.state, m.link.path) for m in moves] == [("moved", "pkg/b.py")]


@pytest.mark.asyncio
async def test_a_copy_the_index_does_not_hold_is_still_another_definition(monkeypatch) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, searched = _moved_module_world(monkeypatch, files, indexed=False, copied_first=True)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], _MOVED, "c1", files)
    assert searched == [("c1", "fetch_rows", "c0")]  # the mirror found b.py's copy
    assert [(m.link.state, m.link.path) for m in moves] == [("missing", "pkg/a.py")]


@pytest.mark.asyncio
async def test_a_link_lost_while_the_index_lagged_comes_back_once_the_index_has_its_move(
    monkeypatch,
) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, _ = _moved_module_world(monkeypatch, files, indexed=True)
    # as an older build wrote it, while the index lacked b.py: missing since c1, still
    # holding c0, the commit it was last read at
    lost = row | {"state": "missing", "changed_since": "c1"}

    async def lost_rows(org, cns, *, days):
        return [lost]

    monkeypatch.setattr(code_links.store, "lost", lost_rows)
    # `_lost` hands it to a recheck once a range touches a file the index places it in
    later = anchor_reads.Range("c1", {"pkg/b.py": "pkg/b.py", "pkg/c.py": "pkg/c.py"})
    assert await anchor_follow._lost(MEMORY_LINKS, "o", "code-a", set(later.paths)) == [lost]
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [lost], later, "c2", files)
    assert [(m.link.state, m.link.path) for m in moves] == [("moved", "pkg/b.py")]


@pytest.mark.asyncio
async def test_a_missing_link_is_never_handed_to_an_edited_copy_the_mirror_finds(
    monkeypatch,
) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, searched = _moved_module_world(monkeypatch, files, indexed=False, edited=True)
    lost = row | {"state": "missing", "changed_since": "c1"}
    later = anchor_reads.Range("c1", {"pkg/c.py": "pkg/c.py"})
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [lost], later, "c2", files)
    assert searched == [("c2", "fetch_rows", "c0")]  # the mirror was searched
    assert moves == []  # and the copy it found leaves the link missing


@pytest.mark.asyncio
async def test_a_full_recheck_of_a_missing_link_leaves_it_to_the_index(monkeypatch) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, searched = _moved_module_world(monkeypatch, files, indexed=False)
    lost = row | {"state": "missing", "changed_since": "c1"}
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [lost], None, "c1", files)
    assert searched == [] and moves == []


@pytest.mark.asyncio
async def test_an_unresolved_link_is_searched_from_its_own_check_on_a_later_range(
    monkeypatch,
) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, searched = _moved_module_world(monkeypatch, files, indexed=False)
    unsure = row | {"state": "unresolved", "changed_since": "c1"}
    later = anchor_reads.Range("c1", {"pkg/c.py": "pkg/c.py"})  # touches no b.py
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [unsure], later, "c2", files)
    assert searched == [("c2", "fetch_rows", "c0")]
    assert [(m.link.state, m.link.path) for m in moves] == [("moved", "pkg/b.py")]


@pytest.mark.asyncio
async def test_a_mirror_git_cannot_read_leaves_a_lost_name_unresolved(monkeypatch) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, _ = _moved_module_world(monkeypatch, files, indexed=False)

    async def containing(base, head, literal, *, limit):
        return None

    monkeypatch.setattr(files, "containing", containing)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], _MOVED, "c1", files)
    assert [(m.link.state, m.link.changed_since) for m in moves] == [("unresolved", "c1")]


@pytest.mark.asyncio
async def test_a_name_too_many_changed_files_hold_leaves_the_index_verdict(monkeypatch) -> None:
    # `close` or `parse` in a wide commit: callers fill the page, so the mirror adds
    # nothing and the link settles as the index says, never unresolved for good
    monkeypatch.setattr(settings, "memory_code_links_mirror_naming_files", 1)  # b.py fills it
    files = code_link_pass.repo_reads("o", "code-a")
    row, _ = _moved_module_world(monkeypatch, files, indexed=False)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], _MOVED, "c1", files)
    assert [(m.link.state, m.link.path) for m in moves] == [("missing", "pkg/a.py")]


@pytest.mark.asyncio
async def test_the_mirror_is_not_searched_over_a_range_too_wide_or_unread(monkeypatch) -> None:
    monkeypatch.setattr(anchor_reads.RepoReads, "containing", _REAL_CONTAINING)
    monkeypatch.setattr(settings, "memory_code_links_mirror_changed_files", 1)
    files = code_link_pass.repo_reads("o", "code-a")
    seen: list[set[str] | None] = [None, {"a.py", "b.py"}]

    async def touched(base, head):
        return seen.pop(0)

    async def grep(*a, **k):
        raise AssertionError("not searched")

    async def ingest_scope(org, cns, commit):
        return SimpleNamespace(under=lambda path: True, takes=lambda path: True)

    monkeypatch.setattr(files, "touched", touched)
    monkeypatch.setattr(code_links.code, "grep_words", grep)
    monkeypatch.setattr(code_links.code, "ingest_scope", ingest_scope)
    assert await files.containing("c0", "c1", "f", limit=5) == []  # the range is unread
    assert await files.containing("b0", "c1", "f", limit=5) == []  # too wide


@pytest.mark.asyncio
async def test_the_changed_files_bound_counts_only_paths_under_the_prefixes(monkeypatch) -> None:
    monkeypatch.setattr(anchor_reads.RepoReads, "containing", _REAL_CONTAINING)
    monkeypatch.setattr(settings, "memory_code_links_mirror_changed_files", 1)
    files = code_link_pass.repo_reads("o", "code-a")
    searched: list[list[str]] = []

    async def touched(base, head):
        return {"src/a.py", "docs/x.py", "tools/y.py", "tools/z.py"}

    async def ingest_scope(org, cns, commit):
        return SimpleNamespace(under=lambda p: p.startswith("src/"), takes=lambda p: True)

    async def grep(scope, commit, literal, paths, *, limit):
        searched.append(paths)
        return []

    monkeypatch.setattr(files, "touched", touched)
    monkeypatch.setattr(code_links.code, "ingest_scope", ingest_scope)
    monkeypatch.setattr(code_links.code, "grep_words", grep)
    assert await files.containing("b0", "c1", "f", limit=5) == []
    assert searched == [["src/a.py"]]  # four changed, one under the prefix: within the bound


@pytest.mark.asyncio
async def test_a_mirror_grep_names_files_as_written(tmp_path) -> None:
    from server.code.app.index import gitrepo

    git, commit = _repo(tmp_path)
    head = commit(
        {
            "café.py": "fetch_rows()\n",
            "a[1].py": "fetch_rows()\n",
            'q"uote.py': "fetch_rows()\n",
            "ab.py": "x\n",
            "pre.py": "prefetch_rows()\n",  # the name inside a longer word: not it
        }
    )
    paths = ("café.py", "a[1].py", 'q"uote.py', "ab.py", "pre.py")
    found = await gitrepo.grep_paths(
        str(tmp_path / ".git"), head, "fetch_rows", paths, literal_paths=True, word=True
    )
    assert sorted(found) == ["a[1].py", "café.py", 'q"uote.py']


@pytest.mark.asyncio
async def test_a_mirror_grep_for_lines_finds_a_file_holding_any_of_them(tmp_path) -> None:
    from server.code.app import memory_links

    git, commit = _repo(tmp_path)
    head = commit(
        {
            "a.py": "def f(n):\n        for i in range(start, n):\n            pass\n",
            "b.py": "def g(rows):\n    return sorted(rows, key=len)\n",
            "c.py": "def h():\n    return 0\n",
            "-e.py": "x = sorted(rows, key=len)\n",  # a path git must not read as an option
        }
    )
    scope = SimpleNamespace(cfg=SimpleNamespace(git_dir=str(tmp_path / ".git"), namespace="n"))
    # as written, wherever it is indented; a line that starts as an option is a line
    lines = ["for i in range(start, n):", "sorted(rows, key=len)", "--not-there"]
    paths = ["a.py", "b.py", "c.py", "-e.py"]
    found = await memory_links.grep_lines(scope, head, lines, paths, limit=10)
    assert sorted(found) == ["-e.py", "a.py", "b.py"]
    assert await memory_links.grep_lines(scope, head, [], paths, limit=10) == []


@pytest.mark.asyncio
async def test_an_edited_move_the_index_settles_is_followed_when_the_mirror_cannot_answer(
    monkeypatch,
) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, _ = _moved_module_world(monkeypatch, files, indexed=True, edited=True)

    async def containing(base, head, literal, *, limit):
        return None  # git could not be read

    monkeypatch.setattr(files, "containing", containing)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], _MOVED, "c1", files)
    assert [(m.link.state, m.link.path) for m in moves] == [("changed", "pkg/b.py")]


@pytest.mark.asyncio
async def test_a_file_naming_it_that_does_not_parse_adds_no_definition(monkeypatch) -> None:
    # through the real search: z.py names it and does not parse, b.py holds the edited
    # move; z.py adds nothing, so the move is followed
    files = code_link_pass.repo_reads("o", "code-a")
    row, _ = _moved_module_world(monkeypatch, files, indexed=False, edited=True)
    monkeypatch.setattr(files, "containing", _REAL_CONTAINING.__get__(files))
    scope = SimpleNamespace(under=lambda path: True, takes=lambda path: True)
    names = files.names

    async def ingest_scope(org, cns, commit):
        return scope

    async def grep(scope, commit, literal, paths, *, limit):
        return ["pkg/b.py", "pkg/z.py"]

    async def indexed_names(scope, commit, path):
        if path == "pkg/z.py":
            raise code_links.code.ParseFailed(path, "parse: SyntaxError")
        return await names(commit, path)

    monkeypatch.setattr(code_links.code, "ingest_scope", ingest_scope)
    monkeypatch.setattr(code_links.code, "grep_words", grep)
    monkeypatch.setattr(code_links.code, "indexed_names", indexed_names)
    assert await files.containing("c0", "c1", "fetch_rows", limit=5) == ["pkg/b.py"]
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], _MOVED, "c1", files)
    assert [(m.link.state, m.link.path) for m in moves] == [("changed", "pkg/b.py")]


@pytest.mark.asyncio
async def test_the_mirror_search_reads_what_the_ingest_indexes(monkeypatch, tmp_path) -> None:
    from dataclasses import replace

    from server.code.app import memory_links
    from server.code.app.index.repo_registry import row_to_config
    from server.code.domain.index import repos

    git, commit = _repo(tmp_path)
    head = commit(
        {
            ".loomignore": "gen/\n",
            "pkg/b.py": "def fetch_rows():\n    return 1\n",
            "gen/rows.py": "def fetch_rows():\n    return 2\n",  # the ignore file refuses it
            # generated: declared, not searched, so its definitions are indexed
            "pkg/mock.py": "# @generated\ndef fetch_rows():\n    return 3\n",
            "pkg/blob.bin": "fetch_rows\0\0",  # binary: refused
        }
    )
    # an entry added from the page: its `path_prefixes` column is empty, and the row reads
    # back as the whole tree, the operator entry's ("",), never `()`, which an ingest plan
    # tests paths against `startswith(prefixes)` and keeps none of
    base = row_to_config({"org": "o", "namespace": "code-a", "repo": "o/a", "path_prefixes": []})
    assert base.path_prefixes == repos.WHOLE_TREE == ("",)
    cfg = replace(base, git_dir=str(tmp_path / ".git"), exclude_generated=True)
    monkeypatch.setattr(memory_links, "repo_for_namespace", lambda org, ns: cfg)
    monkeypatch.setattr(anchor_reads.RepoReads, "containing", _REAL_CONTAINING)
    touched = {"gen/rows.py", "pkg/b.py", "pkg/mock.py", "pkg/blob.bin"}

    def reads() -> Any:
        files = code_link_pass.repo_reads("o", "code-a")

        async def changed(base, head):
            return touched

        monkeypatch.setattr(files, "touched", changed)
        return files

    found = await reads().containing("c0", head, "fetch_rows", limit=4)
    # the whole tree reaches the search: `pkg/b.py` is under no prefix the row names and is
    # kept, as the ingest plans it
    assert found == ["pkg/b.py", "pkg/mock.py"]
    # a path refused by name is left out before the page is counted, by content after
    assert await reads().containing("c0", head, "fetch_rows", limit=3) == []
    prefixed = replace(cfg, path_prefixes=("gen/",))
    monkeypatch.setattr(memory_links, "repo_for_namespace", lambda org, ns: prefixed)
    assert await reads().containing("c0", head, "fetch_rows", limit=4) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "errno_", [errno.E2BIG, errno.ENOENT], ids=["argument-list-too-long", "no-git"]
)
async def test_a_grep_that_cannot_start_is_a_git_error(monkeypatch, errno_) -> None:
    from server.code.app.index import gitrepo

    async def cannot_start(*a, **k):
        raise OSError(errno_, "cannot start")

    monkeypatch.setattr(gitrepo.asyncio, "create_subprocess_exec", cannot_start)
    with pytest.raises(gitrepo.GitError) as raised:
        await gitrepo.grep_paths("/nowhere", "a" * 40, "f", ("x.py",))
    # E2BIG is the arguments being too long, which leaves the index's verdict; one
    # short path is not what made them so
    assert (type(raised.value) is gitrepo.ArgumentsTooLong) == (errno_ == errno.E2BIG)
    # paths that alone are past the system's limit are: each counts its four bytes, its
    # NUL and its pointer
    alone = 2 * (4 + 1 + struct.calcsize("P"))
    for limit, kind in ((alone, gitrepo.ArgumentsTooLong), (alone - 1, gitrepo.PathsTooLong)):
        monkeypatch.setattr(gitrepo.os, "sysconf", lambda name, n=limit: {"SC_ARG_MAX": n}[name])
        with pytest.raises(gitrepo.GitError) as raised:
            await gitrepo.grep_paths("/nowhere", "a" * 40, "f", ("x.py", "y.py"))
        assert (type(raised.value) is kind) == (errno_ == errno.E2BIG)
    # lines of source are counted, never quoted: one may hold a literal
    with pytest.raises(gitrepo.GitError) as raised:
        await gitrepo.grep_paths("/nowhere", "a" * 40, ['key = "s3cret"', "x = 1"], ("x.py",))
    assert "s3cret" not in str(raised.value) and "2 literals" in str(raised.value)


@pytest.mark.asyncio
async def test_the_mirror_is_searched_for_a_name_without_its_ordinal(monkeypatch) -> None:
    # the grep reads a link's name without the index's `#N` ordinal (the fixture's Python
    # numbers no duplicate, so this checks the search, not where the link goes)
    files = code_link_pass.repo_reads("o", "code-a")
    row, searched = _moved_module_world(monkeypatch, files, indexed=False)
    second = row | {"qualified_name": row["qualified_name"] + "#2"}
    await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [second], _MOVED, "c1", files)
    assert searched == [("c1", "fetch_rows", "c0")]


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["too-many-arguments", "paths-too-long", "timed-out"])
async def test_paths_too_many_for_git_leave_the_index_verdict(monkeypatch, why) -> None:
    from server.code.app import memory_links
    from server.code.app.index import gitrepo

    cut = {
        "too-many-arguments": gitrepo.ArgumentsTooLong,
        "paths-too-long": gitrepo.PathsTooLong,
        "timed-out": gitrepo.GrepTimedOut,
    }[why]

    async def too_many(*a, **k):
        raise cut("many paths")

    monkeypatch.setattr(gitrepo, "grep_paths", too_many)
    scope = SimpleNamespace(cfg=SimpleNamespace(git_dir="/nowhere", namespace="code-a"))
    assert await memory_links.grep_words(scope, "c1", "f", ["a.py"], limit=5) == []
    # no index answers for a line: a search cut short found nothing out. A timeout is
    # the paths', as are paths too long alone, and each is raised for the caller to stop
    # searching them
    if why != "too-many-arguments":
        with pytest.raises(cut):
            await memory_links.grep_lines(scope, "c1", ["f(x)"], ["a.py"], limit=5)
    else:
        assert await memory_links.grep_lines(scope, "c1", ["f(x)"], ["a.py"], limit=5) is None


@pytest.mark.asyncio
async def test_a_file_over_the_ingest_byte_cap_adds_no_definition(monkeypatch, tmp_path) -> None:
    from dataclasses import replace

    from server.code.app import memory_links
    from server.code.app.index.repo_registry import row_to_config

    git, commit = _repo(tmp_path)
    head = commit({"pkg/big.py": "def fetch_rows():\n    return 1\n" + "# pad\n" * 50})
    base = row_to_config({"org": "o", "namespace": "code-a", "repo": "o/a"})
    scope = memory_links.IngestScope(
        replace(base, git_dir=str(tmp_path / ".git")), code_links.code.Denylist()
    )
    monkeypatch.setattr(settings, "code_ingest_max_file_bytes", 64)
    assert await memory_links.indexed_names(scope, head, "pkg/big.py") is None
    monkeypatch.setattr(settings, "code_ingest_max_file_bytes", 1 << 20)
    assert await memory_links.indexed_names(scope, head, "pkg/big.py") == {"pkg.big::fetch_rows"}


@pytest.mark.asyncio
async def test_a_missing_link_stays_missing_when_the_mirror_cannot_be_read(monkeypatch) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, _ = _moved_module_world(monkeypatch, files, indexed=False)

    async def containing(base, head, literal, *, limit):
        return None

    monkeypatch.setattr(files, "containing", containing)
    lost = row | {"state": "missing", "changed_since": "c1"}
    later = anchor_reads.Range("c1", {"pkg/c.py": "pkg/c.py"})
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [lost], later, "c2", files)
    assert moves == []  # never unresolved: a missing link is not made unsure


@pytest.mark.asyncio
async def test_a_missing_link_checked_at_head_searches_nothing(monkeypatch) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, searched = _moved_module_world(monkeypatch, files, indexed=False)
    monkeypatch.setattr(files, "containing", _REAL_CONTAINING.__get__(files))

    async def grep(*a, **k):
        raise AssertionError("not searched")

    monkeypatch.setattr(code_links.code, "grep_words", grep)
    lost = row | {"state": "missing", "changed_since": "c1", "checked_commit": "c1"}
    later = anchor_reads.Range("c1", {"pkg/c.py": "pkg/c.py"})
    assert (
        await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [lost], later, "c1", files) == []
    )


@pytest.mark.asyncio
async def test_a_found_definition_that_cannot_be_fingerprinted_leaves_a_live_link_unsure(
    monkeypatch,
) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    row, _ = _moved_module_world(monkeypatch, files, indexed=False, edited=True)

    async def no_fingerprints(commit, path, qualified_name):
        raise code_links.code.ParseFailed(path, "fingerprint failed")

    monkeypatch.setattr(files, "defs", no_fingerprints)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], _MOVED, "c1", files)
    assert [m.link.state for m in moves] == ["unresolved"]


# ---- a definition renamed as it moved to another file or scope -----------------------

_LONG_ROWS = (
    "def fetch_rows(n, start=0):\n    out = []\n    for i in range(start, n):\n"
    "        if i % 2:\n            out.append(i)\n        else:\n            out.append(-i)\n"
    "    return sorted(out)\n"
)
_KEEP = "def keep():\n    return 0\n"


def _renaming_world(
    monkeypatch, commits: dict[tuple[str, str], str], *, renames: dict[str, str] | None = None
) -> tuple[Any, dict[str, Any]]:
    """A repository whose history is `commits` ((commit, path) -> text, the commits in
    name order, `renames` old path -> new) read through the real `RepoReads.turnover`,
    with nothing in the index; and the fresh link on pkg/a.py's `fetch_rows` read at c0."""
    monkeypatch.setattr(anchor_reads.RepoReads, "turnover", _REAL_TURNOVER)
    files = code_link_pass.repo_reads("o", "code-a")
    renames = renames or {}

    async def at(commit, path):
        src = commits.get((commit, path))
        return _file(path, src) if src is not None else None

    async def range_of(base, head):
        paths = {p for c, p in commits if c in (base, head)} - set(renames.values())
        changed = {p for p in paths if commits.get((base, p)) != commits.get((head, p))}
        kept = {p: renames.get(p, p if (head, p) in commits else "") for p in changed}
        return anchor_reads.Range(base, kept)

    async def is_ancestor(ancestor, descendant):
        return ancestor <= descendant

    async def nothing(org, cns, **kw):
        return []

    async def ingest_scope(org, cns, commit):
        return SimpleNamespace(under=lambda path: True, takes=lambda path: True)

    async def indexed_names(scope, commit, path):
        return await files.names(commit, path)

    async def grep_lines(scope, commit, lines, paths, *, limit):
        held = [p for p in paths if any(x in commits.get((commit, p), "") for x in lines)]
        return held[:limit]

    _reads(monkeypatch, files, at)
    monkeypatch.setattr(files, "range", range_of)
    monkeypatch.setattr(files, "is_ancestor", is_ancestor)
    monkeypatch.setattr(code_links.code, "candidates", nothing)
    monkeypatch.setattr(code_links.code, "ingest_scope", ingest_scope)
    monkeypatch.setattr(code_links.code, "indexed_names", indexed_names)
    monkeypatch.setattr(code_links.code, "grep_lines", grep_lines)
    (d,) = [
        x for x in _file("pkg/a.py", commits[("c0", "pkg/a.py")]).defs if x.name == "fetch_rows"
    ]
    row = _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "pkg/a.py",
            "qualified_name": d.qualified_name,
            "anchored_path": "pkg/a.py",
            "anchored_name": d.qualified_name,
            "anchored_commit": "c0",
            "body_hash": d.body_hash,
            "checked_hash": d.body_hash,
            "state": "fresh",
            "changed_since": "",
            "checked_commit": "c0",
            "memory_id": "m1",
            "version": 1,
        }
    )
    return files, row


async def _followed(files: Any, row: dict[str, Any], base: str = "c0", head: str = "c1") -> list:
    changed = await files.range(base, head)
    moves = await anchor_follow._recheck(MEMORY_LINKS, "o", "code-a", [row], changed, head, files)
    return [(m.link.state, m.link.path, m.link.qualified_name) for m in moves]


@pytest.mark.asyncio
@pytest.mark.parametrize("kept", [True, False], ids=["file-kept", "file-deleted"])
async def test_a_definition_renamed_as_it_moved_to_another_file_is_followed(
    monkeypatch, kept: bool
) -> None:
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
    } | ({("c1", "pkg/a.py"): _KEEP} if kept else {})
    files, row = _renaming_world(monkeypatch, commits)
    assert await _followed(files, row) == [("moved", "pkg/b.py", "pkg.b::warm_up")]
    assert files.wide_ranges == 0


@pytest.mark.asyncio
async def test_a_definition_renamed_as_it_moved_into_a_renamed_file_is_followed(
    monkeypatch,
) -> None:
    # c.py became b.py and took the definition under a new name: nothing b.py had as
    # c.py is new, the definition is
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c0", "pkg/c.py"): "def other():\n    return 1\n",
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "pkg/b.py"): "def other():\n    return 1\n\n\n"
        + _LONG_ROWS.replace("fetch_rows", "warm_up"),
    }
    files, row = _renaming_world(monkeypatch, commits, renames={"pkg/c.py": "pkg/b.py"})
    assert await _followed(files, row) == [("moved", "pkg/b.py", "pkg.b::warm_up")]


@pytest.mark.asyncio
async def test_a_name_the_other_file_already_defined_is_not_the_renamed_one(monkeypatch) -> None:
    # warm_up was in b.py before fetch_rows went: another definition, however alike
    theirs = _LONG_ROWS.replace("fetch_rows", "warm_up")
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c0", "pkg/b.py"): theirs,
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "pkg/b.py"): theirs + "\n\nX = 1\n",
    }
    files, row = _renaming_world(monkeypatch, commits)
    assert await _followed(files, row) == [("missing", "pkg/a.py", "pkg.a::fetch_rows")]


@pytest.mark.asyncio
@pytest.mark.parametrize("renamed", [False, True], ids=["file-kept", "file-renamed"])
async def test_its_tokens_under_a_name_the_other_file_had_for_another_text_are_followed(
    monkeypatch, renamed: bool
) -> None:
    # b.py had a `warm_up` of its own, which now holds the removed definition's tokens:
    # the commit put it under that name, where a copy that was already there is another
    # definition. What the name held is read at the file's old path
    was = "pkg/c.py" if renamed else "pkg/b.py"
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c0", was): "def warm_up(host):\n    return connect(host).ping()\n",
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
    }
    files, row = _renaming_world(monkeypatch, commits, renames={was: "pkg/b.py"} if renamed else {})
    assert await _followed(files, row) == [("moved", "pkg/b.py", "pkg.b::warm_up")]


@pytest.mark.asyncio
async def test_a_name_whose_old_text_cannot_be_read_is_not_the_renamed_one(monkeypatch) -> None:
    # b.py at c0 does not parse: what `warm_up` held there is unknown, so it stays a name
    # the file had
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c0", "pkg/b.py"): "def warm_up(host):\n    return connect(host).ping()\n",
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
    }
    files, row = _renaming_world(monkeypatch, commits)
    at = files.at

    async def unparsed(commit, path):
        if (commit, path) == ("c0", "pkg/b.py"):
            raise code_links.code.ParseFailed(path, "syntax")
        return await at(commit, path)

    monkeypatch.setattr(files, "at", unparsed)
    assert await _followed(files, row) == [("missing", "pkg/a.py", "pkg.a::fetch_rows")]


@pytest.mark.asyncio
async def test_a_missing_link_is_not_handed_to_a_definition_renamed_elsewhere(monkeypatch) -> None:
    # deleted at c1 and read missing then; a definition of its shape added at c2 is new code
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c1", "pkg/a.py"): _KEEP,
        ("c2", "pkg/a.py"): _KEEP + "\n\nX = 1\n",
        ("c2", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
    }
    files, row = _renaming_world(monkeypatch, commits)
    lost = row | {"state": "missing", "changed_since": "c1"}
    assert await _followed(files, lost, "c1", "c2") == []


def _reads_counted(monkeypatch, files: Any) -> list[tuple[str, str]]:
    """The (commit, path) of every file `files` parses from here on."""
    read: list[tuple[str, str]] = []
    at = files.at

    async def counted(commit, path):
        read.append((commit, path))
        return await at(commit, path)

    monkeypatch.setattr(files, "at", counted)
    return read


def _wide(commits: dict[tuple[str, str], str], n: int = 3) -> dict[tuple[str, str], str]:
    """`commits` with `n` more files changed at c1, none holding a line of `_LONG_ROWS`."""
    return commits | {("c1", f"pkg/n{i}.py"): f"def n{i}():\n    return {i}\n" for i in range(n)}


@pytest.mark.asyncio
@pytest.mark.parametrize("edited", [False, True], ids=["its-tokens", "nearly-its-text"])
async def test_a_range_past_the_file_cap_is_read_where_the_definitions_lines_are(
    monkeypatch, caplog, edited: bool
) -> None:
    theirs = _LONG_ROWS.replace("fetch_rows", "warm_up")
    commits = _wide(
        {
            ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
            ("c1", "pkg/a.py"): _KEEP,
            ("c1", "pkg/b.py"): theirs.replace("(n, start=0)", "(n, start=0, step=1)")
            if edited
            else theirs,
        }
    )
    files, row = _renaming_world(monkeypatch, commits)
    monkeypatch.setattr(anchor_follow, "_MAX_ELSEWHERE", 2)  # five changed
    read = _reads_counted(monkeypatch, files)
    with caplog.at_level(logging.INFO, logger=anchor_reads.log.name):
        state = "changed" if edited else "moved"
        assert await _followed(files, row) == [(state, "pkg/b.py", "pkg.b::warm_up")]
    # read whole it is not: only the link's file and the one holding its lines are parsed
    assert await files.turnover("c0", "c1", limit=2) is None
    assert {path for _, path in read} == {"pkg/a.py", "pkg/b.py"}
    # counted once a range, however many links are lost over it
    assert files.wide_ranges == 1
    assert not caplog.records


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "why", ["too-many-hold-them", "git-cannot-search", "git-cannot-finish", "past-the-setting"]
)
async def test_a_wide_range_whose_files_cannot_be_told_is_not_searched(
    monkeypatch, caplog, why: str
) -> None:
    commits = _wide(
        {
            ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
            ("c1", "pkg/a.py"): _KEEP,
            ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
        }
    )
    if why == "too-many-hold-them":  # b.py and two more: past the two a whole read may parse
        commits |= {
            ("c1", f"pkg/h{i}.py"): f"def h{i}(out):\n    return sorted(out)\n" for i in (0, 1)
        }
    if why == "past-the-setting":
        monkeypatch.setattr(settings, "memory_code_links_mirror_changed_files", 4)
    files, row = _renaming_world(monkeypatch, commits)
    monkeypatch.setattr(anchor_follow, "_MAX_ELSEWHERE", 2)
    if why in ("git-cannot-search", "git-cannot-finish"):

        async def no_search(scope, commit, lines, paths, *, limit):
            if why == "git-cannot-finish":
                raise code_links.code.GrepTimedOut("git grep 1 literals timed out")
            return None

        monkeypatch.setattr(code_links.code, "grep_lines", no_search)
    read = _reads_counted(monkeypatch, files)
    with caplog.at_level(logging.INFO, logger=anchor_reads.log.name):
        assert await _followed(files, row) == [("missing", "pkg/a.py", "pkg.a::fetch_rows")]
        # a second link lost over the range: the warning is logged once a range
        lines = ["return sorted(out)"]
        assert await files.turnover_holding("c0", "c1", lines, "pkg/z.py", limit=2) is None
    # no file is parsed for a range that is not searched, but the link's own
    assert {path for _, path in read} == {"pkg/a.py"}
    assert files.wide_ranges == 1
    logged = [(r.levelname, r.getMessage()) for r in caplog.records]
    changed = 7 if why == "too-many-hold-them" else 5
    if why == "past-the-setting":
        # a warning, the only trace when `code.refresh` rechecks: it keeps no pass outcome
        assert logged == [
            (
                "WARNING",
                "memory links: no renamed definition searched for across files: 5 files "
                "changed in c0..c1 of code-a, past memory_code_links_mirror_changed_files",
            )
        ]
    else:
        reason = (
            "its lines are in too many" if why == "too-many-hold-them" else "git cannot search them"
        )
        # what git cannot finish is the range's, said once; what it cannot run, or whose
        # lines are in too many files, is each definition's
        assert logged == [
            (
                "INFO",
                f"memory links: a definition not searched for across the {changed} files "
                f"changed in c0..c1 of code-a: {reason}",
            )
        ] * (1 if why == "git-cannot-finish" else 2)


@pytest.mark.asyncio
async def test_a_wide_range_parses_no_more_files_than_a_range_read_whole(monkeypatch) -> None:
    # the link's file, b.py and h0.py hold its lines: three files, where a whole read may
    # parse three and no more
    commits = _wide(
        {
            ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
            ("c1", "pkg/a.py"): _KEEP,
            ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
            ("c1", "pkg/h0.py"): "def h0(out):\n    return sorted(out)\n",
        },
        n=6,
    )
    files, row = _renaming_world(monkeypatch, commits)
    monkeypatch.setattr(anchor_follow, "_MAX_ELSEWHERE", 3)  # nine changed
    read = _reads_counted(monkeypatch, files)
    assert await _followed(files, row) == [("moved", "pkg/b.py", "pkg.b::warm_up")]
    assert {path for _, path in read} == {"pkg/a.py", "pkg/b.py", "pkg/h0.py"}
    # one file more holds a line: with the link's own, more than a whole read may parse
    commits |= {("c1", "pkg/h1.py"): "def h1(out):\n    return sorted(out)\n"}
    files, row = _renaming_world(monkeypatch, commits)
    read = _reads_counted(monkeypatch, files)
    assert await _followed(files, row) == [("missing", "pkg/a.py", "pkg.a::fetch_rows")]
    assert {path for _, path in read} == {"pkg/a.py"}


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["timed-out", "too-many-arguments"])
async def test_an_unresolved_link_stays_unresolved_when_the_line_search_is_cut_short(
    monkeypatch, caplog, why: str
) -> None:
    # c2 changes 33 other files and git does not finish the search for the lines: no
    # file was shown to hold none of them, so the two candidates may still be there
    from server.code.app.index import gitrepo

    two = {p: src for (c, p), src in _two_that_may_be_it({}).items() if c == "c1"}
    others = {f"pkg/n{i}.py": f"N{i} = 1\n" for i in range(33)}
    files, row = _renaming_world(monkeypatch, _two_that_may_be_it(two | others))
    assert await _followed(files, row) == [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")]

    async def cut_short(*a, **k):
        raise (gitrepo.GrepTimedOut if why == "timed-out" else gitrepo.ArgumentsTooLong)("lines")

    async def ingest_scope(org, cns, commit):
        cfg = SimpleNamespace(git_dir="/nowhere", namespace="code-a")
        return SimpleNamespace(under=lambda path: True, takes=lambda path: True, cfg=cfg)

    monkeypatch.setattr(gitrepo, "grep_paths", cut_short)
    monkeypatch.setattr(code_links.code, "ingest_scope", ingest_scope)
    monkeypatch.setattr(code_links.code, "grep_lines", _REAL_GREP_LINES)
    lost = row | {"state": "unresolved", "changed_since": "c1"}
    with caplog.at_level(logging.INFO, logger=anchor_reads.log.name):
        assert await _followed(files, lost, "c1", "c2") == []
    cut = "GrepTimedOut" if why == "timed-out" else "ArgumentsTooLong"
    # the warning counts the lines searched for: a line of source may hold a literal
    assert [r.getMessage() for r in caplog.records] == [
        f"memory links: mirror search for 3 of its lines over 36 paths of code-a cut short: {cut}",
        "memory links: a definition not searched for across the 36 files changed in "
        "c0..c2 of code-a: git cannot search them",
    ]


@pytest.mark.asyncio
async def test_a_line_search_git_cannot_finish_is_not_made_again_over_the_range(
    monkeypatch,
) -> None:
    # the paths are the same for every lost definition of a range: the second one's
    # search would wait as long as the first
    commits = _wide({("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS, ("c1", "pkg/a.py"): _KEEP})
    files, _ = _renaming_world(monkeypatch, commits)
    searched = []

    async def no_search(scope, commit, lines, paths, *, limit):
        searched.append(list(lines))
        raise code_links.code.GrepTimedOut("git grep 1 literals timed out")

    monkeypatch.setattr(code_links.code, "grep_lines", no_search)
    for line in ("a line of one definition", "a line of another"):
        assert await files.turnover_holding("c0", "c1", [line], "pkg/a.py", limit=2) is None
    assert searched == [["a line of one definition"]]


@pytest.mark.asyncio
async def test_a_line_search_that_fails_on_one_definitions_lines_is_made_for_the_next(
    monkeypatch, caplog
) -> None:
    # git takes each line as an argument, and one definition lost over the range holds a
    # line past what an argument may be: that search fails on its lines, not on the range
    from server.code.app.index import gitrepo

    commits = _wide(
        {
            ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
            ("c1", "pkg/a.py"): _KEEP,
            ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
        }
    )
    files, row = _renaming_world(monkeypatch, commits)
    monkeypatch.setattr(anchor_follow, "_MAX_ELSEWHERE", 2)  # five changed
    blob = "BLOB = '" + "9" * 131_072 + "'"

    async def grep_paths(git_dir, rev, literals, paths, **kw):
        if any(len(one) >= 131_072 for one in literals):
            raise gitrepo.ArgumentsTooLong("git grep 1 literals: 5 paths")
        return [p for p in paths if any(one in commits.get((rev, p), "") for one in literals)]

    async def ingest_scope(org, cns, commit):
        cfg = SimpleNamespace(git_dir="/nowhere", namespace="code-a")
        return SimpleNamespace(under=lambda path: True, takes=lambda path: True, cfg=cfg)

    monkeypatch.setattr(gitrepo, "grep_paths", grep_paths)
    monkeypatch.setattr(code_links.code, "ingest_scope", ingest_scope)
    monkeypatch.setattr(code_links.code, "grep_lines", _REAL_GREP_LINES)
    with caplog.at_level(logging.INFO, logger=anchor_reads.log.name):
        assert await files.turnover_holding("c0", "c1", [blob], "pkg/z.py", limit=2) is None
        assert await _followed(files, row) == [("moved", "pkg/b.py", "pkg.b::warm_up")]
    # the failed search is said for its definition alone
    assert [r.getMessage() for r in caplog.records] == [
        "memory links: mirror search for 1 of its lines over 5 paths of code-a cut short: "
        "ArgumentsTooLong",
        "memory links: a definition not searched for across the 5 files changed in "
        "c0..c1 of code-a: git cannot search them",
    ]


@pytest.mark.asyncio
async def test_a_line_search_git_cannot_run_for_the_paths_alone_is_made_once_over_the_range(
    monkeypatch, caplog
) -> None:
    # the paths are the same for every lost definition of a range: where they alone are
    # past what the system takes as arguments, the second one's search fails as the first
    from server.code.app.index import gitrepo

    commits = _wide({("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS, ("c1", "pkg/a.py"): _KEEP})
    files, _ = _renaming_world(monkeypatch, commits)
    started = []

    async def cannot_start(*argv, **kw):
        started.append(argv[argv.index("-e") + 1])
        raise OSError(errno.E2BIG, "Argument list too long")

    async def ingest_scope(org, cns, commit):
        cfg = SimpleNamespace(git_dir="/nowhere", namespace="code-a")
        return SimpleNamespace(under=lambda path: True, takes=lambda path: True, cfg=cfg)

    monkeypatch.setattr(gitrepo.asyncio, "create_subprocess_exec", cannot_start)
    monkeypatch.setattr(gitrepo.os, "sysconf", lambda name: {"SC_ARG_MAX": 64}[name])
    monkeypatch.setattr(code_links.code, "ingest_scope", ingest_scope)
    monkeypatch.setattr(code_links.code, "grep_lines", _REAL_GREP_LINES)
    with caplog.at_level(logging.INFO, logger=anchor_reads.log.name):
        for line in ("a line of one definition", "a line of another"):
            assert await files.turnover_holding("c0", "c1", [line], "pkg/a.py", limit=2) is None
    assert started == ["a line of one definition"]
    # said once for the range, not for each definition
    assert [r.getMessage() for r in caplog.records] == [
        "memory links: mirror search for 1 of its lines over 4 paths of code-a cut short: "
        "PathsTooLong",
        "memory links: a definition not searched for across the 4 files changed in "
        "c0..c1 of code-a: git cannot search them",
    ]


@pytest.mark.asyncio
async def test_a_range_is_read_whole_or_not_by_the_limit_it_is_asked_with(monkeypatch) -> None:
    # five files changed: too wide under a limit of two, read whole under a limit of
    # five, and the first answer is not kept for the second
    commits = _wide(
        {
            ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
            ("c1", "pkg/a.py"): _KEEP,
            ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
        }
    )
    files, _ = _renaming_world(monkeypatch, commits)
    assert await files.turnover("c0", "c1", limit=2) is None
    whole = await files.turnover("c0", "c1", limit=5)
    assert whole is not None
    assert [d.name for side in whole.new for d in side.defs if side.path == "pkg/b.py"] == [
        "warm_up"
    ]
    # asked again under each limit, the range is neither read nor counted again
    assert await files.turnover("c0", "c1", limit=2) is None
    assert await files.turnover("c0", "c1", limit=5) is whole
    assert files.wide_ranges == 1


# `_LONG_ROWS` under another name with each of its three longest lines edited: nearly
# its text, and no line a search for them finds
_REWRITTEN_ROWS = (
    _LONG_ROWS.replace("range(start, n)", "range(start, n, 1)")
    .replace("out.append(-i)", "out.append(-i * 1)")
    .replace("sorted(out)", "sorted(out, key=abs)")
)


@pytest.mark.asyncio
async def test_an_unresolved_link_stays_unresolved_when_its_candidates_hold_none_of_its_lines(
    monkeypatch,
) -> None:
    # b.py and c.py each gain nearly its text at c1, every long line of it edited, and c2
    # changes 33 other files: the range is read only in the link's own file, which
    # cannot show the two candidates gone
    two = {
        "pkg/b.py": _REWRITTEN_ROWS.replace("fetch_rows", "warm_up"),
        "pkg/c.py": _REWRITTEN_ROWS.replace("fetch_rows", "cool_down"),
    }
    commits = {("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS}
    commits |= {("c1", path): src for path, src in ({"pkg/a.py": _KEEP} | two).items()}
    others = {f"pkg/n{i}.py": f"N{i} = 1\n" for i in range(33)}
    commits |= {("c2", path): src for path, src in ({"pkg/a.py": _KEEP} | two | others).items()}
    files, row = _renaming_world(monkeypatch, commits)
    assert await _followed(files, row) == [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")]
    read = _reads_counted(monkeypatch, files)
    lost = row | {"state": "unresolved", "changed_since": "c1"}
    assert await _followed(files, lost, "c1", "c2") == []
    assert {path for _, path in read} == {"pkg/a.py"}
    assert files.wide_ranges == 1


@pytest.mark.asyncio
async def test_a_definition_with_no_line_of_its_own_is_not_searched_for_in_a_wide_range(
    monkeypatch,
) -> None:
    # every line of it holds its name or is a word any file has
    stub = "def fetch_rows():\n    pass\n"
    commits = _wide(
        {
            ("c0", "pkg/a.py"): _KEEP + "\n\n" + stub,
            ("c1", "pkg/a.py"): _KEEP,
            ("c1", "pkg/b.py"): stub.replace("fetch_rows", "_fetch_rows"),
        }
    )
    files, row = _renaming_world(monkeypatch, commits)
    assert await _followed(files, row) == [("moved", "pkg/b.py", "pkg.b::_fetch_rows")]
    files, row = _renaming_world(monkeypatch, commits)
    monkeypatch.setattr(anchor_follow, "_MAX_ELSEWHERE", 2)
    assert await _followed(files, row) == [("missing", "pkg/a.py", "pkg.a::fetch_rows")]


@pytest.mark.asyncio
async def test_a_wide_range_is_read_at_its_base_for_another_removed_definition(
    monkeypatch,
) -> None:
    # z.py, deleted, had the same text under another name: b.py's may be either's, as
    # in a range read whole
    commits = _wide(
        {
            ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
            ("c0", "pkg/z.py"): _LONG_ROWS.replace("fetch_rows", "drain_rows"),
            ("c1", "pkg/a.py"): _KEEP,
            ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
        }
    )
    files, row = _renaming_world(monkeypatch, commits)
    monkeypatch.setattr(anchor_follow, "_MAX_ELSEWHERE", 3)  # six changed, three read
    assert await _followed(files, row) == [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")]


@pytest.mark.asyncio
async def test_the_file_cap_counts_only_paths_under_the_prefixes(monkeypatch) -> None:
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
        ("c1", "docs/x.py"): "X = 1\n",
        ("c1", "tools/y.py"): "Y = 1\n",
    }
    files, row = _renaming_world(monkeypatch, commits)

    async def ingest_scope(org, cns, commit):
        return SimpleNamespace(under=lambda p: p.startswith("pkg/"), takes=lambda p: True)

    monkeypatch.setattr(code_links.code, "ingest_scope", ingest_scope)
    monkeypatch.setattr(anchor_follow, "_MAX_ELSEWHERE", 2)  # four changed, two under it
    assert await _followed(files, row) == [("moved", "pkg/b.py", "pkg.b::warm_up")]
    assert files.wide_ranges == 0


@pytest.mark.asyncio
async def test_a_range_git_cannot_read_is_not_searched(monkeypatch) -> None:
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
    }
    files, _ = _renaming_world(monkeypatch, commits)

    async def unread(base, head):
        return None  # a force-push

    monkeypatch.setattr(files, "range", unread)
    assert await files.turnover("c0", "c1", limit=32) is None
    assert files.wide_ranges == 0


def _two_that_may_be_it(c2: dict[str, str]) -> dict[tuple[str, str], str]:
    """A history where c1 moves `fetch_rows` out of pkg/a.py and b.py and c.py each gain
    its text under another name; `c2` is what c2 holds beside pkg/a.py."""
    two = {
        "pkg/b.py": _LONG_ROWS.replace("fetch_rows", "warm_up"),
        "pkg/c.py": _LONG_ROWS.replace("fetch_rows", "cool_down"),
    }
    commits = {("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS}
    commits |= {("c1", path): src for path, src in ({"pkg/a.py": _KEEP} | two).items()}
    return commits | {("c2", path): src for path, src in ({"pkg/a.py": _KEEP} | c2).items()}


@pytest.mark.asyncio
@pytest.mark.parametrize("unread", [False, True], ids=["unsearchable", "unreadable"])
async def test_an_unresolved_link_stays_unresolved_over_a_range_not_searched(
    monkeypatch, unread: bool
) -> None:
    # an unresolved link is looked for from its own commit, c0, so its range only grows:
    # c2 changes 33 other files and git cannot search them, or c0..c2 cannot be read,
    # and both candidates are there
    two = {p: src for (c, p), src in _two_that_may_be_it({}).items() if c == "c1"}
    others = {} if unread else {f"pkg/n{i}.py": f"N{i} = 1\n" for i in range(33)}
    files, row = _renaming_world(monkeypatch, _two_that_may_be_it(two | others))
    assert await _followed(files, row) == [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")]
    range_of = files.range

    async def since_c1(base, head):
        return None if unread and base == "c0" else await range_of(base, head)

    async def no_search(scope, commit, lines, paths, *, limit):
        return None

    monkeypatch.setattr(files, "range", since_c1)
    monkeypatch.setattr(code_links.code, "grep_lines", no_search)
    lost = row | {"state": "unresolved", "changed_since": "c1"}
    assert await _followed(files, lost, "c1", "c2") == []
    assert files.wide_ranges == (0 if unread else 1)


@pytest.mark.asyncio
async def test_an_unresolved_link_is_weighed_again_over_a_wide_range(monkeypatch) -> None:
    # c2 changes 33 other files and removes c.py: read where the lines are, the range
    # leaves b.py's the only one
    one = {"pkg/b.py": _LONG_ROWS.replace("fetch_rows", "warm_up")}
    others = {f"pkg/n{i}.py": f"N{i} = 1\n" for i in range(33)}
    files, row = _renaming_world(monkeypatch, _two_that_may_be_it(one | others))
    assert await _followed(files, row) == [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")]
    lost = row | {"state": "unresolved", "changed_since": "c1"}
    assert await _followed(files, lost, "c1", "c2") == [("moved", "pkg/b.py", "pkg.b::warm_up")]
    assert files.wide_ranges == 1


@pytest.mark.asyncio
async def test_an_unresolved_link_is_followed_once_one_candidate_is_left(monkeypatch) -> None:
    # c2 removes c.py: of the two that might be it at c1, b.py's is the only one left
    commits = _two_that_may_be_it({"pkg/b.py": _LONG_ROWS.replace("fetch_rows", "warm_up")})
    files, row = _renaming_world(monkeypatch, commits)
    assert await _followed(files, row) == [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")]
    lost = row | {"state": "unresolved", "changed_since": "c1"}
    assert await _followed(files, lost, "c1", "c2") == [("moved", "pkg/b.py", "pkg.b::warm_up")]


@pytest.mark.asyncio
async def test_a_changed_file_that_does_not_parse_adds_no_definition(monkeypatch) -> None:
    # z.py does not parse: the index holds nothing of it, and b.py's definition is
    # followed as if z.py were not there
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
        ("c1", "pkg/z.py"): "def broken(:\n",
    }
    files, row = _renaming_world(monkeypatch, commits)
    names = files.names

    async def unparsed(commit, path):
        if path == "pkg/z.py":
            raise code_links.code.ParseFailed(path, "syntax")
        return await names(commit, path)

    monkeypatch.setattr(files, "names", unparsed)
    assert await _followed(files, row) == [("moved", "pkg/b.py", "pkg.b::warm_up")]


@pytest.mark.asyncio
@pytest.mark.parametrize("at_head", ["not-indexed", "unparsed", "deleted"])
async def test_a_file_loses_its_definitions_only_when_it_is_deleted(
    monkeypatch, at_head: str
) -> None:
    # z.py had a definition of the removed one's shape. Deleted with z.py, it may be what
    # b.py's is; in a z.py still there that the ingest does not index, it is not known
    # to have left, and b.py's is followed
    twin = _LONG_ROWS.replace("fetch_rows", "drain_rows")
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c0", "pkg/z.py"): twin,
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "pkg/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
    } | ({} if at_head == "deleted" else {("c1", "pkg/z.py"): twin + "\n\nX = 1\n"})
    files, row = _renaming_world(monkeypatch, commits)
    indexed = code_links.code.indexed_names

    async def indexed_names(scope, commit, path):
        if (commit, path) == ("c1", "pkg/z.py"):
            if at_head == "unparsed":
                raise code_links.code.ParseFailed(path, "syntax")
            return None  # over the byte cap, or binary
        return await indexed(scope, commit, path)

    monkeypatch.setattr(code_links.code, "indexed_names", indexed_names)
    followed = ("moved", "pkg/b.py", "pkg.b::warm_up")
    unsure = ("unresolved", "pkg/a.py", "pkg.a::fetch_rows")
    assert await _followed(files, row) == [unsure if at_head == "deleted" else followed]


@pytest.mark.asyncio
async def test_a_file_the_ingest_refuses_adds_no_renamed_definition(monkeypatch) -> None:
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "gen/b.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
    }
    files, row = _renaming_world(monkeypatch, commits)

    async def ingest_scope(org, cns, commit):
        refused = lambda path: not path.startswith("gen/")  # noqa: E731
        return SimpleNamespace(under=lambda path: True, takes=refused)

    monkeypatch.setattr(code_links.code, "ingest_scope", ingest_scope)
    assert await _followed(files, row) == [("missing", "pkg/a.py", "pkg.a::fetch_rows")]


@pytest.mark.asyncio
@pytest.mark.parametrize("copied", [True, False], ids=["its-tokens-elsewhere", "edited-elsewhere"])
async def test_its_tokens_under_another_name_are_weighed_before_a_namesake_with_an_edit(
    monkeypatch, copied: bool
) -> None:
    # b.py takes its name with an edit. Where c.py gains its tokens under another name,
    # that one is the code the memory was written against; where c.py's is edited too,
    # the name is followed
    edited = _LONG_ROWS.replace("out.append(-i)", "out.append(-i * 2)")
    theirs = _LONG_ROWS if copied else _LONG_ROWS.replace("(n, start=0)", "(n, start=0, step=1)")
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "pkg/b.py"): edited,
        ("c1", "pkg/c.py"): theirs.replace("fetch_rows", "warm_up"),
    }
    files, row = _renaming_world(monkeypatch, commits)
    _history(monkeypatch, files, commits)

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")]

    monkeypatch.setattr(code_links.code, "candidates", candidates)
    assert await _followed(files, row) == [
        ("moved", "pkg/c.py", "pkg.c::warm_up")
        if copied
        else ("changed", "pkg/b.py", "pkg.b::fetch_rows")
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("contested", ["under-two-names", "a-removed-twin-had-them"])
async def test_its_tokens_held_twice_are_not_outweighed_by_a_namesake_with_an_edit(
    monkeypatch, contested: str
) -> None:
    # b.py takes its name with an edit, and its tokens are under another name in c.py
    # and d.py, or in c.py alone where a.py lost a twin too: one of those holds the code
    # the memory was written against, and the edited name is not followed past them
    twin = "\n\n" + _LONG_ROWS.replace("fetch_rows", "drain_rows")
    lost_twin = contested == "a-removed-twin-had-them"
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS + (twin if lost_twin else ""),
        ("c1", "pkg/a.py"): _KEEP,
        ("c1", "pkg/b.py"): _LONG_ROWS.replace("out.append(-i)", "out.append(-i * 2)"),
        ("c1", "pkg/c.py"): _LONG_ROWS.replace("fetch_rows", "warm_up"),
    }
    if not lost_twin:
        commits["c1", "pkg/d.py"] = _LONG_ROWS.replace("fetch_rows", "prime_rows")
    files, row = _renaming_world(monkeypatch, commits)
    _history(monkeypatch, files, commits)

    async def candidates(org, cns, *, names=None, qualified_names=None):
        return [Definition("pkg/b.py", "pkg.b::fetch_rows", "fetch_rows")]

    monkeypatch.setattr(code_links.code, "candidates", candidates)
    assert await _followed(files, row) == [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")]


@pytest.mark.asyncio
@pytest.mark.parametrize("edited", [False, True], ids=["its-tokens", "nearly-its-text"])
async def test_a_definition_renamed_as_it_moved_is_followed_past_new_ones_in_its_own_scope(
    monkeypatch, edited: bool
) -> None:
    # a.py gains a definition that is nothing like it: the search of its own file is
    # unsure of that one alone, and the other files are still read
    theirs = _LONG_ROWS.replace("fetch_rows", "warm_up")
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + _LONG_ROWS,
        ("c1", "pkg/a.py"): _KEEP + "\n\ndef count_rows(rows):\n    return {'n': len(rows)}\n",
        ("c1", "pkg/b.py"): theirs.replace("(n, start=0)", "(n, start=0, step=1)")
        if edited
        else theirs,
    }
    files, row = _renaming_world(monkeypatch, commits)
    state = "changed" if edited else "moved"
    assert await _followed(files, row) == [(state, "pkg/b.py", "pkg.b::warm_up")]
    # with nothing brought in elsewhere it is as unsure as its own file left it
    del commits["c1", "pkg/b.py"]
    files, row = _renaming_world(monkeypatch, commits)
    assert await _followed(files, row) == [("unresolved", "pkg/a.py", "pkg.a::fetch_rows")]


@pytest.mark.asyncio
async def test_a_method_is_followed_into_its_class_renamed_with_one_member(monkeypatch) -> None:
    # a class of one method shares no member names with its successor, so the search of
    # its file is unsure of the class; the method's tokens, the only ones, tell it
    method = _LONG_ROWS.replace("def fetch_rows(n,", "def fetch_rows(self, n,").replace(
        "\n", "\n    "
    )
    probe = "class Probe:\n    " + method.rstrip() + "\n"
    commits = {
        ("c0", "pkg/a.py"): _KEEP + "\n\n" + probe,
        ("c1", "pkg/a.py"): _KEEP + "\n\n" + probe.replace("Probe", "Check"),
    }
    files, row = _renaming_world(monkeypatch, commits)
    assert await _followed(files, row) == [("moved", "pkg/a.py", "pkg.a::Check::fetch_rows")]


_ROWS_METHOD = _LONG_ROWS.replace("def fetch_rows(n,", "def fetch_rows(self, n,").replace(
    "\n", "\n    "
)
_SYNC = "class Sync:\n    " + _ROWS_METHOD.rstrip() + "\n"


@pytest.mark.asyncio
async def test_a_class_moved_onto_the_name_another_gave_up_takes_its_method_along(
    monkeypatch,
) -> None:
    # b.py's Client keeps its name and takes the removed text, and its old text arrives
    # as Async: `Client.fetch_rows` held another text, so it is the removed definition
    # under a name the file had, not a copy that was there
    other = _ROWS_METHOD.replace("sorted(out)", "list(out)").rstrip() + "\n"
    commits = {
        ("c0", "pkg/a.py"): _SYNC,
        ("c0", "pkg/b.py"): "class Client:\n    " + other,
        ("c1", "pkg/b.py"): _SYNC.replace("Sync", "Client") + "\n\nclass Async:\n    " + other,
    }
    files, row = _renaming_world(monkeypatch, commits)
    assert await _followed(files, row) == [("moved", "pkg/b.py", "pkg.b::Client::fetch_rows")]
    turnover = await files.turnover("c0", "c1", limit=32)
    assert [[x.qualified_name for x in side.defs] for side in turnover.kept] == [
        ["pkg.b::Client", "pkg.b::Client::fetch_rows"]
    ]


@pytest.mark.asyncio
async def test_a_close_namesake_the_changed_files_kept_leaves_the_link_unresolved(
    monkeypatch,
) -> None:
    # b.py's Client keeps its method as it was, close to the removed one, and Async
    # arrives with a close text too: the new definition is not the only close one of
    # that name
    other = _ROWS_METHOD.replace("sorted(out)", "list(out)").rstrip() + "\n"
    third = _ROWS_METHOD.replace("sorted(out)", "tuple(out)").rstrip() + "\n"
    commits = {
        ("c0", "pkg/a.py"): _SYNC,
        ("c0", "pkg/b.py"): "class Client:\n    " + other,
        ("c1", "pkg/b.py"): "class Client:\n    " + other + "\n\nclass Async:\n    " + third,
    }
    files, row = _renaming_world(monkeypatch, commits)
    assert await _followed(files, row) == [("unresolved", "pkg/a.py", row["qualified_name"])]


@pytest.mark.asyncio
async def test_the_recheck_reports_the_ranges_it_did_not_search(monkeypatch) -> None:
    files = code_link_pass.repo_reads("o", "code-a")
    files.wide_ranges = 2

    async def nothing(*a, **k):
        return None

    async def head(org, cns, **_kwargs):
        return "c1"

    monkeypatch.setattr(code_link_pass, "repo_reads", lambda org, cns: files)
    monkeypatch.setattr(code_link_recheck.code, "indexed_head", head)
    monkeypatch.setattr(code_link_recheck.code, "checked_head", head)
    monkeypatch.setattr(code_link_recheck, "_recheck_pending", nothing)
    for name in ("retry_unparsed", "catch_up"):
        monkeypatch.setattr(anchor_follow, name, nothing)
    monkeypatch.setattr(code_link_recheck.rehash, "refingerprint", nothing)
    monkeypatch.setattr(code_link_recheck.policy, "apply_policies", nothing)
    result = code_link_pass.PassResult()
    await code_link_recheck._recheck_repository(
        "o", "code-a", code_link_pass.Budget(judgements=0), result
    )
    assert result.as_dict()["wide_ranges"] == 2


# ---- a memory whose code moved is served with where the code is now -----------------


def _moved_link(mid: str = "m", state: str = "moved", **over: Any) -> dict[str, Any]:
    """A link written against `reader::fetch_rows` in src/reader.py, now `load_rows`."""
    was = {"path": "src/reader.py", "name": "reader::fetch_rows"}
    return {
        **_link(mid, state),
        "path": "src/reader.py",
        "qualified_name": "reader::load_rows",
        "start_line": 12,
        "end_line": 40,
        "anchored_path": was["path"],
        "anchored_name": was["name"],
        "former": [was],
        **over,
    }


_NOW = "`reader::fetch_rows` is now `reader::load_rows` at src/reader.py:12-40"


def test_a_relocation_is_what_the_memory_was_written_as_when_the_code_is_elsewhere() -> None:
    assert code_change.relocation(_moved_link()) == ("src/reader.py", "reader::fetch_rows")
    # an edit beside the rename, and a claim the judge found to hold (re-anchored where the
    # code is, read fresh): the text still says the old name
    assert code_change.relocation(_moved_link(state="changed")) is not None
    held = _moved_link(state="fresh", anchored_name="reader::load_rows")
    assert code_change.relocation(held) == ("src/reader.py", "reader::fetch_rows")
    # renamed back: the link is where the memory says it is
    back = _moved_link(qualified_name="reader::fetch_rows")
    back["former"].append({"path": "src/reader.py", "name": "reader::load_rows"})
    assert code_change.relocation(back) is None
    # the oldest identity the link keeps, not the one it left last
    twice = _moved_link(qualified_name="reader::read_rows")
    twice["former"].append({"path": "src/reader.py", "name": "reader::load_rows"})
    assert code_change.relocation(twice) == ("src/reader.py", "reader::fetch_rows")


def test_a_link_where_it_was_written_or_not_found_has_no_relocation() -> None:
    fresh = {**_link("m", "fresh"), "path": "a.py", "qualified_name": "a::f"}
    fresh |= {"anchored_path": "a.py", "anchored_name": "a::f"}
    assert code_change.relocation(fresh) is None
    assert code_change.relocation(_full(fresh)) is None
    # a definition link that replaced a file link is anchored at the definition: the file
    # identity a row may still keep is not what the memory called it
    defined = fresh | {"former": [{"path": "old/a.py", "name": ""}]}
    assert code_change.relocation(defined) is None
    # a name not resolved yet has no place; a lost link's last place is not where the code is
    pending = _full({**_link("m", "pending"), "qualified_name": "a::f"})
    assert code_change.relocation(pending) is None
    for state in ("unresolved", "missing"):
        assert code_change.relocation(_moved_link(state=state)) is None


def test_a_file_link_names_its_paths_and_a_move_that_kept_the_name_names_it_once() -> None:
    # a file link keeps no former identity: it is written against its anchor
    file = _moved_link(path="docs/new.md", qualified_name="", start_line=0, end_line=0)
    file |= {"anchored_path": "docs/old.md", "anchored_name": "", "former": []}
    (link,) = code_link_reads.relocated([_full(file)])
    assert (link.was_path, link.was_symbol, link.symbol) == ("docs/old.md", "", "")
    assert code_change.note("moved", moved=[link]) == (
        " (code moved: `docs/old.md` is now `docs/new.md`)"
    )
    kept = _moved_link(path="src/io.py", qualified_name="reader::fetch_rows")
    (link,) = code_link_reads.relocated([_full(kept)])
    assert code_change.note("moved", moved=[link]) == (
        " (code moved: `reader::fetch_rows` is now at src/io.py:12-40)"
    )


def test_a_note_names_two_relocated_links_counts_the_rest_and_keeps_a_warning() -> None:
    one = code_link_reads.relocated([_full(_moved_link())])
    assert code_change.note("moved", moved=one) == f" (code moved: {_NOW})"
    assert code_change.note("fresh", moved=one) == f" (code moved: {_NOW})"
    assert code_change.note("changed", "c0ffee" * 7, one) == (
        " (its code changed since it was written, commit c0ffeec0ffee:"
        f" check before relying on it; {_NOW})"
    )
    # a wire dict reads as the model does
    assert code_change.note("moved", moved=[one[0].model_dump()]) == f" (code moved: {_NOW})"
    names = ("b", "c", "d", "e")
    four = [_full(_moved_link(qualified_name=f"reader::{n}")) for n in names]
    note = code_change.note("moved", moved=code_link_reads.relocated(four))
    assert note.count(" is now ") == 2 and note.endswith("; +2 more)")
    # nothing relocated: the notes read as they did, and `moved` alone needs none
    assert code_change.note("moved") == "" and code_change.label("moved") == ""
    assert code_change.note("changed") == (
        " (its code changed since it was written: check before relying on it)"
    )
    assert "moved" not in code_change.DEMOTED


def test_a_note_is_one_bounded_line_whatever_the_repository_names() -> None:
    long = _moved_link(path="src/" + "d/" * 300 + "a.py", qualified_name="m::" + "x" * 500)
    long["former"] = [{"path": "old.py", "name": "m::`y`\nz" + "y" * 500}]
    links = code_link_reads.relocated([_full(long | {"qualified_name": q}) for q in "abc"])
    note = code_change.note("changed", "c0ffee" * 7, links)
    assert "\n" not in note and note.count("`") == 4 * 2  # two links, two code spans each
    assert len(note) < 1000


@pytest.mark.asyncio
async def test_a_hit_names_where_its_moved_code_is_now_and_keeps_its_rank(served) -> None:
    served.heads += [_row(mid, memory_key=mid) for mid in ("moved", "edited", "back", "fresh")]
    served.links.update(
        moved=[_moved_link("moved")],
        edited=[_moved_link("edited", "changed", changed_since="c1"), _link("edited", "fresh")],
        back=[_moved_link("back", qualified_name="reader::fetch_rows")],
        fresh=[{**_link("fresh", "fresh"), "path": "a.py", "qualified_name": "a::f"}],
    )
    hits = [_hit(mid) for mid in ("moved", "edited", "back", "fresh", "unlinked")]
    await code_link_reads.annotate_hits(_search(), hits)
    moved, edited, back, fresh, unlinked = hits
    (link,) = moved.code_moved
    assert link.model_dump() == {
        "code_namespace": "code-a",
        "path": "src/reader.py",
        "symbol": "reader::load_rows",
        "start_line": 12,
        "end_line": 40,
        "state": "moved",
        "changed_since": "",
        "suggestion": "",
        "was_path": "src/reader.py",
        "was_symbol": "reader::fetch_rows",
    }
    # naming the place moves nothing: only the edited one ranks down, as before
    assert [(h.code_state, h._code_ranked_down) for h in hits] == [
        ("moved", False),
        ("changed", True),
        ("moved", False),
        ("fresh", False),
        ("", False),
    ]
    assert [(m.state, m.changed_since) for m in edited.code_moved] == [("changed", "c1")]
    assert back.code_moved == [] and fresh.code_moved == [] and unlinked.code_moved == []
    # the field is on the wire, and a hit with nothing relocated carries it empty
    assert moved.model_dump()["code_moved"][0]["was_symbol"] == "reader::fetch_rows"
    assert fresh.model_dump()["code_moved"] == []


@pytest.mark.asyncio
async def test_only_current_links_into_readable_code_are_named(served, monkeypatch) -> None:
    served.heads += [
        _row("rewritten", memory_key="rewritten", sha="rewritten"),
        _row("secret", memory_key="secret"),
        _row("suggested", memory_key="suggested"),
    ]
    correction = {"suggestion": "it is load_rows now", "judged_hash": "h", "checked_hash": "h"}
    served.links.update(
        # made from the memory's earlier text: about something else until it is relinked
        rewritten=[{**_moved_link("rewritten"), "inputs_hash": _inputs(_row("rewritten"))}],
        secret=[_moved_link("secret", code_namespace="code-secret")],
        suggested=[_moved_link("suggested", "changed", **correction)],
    )

    async def readable(org, nss):
        return set(nss) - {"code-secret"}

    monkeypatch.setattr(code_link_reads, "readable_namespaces", readable)
    hits = [_hit(mid) for mid in ("rewritten", "secret", "suggested")]
    await code_link_reads.annotate_hits(_search(), hits)
    rewritten, secret, suggested = hits
    assert (rewritten.code_state, rewritten.code_moved) == ("", [])
    assert (secret.code_state, secret.code_moved) == ("", [])
    # the `revise` policy's correction stays on memory.get
    assert [m.suggestion for m in suggested.code_moved] == [""]


@pytest.mark.asyncio
async def test_memory_get_serves_a_links_lines_and_what_it_was_written_as(monkeypatch) -> None:
    head = _row("m")
    stamp = {"memory_id": "m", "inputs_hash": _inputs(head)}
    rows = [
        _full(_moved_link() | stamp),
        _full(_moved_link(state="missing", path="src/gone.py") | stamp),
        _full(_moved_link(code_namespace="code-secret", path="src/z.py") | stamp),
        _full(_moved_link(path="src/stale.py") | {"memory_id": "m", "inputs_hash": "older"}),
    ]

    async def for_memories(org, ids):
        return rows

    async def readable(org, nss):
        return set(nss) - {"code-secret"}

    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links.code, "code_namespaces", lambda: ["code-a"])
    monkeypatch.setattr(code_link_reads, "readable_namespaces", readable)
    monkeypatch.setattr(code_link_reads, "code_namespace_for", lambda org, ns, tags: "code-a")
    gone, moved = await code_link_reads.links_of("o", head)
    assert (moved.path, moved.symbol, moved.start_line, moved.end_line) == (
        "src/reader.py",
        "reader::load_rows",
        12,
        40,
    )
    assert (moved.was_path, moved.was_symbol) == ("src/reader.py", "reader::fetch_rows")
    # code that was not found keeps its last place, with no lines and no former name
    assert (gone.state, gone.start_line, gone.end_line) == ("missing", 0, 0)
    assert (gone.was_path, gone.was_symbol) == ("", "")


# ---- a memory whose code changed ranks below its match ------------------------------


@pytest.mark.asyncio
async def test_a_memory_whose_code_changed_or_went_is_marked_to_rank_down(served) -> None:
    states = {"c": "changed", "u": "unresolved", "p": "missing", "m": "moved", "f": "fresh"}
    for mid, state in states.items():
        served.heads.append(_row(mid, memory_key=mid))
        served.links[mid] = [_link(mid, state)] + ([_link(mid, "fresh")] if mid == "p" else [])
    hits = [_hit(k) for k in states]
    await code_link_reads.annotate_hits(_search(), hits)
    assert [(h.code_state, h._code_ranked_down) for h in hits] == [
        ("changed", True),
        ("unresolved", True),
        ("missing", True),
        ("moved", False),
        ("fresh", False),
    ]


@pytest.mark.asyncio
async def test_held_unreadable_or_unkept_code_is_not_ranked_down(served, monkeypatch) -> None:
    served.heads += [
        _row("pinned", memory_key="pinned", pinned=1),
        _row("hidden", memory_key="hidden"),
        _row("plain", memory_key="plain"),
    ]
    served.links.update(
        pinned=[_link("pinned", "changed")],
        hidden=[{**_link("hidden", "changed"), "code_namespace": "code-secret"}],
        plain=[_link("plain", "changed")],
    )

    async def readable(org, nss):
        return set(nss) - {"code-secret"}

    monkeypatch.setattr(code_link_reads, "readable_namespaces", readable)
    hits = [_hit("pinned"), _hit("hidden"), _hit("plain")]
    await code_link_reads.annotate_hits(_search(), hits)
    assert [(h.code_state, h._code_ranked_down) for h in hits] == [
        ("changed", False),
        ("", False),
        ("changed", True),
    ]
    # links nothing keeps current rank nothing down
    monkeypatch.setattr(settings, "memory_code_links_enabled", False)
    unkept = [_hit("plain")]
    await code_link_reads.annotate_hits(_search(), unkept)
    assert [(h.code_state, h._code_ranked_down) for h in unkept] == [("changed", False)]


def _ranked(*keys: str, down: tuple[str, ...] = ()) -> list[Any]:
    hits = []
    for i, key in enumerate(keys):
        hit = _hit(key)
        hit.rank_score = 0.05 - 0.01 * i
        hit._code_ranked_down = key in down
        hits.append(hit)
    return hits


def test_a_marked_hit_moves_down_within_the_served_results() -> None:
    out = code_change.rank_down(_ranked("a", "b", "c", "d", "e", down=("a",)), 3)
    assert [h.memory_key for h in out] == ["b", "c", "d", "a", "e"]
    moved = out[3]
    assert moved.rank_score < out[2].rank_score == pytest.approx(0.02)  # just below the hit above
    assert moved.rank_score > out[4].rank_score
    assert moved.score_components == {"code_changed_places": -3.0, "rank_score": moved.rank_score}
    # a sort by score keeps the order, as context.pack's evidence sort does
    assert sorted(out, key=lambda h: -h.rank_score) == out


def test_a_marked_hit_never_leaves_the_results_and_unmarked_ones_never_move() -> None:
    out = code_change.rank_down(_ranked("a", "b", "c", down=("a", "b")), 3)
    assert [h.memory_key for h in out] == ["c", "a", "b"]  # in their own order, last
    # each counts the rows it moved below, the other stale one not among them
    assert [h.score_components["code_changed_places"] for h in out[1:]] == [-1.0, -1.0]
    assert [h.memory_key for h in code_change.rank_down(_ranked("a", "b", "c"), 3)] == [
        "a",
        "b",
        "c",
    ]
    last = code_change.rank_down(_ranked("a", "b", down=("b",)), 3)
    # nothing below it to pass: it stays, and says it was to move, so nothing lifts it
    assert [(h.memory_key, h.score_components) for h in last] == [
        ("a", {}),
        ("b", {"code_changed_places": 0.0}),
    ]
    assert [h.memory_key for h in code_change.rank_down(_ranked("a", "b", down=("a",)), 0)] == [
        "a",
        "b",
    ]


def test_a_move_keeps_a_negative_score_in_order() -> None:
    hits = _ranked("a", "b", down=("a",))
    hits[0].rank_score, hits[1].rank_score = -1.0, -2.0
    out = code_change.rank_down(hits, 1)
    assert [h.memory_key for h in out] == ["b", "a"]
    assert out[1].rank_score < out[0].rank_score == -2.0


def test_a_row_placed_by_an_identifier_or_a_tier_keeps_its_slot() -> None:
    hits = _ranked("t1", "pin", "stale", "b", "c", "d", down=("pin", "stale"))
    hits[0].score_components = {"recent_first": 1.0}
    hits[1].score_components = {"identifier_match": 1.0}
    out = code_change.rank_down(hits, 2)
    # the pinned stale row stays; the other moves past two rows its score places
    assert [h.memory_key for h in out] == ["t1", "pin", "b", "c", "stale", "d"]
    # a placed row the move passes is never counted, and rises a slot
    passed = _ranked("stale", "a", "pin", "b", "c", down=("stale",))
    passed[2].score_components = {"identifier_match": 1.0}
    out = code_change.rank_down(passed, 3)
    assert [h.memory_key for h in out] == ["a", "pin", "b", "c", "stale"]
    # a tier row below is not one of the places a move counts
    tail = _ranked("stale", "b", "anchor", down=("stale",))
    tail[2].score_components = {"anchor_first": 1.0}
    assert [h.memory_key for h in code_change.rank_down(tail, 3)] == ["b", "stale", "anchor"]


def test_two_stale_rows_each_move_past_their_places_and_say_so() -> None:
    out = code_change.rank_down(_ranked("a", "b", "c", "d", "e", "f", down=("a", "b")), 3)
    assert [h.memory_key for h in out] == ["c", "d", "e", "a", "b", "f"]
    assert [out[i].score_components["code_changed_places"] for i in (3, 4)] == [-3.0, -3.0]
    assert sorted(out, key=lambda h: -h.rank_score) == out


def test_a_moved_row_ties_the_row_above_it_inside_a_tie_and_packs_in_place() -> None:
    from server.memory.domain.evidence_pack import EvidenceItem, pack_evidence

    hits = _ranked("s", "b", "c", "d", "e", down=("s",))
    hits[0].rank_score = 0.9
    for h in hits[1:]:
        h.rank_score = 0.5
    out = code_change.rank_down(hits, 1)
    assert [h.memory_key for h in out] == ["b", "s", "c", "d", "e"]
    assert out[1].rank_score == 0.5
    items = [
        EvidenceItem(citation=h.memory_key, text=h.memory_key, score=h.rank_score) for h in out
    ]
    assert pack_evidence(items, char_budget=10_000).citations == ["b", "s", "c", "d", "e"]


def test_a_move_stops_at_the_similarity_floor() -> None:
    hits = _ranked("s", "b", "f1", "f2", down=("s",))
    for h in hits[2:]:
        h.score_components = {"below_floor": 1.0}
    out = code_change.rank_down(hits, 3)
    assert [h.memory_key for h in out] == ["b", "s", "f1", "f2"]
    assert out[1].score_components["code_changed_places"] == -1.0


def test_a_move_stops_at_a_row_flagged_below_the_threshold() -> None:
    hits = _ranked("s", "b", "f1", "f2", down=("s",))
    for h in hits[2:]:
        h.below_threshold = True
    out = code_change.rank_down(hits, 3)
    assert [h.memory_key for h in out] == ["b", "s", "f1", "f2"]


def test_a_row_moved_by_an_earlier_pass_is_not_a_place_a_later_move_counts() -> None:
    # a merge moves a stale decision among base rows, one of which the base search moved
    hits = _ranked("a", "d", "b", "c", "s", "e", down=("d",))
    hits[4].score_components = {"code_changed_places": -3.0}
    out = code_change.rank_down(hits, 3, rescore=False)
    assert [h.memory_key for h in out] == ["a", "b", "c", "s", "e", "d"]
    assert out[5].score_components["code_changed_places"] == -3.0


def _made(**kw: Any) -> dict[str, Any]:
    return _full(
        {
            "org": "o",
            "code_namespace": "code-a",
            "path": "a.py",
            "qualified_name": "a::f",
            "memory_id": "m1",
            "checked_commit": "c1",
            "state": "fresh",
            "version": 5,
        }
        | kw
    )


class _Table:
    """A link table and the recheck lease, recording what happens in what order."""

    def __init__(
        self,
        monkeypatch,
        *,
        indexed: str = "c1",
        busy: bool = False,
        busy_names: frozenset[str] | set[str] = frozenset(),
    ) -> None:
        from contextlib import asynccontextmanager

        from server.memory.store.key_write_lock import LeaseBusy

        self.indexed, self.events, self.rows = indexed, [], []

        @asynccontextmanager
        async def lease(name):
            if busy or name in busy_names:
                raise LeaseBusy(name)
            self.events.append(("take", name))
            try:
                yield
            finally:
                self.events.append(("release", name))

        async def indexed_head(org, cns):
            return self.indexed

        async def insert(rows):
            self.events.append(("insert", len(rows)))
            self.rows += rows

        monkeypatch.setattr(code_link_pass.repository_locks, "lease", lease)
        monkeypatch.setattr(code_links.code, "indexed_head", indexed_head)
        monkeypatch.setattr(code_links.store, "insert", insert)


@pytest.mark.asyncio
async def test_links_are_inserted_inside_their_repositorys_recheck_lease(monkeypatch) -> None:
    table = _Table(monkeypatch)
    assert await code_links._insert_at_head("o", "code-a", [_made(), _made(memory_id="m2")])
    lock = code_link_pass.lock_name("o", "code-a")
    # a pass starts only after the release, so its snapshot holds both links; one that
    # ended before the take is the next test
    assert table.events == [("take", lock), ("insert", 2), ("release", lock)]
    # no row waits as pending with a path: a build that resolves pending rows by name
    # (N-1 in a rolling upgrade) has none of these to re-anchor at the wrong head
    assert {r["state"] for r in table.rows} == {"fresh"}


@pytest.mark.asyncio
async def test_links_built_before_a_pass_moved_the_head_are_not_inserted(monkeypatch) -> None:
    table = _Table(monkeypatch, indexed="c2")  # a pass checked c2 after these were built at c1
    assert not await code_links._insert_at_head("o", "code-a", [_made()])
    assert table.rows == [] and table.events[-1][0] == "release"


@pytest.mark.asyncio
async def test_links_wait_for_a_pass_that_holds_the_lease(monkeypatch) -> None:
    table = _Table(monkeypatch, busy=True)
    assert not await code_links._insert_at_head("o", "code-a", [_made()])
    assert table.rows == []


@pytest.mark.asyncio
async def test_rows_that_name_no_checked_path_take_no_lease(monkeypatch) -> None:
    table = _Table(monkeypatch, busy=True)
    gone = _made(tombstoned_at=datetime(2026, 1, 1))
    rows = [gone, _made(path="", qualified_name="*", state="pending")]
    assert await code_links._insert_at_head("o", "code-a", rows)
    assert len(table.rows) == 2


@pytest.mark.asyncio
async def test_a_busy_repository_leaves_the_others_linked_and_waits_for_its_pass(
    monkeypatch,
) -> None:
    table = _Table(monkeypatch, busy_names={code_link_pass.lock_name("o", "code-b")})

    def memory(mid: str, tag: str) -> dict[str, Any]:
        return {
            "org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": "-",
            "memory_key": mid, "mid": mid, "sha": "s", "value": "v", "tags": [tag],
            "files": ["a.py"], "status": "active", "tombstoned_at": None,
        }  # fmt: skip

    async def link_each(org, cns, memories, existing, files, head=None):
        return [_made(code_namespace=cns, memory_id=r["mid"]) for r in memories], [], []

    async def none(*a, **k):
        return []

    async def nothing(*a, **k):
        return None

    monkeypatch.setattr(code_links.store, "for_memories", none)
    monkeypatch.setattr(code_links, "link_each", link_each)
    monkeypatch.setattr(code_links, "_relink_rewritten", nothing)
    monkeypatch.setattr(
        code_links, "code_namespace_for", lambda org, ns, tags: "code-" + tags[0][-1]
    )
    monkeypatch.setattr(code_links, "mentions", lambda text: [])
    result = code_link_pass.PassResult()
    await code_links._link_org("o", [memory("ma", "repo:a"), memory("mb", "repo:b")], result)
    by_state = {(r["memory_id"], r["code_namespace"]): r["state"] for r in table.rows}
    # repository a is linked; b's memory is parked on the `*` marker its pass resolves
    assert by_state == {("ma", "code-a"): "fresh", ("mb", "code-b"): "pending"}
    assert [r["qualified_name"] for r in table.rows if r["memory_id"] == "mb"] == ["*"]
    assert (result.linked, len(result.errors)) == (1, 0)  # contention is logged only


@pytest.mark.asyncio
async def test_one_batch_is_built_at_one_head_when_a_file_does_not_parse(monkeypatch) -> None:
    heads = iter(["c1", "c2", "c3"])
    seen: list[str | None] = []

    async def indexed_head(org, cns):
        return next(heads)

    async def link(org, cns, memories, existing, files, head=None):
        seen.append(head)
        if len(memories) > 1:
            raise code_links.code.ParseFailed("a.py", "bad")
        return [], []

    monkeypatch.setattr(code_links.code, "indexed_head", indexed_head)
    monkeypatch.setattr(code_links, "_link", link)
    await code_links.link_each("o", "code-a", [{"mid": "m1"}, {"mid": "m2"}], {}, None)
    assert seen == ["c1", "c1", "c1"]


@pytest.mark.asyncio
async def test_a_file_link_is_not_dropped_beside_a_move_the_current_check_discards(
    monkeypatch,
) -> None:
    stale = anchor_rows.Move(_made(path="", qualified_name="a::f"), None)
    drop = anchor_rows.Move(_made(path="a.py", qualified_name=""), None)
    written: list[Any] = []

    async def pending(org, cns, **kw):
        return [], None

    async def resolve_pending(org, cns, head, files, result, rows):
        return [stale]

    async def discard_stale(org, moves):
        return [m for m in moves if m is not stale]

    async def beside(org, cns, moves):
        return [drop] if moves else []  # a drop is built only for a move that stands

    async def write(moves, head):
        written.extend(moves)

    async def no_cursor(name, *, namespace):
        return ""

    monkeypatch.setattr(code_links.store, "pending", pending)
    monkeypatch.setattr(code_links.code, "link_cursor", no_cursor)
    monkeypatch.setattr(code_link_recheck, "_resolve_pending", resolve_pending)
    monkeypatch.setattr(code_link_recheck, "_current_moves", discard_stale)
    monkeypatch.setattr(code_link_recheck, "_file_links_beside", beside)
    monkeypatch.setattr(code_link_recheck, "_write_moves", write)
    files = code_link_pass.repo_reads("o", "code-a")
    await code_link_recheck._recheck_pending(
        "o", "code-a", "c2", files, code_link_pass.PassResult()
    )
    assert written == []


def test_the_memory_subject_keeps_its_cursor_namespace_and_checked_mark() -> None:
    # build N-1 follows the same links under these names, and erasure scrubs the cursors
    # under its own copy of the namespace
    assert MEMORY_LINKS.cursor_namespace == steps_memory._LINK_CURSOR_NS == "memory_code_links"
    assert MEMORY_LINKS.checked_mark == "memory_links_checked"


class _Covering:
    """The link table as ClickHouse keeps it: each row says whether a pass covered it, and
    a recheck writes a live link at the head, covered, leaving a lost one at its commit. A
    pass is the repository's recheck at the head it was last checked at, its other steps
    stubbed, so only the catch-up runs and pages by memory's batch setting."""

    def __init__(self, monkeypatch, page: int = 100) -> None:
        self.table: list[dict[str, Any]] = []
        self.cursors: dict[str, str] = {}
        self.rechecked: list[list[str]] = []
        self.head = "h1"

        async def uncovered(org, cns, head, *, after, limit):
            rows = sorted(
                (
                    a
                    for a in self.table
                    if a["checked_commit"] != head
                    and a["state"] != "pending"
                    and not a["covered"]
                    and (after is None or (a["memory_id"],) > after)
                ),
                key=lambda a: a["memory_id"],
            )[:limit]
            return rows, ((rows[-1]["memory_id"],) if len(rows) == limit else None)

        async def recheck_rows(subject, org, cns, head, files, result, links, *, cover):
            assert cover
            self.rechecked.append([a["memory_id"] for a in links])
            for a in links:
                a["covered"] = 1
                if a["state"] not in ("missing", "unresolved"):
                    a["checked_commit"] = head
            return set(), set()

        async def get(name, *, namespace):
            return self.cursors.get(name, "")

        async def put(name, value, *, namespace):
            self.cursors[name] = value

        async def unparsed(subject, org, cns):
            return set()

        async def set_unparsed(subject, org, cns, paths):
            return None

        async def at_head(org, cns, **_kwargs):
            return self.head

        async def nothing(*a, **k):
            return None

        monkeypatch.setattr(settings, "memory_code_links_batch", page)
        monkeypatch.setattr(code_links.store, "uncovered", uncovered)
        monkeypatch.setattr(anchor_follow, "recheck_rows", recheck_rows)
        monkeypatch.setattr(anchor_follow, "_unparsed", unparsed)
        monkeypatch.setattr(anchor_follow, "_set_unparsed", set_unparsed)
        monkeypatch.setattr(code_links.code, "link_cursor", get)
        monkeypatch.setattr(code_links.code, "set_link_cursor", put)
        monkeypatch.setattr(code_links.code, "indexed_head", at_head)
        monkeypatch.setattr(code_links.code, "checked_head", at_head)
        for module, name in (
            (code_link_recheck, "_recheck_pending"),
            (code_link_rehash, "refingerprint"),
            (anchor_follow, "retry_unparsed"),
            (code_link_policy, "apply_policies"),
        ):
            monkeypatch.setattr(module, name, nothing)

    def add(
        self, memory_id: str, checked_commit: str, state: str = "fresh", covered: int = 0
    ) -> None:
        self.table.append(
            _full(
                {
                    "memory_id": memory_id,
                    "checked_commit": checked_commit,
                    "state": state,
                    "covered": covered,
                }
            )
        )

    async def pass_at(self, head: str = "h1") -> None:
        self.head = head
        await code_link_recheck._recheck_repository(
            "o", "code-a", code_link_pass.Budget(judgements=0), code_link_pass.PassResult()
        )


@pytest.mark.asyncio
async def test_a_link_inserted_by_an_older_build_late_is_covered_by_the_next_pass(
    monkeypatch,
) -> None:
    w = _Covering(monkeypatch)
    await w.pass_at()
    assert w.rechecked == [[]]
    # an older build commits a link built at h0 whenever its insert finishes: it carries
    # no coverage, so guidance waits for a pass however long the insert took
    w.add("late", "h0")
    await w.pass_at()
    assert w.rechecked[-1] == ["late"]
    late = w.table[0]
    assert late["checked_commit"] == "h1" and late["covered"]


@pytest.mark.asyncio
async def test_a_steady_head_covers_each_link_once(monkeypatch) -> None:
    w = _Covering(monkeypatch)
    w.add("a", "h1")  # at the head
    w.add("b", "h0", covered=1)  # a lease writer's link: covered at its older commit
    w.add("c", "h0")
    for _ in range(3):
        await w.pass_at()
    assert w.rechecked == [["c"], [], []]


@pytest.mark.asyncio
async def test_a_lost_link_is_covered_once_and_never_rewritten_each_pass(monkeypatch) -> None:
    w = _Covering(monkeypatch)
    w.add("m", "h0", state="missing")
    for _ in range(3):
        await w.pass_at()
    assert w.rechecked == [["m"], [], []]
    assert w.table[0]["checked_commit"] == "h0"


@pytest.mark.asyncio
async def test_more_links_than_a_page_take_several_passes(monkeypatch) -> None:
    w = _Covering(monkeypatch, page=2)
    for i in range(5):
        w.add(f"m{i}", "h0")
    for _ in range(4):
        await w.pass_at()
    assert [len(r) for r in w.rechecked] == [2, 2, 1, 0]
    assert "seen/o/code-a" not in w.cursors or not w.cursors["seen/o/code-a"]


@pytest.mark.asyncio
async def test_a_link_dropped_while_the_catch_up_rechecked_it_stays_dropped(monkeypatch) -> None:
    kept = _full({"memory_id": "00000000-0000-0000-0000-000000000001", "version": 5})
    dropped = _full({"memory_id": "00000000-0000-0000-0000-000000000002", "version": 5})
    written: list[dict[str, Any]] = []

    async def for_memories(org, ids):
        return [kept]  # the other link was tombstoned after it was read at version 5

    async def insert(rows):
        written.extend(rows)

    monkeypatch.setattr(code_links.store, "for_memories", for_memories)
    monkeypatch.setattr(code_links.store, "insert", insert)
    await code_link_recheck._write_covered("o", [kept, dropped], "h1")  # type: ignore[arg-type]
    assert [r["memory_id"] for r in written] == [kept["memory_id"]]
    assert written[0]["covered"] == 1 and written[0]["version"] == 6


@pytest.mark.asyncio
async def test_a_link_checked_past_the_head_is_rechecked_and_covered_at_it(monkeypatch) -> None:
    written: list[Any] = []

    async def recheck_paths(*args):
        return []

    async def current(org, moves):
        return moves

    async def write_moves(moves, head):
        return None

    async def write_covered(org, rows, head):
        written.extend(rows)

    class Files:
        async def range(self, a, b):
            return None  # git cannot tell: the row is compared at the head

    monkeypatch.setattr(anchor_follow, "_recheck_paths", recheck_paths)
    monkeypatch.setattr(code_link_recheck, "_current_moves", current)
    monkeypatch.setattr(code_link_recheck, "_write_moves", write_moves)
    monkeypatch.setattr(code_link_recheck, "_write_covered", write_covered)
    ahead = _full({"memory_id": "a", "checked_commit": "h2"})
    await anchor_follow.recheck_rows(
        MEMORY_LINKS,
        "o",
        "code-a",
        "h1",
        Files(),
        code_link_pass.PassResult(),
        [ahead],
        cover=True,  # type: ignore[arg-type]
    )
    assert [a["memory_id"] for a in written] == ["a"]


@pytest.mark.asyncio
async def test_a_follow_without_a_range_covers_the_links_that_did_not_move(monkeypatch) -> None:
    from types import SimpleNamespace

    unmoved = _full({"memory_id": "a", "path": "a.py", "checked_commit": "B", "covered": 1})
    failed_row = _full({"memory_id": "b", "path": "b.py", "checked_commit": "B", "covered": 1})
    failed_path = _full({"memory_id": "c", "path": "c.py", "checked_commit": "B", "covered": 1})
    moved = _full({"memory_id": "m", "path": "m.py", "checked_commit": "B", "covered": 1})
    covered: list[Any] = []
    heads: list[str] = []

    class Files:
        async def range(self, a, b):
            return None  # a rewind: the range from B back to A is unknown

    async def in_ns(org, cns):
        return [unmoved, failed_row, failed_path, moved]

    async def recheck_paths(
        subject, org, cns, by_path, part, changed, head, files, unparsed, failed
    ):
        assert changed is None
        unparsed.add("b.py")
        failed.add("c.py")
        return [SimpleNamespace(row=moved)]

    async def current(org, moves):
        return moves

    async def write_moves(moves, head):
        return None

    async def write_covered(org, rows, head):
        covered.extend(rows)
        heads.append(head)

    async def no_unparsed(subject, org, cns):
        return set()

    async def set_unparsed(subject, org, cns, paths):
        return None

    async def cursor(name):
        return {}

    monkeypatch.setattr(code_links.store, "in_code_namespace", in_ns)
    monkeypatch.setattr(anchor_follow, "_recheck_paths", recheck_paths)
    monkeypatch.setattr(code_link_recheck, "_current_moves", current)
    monkeypatch.setattr(code_link_recheck, "_write_moves", write_moves)
    monkeypatch.setattr(code_link_recheck, "_write_covered", write_covered)
    monkeypatch.setattr(anchor_follow, "_unparsed", no_unparsed)
    monkeypatch.setattr(anchor_follow, "_set_unparsed", set_unparsed)
    monkeypatch.setattr(anchor_reads.Cursor, "read", lambda self: cursor(""))
    monkeypatch.setattr(anchor_reads.Cursor, "write", lambda self, v: cursor(""))
    monkeypatch.setattr(anchor_reads.Cursor, "clear", lambda self: cursor(""))
    await anchor_follow.follow(
        MEMORY_LINKS,
        "o",
        "code-a",
        "B",
        "A",
        Files(),
        code_link_pass.PassResult(),  # type: ignore[arg-type]
    )
    # unparsed, failed and moved rows stay as they were
    assert [a["memory_id"] for a in covered] == ["a"]
    assert heads == ["A"]
