"""Read-back of a merged PR's description end to end against a live ClickHouse: the
extractor reads the description with a scripted model, writes an undecided decision into
the repository's trunk citing `pr:github.com/acme/shop#7`, and later runs over an edited
description delete it, flag it, or leave it deleted when a person deleted it; the
decision cascade leaves the row and a person's delete of it; a team decision a linked
run recorded is not copied; memory.get, memory.search and memory.for_file serve the row
with origin `document`.

Handlers run in-process, as the CLI runs them; skips without LOOM_CH_HOST (house rule).
"""

from __future__ import annotations

import json
import os
import re
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from tests.integration._resources import as_person, unique_org

pytestmark = pytest.mark.asyncio

ORG = unique_org("prread")
REMOTE = "https://github.com/acme/shop.git"
PR_URI = "pr:github.com/acme/shop#7"
FILES = ("src/store/retry.py", "src/store/client.py")
MERGED = datetime(2026, 9, 22, 12)
RETRY = (
    "Writes now retry with exponential backoff. Each retry waits twice as long as the one "
    "before. A fixed delay overloaded the store when every client retried at once."
)
TESTING = "Ran the load test against a staging store for an hour with no failed write."
BODY = f"Retry with backoff\n\n## Why\n\n{RETRY}\n\n## Testing\n\n{TESTING}"
# The description edited so it no longer states the decision.
WITHOUT = f"Retry with backoff\n\n## Testing\n\n{TESTING}"
WHY = "A fixed delay overloaded the store when every client retried at once."
DEAD = (
    "Failed writes now go to a dead-letter queue. Dropping them lost orders during the last outage."
)
# The description stating another decision in place of the first.
DEAD_BODY = f"Retry with backoff\n\n## Why\n\n{DEAD}\n\n## Testing\n\n{TESTING}"


def _candidate(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "category": "design:retries",
        "scenario": "how writes to the store retry",
        "outcome": "retry with exponential backoff",
        "evidence": ["Writes now retry with exponential backoff."],
        "reasons": [{"text": "a fixed delay overloaded the store", "evidence": [WHY]}],
        "rejected": [],
        "is_constraint": False,
        "stage": "decided",
        "mentions": [],
    }
    base.update(over)
    return base


def _dead_letters() -> dict[str, Any]:
    return _candidate(
        category="design:dead-letters",
        scenario="what happens to a write that fails every retry",
        outcome="send failed writes to a dead-letter queue",
        evidence=["Failed writes now go to a dead-letter queue."],
        reasons=[
            {
                "text": "dropping them lost orders",
                "evidence": ["Dropping them lost orders during the last outage."],
            }
        ],
    )


def _key(c: dict[str, Any]) -> str:
    from server.memory.app import decisions as svc

    return svc.decision_key(c["category"], c["scenario"])


class _Model:
    """The scripted model. A read answers `reply`; the support check supports every claim,
    finds each stored decision stated unless its id is in `gone`, and names the candidate
    `same_as` gives for an id. Any other call goes to the fake model."""

    def __init__(self, fake: Any) -> None:
        self.fake = fake
        self.reply: list[dict[str, Any]] = [_candidate()]
        self.gone: set[str] = set()
        self.same_as: dict[str, int] = {}
        # The stored ids each support check listed.
        self.stored: list[list[str]] = []

    async def complete(self, system: str, user: str, **kw: Any) -> Any:
        from server.memory.domain import decision_extract as dx

        if system.startswith(dx.PR_SUPPORT_SYSTEM):
            claims = json.loads(user.split("\n\n[candidates]\n\n", 1)[1].split("\n\n[stored")[0])
            ids = re.findall(r'\{"id": "([^"]+)", "statement"', user)
            self.stored.append(ids)
            verdicts = {
                "claims": [{"id": c["id"], "why": "", "supported": True} for c in claims],
                "stored": [
                    {
                        "id": i,
                        "why": "",
                        "still_stated": i not in self.gone,
                        "same_as": self.same_as.get(i),
                    }
                    for i in ids
                ],
            }
            return SimpleNamespace(text=json.dumps(verdicts), stop_reason="", provider="openai")
        if system.startswith(dx.PR_SYSTEM.split("{max_per_section}")[0]):
            reply = json.dumps({"decisions": self.reply})
            return SimpleNamespace(text=reply, stop_reason="", provider="openai")
        return await self.fake.complete(system, user, **kw)


@pytest.fixture
async def env(ch_client, monkeypatch):
    """A repository acme/shop whose trunk is a fresh code namespace, and the scripted model;
    yields (trunk, the repository's id, the model)."""
    from server.code.app.index import repo_registry
    from server.code.domain.index.remote import repo_tag
    from server.code.domain.index.repos import RepoConfig, set_registry_repos
    from server.core.ch import get_client
    from server.llm import client as llm_client
    from server.settings import Settings, settings

    await get_client().connect()
    trunk = f"code-shop-{os.urandom(3).hex()}"
    set_registry_repos(
        [
            RepoConfig(
                org=ORG,
                namespace=trunk,
                repo="acme/shop",
                git_dir="",
                git_remote=REMOTE,
                git_branch="main",
                path_prefixes=("",),
                github_token="",
                source="registry",
            )
        ],
        frozenset(),
    )
    monkeypatch.setattr(settings, "code_self_service_enabled", True)

    async def no_refresh(**kw: Any) -> list[Any]:
        return []

    monkeypatch.setattr(repo_registry, "refresh_db_repos", no_refresh)
    monkeypatch.setattr(repo_registry, "registry_read", lambda: True)
    # The fake model chosen on purpose, so the run starts; the reads go to the script.
    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(Settings, "llm_provider_inferred", lambda self: False)
    model = _Model(llm_client.get_llm_client())
    monkeypatch.setattr(llm_client, "get_llm_client", lambda: model)
    yield trunk, repo_tag(REMOTE).removeprefix("repo:"), model
    set_registry_repos([], frozenset())


async def _read(
    env: Any,
    body: str = BODY,
    *,
    dry_run: bool = False,
    forge: str = "github",
    association: str = "MEMBER",
) -> Any:
    from server.memory.app.pr_decision_extract import PrText, extract_pr
    from server.memory.domain.provenance import cli_actor, pipeline_actor

    trunk, repo_id, _model = env
    pr = PrText(
        repo="github.com/acme/shop",
        repo_id=repo_id,
        number=7,
        title="Retry with backoff",
        body=body,
        files=FILES,
        merged_at=MERGED,
        author_association=association,
        forge=forge,
        block_claims=(),
    )
    # As `loom decisions extract-pr` runs it.
    with pipeline_actor(cli_actor("decisions")):
        report = await extract_pr(ORG, trunk, pr, dry_run=dry_run)
    assert report.error == "", report.error
    return report


async def _row(trunk: str, key: str) -> Any:
    """The extractor's live row at `key` in the trunk, or None."""
    import server.memory.store as memory_store
    from server.identity.domain.read_scope import WHOLE_NAMESPACE

    ident = memory_store.Identity(
        org=ORG, namespace=trunk, agent="loom-decisions", user_id="-", session_id="-"
    )
    return await memory_store.get_by_key(ident, key, scope=WHOLE_NAMESPACE, strong=True)


async def _edges(trunk: str, key: str) -> list[Any]:
    from server.memory.store import decision_sources

    found = await decision_sources.edges_of_decisions(
        ORG, [(trunk, "loom-decisions", "-", "-", key)]
    )
    return [e for edges in found.values() for e in edges]


async def test_dry_run_writes_nothing_then_apply_writes(env) -> None:
    from server.memory.domain.decision_schema import PR_SOURCE_TAG, PROPOSED_TAG

    trunk, repo_id, _model = env
    key = _key(_candidate())
    dry = await _read(env, dry_run=True)
    assert [r.action for r in dry.records] == ["written"]
    assert await _row(trunk, key) is None
    applied = await _read(env)
    assert [r.action for r in applied.records] == ["written"]
    row = await _row(trunk, key)
    assert row is not None and not row.pinned
    assert PROPOSED_TAG in row.tags and PR_SOURCE_TAG in row.tags
    assert f"repo:{repo_id}" in row.tags
    assert (row.source_resource_id, row.source_class) == (PR_URI, "derived")
    assert sorted(row.files) == sorted(FILES)
    (edge,) = await _edges(trunk, key)
    assert (edge.origin, edge.item_type, edge.state) == ("document", "pr_description", "live")


async def test_edit_that_drops_the_decision_deletes_or_flags(env) -> None:
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.app.handlers import handle_memory_pin
    from server.memory.domain.decision_schema import SOURCE_CHANGED_TAG

    trunk, _repo_id, model = env
    key = _key(_candidate())
    await _read(env)
    model.reply, model.gone = [], {key}
    report = await _read(env, WITHOUT)
    assert report.retired == [key]
    assert await _row(trunk, key) is None
    # Another decision, pinned once written: an edit that drops it keeps it, flagged.
    dead = _key(_dead_letters())
    model.reply, model.gone = [_dead_letters()], set()
    await _read(env, DEAD_BODY)
    row = await _row(trunk, dead)
    assert row is not None
    await handle_memory_pin(
        MemorySetInput(
            org=ORG,
            namespace=trunk,
            agent="loom-decisions",
            memory_key=dead,
            value=row.value,
            memory_type="decision",
            tags=list(row.tags),
        )
    )
    model.reply, model.gone = [], {dead}
    report = await _read(env, WITHOUT)
    assert report.flagged == [dead]
    row = await _row(trunk, dead)
    assert row is not None and row.pinned and SOURCE_CHANGED_TAG in row.tags


async def test_person_deleted_row_stays_deleted(env) -> None:
    from server.memory.api.models_crud import MemoryDeleteInput
    from server.memory.app.handlers import handle_memory_delete

    trunk, _repo_id, model = env
    key = _key(_candidate())
    await _read(env)
    with as_person("ana@example.com", ORG, trunk):
        out = await handle_memory_delete(
            MemoryDeleteInput(org=ORG, namespace=trunk, agent="loom-decisions", memory_key=key)
        )
    assert out.tombstoned
    # The same description, read with the scenario worded otherwise and another span of
    # the same paragraph quoted: a new key, which the support check matches to the
    # deleted decision.
    reworded = _candidate(
        scenario="the wait between two write retries",
        outcome="double the wait before each retry",
        evidence=["Each retry waits twice as long as the one before."],
    )
    model.reply, model.same_as = [reworded], {"deleted:0": 0}
    report = await _read(env)
    assert [(r.memory_key, r.action) for r in report.records] == [
        (_key(reworded), "deleted_by_person")
    ]
    assert ["deleted:0"] in model.stored
    assert await _row(trunk, key) is None and await _row(trunk, _key(reworded)) is None


async def test_the_cascade_leaves_a_read_back_row_and_a_persons_delete_of_it(env) -> None:
    """A PR's address has no document: a cascade pass over the trunk selects neither the
    served row nor, once a person deleted it, its tombstone, so the edge stays `live` and
    the next read holds the decision back."""
    from collections import Counter

    from server.memory.api.models_crud import MemoryDeleteInput
    from server.memory.app import decision_cascade
    from server.memory.app.handlers import handle_memory_delete

    trunk, _repo_id, _model = env
    key = _key(_candidate())
    await _read(env)
    counts: Counter[str] = Counter()
    await decision_cascade.cascade_namespace(ORG, trunk, [trunk], counts)
    assert await _row(trunk, key) is not None
    with as_person("ana@example.com", ORG, trunk):
        await handle_memory_delete(
            MemoryDeleteInput(org=ORG, namespace=trunk, agent="loom-decisions", memory_key=key)
        )
    await decision_cascade.cascade_namespace(ORG, trunk, [trunk], counts)
    assert counts == Counter()
    (edge,) = await _edges(trunk, key)
    assert edge.state == "live"
    report = await _read(env)
    assert [(r.memory_key, r.action) for r in report.records] == [(key, "deleted_by_person")]


async def test_run_decision_restated_writes_nothing(env) -> None:
    from server.code.app import run_links
    from server.code.domain.run_links import RunRef
    from server.memory.api.models_decision import DecisionRecordInput
    from server.memory.app.decision import handle_decision_record

    trunk, repo_id, model = env
    run_id = f"run-{os.urandom(4).hex()}"
    # The run's own wording of the decision, under its own key.
    await handle_decision_record(
        DecisionRecordInput(
            org=ORG,
            namespace=trunk,
            agent="claude-code",
            run_id=run_id,
            category="design:store-writes",
            scenario="retrying failed store writes",
            reasoning="a fixed delay overloaded the store",
            outcome="retry with exponential backoff",
        )
    )
    run = RunRef(
        org=ORG,
        namespace=f"run-{trunk}",
        run_id=run_id,
        agent="claude-code",
        user_id="-",
        session_id="-",
        actor="human:ana@example.com",
        client="claude-code",
        presence="",
        repo_id=repo_id,
        repo_name="acme/shop",
        branch="retry-backoff",
    )
    await run_links.record(run, [], 7)
    model.same_as = {"run:0": 0}
    report = await _read(env)
    assert [(r.memory_key, r.action) for r in report.records] == [
        (_key(_candidate()), "already_recorded")
    ]
    assert any("run:0" in ids for ids in model.stored)
    assert await _row(trunk, _key(_candidate())) is None


async def test_forgejo_collaborator_is_external(env) -> None:
    trunk, _repo_id, _model = env
    await _read(env, forge="forgejo", association="")
    row = await _row(trunk, _key(_candidate()))
    assert row is not None and row.source_class == "external"


async def test_a_read_back_row_serves_origin_document(env) -> None:
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.memory.api.models_crud import MemoryGetInput, MemoryGetOutput
    from server.memory.api.models_for_file import MemoryForFileInput, MemoryForFileOutput
    from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput
    from server.memory.app.for_file import handle_memory_for_file
    from server.memory.app.handlers import handle_memory_get
    from server.memory.app.search.handler import handle_memory_search
    from server.operations.base import Role

    trunk, _repo_id, _model = env
    key = _key(_candidate())
    await _read(env)
    got = await handle_memory_get(
        MemoryGetInput(org=ORG, namespace=trunk, agent="loom-decisions", memory_key=key)
    )
    assert got.found and got.origin == "document"
    assert got.quote is not None and got.quote.link == ""
    assert got.quote.text == "Writes now retry with exponential backoff."
    MemoryGetOutput.model_validate(got.model_dump(mode="json"))
    found = await handle_memory_search(
        MemorySearchInput(
            org=ORG, namespace=trunk, agent="*", query="retry with exponential backoff"
        )
    )
    (hit,) = [h for h in found.results if h.memory_key == key]
    assert hit.origin == "document"
    MemorySearchOutput.model_validate(found.model_dump(mode="json"))
    set_current_auth(
        AuthInfo(
            subject="reader@example.com",
            org=ORG,
            namespaces=(trunk,),
            roles=(Role.VIEWER,),
            is_service_account=False,
        )
    )
    try:
        out = await handle_memory_for_file(
            MemoryForFileInput(org=ORG, namespace=trunk, path=FILES[0], token_budget=300)
        )
    finally:
        set_current_auth(None)
    (row,) = [h for h in out.hits if h.memory_key == key]
    assert row.origin == "document"
    MemoryForFileOutput.model_validate(out.model_dump(mode="json"))


async def test_an_edge_write_failing_once_is_repaired_and_a_later_edit_retires_the_row(
    env, monkeypatch
) -> None:
    from server.memory.app import decision_lineage

    trunk, _repo_id, model = env
    key = _key(_candidate())
    real = decision_lineage.record_mined
    calls: list[int] = []

    async def fail_once(org: str, mined: Any) -> Any:
        calls.append(len(mined))
        if len(calls) == 1:
            raise TimeoutError("edge write timed out")
        return await real(org, mined)

    monkeypatch.setattr(decision_lineage, "record_mined", fail_once)
    report = await _read(env)
    assert [r.action for r in report.records] == ["written"]
    assert [e.split(":")[0:2] for e in report.edges_unwritten] == [key.split(":")]
    assert await _row(trunk, key) is not None and await _edges(trunk, key) == []
    # The next run gives the row its edge first, then reads it as its own.
    report = await _read(env)
    assert [r.action for r in report.records] == ["unchanged"]
    (edge,) = await _edges(trunk, key)
    assert edge.state == "live" and edge.quotes
    assert edge.item_time is not None and edge.item_time.replace(tzinfo=None) == MERGED
    model.reply, model.gone = [], {key}
    report = await _read(env, WITHOUT)
    assert report.retired == [key]
    assert await _row(trunk, key) is None
