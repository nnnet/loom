"""`loom decisions extract-pr` (server/cli/decisions.py): what it checks before it calls the
extractor over one merged PR's description."""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime
from typing import Any

import pytest

from server.cli import decisions as cli
from server.clients.github import MergedPR
from server.code.app import repo_scope
from server.code.app.index import repo_registry
from server.code.domain.index import repos
from server.code.workers import pr_history
from server.memory.app import pr_decision_extract
from server.memory.domain import pr_block
from server.settings import settings
from tests.unit.code_fixtures import repo_config

ORG, TRUNK = "o", "code-shop"
# A description that is only the Loom decisions block, longer than the minimum.
BLOCK = pr_block.render(
    [
        pr_block.BlockEntry(
            key="decision:" + "a" * 16,
            stage="decided",
            outcome="Retry with backoff",
            scenario="Writes to the store fail under load",
            reasoning="A fixed delay overloaded the store when every client retried at once. " * 3,
            alternatives=("A fixed delay",),
        )
    ],
    [],
    more=0,
    private=0,
    run_ids=["r1"],
).text


def _args(*extra: str) -> Any:
    parser = argparse.ArgumentParser()
    cli.register_decisions_cli(parser.add_subparsers(dest="cmd"))
    return parser.parse_args(
        ["decisions", "extract-pr", "--org", ORG, "--namespace", TRUNK, "--pr", "7", *extra]
    )


def _merged(body: str) -> MergedPR:
    return MergedPR(
        number=7,
        title="Retry",
        author="ana",
        labels=[],
        merge_commit_sha="a" * 40,
        merged_at=datetime(2026, 9, 22, 12),
        updated_at=datetime(2026, 9, 22, 12),
        files=["src/a.py"],
        body=body,
        author_association="MEMBER",
    )


class _Cli:
    """The CLI's reads, stubbed: the registry, the trunk check, the forge and the
    extractor, which records each call."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, trunk: str = TRUNK) -> None:
        self.extracted: list[Any] = []
        self.forge_reads = 0
        self.body = BLOCK
        cfg = repo_config(org=ORG, namespace=TRUNK, repo="acme/shop", github_token="tok")

        async def refresh(**_: Any) -> list[Any]:
            return [cfg]

        async def merged_pr(_cfg: Any, number: int) -> MergedPR:
            self.forge_reads += 1
            return _merged(self.body)

        async def extract_pr(*a: Any, **kw: Any) -> Any:
            self.extracted.append((a, kw))
            raise AssertionError("the extractor must not run")

        monkeypatch.setattr(cli, "run_connected", lambda fn, **_: asyncio.run(fn(None)))
        monkeypatch.setattr(repo_registry, "refresh_db_repos", refresh)
        monkeypatch.setattr(repos, "repo_for_namespace", lambda org, ns: cfg)
        monkeypatch.setattr(repo_scope, "trunk_namespace_of", lambda org, ns: trunk)
        monkeypatch.setattr(pr_history, "merged_pr", merged_pr)
        monkeypatch.setattr(pr_decision_extract, "extract_pr", extract_pr)


def test_extract_pr_too_short_calls_no_model(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A description that is only its Loom decisions block is too short: read-back would
    call no model, and neither does the command."""
    stub = _Cli(monkeypatch)
    monkeypatch.setattr(settings, "code_pr_decisions_min_chars", 280)
    assert len(BLOCK) > 280 and isinstance(pr_block.find_block(BLOCK), pr_block.Found)
    assert cli._cmd_extract_pr(_args()) == 0
    out = capsys.readouterr().out
    assert "pr:github.com/acme/shop#7: too short" in out
    assert "read-back calls no model" in out
    assert stub.forge_reads == 1 and stub.extracted == []


def test_extract_pr_branch_namespace_exits_1(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A branch's code namespace is not where read-back writes: the command refuses before
    it reads the forge."""
    stub = _Cli(monkeypatch, trunk="code-shop-trunk")
    assert cli._cmd_extract_pr(_args("--apply")) == 1
    assert "is not a repository's trunk code namespace" in capsys.readouterr().err
    assert stub.forge_reads == 0 and stub.extracted == []


def test_extract_pr_parses_dry_run_by_default() -> None:
    assert _args().dry_run is True and _args().pr == 7
    assert _args("--apply").dry_run is False
