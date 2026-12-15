"""`code.why` on live ClickHouse, in this process: a registered repository with a git
mirror whose only change is the squash merge "Fix rounding (#812)" and no release tags,
its PR ledger row, and runs in a team namespace linked to the PR by `run.complete`.

A reader of the team namespace and the code namespace gets the PR and each run whole: its
person, goal, summary, checks and decisions with their alternatives, the goal of a run
kept off the record left out with nothing else. A reader of the code namespace alone gets
`no_readable_run`, nothing of the runs, and the answer a PR with no linked run gets. With
PR history off the answer says so.

Skips cleanly when LOOM_CH_HOST is unset.
"""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from tests.integration._resources import unique_org

pytestmark = pytest.mark.skipif(
    not os.environ.get("LOOM_CH_HOST"),
    reason="LOOM_CH_HOST not set — integration tests require a live CH",
)

REMOTE = "https://github.com/acme/ledger.git"
PATH = "src/billing/rounding.py"
BASE_AT = datetime.now(UTC).replace(microsecond=0) - timedelta(days=2)
MERGED_AT = BASE_AT + timedelta(days=1)


def _git(cwd: Path, *args: str, at: datetime | None = None) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.com",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.com",
    }
    if at is not None:
        env["GIT_AUTHOR_DATE"] = env["GIT_COMMITTER_DATE"] = at.isoformat()
    done = subprocess.run(
        ["git", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return done.stdout.strip()


def _mirror(tmp_path: Path) -> tuple[Path, str, str]:
    """A bare mirror: a base commit with the file, then the squash merge of #812 that
    rewrote lines 4 to 6. (mirror, base, squash)."""
    bare, work = tmp_path / "ledger.git", tmp_path / "work"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(bare)], check=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(work)], check=True)
    (work / "src" / "billing").mkdir(parents=True)
    lines = [f"value_{n} = {n}" for n in range(1, 11)]
    (work / PATH).write_text("\n".join(lines) + "\n")
    _git(work, "add", "-A")
    _git(work, "commit", "-q", "-m", "Add rounding", at=BASE_AT)
    base = _git(work, "rev-parse", "HEAD")
    lines[3:6] = ["total = round_half_even(subtotal)", "tax = round_half_even(total)", "ok = 1"]
    (work / PATH).write_text("\n".join(lines) + "\n")
    _git(work, "commit", "-q", "-am", "Fix rounding (#812)", at=MERGED_AT)
    squash = _git(work, "rev-parse", "HEAD")
    _git(work, "push", "-q", str(bare), "main:main")
    return bare, base, squash


@contextlib.contextmanager
def _reader(org: str, *namespaces: str) -> Iterator[None]:
    """In-process calls in this block act as a viewer of `namespaces`."""
    from server.auth.context import current_auth, set_current_auth
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role

    before = current_auth()
    set_current_auth(
        AuthInfo(
            subject="reader@example.com",
            org=org,
            namespaces=namespaces,
            roles=(Role.VIEWER,),
            is_service_account=False,
        )
    )
    try:
        yield
    finally:
        set_current_auth(before)


@pytest.fixture
async def ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ch_client: Any
) -> AsyncIterator[dict[str, Any]]:
    """`acme/ledger` registered under a fresh org with its mirror, its indexed head, the
    ledger row of #812, and two runs of a team namespace linked to #812, one kept off the
    record; PR history on."""
    from server.code.domain.index.repos import RepoConfig, set_registry_repos
    from server.code.store.index.base import CodeRepoBase
    from server.code.store.index.rows import pr_history_row
    from server.core.ch import get_client
    from server.memory.api.models_decision import DecisionRecordInput
    from server.memory.app.decision import handle_decision_record
    from server.settings import settings
    from server.tasks.api.models_run import (
        CheckIn,
        RunBeginInput,
        RunCompleteInput,
        RunSummary,
    )
    from server.tasks.app.run import handle_run_begin, handle_run_complete

    await get_client().connect()
    monkeypatch.setattr(settings, "code_pr_history_enabled", True)
    nonce = uuid.uuid4().hex[:10]
    org = unique_org("why")
    trunk, team = f"code-ledger-{nonce[:6]}", f"team-{nonce[:6]}"
    bare, base, squash = _mirror(tmp_path)
    entry = RepoConfig(
        org=org,
        namespace=trunk,
        repo="acme/ledger",
        git_dir=str(bare),
        git_remote=REMOTE,
        git_branch="main",
        path_prefixes=("",),
        github_token="",
        source="registry",
    )
    set_registry_repos([entry], frozenset())
    ch_client.insert(
        "loom.code_index_state",
        [[org, trunk, "git_head", squash]],
        column_names=["org", "namespace", "state_key", "state_value"],
    )
    await CodeRepoBase().insert_rows(
        "code_pr_history",
        [
            pr_history_row(
                org=org,
                namespace=trunk,
                pr_number=812,
                title="Fix rounding",
                body_excerpt="",
                author="alice",
                files=[PATH],
                target_branch="main",
                opened_at=MERGED_AT.replace(tzinfo=None) - timedelta(hours=3),
                merged_at=MERGED_AT.replace(tzinfo=None),
                merge_commit_sha=squash,
                head_ref="fix/rounding",
            )
        ],
    )
    runs = {"full": f"run-why-{nonce}", "off": f"run-off-{nonce}"}
    for kind, run_id in runs.items():
        off = kind == "off"
        await handle_run_begin(
            RunBeginInput(
                org=org,
                namespace=team,
                agent="claude-code",
                user_id="bob",
                run_id=run_id,
                goal="(off the record)" if off else f"Fix the rounding of totals {nonce}",
                repo=REMOTE,
                branch="fix/rounding",
                metadata={"off_record": True} if off else {},
            )
        )
        await handle_decision_record(
            DecisionRecordInput(
                org=org,
                namespace=team,
                agent="claude-code",
                run_id=run_id,
                category="billing",
                scenario=f"How totals round ({kind}) {nonce}",
                reasoning="Banks round half to even.",
                outcome=f"Round half to even {nonce}",
                alternatives=[f"round half up {nonce}"],
            )
        )
        await handle_run_complete(
            RunCompleteInput(
                org=org,
                namespace=team,
                run_id=run_id,
                status="completed",
                pr_number=812,
                summary=RunSummary(done=f"Rounded totals {nonce}", dropped=["the tax table"]),
                checks=[
                    CheckIn(name="pytest", command=f"pytest tests/{nonce}", result="pass"),
                ],
            )
        )
    yield {"org": org, "trunk": trunk, "team": team, "nonce": nonce, "runs": runs}
    set_registry_repos([], frozenset())
    ch_client.command(
        "DELETE FROM loom.code_index_state WHERE org = {org:String}",
        parameters={"org": org},
        settings={"lightweight_deletes_sync": 2},
    )


async def _why(w: dict[str, Any], *namespaces: str) -> Any:
    from server.code.api.models_history import CodeWhyInput
    from server.code.app.why import handle_code_why

    with _reader(w["org"], *namespaces):
        return await handle_code_why(
            CodeWhyInput(org=w["org"], repo="acme/ledger", path=PATH, start_line=4, end_line=6)
        )


@pytest.mark.asyncio
async def test_a_reader_of_the_runs_gets_each_pr_and_run_whole(ledger: dict[str, Any]) -> None:
    w = ledger
    out = await _why(w, w["team"], w["trunk"])
    assert (out.verdict, out.causes) == ("found", [])
    assert (out.repo, out.namespace) == ("acme/ledger", w["trunk"])
    assert [(p.pr_number, p.lines_blamed, p.author) for p in out.prs] == [(812, 3, "alice")]
    assert out.pr_history_from == MERGED_AT.date().isoformat()
    by_id = {r.run_id: r for r in out.runs}
    assert set(by_id) == set(w["runs"].values())
    full, off = by_id[w["runs"]["full"]], by_id[w["runs"]["off"]]
    nonce = w["nonce"]
    assert full.pr_number == 812 and full.link_source == "explicit"
    assert full.goal == f"Fix the rounding of totals {nonce}" and full.started_by
    assert full.summary and full.summary.done == f"Rounded totals {nonce}"
    assert full.checks and full.checks[0].name == "pytest"
    assert full.decisions and full.decisions[0].alternatives == [f"round half up {nonce}"]
    # the goal kept off the record is not the run's: its summary and decisions are
    assert off.goal == "(off the record)"
    assert off.summary and off.summary.done == f"Rounded totals {nonce}"
    assert off.decisions and off.decisions[0].outcome == f"Round half to even {nonce}"


@pytest.mark.asyncio
async def test_a_reader_of_the_code_alone_gets_no_readable_run(
    ledger: dict[str, Any], ch_client: Any
) -> None:
    w = ledger
    out = await _why(w, w["trunk"])
    assert (out.verdict, out.causes) == ("no_readable_run", [])
    assert [p.pr_number for p in out.prs] == [812] and out.runs == []
    wire = out.model_dump(mode="json", exclude={"trace_run_id"})
    assert w["nonce"] not in json.dumps(wire) and w["team"] not in json.dumps(wire)
    # the same answer as for the pull request with no run linked at all
    ch_client.command(
        "DELETE FROM loom.code_run_links WHERE org = {org:String}",
        parameters={"org": w["org"]},
        settings={"lightweight_deletes_sync": 2},
    )
    unlinked = await _why(w, w["trunk"])
    assert unlinked.model_dump(mode="json", exclude={"trace_run_id"}) == wire
    # nor does an outsider learn the repository
    stranger = await _why(w, w["team"])
    assert (stranger.verdict, stranger.causes, stranger.repo) == (
        "unknown",
        ["repo_not_indexed"],
        "",
    )


@pytest.mark.asyncio
async def test_pr_history_off_says_so(ledger: dict[str, Any], monkeypatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "code_pr_history_enabled", False)
    out = await _why(ledger, ledger["team"], ledger["trunk"])
    assert (out.verdict, out.causes, out.prs) == ("unknown", ["pr_history_off"], [])
