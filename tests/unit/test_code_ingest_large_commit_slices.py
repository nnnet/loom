"""A commit too big for one pass is ingested in round slices.

The pass always starts its first pending commit, so a commit of hundreds of
files at 6–17 s a file could outlast the pass deadline with no cursor, and
every later pass would restart the same commit while every other entry
starved.

The files of a commit land a round (25) at a time, each round flushed; a
round starts only if it can finish before the deadline; the slice cursor says
how far the commit got, and the watermark moves only with its last file.
"""

from __future__ import annotations

import asyncio
import math
import sys
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app.index import gitrepo
from server.code.app.index import ingest_pass as ingest
from server.code.app.index import pass_budget as ingest_budget
from server.code.app.index import pass_commit as ingest_commit
from server.code.app.index import pass_fetch as ingest_fetch
from server.code.app.index import pass_stream as ingest_stream
from server.settings import settings
from tests.unit.test_code_ingest_pass_budget import _cfg, _Clock, _StateRepo

PER_FILE_S = 17.0  # a slow per-file ingest


def _wire(
    monkeypatch: pytest.MonkeyPatch,
    clock: _Clock,
    files: dict[str, int],
    done: list[tuple[str, str]],
    kill_at: float | None = None,
) -> None:
    """Real `_ingest_commit` / `_ingest_commit_files`; the git reads, the
    per-round models and the per-file ingest are fakes that advance `clock`."""
    import server.code.app.index.denylist as dl
    import server.code.app.index.round_reads as rr
    import server.embedding.embedder as emb
    import server.workers.cost_event as cs

    async def diff_files(git_dir: str, base: str, sha: str) -> list[Any]:
        return [
            SimpleNamespace(path=f"src/{sha}/f{i:03d}.py", status="M") for i in range(files[sha])
        ]

    async def names(git_dir: str, base: str, sha: str, limit: int = 2000) -> list[str]:
        return ["x"] * files[sha]

    async def show(git_dir: str, sha: str, path: str, max_bytes: int = 0) -> bytes:
        return b"x"

    async def subject(git_dir: str, sha: str) -> str:
        return ""

    class _Reads:
        hits = misses = 0

        def __init__(self, *a: Any, **k: Any) -> None:
            self.parsed: dict[str, Any] = {}

        async def prefetch(self, *a: Any, **k: Any) -> None:
            return None

        async def flush(self) -> None:
            return None

    async def round_files(
        reads: Any,
        org: str,
        ns: str,
        sha: str,
        round_entries: list[Any],
        sources: dict[str, bytes],
        **kw: Any,
    ) -> None:
        for e in round_entries:
            if kill_at is not None and clock.now + PER_FILE_S > kill_at:
                raise asyncio.CancelledError  # the supervisor's deadline kill
            clock.now += PER_FILE_S
            done.append((sha, e.path))
            kw["changed_paths"].append(e.path)

    async def nothing(*a: Any, **k: Any) -> None:
        return None

    async def load_denylist(cfg: Any, head: str, show_: Any) -> None:
        return None

    monkeypatch.setattr(gitrepo, "diff_files", diff_files)
    monkeypatch.setattr(gitrepo, "diff_name_only", names)
    monkeypatch.setattr(gitrepo, "show_file", show)
    monkeypatch.setattr(gitrepo, "commit_subject", subject)
    monkeypatch.setattr(rr, "RoundReads", _Reads)
    monkeypatch.setattr(ingest_commit, "_ingest_round_files", round_files)
    monkeypatch.setattr(ingest_commit, "_prefetch_round_models", nothing)
    monkeypatch.setattr(ingest_commit, "resolve_dependents", nothing)
    monkeypatch.setattr(ingest_commit, "_refresh_unit_risk", nothing)
    monkeypatch.setattr(ingest_commit, "time", clock)
    monkeypatch.setattr(ingest, "time", clock)
    monkeypatch.setattr(ingest_budget, "time", clock)
    monkeypatch.setattr(ingest_stream, "time", clock)
    monkeypatch.setattr(ingest_fetch, "time", clock)
    monkeypatch.setattr(emb, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    monkeypatch.setattr(dl, "load_denylist", load_denylist)
    monkeypatch.setattr(cs, "emit_worker_cost_event_for", lambda **kw: None)
    monkeypatch.setattr(settings, "code_context_description_enabled", False)
    monkeypatch.setattr(settings, "code_ingest_round_files", 25)
    monkeypatch.setattr(settings, "code_ingest_max_files_per_commit", 500)


def _plan(ns: str, repo: _StateRepo, pending: list[str]) -> ingest_budget.RepoPass:
    watermark = repo.state.get("git_head") or "w0"
    left = pending[pending.index(watermark) + 1 :] if watermark in pending else list(pending)
    plan = ingest_budget.RepoPass(
        _cfg(ns, path_prefixes=("src/",)), repo, pending[-1], watermark, False, walk=True
    )
    plan.pending = left
    return plan


def _pass(
    clock: _Clock, plans: list[ingest_budget.RepoPass]
) -> tuple[float, ingest_budget.CodeIngestResult]:
    started = clock.now
    result = ingest_budget.CodeIngestResult()
    budget = ingest_budget.PassBudget(started=started, stop_after=started + 675.0)
    asyncio.run(ingest_stream.ingest_round_robin(plans, result, budget))
    return clock.now - started, result


def test_a_315_file_commit_lands_across_passes_and_no_pass_overruns(monkeypatch) -> None:
    clock, done = _Clock(), []
    _wire(monkeypatch, clock, {"big": 315}, done)
    repo = _StateRepo()
    passes, longest = 0, 0.0
    while repo.state.get("git_head") != "big":
        passes += 1
        assert passes <= 20, "livelock: the commit never lands"
        took, _ = _pass(clock, [_plan("code-loom", repo, ["big"])])
        longest = max(longest, took)
    assert longest <= 900 * 0.95, f"a pass ran {longest:.0f} s, past its deadline"
    # two 25-file rounds fit a pass at 17 s/file (425 s each, the second ends
    # at 850 s < 855 s): 50 files a pass
    assert passes == math.ceil(315 / 50)
    assert len(done) == 315 and len(set(done)) == 315, "every file once, none repeated"
    assert repo.state["commit_slice"] == "", "the cursor clears when the commit lands"


def test_a_killed_pass_loses_only_its_round_in_flight(monkeypatch) -> None:
    clock, done = _Clock(), []
    _wire(monkeypatch, clock, {"big": 315}, done, kill_at=clock.now + 600.0)
    repo = _StateRepo()
    with pytest.raises(asyncio.CancelledError):
        _pass(clock, [_plan("code-loom", repo, ["big"])])
    # round one (25 files) landed and is recorded; round two died mid-way
    assert repo.state["commit_slice"] == "w0..big:25"
    assert "git_head" not in repo.state, "the watermark waits for the last file"
    _wire(monkeypatch, clock, {"big": 315}, done)
    _pass(clock, [_plan("code-loom", repo, ["big"])])
    resumed = [p for s, p in done[25:]]
    assert resumed[0].endswith("f025.py"), "the next pass resumes at file 25"


def test_a_big_commit_shares_the_phase_with_waiting_entries(monkeypatch) -> None:
    clock, done = _Clock(), []
    _wire(monkeypatch, clock, {"big": 315, "s1": 3, "s2": 4}, done)
    big, small = _StateRepo(), _StateRepo()
    _pass(clock, [_plan("code-loom", big, ["big"]), _plan("code-weave", small, ["s1", "s2"])])
    assert small.state.get("git_head") == "s2", "the waiting entry lands in the same pass"
    assert big.state["commit_slice"].startswith("w0..big:")
    assert int(big.state["commit_slice"].rsplit(":", 1)[1]) >= 25, "and the big commit progressed"


def test_a_cursor_for_another_base_is_ignored(monkeypatch) -> None:
    repo = _StateRepo()
    repo.state["commit_slice"] = "old..big:100"
    assert asyncio.run(ingest_stream._slice_done(repo, "o", "n", "w0..big")) == 0
    repo.state["commit_slice"] = "w0..big:100"
    assert asyncio.run(ingest_stream._slice_done(repo, "o", "n", "w0..big")) == 100


def test_the_entry_a_sliced_round_did_not_reach_is_served_first_next_pass(monkeypatch) -> None:
    """Three entries each head a 500-file commit, a fourth has one small commit.
    A slice is a turn: when the budget ends before the small entry is reached,
    the `commits` cut names it, not an entry the round already served."""
    monkeypatch.setattr(sys.modules[__name__], "PER_FILE_S", 2.5)
    clock, done = _Clock(), []
    _wire(monkeypatch, clock, {"ba": 500, "bb": 500, "bc": 500, "sd": 1}, done)
    repos = {ns: _StateRepo() for ns in ("code-a", "code-b", "code-c", "code-d")}
    pending = {"code-a": ["ba"], "code-b": ["bb"], "code-c": ["bc"], "code-d": ["sd"]}
    started = clock.now
    result = ingest_budget.CodeIngestResult()
    budget = ingest_budget.PassBudget(started=started, stop_after=started + 472.5)
    plans = [_plan(ns, repos[ns], pending[ns]) for ns in repos]
    asyncio.run(ingest_stream.ingest_round_robin(plans, result, budget))
    assert not any(sha == "sd" for sha, _ in done), "the budget ended before the small entry"
    assert ingest_budget.cut_points(result.resume)["commits"] == "o/code-d", result.resume


def _fenced(state: dict[str, str]) -> bool:
    """Whether `code.branch_diff`'s fence reads a side with these state rows as partway
    through publishing a commit."""
    from server.code.app.branch_diff import _published_heads

    class _Both:
        async def all_state_many(self, keys: list[tuple[str, str]]) -> dict[Any, Any]:
            rows = {"code-feat": state, "code-trunk": {"git_head": "t0"}}
            return {(o, ns): {k: {"value": v} for k, v in rows[ns].items()} for o, ns in keys}

    both: Any = _Both()
    _, publishing = asyncio.run(_published_heads(both, "o", ["code-feat", "code-trunk"]))
    return publishing


def test_a_one_round_commit_is_fenced_from_its_first_write_until_git_head_moves(
    monkeypatch,
) -> None:
    """A commit that fits in one round never saves a round cursor, yet its rows land
    before the dependents, the pack and the brief run and before `git_head` moves.
    Readers must see it in progress through all of that, and settled once it lands."""
    clock, done = _Clock(), []
    _wire(monkeypatch, clock, {"s": 3}, done)
    repo = _StateRepo()
    repo.state["git_head"] = "w0"
    seen: list[dict[str, str]] = []
    files = ingest_commit._ingest_round_files

    async def first_write(*a: Any, **k: Any) -> None:
        seen.append(dict(repo.state))
        await files(*a, **k)

    async def dependents(*a: Any, **k: Any) -> None:
        seen.append(dict(repo.state))

    monkeypatch.setattr(ingest_commit, "_ingest_round_files", first_write)
    monkeypatch.setattr(ingest_commit, "resolve_dependents", dependents)
    _pass(clock, [_plan("code-feat", repo, ["s"])])
    assert len(seen) == 2 and all(s["git_head"] == "w0" for s in seen)
    assert all(_fenced(s) for s in seen), "the commit's rows sit under the old head"
    assert repo.state["git_head"] == "s" and not _fenced(repo.state)


def test_a_pass_killed_inside_a_one_round_commit_stays_fenced_and_resumes_from_zero(
    monkeypatch,
) -> None:
    clock, done = _Clock(), []
    _wire(monkeypatch, clock, {"s": 3}, done, kill_at=clock.now + PER_FILE_S * 1.5)
    repo = _StateRepo()
    repo.state["git_head"] = "w0"
    with pytest.raises(asyncio.CancelledError):
        _pass(clock, [_plan("code-feat", repo, ["s"])])
    assert repo.state["commit_slice"] == "w0..s:0" and repo.state["git_head"] == "w0"
    assert _fenced(repo.state), "one file of the commit is written, git_head names the old one"
    _wire(monkeypatch, clock, {"s": 3}, done)
    _pass(clock, [_plan("code-feat", repo, ["s"])])
    assert [p for _, p in done[1:]] == [f"src/s/f{i:03d}.py" for i in range(3)], (
        "the next pass rewrites the commit from its first file"
    )
    assert repo.state["git_head"] == "s" and repo.state["commit_slice"] == ""


def test_git_head_moves_before_the_cursor_clears_and_a_cursor_left_behind_is_settled(
    monkeypatch,
) -> None:
    clock, done = _Clock(), []
    _wire(monkeypatch, clock, {"s": 3}, done)
    repo = _StateRepo()
    repo.state["git_head"] = "w0"
    _pass(clock, [_plan("code-feat", repo, ["s"])])
    keys = [k for k, _ in repo.writes]
    assert keys[-2:] == ["git_head", "commit_slice"], "a reader always sees one of the two"
    # a pass that died between the two writes: the cursor names the commit git_head names
    left = {"git_head": "s", "commit_slice": "w0..s:3"}
    assert not _fenced(left)
    repo.state = dict(left)
    assert asyncio.run(ingest_stream._slice_done(repo, "o", "n", "s..t")) == 0


def test_a_failed_cursor_read_leaves_the_stored_cursor_alone(monkeypatch) -> None:
    """A transient `get_state` failure is not "no cursor": the step does not start the
    commit, so the durable `:N` a killed pass left stays the only marker (and is not
    overwritten), and no row is written under a head that does not name it. The next
    pass, where the read succeeds, resumes the commit at N."""
    clock, done = _Clock(), []
    _wire(monkeypatch, clock, {"s": 3}, done)
    repo = _StateRepo()
    repo.state.update({"git_head": "w0", "commit_slice": "w0..s:2"})
    reads = repo.get_state
    failed: list[str] = []

    async def flaky(org: str, ns: str, key: str) -> str:
        if key == "commit_slice" and not failed:
            failed.append(key)
            raise ConnectionError("transient")
        return await reads(org, ns, key)

    monkeypatch.setattr(repo, "get_state", flaky)
    _pass(clock, [_plan("code-feat", repo, ["s"])])
    assert failed and done == [], "no row is written while the cursor cannot be read"
    assert repo.state == {"git_head": "w0", "commit_slice": "w0..s:2"}
    _pass(clock, [_plan("code-feat", repo, ["s"])])
    assert [p for _, p in done] == ["src/s/f002.py"], "the next pass resumes at the durable cursor"
    assert repo.state["git_head"] == "s" and repo.state["commit_slice"] == ""


def test_a_resume_reads_the_saved_cursor_with_sequential_consistency() -> None:
    from server.core.ch import sequential_reads_active

    async def get_state(_org, _ns, _key):
        return "base..head:12" if sequential_reads_active() else ""

    repo = SimpleNamespace(get_state=get_state)
    assert asyncio.run(ingest_stream._slice_done(repo, "o", "n", "base..head")) == 12


def test_an_unreadable_cursor_does_not_let_the_commit_land_unmarked(monkeypatch) -> None:
    """The hole: with no stored cursor the read's failure let the step write the
    commit's rows with no publication marker at all, so a reader saw a `git_head` that
    does not name the commit with its rows already visible and read the pair as stable.
    An unreadable cursor now starts nothing: no row, no marker, the head where it was."""
    clock, done = _Clock(), []
    _wire(monkeypatch, clock, {"s": 3}, done)
    repo = _StateRepo()
    repo.state["git_head"] = "w0"

    async def unreadable(org: str, ns: str, key: str) -> str:
        raise ConnectionError("transient")

    monkeypatch.setattr(repo, "get_state", unreadable)
    _, result = _pass(clock, [_plan("code-feat", repo, ["s"])])
    assert done == [], "no row lands without a marker"
    assert "commit_slice" not in repo.state, "no marker was written either"
    assert repo.state["git_head"] == "w0"
    assert result.errors, "the pass says why the commit did not start"
