"""Content-based reconciliation: stale = chunk commit older than the file's
last change at head; one diff per distinct commit; heal is bounded and never
touches the watermark; the gauge reads the state row the worker writes."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from unittest.mock import patch

import pytest

from server.code.app.index.gitrepo import DiffEntry
from server.code.app.index.reconcile import find_stale_paths, heal
from server.code.store.index.repair_evidence import RetiredRow, capture_written_rows
from tests.unit.code_fixtures import repo_config


class _Repo:
    def __init__(self, rows):
        self.rows = rows
        self.state: dict[str, dict[str, Any]] = {}
        self.calls: list[str] = []
        self.repair_done: set[RetiredRow] = set()

    async def file_identities(self, org, ns):
        return [(p, c, "") for p, c in self.rows]

    async def all_state(self, org, ns):
        return self.state

    async def set_state(self, org, ns, key, value, detail=""):
        self.state[key] = {"value": value, "detail": detail}

    rewrite_state = set_state

    async def set_repair_done(self, org, ns, head, evidence):
        self.repair_done.update(evidence)

    async def insert_rows(self, table, rows):
        capture_written_rows(table, rows)

    async def live_symbols_for_paths(self, org, ns, paths, tier):
        return {p: [] for p in paths}


HEAD = "h" * 40


def _diff_factory(changed_by_commit: dict[str, set[str]], calls: list[str]):
    async def diff_files(git_dir, base, head):
        calls.append(base)
        if base == "gone":
            raise RuntimeError("bad object")
        return [DiffEntry(status="M", path=p) for p in changed_by_commit.get(base, set())]

    return diff_files


def test_find_stale_paths_one_diff_per_commit_and_floor_on_truncation():
    rows = [
        ("src/a.cpp", "c1"),
        ("src/b.cpp", "c1"),
        ("src/c.cpp", "c1"),  # biggest group
        ("src/d.cpp", "c2"),
        ("src/e.cpp", "c2"),
        ("src/f.cpp", HEAD),  # already at head: never diffed
        ("src/g.cpp", "gone"),  # commit unknown to the clone
    ]
    calls: list[str] = []
    diff = _diff_factory(
        {"c1": {"src/a.cpp", "src/zzz_not_indexed.cpp"}, "c2": {"src/e.cpp"}}, calls
    )
    repo = _Repo(rows)
    res = asyncio.run(find_stale_paths(repo, "/git", "o", "n", HEAD, diff_files=diff))
    assert res.stale == ["src/a.cpp", "src/e.cpp"], "changed since its chunk commit, and indexed"
    assert sorted(calls) == ["c1", "c2", "gone"], "one diff per distinct commit, head skipped"
    assert res.commits_distinct == 3 and res.commits_checked == 2 and res.commits_failed == 1
    assert res.paths_total == 7 and not res.truncated

    calls.clear()
    res2 = asyncio.run(
        find_stale_paths(repo, "/git", "o", "n", HEAD, diff_files=diff, max_commits=1)
    )
    assert res2.truncated and calls == ["c1"], "largest group first when capped"
    assert res2.stale == ["src/a.cpp"], "a floor, flagged as such"


def test_heal_reingests_only_listed_paths_and_counts_moves():
    class _Emb:
        model_name = "text-embedding-3-small"

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(org="o", namespace="n", git_dir="/git", embed_reuse_from="")

    seen: list[str] = []

    async def show_file(git_dir, sha, path, max_bytes=0):
        return None if path == "src/deleted.cpp" else b"int x;"

    class _Stats:
        chunks_new, chunks_moved, symbols_moved = 0, 3, 2

    async def ingest_file(repo, org, ns, *, path, source, commit_sha, **kw):
        seen.append(path)
        assert commit_sha == HEAD and kw["embedding_model"] == "text-embedding-3-small"
        if path == "src/boom.cpp":
            raise ValueError("parse")
        return _Stats()

    res = asyncio.run(
        heal(
            _Repo([]),
            _Cfg(),
            HEAD,
            ["src/a.cpp", "src/deleted.cpp", "src/boom.cpp"],
            embedder=_Emb(),
            ingest_file=ingest_file,
            show_file=show_file,
        )
    )
    assert sorted(seen) == ["src/a.cpp", "src/boom.cpp"], (
        "missing file skipped without an ingest call"
    )
    assert (res.files, res.chunks_moved, res.symbols_moved, res.errors) == (1, 3, 2, 1)
    assert [type(s) for s in res.file_stats] == [_Stats], "kept for the dependents step"


@pytest.mark.asyncio
async def test_worker_reconcile_is_interval_gated_and_writes_the_state_row(monkeypatch):
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_reconcile_interval_seconds", 3600)
    # the dependents drain (default on) has its own test in
    # test_code_ingest_dependents.py; this one is about the interval gate
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    repo = _Repo([])
    result = ingest_budget.CodeIngestResult()

    class _Found:
        stale = ["src/a.cpp", "src/b.cpp"]
        stale_count, paths_total, commits_distinct, commits_checked = 2, 10, 3, 3
        commits_failed, truncated, took_ms = 0, False, 12
        missing: dict[str, str] = {}

    class _Healed:
        files, chunks_moved, symbols_moved, errors = 2, 5, 4, 0

    async def find(*a, **k):
        return _Found()

    async def do_heal(*a, **k):
        return _Healed()

    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch("server.embedding.embedder.get_embedder", new=lambda: object()),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, result)
        assert result.reconciled == 2 and result.healed == 2
        row = repo.state["reconcile"]
        assert row["value"] == "0", "value = stale paths remaining after the heal"
        detail = json.loads(row["detail"])
        assert detail["stale"] == 2 and detail["healed"] == 2 and detail["chunks_moved"] == 5
        assert detail["head"] == HEAD[:12] and detail["at"] > 0

        # second call inside the interval: gated, nothing rewritten
        repo.state["reconcile"]["value"] = "sentinel"
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
        assert repo.state["reconcile"]["value"] == "sentinel"


def test_heal_passes_the_scope_and_the_live_hash_through_and_counts_identical_files():
    """A scoped heal hands ingest_file the stages that moved and
    the recorded content hash of each path; an unscoped heal passes neither
    (a content repair runs every stage, and older fakes need not know)."""

    class _Emb:
        model_name = "m"

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(org="o", namespace="n", git_dir="/git", embed_reuse_from="")

    calls: list[dict[str, Any]] = []

    async def show_file(git_dir, sha, path, max_bytes=0):
        return b"int x;"

    class _Stats:
        chunks_new, chunks_moved, symbols_moved = 0, 0, 0

        def __init__(self, path):
            self.identical = path == "src/same.cpp"
            self.stages_run = ("chunk",)

    async def ingest_file(repo, org, ns, *, path, source, commit_sha, **kw):
        calls.append({"path": path, **kw})
        return _Stats(path)

    res = asyncio.run(
        heal(
            _Repo([]),
            _Cfg(),
            HEAD,
            ["src/same.cpp", "src/diff.cpp"],
            embedder=_Emb(),
            ingest_file=ingest_file,
            show_file=show_file,
            stages=frozenset({"chunk"}),
            live_hashes={"src/same.cpp": "abc"},
        )
    )
    by_path = {c["path"]: c for c in calls}
    assert (
        by_path["src/same.cpp"]["stages"] == {"chunk"}
        and by_path["src/same.cpp"]["live_content_hash"] == "abc"
    )
    assert by_path["src/diff.cpp"]["live_content_hash"] == "", (
        "unknown hash: ingest_file will run every stage"
    )
    assert (res.files, res.scoped, res.identical) == (2, 2, 1)

    calls.clear()
    res = asyncio.run(
        heal(
            _Repo([]),
            _Cfg(),
            HEAD,
            ["src/a.cpp"],
            embedder=_Emb(),
            ingest_file=ingest_file,
            show_file=show_file,
        )
    )
    assert "stages" not in calls[0] and "live_content_hash" not in calls[0]
    assert (res.scoped, res.identical) == (0, 0)


class _Generations(_Repo):
    """A repo whose state generation moves on each state write, as the store's does."""

    def __init__(self) -> None:
        super().__init__([])
        self.writes: list[str] = []

    async def set_state(self, org, ns, key, value, detail=""):
        self.writes.append(key)
        await super().set_state(org, ns, key, value, detail)

    async def state_generation(self, org, ns):
        return len(self.writes)


class _Emb:
    model_name = "text-embedding-3-small"


class _Moved:
    chunks_new, chunks_moved, symbols_moved = 0, 1, 1


def _heal_cfg(*_a: Any, **_k: Any) -> Any:
    return repo_config(org="o", namespace="n", git_dir="/git", embed_reuse_from="")


def test_a_cli_heal_moves_the_state_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    """`loom code reconcile --heal` rewrites names at the branch head and moves no
    watermark; the heal's `name_table` row moves the generation a server keys its
    name answers on."""
    import argparse

    from server.cli import code_maintenance
    from server.code.app.index import gitrepo, ingest, reconcile
    from server.code.store import index as code_index

    repo = _Generations()

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    async def head_sha(*_a: Any) -> str:
        return HEAD

    async def show_file(git_dir, sha, path, max_bytes=0):
        return b"int x;"

    async def ingest_file(*_a: Any, **_k: Any) -> Any:
        return _Moved()

    class _Found:
        stale = ["src/a.cpp", "src/b.cpp"]
        stale_count, paths_total, commits_distinct, commits_checked = 2, 2, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1

    async def find(*_a: Any, **_k: Any) -> Any:
        return _Found()

    monkeypatch.setattr(code_maintenance, "_repo_cfg", _heal_cfg)
    monkeypatch.setattr(code_maintenance, "connect_declared", nothing)
    monkeypatch.setattr("server.core.ch.get_client", lambda: None)
    monkeypatch.setattr(code_index, "CodeRepo", lambda: repo)
    monkeypatch.setattr(gitrepo, "head_sha", head_sha)
    monkeypatch.setattr(gitrepo, "show_file", show_file)
    monkeypatch.setattr(ingest, "ingest_file", ingest_file)
    monkeypatch.setattr(reconcile, "find_stale_paths", find)
    # The CLI may also re-resolve the heal's dependents; that step has its own tests.
    monkeypatch.setattr(reconcile, "resolve_heal_dependents", nothing, raising=False)
    monkeypatch.setattr("server.code.app.index.denylist.load_denylist", nothing)
    monkeypatch.setattr("server.embedding.embedder.get_embedder", _Emb)
    args = argparse.Namespace(heal=True, no_fetch=True, max_commits=10, show=0, limit=0)

    before = asyncio.run(repo.state_generation("o", "n"))
    assert asyncio.run(code_maintenance._reconcile(args)) == 0
    assert asyncio.run(repo.state_generation("o", "n")) > before
    # The dependents step's own rows (its queue) are its tests' to pin.
    writes = [k for k in repo.writes if not k.startswith("dependents_")]
    assert writes == ["name_table"], "no watermark moves: a repair proves nothing else"
    assert not repo.repair_done
    row = repo.state["name_table"]
    detail = json.loads(row["detail"])
    assert row["value"] == HEAD and (detail["by"], detail["files"]) == ("heal", 2)


def test_a_heal_that_raises_after_a_write_still_moves_the_generation() -> None:
    """The first round writes; the second raises. The caller sees the heal's own
    exception, and the rows already written are recorded."""
    repo = _Generations()

    async def show_file(git_dir, sha, path, max_bytes=0):
        if path == "src/b.cpp":
            raise RuntimeError("mirror gone")
        return b"int x;"

    async def ingest_file(*_a: Any, **_k: Any) -> Any:
        return _Moved()

    with pytest.raises(RuntimeError, match="mirror gone"):
        asyncio.run(
            heal(
                repo,
                _heal_cfg(),
                HEAD,
                ["src/a.cpp", "src/b.cpp"],
                embedder=_Emb(),
                ingest_file=ingest_file,
                show_file=show_file,
                round_files=1,
            )
        )
    assert repo.writes == ["name_table"], "an aborted heal records no finished repair"
    assert json.loads(repo.state["name_table"]["detail"])["files"] == 1


def test_a_heal_with_a_failed_file_records_the_names_but_no_finished_repair() -> None:
    """A file whose ingest failed may have retired a row before it stopped: the heal
    returns with the failure counted, moves the generation, and records no `repair_done`."""
    repo = _Generations()

    async def show_file(git_dir, sha, path, max_bytes=0):
        return b"int x;"

    async def ingest_file(*_a: Any, path: str = "", **_k: Any) -> Any:
        if path == "src/b.cpp":
            raise RuntimeError("failed after its first tombstone")
        return _Moved()

    res = asyncio.run(
        heal(
            repo,
            _heal_cfg(),
            HEAD,
            ["src/a.cpp", "src/b.cpp"],
            embedder=_Emb(),
            ingest_file=ingest_file,
            show_file=show_file,
        )
    )
    assert (res.files, res.errors) == (1, 1)
    assert repo.writes == ["name_table"]


def test_a_heal_that_raises_keeps_its_exception_when_the_state_write_fails() -> None:
    """A held model call ends the heal and the caller keeps its cursor by that
    exception; a failed `name_table` write does not replace it."""

    class _StateDown(_Repo):
        async def set_state(self, *_a: Any, **_k: Any) -> None:
            raise ConnectionError("down")

    async def show_file(git_dir, sha, path, max_bytes=0):
        return b"int x;"

    async def ingest_file(*_a: Any, **_k: Any) -> Any:
        raise LookupError("held")

    with (
        patch("server.code.app.index.reconcile.customer.HOLDS", LookupError),
        pytest.raises(LookupError, match="held"),
    ):
        asyncio.run(
            heal(
                _StateDown([]),
                _heal_cfg(),
                HEAD,
                ["src/a.cpp"],
                embedder=_Emb(),
                ingest_file=ingest_file,
                show_file=show_file,
            )
        )


def test_a_heal_that_wrote_nothing_leaves_the_generation() -> None:
    """Every path gone at head, or nothing to heal: no file was ingested, no row."""
    repo = _Generations()

    async def show_file(git_dir, sha, path, max_bytes=0):
        return None

    async def ingest_file(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("nothing to ingest")

    for paths in (["src/deleted.cpp"], []):
        res = asyncio.run(
            heal(
                repo,
                _heal_cfg(),
                HEAD,
                paths,
                embedder=_Emb(),
                ingest_file=ingest_file,
                show_file=show_file,
            )
        )
        assert res.files == 0
    assert repo.writes == [] and asyncio.run(repo.state_generation("o", "n")) == 0


class _RepoWithBlobs(_Repo):
    """A repo whose rows carry the blob sha: (path, indexed_commit, blob_sha)."""

    def __init__(self, rows3):
        super().__init__([(p, c) for p, c, _b in rows3])
        self.rows3 = rows3

    async def file_identities(self, org, ns):
        return self.rows3


def test_find_stale_paths_judges_blob_rows_by_one_ls_tree_and_the_rest_by_diffs():
    """A row that recorded its blob is stale iff head's blob
    differs and gone iff head lacks the path — no diff for it, no ceiling;
    a row with no recorded blob ('') still takes the diff walk. One ls-tree total."""
    rows3 = [
        ("src/same.cpp", "c1", "b-same"),
        ("src/changed.cpp", "c1", "b-old"),
        ("src/removed.cpp", "c1", "b-rm"),
        ("src/at_head_changed.cpp", HEAD, "b-old2"),  # at head by commit, blob says otherwise
        ("src/legacy.cpp", "c2", ""),  # no blob recorded: diff walk
        ("src/legacy_same.cpp", "c2", ""),
    ]
    tree = {
        "src/same.cpp": "b-same",
        "src/changed.cpp": "b-new",
        "src/at_head_changed.cpp": "b-new2",
        "src/legacy.cpp": "x",
        "src/legacy_same.cpp": "x",
        "src/new_unindexed.cpp": "y",
    }
    ls_calls: list[str] = []

    async def ls_tree_blobs(git_dir, sha):
        ls_calls.append(sha)
        return dict(tree)

    diff_calls: list[str] = []
    diff = _diff_factory(
        {"c2": {"src/legacy.cpp"}, "c1": {"src/changed.cpp", "src/same.cpp"}}, diff_calls
    )
    repo = _RepoWithBlobs(rows3)
    res = asyncio.run(
        find_stale_paths(repo, "/git", "o", "n", HEAD, diff_files=diff, ls_tree_blobs=ls_tree_blobs)
    )
    assert ls_calls == [HEAD], "one tree listing for every blob row"
    assert diff_calls == ["c2"], (
        "only the pre-960 rows' commit is diffed; c1 rows were judged by blob"
    )
    assert res.stale == ["src/at_head_changed.cpp", "src/changed.cpp", "src/legacy.cpp"]
    assert res.gone == ["src/removed.cpp"] and res.by_tree == 4
    assert res.paths_total == 6 and res.commits_distinct == 1 and not res.truncated


def test_find_stale_paths_falls_back_to_diffs_when_head_cannot_be_listed():
    rows3 = [("src/a.cpp", "c1", "b1"), ("src/b.cpp", "c1", "b2")]

    async def ls_tree_blobs(git_dir, sha):
        raise RuntimeError("bad object")

    calls: list[str] = []
    diff = _diff_factory({"c1": {"src/b.cpp"}}, calls)
    res = asyncio.run(
        find_stale_paths(
            _RepoWithBlobs(rows3),
            "/git",
            "o",
            "n",
            HEAD,
            diff_files=diff,
            ls_tree_blobs=ls_tree_blobs,
        )
    )
    assert calls == ["c1"] and res.stale == ["src/b.cpp"] and res.by_tree == 0 and res.gone == []


def test_the_result_records_whether_the_head_tree_was_read():
    rows3 = [("src/a.cpp", "c1", "b1")]

    async def broken(git_dir, sha):
        raise RuntimeError("bad object")

    async def listed(git_dir, sha):
        return {"src/a.cpp": "b1"}

    async def diff(git_dir, a, b):
        return []

    def run(ls_tree_blobs):
        return asyncio.run(
            find_stale_paths(
                _RepoWithBlobs(rows3),
                "/git",
                "o",
                "n",
                HEAD,
                diff_files=diff,
                ls_tree_blobs=ls_tree_blobs,
                in_scope=lambda p: True,
            )
        )

    assert run(broken).tree_ok is False
    assert run(listed).tree_ok is True


def test_file_row_records_the_blob_it_parsed():
    from server.code.app.index.ingest import _file_row
    from server.code.domain.git_blob import blob_sha

    src = b"int main() { return 0; }\n"
    row = _file_row(
        "o",
        "n",
        path="src/m.cpp",
        pf=None,
        source=src,
        commit_sha="c" * 40,
        chunk_count=0,
        error="",
    )
    assert row["blob_sha"] == blob_sha(src) and len(row["blob_sha"]) == 40


def test_missing_lists_in_scope_paths_at_head_the_index_has_no_row_for():
    """A widened prefix list or a file the walk never reached: every path at head
    inside the scope with no row is `missing`, with its blob; a path an earlier
    backfill found unindexable at the same blob stays out, and comes back when its
    bytes change."""
    rows3 = [("src/a.py", "c1", "b-a")]
    tree = {
        "src/a.py": "b-a",  # indexed
        "dev/new.py": "b-new",  # in scope, no row
        "Makefile": "b-mk",  # in scope, no row
        "vendor/x.py": "b-v",  # scope refuses it
        "img/logo.bin": "b-bin",  # refused before at this blob
        "tools/blob.dat": "b-dat2",  # refused before at an older blob
    }

    async def ls_tree_blobs(git_dir, sha):
        return dict(tree)

    res = asyncio.run(
        find_stale_paths(
            _RepoWithBlobs(rows3),
            "/git",
            "o",
            "n",
            HEAD,
            ls_tree_blobs=ls_tree_blobs,
            in_scope=lambda p: not p.startswith("vendor/"),
            unindexable={"img/logo.bin": "b-bin", "tools/blob.dat": "b-dat1"},
        )
    )
    assert res.missing == {"Makefile": "b-mk", "dev/new.py": "b-new", "tools/blob.dat": "b-dat2"}
    assert res.stale == [] and res.gone == []


def test_missing_is_measured_even_when_no_row_recorded_a_blob():
    async def ls_tree_blobs(git_dir, sha):
        return {"src/a.cpp": "b1", "src/new.cpp": "b2"}

    res = asyncio.run(
        find_stale_paths(
            _RepoWithBlobs([("src/a.cpp", HEAD, "")]),
            "/git",
            "o",
            "n",
            HEAD,
            ls_tree_blobs=ls_tree_blobs,
            in_scope=lambda p: True,
        )
    )
    assert res.missing == {"src/new.cpp": "b2"} and res.by_tree == 0


def test_without_a_scope_nothing_is_missing_and_head_is_not_listed_for_it():
    calls: list[str] = []

    async def ls_tree_blobs(git_dir, sha):
        calls.append(sha)
        return {"src/new.cpp": "b2"}

    res = asyncio.run(
        find_stale_paths(
            _RepoWithBlobs([("src/a.cpp", HEAD, "")]),
            "/git",
            "o",
            "n",
            HEAD,
            ls_tree_blobs=ls_tree_blobs,
        )
    )
    assert res.missing == {} and calls == []


def test_heal_names_the_paths_it_indexed_nothing_for():
    from types import SimpleNamespace

    class _Emb:
        model_name = "m"

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", ignore_file=""
        )

    async def show_file(git_dir, sha, path, max_bytes=0):
        return None if path == "gone.py" else b"x = 1\n"

    async def ingest_file(reads, org, ns, *, path, **kw):
        return SimpleNamespace(
            skipped=path == "blob.bin", chunks_new=0, chunks_moved=0, symbols_moved=0
        )

    out = asyncio.run(
        heal(
            _Repo([]),
            _Cfg(),
            HEAD,
            ["a.py", "blob.bin", "gone.py"],
            embedder=_Emb(),
            ingest_file=ingest_file,
            show_file=show_file,
            round_files=0,
        )
    )
    assert sorted(out.skipped_paths) == ["blob.bin", "gone.py"] and out.files == 2


def test_backfill_ingests_up_to_the_limit_and_returns_what_ingest_refused():
    from server.code.app.index.reconcile import HealResult, backfill_missing

    seen: list[list[str]] = []

    async def heal_fn(repo, cfg, head, paths, **kw):
        seen.append(list(paths))
        return HealResult(files=len(paths), attempted=len(paths), skipped_paths=["b.bin"])

    missing = {"a.py": "b1", "b.bin": "b2", "c.py": "b3"}
    healed, refused = asyncio.run(
        backfill_missing(None, None, HEAD, missing, limit=2, embedder=None, heal_fn=heal_fn)
    )
    assert seen == [["a.py", "b.bin"]] and refused == {"b.bin": "b2"}
    assert asyncio.run(
        backfill_missing(None, None, HEAD, missing, limit=0, embedder=None, heal_fn=heal_fn)
    ) == (None, {})


@pytest.mark.asyncio
async def test_reconcile_backfills_missing_paths_after_the_stale_heal_and_keeps_refusals(
    monkeypatch,
):
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_reconcile_heal_per_pass", 3)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    class _Found:
        stale = ["src/a.cpp"]
        stale_count, paths_total, commits_distinct, commits_checked = 1, 10, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = {"dev/x.py": "b1", "logo.bin": "b2", "later.py": "b3"}

    find_kw: dict[str, Any] = {}
    heals: list[list[str]] = []

    async def find(*a, **k):
        find_kw.update(k)
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        heals.append(list(paths))
        skipped = [p for p in paths if p.endswith(".bin")]
        return HealResult(files=len(paths), attempted=len(paths), skipped_paths=skipped)

    repo = _Repo([])
    repo.state["reconcile"] = {"value": "0", "detail": json.dumps({"unindexable": {"old": "b0"}})}
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    assert find_kw["unindexable"] == {"old": "b0"} and find_kw["in_scope"]("dev/x.py")
    assert heals == [["src/a.cpp"], ["dev/x.py", "logo.bin"]], "stale first, then the budget left"
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert detail["missing"] == 1 and detail["backfilled"] == 1
    assert detail["unindexable"] == {"old": "b0", "logo.bin": "b2"}


@pytest.mark.asyncio
async def test_a_reconcile_that_refuses_every_missing_path_counts_no_missing(monkeypatch):
    """A first index whose unruly files are all refused records no heal debt: each was
    taken on, answered, and kept in `unindexable`."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_reconcile_heal_per_pass", 5)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 10, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = {"logo.bin": "b1", "model.gguf": "b2"}

    async def find(*a, **k):
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        return HealResult(files=len(paths), attempted=len(paths), skipped_paths=list(paths))

    repo = _Repo([])
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert detail["missing"] == 0, "a refused file was answered, not left owed"
    assert detail["unindexable"] == {"logo.bin": "b1", "model.gguf": "b2"}
    assert detail["backfilled"] == 0


@pytest.mark.asyncio
async def test_the_missing_count_keeps_only_the_paths_the_backfill_did_not_take_on(monkeypatch):
    """The backfill tries `paths[:limit]`; the count is what that left untried, not the
    whole missing population."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_reconcile_heal_per_pass", 2)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 10, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = {"a.py": "b1", "b.py": "b2", "c.py": "b3", "d.py": "b4"}

    taken: list[list[str]] = []

    async def find(*a, **k):
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        taken.append(list(paths))
        return HealResult(files=len(paths), attempted=len(paths))

    repo = _Repo([])
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert taken == [["a.py", "b.py"]], "the budget, not the whole missing set"
    assert detail["missing"] == 2, "the four found less the two the pass took on"
    assert detail["unindexable"] == {}


@pytest.mark.asyncio
async def test_a_full_refusal_cache_still_counts_the_path_it_dropped(monkeypatch):
    """The refusal cache keeps 2,000 paths. A pass that refuses 2,001 answers only
    the ones it can still record; the dropped path is missing to the next measure of
    the same commit, so it stays in the count."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_reconcile_heal_per_pass", 2001)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 2001, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = {f"asset{i:04d}.bin": f"b{i:04d}" for i in range(2001)}

    dropped = next(iter(_Found.missing))

    async def find(*a, **k):
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        return HealResult(files=len(paths), attempted=len(paths), skipped_paths=list(paths))

    repo = _Repo([])
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert len(detail["unindexable"]) == 2000, "the cache is full: the oldest refusal is dropped"
    assert dropped not in detail["unindexable"]
    assert detail["missing"] == 1, "the dropped path needs another pass"
    assert detail["backfilled"] == 0


@pytest.mark.asyncio
async def test_the_count_does_not_subtract_a_path_that_was_never_ingested(monkeypatch):
    """`skipped_paths` holds both files the ingest refused (counted in `files`)
    and paths whose source could not be read (not counted). Only the former is a
    refused entry the cache records; subtracting both over-counts what is owed."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_reconcile_heal_per_pass", 10)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 3, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = {"a.bin": "b1", "b.bin": "b2", "c.bin": "b3"}

    async def find(*a, **k):
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        return HealResult(
            files=2,
            attempted=3,
            skipped_paths=["b.bin", "c.bin"],
            no_source=1,
            no_source_paths=["c.bin"],
        )

    repo = _Repo([])
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert detail["missing"] == 1, "git lists c.bin and its blob read answered missing: owed"
    assert detail["blob_missing"] == 1
    assert set(detail["unindexable"]) == {"b.bin"}, "an unreadable blob is not a refusal"
    assert detail["backfilled"] == 1, "the no-source path was never in `files`"


@pytest.mark.asyncio
async def test_a_full_cache_evicts_an_old_refusal_and_owes_it(monkeypatch):
    """The prior cache is already full. The scan excludes its 2,000 cached paths, the
    backfill retains the one new refusal and evicts the oldest entry; the next scan
    of the same tree finds that evicted path, so the count owes it."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    prior = {f"old{i:04d}.bin": f"b{i:04d}" for i in range(2000)}
    evicted, added = "old0000.bin", "new.bin"
    tree = {**prior, added: "bnew"}

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 2001, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = {added: "bnew"}

    _Found.tree = tree
    _Found.in_scope = staticmethod(lambda _p: True)

    async def find(*a, **k):
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        return HealResult(files=len(paths), attempted=len(paths), skipped_paths=list(paths))

    repo = _Repo([])
    repo.state["reconcile"] = {
        "value": "0",
        "detail": json.dumps({"unindexable": prior}),
    }
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert len(detail["unindexable"]) == 2000, "the cache is full, oldest entry dropped"
    assert evicted not in detail["unindexable"] and added in detail["unindexable"]
    assert detail["missing"] == 1, "the evicted path is missing to the next scan"
    assert detail["backfilled"] == 0


@pytest.mark.asyncio
async def test_an_evicted_prior_path_with_a_row_is_not_owed(monkeypatch):
    """A prior-cache refusal whose path later gained a row at the same blob is not
    missing to the next measure, even when the 2,000-path cap evicts it. Counting
    every eviction would report work the next reconcile will not find."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    prior = {f"old{i:04d}.bin": f"b{i:04d}" for i in range(2000)}
    evicted, added = "old0000.bin", "new.bin"
    tree = {**prior, added: "bnew"}

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 2001, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = {added: "bnew"}

    _Found.tree = tree
    _Found.in_scope = staticmethod(lambda _p: True)
    _Found.indexed = {evicted}

    async def find(*a, **k):
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        return HealResult(files=len(paths), attempted=len(paths), skipped_paths=list(paths))

    repo = _Repo([])
    repo.state["reconcile"] = {
        "value": "0",
        "detail": json.dumps({"unindexable": prior}),
    }
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert evicted not in detail["unindexable"] and added in detail["unindexable"]
    assert detail["missing"] == 0, "the evicted path has a row, so the next measure finds nothing"


@pytest.mark.asyncio
async def test_evictions_that_are_gone_or_out_of_scope_are_not_owed(monkeypatch):
    """A full cache evicts three entries; only the one still at head and in scope is
    missing to the next scan. Counting every eviction would overstate the debt."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    evicted = ("e0.bin", "e1.bin", "e2.bin")
    prior = {p: f"b{i}" for i, p in enumerate(evicted)}
    prior.update({f"old{i:04d}.bin": f"o{i:04d}" for i in range(1997)})
    added = ("n0.bin", "n1.bin", "n2.bin")
    new = {p: f"n{i}" for i, p in enumerate(added)}
    tree = {p: b for p, b in prior.items() if p != "e1.bin"}
    tree.update(new)

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 2003, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = new

    _Found.tree = tree
    _Found.in_scope = staticmethod(lambda p: p != "e2.bin")

    async def find(*a, **k):
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        return HealResult(files=len(paths), attempted=len(paths), skipped_paths=list(paths))

    repo = _Repo([])
    repo.state["reconcile"] = {
        "value": "0",
        "detail": json.dumps({"unindexable": prior}),
    }
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert len(detail["unindexable"]) == 2000
    assert all(p not in detail["unindexable"] for p in evicted)
    assert detail["missing"] == 1, "gone and out-of-scope evictions are not owed"
    assert detail["backfilled"] == 0


@pytest.mark.asyncio
async def test_cancelled_peers_stay_owed_and_do_not_look_indexed(monkeypatch):
    """`attempted` advances before the round is gathered; peers a cancellation
    dropped were never in `files`, `errors` or `skipped_paths`, so they stay owed."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 4, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = {"a.py": "b1", "b.bin": "b2", "c.py": "b3", "d.py": "b4"}

    _Found.tree = {}
    _Found.in_scope = staticmethod(lambda _p: True)

    async def find(*a, **k):
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        assert list(paths) == list(_Found.missing)
        return HealResult(files=2, attempted=4, skipped_paths=["b.bin"])

    repo = _Repo([])
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert detail["missing"] == 2, "the two cancelled peers are still owed"
    assert detail["backfilled"] == 1, "only one file was indexed"
    assert detail["unindexable"] == {"b.bin": "b2"}


def test_the_cli_heal_re_resolves_the_dependents_of_what_it_healed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`loom code reconcile --heal` leaves its files no longer stale, so no later
    reconcile rebuilds what they changed in the name table: the CLI records the files
    before it heals them and runs the dependents step from the rows against that
    record, then clears it. The clear is its last state write, after the step's own
    writes, so a reader keyed on the newest state row sees them."""
    import argparse
    import types
    from unittest.mock import AsyncMock

    from server.cli import code_maintenance
    from server.code.app.index import dependents, gitrepo, reconcile
    from server.code.store import index as code_index
    from server.core import ch as ch_mod
    from server.embedding import embedder as embedder_mod

    head = "h" * 40
    cfg = types.SimpleNamespace(org="o", namespace="n", git_dir="/g", git_branch="main")
    stats = [types.SimpleNamespace(path="src/a.py")]
    healed = types.SimpleNamespace(
        files=1, chunks_new=0, chunks_moved=0, symbols_moved=0, errors=0, file_stats=stats
    )
    seen: dict[str, Any] = {}

    async def find(*_a: Any, **_k: Any) -> Any:
        return reconcile.ReconcileResult(head=head, stale=["src/a.py"])

    async def do_heal(_repo: Any, _cfg: Any, _head: str, paths: list[str], **_k: Any) -> Any:
        assert paths == ["src/a.py"]
        events.append("heal")
        return healed

    async def resolve(_repo: Any, cfg_: Any, head_: str, stats_: Any, **kw: Any) -> Any:
        seen.update(cfg=cfg_, head=head_, stats=stats_)
        events.append("step")
        kw["result"].closure_resolved += 1
        return dependents.DependentsResult(candidates=2, reingested=2)

    monkeypatch.setattr(code_maintenance, "_repo_cfg", lambda _a: cfg)
    monkeypatch.setattr(code_maintenance, "connect_declared", AsyncMock())
    monkeypatch.setattr(ch_mod, "get_client", lambda: object())
    repo = _Repo([])
    events: list[str] = []
    write = repo.set_state

    async def logged(org: str, ns: str, key: str, value: str, detail: str = "") -> None:
        events.append(key)
        await write(org, ns, key, value, detail)

    monkeypatch.setattr(repo, "set_state", logged)
    monkeypatch.setattr(repo, "rewrite_state", logged)
    monkeypatch.setattr(code_index, "CodeRepo", lambda: repo)
    monkeypatch.setattr(gitrepo, "head_sha", AsyncMock(return_value=head))
    monkeypatch.setattr(reconcile, "find_stale_paths", find)
    monkeypatch.setattr(reconcile, "heal", do_heal)
    monkeypatch.setattr(reconcile, "resolve_heal_dependents", resolve, raising=False)
    monkeypatch.setattr(
        embedder_mod, "get_embedder", lambda: types.SimpleNamespace(model_name="m-real")
    )
    args = argparse.Namespace(heal=True, no_fetch=True, max_commits=10, show=0, limit=0)

    assert asyncio.run(code_maintenance._reconcile(args)) == 0
    assert (seen["cfg"], seen["head"]) == (cfg, head)
    assert [s.path for s in seen["stats"]] == ["src/a.py"], "the healed path, from the record"
    assert json.loads(repo.state[dependents.OWED_KEY]["detail"])["paths"] == {}
    assert events == ["dependents_owed", "heal", "step", "dependents_owed"], (
        "recorded before the heal, cleared after the step"
    )


@pytest.mark.parametrize("failure", ["partial", "outright", "settle"])
def test_a_cli_heal_whose_step_queues_failed_paths_heals_its_next_batch(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """A dependents step that ran but failed on some of its paths queued them and
    cleared the batch's record, so `loom code reconcile --heal` goes on to its next
    batch; it still exits 1. Only a step that failed outright, or failed to clear its
    record, stops the run, its record kept for the next, and exits 1 too."""
    import argparse
    import types
    from unittest.mock import AsyncMock

    from server.cli import code_maintenance
    from server.code.app.index import dependents, gitrepo, reconcile
    from server.code.store import index as code_index
    from server.core import ch as ch_mod
    from server.embedding import embedder as embedder_mod
    from server.settings import settings

    head = "h" * 40
    cfg = types.SimpleNamespace(org="o", namespace="n", git_dir="/g", git_branch="main")
    heals: list[list[str]] = []

    async def find(*_a: Any, **_k: Any) -> Any:
        return reconcile.ReconcileResult(head=head, stale=["src/a.py", "src/b.py"])

    async def do_heal(_repo: Any, _cfg: Any, _head: str, paths: list[str], **_k: Any) -> Any:
        heals.append(list(paths))
        return types.SimpleNamespace(
            files=len(paths), chunks_new=0, chunks_moved=0, symbols_moved=0, errors=0
        )

    async def resolve(_repo: Any, _cfg: Any, _head: str, _stats: Any, **kw: Any) -> Any:
        if failure == "outright":
            kw["result"].errors.append(f"{head[:12]} dependents: RuntimeError")
            raise RuntimeError("ch down")
        if failure == "settle":
            return dependents.DependentsResult(candidates=2, reingested=2)
        kw["result"].errors.append(f"{head[:12]} dependents: 1 path(s) failed")
        return dependents.DependentsResult(candidates=2, reingested=1, queued=1)

    monkeypatch.setattr(settings, "code_reconcile_heal_per_pass", 1)
    monkeypatch.setattr(code_maintenance, "_repo_cfg", lambda _a: cfg)
    monkeypatch.setattr(code_maintenance, "connect_declared", AsyncMock())
    monkeypatch.setattr(ch_mod, "get_client", lambda: object())
    repo = _Repo([])
    monkeypatch.setattr(code_index, "CodeRepo", lambda: repo)
    monkeypatch.setattr(gitrepo, "head_sha", AsyncMock(return_value=head))
    monkeypatch.setattr(reconcile, "find_stale_paths", find)
    monkeypatch.setattr(reconcile, "heal", do_heal)
    monkeypatch.setattr(reconcile, "resolve_heal_dependents", resolve, raising=False)
    monkeypatch.setattr(
        embedder_mod, "get_embedder", lambda: types.SimpleNamespace(model_name="m-real")
    )

    async def no_settle(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("ch down")

    if failure == "settle":
        monkeypatch.setattr(dependents, "settle_owed", no_settle)
    args = argparse.Namespace(heal=True, no_fetch=True, max_commits=10, show=0, limit=0)

    assert asyncio.run(code_maintenance._reconcile(args)) == 1, "the failure is reported"
    if failure != "partial":
        assert heals == [["src/a.py"]], "the run stops at the failed step"
        assert list(json.loads(repo.state[dependents.OWED_KEY]["detail"])["paths"]) == [
            "src/a.py"
        ], "its record stays"
    else:
        assert heals == [["src/a.py"], ["src/b.py"]], "the second batch is healed"
        assert json.loads(repo.state[dependents.OWED_KEY]["detail"])["paths"] == {}


@pytest.mark.asyncio
async def test_an_empty_prior_cache_costs_no_second_scope_scan(monkeypatch):
    """The prior refusal cache bounds the second path-scope scan. A head tree of
    100,000 unindexed paths and an empty cache calls the denylist-backed scope
    predicate for no path again: nothing was evicted, so nothing is owed."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    scope_calls: list[str] = []
    tree = {f"asset{i:06d}.bin": f"b{i:06d}" for i in range(100_000)}

    def in_scope(path: str) -> bool:
        scope_calls.append(path)
        return True

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 100_000, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing: dict[str, str] = {}

    _Found.tree = tree
    _Found.in_scope = staticmethod(in_scope)

    async def find(*a, **k):
        return _Found()

    repo = _Repo([])
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert scope_calls == [], "an empty cache owes no eviction and no second scope scan"
    assert detail["missing"] == 0
    assert detail["unindexable"] == {}


@pytest.mark.asyncio
async def test_a_full_cache_checks_scope_only_for_the_evicted_entry(monkeypatch):
    """A full refusal cache bounds the second scan to its own entries. With a
    100,001-path head tree, only the entry the cap evicted is looked up in the tree
    and checked against the denylist-backed scope predicate; the count owes it."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.reconcile import HealResult
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    def _Cfg(*_a: Any, **_k: Any) -> Any:
        return repo_config(
            org="o", namespace="n", git_dir="/git", embed_reuse_from="", path_prefixes=("",)
        )

    prior = {f"old{i:04d}.bin": f"b{i:04d}" for i in range(2000)}
    evicted, added = "old0000.bin", "new.bin"
    tree = {**prior, added: "bnew"}
    tree.update({f"asset{i:06d}.bin": f"c{i:06d}" for i in range(98_000)})
    scope_calls: list[str] = []

    def in_scope(path: str) -> bool:
        scope_calls.append(path)
        return True

    class _Found:
        stale: list[str] = []
        stale_count, paths_total, commits_distinct, commits_checked = 0, 100_001, 1, 1
        commits_failed, truncated, took_ms = 0, False, 1
        missing = {added: "bnew"}

    _Found.tree = tree
    _Found.in_scope = staticmethod(in_scope)

    async def find(*a, **k):
        return _Found()

    async def do_heal(repo, cfg, head, paths, **k):
        return HealResult(files=len(paths), attempted=len(paths), skipped_paths=list(paths))

    repo = _Repo([])
    repo.state["reconcile"] = {
        "value": "0",
        "detail": json.dumps({"unindexable": prior}),
    }
    with (
        patch("server.code.app.index.reconcile.find_stale_paths", new=find),
        patch("server.code.app.index.reconcile.heal", new=do_heal),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, _Cfg(), HEAD, ingest_budget.CodeIngestResult())
    detail = json.loads(repo.state["reconcile"]["detail"])
    assert scope_calls == [evicted], "only the evicted prior entry reaches the scope predicate"
    assert detail["missing"] == 1, "the evicted path is missing to the next scan"
    assert len(detail["unindexable"]) == 2000
    assert evicted not in detail["unindexable"] and added in detail["unindexable"]


def test_a_heal_names_the_paths_it_reached_in_its_finished_repair() -> None:
    """A heal that stops at its budget attests only to what the reached round wrote."""
    import time

    repo = _Generations()

    async def show_file(git_dir, sha, path, max_bytes=0):
        return b"int x;"

    async def ingest_file(reads, org, ns, *, path, **_kw):
        await reads.insert_rows(
            "code_files",
            [{"org": org, "namespace": ns, "path": path, "version": 1, "tombstoned_at": True}],
        )
        await asyncio.sleep(0.1)
        return _Moved()

    res = asyncio.run(
        heal(
            repo,
            _heal_cfg(),
            HEAD,
            ["src/a.cpp", "src/b.cpp", "src/c.cpp"],
            embedder=_Emb(),
            ingest_file=ingest_file,
            show_file=show_file,
            round_files=1,
            stop_after=time.monotonic() + 0.05,
        )
    )
    assert res.partial and res.attempted == 1
    assert {row.path for row in repo.repair_done} == {"src/a.cpp"}


def test_an_indexed_path_the_entry_rules_refuse_is_gone_not_stale():
    """A row says what was indexed, not what the entry's rules now take. When the scope
    refuses an indexed path — a prefix list edited, an ignore file narrowed — the path is
    judged gone, so the reconcile tombstones it instead of healing it; the head tree alone
    never says so, because the path is still there at the blob the row recorded. A caller
    that reads no rules cannot judge it at all."""
    rows3 = [("src/a.py", HEAD, "b-a"), ("vendor/x.py", HEAD, "b-v")]

    async def ls_tree_blobs(git_dir, sha):
        return {"src/a.py": "b-a", "vendor/x.py": "b-v"}

    res = asyncio.run(
        find_stale_paths(
            _RepoWithBlobs(rows3),
            "/git",
            "o",
            "n",
            HEAD,
            ls_tree_blobs=ls_tree_blobs,
            in_scope=lambda p: not p.startswith("vendor/"),
        )
    )
    assert res.dropped == ["vendor/x.py"]
    assert res.gone == ["vendor/x.py"], "reported with the paths head no longer has"
    assert res.stale == [] and res.missing == {}, "nothing to heal, nothing to backfill"

    unscoped = asyncio.run(
        find_stale_paths(_RepoWithBlobs(rows3), "/git", "o", "n", HEAD, ls_tree_blobs=ls_tree_blobs)
    )
    assert unscoped.dropped == [] and unscoped.gone == [], "no rules read, no judgement"


@pytest.mark.asyncio
async def test_a_branch_added_while_an_older_worker_serves_settles_no_path_its_rules_exclude(
    monkeypatch,
):
    """Both builds serve. This one adds a branch that inherits the source entry's
    `.indexignore`; a worker of the older build picks the branch up first and bootstraps
    it under `.loomignore`, the only profile it has, so `excluded.py` is indexed at head's
    blob. Nothing is stale by blob and nothing is gone by the tree, so the rules have to
    say it: the reconcile reports the row dropped and gone, and the pass tombstones it —
    the path never settles as a row of the branch."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.code.app.index.ingest_pass import _scope_of
    from server.code.app.index.repo_registry import indexing_columns, row_to_config
    from server.code.app.repo_admin import inherited_rules
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(settings, "code_reconcile_interval_seconds", 0)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)

    src = repo_config(org="o", namespace="main", path_prefixes=("",), ignore_file=".indexignore")
    rules = inherited_rules(src)
    row = {
        "org": "o",
        "namespace": "pr-1",
        "repo": "Org/Repo",
        "git_remote": "",
        "git_branch": "b",
        "row_kind": "page",
        "base_namespace": "main",
        "classification": "standard",
        "join_policy": "open",
        "path_prefixes": rules["path_prefixes"],
        "exclude": rules["exclude"],
        "exclude_generated": rules["exclude_generated"],
        "scip_producer": rules["scip_producer"],
        **indexing_columns(src),
    }
    cfg = row_to_config(row)
    assert cfg.ignore_file == ".indexignore", "the row carries the rules this build wrote"
    # The columns an older build's SELECT returns: none of them say how the entry indexes.
    old_row = {k: v for k, v in row.items() if k not in indexing_columns(src)}
    old = row_to_config(old_row)
    assert old.ignore_file == ".loomignore", "the older reader has only the default profile"

    async def show_file(git_dir, sha, path, **_kwargs):
        return {".indexignore": b"excluded.py\n"}.get(path, b"")

    with patch("server.code.app.index.gitrepo.show_file", new=show_file):
        old_scope, new_scope = await _scope_of(old, HEAD), await _scope_of(cfg, HEAD)
    assert old_scope("excluded.py"), "the older profile lets the path through"
    assert not new_scope("excluded.py"), "the stored rules refuse it"

    tree = {"excluded.py": "b-ex", "kept.py": "b-k"}

    async def ls_tree_blobs(git_dir, sha):
        return dict(tree)

    tombstoned: list[str] = []

    async def capture(_repo, _cfg, _head, paths):
        tombstoned.extend(paths)
        return []

    repo = _RepoWithBlobs([(p, HEAD, b) for p, b in tree.items()])
    with (
        patch("server.code.app.index.gitrepo.show_file", new=show_file),
        patch("server.code.app.index.gitrepo.ls_tree_blobs", new=ls_tree_blobs),
        patch("server.code.app.index.ingest_pass._tombstone_gone", new=capture),
        patch(
            "server.embedding.embedder.get_embedder",
            new=lambda: type("E", (), {"model_name": "m"})(),
        ),
    ):
        await w._maybe_reconcile(repo, cfg, HEAD, ingest_budget.CodeIngestResult())

    detail = json.loads(repo.state["reconcile"]["detail"])
    assert tombstoned == ["excluded.py"], "retired, never healed at head"
    assert detail["dropped"] == 1 and detail["gone"] == 1
    assert detail["stale"] == 0 and detail["healed"] == 0, "the old worker's row is not kept"


class _Pass(_RepoWithBlobs):
    """The rows one ingest pass reads, and the paths it tombstones."""

    def __init__(self, rows3):
        super().__init__(rows3)
        self.tombstoned: list[str] = []

    async def live_paths_page(self, org, ns, after, limit):
        return sorted(r[0] for r in self.rows3 if r[0] > after)[:limit]

    async def get_state(self, org, ns, key):
        return ""

    async def retire(self, _repo, _cfg, _head, paths):
        self.tombstoned.extend(paths)
        self.rows3 = [r for r in self.rows3 if r[0] not in paths]
        return list(paths)  # one entry a path it tombstoned, as `_tombstone_gone` returns


async def _one_pass(monkeypatch, repo, cfg, files):
    """`_steady_state`, the walk an ingest pass owes the entry, over a head that holds
    each indexed path at the blob its row records."""
    from server.code.app.index import ingest_pass as w
    from server.code.app.index import pass_budget as ingest_budget
    from server.settings import settings

    monkeypatch.setattr(settings, "code_extractor_rechunk_enabled", False)
    monkeypatch.setattr(settings, "code_ingest_dependents_enabled", False)
    monkeypatch.setattr(settings, "code_closure_repair_enabled", False)
    tree = {p: b for p, _c, b in repo.rows3}

    async def show_file(git_dir, sha, path, **_kwargs):
        return files.get(path, b"")

    async def ls_tree_blobs(git_dir, sha):
        return dict(tree)

    async def no_backfill(*_a, **_k):
        return None, {}, {}

    result = ingest_budget.CodeIngestResult()
    with (
        patch("server.code.app.index.gitrepo.show_file", new=show_file),
        patch("server.code.app.index.gitrepo.ls_tree_blobs", new=ls_tree_blobs),
        patch("server.code.app.index.ingest_pass._tombstone_gone", new=repo.retire),
        patch("server.code.app.index.ingest_pass._backfill_missing", new=no_backfill),
    ):
        await w._steady_state(repo, cfg, HEAD, result)
    assert result.errors == []


@pytest.mark.asyncio
async def test_a_pass_retires_a_path_the_rules_refuse_with_reconciliation_disabled(monkeypatch):
    """An older worker indexed `excluded.py` under `.loomignore`, at head's blob. The
    branch's `.indexignore` refuses it, and with reconciliation off the pass still
    retires the row, without writing the reconcile's state."""
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", False)
    cfg = repo_config(org="o", namespace="pr-1", path_prefixes=("",), ignore_file=".indexignore")
    repo = _Pass([("excluded.py", HEAD, "b-ex"), ("kept.py", HEAD, "b-k")])

    await _one_pass(monkeypatch, repo, cfg, {".indexignore": b"excluded.py\n"})

    assert repo.tombstoned == ["excluded.py"]
    assert [r[0] for r in repo.rows3] == ["kept.py"]
    assert "reconcile" not in repo.state


@pytest.mark.parametrize("reconcile_enabled", [False, True])
@pytest.mark.asyncio
async def test_a_pass_keeps_a_generated_file_indexed_for_its_declarations(
    monkeypatch, reconcile_enabled
):
    """The built-in rules refuse a `.generated.` file's text, and ingest still writes its
    declarations, so neither the pass nor its reconcile may take the row for gone."""
    from server.settings import settings

    monkeypatch.setattr(settings, "code_reconcile_enabled", reconcile_enabled)
    monkeypatch.setattr(settings, "code_reconcile_interval_seconds", 0)
    monkeypatch.setattr(settings, "code_ingest_denylist_builtin", True)
    cfg = repo_config(org="o", namespace="n", path_prefixes=("",))
    repo = _Pass([("src/api.generated.ts", HEAD, "b-g"), ("vendor/x.py", HEAD, "b-v")])

    await _one_pass(monkeypatch, repo, cfg, {})

    assert repo.tombstoned == ["vendor/x.py"]
    assert [r[0] for r in repo.rows3] == ["src/api.generated.ts"]
    if reconcile_enabled:
        detail = json.loads(repo.state["reconcile"]["detail"])
        assert detail["dropped"] == 0 and detail["gone"] == 0


@pytest.mark.parametrize("unwritten", [False, True])
def test_a_heal_attests_only_to_the_tombstones_it_flushed(unwritten):
    repo = _Repo([])

    async def show_file(_git_dir, _sha, path, max_bytes=0):
        return None if path == "unread.py" else b"x = 1\n"

    async def ingest_file(reads, org, ns, *, path, **_kw):
        await reads.insert_rows(
            "code_files",
            [{"org": org, "namespace": ns, "path": path, "version": 7, "tombstoned_at": True}],
        )
        if unwritten:
            reads.unwritten["code_symbols"] = 1
        return _Moved()

    out = asyncio.run(
        heal(
            repo,
            _heal_cfg(),
            HEAD,
            ["a.py", "unread.py"],
            embedder=_Emb(),
            ingest_file=ingest_file,
            show_file=show_file,
            round_files=0,
        )
    )
    assert out.no_source_paths == ["unread.py"]
    assert out.errors == int(unwritten)
    expected = set() if unwritten else {RetiredRow("a.py", "code_files", "", "", "", 7)}
    assert repo.repair_done == expected
