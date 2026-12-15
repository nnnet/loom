"""code.branch.diff over a real git repository indexed into three namespaces (a trunk and
two branches), against a live ClickHouse: the files, the definitions and the overlaps the
op reads from the two namespaces' `code_files` and `code_symbols` rows.

Skips without LOOM_CH_HOST (house rule).
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest

from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

ORG = unique_org("branchdiff")

_LIB = """def keep():
    return 1


def grow():
    return 2


def gone():
    return 3


def retype(a):
    return a
"""
_LIB_FEATURE = """def keep():
    return 11


def grow():
    first = 2
    second = first + 1
    third = second + 1
    return third


def retype(a, b):
    return a


def fresh():
    return 4
"""
_LIB_OTHER = """def keep():
    return 12


def grow():
    value = 2
    for step in range(3):
        value += step
    return value


def gone():
    return 3


def retype(a):
    return a
"""
_OLD = "def legacy():\n    return 9\n"
_SAME = "def same():\n    return 0\n"
_NEW = "def brand_new():\n    return 5\n"
_ELSEWHERE = "def elsewhere():\n    return 6\n"

_STORE = """export interface Store {
  get(key: string): string;
  put(key: string): void;
  size(): number;
}
"""
_STORE_PUT = _STORE.replace("put(key: string)", "put(key: string, value: string)")
_STORE_SIZE = _STORE.replace("size()", "size(unit: string)")


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=root, check=True, capture_output=True, text=True
    ).stdout.strip()


def _commit(root: Path, files: dict[str, str | None]) -> str:
    for path, text in files.items():
        if text is None:
            _git(root, "rm", "-q", path)
            continue
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(text)
        _git(root, "add", path)
    _git(root, "commit", "-q", "-m", "change")
    return _git(root, "rev-parse", "HEAD")


async def _backfill(monkeypatch: Any, cfg: Any, commit: str) -> int:
    from server.cli import code_backfill

    async def _nothing(*_a: object, **_k: object) -> None:
        return None

    monkeypatch.setattr(code_backfill, "_repo_cfg", lambda _args: cfg)
    monkeypatch.setattr(code_backfill, "connect_code_plane", _nothing)
    monkeypatch.setattr(code_backfill, "_record_manual_pass", _nothing)
    args = argparse.Namespace(
        org=cfg.org,
        namespace=cfg.namespace,
        phase="index",
        embed=False,
        commit=commit,
        no_fetch=True,
        paths_file="",
        limit=0,
        concurrency=2,
        workers=1,
        edges_second_pass=False,
        no_edges_second_pass=False,
        dialect_folder_pass=False,
        embedding_model_suffix="",
    )
    return await code_backfill._backfill(args)


async def _index_branches(
    monkeypatch: Any, root: Path, repo: str, commits: dict[str, str]
) -> dict[str, str]:
    """One namespace per branch of the repository at `root`, each indexed at its commit."""
    from server.code.domain.index import repos as repos_mod
    from server.code.domain.index.repos import RepoConfig

    tag = os.urandom(3).hex()
    ns = {b: f"code-bd-{repo}-{b[:4]}-{tag}" for b in commits}
    entries = [
        RepoConfig(
            org=ORG,
            namespace=ns[b],
            repo=f"acme/{repo}",
            git_dir=str(root / ".git"),
            git_remote=f"https://github.com/acme/{repo}.git",
            git_branch=b,
            path_prefixes=("",),
            github_token="",
        )
        for b in ns
    ]
    monkeypatch.setattr(repos_mod, "configured_repos", lambda: entries)
    for cfg in entries:
        assert await _backfill(monkeypatch, cfg, commits[cfg.git_branch]) == 0
    return ns


def _all_readable(monkeypatch: Any) -> None:
    from server.auth import authz

    async def readable(
        org: str, namespace: str, role: object, *, hides_answer: bool = True
    ) -> bool:
        return True

    monkeypatch.setattr(authz, "row_in_scope", readable)


def _name(qualified: str) -> str:
    return re.split(r"[.:#/]+", qualified)[-1]


async def test_two_branches_of_one_repository_compared_tip_to_tip(
    ch_client, tmp_path, monkeypatch
) -> None:
    from server.auth import authz
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.domain.index import repos as repos_mod
    from server.code.domain.index.repos import RepoConfig
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client
    from server.core.errors import AuthInsufficientError

    await get_client().connect()
    root = tmp_path / "widgets"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "it@example.com")
    _git(root, "config", "user.name", "it")
    trunk_commit = _commit(root, {"src/lib.py": _LIB, "src/old.py": _OLD, "src/same.py": _SAME})
    _git(root, "checkout", "-q", "-b", "feature")
    feature_commit = _commit(
        root, {"src/lib.py": _LIB_FEATURE, "src/old.py": None, "src/new.py": _NEW}
    )
    _git(root, "checkout", "-q", "main")
    _git(root, "checkout", "-q", "-b", "other")
    other_commit = _commit(root, {"src/lib.py": _LIB_OTHER, "src/elsewhere.py": _ELSEWHERE})

    tag = os.urandom(3).hex()
    ns = {
        "main": f"code-bd-main-{tag}",
        "feature": f"code-bd-feat-{tag}",
        "other": f"code-bd-oth-{tag}",
    }
    commits = {"main": trunk_commit, "feature": feature_commit, "other": other_commit}

    def entry(branch: str) -> RepoConfig:
        return RepoConfig(
            org=ORG,
            namespace=ns[branch],
            repo="acme/widgets",
            git_dir=str(root / ".git"),
            git_remote="https://github.com/acme/widgets.git",
            git_branch=branch,
            path_prefixes=("",),
            github_token="",
        )

    entries = [entry(b) for b in ns]
    monkeypatch.setattr(repos_mod, "configured_repos", lambda: entries)
    for branch, cfg in zip(ns, entries, strict=True):
        assert await _backfill(monkeypatch, cfg, commits[branch]) == 0
    repo = CodeRepo()
    for branch in ns:
        assert await repo.get_state(ORG, ns[branch], "git_head") == commits[branch]

    out = await handle_code_branch_diff(
        CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"], overlaps=True)
    )
    assert out.head.git_head == feature_commit and out.base.git_head == trunk_commit
    assert out.head.git_branch == "feature" and out.base.git_branch == "main"
    assert "tip to tip" in out.compares and out.heads_stable
    # both branches fork at the trunk's commit; `feature` is one commit ahead
    assert (out.divergence.state, out.divergence.merge_base) == ("known", trunk_commit)
    assert (out.divergence.ahead, out.divergence.behind) == (1, 0)
    assert out.files_added == ["src/new.py"]
    assert out.files_removed == ["src/old.py"]
    assert out.files_changed == ["src/lib.py"]
    got = {(d.path, _name(d.qualified_name)): d for d in out.definitions}
    assert {k: d.change for k, d in got.items()} == {
        ("src/lib.py", "keep"): "changed",
        ("src/lib.py", "grow"): "changed",
        ("src/lib.py", "retype"): "changed",
        ("src/lib.py", "gone"): "removed",
        ("src/lib.py", "fresh"): "added",
        ("src/new.py", "brand_new"): "added",
        ("src/old.py", "legacy"): "removed",
    }
    # `keep` keeps its span and signature; one line inside it differs
    assert got[("src/lib.py", "keep")].reasons == ["body"]
    assert got[("src/lib.py", "grow")].reasons == ["size", "body"]
    assert got[("src/lib.py", "retype")].reasons == ["signature", "body"]
    assert got[("src/lib.py", "grow")].base_end_line < got[("src/lib.py", "grow")].end_line
    assert out.definitions_moved == 0
    # the other branch also patches `keep` in place and changes `grow`, plus a file
    # `feature` does not touch; it shares those two definitions with `feature`
    [overlap] = out.overlaps
    assert overlap.namespace == ns["other"] and overlap.git_head == other_commit
    assert [(d["path"], _name(d["qualified_name"])) for d in overlap.definitions] == [
        ("src/lib.py", "keep"),
        ("src/lib.py", "grow"),
    ]
    assert all(d["change"] == d["change_there"] == "changed" for d in overlap.definitions)

    # the reverse direction swaps added and removed
    back = await handle_code_branch_diff(
        CodeBranchDiffInput(org=ORG, namespace=ns["main"], against=ns["feature"])
    )
    assert back.files_added == ["src/old.py"] and back.files_removed == ["src/new.py"]

    # a prefix narrows both reads
    narrowed = await handle_code_branch_diff(
        CodeBranchDiffInput(
            org=ORG, namespace=ns["feature"], against=ns["main"], path_prefix="src/n"
        )
    )
    assert narrowed.files_added == ["src/new.py"] and narrowed.files_changed == []
    assert [_name(d.qualified_name) for d in narrowed.definitions] == ["brand_new"]

    # limits cut each list and say so
    cut = await handle_code_branch_diff(
        CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"], limit=2)
    )
    assert cut.truncated and len(cut.definitions) == 2 and cut.definitions_total == 7

    # fail closed: an unreadable `against` refuses the call, whichever side it is
    async def only(org: str, namespace: str, role: object, *, hides_answer: bool = True) -> bool:
        return namespace == ns["feature"]

    monkeypatch.setattr(authz, "row_in_scope", only)
    with pytest.raises(AuthInsufficientError):
        await handle_code_branch_diff(
            CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
        )


async def test_editing_one_method_of_an_interface_marks_only_that_method(
    ch_client, tmp_path, monkeypatch
) -> None:
    """An interface's methods share the container's skeleton chunk. A definition's
    fingerprint comes from the chunk it owns, so a sibling's edit leaves the others
    unflagged and out of the overlaps."""
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.core.ch import get_client

    await get_client().connect()
    root = tmp_path / "shapes"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "it@example.com")
    _git(root, "config", "user.name", "it")
    commits = {"main": _commit(root, {"src/store.ts": _STORE})}
    _git(root, "checkout", "-q", "-b", "feature")
    commits["feature"] = _commit(root, {"src/store.ts": _STORE_PUT})
    _git(root, "checkout", "-q", "main")
    _git(root, "checkout", "-q", "-b", "other")
    commits["other"] = _commit(root, {"src/store.ts": _STORE_SIZE})

    ns = await _index_branches(monkeypatch, root, "shapes", commits)
    _all_readable(monkeypatch)
    out = await handle_code_branch_diff(
        CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"], overlaps=True)
    )
    methods = {"get", "put", "size"}
    changed = {_name(d.qualified_name) for d in out.definitions} & methods
    assert changed == {"put"}
    # `other` edits `size`: the two branches share the interface, not a method
    shared = {_name(d["qualified_name"]) for o in out.overlaps for d in o.definitions}
    assert shared & methods == set()


_SQL_TEST = "tests/queries/0_stateless/00001_statements.sql"


def _sql_test(second: int) -> str:
    """Five statements. The first three are small and pack into one chunk; the fourth
    is large enough to start the next, which takes the fifth."""
    return (
        "-- Tags: no-parallel\n\n"
        "SELECT count() FROM numbers(10) WHERE number = 1;\n"
        f"SELECT count() FROM numbers(10) WHERE number = {second};\n"
        "SELECT count() FROM numbers(10) WHERE number = 3;\n"
        f"SELECT '{'x' * 1900}';\n"
        "SELECT count() FROM numbers(10) WHERE number = 5;\n"
    )


async def test_editing_one_sql_statement_flags_the_statements_of_its_chunk_only(
    ch_client, tmp_path, monkeypatch
) -> None:
    """With statement records on, a chunk packs consecutive statements and is tagged with
    all of them. Its text cannot say which one changed, so every statement of that chunk
    is listed, the edited one among them, and the statements of other chunks are not."""
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.core.ch import get_client
    from server.settings import settings

    monkeypatch.setattr(settings, "code_sql_statement_records", True)
    await get_client().connect()
    root = tmp_path / "sqltests"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "it@example.com")
    _git(root, "config", "user.name", "it")
    commits = {"main": _commit(root, {_SQL_TEST: _sql_test(2)})}
    _git(root, "checkout", "-q", "-b", "feature")
    commits["feature"] = _commit(root, {_SQL_TEST: _sql_test(20)})

    ns = await _index_branches(monkeypatch, root, "sqltests", commits)
    _all_readable(monkeypatch)
    out = await handle_code_branch_diff(
        CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    )
    flagged = {_name(d.qualified_name) for d in out.definitions}
    assert "stmt_0002" in flagged
    assert flagged <= {"stmt_0001", "stmt_0002", "stmt_0003"}


async def _two_branches(tmp_path: Path, name: str, extra: str) -> tuple[Path, dict[str, str]]:
    """`main` holds `_LIB`; `feature` appends one function, so every other definition of
    the file keeps its chunk."""
    root = tmp_path / name
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "it@example.com")
    _git(root, "config", "user.name", "it")
    commits = {"main": _commit(root, {"src/lib.py": _LIB})}
    _git(root, "checkout", "-q", "-b", "feature")
    commits["feature"] = _commit(root, {"src/lib.py": _LIB + extra})
    return root, commits


async def test_a_paused_slice_in_the_store_makes_the_pair_unstable(
    ch_client, tmp_path, monkeypatch
) -> None:
    """The slice cursor as the ingest worker leaves it when it stops between the rounds
    of a commit: `git_head` stays at the last whole commit while the rows already hold
    the next one's files. The comparison says the pair is not stable."""
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.app.index.pass_stream import SLICE_KEY
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "paused", "\n\ndef later():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "paused", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    assert (await handle_code_branch_diff(ask)).heads_stable
    repo = CodeRepo()
    await repo.set_state(ORG, ns["feature"], SLICE_KEY, f"{commits['feature']}..{'e' * 40}:1")
    out = await handle_code_branch_diff(ask)
    assert out.head.git_head == commits["feature"] and not out.heads_stable
    await repo.set_state(ORG, ns["feature"], SLICE_KEY, "")
    assert (await handle_code_branch_diff(ask)).heads_stable


async def test_rows_of_a_commit_the_head_does_not_name_make_the_pair_unstable(
    ch_client, tmp_path, monkeypatch
) -> None:
    """The rows a previous-build worker writes for a one-round commit before it moves
    `git_head`: a file and its definition at the next commit, no slice cursor. The pair
    is not stable until `git_head` names that commit; rows rewritten at the head itself
    afterwards (a reconcile heal) leave it stable."""
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.store.index import CodeRepo
    from server.code.store.index.rows import build_row, version_now
    from server.core.ch import get_client

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "unnamed", "\n\ndef later():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "unnamed", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    assert (await handle_code_branch_diff(ask)).heads_stable
    repo, nxt = CodeRepo(), "e" * 40

    def rows(commit: str) -> tuple[dict[str, Any], dict[str, Any]]:
        common = {"org": ORG, "namespace": ns["main"], "path": "src/half.py"}
        return (
            build_row("code_files", **common, indexed_commit=commit, version=version_now()),
            build_row(
                "code_symbols",
                **common,
                qualified_name="half",
                symbol_id="src/half.py:half",
                name="half",
                kind="function",
                indexed_commit=commit,
                version=version_now(),
            ),
        )

    file_row, symbol_row = rows(nxt)
    await repo.insert_rows("code_symbols", [symbol_row])
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == commits["main"] and not out.heads_stable
    await repo.insert_rows("code_files", [file_row])
    out = await handle_code_branch_diff(ask)
    assert "src/half.py" in out.files_removed and not out.heads_stable
    await repo.set_state(ORG, ns["main"], "git_head", nxt)
    assert (await handle_code_branch_diff(ask)).heads_stable
    await repo.insert_rows("code_files", [rows(nxt)[0]])
    assert (await handle_code_branch_diff(ask)).heads_stable


async def test_amended_head_can_reuse_definitions_from_unchanged_paths(
    ch_client, tmp_path, monkeypatch
) -> None:
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import _chunk_model, handle_code_branch_diff
    from server.code.domain.index import repos as repos_mod
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "amend", "\n\ndef added():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "amend", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    assert (await handle_code_branch_diff(ask)).heads_stable

    _git(root, "checkout", "-q", "feature")
    (root / "README.md").write_text("Amended description\n")
    _git(root, "add", "README.md")
    _git(root, "commit", "--amend", "--no-edit")
    amended = _git(root, "rev-parse", "HEAD")
    cfg = next(c for c in repos_mod.configured_repos() if c.namespace == ns["feature"])
    assert await _backfill(monkeypatch, cfg, amended) == 0
    _, commits_by_row = await CodeRepo().definition_capture(
        ORG, ns["feature"], ["src/lib.py"], _chunk_model(), "treesitter"
    )
    assert commits_by_row[commits["feature"]] == {"src/lib.py"}

    out = await handle_code_branch_diff(ask)
    assert out.head.git_head == amended and out.heads_stable
    assert "src/lib.py" in out.files_changed and out.definitions


async def test_the_definition_capture_is_the_digest_of_the_rows_the_reads_use(
    ch_client, tmp_path, monkeypatch
) -> None:
    """The digests the pair is fenced by, read off the store: two reads of unchanged rows
    are equal; a definition row the next commit writes (no file row, no cursor) changes it;
    and that same row rewritten at a newer version with the same text — a heal — leaves it
    equal, because the fence is over what the rows hold and not over when they were written.
    """
    from server.code.app.branch_diff import _chunk_model
    from server.code.store.index import CodeRepo
    from server.code.store.index.rows import build_row, version_now
    from server.core.ch import get_client

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "capture", "\n\ndef later():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "capture", commits)
    repo, model = CodeRepo(), _chunk_model()
    paths = ["src/lib.py"]

    def later(version: int) -> dict[str, Any]:
        return build_row(
            "code_symbols",
            org=ORG,
            namespace=ns["main"],
            path="src/lib.py",
            qualified_name="later",
            symbol_id="src/lib.py:later",
            name="later",
            kind="function",
            indexed_commit="e" * 40,
            version=version,
        )

    first, commits = await repo.definition_capture(ORG, ns["main"], paths, model, "treesitter")
    assert set(first) == {"src/lib.py"}
    assert "e" * 40 not in commits
    assert await repo.definition_capture(ORG, ns["main"], paths, model, "treesitter") == (
        first,
        commits,
    )

    await repo.insert_rows("code_symbols", [later(version_now())])
    grown, grown_commits = await repo.definition_capture(
        ORG, ns["main"], paths, model, "treesitter"
    )
    assert grown != first
    assert grown_commits["e" * 40] == {"src/lib.py"}

    # the same row at a newer version is a heal: the digest and the commits do not move
    await repo.insert_rows("code_symbols", [later(version_now() + 10**9)])
    assert await repo.definition_capture(ORG, ns["main"], paths, model, "treesitter") == (
        grown,
        grown_commits,
    )


async def test_a_previous_build_single_round_apply_on_a_slower_clock_is_not_stable(
    ch_client, tmp_path, monkeypatch
) -> None:
    """An N-1 worker whose clock trails the one that wrote `main`'s head runs a commit
    of one round: no slice cursor, its `code_files` row at its clock, then its
    `git_head`, which FINAL drops because its version is below the head's. Both state
    reads still name the old head, and the row's version is below that head's, so the
    version count cannot see the row either — the head's tree does: `src/half.py` is
    not a file of the commit the head names. Once N's worker moves `git_head` (its
    state write lands past the head row whatever the clocks) the row is that head's
    file and the pair is stable."""
    import time

    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.app.index.pass_stream import SLICE_KEY
    from server.code.store.index import CodeRepo
    from server.code.store.index.rows import build_row, version_now
    from server.core.ch import get_client
    from server.core.datetimes import naive_utc_now

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "handoff", "\n\ndef later():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "handoff", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    ahead = time.time_ns() + 120 * 10**9
    await get_client().insert(
        "loom.code_index_state",
        [
            {
                "org": ORG,
                "namespace": ns["main"],
                "state_key": key,
                "state_value": value,
                "detail": "",
                "updated_at": naive_utc_now(),
                "version": ahead,
            }
            for key, value in (("git_head", commits["main"]), (SLICE_KEY, ""))
        ],
    )
    assert (await handle_code_branch_diff(ask)).heads_stable
    # the commit the previous-build worker is applying, on that worker's clock
    _git(root, "checkout", "-q", "main")
    nxt = _commit(root, {"src/half.py": "def half():\n    return 0.5\n"})
    blob = _git(root, "rev-parse", "HEAD:src/half.py")
    repo = CodeRepo()
    await repo.insert_rows(
        "code_files",
        [
            build_row(
                "code_files",
                org=ORG,
                namespace=ns["main"],
                path="src/half.py",
                blob_sha=blob,
                indexed_commit=nxt,
                version=version_now(),
            )
        ],
    )
    await get_client().insert(
        "loom.code_index_state",
        [
            {
                "org": ORG,
                "namespace": ns["main"],
                "state_key": "git_head",
                "state_value": nxt,
                "detail": "",
                "updated_at": naive_utc_now(),
                "version": version_now(),  # below `ahead`: FINAL keeps the old head
            }
        ],
    )
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == commits["main"] and "src/half.py" in out.files_removed
    assert not out.heads_stable
    await repo.set_state(ORG, ns["main"], "git_head", nxt, detail=f"base {commits['main'][:12]}")
    await repo.set_state(ORG, ns["main"], SLICE_KEY, "")
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == nxt and out.heads_stable


async def test_a_commit_that_only_deletes_files_written_at_the_head_is_not_stable(
    ch_client, tmp_path, monkeypatch
) -> None:
    """A previous-build commit whose only change deletes `src/lib.py`, last written at
    the head: `tombstone_file` copies the live rows, so its tombstones name the head's
    commit. Both state reads still see the old head and no cursor, and the files
    differ; the pair is not stable until `git_head` names the deleting commit."""
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.app.index.ingest import tombstone_file
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client
    from server.embedding.embedder import get_embedder

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "deleting", "\n\ndef later():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "deleting", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    assert (await handle_code_branch_diff(ask)).heads_stable
    repo = CodeRepo()
    await tombstone_file(
        repo, ORG, ns["main"], path="src/lib.py", embedding_model=get_embedder().model_name
    )
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == commits["main"] and "src/lib.py" in out.files_added
    assert not out.heads_stable
    await repo.set_state(ORG, ns["main"], "git_head", "e" * 40)
    assert (await handle_code_branch_diff(ask)).heads_stable


@pytest.mark.parametrize(
    ("head_at", "tombstone_at"),
    [(-30, 0), (0, 0), (1, 0), (3600, 0)],
    ids=["tombstone-later", "same-second", "head-one-second-later", "writer-clock-trails"],
)
async def test_a_previous_build_deletion_is_not_stable_whatever_the_clocks_say(
    ch_client, tmp_path, monkeypatch, head_at: int, tombstone_at: int
) -> None:
    """An N-1 worker deletes `src/lib.py` before it publishes its head. Its tombstone's
    version is below the head's, so the version count does not see it, and the file is not
    in the manifest, so the live rows have nothing to compare with the head's tree: the
    answer lists the file as added and called itself stable. The head's tree still holds the
    file the tombstone retired, which no clock changes, so the pair is not stable whether
    the tombstone's second is after the head's row, the same, or before it (a writer whose
    clock trails)."""
    import time
    from datetime import timedelta

    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.app.index.ingest import tombstone_file
    from server.code.app.index.pass_stream import SLICE_KEY
    from server.code.store.index import CodeRepo, base
    from server.core.ch import get_client
    from server.core.datetimes import naive_utc_now
    from server.embedding.embedder import get_embedder

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "gone", "\n\ndef later():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "gone", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    second = naive_utc_now().replace(microsecond=0)
    ahead = time.time_ns() + 120 * 10**9
    await get_client().insert(
        "loom.code_index_state",
        [
            {
                "org": ORG,
                "namespace": ns["main"],
                "state_key": key,
                "state_value": value,
                "detail": "",
                "updated_at": second + timedelta(seconds=head_at),
                "version": ahead,
            }
            for key, value in (("git_head", commits["main"]), (SLICE_KEY, ""))
        ],
    )
    assert (await handle_code_branch_diff(ask)).heads_stable
    repo = CodeRepo()
    with monkeypatch.context() as clock:
        clock.setattr(base, "_now", lambda: second + timedelta(seconds=tombstone_at))
        await tombstone_file(
            repo, ORG, ns["main"], path="src/lib.py", embedding_model=get_embedder().model_name
        )
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == commits["main"] and "src/lib.py" in out.files_added
    assert not out.heads_stable
    await repo.set_state(ORG, ns["main"], "git_head", "e" * 40)
    assert (await handle_code_branch_diff(ask)).heads_stable


@pytest.mark.parametrize("mirror", [True, False], ids=["with-mirror", "without-mirror"])
async def test_a_previous_build_delete_is_unstable_before_its_file_row(
    ch_client, tmp_path, monkeypatch, mirror: bool
) -> None:
    """The request starts while a slower N-1 writer is paused before its file row."""
    import time

    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.app.index import mirrors
    from server.code.app.index.ingest import tombstone_file
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client
    from server.core.datetimes import naive_utc_now
    from server.embedding.embedder import get_embedder

    await get_client().connect()
    root, commits = await _two_branches(
        tmp_path, "paused-delete", "\n\ndef later():\n    return 8\n"
    )
    ns = await _index_branches(monkeypatch, root, "paused-delete", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    model = get_embedder().model_name
    writer = CodeRepo()
    await get_client().insert(
        "loom.code_index_state",
        [
            {
                "org": ORG,
                "namespace": ns["main"],
                "state_key": "git_head",
                "state_value": commits["main"],
                "detail": "",
                "updated_at": naive_utc_now(),
                "version": time.time_ns() + 120 * 10**9,
            }
        ],
    )
    assert (await handle_code_branch_diff(ask)).heads_stable
    _git(root, "checkout", "-q", "main")
    deleting = _commit(root, {"src/lib.py": None})

    async def no_mirror(_cfg):
        return None

    if not mirror:
        monkeypatch.setattr(mirrors, "present_dir", no_mirror)
    insert_rows = writer.insert_rows
    reached: list[str] = []

    async def pause_before_write(table, rows):
        if table in {"code_symbols", "code_files"}:
            assert not await writer.rows_after_head(ORG, ns["main"], commits["main"], "", model)
            out = await handle_code_branch_diff(ask)
            assert out.base.git_head == commits["main"] and "src/lib.py" in out.files_changed
            assert not out.heads_stable
            reached.append(table)
        await insert_rows(table, rows)

    monkeypatch.setattr(writer, "insert_rows", pause_before_write)
    await tombstone_file(writer, ORG, ns["main"], path="src/lib.py", embedding_model=model)
    assert reached == ["code_symbols", "code_files"]
    await writer.set_state(ORG, ns["main"], "git_head", deleting)
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == deleting and "src/lib.py" in out.files_added
    assert out.heads_stable


async def test_a_settled_constant_keeps_its_untagged_chunk(
    ch_client, tmp_path, monkeypatch
) -> None:
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.app.index.ingest import ingest_file
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client
    from server.embedding.embedder import get_embedder

    await get_client().connect()
    root = tmp_path / "settled-constant"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "it@example.com")
    _git(root, "config", "user.name", "it")
    path = "src/version.ts"
    main = _commit(root, {path: "export function version(): number { return 1; }\n"})
    _git(root, "checkout", "-q", "-b", "feature")
    feature = _commit(root, {path: "export function version(): number { return 2; }\n"})
    ns = await _index_branches(monkeypatch, root, "constant", {"main": main, "feature": feature})
    _all_readable(monkeypatch)
    _git(root, "checkout", "-q", "main")
    constant = (
        "// The module exposes the version for reporting.\nexport const RELEASE_VERSION = 1;\n"
    )
    head = _commit(root, {path: constant})
    repo = CodeRepo()
    model = get_embedder().model_name
    await ingest_file(
        repo,
        ORG,
        ns["main"],
        path=path,
        source=constant.encode(),
        commit_sha=head,
        embedding_model=model,
    )
    await repo.set_state(ORG, ns["main"], "git_head", head)
    chunks = await repo.live_chunks_for_path(ORG, ns["main"], path, model)
    symbols = await repo.live_symbols_for_path(ORG, ns["main"], path, "treesitter")
    assert len(chunks) == 1 and not chunks[0]["symbol_ids"]
    assert [row["name"] for row in symbols] == ["RELEASE_VERSION"]
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    assert (await handle_code_branch_diff(ask)).heads_stable


async def test_a_deletion_the_head_names_stays_stable(ch_client, tmp_path, monkeypatch) -> None:
    """The head is the commit that deletes `src/lib.py`: the worker tombstones the file and
    then moves `git_head` to that commit. The head's tree does not hold the file, so the
    tombstone is the head's own deletion and the pair is stable, with the diff showing it."""
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.app.index.ingest import tombstone_file
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client
    from server.embedding.embedder import get_embedder

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "named", "\n\ndef later():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "named", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    _git(root, "checkout", "-q", "main")
    deleting = _commit(root, {"src/lib.py": None})
    repo = CodeRepo()
    await tombstone_file(
        repo, ORG, ns["main"], path="src/lib.py", embedding_model=get_embedder().model_name
    )
    await repo.set_state(ORG, ns["main"], "git_head", deleting)
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == deleting and "src/lib.py" in out.files_added
    assert out.heads_stable


async def test_chunks_of_another_embedding_model_do_not_change_a_fingerprint(
    ch_client, tmp_path, monkeypatch
) -> None:
    """A namespace can hold live chunks of a second embedding model (a re-embed in
    flight). Its rows carry their own content hashes; the fingerprint reads the served
    model's rows only, so they never mark an unchanged definition as edited."""
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.core.ch import get_client

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "models", "\n\ndef extra():\n    return 7\n")
    ns = await _index_branches(monkeypatch, root, "models", commits)
    _all_readable(monkeypatch)
    await get_client().execute(
        """
        INSERT INTO loom.code_chunks
        SELECT * REPLACE (
            concat(embedding_model, '-next') AS embedding_model,
            reverse(content_hash) AS content_hash
        )
        FROM loom.code_chunks FINAL
        WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
        """,
        {"org": ORG, "ns": ns["feature"]},
    )
    out = await handle_code_branch_diff(
        CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    )
    assert out.files_changed == ["src/lib.py"]
    assert [(_name(d.qualified_name), d.change) for d in out.definitions] == [("extra", "added")]


async def test_chunk_rows_of_a_commit_the_head_does_not_name_make_the_pair_unstable(
    ch_client, tmp_path, monkeypatch
) -> None:
    """A previous-build worker flushes a round's chunk rows before its symbol and file
    rows. A read that falls between the two sees a body change under the old head, so the
    chunk rows alone make the pair unstable until `git_head` names their commit."""
    import uuid

    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.store.index import CodeRepo
    from server.code.store.index.rows import build_row, version_now
    from server.core.ch import get_client
    from server.embedding.embedder import get_embedder

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "chunks", "\n\ndef later():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "chunks", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    assert (await handle_code_branch_diff(ask)).heads_stable
    repo, nxt = CodeRepo(), "e" * 40
    chunk = build_row(
        "code_chunks",
        org=ORG,
        namespace=ns["main"],
        embedding_model=get_embedder().model_name,
        path="src/lib.py",
        chunk_id=str(uuid.uuid4()),
        indexed_commit=nxt,
        version=version_now(),
    )
    await repo.insert_rows("code_chunks", [chunk])
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == commits["main"] and not out.heads_stable
    await repo.set_state(ORG, ns["main"], "git_head", nxt)
    assert (await handle_code_branch_diff(ask)).heads_stable


async def test_a_body_edit_under_a_model_mapped_to_its_own_table_is_listed(
    ch_client, tmp_path, monkeypatch
) -> None:
    """The active model's chunks live in the table `LOOM_CODE_VECTOR_TABLES` maps it to. A
    body-only edit (same signature, same span) is told apart by the chunk fingerprints, so the
    fingerprint read, the capture the fence digests and the count of rows after the head all
    read that table: the edit is listed as a body change, the capture holds the mapped rows,
    and a chunk row of a commit the head does not name makes the pair unstable."""
    import json
    import uuid

    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import _chunk_model, handle_code_branch_diff
    from server.code.store.index import CodeRepo
    from server.code.store.index.rows import build_row, version_now
    from server.core.ch import get_client
    from server.core.vectors import code_tables
    from server.settings import settings

    await get_client().connect()
    model = _chunk_model()
    table = f"loom.code_chunks_bd_{os.urandom(3).hex()}"
    await get_client().execute(f"CREATE TABLE {table} AS loom.code_chunks")
    monkeypatch.setattr(
        settings, "code_vector_tables", json.dumps({model: {"table": table, "dim": 0}})
    )
    code_tables.reset()
    try:
        root = tmp_path / "mapped"
        root.mkdir()
        _git(root, "init", "-q", "-b", "main")
        _git(root, "config", "user.email", "it@example.com")
        _git(root, "config", "user.name", "it")
        commits = {"main": _commit(root, {"src/lib.py": _LIB})}
        _git(root, "checkout", "-q", "-b", "feature")
        commits["feature"] = _commit(
            root, {"src/lib.py": _LIB.replace("return 1\n", "return 11\n", 1)}
        )
        ns = await _index_branches(monkeypatch, root, "mapped", commits)
        _all_readable(monkeypatch)
        ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
        out = await handle_code_branch_diff(ask)
        assert [(_name(d.qualified_name), d.change, d.reasons) for d in out.definitions] == [
            ("keep", "changed", ["body"])
        ]
        assert out.heads_stable

        repo = CodeRepo()
        digests, _commits = await repo.definition_capture(
            ORG, ns["main"], ["src/lib.py"], model, "treesitter"
        )
        assert not digests["src/lib.py"].startswith("-:")
        nxt = "e" * 40
        assert not await repo.rows_after_head(ORG, ns["main"], commits["main"], "", model)
        await repo.insert_rows(
            "code_chunks",
            [
                build_row(
                    "code_chunks",
                    org=ORG,
                    namespace=ns["main"],
                    embedding_model=model,
                    path="src/lib.py",
                    chunk_id=str(uuid.uuid4()),
                    indexed_commit=nxt,
                    version=version_now(),
                )
            ],
        )
        assert await repo.rows_after_head(ORG, ns["main"], commits["main"], "", model)
        assert not (await handle_code_branch_diff(ask)).heads_stable
    finally:
        await get_client().execute(f"DROP TABLE IF EXISTS {table}")
        code_tables.reset()


async def test_a_file_the_branch_refuses_at_its_published_head_stays_stable(
    ch_client, tmp_path, monkeypatch
) -> None:
    """`src/lib.py` is indexed on two branches. A commit on `main` adds an ignore file that
    excludes it and leaves the file as it was: the worker retires the file's rows and moves
    `git_head` to that commit, whose tree keeps the same blob. While the head is still the
    earlier commit the retirement is a delete in progress, and the pair is not stable; once
    the head names the commit whose rules refuse the file, it is."""
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.app.branch_diff import handle_code_branch_diff
    from server.code.app.index.ingest import tombstone_file
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client
    from server.embedding.embedder import get_embedder

    await get_client().connect()
    root, commits = await _two_branches(tmp_path, "refused", "\n\ndef later():\n    return 8\n")
    ns = await _index_branches(monkeypatch, root, "refused", commits)
    _all_readable(monkeypatch)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    assert (await handle_code_branch_diff(ask)).heads_stable
    _git(root, "checkout", "-q", "main")
    refusing = _commit(root, {".loomignore": "src/lib.py\n"})
    repo = CodeRepo()
    await tombstone_file(
        repo, ORG, ns["main"], path="src/lib.py", embedding_model=get_embedder().model_name
    )
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == commits["main"] and "src/lib.py" in out.files_added
    assert not out.heads_stable
    await repo.set_state(ORG, ns["main"], "git_head", refusing)
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == refusing and "src/lib.py" in out.files_added
    assert out.heads_stable


async def _repair_world(tmp_path: Path, monkeypatch: Any, name: str) -> tuple[Any, Any, Any, Any]:
    """`main` indexed with `src/old.py`, then a commit that deletes it, which the stream
    published as `git_head` without retiring the file: what the reconcile finds at that
    head and tombstones. Returns the store, the namespaces, the head and the ask."""
    from server.code.api.models_branch import CodeBranchDiffInput
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client

    await get_client().connect()
    root = tmp_path / name
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "it@example.com")
    _git(root, "config", "user.name", "it")
    commits = {"main": _commit(root, {"src/lib.py": _LIB, "src/old.py": _OLD})}
    _git(root, "checkout", "-q", "-b", "feature")
    commits["feature"] = _commit(root, {"src/lib.py": _LIB + "\n\ndef later():\n    return 8\n"})
    ns = await _index_branches(monkeypatch, root, name, commits)
    _all_readable(monkeypatch)
    _git(root, "checkout", "-q", "main")
    head = _commit(root, {"src/old.py": None})
    repo = CodeRepo()
    await repo.set_state(ORG, ns["main"], "git_head", head)
    ask = CodeBranchDiffInput(org=ORG, namespace=ns["feature"], against=ns["main"])
    return repo, ns, head, ask


async def _repair(monkeypatch: Any, how: str, repo: Any, ns: str, head: str) -> None:
    """Run a heal or scheduled reconcile at the published head."""
    from server.code.app.index import ingest_pass
    from server.code.app.index.pass_budget import CodeIngestResult
    from server.code.domain.index import repos as repos_mod

    if how == "heal":
        paths = ["src/old.py", "src/lib.py"]
        await _heal_at(monkeypatch, repo, ns, head, paths, abort_after_tombstone="none")
        return
    cfg = next(c for c in repos_mod.configured_repos() if c.namespace == ns)
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_interval_seconds", 0)
    result = CodeIngestResult()
    await ingest_pass._maybe_reconcile(repo, cfg, head, result)
    assert not result.errors


@pytest.mark.parametrize("how", ["reconcile", "heal"])
async def test_a_tombstone_after_the_head_settles_once_a_repair_at_that_head_finished(
    ch_client, tmp_path, monkeypatch, how: str
) -> None:
    from server.code.app.branch_diff import _chunk_model, handle_code_branch_diff
    from server.code.app.index.ingest import tombstone_file

    repo, ns, head, ask = await _repair_world(tmp_path, monkeypatch, f"settle-{how}")
    main, model = ns["main"], _chunk_model()
    assert not (await handle_code_branch_diff(ask)).heads_stable
    await _repair(monkeypatch, how, repo, main, head)
    assert not await repo.rows_after_head(ORG, main, head, "", model)
    assert (await handle_code_branch_diff(ask)).heads_stable

    await tombstone_file(repo, ORG, main, path="src/lib.py", embedding_model=model)
    assert await repo.rows_after_head(ORG, main, head, "", model)
    await _repair(monkeypatch, how, repo, main, head)
    assert await repo.rows_after_head(ORG, main, head, "", model)
    assert not (await handle_code_branch_diff(ask)).heads_stable


async def test_the_reconcile_pass_alone_settles_the_tombstones_it_wrote(
    ch_client, tmp_path, monkeypatch
) -> None:
    """The pass itself, not a hand-written record: the head's tree lacks `src/old.py`, the
    index still holds it, and one reconcile retires it. Before the pass the pair is not
    stable on the stale file; after it, with no new commit, it is."""
    from server.code.app.branch_diff import _chunk_model, handle_code_branch_diff

    repo, ns, head, ask = await _repair_world(tmp_path, monkeypatch, "pass")
    main, model = ns["main"], _chunk_model()
    assert not (await handle_code_branch_diff(ask)).heads_stable
    await _repair(monkeypatch, "reconcile", repo, main, head)
    assert not await repo.live_files_for_path(ORG, main, "src/old.py")
    assert not await repo.rows_after_head(ORG, main, head, "", model)
    out = await handle_code_branch_diff(ask)
    assert out.base.git_head == head and "src/old.py" in out.files_added and out.heads_stable


async def test_a_repair_of_another_head_does_not_settle_a_tombstone(
    ch_client, tmp_path, monkeypatch
) -> None:
    from server.code.app.branch_diff import _chunk_model, handle_code_branch_diff
    from server.code.app.index.ingest import tombstone_file
    from server.embedding.embedder import get_embedder

    repo, ns, head, ask = await _repair_world(tmp_path, monkeypatch, "other")
    main, model = ns["main"], _chunk_model()
    await tombstone_file(
        repo, ORG, main, path="src/old.py", embedding_model=get_embedder().model_name
    )
    await _repair(monkeypatch, "heal", repo, main, "d" * 40)
    assert await repo.rows_after_head(ORG, main, head, "", model)
    assert not (await handle_code_branch_diff(ask)).heads_stable


class _HealStats:
    chunks_new, chunks_moved, symbols_moved = 0, 0, 0


async def _heal_at(
    monkeypatch: Any, repo: Any, ns: str, head: str, paths: list[str], *, abort_after_tombstone: str
) -> Any:
    """The real `heal` over `paths` at `head`. The ingest stand-in retires `src/old.py`
    the way a file's rewrite does before it writes the replacement; `abort_after_tombstone`
    says how the heal then fails: `file` (that file's ingest raises: counted, the heal
    returns), `heal` (the next round's read raises: the heal raises), or `none`."""
    from server.code.app.index import reconcile
    from server.code.app.index.ingest import tombstone_file
    from server.code.domain.index import repos as repos_mod
    from server.embedding.embedder import get_embedder

    cfg = next(c for c in repos_mod.configured_repos() if c.namespace == ns)

    async def show_file(git_dir: str, sha: str, path: str, max_bytes: int = 0) -> bytes | None:
        if path == "src/lib.py" and abort_after_tombstone == "heal":
            raise RuntimeError("mirror gone")
        return b"x = 1\n" if path.startswith("src/") else None

    async def ingest_file(*_a: Any, **k: Any) -> Any:
        if k["path"] == "src/old.py":
            await tombstone_file(
                repo, ORG, ns, path="src/old.py", embedding_model=get_embedder().model_name
            )
            if abort_after_tombstone == "file":
                raise RuntimeError("failed before the replacement")
        return _HealStats()

    return await reconcile.heal(
        repo,
        cfg,
        head,
        paths,
        embedder=get_embedder(),
        ingest_file=ingest_file,
        show_file=show_file,
        round_files=1,
    )


@pytest.mark.parametrize("how", ["file", "heal"])
async def test_a_heal_that_aborts_after_its_first_tombstone_does_not_settle_it(
    ch_client, tmp_path, monkeypatch, how: str
) -> None:
    """An aborted heal records `name_table` (its cached names are invalid), which is not a
    finished repair: the tombstone it wrote before it stopped stays counted and the pair
    stays unstable. A subsequent heal cannot attest to a tombstone it never wrote."""
    from server.code.app.branch_diff import _chunk_model, handle_code_branch_diff

    repo, ns, head, ask = await _repair_world(tmp_path, monkeypatch, f"abort-{how}")
    main, model = ns["main"], _chunk_model()
    paths = ["src/old.py", "src/lib.py"]
    if how == "heal":
        with pytest.raises(RuntimeError, match="mirror gone"):
            await _heal_at(monkeypatch, repo, main, head, paths, abort_after_tombstone=how)
    else:
        healed = await _heal_at(monkeypatch, repo, main, head, paths, abort_after_tombstone=how)
        assert healed.errors == 1
    state = await repo.all_state(ORG, main)
    assert state["name_table"]["value"] == head
    assert await repo.rows_after_head(ORG, main, head, "", model)
    assert not (await handle_code_branch_diff(ask)).heads_stable
    await _heal_at(monkeypatch, repo, main, head, paths, abort_after_tombstone="none")
    assert await repo.rows_after_head(ORG, main, head, "", model)
    assert not (await handle_code_branch_diff(ask)).heads_stable


async def test_even_a_clean_reconcile_watermark_does_not_attest_to_a_tombstone(
    ch_client, tmp_path, monkeypatch
) -> None:
    import json

    from server.code.app.branch_diff import _chunk_model
    from server.code.app.index.ingest import tombstone_file

    repo, ns, head, _ask = await _repair_world(tmp_path, monkeypatch, "reconcile-no-proof")
    main, model = ns["main"], _chunk_model()
    await tombstone_file(repo, ORG, main, path="src/old.py", embedding_model=model)
    await repo.set_state(
        ORG,
        main,
        "reconcile",
        "0",
        detail=json.dumps({"head": head[:12], "heal_errors": 0, "tree_ok": True}),
    )
    assert await repo.rows_after_head(ORG, main, head, "", model)


async def test_a_repair_of_another_path_does_not_settle_a_tombstone(
    ch_client, tmp_path, monkeypatch
) -> None:
    """A heal retires a symbol of `src/old.py` and fails; a later heal of only `src/lib.py`
    at the same head finishes. The first repair's tombstone stays counted."""
    from server.code.app.branch_diff import _chunk_model, handle_code_branch_diff

    repo, ns, head, ask = await _repair_world(tmp_path, monkeypatch, "path-evidence")
    main, model = ns["main"], _chunk_model()
    healed = await _heal_at(
        monkeypatch, repo, main, head, ["src/old.py"], abort_after_tombstone="file"
    )
    assert healed.errors == 1
    await _heal_at(monkeypatch, repo, main, head, ["src/lib.py"], abort_after_tombstone="none")
    assert await repo.rows_after_head(ORG, main, head, "", model)
    assert not (await handle_code_branch_diff(ask)).heads_stable
    await _heal_at(monkeypatch, repo, main, head, ["src/old.py"], abort_after_tombstone="none")
    assert await repo.rows_after_head(ORG, main, head, "", model)
    assert not (await handle_code_branch_diff(ask)).heads_stable


async def test_a_later_repair_keeps_the_paths_an_earlier_one_named(
    ch_client, tmp_path, monkeypatch
) -> None:
    """Each path has its own per-path repair row, so every repair at the head stays: a repair of `src/lib.py` after
    one of `src/old.py` leaves `src/old.py`'s tombstone settled, and a tombstone written
    on `src/lib.py` after its repair is not settled by a later repair of `src/old.py`."""
    from server.code.app.branch_diff import _chunk_model
    from server.code.app.index.ingest import tombstone_file
    from server.embedding.embedder import get_embedder

    repo, ns, head, _ask = await _repair_world(tmp_path, monkeypatch, "path-cover")
    main, model = ns["main"], _chunk_model()
    await _heal_at(monkeypatch, repo, main, head, ["src/old.py"], abort_after_tombstone="none")
    assert not await repo.rows_after_head(ORG, main, head, "", model)
    await _heal_at(monkeypatch, repo, main, head, ["src/lib.py"], abort_after_tombstone="none")
    assert not await repo.rows_after_head(ORG, main, head, "", model)
    await tombstone_file(
        repo, ORG, main, path="src/lib.py", embedding_model=get_embedder().model_name
    )
    assert await repo.rows_after_head(ORG, main, head, "", model)
    await _heal_at(monkeypatch, repo, main, head, ["src/old.py"], abort_after_tombstone="none")
    assert await repo.rows_after_head(ORG, main, head, "", model)


async def test_a_reconcile_that_ran_out_of_budget_with_a_missing_path_leaves_the_tombstone(
    ch_client, tmp_path, monkeypatch
) -> None:
    """The real pass: its heal budget is spent with `src/extra.py` at the head and no row
    for it, so it records one missing path with no stale path, no error and no truncation.
    The tombstone of an aborted repair stays counted after a pass backfills the path."""
    import json

    from server.code.app import branch_diff
    from server.code.app.index import ingest_pass
    from server.code.app.index.ingest import tombstone_file
    from server.code.app.index.pass_budget import CodeIngestResult
    from server.code.domain.index import repos as repos_mod
    from server.embedding.embedder import get_embedder

    repo, ns, _head, _ask = await _repair_world(tmp_path, monkeypatch, "owed-pass")
    main, model = ns["main"], branch_diff._chunk_model()
    root = tmp_path / "owed-pass"
    head = _commit(root, {"src/extra.py": "x = 1\n"})
    await repo.set_state(ORG, main, "git_head", head)
    await tombstone_file(
        repo, ORG, main, path="src/old.py", embedding_model=get_embedder().model_name
    )
    cfg = next(c for c in repos_mod.configured_repos() if c.namespace == main)
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_interval_seconds", 0)
    budget = ingest_pass.settings.code_reconcile_heal_per_pass
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_heal_per_pass", 0)
    await ingest_pass._maybe_reconcile(repo, cfg, head, CodeIngestResult())
    row = (await repo.all_state(ORG, main))["reconcile"]
    detail = json.loads(row["detail"])
    assert row["value"] == "0" and detail["heal_errors"] == 0 and not detail["truncated"]
    assert detail["missing"] == 1
    assert await repo.rows_after_head(ORG, main, head, "", model)
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_heal_per_pass", budget)
    await ingest_pass._maybe_reconcile(repo, cfg, head, CodeIngestResult())
    detail = json.loads((await repo.all_state(ORG, main))["reconcile"]["detail"])
    assert detail["missing"] == 0
    assert await repo.rows_after_head(ORG, main, head, "", model)


async def test_a_reconcile_that_could_not_read_the_head_tree_does_not_settle(
    ch_client, tmp_path, monkeypatch
) -> None:
    """When `ls-tree` of the head fails the pass sees no tree, so it finds no missing path
    and no gone one. That is an unmeasured tree, not a clean one: the row records that the
    tree was not read and the tombstone of an aborted repair stays counted. A successful tree read alone cannot attest to the tombstone."""
    import json

    from server.code.app import branch_diff
    from server.code.app.index import gitrepo, ingest_pass
    from server.code.app.index.ingest import tombstone_file
    from server.code.app.index.pass_budget import CodeIngestResult
    from server.code.domain.index import repos as repos_mod
    from server.embedding.embedder import get_embedder

    repo, ns, head, _ask = await _repair_world(tmp_path, monkeypatch, "tree-failed")
    main, model = ns["main"], branch_diff._chunk_model()
    await tombstone_file(
        repo, ORG, main, path="src/old.py", embedding_model=get_embedder().model_name
    )
    cfg = next(c for c in repos_mod.configured_repos() if c.namespace == main)
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_interval_seconds", 0)
    real = gitrepo.ls_tree_blobs

    async def broken(git_dir, sha):
        raise RuntimeError("bad object")

    monkeypatch.setattr(gitrepo, "ls_tree_blobs", broken)
    await ingest_pass._maybe_reconcile(repo, cfg, head, CodeIngestResult())
    detail = json.loads((await repo.all_state(ORG, main))["reconcile"]["detail"])
    assert detail["tree_ok"] is False
    assert detail["heal_errors"] == 0 and detail["missing"] == 0 and detail["gone"] == 0
    assert await repo.rows_after_head(ORG, main, head, "", model)
    monkeypatch.setattr(gitrepo, "ls_tree_blobs", real)
    await ingest_pass._maybe_reconcile(repo, cfg, head, CodeIngestResult())
    detail = json.loads((await repo.all_state(ORG, main))["reconcile"]["detail"])
    assert detail["tree_ok"] is True
    assert await repo.rows_after_head(ORG, main, head, "", model)


async def test_each_tombstone_needs_its_own_evidence_at_the_same_head(
    ch_client, tmp_path, monkeypatch
) -> None:
    from server.code.app.branch_diff import _chunk_model
    from server.code.store.index.repair_evidence import capture_repair
    from server.code.store.index.rows import build_row
    from server.core.datetimes import naive_utc_now

    repo, ns, head, _ask = await _repair_world(tmp_path, monkeypatch, "many-tombstones")
    main, model = ns["main"], _chunk_model()
    with capture_repair(ORG, main) as evidence:
        await repo.insert_rows(
            "code_files",
            [
                build_row(
                    "code_files",
                    org=ORG,
                    namespace=main,
                    path=f"gen/{i:04d}.py",
                    indexed_commit=head,
                    tombstoned_at=naive_utc_now(),
                )
                for i in range(501)
            ],
        )
    first, last = sorted(evidence)[:-1], max(evidence)
    await repo.set_repair_done(ORG, main, head, set(first))
    await repo.set_repair_done(ORG, main, "f" * 40, {last})
    assert await repo.rows_after_head(ORG, main, head, "gen/", model)
    await repo.set_repair_done(ORG, main, head, {last})
    assert not await repo.rows_after_head(ORG, main, head, "gen/", model)


async def test_an_older_builds_status_read_lists_no_per_path_repair_row(
    ch_client, tmp_path, monkeypatch
) -> None:
    """A repair of 501 paths must add nothing to what build N-1 reads for `code.index_status`.
    Its `all_state` skips only the compiler tier's stale marks, so the per-path evidence is
    not kept in `code_index_state`: this statement is N-1's, and it reads the same rows
    after the repair as before it."""
    from server.code.store.index.repair_evidence import RetiredRow

    repo, ns, head, _ask = await _repair_world(tmp_path, monkeypatch, "n1-status")
    main = ns["main"]
    previous_build_reads = (
        "SELECT state_key FROM loom.code_index_state FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String}"
        " AND NOT startsWith(state_key, {stale:String}) ORDER BY state_key"
    )
    params = {"org": ORG, "ns": main, "stale": "scip_stale:"}
    before = await repo._ch.query_all(previous_build_reads, params)
    evidence = {RetiredRow(f"gen/{i:04d}.py", "code_files", "", "", "", i + 1) for i in range(501)}
    await repo.set_repair_done(ORG, main, head, evidence)
    assert await repo._ch.query_all(previous_build_reads, params) == before


async def test_a_listed_path_whose_blob_reads_missing_stays_owed_and_never_settles(
    ch_client, tmp_path, monkeypatch
) -> None:
    """Git lists `src/extra.py` at the head and the read of its blob answers missing. The
    pass indexes nothing for it and fails no file, so it once recorded no missing path and
    no error: the tombstone of an aborted repair read as settled. The path stays owed
    (`blob_missing`, `missing`), and the tombstone stays counted until the blob reads."""
    import json

    from server.code.app import branch_diff
    from server.code.app.index import gitrepo, ingest_pass
    from server.code.app.index.ingest import tombstone_file
    from server.code.app.index.pass_budget import CodeIngestResult
    from server.code.domain.index import repos as repos_mod
    from server.embedding.embedder import get_embedder

    repo, ns, _head, _ask = await _repair_world(tmp_path, monkeypatch, "blob-missing")
    main, model = ns["main"], branch_diff._chunk_model()
    root = tmp_path / "blob-missing"
    head = _commit(root, {"src/extra.py": "x = 1\n"})
    await repo.set_state(ORG, main, "git_head", head)
    await tombstone_file(
        repo, ORG, main, path="src/old.py", embedding_model=get_embedder().model_name
    )
    real = gitrepo.show_file

    async def unreadable(git_dir: str, sha: str, path: str, *a: Any, **k: Any) -> Any:
        return None if path == "src/extra.py" else await real(git_dir, sha, path, *a, **k)

    monkeypatch.setattr(gitrepo, "show_file", unreadable)
    cfg = next(c for c in repos_mod.configured_repos() if c.namespace == main)
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_enabled", True)
    monkeypatch.setattr(ingest_pass.settings, "code_reconcile_interval_seconds", 0)
    await ingest_pass._maybe_reconcile(repo, cfg, head, CodeIngestResult())
    row = (await repo.all_state(ORG, main))["reconcile"]
    detail = json.loads(row["detail"])
    assert detail["tree_ok"] is True and detail["heal_errors"] == 0 and not detail["truncated"]
    assert detail["blob_missing"] == 1 and detail["missing"] == 1
    assert "src/extra.py" not in detail["unindexable"]
    assert await repo.rows_after_head(ORG, main, head, "", model)


async def test_repair_evidence_does_not_settle_another_write_on_the_same_path(
    ch_client, tmp_path, monkeypatch
) -> None:
    from server.code.app.branch_diff import _chunk_model
    from server.code.app.index.ingest import tombstone_file
    from server.code.store.index.repair_evidence import capture_repair
    from server.code.store.index.rows import build_row
    from server.core.datetimes import naive_utc_now

    repo, ns, head, _ask = await _repair_world(tmp_path, monkeypatch, "foreign-tombstone")
    main, model = ns["main"], _chunk_model()
    path = "src/old.py"
    with capture_repair(ORG, main) as evidence:
        await tombstone_file(repo, ORG, main, path=path, embedding_model=model)
    await repo.insert_rows(
        "code_files",
        [
            build_row(
                "code_files",
                org=ORG,
                namespace=main,
                path=path,
                indexed_commit=head,
                tombstoned_at=naive_utc_now(),
            )
        ],
    )
    await repo.set_repair_done(ORG, main, head, evidence)
    assert evidence
    assert await repo.rows_after_head(ORG, main, head, "", model)
