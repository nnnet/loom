"""`loom code backfill --languages` re-reads the files of a lane's languages that the
index read as text before this build parsed them: the run is a repair over every such
file at the tip, which leaves the watermark, the cursor and the rest of the tree alone,
and runs the edge second pass over its files, since a call between two of them binds
only once the name table holds both. A value that names no such lane, or a lane this
build has no parser for, refuses."""

from __future__ import annotations

import argparse
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.cli import code, code_backfill
from server.code.app.index import gitrepo, ingest, ingest_parse
from tests.unit.code_fixtures import repo_config
from tests.unit.test_cli_backfill_second_pass import _backfill, _harness

# The commit; the entry indexes src/ and app/
_TREE = [
    "src/Billing/Invoice.cs",
    "src/Billing/Tax.CS",
    "src/notes.txt",
    "app/build.gradle.kts",
    "app/Main.kt",
    "app/main.py",
    "docs/Example.cs",
]


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    code.register_code_cli(parser.add_subparsers(dest="cmd"))
    return parser


def test_the_flag_takes_the_lanes_this_build_parses() -> None:
    args = _parser().parse_args(["code", "backfill", "--languages", "csharp, Kotlin,csharp,"])
    assert args.languages == ("csharp", "kotlin")
    assert _parser().parse_args(["code", "backfill", "--languages", "scala"]).languages == (
        "scala",
    )
    assert _parser().parse_args(["code", "backfill"]).languages == ()


_NO_LANE = "not a lane that replaced a text reading (csharp, php, kotlin, swift, scala)"


@pytest.mark.parametrize(
    ("value", "refused"),
    [
        ("swift", "swift: this build has no parser for it; nothing to re-read"),
        ("csharp,dart", f"dart: {_NO_LANE}"),
        ("python", f"python: {_NO_LANE}"),
        (",", "name at least one language"),
    ],
    ids=["lane-not-parsed", "no-lane", "parsed-but-never-text", "empty"],
)
def test_a_language_this_build_has_no_lane_for_exits_2(
    value: str, refused: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # a build without the Swift lane, whichever lanes this one parses
    monkeypatch.setattr(ingest_parse, "FAST_TIER_LANGS", ingest_parse.FAST_TIER_LANGS - {"swift"})
    with pytest.raises(SystemExit) as exit_:
        _parser().parse_args(["code", "backfill", "--languages", value])
    assert exit_.value.code == 2
    assert refused in capsys.readouterr().err


@pytest.mark.asyncio
async def test_the_run_takes_every_file_of_its_languages_under_the_prefixes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def ls_tree(git_dir: str, sha: str) -> list[str]:
        return list(_TREE)

    monkeypatch.setattr(gitrepo, "ls_tree", ls_tree)
    cfg = SimpleNamespace(git_dir="/g", path_prefixes=("src/", "app/"))
    run = argparse.Namespace(limit=0, languages=("csharp",))
    # the extension is read lower-cased; a path outside the prefixes is not indexed; a
    # repair says nothing about the files it leaves out, so nothing is retired
    assert await code_backfill._backfill_paths(cfg, run, "c" * 40) == (
        ["src/Billing/Invoice.cs", "src/Billing/Tax.CS"],
        None,
    )
    assert "repair mode: 2 files of csharp at the tip" in capsys.readouterr().out
    run = argparse.Namespace(limit=0, languages=("csharp", "kotlin"))
    paths, _ = await code_backfill._backfill_paths(cfg, run, "c" * 40)
    assert sorted(paths) == [
        "app/Main.kt",
        "app/build.gradle.kts",
        "src/Billing/Invoice.cs",
        "src/Billing/Tax.CS",
    ]


@pytest.mark.parametrize("other", [{"paths_file": "repair.txt"}, {"limit": 5}])
def test_the_flag_is_not_taken_with_a_path_list_or_a_sample(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    other: dict[str, Any],
) -> None:
    store, plan = _harness(monkeypatch, tmp_path, ["src/a.cs"])
    assert _backfill(languages=("csharp",), **other) == 2
    assert "--languages re-reads every file of its languages" in capsys.readouterr().err
    assert plan["batches"] == [] and store.state == {}


# The harness stubs the run's path listing; these runs list a tree.
_REAL_BACKFILL_PATHS = code_backfill._backfill_paths


def _languages_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> tuple[Any, dict[str, Any], list[list[str]], list[str]]:
    """A `--languages` run over `_TREE` in a namespace that also holds a file the commit
    lacks: the store, the harness's plan, the paths each edge pass ran over and the files
    retired."""
    store, plan = _harness(monkeypatch, tmp_path, [])
    store.live = ["src/gone.cs"]
    cfg = repo_config(
        org="acme", namespace="code-x", git_dir=str(tmp_path), path_prefixes=("src/", "app/")
    )
    edge_passes: list[list[str]] = []
    retired: list[str] = []

    async def _ls_tree(git_dir: str, sha: str) -> list[str]:
        return list(_TREE)

    async def _edges(_run: Any, paths: list[str], *_a: Any, **_k: Any) -> dict[str, int]:
        edge_passes.append(list(paths))
        return {"files": len(paths), "edges": 0, "errors": 0}

    async def _tombstone(_repo: Any, org: str, ns: str, *, path: str, **_k: Any) -> None:
        retired.append(path)

    monkeypatch.setattr(code_backfill, "_repo_cfg", lambda _a: cfg)
    monkeypatch.setattr(code_backfill, "_backfill_paths", _REAL_BACKFILL_PATHS)
    monkeypatch.setattr(code_backfill, "_second_edge_pass", _edges)
    monkeypatch.setattr(gitrepo, "ls_tree", _ls_tree)
    monkeypatch.setattr(ingest, "tombstone_file", _tombstone)
    return store, plan, edge_passes, retired


def test_the_run_is_a_repair_with_the_edge_pass_over_its_files(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store, plan, edge_passes, retired = _languages_run(monkeypatch, tmp_path)
    assert _backfill(languages=("csharp",)) == 0
    assert plan["batches"] == ["src/Billing/Invoice.cs"]  # one batch of both files
    assert edge_passes == [["src/Billing/Invoice.cs", "src/Billing/Tax.CS"]]
    # the watermark, the cursor and the owed edge pass are untouched, nothing is retired
    assert store.state == {} and retired == []
    assert "repair complete at" in capsys.readouterr().out


def test_the_edge_pass_of_the_run_can_be_declined(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    store, plan, edge_passes, _retired = _languages_run(monkeypatch, tmp_path)
    assert _backfill(languages=("kotlin",), no_edges_second_pass=True) == 0
    assert plan["batches"] == ["app/build.gradle.kts"] and edge_passes == []
    assert store.state == {}
