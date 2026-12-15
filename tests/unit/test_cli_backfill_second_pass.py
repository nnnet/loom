"""A namespace's first full backfill implies the edges-only
second pass — indexing order otherwise leaves every call
to a later file unresolved with zero candidates. The pass is recorded as owed
before the first batch, so a run interrupted before it finishes leaves it to the
next run."""

from __future__ import annotations

import argparse
import asyncio
from typing import Any

import pytest

from server.cli import code_backfill
from server.cli.code_backfill import edge_pass_owed
from server.code.store.index.repair_evidence import RetiredRow, capture_written_rows
from tests.unit.code_fixtures import repo_config


def _owed(**kw: Any) -> str:
    base: dict[str, Any] = {
        "explicit": False,
        "declined": False,
        "repair": False,
        "done_upto": "",
        "recorded": "",
        "side_by_side": False,
    }
    return edge_pass_owed(**{**base, **kw})


def test_first_full_backfill_implies_the_second_pass() -> None:
    assert _owed() == "first-backfill"


def test_a_resumed_run_or_a_repair_does_not_imply_it() -> None:
    assert not _owed(done_upto="412")
    assert not _owed(repair=True)


def test_a_resumed_run_runs_the_pass_an_earlier_run_owed() -> None:
    assert _owed(done_upto="412", recorded="first-backfill") == "first-backfill"


def test_the_flags_decide_when_given() -> None:
    assert _owed(explicit=True, repair=True, done_upto="9") == "requested"
    assert not _owed(declined=True, recorded="first-backfill")


def test_batches_written_side_by_side_owe_the_pass_whatever_the_flags_say() -> None:
    assert _owed(side_by_side=True, repair=True) == "workers"
    assert _owed(side_by_side=True, declined=True, done_upto="412") == "workers"
    # and a later run, with one process or the pass declined, still owes it
    assert _owed(declined=True, done_upto="412", recorded="workers") == "workers"


class _Interrupted(Exception):
    """The process went away in the middle of a pass."""


class _Store:
    """The namespace's state rows, kept across the runs of one test."""

    def __init__(self) -> None:
        self.state: dict[str, str] = {}
        self.live: list[str] = []  # the paths of the namespace's live files
        self.repair_evidence: set[RetiredRow] = set()

    def __call__(self) -> _Store:
        return self  # `CodeRepo()` in `_backfill`

    async def get_state(self, org: str, ns: str, key: str) -> str:
        return self.state.get(key, "")

    async def set_state(self, org: str, ns: str, key: str, value: str, **_k: Any) -> None:
        self.state[key] = value

    async def set_repair_done(
        self, org: str, ns: str, head: str, evidence: set[RetiredRow]
    ) -> None:
        self.repair_evidence.update(evidence)

    async def file_identities(self, org: str, ns: str) -> list[tuple[str, str, str]]:
        return [(path, "", "") for path in self.live]


@pytest.mark.parametrize("held", ["", "model calls are held"])
@pytest.mark.asyncio
async def test_a_targeted_batch_attests_only_to_completed_tombstones(monkeypatch, held):
    repo = _Store()

    async def batch(_repo, org, ns, _paths, **_kw):
        capture_written_rows(
            "code_files",
            [{"org": org, "namespace": ns, "path": "a.py", "version": 7, "tombstoned_at": True}],
        )
        return held

    monkeypatch.setattr(code_backfill, "_held_batch", batch)
    run = code_backfill._Run(
        repo,
        repo_config(),
        argparse.Namespace(paths_file="paths"),
        "o",
        "n",
        "f" * 40,
        "model",
        None,
        None,
        asyncio.Semaphore(1),
    )
    assert await run.batch(["a.py", "unread.py"]) == held
    expected = set() if held else {RetiredRow("a.py", "code_files", "", "", "", 7)}
    assert repo.repair_evidence == expected


def _harness(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, paths: list[str]
) -> tuple[_Store, dict[str, Any]]:
    """`_backfill` on a stubbed store and checkout; `plan` says which batch or pass
    is interrupted, and records the batches and edge passes that ran."""
    from server.code.app.index import bootstrap, denylist
    from server.code.store import index

    store = _Store()
    plan: dict[str, Any] = {
        "fail_batch": None,
        "fail_edges": False,
        "edge_errors": 0,
        "unwritten": {},  # a batch's first path -> the rows its failed write left out
        "edge_unwritten": {},
        "batches": [],
        "edges": 0,
    }
    cfg = repo_config(org="acme", namespace="code-x", git_dir=str(tmp_path))

    async def _noop(*_a: object, **_k: object) -> None:
        return None

    async def _head(*_a: object) -> str:
        return "f" * 40

    async def _paths(
        _cfg: object, args: argparse.Namespace, _head: str
    ) -> tuple[list[str], list[str] | None]:
        return list(paths), None if getattr(args, "paths_file", "") else list(paths)

    async def _batch(_repo: Any, _org: str, _ns: str, chunk: list[str], **k: Any) -> str:
        if chunk[0] == plan["fail_batch"]:
            raise _Interrupted(chunk[0])
        plan["batches"].append(chunk[0])
        k["counters"]["files"] += len(chunk)
        code_backfill.count_unwritten(k["counters"], plan["unwritten"].get(chunk[0], {}))
        return ""

    async def _edges(*_a: object, **_k: object) -> dict[str, int]:
        if plan["fail_edges"]:
            raise _Interrupted("edge pass")
        plan["edges"] += 1
        counters = {"files": len(paths), "edges": 0, "errors": plan["edge_errors"]}
        code_backfill.count_unwritten(counters, plan["edge_unwritten"])
        return counters

    monkeypatch.setattr(index, "CodeRepo", store)
    monkeypatch.setattr(code_backfill, "_repo_cfg", lambda _a: cfg)
    monkeypatch.setattr(code_backfill, "connect_code_plane", _noop)
    monkeypatch.setattr(code_backfill, "_backfill_head", _head)
    monkeypatch.setattr(code_backfill, "_backfill_paths", _paths)
    monkeypatch.setattr(code_backfill, "_held_batch", _batch)
    monkeypatch.setattr(code_backfill, "_second_edge_pass", _edges)
    monkeypatch.setattr(code_backfill, "_close_index", _noop)
    monkeypatch.setattr(denylist, "load_denylist", _noop)
    monkeypatch.setattr(bootstrap, "record_backfill_stamps", _noop)
    monkeypatch.setattr("sys.argv", ["loom", "code", "backfill", "--namespace", "code-x"])
    return store, plan


def _backfill(**kw: Any) -> int:
    base: dict[str, Any] = {
        "org": "acme",
        "namespace": "code-x",
        "phase": "index",
        "embed": False,
        "paths_file": "",
        "limit": 0,
        "concurrency": 2,
        "workers": 1,
        "edges_second_pass": False,
        "no_edges_second_pass": False,
        "dialect_folder_pass": False,
        "embedding_model_suffix": "",
    }
    base.update(kw)
    return asyncio.run(code_backfill._backfill(argparse.Namespace(**base)))


_PATHS = [f"f{i}.py" for i in range(450)]  # one process cuts them every 113 files


def test_a_first_backfill_interrupted_in_its_index_phase_gets_its_edge_pass_on_resume(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    plan["fail_batch"] = "f113.py"
    with pytest.raises(_Interrupted):
        _backfill()
    assert store.state["backfill_cursor:index"] == "113"
    plan["fail_batch"] = None
    assert _backfill() == 0  # resumed at 113
    assert plan["batches"] == ["f0.py", "f113.py", "f226.py", "f339.py"]
    assert plan["edges"] == 1
    assert store.state["backfill_edges_owed:index"] == ""
    assert store.state["git_head"] == "f" * 40


def test_a_rerun_after_an_interrupted_edge_pass_runs_the_pass(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    plan["fail_edges"] = True
    with pytest.raises(_Interrupted):
        _backfill()
    assert store.state["backfill_cursor:index"] == str(len(_PATHS))
    assert "git_head" not in store.state
    plan["fail_edges"] = False
    assert _backfill() == 0  # no batch left, the pass still owed
    assert plan["edges"] == 1
    assert store.state["git_head"] == "f" * 40


def test_declining_the_pass_clears_what_an_earlier_run_owed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    plan["fail_batch"] = "f113.py"
    with pytest.raises(_Interrupted):
        _backfill()
    plan["fail_batch"] = None
    assert _backfill(no_edges_second_pass=True) == 0
    assert plan["edges"] == 0
    assert store.state["backfill_edges_owed:index"] == ""


def _sized_host(monkeypatch: pytest.MonkeyPatch, *, cpus: int = 8) -> list[int]:
    """A host of `cpus` CPUs with memory for eight workers. With eight CPUs it sizes a
    run of `_PATHS` that embeds nothing at four workers when the run names no count.
    Returns the count each run settled on, none of them started."""
    import contextlib

    from server.core import web_workers
    from server.settings import settings

    counts: list[int] = []

    def _workers_for(args: argparse.Namespace, *_a: object) -> Any:
        counts.append(args.workers)
        return contextlib.nullcontext(None)

    monkeypatch.setattr(web_workers, "default_workers", lambda *, free: 8)
    monkeypatch.setattr(web_workers, "cpu_limit", lambda: cpus)
    monkeypatch.setattr(settings, "code_backfill_workers", 0)
    monkeypatch.setattr(code_backfill, "_workers_for", _workers_for)
    return counts


@pytest.mark.parametrize(
    ("run", "cursor"),
    [
        ({"no_edges_second_pass": True}, ""),
        ({"paths_file": "repair.txt"}, ""),
        ({}, "113"),  # resumed, no pass recorded
    ],
    ids=["declined", "repair", "resumed"],
)
def test_a_run_sized_from_the_host_gains_no_edge_pass(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, run: dict[str, Any], cursor: str
) -> None:
    """Workers write batches side by side, which owes the pass; one process does not."""
    store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    store.state["backfill_cursor:index"] = cursor
    counts = _sized_host(monkeypatch)
    assert _backfill(workers=None, **run) == 0
    assert counts == [1] and plan["edges"] == 0
    assert not store.state.get("backfill_edges_owed:index")


def test_a_pass_recorded_by_a_sized_run_cannot_be_declined_by_the_next(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    """The interrupted run wrote batches side by side, so the pass is owed whatever the
    next run's flags say, and a run that runs the pass anyway is sized from the host."""
    store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    counts = _sized_host(monkeypatch)
    plan["fail_batch"] = "f29.py"  # four workers cut 450 files every 29
    with pytest.raises(_Interrupted):
        _backfill(workers=None)
    assert store.state["backfill_edges_owed:index"] == "workers"
    plan["fail_batch"] = None
    assert _backfill(workers=None, no_edges_second_pass=True) == 0
    assert counts == [4, 4] and plan["edges"] == 1
    assert store.state["backfill_edges_owed:index"] == ""


def test_a_file_that_fails_in_the_edge_pass_does_not_keep_the_pass_owed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    """A file whose edges-only ingest raises is counted as an error, inside what a run
    of this size may fail. A pass that ran to its end with it is done, whatever raised:
    one that always fails would otherwise keep the pass owed by every later run. So
    the next run can decline the pass and stay in one process."""
    store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    counts = _sized_host(monkeypatch)
    plan["edge_errors"] = 1
    assert _backfill(workers=None) == 0  # batches written side by side: owed "workers"
    assert plan["edges"] == 1
    assert store.state["backfill_edges_owed:index"] == ""
    assert _backfill(workers=None, no_edges_second_pass=True) == 0
    assert counts == [4, 1] and plan["edges"] == 1
    assert store.state["backfill_edges_owed:index"] == ""


@pytest.mark.parametrize(
    "run",
    [{}, {"paths_file": "repair.txt", "edges_second_pass": True}],
    ids=["first-backfill", "repair-with-the-pass"],
)
def test_a_run_that_runs_the_edge_pass_anyway_is_sized_from_the_host(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, run: dict[str, Any]
) -> None:
    _store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    counts = _sized_host(monkeypatch)
    assert _backfill(workers=None, **run) == 0
    assert counts == [4] and plan["edges"] == 1


def test_a_worker_count_the_operator_set_still_owes_the_pass_the_run_declined(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    from server.settings import settings

    _store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    counts = _sized_host(monkeypatch)
    assert _backfill(workers=4, no_edges_second_pass=True) == 0
    monkeypatch.setattr(settings, "code_backfill_workers", 2)
    assert _backfill(workers=None, no_edges_second_pass=True) == 0
    assert counts == [4, 2] and plan["edges"] == 2


_REPORT = f"backfill at {'f' * 12}: failed writes left up to "
_RERUN = "re-run to write them (rows already in the index are kept): "
_COMMAND = "loom code backfill --namespace code-x"


def test_a_failed_index_write_stops_the_run_at_its_batch_and_names_the_rows(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """The failed write raised inside a stage that logs it, so no file counts as an
    error; the rows it dropped are the only record. The next batch's write would fail
    too, and that batch never starts."""
    store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    plan["unwritten"] = {
        "f113.py": {"code_edges": 5, "code_files": 2},
        "f226.py": {"code_edges": 9},
    }
    assert _backfill() == 1
    assert plan["batches"] == ["f0.py", "f113.py"] and plan["edges"] == 0
    assert capsys.readouterr().err.splitlines() == [
        "backfill stopped at 113/450: a write failed",
        _REPORT + "7 rows out of the index (index phase: code_edges 5, code_files 2)",
        _RERUN + _COMMAND,
    ]
    # the run ends as a held one does: no watermark, the cursor before that batch
    assert "git_head" not in store.state
    assert store.state["backfill_cursor:index"] == "113"
    plan["unwritten"] = {}
    assert _backfill() == 0
    assert plan["batches"] == ["f0.py", "f113.py", "f113.py", "f226.py", "f339.py"]
    assert plan["edges"] == 1
    assert store.state["git_head"] == "f" * 40
    assert capsys.readouterr().err == ""


def test_a_failed_edge_pass_write_stops_the_run_and_leaves_the_pass_owed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    store, plan = _harness(monkeypatch, tmp_path, _PATHS)
    plan["edge_unwritten"] = {"code_edges": 3}
    assert _backfill() == 1
    assert capsys.readouterr().err.splitlines() == [
        _REPORT + "3 rows out of the index (second edge pass: code_edges 3)",
        _RERUN + _COMMAND,
    ]
    # no watermark; the index phase is written, so the re-run starts at the pass
    assert "git_head" not in store.state
    assert store.state["backfill_cursor:index"] == "450"
    assert store.state["backfill_edges_owed:index"] == "first-backfill"
    plan["edge_unwritten"] = {}
    assert _backfill() == 0
    assert plan["batches"] == ["f0.py", "f113.py", "f226.py", "f339.py"] and plan["edges"] == 2
    assert store.state["backfill_edges_owed:index"] == ""
    assert store.state["git_head"] == "f" * 40


def test_rows_a_failed_write_left_out_fail_the_recorded_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The run's `loom.worker_status` row when no file failed and a write did."""
    from server.workers import status_store

    recorded: dict[str, Any] = {}

    async def _record(worker: str, **row: Any) -> None:
        recorded.update(row, worker=worker)

    async def _noop(*_a: object, **_k: object) -> None:
        return None

    monkeypatch.setattr(status_store, "record_manual_pass", _record)
    monkeypatch.setattr(code_backfill, "_compact_after_bulk", _noop)
    monkeypatch.setattr(code_backfill, "_republish_counts", _noop)
    counters = code_backfill.index_counters() | {"files": 200}
    code_backfill.count_unwritten(counters, {"code_edges": 5, "code_files": 2})
    asyncio.run(
        code_backfill._close_index(None, counters, "acme", "code-x", "m", 0.0, "f" * 40, "backfill")
    )
    # the row as it is written: 200 files done, 7 rows left out, so not `ok`
    assert (recorded["worker"], recorded["namespace"]) == ("code_ingest", "code-x")
    assert (recorded["items_done"], recorded["partial_failures"]) == (200, 7)
    assert recorded["status"] == "partial"
