"""bench/upstream_note_cost.py: the reads' verdict, the run's exit code and the fixture's
namespaces, on canned answers: no server."""

from __future__ import annotations

import argparse
import asyncio
import json
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from pathlib import Path
from typing import Any

import pytest

from bench import upstream_note_cost as unc

# What each read answers when it carries the notes, and when it does not.
NOTED: dict[str, dict[str, Any]] = {
    "memory.get": {"found": True, "upstream_changes": [{"kind": "revised"}]},
    "memory.search": {"results": [{"memory_key": "dep/0000", "upstream_changed": True}]},
    "memory.health": {"staleness": {"upstream_edges": True, "upstream_flagged": 3}},
    "namespace.worklist": {"entries": [{"kind": "upstream_changed"}]},
}
BARE: dict[str, dict[str, Any]] = {
    "memory.get": {"found": True},
    "memory.search": {"results": [{"memory_key": "dep/0000"}]},
    "memory.health": {"staleness": {"upstream_edges": False, "upstream_flagged": 0}},
    "namespace.worklist": {"entries": []},
}
READ = {"statements": 2.0, "rows": 10.0, "edge_rows": 5.0, "ch_ms": 1.0, "projections": []}
# Every call goes through the patched `_call`.
NO_HTTP: Any = None


def _args(tmp_path: Path, **over: Any) -> argparse.Namespace:
    values = {"org": "acme", "calls": 3, "writer_interval_ms": 100.0}
    return argparse.Namespace(**values | {"out": str(tmp_path / "out.json")} | over)


def _read(op: str) -> unc.Read:
    return next(read for read in unc.reads(10) if read.op == op)


def _server(
    monkeypatch: pytest.MonkeyPatch,
    *,
    ms: dict[tuple[str, str], float] | None = None,
    answers: dict[str, dict[str, Any]] | None = None,
) -> list[tuple[str, dict[str, Any]]]:
    """`_call` answering a call to `(op, namespace)` after `ms` of it (10 by default):
    `notes` with `answers` (the notes), the other namespaces without notes. The calls
    sent, in order."""
    sent: list[tuple[str, dict[str, Any]]] = []

    def call(http: Any, op: str, body: dict[str, Any]) -> tuple[float, str, dict[str, Any]]:
        ns = body["namespace"]
        sent.append((op, body))
        answer = (answers or NOTED)[op] if ns == unc.NOTES else BARE[op]
        return (ms or {}).get((op, ns), 10.0), f"r-{len(sent)}", answer

    monkeypatch.setattr(unc, "_call", call)
    return sent


def _reads_of(op: str, request_ids: list[str]) -> dict[str, Any]:
    return dict(READ)


def test_a_read_over_its_bound_is_over(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    get = _read("memory.get")
    slow = {("memory.get", unc.NOTES): 26.0, ("memory.get", unc.UNCOUNTED): 12.0}
    sent = _server(monkeypatch, ms=slow)
    asked: list[tuple[str, list[str]]] = []

    def reads_of(op: str, request_ids: list[str]) -> dict[str, Any]:
        asked.append((op, request_ids))
        return dict(READ)

    row = unc._measure(_args(tmp_path), NO_HTTP, "alone", get, reads_of)

    assert (row["over"], row["untreated"]) == (True, 0)
    assert row[unc.NOTES]["p99_ms"] == 26.0
    # Each namespace's added p99 is over the baseline's.
    assert row[unc.NOTES]["added_p99_ms"] == 16.0
    assert row[unc.UNCOUNTED]["added_p99_ms"] == 2.0
    assert "added_p99_ms" not in row[unc.BASELINE]
    # One call to each namespace in turn, and each namespace's statements looked up by
    # its own requests.
    assert [(op, body["namespace"]) for op, body in sent] == [
        ("memory.get", ns) for _ in range(3) for ns in unc.NAMESPACES
    ]
    assert asked == [("memory.get", [f"r-{i}" for i in range(start, 10, 3)]) for start in (1, 2, 3)]
    # At the bound is inside it, and a slow namespace without notes is never over.
    _server(monkeypatch, ms={("memory.get", unc.NOTES): 25.0, ("memory.get", unc.UNCOUNTED): 99})
    assert unc._measure(_args(tmp_path), NO_HTTP, "alone", get, _reads_of)["over"] is False


@pytest.mark.parametrize(
    ("op", "answer"),
    [
        ("memory.get", {"found": False}),
        ("memory.search", {"results": [{"memory_key": "dep/0000", "upstream_changed": False}]}),
        ("namespace.worklist", {"entries": [{"kind": "stale"}]}),
        ("memory.health", {"staleness": {"upstream_edges": False, "upstream_flagged": 0}}),
        # A count that failed answered without its notes, though the namespace has edges.
        ("memory.health", {"staleness": {"upstream_edges": True, "upstream_flagged": None}}),
    ],
)
def test_a_read_in_notes_without_its_notes_is_untreated(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, op: str, answer: dict[str, Any]
) -> None:
    _server(monkeypatch, answers=NOTED | {op: answer})

    row = unc._measure(_args(tmp_path), NO_HTTP, "alone", _read(op), _reads_of)

    assert (row["over"], row["untreated"]) == (False, 3)


def test_a_count_cut_at_zero_carries_its_notes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cut = {"staleness": {"upstream_edges": True, "upstream_flagged": 0}}
    _server(monkeypatch, answers=NOTED | {"memory.health": cut})

    row = unc._measure(_args(tmp_path), NO_HTTP, "alone", _read("memory.health"), _reads_of)

    assert row["untreated"] == 0


def _store(monkeypatch: pytest.MonkeyPatch, dependents: int) -> None:
    """A store holding `dependents` linked memories, whose statements read `READ`."""

    @contextmanager
    def clickhouse() -> Iterator[tuple[Any, asyncio.AbstractEventLoop]]:
        loop = asyncio.new_event_loop()
        try:
            yield None, loop
        finally:
            loop.close()

    async def linked(ch: Any, org: str) -> int:
        return dependents

    async def reads_of(ch: Any, op: str, request_ids: list[str]) -> dict[str, Any]:
        return dict(READ)

    monkeypatch.setattr(unc, "_clickhouse", clickhouse)
    monkeypatch.setattr(unc, "_dependents", linked)
    monkeypatch.setattr(unc, "_reads_of", reads_of)
    monkeypatch.setattr(unc, "_writer", lambda *args: nullcontext())


def test_the_run_exits_1_on_a_read_over_its_bound_or_untreated(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _store(monkeypatch, dependents=2)
    sent = _server(monkeypatch)
    args = _args(tmp_path, dependents=1_000)

    assert unc._run(args, NO_HTTP) == 0
    out = json.loads(Path(args.out).read_text())
    assert out["dependents"] == 2
    assert [(r["mode"], r["op"]) for r in out["results"]] == [
        (mode, read.op) for mode in ("alone", "writer") for read in unc.reads(2)
    ]
    # memory.get reads the dependents the store holds, whatever `--dependents` says.
    assert {body["memory_key"] for op, body in sent if op == "memory.get"} == {
        "dep/0000",
        "dep/0001",
    }

    _server(monkeypatch, ms={("namespace.worklist", unc.NOTES): 3_000.1})
    assert unc._run(args, NO_HTTP) == 1
    _server(monkeypatch, answers=NOTED | {"memory.search": BARE["memory.search"]})
    assert unc._run(args, NO_HTTP) == 1


def test_a_run_without_the_fixture_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _store(monkeypatch, dependents=0)
    sent = _server(monkeypatch)

    with pytest.raises(unc.HarnessError, match="run --build first"):
        unc._run(_args(tmp_path), NO_HTTP)
    assert sent == []


def test_the_fixture_namespaces_are_named_from_the_edges() -> None:
    def names(edges: int, other_edges: int) -> list[str]:
        return unc.fixture_namespaces(argparse.Namespace(edges=edges, other_edges=other_edges))

    assert names(1_000_000, 0) == ["notes", "uncounted", "baseline"]
    assert names(1_000_000, 1_000_000) == ["notes", "uncounted", "baseline", "other-000"]
    assert names(1_000_000, 2_500_000)[3:] == ["other-000", "other-001", "other-002"]
