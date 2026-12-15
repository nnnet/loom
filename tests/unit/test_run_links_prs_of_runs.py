"""`run_links.prs_of_runs`: each run's PRs in a repository, oldest link first, keyed by
`(namespace, run_id)` because a run id is unique only within its namespace."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import pytest

from server.code.app import run_links
from tests.unit.ch_fake import RecordingCH

T = datetime(2030, 3, 1, 12, 0)
REPO = "abc1234567"


def _marker(namespace: str, pr: int, minutes: int, source: str = "explicit") -> dict[str, Any]:
    """The marker of run r1 in `namespace` on `pr`, recorded `minutes` after T."""
    return {
        "pr_number": pr,
        "namespace": namespace,
        "run_id": "r1",
        "branch": "feat/x",
        "source": source,
        "merged_at": None,
        "recorded_at": T + timedelta(minutes=minutes),
    }


def _ch(monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, Any]]) -> RecordingCH:
    return (
        RecordingCH()
        .on("FROM loom.code_run_links FINAL", rows)
        .install(monkeypatch, "server.code.app.run_links")
    )


@pytest.mark.asyncio
async def test_one_run_id_in_two_namespaces_is_two_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _ch(monkeypatch, [_marker("a", 9, 3), _marker("b", 4, 2), _marker("a", 7, 1)])
    pairs = [("a", "r1"), ("b", "r1"), ("a", "r1")]
    found = await run_links.prs_of_runs("o", REPO, pairs)
    assert found == {
        ("a", "r1"): [(7, T + timedelta(minutes=1)), (9, T + timedelta(minutes=3))],
        ("b", "r1"): [(4, T + timedelta(minutes=2))],
    }
    # A repeated pair is bound once.
    (read,) = ch.statements("FROM loom.code_run_links FINAL")
    assert read.params["pairs"] == [("a", "r1"), ("b", "r1")]


@pytest.mark.asyncio
async def test_explicit_only_leaves_trailer_markers_out(monkeypatch: pytest.MonkeyPatch) -> None:
    _ch(monkeypatch, [_marker("a", 7, 1), _marker("a", 50, 2, source="trailer")])
    assert await run_links.prs_of_runs("o", REPO, [("a", "r1")], explicit_only=True) == {
        ("a", "r1"): [(7, T + timedelta(minutes=1))]
    }
    found = await run_links.prs_of_runs("o", REPO, [("a", "r1")])
    assert [pr for pr, _ in found[("a", "r1")]] == [7, 50]


@pytest.mark.asyncio
async def test_no_repository_or_no_pair_reads_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    ch = _ch(monkeypatch, [_marker("a", 7, 1)])
    assert await run_links.prs_of_runs("o", "", [("a", "r1")]) == {}
    assert await run_links.prs_of_runs("o", REPO, []) == {}
    assert ch.calls == []
