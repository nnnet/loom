"""bench/run_coordination_seed.py: the live-state rows it writes are whole rows of the
table, each with its own version, spread over the namespaces and repositories asked for;
the check rows are whole rows too, with failing streaks and requirements, inside the
window the server clamps `ran_at` to; the intent rows are whole rows inside the table's
TTL; the link rows are whole rows of one repository, each commit resolved with its pending
row moved, the pending ones recent; the ledger rows are whole rows, each namespace's
merging into its own branch, some changing the shared file; and the board's seed and the
labels it reads the query log by, on clickhouse-local."""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from bench import run_coordination_seed as seed
from bench.run_coordination_seed import (
    _LEDGER_SHARED,
    check_rows,
    intent_rows,
    ledger_rows,
    link_rows,
    state_rows,
)
from server.code.store.run_links import RUN_LINK_COLUMNS
from server.core.datetimes import naive_utc_now_ms
from server.tasks.store import run_checks
from server.tasks.store import run_intents as intent_store
from server.tasks.store import run_state as state_store
from server.tasks.store import runs as runs_store
from server.tasks.store.run_checks import RUN_CHECK_COLUMNS
from server.tasks.store.run_intents import RUN_INTENT_COLUMNS
from server.tasks.store.run_state import RUN_STATE_COLUMNS
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

NOW = datetime(2026, 6, 1, 12, 0, 0)


def test_every_row_carries_every_column_and_its_own_version() -> None:
    rows = state_rows("o", 40, 4, 3, 10, now=NOW)
    assert all(set(r) == set(RUN_STATE_COLUMNS) for r in rows)
    assert len({r["version"] for r in rows}) == len(rows)
    assert len({r["run_id"] for r in rows}) == len(rows)


def test_rows_spread_over_namespaces_and_repositories_and_the_first_are_active() -> None:
    rows = state_rows("o", 40, 4, 3, 10, now=NOW)
    assert {r["namespace"] for r in rows} == {"ns-0", "ns-1", "ns-2", "ns-3"}
    assert len({r["repo_id"] for r in rows}) == 3
    assert [r["status"] for r in rows].count("active") == 10
    closed = [r for r in rows if r["status"] != "active"]
    assert all(r["closed_at"] is not None for r in closed)


def test_a_run_that_never_reported_has_no_live_signal() -> None:
    silent = [r for r in state_rows("o", 8, 1, 1, 8, now=NOW) if r["live_signal_at"] is None]
    assert silent and all(r["turn_open"] is None and r["signal_seq"] == 0 for r in silent)


def test_every_row_is_inside_the_tables_ttl() -> None:
    rows = state_rows("o", 5000, 4, 3, 100, now=NOW)
    assert all(NOW - r["updated_at"] < timedelta(days=30) for r in rows)


def test_every_check_row_carries_every_column_inside_the_clamp_window() -> None:
    rows = check_rows("o", 30, 4, 12, now=NOW)
    assert len(rows) == 360
    assert all(set(r) == set(RUN_CHECK_COLUMNS) for r in rows)
    assert len({r["check_id"] for r in rows}) == len(rows)
    assert {r["namespace"] for r in rows} == {"ns-0", "ns-1", "ns-2", "ns-3"}
    assert all(timedelta(0) < NOW - r["ran_at"] < timedelta(days=30) for r in rows)


def test_a_run_reports_a_few_names_with_failing_streaks_and_requirements() -> None:
    rows = [r for r in check_rows("o", 3, 1, 24, now=NOW) if r["run_id"] == "run-00000000"]
    assert len({r["name"] for r in rows}) == 3
    assert {"fail", "pass", "skipped", "error"} <= {r["result"] for r in rows}
    assert any(r["requirement"] for r in rows) and any(not r["requirement"] for r in rows)


def test_every_intent_row_carries_every_column_inside_the_ttl() -> None:
    """An AggregatingMergeTree reads a column a row leaves out as its default, and a row
    past the 30-day TTL would be dropped before a read: the finished runs of every day
    asked for are inside it."""
    states, rows = intent_rows("o", "aaaaaaaaaa", 3, 4, 30, now=NOW)
    assert len(states) == 3 + 30 * 50
    assert len(rows) == 3 * 4 + 30 * 50 * 40
    assert all(set(r) == set(RUN_INTENT_COLUMNS) for r in rows)
    assert all(timedelta(0) <= NOW - r["last_seen"] < timedelta(days=30) for r in rows)
    assert {r["kind"] for r in rows if r["run_id"].startswith("done-")} == {"radius"}


def test_every_link_row_carries_every_column_and_each_commit_is_resolved() -> None:
    rows = link_rows("o", 20, 4, 5, now=NOW, days=365, pending=7)
    assert len(rows) == 20 * 5 * 2 + 7
    assert all(set(r) == set(RUN_LINK_COLUMNS) for r in rows)
    # The bare 10-hex id the server stores (`repo_id_of_entry`), not the `repo:` tag.
    (repo_id,) = {r["repo_id"] for r in rows}
    assert re.fullmatch(r"[0-9a-f]{10}", repo_id), repo_id
    assert all(len(r["sha"]) == 40 for r in rows)
    by_sha: dict[str, set[tuple[str, bool]]] = {}
    for r in rows:
        by_sha.setdefault(r["sha"], set()).add((r["state"], r["pr_number"] == 0))
    resolved = [v for v in by_sha.values() if len(v) == 2]
    assert len(resolved) == 100
    assert all(v == {("linked", False), ("moved", True)} for v in resolved)
    pend = [r for r in rows if r["state"] == "pending"]
    assert len(pend) == 7 and all(r["pr_number"] == 0 for r in pend)
    assert all(NOW - r["recorded_at"] < timedelta(days=30) for r in pend)
    assert all(NOW - r["recorded_at"] < timedelta(days=365) for r in rows)


def _ledger_columns() -> set[str]:
    schema = (Path(__file__).resolve().parents[2] / "schemas/schema.sql").read_text()
    body = re.search(
        r"CREATE TABLE IF NOT EXISTS loom\.code_pr_history\s*\((.*?)\n\)\nENGINE", schema, re.S
    )
    assert body is not None
    return set(re.findall(r"^\s+`([^`]+)` ", body.group(1), re.M))


def test_every_ledger_row_carries_every_column_and_merges_into_its_namespaces_branch() -> None:
    rows = ledger_rows("o", 200, 4, now=NOW, days=365)
    assert len(rows) == 200
    assert all(set(r) == _ledger_columns() for r in rows)
    assert len({r["pr_number"] for r in rows}) == 200
    assert all(len(r["merge_commit_sha"]) == 40 for r in rows)
    assert {r["namespace"] for r in rows} == {"ns-0", "ns-1", "ns-2", "ns-3"}
    assert all(
        r["target_branch"]
        == ("main" if r["namespace"] == "ns-0" else "release/" + r["namespace"][3:])
        for r in rows
    )
    assert sum(_LEDGER_SHARED in r["files"] for r in rows) == 4
    assert all(timedelta(0) < NOW - r["merged_at"] < timedelta(days=365) for r in rows)


_LOCAL = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse not installed")


@_LOCAL
@pytest.mark.asyncio
async def test_the_board_seed_writes_history_live_intents_and_run_rows(tmp_path: Path) -> None:
    """The history spreads over the repositories and the days the TTL keeps, every
    active run holds 25 rows of today on its repository, a few of them on files and
    symbols many runs share, and every live-state row has its run row."""
    ch = KeptCH(tmp_path, ddl("run_intents"), ddl("run_state"), ddl("agent_runs"))
    now = naive_utc_now_ms()
    states = state_rows("o", 40, 4, 2, 10, now=now)
    await ch.insert("loom.run_state", states)
    repo_ids = sorted({str(r["repo_id"]) for r in states})
    history = {"org": "o", "repo_ids": repo_ids, "namespaces": 4, "rows": 2000}
    await ch.execute(seed._HISTORY_SQL, history)
    await ch.execute(seed._LIVE_INTENTS_SQL, {"org": "o"})
    await ch.execute(seed._RUN_ROWS_SQL, {"org": "o"})
    old = await ch.query_one(
        "SELECT count() AS n, uniqExact(repo_id) AS repos, min(last_seen) AS oldest, "
        "groupUniqArray(kind) AS kinds FROM loom.run_intents WHERE startsWith(run_id, 'done-')"
    )
    assert (old["n"], old["repos"], sorted(old["kinds"])) == (2000, 2, ["path", "radius", "symbol"])
    assert timedelta(days=28) < now - old["oldest"] < timedelta(days=30)
    live = await ch.query_all(
        "SELECT run_id, count() AS n, countIf(startsWith(path, 'src/hot/')) AS hot, "
        "countIf(startsWith(symbol, 'pkg.hot.')) AS hot_symbols FROM loom.run_intents "
        "WHERE startsWith(run_id, 'run-') GROUP BY run_id"
    )
    assert len(live) == 10
    assert all((r["n"], r["hot"], r["hot_symbols"]) == (25, 2, 1) for r in live)
    heads = await ch.query_one("SELECT count() AS n FROM loom.agent_runs FINAL")
    assert heads["n"] == 40


class _Sent:
    """A client that answers nothing and keeps every statement sent."""

    def __init__(self) -> None:
        self.sql: list[str] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self.sql.append(sql)
        return []


@_LOCAL
@pytest.mark.asyncio
async def test_each_statement_of_a_board_call_is_labelled_by_its_kind(tmp_path: Path) -> None:
    sent = _Sent()
    pairs = [("n", "r1")]
    await state_store.namespace_states(sent, "o", ["n"])
    await state_store.repo_states(sent, "o", ["aaaaaaaaaa"], exclude_nss=["n"])
    await state_store.states_of(sent, "o", pairs)
    await runs_store.run_heads(sent, "o", pairs)
    await run_checks.summaries(sent, "o", pairs)
    await intent_store.contested(sent, "o", ["aaaaaaaaaa"], ["n"], presence_arm=True)
    await intent_store.path_counts(sent, "o", [("n", "r1", "aaaaaaaaaa")], since=NOW)
    ch = KeptCH(tmp_path)
    labels = [
        (
            await ch.query_one(
                f"SELECT {seed._STATEMENT_LABEL} AS label FROM (SELECT {{q:String}} AS query)",
                {"q": sql},
            )
        )["label"]
        for sql in sent.sql
    ]
    assert sorted(labels) == sorted(
        [
            "fleet",
            "presence",
            "states_of",
            "run_heads",
            "check_summaries",
            "contested_paths",
            "contested_symbols",
            "path_counts",
        ]
    )
