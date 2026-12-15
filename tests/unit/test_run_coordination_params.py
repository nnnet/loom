"""Every list a run read binds stays within one bound field at its scale limit.

ClickHouse refuses a bound parameter over 128 KiB and Loom slices a list at
`FIELD_BYTES`. Each statement here is called through its store function, with a
recording client, at the largest list it is given, and every list field it binds
must fit one field. A slice is cut short only by a LIMIT below the elements it holds,
so each statement's LIMIT is checked against the rows one slice can return.
"""

from __future__ import annotations

import asyncio
import re
from datetime import datetime
from typing import Any

import pytest

from server.code.domain.run_links import COMMITS_PER_CALL
from server.code.store import run_links as run_links_store
from server.core.ch_params import FIELD_BYTES, chunks, format_bind_value
from server.core.repo_base import query_all_sliced
from server.memory.store import records
from server.tasks.api.models_run import RunActiveInput
from server.tasks.app import run_active
from server.tasks.domain.run_states import (
    BRANCH_CHARS,
    CHECK_ID_CHARS,
    CHECKS_PER_CALL,
    TASK_ID_CHARS,
)
from server.tasks.store import questions, run_checks, run_intents, run_state
from server.tasks.store import repo as task_repo
from server.tasks.store import runs as runs_store
from tests.unit.ch_fake import RecordingCH

# 5,000 runs of 128-character ids in one namespace: a fleet read at its scale limit.
PAIRS = [("team-namespace", f"{i:0128d}") for i in range(5_000)]
RUN_IDS = [run_id for _, run_id in PAIRS]


class _Recording:
    """Records each statement and its params; answers no rows."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self.calls.append((sql, dict(params or {})))
        return []


def _fits(value: list[Any]) -> bool:
    return len(format_bind_value(value).encode()) <= FIELD_BYTES


def _limit(sql: str) -> int:
    """The statement's last literal LIMIT."""
    return int(re.findall(r"LIMIT (\d+)", sql)[-1])


def test_run_heads_binds_every_slice_in_one_field() -> None:
    ch = _Recording()
    asyncio.run(runs_store.run_heads(ch, "o", PAIRS, concurrency=4))
    assert len(ch.calls) > 1
    assert sum(len(params["pairs"]) for _, params in ch.calls) == len(PAIRS)
    for sql, params in ch.calls:
        assert _fits(params["pairs"])
        # One row a pair: the LIMIT never cuts a slice short.
        assert len(params["pairs"]) <= _limit(sql)


def test_decision_keys_bind_every_slice_in_one_field() -> None:
    ch = _Recording()
    asyncio.run(records.decision_keys_for_runs("o", "n", RUN_IDS, per_run=50, ch=ch))
    assert len(ch.calls) > 1
    assert sum(len(params["rids"]) for _, params in ch.calls) == len(RUN_IDS)
    for _, params in ch.calls:
        assert _fits(params["rids"])
        # At most `per` keys a run, and the LIMIT holds every run's.
        assert params["lim"] >= params["per"] * len(params["rids"])


def test_the_decision_record_read_slices_its_keys() -> None:
    ch = _Recording()
    keys = [f"decision:{i:064d}" for i in range(2_000)]
    asyncio.run(records.active_decision_records("o", "n", keys, ch=ch))
    assert len(ch.calls) > 1
    assert [k for _, params in ch.calls for k in params["keys"]] == keys
    assert all(_fits(params["keys"]) for _, params in ch.calls)


class _Slow:
    """Answers each slice with its own values, after a pause, counting the reads that
    run at once; a slice holding `fail` raises."""

    def __init__(self, fail: str = "") -> None:
        self.running = self.most = 0
        self.fail = fail

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        part = (params or {})["ids"]
        self.running += 1
        self.most = max(self.most, self.running)
        try:
            await asyncio.sleep(0.01 if part[0] != "0" * 60 else 0.03)
            if self.fail in part:
                raise LookupError(self.fail)
            return [{"id": value} for value in part]
        finally:
            self.running -= 1


IDS = [f"{i:060d}" for i in range(5_000)]


@pytest.mark.parametrize("concurrency", [1, 4])
def test_slices_come_back_in_order_with_at_most_concurrency_at_once(concurrency: int) -> None:
    ch = _Slow()
    rows = asyncio.run(query_all_sliced(ch, "SELECT", {"ids": IDS}, "ids", concurrency=concurrency))
    assert [r["id"] for r in rows] == IDS
    assert ch.most == min(concurrency, len(list(chunks(IDS))))


def test_a_failed_slice_raises_its_own_error() -> None:
    ch = _Slow(fail=IDS[-1])
    with pytest.raises(LookupError):
        asyncio.run(query_all_sliced(ch, "SELECT", {"ids": IDS}, "ids", concurrency=4))


# 5,000 runs of 128-character ids over 20 namespaces of 64 characters: past what one
# field carries, so a statement that binds the list whole fails here.
STATE_PAIRS = [
    (f"ns{i % 20:02d}".ljust(64, "n"), f"run-{i:05d}".ljust(128, "r")) for i in range(5_000)
]


def _widest_field(ch: RecordingCH) -> int:
    """The bytes of the longest list parameter any recorded statement bound."""
    return max(
        len(format_bind_value(value).encode())
        for statement in ch.statements()
        for value in statement.params.values()
        if isinstance(value, list)
    )


def _answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return [{"run_id": run_id} for _, run_id in params.get("pairs", [])]


@pytest.mark.asyncio
async def test_states_of_binds_its_pairs_a_slice_at_a_time() -> None:
    ch = RecordingCH().on("FROM loom.run_state", _answer)
    rows = await run_state.states_of(ch, "o", STATE_PAIRS, live_within_s=3600)
    assert len(rows) == len(STATE_PAIRS), "every slice is read whole"
    assert len(ch.statements()) > 1
    assert _widest_field(ch) <= FIELD_BYTES
    assert max(len(s.params["pairs"]) for s in ch.statements()) <= run_state.STATES_LIMIT


@pytest.mark.asyncio
async def test_fetch_state_binds_no_list() -> None:
    ch = RecordingCH().on("FROM loom.run_state", [])
    await run_state.fetch_state(ch, "o", "n" * 64, "r" * 128)
    (statement,) = ch.statements()
    assert not any(isinstance(v, list) for v in statement.params.values())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pairs", [STATE_PAIRS, [("n", f"{i}") for i in range(20_000)]], ids=["long", "short"]
)
async def test_check_summaries_bind_their_pairs_a_slice_at_a_time(
    pairs: list[tuple[str, str]],
) -> None:
    """One row a run and check name: the LIMIT holds ten names for each run of a slice,
    whether its ids are long or as short as ids get."""
    ch = RecordingCH().on("FROM loom.run_checks", [])
    await run_checks.summaries(ch, "o", pairs, concurrency=4)
    statements = ch.statements()
    assert len(statements) > 1
    assert sum(len(s.params["pairs"]) for s in statements) == len(pairs)
    assert _widest_field(ch) <= FIELD_BYTES
    assert all(_limit(s.sql) >= 10 * len(s.params["pairs"]) for s in statements)


@pytest.mark.asyncio
async def test_the_check_limit_read_binds_one_calls_ids_in_one_field() -> None:
    ch = RecordingCH().on("FROM loom.run_checks", [{"n": 0, "present": 0}])
    ids = ["c" * CHECK_ID_CHARS] * CHECKS_PER_CALL
    assert await run_checks.counts(ch, "o", "n" * 64, "r" * 128, ids) == (0, 0)
    (statement,) = ch.statements()
    assert _fits(statement.params["ids"])


@pytest.mark.asyncio
async def test_the_fleet_read_binds_each_list_in_one_field() -> None:
    """run.active's widest call: 20 namespaces beside its own, 20 actors, 10 clients and
    10 repository ids, each at its longest. No list is sliced, so each binds whole."""
    widest = RunActiveInput(
        org="o",
        namespace="n" * 256,
        namespaces=[f"{i:02d}".ljust(256, "n") for i in range(20)],
        actors=[f"human:{i:02d}".ljust(256, "a") for i in range(20)],
        clients=[f"{i:02d}".ljust(64, "c") for i in range(10)],
        task_id="t" * TASK_ID_CHARS,
        closed_within_seconds=86_400,
    )
    ch = RecordingCH().on("FROM loom.run_state", [])
    await run_state.namespace_states(
        ch,
        widest.org,
        [widest.namespace, *widest.namespaces],
        closed_within_s=widest.closed_within_seconds,
        task_id=widest.task_id,
        clients=widest.clients,
        actors=widest.actors,
        repo_ids=[f"{i:010x}" for i in range(10)],
    )
    (statement,) = ch.statements()
    assert {"nss", "actors", "clients", "repo_ids"} <= set(statement.params)
    assert _widest_field(ch) <= FIELD_BYTES


# What one run.intent call can read: its 200 paths plus the definition files and callers
# the code index adds (950 files of 512-byte paths, in the run's repository and a group
# member), and its declared and touched symbols.
INTENT_FILES = [("ab"[i % 2] * 10, f"src/{i:04d}/".ljust(512, "p")) for i in range(950)]
INTENT_SYMBOLS = [f"pkg.mod{i:03d}.".ljust(300, "s") for i in range(300)]


async def _overlap_hits(ch: RecordingCH) -> tuple[list[dict[str, Any]], bool]:
    return await run_intents.overlap_hits(
        ch, "o", "a" * 10, INTENT_FILES, INTENT_SYMBOLS, ns="n", run_id="r" * 128
    )


@pytest.mark.asyncio
async def test_the_overlap_read_binds_its_files_and_symbols_a_slice_at_a_time() -> None:
    ch = RecordingCH().on("FROM loom.run_intents", [])
    await _overlap_hits(ch)
    statements = ch.statements()
    by_file = [s for s in statements if "files" in s.params]
    by_symbol = [s for s in statements if "symbols" in s.params]
    assert len(by_file) > 1 and len(by_symbol) > 1
    assert [f for s in by_file for f in s.params["files"]] == INTENT_FILES
    assert [p for s in by_symbol for p in s.params["symbols"]] == INTENT_SYMBOLS
    assert _widest_field(ch) <= FIELD_BYTES
    # One row a key, and a key holds one sliced value: a slice's own keys fit its LIMIT.
    assert all(
        len(s.params.get("files", s.params.get("symbols"))) <= run_intents.OVERLAP_ROWS
        for s in statements
    )


def _rows_a_slice(rows: int) -> Any:
    """An answer of `rows` keys to every slice of the file statement, none to the symbol
    statement's."""

    def answer(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [{"path": f"{i}"} for i in range(rows)] if "files" in params else []

    return answer


@pytest.mark.asyncio
async def test_slices_under_the_limit_are_not_cut_whatever_their_total() -> None:
    """Each slice keeps its own most recently seen keys: two slices each under the limit
    are cut nowhere, though their rows together pass it."""
    ch = RecordingCH().on("FROM loom.run_intents", _rows_a_slice(run_intents.OVERLAP_ROWS - 1))
    rows, cut = await _overlap_hits(ch)
    slices = sum("files" in s.params for s in ch.statements())
    assert slices > 1 and len(rows) == slices * (run_intents.OVERLAP_ROWS - 1)
    assert len(rows) > run_intents.OVERLAP_ROWS
    assert not cut


@pytest.mark.asyncio
async def test_a_slice_at_the_limit_is_cut() -> None:
    ch = RecordingCH().on("FROM loom.run_intents", _rows_a_slice(run_intents.OVERLAP_ROWS))
    assert (await _overlap_hits(ch))[1]


# A declared call's trunk read: its 200 paths and the files defining its symbols (250),
# 512 bytes each.
TRUNK_PATHS = [f"src/{i:04d}/".ljust(512, "p") for i in range(450)]


@pytest.mark.asyncio
async def test_the_trunk_read_binds_its_paths_a_slice_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.app.symbol import radius
    from server.code.store.index import CodeRepo

    ch = (
        RecordingCH()
        .on("toUnixTimestamp(max(merged_at))", [{"landed": 1_900_000_000}])
        .on("hasAny(files", [])
    )
    monkeypatch.setattr(radius.settings, "code_pr_history_enabled", True)
    monkeypatch.setattr(radius, "CodeRepo", lambda: CodeRepo(ch))
    await radius.trunk_changes("o", "code-acme-app", "a" * 40, TRUNK_PATHS)
    reads = ch.statements("hasAny(files")
    assert len(reads) > 1
    assert [p for s in reads for p in s.params["paths"]] == TRUNK_PATHS
    assert _widest_field(ch) <= FIELD_BYTES


# The most a resolver pass reads: one page of pending links, each its own run.
PENDING_PAIRS = STATE_PAIRS[: run_links_store.PENDING_BATCH]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pairs",
    [PENDING_PAIRS, [("n", f"{i}") for i in range(run_links_store.PENDING_BATCH)]],
    ids=["long", "short"],
)
async def test_the_markers_of_a_pending_page_bind_their_pairs_a_slice_at_a_time(
    pairs: list[tuple[str, str]],
) -> None:
    """A run holds a few markers: the LIMIT holds ten for each run of a slice."""
    ch = RecordingCH().on("FROM loom.code_run_links", [])
    await run_links_store.markers_for_runs(ch, "o", "r" * 10, pairs)
    statements = ch.statements()
    assert sum(len(s.params["pairs"]) for s in statements) == len(pairs)
    assert _widest_field(ch) <= FIELD_BYTES
    assert all(_limit(s.sql) >= 10 * len(s.params["pairs"]) for s in statements)


@pytest.mark.asyncio
async def test_the_resolvers_ledger_reads_bind_a_pending_page_in_bounded_fields() -> None:
    """A page of pending links: branch names at their bound are sliced; the shas, and the
    PRs a page can name, fit one field each."""
    from server.code.store.index import CodeRepo

    ch = RecordingCH().on("FROM loom.code_pr_history", []).on("FROM loom.code_gh_items", [])
    repo = CodeRepo(ch)  # type: ignore[arg-type]
    page = run_links_store.PENDING_BATCH
    branches = [f"{i:04d}".ljust(BRANCH_CHARS, "b") for i in range(page)]
    shas = [f"{i:040x}" for i in range(page)]
    await repo.prs_by_head_refs("o", "n", branches, datetime(2030, 1, 1))
    await repo.prs_by_head_sha("o", "n", shas)
    await repo.pr_merges("o", "n", prs=list(range(1, run_links_store.MARKERS_LIMIT + 1)), shas=shas)
    assert len(ch.statements("lower(head_ref) IN")) > 1
    assert _widest_field(ch) <= FIELD_BYTES


@pytest.mark.asyncio
async def test_a_runs_links_bind_one_calls_shas_and_a_pending_scan_no_list() -> None:
    """`record`'s read binds the shas of one call, at most `COMMITS_PER_CALL`; a run's
    own read and the pending scan bind none."""
    ch = RecordingCH().on("FROM loom.code_run_links", [])
    shas = [f"{i:064x}" for i in range(COMMITS_PER_CALL)]
    await run_links_store.link_set(ch, "o", "r" * 10, "n" * 64, "r" * 128, shas, pending=True)
    assert _widest_field(ch) <= FIELD_BYTES
    await run_links_store.for_run(ch, "o", "n" * 64, "r" * 128, "")
    await run_links_store.pending(ch, "o", "r" * 10, (datetime(2030, 1, 1), "n", "r", "s"))
    for statement in ch.statements()[1:]:
        assert not any(isinstance(v, list) for v in statement.params.values())


@pytest.mark.asyncio
async def test_a_prs_runs_bind_a_blamed_files_prs_and_shas_in_one_field() -> None:
    """A history page passes at most `MAX_PRS` PRs (`code.why` at most 5), `code.why` at
    most `MAX_UNMAPPED_COMMITS` unmapped commits, and a PR sync a page of PR numbers: 500 of
    each bind in one field."""
    ch = RecordingCH().on("FROM loom.code_run_links", [])
    prs = list(range(1, 501))
    await run_links_store.for_prs(ch, "o", "r" * 10, prs)
    await run_links_store.direct_for_shas(ch, "o", "r" * 10, [f"{i:040x}" for i in range(500)])
    await run_links_store.markers_for_prs(ch, "o", "r" * 10, prs)
    assert len(ch.statements()) == 3
    assert _widest_field(ch) <= FIELD_BYTES
    (for_prs, _, _) = ch.statements()
    assert _limit(for_prs.sql) >= 10 * len(for_prs.params["prs"])


@pytest.mark.asyncio
async def test_the_presence_read_binds_each_list_in_one_field() -> None:
    """run.active's widest presence read: 10 named repositories and the `MY_REPOS` of the
    caller's own runs, the call's 21 namespaces, 20 actors and 10 clients, each at its
    longest. No list is sliced, so each binds whole."""
    ch = RecordingCH().on("FROM loom.run_state", [])
    await run_state.repo_states(
        ch,
        "o",
        [f"{i:010x}" for i in range(10 + run_active.MY_REPOS)],
        exclude_nss=[f"{i:02d}".ljust(256, "n") for i in range(21)],
        clients=[f"{i:02d}".ljust(64, "c") for i in range(10)],
        actors=[f"human:{i:02d}".ljust(256, "a") for i in range(20)],
    )
    (statement,) = ch.statements()
    assert {"nss", "actors", "clients", "repo_ids"} <= set(statement.params)
    assert _widest_field(ch) <= FIELD_BYTES


@pytest.mark.asyncio
async def test_the_contested_read_binds_no_run_list() -> None:
    """The board's live set can outgrow one field, so it is a subquery, never bound: the
    statements bind the listed runs' repositories (one a run, at most 500) and the call's
    namespaces."""
    ch = RecordingCH().on("FROM loom.run_intents", [])
    repo_ids = [f"{i:010x}" for i in range(500)]
    nss = [f"{i:02d}".ljust(256, "n") for i in range(21)]
    await run_intents.contested(ch, "o", repo_ids, nss, presence_arm=True)
    assert len(ch.statements()) == 2
    for statement in ch.statements():
        assert set(statement.params) == {"org", "repo_ids", "nss", "live_s"}
        assert "pairs" not in statement.sql
    assert _widest_field(ch) <= FIELD_BYTES


@pytest.mark.asyncio
async def test_the_path_counts_bind_their_runs_a_slice_at_a_time() -> None:
    """The board's widest count: 500 runs, each with its own repository, at their longest
    ids, and the shortest runs of one slice, one row each, under `PATH_COUNT_ROWS`."""
    ch = RecordingCH().on(
        "FROM loom.run_intents",
        lambda sql, params: [{"run_id": rid} for _, rid, _ in params["runs"]],
    )
    runs = [(ns, rid, f"{i:010x}") for i, (ns, rid) in enumerate(STATE_PAIRS[:500])]
    rows = await run_intents.path_counts(ch, "o", runs, since=datetime(2030, 1, 1))
    assert len(rows) == len(runs), "every slice is read whole"
    assert len(ch.statements()) > 1
    assert _widest_field(ch) <= FIELD_BYTES
    shortest = [("n", f"{i}", "0" * 10) for i in range(run_intents.PATH_COUNT_ROWS)]
    assert len(next(chunks(shortest))) < run_intents.PATH_COUNT_ROWS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "run_ids", [RUN_IDS, [f"{i}" for i in range(20_000)]], ids=["long", "short"]
)
async def test_the_open_counts_bind_their_run_ids_a_slice_at_a_time(run_ids: list[str]) -> None:
    """One row a run and question namespace, and a run holds at most six open questions:
    the LIMIT holds six for each run of a slice, whether its ids are long or short."""
    ch = RecordingCH().on("FROM loom.tasks FINAL", [])
    await questions.open_counts_by_run("o", run_ids, concurrency=4, ch=ch)
    statements = ch.statements()
    assert len(statements) > 1
    assert sorted(i for s in statements for i in s.params["run_ids"]) == sorted(run_ids)
    assert _widest_field(ch) <= FIELD_BYTES
    assert all(_limit(s.sql) >= 6 * len(s.params["run_ids"]) for s in statements)


# 5,000 tasks of 128-character inboxes: as many as the runs one fleet read lists.
TASK_PAIRS = [
    (f"inbox-{i:05d}".ljust(128, "i"), f"{i:08d}-0d4b-4f4e-9c55-6a0a3b0d1e2f") for i in range(5_000)
]


@pytest.mark.asyncio
async def test_the_task_waits_bind_whole_keys_a_slice_at_a_time() -> None:
    """Each pair is the tasks key `(inbox, task_id)`: never the id alone, which sits past
    the inbox in the key and would scan the org's tasks."""
    ch = RecordingCH().on("FROM loom.tasks FINAL", [])
    await task_repo.task_waits("o", TASK_PAIRS, concurrency=4, ch=ch)
    statements = ch.statements()
    assert len(statements) > 1
    assert sorted(tuple(p) for s in statements for p in s.params["pairs"]) == TASK_PAIRS
    assert _widest_field(ch) <= FIELD_BYTES
    assert all(len(s.params["pairs"]) <= _limit(s.sql) for s in statements)
    for statement in statements:
        assert "(inbox, task_id) IN {pairs:Array(Tuple(String, UUID))}" in statement.sql
        assert re.search(r"\btask_id\s*(=|IN\b)", statement.sql) is None


@pytest.mark.asyncio
async def test_a_task_wait_sends_only_uuid_ids_with_their_inbox() -> None:
    ch = RecordingCH().on("FROM loom.tasks FINAL", [])
    tid = "6f1c2a7e-0d4b-4f4e-9c55-6a0a3b0d1e2f"
    await task_repo.task_waits(
        "o", [("work", tid.upper()), ("work", "JIRA-7"), ("", tid), ("work", tid)], ch=ch
    )
    (statement,) = ch.statements()
    assert statement.params["pairs"] == [("work", tid)]
    await task_repo.task_waits("o", [("work", "JIRA-7")], ch=ch)
    assert len(ch.statements()) == 1, "no pair, no statement"
