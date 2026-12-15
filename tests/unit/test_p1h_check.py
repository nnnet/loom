"""scripts/gates/p1h_check.py: the read-only check of the vector indexes at cell scale.
Each named check is judged over recorded system-table and state rows, passing and failing
its pass line; the run prints every number with its pass line, exits by the worst verdict,
and with --documents reads only the document half of the cache check."""

from __future__ import annotations

import json
from typing import Any

import pytest

from scripts.gates import p1h_check as p1h
from scripts.gates.cell_reads import on_every_replica
from server.core import org_registry, pg
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index.build import MAX_PASS_SECONDS
from server.core.vectors.index.domain import IndexState
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.memory.domain.vector_index import MEMORY_INDEX
from server.settings import settings
from tests.unit import clickhouse_local
from tests.unit.pg_state_fake import FakePg, stamp

NOW_MS = 1_800_000_000_000
REFUSED_ORGS = p1h.refused_orgs  # the autouse fixture stubs it


@pytest.fixture(autouse=True)
def _cluster(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "ch_cluster", "default")
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(p1h, "refused_orgs", lambda: [])


def state(
    namespace: str = "ns",
    *,
    org: str = "acme",
    method: str = vi.HNSW,
    build: str = vi.READY,
    age_s: float = 60,
    detail: dict[str, Any] | None = None,
    reset_s: float | None = None,
    reset_reason: str = "",
    purge_s: float | None = None,
    started_s: float | None = None,
    ready_s: float | None = None,
) -> IndexState:
    """One namespace's state as the build reads it; every time an age in seconds."""
    ages = {vi.STARTED_AT: started_s, vi.READY_AT: ready_s}
    return IndexState(
        org=org,
        namespace=namespace,
        method=method,
        method_age_ms=0,
        reset=0 if reset_s is None else NOW_MS - int(reset_s * 1000),
        reset_pending=False,
        build=build,
        build_age_ms=int(age_s * 1000),
        detail=detail or {},
        ages_ms={k: int(v * 1000) for k, v in ages.items() if v is not None},
        reset_reason=reset_reason,
        purge_age_ms=None if purge_s is None else int(purge_s * 1000),
    )


# (a) ready indexes a build pass covers


def test_fresh_ready_stamps_and_passes_before_the_deadline_pass() -> None:
    # a pass runs past the 100 s budget when a batch starts just before it: not judged
    passes = [12.0, 99.5, 230.0]
    check = p1h.check_freshness([state("a", age_s=30), state("b", age_s=600)], passes, [])
    assert check.verdict == p1h.PASS
    assert "indexed namespaces 2, ready 2" in check.lines[0]


def test_a_ready_stamp_past_the_freshness_fails() -> None:
    check = p1h.check_freshness([state("a"), state("old", age_s=601)], [10.0], [])
    assert check.verdict == p1h.FAIL
    assert any("acme/old" in line for line in check.lines)


def test_a_pass_cut_at_the_worker_deadline_fails() -> None:
    check = p1h.check_freshness([state()], [10.0, MAX_PASS_SECONDS], [])
    assert check.verdict == p1h.FAIL


def test_a_stale_build_row_of_a_namespace_turned_off_is_not_judged() -> None:
    off = state("off", method=vi.BRUTE_FORCE, age_s=5000)
    assert p1h.check_freshness([state(), off], [10.0], []).verdict == p1h.PASS


def test_the_stale_rows_of_an_org_the_build_refuses_are_not_judged() -> None:
    suspended = state("ns", org="paused", age_s=5000)
    check = p1h.check_freshness([state(), suspended], [10.0], ["paused"])
    assert check.verdict == p1h.PASS
    assert "ready 1; of orgs the build refuses, not judged 1" in check.lines[0]


def test_with_the_refused_orgs_unknown_freshness_lists_the_stale_rows_unjudged() -> None:
    check = p1h.check_freshness([state(), state("old", age_s=601)], [10.0], None)
    assert check.verdict == p1h.UNMEASURED
    assert check.lines[0] == (
        "indexed namespaces 2, ready 2; the org registry could not be read; refused orgs unknown"
    )
    assert any("stale: acme/old" in line for line in check.lines)


def test_a_pass_cut_at_the_deadline_fails_with_the_refused_orgs_unknown() -> None:
    assert p1h.check_freshness([state()], [MAX_PASS_SECONDS], None).verdict == p1h.FAIL


@pytest.mark.parametrize(
    ("states", "passes"),
    [([], [10.0]), ([state(build=vi.BUILDING)], [10.0]), ([state()], [])],
)
def test_freshness_with_no_ready_index_or_no_pass_is_not_measured(
    states: list[IndexState], passes: list[float]
) -> None:
    assert p1h.check_freshness(states, passes, []).verdict == p1h.UNMEASURED


# (b) merge cost


def merge(rows: int, cpu_s: float) -> p1h.Merge:
    return p1h.Merge(replica="r1", rows=rows, seconds=cpu_s / 4, cpu_s=cpu_s)


def test_the_law_band_holds_the_measured_figures() -> None:
    low, high = p1h.law_band(p1h.LAW_ROWS)
    assert low == pytest.approx(19.64 * 0.75) and high == pytest.approx(19.64 * 1.25)
    # 0.40-0.52k CPU-s at 600k rows and 0.74-1.02k at 1M, widened by the margin
    for rows, (lo, hi) in {600_000: (396, 520), 1_000_000: (739, 1025)}.items():
        low, high = p1h.law_band(rows)
        assert low == pytest.approx(lo * 0.75, rel=0.01)
        assert high == pytest.approx(hi * 1.25, rel=0.01)


def test_merges_inside_the_band_pass_and_smaller_ones_are_recorded() -> None:
    merges = [merge(600_000, 450), merge(1_000_000, 1200), merge(2_000, 0.5)]
    check = p1h.check_merges(merges, {"r1": 16}, {}, {}, hours=24)
    assert check.verdict == p1h.PASS
    assert any("r1 16" in line for line in check.lines)
    assert any("smaller merges 1" in line for line in check.lines)


@pytest.mark.parametrize("cpu_s", [290.0, 660.0])
def test_a_merge_outside_the_band_fails(cpu_s: float) -> None:
    check = p1h.check_merges([merge(600_000, cpu_s)], {"r1": 16}, {}, {}, hours=24)
    assert check.verdict == p1h.FAIL


def test_the_largest_merges_are_listed_first() -> None:
    merges = [
        merge(rows, 19.64 * (rows / p1h.LAW_ROWS) ** 1.28)
        for rows in range(60_000, 700_000, 60_000)
    ]
    check = p1h.check_merges(merges, {}, {}, {}, hours=24)
    listed = [line for line in check.lines if line.startswith("r1:")]
    assert len(listed) == p1h.SHOWN
    assert listed[0].startswith("r1: 660,000 rows") and listed[-1].startswith("r1: 420,000 rows")


def test_merges_with_none_at_the_law_size_are_not_measured() -> None:
    check = p1h.check_merges([merge(50_000, 20.0)], {"r1": 16}, {}, {}, hours=24)
    assert check.verdict == p1h.UNMEASURED


def test_the_write_side_is_recorded_by_writer() -> None:
    parts = {"pg_batch.flush": 8640, "worker.memory_vector_index": 864}
    check = p1h.check_merges([merge(600_000, 450)], {}, parts, {"pg_batch.flush": 3}, hours=24)
    assert check.verdict == p1h.PASS
    text = "\n".join(check.lines)
    assert "pg_batch.flush 8,640 (0.1/s)" in text
    assert "worker.memory_vector_index 864 (0.01/s)" in text
    assert "failed index inserts, by writer: pg_batch.flush 3" in text


# (c) cache fit


def replica(name: str = "r1", **counts: int) -> p1h.Replica:
    fields = {
        "cache_bytes": 5 << 30,
        "held_bytes": 1 << 30,
        "up_s": 30 * 86_400,
        "graph_parts": 10,
        "searches": 100,
        "search_misses": 4,
        "build_reads": 0,
        "build_misses": 0,
    }
    return p1h.Replica(name, **{**fields, **counts})


def ready(namespace: str = "docs", graph_bytes: int = 1 << 20) -> IndexState:
    return state(namespace, detail={"graph_bytes": graph_bytes})


def test_misses_within_one_load_per_graph_part_pass() -> None:
    replicas = [replica("r1", search_misses=12), replica("r2", search_misses=0)]
    check = p1h.check_cache(replicas, churn=2, states={DOCUMENT_INDEX: [ready()]}, hours=24)
    assert check.verdict == p1h.PASS
    assert any("r1:" in line and "at most 12 graph loads" in line for line in check.lines)


def test_a_replica_that_loads_a_graph_again_fails() -> None:
    replicas = [replica("r1", search_misses=13), replica("r2")]
    check = p1h.check_cache(replicas, churn=2, states={DOCUMENT_INDEX: [ready()]}, hours=24)
    assert check.verdict == p1h.FAIL
    assert check.lines[-1] == "over: r1 (misses 13 > 12 loads)"


def test_a_cache_too_small_build_fails() -> None:
    failed = state("big", build=vi.FAILED, detail={"reason": vi.CACHE_TOO_SMALL})
    check = p1h.check_cache(
        [replica()], churn=0, states={DOCUMENT_INDEX: [ready(), failed]}, hours=24
    )
    assert check.verdict == p1h.FAIL
    assert any("acme/big" in line for line in check.lines)


def test_the_memory_build_reads_count_in_the_whole_check() -> None:
    states = {DOCUMENT_INDEX: [ready()], MEMORY_INDEX: [ready("mem")]}
    over = replica(search_misses=6, build_reads=50, build_misses=5)
    assert p1h.check_cache([over], churn=0, states=states, hours=24).verdict == p1h.FAIL
    within = replica(search_misses=6, build_reads=50, build_misses=4)
    check = p1h.check_cache([within], churn=0, states=states, hours=24)
    assert check.verdict == p1h.PASS
    assert any("memory build statements 50" in line for line in check.lines)


def test_the_bytes_a_cache_holds_are_recorded_not_judged() -> None:
    # a loaded graph outweighs its bytes on disk: a full cache missing once a part passes
    full = replica("r1", cache_bytes=50 << 20, held_bytes=49 << 20, graph_parts=1, search_misses=1)
    check = p1h.check_cache([full], churn=0, states={DOCUMENT_INDEX: [ready()]}, hours=24)
    assert check.verdict == p1h.PASS
    assert any("cache 50.0 MiB, held 49.0 MiB" in line for line in check.lines)


def test_a_replica_started_in_the_window_says_its_reads_count_from_its_start() -> None:
    replicas = [replica("r1", up_s=7200), replica("r2")]
    check = p1h.check_cache(replicas, churn=0, states={DOCUMENT_INDEX: [ready()]}, hours=24)
    r1, r2 = (next(line for line in check.lines if line.startswith(f"{r}:")) for r in ("r1", "r2"))
    assert "since its start 2.0 h ago, document searches" in r1
    assert "since its start" not in r2


@pytest.mark.parametrize(
    ("up_s", "unread"),
    [(600, "r2 (no read since its start)"), (2 * 86_400, "r2 (no read in the window)")],
)
def test_a_replica_with_graphs_and_no_read_leaves_cache_not_measured(
    up_s: int, unread: str
) -> None:
    replicas = [replica("r1"), replica("r2", up_s=up_s, searches=0, search_misses=0)]
    check = p1h.check_cache(replicas, churn=0, states={DOCUMENT_INDEX: [ready()]}, hours=24)
    assert check.verdict == p1h.UNMEASURED
    assert check.lines[-1] == f"not measured: {unread}"
    without_graphs = [replica("r1"), replica("r2", graph_parts=0, searches=0, search_misses=0)]
    check = p1h.check_cache(without_graphs, churn=0, states={DOCUMENT_INDEX: [ready()]}, hours=24)
    assert check.verdict == p1h.PASS


@pytest.mark.parametrize(
    ("replicas", "states"),
    [
        ([replica()], {DOCUMENT_INDEX: []}),
        ([replica(graph_parts=0, searches=0, search_misses=0)], {DOCUMENT_INDEX: [ready()]}),
    ],
)
def test_cache_with_no_ready_graph_or_no_read_is_not_measured(
    replicas: list[p1h.Replica], states: dict[Any, list[IndexState]]
) -> None:
    assert p1h.check_cache(replicas, churn=0, states=states, hours=24).verdict == p1h.UNMEASURED


# (d) the window after an erasure or a purge


def window(s: IndexState, hours: int = 24) -> p1h.Window | None:
    return p1h.window_of(s, NOW_MS, hours=hours)


def test_the_window_runs_from_the_event_to_the_answering_build_ready_row() -> None:
    erased = state(reset_s=600, reset_reason=vi.RESET_ERASURE, started_s=590, ready_s=200)
    assert window(erased) == p1h.Window("acme", "ns", 0, "erasure", p1h.READY_AGAIN, 400.0)


def test_a_purge_the_build_has_not_answered_leaves_the_window_open() -> None:
    # the build began before the purge: the next audit begins it again
    purged = state(purge_s=300, started_s=4000, ready_s=3800)
    assert window(purged) == p1h.Window("acme", "ns", 0, "purge", p1h.NOT_READY, 300.0)


def test_a_purge_answered_at_the_next_audit_closes_its_window() -> None:
    purged = state(purge_s=4000, started_s=500, ready_s=100)
    assert window(purged) == p1h.Window("acme", "ns", 0, "purge", p1h.READY_AGAIN, 3900.0)


def test_the_newer_of_an_erasure_and_a_purge_opens_the_window() -> None:
    both = state(reset_s=900, reset_reason=vi.RESET_ERASURE, purge_s=100, started_s=50, ready_s=10)
    w = window(both)
    assert w is not None and (w.event, w.seconds) == ("purge", 90.0)


def test_a_reset_that_is_not_an_erasure_opens_no_window() -> None:
    assert window(state(reset_s=60, reset_reason=vi.RESET_SET)) is None


@pytest.mark.parametrize(
    "older",
    [
        # an erasure ready again after 400 s, ten days ago
        state(reset_s=864_000, reset_reason=vi.RESET_ERASURE, started_s=863_990, ready_s=863_600),
        # a purge two days ago
        state(purge_s=172_800),
    ],
)
def test_an_event_before_the_hours_opens_no_window(older: IndexState) -> None:
    assert window(older) is None


@pytest.mark.parametrize(
    "rebuilt",
    [
        # an erasure ready again after 400 s, then a worn rebuild three days ago
        state(reset_s=864_000, reset_reason=vi.RESET_ERASURE, started_s=259_200, ready_s=258_800),
        # a purge two days ago, then a stale rebuild a day ago
        state(purge_s=172_800, started_s=86_400, ready_s=86_100),
    ],
)
def test_a_later_build_leaves_the_window_end_unknown(rebuilt: IndexState) -> None:
    w = window(rebuilt, hours=720)
    assert w is not None and (w.answer, w.seconds) == (p1h.UNKNOWN, None)


@pytest.mark.parametrize(("began_s", "answer"), [(899, p1h.READY_AGAIN), (901, p1h.UNKNOWN)])
def test_an_erasure_is_answered_by_a_build_begun_within_two_passes_and_an_interval(
    began_s: int, answer: str
) -> None:
    # the pass in flight at the reset read the states before it and ran to its deadline, and
    # the next one reached the namespace only at its own
    assert p1h.ANSWER_MS[vi.RESET_ERASURE] == 900_000
    erased = state(
        reset_s=2000, reset_reason=vi.RESET_ERASURE, started_s=2000 - began_s, ready_s=100
    )
    w = window(erased)
    assert w is not None and w.answer == answer
    if answer == p1h.UNKNOWN:
        assert p1h._describe(w) == (
            "erasure, its end unknown: the newest build began more than 900 s after it"
        )


def test_windows_and_rebuilds_are_recorded() -> None:
    big = state(
        "big",
        detail={"rows": 1_000_000},
        reset_s=600,
        reset_reason=vi.RESET_ERASURE,
        started_s=590,
        ready_s=200,
    )
    small = state("small", detail={"rows": 700_000}, purge_s=30, started_s=4000, ready_s=3900)
    later = state("later", purge_s=7200, started_s=60, ready_s=10, detail={"rows": 600_000})
    check = p1h.check_window(
        [big, small, later],
        NOW_MS,
        p1h.Rebuilds({"purge": 2.0, "erasure": 1.0}),
        100.0,
        50.0,
        hours=12,
    )
    assert check.verdict == p1h.RECORDED
    text = "\n".join(check.lines)
    assert "acme/big (1,000,000 rows): erasure, ready again after 400 s" in text
    assert (
        "in the window 3: ready again 1, longest 400 s; not ready again 1, longest 30 s so far; "
        "end unknown 1"
    ) in text
    assert "erasure 2.0, purge 4.0" in text
    assert "build statements 200.0 CPU-s a day; merges 100.0 CPU-s a day" in text


def test_windows_without_the_rebuild_counts_are_not_measured() -> None:
    unread = p1h.Rebuilds(None, "pass --prometheus")
    check = p1h.check_window([state()], NOW_MS, unread, 0.0, 0.0, hours=24)
    assert check.verdict == p1h.UNMEASURED
    assert any("not read (pass --prometheus)" in line for line in check.lines)


def test_a_namespace_that_holds_only_postings_rows_changes_no_check() -> None:
    """ClickHouse's build state groups every slot, so a namespace that holds only
    postings rows is an all-empty state there; Postgres's build-slot reads leave it
    out. Each check says the same of either."""
    erased = state("erased", reset_s=600, reset_reason=vi.RESET_ERASURE, started_s=590, ready_s=200)
    states = [ready(), state("old", age_s=601), erased]
    padded = [*states, *(vi.index_state({"org": "acme", "namespace": f"p{i}"}) for i in range(3))]
    replicas = [replica()]
    rebuilds = p1h.Rebuilds({"erasure": 1.0})

    def checks(of: list[IndexState]) -> list[p1h.Check]:
        return [
            p1h.check_freshness(of, [10.0], []),
            p1h.check_cache(replicas, churn=1, states={DOCUMENT_INDEX: of}, hours=24),
            p1h.check_window(of, NOW_MS, rebuilds, 1.0, 1.0, hours=24),
        ]

    assert checks(padded) == checks(states)
    assert [c.verdict for c in checks(states)] == [p1h.FAIL, p1h.PASS, p1h.RECORDED]


# The run, over a fake client


class _Result:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.column_names = list(rows[0]) if rows else []
        self.result_rows = [tuple(r.values()) for r in rows]


def state_row(namespace: str, **fields: Any) -> dict[str, Any]:
    """A row of the build's state read for a ready index of 1M rows."""
    row: dict[str, Any] = {
        "org": "acme",
        "namespace": namespace,
        "method": vi.HNSW,
        "method_age_ms": 0,
        "reset": NOW_MS - 600_000,
        "reset_pending": False,
        "build": vi.READY,
        "build_detail": json.dumps({"rows": 1_000_000, "graph_bytes": 1 << 20}),
        "build_age_ms": 30_000,
        "build_written_at": None,
        "reset_reason": vi.RESET_ERASURE,
        "purge_age_ms": None,
        "started_at_age_ms": 590_000,
        "dropped_at_age_ms": None,
        "ready_at_age_ms": 200_000,
        "audited_at_age_ms": 200_000,
        "now_ms": NOW_MS,
    }
    return {**row, **fields}


def read(
    replica: str, build: int, statements: int, misses: int, cpu_s: float = 1.0, since_start: int = 1
) -> dict[str, Any]:
    """A row of READS."""
    return {
        "replica": replica,
        "build": build,
        "since_start": since_start,
        "statements": statements,
        "misses": misses,
        "cpu_s": cpu_s,
    }


class FakeCH:
    """A raw client over a two-replica cell whose numbers pass every check. It records
    each statement with its parameters and settings."""

    def __init__(self, *, cluster_known: bool = True) -> None:
        self.cluster_known = cluster_known
        self.calls: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
        self.merges = [{"replica": "r1", "rows": 600_000, "seconds": 30.0, "cpu_s": 450.0}]
        self.passes = [{"seconds": 20.0}, {"seconds": 40.0}]
        self.reads = [read("r1", 0, 50, 3, 2.0), read("r1", 1, 1440, 2, 90.0), read("r2", 0, 40, 4)]
        self.up_s = {"r1": 30 * 86_400, "r2": 30 * 86_400}

    def query(self, sql: str, parameters: Any = None, settings: Any = None) -> _Result:
        self.calls.append((sql, dict(parameters or {}), dict(settings or {})))
        assert sql.lstrip().upper().startswith(("SELECT", "WITH")), sql
        if "clusterAllReplicas" in sql and not self.cluster_known:
            raise RuntimeError("Code: 701. DB::Exception: Requested cluster 'default' not found")
        return _Result(self.answer(sql))

    def answer(self, sql: str) -> list[dict[str, Any]]:
        if "loom.memory_vector_state" in sql:
            return [state_row("mem")]
        if "loom.chunk_vector_state" in sql:
            return [state_row("docs")]
        if "loom.worker_status" in sql:
            return self.passes
        if "system.server_settings" in sql:
            return [
                {"replica": r, "name": name, "value": value}
                for r in ("r1", "r2")
                for name, value in (
                    ("vector_similarity_index_cache_size", 5 << 30),
                    ("max_build_vector_similarity_index_thread_pool_size", 16),
                )
            ]
        if "system.metrics" in sql:
            return [
                {"replica": "r1", "bytes": 1 << 30, "up_s": self.up_s["r1"]},
                {"replica": "r2", "bytes": 1 << 29, "up_s": self.up_s["r2"]},
            ]
        if "system.parts" in sql:
            return [{"replica": "r1", "parts": 6}, {"replica": "r2", "parts": 6}]
        if "AS churn" in sql:
            return [{"churn": 2}]
        if "'MergeParts'" in sql:
            return self.merges
        if "'NewPart'" in sql:
            return [{"writer": "pg_batch.flush", "parts": 864}]
        if "Exception" in sql:
            return []
        if "system.query_log" in sql:
            return self.reads
        raise AssertionError(f"unexpected statement: {sql}")


@pytest.fixture
def prometheus(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The Prometheus queries the run sent, each answered with one purge a day."""
    sent: list[str] = []

    def query(url: str, promql: str) -> list[dict[str, Any]]:
        sent.append(promql)
        return [{"metric": {"reason": "purge"}, "value": [0, "1"]}]

    monkeypatch.setattr(p1h, "prometheus_query", query)
    return sent


def test_a_run_prints_each_check_and_exits_0_when_all_pass(
    capsys: pytest.CaptureFixture[str], prometheus: list[str]
) -> None:
    code = p1h.main(["--prometheus", "http://prom:9090", "--prometheus-job", "loom"], ch=FakeCH())
    out = capsys.readouterr().out
    assert code == 0, out
    for name in ("(a)", "(b)", "(c)", "(d)"):
        assert name in out
    assert out.rstrip().endswith("verdict PASS")
    assert prometheus == [
        'sum by (reason) (increase(loom_vector_index_builds_total{index="memory_vectors",'
        'job="loom"}[24h]))'
    ]


def test_a_prometheus_that_does_not_answer_leaves_the_windows_printed(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refused(url: str, promql: str) -> list[dict[str, Any]]:
        raise OSError("connection refused")

    monkeypatch.setattr(p1h, "prometheus_query", refused)
    assert p1h.main(["--prometheus", "http://prom:9090"], ch=FakeCH()) == 2
    out = capsys.readouterr().out
    assert "(d) the window after an erasure or a purge: NOT MEASURED" in out
    assert "acme/mem (1,000,000 rows): erasure, ready again after 400 s" in out
    assert "not read (Prometheus: OSError: connection refused)" in out


def test_freshness_leaves_out_the_orgs_the_build_refuses(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    class Stale(FakeCH):
        def answer(self, sql: str) -> list[dict[str, Any]]:
            if "loom.memory_vector_state" in sql:
                return [state_row("mem", build_age_ms=700_000)]
            return super().answer(sql)

    assert p1h.main([], ch=Stale()) == 1
    monkeypatch.setattr(p1h, "refused_orgs", lambda: ["acme"])
    assert p1h.main([], ch=Stale()) == 2
    assert "ready 0; of orgs the build refuses, not judged 1" in capsys.readouterr().out


def test_the_reads_before_a_replica_started_leave_its_misses_and_keep_their_cpu(
    capsys: pytest.CaptureFixture[str], prometheus: list[str]
) -> None:
    fake = FakeCH()
    # r2 started 2 h ago: its graphs loaded before the start loaded again after it
    fake.up_s["r2"] = 7200
    fake.reads.append(read("r2", 0, 30, 12, since_start=0))
    fake.reads.append(read("r1", 1, 100, 0, cpu_s=10.0, since_start=0))
    assert p1h.main(["--prometheus", "http://prom:9090"], ch=fake) == 0
    out = capsys.readouterr().out
    assert "held 512.0 MiB; since its start 2.0 h ago, document searches 40, misses 4;" in out
    assert "build statements 100.0 CPU-s a day" in out


def test_a_replica_restarted_after_missing_on_every_read_is_not_measured(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = FakeCH()
    # r2 missed on every search, then started 10 minutes ago and has not been read since
    fake.up_s["r2"] = 600
    fake.reads = [r for r in fake.reads if r["replica"] != "r2"]
    fake.reads.append(read("r2", 0, 400, 400, since_start=0))
    assert p1h.main(["--documents"], ch=fake) == 2
    out = capsys.readouterr().out
    assert "(c) cache fit: NOT MEASURED" in out
    assert "not measured: r2 (no read since its start)" in out


def test_the_refused_orgs_that_cannot_be_read_leave_freshness_counted(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def unreadable() -> list[str] | None:
        raise RuntimeError("this cell cannot read its org registry")

    async def no_client(ch: Any) -> None:
        return None

    monkeypatch.setattr(p1h, "refused_orgs", REFUSED_ORGS)
    monkeypatch.setattr(org_registry, "gates_locally", lambda: False)
    monkeypatch.setattr(org_registry, "work_refused", unreadable)
    monkeypatch.setattr("server.cli._ch.disconnect", no_client)
    assert p1h.main([], ch=FakeCH()) == 2
    out = capsys.readouterr().out
    assert "note: the org registry could not be read: RuntimeError: this cell cannot" in out
    assert "(a) ready indexes a build pass covers: NOT MEASURED" in out
    assert "indexed namespaces 1, ready 1; the org registry could not be read" in out


def test_every_system_table_is_read_on_every_replica() -> None:
    fake = FakeCH()
    p1h.main([], ch=fake)
    system = [(sql, s) for sql, _, s in fake.calls if "system." in sql]
    assert system
    for sql, sent in system:
        assert "clusterAllReplicas('default', system." in sql, sql
        assert sent["skip_unavailable_shards"] == 0
    assert all(s["log_comment"] == p1h.TAG for _, _, s in fake.calls)


def test_a_failed_check_exits_1() -> None:
    fake = FakeCH()
    fake.passes = [{"seconds": MAX_PASS_SECONDS + 1}]
    assert p1h.main([], ch=fake) == 1


def test_a_check_with_nothing_to_judge_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    fake = FakeCH()
    fake.merges = []
    assert p1h.main([], ch=fake) == 2
    assert capsys.readouterr().out.rstrip().endswith("verdict NOT MEASURED")


def test_a_read_that_fails_leaves_its_check_not_measured(
    capsys: pytest.CaptureFixture[str],
) -> None:
    class Broken(FakeCH):
        def answer(self, sql: str) -> list[dict[str, Any]]:
            if "loom.worker_status" in sql:
                raise RuntimeError("Code: 60. DB::Exception: Unknown table")
            return super().answer(sql)

    assert p1h.main([], ch=Broken()) == 2
    assert "could not read: RuntimeError: Code: 60" in capsys.readouterr().out


def test_documents_reads_only_the_document_half_of_the_cache_check(
    capsys: pytest.CaptureFixture[str], prometheus: list[str]
) -> None:
    fake = FakeCH()
    code = p1h.main(["--documents", "--prometheus", "http://prom:9090"], ch=fake)
    out = capsys.readouterr().out
    assert code == 0, out
    assert "(c)" in out and not any(name in out for name in ("(a)", "(b)", "(d)"))
    assert "memory build statements" not in out
    assert prometheus == []
    for sql, params, _ in fake.calls:
        for name in ("memory_vector", "worker_status", "MergeParts", "NewPart"):
            assert name not in sql, sql
        assert params.get("tables", ["chunk_vectors"]) == ["chunk_vectors"]
        assert params.get("with_build", 0) == 0


def test_a_server_without_the_cluster_is_read_alone(capsys: pytest.CaptureFixture[str]) -> None:
    fake = FakeCH(cluster_known=False)
    p1h.main(["--documents"], ch=fake)
    assert "does not know cluster 'default'" in capsys.readouterr().out
    read_alone = [sql for sql, _, _ in fake.calls if "clusterAllReplicas" not in sql]
    assert any("FROM system.server_settings" in sql for sql in read_alone)


def test_the_hours_bound_the_window(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        p1h.main(["--hours", "0"], ch=FakeCH())
    fake = FakeCH()
    p1h.main(["--hours", "6"], ch=fake)
    assert {p["hours"] for _, p, _ in fake.calls if "hours" in p} == {6}


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="needs the clickhouse binary")
def test_every_statement_parses() -> None:
    params = {
        "hours": 24,
        "db": "loom",
        "table": "memory_vectors",
        "tables": ["chunk_vectors"],
        "qualified": "loom.memory_vectors",
        "insert": "INSERT INTO loom.memory_vectors ",
        "chunks": "loom.chunk_vectors",
        "build": "worker.memory_vector_index",
        "with_build": 1,
        "worker": "memory_vector_index",
    }
    for sql in (*p1h.STATEMENTS, p1h.states_sql(MEMORY_INDEX)):
        bound = {k: v for k, v in params.items() if "{" + k + ":" in sql}
        for text in (sql, on_every_replica(sql, "default")):
            assert clickhouse_local.run([], f"SELECT explain FROM (EXPLAIN AST {text})", bound)


def test_under_the_postgres_authority_the_document_states_are_postgres_s(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres authority the run reads the document index's state from
    Postgres, as the build does, and prints what it prints from ClickHouse's rows of the
    same state. Fails when it reads ClickHouse's table or another Postgres statement."""
    assert p1h.main(["--documents"], ch=FakeCH()) == 0
    clickhouse = capsys.readouterr().out

    async def closed() -> None:
        return None

    db = FakePg(clock=lambda: NOW_MS).install(monkeypatch)
    monkeypatch.setattr(pg, "close_pool", closed)
    built = {
        "rows": 1_000_000,
        "graph_bytes": 1 << 20,
        vi.STARTED_AT: stamp(NOW_MS - 590_000),
        vi.READY_AT: stamp(NOW_MS - 200_000),
        vi.AUDITED_AT: stamp(NOW_MS - 200_000),
    }
    db.put("acme", "docs", vi.METHOD, vi.HNSW, written_ms=NOW_MS)
    db.put("acme", "docs", vi.RESET, "", {"reason": vi.RESET_ERASURE}, NOW_MS - 600_000)
    db.put("acme", "docs", vi.BUILD, vi.READY, built, NOW_MS - 30_000)
    fake = FakeCH()
    assert p1h.main(["--documents"], ch=fake) == 0
    assert capsys.readouterr().out == clickhouse
    assert db.statements() == [pg_state.BUILD_STATES]
    assert not [sql for sql, _, _ in fake.calls if "chunk_vector_state" in sql]
