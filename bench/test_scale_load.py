"""Pure-function tests for the scale harness — no server, no store, no spend."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import re
import sys
import threading
import time
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from bench import scale_load
from bench.scale_load import (
    _error_code,
    _key_cte,
    _outcomes,
    _partition_sample,
    _pct,
    _summary,
    backlog,
    fleet,
    flush_logs,
    op_reads,
    open_loop,
    part_rates,
    publish_parts,
    published,
    tenant_sql,
)
from tests.unit import clickhouse_local
from tests.unit.clickhouse_local import ddl, view


def test_the_single_shape_puts_every_key_in_one_namespace() -> None:
    assert tenant_sql("single", 10, 2) == ("'scale-one'", "'big'")


def test_the_zipf_shape_names_orgs_and_namespaces_by_tenant_rank() -> None:
    org, ns = tenant_sql("zipf", 10000, 1000)
    # 10 namespaces per org; the rank is floor((T + 1)^u) - 1 for u in [0, 1): 0 to T - 1
    assert "intDiv(" in org and ", 10))" in org and "% 10" in ns
    assert "pow(10001, (n * 0.6180339887498949) % 1)" in org


def test_the_zipf_ranks_reach_every_tenant() -> None:
    # The same arithmetic as the SQL, in Python: every rank from 0 to T - 1 is drawn.
    t = 10
    ranks = {math.floor(pow(t + 1, (n * 0.6180339887498949) % 1)) - 1 for n in range(5000)}
    assert ranks == set(range(t))


def test_a_fixed_version_count_replaces_the_mix_by_key() -> None:
    # Fails when `--versions` leaves some keys with the 1-to-4 mix, or changes the default.
    mixed = _key_cte("single", 1, 1, 12, 0, 100, 1, 0)
    fixed = _key_cte("single", 1, 1, 12, 0, 100, 1, 0, 10)
    assert "arrayElement([4, 3, 2, 2, 1], 1 + n % 5) AS nversions" in mixed
    assert "10 AS nversions" in fixed and "arrayElement([4, 3, 2, 2, 1]" not in fixed


def test_a_percentile_is_nearest_rank() -> None:
    assert _pct([], 0.5) == 0.0
    assert _pct([5.0, 1.0, 3.0], 0.5) == 3.0
    assert _pct([float(i) for i in range(1, 101)], 0.99) == 99.0
    assert _summary([1.0, 2.0], {"503:X": 1}) == {
        "n": 2,
        "p50_ms": 1.0,
        "p99_ms": 2.0,
        "mean_ms": 1.5,
        "errors": {"503:X": 1},
    }


def test_a_writes_outcome_is_read_from_its_answer() -> None:
    assert _outcomes("/v1/memory.set", {"noop": True}) == ["noop"]
    assert _outcomes("/v1/memory.set", {"duplicate_of": "m1"}) == ["duplicate"]
    assert _outcomes("/v1/memory.set", {"status": "active"}) == ["written"]
    # a skipped entry (a pinned or locked key) is in `written` with version 0
    written = [{"version": 1}, {"version": 2}, {"version": 0}]
    bulk = {"written": written, "duplicates": ["k1"], "merged": [], "unchecked": 2}
    assert sorted(_outcomes("/v1/memory.bulk_set", bulk)) == [
        "duplicate",
        "unchecked",
        "unchecked",
        "written",
        "written",
    ]
    assert _outcomes("/v1/memory.search", {"results": [{}, {}]}) == ["hits", "hits"]


def test_a_refusals_code_is_its_loom_error_code() -> None:
    body = {"detail": {"code": "ADMISSION_CONTENDED", "message": "busy"}}
    assert _error_code(httpx.Response(503, json=body)) == "ADMISSION_CONTENDED"
    assert _error_code(httpx.Response(502, text="bad gateway")) == ""
    assert _error_code(httpx.Response(500, json={"error": "x"})) == ""


class _Rows:
    def __init__(self, rows: list[list[Any]]) -> None:
        self.result_rows = rows


class _Ch:
    def __init__(self, row: list[Any], flush_row: list[Any] | None = None) -> None:
        self.row = row
        self.flush_row = flush_row

    def query(self, sql: str, parameters: dict[str, Any]) -> _Rows:
        assert parameters["op"] == "memory.set "
        if (
            parameters["flushes"]
            and self.flush_row
            and "({flushes:Bool} AND startsWith(log_comment, 'pg_lanes'))" in sql
        ):
            # the publication lanes' statements in the window, counted with the op's
            return _Rows([[a + b for a, b in zip(self.row, self.flush_row, strict=True)]])
        return _Rows([self.row])


def test_op_reads_divides_by_the_calls_sent() -> None:
    # 40 statements, 80 MiB, 3 s of CPU over 20 calls sent, refused ones included
    got = op_reads(_Ch([40, 80 * 2**20, 2**20, 2, 3_000_000]), "memory.set", 0.0, 1.0, 20)
    assert got == {
        "statements_per_call": 2.0,
        "read_mib_per_call": 4.0,
        "max_statement_memory_mib": 1.0,
        "failed_statements": 2,
        "clickhouse_cpu_ms_per_call": 150.0,
    }
    # under the Postgres authority a write also counts the publication batch's statements
    fake = _Ch([2, 0, 0, 0, 1000], flush_row=[3, 0, 0, 0, 4000])
    assert op_reads(fake, "memory.set", 0.0, 1.0, 1)["statements_per_call"] == 2.0
    flushed = op_reads(fake, "memory.set", 0.0, 1.0, 1, flushes=True)
    assert flushed["statements_per_call"] == 5.0 and flushed["clickhouse_cpu_ms_per_call"] == 5.0
    # no call sent: the window's totals, not a division by zero
    assert (
        op_reads(_Ch([0, None, None, 0, None]), "memory.set", 0.0, 1.0, 0)[
            "clickhouse_cpu_ms_per_call"
        ]
        == 0.0
    )


def test_the_open_loop_starts_each_send_on_time_and_counts_those_past_the_cap() -> None:
    started: list[int] = []

    async def held() -> tuple[int, float]:
        # The held sends wait on an event set a second after the 0.1 s schedule, so the
        # first five hold the cap through the schedule however late the loop runs.
        release = asyncio.Event()
        asyncio.get_running_loop().call_later(1.0, release.set)

        async def slow(i: int) -> None:
            started.append(i)
            await release.wait()

        return await open_loop(20, 200.0, 5, slow)

    # 20 sends due over 0.1 s, at most 5 in flight: 5 start, 15 are counted
    skipped, took = asyncio.run(held())
    # the last send is due at 19 / 200 s, and the schedule never starts one early
    assert started == [0, 1, 2, 3, 4] and skipped == 15 and took >= 19 / 200

    async def fast(i: int) -> None:
        started.append(i)

    started.clear()
    # a slot for every send: none is past the cap however late the loop runs
    assert asyncio.run(open_loop(10, 1000.0, 10, fast))[0] == 0 and len(started) == 10


class _Fixed:
    def __init__(self, rows: list[list[Any]]) -> None:
        self.rows = rows
        self.parameters: dict[str, Any] = {}
        self.sql = ""

    def query(self, sql: str, parameters: dict[str, Any] | None = None) -> Any:
        self.sql = sql
        self.parameters = parameters or {}
        return _Rows(self.rows)


def test_measure_reports_the_memory_tables_new_parts_alone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    rates = {
        t: {"new_parts_per_s": float(i), "merges_per_s": 0.0}
        for i, t in enumerate(["memory", "memory_embeddings", "memory_versions", "audit_log"])
    }
    for name, fake in {
        "_env": lambda path: {},
        "ch_client": lambda env: None,
        "active_parts": lambda ch: {},
        "sample_keys": lambda ch, shape, n: [],
        "op_calls": lambda op, keys, n, rng: [],
        "drive": lambda url, calls, concurrency, timeout: {},
        "flush_logs": lambda ch: None,
        "part_rates": lambda ch, t0, t1: rates,
        "op_reads": lambda *a, **kw: {},
        "probe_tenants": lambda ch, shape: [],
    }.items():
        monkeypatch.setattr(scale_load, name, fake)
    monkeypatch.setattr(
        "bench.scale_load.httpx.get", lambda url, timeout: httpx.Response(200, json={})
    )
    out = tmp_path / "m.json"
    scale_load.measure(
        argparse.Namespace(
            env=".env",
            base_url="http://a",
            shape="single",
            ops="memory.set",
            calls=1,
            concurrency=1,
            timeout=5,
            vector_reps=1,
            out=str(out),
        )
    )
    got = json.loads(out.read_text())["ops"]["memory.set"]["new_parts_per_s"]
    assert got == {"memory": 0.0, "memory_embeddings": 1.0, "memory_versions": 2.0}


def test_part_rates_are_per_second_over_the_window_and_skip_tables_with_no_new_part() -> None:
    # (table, new parts, merges, parts merged away) over a 10 s window
    ch = _Fixed([["memory", 20, 4, 24], ["audit_log", 0, 1, 6]])
    got = part_rates(ch, 100.0, 110.0)
    assert got == {
        "memory": {"new_parts_per_s": 2.0, "merges_per_s": 0.4, "parts_merged_per_s": 2.4}
    }
    # the window is sent in microseconds, the unit of event_time_microseconds
    assert ch.parameters == {"a": 100_000_000, "b": 110_000_000}
    # clickhouse-local keeps no part log to run the statement on, so it is pinned: new
    # parts, merges and the parts each merge took, in that order, of every loom table,
    # failed events left out.
    assert ch.sql == (
        "SELECT table, countIf(event_type = 'NewPart'), countIf(event_type = 'MergeParts'), "
        "sumIf(length(merged_from), event_type = 'MergeParts') "
        "FROM system.part_log WHERE database = 'loom' "
        "AND error = 0 "
        "AND event_time_microseconds BETWEEN fromUnixTimestamp64Micro({a:Int64}) "
        "AND fromUnixTimestamp64Micro({b:Int64}) GROUP BY table"
    )
    # each rate rounded to hundredths: 7 new parts, 8 merges and 10 merged parts over 3 s
    assert part_rates(_Fixed([["m", 7, 8, 10]]), 0.0, 3.0) == {
        "m": {"new_parts_per_s": 2.33, "merges_per_s": 2.67, "parts_merged_per_s": 3.33}
    }


def _sample(parts: dict[str, tuple[int, int]], merges: dict[str, int]) -> dict[str, Any]:
    return {
        "parts": {t: {"max_in_partition": m, "active": a} for t, (m, a) in parts.items()},
        "merges": merges,
    }


def test_the_backlog_keeps_the_peak_of_every_sample_and_the_parts_before_and_after() -> None:
    before = _sample({"memory": (3, 5)}, {})
    samples = [
        _sample({"memory": (9, 14)}, {"memory": 2}),
        _sample({"memory": (12, 18), "audit_log": (4, 4)}, {"memory": 1, "audit_log": 3}),
        _sample({"memory_drops": (2, 2)}, {}),
    ]
    after = _sample({"memory": (4, 6), "audit_log": (1, 1)}, {})
    got = backlog(before, samples, after)
    # the peak is a sample's, not the end state's; after it, the most in one partition
    assert got["memory"] == {
        "active_before": 5,
        "active_after": 6,
        "before_in_partition": 3,
        "after_in_partition": 4,
        "max_in_partition": 12,
        "max_merges": 2,
    }
    # a table the run created starts at no part
    assert list(got) == ["audit_log", "memory", "memory_drops"]
    assert got["audit_log"] == {
        "active_before": 0,
        "active_after": 1,
        "before_in_partition": 0,
        "after_in_partition": 1,
        "max_in_partition": 4,
        "max_merges": 3,
    }
    # a table seen only before the run and one whose first parts come after the last sample
    # are kept, and a merge in the sample after the settle counts
    edges = backlog(_sample({"old": (2, 2)}, {}), [], _sample({"late": (3, 3)}, {"late": 1}))
    assert edges["old"]["active_before"] == 2 and edges["old"]["active_after"] == 0
    assert edges["late"]["active_after"] == 3 and edges["late"]["max_merges"] == 1
    # no sample: the end state is the peak, and no merge was seen
    assert backlog(before, [], after)["memory"]["max_in_partition"] == 4
    assert backlog(before, [], after)["memory"]["max_merges"] == 0
    # a table seen only in a sample, merged away by the end, is kept
    assert got["memory_drops"] == {
        "active_before": 0,
        "active_after": 0,
        "before_in_partition": 0,
        "after_in_partition": 0,
        "max_in_partition": 2,
        "max_merges": 0,
    }


def test_flush_logs_flushes_the_named_log_alone() -> None:
    sent: list[str] = []
    ch = SimpleNamespace(command=sent.append)
    flush_logs(ch, log="part_log")
    flush_logs(ch)
    assert sent == ["SYSTEM FLUSH LOGS part_log", "SYSTEM FLUSH LOGS"]


@pytest.mark.parametrize("command", [fleet, publish_parts])
def test_a_run_writes_only_under_a_new_harness_org(
    monkeypatch: pytest.MonkeyPatch, command: Any
) -> None:
    monkeypatch.setattr(scale_load, "_env", lambda path: {})
    monkeypatch.setattr(scale_load, "own_stores", lambda ch: None)
    monkeypatch.setattr(scale_load, "ch_client", lambda env: _Fixed([[0]]))
    # An org outside `scale-` would make the harness's commands that rewrite stores refuse
    # them later (`own_stores`), and `parts` writes the name into its SQL: both are refused
    # before anything is sent.
    for org in ("fleet-r1", "scale-", "scale-x'; DROP", "scale-X", "scale-a_b"):
        with pytest.raises(SystemExit, match="scale-"):
            command(argparse.Namespace(org=org, env=".env", rate=8.0, seconds=1.0, orgs=1))
    # an org with even one key already: `published` would count an earlier run's writes
    monkeypatch.setattr(scale_load, "ch_client", lambda env: _Fixed([[1]]))
    with pytest.raises(SystemExit, match="already has keys"):
        command(argparse.Namespace(org="scale-fleet", env=".env", rate=8.0, seconds=1.0, orgs=1))
    # or, under the Postgres authority, heads not yet published
    monkeypatch.setattr(scale_load, "ch_client", lambda env: _Fixed([[0]]))
    monkeypatch.setattr(scale_load, "_env", lambda path: {"LOOM_PG_DSN": "postgres://x"})
    asked: list[tuple[str, str]] = []

    async def heads(sql: str, org: str) -> int:
        asked.append((sql, org))
        return 2

    monkeypatch.setattr(
        scale_load, "_pg_run", lambda env, fn: asyncio.run(fn(SimpleNamespace(fetchval=heads)))
    )
    with pytest.raises(SystemExit, match="already has keys"):
        command(argparse.Namespace(org="scale-fleet", env=".env.pg", rate=8.0, seconds=1.0, orgs=1))
    assert asked == [("SELECT count(*) FROM loom.memory_current WHERE org = $1", "scale-fleet")]


@pytest.mark.parametrize("flag", ["--publishers", "--interval-ms", "--keys"])
def test_parts_refuses_a_pace_or_size_of_zero(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], flag: str
) -> None:
    monkeypatch.setattr(scale_load, "publish_parts", lambda a: pytest.fail("ran"))
    for value in ("0", "-1") + (("nan", "inf") if flag == "--interval-ms" else ()):
        with pytest.raises(SystemExit):
            scale_load.main(["parts", "--publishers", "2", "--out", "p.json", flag, value])
        assert f"{value} is out of range" in capsys.readouterr().err


def test_a_non_integer_count_is_named_by_its_type(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(scale_load, "publish_parts", lambda a: pytest.fail("ran"))
    monkeypatch.setattr(scale_load, "fleet", lambda a: pytest.fail("ran"))
    for argv in (
        ["parts", "--publishers", "1.5", "--out", "p.json"],
        ["fleet", "--base-url", "http://a", "--namespaces", "1.5"],
    ):
        with pytest.raises(SystemExit):
            scale_load.main(argv)
        assert "invalid int value: '1.5'" in capsys.readouterr().err


@pytest.mark.parametrize("command", ["fleet", "parts"])
def test_a_run_refuses_a_negative_or_unbounded_wait_and_takes_a_settle_of_zero(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], command: str
) -> None:
    ran: list[argparse.Namespace] = []
    for name in ("fleet", "publish_parts"):
        monkeypatch.setattr(scale_load, name, ran.append)
    base = ["--out", "o.json"] + (
        ["--base-url", "http://a", "--rate", "8"] if command == "fleet" else ["--publishers", "2"]
    )
    checked = [("--seconds", "0"), ("--seconds", "inf"), ("--settle", "-1")]
    if command == "fleet":
        checked += [("--rate", "nan"), ("--rate", "0"), ("--namespaces", "0")]
        checked += [("--max-in-flight", "0"), ("--timeout", "0")]
    for flag, value in checked:
        with pytest.raises(SystemExit):
            scale_load.main([command, *base, flag, value])
        assert f"{value} is out of range" in capsys.readouterr().err
    scale_load.main([command, *base, "--settle", "0"])
    assert [a.settle for a in ran] == [0]


def test_a_fleet_that_would_send_no_write_is_refused_before_it_connects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def connect(env: Any) -> None:
        raise AssertionError("connected")

    monkeypatch.setattr(scale_load, "ch_client", connect)
    with pytest.raises(SystemExit, match="send no write"):
        fleet(argparse.Namespace(rate=0.5, seconds=1.0, env=".env"))
    # nor a pair whose product overflows
    with pytest.raises(SystemExit, match="no finite count"):
        fleet(argparse.Namespace(rate=1e200, seconds=1e200, env=".env"))
    # one write is enough, also one the float product puts just under 1: the run goes on
    monkeypatch.setattr(scale_load, "_env", lambda path: {})
    for rate, seconds in ((1.0, 1.0), (0.3, 3.333333333333333)):  # 0.9999999999999999
        with pytest.raises(AssertionError, match="connected"):
            fleet(argparse.Namespace(rate=rate, seconds=seconds, env=".env"))


def test_each_command_runs_its_function_and_a_run_gets_a_fresh_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ran: list[tuple[str, argparse.Namespace]] = []
    for name in ("fleet", "publish_parts"):
        monkeypatch.setattr(scale_load, name, lambda a, n=name: ran.append((n, a)))
    for _ in range(2):
        scale_load.main(["parts", "--publishers", "2", "--out", "p.json"])
        scale_load.main(["fleet", "--base-url", "http://a", "--rate", "8", "--out", "f.json"])
    parts_runs = [a for n, a in ran if n == "publish_parts"]
    fleet_runs = [a for n, a in ran if n == "fleet"]
    assert [n for n, _ in ran] == ["publish_parts", "fleet"] * 2
    assert (parts_runs[0].interval_ms, parts_runs[0].keys, parts_runs[0].settle) == (250, 4, 30)
    assert parts_runs[0].seconds == 120
    assert fleet_runs[0].settle == 30
    assert all(re.fullmatch(r"scale-parts-[0-9a-f]{8}", a.org) for a in parts_runs)
    assert all(re.fullmatch(r"scale-fleet-[0-9a-f]{8}", a.org) for a in fleet_runs)
    # each run its own org, so `published` counts that run's writes alone
    assert parts_runs[0].org != parts_runs[1].org and fleet_runs[0].org != fleet_runs[1].org


class _Sampler:
    """Answers `_partition_sample`'s two reads: parts per table, then merges per table."""

    def __init__(self) -> None:
        self.sqls: list[str] = []

    def query(self, sql: str, parameters: dict[str, Any] | None = None) -> Any:
        self.sqls.append(sql)
        if "system.merges" in sql:
            return _Rows([["memory", 2], ["audit_log", 1]])
        return _Rows([["memory", 9, 14], ["audit_log", 3, 3]])


def test_a_partition_sample_is_each_tables_peak_partition_active_parts_and_merges() -> None:
    ch = _Sampler()
    assert _partition_sample(ch) == {
        "parts": {
            "memory": {"max_in_partition": 9, "active": 14},
            "audit_log": {"max_in_partition": 3, "active": 3},
        },
        "merges": {"memory": 2, "audit_log": 1},
    }
    # clickhouse-local runs no merge to count, so the merges statement is pinned: every loom
    # table's, mutations left out
    assert len(ch.sqls) == 2 and ch.sqls[1] == (
        "SELECT table, count() FROM system.merges WHERE database = 'loom' AND NOT is_mutation "
        "GROUP BY table"
    )


def test_the_backlog_peak_and_merges_count_the_runs_start() -> None:
    # the peak and the merges seen only before the writes, merged away by the first sample
    before = _sample({"memory": (30, 30)}, {"memory": 5})
    got = backlog(before, [_sample({"memory": (2, 2)}, {})], _sample({"memory": (1, 1)}, {}))
    assert got["memory"]["max_in_partition"] == 30 and got["memory"]["max_merges"] == 5


class _Stores:
    """The ClickHouse `fleet` and `parts` read and write, recording what they send in order:
    the org's keys (none, then 5), parts (3 active, then 7), limits, part_log and the
    client's close; it answers no merge running."""

    closed = False

    def __init__(self, events: list[Any]) -> None:
        self.events = events
        self.published = iter([0, 5])
        self.active = iter([3, 7])

    def close(self) -> None:
        self.closed = True
        self.events.append(("close", id(self)))

    def query(self, sql: str, parameters: dict[str, Any] | None = None) -> Any:
        if "uniqExact(memory_key)" in sql:
            self.events.append(("published", (parameters or {})["org"]))
            return _Rows([[next(self.published)]])
        if "system.parts" in sql:
            self.events.append("parts")
            return _Rows([["memory", 2, next(self.active)]])
        if "system.merges" in sql:
            return _Rows([])
        if "merge_tree_settings" in sql:
            self.events.append(("limits", sql))
            # a String column
            return _Rows([["parts_to_delay_insert", "1000"], ["parts_to_throw_insert", "3000"]])
        self.events.append(("part_log", parameters))
        return _Rows([["memory", 4, 1, 2]])

    def command(self, sql: str, settings: dict[str, Any] | None = None) -> None:
        self.events.append(sql.split("(")[0].strip())
        if sql.lstrip().startswith("INSERT INTO loom.memory ("):
            self.events.append(("memory_sql", sql))
            found = re.search(r"numbers\((\d+), (\d+)\)", sql)
            assert found is not None
            self.events.append(("keys", found.groups()))
        if sql.lstrip().startswith("INSERT INTO loom.memory_embeddings ("):
            self.events.append(("vector_sql", sql))


def test_a_read_after_the_run_that_fails_costs_that_figure_alone() -> None:
    events: list[Any] = []

    class _Refusing(_Stores):
        def command(self, sql: str, settings: dict[str, Any] | None = None) -> None:
            if sql.startswith("SYSTEM FLUSH LOGS"):
                raise TimeoutError("flush timed out")
            super().command(sql, settings)

    ch = _Refusing(events)
    rates = scale_load._after_run(lambda: scale_load._part_rates_after(ch, 0.0, 1.0))
    assert rates == "not measured: TimeoutError: flush timed out"
    assert not any(isinstance(e, tuple) and e[0] == "part_log" for e in events)

    # a long error is cut to its first 160 characters
    def refuse() -> None:
        raise TimeoutError("x" * 500)

    assert scale_load._after_run(refuse) == "not measured: TimeoutError: " + "x" * 160
    # with no sample after the run, the figures after it are None and the peak is the rest's
    before = _sample({"memory": (3, 5)}, {"memory": 1})
    got = backlog(before, [_sample({"memory": (9, 14)}, {})], None)["memory"]
    assert got["active_after"] is None and got["after_in_partition"] is None
    assert got["max_in_partition"] == 9 and got["max_merges"] == 1


class _RefusesAfter(_Stores):
    """A ClickHouse that answers until the sampling thread starts and refuses every read
    after the run: the org's key count, a parts sample, the log flush."""

    def query(self, sql: str, parameters: dict[str, Any] | None = None) -> Any:
        if "watching" in self.events:
            raise TimeoutError("busy")
        return super().query(sql, parameters)

    def command(self, sql: str, settings: dict[str, Any] | None = None) -> None:
        if sql.startswith("SYSTEM FLUSH LOGS"):
            raise TimeoutError("busy")
        super().command(sql, settings)


def _assert_reported(out: dict[str, Any], events: list[Any]) -> None:
    """What both commands report beside the rates: the failed samples, the host's load and
    both insert limits on parts."""
    assert out["samples_failed"] == 1 and out["host_load_1m"] == 3.1
    assert out["limits"] == {"parts_to_delay_insert": 1000, "parts_to_throw_insert": 3000}
    limits = next(e[1] for e in events if isinstance(e, tuple) and e[0] == "limits")
    assert "name IN ('parts_to_delay_insert', 'parts_to_throw_insert')" in limits


def _fake_watcher(
    monkeypatch: pytest.MonkeyPatch, events: list[Any], sample: dict[str, Any] | None = None
) -> list[Any]:
    """A sampling thread that records when it starts, keeps `sample` if given and hands back
    its stop event, so a test can see whether the sampling still runs at a given point."""
    stops: list[Any] = []

    def watch(ch: Any, stop: Any, samples: list[Any], errors: list[str]) -> None:
        stops.append(stop)
        events.append("watching")
        events.append(("watcher_client", id(ch)))
        events.append(("watcher_daemon", threading.current_thread().daemon))
        if sample is not None:
            samples.append(sample)
        errors.append("TimeoutError")  # one sample failed
        stop.wait()
        time.sleep(0.05)  # a sample still being read at the stop
        events.append("watcher_done")

    monkeypatch.setattr(scale_load, "_sample_every_second", watch)
    monkeypatch.setattr("bench.scale_load.os.getloadavg", lambda: (3.14, 0.0, 0.0))
    return stops


def _sampling(events: list[Any]) -> bool:
    """Whether the sampler started by now, given a second: its thread runs on its own, so a
    write made after its start may still come before its first event."""
    deadline = time.monotonic() + 1
    while "watching" not in events and time.monotonic() < deadline:
        time.sleep(0.005)
    return "watching" in events


def _fake_clock(
    monkeypatch: pytest.MonkeyPatch, events: list[Any], stops: list[Any]
) -> list[float]:
    """`time.time` that only a sleep (or the test, through the list returned) moves on, and
    `time.sleep` that records the sleep."""
    now = [1000.0]

    def sleep(s: float) -> None:
        events.append(("sleep", s, "stopped" if stops and stops[0].is_set() else "sampling"))
        now[0] += s

    clock = SimpleNamespace(
        time=lambda: now[0], sleep=sleep, monotonic=time.monotonic, perf_counter=time.perf_counter
    )
    # the module's name; `time` stays as it is
    monkeypatch.setattr(scale_load, "time", clock)
    return now


def test_the_fleet_writes_under_its_org_and_measures_the_writes_window_alone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    events: list[Any] = []
    bodies: list[dict[str, Any]] = []
    monkeypatch.setattr(scale_load, "_env", lambda path: {})
    made: list[_Stores] = []
    monkeypatch.setattr(
        scale_load, "ch_client", lambda env: made.append(_Stores(events)) or made[-1]
    )
    kept = _sample({"memory": (4, 6)}, {})
    now = _fake_clock(monkeypatch, events, _fake_watcher(monkeypatch, events, kept))
    real_client = httpx.AsyncClient

    sampled: list[bool] = []

    def answer(request: httpx.Request) -> httpx.Response:
        sampled.append(_sampling(events))
        bodies.append(json.loads(request.content))
        now[0] += 0.125  # each write takes 125 ms of the window
        if len(bodies) == 2:  # one refused: sent, not served
            return httpx.Response(503, json={"detail": {"code": "OVERLOADED"}})
        return httpx.Response(200, json={})

    monkeypatch.setattr(
        "bench.scale_load.httpx.AsyncClient",
        lambda **kw: real_client(transport=httpx.MockTransport(answer), **kw),
    )
    real_open_loop = scale_load.open_loop

    async def sends_for_three_intervals(*args: Any, **kwargs: Any) -> tuple[int, float]:
        skipped, _ = await real_open_loop(*args, **kwargs)
        return skipped, 0.075  # the 4 writes' schedule, without the host's jitter

    monkeypatch.setattr(scale_load, "open_loop", sends_for_three_intervals)
    args = argparse.Namespace(
        org="scale-fleet-t",
        env=".env",
        base_url="http://a,http://b",
        rate=40.0,
        seconds=0.1,
        namespaces=2,
        orgs=1,
        max_in_flight=8,
        timeout=5,
        settle=30.0,
        out=str(tmp_path / "out.json"),
    )
    fleet(args)
    assert len(bodies) == 4 and {b["org"] for b in bodies} == {"scale-fleet-t"}
    assert [b["namespace"] for b in bodies] == ["ns0", "ns1", "ns0", "ns1"]
    # a key of its own each, so `published` counts the run's writes
    assert len({b["memory_key"] for b in bodies}) == len(bodies)
    # the org is checked for keys, then the parts sampled, before the sampling thread
    assert events[:2] == [("published", "scale-fleet-t"), "parts"] and "watching" in events
    assert sampled == [True] * 4  # the sampling runs before the first write
    assert ("watcher_daemon", True) in events  # an interrupted run takes it down
    # the sampler on a client of its own: one client's session runs one query at a time
    assert ("watcher_client", id(made[1])) in events and len(made) == 2
    # its client closed once the sampling stopped; the run's own reads go on after it
    assert events.index("watcher_done") < events.index(("close", id(made[1])))
    assert [c.closed for c in made] == [False, True]
    # the sampling goes on through the settle, and the parts are sampled again after it
    settle = events.index(("sleep", 30.0, "sampling"))
    assert settle < events.index("parts", settle)
    # after the settle: the parts and the org's keys read again, before the part log is
    # flushed alone (a flush that waits would let later writes in) and read over the writes'
    # window only: the 0.5 s the writes moved the clock, not the settle's 30
    flush = events.index("SYSTEM FLUSH LOGS part_log")
    keys_again = events.index(("published", "scale-fleet-t"), 1)
    part_log = next(e for e in events if isinstance(e, tuple) and e[0] == "part_log")
    assert settle < events.index("parts", settle) < keys_again < flush < events.index(part_log)
    assert part_log[1] == {"a": 1_000_000_000, "b": 1_000_500_000}
    out = json.loads((tmp_path / "out.json").read_text())
    assert out["org"] == "scale-fleet-t" and out["after_sample"] == "measured"
    assert out["published"] == 5 and out["writes"]["n"] == 3
    assert out["writes"]["errors"] == {"503:OVERLOADED": 1}
    assert out["servers"] == 2 and out["settle_s"] == 30.0 and out["samples"] == 1
    # 4 writes sent, the refused one included, over 4 intervals: the rate (the schedule
    # spans 3 of them); every write started, and the 3 served over the 0.5 s they took
    assert out["offered_rate"] == 40.0 and out["not_sent_at_cap"] == 0
    assert out["seconds"] == 0.5 and out["served_rate"] == 6.0
    assert out["window_s"] == [1000.0, 1000.5]  # when, for the log queries
    # the parts sampled before the writes are the backlog's start
    assert out["backlog"]["memory"]["active_before"] == 3
    assert out["backlog"]["memory"]["active_after"] == 7  # and the parts after the settle
    _assert_reported(out, events)
    assert set(out["part_rates"]) == {"memory"}


def test_a_fleet_run_whose_reads_after_it_fail_still_saves_its_writes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    events: list[Any] = []
    monkeypatch.setattr(scale_load, "_env", lambda path: {})
    monkeypatch.setattr(scale_load, "ch_client", lambda env: _RefusesAfter(events))
    _fake_clock(monkeypatch, events, _fake_watcher(monkeypatch, events))
    real_client = httpx.AsyncClient
    monkeypatch.setattr(
        "bench.scale_load.httpx.AsyncClient",
        lambda **kw: real_client(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json={})), **kw
        ),
    )
    args = argparse.Namespace(
        org="scale-fleet-t",
        env=".env",
        base_url="http://a",
        rate=40.0,
        seconds=0.1,
        namespaces=1,
        orgs=1,
        max_in_flight=8,
        timeout=5,
        settle=1.0,
        out=str(tmp_path / "out.json"),
    )
    fleet(args)
    out = json.loads((tmp_path / "out.json").read_text())
    assert out["writes"]["n"] == 4 and out["published"] == "not measured: TimeoutError: busy"
    assert out["backlog"]["memory"]["active_after"] is None
    assert out["after_sample"] == "not measured: TimeoutError: busy"  # and why
    assert out["backlog"]["memory"]["active_before"] == 3
    assert out["part_rates"] == "not measured: TimeoutError: busy"
    assert out["limits"] == {
        "parts_to_delay_insert": 1000,
        "parts_to_throw_insert": 3000,
    }  # read before the run
    assert out["settle_s"] == 1.0


def test_a_parts_run_whose_reads_after_it_fail_still_saves_its_batches(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    events: list[Any] = []
    monkeypatch.setattr(scale_load, "_env", lambda path: {})
    monkeypatch.setattr(scale_load, "ch_client", lambda env: _RefusesAfter(events))
    monkeypatch.setattr(scale_load, "own_stores", lambda ch: None)
    _fake_watcher(monkeypatch, events)

    # the run's wait ends once the sampler is up and a batch is in
    def sleep(seconds: float) -> None:
        for _ in range(500):
            if "watching" in events and "INSERT INTO loom.memory" in events:
                return
            time.sleep(0.01)

    clock = SimpleNamespace(monotonic=time.monotonic, sleep=sleep, time=time.time)
    monkeypatch.setattr(scale_load, "time", clock)
    args = argparse.Namespace(
        env=".env",
        org="scale-parts-t",
        publishers=1,
        interval_ms=50.0,
        keys=4,
        seconds=0.1,
        settle=0.0,
        out=str(tmp_path / "out.json"),
    )
    publish_parts(args)
    out = json.loads((tmp_path / "out.json").read_text())
    batches = events.count("INSERT INTO loom.memory")
    assert batches >= 1 and out["sent"] == {"batches": batches}
    assert out["after_sample"] == "not measured: TimeoutError: busy"
    assert out["backlog"]["memory"]["active_after"] is None
    assert out["part_rates"] == "not measured: TimeoutError: busy"
    assert out["limits"] == {
        "parts_to_delay_insert": 1000,
        "parts_to_throw_insert": 3000,
    }  # read before the run


def _parts_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> SimpleNamespace:
    """A 2-publisher `parts` run on fakes, on a clock the sleeps and one held insert move:
    the events in order, the clients made, the threads' daemon flags, the clients that
    inserted and the output."""
    events: list[Any] = []
    # One insert into `memory` is still running when the run's wait ends, as an insert in
    # flight at the stop is: the window must wait for it.
    holding, entered, release = threading.Event(), threading.Event(), threading.Event()
    two_sent = threading.Event()  # two batches in before the held one
    sent: list[bool] = []

    class _OneSlowInsert(_Stores):
        def command(self, sql: str, settings: dict[str, Any] | None = None) -> None:
            slow = sql.lstrip().startswith("INSERT INTO loom.memory (")
            if slow and holding.is_set() and not entered.is_set():
                entered.set()
                release.wait(5)
            if sql.lstrip().startswith("INSERT"):  # a publisher's
                sampled.add(_sampling(events))
                daemons.add(threading.current_thread().daemon)
                inserted_by.add(id(self))
            super().command(sql, settings)
            if slow and not holding.is_set():
                sent.append(True)
                if len(sent) >= 2:
                    two_sent.set()

    daemons: set[bool] = set()
    sampled: set[bool] = set()
    inserted_by: set[int] = set()
    made: list[_Stores] = []
    monkeypatch.setattr(scale_load, "_env", lambda path: {})

    def connect(env: Any) -> _Stores:
        events.append("connect")
        made.append(_OneSlowInsert(events))
        return made[-1]

    monkeypatch.setattr(scale_load, "ch_client", connect)
    monkeypatch.setattr(scale_load, "own_stores", lambda ch: events.append("own_stores"))
    stops = _fake_watcher(monkeypatch, events, _sample({"memory": (4, 6)}, {}))
    real_sleep = time.sleep
    now = [1000.0]  # `time.time`, moved by the sleeps and the held insert
    moving = threading.Lock()  # the main thread and the held insert's timer both move it

    def sleep(s: float) -> None:  # the run's wait is real, the settle's recorded
        events.append(("sleep", s, "stopped" if stops and stops[0].is_set() else "sampling"))
        if s < 1:
            assert two_sent.wait(5)
            holding.set()
            real_sleep(s)
            assert entered.wait(5)
            threading.Timer(0.05, held_insert_ends).start()  # done just after the stop
        with moving:
            now[0] += s

    def held_insert_ends() -> None:  # 0.25 s after the stop, so the window is 0.5 s
        with moving:
            now[0] += 0.25
        release.set()

    def clock() -> float:
        # the window's reads; a publisher stamping its batch reads the clock too
        if threading.current_thread() is threading.main_thread():
            events.append("clock")
        return now[0]

    # the module's own names only: the time module stays as it is
    monkeypatch.setattr(
        scale_load, "time", SimpleNamespace(monotonic=time.monotonic, sleep=sleep, time=clock)
    )
    args = argparse.Namespace(
        env=".env",
        org="scale-parts-t",
        publishers=2,
        interval_ms=100.0,
        keys=4,
        seconds=0.25,
        settle=30.0,
        out=str(tmp_path / "out.json"),
    )
    publish_parts(args)
    out = json.loads((tmp_path / "out.json").read_text())
    return SimpleNamespace(
        events=events,
        made=made,
        daemons=daemons,
        sampled=sampled,
        inserted_by=inserted_by,
        out=out,
    )


def test_the_parts_run_samples_around_its_window_on_clients_of_its_own(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    run = _parts_run(monkeypatch, tmp_path)
    events, made = run.events, run.made
    # the org checked, the parts sampled and the sampling started before any insert; the
    # settle slept after the publishers stop and sampled through, then the parts again
    first_insert = next(i for i, e in enumerate(events) if e == "INSERT INTO loom.memory")
    assert events.index("own_stores") < events.index("parts") < first_insert
    assert run.sampled == {True}
    # daemon threads: an interrupted run stops its inserts with it
    assert run.daemons == {True} and ("watcher_daemon", True) in events
    # the sampler and each publisher on a client of its own: a session runs one query at a
    # time
    assert ("watcher_client", id(made[1])) in events
    assert run.inserted_by == {id(made[2]), id(made[3])} and len(made) == 4
    # the publishers' clients closed after the window ends, the sampler's once the sampling
    # stopped; the run's own reads go on after them
    assert [c.closed for c in made] == [False, True, True, True]
    clock = [i for i, e in enumerate(events) if e == "clock"][1]
    closes = {c: events.index(("close", id(c))) for c in made[1:]}
    assert clock < closes[made[2]] and clock < closes[made[3]]
    assert events.index("watcher_done") < closes[made[1]]
    sleeps = [e[1:] for e in events if isinstance(e, tuple) and e[0] == "sleep"]
    assert sleeps == [(0.25, "sampling"), (30.0, "sampling")]
    settle = events.index(("sleep", 30.0, "sampling"))
    # the window: from before the first insert to after the last, before the settle
    t0, t1 = [i for i, e in enumerate(events) if e == "clock"][:2]
    last_insert = max(i for i, e in enumerate(events) if e == "INSERT INTO loom.memory")
    assert t0 < first_insert and last_insert < t1 < settle
    # a publisher's connect is not in it
    assert max(i for i, e in enumerate(events) if e == "connect") < t0
    part_log = next(e for e in events if isinstance(e, tuple) and e[0] == "part_log")
    assert part_log == ("part_log", {"a": 1_000_000_000, "b": 1_000_500_000})
    # the parts sampled after the settle, once the sampler is done, before the part log is
    # flushed alone and read
    flush = events.index("SYSTEM FLUSH LOGS part_log")
    assert settle < events.index("watcher_done") < events.index("parts", settle) < flush
    assert flush < events.index(part_log)


def test_the_parts_publishers_insert_at_their_pace_and_skip_no_key(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    events = _parts_run(monkeypatch, tmp_path).events
    inserts = [e for e in events if isinstance(e, str) and e.startswith("INSERT")]
    memory = [e for e in inserts if e == "INSERT INTO loom.memory"]
    vectors = [e for e in inserts if e == "INSERT INTO loom.memory_embeddings"]
    # each loop's insert is one into each table, at most one per 100 ms and one at the
    # start: about 3 a loop over 0.25 s, more on a slow host (the wait is real and a loop
    # catches up), never the thousands an unpaced loop sends
    assert len(memory) == len(vectors) and 2 <= len(memory) <= 200
    # the loops take turns at the key numbers: each insert its own `--keys` keys
    keys = [e[1] for e in events if isinstance(e, tuple) and e[0] == "keys"]
    starts = sorted(int(a) for a, _ in keys)
    assert {int(n) for _, n in keys} == {4} and starts == list(range(0, 4 * len(keys), 4))


class _LocalCH:
    """A ClickHouse client over clickhouse-local whose database is kept under `path`. The
    statements in `setup` run in the next read's process, so no merge runs between them."""

    def __init__(self, path: Any) -> None:
        self.path = path
        setup = [
            ddl("memory"),
            ddl("memory_versions"),
            view("memory_versions_mv"),
            ddl("audit_log"),
        ]
        clickhouse_local.run([*clickhouse_local.EMBEDDINGS, *setup], "SELECT 1", path=path)
        self.setup: list[str] = []

    def command(self, sql: str, settings: dict[str, Any] | None = None) -> None:
        clickhouse_local.run([sql], "SELECT 1", path=self.path)

    def query(self, sql: str, parameters: dict[str, Any] | None = None) -> Any:
        setup, self.setup = self.setup, []
        rows = clickhouse_local.run(setup, sql, parameters, path=self.path)
        return _Rows([list(r.values()) for r in rows])


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="needs clickhouse-local")
def test_the_parts_keys_are_new_keys_of_the_runs_org_in_the_single_shape(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    # The run's first batch, inserted on clickhouse-local and read back. Each key's versions
    # are read from `memory_versions`: `loom.memory` keeps one insert's head of a key alone.
    events = _parts_run(monkeypatch, tmp_path).events
    batch = [
        next(
            e[1]
            for e in events
            if isinstance(e, tuple) and e[0] == kind and "numbers(0, 4)" in e[1]
        )
        for kind in ("memory_sql", "vector_sql")
    ]
    ch = _LocalCH(tmp_path / "ch")
    for sql in batch:
        ch.command(sql)
    keys = clickhouse_local.run(
        [],
        "SELECT memory_key, any(org) AS org, any(namespace) AS namespace, any(agent) AS agent, "
        "any(user_id) AS user_id, any(session_id) AS session_id, uniqExact(memory_id) AS ids, "
        "any(memory_id) AS id, countIf(updated_at != created_at OR last_reinforced_at != "
        "created_at OR content_sha256 != lower(hex(SHA256(value)))) AS unstamped, "
        "toUnixTimestamp(min(created_at)) - 60 AS made, "
        "arraySort(groupArray(toUnixTimestamp(created_at))) AS stamps, "
        "arraySort(groupArray(version)) AS versions FROM loom.memory_versions GROUP BY memory_key",
        path=ch.path,
    )
    assert len(keys) == 4 and published(ch, "scale-parts-t") == 4
    # the single shape's keys under the run's org: its namespace, one agent and no user
    assert {
        (k["org"], k["namespace"], k["agent"], k["user_id"], k["session_id"]) for k in keys
    } == {("scale-parts-t", "big", "agent0", "-", "-")}
    # one id a key, no two keys alike; every version's stamps and hash its own
    assert len({k["id"] for k in keys}) == 4 and {k["unstamped"] for k in keys} == {0}
    # 1 to 4 versions a key, not one each
    lengths = {len(k["stamps"]) for k in keys}
    assert len(lengths) > 1 and lengths <= {1, 2, 3, 4}
    # created at the run's clock, as a flush's rows are, each version a minute and a version
    # step after the one before
    (made,) = {k["made"] for k in keys}
    assert 1000 <= made < 1000 + 3600  # the fake clock's, not the host's
    for k in keys:
        assert k["ids"] == 1
        assert k["stamps"] == [made + 60 * v for v in range(1, len(k["stamps"]) + 1)]
        versions = [int(v) for v in k["versions"]]
        assert versions == [made * 10**9 + 1000 * v for v in range(1, len(versions) + 1)]
    # only the head's value has no version suffix, as `memory.set` stores it
    values = clickhouse_local.run(
        [],
        "SELECT countIf(match(value, ' v[0-9]+\"$')) AS older, count() AS n "
        "FROM loom.memory_versions",
        path=ch.path,
    )
    assert values == [
        {"older": sum(len(k["stamps"]) - 1 for k in keys), "n": sum(len(k["stamps"]) for k in keys)}
    ]
    # one vector per key, at its head's stamps, version, content hash and excerpt
    heads = clickhouse_local.run(
        [],
        "SELECT count() AS n, countIf(e.created_at = h.at AND e.last_reinforced_at = h.at "
        "AND e.version = h.v AND e.embedding_dim = 3072 AND e.memory_key_embedding_dim = 3072 "
        "AND length(e.memory_key_embedding) = 3072 "
        "AND e.content_excerpt = concat(h.value, ' (#', memory_key, ')') "
        "AND e.content_sha256 = h.sha AND h.sha = lower(hex(SHA256(h.value)))) AS at_head "
        "FROM loom.memory_embeddings AS e JOIN (SELECT memory_key, max(version) AS v, "
        "argMax(created_at, version) AS at, argMax(content_sha256, version) AS sha, "
        "argMax(value, version) AS value FROM loom.memory GROUP BY memory_key) AS h "
        "USING memory_key",
        path=ch.path,
    )
    assert heads == [{"n": 4, "at_head": 4}]
    # each loom table's active parts and no other database's: the batch's one a table, and
    # audit parts one in each of January, March and April and three in February's (neither
    # the first partition read nor the last), beside the inactive one the OPTIMIZE left in
    # January; merges stop before the later inserts, so none runs
    audit = "INSERT INTO loom.audit_log (org, ts) VALUES ('scale-parts-t', '{}')".format
    later = ("2026-02-01", "2026-02-02", "2026-02-03", "2026-03-01", "2026-04-01")
    ch.setup = [
        audit("2026-01-01"),
        "OPTIMIZE TABLE loom.audit_log FINAL",
        "SYSTEM STOP MERGES loom.audit_log",
        *(audit(ts) for ts in later),
        "CREATE DATABASE other",
        "CREATE TABLE other.elsewhere (x UInt8) ENGINE = MergeTree ORDER BY x",
        "INSERT INTO other.elsewhere VALUES (1)",
    ]
    sample = _partition_sample(ch)
    assert sample["merges"] == {}
    assert sample["parts"]["memory"] == {"max_in_partition": 1, "active": 1}
    assert sample["parts"]["memory_embeddings"] == {"max_in_partition": 1, "active": 1}
    assert sample["parts"]["audit_log"] == {"max_in_partition": 3, "active": 6}
    assert "elsewhere" not in sample["parts"]
    # the parts counted before and after a run are the memory tables' alone
    parts = scale_load.active_parts(ch)
    assert set(parts) == {"memory", "memory_embeddings", "memory_versions"}
    assert parts["memory"]["parts"] == 1
    # ids from the org and the key number apart: another org's same keys share none, nor do
    # an org's key 10 and key 0 of the org named after it with a 1
    for org, keys_sql in (("u", "numbers(0, 4)"), ("v", "numbers(10, 2)"), ("v1", "numbers(0, 1)")):
        ch.command(
            batch[0]
            .replace("'scale-parts-t'", f"'scale-parts-{org}'")
            .replace("numbers(0, 4)", keys_sql)
        )
    shared = clickhouse_local.run(
        [],
        "SELECT count() AS n FROM (SELECT memory_id FROM loom.memory GROUP BY memory_id "
        "HAVING uniqExact(org) > 1)",
        path=ch.path,
    )
    assert shared == [{"n": 0}]
    # `published` counts the org's keys alone, and a key once however many of its rows
    # ClickHouse holds apart: here one in a second namespace, which no merge collapses
    ch.command(
        batch[0]
        .replace("numbers(0, 4)", "numbers(0, 1)")
        .replace("'big' AS namespace", "'big2' AS namespace")
    )
    again = clickhouse_local.run(
        [], "SELECT count() AS n FROM loom.memory WHERE org = 'scale-parts-t'", path=ch.path
    )
    assert again == [{"n": 5}]
    orgs = ("t", "u", "v", "v1")
    assert [published(ch, f"scale-parts-{o}") for o in orgs] == [4, 4, 2, 1]


def test_the_parts_run_reports_its_window_rates_and_backlog(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    run = _parts_run(monkeypatch, tmp_path)
    out = run.out
    memory = [e for e in run.events if e == "INSERT INTO loom.memory"]
    assert out["org"] == "scale-parts-t" and out["after_sample"] == "measured"
    assert out["publishers"] == 2 and out["interval_ms"] == 100.0
    assert out["settle_s"] == 30.0 and out["samples"] == 1  # the one the fake sampler kept
    assert out["offered_batches_per_s"] == 20.0 and out["sent"] == {"batches": len(memory)}
    # over the window, held insert included, not `--seconds`
    assert out["seconds"] == 0.5 and out["sent_batches_per_s"] == round(len(memory) / 0.5, 1)
    assert out["window_s"][1] - out["window_s"][0] == 0.5
    assert out["keys_per_insert"] == 4 and out["backlog"]["memory"]["active_before"] == 3
    assert out["backlog"]["memory"]["active_after"] == 7
    _assert_reported(out, run.events)
    # the part log's 4 new parts, 1 merge of 2 parts, over the 0.5 s window
    rates = {"new_parts_per_s": 8.0, "merges_per_s": 2.0, "parts_merged_per_s": 4.0}
    assert out["part_rates"] == {"memory": rates}


def test_a_refused_insert_or_connection_is_counted_and_the_other_inserts_go_on(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    events: list[Any] = []
    refused: list[bool] = []
    connects: list[Any] = []
    made: list[_Stores] = []
    inserted_by: set[int] = set()

    went_on = threading.Event()  # a batch sent after the refused one

    class _RefusesOnce(_Stores):
        def command(self, sql: str, settings: dict[str, Any] | None = None) -> None:
            if sql.lstrip().startswith("INSERT INTO loom.memory ("):
                inserted_by.add(id(self))
                if not refused:
                    refused.append(True)
                    raise TimeoutError("refused")
                went_on.set()
            super().command(sql, settings)

    now = [1000.0]  # `time.time`, which only the run's wait moves: a 0.5 s window

    def sleep(seconds: float) -> None:  # the run ends once a batch followed the refusal
        assert went_on.wait(5)
        now[0] += 0.5

    def client(env: Any) -> _Stores:
        # the run's and the sampler's clients connect, then the first publisher's cannot
        connects.append(env)
        if len(connects) == 3:
            raise ConnectionError("down")
        made.append(_RefusesOnce(events))
        return made[-1]

    monkeypatch.setattr(scale_load, "_env", lambda path: {})
    monkeypatch.setattr(scale_load, "ch_client", client)
    monkeypatch.setattr(scale_load, "own_stores", lambda ch: None)
    _fake_watcher(monkeypatch, events)
    clock = SimpleNamespace(monotonic=time.monotonic, sleep=sleep, time=lambda: now[0])
    monkeypatch.setattr(scale_load, "time", clock)
    args = argparse.Namespace(
        env=".env",
        org="scale-parts-r",
        publishers=2,
        interval_ms=50.0,
        keys=3,
        seconds=0.3,
        settle=0.0,
        out=str(tmp_path / "out.json"),
    )
    publish_parts(args)
    out = json.loads((tmp_path / "out.json").read_text())
    sent = out["sent"]
    # the run's own org, pace and batch size, and what the two publishers were offered
    assert (out["org"], out["interval_ms"], out["keys_per_insert"]) == ("scale-parts-r", 50.0, 3)
    assert out["offered_batches_per_s"] == 40.0
    # the sent rate counts landed batches only, not the refused one or the failed connect
    assert out["seconds"] == 0.5 and out["sent_batches_per_s"] == sent["batches"] / 0.5
    # the publisher that connected went on past its refused insert
    assert sent.pop("connect: ConnectionError") == 1 and sent.pop("TimeoutError") == 1
    assert set(sent) == {"batches"} and sent["batches"] >= 1
    # a batch counts once its inserts land, so never the refused one
    assert sent["batches"] == events.count("INSERT INTO loom.memory")
    # only the publisher that connected inserted: the other sent nothing, on no client
    assert inserted_by == {id(made[2])}


def test_the_sampler_counts_a_failed_sample_and_waits_a_second_between_samples(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    answers: list[Any] = [RuntimeError("busy"), {"memory": (1, 2, 0)}]

    def sample(ch: Any) -> Any:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    waits: list[float] = []

    class _Stop:  # set once the sampler has waited twice
        def is_set(self) -> bool:
            return len(waits) >= 2

        def wait(self, seconds: float) -> None:
            waits.append(seconds)

    monkeypatch.setattr(scale_load, "_partition_sample", sample)
    samples: list[Any] = []
    errors: list[str] = []
    scale_load._sample_every_second(None, _Stop(), samples, errors)  # type: ignore[arg-type]
    assert errors == ["RuntimeError"] and samples == [{"memory": (1, 2, 0)}]
    assert waits == [1.0, 1.0]


def test_a_publisher_keeps_its_pace_and_sends_the_ticks_a_slow_insert_missed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    """One publisher every 100 ms for 0.45 s on a fake clock, its first insert taking 0.3 s:
    the two ticks it missed go out at 0.3 with the one due then, and it keeps its pace
    after, so it sends a batch a tick (5) of `--keys` keys each."""
    events: list[Any] = []
    now = [0.0]  # `time.monotonic`, moved by the slow insert and the publisher's waits
    sent_at: list[float] = []
    stamped: list[int] = []  # each batch's `created_at`
    lock = threading.Lock()

    run_over = threading.Event()  # the clock reached the run's end

    class _Clocked(threading.Event):
        """The harness's events: a timed wait (the publishers') moves the clock on, and the
        run's end sets the event waited on."""

        def wait(self, timeout: float | None = None) -> bool:
            if timeout is None:  # the sampler's stop, set by the run
                return super().wait()
            with lock:
                now[0] = round(now[0] + timeout, 6)
                if now[0] >= 0.45:
                    self.set()
                    run_over.set()
            return self.is_set()

    class _FirstSlow(_Stores):
        def command(self, sql: str, settings: dict[str, Any] | None = None) -> None:
            if sql.lstrip().startswith("INSERT INTO loom.memory ("):
                with lock:
                    sent_at.append(now[0])
                    stamped.append(int(re.findall(r"toDateTime\((\d+)\)", sql)[0]))
                    if len(sent_at) == 1:
                        now[0] += 0.3
            super().command(sql, settings)

    def sleep(seconds: float) -> None:  # the run's wait ends when the clock reaches it
        if seconds == 0.45:
            run_over.wait(5)

    monkeypatch.setattr(scale_load, "_env", lambda path: {})
    monkeypatch.setattr(scale_load, "ch_client", lambda env: _FirstSlow(events))
    monkeypatch.setattr(scale_load, "own_stores", lambda ch: None)
    _fake_watcher(monkeypatch, events)
    # the module's own names only: the threading and time modules stay as they are
    harness_threading = SimpleNamespace(Thread=threading.Thread, Event=_Clocked)
    clock = SimpleNamespace(
        monotonic=lambda: now[0],
        sleep=sleep,
        time=lambda: 1000 + now[0] * 10,  # a wall clock ten times as fast, in whole seconds
        perf_counter=time.perf_counter,
    )
    monkeypatch.setattr(scale_load, "threading", harness_threading)
    monkeypatch.setattr(scale_load, "time", clock)
    args = argparse.Namespace(
        env=".env",
        org="scale-parts-t",
        publishers=1,
        interval_ms=100.0,
        keys=3,
        seconds=0.45,
        settle=0.0,
        out=str(tmp_path / "out.json"),
    )
    publish_parts(args)
    assert [round(t, 6) for t in sent_at] == [0.0, 0.3, 0.3, 0.3, 0.4]
    # each batch created when it is sent, as a flush's keys are, not at the run's start
    assert stamped == [1000, 1003, 1003, 1003, 1004]
    keys = [e[1] for e in events if isinstance(e, tuple) and e[0] == "keys"]
    assert keys == [(str(3 * i), "3") for i in range(5)]


def test_load_chs_keys_keep_their_spread_over_months_and_their_ids() -> None:
    """With no org or creation time of a run's own, the keys are spread over `months` and
    take their ids from the key number alone."""
    sql = scale_load._key_cte("single", 1, 1, 6, 0, 10, 1, 0)
    spread = f"toDateTime({scale_load.BASE_TS} - (n * 7919) % (6 * {scale_load.MONTH_S}))"
    assert f"{spread} AS created_at" in sql
    assert "MD5(toString(n))" in sql and "now()" not in sql


def test_the_fleet_spreads_its_writes_over_new_orgs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    """--orgs N sends write i to org <org>-<i % N>, each checked fresh, and counts the
    keys published over all of them."""
    keys = {"scale-fleet-t-0": 0, "scale-fleet-t-1": 0, "scale-fleet-t-2": 0}
    checked: list[str] = []
    bodies: list[dict[str, Any]] = []
    monkeypatch.setattr(scale_load, "_env", lambda path: {})
    monkeypatch.setattr(scale_load, "ch_client", lambda env: object())
    monkeypatch.setattr(scale_load, "published", lambda ch, org: checked.append(org) or keys[org])
    monkeypatch.setattr(scale_load, "_part_rates_after", lambda ch, t0, t1: {})

    def sampled(ch: Any, env: Any, settle: float, run_window: Any) -> Any:
        t0, t1, result = run_window()
        for org in keys:
            keys[org] = 2  # what the run published
        return t0, t1, result, {}

    monkeypatch.setattr(scale_load, "_sampled_run", sampled)
    real_client = httpx.AsyncClient

    def answer(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={})

    monkeypatch.setattr(
        "bench.scale_load.httpx.AsyncClient",
        lambda **kw: real_client(transport=httpx.MockTransport(answer), **kw),
    )
    args = argparse.Namespace(
        org="scale-fleet-t",
        env=".env",
        base_url="http://a",
        rate=200.0,
        seconds=0.03,
        namespaces=1,
        orgs=3,
        max_in_flight=8,
        timeout=5,
        settle=0.0,
        out=str(tmp_path / "out.json"),
    )
    fleet(args)
    assert [b["org"] for b in bodies] == [f"scale-fleet-t-{i % 3}" for i in range(6)]
    assert checked[:3] == list(keys)  # each checked before the run
    out = json.loads((tmp_path / "out.json").read_text())
    assert out["orgs"] == 3 and out["published"] == 6
    assert out["left_to_worker"] is None  # no Postgres to read it from
    # an org of the spread that already has keys stops the run before it writes
    keys.update({"scale-fleet-t-0": 0, "scale-fleet-t-1": 1, "scale-fleet-t-2": 0})
    bodies.clear()
    with pytest.raises(SystemExit, match="scale-fleet-t-1 already has keys"):
        fleet(args)
    assert bodies == []


def test_left_to_worker_counts_each_taken_over_delivery_once() -> None:
    """A delivery the SQL finds under a lease token other than its commit's was taken by
    the delivery worker: counted once however many samples see it, with one more sample
    after the run ends, and the connection closed."""
    orgs = ["scale-fleet-t-0", "scale-fleet-t-1"]
    samples = [
        [("scale-fleet-t-0", "ns0", 2)],
        [("scale-fleet-t-0", "ns0", 2), ("scale-fleet-t-1", "ns0", 4)],
        [("scale-fleet-t-1", "ns0", 4)],
    ]
    asked: list[Any] = []

    class Stop:
        """Set during the second wait: the run ends then, and one more sample follows."""

        waits = 0

        def is_set(self) -> bool:
            return self.waits >= 2

        def wait(self, timeout: float) -> bool:
            self.waits += 1
            return self.is_set()

    stop: Any = Stop()

    class Conn:
        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            asked.append((sql, *args))
            return samples.pop(0)

        async def close(self) -> None:
            asked.append("closed")

    seen: set[tuple[str, str, int]] = set()
    errors: list[str] = []
    asyncio.run(scale_load._watch_takeovers(Conn(), orgs, stop, seen, errors))
    assert seen == {("scale-fleet-t-0", "ns0", 2), ("scale-fleet-t-1", "ns0", 4)}
    sql = "SELECT org, namespace, seq FROM loom.memory_deliveries"
    sql += " WHERE org = ANY($1) AND lease_token > 1"
    assert asked == [(sql, orgs)] * 3 + ["closed"] and samples == []
    assert errors == []


def test_a_fleet_whose_postgres_watcher_cannot_connect_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    """The watcher connects before the run: a refused connection stops the run, rather
    than reporting no write left to the delivery worker."""

    async def connect(dsn: str) -> Any:
        raise OSError("connection refused")

    def sampled(*args: Any) -> Any:
        pytest.fail("the run started without its watcher")

    monkeypatch.setitem(sys.modules, "asyncpg", SimpleNamespace(connect=connect))
    monkeypatch.setattr(scale_load, "_env", lambda path: {"LOOM_PG_DSN": "postgres://x"})
    monkeypatch.setattr(scale_load, "ch_client", lambda env: object())
    monkeypatch.setattr(scale_load, "_new_org", lambda ch, org, env: None)
    monkeypatch.setattr(scale_load, "_sampled_run", sampled)
    args = argparse.Namespace(
        org="scale-fleet-t",
        env=".env.pg",
        base_url="http://a",
        rate=200.0,
        seconds=0.03,
        namespaces=1,
        orgs=1,
        max_in_flight=8,
        timeout=5,
        settle=0.0,
        out=str(tmp_path / "out.json"),
    )
    with pytest.raises(OSError, match="connection refused"):
        fleet(args)
