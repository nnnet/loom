"""The delivery drain-rate harness (`bench/scale_drain.py`): fake stores, fake lane rounds
and a fake clock."""

from __future__ import annotations

import argparse
import time
from types import SimpleNamespace
from typing import Any

import pytest

from bench import scale_drain as drain
from bench import scale_load
from server.memory.app import pg_delivery as app
from server.memory.store import pg_memory, pg_publish
from server.settings import settings


def test_the_gate_plan_spreads_40_revisions_a_namespace_over_500_orgs() -> None:
    plan = drain.drain_plan(20_000, 500, "r1")
    per_namespace: dict[tuple[str, str], int] = {}
    for scope in plan:
        per_namespace[scope] = per_namespace.get(scope, 0) + 1
    assert len(per_namespace) == 500 and set(per_namespace.values()) == {40}
    assert len({org for org, _ in plan}) == 500
    assert all(org.startswith("scale-drain-r1-") for org, _ in plan)
    # The oldest 500 leases, one claim batch, span every namespace.
    assert len(set(plan[:500])) == 500
    assert drain.commit_size(500) % 500 == 0


def test_one_namespace_fills_a_claim_batch() -> None:
    plan = drain.drain_plan(2_000, 1, "r1")
    assert set(plan[:500]) == {("scale-drain-r1-0", "ns0")}


def test_more_namespaces_than_orgs_share_the_500_orgs() -> None:
    plan = drain.drain_plan(1_000, 1_000, "r1")
    assert len({org for org, _ in plan}) == 500 and len(set(plan)) == 1_000


class Clock:
    def __init__(self) -> None:
        self.t = 0.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.t

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.t += seconds


def _rounds(clock: Clock, results: list[dict[str, Any]], owed: list[int]) -> tuple[Any, Any]:
    """A fake round that takes each result's seconds, and a backlog that reads `owed` in
    turn."""
    left = list(owed)

    async def run_round() -> drain.Round:
        r = dict(results.pop(0))
        clock.t += r.pop("seconds", 1.0)
        return drain.Round(**r)

    async def backlog() -> int:
        return left.pop(0)

    return run_round, backlog


async def _loop(clock: Clock, results: list[dict[str, Any]], owed: list[int], **kw: Any) -> Any:
    run_round, backlog = _rounds(clock, results, owed)
    probes = drain.Probes()
    with probes.installed():
        return await drain.drain_loop(
            run_round,
            backlog,
            probes,
            max_seconds=kw.get("max_seconds", 3600),
            now=clock.now,
            sleep=clock.sleep,
        )


@pytest.fixture(autouse=True)
def _interval(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "pg_publish_interval_ms", 250)


async def test_the_rates_count_the_wait_between_rounds_and_not_after_the_last() -> None:
    clock = Clock()
    full = {"claimed": 500, "published": 500, "seconds": 0.1}
    passes, wall, ended = await _loop(clock, [full, full], [500, 0])
    assert ended == "drained" and clock.sleeps == [pytest.approx(0.15)]
    assert wall == pytest.approx(0.35)
    for p in passes:
        p["sends"] = 2
    figures = drain.run_figures(passes, wall)
    assert figures["drain_rate"] == pytest.approx(1000 / 0.35)
    assert figures["pass_rate"] == pytest.approx(1000 / 0.2)
    assert figures["seconds_per_send"] == pytest.approx(0.05)
    assert figures["seconds_per_claim"] == pytest.approx(0.2 / 1000)


@pytest.mark.parametrize(
    ("interval_ms", "seconds", "wait"), [(250, 0.1, 0.15), (250, 1.0, 0.0), (0, 0.1, 0.0)]
)
async def test_a_round_starts_the_lanes_interval_after_the_last_one_started(
    monkeypatch: pytest.MonkeyPatch, interval_ms: int, seconds: float, wait: float
) -> None:
    monkeypatch.setattr(settings, "pg_publish_interval_ms", interval_ms)
    clock = Clock()
    first = {"claimed": 5, "published": 5, "seconds": seconds}
    _, _, ended = await _loop(clock, [first, {"claimed": 1, "published": 1}], [1, 0])
    assert ended == "drained" and clock.sleeps == [pytest.approx(wait)]


async def test_a_round_claiming_nothing_while_leases_run_waits_and_the_loop_ends_at_zero() -> None:
    clock = Clock()
    nothing = {"claimed": 0, "published": 0, "seconds": 0.05}
    results = [
        {"claimed": 3, "published": 1, "seconds": 0.05},
        nothing,
        {"claimed": 2, "published": 2},
    ]
    passes, _, ended = await _loop(clock, results, [2, 2, 0])
    assert ended == "drained" and len(passes) == 3
    assert clock.sleeps == [pytest.approx(0.2), pytest.approx(0.2)]
    assert not passes[0]["cut"]


async def test_max_seconds_ends_the_loop_with_the_backlog_left() -> None:
    clock = Clock()
    full = {"claimed": 500, "published": 500, "seconds": 30.0}
    passes, _, ended = await _loop(clock, [full] * 3, [10, 10, 10], max_seconds=63)
    assert ended == "max_seconds" and len(passes) == 3
    out = _out(ended=ended, verification={"missing": {"memory": 10}, "postgres": {"owed": 10}})
    assert drain.exit_reason(out).startswith("the drain ended: max_seconds")


@pytest.mark.parametrize(
    ("result", "ended"),
    [
        ({"claimed": 5, "published": 4, "failed": 1}, "voided: 1 failed publishes"),
        ({"claimed": 5, "published": 4, "unanswered": 1}, "voided: 1 claims got no answer"),
    ],
)
async def test_a_failed_or_unanswered_publish_voids_the_run(
    result: dict[str, Any], ended: str
) -> None:
    assert (await _loop(Clock(), [result], [1]))[2] == ended


async def test_a_round_is_a_pass_of_each_lane_then_the_audit_outbox(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "pg_publish_lanes", 3)
    passes: list[bool] = []

    async def lane_pass(*, outage: bool = False) -> app.LanePass:
        passes.append(outage)
        return app.LanePass(claimed=2, published=2)

    async def outbox(limit: int, **_: Any) -> int:
        assert len(passes) == 3
        return 1

    monkeypatch.setattr(app, "lane_pass", lane_pass)
    monkeypatch.setattr(app, "publish_audit_outbox", outbox)
    assert await drain.lane_round() == drain.Round(6, 6, 0, 0, 1)
    assert passes == [False] * 3


async def test_the_audit_outbox_stopping_a_pass_voids_it(monkeypatch: pytest.MonkeyPatch) -> None:
    async def claim_outbox(limit: int, **_: object) -> tuple[list[dict[str, Any]], int, float]:
        return [{"org": "o", "seq": 1}], 0, 0.0

    async def publish_audits(rows: list[dict[str, Any]], start_by: float) -> Exception:
        return pg_publish.ClaimExpired("start_by passed")

    monkeypatch.setattr(pg_memory, "claim_outbox", claim_outbox)
    monkeypatch.setattr(app, "_publish_audits", publish_audits)
    probes = drain.Probes()
    with probes.installed():
        assert await app.publish_audit_outbox(10) == 0
    assert probes.voided == "the audit outbox stopped a pass (ClaimExpired('start_by passed'))"
    assert app._stops_pass.__name__ == "_stops_pass"  # restored


def _claims(monkeypatch: pytest.MonkeyPatch, publish: Any) -> list[Any]:
    """Two claims of two namespaces and a suspect, the store calls faked, and `publish`
    in place of each send's publish."""

    async def renew(claims: list[Any]) -> list[Any]:
        return claims

    async def release(claims: list[Any], **_: Any) -> None:
        pass

    monkeypatch.setattr(pg_memory, "renew", renew)
    monkeypatch.setattr(pg_memory, "release", release)
    monkeypatch.setattr(pg_memory, "hold_back", release)
    monkeypatch.setattr(app, "_publish_marked", publish)
    claim = {"org": "o", "attempts": 0, "taken_over": False, "isolate": False}
    return [
        SimpleNamespace(
            **claim, namespace=ns, seq=i, suspect=suspect, deadline=time.monotonic() + 30
        )
        for i, (ns, suspect) in enumerate([("a", False), ("b", False), ("a", True)])
    ]


async def test_the_time_running_out_between_sends_is_a_cut_not_a_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def publish(batch: list[Any], run: Any, *, stub: bool = False) -> int:
        run.stop_at = 0.0
        return len(batch)

    claims = _claims(monkeypatch, publish)
    probes = drain.Probes()
    with probes.installed():
        assert await app.publish_claims(claims, refused=[], worker=True) == (2, 0)
    assert (probes.sends, probes.cut, probes.voided) == (1, True, "")
    assert app._Pass.check_time.__name__ == "check_time"  # restored


async def test_the_probes_count_the_sends_a_pass_starts(monkeypatch: pytest.MonkeyPatch) -> None:
    async def publish(batch: list[Any], run: Any, *, stub: bool = False) -> int:
        return len(batch)

    claims = _claims(monkeypatch, publish)
    probes = drain.Probes()
    with probes.installed():
        assert await app.publish_claims(claims, refused=[], worker=True) == (3, 0)
    # The claims of both namespaces together, then the suspect.
    assert (probes.sends, probes.cut) == (2, False) and probes.send_seconds >= 0
    assert app._try.__name__ == "_try"  # restored


async def test_the_drain_owes_the_audit_outbox_too(monkeypatch: pytest.MonkeyPatch) -> None:
    # A delivery claimed again defers its audit row: the drain waits for it.
    async def backlog(cap: int) -> Any:
        return SimpleNamespace(pending=0)

    async def outbox_backlog(cap: int) -> Any:
        return SimpleNamespace(pending=1)

    monkeypatch.setattr(pg_memory, "backlog", backlog)
    monkeypatch.setattr(pg_memory, "outbox_backlog", outbox_backlog)
    assert await drain.owed() == 1


async def test_a_failed_round_voids_the_run_and_keeps_the_rounds_before_it() -> None:
    clock = Clock()
    run_round, backlog = _rounds(clock, [{"claimed": 5, "published": 5}], [3])

    async def failing() -> drain.Round:
        if not clock.sleeps:
            return await run_round()
        raise TimeoutError("claim_due")

    probes = drain.Probes()
    with probes.installed():
        passes, _, ended = await drain.drain_loop(
            failing, backlog, probes, max_seconds=60, now=clock.now, sleep=clock.sleep
        )
    assert len(passes) == 1 and ended == "voided: a pass failed (TimeoutError: claim_due)"


def test_the_fences_are_the_lock_tables_statements_per_send() -> None:
    tally = drain.statement_tally(
        [
            ("Select", drain.FENCE_TABLE, 400, 4000.0),
            ("Insert", drain.FENCE_TABLE, 200, 2000.0),
            ("Insert", "loom.memory", 100, 500.0),
        ]
    )
    assert tally["fence_statements"] == 600 and tally["fence_seconds"] == 6.0
    fences = drain.fence_figures(tally, [{"sends": 100, "send_seconds": 12.0}])
    assert fences["fence_statements_per_send"] == 6.0
    assert fences["fence_seconds_per_send"] == pytest.approx(0.06)
    assert fences["fence_share"] == pytest.approx(0.5)


def _pass(**kw: Any) -> dict[str, Any]:
    base = {"claimed": 500, "published": 500, "sends": 2, "seconds": 2.0, "slept": 0.0}
    return {"cut": False, "send_seconds": 2.0, **base, **kw}


def test_the_projection_takes_the_fences_time_split_over_the_lanes_out_of_each_round() -> None:
    p = drain.projection([_pass(), _pass()], fence_s=2.0, lanes=2, interval_s=0.25)
    assert p["rate"] == pytest.approx(1000 / 3.0)  # each round 2 s less 0.5 s
    assert not p["upper_bound"]


def test_a_projected_round_still_lasts_the_interval_and_a_cut_is_an_upper_bound() -> None:
    short = _pass(seconds=0.1, slept=0.15)
    p = drain.projection([short, _pass(seconds=0.1)], fence_s=0.2, lanes=1, interval_s=0.25)
    assert p["rate"] == pytest.approx(1000 / 0.25)
    cut = drain.projection([_pass(cut=True)], fence_s=0.0, lanes=2, interval_s=0.25)
    assert cut["upper_bound"] and cut["rate"] == pytest.approx(250.0)


def test_the_decision_names_the_fences_before_more_lanes() -> None:
    assert drain.decision(50, 150, 60, 0.2).startswith("drop the KeeperMap fences")
    assert drain.decision(50, 80, 60, 0.2).startswith("more lanes")
    assert drain.decision(50, 80, 130, 0.2).startswith("set the lanes' interval")
    assert drain.decision(50, 80, 60, 0.95).endswith("lanes in more processes")
    assert drain.decision(120, 300, 200, 0.2) == "no change"


@pytest.mark.parametrize(
    ("rate", "verdict"),
    [(115.9, "fail"), (116.0, "below peak"), (346.9, "below peak"), (347.0, "keeps up at peak")],
)
def test_the_verdict_boundaries(rate: float, verdict: str) -> None:
    out = drain.verdict(rate)
    assert out["verdict"] == verdict
    assert (out["write_rate"], out["peak_rate"]) == (116.0, 347.0)
    if verdict == "below peak":
        assert out["peak_hour_backlog"] == round((347 - rate) * 3600)


def _measured(published: int, wall: float, **kw: Any) -> dict[str, Any]:
    p = _pass(published=published, seconds=wall / 2, send_seconds=wall / 2)
    return {
        "passes": [p],
        "wall_s": wall,
        "load_max": 1.0,
        "cpu_seconds": wall / 10,
        "pg_statements": {"source": "xact_commit", "count": 10},
        "loop_lag_p99_ms": 1.0,
        **kw,
    }


def _summary(measured: dict[str, Any], tally: dict[str, Any], **kw: Any) -> dict[str, Any]:
    kw = {"insert_p90_ms": 5.0, "gate_shape": True, **kw}
    return drain.summarize(
        measured,
        tally,
        100,
        kw["insert_p90_ms"],
        lanes=2,
        interval_s=0.25,
        gate_shape=kw["gate_shape"],
    )


def _out(**kw: Any) -> dict[str, Any]:
    base = {
        "ended": "drained",
        "verification": {"missing": {"memory": 0}, "postgres": {"owed": 0, "parked": 0}},
        "gate_shape": True,
        "verdict": None,
        "drain_rate": 0.0,
    }
    return {**base, **kw}


def test_the_verdict_is_the_measured_rate_never_the_projection() -> None:
    tally = {"fence_statements": 0, "fence_seconds": 2.0, "by_table": {}}
    out = _summary(_measured(500, 4.3137), tally)
    assert out["drain_rate"] < 116 and out["n1_projection"]["rate"] > 116
    assert out["verdict"]["verdict"] == "fail"
    assert out["n1_projection"]["derived"]
    assert out["decision"].startswith("drop the KeeperMap fences")
    assert drain.exit_reason(_out(**out)).startswith("drain rate 115.9")
    passing = _summary(_measured(500, 4.0), tally)
    assert passing["verdict"]["verdict"] == "below peak"
    assert drain.exit_reason(_out(**passing)) == ""


def test_a_saturated_run_gives_no_verdict() -> None:
    tally = {"fence_statements": 0, "fence_seconds": 0.0, "by_table": {}}
    out = _summary(_measured(500, 2.0, load_max=10_000.0), tally)
    assert out["saturated"] and out["verdict"] is None
    assert drain.exit_reason(_out(**out)) == "the run is saturated: no verdict"
    slow = _summary(_measured(500, 2.0), tally, insert_p90_ms=101.0)
    assert slow["saturated"] == ["ClickHouse insert p90 101 ms past 100"]


def test_another_shape_records_its_figures_without_a_verdict() -> None:
    tally = {"fence_statements": 0, "fence_seconds": 0.0, "by_table": {}}
    out = _summary(_measured(500, 10.0), tally, gate_shape=False)
    assert out["verdict"] is None and out["drain_rate"] == 50.0
    assert drain.exit_reason(_out(**out, **{"gate_shape": False})) == ""


def test_a_publish_left_undone_exits_non_zero() -> None:
    parked = _out(verification={"missing": {"memory": 0}, "postgres": {"parked": 2}})
    assert drain.exit_reason(parked) == "2 parked left in Postgres"
    missing = _out(verification={"missing": {"memory_embeddings": 1}, "postgres": {}})
    assert drain.exit_reason(missing) == "1 revisions missing from loom.memory_embeddings"


class FakePg:
    """Canned answers by statement."""

    def __init__(self, **answers: Any) -> None:
        self.answers = {
            "memory_current": 0,
            "memory_deliveries": 0,
            "audit_outbox": 0,
            "loom.authority": "postgres",
            "synchronous_standby_names": "FIRST 1 (loom_standby)",
            "synchronous_commit": "on",
            "pg_stat_replication": ["sync"],
            "pg_stat_activity": 0,
            "server_version": "16.4",
            **answers,
        }

    def _answer(self, sql: str) -> Any:
        return next(v for k, v in self.answers.items() if k in sql)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return self._answer(sql)

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        return [{"sync_state": s} for s in self._answer(sql)]


async def test_a_postgres_of_the_gates_profile_is_recorded() -> None:
    profile = await drain.postgres_profile(FakePg())
    assert profile == {
        "server_version": "16.4",
        "synchronous_standby_names": "FIRST 1 (loom_standby)",
        "synchronous_commit": "on",
        "standby_sync_state": ["sync"],
    }


@pytest.mark.parametrize(
    ("answers", "refusal"),
    [
        ({"memory_current": 3}, "memory heads of other orgs"),
        ({"memory_deliveries": 4}, "owes 4 memory deliveries"),
        ({"audit_outbox": 1}, "1 outbox audit rows"),
        ({"loom.authority": "clickhouse"}, "not postgres"),
        ({"synchronous_standby_names": ""}, "no synchronous standby"),
        ({"pg_stat_replication": ["async"]}, "no synchronous standby"),
        ({"pg_stat_replication": []}, "no synchronous standby"),
        ({"synchronous_commit": "local"}, "would not wait on the standby"),
        ({"pg_stat_activity": 2}, "2 other client sessions"),
    ],
)
async def test_a_postgres_the_figures_would_not_be_of_is_refused(
    answers: dict[str, Any], refusal: str
) -> None:
    with pytest.raises(SystemExit, match=refusal):
        await drain.postgres_profile(FakePg(**answers))


async def test_the_standbys_walsender_is_not_a_client_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The count reads client backends only: a walsender is no client.
    sql: list[str] = []
    pg = FakePg()
    fetchval = pg.fetchval

    async def seen(statement: str, *args: Any) -> Any:
        sql.append(statement)
        return await fetchval(statement, *args)

    monkeypatch.setattr(pg, "fetchval", seen)
    await drain.postgres_profile(pg)
    (activity,) = [s for s in sql if "pg_stat_activity" in s]
    assert "backend_type = 'client backend'" in activity


class FakeCh:
    def __init__(self, other: int, mine: int = 0) -> None:
        self.other, self.mine = other, mine

    def query(self, sql: str, parameters: Any = None) -> Any:
        n = self.mine if "startsWith(org, {p" in sql else self.other
        return SimpleNamespace(result_rows=[[n]])


def test_a_clickhouse_with_another_orgs_rows_or_this_runs_is_refused() -> None:
    with pytest.raises(SystemExit, match="memory rows of other orgs"):
        drain.check_clickhouse(FakeCh(other=1), "scale-drain-r1-")
    with pytest.raises(SystemExit, match="already have rows"):
        drain.check_clickhouse(FakeCh(other=0, mine=1), "scale-drain-r1-")
    drain.check_clickhouse(FakeCh(other=0), "scale-drain-r1-")


def test_an_env_naming_other_stores_than_the_lanes_settings_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "ch_host", "ch-a")
    monkeypatch.setattr(settings, "ch_port", 8123)
    monkeypatch.setattr(settings, "ch_database", "loom")
    monkeypatch.setattr(settings, "pg_dsn", "postgresql://pg-a/loom")
    same = {"LOOM_CH_HOST": "ch-a", "LOOM_PG_DSN": "postgresql://pg-a/loom"}
    drain.check_same_stores(same)
    with pytest.raises(SystemExit, match="LOOM_ENV_FILE"):
        drain.check_same_stores({**same, "LOOM_CH_HOST": "ch-b"})
    with pytest.raises(SystemExit, match="another Postgres"):
        drain.check_same_stores({**same, "LOOM_PG_DSN": "postgresql://pg-b/loom"})
    monkeypatch.setattr(settings, "ch_database", "other")
    with pytest.raises(SystemExit, match="reads only the loom database"):
        drain.check_same_stores(same)


def test_another_authority_or_a_providers_embedder_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import server.embedding

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    with pytest.raises(SystemExit, match="not postgres"):
        drain.check_process()
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    paid = SimpleNamespace(model_name="text-embedding-3-large")
    monkeypatch.setattr(server.embedding, "get_embedder", lambda: paid)
    with pytest.raises(SystemExit, match="not the fake one"):
        drain.check_process()
    monkeypatch.setattr(
        server.embedding, "get_embedder", lambda: SimpleNamespace(model_name="fake-ngram-3072")
    )
    drain.check_process()


def _args(*argv: str) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    drain.add_parser(p.add_subparsers(dest="cmd"), scale_load._number)
    return p.parse_args(["drain", "--out", "x.json", *argv])


def test_the_gate_shape_is_the_default(monkeypatch: pytest.MonkeyPatch) -> None:
    args = _args()
    assert (args.backlog, args.namespaces, args.updates) == (20_000, 500, False)
    assert (args.batch_rows, args.interval, args.lanes, args.max_seconds) == (None,) * 3 + (3600,)
    interval = type(settings).model_fields["pg_publish_interval_ms"].default
    monkeypatch.setattr(settings, "pg_publish_interval_ms", interval)  # the module's is 250
    assert drain.delivery_settings()["defaults"]


def test_batch_rows_interval_and_lanes_change_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("pg_delivery_batch_rows", "pg_publish_lanes"):
        monkeypatch.setattr(settings, name, getattr(settings, name))
    drain.apply_overrides(_args("--batch-rows", "250", "--interval", "0", "--lanes", "4"))
    recorded = drain.delivery_settings()
    assert recorded["pg_delivery_batch_rows"] == 250
    assert recorded["pg_publish_interval_ms"] == 0
    assert recorded["pg_publish_lanes"] == 4
    assert not recorded["defaults"]
