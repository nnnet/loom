"""The publication lanes' drain rate: `scale_load.py drain`.

Stages a backlog of committed revisions nobody published, over `--namespaces`
namespaces, then runs the real lane pass (`pg_delivery.lane_pass`) in this process, a pass
of each of `LOOM_PG_PUBLISH_LANES` lanes side by side in each round, the lanes' interval
between round starts, until nothing is owed (`owed`): revisions published a second, from
the first round's start, with the waits between rounds included. The verdict is read
against a cell's write rate (`WRITE_RATE`, `PEAK_RATE`), from the gate's shape at the
default settings (storage-authority.md, "Release gates"). Point it only at a ClickHouse
and a Postgres of its own, with nothing else connected to the Postgres: a server there
would publish the backlog too.

    PYTHONPATH=$PWD .venv/bin/python bench/scale_load.py drain --namespaces 500 \\
        --out bench/out/scale/drain-500.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import resource
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from typing import Any

from bench.scale_load import _env, _pct, _pg_run, _save, ch_client, flush_logs, own_pg_stores
from bench.scale_load import own_stores as own_ch_stores

# A cell's mean write rate, and its peak, in revisions a second (the cell sizing in
# docs/architecture/storage-authority.md, "Release gates").
WRITE_RATE = 116.0
PEAK_RATE = 347.0
# The gate's shape: a cell's backlog after an outage, one revision in each of its
# active namespaces per claim batch.
GATE_BACKLOG = 20_000
GATE_NAMESPACES = 500
MAX_ORGS = 500
VALUE_BYTES = 4096  # bench/cell_trigger_gate.py's value size
FENCE_TABLE = "loom._migration_lock"  # the KeeperMap table the publication fences use
SUBJECT = "process:benchmark"
TAG = "pg_lanes"
# A run past either is saturated and gives no verdict.
MAX_LOAD_PER_CORE = 0.5
MAX_INSERT_P90_MS = 100.0
CPU_LIMIT_SHARE = 0.9


def drain_plan(backlog: int, namespaces: int, run: str) -> list[tuple[str, str]]:
    """The (org, namespace) of each staged revision, in commit order: round-robin over
    the namespaces, so the oldest leases mix them as a cell's stream does. The
    namespaces spread over min(namespaces, 500) orgs."""
    orgs = min(namespaces, MAX_ORGS)
    scopes = [(f"scale-drain-{run}-{j % orgs}", f"ns{j}") for j in range(namespaces)]
    return [scopes[i % namespaces] for i in range(backlog)]


def commit_size(namespaces: int) -> int:
    """Revisions a staging commit carries: whole rounds of the namespaces, so every
    commit holds each namespace and the claims, ordered by lease, still mix them (one
    commit's leases are equal)."""
    return namespaces * math.ceil(100 / namespaces)


def _value(key: str, revised: bool) -> str:
    prefix = f"Delivery drain {key}{' revised' if revised else ''}: "
    return prefix + ("abcdefghijklmnopqrstuvwxyz " * VALUE_BYTES)[: VALUE_BYTES - len(prefix)]


def _rows(
    plan: Sequence[tuple[str, str]], heads: Sequence[dict[str, Any]] | None
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The version rows and audit rows of `plan`'s revisions: new keys, or with `heads`
    a revision of each head."""
    from server.core.hashing import sha256_value
    from server.memory.store import pg_memory, pg_publish
    from server.memory.store.rows import (
        MemoryRow,
        build_first_version_row,
        build_memory_version_row,
        build_revision_row,
        next_version,
        version_over,
        written_now,
    )

    rows, audits = [], []
    for i, (org, namespace) in enumerate(plan):
        key = f"drain/{i}"
        value = _value(key, revised=heads is not None)
        new = {
            "value": json.dumps(value),
            "content_sha256": sha256_value(value),
            "actor": SUBJECT,
            "source_class": "asserted",
        }
        if heads is None:
            first = build_first_version_row(
                {
                    **new,
                    "org": org,
                    "namespace": namespace,
                    "agent": "bench",
                    "memory_key": key,
                    "memory_type": "semantic",
                    "version": next_version(),
                },
                now=written_now(),
            )
            row = build_memory_version_row(MemoryRow.from_snapshot(first))
        else:
            head = heads[i]
            row = build_revision_row(
                MemoryRow.from_snapshot(head),
                {**new, "version": version_over(int(head["version"])), "updated_at": written_now()},
            )
        row = pg_memory.decode_row(pg_memory.encode_row(row))
        rows.append(row)
        audits.append(pg_publish.audit_row_for(row, request_id="", writer=SUBJECT))
    return rows, audits


def _documents(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """A search document of each row, as its writer stages it: one fixed vector of the
    embedder's size stands for the vectors a writer computes, so no model is called."""
    from server.embedding import get_embedder
    from server.memory.store.rows import search_document_row

    embedder = get_embedder()
    vector = [1.0] + [0.0] * (embedder.dim - 1)
    return [
        search_document_row(
            row,
            embedding_model=embedder.model_name,
            embedding=vector,
            key_embedding=vector,
            key_text=str(row["memory_key"]),
            excerpt=json.loads(row["value"]),
        )
        for row in rows
    ]


async def stage(
    plan: Sequence[tuple[str, str]],
    namespaces: int,
    heads: Sequence[dict[str, Any]] | None = None,
    *,
    staged: bool = True,
) -> list[dict[str, Any]]:
    """Commit `plan`'s revisions owing their memory row, search document and audit row,
    with their documents' vectors staged (none with `staged` False) and no lease held; the
    rows as committed, returned once the last commit's deliveries are due
    (`pg_memory.DUE_AFTER_S` after it), so a lane may claim every one."""
    from server.memory.store import pg_memory

    targets = pg_memory.MEMORY_ROW | pg_memory.SEARCH_DOC | pg_memory.AUDIT_ROW
    size = commit_size(namespaces)
    committed: list[dict[str, Any]] = []
    for start in range(0, len(plan), size):
        chunk = plan[start : start + size]
        rows, audits = _rows(chunk, None if heads is None else heads[start : start + size])
        # The run's namespaces are its own and hold no review rule, so none is read.
        rules = {(str(r["org"]), str(r["namespace"])): "" for r in rows}
        done = await pg_memory.commit_versions(
            rows,
            audits,
            writer=SUBJECT,
            rules=rules,
            targets=targets,
            documents=_documents(rows) if staged else (),
        )
        if len(done.seqs) != len(rows):
            raise SystemExit(f"staging committed {len(done.seqs)} of {len(rows)} revisions")
        committed.extend(done.rows)
    await asyncio.sleep(2 * pg_memory.DUE_AFTER_S)
    return committed


async def owed() -> int:
    """What the drain still owes: deliveries a search waits for, and audit outbox rows
    (a re-claimed delivery defers its audit row there), parked ones aside."""
    from server.memory.store import pg_memory

    return (await pg_memory.backlog(1)).pending + (await pg_memory.outbox_backlog(1)).pending


@dataclass
class Round:
    """What a round of lane passes did, and the audit outbox after it."""

    claimed: int = 0
    published: int = 0
    failed: int = 0
    unanswered: int = 0
    published_audits: int = 0


async def lane_round() -> Round:
    """A pass of each of `LOOM_PG_PUBLISH_LANES` lanes side by side, then the audit outbox
    the delivery worker publishes (a delivery claimed again defers its audit row there)."""
    from server.memory.app import pg_delivery
    from server.settings import settings

    out = Round()
    lanes = [pg_delivery.lane_pass() for _ in range(settings.pg_publish_lanes)]
    for done in await asyncio.gather(*lanes):
        out.claimed += done.claimed
        out.published += done.published
        out.failed += done.failed
        out.unanswered += done.unanswered
    out.published_audits = await pg_delivery.publish_audit_outbox(settings.pg_delivery_batch_rows)
    return out


class Probes:
    """What `Round` does not say: the sends a round started and their seconds, whether a
    pass's time ran out, and what stopped the audit outbox, if anything."""

    def __init__(self) -> None:
        self.voided = ""
        self.reset()

    def reset(self) -> None:
        self.sends = 0
        self.send_seconds = 0.0
        self.cut = False

    @contextmanager
    def installed(self) -> Iterator[None]:
        from server.memory.app import pg_delivery as app

        send, check_time, stops_pass = app._try, app._Pass.check_time, app._stops_pass

        async def timed(batch: list[Any], run: Any, **kwargs: Any) -> Exception | None:
            self.sends += 1
            began = time.perf_counter()
            try:
                return await send(batch, run, **kwargs)
            finally:
                self.send_seconds += time.perf_counter() - began

        def timed_out(run: app._Pass) -> None:
            try:
                check_time(run)
            except app._Stopped:
                self.cut = True
                raise

        async def outbox_stops(error: Exception) -> bool:
            stops = await stops_pass(error)
            if stops:
                self.voided = f"the audit outbox stopped a pass ({error!r})"
            return stops

        # Module globals or a method, looked up when called.
        app._try = timed  # type: ignore[assignment]
        app._Pass.check_time = timed_out  # type: ignore[method-assign, assignment]
        app._stops_pass = outbox_stops
        try:
            yield
        finally:
            app._try = send
            app._Pass.check_time = check_time  # type: ignore[method-assign]
            app._stops_pass = stops_pass


async def drain_loop(
    run_round: Callable[[], Awaitable[Round]],
    owed: Callable[[], Awaitable[int]],
    probes: Probes,
    *,
    max_seconds: float,
    now: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> tuple[list[dict[str, Any]], float, str]:
    """Run rounds as the lanes pass, a round starting `LOOM_PG_PUBLISH_INTERVAL_MS` after
    the last one started, until `owed()` reads zero; returns each round's figures, the
    wall seconds, and why the loop ended."""
    from server.settings import settings

    interval = settings.pg_publish_interval_ms / 1000
    passes: list[dict[str, Any]] = []
    start = now()
    while True:
        probes.reset()
        began = now()
        try:
            result = await run_round()
        except Exception as e:  # noqa: BLE001 — a failed round voids the run; the rest is kept
            return passes, now() - start, f"voided: a pass failed ({type(e).__name__}: {e})"
        ended = now()
        passes.append(
            {
                **asdict(result),
                "sends": probes.sends,
                "send_seconds": round(probes.send_seconds, 4),
                "seconds": ended - began,
                "cut": probes.cut,
                "slept": 0.0,
            }
        )
        if probes.voided:
            return passes, ended - start, f"voided: {probes.voided}"
        if result.failed:
            return passes, ended - start, f"voided: {result.failed} failed publishes"
        if result.unanswered:
            return passes, ended - start, f"voided: {result.unanswered} claims got no answer"
        if await owed() == 0:
            return passes, ended - start, "drained"
        wait = max(0.0, interval - (ended - began))
        if ended + wait - start > max_seconds:
            return passes, ended - start, "max_seconds"
        await sleep(wait)
        passes[-1]["slept"] = wait


def run_figures(passes: Sequence[dict[str, Any]], wall_s: float) -> dict[str, float]:
    """The run's rates: published over its wall time (the waits included) and over the
    rounds' own seconds, and the rounds' seconds per send started and per claim."""
    published = sum(p["published"] for p in passes)
    pass_s = sum(p["seconds"] for p in passes)
    sends = sum(p["sends"] for p in passes)
    claims = sum(p["claimed"] for p in passes)
    return {
        "published": published,
        "wall_seconds": wall_s,
        "pass_seconds": pass_s,
        "drain_rate": published / wall_s if wall_s else 0.0,
        "pass_rate": published / pass_s if pass_s else 0.0,
        "seconds_per_send": pass_s / sends if sends else 0.0,
        "seconds_per_claim": pass_s / claims if claims else 0.0,
    }


def statement_tally(rows: Sequence[Sequence[Any]]) -> dict[str, Any]:
    """`system.query_log`'s statements of the window by (query_kind, table): each row is
    (query_kind, table, statements, summed query_duration_ms); the fences' are those on
    `FENCE_TABLE`."""
    by_table = {
        f"{kind} {table}": {"statements": int(n), "ms": float(ms)} for kind, table, n, ms in rows
    }
    fences = [r for r in rows if r[1] == FENCE_TABLE]
    return {
        "by_table": by_table,
        "fence_statements": sum(int(r[2]) for r in fences),
        "fence_seconds": sum(float(r[3]) for r in fences) / 1000,
    }


def fence_figures(tally: dict[str, Any], passes: Sequence[dict[str, Any]]) -> dict[str, float]:
    """The fences' statements and seconds per send started, and their share of the
    sends' seconds."""
    sends = sum(p["sends"] for p in passes)
    send_s = sum(p["send_seconds"] for p in passes)
    if not sends:
        return {"fence_statements_per_send": 0.0, "fence_seconds_per_send": 0.0, "fence_share": 0.0}
    return {
        "fence_statements_per_send": tally["fence_statements"] / sends,
        "fence_seconds_per_send": tally["fence_seconds"] / sends,
        "fence_share": tally["fence_seconds"] / send_s if send_s else 0.0,
    }


def projection(
    passes: Sequence[dict[str, Any]], fence_s: float, lanes: int, interval_s: float
) -> dict[str, Any]:
    """The rate with the fences' time taken out of the rounds, derived and never the
    verdict: each round loses its share of the fences' seconds, split over the lanes that
    sent side by side, and every round but the last still lasts the lanes' interval. A
    cut pass makes it an upper bound."""
    pass_s = sum(p["seconds"] for p in passes)
    if not pass_s:
        return {"rate": 0.0, "upper_bound": False}
    spent = 0.0
    for i, p in enumerate(passes):
        left = p["seconds"] * (1 - fence_s / pass_s / lanes)
        spent += left if i == len(passes) - 1 else max(interval_s, left)
    published = sum(p["published"] for p in passes)
    return {
        "rate": published / spent if spent > 0 else 0.0,
        "upper_bound": any(p["cut"] for p in passes),
    }


def verdict(rate: float) -> dict[str, Any]:
    """The gate on the measured rate: below a cell's write rate it fails; up to its peak
    it passes below peak, with the backlog a peak hour adds."""
    out: dict[str, Any] = {"write_rate": WRITE_RATE, "peak_rate": PEAK_RATE, "rate": rate}
    if rate < WRITE_RATE:
        out["verdict"] = "fail"
    elif rate < PEAK_RATE:
        out["verdict"] = "below peak"
        out["peak_hour_backlog"] = round((PEAK_RATE - rate) * 3600)
    else:
        out["verdict"] = "keeps up at peak"
    return out


def decision(rate: float, projected: float, pass_rate: float, cpu_share: float) -> str:
    """The change an unsaturated run's figures call for, read in order (results.md,
    "Delivery drain rate")."""
    if rate >= WRITE_RATE:
        return "no change"
    if projected >= WRITE_RATE:
        return "drop the KeeperMap fences from the delivery sends, before more lanes"
    if pass_rate >= WRITE_RATE:
        return "set the lanes' interval and batch in the hosted values"
    if cpu_share >= CPU_LIMIT_SHARE:
        return "the process is at its CPU limit: lanes in more processes"
    return "more lanes (LOOM_PG_PUBLISH_LANES)"


def saturation(load_max: float, cores: int, insert_p90_ms: float) -> list[str]:
    """Why a run is saturated, if it is."""
    why = []
    if load_max > cores * MAX_LOAD_PER_CORE:
        why.append(f"1-minute load {load_max:.1f} past half of {cores} cores")
    if insert_p90_ms > MAX_INSERT_P90_MS:
        why.append(f"ClickHouse insert p90 {insert_p90_ms:.0f} ms past {MAX_INSERT_P90_MS:.0f}")
    return why


def delivery_settings() -> dict[str, Any]:
    """The LOOM_PG_DELIVERY_* and LOOM_PG_PUBLISH_* settings this run reads, and whether
    all are the defaults."""
    from server.settings import settings

    fields = {
        n: f
        for n, f in type(settings).model_fields.items()
        if n.startswith(("pg_delivery_", "pg_publish_"))
    }
    values = {n: getattr(settings, n) for n in fields}
    return {**values, "defaults": all(values[n] == f.default for n, f in fields.items())}


# --- refusals ---------------------------------------------------------------------------


async def postgres_profile(conn: Any) -> dict[str, Any]:
    """Refuse a Postgres the run's figures would not be of: other rows, another authority,
    no synchronous standby, or another client session. Returns its profile."""
    await own_pg_stores(conn)
    owed = await conn.fetchval("SELECT count(*) FROM loom.memory_deliveries WHERE NOT settled")
    outbox = await conn.fetchval("SELECT count(*) FROM loom.audit_outbox")
    if owed or outbox:
        raise SystemExit(
            f"this Postgres owes {owed} memory deliveries and {outbox} outbox audit rows "
            "already: the run would publish them too"
        )
    authority = await conn.fetchval("SELECT authority FROM loom.authority")
    if authority != "postgres":
        raise SystemExit(f"the recorded authority is {authority!r}, not postgres")
    names = await conn.fetchval("SHOW synchronous_standby_names")
    commit = await conn.fetchval("SHOW synchronous_commit")
    states = [
        r["sync_state"] for r in await conn.fetch("SELECT sync_state FROM pg_stat_replication")
    ]
    if not names or "sync" not in states:
        raise SystemExit(
            "no synchronous standby is streaming (dev/ci_start_postgres.sh starts one): "
            "the gate's profile commits on one"
        )
    if commit in ("off", "local"):
        raise SystemExit(f"synchronous_commit is {commit}: commits would not wait on the standby")
    others = await conn.fetchval(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()"
    )
    if others:
        raise SystemExit(
            f"{others} other client sessions are connected to this Postgres: a server there "
            "would publish the backlog too"
        )
    return {
        "server_version": await conn.fetchval("SHOW server_version"),
        "synchronous_standby_names": names,
        "synchronous_commit": commit,
        "standby_sync_state": states,
    }


def check_process() -> None:
    """Refuse a process configured for another authority or a provider's embedder."""
    from server.embedding import get_embedder
    from server.settings import settings

    if settings.storage_authority != "postgres":
        raise SystemExit(
            "LOOM_STORAGE_AUTHORITY is not postgres: "
            "the publication lanes run only under the Postgres authority"
        )
    if not settings.pg_delivery_enabled:
        raise SystemExit("LOOM_PG_DELIVERY_ENABLED is off")
    model = get_embedder().model_name
    if not model.startswith("fake-"):
        raise SystemExit(f"the embedder is {model}, not the fake one: the run would spend")


def check_same_stores(env: dict[str, str]) -> None:
    """Refuse an `--env` naming other stores than the lanes' settings (`LOOM_ENV_FILE`):
    the run would check and verify one pair of stores and drain another. The harness's
    statements read the `loom` database, so the lanes' must be that one too."""
    from server.settings import settings

    if settings.ch_database != "loom":
        raise SystemExit(
            f"the lanes' settings name ClickHouse database {settings.ch_database}: "
            "the harness reads only the loom database"
        )
    harness = (env.get("LOOM_CH_HOST", "localhost"), int(env.get("LOOM_CH_PORT", "8123")))
    lanes = (settings.ch_host, settings.ch_port)
    if harness != lanes:
        raise SystemExit(
            f"--env names ClickHouse {harness}, the lanes' settings {lanes}: "
            "point LOOM_ENV_FILE at the same file"
        )
    if env.get("LOOM_PG_DSN", "") != settings.pg_dsn:
        raise SystemExit(
            "--env names another Postgres than the lanes' settings: point LOOM_ENV_FILE "
            "at the same file"
        )


def check_clickhouse(ch: Any, prefix: str) -> None:
    own_ch_stores(ch)
    mine = ch.query(
        "SELECT count() FROM loom.memory WHERE startsWith(org, {p:String})",
        parameters={"p": prefix},
    ).result_rows[0][0]
    if mine:
        raise SystemExit(f"orgs {prefix}* already have rows: give each run a --run of its own")


# --- the run ----------------------------------------------------------------------------


@dataclass
class Samples:
    loop_lag_s: list[float]
    load: list[float]
    waits: Counter[str]


async def _sample(stop: asyncio.Event, pg_conn: Any, out: Samples) -> None:
    """Every 100 ms the event loop's lag; every second the host's 1-minute load and the
    busy Postgres client sessions' wait events (SyncRep is a commit waiting on the
    standby)."""
    tick = 0
    while not stop.is_set():
        began = time.perf_counter()
        await asyncio.sleep(0.1)
        out.loop_lag_s.append(max(0.0, time.perf_counter() - began - 0.1))
        tick += 1
        if tick % 10 == 0:
            out.load.append(os.getloadavg()[0])
            for r in await pg_conn.fetch(
                "SELECT wait_event_type, wait_event, count(*) AS n FROM pg_stat_activity "
                "WHERE backend_type = 'client backend' AND state <> 'idle' "
                "AND wait_event IS NOT NULL AND pid <> pg_backend_pid() GROUP BY 1, 2"
            ):
                out.waits[f"{r['wait_event_type']}:{r['wait_event']}"] += int(r["n"])


async def _pg_statements(conn: Any) -> tuple[str, int]:
    """Statements Postgres has run: pg_stat_statements' calls when it is loaded, else this
    database's committed transactions."""
    import asyncpg

    try:
        return "pg_stat_statements", int(
            await conn.fetchval("SELECT coalesce(sum(calls), 0) FROM pg_stat_statements")
        )
    except (asyncpg.UndefinedTableError, asyncpg.ObjectNotInPrerequisiteStateError):
        return "xact_commit", int(
            await conn.fetchval(
                "SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()"
            )
        )


async def drain_backlog(
    args: argparse.Namespace, plan: list[tuple[str, str]], dsn: str
) -> dict[str, Any]:
    """Stage, then drain and measure, in a connected process."""
    import asyncpg

    from server.core.ch import set_query_tag
    from server.memory.app import pg_delivery
    from server.memory.store import pg_publish

    set_query_tag(TAG)
    # As the lanes do before their first pass.
    pg_delivery.split_sends(await pg_publish.read_partitions())
    probes = Probes()
    heads = None
    if args.updates:
        heads = await stage(plan, args.namespaces)
        with probes.installed():
            _, _, ended = await drain_loop(lane_round, owed, probes, max_seconds=args.max_seconds)
        if ended != "drained":
            raise SystemExit(f"the keys to revise did not drain: {ended}")
    committed = await stage(plan, args.namespaces, heads)
    sampler = await asyncpg.connect(dsn)
    samples = Samples([], [], Counter())
    stop = asyncio.Event()
    try:
        statements_kind, statements_before = await _pg_statements(sampler)
        cpu_before = resource.getrusage(resource.RUSAGE_SELF)
        task = asyncio.create_task(_sample(stop, sampler, samples))
        t0 = time.time()
        with probes.installed():
            passes, wall_s, ended = await drain_loop(
                lane_round, owed, probes, max_seconds=args.max_seconds
            )
        t1 = time.time()
        stop.set()
        await task
        cpu_after = resource.getrusage(resource.RUSAGE_SELF)
        _, statements_after = await _pg_statements(sampler)
    finally:
        stop.set()
        await sampler.close()
    cpu_s = (cpu_after.ru_utime - cpu_before.ru_utime) + (cpu_after.ru_stime - cpu_before.ru_stime)
    return {
        "window_s": [t0, t1],
        "passes": passes,
        "wall_s": wall_s,
        "ended": ended,
        "versions": {
            (r["org"], r["namespace"], r["memory_key"]): int(r["version"]) for r in committed
        },
        "cpu_seconds": cpu_s,
        # Less the sampler's own reads, one a second.
        "pg_statements": {
            "source": statements_kind,
            "count": statements_after - statements_before - len(samples.load),
        },
        "loop_lag_p99_ms": _pct([x * 1000 for x in samples.loop_lag_s], 99),
        "load_max": max(samples.load, default=os.getloadavg()[0]),
        "pg_waits": dict(samples.waits.most_common()),
    }


def clickhouse_window(ch: Any, t0: float, t1: float) -> tuple[dict[str, Any], int, float]:
    """The window's statements by kind and table, all of them, and the inserts' p90 ms."""
    flush_logs(ch, log="query_log")
    window = (
        "type != 'QueryStart' AND event_time_microseconds BETWEEN "
        "fromUnixTimestamp64Micro({a:Int64}) AND fromUnixTimestamp64Micro({b:Int64})"
    )
    params = {"a": int(t0 * 1e6), "b": int(t1 * 1e6)}
    rows = ch.query(
        "SELECT toString(query_kind), table, count(), sum(query_duration_ms) FROM system.query_log "
        f"ARRAY JOIN tables AS table WHERE {window} GROUP BY 1, 2 ORDER BY 3 DESC",
        parameters=params,
    ).result_rows
    total, p90 = ch.query(
        "SELECT count(), quantileIf(0.9)(query_duration_ms, query_kind = 'Insert') "
        f"FROM system.query_log WHERE {window}",
        parameters=params,
    ).result_rows[0]
    return statement_tally(rows), int(total), float(p90 if math.isfinite(p90) else 0.0)


def verify(ch: Any, prefix: str, versions: dict[tuple[str, str, str], int]) -> dict[str, Any]:
    """Every staged revision in `loom.memory` and `loom.memory_embeddings` at its version."""
    out = {}
    for table in ("memory", "memory_embeddings"):
        got = {
            (o, n, k): int(v)
            for o, n, k, v in ch.query(
                f"SELECT org, namespace, memory_key, max(version) FROM loom.{table} "
                "WHERE startsWith(org, {p:String}) GROUP BY org, namespace, memory_key",
                parameters={"p": prefix},
            ).result_rows
        }
        out[table] = sum(1 for key, version in versions.items() if got.get(key) != version)
    return {"missing": out}


async def postgres_after(conn: Any) -> dict[str, int]:
    """What the drain left in Postgres: owed deliveries, parked ones, outbox rows."""
    return {
        "owed": int(
            await conn.fetchval("SELECT count(*) FROM loom.memory_deliveries WHERE NOT settled")
        ),
        "parked": int(
            await conn.fetchval(
                "SELECT count(*) FROM loom.memory_deliveries "
                "WHERE lease_until = 'infinity' AND NOT settled"
            )
        ),
        "outbox": int(await conn.fetchval("SELECT count(*) FROM loom.audit_outbox")),
    }


def summarize(
    measured: dict[str, Any],
    tally: dict[str, Any],
    ch_statements: int,
    insert_p90_ms: float,
    *,
    lanes: int,
    interval_s: float,
    gate_shape: bool,
) -> dict[str, Any]:
    """The run's figures, the N+1 projection, saturation, and, for the gate's shape at
    the default settings, the verdict and the change it calls for."""
    passes = measured["passes"]
    figures = run_figures(passes, measured["wall_s"])
    sends = sum(p["sends"] for p in passes)
    fences = fence_figures(tally, passes)
    projected = projection(passes, tally["fence_seconds"], lanes, interval_s)
    cores = os.cpu_count() or 1
    why = saturation(measured["load_max"], cores, insert_p90_ms)
    cpu_share = measured["cpu_seconds"] / measured["wall_s"] if measured["wall_s"] else 0.0
    out: dict[str, Any] = {
        **figures,
        **fences,
        "n1_projection": {**projected, "derived": True},
        "clickhouse_statements_per_send": ch_statements / sends if sends else 0.0,
        "postgres_statements_per_send": measured["pg_statements"]["count"] / sends
        if sends
        else 0.0,
        "cpu_share": cpu_share,
        "loop_lag_p99_ms": measured["loop_lag_p99_ms"],
        "load_max": measured["load_max"],
        "cores": cores,
        "insert_p90_ms": insert_p90_ms,
        "saturated": why,
        "verdict": None,
    }
    if gate_shape and not why:
        out["verdict"] = verdict(figures["drain_rate"])
        out["decision"] = decision(
            figures["drain_rate"], projected["rate"], figures["pass_rate"], cpu_share
        )
    return out


def drain(args: argparse.Namespace) -> None:
    """Stage `--backlog` revisions over `--namespaces` namespaces and time the lanes'
    passes until they are all published; see the module docstring."""
    from server.cli import _ch
    from server.settings import settings
    from server.wiring import wire

    env = _env(args.env)
    check_same_stores(env)
    apply_overrides(args)
    check_process()
    prefix = f"scale-drain-{args.run}-"
    plan = drain_plan(args.backlog, args.namespaces, args.run)
    ch = ch_client(env)
    check_clickhouse(ch, prefix)
    dsn = settings.pg_dsn
    profile = _pg_run(env, postgres_profile)
    wire()
    orgs = sorted({org for org, _ in plan})
    measured: dict[str, Any] = {}

    async def go(_: Any) -> None:
        measured.update(await drain_backlog(args, plan, dsn))

    shutdown = ""
    try:
        _ch.run_connected(go, orgs=orgs)
    except Exception as e:  # a shutdown that fails after the drain keeps its figures
        if not measured:
            raise
        shutdown = f"{type(e).__name__}: {e}"
    t0, t1 = measured["window_s"]
    tally, ch_statements, insert_p90 = clickhouse_window(ch, t0, t1)
    checked = verify(ch, prefix, measured.pop("versions"))
    checked["postgres"] = _pg_run(env, postgres_after)
    delivery = delivery_settings()
    gate_shape = (
        args.backlog == GATE_BACKLOG
        and args.namespaces == GATE_NAMESPACES
        and not args.updates
        and delivery["defaults"]
    )
    out = {
        "run": args.run,
        "backlog": args.backlog,
        "namespaces": args.namespaces,
        "orgs": len(orgs),
        "updates": args.updates,
        "value_bytes": VALUE_BYTES,
        "settings": delivery,
        "postgres": profile,
        "gate_shape": gate_shape,
        "ended": measured["ended"],
        "shutdown_error": shutdown,
        "verification": checked,
        **summarize(
            measured,
            tally,
            ch_statements,
            insert_p90,
            lanes=settings.pg_publish_lanes,
            interval_s=settings.pg_publish_interval_ms / 1000,
            gate_shape=gate_shape,
        ),
        "statements": tally["by_table"],
        "pg_statements": measured["pg_statements"],
        "pg_waits": measured["pg_waits"],
        "passes": measured["passes"],
        "window_s": [round(t0, 3), round(t1, 3)],
    }
    _save(args.out, out)
    print(
        json.dumps(
            {k: v for k, v in out.items() if k not in ("passes", "statements")},
            indent=1,
            default=str,
        )
    )
    if why := exit_reason(out):
        raise SystemExit(why)


def apply_overrides(args: argparse.Namespace) -> None:
    """`--batch-rows`, `--interval` and `--lanes`, for this run's process alone: the lane
    passes read the settings when they run."""
    from server.settings import settings

    if args.batch_rows is not None:
        settings.pg_delivery_batch_rows = args.batch_rows
    if args.interval is not None:
        settings.pg_publish_interval_ms = args.interval
    if args.lanes is not None:
        settings.pg_publish_lanes = args.lanes


def exit_reason(out: dict[str, Any]) -> str:
    """Why the run exits non-zero, or "": the drain did not finish or left work undone, or
    a gate run has no verdict or a failing one."""
    checked = out["verification"]
    failures = [
        *([] if out["ended"] == "drained" else [f"the drain ended: {out['ended']}"]),
        *(f"{n} revisions missing from loom.{t}" for t, n in checked["missing"].items() if n),
        *(f"{n} {what} left in Postgres" for what, n in checked["postgres"].items() if n),
    ]
    if failures:
        return "; ".join(failures)
    if out["gate_shape"] and out["verdict"] is None:
        return "the run is saturated: no verdict"
    if out["verdict"] and out["verdict"]["verdict"] == "fail":
        return f"drain rate {out['drain_rate']:.1f} a second is below {WRITE_RATE:.0f}"
    return ""


def add_parser(sub: Any, number: Callable[..., Any]) -> None:
    d = sub.add_parser("drain", help="the publication lanes' drain rate, in this process")
    d.add_argument("--backlog", type=number(int), default=GATE_BACKLOG, help="revisions staged")
    d.add_argument("--namespaces", type=number(int), default=GATE_NAMESPACES)
    d.add_argument(
        "--updates",
        action="store_true",
        help="revise keys staged and drained before the timer starts, not new keys",
    )
    d.add_argument("--batch-rows", type=number(int), help="LOOM_PG_DELIVERY_BATCH_ROWS for the run")
    d.add_argument(
        "--interval",
        type=number(int, zero=True),
        help="LOOM_PG_PUBLISH_INTERVAL_MS for the run",
    )
    d.add_argument("--lanes", type=number(int), help="LOOM_PG_PUBLISH_LANES for the run")
    d.add_argument("--max-seconds", type=number(float), default=3600)
    d.add_argument(
        "--run",
        default=uuid.uuid4().hex[:8],
        help="names the run's orgs, scale-drain-<run>-<i> (default: a fresh one)",
    )
    d.add_argument("--out", required=True)
