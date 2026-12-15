"""Read the vector index numbers of a cell and judge each against its pass line: the memory
vector index beside the document indexes, one named check per number.

    uv run python -P -m scripts.gates.p1h_check --prometheus <url>   # every check
    uv run python -P -m scripts.gates.p1h_check --documents          # the document half

(a) Ready indexes a build pass covers: every `ready` build row of loom.memory_vector_state
    stamped within STAMP_FRESH_SECONDS, and no memory_vector_index pass in
    loom.worker_status cut at the worker's deadline, MAX_PASS_SECONDS, beside the count of
    indexed namespaces. The rows of an org the build refuses are counted, not judged.
(b) Merge cost: the CPU of each merge of loom.memory_vectors into a part of LAW_ROWS rows or
    more (system.part_log) against the measured law, beside each replica's graph build
    threads. Recorded with it: the new parts each writer's inserts made, with their rate,
    and the index inserts that failed, each of which left its rows unsent (under the
    Postgres authority, a delivery owed to the delivery worker).
(c) Cache fit: each replica's cache misses since it started, on document searches and on the
    memory build's statements, against one load per graph part, beside its vector index
    cache size and the bytes it holds; and the builds that failed with `cache_too_small`.
    `--documents` reads the document index's half alone.
(d) The window after an erasure or a purge: per indexed namespace, the time from its newest
    erasure reset or purge request in the window to the ready row of the build that
    answered it; rebuilds a day by reason (`loom.vector_index.builds`, from Prometheus);
    the build's and the merges' CPU. Recorded: (d) has no pass line.

The tool is not in the image: run it from a clone at the deployed version with the
deployment's `LOOM_*` environment. It sends SELECTs only; under the Postgres authority
it reads the document index's state from Postgres, as the build does. Each system table
is read on every replica of LOOM_CH_CLUSTER through `clusterAllReplicas`, and every
replica must answer; a server that does not know the cluster is read alone, and the run
says so.

Exit codes: 0 every check passed or was recorded, 1 a check failed, 2 a check could not be
measured: nothing to judge in the window, or a read failed.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import sys
import urllib.parse
import urllib.request
from collections.abc import Callable, Collection, Mapping, Sequence
from pathlib import Path
from typing import Any, NamedTuple, cast

if (_ROOT := str(Path(__file__).resolve().parents[2])) not in sys.path:  # run as a file
    sys.path.insert(0, _ROOT)

from scripts.gates.cell_reads import (
    EXIT,
    FAIL,
    PASS,
    RECORDED,
    UNMEASURED,
    Check,
    ClusterReads,
    worst,
)
from server.core import org_registry, pg
from server.core.ch_names import split_table
from server.core.vectors.index import domain as vi
from server.core.vectors.index import pg_state
from server.core.vectors.index import state as index_state
from server.core.vectors.index.build import MAX_PASS_SECONDS, PASS_INTERVAL_SECONDS
from server.core.vectors.index.domain import IndexSpec, IndexState
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.memory.domain.vector_index import MEMORY_INDEX
from server.settings import settings

FRESHNESS = "(a) ready indexes a build pass covers"
MERGES = "(b) merge cost"
CACHE = "(c) cache fit"
WINDOW = "(d) the window after an erasure or a purge"

# The log_comment of every statement the tool sends.
TAG = "gate.p1h_check"
# The merge law, measured on real 3,072-dim vectors merged into one graph part: 19.64 CPU-s
# for a 51,100-row part, growing with the rows to a power between 1.22 and 1.33 above it.
# A merge into a smaller part is recorded, not judged.
LAW_ROWS = 51_100
LAW_CPU_S = 19.64
LAW_EXPONENTS = (1.22, 1.33)
# How far outside that band a merge's CPU may read and still pass. part_log's CPU reads
# 5-14% below the container's, which the law was measured by.
LAW_MARGIN = 0.25
# The most namespaces or merges one line list shows.
SHOWN = 5
CACHE_SIZE = "vector_similarity_index_cache_size"
BUILD_THREADS = "max_build_vector_similarity_index_thread_pool_size"


def in_log_window(alias: str = "") -> str:
    """The rows of a system log table from the last `{hours}` hours."""
    return (
        f"{alias}event_date >= toDate(now() - toIntervalHour({{hours:UInt32}})) "
        f"AND {alias}event_time > now() - toIntervalHour({{hours:UInt32}})"
    )


SERVER_SETTINGS = (
    "SELECT hostName() AS replica, name, toUInt64OrZero(value) AS value "
    f"FROM system.server_settings WHERE name IN ('{CACHE_SIZE}', '{BUILD_THREADS}')"
)
# The bytes each replica's cache holds, and the seconds since the replica started: a start
# empties its cache.
CACHES = (
    "SELECT hostName() AS replica, toUInt64(greatest(value, 0)) AS bytes, uptime() AS up_s "
    "FROM system.metrics WHERE metric = 'VectorSimilarityIndexCacheBytes'"
)
# The parts that hold a graph: every other part of an index table has no skip index.
GRAPH_PARTS = (
    "SELECT hostName() AS replica, count() AS parts FROM system.parts "
    "WHERE database = {db:String} AND table IN {tables:Array(String)} AND active "
    "AND secondary_indices_uncompressed_bytes > 0 GROUP BY replica"
)
# The parts with a graph that a part event of the window names, once each however many
# replicas logged it: with the parts held now, every part a replica could load a graph of in
# the window. An insert's part has no graph (`materialize_skip_indexes_on_insert = 0`) and
# is at level 0; a merge builds its part's graph, and its level, the fourth field of the
# name, is above 0. The parts a merge read and the parts removed count too: a replica may
# have loaded their graphs before. Counted once for the cell, not by replica: where the
# replicas share their parts (SharedMergeTree) only the replica that merged a part logs it,
# and every replica may load its graph.
CHURN = (
    "SELECT uniqExact(table, part) AS churn FROM (SELECT table, "
    "arrayJoin(arrayPushBack(merged_from, part_name)) AS part FROM system.part_log WHERE "
    + in_log_window()
    + " AND database = {db:String} AND table IN {tables:Array(String)} AND error = 0) "
    "WHERE toUInt32OrZero(splitByChar('_', part)[4]) > 0"
)
# The reads of the graphs by replica: document searches (a read of the document index
# outside the workers) and, with `with_build`, every statement of the memory build; the
# reads since the replica started apart from the earlier ones (`uptime()` is each replica's
# own).
READS = (
    "SELECT hostName() AS replica, startsWith(log_comment, {build:String}) AS build, "
    "event_time >= now() - toIntervalSecond(uptime()) AS since_start, "
    "count() AS statements, sum(ProfileEvents['VectorSimilarityIndexCacheMisses']) AS misses, "
    "sum(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']) / 1e6 "
    "AS cpu_s FROM system.query_log WHERE "
    + in_log_window()
    + " AND type = 'QueryFinish' AND ((query_kind = 'Select' AND has(tables, {chunks:String}) "
    "AND NOT startsWith(log_comment, 'worker.')) "
    "OR ({with_build:UInt8} = 1 AND startsWith(log_comment, {build:String}))) "
    "GROUP BY replica, build, since_start"
)
MERGE_ROWS = (
    "SELECT hostName() AS replica, rows, duration_ms / 1000 AS seconds, "
    "(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']) / 1e6 "
    "AS cpu_s FROM system.part_log WHERE "
    + in_log_window()
    + " AND database = {db:String} AND table = {table:String} "
    "AND event_type = 'MergeParts' AND error = 0 ORDER BY event_time"
)
# The new parts of the index table, by the op or worker whose insert made each: the first
# word of its statement's log_comment. An async insert's part is made by its flush, which
# carries the insert's log_comment.
NEW_PARTS = (
    "SELECT if(q.writer = '', 'unattributed', q.writer) AS writer, count() AS parts "
    "FROM system.part_log AS p LEFT JOIN (SELECT query_id, "
    "any(splitByChar(' ', log_comment)[1]) AS writer FROM system.query_log WHERE "
    + in_log_window()
    + " AND type = 'QueryFinish' AND query_kind IN ('Insert', 'AsyncInsertFlush') "
    "AND has(tables, {qualified:String}) "
    "GROUP BY query_id) AS q ON p.query_id = q.query_id WHERE "
    + in_log_window("p.")
    + " AND p.database = {db:String} AND p.table = {table:String} AND p.event_type = 'NewPart' "
    "GROUP BY writer"
)
# An insert refused before it started logs no table, so it is also known by its text.
FAILED_INSERTS = (
    "SELECT splitByChar(' ', log_comment)[1] AS writer, count() AS failed "
    "FROM system.query_log WHERE "
    + in_log_window()
    + " AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing') "
    "AND query_kind = 'Insert' "
    "AND (has(tables, {qualified:String}) OR startsWith(query, {insert:String})) "
    "GROUP BY writer"
)
PASSES = (
    "SELECT dateDiff('millisecond', pass_started, pass_finished) / 1000 AS seconds "
    "FROM loom.worker_status FINAL "
    "WHERE worker = {worker:String} AND pass_started > now() - toIntervalHour({hours:UInt32})"
)


def states_sql(spec: IndexSpec) -> str:
    """The build's own state read, with the clock it computed the ages by: (d) dates an
    erasure's reset from the same now."""
    build_states = index_state.sql(spec).build_states
    return f"SELECT *, toUnixTimestamp64Milli(now64(3)) AS now_ms FROM ({build_states})"


def pg_states() -> tuple[list[IndexState], int]:
    """The document index's states as the build reads them under the Postgres
    authority, with Postgres's clock when it read them."""

    async def read() -> tuple[list[IndexState], int]:
        try:
            return await pg_state.build_states_at()
        finally:
            await pg.close_pool()

    return asyncio.run(read())


STATEMENTS = (
    SERVER_SETTINGS,
    CACHES,
    GRAPH_PARTS,
    CHURN,
    READS,
    MERGE_ROWS,
    NEW_PARTS,
    FAILED_INSERTS,
    PASSES,
)


def mib(n: int) -> str:
    return f"{n / 2**20:,.1f} MiB"


def named(state: IndexState) -> str:
    return f"{state.org}/{state.namespace}"


class Merge(NamedTuple):
    replica: str
    rows: int
    seconds: float
    cpu_s: float


class Replica(NamedTuple):
    name: str
    cache_bytes: int
    held_bytes: int
    # Seconds since the replica started, None when it did not answer the cache read; its
    # reads below are those since its start.
    up_s: int | None
    # The parts of the index tables in scope that hold a graph on this replica now.
    graph_parts: int
    searches: int
    search_misses: int
    build_reads: int
    build_misses: int


# How a window ended: the build that answered its event is ready again, or is not yet; or
# its end is unknown, because the newest build began too long after the event to be the one
# that answered it, and its start and ready times are the only ones the state holds.
READY_AGAIN = "ready"
NOT_READY = "not ready"
UNKNOWN = "unknown"


class Rebuilds(NamedTuple):
    """The memory index's builds begun again in the window, by reason; None, and why, when
    they were not read."""

    counts: Mapping[str, float] | None
    why_not: str = ""


class Window(NamedTuple):
    org: str
    namespace: str
    rows: int
    # `erasure` or `purge`, whichever came last.
    event: str
    answer: str
    # Until the ready row when READY_AGAIN, since the event when NOT_READY, else None.
    seconds: float | None


# (a)


def check_freshness(
    states: Sequence[IndexState], passes: Sequence[float], refused: Collection[str] | None
) -> Check:
    """Every ready index stamped within STAMP_FRESH_SECONDS and no build pass cut at the
    worker's deadline. A namespace whose method is no longer `hnsw` is being turned off, and
    its row is not judged. Nor is the row of an org the build refuses (`refused`, as
    `org_registry.work_refused` reads it): the build neither builds nor stamps its indexes.
    With `refused` None the org registry could not be read, so a stale row may be a refused
    org's: it is listed, not judged."""
    indexed = [s for s in states if s.method == vi.HNSW]
    if refused is None:
        judged = indexed
        orgs = "the org registry could not be read; refused orgs unknown"
    else:
        judged = [s for s in indexed if org_registry.takes_work(s.org, refused)]
        orgs = f"of orgs the build refuses, not judged {len(indexed) - len(judged):,}"
    ready = [s for s in judged if s.build == vi.READY]
    stale = sorted((s for s in ready if not s.fresh()), key=lambda s: -s.build_age_ms)
    lines = [f"indexed namespaces {len(indexed):,}, ready {len(ready):,}; {orgs}"]
    if ready:
        oldest = max(s.build_age_ms for s in ready) / 1000
        lines.append(
            f"oldest ready stamp {oldest:,.0f} s; pass line: every ready stamp within "
            f"{vi.STAMP_FRESH_SECONDS} s"
        )
        lines += [f"stale: {named(s)} {s.build_age_ms / 1000:,.0f} s" for s in stale[:SHOWN]]
    if passes:
        lines.append(
            f"memory_vector_index passes {len(passes):,}: median "
            f"{statistics.median(passes):,.1f} s, longest {max(passes):,.1f} s; "
            f"pass line: none cut at the worker's deadline, {MAX_PASS_SECONDS:.0f} s"
        )
    else:
        lines.append("no memory_vector_index pass in the window")
    if any(p >= MAX_PASS_SECONDS for p in passes) or (stale and refused is not None):
        return Check(FRESHNESS, FAIL, lines)
    measured = ready and passes and refused is not None
    return Check(FRESHNESS, PASS if measured else UNMEASURED, lines)


# (b)


def law_band(rows: int) -> tuple[float, float]:
    """The CPU-s a merge into a part of `rows` rows may take and pass."""
    low, high = (LAW_CPU_S * (rows / LAW_ROWS) ** e for e in LAW_EXPONENTS)
    return low * (1 - LAW_MARGIN), high * (1 + LAW_MARGIN)


def _within_law(m: Merge) -> bool:
    low, high = law_band(m.rows)
    return low <= m.cpu_s <= high


def _listed(counts: Mapping[str, float], unit: Callable[[float], str]) -> str:
    return ", ".join(f"{w} {unit(n)}" for w, n in sorted(counts.items())) or "none"


def check_merges(
    merges: Sequence[Merge],
    threads: Mapping[str, int],
    new_parts: Mapping[str, int],
    failed: Mapping[str, int],
    *,
    hours: int,
) -> Check:
    """Each merge into LAW_ROWS rows or more inside the law's band; the write side
    recorded."""
    judged = [m for m in merges if m.rows >= LAW_ROWS]
    outside = [m for m in judged if not _within_law(m)]
    small = [m for m in merges if m.rows < LAW_ROWS]
    low_e, high_e = LAW_EXPONENTS
    lines = [
        f"graph build threads by replica: {_listed(threads, str)}",
        f"merges into {LAW_ROWS:,} rows or more {len(judged):,}, outside the band "
        f"{len(outside):,}; pass line: each one's CPU within {LAW_MARGIN:.0%} of "
        f"{LAW_CPU_S} CPU-s x (rows / {LAW_ROWS:,}) ^ {low_e}-{high_e}",
    ]
    for m in sorted(outside or judged, key=lambda m: -m.rows)[:SHOWN]:
        low, high = law_band(m.rows)
        lines.append(
            f"{m.replica}: {m.rows:,} rows, {m.cpu_s:,.1f} CPU-s in {m.seconds:,.1f} s; "
            f"band {low:,.1f}-{high:,.1f}"
        )
    seconds = hours * 3600
    lines += [
        f"smaller merges {len(small):,}, {sum(m.cpu_s for m in small):,.1f} CPU-s: recorded",
        f"new parts, by writer: {_listed(new_parts, lambda n: f'{n:,} ({n / seconds:.3g}/s)')}",
        f"failed index inserts, by writer: {_listed(failed, lambda n: f'{n:,}')}",
    ]
    if outside:
        return Check(MERGES, FAIL, lines)
    return Check(MERGES, PASS if judged else UNMEASURED, lines)


# (c)


def check_cache(
    replicas: Sequence[Replica],
    churn: int,
    states: Mapping[IndexSpec, Sequence[IndexState]],
    *,
    hours: int,
) -> Check:
    """Every ready graph held on every replica after its first read, and no build failed
    with `cache_too_small`. A start empties a replica's cache, so its reads are judged from
    its start: a replica that holds its graphs misses once on each part whose graph it
    loads, so its misses stay within the graph parts it holds now plus `churn`, the parts
    with a graph the window's part events name (CHURN); one that drops graphs misses again
    on each read. A replica that holds graph parts and has no read since its start or in the
    window leaves the check not measured. The bytes a cache holds are recorded, not judged:
    a loaded graph weighs more than its bytes on disk, and the graph of an outdated part
    stays held until ClickHouse removes the part."""
    lines = []
    ready = 0
    for spec, rows in states.items():
        graphs = [s for s in rows if s.method == vi.HNSW and s.build == vi.READY]
        ready += len(graphs)
        on_disk = sum(int(s.detail.get("graph_bytes") or 0) for s in graphs)
        lines.append(
            f"{spec.index_name}: ready indexes {len(graphs):,}, graphs {mib(on_disk)} on disk"
        )
    memory = MEMORY_INDEX in states
    over = []
    unread = []
    for r in replicas:
        loads = r.graph_parts + churn
        misses = r.search_misses + r.build_misses
        started = r.up_s is not None and r.up_s < hours * 3600
        since = f"since its start {(r.up_s or 0) / 3600:,.1f} h ago, " if started else ""
        build = f"; memory build statements {r.build_reads:,}, misses {r.build_misses:,}"
        lines.append(
            f"{r.name}: cache {mib(r.cache_bytes)}, held {mib(r.held_bytes)}; {since}document "
            f"searches {r.searches:,}, misses {r.search_misses:,}{build if memory else ''}; "
            f"at most {loads:,} graph loads"
        )
        if misses > loads:
            over.append(f"{r.name} (misses {misses:,} > {loads:,} loads)")
        if r.graph_parts and r.searches + r.build_reads == 0:
            unread.append(f"{r.name} (no read {'since its start' if started else 'in the window'})")
    too_small = [
        (spec, s)
        for spec, rows in states.items()
        for s in rows
        if s.method == vi.HNSW
        and s.build == vi.FAILED
        and s.detail.get("reason") == vi.CACHE_TOO_SMALL
    ]
    lines.append(f"cache_too_small builds {len(too_small):,}")
    lines += [
        f"{spec.index_name} {named(s)}: graphs {mib(int(s.detail.get('graph_bytes') or 0))}, "
        f"cache {mib(int(s.detail.get('cache_bytes') or 0))}"
        for spec, s in too_small[:SHOWN]
    ]
    lines.append(
        "pass line: no replica misses more than once per graph part since its start, and no "
        "cache_too_small build"
    )
    if over:
        lines.append(f"over: {', '.join(over)}")
    if unread:
        lines.append(f"not measured: {', '.join(unread)}")
    if over or too_small:
        return Check(CACHE, FAIL, lines)
    reads = sum(r.searches + r.build_reads for r in replicas)
    return Check(CACHE, PASS if ready and reads and not unread else UNMEASURED, lines)


# (d)


# How long after its event the build begins the build that answers it, at most. A pass reads
# the states before its turns, so the pass running at an erasure's reset may have read them
# before it and run on to the worker's deadline; the next starts an interval later, and its
# turns may reach the namespace only at its own deadline. A purge request is answered at the
# namespace's next audit: within an audit period, then that bound.
_PASSES_MS = int((PASS_INTERVAL_SECONDS + 2 * MAX_PASS_SECONDS) * 1000)
ANSWER_MS = {vi.RESET_ERASURE: _PASSES_MS, vi.PURGE: vi.AUDIT_SECONDS * 1000 + _PASSES_MS}


def window_of(state: IndexState, now_ms: int, *, hours: int) -> Window | None:
    """The window after the namespace's newest erasure reset or purge request, when that
    came in the last `hours`; None otherwise. `now_ms` is the clock the state's ages were
    computed by. The window closes at the ready row of the build whose start answered the
    event (ANSWER_MS). A build that began past that bound is not known to have answered it
    (it may have begun worn, stale or for a later purge), and its start and ready times are
    the only ones held, so that window's end is UNKNOWN."""
    events = []
    if state.reset_reason == vi.RESET_ERASURE and state.reset:
        events.append((now_ms - state.reset, vi.RESET_ERASURE))
    if state.purge_age_ms is not None:
        events.append((state.purge_age_ms, vi.PURGE))
    if not events:
        return None
    age_ms, event = min(events)
    if age_ms > hours * 3_600_000:
        return None
    named_by = (state.org, state.namespace, state.counted_rows(), event)
    started_ms = state.ages_ms.get(vi.STARTED_AT)
    if started_ms is not None and started_ms <= age_ms:
        if age_ms - started_ms > ANSWER_MS[event]:
            return Window(*named_by, UNKNOWN, None)
        ready_ms = state.ages_ms.get(vi.READY_AT)
        if ready_ms is not None:
            return Window(*named_by, READY_AGAIN, (age_ms - ready_ms) / 1000)
    return Window(*named_by, NOT_READY, age_ms / 1000)


def _describe(w: Window | None) -> str:
    if w is None:
        return "no erasure or purge in the window"
    if w.answer == READY_AGAIN:
        return f"{w.event}, ready again after {w.seconds:,.0f} s"
    if w.answer == NOT_READY:
        return f"{w.event}, not ready again {w.seconds:,.0f} s after it"
    bound = ANSWER_MS[w.event] // 1000
    return f"{w.event}, its end unknown: the newest build began more than {bound:,} s after it"


def _longest(seconds: Sequence[float | None], suffix: str = "") -> str:
    known = [s for s in seconds if s is not None]
    return f", longest {max(known):,.0f} s{suffix}" if known else ""


def check_window(
    states: Sequence[IndexState],
    now_ms: int,
    rebuilds: Rebuilds,
    build_cpu_s: float,
    merge_cpu_s: float,
    *,
    hours: int,
) -> Check:
    """The windows, the rebuilds a day by reason and the build's CPU, recorded."""
    day = 24 / hours
    indexed = [s for s in states if s.method == vi.HNSW]
    windows = [w for s in indexed if (w := window_of(s, now_ms, hours=hours)) is not None]
    ready = [w.seconds for w in windows if w.answer == READY_AGAIN]
    waiting = [w.seconds for w in windows if w.answer == NOT_READY]
    unknown = sum(w.answer == UNKNOWN for w in windows)
    lines = [
        f"namespaces with an erasure or a purge in the window {len(windows):,}: ready again "
        f"{len(ready):,}{_longest(ready)}; not ready again {len(waiting):,}"
        f"{_longest(waiting, ' so far')}; end unknown {unknown:,}"
    ]
    if indexed:
        largest = max(indexed, key=lambda s: s.counted_rows())
        lines.append(
            f"largest indexed namespace {named(largest)} ({largest.counted_rows():,} rows): "
            f"{_describe(window_of(largest, now_ms, hours=hours))}"
        )
    if rebuilds.counts is None:
        lines.append(f"rebuilds a day by reason: not read ({rebuilds.why_not})")
    else:
        said = ", ".join(f"{k} {n * day:,.1f}" for k, n in sorted(rebuilds.counts.items()))
        lines.append(f"rebuilds a day by reason: {said or 'none'}")
    lines.append(
        f"build statements {build_cpu_s * day:,.1f} CPU-s a day; merges "
        f"{merge_cpu_s * day:,.1f} CPU-s a day"
    )
    return Check(WINDOW, UNMEASURED if rebuilds.counts is None else RECORDED, lines)


# The reads


def prometheus_query(url: str, promql: str) -> list[dict[str, Any]]:
    """The samples of an instant query to the Prometheus HTTP API at `url`."""
    query = urllib.parse.urlencode({"query": promql})
    with urllib.request.urlopen(f"{url.rstrip('/')}/api/v1/query?{query}", timeout=30) as r:
        body = json.load(r)
    if body.get("status") != "success":
        raise RuntimeError(f"Prometheus answered {body.get('status')}: {body.get('error', '')}")
    return list(body["data"]["result"])


def refused_orgs() -> list[str] | None:
    """The orgs the build refuses, read as its pass reads them
    (`org_registry.work_refused`): from the cell's Postgres on a cell, from the deployment's
    own org directory with no router and auth on, none otherwise. None when they could not
    be read."""
    from server.cli._ch import disconnect
    from server.core.ch import get_client

    async def read() -> list[str] | None:
        ch = get_client()
        try:
            if org_registry.gates_locally():
                await ch.connect()  # the directory is a ClickHouse table
            return await org_registry.work_refused()
        finally:
            await disconnect(ch)

    try:
        return asyncio.run(read())
    except Exception as e:  # noqa: BLE001 — (a)'s ClickHouse figures still print
        print(f"note: the org registry could not be read: {type(e).__name__}: {e}", flush=True)
        return None


class Cell(ClusterReads):
    """The statements, over a raw client; a read two checks share is sent once."""

    def __init__(
        self, ch: Any, *, hours: int, cluster: str, prometheus: str = "", job: str = ""
    ) -> None:
        super().__init__(ch, cluster=cluster, tag=TAG)
        self.hours = hours
        self.prometheus, self.job = prometheus, job
        self.db, _ = split_table(MEMORY_INDEX.index_table)
        self._memo: dict[object, Any] = {}

    def _once[T](self, key: object, read: Callable[[], T]) -> T:
        if key not in self._memo:
            self._memo[key] = read()
        return cast(T, self._memo[key])

    def _states(self, spec: IndexSpec) -> tuple[list[IndexState], int]:
        def read() -> tuple[list[IndexState], int]:
            if index_state.in_postgres(spec):
                return pg_states()
            rows = self.rows(states_sql(spec))
            return [vi.index_state(r) for r in rows], int(rows[0]["now_ms"]) if rows else 0

        return self._once(spec, read)

    def states(self, spec: IndexSpec) -> list[IndexState]:
        """The state of every namespace of the index, as the build reads it."""
        return self._states(spec)[0]

    def read_at(self, spec: IndexSpec) -> int:
        """The clock of the store that holds `states(spec)` when it read them, in
        milliseconds."""
        return self._states(spec)[1]

    def passes(self) -> list[float]:
        rows = self.rows(PASSES, {"worker": MEMORY_INDEX.worker, "hours": self.hours})
        return [float(r["seconds"]) for r in rows]

    def server_settings(self) -> dict[str, dict[str, int]]:
        def read() -> dict[str, dict[str, int]]:
            out: dict[str, dict[str, int]] = {}
            for r in self.rows(SERVER_SETTINGS):
                out.setdefault(str(r["replica"]), {})[str(r["name"])] = int(r["value"])
            return out

        return self._once(SERVER_SETTINGS, read)

    def threads(self) -> dict[str, int]:
        return {r: s.get(BUILD_THREADS, 0) for r, s in self.server_settings().items()}

    def _index_params(self) -> dict[str, Any]:
        """The memory index table, as the system tables name it."""
        name = MEMORY_INDEX.index_name
        qualified = f"{self.db}.{name}"
        return {
            "hours": self.hours,
            "db": self.db,
            "table": name,
            "qualified": qualified,
            "insert": f"INSERT INTO {qualified} ",
        }

    def merges(self) -> list[Merge]:
        return self._once(
            MERGE_ROWS,
            lambda: [
                Merge(str(r["replica"]), int(r["rows"]), float(r["seconds"]), float(r["cpu_s"]))
                for r in self.rows(MERGE_ROWS, self._index_params())
            ],
        )

    def new_parts(self) -> dict[str, int]:
        rows = self.rows(NEW_PARTS, self._index_params())
        return {str(r["writer"]): int(r["parts"]) for r in rows}

    def failed_inserts(self) -> dict[str, int]:
        rows = self.rows(FAILED_INSERTS, self._index_params())
        return {str(r["writer"]) or "unattributed": int(r["failed"]) for r in rows}

    def reads(self, *, with_build: bool) -> dict[tuple[str, int, int], dict[str, Any]]:
        """READS' rows by replica, build and since_start."""
        db, name = split_table(DOCUMENT_INDEX.index_table)
        params = {
            "hours": self.hours,
            "chunks": f"{db}.{name}",
            "build": f"worker.{MEMORY_INDEX.worker}",
            "with_build": int(with_build),
        }
        return self._once(
            (READS, with_build),
            lambda: {
                (str(r["replica"]), int(r["build"]), int(r["since_start"])): r
                for r in self.rows(READS, params)
            },
        )

    def replicas(self, specs: Sequence[IndexSpec], *, with_build: bool) -> list[Replica]:
        tables = [spec.index_name for spec in specs]
        sizes = self.server_settings()
        caches = {str(r["replica"]): r for r in self.rows(CACHES)}
        parts = {
            str(r["replica"]): int(r["parts"])
            for r in self.rows(GRAPH_PARTS, {"db": self.db, "tables": tables})
        }
        reads = self.reads(with_build=with_build)
        out = []
        for name in sorted({*sizes, *caches, *parts, *(r for r, _, _ in reads)}):
            search = reads.get((name, 0, 1), {})
            build = reads.get((name, 1, 1), {}) if with_build else {}
            cache = caches.get(name)
            out.append(
                Replica(
                    name,
                    cache_bytes=sizes.get(name, {}).get(CACHE_SIZE, 0),
                    held_bytes=int(cache["bytes"]) if cache else 0,
                    up_s=int(cache["up_s"]) if cache else None,
                    graph_parts=parts.get(name, 0),
                    searches=int(search.get("statements") or 0),
                    search_misses=int(search.get("misses") or 0),
                    build_reads=int(build.get("statements") or 0),
                    build_misses=int(build.get("misses") or 0),
                )
            )
        return out

    def churn(self, specs: Sequence[IndexSpec]) -> int:
        params = {"hours": self.hours, "db": self.db, "tables": [s.index_name for s in specs]}
        return int(self.rows(CHURN, params)[0]["churn"])

    def build_cpu_s(self) -> float:
        reads = self.reads(with_build=True)
        return sum(float(r["cpu_s"] or 0) for (_, build, _), r in reads.items() if build)

    def rebuilds(self) -> Rebuilds:
        """The memory index's builds begun again in the window, by reason, unless there is
        no Prometheus or it did not answer."""
        if not self.prometheus:
            return Rebuilds(None, "pass --prometheus")
        match = f'index="{MEMORY_INDEX.index_name}"'
        if self.job:
            match += f",job={json.dumps(self.job)}"
        promql = (
            f"sum by (reason) (increase(loom_vector_index_builds_total{{{match}}}[{self.hours}h]))"
        )
        try:
            samples = prometheus_query(self.prometheus, promql)
        except Exception as e:  # noqa: BLE001 — (d)'s ClickHouse figures still print
            return Rebuilds(None, f"Prometheus: {type(e).__name__}: {e}")
        return Rebuilds({str(s["metric"].get("reason", "")): float(s["value"][1]) for s in samples})


def cache(cell: Cell, *, documents: bool) -> Check:
    specs = (DOCUMENT_INDEX,) if documents else (DOCUMENT_INDEX, MEMORY_INDEX)
    return check_cache(
        cell.replicas(specs, with_build=not documents),
        cell.churn(specs),
        {spec: cell.states(spec) for spec in specs},
        hours=cell.hours,
    )


def steps(cell: Cell, *, documents: bool) -> list[tuple[str, Callable[[], Check]]]:
    """Each check by name, with the reads it takes."""
    if documents:
        return [(CACHE, lambda: cache(cell, documents=True))]
    return [
        (
            FRESHNESS,
            lambda: check_freshness(cell.states(MEMORY_INDEX), cell.passes(), refused_orgs()),
        ),
        (
            MERGES,
            lambda: check_merges(
                cell.merges(),
                cell.threads(),
                cell.new_parts(),
                cell.failed_inserts(),
                hours=cell.hours,
            ),
        ),
        (CACHE, lambda: cache(cell, documents=False)),
        (
            WINDOW,
            lambda: check_window(
                cell.states(MEMORY_INDEX),
                cell.read_at(MEMORY_INDEX),
                cell.rebuilds(),
                cell.build_cpu_s(),
                sum(m.cpu_s for m in cell.merges()),
                hours=cell.hours,
            ),
        ),
    ]


def run(cell: Cell, *, documents: bool) -> int:
    verdicts = []
    for name, step in steps(cell, documents=documents):
        try:
            check = step()
        except Exception as e:  # noqa: BLE001 — a read that fails leaves its check unmeasured, never passed
            check = Check(name, UNMEASURED, [f"could not read: {type(e).__name__}: {e}"])
        print(check.render(), flush=True)
        verdicts.append(check.verdict)
    verdict = worst(verdicts)
    print(f"verdict {verdict}", flush=True)
    return EXIT[verdict]


def _hours(value: str) -> int:
    hours = int(value)
    if not 1 <= hours <= 720:
        raise argparse.ArgumentTypeError("--hours takes 1 to 720")
    return hours


def parse(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="p1h_check", description="Check the vector indexes of a cell at its scale."
    )
    p.add_argument(
        "--documents", action="store_true", help="the document half of the cache check alone"
    )
    # not a setting: the window the system logs are read over
    p.add_argument("--hours", type=_hours, default=24, help="hours of logs to read (1-720)")
    p.add_argument("--prometheus", default="", help="Prometheus URL, for the rebuilds a day")
    p.add_argument("--prometheus-job", default="", help="the job label of this cell's series")
    args = p.parse_args(argv)
    if args.prometheus and not args.prometheus.startswith(("http://", "https://")):
        p.error("--prometheus takes an http:// or https:// URL")
    return args


def main(argv: list[str] | None = None, ch: Any = None) -> int:
    args = parse(argv)
    if ch is None:
        try:
            from server.core.schema import migrate

            ch = migrate.client()
        except Exception as e:  # noqa: BLE001 — a refused connection is "could not measure"
            print(f"ERROR: {type(e).__name__}: {e}", flush=True)
            return 2
    cell = Cell(
        ch,
        hours=args.hours,
        cluster=settings.ch_cluster,
        prometheus=args.prometheus,
        job=args.prometheus_job,
    )
    return run(cell, documents=args.documents)


if __name__ == "__main__":
    sys.exit(main())
