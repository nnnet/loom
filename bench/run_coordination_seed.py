r"""Rows and load for the run coordination tables, at the scale their reads are checked at.

`--table run_state` writes live-state rows straight into ClickHouse: `--runs` runs over
`--namespaces` namespaces and `--repos` repositories of one org, `--active` of them
active and reporting, the rest closed, each row as `run.begin` and `run.progress` write
it (every column, an explicit version). Then it prints the table's rows and parts, and
`--point-reads` reads of one seeded run each, as `run.progress` makes them (`fetch_state`
under sequential consistency): their count, p50/p99 duration, rows, bytes and granules
read per statement and peak memory from `system.query_log`, against the granules of the
whole table. `--fleet-reads` reads of every seeded namespace at once follow, as
`run.active` makes them (`namespace_states`): the rows each answered, the same query
log figures and the statement's `EXPLAIN indexes = 1`.

`--table run_checks` writes `--checks-per-run` checks for each of `--runs` runs over
`--namespaces` namespaces, as `run.progress` writes them: a few check names a run,
results with failing streaks, some naming a requirement, and `ran_at` spread over the
last `--days` days. The server clamps a check's `ran_at` to the last 30, so past 30 the
rows stand for a table that has kept its checks that long, one monthly partition for
each month. Then `--point-reads` seeded runs are
read one by one as a report's limit (`counts`) and `run.get` (`recent`) read them, and
the first `--active` runs at once as every reader of several runs sums them up
(`summaries`, four slices at a time), each reported from `system.query_log` as for
`run_state`.

`--table code_run_links` writes the links of `--runs` runs of one repository over
`--namespaces` namespaces, `--commits-per-run` commits a run, as the server leaves them:
each commit resolved, a `linked` row under its pull request and the `moved` version of
its pending row, recorded over the last `--days` days, and `--pending` commits of the
last 29 days left pending. Then it reads one page of the resolver's pending scan
(`pending`) and `--point-reads` seeded runs' links one by one as `run.get` reads them
(`for_run`), each reported from `system.query_log` as for `run_state`.

`--table code_pr_history` writes `--prs` merged pull requests of one repository's
ledger, spread over `--namespaces` namespaces (the first the trunk, `main`; the rest
release branches) and merged over the last `--days` days, each changing a few files of a
pool and one in 50 the shared file. Then it reads, `--point-reads` times over the
namespaces, the two statements a `code.why` answer reads from the ledger: the oldest
merge its blame starts from (`ledger_horizon_row`, the namespace's own branch and any
branch) and the blame's ledger leg for the shared file from that merge to now
(`pr_history_in_window`, the whole ledger, as `code.why` reads it for any line), each
reported from `system.query_log` as for `run_state`.

`--progress-rate N` sends `run.progress` to a server N times a second for `--seconds`,
open loop (report i starts at start + i / N whatever the earlier ones did), spread over
`--namespaces` namespaces with `--runs-per-namespace` runs begun in each first. Every
report carries a turn or wait value with a growing `signal_seq`, as the coding plugins
send them. It prints the achieved rate, p50/p95/p99 latency and errors, how late the
senders started their reports, the `run.progress` statements in `system.query_log`
(count, p50/p99 duration, rows and bytes read per statement), and the ClickHouse
server's `ZooKeeperTransactions` per second, sampled from `system.events` before and
after.
`--senders K` sends the reports from K processes: one Python process starts a few
hundred reports a second at most, and `send_lag_p99_ms` says when the senders, not the
server, set the rate. A report past a rate-limit bucket (the namespace's or the org's,
of the `run.progress` class: 50 and 150 a second) answers 429 and counts under `errors`,
as does one past the org's share of `LOOM_TENANT_MAX_CONCURRENT_REQUESTS` in one server
process; raise the org's and the namespaces' buckets with
`POST /v1/admin/ratelimit.set` and the org's cap with `POST /v1/admin/tenant_inflight.set`
to measure the op rather than the limits.

`--table run_intents` writes intent rows the same way, in one repository: `--live` live
runs (active, reported within the hour), each with `--paths` path rows, the first of them
on one shared file; and with `--finished-days N`, 50 finished runs a day for N days
(`run_state.status = 'completed'`), each with 40 radius rows on the shared file. Then it
runs `--overlap-reads` overlap reads of the shared file, as `run.intent` makes them
(`overlap_hits` under sequential consistency), checks they return every live run's row on
the file and none of a finished run's, and prints from `system.query_log` their rows,
bytes, duration and memory beside the same read without its live filter, and
`EXPLAIN indexes = 1` of `run.get`'s read of one run's intents, which the `run_id` bloom
index narrows inside the repository.

`--table tasks` writes `loom.tasks` as the question reads meet it: `--tasks` current tasks
of one org over `--namespaces` namespaces, `--open-questions` of them open questions (five a
run, half addressed to a person) in the namespaces' `questions-` inboxes and the rest
ordinary tasks in one work inbox a namespace, every status; then `--history-days` days of
closed questions, `--questions-per-day` a day in each namespace, in the same question
inboxes. Each task is one row, as a merged table holds it, and each namespace's two inboxes
are registered in `loom.task_inboxes`. Every run that asked an open question gets an active
live-state row, and every other one of them names an ordinary task (`task_id` and its
`task_inbox`), of every status in turn. Then it reads `--point-reads` seeded runs' open
questions (`open_for_run`, `question.ask`'s limit) and questions (`for_run`, `run.get`),
`--point-reads` open questions by id as a poll does (`fetch_task` in the question's inbox)
and by id alone as a poll whose inbox hint missed does, `--point-reads` times the open
questions of 5 and of 200 runs at once and the tasks of 200 runs' rows as `run.active`
reads what its runs wait on (`open_counts_by_run`, `task_waits`), and `--fleet-reads`
times each namespace's worklist read (`open_for_namespace`) and the counts of twenty
namespaces at once (`question_counts`), each reported from `system.query_log` with its
p95, and the same worklist read over every question inbox of the org for comparison. It
ends with `EXPLAIN indexes = 1` of a run's read (the `q_run_id` bloom index), of a poll's
read, of the open questions of 200 runs and of the tasks of 200 runs.

`--table board` measures `run.active` against a server as the Active board calls it,
at `--active` active runs (of `--runs`) over `--namespaces` namespaces and `--repos`
repositories, each repository registered in the code registry with
`--intents-per-repo` intent rows of closed runs over the 30 days the TTL keeps, and
each active run with 20 path rows and 5 symbol rows of today, a few on files and symbols
many runs share. Every live-state row has its run row. The caller reads half the
namespaces and maintains every repository, so the other half's runs with presence on
come back as presence. Three cases follow, `--board-reads` calls of each of four
variants each (with and without `repos`, with and without `with_intents`, at `--limit`
500): every live run begun today; one of them begun 20 days ago; and, after a rolling
upgrade, a run the previous build closed 25 days ago that `run_state` still holds as
active in a namespace the call reads. For each it prints the calls' p50/p99 latency,
what they listed, and per statement (the fleet read, the presence read, the run rows,
the check summaries, the two contested statements, the path counts and the other runs'
live state) their count, p50/p99 duration, rows, bytes and peak memory from
`system.query_log`, joined to the calls by their request id; then each case's board
read rate at 10 visible tabs (one call per 15 s each) and 10 board calls sent at once.
`--token` is a bearer that reads the namespaces and is admin on the code namespaces;
without one it is minted here, with the server's signing secret in the environment.

Free: no provider is called. The rows land under the org `--org` (default
`run-coord-<run>`, one per run), and nothing is deleted, so point it at a private
ClickHouse.

    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table run_state \
        --runs 100000 --namespaces 20 --repos 10 --active 5000 --point-reads 200 \
        --fleet-reads 50
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table run_checks \
        --runs 100000 --checks-per-run 20 --namespaces 20 --active 5000 --point-reads 200 \
        --days 395
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table run_intents \
        --live 50 --paths 200 --finished-days 30 --overlap-reads 50
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table code_run_links \
        --runs 5000 --commits-per-run 50 --pending 2000 --namespaces 10 --days 365 \
        --point-reads 200
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table code_pr_history \
        --prs 100000 --namespaces 5 --days 1095 --point-reads 200
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table tasks \
        --tasks 100000 --open-questions 10000 --namespaces 50 --history-days 365 \
        --questions-per-day 20 --point-reads 200 --fleet-reads 4
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --progress-rate 500 \
        --seconds 60 --namespaces 10 --senders 4 --base-url http://localhost:7790
    PYTHONPATH=$PWD .venv/bin/python bench/run_coordination_seed.py --table board \
        --runs 20000 --active 5000 --namespaces 20 --repos 10 --intents-per-repo 1000000 \
        --board-reads 20 --base-url http://localhost:7790
"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing
import os
import random
import time
import uuid
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta
from typing import Any

import httpx

from server.code.domain.index.remote import repo_tag
from server.code.store import run_links
from server.code.store.index import CodeRepo
from server.core.ch import get_client, own_write_reads, query_tag
from server.core.ch_names import database
from server.core.datetimes import naive_utc_now_ms
from server.tasks.domain.questions import QUESTION_KIND, default_inbox
from server.tasks.store import questions as question_store
from server.tasks.store import repo as task_repo
from server.tasks.store import run_checks
from server.tasks.store.run_intents import overlap_hits
from server.tasks.store.run_state import fetch_state, namespace_states

_BATCH = 10_000
_CLIENTS = ("claude-code", "codex", "sdk-python", "cline")
_WAITS = ("", "", "", "permission", "asked_in_session")
# How long ago a closed run's row was last written, at most: a day inside the TTL.
_CLOSED_SPAN_S = 29 * 86_400 - 3600
# The query tags of the point reads and the fleet reads, which find them in the query log.
_POINT_READ_TAG = "bench.run_state_point_read"
_FLEET_READ_TAG = "bench.run_state_fleet_read"
# The check names a seeded run reports, and the results of one name in turn: a failing
# streak the stuck rule reads, then a pass, a skip and an error.
_CHECK_NAMES = ("pytest", "ruff", "mypy", "eslint", "go test")
_CHECK_RESULTS = ("fail", "fail", "fail", "pass", "pass", "skipped", "error", "pass")
# A prime step that scatters the runs over the whole window, a year included.
_SPREAD = 104_729
# The file one in `_LEDGER_SHARE` seeded pull requests changes, beside a few of the pool.
_LEDGER_SHARED = "src/billing/rounding.py"
_LEDGER_SHARE = 50
_LEDGER_POOL = 2_000
# The query tags of the overlap reads, with and without their live filter.
_OVERLAP_TAG = "bench.run_intents_overlap"
_UNFILTERED_TAG = "bench.run_intents_unfiltered"
# The file every seeded run changes, and the repository it is in.
_SHARED = "src/billing/shared.py"
_INTENT_REPO = "github.com/acme/billing"
# Finished runs a day, and the radius rows each holds on the shared file.
_FINISHED_PER_DAY = 50
_FINISHED_RADIUS = 40
# The overlap read's statement without the live filter, for comparison: the store's
# file arm, grouped and ordered as the store reads it.
_UNFILTERED_SQL = """
SELECT repo_id, path, symbol, namespace, run_id, kind, source,
       argMax(summary, last_seen) AS o_summary, max(last_seen) AS seen_last
FROM loom.run_intents
PREWHERE org = {org:String} AND (repo_id, path) IN {files:Array(Tuple(String, String))}
WHERE NOT (namespace = {ns:String} AND run_id = {rid:String})
GROUP BY repo_id, path, symbol, namespace, run_id, kind, source
ORDER BY seen_last DESC, repo_id, path, symbol, namespace, run_id, kind, source
LIMIT 5000
"""
# Every status an ordinary task takes, in turn.
_TASK_STATUSES = (
    "triage",
    "todo",
    "in_progress",
    "blocked",
    "deferred",
    "done",
    "wont_do",
    "failed",
    "cancelled",
)
# The persons the seeded questions are addressed to, and the one whose view is read.
_PEOPLE = 20
_READER = "human:dev-3@acme.test"
# The namespace worklist's read over every question inbox of the org, for comparison with
# the store's read of the namespace's own inboxes.
_ORG_WIDE_WORKLIST_SQL = """
SELECT task_id, inbox, from_agent, q_addressed_to AS addressed, created_at
FROM loom.tasks FINAL
PREWHERE org = {org:String} AND inbox LIKE 'questions-%' AND kind = 'question'
     AND namespace = {ns:String}
WHERE status = 'blocked' AND is_deleted = 0
  AND (q_addressed_to = '' OR has({me:Array(String)}, q_addressed_to))
ORDER BY created_at, task_id LIMIT {limit:UInt32}
"""


def state_rows(
    org: str, runs: int, namespaces: int, repos: int, active: int, *, now: datetime
) -> list[dict[str, Any]]:
    """`runs` live-state rows of `org`, round-robin over the namespaces and repositories;
    the first `active` are active and reported within the last hour, the rest closed up
    to 29 days ago, inside the table's 30-day TTL, so the table keeps every row. Each row
    carries every column and a version of its own."""
    base = time.time_ns()
    rows: list[dict[str, Any]] = []
    for i in range(runs):
        repo = f"github.com/acme/repo-{i % max(repos, 1)}"
        is_active = i < active
        age = (i * 7) % 3600 if is_active else 3600 + (i * 97) % _CLOSED_SPAN_S
        last = now - timedelta(seconds=age)
        reported = i % 4 != 0
        rows.append(
            {
                "org": org,
                "namespace": f"ns-{i % max(namespaces, 1)}",
                "agent": f"agent-{i % 8}",
                "user_id": "-",
                "session_id": f"s-{i}",
                "run_id": f"run-{i:08d}",
                "actor": f"human:dev-{i % 50}@acme.test",
                "source_class": "observed",
                "client": _CLIENTS[i % len(_CLIENTS)],
                "repo_id": repo_tag(repo).removeprefix("repo:"),
                "repo_name": repo.split("/", 1)[1],
                "branch": f"feature/branch-{i % 200}",
                "head_sha": f"{i:040x}",
                "base_commit": f"{i + 1:040x}",
                "task_id": "",
                "task_inbox": "",
                "status": "active" if is_active else "completed",
                "closed_at": None if is_active else last,
                "presence": "on" if i % 3 else "off",
                "turn_open": (i % 2 == 0) if reported else None,
                "turn_changed_at": last if reported else None,
                "waiting": _WAITS[i % len(_WAITS)] if reported else "",
                "waiting_since": last if reported and _WAITS[i % len(_WAITS)] else None,
                "signal_seq": int(last.timestamp() * 1000) if reported else 0,
                "live_signal_at": last - timedelta(minutes=5) if reported else None,
                "last_activity_at": last,
                "doing": f"editing module {i % 97}" if reported else "",
                "last_action": "ran pytest" if reported else "",
                "started_at": last - timedelta(minutes=30),
                "updated_at": last,
                "version": base + i,
            }
        )
    return rows


def check_rows(
    org: str, runs: int, namespaces: int, per_run: int, *, now: datetime, days: int = 30
) -> list[dict[str, Any]]:
    """`per_run` checks for each of `runs` runs of `org`, round-robin over the namespaces;
    a run reports three names in turn, every third check names a requirement, and each
    run's checks ran within one hour inside the last `days` days. Each row carries every
    column; the rows of one call share a version, as `run.progress` writes them."""
    version = time.time_ns()
    span_s = days * 86_400 - 3600
    rows: list[dict[str, Any]] = []
    for i in range(runs):
        started = now - timedelta(seconds=(i * _SPREAD) % span_s + 3600)
        for k in range(per_run):
            name = _CHECK_NAMES[(i + k % 3) % len(_CHECK_NAMES)]
            ran_at = started + timedelta(seconds=k * 3600 // max(per_run, 1))
            rows.append(
                {
                    "org": org,
                    "namespace": f"ns-{i % max(namespaces, 1)}",
                    "agent": f"agent-{i % 8}",
                    "user_id": "-",
                    "session_id": f"s-{i}",
                    "run_id": f"run-{i:08d}",
                    "check_id": f"c-{i:08d}-{k:04d}",
                    "actor": f"human:dev-{i % 50}@acme.test",
                    "source_class": "observed",
                    "name": name,
                    "command": f"{name} tests/module_{k % 13}",
                    "result": _CHECK_RESULTS[(i + k // 3) % len(_CHECK_RESULTS)],
                    "summary": f"{k} failed, {100 + k} passed",
                    "requirement": f"R{k % 5}" if k % 3 == 0 else "",
                    "source": "hook",
                    "subagent": "",
                    "ran_at": ran_at,
                    "duration_ms": 1000 + k,
                    "recorded_at": ran_at,
                    "version": version,
                }
            )
    return rows


def link_rows(
    org: str,
    runs: int,
    namespaces: int,
    per_run: int,
    *,
    now: datetime,
    days: int = 365,
    pending: int = 0,
) -> list[dict[str, Any]]:
    """The links of `runs` runs of one repository of `org`, `per_run` commits each, every
    commit resolved: a `linked` row under the run's pull request and the `moved` version
    of its pending row, both with the commit's first `recorded_at` inside the last `days`
    days. Then `pending` commits of other runs, recorded in the last 29 days and left
    pending. Each row carries every column."""
    span_s = max(days * 86_400 - 3600, 3600)
    version = time.time_ns()
    repo_id = repo_tag(f"github.com/{org}/repo").removeprefix("repo:")

    def row(i: int, n: int, sha: str, state: str, source: str, at: datetime) -> dict[str, Any]:
        return {
            "org": org,
            "repo_id": repo_id,
            "pr_number": n,
            "namespace": f"ns-{i % max(namespaces, 1)}",
            "run_id": f"run-{i:08d}",
            "sha": sha,
            "agent": f"agent-{i % 8}",
            "user_id": "-",
            "session_id": f"s-{i}",
            "actor": f"human:dev-{i % 50}@acme.test",
            "source_class": "asserted",
            "client": _CLIENTS[i % len(_CLIENTS)],
            "presence": "on" if i % 3 else "off",
            "repo_name": f"{org}/repo",
            "branch": f"feat/{i}",
            "subject": f"Change {sha[:7]}",
            "committed_at": at,
            "state": state,
            "source": source,
            "merged": state == "linked",
            "merge_sha": "",
            "merged_at": None,
            "recorded_at": at,
            "resolved_at": None if state == "pending" else at,
            "version": version,
        }

    rows: list[dict[str, Any]] = []
    for i in range(runs):
        started = now - timedelta(seconds=(i * _SPREAD) % span_s + 3600)
        for k in range(per_run):
            sha = uuid.uuid5(uuid.NAMESPACE_OID, f"{org}/{i}/{k}").hex + f"{k:08x}"
            at = started + timedelta(seconds=k * 60)
            rows.append(row(i, i + 1, sha, "linked", "branch", at))
            rows.append(row(i, 0, sha, "moved", "", at))
    recent_s = 29 * 86_400
    for j in range(pending):
        i = runs + j // max(per_run, 1)
        sha = uuid.uuid5(uuid.NAMESPACE_OID, f"{org}/pending/{j}").hex + f"{j:08x}"
        rows.append(
            row(i, 0, sha, "pending", "", now - timedelta(seconds=(j * _SPREAD) % recent_s))
        )
    return rows


async def _seed_code_run_links(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    rows = link_rows(
        args.org,
        args.runs,
        args.namespaces,
        args.commits_per_run,
        now=naive_utc_now_ms(),
        days=args.days,
        pending=args.pending,
    )
    rows.sort(key=lambda r: r["recorded_at"])
    started = time.perf_counter()
    for at in range(0, len(rows), _BATCH):
        await ch.insert("loom.code_run_links", rows[at : at + _BATCH], settings={"async_insert": 0})
    await _merges_idle("code_run_links")
    table = await ch.query_one(
        "SELECT count() AS rows, uniqExact(_part) AS parts, uniqExact(_partition_id) AS "
        "partitions FROM loom.code_run_links WHERE org = {org:String}",
        {"org": args.org},
    )
    repo_id, out = str(rows[0]["repo_id"]), {}
    since = time.time()
    with query_tag("bench.run_links_pending"):
        page = await run_links.pending(ch, args.org, repo_id, None)
    out["bench.run_links_pending"] = {
        "rows": len(page),
        **await _logged("bench.run_links_pending", since, time.time()),
    }
    keys = sorted({(str(r["namespace"]), str(r["run_id"])) for r in rows})
    sample = random.Random(0).sample(keys, min(args.point_reads, len(keys)))
    since = time.time()
    with query_tag("bench.run_links_for_run"):
        for namespace, run_id in sample:
            await run_links.for_run(ch, args.org, namespace, run_id, repo_id)
    out["bench.run_links_for_run"] = await _logged("bench.run_links_for_run", since, time.time())
    return {
        "org": args.org,
        "table": "code_run_links",
        "rows_written": len(rows),
        "seconds": round(time.perf_counter() - started, 2),
        **{k: int(v) for k, v in (table or {}).items()},
        "reads": out,
    }


def ledger_rows(
    org: str, prs: int, namespaces: int, *, now: datetime, days: int = 1095
) -> list[dict[str, Any]]:
    """`prs` merged pull requests of one repository's ledger under `org`, over `namespaces`
    namespaces (`ns-0` merges into `main`, `ns-<k>` into `release/<k>`), merged inside the
    last `days` days, each changing three files of a pool and one in `_LEDGER_SHARE` the
    shared file, as the PR-history worker writes them."""
    span_s = max(days * 86_400 - 3600, 3600)
    version = time.time_ns()
    rows: list[dict[str, Any]] = []
    for i in range(prs):
        k = i % max(namespaces, 1)
        merged = now - timedelta(seconds=(i * _SPREAD) % span_s + 3600)
        files = [f"src/mod_{(i * 7 + j) % _LEDGER_POOL}.py" for j in range(3)]
        if i % _LEDGER_SHARE == 0:
            files.append(_LEDGER_SHARED)
        rows.append(
            {
                "org": org,
                "namespace": f"ns-{k}",
                "pr_number": i + 1,
                "title": f"Change {i + 1}",
                "body_excerpt": "",
                "author": f"dev-{i % 50}",
                "labels": [],
                "files": files,
                "assignees": [],
                "additions": 10,
                "deletions": 2,
                "merge_commit_sha": uuid.uuid5(uuid.NAMESPACE_OID, f"{org}/pr/{i}").hex
                + f"{i:08x}",
                "merged_at": merged.replace(microsecond=0),
                "opened_at": (merged - timedelta(days=1)).replace(microsecond=0),
                "tombstoned_at": None,
                "created_at": merged.replace(microsecond=0),
                "version": version,
                "lexemes": "",
                "linked_issues": [],
                "target_branch": "main" if k == 0 else f"release/{k}",
                "head_ref": f"feat/{i}",
            }
        )
    return rows


async def _seed_code_pr_history(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    now = naive_utc_now_ms()
    rows = ledger_rows(args.org, args.prs, args.namespaces, now=now, days=args.days)
    rows.sort(key=lambda r: r["merged_at"])
    started = time.perf_counter()
    for at in range(0, len(rows), _BATCH):
        await ch.insert(
            "loom.code_pr_history", rows[at : at + _BATCH], settings={"async_insert": 0}
        )
    await _merges_idle("code_pr_history")
    table = await ch.query_one(
        "SELECT count() AS rows, uniqExact(_part) AS parts FROM loom.code_pr_history "
        "WHERE org = {org:String}",
        {"org": args.org},
    )
    repo = CodeRepo(ch)
    branches = {f"ns-{k}": "main" if k == 0 else f"release/{k}" for k in range(args.namespaces)}
    keys = sorted(branches)
    reads = [keys[i % len(keys)] for i in range(args.point_reads)]
    # code.why blames from the ledger's oldest merge, so its ledger leg spans the whole
    # ledger whatever line it reads.
    since = rows[0]["merged_at"] if rows else now
    out: dict[str, Any] = {}
    for tag, read in (
        (
            "bench.ledger_horizon",
            lambda ns: repo.ledger_horizon_row(args.org, ns, branch=branches[ns]),
        ),
        ("bench.ledger_horizon_any", lambda ns: repo.ledger_horizon_row(args.org, ns, branch="")),
        (
            "bench.ledger_window",
            lambda ns: repo.pr_history_in_window(
                args.org, ns, _LEDGER_SHARED, since=since, until=now, branch=branches[ns]
            ),
        ),
    ):
        began = time.time()
        with query_tag(tag):
            for namespace in reads:
                await read(namespace)
        out[tag] = await _logged(tag, began, time.time())
    return {
        "org": args.org,
        "table": "code_pr_history",
        "rows_written": len(rows),
        "seconds": round(time.perf_counter() - started, 2),
        **{k: int(v) for k, v in (table or {}).items()},
        "reads": out,
    }


async def _seed_run_checks(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    rows = check_rows(
        args.org,
        args.runs,
        args.namespaces,
        args.checks_per_run,
        now=naive_utc_now_ms(),
        days=args.days,
    )
    keys = list(dict.fromkeys((str(r["namespace"]), str(r["run_id"])) for r in rows))
    # In the order the checks ran, as the server receives them: an insert lands in one
    # month's partition, or two.
    rows.sort(key=lambda r: r["ran_at"])
    started = time.perf_counter()
    for at in range(0, len(rows), _BATCH):
        await ch.insert("loom.run_checks", rows[at : at + _BATCH], settings={"async_insert": 0})
    await _merges_idle("run_checks")
    table = await ch.query_one(
        "SELECT count() AS rows, uniqExact(_part) AS parts, uniqExact(_partition_id) AS "
        "partitions FROM loom.run_checks WHERE org = {org:String}",
        {"org": args.org},
    )
    return {
        "org": args.org,
        "table": "run_checks",
        "rows_written": len(rows),
        "seconds": round(time.perf_counter() - started, 2),
        **{k: int(v) for k, v in (table or {}).items()},
        "reads": await _check_reads(args.org, keys, args.point_reads, args.active),
    }


async def _merges_idle(table: str, *, timeout_s: float = 600.0) -> None:
    """Wait until no merge of `loom.<table>` has run for 5 seconds, at most `timeout_s`:
    the reads then meet the parts a table that has kept its rows that long holds, not
    the inserts' own."""
    ch = get_client()
    deadline, idle = time.monotonic() + timeout_s, 0
    while idle < 5 and time.monotonic() < deadline:
        row = await ch.query_one(
            "SELECT count() AS n FROM system.merges WHERE database = {db:String} "
            "AND table = {t:String}",
            {"db": database(), "t": table},
        )
        idle = idle + 1 if row is None or int(row["n"]) == 0 else 0
        await asyncio.sleep(1)


async def _check_reads(org: str, keys: list[tuple[str, str]], n: int, pairs: int) -> dict[str, Any]:
    """The check reads at the seeded scale, from the query log: `n` runs read one by one
    as a report's limit and `run.get` read them, and the summaries of the first `pairs`
    runs, as `run.active` reads them."""
    ch = get_client()
    sample = random.Random(0).sample(keys, min(n, len(keys)))
    ids = [f"new-{k}" for k in range(50)]
    out: dict[str, Any] = {}
    for tag, read in (
        ("bench.run_checks_count", lambda ns, rid: run_checks.counts(ch, org, ns, rid, ids)),
        ("bench.run_checks_recent", lambda ns, rid: run_checks.recent(ch, org, ns, rid)),
    ):
        since = time.time()
        with query_tag(tag):
            for namespace, run_id in sample:
                await read(namespace, run_id)
        out[tag] = await _logged(tag, since, time.time())
    since = time.time()
    with query_tag("bench.run_checks_summaries"):
        summed = await run_checks.summaries(ch, org, keys[:pairs], concurrency=4)
    out["bench.run_checks_summaries"] = {
        "pairs": min(pairs, len(keys)),
        "rows": len(summed),
        **await _logged("bench.run_checks_summaries", since, time.time()),
    }
    return out


async def _logged(tag: str, since: float, until: float) -> dict[str, float]:
    """What the query log says of the statements tagged `tag` in the window: their
    count, p50/p99 duration, rows, bytes and granules read per statement, peak memory."""
    ch = get_client()
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    row = await ch.query_one(
        """
        SELECT count() AS statements,
               quantile(0.5)(query_duration_ms) AS p50_ms,
               quantile(0.99)(query_duration_ms) AS p99_ms,
               avg(read_rows) AS read_rows,
               avg(read_bytes) AS read_bytes,
               avg(ProfileEvents['SelectedMarks']) AS granules_read,
               max(memory_usage) AS max_memory
        FROM system.query_log
        WHERE type = 'QueryFinish'
          AND event_time BETWEEN toDateTime({since:UInt32}) AND toDateTime({until:UInt32})
          AND startsWith(log_comment, {tag:String})
        """,
        {"since": int(since), "until": int(until) + 2, "tag": tag},
    )
    return {k: round(float(v), 1) for k, v in (row or {}).items()}


async def _seed_run_state(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    rows = state_rows(
        args.org, args.runs, args.namespaces, args.repos, args.active, now=naive_utc_now_ms()
    )
    started = time.perf_counter()
    for at in range(0, len(rows), _BATCH):
        await ch.insert("loom.run_state", rows[at : at + _BATCH], settings={"async_insert": 0})
    table = await ch.query_one(
        "SELECT count() AS rows, uniqExact(_part) AS parts FROM loom.run_state "
        "WHERE org = {org:String}",
        {"org": args.org},
    )
    out: dict[str, Any] = {
        "org": args.org,
        "table": "run_state",
        "rows_written": len(rows),
        "seconds": round(time.perf_counter() - started, 2),
        "rows": int((table or {}).get("rows") or 0),
        "parts": int((table or {}).get("parts") or 0),
    }
    if args.point_reads:
        keys = [(str(r["namespace"]), str(r["run_id"])) for r in rows]
        out["point_reads"] = await _point_reads(args.org, keys, args.point_reads)
    if args.fleet_reads:
        namespaces = sorted({str(r["namespace"]) for r in rows})
        out["fleet_reads"] = await _fleet_reads(args.org, namespaces, args.fleet_reads)
    return out


async def _point_reads(org: str, keys: list[tuple[str, str]], n: int) -> dict[str, Any]:
    """`n` reads of one seeded run each, as `run.progress` makes them, and what the query
    log says each read; `table_granules` is the marks of every active part of the table."""
    ch = get_client()
    since = time.time()
    with query_tag(_POINT_READ_TAG), own_write_reads():
        for namespace, run_id in random.Random(0).sample(keys, min(n, len(keys))):
            await fetch_state(ch, org, namespace, run_id)
    logged = await _logged(_POINT_READ_TAG, since, time.time())
    table = await ch.query_one(
        "SELECT sum(marks) AS granules FROM system.parts "
        "WHERE database = {db:String} AND table = 'run_state' AND active",
        {"db": database()},
    )
    return {**logged, "table_granules": int((table or {}).get("granules") or 0)}


class _Recorded:
    """A client that sends each statement on and keeps the last one and its params."""

    def __init__(self, ch: Any) -> None:
        self.ch, self.sql, self.params = ch, "", {}

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self.sql, self.params = sql, dict(params or {})
        return list(await self.ch.query_all(sql, params))


async def _fleet_reads(org: str, namespaces: list[str], n: int) -> dict[str, Any]:
    """`n` reads of every active run of `namespaces`, as `run.active` makes them, the rows
    the last one answered, what the query log says each read, and the statement's
    `EXPLAIN indexes = 1`."""
    ch = _Recorded(get_client())
    since = time.time()
    answered = 0
    with query_tag(_FLEET_READ_TAG):
        for _ in range(n):
            answered = len(await namespace_states(ch, org, namespaces))
    logged = await _logged(_FLEET_READ_TAG, since, time.time())
    plan = await ch.ch.query_all(f"EXPLAIN indexes = 1 {ch.sql}", ch.params)
    return {"rows": answered, **logged, "explain": [str(r["explain"]) for r in plan]}


def _state_row(org: str, ns: str, run_id: str, status: str, last: datetime) -> dict[str, Any]:
    """A live-state row with the columns the overlap read's live filter reads."""
    return {
        "org": org,
        "namespace": ns,
        "agent": "agent",
        "run_id": run_id,
        "actor": f"human:{run_id}@acme.test",
        "status": status,
        "closed_at": None if status == "active" else last,
        "last_activity_at": last,
        "started_at": last - timedelta(minutes=30),
        "updated_at": last,
        "version": time.time_ns(),
    }


def _intent_row(
    org: str, repo_id: str, ns: str, run_id: str, path: str, symbol: str, kind: str, seen: datetime
) -> dict[str, Any]:
    return {
        "org": org,
        "repo_id": repo_id,
        "path": path,
        "symbol": symbol,
        "namespace": ns,
        "run_id": run_id,
        "source": "edited",
        "kind": kind,
        "agent": "agent",
        "user_id": "-",
        "session_id": f"s-{run_id}",
        "actor": f"human:{run_id}@acme.test",
        "source_class": "observed",
        "branch": f"feature/{run_id}",
        "summary": "",
        "subagent": "",
        "first_seen": seen,
        "last_seen": seen,
    }


def intent_rows(
    org: str, repo_id: str, live: int, paths: int, finished_days: int, *, now: datetime
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The live-state rows and the intent rows of `live` live runs, each with `paths` path
    rows (the first on the shared file), and of 50 finished runs a day for
    `finished_days` days, each with 40 radius rows on the shared file seen that day."""
    states: list[dict[str, Any]] = []
    intents: list[dict[str, Any]] = []
    for i in range(live):
        ns, run_id = f"ns-{i % 5}", f"live-{i:04d}"
        last = now - timedelta(seconds=(i * 37) % 3000)
        states.append(_state_row(org, ns, run_id, "active", last))
        for j in range(paths):
            path = _SHARED if j == 0 else f"src/mod-{(i * paths + j) % 5000:04d}.py"
            intents.append(_intent_row(org, repo_id, ns, run_id, path, "", "path", last))
    for day in range(finished_days):
        for k in range(_FINISHED_PER_DAY):
            ns, run_id = f"ns-{k % 5}", f"done-{day:02d}-{k:02d}"
            seen = now - timedelta(days=day, hours=2)
            states.append(_state_row(org, ns, run_id, "completed", seen))
            for r in range(_FINISHED_RADIUS):
                symbol = f"pkg.mod{k}.f{r}"
                intents.append(
                    _intent_row(org, repo_id, ns, run_id, _SHARED, symbol, "radius", seen)
                )
    return states, intents


async def _seed_run_intents(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    repo_id = repo_tag(_INTENT_REPO).removeprefix("repo:")
    states, intents = intent_rows(
        args.org, repo_id, args.live, args.paths, args.finished_days, now=naive_utc_now_ms()
    )
    started = time.perf_counter()
    for table, rows in (("loom.run_state", states), ("loom.run_intents", intents)):
        for at in range(0, len(rows), _BATCH):
            await ch.insert(table, rows[at : at + _BATCH], settings={"async_insert": 0})
    out: dict[str, Any] = {
        "org": args.org,
        "table": "run_intents",
        "runs_written": len(states),
        "rows_written": len(intents),
        "seconds": round(time.perf_counter() - started, 2),
    }
    out |= await _overlap_reads(args.org, repo_id, args.live, args.overlap_reads)
    out["run_get_explain"] = await _explain_for_run(args.org, repo_id)
    return out


async def _overlap_reads(org: str, repo_id: str, live: int, n: int) -> dict[str, Any]:
    """`n` overlap reads of the shared file by a run that is not seeded, with and without
    the live filter, what the filtered read returned, and what the query log says each
    read."""
    ch = get_client()
    files = [(repo_id, _SHARED)]
    base = {"org": org, "files": files, "ns": "probe", "rid": "probe"}
    since = time.time()
    rows: list[dict[str, Any]] = []
    with own_write_reads():
        with query_tag(_OVERLAP_TAG):
            for _ in range(max(n, 1)):
                rows, cut = await overlap_hits(
                    ch, org, repo_id, files, [], ns="probe", run_id="probe"
                )
        with query_tag(_UNFILTERED_TAG):
            for _ in range(max(n, 1)):
                unfiltered = await ch.query_all(_UNFILTERED_SQL, base)
    until = time.time()
    runs = {str(r["run_id"]) for r in rows}
    return {
        "live_runs_returned": sum(1 for r in runs if r.startswith("live-")),
        "live_runs_expected": live,
        "finished_runs_returned": sum(1 for r in runs if r.startswith("done-")),
        "cut": cut,
        "unfiltered_rows_returned": len(unfiltered),
        "overlap_read": await _logged(_OVERLAP_TAG, since, until),
        "overlap_read_without_live_filter": await _logged(_UNFILTERED_TAG, since, until),
    }


async def _logged(tag: str, since: float, until: float) -> dict[str, Any]:
    """Per-statement figures of the statements tagged `tag` in the window."""
    ch = get_client()
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    row = await ch.query_one(
        """
        SELECT count() AS statements,
               quantile(0.5)(query_duration_ms) AS p50_ms,
               quantile(0.95)(query_duration_ms) AS p95_ms,
               quantile(0.99)(query_duration_ms) AS p99_ms,
               avg(read_rows) AS read_rows,
               max(query_log.read_rows) AS max_read_rows,
               avg(read_bytes) AS read_bytes,
               max(memory_usage) AS max_memory
        FROM system.query_log
        WHERE type = 'QueryFinish'
          AND event_time BETWEEN toDateTime({since:UInt32}) AND toDateTime({until:UInt32})
          AND startsWith(log_comment, {tag:String})
        """,
        {"since": int(since), "until": int(until) + 2, "tag": tag},
    )
    return {k: round(float(v), 1) for k, v in (row or {}).items()}


async def _explain_for_run(org: str, repo_id: str) -> list[str]:
    """`EXPLAIN indexes = 1` of `run.get`'s read of one live run's intents."""
    rows = await get_client().query_all(
        """
        EXPLAIN indexes = 1
        SELECT path, symbol, source, kind, min(first_seen), max(last_seen)
        FROM loom.run_intents
        PREWHERE org = {org:String} AND repo_id = {repo_id:String}
        WHERE namespace = 'ns-0' AND run_id = 'live-0000'
        GROUP BY path, symbol, source, kind
        LIMIT 500
        """,
        {"org": org, "repo_id": repo_id},
    )
    return [str(next(iter(r.values()))) for r in rows]


# The variants of a board call: whether it names `repos`, and whether it asks
# `with_intents`.
_BOARD_VARIANTS = {
    "plain": (False, False),
    "repos": (True, False),
    "intents": (False, True),
    "board": (True, True),
}
# The intent rows of the closed runs of the 30 days the TTL keeps: 100 rows a run, each
# repository in turn, seen from an hour ago back to 29 days, 7 in 10 rows a file, 2 a
# symbol (half of them at a file) and 1 a radius row.
_HISTORY_SQL = """
INSERT INTO loom.run_intents
    (org, repo_id, path, symbol, namespace, run_id, source, kind, agent, user_id,
     session_id, actor, source_class, branch, summary, subagent, first_seen, last_seen)
SELECT {org:String},
       {repo_ids:Array(String)}[number % length({repo_ids:Array(String)}) + 1],
       if(number % 10 IN (7, 8) AND number % 20 < 10, '',
          concat('src/m', toString(cityHash64(number) % 20000), '.py')),
       if(number % 10 < 7, '', concat('pkg.m', toString(cityHash64(number, 1) % 5000), '.f')),
       concat('ns-', toString(intDiv(number, 100) % {namespaces:UInt32})),
       concat('done-', toString(intDiv(number, 100))),
       'edited',
       multiIf(number % 10 < 7, 'path', number % 10 < 9, 'symbol', 'radius'),
       'agent', '-', '-', 'human:dev@acme.test', 'observed', 'feature/done', '', '',
       now64(3) - toIntervalSecond(3600 + (number * 7919) % (29 * 86400)) AS seen,
       seen
FROM numbers({rows:UInt64})
"""
# Each active run's intents of today: 20 files, the first two of 50 a repository many
# runs change, and 5 symbols, the first of 50 a repository many runs change.
_LIVE_INTENTS_SQL = """
INSERT INTO loom.run_intents
    (org, repo_id, path, symbol, namespace, run_id, source, kind, agent, user_id,
     session_id, actor, source_class, branch, summary, subagent, first_seen, last_seen)
SELECT org, repo_id,
       multiIf(j >= 20, '', j < 2, concat('src/hot/h', toString(cityHash64(run_id, j) % 50), '.py'),
               concat('src/', run_id, '/f', toString(j), '.py')),
       multiIf(j < 20, '', j = 20, concat('pkg.hot.f', toString(cityHash64(run_id) % 50)),
               concat('pkg.', run_id, '.f', toString(j))),
       namespace, run_id, 'edited', if(j < 20, 'path', 'symbol'), agent, user_id,
       session_id, actor, 'observed', branch, '', '', started_at, last_activity_at
FROM loom.run_state FINAL
ARRAY JOIN range(25) AS j
WHERE org = {org:String} AND status = 'active'
"""
# The run row of every live-state row, as run.begin writes it.
_RUN_ROWS_SQL = """
INSERT INTO loom.agent_runs
    (org, namespace, agent, user_id, session_id, run_id, goal, environment, status,
     started_at, completed_at, version)
SELECT org, namespace, agent, user_id, session_id, run_id, concat('goal of ', run_id),
       client, status, started_at, closed_at, 1
FROM loom.run_state FINAL
WHERE org = {org:String}
"""
# Each statement of a call by its text, in the order a statement matches.
_STATEMENT_LABEL = """
multiIf(position(query, 'GROUP BY repo_id, path') > 0, 'contested_paths',
        position(query, 'GROUP BY repo_id, symbol') > 0, 'contested_symbols',
        position(query, 'uniqExact(path) AS n') > 0, 'path_counts',
        position(query, 'loom.run_state') > 0 AND position(query, 'NOT has(') > 0, 'presence',
        position(query, 'loom.run_state') > 0
            AND position(query, '(namespace, run_id) IN') > 0, 'states_of',
        position(query, 'loom.run_state') > 0, 'fleet',
        position(query, 'loom.agent_runs') > 0, 'run_heads',
        position(query, 'loom.run_checks') > 0, 'check_summaries',
        'other')
"""


def _board_names(repos: int) -> list[str]:
    """The owner/name of each seeded repository, as `state_rows` names its remote."""
    return [f"acme/repo-{i}" for i in range(repos)]


async def _register(org: str, names: list[str]) -> list[str]:
    """Register each repository of `names` at an indexed head with no file, as an
    operator's `code.add_repo` does; the repository ids, in order."""
    from server.code.app.index import repo_registry
    from server.code.store.index import CodeRepo

    for i, name in enumerate(names):
        await repo_registry.insert_entry(
            org=org,
            namespace=f"code-repo-{i}",
            repo=name,
            branch="main",
            classification="standard",
            join_policy="approval",
            github_token="",
            path_prefixes=[],
            exclude=[],
            created_by="bench",
        )
        await CodeRepo().set_state(org, f"code-repo-{i}", "git_head", f"{i + 1:040x}")
    return [repo_tag(repo_registry.remote_for(n)).removeprefix("repo:") for n in names]


async def _seed_board(args: argparse.Namespace, repo_ids: list[str]) -> dict[str, Any]:
    """The live-state rows, their run rows, the intent history of every repository and
    the live runs' intents of today, then the table's rows and parts once merges are
    idle."""
    ch = get_client()
    sync = {"async_insert": 0}
    rows = state_rows(
        args.org, args.runs, args.namespaces, args.repos, args.active, now=naive_utc_now_ms()
    )
    started = time.perf_counter()
    for at in range(0, len(rows), _BATCH):
        await ch.insert("loom.run_state", rows[at : at + _BATCH], settings=sync)
    await ch.execute(_RUN_ROWS_SQL, {"org": args.org}, settings=sync)
    history = {
        "org": args.org,
        "repo_ids": repo_ids,
        "namespaces": args.namespaces,
        "rows": args.intents_per_repo * len(repo_ids),
    }
    await ch.execute(_HISTORY_SQL, history, settings=sync)
    await ch.execute(_LIVE_INTENTS_SQL, {"org": args.org}, settings=sync)
    await _merges_idle("run_intents")
    table = await ch.query_one(
        "SELECT count() AS rows, uniqExact(_part) AS parts, uniqExact(_partition_id) AS "
        "partitions FROM loom.run_intents WHERE org = {org:String}",
        {"org": args.org},
    )
    return {
        "runs_written": len(rows),
        "seconds": round(time.perf_counter() - started, 2),
        **{f"intent_{k}": int(v) for k, v in (table or {}).items()},
    }


async def _restate(run: dict[str, Any], **over: Any) -> None:
    """A new version of the live-state row `run` with `over`, as a later report writes it."""
    row = {**run, **over, "version": time.time_ns()}
    await get_client().insert("loom.run_state", [row], settings={"async_insert": 0})


def _board_body(
    args: argparse.Namespace, names: list[str], *, repos: bool, with_intents: bool
) -> dict[str, Any]:
    """A `run.active` call of the first half of the namespaces, `ns-0` its own."""
    body: dict[str, Any] = {
        "org": args.org,
        "namespace": "ns-0",
        "namespaces": [f"ns-{k}" for k in range(1, max(args.namespaces // 2, 1))],
        "limit": args.limit,
    }
    if repos:
        body["repos"] = names
    if with_intents:
        body["with_intents"] = True
    return body


async def _board_case(
    args: argparse.Namespace, names: list[str], case: str, client: httpx.AsyncClient
) -> tuple[dict[str, Any], dict[str, Any]]:
    """`--board-reads` calls of each variant, what they listed and what the query log
    says of them; and the board variant's last answer."""
    out: dict[str, Any] = {}
    answer: dict[str, Any] = {}
    for variant, (repos, with_intents) in _BOARD_VARIANTS.items():
        body = _board_body(args, names, repos=repos, with_intents=with_intents)
        prefix = f"{args.nonce}-{case}-{variant}-"
        latencies: list[float] = []
        errors: dict[str, int] = {}
        # One call first, not counted: the caller's grants and the registry are then read.
        await client.post("/v1/run.active", json=body)
        since = time.time()
        for i in range(args.board_reads):
            t0 = time.perf_counter()
            r = await client.post(
                "/v1/run.active", json=body, headers={"X-Request-Id": f"{prefix}{i}"}
            )
            if r.status_code != 200:
                errors[str(r.status_code)] = errors.get(str(r.status_code), 0) + 1
                continue
            latencies.append((time.perf_counter() - t0) * 1000)
            answer = r.json()
        out[variant] = {
            "p50_ms": _percentile(latencies, 0.50),
            "p99_ms": _percentile(latencies, 0.99),
            "errors": errors,
            **_listed(answer),
            **await _call_reads(f"run.active {prefix}", since, time.time()),
        }
    per_call = out["board"]["per_call"]
    # Ten visible tabs, one board call each 15 s, and ten polls that fall together.
    out["board_at_10_tabs"] = {
        "calls_per_s": round(10 / 15, 2),
        "read_rows_per_s": round(per_call.get("read_rows", 0.0) * 10 / 15, 1),
        "read_bytes_per_s": round(per_call.get("read_bytes", 0.0) * 10 / 15, 1),
        "ten_at_once": await _burst(args, names, case, client),
    }
    return out, answer


def _listed(answer: dict[str, Any]) -> dict[str, Any]:
    """What a call listed: its runs, those shown as presence, the overlaps on them, and
    whether it was cut."""
    runs = answer.get("runs") or []
    return {
        "runs": len(runs),
        "presence_runs": sum(1 for r in runs if r.get("presence_only")),
        "overlaps": sum(len((r.get("intents") or {}).get("overlaps") or []) for r in runs),
        "truncated": bool(answer.get("truncated")),
    }


async def _call_reads(tag: str, since: float, until: float) -> dict[str, Any]:
    """The statements of the calls whose query tag starts with `tag`, by kind, and the
    rows and bytes one call read in all."""
    ch = get_client()
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    window = {"since": int(since), "until": int(until) + 2, "tag": tag}
    where = """
        WHERE type = 'QueryFinish'
          AND event_time BETWEEN toDateTime({since:UInt32}) AND toDateTime({until:UInt32})
          AND startsWith(log_comment, {tag:String})
    """
    rows = await ch.query_all(
        f"""
        SELECT {_STATEMENT_LABEL} AS statement,
               count() AS statements,
               quantile(0.5)(query_duration_ms) AS p50_ms,
               quantile(0.99)(query_duration_ms) AS p99_ms,
               avg(read_rows) AS read_rows,
               avg(read_bytes) AS read_bytes,
               max(memory_usage) AS max_memory
        FROM system.query_log
        {where}
        GROUP BY statement
        ORDER BY statement
        """,
        window,
    )
    call = await ch.query_one(
        f"""
        SELECT avg(rows) AS read_rows, avg(bytes) AS read_bytes FROM (
            SELECT sum(read_rows) AS rows, sum(read_bytes) AS bytes
            FROM system.query_log
            {where}
            GROUP BY log_comment
        )
        """,
        window,
    )
    return {
        "per_call": {k: round(float(v), 1) for k, v in (call or {}).items()},
        "statements": {
            str(r["statement"]): {k: round(float(v), 1) for k, v in r.items() if k != "statement"}
            for r in rows
        },
    }


async def _burst(
    args: argparse.Namespace, names: list[str], case: str, client: httpx.AsyncClient
) -> dict[str, Any]:
    """Ten board calls sent at once, as ten visible tabs whose polls fall together."""
    body = _board_body(args, names, repos=True, with_intents=True)

    async def one(i: int) -> float:
        t0 = time.perf_counter()
        headers = {"X-Request-Id": f"{args.nonce}-{case}-burst-{i}"}
        r = await client.post("/v1/run.active", json=body, headers=headers)
        r.raise_for_status()
        return (time.perf_counter() - t0) * 1000

    latencies = list(await asyncio.gather(*(one(i) for i in range(10))))
    return {"p50_ms": _percentile(latencies, 0.50), "max_ms": round(max(latencies), 1)}


async def _board_token(args: argparse.Namespace) -> str:
    """A bearer that reads the namespaces the calls name and is admin on every code
    namespace: the maintainer the board is measured for."""
    if args.token:
        return str(args.token)
    from server.auth import keyring
    from server.auth.jwt import mint_token

    await keyring.load_for_connected_mint(ch=get_client())
    namespaces = [f"ns-{k}" for k in range(max(args.namespaces // 2, 1))]
    return mint_token(
        subject="bench-board",
        org=args.org,
        namespaces=[*namespaces, *(f"code-repo-{i}" for i in range(args.repos))],
        roles=["admin"],
        ttl_seconds=6 * 3600,
        is_service_account=False,
    )


async def _listed_state(org: str, answer: dict[str, Any]) -> dict[str, Any]:
    """The live-state row of the first run a board call listed in full: the run whose
    start the next case moves back, which the call lists, so its own files are counted
    from then too."""
    run = next(r for r in answer["runs"] if not r.get("presence_only"))
    row = await get_client().query_one(
        "SELECT * FROM loom.run_state FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND run_id = {rid:String}",
        {"org": org, "ns": run["namespace"], "rid": run["run_id"]},
    )
    assert row is not None, run
    return dict(row)


async def _seed_board_and_read(args: argparse.Namespace) -> dict[str, Any]:
    names = _board_names(args.repos)
    repo_ids = await _register(args.org, names)
    registered = time.monotonic()
    out: dict[str, Any] = {"org": args.org, "table": "board", **await _seed_board(args, repo_ids)}
    # The server reads the registry again once a refresh has passed since the write.
    refresh = float(os.environ.get("LOOM_CODE_REPOS_REFRESH_SECONDS", "30"))
    await asyncio.sleep(max(0.0, registered + refresh + 2.0 - time.monotonic()))
    args.nonce = uuid.uuid4().hex[:8]
    ch, sync = get_client(), {"async_insert": 0}
    now = naive_utc_now_ms()
    cases: dict[str, Any] = {}
    async with _client(args.base_url, await _board_token(args)) as client:
        cases["today"], answer = await _board_case(args, names, "today", client)
        live = await _listed_state(args.org, answer)
        ns, repo_id = str(live["namespace"]), str(live["repo_id"])
        # A listed run began 20 days ago and reported a shared file then.
        long_ago = now - timedelta(days=20)
        await _restate(live, started_at=long_ago)
        row = _intent_row(
            args.org, repo_id, ns, str(live["run_id"]), "src/hot/h0.py", "", "path", long_ago
        )
        await ch.insert("loom.run_intents", [row], settings=sync)
        cases["begun_20_days_ago"], _ = await _board_case(args, names, "begun20", client)
        await _restate(live, started_at=live["started_at"])
        # A run the previous build closed 25 days ago: its run row says so, while its live
        # state, which that build never writes, still says active, so it counts in the
        # live set's arm of the namespaces the call reads.
        closed, stale = now - timedelta(days=25), "closed-by-previous-build"
        await _restate(
            live,
            run_id=stale,
            presence="off",
            started_at=closed,
            last_activity_at=closed,
            live_signal_at=closed,
            updated_at=closed,
        )
        head = {
            "org": args.org,
            "namespace": ns,
            "agent": "agent",
            "run_id": stale,
            "goal": "closed by the previous build",
            "status": "completed",
            "started_at": closed,
            "completed_at": closed,
            "version": 1,
        }
        await ch.insert("loom.agent_runs", [head], settings=sync)
        row = _intent_row(args.org, repo_id, ns, stale, "src/hot/h1.py", "", "path", closed)
        await ch.insert("loom.run_intents", [row], settings=sync)
        cases["after_upgrade"], _ = await _board_case(args, names, "upgrade", client)
    out["cases"] = cases
    return out


def _percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, int(q * len(ordered)))], 1)


async def _keeper_transactions() -> int:
    row = await get_client().query_one(
        "SELECT value FROM system.events WHERE event = 'ZooKeeperTransactions'"
    )
    return int((row or {}).get("value") or 0)


async def _statements(since: float, until: float) -> dict[str, Any]:
    """The `run.progress` statements of the window, from the query log, by their tag."""
    ch = get_client()
    # Only the query log: a flush of every system log waits on the slowest of them.
    await ch.execute("SYSTEM FLUSH LOGS query_log")
    row = await ch.query_one(
        """
        SELECT count() AS statements,
               quantile(0.5)(query_duration_ms) AS p50_ms,
               quantile(0.99)(query_duration_ms) AS p99_ms,
               avg(read_rows) AS read_rows,
               avg(read_bytes) AS read_bytes,
               max(memory_usage) AS max_memory
        FROM system.query_log
        WHERE type = 'QueryFinish'
          AND event_time BETWEEN toDateTime({since:UInt32}) AND toDateTime({until:UInt32})
          AND startsWith(log_comment, 'run.progress ')
        """,
        {"since": int(since), "until": int(until) + 2},
    )
    return {k: round(float(v), 1) for k, v in (row or {}).items()}


async def _begin(client: httpx.AsyncClient, body: dict[str, Any]) -> str:
    r = await client.post("/v1/run.begin", json=body)
    r.raise_for_status()
    return str(r.json()["run_id"])


def _client(base_url: str, token: str) -> httpx.AsyncClient:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    limits = httpx.Limits(max_connections=256, max_keepalive_connections=256)
    return httpx.AsyncClient(base_url=base_url, headers=headers, timeout=30.0, limits=limits)


async def _send_share(
    share: int, shares: int, plan: dict[str, Any]
) -> tuple[list[float], list[float], dict[str, int]]:
    """Send the reports `i` with `i % shares == share`, each at `start + i / rate`, as a
    task of its own, so a slow answer delays no later report. Returns the latencies of
    the answered reports, how late each report started, and the errors by kind."""
    runs: list[list[str]] = plan["runs"]
    rate, start = plan["rate"], plan["start"]
    latencies: list[float] = []
    lags: list[float] = []
    errors: dict[str, int] = {}

    async def report(client: httpx.AsyncClient, i: int) -> None:
        namespace, run_id = runs[i % len(runs)]
        body = {
            "org": plan["org"],
            "namespace": namespace,
            "run_id": run_id,
            "turn_open": i % 5 != 4,
            "waiting": "permission" if i % 7 == 0 else "",
            "signal_seq": int(time.time() * 1000) + i,
            "last_action": f"tool call {i}",
        }
        t0 = time.perf_counter()
        try:
            r = await client.post("/v1/run.progress", json=body)
            if r.status_code != 200:
                errors[str(r.status_code)] = errors.get(str(r.status_code), 0) + 1
                return
        except httpx.HTTPError as e:
            errors[type(e).__name__] = errors.get(type(e).__name__, 0) + 1
            return
        latencies.append((time.perf_counter() - t0) * 1000)

    async with _client(plan["base_url"], plan["token"]) as client:
        tasks: list[asyncio.Task[None]] = []
        for i in range(share, plan["total"], shares):
            due = start + i / rate
            await asyncio.sleep(max(0.0, due - time.time()))
            lags.append((time.time() - due) * 1000)
            tasks.append(asyncio.create_task(report(client, i)))
        await asyncio.gather(*tasks)
    return latencies, lags, errors


def _send_share_process(
    share: int, shares: int, plan: dict[str, Any]
) -> tuple[list[float], list[float], dict[str, int]]:
    return asyncio.run(_send_share(share, shares, plan))


async def _progress_rate(args: argparse.Namespace) -> dict[str, Any]:
    runs: list[list[str]] = []
    async with _client(args.base_url, args.token) as client:
        for n in range(args.namespaces):
            namespace = f"ns-{n}"
            for k in range(args.runs_per_namespace):
                body = {
                    "org": args.org,
                    "namespace": namespace,
                    "agent": f"agent-{k}",
                    "goal": "seeded run",
                    "repo": f"github.com/acme/repo-{(n + k) % max(args.repos, 1)}",
                    "branch": f"feature/{k}",
                    "environment": "bench",
                }
                runs.append([namespace, await _begin(client, body)])
    shares = max(1, args.senders)
    plan = {
        "org": args.org,
        "base_url": args.base_url,
        "token": args.token,
        "runs": runs,
        "rate": args.progress_rate,
        "total": int(args.progress_rate * args.seconds),
        # The sender processes start before the first report is due.
        "start": time.time() + (2.0 if shares > 1 else 0.1),
    }
    keeper_before = await _keeper_transactions()
    loop = asyncio.get_running_loop()
    with ProcessPoolExecutor(shares, mp_context=multiprocessing.get_context("spawn")) as pool:
        parts = await asyncio.gather(
            *(
                loop.run_in_executor(pool, _send_share_process, k, shares, plan)
                for k in range(shares)
            )
        )
    until = time.time()
    keeper_after = await _keeper_transactions()
    latencies = [v for part in parts for v in part[0]]
    lags = [v for part in parts for v in part[1]]
    errors: dict[str, int] = {}
    for part in parts:
        for kind, count in part[2].items():
            errors[kind] = errors.get(kind, 0) + count
    elapsed = until - plan["start"]
    return {
        "org": args.org,
        "target_rate": args.progress_rate,
        "per_namespace_rate": round(args.progress_rate / max(args.namespaces, 1), 1),
        "senders": shares,
        "achieved_rate": round(len(latencies) / elapsed, 1) if elapsed else 0.0,
        "reports": plan["total"],
        "errors": errors,
        "p50_ms": _percentile(latencies, 0.50),
        "p95_ms": _percentile(latencies, 0.95),
        "p99_ms": _percentile(latencies, 0.99),
        # How late the senders started their reports: a high value means the senders, not
        # the server, set the rate.
        "send_lag_p99_ms": _percentile(lags, 0.99),
        "keeper_transactions_per_s": round((keeper_after - keeper_before) / elapsed, 1),
        "statements": await _statements(plan["start"], until),
    }


def _question_brief(run_ns: str, run_id: str, addressed_to: str, n: int) -> str:
    return json.dumps(
        {
            "v": 1,
            "question": f"Which way for module {n % 97}?",
            "context": "",
            "options": [{"id": "a", "label": "Keep", "why": ""}, {"id": "b", "label": "Split"}],
            "recommended": "a",
            "recommended_reason": "",
            "links": {"files": [], "pr_number": 0, "urls": []},
            "run_id": run_id,
            "run_namespace": run_ns,
            "addressed_to": addressed_to,
            "asked_via": "mcp",
            "precedents": [],
        },
        sort_keys=True,
    )


def _task_row(
    org: str, inbox: str, ns: str, kind: str, status: str, at: datetime, version: int, **over: Any
) -> dict[str, Any]:
    row = dict.fromkeys(task_repo.TASK_FIELDS)
    row |= {
        "org": org,
        "inbox": inbox,
        "namespace": ns,
        "task_id": str(uuid.uuid4()),
        "kind": kind,
        "priority": 2,
        "disclosure": "internal",
        "status": status,
        "reason": "",
        "blocked_on": "human" if status == "blocked" else "",
        "defer_count": 0,
        "title": f"{kind} {version}",
        "brief": "{}",
        "from_agent": "claude-code",
        "from_subject": "sa:runner",
        "origin": "",
        "idempotency_key": "",
        "owner": "",
        "attempt": 0,
        "fence": 0,
        "outcome": "{}",
        "last_actor": "",
        "created_at": at,
        "updated_at": at,
        "version": version,
        "is_deleted": 0,
    }
    return row | over


def task_rows(
    org: str,
    tasks: int,
    namespaces: int,
    open_questions: int,
    history_days: int,
    per_day: int,
    *,
    now: datetime,
) -> Iterator[dict[str, Any]]:
    """The seeded `loom.tasks` rows of `org`, one a task: `open_questions` open questions
    (five a run, every other one addressed to a person) asked over the last week, the rest
    of `tasks` ordinary tasks of every status over the last 90 days, then `per_day`
    closed questions a day in each namespace for `history_days` days."""
    n_ns = max(namespaces, 1)
    base = time.time_ns()
    for j in range(open_questions):
        ns = f"ns-{(j // 5) % n_ns}"
        run_id = f"run-{j // 5:06d}"
        person = f"human:dev-{j % _PEOPLE}@acme.test" if j % 2 else ""
        yield _task_row(
            org,
            default_inbox(ns),
            ns,
            QUESTION_KIND,
            "blocked",
            now - timedelta(seconds=(j * _SPREAD) % (7 * 86_400)),
            base + j,
            brief=_question_brief(ns, run_id, person, j),
        )
    for i in range(max(tasks - open_questions, 0)):
        ns = f"ns-{i % n_ns}"
        yield _task_row(
            org,
            f"work-{ns}",
            ns,
            "task",
            _TASK_STATUSES[i % len(_TASK_STATUSES)],
            now - timedelta(seconds=(i * _SPREAD) % (90 * 86_400)),
            base + open_questions + i,
        )
    k = 0
    for day in range(history_days):
        for n in range(n_ns):
            ns = f"ns-{n}"
            for q in range(per_day):
                run_id = f"hist-{day:03d}-{n:02d}-{q // 4}"
                person = f"human:dev-{q % _PEOPLE}@acme.test" if q % 2 else ""
                yield _task_row(
                    org,
                    default_inbox(ns),
                    ns,
                    QUESTION_KIND,
                    "done" if q % 5 else "cancelled",
                    now - timedelta(days=day, seconds=q * 600 + 3600),
                    base + tasks + k,
                    brief=_question_brief(ns, run_id, person, q),
                )
                k += 1


def _inbox_rows(org: str, namespaces: int, now: datetime) -> list[dict[str, Any]]:
    """Each namespace's question inbox and work inbox, as `question.ask` and
    `inbox.register` write them."""
    rows = []
    for n in range(max(namespaces, 1)):
        ns = f"ns-{n}"
        for inbox, agent in ((default_inbox(ns), "questions"), (f"work-{ns}", "worker")):
            rows.append(
                {
                    "org": org,
                    "inbox": inbox,
                    "owner_agent": agent,
                    "owner_namespace": ns,
                    "description": "",
                    "posters": [],
                    "accept_disclosure": ["confidential", "internal", "public_ok"],
                    "default_lease_seconds": 1800,
                    "max_attempts": 3,
                    "max_defers": 5,
                    "triage_escalate_after_seconds": 14_400,
                    "webhook_url": "",
                    "webhook_secret_ref": "",
                    "created_by": "process:question_inbox",
                    "created_at": now,
                    "updated_at": now,
                    "version": time.time_ns(),
                    "is_deleted": 0,
                }
            )
    return rows


async def _seed_tasks(args: argparse.Namespace) -> dict[str, Any]:
    ch = get_client()
    now = naive_utc_now_ms()
    await ch.insert(
        "loom.task_inboxes",
        _inbox_rows(args.org, args.namespaces, now),
        settings={"async_insert": 0},
    )
    started = time.perf_counter()
    written, batch = 0, []
    open_runs: dict[tuple[str, str], None] = {}
    asked: list[tuple[str, str]] = []
    work: list[tuple[str, str]] = []
    for row in task_rows(
        args.org,
        args.tasks,
        args.namespaces,
        args.open_questions,
        args.history_days,
        args.questions_per_day,
        now=now,
    ):
        if row["kind"] == QUESTION_KIND and row["status"] == "blocked":
            brief = json.loads(row["brief"])
            open_runs[(brief["run_namespace"], brief["run_id"])] = None
            asked.append((str(row["inbox"]), str(row["task_id"])))
        elif row["kind"] != QUESTION_KIND and len(work) < len(open_runs):
            work.append((str(row["inbox"]), str(row["task_id"])))
        batch.append(row)
        if len(batch) == _BATCH:
            await ch.insert("loom.tasks", batch, settings={"async_insert": 0})
            written, batch = written + len(batch), []
    if batch:
        await ch.insert("loom.tasks", batch, settings={"async_insert": 0})
        written += len(batch)
    named = await _insert_asking_runs(args.org, list(open_runs), work, now)
    await _merges_idle("tasks")
    table = await ch.query_one(
        "SELECT count() AS rows, countIf(kind = 'question') AS questions, "
        "uniqExact(_part) AS parts FROM loom.tasks WHERE org = {org:String}",
        {"org": args.org},
    )
    granules = await ch.query_one(
        "SELECT sum(marks) AS granules FROM system.parts "
        "WHERE database = {db:String} AND table = 'tasks' AND active",
        {"db": database()},
    )
    namespaces = [f"ns-{n}" for n in range(max(args.namespaces, 1))]
    return {
        "org": args.org,
        "table": "tasks",
        "rows_written": written,
        "seconds": round(time.perf_counter() - started, 2),
        **{k: int(v) for k, v in (table or {}).items()},
        "table_granules": int((granules or {}).get("granules") or 0),
        "reads": await _question_reads(
            args.org,
            list(open_runs),
            asked,
            named,
            namespaces,
            args.point_reads,
            args.fleet_reads,
        ),
    }


async def _insert_asking_runs(
    org: str, runs: list[tuple[str, str]], work: list[tuple[str, str]], now: datetime
) -> list[tuple[str, str]]:
    """An active live-state row for each run that asked a question, every other one
    naming one of the ordinary tasks `work` as `run.begin` stores a task the run may read;
    the `(task_inbox, task_id)` pairs the rows name."""
    named: list[tuple[str, str]] = []
    rows = []
    for i, (ns, run_id) in enumerate(runs):
        last = now - timedelta(minutes=i % 60)
        row = {**_state_row(org, ns, run_id, "active", last), "task_id": "", "task_inbox": ""}
        if i % 2 == 0 and i // 2 < len(work):
            inbox, task_id = work[i // 2]
            row |= {"task_id": task_id, "task_inbox": inbox}
            named.append((inbox, task_id))
        rows.append(row)
    for at in range(0, len(rows), _BATCH):
        await get_client().insert(
            "loom.run_state", rows[at : at + _BATCH], settings={"async_insert": 0}
        )
    await _merges_idle("run_state")
    return named


async def _question_reads(
    org: str,
    runs: list[tuple[str, str]],
    asked: list[tuple[str, str]],
    named: list[tuple[str, str]],
    namespaces: list[str],
    n: int,
    fleet: int,
) -> dict[str, Any]:
    """The question reads at the seeded scale, from the query log: `n` runs' open
    questions and questions, `n` polls by id in the question's inbox and by id alone, `n`
    reads of the open questions of 5 and of 200 runs at once and of the tasks 200 runs'
    rows name (`named`), as `run.active` reads them, `fleet` rounds of every namespace's
    worklist read, in its own inboxes and over every question inbox of the org, and of
    the counts of twenty namespaces; then the plans of a run's read, a poll's read and
    `run.active`'s two."""
    ch = get_client()
    rand = random.Random(0)
    sample_runs = rand.sample(runs, min(n, len(runs)))
    sample_ids = rand.sample(asked, min(n, len(asked)))
    run_ids = [rid for _, rid in runs]
    bound = {k: [rand.sample(run_ids, min(k, len(run_ids))) for _ in range(n)] for k in (5, 200)}
    pairs = [rand.sample(named, min(200, len(named))) for _ in range(n)]
    me = [_READER]
    reads: list[tuple[str, Any]] = [
        (
            "bench.questions_open_for_run",
            lambda: [
                question_store.open_for_run(org, ns, rid, limit=6, ch=ch) for ns, rid in sample_runs
            ],
        ),
        (
            "bench.questions_for_run",
            lambda: [question_store.for_run(org, ns, rid, ch=ch) for ns, rid in sample_runs],
        ),
        (
            "bench.questions_poll_in_inbox",
            lambda: [task_repo.fetch_task(org, tid, inbox=box, ch=ch) for box, tid in sample_ids],
        ),
        (
            "bench.questions_poll_by_id",
            lambda: [task_repo.fetch_task(org, tid, ch=ch) for _, tid in sample_ids],
        ),
        (
            "bench.questions_open_counts_5_runs",
            lambda: [question_store.open_counts_by_run(org, ids, ch=ch) for ids in bound[5]],
        ),
        (
            "bench.questions_open_counts_200_runs",
            lambda: [question_store.open_counts_by_run(org, ids, ch=ch) for ids in bound[200]],
        ),
        (
            "bench.task_waits_200_runs",
            lambda: [task_repo.task_waits(org, some, ch=ch) for some in pairs],
        ),
        (
            "bench.questions_worklist",
            lambda: [
                question_store.open_for_namespace(org, ns, me, limit=1001, ch=ch)
                for _ in range(fleet)
                for ns in namespaces
            ],
        ),
        (
            "bench.questions_worklist_org_wide",
            lambda: [
                ch.query_all(
                    _ORG_WIDE_WORKLIST_SQL, {"org": org, "ns": ns, "me": me, "limit": 1001}
                )
                for _ in range(fleet)
                for ns in namespaces
            ],
        ),
        (
            "bench.questions_counts",
            lambda: [
                question_store.question_counts(org, namespaces[at : at + 20], me, ch=ch)
                for _ in range(fleet)
                for at in range(0, len(namespaces), 20)
            ],
        ),
    ]
    out: dict[str, Any] = {}
    for tag, calls in reads:
        since = time.time()
        with query_tag(tag):
            for call in calls():
                await call
        out[tag] = await _logged(tag, since, time.time())
    ns, rid = sample_runs[0]
    box, tid = sample_ids[0]
    out["explain_open_for_run"] = await _explain(
        "SELECT task_id, title FROM loom.tasks FINAL "
        "PREWHERE org = {org:String} AND inbox LIKE 'questions-%' AND kind = 'question' "
        "AND q_run_namespace = {run_ns:String} AND q_run_id = {rid:String} "
        "WHERE status = 'blocked' AND is_deleted = 0 "
        "ORDER BY created_at, task_id LIMIT 6 "
        "SETTINGS use_skip_indexes_if_final_exact_mode = 0",
        {"org": org, "run_ns": ns, "rid": rid},
    )
    out["explain_poll_in_inbox"] = await _explain(
        "SELECT task_id FROM loom.tasks FINAL WHERE org = {org:String} "
        "AND inbox = {inbox:String} AND task_id = {tid:UUID} AND is_deleted = 0 LIMIT 1",
        {"org": org, "inbox": box, "tid": tid},
    )
    recorded = _Recorded(ch)
    await question_store.open_counts_by_run(org, bound[200][0], ch=recorded)  # type: ignore[arg-type]
    out["explain_open_counts_by_run"] = await _explain(recorded.sql, recorded.params)
    await task_repo.task_waits(org, pairs[0], ch=recorded)  # type: ignore[arg-type]
    out["explain_task_waits"] = await _explain(recorded.sql, recorded.params)
    return out


async def _explain(sql: str, params: dict[str, Any]) -> list[str]:
    rows = await get_client().query_all(f"EXPLAIN indexes = 1 {sql}", params)
    return [str(next(iter(r.values()))) for r in rows]


async def _main(args: argparse.Namespace) -> dict[str, Any]:
    await get_client().connect()
    try:
        if args.progress_rate:
            return await _progress_rate(args)
        if args.table == "run_state":
            return await _seed_run_state(args)
        if args.table == "run_checks":
            return await _seed_run_checks(args)
        if args.table == "run_intents":
            return await _seed_run_intents(args)
        if args.table == "code_run_links":
            return await _seed_code_run_links(args)
        if args.table == "code_pr_history":
            return await _seed_code_pr_history(args)
        if args.table == "tasks":
            return await _seed_tasks(args)
        if args.table == "board":
            return await _seed_board_and_read(args)
        raise SystemExit(f"unknown table {args.table!r}")
    finally:
        await get_client().disconnect()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument(
        "--table",
        default="run_state",
        choices=[
            "run_state",
            "run_checks",
            "run_intents",
            "code_run_links",
            "code_pr_history",
            "tasks",
            "board",
        ],
    )
    p.add_argument("--org", default="", help="the org the rows go under (run-coord-<run>)")
    p.add_argument("--runs", type=int, default=10_000, help="runs to write (--table)")
    p.add_argument("--active", type=int, default=5_000, help="of them, active (--table)")
    p.add_argument(
        "--point-reads", type=int, default=0, help="seeded runs to read one by one (--table)"
    )
    p.add_argument(
        "--fleet-reads",
        type=int,
        default=0,
        help="reads of every seeded namespace's active runs (--table run_state)",
    )
    p.add_argument(
        "--checks-per-run", type=int, default=20, help="checks a run (--table run_checks)"
    )
    p.add_argument(
        "--days",
        type=int,
        default=30,
        help="days the checks ran, the links were recorded or the pull requests merged over "
        "(--table run_checks, code_run_links, code_pr_history)",
    )
    p.add_argument(
        "--commits-per-run", type=int, default=50, help="commits a run (--table code_run_links)"
    )
    p.add_argument(
        "--pending", type=int, default=0, help="commits left pending (--table code_run_links)"
    )
    p.add_argument(
        "--prs", type=int, default=100_000, help="merged pull requests (--table code_pr_history)"
    )
    p.add_argument("--live", type=int, default=50, help="live runs (--table run_intents)")
    p.add_argument("--paths", type=int, default=200, help="path rows a live run holds")
    p.add_argument(
        "--finished-days",
        type=int,
        default=0,
        help="days of finished runs, 50 a day (at most 30, the TTL)",
    )
    p.add_argument("--overlap-reads", type=int, default=50, help="overlap reads to measure")
    p.add_argument("--tasks", type=int, default=100_000, help="current tasks (--table tasks)")
    p.add_argument(
        "--open-questions",
        type=int,
        default=10_000,
        help="of them, open questions (--table tasks)",
    )
    p.add_argument(
        "--history-days",
        type=int,
        default=365,
        help="days of closed questions (--table tasks)",
    )
    p.add_argument(
        "--questions-per-day",
        type=int,
        default=20,
        help="closed questions a day in each namespace (--table tasks)",
    )
    p.add_argument(
        "--intents-per-repo",
        type=int,
        default=1_000_000,
        help="intent rows of closed runs in each repository (--table board)",
    )
    p.add_argument(
        "--board-reads", type=int, default=20, help="calls of each variant (--table board)"
    )
    p.add_argument("--limit", type=int, default=500, help="runs a board call lists")
    p.add_argument("--namespaces", type=int, default=20)
    p.add_argument("--repos", type=int, default=10)
    p.add_argument("--progress-rate", type=float, default=0.0, help="run.progress calls a second")
    p.add_argument("--seconds", type=float, default=60.0)
    p.add_argument("--runs-per-namespace", type=int, default=5)
    p.add_argument(
        "--senders", type=int, default=1, help="processes that send the reports (--progress-rate)"
    )
    p.add_argument("--base-url", default="http://localhost:7777")
    p.add_argument("--token", default="", help="a writer's bearer for every namespace")
    args = p.parse_args(argv)
    args.org = args.org or f"run-coord-{uuid.uuid4().hex[:8]}"
    print(json.dumps(asyncio.run(_main(args)), indent=2, default=str))


if __name__ == "__main__":
    main()
