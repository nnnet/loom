"""SQL for `loom.run_intents`: what each run is changing, one row per (run, path, symbol,
source, kind) and principal that reported it.

AggregatingMergeTree on (org, repo_id, path, symbol, namespace, run_id, source, kind,
actor), partitioned by the day of `last_seen` and expiring 30 days after it. A repeated
report merges into its key: `first_seen` keeps the earliest, `last_seen` the latest. Two
principals' reports of one key stay two rows, so a user erasure by `actor` finds every
row a person wrote. Reads group by the key without `actor`, with the columns' own
functions: the table's FINAL written out so the merged values can be read, every
principal's rows of a key read as one. The key leads with `repo_id`: every overlap
question is "the rows on these files" or "the rows of these unresolved symbols of this
repository", whatever the namespace, and the reader's tier is applied after the read.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.core.ch_params import chunks
from server.core.ch_writes import batched_insert_settings
from server.core.repo_base import query_all_sliced
from server.tasks.store.rows import RunIntentRow

# Every DDL column, in DDL order.
RUN_INTENT_COLUMNS: tuple[str, ...] = (
    "org",
    "repo_id",
    "path",
    "symbol",
    "namespace",
    "run_id",
    "source",
    "kind",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "source_class",
    "branch",
    "summary",
    "subagent",
    "first_seen",
    "last_seen",
)
# The rows one overlap statement returns for one slice of its bound list, the most recently
# seen first: a cut leaves out the slice's keys seen least recently, and is reported.
OVERLAP_ROWS = 5_000  # not a setting: bounds the hook path's read
# The keys run.get lists for one run, the most recently seen first.
RUN_INTENTS_LIMIT = 500  # not a setting: run.get's bound

# Another run's rows on the bound keys, of the runs that are live: active in their live
# state and active within `live_s`. The live set is read by `run_state`'s key from the runs
# that hold rows on these keys, not from `run_state` by repository: another run's radius
# rows are keyed by the calling file's repository, which can be a group member other than
# the repository that run works in. `namespace` and `run_id` are the same in every
# version, so they sit in PREWHERE under FINAL; `status` and `last_activity_at` change.
# A key's `summary` is that of its row seen last, not `anyLast`: a key reported on two days
# sits in two partitions that never merge, and unmerged rows come in no fixed order.
_OVERLAP_SQL = """
SELECT repo_id, path, symbol, namespace, run_id, kind, source,
       argMax(summary, last_seen) AS o_summary, max(last_seen) AS seen_last
FROM loom.run_intents
PREWHERE {arm}
WHERE NOT (namespace = {{ns:String}} AND run_id = {{rid:String}})
  AND (namespace, run_id) IN (
      SELECT namespace, run_id FROM loom.run_state FINAL
      PREWHERE org = {{org:String}} AND (namespace, run_id) IN (
          SELECT DISTINCT namespace, run_id FROM loom.run_intents PREWHERE {arm})
      WHERE status = 'active'
        AND last_activity_at >= now64(3) - toIntervalSecond({{live_s:UInt32}}))
GROUP BY repo_id, path, symbol, namespace, run_id, kind, source
ORDER BY seen_last DESC, repo_id, path, symbol, namespace, run_id, kind, source
LIMIT {limit}
"""
# Files: the exact (repo_id, path) pairs the call's rows hold, never every bound path in
# every bound repository, whose rows could never meet the call's.
_BY_FILE = _OVERLAP_SQL.format(
    arm="org = {org:String} AND (repo_id, path) IN {files:Array(Tuple(String, String))}",
    limit=OVERLAP_ROWS,
)
# Unresolved symbols: path '' holds a symbol no code index placed in a file. A run's
# symbol rows are all in its own repository, and a symbol meets only in the same one, so
# a group member's rows are never read to share this statement's limit.
_BY_SYMBOL = _OVERLAP_SQL.format(
    arm="org = {org:String} AND repo_id = {repo_id:String} "
    "AND path = '' AND symbol IN {symbols:Array(String)}",
    limit=OVERLAP_ROWS,
)
# One run's keys, the most recently seen first, in one repository or, with no repository
# prefix, in all of them: a key is its repository's, so one path in two repositories is
# two keys.
_FOR_RUN_SQL = """
SELECT repo_id, path, symbol, source, kind,
       min(first_seen) AS seen_first, max(last_seen) AS seen_last
FROM loom.run_intents
PREWHERE org = {{org:String}}{repo}
WHERE namespace = {{ns:String}} AND run_id = {{rid:String}}
GROUP BY repo_id, path, symbol, source, kind
ORDER BY seen_last DESC, repo_id, path, symbol, source, kind
LIMIT {{lim:UInt32}}
"""
_FOR_RUN_IN_REPO = _FOR_RUN_SQL.format(repo=" AND repo_id = {repo_id:String}")
_FOR_RUN_ANY_REPO = _FOR_RUN_SQL.format(repo="")

# The keys one contested statement returns: a statement that returns this many was cut.
CONTESTED_ROWS = 5_000  # not a setting: bounds the board's read, as OVERLAP_ROWS does
# One row a run: a slice of runs holds fewer than this (about 2,500 of the shortest ids
# and repository ids in 64 KiB), so a slice is never cut short.
PATH_COUNT_ROWS = 10_000  # not a setting: derived from FIELD_BYTES, one row a run
PATH_SAMPLE = 10  # not a setting: the files a listed run names
# The board's live runs: in the bound repositories, active, and of a namespace the call
# reads, or (the presence arm, only while presence is not off) of another namespace with
# presence on and activity within `live_s`. Status, repository, presence and activity
# are a row's newest, so they apply after FINAL.
_LIVE_WHERE = """WHERE repo_id IN {{repo_ids:Array(String)}} AND status = 'active'
      AND (has({{nss:Array(String)}}, namespace){presence_arm})"""
_PRESENCE_ARM = """
           OR (presence = 'on'
               AND last_activity_at >= now64(3) - toIntervalSecond({live_s:UInt32}))"""
# The live set itself, inline in each statement: it can hold more pairs than one bound
# field, and a count of the runs on a key needs all of it at once, so it is never bound.
_LIVE_PAIRS = """(SELECT namespace, run_id FROM loom.run_state FINAL
      PREWHERE org = {{org:String}} {live_where})"""
# The oldest start in the live set: every intent row of a live run was written after it
# began, so no row before it is read, and the day partitions before it are skipped. With
# no live run it is now, and no part is read (`min` over no row would be the epoch).
_LIVE_SINCE = """(SELECT ifNull(minOrNull(started_at), now64(3)) FROM loom.run_state FINAL
      PREWHERE org = {{org:String}} {live_where})"""
# The keys two live runs or more hold, each with every live run's row on it: files
# (any row with a path) and symbols (symbol rows). No FINAL: the grouped columns are the
# key, so the count of runs is exact over unmerged rows.
_CONTESTED_SQL = """
SELECT repo_id, {key} AS k, groupUniqArray((namespace, run_id, kind, {other})) AS hits
FROM loom.run_intents
PREWHERE org = {{org:String}} AND repo_id IN {{repo_ids:Array(String)}}
     AND last_seen >= {live_since}
WHERE (namespace, run_id) IN {live_pairs} AND {arm}
GROUP BY repo_id, {key}
HAVING uniqExact(namespace, run_id) >= 2
LIMIT {limit}
"""
# Each listed run's count of files in its own repository and a sample of them, from its
# path rows: a run that reported files in another repository too counts only its own.
_PATH_COUNTS_SQL = f"""
SELECT namespace, run_id, uniqExact(path) AS n, groupUniqArray({PATH_SAMPLE})(path) AS sample
FROM loom.run_intents
PREWHERE org = {{org:String}} AND repo_id IN {{repo_ids:Array(String)}}
     AND last_seen >= {{since:DateTime64(3)}}
WHERE (namespace, run_id, repo_id) IN {{runs:Array(Tuple(String, String, String))}}
  AND kind = 'path'
GROUP BY namespace, run_id
LIMIT {PATH_COUNT_ROWS}
"""


def _contested_sql(axis: str, presence_arm: bool) -> str:
    """The contested statement of `axis` (`path` or `symbol`), with the live set's
    presence arm when `presence_arm`."""
    where = _LIVE_WHERE.format(presence_arm=_PRESENCE_ARM if presence_arm else "")
    live = {"live_where": where}
    key, other, arm = (
        ("path", "symbol", "path != ''")
        if axis == "path"
        else ("symbol", "path", "kind = 'symbol' AND symbol != ''")
    )
    return _CONTESTED_SQL.format(
        key=key,
        other=other,
        arm=arm,
        live_since=_LIVE_SINCE.format(**live),
        live_pairs=_LIVE_PAIRS.format(**live),
        limit=CONTESTED_ROWS,
    )


async def insert(ch: Any, rows: Sequence[RunIntentRow]) -> None:
    """Write intent rows, answered once they are readable: the overlap read that follows
    reads them."""
    if rows:
        await ch.insert(
            "loom.run_intents", [dict(r) for r in rows], settings=batched_insert_settings()
        )


async def overlap_hits(
    ch: Any,
    org: str,
    repo_id: str,
    files: Sequence[tuple[str, str]],
    symbols: Sequence[str],
    *,
    ns: str,
    run_id: str,
    live_s: int = 3600,
) -> tuple[list[dict[str, Any]], bool]:
    """The live runs' rows on `files` (`(repo_id, path)` pairs) and on the unresolved
    `symbols` of the run's repository `repo_id`, other than run `(ns, run_id)`'s, one row
    a key, and whether a slice of a statement reached its `OVERLAP_ROWS`. The two
    statements run concurrently, each binding its list a slice at a time: every row is
    grouped by a key that holds its sliced value."""
    base = {"org": org, "ns": ns, "rid": run_id, "live_s": live_s}
    (by_file, files_cut), (by_symbol, symbols_cut) = await asyncio.gather(
        _sliced(ch, _BY_FILE, base, "files", files),
        _sliced(ch, _BY_SYMBOL, base | {"repo_id": repo_id}, "symbols", symbols),
    )
    return by_file + by_symbol, files_cut or symbols_cut


async def _sliced(
    ch: Any, sql: str, params: dict[str, Any], key: str, values: Sequence[Any]
) -> tuple[list[dict[str, Any]], bool]:
    """`sql` with `values` bound as `key` a slice at a time: every slice's rows, and
    whether one slice reached `OVERLAP_ROWS`. Each slice keeps its own most recently seen
    keys, so a cut is judged per slice, never on the rows of all of them."""
    rows: list[dict[str, Any]] = []
    cut = False
    for part in chunks(values):
        got = await ch.query_all(sql, params | {key: part})
        rows += got
        cut = cut or len(got) >= OVERLAP_ROWS
    return rows, cut


async def for_run(
    ch: Any, org: str, repo_id: str, ns: str, run_id: str, *, limit: int = RUN_INTENTS_LIMIT
) -> list[dict[str, Any]]:
    """Run `(ns, run_id)`'s intents in repository `repo_id`, one row a key with its
    `repo_id`, the most recently seen first: the repository prefix, then the `run_id`
    bloom index. A run's radius rows keyed by a group member's repository are not among
    them. With `repo_id` '' (the run's live state, expired or never written, names no
    repository), its intents in every repository: the bloom index alone skips other
    runs' granules."""
    params = {"org": org, "ns": ns, "rid": run_id, "lim": limit}
    if not repo_id:
        return list(await ch.query_all(_FOR_RUN_ANY_REPO, params))
    return list(await ch.query_all(_FOR_RUN_IN_REPO, params | {"repo_id": repo_id}))


async def contested(
    ch: Any,
    org: str,
    repo_ids: Sequence[str],
    nss: Sequence[str],
    *,
    presence_arm: bool,
    live_within_s: int = 3600,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[str]]:
    """The files and the symbols of `repo_ids` that two live runs or more hold, each with
    its `hits`, every live run's `(namespace, run_id, kind, symbol)` on a file and
    `(namespace, run_id, kind, path)` on a symbol, and the causes of a cut. A live run is
    active, of a namespace of `nss` or, with `presence_arm`, of any namespace with
    presence on and activity within `live_within_s`. The two statements run concurrently,
    each holding the live set as a subquery; a statement that returns `CONTESTED_ROWS`
    keys adds `contested_paths_cut` or `contested_symbols_cut`."""
    params = {"org": org, "repo_ids": list(repo_ids), "nss": list(nss), "live_s": live_within_s}
    paths, symbols = await asyncio.gather(
        ch.query_all(_contested_sql("path", presence_arm), params),
        ch.query_all(_contested_sql("symbol", presence_arm), params),
    )
    causes = [
        cause
        for cause, rows in (("contested_paths_cut", paths), ("contested_symbols_cut", symbols))
        if len(rows) >= CONTESTED_ROWS
    ]
    return list(paths), list(symbols), causes


async def path_counts(
    ch: Any, org: str, runs: Sequence[tuple[str, str, str]], *, since: datetime
) -> list[dict[str, Any]]:
    """Each run of `runs` (`(namespace, run_id, repo_id)`) that reported files in its
    repository `repo_id` since `since`: how many (`n`) and up to `PATH_SAMPLE` of them
    (`sample`). The runs are bound a slice at a time, and each row depends on one run;
    their repositories, at most one a run, bind whole for the key prefix."""
    repo_ids = sorted({repo_id for _, _, repo_id in runs})
    return await query_all_sliced(
        ch,
        _PATH_COUNTS_SQL,
        {"org": org, "repo_ids": repo_ids, "runs": list(runs), "since": since},
        "runs",
    )
