"""SQL for `loom.code_run_links`: which run produced which commit and pull request.

ReplacingMergeTree(version) on (org, repo_id, pr_number, namespace, run_id, sha),
partitioned by the month a key was first recorded. The key leads with `repo_id`, not the
namespace: the reads of a pull request's runs cross namespaces by repository, and tenant
isolation is applied after the read (`server/tasks/app/linked_runs.py`). A PR's runs are a
key prefix `(org, repo_id, pr_number)`; the resolver's pending scan is the prefix
`(org, repo_id, 0)` in the partitions of the last 30 days; a run's links are found through
the `run_id` bloom inside the repository prefix. Every read keeps `namespace` and `run_id`
in WHERE, where the bloom applies, since they follow a gap in the key.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any, TypedDict, cast

from server.code.domain.index.blame_range import MAX_UNMAPPED_COMMITS
from server.code.domain.run_links import PENDING_DAYS
from server.core.ch_writes import batched_insert_settings
from server.core.repo_base import query_all_sliced


class RunLinkRow(TypedDict):
    """One ``loom.code_run_links`` version (``RUN_LINK_COLUMNS``)."""

    org: str
    repo_id: str
    pr_number: int
    namespace: str
    run_id: str
    sha: str
    agent: str
    user_id: str
    session_id: str
    actor: str
    source_class: str
    client: str
    presence: str
    repo_name: str
    branch: str
    subject: str
    committed_at: datetime | None
    state: str
    source: str
    merged: bool
    merge_sha: str
    merged_at: datetime | None
    recorded_at: datetime
    resolved_at: datetime | None
    version: int


# Every DDL column, in DDL order.
RUN_LINK_COLUMNS: tuple[str, ...] = tuple(RunLinkRow.__annotations__)
# The select list of `for_prs` and `direct_for_shas`: one row per (PR, run), each column
# aggregated so that the answer is the same in every insert order. A trailer marker
# carries no actor, client or presence, so it never decides them: the first non-empty
# value by version, and presence `on` only when every other row of the run on the PR says
# so (`minIf` over no row is 0: a run linked by trailers alone reads `off`).
LINK_GROUP_COLUMNS = """pr_number, namespace, run_id,
       groupUniqArray(source) AS link_sources,
       argMinIf(actor, version, actor != '') AS link_actor,
       argMinIf(client, version, client != '') AS link_client,
       if(minIf(presence = 'on', source != 'trailer') = 1, 'on', 'off') AS link_presence"""
# not a setting: a call's shas and the run's markers come first; the resolver links the rest
RUN_LINKS_LIMIT = 1000
# not a setting: the runs docs tell clients `run.get` reads the run's oldest 500 links
FOR_RUN_LIMIT = 500
# not a setting: a page; the cursor carries the rest to the next pass
PENDING_BATCH = 500
# not a setting: a statement's pairs or PR numbers, a few hundred, have a handful of markers each
MARKERS_LIMIT = 5000
# not a setting: a call's PR numbers, at most 50 a history page, have a handful of runs each
PR_RUNS_LIMIT = 5000
# `code.why` passes a blame's unmapped commits: 25 runs a commit is room over the few each has
DIRECT_RUNS_LIMIT = 25 * MAX_UNMAPPED_COMMITS
# The pending scan's FINAL: every version of a key keeps its first `recorded_at`, so no key
# spans two partitions.
_PER_PARTITION_FINAL = {"do_not_merge_across_partitions_select_final": 1}


async def link_set(
    ch: Any, org: str, repo_id: str, ns: str, run_id: str, shas: Sequence[str], *, pending: bool
) -> list[dict[str, Any]]:
    """What `record` builds on, read by its caller under `own_write_reads()`, `moved`
    versions left out: the run's rows of `shas`, its PR markers and, with `pending`, its
    pending commits. Those come last, oldest first, so a run holding more than
    `RUN_LINKS_LIMIT` loses only its newest pending commits from the read, which the
    resolver links by the run's marker. A row `record` moves or replaces copies its texts,
    times and merge facts."""
    rows = await ch.query_all(
        f"""
        SELECT pr_number, sha, state, branch, subject, committed_at, source, merged,
               merge_sha, merged_at, recorded_at
        FROM loom.code_run_links FINAL
        PREWHERE org = {{org:String}} AND repo_id = {{repo_id:String}}
        WHERE namespace = {{ns:String}} AND run_id = {{rid:String}} AND state != 'moved'
          AND (sha = '' OR sha IN {{shas:Array(String)}}
               OR ({{pending:Bool}} AND state = 'pending'))
        ORDER BY sha != '' AND sha NOT IN {{shas:Array(String)}}, recorded_at, sha
        LIMIT {RUN_LINKS_LIMIT}
        """,
        params={
            "org": org,
            "repo_id": repo_id,
            "ns": ns,
            "rid": run_id,
            "shas": sorted(set(shas)),
            "pending": pending,
        },
    )
    return cast("list[dict[str, Any]]", rows)


async def for_run(ch: Any, org: str, ns: str, run_id: str, repo_id: str) -> list[dict[str, Any]]:
    """The run's links as `run.get` lists them, oldest first, `resolved_at` set on the
    rows the resolver wrote. With `repo_id` '' (a run with no live-state row left) the
    read spans the org's repositories through the `run_id` bloom."""
    repo = " AND repo_id = {repo_id:String}" if repo_id else ""
    rows = await ch.query_all(
        f"""
        SELECT repo_id, pr_number, sha, branch, subject, committed_at, state, source, merged,
               merge_sha, merged_at, recorded_at, resolved_at
        FROM loom.code_run_links FINAL
        PREWHERE org = {{org:String}}{repo}
        WHERE namespace = {{ns:String}} AND run_id = {{rid:String}} AND state != 'moved'
        ORDER BY recorded_at, pr_number, sha
        LIMIT {FOR_RUN_LIMIT}
        """,
        params={"org": org, "repo_id": repo_id, "ns": ns, "rid": run_id},
    )
    return cast("list[dict[str, Any]]", rows)


async def for_prs(ch: Any, org: str, repo_id: str, prs: Sequence[int]) -> list[dict[str, Any]]:
    """One row per (PR, run) linked to `prs` (`LINK_GROUP_COLUMNS`), in (PR, namespace,
    run) order. The numbers are bound a slice at a time, sorted, so the slices keep the
    order; each row depends on one number."""
    return await query_all_sliced(
        ch,
        f"""
        SELECT {LINK_GROUP_COLUMNS}
        FROM loom.code_run_links FINAL
        PREWHERE org = {{org:String}} AND repo_id = {{repo_id:String}}
             AND pr_number IN {{prs:Array(UInt32)}}
        WHERE state = 'linked'
        GROUP BY pr_number, namespace, run_id
        ORDER BY pr_number, namespace, run_id
        LIMIT {PR_RUNS_LIMIT}
        """,
        {"org": org, "repo_id": repo_id, "prs": sorted({int(n) for n in prs if int(n) > 0})},
        "prs",
    )


async def direct_for_shas(
    ch: Any, org: str, repo_id: str, shas: Sequence[str]
) -> list[dict[str, Any]]:
    """One row per run that pushed one of `shas` straight to the trunk
    (`LINK_GROUP_COLUMNS`, `pr_number` 0). A row sums several shas of one run, so the
    list is bound whole: a caller passes a blame's unmapped commits, at most
    `MAX_UNMAPPED_COMMITS` shas, one field."""
    if not shas:
        return []
    rows = await ch.query_all(
        f"""
        SELECT {LINK_GROUP_COLUMNS}
        FROM loom.code_run_links FINAL
        PREWHERE org = {{org:String}} AND repo_id = {{repo_id:String}} AND pr_number = 0
             AND sha IN {{shas:Array(String)}}
        WHERE state = 'direct'
        GROUP BY pr_number, namespace, run_id
        ORDER BY pr_number, namespace, run_id
        LIMIT {DIRECT_RUNS_LIMIT}
        """,
        params={"org": org, "repo_id": repo_id, "shas": sorted(set(shas))},
    )
    return cast("list[dict[str, Any]]", rows)


async def markers_for_runs(
    ch: Any, org: str, repo_id: str, pairs: Sequence[tuple[str, str]]
) -> list[dict[str, Any]]:
    """The PR markers (`sha = ''`) of the `(namespace, run_id)` pairs in the repository,
    with the merge time a trailer marker carries: a trailer marker an explicit one
    replaced reads as the explicit one. The pairs are bound a slice at a time, and each
    row depends on one pair."""
    return await query_all_sliced(
        ch,
        f"""
        SELECT pr_number, namespace, run_id, branch, source, merged_at
        FROM loom.code_run_links FINAL
        PREWHERE org = {{org:String}} AND repo_id = {{repo_id:String}}
        WHERE (namespace, run_id) IN {{pairs:Array(Tuple(String, String))}}
          AND sha = '' AND state = 'linked'
        LIMIT {MARKERS_LIMIT}
        """,
        {"org": org, "repo_id": repo_id, "pairs": list(pairs)},
        "pairs",
    )


async def markers_for_prs(
    ch: Any, org: str, repo_id: str, prs: Sequence[int]
) -> set[tuple[int, str, str]]:
    """`(pr_number, namespace, run_id)` of every run with a marker on one of `prs`. No
    FINAL: any version of a marker's key means the run has one. One page of a PR sync
    or one step of its walk, a few hundred numbers, one field."""
    if not prs:
        return set()
    rows = await ch.query_all(
        f"""
        SELECT DISTINCT pr_number, namespace, run_id FROM loom.code_run_links
        PREWHERE org = {{org:String}} AND repo_id = {{repo_id:String}}
             AND pr_number IN {{prs:Array(UInt32)}}
        WHERE sha = ''
        LIMIT {MARKERS_LIMIT}
        """,
        params={"org": org, "repo_id": repo_id, "prs": sorted({int(n) for n in prs})},
    )
    return {(int(r["pr_number"]), str(r["namespace"]), str(r["run_id"])) for r in rows or []}


async def pending(
    ch: Any, org: str, repo_id: str, after: tuple[datetime, str, str, str] | None
) -> list[dict[str, Any]]:
    """The repository's pending links recorded in the last `PENDING_DAYS`, oldest first, after
    the cursor `after` (`recorded_at`, namespace, run, sha), at most `PENDING_BATCH`.
    `recorded_at` is the same on every version of a key, so a key lives in one partition:
    FINAL merges each partition alone, which lets the `recorded_at` filter prune the read
    to the recent partitions (under a FINAL across partitions ClickHouse prunes none)."""
    at, ns, run_id, sha = after or (datetime(1970, 1, 1), "", "", "")
    rows = await ch.query_all(
        f"""
        SELECT namespace, run_id, sha, branch, committed_at, recorded_at, agent, user_id,
               session_id, actor, client, presence, repo_name, subject
        FROM loom.code_run_links FINAL
        PREWHERE org = {{org:String}} AND repo_id = {{repo_id:String}} AND pr_number = 0
             AND recorded_at >= now64(3) - toIntervalDay({{days:UInt32}})
        WHERE state = 'pending'
          AND (recorded_at, namespace, run_id, sha)
              > ({{after_at:DateTime64(3)}}, {{after_ns:String}}, {{after_run:String}},
                 {{after_sha:String}})
        ORDER BY recorded_at, namespace, run_id, sha
        LIMIT {PENDING_BATCH}
        """,
        params={
            "org": org,
            "repo_id": repo_id,
            "days": PENDING_DAYS,
            "after_at": at,
            "after_ns": ns,
            "after_run": run_id,
            "after_sha": sha,
        },
        settings=_PER_PARTITION_FINAL,
    )
    return cast("list[dict[str, Any]]", rows)


async def insert_links(ch: Any, rows: Sequence[RunLinkRow]) -> None:
    """Write the link versions in one insert, in the order given (a `moved` version after
    the row that resolves it), answered once they are readable."""
    if rows:
        await ch.insert(
            "loom.code_run_links", [dict(r) for r in rows], settings=batched_insert_settings()
        )
