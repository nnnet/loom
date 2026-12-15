"""SQL for questions: tasks of kind `question` in `questions-` inboxes of `loom.tasks`.

`inbox LIKE 'questions-%'` is a prefix of the sort key `(org, inbox, task_id)`, so each
statement reads question inboxes only; a read by namespace reads only the question
inboxes the namespace owns. A question's `kind`, `inbox`, `namespace` and the `q_`
columns computed from its brief are the same in every version of the row
(`server.tasks.domain.questions`): they sit in PREWHERE under FINAL, and `status` and
`is_deleted`, which change, are filtered after it.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, cast

from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.tasks.store.repo import TASK_COLS
from server.tasks.store.rows import OpenCountRow, OpenQuestionRow, QuestionCountRow, TaskRow

# The rows `question_counts` answers: one per (namespace, inbox, for_me).
COUNT_ROWS = 1000  # not a setting: a bound on one statement, not a knob
# The rows an `open_counts_by_run` slice answers: one per run and question namespace, so
# at most six per run that holds a bound id, in any namespace (a run holds at most six
# open questions: five, and one more after a race). `run.active` binds at most 5,000 ids
# (`FLEET_ROWS`), so the bound holds three runs of each id with questions in six
# namespaces each, and a run's questions mostly wait in its own namespace, one row. A
# cut, with no ORDER BY, would drop arbitrary runs' rows.
OPEN_COUNT_ROWS = 100_000  # not a setting: six rows a run, at the fleet read's 5,000 ids

# The statements filtered by the `q_run_id` bloom index skip granules exactly: a skipped
# granule holds no version of a matching question, because every version of a question
# carries the run its brief named. So FINAL over the kept granules picks the row it would
# pick over all of them, and the exact mode's re-read of intersecting ranges is not needed.
_RUN_FILTER = (
    "PREWHERE org = {org:String} AND inbox LIKE 'questions-%' AND kind = 'question' "
    "AND q_run_namespace = {run_ns:String} AND q_run_id = {rid:String} "
)
_BLOOM_EXACT_OFF = "SETTINGS use_skip_indexes_if_final_exact_mode = 0"

# The question inboxes the namespaces `nss` own: a question's namespace is its inbox's
# owner, so a read by namespace reads these inboxes' sort-key ranges, not the question
# history of the whole org. An inbox's owner never changes (`inbox.register` refuses
# another one), so any version of its row names it and the read needs no FINAL.
_OWNED_INBOXES = (
    "inbox IN (SELECT inbox FROM loom.task_inboxes WHERE org = {org:String} "
    "AND inbox LIKE 'questions-%' AND owner_namespace IN {nss:Array(String)})"
)


async def open_for_run(
    org: str, run_ns: str, run_id: str, *, limit: int, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The open questions a run asked, oldest first: `task_id` and `title`."""
    ch = ch or _default_client()
    return await ch.query_all(
        "SELECT task_id, title FROM loom.tasks FINAL "
        f"{_RUN_FILTER}"
        "WHERE status = 'blocked' AND is_deleted = 0 "
        "ORDER BY created_at, task_id LIMIT {limit:UInt32} "
        f"{_BLOOM_EXACT_OFF}",
        params={"org": org, "run_ns": run_ns, "rid": run_id, "limit": int(limit)},
    )


async def for_run(
    org: str, run_ns: str, run_id: str, *, limit: int = 50, ch: _CHClient | None = None
) -> list[TaskRow]:
    """Every question a run asked, newest first, with the person it is for."""
    ch = ch or _default_client()
    return cast(
        "list[TaskRow]",
        await ch.query_all(
            f"SELECT {TASK_COLS}, q_addressed_to FROM loom.tasks FINAL "
            f"{_RUN_FILTER}"
            "WHERE is_deleted = 0 "
            "ORDER BY created_at DESC, task_id LIMIT {limit:UInt32} "
            f"{_BLOOM_EXACT_OFF}",
            params={"org": org, "run_ns": run_ns, "rid": run_id, "limit": int(limit)},
        ),
    )


async def open_counts_by_run(
    org: str, run_ids: Sequence[str], *, concurrency: int = 1, ch: _CHClient | None = None
) -> list[OpenCountRow]:
    """The open questions of the runs `run_ids` names, one row per asking run and
    namespace the questions wait in (a question asked with `to` waits in its inbox owner's
    namespace): how many, when the oldest was asked, and that question's id and inbox,
    ties broken by id. A run of the same id in another namespace answers rows too, so a
    caller matches each row by `(run_ns, rid)`. The ids are bound a slice at a time, and
    the grouping holds the run id, so a slice never splits a run's count."""
    return cast(
        "list[OpenCountRow]",
        await query_all_sliced(
            ch or _default_client(),
            "SELECT q_run_namespace AS run_ns, q_run_id AS rid, namespace, count() AS n, "
            "min(created_at) AS oldest, "
            "argMin((toString(task_id), inbox), (created_at, task_id)) AS oldest_q "
            "FROM loom.tasks FINAL "
            "PREWHERE org = {org:String} AND inbox LIKE 'questions-%' AND kind = 'question' "
            "AND q_run_id IN {run_ids:Array(String)} "
            "WHERE status = 'blocked' AND is_deleted = 0 "
            "GROUP BY run_ns, rid, namespace "
            f"LIMIT {OPEN_COUNT_ROWS} "
            f"{_BLOOM_EXACT_OFF}",
            {"org": org, "run_ids": sorted(set(run_ids))},
            "run_ids",
            concurrency=concurrency,
        ),
    )


async def open_for_namespace(
    org: str, ns: str, me: Sequence[str], *, limit: int, ch: _CHClient | None = None
) -> list[OpenQuestionRow]:
    """The open questions of a namespace for `me` (the caller's principal spellings) or
    for anyone, oldest first, at most `limit`; no title and no brief. A caller that
    counts them reads one row past its cap: the length is the count, a floor past it."""
    ch = ch or _default_client()
    return cast(
        "list[OpenQuestionRow]",
        await ch.query_all(
            "SELECT task_id, inbox, from_agent, q_addressed_to AS addressed, created_at "
            "FROM loom.tasks FINAL "
            f"PREWHERE org = {{org:String}} AND {_OWNED_INBOXES} AND kind = 'question' "
            "AND namespace = {ns:String} "
            "WHERE status = 'blocked' AND is_deleted = 0 "
            "AND (q_addressed_to = '' OR has({me:Array(String)}, q_addressed_to)) "
            "ORDER BY created_at, task_id LIMIT {limit:UInt32}",
            params={"org": org, "ns": ns, "nss": [ns], "me": list(me), "limit": int(limit)},
        ),
    )


async def question_counts(
    org: str, nss: Sequence[str], me: Sequence[str], *, ch: _CHClient | None = None
) -> list[QuestionCountRow]:
    """Open questions per namespace, inbox and whether they are for `me` or anyone."""
    if not nss:
        return []
    ch = ch or _default_client()
    return cast(
        "list[QuestionCountRow]",
        await ch.query_all(
            "SELECT namespace, inbox, "
            "(q_addressed_to = '' OR has({me:Array(String)}, q_addressed_to)) AS for_me, "
            "count() AS n, min(created_at) AS oldest "
            "FROM loom.tasks FINAL "
            f"PREWHERE org = {{org:String}} AND {_OWNED_INBOXES} AND kind = 'question' "
            "AND namespace IN {nss:Array(String)} "
            "WHERE status = 'blocked' AND is_deleted = 0 "
            "GROUP BY namespace, inbox, for_me "
            "ORDER BY namespace, inbox, for_me LIMIT {limit:UInt32}",
            params={"org": org, "nss": list(nss), "me": list(me), "limit": COUNT_ROWS},
        ),
    )
