"""SQL for `loom.run_state`: one row per run begun with run.begin, the run's live state.

ReplacingMergeTree(version) on (org, namespace, run_id). Every write is a whole row with
an explicit version (docs/architecture/run-coordination.md#the-version-rule): the DDL
default is ClickHouse's clock, and a second clock would let a late report undo a begin or
a close, so `insert_state` refuses a row without one. A read that a write is based on runs
under the caller's `own_write_reads()`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, cast

from server.core.ch_writes import batched_insert_settings
from server.core.repo_base import query_all_sliced
from server.tasks.store.rows import RunStateRow

# Every DDL column, in DDL order, version last.
RUN_STATE_COLUMNS: tuple[str, ...] = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "run_id",
    "actor",
    "source_class",
    "client",
    "repo_id",
    "repo_name",
    "branch",
    "head_sha",
    "base_commit",
    "task_id",
    "task_inbox",
    "status",
    "closed_at",
    "presence",
    "turn_open",
    "turn_changed_at",
    "waiting",
    "waiting_since",
    "signal_seq",
    "live_signal_at",
    "last_activity_at",
    "doing",
    "last_action",
    "started_at",
    "updated_at",
    "version",
)
_SELECT = ", ".join(RUN_STATE_COLUMNS)
# What a run shown only as presence keeps of its live-state row once its tier is known:
# the facts its presence fields and its state are built from, never its free text
# (`doing`, `last_action`), its task, its commits, or its user and session.
PRESENCE_STATE_COLUMNS: tuple[str, ...] = (
    "org",
    "namespace",
    "agent",
    "run_id",
    "actor",
    "client",
    "repo_id",
    "repo_name",
    "branch",
    "status",
    "closed_at",
    "presence",
    "turn_open",
    "turn_changed_at",
    "waiting",
    "waiting_since",
    "live_signal_at",
    "last_activity_at",
    "started_at",
)
# A `states_of` slice holds at most about 5,400 pairs (64 KiB of the shortest ids), so a
# slice is never cut short by its LIMIT.
STATES_LIMIT = 10_000  # not a setting: derived from FIELD_BYTES, one row a pair
# The runs `namespace_states` answers at most: five times the 1,000 active runs a
# namespace is sized for. It reads one row more, which tells a caller the list was cut.
FLEET_ROWS = 5_000  # not a setting: the fleet read's scale bound, which its budget prices
# The active runs of other namespaces `repo_states` answers at most, read through the
# `repo_id` bloom index of the whole org. It reads one row more, which tells a caller the
# list was cut.
PRESENCE_ROWS = 2_000  # not a setting: the presence read's scale bound, priced by its shape
# The optional filters of `namespace_states` and `repo_states`, each a fixed fragment over
# its own parameter, kept when the caller sends a value. They apply after FINAL, to the
# run's newest row: a run's task and repository change as it reports.
_FLEET_FILTERS = {
    "task_id": "AND task_id = {task_id:String}",
    "clients": "AND client IN {clients:Array(String)}",
    "actors": "AND actor IN {actors:Array(String)}",
    "repo_ids": "AND repo_id IN {repo_ids:Array(String)}",
}


async def fetch_state(ch: Any, org: str, ns: str, run_id: str) -> RunStateRow | None:
    """The run's newest live-state row; None when it has none. A caller that writes after
    it reads under `own_write_reads()`."""
    row = await ch.query_one(
        f"""
        SELECT {_SELECT} FROM loom.run_state FINAL
        PREWHERE org = {{org:String}} AND namespace = {{ns:String}} AND run_id = {{rid:String}}
        LIMIT 1
        """,
        params={"org": org, "ns": ns, "rid": run_id},
    )
    return cast("RunStateRow | None", row)


async def states_of(
    ch: Any, org: str, pairs: Sequence[tuple[str, str]], *, live_within_s: int = 0
) -> list[RunStateRow]:
    """The live-state rows of the `(namespace, run_id)` pairs; with `live_within_s`, only
    those of active runs with activity in that many seconds. The pairs are bound a slice at
    a time, and each row depends on one pair."""
    rows = await query_all_sliced(
        ch,
        f"""
        SELECT {_SELECT} FROM loom.run_state FINAL
        PREWHERE org = {{org:String}}
             AND (namespace, run_id) IN {{pairs:Array(Tuple(String, String))}}
        WHERE {{live:UInt32}} = 0
           OR (status = 'active'
               AND last_activity_at >= now64(3) - toIntervalSecond({{live:UInt32}}))
        LIMIT {STATES_LIMIT}
        """,
        {"org": org, "pairs": list(pairs), "live": int(live_within_s)},
        "pairs",
    )
    return cast("list[RunStateRow]", rows)


async def namespace_states(
    ch: Any,
    org: str,
    namespaces: Sequence[str],
    *,
    closed_within_s: int = 0,
    task_id: str = "",
    clients: Sequence[str] = (),
    actors: Sequence[str] = (),
    repo_ids: Sequence[str] = (),
) -> list[RunStateRow]:
    """The live-state rows of the namespaces' active runs, and of the runs closed in the
    last `closed_within_s` seconds, newest activity first, at most `FLEET_ROWS` + 1. Each
    filter given keeps the runs of that task, those clients, those actors or those
    repository ids. Status and close time are a row's newest, so both apply after FINAL:
    a run closed and begun again reads active. Every list is bounded by its wire field (20
    namespaces, 10 clients, 20 actors or the caller's spellings, 10 repository ids), so
    each binds as one field."""
    given: dict[str, Any] = {
        "task_id": task_id,
        "clients": list(clients),
        "actors": list(actors),
        "repo_ids": list(repo_ids),
    }
    bound = {name: value for name, value in given.items() if value}
    filters = "\n".join(_FLEET_FILTERS[name] for name in bound)
    rows = await ch.query_all(
        f"""
        SELECT {_SELECT} FROM loom.run_state FINAL
        PREWHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}}
        WHERE (status = 'active'
               OR ({{closed_within:UInt32}} > 0
                   AND closed_at >= now64(3) - toIntervalSecond({{closed_within:UInt32}})))
        {filters}
        ORDER BY last_activity_at DESC
        LIMIT {FLEET_ROWS + 1}
        """,
        params={
            "org": org,
            "nss": list(namespaces),
            "closed_within": int(closed_within_s),
            **bound,
        },
    )
    return cast("list[RunStateRow]", rows)


async def repo_states(
    ch: Any,
    org: str,
    repo_ids: Sequence[str],
    *,
    exclude_nss: Sequence[str],
    clients: Sequence[str] = (),
    actors: Sequence[str] = (),
) -> list[RunStateRow]:
    """The live-state rows of the active runs in `repo_ids` whose person chose presence,
    in every namespace of the org but `exclude_nss`, newest activity first, at most
    `PRESENCE_ROWS` + 1. `clients` and `actors` keep those runs alone. The org's rows are
    read through the `repo_id` bloom index; repository, presence and status are a row's
    newest, so they apply after FINAL. Every list is bounded by its wire field (10
    repository ids or the caller's own runs' few, 20 namespaces, 10 clients, 20 actors),
    so each binds as one field. Each row is whole: a run of a namespace the caller reads
    is listed in full, and the caller keeps of every other one its
    `PRESENCE_STATE_COLUMNS` alone, once its tier is known."""
    given: dict[str, Any] = {"clients": list(clients), "actors": list(actors)}
    bound = {name: value for name, value in given.items() if value}
    filters = "\n".join(_FLEET_FILTERS[name] for name in bound)
    rows = await ch.query_all(
        f"""
        SELECT {_SELECT} FROM loom.run_state FINAL
        PREWHERE org = {{org:String}} AND NOT has({{nss:Array(String)}}, namespace)
        WHERE repo_id IN {{repo_ids:Array(String)}} AND presence = 'on' AND status = 'active'
        {filters}
        ORDER BY last_activity_at DESC
        LIMIT {PRESENCE_ROWS + 1}
        """,
        params={"org": org, "repo_ids": list(repo_ids), "nss": list(exclude_nss), **bound},
    )
    return cast("list[RunStateRow]", rows)


async def insert_state(ch: Any, row: Mapping[str, Any]) -> None:
    """Write one live-state version, answered once it is readable. ValueError for a row
    without `version`: the DDL default is a second clock."""
    if "version" not in row:
        raise ValueError("a run_state row carries its version (run-coordination.md)")
    await ch.insert("loom.run_state", [dict(row)], settings=batched_insert_settings())
