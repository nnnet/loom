"""The ClickHouse statements of the first Postgres-authority boot's task copy
(`server/tasks/app/tasks_boot.py`): the plan's sizes, each chunk's duplicate keys and
pages, and the finish's truncate of the lease KeeperMap and read of the highest stamp.
Each read runs under the step's `sequential_reads()`."""

from __future__ import annotations

from typing import Any

from server.tasks.store.repo import TASK_COLS
from server.tasks.store.rows import TaskRow

_ONE_INBOX = "org = {org:String} AND inbox = {inbox:String}"


async def inbox_sizes(ch: Any) -> list[dict[str, Any]]:
    """The row versions each (org, inbox) holds, over the key's two leading columns."""
    rows: list[dict[str, Any]] = await ch.query_all(
        "SELECT org, inbox, count() AS n FROM loom.tasks GROUP BY org, inbox"
    )
    return rows


async def duplicate_keys(ch: Any, org: str, inbox: str) -> dict[tuple[str, str], str]:
    """Each (poster, idempotency key) more than one live task of the inbox holds, with the
    id of the task that keeps it: the first by (created_at, task_id), the one a create
    under the key answers with."""
    rows = await ch.query_all(
        "SELECT from_subject, idempotency_key, "
        "toString(argMin(task_id, (created_at, task_id))) AS keeper "
        f"FROM loom.tasks FINAL WHERE {_ONE_INBOX} AND is_deleted = 0 "
        "AND idempotency_key != '' GROUP BY from_subject, idempotency_key HAVING count() > 1",
        params={"org": org, "inbox": inbox},
    )
    return {(r["from_subject"], r["idempotency_key"]): r["keeper"] for r in rows}


async def page(
    ch: Any,
    org: str,
    inbox: str,
    *,
    lo: str | None,
    hi: str | None,
    after: str | None,
    limit: int,
) -> list[TaskRow]:
    """Up to `limit` live tasks of the inbox in [lo, hi) past `after`, in ClickHouse's
    task_id order: a key range of (org, inbox, task_id), None for no bound."""
    params: dict[str, Any] = {"org": org, "inbox": inbox, "limit": int(limit)}
    bounds = ""
    for name, op, value in (("lo", ">=", lo), ("hi", "<", hi), ("after", ">", after)):
        if value is not None:
            bounds += f" AND task_id {op} {{{name}:UUID}}"
            params[name] = value
    rows: list[TaskRow] = await ch.query_all(
        f"SELECT {TASK_COLS} FROM loom.tasks FINAL WHERE {_ONE_INBOX}{bounds} "
        "AND is_deleted = 0 ORDER BY task_id LIMIT {limit:UInt32}",
        params=params,
    )
    return rows


async def truncate_task_leases(ch: Any) -> None:
    """Every key of the lease KeeperMap dropped, in one statement; nothing when it does not
    exist (002 records itself applied on a server whose Keeper refused its CREATE). Not an
    `ALTER` mutation: Keeper deletes the keys."""
    await ch.execute("TRUNCATE TABLE IF EXISTS loom.task_leases")


async def highest_stamp(ch: Any) -> int:
    """The highest task version and task event seq ClickHouse holds; 0 for none."""
    row = await ch.query_one(
        "SELECT greatest((SELECT max(version) FROM loom.tasks), "
        "(SELECT max(seq) FROM loom.task_events)) AS high"
    )
    return int(row["high"] or 0) if row else 0
