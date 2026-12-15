"""loom.delete_version_checks: the check memory.delete_version owes after its tombstone.

One row per delete, written before the tombstone (`done = 0`) and again once the check
has run (`done = 1`). A row still at `done = 0` is a check that did not finish; the
delete_version_check worker runs it. Under Postgres the check is a job the tombstone's
commit inserts instead (`pg_delete_checks`): neither the delete nor the worker writes or
reads this table, the first boot under that authority carries the checks still owed
(`server.memory.app.delete_checks_boot`), and erasure still deletes rows an earlier build
left here until their TTL.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

from server.core.hashing import sha256_text
from server.core.repo_base import _CHClient, _default_client
from server.memory.store.rows import MemoryRow, memory_head_state
from server.memory.store.sql import _SEQUENTIAL, read_your_writes_enabled

TABLE = "loom.delete_version_checks"
# The table's sort key, each column with its parameter type: the order the boot's carry
# walks the owed checks in.
SORT_KEY = {
    "org": "String",
    "namespace": "String",
    "agent": "String",
    "user_id": "String",
    "session_id": "String",
    "memory_key": "String",
    "tombstone": "UInt64",
}
# The bound a page reads past, the last key of the page before: `{org:String}, ...`.
_PAST = ", ".join("{" + column + ":" + kind + "}" for column, kind in SORT_KEY.items())


# A check's identity, key and versions: what `record_delete_check` writes besides `done`.
_CHECK_COLUMNS = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "memory_key",
    "checked",
    "tombstone",
)


def checked_state_sha256(row: MemoryRow) -> str:
    """Bind recovery to the full checked state, including same-version collisions."""
    return sha256_text(json.dumps(memory_head_state(row), sort_keys=True, default=str))


async def record_delete_check(
    check: dict[str, Any], *, done: bool, ch: _CHClient | None = None
) -> None:
    """The row of `check` (the delete of `memory_key` at version `checked`, tombstoned at
    `tombstone`, under its identity), committed before the call returns."""
    ch = ch or _default_client()
    row = {k: check[k] for k in _CHECK_COLUMNS}
    row["checked"], row["tombstone"] = int(row["checked"]), int(row["tombstone"])
    row["done"] = 1 if done else 0
    row["checked_state_sha256"] = check.get("checked_state_sha256", "")
    await ch.insert(TABLE, [row], settings={"async_insert": 0, "wait_for_async_insert": 1})


async def find_delete_check(
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    session_id: str,
    memory_key: str,
    *,
    checked: int,
    ch: _CHClient | None = None,
) -> dict[str, Any] | None:
    """The newest check of a delete of this key at version `checked` under this identity,
    done or not, or None when no delete recorded one."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id, memory_key, checked, tombstone,
               checked_state_sha256, done
        FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND agent = {{agent:String}}
          AND user_id = {{uid:String}} AND session_id = {{sid:String}}
          AND memory_key = {{key:String}} AND checked = {{checked:UInt64}}
        ORDER BY tombstone DESC
        LIMIT 1
        {_SEQUENTIAL if read_your_writes_enabled() else ""}
        """,
        params={
            "org": org,
            "ns": namespace,
            "agent": agent,
            "uid": user_id,
            "sid": session_id,
            "key": memory_key,
            "checked": int(checked),
        },
    )
    return rows[0] if rows else None


async def pending_delete_checks(
    *, older_than_seconds: int, limit: int, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Checks still owed, oldest first, written at least `older_than_seconds` ago (so a
    delete still running its own check is left to it); at most `limit`."""
    ch = ch or _default_client()
    return await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id, memory_key, checked, tombstone,
               checked_state_sha256
        FROM {TABLE} FINAL
        WHERE done = 0 AND created_at <= now() - toIntervalSecond({{age:UInt32}})
        ORDER BY created_at
        LIMIT {{limit:UInt32}}
        {_SEQUENTIAL if read_your_writes_enabled() else ""}
        """,
        params={"age": int(older_than_seconds), "limit": int(limit)},
    )


async def owed_after(
    after: Sequence[Any] | None, *, limit: int, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Up to `limit` checks still owed whose sort key (`SORT_KEY`) is past `after`, the last
    key of the page before (None for the first page), in that order: a walk of the pages
    reads each check once."""
    ch = ch or _default_client()
    sort_key = ", ".join(SORT_KEY)
    params: dict[str, Any] = {"limit": int(limit)}
    past = ""
    if after is not None:
        params.update(zip(SORT_KEY, after, strict=True))
        past = f"AND ({sort_key}) > ({_PAST})"
    # Always sequential: a replica behind would leave out checks no later read carries.
    return await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id, memory_key, checked, tombstone,
               checked_state_sha256
        FROM {TABLE} FINAL
        WHERE done = 0 {past}
        ORDER BY {sort_key}
        LIMIT {{limit:UInt32}}
        {_SEQUENTIAL}
        """,
        params=params,
    )
