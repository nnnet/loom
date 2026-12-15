"""The ClickHouse reads of the boot's copy of the learnings queue a ClickHouse-only build
left (`server/memory/app/learnings_boot.py`): the namespaces that hold its rows, then each
namespace's supporters and candidates a page at a time, in key order.

Every read is sequentially consistent. The copy runs once, so a row a lagging replica has
not fetched yet would never be copied, and a page must see every delete an erasure made
in ClickHouse before it, which the erasure's order (ClickHouse, then Postgres) rests on.

The driver hands a String that is not UTF-8 over as the hex of its bytes. So a key column
is read as its hex, which the next page starts past and `key_text` decodes, and every
other text column through `_text`, which reads such bytes as a NUL: Postgres can store
neither, and the copy stores both blank and counts them (`pg_learnings._blanked`)."""

from __future__ import annotations

from typing import Any

from server.core import pg
from server.core.ch import sequential_reads
from server.core.key_range import after_key_params, after_key_sql
from server.core.repo_base import _CHClient, _default_client

# Namespaces one page of the listing names.
NAMESPACES_PAGE = 500  # not a setting: a page of keys, not of rows
# A supporter's quotes are at most 200 and 400 characters (`assistant_rules`).
SUPPORTERS_PAGE = 2000  # not a setting: a page of the one-time copy
CANDIDATES_PAGE = 500  # not a setting: a page of the one-time copy

_SUPPORTER_KEY = ("candidate_id", "user_id", "session_id")
_CANDIDATE_TEXT = (
    "memory_key",
    "memory_type",
    "proposed_value",
    "rationale",
    "decided_by",
    "decision_reason",
    "source_kind",
    "seeded_from_msg_id",
    "seeded_from_thread_id",
    "agent",
    "source_resource_id",
    "evidence",
)


def _text(expr: str) -> str:
    """`expr`, or a NUL where its bytes are not UTF-8. A NULL stays NULL: `if` takes the
    NULL that `NOT isValidUTF8(NULL)` gives as false."""
    return f"if(NOT isValidUTF8({expr}), '\\0', {expr})"


_CANDIDATE_COLUMNS = ", ".join(
    [
        "candidate_id",
        "supporter_count",
        "confidence_avg",
        "status",
        "proposed_at",
        "decided_at",
        "version",
        f"arrayMap(s -> {_text('s')}, supporters) AS supporters",
        *(f"{_text(c)} AS {c}" for c in _CANDIDATE_TEXT),
    ]
)


def key_text(hexed: str) -> str | None:
    """A String column read as the hex of its bytes, as Postgres stores it: None when the
    bytes are not UTF-8 or hold a NUL."""
    try:
        value = bytes.fromhex(hexed).decode()
    except UnicodeDecodeError:
        return None
    return None if pg.unstorable(value) else value


async def namespaces(
    after: tuple[str, str] | None, *, ch: _CHClient | None = None
) -> list[tuple[str, str]]:
    """The next page of `(org, namespace)` past `after` (from the first when None) that
    holds a candidate or a supporter row, in key order, each name as the hex of its bytes."""
    ch = ch or _default_client()
    where, params = "", {"lim": NAMESPACES_PAGE}
    if after is not None:
        where = " WHERE " + after_key_sql(("org", "namespace"), ("hex", "hex"))
        params |= after_key_params(after)
    branches = [
        f"SELECT DISTINCT org, namespace FROM {table}{where}"
        for table in ("loom.learnings_queue", "loom.learnings_supporters")
    ]
    with sequential_reads():
        rows = await ch.query_all(
            "SELECT hex(org) AS org_hex, hex(namespace) AS namespace_hex FROM ("
            "SELECT DISTINCT org, namespace FROM ("
            + " UNION ALL ".join(branches)
            + ") ORDER BY org, namespace LIMIT {lim:UInt32}) ORDER BY org, namespace",
            params=params,
        )
    return [(str(r["org_hex"]), str(r["namespace_hex"])) for r in rows]


async def supporters(
    org: str,
    namespace: str,
    after: tuple[str, str, str] | None,
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The next page of the namespace's supporter rows past the key `after`, in key
    order: one row per (candidate, user, session), the earliest by `created_at` where two
    racing filings wrote one each, the row `supporter_stats` counts. A row's `user_id` and
    `session_id` are None when Postgres cannot store them."""
    ch = ch or _default_client()
    where = "org = {org:String} AND namespace = {ns:String}"
    params: dict[str, Any] = {"org": org, "ns": namespace, "lim": SUPPORTERS_PAGE}
    if after is not None:
        where += " AND " + after_key_sql(_SUPPORTER_KEY, ("UUID", "hex", "hex"))
        params |= after_key_params(after)
    with sequential_reads():
        rows = await ch.query_all(
            f"""
            SELECT candidate_id, hex(user_id) AS user_hex, hex(session_id) AS session_hex,
                   t AS created_at, {_text("a")} AS agent, {_text("w")} AS actor,
                   c AS confidence, {_text("q.1")} AS asked, {_text("q.2")} AS said
            FROM (
                SELECT candidate_id, user_id, session_id,
                       min(created_at) AS t,
                       argMin(agent, created_at) AS a,
                       argMin(actor, created_at) AS w,
                       argMin(confidence, created_at) AS c,
                       argMin((asked, said), created_at) AS q
                FROM loom.learnings_supporters
                WHERE {where}
                GROUP BY candidate_id, user_id, session_id
                ORDER BY candidate_id, user_id, session_id
                LIMIT {{lim:UInt32}}
            )
            ORDER BY candidate_id, user_id, session_id
            """,
            params=params,
        )
    for row in rows:
        row["user_id"] = key_text(row["user_hex"])
        row["session_id"] = key_text(row["session_hex"])
    return rows


def supporter_key(row: dict[str, Any]) -> tuple[str, str, str]:
    """`row`'s key, as `supporters` takes it."""
    return (str(row["candidate_id"]), str(row["user_hex"]), str(row["session_hex"]))


async def candidates(
    org: str, namespace: str, after: str | None, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The next page of the namespace's candidates past the id `after`, each at its
    latest version, in id order."""
    ch = ch or _default_client()
    where = "org = {org:String} AND namespace = {ns:String}"
    params: dict[str, Any] = {"org": org, "ns": namespace, "lim": CANDIDATES_PAGE}
    if after is not None:
        where += " AND " + after_key_sql(("candidate_id",), ("UUID",))
        params |= after_key_params((after,))
    with sequential_reads():
        return await ch.query_all(
            f"SELECT {_CANDIDATE_COLUMNS} FROM loom.learnings_queue FINAL WHERE {where} "
            "ORDER BY candidate_id LIMIT {lim:UInt32}",
            params=params,
        )
