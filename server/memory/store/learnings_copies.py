"""The ClickHouse reads of the boot's copy of the learnings queue a ClickHouse-only build
left (`server/memory/app/learnings_boot.py`): the namespaces that hold its rows, then each
namespace's supporters and candidates a page at a time, in key order.

Every read is sequentially consistent. The copy runs once, so a row a lagging replica has
not fetched yet would never be copied, and a page must see every delete an erasure made
in ClickHouse before it, which the erasure's order (ClickHouse, then Postgres) rests on."""

from __future__ import annotations

from typing import Any

from server.core.ch import sequential_reads
from server.core.key_range import after_key_params, after_key_sql
from server.core.repo_base import _CHClient, _default_client

# Namespaces one page of the listing names.
NAMESPACES_PAGE = 500  # not a setting: a page of keys, not of rows
# A supporter's quotes are at most 200 and 400 characters (`assistant_rules`).
SUPPORTERS_PAGE = 2000  # not a setting: a page of the one-time copy
CANDIDATES_PAGE = 500  # not a setting: a page of the one-time copy

_SUPPORTER_KEY = ("candidate_id", "user_id", "session_id")
_CANDIDATE_COLUMNS = (
    "candidate_id, memory_key, memory_type, proposed_value, supporter_count, confidence_avg, "
    "supporters, rationale, status, proposed_at, decided_at, decided_by, decision_reason, "
    "version, source_kind, seeded_from_msg_id, seeded_from_thread_id, agent, "
    "source_resource_id, evidence"
)


async def namespaces(
    after: tuple[str, str] | None, *, ch: _CHClient | None = None
) -> list[tuple[str, str]]:
    """The next page of `(org, namespace)` past `after` (from the first when None) that
    holds a candidate or a supporter row, in key order."""
    ch = ch or _default_client()
    where, params = "", {"lim": NAMESPACES_PAGE}
    if after is not None:
        where = " WHERE " + after_key_sql(("org", "namespace"), ("String", "String"))
        params |= after_key_params(after)
    branches = [
        f"SELECT DISTINCT org, namespace FROM {table}{where}"
        for table in ("loom.learnings_queue", "loom.learnings_supporters")
    ]
    with sequential_reads():
        rows = await ch.query_all(
            "SELECT DISTINCT org, namespace FROM ("
            + " UNION ALL ".join(branches)
            + ") ORDER BY org, namespace LIMIT {lim:UInt32}",
            params=params,
        )
    return [(str(r["org"]), str(r["namespace"])) for r in rows]


async def supporters(
    org: str,
    namespace: str,
    after: tuple[str, str, str] | None,
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The next page of the namespace's supporter rows past the key `after`, in key
    order: one row per (candidate, user, session), the earliest by `created_at` where two
    racing filings wrote one each, the row `supporter_stats` counts."""
    ch = ch or _default_client()
    where = "org = {org:String} AND namespace = {ns:String}"
    params: dict[str, Any] = {"org": org, "ns": namespace, "lim": SUPPORTERS_PAGE}
    if after is not None:
        where += " AND " + after_key_sql(_SUPPORTER_KEY, ("UUID", "String", "String"))
        params |= after_key_params(after)
    with sequential_reads():
        return await ch.query_all(
            f"""
            SELECT candidate_id, user_id, session_id, t AS created_at, a AS agent,
                   w AS actor, c AS confidence, q.1 AS asked, q.2 AS said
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


def supporter_key(row: dict[str, Any]) -> tuple[str, str, str]:
    """`row`'s key, as `supporters` takes it."""
    return (str(row["candidate_id"]), str(row["user_id"]), str(row["session_id"]))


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
