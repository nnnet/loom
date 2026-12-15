"""The compaction pass's statements: the Loom tables with masked parts, the mutations
still running on one, the deleted-mask rewrite, and when the newest finished one began.

On a cluster of several servers each read asks every one of them: a self-hosted
ReplicatedMergeTree replica's parts and mutations are its own, so a mask has finished only
once every server lists it finished, and a server that does not answer fails the read."""

from __future__ import annotations

from typing import Any, NamedTuple

from server.core.ch_names import database, logical, split_table, telemetry_database
from server.settings import settings

# One row per server clusterAllReplicas asks.
_SERVERS_SQL = "SELECT count() AS n FROM system.clusters WHERE cluster = {c:String}"
# The tables of Loom's databases with an active part a lightweight delete masked, those
# with the fewest bytes in such parts first.
_MASKED_SQL = """
SELECT database, table, sum(bytes_on_disk) AS bytes
FROM system.parts
WHERE active AND has_lightweight_delete AND database IN {dbs:Array(String)}
GROUP BY database, table
ORDER BY bytes, database, table
"""
_TABLE_MASKED_SQL = """
SELECT count() AS n FROM system.parts
WHERE active AND has_lightweight_delete AND database = {db:String} AND table = {t:String}
"""
_RUNNING_SQL = """
SELECT count() AS n FROM system.mutations
WHERE database = {db:String} AND table = {t:String} AND NOT is_done
"""
# A killed mutation leaves system.mutations; a finished one stays, with is_done. A server
# lists a mutation once, so `n` rows of it mean every server lists it.
_MASKS_SQL = """
SELECT mutation_id, min(is_done) = 0 AS running,
       (min(is_done) = 1 AND count() = {n:UInt32}) AS done,
       toUnixTimestamp(min(create_time)) AS created
FROM system.mutations
WHERE database = {db:String} AND table = {t:String} AND command LIKE '%APPLY DELETED MASK%'
GROUP BY mutation_id
"""
# A mask of one partition rewrites that partition alone.
_LAST_MASK_SQL = """
SELECT toUnixTimestamp(min(create_time)) AS created FROM system.mutations
WHERE database = {db:String} AND table = {t:String}
  AND command LIKE '%APPLY DELETED MASK%' AND command NOT LIKE '%IN PARTITION%'
GROUP BY mutation_id
HAVING min(is_done) = 1 AND count() = {n:UInt32}
ORDER BY created DESC LIMIT 1
"""


class Mask(NamedTuple):
    """A deleted-mask mutation: whether a server lists it unfinished, whether every server
    lists it finished, and when it was created (Unix seconds, ClickHouse's clock). A mask
    some servers list finished and others not at all is neither: it has not reached them
    yet, or they dropped it as an old finished mutation."""

    running: bool
    done: bool
    created: int


class Servers(NamedTuple):
    """The servers the reads ask: `n` servers of `cluster`, or the connected one alone
    ('', 1)."""

    cluster: str = ""
    n: int = 1


async def servers(ch: Any) -> Servers:
    """`LOOM_CH_CLUSTER` where system.clusters lists more than one server for it, else the
    connected server alone (one server, or chDB)."""
    if settings.storage == "chdb" or not settings.ch_cluster:
        return Servers()
    row = await ch.query_one(_SERVERS_SQL, {"c": settings.ch_cluster})
    n = int((row or {}).get("n") or 0)
    return Servers(settings.ch_cluster, n) if n > 1 else Servers()


def _on(servers: Servers, sql: str, params: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """`sql`, whose system table is read on the connected server, read on every one of
    `servers` instead."""
    if not servers.cluster:
        return sql, params
    for table in ("system.parts", "system.mutations"):
        sql = sql.replace(f"FROM {table}", f"FROM clusterAllReplicas({{c:String}}, {table})")
    return f"{sql} SETTINGS skip_unavailable_shards = 0", {**params, "c": servers.cluster}


async def masked_tables(ch: Any, servers: Servers) -> list[str]:
    """The tables with masked parts, as Loom's statements name them (`loom.memory`), the
    fewest masked bytes first."""
    sql, params = _on(servers, _MASKED_SQL, {"dbs": [database(), telemetry_database()]})
    rows = await ch.query_all(sql, params)
    return [f"{logical(r['database'])}.{r['table']}" for r in rows]


async def is_masked(ch: Any, table: str, servers: Servers) -> bool:
    """`table` still has a masked part."""
    db, name = split_table(table)
    row = await ch.query_one(*_on(servers, _TABLE_MASKED_SQL, {"db": db, "t": name}))
    return bool((row or {}).get("n"))


async def mutations_running(ch: Any, table: str, servers: Servers) -> int:
    """The mutations of `table` not done yet on some server: a purge's, a restamp's or a
    mask's."""
    db, name = split_table(table)
    row = await ch.query_one(*_on(servers, _RUNNING_SQL, {"db": db, "t": name}))
    return int((row or {}).get("n") or 0)


async def masks(ch: Any, table: str, servers: Servers) -> dict[str, Mask]:
    """The deleted-mask mutations of `table` that system.mutations keeps, by id."""
    db, name = split_table(table)
    sql, params = _on(servers, _MASKS_SQL, {"db": db, "t": name, "n": servers.n})
    rows = await ch.query_all(sql, params)
    return {
        str(r["mutation_id"]): Mask(bool(r["running"]), bool(r["done"]), int(r["created"]))
        for r in rows
    }


async def last_mask_done(ch: Any, table: str, servers: Servers) -> int:
    """When the newest finished deleted mask of the whole of `table` that system.mutations
    keeps was created, Unix seconds by ClickHouse's clock; 0 when it keeps none."""
    db, name = split_table(table)
    sql, params = _on(servers, _LAST_MASK_SQL, {"db": db, "t": name, "n": servers.n})
    row = await ch.query_one(sql, params)
    return int((row or {}).get("created") or 0)


async def apply_deleted_mask(ch: Any, table: str) -> None:
    """Rewrite the table's masked parts without their masked rows, in the background."""
    await ch.execute(f"ALTER TABLE {table} APPLY DELETED MASK SETTINGS mutations_sync = 0")
