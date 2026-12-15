"""The compaction pass's statements: the Loom tables with masked parts, the mutations
still running on one, and the deleted-mask rewrite."""

from __future__ import annotations

from typing import Any

from server.core.ch_names import database, logical, split_table, telemetry_database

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
# A killed mutation leaves system.mutations; a finished one stays, with is_done.
_MASKS_SQL = """
SELECT mutation_id, is_done FROM system.mutations
WHERE database = {db:String} AND table = {t:String} AND command LIKE '%APPLY DELETED MASK%'
"""


async def masked_tables(ch: Any) -> list[str]:
    """The tables with masked parts, as Loom's statements name them (`loom.memory`), the
    fewest masked bytes first."""
    rows = await ch.query_all(_MASKED_SQL, {"dbs": [database(), telemetry_database()]})
    return [f"{logical(r['database'])}.{r['table']}" for r in rows]


async def is_masked(ch: Any, table: str) -> bool:
    """`table` still has a masked part."""
    db, name = split_table(table)
    row = await ch.query_one(_TABLE_MASKED_SQL, {"db": db, "t": name})
    return bool((row or {}).get("n"))


async def mutations_running(ch: Any, table: str) -> int:
    """The mutations of `table` not done yet: a purge's, a restamp's or a mask's."""
    db, name = split_table(table)
    row = await ch.query_one(_RUNNING_SQL, {"db": db, "t": name})
    return int((row or {}).get("n") or 0)


async def masks(ch: Any, table: str) -> dict[str, bool]:
    """The deleted-mask mutations of `table` that system.mutations keeps: id → done."""
    db, name = split_table(table)
    rows = await ch.query_all(_MASKS_SQL, {"db": db, "t": name})
    return {str(r["mutation_id"]): bool(r["is_done"]) for r in rows}


async def apply_deleted_mask(ch: Any, table: str) -> None:
    """Rewrite the table's masked parts without their masked rows, in the background."""
    await ch.execute(f"ALTER TABLE {table} APPLY DELETED MASK SETTINGS mutations_sync = 0")
