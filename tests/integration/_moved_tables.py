"""The Postgres-mode check on the tables a release moves to Postgres: once a table's copy is
done (its marker in `loom.pg_copies`, `server/core/pg_copy.py`), no server statement reads
or writes the ClickHouse table it read (`Copy.source`) but the copy's own and org
deletion's. It reads system.query_log at the end of each run of the suite
(`conftest._moved_tables_left_alone`), so it covers every path the run drove;
tests/unit/test_moved_auth_tables.py covers the sites a census can see.

A server statement carries a `log_comment` (its query tag, or the calling function:
`server.core.ch.query_settings`); a statement the suite sends on its own client carries
none, so seeding a table the server no longer reads is not counted.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

# Reads and writes: a backup, a restore or a schema check names the table too.
_STATEMENTS = """
SELECT splitByChar(' ', log_comment)[1] AS tag, query_kind, count() AS n, any(query) AS query
FROM system.query_log
WHERE type != 'QueryStart' AND has(tables, {table:String})
  AND event_time_microseconds >= fromUnixTimestamp64Micro({done_us:Int64})
  AND query_kind IN ('Select', 'Insert', 'Delete', 'Update', 'Alter')
  AND log_comment != '' AND tag NOT IN {exempt:Array(String)}
GROUP BY tag, query_kind
ORDER BY tag, query_kind
"""


async def copies_done(dsn: str) -> dict[str, datetime]:
    """Each copy the deployment's Postgres records as done, and when."""
    import asyncpg

    conn = await asyncpg.connect(dsn)
    try:
        if not await conn.fetchval("SELECT to_regclass('loom.pg_copies') IS NOT NULL"):
            return {}
        rows = await conn.fetch(
            "SELECT name, done_at FROM loom.pg_copies WHERE done_at IS NOT NULL"
        )
    finally:
        await conn.close()
    return {r["name"]: r["done_at"] for r in rows}


def statements_after_copy(client: Any, database: str, done: dict[str, datetime]) -> list[str]:
    """The server statements on the ClickHouse table of each done copy since it was done,
    but the copy's and org deletion's; a table ClickHouse does not hold is named too, so a
    misnamed source cannot pass."""
    from server import boot
    from server.core import pg_copy
    from server.erasure.app import org_delete

    exempt = [pg_copy.QUERY_TAG, f"worker.{org_delete.WORKER}"]
    client.command("SYSTEM FLUSH LOGS query_log")
    found = []
    for copy in boot.table_copies():
        if copy.name not in done:
            continue
        table = f"{database}.{copy.source}"
        if client.query(f"EXISTS TABLE {table}").result_rows != [(1,)]:
            found.append(f"{table}: copy {copy.name!r} reads a table ClickHouse does not hold")
            continue
        done_us = int(done[copy.name].timestamp() * 1_000_000)
        params = {"table": table, "done_us": done_us, "exempt": exempt}
        for r in client.query(_STATEMENTS, parameters=params).named_results():
            found.append(
                f"{table}: {r['n']} {r['query_kind']} under {r['tag']!r}, e.g. {r['query'][:300]}"
            )
    return found
