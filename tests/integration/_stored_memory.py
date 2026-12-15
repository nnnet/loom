"""Memory rows as Postgres stores them, read in SQL by a test and opened with their
content keys (storage-authority.md, "Content keys"), and the rows a test stores plain,
sealed as the boot seals them. Every row holds its content sealed, so `row->>'value'`
reads NULL."""

from __future__ import annotations

from typing import Any

from server.memory.domain.sealed_memory import key_sql, open_row


async def stored_rows(
    conn: Any, table: str, where: str, *args: Any, order: str = "seq"
) -> list[dict[str, Any]]:
    """Each row of `loom.{table}` (`memory_current`, `memory_revisions` or
    `memory_journal`) that `where` selects, in `order`: its columns as stored, its row
    (the journal's payload row) opened. A revision whose row was dropped keeps None."""
    records = await conn.fetch(
        f"SELECT t.*, {key_sql('t')} AS content_key FROM loom.{table} t "
        f"WHERE {where} ORDER BY {order}",
        *args,
    )
    out = []
    for record in records:
        found = dict(record)
        key = found.pop("content_key")
        if table == "memory_journal":
            found["payload"] = {**found["payload"], "row": open_row(found["payload"]["row"], key)}
        elif found["row"] is not None:
            found["row"] = open_row(found["row"], key)
        out.append(found)
    return out


async def stored_row(conn: Any, table: str, where: str, *args: Any) -> dict[str, Any]:
    """The row of the one row of `loom.{table}` that `where` selects, opened."""
    (found,) = await stored_rows(conn, table, where, *args)
    return dict(found["row"])


async def seal_as_boot(conn: Any) -> int:
    """Seal every row a test stored plain, as the boot does before anything serves
    (`content_keys.seal_tables`): readers open sealed rows only. The rows sealed."""
    from server import boot
    from server.core import content_keys

    return await content_keys.seal_tables(conn, boot.sealed_tables())
