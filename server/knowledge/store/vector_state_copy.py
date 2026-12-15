"""The ClickHouse read that copies into Postgres the document vector index and postings
state a ClickHouse-only deployment left in `loom.chunk_vector_state`, before a process
serves under the Postgres authority (`server/knowledge/app/vector_state_boot.py`). The
copy's Postgres statements are `pg_state`'s."""

from __future__ import annotations

from typing import Any

from server.core.repo_base import _CHClient, _default_client

# A page of the table in key order after `(org, ns, slot)`, each version in epoch
# milliseconds, read with sequential consistency so no acknowledged row is missed.
PAGE = (
    "SELECT org, namespace, slot, value, detail, actor, "
    "toUnixTimestamp64Milli(written_at) AS written_ms FROM loom.chunk_vector_state FINAL "
    "WHERE (org, namespace, slot) > ({org:String}, {ns:String}, {slot:String}) "
    "ORDER BY org, namespace, slot LIMIT {n:UInt32}"
)
PAGE_SETTINGS: dict[str, Any] = {"select_sequential_consistency": 1}


async def page(
    after: tuple[str, str, str], limit: int, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """At most `limit` rows of the table after the key `after`, in key order."""
    return await (ch or _default_client()).query_all(
        PAGE,
        params={"org": after[0], "ns": after[1], "slot": after[2], "n": limit},
        settings=PAGE_SETTINGS,
    )
