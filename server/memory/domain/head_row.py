"""A Postgres head as its readers serve it (storage-authority.md, "The tables").

`loom.memory_current` keeps each head's identity, id, version and content hash in typed
columns beside `row`, the `loom.memory` row it serves. Every head reader lays the columns
over the row (`head_row`), so it serves the same row whether `row` repeats them or not,
and opens the row with the head's content key (`sealed_memory.open_row`).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from server.memory.domain.sealed_memory import open_row

# The typed columns of `loom.memory_current` that are also `loom.memory` fields.
TYPED_HEAD_FIELDS = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "memory_key",
    "memory_id",
    "version",
    "content_sha256",
)


def head_row(head: Mapping[str, Any]) -> dict[str, Any]:
    """The stored row of `head` (a read of `TYPED_HEAD_FIELDS`, `row` and `content_key`)
    opened, with those columns laid over it, the id as text, as a row stores it."""
    row = open_row(head["row"], head.get("content_key"))
    row.update({col: head[col] for col in TYPED_HEAD_FIELDS})
    row["memory_id"] = str(row["memory_id"])
    return row
