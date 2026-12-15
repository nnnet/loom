"""A Postgres head's row as its readers serve it (`server.memory.domain.head_row`): the
head's typed columns laid over its stored row, opened, whether the row repeats them or
not."""

from __future__ import annotations

import uuid
from typing import Any

from server.memory.domain.head_row import TYPED_HEAD_FIELDS, head_row
from server.memory.store import pg_memory
from tests.unit.memory_rows import CONTENT_KEY, sealed

MEMORY_ID = uuid.uuid4()
TYPED = {
    "org": "o",
    "namespace": "n",
    "agent": "a",
    "user_id": "u",
    "session_id": "s",
    "memory_key": "k",
    "memory_id": MEMORY_ID,  # a uuid column, read back as a UUID
    "version": 7,
    "content_sha256": "c" * 64,
}
SERVED = {
    "memory_type": "semantic",
    "value": "v",
    "tags": ["t"],
    "updated_at": "2026-01-01T10:00:00",
}


def _head(row: dict[str, Any]) -> dict[str, Any]:
    return {**TYPED, "seq": 12, "row": sealed(row), "content_key": CONTENT_KEY}


def test_a_slim_head_reads_as_the_full_head() -> None:
    full = {**SERVED, **TYPED, "memory_id": str(MEMORY_ID)}
    assert head_row(_head(full)) == head_row(_head(SERVED)) == full
    assert pg_memory.decode_head(_head(full)) == pg_memory.decode_head(_head(SERVED))


def test_the_typed_columns_win_over_the_row() -> None:
    stale = {**SERVED, **{col: "stale" for col in TYPED_HEAD_FIELDS}}
    row = head_row(_head(stale))
    assert {col: row[col] for col in TYPED_HEAD_FIELDS} == {**TYPED, "memory_id": str(MEMORY_ID)}
    assert "seq" not in row  # the journal's number is no loom.memory field
