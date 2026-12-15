"""A stored memory row's content, sealed under its memory's content key
(storage-authority.md, "Content keys").

Under the Postgres authority a row (a head's `row`, a revision's, a journal payload's)
holds its content sealed: the fields a redaction clears (`CONTENT_FIELDS`) out of the row,
their JSON as AES-256-GCM ciphertext in `enc`, and `value_len`, the length the head
filters read in SQL, in their place. The key is the memory's in its namespace, a row of
`loom.content_keys` a reader selects beside the row (`key_sql`, as `content_key`). Every
reader opens a row with `open_row`, which refuses a row read without its key.
A commit makes each memory's key (`server/core/content_keys.py`) after it holds the
memories' head locks, and stores its heads and revisions sealed under it; a redaction
stores the cleared content (`SCRUBBED`) sealed under it. Pure: no I/O.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any
from uuid import UUID

from server.core.seal import SEALED, KeyRef, SealedTable, open_fields, seal_fields
from server.memory.domain.redaction_lineage import REDACTED_VALUE

# The fields a redaction clears, each with the value it leaves, as the ClickHouse scrub
# writes them (`redaction._MEMORY_SCRUB`): what a sealed row seals. Read-only, its lists
# as tuples, which seal as JSON arrays.
SCRUBBED: Mapping[str, Any] = MappingProxyType(
    {
        "value": REDACTED_VALUE,
        "value_json": "{}",
        "evidence": "",
        "rejection_reason": "",
        "entities": (),
        "concepts": (),
    }
)
CONTENT_FIELDS = tuple(SCRUBBED)
# The plain length of a sealed row's value, beside its ciphertext (`SEALED`).
VALUE_LEN = "value_len"


def key_sql(alias: str) -> str:
    """The content key of the stored row aliased `alias` (its org, namespace and
    memory_id), selected beside the row as `content_key`; NULL when it has none."""
    return (
        "(SELECT ck.key FROM loom.content_keys ck WHERE ck.org = "
        f"{alias}.org AND ck.namespace = {alias}.namespace AND ck.key_id = {alias}.memory_id)"
    )


def fields_sql(alias: str, fields: tuple[str, ...]) -> str:
    """`fields` of the stored row `{alias}.row` as one JSON object for `open_row`: the
    ciphertext for those it seals (`CONTENT_FIELDS`), the rest as stored, a field the row
    does not hold left out."""
    plain = [f for f in fields if f not in CONTENT_FIELDS]
    pairs = ", ".join(f"'{f}', {alias}.row->'{f}'" for f in (*plain, SEALED))
    return f"jsonb_strip_nulls(jsonb_build_object({pairs}))"


def value_len(row: Mapping[str, Any]) -> int:
    """The length the head filters compare with `max_value_chars`: the longer of the
    stored `value` and `value_json`, in characters, as Postgres's `length` counts them."""
    return max(len(row.get("value") or ""), len(row.get("value_json") or "{}"))


def seal_row(row: Mapping[str, Any], key: bytes) -> dict[str, Any]:
    """`row` with its content sealed under `key`, its memory's content key."""
    return {**seal_fields(row, CONTENT_FIELDS, key), VALUE_LEN: value_len(row)}


def seal_stored(row: Mapping[str, Any], key: bytes) -> dict[str, Any]:
    """A row stored plain, sealed under `key` by the boot (`HEADS`, `REVISIONS`). An
    earlier build's redaction left the row's rejection reason, which a redaction now
    clears and SQL cannot read once the row is sealed, so the boot clears it here."""
    if row.get("redacted_at"):
        row = {**row, "rejection_reason": ""}
    return seal_row(row, key)


def open_row(row: Mapping[str, Any], key: bytes | None) -> dict[str, Any]:
    """`row` with its content in place, opened with `key`, its memory's content key. A key
    goes only with its memory's last row, so a row read without one was read by a
    statement that did not select it, or on a snapshot older than the row (a row lock that
    waited on a commit): it fails."""
    out = open_fields(row, key)
    out.pop(VALUE_LEN, None)
    return out


def key_ref(row: Any) -> KeyRef:
    """The key of a memory row: its org, namespace and memory_id."""
    return (str(row["org"]), str(row["namespace"]), UUID(str(row["memory_id"])))


def sealed_rows(
    stored: Sequence[Any], rows: Sequence[dict[str, Any]], keys: dict[KeyRef, bytes]
) -> list[dict[str, Any]]:
    """Each of `rows` (the sparse form of `stored[i]`) sealed under its memory's key."""
    return [seal_row(row, keys[key_ref(s)]) for s, row in zip(stored, rows, strict=True)]


# The memory tables the boot seals, in key order as a commit locks them.
HEADS = SealedTable(
    table="memory_current",
    key=tuple(
        (c, "text") for c in ("org", "namespace", "agent", "user_id", "session_id", "memory_key")
    ),
    column="row",
    key_ref=key_ref,
    seal=seal_stored,
    extra=("memory_id",),
)
# Only the revisions whose payload is kept.
REVISIONS = SealedTable(
    table="memory_revisions",
    key=(("org", "text"), ("namespace", "text"), ("seq", "bigint")),
    column="row",
    key_ref=key_ref,
    seal=seal_stored,
    extra=("memory_id",),
)
