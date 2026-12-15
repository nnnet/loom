"""The deduplication settings `CHClient.insert` adds to every write
(`dedup_settings`, `insert_dedup_token`), and the settings a call site passes
for a batched insert (`batched_insert_settings`), a waited async insert
(`async_insert_settings`), one nobody waits for (`unawaited_insert_settings`), a committed
one (`committed_insert_settings`) or a committed one into a table whose views fill other
tables (`mirrored_insert_settings`), the blocks an insert spanning many partitions is
split into (`partition_blocks`, by a table's `partition_of`), and the row a ledger writer
sends (`encodable_row`). Each returns a new dict the caller may change. A committed
insert uses `committed_insert_settings` in a module that also batches, or where
`tests/unit/test_read_your_write_inserts.py` pins its table committed; elsewhere the
literal dict is the same.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Hashable, Mapping
from typing import Any

from server.core.hashing import as_valid_unicode
from server.settings import settings

# not a setting: a ceiling above the wait windows' reach, so the live windows decide the flush
_ASYNC_INSERT_MAX_QUERY_NUMBER = 10_000
# ClickHouse Cloud pins `max_partitions_per_insert_block` at 100 (READONLY): an insert
# block spanning more partitions is refused with TOO_MANY_PARTS.
# not a setting: ClickHouse's limit, which a larger value would exceed
MAX_PARTITIONS_PER_INSERT = 100

# A row's partition in a table (`partition_of`).
Partition = Callable[[Mapping[str, Any]], Hashable]


def partition_blocks(
    rows: list[dict[str, Any]],
    partition: Partition | None,
    cap: int = MAX_PARTITIONS_PER_INSERT,
) -> list[list[dict[str, Any]]]:
    """`rows` as one block, or, when they span more than `cap` partitions
    (`partition(row)`), blocks of at most `cap` partitions each; none for no rows.
    `partition` is None for an unpartitioned table, whose rows stay one block."""
    if not rows:
        return []
    if partition is None:
        return [rows]
    by_part: dict[Hashable, list[dict[str, Any]]] = {}
    for r in rows:
        by_part.setdefault(partition(r), []).append(r)
    if len(by_part) <= cap:
        return [rows]
    groups = list(by_part.values())
    return [[r for g in groups[i : i + cap] for r in g] for i in range(0, len(groups), cap)]


_MONTH = re.compile(r"toYYYYMM\(\s*(\w+)\s*\)")
_COLUMN = re.compile(r"\b([A-Za-z_]\w*)\b(?!\s*\()")


def partition_of(key: str) -> Partition | None:
    """A row's partition under a table's partition key (`system.tables.partition_key`),
    for `partition_blocks`; None for an unpartitioned table. Each column the key names
    stands for itself, and one under `toYYYYMM` for its month: two rows that differ in
    no such value share a partition, so a block of at most 100 of these spans at most 100
    partitions, whatever the key computes from them."""
    if key.strip() in ("", "tuple()"):
        return None
    months = sorted(set(_MONTH.findall(key)))
    columns = sorted(set(_COLUMN.findall(_MONTH.sub("", key))))

    def partition(row: Mapping[str, Any]) -> Hashable:
        return (
            *(str(row.get(c) or "")[:7] for c in months),
            *(row.get(c) for c in columns),
        )

    return partition


def committed_insert_settings() -> dict[str, Any]:
    """Settings of an insert that commits its rows before it returns."""
    return {"async_insert": 0, "wait_for_async_insert": 1}


def mirrored_insert_settings() -> dict[str, Any]:
    """`committed_insert_settings` for a table whose materialized views fill other
    tables. `deduplicate_blocks_in_dependent_materialized_views` is pinned at 1: a
    retried block the table drops as a duplicate still reaches the views, and each
    view's target deduplicates it within its own window. A retry then completes a
    view write that failed and writes no row twice. At 0, the value of a profile
    that sets it or of a `compatibility` level that predates the default of 1, the
    targets do not deduplicate and every retry adds a row to each."""
    return {**committed_insert_settings(), "deduplicate_blocks_in_dependent_materialized_views": 1}


def batched_insert_settings() -> dict[str, Any]:
    """Settings of a batched insert: `async_insert_settings` with
    `ch_batched_inserts` on, the committed settings with it off. Why it is safe:
    docs/architecture/clickhouse.md#batched-inserts."""
    if not settings.ch_batched_inserts:
        return committed_insert_settings()
    return async_insert_settings()


def async_insert_settings(*, background: bool = False) -> dict[str, Any]:
    """Settings of an async insert answered once its shared part is written,
    waiting between the live bounds for others to join it, whatever
    `ch_batched_inserts` says: for a site that is a waited async insert either way.
    `background` is for an insert no request waits on, which takes the longer
    `ch_batched_insert_background_wait_max_ms`."""
    if background:
        wait_max = int(settings.ch_batched_insert_background_wait_max_ms)
    else:
        wait_max = int(settings.ch_batched_insert_wait_max_ms)
    return {
        "async_insert": 1,
        "wait_for_async_insert": 1,
        # Sent so the min bound applies whatever the server profile says; with it
        # off, every flush waits the full max.
        "async_insert_use_adaptive_busy_timeout": 1,
        "async_insert_busy_timeout_min_ms": min(
            int(settings.ch_batched_insert_wait_min_ms), wait_max
        ),
        "async_insert_busy_timeout_max_ms": wait_max,
        "async_insert_max_query_number": _ASYNC_INSERT_MAX_QUERY_NUMBER,
    }


def unawaited_insert_settings() -> dict[str, Any]:
    """`async_insert_settings` answered once ClickHouse has queued the rows, not once their
    part is written: they land within the same window, and the caller does not wait for
    the flush. For rows no read depends on right after the call (an op's audit row)."""
    return {**async_insert_settings(), "wait_for_async_insert": 0}


# Bytes of a str or bytes value the token reads.
_PREFIX = 64


def _token_feed(h: Any, v: Any) -> None:
    # The batch's nonce already makes the token unique, so a long value is fed
    # as its length and a prefix: vectors (thousands of floats per row), and
    # text or bytes (an uploaded original can be megabytes).
    if isinstance(v, (list, tuple)):
        h.update(f"[{len(v)}".encode())
        for x in v[:4]:
            h.update(repr(x).encode())
        h.update(b"]")
    elif isinstance(v, (str, bytes, bytearray)):
        head = v[:_PREFIX]
        h.update(f"{type(v).__name__}{len(v)}:".encode())
        h.update(head.encode() if isinstance(head, str) else bytes(head))
    else:
        h.update(repr(v).encode())


def insert_dedup_token(
    table: str, columns: list[str], rows: list[dict[str, Any]], nonce: str
) -> str:
    """`insert_deduplication_token` for one batch: a sha1 of
    the table, the column list, every row's values and a nonce the caller
    draws once per batch. Every attempt at the same batch — loom's retry
    and the driver's own retry after a peer close — sends the same token,
    so ClickHouse keeps exactly one copy; two batches of identical content
    draw different nonces and both land."""
    h = hashlib.sha1()
    h.update(table.encode())
    h.update(",".join(columns).encode())
    h.update(str(len(rows)).encode())
    for r in rows:
        for c in columns:
            _token_feed(h, r.get(c))
        h.update(b"\n")
    h.update(nonce.encode())
    return h.hexdigest()


def dedup_settings(token: str, base: dict[str, Any] | None) -> dict[str, Any]:
    """`base` plus the token and the dedup switch of its insert mode: the
    synchronous path deduplicates through `insert_deduplicate`, the async
    buffer through `async_insert_deduplicate`. With a token the check is by
    token only, never by content, so the reason the async switch is otherwise
    off (byte-identical event rows in one flush window) does not apply. A token
    the caller set is kept: a replay names its batch so a second attempt drops.
    `base` holds the mode the statement is sent in, which for a guarded batch is
    synchronous whatever its caller asked for (`CHClient._insert_rows`). The two
    switches decide where `deduplicate_insert` is `backward_compatible_choice`, the
    value of a profile that sets it or of a `compatibility` level that predates the
    default of `enable`."""
    out = dict(base or {})
    out.setdefault("insert_deduplication_token", token)
    if out.get("async_insert") == 1:
        out["async_insert_deduplicate"] = 1
    else:
        out["insert_deduplicate"] = 1
    return out


def encodable_row(row: dict[str, Any]) -> dict[str, Any]:
    """`row` with every string it holds, in a cell, a map or an array, as valid Unicode
    (`as_valid_unicode`): `?` stands for what UTF-8 cannot encode, so an insert encodes the
    row. The row, its maps and its arrays are new objects."""
    return {column: _encodable(value) for column, value in row.items()}


def _encodable(value: Any) -> Any:
    if isinstance(value, str):
        # An ASCII string is valid and the check is constant time.
        return value if value.isascii() else as_valid_unicode(value)
    if isinstance(value, dict):
        return {_encodable(k): _encodable(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_encodable(v) for v in value]
    if isinstance(value, tuple):
        return tuple(_encodable(v) for v in value)
    return value


__all__ = [
    "async_insert_settings",
    "batched_insert_settings",
    "committed_insert_settings",
    "dedup_settings",
    "encodable_row",
    "insert_dedup_token",
    "mirrored_insert_settings",
]
