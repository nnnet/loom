"""The gap leg: under the Postgres authority, the fact leg's statement over a namespace's
overlay, the search documents of revisions ClickHouse may not hold yet (`Overlay`), run
beside the fact leg; and the fact leg's rows merged with its rows. ClickHouse scores both
with the same expressions, so an overlaid row ranks as it will once published. The
documents travel as external tables in the request's body: as parameters they would be
written into the statement's text, which ClickHouse keeps in `system.query_log` and shows
in `system.processes`. docs/architecture/storage-authority.md, "Search".
"""

from __future__ import annotations

import calendar
import json
import struct
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from clickhouse_connect.driver.external import ExternalData

from server.memory.app.retrieval.fact_rank import _FactRankTerms
from server.memory.app.retrieval.fact_sql import VECTOR_MODES, fact_columns, fact_order
from server.memory.domain.search_types import Overlay, OverlayTables, SearchQuery
from server.memory.store.pg_memory import bfloat16_bytes
from server.memory.store.rows import KeyInNamespace, key_in_namespace

# Each column of loom.memory_embeddings but its vectors, which travel in tables of their
# own, and its MATERIALIZED columns (`DERIVED`), typed as the table types them, so the
# rank terms compute on the same types (tests/unit/test_gap_leg.py checks both against
# schemas/schema.sql). A column a document leaves out reads its type's default.
COLUMNS = ", ".join(
    f"{name} {kind}"
    for name, kind in (
        ("org", "LowCardinality(String)"),
        ("namespace", "LowCardinality(String)"),
        ("agent", "LowCardinality(String)"),
        ("user_id", "String"),
        ("session_id", "String"),
        ("memory_key", "String"),
        ("memory_type", "LowCardinality(String)"),
        ("scope", "Enum8('private' = 1, 'shared' = 2)"),
        ("content_excerpt", "String"),
        ("embedding_model", "LowCardinality(String)"),
        ("embedding_dim", "UInt16"),
        ("tombstoned_at", "Nullable(DateTime)"),
        ("created_at", "DateTime"),
        ("version", "UInt64"),
        ("embed_attempts", "UInt16"),
        ("embed_last_error", "String"),
        ("embed_failed_at", "Nullable(DateTime)"),
        ("run_id", "String"),
        ("entities", "Array(LowCardinality(String))"),
        ("conflict_checked_at", "Nullable(DateTime)"),
        ("tags", "Array(String)"),
        ("files", "Array(String)"),
        ("concepts", "Array(String)"),
        (
            "status",
            "Enum8('active' = 1, 'conflicted' = 2, 'tombstoned' = 3, 'duplicate' = 4, "
            "'superseded' = 5, 'rejected' = 6, 'proposed' = 7)",
        ),
        ("confidence", "Float32"),
        ("temporal_anchor", "Nullable(DateTime)"),
        ("temporal_confidence", "Float32"),
        ("valid_at", "Nullable(DateTime)"),
        ("valid_to", "Nullable(DateTime)"),
        ("invalid_at", "Nullable(DateTime)"),
        ("memory_key_embedding_dim", "UInt16"),
        ("reinforcement_count", "UInt32"),
        ("last_reinforced_at", "DateTime"),
        ("mentioned_at", "Nullable(DateTime)"),
        ("source_resource_id", "String"),
        ("source_class", "LowCardinality(String)"),
        ("verified", "UInt8"),
        ("content_excerpt_lemma", "String"),
        ("expires_at", "Nullable(DateTime)"),
        ("content_sha256", "String"),
        ("embed_retry_at", "Nullable(DateTime64(3, 'UTC'))"),
        ("retention_days", "UInt16"),
        ("org_retention_days", "UInt16"),
        ("warm_days", "UInt16"),
    )
)
# The table's MATERIALIZED columns, by the table's expressions.
DERIVED = {
    "content_excerpt_lc": "lower(content_excerpt)",
    "content_excerpt_stem": (
        "arrayStringConcat(arrayMap(t -> stem(t, 'en'), "
        "splitByNonAlpha(lower(content_excerpt))), ' ')"
    ),
}


# The external tables' structures (`OverlayTables`): the documents' rows, numbered `i`,
# and their vectors by that number, as the table stores them.
_ROWS = f"i UInt32, {COLUMNS}"
_VECTORS = "i UInt32, embedding Array(BFloat16)"
_KEYS = "i UInt32, memory_key_embedding Array(BFloat16)"


def overlay(documents: Sequence[dict[str, Any]], replaced: Mapping[KeyInNamespace, int]) -> Overlay:
    """An overlay of `documents` and `replaced`, its documents encoded once for every leg
    of the pass (`OverlayTables`). The vectors go as the table's BFloat16, in which the
    stage holds them, so a distance is the stored row's to the bit."""
    rows, vectors, keys = bytearray(), bytearray(), bytearray()
    for i, document in enumerate(documents):
        rows += _json({**document, "i": i}).encode() + b"\n"
        vectors += _numbered(i, document["embedding"])
        keys += _numbered(i, document["memory_key_embedding"])
    tables = OverlayTables(bytes(rows), bytes(vectors), bytes(keys))
    return Overlay(tuple(documents), replaced, tables)


def _json(document: dict[str, Any]) -> str:
    """A search document as one JSONEachRow line, without its vectors; a datetime as its
    second since the epoch, naive ones being UTC, as the server writes them."""

    def encode(value: Any) -> Any:
        if isinstance(value, datetime):
            return calendar.timegm(value.utctimetuple())
        raise TypeError(f"no JSON for {type(value).__name__}")

    columns = {k: v for k, v in document.items() if k not in ("embedding", "memory_key_embedding")}
    return json.dumps(columns, default=encode, ensure_ascii=False)


def _numbered(i: int, vector: Sequence[float]) -> bytes:
    """One RowBinary row: `i` as a UInt32, then `vector` as an Array(BFloat16), whose
    length comes first as a LEB128 varint."""
    length = bytearray()
    n = len(vector)
    while n >= 0x80:
        length.append(n & 0x7F | 0x80)
        n >>= 7
    length.append(n)
    return struct.pack("<I", i) + bytes(length) + bfloat16_bytes(vector)


def gap_leg_sql(
    q: SearchQuery, where: list[str], t: _FactRankTerms, key_axis: bool
) -> tuple[str, ExternalData] | None:
    """The gap leg's statement, which reads the fact leg's parameters, and the tables it
    reads, or None when the overlay holds no document: the fact leg's select list (`t`,
    `key_axis`), WHERE and order over the documents. The key vectors go only when the key
    axis reads them."""
    if q.overlay is None or not q.overlay.documents:
        return None
    tables = q.overlay.tables
    data = ExternalData(file_name="gap_rows", data=tables.rows, fmt="JSONEachRow", structure=_ROWS)
    data.add_file(file_name="gap_vectors", data=tables.vectors, fmt="RowBinary", structure=_VECTORS)
    joined = "gap_rows AS r INNER JOIN gap_vectors AS v USING (i)"
    vectors = "v.embedding AS embedding"
    if key_axis:
        data.add_file(file_name="gap_keys", data=tables.keys, fmt="RowBinary", structure=_KEYS)
        joined += " INNER JOIN gap_keys AS k USING (i)"
        vectors += ", k.memory_key_embedding AS memory_key_embedding"
    derived = ", ".join(f"{expr} AS {name}" for name, expr in DERIVED.items())
    sql = f"""
        SELECT
{fact_columns(t, key_axis)}
        FROM (SELECT r.*, {vectors}, {derived} FROM {joined}) AS e
        WHERE {" AND ".join(where)}
        {fact_order(q)}
        LIMIT {{internal_limit:UInt32}}
    """
    return sql, data


async def gap_rows(
    ch: Any, gap: tuple[str, ExternalData], params: dict[str, Any]
) -> list[dict[str, Any]]:
    """The gap leg's rows: its statement under the fact leg's parameters, with its
    tables."""
    sql, data = gap
    rows: list[dict[str, Any]] = await ch.query_all(sql, params, external_data=data)
    return rows


def overlaid(
    overlay: Overlay,
    fact_rows: list[dict[str, Any]],
    gap_rows: list[dict[str, Any]],
    *,
    mode: str,
    limit: int,
) -> list[dict[str, Any]]:
    """The fact leg's rows with the overlay's, the newer of the two for a key: a row of a
    key the overlay replaces through its version is dropped, as its publication will
    replace or retire it, and a gap row of a key ClickHouse already holds newer (a later
    revision published first) is dropped. The gap rows are marked `overlaid`. In the leg's
    order (`mode`'s), at most `limit`."""
    replaced = overlay.replaced
    rows = [r for r in fact_rows if int(r["version"]) > replaced.get(key_in_namespace(r), -1)]
    stored = {key_in_namespace(r): int(r["version"]) for r in rows}
    rows += [
        {**r, "overlaid": True}
        for r in gap_rows
        if int(r["version"]) > stored.get(key_in_namespace(r), -1)
    ]
    if mode in VECTOR_MODES:
        rows.sort(key=lambda r: float(r["value_distance"]))
    else:
        rows.sort(key=lambda r: (-float(r["rank_score"]), float(r["distance"]), r["memory_key"]))
    return rows[:limit]
