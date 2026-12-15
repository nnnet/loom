"""The gap leg: under the Postgres authority, the fact leg's statement over a namespace's
overlay, the search documents of revisions ClickHouse may not hold yet (`Overlay`), bound
as parameters, run beside the fact leg; and the fact leg's rows merged with its rows.
ClickHouse scores both with the same expressions, so an overlaid row ranks as it will
once published. docs/architecture/storage-authority.md, "Search".
"""

from __future__ import annotations

import calendar
import json
from datetime import datetime
from typing import Any

from server.core.ch import QueryVector
from server.memory.app.retrieval.fact_rank import _FactRankTerms
from server.memory.app.retrieval.fact_sql import VECTOR_MODES, fact_columns, fact_order
from server.memory.domain.search_types import SearchQuery, key_in_namespace

# Each column of loom.memory_embeddings but its vectors, which are bound one parameter
# each, and its MATERIALIZED columns (`_DERIVED`), typed as the table types them, so the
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


def _json(document: dict[str, Any]) -> str:
    """A search document as one JSONEachRow line, without its vectors; a datetime as its
    second since the epoch, naive ones being UTC, as the server writes them."""

    def encode(value: Any) -> Any:
        if isinstance(value, datetime):
            return calendar.timegm(value.utctimetuple())
        raise TypeError(f"no JSON for {type(value).__name__}")

    columns = {k: v for k, v in document.items() if k not in ("embedding", "memory_key_embedding")}
    return json.dumps(columns, default=encode, ensure_ascii=False)


def gap_leg_sql(
    q: SearchQuery, where: list[str], params: dict[str, Any], t: _FactRankTerms
) -> tuple[str, dict[str, Any]] | None:
    """The gap leg's statement and its parameters (`params` and each document's), or None
    when the overlay holds no document: the fact leg's select list (`t`, set by
    `_fact_leg_sql`), WHERE and order over the documents, one `format` row a document with
    its vectors cast to the table's BFloat16, so a distance is the stored row's to the bit.
    The key embedding is bound only when the key axis reads it."""
    if q.overlay is None or not q.overlay.documents:
        return None
    key_axis = t.distance_expr != "value_distance"
    bound = {**params, "gap_columns": COLUMNS}
    selects = []
    # A parameter a document and a vector: one form field carries at most 128 KiB, and
    # one 3,072-dim vector's text can take 75 KiB of it.
    for i, document in enumerate(q.overlay.documents):
        bound[f"gap_row_{i}"] = _json(document)
        bound[f"gap_vec_{i}"] = QueryVector(document["embedding"])
        vectors = f"CAST({{gap_vec_{i}:Array(Float32)}} AS Array(BFloat16)) AS embedding"
        if key_axis:
            bound[f"gap_key_{i}"] = QueryVector(document["memory_key_embedding"])
            vectors += (
                f", CAST({{gap_key_{i}:Array(Float32)}} AS Array(BFloat16)) AS memory_key_embedding"
            )
        selects.append(
            f"SELECT *, {vectors} "
            f"FROM format(JSONEachRow, {{gap_columns:String}}, {{gap_row_{i}:String}})"
        )
    derived = ", ".join(f"{expr} AS {name}" for name, expr in DERIVED.items())
    sql = f"""
        SELECT
{fact_columns(t)}
        FROM (SELECT *, {derived} FROM ({" UNION ALL ".join(selects)})) AS e
        WHERE {" AND ".join(where)}
        {fact_order(q)}
        LIMIT {{internal_limit:UInt32}}
    """
    return sql, bound


def overlaid(
    q: SearchQuery, fact_rows: list[dict[str, Any]], gap_rows: list[dict[str, Any]], limit: int
) -> list[dict[str, Any]]:
    """The fact leg's rows with the overlay's, the newer of the two for a key: a row of a
    key the overlay replaces through its version is dropped, as its publication will
    replace or retire it, and a gap row of a key ClickHouse already holds newer (a later
    revision published first) is dropped. The gap rows are marked `overlaid`. In the leg's
    order, at most `limit`."""
    replaced = q.overlay.replaced if q.overlay is not None else {}
    rows = [r for r in fact_rows if int(r["version"]) > replaced.get(key_in_namespace(r), -1)]
    stored = {key_in_namespace(r): int(r["version"]) for r in rows}
    rows += [
        {**r, "overlaid": True}
        for r in gap_rows
        if int(r["version"]) > stored.get(key_in_namespace(r), -1)
    ]
    if q.search_mode in VECTOR_MODES:
        rows.sort(key=lambda r: float(r["value_distance"]))
    else:
        rows.sort(key=lambda r: (-float(r["rank_score"]), float(r["distance"]), r["memory_key"]))
    return rows[:limit]
