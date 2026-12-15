"""A namespace's document vector index: its `IndexSpec`, the document bounds of its
build, and what a chunk write copies into it. The slots, the build's values and the
bounds every index shares are in `server/core/vectors/index/domain.py`.

Pure: no I/O.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, Final

from server.core.vectors.index.domain import READY_AT, IndexSpec, IndexState
from server.settings import settings

DOCUMENT_INDEX: Final = IndexSpec(
    index_table="loom.chunk_vectors",
    state_table="loom.chunk_vector_state",
    migration=155,  # tests/unit/test_vector_index_state.py ties it to the file
    worker="knowledge_vector_index",
    cap=lambda: settings.knowledge_vector_index_max_namespaces_per_org,
    state_in_postgres=True,
)

# Provisional, until a measurement on a corpus of production size pins them.
# The rows one fill statement copies, about.
# not a setting: a fill statement must end inside FILL_TIME_LIMIT_SECONDS.
FILL_BATCH_ROWS: Final = 40_000
# The keys a reader of the candidates takes beyond its page: an index row whose chunk
# is no longer live uses one up.
CANDIDATE_SPARE_KEYS: Final = 10
# Dead rows (index rows whose chunk is no longer live) that start a build: this share
# of the partition, or any at all once the build is this old.
DEAD_ROWS_SHARE: Final = 0.2
# not a setting: it is how long a retired chunk's vector stays in the index table.
DEAD_ROWS_SECONDS: Final = 7 * 86400

INDEX_NOT_WRITTEN: Final = (
    "The namespace's vector index could not be written. Retry, or set the namespace's "
    "document vector search method to brute_force."
)

# What an index row copies from the chunk row it mirrors: the key and the identity
# columns. `actor` and `source_class` stay in `loom.chunks`, where every read that
# returns a chunk takes them from.
INDEX_COLUMNS: Final = (
    "org",
    "namespace",
    "embedding_model",
    "source_uri",
    "chunk_idx",
    "doc_version",
    "agent",
    "user_id",
    "session_id",
    "embedding",
)

# A chunk's key in a namespace's index: its address, its position and its ingestion.
Key = tuple[str, int, int]


def parse_key(raw: Any) -> Key:
    """A chunk key as a `build` row's `detail` holds it: a list of three values."""
    uri, idx, version = raw
    return str(uri), int(idx), int(version)


def worn(counts: Mapping[str, int], state: IndexState) -> bool:
    """Whether the index is to be built again from an empty partition: it holds a key
    twice (two fills inserted one row), or its dead rows, the rows whose chunk is no
    longer live, passed their bound: a share of the partition, or any at all in a
    build that has been ready for seven days."""
    ready_ms = state.ages_ms.get(READY_AT, 0)
    return (
        counts["n"] != counts["keys"]
        or counts["dead"] > DEAD_ROWS_SHARE * counts["n"]
        or bool(counts["dead"] and ready_ms > DEAD_ROWS_SECONDS * 1000)
    )


# A chunk's key across namespaces, as a search's keyed read takes it.
ChunkKey = tuple[str, str, int, int]


def nearest_unretired(
    candidates: Iterable[Mapping[str, Any]], keep: int
) -> tuple[dict[ChunkKey, float], bool]:
    """Of a candidate read's rows, nearest first: the first `keep` keys whose version
    is not flagged retired, each once with its distance, and whether more such keys
    followed them."""
    nearest: dict[ChunkKey, float] = {}
    more = False
    for row in candidates:
        if row["retired"]:
            continue
        key = (
            str(row["namespace"]),
            str(row["source_uri"]),
            int(row["chunk_idx"]),
            int(row["doc_version"]),
        )
        if key in nearest:
            continue
        if len(nearest) == keep:
            more = True
            break
        nearest[key] = float(row["distance"])
    return nearest, more


def index_rows(
    rows: Iterable[Mapping[str, Any]], *, namespaces: frozenset[str], model: str, width: int
) -> list[dict[str, Any]]:
    """The index rows of a chunk batch: one for every chunk row of a namespace in
    `namespaces` whose vector is `model`'s and `width` wide, the width the index is
    declared for. Rows of another model, or of another width than the index's, get no
    index row: a partition holds one model, and a part that holds a vector of another
    width cannot be merged into a part with a graph."""
    return [
        {column: r[column] for column in INDEX_COLUMNS}
        for r in rows
        if r["namespace"] in namespaces
        and r["embedding_model"] == model
        and r["embedding_dim"] == width
        and len(r["embedding"]) == width
    ]
