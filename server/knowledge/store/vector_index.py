"""The chunk statements of a namespace's document vector index: the rows a write copies
into `loom.chunk_vectors`, and what the index build (`server/core/vectors/index/build.py`)
sends on `loom.chunks` and the index table. The module is the build's `IndexStore`. The
statements on `loom.chunk_vector_state` are core's (`server/core/vectors/index/state.py`).

Every insert into `loom.chunk_vectors` carries `materialize_skip_indexes_on_insert = 0`:
the part is written without its graph, so the statement costs what the chunk insert
beside it costs, and a merge builds the graph. A part without a graph is scanned.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any, Protocol

from server.core import pg
from server.core.ch import statement_timeout
from server.core.ch_errors import error_code
from server.core.repo_base import _CHClient, _default_client
from server.core.schema import preflight
from server.core.vectors.index import pg_state
from server.core.vectors.index.domain import (
    COUNT_NAMES,
    FILL_TIME_LIMIT_SECONDS,
    METHOD,
    RESCORED_ROWS_PER_GRAPH,
)
from server.knowledge.domain.live_chunks import live_chunk_sql
from server.knowledge.domain.vector_index import DOCUMENT_INDEX, INDEX_COLUMNS
from server.knowledge.store.chunks import SERVED_SQL


class _SearchReader(Protocol):
    """What a search's candidate read needs of a client: a read sent with settings."""

    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = ...,
        *,
        settings: dict[str, Any] | None = ...,
    ) -> list[dict[str, Any]]: ...


# Every insert into the index table: the write waits for its rows, and the graph is
# left to a merge.
INDEX_INSERT_SETTINGS: dict[str, Any] = {
    "async_insert": 0,
    "wait_for_async_insert": 1,
    "materialize_skip_indexes_on_insert": 0,
}

_INDEX_COLUMNS = f"({', '.join(INDEX_COLUMNS)})"
# Rows of another model, or of another width than the index's, get no index row: a
# partition holds one model, and a part that holds a vector of another width cannot be
# merged into a part with a graph. A hidden chunk gets none either: the candidate read
# filters nothing after the graph, so it would take a slot a default search then drops.
_OF_MODEL = (
    "embedding_model = {model:String} AND embedding_dim = {dim:UInt16} "
    "AND length(embedding) = {dim:UInt16}"
)
_INDEXABLE = f"{_OF_MODEL} AND hidden = 0"


# The index rows of the chunks `chunks.copy_revision` copies, under the key the copy
# gives them. One row per key: a key is in a partition once. The copy gives every live
# ingestion of the revision the same version, so a chunk two of them hold (two writes
# of the source that raced, until the overtaken one is retired) is one key: its row is
# the newer ingestion's, the one that stays live where the chunks came from.
def _copy_revision(indexable: str) -> str:
    return (
        f"INSERT INTO loom.chunk_vectors {_INDEX_COLUMNS} "
        "SELECT org, {to_ns:String}, embedding_model, source_uri, chunk_idx, {to_v:UInt64}, "
        "agent, user_id, session_id, embedding FROM loom.chunks "
        "WHERE org = {org:String} AND source_uri = {uri:String} AND namespace = {ns:String} "
        f"AND {SERVED_SQL} AND {indexable} "
        "ORDER BY chunk_idx, doc_version DESC LIMIT 1 BY chunk_idx"
    )


COPY_REVISION = _copy_revision(_INDEXABLE)
# A re-flagged copy (`chunks.copy_revision` with flags): the chunks its flags leave
# visible, whatever the copied rows held.
COPY_REVISION_SHOWN = _copy_revision(f"{_OF_MODEL} AND has({{shown:Array(UInt32)}}, chunk_idx)")

# The index rows of a document's ingestions that hold none yet: a version retired
# before its namespace took the method has no row, and one written under it kept its
# row when it was retired. A chunk an erasure stamped is not copied.
FILL_VERSIONS = (
    f"INSERT INTO loom.chunk_vectors {_INDEX_COLUMNS} "
    "SELECT org, namespace, embedding_model, source_uri, chunk_idx, doc_version, "
    "agent, user_id, session_id, embedding FROM loom.chunks "
    "WHERE org = {org:String} AND namespace = {ns:String} AND source_uri = {uri:String} "
    "AND doc_version IN {vs:Array(UInt64)} AND doc_superseded_at IS NULL "
    f"AND {_INDEXABLE} AND (chunk_idx, doc_version) NOT IN ("
    "SELECT chunk_idx, doc_version FROM loom.chunk_vectors "
    "WHERE org = {org:String} AND namespace = {ns:String} "
    "AND embedding_model = {model:String} AND source_uri = {uri:String}) "
    "LIMIT 1 BY chunk_idx, doc_version"
)

# --- The index build (`server/core/vectors/index/build.py`) ---
#
# It issues two kinds of statement on `loom.chunk_vectors`: the `INSERT` below and the
# erasure step's `DROP PARTITION ID`. No row leaves the table one by one, and no
# statement asks for a merge.


_OF_INDEX = "org = {org:String} AND namespace = {ns:String} AND embedding_model = {model:String}"
_KEY = "source_uri, chunk_idx, doc_version"
_LIVE = live_chunk_sql(namespace="ns", model="model")
_RANGE = "source_uri > {after:String} AND source_uri <= {upto:String}"
# Where a batch that starts after `after` ends: the address of the last of the next
# `n` chunk rows, and how many there were.
BATCH_END = (
    "SELECT max(source_uri) AS upto, count() AS n FROM (SELECT source_uri FROM loom.chunks "
    f"WHERE {_OF_INDEX} AND source_uri > {{after:String}} ORDER BY source_uri LIMIT {{n:UInt32}})"
)
# The live chunks of a range of addresses that hold no index row: live chunks only, of
# the index's model and width only. One row per key: a key is in a partition once.
_MISSING_ROWS = (
    f"FROM loom.chunks WHERE org = {{org:String}} AND namespace = {{ns:String}} AND {_INDEXABLE} "
    f"AND {_LIVE} AND {_RANGE} AND ({_KEY}) NOT IN (SELECT {_KEY} FROM loom.chunk_vectors "
    f"WHERE {_OF_INDEX} AND {_RANGE}) LIMIT 1 BY {_KEY}"
)
MISSING = f"SELECT count() AS n FROM (SELECT {_KEY} {_MISSING_ROWS})"
# The fill: the index rows of at most `rows` of those chunks, copied inside ClickHouse.
# The limit bounds one statement by rows, whatever a single address holds. Run again,
# it copies the next rows, and nothing once the range lacks none.
FILL = (
    f"INSERT INTO loom.chunk_vectors {_INDEX_COLUMNS} "
    f"SELECT {', '.join(INDEX_COLUMNS)} {_MISSING_ROWS} LIMIT {{rows:UInt32}}"
)
# How much sooner than FILL_TIME_LIMIT_SECONDS a fill statement is stopped. A drop waits
# that limit from the fill start, which is stamped before the statement begins, and a
# statement stopped at its own limit has ended, with no part left to commit, by then.
# not a setting: the wait before a drop is derived from the same limit.
FILL_COMMIT_MARGIN_SECONDS = 20
# The fill statement's limit, in ClickHouse and in this process: the client drops a
# statement at its class deadline unless a scope names another.
FILL_SECONDS = FILL_TIME_LIMIT_SECONDS - FILL_COMMIT_MARGIN_SECONDS
FILL_SETTINGS: dict[str, Any] = {**INDEX_INSERT_SETTINGS, "max_execution_time": FILL_SECONDS}


def _counts(span: str) -> str:
    """The index rows of a range of addresses, their distinct keys, and their dead
    rows: those whose chunk is no longer live (retired, deleted or moved out)."""
    return (
        f"SELECT count() AS n, uniqExact({_KEY}) AS keys, countIf(({_KEY}) NOT IN ("
        f"SELECT {_KEY} FROM loom.chunks WHERE {_OF_INDEX} AND {_LIVE} AND {span})) AS dead "
        f"FROM loom.chunk_vectors WHERE {_OF_INDEX} AND {span}"
    )


# A walk counts the index one batch of addresses at a time, so no statement reads the
# whole partition. A key names its address, so the ranges' sums are the index's.
COUNTS = _counts(_RANGE)
# Past the last address that holds a chunk the range has no end: the rows of documents
# whose chunks are gone lie there too.
COUNTS_TAIL = _counts("source_uri > {after:String}")
COUNTS_SETTINGS: dict[str, Any] = {"max_execution_time": FILL_TIME_LIMIT_SECONDS}
PARTITION_IDS = (
    "SELECT DISTINCT _partition_id AS partition_id FROM loom.chunk_vectors "
    f"WHERE {_OF_INDEX} ORDER BY partition_id"
)
# The active parts of those partitions on the replica that answers. `estimate` is the
# rows a candidate read fetches at full precision: `graph_rows` at most from a part
# that holds a graph, and every row of a part that holds none, which is scanned.
PARTS = (
    "SELECT count() AS parts, sum(rows) AS n, sum(if(secondary_indices_uncompressed_bytes > 0, "
    "least(rows, {graph_rows:UInt32}), rows)) AS estimate, "
    "sum(secondary_indices_uncompressed_bytes) AS graph_bytes, "
    "sum(bytes_on_disk) AS disk_bytes FROM system.parts "
    "WHERE database = currentDatabase() AND table = {table:String} AND active "
    "AND partition_id IN {ids:Array(String)}"
)
# The namespace's live visible chunk rows of the serving model: what an index of it
# would hold.
LIVE_CHUNKS = f"SELECT count() AS n FROM loom.chunks WHERE {_OF_INDEX} AND {_LIVE} AND hidden = 0"
_SAMPLE = f"SELECT {_KEY} FROM loom.chunk_vectors WHERE {_OF_INDEX}"
# The key of one stored vector, and of a spread of them.
SAMPLE_ONE = f"{_SAMPLE} LIMIT 1"
SAMPLE = f"{_SAMPLE} ORDER BY cityHash64({_KEY}), {_KEY} LIMIT {{n:UInt32}}"
# How many of the keys a recall check kept the index holds, as the replica that answers
# reads it: a kept key names a stored vector only while its row is there.
HELD_KEYS = (
    f"SELECT uniqExact({_KEY}) AS n FROM loom.chunk_vectors WHERE {_OF_INDEX} "
    f"AND ({_KEY}) IN {{keys:Array(Tuple(String, UInt32, UInt64))}}"
)
# The candidates of a vector search through the index. Its `WHERE` holds partition-key
# columns only, so ClickHouse filters nothing after the graph and cannot return a
# short page for a reason the caller cannot see. The distance is exact: the graph's
# candidates are rescored from the table's own full-precision column. A retired
# version is flagged, not filtered. The settings travel beside the text: ClickHouse
# 26.4 refuses a bound parameter in a `SETTINGS` clause.
_REFERENCE = "{q:Array(Float32)}"
CANDIDATES = (
    "SELECT namespace, source_uri, chunk_idx, doc_version, "
    f"cosineDistance(embedding, {_REFERENCE}) AS distance, "
    "(org, namespace, embedding_model, source_uri, doc_version) IN ("
    "SELECT org, namespace, embedding_model, source_uri, doc_version "
    "FROM loom.chunk_supersessions "
    "WHERE org = {org:String} AND namespace IN {idx:Array(String)}) AS retired "
    "FROM loom.chunk_vectors WHERE org = {org:String} AND namespace IN {idx:Array(String)} "
    "AND embedding_model = {model:String} ORDER BY distance ASC LIMIT {c:UInt32}"
)
# The build's own reads search for a vector the index stores, named by its key. The
# statement takes the vector itself, as a scalar subquery ClickHouse evaluates before
# it reads the graph, so no vector passes through the process. The subquery is an
# aggregate, so it has a value on a table that holds no such row and ClickHouse can
# analyze the statement there: an empty vector. A key that left the index since it was
# sampled therefore fails the statement at the first row it compares: a stored vector
# and an empty one differ in size.
_OF_KEY = "({of_uri:String}, {of_idx:UInt32}, {of_v:UInt64})"
_STORED_VECTOR = (
    "(SELECT any(CAST(embedding AS Array(Float32))) FROM loom.chunk_vectors "
    f"WHERE {_OF_INDEX} AND ({_KEY}) = {_OF_KEY})"
)
# The candidate statement with the stored vector as its reference.
CANDIDATES_OF_STORED = f"WITH {_STORED_VECTOR} AS q {CANDIDATES.replace(_REFERENCE, 'q')}"
# What a reader keeps of those candidates: the nearest `k` keys, each once and with its
# distance, without the retired versions and without the chunk the vector came from.
# The candidate statement is the subquery: ClickHouse reads the graph for the inner
# `LIMIT` and filters the rows it returned, so a retired row still takes one of the
# candidates. Chunks at one distance (one text under many addresses) order by key, as
# the exact scan orders them. That orders the candidates the graph returned: of more
# such chunks than candidates it returns some, and the scan names others, so the recall
# check compares the distances as well (`neighbours_found`).
NEAREST_KEYS = (
    f"SELECT {_KEY}, distance FROM ({CANDIDATES_OF_STORED}) WHERE NOT retired "
    f"AND ({_KEY}) != {_OF_KEY} "
    f"ORDER BY distance ASC, {_KEY} LIMIT 1 BY {_KEY} LIMIT {{k:UInt32}}"
)
# The nearest live chunks of that vector by the exact scan of `loom.chunks`, without
# codes, each with its distance, the chunk the vector came from left out: what the
# recall check compares with. One row per key, its nearest: `loom.chunks` can hold a
# key in two live rows, and the index holds it once.
EXACT_NEIGHBOURS = (
    f"SELECT {_KEY}, cosineDistance(embedding, {_STORED_VECTOR}) AS distance "
    "FROM loom.chunks WHERE org = {org:String} AND namespace = {ns:String} "
    f"AND {_INDEXABLE} AND {_LIVE} AND ({_KEY}) != {_OF_KEY} "
    f"ORDER BY distance ASC, {_KEY} LIMIT 1 BY {_KEY} LIMIT {{k:UInt32}}"
)
# The namespaces that hold a row of the index table, read from the table's partition
# metadata, and of those the ones that hold no `method` row.
INDEXED = "SELECT org, namespace FROM loom.chunk_vectors GROUP BY org, namespace"
ORPHANS = (
    f"SELECT org, namespace FROM ({INDEXED}) "
    "WHERE (org, namespace) NOT IN (SELECT org, namespace FROM loom.chunk_vector_state FINAL "
    f"WHERE slot = '{METHOD}') ORDER BY org, namespace"
)
_HEX = re.compile(r"[0-9a-f]+")


async def insert_index_rows(rows: list[dict[str, Any]], *, ch: _CHClient | None = None) -> None:
    """The index rows of a chunk batch."""
    if not rows:
        return
    await (ch or _default_client()).insert(
        "loom.chunk_vectors", rows, settings=INDEX_INSERT_SETTINGS
    )


async def copy_revision_rows(
    org: str,
    namespace: str,
    source_uri: str,
    *,
    revision: int,
    upto_version: int,
    to_namespace: str,
    to_version: int,
    model: str,
    dim: int,
    shown: Sequence[int] | None = None,
    ch: _CHClient | None = None,
) -> None:
    """The index rows of the chunks `chunks.copy_revision` copies into `to_namespace` at
    `to_version`, inside ClickHouse: no vector passes through the process. `shown`: the
    chunks a re-flagged copy leaves visible, in place of the copied rows' own flag."""
    flagged = {} if shown is None else {"shown": list(shown)}
    await (ch or _default_client()).execute(
        COPY_REVISION if shown is None else COPY_REVISION_SHOWN,
        params=flagged
        | {
            "org": org,
            "ns": namespace,
            "uri": source_uri,
            "rev": revision,
            "v": upto_version,
            "to_ns": to_namespace,
            "to_v": to_version,
            "model": model,
            "dim": dim,
        },
        settings=INDEX_INSERT_SETTINGS,
    )


async def fill_versions(
    org: str,
    namespace: str,
    source_uri: str,
    versions: Sequence[int],
    *,
    model: str,
    dim: int,
    ch: _CHClient | None = None,
) -> None:
    """The index rows of these ingestions of a document that hold none yet, inside
    ClickHouse. Run again, it inserts nothing."""
    if not versions:
        return
    await (ch or _default_client()).execute(
        FILL_VERSIONS,
        params={
            "org": org,
            "ns": namespace,
            "uri": source_uri,
            "vs": list(versions),
            "model": model,
            "dim": dim,
        },
        settings=INDEX_INSERT_SETTINGS,
    )


async def batch_end(
    org: str, namespace: str, *, model: str, after: str, rows: int, ch: _CHClient | None = None
) -> tuple[str, bool]:
    """The address a batch of about `rows` chunk rows after `after` ends at, and whether
    it is the namespace's last. ('', True) when no chunk follows `after`."""
    row = await (ch or _default_client()).query_one(
        BATCH_END, {"org": org, "ns": namespace, "model": model, "after": after, "n": rows}
    )
    n = int((row or {}).get("n") or 0)
    return (str(row["upto"]) if row and n else "", n < rows)


def _range_params(
    org: str, namespace: str, model: str, dim: int, after: str, upto: str
) -> dict[str, Any]:
    return {
        "org": org,
        "ns": namespace,
        "model": model,
        "dim": dim,
        "after": after,
        "upto": upto,
    }


async def missing(
    org: str,
    namespace: str,
    *,
    model: str,
    dim: int,
    after: str,
    upto: str,
    ch: _CHClient | None = None,
) -> int:
    """The live chunks of a range of addresses that hold no index row."""
    row = await (ch or _default_client()).query_one(
        MISSING, _range_params(org, namespace, model, dim, after, upto)
    )
    return int((row or {}).get("n") or 0)


async def fill(
    org: str,
    namespace: str,
    *,
    model: str,
    dim: int,
    after: str,
    upto: str,
    rows: int,
    ch: _CHClient | None = None,
) -> None:
    """Copy the index rows of at most `rows` of those chunks, inside ClickHouse: no
    vector passes through the process, and the part is written without its graph."""
    with statement_timeout(FILL_SECONDS):
        await (ch or _default_client()).execute(
            FILL,
            params={**_range_params(org, namespace, model, dim, after, upto), "rows": rows},
            settings=FILL_SETTINGS,
        )


async def counts(
    org: str,
    namespace: str,
    *,
    model: str,
    after: str,
    upto: str | None,
    ch: _CHClient | None = None,
) -> dict[str, int]:
    """The index rows of the addresses after `after` up to `upto`, or of every address
    after `after` for None: how many (`n`), their distinct keys (`keys`) and the dead
    rows among them (`dead`)."""
    params: dict[str, Any] = {"org": org, "ns": namespace, "model": model, "after": after}
    with statement_timeout(FILL_TIME_LIMIT_SECONDS):
        rows = await (ch or _default_client()).query_all(
            COUNTS_TAIL if upto is None else COUNTS,
            params=params if upto is None else {**params, "upto": upto},
            settings=COUNTS_SETTINGS,
        )
    return {name: int(rows[0][name]) for name in COUNT_NAMES}


async def parts(
    org: str, namespace: str, *, model: str, ch: _CHClient | None = None
) -> dict[str, int]:
    """The index's active parts on the replica that answers: how many (`parts`), their
    rows (`n`), the rescoring estimate (`estimate`) and the bytes of their graphs
    (`graph_bytes`) and their bytes on disk (`disk_bytes`). The partition ids are read
    under the namespace's own predicate and checked to be hexadecimal before they name
    a partition."""
    ch = ch or _default_client()
    rows = await ch.query_all(PARTITION_IDS, params={"org": org, "ns": namespace, "model": model})
    ids = [str(row["partition_id"]) for row in rows]
    if not all(_HEX.fullmatch(i) for i in ids):
        raise ValueError("loom.chunk_vectors returned a partition id that is not hexadecimal")
    names = ("parts", "n", "estimate", "graph_bytes", "disk_bytes")
    if not ids:
        return dict.fromkeys(names, 0)
    row = await ch.query_one(
        PARTS,
        {"table": DOCUMENT_INDEX.index_name, "ids": ids, "graph_rows": RESCORED_ROWS_PER_GRAPH},
    )
    if row is None:
        raise ValueError("system.parts returned no row for loom.chunk_vectors")
    return {name: int(row[name] or 0) for name in names}


async def live_chunks(org: str, namespace: str, *, model: str, ch: _CHClient | None = None) -> int:
    """The namespace's live chunk rows of `model`."""
    row = await (ch or _default_client()).query_one(
        LIVE_CHUNKS, {"org": org, "ns": namespace, "model": model}
    )
    return int((row or {}).get("n") or 0)


async def oldest_clickhouse_version(*, ch: _CHClient | None = None) -> str:
    """The oldest version among ClickHouse's replicas: every replica of the configured
    cluster must answer, and a server without that cluster is one node."""
    client = ch or _default_client()
    try:
        rows = await client.query_all(preflight.replica_versions_sql())
    except Exception as e:
        if error_code(e) != preflight.CLUSTER_DOESNT_EXIST:
            raise
        rows = await client.query_all("SELECT version()")
    versions = [str(value) for row in rows for value in row.values()]
    return min(versions, key=preflight.version_key)


async def sample(
    org: str, namespace: str, *, model: str, vectors: int, ch: _CHClient | None = None
) -> list[tuple[str, int, int]]:
    """The keys of up to `vectors` stored vectors of the index."""
    params: dict[str, Any] = {"org": org, "ns": namespace, "model": model}
    client = ch or _default_client()
    if vectors == 1:
        rows = await client.query_all(SAMPLE_ONE, params=params)
    else:
        rows = await client.query_all(SAMPLE, params={**params, "n": vectors})
    return [_key(r) for r in rows]


async def held_keys(
    org: str,
    namespace: str,
    *,
    model: str,
    keys: Sequence[tuple[str, int, int]],
    ch: _CHClient | None = None,
) -> int:
    """How many of `keys` the index holds."""
    row = await (ch or _default_client()).query_one(
        HELD_KEYS, {"org": org, "ns": namespace, "model": model, "keys": list(keys)}
    )
    return int((row or {}).get("n") or 0)


def _key(row: dict[str, Any]) -> tuple[str, int, int]:
    return str(row["source_uri"]), int(row["chunk_idx"]), int(row["doc_version"])


def _distances(rows: list[dict[str, Any]]) -> dict[tuple[str, int, int], float]:
    """Each row's key with its distance, in the rows' order. The statement returns a
    key once."""
    return {_key(r): float(r["distance"]) for r in rows}


def _search_settings(candidate_list: int, seconds: int) -> dict[str, Any]:
    """What a read through the index's graph is sent with."""
    return {
        "vector_search_with_rescoring": 1,
        "hnsw_candidate_list_size_for_search": candidate_list,
        "max_execution_time": seconds,
    }


def _stored_params(
    org: str, namespace: str, model: str, of: tuple[str, int, int], count: int
) -> dict[str, Any]:
    """The parameters of a candidate read whose reference is the stored vector `of`."""
    return {
        "org": org,
        "ns": namespace,
        "idx": [namespace],
        "model": model,
        "of_uri": of[0],
        "of_idx": of[1],
        "of_v": of[2],
        "c": count,
    }


async def candidates(
    org: str,
    namespaces: Sequence[str],
    *,
    model: str,
    vector: Sequence[float],
    count: int,
    candidate_list: int,
    seconds: int,
    ch: _SearchReader | None = None,
) -> list[dict[str, Any]]:
    """The `count` index rows of the namespaces nearest to `vector`, nearest first, each
    with its exact distance and whether its version is retired: a search's read
    through the index. The read has `seconds`, in ClickHouse and in this process."""
    with statement_timeout(seconds):
        return await (ch or _default_client()).query_all(
            CANDIDATES,
            params={
                "org": org,
                "idx": list(namespaces),
                "model": model,
                "q": list(vector),
                "c": count,
            },
            settings=_search_settings(candidate_list, seconds),
        )


async def candidates_of_stored(
    org: str,
    namespace: str,
    *,
    model: str,
    of: tuple[str, int, int],
    count: int,
    candidate_list: int,
    seconds: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The `count` index rows of the namespace nearest to the stored vector of the key
    `of`, nearest first, each with its exact distance and whether its version is
    retired. The read has `seconds`, in ClickHouse and in this process."""
    with statement_timeout(seconds):
        return await (ch or _default_client()).query_all(
            CANDIDATES_OF_STORED,
            params=_stored_params(org, namespace, model, of, count),
            settings=_search_settings(candidate_list, seconds),
        )


async def nearest_keys(
    org: str,
    namespace: str,
    *,
    model: str,
    of: tuple[str, int, int],
    count: int,
    candidate_list: int,
    seconds: int,
    keys: int,
    ch: _CHClient | None = None,
) -> dict[tuple[str, int, int], float]:
    """The nearest `keys` keys among the `count` candidates of the stored vector of the
    key `of` in the namespace's index, each once with its distance and nearest first,
    without the retired versions and without the chunk `of`."""
    with statement_timeout(seconds):
        rows = await (ch or _default_client()).query_all(
            NEAREST_KEYS,
            params={**_stored_params(org, namespace, model, of, count), "k": keys},
            settings=_search_settings(candidate_list, seconds),
        )
    return _distances(rows)


async def exact_neighbours(
    org: str,
    namespace: str,
    *,
    model: str,
    dim: int,
    of: tuple[str, int, int],
    count: int,
    ch: _CHClient | None = None,
) -> dict[tuple[str, int, int], float]:
    """The keys of the `count` live chunks nearest to the stored vector of the key `of`
    by the exact scan, each with its distance and nearest first, without the chunk
    `of`."""
    rows = await (ch or _default_client()).query_all(
        EXACT_NEIGHBOURS,
        params={
            "org": org,
            "ns": namespace,
            "model": model,
            "dim": dim,
            "of_uri": of[0],
            "of_idx": of[1],
            "of_v": of[2],
            "k": count,
        },
    )
    return _distances(rows)


async def orphans(*, ch: _CHClient | None = None) -> list[tuple[str, str]]:
    """Every (org, namespace) that holds a row of the index table and no `method` row.
    Under the Postgres authority the partitions are read first, then the method rows:
    a method written before the second read keeps its namespace's partitions, as one
    written before the joined statement does. A name Postgres cannot store holds no
    method row there."""
    client = ch or _default_client()
    if not pg.enabled():
        rows = await client.query_all(ORPHANS)
        return [(str(r["org"]), str(r["namespace"])) for r in rows]
    indexed = await client.query_all(INDEXED)
    methods, _now_ms = await pg_state.read_slots((METHOD,))
    held = {(r["org"], r["namespace"]) for r in methods}
    return sorted(key for r in indexed if (key := (str(r["org"]), str(r["namespace"]))) not in held)
