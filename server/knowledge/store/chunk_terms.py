"""The statements on `loom.chunk_terms`, the postings of loom.chunks, outside an
erasure. The view `loom.chunk_terms_mv` writes the rows inside each chunk insert; this
module removes them when a write removes its own chunks or the retired-version purge
deletes a version's (that purge's read of whether a namespace holds a posting is in
`server/knowledge/store/retired_purge.py`), and holds what the worker
`knowledge_chunk_terms` sends: the read of every namespace's chunks and state, the
sweep's reads and its fill, the read of the versions whose chunks are gone, and the
`terms` row of `loom.chunk_vector_state`, which that worker alone writes. It also holds
what knowledge.search's ranked lexical leg reads of a namespace whose postings are
complete: the ranking, the keys of the ranked ids, the statement that orders one tie
group by distance, and the count of chunk rows a search compares with the namespace's
chunks before it trusts the postings. Last, it holds what a report of the postings
reads (`knowledge.inspect`, `loom lexical-postings-status`), whose two counts are the
ones a search compares, built from the same fragments, and the `terms_reset` row,
which `loom lexical-postings-reset` alone writes.

Under the Postgres authority both slots are Postgres rows (`pg_state`): a write is
`pg_state`'s, and a read that joins the state with the chunks reads ClickHouse's counts
alone, then the rows, and joins them here in the statement's order."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any

from server.core import bm25, pg, rmt_carry
from server.core.ch import (
    class_timeout_s,
    late_send,
    own_write_reads,
    start_guard,
    statement_timeout,
)
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.core.vectors.index import pg_state
from server.core.vectors.index.state import STATE_WRITE_SETTINGS, age_ms_sql, write_layered_sql
from server.core.vectors.search_settings import vector_search_settings
from server.knowledge.domain.chunk_terms import (
    CHECKED_AT,
    CHUNK_ROWS,
    COMPLETE,
    FILL_SECONDS,
    FILLING,
    NOT_ACCESS_LIST_SQL,
    PHASE_RESET,
    SUSPECTS,
    TERM_ROWS,
    TERMS,
    TERMS_RESET,
    TERMS_TIMES,
    UNCHECKED,
    VERSION_ID_SQL,
    VIEW_FILTER_SQL,
    WITH_TEXT_SQL,
    WITH_VECTOR_SQL,
    Cursor,
    TermsState,
    postings_rows,
    terms_rows,
    terms_state,
    version_id_sql,
    view_select_sql,
    with_chunks,
)
from server.knowledge.domain.live_chunks import live_chunk_sql
from server.knowledge.store import lexical

log = logging.getLogger(__name__)

# The ids of the versions bound as `{rows:Array(Tuple(String, UInt64))}` in the namespace
# bound as `{ns:String}`. A table-less read computes them and the deletes bind its
# answer: the oldest release Loom runs on takes no array computed inside a delete as the
# set of an `IN`.
_VERSION_IDS = (
    f"arrayMap(r -> {version_id_sql('{ns:String}', 'r.1', 'r.2')}, "
    "{rows:Array(Tuple(String, UInt64))})"
)


# The rows of the versions bound as `{ids:Array(UInt64)}`: their term rows, and every row.
_NAMESPACE = "org = {org:String} AND namespace = {ns:String}"
_OF_VERSIONS = "version_id IN {ids:Array(UInt64)}"
_TERM_ROWS_OF_VERSIONS = f"{_NAMESPACE} AND {TERM_ROWS} AND {_OF_VERSIONS}"
_ROWS_OF_VERSIONS = f"{_NAMESPACE} AND {_OF_VERSIONS}"


async def delete_versions(
    org: str,
    namespace: str,
    versions: Sequence[tuple[str, int]],
    *,
    ch: _CHClient | None = None,
) -> bool:
    """Delete the postings of these (source, version) pairs, after their chunks: the
    term rows, then every row left once a count finds no term row of the versions. A
    term row carries no writer, so the chunk row is what an erasure of the writer and its
    census find a chunk's words by, and it stays while one of them is stored. The second
    delete names both kinds of row: a chunk of the versions written after the count has
    its term rows in no earlier delete. The term rows' delete is waited for on every
    replica, since the count reads it back; the second is not: no caller reads it back.
    False when term rows stayed, so their chunk rows did."""
    if not versions:
        return True
    ch = ch or _default_client()
    row = await ch.query_one(
        f"SELECT {_VERSION_IDS} AS ids",
        params={"ns": namespace, "rows": [(u, int(v)) for u, v in versions]},
    )
    return await delete_version_ids(
        org, namespace, [int(i) for i in row["ids"]] if row else [], ch=ch
    )


async def delete_version_ids(
    org: str, namespace: str, ids: Sequence[int], *, ch: _CHClient | None = None
) -> bool:
    """Delete the postings of the versions these ids name, as `delete_versions` does:
    the term rows, a count of the term rows left, and every row once none is. False
    when term rows stayed, so their chunk rows did."""
    ch = ch or _default_client()
    params = {"org": org, "ns": namespace, "ids": [int(i) for i in ids]}
    await ch.execute(
        f"DELETE FROM loom.chunk_terms WHERE {_TERM_ROWS_OF_VERSIONS} "
        "SETTINGS lightweight_deletes_sync = 2",
        params=params,
    )
    # The sort key orders a namespace's rows by term, so the count reads every term range
    # of the namespace: it takes the DDL class's deadline, as the delete it reads back
    # does, where the read deadline would stop the caller on a large namespace. With
    # `ch_timeout_ddl_s` 0 the scope sets nothing and the read deadline stands.
    with statement_timeout(class_timeout_s("ddl")):
        left = await ch.query_one(
            f"SELECT count() AS term_rows FROM loom.chunk_terms WHERE {_TERM_ROWS_OF_VERSIONS}",
            params=params,
        )
    if left and int(left["term_rows"]):
        log.warning(
            "knowledge: %d term rows of loom.chunk_terms are stored after their delete; "
            "their chunk rows stay for an erasure to find them",
            int(left["term_rows"]),
        )
        return False
    await ch.execute(
        f"DELETE FROM loom.chunk_terms WHERE {_ROWS_OF_VERSIONS} "
        "SETTINGS lightweight_deletes_sync = 0",
        params=params,
    )
    return True


# --- The worker `knowledge_chunk_terms` ---

_OF_MODEL = f"{_NAMESPACE} AND embedding_model = {{model:String}}"
# A sweep walks a namespace's chunks of one model along this key. The bound on the
# address alone is what the primary key takes; the pair cuts inside one address.
_KEY = "(source_uri, chunk_idx)"
_AFTER = (
    f"source_uri >= {{after_uri:String}} AND {_KEY} > ({{after_uri:String}}, {{after_idx:UInt32}})"
)
_UPTO = (
    f"source_uri <= {{upto_uri:String}} AND {_KEY} <= ({{upto_uri:String}}, {{upto_idx:UInt32}})"
)
# The start of a sweep: no chunk has an empty address.
START: Cursor = ("", 0)
# Where a batch that starts after a key ends: the key of the last of the next `n` chunk
# rows, and how many there were. It reads the key columns alone, in key order.
BATCH_END = (
    f"SELECT max({_KEY}) AS upto, count() AS n FROM (SELECT source_uri, chunk_idx "
    f"FROM loom.chunks WHERE {_OF_MODEL} AND {_AFTER} "
    "ORDER BY org, namespace, embedding_model, source_uri, chunk_idx LIMIT {n:UInt32})"
)
# The chunks of a batch that lack postings: those the view would write, retired versions
# included, whose chunk row is not stored. The set they are compared with holds the
# stored chunk rows of the batch's versions alone. The chunks' key reads those versions
# as one range, and the postings' key reads the granules their ids lie in, so the set
# does not grow with the namespace, and the read stops growing once the namespace's
# chunk rows fill more granules than a batch has versions.
_LACKING = (
    f"{_OF_MODEL} AND {_AFTER} AND {_UPTO} AND ({VERSION_ID_SQL}, chunk_idx) NOT IN ("
    f"SELECT version_id, chunk_idx FROM loom.chunk_terms WHERE {_NAMESPACE} AND {CHUNK_ROWS} "
    f"AND version_id IN (SELECT {VERSION_ID_SQL} FROM loom.chunks "
    f"WHERE {_OF_MODEL} AND {_AFTER} AND {_UPTO}))"
)
MISSING = f"SELECT count() AS n FROM loom.chunks WHERE {VIEW_FILTER_SQL} AND {_LACKING}"
# The fill: the postings of those chunks, by the view's own select, inside ClickHouse.
# It refuses to start after `start_by` (ClickHouse's clock, epoch milliseconds), so a
# statement the client sends again after a network error, or one held behind others,
# reads no chunk later than the wait of an erasure allows for.
FILL = (
    "INSERT INTO loom.chunk_terms (org, namespace, term, version_id, chunk_idx, term_count, "
    "doc_len, shared, hidden, source_uri, doc_version, user_id) "
    + view_select_sql(f"{start_guard('{start_by:Int64}')} AND {_LACKING}")
)
# The fill is stopped at its limit, in ClickHouse and in this process. Each call carries
# its own deduplication token (CHClient.execute), so a statement sent again after a
# network error lands once and a namespace filled again after a reset is not dropped
# as a copy of its first fill.
FILL_SETTINGS: dict[str, Any] = {"max_execution_time": FILL_SECONDS}
# The version ids of a namespace's chunk rows that no chunk the view would write holds:
# the first `n` in id order, or those among the ids bound as `ids`.
ORPHANS = (
    f"SELECT DISTINCT version_id FROM loom.chunk_terms WHERE {_NAMESPACE} AND {CHUNK_ROWS}<ids> "
    f"AND version_id NOT IN (SELECT {VERSION_ID_SQL} FROM loom.chunks "
    f"WHERE {_OF_MODEL} AND {VIEW_FILTER_SQL}) ORDER BY version_id LIMIT {{n:UInt32}}"
)
ORPHANS_FIRST = ORPHANS.replace("<ids>", "")
ORPHANS_AMONG = ORPHANS.replace("<ids>", f" AND {_OF_VERSIONS}")
READ_SETTINGS: dict[str, Any] = {"max_execution_time": FILL_SECONDS}
# Unfinished mutations of the postings table: an erasure's delete, or one of the worker's.
UNFINISHED = (
    "SELECT count() AS n FROM system.mutations "
    "WHERE database = currentDatabase() AND table = 'chunk_terms' AND is_done = 0"
)
# Active parts of loom.chunks that hold rows and no stored `doc_len`, and the table's
# unfinished mutations.
LENGTH_PARTS = (
    "SELECT (SELECT count() FROM system.parts WHERE database = currentDatabase() "
    "AND table = 'chunks' AND active AND rows > 0 AND name NOT IN ("
    "SELECT name FROM system.parts_columns WHERE database = currentDatabase() "
    "AND table = 'chunks' AND active AND column = 'doc_len')) AS lacking, "
    "(SELECT count() FROM system.mutations WHERE database = currentDatabase() "
    "AND table = 'chunks' AND is_done = 0) AS mutating"
)
MATERIALIZE_LENGTH = (
    "ALTER TABLE loom.chunks MATERIALIZE COLUMN doc_len SETTINGS mutations_sync = 0"
)


# One row per namespace that holds a chunk of the model the view would write, or a row
# of either slot: its chunks, the newest row of each slot, and every age by ClickHouse's
# own clock. The namespaces with no `terms` row come first, then those still filling,
# then the complete ones, the largest first in each: the side of the join a namespace
# lacks reads as empty, not NULL, whatever the server's profile says, since NULL would
# sort those namespaces last.
_CHUNKS = (
    "SELECT org, toString(namespace) AS namespace, count() AS chunks FROM loom.chunks "
    f"WHERE embedding_model = {{model:String}} AND {VIEW_FILTER_SQL}<of> "
    "GROUP BY org, namespace"
)
_STATES = (
    "SELECT org, namespace, chunks, terms, terms_detail, terms_age_ms, reset, "
    + ", ".join(f"{key}_age_ms" for key in TERMS_TIMES)
    + f" FROM ({_CHUNKS}) AS held FULL JOIN (SELECT org, namespace, "
    f"anyIf(value, slot = '{TERMS}') AS terms, anyIf(detail, slot = '{TERMS}') AS terms_detail, "
    f"anyIf(age_ms, slot = '{TERMS}') AS terms_age_ms, "
    f"anyIf(toUnixTimestamp64Milli(written_at), slot = '{TERMS_RESET}') AS reset, "
    + ", ".join(
        f"anyIf({age_ms_sql(key)}, slot = '{TERMS}') AS {key}_age_ms" for key in TERMS_TIMES
    )
    + " FROM (SELECT org, namespace, slot, value, detail, written_at, "
    "dateDiff('millisecond', written_at, now64(3)) AS age_ms "
    f"FROM loom.chunk_vector_state FINAL WHERE slot IN ('{TERMS}', '{TERMS_RESET}')<of>) "
    "GROUP BY org, namespace) AS state USING (org, namespace) "
    f"ORDER BY terms != '', terms = '{COMPLETE}', chunks DESC, org, namespace "
    "SETTINGS join_use_nulls = 0"
)
STATES = _STATES.replace("<of>", "")
STATE = _STATES.replace("<of>", f" AND {_NAMESPACE}")
# The chunks half alone, which the Postgres authority joins with its rows.
CHUNKS = _CHUNKS.replace("<of>", "")
NAMESPACE_CHUNKS = _CHUNKS.replace("<of>", f" AND {_NAMESPACE}")
_SLOTS = (TERMS, TERMS_RESET)
# The namespace's `terms` row, newer than the one it holds, in the layers every state
# row with times is written in: the start of a fill statement is the clock of the
# replica that runs the insert.
WRITE_TERMS = write_layered_sql("loom.chunk_vector_state", TERMS)


async def states(*, model: str, ch: _CHClient | None = None) -> list[TermsState]:
    """Every namespace of the deployment that holds a chunk of `model` the view would
    write or a row of either slot: those with no `terms` row first, then those still
    filling, then the complete ones, the largest first in each. It reads the filter's
    columns of every chunk row, so it takes the limit of the sweep's reads and not the
    read deadline. From Postgres a `terms` row's suspects come back cut to the first
    (`whole` reads them all)."""
    client = ch or _default_client()
    if pg.enabled():
        with own_write_reads(), statement_timeout(FILL_SECONDS):
            counts = await client.query_all(CHUNKS, params={"model": model}, settings=READ_SETTINGS)
        held, now_ms = await pg_state.read_slots(_SLOTS, sample=SUSPECTS)
        return [terms_state(row) for row in with_chunks(counts, terms_rows(held, now_ms))]
    with own_write_reads(), statement_timeout(FILL_SECONDS):
        rows = await client.query_all(STATES, params={"model": model}, settings=READ_SETTINGS)
    return [terms_state(row) for row in rows]


async def state(org: str, namespace: str, *, model: str, ch: _CHClient | None = None) -> TermsState:
    """One namespace as `states` reads it, its whole detail; every value empty when it
    holds neither."""
    client = ch or _default_client()
    params = {"org": org, "ns": namespace, "model": model}
    if pg.enabled():
        with own_write_reads():
            counts = await client.query_all(NAMESPACE_CHUNKS, params=params)
        held, now_ms = await pg_state.read_slots(_SLOTS, org=org, namespace=namespace)
        rows = with_chunks(counts, terms_rows(held, now_ms))
    else:
        with own_write_reads():
            rows = await client.query_all(STATE, params=params)
    return terms_state(rows[0] if rows else {"org": org, "namespace": namespace})


async def whole(state: TermsState) -> TermsState:
    """`state` with the whole detail of its `terms` row: from Postgres the read of every
    namespace cuts its suspects to the first. As it is when the row is gone."""
    if not pg.enabled():
        return state
    held, now_ms = await pg_state.read_slots(_SLOTS, org=state.org, namespace=state.namespace)
    rows = terms_rows(held, now_ms)
    return terms_state({**rows[0], "chunks": state.chunks}) if rows else state


async def write_terms(
    org: str,
    namespace: str,
    value: str,
    *,
    detail: str,
    keep: Sequence[str] = (),
    stamp: Sequence[str] = (),
    actor: str,
    ch: _CHClient | None = None,
) -> None:
    """The namespace's `terms` row, newer than the one it holds: `detail`, over the
    times of the held row named in `keep`, with ClickHouse's clock under each key of
    `stamp`."""
    if pg.enabled():
        await pg_state.write_terms(
            org, namespace, value, detail=detail, keep=keep, stamp=stamp, actor=actor
        )
        return
    await (ch or _default_client()).execute(
        WRITE_TERMS,
        params={
            "org": org,
            "ns": namespace,
            "value": value,
            "detail": detail,
            "keep": list(keep),
            "stamp": list(stamp),
            "actor": actor,
        },
        settings=STATE_WRITE_SETTINGS,
    )


def _range(org: str, namespace: str, model: str, after: Cursor, upto: Cursor) -> dict[str, Any]:
    return {
        "org": org,
        "ns": namespace,
        "model": model,
        "after_uri": after[0],
        "after_idx": after[1],
        "upto_uri": upto[0],
        "upto_idx": upto[1],
    }


async def batch_end(
    org: str,
    namespace: str,
    *,
    model: str,
    after: Cursor,
    rows: int,
    ch: _CHClient | None = None,
) -> tuple[Cursor, int]:
    """The key a batch of `rows` chunk rows after `after` ends at, and how many rows it
    holds: fewer than `rows` at the namespace's end, 0 when no chunk follows `after`."""
    row = await (ch or _default_client()).query_one(
        BATCH_END,
        {"org": org, "ns": namespace, "model": model}
        | {"after_uri": after[0], "after_idx": after[1], "n": rows},
    )
    n = int((row or {}).get("n") or 0)
    if not row or not n:
        return after, 0
    uri, idx = row["upto"]
    return (str(uri), int(idx)), n


async def missing(
    org: str,
    namespace: str,
    *,
    model: str,
    after: Cursor,
    upto: Cursor,
    ch: _CHClient | None = None,
) -> int:
    """The chunks of the batch the view would write that hold no posting."""
    with statement_timeout(FILL_SECONDS):
        rows = await (ch or _default_client()).query_all(
            MISSING, _range(org, namespace, model, after, upto), settings=READ_SETTINGS
        )
    return int(rows[0]["n"]) if rows else 0


async def clock_ms(*, ch: _CHClient | None = None) -> int:
    """ClickHouse's clock in epoch milliseconds, as it was no later than this answer."""
    server_s, _measured = await rmt_carry.measure_send_clock(ch or _default_client())
    return round(server_s * 1000)


async def fill(
    org: str,
    namespace: str,
    *,
    model: str,
    after: Cursor,
    upto: Cursor,
    start_by_ms: int,
    ch: _CHClient | None = None,
) -> None:
    """Write the postings of those chunks, inside ClickHouse: no text passes through
    the process. Run again, it writes nothing. A statement that reaches ClickHouse after
    `start_by_ms` on its clock writes nothing and raises `LateSendError`: every attempt
    the client makes carries the same deadline."""
    params = _range(org, namespace, model, after, upto) | {"start_by": int(start_by_ms)}
    try:
        with statement_timeout(FILL_SECONDS):
            await (ch or _default_client()).execute(FILL, params=params, settings=FILL_SETTINGS)
    except Exception as e:
        late = late_send(e, "a postings fill")
        if late is not None:
            raise late from None  # the next pass records a new start and fills the batch
        raise


async def orphans(
    org: str,
    namespace: str,
    *,
    model: str,
    limit: int,
    among: Sequence[int] | None = None,
    ch: _CHClient | None = None,
) -> list[int]:
    """The version ids of the namespace's chunk rows whose chunks are gone: the first
    `limit` in id order, or those of `among`."""
    params: dict[str, Any] = {"org": org, "ns": namespace, "model": model, "n": limit}
    if among is not None and not among:
        return []
    with statement_timeout(FILL_SECONDS):
        rows = await (ch or _default_client()).query_all(
            ORPHANS_FIRST if among is None else ORPHANS_AMONG,
            params=params if among is None else {**params, "ids": [int(i) for i in among]},
            settings=READ_SETTINGS,
        )
    return [int(r["version_id"]) for r in rows]


async def unfinished_mutations(*, ch: _CHClient | None = None) -> int:
    """How many mutations of `loom.chunk_terms` are unfinished on the replica that
    answers."""
    row = await (ch or _default_client()).query_one(UNFINISHED)
    return int((row or {}).get("n") or 0)


async def materialize_length(*, ch: _CHClient | None = None) -> bool:
    """Ask ClickHouse to store `doc_len` in the parts of loom.chunks written before the
    column, when an active part lacks it and the table has no unfinished mutation. The
    statement is not waited for. Whether it was sent."""
    client = ch or _default_client()
    row = await client.query_one(LENGTH_PARTS)
    if not row or not int(row["lacking"]) or int(row["mutating"]):
        return False
    await client.execute(MATERIALIZE_LENGTH)
    return True


# --- The ranked lexical leg of knowledge.search (`app.lexical_leg`) ---

_IN_NAMESPACES = "org = {org:String} AND namespace IN {nss:Array(String)}"


def _not_retired(scope: str) -> str:
    """No version of the namespaces of `scope` retired under the request's model. The
    subquery reads the stored id of each of their supersession rows, 8 bytes a row, and
    nothing else."""
    return (
        "version_id NOT IN (SELECT version_id FROM loom.chunk_supersessions "
        f"WHERE {scope} AND embedding_model = {{model:String}})"
    )


def chunk_rows_held(scope: str) -> str:
    """Each namespace's chunk rows of versions that are not retired, over the namespaces
    of `scope`: a search ranks a namespace from its postings only when this is not below
    the namespace's rankable chunks (`app.bm25`, which reads it beside them). A row is
    counted as stored, so one a second fill wrote counts twice until a merge."""
    return (
        "SELECT namespace, count() AS chunk_rows FROM loom.chunk_terms "
        f"WHERE {scope} AND {CHUNK_ROWS} AND {_not_retired(scope)} GROUP BY namespace"
    )


# Both over the namespaces a search binds as `nss`.
_NOT_RETIRED = _not_retired(_IN_NAMESPACES)
CHUNK_ROWS_HELD = chunk_rows_held(_IN_NAMESPACES)
# The key of each ranked id, from its chunk row: the rows of loom.chunks are read at it.
KEYS = (
    "SELECT version_id, chunk_idx, namespace, source_uri, doc_version FROM loom.chunk_terms "
    f"WHERE {_IN_NAMESPACES} AND {CHUNK_ROWS} "
    "AND (version_id, chunk_idx) IN {ids:Array(Tuple(UInt64, UInt32))} "
    "LIMIT 1 BY version_id, chunk_idx"
)
# The rows of a ranking after `(score bits, version id, chunk)`, the last row of the
# window before. Every score is positive, so its bits order as the score does.
_AFTER_ROW = (
    "lexical_bits < {after_bits:UInt64} OR (lexical_bits = {after_bits:UInt64} "
    "AND (version_id, chunk_idx) > ({after_id:UInt64}, {after_idx:UInt32}))"
)

# Where a ranking's window before ended: the score's bits, the version id, the chunk.
RankedRow = tuple[int, int, int]


def token_params(tokens: Sequence[str]) -> dict[str, Any]:
    """The parameters `score_sql` and the candidate rule name for `tokens`."""
    return {"toks": list(tokens)} | {f"t{i}": token for i, token in enumerate(tokens)}


def score_sql(tokens: int) -> str:
    """Okapi BM25 of one chunk over its postings of the query's `tokens` tokens: the
    expression of the text statement (`lexical.score_sql`) over the stored counts and
    length, each of the type that statement computes, so the two scores are equal bit
    for bit. The counts are in the request's token order, one bound token each; `maxIf`
    and `any` read a posting stored twice as one."""
    counts = ", ".join(
        f"toUInt64(maxIf(term_count, term = {{t{i}:String}}))" for i in range(tokens)
    )
    return bm25.bm25_sum_sql(
        f"[{counts}]",
        "{idfs:Array(Float32)}",
        dl="toUInt64(any(doc_len))",
        avgdl="{avgdl:Float32}",
    )


def _candidates(*, shared_only: bool, include_hidden: bool, key_set: Sequence[str] = ()) -> str:
    """The postings a ranking aggregates: those of the query's tokens in the request's
    namespaces, so a chunk is a candidate exactly when a token has a positive count in
    its words. `shared_only` reads the posting's `shared` flag, and a ranking without
    `include_hidden` its `hidden` flag, so a hidden chunk takes no place of the windows
    (the request's scope leaves it out too). `key_set` is the WHERE of the request over
    loom.chunks when it holds any other filter: only the chunks it keeps are candidates,
    and the postings read is still the namespaces' term ranges."""
    terms = [_IN_NAMESPACES, "term IN {toks:Array(String)}", _NOT_RETIRED]
    if shared_only:
        terms.append("shared = 1")
    if not include_hidden:
        terms.append("hidden = 0")
    if key_set:
        terms.append(
            f"(version_id, chunk_idx) IN (SELECT {VERSION_ID_SQL}, chunk_idx "
            f"FROM loom.chunks WHERE {' AND '.join(key_set)})"
        )
    return " AND ".join(terms)


async def ranked(
    ch: lexical._Reader,
    params: dict[str, Any],
    *,
    tokens: int,
    window: int,
    shared_only: bool = False,
    include_hidden: bool = False,
    key_set: Sequence[str] = (),
    after: RankedRow | None = None,
) -> list[dict[str, Any]]:
    """The first `window` candidates of the namespaces bound as `nss` by score, then by
    version id and chunk, after the row `after` when a window was read before: each
    one's id, its score and the score's bits. It reads the postings of the query's
    tokens and the ids of the retired versions; no column of loom.chunks without
    `key_set`. `params` binds the scope, `token_params`, `idfs` and `avgdl`, and what
    `key_set` names."""
    having = f"HAVING {_AFTER_ROW}" if after else ""
    bound = lexical._without(params, "q", "top_k") | {"window": int(window)}
    if after:
        bound |= {"after_bits": after[0], "after_id": after[1], "after_idx": after[2]}
    candidates = _candidates(
        shared_only=shared_only, include_hidden=include_hidden, key_set=key_set
    )
    return await ch.query_all(
        f"""
        SELECT version_id, chunk_idx, {score_sql(tokens)} AS lexical,
            reinterpretAsUInt64(lexical) AS lexical_bits
        FROM loom.chunk_terms
        WHERE {candidates}
        GROUP BY version_id, chunk_idx
        {having}
        ORDER BY lexical DESC, version_id, chunk_idx
        LIMIT {{window:UInt32}}
        """,
        params=bound,
        **lexical.text_index_settings(list(key_set)),
    )


async def keys(
    ch: lexical._Reader, org: str, namespaces: Sequence[str], ids: Sequence[tuple[int, int]]
) -> dict[tuple[int, int], tuple[str, str, int, int]]:
    """The key in loom.chunks of each `(version id, chunk)` of `ids` whose chunk row
    the namespaces hold: `(namespace, source_uri, chunk_idx, doc_version)`. A key read:
    the ids are the last columns of the table's sorting key."""
    rows = await query_all_sliced(
        ch,
        KEYS,
        {"org": org, "nss": list(namespaces), "ids": [(int(v), int(c)) for v, c in ids]},
        "ids",
    )
    return {
        (int(r["version_id"]), int(r["chunk_idx"])): (
            str(r["namespace"]),
            str(r["source_uri"]),
            int(r["chunk_idx"]),
            int(r["doc_version"]),
        )
        for r in rows
    }


async def group_nearest(
    ch: lexical._Reader,
    where: list[str],
    params: dict[str, Any],
    *,
    tokens: int,
    bits: int,
    places: int,
    shared_only: bool = False,
    include_hidden: bool = False,
) -> list[dict[str, Any]]:
    """The `places` nearest chunks under `where` whose score has exactly `bits`, as
    `lexical.tie_group` orders them: by distance alone, rows and not keys. The group's
    ids come from the postings, by the ranking's own aggregate."""
    candidates = _candidates(shared_only=shared_only, include_hidden=include_hidden)
    tied = (
        f"({VERSION_ID_SQL}, chunk_idx) IN (SELECT version_id, chunk_idx "
        f"FROM loom.chunk_terms WHERE {candidates} "
        "GROUP BY version_id, chunk_idx "
        f"HAVING reinterpretAsUInt64({score_sql(tokens)}) = {{bits:UInt64}})"
    )
    return await ch.query_all(
        f"""
        SELECT {lexical.KEY}, cosineDistance(embedding, {{q:Array(Float32)}}) AS distance
        FROM loom.chunks
        WHERE {" AND ".join([*where, tied])}
        ORDER BY distance ASC
        LIMIT {{places:UInt32}}
        {vector_search_settings(limit=places, table="loom.chunks")}
        """,
        params=lexical._without(params, "top_k") | {"bits": int(bits), "places": int(places)},
        **lexical.text_index_settings(where),
    )


# --- What a report reads, and the reset an operator asks for ---

# A reset whose delete of the postings is still to come: one newer than the reset the
# `terms` row names, or the one that row waits to delete for.
_RESET_PENDING = (
    "reset != 0 AND (reset != JSONExtractUInt(terms_detail, 'reset') "
    f"OR (terms = '{FILLING}' AND JSONExtractString(terms_detail, 'phase') = '{PHASE_RESET}'))"
)
_IN_ORG = "org = {org:String}"
# The namespaces of the org that hold a chunk of the model: the scope of the liveness
# predicate of a read of the whole org.
_ORG_NAMESPACES = (
    "WITH (SELECT groupUniqArray(toString(namespace)) FROM loom.chunks "
    f"WHERE {_IN_ORG} AND embedding_model = {{model:String}}) AS namespace_set "
)
# A namespace one side of a join lacks reads as that side's empty values.
_JOIN_EMPTY = " SETTINGS join_use_nulls = 0"


def _postings_sql(scope: str, live: str, names: str = "") -> str:
    """One row per namespace of `scope` that holds a rankable chunk, a chunk row or a
    row of either slot, the largest first. `live` is the liveness predicate of that
    scope and `names` the WITH clause that computes the namespaces it reads, if any.

    The two counts are the ones a search compares before it ranks a namespace from its
    postings (`domain.chunk_terms.text_ranking_reason`), each from the definition the
    search's corpus read uses (`app.bm25`): `rankable_chunks` are the live chunks of the
    model with text and a vector, and `chunk_rows` is `chunk_rows_held` over the scope.
    They differ from the search's in one way: a chunk of an access list's namespace is
    not counted, since the view writes no postings of it and its namespace is never
    complete. The statement also answers a namespace that holds no such chunk, which
    the search's read leaves out. Neither count reads chunk text: a text is tested by
    its length.

    The time and counts of the last check are read from the `terms` row's `detail` as
    the worker wrote them, and the time only from a row that holds the counts: the row
    of a sweep under way or of a reset keeps the time and not the counts."""
    state = (
        f"SELECT namespace, anyIf(value, slot = '{TERMS}') AS terms, "
        f"anyIf(detail, slot = '{TERMS}') AS terms_detail, "
        f"anyIf(toUnixTimestamp64Milli(written_at), slot = '{TERMS_RESET}') AS reset "
        f"FROM loom.chunk_vector_state FINAL WHERE {scope} "
        f"AND slot IN ('{TERMS}', '{TERMS_RESET}') GROUP BY namespace"
    )
    return (
        f"SELECT namespace, if(terms IN ('{FILLING}', '{COMPLETE}'), terms, '{UNCHECKED}') "
        "AS state, chunk_rows, rankable_chunks, if(JSONHas(terms_detail, 'checked'), "
        f"parseDateTime64BestEffortOrNull(JSONExtractString(terms_detail, '{CHECKED_AT}'), "
        "3, 'UTC'), NULL) AS checked_at, "
        "JSONExtractUInt(terms_detail, 'checked', 'missing') AS filled_by_last_check, "
        "JSONExtractUInt(terms_detail, 'checked', 'suspects') AS orphans_found_by_last_check, "
        f"if({_RESET_PENDING}, fromUnixTimestamp64Milli(reset, 'UTC'), NULL) "
        "AS reset_requested_at "
        f"FROM ({_counts_sql(scope, live, names)}) AS counted "
        f"FULL JOIN ({state}) AS state USING (namespace) "
        f"ORDER BY rankable_chunks DESC, namespace{_JOIN_EMPTY}"
    )


def _counts_sql(scope: str, live: str, names: str = "") -> str:
    """The two counts of each namespace of `scope` (`_postings_sql`)."""
    rankable = (
        f"{names}SELECT toString(namespace) AS namespace, count() AS rankable_chunks "
        f"FROM loom.chunks WHERE {scope} AND embedding_model = {{model:String}} AND {live} "
        f"AND {WITH_TEXT_SQL} AND {WITH_VECTOR_SQL} AND {NOT_ACCESS_LIST_SQL} GROUP BY namespace"
    )
    stored = f"SELECT toString(namespace) AS namespace, chunk_rows FROM ({chunk_rows_held(scope)})"
    return (
        f"SELECT namespace, rankable_chunks, chunk_rows FROM ({rankable}) AS held "
        f"FULL JOIN ({stored}) AS stored USING (namespace)"
    )


# One namespace, bound as the one element of `nss`, and every namespace of the org.
POSTINGS = _postings_sql(_IN_NAMESPACES, live_chunk_sql(namespaces="nss", model="model"))
ORG_POSTINGS = _postings_sql(
    _IN_ORG, live_chunk_sql(namespace_set="namespace_set", model="model"), _ORG_NAMESPACES
)
# The counts alone, which the Postgres authority joins with its rows.
COUNTS = _counts_sql(_IN_NAMESPACES, live_chunk_sql(namespaces="nss", model="model")) + _JOIN_EMPTY
ORG_COUNTS = (
    _counts_sql(
        _IN_ORG, live_chunk_sql(namespace_set="namespace_set", model="model"), _ORG_NAMESPACES
    )
    + _JOIN_EMPTY
)
# The namespace's `terms_reset` row, newer than the one it holds: the worker answers a
# reset whose version differs from the one its `terms` row names.
WRITE_TERMS_RESET = write_layered_sql("loom.chunk_vector_state", TERMS_RESET)


async def postings(
    org: str, namespace: str | None, *, model: str, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """What a report says of the postings of one namespace, or of every namespace of
    the org for None, the largest first: its state (`filling`, `complete`, or `none`
    with no `terms` row), the two counts a search of `model` compares (its rankable
    chunks and its chunk rows of versions that are not retired), the last check's time
    and counts, and the time of a reset whose delete is still to come. No row for a
    namespace that holds none of them. It reads now what a search keeps for a while, so
    it can lead the search. The read of a whole org takes the limit of the sweep's
    reads."""
    client = ch or _default_client()
    params = {"org": org, "model": model}
    if not pg.enabled():
        if namespace is not None:
            return await client.query_all(POSTINGS, params=params | {"nss": [namespace]})
        with statement_timeout(FILL_SECONDS):
            return await client.query_all(ORG_POSTINGS, params=params, settings=READ_SETTINGS)
    if namespace is not None:
        counts = await client.query_all(COUNTS, params=params | {"nss": [namespace]})
    else:
        with statement_timeout(FILL_SECONDS):
            counts = await client.query_all(ORG_COUNTS, params=params, settings=READ_SETTINGS)
    held, _now_ms = await pg_state.read_slots(_SLOTS, org=org, namespace=namespace)
    return postings_rows(counts, held)


async def request_terms_reset(
    org: str, namespace: str, *, actor: str, ch: _CHClient | None = None
) -> None:
    """Ask for the namespace's postings to be deleted and written again: one
    `terms_reset` row, newer than the one the namespace holds. It deletes nothing; the
    worker reads the row at its next pass."""
    if pg.enabled():
        await pg_state.write_terms_reset(org, namespace, actor=actor)
        return
    await (ch or _default_client()).execute(
        WRITE_TERMS_RESET,
        params={
            "org": org,
            "ns": namespace,
            "value": "",
            "detail": "{}",
            "keep": [],
            "stamp": [],
            "actor": actor,
        },
        settings=STATE_WRITE_SETTINGS,
    )
