"""The postings of loom.chunks: each chunk's term counts and length, one row a term.

`loom.chunk_terms` holds, for a chunk, one *term row* per distinct word of its context
and text, and one *chunk row* (`term = ''`) that carries the chunk's key and writer.
The rows are written by the materialized view `loom.chunk_terms_mv` inside the chunk's
insert. This module holds what the view and every statement on the table share: the
id of a document version, the view's select, and the two kinds of row.

It also holds how a namespace's postings become complete and stay so. A chunk stored
before the view has no posting, and a path that removes chunks without naming the table
leaves postings behind, so the worker `knowledge_chunk_terms` sweeps each namespace:
one pass over its chunks in key order that writes the postings of every chunk that
lacks its chunk row. A sweep that wrote nothing is a clean check, and the namespace is
`complete` from then on; one that wrote something is followed by another. Two slots of
`loom.chunk_vector_state` hold the state, each with one writer:

- `terms`, written by the worker alone: `filling` or `complete`. Its `detail` names
  the `terms_reset` the fill is of, the sweep's cursor and what it wrote so far, the
  start of the last fill statement, the last clean check's time and counts, and the
  version ids one read found without a chunk, with the time of that read.
- `terms_reset`, written by `loom lexical-postings-reset` alone: a request to delete the
  namespace's postings and write them again.

No `terms` row means not complete.

Pure: no I/O."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any, Final, NamedTuple

from server.core.bm25 import MIN_TERM_LEN
from server.core.vectors.index.domain import (
    FILL_STARTED_AT,
    from_epoch_ms,
    graph_bytes,
    json_text,
    stamp_age_ms,
    stamp_ms,
)

# A term is a word of `MIN_TERM_LEN` to this many bytes: the floor is the one the
# document-frequency views and the query side share. A shorter or longer word is no
# term and still counts in the chunk's length.
TERM_MAX_BYTES = 128  # not a setting: the stored postings hold no longer term

# The two kinds of row of one chunk. A delete removes the term rows first and the chunk
# rows last, so a chunk row stays until its postings are gone.
TERM_ROWS = "term != ''"
CHUNK_ROWS = "term = ''"


def version_id_sql(
    namespace: str = "namespace", source_uri: str = "source_uri", doc_version: str = "doc_version"
) -> str:
    """The id of one version of a document in one namespace, from SQL for its three
    values: the namespace and the address as strings, the version as a UInt64. The
    posting's key holds it in place of the address."""
    return f"sipHash64({namespace}, {source_uri}, {doc_version})"


# The id over the columns of a table that holds the three under their own names.
VERSION_ID_SQL = version_id_sql()

# The chunk's words as the ranked lexical statement splits them.
_WORDS = "arrayConcat(splitByNonAlpha(lowerUTF8(context)), splitByNonAlpha(lowerUTF8(content)))"

# A namespace that is not an access list's.
NOT_ACCESS_LIST_SQL = "NOT match(namespace, '^acl-[0-9a-f]{24}$')"
# A chunk with text, and a chunk that carries a vector. A live chunk that is both is
# rankable: the lexical leg can rank and return it, and it holds postings.
WITH_TEXT_SQL = "content != ''"
WITH_VECTOR_SQL = "embedding_dim > 0"
# The chunks the view writes postings of: those with text and a vector, that no erasure
# stamped, outside an access list's namespace.
VIEW_FILTER_SQL = (
    f"{WITH_TEXT_SQL} AND {WITH_VECTOR_SQL} AND doc_superseded_at IS NULL\n"
    f"        AND {NOT_ACCESS_LIST_SQL}"
)


# The select of `loom.chunk_terms_mv`. The inner select computes each chunk's (term,
# count) pairs once, so the join carries the pairs and not the word array, and reads the
# chunk's address, version and writer under other names: the outer aliases `source_uri`,
# `doc_version` and `user_id` would otherwise replace them inside the id. The pair
# ('', 0) is last, so a chunk row is written after its term rows. A chunk with no text,
# with no vector, that an erasure stamped, or of an access-list namespace writes nothing.
# Each row carries the chunk's `shared` and `hidden`, which a ranking filters on.
#
# A word's count is its ordinal at its last occurrence, the one no later occurrence
# follows, so every array is as long as the chunk's words. A lambda that counted each
# distinct word in the array would copy the array once a distinct word: the memory of an
# insert would grow with the square of a chunk's length.
def view_select_sql(rows: str = "") -> str:
    """The view's select, over every inserted chunk as the view runs it, or over the
    stored chunks that also satisfy `rows`: a fill writes what the view would have."""
    of = f"\n        AND {rows}" if rows else ""
    return f"""SELECT
    org,
    namespace,
    posting.1 AS term,
    {version_id_sql(source_uri="of_source_uri", doc_version="of_doc_version")} AS version_id,
    chunk_idx,
    posting.2 AS term_count,
    doc_len,
    shared,
    hidden,
    if(term = '', of_source_uri, '') AS source_uri,
    if(term = '', of_doc_version, 0) AS doc_version,
    if(term = '', of_user_id, '') AS user_id
FROM
(
    WITH {_WORDS} AS words
    SELECT
        org,
        namespace,
        chunk_idx,
        source_uri AS of_source_uri,
        doc_version AS of_doc_version,
        user_id AS of_user_id,
        toUInt32(length(words)) AS doc_len,
        toUInt8(user_id = '-') AS shared,
        hidden,
        arrayPushBack(
            arrayMap(
                w -> (w.1, toUInt32(w.2)),
                arrayFilter(
                    w -> w.3 = 1 AND length(w.1) BETWEEN {MIN_TERM_LEN} AND {TERM_MAX_BYTES},
                    arrayZip(
                        words,
                        arrayEnumerateUniq(words),
                        arrayReverse(arrayEnumerateUniq(arrayReverse(words)))
                    )
                )
            ),
            ('', toUInt32(0))
        ) AS postings
    FROM loom.chunks
    WHERE {VIEW_FILTER_SQL}{of}
)
ARRAY JOIN postings AS posting"""


VIEW_SELECT_SQL = view_select_sql()

# --- How a namespace's postings become complete ---

# The two slots of `loom.chunk_vector_state` and what a `terms` row says.
TERMS: Final = "terms"
TERMS_RESET: Final = "terms_reset"
FILLING: Final = "filling"
COMPLETE: Final = "complete"
# What a report says of a namespace that holds no `terms` row.
UNCHECKED: Final = "none"
# Where a `filling` namespace is, in its `detail`: waiting to delete its postings after a
# reset, or sweeping its chunks.
PHASE_RESET: Final = "reset"
PHASE_SWEEP: Final = "sweep"
# The keys of a `terms` row's `detail` that hold a time, each ClickHouse's clock when the
# row that set it was written: the start of the last fill statement, under the key an
# erasure's wait reads (`FILL_STARTED_AT`), the end of the last clean check, and the read
# that found the version ids kept under `suspects`.
CHECKED_AT: Final = "checked_at"
SUSPECTS_AT: Final = "suspects_at"
# The key of a `terms` row's `detail` that holds the version ids a read found without a
# chunk.
SUSPECTS: Final = "suspects"
TERMS_TIMES: Final = (FILL_STARTED_AT, CHECKED_AT, SUSPECTS_AT)

# Why a search ranks a namespace from its chunks' text: its `terms` row does not say
# `complete`, or it does and the namespace holds fewer chunk rows than rankable chunks.
TEXT_NOT_COMPLETE: Final = "not_complete"
TEXT_CHUNK_ROWS_SHORT: Final = "chunk_rows_short"


def text_ranking_reason(state: str, *, rankable: int = 0, chunk_rows: int = 0) -> str | None:
    """Why a search ranks a namespace from its chunks' text, or None when it ranks the
    namespace from its postings: the one rule a search (`app.bm25.postings_namespaces`)
    and a report of the postings (`knowledge.inspect`) decide by.

    `state` is what the namespace's `terms` row says, `rankable` its live chunks with
    text and a vector under the serving model, and `chunk_rows` its chunk rows of
    versions that are not retired. The comparison is one-sided. A namespace short of
    chunk rows is read on a replica that holds the state row and not yet the postings;
    chunk rows beyond the chunks are postings whose chunk is gone, and a search drops
    their ids. Without the counts it answers for the state alone: a caller reads the
    counts only of a namespace the state does not already rule out."""
    if state != COMPLETE:
        return TEXT_NOT_COMPLETE
    if chunk_rows < rankable:
        return TEXT_CHUNK_ROWS_SHORT
    return None


# The migration that creates the table. A process below it deletes chunks without their
# postings, so a beat of one later than a namespace's last check starts a check.
MIGRATION: Final = 204  # tests/unit/test_chunk_terms_worker.py ties it to the file

# The chunk rows one fill statement reads, about.
# not a setting: a fill statement must end inside FILL_SECONDS.
FILL_BATCH_ROWS: Final = 20_000
# A fill statement's time limit, in ClickHouse and in this process.
# not a setting: the wait of an erasure is derived from it.
FILL_SECONDS: Final = 120
# How long after the start of a fill statement an erasure waits before it deletes
# postings: the statement's limit, the time between the row that records its start and
# the statement, and the time ClickHouse takes to stop it.
# not a setting: it must outlast FILL_SECONDS.
FENCE_SECONDS: Final = 130
# How long after ClickHouse's clock was read, before the row that records a fill's
# start, the fill statement may still start; the statement refuses a later start.
# not a setting: the fence outlasts the statement's limit by twice this.
START_SLACK_SECONDS: Final = (FENCE_SECONDS - FILL_SECONDS) / 2
# How long after a fill statement started a namespace is first called complete.
# not a setting: no fill statement of the namespace is running by then.
COMPLETE_HOLD_SECONDS: Final = 120
# How often the chunks and the postings of a complete namespace are compared.
# not a setting: it is the longest a chunk stays without postings.
CHECK_SECONDS: Final = 3600
# How long after the `filling` row of a reset the postings are deleted: a search that
# read `complete` before it has stopped reading postings by then.
# not a setting: it outlasts a process's cache of the state and one read.
RESET_HOLD_SECONDS: Final = 60
# A version id whose chunks are gone is deleted once a second read, this long after the
# first, still finds none: one statement does not read the two tables at one instant, so
# a chunk written during a read can show its postings and not its chunk.
# not a setting: it outlasts a write's time limit.
ORPHAN_CONFIRM_SECONDS: Final = 120
# The delete statements of orphans one pass sends: two a set of ids, term rows first.
MAX_ORPHAN_DELETES: Final = 4  # not a setting: bounds the mutations one pass queues

# What a pass does next for a namespace.
STEP_RESET: Final = "reset"
STEP_HOLD: Final = "hold"
STEP_DELETE: Final = "delete"
STEP_SWEEP: Final = "sweep"
STEP_ORPHANS: Final = "orphans"
STEP_IDLE: Final = "idle"

Cursor = tuple[str, int]


class TermsState(NamedTuple):
    """What ClickHouse holds for one namespace, as the worker reads it: its chunks of
    the serving model, the newest row of each of the two slots, and every age computed
    by ClickHouse from its own clock. A slot with no row reads as its empty value."""

    org: str
    namespace: str
    # The chunk rows of the serving model that no erasure stamped.
    chunks: int
    # `filling`, `complete`, or '' with no `terms` row.
    value: str
    detail: dict[str, Any]
    # Milliseconds since the `terms` row was written.
    age_ms: int
    # The version of the newest `terms_reset`, in milliseconds; 0 with none.
    reset: int
    # Milliseconds since each of TERMS_TIMES the row holds.
    ages_ms: dict[str, int]

    def cursor(self) -> Cursor | None:
        """Where the sweep the row names stopped: the last key it read; None at the
        start, or for a value that is no key."""
        try:
            uri, idx = self.detail["cursor"]
            return str(uri), int(idx)
        except (KeyError, TypeError, ValueError):
            return None

    def suspects(self) -> list[int]:
        """The version ids the last read found without a chunk; none for a value that
        is no list of ids."""
        held = self.detail.get(SUSPECTS)
        try:
            return [int(i) for i in held] if isinstance(held, list) else []
        except (TypeError, ValueError):
            return []

    def step(self, *, below_age_ms: int) -> str:
        """What a pass does next. `below_age_ms` is the age of the newest beat of a
        process below the table's migration.

        A reset newer than the one the row names is answered first: the row says
        `filling`, and the postings are deleted `RESET_HOLD_SECONDS` after it. A
        namespace with no row, or one that is filling, is swept. A complete one is
        swept again once its last check is `CHECK_SECONDS` old or older than that
        beat. Between checks, the ids the row holds are read a second time once the
        first read is `ORPHAN_CONFIRM_SECONDS` old."""
        if self.reset != int(self.detail.get("reset") or 0):
            return STEP_RESET
        if self.value == FILLING and self.detail.get("phase") == PHASE_RESET:
            return STEP_DELETE if self.age_ms >= RESET_HOLD_SECONDS * 1000 else STEP_HOLD
        if self.value != COMPLETE or "cursor" in self.detail:
            return STEP_SWEEP
        checked = self.ages_ms.get(CHECKED_AT)
        if checked is None or checked >= CHECK_SECONDS * 1000 or below_age_ms < checked:
            return STEP_SWEEP
        suspected = self.ages_ms.get(SUSPECTS_AT)
        if self.suspects() and (suspected is None or suspected >= ORPHAN_CONFIRM_SECONDS * 1000):
            return STEP_ORPHANS
        return STEP_IDLE

    def may_complete(self) -> bool:
        """Whether a clean check may call the namespace complete now: no fill statement
        of it started inside `COMPLETE_HOLD_SECONDS`."""
        filled = self.ages_ms.get(FILL_STARTED_AT)
        return filled is None or filled >= COMPLETE_HOLD_SECONDS * 1000


def terms_rows(rows: Iterable[Mapping[str, Any]], now_ms: int) -> list[dict[str, Any]]:
    """The state half of the worker's read, one dict per namespace in the order of
    `rows`, from the raw rows of the two slots Postgres holds under its authority
    (`server.core.vectors.index.domain`) and its clock `now_ms`: the `terms` row's value,
    detail and age, the `terms_reset` row's version and the age of each of TERMS_TIMES,
    with the columns ClickHouse's statement gives. A slot with no row reads as
    ClickHouse's empty value."""
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for r in rows:
        key = (str(r["org"]), str(r["namespace"]))
        row = out.get(key)
        if row is None:
            row = out[key] = _no_terms(*key)
        if r["slot"] == TERMS:
            detail = r["detail"]
            row.update(
                terms=str(r["value"]),
                terms_detail=json.dumps(detail),
                terms_age_ms=now_ms - int(r["written_ms"]),
            )
            row.update({f"{t}_age_ms": stamp_age_ms(detail, t, now_ms) for t in TERMS_TIMES})
        elif r["slot"] == TERMS_RESET:
            row["reset"] = int(r["written_ms"])
    return list(out.values())


def _no_terms(org: str, namespace: str) -> dict[str, Any]:
    """The state half of the worker's read for a namespace with no row of either slot,
    as ClickHouse's join gives it."""
    return {
        "org": org,
        "namespace": namespace,
        "terms": "",
        "terms_detail": "",
        "terms_age_ms": 0,
        "reset": 0,
        **{f"{t}_age_ms": None for t in TERMS_TIMES},
    }


def with_chunks(
    counts: Iterable[Mapping[str, Any]], states: Iterable[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """The worker's read under the Postgres authority: each namespace's chunks
    (ClickHouse's count, `org`, `namespace`, `chunks`) beside its state (`terms_rows`),
    a side a namespace lacks read as empty, in the order of ClickHouse's statement: the
    namespaces with no `terms` row first, then those still filling, then the complete
    ones, the largest first in each."""
    out = {(str(r["org"]), str(r["namespace"])): {**r, "chunks": 0} for r in states}
    for r in counts:
        key = (str(r["org"]), str(r["namespace"]))
        out.setdefault(key, _no_terms(*key))["chunks"] = int(r["chunks"])
    return sorted(
        out.values(),
        key=lambda r: (
            r["terms"] != "",
            r["terms"] == COMPLETE,
            -r["chunks"],
            r["org"],
            r["namespace"],
        ),
    )


def postings_rows(
    counts: Iterable[Mapping[str, Any]], rows: Iterable[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """What a report of the postings reads under the Postgres authority, from each
    namespace's two counts (ClickHouse's, `namespace`, `rankable_chunks`, `chunk_rows`)
    and the raw rows of the two slots Postgres holds: the columns of ClickHouse's
    statement, the largest first. A side a namespace lacks reads as empty."""
    counted = {str(r["namespace"]): r for r in counts}
    held: dict[str, dict[str, Mapping[str, Any]]] = {}
    for r in rows:
        held.setdefault(str(r["namespace"]), {})[str(r["slot"])] = r
    out = []
    for namespace in counted.keys() | held.keys():
        count = counted.get(namespace, {})
        terms = held.get(namespace, {}).get(TERMS)
        reset_row = held.get(namespace, {}).get(TERMS_RESET)
        value = str(terms["value"]) if terms else ""
        detail = terms["detail"] if terms and isinstance(terms["detail"], dict) else {}
        checked = detail.get("checked")
        checked = checked if isinstance(checked, dict) else {}
        reset = int(reset_row["written_ms"]) if reset_row else 0
        pending = reset != 0 and (
            reset != graph_bytes(detail.get("reset"))
            or (value == FILLING and json_text(detail, "phase") == PHASE_RESET)
        )
        checked_ms = stamp_ms(detail.get(CHECKED_AT)) if "checked" in detail else None
        out.append(
            {
                "namespace": namespace,
                "state": value if value in (FILLING, COMPLETE) else UNCHECKED,
                "chunk_rows": int(count.get("chunk_rows") or 0),
                "rankable_chunks": int(count.get("rankable_chunks") or 0),
                "checked_at": None if checked_ms is None else from_epoch_ms(checked_ms),
                # Each count as ClickHouse's JSONExtractUInt reads it.
                "filled_by_last_check": graph_bytes(checked.get("missing")),
                "orphans_found_by_last_check": graph_bytes(checked.get(SUSPECTS)),
                "reset_requested_at": from_epoch_ms(reset) if pending else None,
            }
        )
    return sorted(out, key=lambda r: (-r["rankable_chunks"], r["namespace"]))


def terms_state(row: Mapping[str, Any]) -> TermsState:
    """One row of the worker's read as a `TermsState`. A `detail` that is not a JSON
    object reads as empty, so its namespace is swept from the start."""
    try:
        detail = json.loads(row.get("terms_detail") or "{}")
    except ValueError:
        detail = {}
    return TermsState(
        org=str(row["org"]),
        namespace=str(row["namespace"]),
        chunks=int(row.get("chunks") or 0),
        value=str(row.get("terms") or ""),
        detail=detail if isinstance(detail, dict) else {},
        age_ms=int(row.get("terms_age_ms") or 0),
        reset=int(row.get("reset") or 0),
        ages_ms={
            key: int(row[f"{key}_age_ms"])
            for key in TERMS_TIMES
            if row.get(f"{key}_age_ms") is not None
        },
    )
