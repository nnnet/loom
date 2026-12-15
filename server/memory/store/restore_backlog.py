"""`loom.restore_backlog`: the scratch table a reconcile after a ClickHouse restore
republishes the Postgres authority's memory rows through, in bulk
(docs/operations/backup-and-recovery.md, "Republication").

One Postgres `COPY` streams the rows as JSON lines into the table, a sealed row opened
with its content key on the way. Then one `INSERT ... SELECT` a target table (per 100 of
its partitions, and the search documents' and retirements' per batch of namespaces)
publishes them: the memory rows (`loom.memory_versions` follows through its view); for
each head that serves a search document ClickHouse lacks at the head's version, the
document ClickHouse holds of the same content with the head's mirror columns, or else a
stub the embedding worker fills; and the audit rows ClickHouse lacks. The heads that
serve none have their older vectors and a deleted decision's record retired. A revision
whose delivery is parked owing its memory row is left out: ClickHouse refused it before
the restore too, and `loom deliveries release` sends it.

`loom reconcile` runs it with every server and worker stopped, once the erasures after
the point ran again, and drops the table before it starts and when it ends; a server's
boot drops one a run left (`drop_leftover`). So the table holds memory content only while
no erasure runs (the erasure census lists it in `TRANSIENT_TABLES`). The open erasures the
reconcile leaves to the recovery worker resume after the start, and after a ClickHouse
restore a resumed saga runs every ClickHouse step again (`erasure.app.replay.requeue`),
which deletes what this republished of its scope.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

from clickhouse_connect.driver.external import ExternalData

from server.core import pg, write_stamps
from server.core.ch import sequential_reads
from server.core.ch_params import FIELD_BYTES, chunks, rendered_width
from server.core.ch_writes import committed_insert_settings, mirrored_insert_settings
from server.core.repo_base import _CHClient
from server.core.retention_stamps import STAMP_COLUMNS, stamp_rows
from server.core.schema.replicated_mergetree import deployment_uses_replicated_mergetree
from server.core.vectors.placeholders import placeholder_width
from server.memory.domain.content_keys import SEALED, key_sql, open_row
from server.memory.domain.head_row import TYPED_HEAD_FIELDS
from server.memory.domain.memory_types import NON_SEARCHABLE_TYPES
from server.memory.store import pg_memory, pg_publish
from server.memory.store.conflict_resolver import OWED_MARK
from server.memory.store.records import tombstone_decision_records
from server.memory.store.rows import (
    EMBEDDING_PERSISTED_COLS,
    IDENTITY_COLUMNS,
    MEMORY_PERSISTED_COLS,
    next_version,
)
from server.memory.store.sweeps import EMBEDDING_MIRROR
from server.settings import settings

log = logging.getLogger(__name__)

TABLE = "loom.restore_backlog"
# Bytes of JSON lines one insert into the table carries.
CHUNK_BYTES = 64 << 20  # not a setting: bounds the client's buffer, not the result
# The table's rows one batch of namespaces holds at most, unless one namespace holds more.
BATCH_ROWS = 1_000_000  # not a setting: bounds the keys a statement's join holds
# ClickHouse refuses an insert block that spans more partitions than this.
PARTITIONS_PER_INSERT = 100  # not a setting: ClickHouse's default, pinned by its cloud
# The deadline of each statement of a reconcile after a ClickHouse restore, which runs with
# the deployment stopped: an insert of a large deployment's every head runs for hours.
# `loom reconcile` connects inside it, so the driver's read timeout covers it too.
STATEMENT_TIMEOUT_S = 6 * 3600  # not a setting: no request waits on it

# What the table holds beside each memory row: its audit row, whether it has one, whether it
# is its key's head, and whether a delivery still owes the head's search document (the
# publication lanes send it once the deployment starts).
_FLAGS = ("has_audit", "head", "doc_owed")
_IDENTITY = ", ".join(IDENTITY_COLUMNS)
_ORDER = f"{_IDENTITY}, version"

# A head that serves a search document (`pg_memory.embedded`), on the table's row `m`.
_SERVES_DOCUMENT = (
    "m.tombstoned_at IS NULL AND m.redacted_at IS NULL AND m.sensitivity != 'high' "
    "AND m.memory_type NOT IN {unsearchable:Array(String)}"
)
# A head whose search document this run writes: it serves one, of a content hash a stub is
# admitted under, and no delivery owes it.
_DOCUMENTED = (
    f"m.head = 1 AND m.doc_owed = 0 AND {_SERVES_DOCUMENT} AND length(m.value) > 0 "
    "AND length(m.content_sha256) = 64 AND match(m.content_sha256, '^[0-9a-f]+$')"
)
# A head whose older vectors this run retires.
_RETIRED = f"m.head = 1 AND NOT ({_SERVES_DOCUMENT})"
_BATCH = "{batch:Array(Tuple(String, String))}"
_IN_BATCH = f"(m.org, m.namespace) IN {_BATCH}"
# The batch's heads, by the key the table's order and memory_embeddings' lead with.
_BATCH_HEADS = f"SELECT {_IDENTITY} FROM {TABLE} WHERE head = 1 AND (org, namespace) IN {_BATCH}"


class Scratch(NamedTuple):
    """The table's columns as `name type`, and those of the audit row it carries."""

    columns: list[str]
    audit: list[str]


class Republished(NamedTuple):
    """What one republication sent: the memory rows streamed, and the heads that serve no
    search document, whose older vectors it retired."""

    rows: int
    retired: int


async def drop(ch: _CHClient) -> None:
    """Drop the table, a run's leftover included."""
    await ch.execute(f"DROP TABLE IF EXISTS {TABLE} SYNC")


async def drop_leftover(ch: _CHClient) -> None:
    """Drop the table a reconcile cut off left: a server's boot under the Postgres
    authority, before any erasure can run while it holds memory content."""
    left = await ch.query_one(
        "SELECT 1 AS left FROM system.tables WHERE database = currentDatabase() "
        "AND name = 'restore_backlog'"
    )
    if left:
        log.warning("restore backlog: dropping %s, left by a reconcile cut off", TABLE)
        await drop(ch)


async def _columns(ch: _CHClient, table: str, names: Sequence[str] | None) -> list[str]:
    """`name type` of each column of `table` a row inserts (`names`, in that order; all
    of them, in table order, for None). A `JSON` column is held as `String`: a stored
    row holds its value as text, which a JSON line's object field would have to be, and
    the insert into `table` parses it."""
    rows = await ch.query_all(
        "SELECT name, type FROM system.columns WHERE database = currentDatabase() "
        "AND table = {table:String} AND default_kind NOT IN ('MATERIALIZED', 'ALIAS', "
        "'EPHEMERAL') ORDER BY position",
        {"table": table},
    )
    types = {str(r["name"]): str(r["type"]) for r in rows}
    wanted = list(types) if names is None else list(names)
    missing = [n for n in wanted if n not in types]
    if missing:
        raise RuntimeError(f"loom.{table} lacks the columns {missing}")
    return [f"{n} {'String' if types[n].startswith('JSON') else types[n]}" for n in wanted]


async def create(ch: _CHClient) -> Scratch:
    """Create the table: loom.memory's inserted columns, loom.audit_log's as one tuple
    (`audit`), and the flags."""
    memory = await _columns(ch, "memory", MEMORY_PERSISTED_COLS)
    audit = await _columns(ch, "audit_log", None)
    columns = [*memory, f"audit Tuple({', '.join(audit)})", *(f"{f} UInt8" for f in _FLAGS)]
    replicated = await deployment_uses_replicated_mergetree(ch, settings.ch_replicated_mergetree)
    engine = "ReplicatedMergeTree" if replicated else "MergeTree"
    await ch.execute(
        f"CREATE TABLE {TABLE} ({', '.join(columns)}) ENGINE = {engine} ORDER BY ({_ORDER}) "
        "SETTINGS non_replicated_deduplication_window = 1000"
    )
    return Scratch(columns, audit)


def _names(columns: Sequence[str]) -> list[str]:
    return [c.split(" ", 1)[0] for c in columns]


def _line(row: str, alias: str, extra: str) -> str:
    """The JSON line of the stored row `row` of journal row or head `alias`, as the table
    takes it: the defaults a stored row leaves out ($1), the row, `requires_review` where
    the row leaves it out (`pg_memory.decode_row`), the typed columns laid over it
    (`head_row`), then `extra` (pairs of `jsonb_build_object`). Beside it, a sealed row's
    content key as hex ('-' when it has none), for `_opened`; NULL for a plain row."""
    typed = ", ".join(
        f"'{c}', {alias}.{c}::text" if c == "memory_id" else f"'{c}', {alias}.{c}"
        for c in TYPED_HEAD_FIELDS
    )
    review = (
        f"CASE WHEN {row} ? 'requires_review' THEN {row}->'requires_review' "
        f"ELSE to_jsonb((coalesce({row}->>'status', $1::jsonb->>'status') "
        "IN ('proposed', 'rejected'))::int) END"
    )
    key = f"CASE WHEN {row} ? '{SEALED}' THEN coalesce(encode({key_sql(alias)}, 'hex'), '-') END"
    return (
        f"($1::jsonb || {row} || jsonb_build_object('requires_review', {review}, {typed}, "
        f"{extra}))::text, {key}"
    )


def _delivery(alias: str) -> str:
    """The revision's delivery `d` while it owes something, joined to the row `alias`."""
    return (
        "LEFT JOIN loom.memory_deliveries d "
        f"ON (d.org, d.namespace, d.seq) = ({alias}.org, {alias}.namespace, {alias}.seq) "
        "AND NOT d.settled"
    )


# Whether a lane will send the head's search document: a delivery owes it and is not parked.
_DOC_OWED = (
    f"coalesce(d.targets & {pg_memory.SEARCH_DOC} <> 0 AND d.lease_until <> 'infinity', false)"
)
# What the copies leave out: a revision whose delivery is parked owing its memory row, which
# ClickHouse refused, so the restored copy lacked it too. It stays parked for
# `loom deliveries release`, and one that cannot be inserted fails no reconcile.
_NOT_PARKED = (
    f"NOT coalesce(d.lease_until = 'infinity' AND d.targets & {pg_memory.MEMORY_ROW} <> 0, false)"
)

# The journal's rows ClickHouse restored to a point may lack: those committed after it less
# the margin and LATE_DELIVERY_S ($2), and those delivered late after it less the margin
# ($3), each read on its own index (an OR would prune no partition), with whether each is
# its key's head. A row copied forward may come twice: the copies are one version.
_WINDOW = f"""
SELECT {
    _line(
        "w.payload->'row'",
        "w",
        "'audit', w.payload->'audit', "
        "'has_audit', coalesce(w.payload->'audit' ? 'ts', false)::int, "
        "'head', (c.version IS NOT NULL)::int, "
        f"'doc_owed', (c.version IS NOT NULL AND {_DOC_OWED})::int",
    )
}
FROM (
    SELECT j.* FROM loom.memory_journal j WHERE j.committed_at > $2
    UNION ALL
    SELECT j.* FROM loom.memory_journal j WHERE j.delivered_at > $3 AND j.committed_at <= $2
) w
LEFT JOIN loom.memory_current c
  ON (c.org, c.namespace, c.agent, c.user_id, c.session_id, c.memory_key)
   = (w.org, w.namespace, w.agent, w.user_id, w.session_id, w.memory_key)
 AND c.version = w.version
{_delivery("w")}
WHERE {_NOT_PARKED}
"""

# Every head, deleted ones included, with no audit row: what a republication sends when the
# journal may lack rows of its window.
_HEADS = f"""
SELECT {_line("c.row", "c", f"'head', 1, 'doc_owed', ({_DOC_OWED})::int")}
FROM loom.memory_current c
{_delivery("c")}
WHERE {_NOT_PARKED}
"""


async def _fill(ch: _CHClient, columns: Sequence[str], sql: str, *args: Any) -> int:
    """Stream the JSON lines `sql` selects into the table: one `COPY` on a session of its
    own, inserted a chunk of lines at a time. Returns how many."""
    structure = list(columns)
    names = ", ".join(_names(structure))

    async def insert(data: bytes) -> None:
        await ch.execute(
            f"INSERT INTO {TABLE} ({names}) SELECT {names} FROM backlog",
            settings={
                **committed_insert_settings(),
                # A field the table lacks refuses the chunk.
                "input_format_skip_unknown_fields": 0,
                "date_time_input_format": "best_effort",
            },
            external_data=ExternalData(
                file_name="backlog", data=_opened(data), fmt="JSONEachRow", structure=structure
            ),
        )

    sent = await _stream(sql, args, insert)
    log.info("restore backlog: %d rows streamed", sent)
    return sent


async def _stream(sql: str, args: Sequence[Any], insert: Callable[[bytes], Awaitable[None]]) -> int:
    """`COPY (sql) TO STDOUT` as lines, handed to `insert` in chunks of whole lines of
    CHUNK_BYTES or more. CSV with control characters for delimiter and quote, which JSON
    text and hex never hold raw, writes each column as it is."""
    buf = bytearray()
    lines = 0

    async def take(chunk: bytes) -> None:
        nonlocal lines
        buf.extend(chunk)
        # A line longer than a chunk waits for its end.
        cut = buf.rfind(b"\n") + 1 if len(buf) >= CHUNK_BYTES else 0
        if cut:
            data = bytes(buf[:cut])
            del buf[:cut]
            lines += data.count(b"\n")
            await insert(data)

    async with pg.dedicated(session_class="long") as conn:
        await conn.copy_from_query(
            sql,
            dict(pg_memory.SPARSE_DEFAULTS),
            *args,
            output=take,
            format="csv",
            delimiter="\x1f",
            quote="\x1e",
        )
    if buf:
        lines += bytes(buf).count(b"\n")
        await insert(bytes(buf))
    return lines


def _opened(data: bytes) -> bytes:
    """`COPY`'s lines as JSON lines: a plain row's as written, its empty key column cut,
    and a sealed row's opened with its content key (`content_keys.open_row`), which
    refuses one read without it."""
    data = data.replace(b"\x1f\n", b"\n")
    if b"\x1f" not in data:
        return data
    out = []
    for line in data.removesuffix(b"\n").split(b"\n"):
        text, _, key = line.partition(b"\x1f")
        if key:
            row = open_row(json.loads(text), None if key == b"-" else bytes.fromhex(key.decode()))
            text = json.dumps(row).encode()
        out.append(text + b"\n")
    return b"".join(out)


def window_start(after: datetime) -> datetime:
    """The earliest commit time a republication from `after` (a restore point less the
    margin) reads: a revision delivered within LATE_DELIVERY_S of its commit carries no
    late stamp."""
    return after - timedelta(seconds=pg_memory.LATE_DELIVERY_S)


async def _partition_key(ch: _CHClient, table: str) -> str:
    row = await ch.query_one(
        "SELECT partition_key FROM system.tables "
        "WHERE database = currentDatabase() AND name = {table:String}",
        {"table": table},
    )
    key = str(row["partition_key"]) if row else ""
    return "" if key.strip() in ("", "tuple()") else key


async def _insert(
    ch: _CHClient,
    table: str,
    columns: Sequence[str],
    select: str,
    params: dict[str, Any],
    *,
    stamps: ExternalData | None,
    mirrored: bool = False,
    parts_of: str | None = None,
) -> None:
    """`INSERT INTO loom.{table}` the rows `select` selects `columns` of, an insert per
    PARTITIONS_PER_INSERT of their partitions, each with its namespace's retention stamps
    (`stamps`, for a table that carries them). The partitions are listed from `parts_of`,
    a cheaper select whose rows cover theirs, when `select` joins."""
    key = await _partition_key(ch, table)
    groups: list[list[str]] = [[]]
    if key:
        found = await ch.query_all(
            f"SELECT DISTINCT toString({key}) AS p FROM ({parts_of or select})", params
        )
        parts = sorted(str(r["p"]) for r in found)
        n = PARTITIONS_PER_INSERT
        groups = [parts[i : i + n] for i in range(0, len(parts), n)]
    into = [*columns, *(STAMP_COLUMNS if stamps is not None else ())]
    for group in groups:
        rows = select
        bound = dict(params)
        if key:
            rows = f"SELECT * FROM ({select}) WHERE toString({key}) IN {{parts:Array(String)}}"
            bound["parts"] = group
        if stamps is not None:
            stamped = ", ".join(f"s.{c}" for c in STAMP_COLUMNS)
            rows = (
                f"SELECT r.*, {stamped} FROM ({rows}) AS r INNER JOIN stamps AS s "
                "ON r.org = s.org AND r.namespace = s.namespace"
            )
        await ch.execute(
            f"INSERT INTO loom.{table} ({', '.join(into)}) {rows}",
            bound,
            settings=mirrored_insert_settings() if mirrored else committed_insert_settings(),
            external_data=stamps,
        )


async def _batches(ch: _CHClient) -> list[list[tuple[str, str]]]:
    """The table's namespaces in batches of whole namespaces, each of BATCH_ROWS rows and
    one parameter's bytes (`FIELD_BYTES`) at most; a larger namespace is a batch alone."""
    rows = await ch.query_all(
        f"SELECT org, namespace, count() AS n FROM {TABLE} GROUP BY org, namespace "
        "ORDER BY org, namespace"
    )
    batches: list[list[tuple[str, str]]] = []
    size = width = 0
    for r in rows:
        pair = (str(r["org"]), str(r["namespace"]))
        n, w = int(r["n"]), rendered_width(pair)
        if not batches or size + n > BATCH_ROWS or width + w > FIELD_BYTES:
            batches.append([])
            size, width = 0, 2  # the brackets
        batches[-1].append(pair)
        size += n
        width += w
    return batches


async def _stamps(ch: _CHClient, pairs: Sequence[tuple[str, str]]) -> ExternalData:
    """Each namespace's retention stamps (`retention_stamps.stamp_rows`), as the external
    table `stamps` the inserts join."""
    rows: list[dict[str, Any]] = [{"org": o, "namespace": n} for o, n in pairs]
    await stamp_rows(ch, "loom.memory", rows)
    return ExternalData(
        file_name="stamps",
        data="\n".join(json.dumps(r) for r in rows).encode(),
        fmt="JSONEachRow",
        structure=["org String", "namespace String", *(f"{c} UInt16" for c in STAMP_COLUMNS)],
    )


def _memory_select() -> str:
    return f"SELECT {', '.join(f'm.{c} AS {c}' for c in MEMORY_PERSISTED_COLS)} FROM {TABLE} m"


def _on(left: str, right: str, columns: Sequence[str]) -> str:
    return " AND ".join(f"{left}.{c} = {right}.{c}" for c in columns)


# The stub search document (`embeddings.embedding_stub_row`) of the table's row `m`: its
# mirror columns (`sweeps.EMBEDDING_MIRROR`), no vector, the row's version, no lemma, which
# the worker that fills it writes (`build_embedding_row`), and the conflict resolver mark
# the caller names, in seconds since the epoch.
STUB_COLUMNS: dict[str, str] = {
    **EMBEDDING_MIRROR,
    "content_excerpt_lemma": "''",
    "scope": "{scope:String}",
    "embedding_model": "{model:String}",
    "embedding_dim": "0",
    "embedding": "arrayWithConstant({width:UInt32}, toFloat32(0))",
    "tombstoned_at": "NULL",
    "version": "m.version",
    "embed_attempts": "0",
    "embed_last_error": "''",
    "embed_failed_at": "NULL",
    "embed_retry_at": "NULL",
    "conflict_checked_at": "toDateTime({mark:Nullable(UInt32)})",
    "memory_key_embedding": "arrayWithConstant({key_width:UInt32}, toFloat32(0))",
    "memory_key_embedding_dim": "0",
}


def _slot_documents(columns: str) -> str:
    """`columns` of the live search documents of the batch's heads in a stub's slot (its
    scope, under the served model)."""
    return (
        f"SELECT {columns} FROM loom.memory_embeddings FINAL "
        f"PREWHERE ({_IDENTITY}) IN ({_BATCH_HEADS}) "
        "WHERE scope = {scope:String} AND embedding_model = {model:String} "
        "AND tombstoned_at IS NULL"
    )


# What a document copied for its head takes from the head: the mirror columns but its text,
# the same content as the document's own, and `created_at`, its partition, so the copy
# replaces the document.
_FROM_HEAD = [c for c in EMBEDDING_MIRROR if c not in ("content_excerpt", "created_at")]
_KEYED = (*IDENTITY_COLUMNS, "content_sha256")

# The document ClickHouse holds of a head's content at an older version (a status change,
# a tag, a verification), copied at the head's version with its mirror columns: its vector
# is kept, so nothing is embedded again.
_RECOPY = (
    "SELECT "
    + ", ".join(
        f"h.{c} AS {c}" if c in _FROM_HEAD or c == "version" else f"e.{c} AS {c}"
        for c in EMBEDDING_PERSISTED_COLS
    )
    + f" FROM ({_slot_documents('*')}) AS e INNER JOIN (SELECT "
    + ", ".join(f"{EMBEDDING_MIRROR[c]} AS {c}" for c in _FROM_HEAD)
    + f", m.version AS version FROM {TABLE} m WHERE {_DOCUMENTED} AND {_IN_BATCH}) AS h "
    f"ON {_on('e', 'h', _KEYED)} WHERE e.version < h.version"
)
# A stub for each head ClickHouse holds no document of its content for.
_STUBS = (
    "SELECT "
    + ", ".join(f"{STUB_COLUMNS[c]} AS {c}" for c in EMBEDDING_PERSISTED_COLS)
    + f" FROM {TABLE} m WHERE {_DOCUMENTED} AND {_IN_BATCH} "
    f"AND ({', '.join(f'm.{c}' for c in _KEYED)}) NOT IN ({_slot_documents(', '.join(_KEYED))})"
)
# The rows of memory_embeddings and of the table a batch's documents and tombstones go in:
# what lists their partitions.
_DOCUMENT_PARTS = (
    "SELECT created_at FROM loom.memory_embeddings "
    f"PREWHERE ({_IDENTITY}) IN ({_BATCH_HEADS}) "
    f"UNION ALL SELECT created_at FROM {TABLE} WHERE head = 1 AND (org, namespace) IN {_BATCH}"
)

# A bare tombstone (`embeddings._bare_tombstone`: no text or vector) at its head's version
# for each live document of a head that serves none, of any scope or model, below that
# version. It keeps the document's sort key, and `created_at`, its partition, so the two
# merge.
_TOMBSTONE_KEPT = (*IDENTITY_COLUMNS, "scope", "embedding_model", "created_at")
_TOMBSTONE_COLUMNS = [
    *_TOMBSTONE_KEPT,
    "tombstoned_at",
    "version",
    "embedding",
    "memory_key_embedding",
]
_TOMBSTONES = (
    f"SELECT {', '.join(f'e.{c} AS {c}' for c in _TOMBSTONE_KEPT)}, now() AS tombstoned_at, "
    "h.version AS version, arrayWithConstant({width:UInt32}, toFloat32(0)) AS embedding, "
    "arrayWithConstant({key_width:UInt32}, toFloat32(0)) AS memory_key_embedding "
    f"FROM (SELECT {', '.join(_TOMBSTONE_KEPT)}, version FROM loom.memory_embeddings FINAL "
    f"PREWHERE ({_IDENTITY}) IN ({_BATCH_HEADS}) WHERE tombstoned_at IS NULL) AS e "
    f"INNER JOIN (SELECT {_IDENTITY}, version FROM {TABLE} m WHERE {_RETIRED} AND {_IN_BATCH}) "
    f"AS h ON {_on('e', 'h', IDENTITY_COLUMNS)} WHERE e.version < h.version"
)

# loom.entity_vectors keys a memory's rows by (agent, user_id, memory_key), with no session,
# and has no version: a row created no later than the second of its head's version is
# retired, the latest of the sessions sharing it (`embeddings.retire_vectors_for_keys`).
_ENTITY_KEY = ("org", "namespace", "agent", "user_id", "memory_key")
_ENTITY_HEADS = (
    f"SELECT {', '.join(_ENTITY_KEY)} FROM {TABLE} WHERE head = 1 AND (org, namespace) IN {_BATCH}"
)
_ENTITY_PARTS = (
    f"SELECT created_at FROM loom.entity_vectors PREWHERE ({', '.join(_ENTITY_KEY)}) "
    f"IN ({_ENTITY_HEADS})"
)


def _entity_tombstones(columns: Sequence[str]) -> str:
    """Each live entity vector of a head that serves no search document, copied with
    `tombstoned_at` (the table is RMT on `created_at`, so the copy replaces it)."""
    picked = ", ".join(
        "now() AS tombstoned_at" if c == "tombstoned_at" else f"e.{c} AS {c}" for c in columns
    )
    key = ", ".join(_ENTITY_KEY)
    return (
        f"SELECT {picked} FROM (SELECT * FROM loom.entity_vectors FINAL "
        f"PREWHERE ({key}) IN ({_ENTITY_HEADS}) WHERE tombstoned_at IS NULL) AS e "
        f"INNER JOIN (SELECT {', '.join(f'm.{c} AS {c}' for c in _ENTITY_KEY)}, "
        "max(toDateTime(intDiv(m.version, 1000000000))) AS cutoff "
        f"FROM {TABLE} m WHERE {_RETIRED} AND {_IN_BATCH} GROUP BY {key}) AS h "
        f"ON {_on('e', 'h', _ENTITY_KEY)} WHERE e.created_at <= h.cutoff"
    )


def _params(model: str, *, owed: bool) -> dict[str, Any]:
    return {
        "model": model,
        "mark": int(OWED_MARK.timestamp()) if owed else None,
        "scope": EMBEDDING_PERSISTED_COLS["scope"],
        "width": placeholder_width("loom.memory_embeddings", "embedding"),
        "key_width": placeholder_width("loom.memory_embeddings", "memory_key_embedding"),
        "unsearchable": sorted(NON_SEARCHABLE_TYPES),
    }


async def _documents(ch: _CHClient, params: dict[str, Any], stamps: ExternalData) -> None:
    """The search documents of the batch's heads ClickHouse lacks at the head's version:
    a copy of the one it holds of the head's content (`_RECOPY`), else a stub (`_STUBS`).
    A document at or above the head's version is the head's already."""
    columns = list(EMBEDDING_PERSISTED_COLS)
    for select in (_RECOPY, _STUBS):
        await _insert(
            ch,
            "memory_embeddings",
            columns,
            select,
            params,
            stamps=stamps,
            parts_of=_DOCUMENT_PARTS,
        )


async def _audit_rows(ch: _CHClient, audit: Sequence[str]) -> None:
    """The audit rows ClickHouse lacks, one per hash, their verifier windows queued
    first (`pg_publish.queue_late_windows`)."""
    span = await ch.query_one(
        f"SELECT count() AS n, min(audit.ts) AS first, max(audit.ts) AS last FROM {TABLE} "
        "WHERE has_audit = 1"
    )
    if not span or not int(span["n"]):
        return
    window_s = int(settings.audit_checkpoint_window_seconds)
    starts = await ch.query_all(
        f"SELECT DISTINCT intDiv(toUnixTimestamp(audit.ts), {{w:UInt32}}) * {{w:UInt32}} AS s "
        f"FROM {TABLE} WHERE has_audit = 1",
        {"w": window_s},
    )
    await pg_publish.queue_late_windows(
        [datetime.fromtimestamp(int(r["s"]), UTC) for r in starts], ch
    )
    names = _names(audit)
    picked = ", ".join(f"tupleElement(audit, '{n}') AS {n}" for n in names)
    select = (
        f"SELECT {picked} FROM {TABLE} WHERE has_audit = 1 "
        "AND audit.row_hash NOT IN (SELECT row_hash FROM loom.audit_log "
        f"WHERE org IN (SELECT DISTINCT org FROM {TABLE}) "
        "AND event_type = 'memory.revision' "
        "AND ts BETWEEN {first:DateTime64(3)} AND {last:DateTime64(3)}) "
        "LIMIT 1 BY audit.row_hash"
    )
    await _insert(
        ch, "audit_log", names, select, {"first": span["first"], "last": span["last"]}, stamps=None
    )


async def _retire(
    ch: _CHClient,
    batches: Sequence[list[tuple[str, str]]],
    params: dict[str, Any],
    stamps: ExternalData,
) -> int:
    """The heads that serve no search document: the documents and entity vectors
    ClickHouse holds below each retired, a batch at a time, and each deleted decision's
    record. Returns how many heads."""
    entity = _names(await _columns(ch, "entity_vectors", None))
    for batch in batches:
        bound = {**params, "batch": batch}
        await _insert(
            ch,
            "memory_embeddings",
            _TOMBSTONE_COLUMNS,
            _TOMBSTONES,
            bound,
            stamps=stamps,
            parts_of=_DOCUMENT_PARTS,
        )
        await _insert(
            ch,
            "entity_vectors",
            entity,
            _entity_tombstones(entity),
            bound,
            stamps=None,
            parts_of=_ENTITY_PARTS,
        )
    await _retire_decisions(ch)
    row = await ch.query_one(f"SELECT count() AS n FROM {TABLE} m WHERE {_RETIRED}", params)
    return int(row["n"]) if row else 0


async def _retire_decisions(ch: _CHClient) -> None:
    """Each deleted decision head's record, unless its writer still holds a live decision
    under the key (`records.tombstone_decision_records`, read durably from Postgres)."""
    rows = await ch.query_all(
        f"SELECT org, namespace, groupUniqArray(memory_key) AS keys FROM {TABLE} "
        "WHERE head = 1 AND memory_type = 'decision' AND tombstoned_at IS NOT NULL "
        "GROUP BY org, namespace ORDER BY org, namespace"
    )
    for r in rows:
        org, namespace = str(r["org"]), str(r["namespace"])
        for keys in chunks(sorted(r["keys"])):
            live = await pg_memory.live_decision_writers(org, namespace, keys, durable=True)
            await tombstone_decision_records(
                org, namespace, keys, version=next_version(), ch=ch, live=live
            )


async def publish(ch: _CHClient, scratch: Scratch, *, model: str, owed: bool) -> int:
    """Publish what the table holds: the memory rows, the search documents ClickHouse
    lacks (`_documents`, each stub under embedding model `model`, owing the conflict
    resolver a judgement with `owed`), the audit rows ClickHouse lacks, then the
    retirements; and raise each namespace's write stamp. Returns how many heads serve no
    search document."""
    batches = await _batches(ch)
    if not batches:
        return 0
    pairs = [pair for batch in batches for pair in batch]
    stamps = await _stamps(ch, pairs)
    await _insert(
        ch, "memory", MEMORY_PERSISTED_COLS, _memory_select(), {}, stamps=stamps, mirrored=True
    )
    params = _params(model, owed=owed)
    for batch in batches:
        await _documents(ch, {**params, "batch": batch}, stamps)
    await _audit_rows(ch, scratch.audit)
    retired = await _retire(ch, batches, params, stamps)
    async with pg.transaction() as conn:
        await write_stamps.raise_stamps(conn, pairs)
    return retired


async def republish(ch: _CHClient, after: datetime, *, every_head: bool, model: str) -> Republished:
    """Republish the journal's rows ClickHouse restored to `after` plus the margin may
    lack, then, with `every_head` (the journal may lack some), every head, their stubs
    under embedding model `model`. The window's stubs owe the conflict resolver a
    judgement when it runs, as a delivery's stub does (`pg_delivery._search_documents`);
    those of every head do not, so no head is judged again. Drops the table before and
    after."""
    await drop(ch)
    try:
        # A read of the table, or of what an insert just landed, on any replica.
        with sequential_reads():
            scratch = await create(ch)
            rows = await _fill(ch, scratch.columns, _WINDOW, window_start(after), after)
            owed = settings.memory_conflict_resolver_enabled
            retired = await publish(ch, scratch, model=model, owed=owed)
            if every_head:
                await ch.execute(f"TRUNCATE TABLE {TABLE}")
                rows += await _fill(ch, scratch.columns, _HEADS)
                retired += await publish(ch, scratch, model=model, owed=False)
    finally:
        await drop(ch)
    return Republished(rows, retired)
