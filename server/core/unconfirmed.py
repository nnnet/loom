"""loom.memory_unconfirmed: under the Postgres authority on a replicated ClickHouse, the
rows ClickHouse acknowledged that no confirm has yet seen on every replica.

A replica serves an insert's part some time after the acknowledgement, so a search that
may read any replica keeps a marker for such rows until a confirm
(`server.memory.store.visibility`) sees them on every replica the cluster lists. A clear
of a searched delivery that no confirm covered inserts one marker per cleared delivery per
searched table, in its own transaction (`pg_memory.complete_each`), and a direct write one
per table, namespace and partition of its insert (`direct_markers`): a replica takes a
part whole, so one row of it, the witness, stands for the rest. A search's barrier waits
on the markers it captured and confirms them itself (`captured`), a publication lane
sweeps its share of the rest (`oldest`), and an erasure deletes the markers of what it
erases (storage-authority.md, "Confirmed publication").

On one server there is no listing: an insert is visible at its acknowledgement, and no
marker is written. Boot refuses a replicated `loom.memory` with no cluster listing its
replicas (`require_listing`): a confirm through it would ask too few.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, NamedTuple

from server.core import rmt_carry
from server.core.ch_writes import Partition, partition_of
from server.settings import settings

TABLE = "loom.memory_unconfirmed"


class Spec(NamedTuple):
    """How a table's rows are found: the columns that pick one after org and namespace,
    each with its ClickHouse type, and the column its ReplacingMergeTree keeps the newest
    by (None: a row has no version, so any copy of its key is the row)."""

    columns: tuple[tuple[str, str], ...]
    version: str | None


_IDENTITY = (("agent", "String"), ("user_id", "String"), ("session_id", "String"))
# The tables a marker may name that `rmt_carry` does not carry, by columns of their own.
_UNCARRIED: dict[str, Spec] = {
    "memory_chunks": Spec(
        (("session_id", "String"), ("chunk_index", "UInt32"), ("content_sha256", "String")),
        None,
    ),
    "memory_evidence": Spec((*_IDENTITY, ("evidence_id", "UUID")), None),
    "memory_records": Spec(
        (("schema_name", "String"), ("memory_key", "String"), ("record_id", "UUID")), "version"
    ),
}
# Every table a marker may name: the two a delivery publishes for search, and those a
# direct write stamps (`write_stamps.direct_pairs`).
TABLES = ("memory", "memory_embeddings", "shared", "session_summaries", *_UNCARRIED)


def spec(table: str) -> Spec:
    """`table`'s Spec. A carried table's is its ORDER BY after org and namespace
    (`rmt_carry.register`), each column compared as text."""
    if table in _UNCARRIED:
        return _UNCARRIED[table]
    return Spec(tuple((c, "String") for c in rmt_carry.key(f"loom.{table}")[2:]), "version")


class Marker(NamedTuple):
    """Rows a confirm looks for, by one of them: its table, its key after org and
    namespace (`spec`) as text, and its version (0 for a table with none)."""

    org: str
    namespace: str
    table: str
    witness: tuple[str, ...]
    version: int
    user_id: str = "-"


def marker(table: str, row: Mapping[str, Any]) -> Marker | None:
    """`row` of `table` as a marker; None when it lacks a column of the key, whose value
    the insert left to ClickHouse."""
    s = spec(table)
    if any(row.get(c) is None for c, _ in s.columns):
        return None
    return Marker(
        str(row["org"]),
        str(row["namespace"]),
        table,
        tuple(str(row[c]) for c, _ in s.columns),
        int(row.get(s.version) or 0) if s.version else 0,
        str(row.get("user_id") or "-"),
    )


@dataclass(frozen=True)
class Listing:
    """A replicated ClickHouse: `cluster` lists the replicas a confirm asks. `shared`:
    SharedMergeTree, where a sequential read sees every acknowledged insert. `partitions`:
    each marked table's partition, from its live partition key."""

    cluster: str
    shared: bool
    partitions: Mapping[str, Partition | None]


class ListingMissing(RuntimeError):
    """A replicated `loom.memory` with no cluster listing its replicas: boot refuses."""


class _Unread:
    """No listing read yet."""


_UNREAD = _Unread()
# This process's listing (`listing`).
_listing: Listing | None | _Unread = _UNREAD


async def read_listing(ch: Any) -> Listing | None | _Unread:
    """The listing, from the live tables and `LOOM_CH_CLUSTER`: None on one server (a
    `loom.memory` that is not Replicated or Shared), `_UNREAD` while there is no
    loom.memory. ListingMissing for a replicated one whose cluster is unset, lists no
    host, holds more than one shard (a replica of one shard never shows another's rows),
    or lists fewer hosts than a Replicated loom.memory has replicas."""
    tables = await ch.query_all(
        "SELECT name, engine, partition_key FROM system.tables "
        "WHERE database = currentDatabase() AND name IN {tables:Array(String)}",
        {"tables": list(TABLES)},
    )
    engine = next((str(t["engine"]) for t in tables if t["name"] == "memory"), None)
    if engine is None:
        return _UNREAD
    if not engine.startswith(("Replicated", "Shared")):
        return None
    cluster = settings.ch_cluster
    hosts: set[tuple[str, int]] = set()
    shards: set[int] = set()
    if cluster:
        for r in await ch.query_all(
            "SELECT shard_num, host_name, port FROM system.clusters WHERE cluster = {c:String}",
            {"c": cluster},
        ):
            hosts.add((str(r["host_name"]), int(r["port"])))
            shards.add(int(r["shard_num"]))
    replicas = 0
    if engine.startswith("Replicated"):
        rows = await ch.query_all(
            "SELECT total_replicas FROM system.replicas "
            "WHERE database = currentDatabase() AND table = 'memory'",
            {},
        )
        replicas = max((int(r["total_replicas"]) for r in rows), default=0)
    if len(shards) > 1:
        why = f"holds {len(shards)} shards"
    elif len(hosts) < max(replicas, 1):
        why = f"lists {len(hosts)} of the {replicas} replicas" if hosts else "lists no replica"
    else:
        partitions = {str(t["name"]): partition_of(str(t["partition_key"])) for t in tables}
        return Listing(cluster, engine.startswith("Shared"), partitions)
    raise ListingMissing(
        f"loom.memory is {engine}, and LOOM_CH_CLUSTER ({cluster or 'unset'}) {why}: under "
        "the Postgres authority a write is published once every replica shows it, so set "
        f"LOOM_CH_CLUSTER to a cluster of one shard listing each of them{await _hint(ch)}"
    )


async def _hint(ch: Any) -> str:
    """The cluster a Replicated database lists its replicas as: its own name."""
    rows = await ch.query_all(
        "SELECT name, engine FROM system.databases WHERE name = currentDatabase()", {}
    )
    named = [str(r["name"]) for r in rows if r["engine"] == "Replicated"]
    return f" (this Replicated database lists them as cluster {named[0]})" if named else ""


async def listing(ch: Any = None) -> Listing | None:
    """This process's listing, read at its first use (`read_listing`). None on one server,
    and while there is no loom.memory, which is read again at the next use."""
    global _listing
    if isinstance(_listing, _Unread):
        from server.core.ch import get_client

        _listing = await read_listing(ch or get_client())
    return None if isinstance(_listing, _Unread) else _listing


async def require_listing(ch: Any) -> None:
    """At boot under the Postgres authority: read the listing, refusing a replicated
    ClickHouse that lists too few replicas (ListingMissing)."""
    global _listing
    _listing = _UNREAD
    await listing(ch)


def direct_markers(table: str, rows: Sequence[Mapping[str, Any]], listing: Listing) -> list[Marker]:
    """The markers of a direct write of `rows` into `table` (`loom.<name>`): one per
    namespace and partition, witnessed by its row of the newest version, the one a part
    keeps of its key. A row that lacks a column of the key witnesses nothing (`marker`)."""
    name = table.removeprefix("loom.")
    partition = listing.partitions.get(name)
    newest: dict[tuple[Any, ...], Marker] = {}
    for r in rows:
        m = marker(name, r)
        if m is None:
            continue
        place = (m.org, m.namespace, partition(r) if partition is not None else None)
        if place not in newest or m.version > newest[place].version:
            newest[place] = m
    return list(newest.values())


# The witnesses ($4) go as JSON text: a list of lists would bind as a 2-D array.
_INSERT = (
    f"INSERT INTO {TABLE} (org, namespace, tbl, witness, version, user_id) "
    "SELECT o, n, t, w::jsonb, v, u FROM unnest($1::text[], $2::text[], $3::text[], "
    "$4::text[], $5::bigint[], $6::text[]) AS k(o, n, t, w, v, u)"
)


async def insert(conn: Any, markers: Iterable[Marker]) -> None:
    """Insert `markers` on `conn`, in the caller's transaction."""
    rows = list(markers)
    if rows:
        await conn.execute(
            _INSERT,
            [m.org for m in rows],
            [m.namespace for m in rows],
            [m.table for m in rows],
            [json.dumps(list(m.witness)) for m in rows],
            [m.version for m in rows],
            [m.user_id for m in rows],
        )


class Stored(NamedTuple):
    """A marker as a sweep or a wait reads it: its id and age."""

    id: int
    marker: Marker
    age_s: float


_STORED = (
    "SELECT u.org, u.namespace, u.id, u.tbl, u.witness, u.version, u.user_id, "
    f"extract(epoch FROM now() - u.marked_at) AS age_s FROM {TABLE} u"
)


def _stored(rows: Iterable[Mapping[str, Any]]) -> list[Stored]:
    return [
        Stored(
            int(r["id"]),
            Marker(
                r["org"],
                r["namespace"],
                r["tbl"],
                tuple(r["witness"]),
                int(r["version"]),
                r["user_id"],
            ),
            float(r["age_s"]),
        )
        for r in rows
    ]


async def oldest(limit: int, lane: int = 0, lanes: int = 1) -> list[Stored]:
    """Up to `limit` markers of publication lane `lane` of `lanes` (a share by id), the
    oldest first. A table this build does not know is left to one that does."""
    from server.core import pg

    rows = await pg.fetch(
        f"{_STORED} WHERE u.id % $2 = $3 AND u.tbl = ANY($4::text[]) ORDER BY u.marked_at LIMIT $1",
        limit,
        lanes,
        lane,
        list(TABLES),
    )
    return _stored(rows)


async def captured(
    org: str,
    namespaces: Sequence[str] | None,
    marked: int,
    behind: Mapping[str, int],
    limit: int,
) -> list[Stored]:
    """Up to `limit` markers a search's barrier captured in these namespaces (any of the
    org's when None), by id: those up to the newest it saw (`marked`), and those of a
    revision at or below the generation it saw of a namespace `behind`, which the
    publication it waited for may have left since."""
    from server.core import pg

    args: list[Any] = [org, marked, list(behind), list(behind.values()), list(TABLES), limit]
    scoped = ""
    if namespaces is not None:
        args.append([n for n in namespaces if not pg.unstorable(n)])
        scoped = " AND u.namespace = ANY($7::text[])"
    rows = await pg.fetch(
        f"{_STORED} LEFT JOIN unnest($3::text[], $4::bigint[]) AS b(namespace, through) "
        f"ON b.namespace = u.namespace WHERE u.org = $1{scoped} AND u.tbl = ANY($5::text[]) "
        "AND (u.id <= $2 OR u.seq <= b.through) ORDER BY u.id LIMIT $6",
        *args,
    )
    return _stored(rows)


async def delete(stored: Sequence[Stored]) -> None:
    from server.core import pg

    if stored:
        await pg.execute(
            f"DELETE FROM {TABLE} u USING unnest($1::text[], $2::text[], $3::bigint[]) AS "
            "k(org, namespace, id) WHERE (u.org, u.namespace, u.id) = (k.org, k.namespace, k.id)",
            [s.marker.org for s in stored],
            [s.marker.namespace for s in stored],
            [s.id for s in stored],
        )
