"""Confirmed publication under the Postgres authority on a replicated ClickHouse
(`server.core.unconfirmed`): the confirm, one statement through `clusterAllReplicas`
asking every replica the cluster lists what its plain read shows of given rows, and the
settling of unconfirmed markers, by a lane's sweep or a search's wait.

Each table's block aggregates inside `view()`, so a replica that shows none of the rows
still answers, with an empty list; `skip_unavailable_shards = 0` fails the statement
when a listed replica does not answer. The same statement reads how many replicas the
cluster lists now, each a host and port, and an answer from fewer distinct servers (host
name and TCP port) confirms nothing. The read is a replica's plain one: no FINAL, no
sequential consistency, no query cache.
storage-authority.md, "Confirmed publication".
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from server.core import cell_ch, pg, unconfirmed
from server.core.ch import query_tag
from server.core.repo_base import _default_client
from server.core.unconfirmed import Marker, Stored
from server.observability import pg_pipeline

# system.query_log's log_comment of a confirm.
TAG = "publish.confirm"
# not a setting: the markers a lane's sweep, or a search's wait, settles in one confirm
SETTLE_ROWS = 1000
# The cluster read's settings, and a plain read on each replica whatever a profile sets;
# an aggregate over no rows still returns its row, so a replica holding none answers.
_SETTINGS = (
    f"{cell_ch.CLUSTER_SQL}, select_sequential_consistency = 0, "
    "empty_result_for_aggregation_by_empty_set = 0"
)
# The replicas the cluster lists now, read on the server the statement runs on.
_LISTED = (
    "SELECT '' AS t, '' AS h, toUInt16(0) AS p, [(toUInt64(count()), toUInt64(0))] AS seen "
    "FROM (SELECT DISTINCT host_name, port FROM system.clusters WHERE cluster = {cluster:String})"
)


def _value(ch_type: str, text: str) -> Any:
    return int(text) if ch_type.startswith("UInt") else text


def _text(column: str, ch_type: str) -> str:
    """`column` as `indexOf` matches it against a witness: a text column as text, so an
    Enum key such as memory_embeddings' scope matches its name."""
    return f"toString({column})" if ch_type == "String" else column


async def shown(
    markers: Sequence[Marker], listing: unconfirmed.Listing, *, ch: Any = None
) -> list[list[int | None]] | None:
    """What each replica's plain read shows of each marker's key: for each marker, the
    newest version each replica holds (None: no row of the key; 0 for a table whose rows
    carry none). None when fewer distinct servers answered than the cluster lists."""
    index: dict[str, dict[tuple[str, ...], int]] = {}
    for m in markers:
        keys = index.setdefault(m.table, {})
        keys.setdefault((m.org, m.namespace, *m.witness), len(keys) + 1)
    blocks = [_LISTED]
    params: dict[str, Any] = {"cluster": listing.cluster}
    for n, (table, keys) in enumerate(index.items()):
        spec = unconfirmed.spec(table)
        columns = (("org", "String"), ("namespace", "String"), *spec.columns)
        param = f"{{w{n}:Array(Tuple({', '.join(t for _, t in columns)}))}}"
        params[f"t{n}"] = table
        params[f"w{n}"] = [
            tuple(_value(t, v) for (_, t), v in zip(columns, key, strict=True)) for key in keys
        ]
        version = f"max({spec.version})" if spec.version else "toUInt64(0)"
        named = ", ".join(c for c, _ in columns)
        texts = ", ".join(_text(c, t) for c, t in columns)
        blocks.append(
            f"SELECT {{t{n}:String}} AS t, h, p, seen FROM clusterAllReplicas({{cluster:String}}, "
            "view(SELECT hostName() AS h, tcpPort() AS p, groupArray((i, v)) AS seen FROM ("
            f"SELECT indexOf({param}, ({texts})) AS i, {version} AS v FROM loom.{table} "
            f"WHERE ({named}) IN {param} GROUP BY i)))"
        )
    with query_tag(TAG):
        rows = await (ch or _default_client()).query_all(
            " UNION ALL ".join(blocks) + f" {_SETTINGS}", params
        )
    listed = 1
    answers: dict[str, dict[tuple[str, int], dict[int, int]]] = {}
    for r in rows:
        if not r["t"]:  # `_LISTED`'s row: [(replicas, 0)]
            listed = max(listed, int(r["seen"][0][0]))
            continue
        server = (str(r["h"]), int(r["p"]))
        answers.setdefault(str(r["t"]), {})[server] = {int(i): int(v) for i, v in r["seen"]}
    if any(len(answers.get(table, {})) < listed for table in index):
        return None
    return [
        [a.get(index[m.table][(m.org, m.namespace, *m.witness)]) for a in answers[m.table].values()]
        for m in markers
    ]


async def confirm(
    sends: Sequence[tuple[str, Sequence[Mapping[str, Any]]]], listing: unconfirmed.Listing
) -> bool:
    """Whether every replica shows every row of these inserts, each (table, rows), at its
    version or newer. A row that lacks a column of its table's key cannot be looked for,
    and confirms nothing."""
    markers = [unconfirmed.marker(table, row) for table, rows in sends for row in rows]
    looked = [m for m in markers if m is not None]
    if len(looked) < len(markers):
        return False
    if not looked:
        return True
    seen = await shown(looked, listing)
    return seen is not None and all(
        v is not None and v >= m.version
        for m, versions in zip(looked, seen, strict=True)
        for v in versions
    )


def _settled(stored: Stored, versions: list[int | None], bound_s: float) -> bool:
    """Whether a marker needs no more waiting: every replica shows its row at its version
    or newer, or, once the insert bound has passed since it, every replica gives the same
    answer, an older version or none (a row erased or redacted, or one never written)."""
    if all(v is not None and v >= stored.marker.version for v in versions):
        return True
    return stored.age_s > bound_s and len(set(versions)) == 1


async def settle(stored: Sequence[Stored], listing: unconfirmed.Listing) -> list[Stored]:
    """Delete those of these markers that need no more waiting (`_settled`), asked in one
    confirm. Returns the markers left: all of them when fewer replicas answered than
    the cluster lists."""
    if not stored:
        return []
    seen = await shown([s.marker for s in stored], listing)
    if seen is None:
        return list(stored)
    bound_s = pg.insert_bound_s()
    gone = {
        s.id for s, versions in zip(stored, seen, strict=True) if _settled(s, versions, bound_s)
    }
    await unconfirmed.delete([s for s in stored if s.id in gone])
    return [s for s in stored if s.id not in gone]


async def sweep(listing: unconfirmed.Listing, lane: int = 0, lanes: int = 1) -> int:
    """Settle the oldest markers of publication lane `lane` of `lanes`, up to SETTLE_ROWS,
    in one confirm. Records the markers read and the oldest one's age. Returns how many
    went."""
    stored = await unconfirmed.oldest(SETTLE_ROWS, lane, lanes)
    pg_pipeline.set_unconfirmed(lane, len(stored), stored[0].age_s if stored else None)
    left = await settle(stored, listing)
    return len(stored) - len(left)
