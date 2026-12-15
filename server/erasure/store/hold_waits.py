"""Statements of `loom.erasure_hold_waits`: the documents an erasure skipped because a legal
hold covered them, `waiting` until the release leg runs the erasure's steps for them, then
`done`, and deleted by whole key 90 days after they finished. Every statement filters on
the `(org, namespace)` prefix or a bound erasure id, and binds its values."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Final

from server.core import ch_params
from server.core.ch import sequential_reads
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.erasure.store.mutations import delete_scoped
from server.knowledge.domain.legal_holds import covered_sql

TABLE: Final = "loom.erasure_hold_waits"
# `erasure_id` is read as the column, never aliased to its text: an alias would shadow the
# column in the WHERE of the same statement. `_texts` turns it into text.
COLS: Final = (
    "org, namespace, erasure_id, source_uri, source_name, agent, "
    "user_id, session_id, scope_type, reference, hold_ids, turns, suppression_entry, state, "
    "created_at, finished_at, version"
)
INSERT_BATCH: Final = 1_000  # not a setting: rows a write sends at once
WAIT_KEYS_PAGE: Final = 10_000  # not a setting: (org, namespace) keys a discovery read answers


def _ch(ch: _CHClient | None) -> _CHClient:
    return ch or _default_client()


def _texts(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """`rows` with each erasure id as its text."""
    for r in rows:
        r["erasure_id"] = str(r["erasure_id"])
    return list(rows)


async def stored_rows(
    org: str,
    namespace: str,
    erasure_id: str,
    uris: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> dict[str, dict[str, Any]]:
    """The stored row of each of `uris` for the erasure, by address."""
    if not uris:
        return {}
    with sequential_reads():
        rows = await query_all_sliced(
            _ch(ch),
            f"SELECT {COLS} FROM {TABLE} FINAL WHERE org = {{org:String}} "
            "AND namespace = {ns:String} AND erasure_id = {eid:UUID} "
            "AND source_uri IN {uris:Array(String)}",
            {"org": org, "ns": namespace, "eid": erasure_id, "uris": list(uris)},
            "uris",
        )
    return {str(r["source_uri"]): r for r in _texts(rows)}


async def write(rows: Sequence[Mapping[str, Any]], *, ch: _CHClient | None = None) -> None:
    """Whole version rows, a batch at a time."""
    for i in range(0, len(rows), INSERT_BATCH):
        await _ch(ch).insert(TABLE, [dict(r) for r in rows[i : i + INSERT_BATCH]])


# Waiting rows no active hold of their namespace covers: by the address, by any `source:`
# tag of its head, or by the source the row names. `{held_ns}` is the one namespace.
_FREE: Final = f"NOT {covered_sql()}"


async def free_waiting_rows(
    org: str, namespace: str, limit: int, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The namespace's waiting rows no active hold covers, in key order: what a release
    leg may finish. Read past every cache, as the holds are."""
    with sequential_reads():
        rows = await _ch(ch).query_all(
            f"SELECT {COLS} FROM {TABLE} FINAL WHERE org = {{org:String}} "
            f"AND namespace = {{ns:String}} AND state = 'waiting' AND {_FREE} "
            "ORDER BY erasure_id, source_uri LIMIT {lim:UInt32}",
            params={"org": org, "ns": namespace, "held_ns": [namespace], "lim": limit},
        )
    return _texts(rows)


async def expired_done_keys(
    org: str, namespace: str, *, days: int, limit: int, ch: _CHClient | None = None
) -> dict[tuple[str, str], int]:
    """(erasure_id, source_uri) -> the `done` version of the rows that finished more than
    `days` ago."""
    with sequential_reads():
        rows = await _ch(ch).query_all(
            f"SELECT erasure_id, source_uri, version FROM {TABLE} FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} AND state = 'done' "
            "AND finished_at < now64(3) - INTERVAL {days:UInt16} DAY LIMIT {lim:UInt32}",
            params={"org": org, "ns": namespace, "days": days, "lim": limit},
        )
    return {(str(r["erasure_id"]), str(r["source_uri"])): int(r["version"]) for r in rows}


async def delete_done(
    org: str, namespace: str, done: Mapping[tuple[str, str], int], *, ch: _CHClient | None = None
) -> int:
    """Delete, per key of `done`, its `done` version and every older one, by literal
    (erasure_id, source_uri, version): FINAL then never answers an older `waiting`
    version, and a version written above the `done` one (a wait reopened since) stays.
    Answers the versions deleted."""
    if not done:
        return 0
    client = _ch(ch)
    keys = sorted(done)
    with sequential_reads():
        rows = await query_all_sliced(
            client,
            f"SELECT erasure_id, source_uri, version FROM {TABLE} "
            "WHERE org = {org:String} AND namespace = {ns:String} "
            "AND (erasure_id, source_uri) IN {keys:Array(Tuple(UUID, String))}",
            {"org": org, "ns": namespace, "keys": keys},
            "keys",
        )
    triples = sorted(
        (str(r["erasure_id"]), str(r["source_uri"]), int(r["version"]))
        for r in rows
        if int(r["version"]) <= done.get((str(r["erasure_id"]), str(r["source_uri"])), -1)
    )
    for part in ch_params.chunks(triples):
        await delete_scoped(
            TABLE,
            org=org,
            scope_where=(
                "namespace = {ns:String} AND (erasure_id, source_uri, version) "
                "IN {rows:Array(Tuple(UUID, String, UInt64))}"
            ),
            params={"ns": namespace, "rows": list(part)},
            ch=client,
        )
    return len(triples)


async def waiting_versions(*, days: int, ch: _CHClient | None = None) -> dict[tuple[str, str], int]:
    """Every (org, namespace) holding a waiting row or a `done` row finished more than
    `days` ago, with its newest version: the release leg's discovery. No FINAL: a stale
    version only adds a namespace whose read is empty. Paged by the key until a short
    page."""
    out: dict[tuple[str, str], int] = {}
    after = ("", "")
    while True:
        rows = await _ch(ch).query_all(
            f"SELECT org, namespace, max(version) AS v FROM {TABLE} "
            "WHERE (state = 'waiting' OR (state = 'done' "
            "AND finished_at < now64(3) - INTERVAL {days:UInt16} DAY)) "
            "AND (org, namespace) > ({a_org:String}, {a_ns:String}) "
            "GROUP BY org, namespace ORDER BY org, namespace LIMIT {page:UInt32}",
            {
                "days": days,
                "a_org": after[0],
                "a_ns": after[1],
                "page": WAIT_KEYS_PAGE,
            },
        )
        for r in rows:
            out[(str(r["org"]), str(r["namespace"]))] = int(r["v"])
        if len(rows) < WAIT_KEYS_PAGE:
            return out
        after = (str(rows[-1]["org"]), str(rows[-1]["namespace"]))


async def hold_counts(
    org: str, erasure_ids: Sequence[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The rows of the erasures, any state, and their turns, per (erasure, namespace,
    state, recorded source, recorded holds): what `erasure.status` and `erasure.list`
    count their hold fields from, one row per group, never one per document."""
    if not erasure_ids:
        return []
    rows = await query_all_sliced(
        _ch(ch),
        "SELECT erasure_id, namespace, state, source_name, hold_ids, "
        f"count() AS documents, sum(turns) AS turns FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND erasure_id IN {ids:Array(UUID)} "
        "GROUP BY erasure_id, namespace, state, source_name, hold_ids",
        {"org": org, "ids": list(erasure_ids)},
        "ids",
    )
    return _texts(rows)


async def waiting_rows_at(
    org: str,
    erasure_ids: Sequence[str],
    addresses: Sequence[tuple[str, str]],
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The waiting rows of the erasures at `addresses` (namespace, source_uri): those a
    document target of an active hold names, which a hold attributes by address."""
    if not erasure_ids or not addresses:
        return []
    rows = await query_all_sliced(
        _ch(ch),
        "SELECT erasure_id, namespace, source_uri, source_name, hold_ids, turns "
        f"FROM {TABLE} FINAL WHERE org = {{org:String}} AND erasure_id IN {{ids:Array(UUID)}} "
        "AND state = 'waiting' "
        "AND (namespace, source_uri) IN {addresses:Array(Tuple(String, String))}",
        {"org": org, "ids": list(erasure_ids), "addresses": list(addresses)},
        "addresses",
    )
    return _texts(rows)


async def released_vectors_left(
    org: str, namespace: str, uris: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, int]:
    """Vector rows of `uris` still stored, per address: counted after a rebuild."""
    if not uris:
        return {}
    with sequential_reads():
        rows = await query_all_sliced(
            _ch(ch),
            "SELECT source_uri, count() AS n FROM loom.chunk_vectors WHERE org = {org:String} "
            "AND namespace = {ns:String} AND source_uri IN {uris:Array(String)} "
            "GROUP BY source_uri",
            {"org": org, "ns": namespace, "uris": list(uris)},
            "uris",
        )
    return {str(r["source_uri"]): int(r["n"]) for r in rows}


async def visible_namespaces(
    names: Sequence[str], where: str, params: Mapping[str, Any], *, ch: _CHClient | None = None
) -> set[str]:
    """Of `names`, those an org-wide view's filter (`every_namespace_scope`: a fragment
    with a leading AND over a `namespace` column) admits, evaluated as every org-wide
    read evaluates it."""
    if not names:
        return set()
    rows = await _ch(ch).query_all(
        "SELECT namespace FROM (SELECT arrayJoin({names:Array(String)}) AS namespace) "
        f"WHERE 1{where}",
        params={**params, "names": list(names)},
    )
    return {str(r["namespace"]) for r in rows}
