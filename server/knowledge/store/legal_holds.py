"""Statements of `loom.legal_holds`, and the reads of `loom.documents` that say what a hold
covers. Every statement binds its values, filters on the `(org, namespace)` prefix and
carries a LIMIT where it can return many rows. The app builds every column of a write.
A statement that reads stored holds' targets inside reads past every cache, as the app
reads the hold rows, so what it answers is about the version the app read."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core import ch_params
from server.core.ch import sequential_reads
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.knowledge.domain.legal_holds import (
    AFTER,
    HELD_DOCUMENTS_SQL,
    HELD_TARGETS_SQL,
    LET_GO,
    MAX_ACTIVE_HOLDS,
    ONE_HOLD,
    OTHER_HOLDS,
    covered_sql,
    held_documents_sql,
    held_targets_sql,
    released_sql,
    source_names_of,
)

TABLE = "loom.legal_holds"
COLS = (
    "org, namespace, hold_no, state, reason, targets, placed_by, placed_at, updated_by, "
    "updated_at, released_by, released_at, erased_at, version"
)
_STAGS = "arrayFilter(x -> startsWith(x, 'source:'), tags)"
_HEAD_STAGS = "arrayFilter(x -> startsWith(x, 'source:'), argMax(tags, version))"
# The holds of a page, any state: their targets read inside the statement.
_PAGE_HOLDS = "(namespace, hold_no) IN {holds:Array(Tuple(String, UInt32))}"
_FIRST_NO = 4294967295  # the first page's bound: every hold number is below it

# A document's head names and title: uri -> (its source names, its title).
Presence = dict[str, tuple[frozenset[str], str]]


def _ch(ch: _CHClient | None) -> _CHClient:
    return ch or _default_client()


async def active_rows(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The namespace's active holds, one more than it may hold so the app sees too many."""
    return await _ch(ch).query_all(
        f"SELECT {COLS} FROM {TABLE} FINAL WHERE org = {{org:String}} "
        "AND namespace = {ns:String} AND state = 'active' LIMIT {lim:UInt32}",
        params={"org": org, "ns": namespace, "lim": MAX_ACTIVE_HOLDS + 1},
    )


async def active_rows_in(
    org: str, namespaces: Sequence[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The active holds of each of `namespaces`, each one more than it may hold so the
    app sees too many."""
    return await _ch(ch).query_all(
        f"SELECT {COLS} FROM {TABLE} FINAL WHERE org = {{org:String}} "
        "AND namespace IN {ns:Array(String)} AND state = 'active' "
        "LIMIT {lim:UInt32} BY namespace LIMIT {total:UInt32}",
        params={
            "org": org,
            "ns": list(namespaces),
            "lim": MAX_ACTIVE_HOLDS + 1,
            "total": (MAX_ACTIVE_HOLDS + 1) * len(namespaces),
        },
    )


async def active_count(org: str, namespace: str, *, ch: _CHClient | None = None) -> int:
    row = await _ch(ch).query_one(
        f"SELECT count() AS n FROM {TABLE} FINAL WHERE org = {{org:String}} "
        "AND namespace = {ns:String} AND state = 'active'",
        params={"org": org, "ns": namespace},
    )
    return int(row["n"]) if row else 0


async def active_namespaces(
    org: str, namespaces: Sequence[str] | None, *, ch: _CHClient | None = None
) -> set[str]:
    """The namespaces of `org` (of `namespaces`, when given) with an active hold."""
    named = "" if namespaces is None else " AND namespace IN {ns:Array(String)}"
    rows = await _ch(ch).query_all(
        f"SELECT DISTINCT namespace FROM {TABLE} FINAL WHERE org = {{org:String}}{named} "
        "AND state = 'active' LIMIT 100000",
        params={"org": org, "ns": list(namespaces or ())},
    )
    return {str(r["namespace"]) for r in rows}


async def rows_page(
    org: str,
    namespaces: list[str] | None,
    *,
    include_released: bool,
    after: tuple[str, int] | None,
    limit: int,
    visible: tuple[str, Mapping[str, Any]] | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """One page of holds, by namespace and newest first within one, `limit` + 1 rows.
    `namespaces` None reads every namespace of the org and needs `visible`, the WHERE
    fragment of what the org-wide view may read (applied before the LIMIT): an org-wide
    read never runs unfiltered."""
    if namespaces is None and visible is None:
        raise ValueError("an org-wide read of legal holds needs the caller's visible scope")
    where, scope_params = visible or ("", {})
    a_ns, a_no = after or ("", _FIRST_NO)
    return await _ch(ch).query_all(
        f"SELECT {COLS} FROM {TABLE} FINAL WHERE org = {{org:String}} "
        "AND (empty({ns:Array(String)}) OR namespace IN {ns:Array(String)}) "
        "AND ({released:UInt8} OR state = 'active') "
        "AND (namespace > {a_ns:String} OR (namespace = {a_ns:String} AND hold_no < {a_no:UInt32}))"
        f"{where} ORDER BY namespace ASC, hold_no DESC LIMIT {{lim:UInt32}}",
        params={
            **scope_params,
            "org": org,
            "ns": namespaces or [],
            "released": int(include_released),
            "a_ns": a_ns,
            "a_no": a_no,
            "lim": limit + 1,
        },
    )


async def row(
    org: str, namespace: str, hold_no: int, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    return await _ch(ch).query_one(
        f"SELECT {COLS} FROM {TABLE} FINAL WHERE org = {{org:String}} "
        "AND namespace = {ns:String} AND hold_no = {no:UInt32} LIMIT 1",
        params={"org": org, "ns": namespace, "no": hold_no},
    )


async def last_number(org: str, namespace: str, *, ch: _CHClient | None = None) -> int:
    """The highest hold number the namespace ever took: numbers only grow, so no FINAL."""
    with sequential_reads():
        got = await _ch(ch).query_one(
            f"SELECT max(hold_no) AS n FROM {TABLE} WHERE org = {{org:String}} "
            "AND namespace = {ns:String}",
            params={"org": org, "ns": namespace},
        )
    return int(got["n"] or 0) if got else 0


async def write(hold_row: dict[str, Any], *, ch: _CHClient | None = None) -> None:
    """One whole version row."""
    await _ch(ch).insert(TABLE, [hold_row])


async def marked_candidates(
    org: str, namespace: str, cut: datetime, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The namespace's active holds placed in or before the second `cut` and not marked
    erased yet."""
    with sequential_reads():
        return await _ch(ch).query_all(
            f"SELECT {COLS} FROM {TABLE} FINAL WHERE org = {{org:String}} "
            "AND namespace = {ns:String} AND state = 'active' AND erased_at IS NULL "
            "AND toStartOfSecond(placed_at) <= {cut:DateTime64(3)} LIMIT {lim:UInt32}",
            params={"org": org, "ns": namespace, "cut": cut, "lim": MAX_ACTIVE_HOLDS + 1},
        )


def _presence(rows: Sequence[Mapping[str, Any]]) -> Presence:
    return {
        str(r["source_uri"]): (source_names_of(r["stags"]), str(r["title"] or "")) for r in rows
    }


async def source_tags_of(
    org: str, namespace: str, uris: list[str], *, ch: _CHClient | None = None
) -> Presence:
    """Each address of `uris` that has a row: the source names and the title of its head
    (the newest row, live or a tombstone). Sliced past one parameter's bound."""
    rows = await query_all_sliced(
        _ch(ch),
        f"SELECT source_uri, {_HEAD_STAGS} AS stags, "
        "argMax(title, version) AS title FROM loom.documents "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND source_uri IN {uris:Array(String)} GROUP BY source_uri",
        {"org": org, "ns": namespace, "uris": list(dict.fromkeys(uris))},
        "uris",
    )
    return _presence(rows)


def _combo(held: Sequence[str]) -> frozenset[str]:
    return frozenset(t.removeprefix("source:") for t in held)


async def source_combos(
    org: str, namespace: str, names: list[str], *, ch: _CHClient | None = None
) -> dict[frozenset[str], int]:
    """Per combination of the source names among `names` a head carries, how many heads
    carry exactly those."""
    if not names:
        return {}
    tags = sorted({f"source:{n}" for n in names})
    rows = await _ch(ch).query_all(
        "SELECT held, count() AS n FROM (SELECT source_uri, arraySort(groupUniqArray(stag)) "
        f"AS held FROM loom.documents FINAL ARRAY JOIN {_STAGS} AS stag "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND hasAny(tags, {tags:Array(String)}) AND stag IN {tags:Array(String)} "
        "GROUP BY source_uri) GROUP BY held",
        params={"org": org, "ns": namespace, "tags": tags},
    )
    return {_combo(r["held"]): int(r["n"]) for r in rows}


async def document_rows(
    org: str, namespaces: list[str], *, ch: _CHClient | None = None
) -> dict[str, int]:
    """Document rows per namespace, every version counted: a list page's bound."""
    if not namespaces:
        return {}
    rows = await _ch(ch).query_all(
        "SELECT namespace, count() AS n FROM loom.documents WHERE org = {org:String} "
        "AND namespace IN {ns:Array(String)} GROUP BY namespace",
        params={"org": org, "ns": namespaces},
    )
    return {str(r["namespace"]): int(r["n"]) for r in rows}


def _page_params(org: str, holds: Sequence[tuple[str, int]]) -> dict[str, Any]:
    return {
        "org": org,
        "held_ns": sorted({ns for ns, _ in holds}),
        "holds": [(ns, no) for ns, no in holds],
    }


async def page_source_combos(
    org: str, holds: Sequence[tuple[str, int]], *, ch: _CHClient | None = None
) -> dict[str, dict[frozenset[str], int]]:
    """`source_combos` of stored holds over any namespaces, their targets read inside: per
    namespace, per combination of the page's source names a head carries, how many."""
    if not holds:
        return {}
    targets = held_targets_sql(_PAGE_HOLDS)
    sources = f"SELECT namespace, concat('source:', value) FROM ({targets}) WHERE kind = 'source'"
    with sequential_reads():
        rows = await _ch(ch).query_all(
            "SELECT namespace, held, count() AS n FROM (SELECT namespace, source_uri, "
            "arraySort(groupUniqArray(stag)) AS held FROM loom.documents FINAL "
            f"ARRAY JOIN {_STAGS} AS stag "
            "WHERE org = {org:String} AND namespace IN {held_ns:Array(String)} "
            f"AND hasAny(tags, (SELECT groupArray(concat('source:', value)) FROM ({targets}) "
            f"WHERE kind = 'source')) AND (namespace, stag) IN ({sources}) "
            "GROUP BY namespace, source_uri) GROUP BY namespace, held",
            params=_page_params(org, holds),
        )
    out: dict[str, dict[frozenset[str], int]] = {}
    for r in rows:
        out.setdefault(str(r["namespace"]), {})[_combo(r["held"])] = int(r["n"])
    return out


async def page_document_presence(
    org: str, holds: Sequence[tuple[str, int]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], tuple[frozenset[str], str]]:
    """`source_tags_of` of the document targets of stored holds, read inside: no
    slicing for 500 addresses."""
    if not holds:
        return {}
    targets = held_targets_sql(_PAGE_HOLDS)
    with sequential_reads():
        rows = await _ch(ch).query_all(
            f"SELECT namespace, source_uri, {_HEAD_STAGS} "
            "AS stags, argMax(title, version) AS title FROM loom.documents "
            "WHERE org = {org:String} AND namespace IN {held_ns:Array(String)} "
            f"AND (namespace, source_uri) IN (SELECT namespace, value FROM ({targets}) "
            "WHERE kind = 'document') GROUP BY namespace, source_uri",
            params=_page_params(org, holds),
        )
    return {
        (str(r["namespace"]), str(r["source_uri"])): (
            source_names_of(r["stags"]),
            str(r["title"] or ""),
        )
        for r in rows
    }


async def let_go(
    org: str, namespace: str, hold_no: int, gone: list[str], *, ch: _CHClient | None = None
) -> tuple[int, dict[int, int]]:
    """The documents the removal of the targets `gone` (their `target_key`s) stops the
    hold preserving, and per other active hold how many of those it still preserves."""
    client = _ch(ch)
    params = {"org": org, "held_ns": [namespace], "h": hold_no, "gone": gone}
    released = released_sql()
    others = held_targets_sql(OTHER_HOLDS)
    with sequential_reads():
        total = await client.query_one(f"SELECT count() AS n FROM ({released})", params=params)
        rows = await client.query_all(
            f"""
SELECT hold_no, uniqExact(source_uri) AS n FROM (
  SELECT t.hold_no AS hold_no, d.source_uri AS source_uri
  FROM (SELECT namespace, source_uri, stag FROM loom.documents FINAL
          ARRAY JOIN {_STAGS} AS stag
        WHERE org = {{org:String}} AND namespace IN {{held_ns:Array(String)}}
          AND (namespace, source_uri) IN ({released})) AS d
  INNER JOIN (SELECT namespace, hold_no, concat('source:', value) AS stag
              FROM ({others}) WHERE kind = 'source') AS t USING (namespace, stag)
  UNION ALL
  SELECT hold_no, value AS source_uri FROM ({others})
  WHERE kind = 'document' AND (namespace, value) IN ({released})
) GROUP BY hold_no ORDER BY hold_no
""",
            params=params,
        )
    return int(total["n"]) if total else 0, {int(r["hold_no"]): int(r["n"]) for r in rows}


# The addresses of the namespace with a deferred removal record or an erasure waiting on
# them: what waits on a hold.
_WAITING = (
    " AND (namespace, source_uri) IN (SELECT namespace, source_uri FROM loom.document_removals"
    " FINAL WHERE org = {org:String} AND namespace = {ns:String} AND state = 'deferred'"
    " UNION DISTINCT SELECT namespace, source_uri FROM loom.erasure_hold_waits FINAL"
    " WHERE org = {org:String} AND namespace = {ns:String} AND state = 'waiting')"
)


async def documents_page(
    org: str,
    namespace: str,
    hold_no: int,
    *,
    after: str,
    limit: int,
    waiting_only: bool = False,
    gone: Sequence[str] | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """One page of the documents a hold (any state) covers, by address after `after`.
    With `gone` (the `target_key`s of some of its targets), those the targets cover and
    no other target of the hold covers, what removing them lets go; with `waiting_only`,
    only those whose deletion waits on a hold."""
    covered = held_documents_sql(ONE_HOLD) if gone is None else released_sql()
    with sequential_reads():
        return await _ch(ch).query_all(
            "SELECT source_uri, title, tags, parseDateTime64BestEffortOrNull("
            "JSONExtractString(metadata, 'source_modified_at'), 3, 'UTC') AS item_time "
            "FROM loom.documents FINAL WHERE org = {org:String} AND namespace = {ns:String} "
            "AND source_uri > {after:String} "
            f"AND (namespace, source_uri) IN ({covered})"
            f"{_WAITING if waiting_only else ''} ORDER BY source_uri LIMIT {{lim:UInt32}}",
            params={
                "org": org,
                "ns": namespace,
                "held_ns": [namespace],
                "h": hold_no,
                "gone": list(gone or ()),
                "after": after,
                "lim": limit,
            },
        )


async def on_hold_by_source(
    org: str, namespaces: list[str], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], int]:
    """Per (namespace, source tag), the held documents that carry the tag: a document
    with two tags counts under both."""
    if not namespaces:
        return {}
    with sequential_reads():
        rows = await _ch(ch).query_all(
            f"SELECT namespace, stag AS tag, count() AS n FROM loom.documents FINAL "
            f"ARRAY JOIN {_STAGS} AS stag WHERE org = {{org:String}} "
            "AND namespace IN {held_ns:Array(String)} "
            f"AND (namespace, source_uri) IN ({HELD_DOCUMENTS_SQL}) GROUP BY namespace, tag",
            params={"org": org, "held_ns": namespaces},
        )
    return {(str(r["namespace"]), str(r["tag"])): int(r["n"]) for r in rows}


async def namespace_retention_days(org: str, namespace: str, *, ch: _CHClient | None = None) -> int:
    """The namespace's own `retention_days`, 0 with no directory row. Read here: a
    knowledge module may not import the identity store."""
    with sequential_reads():
        got = await _ch(ch).query_one(
            "SELECT retention_days FROM loom.namespaces FINAL WHERE org = {org:String} "
            "AND namespace = {ns:String} LIMIT 1",
            params={"org": org, "ns": namespace},
        )
    return int(got["retention_days"] or 0) if got else 0


# ---- What a release lets run, and what waits on a hold ----

# A deferred record of the namespace the targets let go cover and nothing left covers: by
# the address, a `source:` tag of its head or the source it names (`{held_ns}` the one
# namespace, `{h}` the hold, `{gone}` the `target_key`s of the targets let go).
_LET_GO_RECORDS = f"{covered_sql(LET_GO)} AND NOT {covered_sql(AFTER)}"
# One the targets let go cover that another hold, or a target left, still covers.
_STILL_HELD_RECORDS = f"{covered_sql(LET_GO)} AND {covered_sql(AFTER)}"
_DEFERRED = (
    "FROM loom.document_removals FINAL WHERE org = {org:String} AND namespace = {ns:String} "
    "AND state = 'deferred'"
)


def _let_go_params(org: str, namespace: str, hold_no: int, gone: Sequence[str]) -> dict[str, Any]:
    return {"org": org, "ns": namespace, "held_ns": [namespace], "h": hold_no, "gone": list(gone)}


async def would_run_counts(
    org: str, namespace: str, hold_no: int, gone: Sequence[str], *, ch: _CHClient | None = None
) -> list[tuple[str, str, str, int, int]]:
    """Per (source, cause, kind) the deferred records the removal of the targets `gone`
    lets run, with the XOR of their record hashes: exact, whatever their number. A record
    deferred, cancelled or swapped since moves its group's count or XOR."""
    with sequential_reads():
        rows = await _ch(ch).query_all(
            "SELECT source_name, cause, kind, count() AS n, "
            "groupBitXor(cityHash64(source_uri, cause, removal_id)) AS x "
            f"{_DEFERRED} AND {_LET_GO_RECORDS} GROUP BY source_name, cause, kind",
            params=_let_go_params(org, namespace, hold_no, gone),
        )
    return [
        (str(r["source_name"]), str(r["cause"]), str(r["kind"]), int(r["n"]), int(r["x"]))
        for r in rows
    ]


async def would_run_addresses(
    org: str,
    namespace: str,
    hold_no: int,
    gone: Sequence[str],
    groups: Sequence[tuple[str, str]],
    *,
    limit: int,
    ch: _CHClient | None = None,
) -> list[tuple[str, bool]]:
    """The first `limit` addresses of the records `would_run_counts` counts in the
    (source, cause) `groups`, by address, each with whether a privacy record removes it
    (else it is retired restorably): what the decision counts read."""
    if not groups:
        return []
    with sequential_reads():
        rows = await _ch(ch).query_all(
            "SELECT source_uri, max(kind = 'privacy') AS privacy "
            f"{_DEFERRED} AND {_LET_GO_RECORDS} "
            "AND (source_name, cause) IN {groups:Array(Tuple(String, String))} "
            "GROUP BY source_uri ORDER BY source_uri LIMIT {lim:UInt32}",
            params={
                **_let_go_params(org, namespace, hold_no, gone),
                "groups": list(groups),
                "lim": limit,
            },
        )
    return [(str(r["source_uri"]), bool(r["privacy"])) for r in rows]


async def still_held_addresses(
    org: str,
    namespace: str,
    hold_no: int,
    gone: Sequence[str],
    *,
    limit: int,
    ch: _CHClient | None = None,
) -> list[str]:
    """The first `limit` addresses whose deletion waits and that the targets `gone` cover
    while another hold, or a target left, still covers them."""
    with sequential_reads():
        rows = await _ch(ch).query_all(
            f"SELECT DISTINCT source_uri {_DEFERRED} AND {_STILL_HELD_RECORDS} "
            "ORDER BY source_uri LIMIT {lim:UInt32}",
            params={**_let_go_params(org, namespace, hold_no, gone), "lim": limit},
        )
    return [str(r["source_uri"]) for r in rows]


_WAITS = (
    "FROM loom.erasure_hold_waits FINAL WHERE org = {org:String} AND namespace = {ns:String} "
    "AND state = 'waiting'"
)


async def would_run_erasures(
    org: str, namespace: str, hold_no: int, gone: Sequence[str], *, ch: _CHClient | None = None
) -> list[tuple[str, str, int, int]]:
    """Per erasure, (erasure_id, reference, documents, XOR of their address hashes) of the
    waiting documents the removal of the targets `gone` lets finish: exact, whatever their
    number."""
    with sequential_reads():
        rows = await _ch(ch).query_all(
            "SELECT toString(erasure_id) AS eid, any(reference) AS reference, "
            "uniqExact(source_uri) AS documents, groupBitXor(cityHash64(source_uri)) AS x "
            f"{_WAITS} AND {_LET_GO_RECORDS} GROUP BY erasure_id ORDER BY erasure_id",
            params=_let_go_params(org, namespace, hold_no, gone),
        )
    return [(str(r["eid"]), str(r["reference"]), int(r["documents"]), int(r["x"])) for r in rows]


async def still_held_wait_addresses(
    org: str,
    namespace: str,
    hold_no: int,
    gone: Sequence[str],
    *,
    limit: int,
    ch: _CHClient | None = None,
) -> list[str]:
    """The first `limit` addresses an erasure waits on that the targets `gone` cover while
    another hold, or a target left, still covers them."""
    with sequential_reads():
        rows = await _ch(ch).query_all(
            f"SELECT DISTINCT source_uri {_WAITS} AND {_STILL_HELD_RECORDS} "
            "ORDER BY source_uri LIMIT {lim:UInt32}",
            params={**_let_go_params(org, namespace, hold_no, gone), "lim": limit},
        )
    return [str(r["source_uri"]) for r in rows]


async def waiting_erasure_counts(
    org: str, namespaces: Sequence[str], *, ch: _CHClient | None = None
) -> list[tuple[str, str, str, str, str, int, int]]:
    """(namespace, erasure_id, reference, source_name, document_uri, documents, turns) of
    the waiting rows of `namespaces`: grouped by the source a row names, and by address
    only for a row on a `document` target, so the answer is bounded by the holds."""
    if not namespaces:
        return []
    with sequential_reads():
        rows = await _ch(ch).query_all(
            # The address is picked in a subquery: grouping by an expression that holds
            # an IN subquery fails on the column it reads.
            "SELECT namespace, toString(erasure_id) AS eid, any(reference) AS reference, "
            "source_name, document_uri, count() AS documents, sum(turns) AS turns FROM "
            "(SELECT namespace, erasure_id, reference, source_name, turns, "
            "if((namespace, source_uri) IN (SELECT namespace, value FROM "
            f"({HELD_TARGETS_SQL}) WHERE kind = 'document'), source_uri, '') AS document_uri "
            "FROM loom.erasure_hold_waits FINAL "
            "WHERE org = {org:String} AND namespace IN {held_ns:Array(String)} "
            "AND state = 'waiting') GROUP BY namespace, erasure_id, source_name, document_uri",
            params={"org": org, "held_ns": sorted(set(namespaces))},
        )
    return [
        (
            str(r["namespace"]),
            str(r["eid"]),
            str(r["reference"]),
            str(r["source_name"]),
            str(r["document_uri"]),
            int(r["documents"]),
            int(r["turns"]),
        )
        for r in rows
    ]


async def waiting_erasure_of(
    org: str, namespace: str, uris: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, str]:
    """The erasure (its reference, else its id) the earliest waiting row of each address
    of `uris` belongs to."""
    if not uris:
        return {}
    with sequential_reads():
        rows = await query_all_sliced(
            _ch(ch),
            "SELECT source_uri, argMin(if(reference != '', reference, toString(erasure_id)), "
            "created_at) AS erasure FROM loom.erasure_hold_waits FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} AND state = 'waiting' "
            "AND source_uri IN {uris:Array(String)} GROUP BY source_uri",
            {"org": org, "ns": namespace, "uris": list(uris)},
            "uris",
        )
    return {str(r["source_uri"]): str(r["erasure"]) for r in rows}


async def deferred_counts(
    org: str, namespaces: Sequence[str], *, ch: _CHClient | None = None
) -> dict[tuple[str, str, str], int]:
    """Per (namespace, source, cause) the deferred records of `namespaces`."""
    if not namespaces:
        return {}
    with sequential_reads():
        rows = await _ch(ch).query_all(
            "SELECT namespace, source_name, cause, count() AS n FROM loom.document_removals "
            "FINAL WHERE org = {org:String} AND namespace IN {held_ns:Array(String)} "
            "AND state = 'deferred' GROUP BY namespace, source_name, cause",
            params={"org": org, "held_ns": sorted(set(namespaces))},
        )
    return {
        (str(r["namespace"]), str(r["source_name"]), str(r["cause"])): int(r["n"]) for r in rows
    }


async def deferred_on_document_targets(
    org: str, namespaces: Sequence[str], *, ch: _CHClient | None = None
) -> list[tuple[str, str, str, str]]:
    """(namespace, address, source, cause) of each deferred record of `namespaces` whose
    address an active hold names: at most 500 addresses a hold."""
    if not namespaces:
        return []
    with sequential_reads():
        rows = await _ch(ch).query_all(
            "SELECT namespace, source_uri, source_name, cause FROM loom.document_removals "
            "FINAL WHERE org = {org:String} AND namespace IN {held_ns:Array(String)} "
            "AND state = 'deferred' AND (namespace, source_uri) IN (SELECT namespace, value "
            f"FROM ({HELD_TARGETS_SQL}) WHERE kind = 'document')",
            params={"org": org, "held_ns": sorted(set(namespaces))},
        )
    return [
        (str(r["namespace"]), str(r["source_uri"]), str(r["source_name"]), str(r["cause"]))
        for r in rows
    ]


async def deferred_causes(
    org: str, namespace: str, hashes: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, str]:
    """Each address (by its hash, at most 500) with a deferred record: the cause of the
    oldest."""
    if not hashes:
        return {}
    with sequential_reads():
        rows = await _ch(ch).query_all(
            "SELECT source_uri, argMin(cause, changed_at) AS cause FROM loom.document_removals "
            "FINAL WHERE org = {org:String} AND namespace = {ns:String} "
            "AND address_sha256 IN {hashes:Array(String)} AND state = 'deferred' "
            "GROUP BY source_uri",
            params={"org": org, "ns": namespace, "hashes": list(hashes)},
        )
    return {str(r["source_uri"]): str(r["cause"]) for r in rows}


async def held_count_of_source(
    org: str, namespace: str, name: str, *, ch: _CHClient | None = None
) -> int:
    """The source's live documents an active hold covers: one statement, whatever the
    source's size."""
    with sequential_reads():
        row = await _ch(ch).query_one(
            "SELECT count() AS n FROM loom.documents FINAL WHERE org = {org:String} "
            "AND namespace = {ns:String} AND has(tags, {tag:String}) AND superseded_at IS NULL "
            f"AND (namespace, source_uri) IN ({HELD_DOCUMENTS_SQL})",
            params={"org": org, "ns": namespace, "held_ns": [namespace], "tag": f"source:{name}"},
        )
    return int((row or {}).get("n") or 0)


# ---- The release leg's reads and deletes ----


async def holds_versions(
    pairs: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], int]:
    """The newest version of any hold of each (org, namespace): what tells a release leg
    a namespace's holds changed. No FINAL: every version counts."""
    out: dict[tuple[str, str], int] = {}
    for part in ch_params.chunks(sorted(set(pairs))):
        rows = await _ch(ch).query_all(
            f"SELECT org, namespace, max(version) AS v FROM {TABLE} "
            "WHERE (org, namespace) IN {pairs:Array(Tuple(String, String))} "
            "GROUP BY org, namespace",
            params={"pairs": list(part)},
        )
        out.update({(str(r["org"]), str(r["namespace"])): int(r["v"]) for r in rows})
    return out


async def scrubbed_with_older(
    limit: int, *, ch: _CHClient | None = None
) -> list[tuple[str, str, int, int]]:
    """(org, namespace, hold number, newest version) of each hold released scrubbed (its
    namespace's erasure outlived it) whose older versions are still stored: the release
    leg deletes them. Every org: a small table, read once a pass."""
    rows = await _ch(ch).query_all(
        f"SELECT org, namespace, hold_no, max(version) AS v FROM {TABLE} "
        "GROUP BY org, namespace, hold_no "
        "HAVING argMax(state, version) = 'released' AND argMax(erased_at, version) IS NOT NULL "
        "AND argMax(reason, version) = '' AND empty(argMax(targets, version)) "
        "AND uniqExact(version) > 1 ORDER BY org, namespace, hold_no LIMIT {lim:UInt32}",
        params={"lim": limit},
    )
    return [(str(r["org"]), str(r["namespace"]), int(r["hold_no"]), int(r["v"])) for r in rows]


async def delete_older_versions(
    org: str, namespace: str, newest: Mapping[int, int], *, ch: _CHClient | None = None
) -> int:
    """Delete every version of the holds of `newest` (hold number -> newest version) below
    the newest, by literal (hold number, version): a released hold never changes, so its
    newest is never one of them. Answers the versions deleted."""
    if not newest:
        return 0
    client = _ch(ch)
    with sequential_reads():
        rows = await client.query_all(
            f"SELECT hold_no, version FROM {TABLE} WHERE org = {{org:String}} "
            "AND namespace = {ns:String} AND hold_no IN {nos:Array(UInt32)}",
            params={"org": org, "ns": namespace, "nos": sorted(newest)},
        )
    older = sorted(
        (int(r["hold_no"]), int(r["version"]))
        for r in rows
        if int(r["version"]) < newest[int(r["hold_no"])]
    )
    for part in ch_params.chunks(older):
        await client.execute(
            f"DELETE FROM {TABLE} WHERE org = {{org:String}} AND namespace = {{ns:String}} "
            "AND (hold_no, version) IN {pairs:Array(Tuple(UInt32, UInt64))}",
            params={"org": org, "ns": namespace, "pairs": list(part)},
            settings={"lightweight_deletes_sync": 2},
        )
    return len(older)
