"""`loom.document_links`: one row per version of an edge from a declaring document to a
target address. Reverse reads take candidate keys from `loom.document_link_targets`,
which only the materialized view writes, and decide on this table's newest versions.

`mark_writes.write_wave` is the one caller of `insert`, so every edge version lands in a
wave under its document's claim. The erasure statements live in
`server/erasure/store/steps_living_documents.py`.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Sequence
from datetime import datetime
from typing import Any, TypedDict, cast

from server.core import ch_params, ch_writes
from server.core.datetimes import naive_utc_now_ms
from server.core.key_range import after_key_params, after_key_sql, key_range_where
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain import document_links as rules
from server.knowledge.domain.document_links import EdgeFacts, Kind
from server.knowledge.store.documents import version_past

TABLE = "loom.document_links"
TARGETS_TABLE = "loom.document_link_targets"
KEY = ("namespace", "source_uri", "kind", "edge_id")  # the sort key after its org
COLUMNS = (
    "org",
    "namespace",
    "source_uri",
    "kind",
    "edge_id",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "declared_by",
    "target_namespace",
    "target_uri",
    "target_key",
    "target_user_id",
    "target_revision",
    "target_sha256",
    "state",
    "target_revision_now",
    "checked_at",
    "tombstoned_at",
    "version",
)
_DERIVED_FROM: tuple[Kind, ...] = ("derived_from",)
BOTH_KINDS: tuple[Kind, ...] = ("derived_from", "replaces")  # the edges between documents
RESTS_ON: tuple[Kind, ...] = ("rests_on",)
# not a setting: 50 derived_from, 10 replaces and 20 rests_on a document
EDGES_PER_DOCUMENT = 80
NAMING_MAX = 10_000  # not a setting: the edges naming some documents one read takes
_HISTORY_MAX = 10_000  # not a setting: every version of one document's edges
# the reverse table's sort key after its org, typed as its columns so a keyed read matches
_KEY_TUPLE = (
    "Tuple(String, UInt64, Enum8('derived_from' = 1, 'replaces' = 2, 'rests_on' = 3),"
    " String, String, UUID)"
)

EdgeKey = tuple[str, str, str, str]  # (namespace, source_uri, kind, edge_id)


class LinkRow(TypedDict):
    """One row, every column."""

    org: str
    namespace: str
    source_uri: str
    kind: str
    edge_id: str
    agent: str
    user_id: str
    session_id: str
    actor: str
    declared_by: str
    target_namespace: str
    target_uri: str
    target_key: int
    target_user_id: str
    target_revision: int
    target_sha256: str
    state: str
    target_revision_now: int
    checked_at: datetime
    tombstoned_at: datetime | None
    version: int


def _row(r: dict[str, Any]) -> LinkRow:
    """A row as read: the UUID as text."""
    return cast(LinkRow, {**r, "edge_id": str(r["edge_id"])})


def facts(row: LinkRow) -> EdgeFacts:
    return EdgeFacts(
        edge_id=row["edge_id"],
        kind=cast(Kind, row["kind"]),
        target_namespace=row["target_namespace"],
        target_uri=row["target_uri"],
        target_key=int(row["target_key"]),
        target_revision=int(row["target_revision"]),
        target_sha256=row["target_sha256"],
        target_user_id=row["target_user_id"],
        state=cast(rules.EdgeState, row["state"]),
        target_revision_now=int(row["target_revision_now"]),
        declared_by=cast(rules.DeclaredBy, row["declared_by"]),
        row_version=int(row["version"]),
    )


def edge_key(row: LinkRow) -> EdgeKey:
    return (row["namespace"], row["source_uri"], row["kind"], row["edge_id"])


def link_row(prior: LinkRow | None = None, /, **fields: Any) -> LinkRow:
    """A new version: every column of `prior` (or the defaults of a new edge), `fields`
    over them, checked now (unless `fields` set `checked_at`) and versioned past
    `prior`'s version."""
    base: dict[str, Any] = (
        dict(prior)
        if prior is not None
        else {
            "agent": "-",
            "user_id": "-",
            "session_id": "-",
            "actor": "",
            "declared_by": "field",
            "target_namespace": "",
            "target_uri": "",
            "target_key": 0,
            "target_user_id": "",
            "target_revision": 0,
            "target_sha256": "",
            "state": "live",
            "target_revision_now": 0,
            "tombstoned_at": None,
        }
    )
    at = naive_utc_now_ms()
    out = {**base, "checked_at": at, **fields}
    out["version"] = version_past(int(prior["version"]) if prior is not None else 0)
    missing = set(COLUMNS) - set(out)
    assert not missing, missing
    return cast(LinkRow, {c: out[c] for c in COLUMNS})


async def of_documents(
    org: str,
    docs: Sequence[tuple[str, str]],
    *,
    kinds: Collection[Kind] = _DERIVED_FROM,
    include_ended: bool = False,
    ch: _CHClient | None = None,
) -> list[LinkRow]:
    """S1: the edges `docs` declare (their live ones, or every version's newest with
    `include_ended`): point ranges of the sort key's prefix."""
    wanted = sorted(set(docs))
    live = "" if include_ended else " AND tombstoned_at IS NULL"
    out: list[LinkRow] = []
    for part in ch_params.chunks(wanted):
        n = _HISTORY_MAX if include_ended else EDGES_PER_DOCUMENT * len(part)
        rows = await (ch or _default_client()).query_all(
            f"SELECT * FROM {TABLE} FINAL WHERE org = {{org:String}}"
            " AND (namespace, source_uri) IN {docs:Array(Tuple(String, String))}"
            f" AND kind IN {{kinds:Array(String)}}{live} LIMIT {{n:UInt32}}",
            {"org": org, "docs": part, "kinds": sorted(kinds), "n": n},
        )
        out += [_row(r) for r in rows]
    return out


async def naming(
    org: str,
    targets: Sequence[tuple[str, str]],
    *,
    kind: Kind,
    limit: int,
    per_target: int | None = None,
    include_ended: bool = False,
    ch: _CHClient | None = None,
) -> list[LinkRow]:
    """S2: the live edges of `kind` whose newest version names one of `targets` (or every
    such edge with `include_ended`: a history names ended ones), at most `limit` however
    many statements the list takes: keys from the reverse table's point ranges, decided on
    this table's newest versions, the exact address matched (a key collision names
    nothing). With `per_target`, at most that many of each target's, the first by declaring
    address, so one target cannot take another's share of `limit`."""
    wanted = [(t, (t[0], rules.target_key(org, *t))) for t in sorted(set(targets))]
    live = "" if include_ended else " AND tombstoned_at IS NULL"
    each, bound = "", {}
    if per_target is not None:
        each = " ORDER BY namespace, source_uri LIMIT {each:UInt32} BY target_namespace, target_uri"
        bound = {"each": per_target}
    out: list[LinkRow] = []
    for part in ch_params.chunks_multi(wanted, widths=_naming_widths):
        rows = await (ch or _default_client()).query_all(
            f"""
            SELECT * FROM {TABLE} FINAL
            WHERE org = {{org:String}} AND kind = {{kind:String}}
              AND (org, namespace, source_uri, kind, edge_id) IN (
                  SELECT org, namespace, source_uri, kind, edge_id FROM {TARGETS_TABLE}
                  WHERE org = {{org:String}}
                    AND (target_namespace, target_key) IN {{keys:Array(Tuple(String, UInt64))}}
                    AND kind = {{kind:String}}{live})
              AND (target_namespace, target_uri) IN {{targets:Array(Tuple(String, String))}}{live}
              {each}
            LIMIT {{limit:UInt32}}
            """,
            {
                "org": org,
                "kind": kind,
                "keys": [k for _, k in part],
                "targets": [t for t, _ in part],
                "limit": limit - len(out),
            }
            | bound,
        )
        out += [_row(r) for r in rows]
        if len(out) >= limit:
            break
    return out


def _naming_widths(pair: tuple[tuple[str, str], tuple[str, int]]) -> tuple[int, int]:
    """What a target adds to `naming`'s two list parameters: its key, then its address."""
    target, key = pair
    return ch_params.rendered_width(key), ch_params.rendered_width(target)


async def replaced(
    org: str, docs: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> set[tuple[str, str]]:
    """S2 for replaces: those of `docs` a live replaces edge names."""
    edges = await naming(org, docs, kind="replaces", limit=NAMING_MAX, ch=ch)
    return {(e["target_namespace"], e["target_uri"]) for e in edges}


_REPLACED_TARGETS_SQL = f"""
    AND (namespace, source_uri) NOT IN (
        SELECT target_namespace, target_uri FROM {TABLE} FINAL
        WHERE org = {{replaced_org:String}} AND kind = 'replaces'
          AND target_namespace IN {{replaced_ns:Array(String)}} AND tombstoned_at IS NULL
          AND (org, namespace, source_uri, kind, edge_id) IN (
              SELECT org, namespace, source_uri, kind, edge_id FROM {TARGETS_TABLE}
              WHERE org = {{replaced_org:String}}
                AND target_namespace IN {{replaced_ns:Array(String)}}
                AND kind = 'replaces' AND tombstoned_at IS NULL))"""


def replaced_targets_sql(params: dict[str, Any], org: str, namespaces: Sequence[str]) -> str:
    """S5: ' AND …' keeping the documents of `org`'s `namespaces` that no live replaces
    edge names. Keys come from the reverse table's (org, target_namespace) range, decided
    on this table's newest versions; the replacer's liveness is not joined (a live edge
    implies a live replacer). It binds the org and namespaces it reads, so it needs no
    parameter of the statement it is nested in."""
    params["replaced_org"], params["replaced_ns"] = org, list(namespaces)
    return _REPLACED_TARGETS_SQL


def resting_term(org: str, namespace: str, key: str) -> Callable[[dict[str, Any]], str]:
    """A term over `namespace` and `source_uri` keeping the documents with a live
    rests_on edge to the decision `key` of `namespace`: a prefix read of the reverse
    table, decided on its newest versions."""

    def term(params: dict[str, Any]) -> str:
        params |= {
            "ro_org": org,
            "ro_ns": namespace,
            "ro_key": rules.target_key(org, namespace, key),
        }
        return (
            "(namespace, source_uri) IN (SELECT namespace, source_uri"
            f" FROM {TARGETS_TABLE} FINAL WHERE org = {{ro_org:String}}"
            " AND target_namespace = {ro_ns:String} AND target_key = {ro_key:UInt64}"
            " AND kind = 'rests_on' AND tombstoned_at IS NULL)"
        )

    return term


async def indexed_keys(
    org: str, page: Sequence[LinkRow], *, ch: _CHClient | None = None
) -> set[EdgeKey]:
    """S11: the edges of `page` naming a target whose reverse row exists, each looked up by
    the reverse table's whole sort key (any version is enough)."""
    keys = sorted(
        {
            (
                r["target_namespace"],
                int(r["target_key"]),
                r["kind"],
                r["namespace"],
                r["source_uri"],
                r["edge_id"],
            )
            for r in page
            if r["target_key"]
        }
    )
    out: set[EdgeKey] = set()
    for part in ch_params.chunks(keys):
        rows = await (ch or _default_client()).query_all(
            f"SELECT DISTINCT namespace, source_uri, kind, edge_id FROM {TARGETS_TABLE}"
            " WHERE org = {org:String}"
            " AND (target_namespace, target_key, kind, namespace, source_uri, edge_id)"
            f" IN {{keys:Array({_KEY_TUPLE})}} LIMIT {{n:UInt32}}",
            {"org": org, "keys": part, "n": len(part)},
        )
        out |= {
            (str(r["namespace"]), str(r["source_uri"]), str(r["kind"]), str(r["edge_id"]))
            for r in rows
        }
    return out


async def next_org(after: str, *, ch: _CHClient | None = None) -> str | None:
    """S3a: the first org above `after` that holds edges."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT org FROM {TABLE} WHERE org > {{after:String}} ORDER BY org LIMIT 1",
        {"after": after},
    )
    return str(rows[0]["org"]) if rows else None


async def slice_end(
    org: str, after: EdgeKey | None, n: int, *, ch: _CHClient | None = None
) -> EdgeKey | None:
    """S3b: the key of the `n`-th row version after `after` in the org (None: fewer left),
    read without FINAL in the sort key's own order."""
    params: dict[str, Any] = {"skip": n - 1}
    where = key_range_where(KEY, org, after, None, params)
    rows = await (ch or _default_client()).query_all(
        f"SELECT namespace, source_uri, kind, edge_id FROM {TABLE} WHERE 1{where}"
        " ORDER BY namespace, source_uri, kind, edge_id LIMIT 1 OFFSET {skip:UInt32}",
        params,
    )
    if not rows:
        return None
    r = rows[0]
    return (str(r["namespace"]), str(r["source_uri"]), str(r["kind"]), str(r["edge_id"]))


async def page(
    org: str,
    after: EdgeKey | None,
    upto: EdgeKey | None,
    *,
    n: int,
    ch: _CHClient | None = None,
) -> list[LinkRow]:
    """S3c: the live edges of the slice (`after`, `upto`]."""
    params: dict[str, Any] = {"n": n}
    where = key_range_where(KEY, org, after, upto, params)
    rows = await (ch or _default_client()).query_all(
        f"SELECT * FROM {TABLE} FINAL WHERE 1{where} AND tombstoned_at IS NULL LIMIT {{n:UInt32}}",
        params,
    )
    return [_row(r) for r in rows]


async def insert(rows: Sequence[LinkRow], *, ch: _CHClient | None = None) -> None:
    """S4: every version of one wave in one synchronous insert; the view writes the
    reverse rows inside it, and a retried block still reaches the view."""
    if not rows:
        return
    await (ch or _default_client()).insert(
        TABLE, [dict(r) for r in rows], settings=ch_writes.mirrored_insert_settings()
    )


async def gone_sources(
    org: str,
    namespace: str,
    *,
    after: tuple[str, str] | None,
    limit: int,
    source_uri: str = "",
    ch: _CHClient | None = None,
) -> list[tuple[str, str, str]]:
    """(source_uri, edge id, state) of each live `derived_from` edge of a live document
    whose source was deleted or is gone (a scrubbed edge reads gone), after `after`
    (source_uri, edge id as text) in that order, at most `limit`. The order and the cursor
    both compare the id as text."""
    one = " AND source_uri = {uri:String}" if source_uri else ""
    since = (
        f" AND {after_key_sql(('source_uri', 'toString(edge_id)'), ('String', 'String'))}"
        if after
        else ""
    )
    rows = await (ch or _default_client()).query_all(
        f"""
        SELECT source_uri, edge_id, state FROM {TABLE} FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND kind = 'derived_from'
          AND (state IN ('deleted', 'gone') OR target_key = 0) AND tombstoned_at IS NULL
          AND source_uri IN (SELECT source_uri FROM loom.documents FINAL
                             WHERE org = {{org:String}} AND namespace = {{ns:String}}{one}
                               AND superseded_at IS NULL){one}{since}
        ORDER BY source_uri, toString(edge_id)
        LIMIT {{limit:UInt32}}
        """,
        {
            "org": org,
            "ns": namespace,
            "uri": source_uri,
            "limit": int(limit),
            **after_key_params(after or ()),
        },
    )
    return [(str(r["source_uri"]), str(r["edge_id"]), str(r["state"])) for r in rows]
