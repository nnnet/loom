"""`loom.document_drafts`: agents' proposed edits held for a person under Agent drafts.

One row per draft version, keyed by (org, namespace, source_uri, draft_id); `content` is
the proposed text, which no read leg serves. Listers read sizes from `content.size`, the
size subcolumn: under FINAL, `length(content)` is not rewritten to it and would read every
draft's text. A draft is deleted whole, every version in one statement: deleting one
version would let FINAL serve an older `open` one.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain.drafts import DraftRow, OpenCounts, OpenRow
from server.knowledge.store.documents import excluded_sql

TABLE = "loom.document_drafts"
COLUMNS: tuple[str, ...] = (
    "org",
    "namespace",
    "source_uri",
    "draft_id",
    "agent",
    "user_id",
    "session_id",
    "actor",
    "token_creator",
    "title",
    "description",
    "content",
    "tags",
    "metadata",
    "source_class",
    "content_sha256",
    "change_note",
    "base_revision",
    "replaces",
    "derived_from",
    "state",
    "state_note",
    "decided_by",
    "decided_channel",
    "decided_at",
    "published_revision",
    "clears",
    "keeps_open",
    "anchor_commits",
    "created_at",
    "updated_at",
    "version",
)
# Every column but the text; `bytes` is its size.
_LIGHT = ", ".join(c for c in COLUMNS if c != "content") + ", content.size AS bytes"
_WHOLE = ", ".join(COLUMNS) + ", content.size AS bytes"
_DOC = "org = {org:String} AND namespace = {ns:String} AND source_uri = {uri:String}"
# a draft still open, or changed since `since` (the keep window)
_KEPT = "(state = 'open' OR updated_at >= {since:DateTime64(3)})"
_ROWS_MAX = 1000  # not a setting: the drafts of one document a read returns
_IDS_MAX = 1000  # not a setting: the ids one expiry statement deletes
_WRITE = {"async_insert": 0, "wait_for_async_insert": 1}
_DELETE = {"lightweight_deletes_sync": 2}

# The effective-open drafts of the namespaces `{dns}`: stored `open` and still on their
# base, as `drafts.effective_state` reads it (the live head's revision, or for a draft at
# a new address that replaces others no live document there). `org` names the org's
# parameter, so a list statement can bind its own; `detail` adds what a lister serves (the
# stored dry run and both sizes); `docs` keeps the drafts of `{docs}` only; `excluded`
# (`documents.excluded_sql`) leaves out the drafts at the addresses its term leaves out.
# The head is ClickHouse's: under the Postgres memory authority it trails the committed
# head by the revision's publication, and for that long a count or a list reads a draft
# the new head overtook as open and one written on that head as overtaken. Only the limits
# and the lists read this join; a decision on a draft reads the head itself.
_DETAIL_INNER = ", draft_id, session_id, change_note, content.size AS bytes, clears, keeps_open"
_DETAIL_OUTER = (
    ", o.draft_id AS draft_id, o.session_id AS session_id, o.base_revision AS base_revision,"
    " o.change_note AS change_note, o.bytes AS bytes, o.clears AS clears,"
    " o.keeps_open AS keeps_open, h.live_bytes AS live_bytes"
)
_LIVE_BYTES = ", content.size AS live_bytes"


def _effective_open(
    org: str, *, detail: bool = False, docs: bool = False, excluded: str = ""
) -> str:
    # What both reads of the drafts table keep.
    kept = " AND (namespace, source_uri) IN {docs:Array(Tuple(String, String))}" if docs else ""
    kept += excluded
    return f"""
SELECT o.namespace AS namespace, o.source_uri AS source_uri, o.actor AS actor,
       o.created_at AS created_at{_DETAIL_OUTER if detail else ""}
FROM (
    SELECT namespace, source_uri, actor, base_revision, replaces,
           created_at{_DETAIL_INNER if detail else ""}
    FROM loom.document_drafts FINAL
    WHERE org = {{{org}:String}} AND namespace IN {{dns:Array(String)}} AND state = 'open'{kept}
) AS o
LEFT JOIN (
    SELECT namespace, source_uri, revision, 1 AS live{_LIVE_BYTES if detail else ""}
    FROM loom.documents FINAL
    WHERE org = {{{org}:String}} AND namespace IN {{dns:Array(String)}}
      AND (namespace, source_uri) IN (
          SELECT namespace, source_uri FROM loom.document_drafts
          WHERE org = {{{org}:String}} AND namespace IN {{dns:Array(String)}}
            AND state = 'open'{kept})
      AND superseded_at IS NULL
) AS h ON o.namespace = h.namespace AND o.source_uri = h.source_uri
WHERE (o.base_revision > 0 AND h.live = 1 AND h.revision = o.base_revision)
   OR (o.base_revision = 0 AND notEmpty(o.replaces) AND h.live = 0)
   OR (o.base_revision = 0 AND empty(o.replaces) AND h.live = 1 AND h.revision = 0)
"""


def _pairs(value: Any, a: str, b: str) -> tuple[tuple[str, str], ...]:
    """A named-tuple array as pairs; ClickHouse reads its elements as dicts or tuples."""
    out = []
    for v in value or ():
        out.append((str(v[a]), str(v[b])) if isinstance(v, Mapping) else (str(v[0]), str(v[1])))
    return tuple(out)


def decoded(r: Mapping[str, Any]) -> DraftRow:
    """A read row as a DraftRow; `content` '' when it was not read."""
    return DraftRow(
        org=str(r["org"]),
        namespace=str(r["namespace"]),
        source_uri=str(r["source_uri"]),
        draft_id=str(r["draft_id"]),
        agent=str(r["agent"]),
        user_id=str(r["user_id"]),
        session_id=str(r["session_id"]),
        actor=str(r["actor"]),
        token_creator=str(r["token_creator"]),
        title=str(r["title"]),
        description=str(r["description"]),
        content=str(r.get("content") or ""),
        tags=tuple(str(t) for t in r["tags"] or ()),
        metadata=str(r["metadata"]),
        source_class=str(r["source_class"]),
        content_sha256=str(r["content_sha256"]),
        change_note=str(r["change_note"]),
        base_revision=int(r["base_revision"]),
        replaces=tuple(str(u) for u in r["replaces"] or ()),
        derived_from=str(r["derived_from"]),
        state=r["state"],
        state_note=str(r["state_note"]),
        decided_by=str(r["decided_by"]),
        decided_channel=str(r["decided_channel"]),
        decided_at=r["decided_at"],
        published_revision=int(r["published_revision"]),
        clears=_pairs(r["clears"], "mark_id", "part_key"),
        keeps_open=tuple(str(m) for m in r["keeps_open"] or ()),
        anchor_commits=_pairs(r["anchor_commits"], "code_namespace", "commit"),
        created_at=r["created_at"],
        updated_at=r["updated_at"],
        version=int(r["version"]),
        bytes=int(r.get("bytes") or 0),
    )


def encoded(row: DraftRow) -> dict[str, Any]:
    """The insert row of a DraftRow."""
    out: dict[str, Any] = {c: getattr(row, c) for c in COLUMNS}
    out["draft_id"] = uuid.UUID(row.draft_id)
    out["tags"] = list(row.tags)
    out["replaces"] = list(row.replaces)
    out["clears"] = [tuple(p) for p in row.clears]
    out["keeps_open"] = list(row.keeps_open)
    out["anchor_commits"] = [tuple(p) for p in row.anchor_commits]
    return out


async def get(
    org: str, namespace: str, source_uri: str, draft_id: str, *, ch: _CHClient | None = None
) -> DraftRow | None:
    """The draft, with its text; None when the document holds no such draft."""
    try:
        wanted = uuid.UUID(draft_id)
    except ValueError:
        return None
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_WHOLE} FROM {TABLE} FINAL WHERE {_DOC} AND draft_id = {{id:UUID}} LIMIT 1",
        {"org": org, "ns": namespace, "uri": source_uri, "id": wanted},
    )
    return decoded(rows[0]) if rows else None


async def of_document(
    org: str, namespace: str, source_uri: str, *, since: datetime, ch: _CHClient | None = None
) -> list[DraftRow]:
    """The document's drafts stored open or changed since `since`, newest first, without
    their text."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_LIGHT} FROM {TABLE} FINAL WHERE {_DOC} AND {_KEPT}"
        " ORDER BY updated_at DESC LIMIT {n:UInt32}",
        {"org": org, "ns": namespace, "uri": source_uri, "since": since, "n": _ROWS_MAX},
    )
    return [decoded(r) for r in rows]


async def of_documents(
    org: str,
    namespace: str,
    source_uris: Sequence[str],
    *,
    since: datetime,
    ch: _CHClient | None = None,
) -> list[DraftRow]:
    """`of_document` for each of `source_uris` in one statement: their drafts stored open or
    changed since `since`, newest first, at most _ROWS_MAX a document, without their
    text."""
    if not source_uris:
        return []
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_LIGHT} FROM {TABLE} FINAL WHERE org = {{org:String}}"
        " AND namespace = {ns:String} AND source_uri IN {uris:Array(String)}"
        f" AND {_KEPT} ORDER BY updated_at DESC"
        " LIMIT {n:UInt32} BY source_uri LIMIT {total:UInt32}",
        {
            "org": org,
            "ns": namespace,
            "uris": list(source_uris),
            "since": since,
            "n": _ROWS_MAX,
            "total": _ROWS_MAX * len(source_uris),
        },
    )
    return [decoded(r) for r in rows]


async def full_rows(
    org: str, keys: Sequence[tuple[str, str, str]], *, ch: _CHClient | None = None
) -> list[DraftRow]:
    """The drafts named by (namespace, source_uri, draft_id), with their text, to write a
    new version of or to read what the text declares."""
    if not keys:
        return []
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_WHOLE} FROM {TABLE} FINAL WHERE org = {{org:String}}"
        " AND (namespace, source_uri, draft_id) IN {keys:Array(Tuple(String, String, UUID))}"
        " LIMIT {n:UInt32}",
        {"org": org, "keys": [(ns, uri, uuid.UUID(i)) for ns, uri, i in keys], "n": len(keys)},
    )
    return [decoded(r) for r in rows]


async def open_of_documents(
    org: str, docs: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[DraftRow]:
    """The drafts stored open of the (namespace, source_uri) documents, without their text,
    read without sequential consistency: what a write's outdating step checks."""
    if not docs:
        return []
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_LIGHT} FROM {TABLE} FINAL WHERE org = {{org:String}}"
        " AND (namespace, source_uri) IN {docs:Array(Tuple(String, String))}"
        " AND state = 'open' LIMIT {n:UInt32}",
        {"org": org, "docs": [tuple(d) for d in docs], "n": _ROWS_MAX},
        settings={"select_sequential_consistency": 0},
    )
    return [decoded(r) for r in rows]


async def open_counts(
    org: str,
    namespaces: Sequence[str],
    *,
    actor: str = "",
    exclude: Callable[[dict[str, Any]], str] | None = None,
    ch: _CHClient | None = None,
) -> dict[str, OpenCounts]:
    """namespace -> its effective-open drafts, those `actor` wrote and the oldest one's
    `created_at`, for those of `namespaces` that hold one (S-D3), but those at the
    addresses `exclude` leaves out (`documents.excluded_sql`)."""
    if not namespaces:
        return {}
    params: dict[str, Any] = {
        "org": org,
        "dns": sorted(set(namespaces)),
        "actor": actor,
        "n": len(namespaces),
    }
    effective = _effective_open("org", excluded=excluded_sql(params, exclude))
    rows = await (ch or _default_client()).query_all(
        "SELECT namespace, count() AS total, countIf(actor = {actor:String}) AS mine,"
        f" min(created_at) AS oldest FROM ({effective}) GROUP BY namespace"
        " LIMIT {n:UInt32} SETTINGS join_use_nulls = 0",
        params,
    )
    return {
        str(r["namespace"]): OpenCounts(int(r["total"]), int(r["mine"]), r["oldest"]) for r in rows
    }


async def open_rows(
    org: str,
    namespaces: Sequence[str],
    *,
    docs: Sequence[tuple[str, str]] | None = None,
    limit: int,
    exclude: Callable[[dict[str, Any]], str] | None = None,
    ch: _CHClient | None = None,
) -> list[OpenRow]:
    """The effective-open drafts of `namespaces` (of the `docs` documents only, when
    given), oldest first, without their text, but those at the addresses `exclude` leaves
    out (`documents.excluded_sql`): what the listers serve."""
    if not namespaces or (docs is not None and not docs):
        return []
    params: dict[str, Any] = {"org": org, "dns": sorted(set(namespaces)), "n": limit}
    if docs is not None:
        params["docs"] = [tuple(d) for d in docs]
    effective = _effective_open(
        "org", detail=True, docs=docs is not None, excluded=excluded_sql(params, exclude)
    )
    rows = await (ch or _default_client()).query_all(
        f"SELECT * FROM ({effective}) ORDER BY created_at, namespace, source_uri, draft_id"
        " LIMIT {n:UInt32} SETTINGS join_use_nulls = 0",
        params,
    )
    return [
        OpenRow(
            namespace=str(r["namespace"]),
            source_uri=str(r["source_uri"]),
            draft_id=str(r["draft_id"]),
            actor=str(r["actor"]),
            session_id=str(r["session_id"]),
            base_revision=int(r["base_revision"]),
            change_note=str(r["change_note"]),
            created_at=r["created_at"],
            bytes=int(r["bytes"] or 0),
            live_bytes=int(r["live_bytes"] or 0),
            clears=_pairs(r["clears"], "mark_id", "part_key"),
            keeps_open=tuple(str(m) for m in r["keeps_open"] or ()),
        )
        for r in rows
    ]


async def published_notes(
    org: str, namespace: str, source_uris: Sequence[str], *, ch: _CHClient | None = None
) -> dict[tuple[str, int], tuple[str, str]]:
    """(source_uri, revision) -> the change note of the draft published as that revision
    and the person who published it, for the published drafts of `source_uris` still
    kept: the newest _ROWS_MAX revisions of each document. A publish that applied a draft's
    links alone wrote no revision (`drafts.wrote_revision`)."""
    if not source_uris:
        return {}
    rows = await (ch or _default_client()).query_all(
        f"SELECT source_uri, published_revision, change_note, decided_by FROM {TABLE} FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String}"
        " AND source_uri IN {uris:Array(String)} AND state = 'published'"
        " AND published_revision > base_revision"
        " ORDER BY published_revision DESC LIMIT {n:UInt32} BY source_uri",
        {"org": org, "ns": namespace, "uris": list(source_uris), "n": _ROWS_MAX},
    )
    return {
        (str(r["source_uri"]), int(r["published_revision"])): (
            str(r["change_note"]),
            str(r["decided_by"]),
        )
        for r in rows
    }


def open_keys_term(params: dict[str, Any], org: str, namespaces: Sequence[str]) -> str:
    """A `loom.documents` list term keeping the documents of `namespaces` that hold an
    effective-open draft (none for no namespace); sets its parameters in `params`."""
    if not namespaces:
        return "0"
    params["dorg"] = org
    params["dns"] = sorted(set(namespaces))
    effective = _effective_open("dorg")
    return f"(namespace, source_uri) IN (SELECT namespace, source_uri FROM ({effective}))"


def actor_keys_term(
    params: dict[str, Any], org: str, namespaces: Sequence[str], *, actor: str, since: datetime
) -> str:
    """A `loom.documents` list term keeping the documents of `namespaces` that `actor`
    holds a draft of changed since `since` (versions only grow `updated_at`, so any
    version that late is one of a draft still that late); sets its parameters."""
    params |= {"dorg": org, "mns": sorted(set(namespaces)), "dactor": actor, "dsince": since}
    return (
        "(namespace, source_uri) IN (SELECT namespace, source_uri FROM loom.document_drafts"
        " WHERE org = {dorg:String} AND namespace IN {mns:Array(String)}"
        " AND actor = {dactor:String} AND updated_at >= {dsince:DateTime64(3)})"
    )


def _prefix_term(params: dict[str, Any], prefixes: Sequence[str]) -> str:
    if not prefixes:
        return ""
    terms = []
    for i, p in enumerate(prefixes):
        params[f"p{i}"] = p
        terms.append(f"startsWith(source_uri, {{p{i}:String}})")
    return f" AND ({' OR '.join(terms)})"


async def of_actor(
    org: str,
    namespaces: Sequence[str],
    *,
    actor: str,
    since: datetime,
    uri_prefixes: Sequence[str] = (),
    limit: int,
    exclude: Callable[[dict[str, Any]], str] | None = None,
    ch: _CHClient | None = None,
) -> list[DraftRow]:
    """`actor`'s drafts in `namespaces` changed since `since`, newest first, without their
    text, but those at the addresses `exclude` leaves out (`documents.excluded_sql`); the
    actor bloom index narrows the keys before FINAL merges them."""
    if not namespaces:
        return []
    params: dict[str, Any] = {
        "org": org,
        "nss": sorted(set(namespaces)),
        "actor": actor,
        "since": since,
        "n": limit,
    }
    prefixes = _prefix_term(params, uri_prefixes) + excluded_sql(params, exclude)
    mine = "org = {org:String} AND namespace IN {nss:Array(String)} AND actor = {actor:String}"
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_LIGHT} FROM {TABLE} FINAL WHERE {mine}"
        f" AND (namespace, source_uri, draft_id) IN"
        f" (SELECT namespace, source_uri, draft_id FROM {TABLE} WHERE {mine})"
        f" AND updated_at >= {{since:DateTime64(3)}}{prefixes}"
        " ORDER BY updated_at DESC LIMIT {n:UInt32}",
        params,
    )
    return [decoded(r) for r in rows]


async def of_namespaces(
    org: str,
    namespaces: Sequence[str],
    *,
    since: datetime,
    uri_prefixes: Sequence[str] = (),
    limit: int,
    exclude: Callable[[dict[str, Any]], str] | None = None,
    ch: _CHClient | None = None,
) -> list[DraftRow]:
    """Every author's drafts in `namespaces` stored open or changed since `since`, stored
    open first, then newest first, without their text, but those at the addresses
    `exclude` leaves out (`documents.excluded_sql`)."""
    if not namespaces:
        return []
    params: dict[str, Any] = {"org": org, "nss": sorted(set(namespaces)), "since": since}
    params["n"] = limit
    prefixes = _prefix_term(params, uri_prefixes) + excluded_sql(params, exclude)
    rows = await (ch or _default_client()).query_all(
        f"SELECT {_LIGHT} FROM {TABLE} FINAL"
        " WHERE org = {org:String} AND namespace IN {nss:Array(String)}"
        f" AND (state = 'open' OR updated_at >= {{since:DateTime64(3)}}){prefixes}"
        " ORDER BY (state = 'open') DESC, updated_at DESC LIMIT {n:UInt32}",
        params,
    )
    return [decoded(r) for r in rows]


async def orgs(*, ch: _CHClient | None = None) -> list[str]:
    """Every org with a draft row: the LowCardinality org column only, no FINAL."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT org FROM {TABLE} ORDER BY org LIMIT 100000", {}
    )
    return [str(r["org"]) for r in rows]


async def expired(org: str, cutoff: datetime, *, ch: _CHClient | None = None) -> list[str]:
    """The ids of `org`'s drafts decided or outdated before `cutoff`, and of its drafts
    stored open, last changed before it, that a newer revision or a delete overtook
    before it too: the document's newest row, written or deleted before `cutoff`, is no
    longer the draft's base. At most a thousand of each.

    The overtaking is read from ClickHouse's head, which under the Postgres memory
    authority trails the committed one by the revision's publication: a draft overtaken
    in that window waits for a later pass, and none written on a head ClickHouse has not
    yet received is old enough to be taken."""
    client = ch or _default_client()
    params = {"org": org, "cutoff": cutoff, "n": _IDS_MAX}
    decided = await client.query_all(
        f"SELECT draft_id FROM {TABLE} FINAL WHERE org = {{org:String}}"
        " AND state != 'open' AND coalesce(decided_at, updated_at) < {cutoff:DateTime64(3)}"
        " LIMIT {n:UInt32}",
        params,
    )
    stale = await client.query_all(
        "SELECT o.draft_id AS draft_id FROM ("
        " SELECT namespace, source_uri, draft_id, base_revision, replaces"
        f" FROM {TABLE} FINAL WHERE org = {{org:String}}"
        " AND state = 'open' AND updated_at < {cutoff:DateTime64(3)}) AS o"
        " LEFT JOIN ("
        " SELECT namespace, source_uri, revision, superseded_at IS NULL AS live,"
        " coalesce(superseded_at, ingested_at) AS changed_at FROM loom.documents FINAL"
        " WHERE org = {org:String} AND (namespace, source_uri) IN (SELECT namespace, source_uri"
        f" FROM {TABLE} WHERE org = {{org:String}} AND state = 'open'"
        " AND updated_at < {cutoff:DateTime64(3)})"
        ") AS h ON o.namespace = h.namespace AND o.source_uri = h.source_uri"
        " WHERE h.changed_at < {cutoff:DateTime64(3)}"
        " AND NOT ((o.base_revision > 0 AND h.live = 1 AND h.revision = o.base_revision)"
        " OR (o.base_revision = 0 AND notEmpty(o.replaces) AND h.live = 0)"
        " OR (o.base_revision = 0 AND empty(o.replaces) AND h.live = 1 AND h.revision = 0))"
        " LIMIT {n:UInt32} SETTINGS join_use_nulls = 0",
        params,
    )
    return [str(r["draft_id"]) for r in [*decided, *stale]]


async def delete(org: str, draft_ids: Sequence[str], *, ch: _CHClient | None = None) -> None:
    """Delete every version of the named drafts of `org`."""
    if not draft_ids:
        return
    await (ch or _default_client()).execute(
        f"DELETE FROM {TABLE} WHERE org = {{org:String}} AND draft_id IN {{ids:Array(UUID)}}",
        {"org": org, "ids": [uuid.UUID(i) for i in draft_ids]},
        settings=_DELETE,
    )


async def insert(rows: Sequence[DraftRow], *, ch: _CHClient | None = None) -> None:
    """Insert draft versions, visible to the next FINAL read."""
    if rows:
        await (ch or _default_client()).insert(
            TABLE, [encoded(r) for r in rows], settings=dict(_WRITE)
        )
