"""The reads that say which documents of an erasure's scope a legal hold keeps: the held
namespaces, the held documents with their keys, chunk versions and originals, the
erasable pages of a held namespace past one filter, and a release runner's keys.

SELECTs only, so they carry the hold subqueries a mutation cannot (`HELD_DOCUMENTS_SQL`).
Every read is sequentially consistent, and any failure is `HoldsUnreadable`: an erasure
that cannot read the holds keeps every document (the saga fails and runs again). A user
scope takes the user's spellings, lower-cased (`saga_steps.folded_spellings`).
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from server.core import pg
from server.core.ch import sequential_reads
from server.core.ch_params import chunks
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.erasure.domain.held_scope import (
    ERASABLE_PAGE,
    DocFilter,
    FilterOverflow,
    HeldScope,
    Kind,
    include,
)
from server.erasure.store.predicates import DOCUMENT_PERSON, DRAFT_PERSON
from server.knowledge.domain.legal_holds import (
    HELD_DOCUMENTS_SQL,
    HeldSet,
    HoldsUnreadable,
    held_set_of,
    hold_from_row,
    source_name_of,
    source_names_of,
)

# Every table of kind `doc` whose rows a document step deletes by row (DOC_FILTER_KINDS
# less loom.chunk_vectors, whose rows go by partition drop), plus loom.chunk_terms through
# its chunk rows (term = '', which carry source_uri).
ADDRESS_TABLES: tuple[str, ...] = (
    "loom.documents",
    "loom.chunks",
    "loom.chunk_terms",
    "loom.document_parses",
    "loom.document_anchors",
    "loom.document_open_marks",
    "loom.document_marks",
    "loom.document_mark_events",
    "loom.document_links",
    "loom.document_link_targets",
    "loom.datasets",
    "loom.dataset_rows",
    "loom.discussion_turns",
    "loom.document_drafts",
)
_HELD_NS = "{held_ns:Array(String)}"
_UIDS = "lowerUTF8(user_id) IN {uids:Array(String)}"
_LINK_USER = f"({_UIDS} OR lowerUTF8(target_user_id) IN {{uids:Array(String)}})"
# The user's rows of a table beyond its writer column, as the user's steps reach them: a
# link row naming them as its target's writer, a draft they acted on, decided or
# authorized (`DRAFT_PERSON`), and a document version naming them as its publisher,
# protector or hidden-passage reviewer (`DOCUMENT_PERSON`), whose names the documents
# step blanks.
_USER_ROWS = {
    "loom.document_links": _LINK_USER,
    "loom.document_link_targets": _LINK_USER,
    "loom.document_drafts": DRAFT_PERSON,
    "loom.documents": f"({_UIDS} OR {DOCUMENT_PERSON})",
}


def _branch(table: str, *, user: bool, after: bool) -> str:
    where = f"org = {{org:String}} AND namespace IN {_HELD_NS}"
    if table == "loom.chunk_terms":
        where += " AND term = ''"
    if user:
        where += f" AND {_USER_ROWS.get(table, _UIDS)}"
    if after:
        where += " AND (namespace, source_uri) > ({a_ns:String}, {a_uri:String})"
    return f"SELECT namespace, source_uri FROM {table} WHERE {where}"


def scope_addresses_sql(*, user: bool, after: bool = False) -> str:
    """(namespace, source_uri) of every row of the held namespaces in ADDRESS_TABLES (the
    user's, for a user scope, `_USER_ROWS`; past the keyset `(a_ns, a_uri)` with
    `after`). Not loom.documents alone: another writer's later version of an address in
    the same month merges the user's row away there, while the user's chunks, chunk rows,
    parses, marks and turn maps of that address stay for the user's steps to delete."""
    branches = " UNION DISTINCT ".join(_branch(t, user=user, after=after) for t in ADDRESS_TABLES)
    return f"SELECT namespace, source_uri FROM ({branches})"


def _user(scope_type: str) -> bool:
    return scope_type not in ("namespace", "namespace_list", "session")


def _scope_namespaces(scope: str | Sequence[str]) -> list[str]:
    return [scope] if isinstance(scope, str) else sorted({str(x) for x in scope})


def _params(
    org: str, scope_type: str, held_ns: Sequence[str], spellings: Sequence[str]
) -> dict[str, Any]:
    params: dict[str, Any] = {"org": org, "held_ns": list(held_ns)}
    if _user(scope_type):
        if not spellings:
            # Without them a user's held documents would be read under one spelling only.
            raise TypeError("a user scope's held documents need the user's spellings")
        params["uids"] = params["spellings"] = sorted({s.lower() for s in spellings})
    return params


async def _read(
    sql: str, params: dict[str, Any], *, ch: _CHClient | None = None, sliced: str = ""
) -> list[dict[str, Any]]:
    client = ch or _default_client()
    try:
        with sequential_reads():
            if sliced:
                return await query_all_sliced(client, sql, params, sliced)
            return await client.query_all(sql, params=params)
    except Exception as e:  # an unread hold state means every document is held
        raise HoldsUnreadable(type(e).__name__) from e


async def _active_hold_rows(
    org: str, namespaces: Sequence[str] | None, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    where = "" if namespaces is None else f" AND namespace IN {_HELD_NS}"
    return await _read(
        "SELECT org, namespace, hold_no, state, reason, targets, placed_by, placed_at, "
        "updated_by, updated_at, released_by, released_at, erased_at, version "
        f"FROM loom.legal_holds FINAL WHERE org = {{org:String}}{where} AND state = 'active'",
        {"org": org, "held_ns": list(namespaces or [])},
        ch=ch,
    )


async def held_namespaces(
    org: str, scope_type: str, scope: str | Sequence[str], *, ch: _CHClient | None = None
) -> list[str]:
    """The namespaces of the scope with an active hold (any of the org's for a user)."""
    if scope_type == "session":
        return []
    names = None if _user(scope_type) else _scope_namespaces(scope)
    if names is not None and not names:
        return []
    where = "" if names is None else f" AND namespace IN {_HELD_NS}"
    rows = await _read(
        "SELECT DISTINCT namespace FROM loom.legal_holds FINAL "
        f"WHERE org = {{org:String}}{where} AND state = 'active' ORDER BY namespace",
        {"org": org, "held_ns": names or []},
        ch=ch,
    )
    return [str(r["namespace"]) for r in rows]


async def bind_held(
    params: dict[str, Any],
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> None:
    """Binds `held_ns`, the scope's held namespaces, when it has any, for
    `held_exclusion`: the count of a scope no hold reaches keeps its statement."""
    held = await held_namespaces(org, scope_type, scope, ch=ch)
    if held:
        params["held_ns"] = held


async def held_sets(
    org: str, namespaces: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, HeldSet]:
    """What the active holds of each of `namespaces` cover: one read."""
    by_ns: dict[str, list[Any]] = {ns: [] for ns in namespaces}
    try:
        for r in await _active_hold_rows(org, list(namespaces), ch=ch):
            by_ns.setdefault(str(r["namespace"]), []).append(hold_from_row(r))
        return {ns: held_set_of(holds) for ns, holds in by_ns.items()}
    except HoldsUnreadable:
        raise
    except Exception as e:  # a hold row this build cannot parse holds everything
        raise HoldsUnreadable(type(e).__name__) from e


async def scope_has_held_documents(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    *,
    user_id: str = "",
    spellings: Sequence[str] = (),
    ch: _CHClient | None = None,
) -> bool:
    """Whether the erasure of the scope would skip a held document: a namespace scope
    with an active hold, a user with a row of a held document. HoldsUnreadable when a
    hold of the scope cannot be read, which would hold every document of its namespace."""
    held_ns = await held_namespaces(org, scope_type, scope, ch=ch)
    if not held_ns:
        return False
    await held_sets(org, held_ns, ch=ch)
    if not _user(scope_type):
        return True
    params = _params(org, scope_type, held_ns, spellings)
    rows = await _read(
        f"SELECT 1 FROM ({scope_addresses_sql(user=True)}) "
        f"WHERE (namespace, source_uri) IN ({HELD_DOCUMENTS_SQL}) LIMIT 1",
        params,
        ch=ch,
    )
    if rows:
        return True
    return bool(await _unpublished(org, held_ns, spellings, ch=ch))


def _in_user_scope(user: bool) -> str:
    return f" AND (namespace, source_uri) IN ({scope_addresses_sql(user=True)})" if user else ""


def _originals_sql(*, held: bool, mine: str = "") -> str:
    """The (namespace, sha) of the originals and artifacts of the held namespaces'
    documents a hold keeps (`held`), else of those it does not keep."""
    return (
        "SELECT DISTINCT namespace, sha FROM (SELECT namespace, "
        "arrayJoin([blob_path, artifact_sha256]) AS sha FROM loom.documents FINAL "
        f"WHERE org = {{org:String}} AND namespace IN {_HELD_NS} "
        f"AND (namespace, source_uri) {'' if held else 'NOT '}IN ({HELD_DOCUMENTS_SQL})"
        f"{mine}) WHERE sha != ''"
    )


async def _unpublished(
    org: str,
    held_ns: Sequence[str],
    spellings: Sequence[str],
    *,
    ch: _CHClient | None = None,
) -> list[tuple[str, str, str, str, str]]:
    """Under the Postgres authority, the heads committed in Postgres whose loom.documents
    row is not published yet and that a hold covers: (namespace, source_uri, source
    name, blob_path, artifact_sha256). HELD_DOCUMENTS_SQL reads loom.documents, so a new
    document of a held source is invisible to it until its delivery lands."""
    if not pg.enabled() or not held_ns:
        return []
    from server.erasure.store import steps_pg

    sets = await held_sets(org, held_ns, ch=ch)
    tags = sorted({t for s in sets.values() for t in s.source_tags()})
    uris = sorted({u for s in sets.values() for u in s.docs})
    if not tags and not uris:
        return []
    try:
        rows = await steps_pg.held_unpublished_heads(
            org, list(held_ns), tags, uris, spellings=[s.lower() for s in spellings]
        )
    except Exception as e:  # an unread head may be held
        raise HoldsUnreadable(type(e).__name__) from e
    out: list[tuple[str, str, str, str, str]] = []
    for r in rows:
        ns, uri, head_tags = str(r["namespace"]), str(r["source_uri"]), list(r["tags"] or [])
        held = sets.get(ns)
        if held is not None and held.covers(source_names_of(head_tags), uri):
            out.append(
                (
                    ns,
                    uri,
                    source_name_of(head_tags) or "",
                    str(r["blob_path"] or ""),
                    str(r["artifact_sha256"] or ""),
                )
            )
    return out


def held_rows_sql(kind: Kind, *, user: bool = False) -> str:
    """The rows of a table of `kind` a legal hold keeps, as a condition for a census count
    (binds `{org}`, `{held_ns}`, and `{uid}` for a user's blob rows). A chunk-term row by
    its version: a posting row stores `source_uri = ''`, and only `version_id` ties it to
    a document."""
    if kind == "doc":
        return f"(namespace, source_uri) IN ({HELD_DOCUMENTS_SQL})"
    if kind == "version":
        return (
            "version_id IN (SELECT DISTINCT version_id FROM loom.chunk_terms "
            f"WHERE org = {{org:String}} AND namespace IN {_HELD_NS} AND term = '' "
            f"AND (namespace, source_uri) IN ({HELD_DOCUMENTS_SQL}))"
        )
    if kind == "blob":
        erasable = _originals_sql(held=False, mine=" AND user_id = {uid:String}" if user else "")
        return (
            f"(namespace IN {_HELD_NS} AND ((namespace, toString(sha256)) IN "
            f"({_originals_sql(held=True)}) OR (namespace, toString(sha256)) NOT IN ({erasable})))"
        )
    return "0"


def held_exclusion(table: str, scope_type: str, held_ns: Sequence[str] | None) -> str:
    """` AND NOT (<the rows a legal hold keeps>)` for a document table of a scope with
    held namespaces (binds `{org}`, `{held_ns}`, `{uid}` for a user's blob rows), else
    ''."""
    from server.erasure.store.mutations import DOC_FILTER_KINDS

    kind = DOC_FILTER_KINDS.get(table)
    if not held_ns or kind is None or kind == "pending" or scope_type == "session":
        return ""
    return f" AND NOT ({held_rows_sql(kind, user=_user(scope_type))})"


async def held_addresses(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    *,
    spellings: Sequence[str] = (),
    ch: _CHClient | None = None,
) -> tuple[list[str], list[tuple[str, str]]]:
    """The held namespaces of the scope and every document their holds cover, those a
    Postgres head holds before its row is published too: what a census leaves out."""
    held_ns = await held_namespaces(org, scope_type, scope, ch=ch)
    if not held_ns:
        return [], []
    rows = await _read(
        f"SELECT namespace, source_uri FROM ({HELD_DOCUMENTS_SQL})",
        {"org": org, "held_ns": held_ns},
        ch=ch,
    )
    pairs = {(str(r["namespace"]), str(r["source_uri"])) for r in rows}
    unpublished = await _unpublished(org, held_ns, spellings if _user(scope_type) else (), ch=ch)
    pairs |= {(ns, uri) for ns, uri, *_ in unpublished}
    return held_ns, sorted(pairs)


async def held_scope(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    *,
    user_id: str = "",
    spellings: Sequence[str] = (),
    held_ns: Sequence[str] | None = None,
    ch: _CHClient | None = None,
) -> HeldScope:
    """The held documents of the scope with a row in it, their keys, chunk versions and
    originals, and the originals of the held namespaces only erasable documents name: a
    tiny read when nothing is held, four bounded ones when something is. `held_ns`: the
    scope's held namespaces, when the caller already read them."""
    if held_ns is None:
        held_ns = await held_namespaces(org, scope_type, scope, ch=ch)
    if not held_ns:
        return HeldScope(namespaces=())
    user = _user(scope_type)
    params = _params(org, scope_type, held_ns, spellings)
    mine = _in_user_scope(user)
    docs = await _read(
        "SELECT namespace, source_uri, cityHash64(namespace, source_uri) AS k, "
        "arrayFirst(x -> startsWith(x, 'source:'), argMax(tags, version)) AS stag "
        f"FROM loom.documents WHERE org = {{org:String}} AND namespace IN {_HELD_NS} "
        f"AND (namespace, source_uri) IN ({HELD_DOCUMENTS_SQL}){mine} "
        "GROUP BY namespace, source_uri",
        params,
        ch=ch,
    )
    versions = await _read(
        "SELECT DISTINCT version_id FROM loom.chunk_terms "
        f"WHERE org = {{org:String}} AND namespace IN {_HELD_NS} AND term = '' "
        f"AND (namespace, source_uri) IN ({HELD_DOCUMENTS_SQL}){mine}",
        params,
        ch=ch,
    )
    blobs = await _read(_originals_sql(held=True), params, ch=ch)
    erasable = await _read(
        _originals_sql(held=False, mine=" AND user_id = {uid:String}" if user else ""),
        {**params, "uid": user_id},
        ch=ch,
    )
    found = [
        (str(r["namespace"]), str(r["source_uri"]), str(r["stag"]).removeprefix("source:"))
        for r in docs
    ]
    keys = [int(r["k"]) for r in docs]
    version_ids = [int(r["version_id"]) for r in versions]
    kept = {(str(r["namespace"]), str(r["sha"])) for r in blobs}
    unpublished = await _unpublished(org, held_ns, spellings if user else (), ch=ch)
    if unpublished:
        known = {(ns, uri) for ns, uri, _ in found}
        fresh = [u for u in unpublished if (u[0], u[1]) not in known]
        found += [(ns, uri, name) for ns, uri, name, _, _ in fresh]
        kept |= {(ns, sha) for ns, _, _, b, a in unpublished for sha in (b, a) if sha}
        pairs = [(ns, uri) for ns, uri, *_ in fresh]
        if pairs:
            extra = await _read(
                "SELECT DISTINCT version_id FROM loom.chunk_terms WHERE org = {org:String} "
                "AND term = '' AND (namespace, source_uri) IN "
                "{pairs:Array(Tuple(String, String))}",
                {"org": org, "pairs": pairs},
                ch=ch,
                sliced="pairs",
            )
            version_ids += [int(r["version_id"]) for r in extra]
            keys += await _keys_of(org, pairs, ch=ch)
    return HeldScope(
        namespaces=tuple(held_ns),
        docs=tuple(found),
        doc_keys=tuple(sorted(set(keys))),
        version_ids=tuple(sorted(set(version_ids))),
        blobs=tuple(sorted(kept)),
        erasable_blobs=tuple(
            sorted({(str(r["namespace"]), str(r["sha"])) for r in erasable} - kept)
        ),
    )


async def _keys_of(
    org: str, pairs: Sequence[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[int]:
    """`cityHash64(namespace, source_uri)` of each address, as ClickHouse computes it."""
    rows = await _read(
        "SELECT cityHash64(p.1, p.2) AS k FROM "
        "(SELECT arrayJoin({pairs:Array(Tuple(String, String))}) AS p)",
        {"pairs": list(pairs)},
        ch=ch,
        sliced="pairs",
    )
    return [int(r["k"]) for r in rows]


def exclusion(held: HeldScope) -> DocFilter | None:
    """The `exclude` filter of the held documents, None past one filter's parameters."""
    return held.exclusion(chunks)


async def released_have_vectors(
    org: str, namespace: str, uris: Sequence[str], *, ch: _CHClient | None = None
) -> bool:
    """Whether a vector copy of any of `uris` is stored: whether their release needs an
    index rebuild."""
    if not uris:
        return False
    rows = await _read(
        "SELECT 1 FROM loom.chunk_vectors WHERE org = {org:String} AND namespace = {ns:String} "
        "AND source_uri IN {uris:Array(String)} LIMIT 1",
        {"org": org, "ns": namespace, "uris": list(uris)},
        ch=ch,
        sliced="uris",
    )
    return bool(rows)


@dataclass(frozen=True, slots=True)
class ReleaseKeys:
    """What a release runner's steps delete for its documents, read before the first."""

    filter: DocFilter
    versions: Mapping[int, str] = field(default_factory=dict)  # version_id -> source_uri
    # (namespace, sha) -> the documents whose heads name the original
    originals: Mapping[tuple[str, str], tuple[str, ...]] = field(default_factory=dict)


async def _filter_of(
    org: str,
    docs: Sequence[tuple[str, str]],
    *,
    user_id: str,
    ch: _CHClient | None,
) -> tuple[DocFilter | None, dict[int, str], dict[tuple[str, str], tuple[str, ...]]]:
    """The include filter of `docs` (one namespace or several), their chunk-row versions
    and the originals only they name; a None filter when a list overflows."""
    if not docs:
        empty = include(chunks, (), (), (), ())
        assert empty is not None
        return empty, {}, {}
    keys = await _keys_of(org, docs, ch=ch)
    mine = " AND user_id = {uid:String}" if user_id else ""
    pairs = list(docs)
    vrows = await _read(
        "SELECT DISTINCT namespace, source_uri, version_id FROM loom.chunk_terms "
        "WHERE org = {org:String} AND term = '' "
        "AND (namespace, source_uri) IN {pairs:Array(Tuple(String, String))}" + mine,
        {"org": org, "pairs": pairs, "uid": user_id},
        ch=ch,
        sliced="pairs",
    )
    versions = {int(r["version_id"]): str(r["source_uri"]) for r in vrows}
    orows = await _read(
        "SELECT namespace, source_uri, sha FROM (SELECT namespace, source_uri, "
        "arrayJoin([blob_path, artifact_sha256]) AS sha FROM loom.documents FINAL "
        "WHERE org = {org:String} "
        "AND (namespace, source_uri) IN {pairs:Array(Tuple(String, String))}) WHERE sha != ''",
        {"org": org, "pairs": pairs},
        ch=ch,
        sliced="pairs",
    )
    originals: dict[tuple[str, str], set[str]] = {}
    for r in orows:
        originals.setdefault((str(r["namespace"]), str(r["sha"])), set()).add(str(r["source_uri"]))
    shared: set[tuple[str, str]] = set()
    if originals:
        # Bytes another head of the namespace still names stay: held, or written since.
        # Only the hashes are bound, a slice at a time: the page's own heads are told
        # apart here, as a bound list of a page's addresses outgrows one form field.
        srows = await _read(
            "SELECT DISTINCT namespace, source_uri, sha FROM (SELECT namespace, source_uri, "
            "arrayJoin([blob_path, artifact_sha256]) AS sha FROM loom.documents FINAL "
            f"WHERE org = {{org:String}} AND namespace IN {_HELD_NS}) "
            "WHERE sha IN {shas:Array(String)}",
            {
                "org": org,
                "held_ns": sorted({ns for ns, _ in originals}),
                "shas": sorted({sha for _, sha in originals}),
            },
            ch=ch,
            sliced="shas",
        )
        page = set(pairs)
        shared = {
            (str(r["namespace"]), str(r["sha"]))
            for r in srows
            if (str(r["namespace"]), str(r["source_uri"])) not in page
        }
    owned = {k: tuple(sorted(v)) for k, v in originals.items() if k not in shared}
    f = include(chunks, pairs, keys, list(versions), list(owned))
    return f, versions, owned


async def erasable_pages(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    held: HeldScope,
    *,
    user_id: str = "",
    spellings: Sequence[str] = (),
    ch: _CHClient | None = None,
) -> AsyncIterator[DocFilter]:
    """The unheld documents of the held namespaces, a page at a time, each as an include
    filter: what the `outside` run of a step left. Every ADDRESS_TABLES table is read, so
    an address whose only rows left are anchors, marks, turn maps or chunk rows is in a
    page. A page whose lists overflow one filter is halved."""
    user = _user(scope_type)
    params = _params(org, scope_type, held.namespaces, spellings)
    page = ERASABLE_PAGE
    after = ("", "")
    while True:
        rows = await _read(
            f"SELECT namespace, source_uri FROM ({scope_addresses_sql(user=user, after=True)}) "
            f"WHERE (namespace, source_uri) NOT IN ({HELD_DOCUMENTS_SQL}) "
            "ORDER BY namespace, source_uri LIMIT {page:UInt32}",
            {**params, "a_ns": after[0], "a_uri": after[1], "page": page},
            ch=ch,
        )
        docs = [(str(r["namespace"]), str(r["source_uri"])) for r in rows]
        if not docs:
            return
        f, _, _ = await _filter_of(org, docs, user_id=user_id if user else "", ch=ch)
        if f is None:
            if page == 1:
                raise FilterOverflow("one document's keys overflow a filter")
            page = max(1, page // 2)
            continue
        yield f
        if len(docs) < page:
            return
        after = docs[-1]
        page = ERASABLE_PAGE


async def release_keys(
    org: str,
    namespace: str,
    docs: Sequence[str],
    *,
    user_id: str = "",
    ch: _CHClient | None = None,
) -> ReleaseKeys:
    """The include filter of the released documents `docs` of `namespace`, their chunk
    versions (the user's own for a user runner: what its chunk-term step reaches) and the
    originals only they name. A document held again since the leg read its row is left
    out, so the residue names it and its row waits. FilterOverflow past one filter: the
    caller halves `docs`."""
    held = await _read(
        f"SELECT source_uri FROM ({HELD_DOCUMENTS_SQL}) WHERE source_uri IN {{uris:Array(String)}}",
        {"org": org, "held_ns": [namespace], "uris": list(docs)},
        ch=ch,
        sliced="uris",
    )
    still = {str(r["source_uri"]) for r in held}
    free = [(namespace, u) for u in dict.fromkeys(docs) if u not in still]
    f, versions, originals = await _filter_of(org, free, user_id=user_id, ch=ch)
    if f is None:
        raise FilterOverflow(f"{len(docs)} documents overflow one filter")
    return ReleaseKeys(filter=f, versions=versions, originals=originals)
