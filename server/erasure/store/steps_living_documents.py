"""Erasure statements of the tables Loom derives from a document's text: its parse
record (`loom.document_parses`), its anchors (`loom.document_anchors`), its stale
section marks (`loom.document_open_marks`, `loom.document_marks`,
`loom.document_mark_events`) and the documents it was built from (`loom.document_links`
and its reverse index, `loom.document_link_targets`). Each holds document text (section
paths, declarations, addresses) and the identity of the writer. And agents' held edits
(`loom.document_drafts`): a draft the user wrote, decided or authorized goes whole, every
version at once. A document someone else wrote keeps its rows, with ERASED in place of
the user where it names them as the person who published its revision from a draft,
protected it or chose the hidden passages its readers are served.

An edge declared outside the scope that names a document inside it is scrubbed first: a
new version names nothing (no address, key, owner or hash), so the page keeps its edge
and the links leg finds it gone. Every version that still names an erased document or
was declared by one goes. The pages whose edges were scrubbed are returned, for the
caller to have them observed.

A namespace's rows go with it. A user's rows go by whole key: every version of a row
shares its key, so deleting only the versions the user wrote would let FINAL serve an
older version again, and a mark another writer closed would read open. So does an edge
whose newest version still names the user's document once the scrub ran (an ended one,
which the scrub leaves): deleting only its versions naming the user would let an older
live one, written while another writer owned the document, serve again. The episodes of a
deleted open mark go with it. The documents a user's rows belonged to are returned, for
the caller to have them parsed again. A repair after a completed erasure (`before`)
deletes only the versions written before its census, of every writer, so FINAL serves a
key's version written since and never an older one. Both steps rewrite the anchor
worker's cursors that name an erased document. A namespace's anchor rules
(`loom.document_rules`) go with it; a user's name is blanked where a rules row or a
repository's documents options record them as a setter, by a repair only in the rows
written before its census.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Collection, Sequence
from datetime import datetime
from typing import Any

from server.code.domain.index import repo_documents
from server.core.ch import sequential_reads
from server.core.ch_params import chunks
from server.core.datetimes import naive_utc_now
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.erasure.domain.scopes import ERASED
from server.erasure.store import steps_held
from server.erasure.store.census import _count_deadline
from server.erasure.store.mutations import (
    count_then_mutate,
    current_doc_filter,
    delete_scoped,
    doc_filter_sql,
    ns_list_predicate,
    run_lightweight_delete,
)
from server.erasure.store.predicates import (
    DRAFT_PERSON,
    NS_EQ,
    NS_IN,
    PERSON_COLUMNS,
    label_actors,
    names_user,
)
from server.erasure.store.steps_principals import NEW_VERSION, rewrite_live_rows
from server.knowledge.domain.anchor_check import CURSOR_NS, LINKS_CURSOR

PARSES, ANCHORS = "loom.document_parses", "loom.document_anchors"
OPEN_MARKS, MARKS, MARK_EVENTS = (
    "loom.document_open_marks",
    "loom.document_marks",
    "loom.document_mark_events",
)
LIVING_TABLES = (PARSES, ANCHORS, OPEN_MARKS, MARKS, MARK_EVENTS)
LINKS, LINK_TARGETS = "loom.document_links", "loom.document_link_targets"
LINK_TABLES = (LINKS, LINK_TARGETS)
# a namespace's anchor rules: configuration with its setters' names, no document text
RULES = "loom.document_rules"
# agents' held edits of documents, keyed by draft; every version holds the whole text
DRAFTS = "loom.document_drafts"
# the documents, whose `PERSON_COLUMNS` a user erasure blanks
DOCUMENTS = "loom.documents"
# each keyed table's ORDER BY after `org`; the events are rows of their own, not versions
SORT_KEYS: dict[str, tuple[str, ...]] = {
    PARSES: ("namespace", "source_uri"),
    ANCHORS: (
        "code_namespace",
        "path",
        "qualified_name",
        "namespace",
        "source_uri",
        "anchor_key",
    ),
    OPEN_MARKS: ("namespace", "source_uri", "section_key", "cause"),
    MARKS: ("namespace", "source_uri", "cause", "mark_id"),
    LINKS: ("namespace", "source_uri", "kind", "edge_id"),
    LINK_TARGETS: (
        "target_namespace",
        "target_key",
        "kind",
        "namespace",
        "source_uri",
        "edge_id",
    ),
}
_INDEX_STATE = "loom.code_index_state"
# merged into a repository's documents options: their setter's name and client blank
_SETTER_UNSET = json.dumps({"auto_anchors_set_by": "", "auto_anchors_channel": ""})
# an edge's key, typed: `kind` is an enum and `edge_id` a UUID
_EDGE_KEY = "Tuple(String, String, Enum8('derived_from' = 1, 'replaces' = 2), UUID)"
_EDGE_KEY_IN = f"(namespace, source_uri, kind, edge_id) IN {{keys:Array({_EDGE_KEY})}}"
# a link table's rows in a namespace's scope: the edges its documents declare and every
# version naming one of them
_LINKS_NS = "(namespace = {ns:String} OR target_namespace = {ns:String})"
_TARGET_NS_IN = "target_namespace IN {ns:Array(String)}"
_TARGET_USER = "lowerUTF8(target_user_id) IN {uids:Array(String)}"
# what a scrubbed edge names: nothing; its state stays for the links leg to read
_SCRUBBED = (
    "'' AS target_namespace, '' AS target_uri, toUInt64(0) AS target_key,"
    " '' AS target_user_id, '' AS target_sha256, 'process:erasure' AS actor,"
    f" now64(3) AS checked_at, {NEW_VERSION} AS version"
)
_COUNTED = (*LIVING_TABLES, *LINK_TABLES)  # what a repair after a completed erasure counts
_PURGED = (PARSES, ANCHORS, OPEN_MARKS, *LINK_TABLES)  # the tables the tombstone purge pages
# `uids`: the user's spellings, lower-cased (`folded_spellings`); `user_id` keeps the case
# the token gave it
_USER_IN = "lowerUTF8(user_id) IN {uids:Array(String)}"
_BEFORE = "version < toUnixTimestamp64Nano({cut:DateTime64(3)})"
_EVENT_BEFORE = "at < {cut:DateTime64(3)}"  # an event is a row of its own, with no version


def _before(table: str) -> str:
    """The predicate of `table`'s rows written before `{cut}`."""
    return _EVENT_BEFORE if table == MARK_EVENTS else _BEFORE


async def scrub_link_targets(
    ch: _CHClient,
    org: str,
    targets: str,
    declared: str,
    params: dict[str, Any],
    *,
    before: datetime | None,
) -> set[tuple[str, str]]:
    """S9: each live derived_from edge that names a document in the scope (`targets`, a
    predicate both link tables take) and is not declared in it (`declared`) gets a
    version that names nothing; with `before`, only an edge last written before that
    time. The pages whose edges were scrubbed."""
    cut = f" AND {_BEFORE}" if before is not None else ""
    where = (
        "org = {org:String} AND kind = 'derived_from' AND tombstoned_at IS NULL"
        f" AND {targets} AND NOT ({declared}){cut}"
        " AND (org, namespace, source_uri, kind, edge_id) IN ("
        f"SELECT org, namespace, source_uri, kind, edge_id FROM {LINK_TARGETS}"
        f" WHERE org = {{org:String}} AND {targets})"
    )
    params = {**params, "org": org}
    with sequential_reads():
        pages = await ch.query_all(
            f"SELECT DISTINCT namespace, source_uri FROM {LINKS} FINAL WHERE {where}", params
        )
    if pages:
        await rewrite_live_rows(LINKS, where, _SCRUBBED, params, ch)
    return {(str(r["namespace"]), str(r["source_uri"])) for r in pages}


async def delete_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> tuple[int, set[tuple[str, str]]]:
    """Delete every row of the namespace (or namespaces), or with `before` only the rows
    written before that time: a key written since keeps its newer versions, which FINAL
    still serves. The edges other namespaces' pages hold to its documents are scrubbed
    first. The rows deleted and the pages scrubbed. The anchor worker's cursors naming one
    of its documents are rewritten."""
    ch = ch or _default_client()
    namespaces = [namespace] if isinstance(namespace, str) else list(namespace)
    params: dict[str, Any] = {"ns": namespace}
    if before is not None:
        params["cut"] = before
    f = current_doc_filter()
    # A release runner or an erasable page changes only its documents' rows: the
    # erasure's own run scrubbed the edges into the namespace, and the filter keeps every
    # rule (`doc_filter_sql`).
    released = f is not None and f.mode == "include"
    scrubbed = (
        set()
        if released
        else await scrub_link_targets(
            ch, org, _TARGET_NS_IN, NS_IN, {**params, "ns": namespaces}, before=before
        )
    )
    n = 0
    for table in (*LIVING_TABLES, *LINK_TABLES, RULES):
        scope = _LINKS_NS if table in LINK_TABLES else NS_EQ
        where = scope if before is None else f"{scope} AND {_before(table)}"
        n += await delete_scoped(table, org=org, scope_where=where, params=params, ch=ch)
    if released:
        assert f is not None
        await scrub_anchor_cursors(org, set(), set(f.docs), ch=ch)
    else:
        await scrub_anchor_cursors(org, set(namespaces), set(), ch=ch)
    return n, scrubbed


def _keys_where(table: str) -> str:
    cols = ", ".join(SORT_KEYS[table])
    types = ", ".join("String" for _ in SORT_KEYS[table])
    return f"org = {{org:String}} AND ({cols}) IN {{keys:Array(Tuple({types}))}}"


async def _delete_rows(ch: _CHClient, table: str, where: str, params: dict[str, Any]) -> int:
    row = await ch.query_one(f"SELECT count() AS n FROM {table} WHERE {where}", params)
    n = int((row or {}).get("n") or 0)
    if n:
        await run_lightweight_delete(table, where=where, params=params, ch=ch)
    return n


async def delete_by_user(
    org: str,
    spellings: Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> tuple[int, set[tuple[str, str]]]:
    """Delete every key that holds a row of the user (`spellings`: every spelling of its
    user id, lower-cased), whole, with the episodes of the open marks deleted and the
    user's mark events, and the links to the user's documents (`_delete_user_links`);
    with `before`, only the versions (and events) written before that time. The rows
    deleted and the (namespace, source_uri) of every document whose rows went or whose
    edges were scrubbed. The anchor worker's cursors naming a document whose rows went
    are rewritten, and the rules and repository options that name the user as a setter
    (with `before`, those written before that time)."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "uids": list(spellings)}
    keyed: dict[str, Any] = {"org": org}
    if before is not None:
        params["cut"] = keyed["cut"] = before

    # A held document's keys are never read, so its rows stay and it is not `touched`.
    kept, kept_params = doc_filter_sql(PARSES)
    params |= kept_params
    keyed |= kept_params

    def cut(table: str) -> str:
        return (f" AND {_before(table)}" if before is not None else "") + kept

    user = f"org = {{org:String}} AND {_USER_IN}"
    n = 0
    touched: set[tuple[str, str]] = set()
    for table in (PARSES, ANCHORS):
        keys = await _user_keys(ch, table, user + cut(table), params)
        n += await _delete_all(ch, table, keys, cut(table), keyed)
        touched |= {_document(table, k) for k in keys}
    open_keys = await _user_keys(ch, OPEN_MARKS, user + cut(OPEN_MARKS), params)
    episodes = set(await _user_keys(ch, MARKS, user + cut(MARKS), params))
    episodes |= set(await _episodes_of(ch, open_keys, cut(OPEN_MARKS), keyed))
    n += await _delete_all(ch, OPEN_MARKS, open_keys, cut(OPEN_MARKS), keyed)
    n += await _delete_all(ch, MARKS, sorted(episodes), cut(MARKS), keyed)
    n += await _delete_rows(ch, MARK_EVENTS, user + cut(MARK_EVENTS), params)
    touched |= {_document(OPEN_MARKS, k) for k in open_keys}
    touched |= {_document(MARKS, k) for k in episodes}
    links, declared, scrubbed, targets = await _delete_user_links(
        ch, org, params, keyed, before, kept=kept
    )
    n += links
    touched |= declared
    await scrub_anchor_cursors(org, set(), touched, targets=targets, ch=ch)
    f = current_doc_filter()
    # A release runner or an erasable page rewrites no setter: the erasure's own run
    # scrubbed the names it found, and a later setter row is not the erasure's.
    if f is None or f.mode != "include":
        await scrub_rules(org, spellings, before=before, ch=ch)
        await scrub_repository_setters(org, spellings, before=before, ch=ch)
    return n, touched | scrubbed


async def _delete_user_links(
    ch: _CHClient,
    org: str,
    params: dict[str, Any],
    keyed: dict[str, Any],
    before: datetime | None,
    *,
    kept: str = "",
) -> tuple[int, set[tuple[str, str]], set[tuple[str, str]], set[tuple[str, int]]]:
    """The user's rows of both link tables: the edges other writers' pages hold to the
    user's documents are scrubbed, then every edge the user wrote a version of, or whose
    newest version still names one of the user's documents, goes whole (so no older
    version serves again), and every version still naming one of the user's documents
    goes. The rows deleted, the pages whose edges went, the pages scrubbed and the user's
    documents' target keys (a hash of their address, which a purge cursor may hold).
    `kept` (the legal-hold filter's fragment) keeps a held page's own edges; a release
    runner scrubs no other page's edge, which the erasure's own run did."""
    f = current_doc_filter()
    scrubbed = (
        set()
        if f is not None and f.mode == "include"
        else await scrub_link_targets(ch, org, _TARGET_USER, _USER_IN, params, before=before)
    )
    cut = f" AND {_BEFORE}" if before is not None else ""
    with sequential_reads():
        named = await query_all_sliced(
            ch,
            f"SELECT DISTINCT target_namespace, target_key FROM {LINK_TARGETS}"
            f" WHERE org = {{org:String}} AND {_TARGET_USER}{cut}",
            params,
            "uids",
        )
    targets = {(str(r["target_namespace"]), int(r["target_key"])) for r in named}
    wrote = await _user_keys(ch, LINKS, f"org = {{org:String}} AND {_USER_IN}{cut}{kept}", params)
    still = f"org = {{org:String}} AND {_TARGET_USER}{cut}{kept}"
    keys = sorted({*wrote, *await _user_keys(ch, LINKS, still, params, final=True)})
    n = 0
    where = f"org = {{org:String}} AND {_EDGE_KEY_IN}{cut}{kept}"
    for table in LINK_TABLES:
        for part in chunks(keys):
            n += await _delete_rows(ch, table, where, keyed | {"keys": part})
        n += await _delete_rows(
            ch, table, f"org = {{org:String}} AND {_TARGET_USER}{cut}{kept}", params
        )
    return n, {_document(LINKS, k) for k in keys}, scrubbed, targets


def _written_before(before: datetime | None, params: dict[str, Any]) -> str:
    """The term of a row written before `before`, its time put in `params`; '' for none."""
    if before is None:
        return ""
    params["cut"] = before
    return f" AND {_BEFORE}"


async def scrub_rules(
    org: str,
    spellings: Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Rewrite the document rules rows that name the user, as the last setter's identity,
    as the setter of a switch, of Agent drafts or of a protected prefix, with those names
    blank (the prefix stays protected, the policy as set); with `before`, only rows
    written before that time. The rows rewritten. A setter is stored case-folded
    (`server.knowledge.app.document_rules.review_setter`), as `label_actors` spells the
    user's principals."""
    params: dict[str, Any] = {
        "org": org,
        "uids": list(spellings),
        "actors": label_actors(spellings),
    }
    user = _USER_IN
    set_by = "auto_anchors_set_by IN {actors:Array(String)}"
    review_by = "review_set_by IN {actors:Array(String)}"
    updated_by = "updated_by IN {actors:Array(String)}"
    prefix_by = "arrayExists(p -> has({actors:Array(String)}, p.set_by), protected_prefixes)"
    names = f"{user} OR {set_by} OR {review_by} OR {updated_by} OR {prefix_by}"
    cut = _written_before(before, params)
    return await rewrite_live_rows(
        RULES,
        f"org = {{org:String}} AND ({names}){cut}",
        f"if({user}, '-', agent) AS agent, if({user}, '-', user_id) AS user_id,"
        f" if({user}, '-', session_id) AS session_id,"
        f" if({set_by}, '', auto_anchors_set_by) AS auto_anchors_set_by,"
        f" if({set_by}, '', auto_anchors_channel) AS auto_anchors_channel,"
        f" if({review_by}, '', review_set_by) AS review_set_by,"
        f" if({review_by}, '', review_channel) AS review_channel,"
        f" if({updated_by}, '', updated_by) AS updated_by,"
        " arrayMap(p -> (p.prefix, if(has({actors:Array(String)}, p.set_by), '', p.set_by),"
        f" p.set_at), protected_prefixes) AS protected_prefixes, {NEW_VERSION} AS version",
        params,
        ch or _default_client(),
    )


async def scrub_repository_setters(
    org: str,
    spellings: Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Rewrite the documents options of the org's repositories (`repo_documents` rows in
    `loom.code_index_state`) whose automatic-anchor switches the user set last, with the
    setter's name (case-folded, as for `scrub_rules`) and client blank and the rest of
    the options kept (`repo_documents.parse` reads any key order); with `before`, only
    rows written before that time. The rows rewritten; a row that still names the user
    afterwards fails the step, as for `scrub_rules`."""
    params: dict[str, Any] = {
        "org": org,
        "key": repo_documents.STATE_KEY,
        "actors": label_actors(spellings),
        "unset": _SETTER_UNSET,
    }
    cut = _written_before(before, params)
    return await rewrite_live_rows(
        _INDEX_STATE,
        "org = {org:String} AND state_key = {key:String}"
        f" AND JSONExtractString(detail, 'auto_anchors_set_by') IN {{actors:Array(String)}}{cut}",
        f"jsonMergePatch(detail, {{unset:String}}) AS detail, {NEW_VERSION} AS version",
        params,
        ch or _default_client(),
    )


async def delete_drafts_by_namespace(
    org: str,
    namespace: str | Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Delete every draft of the namespace (or namespaces), or with `before` only the
    versions written before that time. The rows deleted."""
    params: dict[str, Any] = {"ns": namespace}
    where = NS_EQ
    if before is not None:
        params["cut"], where = before, f"{NS_EQ} AND {_BEFORE}"
    return await delete_scoped(DRAFTS, org=org, scope_where=where, params=params, ch=ch)


async def delete_drafts_by_user(
    org: str,
    spellings: Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Delete every version of each draft the user wrote, decided or authorized
    (`DRAFT_PERSON`; `spellings` lower-cased), as many drafts a statement as one
    parameter binds, so FINAL serves no older version; with `before`, only the versions
    written before that time of the drafts one of those names the user. The rows
    deleted."""
    ch = ch or _default_client()
    # A held document's drafts are never read, so their ids are never bound.
    kept, kept_params = doc_filter_sql(DRAFTS)
    cut = (f" AND {_BEFORE}" if before is not None else "") + kept
    params: dict[str, Any] = {"org": org, "spellings": list(spellings), **kept_params}
    keyed: dict[str, Any] = {"org": org, **kept_params}
    if before is not None:
        params["cut"] = keyed["cut"] = before
    with sequential_reads():
        found = await query_all_sliced(
            ch,
            f"SELECT DISTINCT draft_id FROM {DRAFTS}"
            f" WHERE org = {{org:String}} AND {DRAFT_PERSON}{cut}",
            params,
            "spellings",
        )
    ids = sorted({str(r["draft_id"]) for r in found})
    n = 0
    for part in chunks(ids):
        where = f"org = {{org:String}} AND draft_id IN {{ids:Array(UUID)}}{cut}"
        n += await _delete_rows(ch, DRAFTS, where, keyed | {"ids": part})
    return n


async def count_drafts_before(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    *,
    spellings: Sequence[str],
    verified_at: datetime,
    ch: _CHClient | None = None,
) -> int:
    """The draft versions in a completed erasure's scope written before its census
    (`verified_at`): a namespace's, or those naming the user under any of `spellings`."""
    if scope_type == "namespace":
        where = ns_list_predicate(NS_EQ) if not isinstance(scope, str) else NS_EQ
        params: dict[str, Any] = {"ns": scope if isinstance(scope, str) else list(scope)}
    else:
        where, params = DRAFT_PERSON, {"spellings": list(spellings)}
    params |= {"org": org, "cut": verified_at}
    # The drafts a legal hold keeps are not the erasure's to have deleted.
    await steps_held.bind_held(params, org, scope_type, scope, ch=ch)
    with _count_deadline(scope_type), sequential_reads():
        row = await (ch or _default_client()).query_one(
            f"SELECT count() AS n FROM {DRAFTS}"
            f" WHERE org = {{org:String}} AND {where} AND {_BEFORE}"
            + steps_held.held_exclusion(DRAFTS, scope_type, params.get("held_ns")),
            params,
        )
    return int((row or {}).get("n") or 0)


def _people(before: datetime | None) -> dict[str, str]:
    """The predicate of a document version naming the user in each of `PERSON_COLUMNS`;
    with a cut (`{cut}`), one set before it. Every later version carries them, a
    revision's publisher with the time of its text write (`ingested_at`)."""
    if before is None:
        return {column: names_user(column) for column in PERSON_COLUMNS}
    return {
        column: f"({names_user(column)} AND {set_at} < {{cut:DateTime64(3)}})"
        for column, set_at in PERSON_COLUMNS.items()
    }


async def scrub_document_people(
    org: str,
    spellings: Sequence[str],
    *,
    before: datetime | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Stand ERASED in for the user on every version of each document, of any writer,
    that names them (`spellings`, lower-cased) in one of `PERSON_COLUMNS`; with `before`,
    only for a name set before that time (`_people`). The document stays protected, its
    revision still reads as published from a draft and its reviewed passages stay
    served. The rows rewritten."""
    params: dict[str, Any] = {"org": org, "spellings": list(spellings)}
    if before is not None:
        params["cut"] = before
    named = _people(before)
    where = f"org = {{org:String}} AND ({' OR '.join(named.values())})"
    erased = ", ".join(f"{c} = if({p}, '{ERASED}', {c})" for c, p in named.items())
    return await count_then_mutate(
        DOCUMENTS,
        count_where=where,
        mutation=f"UPDATE {erased}",
        mutation_where=where,
        params=params,
        final=False,  # every version, so FINAL serves no older one that names the user
        ch=ch,
    )


async def count_document_people_before(
    org: str, spellings: Sequence[str], *, verified_at: datetime, ch: _CHClient | None = None
) -> int:
    """The document versions that name the user in one of `PERSON_COLUMNS` set before a
    completed user erasure's census (`verified_at`), but those a legal hold keeps."""
    params: dict[str, Any] = {"org": org, "spellings": list(spellings), "cut": verified_at}
    # A user's held namespaces are every held namespace of the org: no scope value is read.
    await steps_held.bind_held(params, org, "user_id", "", ch=ch)
    with _count_deadline("user"), sequential_reads():
        row = await (ch or _default_client()).query_one(
            f"SELECT count() AS n FROM {DOCUMENTS}"
            f" WHERE org = {{org:String}} AND ({' OR '.join(_people(verified_at).values())})"
            + steps_held.held_exclusion(DOCUMENTS, "user_id", params.get("held_ns")),
            params,
        )
    return int((row or {}).get("n") or 0)


def _document(table: str, key: tuple[str, ...]) -> tuple[str, str]:
    cols = SORT_KEYS[table]
    return key[cols.index("namespace")], key[cols.index("source_uri")]


async def _user_keys(
    ch: _CHClient, table: str, where: str, params: dict[str, Any], *, final: bool = False
) -> list[tuple[str, ...]]:
    """The keys of `table` with a version matching `where`; with `final`, whose newest
    version matches it."""
    cols = SORT_KEYS[table]
    source = f"{table} FINAL" if final else table
    with sequential_reads():
        found = await query_all_sliced(
            ch, f"SELECT DISTINCT {', '.join(cols)} FROM {source} WHERE {where}", params, "uids"
        )
    return [tuple(str(r[c]) for c in cols) for r in found]


async def _episodes_of(
    ch: _CHClient, open_keys: Sequence[tuple[str, ...]], bound: str, keyed: dict[str, Any]
) -> list[tuple[str, ...]]:
    """The episode keys every version of these open marks names (written before the cut
    in `bound`, when there is one), the keys bound a slice at a time."""
    with sequential_reads():
        found = await query_all_sliced(
            ch,
            f"SELECT DISTINCT namespace, source_uri, cause, mark_id FROM {OPEN_MARKS}"
            f" WHERE {_keys_where(OPEN_MARKS)}{bound}",
            keyed | {"keys": list(open_keys)},
            "keys",
        )
    return [tuple(str(r[c]) for c in SORT_KEYS[MARKS]) for r in found]


async def _delete_all(
    ch: _CHClient,
    table: str,
    keys: Sequence[tuple[str, ...]],
    bound: str,
    keyed: dict[str, Any],
) -> int:
    """Delete the rows of `keys` (those before the cut in `bound`, when there is one), as
    many keys a statement as one form field carries."""
    n = 0
    where = _keys_where(table) + bound
    for part in chunks(keys):
        n += await _delete_rows(ch, table, where, keyed | {"keys": part})
    return n


async def scrub_anchor_cursors(
    org: str,
    namespaces: set[str],
    documents: set[tuple[str, str]],
    *,
    targets: Collection[tuple[str, int]] = (),
    ch: _CHClient | None = None,
) -> None:
    """Rewrite the anchor worker's cursors of `org` that name a document of `namespaces`
    or one of `documents`, or a target key of `targets` ((namespace, key), the hash of an
    erased document's address), and delete every older version of them: one not yet
    merged away may name it while the current one does not. A focus item left with no
    document, and a tombstone purge cursor that names one, go whole; the links leg's
    cursor starts the org over."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT state_key, state_value, version FROM {_INDEX_STATE} FINAL"
        " WHERE org = '' AND namespace = {ns:String} AND state_value != ''"
        " AND (state_key = {rec:String} OR startsWith(state_key, {seen:String})"
        " OR startsWith(state_key, {retry:String}) OR startsWith(state_key, {focus:String})"
        " OR state_key IN {purge:Array(String)} OR (state_key = {links:String}"
        " AND JSONExtractString(state_value, 'org') = {org:String}))",
        {
            "ns": CURSOR_NS,
            "rec": f"reconcile/{org}",
            "seen": f"seen/{org}/",
            "retry": f"retry/{org}/",
            "focus": f"focus/{org}/",
            "purge": [f"purge/{table}/{org}" for table in _PURGED],
            "links": LINKS_CURSOR,
            "org": org,
        },
    )

    def erased(ns: str, uri: str) -> bool:
        return ns in namespaces or (ns, uri) in documents

    for r in rows:
        key, version = str(r["state_key"]), int(r["version"])
        value = _cursor_scrubbed(key, json.loads(str(r["state_value"])), erased, targets)
        if value is None:
            continue
        version += 1  # past the current one; a cursor scrubbed to '' goes whole
        if value:
            await ch.insert(
                _INDEX_STATE,
                [
                    {
                        "org": "",
                        "namespace": CURSOR_NS,
                        "state_key": key,
                        "state_value": value,
                        "updated_at": naive_utc_now(),
                        "version": version,
                    }
                ],
            )
        await ch.execute(
            f"DELETE FROM {_INDEX_STATE} WHERE org = '' AND namespace = {{ns:String}}"
            " AND state_key = {key:String} AND version < {v:UInt64}"
            " SETTINGS lightweight_deletes_sync = 2",
            params={"ns": CURSOR_NS, "key": key, "v": version},
        )


def _cursor_scrubbed(
    key: str,
    data: Any,
    erased: Callable[[str, str], bool],
    targets: Collection[tuple[str, int]] = (),
) -> str | None:
    """The cursor's value without the erased documents (and target keys of `targets`),
    '' for a focus item left empty, the focus item of an erased namespace or a purge
    cursor that names one, None when it names none of them."""
    if not isinstance(data, dict):
        return None
    if key.startswith("focus/") and erased(str(data.get("namespace") or ""), ""):
        return ""
    if key.startswith("purge/"):
        named = SORT_KEYS[key.split("/", 2)[1]]
        at = data.get("after")
        if not isinstance(at, list) or len(at) != len(named):
            return None
        doc = (at[named.index("namespace")], at[named.index("source_uri")])
        if "target_key" not in named:
            return "" if erased(*doc) else None
        target = (at[named.index("target_namespace")], at[named.index("target_key")])
        return "" if erased(*doc) or erased(target[0], "") or target in targets else None
    if key.startswith(("retry/", "focus/")) and isinstance(data.get("docs"), list):
        kept = [d for d in data["docs"] if not erased(d[0], d[1])]
        if len(kept) == len(data["docs"]):
            return None
        if key.startswith("focus/") and not kept:
            return ""
        return json.dumps({**data, "docs": kept})
    after = data.get("after")
    if not isinstance(after, list):
        return None
    if key.startswith("seen/") and len(after) == 5 and erased(after[2], after[3]):
        return json.dumps({**data, "after": [after[0], after[1], after[2], "", ""]})
    if key.startswith(("reconcile/", "focus/")) and len(after) == 2 and erased(*after):
        return json.dumps({**data, "after": [after[0], ""]})
    if key == LINKS_CURSOR and len(after) == 4 and erased(after[0], after[1]):
        return json.dumps({**data, "after": None})  # an edge id has no empty value
    return None


async def count_before(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    *,
    spellings: Sequence[str],
    verified_at: datetime,
    ch: _CHClient | None = None,
) -> int:
    """The rows in a completed erasure's scope written before its census
    (`verified_at`): a namespace's, or a user's under any of `spellings`."""
    if scope_type == "namespace":
        scopes = {t: _LINKS_NS if t in LINK_TABLES else NS_EQ for t in _COUNTED}
        if not isinstance(scope, str):
            scopes = {t: ns_list_predicate(w) for t, w in scopes.items()}
        params: dict[str, Any] = {"ns": scope if isinstance(scope, str) else list(scope)}
    else:
        links_user = f"({_USER_IN} OR {_TARGET_USER})"
        scopes = {t: links_user if t in LINK_TABLES else _USER_IN for t in _COUNTED}
        params = {"uids": list(spellings)}
    params |= {"org": org, "cut": verified_at}
    # The rows a legal hold keeps are not the erasure's to have deleted.
    await steps_held.bind_held(params, org, scope_type, scope, ch=ch)
    n = 0
    with _count_deadline(scope_type):
        for table, where in scopes.items():
            row = await (ch or _default_client()).query_one(
                f"SELECT count() AS n FROM {table}"
                f" WHERE org = {{org:String}} AND {where} AND {_before(table)}"
                + steps_held.held_exclusion(table, scope_type, params.get("held_ns")),
                params,
            )
            n += int((row or {}).get("n") or 0)
    return n
