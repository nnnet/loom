"""knowledge.get and knowledge.search at a past record time, and knowledge.get of one
revision.

Documents have one clock, the record time. `loom.chunks` keeps the chunks of every
published ingestion and `loom.chunk_supersessions` when each was retired, so the
passages a namespace served at a record time are read with `live_chunk_at_sql`. A
document unchanged since the time asked answers its current row (`exact`); one written
since answers the passages of then with today's title, description, tags and metadata
(`identified`): the full text of an earlier ingestion is not stored.

What such a read never returns: a chunk an erasure stamped, a document an unfinished
erasure may cover (the ledger fence), a document a restore's record says was deleted at
the time asked, a mirrored or companion copy, a copy of an assigned source nobody
verified within the bound (`copy_freshness`: it is withheld now, whatever it served
then), or the original file. It stores, caches and credits nothing but the receipt a
present-time read leaves. Access is the caller's access now.
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

from server.core import pg
from server.core.ch import query_tag, sequential_reads
from server.core.datetimes import as_aware_utc, utc_now
from server.core.errors import AsOfAmbiguousError, PastTimeUnsupportedError, ValidationError
from server.core.past_time import (
    KIND_LEVELS,
    Coverage,
    Gap,
    GapReason,
    Instants,
    KindCoverage,
    Level,
    bound_time,
    build_coverage,
    record_bound_ns,
    resolve_instants,
    settled_at,
)
from server.core.repo_base import _default_client
from server.embedding import get_embedder
from server.embedding.bound import bounded_embed
from server.erasure.app import ledger_reads
from server.erasure.domain.scopes import may_cover
from server.identity.app.registration import namespace_retention_days
from server.knowledge.api.models_knowledge import (
    DocumentPassage,
    KnowledgeGetInput,
    KnowledgeGetOutput,
    KnowledgeSearchInput,
    KnowledgeSearchOutput,
    _SearchHit,
)
from server.knowledge.app import (
    copy_freshness,
    discussion_hits,
    lexical_leg,
    search,
    vector_index_read,
)
from server.knowledge.domain.chunk_metadata import read_structure
from server.knowledge.store import documents as documents_repo
from server.knowledge.store import past_time as store
from server.knowledge.store.documents import DocumentRow, RevisionHead
from server.memory.app.read_receipts import note_document
from server.memory.app.search import pg_validation
from server.memory.domain.use_guidance import document_guidance
from server.settings import settings

# Why the block of a document read names every other kind at `none`.
_ONE_KIND = "this read answers one kind"
_NO_ORDINARY_ROW = "mirrored copies keep no history"
# Why passages answer at `identified`. A get answers the head row's description beside its
# title and tags; a search hit carries none, so a search gives the kind's own reason.
_IDENTIFIED_PASSAGES = "the passages recorded then, with today's title, description and tags"
# A document deleted since answers its passages with none of today's fields.
_IDENTIFIED_DELETED = "the passages recorded then, of a document deleted since"
_IDENTIFIED_SEARCH = KIND_LEVELS["documents"][1]

_TODAYS_EXACT = ["access"]
_TODAYS_PASSAGES = ["access", "title", "description", "tags"]
_TODAYS_SEARCH = ["access", "title", "tags", "ranking", "vectors"]
# The words of the gap `cut` on a search that left out a document it could return.
_UNSEARCHED = (
    "documents live then hold passages under another embedding model, "
    "which the search does not read"
)

Since = Literal["current", "changed", "deleted"]


@dataclass(frozen=True)
class _Asked:
    """The record time a read was asked for: its instants, the stamp bound and the
    second that holds it, which is the precision a retirement is recorded to."""

    instants: Instants
    k: int
    k_s: datetime

    @classmethod
    def at(cls, known_as_of: datetime) -> _Asked:
        instants = resolve_instants(known_as_of=known_as_of, now=utc_now())
        assert instants is not None  # a request with known_as_of always resolves
        return cls.of(instants)

    @classmethod
    def stamped(cls, version: int) -> _Asked:
        """The stamp of the ingestion a read by revision answers, as the record time
        read: unsettled while a write may still land at or below it."""
        return cls.of(Instants("record", version, settled=settled_at(version, utc_now())))

    @classmethod
    def of(cls, instants: Instants) -> _Asked:
        k_s = bound_time(instants.record_ns).replace(microsecond=0, tzinfo=None)
        return cls(instants, instants.record_ns, k_s)


@dataclass
class _Found:
    """What a read learned beside its answer, for the coverage block."""

    level: Level = "identified"
    reason: str | None = _IDENTIFIED_PASSAGES
    todays: list[str] = dataclasses.field(default_factory=lambda: list(_TODAYS_PASSAGES))
    # Answers whose text is an earlier ingestion's while what `todays` names is today's.
    todays_count: int = 0
    # Documents served although a restore without a recorded delete followed the time.
    unrecorded: int = 0
    # Documents with a retirement in the very second asked.
    in_second: int = 0
    # A read was cut at its bound: the restore records, or the ingestions under another
    # embedding model a search judges.
    cut: bool = False
    # A search left out a document it could return: its passages live at the time asked
    # are stored under another embedding model than the legs read.
    unsearched: bool = False
    searched: bool = False


async def _retention_days(org: str, namespace: str) -> int:
    """The chunk retention window in force on the namespace, in days; 0 for none."""
    return await namespace_retention_days(org, namespace) or int(settings.retention_chunks_days)


async def _coverage(org: str, namespace: str, asked: _Asked, found: _Found) -> Coverage:
    """The block of a document read at `asked`: the level of the kind, where the
    namespace's stored ingestions start, and every reason the answer may be incomplete."""
    first = await history_start(org, namespace)
    at = bound_time(asked.k)
    now = utc_now()
    reasons: list[tuple[GapReason, int | None]] = []
    if found.level != "none" and (first is None or first > at):
        reasons.append(("before_retained_history", None))
    chunk_days = await _retention_days(org, namespace)
    audit_days = int(settings.retention_audit_log_days)
    # A chunk the window removed is gone, and so is a restore's record: either may have
    # left since a time older than its window. So may a replaced version of a document
    # of class `imported`: it was live at the time asked and the purge deletes it once
    # the window has passed, in a namespace that holds such a document.
    windows = (timedelta(days=chunk_days), timedelta(days=audit_days))
    purge = timedelta(seconds=int(settings.knowledge_retired_version_purge_seconds))
    if any(window and at < now - window for window in windows) or (
        purge and at < now - purge and await store.holds_imported(org, namespace)
    ):
        reasons.append(("retention_window", None))
    if not asked.instants.settled:
        reasons.append(("pending", None))
    if found.cut or found.unsearched:
        reasons.append(("cut", None))
    if found.in_second:
        reasons.append(("below_precision", found.in_second))
    if found.unrecorded:
        reasons.append(("not_recorded", found.unrecorded))
    if found.todays_count:
        reasons.append(("todays", found.todays_count))
    others = [
        KindCoverage(kind=other, level="none", reason=_ONE_KIND)
        for other in KIND_LEVELS
        if other != "documents"
    ]
    kind = KindCoverage(
        kind="documents", level=found.level, retained_from=first, reason=found.reason
    )
    return build_coverage(
        asked.instants,
        namespace=namespace,
        kinds=[kind, *others],
        gaps=[Gap(kind="documents", reason=reason, count=count) for reason, count in reasons],
        todays=found.todays,
        retention_days=chunk_days or None,
        searched=found.searched,
        # A read cut at its bound keeps the reason's own words, which are true of it.
        gap_phrases={"cut": _UNSEARCHED} if found.unsearched and not found.cut else None,
    )


async def _fenced(org: str, namespace: str, user_id: str, oldest: datetime) -> bool:
    """Whether an unfinished erasure may cover content `user_id` wrote, the oldest of it
    at `oldest`. A ledger that cannot be read fails the request."""
    rows = await ledger_reads.unfinished_reaching(
        org,
        namespace,
        user_id,
        int(as_aware_utc(oldest).timestamp()),
        ledger_reads.LEDGER_CLOCK_MARGIN_S,
    )
    return any(
        may_cover(str(row["scope_type"]), str(row["scope_value"]), namespace) for row in rows
    )


class _Restores:
    """The restores recorded after a time, by document."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.absent = {str(r["source_uri"]) for r in rows if int(r["absent"])}
        # Absent by a delete stamped in the very second asked: the restore removed the
        # retirement rows that second is counted from.
        self.in_second = {str(r["source_uri"]) for r in rows if int(r["in_second"])}
        self.unrecorded = {str(r["source_uri"]) for r in rows if int(r["unrecorded"])}
        self.cut = any(int(r["records"]) > store.RESTORES_BOUND for r in rows)

    @classmethod
    async def after(cls, org: str, namespace: str, asked: _Asked) -> _Restores:
        return cls(await store.restores_after(org, namespace, asked.k, asked.k_s))


async def history_start(org: str, namespace: str) -> datetime | None:
    """The record time the namespace's stored ingestions start at; None when it stores
    none. No text is read."""
    first = await store.retained_from(org, namespace)
    return bound_time(first) if first else None


# ---------------------------------------------------------------------- knowledge.get


async def get_past(input: KnowledgeGetInput) -> KnowledgeGetOutput:
    """`knowledge.get` with `known_as_of` or `revision`. Under the Postgres authority
    the read starts once ClickHouse holds what the namespace committed, or answers 503
    PROJECTION_BEHIND; every statement reads with sequential consistency."""
    if input.known_as_of is not None and input.revision is not None:
        raise AsOfAmbiguousError(
            "known_as_of asks for the document as recorded at a time and revision names "
            "one by number; send one of the two"
        )
    if input.include_superseded:
        raise ValidationError(
            "include_superseded reads today's deleted row and cannot be combined with "
            "known_as_of or revision: the answer for a past time says whether the "
            "document was deleted"
        )
    asked = None if input.known_as_of is None else _Asked.at(input.known_as_of)
    async with pg_validation.published_reads(input.org, [input.namespace]):
        with sequential_reads(), query_tag("knowledge.past_time.get"):
            if asked is not None:
                return await _get_at(input, asked)
            assert input.revision is not None
            return await _get_revision(input, input.revision)


def _now() -> _Asked:
    return _Asked.of(Instants("record", record_bound_ns(utc_now()), record_defaulted=True))


async def _missing(
    input: KnowledgeGetInput, asked: _Asked, found: _Found | None = None
) -> KnowledgeGetOutput:
    # An answer that holds no document names only `access` as today's.
    found = dataclasses.replace(found or _Found(), todays=list(_TODAYS_EXACT))
    block = await _coverage(input.org, input.namespace, asked, found)
    return KnowledgeGetOutput(found=False, source_uri=input.source_uri, history_coverage=block)


async def _exact(input: KnowledgeGetInput, head: DocumentRow, asked: _Asked) -> KnowledgeGetOutput:
    """The document's current row, which is what the namespace held at the time asked."""
    from server.knowledge.app.document_reads import _get_output

    if await _fenced(input.org, input.namespace, head.user_id, head.ingested_at):
        return await _missing(input, asked)
    note_document(
        input.namespace, input.source_uri, revision=head.revision, doc_version=head.version
    )
    found = _Found(level="exact", reason=None, todays=list(_TODAYS_EXACT))
    return _get_output(head, input.source_uri, include_hidden=input.include_hidden).model_copy(
        update={
            "as_recorded": "exact",
            "doc_version": head.version,
            "recorded_at": bound_time(head.version),
            "since": "current",
            "superseded_at": None,
            "restored_since": False,
            "history_coverage": await _coverage(input.org, input.namespace, asked, found),
        }
    )


async def _get_at(input: KnowledgeGetInput, asked: _Asked) -> KnowledgeGetOutput:
    # served: hidden_text.served
    org, ns, uri = input.org, input.namespace, input.source_uri
    # A withheld copy is not read: it answers as an address that holds nothing.
    head = (
        None
        if await copy_freshness.hidden(org, ns, uri)
        else await documents_repo.get_one(org, ns, uri, include_superseded=True)
    )
    if head is None:
        # Only the namespace's own document is read at a past time.
        return await _missing(input, asked, _Found(level="none", reason=_NO_ORDINARY_ROW))
    if head.version <= asked.k:
        if head.superseded_at is not None:
            return await _missing(input, asked)  # deleted by then, or removed by an erasure
        return await _exact(input, head, asked)
    # The head row was written after the time asked: the passages of then answer.
    restores = await _Restores.after(org, ns, asked)
    found = _Found(cut=restores.cut, in_second=int(uri in restores.in_second))
    if uri in restores.absent:
        return await _missing(input, asked, found)
    # Whatever embedding model an ingestion live then is stored under, it is read.
    rows = await store.passages_at(
        org, ns, get_embedder().model_name, uri, asked.k, asked.k_s, newest_only=pg.enabled()
    )
    found.unrecorded = int(uri in restores.unrecorded)
    found.in_second = await store.retired_in_second(org, ns, asked.k_s, source_uri=uri)
    return await _identified(input, head, rows, asked, found)


async def _get_revision(input: KnowledgeGetInput, revision: int) -> KnowledgeGetOutput:
    # served: hidden_text.served
    org, ns, uri = input.org, input.namespace, input.source_uri
    head = (
        None  # a withheld copy, as in `_get_at`
        if await copy_freshness.hidden(org, ns, uri)
        else await documents_repo.get_one(org, ns, uri, include_superseded=True)
    )
    if head is None:
        return await _missing(input, _now(), _Found(level="none", reason=_NO_ORDINARY_ROW))
    if head.superseded_at is None and head.revision == revision:
        return await _exact(input, head, _Asked.stamped(head.version))
    rows = await store.passages_of_revision(org, ns, get_embedder().model_name, uri, revision)
    if not rows:
        return await _missing(input, _now())
    # The block names the ingestion's stamp as the instant used.
    newest = max(int(r["doc_version"]) for r in rows)
    return await _identified(input, head, rows, _Asked.stamped(newest), _Found())


async def _identified(
    input: KnowledgeGetInput,
    head: DocumentRow,
    rows: list[dict[str, Any]],
    asked: _Asked,
    found: _Found,
) -> KnowledgeGetOutput:
    """The passages of an earlier ingestion with the head row's title, description, tags
    and metadata, which are today's; none of the four for a document deleted now, whose
    row is no longer the document's."""
    from server.knowledge.domain.sources import json_object

    org, ns, uri = input.org, input.namespace, input.source_uri
    if not rows:
        return await _missing(input, asked, found)
    oldest: dict[str, datetime] = {}
    for r in rows:
        user = str(r["user_id"])
        oldest[user] = min(oldest.get(user, r["ingested_at"]), r["ingested_at"])
    for user, first in oldest.items():
        if await _fenced(org, ns, user, first):
            # uncounted: the answer of a document that is not there
            return await _missing(input, asked)
    passages = []
    for r in rows:
        meta = read_structure(r["chunk_metadata"])
        passages.append(
            DocumentPassage(
                chunk_idx=int(r["chunk_idx"]),
                content=str(r["content"] or ""),
                section_path=list(meta.section_path),
                doc_version=int(r["doc_version"]),
                revision=meta.revision,
                hidden=str(r["hidden_reason"] or ""),
            )
        )
    # Passages the original hid are left out unless a person asked for them, and counted.
    shown = [
        p for p, r in zip(passages, rows, strict=True) if input.include_hidden or not r["hidden"]
    ]
    omitted = len(passages) - len(shown)
    newest = max(passages, key=lambda p: p.doc_version)
    retired = (await store.retirements(org, ns, [uri], [newest.doc_version])).get(
        (uri, newest.doc_version)
    )
    deleted = head.superseded_at is not None
    since: Since = (
        "deleted"
        if deleted
        else "current"
        if retired is None and newest.revision == head.revision
        else "changed"
    )
    note_document(ns, uri, revision=newest.revision, doc_version=newest.doc_version)
    found.todays_count = 0 if deleted else 1
    if deleted:
        found.reason, found.todays = _IDENTIFIED_DELETED, list(_TODAYS_EXACT)
    return KnowledgeGetOutput(
        found=True,
        source_uri=uri,
        title=None if deleted else head.title,
        description=None if deleted else head.description,
        content=None,
        tags=None if deleted else head.tags,
        metadata=None if deleted else json_object(head.metadata),
        ingested_at=max(
            r["ingested_at"] for r in rows if int(r["doc_version"]) == newest.doc_version
        ),
        superseded=retired is not None,
        doc_id=head.doc_id,
        revision=newest.revision,
        as_recorded="identified",
        passages=shown,
        hidden_omitted=omitted,
        doc_version=newest.doc_version,
        recorded_at=bound_time(newest.doc_version),
        since=since,
        superseded_at=None if retired is None else as_aware_utc(retired),
        restored_since=bool(found.unrecorded),
        history_coverage=await _coverage(org, ns, asked, found),
    )


# ------------------------------------------------------------------ passages as served


@dataclass(frozen=True)
class ServedPassages:
    """The stored text of passages a run was served, and what the documents are now."""

    # By (source_uri, doc_version, chunk_idx).
    text: dict[tuple[str, int, int], str]
    # The (source_uri, doc_version) of each ingestion that is still stored.
    stored: frozenset[tuple[str, int]]
    # Each document's live revision number and ingestion stamp; a document with no
    # live ingestion is absent.
    live: dict[str, tuple[int, int]]
    # When each ingestion was retired, by (source_uri, doc_version).
    retired: dict[tuple[str, int], datetime]


async def passages_as_served(
    org: str, namespace: str, named: dict[str, list[tuple[int, int]]]
) -> ServedPassages:
    """The passages `named` lists for each document of the namespace, each an
    (ingestion stamp, chunk) with chunk -1 for the whole document, as they are stored
    now, by the rules of a document read at a past time: a chunk an erasure stamped,
    a document an unfinished erasure may cover, and a copy of an assigned source nobody
    verified within the bound are not returned, and answer as passages never stored.
    A retired ingestion is read: its text is what the run was served. The whole
    document's text is not read: `knowledge.get(revision=...)` returns it.

    Under the Postgres authority the read starts once ClickHouse holds what the
    namespace committed, or answers 503 PROJECTION_BEHIND."""
    # served: hidden_text.served
    uris = await copy_freshness.served(org, namespace, list(named))
    passages = [(uri, v, idx) for uri in uris for v, idx in named[uri] if idx >= 0]
    wholes = [(uri, v) for uri in uris for v, idx in named[uri] if idx < 0]
    async with pg_validation.published_reads(org, [namespace]):
        with sequential_reads(), query_tag("knowledge.past_time.as_served"):
            rows = await store.passages_named(org, namespace, passages, wholes)
            retired = await store.retirements(
                org, namespace, uris, sorted({v for _, v, _ in passages} | {v for _, v in wholes})
            )
            heads = await documents_repo.revision_heads(org, namespace, uris)
    oldest: dict[str, datetime] = {}
    for r in rows:
        user = str(r["user_id"])
        oldest[user] = min(oldest.get(user, r["ingested_at"]), r["ingested_at"])
    # After the rows were read: an erasure registered meanwhile is seen.
    fenced = {user for user, first in oldest.items() if await _fenced(org, namespace, user, first)}
    kept = [r for r in rows if str(r["user_id"]) not in fenced]
    hidden = {str(r["source_uri"]) for r in rows if str(r["user_id"]) in fenced}
    return ServedPassages(
        text={
            (str(r["source_uri"]), int(r["doc_version"]), int(r["chunk_idx"])): str(r["content"])
            for r in kept
            if int(r["named"])
        },
        stored=frozenset((str(r["source_uri"]), int(r["doc_version"])) for r in kept),
        live={
            uri: (head.revision, head.version) for uri, head in heads.items() if uri not in hidden
        },
        retired={key: at for key, at in retired.items() if key[0] not in hidden},
    )


# ------------------------------------------------------------------- knowledge.search


def _check_search(input: KnowledgeSearchInput) -> None:
    """Refuse what a search at a past time cannot honour: more than one namespace, an
    order by date (its page reads today's rows), live sources and the glossary (it reads
    today's definitions)."""
    refused = ""
    if input.namespaces:
        refused = "namespaces"
    elif "namespace_scope" in input.model_fields_set and input.namespace_scope == "all_mine":
        refused = 'namespace_scope "all_mine"'
    elif input.order == "recent" or input.cursor is not None:
        refused = 'order "recent" or a cursor'
    elif input.live_sources:
        refused = "live_sources"
    elif input.glossary:
        refused = "glossary"
    if refused:
        raise PastTimeUnsupportedError(
            f"knowledge.search with known_as_of reads one namespace's stored passages in "
            f"relevance order and cannot be combined with {refused}; send the call "
            "without it, or without known_as_of"
        )


async def search_past(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
    """`knowledge.search` with `known_as_of`: the legs of the present-time search over
    the chunks live at that time in `namespace` alone, ranked, narrowed and reranked
    with today's model and statistics. Before the page is cut, a hit is dropped when its
    document was deleted at the time asked by a restore's record, when its document is
    deleted now or has no row (a document deleted since is read by address, never found
    by meaning), and when an unfinished erasure may cover it. The legs read the chunks
    stored under today's embedding model: when an ingestion under another model would
    have passed the same filters and the same drops, the block lists `cut` (`_left_out`)."""
    from server.knowledge.app import knowledge_search as live

    assert input.known_as_of is not None
    _check_search(input)
    asked = _Asked.at(input.known_as_of)
    request = await live.resolve_search(input.model_copy(update={"namespace_scope": "this"}))
    input = request.input
    org, ns = input.org, input.namespace
    async with pg_validation.published_reads(org, [ns]):
        with sequential_reads(), query_tag("knowledge.past_time.search"):
            embedder = get_embedder()
            query_vec = await bounded_embed(embedder, input.query)
            endpoint = live._rerank_endpoint(input)
            pool = live._rerank_pool(endpoint)
            query = _query_at(input, asked, embedder.model_name, query_vec, pool)
            with vector_index_read.reporting() as vector, lexical_leg.reporting() as lexical:
                hits = await _ranked_at(input, query)
            restores = await _Restores.after(org, ns, asked)
            found = _Found(
                reason=_IDENTIFIED_SEARCH,
                todays=list(_TODAYS_SEARCH),
                searched=True,
                cut=restores.cut,
            )
            kept, heads = await _kept(input, asked, query.embedding_model, hits, restores)
            results = live._as_search_hits([(ns, kept)])
            results.sort(key=lambda hit: (hit.score, hit.similarity), reverse=True)
            reranked_by = ""
            if endpoint and len(results) > 1:
                results, reranked = await live._rerank(endpoint, input.query, results, pool)
                reranked_by = endpoint if reranked else ""
            if input.collapse_sections:
                results = live._collapse_by_section(results)
            top = live.noise_last(results)[: input.top_k]
            if input.narrow_spans and top:
                await live._narrow_spans(embedder, query_vec, top)
            await _mark(org, ns, top, restores, heads, found)
            await discussion_hits.attach_discussion(
                org, top, include_turns=input.include_turns, narrow=input.narrow_spans
            )
            undone = sorted(restores.in_second)
            found.in_second = len(undone) + await store.retired_in_second(
                org, ns, asked.k_s, besides=undone
            )
            await _left_out(input, asked, query, restores, found)
            return KnowledgeSearchOutput(
                results=top,
                embedding_model=embedder.model_name,
                reranked_by=reranked_by,
                vector_methods=vector.vector_methods(),
                lexical_methods=lexical.lexical_methods(),
                tie_shortlisted_legs=lexical.tie_shortlisted_legs(),
                coverage=await _coverage(org, ns, asked, found),
            )


def _query_at(
    input: KnowledgeSearchInput, asked: _Asked, model: str, query_vec: list[float], pool: int
) -> search.HybridSearchQuery:
    """The legs' query over the chunks live at the time asked, under `model`."""
    from server.knowledge.app import bm25 as knowledge_bm25
    from server.knowledge.app import knowledge_search as live
    from server.knowledge.domain.date_range import date_range
    from server.knowledge.domain.exact_keys import query_keys

    words = knowledge_bm25.tokenize(input.query)
    return search.HybridSearchQuery(
        org=input.org,
        namespaces=(input.namespace,),
        embedding_model=model,
        query_vec=query_vec,
        top_k=live.page_rows(input, pool),
        tags=list(input.tags or []),
        tags_every=input.tags_every,
        since_seconds=input.since_seconds,
        dated=date_range(input.since, input.until),
        uri_prefixes=list(input.uri_prefix or []),
        session_ids=list(input.session_ids),
        source_classes=list(input.source_classes),
        formats=list(input.formats),
        block_types=list(input.block_types),
        every_token=words if input.match == "all" else [],
        contains=input.contains or "",
        tokens=words if input.search_mode != "semantic" else [],
        keys=query_keys(input.query) if input.search_mode == "hybrid" else [],
        record_ns=asked.k,
        include_hidden=input.include_hidden,
    )


async def _ranked_at(input: KnowledgeSearchInput, query: search.HybridSearchQuery) -> list[Any]:
    """The legs' fused hits over the chunks `query` reads."""
    from server.knowledge.app.search_legs import collect

    legs = await collect(query, input.search_mode, lexical_weight=input.lexical_weight)
    hits, _ = await legs.read(await legs.ranked())
    return hits


async def _left_out(
    input: KnowledgeSearchInput,
    asked: _Asked,
    query: search.HybridSearchQuery,
    restores: _Restores,
    found: _Found,
) -> None:
    """Set on `found` whether the search left out a document it could return. The legs
    read the chunks under one embedding model; the ingestions live at the time asked
    under any other, inside the request's filters and outside the withheld copies
    (`search._where`), are judged as hits are (`_kept`), so a document absent then,
    deleted since, without a row or fenced does not count, nor, under the Postgres
    authority, an ingestion a newer one stands for; under the ClickHouse authority an
    ingestion live then beside a newer one counts: a search at a past time serves every
    ingestion live then. An ingestion with chunks under the legs' model too is one they
    read: it does not count, but it takes a place among those judged. The ingestions are
    judged a step at a time and a kept one ends the judging. More of them than one read
    takes, none kept, is a read cut at its bound. No address and no number of them
    reaches the answer."""
    ch = _default_client()
    where, params = await search._where(query, ch, other_models=True)
    unread = await store.other_model_ingestions(where, params, limit=store.UNREAD_BOUND + 1, ch=ch)
    if not unread:
        return
    keys = [
        search.ChunkHit(input.namespace, uri, 0, "", [], 1.0, doc_version=version)
        for uri, version in unread[: store.UNREAD_BOUND]
    ]
    kept: list[Any] = []
    for start in range(0, len(keys), store.UNREAD_STEP):
        step = keys[start : start + store.UNREAD_STEP]
        kept, _heads = await _kept(input, asked, query.embedding_model, step, restores, unread=True)
        if kept:
            break
    found.unsearched = bool(kept)
    found.cut = found.cut or (not kept and len(unread) > store.UNREAD_BOUND)


async def _kept(
    input: KnowledgeSearchInput,
    asked: _Asked,
    model: str,
    hits: list[Any],
    restores: _Restores,
    *,
    unread: bool = False,
) -> tuple[list[Any], dict[str, RevisionHead]]:
    """`hits` without the documents absent at the time asked (`restores`), deleted now,
    withheld or fenced, and the live heads of the hits' documents. `model` is the
    embedding model the search legs read. `unread` judges ingestions found under another
    model (`_left_out`): one with chunks under `model` too is dropped, as the legs read
    it."""
    org, ns = input.org, input.namespace
    # A source can pass the bound after the legs ranked its copies: such a hit has no
    # head here, so it leaves with the documents that have no row.
    uris = await copy_freshness.served(org, ns, dict.fromkeys(h.source_uri for h in hits))
    if not uris:
        return [], {}
    heads = await documents_repo.revision_heads(org, ns, uris)
    ingestions = await store.ingestions_at(org, ns, model, uris, asked.k, asked.k_s)
    writer = {(str(r["source_uri"]), int(r["doc_version"])): r for r in ingestions}
    kept = []
    for h in hits:
        row = writer.get((h.source_uri, h.doc_version))
        if row is None or h.source_uri in restores.absent or h.source_uri not in heads:
            continue
        if unread and int(row["read_by_legs"]):
            continue
        # Under the Postgres authority the newest ingestion at the time asked stands for
        # a document whatever its embedding model, as the present-time search serves the
        # current one alone and as the document read at that time does (`passages_at`).
        if pg.enabled() and int(row["newest"]) != h.doc_version:
            continue
        kept.append(h)
    oldest: dict[str, datetime] = {}
    for h in kept:
        row = writer[(h.source_uri, h.doc_version)]
        user = str(row["user_id"])
        oldest[user] = min(oldest.get(user, row["ingested_at"]), row["ingested_at"])
    fenced = {user for user, since in oldest.items() if await _fenced(org, ns, user, since)}
    if fenced:
        kept = [
            h for h in kept if str(writer[(h.source_uri, h.doc_version)]["user_id"]) not in fenced
        ]
    return kept, heads


async def _mark(
    org: str,
    namespace: str,
    top: list[_SearchHit],
    restores: _Restores,
    heads: dict[str, RevisionHead],
    found: _Found,
) -> None:
    """Set on each served hit what it says about the ingestion it serves, and today's
    title, link and date of its document."""
    from server.knowledge.app import hit_documents

    if not top:
        return
    await hit_documents.fill(org, top)
    uris = list(dict.fromkeys(h.source_uri for h in top))
    retired = await store.retirements(org, namespace, uris, sorted({h._doc_version for h in top}))
    for hit in top:
        hit.use_guidance = document_guidance(hit.source_class, hit._source_state)
        at = retired.get((hit.source_uri, hit._doc_version))
        head = heads.get(hit.source_uri)
        hit.doc_version = hit._doc_version
        hit.recorded_at = bound_time(hit._doc_version)
        hit.superseded_at = None if at is None else as_aware_utc(at)
        current = at is None and head is not None and head.revision == hit.revision
        hit.since = "current" if current else "changed"
        hit.restored_since = hit.source_uri in restores.unrecorded
    found.todays_count = sum(1 for hit in top if hit.since != "current")
    found.unrecorded = len({hit.source_uri for hit in top if hit.restored_since})


__all__ = ["get_past", "history_start", "search_past"]
