"""knowledge.search's legs over `loom.chunks`: the vector leg, the BM25 lexical leg
and the exact-key leg, each under the same filters (tags, recency, the document's
date, URI prefix, session, class, format, block type, every word of the query, a
literal string), and their reciprocal-rank fusion.
A search ordered by date runs the lexical leg alone, newest document first. The vector
leg of an unfiltered request reads a namespace's verified vector index where it has one
(`vector_index_read`).
"""

from __future__ import annotations

import asyncio
import dataclasses
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol, TypedDict

from server.core.datetimes import parse_iso_dt
from server.core.past_time import bound_time
from server.core.repo_base import _default_client
from server.core.vectors.search_settings import vector_search_settings
from server.knowledge.app import copy_freshness
from server.knowledge.domain.chunk_metadata import read_structure
from server.knowledge.domain.date_range import DateRange
from server.knowledge.domain.live_chunks import live_chunk_at_sql, live_chunk_sql
from server.knowledge.domain.search_cursor import Position
from server.knowledge.domain.search_match import inner_tokens
from server.knowledge.domain.search_order import newest_first
from server.knowledge.store import lexical, source_candidates


class _CHClient(Protocol):
    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = ...,
        *,
        settings: dict[str, Any] | None = ...,
    ) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class HybridSearchQuery:
    org: str
    # Every namespace the statement reads, in one `namespace IN` range set.
    namespaces: tuple[str, ...]
    embedding_model: str
    query_vec: list[float]
    top_k: int
    tags: list[str] = field(default_factory=list)
    # Every one of `tags` must be on the chunk, not any one.
    tags_every: bool = False
    # Only chunks written in the last this many seconds (`ingested_at`).
    since_seconds: int | None = None
    # Only chunks of documents dated inside the range (`dated_at`); None = any date.
    dated: DateRange | None = None
    # Directory scope: keep chunks whose source_uri starts with any of these prefixes.
    # `source_uri` is the sort-key column after embedding_model, so each prefix is a
    # primary-key range, not a scan.
    uri_prefixes: list[str] = field(default_factory=list)
    # Only chunks of documents written in these sessions / of these classes; empty = all.
    session_ids: list[str] = field(default_factory=list)
    source_classes: list[str] = field(default_factory=list)
    # Only chunks written as these document formats (`sql`, `markdown`, ...; '' for text
    # a caller extracted) / of these block types (`sql_statement`, `toml_key`, ...).
    formats: list[str] = field(default_factory=list)
    block_types: list[str] = field(default_factory=list)
    # Exact-key leg input: the query's candidate keys; empty = no exact-key leg.
    keys: list[str] = field(default_factory=list)
    # Lexical leg inputs; empty tokens = no lexical leg.
    tokens: list[str] = field(default_factory=list)
    idfs: list[float] = field(default_factory=list)
    avgdl: float = 0.0
    # Only chunks whose text or context holds every one of these words (`match: "all"`),
    # in every leg; empty = no such filter.
    every_token: list[str] = field(default_factory=list)
    # Only chunks whose text holds this string, in any case, in every leg; '' = no such
    # filter.
    contains: str = ""
    # The lexical leg orders by the document's date, newest first, one row per document
    # version, in place of BM25 (`order: "recent"`): it reads no statistics and no vector.
    recent: bool = False
    # The position a later page of a search ordered by date continues from (its
    # `cursor`): only documents that sort after it are read. None reads the first page.
    after: Position | None = None
    # Only chunks of documents written for no one user (`user_id` is '-'). Set in
    # process, by a read made for the namespace and not for a caller; no operation
    # carries it.
    shared_only: bool = False
    # Rank the vector leg by brute force even where a namespace has a vector index.
    brute_force: bool = False
    # A search at a past record time: the stamp bound the legs read the chunks live at,
    # in the one namespace of `namespaces`. None reads the chunks live now.
    record_ns: int | None = None
    # The lexical leg ranks without reading rows: its hits are keys and scores
    # (`ChunkHit.unread`), and the rows of the fused page are read once it is known
    # (`search_legs.LegPools.read`). Set in process, by a fused search; no operation
    # carries it.
    rows_after_fusion: bool = False
    # Also chunks whose text the original hid; a person's read only. Default reads
    # leave them out in the scope every leg reads (`_common_where`).
    include_hidden: bool = False


@dataclass(frozen=True)
class ChunkHit:
    namespace: str
    source_uri: str
    chunk_idx: int
    content: str
    tags: list[str]
    distance: float
    # The version the chunk was written at: which write inserted it (`pg_serving`).
    doc_version: int = 0
    # Heading breadcrumb from chunk_metadata; () when the document had no headings.
    section_path: tuple[str, ...] = ()
    # Lexical leg: raw BM25 over the query tokens, and the fused ranking score
    # (reciprocal rank of both legs). In semantic mode `score` is the similarity; in
    # lexical mode the BM25 value.
    lexical_score: float = 0.0
    score: float = 0.0
    # When the chunk's document was written; None from a source without it.
    ingested_at: datetime | None = None
    # The document's provenance: the agent and session that wrote it, its class.
    agent: str = "-"
    session_id: str = "-"
    source_class: str = ""
    # The chunk's stored context (title, description, breadcrumb), for a reranker.
    context: str = ""
    # The document revision and format the chunk was written as; for an extracted
    # file's chunk, its blocks' type and where it sits in the source (lines, a key
    # path, ...). 0, '', '' and None when the chunk records none.
    revision: int = 0
    format: str = ""
    block_type: str = ""
    locator: dict[str, Any] | None = None
    # The query's keys this chunk defines or reads (the exact-key leg).
    keys_matched: tuple[str, ...] = ()
    # The chunk's section is labelled noise (`section_value`).
    noise: bool = False
    # A mirrored chunk's stored document, `(mirror, source_uri)`, kept when the hit is
    # renamed to its original namespace and address; None for any other chunk.
    stored_at: tuple[str, str] | None = None
    # The document's date (`dated_at`), on a hit of a search ordered by date; else None.
    dated_at: datetime | None = None
    # A lexical hit of a fused search whose row is not read: it holds its key and its
    # scores, no text, and an infinite distance unless a tie needed the exact one.
    unread: bool = False
    # Why the original hid the chunk's text (`hidden_text.REASONS`); '' for none.
    hidden: str = ""
    # Where the chunk's text starts in its document's text; -1 when the chunk records no
    # place (only a chunk with a section path records one).
    char_start: int = -1

    @property
    def section(self) -> str:
        return " > ".join(self.section_path)


RRF_K = 60.0


def key_of(hit: ChunkHit) -> source_candidates.VersionKey:
    """A hit's chunk key, its address and version: the key its row is read at."""
    return (hit.namespace, hit.source_uri, hit.chunk_idx, hit.doc_version)


def fused_order(hit: ChunkHit) -> tuple[float, float, str, str, int, int]:
    """The order of a fused list: score descending, then distance, then the chunk key."""
    return (-hit.score, hit.distance, *key_of(hit))


def fuse_rrf(
    semantic: list[ChunkHit],
    lexical: list[ChunkHit],
    *,
    top_k: int,
    w_lex: float = 1.0,
    keyed: list[ChunkHit] | None = None,
) -> list[ChunkHit]:
    """Reciprocal-rank fusion of the legs: score = 1/(k + rank_sem) +
    w_lex/(k + rank_lex) + 1/(k + rank_key), k = 60, over the union of candidates.
    A hit present in one leg only takes that leg's term. Ties break on distance,
    then on the chunk key, so the order is a function of the inputs. A chunk is keyed
    by its version too, so two versions read as live stay two candidates for the check
    that keeps one (`pg_serving`), not one merged from both. A lexical hit ranked
    without its row (`ChunkHit.unread`) that another leg returns takes that leg's row;
    one no other leg returns stays unread, after the read hits of its score."""
    keyed = keyed or []
    by_key: dict[source_candidates.VersionKey, ChunkHit] = {}
    for h in [*semantic, *lexical, *keyed]:
        key = key_of(h)
        prev = by_key.get(key)
        if prev is None:
            by_key[key] = h
        else:
            # Merge: keep the smaller distance and the larger leg scores.
            by_key[key] = dataclasses.replace(
                prev if h.unread else h,
                distance=min(prev.distance, h.distance),
                section_path=prev.section_path or h.section_path,
                lexical_score=max(prev.lexical_score, h.lexical_score),
                ingested_at=prev.ingested_at or h.ingested_at,
                keys_matched=prev.keys_matched or h.keys_matched,
            )

    def rank(leg: list[ChunkHit]) -> dict[source_candidates.VersionKey, int]:
        return {key_of(h): r + 1 for r, h in enumerate(leg)}

    sem_rank, lex_rank, key_rank = rank(semantic), rank(lexical), rank(keyed)
    fused: list[ChunkHit] = []
    for key, h in by_key.items():
        score = 0.0
        if key in sem_rank:
            score += 1.0 / (RRF_K + sem_rank[key])
        if key in lex_rank and h.lexical_score > 0:
            score += w_lex / (RRF_K + lex_rank[key])
        if key in key_rank:
            score += 1.0 / (RRF_K + key_rank[key])
        fused.append(dataclasses.replace(h, score=score))
    fused.sort(key=fused_order)
    return fused[:top_k]


def _structure(row: dict[str, Any]) -> dict[str, Any]:
    """The ChunkHit fields of a chunk row beyond its key and provenance: what its
    metadata records (`read_structure`) and why the original hid its text. A chunk
    records its place in the document only with a section path; without one the 0
    `read_structure` answers is no place."""
    meta = read_structure(row.get("chunk_metadata"))
    return {
        "char_start": meta.char_start if meta.section_path else -1,
        "section_path": meta.section_path,
        "revision": meta.revision,
        "format": meta.format,
        "block_type": meta.block_type,
        "locator": meta.locator,
        "noise": meta.noise,
        "hidden": str(row.get("hidden_reason") or ""),
    }


async def hybrid_search(
    q: HybridSearchQuery,
    *,
    ch: _CHClient | None = None,
) -> list[ChunkHit]:
    """The vector leg: the top-K chunks by cosine distance ascending, under the
    request's filters. The namespaces whose vector index the request may read
    (`vector_index_read.plan`) are ranked through it, and every other namespace by the
    scan of `loom.chunks`, the two at once; their lists merge by distance, which both
    compute exactly from the same stored values. An index read that fails or cannot
    fill its page is answered by the scan of its namespaces. What ranked the leg is
    recorded for the request (`vector_index_read.record`).
    """
    ch = ch or _default_client()
    # Imported here: the index read's module reads this one's query, hit and filters.
    from server.knowledge.app import vector_index_read

    plan = await vector_index_read.plan(q, ch)
    if not plan.indexed:
        vector_index_read.record(plan, q.namespaces)
        return await _scan(q, ch)
    rest = tuple(ns for ns in q.namespaces if ns not in plan.indexed)
    through, scanned = await asyncio.gather(
        vector_index_read.page(q, plan.indexed, ch, rows=plan.rows),
        _scan(dataclasses.replace(q, namespaces=rest), ch) if rest else _no_hits(),
    )
    if through is None:
        through = await _scan(dataclasses.replace(q, namespaces=plan.indexed), ch)
        plan = plan.failed()
    vector_index_read.record(plan, q.namespaces)
    hits = [*through, *scanned]
    hits.sort(key=lambda h: (h.distance, h.namespace, h.source_uri, h.chunk_idx, h.doc_version))
    return hits[: q.top_k]


async def _no_hits() -> list[ChunkHit]:
    return []


async def _scan(q: HybridSearchQuery, ch: _CHClient) -> list[ChunkHit]:
    """One vector-ranked scan over loom.chunks with optional tag + recency
    filters. Returns top-K by cosineDistance ascending.
    """
    where, params = await _where(q, ch)

    sql = f"""
        SELECT
            namespace,
            source_uri,
            chunk_idx,
            doc_version,
            {source_candidates.HIT_FIELDS},
            cosineDistance(embedding, {{q:Array(Float32)}}) AS distance
        FROM loom.chunks
        WHERE {" AND ".join(where)}
        ORDER BY distance ASC
        LIMIT {{top_k:UInt32}}
        {vector_search_settings(limit=q.top_k, table="loom.chunks")}
    """
    rows = await ch.query_all(sql, params=params, **lexical.text_index_settings(where))
    return [vector_hit(r, float(r["distance"])) for r in rows]


def vector_hit(row: dict[str, Any], distance: float) -> ChunkHit:
    """A hit of the vector leg: a chunk row and its cosine distance from the query."""
    return ChunkHit(
        namespace=row["namespace"],
        source_uri=row["source_uri"],
        chunk_idx=int(row["chunk_idx"]),
        doc_version=int(row["doc_version"]),
        content=row["content"],
        context=row["context"],
        tags=list(row["tags"] or []),
        distance=distance,
        **_structure(row),
        score=1.0 - distance,
        ingested_at=row.get("ingested_at"),
        **_provenance(row),
    )


class _Provenance(TypedDict):
    agent: str
    session_id: str
    source_class: str


def _provenance(row: dict[str, Any]) -> _Provenance:
    return {
        "agent": str(row.get("agent") or "-"),
        "session_id": str(row.get("session_id") or "-"),
        "source_class": str(row.get("source_class") or ""),
    }


async def _where(
    q: HybridSearchQuery, ch: _CHClient, *, other_models: bool = False
) -> tuple[list[str], dict[str, Any]]:
    """The scope and filters of a statement that reads the request's namespaces'
    chunks, without the copies of an assigned source nobody verified within the bound
    (`copy_freshness`). Every such statement takes its WHERE from here, so none can
    read without the check. `other_models` turns the scope to the chunks no leg reads:
    those stored under any embedding model but the request's."""
    where, params = _common_where(q, other_models=other_models)
    withheld = (await copy_freshness.withheld(q.org, q.namespaces, ch=ch)).sql(params)
    if withheld:
        where.append(withheld)
    return where, params


def _common_where(
    q: HybridSearchQuery, *, other_models: bool = False
) -> tuple[list[str], dict[str, Any]]:
    params: dict[str, Any] = {
        "org": q.org,
        "nss": list(q.namespaces),
        "model": q.embedding_model,
        "q": q.query_vec,
        "top_k": int(q.top_k),
    }
    # Retirements are read under the models the statement reads: the request's, or at
    # a past time every other one.
    if q.record_ns is None:
        live = live_chunk_sql(namespaces="nss", model="" if other_models else "model")
    else:
        (namespace,) = q.namespaces  # a search at a past time reads one namespace
        models = {"not_model": "model"} if other_models else {"model": "model"}
        live = live_chunk_at_sql(namespace="ns_at", **models)
        params |= {
            "ns_at": namespace,
            "k": q.record_ns,
            "k_s": bound_time(q.record_ns).replace(microsecond=0, tzinfo=None),
        }
    where = [
        "org = {org:String}",
        "namespace IN {nss:Array(String)}",
        f"embedding_model {'!=' if other_models else '='} {{model:String}}",
        "embedding_dim > 0",
        live,
    ]
    # Scope, not a filter: a vector index holds no hidden chunk, so it still serves.
    if not q.include_hidden:
        where.append("hidden = 0")
    filters, bound = _filters(q)
    return where + filters, params | bound


def filtered(q: HybridSearchQuery) -> bool:
    """Whether the request narrows its namespaces' chunks by any filter, or reads them
    as they were live at a past time: a vector index holds the chunks live now."""
    return q.record_ns is not None or bool(_filters(q)[0])


def _filters(q: HybridSearchQuery) -> tuple[list[str], dict[str, Any]]:
    """The request's filters on the chunks of its scope, with their parameters: every
    predicate of a leg beside the scope's. A vector index applies none of them."""
    where: list[str] = []
    params: dict[str, Any] = {}
    if q.shared_only:
        where.append("user_id = '-'")
    if q.tags:
        match = "hasAll" if q.tags_every else "hasAny"
        where.append(f"{match}(tags, {{tags:Array(String)}})")
        params["tags"] = q.tags
    if q.since_seconds is not None:
        # Counted back from the time a search at a past time reads at.
        read_at = datetime.now(UTC) if q.record_ns is None else bound_time(q.record_ns)
        cutoff = read_at - timedelta(seconds=q.since_seconds)
        where.append("ingested_at >= {since:DateTime}")
        params["since"] = cutoff
    # The source's date, under its own parameter names: `since` above is the write time,
    # and a request may send both.
    if q.dated is not None and q.dated.since is not None:
        where.append("dated_at >= {dated_since:DateTime}")
        params["dated_since"] = q.dated.since
    if q.dated is not None and q.dated.until is not None:
        where.append("dated_at <= {dated_until:DateTime}")
        params["dated_until"] = q.dated.until
    if q.session_ids:
        where.append("session_id IN {sessions:Array(String)}")
        params["sessions"] = list(q.session_ids)
    if q.source_classes:
        where.append("toString(source_class) IN {classes:Array(String)}")
        params["classes"] = list(q.source_classes)
    if q.block_types:
        where.append(
            "JSONExtractString(chunk_metadata, 'block_type') IN {block_types:Array(String)}"
        )
        params["block_types"] = list(q.block_types)
    if q.formats:
        # Each chunk records the format its document was written as.
        where.append("JSONExtractString(chunk_metadata, 'format') IN {formats:Array(String)}")
        params["formats"] = list(q.formats)
    prefixes = [p for p in (q.uri_prefixes or []) if p]
    if prefixes:
        # One startsWith per prefix, OR-ed: the analyzer turns each into a
        # range over the (…, embedding_model, source_uri) sort key.
        clauses = []
        for i, p in enumerate(prefixes):
            clauses.append(f"startsWith(source_uri, {{pfx{i}:String}})")
            params[f"pfx{i}"] = p
        where.append("(" + " OR ".join(clauses) + ")")
    if q.every_token:
        terms, bound = lexical.every_token(q.every_token)
        where += terms
        params |= bound
    if q.contains:
        terms, bound = lexical.holds(q.contains, inner_tokens(q.contains))
        where += terms
        params |= bound
    return where, params


async def lexical_search(
    q: HybridSearchQuery,
    *,
    ch: _CHClient | None = None,
) -> list[ChunkHit]:
    """The lexical leg: Okapi BM25 over the query tokens (`server.core.bm25`; tf and the
    document length both counted in the words of the chunk's context and text) among
    the chunks in which a query token has a positive count, top-K by BM25 descending,
    then by distance, then by key (`lexical_leg.rank`). Each hit also carries its
    cosine distance so fusion has both legs for every candidate; with
    `q.rows_after_fusion` the hits are keys and scores in that order, and no row is
    read. Returns [] when the query has no tokens or the corpus statistics are cold
    (no avgdl yet)."""
    if not q.tokens or not q.idfs or len(q.idfs) != len(q.tokens) or q.avgdl <= 0:
        return []
    # Imported here: the leg's module reads this one's query, hit and filters.
    from server.knowledge.app import lexical_leg

    return (await lexical_leg.rank(q, ch=ch)).hits


@dataclass(frozen=True)
class RecentPage:
    """One read of the lexical leg ordered by date: its hits, and the position of the
    last row the order statement returned, its document version included, when it
    returned as many as it was asked for, so rows may follow it; None when the
    statement reached the end."""

    hits: list[ChunkHit]
    cut_at: Position | None = None


async def recent_page(q: HybridSearchQuery, *, ch: _CHClient | None = None) -> RecentPage:
    """The lexical leg of a search ordered by date: the chunks that hold a query word,
    newest document first, one per document version, `q.top_k` of them, after the
    position `q.after` when the request continues an earlier page. ClickHouse orders,
    cuts and limits the page over the narrow columns
    (`source_candidates.recent_statement`); the hit columns are then read at the page's
    exact keys (`source_candidates.chunks`, 64 a batch), so a row retired between the
    two reads drops out and no other version stands in. No vector is read and no hit
    is scored: its distance is 1 and its score 0. A query with no word reads the chunks
    that hold the request's literal (`contains`); no hit without either."""
    if not q.tokens and not q.contains:
        return RecentPage([])
    ch = ch or _default_client()
    where, params = await _where(q, ch)
    sql, params = source_candidates.recent_statement(
        where, {**params, "toks": q.tokens}, page_k=q.top_k, after=q.after
    )
    page = await ch.query_all(sql, params=params)
    cut_at = None
    if page and len(page) >= q.top_k:
        last = page[-1]
        cut_at = newest_first(
            parse_iso_dt(last["dated_at"]),
            last["namespace"],
            last["source_uri"],
            int(last["doc_version"]),
        )
    keys = [source_candidates.chunk_key(r) for r in page]
    columns: dict[source_candidates.ChunkKey, dict[str, Any]] = {}
    for start in range(0, len(keys), 64):
        batch = keys[start : start + 64]
        for read in await source_candidates.chunks(
            q.org, q.embedding_model, batch, ch=ch, mirrored=False
        ):
            columns.setdefault(source_candidates.chunk_key(read), read)
    hits = [
        ChunkHit(
            namespace=key[0],
            source_uri=key[1],
            chunk_idx=key[2],
            doc_version=key[3],
            content=columns[key]["content"],
            context=columns[key]["context"],
            tags=list(columns[key]["tags"] or []),
            distance=1.0,
            **_structure(columns[key]),
            ingested_at=columns[key].get("ingested_at"),
            dated_at=parse_iso_dt(ordered["dated_at"]),
            **_provenance(columns[key]),
        )
        for ordered, key in zip(page, keys, strict=True)
        if key in columns
    ]
    return RecentPage(hits, cut_at)


async def answered_before(
    q: HybridSearchQuery, addresses: list[tuple[str, str]], *, ch: _CHClient | None = None
) -> list[ChunkHit]:
    """For the documents of a later page (`addresses`): one live chunk of each version
    of each that matches the query at or before the position `q.after`, as a key with
    no text (`source_candidates.answered_statement`). A document that holds one the
    head check serves answered on an earlier page; a version the head refuses says
    nothing about the document's other versions, so the caller judges every one.
    Nothing without a position."""
    if q.after is None or not addresses or not (q.tokens or q.contains):
        return []
    ch = ch or _default_client()
    where, params = await _where(q, ch)
    sql, params = source_candidates.answered_statement(
        where, {**params, "toks": q.tokens}, after=q.after, addresses=addresses
    )
    return [
        ChunkHit(
            namespace=row["namespace"],
            source_uri=row["source_uri"],
            chunk_idx=int(row["chunk_idx"]),
            content="",
            tags=[],
            distance=1.0,
            doc_version=int(row["doc_version"]),
            revision=int(row["revision"]),
        )
        for row in await ch.query_all(sql, params=params)
    ]


async def keys_search(
    q: HybridSearchQuery,
    *,
    ch: _CHClient | None = None,
) -> list[ChunkHit]:
    """The exact-key leg: chunks whose `keys` (what their blocks define or read: a
    SQL statement's objects, a TOML key path) include one of the query's candidate
    keys, the most keys matched first, then by cosine distance, then by key
    (`lexical_leg.keys_page`). The ranking reads no vector, and the rows and exact
    distances are read at the page's keys. The `keys` bloom index skips the granules
    with none. Returns [] when the query names no key, before any statement."""
    if not q.keys:
        return []
    # Imported here: the leg's module reads this one's query, hit and filters.
    from server.knowledge.app import lexical_leg

    return (await lexical_leg.keys_page(q, ch=ch)).hits
