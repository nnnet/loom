"""knowledge.search over one namespace or the caller's namespaces, the addressed one
and the private ones first: in hybrid mode the vector, BM25 and exact-key legs fused
by reciprocal rank, each under the request's filters.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import heapq
import logging
from contextlib import nullcontext, suppress
from typing import TYPE_CHECKING, Any

from server.auth.fanout import namespaces_to_search
from server.core import request_work, scan_slots
from server.core.cursor_envelope import filters_digest
from server.core.diagnostics import private_work
from server.core.errors import ValidationError
from server.core.vectors.private_first import search_private_first
from server.embedding import get_embedder
from server.embedding.bound import bounded_embed
from server.identity.app import namespace_visibility
from server.knowledge.api.models_knowledge import (
    KnowledgeSearchInput,
    KnowledgeSearchOutput,
    VectorIndexSkip,
    _SearchHit,
)
from server.knowledge.api.models_live_search import (
    KnowledgeLiveHit,
    KnowledgeLiveResults,
    LiveSourceOutcome,
    LiveSourceRef,
)
from server.knowledge.app import (
    discussion_hits,
    document_rules,
    hit_documents,
    hit_marks,
    lexical_leg,
    live_search,
    source_publication,
    vector_index_read,
)
from server.knowledge.app import gaps as gaps_app
from server.knowledge.app.marks_read import Key
from server.knowledge.app.readable import readable_namespaces
from server.knowledge.app.source_access import ReadPlan
from server.knowledge.app.source_corpus import LostCorpus
from server.knowledge.app.source_search_proofs import SearchProofs
from server.knowledge.domain import mark_notes, search_cursor
from server.knowledge.domain.chunking import embedding_text
from server.knowledge.domain.date_range import date_range
from server.knowledge.domain.document_review import ReviewRules
from server.knowledge.domain.search_cursor import PageEdge, Position
from server.knowledge.domain.search_match import check_every_token
from server.knowledge.domain.search_order import (
    UNSCORED_SOURCE,
    check_recent,
    copy_position,
    newest_first,
)
from server.knowledge.store.documents import PageDocument
from server.memory.app.log_once import LogOnce
from server.memory.app.read_receipts import note_document
from server.memory.domain.use_guidance import document_guidance
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)

# The edge of a page whose every read reached its end: no document follows it.
_READ_TO_THE_END = PageEdge()

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from server.embedding import Embedder
    from server.knowledge.app.search import ChunkHit
    from server.knowledge.app.search_legs import LegPools
    from server.knowledge.app.source_ranking import RankedHit
    from server.knowledge.app.source_search_passes import SearchPasses

# A hit this close (cosine similarity) answers the query: as a first-pass hit it ends a
# private-first search before its public pass, and it ranks ahead of noise sections.
PRIVATE_HIT_THRESHOLD = 0.30

# A rejected deployment default is logged once per value, not once per search.
_BAD_DEFAULT_LOGGED = LogOnce()


@dataclasses.dataclass(frozen=True)
class _SearchRenderer:
    input: KnowledgeSearchInput
    embedder: Embedder
    query_vec: list[float]
    endpoint: str
    pool: int
    skipped: list[str]
    marked: bool
    document_fields: bool
    # Where the ordinary pass of a search ordered by date stopped: the edge of a render
    # that is given none, as the fallback without the mirrored copies is.
    ordinary_edge: PageEdge = _READ_TO_THE_END
    # What ranked the search's vector legs, as the passes behind every render recorded it.
    vector: vector_index_read.Report = dataclasses.field(default_factory=vector_index_read.Report)
    # The pages the search's lexical legs returned, recorded the same way.
    lexical: lexical_leg.Report = dataclasses.field(default_factory=lexical_leg.Report)
    # Whether a render that answers nothing records a miss (`_missed`).
    gaps: bool = True

    async def render(
        self,
        rows: list[tuple[str, list[ChunkHit]]],
        dropped: int,
        proofs: SearchProofs | None = None,
        edge: PageEdge | None = None,
    ) -> KnowledgeSearchOutput:
        """`edge` is where the reads behind `rows` stopped, for a search ordered by date;
        None for the ordinary pass's own."""
        with private_work() if self.marked else nullcontext():
            return await self._render(rows, dropped, proofs, edge or self.ordinary_edge)

    async def _render(
        self,
        rows: list[tuple[str, list[ChunkHit]]],
        dropped: int,
        proofs: SearchProofs | None,
        edge: PageEdge,
    ) -> KnowledgeSearchOutput:
        if self.input.order == "recent":
            all_hits = _newest_first([_as_search_hits([group]) for group in rows])
        else:
            all_hits = _as_search_hits(rows)
            all_hits.sort(key=lambda hit: (hit.score, hit.similarity), reverse=True)
        if proofs is not None:
            await proofs.check()
        reranked_by = ""
        if self.endpoint and len(all_hits) > 1:
            all_hits, reranked = await _rerank(self.endpoint, self.input.query, all_hits, self.pool)
            if proofs is not None:
                await proofs.check()
            reranked_by = self.endpoint if reranked else ""
        if self.input.collapse_sections:
            all_hits = _collapse_by_section(all_hits)
        top, next_cursor = _page(self.input, noise_last(all_hits), edge)
        if self.input.narrow_spans and top:
            await _narrow_spans(self.embedder, self.query_vec, top, proofs=proofs)
        found: dict[Key, PageDocument] = {}
        marked: hit_marks.ServedPage | None = None
        rules: dict[str, ReviewRules] | None = None
        if self.document_fields:
            # The reads go to the stored addresses: a hit `fill` drops is not applied.
            found, marked, rules = await asyncio.gather(
                _documented(self.input, top),
                hit_marks.read(self.input.org, top, op="knowledge.search"),
                hit_marks.reader_rules(self.input.org, top, op="knowledge.search"),
            )
        if proofs is not None:
            await proofs.check()
        if marked is not None:
            top = hit_marks.apply(top, found, marked, order=self.input.order, rules=rules)
            hit_marks.note_lowered(top)
        else:
            for hit in top:
                # Publication checks establish access to this revision, independent of
                # factual review.
                hit.use_guidance = document_guidance(hit.source_class, hit._source_state)
        missed = _missed(self.input, top, skipped=bool(self.skipped), dropped=bool(dropped))
        if self.gaps and missed:
            gaps_app.record_miss(
                op="knowledge.search",
                org=self.input.org,
                namespace=self.input.namespace,
                query=self.input.query,
            )
        output = KnowledgeSearchOutput(
            results=top,
            code_note=mark_notes.once_per_reply(top),
            embedding_model=self.embedder.model_name,
            namespaces_skipped=self.skipped,
            reranked_by=reranked_by,
            stale_dropped=dropped,
            vector_methods=self.vector.vector_methods(),
            vector_index_skipped=[
                VectorIndexSkip(namespace=namespace, reason=reason)
                for namespace, reason in self.vector.vector_index_skipped()
            ],
            lexical_methods=self.lexical.lexical_methods(),
            tie_shortlisted_legs=self.lexical.tie_shortlisted_legs(),
        )
        if self.input.order == "recent":
            # Set, null included, only by a search ordered by date: the answer of a
            # ranked search, which is not paged, carries no such key.
            output.next_cursor = next_cursor
        output._query_vec, output._missed = self.query_vec, missed
        return output


async def _documented(
    input: KnowledgeSearchInput, hits: list[_SearchHit]
) -> dict[Key, PageDocument]:
    """`hit_documents.fill`, then the `discussion` of each hit of a meeting or chat, from
    the kind `fill` read: the rows read, by stored address."""
    found = await hit_documents.fill(input.org, hits)
    await discussion_hits.attach_discussion(
        input.org, hits, include_turns=input.include_turns, narrow=input.narrow_spans
    )
    return found


@dataclasses.dataclass
class CheckedSearch:
    output: KnowledgeSearchOutput
    proofs: SearchProofs | None
    _renderer: _SearchRenderer
    _ordinary: list[tuple[str, list[ChunkHit]]]
    _ordinary_dropped: int
    lost: bool = False
    ordinary_rerank_possible: bool = False
    # The served render's notes; the ordinary fallback swaps in its own.
    held: degradations.Held = dataclasses.field(default_factory=lambda: degradations.hold([]))
    _noted: list[degradations.Entry] = dataclasses.field(init=False)
    _failed: bool = dataclasses.field(default=False, init=False)
    _checking: asyncio.Lock = dataclasses.field(
        default_factory=asyncio.Lock, init=False, repr=False
    )

    def __post_init__(self) -> None:
        self._noted = list(self.held.entries)

    @property
    def marked(self) -> bool:
        return self._renderer.marked

    @property
    def metadata_uses_mirrors(self) -> bool:
        """Private routing can change retained metadata after all its hits are displaced."""
        return self.proofs is not None and (
            bool(self.output.reranked_by)
            or self.ordinary_rerank_possible
            or self.output.stale_dropped != self._ordinary_dropped
        )

    async def _fallback(self) -> KnowledgeSearchOutput:
        if self._failed:
            raise LostCorpus()
        if self.proofs is not None:
            source_publication.discard(self.proofs)
            self.proofs, self.lost = None, True
            try:
                self.output, self._noted = await _attempt(
                    self._renderer.render(self._ordinary, self._ordinary_dropped)
                )
            except BaseException:
                self._failed = True
                self.discard()  # nothing of it is served; the caller names the failure
                raise
        return self._served()

    def _served(self) -> KnowledgeSearchOutput:
        # the served render's notes, in place of a discarded render's
        self.held.swap(self._noted)
        return self.output

    def discard(self) -> None:
        """Take the served render's notes back: the caller serves nothing of this search
        until it reads it again."""
        self.held.swap([])

    async def ordinary(self) -> KnowledgeSearchOutput:
        async with self._checking:
            with private_work() if self.marked else nullcontext():
                return await self._fallback()

    async def current(self) -> KnowledgeSearchOutput:
        """Return the renewed reply, rebuilding one ordinary fallback after access loss."""
        async with self._checking:
            with private_work() if self.marked else nullcontext():
                if self._failed:
                    raise LostCorpus()
                if self.proofs is not None:
                    try:
                        await self.proofs.check()
                    except LostCorpus:
                        return await self._fallback()
                return self._served()


@dataclasses.dataclass(frozen=True)
class SearchRequest:
    input: KnowledgeSearchInput
    namespaces: tuple[str, ...]
    skipped: tuple[str, ...]
    # Whether each hit gets its document's title, link and date and its `synced_from`
    # (`hit_documents`). A caller that serves no hit turns it off: the search then
    # reads no document.
    document_fields: bool = True
    # The position the request's `cursor` names; None for a first page.
    after: Position | None = None
    # Whether a search that answers nothing records a miss. Off for a pass the search
    # runs for itself, such as the glossary's, and for a search whose caller judges the
    # miss on its own answer (`KnowledgeSearchOutput.missed`).
    gaps: bool = True
    # The query's vector, when a pass reuses its search's instead of embedding its own.
    query_vec: tuple[float, ...] = ()


async def handle_knowledge_search(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
    if input.include_hidden:  # before any read
        document_rules.require_person("include_hidden")
    # Under the Postgres authority every ClickHouse read below counts on one of the org's
    # scan slots, as a memory search's do.
    with scan_slots.counting(input.org):
        return await _knowledge_search(input)


async def _knowledge_search(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
    if input.known_as_of is not None:
        from server.knowledge.app import past_time

        return await past_time.search_past(input)
    if input.glossary:
        from server.knowledge.app import glossary_search

        output = await glossary_search.search(
            input, functools.partial(_ordinary_search, gaps=False)
        )
    else:
        output = await _ordinary_search(input)
    # on the reply, not the render: a checked search can render again, and the glossary
    # adds and drops hits
    request_work.note_served_hits(hit_marks.served_key(hit) for hit in output.results)
    return output


async def _ordinary_search(
    input: KnowledgeSearchInput, *, gaps: bool = True
) -> KnowledgeSearchOutput:
    if input.live_sources:
        return await _search_with_live_sources(input)  # records no miss (`_missed`)
    checked = await checked_knowledge_search(input, gaps=gaps)
    source_publication.retain(checked.proofs)
    return checked.output


def _check_live_request(input: KnowledgeSearchInput) -> None:
    """Refuse what the live search cannot honour beside `live_sources`: a query over
    1,000 characters, a filter on stored chunks, or one source named twice, as `@me`
    and by its personal collection's name."""
    from server.auth.context import current_auth
    from server.auth.gateway import personal_namespace

    if len(input.query) > 1000:
        raise ValidationError("live_sources takes a query of at most 1,000 characters")
    for name in _STORED_CHUNK_FILTERS:
        if _narrows(input, name):
            raise ValidationError(
                f"live_sources cannot be combined with {name}: a live source is not filtered by it"
            )
    auth = current_auth()
    named: set[tuple[str, str]] = set()
    for ref in input.live_sources:
        try:
            namespace = personal_namespace(auth, input.org, ref.namespace)
        except ValueError:
            namespace = ref.namespace  # `@me` from no end user names no collection
        if (namespace, ref.name) in named:
            raise ValidationError(
                "live_sources names a source more than once: `@me` is the caller's "
                "personal collection"
            )
        named.add((namespace, ref.name))


async def _search_with_live_sources(input: KnowledgeSearchInput) -> KnowledgeSearchOutput:
    """The indexed search and, beside it, a live search of the sources the request
    names, over the namespaces the request reads. The answer's `live` section holds
    their hits and one outcome per source; an indexed search that fails or is cancelled
    cancels and joins the live one."""
    from server.knowledge.app.source_access import prepare

    _check_live_request(input)
    request = await resolve_search(input)
    task = asyncio.create_task(
        live_search.search(
            input.org,
            list(request.namespaces),
            input.query,
            top_k=input.top_k,
            selection=[(ref.namespace, ref.name) for ref in input.live_sources],
        ),
        name="knowledge.search.live",
    )
    try:
        plan = await prepare(request.input.org, list(request.namespaces))
        checked = await run_checked_search(request, plan)
        source_publication.retain(checked.proofs)
        found = await task
        with private_work() if request_work.mirror_marked() else nullcontext():
            found = await live_search.publish(found)
        return checked.output.model_copy(update={"live": _live_section(found)})
    finally:
        if not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


def _live_section(found: live_search.LiveResult | None) -> KnowledgeLiveResults:
    """The wire form of a named live search: its hits in source order, each under the
    names the request gave its source, and the outcomes."""
    if found is None or found.outcomes is None:
        raise RuntimeError("a named live search answers its outcomes")
    return KnowledgeLiveResults(
        results=[
            KnowledgeLiveHit(
                id=hit.id,
                title=hit.title,
                url=hit.url,
                provider=hit.provider,
                content=hit.content,
                source=LiveSourceRef(namespace=part.named[0], name=part.named[1]),
            )
            for part in found.contributions
            if part.named is not None
            for hit in part.hits
        ],
        sources=[LiveSourceOutcome(**dataclasses.asdict(outcome)) for outcome in found.outcomes],
        reason=found.reason,
    )


async def shared_passages(org: str, namespace: str, query: str, top_k: int) -> list[ChunkHit]:
    """The passages of the namespace's shared documents that answer `query`, of the
    `top_k` that rank first: the vector, BM25 and exact-key legs fused, each reading
    only chunks of documents written for no one user, and each hit one its source's head
    serves. A passage answers by the rule that keeps a search from being recorded as a
    miss (`_missed`): it is as close as `_close`, or an exact-key match. A read made
    for the namespace and not for a caller: it records no miss and no receipt."""
    from server.knowledge.app import bm25 as knowledge_bm25
    from server.knowledge.app import pg_serving
    from server.knowledge.app.search import HybridSearchQuery
    from server.knowledge.app.search_legs import collect
    from server.knowledge.domain.exact_keys import query_keys

    embedder = get_embedder()
    base = HybridSearchQuery(
        org=org,
        namespaces=(namespace,),
        embedding_model=embedder.model_name,
        query_vec=await embedder.embed(query),
        top_k=top_k,
        tokens=knowledge_bm25.tokenize(query),
        keys=query_keys(query),
        shared_only=True,
    )

    captured: list[LegPools] = []

    async def fetch(width: int) -> list[ChunkHit]:
        legs = await collect(dataclasses.replace(base, top_k=width), "hybrid", lexical_weight=1.0)
        captured[:] = [legs]
        return await legs.ranked()

    hits, _ = await pg_serving.served_search(org, fetch, top_k)
    hits, _ = await captured[0].read(hits, functools.partial(pg_serving.keep_served_chunks, org))
    close = _close()
    return [h for h in hits[:top_k] if 1.0 - h.distance >= close or h.keys_matched]


async def resolve_search(input: KnowledgeSearchInput) -> SearchRequest:
    from server.auth.context import current_auth
    from server.auth.gateway import is_end_user

    date_range(input.since, input.until)  # refuses `until` earlier than `since`
    if input.cursor is not None:
        search_cursor.check_order(input.order)
    from server.knowledge.app import bm25 as knowledge_bm25

    tokens = knowledge_bm25.tokenize(input.query)
    if input.match == "all":
        check_every_token(tokens)
    if input.order == "recent":
        check_recent(
            search_mode=input.search_mode,
            rerank=input.rerank,
            narrow_spans=input.narrow_spans,
            tokens=tokens,
            contains=input.contains,
        )
    input = input.model_copy(deep=True)
    if is_end_user(current_auth()) and "namespace_scope" not in input.model_fields_set:
        # An end user's search reads what it names (`namespaces`), not every
        # collection the user reaches: another agent's files stay out of it.
        input = input.model_copy(update={"namespace_scope": "this"})
    # Refused before any read. The cursor names a position only: the namespaces below
    # come from the token on every page.
    after = None
    if input.cursor is not None:
        after = search_cursor.decode(input.cursor, _cursor_digest(input))

    skipped: list[str] = []
    if input.namespaces:
        namespaces = await readable_namespaces(input.org, input.namespace, input.namespaces)
    else:
        namespaces, skipped = await namespaces_to_search(
            input.org,
            input.namespace,
            input.namespace_scope,
            cap=settings.knowledge_search_max_namespaces,
            kinds=settings.knowledge_search_fanout_kinds,
        )
    return SearchRequest(input, tuple(namespaces), tuple(skipped), after=after)


async def checked_knowledge_search(
    input: KnowledgeSearchInput, *, gaps: bool = True
) -> CheckedSearch:
    from server.knowledge.app.source_access import prepare

    request = dataclasses.replace(await resolve_search(input), gaps=gaps)
    plan = await prepare(request.input.org, list(request.namespaces))
    return await run_checked_search(request, plan)


async def run_checked_search(request: SearchRequest, plan: ReadPlan) -> CheckedSearch:
    if request.input.org != plan.org:
        raise ValueError("document read scope changed")
    # The search's reads count on the org's scan slots for the ops that search documents
    # without the knowledge.search op (loom_search, memory.ask, source passages).
    with private_work() if plan.marked else nullcontext(), scan_slots.counting(plan.org):
        return await _run_search(request, plan)


async def _run_search(request: SearchRequest, plan: ReadPlan) -> CheckedSearch:
    from server.knowledge.app.source_search_passes import SearchPasses
    from server.observability.otel import traced

    input = request.input
    namespaces, skipped = list(request.namespaces), list(request.skipped)
    checked = SearchPasses(plan) if plan.marked else None
    embedder = get_embedder()
    # A search ordered by date embeds nothing and takes no reranker, the deployment's
    # default included: its statement reads no vector and its page is in date order.
    recent = input.order == "recent"
    query_vec: list[float] = list(request.query_vec)
    if not recent and not query_vec:
        # Bound embedding as in memory search so a stalled provider releases the request.
        with traced("embed.compute.query", model=embedder.model_name):
            query_vec = await bounded_embed(embedder, input.query)
    endpoint = "" if recent else _rerank_endpoint(input)
    pool = _rerank_pool(endpoint)
    dropped = _Dropped()
    search = _namespaces_search(
        input, embedder, query_vec, pool, dropped, checked=checked, after=request.after
    )
    proofs: SearchProofs | None = None
    with vector_index_read.reporting() as vector, lexical_leg.reporting() as lexical:
        if checked is not None:
            results_per_ns, ordinary, ordinary_dropped = await _search_marked(
                input, namespaces, search, checked, dropped
            )
            proofs = checked.proofs if checked.proofs.mirrored else None
        else:
            results_per_ns = await _search_private_first(input, namespaces, search)
            ordinary, ordinary_dropped = results_per_ns, dropped.count
    if checked is not None and recent:
        # The fused list is cut at the leg's width, like each pass behind it.
        cut = sum(len(hits) for _, hits in results_per_ns) >= input.top_k * 3
        dropped.served = dropped.ordinary.with_mirrored(checked.mirrored_through(), cut=cut)
    renderer = _SearchRenderer(
        input,
        embedder,
        query_vec,
        endpoint,
        pool,
        skipped,
        plan.marked,
        request.document_fields,
        dropped.ordinary,
        vector,
        lexical,
        gaps=request.gaps,
    )
    lost = False
    try:
        output, noted = await _attempt(
            renderer.render(results_per_ns, dropped.count, proofs, dropped.served)
        )
    except LostCorpus:
        output, noted = await _attempt(renderer.render(ordinary, ordinary_dropped))
        proofs, lost = None, True
    return CheckedSearch(
        output,
        proofs,
        renderer,
        ordinary,
        ordinary_dropped,
        lost=lost,
        ordinary_rerank_possible=bool(endpoint) and sum(len(hits) for _, hits in ordinary) > 1,
        held=degradations.hold(noted),
    )


async def _attempt(
    render: Awaitable[KnowledgeSearchOutput],
) -> tuple[KnowledgeSearchOutput, list[degradations.Entry]]:
    """A render's answer and the notes it took, as its scoped list stands (with its held
    groups and `unkeepable` mark). A render that raises, one that lost a mirrored
    document among them, takes its notes with it: a rerank or span fallback of an answer
    not served must not be named."""
    with degradations.scoped() as noted:
        output = await render
    return output, noted


# The fields that narrow a knowledge.search to part of the namespace's documents.
# `tags_every` is not one: it narrows only a search that names `tags`.
_HARD_FILTERS = (
    "tags",
    "since_seconds",
    "since",
    "until",
    "namespaces",
    "uri_prefix",
    "session_ids",
    "source_classes",
    "formats",
    "block_types",
    "match",
    "contains",
)

# The filters a live source cannot honour. `namespaces` is not one: it is how a request
# names the collection a source is in.
_STORED_CHUNK_FILTERS = tuple(f for f in _HARD_FILTERS if f != "namespaces")


def _narrows(input: KnowledgeSearchInput, name: str) -> bool:
    """Whether the request sets the hard filter `name`. A literal is set whatever its
    text: `-` is a string to find, where `gaps_app.filtered` reads it as an unset
    identity field."""
    if name == "contains":
        return input.contains is not None
    return gaps_app.filtered(input, (name,))


def _missed(
    input: KnowledgeSearchInput, top: list[_SearchHit], *, skipped: bool, dropped: bool
) -> bool:
    """No hit answers an unfiltered query: none as close as the noise filter's threshold,
    none an exact-key match, and in lexical mode none at all (its hits are BM25's,
    whatever their cosine). A fan-out that stopped short, or hits the authority dropped,
    is no gap, and neither is a request that names live sources: what they answer is
    not stored. A later page of a search ordered by date is no gap either: its first
    page held the hits."""
    if not settings.knowledge_gaps_enabled or skipped or dropped or input.live_sources:
        return False
    if input.cursor is not None:
        return False
    if any(_narrows(input, name) for name in _HARD_FILTERS):
        return False
    if input.search_mode == "lexical" and top:
        return False
    return not any(h.similarity >= _close() or h.keys_matched for h in top)


def noise_last(hits: list[_SearchHit]) -> list[_SearchHit]:
    """`hits` with the noise sections moved below the last hit close to the query
    (`_close`): every hit ranked above that one, close or not, comes before them, and
    every other hit keeps its order. A query about the noise itself still finds it when
    no close hit ranks below it. As given when `knowledge_noise_filter` is off."""
    if not settings.knowledge_noise_filter:
        return hits
    close = _close()
    last = max((i for i, h in enumerate(hits) if not h.noise and h.similarity >= close), default=-1)
    head = hits[: last + 1]
    return [h for h in head if not h.noise] + [h for h in head if h.noise] + hits[last + 1 :]


def not_noise() -> Callable[[Any], bool] | None:
    """The predicate that drops noise sections from what an agent is handed unasked
    (context.pack, memory.stack); None, keeping every hit, with the filter off."""
    return (lambda h: not h.noise) if settings.knowledge_noise_filter else None


def _close() -> float:
    """The similarity of a hit that answers the query: `PRIVATE_HIT_THRESHOLD`, or the
    embedder's calibrated noise floor where unrelated text scores higher."""
    from server.memory.app.embedder_calibration import effective_noise_floor

    return max(PRIVATE_HIT_THRESHOLD, effective_noise_floor(PRIVATE_HIT_THRESHOLD))


def _rerank_endpoint(input: KnowledgeSearchInput) -> str:
    """The reranker this call uses: the request's, else the deployment default; '' for
    none ("none" turns the default off). An LLM-free read reranks only as its request
    names, and never with the builtin LLM reranker; a default that is not a reranker a
    request may name (a URL, an unconfigured name, Cohere behind a gateway) is none."""
    from server.core.llm_free import reads_llm_free
    from server.memory.domain.rerank_names import BUILTIN_OPENAI, check_rerank_name

    endpoint = input.rerank
    if not endpoint and not reads_llm_free():
        try:
            endpoint = check_rerank_name(settings.knowledge_search_rerank_default)
        except ValueError as e:
            if _BAD_DEFAULT_LOGGED.first(settings.knowledge_search_rerank_default):
                log.warning("knowledge_search_rerank_default is not used: %s", e)
            endpoint = ""
    if endpoint == "none" or (endpoint.startswith(BUILTIN_OPENAI) and reads_llm_free()):
        return ""
    return endpoint


def _rerank_pool(endpoint: str) -> int:
    """The fused hits the reranker `endpoint` reorders; 0 with no reranker."""
    return settings.knowledge_search_rerank_top if endpoint else 0


async def _rerank(
    endpoint: str,
    query: str,
    hits: list[_SearchHit],
    top: int,
) -> tuple[list[_SearchHit], bool]:
    """The first `top` fused hits in the reranker's order, the rest after it, and
    whether the reranker produced the order. Each candidate shows the chunk's context
    (title, description, breadcrumb) before its text. A held or refused model call fails
    the search; on a timeout, or any other failure (the rerank service hands back its
    input), the fused order is kept."""
    from server.memory.app.rerank import RerankCandidate, rerank

    chars = settings.knowledge_search_rerank_excerpt_chars
    head, tail = hits[:top], hits[top:]
    candidates = []
    for i, h in enumerate(head):
        # At most half the excerpt is context: a long description must not crowd out
        # the chunk's own text, or every chunk of a document reads the same.
        context = h._context[: chars // 2]
        text = embedding_text(context, h.content)
        candidates.append(
            RerankCandidate(
                memory_key=str(i),
                namespace="",
                content_excerpt=text[:chars],
                memory_type="document",
                similarity=h.similarity,
            )
        )
    try:
        # A slow provider costs the page its rerank, never the search its answer.
        async with asyncio.timeout(settings.knowledge_search_rerank_timeout_s):
            ordered = await rerank(
                endpoint=endpoint,
                prompt_template="",
                query=query,
                candidates=candidates,
                excerpt_chars=chars,
            )
    except TimeoutError as e:
        # The search's own deadline, not the provider's failure: no health record.
        degradations.partial("rerank", "input_order_kept", e)
        log.info("knowledge.search rerank cut at %ss", settings.knowledge_search_rerank_timeout_s)
        return hits, False
    # The service hands back its input on a failure, or an order it could not read in
    # input order: either way no reranker ordered the page.
    if [c.memory_key for c in ordered] == [c.memory_key for c in candidates]:
        return hits, False
    return [head[int(c.memory_key)] for c in ordered] + tail, True


@dataclasses.dataclass
class _Dropped:
    """The candidates a search dropped as not served (`pg_serving`). For a search
    ordered by date it also records where the page's reads stopped: the ordinary pass
    alone, and what is served."""

    count: int = 0
    ordinary: PageEdge = _READ_TO_THE_END
    served: PageEdge = _READ_TO_THE_END


def _cursor_digest(input: KnowledgeSearchInput) -> str:
    """The digest a cursor of this request carries: the query's tokens, the scope the
    request names and every filter on the stored chunks. `top_k` and `live_sources` are
    not in it: a later page may change its size and leave the live sources out."""
    from server.knowledge.app import bm25 as knowledge_bm25

    scope = ("org", "namespace", "namespace_scope", "namespaces")
    filters = ("tags", "tags_every", "since_seconds", "since", "until", "uri_prefix")
    kinds = ("session_ids", "source_classes", "formats", "block_types")
    # In the digest only when the request sets one, so a cursor of a request that sets
    # neither reads the same on a build without these fields.
    exact = tuple(name for name in ("match", "contains") if _narrows(input, name))
    exact += ("include_hidden",) if input.include_hidden else ()
    return filters_digest(
        {
            "tokens": knowledge_bm25.tokenize(input.query),
            **{name: getattr(input, name) for name in (*scope, *filters, *kinds, *exact)},
        }
    )


def _position(hit: _SearchHit) -> Position:
    """A served hit's place in a search ordered by date, under the namespace and address
    it is served at: the row of the chunk it serves, or for a mirrored copy the place of
    every copy of that address and second."""
    if hit._stored_at is not None:
        return copy_position(hit._dated_at, hit.namespace, hit.source_uri)
    return newest_first(hit._dated_at, hit.namespace, hit.source_uri, hit._doc_version)


def _page(
    input: KnowledgeSearchInput, hits: list[_SearchHit], edge: PageEdge
) -> tuple[list[_SearchHit], str | None]:
    """The `top_k` hits served and, for a search ordered by date, the cursor of the next
    page (`search_cursor.cut_page`); None when no document follows, and in relevance
    order."""
    if input.order != "recent":
        return hits[: input.top_k], None
    top, position = search_cursor.cut_page(hits, input.top_k, edge, _position)
    if position is None:
        return top, None
    return top, search_cursor.encode(position, _cursor_digest(input))


async def _unanswered(org: str, legs: LegPools, hits: list[ChunkHit]) -> list[ChunkHit]:
    """`hits` of a later page without the documents an earlier page answered: those
    that hold a matching version the head check serves at or before the position
    (`search.answered_before`). The leg's pool loses them too, so none shadows a
    mirrored copy. `hits` as given on a first page."""
    from server.knowledge.app import pg_serving
    from server.knowledge.app.search import answered_before

    addresses = list(dict.fromkeys((h.namespace, h.source_uri) for h in hits))
    earlier = await answered_before(legs.query, addresses)
    if not earlier:
        return hits
    served, _gone = await pg_serving.keep_served(org, earlier)
    answered = {(h.namespace, h.source_uri) for h in served}
    legs.pools = {
        leg: [h for h in pool if (h.namespace, h.source_uri) not in answered]
        for leg, pool in legs.pools.items()
    }
    return [h for h in hits if (h.namespace, h.source_uri) not in answered]


def page_rows(input: KnowledgeSearchInput, pool: int) -> int:
    """The rows a search asks its legs for. Collapsing sections folds sibling chunks
    after the statement: ask for more, so the page still fills. `pool` is a reranker's
    head when one applies (0 when none does): the legs fetch at least that many, not
    that many times three."""
    if input.order == "recent":
        # One row per document version comes back and one hit per document is served:
        # three times the page leaves room for the versions the head check drops and
        # for a document's other live versions.
        return input.top_k * 3
    return max(input.top_k * 3 if input.collapse_sections else input.top_k, pool)


def default_vector_leg_rows(org: str, namespace: str) -> int:
    """The rows the vector leg of a search of the namespace is asked for when the
    request sets no field but its query: the page of `page_rows`, with the reranker
    this caller's search takes, as a hybrid search widens its fused legs."""
    from server.knowledge.app.search_legs import fused_rows

    asked = KnowledgeSearchInput(org=org, namespace=namespace, query="")
    return fused_rows(page_rows(asked, _rerank_pool(_rerank_endpoint(asked))))


def _namespaces_search(
    input: KnowledgeSearchInput,
    embedder: Embedder,
    query_vec: list[float],
    pool: int,
    dropped: _Dropped,
    *,
    checked: SearchPasses | None = None,
    after: Position | None = None,
) -> Callable[[list[str]], Awaitable[list[tuple[str, list[ChunkHit]]]]]:
    """A search over several namespaces in the requested mode, one statement per leg
    whatever their number: the vector leg alone (semantic), the lexical leg alone
    (lexical), or in hybrid mode the vector, lexical and exact-key legs fused. The hits
    come back grouped per namespace, each one its source's head serves
    (`pg_serving.served_search`), and what is left out is counted in `dropped`. A fused
    search reads the rows of its lexical hits after that check, for the hits of the page
    alone (`LegPools.read`). A search ordered by date reads after the position `after`,
    the one its cursor names, and records in `dropped` where its order statement
    stopped."""
    from server.knowledge.app import bm25 as knowledge_bm25
    from server.knowledge.app import pg_serving
    from server.knowledge.app.search import HybridSearchQuery
    from server.knowledge.app.search_legs import collect
    from server.knowledge.domain.exact_keys import query_keys

    words = knowledge_bm25.tokenize(input.query)
    tokens = words if input.search_mode != "semantic" else []
    # The exact-key leg runs in hybrid mode, fused with the other two.
    keys = query_keys(input.query) if input.search_mode == "hybrid" else []

    page_k = page_rows(input, pool)
    recent = input.order == "recent"
    dated = date_range(input.since, input.until)

    async def _ranked(namespaces: list[str], top_k: int) -> LegPools:
        base = HybridSearchQuery(
            org=input.org,
            namespaces=tuple(namespaces),
            embedding_model=embedder.model_name,
            query_vec=query_vec,
            top_k=top_k,
            tags=list(input.tags or []),
            tags_every=input.tags_every,
            since_seconds=input.since_seconds,
            dated=dated,
            uri_prefixes=list(input.uri_prefix or []),
            session_ids=list(input.session_ids),
            source_classes=list(input.source_classes),
            formats=list(input.formats),
            block_types=list(input.block_types),
            every_token=words if input.match == "all" else [],
            contains=input.contains or "",
            tokens=tokens,
            keys=keys,
            recent=recent,
            after=after if recent else None,
            brute_force=input.brute_force,
            include_hidden=input.include_hidden,
        )
        return await collect(
            base,
            input.search_mode,
            lexical_weight=input.lexical_weight,
            # The pass over a namespace's assigned sources ranks the pools again.
            pooled_rows=checked is not None,
        )

    async def _search(namespaces: list[str]) -> list[tuple[str, list[ChunkHit]]]:
        captured: list[LegPools] = []

        async def fetch(top_k: int) -> list[ChunkHit]:
            legs = await _ranked(namespaces, top_k)
            captured[:] = [legs]
            return await legs.ranked()

        hits, gone = await pg_serving.served_search(input.org, fetch, page_k, by_date=recent)
        # The rows of the fused page's lexical hits, read once the rule has judged it.
        hits, late = await captured[0].read(
            hits, functools.partial(pg_serving.keep_served_chunks, input.org)
        )
        dropped.count += gone + late
        if recent:
            hits = await _unanswered(input.org, captured[0], hits)
            cut_at = captured[0].cut_at
            dropped.ordinary = dropped.served = PageEdge(more=cut_at is not None, resume=cut_at)
        if checked is not None:
            legs = captured[0]
            serving, fallback = await legs.serving(hits)
            dropped.count += len(hits) - len(fallback)
            hits = fallback
            await checked.collect(
                legs.query,
                serving,
                legs=tuple(legs.pools),
                fallback=hits,
                top_k=page_k,
                lexical_weight=input.lexical_weight,
            )
        by_ns: dict[str, list[ChunkHit]] = {}
        for hit in hits:
            by_ns.setdefault(hit.namespace, []).append(hit)
        return list(by_ns.items())

    return _search


async def _search_marked(
    input: KnowledgeSearchInput,
    namespaces: list[str],
    search: Callable[[list[str]], Awaitable[list[tuple[str, list[ChunkHit]]]]],
    checked: SearchPasses,
    dropped: _Dropped,
) -> tuple[list[tuple[str, list[ChunkHit]]], list[tuple[str, list[ChunkHit]]], int]:
    from server.core.ch import set_query_tag
    from server.core.vectors.private_first import best_similarity, private_first_passes

    possible = [namespaces]
    # A search ordered by date has no similarity to end a private pass on: one pass.
    if input.namespace_scope == "all_mine" and len(namespaces) > 1 and input.order != "recent":
        visibility = await namespace_visibility.visibility_map(input.org, namespaces)
        split = private_first_passes(input.namespace, namespaces, visibility)
        if split is not None:
            possible = [names for names in split if names]
    counts = []
    set_query_tag("knowledge.mirror.search_passes")
    for names in possible:
        before = dropped.count
        await search(names)
        counts.append(dropped.count - before)

    def selected(
        passes: list[list[RankedHit]],
    ) -> tuple[list[tuple[str, list[ChunkHit]]], int, int]:
        if len(passes) > 1:
            first = [(item.chunk.namespace, [item.chunk]) for item in passes[0]]
            if best_similarity(first, not_noise()) >= PRIVATE_HIT_THRESHOLD:
                passes = passes[:1]
        by_ns: dict[str, list[ChunkHit]] = {}
        for pool in passes:
            for item in pool:
                by_ns.setdefault(item.chunk.namespace, []).append(item.chunk)
        return list(by_ns.items()), sum(counts[: len(passes)]), len(passes)

    finished = await checked.finish()
    final, dropped.count, used = selected(finished)
    checked.restrict_proofs(finished[:used])
    ordinary, ordinary_dropped, _ = selected(checked.ordinary())
    return final, ordinary, ordinary_dropped


async def _search_private_first(
    input: KnowledgeSearchInput,
    namespaces: list[str],
    search: Callable[[list[str]], Awaitable[list[tuple[str, list[ChunkHit]]]]],
) -> list[tuple[str, list[ChunkHit]]]:
    from server.observability.otel import traced

    return await search_private_first(
        input.namespace,
        namespaces,
        search,
        # A search ordered by date has no similarity to end a private pass on: one pass.
        visibility=(
            functools.partial(namespace_visibility.visibility_map, input.org)
            if input.namespace_scope == "all_mine" and input.order != "recent"
            else None
        ),
        threshold=PRIVATE_HIT_THRESHOLD,
        # A noise section near the query does not stand in for the public documents.
        may_end=not_noise(),
        span=functools.partial(traced, "ch.query.chunks", top_k=input.top_k),
    )


def _as_search_hits(results_per_ns: list[tuple[str, list[ChunkHit]]]) -> list[_SearchHit]:
    all_hits: list[_SearchHit] = []
    for ns, hits in results_per_ns:
        for h in hits:
            # The revision this search read, for a receipt of a hit the answer keeps.
            note_document(ns, h.source_uri, revision=h.revision, doc_version=h.doc_version)
            hit = _SearchHit(
                source_uri=h.source_uri,
                chunk_idx=h.chunk_idx,
                content=h.content,
                tags=h.tags,
                distance=h.distance,
                similarity=1.0 - h.distance,
                namespace=ns,
                ingested_at=h.ingested_at,
                section_path=list(h.section_path),
                section=h.section,
                lexical_score=h.lexical_score,
                # semantic-only hits rank by similarity; fused / lexical
                # hits carry the score their leg or the fusion assigned
                score=h.score if h.score else (1.0 - h.distance),
                agent=h.agent,
                session_id=h.session_id,
                source_class=h.source_class,
                revision=h.revision,
                format=h.format,
                block_type=h.block_type,
                locator=h.locator,
                keys_matched=list(h.keys_matched),
                noise=h.noise,
                hidden=h.hidden,
            )
            hit._context = h.context  # per hit: two versions of one chunk carry their own
            hit._stored_at = h.stored_at
            hit._char_start = h.char_start
            hit._dated_at = h.dated_at
            hit._doc_version = h.doc_version
            all_hits.append(hit)
    return all_hits


def _newest_first(pages: list[list[_SearchHit]]) -> list[_SearchHit]:
    """One hit per document, newest first, of a search ordered by date. Each of `pages`
    is one namespace's hits in the order their statement gave them, so they are merged
    on the statement's key, not sorted again. A document's first hit is kept: the first
    matching chunk of the version dated latest among those the head check left in, which
    is not always the one written last where a document holds several live versions.
    Each live version took a row of the statement's page, so fewer than `top_k`
    documents can come out of a full page. Each is marked as unscored
    (`UNSCORED_SOURCE`)."""
    seen: set[tuple[str, str]] = set()
    out: list[_SearchHit] = []
    for hit in heapq.merge(*pages, key=_position, reverse=True):
        if (address := (hit.namespace, hit.source_uri)) not in seen:
            seen.add(address)
            hit.source = UNSCORED_SOURCE
            out.append(hit)
    return out


async def _narrow_spans(
    embedder: Embedder,
    query_vec: list[float],
    top: list[_SearchHit],
    *,
    proofs: SearchProofs | None = None,
) -> None:
    """The sentence window nearest the query, per hit, from one batched embed over every
    returned chunk's windows. Fail-open."""
    from server.observability.otel import traced

    try:
        from server.memory.app.spans import best_spans

        many = getattr(embedder, "embed_many", None)

        async def _embed_one(text: str) -> list[float]:
            if proofs is not None:
                await proofs.check()
            vector = await embedder.embed(text)
            if proofs is not None:
                await proofs.check()
            return vector

        async def _embed_many(texts: list[str]) -> list[list[float]]:
            if many is not None:
                if proofs is not None:
                    await proofs.check()
                vectors = list(await many(texts))
                if proofs is not None:
                    await proofs.check()
                return vectors
            return [await _embed_one(text) for text in texts]

        with traced("embed.compute.spans", n=len(top)):
            spans = await best_spans(query_vec, [h.content for h in top], _embed_many)
        for hit, sp in zip(top, spans, strict=False):
            if sp is not None:
                hit.span, hit.span_start, hit.span_end = sp.text, sp.start, sp.end
                hit.span_similarity = sp.similarity
    except LostCorpus:
        raise
    except Exception as e:  # noqa: BLE001 — the chunk is still the answer
        degradations.partial("knowledge", "spans_unnarrowed", e)
        log.debug("knowledge.search span narrowing skipped: %s", e)


def _collapse_by_section(hits: list[_SearchHit]) -> list[_SearchHit]:
    """One hit per (namespace, document, section), best-ranked first, with the
    number of folded siblings on the survivor. Hits with no section path are
    left alone: a headless document's windows are distinct units."""
    seen: dict[tuple[str, str, tuple[str, ...]], _SearchHit] = {}
    out: list[_SearchHit] = []
    for h in hits:
        if not h.section_path:
            out.append(h)
            continue
        key = (h.namespace, h.source_uri, tuple(h.section_path))
        survivor = seen.get(key)
        if survivor is None:
            seen[key] = h
            out.append(h)
        else:
            survivor.siblings_folded += 1
    return out
