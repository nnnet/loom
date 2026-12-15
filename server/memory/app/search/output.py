"""The memory.search response: shaping the served hits, the output model, its
side channels (page handle, pending extraction, trace log, scratchpad), and
serving a parked page."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from contextlib import nullcontext
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, cast

from server.core.ch import get_client, sequential_reads
from server.core.errors import ValidationError
from server.embedding import get_embedder
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import READ_SCOPE_KEY, stored_read_scope
from server.memory.api.models_identity import IdentityEntry
from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput, _MemorySearchHit
from server.memory.app.search import pg_validation, taken_up, term_leg
from server.memory.app.search.context import SearchContext, entities_for
from server.memory.app.search.evidence import _decorate_hits
from server.memory.app.search.guidance import attach_search_guidance, hit_in_read_scope
from server.memory.app.search.knobs import _ground_relative_excerpts_enabled
from server.memory.app.search.payload import (
    _apply_bodies,
    _expand_source_bodies,
    _expand_unit_bodies,
    _fill_hit_tags,
    _fill_optional_hit_fields,
    _resolve_relative_words,
)
from server.memory.app.search.request import apply_explain_default
from server.memory.app.search.review_filter import enforce_reviewed_only
from server.memory.app.search.scope import _SearchRun
from server.memory.app.search.scoring import _score_explanation
from server.memory.app.search.shared_definitions import withheld_definition_flags
from server.memory.app.search.telemetry import (
    _actual_work_payload,
    _disclose_and_expose,
    _schedule_trace_log,
)
from server.memory.app.search.tiers import (
    _apply_min_body_chars,
    _prepend_anchor,
    _prepend_recent,
)
from server.memory.app.search_tag_filter import tagged_row_hit
from server.memory.app.upstream import RowRef, notes_for_rows, upstream_flag
from server.memory.domain import code_change
from server.memory.domain.context_block import keeps_served_place
from server.memory.domain.cut_mark import marked
from server.memory.domain.memory_kinds import kind_tags, of_kind, serve_kinds_first
from server.memory.domain.search_types import is_shared_row
from server.memory.store.entities import RowEntities, row_entities
from server.observability import degradations as _degradations
from server.settings import settings

if TYPE_CHECKING:
    from server.memory.domain.retrieval_calibration import RetrievalCalibration

log = logging.getLogger(__package__)


async def _serve_parked_page(input: MemorySearchInput) -> MemorySearchOutput:
    """`page=<handle>` serves the next slice of a ranked tail an
    earlier call parked. No retrieval runs; the list is read by (org,
    namespace, blob_key) from loom.context_blobs, sliced at the handle's
    offset, and the response carries the handle for the slice after. An
    unknown or expired handle answers an empty page with `abstain_code=
    "page_expired"` — the caller re-runs the search, it does not retry."""
    from server.memory.app import search_pages as _pages

    parsed = _pages.parse_handle(input.page)
    embedder_name = ""
    try:
        embedder_name = str(getattr(get_embedder(), "model_name", "") or "")
    except Exception:  # noqa: BLE001 — only the model label goes blank
        pass
    empty = MemorySearchOutput(
        results=[],
        embedding_model=embedder_name,
        abstain=True,
        abstain_code="page_expired",
        abstain_reason=(
            "page handle is unknown, not yet flushed, or has expired; run the search again"
        ),
    )
    if parsed is None:
        return empty
    blob_key, offset = parsed
    # The handle was minted milliseconds ago by an insert that may not have reached this
    # replica yet: read it with sequential consistency, as the evidence readers do, or page
    # three of a quick walk can read "expired".
    from server.memory.store import read_your_writes_enabled

    _scope = sequential_reads() if read_your_writes_enabled() else nullcontext()
    with _scope:
        payload = await _pages.load_page(
            get_client(), org=input.org, namespace=input.namespace, blob_key=blob_key
        )
    # A cursor parked before the first page's scope was kept cannot prove its writer scope
    # or its first-page rows: it expires rather than count rows the caller may not read.
    # A page marked `replay` holds today's rows filtered by a date, which no search serves.
    if payload is None or "first_page_scope" not in payload or payload.get("replay"):
        return empty
    if input.reviewed_only and not payload.get("reviewed_only"):
        # The parked tail was ranked from unreviewed rows too: it cannot be filtered now.
        raise ValidationError(
            "reviewed_only cannot be combined with page: this page was searched without it"
        )
    # The ranking's notes, and the note of a failed head read for the tail.
    _degradations.restore(payload.get("degraded"))
    readable = await _readable_namespaces(input.org, input.namespace, payload)
    hits, nxt, stale_dropped = await _parked_slice(input, payload, offset, readable)
    # Count authorized first-page hits as well as the tail when access changed.
    parked_rows = (payload.get("first_page_scope") or []) + (payload.get("hits") or [])
    same_scope = _same_parked_scope(payload)
    withheld = sum(
        1
        for row in parked_rows
        if row.get("namespace", "") not in readable
        or not hit_in_read_scope(
            row.get("row_identity"),
            allow_unidentified=same_scope and row.get("source") not in (None, "fact", "anchor"),
        )
    )
    # Rows the authority no longer serves stay in it, counted per page in `stale_dropped`;
    # a shared definition withheld since the first page stays in it too, counted nowhere.
    total = len(parked_rows) - withheld if withheld else int(payload.get("candidates_total") or 0)
    # A parked page was serialised without tags unless the first call asked; fill on this
    # call's own switch.
    await _fill_hit_tags(hits, input)
    governed = [h for h in hits if h.governed]
    unit_counts = await _expand_unit_bodies(governed, input)
    # A parked row holds its stored clip: `bodies` shapes it here, as the first page did.
    # A fact or anchor row parked without its tags (by the previous build) cannot be told
    # from a decision or a constraint, so only `none` reaches it.
    _apply_bodies([h for h in hits if _shaped_on_a_page(h, input)], input)
    apply_explain_default(hits, input)
    verdict = _page_verdict(hits, nxt, offset)
    out = MemorySearchOutput(
        results=hits,
        embedding_model=embedder_name,
        candidates_total=total,
        stale_dropped=stale_dropped,
        degraded=_degradations.current(),
        namespaces_searched=[
            ns for ns in payload.get("namespaces_searched") or [input.namespace] if ns in readable
        ],
        namespaces_skipped=[ns for ns in payload.get("namespaces_skipped") or [] if ns in readable],
        page_offset=int(offset),
        next_page=_pages.make_handle(blob_key, nxt) if nxt >= 0 else "",
        bodies_returned=unit_counts[0],
        bodies_elided=unit_counts[1],
        tokens_returned=unit_counts[2],
        abstain=verdict.abstain,
        abstain_code=verdict.abstain_code,
        abstain_reason=verdict.abstain_reason,
        retrieval_risk=verdict.retrieval_risk,
        score_explanation=verdict.score_explanation,
    )
    return out


def _shaped_on_a_page(hit: _MemorySearchHit, input: MemorySearchInput) -> bool:
    """Whether a parked page applies `bodies` to `hit`: every row under `none`; else a
    governed definition, a row parked with its tags, and a row from a table no leg reads
    tags from (a chunk, a digest, a record)."""
    return (
        input.bodies == "none"
        or hit.governed
        or hit._row_tags is not None
        or not tagged_row_hit(hit)
    )


class _PageVerdict(NamedTuple):
    retrieval_risk: Literal["low", "high", "abstain"]
    score_explanation: str
    abstain: bool = False
    abstain_code: Literal["", "no_match"] = ""
    abstain_reason: str = ""


def _page_verdict(hits: list[_MemorySearchHit], nxt: int, offset: int) -> _PageVerdict:
    """A page whose every row is no longer served is not the end while more follow."""
    served = f"parked page served at offset {offset}; no retrieval ran"
    if hits:
        return _PageVerdict(retrieval_risk="low", score_explanation=served)
    if nxt >= 0:
        return _PageVerdict(
            retrieval_risk="high",
            score_explanation=f"{served}; no row of it is served now, pass next_page for the rest",
        )
    return _PageVerdict(
        retrieval_risk="abstain",
        score_explanation=served,
        abstain=True,
        abstain_code="no_match",
        abstain_reason="the parked list is exhausted",
    )


# Fixed, not tuned: a short page's second window checks four rows per missing hit, so
# one parked page is checked in at most two bounded windows.
_REFILL_PER_MISSING_HIT = 4


async def _parked_shared_flags(
    org: str, namespace: str, hits: list[_MemorySearchHit]
) -> list[bool]:
    # Governed hits require the stronger bounded refresh, including source labels.
    ordinary = [(i, hit) for i, hit in enumerate(hits) if not hit.governed]
    checked = await withheld_definition_flags(org, namespace, [hit for _, hit in ordinary])
    flags = {i: flag for (i, _), flag in zip(ordinary, checked, strict=True)}
    return [flags.get(i, False) for i in range(len(hits))]


def _same_parked_scope(payload: dict[str, Any]) -> bool:
    # Identity-less results cannot be re-scoped row by row. Only a page created
    # under these same predicates can supply one to a narrowed caller.
    return payload.get(READ_SCOPE_KEY) == stored_read_scope(request_scope())


async def _parked_slice(
    input: MemorySearchInput, payload: dict[str, Any], offset: int, readable: set[str]
) -> tuple[list[_MemorySearchHit], int, int]:
    """Up to `top_k` readable, still-served hits from `offset`; the next offset (-1 at the
    end) and how many were stale. Checked in two windows at most: `top_k` readable rows,
    then, when the page is still short, `_REFILL_PER_MISSING_HIT` for each hit missing.
    On every page the current checks can withhold inaccessible content."""
    from server.memory.app import search_pages as _pages

    rows = list(payload.get("hits") or [])
    top_k = int(input.top_k)
    # The page's own key decides, whatever this call sends: a filtered search stays filtered.
    reviewed_only = bool(payload.get("reviewed_only"))
    hits: list[_MemorySearchHit] = []
    dropped = 0
    j = offset
    same_scope = _same_parked_scope(payload)
    for refill in (False, True):
        if len(hits) == top_k or j >= len(rows):
            break
        size = _REFILL_PER_MISSING_HIT * (top_k - len(hits)) if refill else top_k
        window: list[tuple[int, _MemorySearchHit]] = []
        while j < len(rows) and len(window) < size:
            hit = _pages.unparked(rows[j]) if rows[j].get("namespace", "") in readable else None
            if hit is not None and hit_in_read_scope(
                hit._row_identity,
                allow_unidentified=same_scope and hit.source not in ("fact", "anchor"),
            ):
                window.append((j, hit))
            j += 1
        window_hits = [h for _, h in window]
        # A source relabelled or gone since page one withholds its definition here too.
        stale, definitions_withheld, refreshed, _ = await asyncio.gather(
            pg_validation.stale_flags(input.org, input.namespace, window_hits),
            _parked_shared_flags(input.org, input.namespace, window_hits),
            term_leg.refresh_parked(
                input.org,
                input.namespace,
                str(payload.get("query") or ""),
                window_hits,
                whole=input.bodies in ("unit", "source"),
                reviewed_only=reviewed_only,
            ),
            _review_window(input, window_hits, reviewed_only),
        )
        if reviewed_only:
            # A row whose review is gone since the page before is dropped as a stale one.
            stale = [
                gone or not hit._reviewed for hit, gone in zip(window_hits, stale, strict=True)
            ]
        # A parked page flags its rows as they are now and keeps their order.
        await flag_upstream(input, [h for h in refreshed if h is not None], move=False)
        current = await attach_search_guidance(
            input,
            [
                h
                for h, stale_hit, withheld_hit in zip(
                    refreshed, stale, definitions_withheld, strict=True
                )
                if h is not None and not stale_hit and not withheld_hit
            ],
            parked=True,
            same_parked_scope=same_scope,
            reviewed_only=reviewed_only,
        )
        current_ids = {id(h) for h in current}
        for (at, _), is_stale, is_withheld, hit in zip(
            window, stale, definitions_withheld, refreshed, strict=True
        ):
            if len(hits) == top_k:
                j = at  # the first row of the next page
                break
            if is_stale or (not is_withheld and hit is not None and id(hit) not in current_ids):
                dropped += 1
            elif not is_withheld and hit is not None:
                hits.append(hit)
    return hits, (j if j < len(rows) else -1), dropped


async def _review_window(
    input: MemorySearchInput, hits: list[_MemorySearchHit], reviewed_only: bool
) -> None:
    """Under `reviewed_only`, stamp the rows of a parked window that pass the review
    check now. A governed definition is judged by its source (`term_leg.refresh_parked`)."""
    if reviewed_only:
        await enforce_reviewed_only([h for h in hits if not h.governed], input, {})


async def _readable_namespaces(org: str, namespace: str, payload: dict[str, Any]) -> set[str]:
    """The namespaces of a parked page the caller may still read: the
    addressed one, and the others while they are in the caller's fan-out now.
    A page that names no other namespace skips the fan-out read."""
    from server.auth.fanout import resolve_fanout

    # Hits of the addressed namespace that carry no `namespace` (tier and
    # anchor rows) count as the addressed one.
    authorized = {"", namespace}
    named = {str(h.get("namespace", "")) for h in payload.get("hits") or []}
    named |= {
        *(payload.get("namespaces_searched") or []),
        *(payload.get("namespaces_skipped") or []),
    }
    if named <= authorized:
        return authorized
    try:
        mine = (await resolve_fanout(org)).namespaces
    except Exception as e:  # noqa: BLE001 — unresolved, the page narrows to the addressed namespace
        _degradations.partial("memory.search", "page_narrowed", e)
        log.warning("parked page: fan-out unresolved for %s/%s: %s", org, namespace, e)
        return authorized
    return (named & set(mine)) | authorized


async def flag_upstream(
    input: MemorySearchInput, hits: list[_MemorySearchHit], *, move: bool
) -> None:
    """Set each served row's upstream state (`upstream.notes_for_rows`), which its use
    guidance reads, and on a row a memory it rests on changed, `upstream_changed` and its
    newest change. With `move` such a row nobody holds is marked to move down as a row
    whose code changed is (`code_change.rank_down`). Rows of other namespaces are checked
    in their own namespace. A read for another time carries no note."""
    if input.as_of is not None or input.known_as_of is not None:
        return
    refs = {
        id(h): RowRef(h.namespace or input.namespace, *h._row_identity, h.memory_key)
        for h in hits
        if h.source in ("fact", "anchor") and h._row_identity is not None and not is_shared_row(h)
    }
    if not refs:
        return
    found = await notes_for_rows(input.org, list(refs.values()), scope=request_scope())
    for h in hits:
        notes = found.get(refs[id(h)]) if id(h) in refs else None
        if notes is None:
            continue
        h._upstream_flag = notes.state
        flag = upstream_flag(notes)
        h.upstream_changed = True if flag else None
        h.upstream_change = flag
        h._upstream_ranked_down = move and flag is not None and not notes.held


def move_stale(hits: list[Any], input: Any) -> list[Any]:
    """`hits` with each one whose linked code or upstream changed moved down
    (`code_change.rank_down`), its explanation rewritten with the score it is served with."""
    out = code_change.rank_down(hits, settings.memory_search_code_changed_places)
    moved = [
        h
        for h in out
        if h.score_components.get("code_changed_places")
        or h.score_components.get("upstream_changed_places")
    ]
    for h in moved:
        # only fact rows are marked, and their explanation is `_decorate_hits`' own:
        # cleared here, it is written again with the score the row is served with
        h.explanation = ""
    _decorate_hits(moved, input=input)
    return out


def _kinds_first(
    hits: list[_MemorySearchHit], input: Any, work: dict[str, Any]
) -> list[_MemorySearchHit]:
    """`hits` with the rows of the request's `kinds_first` ahead of the others. Last of
    the steps that order rows: the window, the floors, the verdict and the stale-code move
    all read rank order. `work["kinds_first_served"]` counts the rows of those kinds."""
    tags = kind_tags(getattr(input, "kinds_first", None) or ())
    if not tags:
        return hits
    work["kinds_first_served"] = sum(of_kind(h, tags) for h in hits)
    return serve_kinds_first(hits, tags, keeps_served_place)


async def _select_served_hits(
    ctx: SearchContext, final_hits: list[_MemorySearchHit]
) -> tuple[list[_MemorySearchHit], bool]:
    """Select and authorize the served rows while their retrieval excerpts are intact."""
    input = ctx.input
    _decorate_hits(final_hits, input=input)
    recent, stale_recent = await _prepend_recent(
        final_hits, input, ctx.stale_versions, work=ctx.actual_work
    )
    anchored, stale_anchor = await _prepend_anchor(
        recent, input, ctx.stale_versions, work=ctx.actual_work
    )
    ctx.stale_dropped += stale_recent + stale_anchor
    final_hits = _apply_min_body_chars(anchored, input)
    # After the verdict, which read relevance, and the tiers and body floor, which cut
    # rows: a memory whose code or upstream changed is served lower, never left out. Every
    # pass reads its rows' upstream notes, which their guidance below reads, and marks
    # them as it marks a row whose code changed. A pass another search merges leaves the
    # move, marks and all, to that search, whatever it reads the query as. Under
    # chronological intent the search does not move such a row: it spends the mark, so no
    # merge moves it either (rows merged in from another search are its own to move).
    await flag_upstream(input, final_hits, move=True)
    if not getattr(input, "_merged_into_parent", False):
        if ctx.chronological_intent:
            code_change.spend_marks(final_hits)
        else:
            final_hits = move_stale(final_hits, input)
        # last: a row whose place either branch settled keeps it (`holds_place`)
        ctx.reader_order = list(final_hits)
        final_hits = _kinds_first(final_hits, input, ctx.actual_work)

    guided_hits = await attach_search_guidance(input, final_hits)
    return guided_hits, len(guided_hits) < len(final_hits)


async def _shape_final_hits(
    ctx: SearchContext, final_hits: list[_MemorySearchHit]
) -> tuple[tuple[int, int, int], list[str]]:
    """Expand and project the bodies after all verdict inputs have been read."""
    input = ctx.input
    namespaces = ctx.namespaces
    actual_work = ctx.actual_work
    _clock = ctx.clock
    _unit_bodies = await _expand_unit_bodies(
        final_hits, input, prefer_entities=list(ctx.effective_entity_filter)
    )
    _source_bodies = await _expand_source_bodies(
        final_hits, input, prefer_entities=list(ctx.effective_entity_filter)
    )
    if _source_bodies != (0, 0):
        ctx.actual_work["source_bodies"] = _source_bodies[0]
        ctx.actual_work["source_bodies_over_budget"] = _source_bodies[1]
    if summaries_short := _apply_bodies(final_hits, input):
        actual_work["summaries_short"] = summaries_short
    _clock.mark("bodies")
    # A hit that still says "yesterday" beside its resolved event date is re-resolved by every
    # reader; state the date once, in the text, at read time. Applies to the excerpt every
    # consumer reads (the reader block, memory.ask's window, the wire).
    _resolve_relative_words(final_hits)

    # Say which namespaces were in scope (they already lead with the addressed one), and mark
    # every hit that came from a namespace other than the addressed one.
    _namespaces_searched = list(namespaces or [input.namespace])
    for _h in final_hits:
        _hns = str(getattr(_h, "namespace", "") or "")
        if _hns and _hns != input.namespace:
            _sc = dict(getattr(_h, "score_components", None) or {})
            _sc["foreign"] = 1.0
            _h.score_components = _sc

    # A fact excerpt that still carries a bare relative phrase ("… gala yesterday") gets the
    # date its row resolved it to appended, so no reader shifts the labelled date a second
    # time. Default on; a request or deployment can turn it off.
    if _ground_relative_excerpts_enabled(input):
        from server.memory.domain.reader_dates import ground_hits

        actual_work["relative_excerpts_grounded"] = ground_hits(final_hits)

    actual_work.update(await _fill_optional_hit_fields(final_hits, input, _namespaces_searched))
    await _fill_entity_via(ctx, final_hits)
    return _unit_bodies, _namespaces_searched


async def _fill_entity_via(ctx: SearchContext, hits: list[_MemorySearchHit]) -> None:
    """Each served hit's `entity_via`, against its own namespace's identity, when some
    namespace widened an asked name. A hit's `entities` the legs did not select are
    point-read once, within the request's read scope, from the row the hit serves
    (`_row_identity`), or from its key's one row when the hit does not name its writer;
    a failed read leaves `entity_via` unset."""
    asked = ctx.effective_entity_filter
    widened = {
        ns for ns, identity in ctx.identity_by_ns.items() if any(map(identity.widened, asked))
    }
    hits = [h for h in hits if (h.namespace or ctx.input.namespace) in widened]
    missing = [h for h in hits if not h.entities]
    held: RowEntities = {}
    if missing:
        try:
            held = await row_entities(
                get_client(),
                org=ctx.input.org,
                namespaces=sorted(widened),
                keys=[h.memory_key for h in missing],
                scope=request_scope(),
            )
        except Exception as e:  # noqa: BLE001 — `entity_via` explains a hit, never fails it
            _degradations.partial("memory.search", "entity_via_unread", e)
            return
    for h in hits:
        ns = h.namespace or ctx.input.namespace
        writers = held.get((ns, h.memory_key), {})
        if h.entities:
            entities = h.entities
        elif h._row_identity is not None:
            entities = writers.get(h._row_identity, [])
        else:
            entities = next(iter(writers.values())) if len(writers) == 1 else []
        identity = ctx.identity_by_ns[ns]
        h.entity_via = next(
            (via for raw in asked if (via := identity.via(raw, entities)) is not None), None
        )


def _identity_block(ctx: SearchContext, hits: Sequence[_MemorySearchHit]) -> list[IdentityEntry]:
    """The `identity` entries of every searched namespace, each listing the names the
    namespace's legs bound; under a narrowed read scope each names only the stored names
    the served hits matched through (`entity_via`)."""
    several = len(ctx.identity_by_ns) > 1
    scope = request_scope()
    return [
        entry
        for ns, identity in ctx.identity_by_ns.items()
        for entry in identity.block(
            scope=scope,
            matched={
                h.entity_via
                for h in hits
                if h.entity_via and (h.namespace or ctx.input.namespace) == ns
            },
            bound=entities_for(ctx, ns),
            namespace=ns if several else None,
        )
    ]


def _build_search_output(
    ctx: SearchContext,
    run: _SearchRun,
    final_hits: list[_MemorySearchHit],
    _namespaces_searched: list[str],
    _unit_bodies: tuple[int, int, int],
    derived_aggregate: dict[str, Any] | None,
    calibration: RetrievalCalibration,
    abstain_verdict: tuple[bool, str, str],
) -> MemorySearchOutput:
    """Phase 23: the main-path response — hits, verdict, plan, budget and
    work counters, plus the reader block when asked for."""
    from server.memory.app.retrieval import chunk_share as _chunk_share

    input = ctx.input
    embedder = ctx.embedder
    search_budget = ctx.search_budget
    search_plan = ctx.search_plan
    actual_work = ctx.actual_work
    _clock = ctx.clock
    abstain, abstain_code, abstain_reason = abstain_verdict
    _output = MemorySearchOutput(
        top_k_ceiling=run.top_k_ceiling,
        stale_dropped=ctx.stale_dropped,
        namespaces_searched=_namespaces_searched,
        namespaces_skipped=run.namespaces_skipped,
        results=final_hits,
        chunk_share=_chunk_share(final_hits, int(getattr(input, "top_k", 0) or len(final_hits))),
        bodies_returned=_unit_bodies[0],
        bodies_elided=_unit_bodies[1],
        tokens_returned=_unit_bodies[2],
        degraded=_degradations.current(),
        identity=_identity_block(ctx, final_hits) or None,
        embedding_model=embedder.model_name,
        graph_seeds=run.graph_seeds,
        graph_neighbors_added=run.graph_neighbors,
        triples_extracted_from_query=len(ctx.query_triples),
        triples_matched=run.triples_matched,
        derived_aggregate=derived_aggregate,
        abstain=abstain,
        abstain_reason=abstain_reason,
        abstain_code=cast(
            Literal[
                "",
                "no_match",
                "below_threshold",
                "low_calibrated_confidence",
                "entity_absent",
                "page_expired",
            ],
            abstain_code,
        ),
        recipe=getattr(input, "recipe", "") or "",
        score_explanation=f"{_score_explanation(input)}; plan={search_plan.explain()}",
        retrieval_confidence=calibration.confidence,
        retrieval_risk=cast(
            Literal["low", "medium", "high", "abstain"],
            calibration.risk,
        ),
        route_agreement=calibration.route_agreement,
        calibration_explanation=calibration.explanation,
        fallback_rounds_used=search_budget.rounds_used,
        fallback_budget_exhausted=search_budget.exhausted,
        fallback_elapsed_ms=search_budget.elapsed_ms(),
        retrieval_plan=search_plan.explain(),
        retrieval_cost_estimate=run.retrieval_cost_estimate,
        retrieval_work=_actual_work_payload(actual_work, search_budget, clock=_clock),
        term_leg=ctx.term_leg_status,
    )
    if getattr(input, "render", "") == "reader":
        from server.memory.app.ask.reader_render import reader_instructions

        # in memory.ask's order, not `kinds_first`'s
        _output._reader_rows = tuple(ctx.reader_order or final_hits)
        _output.reader_block = _reader_block(_output._reader_rows, input)
        _output.reader_instructions = reader_instructions()
    _output.set_expansion_phrases = len(ctx.set_expansion_phrases)
    return _output


def _reader_block(rows: Sequence[_MemorySearchHit], input: MemorySearchInput) -> str:
    """The reader block of `rows` for the search `input` settled; a row served short ends
    with the call that reads the rest."""
    from server.memory.app.ask.reader_render import READER_EXCERPT_CHARS, render_reader_block

    return render_reader_block(
        [marked(h, READER_EXCERPT_CHARS) for h in rows], input.query, namespace=input.namespace
    )


def render_reader_block_again(out: MemorySearchOutput) -> None:
    """`out.reader_block`, when the search rendered one, rendered again from its rows as
    their labels read now: a label set after the search is in the block too."""
    if out.reader_block and out._settled_input is not None:
        out.reader_block = _reader_block(out._reader_rows, out._settled_input)


async def _finish_search_output(
    ctx: SearchContext, _output: MemorySearchOutput, final_hits: list[_MemorySearchHit]
) -> None:
    """Phase 24: the response's side channels — candidate count and optional
    page handle, pending-extraction count, trace log, disclosure/exposure,
    the run hint and the scratchpad."""
    input = ctx.input
    embedder = ctx.embedder
    search_budget = ctx.search_budget
    # The count is free and always on; the handle costs one small insert and is made only when
    # asked for and only when there is a tail to serve.
    _output.candidates_total = max(int(ctx.candidates_total), len(final_hits))
    # What a caller re-renders the reader block with, or credits a merged pass with.
    _output._settled_input = input
    if getattr(input, "_merged_into_parent", False):
        # Only this pass's hits reach the caller, through the parent that merges them: the
        # page, the trace log, the exposure record and the hints are the parent's.
        return
    if getattr(input, "paging", False) and ctx.page_tail:
        try:
            from server.memory.app import search_pages as _pages
            from server.settings import settings as _pg_settings

            # A head read that fails here changes nothing on this page: the tail is parked
            # without the head each hit was served on, so its pages name the note.
            with _degradations.scoped():
                tail = await attach_search_guidance(input, ctx.page_tail, snapshot_only=True)
                tail_degraded = _degradations.current()
            _content = _pages.encode_page(
                query=input.query,
                top_k=int(input.top_k),
                candidates_total=_output.candidates_total,
                tail=tail,
                first_page=_output.results,
                namespaces_searched=_output.namespaces_searched,
                namespaces_skipped=_output.namespaces_skipped,
                degraded=[*ctx.pool_degraded, *tail_degraded],
                reviewed_only=input.reviewed_only,
            )
            _blob_key = await _pages.store_page(
                get_client(),
                org=input.org,
                namespace=input.namespace,
                agent=str(getattr(input, "agent", "*") or "*"),
                user_id=str(getattr(input, "user_id", "-") or "-"),
                session_id=str(getattr(input, "session_id", "-") or "-"),
                run_id=str(getattr(input, "run_id", "-") or "-"),
                content=_content,
                ttl_s=int(_pg_settings.memory_search_page_ttl_s),
            )
            _output.next_page = _pages.make_handle(_blob_key, 0)
            ctx.actual_work["page_tail_rows"] = len(ctx.page_tail)
        except Exception as e:  # noqa: BLE001 — a page handle is a courtesy, never a failure
            _degradations.partial("memory.search", "next_page_dropped", e)
            log.warning("memory.search page handle not stored (fail-open): %s", e)
    try:
        from server.memory.app.pending_disclosure import pending_extraction as _pending

        _output.pending_extraction = await _pending(
            org=input.org,
            namespace=input.namespace,
            agent=getattr(input, "agent", "*"),
            user_id=getattr(input, "user_id", None),
        )
    except Exception as exc:  # noqa: BLE001 — a disclosure count: 0, named in degraded
        _degradations.partial("memory", "pending_count_unread", exc)
        _output.pending_extraction = 0
    _schedule_trace_log(
        input, _output, embedder, search_budget.elapsed_ms(), query_vec=ctx.query_vec
    )
    _record_gap_miss(input, _output)
    _disclose_and_expose(ctx, _output)
    await taken_up.finish(ctx, _output)
    if _output.results:
        from server.memory.api.models_common import run_next_hint

        _output.next = run_next_hint(input.run_id)
    await _attach_scratchpad(input, _output)


# The fields that narrow a memory.search to part of the namespace.
_HARD_FILTERS = (
    "user_id",
    "exclude_keys",
    "min_similarity",
    "min_body_chars",
    "category",
    "session_id",
    "session_ids",
    "run_id",
    "agent",
    "memory_type",
    "tags",
    "scope",
    "legs",
    "reviewed_only",
)


def _record_gap_miss(input: MemorySearchInput, output: MemorySearchOutput) -> None:
    """A search that abstained or answered at high retrieval risk is a knowledge-gap
    miss, when the caller invoked memory.search itself and it read the namespace-wide rows
    with no hard filter, under a whole-namespace token. A degraded answer, or one with
    writes still waiting for extraction, is not one."""
    from server.knowledge.app.gaps import filtered, reads_whole_namespace, record_miss
    from server.knowledge.domain.gaps import memory_missed, unsettled
    from server.settings import settings

    if not settings.knowledge_gaps_enabled:
        return
    if not memory_missed(output.abstain, output.retrieval_risk) or output.namespaces_skipped:
        return
    # A governed definition answers the query, and a leg that did not report complete or
    # empty (off included) may have held one.
    if output.term_leg not in ("complete", "empty") or any(h.governed for h in output.results):
        return
    if unsettled(
        degraded=output.degraded,
        pending_extraction=output.pending_extraction,
        stale_dropped=output.stale_dropped,
    ):
        return

    # A namespace's retrieval defaults are not the caller narrowing the search, and soft
    # tags or a soft category (a `role` becomes a soft tag) only boost rows.
    skip = set(input._namespace_defaults_applied)
    if input.tags_soft:
        skip.add("tags")
    if input.category_soft:
        skip.add("category")
    if filtered(input, [f for f in _HARD_FILTERS if f not in skip]) or not reads_whole_namespace():
        return
    record_miss(
        op="memory.search",
        org=input.org,
        namespace=input.namespace,
        query=input.query,
    )


async def _attach_scratchpad(input: Any, output: Any) -> None:
    """The identity's working-memory blocks ride the response when the call named a session or
    a run. Fail-open: a read error leaves the field empty, never the search failed."""
    if not (getattr(input, "session_id", None) or getattr(input, "run_id", None)):
        return
    try:
        from server.memory.app import scratchpad as _sp
        from server.settings import settings as _s

        blocks = await _sp.load(
            input.org,
            input.namespace,
            getattr(input, "agent", ""),
            getattr(input, "user_id", None),
            getattr(input, "session_id", None),
            getattr(input, "run_id", None),
            max_chars=int(_s.memory_scratchpad_max_chars),
        )
    except Exception as e:  # noqa: BLE001 — a missing note must not fail a search
        _degradations.partial("memory.search", "scratchpad_unread", e)
        log.debug("scratchpad load skipped: %s", e)
        return
    if blocks is None:
        return
    output.scratchpad = blocks.rendered
    output.scratchpad_blocks = blocks.block_count
