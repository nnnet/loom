"""The loom_search fan-out: one question over every plane that could answer it.

Memory (plus the scoped repository's decisions), knowledge (plus the scoped
repository's documents), profile, conversations and authorized tracker records
are searched in parallel after their capture consent is resolved; the
sections are assembled into one payload and trimmed by the answer-first
rules (answer_first.py). An issue that a served knowledge hit and a general
tracker row both name is served once, as the hit (`drop_documented_issues`).
An ordinary leg failure returns
`{"error": ..., "results": []}` under its section and the others still
answer. Typed input refusals propagate instead of producing partial results.
The MCP `loom_search` tool renders this payload as its text and lean result;
the `search` operation returns it as is.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlsplit

from server.core import request_tail, request_work, scan_slots
from server.core.ch import set_query_tag
from server.core.diagnostics import private_work
from server.core.errors import (
    LoomServerError,
    ValidationError,
    VectorInputTooLargeError,
    caller_text,
)
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import ReadFilters
from server.knowledge.app import repo_docs, source_publication
from server.knowledge.app.source_access import ReadPlan, prepare
from server.knowledge.domain import mark_notes
from server.memory.api.models_search import MemorySearchInput, _MemorySearchHit
from server.memory.app.agent_rules import request_rule_agent, served_hits
from server.memory.app.ask.reader_render import READER_EXCERPT_CHARS, render_reader_block
from server.memory.app.loom_search.answer_first import TURNS_BESIDE_A_LEAD, Lead, answer_first
from server.memory.app.loom_search.repo_decisions import memory_with_repo_decisions
from server.memory.app.loom_search.tracker_leg import TrackerSearchPlan, tracker_leg
from server.memory.app.profile_search import search_profile
from server.memory.app.serve_line import drop_off_line_search_hits
from server.memory.domain import code_change
from server.memory.domain.context_block import keeps_served_place
from server.memory.domain.cut_mark import marked
from server.memory.domain.memory_kinds import kind_tags, serve_kinds_first
from server.observability import degradations

if TYPE_CHECKING:
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput, KnowledgeSearchOutput

log = logging.getLogger(__name__)

# Query words that name nothing in a profile section — otherwise "where does
# the user live" matches every persona that says "user".
_PROFILE_STOPWORDS: frozenset[str] = frozenset(
    {
        "about",
        "after",
        "again",
        "before",
        "being",
        "could",
        "does",
        "doing",
        "during",
        "every",
        "first",
        "from",
        "have",
        "having",
        "here",
        "into",
        "just",
        "know",
        "like",
        "more",
        "most",
        "much",
        "only",
        "other",
        "over",
        "please",
        "same",
        "should",
        "since",
        "some",
        "still",
        "such",
        "than",
        "that",
        "their",
        "them",
        "then",
        "there",
        "these",
        "they",
        "thing",
        "things",
        "this",
        "those",
        "through",
        "under",
        "user",
        "users",
        "very",
        "want",
        "what",
        "when",
        "where",
        "which",
        "while",
        "with",
        "would",
        "your",
    }
)


def profile_hit_matches(query: str, label: str, value: str) -> bool:
    """A profile section matches when the whole query, or a query word of
    three or more letters, appears in its label — or when the whole query,
    or a query word of five or more letters that is not a stopword, appears
    in its value. Labels are names ("persona", "home"); values are prose,
    where short words match everything."""
    ql = str(query or "").lower().strip()
    if not ql:
        return False
    words = [t.strip(".,;:!?\"'()") for t in ql.split()]
    label_l = str(label or "").lower()
    if ql in label_l or any(len(t) > 2 and t in label_l for t in words):
        return True
    value_l = str(value or "").lower()
    if not value_l:
        return False
    if ql in value_l:
        return True
    return any(len(t) >= 5 and t not in _PROFILE_STOPWORDS and t in value_l for t in words)


def knowledge_above_floor(
    knowledge: dict[str, Any], min_similarity: float | None = None
) -> dict[str, Any]:
    """The knowledge section with hits below `min_similarity` (default
    `mcp_loom_search_knowledge_min_similarity`) dropped; a hit with no
    similarity field stays."""
    if min_similarity is None:
        from server.settings import settings

        min_similarity = float(settings.mcp_loom_search_knowledge_min_similarity)
    hits = knowledge.get("results")
    if not isinstance(hits, list) or min_similarity <= 0:
        return knowledge
    kept = [
        h
        for h in hits
        if not isinstance(h, dict)
        or h.get("similarity") is None
        or float(h.get("similarity") or 0.0) >= min_similarity
    ]
    return {**knowledge, "results": kept}


_FloorMode = Literal["readmit", "ids_only", "drop"]


def floor_mode() -> _FloorMode:
    """loom_search's sub-floor handling (`mcp_loom_search_floor_mode`), validated."""
    from server.settings import settings

    mode = str(settings.mcp_loom_search_floor_mode)
    if mode == "readmit":
        return "readmit"
    if mode == "ids_only":
        return "ids_only"
    return "drop"


def drop_flagged_hits(memory: dict[str, Any]) -> dict[str, Any]:
    """The memory section without the rows the calibration flagged `below_threshold`,
    when at least one row is not flagged. The floor (`floor_mode`) and the abstain
    calibration are two thresholds: `drop` removes rows under the similarity floor,
    while the calibration flags rows under its own, higher bar — the reader is told to
    ignore those, so the agent surface does not serve them. The reader block loses their
    paragraphs when `search_sections` renders the block from the final rows. When
    every row is flagged the section is left as is: an abstain-shaped answer keeps its
    evidence."""
    hits = memory.get("results")
    if not isinstance(hits, list) or not hits:
        return memory
    flagged = [h for h in hits if isinstance(h, dict) and h.get("below_threshold")]
    if not flagged or len(flagged) == len(hits):
        return memory
    kept = [h for h in hits if not (isinstance(h, dict) and h.get("below_threshold"))]
    return {**memory, "results": kept, "below_threshold_dropped": len(flagged)}


def _address(link: object) -> str:
    """`link` as two sections compare it: without its fragment or the trailing slash of
    its path; "" for no link or one that does not parse, which equals no other."""
    if not isinstance(link, str) or not link:
        return ""
    try:
        parts = urlsplit(link)
    except ValueError:
        return ""
    return parts._replace(path=parts.path.rstrip("/"), fragment="").geturl()


def drop_documented_issues(tracker: dict[str, Any], knowledge: dict[str, Any]) -> dict[str, Any]:
    """The tracker section without the rows a served knowledge hit already names: in a
    `mode: "search"` section, a row whose `url` is the `source_link` of a hit of
    `knowledge`, with `duplicate_dropped` counting them. The hit is the form that stays:
    it carries the passage, the link and the date. The row carries the kind, number, title,
    state and link, so the answer then names the issue's state only where the passage does.
    The section is not refilled, and a duplicate-check section is returned as is: its rows
    answer whether the issue is already reported."""
    rows, hits = tracker.get("results"), knowledge.get("results")
    if tracker.get("mode") != "search" or not isinstance(rows, list) or not isinstance(hits, list):
        return tracker
    served = {_address(h.get("source_link")) for h in hits if isinstance(h, dict)} - {""}
    kept = [r for r in rows if not isinstance(r, dict) or _address(r.get("url")) not in served]
    if len(kept) == len(rows):
        return tracker
    return {**tracker, "results": kept, "duplicate_dropped": len(rows) - len(kept)}


async def _conversation_leg(conv_input: Any | None, scope: ReadFilters) -> Any:
    """The conversation leg. Its rows carry no user bound the leg could apply,
    so a read scoped below the namespace gets no conversations; a blank query with
    no phrase (`conv_input` None) has no words to find turns by."""
    from server.knowledge.api.models_conversations import ConversationSearchOutput
    from server.knowledge.app.conversations import handle_conversation_search

    if conv_input is None or scope.narrowed:
        return ConversationSearchOutput(hits=[])
    # loom_search offers no delete, so it reads no session's writers.
    return await handle_conversation_search(conv_input, deletable=False)


async def _prepare_knowledge(
    input: KnowledgeSearchInput, repo_namespace: str
) -> tuple[repo_docs.RepoSearchRequest | Exception, ReadPlan]:
    try:
        request = await repo_docs.resolve_repo_search(input, repo_namespace=repo_namespace)
        return request, await prepare(input.org, request.namespaces)
    except Exception as error:  # noqa: BLE001 — a failed knowledge scope leaves other sections available
        return error, ReadPlan(input.org)


async def _run_knowledge(
    prepared: repo_docs.RepoSearchRequest | Exception, plan: ReadPlan
) -> repo_docs.RepoSearch:
    if isinstance(prepared, Exception):
        raise prepared
    return await repo_docs.run_repo_search(prepared, plan)


async def _filtered_knowledge(
    first: KnowledgeSearchOutput,
    widen: Callable[[int], Awaitable[KnowledgeSearchOutput]],
    agent: str,
    top_k: int,
) -> dict[str, Any]:
    know = first.model_dump()

    async def expanded(k: int) -> list[dict[str, Any]]:
        wider = await widen(k)
        # Widening changes the served reranker; other metadata belongs to the first pass.
        know["reranked_by"] = wider.reranked_by
        return list(wider.model_dump()["results"])

    know["results"] = await served_hits(
        know["results"], expanded, lambda hit: hit["tags"], request_rule_agent(agent), top_k
    )
    return knowledge_above_floor(know)


async def _ordinary_knowledge(
    first: repo_docs.RepoSearch,
    wider: repo_docs.RepoSearch | None,
    agent: str,
) -> dict[str, Any]:
    await first.ordinary()
    served_wider = False

    async def expanded(k: int) -> KnowledgeSearchOutput:
        nonlocal served_wider
        if wider is not None:
            # A wider fallback is additive; served_hits keeps the first on failure.
            await wider.ordinary()
            served_wider = True
            return wider.output
        request = first.request.wider(k)
        # The saved authorized scopes run without any new mirror discovery.
        ordinary = await repo_docs.run_repo_search(request, ReadPlan(request.base.input.org))
        return await ordinary.current()

    section = await _filtered_knowledge(
        first.output, expanded, agent, int(first.request.base.input.top_k)
    )
    if wider is not None and not served_wider:
        wider.discard()  # unused or failed: its legs' notes go with it, its renders' too
    return section


async def _knowledge_section(
    first: repo_docs.RepoSearch, plan: ReadPlan, agent: str
) -> dict[str, Any]:
    wider: repo_docs.RepoSearch | None = None
    widening_error: Exception | None = None
    top_k = int(first.request.base.input.top_k)

    async def expanded(k: int) -> KnowledgeSearchOutput:
        nonlocal wider
        wider = await repo_docs.run_repo_search(first.request.wider(k), plan)
        return wider.output

    async def eager(k: int) -> KnowledgeSearchOutput:
        nonlocal widening_error
        try:
            return await expanded(k)
        except Exception as error:  # noqa: BLE001 — the ranking that is served names it
            # A first ranking whose widening failed is never served: `cached` raises the
            # error again for the renewed ranking if it still needs the wider result.
            widening_error = error
            return first.output

    try:
        if not plan.marked:
            return await _filtered_knowledge(first.output, expanded, agent, top_k)
        set_query_tag("knowledge.mirror.fanout")
        await first.current()
        if not first.fresh():
            return await _ordinary_knowledge(first, None, agent)
        initial = await _filtered_knowledge(first.output, eager, agent, top_k)
        if wider is None and widening_error is None:
            if first.fresh():
                for proof in first.publication_proofs:
                    source_publication.retain(proof)
                return initial
            return await _ordinary_knowledge(first, None, agent)
        await first.current()
        if not first.fresh():
            return await _ordinary_knowledge(first, wider, agent)
        used_wider = False

        async def cached(_k: int) -> KnowledgeSearchOutput:
            nonlocal used_wider
            used_wider = True
            if widening_error is not None:
                raise widening_error
            assert wider is not None
            # Renew only when the renewed first pass still needs the wider result.
            await wider.current()
            return wider.output

        final = await _filtered_knowledge(first.output, cached, agent, top_k)
        if not first.fresh() or (used_wider and wider is not None and not wider.fresh()):
            return await _ordinary_knowledge(first, wider, agent)
        for result in (first, wider) if used_wider and wider is not None else (first,):
            for proof in result.publication_proofs:
                source_publication.retain(proof)
        if wider is not None and not used_wider:
            wider.discard()  # built for the first ranking, unused by the renewed one
        return final
    except BaseException:
        # the section is an error, which the caller names: nothing of either search is served
        for search in (first, wider):
            if search is not None:
                search.discard()
        raise


async def _published_knowledge(
    first: repo_docs.RepoSearch, plan: ReadPlan, agent: str
) -> dict[str, Any]:
    with request_tail.publication_group() as publication:
        section = await _knowledge_section(first, plan, agent)
        # answer_first retains section metadata and counts withheld hits.
        publication.commit()
        return section


async def _knowledge_or_error(know_result: Any, plan: ReadPlan, agent: str) -> dict[str, Any]:
    """The knowledge section of the leg's result, or the error of a leg or a renewal
    that failed."""
    if isinstance(know_result, Exception):
        return {"error": _leg_error("knowledge", know_result), "results": []}
    try:
        return await _published_knowledge(know_result, plan, agent)
    except Exception as error:  # noqa: BLE001 — a failed knowledge renewal leaves other sections available
        return {"error": _leg_error("knowledge", error), "results": []}


# The section of a leg `reviewed_only` did not run. Its plane records no review by another
# person, so the leg is not started: the answer names the section instead of serving it
# unfiltered.
NOT_SEARCHED: dict[str, Any] = {"results": [], "skipped": "reviewed_only"}


async def _not_run() -> None:
    """The result of a leg that is not started."""
    return None


def _conversations_section(conv_result: Any) -> dict[str, Any]:
    """The thread-history section, bundled so "have we discussed X" lands in the same
    call: the search's dump with its hits under `results` alone, or the leg's error."""
    if isinstance(conv_result, Exception):
        return {"error": _leg_error("conversations", conv_result), "results": []}
    conv_dump = conv_result.model_dump()
    conv_hits = conv_dump.get("results") or conv_dump.get("hits") or []
    # One list, not the same hits twice under `hits` and `results`.
    conv_dump.pop("hits", None)
    return {**conv_dump, "results": conv_hits}


async def search_sections(
    *,
    org: str,
    namespace: str,
    agent: str,
    query: str,
    top_k: int,
    tags: list[str],
    kinds_first: list[str],
    namespace_scope: Literal["this", "all_mine"],
    recipe: Literal["", "fast", "balanced", "quality", "verbatim", "code", "temporal", "graph"],
    bodies: Literal["full", "excerpt", "none", "unit"],
    page: str,
    explain: bool,
    repo_namespace: str,
    tracker_plan: TrackerSearchPlan | None,
    reviewed_only: bool = False,
    phrase: str | None = None,
    include_scoped: bool = False,
    include_turns: bool = False,
) -> dict[str, Any]:
    """The assembled loom_search payload for `query` addressed to
    (`org`, `namespace`); every leg reads the namespaces `namespaces_to_search`
    gives for `namespace_scope`, and the knowledge leg leaves out the rules
    promoted for a bot other than the one `request_rule_agent(agent)` names. The
    caller has already authorized `namespace`; `repo_namespace` passed the
    repository gate (`repo_namespace_in_scope`; "" for none).

    The conversation leg ranks past-session turns by words and meaning. Given a `phrase`
    it lists the turns that hold it, newest first, whatever words the question holds;
    under the `verbatim` recipe it ranks them by the question's words alone. Either way a
    leading home fact withholds none of the turns it found.

    Under `reviewed_only` the memory leg alone runs, with the field, so its check
    filters the rows before the cut. The knowledge, profile, conversations and tracker
    legs are not started: their planes record no review by another person. The first
    three answer `NOT_SEARCHED`; a refusal of the memory leg is raised, since a
    section error would read as an empty filtered answer.

    The memory rows kept for a session, branch or person off the request's line are left
    out unless `include_scoped` (`serve_line.drop_off_line_search_hits`)."""
    from server.auth.fanout import namespaces_to_search
    from server.knowledge.api.models_conversations import ConversationSearchInput
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput

    scope = request_scope()
    namespaces, skipped = await namespaces_to_search(org, namespace, namespace_scope)

    mem_input = MemorySearchInput(
        org=org,
        namespace=namespace,
        # Cross-agent: a search spans what every tool wrote; one agent's would miss most hits.
        agent="*",
        query=query,
        top_k=top_k,
        tags=tags,
        namespace_scope=namespace_scope,
        recipe=recipe,
        bodies=bodies,
        # A summary is read by its head; memory.get holds the rest.
        short_summaries=True,
        # The agent surface always gets the "there is more" affordance.
        paging=True,
        page=page,
        floor_mode=floor_mode(),
        quality_filter=True,
        # The memory section is memory.ask's reader block (dated, in ask order, whole
        # excerpts), rebuilt below from the rows kept; this render gives its instructions.
        render="reader",
        reviewed_only=reviewed_only,
    )
    know_input = KnowledgeSearchInput(
        org=org,
        namespace=namespace,
        query=query,
        top_k=top_k,
        tags=tags,
        namespace_scope=namespace_scope,
        include_turns=include_turns,
    )
    exact_text = phrase is not None or recipe == "verbatim"
    conv_input = (
        ConversationSearchInput(
            org=org,
            namespace=namespace,
            agent="*",
            # A phrase alone: with the question's words, session search would also want one
            # of them in each turn, and a turn holding only the phrase would be lost.
            query="" if phrase is not None else query,
            phrase=phrase,
            search_mode="lexical" if exact_text else "hybrid",
            top_k=top_k,
            namespace_scope=namespace_scope,
        )
        if query.strip() or phrase
        else None
    )
    # No knowledge scope is resolved and no source access prepared for a leg that does not
    # run: `prepared` is None exactly under `reviewed_only`.
    prepared, plan = (
        (None, ReadPlan(org))
        if reviewed_only
        else await _prepare_knowledge(know_input, repo_namespace)
    )

    # Under the Postgres authority all the legs' reads count on one scan slot claim.
    with private_work() if plan.marked else nullcontext(), scan_slots.counting(org):
        mem_result, know_result, profile_rows, conv_result, t_section = await asyncio.gather(
            # A later page continues the home search alone; the knowledge leg re-runs on
            # every page and keeps the repository's documents.
            memory_with_repo_decisions(mem_input, repo_namespace="" if page else repo_namespace),
            _not_run() if prepared is None else _run_knowledge(prepared, plan),
            _not_run()
            if reviewed_only
            else search_profile(  # By words, then by meaning
                org, namespaces, query, top_k=top_k, lexical=profile_hit_matches, scope=scope
            ),
            _not_run() if reviewed_only else _conversation_leg(conv_input, scope),
            _not_run() if reviewed_only else tracker_leg(query, plan=tracker_plan, top_k=top_k),
            return_exceptions=True,
        )

        fatal = next(
            (
                result
                for result in (mem_result, know_result, profile_rows, conv_result, t_section)
                if isinstance(result, VectorInputTooLargeError)
                or (reviewed_only and isinstance(result, ValidationError))
                or (isinstance(result, BaseException) and not isinstance(result, Exception))
            ),
            None,
        )
        if fatal is not None:
            raise fatal

        # The QA verdict leads when the question is a defect report.
        payload: dict[str, Any] = {
            **({"tracker": t_section} if isinstance(t_section, dict) else {}),
            "namespaces_skipped": skipped,
        }
        # Each dumped row and its search model, by the row's id. Holding the row keeps its
        # id from being reused, so a step that copied a row would fail the lookup.
        models: dict[int, tuple[dict[str, Any], _MemorySearchHit]] = {}
        # The input the memory search ran (the block renders with its sanitized query,
        # as memory.search does); None for a parked page, which searched nothing.
        settled: MemorySearchInput | None = None
        moved: frozenset[int] = frozenset()  # id() of the memory dicts the search moved
        if isinstance(mem_result, Exception):
            payload["memory"] = {"error": _leg_error("memory", mem_result), "results": []}
        else:
            await drop_off_line_search_hits(org, namespace, mem_result.results, include_scoped)
            memory = mem_result.model_dump()
            models = {
                id(d): (d, m) for d, m in zip(memory["results"], mem_result.results, strict=True)
            }
            settled = mem_result._settled_input
            moved = frozenset(
                i for i, (_, m) in models.items() if code_change.moved_for_stale_code(m)
            )
            payload["memory"] = drop_flagged_hits(memory)
        if reviewed_only:
            for leg in ("knowledge", "profile", "conversations"):
                payload[leg] = dict(NOT_SEARCHED)
        else:
            payload["knowledge"] = await _knowledge_or_error(know_result, plan, agent)
            payload["profile"] = (
                {"error": _leg_error("profile", profile_rows), "results": []}
                if isinstance(profile_rows, Exception)
                else {"results": list(profile_rows)}
            )
            payload["conversations"] = _conversations_section(conv_result)

        lead = answer_first(
            payload,
            namespace,
            explain=explain,
            moved=moved,
            keep_conversations=None if exact_text else TURNS_BESIDE_A_LEAD,
        )
        if "tracker" in payload:
            # After the trimming: only a knowledge hit the answer serves stands for its issue.
            payload["tracker"] = drop_documented_issues(payload["tracker"], payload["knowledge"])
        read_in = _served_models(payload, models)  # memory.ask's order, not `kinds_first`'s
        # `kinds_first` does not reorder a later page
        _serve_kinds_first(payload, models, [] if page else kinds_first, lead)
        _note_code_of_served(payload["memory"])
        _note_marks_of_served(payload["knowledge"])
        if settled is not None:
            # The block is rendered from the rows left after trimming, through their models:
            # the dumps hide the score_components the restatement notes read. The
            # repository's rows are labelled, unless the search is addressed to it.
            label = "" if repo_namespace == namespace else repo_namespace
            payload["memory"]["reader_block"] = render_reader_block(
                [marked(m, READER_EXCERPT_CHARS) for m in read_in],
                settled.query,
                label_namespace=label,
                namespace=namespace,
            )
        payload[SERVED_MEMORY_HITS] = _served_models(payload, models)
        return payload


# The key `search_sections` returns the search models of the served memory rows under.
# It is no section of the answer: the op's handler takes it off the payload and keeps the
# models on the output (`SearchOutput._memory_hits`). The models ride in the payload, not
# beside it, so a function that stands in for the fan-out returns sections alone.
SERVED_MEMORY_HITS = "_memory_hits"


def _served_models(
    payload: dict[str, Any], models: dict[int, tuple[dict[str, Any], _MemorySearchHit]]
) -> list[_MemorySearchHit]:
    """The search models of the memory rows served (`models`, by the dumped row's id), in
    the order they are served."""
    return [models[id(d)][1] for d in payload["memory"].get("results") or []]


def _serve_kinds_first(
    payload: dict[str, Any],
    models: dict[int, tuple[dict[str, Any], _MemorySearchHit]],
    kinds_first: list[str],
    lead: Lead,
) -> None:
    """Serve the memory rows of the named kinds first, in place. A row `keeps_served_place`
    names keeps its position, as do the home fact `answer_first` leads with and, under
    `explain`, the rows it would have withheld, so `explain` serves the order served
    without it with those rows in their places."""
    tags = kind_tags(kinds_first)
    rows = payload["memory"].get("results") or []
    if not tags or not rows:
        return
    held = {id(models[id(d)][1]) for d in rows if d is lead.row or id(d) in lead.kept_by_explain}
    served = serve_kinds_first(
        _served_models(payload, models), tags, lambda m: id(m) in held or keeps_served_place(m)
    )
    dump_of = {id(m): d for d, m in models.values()}
    payload["memory"]["results"] = [dump_of[id(m)] for m in served]


def _note_code_of_served(memory: dict[str, Any]) -> None:
    """Set the memory section's `code_note` from the rows left after trimming: the
    search's own is of every row it served. A failed leg's section has none."""
    if "code_note" in memory:
        states = (str(h.get("code_state") or "") for h in memory["results"])
        memory["code_note"] = code_change.compared(states)


def _note_marks_of_served(knowledge: dict[str, Any]) -> None:
    """Set the knowledge section's `code_note` from the hits left after trimming, and
    name on the request's row those an open mark ranked lower: the search's own note is
    of every hit it served. A failed or skipped leg's section has neither."""
    if "code_note" in knowledge:
        hits = knowledge["results"]
        knowledge["code_note"] = mark_notes.once_per_reply(hits)
        request_work.note_served_hits(
            (h["namespace"], h["source_uri"], h["chunk_idx"]) for h in hits
        )


def _leg_error(leg: str, e: Exception) -> str:
    """A failed leg's error as the payload shows it: a Loom error leads with
    its code (`EMBED_TIMEOUT: ...`), so an agent can tell what to do. Any other
    error names its kind: its text can carry a statement or a server address,
    so it goes to the server log. The leg is noted in `degraded` too."""
    degradations.partial("loom_search", f"{leg}_leg_dropped", e)
    if not isinstance(e, LoomServerError):
        log.warning("loom_search: the %s leg failed: %s: %s", leg, type(e).__name__, e)
    return caller_text(e)
