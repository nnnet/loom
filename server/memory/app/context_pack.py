"""Handler for context.pack (models: server/memory/api/models_context.py).

`context.pack` builds the bounded context an agent loads at the start of
a session or a task: editable working memory, always-loaded profile,
relevant durable memories, matching procedures, and optional knowledge /
conversation snippets.
"""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import string
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

from server.core import bm25, request_work, scan_slots
from server.core.background import gather_or_cancel
from server.core.datetimes import to_naive_utc
from server.core.diagnostics import private_work
from server.core.hashing import served_content_sha256
from server.core.naming import SENTINEL as _WM_SENTINEL
from server.core.naming import named
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import effective_read_scope
from server.knowledge.domain.session_refs import (
    CONVERSATIONS_HEADER,
    HISTORY_CUE_WORDS,
    fit_lines,
    turn_line,
)
from server.memory.api.models_context import (
    ContextBlock,
    ContextDiscussion,
    ContextPackInput,
    ContextPackOutput,
    ContextUseGuidance,
    OutOfDateSlot,
    ScopedEnded,
)
from server.memory.api.models_lifecycle import MemoryStackInput
from server.memory.api.models_procedure import ProcedureMatchInput
from server.memory.api.models_profile import ProfileRenderInput
from server.memory.api.models_search import MemorySearchInput, MemorySearchOutput
from server.memory.api.models_upstream import UpstreamFlag
from server.memory.api.models_working_memory import WorkingMemoryRenderInput
from server.memory.app.instruction_hide import drop_stated
from server.memory.app.provenance import writer_actor
from server.memory.app.read_receipts import document_item, hit_item, note_row, other_claims
from server.memory.app.scope_ended import scoped_ended
from server.memory.app.search import taken_up
from server.memory.app.search.payload import _get_call
from server.memory.app.serve_line import (
    current_serve_line,
    line_scope_label,
    pack_hits,
    printed_scope_label,
)
from server.memory.app.stack import recall_guidance_with_events
from server.memory.domain import code_change, memory_stage, served_label, session_change
from server.memory.domain.context_layout import (
    _BLOCK_LABELS,
    _DEFAULT_SECTION_TOKENS,
    ADDED_SECTIONS,
    RECALLED_SECTIONS,
    STACK_ROW_LAYERS,
    _ordered_section_names,
    _own_bookmark,
    _procedure_line,
    _render_pack,
    _section_budget,
    _stable_prefix,
    _tokens_estimate,
    _trim,
    added_chars,
    author_label,
    disputed,
    escape_data,
    guide_item,
    home_tokens,
    label_part,
    one_item,
    place_dispute_items,
    served_item_counts,
    served_rows,
)
from server.memory.domain.cut_mark import rest_call
from server.memory.domain.decision_statement import memory_value, states_reason
from server.memory.domain.entity_identity import hidden_name_line
from server.memory.domain.event_refs import EventFlag
from server.memory.domain.evidence_pack import (
    EvidenceItem,
    OtherDefinitions,
    PackedEvidence,
    cut_to_fit,
    pack_evidence,
)
from server.memory.domain.fact_scope import ServeLine
from server.memory.domain.memory_types import excluded_from_unfiltered_search
from server.memory.domain.read_receipts import MEMORY, Item
from server.memory.domain.request_repo import current_request_repo
from server.memory.domain.search_types import SHARED_AGENT, hit_row, hit_row_key, names_row
from server.memory.domain.trust import row_content_sha256
from server.memory.domain.use_guidance import UseGuidance
from server.observability import degradations

if TYPE_CHECKING:
    from server.knowledge.api.models_discussion import DiscussionHit
    from server.knowledge.api.models_knowledge import _SearchHit
    from server.knowledge.app.knowledge_search import SearchRequest
    from server.knowledge.app.source_access import ReadPlan
    from server.knowledge.app.source_passages import CheckedPassages
    from server.knowledge.app.source_search_proofs import SearchProofs
    from server.memory.api.models_lifecycle import MemoryStackOutput
    from server.memory.app.stack import CheckedStack

log = logging.getLogger(__name__)


def _without_transcript_rows(hits: list[Any]) -> list[Any]:
    """The pack is ambient recall (the prompt hook and every session start read it), so the
    agent's own trajectory transcript (rows like "Step 213/278 · After Bash `command=…`")
    stays out of it; `include_runs` is the pack's path to the trajectory, and `loom_search`
    still finds it. The hits' tags are asked for and dropped from the wire after the filter."""
    from server.memory.domain.transcript_rows import is_transcript_row

    kept = [h for h in hits if not is_transcript_row(getattr(h, "tags", None), "")]
    for h in kept:
        h.tags = None
    return kept


def _own_session(input: ContextPackInput) -> str | None:
    """The session the memories, decisions and procedures sections are bounded to: the
    request's under an `own_session` read scope (the request's own, or the token's
    ceiling), else none. Under a wider scope `session_id` names the session that reads,
    and what it reads here is what every earlier session wrote."""
    from server.auth.context import current_auth

    if effective_read_scope(input.read_scope, current_auth()) != "own_session":
        return None
    return named(input.session_id)


def _explore_this_pack(input: ContextPackInput, situation: str) -> bool:
    """Withhold the top procedure on this pack? The rate is the request's, else the
    deployment setting; the draw is a hash of the pack's identity and situation, so the same
    session asking the same thing gets the same answer and the rate holds across sessions."""
    import hashlib

    rate = float(input.procedure_explore_rate or 0.0)
    if rate <= 0.0:
        return False
    if rate >= 1.0:
        return True
    seed = "|".join(
        [
            input.org,
            input.namespace,
            str(input.session_id or ""),
            str(input.run_id or ""),
            situation.strip(),
        ]
    )
    draw = int(hashlib.sha256(seed.encode("utf-8")).hexdigest()[:8], 16) / float(2**32)
    return draw < rate


async def _advisory_health(
    input: ContextPackInput, wanted: Callable[[str], bool], put: Callable[..., None]
) -> None:
    """The store tells the agent when its namespace is being used as something other than a
    memory, at session start, without being asked. Cached per (org, namespace); nothing
    rendered when healthy; a failed lookup is an empty section, never an error."""
    from server.memory.app import namespace_health as _nh

    if not wanted("namespace_health"):
        return
    health = await _nh.namespace_health(input.org, input.namespace)
    if health is None:
        return
    body = _nh.render_health(input.namespace, health)
    if body:
        put(
            "namespace_health",
            body,
            source_count=len(health.findings),
            extra_meta={
                "criticals": health.criticals,
                "warnings": health.warnings,
                "codes": [f.code for f in health.findings],
            },
        )


def _guide_writer(guide: Any) -> str:
    """` by=<writer>` for a guide's head line. A token narrowed to one user is not told
    the writer; the line says so rather than `unknown`."""
    from server.identity.app.request_scope import request_narrowed

    return " by=hidden" if request_narrowed() else author_label([guide.updated_by])


async def _pack_namespace_guide(st: _PackState) -> None:
    """The namespace's guide (`namespace.guide_get`): what the namespace holds and
    how to use it, cut to the section budget, under a line naming its revision,
    writer and summary. Nothing when the namespace has none."""
    from server.identity.app.namespace_guide import current_guide

    input = st.input
    if not st.wanted("namespace_guide"):
        return
    guide = await current_guide(input.org, input.namespace)
    if not guide.found:
        return
    writer = _guide_writer(guide)
    body = guide_item(guide.revision, writer, guide.summary, guide.content)
    budget = _section_budget(input, "namespace_guide", st.default_section_tokens["namespace_guide"])
    # Measured as `put` stores it (escaped), which is what its trim cuts.
    if len(escape_data(body)) > budget:
        body = guide_item(guide.revision, writer, guide.summary, guide.content, cut=True)
    st.put(
        "namespace_guide",
        body,
        citations=[f"guide:{guide.revision}"],
        source_count=1,
        extra_meta={"revision": guide.revision},
    )


async def _advisory_mentor(
    input: ContextPackInput, wanted: Callable[[str], bool], put: Callable[..., None]
) -> None:
    """The store names the plane this agent is not using, from its own ledger profile, at
    session start. Cached per (org, namespace, agent); nothing rendered when no rule fires; a
    failed read is an empty section, never an error."""
    from server.insights.app import mentor as _mentor_svc

    if not wanted("mentor"):
        return
    profile = await _mentor_svc.mentor_profile(input.org, input.namespace, input.agent or "-")
    body = _mentor_svc.render_pack_section(profile)
    if body and profile is not None:
        put(
            "mentor",
            body,
            source_count=len(profile.hints),
            extra_meta={
                "codes": [h.code for h in profile.hints],
                "shown": [h.code for h in profile.hints[: _mentor_svc.PACK_MAX_HINTS]],
                "sessions": profile.sessions,
            },
        )


@dataclass(slots=True)
class _PackState:
    """What the section producers write and the assembly reads: the rendered
    sections and their meta (in completion order), whether any section was
    trimmed, and the procedure keys shown / withheld."""

    input: ContextPackInput
    default_section_tokens: dict[str, int]
    sections: dict[str, str] = field(default_factory=dict)
    section_meta: dict[str, dict[str, Any]] = field(default_factory=dict)
    truncated: bool = False
    shown_procedures: list[str] = field(default_factory=list)
    withheld_procedures: list[str] = field(default_factory=list)
    # Per section, the stored row (namespace, memory_key) behind each item line, in line
    # order; None for an item that is no stored row. The rows whose line the rendered pack
    # still holds are what the op records as served (`served_rows`).
    item_rows: dict[str, list[tuple[str, str] | None]] = field(default_factory=dict)
    # Beside `item_rows`, what a read receipt records for each item line: the row by its
    # key or at the version of the search hit the line was printed from, or the document
    # passage of a line that is no stored row.
    item_receipts: dict[str, list[Item | None]] = field(default_factory=dict)
    # Beside `item_rows`, the use guidance of each item line that has one.
    item_guidance: dict[str, list[ContextUseGuidance | None]] = field(default_factory=dict)
    # Beside `item_rows`, who said each item line cited from a meeting or chat.
    item_discussion: dict[str, list[ContextDiscussion | None]] = field(default_factory=dict)
    # The sections the request's `deadline_ms` stopped (`ContextPackOutput.partial`).
    cut: list[str] = field(default_factory=list)
    # The read behind `taken_up_others`, started by the first section that asks.
    taken_up: asyncio.Future[list[str]] | None = None
    # Whether the memories section's search is sent `namespace_scope: taken_up`.
    asked_taken_up: bool = False
    # The loop time at which the sections stop (`_sections_until`); None without a deadline.
    sections_until: float | None = None
    # The weekly count of the caller's ended session and branch memories
    # (`ContextPackOutput.scoped_ended`).
    scoped_ended: ScopedEnded | None = None
    # The read behind the startup slot (`_start_out_of_date`), running beside the
    # sections; None when the pack asked for no slot.
    out_of_date: asyncio.Task[OutOfDateSlot | None] | None = None
    # The slot as it resolved once the sections were gathered: the plain value the
    # renders read (`ContextPackOutput.out_of_date`).
    out_of_date_slot: OutOfDateSlot | None = None

    async def slot_result(self) -> OutOfDateSlot | None:
        """The startup slot: None when no slot was asked for or its read failed, which
        is noted and leaves every memory in the pack. Every caller waits for the one
        read, shielded, so a section the deadline cancels does not cancel it."""
        if self.out_of_date is None:
            return None
        try:
            return await asyncio.shield(self.out_of_date)
        except Exception as e:  # noqa: BLE001 — the slot is additive: a failed read keeps the pack's memories
            degradations.partial("context.pack", "out_of_date_unread", e)
            return None

    async def taken_up_others(self) -> list[str]:
        """The other memory namespaces of the caller's fan-out that the caller took up
        (`namespace_membership.taken_up`), in the fan-out's order. A grant decides what a
        request may read; this decides what a session is given unasked. One membership
        read a pack, whichever sections serve these namespaces."""
        if self.taken_up is None:
            self.taken_up = asyncio.ensure_future(_taken_up_others(self.input))
        return await self.taken_up

    def put(
        self,
        name: str,
        body: str,
        *,
        citations: list[str] | None = None,
        source_count: int = 0,
        extra_meta: dict[str, Any] | None = None,
        rows: list[tuple[str, str] | None] | None = None,
        receipts: list[Item | None] | None = None,
        guidance: list[UseGuidance | None] | None = None,
        discussion: list[DiscussionHit | None] | None = None,
    ) -> None:
        """`receipts` names what a read receipt records for each item line, in line
        order: a row of `rows` at the version its line was printed from, or the document
        passage a line holds. A section that passes none names its rows by key, for the
        notes of its read. `discussion` names, in line order, who said each line cited
        from a meeting or chat."""
        input = self.input
        default_section_tokens = self.default_section_tokens
        if not body:
            return
        self.item_rows[name] = list(rows or [])
        self.item_receipts[name] = (
            [Item(MEMORY, *row) if row else None for row in self.item_rows[name]]
            if receipts is None
            else list(receipts)
        )
        if guidance is not None:
            self.item_guidance[name] = [
                ContextUseGuidance(
                    section=name,
                    citation=citation,
                    item_index=index,
                    use_guidance=item,
                    upstream_changed=True if item.freshness.upstream == "changed" else None,
                )
                if item is not None
                else None
                for index, (citation, item) in enumerate(
                    zip(citations or [], guidance, strict=True)
                )
            ]
        if discussion is not None:
            self.item_discussion[name] = [
                ContextDiscussion(section=name, citation=citation, item_index=index, discussion=d)
                if d is not None
                else None
                for index, (citation, d) in enumerate(zip(citations or [], discussion, strict=True))
            ]
        if name in RECALLED_SECTIONS:
            body = escape_data(body)
        trimmed, was_truncated = _trim(
            body,
            _section_budget(input, name, default_section_tokens.get(name, 300)),
        )
        self.sections[name] = trimmed
        self.truncated = self.truncated or was_truncated
        _budget_chars = _section_budget(input, name, default_section_tokens.get(name, 300))
        meta = {
            "source_count": source_count,
            "citations": citations or [],
            "truncated": was_truncated,
            "char_count": len(trimmed),
            # Per-section pressure: how much of this section's own budget the
            # body used BEFORE trimming (>1.0 means it was cut).
            "tokens_budget": _budget_chars // 4,
            "fill_ratio": round(len(body) / _budget_chars, 3) if _budget_chars else 0.0,
        }
        if extra_meta:
            meta.update(extra_meta)
        self.section_meta[name] = meta

    def wanted(self, name: str) -> bool:
        return not self.input.only_sections or name in self.input.only_sections


# How long the startup slot's read may take, when the request's deadline leaves more.
_SLOT_TIMEOUT_S = 1.5  # not a setting: bounds what the slot adds to a session start


def _start_out_of_date(st: _PackState) -> None:
    """Start the startup slot's read beside the sections, for a startup pack whose hook
    prints the attention section (`attention_slot`) in a checkout (X-Loom-Repo). That
    opt-in alone lets the slot's memories leave the pack: the header alone, which the
    MCP transport sends too, changes nothing. The read stops at the request's deadline."""
    from server.memory.app.event_ref_reads import out_of_date_slot

    input = st.input
    tag = current_request_repo()
    if input.mode != "startup" or not input.attention_slot or not tag:
        return
    seconds = _SLOT_TIMEOUT_S
    if st.sections_until is not None:
        left = st.sections_until - asyncio.get_running_loop().time()
        seconds = max(0.0, min(seconds, left))
    read = out_of_date_slot(input.org, input.namespace, repo_tag=f"repo:{tag}")
    st.out_of_date = asyncio.create_task(asyncio.wait_for(read, seconds))


def _slot_keys(slot: OutOfDateSlot | None) -> set[str]:
    """The keys of the memories slot 1 prints, in the pack's namespace: they leave the
    pack's own sections, so each prints once. None for no slot."""
    return {item.memory_key for item in slot.items} if slot else set()


async def _pack_working_memory(st: _PackState) -> None:
    input = st.input
    if not st.wanted("working_memory"):
        return
    blocks, rendered = await _working_memory_layers(input)
    if rendered:
        st.put(
            "working_memory",
            rendered,
            citations=[f"working_memory:{b.block_key}" for b in blocks],
            source_count=len(blocks),
        )


async def _pack_memory_stack(st: _PackState, plan: ReadPlan) -> CheckedStack | None:
    if not st.wanted("memory_stack"):
        return None
    from server.memory.app.stack import run_checked_stack

    input, default_section_tokens = st.input, st.default_section_tokens
    stack_budget_chars = _section_budget(
        input,
        "memory_stack",
        default_section_tokens.get("memory_stack", 700),
    )
    return await run_checked_stack(
        MemoryStackInput(
            org=input.org,
            namespace=input.namespace,
            agent=input.agent,
            user_id=input.user_id,
            session_id=input.session_id,
            run_id=input.run_id,
            token_budget=max(200, stack_budget_chars // 4),
            include_knowledge=input.include_knowledge,
            knowledge_top_k=min(input.top_k, 5),
            seed_query=input.situation or input.query,
            procedure_limit=min(input.top_k, 5),
        ),
        plan,
    )


# The stack layers that list the namespace's memories, which slot 1's memories leave.
_SLOT_STACK_LAYERS = frozenset({"pinned", "recent_recall"})


def _put_memory_stack(st: _PackState, out: MemoryStackOutput) -> None:
    input = st.input
    if not out.entries:
        return
    lines: list[str] = []
    citations: list[str] = []
    rows: list[tuple[str, str] | None] = []
    # Beside `rows`: a stored row by its key, a knowledge entry by its document passage.
    receipts: list[Item | None] = []
    layers: list[str] = []
    guidance: list[UseGuidance | None] = []
    labels: list[str] = []  # the label each line prints, "" for none
    writer_shown = False  # a labelled line is a teammate's (its flag names a writer)
    printed = _slot_keys(st.out_of_date_slot)  # slot 1's memories print there alone
    for entry in out.entries:
        layer = entry.section
        if (
            layer in _SLOT_STACK_LAYERS
            and (entry.namespace or input.namespace) == input.namespace
            and entry.memory_key in printed
        ):
            continue
        if layer not in layers:
            layers.append(layer)
        cite = f"stack:{layer}/{entry.memory_key or entry.memory_type}"
        citations.append(cite)
        guidance.append(getattr(entry, "use_guidance", None))
        stored = layer in STACK_ROW_LAYERS and entry.memory_key
        row = (entry.namespace or input.namespace, entry.memory_key) if stored else None
        rows.append(row)
        receipts.append(Item(MEMORY, *row) if row else getattr(entry, "_document", None))
        author = author_label([entry.actor]) if layer in STACK_ROW_LAYERS else ""
        cited = label_part(f"{layer}/{entry.memory_key}")
        # A pinned or recent row is decided: only an event, an upstream change or its
        # scope labels it.
        event = getattr(entry, "event", None)
        label = served_label.line_label(
            "",
            "",
            event,
            upstream=getattr(entry, "_upstream_change", None),
            scope=getattr(entry, "_scope_label", ""),
        )
        labels.append(label)
        # Every stored line prints `by=`, the caller's own too: the flag says whose it is.
        writer_shown = writer_shown or bool(event and event.writer)
        lines.append(one_item(f"- [{cited}{author}] {served_label.lead(label)}{entry.value}"))
    legend = served_label.legend(labels, writer_shown=writer_shown)
    st.put(
        "memory_stack",
        # The legend line is no item (no `- `), so the items stay aligned with `rows`.
        "\n".join([legend, *lines] if legend else lines),
        citations=citations,
        rows=rows,
        receipts=receipts,
        guidance=guidance,
        source_count=len(citations),
        extra_meta={
            "stack_layers": layers,
            "tokens_used": out.tokens_used,
            "tokens_budget": out.tokens_budget,
            "stack_truncated": out.truncated,
        },
    )


async def _pack_profile(st: _PackState) -> None:
    input = st.input
    if not st.wanted("profile"):
        return
    from server.memory.app.profile import handle_profile_render

    out = await handle_profile_render(
        ProfileRenderInput(
            org=input.org,
            namespace=input.namespace,
            agent=input.agent,
            user_id=input.user_id,
            session_id=input.session_id,
            run_id=input.run_id,
            format="xml",
            scope="namespace",
            read_scope=input.read_scope,
        )
    )
    if out.rendered:
        st.put(
            "profile",
            out.rendered,
            citations=[f"profile:{label}" for label in out.labels],
            source_count=out.section_count,
        )


def _value_text(v: Any) -> str:
    """A stored value as text: a JSON-encoded string ('"…"') decoded to the bare text, a
    dict or list as compact JSON."""
    if isinstance(v, str):
        try:
            dec = json.loads(v)
            return dec if isinstance(dec, str) else v
        except Exception:  # noqa: BLE001 — not JSON: the raw text
            return v
    return json.dumps(v, default=str)


def _startup_listing(
    input: ContextPackInput, namespace: str, line: ServeLine
) -> tuple[Any, dict[str, Any]]:
    """The identity and the statement flags under which a pack lists `namespace`'s rows
    with no query: the home namespace's pins and recent rows, and another namespace's
    pins, on the request's `line`."""
    import server.memory.store as memory_repo

    # The user SENTINEL ("-") means unset, as on the query path; "*" drops the axis. The
    # session axis is bound only under an own_session read scope (`_own_session`).
    ident = memory_repo.Identity(
        org=input.org,
        namespace=namespace,
        agent="*",
        user_id=named(input.user_id) or "*",
        session_id=_own_session(input) or "*",
    )
    # Transcripts, the duplicate, superseded, proposed, lapsed and undecided rows and the
    # rows off the request's line leave in the statement, before the limit, or they would
    # take listed rows' places: an undecided memory answers queries, never session start.
    # Across sessions the recall also leaves out what an unfiltered memory.search does
    # (session replays, profiles, reflections).
    shape: dict[str, Any] = {
        "exclude_high_sensitivity": True,
        "exclude_transcripts": True,
        "include_duplicates": False,
        "include_superseded": False,
        "include_proposed": False,
        "include_lapsed": False,
        "exclude_undecided": True,
        "exclude_memory_types": (
            excluded_from_unfiltered_search() if ident.session_id == "*" else []
        ),
        "order_by": "created_at_desc",
        "scope": request_scope(),
        "line": line,
    }
    return ident, shape


async def _listed_guidance(
    org: str, rows: list[Any]
) -> tuple[list[UseGuidance], list[EventFlag | None], list[UpstreamFlag | None]]:
    """The use guidance of each listed row, built on the revision the listing read, the
    event flag of each row that is out of date and the newest change of each row a memory
    it rests on changed."""
    return await recall_guidance_with_events(
        org,
        [
            dict(row.model_dump(), content_sha256=row_content_sha256(row))
            if hasattr(row, "model_dump")
            else {}
            for row in rows
        ],
    )


async def _pack_startup_recall(st: _PackState) -> None:
    """Zero-query startup recall: at session start an agent wants cheap
    pins + recency, not a paid semantic search. Pull pinned memories first,
    then the most-recent active ones (recency-ordered), read their code links
    as a search does, dedup, and render the memories block — no embedding
    round-trip. Fires only for mode='startup' with no query; real queries still
    go through search."""
    input = st.input
    default_section_tokens = st.default_section_tokens
    import server.memory.store as memory_repo
    from server.memory.app.code_link_reads import annotate_hits

    ident, shape = _startup_listing(
        input, input.namespace, await current_serve_line(input.org, input.namespace)
    )
    k = input.top_k
    try:
        pinned = await memory_repo.list_by_namespace(ident, pinned_only=True, limit=k, **shape)
        recent = await memory_repo.list_by_namespace(ident, limit=k * 2, **shape)
    except Exception as e:  # noqa: BLE001 — recall is best-effort
        degradations.partial("context.pack", "startup_recall_dropped", e)
        log.warning("context.pack startup recall failed: %s", e)
        return

    hits = [
        SimpleNamespace(
            row=r, memory_key=r.memory_key, _row_identity=(r.agent, r.user_id, r.session_id)
        )
        for r in [*pinned, *recent]  # pins first, then recency
        if r.status in ("active", "conflicted")
    ]
    # Before the dedup by key and the cut to k, so a memory left out for gone code, or one
    # the repository's instruction file already carries, gives its place to the next
    # listed row; the recent listing is 2k rows and is not read again.
    await annotate_hits(input, hits)
    stated = await drop_stated(
        input.org, input.namespace, hits, op="context.pack", surface="startup"
    )
    # A memory slot 1 prints leaves before the cut too, so the listing still shows k rows.
    printed = _slot_keys(await st.slot_result())
    by_key: dict[str, Any] = {}
    for h in hits:
        if h.memory_key not in printed:
            by_key.setdefault(h.memory_key, h)
    hits = list(by_key.values())[:k]
    if not hits:
        return
    for h in hits:
        note_row(h.row)  # the revision this recall read

    guidance, flags, upstream = await _listed_guidance(input.org, [h.row for h in hits])
    labels = [
        # No undecided row is listed: a pinned idea prints the option alone, and only an
        # event, an upstream change or the row's scope labels a row.
        served_label.line_label("", "", flag, upstream=changed, scope=printed_scope_label(h))
        for h, flag, changed in zip(hits, flags, upstream, strict=True)
    ]
    evidence = [
        EvidenceItem(
            citation=f"memory:{input.namespace}/{r.memory_key}",
            text=_code_now(h, flag or changed) + memory_stage.decided_value(_value_text(r.value)),
            served_label=label,
            source="fact",
            group=f"fact:{input.namespace}",
            score=float(r.confidence or 0.0),
            temporal_anchor=(
                r.valid_at.isoformat()
                if r.valid_at
                else r.created_at.isoformat()
                if r.created_at
                else ""
            ),
            conflict=(r.status == "conflicted"),
            author=_writer_label([getattr(r, "actor", "")]),
            code_state=_code_label(h),
            code_rev=str(getattr(h, "code_rev", "") or ""),
            # the row's first write: a pin, a lock or a write of the text moves
            # `updated_at`, never this
            code_first_written=r.created_at.isoformat() if r.created_at else "",
            use_guidance=use_guidance,
            changed_in=session_change.changed_in(getattr(r, "tags", None)),
        )
        for h, use_guidance, flag, changed, label in zip(
            hits, guidance, flags, upstream, labels, strict=True
        )
        for r in [h.row]
    ]
    packed = pack_evidence(
        evidence,
        char_budget=_section_budget(
            input,
            "memories",
            default_section_tokens.get("memories", 300),
        ),
    )
    row_of = {f"memory:{input.namespace}/{h.memory_key}": h.memory_key for h in hits}
    meta: dict[str, Any] = {
        "recall_mode": "startup_pins_recency",
        "query_free": True,
        "evidence_groups": packed.groups,
        "evidence_truncated": packed.truncated,
    }
    if stated:  # left out while nothing was dropped
        meta["in_instruction_file_dropped"] = stated
    st.put(
        "memories",
        packed.rendered,
        citations=packed.citations,
        rows=[(input.namespace, row_of[c]) for c in packed.citations],
        guidance=[item.use_guidance for item in packed.kept],
        source_count=packed.source_count,
        extra_meta=meta,
    )


# The other namespaces one pack serves, and the pinned rows of each. The section's budget
# is split between the namespaces served: one served alone has room for five one-line
# rows beside its guide, and each of three that have a guide for about two.
_OTHER_NAMESPACES = 3  # not a setting: the section's token budget is the caller's knob
_OTHER_NAMESPACE_PINS = 5  # not a setting: the section's token budget is the caller's knob
# The taken-up namespaces one pack reads to find the ones to serve, at a guide read and
# a pin read each.
_OTHER_NAMESPACES_READ = 9  # not a setting: bounds the guide and pin reads at eighteen statements
# The namespaces the section's last line names of those it does not serve.
_OTHER_NAMESPACES_NAMED = 5  # not a setting: keeps one line of the section short


async def _taken_up_others(input: ContextPackInput) -> list[str]:
    """`_PackState.taken_up_others`, read: the fan-out's own gates decide what is
    readable, and `taken_up` only narrows it."""
    from server.identity.app.namespace_membership import taken_up_memory_namespaces

    return await taken_up_memory_namespaces(input.org, input.namespace)


@dataclass(frozen=True, slots=True)
class _OtherNamespace:
    """What a pack read of another namespace: its current guide and its pinned rows."""

    namespace: str
    guide: Any
    pins: list[Any]


async def _read_other_namespace(input: ContextPackInput, namespace: str) -> _OtherNamespace:
    """The guide and the newest pinned rows of `namespace`, listed as the home namespace's
    startup recall lists its own (`_startup_listing`): no high-sensitivity row, no
    transcript, no duplicate, superseded, proposed, lapsed or undecided row, inside the
    request's read scope. The limit therefore counts `active` and `conflicted` rows only. A
    pin the request's repository already carries in an instruction file is left out after
    the limit (`drop_stated`)."""
    import server.memory.store as memory_repo
    from server.identity.app.namespace_guide import current_guide

    ident, shape = _startup_listing(
        input, namespace, await current_serve_line(input.org, namespace)
    )
    guide = await current_guide(input.org, namespace)
    pins = await memory_repo.list_by_namespace(
        ident,
        pinned_only=True,
        limit=_OTHER_NAMESPACE_PINS,
        **shape,
    )
    listed = [SimpleNamespace(row=pin, memory_key=pin.memory_key) for pin in pins]
    await drop_stated(input.org, namespace, listed, op="context.pack", surface="other_namespaces")
    return _OtherNamespace(namespace, guide, [hit.row for hit in listed])


async def _other_namespaces_to_serve(
    input: ContextPackInput, taken: list[str]
) -> tuple[list[_OtherNamespace], list[str]]:
    """The first three of `taken`, in its order, that have a guide or a pinned row, and
    the namespaces left for the section's last line: the ones after them that have
    either, and the ones not read. Reads three at a time and stops at three found or
    nine read, so a caller whose first three have something pays for those alone."""
    readable = taken[:_OTHER_NAMESPACES_READ]
    found: list[_OtherNamespace] = []
    read = 0
    while len(found) < _OTHER_NAMESPACES and read < len(readable):
        batch = readable[read : read + _OTHER_NAMESPACES]
        others = await gather_or_cancel(*(_read_other_namespace(input, ns) for ns in batch))
        found += [other for other in others if other.guide.found or other.pins]
        read += len(batch)
    rest = [other.namespace for other in found[_OTHER_NAMESPACES:]] + taken[read:]
    return found[:_OTHER_NAMESPACES], rest


def _other_guide_item(namespace: str, guide: Any, room: int) -> str:
    """Another namespace's guide as one item of at most `room` characters: a head line
    naming the namespace, the revision, the writer and the summary, with the text
    indented under it. A cut one ends with the call that reads it whole. '' when the
    namespace has no guide, or `room` holds no head line beside that call."""
    if not guide.found:
        return ""
    label = f"- [{label_part(f'guide:{namespace}/{guide.revision}')}{_guide_writer(guide)}]"
    # Escaped as `put` stores it, so the cut is made on the stored length.
    item = escape_data(one_item(f"{label} {guide.summary}".rstrip() + f"\n{guide.content}"))
    if len(item) <= room:
        return item
    pointer = f"\n  (full text: namespace.guide_get namespace={namespace})"
    kept = room - len(pointer)
    return item[:kept].rstrip() + pointer if kept >= len(escape_data(label)) else ""


def _other_pins(
    namespace: str,
    pins: list[Any],
    listed: list[tuple[UseGuidance, EventFlag | None, UpstreamFlag | None]],
    room: int,
) -> PackedEvidence:
    """Another namespace's pinned rows as evidence lines of at most `room` characters,
    in the order listed (newest first), each with its use guidance and its label (out of
    date, upstream changed, or its scope), from `listed`. Every line names its writer:
    none of them is in the `memories` section, where a line with no `by=` is the
    reader's own."""
    evidence = [
        EvidenceItem(
            citation=f"memory:{namespace}/{r.memory_key}",
            text=memory_stage.decided_value(_value_text(r.value)),
            # A pin is decided: only an event, an upstream change or its scope labels it.
            served_label=served_label.line_label(
                "", "", flag, upstream=changed, scope=line_scope_label(r.tags)
            ),
            source="fact",
            group=f"fact:{namespace}",
            temporal_anchor=(
                r.valid_at.isoformat()
                if r.valid_at
                else r.created_at.isoformat()
                if r.created_at
                else ""
            ),
            conflict=(r.status == "conflicted"),
            author=author_label([getattr(r, "actor", "")]),
            use_guidance=use_guidance,
        )
        for r, (use_guidance, flag, changed) in zip(pins, listed, strict=True)
    ]
    return pack_evidence(evidence, char_budget=room, max_per_group=_OTHER_NAMESPACE_PINS)


def _more_namespaces(rest: list[str]) -> str:
    """The section's last line, with the newline before it: how many namespaces
    `_other_namespaces_to_serve` left for it, the first of them by name, and how to
    read one. '' when it left none."""
    if not rest:
        return ""
    names = ", ".join(rest[:_OTHER_NAMESPACES_NAMED])
    return f"\n({len(rest)} more: {names}; ask with namespace={rest[0]})"


async def _pack_other_namespaces(st: _PackState) -> None:
    """The guide and the pinned rows of the first three other memory namespaces the caller
    took up (`_PackState.taken_up_others`) that have either (`_other_namespaces_to_serve`):
    what a shared namespace's members agreed every session starts with. Pins only, never the
    newest rows, so the bytes change only when someone pins, unpins or edits a guide, a
    pin lapses, or a PR or issue a pin names merges or closes. The section's budget is
    split evenly between the namespaces served, and a guide takes at most half of its
    namespace's share; the namespaces whose pinned rows did not all fit are named in the
    section's `pins_cut`. Nothing for a request narrowed to one user or session. A failed
    guide or pin read raises, and the section is left out whole. A failed guidance read
    leaves the pin's guidance `unknown` and is named in `degraded`."""
    from server.identity.app.request_scope import request_narrowed

    input = st.input
    if not st.wanted("other_namespaces") or request_narrowed():
        return
    served, rest = await _other_namespaces_to_serve(input, await st.taken_up_others())
    if not served:
        return
    budget = _section_budget(
        input, "other_namespaces", st.default_section_tokens["other_namespaces"]
    )
    more = _more_namespaces(rest)
    # A share ends with the newline that joins it to the next part.
    room = (budget - len(more)) // len(served) - 1
    parts: list[str] = []
    citations: list[str] = []
    rows: list[tuple[str, str] | None] = []
    guidance: list[UseGuidance | None] = []
    shown: list[str] = []
    pins_cut: list[str] = []
    # One guidance read for the pins of every namespace served.
    all_guidance, all_flags, all_upstream = await _listed_guidance(
        input.org, [pin for other in served for pin in other.pins]
    )
    listed = iter(zip(all_guidance, all_flags, all_upstream, strict=True))
    for other in served:
        guide = _other_guide_item(other.namespace, other.guide, (room + 1) // 2)
        listed_pins = [next(listed) for _ in other.pins]
        packed = _other_pins(
            other.namespace,
            other.pins,
            listed_pins,
            room - (len(guide) + 1 if guide else 0),
        )
        if guide:
            parts.append(guide)
            citations.append(f"guide:{other.namespace}/{other.guide.revision}")
            rows.append(None)  # a guide is no memory row: it has no receipt
            guidance.append(None)  # and no use guidance
        if packed.rendered:
            parts.append(packed.rendered)
            citations.extend(packed.citations)
            guidance.extend(item.use_guidance for item in packed.kept)
            # Of two rows under one key the newer is printed (`pack_evidence`).
            row_of: dict[str, Any] = {}
            for r in other.pins:
                row_of.setdefault(f"memory:{other.namespace}/{r.memory_key}", r)
            for cite in packed.citations:
                note_row(row_of[cite])  # the revision this section read
                rows.append((other.namespace, str(row_of[cite].memory_key)))
        if guide or packed.rendered:
            shown.append(other.namespace)
        if packed.truncated:
            pins_cut.append(other.namespace)
    if not parts:
        return
    st.put(
        "other_namespaces",
        "\n".join(parts) + more,
        citations=citations,
        rows=rows,
        guidance=guidance,
        source_count=len(rows),
        extra_meta={"namespaces": shown, "pins_cut": pins_cut},
    )


async def _pack_skills(st: _PackState) -> None:
    """One line for each published skill of the pack's namespace, then of the other
    memory namespaces the caller took up (`_PackState.taken_up_others`), that asks to
    be listed (`skills.session_listing`). A line is no fetch: `skill.get` loads the
    skill and notes the receipt. The bytes change only when a skill is published or
    archived, a description changes or the caller takes up a namespace. A failed
    taken-up read lists the pack's namespace alone. Nothing for a request narrowed to
    one user or session. A failed listing read raises, and the section is left out."""
    from server.identity.app.request_scope import request_narrowed
    from server.identity.app.skills import session_listing

    input = st.input
    if not st.wanted("skills") or request_narrowed():
        return
    try:
        others = await st.taken_up_others()
    except Exception as e:  # noqa: BLE001 — the pack's own namespace is listed without the others
        degradations.partial("context.pack", "skills_home_only", e)
        log.warning("context.pack: skills of other namespaces not listed: %s", e)
        others = []
    budget = _section_budget(input, "skills", st.default_section_tokens["skills"])
    listing = await session_listing(input.org, [input.namespace, *others], budget)
    if not listing.body:
        return
    st.put(
        "skills",
        listing.body,
        citations=[f"skill:{skill}" for skill in listing.skills],
        source_count=len(listing.skills),
        extra_meta={"left_out": listing.left_out},
    )


_KeyWriters = dict[tuple[str, str], list[dict[str, str]]]


def _writer_label(actors: Any) -> str:
    """` by=<actor>` for a memory line (`author_label`: `unknown` for a row with no
    recorded writer); '' when its one writer is the caller's own principal
    (`writer_actor`). A memory line with no `by=` is therefore the reader's own write,
    and every other person's write names its writer."""
    names = {a for a in actors or [] if a}
    mine = writer_actor()
    return "" if mine and names == {mine} else author_label(names)


def _hit_author(
    actors: _KeyWriters,
    input: ContextPackInput,
    h: Any,
    *,
    label: Callable[[Any], str] = author_label,
) -> str:
    """` by=` for the row a hit came from, as `label` writes it: `author_label` for a
    decision line, which names every writer, and `_writer_label` for a memory line.
    Rows under the hit's key are narrowed by the identity the hit carries (user, session,
    agent, where the leg read them); when the rows left were written by more than one
    actor the label says `unknown`, never a writer whose row this may not be."""
    # Governed text is the approved shared copy, not a same-key private row.
    if getattr(h, "governed", False):
        return author_label([])
    rows = actors.get(hit_row(h, input.namespace)) or []
    is_fact_row = names_row(h) and getattr(h, "source", "fact") != "chunk"
    row = hit_row_key(h, input.namespace) if is_fact_row else None
    # A fact hit names its memory row. A chunk's identity is its chunk row's, and a shared
    # hit's the promoted row's, which has no actor here: both narrow by the hit's own
    # user, session and agent fields.
    narrow: list[tuple[str, Any]]
    if row is not None and row.agent != SHARED_AGENT:
        narrow = [("agent", row.agent), ("user_id", row.user_id), ("session_id", row.session_id)]
    else:
        narrow = [
            ("user_id", getattr(h, "user_id", "")),
            ("session_id", getattr(h, "session_id", "")),
            ("agent", getattr(h, "_row_agent", None)),
        ]
    for col, value in narrow:
        if value:
            rows = [r for r in rows if r[col] == value]
    names = {r["actor"] for r in rows}
    return label(names if len(names) == 1 else [])


async def _hit_actors(input: ContextPackInput, hits: list[Any]) -> _KeyWriters:
    """Each hit's recorded writers, read inside the request's read scope. {} when the
    read fails: the lines then say by=unknown rather than naming anyone."""
    import server.memory.store as memory_repo

    try:
        return await memory_repo.actors_by_key(
            input.org,
            [hit_row(h, input.namespace) for h in hits],
            scope=request_scope(),
        )
    except Exception as e:  # noqa: BLE001 — authorship labels are best-effort; lines say by=unknown
        degradations.partial("context.pack", "authors_unknown", e)
        log.warning("context.pack: memory authors unavailable: %s", e)
        return {}


def _code_label(hit: Any) -> str:
    """The hit's code state as a line's label: `<state>@<commit>` when a commit put it
    there (`code_change.label`), the state alone otherwise; '' when it names no code."""
    state, commit = _code_state_and_commit(hit)
    return code_change.label(state, commit) or state


def _code_state_and_commit(hit: Any) -> tuple[str, str]:
    """The hit's `code_state` and `code_changed_since`."""
    return (
        str(getattr(hit, "code_state", "") or ""),
        str(getattr(hit, "code_changed_since", "") or ""),
    )


def _code_now(hit: Any, quiet: Any) -> str:
    """`(code moved: …) ` ahead of the text of a hit whose code is now at another name or
    path than it was written against (`code_moved`); '' otherwise, and on the line of an
    out-of-date or upstream-changed hit (`quiet`), whose label is its one parenthetical.
    The line's label carries the state."""
    if quiet:
        return ""
    moved = code_change.note("", moved=getattr(hit, "code_moved", None) or [])
    return f"{moved.lstrip()} " if moved else ""


def _line_text(hit: Any) -> str:
    """The hit's excerpt for its line, without the ` (#<key>)` it ends with
    (`build_excerpt`) when the line's citation shows that key as stored: the key is
    then on the line once. A key the label escapes (`label_part`) stays after the text
    as written, where a reader copies it from."""
    text = str(hit.content_excerpt or "")
    key = str(hit.memory_key)
    return text.removesuffix(f" (#{key})") if label_part(key) == key else text


def _stored_text(hit: Any) -> str | None:
    """The text of a hit's stored value when its excerpt (`build_excerpt`) holds all of
    it: the excerpt without the key it ends with, read as the JSON string it is. None for
    an excerpt cut short of its value, and for a value that is no string."""
    text = str(hit.content_excerpt or "").removesuffix(f" (#{hit.memory_key})")
    try:
        decoded = json.loads(text)
    except ValueError:
        return None
    return decoded if isinstance(decoded, str) else None


def _session_changes(served: list[tuple[str, Any, tuple[str, ...]]]) -> dict[str, Any]:
    """`session_changes` for the memories section's meta, absent when it lists nothing:
    by citation, the commit of each record served that states code as it was before a
    change its session made, and what to state of a fix record whose commit a checkout
    holds (`session_change.served`). A client that holds the checkout reads from it
    which records its checkout already holds the change of. `served` is (citation, hit,
    the hit's tags) in line order."""
    changes = {
        cite: note
        for cite, hit, tags in served
        if (note := session_change.served(tags, _stored_text(hit), _line_text(hit)))
    }
    return {"session_changes": changes} if changes else {}


# A record with more places than this is listed with none: the list rides every pack
# that serves it, and a part of it would not say which code the record is about.
_PLACES_PER_RECORD = 6


def _code_places(served: list[tuple[str, Any]], namespace: str) -> dict[str, Any]:
    """`code_places` for the memories section's meta, absent when it lists nothing: by
    citation, the `path`, `name` and `code_namespace` of the code each record served is
    linked to and was found at (`code_change.LOCATED`, read from the hit's `_code_links`),
    each place once, in path order. A client that holds the checkout reads from it which
    records `memory.for_file` gives it at the read of one of those files, so a place is
    listed only where that read reaches the record: `memory.for_file` reads the request's
    own namespace (`namespace`, the pack's) and the code namespace it follows links into,
    so a record in any other namespace has no place listed. `served` is (citation, hit)
    in line order."""
    places: dict[str, list[dict[str, str]]] = {}
    for cite, hit in served:
        home = str(getattr(hit, "namespace", "") or namespace)
        found = sorted(
            {
                (
                    str(link["path"]),
                    str(link.get("qualified_name") or ""),
                    str(link["code_namespace"]),
                )
                for link in getattr(hit, "_code_links", None) or ()
                if link["state"] in code_change.LOCATED
                and link["path"]
                and home in (namespace, link["code_namespace"])
            }
        )
        if 0 < len(found) <= _PLACES_PER_RECORD:
            places[cite] = [{"path": p, "name": n, "code_namespace": c} for p, n, c in found]
    return {"code_places": places} if places else {}


# A decision record's stage as the memory stage of its row.
_RECORD_STAGES = {"proposed": "undecided", "decided": "decided"}


async def _pack_decisions_from_hits(
    st: _PackState, decision_hits: list[Any], actors: _KeyWriters, *, abstained: bool
) -> None:
    """Decision-typed hits leave the memories block and render as their
    own tagged section with the structured record (scenario, outcome,
    realized outcome). One search, two planes on the wire: the reader
    sees which plane each line came from. An undecided decision (a proposed record,
    or an idea a coding session floated) is labelled before its text, the section opens
    with the label legend, and its outcome is not called decided."""
    from server.memory.app.search.scoring import one_per_key

    input = st.input
    # a decision recorded in several sessions is one line
    decision_hits = one_per_key(decision_hits, input.namespace)
    keys = [str(h.memory_key) for h in decision_hits]
    records: dict[str, dict[str, Any]] = {}
    # The records are read by key alone, across users: a bounded read keeps the hit's excerpt.
    # So does a `reviewed_only` pack: a record read by key may be another writer's row, or
    # may have changed after the review, and the hit's text is what the review covers.
    by_key = not request_scope().narrowed and not input.reviewed_only
    try:
        from server.core.ch import get_client
        from server.memory.app.decision import _decision_records

        if by_key:
            records = await _decision_records(get_client(), input.org, input.namespace, keys)
    except Exception as e:  # noqa: BLE001 — the excerpt is the fallback
        degradations.partial("context.pack", "decision_records_unread", e)
        log.warning("context.pack: decision records unavailable: %s", e)
    lines: list[str] = []
    citations: list[str] = []
    labels: list[str] = []  # the label each line prints, "" for none
    for h in decision_hits:
        ns = getattr(h, "namespace", "") or input.namespace
        rec = records.get(str(h.memory_key)) or {}
        excerpt = str(getattr(h, "content_excerpt", "") or "").strip()
        if rec and getattr(h, "use_guidance", None) is not None:
            # The record is read by key, so bind its statement to the guided revision. The
            # stored excerpt is compared, never its served text.
            statement = memory_value(rec, proposed=rec.get("stage") == "proposed")
            digest = getattr(h, "_guidance_content_sha256", "")
            matches = served_content_sha256(statement) == digest if digest else statement == excerpt
            if ns != input.namespace or not matches:
                rec = {}
        # The hit's stage is read from its tags, so a hit with no record is labelled too;
        # a hit whose tags were not read takes its record's.
        record_stage = _RECORD_STAGES.get(str(rec.get("stage") or ""), "")
        stage = str(getattr(h, "stage", "") or "") or record_stage
        event = getattr(h, "event", None)
        label = served_label.line_label(
            stage,
            str(getattr(h, "said_by", "") or ""),
            event,
            contradicted_on=str(getattr(h, "contradicted_by_user", "") or ""),
            upstream=getattr(h, "upstream_change", None),
            scope=printed_scope_label(h),
        )
        labels.append(label)
        served = served_label.text(
            excerpt, stage, str(getattr(h, "memory_type", "") or ""), json_text=True
        )
        scenario = str(rec.get("scenario") or "").strip() or served
        made = str(rec.get("made_at") or "")[:10]
        author = _hit_author(actors, input, h)
        line = f"- [{label_part(f'{ns}/{h.memory_key}')}{author}]"
        # The event's or upstream label is the line's one parenthetical: no code note
        # beside it.
        quiet = event or label.startswith(served_label.UPSTREAM_MARK)
        line += (f" {made}" if made else "") + ("" if quiet else code_change.hit_note(h))
        line += f" {served_label.lead(label)}{scenario}{_record_tail(rec, stage)}"
        lines.append(one_item(line))
        citations.append(f"decision:{ns}/{h.memory_key}")
    # Every decision line names its writer (`by=`), so the said part says whose that is.
    opening = [
        code_change.compared(_code_state_and_commit(h)[0] for h in decision_hits),
        served_label.legend(labels, writer_shown=True),
    ]
    lines[:0] = [sentence for sentence in opening if sentence]
    st.put(
        "decisions",
        "\n".join(lines),
        citations=citations,
        # An abstaining search's rows are no answer: the answer marks them so, and a
        # client drops them (the prompt-recall hook does), so none counts as served. The
        # text still prints them, so each has its receipt.
        rows=None if abstained else [hit_row(h, input.namespace) for h in decision_hits],
        receipts=[hit_item(h, input.namespace) for h in decision_hits],
        guidance=[getattr(h, "use_guidance", None) for h in decision_hits],
        source_count=len(decision_hits),
    )


def _record_tail(rec: dict[str, Any], stage: str) -> str:
    """What a decisions line adds from its record: the outcome (` → decided: …` on a
    decided line; an undecided line's label already says so, and "proposed" is never
    printed), the reasoning it states and the realized outcome."""
    tail = ""
    if outcome := str(rec.get("outcome") or "").strip():
        tail += f" → decided: {outcome}" if stage == "decided" else f" → {outcome}"
    if states_reason(rec):
        tail += f" (because {str(rec.get('reasoning') or '').strip()[:160]})"
    if realized := str(rec.get("realized_outcome") or "").strip():
        succ = rec.get("success")
        verdict = " (succeeded)" if succ is True else " (failed)" if succ is False else ""
        tail += f"; realized: {realized}{verdict}"
    return tail


def _hit_citation(h: Any, home: str) -> str:
    """`memory:<namespace>/<key>` of a search hit, with `#<resource>` for one that names
    a source resource; a hit with no namespace is of the pack's own (`home`)."""
    cite = f"memory:{h.namespace or home}/{h.memory_key}"
    resource = getattr(h, "source_resource_id", "") or ""
    return f"{cite}#{resource}" if resource else cite


def _hit_evidence(
    h: Any, home: str, *, group: str, score: float, author: str, changed_in: str = ""
) -> EvidenceItem:
    """A search hit as one line of a recalled section. Its section says which group it
    is capped in, the score it is ordered by, how its writer is named and whether the
    session-change comparison applies. The hit's stage serves its text and, with its
    event, labels the line (`served_label`)."""
    stage = str(getattr(h, "stage", "") or "")
    event = getattr(h, "event", None)
    served = served_label.text(
        _line_text(h), stage, str(getattr(h, "memory_type", "") or ""), json_text=True
    )
    label = served_label.line_label(
        stage,
        str(getattr(h, "said_by", "") or ""),
        event,
        contradicted_on=str(getattr(h, "contradicted_by_user", "") or ""),
        upstream=getattr(h, "upstream_change", None),
        scope=printed_scope_label(h),
    )
    return EvidenceItem(
        citation=_hit_citation(h, home),
        text=_code_now(h, event or label.startswith(served_label.UPSTREAM_MARK)) + served,
        served_label=label,
        source=getattr(h, "source", "fact") or "fact",
        group=group,
        score=score,
        # Prefer the in-text event date (temporal_anchor) over the session date
        # (valid_at): the rendered date is when the event happened, falling back to
        # when it was discussed.
        temporal_anchor=(getattr(h, "temporal_anchor", "") or getattr(h, "valid_at", "") or ""),
        # the row state rides `status`; `memory_type` is never "conflicted"
        conflict=getattr(h, "status", "") == "conflicted",
        author=author,
        derived_from=tuple(getattr(h, "derived_from", None) or ()),
        code_state=_code_label(h),
        code_rev=str(getattr(h, "code_rev", "") or ""),
        code_written=str(getattr(h, "created_at", "") or ""),
        use_guidance=getattr(h, "use_guidance", None),
        changed_in=changed_in,
        rest_call=rest_call(h),
    )


def _asks_taken_up(st: _PackState) -> bool:
    """Whether the pack's memory search is asked for the taken-up hits: the request
    names the scope, wants the `memories` section, has a query, and is not narrowed to
    one user or session."""
    from server.identity.app.request_scope import request_narrowed

    input = st.input
    return bool(
        input.namespace_scope == "taken_up"
        and st.wanted("memories")
        and input.query
        and not request_narrowed()
    )


async def _taken_up_scope(st: _PackState) -> list[str]:
    """The namespaces the pack's memory search reads under `namespace_scope: taken_up`:
    the ones the caller took up (`_PackState.taken_up_others`, the read `other_namespaces`
    and `skills` share). [] when the request does not ask (`_asks_taken_up`) or the caller
    took none up: the search is then sent with no scope. A failed take-up read is named
    in `degraded` and the home memories are served without the hits."""
    if not _asks_taken_up(st):
        return []
    try:
        return await st.taken_up_others()
    except Exception as e:  # noqa: BLE001 — the home memories are served without the taken-up hits
        degradations.partial("context.pack", "taken_up_memories_dropped", e)
        log.warning("context.pack: taken-up namespaces not read: %s", e)
        return []


def _taken_up_bound(input: ContextPackInput) -> float:
    """The seconds the pack's search holds its answer for the taken-up hits at most:
    the search's own bound, or a quarter of the request's deadline when that is less.
    The search cuts it further by the time the sections have left (`taken_up.resolved`)."""
    return (
        min(taken_up.BOUND_S, input.deadline_ms / 4000) if input.deadline_ms else taken_up.BOUND_S
    )


def _put_taken_up(st: _PackState, taken: list[Any], out: Any) -> None:
    """The `taken_up_memories` section: the search's taken-up hits, one line each, in
    the search's order. Every line names its namespace and its writer (the reader's own
    row included): none of them is in the `memories` section, where a line with no `by=`
    is the reader's own. A decision-typed hit stays a line here; the `decisions` section
    holds the pack's own namespace's. A taken-up hit is never an abstained one, so each
    printed row is named as served, under the namespace that holds it. A hit's text is
    its excerpt, which alone can be as long as the section: a line longer than its share
    of the section is cut and ends with the `memory.get` that reads the row, or with the
    bare mark where that call leaves the share no text (`cut_to_fit`). A hit whose label
    fills its share is left out and `evidence_truncated` is true; with every hit left
    out there is no section."""
    input = st.input
    budget = _section_budget(
        input, "taken_up_memories", st.default_section_tokens["taken_up_memories"]
    )
    whole = [
        _hit_evidence(
            h,
            input.namespace,
            group=f"taken_up:{h.namespace}",
            score=float(h.similarity or 0.0),
            author=author_label([getattr(h, "author", "")]),
        )
        for h in taken
    ]
    evidence = cut_to_fit(whole, [_get_call(h, input) for h in taken], char_budget=budget)
    packed = pack_evidence(evidence, char_budget=budget)
    hit_behind = {id(item): h for item, h in zip(evidence, taken, strict=True)}
    printed = [hit_behind[id(item)] for item in packed.kept]
    st.put(
        "taken_up_memories",
        packed.rendered,
        citations=packed.citations,
        rows=[hit_row(h, input.namespace) for h in printed],
        receipts=[hit_item(h, input.namespace) for h in printed],
        guidance=[item.use_guidance for item in packed.kept],
        source_count=packed.source_count,
        extra_meta={
            "namespaces": list(dict.fromkeys(str(h.namespace) for h in printed)),
            "namespaces_skipped": list(out.namespaces_skipped),
            # also when a hit's label filled its share and the hit has no line
            "evidence_truncated": packed.truncated or not all(item.text for item in evidence),
        },
    )


# The hits a startup pack's search asks for beyond `top_k`, so the undecided hits it
# drops do not leave the primer short.
STARTUP_UNDECIDED_SLACK = 5  # not a setting: a few more rows scored by the same search
# The hits every pack's search asks for beyond `top_k`, so the hits off the request's line
# it drops (`serve_line.pack_hits`) do not leave the section short.
OUT_OF_LINE_SLACK = 5  # not a setting: room for scoped hits a pack drops


def _decided_only(hits: list[Any]) -> list[Any]:
    """`hits` without the undecided ones (`memory_stage`)."""
    return [h for h in hits if getattr(h, "stage", "") != "undecided"]


async def _pack_memories(st: _PackState) -> None:
    input = st.input
    default_section_tokens = st.default_section_tokens
    if not st.wanted("memories"):
        return
    if not input.query:
        # Zero-query startup pack: opinionated pins+recency recall so a
        # session bootstrap gets useful memories without a paid search.
        # Other modes stay query-driven (no query → no memories section). The recall is
        # a listing, which no review check filters: a `reviewed_only` pack leaves the
        # section out and names it (`_name_left_out`). A listing takes no scan slot.
        if input.mode == "startup" and not input.reviewed_only:
            await _as_listing(_pack_startup_recall(st))
        return
    from server.memory.app.search import handle_memory_search

    # The block assembler runs inside memory.search, so thread pack's
    # per-section budget down in TOKENS to match it. _section_budget
    # returns chars (tokens*4); convert back.
    _memories_token_budget = (
        _section_budget(input, "memories", default_section_tokens.get("memories", 300)) // 4
    )
    others = await _taken_up_scope(st)
    st.asked_taken_up = bool(others)
    # The user SENTINEL ("-") means unset; memory.search reads None as "no filter", so
    # map it rather than filtering on a literal "-". The session filters only under an
    # own_session read scope; otherwise it rides as the reader's, for the ledgers.
    search_input = MemorySearchInput(
        org=input.org,
        namespace=input.namespace,
        agent="*",
        user_id=named(input.user_id),
        session_id=_own_session(input),
        read_scope=input.read_scope,
        query=input.query,
        # The hits off the request's line, and at session start the undecided hits, are
        # dropped below, so the search asks for a few more, and the section is not left
        # short.
        top_k=input.top_k
        + OUT_OF_LINE_SLACK
        + (STARTUP_UNDECIDED_SLACK if input.mode == "startup" else 0),
        exclude_keys=input.exclude_keys,
        auto_touch=False,
        quality_filter=True,  # facts, not junk
        bodies="full",  # the pack budgets tokens itself, not the excerpt tier
        short_summaries=True,  # a summary's head, so it leaves the budget to the rest
        recipe=(
            "quality"
            if input.mode == "debug"
            else "fast"
            if input.mode == "startup"
            else "balanced"
        ),
        # The review check serves no chunk, so a `reviewed_only` pack asks for none.
        include_top_n_unmatched=20 if input.include_chunks and not input.reviewed_only else 0,
        include_tags=True,
        reviewed_only=input.reviewed_only,
        # Unset, the search follows the deployment's default scope.
        namespace_scope="taken_up" if others else None,
    )
    search_input._context_pack_block_tokens = int(_memories_token_budget)
    search_input._reader_session_id = named(input.session_id)
    # A pack runs on every chat turn: its read costs embeddings and ClickHouse reads,
    # and no LLM call in any mode, while the recipe keeps its recall width, less the
    # set-expansion legs. A caller that wants those or the recipe's LLM legs calls
    # memory.search.
    search_input._llm_free = True
    # A taken-up hit off the line gives its place before the search cuts them.
    search_input._serve_line = line = await current_serve_line(input.org, input.namespace)
    # The search reads the list this pack resolved: one take-up read a pack. Its wait
    # for the taken-up hits ends while the sections have time left, so a home answer
    # that came in time is this section's whatever a taken-up namespace does.
    scope = (
        taken_up.resolved(others, seconds=_taken_up_bound(input), due=st.sections_until)
        if others
        else nullcontext()
    )
    with scope:
        out = await handle_memory_search(search_input)
    found = list(out.results or [])
    taken_up_found = list(out.taken_up_results)
    if input.mode == "startup":
        # An undecided memory answers queries, never the primer.
        found = _decided_only(found)
        taken_up_found = _decided_only(taken_up_found)
    found, taken_up_found = pack_hits(found, taken_up_found, line, top_k=input.top_k)
    # read before the filter below takes the tags off the hits
    tags_of = {id(h): tuple(getattr(h, "tags", None) or ()) for h in found}
    hits = _without_transcript_rows(found)
    # A memory slot 1 prints leaves both the memories and the decisions sections.
    if printed := _slot_keys(await st.slot_result()):
        hits = [
            h
            for h in hits
            if (h.namespace or input.namespace) != input.namespace or h.memory_key not in printed
        ]
    actors = await _hit_actors(input, hits) if hits else {}
    if input.include_decisions and st.wanted("decisions"):
        decision_hits = [h for h in hits if str(getattr(h, "memory_type", "") or "") == "decision"]
        if decision_hits:
            dec_ids = {id(h) for h in decision_hits}
            hits = [h for h in hits if id(h) not in dec_ids]
            await _pack_decisions_from_hits(st, decision_hits, actors, abstained=out.abstain)
    # Put whatever the home search found: a taken-up row is the answer exactly when
    # the pack's own namespace has none. No await from here to the `memories` put, so
    # a deadline that stops this section leaves the taken-up one out with it.
    if taken := _without_transcript_rows(taken_up_found):
        _put_taken_up(st, taken, out)
    _put_memories(st, out, hits, actors, tags_of)


def _put_memories(
    st: _PackState,
    out: MemorySearchOutput,
    hits: list[Any],
    actors: _KeyWriters,
    tags_of: dict[int, tuple[str, ...]],
) -> None:
    """The `memories` section: the search's hits as evidence lines within the section's
    budget. The search's `identity` block prints nothing but one line for each name a
    person marked not an entity: first in the section, inside its budget, or alone when
    no hit is printed."""
    input = st.input
    hidden = "\n".join(
        hidden_name_line(entry.asked, entry.namespace, input.namespace)
        for entry in out.identity or ()
        if entry.hidden
    )
    if not hits:
        st.put("memories", hidden)  # the lines alone: an empty body puts no section
        return
    section = _MemoryLines(input.namespace)
    for h in hits:
        ns = h.namespace or input.namespace
        source = getattr(h, "source", "fact") or "fact"
        resource = getattr(h, "source_resource_id", "") or ""
        # A governed definition is its own group, so the per-group cap never moves one
        # below another row.
        group = (
            f"governed:{h.memory_key}"
            if getattr(h, "governed", None)
            else resource or f"{source}:{ns}"
        )
        item = _hit_evidence(
            h,
            input.namespace,
            group=group,
            score=float(getattr(h, "rank_score", 0.0) or 0.0),
            author=_hit_author(actors, input, h, label=_writer_label),
            changed_in=session_change.changed_in(tags_of[id(h)]),
        )
        section.add(item, h)
    room = _section_budget(input, "memories", st.default_section_tokens.get("memories", 300))
    if hidden:
        room -= len(hidden) + 1  # the lines and their newline lead the section
    packed = pack_evidence(
        section.with_other_claims(),
        char_budget=room,
        # Keep relevance (rank) order in the packed block; the event
        # date rides each line as a label, not as a sort key.
    )
    # The citations of the hits printed: another definition's line is no hit.
    hit_of = section.hit_of
    cited = [c for c in packed.citations if c in hit_of]
    st.put(
        "memories",
        "\n".join(part for part in (hidden, packed.rendered) if part),
        citations=packed.citations,
        # see _pack_decisions_from_hits: an abstaining search shows no answer
        rows=None if out.abstain else [section.row_of[c] for c in packed.citations],
        # Two rows of one key share a citation and one is printed: the receipt names
        # that one, at its own version.
        receipts=[section.receipt_of[id(item)] for item in packed.kept],
        guidance=[item.use_guidance for item in packed.kept],
        source_count=packed.source_count,
        extra_meta={
            "evidence_groups": packed.groups,
            "evidence_truncated": packed.truncated,
            "abstain": out.abstain,
            "abstain_reason": out.abstain_reason,
            "retrieval_confidence": out.retrieval_confidence,
            "retrieval_risk": out.retrieval_risk,
            "route_agreement": out.route_agreement,
            **_session_changes([(c, hit_of[c], tags_of[id(hit_of[c])]) for c in cited]),
            **_code_places([(c, hit_of[c]) for c in cited], input.namespace),
        },
    )


@dataclass
class _MemoryLines:
    """The `memories` section's hits as its lines, and what each line stands for."""

    home: str  # the pack's namespace
    items: list[EvidenceItem] = field(default_factory=list)
    hits: list[Any] = field(default_factory=list)
    # By citation: the stored row behind the line (a chunk's parent), and its first hit.
    row_of: dict[str, tuple[str, str]] = field(default_factory=dict)
    hit_of: dict[str, Any] = field(default_factory=dict)
    # By the `id` of a line's item, what a read receipt records for it.
    receipt_of: dict[int, Item | None] = field(default_factory=dict)

    def add(self, item: EvidenceItem, hit: Any) -> None:
        self.items.append(item)
        self.hits.append(hit)
        self.row_of[item.citation] = hit_row(hit, self.home)
        self.hit_of.setdefault(item.citation, hit)

    def with_other_claims(self) -> list[EvidenceItem]:
        """The section's items with the other claims of its disputed definitions, as the
        dispute mark of each definition hit serves them. A disputed definition's item
        carries, for `pack_evidence`, the citations of the claims its own mark lists
        and the mark's `incomplete` (`EvidenceItem.others`).

        Another claim is data: an item of its own after its definition's line, under a
        lead that prefers no claim, with its own writer label, never the definition's.
        A claim that is itself a hit is printed once, where it ranks, and its text
        starts with the lead. A printed claim is a row of the section, with a receipt
        at the version the mark names and no guidance of its own."""
        home = self.home
        # Only a hit of the pack's namespace can be a claim of its definitions.
        keys = [h.memory_key if (h.namespace or home) == home else "" for h in self.hits]
        details = [
            getattr(getattr(h, "use_guidance", None), "definition_dispute", None) for h in self.hits
        ]
        leads, under = place_dispute_items(list(zip(keys, details, strict=True)))
        cited: dict[str, str] = {}
        for key, item in zip(keys, self.items, strict=True):
            if key:
                cited.setdefault(key, item.citation)
        lines: list[EvidenceItem] = []
        for hit, item, detail, lead, claims in zip(
            self.hits, self.items, details, leads, under, strict=True
        ):
            line = replace(item, text=f"{lead} {item.text}") if lead else item
            if detail is not None and disputed(detail):
                listed = tuple(
                    cited.get(o.memory_key) or f"memory:{home}/{o.memory_key}"
                    for o in detail.others
                )
                line = replace(line, others=OtherDefinitions(listed, detail.incomplete))
            lines.append(line)
            self.receipt_of[id(line)] = hit_item(hit, home)
            versions = {i.key: i for i in other_claims(getattr(hit, "use_guidance", None), home)}
            for claim in claims:
                other = EvidenceItem(
                    citation=f"memory:{home}/{claim.memory_key}",
                    text=f"{claim.lead} {claim.body}",
                    author=_writer_label([claim.actor]),
                    follows=item.citation,
                )
                lines.append(other)
                self.row_of[other.citation] = (home, claim.memory_key)
                self.receipt_of[id(other)] = versions.get(claim.memory_key)
        return lines


async def _pack_procedures(st: _PackState) -> None:
    input = st.input
    if not st.wanted("procedures"):
        return
    situation = input.situation or input.query
    if not situation:
        return
    from server.memory.app.procedure import handle_procedure_match, own_procedures

    # Two-factor match when the caller separated the state it is in from
    # the objective it pursues: the situation scores the precondition
    # axis, the query the goal axis. One string alone matches by situation.
    goal = (
        input.query.strip()
        if input.situation and input.query and input.query.strip() != situation.strip()
        else None
    )
    match_input = ProcedureMatchInput(
        org=input.org,
        namespace=input.namespace,
        agent="*",
        user_id=input.user_id,
        session_id=_own_session(input) or _WM_SENTINEL,
        situation=situation,
        goal=goal,
        top_k=min(input.top_k, 5),
    )
    match_input._serve_line = await current_serve_line(input.org, input.namespace)
    out = await handle_procedure_match(match_input)
    matches = own_procedures(list(out.matches))
    explore_meta: dict[str, Any] = {}
    if matches and _explore_this_pack(input, situation):
        # Exploration: withhold the top match so the ledger learns how the run goes without
        # it. Deterministic per (org, namespace, session, run, situation): a session that
        # asks twice gets the same answer twice.
        held = matches.pop(0)
        st.withheld_procedures.append(str(held.memory_key))
        explore_meta = {"explore": True, "withheld": [str(held.memory_key)]}
    if matches:
        lines = []
        citations = []
        for m in matches:
            steps = "; ".join(m.steps[:6])
            citations.append(f"procedure:{m.namespace}/{m.memory_key}")
            st.shown_procedures.append(str(m.memory_key))
            # Trust labels ride the line: an unexercised machine-mined
            # procedure is advice to weigh, not a script; fail-prone steps
            # are pitfalls the runs exposed.
            status = getattr(m, "status", "authored")
            label = " (unproven)" if status == "candidate" else ""
            prone = list(getattr(m, "fail_prone_steps", []) or [])
            avoid = f" | pitfalls: {'; '.join(prone[:3])}" if prone else ""
            lines.append(_procedure_line(m, label, steps, avoid))
        st.put(
            "procedures",
            "\n".join(lines),
            citations=citations,
            rows=[(str(m.namespace or input.namespace), str(m.memory_key)) for m in matches],
            guidance=[getattr(m, "use_guidance", None) for m in matches],
            source_count=len(matches),
            extra_meta=explore_meta or None,
        )


async def _pack_knowledge(
    st: _PackState, request: SearchRequest | None, plan: ReadPlan
) -> CheckedPassages | None:
    if request is None:
        return None
    from server.knowledge.app.knowledge_search import not_noise
    from server.knowledge.app.source_passages import collect

    # A worker copy's source state is read with the passages' marks (`CheckedPack._marked`).
    return await collect(request, plan, st.input.agent, keep=not_noise())


def _knowledge_item(
    input: ContextPackInput, h: _SearchHit, place: int, results: int
) -> EvidenceItem:
    """A passage's line: cited by its section, not just its document, when the chunk knows
    where it sits (`knowledge:ns/uri#A > B > C`); a passage of a meeting or chat dated by
    when it was said and labelled with who said it (`discussion_hits.evidence_labels`)."""
    from server.knowledge.app import discussion_hits

    said = h.discussion
    return EvidenceItem(
        citation=(
            f"knowledge:{h.namespace or input.namespace}/{h.source_uri}"
            + (f"#{h.section}" if getattr(h, "section", "") else "")
        ),
        # a section an open mark ranks lower is led by the note a hit carries
        text=f"{h.stale_note.strip()}\n{h.content}" if h._lowered_by is not None else h.content,
        source="knowledge",
        group=h.source_uri,
        # The passages come in served order, a stale one already moved below its fresh
        # peers: the pack sorts by score, so each scores by its place, not its rank score.
        score=float(results - place),
        temporal_anchor=discussion_hits.said_day(said) if said is not None else "",
        use_guidance=getattr(h, "use_guidance", None),
        discussion_labels=discussion_hits.evidence_labels(said, source_link=h.source_link)
        if said is not None
        else "",
    )


def _put_knowledge(st: _PackState, results: list[_SearchHit]) -> None:
    input, default_section_tokens = st.input, st.default_section_tokens
    if results:
        evidence = [
            _knowledge_item(input, h, place, len(results)) for place, h in enumerate(results)
        ]
        packed = pack_evidence(
            evidence,
            char_budget=_section_budget(
                input,
                "knowledge",
                default_section_tokens.get("knowledge", 300),
            ),
        )
        # A passage is no stored row: the section names no served row, and a receipt
        # for the chunk each printed line came from.
        hit_behind = {id(item): h for item, h in zip(evidence, results, strict=True)}
        st.put(
            "knowledge",
            packed.rendered,
            citations=packed.citations,
            receipts=[document_item(hit_behind[id(item)], input.namespace) for item in packed.kept],
            guidance=[item.use_guidance for item in packed.kept],
            discussion=[hit_behind[id(item)].discussion for item in packed.kept],
            source_count=packed.source_count,
            extra_meta={
                "evidence_groups": packed.groups,
                "evidence_truncated": packed.truncated,
            },
        )


async def _pack_conversations(st: _PackState) -> None:
    """Past-session turns that match the query, by words alone: a turn near in meaning but
    not about the prompt would be injected without the agent asking. The section is left
    out unless a turn holds two of the query's rare words (one under `history_cue`, whose
    own words never count). The request's current session is already in context and is
    not searched. A failure of this section leaves the rest of the pack (`_optional_section`)."""
    from server.auth.fanout import namespaces_to_search
    from server.knowledge.app import session_search

    input = st.input
    if not st.wanted("conversations"):
        return
    if not input.include_conversations or not input.query.strip():
        return
    if request_scope().narrowed:
        return  # conversations carry no user bound this leg can apply
    query = _without_cue_words(input.query) if input.history_cue else input.query
    if not bm25.query_tokens(query, min_len=bm25.MIN_TERM_LEN):
        return  # nothing but the cue, or words too short to index
    namespaces, _skipped = await namespaces_to_search(input.org, input.namespace, "all_mine")
    page = await session_search.search(
        session_search.SessionQuery(
            org=input.org,
            namespace=input.namespace,
            agent="*",
            namespaces=namespaces,
            query=query,
            phrase=None,
            mode="lexical",
            order="relevance",
            since=None,
            until=None,
            mine=False,
            thread_id=None,
            role=None,
            run_id=None,
            user_id=None,
            top_k=input.top_k,
            lexical_weight=1.0,
            scope=request_scope(),
            exclude_thread=named(input.session_id),
        )
    )
    # Rare words of the query one turn must hold: one with a history cue, which is the
    # other half of the evidence that the turn is about the prompt.
    need = 1 if input.history_cue else 2
    if not any(h.rare_matched >= need for h in page.hits):
        return
    lines = [turn_line(h, home=input.namespace) for h in page.hits]
    char_budget = _section_budget(
        input, "conversations", st.default_section_tokens.get("conversations", 300)
    )
    rendered, fitted = fit_lines(CONVERSATIONS_HEADER, lines, char_budget)
    shown = page.hits[:fitted]
    st.put(
        "conversations",
        rendered,
        citations=[h.ref for h in shown],
        source_count=len(shown),
        extra_meta={"lexical_hits": len(shown), "evidence_truncated": len(shown) < len(lines)},
    )


def _without_cue_words(query: str) -> str:
    """`query` without the words of a history cue ("why did we", "last time"): under a cue
    they would count as rare words of a short prompt and match turns that merely hold
    them."""
    return " ".join(
        w for w in query.split() if w.strip(string.punctuation).casefold() not in HISTORY_CUE_WORDS
    )


async def _pack_runs(st: _PackState) -> None:
    input = st.input
    # The manifest of recent sessions and runs, for the agent that reads its own history.
    # Opt-in; identity-scoped; fail-open inside runs_manifest.
    if not st.wanted("runs") or not input.include_runs:
        return
    if request_scope().narrowed:
        return  # the manifest reads every session of a user, past a session bound
    from server.memory.app.runs_manifest import runs_manifest

    body, count = await runs_manifest(
        org=input.org,
        namespace=input.namespace,
        agent=input.agent,
        user_id=input.user_id,
        limit=int(input.runs_limit),
    )
    if body:
        st.put("runs", body, source_count=count, extra_meta={"sessions": count})


# The sections that search. Under the Postgres authority their reads share the pack's one
# claim on the org's scan slots (`run_checked_pack`). The others are listings, whose own
# reads take no slot, as outside a pack; a search one runs (the stack's procedure match and
# knowledge layer) counts on the pack's claim.
_SEARCHES = frozenset({"memories", "procedures", "knowledge", "conversations"})


async def _as_listing[T](work: Awaitable[T]) -> T:
    """`work` as a listing of the pack: its own reads take no scan slot, and a search it
    runs counts on the pack's claim."""
    with scan_slots.listing():
        return await work


async def _optional_section(name: str, work: Awaitable[Any]) -> Any:
    try:
        return await work
    except Exception as error:  # noqa: BLE001 — a failed optional section leaves other sections available
        degradations.partial("context.pack", f"{name}_dropped", error)
        log.warning("context.pack: section %s failed: %s", name, error)
        return None


# Of a request's `deadline_ms`, the share its sections have, counted from the request's
# arrival. The caller has its answer inside the deadline when the round trip and the
# pack's assembly fit in the rest; nothing here bounds those two.
_SECTION_SHARE = 0.75


def _sections_until(input: ContextPackInput) -> float | None:
    """The loop time at which the sections stop; None without a deadline."""
    if not input.deadline_ms:
        return None
    left = input.deadline_ms * _SECTION_SHARE / 1000.0 - request_work.age_s()
    return asyncio.get_running_loop().time() + left


async def _sections_by(
    until: float, sections: dict[str, Awaitable[Any]], cut: list[str]
) -> list[Any]:
    """Each section's result at loop time `until`, in the dict's order. A section still
    running then yields None and is named in `cut`, and its task is cancelled; an inference
    thread or a ClickHouse statement it started is not stopped with it."""
    tasks = {name: asyncio.ensure_future(work) for name, work in sections.items()}
    try:
        left = max(0.0, until - asyncio.get_running_loop().time())
        done, _ = await asyncio.wait(tasks.values(), timeout=left)
        cut.extend(name for name, task in tasks.items() if task not in done)
        return [task.result() if task in done else None for task in tasks.values()]
    finally:
        for task in tasks.values():
            task.cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)


def _section_work(
    st: _PackState, request: SearchRequest | None, plan: ReadPlan
) -> dict[str, Awaitable[Any]]:
    """The producer of every section but `decisions` and `taken_up_memories`, which the
    memories section writes from its hits."""
    input = st.input
    return {
        "skills": _pack_skills(st),
        "other_namespaces": _pack_other_namespaces(st),
        "working_memory": _pack_working_memory(st),
        "profile": _pack_profile(st),
        "namespace_health": _advisory_health(input, st.wanted, st.put),
        "namespace_guide": _pack_namespace_guide(st),
        "mentor": _advisory_mentor(input, st.wanted, st.put),
        "memory_stack": _pack_memory_stack(st, plan),
        "memories": _pack_memories(st),
        "procedures": _pack_procedures(st),
        "knowledge": _pack_knowledge(st, request, plan),
        "conversations": _pack_conversations(st),
        "runs": _pack_runs(st),
    }


# The weekly count of ended scoped memories runs beside the sections, under this name; it
# is no section and renders nothing.
_SCOPED_ENDED = "scoped_ended"


async def _pack_scoped_ended(st: _PackState) -> None:
    """A startup pack that names `scoped_ended_since` counts the caller's session and
    branch memories that ended since then. A read that fails is noted by `scoped_ended`
    and leaves no count, as one the deadline cuts does: the plugin asks again."""
    input = st.input
    if input.mode == "startup" and input.scoped_ended_since is not None:
        since = to_naive_utc(input.scoped_ended_since)
        st.scoped_ended = await scoped_ended(input.org, input.namespace, since)


# The sections a `reviewed_only` pack never serves: listings and other planes, which hold
# no review by another person and are cut before a filter could run.
_NEVER_REVIEWED: tuple[str, ...] = (
    "skills",
    "other_namespaces",
    "working_memory",
    "profile",
    "namespace_health",
    "namespace_guide",
    "mentor",
    "memory_stack",
    "procedures",
    "knowledge",
    "conversations",
    "runs",
)
# The request flag a section is served under, for the sections that have one.
_ASKED_BY_FLAG = {
    "knowledge": "include_knowledge",
    "conversations": "include_conversations",
    "runs": "include_runs",
}
_LEFT_OUT = {"skipped": "reviewed_only"}


def _name_left_out(st: _PackState) -> None:
    """Name, in `section_meta`, each section a `reviewed_only` pack leaves out that the
    request asked for: one of `_NEVER_REVIEWED` the request wants (and whose flag is
    set, for the three served under one), and `memories` for a pack with no query, whose
    startup recall is a listing. A named section has no body and no block."""
    input = st.input
    for name in _NEVER_REVIEWED:
        flag = _ASKED_BY_FLAG.get(name)
        if st.wanted(name) and (flag is None or getattr(input, flag)):
            st.section_meta[name] = dict(_LEFT_OUT)
    if st.wanted("memories") and not input.query:
        st.section_meta["memories"] = dict(_LEFT_OUT)


def _left_out_line(section_meta: dict[str, dict[str, Any]]) -> str:
    """The last line of a `reviewed_only` pack's text: the sections left out, in the
    order of `section_meta` (block order). "" when none is."""
    names = [name for name, meta in section_meta.items() if meta.get("skipped") == "reviewed_only"]
    return f"Left out (reviewed_only): {', '.join(names)}" if names else ""


async def _gather_sections(
    st: _PackState, request: SearchRequest | None, plan: ReadPlan, until: float | None = None
) -> tuple[CheckedStack | None, CheckedPassages | None]:
    input = st.input
    if input.reviewed_only:
        # The memory search alone runs: its check filters the rows before the cut, and
        # the `decisions` and `taken_up_memories` sections are written from its hits. No
        # producer of another section is started (`_name_left_out`).
        work: dict[str, Awaitable[Any]] = {"memories": _pack_memories(st)}
    else:
        work = _section_work(st, request, plan)
    sections: dict[str, Awaitable[Any]] = {
        name: _optional_section(name, task if name in _SEARCHES else _as_listing(task))
        for name, task in work.items()
    }
    if not input.reviewed_only:
        sections[_SCOPED_ENDED] = _as_listing(_pack_scoped_ended(st))
    if until is None:
        answers = await gather_or_cancel(*sections.values())
    else:
        cut: list[str] = []
        answers = await _sections_by(until, sections, cut)
        # an unfinished count leaves no section out: the pack answers no count
        st.cut.extend(name for name in cut if name != _SCOPED_ENDED)
        # the decisions section is written from the memories section's hits
        if "memories" in st.cut and input.include_decisions and st.wanted("decisions"):
            st.cut.append("decisions")
        # and so is the taken-up section, for a request the scope applied to
        if "memories" in st.cut and st.asked_taken_up:
            st.cut.append("taken_up_memories")
    # Read by name: a section added to `work` moves no other section's answer.
    results = dict(zip(sections, answers, strict=True))
    return (
        cast("CheckedStack | None", results.get("memory_stack")),
        cast("CheckedPassages | None", results.get("knowledge")),
    )


def _in_block_order(
    st: _PackState,
) -> tuple[dict[str, str], dict[str, dict[str, Any]], list[tuple[str, str]]]:
    """The sections and their meta in block order, and every section name
    in that order paired with its body (empty when it rendered nothing)."""
    input = st.input
    ordered_names = _ordered_section_names(input.block_order)
    # The section coroutines run concurrently and each writes its own key into
    # `sections` / `section_meta` when it finishes, so insertion order is completion order:
    # two identical calls could serialise the same content with the keys in a different
    # order. Provider prompt caches (and any KV-cache layer in front of a self-hosted engine)
    # match on a byte-identical prefix, so a reordered key is a cache miss on everything
    # after it. Rebuild both dicts in block order so the wire bytes are a function of the
    # content alone.
    sections = {name: st.sections[name] for name in ordered_names if st.sections.get(name)}
    section_meta = {
        name: st.section_meta[name] for name in ordered_names if name in st.section_meta
    }
    ordered = [(name, sections.get(name, "")) for name in ordered_names]
    return sections, section_meta, ordered


def _context_blocks(
    ordered: list[tuple[str, str]], section_meta: dict[str, dict[str, Any]]
) -> list[ContextBlock]:
    """One ContextBlock per section that rendered, priority = block order."""

    blocks = [
        ContextBlock(
            label=_BLOCK_LABELS.get(name, name),
            section=name,
            rendered=body,
            tokens_estimate=_tokens_estimate(body),
            citations=list(section_meta.get(name, {}).get("citations") or []),
            priority=idx,
            truncated=bool(section_meta.get(name, {}).get("truncated")),
            source_count=int(section_meta.get(name, {}).get("source_count") or 0),
        )
        for idx, (name, body) in enumerate(ordered)
        if body
    ]
    return blocks


def _clone_pack(prefix: _PackState) -> _PackState:
    return _PackState(
        input=prefix.input,
        default_section_tokens=dict(prefix.default_section_tokens),
        sections=dict(prefix.sections),
        section_meta=copy.deepcopy(prefix.section_meta),
        truncated=prefix.truncated,
        shown_procedures=list(prefix.shown_procedures),
        withheld_procedures=list(prefix.withheld_procedures),
        item_rows={name: list(rows) for name, rows in prefix.item_rows.items()},
        item_receipts={name: list(items) for name, items in prefix.item_receipts.items()},
        item_guidance={name: list(items) for name, items in prefix.item_guidance.items()},
        item_discussion={name: list(items) for name, items in prefix.item_discussion.items()},
        cut=list(prefix.cut),
        scoped_ended=prefix.scoped_ended,
        # the resolved value only: no render waits for the read
        out_of_date_slot=prefix.out_of_date_slot,
    )


def _put_optional(
    st: _PackState,
    name: str,
    put: Callable[[_PackState], None],
    contributions: set[str] | None = None,
) -> _PackState:
    staged = _clone_pack(st)
    try:
        put(staged)
    except Exception as error:  # noqa: BLE001 — a failed optional renderer leaves its prefix intact
        degradations.partial("context.pack", f"{name}_dropped", error)
        log.warning("context.pack: section %s failed: %s", name, error)
        return st
    if contributions is not None and staged != st:
        contributions.add(name)
    return staged


def _render_checked_pack(
    prefix: _PackState,
    stack: MemoryStackOutput | None,
    hits: list[_SearchHit] | None,
    *,
    contributions: set[str] | None = None,
) -> ContextPackOutput:
    st = _clone_pack(prefix)
    if stack is not None:
        st = _put_optional(
            st, "memory_stack", lambda target: _put_memory_stack(target, stack), contributions
        )
    if hits is not None:
        st = _put_optional(
            st, "knowledge", lambda target: _put_knowledge(target, hits), contributions
        )
    input = st.input
    sections, section_meta, ordered = _in_block_order(st)
    blocks = _context_blocks(ordered, section_meta)
    # The sections served on top of `token_budget` lengthen the pack by what they hold,
    # so the home sections are cut where they are cut without them.
    added = added_chars(ordered, ADDED_SECTIONS, st.default_section_tokens)
    for name, chars in added.items():
        section_meta[name]["added_chars"] = chars
    char_budget = int(input.token_budget) * 4 + sum(added.values())
    # The line that names the sections left out is reserved inside the budget before the
    # sections are fitted, so the cut never falls in it.
    left_out = _left_out_line(section_meta)
    reserved = len(left_out) + 2 if left_out else 0
    present, rendered_parts, rendered, was_truncated = _render_pack(ordered, char_budget - reserved)
    truncated = st.truncated or was_truncated
    stable_sections, prefix_len, stable_hash = _stable_prefix(
        input, present, rendered_parts, rendered
    )

    shown = [name for name, _ in present]
    # Per section, the item lines whose guidance the pack lists.
    guided = served_item_counts(rendered, shown, require_citation=True)
    # The line is the whole text when no section has any.
    text = "\n\n".join(part for part in (rendered, left_out) if part)
    out = ContextPackOutput(
        procedure_keys=list(dict.fromkeys(st.shown_procedures)),
        procedure_keys_withheld=list(dict.fromkeys(st.withheld_procedures)),
        rendered=text,
        sections=sections,
        blocks=blocks,
        use_guidance=[
            item
            for name, lines in guided.items()
            for item in st.item_guidance.get(name, [])[:lines]
            if item is not None
        ],
        discussion=[
            item
            for name, lines in guided.items()
            for item in st.item_discussion.get(name, [])[:lines]
            if item is not None
        ],
        section_meta=section_meta,
        section_count=len([v for v in sections.values() if v]),
        truncated=truncated,
        token_budget=input.token_budget,
        mode=input.mode,
        tokens_estimate=_tokens_estimate(text),
        fill_ratio=round(home_tokens(text, present, added) / input.token_budget, 3)
        if input.token_budget
        else 0.0,
        stable_sections=stable_sections,
        stable_prefix_chars=prefix_len,
        stable_hash=stable_hash,
        partial=bool(st.cut),
        partial_reason=(
            f"deadline {input.deadline_ms} ms: {', '.join(st.cut)} not finished" if st.cut else ""
        ),
        scoped_ended=st.scoped_ended,
        out_of_date=st.out_of_date_slot,
    )
    out._served_rows = served_rows(rendered, shown, st.item_rows)
    # A listed guidance that holds a dispute mark serves the other definitions' text, so
    # each is an item too, in the namespace of the row it is listed with.
    out._served_items = served_rows(rendered, shown, st.item_receipts) + [
        other
        for name, lines in guided.items()
        for receipt, item in zip(
            st.item_receipts.get(name, [])[:lines],
            st.item_guidance.get(name, [])[:lines],
            strict=False,
        )
        if receipt is not None and item is not None
        for other in other_claims(item.use_guidance, receipt.namespace)
    ]
    return out


@dataclass
class CheckedPack:
    _prefix: _PackState
    _stack: CheckedStack | None
    _direct: CheckedPassages | None
    marked: bool
    lost: bool = False
    _contributions: set[str] = field(default_factory=set, init=False)
    _ordinary_mode: bool = field(default=False, init=False)
    _failed: bool = field(default=False, init=False)
    _ordinary_ready: bool = field(default=False, init=False)
    _output: ContextPackOutput | None = field(default=None, init=False)
    _checking: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)

    def publication_proofs(self) -> tuple[SearchProofs, ...]:
        if self._ordinary_mode or self.lost or self._failed:
            return ()
        proofs: list[SearchProofs] = []
        if "knowledge" in self._contributions and self._direct is not None:
            proofs.extend(self._direct.publication_proofs())
        if "memory_stack" in self._contributions and self._stack is not None:
            proofs.extend(self._stack.publication_proofs())
        return tuple(proofs)

    async def _marked(self, hits: list[_SearchHit]) -> list[_SearchHit]:
        """The passages with what their documents say: use guidance by the code each
        section describes and whether a worker copy's source is syncing, and those a mark
        ranks lower led by its note and moved down."""
        from server.knowledge.app import hit_marks

        return await hit_marks.mark_passages(self._prefix.input.org, hits, op="context.pack")

    def fresh(self) -> bool:
        if self._failed:
            return False
        if self._ordinary_mode:
            return self._ordinary_ready
        return all(
            child is None or (not child.lost and child.fresh())
            for child in (self._direct, self._stack)
        )

    async def _fallback(self) -> ContextPackOutput:
        from server.knowledge.app.source_corpus import LostCorpus

        if self._failed:
            raise LostCorpus()
        if self._ordinary_mode and self._output is not None:
            return self._output.model_copy(deep=True)
        self._ordinary_mode, self.lost = True, True
        try:
            direct, stack = None, None
            if self._direct is not None:
                try:
                    direct = await self._marked(await self._direct.ordinary())
                except Exception as exc:  # noqa: BLE001 — a failed ordinary section is omitted without retry
                    degradations.partial("context.pack", "knowledge_dropped", exc)
                    self._direct.discard()
                    self._direct = None
            if self._stack is not None:
                try:
                    stack = await self._stack.ordinary()
                except Exception as exc:  # noqa: BLE001 — a failed ordinary section is omitted without retry
                    degradations.partial("context.pack", "memory_stack_dropped", exc)
                    self._stack.discard()
                    self._stack = None
            self._output = _render_checked_pack(self._prefix, stack, direct)
            self._ordinary_ready = True
            return self._output.model_copy(deep=True)
        except BaseException:
            self._failed = True
            raise

    async def ordinary(self) -> ContextPackOutput:
        async with self._checking:
            with private_work() if self.marked else nullcontext():
                return await self._fallback()

    async def current(self) -> ContextPackOutput:
        from server.knowledge.app.source_corpus import LostCorpus

        async with self._checking:
            with private_work() if self.marked else nullcontext():
                if self._failed:
                    raise LostCorpus()
                if self._ordinary_mode:
                    return await self._fallback()
                try:
                    direct, stack, failed = None, None, False
                    if self._direct is not None:
                        try:
                            direct = await self._marked(await self._direct.current())
                        except Exception as exc:  # noqa: BLE001 — a failed optional section cannot expose a partial mixed pack
                            degradations.partial("context.pack", "knowledge_dropped", exc)
                            self._direct.discard()
                            self._direct, failed = None, True
                    if self._stack is not None:
                        try:
                            stack = await self._stack.current()
                        except Exception as exc:  # noqa: BLE001 — a failed optional section cannot expose a partial mixed pack
                            degradations.partial("context.pack", "memory_stack_dropped", exc)
                            self._stack.discard()
                            self._stack, failed = None, True
                    if failed or not self.fresh():
                        return await self._fallback()
                    contributions: set[str] = set()
                    output = _render_checked_pack(
                        self._prefix, stack, direct, contributions=contributions
                    )
                    if not self.fresh():
                        return await self._fallback()
                    self._contributions = contributions
                    return output
                except BaseException:
                    self._failed = True
                    raise


async def run_checked_pack(input: ContextPackInput) -> CheckedPack:
    input = input.model_copy(deep=True)
    until = _sections_until(input)
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput
    from server.knowledge.app import knowledge_search, source_access

    st = _PackState(input, dict(_DEFAULT_SECTION_TOKENS[input.mode]), sections_until=until)
    request = None
    scopes: set[str] = set()
    if input.reviewed_only:
        # No knowledge scope is resolved and no source access prepared: the sections that
        # read documents are left out.
        _name_left_out(st)
    elif input.include_knowledge and st.wanted("knowledge") and input.query:
        try:
            request = await knowledge_search.resolve_search(
                KnowledgeSearchInput(
                    org=input.org,
                    namespace=input.namespace,
                    query=input.query,
                    top_k=input.top_k,
                    namespace_scope="all_mine",
                    rerank="none",
                )
            )
            scopes.update(request.namespaces)
        except Exception as err:  # noqa: BLE001 — scope failure omits only the optional direct knowledge section
            degradations.partial("context.pack", "knowledge_scope_dropped", err)
            log.warning("context.pack: knowledge scope unavailable")
    if input.include_knowledge and st.wanted("memory_stack") and not input.reviewed_only:
        scopes.add(input.namespace)
    plan = (
        await source_access.prepare(input.org, sorted(scopes))
        if scopes
        else source_access.ReadPlan(input.org)
    )
    with private_work() if plan.marked else nullcontext():
        _start_out_of_date(st)
        # Under the Postgres authority the search sections' ClickHouse reads, and those of a
        # search a listing runs, count on one scan slot claim of the org for the whole pack,
        # not one a section (`_SEARCHES`).
        with scan_slots.counting(input.org):
            stack, direct = await _gather_sections(st, request, plan, until)
        # Resolved once, before any render: the renders run on clones and never wait. The
        # read ran beside the sections, so it is done here in the normal case.
        st.out_of_date_slot = await st.slot_result()
        return CheckedPack(st, stack, direct, plan.marked)


async def handle_context_pack(input: ContextPackInput) -> ContextPackOutput:
    from server.knowledge.app import source_publication

    checked = await run_checked_pack(input)
    output = await checked.current()
    for proof in checked.publication_proofs():
        source_publication.retain(proof)
    return output


async def _working_memory_layers(input: Any) -> tuple[list[Any], str]:
    """The pack's working memory, narrowest scope first, one block per key.

    A pack for a RUN also carries the session's blocks (run `-`). A pack for a SESSION also
    carries the agent's blocks (session `-`, run `-`), where the plugin's "where was I" note
    (`session:<project>`) and any note an MCP client left for the next agent live. The
    SessionStart primer names its new session, so the agent layer is the only one holding
    anything the first time; without it the primer would never show the note it was written
    for."""
    from html import escape as _esc

    from server.memory.app.working_memory import handle_working_memory_render

    mine = str(getattr(input, "session_block", "") or "")
    run = input.run_id or _WM_SENTINEL
    session = input.session_id or _WM_SENTINEL
    layers = [(session, run)]
    if run != _WM_SENTINEL:
        layers.append((session, _WM_SENTINEL))
    if session != _WM_SENTINEL:
        layers.append((_WM_SENTINEL, _WM_SENTINEL))
    blocks: list[Any] = []
    for sid, rid in layers:
        out = await handle_working_memory_render(
            WorkingMemoryRenderInput(
                org=input.org,
                namespace=input.namespace,
                agent=input.agent,
                user_id=input.user_id,
                session_id=sid,
                run_id=rid,
                format="xml",
                limit=20,
            )
        )
        seen = {b.block_key for b in blocks}
        blocks.extend(b for b in out.blocks if b.block_key not in seen and _own_bookmark(b, mine))
    # Each block is rendered whole, so a multi-line note (the plugin's session state) keeps
    # its body.
    rendered = "\n".join(
        f'<working-memory block="{_esc(b.block_key, quote=True)}">'
        f"{escape_data(b.content)}</working-memory>"
        for b in blocks
    )
    return blocks, rendered
