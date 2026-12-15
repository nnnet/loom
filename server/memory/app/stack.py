"""memory.stack: the layered, token-budgeted recall bundle (profile, pinned,
recent recall, procedures, knowledge) one call assembles."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from typing import Any

import server.memory.store as memory_repo
from server.core import scan_slots, usage_counters
from server.core.ch import get_client
from server.core.diagnostics import private_work
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import scope_and
from server.knowledge.app.source_access import ReadPlan
from server.knowledge.app.source_search_proofs import SearchProofs
from server.memory.api.models_lifecycle import MemoryStackInput, MemoryStackOutput, _StackEntry
from server.memory.api.models_upstream import UpstreamFlag
from server.memory.app.code_link_reads import guidance_code_states
from server.memory.app.event_ref_reads import guidance_event_flags
from server.memory.app.for_file import current_file_rows
from server.memory.app.read_receipts import document_item, note_document, note_selected
from server.memory.app.serve_line import current_serve_line, line_scope_label
from server.memory.app.stack_knowledge import StackKnowledge
from server.memory.app.upstream import row_flags
from server.memory.app.use_guidance import guidance_source_states, procedure_status_for_row
from server.memory.domain import fact_scope, memory_stage, served_label
from server.memory.domain.event_refs import EventFlag
from server.memory.domain.use_guidance import (
    UseGuidance,
    document_guidance,
    guidance_for_row,
)
from server.memory.store.sql import FILE_LISTING_VISIBLE, PINNED_KEYS_CAP
from server.observability import degradations

log = logging.getLogger(__name__)


def recent_recall_admits_medium(seed_query: str) -> bool:
    """memory.stack's recent_recall section carries `medium` (contact-detail or IBAN) rows
    only when the query that seeded the stack asks for a contact detail or a bank account.
    An empty seed query (a startup/bootstrap pack) never does."""
    from server.memory.domain.sensitivity import contact_intent

    return bool(seed_query) and contact_intent(seed_query)


def _value_str(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, str):
        return v
    return json.dumps(v, default=str)


def _served_value(v: Any) -> str:
    """A stored value as a stack entry prints it (`_value_str`), without the hedge an idea
    was stored with while nobody had decided it (`memory_stage.decided_value`)."""
    return served_label.served_json(_value_str(v), memory_stage.decided_value)


def _est_tokens(s: str) -> int:
    return max(1, len(s) // 4)


async def recall_guidance_for_rows(
    org: str, rows: list[dict[str, Any]], *, procedure_statuses: list[str] | None = None
) -> list[UseGuidance]:
    """Project guidance from the authorized revisions whose bodies supply recall. Reads
    no event and no upstream note: for procedures, which are never out of date by one."""
    guidance, _, _ = await _recall_guidance(org, rows, procedure_statuses, _none(rows), _none(rows))
    return guidance


async def recall_guidance_with_events(
    org: str, rows: list[dict[str, Any]]
) -> tuple[list[UseGuidance], list[EventFlag | None], list[UpstreamFlag | None]]:
    """`recall_guidance_for_rows`, the event flag of each row that is out of date
    (`guidance_event_flags`) and the newest change of each row a memory it rests on
    changed (`upstream.row_flags`), aligned with `rows`."""
    return await _recall_guidance(
        org,
        rows,
        None,
        guidance_event_flags(org, rows),
        row_flags(org, rows, op="memory.stack"),
    )


async def _none(rows: list[dict[str, Any]]) -> list[Any]:
    """The event flags or upstream notes of a read that asks for none."""
    return [None] * len(rows)


async def _recall_guidance(
    org: str,
    rows: list[dict[str, Any]],
    procedure_statuses: list[str] | None,
    event_read: Awaitable[list[EventFlag | None]],
    upstream_read: Awaitable[list[tuple[str, UpstreamFlag | None]] | list[None]],
) -> tuple[list[UseGuidance], list[EventFlag | None], list[UpstreamFlag | None]]:
    code_states, source_states, flags, upstream = await asyncio.gather(
        guidance_code_states(org, rows),
        guidance_source_states(org, rows),
        event_read,
        upstream_read,
    )
    statuses = (
        procedure_statuses
        if procedure_statuses is not None
        else [procedure_status_for_row(row) for row in rows]
    )
    notes = [u or ("not_applicable", None) for u in upstream]
    guidance = [
        guidance_for_row(
            row,
            code_state=code,
            source_state=source,
            procedure_status=status,
            event_state="closed" if flag else "not_applicable",
            upstream_state=note[0],
        )
        for row, code, source, status, flag, note in zip(
            rows, code_states, source_states, statuses, flags, notes, strict=True
        )
    ]
    return guidance, flags, [note[1] for note in notes]


@dataclass
class _StackFill:
    """The bundle as it fills: entries, tokens used against the budget, whether a
    section was cut, and how many selected rows the head filter dropped."""

    budget: int
    entries: list[_StackEntry] = field(default_factory=list)
    used: int = 0
    truncated: bool = False
    stale_dropped: int = 0
    section_counts: dict[str, int] = field(
        default_factory=lambda: dict.fromkeys(
            ("profile", "pinned", "recent_recall", "procedure", "knowledge"), 0
        )
    )

    def fits(self, cost: int) -> bool:
        """Whether `cost` more tokens fit; a miss marks the bundle truncated."""
        if self.used + cost > self.budget:
            self.truncated = True
            return False
        return True

    def add(self, entry: _StackEntry) -> None:
        self.entries.append(entry)
        self.used += entry.tokens
        self.section_counts[entry.section] += 1


async def _stack_profile(input: MemoryStackInput, fill: _StackFill) -> None:
    """Section 1: profile via profile.render. Delegate so the fragment matches
    the SPA (handles agent fan-out, char_limit ordering, formatting)."""
    try:
        from server.memory.api.models_profile import ProfileRenderInput
        from server.memory.app.profile import handle_profile_render

        prof_input = ProfileRenderInput(
            org=input.org,
            namespace=input.namespace,
            agent=input.agent,
            user_id=input.user_id,
            session_id=input.session_id,
            format="markdown",
            scope="namespace",
        )
        prof_out = await handle_profile_render(prof_input)
        rendered = prof_out.rendered.strip()
        if rendered:
            cost = _est_tokens(rendered)
            if fill.fits(cost):
                fill.add(
                    _StackEntry(
                        section="profile",
                        memory_key="profile.render",
                        memory_type="profile",
                        value=rendered,
                        tokens=cost,
                    )
                )
                fill.section_counts["profile"] = prof_out.section_count
    except Exception as e:  # noqa: BLE001 — a failed profile section must not fail the stack
        degradations.partial("memory.stack", "profile_dropped", e)
        log.warning("memory.stack: profile.render fan-out failed: %s", e)


async def _raise_to_usage_totals(
    ch: Any, input: MemoryStackInput, rows: list[dict[str, Any]]
) -> None:
    """Raise the counters of the rows a section serves to their usage totals."""
    totals = await memory_repo.usage_totals_by_id(
        input.org, input.namespace, [str(r["memory_id"]) for r in rows], ch=ch
    )
    for r in rows:
        r.update(usage_counters.raised(r, totals.get(str(r["memory_id"]))))


async def _stack_pinned(ch: Any, input: MemoryStackInput, fill: _StackFill) -> None:
    """Section 2: pinned memories."""
    params: dict[str, Any] = {
        "org": input.org,
        "ns": input.namespace,
        "agent": input.agent,
        "uid": input.user_id or "-",
        "sid": input.session_id or "-",
        "lim": int(input.pinned_limit),
        **fact_scope.in_line_params(await current_serve_line(input.org, input.namespace)),
    }
    scope = scope_and(request_scope(), params)
    pinned_rows = await ch.query_all(
        f"""
        SELECT memory_key, memory_type, value, recall_count, last_recalled_at, actor,
               status, source_class, requires_review, verified_by, verified_sha256,
               verified_at, content_sha256, source_resource_id, source_trace, conflict_with,
               memory_id, namespace, tags, files, user_id, agent, session_id, version,
               redacted_at
        FROM loom.memory FINAL
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND agent = {{agent:String}}
          AND user_id = {{uid:String}}
          AND session_id = {{sid:String}}
          AND pinned = 1
          -- FINAL collapses only this identity's keys holding a pinned version, found
          -- without FINAL (whose exact mode widens the pinned index to every key range a
          -- kept granule overlaps); every head served below is one of them.
          AND (agent, user_id, session_id, memory_key) IN (
              SELECT agent, user_id, session_id, memory_key
              FROM loom.memory
              WHERE org = {{org:String}} AND namespace = {{ns:String}}
                AND agent = {{agent:String}} AND user_id = {{uid:String}}
                AND session_id = {{sid:String}} AND pinned = 1
          )
          AND ({FILE_LISTING_VISIBLE})
          AND status IN ('active', 'conflicted')
          AND {fact_scope.in_line_sql()}
          {scope}
        ORDER BY version DESC
        LIMIT {{lim:UInt32}}
        {PINNED_KEYS_CAP}
        """,
        params=params,
    )
    # Neither the WHERE nor the ORDER BY reads the counters: raise only the rows served.
    await _raise_to_usage_totals(ch, input, pinned_rows)
    pinned_rows, dropped = await current_file_rows(input.org, pinned_rows)
    fill.stale_dropped += dropped
    note_selected(input.namespace, pinned_rows)  # past the head filter: the rows served
    guidance, flags, upstream = await recall_guidance_with_events(input.org, pinned_rows)
    for r, use_guidance, flag, changed in zip(pinned_rows, guidance, flags, upstream, strict=True):
        # A pin decides an undecided row: its idea prints the option alone.
        val = _served_value(r.get("value"))
        cost = _est_tokens(val)
        if not fill.fits(cost):
            break
        entry = _StackEntry(
            section="pinned",
            memory_key=r["memory_key"],
            memory_type=str(r.get("memory_type") or ""),
            value=val,
            tokens=cost,
            pinned=True,
            recall_count=int(r.get("recall_count") or 0),
            last_recalled_at=r.get("last_recalled_at"),
            actor=str(r.get("actor") or ""),
            use_guidance=use_guidance,
            event=flag,
        )
        entry._scope_label = line_scope_label(r.get("tags") or ())
        entry._upstream_change = changed
        fill.add(entry)


async def _stack_recent(ch: Any, input: MemoryStackInput, fill: _StackFill) -> str:
    """Section 3: recent recall (excludes pinned, already returned, and undecided rows,
    which are standing context in no mode). Returns the most recent recalled excerpt, the
    knowledge section's fallback query."""
    pinned_keys = {e.memory_key for e in fill.entries if e.section == "pinned"}
    # Recent recall is query-independent: it replays whatever was recalled
    # lately into every pack. A `medium` row (a contact detail) recalled by an
    # earlier question is collateral here, not context: unfiltered, a plain question's stack
    # carries a neighbour's contact detail, more with every contact question asked before it.
    # Admit `medium` only when this pack's own query asks how to reach
    # someone; `high` never rides the stack.
    medium_ok = recent_recall_admits_medium(str(getattr(input, "seed_query", "") or ""))
    params: dict[str, Any] = {
        "org": input.org,
        "ns": input.namespace,
        "agent": input.agent,
        "uid": input.user_id or "-",
        "sid": input.session_id or "-",
        "lim": int(input.recent_limit),
        "medium_ok": 1 if medium_ok else 0,
        **fact_scope.in_line_params(await current_serve_line(input.org, input.namespace)),
    }
    scope = scope_and(request_scope(), params)
    # The WHERE and the ORDER BY read the counters as last folded, from this writer's
    # rows of the fold's table; the rows served are raised to their usage totals.
    usage = usage_counters.folded_join("agent = {agent:String} AND user_id = {uid:String}")
    recent_rows = await ch.query_all(
        f"""
        SELECT memory_key, memory_type, value, recall_count, evidence_count,
               last_recalled_at, actor,
               status, source_class, requires_review, verified_by, verified_sha256,
               verified_at, content_sha256, source_resource_id, source_trace, conflict_with,
               memory_id, namespace, tags, files, user_id, agent, session_id, version,
               redacted_at
        FROM loom.memory FINAL
        {usage}
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND agent = {{agent:String}}
          AND user_id = {{uid:String}}
          AND session_id = {{sid:String}}
          AND ({FILE_LISTING_VISIBLE})
          AND status IN ('active', 'conflicted')
          AND (sensitivity != 'medium' OR {{medium_ok:UInt8}} = 1)
          AND pinned = 0
          AND NOT {memory_stage.UNDECIDED_SQL}
          AND {fact_scope.in_line_sql()}
          AND {usage_counters.RECALL_COUNT} > 0
          {scope}
        ORDER BY ({usage_counters.RECALL_COUNT} + {usage_counters.EVIDENCE_COUNT} * 0.5) DESC,
                 coalesce({usage_counters.LAST_RECALLED_AT}, created_at) DESC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    await _raise_to_usage_totals(ch, input, recent_rows)
    most_recent_excerpt = ""
    recent_rows, dropped = await current_file_rows(input.org, recent_rows)
    fill.stale_dropped += dropped
    note_selected(input.namespace, recent_rows)  # past the head filter: the rows served
    guidance, flags, upstream = await recall_guidance_with_events(input.org, recent_rows)
    for r, use_guidance, flag, changed in zip(recent_rows, guidance, flags, upstream, strict=True):
        if r["memory_key"] in pinned_keys:
            continue
        val = _served_value(r.get("value"))
        cost = _est_tokens(val)
        if not fill.fits(cost):
            break
        if not most_recent_excerpt:
            most_recent_excerpt = val[:200]
        entry = _StackEntry(
            section="recent_recall",
            memory_key=r["memory_key"],
            memory_type=str(r.get("memory_type") or ""),
            value=val,
            tokens=cost,
            recall_count=int(r.get("recall_count") or 0),
            last_recalled_at=r.get("last_recalled_at"),
            actor=str(r.get("actor") or ""),
            use_guidance=use_guidance,
            event=flag,
        )
        entry._scope_label = line_scope_label(r.get("tags") or ())
        entry._upstream_change = changed
        fill.add(entry)
    return most_recent_excerpt


async def _stack_procedures(input: MemoryStackInput, fill: _StackFill) -> None:
    """Section 4 (optional): matched procedures via procedure.match. Only when
    seed_query is set — the recall-excerpt fallback is too vague for
    procedural matching to be worth the embed + cosine — and `procedure_limit` is
    above 0."""
    if not (input.seed_query and input.procedure_limit > 0):
        return
    try:
        from server.memory.api.models_procedure import ProcedureMatchInput
        from server.memory.app.procedure import handle_procedure_match, own_procedures

        match_input = ProcedureMatchInput(
            org=input.org,
            namespace=input.namespace,
            agent=input.agent,
            user_id=input.user_id or "-",
            session_id=input.session_id or "-",
            situation=input.seed_query,
            top_k=int(input.procedure_limit),
        )
        match_input._serve_line = await current_serve_line(input.org, input.namespace)
        pm_out = await handle_procedure_match(match_input)
        for m in own_procedures(list(pm_out.matches)):
            steps_text = "\n".join(m.steps) if m.steps else ""
            val = (f"{m.situation}\n{steps_text}").strip()
            if not val:
                continue
            cost = _est_tokens(val)
            if not fill.fits(cost):
                break
            fill.add(
                _StackEntry(
                    section="procedure",
                    memory_key=m.memory_key,
                    memory_type="procedure",
                    value=val,
                    tokens=cost,
                    actor=m.actor,
                    # a procedure can be matched in another of the caller's namespaces
                    namespace=m.namespace if m.namespace != input.namespace else "",
                    use_guidance=getattr(m, "use_guidance", None),
                )
            )
    except Exception as e:  # noqa: BLE001 — a failed procedure section must not fail the stack
        degradations.partial("memory.stack", "procedures_dropped", e)
        log.warning("memory.stack: procedure.match fan-out failed (non-fatal): %s", e)


async def _stack_knowledge(
    input: MemoryStackInput, seed: str, plan: ReadPlan
) -> StackKnowledge | None:
    """Section 5 (optional): the knowledge passages closest to `seed`, with the source
    state of each that may be a worker's copy. None when the request asks for none, has
    no seed, or the section failed."""
    if not (input.include_knowledge and input.knowledge_top_k > 0 and seed):
        return None
    from server.memory.app import stack_knowledge

    try:
        return await stack_knowledge.collect(
            input.org, input.namespace, input.agent, seed, int(input.knowledge_top_k), plan
        )
    except Exception as e:  # noqa: BLE001 — a failed knowledge section must not fail the stack
        degradations.partial("memory.stack", "knowledge_dropped", e)
        log.warning("memory.stack: knowledge fan-out failed (non-fatal): %s", e)
        return None


def _render(
    fill: _StackFill, hits: list[Any], source_states: dict[tuple[str, str], str] | None = None
) -> MemoryStackOutput:
    """`source_states` says whether the source of a hit that is a worker's copy is
    syncing, by the `(namespace, source_uri)` that stores the hit's document."""
    fill = replace(fill, entries=list(fill.entries), section_counts=dict(fill.section_counts))
    states = source_states or {}
    for hit in hits:
        value = str(getattr(hit, "content", "") or "")
        if not value:
            continue
        cost = _est_tokens(value)
        if not fill.fits(cost):
            break
        address = str(getattr(hit, "source_uri", "") or "")
        stored = getattr(hit, "stored_at", None) or (str(getattr(hit, "namespace", "")), address)
        entry = _StackEntry(
            section="knowledge",
            memory_key=address,
            memory_type="knowledge",
            value=value,
            tokens=cost,
            use_guidance=document_guidance(
                str(getattr(hit, "source_class", "") or ""), states.get(stored, "")
            ),
        )
        # The stack's hits come from its own search, which notes nothing: the entry is
        # where a hit is known to be shown, so its receipt and its revision start here.
        entry._document = item = document_item(hit, "")
        if item is not None:
            note_document(
                item.namespace,
                item.key,
                revision=item.version or 0,
                doc_version=int(getattr(hit, "doc_version", 0) or 0),
            )
        fill.add(entry)
    return MemoryStackOutput(
        entries=fill.entries,
        tokens_used=fill.used,
        tokens_budget=fill.budget,
        truncated=fill.truncated,
        section_counts=fill.section_counts,
        stale_dropped=fill.stale_dropped,
    )


@dataclass
class CheckedStack:
    _prefix: _StackFill
    _knowledge: StackKnowledge | None
    marked: bool
    # the build's notes, which a caller that drops the stack takes back
    held: degradations.Held = field(default_factory=lambda: degradations.hold([]))
    _knowledge_used: bool = field(default=False, init=False)

    @property
    def lost(self) -> bool:
        return self._knowledge is not None and self._knowledge.lost

    @property
    def output(self) -> MemoryStackOutput:
        knowledge = self._knowledge
        output = _render(
            self._prefix,
            knowledge.hits if knowledge is not None else [],
            knowledge.source_states if knowledge is not None else None,
        )
        self._knowledge_used = output != _render(self._prefix, [])
        return output

    def publication_proofs(self) -> tuple[SearchProofs, ...]:
        if not self._knowledge_used or self._knowledge is None or self._knowledge.lost:
            return ()
        return (self._knowledge.proofs,) if self._knowledge.proofs is not None else ()

    def fresh(self) -> bool:
        return self._knowledge is None or self._knowledge.fresh()

    async def ordinary(self) -> MemoryStackOutput:
        if self._knowledge is not None:
            self._knowledge.ordinary()
        return self.output

    async def current(self) -> MemoryStackOutput:
        with private_work() if self.marked else nullcontext():
            if self._knowledge is not None:
                await self._knowledge.current()
            return self.output

    def discard(self) -> None:
        """Take the build's notes back: the caller serves nothing of this stack."""
        self.held.swap([])


async def run_checked_stack(input: MemoryStackInput, plan: ReadPlan) -> CheckedStack:
    if input.org != plan.org:
        raise ValueError("document read scope changed")
    input = input.model_copy(deep=True)
    with private_work() if plan.marked else nullcontext():
        # a build that raises serves nothing, and takes its notes with it
        with degradations.scoped() as noted:
            ch = get_client()
            fill = _StackFill(budget=input.token_budget)
            await _stack_profile(input, fill)
            await _stack_pinned(ch, input, fill)
            most_recent_excerpt = await _stack_recent(ch, input, fill)
            seed = (input.seed_query or "").strip() or most_recent_excerpt
            # The procedures fill the stack and the knowledge is rendered after them; the
            # two read nothing of each other, so they are collected together. Both search:
            # under the Postgres authority their reads share one claim on the org's scan
            # slots, in a pack the pack's.
            with scan_slots.counting(input.org):
                _, knowledge = await asyncio.gather(
                    _stack_procedures(input, fill), _stack_knowledge(input, seed, plan)
                )
        # held as it stands, with its groups and `unkeepable` mark
        return CheckedStack(fill, knowledge, plan.marked, degradations.hold(noted))


async def handle_memory_stack(input: MemoryStackInput) -> MemoryStackOutput:
    """Compose a token-budgeted profile, pinned, recent, procedure and knowledge bundle."""
    from server.knowledge.app import source_access

    input = input.model_copy(deep=True)
    plan = (
        await source_access.prepare(input.org, [input.namespace])
        if input.include_knowledge and input.knowledge_top_k > 0
        else ReadPlan(input.org)
    )
    from server.knowledge.app import source_publication

    checked = await run_checked_stack(input, plan)
    output = await checked.current()
    for proof in checked.publication_proofs():
        source_publication.retain(proof)
    return output
