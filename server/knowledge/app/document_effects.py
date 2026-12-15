"""What a published document write does beside storing the document.

Every route that publishes or deletes a document calls one of these, inside its claim,
right after the insert: the document's sections and anchors are recorded
(`anchoring`), with the sources it names, the documents it replaces and its source mark
(`link_effects`); the pages built from it are marked when its title or text changed or it
went, the documents it newly replaces have their marks closed, a hidden passage that
arrived after a person's review is audited, and the drafts the new head overtook are
stored `outdated` (`drafts`). A multi-document route hands its documents over at once;
they are planned a few at a time over one read of their parse records and open marks,
and inserted in waves, one insert per table a wave.

The effects never fail a write that was stored: a failure is logged and counted, the
document answers no anchor warnings, and its parse record stays behind its text until
the next parse. The one exception is a write that sent `derived_from` or `replaces`: the
list is in no text a later parse could read it from, so a failure to write its own edges
fails the call, which the caller retries.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from itertools import batched

from server.core.background import bounded_gather
from server.core.datetimes import naive_utc_now_ms
from server.knowledge.api.models_anchors import AnchorWarningOut, LinkWarningOut
from server.knowledge.app import (
    anchor_views,
    anchoring,
    client_channel,
    code_readers,
    drafts,
    link_effects,
)
from server.knowledge.app.anchoring import AnchorOutcome, RevisionPlan, WaveReads, WriterReads
from server.knowledge.app.link_effects import (
    DocKey,
    Effect,
    InertEdges,
    LinkItem,
    LinkOutcome,
    LinkWave,
)
from server.knowledge.app.link_targets import LinkPlan
from server.knowledge.app.source_claims import ClaimNested
from server.knowledge.domain import hidden_text
from server.knowledge.store.document_marks import DocIdentity
from server.knowledge.store.documents import DocumentInsertRow, DocumentRow, row_of
from server.observability import audit
from server.observability.budget_shape import note_budget_shape
from server.observability.metrics import record_document_anchoring

log = logging.getLogger("loom.knowledge.document_effects")

EFFECTS_CONCURRENCY = 8  # not a setting: documents planned at once (index reads and CPU)
WAVE_MAX = 100  # not a setting: documents one write wave inserts
_LOGGED_URIS = 3  # not a setting: the documents one deferral log line names


@dataclass(frozen=True)
class WriteContext:
    """One document a route just stored."""

    org: str
    namespace: str
    source_uri: str
    route: str
    actor: str
    prior: DocumentRow | None  # the source's row the write replaced
    row: DocumentRow | None  # the row it stored; None for a delete
    # the client channel the request stated (`client_channel.resolve`); None: none stated
    client_channel: str | None = None
    # the write's resolved `derived_from` and `replaces` (`link_targets.resolve`); None:
    # neither sent
    links: LinkPlan | None = None
    # what the write does to the edges a deleted `prior` left live and inert
    inert_edges: InertEdges = "end"
    # a draft's publish: the draft it made live, the commit its dry run anchored each code
    # namespace at, and the (mark, part) pairs that dry run closed (None for any other write)
    published_draft_id: str = ""
    anchor_at: Mapping[str, str] | None = None
    draft_clears: frozenset[tuple[str, str]] | None = None

    @classmethod
    def stored(
        cls,
        row: DocumentInsertRow,
        *,
        route: str,
        actor: str,
        prior: DocumentRow | None,
        client_channel: str | None = None,
        links: LinkPlan | None = None,
        inert_edges: InertEdges = "end",
        published_draft_id: str = "",
        anchor_at: Mapping[str, str] | None = None,
        draft_clears: frozenset[tuple[str, str]] | None = None,
    ) -> WriteContext:
        """A route's published `row`, written over `prior`."""
        # not served: the published row the write's effects run on
        org, ns, uri = row["org"], row["namespace"], row["source_uri"]
        return cls(
            org,
            ns,
            uri,
            route,
            actor,
            prior,
            row_of(row),
            client_channel,
            links,
            inert_edges,
            published_draft_id,
            anchor_at,
            draft_clears,
        )

    def item(self, plan: RevisionPlan | None) -> LinkItem:
        """The write as `plan_links` sees it, with the frontmatter replaces its anchoring
        `plan` parsed (None: the plan failed, and the stored ones stay)."""
        channel = client_channel.resolve(self.client_channel, actor=self.actor)
        key = (self.namespace, self.source_uri)
        return LinkItem(
            key,
            self.prior,
            self.row,
            self.links,
            self.actor,
            channel,
            self.inert_edges,
            fm_links=plan.fm_links if plan is not None else None,
            previous_fm_links=plan.previous_fm_links if plan is not None else None,
            older_record=plan is not None and plan.older_record,
            drops_decisions=plan is not None and plan.drops_decisions,
        )

    @classmethod
    def deleted(cls, prior: DocumentRow, *, route: str, actor: str) -> WriteContext:
        """A route's tombstone over the live `prior`."""
        return cls(prior.org, prior.namespace, prior.source_uri, route, actor, prior, None)


def warnings_out(outcome: AnchorOutcome) -> list[AnchorWarningOut]:
    """A write's anchor warnings as its answer carries them, each with its sentence."""
    return [anchor_views.warning_out(w) for w in outcome.warnings]


def link_warnings_out(outcome: AnchorOutcome) -> list[LinkWarningOut]:
    """A write's frontmatter `replaces` stored but not linked, each with its sentence; the
    wire's link warnings name no `decisions` entry."""
    return [anchor_views.link_warning_out(w) for w in outcome.link_warnings if w.key != "decisions"]


async def _plan(
    ctx: WriteContext, at: datetime, writer_reads: WriterReads | None, wave: WaveReads
) -> RevisionPlan:
    channel = client_channel.resolve(ctx.client_channel, actor=ctx.actor)
    if ctx.row is None:
        prior = ctx.prior
        identity = (
            DocIdentity(prior.agent, prior.user_id, prior.session_id)
            if prior is not None
            else DocIdentity("-", "-", "-")
        )
        return await anchoring.delete_plan(
            ctx.org,
            ctx.namespace,
            ctx.source_uri,
            writer=ctx.actor,
            identity=identity,
            at=at,
            wave=wave,
            channel=channel,
        )
    return await anchoring.plan_revision(
        ctx.row,
        writer=ctx.actor,
        writer_reads=writer_reads,
        at=at,
        prior=ctx.prior,
        wave=wave,
        close=anchoring.close_of(ctx.row, ctx.actor, at, channel=channel),
        anchor_at=ctx.anchor_at,
        draft_clears=ctx.draft_clears,
    )


def _log_deferred(failed: Sequence[tuple[WriteContext, BaseException]]) -> None:
    """One line for the documents of a wave whose anchoring is deferred: how many, the
    first few and the causes."""
    if not failed:
        return
    named = ", ".join(f"{c.org}/{c.namespace}/{c.source_uri}" for c, _ in failed[:_LOGGED_URIS])
    causes = ", ".join(sorted({type(e).__name__ for _, e in failed}))
    log.warning("anchoring deferred for %d documents (%s): %s", len(failed), named, causes)


def _deferred(ms: float) -> AnchorOutcome:
    record_document_anchoring(outcome="deferred", ms=ms, rows_written=0)
    return AnchorOutcome(deferred=True)


def _recorded(ctx: WriteContext, plan: RevisionPlan, ms: float) -> AnchorOutcome:
    if ctx.row is None:
        outcome = "deleted"
    else:
        outcome = "parsed" if plan.parse is not None else "restamped"
    rows = len(plan.anchors) + (plan.parse is not None)
    record_document_anchoring(outcome=outcome, ms=ms, rows_written=rows)
    return plan.outcome


def _ms_since(started: float) -> float:
    return (time.perf_counter() - started) * 1000


async def _planned(
    ctxs: Sequence[WriteContext], at: datetime, wave: WaveReads
) -> list[RevisionPlan | BaseException]:
    """The plan of each of `ctxs`, or the error that stopped it, made a few at a time over
    the wave's shared reads."""
    reads = {org: code_readers.request_reads(org) for org in {c.org for c in ctxs}}
    plans = await bounded_gather(
        EFFECTS_CONCURRENCY,
        [_plan(c, at, reads[c.org], wave) for c in ctxs],
        return_exceptions=True,
    )
    for p in plans:
        # a nested claim is a bug to answer, never a deferral; cancellation stops the wave
        if isinstance(p, ClaimNested | asyncio.CancelledError):
            raise p
    return plans


async def _wave(ctxs: Sequence[WriteContext]) -> list[AnchorOutcome]:
    """Plan `ctxs`, then insert their plans at once with their edges and source marks;
    then mark the pages built from those whose title or text changed or that went, and
    close the marks of the documents they newly replace. A failed shared read or insert
    defers the whole wave, a failed plan only its document."""
    started = time.perf_counter()
    at = naive_utc_now_ms()
    links = LinkWave(ctxs[0].org, at)
    await _outdate_drafts(ctxs, at)
    try:
        shared = await WaveReads.read((c.org, c.namespace, c.source_uri) for c in ctxs)
        plans = await _planned(ctxs, at, shared)
        if any(isinstance(p, RevisionPlan) and p.read_index for p in plans):
            # noted here, in the request's context: the plans ran in tasks of their own
            note_budget_shape("anchored")
        items = [
            c.item(p if isinstance(p, RevisionPlan) else None)
            for c, p in zip(ctxs, plans, strict=True)
        ]
        await link_effects.plan_links(links, items, shared.marks_of(links.org))
        ready = [_warned(p, links.outcomes.get(i.key)) for i, p in zip(items, plans, strict=True)]
        await anchoring.write_plans([p for p in ready if p is not None], links=links.to_plan())
    except ClaimNested:
        raise
    except Exception as e:  # the effects must not fail a stored write that sent no links
        if any(c.links is not None for c in ctxs):
            raise  # a sent derived_from or replaces is in no text: the caller retries
        ms = _ms_since(started)
        _log_deferred([(c, e) for c in ctxs])
        return [_deferred(ms) for _ in ctxs]
    await _write_effects(links.org, items, links.effects)
    ms = _ms_since(started)
    pairs = list(zip(ctxs, plans, strict=True))
    _log_deferred([(c, p) for c, p in pairs if isinstance(p, BaseException)])
    outcomes = [
        _recorded(c, p, ms) if isinstance(p, RevisionPlan) else _deferred(ms) for c, p in pairs
    ]
    return await _with_sources(links, items, outcomes)


async def guarded(step: Awaitable[None], ctx: WriteContext) -> bool:
    """Await a move's or a restore's carry of code state (`step`) for the document `ctx`
    stored, before its effects; whether it ran. A failure is logged and counted deferred,
    as the effects' own are, and the effects then anchor the document afresh."""
    started = time.perf_counter()
    try:
        await step
    except Exception as e:  # noqa: BLE001 — a published move or restore must not fail on the code state it carries; its effects anchor afresh
        _log_deferred([(ctx, e)])
        _deferred(_ms_since(started))
        return False
    return True


def _warned(plan: RevisionPlan | BaseException, link: LinkOutcome | None) -> RevisionPlan | None:
    """A ready plan whose parse record holds its frontmatter replaces not linked."""
    if not isinstance(plan, RevisionPlan):
        return None
    return plan.with_link_warnings(link.link_warnings) if link is not None else plan


async def _write_effects(
    org: str, items: Sequence[LinkItem], replacing: Mapping[DocKey, Sequence[Effect]]
) -> None:
    """The effects on other documents: the source marks of the pages built from the wave's
    documents with a new revision or that went, and the marks the wave's new replaces
    edges close, written in claim waves of their own."""
    try:
        effects: dict[DocKey, list[Effect]] = {k: list(v) for k, v in replacing.items()}
        for k, found in (await link_effects.source_changes(org, items)).items():
            effects.setdefault(k, []).extend(found)
        if effects:
            await link_effects.write_effects(org, effects, actor=items[0].actor)
    except ClaimNested:
        raise
    except Exception as e:  # noqa: BLE001 — other documents' marks must not fail a stored write; the links leg repairs them
        log.warning("documents linked from a write in %s deferred: %s", org, type(e).__name__)


def _merged(anchor: AnchorOutcome, link: LinkOutcome | None) -> AnchorOutcome:
    """The anchoring outcome with the source and decision marks and the links as the link
    plan left them."""
    if link is None:
        return anchor
    code = [r for r in anchor.marks_open if r.cause == "code"]
    return replace(
        anchor,
        marks_cleared=anchor.marks_cleared + link.marks_cleared,
        marks_open=[r for r in code if not r.section]
        + link.marks_open
        + [r for r in code if r.section],
        link_warnings=link.link_warnings,
        links_changed=link.changed,
    )


async def _with_sources(
    links: LinkWave, items: Sequence[LinkItem], outcomes: list[AnchorOutcome]
) -> list[AnchorOutcome]:
    """`outcomes` with each source part named as the caller may know of it; a failed
    naming read names each `source:unavailable` (the write is stored)."""
    merged = [_merged(o, links.outcomes.get(i.key)) for i, o in zip(items, outcomes, strict=True)]
    groups = [(i.key, o.marks_cleared) for i, o in zip(items, merged, strict=True)]
    groups += [(i.key, o.marks_open) for i, o in zip(items, merged, strict=True)]
    try:
        named = await link_effects.named(links.org, groups, links.edges)
    except Exception as e:  # noqa: BLE001 — naming sources must not fail a stored write
        log.warning("source parts of a write in %s unnamed: %s", links.org, type(e).__name__)
        named = link_effects.unnamed(groups)
    n = len(items)
    return [
        replace(o, marks_cleared=named[j], marks_open=named[n + j]) for j, o in enumerate(merged)
    ]


async def _outdate_drafts(ctxs: Sequence[WriteContext], at: datetime) -> None:
    """The drafts of the wave's documents that the new heads overtook, stored `outdated`
    (`drafts.outdate_after`). Best effort: a draft missed reads outdated anyway."""
    written = [
        drafts.Written(
            c.org,
            c.namespace,
            c.source_uri,
            drafts.live_of(c.row),
            c.published_draft_id,
        )
        for c in ctxs
    ]
    try:
        await drafts.outdate_after(written, at=at)
    except Exception as e:  # noqa: BLE001 — a published write must not fail on its drafts; each reads outdated anyway
        log.warning("drafts not outdated: %s", type(e).__name__)


async def after_publish_many(ctxs: Sequence[WriteContext]) -> list[AnchorOutcome]:
    """The effects of documents a route stored (or deleted, `row` None), in waves of
    WAVE_MAX: each wave's plans are made EFFECTS_CONCURRENCY at a time and inserted
    with one insert per table. The outcomes are in the order of `ctxs`."""
    outcomes: list[AnchorOutcome] = []
    for wave in batched(ctxs, WAVE_MAX):
        outcomes += await _wave(wave)
    for ctx in ctxs:
        await _audit_new_hidden(ctx)
    return outcomes


def _unreviewed(row: DocumentRow | None) -> list[str]:
    if row is None:
        return []
    return hidden_text.new_since_review(hidden_text.row_spans(row), row.hidden_reviewed)


async def _audit_new_hidden(ctx: WriteContext) -> None:
    """`knowledge.hidden_text_new` for the hidden passages the stored row holds that no
    person reviewed and its prior did not hold unreviewed: hashes and reasons, no text.
    Only on a document a person has reviewed; never raises (`audit.emit`)."""
    row = ctx.row
    if row is None or not row.hidden_visible_by:
        return
    arrived = set(_unreviewed(row)) - set(_unreviewed(ctx.prior))
    if not arrived:
        return
    reasons = {s.reason for s in hidden_text.row_spans(row) if s.passage_sha256 in arrived}
    await audit.emit(
        "knowledge.hidden_text_new",
        org=ctx.org,
        namespace=ctx.namespace,
        actor=ctx.actor,
        subject={
            "source_uri": ctx.source_uri,
            "revision": row.revision,
            "passages": sorted(arrived),
            "reasons": sorted(reasons),
        },
    )


async def after_publish(ctx: WriteContext) -> AnchorOutcome:
    """The effects of one stored document: a wave of one."""
    return (await after_publish_many([ctx]))[0]


async def after_delete(ctx: WriteContext) -> AnchorOutcome:
    """The effects of one deleted document (`ctx.row` None)."""
    return (await after_publish_many([ctx]))[0]


async def after_delete_many(ctxs: Sequence[WriteContext]) -> list[AnchorOutcome]:
    """The effects of deleted documents (`row` None), in waves."""
    return await after_publish_many(ctxs)
