"""The links leg of the `code_doc_anchors_reconcile` pass: page every org's live edges and
write what changed since they were checked (a page's source revised, deleted, gone or
back; a replaced document whose marks are open; the replaces of a document no longer
live, or of a target no longer stored), and an edge whose reverse row is missing again.
A rests_on edge names a decision, not a document: it is only written again when its
reverse row is missing.

It is the backstop for what a write's own effects left: a write of an older build, a
crash between a publish and its effects, a view write that failed, an erasure's scrub.
After a full cycle that wrote nothing it rests `LINKS_REST_S`; one that wrote something
runs again on the next pass. What must be timely does not wait for it: `write_effects`
queues the pages it left as reconcile focus items, whose step runs `observe_documents`.
"""

from __future__ import annotations

import time
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from server.code.app.anchor_reads import Cursor
from server.core import org_registry
from server.core.datetimes import naive_utc_now, naive_utc_now_ms
from server.core.errors import caller_text
from server.knowledge.app import link_effects, link_targets
from server.knowledge.app.anchor_pass import AnchorPassResult
from server.knowledge.domain import document_links as rules
from server.knowledge.domain import marks
from server.knowledge.domain.anchor_check import CURSOR_NS, LINKS_CURSOR
from server.knowledge.domain.document_links import TargetHead
from server.knowledge.domain.marks import Close, iso, parsed_at
from server.knowledge.store import document_links, document_marks
from server.knowledge.store.document_links import BOTH_KINDS, EdgeKey, LinkRow

# anchor_reconcile's focus step calls this module, and link_effects queues focus items
# through anchor_reconcile: only module imports of link_effects, so any may load first.

LINKS_PAGE = 1000  # not a setting: edges per page
LINKS_REST_S = 3600  # not a setting: the rest after a full cycle that wrote nothing


def links_cursor() -> Cursor[dict[str, Any]]:
    """`org` and `after` (the last key paged in it), `wrote` (documents written in this
    cycle) and `rest_until`."""
    return Cursor(LINKS_CURSOR, {}, namespace=CURSOR_NS)


@dataclass(frozen=True)
class _PageReads:
    """What one page's decisions read, once each: the live declaring documents, those of
    them a live document replaces, the targets' heads, the edges whose reverse row exists
    and the replaced targets that hold open marks."""

    live: set[link_effects.DocKey]
    replaced: set[link_effects.DocKey]
    heads: Mapping[link_effects.DocKey, TargetHead]
    indexed: set[EdgeKey]
    marked: set[link_effects.DocKey]


def _target(e: LinkRow) -> link_effects.DocKey:
    return (e["target_namespace"], e["target_uri"])


async def _page_reads(org: str, edges: Sequence[LinkRow]) -> _PageReads:
    declaring = sorted({(e["namespace"], e["source_uri"]) for e in edges})
    pages = sorted(
        {(e["namespace"], e["source_uri"]) for e in edges if e["kind"] == "derived_from"}
    )
    targets = {_target(e) for e in edges if e["target_key"] and e["kind"] in BOTH_KINDS}
    live = set(await link_targets.document_heads(org, declaring))
    replaced = await document_links.replaced(org, pages) if pages else set()
    heads = await link_targets.heads(org, targets) if targets else {}
    indexed = await document_links.indexed_keys(org, edges)
    named = sorted(
        {_target(e) for e in edges if e["kind"] == "replaces" and _target(e) in heads}
        - {t for t, h in heads.items() if h.deleted}
    )
    marked = set(await document_marks.open_of_documents(org, named)) if named else set()
    return _PageReads(live, replaced, heads, indexed, marked)


def _replaces_effect(
    e: LinkRow, reads: _PageReads
) -> tuple[link_effects.DocKey, link_effects.Effect] | None:
    """A replaces edge: ended when its document is no longer live or its target is no
    longer stored; else its target's open marks close in its writer's name."""
    doc, target = (e["namespace"], e["source_uri"]), _target(e)
    if doc not in reads.live or target not in reads.heads:
        return doc, link_effects.EndReplaces(frozenset({e["edge_id"]}))
    if target not in reads.marked:
        return None
    close = Close(
        how="replaced",
        by=e["actor"],
        by_kind=marks.actor_kind(e["actor"]),
        channel="worker",
        at=naive_utc_now_ms(),
        replaced_edge=e["edge_id"],
    )
    return target, link_effects.CloseReplaced(e["edge_id"], close)


async def _page_effects(
    org: str, edges: Sequence[LinkRow]
) -> dict[link_effects.DocKey, list[link_effects.Effect]]:
    """What these live edges ask for: an edge whose reverse row is missing is written
    again; a replaces edge ends or closes its target's marks (`_replaces_effect`); an
    edge of a live page no live document replaces whose source changed since it was
    checked is observed, with the head read here (a source with none is read again under
    the claim)."""
    reads = await _page_reads(org, edges)
    out: dict[link_effects.DocKey, list[link_effects.Effect]] = defaultdict(list)
    for e in edges:
        doc, ids = (e["namespace"], e["source_uri"]), frozenset({e["edge_id"]})
        if e["target_key"] and document_links.edge_key(e) not in reads.indexed:
            out[doc].append(link_effects.ReindexEdges(ids))
        if e["kind"] == "rests_on":
            continue
        if e["kind"] == "replaces":
            if (found := _replaces_effect(e, reads)) is not None:
                out[found[0]].append(found[1])
            continue
        head = reads.heads.get(_target(e))
        if doc not in reads.live or doc in reads.replaced:
            continue
        if rules.observe(document_links.facts(e), head).changed:
            seen = {e["edge_id"]: head} if head is not None else {}
            out[doc].append(link_effects.ObserveEdges(ids, seen))
    return dict(out)


def _count(result: AnchorPassResult, checked: int, r: link_effects.EffectsResult) -> None:
    result.links_checked += checked
    result.links_changed += r.written
    result.source_parts_raised += r.raised
    result.replaced_closed += r.closed
    result.links_busy += r.busy


async def _verify(org: str, edges: Sequence[LinkRow], result: AnchorPassResult) -> int:
    """Write what `edges` ask for; the documents written."""
    effects = await _page_effects(org, edges)
    r = await link_effects.write_effects(org, effects, limit=None, actor=marks.WORKER_ACTOR)
    _count(result, len(edges), r)
    return r.written


async def observe_documents(
    org: str, docs: Sequence[link_effects.DocKey], result: AnchorPassResult
) -> None:
    """The leg for these documents only: their own live edges, and the live edges of the
    pages built from them and of the documents that replace them (at most `NAMING_MAX`
    each; the cycle finds the rest)."""
    own = await document_links.of_documents(org, docs, kinds=document_links.BOTH_KINDS)
    built = await document_links.naming(
        org, docs, kind="derived_from", limit=document_links.NAMING_MAX
    )
    replacing = await document_links.naming(
        org, docs, kind="replaces", limit=document_links.NAMING_MAX
    )
    edges = list({e["edge_id"]: e for e in [*own, *built, *replacing]}.values())
    if edges:
        await _verify(org, edges, result)


def _after(cur: dict[str, Any]) -> EdgeKey | None:
    a = cur.get("after")
    return (str(a[0]), str(a[1]), str(a[2]), str(a[3])) if a else None


async def _step(
    cur: dict[str, Any], refused: list[str], result: AnchorPassResult
) -> dict[str, Any]:
    """One page of the cursor's org (none for an org that takes no work now): the cursor
    after it, its `org` None once the cycle wrapped."""
    org = cur.get("org") or await document_links.next_org("")
    wrote = int(cur.get("wrote", 0))
    if org is None:
        return {"org": None, "wrote": wrote}
    if org_registry.takes_work(org, refused):
        after = _after(cur)
        upto = await document_links.slice_end(org, after, LINKS_PAGE)
        edges = await document_links.page(org, after, upto, n=LINKS_PAGE)
        wrote += await _verify(org, edges, result)
        if upto is not None:
            return {"org": org, "after": list(upto), "wrote": wrote}
    return {"org": await document_links.next_org(org), "after": None, "wrote": wrote}


async def verify_links(result: AnchorPassResult, *, until: float) -> None:
    """Page the edges from the cursor until `until` (time.monotonic()), unless the leg
    rests; a failure, of the cursor's read or writes too, ends the leg for this pass,
    which resumes from the cursor."""
    cursor = links_cursor()
    cur: dict[str, Any] = {}
    try:
        cur = await cursor.read()
        if cur.get("rest_until") and parsed_at(cur["rest_until"]) > naive_utc_now():
            return
        refused = await org_registry.work_refused()
        if refused is None:
            return
        while time.monotonic() < until:
            cur = await _step(cur, refused, result)
            if cur["org"] is None:  # one full cycle
                quiet = cur["wrote"] == 0
                rest = iso(naive_utc_now() + timedelta(seconds=LINKS_REST_S)) if quiet else ""
                await cursor.write({"rest_until": rest})
                result.links_cycles += 1
                return
            await cursor.write(cur)
    except Exception as e:  # noqa: BLE001 — the reconcile leg still runs after it
        result.failed(f"links {cur.get('org') or '-'}: {caller_text(e)}", e, "links")
