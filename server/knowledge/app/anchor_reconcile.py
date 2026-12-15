"""The reconcile leg of the `code_doc_anchors` worker: page every org's documents and
re-parse those whose parse record is behind them (no record, other text, an older parse
version, other inputs or rules), and close the marks of documents found deleted. It is
the upgrade backfill, the catch-up of writes an older build made, the repair of a crash
between a publish and its effects, and what makes a rules change take effect.

Each org keeps a cursor; after a cycle that re-parsed nothing it rests, and a probe of the
documents written since a watermark repairs a crash meanwhile: a cycle covered every
document written before it started, so the watermark starts there. Focus items are
served first: documents a caller names, and the documents of a namespace or in a
repository's scope whose rules a setter changed. A re-parse of unchanged text writes
nothing.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import time
import uuid
from collections import defaultdict
from collections.abc import Iterator, Sequence
from datetime import datetime, timedelta
from typing import Any

from server.code.app import memory_links as code
from server.code.app.anchor_reads import Cursor
from server.core import org_registry
from server.core.background import bounded_gather
from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now, naive_utc_now_ms
from server.core.errors import caller_text
from server.knowledge.app import anchoring, link_effects, link_pass, link_targets, mark_writes
from server.knowledge.app.anchor_pass import DIRTY_GRACE_S, AnchorPassResult
from server.knowledge.app.anchoring import RevisionPlan, WaveReads
from server.knowledge.app.document_effects import WAVE_MAX
from server.knowledge.domain import anchor_grammar, marks
from server.knowledge.domain.anchor_check import CURSOR_NS
from server.knowledge.domain.document_links import LinkWarning
from server.knowledge.domain.marks import iso, parsed_at
from server.knowledge.store import document_parses, documents
from server.knowledge.store.document_marks import DocIdentity
from server.knowledge.store.document_parses import Currency
from server.knowledge.store.documents import DocumentRow, ReconcileRow
from server.settings import settings

log = logging.getLogger(__name__)

FOCUS_PREFIX = "focus/"
FOCUS_DOCS_MAX = 1_000  # not a setting: documents one focus item holds
PROBE_EVERY_S = 600  # not a setting: crash-repair probe period per resting org
PROBE_KEYS_MAX = 10_000  # not a setting: candidate keys one probe reads
RECONCILE_WAVE_BYTES = 32 << 20  # not a setting: text one claim wave may read

# orgs with documents, re-read at most every PROBE_EVERY_S: (read at, monotonic; orgs)
_ORGS: tuple[float, list[str]] = (float("-inf"), [])
_turns = itertools.count()  # each pass starts one org further on


def reconcile_cursor(org: str) -> Cursor[dict[str, Any]]:
    """`after` (the last key paged), `cycle_started_at` (when the cycle read its first
    page), `reconciled_at` (set when the org's documents were first all paged),
    `rest_until`, `reparsed_in_cycle` and, in the first cycle, `trunks_done` (the org's
    trunk code namespaces were paged first)."""
    return Cursor(f"reconcile/{org}", {}, namespace=CURSOR_NS)


def _watermark(org: str) -> Cursor[dict[str, Any]]:
    """The crash-repair probe's resume point: a document version and when it probed."""
    return Cursor(f"watermark/{org}", {}, namespace=CURSOR_NS)


async def focus(
    org: str,
    *,
    namespace: str = "",
    repo_id: str = "",
    documents: Sequence[tuple[str, str]] = (),
    live_only: bool = False,
) -> None:
    """Ask the reconcile leg to page this namespace's documents, every document in this
    repository's scope, or these documents, before it pages on. Each item is its own
    row under a fresh key, so no setter's item replaces another's; documents go as items
    of at most FOCUS_DOCS_MAX. With `live_only`, only documents with a live head are
    named: no cursor then holds an address an erasure purged. Nothing with the worker
    off, which reads no item: once on, its cycles parse every document behind."""
    if not settings.code_doc_anchors_enabled:
        return
    if namespace:
        await _focus_item(org, "n", {"namespace": namespace, "after": None})
    if repo_id:
        await _focus_item(org, "r", {"repo_id": repo_id, "after": None})
    keys = sorted(set(documents))
    if live_only:
        live = await link_targets.document_heads(org, keys)
        keys = [k for k in keys if k in live]
    for i in range(0, len(keys), FOCUS_DOCS_MAX):
        await _focus_item(org, "d", {"docs": [list(k) for k in keys[i : i + FOCUS_DOCS_MAX]]})


async def _focus_item(org: str, kind: str, value: dict[str, Any]) -> None:
    item = f"{FOCUS_PREFIX}{org}/{kind}/{uuid.uuid4().hex}"
    await Cursor[dict[str, Any]](item, {}, namespace=CURSOR_NS).write(value)


def _by_namespace(keys: Sequence[tuple[str, str]]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = defaultdict(list)
    for ns, uri in keys:
        out[ns].append(uri)
    return dict(out)


async def _orgs() -> list[str]:
    global _ORGS
    read_at, orgs = _ORGS
    if time.monotonic() - read_at >= PROBE_EVERY_S:
        _ORGS = (time.monotonic(), await documents.document_orgs())
    return _ORGS[1]


async def reconcile(result: AnchorPassResult, *, until: float) -> None:
    """Turns until `until` (time.monotonic()), each serving every org one page (its focus
    items first), starting one org further on each pass. An org leaves the turns once it
    rests or its cycle ends, and when it fails, which the next pass retries from its
    cursor."""
    refused = await org_registry.work_refused()
    if refused is None:
        return
    orgs = await _orgs()
    start = next(_turns) % max(1, len(orgs))
    turn = [o for o in orgs[start:] + orgs[:start] if org_registry.takes_work(o, refused)]
    while turn:
        paging: list[str] = []
        for org in turn:
            if time.monotonic() >= until:
                return
            try:
                if await _org(org, result, until=until):
                    paging.append(org)
            except Exception as e:  # noqa: BLE001 — one org's failure never stops the others
                log.warning(
                    "document anchors: reconcile %s failed: %s: %s", org, type(e).__name__, e
                )
                result.failed(f"reconcile {org}: {caller_text(e)}", e, f"{org}:reconcile")
        turn = paging


async def _org(org: str, result: AnchorPassResult, *, until: float) -> bool:
    """Serve the org's focus items until `until`, then its next page, or the probe while
    it rests. Whether its cycle has a page left, or True when `until` came first: the
    focus items left wait for the next pass."""
    if not await _focused(org, result, until=until):
        return True
    cursor = reconcile_cursor(org)
    cur = await cursor.read()
    now = naive_utc_now()
    if cur.get("rest_until") and parsed_at(cur["rest_until"]) > now:
        await _probe_if_due(org, result)
        return False
    started = cur.get("cycle_started_at") or iso(now)
    after = (str(cur["after"][0]), str(cur["after"][1])) if cur.get("after") else None
    batch = int(settings.code_doc_anchors_reconcile_batch)
    # A first cycle pages the org's trunk code namespaces (its repositories' documents)
    # before the rest, so their baselines start early; the whole pass then reads them
    # again, current by then.
    trunks = None
    if not cur.get("reconciled_at") and not cur.get("trunks_done"):
        trunks = sorted(ns for o, ns in code.followed_trunks() if o == org) or None
    page = await documents.reconcile_page(org, after, batch=batch, namespaces=trunks)
    reparsed = cur.get("reparsed_in_cycle", 0) + await _reconcile_rows(org, page, result)
    paged = {"cycle_started_at": started, "reparsed_in_cycle": reparsed}
    if len(page) >= batch:
        last = page[-1]
        await cursor.write(cur | paged | {"after": [last["namespace"], last["source_uri"]]})
        return True
    if trunks is not None:
        await cursor.write(cur | paged | {"after": None, "trunks_done": True})
        return True
    # the cycle read every document written before it started, less the clock's grace
    start_ns = int(datetime.fromisoformat(started).timestamp()) * 10**9
    await _watermark(org).write(
        {"version": start_ns - DIRTY_GRACE_S * 10**9, "probed_at": iso(now)}
    )
    rest = timedelta(seconds=int(settings.code_doc_anchors_reconcile_cycle_seconds))
    await cursor.write(
        {
            "after": None,
            "cycle_started_at": "",
            "reconciled_at": cur.get("reconciled_at") or iso(now),
            "rest_until": iso(now + rest) if reparsed == 0 else "",
            "reparsed_in_cycle": 0,
        }
    )
    return False


async def _focused(org: str, result: AnchorPassResult, *, until: float) -> bool:
    """Serve the org's focus items until `until`: a documents item whole, its documents'
    edges and the pages built from them observed too; a namespace or repository item one
    page. An item of a kind this build does not know is left to the build that wrote it.
    False when `until` came first."""
    items = await code.worker_cursors(f"{FOCUS_PREFIX}{org}/", namespace=CURSOR_NS)
    for name, raw in sorted(items.items()):
        if time.monotonic() >= until:
            return False
        item = json.loads(raw)
        if "docs" in item:
            keys = [(str(ns), str(uri)) for ns, uri in item["docs"]]
            await _reconcile_rows(org, await documents.reconcile_rows(org, keys), result)
            await link_pass.observe_documents(org, keys, result)
            await code.delete_worker_cursors([name], namespace=CURSOR_NS)
        elif "namespace" in item or "repo_id" in item:
            await _scope_page(org, name, item, result)
    return True


async def _scope_page(org: str, name: str, item: dict[str, Any], result: AnchorPassResult) -> None:
    """One page of a namespace or repository item, kept with its position until a short
    page ends it. Read with sequential consistency: the setter stored its rules before
    the item, and a replica that has the item but not yet the rules would find every
    record current and end the item."""
    batch = int(settings.code_doc_anchors_reconcile_batch)
    after = (str(item["after"][0]), str(item["after"][1])) if item.get("after") else None
    with sequential_reads():
        if "namespace" in item:
            rows = await documents.reconcile_page(
                org, after, batch=batch, namespaces=[str(item["namespace"])]
            )
            keys = [(d["namespace"], d["source_uri"]) for d in rows]
        else:
            keys = await document_parses.scoped_page(org, str(item["repo_id"]), after, batch=batch)
            rows = await documents.reconcile_rows(org, keys)
        await _reconcile_rows(org, rows, result)
    # a page ends where the keys it paged end: a scoped key may have no documents row
    if len(keys) < batch:
        await code.delete_worker_cursors([name], namespace=CURSOR_NS)
    else:
        await Cursor[dict[str, Any]](name, {}, namespace=CURSOR_NS).write(
            item | {"after": list(keys[-1])}
        )


async def _probe_if_due(org: str, result: AnchorPassResult) -> None:
    """The documents written since the watermark, re-parsed where behind: what a crash
    between a publish and its effects left while the org rests. The cycle that ended
    wrote the watermark."""
    mark = _watermark(org)
    w = await mark.read()
    now = naive_utc_now()
    if (now - parsed_at(w["probed_at"])).total_seconds() < PROBE_EVERY_S:
        return
    clock_ns = time.time_ns()
    found = await documents.written_since(org, int(w["version"]), limit=PROBE_KEYS_MAX)
    keys = sorted({(ns, uri) for ns, uri, _ in found})
    await _reconcile_rows(org, await documents.reconcile_rows(org, keys), result)
    version = found[-1][2] if len(found) >= PROBE_KEYS_MAX else clock_ns - DIRTY_GRACE_S * 10**9
    await mark.write({"version": max(version, int(w["version"])), "probed_at": iso(now)})


class _Rules:
    """Rules digests by namespace and repository scope, read once a page."""

    def __init__(self, org: str) -> None:
        self.org = org
        self._digests: dict[tuple[str, tuple[str, ...]], str] = {}

    async def digest(self, namespace: str, repo_ids: Sequence[str]) -> str:
        key = (namespace, tuple(repo_ids))
        if key not in self._digests:
            self._digests[key] = (await anchoring.rules_now(self.org, *key)).digest()
        return self._digests[key]


async def needs(org: str, cur: Currency | None, doc: ReconcileRow, rules: _Rules) -> bool:
    """Whether a live document's parse record is behind it: none, another text, an older
    parse version, other inputs or rules, or a `loom-repo:` name no repository held at
    the parse that one holds now."""
    if cur is None or not document_parses.is_current(
        cur, content_sha256=doc["content_sha256"], version=doc["version"]
    ):
        return True
    if cur["parse_version"] < anchor_grammar.PARSE_VERSION:
        return True
    inputs = anchor_grammar.row_inputs(doc["tags"], doc["auto_anchors_off"], doc["hidden_json"])
    if cur["inputs_sha256"] != inputs:
        return True
    if cur["rules_digest"] != await rules.digest(doc["namespace"], cur["repo_ids"]):
        return True
    return (
        cur["scope_via"] == "frontmatter"
        and not cur["repo_ids"]
        and anchoring.frontmatter_repo_id(org, cur["scope_ref"]) != ""
    )


async def _reconcile_rows(org: str, rows: Sequence[ReconcileRow], result: AnchorPassResult) -> int:
    """Re-parse the live documents of `rows` whose record is behind, and close the marks
    of the deleted ones a live record still names: in claim waves, written under their
    claims. Returns the documents re-parsed."""
    keys = [(d["namespace"], d["source_uri"]) for d in rows]
    current = await document_parses.currency(org, keys)
    rules = _Rules(org)
    stale: list[ReconcileRow] = []
    for d in rows:
        cur = current.get((d["namespace"], d["source_uri"]))
        if d["superseded_at"] is not None:
            if cur is not None and cur["tombstoned_at"] is None:
                stale.append(d)
        elif await needs(org, cur, d, rules):
            stale.append(d)
    done = 0
    for wave in _waves(stale):
        done += await _wave(org, wave, result)
    return done


def _waves(docs: Sequence[ReconcileRow]) -> Iterator[list[ReconcileRow]]:
    """At most WAVE_MAX documents and RECONCILE_WAVE_BYTES of text a wave."""
    wave: list[ReconcileRow] = []
    size = 0
    for d in docs:
        full = len(wave) >= WAVE_MAX
        if wave and (full or size + int(d["content_bytes"]) > RECONCILE_WAVE_BYTES):
            yield wave
            wave, size = [], 0
        wave.append(d)
        size += int(d["content_bytes"])
    if wave:
        yield wave


async def _wave(org: str, docs: list[ReconcileRow], result: AnchorPassResult) -> int:
    """Plan the claimed documents over the wave's shared reads, then insert every plan
    made at once; a plan that fails is noted on the pass."""
    # not served: re-parses with the row's hidden ranges (`hidden_text.row_ranges`)
    keys = [(d["namespace"], d["source_uri"]) for d in docs]
    async with mark_writes.claimed_wave(org, keys) as held:
        rows: list[DocumentRow] = []
        for ns, uris in _by_namespace(held).items():
            rows += await documents.get_many_by_uris(org, ns, uris, include_superseded=True)
        at = naive_utc_now_ms()
        wave = await WaveReads.read((org, r.namespace, r.source_uri) for r in rows)
        plans = await bounded_gather(
            int(settings.code_doc_anchors_reconcile_concurrency),
            [_plan(row, at, wave) for row in rows],
            return_exceptions=True,
        )
        ok: list[tuple[DocumentRow, RevisionPlan]] = []
        for row, p in zip(rows, plans, strict=True):
            if isinstance(p, asyncio.CancelledError):
                raise p  # cancellation stops the wave
            if isinstance(p, BaseException):
                result.failed(
                    f"reconcile {org}/{row.namespace}/{row.source_uri}: {p}", p, f"{org}:reconcile"
                )
                continue
            ok.append((row, p))
        links = await _links(org, ok, wave, at, result)
        if links is None:
            return 0  # the records stay behind: the next cycle parses them again
        written = [p.with_link_warnings(_warnings(links, row)) for row, p in ok]
        await anchoring.write_plans(written, links=links.to_plan())
    await _replaced_effects(org, links, result)
    reparsed = sum(row.superseded_at is None for row, _ in ok)
    result.reparsed += reparsed
    result.gone += len(ok) - reparsed
    result.cleared += sum(sum(p.marks.cleared.values()) for _, p in ok)
    return reparsed


def _item(row: DocumentRow, p: RevisionPlan) -> link_effects.LinkItem:
    """A re-parse as `plan_links` sees it: its frontmatter replaces, or a deleted
    document's end of its replaces, in its writer's name through the worker."""
    key = (row.namespace, row.source_uri)
    live = row if row.superseded_at is None else None
    return link_effects.LinkItem(
        key,
        row,
        live,
        None,
        row.actor,
        "worker",
        fm_links=p.fm_links,
        previous_fm_links=p.previous_fm_links,
        older_record=p.older_record,
        drops_decisions=p.drops_decisions,
    )


async def _links(
    org: str,
    ok: Sequence[tuple[DocumentRow, RevisionPlan]],
    wave: WaveReads,
    at: datetime,
    result: AnchorPassResult,
) -> link_effects.LinkWave | None:
    """The wave's replaces edges, planned under its claims over the open marks `wave`
    read; None after a failure."""
    links = link_effects.LinkWave(org, at)
    try:
        items = [_item(row, p) for row, p in ok]
        await link_effects.plan_links(links, items, wave.marks_of(org))
    except Exception as e:  # noqa: BLE001 — one wave's links must not stop the reconcile
        result.failed(f"reconcile {org} links: {caller_text(e)}", e, f"{org}:reconcile")
        return None
    return links


def _warnings(links: link_effects.LinkWave, row: DocumentRow) -> list[LinkWarning]:
    outcome = links.outcomes.get((row.namespace, row.source_uri))
    return outcome.link_warnings if outcome is not None else []


async def _replaced_effects(
    org: str, links: link_effects.LinkWave, result: AnchorPassResult
) -> None:
    """The marks of the documents the wave's new replaces edges name, closed in claim
    waves of their own."""
    if not links.effects:
        return
    try:
        r = await link_effects.write_effects(org, links.effects, actor=marks.WORKER_ACTOR)
    except Exception as e:  # noqa: BLE001 — the links leg closes them later
        result.failed(f"reconcile {org} replaced: {caller_text(e)}", e, f"{org}:reconcile")
        return
    result.replaced_closed += r.closed
    result.links_busy += r.busy


async def _plan(row: DocumentRow, at: datetime, wave: WaveReads) -> RevisionPlan:
    # a delete or text change no write's effects saw (an N-1 write, a crash before its
    # effects) closes in the writer's name, through the worker
    if row.superseded_at is not None:
        return await anchoring.delete_plan(
            row.org,
            row.namespace,
            row.source_uri,
            writer=row.actor,
            identity=DocIdentity(row.agent, row.user_id, row.session_id),
            at=at,
            wave=wave,
            channel="worker",
        )
    close = anchoring.close_of(row, row.actor, at, channel="worker")
    return await anchoring.plan_revision(
        row, writer=row.actor, writer_reads=None, at=at, wave=wave, close=close
    )
