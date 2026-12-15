"""The lineage worker's pass (docs/architecture/decision-lineage.md): for each namespace
holding mined decisions, the backfill gives each standing extractor row that has no edge
of its own one, so a row an older build wrote, or one written while its edge failed, is
read through its lineage like any other; then the cascade retires, deletes or keeps the
decisions whose document left every read, and brings back those whose document is back.

A pass visits the namespaces that hold edges and those a discovery read found holding
extractor rows, in key order from the cursor the worker supervisor stores, so a pass cut
by its deadline continues where it stopped. A namespace is backfilled only when its write
mark moved, its last run stopped at its row bound, or six hours went by, and swept by the
cascade only when its write mark or the fingerprint of the documents its edges cite
moved, its last sweep left work, or six hours went by: a quiet namespace costs no
statement. One namespace's turn runs under its lease. `decision_cascade_enabled` off
stops the cascade at the next pass; the backfill goes on.

Before the ring, the review leg (`decision_review.review_records_leg`) brings each
org's decision attestations in line with their review records and stores an upgrade
record for each attestation no record explains; it takes at most REVIEW_SHARE of the
pass."""

from __future__ import annotations

import bisect
import itertools
import json
import logging
import time
import uuid
from collections import Counter, OrderedDict
from collections.abc import Collection, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final, NamedTuple

from server.core import leases, namespace_write_marks, org_registry
from server.core.ch import own_write_reads
from server.core.datetimes import as_aware_utc, utc_now
from server.knowledge.app import document_removals, document_state
from server.knowledge.app.document_state import HeadFacts
from server.knowledge.domain.assigned_source import is_copy_address
from server.knowledge.domain.removals import Removal
from server.knowledge.domain.sources import json_object
from server.memory.app import decision_causes, decision_lineage, decision_purge, decision_review
from server.memory.app.decision_cascade_acts import (
    Batch,
    act,
    act_deletes,
    retire_for_privacy,
    verdict_of,
)
from server.memory.domain.delete_marks import is_cascade
from server.memory.domain.lineage import (
    CASCADE_ACTOR,
    DECIDABLE_STATUSES,
    EXTRACTOR_AGENT,
    MEMORY_RESTORE_WINDOW,
    LineageEdge,
    MemoryKey,
    cited_section,
    is_pr_address,
    item_time_of,
    item_type_of,
    origin_of,
    own_edges,
    source_name_of,
)
from server.memory.domain.trust import row_content_sha256
from server.memory.store import MemoryRow, decision_reviews, memory_rows_by_identity_keys
from server.memory.store import decision_sources as store
from server.memory.store.decision_sources import Candidate
from server.observability import audit, metrics_gauges
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass, set_worker_identity

log = logging.getLogger(__name__)

WORKER: Final = "decision_cascade"
# not a setting: pass bounds
ROWS_PER_NAMESPACE: Final = 2000
BACKFILL_BATCH: Final = 500  # not a setting: pass bound
DISCOVERY_EVERY: Final = timedelta(hours=6)
DISCOVERY_RETRY: Final = timedelta(minutes=30)  # after a failed discovery
FORCED_SWEEP_EVERY: Final = timedelta(hours=6)
STOP_SHARE: Final = 0.8  # no namespace starts past 80% of the deadline
NAMESPACE_LEASE_TTL_S: Final = 120  # not a setting: the lease one namespace's pass holds
SEEN_MAX: Final = 20000  # not a setting: the process memory bound of _SEEN
CASCADE_BATCH: Final = 500  # not a setting: the keys one cascade batch reads and decides
ROTATE_EVERY_S: Final = 300  # not a setting: the pass interval; re-seeds the page order
# not a setting: the addresses one removal-records read takes
RECORDS_PAGE: Final = document_removals.MAX_ADDRESSES
# The counts a pass's status row keeps (server.workers.status.PUBLIC_COUNTS).
PUBLIC: Final = frozenset(
    {"retired", "deleted", "kept", "backfilled", "namespaces", "review_records_backfilled"}
)
REVIEW_SHARE: Final = 0.3  # not a setting: the share of the pass the review leg may use

Docs = tuple[tuple[str, int, int], ...]  # (doc namespace, newest version, rows), sorted


@dataclass(slots=True)
class _Seen:
    """What this process last did in a namespace; losing it costs one extra backfill and
    one extra sweep."""

    mark: datetime | None = None  # the write mark at the last backfill
    backfilled_at: float = 0.0
    backfill_behind: bool = False  # the last backfill stopped at ROWS_PER_NAMESPACE
    backfill_after: str = ""  # the last key that run read, where the next one starts
    docs: Docs | None = None  # the document fingerprint at the last cascade sweep
    cascade_mark: datetime | None = None  # the write mark at the last cascade sweep
    swept_at: float = 0.0
    checked_at: float = 0.0  # the last visit, swept or not
    behind: bool = False  # the last sweep left work
    left_since: float | None = None  # the oldest gone document behind a left key
    purge_waiting_since: float | None = None  # the oldest privacy tombstone awaiting purge


@dataclass(slots=True)
class SweepResult:
    """One namespace's cascade sweep. `left` counts the keys whose work is unfinished:
    deferred or unconfirmed purges, failed or contended acts, unknown authors."""

    cut: bool = False  # the candidate read found more than ROWS_PER_NAMESPACE keys
    left: int = 0
    oldest_left_at: float | None = None
    lag_s: float = 0.0
    purge_waiting_since: float | None = None

    def leave(self, rows: Sequence[Candidate]) -> None:
        """Count left keys and the oldest gone document behind them (when it was deleted;
        now with no row)."""
        now = time.time()
        for row in rows:
            self.left += 1
            gone = [_gone_epoch(e, now) for e in row.edges if not e.live]
            if gone:
                self.oldest_left_at = min(self.oldest_left_at or now, *gone)

    def wait_purge(self, rows: Sequence[Candidate], heads: Mapping[str, MemoryRow]) -> None:
        """`leave(rows)`, and lower `purge_waiting_since` to their heads' tombstones (now
        for one tombstoned this pass)."""
        self.leave(rows)
        now = time.time()
        for row in rows:
            head = heads.get(row.memory_key)
            at = head.tombstoned_at if head is not None else None
            since = as_aware_utc(at).timestamp() if at is not None else now
            self.purge_waiting_since = min(self.purge_waiting_since or since, since)


def _gone_epoch(edge: Any, now: float) -> float:
    """When a candidate edge's document left: its tombstone, now with no row."""
    return as_aware_utc(edge.superseded_at).timestamp() if edge.superseded_at is not None else now


_SEEN: OrderedDict[tuple[str, str], _Seen] = OrderedDict()  # LRU, at most SEEN_MAX
_DISCOVERED: set[tuple[str, str]] = set()  # the last good discovery
_discovered_here = False
_first_pass_at: float | None = None  # when this process's first pass started
# The pass an edge was written by, and the keys whose unparsable citation it logged.
_PASS_ID: ContextVar[str] = ContextVar("decision_cascade_pass_id", default="")
_UNPARSABLE: ContextVar[set[tuple[str, str]] | None] = ContextVar(
    "decision_cascade_unparsable", default=None
)


class Backfill(NamedTuple):
    read: int  # the keys the run read
    written: int  # the edges it wrote or rewrote
    after: str  # the last key it read


async def run(worker: str = WORKER) -> dict[str, Any]:
    """One pass; its outcome counts the edges backfilled, the decisions retired, deleted
    and kept, and the namespaces reached. A candidate page cut at its bound or a stop at
    the deadline share marks the pass behind; purges waiting on a mutation do not."""
    from server.workers.registry import pass_deadline_seconds

    global _first_pass_at
    if _first_pass_at is None:
        _first_pass_at = time.time()
    with record_pass(worker) as rec:
        started = time.monotonic()
        deadline = pass_deadline_seconds(worker)
        refused = await org_registry.work_refused()
        if refused is None:  # a shut cell gate: nothing may be taken
            pass_context.mark_idle()
            rec.outcome = {"idle": "cell_gate"}
            return rec.outcome
        _PASS_ID.set(uuid.uuid4().hex)
        _UNPARSABLE.set(set())
        # {"discovered_at": epoch, "retry_at": epoch, "after": [org, namespace],
        # "review_after": org}: under 512 characters, an org and a namespace being at most
        # 128 each.
        cursor = json_object(pass_context.resume_cursor())
        namespaces = await _namespaces(refused, cursor)
        counts: Counter[str] = Counter()
        await _review_leg(refused, namespaces, cursor, counts, started + REVIEW_SHARE * deadline)
        order = sorted(namespaces)
        after = _after(cursor)
        start = bisect.bisect_right(order, after) if after else 0
        ring = order[start:] + order[:start]
        marks: dict[str, dict[str, datetime]] = {}
        prints: dict[str, Mapping[str, tuple[int, int]] | None] = {}
        lags: list[float] = []
        reached: set[tuple[str, str]] = set()
        finished = True
        for org, ns in ring:
            pass_context.check_stop()
            if time.monotonic() - started > STOP_SHARE * deadline:
                pass_context.mark_behind()
                finished = False
                break
            if org not in marks:
                marks[org] = await _write_marks(org, [n for o, n in ring if o == org])
                prints[org] = await _fingerprints(org, namespaces)
            await sweep_namespace(
                org,
                ns,
                namespaces[(org, ns)],
                counts,
                refused,
                mark=marks[org].get(ns),
                docs=_docs(prints[org], namespaces[(org, ns)]),
                lags=lags,
            )
            reached.add((org, ns))
            cursor["after"] = [org, ns]
            pass_context.set_cursor(json.dumps(cursor))
        if finished:
            cursor.pop("after", None)
        if counts["page_cut"]:
            pass_context.mark_behind()
        _record_lags(lags, ring, reached)
        pass_context.set_cursor(json.dumps(cursor))
        pass_context.public_counts(**{k: n for k, n in counts.items() if k in PUBLIC})
        rec.outcome = dict(counts)
        return rec.outcome


async def _review_leg(
    refused: Collection[str],
    namespaces: Collection[tuple[str, str]],
    cursor: dict[str, Any],
    counts: Counter[str],
    stop_at: float,
) -> None:
    """The review leg of every org holding mined decisions or review records, round-robin
    across passes from the cursor's `review_after`, until `stop_at` (monotonic). It runs
    whatever decision_cascade_enabled says: a decision's attestation follows its records.
    When the orgs with records cannot be read, the ring's orgs are visited alone."""
    try:
        reviewed = await decision_reviews.reviewed_orgs(refused=refused)
    except Exception as e:  # noqa: BLE001 — the review leg must not stop the lineage ring
        pass_context.note_failure(e, "review_leg")
        reviewed = []
    review_orgs = sorted({o for o, _ in namespaces} | set(reviewed))
    last = str(cursor.get("review_after") or "")
    first = bisect.bisect_right(review_orgs, last) if last else 0
    for org in review_orgs[first:] + review_orgs[:first]:
        pass_context.check_stop()
        if time.monotonic() > stop_at:
            return
        try:
            leg = await decision_review.review_records_leg(org, refused, stop_at=stop_at)
        except Exception as e:  # noqa: BLE001 — one org's review leg must not stop the pass
            pass_context.note_failure(e, "review_leg")
            continue
        counts.update(
            {
                name: n
                for name, n in (
                    ("review_records_backfilled", leg.backfilled),
                    ("review_records_reconciled", leg.reconciled),
                )
                if n
            }
        )
        cursor["review_after"] = org
        pass_context.set_cursor(json.dumps(cursor))
    cursor.pop("review_after", None)


async def _fingerprints(
    org: str, namespaces: Mapping[tuple[str, str], tuple[str, ...]]
) -> Mapping[str, tuple[int, int]] | None:
    """The org's cited document namespaces' fingerprints, one read per org and pass; None
    when the cascade is off or the read failed (every namespace is then swept)."""
    if not settings.decision_cascade_enabled:
        return None
    cited = {d for (o, _ns), dnss in namespaces.items() if o == org for d in dnss}
    try:
        return await store.document_fingerprints(org, sorted(cited))
    except Exception as e:  # noqa: BLE001 — an unread fingerprint sweeps the org's namespaces
        pass_context.note_failure(e, "fingerprints")
        return None


def _docs(prints: Mapping[str, tuple[int, int]] | None, doc_nss: Sequence[str]) -> Docs | None:
    """A namespace's document fingerprint over the namespaces its edges cite."""
    if prints is None:
        return None
    return tuple(sorted((d, *prints.get(d, (0, 0))) for d in doc_nss))


def _record_lags(
    lags: Sequence[float], ring: Sequence[tuple[str, str]], reached: Collection[tuple[str, str]]
) -> None:
    """Publish the cascade lag (the swept namespaces' fresh lag, the namespaces left with
    work, the namespaces this pass did not reach) and the decision purge lag, over this
    pass's namespaces only: one that left them (erased, its org refused) is no lag."""
    now = time.time()
    terms = list(lags)
    waiting = []
    for key in ring:
        seen = _SEEN.get(key)
        if key not in reached:
            since = seen.checked_at if seen is not None and seen.checked_at else _first_pass_at
            terms.append(now - (since or now))
        if seen is None:
            continue
        if seen.left_since is not None:
            terms.append(now - seen.left_since)
        if seen.purge_waiting_since is not None:
            waiting.append(now - seen.purge_waiting_since)
    metrics_gauges.set_lineage_lag(metrics_gauges.CASCADE_LAG, max(terms, default=0.0))
    metrics_gauges.set_lineage_lag(metrics_gauges.DECISION_PURGE_LAG, max(waiting, default=0.0))


async def _namespaces(
    refused: Collection[str], cursor: dict[str, Any]
) -> dict[tuple[str, str], tuple[str, ...]]:
    """The (org, namespace) pairs holding edges, each with the namespaces of the documents
    its edges cite, and those the last good discovery found holding extractor rows (none
    cited yet). Discovery runs at a process's first pass and every DISCOVERY_EVERY; a
    failed one keeps the pairs found before and is retried after DISCOVERY_RETRY. Updates
    `cursor`'s `discovered_at` and `retry_at`."""
    global _discovered_here
    found = {(org, ns): docs for org, ns, docs in await store.edge_namespaces(refused=refused)}
    now = time.time()
    due = not _discovered_here or _epoch(cursor.get("discovered_at")) + _s(DISCOVERY_EVERY) <= now
    if due and _epoch(cursor.get("retry_at")) <= now:
        try:
            discovered = await store.extractor_namespaces(refused=refused)
        except Exception as e:  # noqa: BLE001 — a failed discovery keeps the namespaces found before
            pass_context.note_failure(e, "discovery")
            cursor["retry_at"] = int(now + _s(DISCOVERY_RETRY))
        else:
            _DISCOVERED.clear()
            _DISCOVERED.update(discovered)
            _discovered_here = True
            cursor["discovered_at"] = int(now)
            cursor.pop("retry_at", None)
    return dict.fromkeys(_DISCOVERED, ()) | found


def _s(span: timedelta) -> float:
    return span.total_seconds()


def _epoch(raw: Any) -> float:
    """A stored epoch second; 0 for anything else (a cursor an operator edited)."""
    return float(raw) if type(raw) in (int, float) else 0.0


def _after(cursor: Mapping[str, Any]) -> tuple[str, str] | None:
    raw = cursor.get("after")
    if isinstance(raw, list) and len(raw) == 2 and all(isinstance(p, str) for p in raw):
        return (raw[0], raw[1])
    return None


async def _write_marks(org: str, namespaces: list[str]) -> dict[str, datetime]:
    """namespace → its last write (`namespace_write_marks.last_writes`, this process's
    unflushed marks folded in), raised to the org-wide mark, which every writing process
    moves when it starts."""
    got = await namespace_write_marks.last_writes(org, namespaces)
    floor = got.get(namespace_write_marks.ORG_WIDE)
    marks: dict[str, datetime] = {}
    for ns in namespaces:
        times = [t for t in (got.get(ns), floor) if t is not None]
        if times:
            marks[ns] = max(times)
    return marks


def _backfill_due(seen: _Seen | None, mark: datetime | None) -> bool:
    """Never backfilled here, its write mark moved, its last run stopped at the row
    bound, or the forced interval went by."""
    return (
        seen is None
        or seen.backfill_behind
        or mark != seen.mark
        or time.time() - seen.backfilled_at >= _s(FORCED_SWEEP_EVERY)
    )


def _cascade_due(seen: _Seen | None, mark: datetime | None, docs: Docs | None) -> bool:
    """Never swept here, its last sweep left work, the documents its edges cite or its
    write mark moved, the fingerprint was not read, or the forced interval went by."""
    return (
        seen is None
        or seen.behind
        or docs is None
        or docs != seen.docs
        or mark != seen.cascade_mark
        or time.time() - seen.swept_at >= _s(FORCED_SWEEP_EVERY)
    )


def _remember(key: tuple[str, str], entry: _Seen) -> None:
    _SEEN[key] = entry
    _SEEN.move_to_end(key)
    while len(_SEEN) > SEEN_MAX:
        _SEEN.popitem(last=False)


async def sweep_namespace(
    org: str,
    namespace: str,
    doc_namespaces: Sequence[str],
    counts: Counter[str],
    refused: Collection[str] | None,
    *,
    mark: datetime | None = None,
    docs: Docs | None = None,
    lags: list[float] | None = None,
) -> None:
    """One namespace's turn: the backfill and the cascade, each when it is due, under the
    namespace's lease. A namespace another holder keeps is left to it; a failure is
    noted and retried at the next pass."""
    if not org_registry.takes_work(org, refused):
        return
    seen = _SEEN.get((org, namespace))
    backfill = _backfill_due(seen, mark)
    cascade = settings.decision_cascade_enabled and _cascade_due(seen, mark, docs)
    if not backfill and not cascade:
        if seen is not None:
            seen.checked_at = time.time()  # visited, nothing moved: the lag gauge's bound
        return  # no lease, no statement
    set_worker_identity(WORKER, org=org, namespace=namespace)
    try:
        async with leases.cluster_lease(f"{WORKER}:{org}:{namespace}", ttl_s=NAMESPACE_LEASE_TTL_S):
            entry = seen or _Seen()
            if backfill:
                start = entry.backfill_after if entry.backfill_behind else ""
                done = await backfill_namespace(org, namespace, after=start)
                counts["backfilled"] += done.written
                entry.mark, entry.backfilled_at = mark, time.time()
                entry.backfill_behind = done.read >= ROWS_PER_NAMESPACE
                entry.backfill_after = done.after if entry.backfill_behind else ""
            if cascade:
                res = await cascade_namespace(org, namespace, doc_namespaces, counts)
                _swept(entry, res, mark, docs, counts)
                if lags is not None:
                    lags.append(res.lag_s)
            _remember((org, namespace), entry)
            counts["namespaces"] += 1
    except leases.LeaseBusy:
        return
    except Exception as e:  # noqa: BLE001 — one namespace's failure must not stop the others
        log.warning("%s: %s/%s failed: %s", WORKER, org, namespace, e)
        pass_context.note_failure(e, "namespace")  # not remembered: retried next pass


def _swept(
    entry: _Seen, res: SweepResult, mark: datetime | None, docs: Docs | None, counts: Counter[str]
) -> None:
    """Remember a sweep: a page cut or a key left keeps the namespace behind (swept next
    pass whatever its fingerprint), and a page cut marks the pass behind."""
    entry.docs, entry.cascade_mark = docs, mark
    entry.swept_at = entry.checked_at = time.time()
    entry.behind = res.cut or res.left > 0
    entry.left_since = (entry.left_since or res.oldest_left_at) if res.left else None
    entry.purge_waiting_since = res.purge_waiting_since
    if res.cut:
        counts["page_cut"] += 1  # not public


async def cascade_namespace(
    org: str, namespace: str, doc_namespaces: Sequence[str], counts: Counter[str]
) -> SweepResult:
    """Decide and act on the namespace's candidate keys, at most ROWS_PER_NAMESPACE, in
    batches of CASCADE_BATCH; one audit insert per batch."""
    rows = await store.candidates(
        org,
        namespace,
        doc_namespaces,
        ROWS_PER_NAMESPACE + 1,
        rotation=int(time.time()) // ROTATE_EVERY_S,
    )
    res = SweepResult(cut=len(rows) > ROWS_PER_NAMESPACE)
    pass_id = _PASS_ID.get() or uuid.uuid4().hex  # the pass's own id (`run` sets it)
    for part in itertools.batched(rows[:ROWS_PER_NAMESPACE], CASCADE_BATCH):
        pass_context.check_stop()
        batch = await _read_batch(org, namespace, part, pass_id, counts)
        res.lag_s = max(res.lag_s, _fresh_lag(part, batch.records))
        await _decide_batch(batch.batch, part, batch.authors, batch.others, res)
        await audit.emit_many(
            "decision.cascade",
            org=org,
            namespace=namespace,
            actor=CASCADE_ACTOR,
            subjects=batch.batch.subjects,
        )
    return res


class _Read(NamedTuple):
    batch: Batch
    records: Mapping[tuple[str, str], Sequence[Removal]]
    authors: Mapping[str, str]
    others: set[str]


async def _read_batch(
    org: str, namespace: str, rows: Sequence[Candidate], pass_id: str, counts: Counter[str]
) -> _Read:
    """Everything a batch decides on: the keys' edges as stored, their heads, the
    documents they cite where the last write is (any owner), the removal records of the
    gone ones, each gone edge's cause, the served heads' authors, and for each revive
    candidate whether another writer holds the key. A PR's address is live with no read."""
    keys = [(namespace, EXTRACTOR_AGENT, "-", "-", r.memory_key) for r in rows]
    with own_write_reads():
        stored = await store.edges_of_decisions(org, keys)
    edges = {
        k[4]: sorted((e for e in stored.get(k, ()) if e.state != "deleted"), key=_address)
        for k in keys
    }
    found = await memory_rows_by_identity_keys(
        [(org, *k) for k in keys], sequential=True, include_tombstoned=True
    )
    heads = {k[5]: row for k, row in found.items()}
    every = [e for es in edges.values() for e in es]
    facts = await _facts(org, [e for e in every if not is_pr_address(e.source_uri)])

    def live(ref: tuple[str, str]) -> bool:
        return _doc_live(facts, ref)

    removed = await _records(org, [e.address for e in every if not live(e.address)])
    causes = await decision_causes.causes(
        org, [e for e in every if not live(e.address)], facts, removed
    )
    batch = Batch(org, namespace, pass_id, heads, edges, live, causes, counts)
    authors = await store.content_authors(
        org,
        namespace,
        [
            (h.memory_key, row_content_sha256(h))
            for h in heads.values()
            if decision_lineage.served(h)
        ],
    )
    others = {
        key
        for key in _revive_candidates(batch)
        if await decision_lineage.other_writer(org, namespace, key)
    }
    return _Read(batch, removed, authors, others)


def _address(e: LineageEdge) -> tuple[str, str]:
    return e.address


def _doc_live(facts: Mapping[tuple[str, str], HeadFacts], ref: tuple[str, str]) -> bool:
    """Whether a cited document is live where its last write is (`facts`, `_facts`). A
    copy's address is, and so is a PR's, which no document backs."""
    return (
        is_copy_address(ref[1]) or is_pr_address(ref[1]) or not decision_causes.is_gone(facts, ref)
    )


async def _facts(org: str, edges: Sequence[LineageEdge]) -> dict[tuple[str, str], HeadFacts]:
    """The head of each cited document where its last write is, one read per namespace."""
    by_ns: dict[str, set[str]] = {}
    for e in edges:
        by_ns.setdefault(e.doc_namespace, set()).add(e.source_uri)
    facts: dict[tuple[str, str], HeadFacts] = {}
    for dns, uris in sorted(by_ns.items()):
        got = await document_state.head_facts(org, dns, uris)
        facts.update(((dns, uri), f) for uri, f in got.items())
    return facts


async def _records(
    org: str, gone: Sequence[tuple[str, str]]
) -> dict[tuple[str, str], list[Removal]]:
    """The removed or purged records of each gone address, newest first."""
    by_ns: dict[str, list[str]] = {}
    for dns, uri in sorted(set(gone)):
        by_ns.setdefault(dns, []).append(uri)
    out: dict[tuple[str, str], list[Removal]] = {}
    for dns, uris in by_ns.items():
        for part in itertools.batched(uris, RECORDS_PAGE):
            got = await document_removals.removed_records_of(org, dns, list(part))
            out.update(((dns, uri), rs) for uri, rs in got.items())
    return out


def _revive_candidates(batch: Batch) -> list[str]:
    """The keys R3 may revive: a head the cascade tombstoned, every own document live, and
    an own retired edge younger than the restore window."""
    now = utc_now()
    out = []
    for key, head in batch.heads.items():
        if head.tombstoned_at is None or not is_cascade(head.source_trace):
            continue
        own = own_edges(head.memory_id, batch.edges.get(key, []))
        if (
            own
            and all(batch.live(e.address) for e in own)
            and any(
                e.state == "retired"
                and e.changed_at is not None
                and now - as_aware_utc(e.changed_at) < MEMORY_RESTORE_WINDOW
                for e in own
            )
        ):
            out.append(key)
    return sorted(out)


def _fresh_lag(
    rows: Sequence[Candidate], records: Mapping[tuple[str, str], Sequence[Removal]]
) -> float:
    """Seconds since the oldest gone document behind a fresh row: its tombstone, or with
    no row the newest removal record's time; 0 with none."""
    now = time.time()
    oldest: float | None = None
    for row in rows:
        if not row.fresh:
            continue
        for e in row.edges:
            if e.earlier or e.state != "live" or e.live:
                continue
            if e.superseded_at is not None:
                at: float | None = as_aware_utc(e.superseded_at).timestamp()
            else:
                stamps = [r.changed_at for r in records.get(e.address, ()) if r.changed_at]
                at = as_aware_utc(max(stamps)).timestamp() if stamps else None
            if at is not None:
                oldest = at if oldest is None else min(oldest, at)
    return max(0.0, now - oldest) if oldest is not None else 0.0


async def _decide_batch(
    batch: Batch,
    rows: Sequence[Candidate],
    authors: Mapping[str, str],
    others: set[str],
    res: SweepResult,
) -> None:
    """Decide each key and act; the deletes run their phase 1 together, then their purge
    unless the mutation tables are behind."""
    now = utc_now()
    deletes = []
    for row in rows:
        if not batch.edges.get(row.memory_key):
            continue  # every edge deleted since the candidate read
        verdict = verdict_of(batch, row.memory_key, authors, others, now)
        if verdict is None:
            res.leave([row])  # a served row whose author was not read
        elif verdict.action == "delete":
            deletes.append((row, verdict))
        elif not await act(batch, row.memory_key, verdict):
            res.leave([row])
    if not deletes:
        return
    done = await retire_for_privacy(batch, [(r.memory_key, v) for r, v in deletes])
    res.leave([r for r, _v in deletes if r.memory_key not in done])
    ready = [(r, v) for r, v in deletes if r.memory_key in done]
    if not ready:
        return
    if await decision_purge.mutations_behind():
        batch.counts["purge_deferred"] += len(ready)  # R2p next pass
        res.wait_purge([r for r, _v in ready], batch.heads)
        return
    pending = set(await act_deletes(batch, [(r.memory_key, v) for r, v in ready], now))
    batch.counts["purge_pending"] += len(pending)
    res.wait_purge([r for r, _v in ready if r.memory_key in pending], batch.heads)


async def backfill_namespace(org: str, namespace: str, *, after: str = "") -> Backfill:
    """Own edges for the namespace's standing extractor rows that have none, at most
    ROWS_PER_NAMESPACE rows after key `after`; running it twice writes the same edges.

    The edge of a row whose document is live is `live`. The edge of a served row whose
    document is gone is `kept` when the row is frozen (cause `unknown`, so the cascade
    infers it), else `live`; a row whose author is not read gets none this run. An edge
    an earlier incarnation left at the cited address is rewritten over the version read,
    unless it is refused or erasure-marked."""
    read = written = 0
    while read < ROWS_PER_NAMESPACE:
        pass_context.check_stop()
        keys = await store.unbacked_keys(org, namespace, BACKFILL_BATCH, after=after)
        if not keys:
            break
        after = keys[-1]
        read += len(keys)
        written += await _backfill_batch(org, namespace, keys)
        if len(keys) < BACKFILL_BATCH:
            break
    return Backfill(read, written, after)


async def backfill_cited(
    org: str, namespace: str, doc: decision_lineage.DocRef, *, dry_run: bool = False
) -> int:
    """Own edges at the document `doc` for the namespace's standing extractor rows whose
    citation names it and that have none there, at most ROWS_PER_NAMESPACE; the edges
    written, or with `dry_run` the edges it would write, writing none. A row whose
    citation resolves to a longer address (a heading holding a `#`) is that document's,
    left to the pass. The extractor runs it before it reads its rows on the document, so
    a row an older build mined there, or one whose edge write failed, is read as its own
    before a pass reaches the namespace."""
    keys = await store.unbacked_keys(org, namespace, ROWS_PER_NAMESPACE, doc=doc)
    written = 0
    for part in itertools.batched(keys, BACKFILL_BATCH):
        written += await _backfill_batch(org, namespace, part, dry_run=dry_run, doc=doc)
    return written


async def _backfill_batch(
    org: str,
    namespace: str,
    keys: Sequence[str],
    *,
    dry_run: bool = False,
    doc: decision_lineage.DocRef | None = None,
) -> int:
    """The edges written for `keys`' rows (those citing `doc` alone, when given), or with
    `dry_run` the edges it would write."""
    mkeys: list[MemoryKey] = [(namespace, EXTRACTOR_AGENT, "-", "-", k) for k in keys]
    found = await memory_rows_by_identity_keys([(org, *k) for k in mkeys], sequential=True)
    cited, heads = await decision_lineage.cited_heads(org, list(found.values()))
    rows = [r for r in found.values() if doc is None or cited.get(r.memory_key) == doc]
    # A new edge is written at the time its absence was read: an edge the extractor
    # writes for the row since (with its quotes) outranks it under FINAL. The read is
    # sequential, so one it wrote before, perhaps through another replica, is seen here
    # and never written over by an edge without its quotes.
    read_at = time.time_ns()
    with own_write_reads():
        stored = await store.edges_of_decisions(
            org, [decision_lineage.memory_key_of(r) for r in rows]
        )
    authors = await store.content_authors(
        org,
        namespace,
        [
            (r.memory_key, row_content_sha256(r))
            for r in rows
            if r.status in DECIDABLE_STATUSES and _gone(heads, cited.get(r.memory_key))
        ],
    )
    pass_id = _PASS_ID.get()
    edges: list[LineageEdge] = []
    rewrites: list[tuple[LineageEdge, int]] = []
    for row in rows:
        ref = cited.get(row.memory_key)
        if ref is None:
            _log_unparsable(org, row.memory_key)  # never an edge
            continue
        doc_ns, uri = ref
        head = heads.get(ref)
        state, kept_by = "live", ""
        # A standing row that is not served stays live; the cascade judges it.
        if _gone(heads, ref) and row.status in DECIDABLE_STATUSES:
            author = authors.get(row.memory_key)
            if author is None:
                continue  # unknown author: no edge this run
            kept_by = decision_lineage.frozen_by(row, None, content_author=author)
            state = "kept" if kept_by else "live"
        md: Mapping[str, Any] = head.metadata if head is not None else {}
        edge = LineageEdge(
            org=org,
            key=decision_lineage.memory_key_of(row),
            doc_namespace=doc_ns,
            source_uri=uri,
            memory_id=row.memory_id,
            section=cited_section(row.source_resource_id, doc_ns, uri),
            doc_revision=0,
            origin=origin_of(md),
            item_type=item_type_of(md),
            item_time=item_time_of(md),
            quotes=(),
            outcome_quote_sha256="",
            check_flags=(),
            state=state,
            cause="unknown" if state == "kept" else "",
            kept_by=kept_by,
            pass_id=pass_id,
            source_name=source_name_of(head.tags if head is not None else ()),
            judged_version=0,
            doc_user_id=head.user_id if head is not None else "",
        )
        at = decision_lineage.stored_at(stored.get(edge.key, ()), ref)
        if at is None:
            edges.append(edge)
        elif at.memory_id != row.memory_id and decision_lineage.replaceable(at):
            # An earlier incarnation's edge at the cited address: rewritten over the
            # version read, never written over, so a scrub stamped since stays.
            rewrites.append((edge, at.version))
        # A refused or erasure-marked edge stays, and the key is answered again next run;
        # the row's own edge here means another writer recorded it since the key read.
    if dry_run:
        return len(edges) + len(rewrites)
    await store.write_edges(edges, version=read_at)
    # One rewritten since the read is left to the next pass.
    missed = await store.rewrite_edges(rewrites)
    return len(edges) + len(rewrites) - len(missed)


def _gone(heads: Mapping[tuple[str, str], Any], ref: tuple[str, str] | None) -> bool:
    """The cited document has no head, or a deleted one."""
    if ref is None:
        return False
    head = heads.get(ref)
    return head is None or bool(head.deleted)


def _log_unparsable(org: str, key: str) -> None:
    """Warn once per pass for each key whose citation names no document; never its text."""
    logged = _UNPARSABLE.get()
    if logged is not None:
        if (org, key) in logged:
            return
        logged.add((org, key))
    log.warning("%s: decision %s cites no document it can parse", WORKER, key)
