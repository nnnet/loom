"""What the decision cascade does to one key once `lineage.decide` gave its verdict
(docs/architecture/decision-lineage.md, "Acting"): retire, keep, judge, revive, release
or drop it, and for a privacy removal the two phases of its delete. Called by
`decision_cascade.cascade_namespace` for one batch of keys of one namespace.

Every edge write passes the edges as the batch read them, versions included, and lands
only while the stored edge is still at that version: a write that answers fewer edges
than it was given leaves the key, and the next pass decides on what is stored. A retire
tombstones with no content refusal, so a document restored later can be mined again."""

from __future__ import annotations

import logging
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from server.core.datetimes import as_aware_utc
from server.core.vectors.index.domain import PURGE_DUE_BY
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.domain.removals import PRIVACY_CAUSES
from server.memory.app import decision_lineage, decision_purge, webhooks
from server.memory.domain.delete_marks import (
    cascade_privacy_trace,
    cascade_trace,
    is_cascade_privacy,
)
from server.memory.domain.lineage import (
    EXTRACTOR_AGENT,
    MARKABLE_STATES,
    EdgeView,
    HeadView,
    LineageEdge,
    MemoryKey,
    Verdict,
    decide,
    earlier_edges,
    is_pr_address,
    own_edges,
    privacy_marked,
)
from server.memory.domain.webhook_events import memory_change
from server.memory.store import MemoryRow, version_over
from server.memory.store import decision_sources as store
from server.memory.store.pg_memory import AdmissionContendedError
from server.observability import metrics
from server.workers import pass_context

log = logging.getLogger(__name__)

DocRef = tuple[str, str]


@dataclass(slots=True)
class Batch:
    """One batch of one namespace's keys as the cascade read it. `edges`: each key's
    edges that are not deleted, in address order; `live`: whether each cited document is
    live where its last write is; `causes`: (cause, record time) of each gone edge."""

    org: str
    namespace: str
    pass_id: str
    heads: Mapping[str, MemoryRow]
    edges: Mapping[str, list[LineageEdge]]
    live: Callable[[DocRef], bool]
    causes: Mapping[tuple[str, str, str], tuple[str, datetime | None]]
    counts: Counter[str]
    subjects: list[dict[str, Any]] = field(default_factory=list)

    def key(self, memory_key: str) -> MemoryKey:
        return (self.namespace, EXTRACTOR_AGENT, "-", "-", memory_key)

    def cause_of(self, memory_key: str, e: LineageEdge) -> str:
        if self.live(e.address):
            return ""
        return self.causes.get((memory_key, *e.address), ("", None))[0]

    def own(self, memory_key: str) -> list[LineageEdge]:
        head = self.heads.get(memory_key)
        return own_edges(head.memory_id if head is not None else None, self.edges[memory_key])

    def earlier(self, memory_key: str) -> list[LineageEdge]:
        head = self.heads.get(memory_key)
        return earlier_edges(head.memory_id if head is not None else None, self.edges[memory_key])

    def audit(self, memory_key: str, action: str, reason: str, cause: str, ref: DocRef) -> None:
        head = self.heads.get(memory_key)
        edges = self.edges[memory_key]
        self.subjects.append(
            {
                "memory_id": head.memory_id if head is not None else edges[0].memory_id,
                "action": action,
                "reason": reason,
                "cause": cause,
                "address_sha256": address_sha256(ref[1]),
                "doc_namespace": ref[0],
                "pass_id": self.pass_id,
            }
        )
        metrics.record_decision_cascade(action, 1)

    def first_gone(self, memory_key: str) -> DocRef:
        """The first gone own document, else the first document: what an audit row
        names."""
        own = self.own(memory_key) or self.edges[memory_key]
        return next((e.address for e in own if not self.live(e.address)), own[0].address)


def verdict_of(
    batch: Batch, memory_key: str, authors: Mapping[str, str], others: set[str], now: datetime
) -> Verdict | None:
    """The key's verdict; None for a served head whose author was not read (the frozen
    rule is never guessed)."""
    head = batch.heads.get(memory_key)
    edges = batch.edges[memory_key]
    views = [
        EdgeView(
            state=e.state,
            cause=e.cause,
            kept_by=e.kept_by,
            changed_at=as_aware_utc(e.changed_at),
            judged_version=e.judged_version,
            doc_live=batch.live(e.address),
            doc_cause=batch.cause_of(memory_key, e),
            memory_id=e.memory_id,
        )
        for e in edges
    ]
    view = None
    frozen = ""
    if head is not None:
        view = HeadView(
            served=decision_lineage.served(head),
            tombstoned=head.tombstoned_at is not None,
            rejected=head.tombstoned_at is None and head.status == "rejected",
            trace=head.source_trace or "",
            version=int(head.version),
            memory_id=str(head.memory_id),
            other_writer=memory_key in others,
        )
        if view.served:
            author = authors.get(memory_key)
            if author is None:
                return None
            kept = next((e for e in batch.own(memory_key) if e.state == "kept"), None)
            frozen = decision_lineage.frozen_by(head, kept, content_author=author)
    return decide(head=view, frozen=frozen, edges=views, now=now)


async def act(batch: Batch, memory_key: str, verdict: Verdict) -> bool:
    """Run a verdict other than `delete`; False leaves the key for the next pass (a write
    contended or failed, or an edge rewritten since the read)."""
    try:
        return await _ACTS[verdict.action](batch, memory_key, verdict)
    except AdmissionContendedError:
        return False  # judged again next pass
    except Exception as e:  # noqa: BLE001 — one key's failure must not stop the batch
        log.warning("decision_cascade: %s of %s failed: %s", verdict.action, memory_key, e)
        pass_context.note_failure(e, verdict.action)
        return False


async def _tombstone(head: MemoryRow, trace: str) -> int:
    """The cascade's tombstone of `head`: no content refusal, exact over the head read,
    then what was derived from it, then the event. Answers its version."""
    from server.memory.app import handlers

    version = version_over(head)
    await handlers._write_tombstone_row(
        head, version=version, trace=trace, refuse_value=False, exact=True
    )
    try:
        await handlers._retire_derived(head, version=version, op="decision.cascade")
    finally:
        await webhooks.announce([("memory.tombstoned", memory_change(head, version))])
    return version


async def _retire(batch: Batch, memory_key: str, verdict: Verdict) -> bool:
    head = batch.heads[memory_key]
    own = batch.own(memory_key)
    if verdict.memory_write:
        judged = await _tombstone(head, cascade_trace(verdict.cause))
    else:
        judged = int(head.version)  # R5: the tombstone is in; only the edges are left
    written = await store.set_edge_state(
        own, state="retired", cause=verdict.cause, pass_id=batch.pass_id, judged_version=judged
    )
    if written < len(own):
        return False
    batch.counts["retired"] += 1
    batch.audit(
        memory_key,
        "retired",
        f"source_removed:{verdict.cause}",
        verdict.cause,
        batch.first_gone(memory_key),
    )
    return True


def _marking(batch: Batch, memory_key: str, e: LineageEdge) -> str:
    """The privacy cause an earlier edge carries or its document's removal gives; ''."""
    if e.cause in PRIVACY_CAUSES:
        return e.cause
    cause = batch.cause_of(memory_key, e)
    return cause if cause in PRIVACY_CAUSES else ""


async def _keep(batch: Batch, memory_key: str, verdict: Verdict) -> bool:
    """R7, R8: the row stays. An own edge whose document is gone, or that carries its
    own privacy mark, is written `kept` with the verdict's reason and cause, and each
    earlier edge the mark names with its own cause; under a privacy cause their quotes
    and check flags are emptied. An own edge whose document is live follows it: `kept`
    or `retired` goes `live` (R11), any other stays. So a mark that reaches the row only
    through an earlier edge writes no own edge at a live document, and the key settles;
    an own edge at a gone document takes the mark's privacy cause and loses its quotes."""
    version = int(batch.heads[memory_key].version)
    kept: dict[str, list[LineageEdge]] = defaultdict(list)
    back: list[LineageEdge] = []
    for e in batch.own(memory_key):
        if batch.live(e.address) and not privacy_marked(e):
            if e.state in ("kept", "retired"):
                back.append(e)
        elif _unlike(e, verdict.kept_by, verdict.cause, version):
            kept[verdict.cause].append(e)
    for e in batch.earlier(memory_key):
        cause = _marking(batch, memory_key, e)
        if cause and _unlike(e, verdict.kept_by, cause, version):
            kept[cause].append(e)
    for cause, edges in sorted(kept.items()):
        written = await store.set_edge_state(
            edges,
            state="kept",
            cause=cause,
            kept_by=verdict.kept_by,
            pass_id=batch.pass_id,
            judged_version=version,
            scrub_text=cause in PRIVACY_CAUSES,
        )
        if written < len(edges):
            return False
    if not await _turn_live(batch, back, version):
        return False
    turned = [
        e for es in kept.values() for e in es if (e.state, e.kept_by) != ("kept", verdict.kept_by)
    ]
    if turned:
        batch.counts["kept"] += 1
        batch.audit(
            memory_key,
            "restored" if verdict.kept_by == "restored" else "kept",
            f"source_removed:{verdict.cause}",
            verdict.cause,
            next(
                (e.address for e in turned if not batch.live(e.address)),
                batch.first_gone(memory_key),
            ),
        )
    return True


def _unlike(e: LineageEdge, kept_by: str, cause: str, version: int) -> bool:
    """The edge is not yet `kept` for this reason and cause, judged at this version."""
    return (e.state, e.kept_by, e.cause, e.judged_version) != ("kept", kept_by, cause, version)


async def _judge(batch: Batch, memory_key: str, verdict: Verdict) -> bool:
    """R0, R6: record the head version judged on own live, kept and retired edges, so no
    arm selects the key until the row moves."""
    version = int(batch.heads[memory_key].version)
    groups: dict[tuple[str, str, str], list[LineageEdge]] = defaultdict(list)
    for e in batch.own(memory_key):
        if e.state in ("live", "kept", "retired") and e.judged_version != version:
            groups[(e.state, e.cause, e.kept_by)].append(e)
    for (state, cause, kept_by), edges in sorted(groups.items()):
        written = await store.set_edge_state(
            edges,
            state=state,
            cause=cause,
            kept_by=kept_by,
            pass_id=batch.pass_id,
            judged_version=version,
        )
        if written < len(edges):
            return False
    batch.counts["judged"] += 1
    return True


async def _revive(batch: Batch, memory_key: str, verdict: Verdict) -> bool:
    """R3: the documents are back within the window, so the row is restored. A row whose
    text was refused or redacted since, or past the window, stays tombstoned with its
    edges `retired`, as for another writer's record (R3r)."""
    out = await decision_lineage.restore_row(batch.org, batch.namespace, memory_key)
    if out is None or out.expired or out.redacted:
        return True
    if not out.restored:
        return False
    retired = [e for e in batch.own(memory_key) if e.state == "retired"]
    turned = await _turn_live(batch, retired, int(out.version or 0))
    batch.counts["restored"] += 1
    batch.audit(
        memory_key, "restored", "source_restored", verdict.cause, batch.own(memory_key)[0].address
    )
    return turned


async def _release(batch: Batch, memory_key: str, verdict: Verdict) -> bool:
    """R6, R11: the documents are live again, so kept and retired own edges are live."""
    edges = [e for e in batch.own(memory_key) if e.state in ("kept", "retired")]
    return await _turn_live(batch, edges, int(batch.heads[memory_key].version))


async def _turn_live(batch: Batch, edges: list[LineageEdge], version: int) -> bool:
    """Write the edges `live`, with no reason or cause, judged at `version`; False when
    one was rewritten since the read."""
    if not edges:
        return True
    written = await store.set_edge_state(
        edges, state="live", pass_id=batch.pass_id, judged_version=version
    )
    return written == len(edges)


async def _drop(batch: Batch, memory_key: str, verdict: Verdict) -> bool:
    """R2, R4: the row is gone or another hand deleted it; its own live edges go, each
    only up to the version read. Under R4 a PR's edge stays: it is how read-back tells a
    person's delete of a decision the PR states (`lineage.deleted_by_principal`), and no
    arm selects a tombstoned row by it."""
    own = batch.own(memory_key)
    if memory_key in batch.heads:
        own = [e for e in own if not is_pr_address(e.source_uri)]
    await store.drop_edges(batch.org, own)
    return True


async def _nothing(batch: Batch, memory_key: str, verdict: Verdict) -> bool:
    return True


_ACTS: Mapping[str, Callable[[Batch, str, Verdict], Awaitable[bool]]] = {
    "retire": _retire,
    "keep": _keep,
    "judge": _judge,
    "revive": _revive,
    "release": _release,
    "drop": _drop,
    "none": _nothing,
}


async def retire_for_privacy(batch: Batch, deletes: Sequence[tuple[str, Verdict]]) -> set[str]:
    """Phase 1 of each delete, never gated: stamp the key's unmarked live, retired and
    refused edges, own and earlier, with the privacy cause (state, `changed_at` and
    `judged_version` kept), then tombstone a standing head, so the decision leaves every
    read at once. Answers the keys done; no audit row yet. `privacy_retired` counts a key
    only when this pass wrote its mark or its tombstone, not one waiting on its purge."""
    done: set[str] = set()
    for memory_key, verdict in deletes:
        try:
            marked = await _mark(batch, memory_key, verdict.cause)
            if marked is None:
                continue  # an edge rewritten since the read: decided again next pass
            wrote = marked > 0
            head = batch.heads.get(memory_key)
            if head is not None and head.tombstoned_at is None:
                await _tombstone(head, cascade_privacy_trace(verdict.cause))
                wrote = True
            done.add(memory_key)
            if wrote:
                batch.counts["privacy_retired"] += 1
        except AdmissionContendedError:
            continue  # left with its mark
        except Exception as e:  # noqa: BLE001 — one key's failure must not stop the batch
            log.warning("decision_cascade: privacy retire of %s failed: %s", memory_key, e)
            pass_context.note_failure(e, "privacy_retire")
    return done


async def _mark(batch: Batch, memory_key: str, cause: str) -> int | None:
    """Stamp the key's markable edges that carry no privacy cause with `cause`. Answers
    the edges stamped, 0 when every one already carried one; None when a write landed
    on fewer edges than it was given."""
    groups: dict[tuple[str, str], list[LineageEdge]] = defaultdict(list)
    for e in batch.edges[memory_key]:
        if e.state in MARKABLE_STATES and e.cause not in PRIVACY_CAUSES:
            groups[(e.state, e.kept_by)].append(e)
    stamped = 0
    for (state, kept_by), edges in sorted(groups.items()):
        written = await store.set_edge_state(
            edges, state=state, cause=cause, kept_by=kept_by, pass_id=batch.pass_id
        )
        if written < len(edges):
            return None
        stamped += written
    return stamped


def due_by(batch: Batch, memory_keys: Iterable[str], now: datetime) -> datetime:
    """`PURGE_DUE_BY` after the oldest removal behind the keys: the privacy record that
    gave a key its cause, else its phase-1 tombstone (now for one written this pass),
    else now."""
    stamps: list[datetime] = []
    for memory_key in memory_keys:
        recorded = [
            at
            for e in batch.edges[memory_key]
            if (at := batch.causes.get((memory_key, *e.address), ("", None))[1]) is not None
        ]
        head = batch.heads.get(memory_key)
        if recorded:
            stamps.append(min(as_aware_utc(at) for at in recorded))
        elif (
            head is not None
            and head.tombstoned_at is not None
            and (is_cascade_privacy(head.source_trace))
        ):
            stamps.append(as_aware_utc(head.tombstoned_at))
        else:
            stamps.append(now)
    return min(stamps, default=now) + PURGE_DUE_BY


async def act_deletes(
    batch: Batch, ready: Sequence[tuple[str, Verdict]], now: datetime
) -> list[str]:
    """Phase 2: purge the keys, one call per cause; audit the confirmed ones. Answers the
    keys still holding edges that are not deleted (unconfirmed: a mutation still
    running), or every key of a call that failed."""
    by_cause: dict[str, list[str]] = defaultdict(list)
    for memory_key, verdict in ready:
        by_cause[verdict.cause].append(memory_key)
    pending: list[str] = []
    for cause, memory_keys in sorted(by_cause.items()):
        keys = [batch.key(k) for k in memory_keys]
        try:
            confirmed = await decision_purge.purge_decisions(
                batch.org,
                keys,
                cause=cause,
                pass_id=batch.pass_id,
                vectors="window",
                due_by=due_by(batch, memory_keys, now),
            )
            left: set[str] = set()
            if confirmed < len(keys):
                stored = await store.edges_of_decisions(batch.org, keys)
                left = {
                    k[4] for k, edges in stored.items() if any(e.state != "deleted" for e in edges)
                }
        except Exception as e:  # noqa: BLE001 — the keys keep their mark and are purged later
            log.warning("decision_cascade: purge of %d decisions failed: %s", len(keys), e)
            pass_context.note_failure(e, "purge")
            pending += memory_keys
            continue
        pending += [k for k in memory_keys if k in left]
        for k in memory_keys:
            if k not in left:
                batch.counts["deleted"] += 1
                batch.audit(k, "deleted", f"source_removed:{cause}", cause, batch.first_gone(k))
    return pending


__all__ = [
    "Batch",
    "act",
    "act_deletes",
    "due_by",
    "retire_for_privacy",
    "verdict_of",
]
