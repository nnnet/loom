"""The lineage of mined decisions as the memory plane serves it: the edge the extractor
writes for each decision it records, the frozen rule over a row and its edge, the
document a citation names, and what a removal of documents would do to their decisions
(docs/architecture/decision-lineage.md). Other planes read lineage through here, never
through the store."""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Final, Literal

from fastapi import HTTPException

from server.auth.authz import row_in_scope
from server.core.datetimes import as_aware_utc, utc_now
from server.core.errors import ValidationError
from server.knowledge.app import document_state
from server.knowledge.app.document_state import HeadFacts
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.domain.removals import PRIVACY_CAUSES
from server.memory.api.models_crud import MemoryRestoreInput, MemoryRestoreOutput
from server.memory.domain.decision_schema import OUTCOME_KNOWN_TAG
from server.memory.domain.lineage import (
    CASCADE_ACTOR,
    DECIDABLE_STATUSES,
    ERASURE_CAUSE,
    EXTRACTOR_AGENT,
    FLAGS_MAX,
    MEMORY_RESTORE_WINDOW,
    QUOTES_MAX,
    CheckFlag,
    LineageEdge,
    MemoryKey,
    Quote,
    cut_quote,
    frozen_reason,
    is_pr_address,
    item_time_of,
    item_type_of,
    origin_of,
    own_edges,
    parse_citation,
    pick_cited,
    quote_sha256,
    source_name_of,
)
from server.memory.domain.trust import row_content_sha256
from server.memory.store import MemoryRow, memory_rows_by_identity_keys, records
from server.memory.store import decision_sources as store
from server.observability import audit, degradations
from server.operations.base import Role

log = logging.getLogger(__name__)

# not a setting: a removal preview names at most this many documents (one dialog's page)
REMOVAL_EFFECTS_MAX = 1000
RESTORE_DECISIONS_MAX: Final = 200  # not a setting: a request's bound
RESTORE_CONCURRENCY: Final = 8  # not a setting: memory.restore calls at once
RESTORABLE_IDS_MAX: Final = 50  # not a setting: the ids one deleted document's row names
# The edge states a removal acts on: the others are not served.
_SERVED_EDGES = ("live", "kept")

DocRef = tuple[str, str]  # (doc_namespace, source_uri)


def memory_key_of(row: MemoryRow) -> MemoryKey:
    """The row's decision key: its identity without the org, as an edge names it."""
    return (row.namespace, row.agent, row.user_id, row.session_id, row.memory_key)


def served(row: MemoryRow) -> bool:
    """Not tombstoned, and in a status the cascade judges."""
    return row.tombstoned_at is None and row.status in DECIDABLE_STATUSES


def fresh_edge(
    org: str,
    row: MemoryRow,
    *,
    doc_namespace: str,
    source_uri: str,
    section: str,
    doc_revision: int,
    doc_metadata: Mapping[str, Any],
    quotes: Sequence[Quote],
    check_flags: Sequence[CheckFlag],
) -> LineageEdge:
    """The `live` edge of an extractor row just written from a document: origin, item type
    and time from `doc_metadata`, the source name from its `_tags` and the uploader from
    its `_user_id` ('' when absent), `judged_version` the row's version, at most
    QUOTES_MAX quotes and FLAGS_MAX flags, each quote cut, and the outcome hash taken
    from the first quote as cut. The caller passes it to `record_mined`."""
    cut = tuple(replace(q, text=cut_quote(q.text)) for q in quotes[:QUOTES_MAX])
    return LineageEdge(
        org=org,
        key=memory_key_of(row),
        doc_namespace=doc_namespace,
        source_uri=source_uri,
        memory_id=row.memory_id,
        section=section,
        doc_revision=doc_revision,
        origin=origin_of(doc_metadata),
        item_type=item_type_of(doc_metadata),
        item_time=item_time_of(doc_metadata),
        quotes=cut,
        outcome_quote_sha256=quote_sha256(cut[0].text) if cut else "",
        check_flags=tuple(check_flags[:FLAGS_MAX]),
        state="live",
        cause="",
        kept_by="",
        pass_id="",
        source_name=source_name_of(list(doc_metadata.get("_tags") or ())),
        judged_version=row.version,
        doc_user_id=str(doc_metadata.get("_user_id") or ""),
    )


def differs(stored: LineageEdge, fresh: LineageEdge) -> bool:
    """A live edge of the row says other than what the extractor just mined."""
    return (stored.section, stored.doc_revision, stored.quotes, stored.source_name) != (
        fresh.section,
        fresh.doc_revision,
        fresh.quotes,
        fresh.source_name,
    )


def edge_wanted(stored: LineageEdge | None, row: MemoryRow, fresh: LineageEdge) -> bool:
    """Whether the row's edge at this address is to be written as `fresh`: none is stored
    (None), or the stored one may be replaced and names another row (an earlier
    incarnation's), is retired while the row is served, or is live and says other than
    what was just mined. A refused or erasure-marked edge stays, and so does the row's own
    kept edge."""
    if stored is None:
        return True
    if not replaceable(stored):
        return False
    if stored.memory_id != row.memory_id:
        return True
    if stored.state == "retired":
        return served(row)
    return stored.state == "live" and differs(stored, fresh)


def stored_at(edges: Sequence[LineageEdge], ref: DocRef) -> LineageEdge | None:
    """The stored edge at a document's address; a deleted edge names no address."""
    return next((e for e in edges if e.address == ref and e.state != "deleted"), None)


def replaceable(stored: LineageEdge) -> bool:
    """Whether a fresh edge may replace the stored one at its address: neither a refused
    edge nor an erasure-marked one, which keeps its stamp."""
    return stored.state != "refused" and stored.cause != ERASURE_CAUSE


async def record_mined(
    org: str, mined: Sequence[tuple[MemoryRow, LineageEdge]]
) -> list[LineageEdge]:
    """Write the `live` edge of each row the extractor just wrote from a document, paired
    with its `fresh_edge`: one read of the rows' edges, one insert of the edges where none
    is stored at the address, and one rewrite, read back, per slice of the stored edges
    `edge_wanted` replaces, each over the version read. An edge at another address is
    never touched. Answers the fresh edges whose rewrite did not land: the stored edge
    moved since the read (an erasure stamp, which stays, or another writer's rewrite).
    Raises what a read or a write raises."""
    if not mined:
        return []
    stored = await store.edges_of_decisions(org, [fresh.key for _row, fresh in mined])
    new: list[LineageEdge] = []
    rewrites: list[tuple[LineageEdge, int]] = []
    for row, fresh in mined:
        at = stored_at(stored.get(fresh.key, ()), fresh.address)
        if at is None:
            new.append(fresh)
        elif edge_wanted(at, row, fresh):
            rewrites.append((fresh, at.version))
    await store.write_edges(new)
    return await store.rewrite_edges(rewrites)


def frozen_by(
    row: MemoryRow, edge: LineageEdge | None, *, content_author: str, outcome_tag: bool = True
) -> str:
    """Why the row stays when its document leaves (`lineage.frozen_reason`), or ''. An
    edge naming another row is an earlier incarnation's and reads as none. With
    `outcome_tag` False the row's outcome tag is not read, so the later reasons are: for
    a caller that reads the outcome from the decision's record. Never called for an
    author that was not read."""
    kept_by = edge.kept_by if edge is not None and edge.memory_id == row.memory_id else ""
    tags = row.tags if outcome_tag else [t for t in row.tags if t != OUTCOME_KNOWN_TAG]
    return frozen_reason(
        pinned=row.pinned,
        verified_by=row.verified_by,
        verified_sha256=row.verified_sha256,
        current_sha256=row_content_sha256(row),
        tags=tags,
        content_author=content_author,
        edge_kept_by=kept_by,
    )


async def cited_heads(
    org: str, rows: Sequence[MemoryRow]
) -> tuple[dict[str, DocRef | None], dict[DocRef, HeadFacts]]:
    """key → the document each row's citation names (None: unparsable), and the head of
    each named document that has one: one head read per cited namespace over every
    candidate a citation may name, so a heading holding a `#` resolves as it is stored."""
    parsed = {row.memory_key: parse_citation(row.source_resource_id) for row in rows}
    wanted: dict[str, set[str]] = defaultdict(set)
    for got in parsed.values():
        if got is not None:
            wanted[got[0]].update(got[1])
    found = {ns: await document_state.head_facts(org, ns, uris) for ns, uris in wanted.items()}
    cited: dict[str, DocRef | None] = {}
    heads: dict[DocRef, HeadFacts] = {}
    for key, got in parsed.items():
        if got is None:
            cited[key] = None
            continue
        ns, candidates = got
        ref = cited[key] = (ns, pick_cited(candidates, found[ns]))
        if ref[1] in found[ns]:
            heads[ref] = found[ns][ref[1]]
    return cited, heads


async def removal_effects(
    org: str, doc_namespace: str, uris: Sequence[str]
) -> dict[str, tuple[int, int]]:
    """uri → (unfrozen, frozen): the served decisions mined from it that its removal would
    retire or delete, and those it would keep as "source gone". A key with another live
    document, an unknown author, an earlier incarnation's edge here, or a namespace the
    caller may not read counts in neither."""
    if len(uris) > REMOVAL_EFFECTS_MAX:
        raise ValueError(f"at most {REMOVAL_EFFECTS_MAX} documents per removal preview")
    counts = dict.fromkeys(uris, (0, 0))
    called = set(uris)
    mined: dict[MemoryKey, list[LineageEdge]] = defaultdict(list)
    for e in await store.edges_of_documents(org, doc_namespace, list(called)):
        if e.state in _SERVED_EDGES:
            mined[e.key].append(e)
    readable = {
        ns: await row_in_scope(org, ns, Role.VIEWER) for ns in sorted({k[0] for k in mined})
    }
    heads = await _heads(org, [k for k in mined if readable[k[0]]], include_tombstoned=False)
    frozen = await _frozen_alone(org, doc_namespace, called, mined, heads)
    for k, is_frozen in frozen.items():
        for uri in {e.source_uri for e in mined[k]}:
            unfrozen, kept = counts[uri]
            counts[uri] = (unfrozen, kept + 1) if is_frozen else (unfrozen + 1, kept)
    return counts


async def _heads(
    org: str, keys: Collection[MemoryKey], *, include_tombstoned: bool
) -> dict[MemoryKey, MemoryRow]:
    """The extractor's head of each key that has one."""
    found = await memory_rows_by_identity_keys(
        [(org, *k) for k in keys], sequential=True, include_tombstoned=include_tombstoned
    )
    return {k6[1:]: row for k6, row in found.items()}


async def _frozen_alone(
    org: str,
    doc_namespace: str,
    called: set[str],
    mined: Mapping[MemoryKey, Sequence[LineageEdge]],
    heads: Mapping[MemoryKey, MemoryRow],
) -> dict[MemoryKey, bool]:
    """key → whether its row is frozen, for each key of `mined` (its edges to the `called`
    documents) that a removal of those documents decides: a served head whose edges there
    are all its own and that no live document outside the call holds. A key whose author
    was not read is absent."""
    standing = {k: row for k, row in heads.items() if k in mined and served(row)}
    elsewhere = await _live_elsewhere(org, doc_namespace, called, standing)
    by_ns: dict[str, list[MemoryRow]] = defaultdict(list)
    for k, row in standing.items():
        if k not in elsewhere and all(e.memory_id == row.memory_id for e in mined[k]):
            by_ns[k[0]].append(row)
    out: dict[MemoryKey, bool] = {}
    for ns, rows in sorted(by_ns.items()):
        authors = await store.content_authors(
            org, ns, [(r.memory_key, row_content_sha256(r)) for r in rows]
        )
        for row in rows:
            author = authors.get(row.memory_key)
            if author is None:
                continue
            k = memory_key_of(row)
            edge = next((e for e in mined[k] if e.state == "kept"), mined[k][0])
            out[k] = frozen_by(row, edge, content_author=author) != ""
    return out


def _in_call(edge: LineageEdge, doc_namespace: str, called: set[str]) -> bool:
    return edge.doc_namespace == doc_namespace and edge.source_uri in called


async def _live_elsewhere(
    org: str, doc_namespace: str, called: set[str], heads: Mapping[MemoryKey, MemoryRow]
) -> set[MemoryKey]:
    """The keys whose row also cites a live document outside the call. A merged PR's
    description stays where it is, so a PR edge counts as live with no head read."""
    if not heads:
        return set()
    every = await store.edges_of_decisions(org, list(heads))
    other: dict[MemoryKey, list[DocRef]] = {}
    for k, edges in every.items():
        refs = [
            e.address
            for e in own_edges(heads[k].memory_id, edges)
            if e.state != "deleted" and not _in_call(e, doc_namespace, called)
        ]
        if refs:
            other[k] = refs
    by_ns: dict[str, set[str]] = defaultdict(set)
    live: set[DocRef] = set()
    for refs in other.values():
        for ns, uri in refs:
            if is_pr_address(uri):
                live.add((ns, uri))
            else:
                by_ns[ns].add(uri)
    for ns, uris in by_ns.items():
        found = await document_state.head_facts(org, ns, uris)
        live |= {(ns, uri) for uri, facts in found.items() if not facts.deleted}
    return {k for k, refs in other.items() if any(ref in live for ref in refs)}


@dataclass(frozen=True, slots=True)
class CascadeTally:
    """Decisions the cascade retired, deleted or kept after their document was removed."""

    retired: int = 0
    deleted: int = 0
    kept: int = 0


@dataclass(frozen=True, slots=True)
class SourceTally:
    """Decisions with a live edge to a source's documents, by what a removal would do."""

    unfrozen: int = 0
    frozen: int = 0


@dataclass(frozen=True, slots=True)
class RestorableCounts:
    """What a restore of one deleted document brings back: the decisions the cascade
    retired for it (any age), those a restore now restores (`ids`, at most
    RESTORABLE_IDS_MAX), and when the first of those stops being restorable."""

    retired: int = 0
    restorable: int = 0
    until: datetime | None = None
    ids: tuple[str, ...] = ()


def _tally(counts: Mapping[str, int]) -> CascadeTally:
    return CascadeTally(
        retired=counts.get("retired", 0),
        deleted=counts.get("deleted", 0),
        kept=counts.get("kept", 0),
    )


async def cascade_counts(org: str, namespace: str) -> CascadeTally:
    """Extractor decisions of `namespace` retired, deleted or kept, from their edges (one
    per edge)."""
    return _tally(await store.cascade_counts(org, namespace))


async def cascade_by_source(org: str, namespace: str, source_name: str) -> CascadeTally:
    """The same, for edges to that source's documents in `namespace`."""
    return _tally(await store.cascade_counts(org, namespace, source_name=source_name))


async def source_decisions(org: str, namespace: str, source_name: str) -> SourceTally:
    """Decisions with a live edge to the source's documents (approximate: an edit by a
    person is not read)."""
    unfrozen, frozen = await store.source_decisions(org, namespace, source_name)
    return SourceTally(unfrozen=unfrozen, frozen=frozen)


async def _readable(org: str, namespaces: Collection[str]) -> set[str]:
    """The namespaces the caller may read: a count never names a decision it may not."""
    return {
        ns
        for ns in sorted(namespaces)
        if await row_in_scope(org, ns, Role.VIEWER, hides_answer=False)
    }


async def restorable_counts(
    org: str, doc_namespace: str, deleted: Mapping[str, datetime]
) -> dict[str, RestorableCounts]:
    """uri → what restoring that deleted document (`deleted`: uri → when it was deleted)
    brings back, over the decisions in namespaces the caller may read and the edges
    their current row was mined from: its `retired` edges (any age; those retired within
    MEMORY_RESTORE_WINDOW are restorable) and the `live` edges of the served unfrozen rows
    the cascade will retire for it (restorable until the deletion plus the window). An
    earlier incarnation's edge restores nothing, a frozen row is kept rather than
    retired, and an edge marked for privacy is purged: none of them counts."""
    if not deleted:
        return {}
    edges = [
        e
        for e in await store.edges_of_documents(org, doc_namespace, list(deleted))
        if e.state in ("retired", "live") and e.cause not in PRIVACY_CAUSES
    ]
    readable = await _readable(org, {e.key[0] for e in edges})
    heads = await _heads(
        org, {e.key for e in edges if e.key[0] in readable}, include_tombstoned=True
    )
    own = [e for e in edges if e.key in heads and heads[e.key].memory_id == e.memory_id]
    live: dict[MemoryKey, list[LineageEdge]] = defaultdict(list)
    for e in own:
        if e.state == "live":
            live[e.key].append(e)
    frozen = await _frozen_alone(org, doc_namespace, set(deleted), live, heads)
    now = utc_now()
    by_uri: dict[str, list[tuple[LineageEdge, datetime | None]]] = defaultdict(list)
    for e in own:
        # ClickHouse answers naive UTC times; every time here is compared aware.
        if e.state == "retired":
            end = as_aware_utc(e.changed_at) + MEMORY_RESTORE_WINDOW if e.changed_at else None
            by_uri[e.source_uri].append((e, end if end is not None and end > now else None))
        elif frozen.get(e.key) is False:
            end = as_aware_utc(deleted[e.source_uri]) + MEMORY_RESTORE_WINDOW
            by_uri[e.source_uri].append((e, end))
    out: dict[str, RestorableCounts] = {}
    for uri, got in by_uri.items():
        ends = [end for _e, end in got if end is not None]
        out[uri] = RestorableCounts(
            retired=sum(e.state == "retired" for e, _end in got),
            restorable=len(ends),
            until=min(ends, default=None),
            ids=tuple(sorted(e.memory_id for e, end in got if end is not None))[
                :RESTORABLE_IDS_MAX
            ],
        )
    return out


RestoreOutcome = Literal["restored", "replaced", "expired", "deferred"]


async def restore_for_document(
    org: str, doc_namespace: str, source_uri: str
) -> tuple[int, int, int]:
    """(restored, replaced, expired) of the decisions the cascade retired for this
    document, counted for readable decision namespaces only (every one is restored). Reads
    only `retired` edges (never a refused one) and skips those with their own privacy
    cause, which the cascade purges. An earlier incarnation's edge counts `replaced`:
    memory.restore restores the key's head, a later row mined from another document. A
    restore that failed counts in none: its edge stays `retired` and the lineage worker
    revives the row (R3)."""
    edges = [
        e
        for e in await store.edges_of_documents(org, doc_namespace, [source_uri])
        if e.state == "retired" and e.cause not in PRIVACY_CAUSES
    ][:RESTORE_DECISIONS_MAX]
    if not edges:
        return 0, 0, 0
    readable = await _readable(org, {e.key[0] for e in edges})
    heads = await _heads(org, {e.key for e in edges}, include_tombstoned=True)
    sem = asyncio.Semaphore(RESTORE_CONCURRENCY)
    versions: dict[MemoryKey, int] = {}

    async def one(e: LineageEdge) -> RestoreOutcome:
        head = heads.get(e.key)
        if head is None or str(head.memory_id) != e.memory_id:
            return "replaced"  # an earlier edge, or the row is gone
        async with sem:
            try:
                return await _restore_one(org, e, versions)
            except Exception as err:  # noqa: BLE001 — one decision's failure must not fail the others
                log.warning("restore of decision %s failed: %s", e.memory_id, err)
                degradations.partial("knowledge.restore", "decisions_deferred", err)
                return "deferred"

    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(one(e)) for e in edges]
    results = [t.result() for t in tasks]
    restored = [e for e, r in zip(edges, results, strict=True) if r == "restored"]
    # Conditional on each edge's read version: one stamped since the read stays as
    # stored, and the cascade judges it.
    await store.set_edge_state(
        restored, state="live", judged_version={e.key: versions.get(e.key, 0) for e in restored}
    )
    await _audit_restored(org, restored)
    counted = [r for e, r in zip(edges, results, strict=True) if e.key[0] in readable]
    return counted.count("restored"), counted.count("replaced"), counted.count("expired")


async def _restore_one(org: str, e: LineageEdge, versions: dict[MemoryKey, int]) -> RestoreOutcome:
    """memory.restore of the edge's row, unless another writer holds a live record of
    the key (restoring would serve the decision twice) or the row's text was refused
    since."""
    ns, key = e.key[0], e.key[4]
    if await other_writer(org, ns, key):
        return "replaced"
    out = await restore_row(org, ns, key)
    if out is None:
        return "replaced"  # a person deleted or blacklisted its text
    if out.expired:
        return "expired"
    # Restored here, or found live under the same row (another restore got there first).
    if out.restored or (out.memory_id == e.memory_id and not out.redacted):
        versions[e.key] = int(out.version or 0)
        return "restored"
    return "replaced"


async def other_writer(org: str, namespace: str, memory_key: str) -> bool:
    """Another identity holds a live decision record under the key, so restoring the
    extractor's row would serve the decision twice."""
    writer = await records.live_writer_record(org, namespace, memory_key)
    return writer is not None and (writer.agent, writer.user_id, writer.session_id) != (
        EXTRACTOR_AGENT,
        "-",
        "-",
    )


async def restore_row(org: str, namespace: str, memory_key: str) -> MemoryRestoreOutput | None:
    """memory.restore of the extractor's row of the key; None when its text is refused: a
    deletion's content refusal or a blacklist pattern, each a 422."""
    from server.memory.app.restore import handle_memory_restore

    try:
        return await handle_memory_restore(
            MemoryRestoreInput(
                org=org,
                namespace=namespace,
                agent=EXTRACTOR_AGENT,
                user_id="-",
                session_id="-",
                memory_key=memory_key,
            )
        )
    except ValidationError:
        return None
    except HTTPException as e:
        if e.status_code != 422:
            raise
        return None


async def _audit_restored(org: str, edges: Sequence[LineageEdge]) -> None:
    """One `decision.cascade` row per decision namespace, action `restored`."""
    from server.memory.app.provenance import writer_actor

    by_ns: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for e in edges:
        by_ns[e.key[0]].append(
            {
                "memory_id": e.memory_id,
                "action": "restored",
                "reason": "source_restored",
                "cause": e.cause,
                "address_sha256": address_sha256(e.source_uri),
                "doc_namespace": e.doc_namespace,
                "pass_id": "",
            }
        )
    for ns, subjects in sorted(by_ns.items()):
        await audit.emit_many(
            "decision.cascade",
            org=org,
            namespace=ns,
            actor=writer_actor(CASCADE_ACTOR),
            subjects=subjects,
        )
