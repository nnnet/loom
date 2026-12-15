"""The purge of mined decisions (docs/architecture/decision-lineage.md, "Purge"): every
version and copy of the extractor's decisions, under every `memory_id` a key ever held,
when the document they were mined from is removed for privacy or a speaker is erased.

Per namespace, in groups of at most `GROUP_KEYS` keys: the ids and records are read
first; then, inside the rule-256 fence a forget takes (`refusals.forget_fence`), the
Postgres authority's rows, under Postgres the wait for the namespace's content sends in
flight, and then every ClickHouse table of `DECISION_PURGE_TABLES`; then a residue check,
of the Postgres heads too, and only for the keys with nothing left are the lineage edges
written `deleted`. A key whose rows are still readable (a running mutation, a fence that
was busy, a delivery that landed during the deletes) keeps its edges and is answered
unconfirmed, for the caller's next call, as is the group while a content send of its
namespace may still land. No content refusal is recorded: a purged decision is not
refused.
"""

from __future__ import annotations

import logging
import time
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import datetime
from typing import Final, Literal

from server.core import ch_params, content_deliveries, lease_writes, pg, rmt_carry
from server.core.ch import write_limit_s
from server.memory.app import webhooks
from server.memory.domain.lineage import ERASURE_CAUSE, EXTRACTOR_AGENT, MemoryKey
from server.memory.domain.webhook_events import memory_change
from server.memory.store import decision_purge as store
from server.memory.store import (
    decision_reviews,
    decision_sources,
    memory_rows_by_identity_keys,
    pg_memory,
    refusals,
)
from server.memory.store.lifecycle import downgrade_consolidated_dependents
from server.memory.store.rows import IdentityKey

log = logging.getLogger(__name__)

# not a setting: one mutation running and one queued, per table (ClickHouse orders a
# table's mutations across all parts; a sum over tables would let one table queue six)
MUTATIONS_AHEAD_PER_TABLE: Final = 2
# not a setting: the share of the fence block's time left the wait for content sends may
# take; the rest is the ClickHouse deletes'
SENDS_SHARE: Final = 0.5


async def mutations_behind() -> bool:
    """True when a table of `MUTATION_TABLES` holds `MUTATIONS_AHEAD_PER_TABLE`
    unfinished mutations, any writer's: the caller defers its purges."""
    running = await store.unfinished_mutations()
    return any(n >= MUTATIONS_AHEAD_PER_TABLE for n in running.values())


def _groups(keys: Sequence[MemoryKey]) -> dict[str, list[str]]:
    """The keys by namespace; ValueError for a key of another identity."""
    out: dict[str, set[str]] = defaultdict(set)
    for ns, agent, user_id, session_id, key in keys:
        if (agent, user_id, session_id) != (EXTRACTOR_AGENT, "-", "-"):
            raise ValueError("purge_decisions takes the extractor's decisions only")
        out[ns].add(key)
    return {ns: sorted(ks) for ns, ks in sorted(out.items())}


def _widths(
    ids: Mapping[str, Collection[str]], records: Mapping[str, Collection[str]]
) -> Callable[[str], tuple[int, int, int]]:
    def widths(key: str) -> tuple[int, int, int]:
        return (
            ch_params.rendered_width(key),
            sum(ch_params.rendered_width(i) for i in ids.get(key, ())),
            sum(ch_params.rendered_width(r) for r in records.get(key, ())),
        )

    return widths


async def purge_decisions(
    org: str,
    keys: Sequence[MemoryKey],
    *,
    cause: str,
    pass_id: str,
    vectors: Literal["now", "window"],
    due_by: datetime | None = None,
) -> int:
    """Remove these extractor decisions with every version, under every `memory_id` the
    key ever held, and every derived copy. Another identity's key raises ValueError.
    Takes the rule-256 fence itself, per group, around its deletes only; a caller holds
    no fence (it would wait on itself). `vectors`: `window` joins the memory index's purge
    window, closed no later than `due_by`; `now` asks for the rebuild at the next audit.
    Idempotent. Answers the keys confirmed purged (edges written `deleted`); the caller
    calls again with the rest."""
    if vectors not in ("now", "window"):
        raise ValueError(f"vectors is 'now' or 'window', not {vectors!r}")
    confirmed = 0
    for namespace, names in _groups(keys).items():
        for start in range(0, len(names), store.GROUP_KEYS):
            group = names[start : start + store.GROUP_KEYS]
            confirmed += await _purge_group(
                org, namespace, group, cause=cause, pass_id=pass_id, vectors=vectors, due_by=due_by
            )
    return confirmed


async def _purge_group(
    org: str,
    namespace: str,
    group: list[str],
    *,
    cause: str,
    pass_id: str,
    vectors: Literal["now", "window"],
    due_by: datetime | None,
) -> int:
    identities = [(org, namespace, EXTRACTOR_AGENT, "-", "-", k) for k in group]
    # 1: every id each key ever held, read before any delete, on every call
    heads = await memory_rows_by_identity_keys(identities, sequential=True, include_tombstoned=True)
    ids = await store.incarnations(org, namespace, group)
    for ident, row in heads.items():
        ids.setdefault(ident[5], set()).add(str(row.memory_id))
    records = await store.record_ids(org, namespace, group)
    shared = await store.shared_keys(org, namespace, group)
    rows = [
        {
            "org": org,
            "namespace": namespace,
            "agent": EXTRACTOR_AGENT,
            "user_id": "-",
            "session_id": "-",
            "memory_key": k,
        }
        for k in group
    ]
    # The group's keys in parts whose keys, ids and record ids each fit one form field;
    # the deletes and the residue check bind one part at a time.
    parts = list(ch_params.chunks_multi(group, widths=_widths(ids, records)))
    fence = refusals.forget_fence(rows)
    sends: list[content_deliveries.InFlight] = []
    try:
        async with lease_writes.fenced_many(
            sorted(fence.names), gates=fence.gates, slots=fence.slots, wait_s=write_limit_s()
        ) as uncertain:
            if pg.enabled():  # 3: the authority first; nothing is sent to ClickHouse yet
                pairs = [(namespace, i) for k in group for i in ids.get(k, ())]
                await pg_memory.delete_pg_memory_keys(org, pairs, rows=rows)
                sends = await _content_sends_left(org, namespace)
            uncertain(True)
            await _delete(org, namespace, parts, ids, records, shared, vectors, due_by)
            uncertain(False)
    except lease_writes.FenceUnavailableError as e:
        log.warning(
            "decision purge fence unavailable",
            extra={"org": org, "namespace": namespace, "cause": lease_writes.cause_summary(e)},
        )
        return 0
    except refusals.RefusalLocked:
        log.info("decision purge: an erasure holds %s; the group waits for the next call", org)
        return 0
    live = [row for ident, row in heads.items() if row.tombstoned_at is None]
    for key in group:
        try:
            await downgrade_consolidated_dependents(org, namespace, key)
        except Exception as e:  # noqa: BLE001 — a summary's downgrade must not keep the purge back
            log.warning("decision purge: summaries of a purged key kept: %s", type(e).__name__)
    if live:
        await webhooks.announce(
            [("memory.tombstoned", memory_change(r, int(r.version))) for r in live]
        )
    if sends:
        # The next call deletes by key what such a send landed, then confirms.
        log.info(
            "decision purge: %d content sends of %s may still land; the group waits for "
            "the next call",
            len(sends),
            org,
        )
        return 0
    return await _confirm(org, namespace, parts, ids, identities, cause=cause, pass_id=pass_id)


async def _content_sends_left(org: str, namespace: str) -> list[content_deliveries.InFlight]:
    """Wait for the namespace's content sends in flight, up to `SENDS_SHARE` of the fence
    block's time left, and answer those still there. Read after the Postgres deletes
    committed: a send admitted under a purged key's head lock before them opened its row
    before that. A chunk send takes no head lock: one that opens later retires its own
    chunks once its read after the insert finds the key gone (`set_chunks`)."""
    end = rmt_carry.lease_writes_end()
    if end is None:
        raise RuntimeError("the purge waits for content sends inside its fence")
    now = time.monotonic()
    until = now + (end - rmt_carry.send_bound_s() - now) * SENDS_SHARE
    seen = await content_deliveries.in_scope(org, [namespace])
    return await content_deliveries.wait_gone(org, seen, until=until)


def _ids_of(part: Sequence[str], ids: Mapping[str, Collection[str]]) -> dict[str, Collection[str]]:
    return {k: ids[k] for k in part if k in ids}


async def _delete(
    org: str,
    namespace: str,
    parts: Sequence[list[str]],
    ids: Mapping[str, Collection[str]],
    records: Mapping[str, Collection[str]],
    shared: set[str],
    vectors: Literal["now", "window"],
    due_by: datetime | None,
) -> None:
    """Step 4 inside the fence, a part of the group at a time: every ClickHouse copy, the
    history and the heads last."""
    for part in parts:
        part_ids = _ids_of(part, ids)
        part_records = sorted({r for k in part for r in records.get(k, ())})
        await store.delete_embeddings(org, namespace, part, vectors=vectors, due_by=due_by)
        await store.delete_rows(org, namespace, part, part_ids, part_records)
        await store.delete_entity_rows(org, namespace, part_ids)
        unshared = [k for k in part if k not in shared]
        for pair in store.GRAPH_PAIRS:
            owned = await store.graph_owned_only(pair, org, namespace, unshared)
            await store.delete_graph(pair, org, namespace, owned)
        await store.delete_links(org, namespace, unshared)
        await store.delete_after_graph(org, namespace, part, part_ids)
        # A purged decision's review records go with it (they hold who confirmed it and
        # their reason and note), under every id the key ever held.
        await decision_reviews.delete_by_memory_ids(
            org, namespace, sorted(set().union(*part_ids.values()))
        )
        # The history names every id until its mutation finishes: sent once no entity
        # table holds a row of them, and none of its own runs.
        entity_rows = [
            await store.holds_rows(t, org, namespace, part, part_ids)
            for t in store.MUTATION_TABLES[1:]
        ]
        if not any(entity_rows):
            running = await store.unfinished_mutations(tables=("memory_versions",))
            if not running and await store.holds_rows("memory_versions", org, namespace, part, {}):
                await store.delete_versions(org, namespace, part)
        await store.delete_heads(org, namespace, part)


async def _confirm(
    org: str,
    namespace: str,
    parts: Sequence[list[str]],
    ids: Mapping[str, Collection[str]],
    identities: Sequence[IdentityKey],
    *,
    cause: str,
    pass_id: str,
) -> int:
    """The residue check, a part at a time as the deletes bound them, then the edges of
    the keys with nothing left written `deleted`: no edge reads `deleted` while a row of
    its key is readable. Under Postgres a head the authority still holds counts too.
    Answers the keys confirmed."""
    left: set[str] = set()
    for part in parts:
        left.update(await store.residue(org, namespace, part, _ids_of(part, ids)))
    if pg.enabled():
        heads = await pg_memory.heads_by_keys(identities, include_tombstoned=True)
        left.update(ident[5] for ident in heads)
    clean = [
        (namespace, EXTRACTOR_AGENT, "-", "-", k) for part in parts for k in part if k not in left
    ]
    if not clean:
        return 0
    edges = await decision_sources.edges_of_decisions(org, clean)
    erasure = cause == ERASURE_CAUSE
    todo = [e for es in edges.values() for e in es if erasure or e.state != "deleted"]
    written = await decision_sources.set_edge_state(
        todo, state="deleted", cause=cause, pass_id=pass_id
    )
    if written == len(todo):
        return len(clean)
    # An edge rewritten since its read keeps its key unconfirmed until the next call.
    again = await decision_sources.edges_of_decisions(org, clean)
    held = {k for k, es in again.items() if any(erasure or e.state != "deleted" for e in es)}
    return len([k for k in clean if k not in held])
