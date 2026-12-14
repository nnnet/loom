"""The memory side of namespace.rollback: the version-history reads the plan is made from,
and the writes that apply it (reinstated heads re-emitted through the version-row builder,
removed keys tombstoned, one stub embedding row per touched key for the embedding worker)."""

from __future__ import annotations

import contextlib
import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import server.memory.store as store
from server.core import pg
from server.core.datetimes import naive_utc_now
from server.core.error_summary import error_summary
from server.core.errors import BackendUnavailableError
from server.memory.app import graph_write_marks, suite_holds, webhooks
from server.memory.domain import rollback as svc
from server.memory.domain import suite_gate
from server.memory.domain.suite_gate import Held
from server.memory.domain.webhook_events import EventType
from server.memory.store import pg_memory
from server.memory.store.rows import stored_value_text

log = logging.getLogger(__name__)

_INSERT_BATCH = 500


async def wait_published(org: str, namespace: str, *, documents: bool) -> None:
    """Under Postgres, until ClickHouse holds every memory row the namespace committed,
    and with `documents` every search document too (503 PROJECTION_BEHIND past the
    wait): a write answers at its commit, the plan reads ClickHouse's history, and a
    reinstated stub takes its resolver mark from the vector row it replaces
    (`store.conflict_marks`)."""
    from server.memory.app.search import pg_validation

    owed = pg_memory.SEARCHED if documents else pg_memory.MEMORY_ROW
    await pg_validation.admit(org, [namespace], owed=owed, stamps=False)


async def earliest_version(
    org: str, namespace: str, *, retention_days: int | None, now: datetime, ch: Any
) -> int:
    """Oldest version stamp the history retains for the namespace; 0 when none.
    `retention_days` and `now` are those of `change_rows`: a version past the window is
    not read."""
    with _history_reads():
        return await store.earliest_version_in_namespace(
            org, namespace, retention_days=retention_days, now_s=int(now.timestamp()), ch=ch
        )


def _history_reads() -> contextlib.AbstractContextManager[None]:
    """Under Postgres, from a replica that has what was just published."""
    from server.core.ch import sequential_reads

    return sequential_reads() if pg.enabled() else contextlib.nullcontext()


async def change_rows(
    org: str,
    namespace: str,
    version_at: int,
    *,
    memory_keys: list[str] | None,
    limit: int,
    retention_days: int | None,
    now: datetime,
    ch: Any,
) -> list[dict[str, Any]]:
    """Keys whose head differs from their head as of `version_at` (up to `limit + 1`).
    `retention_days` is the window in force (`app.past_time.window_days`) and `now` the
    instant the handler tested `as_of` against it: a version past the window at `now` is
    not read, and a live key whose history it removed is not one of the keys, since the
    plan would read it as written after `version_at` and remove it."""
    with _history_reads():
        return await store.rollback_change_rows(
            org,
            namespace,
            version_at,
            memory_keys=memory_keys,
            limit=limit,
            retention_days=retention_days,
            now_s=int(now.timestamp()),
            ch=ch,
        )


async def held_by_suite(org: str, namespace: str, plan: svc.RollbackPlan, *, ch: Any) -> list[Held]:
    """The keys of `plan` a required regression suite holds, in plan order: each
    reinstated version that would serve text its key does not serve now, with no
    satisfied results for that text at the suite's current revision. Read before the
    first write, so a rollback with a held key writes nothing. A plan that reinstates
    nothing reads no suite; a namespace with no required suite costs the one cover read.
    Only the historical rows and heads of the covered keys are read, a slice at a time.
    Suites that cannot be read raise 503: a plan that cannot say what is held is not
    answered."""
    if not plan.reinstate:
        return []
    try:
        cover = await suite_holds.required_cover(org, namespace, ch=ch)
    except Exception as e:  # noqa: BLE001 — an unread suite must refuse the plan, not pass it
        log.warning("required-suite read failed for %s/%s: %s", org, namespace, error_summary(e))
        raise BackendUnavailableError(suite_gate.SUITES_UNREAD) from None
    if not cover:
        return []
    covered = [a for a in plan.reinstate if cover.covers(a.memory_key)]
    # The apply stamps its own time; the stamp is no part of the content the suites judge.
    stamp = naive_utc_now()
    held: list[Held] = []
    for start in range(0, len(covered), _INSERT_BATCH):
        part = covered[start : start + _INSERT_BATCH]
        # The version read answers in its own order; the answer keeps the plan's.
        place = {(a.agent, a.user_id, a.session_id, a.memory_key): i for i, a in enumerate(part)}
        reinstated = sorted(
            (
                (h, head)
                for h, head in await _reinstated(org, namespace, part, ch=ch)
                if head is not None  # erased since the plan: the apply leaves it too
            ),
            key=lambda pair: place[
                (pair[0].agent, pair[0].user_id, pair[0].session_id, pair[0].memory_key)
            ],
        )
        held += await suite_holds.held_now(
            [_reinstate_row(h, head, stamp) for h, head in reinstated],
            {store.identity_key(head): head for _, head in reinstated},
            ch=ch,
        )
    return held


def _reinstate_row(
    historical: store.MemoryRow, head: store.MemoryRow, updated_at: datetime
) -> dict[str, Any]:
    """The row that makes `historical` its key's head again, above the key's `head`
    now, a delete included: one whose writer's clock runs ahead does not outrank the
    reinstated version. The suite check and the apply pass both build it here, so the
    check hashes what the apply writes."""
    return store.build_memory_version_row(
        historical,
        version=store.version_over(head),
        updated_at=updated_at,
        # A tombstone as it was at T, a sweep's or a delete_version's marker too
        # (the builder drops them from every other version).
        **(
            {"expire_reason": historical.expire_reason, "source_trace": historical.source_trace}
            if historical.tombstoned_at
            else {}
        ),
    )


async def apply_rollback(
    org: str,
    namespace: str,
    plan: svc.RollbackPlan,
    *,
    applied_at: datetime,
    ch: Any,
    applied: Applied,
) -> None:
    """Re-insert reinstated heads and tombstone removed ones, a batch at a time over the
    heads read just before it (`_write`), with a stub embedding row per touched key for the
    worker to drain. A row that is not embedded ('high', or a non-searchable type) gets no
    stub: its excerpt would carry the value into search. Counts in `applied` what landed,
    batch by batch: a key erased since the plan is not reinstated, and one deleted since
    is not removed again."""
    from server.embedding import get_embedder
    from server.memory.app import blacklist_guard
    from server.memory.domain.excerpt import build_excerpt
    from server.memory.domain.memory_types import is_embedded
    from server.memory.domain.trust import attests

    # Check every slice before any write, retaining only one slice's full rows. The
    # apply pass reads current heads afresh and holds this single captured policy.
    policy = await blacklist_guard.capture_policy(org) if plan.reinstate else {}
    for start in range(0, len(plan.reinstate), _INSERT_BATCH):
        values = (
            {"org": org, "namespace": namespace, "value": stored_value_text(historical)}
            for historical, head in await _reinstated(
                org, namespace, plan.reinstate[start : start + _INSERT_BATCH], ch=ch
            )
            if head is not None and historical.tombstoned_at is None
        )
        await blacklist_guard.enforce_rows(values, policy=policy)
    embedder = get_embedder()
    # Empty: the insert gives it the width its coded column takes.
    stub_vector: list[float] = []

    def _stub(
        row: store.MemoryRow,
        *,
        version: int,
        tombstoned_at: datetime | None,
        conflict_checked_at: datetime | None = None,
    ) -> dict[str, Any]:
        serialized = row.value if isinstance(row.value, str) else json.dumps(row.value, default=str)
        return store.build_embedding_row(
            org=row.org,
            namespace=row.namespace,
            agent=row.agent,
            user_id=row.user_id,
            session_id=row.session_id,
            run_id=row.run_id,
            memory_key=row.memory_key,
            memory_type=row.memory_type,
            scope="private",
            content_excerpt=build_excerpt(serialized, memory_key=row.memory_key),
            content_sha256=row.content_sha256,
            embedding_model=embedder.model_name,
            embedding_dim=0,
            embedding=stub_vector,
            tombstoned_at=tombstoned_at,
            created_at=applied_at,
            # The new memory row's version, so a concurrent high write's fence outranks it.
            version=version,
            tags=list(row.tags),
            entities=list(row.entities),
            status=row.status,
            confidence=row.confidence,
            temporal_anchor=row.temporal_anchor,
            temporal_confidence=row.temporal_confidence,
            valid_at=row.valid_at,
            valid_to=row.valid_to,
            invalid_at=row.invalid_at,
            reinforcement_count=row.reinforcement_count,
            last_reinforced_at=row.last_reinforced_at,
            mentioned_at=row.mentioned_at,
            source_resource_id=row.source_resource_id,
            source_class=row.source_class,
            expires_at=row.expires_at,
            files=list(row.files),
            concepts=list(row.concepts),
            # The reinstated version's attestation, if it still binds its content.
            verified=int(attests(row.verified_by, row.verified_sha256, row.content_sha256)),
            conflict_checked_at=conflict_checked_at,
        )

    # --- reinstate: the historical row becomes the head again ---------------
    for i in range(0, len(plan.reinstate), _INSERT_BATCH):
        batch: list[_Planned] = []
        reinstated = await _reinstated(org, namespace, plan.reinstate[i : i + _INSERT_BATCH], ch=ch)
        # The stub replaces its key's live vector row, and the fill keeps the stub's
        # resolver mark: a reinstated text that row holds keeps the row's mark, owed or
        # judged. Another text's mark does not apply to it.
        marks = await store.conflict_marks(
            [
                store.identity_key(h)
                for h, head in reinstated
                if head is not None and not h.tombstoned_at
            ],
            model=embedder.model_name,
            ch=ch,
        )
        for h, head in reinstated:
            if head is None:
                continue  # erased since the plan: a rollback never brings it back
            row = _reinstate_row(h, head, applied_at)
            new_version = int(row["version"])
            # A version the authority holds redacted serves no search document.
            embedded = is_embedded(h.memory_type, h.sensitivity) and h.redacted_at is None
            held, mark = marks.get(store.identity_key(h), ("", None))
            stub = (
                _stub(
                    h,
                    version=new_version,
                    tombstoned_at=h.tombstoned_at,
                    conflict_checked_at=mark if held == h.content_sha256 else None,
                )
                if embedded
                else None
            )
            source = None if h.redacted_at else (str(h.memory_id), h.version)
            batch.append(_Planned(row, head, _reinstate_event(h, head), stub, source))
        await _write(batch, ch=ch, landed=applied.add_reinstated, policy=policy)

    # --- remove: keys born after as_of are tombstoned ----------------------
    for i in range(0, len(plan.remove), _INSERT_BATCH):
        # Their live heads now, read current as the reinstated ones are; one gone is left.
        part = plan.remove[i : i + _INSERT_BATCH]
        heads = await store.memory_rows_by_identity_keys(
            [(org, namespace, a.agent, a.user_id, a.session_id, a.memory_key) for a in part],
            ch=ch,
            sequential=True,
        )
        batch = []
        for head in heads.values():
            new_version = store.version_over(head)
            row = store.build_memory_version_row(
                head, version=new_version, tombstoned_at=applied_at, updated_at=applied_at
            )
            embedded = is_embedded(head.memory_type, head.sensitivity)
            stub = _stub(head, version=new_version, tombstoned_at=applied_at) if embedded else None
            batch.append(_Planned(row, head, "memory.tombstoned", stub))
        await _write(batch, ch=ch, landed=applied.add_removed)

    log.info(
        "namespace.rollback applied org=%s ns=%s reinstate=%d remove=%d",
        org,
        namespace,
        applied.reinstated,
        applied.removed,
    )


@dataclass
class Applied:
    """The keys a rollback reinstated and removed so far."""

    reinstated: int = 0
    removed: int = 0

    def add_reinstated(self, n: int) -> None:
        self.reinstated += n

    def add_removed(self, n: int) -> None:
        self.removed += n


@dataclass(frozen=True, slots=True)
class _Planned:
    """One key's rollback write: the row, the head it is written over, its webhook event
    and its search stub (None for a row that is not embedded, or is held redacted)."""

    row: dict[str, Any]
    head: store.MemoryRow
    event: EventType
    stub: dict[str, Any] | None
    # The revision reinstated, (memory_id, version), when it held its text as read: a
    # redaction of it since refuses the commit.
    source: tuple[str, int] | None = None


async def _write(
    batch: list[_Planned],
    *,
    ch: Any,
    landed: Callable[[int], None],
    policy: Mapping[tuple[str, str], int] | None = None,
) -> None:
    """Commit the batch over its heads; `landed` counts and announces it, `_follow_ups`
    retires and fences (ClickHouse) and inserts its stubs; under Postgres the publish
    retires the vectors and sends the live keys' stubs, and `fenced_once_committed`
    fences the batch's 'high' rows."""
    from server.memory.app.high_fence import fence_high, fenced_once_committed

    unembedded = [p.row for p in batch if p.stub is None]
    # Each key's live stub, or None: a reinstated live row owes its document until it lands.
    live = [
        p.stub if p.stub is not None and p.stub["tombstoned_at"] is None else None for p in batch
    ]
    stubs = [p.stub for p in batch if p.stub is not None]
    documents: list[dict[str, Any]] = []
    if pg.enabled():
        # A live key's stub goes after its row, in the send that settles the document the
        # row owes: inserted before, the embedding worker would judge it by ClickHouse's
        # old head. A tombstone's owes none, and goes in with the follow-ups.
        documents = [s for s in live if s is not None]
        stubs = [s for s in stubs if s["tombstoned_at"] is not None]
    fence = [
        (store.identity_key(r), int(r["version"])) for r in unembedded if r["sensitivity"] == "high"
    ]

    async def _announce() -> None:
        landed(len(batch))
        await webhooks.announce([(p.event, p.row) for p in batch])

    async def _follow_ups() -> None:
        # The retirements and fences first: a failed stub insert leaves no 'high' key served.
        if not pg.enabled():
            retire = [(store.identity_key(r), int(r["version"])) for r in unembedded]
            try:
                await store.retire_vectors_for_keys(retire, ch=ch)
            finally:  # at the same version, the later insert wins the tie
                await fence_high(fence, ch=ch)
        if stubs:
            await store.insert_embedding_rows(stubs, ch=ch)

    async with fenced_once_committed(lambda: fence, op="namespace.rollback", ch=ch) as answer:
        await store.insert_versions_over_heads(
            [p.row for p in batch],
            [p.head for p in batch],
            ch=ch,
            then=_follow_ups,
            landed=_announce,
            documented=[s is not None for s in live],
            documents=documents,
            sources=[p.source for p in batch if p.source is not None],
            policy=policy,
            on_commit=answer.mark_committed,
        )
        # Each row holds the pairs of the value it went back to.
        graph_write_marks.note_rows(p.row for p in batch)


async def _reinstated(
    org: str, namespace: str, actions: list[svc.RollbackAction], *, ch: Any
) -> list[tuple[store.MemoryRow, store.MemoryRow | None]]:
    """The historical rows `actions` reinstate, each with its key's head now, a delete
    included."""
    wanted = {(a.agent, a.user_id, a.session_id, a.memory_key, a.version_to) for a in actions}
    pairs = [(a.memory_key, a.version_to) for a in actions]
    historical = [
        h
        for h in await store.fetch_version_rows(org, namespace, pairs, ch=ch)
        if (h.agent, h.user_id, h.session_id, h.memory_key, h.version) in wanted
    ]
    if pg.enabled():
        # As the authority holds them: a redaction scrubs Postgres before ClickHouse's
        # copies, and an erasure removes them.
        held = await pg_memory.revisions_at(org, namespace, historical)
        historical = [
            held[k]
            for h in historical
            if (k := (str(h.memory_id), h.version)) in held
            and store.identity_key(held[k]) == store.identity_key(h)
        ]
    heads = await store.memory_rows_by_identity_keys(
        [store.identity_key(h) for h in historical],
        ch=ch,
        sequential=True,
        include_tombstoned=True,
    )
    return [(h, heads.get(store.identity_key(h))) for h in historical]


def _reinstate_event(historical: store.MemoryRow, head: store.MemoryRow) -> EventType:
    """What reinstating `historical` over the key's `head` is to a webhook: back to a
    tombstone, a revival of a key deleted now, or a revision."""
    if historical.tombstoned_at:
        return "memory.tombstoned"
    return "memory.restored" if head.tombstoned_at else "memory.revised"
