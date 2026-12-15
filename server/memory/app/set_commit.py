"""The commit half of memory.set: embed the row, take the conflict verdict,
then merge, answer a dry run, or insert (plain or with its embedding row),
and run what follows a write. `_SetWrite` carries one call's state through
the phases; `_handle_memory_set` in server/memory/app/write.py orders them."""

from __future__ import annotations

import asyncio
import json
import logging
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any

from fastapi import HTTPException

from server.core import pg, pg_lease
from server.core.datetimes import to_naive_utc
from server.core.error_summary import error_summary
from server.core.errors import BackendUnavailableError
from server.core.hashing import served_content_sha256
from server.embedding import get_embedder
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import (
    WHOLE_NAMESPACE,
    row_in_read_scope,
)
from server.memory.api.models_common import (
    SET_PEERS_MAX,
    MemorySetPeer,
    set_next_hint,
    set_peer_excerpt,
)
from server.memory.api.models_crud import (
    MemorySetInput,
    MemorySetOutput,
)
from server.memory.app import after_write, pg_admission, restates, webhooks
from server.memory.app.auto_resolution import Follow, follow_beside_response
from server.memory.app.drops import record_drop
from server.memory.app.edge_links import drop_undeclared_edges_beside, owes_undeclared_drop
from server.memory.app.high_fence import fence_high, fenced_once_committed
from server.memory.app.set_entities import declared_entities
from server.memory.app.triple_projections import project_stated_relations
from server.memory.app.write_fence import lift_after_insert, lift_before_insert
from server.memory.domain import fact_scope, memory_stage
from server.memory.domain.conflicts import conflict_date
from server.memory.domain.embed_text import embedding_texts
from server.memory.domain.memory_types import is_definition
from server.memory.domain.webhook_events import EventType
from server.memory.store import pg_publish
from server.memory.store.inserts import insert_memory_versions
from server.memory.store.lifecycle import finish_followups
from server.memory.store.pg_memory import (
    AUDIT_ROW,
    MEMORY_ROW,
    SEARCH_DOC,
    Admission,
    AdmissionMoved,
    PeerErased,
    write_recheck,
)
from server.memory.store.rows import MemoryRow, identity_key
from server.observability import degradations

log = logging.getLogger(__name__)


def _write_scope(input: MemorySetInput) -> tuple[str, ...]:
    """The scope key of the row `input` writes: its peers are rows of that key."""
    return fact_scope.scope_key(input.tags or (), input.session_id)


def count_attribute_tags(tags: list[str]) -> None:
    """Record one attribute-tag tick per `attribute:<class>` label a write added."""
    try:
        from server.observability.metrics import record_attribute_tagged

        for tag in tags:
            record_attribute_tagged(attribute=tag.split(":", 1)[1])
    except Exception:  # noqa: BLE001 — metrics never fail a write
        pass


def count_write(outcome: str) -> None:
    """Record one `loom.memory.writes` tick for a terminal write outcome.

    `memory.set` has four terminal shapes and they are not interchangeable:
    a `merged` write means the caller restated something Loom already knew
    (no row inserted), a `duplicate` means it inserted a near-copy the
    conflict checker could not canonicalize, and `rejected` means a pinned
    row blocked it. Counting only requests — which is all `loom.requests`
    does — makes all four look like the same successful POST, so a namespace
    that has stopped learning anything new is indistinguishable from one
    that is ingesting steadily.

    Outcome is a bounded enum:

      served    created / updated / merged / duplicate / conflicted
      refused   rejected / blacklisted / too_large / precondition_failed
      failed    error            (infrastructure; see handle_memory_set)
      bulk-only unchanged        (byte-identical restatement)

    Keep this list in step with `_WRITE_OUTCOME_BY_ERROR_CODE`, the instrument
    description in `observability/metrics`, and the table in
    `deploy/hyperdx_dashboards.md` — a reader building a dashboard filter from
    a stale list silently drops whole series. See the cardinality rule in
    `observability/metrics`. Never raises.
    """
    try:
        from server.observability import metrics as _metrics

        _metrics.record_memory_write(outcome=outcome)
    except Exception:  # noqa: BLE001  — telemetry must never fail a write
        pass


def _peer_in_read_scope(peer: Any) -> bool:
    """Whether the writer may see `peer`: a conflict verdict never names a row
    outside the caller's read scope, and a scope the request cannot resolve
    shows none."""
    from server.core.errors import AuthInsufficientError, IdentityIncompleteError

    try:
        scope = request_scope()
    except (AuthInsufficientError, IdentityIncompleteError):
        return False
    return row_in_read_scope(scope, getattr(peer, "user_id", ""), getattr(peer, "session_id", ""))


def peer_id_in_read_scope(conflict_result: Any, memory_id: str) -> str:
    """`memory_id` when the verdict peer it names is inside the read scope,
    else "". An id that names no peer is shown only to an unbounded read."""
    peer = next(
        (
            p
            for p in [
                *list(getattr(conflict_result, "refined_peers", None) or []),
                *list(getattr(conflict_result, "peers", None) or []),
            ]
            if str(getattr(p, "memory_id", "") or "") == memory_id
        ),
        None,
    )
    return memory_id if memory_id and _peer_in_read_scope(peer) else ""


def set_peers(conflict_result: Any) -> list[Any]:
    """The rows a verdict was reached against, as the wire shape memory.set
    returns: closest first, at most SET_PEERS_MAX, the value
    clipped to an excerpt, only those inside the read scope. `refines` lists
    the refined peers ahead of the rest. Never raises on an odd peer."""
    seen: set[str] = set()
    ordered: list[Any] = []
    for p in [
        *list(getattr(conflict_result, "refined_peers", None) or []),
        *list(getattr(conflict_result, "peers", None) or []),
    ]:
        mid = str(getattr(p, "memory_id", "") or "")
        if mid in seen or not _peer_in_read_scope(p):
            continue
        seen.add(mid)
        ordered.append(p)
    ordered.sort(key=lambda p: -float(getattr(p, "similarity", 0.0) or 0.0))
    out: list[Any] = []
    for p in ordered[:SET_PEERS_MAX]:
        try:
            out.append(
                MemorySetPeer(
                    memory_id=str(getattr(p, "memory_id", "") or ""),
                    memory_key=str(getattr(p, "memory_key", "") or ""),
                    excerpt=set_peer_excerpt(str(getattr(p, "value", "") or "")),
                    valid_at=getattr(p, "valid_at", None),
                    similarity=round(float(getattr(p, "similarity", 0.0) or 0.0), 4),
                )
            )
        except Exception as exc:  # noqa: BLE001 — a malformed peer must not fail the write
            degradations.partial("memory.set", "peers_dropped", exc)
            continue
    return out


def set_next(
    verdict: str,
    peers: list[Any],
    *,
    repeated_merge: bool = False,
    relations_unlinked: bool = False,
) -> str:
    return set_next_hint(
        verdict, peers, repeated_merge=repeated_merge, relations_unlinked=relations_unlinked
    )


async def _project_set_entities_fail_open(
    input: MemorySetInput,
    *,
    memory_id: str,
    wait_visible: bool = False,
    ents: list[str] | None = None,
    content_sha256: str,
    high: bool = False,
    answered_at_commit: bool = False,
) -> None:
    """Deterministic LLM-free entity-graph projection for a committed
    `memory.set`. A point write carries no `entities` column, so without
    this it stays invisible to the graph until a bulk path or the
    entity_extractor worker re-extracts it. Fail-open: any error logs a
    warning and the write still succeeds. `wait_visible` (the projection
    beside the response) returns only once its edges are readable. `ents`: the
    entities the caller already extracted. `content_sha256`: the value projected, so
    a projection landing after a revision of the row leaves no edge.
    `answered_at_commit`: the write answered before its publication, so its edges go in
    once the lanes publish it or its lease ends (`pg_publish.own_write_published`), since
    every edge close judges a pair by the rows in `loom.memory`.
    """
    try:
        from server.memory.app.edge_links import project_memory_set_entities

        if answered_at_commit:
            await pg_publish.own_write_published()
        await project_memory_set_entities(
            input,
            memory_key=input.memory_key,
            value=input.value,
            wait_visible=wait_visible,
            memory_id=memory_id,
            ents=ents,
            content_sha256=content_sha256,
            high=high,
        )
    except Exception as e:  # noqa: BLE001 — a projection; the write stands
        log.warning("memory.set entity projection failed (non-fatal): %s", e)


def _set_write_outcome(duplicate_of_id: str, verdict: str, had_existing_row: bool) -> str:
    """The write-outcome label of a memory.set that inserted a row. `duplicate`
    takes precedence over `conflict` because only one of the two verdicts can
    be set on a given result."""
    if duplicate_of_id:
        return "duplicate"
    if verdict == "conflict":
        return "conflicted"
    return "updated" if had_existing_row else "created"


@dataclass(slots=True)
class _SetWrite:
    """One memory.set's request-scoped state, filled by its phases in order.

    Only values that flow between two or more phases live here; everything
    else stays local to the phase that computes it. `input` is rebound (via
    `model_copy`) by the phases that add tags, so later phases read it here.
    """

    input: MemorySetInput
    version: int
    retyped_from: str
    existing: Any
    expires_at: datetime | None
    serialized_value: str = ""
    new_sha: str = ""
    reinforcement_count: int = 1
    last_reinforced_at: datetime | None = None
    mentioned_at: datetime | None = None
    effective_sensitivity: str = ""
    on_expire: str = ""
    memory_id: str = ""
    had_existing_row: bool = False
    restated: bool = False
    # The key's head as read, under Postgres a deleted head too: what the commit holds
    # the write to (`commit_set_rows`).
    head: Any = None
    writer_actor: str = ""
    source_class: str = ""
    memory_row: dict[str, Any] = field(default_factory=dict)
    embedder: Any = None
    excerpt: str = ""
    embedding: list[float] = field(default_factory=list)
    key_embedding: list[float] = field(default_factory=list)
    key_text: str = ""
    # The replaced value's vector, from this write's embed request ([] when it replaced no
    # searchable value): the restate probe's (`restates`).
    retired_embedding: list[float] = field(default_factory=list)
    # The (loser, winner) pairs this write retired, followed once its relations are in.
    follows: list[Follow] = field(default_factory=list)
    # Under the Postgres authority: the scope generations the verdict was reached at,
    # the peer rows it was reached against (None: fetch them) and how far they reach.
    generations: dict[tuple[str, str], int] = field(default_factory=dict)
    # ... and the policy generations captured before the write's guards ran: a blacklist
    # or access change after its check sends it back to the check, whatever round it is in.
    policy: dict[tuple[str, str], int] = field(default_factory=dict)
    peer_rows: list[dict[str, Any]] | None = None
    # time.monotonic() past which its verdict rounds stop (LOOM_PG_ADMISSION_DEADLINE_MS
    # from the first): a commit's wait to measure its gap on ClickHouse ends there too.
    admission_deadline: float | None = None
    # A committed write's publication or receipt failure, raised after its follow-ups.
    pending: pg_lease.PublicationPending | BackendUnavailableError | None = None
    max_distance: float = 0.0
    # The primary row was acknowledged, before cancellable follow-ups.
    inserted: bool = False


async def settled[T](w: _SetWrite, step: Awaitable[T]) -> T:
    """`step`'s result, or the committed write's pending error once it ran: a write whose
    publication is pending answers so, and a follow-up that fails after such a commit
    does not hide that it committed."""
    try:
        out = await step
    except VerdictStale:
        raise
    except Exception as e:
        if w.pending is not None:
            raise w.pending from e
        raise
    return out


async def finished[T](w: _SetWrite, step: Awaitable[T]) -> T:
    """`settled`, then the committed write's deferred error when one is pending."""
    out = await settled(w, step)
    if w.pending is not None:
        raise w.pending
    return out


class VerdictStale(Exception):
    """Commits landed in this write's scope while it was checked: its verdict is
    reached again, against the peer rows those commits left (`w.peer_rows`)."""


async def commit_set_rows(
    w: _SetWrite,
    rows: list[dict[str, Any]],
    targets: int,
    *,
    semantic: bool = False,
    documents: list[dict[str, Any]] | None = None,
) -> Any:
    """Commit a memory.set's rows, with their search `documents`, to the Postgres
    authority, rechecking its head and, for a `semantic` write, the generations its
    verdict was reached at. When they
    moved, the commits in between are added to the verdict's peer rows and
    VerdictStale sends the write back to its verdict. What the head recheck holds the
    write to: `pg_memory.write_recheck`."""
    held = write_recheck(
        w.head, rows[0], compare=bool(w.input.if_match_sha256), restates=w.restated
    )
    admission = Admission(
        generations=dict(w.generations),
        # One key: the memory.set's own.
        recheck=lambda _key, head: held(head),
    )
    if semantic and w.peer_rows is not None:
        admission.gap_check = pg_admission.set_gap_check(
            memory_type=w.input.memory_type,
            memory_key=w.input.memory_key,
            embedding=w.embedding,
            reach=w.max_distance,
            peer_ids={str(p.get("memory_id")) for p in w.peer_rows},
            user_id=w.input.user_id,
            write_scope=_write_scope(w.input),
        )
    try:
        return await pg_publish.commit(
            rows,
            targets=targets,
            admission=admission,
            idempotent=True,
            documents=documents or (),
        )
    except AdmissionMoved as moved:
        pg_admission.restart_on_policy(moved.generations)
        absorbed = None
        if semantic and w.peer_rows is not None and not isinstance(moved, PeerErased):
            assert w.admission_deadline is not None  # set where its verdict rounds start
            absorbed = await pg_admission.absorb(
                captured=admission.generations,
                moved=moved.generations,
                org=w.input.org,
                namespace=w.input.namespace,
                memory_type=w.input.memory_type,
                memory_key=w.input.memory_key,
                embedding=w.embedding,
                max_distance=w.max_distance,
                peers=w.peer_rows,
                user_id=w.input.user_id,
                write_scope=_write_scope(w.input),
                deadline=w.admission_deadline,
            )
        if absorbed is None:
            w.generations, w.peer_rows = {}, None
        else:
            w.generations, w.peer_rows = absorbed
        raise VerdictStale() from moved


def _read(w: _SetWrite) -> dict[str, MemoryRow]:
    """The live row the write read, by its key: a copy of it that committed while the
    write was in flight does not keep the write under it (`write_fence`)."""
    return {} if w.existing is None else {w.input.memory_key: w.existing}


async def _lift_before_insert(w: _SetWrite, ch: Any) -> None:
    """Move the row's version just above a delete of the key, or a copy of the row it
    replaces, that committed while it was in flight (`write_fence`); the embedding row is
    built from it afterwards. A write with `if_match_sha256` checked the row the delete
    removed, so it is refused."""
    await lift_before_insert(
        w.input.org,
        w.input.namespace,
        [w.memory_row],
        [],
        conditional=bool(w.input.if_match_sha256),
        read=_read(w),
        ch=ch,
    )
    w.version = int(w.memory_row["version"])


async def _lift_after_insert(
    w: _SetWrite, ch: Any, embedding_rows: list[dict[str, Any]] | None = None
) -> int:
    """The row's version once it is in: written again above a memory.delete_version
    tombstone, or a copy of the row it replaces, that landed after the fence read
    (`write_fence`). A conditional write holds the key lock, which a delete takes too, but
    a copy does not."""
    await lift_after_insert(
        w.input.org,
        w.input.namespace,
        [w.memory_row],
        embedding_rows or [],
        read=_read(w),
        ch=ch,
    )
    w.version = int(w.memory_row["version"])
    return w.version


def _whole_seconds(dt: datetime | None) -> datetime | None:
    """`dt` as the DateTime column stores it: naive UTC, whole seconds."""
    dt = to_naive_utc(dt)
    return dt.replace(microsecond=0) if dt else None


def _only_reinforces(w: _SetWrite) -> bool:
    """A restatement of the live row with every column below unchanged, each compared at its
    stored precision (Float32 confidence, whole-second DateTime); a restated rejected,
    superseded or conflicted row is served again, so it is a change."""
    if not w.restated:
        return False
    row, existing = w.memory_row, w.existing
    return (
        str(row.get("status") or "active") == str(existing.status or "active")
        and row.get("memory_type") == existing.memory_type
        and sorted(row.get("tags") or []) == sorted(existing.tags or [])
        and _whole_seconds(row.get("expires_at")) == _whole_seconds(existing.expires_at)
        and math.isclose(float(row.get("confidence") or 0.0), existing.confidence, rel_tol=1e-6)
        and _whole_seconds(row.get("valid_at")) == _whole_seconds(existing.valid_at)
        and _whole_seconds(row.get("valid_to")) == _whole_seconds(existing.valid_to)
        and str(row.get("sensitivity") or "") == str(existing.sensitivity or "")
        and sorted(row.get("files") or []) == sorted(existing.files or [])
        and str(row.get("source_resource_id") or "") == str(existing.source_resource_id or "")
        and str(row.get("source_class") or "") == str(existing.source_class or "")
    )


async def _announce_set(w: _SetWrite) -> None:
    """Announce the inserted row: `memory.written` for a new key, `memory.revised` for
    any change to a live key, nothing for a pure reinforcement or a proposal. Called
    once the row is in, whatever fails after it."""
    if _only_reinforces(w) or w.memory_row.get("status") == "proposed":
        return
    event: EventType = "memory.revised" if w.had_existing_row else "memory.written"
    await webhooks.announce([(event, w.memory_row)])


def _answers_at_commit(w: _SetWrite) -> bool:
    """Under Postgres, whether the write answers once it commits, before its publication: a
    write that states no relations and is not 'high', a revision included, whose graph work
    runs beside the answer and waits for that publication (`pg_publish.own_write_published`,
    `_revision_graph_beside`). A write with relations and a 'high' row wait for theirs, so
    what follows them reads their row in ClickHouse; past their lease they answer
    PUBLICATION_PENDING."""
    return pg.enabled() and not w.input.relations and w.memory_row.get("sensitivity") != "high"


def _graph_beside_answer(w: _SetWrite) -> bool:
    """A revision that answers at its commit: its graph work waits for its publication
    beside the answer (`_revision_graph_beside`), not in the request."""
    return w.had_existing_row and _answers_at_commit(w)


async def _revision_graph_beside(w: _SetWrite, rest: Callable[[], Awaitable[None]]) -> None:
    """A revision that answered at its commit: its entity projection, then `rest` (the close
    of the facts its value dropped, then the follow), in a task beside the answer, since
    every edge close judges a pair by the rows in `loom.memory`. One that moves the graph
    starts once its publication lands or its lease ends and is recorded in flight for every
    process before the write answers, so a walk waits for it as for a first write's
    projection. One that only reinforces its row moves none: no walk waits, and each step
    waits for the publication only where it reads `loom.memory`."""
    from server.memory.app import graph_write_marks

    input = w.input
    moves = not _only_reinforces(w)

    async def graph() -> None:
        if moves:
            await pg_publish.own_write_published()
        await asyncio.gather(
            *_entity_projection_tail(
                input,
                memory_id=w.memory_id,
                content_sha256=w.new_sha,
                revised=True,
                answered_at_commit=True,
            )
        )
        await rest()

    org, namespace = input.org, input.namespace
    task = after_write.schedule(graph(), name="loom-set-revision-graph", scope=(org, namespace))
    if moves:
        await graph_write_marks.track(org, namespace, task)


async def _audit_set_receipt(
    input: MemorySetInput,
    *,
    ch: Any,
    memory_id: str,
    content_sha256: str,
    source_class: str,
    verdict: str,
    actor: str,
) -> None:
    """A committed point write's hash-only receipt, never its value."""
    from server.observability import audit as _audit_mod

    # Native commits already own a durable revision receipt and its delivery debt.
    native = pg.enabled()
    emit = _audit_mod.emit if native else _audit_mod.emit_strict
    destination = {} if native else {"ch": ch}
    try:
        await emit(
            event_type="memory.set",
            org=input.org,
            namespace=input.namespace,
            actor=actor,
            subject={
                "memory_key": input.memory_key,
                "memory_id": memory_id,
                "content_sha256": content_sha256,
                "source_class": source_class,
                "verdict": verdict,
                "pinned": bool(input.pinned),
            },
            **destination,
        )
    except Exception as e:  # Report the receipt failure without implying a rollback.
        log.error("memory.set: audit receipt was not acknowledged: %s", error_summary(e))
        raise BackendUnavailableError(
            "memory was written but its audit receipt was not acknowledged; "
            "read the current memory before retrying",
            operation="memory.set.audit",
            outcome_unknown=True,
        ) from e


async def _land_plain_row(w: _SetWrite, ch: Any, *, high: bool) -> int:
    """Write the plain row and announce it, and fence a 'high' one whenever it may be in:
    under Postgres committed for the publication lanes, on ClickHouse inserted and lifted
    above a delete that landed meanwhile. Returns the version it landed at."""
    from server.observability.otel import traced

    memory_row = w.memory_row

    def _fence() -> list[tuple[Any, int]]:
        return [(identity_key(memory_row), int(memory_row["version"]))] if high else []

    if pg.enabled():
        # No verdict to keep: only its head and the policy it was guarded under, so
        # nothing waits on search. The publish retires a head's vectors (`OLD_VECTORS`).
        w.generations = dict(w.policy)
        async with fenced_once_committed(_fence, op="memory.set", ch=ch) as answer:
            with traced("pg.commit.memory"):
                committed = await commit_set_rows(w, [memory_row], MEMORY_ROW | AUDIT_ROW)
            answer.mark_committed()
            w.inserted = True
            try:
                wait = not _answers_at_commit(w)
                with traced("pg.publish", wait=wait):
                    await pg_publish.publish(committed, wait=wait)
            except pg_lease.PublicationPending as e:
                w.pending = e  # committed: what follows still runs
            finally:
                await _announce_set(w)  # committed, whatever failed after it
            return w.version
    return await _land_plain_clickhouse(w, ch, high=high)


async def _receipt_for_set(w: _SetWrite, ch: Any, verdict: str = "") -> None:
    try:
        await _audit_set_receipt(
            w.input,
            ch=ch,
            memory_id=w.memory_id,
            content_sha256=w.new_sha,
            source_class=w.source_class,
            verdict=verdict,
            actor=w.writer_actor or "-",
        )
    except BackendUnavailableError as error:
        w.pending = w.pending or error


async def _land_plain_clickhouse(w: _SetWrite, ch: Any, *, high: bool) -> int:
    import server.memory.store as memory_repo
    from server.observability.otel import traced

    memory_row = w.memory_row
    sent = False
    version = int(memory_row["version"])

    def mark_sent() -> None:
        nonlocal sent
        sent = True

    def mark_inserted() -> None:
        w.inserted = True

    async def safety() -> None:
        nonlocal version
        try:
            version = await _lift_after_insert(w, ch)
        finally:
            await _announce_set(w)
        await memory_repo.tombstone_vectors_of(w.existing, version=memory_row["version"], ch=ch)

    try:
        try:
            with traced("ch.insert.memory", table="loom.memory"):
                await insert_memory_versions(
                    [memory_row], ch=ch, on_send=mark_sent, on_inserted=mark_inserted
                )
        finally:
            if w.inserted:
                await finish_followups(
                    after_write.await_followups([_receipt_for_set(w, ch), safety()]),
                    name="memory.set.followups",
                )
        return version
    finally:
        if high and sent:
            await fence_high([(identity_key(memory_row), int(memory_row["version"]))], ch=ch)


async def _set_plain_insert(w: _SetWrite, ch: Any) -> MemorySetOutput:
    """Phase 7 of memory.set: the non-embedded write — one loom.memory row, no peers.

    Taken for a non-searchable type or a 'high' sensitivity row. A dry run
    answers without writing; otherwise insert, project entities, count.
    """
    from server.observability import degradations as _degradations

    input, retyped_from, version = w.input, w.retyped_from, w.version
    memory_id, new_sha, memory_row = w.memory_id, w.new_sha, w.memory_row
    had_existing_row = w.had_existing_row

    if input.dry_run:
        # Nothing to check (no embedding, no peers) and nothing written: the answer is "this
        # would be a plain insert".
        return MemorySetOutput(
            retyped_from=retyped_from,
            version=0,
            pinned=input.pinned,
            memory_id=memory_id,
            content_sha256=new_sha,
            namespace=input.namespace,
            memory_key=input.memory_key,
            degraded=_degradations.current(),
            noop=True,
            dry_run=True,
        )
    if not pg.enabled():  # under Postgres the commit orders the write after a delete
        await _lift_before_insert(w, ch)
    high = memory_row.get("sensitivity") == "high"
    try:
        version = await _land_plain_row(w, ch, high=high)
    finally:
        if w.inserted:
            await finish_followups(_plain_graph_followups(w, ch), name="memory.set.graph")
    # Non-searchable types skip the conflict check entirely, so there is no
    # verdict to map: the insert always happened.
    count_write("updated" if had_existing_row else "created")
    return MemorySetOutput(
        retyped_from=retyped_from,
        version=version,
        pinned=input.pinned,
        memory_id=memory_id,
        content_sha256=new_sha,
        namespace=input.namespace,
        memory_key=input.memory_key,
        degraded=_degradations.current(),
        # No verdict to report; a proposal's writer still reads that its row waits for review.
        status="proposed" if memory_row.get("status") == "proposed" else "",
    )


async def _plain_graph_followups(w: _SetWrite, ch: Any) -> None:
    """A receipt failure must not leave the previous value's graph live."""
    input, memory_id, new_sha = w.input, w.memory_id, w.new_sha
    memory_row, had_existing_row = w.memory_row, w.had_existing_row
    high = memory_row.get("sensitivity") == "high"
    # A high row's value is never mined into the graph; the entities its writer declared
    # still project. Fenced on its value as `_set_post_insert` projects it: a revision
    # awaits it, unless it answered at its commit, and a first write leaves it running
    # beside the response.
    declared = declared_entities(input.entities) if high else None
    _note_revised_value(w)

    async def stated_relations() -> None:
        await project_stated_relations(
            memory_row,
            input.value,
            input.relations,
            revised=had_existing_row,
            op="memory.set",
            ch=ch,
        )

    if _graph_beside_answer(w):
        await _revision_graph_beside(w, stated_relations)
        return
    if not high or declared:
        await asyncio.gather(
            *_entity_projection_tail(
                input,
                memory_id=memory_id,
                content_sha256=new_sha,
                revised=had_existing_row,
                ents=declared,
                high=high,
                answered_at_commit=_answers_at_commit(w),
            )
        )
    if high and had_existing_row and owes_undeclared_drop(w.existing, declared or []):
        # Made high over a value it held: what its text gave the graph goes.
        await drop_undeclared_edges_beside(
            input, {memory_id: int(memory_row["version"])}, op="memory.set"
        )
    await stated_relations()


async def _set_embed(w: _SetWrite, embedder: Any = None) -> None:
    """Phase 8 of memory.set: the excerpt and both vectors (value axis, key axis).

    Sets embedder, excerpt, embedding, key_embedding and key_text ("" when the
    key has no axis text, in which case key_embedding is all zeros), and with a live
    value replaced, its vector from the same request (retired_embedding).
    """
    from server.observability.otel import traced

    input, serialized_value = w.input, w.serialized_value

    embedder = embedder or get_embedder()
    # Procedural rows carry their graph, counters and trace log in the value; embedding that
    # JSON would let statistics churn drift the situation vector on every evolve. Embed and
    # excerpt the procedure's text only (situation, name, steps); the verbatim value column
    # is untouched.
    excerpt, embed_text, key_text = embedding_texts(
        input.memory_type, input.value, serialized_value, input.memory_key
    )
    retired = restates.set_retired_text(w)
    texts = [embed_text, key_text] if key_text else [embed_text]
    with traced("embed.compute", model=embedder.model_name, excerpt_len=len(excerpt)):
        vectors, w.retired_embedding = await restates.embed_with_retired(embedder, texts, retired)
    w.embedder = embedder
    w.excerpt = excerpt
    w.embedding = vectors[0]
    w.key_embedding = vectors[1] if key_text else [0.0] * embedder.dim
    w.key_text = key_text


async def _set_conflict_verdict(
    w: _SetWrite, _cfg_task: Any
) -> tuple[Any, Any, list[Any], MemorySetOutput | None]:
    """Phase 9 of memory.set: the semantic conflict verdict against the peers.

    Returns (the awaited write config, the conflict result, the peers for the
    response, a dry run's "rejected" answer or None). A real write that hits
    a pinned peer raises 409 PINNED_CONFLICT here.
    """
    from server.observability import degradations as _degradations
    from server.observability.otel import traced

    input, retyped_from, memory_id, new_sha = w.input, w.retyped_from, w.memory_id, w.new_sha
    serialized_value, embedding = w.serialized_value, w.embedding

    # Semantic conflict check (same scope as the pending insert). Verdicts:
    #   clear    → normal insert
    #   merge    → canonical-form match; return peer's id, no INSERT
    #   conflict → close-but-different peers; insert + flag both conflicted
    #   rejected → close-but-different pinned peer; raise 409
    from server.memory.app.conflicts import check_on_commit

    with traced("conflicts.check_on_commit", memory_type=input.memory_type):
        _cfg = await _cfg_task
        check_kwargs = _cfg.check_kwargs()
        if pg.enabled():
            check_kwargs["resolved_policy"] = await _pg_peer_rows(w, _cfg)
        conflict_result = await check_on_commit(
            candidate_rows=w.peer_rows if pg.enabled() else None,
            org=input.org,
            namespace=input.namespace,
            agent=input.agent,
            memory_type=input.memory_type,
            memory_key=input.memory_key,
            new_value=serialized_value,
            new_embedding=embedding,
            new_run_id=input.run_id,
            new_user_id=input.user_id,
            new_valid_at=conflict_date(input.valid_at, input.valid_to),
            write_scope=_write_scope(input),
            **check_kwargs,
        )
    # An undecided write disputes nothing: its conflict lands clear, owing no judgement.
    conflict_result = memory_stage.undisputed(
        conflict_result,
        input.memory_type,
        input.tags or (),
        pinned=input.pinned,
        person_attested=_head_attested(w),
    )
    # The rows the verdict was reached against ride the response so the caller can act on
    # the verdict without a second read.
    peers_out = set_peers(conflict_result)
    if conflict_result.verdict == "rejected" and input.dry_run:
        # A dry run answers the question it was asked — "what would happen?"
        # — as a verdict, not as the 409 the real write would raise. Nothing
        # is written or counted.
        return (
            _cfg,
            conflict_result,
            peers_out,
            MemorySetOutput(
                retyped_from=retyped_from,
                version=0,
                pinned=input.pinned,
                memory_id=memory_id,
                content_sha256=new_sha,
                namespace=input.namespace,
                memory_key=input.memory_key,
                degraded=_degradations.current(),
                conflict_verdict="rejected",
                peers=peers_out,
                next=set_next("rejected", peers_out),
                noop=True,
                dry_run=True,
            ),
        )
    if conflict_result.verdict == "rejected":
        # Counted at the handler boundary via _WRITE_OUTCOME_BY_ERROR_CODE.
        # A blocker outside the read scope still blocks but is not named.
        blocker = peer_id_in_read_scope(conflict_result, conflict_result.pinned_blocker_id or "")
        raise HTTPException(
            status_code=409,
            detail={
                "code": "PINNED_CONFLICT",
                "message": (
                    f"write conflicts with a pinned memory{f' ({blocker!r})' if blocker else ''}; "
                    "update the pinned row explicitly via memory.update_by_id or unpin it first"
                ),
                "pinned_blocker_id": blocker,
                "peer_ids": [p.memory_id for p in peers_out],
            },
        )
    return _cfg, conflict_result, peers_out, None


async def _pg_peer_rows(w: _SetWrite, cfg: Any) -> str:
    """The peer rows a Postgres-authority verdict is reached against, fetched here and
    passed in so a commit landing during the check can be added to them
    (`pg_admission.absorb`) instead of reading them all again; returns the namespace's
    conflict policy, resolved first (an `append_only` namespace, or a definition, reads no
    peer). The vectors are scanned with sequential consistency: every row the captured
    watermark counts as published is visible to the check, on any replica. The scoped
    peers' rows are then read from their heads, which no projection trails; a head that
    moved since the capture is in the gap the commit reads."""
    from server.core.ch import get_client, sequential_reads
    from server.memory.app.conflicts import namespace_conflict_policy, peer_distance, peer_rows
    from server.memory.domain.conflicts import APPEND_ONLY_POLICY

    input = w.input
    policy = cfg.policy or await namespace_conflict_policy(
        input.org, input.namespace, ch=get_client()
    )
    if w.peer_rows is None:
        if is_definition(input):
            w.peer_rows = []  # a definition's verdict reads no peer, and has no reach
        else:
            w.max_distance = await peer_distance(input.org, input.namespace, input.memory_type, cfg)
            if policy == APPEND_ONLY_POLICY:
                w.peer_rows = []  # no verdict reads them
            else:
                with sequential_reads():
                    w.peer_rows = await peer_rows(
                        org=input.org,
                        namespace=input.namespace,
                        memory_type=input.memory_type,
                        memory_key=input.memory_key,
                        embedding=w.embedding,
                        max_distance=w.max_distance,
                        user_id=input.user_id,
                        write_scope=_write_scope(input),
                        from_heads=True,
                    )
    return str(policy)


def _writers_own(row: Any, input: MemorySetInput) -> bool:
    """The same agent and user: another session of theirs is still theirs."""
    return (row.agent, row.user_id) == (input.agent, input.user_id)


async def _set_merge(
    w: _SetWrite, ch: Any, _cfg: Any, conflict_result: Any, peers_out: list[Any]
) -> MemorySetOutput:
    """Phase 10 of memory.set: the `merge` verdict — the store already held the fact.

    No row is inserted: count the drop, read the row merged into, answer
    (dry run: without side effects) or reinforce the peer and count the merge.
    """
    from server.memory.app import conflicts as _cf
    from server.observability import degradations as _degradations

    input, retyped_from, version, new_sha = w.input, w.retyped_from, w.version, w.new_sha

    # Caller is restating an existing memory: return the existing id, no INSERT.
    # content_sha256 reflects the live row. A merge is a write that left no row: count it by
    # scope so a cross-run merge is visible the hour it happens. Fail-open.
    if not input.dry_run:
        record_drop(
            input.org,
            input.namespace,
            "conflict.merge",
            conflict_result.merge_scope or "unscoped",
            item=input.memory_key,
        )
    import server.memory.store as memory_repo

    existing = await memory_repo.get_by_id(
        conflict_result.existing_memory_id or "",
        org=input.org,
        namespace=input.namespace,
        fresh=True,
        strong=True,  # the conflict check just saw it; read the latest head
        scope=WHOLE_NAMESPACE,
        include_usage_totals=True,  # earlier merges' evidence events count
    )
    # A row outside the caller's read scope (or one a bounded read could not
    # check) still absorbs the write, but the answer names no id, hash or key of it.
    merged_into_id = conflict_result.existing_memory_id or ""
    if not _peer_in_read_scope(existing):
        existing, merged_into_id = None, ""
    existing_sha = (
        served_content_sha256(existing.value)
        if existing is not None and existing.value is not None
        else new_sha
    )
    # A merge the store has seen before: the row was already reinforced, by a same-key
    # restatement or by an earlier merge's evidence event.
    repeated_merge = bool(
        existing is not None
        and (
            int(getattr(existing, "evidence_count", 1) or 1) > 1
            or int(getattr(existing, "reinforcement_count", 1) or 1) > 1
        )
    )
    merge_peers = peers_out
    if not merge_peers and existing is not None:
        # The canonical match may not be among the cosine peers list (a same-content match
        # under another identity); name the row the write merged into.
        from server.memory.api.models_common import MemorySetPeer, set_peer_excerpt

        merge_peers = [
            MemorySetPeer(
                memory_id=str(getattr(existing, "memory_id", "") or ""),
                memory_key=str(getattr(existing, "memory_key", "") or ""),
                excerpt=set_peer_excerpt(json.dumps(existing.value, default=str)),
                valid_at=getattr(existing, "valid_at", None),
                similarity=1.0,
            )
        ]
    # The facts named are the merged row's only when it is the writer's own: another's
    # row would hold them open for as long as it lives.
    own_row = existing if existing is not None and _writers_own(existing, input) else None
    hint = set_next(
        "merge",
        merge_peers,
        repeated_merge=repeated_merge,
        relations_unlinked=bool(input.relations) and own_row is None,
    )
    if input.dry_run:
        # The verdict without the side effects: no evidence event, no
        # drop counter, no write tick.
        return MemorySetOutput(
            retyped_from=retyped_from,
            version=0,
            pinned=input.pinned,
            memory_id=merged_into_id,
            content_sha256=existing_sha,
            namespace=input.namespace,
            memory_key=input.memory_key,
            merged_into_key=_merged_into_key(existing, input),
            degraded=_degradations.current(),
            conflict_verdict="merge",
            peers=merge_peers,
            next=hint,
            noop=True,
            dry_run=True,
        )
    # Auto-reinforce: bump evidence_count on the existing row when the
    # namespace policy is "auto_reinforce". Fire-and-forget.
    if merged_into_id:  # never a row outside the read scope
        await _cf.auto_reinforce_peer(input, merged_into_id, ch=ch, cfg=_cfg)
    if input.relations and own_row is not None:
        # The row keeps its value, so it dropped no fact: nothing to reconcile.
        await project_stated_relations(
            own_row.model_dump(),
            own_row.value,
            input.relations,
            revised=False,
            op="memory.set",
            ch=ch,
        )
    # Canonical-form match: the caller restated a memory Loom already had.
    # No row was inserted, so this is the outcome that separates "still
    # ingesting" from "only ever hearing the same things again".
    count_write("merged")
    return MemorySetOutput(
        retyped_from=retyped_from,
        version=version,
        pinned=input.pinned,
        memory_id=merged_into_id,
        content_sha256=existing_sha,
        namespace=input.namespace,
        memory_key=input.memory_key,
        merged_into_key=_merged_into_key(existing, input),
        degraded=_degradations.current(),
        conflict_verdict="merge",
        peers=merge_peers,
        next=hint,
        # The first-class noop: the store already held the fact; the row above was reinforced
        # and nothing was written.
        noop=True,
    )


def _set_dry_run_answer(
    w: _SetWrite, conflict_result: Any, peers_out: list[Any], duplicate_of_id: str
) -> MemorySetOutput:
    """Phase 11 of memory.set: a dry run's answer for an insertable verdict (nothing written)."""
    from server.observability import degradations as _degradations

    input, retyped_from, memory_id, new_sha = w.input, w.retyped_from, w.memory_id, w.new_sha

    return MemorySetOutput(
        retyped_from=retyped_from,
        version=0,
        pinned=input.pinned,
        memory_id=memory_id,
        content_sha256=new_sha,
        duplicate_of=peer_id_in_read_scope(conflict_result, duplicate_of_id),
        namespace=input.namespace,
        memory_key=input.memory_key,
        degraded=_degradations.current(),
        conflict_verdict=conflict_result.verdict,
        peers=peers_out,
        next=set_next(conflict_result.verdict, peers_out),
        noop=True,
        dry_run=True,
    )


async def _insert_row_and_vector(w: _SetWrite, ch: Any, embedding_row: dict[str, Any]) -> None:
    """The version row, then its embedding row; under the Postgres authority, committed
    there with the embedding row's vectors staged for the publication lanes, the write
    answering at its commit or once they publish it (`_answers_at_commit`)."""
    from server.observability.otel import traced

    memory_row = w.memory_row
    if pg.enabled():
        with traced("pg.commit.memory"):
            committed = await commit_set_rows(
                w,
                [memory_row],
                MEMORY_ROW | SEARCH_DOC | AUDIT_ROW,
                semantic=True,
                documents=[embedding_row],
            )
        pg_admission.remember(identity_key(memory_row), int(memory_row["version"]), w.embedding)
        try:
            wait = not _answers_at_commit(w)
            with traced("pg.publish", wait=wait):
                await pg_publish.publish(committed, wait=wait)
        finally:
            await _announce_set(w)  # committed, whatever failed after it
        return

    w.inserted = False

    def mark_inserted() -> None:
        w.inserted = True

    async def _insert_memory() -> None:
        with traced("ch.insert.memory", table="loom.memory"):
            await insert_memory_versions([memory_row], ch=ch, on_inserted=mark_inserted)

    async def _insert_embedding() -> None:
        with traced(
            "ch.insert.memory_embeddings",
            table="loom.memory_embeddings",
            embedding_dim=w.embedder.dim,
        ):
            import server.memory.store as memory_repo

            await memory_repo.insert_embedding_rows([embedding_row], ch=ch)

    try:
        await _insert_memory()
        await _insert_embedding()
        await _lift_after_insert(w, ch, [embedding_row])
    finally:
        if w.inserted:
            await finish_followups(_announce_set(w), name="memory.set.announce")


async def _set_dual_write(w: _SetWrite, ch: Any, _cfg: Any, conflict_result: Any) -> Any:
    """Phase 12 of memory.set: the version row and its embedding row, then the peer links.

    Builds the full-column embedding row, inserts it after the memory row,
    then flags `conflict` peers or applies a `refines` supersession — after the
    insert, so the new id exists. Returns the verdict that landed: `clear` when no
    peer was left live to flag.
    """
    from server.memory.app.conflicts import mark_peers_conflicted, same_key_mark
    from server.observability.otel import traced

    input, memory_id, memory_row = w.input, w.memory_id, w.memory_row
    embedder, excerpt, embedding = w.embedder, w.excerpt, w.embedding
    key_embedding, key_text = w.key_embedding, w.key_text
    # Owed a judgement when the check asks the conflict resolver to look, or another
    # session holds this key.
    mark = await same_key_mark(
        conflict_result,
        org=input.org,
        namespace=input.namespace,
        memory_row=memory_row,
        policy=_cfg.policy,
    )

    import server.memory.store as memory_repo

    if not pg.enabled():  # under Postgres the commit orders the write after a delete
        await _lift_before_insert(w, ch)
    # build_embedding_row fills every persisted column so a later RMT version
    # can't resurrect a default over a real value. Denormalized columns let
    # memory.search read them without a join back to loom.memory.
    embedding_row = memory_repo.search_document_row(
        memory_row,
        embedding_model=embedder.model_name,
        embedding=embedding,
        key_embedding=key_embedding,
        key_text=key_text,
        excerpt=excerpt,
        conflict_checked_at=mark,
    )

    try:
        await _insert_row_and_vector(w, ch, embedding_row)
    except pg_lease.PublicationPending as e:
        # Committed: the write's own follow-ups still run, and the caller is told
        # afterwards (`settled`).
        w.pending = e
    except BaseException:  # acknowledged rows still owe their receipt when publication is cancelled
        if w.inserted:
            verdict = "duplicate" if w.memory_row.get("duplicate_of") else conflict_result.verdict
            await finish_followups(_receipt_for_set(w, ch, verdict), name="memory.set.receipt")
        raise
    # Its version was drawn when the write began: a slow write indexes its own BM25 stats
    # (under Postgres the lane that sends it does).
    if not pg.enabled():
        after_write.index_late_rows([embedding_row], ch=ch)

    # Post-insert (so the new row's UUID exists for the cross-link): flag
    # both the new row and every close-but-different peer as conflicted.
    if conflict_result.verdict == "conflict":
        with traced("conflicts.mark_peers", peers=len(conflict_result.peers)):
            landed = await mark_peers_conflicted(
                org=input.org,
                new_memory_id=memory_id,
                peer_ids=[p.memory_id for p in conflict_result.peers],
                namespace=input.namespace,
            )
        if landed != "conflict":
            # Every peer, or the new row itself, retired before the mark:
            # nothing was flagged.
            conflict_result = replace(conflict_result, verdict="clear", peers=[])
    elif conflict_result.verdict == "refines" and conflict_result.refined_peers:
        # A templated substitution supersedes the rows it replaces; nothing is
        # flagged, nothing is deleted.
        from server.memory.app.conflicts import apply_refines
        from server.memory.domain.conflicts import refused_refines

        refused: list[str] = []
        with traced("conflicts.apply_refines", peers=len(conflict_result.refined_peers)):
            await apply_refines(
                org=input.org,
                namespace=input.namespace,
                new_memory_id=memory_id,
                new_memory_key=input.memory_key,
                refined_peers=conflict_result.refined_peers,
                ch=ch,
                follows=w.follows,
                refused=refused,
            )
        conflict_result = refused_refines(conflict_result, refused)
    return conflict_result


async def _set_after_write(
    w: _SetWrite,
    ch: Any,
    _cfg: Any,
    conflict_result: Any,
    duplicate_of_id: str,
    peers_out: list[Any],
) -> MemorySetOutput:
    """Phase 13 of memory.set: after-write work on the inserted row, then the answer.

    Post-insert projections (audit, supersession, entities — _set_post_insert), then the
    stated relations and the follow, with a long value's verbatim chunks and the restate
    probe of the value it replaced (`restates.after_set`) run beside them; then the write
    tick and the response.
    """
    from server.memory.app import set_chunks as _set_chunks
    from server.observability import degradations as _degradations

    input, retyped_from, version, memory_id = w.input, w.retyped_from, w.version, w.memory_id
    new_sha = w.new_sha
    embedder, had_existing_row = w.embedder, w.had_existing_row

    async def _relations_and_follow() -> None:
        await project_stated_relations(
            w.memory_row,
            input.value,
            input.relations,
            revised=had_existing_row,
            op="memory.set",
            ch=ch,
        )
        # After the write's own relations, so the follow sees the successor they state.
        follow_beside_response(
            org=input.org,
            namespace=input.namespace,
            pairs=w.follows,
            op="memory.set",
            agent=input.agent,
            user_id=input.user_id,
        )

    async def _projections() -> None:
        await _set_post_insert(
            w,
            ch=ch,
            cfg=_cfg,
            verdict="duplicate" if duplicate_of_id else conflict_result.verdict,
        )
        if _graph_beside_answer(w):
            await _revision_graph_beside(w, _relations_and_follow)
        else:
            await _relations_and_follow()

    async def _chunks() -> int:
        # Written after the row is in and never as a condition of it. A duplicate writes
        # none: its canonical answers for it.
        if duplicate_of_id:
            return 0
        return await _set_chunks.write_set_chunks_fail_open(input, ch=ch, embedder=embedder)

    # The restate probe reads beside them: it reads rows of other keys only, and flags
    # them after the response.
    _, chunks_written, _ = await after_write.await_followups(
        [_projections(), _chunks(), restates.after_set(w, conflict_result, _cfg)]
    )
    # The insert happened either way; the verdict says what kind of row it is.
    count_write(_set_write_outcome(duplicate_of_id, conflict_result.verdict, had_existing_row))
    return MemorySetOutput(
        retyped_from=retyped_from,
        version=version,
        pinned=input.pinned,
        memory_id=memory_id,
        content_sha256=new_sha,
        duplicate_of=peer_id_in_read_scope(conflict_result, duplicate_of_id),
        namespace=input.namespace,
        memory_key=input.memory_key,
        degraded=_degradations.current(),
        conflict_verdict=conflict_result.verdict,
        peers=peers_out,
        next=set_next(conflict_result.verdict, peers_out),
        chunks_written=chunks_written,
        status=str(w.memory_row.get("status") or "active"),
    )


def _head_attested(w: _SetWrite) -> bool:
    """Whether the live row's attestation, which a revision carries, binds the new text."""
    head = w.existing
    return head is not None and memory_stage.person_attested(
        head.verified_by, head.verified_sha256, w.new_sha
    )


def _same_key_batch(
    input: MemorySetInput, memory_id: str, *, person_attested: bool = False
) -> list[dict[str, Any]]:
    """The one-row batch same-key supersession takes, with the serialized value (the form
    the row stores), the write's user, so the peer read stays in that user's scope, and
    what its stage is read from (an undecided row retires nothing): `person_attested`,
    the carried attestation binds the new text. Its session and tags give its scope key:
    a live row retires only behind a new row of its own."""
    stored = json.dumps(input.value, default=str) if input.value is not None else ""
    return [
        {
            "memory_id": memory_id,
            "memory_key": input.memory_key,
            "value": stored,
            "user_id": input.user_id,
            "session_id": input.session_id,
            "memory_type": input.memory_type,
            "tags": list(input.tags or ()),
            "pinned": input.pinned,
            "verification": "human" if person_attested else "",
        }
    ]


async def _set_post_insert(
    w: _SetWrite,
    *,
    ch: Any,
    cfg: Any,
    verdict: str,
) -> None:
    """What a committed point write does after its row is in.

    Same-key supersession changes which rows a read serves (its record awaited, its
    graph follow left in `follows` for after the write's relations), and the hash-only
    audit row is the write's receipt: both stay awaited, in ONE round trip, not two.
    The entity-graph projection is a fail-open side effect nothing on this path reads: it
    is written beside the response instead of in it, because its canonical read + insert +
    edge inserts would be the serial tail of every set (5–6 s when inserts are slow). A
    revision (`revised`) awaits it with the tail: the close of what it dropped runs next,
    and keeps an edge open only for a value whose edge links are in. A revision that
    answered at its commit runs both beside the answer (`_revision_graph_beside`)."""
    from server.memory.app.key_supersession import supersede_same_key_rows
    from server.observability.otel import traced

    input, memory_id = w.input, w.memory_id

    async def _supersession() -> None:
        batch = _same_key_batch(input, memory_id, person_attested=_head_attested(w))
        await supersede_same_key_rows(
            org=input.org,
            namespace=input.namespace,
            new_rows=batch,
            ch=ch,
            follows=w.follows,
            policy=cfg.policy,
            agent=input.agent,
        )

    _note_revised_value(w)
    tail: list[Awaitable[Any]] = [_supersession(), _receipt_for_set(w, ch, verdict)]
    if not _graph_beside_answer(w):
        tail += _entity_projection_tail(
            input,
            memory_id=memory_id,
            content_sha256=w.new_sha,
            revised=w.had_existing_row,
            answered_at_commit=_answers_at_commit(w),
        )
    with traced("memory.set.post_insert", concurrent=len(tail)):
        await finish_followups(after_write.await_followups(tail), name="memory.set.post_insert")


def _note_revised_value(w: _SetWrite) -> None:
    """A write over a row that held another value, or held no edge, retires the walks
    remembered before it."""
    from server.memory.app import graph_write_marks

    if w.had_existing_row:
        graph_write_marks.note_revision(w.existing, w.memory_row, w.new_sha)


def _entity_projection_tail(
    input: MemorySetInput,
    *,
    memory_id: str,
    content_sha256: str,
    revised: bool,
    ents: list[str] | None = None,
    high: bool = False,
    answered_at_commit: bool = False,
) -> list[Awaitable[Any]]:
    """The entity-graph projection of a committed point write, as what its tail awaits.

    Every one is fenced on the value it projects (`content_sha256`): it writes only
    while the row still holds that value, and ends its edges if a revision overtook
    them. A write with fewer than two entities projects no edge: no task, no mark."""
    from server.memory.app import graph_write_marks
    from server.memory.app.set_entities import set_entities_for_projection

    if ents is None:
        ents = set_entities_for_projection(input, input.value)
    if len(ents) < 2:
        return []
    projection = _project_set_entities_fail_open(
        input,
        memory_id=memory_id,
        wait_visible=True,
        ents=ents,
        content_sha256=content_sha256,
        high=high,
        answered_at_commit=answered_at_commit,
    )
    if revised:
        # Its edges flushed before the close runs and before the write answers, or before
        # the task of `_revision_graph_beside` ends, so a walk on any replica reads them and
        # a failed flush is reported, not dropped.
        return [projection]
    # A first write does not wait. Nothing waits on this task but a read of the same
    # namespace (`after_write.settle`), so its edges wait for their flush: once it is
    # done, they are readable and the fence can see them.
    task = after_write.schedule(
        projection, name="loom-set-entities", scope=(input.org, input.namespace)
    )
    # In flight for every process before this write answers: a walk on another
    # process waits for these edges.
    return [graph_write_marks.track(input.org, input.namespace, task)]


def _merged_into_key(existing: Any, input: Any) -> str:
    """The key a `merge` folded this write into, "" if it is
    the caller's own key (or unknown)."""
    key = str(getattr(existing, "memory_key", "") or "")
    return key if key and key != input.memory_key else ""
