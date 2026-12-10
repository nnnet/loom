"""memory.update and memory.update_by_id: revise a live row in place under
its identity, the preconditions a revision checks, and the embedding row it
re-emits."""

from __future__ import annotations

import asyncio
import functools
import json
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException

from server.code.app.member_writes import assert_own_row
from server.core import pg, pg_lease
from server.core.ch import get_client
from server.core.datetimes import naive_utc_now
from server.core.errors import (
    ChecksRequiredError,
    PreconditionFailedError,
    ProviderUnavailableError,
)
from server.core.hashing import served_content_sha256
from server.core.hashing import sha256_value as _content_sha256
from server.core.naming import named
from server.core.vectors import codes_state
from server.embedding import get_embedder
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_crud import (
    MemoryAmendInput,
    MemoryUpdateByIdInput,
    MemoryUpdateByIdOutput,
    MemoryUpdateCandidate,
    MemoryUpdateInput,
    MemoryUpdateOutput,
)
from server.memory.app import after_write, graph_write_marks, held_writes, restates, webhooks
from server.memory.app import provenance as app_provenance
from server.memory.app.auto_resolution import Follow, follow_beside_response
from server.memory.app.conflicts import same_key_mark
from server.memory.app.edge_links import (
    drop_redeclared_edges_beside,
    drop_undeclared_edges_beside,
    owes_undeclared_drop,
    project_revised_edges,
)
from server.memory.app.high_fence import fence_high, fenced_once_committed
from server.memory.app.projection_errors import ProjectionScope
from server.memory.app.set_entities import (
    declared_entities,
    revision_entities,
    stored_entities,
)
from server.memory.app.triple_projections import project_stated_relations
from server.memory.app.write import nested_value_refusal
from server.memory.domain import fact_scope, memory_stage
from server.memory.domain import lock as _lock
from server.memory.domain.delete_marks import copied_trace
from server.memory.domain.embed_text import _build_embed_text, key_axis_text
from server.memory.domain.excerpt import build_excerpt
from server.memory.domain.grounding import CITED
from server.memory.domain.memory_types import is_embedded
from server.memory.domain.resolved_head import stale_hash_refusal
from server.memory.domain.temporal_sql import SERVED_STATUSES
from server.memory.domain.trust import attests, row_content_sha256
from server.memory.store import key_write_lock, pg_memory, pg_publish
from server.memory.store.inserts import insert_memory_versions
from server.memory.store.lifecycle import finish_followups
from server.memory.store.pg_memory import AdmissionContendedError, ContendedBeforeCommitError
from server.memory.store.rows import identity_key, serves_unread_text, version_over
from server.observability.budget_shape import note_budget_shape

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from datetime import datetime

    from server.memory.domain.conflicts import WriteConfig
    from server.memory.store import MemoryRow


async def _embed_value_and_key(
    embedder: Any, embed_text: str, key_text: str, retired_text: str = ""
) -> tuple[list[float], list[float], list[float]]:
    """Document vectors for the value, the optional key and the optional replaced text in
    one provider request; [] for one not given."""
    texts = [embed_text, key_text] if key_text else [embed_text]
    vectors, retired = await restates.embed_with_retired(embedder, texts, retired_text)
    return vectors[0], vectors[1] if key_text else [], retired


def _pinned_conflict(op: str, existing: Any, conflict_result: Any) -> HTTPException:
    """The 409 a revision gets when its new value contradicts a pinned peer."""
    return HTTPException(
        status_code=409,
        detail={
            "code": "PINNED_CONFLICT",
            "message": (
                f"{op}: the new value for {existing.memory_key!r} conflicts "
                f"with a pinned memory ({conflict_result.pinned_blocker_id!r}); "
                "update the pinned row explicitly or unpin it first"
            ),
            "pinned_blocker_id": conflict_result.pinned_blocker_id,
            "peer_ids": [p.memory_id for p in conflict_result.peers],
            "memory_key": existing.memory_key,
            "memory_id": str(existing.memory_id),
        },
    )


def _cf_start_write_config(org: str, existing: Any, checked: bool) -> Any:
    """The write-config prefetch for a revision; a resolved empty config when the row takes no
    conflict check (every field None: the readers fall back to their own reads)."""
    from server.memory.app import conflicts as _cf
    from server.memory.domain import conflicts as conflict_rules

    if not checked:
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        fut.set_result(conflict_rules.WriteConfig())
        return fut
    return _cf.start_write_config(
        org, existing.namespace, existing.memory_type, existing.memory_key
    )


async def _revision_supersession(
    org: str,
    existing: Any,
    serialized_value: str,
    tags: Sequence[str],
    ch: Any,
    policy: str | None,
    follows: list[Follow],
    *,
    person_attested: bool = False,
) -> None:
    """Same-key supersession for a revision; `policy` None reads it. `tags`: the
    revision's, which with the row's type, its pin and `person_attested` (the row's
    attestation binds the revised text) give its stage (an undecided row retires
    nothing)."""
    from server.memory.app.key_supersession import supersede_same_key_rows

    batch = [
        {
            "memory_id": str(existing.memory_id),
            "memory_key": existing.memory_key,
            "value": serialized_value,
            "user_id": existing.user_id,
            "session_id": existing.session_id,
            "memory_type": existing.memory_type,
            "tags": list(tags),
            "pinned": existing.pinned,
            "verification": "human" if person_attested else "",
        }
    ]
    await supersede_same_key_rows(
        org=org,
        namespace=existing.namespace,
        new_rows=batch,
        ch=ch,
        follows=follows,
        policy=policy,
        agent=str(existing.agent),
    )


async def _supersede_and_probe(
    existing: MemoryRow,
    memory_row: dict[str, Any],
    ch: Any,
    cfg: WriteConfig,
    follows: list[Follow],
    *,
    person_attested: bool,
    pipeline: bool,
    retired_vec: list[float],
    landed: Any,
    op: str,
) -> None:
    """Same-key supersession, exactly as memory.set runs it after its insert: a writer's own
    revision retires the older rows of its key, one nobody asked for retires none. Beside
    it, the restate probe of the value the revision replaced (`restates`), which reads rows
    of other keys only and flags them after the response."""
    probe = restates.revision_probe(existing, memory_row, retired_vec, op=op, cfg=cfg)
    jobs: list[Awaitable[Any]] = [restates.after_revision(probe, landed)]
    if not pipeline:
        jobs.append(
            _revision_supersession(
                existing.org,
                existing,
                str(memory_row["value"]),
                memory_row["tags"],
                ch,
                cfg.policy,
                follows,
                person_attested=person_attested,
            )
        )
    await after_write.await_followups(jobs)


async def handle_memory_update_by_id_op(input: MemoryUpdateByIdInput) -> MemoryUpdateByIdOutput:
    """The `memory.update_by_id` op: the update, holding a revision that can be held
    (`held_writes`)."""
    with pg_publish.watching():
        return await handle_memory_update_by_id(input, holds=True)


async def handle_memory_update_by_id(
    input: MemoryUpdateByIdInput, *, holds: bool = False
) -> MemoryUpdateByIdOutput:
    """Update a memory's `value` by memory_id. Re-uses the existing
    memory_key + identity tuple; writes a new ReplacingMergeTree row
    with a bumped version so FINAL collapses to the updated content.

    Embedding row is also rewritten when the memory_type is searchable,
    so memory.search picks up the new content. Returns updated=False
    when memory_id doesn't resolve to a live row. With `holds` (the op's), a revision
    `held_writes` can hold is held instead of failing.
    """
    import server.memory.store as memory_repo
    from server.memory.app.id_namespace import namespace_for_id
    from server.operations.base import Role

    ch = get_client()
    # A write by org-wide id: WRITER on the row's namespace, which the transport had no
    # namespace to bind; a namespace the caller cannot write reads as not found.
    namespace = await namespace_for_id(input.org, input.memory_id, Role.WRITER, strong=True)
    if namespace is None:
        return MemoryUpdateByIdOutput(updated=False)
    existing = await memory_repo.get_by_id(
        input.memory_id,
        org=input.org,
        namespace=namespace,
        fresh=True,
        # With a hash precondition the read must be of the latest version.
        strong=True,  # always — the head feeds a write
        scope=WHOLE_NAMESPACE,
    )
    if existing is None:
        return MemoryUpdateByIdOutput(updated=False)
    try:
        with _value_carried(input.value is not None):
            return await _update_live_row(input, existing, ch, op="memory.update_by_id")
    except ProviderUnavailableError as e:  # an update reaches no admission deadline
        if not holds:
            raise
        return await held_writes.hold_update_by_id(input, existing, e)


async def revise_fetched_row(
    input: MemoryUpdateByIdInput, existing: MemoryRow, *, op: str
) -> MemoryUpdateByIdOutput:
    """memory.update_by_id's write of `input` over `existing`, a head its caller read,
    authorized and decided the revision on: the whole revision path (lock, expiry,
    `if_match_sha256`, conflict check, blacklist, review commit check, audit), refused
    (409 PRECONDITION_FAILED) when the head read under the key's lock is another version.
    `input` carries no value."""
    with _value_carried(False):
        return await _update_live_row(input, existing, get_client(), op=op, same_head=True)


@contextmanager
def _value_carried(carried: bool) -> Iterator[None]:
    """A required suite's refusal of a revision whose request carried the new value
    names the hash of a `high` row too: the caller sent that text."""
    try:
        yield
    except ChecksRequiredError as e:
        if carried:
            e.mark_value_carried()
        raise


async def revise_as_pipeline(
    org: str,
    namespace: str,
    memory_id: str,
    value: str,
    *,
    if_match_sha256: str,
    if_match_files: Sequence[str],
    files: Sequence[str] | None = None,
    tags: Sequence[str] | None = None,
    owed_ok: bool = False,
) -> MemoryUpdateByIdOutput:
    """memory.update_by_id's write for a pipeline of Loom's own that read the row and its
    namespace itself, so no caller is authorized: `value` over the head that hashes
    `if_match_sha256` and holds the files `if_match_files` (409 PRECONDITION_FAILED once
    either moved: what the pipeline derived from them is of another head), the row's
    cap kept, and `files` and `tags` in place of the row's when given (a caller's
    revision keeps the files). Nobody asked for the revision, so it is refused (409) over
    a head someone stands behind or that is not `active` (`_refuse_stood_behind`), and it
    changes this row alone: it is refused (409) where a caller's would mark the row a
    duplicate, flag or retire a peer, or, unless `owed_ok`, queue the pair for the
    conflict resolver (`_refuse_unsettled`), and it retires no same-key row. With
    `owed_ok` (an extraction adopting an undecided memory a user decided) a `clear`
    revision that owes the resolver a judgement is written with its owed mark, so the
    resolver judges it as any decided write. The version stays its writer's row and is
    never promoted (`app_provenance.revision_authorship`); the audit row names the enclosing
    `pipeline_actor`."""
    import server.memory.store as memory_repo

    existing = await memory_repo.get_by_id(
        memory_id, org=org, namespace=namespace, fresh=True, strong=True, scope=WHOLE_NAMESPACE
    )
    if existing is None:
        return MemoryUpdateByIdOutput(updated=False)
    input = MemoryUpdateByIdInput(
        org=org,
        memory_id=memory_id,
        value=value,
        if_match_sha256=if_match_sha256,
        char_limit=existing.char_limit,  # None would drop the row's cap
        tags=list(tags) if tags is not None else None,
    )
    return await _update_live_row(
        input,
        existing,
        get_client(),
        op="memory.update_by_id",
        pipeline=True,
        if_match_files=if_match_files,
        files=files,
        owed_ok=owed_ok,
    )


async def handle_memory_update(input: MemoryUpdateInput) -> MemoryUpdateOutput:
    """Update a memory addressed by (namespace, memory_key) — the operation
    for "the fact changed or got more specific".

    The key is resolved namespace-wide unless the caller narrows it with
    agent / user_id / session_id: a caller who just read the key through
    search or ask holds the key, not the identity tuple the writer used.
    One live row → the same code path as update_by_id. No row → updated=False,
    reason="not_found". Several rows → 409 AMBIGUOUS_KEY listing them.
    """
    import server.memory.store as memory_repo

    ch = get_client()
    candidates = await live_rows_for_key(input, ch)
    if not candidates:
        return MemoryUpdateOutput(updated=False, memory_key=input.memory_key, reason="not_found")
    if len(candidates) > 1:
        raise ambiguous_key(input.memory_key, input.namespace, candidates)
    memory_id = str(candidates[0]["memory_id"])
    existing = await memory_repo.get_by_id(
        memory_id,
        org=input.org,
        namespace=input.namespace,
        fresh=True,
        strong=True,  # always — the head feeds a write
        scope=WHOLE_NAMESPACE,
    )
    if existing is None:
        return MemoryUpdateOutput(updated=False, memory_key=input.memory_key, reason="not_found")
    assert_own_row(existing, op="memory.update")
    with _value_carried(input.value is not None):
        try:
            out = await _update_live_row(input, existing, ch, op="memory.update")
        except ContendedBeforeCommitError as e:
            # No version is in and nothing above this point writes (the handler has only
            # read the key's rows), so the same call can be sent again.
            e.extra["retryable"] = True
            raise
    return MemoryUpdateOutput(
        updated=out.updated,
        memory_id=memory_id,
        memory_key=existing.memory_key,
        new_version=out.new_version,
        content_sha256=out.content_sha256,
        conflict_verdict=out.conflict_verdict,
        conflict_peers=out.conflict_peers,
        duplicate_of=out.duplicate_of,
    )


def ambiguous_key(
    memory_key: str,
    namespace: str,
    candidates: Sequence[dict[str, Any]],
    *,
    other: str = ", or memory.update_by_id with one of the ids",
) -> HTTPException:
    """409 AMBIGUOUS_KEY for a key live under several identity tuples, listing them.
    `other`: the message's way out by id, "" for an op that has none."""
    rows = [
        MemoryUpdateCandidate(
            memory_id=str(r["memory_id"]),
            agent=str(r.get("agent") or ""),
            user_id=str(r.get("user_id") or ""),
            session_id=str(r.get("session_id") or ""),
            version=int(r.get("version") or 0),
            status=str(r.get("status") or ""),
        )
        for r in candidates
    ]
    return HTTPException(
        status_code=409,
        detail={
            "code": "AMBIGUOUS_KEY",
            "message": (
                f"memory_key {memory_key!r} is live under "
                f"{len(rows)} identity tuples in namespace "
                f"{namespace!r}; pass a named agent/user_id/session_id "
                f'to narrow it ("-" does not narrow, nor "*" for agent){other}'
            ),
            "memory_key": memory_key,
            "candidates": [c.model_dump() for c in rows],
        },
    )


async def live_rows_for_key(
    input: MemoryUpdateInput | MemoryAmendInput, ch: Any
) -> list[dict[str, Any]]:
    """Live (not tombstoned, not superseded) rows carrying `memory_key`
    under the namespace, newest version first, narrowed by whichever
    identity fields the caller supplied. Expired rows are included: the
    update path answers 409 EXPIRED with a revive hint for them."""
    # "-" means unset, and "*" too for agent, as in memory.ask.
    narrowing = {
        "agent": named(input.agent, wildcard=True),
        "user_id": named(input.user_id),
        "session_id": named(input.session_id),
    }
    if pg.enabled():
        # A new key can be committed before its ClickHouse projection is published.
        return await pg_memory.update_key_candidates(
            input.org,
            input.namespace,
            input.memory_key,
            scope=request_scope(),
            agent=narrowing["agent"],
            user_id=narrowing["user_id"],
            session_id=narrowing["session_id"],
        )
    where = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "memory_key = {key:String}",
        "tombstoned_at IS NULL",
        "status IN ('active', 'duplicate', 'conflicted')",
    ]
    params: dict[str, Any] = {
        "org": input.org,
        "ns": input.namespace,
        "key": input.memory_key,
    }
    for col, val in narrowing.items():
        if val is not None:
            where.append(f"{col} = {{{col}:String}}")
            params[col] = val
    sql = f"""
        SELECT memory_id, agent, user_id, session_id, version, status
        FROM loom.memory FINAL
        WHERE {" AND ".join(where)}
        ORDER BY version DESC
        LIMIT 10
        """
    rows = await ch.query_all(sql, params=params)
    if not rows:
        # A key written moments ago can be missing on a lagging replica, which would answer
        # 200 updated:false. One sequentially consistent retry on a miss.
        from server.memory.store import _SEQUENTIAL, read_your_writes_enabled

        if read_your_writes_enabled():
            rows = await ch.query_all(sql.rstrip() + "\n        " + _SEQUENTIAL, params=params)
    return list(rows or [])


def _update_embedding_row(
    existing: Any,
    memory_row: dict[str, Any],
    embedder: Any,
    embedding: list[float],
    key_embedding: list[float],
    *,
    has_key: bool,
    conflict_checked_at: Any = None,
) -> dict[str, Any]:
    """The loom.memory_embeddings row mirroring an update's version row `memory_row`.

    Each column the version row decides (value, run, confidence, tags, concepts, status,
    provenance, attestation) is read from it; the rest are carried from `existing`, else
    FINAL surfaces zeroed columns over the prior real values."""
    import server.memory.store as memory_repo
    from server.memory.domain.trust import CONFIRMED_STATES, verification_state

    return memory_repo.build_embedding_row(
        org=memory_row["org"],
        namespace=existing.namespace,
        agent=existing.agent,
        user_id=existing.user_id,
        session_id=existing.session_id,
        run_id=memory_row["run_id"],
        memory_key=existing.memory_key,
        memory_type=existing.memory_type,
        scope="private",
        content_excerpt=build_excerpt(memory_row["value"], memory_key=existing.memory_key),
        embedding_model=embedder.model_name,
        embedding_dim=embedder.dim,
        embedding=embedding,
        memory_key_embedding=key_embedding,
        memory_key_embedding_dim=embedder.dim if has_key else 0,
        confidence=float(memory_row["confidence"]),
        tombstoned_at=None,
        created_at=naive_utc_now(),
        valid_at=getattr(existing, "valid_at", None),
        valid_to=getattr(existing, "valid_to", None),
        expires_at=getattr(existing, "expires_at", None),
        tags=memory_row["tags"],
        entities=list(memory_row["entities"]),
        files=list(getattr(existing, "files", None) or []),
        concepts=memory_row["concepts"],
        temporal_anchor=getattr(existing, "temporal_anchor", None),
        temporal_confidence=getattr(existing, "temporal_confidence", 0.0),
        reinforcement_count=getattr(existing, "reinforcement_count", 1),
        last_reinforced_at=getattr(existing, "last_reinforced_at", None),
        source_resource_id=memory_row["source_resource_id"] or "",
        mentioned_at=getattr(existing, "mentioned_at", None),
        invalid_at=getattr(existing, "invalid_at", None),
        # The version row's status (a verdict's, else the row's own: a conflicted row edited
        # without a check stays conflicted in search), its provenance class (memory.ask's
        # unverified-external filter and the trust term read it here) and whether its
        # attestation still binds the new hash.
        status=memory_row["status"],
        source_class=memory_row["source_class"] or "",
        # The version row's: a newer write's retire or fence outranks a late vector.
        version=int(memory_row["version"]),
        verified=int(
            verification_state(
                memory_row["verified_by"],
                memory_row["verified_sha256"],
                memory_row["content_sha256"],
            )
            in CONFIRMED_STATES
        ),
        # The conflict resolver's owed mark when the check asks it to look.
        conflict_checked_at=conflict_checked_at,
        content_sha256=str(memory_row["content_sha256"] or ""),
    )


def _refuse_blind_revival(input: Any, existing: MemoryRow) -> None:
    """An expired fact is not edited by accident: the read filter already hides it from
    get/search, so a blind update would revive it silently. `revive=True` says so out
    loud and clears the expiry."""
    _expired_at = getattr(existing, "expires_at", None)
    if _expired_at is None or _expired_at > naive_utc_now():
        return
    if not input.revive:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "EXPIRED",
                "message": (
                    f"memory {existing.memory_key!r} expired at "
                    f"{_expired_at.isoformat()}Z (on_expire="
                    f"{getattr(existing, 'on_expire', '') or 'tombstone'}); pass "
                    "revive=true to update it and clear the expiry, or leave it "
                    "to the expiry sweep"
                ),
                "memory_key": existing.memory_key,
                "memory_id": str(existing.memory_id),
                "expires_at": _expired_at.isoformat(),
                "on_expire": getattr(existing, "on_expire", "") or "",
            },
        )


def check_update_precondition(input: Any, existing: MemoryRow) -> None:
    """Optimistic concurrency: the live row's hash must match before accepting."""
    if not input.if_match_sha256:
        return
    current_sha = served_content_sha256(existing.value)
    if current_sha != input.if_match_sha256:
        raise stale_hash_refusal(existing, current_sha)


def _revision_entities(
    sent: Sequence[str] | None, existing: MemoryRow, new_value: Any, new_sha: str, high: bool
) -> list[str] | None:
    """`revision_entities` for a revision of `existing` that sent the entities `sent`
    and leaves the row 'high' or not."""
    changed = new_sha != existing.content_sha256
    return revision_entities(sent, existing.entities, new_value if changed else None, high=high)


async def _revised_edges(
    existing: MemoryRow,
    memory_row: dict[str, Any],
    new_value: Any,
    new_sha: str,
    sensitivity: str,
    entities: Sequence[str] | None,
    declared: bool,
    *,
    op: str,
    ch: Any,
) -> None:
    """The edges of a revision's new value: the pairs of its `entities` (the list it
    `declared`, or the row's that the value still names) and, unless it declared them,
    of the names mined from the value. An unchanged value is observed once: entities
    sent for it add only the pairs the row does not link at it yet. A 'high' row keeps
    only its declared entities' edges, so what any value's text gave the graph goes,
    after the response; so do the links of an unchanged value to the pairs the entities
    declared for it do not make."""
    revalued = new_sha != existing.content_sha256
    graph_write_marks.note_revision(existing, memory_row, new_sha)
    if revalued or entities is not None:
        await project_revised_edges(
            memory_row,
            new_value,
            op=op,
            ch=ch,
            entities=entities,
            declared=declared,
            same_value=not revalued,
        )
    scope = ProjectionScope(
        org=existing.org,
        namespace=existing.namespace,
        agent=str(existing.agent),
        user_id=str(existing.user_id),
    )
    memory_id, version = str(existing.memory_id), int(memory_row["version"])
    if sensitivity == "high":
        if owes_undeclared_drop(existing, declared_entities(memory_row.get("entities"))):
            await drop_undeclared_edges_beside(scope, {memory_id: version}, op=op)
    elif declared and not revalued:
        drop_redeclared_edges_beside(scope, memory_id, new_sha, version, op=op)


async def update_sensitivity(
    existing: MemoryRow, serialized_value: str, tags: list[str]
) -> tuple[str, list[str]]:
    """(the revised row's sensitivity, its tags with the `sensitivity:` tag): the
    level memory.set would give the new value (autodetected when the setting is on),
    never below the row's own label."""
    from server.memory.app.sensitivity_level import decoded_text, resolve_level
    from server.memory.domain.sensitivity import max_sensitivity, sensitivity_tags

    level = max_sensitivity(
        [
            existing.sensitivity,
            await resolve_level("", await decoded_text(serialized_value)),
        ]
    )
    return level, [*tags, *sensitivity_tags(level, tags)]


def revised_tags(tags: Iterable[Any]) -> list[str]:
    """`tags` as a revision stores them: trimmed, lowercased, the empty ones dropped."""
    return [str(t).strip().lower() for t in tags if str(t).strip()]


def _revised_tags(input: Any, existing: MemoryRow) -> list[str]:
    """The revision's tags; the row's own when the input leaves them None."""
    return list(existing.tags or []) if input.tags is None else revised_tags(input.tags)


def _revised_fields(input: Any, existing: MemoryRow) -> tuple[Any, str, str, list[str], list[str]]:
    """The revision's value (serialized and hashed), tags and concepts; a field
    the input leaves None keeps the row's own. Raises the 422 of a write where the value
    to keep is a string the row does not hold (`serves_unread_text`)."""
    # A tags/concepts-only rewrite keeps the value; the row is still
    # re-emitted whole (never an in-place ALTER).
    if input.value is None and serves_unread_text(existing):
        raise nested_value_refusal()
    new_value = existing.value if input.value is None else input.value
    serialized_value = json.dumps(new_value)
    new_sha = _content_sha256(new_value)
    new_tags = _revised_tags(input, existing)
    new_concepts = (
        list(getattr(existing, "concepts", None) or [])
        if input.concepts is None
        else [str(c).strip() for c in input.concepts if str(c).strip()]
    )
    return new_value, serialized_value, new_sha, new_tags, new_concepts


def enforce_char_limit(char_limit: int | None, serialized_value: str) -> None:
    # Server-enforced char cap (None = no cap). Callers preserving an
    # existing cap read the row's char_limit first and pass it back.
    if char_limit is not None and len(serialized_value) > char_limit:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "CHAR_LIMIT_EXCEEDED",
                "message": (
                    f"value length {len(serialized_value)} exceeds char_limit {char_limit}"
                ),
                "value_length": len(serialized_value),
                "char_limit": char_limit,
            },
        )


async def _update_conflict_check(
    input: Any,
    existing: MemoryRow,
    *,
    serialized_value: str,
    embedding: list[float],
    cfg_task: Any,
    op: str,
) -> Any:
    """The semantic conflict check memory.set runs, on the revised value and against
    peers of the revised row's scope key (an apply-everywhere is judged against
    everywhere rows); a pinned contradiction raises before the version is written."""
    from server.memory.app.conflicts import check_on_commit
    from server.observability.otel import traced

    with traced("conflicts.check_on_commit", memory_type=existing.memory_type, op=op):
        conflict_result = await check_on_commit(
            org=input.org,
            namespace=existing.namespace,
            agent=existing.agent,
            memory_type=existing.memory_type,
            memory_key=existing.memory_key,
            new_value=serialized_value,
            new_embedding=embedding,
            new_user_id=existing.user_id,
            write_scope=fact_scope.scope_key(_revised_tags(input, existing), existing.session_id),
            **(await cfg_task).check_kwargs(),
        )
    if conflict_result.verdict == "rejected":
        raise _pinned_conflict(op, existing, conflict_result)
    return conflict_result


def _status_columns(conflict_result: Any) -> tuple[str, dict[str, Any]]:
    """The duplicate_of id and the status columns the verdict gives the new
    version.

    A checked value that came back clear (or refines) resets a stale
    `conflicted` / `duplicate` mark from the OLD value: the peers it was
    flagged against were about text this version no longer holds. A
    restatement of another row (`merge`) is written as a duplicate of it — the
    caller addressed this row on purpose, so unlike memory.set the write is
    not skipped."""
    duplicate_of_id = ""
    status_cols: dict[str, Any] = {}
    if conflict_result is not None:
        if conflict_result.verdict == "duplicate":
            duplicate_of_id = conflict_result.duplicate_of_id or ""
        elif conflict_result.verdict == "merge":
            duplicate_of_id = conflict_result.existing_memory_id or ""
        if duplicate_of_id:
            status_cols = {"status": "duplicate", "duplicate_of": duplicate_of_id}
        elif conflict_result.verdict in ("clear", "refines", "conflict"):
            # `conflict` is stamped after the write by mark_peers_conflicted,
            # exactly as memory.set does; start from a clean row.
            status_cols = {"status": "active", "duplicate_of": "", "conflict_with": []}
    return duplicate_of_id, status_cols


def _revised_trace(existing: MemoryRow, new_value: Any) -> dict[str, str]:
    """The `source_trace` of a revision that holds another text than `existing`: the
    row's, less the marker of a copy rule's run or of an accepted plan, which says who
    wrote the text. A revision that keeps the text carries the row's trace, as the
    builder does."""
    if new_value == existing.value:
        return {}
    return {"source_trace": copied_trace(existing.source_trace)}


def _saved_support(input: Any, existing: MemoryRow, pipeline: bool) -> dict[str, str]:
    """What a caller's save of the text of a row graded `cited` resets: the grade, the
    stored citations and the source they name, as a `memory.set` revision does. The
    person who saves the text stands behind it without the old source, also when the
    text is unchanged. A revision that names no value keeps them, and so does a
    pipeline's, which nobody asked for."""
    if pipeline or input.value is None or existing.grounding != CITED:
        return {}
    return {"grounding": "", "evidence": "", "source_resource_id": ""}


def _refuse_stood_behind(head: MemoryRow) -> None:
    """A pipeline's revision is refused over the head read under the key's lock when
    someone stands behind its text or the row is not `active`. Pinning, memory.verify
    and a status change leave the content hash as the pipeline read it, so
    `if_match_sha256` still matches: a revision would leave a fresh attestation stale,
    write a retired row back as `active`, or drop a `conflicted` row's flag while its
    peer keeps its side."""
    attested = attests(head.verified_by, head.verified_sha256, row_content_sha256(head))
    if head.pinned or attested or head.status != "active":
        raise PreconditionFailedError("the memory is pinned, attested or not active")


def _refuse_refiled(head: MemoryRow, read: Sequence[str]) -> None:
    """A pipeline's revision is refused over the head read under the key's lock when its
    `files` are not those the pipeline `read`. A write that keeps the text changes them
    under the same content hash: what the pipeline made from them (the memory's code
    links) would be of another head, and the `files` it gives would replace the
    writer's."""
    if sorted(str(f) for f in head.files or []) != sorted(read):
        raise PreconditionFailedError("the memory's files changed")


def _refuse_unsettled(
    conflict_result: Any, mark: datetime | None, *, owed_ok: bool = False
) -> None:
    """A pipeline's revision changes its own row alone. Refused before anything is
    written where a caller's would do more: a verdict other than `clear` marks the row
    a duplicate or flags or retires a peer, and `mark` queues the pair for the conflict
    resolver, which may retire the older of the two. With `owed_ok` the mark is no
    refusal: the version is written carrying it. No check ran: nothing to settle."""
    clear = conflict_result is None or conflict_result.verdict == "clear"
    if not clear or (mark is not None and not owed_ok):
        raise PreconditionFailedError("the revised text is close to another memory's")


def _revision_run_id(input: Any, existing: MemoryRow) -> str:
    """A revision made under a run carries that run on its version row (the `acted` fold joins
    the run's writes to what the run was shown); a caller naming no run keeps the row's own."""
    revision_run_id = named(str(getattr(input, "run_id", "") or "").strip())
    return revision_run_id or str(getattr(existing, "run_id", "-") or "-")


async def _update_post_write(
    input: Any,
    existing: MemoryRow,
    conflict_result: Any,
    ch: Any,
    follows: list[Follow],
) -> Any:
    """Post-write, as memory.set: a conflict flags both sides (the new version
    exists, so the cross-link resolves); a templated substitution supersedes the
    rows it replaces. Returns the verdict that landed: `clear`
    when the mark flagged nothing (no peer, or the new row, was left live)."""
    from server.observability.otel import traced

    if conflict_result is not None and conflict_result.verdict == "conflict":
        from server.memory.app.conflicts import mark_peers_conflicted

        with traced("conflicts.mark_peers", peers=len(conflict_result.peers)):
            landed = await mark_peers_conflicted(
                org=input.org,
                new_memory_id=str(existing.memory_id),
                peer_ids=[p.memory_id for p in conflict_result.peers],
                namespace=existing.namespace,
            )
        if landed != "conflict":
            # Every peer, or the new row itself, retired before the mark:
            # nothing was flagged.
            conflict_result = replace(conflict_result, verdict="clear", peers=[])
    elif (
        conflict_result is not None
        and conflict_result.verdict == "refines"
        and conflict_result.refined_peers
    ):
        from server.memory.app.conflicts import apply_refines
        from server.memory.domain.conflicts import refused_refines

        refused: list[str] = []
        with traced("conflicts.apply_refines", peers=len(conflict_result.refined_peers)):
            await apply_refines(
                org=input.org,
                namespace=existing.namespace,
                new_memory_id=str(existing.memory_id),
                new_memory_key=existing.memory_key,
                refined_peers=conflict_result.refined_peers,
                ch=ch,
                follows=follows,
                refused=refused,
            )
        conflict_result = refused_refines(conflict_result, refused)
    return conflict_result


async def _update_live_row(
    input: Any,
    existing: MemoryRow,
    ch: Any,
    *,
    op: str,
    pipeline: bool = False,
    if_match_files: Sequence[str] = (),
    files: Sequence[str] | None = None,
    owed_ok: bool = False,
    same_head: bool = False,
) -> MemoryUpdateByIdOutput:
    """A conditional update re-reads the head under the key's write lock, and a
    pipeline's (always conditional) is refused there over a head it may not revise, or
    whose `files` are not `if_match_files`. With `same_head` the update is conditional on
    `existing`'s version: a revision since, of the tags alone included (which keeps the
    content hash), refuses it. `owed_ok`: as `revise_as_pipeline`'s."""
    if not (input.if_match_sha256 or same_head):
        return await _write_revision(input, existing, ch, op=op, pipeline=pipeline)
    import server.memory.store as memory_repo

    async with key_write_lock.key_write_locks.hold(
        input.org,
        existing.namespace,
        existing.agent,
        existing.user_id,
        existing.session_id,
        existing.memory_key,
    ):
        head = await memory_repo.get_by_id(
            str(existing.memory_id),
            org=input.org,
            namespace=existing.namespace,
            fresh=True,
            strong=True,
            scope=WHOLE_NAMESPACE,
        )
        if head is None:
            return MemoryUpdateByIdOutput(updated=False)
        if same_head and head.version != existing.version:
            raise PreconditionFailedError(
                "the memory changed since it was read",
                # A refusal leaves no audit row, so it carries no hash of a `high` row.
                current_sha256=""
                if head.sensitivity == "high"
                else served_content_sha256(head.value),
            )
        if pipeline:
            _refuse_stood_behind(head)
            _refuse_refiled(head, if_match_files)
        return await _write_revision(
            input, head, ch, op=op, pipeline=pipeline, files=files, owed_ok=owed_ok
        )


# Its own function: _write_revision is at the function-length gate's 50 statements.
async def _record_revision(
    memory_row: dict[str, Any], *, op: str, conflict_result: Any, duplicate_of_id: str
) -> None:
    """The version row is in: its one hash-only audit row, then the `memory.revised`
    event, noted as the "webhook" budget shape when it sent outbox rows."""
    from server.core.logging_config import request_id_var
    from server.observability import audit

    # As memory.set records it: a version written as a duplicate says so; no check
    # ran (the row is not embedded) leaves it empty.
    verdict = conflict_result.verdict if conflict_result is not None else ""
    if duplicate_of_id:
        verdict = "duplicate"

    await audit.emit(
        event_type=op,
        org=memory_row["org"],
        namespace=memory_row["namespace"],
        # The caller, as memory.set's row names it; never the earlier writer.
        actor=app_provenance.writer_actor() or "-",
        # Hashes and ids, never the value; the verdict the write was checked with.
        subject={
            "memory_key": memory_row["memory_key"],
            "memory_id": str(memory_row["memory_id"]),
            "content_sha256": memory_row["content_sha256"],
            "source_class": memory_row["source_class"],
            "version": memory_row["version"],
            "verdict": verdict,
        },
        request_id=request_id_var.get() or "",
    )
    if await webhooks.announce([("memory.revised", memory_row)]):
        note_budget_shape("webhook")


async def _land_revision(
    existing: MemoryRow,
    memory_row: dict[str, Any],
    emb_rows: list[dict[str, Any]],
    policy: dict[tuple[str, str], int] | None,
    ch: Any,
    *,
    searchable: bool,
    high: bool,
    pipeline: bool,
    record: Callable[[], Awaitable[None]],
    op: str,
) -> pg_lease.PublicationPending | None:
    """Write the revision over `existing`, the head it was built from, record it
    (`record`: its audit row and announcement) and fence a 'high' one. A head another
    write moved since the read refuses it with nothing written (503
    `ADMISSION_CONTENDED`, raised as `ContendedBeforeCommitError`). Under Postgres a
    committed revision whose publication failed returns its PublicationPending, so the
    caller's follow-ups still run; any other failure raises."""
    if pg.enabled():
        return await _land_committed(
            existing,
            memory_row,
            emb_rows,
            policy,
            ch,
            high=high,
            pipeline=pipeline,
            record=record,
            op=op,
        )
    await _land_inserted(
        existing,
        memory_row,
        emb_rows,
        ch,
        retire_vectors=not searchable,
        high=high,
        record=record,
    )
    return None


async def _land_inserted(
    existing: MemoryRow,
    memory_row: dict[str, Any],
    emb_rows: list[dict[str, Any]],
    ch: Any,
    *,
    retire_vectors: bool,
    high: bool,
    record: Callable[[], Awaitable[None]],
) -> None:
    """On ClickHouse: recorded once the version row is in, the first failure raised."""
    sent = False
    inserted = False

    def on_send() -> None:
        nonlocal sent
        sent = True

    def on_inserted() -> None:
        nonlocal inserted
        inserted = True

    async def follow() -> None:
        await record()

    try:
        # Every insert runs to its end, so the fence below comes after the retire.
        try:
            done = await _insert_revision(
                existing,
                memory_row,
                emb_rows,
                ch,
                retire_vectors=retire_vectors,
                on_send=on_send,
                on_inserted=on_inserted,
            )
            for d in done:
                if isinstance(d, BaseException):
                    raise d
        finally:
            if inserted:
                await finish_followups(follow(), name="memory.update.followups")
    finally:
        if high and sent:
            # After the request's own retire, at the same version: the later insert wins the
            # tie. Even when an insert failed or the write was cancelled: the row may be in.
            await fence_high([(identity_key(existing), int(memory_row["version"]))], ch=ch)


async def _land_committed(
    existing: MemoryRow,
    memory_row: dict[str, Any],
    emb_rows: list[dict[str, Any]],
    policy: dict[tuple[str, str], int] | None,
    ch: Any,
    *,
    high: bool,
    pipeline: bool,
    record: Callable[[], Awaitable[None]],
    op: str,
) -> pg_lease.PublicationPending | None:
    """Under Postgres: a commit refused before it ran raises with nothing in; a committed
    revision is recorded, and the first failure after it is returned as pending. A fence
    that fails once the revision may be in is recorded, never the answer: the revision
    stands."""

    def _fence() -> list[tuple[Any, int]]:
        return [(identity_key(existing), int(memory_row["version"]))] if high else []

    async with fenced_once_committed(_fence, op=op, ch=ch) as answer:
        committed = await _commit_revision(
            existing, memory_row, emb_rows, policy, pipeline=pipeline
        )
        answer.mark_committed()
        try:
            return await _publish_revision(committed, emb_rows, ch)
        finally:
            await record()  # the revision is in, whatever its publication did


async def _insert_revision(
    existing: MemoryRow,
    memory_row: dict[str, Any],
    emb_rows: list[dict[str, Any]],
    ch: Any,
    *,
    retire_vectors: bool,
    on_send: Callable[[], None],
    on_inserted: Callable[[], None],
) -> list[Any]:
    """On ClickHouse: the version row, its search document and, for a row no longer
    searchable (`retire_vectors`), its vectors retired at its version: each one's
    outcome. The version row goes in only over `existing`, the head it was built from:
    every column it does not set is that head's, so over another head it would bury a
    write or sit below one. A moved head raises `ContendedBeforeCommitError`, and a
    refused memory insert publishes no search document."""
    import server.memory.store as memory_repo

    try:
        await insert_memory_versions(
            [memory_row],
            ch=ch,
            expected_heads={identity_key(memory_row): existing},
            on_send=on_send,
            on_inserted=on_inserted,
        )
    except AdmissionContendedError as e:
        # The head check runs inside the key's fence, before the insert is sent.
        raise ContendedBeforeCommitError(e.message) from None
    writes: list[Awaitable[Any]] = []
    if emb_rows:
        writes.append(memory_repo.insert_embedding_rows(emb_rows, ch=ch))
    if retire_vectors:
        version = int(memory_row["version"])
        writes.append(memory_repo.tombstone_vectors_of(existing, version=version, ch=ch))
    return [None, *await asyncio.gather(*writes, return_exceptions=True)]


async def _commit_revision(
    existing: MemoryRow,
    memory_row: dict[str, Any],
    emb_rows: list[dict[str, Any]],
    policy: dict[tuple[str, str], int] | None,
    *,
    pipeline: bool,
) -> pg_memory.Committed:
    """Under Postgres: the version row committed over the very head the write read
    (`heads_unchanged`, as `_insert_revision` checks it on ClickHouse) and the policy its
    guard ran at, owing its document (the commit decides the old vectors' retirement from
    the head it replaces). Nothing reaches ClickHouse unless it commits: a head or a policy
    that moved rolls the commit back and raises `ContendedBeforeCommitError`. A caller's
    revision supersedes the key's held writes; a `pipeline`'s, which nobody asked for,
    carries their base to the new head, so they commit over it as they would have before
    it."""
    from server.memory.app import pg_admission

    owed = pg_memory.SEARCH_DOC if emb_rows else 0
    try:
        committed = await pg_publish.commit(
            [memory_row],
            targets=pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW | owed,
            admission=pg_memory.Admission(
                generations=dict(policy or {}),
                recheck=pg_memory.heads_unchanged({identity_key(memory_row): existing}),
            ),
            carry_held=pipeline,
            supersedes_held=[] if pipeline else [identity_key(memory_row)],
        )
    except (pg_memory.AdmissionMoved, pg_memory.HeadMoved):
        raise ContendedBeforeCommitError(
            "the memory or its policy changed during this write"
        ) from None
    for r in emb_rows:
        pg_admission.remember(identity_key(memory_row), int(r["version"]), list(r["embedding"]))
    return committed


async def _publish_revision(
    committed: pg_memory.Committed, emb_rows: list[dict[str, Any]], ch: Any
) -> pg_lease.PublicationPending | None:
    """A committed revision published with its search document: the failure, as pending."""
    try:
        await pg_publish.publish(committed, documents=emb_rows, ch=ch)
    except pg_lease.PublicationPending as e:
        return e
    return None


async def refuse_blacklisted(
    org: str, namespace: str, value: str
) -> dict[tuple[str, str], int] | None:
    """The blacklist guard, and under the Postgres authority the policy generations it
    ran at, captured before it: a blacklist change after the guard refuses the commit."""
    policy = await pg_memory.policy_generations(org) if pg.enabled() else None
    from server.memory.app.blacklist_guard import enforce_on_insert

    await enforce_on_insert(org=org, namespace=namespace, value=value, policy=policy)
    return policy


async def _embed_and_check(
    input: Any,
    existing: MemoryRow,
    embedder: Any,
    serialized_value: str,
    cfg_task: Any,
    *,
    op: str,
    probe: bool,
    tags: list[str],
    attested: bool,
) -> tuple[list[float], list[float], str, Any, list[float]]:
    """(the revised value's vector, its key's vector, the key text embedded, the conflict
    verdict, the replaced value's vector) for a searchable row; empty ones and None for a
    row with no `embedder`. An undecided revision (by its new `tags`, and `attested`: a
    person's attestation binds its new text) disputes nothing: its conflict lands clear,
    owing no judgement, and it probes no restatement. `probe`: the replaced value of a
    decided revision, when live and searchable, is embedded in the same request, for the
    restate probe (`restates`)."""
    if embedder is None:
        return [], [], "", None, []
    # Same embed text as memory.set (topic-keying aside). Recompute the
    # key embedding too (its vector lives only on the embeddings table)
    # and mirror the prior ranking signals forward, else FINAL surfaces
    # zeroed columns. Humanized key form must match memory.set's input or
    # the same key embeds two different ways.
    key_text = key_axis_text(existing.memory_key or "")
    stage = memory_stage.stage_of(
        existing.memory_type, tags, person_attested=attested, pinned=existing.pinned
    )
    embed_retired = probe and stage != "undecided" and existing.status in SERVED_STATUSES
    embedding, key_embedding, retired_vec = await _embed_value_and_key(
        embedder,
        _build_embed_text(serialized_value, memory_key=existing.memory_key),
        key_text,
        restates.retired_text(existing, serialized_value) if embed_retired else "",
    )
    conflict_result = await _update_conflict_check(
        input,
        existing,
        serialized_value=serialized_value,
        embedding=embedding,
        cfg_task=cfg_task,
        op=op,
    )
    conflict_result = memory_stage.undisputed(
        conflict_result,
        existing.memory_type,
        tags,
        pinned=existing.pinned,
        person_attested=attested,
    )
    return embedding, key_embedding, key_text, conflict_result, retired_vec


async def _write_revision(
    input: Any,
    existing: MemoryRow,
    ch: Any,
    *,
    op: str,
    pipeline: bool = False,
    files: Sequence[str] | None = None,
    owed_ok: bool = False,
) -> MemoryUpdateByIdOutput:
    """The write half shared by memory.update_by_id and memory.update: lock, expiry/revive, hash
    precondition, char cap, blacklist, one new version row, its audit row, embedding refresh,
    then same-key supersession and the restate probe of the value it replaced.
    `input` carries value / tags / concepts / entities / if_match_sha256 / char_limit / revive
    (and, for memory.update, confidence). `pipeline`: the revision is one nobody asked for
    (`revise_as_pipeline`), which may give the row's `files`; a caller's keeps them. With
    `owed_ok`, its `clear` revision that owes the resolver a judgement keeps the owed mark."""
    import server.memory.store as memory_repo

    _lock.assert_unlocked(existing, "value", op=op)
    _refuse_blind_revival(input, existing)
    check_update_precondition(input, existing)

    # Above the head it revises: one written on a replica whose clock is ahead included.
    new_version = version_over(existing)
    new_confidence = getattr(input, "confidence", None)
    new_value, serialized_value, new_sha, new_tags, new_concepts = _revised_fields(input, existing)
    enforce_char_limit(input.char_limit, serialized_value)

    # Blacklist enforcement ("Refuse") — parity with memory.set, else an
    # edit could smuggle a blacklisted value past the write-time gate.
    policy = await refuse_blacklisted(input.org, existing.namespace, serialized_value)

    # The new value meets the namespace the way a memory.set value does — same semantic
    # conflict check, same verdicts — and it runs BEFORE the version is written so a pinned
    # contradiction never lands. check_on_commit excludes the row's own key, so the row's
    # earlier versions are never their own peer. Skipped for non-searchable types (no
    # embedding to compare) and when the flag is off.
    # The new value is labelled as memory.set labels one, never below the row's own
    # label: a value that now holds a high shape is 'high' and is not embedded.
    sensitivity, new_tags = await update_sensitivity(existing, serialized_value, new_tags)
    # The list the revision declares, or the row's entities its new value still names.
    declared = input.entities is not None
    entities = _revision_entities(
        input.entities, existing, new_value, new_sha, sensitivity == "high"
    )
    searchable = is_embedded(existing.memory_type, sensitivity)
    embedder = get_embedder() if searchable else None
    if embedder is not None:
        # Before the version row lands beside an embedding the coded table refuses.
        await codes_state.refuse_width("memory_embeddings", embedder.dim)
    # The namespace's write config in one round trip beside the embedding call, as memory.set
    # does — not six reads in a row.
    cfg_task = _cf_start_write_config(input.org, existing, embedder is not None)
    # The version carries the row's attestation, which still binds a value it keeps.
    attested = memory_stage.person_attested(existing.verified_by, existing.verified_sha256, new_sha)
    embedding, key_embedding, key_text, conflict_result, retired_vec = await _embed_and_check(
        input,
        existing,
        embedder,
        serialized_value,
        cfg_task,
        op=op,
        probe=not pipeline,
        tags=new_tags,
        attested=attested,
    )
    duplicate_of_id, status_cols = _status_columns(conflict_result)
    revision_run_id = _revision_run_id(input, existing)
    # value_json only for dict-shaped values (CH JSON rejects primitives).
    # memory_id is preserved (carried from `existing`) — usage events and
    # peers' conflict_with arrays key on it, so rotating it would dangle them.
    memory_row = memory_repo.build_memory_version_row(
        existing,
        value=serialized_value,
        value_json=(serialized_value if isinstance(new_value, dict) else "{}"),
        version=new_version,
        updated_at=memory_repo.written_now(),
        run_id=revision_run_id,
        **app_provenance.revision_authorship(existing, pipeline),
        **_revised_trace(existing, new_value),
        **_saved_support(input, existing, pipeline),
        tombstoned_at=None,
        char_limit=input.char_limit,
        content_sha256=new_sha,
        **(
            memory_repo.capture_columns(app_provenance.capture_origin(), new_sha)
            if existing.content_sha256 != new_sha
            else {}
        ),
        tags=new_tags,
        concepts=new_concepts,
        sensitivity=sensitivity,
        **({} if entities is None else {"entities": stored_entities(entities, declared=declared)}),
        **({"expires_at": None} if input.revive else {}),
        **({} if files is None else {"files": list(files)}),
        **({"confidence": float(new_confidence)} if new_confidence is not None else {}),
        # A new value is not the redacted one, nor the one a rejection's reason was about.
        **(
            {"redacted_at": None, "redaction_reason": "", "rejection_reason": ""}
            if input.value is not None
            else {}
        ),
        **status_cols,
    )
    mark = await same_key_mark(
        conflict_result,
        org=input.org,
        namespace=existing.namespace,
        memory_row=memory_row,
        policy=(await cfg_task).policy,
    )
    if pipeline:
        _refuse_unsettled(conflict_result, mark, owed_ok=owed_ok)
    # If searchable, prepare the embedding row too. The authority commits the
    # memory row before publishing its embedding, as memory.set does.
    emb_rows = (
        [
            _update_embedding_row(
                existing,
                memory_row,
                embedder,
                embedding,
                key_embedding,
                has_key=bool(key_text),
                conflict_checked_at=mark,
            )
        ]
        if embedder is not None
        else []
    )
    pending = await _land_revision(
        existing,
        memory_row,
        emb_rows,
        policy,
        ch,
        searchable=searchable,
        high=sensitivity == "high",
        pipeline=pipeline,
        record=functools.partial(
            _record_revision,
            memory_row,
            op=op,
            conflict_result=conflict_result,
            duplicate_of_id=duplicate_of_id,
        ),
        op=op,
    )
    follows: list[Follow] = []

    def follow() -> None:
        # After the revision's own relations, so the follow sees the successor they state.
        follow_beside_response(
            org=input.org,
            namespace=existing.namespace,
            pairs=follows,
            op=op,
            agent=str(existing.agent),
            user_id=str(existing.user_id),
        )

    try:
        # Its version was drawn when the write began: a slow write indexes its own BM25 stats.
        after_write.index_late_rows(emb_rows, ch=ch)
        conflict_result = await _update_post_write(input, existing, conflict_result, ch, follows)
        await _supersede_and_probe(
            existing,
            memory_row,
            ch,
            await cfg_task,
            follows,
            person_attested=attested,
            pipeline=pipeline,
            retired_vec=retired_vec,
            landed=conflict_result,
            op=op,
        )
        await _revised_edges(
            existing, memory_row, new_value, new_sha, sensitivity, entities, declared, op=op, ch=ch
        )
        await project_stated_relations(
            memory_row, new_value, input.relations, revised=True, op=op, ch=ch
        )
    except Exception as e:
        if pending is not None:  # committed: what it retired is followed, and the 503 stands
            follow()
            raise pending from e
        raise
    follow()
    if pending is not None:
        raise pending
    return MemoryUpdateByIdOutput(
        updated=True,
        new_version=new_version,
        content_sha256=new_sha,
        conflict_verdict=conflict_result.verdict if conflict_result is not None else "",
        conflict_peers=len(conflict_result.peers) if conflict_result is not None else 0,
        duplicate_of=duplicate_of_id,
    )
