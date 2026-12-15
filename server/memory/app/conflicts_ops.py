"""Conflicts handlers — list + resolve."""

from __future__ import annotations

import asyncio
import itertools
import logging
import time
from contextlib import AsyncExitStack, nullcontext
from datetime import datetime
from typing import Any, Final, Literal

from server.core.ch import sequential_reads
from server.core.datetimes import naive_utc_now
from server.core.errors import ValidationError
from server.core.hashing import sha256_value_json as _sha256
from server.core.ttl_cache import TtlCache
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters, scope_and
from server.memory.api.models_conflicts import (
    ConflictBacklog,
    ConflictsAllowlistListInput,
    ConflictsAllowlistListOutput,
    ConflictsAllowlistRemoveInput,
    ConflictsAllowlistRemoveOutput,
    ConflictsBulkAcceptInput,
    ConflictsBulkAcceptOutput,
    ConflictsListInput,
    ConflictsListOutput,
    ConflictsProposeRevisionInput,
    ConflictsProposeRevisionOutput,
    ConflictsResolveInput,
    ConflictsResolveOutput,
    _AllowlistRow,
    _ConflictBulkResult,
    _ConflictCandidateMemory,
    _ConflictRevisionSuggestion,
    _ConflictRow,
)
from server.memory.app import capture_review, definition_allow, webhooks
from server.memory.app.review_routes import refuse_non_person
from server.memory.domain import conflict_resolution as cr
from server.memory.domain import review_policy
from server.memory.domain.definitions import DEFINITION_KEY_PREFIX
from server.memory.domain.sensitivity import HIGH
from server.memory.domain.temporal_sql import PROPOSED_STATUS, SERVED_STATUSES
from server.memory.store.rows import stored_value_text
from server.observability import degradations
from server.operations.read_projection import project_rows
from server.settings import settings

log = logging.getLogger(__name__)

# The statuses of a row whose text an allow can bind: served, or on trial.
_CLAIM_STATUSES: Final = (*SERVED_STATUSES, PROPOSED_STATUS)

# Each count read takes the next ticket when it starts; a cached entry keeps its read's ticket.
_count_tickets = itertools.count(1)
# Keyed by (org, namespace, scope, with the backlog split, the caller's credential): (read
# at, ticket, counts), kept the TTL from the read's start; the setting is live, so a reader
# checks the age too. The proposals counted leave out the captures another writer's review
# holds, unless the namespace is the caller's own (`capture_review.visible_to`).
_count_cache: TtlCache[
    tuple[str, str, ReadFilters, bool, tuple[str, str]],
    tuple[float, int, tuple[int, int, dict[str, dict[str, int]] | None]],
] = TtlCache(
    lambda: settings.memory_conflicts_count_ttl_s, name="memory.review_counts", maxsize=1024
)
# (org, namespace) -> the ticket of its last decision. A read whose ticket is at or below
# it, or the last full reset, caches nothing. A read slower than the count TTL caches
# nothing either, so a drop is kept as long, unless the cap drops it first: see
# forget_review_counts.
_counts_dropped_at: TtlCache[tuple[str, str], int] = TtlCache(
    lambda: settings.memory_conflicts_count_ttl_s, name="memory.review_drops", maxsize=1024
)
_counts_reset_at = 0


def reset_conflicts_count_cache() -> None:
    """Tests, and a resolve that must be seen at once."""
    global _counts_reset_at
    _counts_reset_at = next(_count_tickets)
    _counts_dropped_at.clear()
    _count_cache.clear()


def forget_review_counts(org: str, namespace: str) -> None:
    """Drop the namespace's cached badge counts, one per read scope, after a decision. A count
    of that namespace read before the decision that returns after it is not cached."""
    global _counts_reset_at
    key = (org, namespace)
    if key not in _counts_dropped_at and len(_counts_dropped_at) >= _counts_dropped_at.maxsize:
        # The put drops another namespace's ticket, so no read in flight may cache.
        _counts_reset_at = next(_count_tickets)
    _counts_dropped_at.put(key, next(_count_tickets))
    _count_cache.pop_where(lambda k, _: k[:2] == key)


async def _review_counts_cached(
    repo: Any,
    org: str,
    namespace: str,
    scope: ReadFilters,
    *,
    fresh: bool = False,
    backlog: bool = False,
) -> tuple[int, int, dict[str, dict[str, int]] | None]:
    """Review counts per read scope and caller, with the row backlog split when `backlog`
    asks for it (`conflicts.list count_only`); a decision's count reads no split. Whose
    captures the caller sees is read on a miss only, so a cached count costs no read."""
    key = (org, namespace, scope, backlog, capture_review.credential())
    hit = _count_cache.get(key)
    now = time.monotonic()
    if not fresh and hit is not None and now - hit[0] < settings.memory_conflicts_count_ttl_s:
        return hit[2]
    ticket = next(_count_tickets)
    visible_to = await capture_review.visible_to(org, namespace)
    with sequential_reads() if fresh else nullcontext():
        conflicted, proposed = await repo.count_review(
            org, namespace, scope=scope, visible_to=visible_to
        )
        split = await conflict_backlog(org, namespace, scope=scope, repo=repo) if backlog else None
    counts = (int(conflicted), int(proposed), split)
    hit = _count_cache.get(key)
    dropped = max(_counts_reset_at, _counts_dropped_at.get((org, namespace), 0))
    if ticket <= dropped or (hit is not None and hit[1] > ticket):
        return counts  # a decision came after this read began, or a newer read is cached
    _count_cache.put(key, (now, ticket, counts), started=now)
    return counts


async def conflict_backlog(
    org: str,
    namespace: str,
    *,
    scope: ReadFilters = WHOLE_NAMESPACE,
    repo: Any = None,
    ch: Any = None,
    op: str = "conflicts.list",
) -> dict[str, dict[str, int]] | None:
    """The conflicted rows by resolver state and source (`mentor.brief` reads it too); None
    when the read fails, noted under `op`."""
    from server.memory.store import conflicts as conflicts_repo

    try:
        if repo is not None:
            split: dict[str, dict[str, int]] = await repo.count_conflict_backlog(
                org, namespace, scope=scope
            )
            return split
        return await conflicts_repo.count_conflict_backlog(org, namespace, scope=scope, ch=ch)
    except Exception as e:  # noqa: BLE001 — the counts beside the split still answer
        degradations.partial(op, "backlog_unread", e)
        log.warning("conflicts backlog read failed for %s/%s: %s", org, namespace, e)
        return None


async def conflicted_count(org: str, namespace: str) -> int | None:
    """The live conflicted rows in the caller's read scope: the count the session primer's
    conflicts line and the Review queue badge read, cached per read scope for
    `memory_conflicts_count_ttl_s` in an entry of its own (theirs holds the backlog
    split too). None when it cannot be read, noted as `conflicted_unread`."""
    from server.memory.store import conflicts as conflicts_repo

    try:
        total, _, _ = await _review_counts_cached(conflicts_repo, org, namespace, request_scope())
    except Exception as e:  # noqa: BLE001 — memory.health answers without the count
        degradations.partial("memory.health", "conflicted_unread", e)
        log.warning("memory.health: conflicted count failed for %s/%s: %s", org, namespace, e)
        return None
    return total


async def handle_conflicts_list(
    input: ConflictsListInput,
) -> ConflictsListOutput:
    from server.memory.store import conflicts as conflicts_repo
    from server.memory.store import parse_memory_value

    scope = request_scope()
    if input.keys_only:
        # Keys for the cards' chips, no value column.
        keys = await conflicts_repo.conflicted_keys(input.org, input.namespace, scope=scope)
        return ConflictsListOutput(rows=[], keys=keys)
    if input.count_only:
        # The sidebar badge wants its numbers every minute from every open tab. One count per
        # (org, namespace) per `memory_conflicts_count_ttl_s` serves them all, and the count
        # reads no value column — reading the rows costs ~33 MB per tick on a large namespace.
        # The same read counts the pending proposals, so the Review queue badge is one request.
        total, proposals, backlog = await _review_counts_cached(
            conflicts_repo, input.org, input.namespace, scope, fresh=input.fresh, backlog=True
        )
        return ConflictsListOutput(
            rows=[],
            total=total,
            proposals=proposals,
            backlog=None if backlog is None else ConflictBacklog.model_validate(backlog),
        )
    rows = await conflicts_repo.list_conflicted(
        input.org,
        input.namespace,
        before_version=input.before_version,
        limit=input.limit + 1,
        scope=scope,
    )
    has_next = len(rows) > input.limit
    if has_next:
        rows = rows[: input.limit]
    # The cursor is the located page's, whichever of its rows are served.
    next_before = int(rows[-1]["version"]) if has_next else None
    out_rows = [
        _ConflictRow(
            memory_id=str(r["memory_id"]),
            memory_key=r["memory_key"],
            memory_type=r["memory_type"],
            value=parse_memory_value(r["value"]),
            version=int(r["version"]),
            pinned=bool(r["pinned"]),
            created_at=r["created_at"],
            conflict_with=[str(p) for p in r["conflict_with"]],
            conflict_with_hidden=bool(r.get("conflict_with_hidden")),
            content_sha256=_sha256(r["value"]) if r["value"] else "",
            sensitivity=r["sensitivity"],
            capture_origin=str(r.get("capture_origin") or ""),
        )
        for r in rows
        # A row that is not high and has no value: its located version was gone before
        # its value was read. The next read lists it at its head.
        if r["sensitivity"] == HIGH or r["value"] is not None
    ]
    project_rows(
        out_rows, _ConflictRow, input.fields, always=frozenset({"memory_key", "sensitivity"})
    )
    return ConflictsListOutput(rows=out_rows, next_before_version=next_before)


async def handle_conflicts_propose_revision(
    input: ConflictsProposeRevisionInput,
) -> ConflictsProposeRevisionOutput:
    """Return non-destructive revise/contract/allow suggestions."""

    from server.core.ch import get_client
    from server.memory.store import conflicts as conflicts_repo

    target = await conflicts_repo.lookup_target(input.org, input.namespace, input.memory_id)
    if target is None:
        return ConflictsProposeRevisionOutput(found=False)

    peer_ids = list(target.conflict_with)
    if input.peer_id:
        peer_ids = [p for p in peer_ids if p == input.peer_id]
    ids = [input.memory_id, *peer_ids]
    if not ids:
        return ConflictsProposeRevisionOutput(found=False)

    ch = get_client()
    params: dict[str, Any] = {
        "org": input.org,
        "ns": input.namespace,
        "ids": ids,
        "target": input.memory_id,
    }
    # The request's read scope binds these rows as it binds conflicts.list.
    in_scope = scope_and(request_scope(), params)
    rows = await ch.query_all(
        f"""
        -- `AS mid`, not `AS memory_id`: a same-name alias SHADOWS the column,
        -- so `memory_id IN {{ids:Array(UUID)}}` would compare the String alias
        -- against UUIDs and match nothing (see live_edges_for_path in
        -- server/code/store/index/edges.py).
        SELECT toString(memory_id) AS mid, memory_key, value,
               pinned, created_at
        FROM loom.memory FINAL
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND memory_id IN {{ids:Array(UUID)}}
          AND tombstoned_at IS NULL
          -- A high value is readable by key only, not as a revision suggestion.
          AND sensitivity != 'high'
          {in_scope}
        ORDER BY memory_id = {{target:UUID}} DESC, created_at DESC
        """,
        params=params,
    )
    if not rows:
        return ConflictsProposeRevisionOutput(found=False)

    from server.memory.store import parse_memory_value

    memories: list[_ConflictCandidateMemory] = []
    for i, r in enumerate(rows, start=1):
        value = parse_memory_value(r.get("value"))
        memories.append(
            _ConflictCandidateMemory(
                local_id=i,
                memory_id=str(r["mid"]),
                memory_key=str(r["memory_key"]),
                value=value,
                pinned=bool(r.get("pinned") or False),
                created_at=r["created_at"],
            )
        )

    target_mem = next((m for m in memories if m.memory_id == input.memory_id), None)
    if target_mem is None:
        # The target is high or outside the read scope: not found, whatever its peers are.
        return ConflictsProposeRevisionOutput(found=False)
    peer_mems = [m for m in memories if m.memory_id != target_mem.memory_id]
    peer_local_ids = [m.local_id for m in peer_mems]

    suggestions: list[_ConflictRevisionSuggestion] = []
    pinned_peers = [m for m in peer_mems if m.pinned]
    if target_mem.pinned and peer_mems:
        suggestions.append(
            _ConflictRevisionSuggestion(
                decision="revise",
                target_local_id=target_mem.local_id,
                peer_local_ids=peer_local_ids,
                rationale=(
                    "target memory is pinned, so treat it as authoritative "
                    "unless a reviewer says otherwise"
                ),
            )
        )
    elif pinned_peers:
        suggestions.append(
            _ConflictRevisionSuggestion(
                decision="contract",
                target_local_id=target_mem.local_id,
                peer_local_ids=[m.local_id for m in pinned_peers],
                rationale=(
                    "a conflicting peer is pinned, so contract the target "
                    "unless the reviewer confirms the target supersedes it"
                ),
            )
        )
    elif any(m.memory_key == target_mem.memory_key for m in peer_mems):
        suggestions.append(
            _ConflictRevisionSuggestion(
                decision="revise",
                target_local_id=target_mem.local_id,
                peer_local_ids=peer_local_ids,
                rationale=(
                    "same memory_key conflict; newest target should usually revise older peers"
                ),
            )
        )
    elif peer_mems:
        suggestions.append(
            _ConflictRevisionSuggestion(
                decision="allow",
                target_local_id=target_mem.local_id,
                peer_local_ids=peer_local_ids,
                rationale=(
                    "different memory_keys may be compatible distinctions; "
                    "reviewer should allow if both can coexist"
                ),
            )
        )

    return ConflictsProposeRevisionOutput(
        found=True,
        memories=memories,
        suggestions=suggestions,
    )


async def _head(input: ConflictsResolveInput, memory_id: str) -> Any:
    """A row's live head in the body's namespace, the only one a resolve reads or writes:
    a conflict is surfaced within one namespace, whose ADMIN or owning agent the transport
    admitted (`agents.owns`), and a namespace restored from another's snapshot keeps the
    memory ids. Read current, from the authority: the answer decides what is retired,
    and ClickHouse may not hold the Postgres authority's last write of the row yet."""
    import server.memory.store as memory_repo

    return await memory_repo.get_by_id(
        memory_id,
        org=input.org,
        namespace=input.namespace,
        fresh=True,
        strong=True,
        scope=WHOLE_NAMESPACE,
    )


def _awaits_decision(head: Any) -> bool:
    """The row is one side of an unresolved conflict: flagged `conflicted`, and not held
    for a proposal's review, which only `memory.proposal_decide` clears (the write fence
    refuses it here). A resolve decides no other target and writes no other peer."""
    from server.memory.domain.proposal_review import pending_review

    return str(getattr(head, "status", "") or "") == "conflicted" and not pending_review(head)


def _judge(head: Any, *, losing: frozenset[str]) -> bool:
    """`settle`'s `skip`, on the heads the write reads: a row that no longer awaits a
    decision leaves the write unmade, and a lock on a row it would retire refuses it
    (423), as it refuses `memory.delete`. An agent settles its own namespace with a
    writer's token, and a resolve must not retire for it what `memory.delete` refuses it."""
    from server.memory.domain import lock

    if not _awaits_decision(head):
        return True
    if str(head.memory_id) in losing:
        lock.assert_unlocked(head, "delete", op="conflicts.resolve")
    return False


def _named(target: Any) -> list[str]:
    """The peers a row names in `conflict_with`, flagged now or settled earlier."""
    return list(dict.fromkeys(str(p) for p in (target.conflict_with or []) if p))


async def _sides(
    input: ConflictsResolveInput, target: Any
) -> tuple[Any, dict[str, Any], list[str]] | None:
    """What a resolve acts on: `target`, the target's head as the handler read it (None
    when it is gone), the heads of the live peers it fans out to (every peer the target
    names, or the one in `peer_id`) and, of those peers, the ids flagged against the
    target: awaiting a decision and naming the target in their own `conflict_with`. None
    when there is nothing to decide: the target is gone or is outside an unresolved
    conflict, or the peer in `peer_id` is not named by it, is gone, or is not flagged
    against it. The peers are keyed by their heads' own ids, as the target's side is: a
    request may spell the target's id another way, and the write knows a row by the id
    it reads. A `peer_id` is matched as the target names it.

    An ordinary fact is not a resolve's to retire, and a proposal awaiting review is
    not a resolve's to serve. A row keeps its `conflict_with` once its conflict is
    settled, so a target names peers settled earlier beside the ones flagged now: a
    resolve writes the flagged ones and leaves the others as they are. A peer flagged
    only against other rows (a restatement names the value that replaced it, which names
    nothing back) is left as it is too: a resolve decides the target's conflict, never
    another.

    Refuses a writer who is not a person where the namespace requires independent
    review and the target or a peer it would write is shared."""
    if target is None or not _awaits_decision(target):
        return None
    own = str(target.memory_id)
    named = _named(target)
    if input.peer_id and input.peer_id not in named:
        # A stale or foreign peer id must not widen the resolve to every peer.
        return None
    heads = [await _head(input, p) for p in ([input.peer_id] if input.peer_id else named)]
    # A row is not its own peer, whatever its `conflict_with` says.
    peers = {str(h.memory_id): h for h in heads if h is not None and str(h.memory_id) != own}
    flagged = [p for p, head in peers.items() if _awaits_decision(head) and own in _named(head)]
    if input.peer_id and not flagged:
        return None
    if any(review_policy.shared_scope(head) for head in (target, *(peers[p] for p in flagged))):
        # Past the answer for an unknown target and before the write: where the
        # namespace requires independent review, a person settles a conflict whose
        # target or written peer is shared. The settlement passes the commit check.
        await refuse_non_person(input.org, input.namespace)
    return target, peers, flagged


async def handle_conflicts_resolve(input: ConflictsResolveInput) -> ConflictsResolveOutput:
    """Three decision paths settle a marked conflict:

    revise:   the chosen memory wins. Peers are superseded behind it, as the
              conflict resolver retires a row, so `superseded_by` names it.
    contract: the chosen memory is wrong. It becomes tombstoned;
              peers restored to active.
    allow:    both are legitimately distinct. Flip ALL back to active.

    Only rows that await a decision are written, in one write (`settle`): it reads
    every head current, a row that no longer awaits a decision leaves it unmade, a lock
    refuses the retirement (423), and the rows are committed together, over those heads.
    `allow` allowlists its pairs once that write is accepted.

    An `allow` whose `peer_id` the target does not name as a peer settles nothing: it
    is a decision that two definitions both apply (`definition_allow`), which checks
    the admin role itself and writes one allowlist row and no memory. A `confirm` is the
    same record of a disagreement, and takes only such a pair: it settles no marked
    conflict.
    """
    return await _resolve_conflict(input)


async def _resolve_conflict(
    input: ConflictsResolveInput,
    *,
    expected_sha256: dict[str, str] | None = None,
    write_fence_locked: set[str] | None = None,
    write_fence_protected: set[str] | None = None,
) -> ConflictsResolveOutput:
    """`conflicts.resolve`; with `expected_sha256` (bulk accept), only over those revisions,
    naming in `write_fence_protected` / `write_fence_locked` a head the fence refused."""
    from server.memory.store import conflicts as conflicts_repo

    now = naive_utc_now()
    reason = (input.reason or "")[:512]
    confirm = input.decision == "confirm"
    if confirm and not input.peer_id:
        raise ValidationError("a confirm names the other definition in peer_id")
    # An allow is recorded under the token's actor, whatever name the body carries.
    allow = input.decision == "allow"
    by = definition_allow.allowed_by() if allow else (input.resolved_by or "")[:128]
    audit_note = f"resolve:{input.decision}:{reason}:{by}"

    unresolved = ConflictsResolveOutput(
        resolved=False, decision=input.decision, affected_memory_ids=[]
    )
    target = await _head(input, input.memory_id)
    marked = target is not None and input.peer_id in _named(target)
    if confirm and marked:
        raise ValidationError(
            "the memory names peer_id in conflict_with: a marked conflict is settled "
            "with revise, contract or allow, and a confirm records nothing about it"
        )
    if (allow or confirm) and input.peer_id and target is not None and not marked:
        # The live target does not name this peer, so no conflict marks the pair: an
        # allow or a confirm of it is a decision about two definitions, and settles
        # nothing.
        decided = await definition_allow.decide_definitions(
            input, input.peer_id, now=now, decision="confirm" if confirm else "allow"
        )
        return decided or unresolved
    if confirm:
        return unresolved  # no live target: as for an unknown memory
    sides = await _sides(input, target)
    if sides is None:
        return unresolved
    target, peers, flagged = sides
    own = str(target.memory_id)  # as stored: the request may spell the id another way
    if input.decision == "revise":
        losing, kept = flagged, [own]
    elif input.decision == "contract":
        losing, kept = [own], flagged
    else:  # allow
        losing, kept = [], [own, *flagged]

    def skip(head: Any) -> bool:
        if expected_sha256 is not None:
            if head.pinned or str(head.sensitivity or "") == "high":
                if write_fence_protected is not None:
                    write_fence_protected.add(str(head.memory_id))
                return True
            if str(head.memory_id) in losing and _bulk_loser_is_locked(head, own):
                if write_fence_locked is not None:
                    write_fence_locked.add(str(head.memory_id))
                return True
        return _judge(head, losing=frozenset(losing))

    retired = await conflicts_repo.settle(
        input.org,
        namespace=input.namespace,
        retire=losing,
        activate=kept,
        audit_note=audit_note,
        when=now,
        superseded_by=own if input.decision == "revise" else "",
        skip=skip,
        expected_sha256=expected_sha256,
    )
    if retired is None:
        return unresolved  # a row left the conflict before the write read it
    # A superseded peer is a new version of a row that is not deleted: `memory.revised`,
    # whose receiver reads it back superseded. The rows a resolve keeps live change only
    # their status, as on memory.verify: no event.
    await webhooks.announce(
        [
            ("memory.revised" if input.decision == "revise" else "memory.tombstoned", row)
            for row in retired
        ]
    )
    affected = [*losing, *kept]

    # The badge's cached counts are stale now.
    forget_review_counts(input.org, input.namespace)
    if input.decision == "allow":
        # Record the pair in conflict_allowlist so check_on_commit skips it on future
        # writes; every live peer's, flagged or not. The pair follows the settlement: a
        # resolve that is unmade, refused or failed allowlists nothing, since a pair
        # hides the conflict from every later write. When this insert fails the rows are
        # active with no pair, and the next write that conflicts flags them again.
        await _allow_pairs(input, target, peers, now=now, by=by, reason=reason or audit_note)
    total: int | None = None
    if expected_sha256 is not None:
        # A bulk item: the bulk caller reads no per-item count.
        return ConflictsResolveOutput(
            resolved=True, decision=input.decision, affected_memory_ids=affected, resolved_at=now
        )
    try:
        # fresh reads with sequential consistency, so the count sees the writes above
        total, _, _ = await _review_counts_cached(
            conflicts_repo, input.org, input.namespace, request_scope(), fresh=True
        )
    except Exception as e:  # noqa: BLE001 — the count never fails an applied resolve
        degradations.partial("conflicts.resolve", "total_unread", e)
        log.warning("conflicts.resolve: conflicted count failed for %s: %s", input.memory_id, e)
    return ConflictsResolveOutput(
        resolved=True,
        decision=input.decision,
        affected_memory_ids=affected,
        resolved_at=now,
        total=total,
        ignored_args=definition_allow.unused_args(input),
    )


async def handle_conflicts_bulk_accept(
    input: ConflictsBulkAcceptInput,
) -> ConflictsBulkAcceptOutput:
    """Accept reviewed update suggestions, each on its own.

    Each item (`memory_id` supersedes `peer_id`) is applied as `conflicts.resolve` with
    `decision=revise`, only while both rows are the revisions the person reviewed and
    still flagged against each other.

    The decision is the person's: the Review queue offers the resolver's update verdicts,
    and a later verdict on the same revisions does not change what was accepted. The
    transport requires ADMIN on the named namespace. A second item for a pair already
    settled finds a row gone or unflagged and answers `stale`.
    """
    results: list[_ConflictBulkResult] = []
    for item in input.items:
        try:
            result = await _accept_bulk_item(input, item)
        except Exception as e:  # noqa: BLE001 — one item's failure must not stop the others
            from server.memory.store.pg_memory import AdmissionContendedError

            if review_policy.refused(e):
                # The rule's answer for this item, in its words: no failure of the call.
                results.append(_bulk_accept_result(item, "failed", review_policy.REVIEW_REQUIRED))
                continue
            degradations.partial("conflicts.bulk_accept", "item_unresolved", e)
            if isinstance(e, AdmissionContendedError):
                result = _bulk_accept_result(item, "stale", "A memory changed during acceptance")
            elif review_policy.unread(e):
                # `conflicts.resolve` answers 503 here. The items before this one are
                # written, so the call answers and the item says it can be sent again.
                result = _bulk_accept_result(item, "failed", review_policy.ITEM_RULE_UNREAD)
            else:
                log.warning("conflicts.bulk_accept: item failed for %s: %s", item.memory_id, e)
                result = _bulk_accept_result(item, "failed", "Item could not be resolved")
        results.append(result)
    return ConflictsBulkAcceptOutput(
        results=results,
        requested=len(results),
        resolved=sum(r.status == "resolved" for r in results),
        stale=sum(r.status == "stale" for r in results),
        failed=sum(r.status == "failed" for r in results),
    )


def _bulk_accept_result(
    item: Any, status: Literal["resolved", "stale", "failed"], reason: str = ""
) -> _ConflictBulkResult:
    return _ConflictBulkResult(
        memory_id=item.memory_id, peer_id=item.peer_id, status=status, reason=reason
    )


async def _accept_bulk_item(input: ConflictsBulkAcceptInput, item: Any) -> _ConflictBulkResult:
    from server.memory.app.provenance import writer_actor
    from server.observability import audit

    applied = await _resolve_reviewed_pair(input, item)
    if isinstance(applied, _ConflictBulkResult):
        return applied
    if not applied.resolved:
        return _bulk_accept_result(item, "stale", "Conflict is no longer open")
    await audit.emit(
        "memory.conflict_suggestion_accepted",
        org=input.org,
        namespace=input.namespace,
        actor=writer_actor("process:loom"),
        subject={
            "memory_id": item.memory_id,
            "peer_id": item.peer_id,
            "memory_sha256": item.memory_sha256,
            "peer_sha256": item.peer_sha256,
            "decision": "revise",
        },
    )
    return _bulk_accept_result(item, "resolved")


async def _resolve_reviewed_pair(
    input: ConflictsBulkAcceptInput, item: Any
) -> ConflictsResolveOutput | _ConflictBulkResult:
    import server.memory.store as memory_repo
    from server.memory.app import conflict_resolver as resolver
    from server.memory.app.provenance import writer_actor
    from server.memory.store import conflict_resolver as resolver_queue
    from server.memory.store.key_write_lock import key_write_locks, lock_name

    winner, loser = await _bulk_memory_pair(memory_repo, input, item)
    # A pair settled earlier left its loser superseded (a revise) or deleted, which reads
    # as None.
    if any(row is None or row.status == "superseded" for row in (winner, loser)):
        return _bulk_accept_result(item, "stale", "A memory is no longer live")
    # The resolver settles a pair under the same key locks.
    names = sorted(
        {resolver_queue.key_identity(winner), resolver_queue.key_identity(loser)},
        key=lambda key: lock_name(input.org, input.namespace, *key),
    )
    async with AsyncExitStack() as stack:
        for identity in names:
            await stack.enter_async_context(
                key_write_locks.hold(input.org, input.namespace, *identity)
            )
        winner, loser = await _bulk_memory_pair(memory_repo, input, item)
        if not _bulk_pair_is_current(winner, loser, item):
            return _bulk_accept_result(item, "stale", "Memory revision or conflict changed")
        if _bulk_pair_is_protected(winner, loser):
            return _bulk_accept_result(item, "failed", "A memory is protected from bulk acceptance")
        # The resolver's own order and standing checks: a pair it would not retire is a
        # person's to decide one at a time (`conflicts.resolve`).
        action = await resolver._ordered_pair_action(
            input.org, input.namespace, winner, loser, cr.RETIRE
        )
        if action is None:
            return _bulk_accept_result(item, "failed", "An Undo or erasure protects this pair")
        if action != cr.RETIRE or await resolver._outranked(
            input.org, input.namespace, winner, loser
        ):
            return _bulk_accept_result(
                item, "failed", "The resolver leaves this pair to a person's decision"
            )
        if await resolver_queue.under_erasure(input.org):
            return _bulk_accept_result(item, "failed", "An Undo or erasure protects this pair")
        write_fence_locked: set[str] = set()
        write_fence_protected: set[str] = set()
        resolved = await _resolve_conflict(
            ConflictsResolveInput(
                org=input.org,
                namespace=input.namespace,
                memory_id=item.memory_id,
                peer_id=item.peer_id,
                decision="revise",
                reason="resolver suggestion accepted",
                resolved_by=writer_actor(),
            ),
            expected_sha256={
                item.memory_id: item.memory_sha256,
                item.peer_id: item.peer_sha256,
            },
            write_fence_locked=write_fence_locked,
            write_fence_protected=write_fence_protected,
        )
        if write_fence_protected:
            return _bulk_accept_result(item, "failed", "A memory is protected from bulk acceptance")
        if write_fence_locked:
            return _bulk_accept_result(
                item,
                "failed",
                "A memory lock protects this pair from bulk acceptance",
            )
        return resolved


async def _bulk_memory_pair(
    repo: Any, input: ConflictsBulkAcceptInput, item: Any
) -> tuple[Any, Any]:
    return await asyncio.gather(
        repo.get_by_id(
            item.memory_id,
            org=input.org,
            namespace=input.namespace,
            scope=WHOLE_NAMESPACE,
            fresh=True,
            strong=True,
        ),
        repo.get_by_id(
            item.peer_id,
            org=input.org,
            namespace=input.namespace,
            scope=WHOLE_NAMESPACE,
            fresh=True,
            strong=True,
        ),
    )


def _bulk_pair_is_current(winner: Any, loser: Any, item: Any) -> bool:
    return (
        winner is not None
        and loser is not None
        and str(winner.content_sha256 or "") == item.memory_sha256
        and str(loser.content_sha256 or "") == item.peer_sha256
        and str(winner.status) == "conflicted"
        and str(loser.status) == "conflicted"
        and item.peer_id in {str(peer) for peer in winner.conflict_with}
        and item.memory_id in {str(peer) for peer in loser.conflict_with}
    )


def _bulk_pair_is_protected(winner: Any, loser: Any) -> bool:
    return any(row.pinned or str(row.sensitivity or "") == "high" for row in (winner, loser))


def _bulk_loser_is_locked(row: Any, winner_id: str) -> bool:
    """Recheck the losing head's deletion lock at the retirement write fence."""
    if str(row.memory_id) == winner_id:
        return False
    from server.memory.domain.lock import refuses_retirement

    return refuses_retirement(row)


async def _allow_pairs(
    input: ConflictsResolveInput,
    target: Any,
    peers: dict[str, Any],
    *,
    now: datetime,
    by: str,
    reason: str,
) -> None:
    """Allowlist the target's key against each live peer's: the conflict check skips the
    pair while both rows hold the text the resolve read. The keys and the texts are the
    ones on the heads the resolve read before its settle write, so an edit that lands
    after that read is judged again at its next write.

    A pair is recorded with the hash of each side's value, computed as the write check
    computes it, unless it stays an exception by key, which applies to any text: two
    `definition/` keys (a pair of those with hashes is the decision that two definitions
    both apply, which only that allow writes), a side labelled `high` (no digest of a
    sensitive value is kept), two peers under one key that hold different text, a live
    pair that holds no hash, or a live pair bound to other texts that one writer's rows
    still hold. One row serves every identity's rows under its two keys, so the second
    pair of texts allowed under one key pair makes it an exception by key until an
    administrator removes it. A peer that holds no claim (superseded or a duplicate) is
    left out, so a replaced text never turns the pair into an exception by key."""
    from server.memory.store import conflicts as conflicts_repo

    target_key = str(getattr(target, "memory_key", "") or "")
    wanted: dict[tuple[str, str], tuple[str, str] | None] = {}
    for head in peers.values():
        if str(getattr(head, "status", "") or "") not in _CLAIM_STATUSES:
            continue  # the value a later row replaced holds no claim
        peer_key = str(getattr(head, "memory_key", "") or "")
        if not target_key or not peer_key or peer_key == target_key:
            continue
        first, second = (target, head) if target_key < peer_key else (head, target)
        pair = (str(first.memory_key), str(second.memory_key))
        texts = (
            None if _by_key_only(first, second) else (_value_sha256(first), _value_sha256(second))
        )
        wanted[pair] = texts if wanted.get(pair, texts) == texts else None
    live = await conflicts_repo.allowlist_pairs(
        input.org, input.namespace, [pair for pair, texts in wanted.items() if texts is not None]
    )
    rows = []
    for (a, b), texts in wanted.items():
        kept = live.get((a, b))
        if texts is not None and kept is not None and kept != texts:
            # Rebound to the new texts only when no writer still holds the recorded ones.
            if not all(kept) or await _still_held(input, a, kept[0], b, kept[1]):
                texts = None
        rows.append(
            {
                "org": input.org,
                "namespace": input.namespace,
                "memory_key_a": a,
                "memory_key_b": b,
                "allowed_at": now,
                "allowed_by": by,
                "reason": reason,
                "tombstoned_at": None,
                # Named on every row: the insert takes its columns from the first.
                "content_sha256_a": texts[0] if texts else "",
                "content_sha256_b": texts[1] if texts else "",
            }
        )
    await conflicts_repo.allowlist_insert(rows)


def _by_key_only(first: Any, second: Any) -> bool:
    """Whether an allow of these two heads records no hash whatever its pair holds."""
    keys = (str(first.memory_key), str(second.memory_key))
    if all(key.startswith(DEFINITION_KEY_PREFIX) for key in keys):
        return True
    return HIGH in (getattr(first, "sensitivity", ""), getattr(second, "sensitivity", ""))


def _value_sha256(head: Any) -> str:
    """The hash of a head's value as `check_on_commit` hashes a written or a candidate
    value: computed from the value, never read from the row's stored hash column."""
    return _sha256(stored_value_text(head))


async def _still_held(
    input: ConflictsResolveInput, key_a: str, sha256_a: str, key_b: str, sha256_b: str
) -> bool:
    """Whether one writer's live rows under the two keys still hold the two texts a pair
    recorded. A probe that fails reads as held: the wider exception already granted
    stays, never a rebinding the server could not prove. Under ClickHouse the read is
    sequential, since a replica that has not applied an edit still holds the recorded
    text; under Postgres the heads answer, so an edit loom.memory has not received yet
    counts."""
    from server.memory.store import conflicts as conflicts_repo

    try:
        with sequential_reads():
            return await conflicts_repo.pair_still_held(
                input.org, input.namespace, key_a, sha256_a, key_b, sha256_b
            )
    except Exception as e:  # noqa: BLE001 — a failed probe must not fail an applied resolve
        degradations.partial("conflicts.resolve", "allowed_pair_unprobed", e)
        log.warning("conflicts.resolve: allowed pair probe failed: %s", type(e).__name__)
        return True


async def handle_conflicts_allowlist_list(
    input: ConflictsAllowlistListInput,
) -> ConflictsAllowlistListOutput:
    from server.memory.store import conflicts as conflicts_repo

    rows = await conflicts_repo.allowlist_list(
        input.org,
        input.namespace,
        limit=input.limit,
    )
    return ConflictsAllowlistListOutput(
        rows=[
            _AllowlistRow(
                memory_key_a=r["memory_key_a"],
                memory_key_b=r["memory_key_b"],
                allowed_at=r["allowed_at"],
                allowed_by=r["allowed_by"],
                reason=r["reason"],
                bound=bool(r["bound"]),
            )
            for r in rows
        ]
    )


async def handle_conflicts_allowlist_remove(
    input: ConflictsAllowlistRemoveInput,
) -> ConflictsAllowlistRemoveOutput:
    """Soft-delete an allow pair via tombstoned_at. Canonicalize the
    pair so callers can pass keys in any order — the stored row has
    (min, max) regardless."""
    from server.memory.store import conflicts as conflicts_repo

    a, b = (
        (input.memory_key_a, input.memory_key_b)
        if input.memory_key_a < input.memory_key_b
        else (input.memory_key_b, input.memory_key_a)
    )
    # Check existence first so we return removed=False rather than the
    # mutation silently no-op'ing.
    if not await conflicts_repo.allowlist_exists(
        input.org,
        input.namespace,
        a,
        b,
    ):
        return ConflictsAllowlistRemoveOutput(removed=False)
    now = naive_utc_now()
    audit_note = f"unallow:{(input.reason or '')[:256]}:{(input.removed_by or '')[:128]}"
    await conflicts_repo.allowlist_remove(
        input.org,
        input.namespace,
        a,
        b,
        audit_note,
        now,
    )
    return ConflictsAllowlistRemoveOutput(removed=True)
