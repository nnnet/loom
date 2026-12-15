"""learnings.{list, review} handlers."""

from __future__ import annotations

import contextlib
import json
from collections.abc import Callable, Iterator
from datetime import datetime
from typing import Any, Literal

from server.core import pg
from server.core.datetimes import naive_utc_now
from server.core.errors import ChecksRequiredError, PreconditionFailedError, ValidationError
from server.core.pg_lease import PublicationPending
from server.memory.api.models_crud import MemorySetInput
from server.memory.api.models_learnings import (
    LearningsListInput,
    LearningsListOutput,
    LearningsQualityInput,
    LearningsQualityOutput,
    LearningsQualityRow,
    LearningsReviewInput,
    LearningsReviewOutput,
    _LearningEntry,
)
from server.memory.api.models_lifecycle import MemoryPromoteInput
from server.memory.app import blacklist_guard, curator_draft_review
from server.memory.app.definition_queue import writing
from server.memory.app.learning_access import (
    private_candidates_visible,
    private_candidates_visible_in,
)
from server.memory.app.provenance import deciding_actor
from server.memory.app.review_routes import refuse_non_person
from server.memory.domain import assistant_rules, curator
from server.memory.domain.definitions import (
    CURATOR_DRAFT_KIND,
    DEFINITION_DRAFT_KINDS,
    PRIVATE_CANDIDATE_KINDS,
)
from server.memory.domain.memory_types import is_definition
from server.memory.store import learnings as learnings_repo
from server.memory.store import pg_learnings
from server.memory.store.rows import version_over
from server.observability.budget_shape import note_budget_shape


async def handle_learnings_list(
    input: LearningsListInput,
) -> LearningsListOutput:
    """Page through the review queue. Defaults to status='pending'."""

    status_filter = input.status or "pending"
    exclude = (
        ()
        if await private_candidates_visible(input.org, input.namespace)
        else PRIVATE_CANDIDATE_KINDS
    )
    rows = await learnings_repo.list_by_status(
        input.org,
        input.namespace,
        status_filter,
        limit=input.limit,
        source_kind=input.source_kind,
        exclude_source_kinds=exclude,
    )
    support = await _assistant_turn_support(input.org, input.namespace, rows)
    entries = []
    for r in rows:
        r = {**r, **support.get(str(r["candidate_id"]), {})}
        # What a reviewer accepts a draft by, and what the draft rests on. Its value
        # comes from the decode its hash is taken over.
        draft = r.get("source_kind") == CURATOR_DRAFT_KIND
        decision, fact_id = curator_draft_review.decided(r)
        if draft:
            proposed_value = curator_draft_review.value(r)
        else:
            try:
                proposed_value = json.loads(r["proposed_value"]) if r["proposed_value"] else None
            except (ValueError, TypeError):
                proposed_value = r["proposed_value"]
        entries.append(
            _LearningEntry(
                candidate_id=str(r["candidate_id"]),
                memory_key=r["memory_key"],
                memory_type=r["memory_type"],
                proposed_value=proposed_value,
                supporter_count=int(r["supporter_count"]),
                supporter_sessions=int(r.get("supporter_sessions") or 0),
                supporter_writers=int(r.get("supporter_writers") or 0),
                confidence_avg=float(r["confidence_avg"]),
                supporters=list(r["supporters"]),
                rationale=r["rationale"],
                source_kind=r.get("source_kind", "memory_supporters"),
                source_resource_id=str(r.get("source_resource_id") or ""),
                content_sha256=curator_draft_review.content_sha256(r) if draft else "",
                evidence=curator_draft_review.pointer(r) if draft else None,
                agent=str(r.get("agent") or ""),
                status=r["status"],
                proposed_at=r["proposed_at"],
                decided_at=r["decided_at"],
                decided_by=r["decided_by"],
                decision_reason=r["decision_reason"],
                decision=decision,
                memory_id=fact_id,
            )
        )
    return LearningsListOutput(rows=entries)


async def _assistant_turn_support(
    org: str, namespace: str, rows: list[dict[str, Any]]
) -> dict[str, dict[str, Any]]:
    """The support of each `assistant_turn` row, counted from
    loom.learnings_supporters: the headline count is distinct users, with the
    distinct sessions and writers beside it, the six-part supporter entries, and the earliest
    remaining supporter's quotes as the rationale (the candidate row holds none)."""
    by_id = {
        str(r["candidate_id"]): r
        for r in rows
        if r.get("source_kind") == assistant_rules.SOURCE_KIND
    }
    if not by_id:
        return {}
    stats = await learnings_repo.supporter_stats(org, namespace, list(by_id))
    out: dict[str, dict[str, Any]] = {}
    for s in stats:
        cid = str(s["candidate_id"])
        row = by_id[cid]
        prefix = f"{org}/{namespace}/{row.get('agent') or '-'}"
        out[cid] = {
            "supporter_count": int(s["users"]),
            "supporter_sessions": int(s["sessions"]),
            "supporter_writers": int(s["writers"]),
            "rationale": assistant_rules.rationale(str(s["asked"]), str(s["said"])),
            "confidence_avg": float(s["confidence"]),
            "supporters": [f"{prefix}/{u}/{sid}/{row['memory_key']}" for _, u, sid in s["pairs"]],
        }
    return out


async def handle_learnings_quality(
    input: LearningsQualityInput,
) -> LearningsQualityOutput:
    """Per-namespace approve-ratio rollup of the learnings queue.

    Scope: the namespaces the caller may read, as every org-wide rollup
    scopes them (`resolve_org_scope`: an org admin's view leaves out the
    restricted namespaces and collections it cannot read); a named namespace
    the transport gate has checked. Otherwise the panel leaks candidate
    counts and queue depths across the org's namespaces.
    """
    from server.auth.context import resolve_org_scope

    if pg.enabled():
        return await _quality_postgres(input)
    params: dict[str, Any] = {"org": input.org}
    where = "org = {org:String}"
    if input.namespace:
        where += " AND namespace = {ns:String}"
        params["ns"] = input.namespace
    else:
        scope = await resolve_org_scope(input.org)
        if not scope.accessible:
            return LearningsQualityOutput(rows=[])
        where += scope.where
        params.update(scope.params)
    if input.source_kind is not None:
        where += " AND source_kind = {sk:String}"
        params["sk"] = input.source_kind
    private_namespaces = None
    if input.source_kind is None or input.source_kind in PRIVATE_CANDIDATE_KINDS:
        private_namespaces = await _private_quality_namespaces(input, where, params)
    rows = await learnings_repo.quality_by_namespace(where, params, private_namespaces)
    return LearningsQualityOutput(
        rows=[
            LearningsQualityRow(
                namespace=str(r["namespace"]),
                pending=int(r["pending"]),
                promoted=int(r["promoted"]),
                rejected=int(r["rejected"]),
                approve_ratio=float(r["approve_ratio"]),
            )
            for r in rows
        ]
    )


async def _quality_postgres(input: LearningsQualityInput) -> LearningsQualityOutput:
    """`handle_learnings_quality` under the Postgres authority: the counts by namespace
    and by private kind (`pg_learnings.quality_counts`) of the namespaces the caller's
    scope admits. A member's scope admits exactly the names it lists, which are read
    alone; an every-namespace scope admits nearly the whole org, so the org is grouped
    first and the names it holds are filtered (`context.admitted`), an `org_wide`
    request. A private group is kept only in a namespace the caller administers."""
    from server.auth import context

    kind = input.source_kind
    if input.namespace:
        groups = await pg_learnings.quality_counts(input.org, [input.namespace], source_kind=kind)
    else:
        scope = await context.resolve_org_scope(input.org)
        if not scope.accessible:
            return LearningsQualityOutput(rows=[])
        if scope.names is not None:
            groups = await pg_learnings.quality_counts(input.org, scope.names, source_kind=kind)
        else:
            note_budget_shape("org_wide")
            groups = await pg_learnings.quality_counts(input.org, None, source_kind=kind)
            kept = set(await context.admitted(scope, [str(g["namespace"]) for g in groups]))
            groups = [g for g in groups if g["namespace"] in kept]
    private = sorted({str(g["namespace"]) for g in groups if g["private"]})
    visible = set(await _visible_private(input, private))
    counts: dict[str, list[int]] = {}
    for g in groups:
        if g["private"] and g["namespace"] not in visible:
            continue
        n = counts.setdefault(str(g["namespace"]), [0, 0, 0])
        for i, status in enumerate(("pending", "promoted", "rejected")):
            n[i] += int(g[status])
    rows = [
        LearningsQualityRow(
            namespace=ns,
            pending=pending,
            promoted=promoted,
            rejected=rejected,
            approve_ratio=promoted / (promoted + rejected) if promoted + rejected else 0.0,
        )
        for ns, (pending, promoted, rejected) in counts.items()
    ]
    return LearningsQualityOutput(rows=sorted(rows, key=lambda r: (-r.pending, r.namespace)))


async def _visible_private(input: LearningsQualityInput, names: list[str]) -> list[str]:
    """Those of `names` whose private counts the caller reads, as
    `_private_quality_namespaces` decides: every one with auth off and not required."""
    from server.auth.context import current_auth
    from server.settings import settings

    if not names:
        return []
    if current_auth() is None:
        return [] if settings.auth_actually_required() else names
    if input.namespace:
        return names if await private_candidates_visible(input.org, input.namespace) else []
    return await private_candidates_visible_in(input.org, names)


async def _private_quality_namespaces(
    input: LearningsQualityInput, where: str, params: dict[str, Any]
) -> list[str] | None:
    """Private counts enter the rollup only in namespaces this caller administers."""
    from server.auth.context import current_auth
    from server.settings import settings

    if current_auth() is None:
        return [] if settings.auth_actually_required() else None
    if input.namespace:
        return None if await private_candidates_visible(input.org, input.namespace) else []
    names = await learnings_repo.private_candidate_namespaces(where, params)
    return await private_candidates_visible_in(input.org, names)


async def handle_learnings_review(
    input: LearningsReviewInput,
) -> LearningsReviewOutput:
    """Flip a candidate's status. On 'promote', write it to `destination`, or
    when unset to knowledge for an `assistant_turn` rule and to memory
    otherwise: `loom.shared` through memory.promote for a supporters
    candidate, a new row through memory.set for the rest.

    Reviewing a candidate again with the decision it already holds is a
    no-op (returns the existing status); rejecting a promoted candidate marks
    it rejected and leaves what the promotion wrote (delete a knowledge
    promotion's `learning://<candidate_id>` document with knowledge.delete to
    stop serving it). A bot's rule whose last supporter was erased answers 404.

    A `curator_draft` is read and decided by the namespace's administrators only
    (404 below that). Promoting one needs a person signed in under their own name
    and `approved_sha256`, the `content_sha256` `learnings.list` served; it
    becomes the curator's namespace-wide fact with the reviewer as its `actor`.
    A service account may reject one. A decided draft takes no other decision.

    'rewrite' is for a `curator_draft` alone and needs what its promotion needs:
    `value`, the reviewer's own text, becomes their fact under the draft's key with
    the draft's citation, and the draft is closed as `rejected` with the fact's id
    in its reason. The draft's text is never served. The answer's `decision` says
    which of the three was made.
    """
    from fastapi import HTTPException

    if pg.enabled():
        # Before anything is published: the decided row stores the reason and one of the
        # two names (`_decided_by`).
        pg_learnings.require_storable(
            {"reason": input.reason, "approver": input.approver, "decided_by": deciding_actor()}
        )
    if input.reason.startswith(curator.REWRITTEN_PREFIX):
        # The prefix marks a rewritten draft: only a rewrite's own record begins with it.
        raise ValidationError(
            f"a reason cannot begin with {curator.REWRITTEN_PREFIX!r}: the review of a "
            "rewritten draft writes it"
        )
    if input.value and input.decision != "rewrite":
        raise ValidationError("`value` is the text of a rewrite; send it with `rewrite`")
    row = await learnings_repo.find_candidate(
        input.org,
        input.namespace,
        input.candidate_id,
    )
    if row is not None and row.get("source_kind") in PRIVATE_CANDIDATE_KINDS:
        if not await private_candidates_visible(input.org, input.namespace):
            raise HTTPException(status_code=404, detail={"code": "RESOURCE_NOT_FOUND"})
    if row is not None and input.decision == "promote":
        # Past the caller's reach on the candidate and before its claim: the candidate
        # stays pending, whatever the destination.
        await refuse_non_person(input.org, input.namespace)
    if row is not None and row.get("source_kind") in PRIVATE_CANDIDATE_KINDS:
        from server.core import leases
        from server.core.errors import OverloadedError

        claim = f"definition.review/{input.org}/{input.namespace}/{input.candidate_id}"
        async with leases.holding(claim, ttl_s=30) as held:
            if not held:
                raise OverloadedError("another reviewer is deciding this draft", retry_after_s=1)
            from server.memory.app.definition_review import require_draft_fleet

            if row.get("source_kind") == CURATOR_DRAFT_KIND:
                await curator_draft_review.require_fleet()
            else:
                await require_draft_fleet()
            row = await learnings_repo.find_candidate(
                input.org, input.namespace, input.candidate_id
            )
            if row is not None and row.get("proposed_value"):
                async with writing(
                    {**row, "org": input.org, "namespace": input.namespace}
                ) as uncertain:
                    return await _review(input, row, uncertain=uncertain)
            return await _review(input, row)
    return await _review(input, row)


async def _review(
    input: LearningsReviewInput,
    row: dict[str, Any] | None,
    *,
    uncertain: Callable[[bool], None] | None = None,
) -> LearningsReviewOutput:
    if row is not None and row.get("source_kind") in PRIVATE_CANDIDATE_KINDS:
        if not row.get("proposed_value"):
            row = None
    # A bot rule with no supporter left (blanked once decided, deleted once pending
    # by the erasure that took its last supporter): there is no rule left to review,
    # so it answers as a missing candidate does.
    agent_rule = False
    support: list[dict[str, Any]] = []
    if row is not None and row.get("source_kind") == assistant_rules.SOURCE_KIND:
        agent_rule = True
        support = await learnings_repo.supporter_stats(
            input.org, input.namespace, [str(row["candidate_id"])]
        )
        if not row.get("proposed_value") or not support:
            row = None
    if row is None:
        raise _not_found(input)

    now = naive_utc_now()
    target_status: Literal["promoted", "rejected"] = (
        "promoted" if input.decision == "promote" else "rejected"
    )
    draft = row.get("source_kind") == CURATOR_DRAFT_KIND
    if input.decision == "rewrite" and not draft:
        raise ValidationError("only a curator draft is rewritten")
    if draft:
        if input.decision != "reject":
            # Before the repeat's answer below: a promotion or a rewrite is a person's,
            # every time.
            await curator_draft_review.require_acceptance(input, row)
        if input.decision == "rewrite":
            curator_draft_review.require_rewrite(input, row)
        curator_draft_review.refuse_other_decision(input, row)
    if input.decision == "rewrite":
        return await _rewrite(input, row, now, uncertain)
    # The report an accepted draft answers, for the caller's resolve: the review reads
    # no report and resolves none.
    report_id = curator_draft_review.report_of(row) if input.decision == "promote" else ""

    if row["status"] == target_status:
        return LearningsReviewOutput(
            candidate_id=str(row["candidate_id"]),
            new_status=target_status,
            decision=target_status,
            promoted_to_shared=False,
            decided_at=now,
            report_id=report_id,
        )

    promoted_to_shared, knowledge_source_uri = False, None
    if input.decision == "promote":
        promoted_to_shared, knowledge_source_uri = await _promote(
            input, row, support, agent_rule=agent_rule, uncertain=uncertain
        )

    await _record(input, row, target_status, input.reason, now, uncertain)
    return LearningsReviewOutput(
        candidate_id=str(row["candidate_id"]),
        new_status=target_status,
        decision=target_status,
        promoted_to_shared=promoted_to_shared,
        promoted_to_knowledge=knowledge_source_uri is not None,
        knowledge_source_uri=knowledge_source_uri or "",
        decided_at=now,
        report_id=report_id,
    )


async def _record(
    input: LearningsReviewInput,
    row: dict[str, Any],
    status: Literal["promoted", "rejected"],
    reason: str,
    now: datetime,
    uncertain: Callable[[bool], None] | None,
) -> None:
    """Write the candidate's decided row, inside the writer fence a private review holds.

    ReplacingMergeTree(version): new status row; FINAL reads the latest, so every
    column is carried from the candidate — `seeded_from_*` keeps its conversation
    back-pointer (read by memory.lineage), and the support counts and proposal time
    stay what learnings.list and the lineage's candidate report."""
    if pg.enabled():
        await _decide(input, row, status, reason, now, uncertain)
        return
    private = row.get("source_kind") in PRIVATE_CANDIDATE_KINDS
    if uncertain is not None:
        uncertain(True)
    await learnings_repo.insert_row(
        {
            "candidate_id": str(row["candidate_id"]),
            "org": input.org,
            "namespace": input.namespace,
            "memory_key": row["memory_key"],
            "memory_type": row["memory_type"],
            "proposed_value": row["proposed_value"],
            "supporter_count": int(row.get("supporter_count") or 0),
            "confidence_avg": float(row.get("confidence_avg") or 0.0),
            "supporters": list(row["supporters"]),
            "rationale": row["rationale"],
            "source_kind": row.get("source_kind", "memory_supporters"),
            "source_resource_id": str(row.get("source_resource_id") or ""),
            "agent": str(row.get("agent") or ""),
            # A draft's pointer stays on its decided row, which a later pass reads.
            "evidence": str(row.get("evidence") or ""),
            "seeded_from_thread_id": row.get("seeded_from_thread_id"),
            "seeded_from_msg_id": row.get("seeded_from_msg_id"),
            "status": status,
            "proposed_at": row.get("proposed_at") if private else row.get("proposed_at") or now,
            "decided_at": now,
            "decided_by": _decided_by(input, row),
            "decision_reason": reason,
            "version": version_over(int(row.get("version") or 0)),
        }
    )
    if uncertain is not None:
        uncertain(False)


async def _decide(
    input: LearningsReviewInput,
    row: dict[str, Any],
    status: Literal["promoted", "rejected"],
    reason: str,
    now: datetime,
    uncertain: Callable[[bool], None] | None,
) -> None:
    """`_record` under the Postgres authority: the decision columns over the version the
    review read, never the text. A row an erasure deleted since answers 404, one that
    changed (blanked, scrubbed, decided by another review) is refused; neither wrote
    anything, nor did a wait for the lock past its bound, so the writer fence is let go
    at once. Only the commit, whose answer can be lost, leaves it to expire."""
    read = int(row.get("version") or 0)
    if uncertain is not None:
        uncertain(True)
    try:
        outcome = await pg_learnings.decide(
            input.org,
            input.namespace,
            str(row["candidate_id"]),
            read,
            status=status,
            decided_at=now,
            decided_by=_decided_by(input, row),
            reason=reason,
            version=version_over(read),
        )
    except pg_learnings.LearningsBusy:
        # The lock wait aborted the transaction before its write.
        if uncertain is not None:
            uncertain(False)
        raise
    if uncertain is not None:
        uncertain(False)
    if outcome == "gone":
        raise _not_found(input)
    if outcome == "changed":
        raise PreconditionFailedError(
            "the candidate changed while it was reviewed; list the queue again and review it"
        )


def _decided_by(input: LearningsReviewInput, row: dict[str, Any]) -> str:
    """The name a decided row records: the deciding person's for a private draft, the
    caller's `approver` otherwise."""
    if row.get("source_kind") in PRIVATE_CANDIDATE_KINDS:
        return deciding_actor() or "learnings-reviewer"
    return input.approver


def _not_found(input: LearningsReviewInput) -> Exception:
    from fastapi import HTTPException

    return HTTPException(
        status_code=404,
        detail={
            "code": "RESOURCE_NOT_FOUND",
            "message": f"candidate not found: {input.candidate_id}",
        },
    )


@contextlib.contextmanager
def _fenced(uncertain: Callable[[bool], None] | None) -> Iterator[None]:
    """Mark the writer fence (the org's, or under the Postgres authority the namespace's)
    uncertain around a draft's write to memory. A refusal raised before any insert
    releases the fence, and a write of unknown outcome leaves it to expire. `uncertain`
    is None for a candidate reviewed outside the fence."""
    from fastapi import HTTPException

    if uncertain is None:
        yield
        return
    uncertain(True)
    try:
        yield
    except (
        HTTPException,
        PreconditionFailedError,
        ValidationError,
        ChecksRequiredError,
    ) as refusal:
        # No insert is on its way: the writer fence is released now. Only a write of
        # unknown outcome leaves it to expire.
        if curator_draft_review.outcome_known(refusal):
            uncertain(False)
        raise
    uncertain(False)


async def _rewrite(
    input: LearningsReviewInput,
    row: dict[str, Any],
    now: datetime,
    uncertain: Callable[[bool], None] | None,
) -> LearningsReviewOutput:
    """Store the reviewer's own text as their fact under a curator draft's key, with the
    draft's citation, then close the draft as `rejected` with the reason that names the
    fact (`curator.rewritten_reason`): the draft's text is never served.

    A rewritten draft answers a repeat that sends the text its fact holds, and refuses
    any other. A rewrite that stopped after its write closes on the repeat, on the row
    that carries the draft's trace, with the text that row holds and not the repeat's
    (the draft's own text is refused first, in every state): one draft leaves
    one fact."""
    note_budget_shape("rewrite")
    assert uncertain is not None  # private reviews hold the evidence writer fence
    write = curator_draft_review.rewrite_fact(input.org, input.namespace, row, input.value)
    held = await curator_draft_review.head(write)
    fact_id = curator.rewritten_fact(row["status"], str(row.get("decision_reason") or ""))
    if fact_id:
        curator_draft_review.require_same_rewrite(fact_id, input.value, held)
    else:
        fact_id = curator_draft_review.left_by_review(write, row, held)
        if not fact_id:
            fact_id = await _write_rewrite(write, uncertain)
        await _record(input, row, "rejected", curator.rewritten_reason(fact_id), now, uncertain)
    return LearningsReviewOutput(
        candidate_id=str(row["candidate_id"]),
        new_status="rejected",
        decision="rewritten",
        memory_id=fact_id,
        decided_at=now,
        # The report the draft answers, as for a promotion: the fact can resolve it.
        report_id=curator_draft_review.report_of(row),
    )


async def _write_rewrite(write: MemorySetInput, uncertain: Callable[[bool], None]) -> str:
    """Send a rewrite's write as the reviewer and answer the id of the row it stored. A
    write that stored no row, because another row states the text, is refused. A write
    committed under the Postgres memory authority and published later names no row in
    its answer: its id is read from the key's head, which carries the draft's trace."""
    from server.memory.app.write import handle_memory_set
    from server.memory.domain.provenance import pipeline_actor

    with _fenced(uncertain):
        try:
            # The reviewer is the row's actor, as for a promotion (`deciding_actor`).
            with pipeline_actor(deciding_actor()):
                # 409 PRECONDITION_FAILED (a row now under the key) bubbles up.
                answer = await handle_memory_set(write)
        except PublicationPending:
            held = await curator_draft_review.head(write)
            if held is None or held.source_trace != write.source_trace:
                raise
            return str(held.memory_id)
        curator_draft_review.require_stored(answer)
        return answer.memory_id


async def _promote(
    input: LearningsReviewInput,
    row: dict[str, Any],
    support: list[dict[str, Any]],
    *,
    agent_rule: bool,
    uncertain: Callable[[bool], None] | None,
) -> tuple[bool, str | None]:
    """Write a promoted candidate to memory, knowledge, or both. Returns whether memory
    was written and the knowledge document's `source_uri` (None when none was written)."""
    private_definition = row.get("source_kind") in DEFINITION_DRAFT_KINDS
    curator_draft = row.get("source_kind") == CURATOR_DRAFT_KIND
    # A bot rule is promoted with the confidence the reviewer saw: the mean over
    # its supporters, not the filing session's own. Only the promotion reads it;
    # the status row keeps the candidate's own columns.
    promoted = {**row, "confidence_avg": float(support[0]["confidence"])} if support else row
    destination = input.destination or ("knowledge" if agent_rule else "memory")
    if agent_rule:
        # A pattern added after the rule was filed still refuses it, on every
        # destination: memory.set checks the blacklist, knowledge.upsert does not.
        await blacklist_guard.enforce_on_insert(
            org=input.org, namespace=input.namespace, value=str(_proposed_value(row))
        )
    wants_memory = destination in ("memory", "both")
    promoted_to_shared = False
    if private_definition:
        if destination != "memory":
            raise ValidationError("a definition draft is promoted only to memory")
        from server.memory.app.definition_review import promote_candidate

        assert uncertain is not None  # private reviews hold the evidence writer fence
        await promote_candidate(input.org, input.namespace, row, input.reason, uncertain=uncertain)
        promoted_to_shared = True
    if wants_memory and is_definition(row) and not private_definition:
        # A definition reaches memory only through memory.promote of its namespace-wide
        # row, which checks the approved hash.
        raise ValidationError(
            "a definition candidate is not promoted to memory by review: write the "
            "definition as the namespace-wide row and promote it with memory.promote"
        )
    if wants_memory and not private_definition:
        if curator_draft:
            assert uncertain is not None  # private reviews hold the evidence writer fence
        # Only a curator draft's promotion writes memory inside the fence.
        with _fenced(uncertain if curator_draft else None):
            # A refused write (a row now under a draft's key, a lock on it, the blacklist,
            # a pinned conflict, a text a deletion refuses or another row states) bubbles
            # up and the candidate stays pending.
            await _do_promote(input.org, input.namespace, promoted, input.approver, input.reason)
        promoted_to_shared = True
    if destination in ("knowledge", "both"):
        return promoted_to_shared, await _do_promote_to_knowledge(
            input.org, input.namespace, promoted, input.approver, input.reason
        )
    return promoted_to_shared, None


def _proposed_value(candidate_row: dict[str, Any]) -> Any:
    """The candidate's value: `proposed_value` is JSON-encoded, or a plain string."""
    raw_value = candidate_row["proposed_value"]
    try:
        return json.loads(raw_value) if isinstance(raw_value, str) else raw_value
    except (ValueError, TypeError):
        return raw_value


async def _do_promote(
    org: str,
    namespace: str,
    candidate_row: dict[str, Any],
    approver: str,
    reason: str,
) -> None:
    """Promote a candidate to a live memory.

    Three source flavors:
    - `memory_supporters`: an underlying loom.memory row already exists
      (multiple writers supported the same key) — route through
      `handle_memory_promote` so the institutional loom.shared row gets
      provenance + reversal window.
    - `conversation_seeder` (and any other no-source-memory path):
      there's no loom.memory row yet — the candidate WAS the proposal.
      Route through `handle_memory_set` so the row lands in loom.memory
      AND check_on_commit fires (enforces pinned-conflict reject + the
      semantic-conflict / canonical-merge / duplicate verdicts).
    - `assistant_turn` takes the same `handle_memory_set` path.
    """
    source_kind = candidate_row.get("source_kind") or "memory_supporters"

    if source_kind == "memory_supporters":
        await _promote_via_shared(org, namespace, candidate_row, approver, reason)
        return
    # Committed, published by the delivery worker: the decision is recorded as made.
    with contextlib.suppress(PublicationPending):
        await _promote_via_memory_set(org, namespace, candidate_row, approver, reason)


async def _promote_via_shared(
    org: str,
    namespace: str,
    candidate_row: dict[str, Any],
    approver: str,
    reason: str,
) -> None:
    """Supporters tuple points at an existing loom.memory row; promote it
    to loom.shared via handle_memory_promote."""
    from server.memory.app.promote import handle_memory_promote

    supporters = list(candidate_row["supporters"])
    if not supporters:
        raise RuntimeError(f"candidate {candidate_row['candidate_id']} has no supporters")
    latest = supporters[-1]
    parts = latest.split("/")
    if len(parts) != 6:
        raise RuntimeError(f"malformed supporter tuple: {latest!r}")
    _org, _ns, agent, user_id, session_id, memory_key = parts

    rationale = (
        f"reviewed-and-promoted by {approver}: {reason}"
        if reason
        else f"reviewed-and-promoted by {approver}"
    )

    promote_input = MemoryPromoteInput(
        org=org,
        namespace=namespace,
        agent=agent,
        user_id=user_id,
        session_id=session_id,
        memory_key=memory_key,
        target_key=candidate_row["memory_key"],
        rationale=rationale,
        approver=approver,
        reversible_for_days=7,
        # Thread candidate_id to loom.shared so memory.lineage resolves it
        # with match_confidence='exact' instead of a time-window match.
        promoted_from_candidate_id=str(candidate_row["candidate_id"]),
    )
    await handle_memory_promote(promote_input)


async def _promote_via_memory_set(
    org: str,
    namespace: str,
    candidate_row: dict[str, Any],
    approver: str,
    reason: str,
) -> None:
    """Seeder and bot-rule path: the candidate has no source memory yet. Write it
    as a new memory via handle_memory_set so check_on_commit enforces the same
    pinned-reject / dedup / canonical-merge verdicts a regular write would get. A
    seeder candidate lands under the approver's `user_id`, judged against that user's
    rows as any write naming its user is; a bot rule (`assistant_turn`) as its agent's
    namespace-wide row (`user_id` '-'), which reads bounded to one user do not serve,
    with the supporters' mean confidence. A curator's draft lands as the curator's
    namespace-wide row under the draft's key, only where no row is
    (`curator_draft_review.fact`), and once: a repeat that finds it written writes nothing.
    A write that stored no row, because another row states the text, is refused."""
    from server.memory.app.write import handle_memory_set
    from server.memory.domain.provenance import pipeline_actor

    if candidate_row.get("source_kind") == CURATOR_DRAFT_KIND:
        write = curator_draft_review.fact(org, namespace, candidate_row)
        if not await curator_draft_review.written(write):
            # The reviewer is the row's actor: the token's, else the single user deciding
            # from the HTTP op transport, whom no token names (`deciding_actor`).
            with pipeline_actor(deciding_actor()):
                # 409 PRECONDITION_FAILED (a row now under the key) bubbles up.
                curator_draft_review.require_stored(await handle_memory_set(write))
        return
    deserialized = _proposed_value(candidate_row)

    # In both cases the approver is the row's `actor`, stamped from the review's token.
    if candidate_row.get("source_kind") == assistant_rules.SOURCE_KIND:
        agent, user_id = str(candidate_row.get("agent") or "-"), "-"
        # The candidate, not one supporter's session, is where it came from.
        source_trace = f"learning:{candidate_row['candidate_id']}"
    else:
        # A seeder candidate, under the approver's user_id.
        agent, user_id = "-", approver or "-"
        # The originating conversation, so the row keeps a path back to its thread
        # once the candidate ages out.
        seeded_thread = candidate_row.get("seeded_from_thread_id")
        source_trace = f"conversation:{seeded_thread}" if seeded_thread else ""
    set_input = MemorySetInput(
        org=org,
        namespace=namespace,
        agent=agent,
        user_id=user_id,
        session_id="-",
        memory_key=candidate_row["memory_key"],
        memory_type=candidate_row.get("memory_type") or "semantic",
        value=deserialized,
        tags=[
            f"source-kind:{candidate_row.get('source_kind', '')}",
            f"candidate-id:{candidate_row['candidate_id']}",
        ],
        confidence=float(candidate_row.get("confidence_avg") or 1.0),
        source_trace=source_trace,
    )
    # 409 PINNED_CONFLICT bubbles up through learnings.review.
    await handle_memory_set(set_input)


async def _do_promote_to_knowledge(
    org: str,
    namespace: str,
    candidate_row: dict[str, Any],
    approver: str,
    reason: str,
) -> str:
    """Route a learnings candidate to the knowledge zone.

    source_uri is `learning://<candidate_id>` so an operator can find /
    delete the doc later via knowledge.delete. Returns the source_uri.
    """
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
    from server.knowledge.app.writes import handle_knowledge_upsert

    # Deserialize JSON-encoded proposed_value; pretty-print non-strings
    # so the chunker has readable content.
    deserialized = _proposed_value(candidate_row)
    if isinstance(deserialized, str):
        content = deserialized
    else:
        content = json.dumps(deserialized, indent=2, default=str)

    source_uri = f"learning://{candidate_row['candidate_id']}"
    title = candidate_row.get("memory_key", "") or "promoted-learning"
    source_kind = candidate_row.get("source_kind", "") or "memory_supporters"
    tags = ["promoted-from-learning", f"source-kind:{source_kind}"]
    # A bot's rule names its agent in a tag: context.pack, memory.stack, loom_search and
    # memory.ask serve it to that agent and to namespace-wide (`*`) reads
    # (assistant_rules.serves_agent); knowledge.search is not filtered by agent, and a bot
    # finds its own rules with knowledge.search(tags=["agent:<id>"]). The document's
    # author is the reviewer's identity, stamped from the review's token.
    agent = (
        str(candidate_row.get("agent") or "") if source_kind == assistant_rules.SOURCE_KIND else ""
    )
    # The agent '-' is every agent in the namespace, so it names no bot to tag.
    if agent and agent != "-":
        tags.append(f"agent:{agent}")
    # A model extracted a bot's rule from users' conversations, so it is not the reviewer's
    # own content: `derived` is the nearest class a knowledge write may declare.
    source_class = "derived" if source_kind == assistant_rules.SOURCE_KIND else None
    rationale = f"reviewed-and-promoted-to-knowledge by {approver}" + (
        f": {reason}" if reason else ""
    )

    request = KnowledgeUpsertInput(
        org=org,
        namespace=namespace,
        content=content,
        source_uri=source_uri,
        title=title,
        tags=tags,
        source_class=source_class,
        metadata={
            "promoted_from_candidate_id": str(candidate_row["candidate_id"]),
            "rationale": rationale,
        },
    )
    # Committed, published by the delivery worker: the decision is recorded as made.
    with contextlib.suppress(PublicationPending):
        await handle_knowledge_upsert(request, review_route="learnings.review")
    return source_uri


def learnings_review_audit_subject(input: LearningsReviewInput, response: Any) -> dict[str, Any]:
    from server.observability import audit

    return {**audit.input_subject(input), "approver": (deciding_actor() or "learnings-reviewer")}
