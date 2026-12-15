"""An admin's approved definition draft, through the ordinary write and promote paths."""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from typing import Any

import server.memory.store as memory_repo
from server.core import lease_writes
from server.core.ch import get_client
from server.core.datetimes import naive_utc_now
from server.core.errors import (
    ChecksRequiredError,
    OverloadedError,
    PreconditionFailedError,
    SensitiveDefinitionRefusedError,
    ValidationError,
)
from server.core.hashing import served_content_sha256
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_crud import MemorySetInput
from server.memory.api.models_lifecycle import MemoryPromoteInput
from server.memory.app import promote
from server.memory.app.sensitivity_level import decoded_text, detect_level
from server.memory.domain import definition_review as plan
from server.memory.domain.definition_check import sensitivity_lapse
from server.memory.domain.definitions import (
    CURATOR_DRAFT_KIND,
    definition_names,
    fold_name,
    writer_fence,
)
from server.memory.domain.delete_marks import correction_of
from server.memory.store import shared as shared_repo
from server.settings import settings

# The first build whose readers and erasure know private definition candidates.
DEFINITION_DRAFT_MIGRATION = 102


async def require_draft_fleet() -> None:
    from server.auth.machines import fleet_at

    if not await fleet_at(get_client(), DEFINITION_DRAFT_MIGRATION):
        raise OverloadedError(
            "not every replica supports private definition drafts; retry after the rollout",
            retry_after_s=30,
        )


async def preflight(org: str, namespace: str, key: str, value: Any) -> None:
    """The refusals a definition's publication makes before it writes: a value that is
    no definition, the namespace's ceiling, a name another shared definition holds, and
    a value that reads as sensitive."""
    names = definition_names(value)
    if names is None:
        raise ValidationError(
            "a definition's value is a JSON object with a non-empty string term and, "
            "optionally, a list of string aliases"
        )
    await promote._check_shared_definitions(org, namespace, names, key)
    graded = await detect_level(await decoded_text(value))
    if sensitivity_lapse("", graded) is not None:
        raise SensitiveDefinitionRefusedError(
            "a definition that reads as medium or high sensitivity is not promoted"
        )


async def shared_holds(org: str, namespace: str, key: str, content_sha256: str) -> bool:
    """Whether the shared layer serves, under `key`, a live definition whose value has
    the hash `content_sha256`. Read with sequential consistency."""
    copy = await shared_repo.fetch_shared(org, namespace, key, strong=True)
    if copy is None or copy["tombstoned_at"] is not None:
        return False
    return served_content_sha256(json.loads(copy["value"])) == content_sha256


async def promote_candidate(
    org: str,
    namespace: str,
    row: dict[str, Any],
    reason: str,
    *,
    uncertain: Callable[[bool], None],
) -> None:
    """Preflight routine refusals before writing; an interrupted promotion leaves a draft."""
    from server.memory.app.write import handle_memory_set

    await require_draft_fleet()
    value = json.loads(row["proposed_value"])
    shared = await shared_repo.shared_definitions(
        org, namespace, settings.memory_shared_definitions_max + 1
    )
    key = plan.target_key(value, row["memory_key"], shared)
    await preflight(org, namespace, key, value)
    identity = memory_repo.Identity(org=org, namespace=namespace, agent="-")
    head = await memory_repo.get_by_key(
        identity, key, scope=WHOLE_NAMESPACE, fresh=True, strong=True
    )
    copy = await shared_repo.fetch_shared(org, namespace, key, strong=True)
    shared_value = (
        json.loads(copy["value"]) if copy is not None and copy["tombstoned_at"] is None else None
    )
    selected = next((r for r in shared if r["memory_key"] == key), None)
    if selected is not None and (
        shared_value is None
        or fold_name(value["term"]) not in (definition_names(shared_value) or set())
    ):
        raise PreconditionFailedError("the shared definition changed while planning this review")
    if plan.write_needed(head, shared_value, value, now=naive_utc_now()):
        uncertain(True)
        try:
            await handle_memory_set(
                MemorySetInput(
                    org=org,
                    namespace=namespace,
                    agent="-",
                    memory_key=key,
                    memory_type="definition",
                    tags=[f"candidate-id:{row['candidate_id']}"],
                    value=value,
                    clear_expiry=True,
                    source_class="derived",
                    source_trace=f"learning:{row['candidate_id']}",
                    source_resource_id=str(row.get("source_resource_id") or ""),
                    if_match_sha256=(
                        served_content_sha256(head.value) if head is not None else "absent"
                    ),
                )
            )
        except ChecksRequiredError:
            # A required suite refuses before any insert: nothing is on its way, the
            # draft stays pending and the writer fence is released now.
            uncertain(False)
            raise
        uncertain(False)
    uncertain(True)
    try:
        result = await promote.handle_memory_promote(
            MemoryPromoteInput(
                org=org,
                namespace=namespace,
                agent="-",
                memory_key=key,
                approved_sha256=served_content_sha256(value),
                rationale=reason,
            ),
            reviewed_candidate_id=str(row["candidate_id"]),
        )
    except ChecksRequiredError:
        # A required suite refuses the shared row before its fence and any insert: the
        # draft stays pending and the writer fence is released now.
        uncertain(False)
        raise
    uncertain(False)

    from server.memory.app.provenance import writer_actor
    from server.observability import audit

    await audit.emit(
        "memory.promote",
        org=org,
        namespace=namespace,
        actor=writer_actor("learnings-reviewer"),
        request_id=result.promotion_event,
        subject={
            "memory_key": key,
            "promotion_event": result.promotion_event,
            "promoted_from_candidate_id": str(row["candidate_id"]),
            "approved_sha256": served_content_sha256(value),
        },
    )


async def _scrub(org: str, namespace: str, cid: str) -> None:
    """Blank one private candidate, serially with its review decision. Under the Postgres
    authority the blank is one statement under the org's definition lock, so it takes no
    writer fence; the review claim still keeps it from running between a review's read
    and its publication."""
    from server.core import leases, pg
    from server.memory.store import learnings

    async with leases.holding(f"definition.review/{org}/{namespace}/{cid}", ttl_s=30) as held:
        if not held:
            raise OverloadedError("a draft is being reviewed; retry redaction", retry_after_s=1)
        if pg.enabled():
            await learnings.scrub_private_candidate(org, namespace, cid)
            return
        async with lease_writes.fenced(writer_fence(org)) as uncertain:
            uncertain(True)
            await learnings.scrub_private_candidate(org, namespace, cid)
            uncertain(False)


async def redact_candidates(org: str, target: Any, head: Any, copies: Sequence[int] = ()) -> None:
    """Scrub private drafts of the redacted text, serially with their review decisions.
    `copies` are the later versions of the key the redaction scrubbed with `target`.

    A definition's drafts are found by the text's hash or the row's `candidate-id:` tag.
    The fact an accepted curator draft became names its candidate in its `source_trace`
    under any key, so that candidate is read by id and no page is scanned."""
    from server.core.ch import set_query_tag
    from server.memory.app import curator_draft_review
    from server.memory.store import learnings

    if head is not None and head.content_sha256 == target.content_sha256:
        return
    # A version an accepted plan published, the named one or a copy scrubbed with it:
    # the plan item holds the same text.
    traces = {target.source_trace}
    for copy in copies:
        set_query_tag("memory.redact.candidates")
        held = await memory_repo.find_history_target(org, target.memory_id, copy)
        traces.add(held.source_trace if held is not None else "")
    for trace in sorted(traces):
        published = correction_of(trace)
        if published is not None:
            from server.knowledge.app import corrections

            await corrections.redact_item(org, target.namespace, *published, target.content_sha256)
    drafted = curator_draft_review.candidate_of(target.agent, target.source_trace)
    if drafted:
        set_query_tag("memory.redact.candidates")
        candidate = await learnings.find_candidate(org, target.namespace, drafted)
        if candidate is not None and candidate.get("source_kind") == CURATOR_DRAFT_KIND:
            await _scrub(org, target.namespace, drafted)
        return
    if (target.agent, target.user_id, target.session_id) != (
        "-",
        "-",
        "-",
    ) or not target.memory_key.startswith("definition/"):
        return
    tagged = {t.removeprefix("candidate-id:") for t in target.tags if t.startswith("candidate-id:")}
    after = ""
    while True:
        set_query_tag("memory.redact.candidates")
        rows = await learnings.private_candidates_after(org, target.namespace, after)
        if not rows:
            return
        for row in rows:
            cid = row["candidate_id"]
            try:
                matches = (
                    served_content_sha256(json.loads(row["proposed_value"]))
                    == target.content_sha256
                )
            except (ValueError, TypeError):
                matches = False
            if not matches and cid not in tagged:
                continue
            await _scrub(org, target.namespace, cid)
        after = rows[-1]["candidate_id"]
