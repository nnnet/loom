"""Decision client — decisions as first-class records.

d = await agent.decision.record(
    category="deploy", scenario="Roll back or hotfix the 26.5 image?",
    reasoning="Rollback is 2 minutes; the fix is untested.", outcome="rollback",
    alternatives=["hotfix forward", "wait for the nightly"], confidence=0.8,
    caused_by=["ci:flaky-runner"], run_id=run["run_id"],
)
prior = await agent.decision.precedents("rollback vs hotfix on a bad image", category="deploy")
chain = await agent.decision.chain(d["memory_key"])
await agent.decision.outcome(d["memory_key"], "rollback took 90s; no user impact", success=True)
await agent.decision.review(memory_id, "confirm", if_match_sha256=content_sha256)
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal

from loom.memory import SourceClass
from loom.run import current_run_id

if TYPE_CHECKING:
    from loom.agent import Agent


class DecisionClient:
    def __init__(self, agent: Agent) -> None:
        self._agent = agent

    async def record(
        self,
        *,
        category: str,
        scenario: str,
        reasoning: str,
        outcome: str,
        alternatives: Sequence[str] | None = None,
        confidence: float = 0.0,
        stage: Literal["decided", "proposed"] = "decided",
        decision_maker: str = "",
        caused_by: Sequence[str] | None = None,
        influenced_by: Sequence[str] | None = None,
        depends_on: Sequence[str] | None = None,
        tags: Sequence[str] | None = None,
        run_id: str | None = None,
        session_id: str | None = None,
        user_id: str | None = None,
        valid_at: datetime | None = None,
        files: Sequence[str] | None = None,
        source_resource_id: str = "",
        source_class: SourceClass | None = None,
        answered_via: str = "",
    ) -> dict[str, Any]:
        """Returns {memory_key, record_id, superseded_prior, edges_written,
        depends_on_linked, depends_on_unknown, upstream_not_live, watches_upstream,
        notes_settled, answered_via, addressed_to, ignored_args, next}.

        `caused_by` and `influenced_by`: what prompted or shaped the decision; never
        flagged. `depends_on`: memory keys of facts that must stay true for the decision
        to hold; each becomes a `depends_on` edge, and when one of those memories
        changes, reads of the decision say so. Naming a key again writes its edge again,
        which settles its note for every row at the decision's key (listed in
        `notes_settled`). Check `depends_on_unknown` for typos.
        `stage`: "proposed" for an option put forward and not yet chosen or built;
        its statement reads "Proposed ..." instead of "Decided ...".
        `files`: the repo files this decision governs; `memory.for_file` serves it
        before an edit of them. `source_resource_id`: the document, file or URL the
        decision was taken from. `source_class`: "derived", "external" or
        "imported" to declare where it came from; a request may only downgrade.
        `answered_via`: "in_session" for a question the run's person answered in the
        session, with `run_id` naming a run of that person; the server stores it only
        then, and otherwise names it in `ignored_args` and stores how the call came.
        """
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "agent": self._agent.agent,
            "category": category,
            "scenario": scenario,
            "reasoning": reasoning,
            "outcome": outcome,
            "alternatives": list(alternatives or []),
            "confidence": confidence,
            "decision_maker": decision_maker,
            "caused_by": list(caused_by or []),
            "influenced_by": list(influenced_by or []),
            "tags": list(tags or []),
        }
        if depends_on:
            payload["depends_on"] = list(depends_on)
        if stage != "decided":
            payload["stage"] = stage
        if run_id or current_run_id():
            payload["run_id"] = run_id or current_run_id()
        if session_id is not None:
            payload["session_id"] = session_id
        if user_id is not None:
            payload["user_id"] = user_id
        if valid_at is not None:
            payload["valid_at"] = valid_at.isoformat()
        if isinstance(files, str):
            raise TypeError("files takes a list of paths, not one string")
        if files is not None:
            payload["files"] = list(files)
        if source_resource_id:
            payload["source_resource_id"] = source_resource_id
        if source_class is not None:
            payload["source_class"] = source_class
        if answered_via:
            payload["answered_via"] = answered_via
        return await self._agent.transport.post("/v1/decision.record", payload)

    async def precedents(
        self,
        query: str,
        *,
        category: str = "",
        top_k: int = 5,
        with_outcome_only: bool = False,
        namespaces: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Returns {precedents: [DecisionRow...], embedding_model}; each row names its
        `namespace`. `namespaces`: other namespaces you can read to search too, up to 10;
        `top_k` counts the precedents of all of them. A server that searches only the
        agent's namespace raises `NotAppliedError`."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "agent": "*",
            "query": query,
            "category": category,
            "top_k": top_k,
            "with_outcome_only": with_outcome_only,
        }
        if isinstance(namespaces, str):
            raise TypeError("namespaces takes a list of namespaces, not one string")
        if namespaces:
            payload["namespaces"] = list(namespaces)
        return await self._agent.transport.post("/v1/decision.precedents", payload)

    async def chain(
        self,
        memory_key: str,
        *,
        direction: Literal["upstream", "downstream", "both"] = "both",
        max_hops: int = 3,
    ) -> dict[str, Any]:
        return await self._agent.transport.post(
            "/v1/decision.chain",
            {
                "org": self._agent.org,
                "namespace": self._agent.namespace,
                "memory_key": memory_key,
                "direction": direction,
                "max_hops": max_hops,
            },
        )

    async def outcome(
        self,
        memory_key: str,
        realized_outcome: str,
        *,
        success: bool | None = None,
    ) -> dict[str, Any]:
        """Returns {memory_key, updated, memories_credited}."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "memory_key": memory_key,
            "realized_outcome": realized_outcome,
        }
        if success is not None:
            payload["success"] = success
        return await self._agent.transport.post("/v1/decision.outcome", payload)

    async def review(
        self,
        memory_id: str,
        action: Literal["confirm", "withdraw"],
        *,
        if_match_sha256: str = "",
        note: str = "",
    ) -> dict[str, Any]:
        """Confirm the decision `memory_id`, or withdraw your own confirmation of it. The
        decision is found by its id in whichever namespace you read that holds it; the
        agent's namespace is only where you work. Only a person confirms; a service
        account's confirm is recorded as checked by a process. A confirm names the
        `content_sha256` you read (`memory.get_by_id`) in `if_match_sha256` and is refused
        with 409 when the text changed since. Writers of the decision's namespace confirm
        any decision; a person whose verified email is on the meeting's or Slack
        conversation's participant list confirms with read access. `note`: up to 500
        characters, kept on the record.

        Returns {changed, memory_id, namespace, version, content_sha256, status,
        confirmation, review_id, actor, check_flags_reviewed, sha256_before,
        participant}; `changed` is false for a repeat, which writes no record, and
        `actor` is who the record names."""
        if action not in ("confirm", "withdraw"):
            raise ValueError(f"action is 'confirm' or 'withdraw', not {action!r}")
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "memory_id": memory_id,
            "action": action,
        }
        if if_match_sha256:
            payload["if_match_sha256"] = if_match_sha256
        if note:
            payload["note"] = note
        return await self._agent.transport.post("/v1/decision.review", payload)
