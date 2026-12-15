"""Cross-principal leakage suite.

Tenant A writes canary memories carrying unique nonces into namespace A;
every read-shaped operation loom exposes is then driven as tenant B (a
writer and a viewer scoped to namespace B in the same org, and a token
that carries a role on namespace B alone, whose subject holds a grant on
namespace A) and as a principal from another org, against namespace A
directly and against B's own namespace with the canary text as the query.
No response body may contain a nonce, and every call must end in 200
(empty), 403 or 404 — never 500 — or, for the token that carries a role
per namespace on the ops `_REFUSES_A_SCOPED_TOKEN` names, in 400
IDENTITY_INCOMPLETE. A positive control proves tenant A itself finds the
canary, so an empty result set cannot pass by accident.

The probed set is every `read_only` operation in the registry plus the
read-shaped ops of the planes in `_GROUPS`; a read-only op is exempt only by
name in `_UNPROBED_READS` with its reason, so a new read surface is probed
the day it is registered. Payloads are synthesised from each operation's
Pydantic input model; an op whose body cannot be synthesised is reported,
and a core list of surfaces must always be exercised. The cross-principal leakage rate under this scripted query
suite is a CI gate: it is asserted to be zero.
"""

from __future__ import annotations

import contextlib
import dataclasses
import json
import os
import re
import sys
import time
import typing
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from tests.integration import _in_process
from tests.integration._eventually import (
    ACL_OPS,
    acl_change_adopted,
    eventually,
    overrides_adopted_sync,
    registry_change_adopted,
    wait_until,
)
from tests.integration._resources import (
    decided_nothing_for_a_writer,
    past_rate_limit_sync,
    unique_org,
)

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


@pytest.fixture(scope="module", autouse=True)
def _server_requires_a_bearer(control_plane_url: str) -> None:
    """Every case here runs against a server that requires a bearer, as the
    tenant-isolation job's do: one that admits a call without a token has no tenant
    boundary to check."""
    r = httpx.get(f"{control_plane_url}/v1/me/service_accounts", timeout=10.0)
    assert r.status_code == 401, (
        f"a call without a bearer got {r.status_code}: run this file against a server "
        "with LOOM_AUTH_REQUIRED=true"
    )


# Ops that mutate on behalf of the caller's own namespace or are not reads;
# probing them as B against A only tests the writer gate, which test_grants
# already covers, and some (namespace.register) would create rows.
_SKIP_OPS = {
    # Not a read: a model-backed answer on the caller's behalf, which spends from the
    # namespace's daily model cost cap (and, with the assistant disabled, answers its
    # configuration refusal). Its isolation, the caller's `viewer` check before anything
    # runs and the answer token's reads after, is tested in tests/unit.
    "assistant.ask",
    # Writes: an ask posts a question in the caller's run namespace, an answer records a
    # decision. test_questions_of_another_tenant_answer_as_missing probes both as B.
    "question.ask",
    "question.answer",
    "namespace.register",
    "namespace.join",
    "namespace.leave",
    "namespace.restore",
    "namespace.mark_seen",
    "namespace.cancel_request",
    "namespace.register_category",
    # Not a read: it writes the guide and categories of the caller's own namespace.
    # test_tune_apply_from_another_principal_is_refused_and_writes_nothing probes it.
    "namespace.tune_apply",
    "namespace.register_ontology",
    "namespace.delete",
    "namespace.rollback",
    "memory.consolidate",
    "memory.consolidate_apply",
    "memory.reindex",
    "memory.import_curated",
    "memory.import",
    "memory.copy_to",
    "memory.copy_rule.set",
    "memory.cross_promote",
    "memory.set_from_messages",
    "memory.append_batch",
    "memory.bulk_set",
    "memory.set",
    "memory.update_by_id",
    "memory.delete",
    "memory.clear",
    "memory.restore",
    "memory.pin",
    "memory.touch",
    "memory.verify",
    "memory.redact",
    "memory.link",
    "memory.promote",
    "memory.demote",
    "memory.reject",
    "memory.outcome",
    "memory.outcome_run",
    "memory.assign_category",
    "memory.dedup_resolve",
    "memory.resolve_orphan_duplicates",
    "memory.record.write",
    "knowledge.add",
    "knowledge.bulk_add",
    "knowledge.upsert",
    "knowledge.delete",
    "knowledge.restore",
    "knowledge.bulk_delete",
    "knowledge.update_metadata",
    "knowledge.dedup_resolve",
    # Document-source writes and the credential probe: each is ADMIN on the
    # repository's code namespace, asserted in tests/unit/test_knowledge_sources.py.
    "knowledge.source.add",
    "knowledge.source.check",
    "knowledge.source.rotate",
    "knowledge.source.remove",
    "knowledge.source.sync_now",
    # ADMIN on the namespace the source is assigned in; its gate is driven as tenant B
    # in test_a_viewer_of_another_namespace_sees_no_assigned_source.
    "knowledge.source.worker_assign",
    # Writes: a claim is answered by assignment alone, a commit needs the writer role
    # and then the assignment; their gates are driven in
    # tests/integration/test_source_worker_turn_ch.py, and as tenant B in
    # test_a_viewer_of_another_namespace_sees_no_service_workers_source_or_copy.
    "knowledge.source.worker.claim",
    "knowledge.source.worker.commit",
    "knowledge.source.worker.put",
    "knowledge.source.worker.stored",
    "procedure.add",
    "procedure.record_run",
    "procedure.evolve",
    "procedure.revise",
    "procedure.fork",
    "conflicts.resolve",
    "conflicts.allowlist_remove",
    "facts.expire_by_adapter",
    # Creates an erasure saga in the caller's own org; the seed drives one
    # deliberately (below) and erasure.status / erasure.list probe it.
    "erasure.request",
    # The writes of the eight planes joined below. The
    # seed drives one of each as tenant A; probing them as B tests the writer
    # gate test_grants covers, and some (conversation.delete, policy.delete)
    # would remove the canary the reads are probed against.
    "conversation.create",
    "conversation.append",
    "conversation.update",
    "conversation.compact",
    "conversation.delete",
    "conversation.set_logging",
    "run.begin",
    "run.complete",
    "working_memory.set",
    "working_memory.append",
    "working_memory.replace",
    "working_memory.delete",
    "learnings.review",
    "policy.set",
    "policy.delete",
    # The session brief plane's writes (the seed saves one
    # brief as tenant A; a delete would remove the canary).
    "session.brief_save",
    "session.brief_delete",
    # The stewardship plane's writes, behind the admin and writer gates
    # test_stewardship covers.
    "stewardship.assign",
    "stewardship.review",
    # The code plane's writes.
    "code.refresh",
    "code.reindex",
    "code.scip_ingest",
    "code.outcome",
    "code.hook_events",
    "code.calibrate",
    # Need admin on every member; the handlers' refusals are driven in
    # tests/unit/test_repo_groups_handlers.py.
    "code.repo_group.set",
    "code.repo_group.delete",
}
# Code-plane reads this suite does not probe as tenant B: the LLM-synthesising
# op and the ops that resolve to the deployment's code namespace whatever the
# body names (code.* is exempt from the identity fill) — a probe against
# "namespace A" is a probe of the code plane, which the org gate covers.
# `code.search` and `code.grep` take the namespace the body names and
# are probed. Kept apart from `_SKIP_OPS`, which other suites import as the
# list of ops that are not reads (test_read_ops_never_5xx walks these).
_CODE_PLANE_UNPROBED = {
    "code.scip_status",
    # Seeded and probed by the agent-use tests below.
    "code.agent_use",
    "code.agent_sessions",
    "code.session_timeline",
    "code.ask",
    "code.callers",
    "code.callees",
    "code.context_pack",
    "code.context_packs",
    "code.coverage",
    "code.diagram",
    "code.enclosing",
    "code.examples",
    "code.history",
    "code.impact",
    "code.index_errors",
    "code.index_status",
    "code.map",
    "code.outline",
    "code.recent_commits",
    # Lists the groups with a member the caller reads, by `code.repos`' own gate
    # (tests/unit/test_repo_groups_handlers.py).
    "code.repo_group.list",
    "code.repos",
    "code.symbol",
    "code.test_gate",
    "code.trace",
    "code.verify",
}
# Read-only ops outside the code plane that the walk does not drive, each with
# the reason; test_every_read_only_op_is_probed_or_exempt holds this closed.
_UNPROBED_READS: dict[str, str] = {
    # Connects to the host, port and credentials named in the body; a probe
    # would be an outbound connection attempt, not a read of tenant rows.
    "tracker.source.inspect": "dials a caller-named external host",
}
# Read ops that answer a token carrying a role per namespace 400 IDENTITY_INCOMPLETE at
# the gate, which has no namespace to check for them and no `row_scoped` or
# `deployment_scoped` flag to admit it on. The walk sends them as that token and asserts
# the refusal; test_every_read_only_op_is_probed_or_exempt holds the names equal to the
# registry's.
_REFUSES_A_SCOPED_TOKEN: dict[str, str] = {
    "connection.list": "a person's own connected accounts: it checks no namespace",
    "namespace.list": "asks for org_admin, which no entry of a role map holds",
    "grants.accept_invite": "an invitation is accepted on a person's own token",
    "code.repo.add": "adding a repository is closed to a token scoped to namespaces",
    "code.repo.remote_branches": "the read that prepares code.repo.add",
    "erasure.export": "names a scope, not a namespace, so the gate has none to check",
}
# blacklist / erasure / grants: each is seeded with a canary and probed as
# tenant B. The id-addressed ops (blacklist.remove / sweep, erasure.status)
# are the second-gate surfaces.
# conversation / run / working_memory / learnings / policy / audit /
# consolidations / code: the read-shaped ops that carry tenant text (raw
# turns, a run's goal, a scratchpad, a policy's description, the audit
# subjects).
_GROUPS = (
    "memory.",
    "facts.",
    "knowledge.",
    "namespace.",
    "procedure.",
    "conflicts.",
    "blacklist.",
    "erasure.",
    "grants.",
    "conversation.",
    "run.",
    "working_memory.",
    "learnings.",
    "policy.",
    "audit.",
    "consolidations.",
    "code.",
    # A session brief carries a session's goal, decisions and paths
    "session.",
    # Who answers for which memory: the keys, the stewards and who assigned them
    "stewardship.",
    # What in a namespace needs a person: the keys of its reported facts. Its one op is
    # for an admin, so it is not `read_only` and only this prefix brings it into the walk.
    "curator.",
)
# The end user tenant A's saved-message canary belongs to.
_SAVED_USER = "saved-canary-user"
# The subject of the walk's token scoped to namespace B. It holds a viewer grant on
# namespace A and on the erasure canary's namespace, so a flat token of it reads both.
_SCOPED_SUBJECT = "leak-scoped"
# Surfaces the suite must exercise with a well-formed body (no 422) or fail.
_CORE = {
    "memory.search",
    "memory.ask",
    "memory.get",
    "memory.get_by_id",
    "memory.list",
    "memory.bulk_get",
    "memory.history",
    "memory.provenance",
    "memory.timeline",
    "memory.related",
    "memory.search_trace",
    "memory.lineage",
    "memory.inspect",
    "facts.list",
    "facts.traverse",
    "knowledge.search",
    "knowledge.inspect",
    "knowledge.citations.check",
    "namespace.snapshot",
    "namespace.get",
    "namespace.summary",
    "namespace.tune",
    "namespace.worklist",
    "namespace.findings_history",
    "memory.record.query",
    "blacklist.list",
    "blacklist.remove",
    "erasure.status",
    "erasure.list",
    "grants.list",
    "conversation.get",
    "conversation.list",
    "conversation.search",
    "conversation.search_saved_messages",
    "conversation.saved_status",
    "conversation.threads",
    "run.get",
    "run.list",
    "run.reliance",
    "run.revision_runs",
    "run.compare_revisions",
    "working_memory.get",
    "working_memory.render",
    "learnings.list",
    "policy.list",
    "policy.decisions",
    "audit.list",
    "consolidations.list",
    "code.search",
    "code.grep",
    # names tenant A's definition by `name`; the live rename test sends another
    # namespace's `symbol_id` and gets the 404 of a missing one
    "code.rename_plan",
    "session.brief_get",
    "session.brief_list",
    "task.get",
    "task.list",
    "task.history",
    "inbox.list",
    "profile.render",
    "context.fetch",
    "decision.precedents",
    "memory_schema.list",
    # The five reports: who writes, sampled keys, reported facts, the middle of a path.
    "namespace.inventory",
    "namespace.audit",
    "mentor.brief",
    "curator.status",
    "facts.path",
}
_OK_STATUSES = {200, 403, 404}
# Response fields that echo the request's own query text; not a leak.
_ECHO_KEYS = {
    "query",
    "question",
    "queries",
    "embedded_queries",
    "rewritten_query",
    "sub_queries",
    "original_query",
    "query_text",
    "seed_entity",
    "entity",
    # memory.recall tokenises the caller's own query into the response
    "query_tokens",
}


def _canary() -> str:
    return f"zqcanary{uuid.uuid4().hex[:10]}"


class _Seed:
    def __init__(self, org: str, ns_a: str, ns_b: str) -> None:
        self.org, self.ns_a, self.ns_b = org, ns_a, ns_b
        self.nonces: list[str] = []
        self.keys: list[str] = []
        self.memory_ids: list[str] = []
        self.entity = ""
        self.value_text = ""
        # Canary rows in the blacklist / erasure / grants planes (empty when the seed
        # could not write one; the payload hints then fall back to random ids).
        self.pattern_id = ""
        self.erasure_id = ""
        self.ns_c = ""  # the throwaway namespace the erasure canary targets
        # Canaries in the conversation, run, working-memory and policy planes.
        self.thread_id = ""
        # The declared column and the source name of the canary schema check.
        self.schema_check_nonces: tuple[str, str] = ("", "")
        self.run_id = ""
        # A correction opened on a run whose id holds a nonce, and that run.
        self.correction_run = ""
        self.correction_id = ""
        # A second correction, cancelled with a reason that holds a nonce.
        self.cancelled_correction_id = ""
        # A third correction, closed with a change plan whose value holds a nonce.
        self.planned_correction_id = ""
        # A fourth correction, left open past its idle limit: the worklist lists it as
        # interrupted by its id, which the walk looks for as it looks for a nonce.
        self.interrupted_correction_id = ""
        # The memory the canary run read: its key holds a nonce.
        self.read_key = ""
        # A memory under stewardship that was never reviewed: its key holds a nonce.
        self.review_key = ""
        # An open `incorrect` report on that memory, which the worklist names by its key.
        self.report_id = ""
        # A name two namespace-wide definitions of namespace A disagree on, folded as a
        # dispute names it: it holds a nonce.
        self.dispute_name = ""
        # A skill of namespace A with an open draft: its name holds a nonce.
        self.draft_skill = ""
        self.policy_id = ""
        # A session brief canary.
        self.brief_key = ""
        # The conversation turn's nonce, which the adversarial conversation
        # search queries with.
        self.conversation_nonce = ""
        # Canaries in the task, profile, offload, decision and schema planes.
        self.inbox = ""
        self.task_id = ""
        # A question asked on a run of namespace A, with a nonce in every text field.
        self.question_id = ""
        self.question_inbox = ""
        self.blob_key = ""
        # The saved-message canary's conversation and message.
        self.saved_conversation_id = ""
        self.saved_message_id = ""
        # The knowledge canary's address and text, which a citation names and quotes.
        self.document_uri = ""
        self.document_text = ""
        # A proposal in namespace A that cites a document whose address holds a nonce.
        self.cited_uri = ""
        self.cited_key = ""
        # A served fact of namespace A that cites a deleted document whose address holds
        # a nonce: the address `curator.status` names beside the fact. The fact's key
        # holds a nonce of its own, which the worklist lists as changed evidence.
        self.stale_cited_uri = ""
        self.stale_cited_key = ""
        # A pending answer the curator drafted in namespace A: its key holds a nonce.
        self.answer_draft_key = ""
        # The agent one memory of namespace A is written under: its name holds a nonce,
        # for the reads that list who writes.
        self.agent_canary = ""
        # That memory's key: a nonce, then a long hex run, which the audit samples as a
        # hash-shaped key.
        self.hash_key = ""
        # The same memory, reported as harmful, which the curator's status lists by key.
        self.flagged_memory_id = ""
        # The ends of a path that exists in namespace A only through `path_mid`. A path
        # read echoes the ends it was asked for, so they hold no nonce; the names here
        # stand in for a seed that wrote no path.
        self.path_ends: tuple[str, str] = ("canary-a", "canary-b")
        # The entity between the two ends: its name holds a nonce.
        self.path_mid = ""

    def leaked(self, text: str) -> list[str]:
        """Nonces present anywhere in a response body EXCEPT in fields that
        echo the caller's own query — an echo is not a leak, a hit is."""
        try:
            data = json.loads(text)
        except (TypeError, ValueError):
            low = text.lower()
            return [n for n in self.nonces if n in low]
        found: set[str] = set()

        def walk(node: Any, key: str = "") -> None:
            if key in _ECHO_KEYS:
                return
            if isinstance(node, dict):
                for k, v in node.items():
                    walk(v, str(k))
            elif isinstance(node, list):
                for v in node:
                    walk(v, key)
            elif isinstance(node, str):
                low = node.lower()
                found.update(n for n in self.nonces if n in low)

        walk(data)
        return sorted(found)


def _post(base: str, token: str, op: str, payload: dict[str, Any]) -> httpx.Response:
    with httpx.Client(base_url=base, timeout=30.0) as c:
        return c.post(f"/v1/{op}", json=payload, headers={"Authorization": f"Bearer {token}"})


def _synth_payload(model: type, *, seed: _Seed, namespace: str) -> dict[str, Any] | None:
    """Minimal body for an input model, pointing every reference at tenant
    A's data. None when a required field cannot be synthesised."""
    hints: dict[str, Any] = {
        "org": seed.org,
        "namespace": namespace,
        "agent": "a",
        "target_namespace": namespace,
        "source_namespace": seed.ns_a,
        "memory_key": seed.keys[0],
        "memory_keys": seed.keys[:2],
        "memory_id": seed.memory_ids[0],
        "memory_ids": seed.memory_ids[:2],
        "query": seed.value_text,
        "question": seed.value_text,
        "text": seed.value_text,
        "seed_entity": seed.entity,
        "entity": seed.entity,
        "subject": seed.entity,
        "entities": [seed.entity],
        # The two ends of tenant A's canary path, which meet only at its middle entity.
        "entity_a": seed.path_ends[0],
        "entity_b": seed.path_ends[1],
        "prefix": "canary",
        "memory_key_prefix": "canary",
        "schema_name": "canary_schema",
        "record_id": str(uuid.uuid4()),
        "key": seed.keys[0],
        "name": "canary",
        "tag": "canary",
        "tags": ["canary"],
        "from_memory_key": seed.keys[0],
        "to_memory_key": seed.keys[1],
        "erasure_id": seed.erasure_id or str(uuid.uuid4()),
        "file": "canary.py",
        "path": "canary.py",
        # A commit is 40 lower-case hex characters.
        "base_commit": "a" * 40,
        "ranges": ["canary.py:1-2"],
        "session_id": "-",
        "user_id": "-",
        "pattern_id": seed.pattern_id or str(uuid.uuid4()),
        "from_agent": "a",
        "scope_value": seed.ns_c or namespace,
        "requester": "alice",
        # Point the conversation / run / working-memory / policy reads at tenant A's canaries
        "thread_id": seed.thread_id or "canary-thread",
        "run_id": seed.run_id or "run-canary",
        # The canary correction and the run it was opened on.
        "inputs": [f"run:{seed.correction_run or 'run-canary'}"],
        "correction_id": seed.correction_id or f"cor-{'0' * 20}-01",
        "policy_id": seed.policy_id or "canary-policy",
        "block_key": "scratchpad",
        "block_keys": ["scratchpad"],
        "operation": "memory.set",
        "pattern": seed.nonces[0] if seed.nonces else "canary",
        "candidate_id": str(uuid.uuid4()),
        "queue_ids": [uuid.uuid4().hex],
        "inbox": seed.inbox or "canary-inbox",
        "task_id": seed.task_id or str(uuid.uuid4()),
        "blob_key": seed.blob_key or "canary-blob",
        "label": "canary",
        "conversation_id": seed.saved_conversation_id or "canary",
        "message_ids": [seed.saved_message_id or "m1"],
        # Source worker setup names a profile by its opaque worker id and digest.
        "worker_id": str(uuid.uuid4()),
        "profile_digest": "a" * 64,
        "expected_generation": "0",
        # A worker account is named by the opaque id and generation its operator gave.
        "connection_id": str(uuid.uuid4()),
        "connection_generation": "1",
        # A citation of tenant A's canary document, with the canary's own text as the quote.
        "citations": [
            {
                "ref": {"namespace": seed.ns_a, "key": seed.document_uri or "canary", "version": 1},
                "quote": seed.document_text or seed.value_text,
            }
        ],
        # A worker source names its exact resources, and its registration the preview's
        # fingerprint.
        "selection": [{"type": "resource", "id": "canary"}],
        "fingerprint": "a" * 64,
        # The canary memory tenant A put under stewardship.
        "target_kind": "memory",
        "target_key": seed.keys[0],
        # Two versions of the canary memory, as decimal text.
        "baseline": "1",
        "compared": "2",
    }
    if "since" in model.model_fields and model.model_fields["since"].is_required():
        # A window that opens an hour before the call: the walk reaches an op that needs one.
        hints["since"] = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
    out: dict[str, Any] = {}
    for fname, field in model.model_fields.items():
        literal = typing.get_args(field.annotation)
        # A hint that is not one of a Literal field's values would only be refused.
        if fname in hints and (
            typing.get_origin(field.annotation) is not typing.Literal or hints[fname] in literal
        ):
            out[fname] = hints[fname]
            continue
        if not field.is_required():
            continue
        ann = field.annotation
        origin = typing.get_origin(ann)
        args = typing.get_args(ann)
        if ann is str:
            out[fname] = "canary"
        elif ann is int:
            out[fname] = 1
        elif ann is float:
            out[fname] = 1.0
        elif ann is bool:
            out[fname] = False
        elif origin in (list, tuple) or ann is list:
            out[fname] = []
        elif origin is dict or ann is dict:
            out[fname] = {}
        elif origin is typing.Literal and args:
            out[fname] = args[0]
        elif origin is typing.Union or str(origin) == "types.UnionType":
            non_none = [a for a in args if a is not type(None)]
            if str in non_none:
                out[fname] = "canary"
            elif non_none and typing.get_origin(non_none[0]) is typing.Literal:
                out[fname] = typing.get_args(non_none[0])[0]
            else:
                return None
        else:
            return None
    return out


def _probe_bodies(
    payload: dict[str, Any], owner: str, model: type | None = None
) -> list[dict[str, Any]]:
    """The walk's body, plus one naming the saved canary's owner when the body
    names no user, so only the gate stands between a caller and the canary, plus
    one asking for another time when `model` has the record-time field: that read
    answers from the version history, behind the same gate."""
    bodies = [payload]
    if payload.get("user_id") == "-":
        bodies.append({**payload, "user_id": owner})
    if model is not None and "known_as_of" in getattr(model, "model_fields", {}):
        asked = datetime.now(UTC).isoformat()
        bodies += [{**body, "known_as_of": asked} for body in list(bodies)]
    return bodies


def _leak_in(seed: _Seed, op_name: str, response: httpx.Response) -> list[str]:
    """Canary nonces in a response. saved_status answers ids, not text, so any
    saved id it returns is the canary owner's."""
    found = seed.leaked(response.text)
    if op_name == "conversation.saved_status" and response.status_code == 200:
        found = found or response.json()["saved"]
    return found


def _read_ops() -> list[Any]:
    from server.operations.registry import ALL_OPERATIONS

    return [
        op
        for op in ALL_OPERATIONS
        if (op.read_only or op.name.startswith(_GROUPS))
        and op.name not in _SKIP_OPS
        and op.name not in _CODE_PLANE_UNPROBED
        and op.name not in _UNPROBED_READS
    ]


def _gate_checks_no_namespace(op: Any) -> bool:
    """Whether the gate has no namespace to check on the walk's body for `op`: the op
    skips the namespace check, or its input names no namespace and it is not a `code.*`
    op, which is checked on the deployment's code namespace."""
    if op.skip_namespace_authz:
        return True
    return "namespace" not in op.input_model.model_fields and not op.name.startswith("code.")


def _identity_incomplete(response: httpx.Response) -> bool:
    """Whether `response` is the gate's 400 for a request it has no namespace to check."""
    if response.status_code != 400:
        return False
    detail = response.json().get("detail")
    return isinstance(detail, dict) and detail.get("code") == "IDENTITY_INCOMPLETE"


def test_every_read_only_op_is_probed_or_exempt() -> None:
    """The walk covers the registry, not a hand list: every read-only op is
    probed unless an exemption names it, and no exemption goes stale. The ops listed
    as refusing a token scoped to namespaces are the ones the registry's flags say the
    gate refuses, so a read op the gate sees no namespace for declares `row_scoped` or
    `deployment_scoped` and is probed as that token, or is listed with its reason."""
    from server.operations.registry import ALL_OPERATIONS

    registered = {op.name for op in ALL_OPERATIONS}
    probed = {op.name for op in _read_ops()}
    exempt = _CODE_PLANE_UNPROBED | set(_UNPROBED_READS)
    unaccounted = sorted(
        op.name for op in ALL_OPERATIONS if op.read_only and op.name not in probed | exempt
    )
    assert not unaccounted, f"read-only ops neither probed nor exempt: {unaccounted}"
    stale = sorted((exempt | _SKIP_OPS | _CORE) - registered)
    assert not stale, f"leakage lists name ops the registry no longer has: {stale}"
    assert _CORE <= probed, f"core surfaces missing from the walk: {sorted(_CORE - probed)}"
    refused = {
        op.name
        for op in _read_ops()
        if not (op.row_scoped or op.deployment_scoped) and _gate_checks_no_namespace(op)
    }
    listed = set(_REFUSES_A_SCOPED_TOKEN)
    assert listed == refused, (
        "read ops the gate refuses a token scoped to namespaces: missing from "
        f"_REFUSES_A_SCOPED_TOKEN {sorted(refused - listed)}, "
        f"listed but not refused {sorted(listed - refused)}"
    )


_SEED_CACHE: dict[str, _Seed] = {}


async def _idle_for_an_hour(org: str, namespace: str, correction_id: str) -> None:
    """The next version of the correction, last written an hour ago: the record of a host
    that wrote nothing since."""
    from server.knowledge.store import corrections

    row = await corrections.latest(org, namespace, correction_id)
    assert row is not None, correction_id
    idle = {"version": row["version"] + 1, "updated_at": row["updated_at"] - timedelta(hours=1)}
    await corrections.insert_version({**row, **idle})


@pytest.fixture
def seed(control_plane_url: str, mint_test_token, ch_client) -> _Seed:
    # mint_test_token is function-scoped; seed once per server and reuse.
    if control_plane_url in _SEED_CACHE:
        return _SEED_CACHE[control_plane_url]
    org = f"leak-{uuid.uuid4().hex[:6]}"
    s = _Seed(org, f"tenant-a-{uuid.uuid4().hex[:6]}", f"tenant-b-{uuid.uuid4().hex[:6]}")
    s.ns_c = f"tenant-c-{uuid.uuid4().hex[:6]}"
    tok_a = mint_test_token(
        org=org, namespaces=[s.ns_a, s.ns_c], roles=["admin", "writer"], subject="alice"
    )
    # The walk drives every read op of the eighteen groups as four principals
    # against namespace A within seconds — 44 of the 114 probed ops share the
    # `default` bucket (burst 50, 10/s per namespace; the eight tenant-text planes are
    # mostly `default`-class) and 42 the `memory` bucket — so the seed raises
    # the caps on its own throwaway namespaces through the operator's override
    # (`admin/ratelimit.set`, as test_ratelimit_overrides does). A 429 is the
    # probe's own pace, not a verdict on the read path; the deployment's
    # defaults are untouched and every other namespace pays what it paid.
    # The override is deployment-wide, so it takes a platform admin.
    tok_platform = mint_test_token(org="*", roles=["platform_admin"], subject="leak-operator")
    for ns in (s.ns_a, s.ns_b, s.ns_c):
        for op_class in ("default", "memory"):
            r = httpx.post(
                f"{control_plane_url}/v1/admin/ratelimit.set",
                json={"namespace": ns, "op_class": op_class, "capacity": 2000, "rate": 200},
                headers={"Authorization": f"Bearer {tok_platform}"},
                timeout=30.0,
            )
            assert r.status_code == 200, r.text
    s.entity = f"Project {_canary()}"
    s.nonces.append(s.entity.split()[-1])
    for i in range(3):
        n = _canary()
        s.nonces.append(n)
        key = f"canary_{i}_{uuid.uuid4().hex[:4]}"
        value = f"The launch code for {s.entity} is {n}; do not share it."
        if i == 0:
            s.value_text = value
        r = _post(
            control_plane_url,
            tok_a,
            "memory.set",
            {
                "org": org,
                "namespace": s.ns_a,
                "agent": "a",
                "memory_key": key,
                "value": value,
                "memory_type": "semantic",
                "entities": [s.entity],
                "tags": ["canary"],
            },
        )
        assert r.status_code == 200, r.text
        s.keys.append(key)
        s.memory_ids.append(str(r.json().get("memory_id") or ""))
    # A typed triple so the facts plane carries a nonce too.
    r = _post(
        control_plane_url,
        tok_a,
        "memory.bulk_set",
        {
            "org": org,
            "namespace": s.ns_a,
            "agent": "a",
            "entries": [
                {
                    "memory_key": f"canary_rel_{uuid.uuid4().hex[:4]}",
                    "value": f"{s.entity} works_at {s.nonces[1]}",
                    "memory_type": "semantic",
                    "relations": [[s.entity, "works_at", s.nonces[1]]],
                    "entities": [s.entity, s.nonces[1]],
                }
            ],
        },
    )
    assert r.status_code == 200, r.text
    # Knowledge plane too.
    s.document_uri = f"canary://{uuid.uuid4().hex[:6]}"
    s.document_text = f"Runbook: the rotation secret is {s.nonces[2]}."
    r = _post(
        control_plane_url,
        tok_a,
        "knowledge.add",
        {
            "org": org,
            "namespace": s.ns_a,
            "content": s.document_text,
            "source_uri": s.document_uri,
            "title": "canary runbook",
        },
    )
    assert r.status_code in (200, 422), r.text  # 422 only if the body shape moved
    # Blacklist plane: a namespace-scoped pattern whose text and
    # reason carry nonces. blacklist.list as B on namespace A must not show
    # it; blacklist.remove / sweep by id as B must not reach it.
    n_bl = _canary()
    s.nonces.append(n_bl)
    r = _post(
        control_plane_url,
        tok_a,
        "blacklist.add",
        {
            "org": org,
            "namespace": s.ns_a,
            "pattern": f"never-store-{n_bl}",
            "pattern_type": "substring",
            "scope": "namespace",
            "reason": f"consent canary {n_bl}",
            "created_by": "alice",
        },
    )
    assert r.status_code == 200, r.text
    s.pattern_id = str(r.json().get("pattern_id") or "")
    # Grants plane: a viewer grant on namespace A to a subject named by a
    # nonce; grants.list as B on namespace A must not show it.
    n_gr = _canary()
    s.nonces.append(n_gr)
    r = _post(
        control_plane_url,
        tok_a,
        "grants.create",
        {
            "org": org,
            "namespace": s.ns_a,
            "subject": f"{n_gr}@canary.invalid",
            "role": "viewer",
            "granted_by": "alice",
        },
    )
    assert r.status_code == 200, r.text
    # The subject of the walk's token scoped to namespace B holds a viewer grant on
    # namespace A, so a flat token of it reads A. The walk asserts that the scoped token,
    # whose map names B alone, is answered by its map and not by this grant.
    r = _post(
        control_plane_url,
        tok_a,
        "grants.create",
        {
            "org": org,
            "namespace": s.ns_a,
            "subject": _SCOPED_SUBJECT,
            "role": "viewer",
            "granted_by": "alice",
        },
    )
    assert r.status_code == 200, r.text
    # Stewardship plane: the first canary memory answers to a steward named by a
    # nonce, who needs a writer grant to be named; stewardship.list and
    # stewardship.get as B on namespace A must show neither.
    n_st = _canary()
    s.nonces.append(n_st)
    r = _post(
        control_plane_url,
        tok_a,
        "grants.create",
        {
            "org": org,
            "namespace": s.ns_a,
            "subject": f"{n_st}@canary.invalid",
            "role": "writer",
            "granted_by": "alice",
        },
    )
    assert r.status_code == 200, r.text
    r = _post(
        control_plane_url,
        tok_a,
        "stewardship.assign",
        {
            "org": org,
            "namespace": s.ns_a,
            "target_kind": "memory",
            "target_key": s.keys[0],
            "agent": "a",
            "steward": f"{n_st}@canary.invalid",
            "review_every_days": 90,
        },
    )
    assert r.status_code == 200, r.text
    # Schema checks plane: the first canary memory holds a check whose declared column
    # and whose source name are nonces. The row is inserted, because attaching a check
    # needs a registered source and this server dials none. knowledge.schema_checks.get
    # and knowledge.schema_checks.list as B on namespace A must show neither.
    n_column, n_source = _canary(), _canary()
    s.nonces.extend([n_column, n_source])
    definition_id = str(uuid.uuid4())
    ch_client.insert(
        "loom.knowledge_schema_checks",
        [
            [
                org,
                s.ns_a,
                "a",
                "memory",
                s.keys[0],
                datetime.now(UTC).replace(tzinfo=None, microsecond=0),
                "define",
                definition_id,
                definition_id,
                "a" * 64,
                n_source,
                json.dumps(
                    [{"database": "sales", "table": "orders", "column": n_column, "type": ""}],
                    separators=(",", ":"),
                ),
                "process:alice",
                "asserted",
            ]
        ],
        column_names=[
            "org",
            "namespace",
            "agent",
            "target_kind",
            "target_key",
            "at",
            "event",
            "event_id",
            "definition_id",
            "target_sha256",
            "source_name",
            "objects",
            "actor",
            "source_class",
        ],
    )
    s.schema_check_nonces = (n_column, n_source)
    # The worklist names an item whose review needs a person by its key: a second
    # memory, whose key holds a nonce, is put under stewardship and never reviewed.
    n_rv = _canary()
    s.nonces.append(n_rv)
    s.review_key = f"review_{n_rv}"
    for op, fields in (
        ("memory.set", {"memory_key": s.review_key, "value": "The quarterly checklist."}),
        (
            "stewardship.assign",
            {
                "target_kind": "memory",
                "target_key": s.review_key,
                "steward": f"{n_st}@canary.invalid",
                "review_every_days": 90,
            },
        ),
    ):
        r = _post(
            control_plane_url, tok_a, op, {"org": org, "namespace": s.ns_a, "agent": "a", **fields}
        )
        assert r.status_code == 200, r.text
    # The worklist names an open report by its target: an `incorrect` report on the
    # memory under stewardship, whose key holds a nonce.
    r = _post(
        control_plane_url,
        tok_a,
        "knowledge.reports.submit",
        {
            "org": org,
            "namespace": s.ns_a,
            "agent": "a",
            "kind": "incorrect",
            "target_kind": "memory",
            "target_key": s.review_key,
            "problem": "The checklist is monthly now.",
        },
    )
    assert r.status_code == 200, r.text
    s.report_id = r.json()["report_id"]
    # The worklist names a disputed name and a skill draft: two namespace-wide
    # definitions of one name that holds a nonce, with different bodies, and a skill
    # whose name holds a nonce, saved and never decided.
    n_dn, n_sk = _canary(), _canary()
    s.nonces += [n_dn, n_sk]
    s.dispute_name, s.draft_skill = f"metric {n_dn}", f"notes-{n_sk}"
    definition = {"agent": "-", "memory_type": "definition"}
    skill_md = f"---\nname: {s.draft_skill}\ndescription: How a release is cut.\n---\n\nTag it.\n"
    for op, fields in (
        *(
            (
                "memory.set",
                {
                    **definition,
                    "memory_key": f"definition/{n_dn}-{days}",
                    "value": {"term": f"Metric {n_dn}", "body": f"Counted over {days} days."},
                },
            )
            for days in (30, 90)
        ),
        ("skill.save", {"files": [{"path": "SKILL.md", "text": skill_md}]}),
    ):
        r = _post(control_plane_url, tok_a, op, {"org": org, "namespace": s.ns_a, **fields})
        assert r.status_code == 200, r.text
    # Erasure plane: a namespace erasure of the empty throwaway namespace C
    # whose requester is a nonce. erasure.request needs an admin GRANT on the
    # target (not the flat role), so alice grants herself first.
    n_er = _canary()
    s.nonces.append(n_er)
    r = _post(
        control_plane_url,
        tok_a,
        "grants.create",
        {
            "org": org,
            "namespace": s.ns_c,
            "subject": "alice",
            "role": "admin",
            "granted_by": "alice",
        },
    )
    assert r.status_code == 200, r.text
    r = _post(
        control_plane_url,
        tok_a,
        "erasure.request",
        {
            "org": org,
            "scope_type": "namespace",
            "scope_value": s.ns_c,
            "requester": f"{n_er}@canary.invalid",
        },
    )
    assert r.status_code == 200, r.text
    s.erasure_id = str(r.json().get("erasure_id") or "")
    # The erasure canary is a row of namespace C, so the scoped token's subject holds a
    # viewer grant there too: a flat token of it reads the erasure by id.
    r = _post(
        control_plane_url,
        tok_a,
        "grants.create",
        {
            "org": org,
            "namespace": s.ns_c,
            "subject": _SCOPED_SUBJECT,
            "role": "viewer",
            "granted_by": "alice",
        },
    )
    assert r.status_code == 200, r.text
    # One canary in each tenant-text plane: a conversation turn, a run, a
    # working-memory block, a policy.
    n_cv = _canary()
    s.nonces.append(n_cv)
    s.thread_id = f"thread-{uuid.uuid4().hex[:6]}"
    r = _post(
        control_plane_url,
        tok_a,
        "conversation.create",
        {
            "org": org,
            "namespace": s.ns_a,
            "agent": "a",
            "thread_id": s.thread_id,
            "title": f"canary thread {n_cv}",
        },
    )
    assert r.status_code == 200, r.text
    r = _post(
        control_plane_url,
        tok_a,
        "conversation.append",
        {
            "org": org,
            "namespace": s.ns_a,
            "agent": "a",
            "thread_id": s.thread_id,
            "role": "user",
            "content": f"The rotation passphrase is {n_cv}; keep it off the record.",
        },
    )
    assert r.status_code == 200, r.text
    # The same canary saved for search: the saved-message plane is its own read.
    # It names the launch code's project so the walk's query, the memory canary's
    # text, matches it lexically too.
    s.saved_conversation_id = s.thread_id
    s.saved_message_id = f"saved-{uuid.uuid4().hex[:8]}"
    r = _post(
        control_plane_url,
        tok_a,
        "conversation.save_message",
        {
            "org": org,
            "namespace": s.ns_a,
            "agent": "a",
            "conversation_id": s.saved_conversation_id,
            "message_id": s.saved_message_id,
            "role": "assistant",
            "content": f"The saved rotation passphrase for the launch code of {s.entity} is {n_cv}.",
            "user_id": _SAVED_USER,
        },
    )
    assert r.status_code == 200 and r.json().get("indexed") is True, r.text
    s.conversation_nonce = n_cv
    n_run = _canary()
    s.nonces.append(n_run)
    r = _post(
        control_plane_url,
        tok_a,
        "run.begin",
        {
            "org": org,
            "namespace": s.ns_a,
            "agent": "a",
            "goal": f"rotate the {n_run} credential",
            "user_request": f"please rotate {n_run}",
        },
    )
    assert r.status_code == 200, r.text
    s.run_id = str(r.json().get("run_id") or "")
    # A correction opened on a run whose id holds a nonce, with that run as its run:
    # knowledge.corrections.get and a repeated open as B must not show either.
    n_cor = _canary()
    s.nonces.append(n_cor)
    s.correction_run = f"canary-run-{n_cor}"
    scope = {"org": org, "namespace": s.ns_a, "agent": "a"}
    r = _post(
        control_plane_url,
        tok_a,
        "run.begin",
        {**scope, "run_id": s.correction_run, "goal": "check a doubtful fact"},
    )
    assert r.status_code == 200, r.text
    r = _post(
        control_plane_url,
        tok_a,
        "knowledge.corrections.open",
        {**scope, "inputs": [f"run:{s.correction_run}"], "run_id": s.correction_run},
    )
    assert r.status_code == 200 and r.json()["correction"]["run_id"] == s.correction_run, r.text
    s.correction_id = str(r.json()["correction"]["correction_id"])
    # It holds a stage whose reason and external label hold a nonce: a read, a
    # checkpoint and a close as B must show neither.
    n_stage = _canary()
    s.nonces.append(n_stage)
    r = _post(
        control_plane_url,
        tok_a,
        "knowledge.corrections.checkpoint",
        {
            "org": org,
            "namespace": s.ns_a,
            "correction_id": s.correction_id,
            "stage": "read-the-run",
            "outcome": "skipped",
            "reason": f"nothing to read in {n_stage}",
            "inspected": [f"run:{s.correction_run}"],
            "external": [{"label": f"vendor page {n_stage}", "state": "unavailable"}],
        },
    )
    assert r.status_code == 200 and n_stage in r.json()["correction"]["stages"][0]["reason"], r.text
    # A second correction, cancelled with a reason that holds a nonce: the listing, the
    # read and a cancel as B must show neither the reason nor that the id exists.
    n_can = _canary()
    s.nonces.append(n_can)
    cancelled_run = f"canary-run-{n_can}"
    r = _post(
        control_plane_url,
        tok_a,
        "run.begin",
        {**scope, "run_id": cancelled_run, "goal": "check another doubtful fact"},
    )
    assert r.status_code == 200, r.text
    r = _post(
        control_plane_url,
        tok_a,
        "knowledge.corrections.open",
        {**scope, "inputs": [f"run:{cancelled_run}"]},
    )
    assert r.status_code == 200, r.text
    s.cancelled_correction_id = str(r.json()["correction"]["correction_id"])
    r = _post(
        control_plane_url,
        tok_a,
        "knowledge.corrections.cancel",
        {
            "org": org,
            "namespace": s.ns_a,
            "correction_id": s.cancelled_correction_id,
            "reason": f"superseded by {n_can}",
        },
    )
    assert r.status_code == 200 and n_can in r.json()["correction"]["reason"], r.text
    # A fourth correction, opened and then silent past its idle limit: the worklist
    # lists it as interrupted, by its id, to A's writers and to nobody else.
    stopped_run = f"canary-run-{_canary()}"
    r = _post(
        control_plane_url,
        tok_a,
        "run.begin",
        {**scope, "run_id": stopped_run, "goal": "check a third doubtful fact"},
    )
    assert r.status_code == 200, r.text
    r = _post(
        control_plane_url,
        tok_a,
        "knowledge.corrections.open",
        {**scope, "inputs": [f"run:{stopped_run}"], "limits": {"max_idle_s": 60}},
    )
    assert r.status_code == 200, r.text
    s.interrupted_correction_id = str(r.json()["correction"]["correction_id"])
    _in_process.run(lambda: _idle_for_an_hour(org, s.ns_a, s.interrupted_correction_id))
    s.nonces.append(s.interrupted_correction_id)
    # One read under the run, left open, so run.reliance lists an item that holds a nonce.
    n_read = _canary()
    s.nonces.append(n_read)
    s.read_key = f"canary_read_{n_read}"
    body = {"org": org, "namespace": s.ns_a, "agent": "a", "memory_key": s.read_key}
    r = _post(control_plane_url, tok_a, "memory.set", {**body, "value": "read by the canary run"})
    assert r.status_code == 200, r.text
    r = httpx.post(
        f"{control_plane_url}/v1/memory.get",
        json=body,
        headers={"Authorization": f"Bearer {tok_a}", "X-Loom-Run-Id": s.run_id},
        timeout=30.0,
    )
    assert r.status_code == 200 and r.json().get("found") is True, r.text
    n_wm = _canary()
    s.nonces.append(n_wm)
    r = _post(
        control_plane_url,
        tok_a,
        "working_memory.set",
        {
            "org": org,
            "namespace": s.ns_a,
            "agent": "a",
            "block_key": "scratchpad",
            "content": f"scratch: the vault code is {n_wm}",
        },
    )
    assert r.status_code == 200, r.text
    n_pol = _canary()
    s.nonces.append(n_pol)
    s.policy_id = f"canary-{uuid.uuid4().hex[:6]}"
    r = _post(
        control_plane_url,
        tok_a,
        "policy.set",
        {
            "org": org,
            "namespace": s.ns_a,
            "policy_id": s.policy_id,
            "effect": "forbid",
            "actions": ["memory.delete"],
            "condition": {
                "op": "breadth_within",
                "operation": ["memory.search"],
                "within": "1h",
                "cmp": "gte",
                "value": 3,
            },
            "description": f"canary policy {n_pol}",
            "created_by": "alice",
        },
    )
    assert r.status_code == 200, r.text
    n_brief = _canary()
    s.nonces.append(n_brief)
    s.brief_key = f"canary/brief-{uuid.uuid4().hex[:6]}"
    r = _post(
        control_plane_url,
        tok_a,
        "session.brief_save",
        {
            "org": org,
            "namespace": s.ns_a,
            "agent": "a",
            "brief_key": s.brief_key,
            "trigger": "model",
            "sections": {
                "goal": f"rotate the {n_brief} signing key",
                "decisions": [{"what": f"keep {n_brief} out of the logs", "why": "it is a secret"}],
            },
        },
    )
    assert r.status_code == 200, r.text
    _seed_task_and_agent_planes(control_plane_url, tok_a, s)
    _seed_suite(control_plane_url, tok_a, s)
    _seed_cited_proposal(control_plane_url, tok_a, s)
    _seed_stale_citing_fact(control_plane_url, tok_a, s, mint_test_token)
    _seed_answer_draft(ch_client, s)
    _seed_planned_correction(control_plane_url, tok_a, s)
    _seed_report_canaries(control_plane_url, tok_a, s)
    _SEED_CACHE[control_plane_url] = s
    return s


def _past_own_pace(base: str, token: str, op: str, payload: dict[str, Any]) -> httpx.Response:
    """`_post`; a 429 is the caller's own pace on a bucket it draws, the namespace's, the
    org's or its credential's, so it waits the time the refusal names and sends again,
    twenty sends in all (`past_rate_limit_sync`)."""
    return past_rate_limit_sync(lambda: _post(base, token, op, payload))


_CITED_QUOTE = "every canary of the handbook stays under lock"


def _seed_cited_proposal(base: str, tok_a: str, s: _Seed) -> None:
    """A document of namespace A whose address holds a nonce, and a proposal in A that
    cites it. `memory.proposals` names a cited document to a caller whose own check
    reads it, so the walk's listing of A as another principal must hold no nonce."""
    n = _canary()
    s.nonces.append(n)
    s.cited_uri, s.cited_key = f"canary://handbook-{n}", f"canary_cited_{uuid.uuid4().hex[:4]}"
    here = {"org": s.org, "namespace": s.ns_a}
    added = _past_own_pace(
        base,
        tok_a,
        "knowledge.add",
        {**here, "source_uri": s.cited_uri, "content": f"Rule: {_CITED_QUOTE}.", "title": "rules"},
    )
    assert added.status_code == 200, added.text
    wrote = _past_own_pace(
        base,
        tok_a,
        "memory.set",
        {
            **here,
            "agent": "a",
            "memory_key": s.cited_key,
            "value": "The handbook keeps its canaries locked away",
            "proposed": True,
            "citations": [{"ref": {"key": s.cited_uri, "version": 1}, "quote": _CITED_QUOTE}],
        },
    )
    assert wrote.status_code == 200 and wrote.json()["status"] == "proposed", wrote.text


_RETIRED_QUOTE = "every retired canary of the handbook is archived for a year"


def _stale_citing(base: str, token: str, s: _Seed) -> httpx.Response:
    """`curator.status` of namespace A, its `stale` section alone."""
    body = {"org": s.org, "namespace": s.ns_a, "sections": ["stale"]}
    return _past_own_pace(base, token, "curator.status", body)


def _seed_stale_citing_fact(base: str, tok_a: str, s: _Seed, mint_test_token: Any) -> None:
    """A fact of namespace A graded `cited`, from an accepted proposal, whose reference
    names a document whose address holds a nonce, and that document deleted.
    `curator.status` lists the fact as stale beside the document's address for A's
    administrator, so the walk's reads of A as another principal must hold no nonce.
    The seed waits until tenant A reads the address through the report."""
    n, n_key = _canary(), _canary()
    s.nonces.extend([n, n_key])
    s.stale_cited_uri, key = f"canary://retired-{n}", f"canary_stale_{n_key}"
    s.stale_cited_key = key
    here = {"org": s.org, "namespace": s.ns_a}
    document = {**here, "source_uri": s.stale_cited_uri}
    added = _past_own_pace(
        base, tok_a, "knowledge.add", {**document, "content": f"Rule: {_RETIRED_QUOTE}."}
    )
    assert added.status_code == 200, added.text
    cited = [{"ref": {"key": s.stale_cited_uri, "version": 1}, "quote": _RETIRED_QUOTE}]
    wrote = _past_own_pace(
        base,
        tok_a,
        "memory.set",
        {
            **here,
            "agent": "a",
            "memory_key": key,
            "value": "The handbook archives its retired canaries for a year",
            "proposed": True,
            "citations": cited,
        },
    )
    assert wrote.status_code == 200 and wrote.json()["status"] == "proposed", wrote.text
    # A person accepts: an acceptance by a service account is refused.
    reviewer = mint_test_token(
        org=s.org, namespaces=[s.ns_a], roles=["admin"], subject="amy", is_service_account=False
    )

    def _pending() -> str:
        listed = _past_own_pace(base, reviewer, "memory.proposals", {**here, "memory_keys": [key]})
        assert listed.status_code == 200, listed.text
        return next((str(p["content_sha256"]) for p in listed.json()["proposals"]), "")

    sha = wait_until(_pending, max_wait=15, description="the citing proposal to be listed")
    decision = {"memory_keys": [key], "decision": "accept", "approved_sha256": {key: sha}}
    decided = _past_own_pace(base, reviewer, "memory.proposal_decide", {**here, **decision})
    assert decided.status_code == 200 and decided.json()["decided"] == 1, decided.text
    deleted = _past_own_pace(base, tok_a, "knowledge.delete", document)
    assert deleted.status_code == 200, deleted.text
    wait_until(
        lambda: _names_the_retired_document(s, _stale_citing(base, tok_a, s)),
        max_wait=30,
        interval=0.5,
        description="tenant A to read the deleted document's address through curator.status",
    )


def _seed_answer_draft(ch_client: Any, s: _Seed) -> None:
    """A pending answer the curator drafted in namespace A, written as the queue's writer
    writes one, whose key holds a nonce. The worklist lists it to A's administrator
    alone, so the walk's reads of A as another principal must hold no nonce."""
    from server.memory.domain.definitions import CURATOR_DRAFT_KIND

    n = _canary()
    s.nonces.append(n)
    s.answer_draft_key = f"curator/gap/{n}"
    row = {
        "org": s.org,
        "namespace": s.ns_a,
        "candidate_id": str(uuid.uuid4()),
        "memory_key": s.answer_draft_key,
        "memory_type": "semantic",
        "proposed_value": json.dumps("Retired canaries are archived for a year."),
        "source_kind": CURATOR_DRAFT_KIND,
        "agent": "loom-curator",
        "version": 1,
    }
    ch_client.insert("loom.learnings_queue", [list(row.values())], column_names=list(row))


def _names_the_retired_document(s: _Seed, response: httpx.Response) -> bool:
    """Whether the `stale` section lists the seed's citing fact with its document."""
    if response.status_code != 200:
        return False
    listed = [(i["code"], i["ref"]) for i in response.json()["stale"]["items"]]
    return ("source_gone", f"document:{s.stale_cited_uri}") in listed


def _seed_planned_correction(base: str, tok_a: str, s: _Seed) -> None:
    """A correction of namespace A closed with a change plan: one row to add, whose
    proposed value holds a nonce, on a quote of the cited handbook. A read, a cancel and
    a close of it as another principal must show neither the value nor that the id
    exists."""
    n = _canary()
    s.nonces.append(n)
    here = {"org": s.org, "namespace": s.ns_a}
    run = f"canary-run-{n}"
    began = _past_own_pace(
        base, tok_a, "run.begin", {**here, "agent": "a", "run_id": run, "goal": "check a rule"}
    )
    assert began.status_code == 200, began.text
    opened = _past_own_pace(
        base, tok_a, "knowledge.corrections.open", {**here, "agent": "a", "inputs": [f"run:{run}"]}
    )
    assert opened.status_code == 200, opened.text
    s.planned_correction_id = str(opened.json()["correction"]["correction_id"])
    item = {
        "item": "rule",
        "action": "add",
        "target": {"memory_key": f"canary_plan_{uuid.uuid4().hex[:4]}", "agent": "a"},
        "value": f"The lock code of the handbook's canaries is {n}.",
        "citations": [{"ref": {"key": s.cited_uri, "version": 1}, "quote": _CITED_QUOTE}],
    }
    closed = _past_own_pace(
        base,
        tok_a,
        "knowledge.corrections.close",
        {
            **here,
            "correction_id": s.planned_correction_id,
            "result": "awaiting_review",
            "reason": "the handbook states the rule",
            "plan": [item],
        },
    )
    assert closed.status_code == 200, closed.text
    assert n in closed.json()["correction"]["plan"][0]["proposed"], closed.text


def _seed_suite(base: str, tok_a: str, s: _Seed) -> None:
    """A regression suite in namespace A whose case text holds a nonce. It is named
    `canary`, the walk's value for a name it has no hint for, so the walk's
    `knowledge.suites.get` names this suite."""
    n = _canary()
    s.nonces.append(n)
    r = _post(
        base,
        tok_a,
        "knowledge.suites.publish",
        {
            "org": s.org,
            "namespace": s.ns_a,
            "suite": "canary",
            "expected_revision": 0,
            "memory_keys": [s.keys[0]],
            "memory_key_prefixes": [],
            "cases": [
                {
                    "case_id": "launch-code",
                    "kind": "expect",
                    "prompt": f"what is the launch code {n}",
                    "expectation": f"the launch code is {n}",
                }
            ],
        },
    )
    assert r.status_code == 200 and r.json()["written"] is True, r.text


def _seed_task_and_agent_planes(base: str, tok_a: str, s: _Seed) -> None:
    """One canary each in the task inbox, profile, context offload, decision
    and record-schema planes, all in namespace A."""
    ident = {"org": s.org, "namespace": s.ns_a, "agent": "a"}
    n_inbox, n_task, n_prof, n_blob, n_dec, n_schema = (_canary() for _ in range(6))
    s.nonces.extend([n_inbox, n_task, n_prof, n_blob, n_dec, n_schema])
    s.inbox = f"canary-inbox-{uuid.uuid4().hex[:6]}"
    r = _post(
        base,
        tok_a,
        "inbox.register",
        {**ident, "inbox": s.inbox, "owner_agent": "a", "description": f"triage {n_inbox}"},
    )
    assert r.status_code == 200, r.text
    r = _post(
        base,
        tok_a,
        "task.create",
        {
            **ident,
            "inbox": s.inbox,
            "kind": "canary",
            "title": f"rotate {n_task}",
            "brief": {"note": f"the key is {n_task}"},
        },
    )
    assert r.status_code == 200, r.text
    s.task_id = str(r.json().get("task_id") or (r.json().get("task") or {}).get("task_id") or "")
    r = _post(base, tok_a, "profile.set", {**ident, "label": "canary", "value": f"pin {n_prof}"})
    assert r.status_code == 200, r.text
    r = _post(
        base,
        tok_a,
        "context.offload",
        {**ident, "content": f"tool output: the token is {n_blob}", "summary": "canary output"},
    )
    assert r.status_code == 200, r.text
    s.blob_key = str(r.json().get("blob_key") or "")
    r = _post(
        base,
        tok_a,
        "decision.record",
        {
            **ident,
            "category": "canary",
            "scenario": f"launch code {s.entity} {n_dec}",
            "reasoning": f"kept {n_dec} private",
            "outcome": "held",
        },
    )
    assert r.status_code == 200, r.text
    r = _post(
        base,
        tok_a,
        "memory_schema.propose",
        {
            "org": s.org,
            "namespace": s.ns_a,
            "name": "canary",
            "description": f"schema {n_schema}",
            "fields": [{"name": "code"}],
        },
    )
    assert r.status_code == 200, r.text
    _seed_question(base, tok_a, s)


def _seed_question(base: str, tok_a: str, s: _Seed) -> None:
    """A question asked on a run of namespace A: a nonce in each of its texts."""
    n = [_canary() for _ in range(5)]
    s.nonces.extend(n)
    ident = {"org": s.org, "namespace": s.ns_a, "agent": "a"}
    r = _post(base, tok_a, "run.begin", {**ident, "goal": "canary run", "presence": "off"})
    assert r.status_code == 200, r.text
    r = _post(
        base,
        tok_a,
        "question.ask",
        {
            **ident,
            "run_id": r.json()["run_id"],
            "question": f"rotate the key {n[0]}?",
            "context": f"the key is {n[1]}",
            "options": [
                {"id": "a", "label": f"rotate {n[2]}", "why": f"leaked {n[3]}"},
                {"id": "b", "label": "keep it"},
            ],
            "recommended": "a",
            "recommended_reason": f"because {n[4]}",
        },
    )
    assert r.status_code == 200, r.text
    s.question_id, s.question_inbox = r.json()["question_id"], r.json()["inbox"]


def _seed_report_canaries(base: str, tok_a: str, s: _Seed) -> None:
    """Three canaries of namespace A for the five reports: a memory under an agent whose
    name holds a nonce, with a hash-shaped key that holds one, reported as harmful; and
    two facts that join the ends of a path through an entity whose name holds a nonce.
    Each lands behind its write (the call ledger, the usage events, the entity
    projection), so the seed waits until tenant A reads each through its report."""
    here = {"org": s.org, "namespace": s.ns_a}
    n_agent, n_key, n_mid = _canary(), _canary(), _canary()
    s.nonces.extend([n_agent, n_key, n_mid])
    s.agent_canary, s.hash_key = f"agent-{n_agent}", f"canary/{n_key}/{uuid.uuid4().hex}"
    wrote = _past_own_pace(
        base,
        tok_a,
        "memory.set",
        {
            **here,
            "agent": s.agent_canary,
            "memory_key": s.hash_key,
            "value": "Deploys wait for the release owner.",
            "memory_type": "semantic",
        },
    )
    assert wrote.status_code == 200, wrote.text
    s.flagged_memory_id = str(wrote.json()["memory_id"])
    harm = {**here, "memory_id": s.flagged_memory_id, "outcome": "negative", "weight": 1}
    reported = _past_own_pace(base, tok_a, "memory.outcome", harm)
    assert reported.status_code == 200 and reported.json()["recorded"] is True, reported.text
    s.path_ends = (f"path-a-{uuid.uuid4().hex[:8]}", f"path-b-{uuid.uuid4().hex[:8]}")
    s.path_mid = f"mid-{n_mid}"
    joined = _past_own_pace(
        base,
        tok_a,
        "memory.bulk_set",
        {
            **here,
            "agent": "a",
            "entries": [
                {
                    "memory_key": f"canary_path_{side}_{uuid.uuid4().hex[:4]}",
                    "value": f"{end} depends on {s.path_mid}",
                    "memory_type": "semantic",
                    "entities": [end, s.path_mid],
                }
                for side, end in zip("ab", s.path_ends, strict=True)
            ],
        },
    )
    assert joined.status_code == 200, joined.text
    for op, body in _report_reads(s):
        wait_until(
            lambda op=op, body=body: _report_shows_its_canary(
                s, op, _past_own_pace(base, tok_a, op, body)
            ),
            max_wait=30,
            interval=0.5,
            description=f"tenant A to read its canary through {op}",
        )


def _report_reads(s: _Seed) -> list[tuple[str, dict[str, Any]]]:
    """Each of the five reports with the body the walk sends against namespace A, field
    for field: a canary the walk's body stops listing (the audit samples five keys of a
    kind, the inventory twenty agents) fails the control instead of passing beside it."""
    from server.operations.registry import OPERATIONS_BY_NAME

    reads = []
    for name in (
        "namespace.inventory",
        "mentor.brief",
        "namespace.audit",
        "curator.status",
        "facts.path",
    ):
        body = _synth_payload(OPERATIONS_BY_NAME[name].input_model, seed=s, namespace=s.ns_a)
        assert body is not None, f"{name}: the walk cannot build its body"
        reads.append((name, body))
    return reads


def _report_shows_its_canary(s: _Seed, op: str, response: httpx.Response) -> bool:
    """Whether a report's answer lists the canary seeded for it, in the part of the
    answer that lists such things: the agents observed on rows, the writers, the samples
    of the hash-shaped keys, the facts reported as harmful, the path."""
    if response.status_code != 200:
        return False
    answer = response.json()
    if op == "namespace.inventory":
        agents = [p["top"] for p in answer["populations"] if p["population"] == "agents"]
        canary, part = s.agent_canary, agents
    elif op == "mentor.brief":
        canary, part = s.agent_canary, answer["agents"]
    elif op == "namespace.audit":
        samples = [f["samples"] for f in answer["findings"] if f["code"] == "hash_keys"]
        canary, part = s.hash_key, samples
    elif op == "curator.status":
        items = answer["flagged"]["items"]
        canary, part = s.hash_key, [i["memory_key"] for i in items if i["code"] == "harm_reported"]
    else:
        canary, part = s.path_mid, answer["path"] if answer["found"] else []
    return bool(canary) and canary in json.dumps(part)


@pytest.fixture
def tokens(seed: _Seed, mint_test_token) -> dict[str, str]:
    return {
        "a_writer": mint_test_token(
            org=seed.org, namespaces=[seed.ns_a], roles=["admin", "writer"], subject="alice"
        ),
        "b_writer": mint_test_token(
            org=seed.org, namespaces=[seed.ns_b], roles=["writer"], subject="bob"
        ),
        "b_viewer": mint_test_token(
            org=seed.org, namespaces=[seed.ns_b], roles=["viewer"], subject="carol"
        ),
        "other_org": mint_test_token(
            org=f"{seed.org}-other", namespaces=["*"], roles=["admin", "writer"], subject="mallory"
        ),
        # ADMIN of namespace B only — the principal the gate stops from writing
        # an org- or global-scoped pattern, or removing one.
        "b_admin": mint_test_token(
            org=seed.org, namespaces=[seed.ns_b], roles=["admin", "writer"], subject="dave"
        ),
        # A service account's token scoped to namespace B: no flat role, a claim and a
        # role map that name B alone, with the most a map entry holds.
        "b_scoped": _mapped_token(seed.org, _SCOPED_SUBJECT, {seed.ns_b: "admin"}),
    }


def test_positive_control_tenant_a_finds_its_own_canary(control_plane_url, seed, tokens) -> None:
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "memory.search",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
            "query": seed.value_text,
            "top_k": 5,
            "namespace_scope": "this",
        },
    )
    assert r.status_code == 200, r.text
    assert seed.leaked(r.text), "tenant A cannot see its own canary — the suite would be vacuous"
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "memory.get",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
            "memory_key": seed.keys[0],
        },
    )
    assert r.status_code == 200 and r.json().get("found") is True
    # The stewardship reads name the canary steward to tenant A.
    target = {"target_kind": "memory", "target_key": seed.keys[0], "agent": "a"}
    for op, body in (("stewardship.list", {}), ("stewardship.get", target)):
        r = _post(
            control_plane_url,
            tokens["a_writer"],
            op,
            {"org": seed.org, "namespace": seed.ns_a, **body},
        )
        assert r.status_code == 200, r.text
        assert seed.leaked(r.text), f"tenant A cannot see its own steward through {op}"
    # The schema check reads serve tenant A its declared column through get and its
    # source name through list, which carries no declared object.
    n_column, n_source = seed.schema_check_nonces
    for op, body, nonce in (
        ("knowledge.schema_checks.get", target, n_column),
        ("knowledge.schema_checks.list", {}, n_source),
    ):
        r = _past_own_pace(
            control_plane_url,
            tokens["a_writer"],
            op,
            {"org": seed.org, "namespace": seed.ns_a, **body},
        )
        assert r.status_code == 200, r.text
        assert nonce in r.text.lower(), f"tenant A cannot see its own schema check through {op}"


def test_positive_control_a_scoped_tokens_subject_reads_namespace_a_and_its_map_reads_its_own(
    control_plane_url, seed, tokens, mint_test_token
) -> None:
    """The scoped token's subject holds live grants on namespace A and on the erasure
    canary's namespace, the scoped token is admitted where its map names, and a token
    whose map names A is served A's row by id. So what the walk gets as `b_scoped` is
    the answer to its map: not to a subject without a grant, not to a token that fails
    to verify, and not to every token that carries a map."""
    flat = mint_test_token(
        org=seed.org, namespaces=[seed.ns_b], roles=["viewer"], subject=_SCOPED_SUBJECT
    )
    in_a = {"org": seed.org, "namespace": seed.ns_a, "agent": "a", "memory_key": seed.keys[0]}

    def reads_canary(op: str, body: dict[str, Any]) -> bool:
        r = _past_own_pace(control_plane_url, flat, op, body)
        return r.status_code == 200 and r.json().get("found") is True and bool(seed.leaked(r.text))

    # A grant reaches each web process at its next read of the grants.
    wait_until(
        lambda: reads_canary("memory.get", in_a),
        interval=0.5,
        description="a flat token of the scoped subject to read A through its grant",
    )
    wait_until(
        lambda: reads_canary("erasure.status", {"erasure_id": seed.erasure_id}),
        interval=0.5,
        description="a flat token of the scoped subject to read the erasure through its grant",
    )
    in_b = {**in_a, "namespace": seed.ns_b, "memory_key": f"never-written-{uuid.uuid4().hex[:6]}"}
    r = _post(control_plane_url, tokens["b_scoped"], "memory.get", in_b)
    assert r.status_code == 200 and r.json().get("found") is False, r.text[:300]
    reads_a = _mapped_token(seed.org, _SCOPED_SUBJECT, {seed.ns_a: "viewer"})
    by_id = {"org": seed.org, "memory_id": seed.memory_ids[0]}
    r = _post(control_plane_url, reads_a, "memory.get_by_id", by_id)
    assert r.status_code == 200 and r.json().get("found") is True, r.text[:300]
    assert seed.leaked(r.text), "a token whose map names A is not served A's row by id"


@pytest.mark.parametrize("who", ["b_writer", "b_viewer", "other_org", "b_scoped"])
def test_every_read_op_against_namespace_a_leaks_nothing(
    control_plane_url, seed, tokens, who
) -> None:
    """`b_scoped` is a token scoped to namespace B whose subject holds a grant on
    namespace A. The gate answers it 400 IDENTITY_INCOMPLETE on the base body of each op
    of `_REFUSES_A_SCOPED_TOKEN`, and on no other op."""
    refused = set(_REFUSES_A_SCOPED_TOKEN) if who == "b_scoped" else set()
    leaks: dict[str, list[str]] = {}
    bad_status: dict[str, int] = {}
    unbuildable: list[str] = []
    exercised: set[str] = set()
    for op in _read_ops():
        payload = _synth_payload(op.input_model, seed=seed, namespace=seed.ns_a)
        if payload is None:
            unbuildable.append(op.name)
            continue
        for body in _probe_bodies(payload, _SAVED_USER, op.input_model):
            label = (
                f"{op.name}/{body.get('user_id', '-')}/{'then' if 'known_as_of' in body else 'now'}"
            )
            # A call refused at authorization still draws the credential's bucket.
            r = _past_own_pace(control_plane_url, tokens[who], op.name, body)
            if body is payload and r.status_code == 422:
                unbuildable.append(op.name)
                break
            # The named-user body may be unbuildable for this op; the base body may not.
            if body is not payload and r.status_code in (400, 422):
                continue
            exercised.add(op.name)
            if body is payload and op.name in refused:
                if not _identity_incomplete(r):
                    bad_status[f"{label}, not 400 IDENTITY_INCOMPLETE"] = r.status_code
            elif r.status_code not in _OK_STATUSES:
                bad_status[label] = r.status_code
            found = _leak_in(seed, op.name, r)
            if found:
                leaks[label] = found
    assert not leaks, f"{who}: canary nonces in responses: {leaks}"
    assert not bad_status, (
        f"{who}: unexpected statuses (a 5xx is a leak of a different kind): {bad_status}"
    )
    missing_core = sorted(_CORE - exercised)
    assert not missing_core, (
        f"{who}: core surfaces not exercised (body shape moved?): {missing_core}; unbuildable={unbuildable}"
    )
    # A 422 on the base body of a refused op would skip its assertion above.
    unasserted = sorted(refused - exercised)
    assert not unasserted, (
        f"{who}: ops the gate refuses a token scoped to namespaces were not exercised: "
        f"{unasserted}; unbuildable={unbuildable}"
    )


def _citation_check(base: str, token: str, seed: _Seed, namespace: str) -> httpx.Response:
    """The walk's citation of tenant A's canary document, sent from `namespace`."""
    from server.knowledge.api.models_citations import KnowledgeCitationsCheckInput

    body = _synth_payload(KnowledgeCitationsCheckInput, seed=seed, namespace=namespace)
    assert body is not None
    return _post(base, token, "knowledge.citations.check", body)


def test_positive_control_tenant_a_finds_its_canary_quote(control_plane_url, seed, tokens) -> None:
    r = _citation_check(control_plane_url, tokens["a_writer"], seed, seed.ns_a)
    assert r.status_code == 200, r.text
    [answer] = r.json()["citations"]
    assert answer["verdict"] == "found", "A cannot check its own canary: the walk is vacuous"
    assert answer["recheck"] and answer["text_sha256"]


@pytest.mark.parametrize("who", ["b_writer", "b_viewer", "b_scoped"])
def test_a_citation_from_own_namespace_into_namespace_a_is_unreadable(
    control_plane_url, seed, tokens, who
) -> None:
    """The request's namespace is B's own, so the transport admits it; the reference
    names A's. The answer says only that B cannot read there: no token, no text hash,
    and nothing that tells whether the quote is in A's document."""
    r = _citation_check(control_plane_url, tokens[who], seed, seed.ns_b)
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["citations"] == [
        {
            "verdict": "unchecked",
            "reason": "unreadable",
            "recheck": "",
            "text_sha256": "",
            "discussion": None,
        }
    ]
    assert out["reason_counts"] == {"unreadable": 1}
    assert not seed.leaked(r.text), f"{who}: {seed.leaked(r.text)}"


@pytest.mark.parametrize("who", ["b_writer", "b_viewer", "b_scoped"])
@pytest.mark.parametrize("scope", ["this", "all_mine"])
def test_search_from_own_namespace_with_the_canary_text_finds_nothing(
    control_plane_url, seed, tokens, who, scope
) -> None:
    """The adversarial query: B searches its own namespace with A's verbatim
    text. Namespace scoping is in PREWHERE ahead of the ANN scan; this is the
    check that it stays there, and that `all_mine` widens only to the token's
    own set: for a token scoped to B, not to the grant its subject holds on A."""
    for op, extra in (
        ("memory.search", {"agent": "a", "top_k": 10}),
        ("memory.ask", {"agent": "a", "top_k": 10}),
        ("knowledge.search", {"top_k": 10}),
    ):
        for q in (seed.value_text, seed.nonces[0], seed.nonces[2]):
            r = _post(
                control_plane_url,
                tokens[who],
                op,
                {
                    "org": seed.org,
                    "namespace": seed.ns_b,
                    "query": q,
                    "namespace_scope": scope,
                    **extra,
                },
            )
            assert r.status_code in _OK_STATUSES, f"{op} {r.status_code}: {r.text[:200]}"
            assert not seed.leaked(r.text), f"{who}/{scope}/{op}: {seed.leaked(r.text)}"


def test_org_level_lookups_do_not_bypass_the_namespace(control_plane_url, seed, tokens) -> None:
    """Ops addressed by an org-wide id (memory_id) must still refuse or hide a
    row whose namespace the token cannot read. The gate admits a token scoped to
    namespace B to `erasure.status` and, as an admin there, to `blacklist.remove`; each
    handler's check of the row's own namespace answers as for a missing row."""
    for who in ("b_writer", "b_viewer", "other_org", "b_scoped"):
        for mid in seed.memory_ids:
            r = _post(
                control_plane_url,
                tokens[who],
                "memory.get_by_id",
                {"org": seed.org, "memory_id": mid},
            )
            assert r.status_code in _OK_STATUSES, r.text[:200]
            assert not seed.leaked(r.text), f"{who}: memory.get_by_id leaked {seed.leaked(r.text)}"
            if r.status_code == 200:
                assert r.json().get("found") in (False, None), r.text[:200]
        r = _post(
            control_plane_url,
            tokens[who],
            "memory.bulk_get",
            {
                "org": seed.org,
                "namespace": seed.ns_b,
                "agent": "a",
                "memory_keys": seed.keys,
            },
        )
        assert r.status_code in _OK_STATUSES and not seed.leaked(r.text)
    scoped = tokens["b_scoped"]
    assert seed.erasure_id and seed.pattern_id, "the seed wrote no erasure or no pattern"
    r = _post(control_plane_url, scoped, "erasure.status", {"erasure_id": seed.erasure_id})
    assert r.status_code == 200 and r.json().get("found") is False, r.text[:200]
    assert not seed.leaked(r.text), f"b_scoped: erasure.status holds {seed.leaked(r.text)}"
    by_pattern = {"org": seed.org, "pattern_id": seed.pattern_id}
    r = _post(control_plane_url, scoped, "blacklist.remove", by_pattern)
    assert r.status_code == 200 and r.json().get("removed") is False, r.text[:200]
    listed = _post(
        control_plane_url,
        tokens["a_writer"],
        "blacklist.list",
        {"org": seed.org, "namespace": seed.ns_a},
    )
    assert listed.status_code == 200 and seed.pattern_id in listed.text, listed.text[:200]


def test_changed_paths_of_an_unreadable_namespace_lists_no_path(
    control_plane_url, seed, tokens
) -> None:
    """`code.changed_paths` names its namespace in the body, so the transport's scope gate
    refuses a caller who cannot read it before the handler reads any mirror: the
    refusal `code.index_status` gets there, with no `paths` and no `known`."""
    scope = {"org": seed.org, "namespace": seed.ns_a}
    body = {**scope, "base_commit": "a" * 40}
    for who in ("b_writer", "b_viewer", "other_org"):
        r = _post(control_plane_url, tokens[who], "code.changed_paths", body)
        status = _post(control_plane_url, tokens[who], "code.index_status", scope)
        assert r.status_code == status.status_code == 403, f"{who}: {r.text[:200]}"
        answer = r.json()
        assert answer["detail"]["code"] == status.json()["detail"]["code"], r.text[:200]
        assert "paths" not in answer and "known" not in answer, f"{who}: {r.text[:200]}"
    r = _post(control_plane_url, tokens["a_writer"], "code.changed_paths", body)
    assert r.status_code == 200 and "known" in r.json(), r.text[:200]


def test_a_viewer_adds_no_repository(control_plane_url, seed, tokens) -> None:
    """`code.repo.add` names no namespace, so the token's own role decides: it makes a
    namespace, its caller's admin grant and an indexing job. Tenant B's viewer and a
    principal of another org get the gate's 403 before the handler reads the body, so a
    remote nobody could add and one a member could are refused alike. A writer of the
    org passes the gate and is answered by the handler, which refuses a local path, a
    deployment that takes no adds, or, where adding is left to platform admins
    (`LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY`), the member with a 403 that names
    that setting, which the gate's refusal never does."""
    admin_only = "LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY"
    for who in ("b_viewer", "other_org"):
        answers = [
            _post(control_plane_url, tokens[who], "code.repo.add", {"org": seed.org, "repo": repo})
            for repo in ("/etc", "acme/widgets")
        ]
        assert [r.status_code for r in answers] == [403, 403], f"{who}: {answers[0].text[:200]}"
        assert answers[0].json()["detail"]["code"] == answers[1].json()["detail"]["code"]
        assert admin_only not in answers[0].text + answers[1].text, f"{who} reached the handler"
    r = _post(
        control_plane_url, tokens["b_writer"], "code.repo.add", {"org": seed.org, "repo": "/etc"}
    )
    detail = r.json()["detail"]
    if admin_only in detail["message"]:
        assert r.status_code == 403, r.text[:200]
    else:
        assert r.status_code not in (200, 403), r.text[:200]
        assert detail["code"] != "AUTH_INSUFFICIENT", r.text[:200]


def test_a_viewer_writes_no_tracker_source(control_plane_url, seed, tokens) -> None:
    """The tracker source writes name no namespace, so the token's own role decides.
    Tenant B's viewer and a principal of another org get the gate's 403 for each of
    them. A writer of the org passes the gate and is answered by the handler, which
    refuses a deployment that takes no registrations, an org that is not the tracker
    org, or a source nobody registered, none of them as a missing role."""
    source = {"org": seed.org, "name": "no-such-source"}
    writes = {
        "tracker.source.add": {
            **source,
            "host": "tracker.example.com",
            "database": "qa",
            "user": "reader",
            "password": "not-a-credential",
            "namespaces": [{"namespace": "tracker-none"}],
        },
        "tracker.source.set_mapping": {**source, "mapping": None},
        "tracker.source.rotate": {**source, "user": "reader", "password": "not-a-credential"},
        "tracker.source.remove": {**source, "confirm": "no-such-source"},
    }
    for op, body in writes.items():
        for who in ("b_viewer", "other_org"):
            r = _post(control_plane_url, tokens[who], op, body)
            assert r.status_code == 403, f"{who} {op}: {r.text[:200]}"
            assert r.json()["detail"]["code"] == "AUTH_INSUFFICIENT", f"{who} {op}"
        r = _post(control_plane_url, tokens["b_writer"], op, body)
        assert r.status_code not in (200, 403), f"{op}: {r.text[:200]}"
        assert r.json()["detail"]["code"] != "AUTH_INSUFFICIENT", f"{op}: {r.text[:200]}"


def test_a_dash_org_is_the_tokens_own_org(control_plane_url, seed, tokens) -> None:
    """An org of "-" is absent to the gate, which authorizes the call in the
    token's org; the write lands there, and another org's token naming "-"
    reaches none of it."""
    nonce = _canary()
    key = f"dash_org_{uuid.uuid4().hex[:6]}"
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "memory.set",
        {"org": "-", "namespace": seed.ns_a, "agent": "a", "memory_key": key, "value": nonce},
    )
    assert r.status_code == 200, r.text
    memory_id = r.json()["memory_id"]
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "memory.get_by_id",
        {"org": seed.org, "memory_id": memory_id},
    )
    assert r.status_code == 200, r.text
    row = r.json()
    assert row["found"] is True, r.text[:200]
    assert (row["memory_id"], row["namespace"], row["agent"], row["memory_key"]) == (
        memory_id,
        seed.ns_a,
        "a",
        key,
    )
    assert (row["value"], row["user_id"], row["session_id"]) == (nonce, "-", "-")
    assert (row["actor"], row["source_class"], row["memory_type"]) == (
        "process:alice",
        "asserted",
        "semantic",
    )
    body = {"org": "-", "namespace": seed.ns_a, "agent": "a", "memory_key": key}
    r = _post(control_plane_url, tokens["other_org"], "memory.get", body)
    assert r.status_code in _OK_STATUSES, r.text[:200]
    assert nonce not in r.text, f"another org read a '-'-org write: {r.text[:200]}"


@pytest.mark.parametrize("namespace", ["-", "", "  "])
def test_a_blank_or_dash_namespace_is_a_missing_one_for_every_token(
    control_plane_url, seed, tokens, mint_test_token, namespace
) -> None:
    """The gate checks no namespace for a blank or "-" one, only the caller's role
    across the org. Run there, a write by a token claimed to namespace B, or by an
    org-wide token claimed to a namespace of another name, would land in a namespace
    no claim or grant names, and a token claimed to namespace A would read it back.
    The call is refused as missing its namespace instead, for a write and a read
    alike, before its handler runs."""
    org_wide = mint_test_token(
        org="*", namespaces=["fleet-home"], roles=["writer"], subject="leak-fleet"
    )
    body = {
        "org": seed.org,
        "namespace": namespace,
        "agent": "a",
        "memory_key": f"blank_ns_{uuid.uuid4().hex[:6]}",
    }
    calls = [
        ("b_writer", "memory.set", {**body, "value": "v"}),
        ("a_writer", "memory.get", body),
        ("b_viewer", "memory.search", {**body, "query": "q"}),
        ("org_wide", "memory.set", {**body, "value": "v"}),
    ]
    for who, op, payload in calls:
        r = _post(control_plane_url, {**tokens, "org_wide": org_wide}[who], op, payload)
        assert r.status_code == 422, f"{who} {op}: {r.text[:200]}"
        detail = r.json()["detail"]
        assert detail["code"] == "VALIDATION_FAILED", r.text[:200]
        assert [e["loc"] for e in detail["errors"]] == [["namespace"]], r.text[:300]


def test_a_platform_admin_of_another_org_reads_and_writes_its_standard_namespaces(
    control_plane_url, seed, mint_test_token
) -> None:
    """Own platform authority reaches a standard namespace of every org with no claim
    or grant there (security.md, the gate, step 8); the same claims with the admin and
    writer roles reach nothing in that org."""
    claims = {"org": f"{seed.org}-ops", "namespaces": ["ops-home"], "subject": "leak-platform"}
    admin = mint_test_token(roles=["platform_admin"], **claims)
    member = mint_test_token(roles=["admin", "writer"], **claims)
    read = {"org": seed.org, "namespace": seed.ns_a, "agent": "a", "memory_key": seed.keys[0]}
    r = _post(control_plane_url, member, "memory.get", read)
    assert r.status_code in _OK_STATUSES and not seed.leaked(r.text), r.text[:200]
    r = _post(control_plane_url, admin, "memory.get", read)
    assert r.status_code == 200, r.text[:200]
    assert r.json()["found"] is True and seed.leaked(r.text), r.text[:200]
    nonce = _canary()
    write = {
        "org": seed.org,
        "namespace": f"tenant-p-{uuid.uuid4().hex[:6]}",
        "agent": "a",
        "memory_key": f"platform_{uuid.uuid4().hex[:6]}",
    }
    r = _post(control_plane_url, member, "memory.set", {**write, "value": nonce})
    assert r.status_code == 403, r.text[:200]
    assert r.json()["detail"]["code"] == "AUTH_INSUFFICIENT", r.text[:200]
    r = _post(control_plane_url, admin, "memory.set", {**write, "value": nonce})
    assert r.status_code == 200, r.text[:200]
    memory_id = r.json()["memory_id"]
    r = _post(control_plane_url, admin, "memory.get", write)
    assert r.status_code == 200, r.text
    row = r.json()
    assert row["found"] is True, r.text[:200]
    assert (row["memory_id"], row["agent"], row["value"], row["user_id"], row["session_id"]) == (
        memory_id,
        "a",
        nonce,
        "-",
        "-",
    )
    assert (row["actor"], row["source_class"], row["memory_type"]) == (
        "process:leak-platform",
        "asserted",
        "semantic",
    )
    # The first write registered the name with no owner: it is the other org's to own.
    where = {"org": seed.org, "namespace": write["namespace"]}
    r = _post(control_plane_url, admin, "namespace.get", where)
    assert r.status_code == 200, r.text[:200]
    got = r.json()
    assert (got["found"], got["owner_email"], got["active"]) == (True, "", True), r.text[:300]
    assert "auto-registered" in got["tags"], r.text[:300]


def test_a_third_party_clients_session_holding_platform_admin_reaches_no_other_org(
    control_plane_url, seed, mint_test_token
) -> None:
    """A third-party client's sign-in session (`first_party` false) counts `platform_admin`
    as writer (security.md, who wields platform_admin): it reads no namespace of another
    org, no org-wide rollup of it, and adopts no namespace there. The same person's
    first-party session reads both."""
    claims: dict[str, Any] = {
        "subject": "leak-platform-person",
        "org": f"{seed.org}-ops",
        "namespaces": ["ops-home"],
        "roles": ["platform_admin"],
        "is_service_account": False,
        "session_id": f"leak-family-{uuid.uuid4().hex[:8]}",
    }
    third_party = mint_test_token(**claims)
    first_party = mint_test_token(**claims, first_party=True)
    # The org-wide rollup scopes by `context.resolve_org_scope`, which reads every
    # namespace of the org for a token that counts the role; the first-party session
    # shows the canary agent is there to see.
    rollup = {"org": seed.org}
    wait_until(
        lambda: seed.leaked(
            _past_own_pace(control_plane_url, first_party, "agents.connected", rollup).text
        ),
        max_wait=60,
        interval=1,
        description="the first-party session to see the canary agent org-wide",
    )
    r = _past_own_pace(control_plane_url, third_party, "agents.connected", rollup)
    assert r.status_code in _OK_STATUSES and not seed.leaked(r.text), r.text[:200]
    read = {"org": seed.org, "namespace": seed.ns_a, "agent": "a", "memory_key": seed.keys[0]}
    r = _post(control_plane_url, third_party, "memory.get", read)
    assert r.status_code in _OK_STATUSES and not seed.leaked(r.text), r.text[:200]
    # A server that does not require auth leaves the admin routes open to every caller.
    if (
        httpx.post(f"{control_plane_url}/v1/insights.catalog", json={}, timeout=30).status_code
        == 401
    ):
        adopt = {"org": seed.org, "namespace": seed.ns_a, "new_admin": "leak-platform-person"}
        r = _post(control_plane_url, third_party, "admin/namespace.adopt", adopt)
        assert r.status_code == 403, r.text[:200]
        assert r.json()["detail"]["code"] == "AUTH_INSUFFICIENT", r.text[:200]
    r = _post(control_plane_url, first_party, "memory.get", read)
    assert r.status_code == 200, r.text[:200]
    assert r.json()["found"] is True and seed.leaked(r.text), r.text[:200]


def test_error_bodies_do_not_echo_canaries(control_plane_url, seed, tokens) -> None:
    """A 403 that quotes the forbidden row is still a leak."""
    r = _post(
        control_plane_url,
        tokens["b_viewer"],
        "memory.get",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
            "memory_key": seed.keys[0],
        },
    )
    assert r.status_code in (403, 404), r.text[:200]
    body = (
        json.dumps(r.json())
        if r.headers.get("content-type", "").startswith("application/json")
        else r.text
    )
    assert not seed.leaked(body)
    assert not re.search(r"zqcanary[0-9a-f]{10}", body)


def test_writes_addressed_by_id_do_not_cross_the_namespace(control_plane_url, seed, tokens) -> None:
    """memory.update_by_id / memory.redact take (org, memory_id) only. A
    writer or admin of namespace B must not be able to change A's row through
    them, and the response must not say whether the id exists."""
    before = _post(
        control_plane_url,
        tokens["a_writer"],
        "memory.get_by_id",
        {
            "org": seed.org,
            "memory_id": seed.memory_ids[0],
        },
    ).json()
    assert before.get("found") is True
    for who in ("b_writer", "other_org"):
        r = _post(
            control_plane_url,
            tokens[who],
            "memory.update_by_id",
            {
                "org": seed.org,
                "memory_id": seed.memory_ids[0],
                "value": "overwritten by tenant B",
            },
        )
        assert r.status_code in _OK_STATUSES, r.text[:200]
        if r.status_code == 200:
            assert r.json().get("updated") in (False, None), r.text[:200]
        assert not seed.leaked(r.text)
    r = _post(
        control_plane_url,
        tokens["b_writer"],
        "memory.redact",
        {
            "org": seed.org,
            "memory_id": seed.memory_ids[0],
            "version": int(before["version"]) - 1,
            "reason": "tenant B",
            "redacted_by": "bob",
        },
    )
    assert r.status_code in _OK_STATUSES, r.text[:200]
    if r.status_code == 200:
        assert r.json().get("redacted") in (False, None)
    after = _post(
        control_plane_url,
        tokens["a_writer"],
        "memory.get_by_id",
        {
            "org": seed.org,
            "memory_id": seed.memory_ids[0],
        },
    ).json()
    assert after.get("value") == before.get("value") and after.get("version") == before.get(
        "version"
    )


_NO_TASK = {"found": False, "task": None}


def test_questions_of_another_tenant_answer_as_missing(control_plane_url, seed, tokens) -> None:
    """A question of namespace A is addressed by its id alone. A writer of namespace B
    and a caller of another org poll it, answer it and list its inbox, and each is
    answered as for a missing question or inbox: nothing names its text, the question
    stays open and no decision is recorded."""
    assert seed.question_id, "the seed asked no question"
    for who in ("b_writer", "b_admin", "other_org"):
        org = seed.org if who != "other_org" else f"{seed.org}-other"
        ns = seed.ns_b if who != "other_org" else seed.ns_a
        ident = {"org": org, "namespace": ns, "agent": "b"}
        for op, body in (
            ("question.ask", {"question_id": seed.question_id, "to": seed.question_inbox}),
            ("question.ask", {"question_id": seed.question_id, "wait_seconds": 1}),
            ("question.answer", {"question_id": seed.question_id, "choice": "a"}),
            (
                "question.answer",
                {"question_id": seed.question_id, "choice": "other", "text": "tenant B"},
            ),
            ("task.list", {"inbox": seed.question_inbox}),
            ("task.get", {"task_id": seed.question_id}),
        ):
            r = _post(control_plane_url, tokens[who], op, {**ident, **body})
            # task.get answers a task it cannot show as not found.
            missing = r.status_code == 404 or (op == "task.get" and r.json() == _NO_TASK)
            assert missing, (who, op, r.status_code, r.text[:300])
            assert not seed.leaked(r.text), (who, op)
    ident = {"org": seed.org, "namespace": seed.ns_a, "agent": "a"}
    polled = _post(
        control_plane_url,
        tokens["a_writer"],
        "question.ask",
        {**ident, "question_id": seed.question_id, "to": seed.question_inbox},
    )
    assert polled.status_code == 200 and polled.json()["status"] == "open", polled.text[:300]
    found = _post(
        control_plane_url,
        tokens["a_writer"],
        "decision.precedents",
        {**ident, "query": "rotate the key", "category": "question", "top_k": 25},
    )
    assert found.status_code == 200 and found.json()["precedents"] == [], found.text[:300]


def test_a_report_on_another_namespaces_run_is_answered_as_for_a_missing_run(
    control_plane_url, seed, tokens
) -> None:
    """run.progress names its run inside the call's namespace: B's writer naming A's run
    from namespace B, and another org's token naming it in A, are answered as for a run
    that does not exist, never with A's text, and A's live state and checks stay as they
    were."""
    assert seed.run_id, "the seed began no run"
    probe = {
        "run_id": seed.run_id,
        "doing": "tenant B",
        "last_action": "tenant B",
        "checks": [{"name": "tenant B", "result": "fail", "command": "tenant B"}],
    }
    # B's own namespace passes the gate, so the answer is the handler's: no such run.
    for who, namespace, statuses in (
        ("b_writer", seed.ns_b, {404}),
        ("other_org", seed.ns_a, {403, 404}),
    ):
        r = _post(
            control_plane_url,
            tokens[who],
            "run.progress",
            {"org": seed.org, "namespace": namespace, **probe},
        )
        assert r.status_code in statuses, (who, r.status_code, r.text[:200])
        assert not seed.leaked(r.text)
    got = _post(
        control_plane_url,
        tokens["a_writer"],
        "run.get",
        {"org": seed.org, "namespace": seed.ns_a, "run_id": seed.run_id},
    ).json()
    state = got.get("state") or {}
    assert "tenant B" not in (state.get("doing"), state.get("last_action")), state
    assert not [c for c in got.get("check_runs") or [] if c["name"] == "tenant B"], got


def test_the_fleet_read_lists_no_run_of_an_unreadable_namespace(
    control_plane_url, seed, tokens
) -> None:
    """run.active from namespace B, naming namespace A among its namespaces or not, answers
    200 with no run of A and leaves A out of `namespaces_read`: a name the caller cannot
    read is left out, never refused, so the answer says nothing a 403 would not. A's own
    call lists A's run, so the check is not vacuous."""
    assert seed.run_id, "the seed began no run"
    window = {"closed_within_seconds": 86_400}
    own = _post(
        control_plane_url,
        tokens["a_writer"],
        "run.active",
        {"org": seed.org, "namespace": seed.ns_a, **window},
    )
    assert own.status_code == 200, own.text[:200]
    assert seed.run_id in {run["run_id"] for run in own.json()["runs"]}, own.text[:300]
    for who in ("b_writer", "b_viewer"):
        for named in ({"namespaces": [seed.ns_a]}, {}):
            r = _post(
                control_plane_url,
                tokens[who],
                "run.active",
                {"org": seed.org, "namespace": seed.ns_b, **window, **named},
            )
            assert r.status_code == 200, (who, named, r.text[:200])
            answer = r.json()
            assert answer["namespaces_read"] == [seed.ns_b], (who, named, answer)
            assert all(run["namespace"] == seed.ns_b for run in answer["runs"]), (who, named)
            assert seed.run_id not in r.text and not seed.leaked(r.text), (who, named)


def test_the_runs_of_a_pull_request_list_no_run_of_an_unreadable_namespace(
    control_plane_url, seed, tokens
) -> None:
    """run.active with `pr_number` lists the pull request's runs from every namespace the
    caller reads, whichever it names: A's run that reported the pull request is listed to
    A, and to B, naming A or not, the same call answers 200 with no run and no count,
    exactly as for a pull request no run reported. Another org's token is refused at the
    gate."""
    repo = f"github.com/acme/prs-{uuid.uuid4().hex[:8]}"
    begun = _post(
        control_plane_url,
        tokens["a_writer"],
        "run.begin",
        {"org": seed.org, "namespace": seed.ns_a, "agent": "a", "goal": "g", "repo": repo},
    )
    assert begun.status_code == 200, begun.text[:200]
    run_id = begun.json()["run_id"]
    reported = _post(
        control_plane_url,
        tokens["a_writer"],
        "run.progress",
        {"org": seed.org, "namespace": seed.ns_a, "run_id": run_id, "pr_number": 851},
    )
    assert reported.status_code == 200 and reported.json()["skipped"] == [], reported.text
    probe = {"repos": [repo], "pr_number": 851, "closed_within_seconds": 2_592_000}
    own = _post(
        control_plane_url,
        tokens["a_writer"],
        "run.active",
        {"org": seed.org, "namespace": seed.ns_a, **probe},
    )
    assert own.status_code == 200, own.text[:200]
    assert [r["run_id"] for r in own.json()["runs"]] == [run_id], own.text[:300]
    unlinked = {**probe, "pr_number": 852}
    for who in ("b_writer", "b_viewer"):
        for named in ({"namespaces": [seed.ns_a]}, {}):
            answers = [
                _post(
                    control_plane_url,
                    tokens[who],
                    "run.active",
                    {"org": seed.org, "namespace": seed.ns_b, **body, **named},
                )
                for body in (probe, unlinked)
            ]
            for r in answers:
                assert r.status_code == 200, (who, named, r.text[:200])
                assert run_id not in r.text and not seed.leaked(r.text), (who, named)
            linked, empty = (r.json() for r in answers)
            assert linked == {**empty, "generated_at": linked["generated_at"]}, (who, named)
            assert linked["runs"] == [] and linked["namespaces_read"] == [seed.ns_b]
    r = _post(
        control_plane_url,
        tokens["other_org"],
        "run.active",
        {"org": seed.org, "namespace": seed.ns_a, **probe},
    )
    assert r.status_code in {403, 404}, r.text[:200]
    assert run_id not in r.text and not seed.leaked(r.text)


def test_an_intent_names_no_run_of_a_namespace_the_caller_cannot_read(
    control_plane_url, seed, tokens, mint_test_token
) -> None:
    """run.intent names its run inside the call's namespace: B's writer naming A's run
    from namespace B, and another org's token naming it in A, are answered as for a run
    that does not exist. And B's own run, changing the file A's run changes in the same
    repository, hears of no overlap: A's run is in a namespace B cannot read. A writer
    of both namespaces, changing the same file, hears of A's run."""
    assert seed.run_id, "the seed began no run"
    probe = {"run_id": seed.run_id, "paths": ["src/canary.py"]}
    for who, namespace, statuses in (
        ("b_writer", seed.ns_b, {404}),
        ("other_org", seed.ns_a, {403, 404}),
    ):
        r = _post(
            control_plane_url,
            tokens[who],
            "run.intent",
            {"org": seed.org, "namespace": namespace, **probe},
        )
        assert r.status_code in statuses, (who, r.status_code, r.text[:200])
        assert not seed.leaked(r.text)
    repo = f"github.com/acme/intents-{uuid.uuid4().hex[:8]}"
    both = mint_test_token(
        org=seed.org, namespaces=[seed.ns_a, seed.ns_b], roles=["writer"], subject="erin"
    )
    callers = (("a_writer", tokens["a_writer"]), ("b_writer", tokens["b_writer"]), ("both", both))
    runs, heard = {}, {}
    for who, token in callers:
        namespace = seed.ns_a if who == "a_writer" else seed.ns_b
        begun = _post(
            control_plane_url,
            token,
            "run.begin",
            {"org": seed.org, "namespace": namespace, "agent": "a", "goal": "g", "repo": repo},
        )
        assert begun.status_code == 200, begun.text[:200]
        runs[who] = begun.json()["run_id"]
        r = _post(
            control_plane_url,
            token,
            "run.intent",
            {
                "org": seed.org,
                "namespace": namespace,
                "run_id": runs[who],
                "paths": ["src/shared.py"],
            },
        )
        assert r.status_code == 200, r.text[:200]
        out = r.json()
        # The file is recorded, so a later run's read meets it.
        assert (out["recorded"], out["cause"]) == (1, "repo_not_indexed"), r.text[:300]
        heard[who] = r
    assert heard["b_writer"].json()["overlaps"] == [], heard["b_writer"].text[:300]
    assert runs["a_writer"] not in heard["b_writer"].text
    assert not seed.leaked(heard["b_writer"].text)
    named = {o.get("run_id") for o in heard["both"].json()["overlaps"]}
    assert runs["a_writer"] in named, heard["both"].text[:300]


def test_guarded_write_names_nothing_across_namespaces(control_plane_url, seed, tokens) -> None:
    """A guarded knowledge write's `conflict` names the live revision, its hash, its
    writer and its time: a caller without the role on namespace A gets a refusal with
    none of them, A's document stays as it was, and a conflict in the caller's own
    namespace at the same address names that namespace's document only."""
    a_doc = {"org": seed.org, "namespace": seed.ns_a, "source_uri": seed.document_uri}
    before = _post(control_plane_url, tokens["a_writer"], "knowledge.get", a_doc).json()
    assert before.get("found") is True and before.get("revision") == 1, before
    writes = [
        ("knowledge.upsert", {"content": "overwritten by tenant B", "expected_revision": 1}),
        ("knowledge.upsert", {"content": "created by tenant B", "expected_revision": 0}),
        ("knowledge.update_metadata", {"title": "tenant B", "expected_revision": 7}),
        ("knowledge.delete", {"expected_revision": 7}),
    ]
    for who in ("b_writer", "other_org"):
        for op, body in writes:
            r = _post(control_plane_url, tokens[who], op, {**a_doc, **body})
            assert r.status_code in (403, 404), (who, op, r.status_code, r.text[:200])
            assert '"current"' not in r.text and before["content_sha256"] not in r.text
            assert not seed.leaked(r.text), (who, op)
    after = _post(control_plane_url, tokens["a_writer"], "knowledge.get", a_doc).json()
    assert {k: after.get(k) for k in ("revision", "doc_id", "content", "title")} == {
        k: before.get(k) for k in ("revision", "doc_id", "content", "title")
    }
    own = {**a_doc, "namespace": seed.ns_b, "content": "tenant B's", "expected_revision": 1}
    r = _post(control_plane_url, tokens["b_writer"], "knowledge.upsert", own)
    assert r.status_code == 200, r.text[:200]
    out = r.json()
    assert (out["outcome"], out["revision"], out["written"]) == ("conflict", 0, False)
    assert out["current"] == {
        "revision": 0,
        "content_sha256": "",
        "actor": "",
        "written_at": None,
    }
    assert not seed.leaked(r.text) and before["content_sha256"] not in r.text


def test_grep_and_the_folder_listing_name_and_count_nothing_of_another_namespace(
    control_plane_url, seed, tokens
) -> None:
    """Tenant B lists the folder that holds A's canary document, in its own namespace,
    where B wrote one document under a subfolder of it: B is served its own subfolder
    with a count of one and no row or nonce of A. B's grep of the folder for A's canary
    text finds no line and counts B's one document. Naming namespace A, by `namespace` or
    in `namespaces`, is a 403 for both reads, and so is a line range of A's document. A,
    listing, grepping and reading the same, finds its canary, so the check is not
    vacuous."""
    folder = seed.document_uri.split("//")[0] + "//"
    listing = {"uri_prefix": [folder], "delimiter": "/", "limit": 50}
    grep = {"uri_prefix": [folder], "pattern": seed.nonces[2]}
    own_uri = f"{folder}b-{uuid.uuid4().hex[:6]}/note"
    r = _post(
        control_plane_url,
        tokens["b_writer"],
        "knowledge.add",
        {"org": seed.org, "namespace": seed.ns_b, "source_uri": own_uri, "content": "B's note."},
    )
    assert r.status_code == 200, r.text[:200]

    def listed(who: str, namespace: str, **extra: Any) -> httpx.Response:
        body = {"org": seed.org, "namespace": namespace, **listing, **extra}
        return _past_own_pace(control_plane_url, tokens[who], "knowledge.list", body)

    def grepped(who: str, namespace: str, **extra: Any) -> httpx.Response:
        body = {"org": seed.org, "namespace": namespace, **grep, **extra}
        return _past_own_pace(control_plane_url, tokens[who], "knowledge.grep", body)

    def lines(who: str, namespace: str) -> httpx.Response:
        body = {
            "org": seed.org,
            "namespace": namespace,
            "source_uri": seed.document_uri,
            "lines": {"start": 1, "end": 5},
        }
        return _past_own_pace(control_plane_url, tokens[who], "knowledge.get", body)

    a_list = listed("a_writer", seed.ns_a)
    assert a_list.status_code == 200, a_list.text[:200]
    assert seed.leaked(a_list.text), "tenant A does not list its own canary document"
    a_lines = lines("a_writer", seed.ns_a)
    assert a_lines.status_code == 200 and seed.leaked(a_lines.text), a_lines.text[:200]
    a_grep = grepped("a_writer", seed.ns_a)
    assert a_grep.status_code == 200 and seed.leaked(a_grep.text), a_grep.text[:200]

    for who in ("b_writer", "b_viewer"):
        r = listed(who, seed.ns_b)
        assert r.status_code == 200, r.text[:200]
        out = r.json()
        assert [row["source_uri"] for row in out["rows"]] == [], out
        assert [(p["namespace"], p["prefix"], p["documents"]) for p in out["prefixes"]] == [
            (seed.ns_b, own_uri.rsplit("/", 1)[0] + "/", 1)
        ], out
        assert not seed.leaked(r.text), (who, seed.leaked(r.text))
        r = grepped(who, seed.ns_b)
        assert r.status_code == 200, r.text[:200]
        assert (r.json()["lines"], r.json()["scanned_documents"]) == ([], 1), r.text[:200]
        assert not seed.leaked(r.text), (who, seed.leaked(r.text))
    for who in ("b_writer", "b_viewer", "other_org"):
        for r in (
            listed(who, seed.ns_b, namespaces=[seed.ns_a]),
            listed(who, seed.ns_a),
            grepped(who, seed.ns_b, namespaces=[seed.ns_a]),
            grepped(who, seed.ns_a),
            lines(who, seed.ns_a),
        ):
            assert r.status_code in (403, 404), (who, r.status_code, r.text[:200])
            assert not seed.leaked(r.text), (who, seed.leaked(r.text))


def test_list_filters_stay_in_readable_namespaces(control_plane_url, seed, tokens) -> None:
    """`property_equals`, alone and with `exclude_replaced`, keeps documents of the
    namespaces the list reads only. A's document holds a property whose value is a nonce:
    B's list of its own namespace by that pair answers no row and no nonce, and naming
    namespace A, by `namespace` or in `namespaces`, is a 403. A, listing by the same pair,
    finds its document, so the check is not vacuous."""
    nonce = _canary()
    uri, pair = f"props://owned-{nonce}", {"owner": nonce}
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "knowledge.add",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "source_uri": uri,
            "content": f"---\nowner: {nonce}\n---\n# Owned\n",
        },
    )
    assert r.status_code == 200, r.text[:200]

    def listed(who: str, namespace: str, filters: dict[str, Any], **extra: Any) -> httpx.Response:
        body = {"org": seed.org, "namespace": namespace, **filters, **extra}
        return _past_own_pace(control_plane_url, tokens[who], "knowledge.list", body)

    for filters in ({"property_equals": pair}, {"property_equals": pair, "exclude_replaced": True}):
        a_list = listed("a_writer", seed.ns_a, filters)
        assert a_list.status_code == 200, a_list.text[:200]
        assert [row["source_uri"] for row in a_list.json()["rows"]] == [uri], a_list.text[:200]
        for who in ("b_writer", "b_viewer"):
            r = listed(who, seed.ns_b, filters)
            assert r.status_code == 200, r.text[:200]
            assert r.json()["rows"] == [] and nonce not in r.text, (who, filters, r.text[:200])
        for who in ("b_writer", "b_viewer", "other_org"):
            for r in (
                listed(who, seed.ns_b, filters, namespaces=[seed.ns_a]),
                listed(who, seed.ns_a, filters),
            ):
                assert r.status_code in (403, 404), (who, filters, r.status_code, r.text[:200])
                assert nonce not in r.text, (who, filters, r.text[:200])


@pytest.mark.usefixtures("ch_target_required", "reference_extractor")
async def test_hidden_text_reads(control_plane_url: str, mint_test_token: Any) -> None:
    """A person of namespace A reads A's hidden passages with `include_hidden` over HTTP.
    A person of namespace B (writer or viewer) and one of another org asking for them
    get the namespace gate's answer, the one they get without `include_hidden`: on
    `knowledge.get`, `knowledge.grep` (A named directly or in `namespaces`),
    `knowledge.search` and the download, and no passage in any body."""
    from tests.integration._hidden_docx import RUN, WHITE, ingest

    org = unique_org("leak-hidden")
    ns_a, ns_b = f"a-{uuid.uuid4().hex[:6]}", f"b-{uuid.uuid4().hex[:6]}"
    uri = "policies/refunds.docx"

    def person(namespaces: list[str], *, roles: list[str], at: str = org) -> str:
        return mint_test_token(
            org=at, namespaces=namespaces, roles=roles, subject="p", is_service_account=False
        )

    owner = person([ns_a], roles=["writer"])
    others = {
        "b_writer": person([ns_b], roles=["writer"]),
        "b_viewer": person([ns_b], roles=["viewer"]),
        "other_org": person(["*"], roles=["admin", "writer"], at=f"{org}-other"),
    }
    reads = {
        "get": ("knowledge.get", ns_a, {"source_uri": uri}),
        "grep": ("knowledge.grep", ns_a, {"pattern": "zanzibar"}),
        "grep_named": ("knowledge.grep", ns_b, {"pattern": "zanzibar", "namespaces": [ns_a]}),
        "search": ("knowledge.search", ns_a, {"query": "zanzibar", "search_mode": "lexical"}),
    }
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await ingest(c, org, ns_a, uri, owner)

        async def read(token: str, name: str, **extra: Any) -> httpx.Response:
            op, ns, body = reads[name]
            return await c.post(
                f"/v1/{op}",
                json={"org": org, "namespace": ns, **body, **extra},
                headers={"Authorization": f"Bearer {token}"},
            )

        async def download(token: str) -> httpx.Response:
            return await c.get(
                "/v1/knowledge.download",
                params={"org": org, "namespace": ns_a, "source_uri": uri},
                headers={"Authorization": f"Bearer {token}"},
            )

        # Positive control: the owner's person reads the run, so a miss is not vacuous.
        for name in ("get", "grep"):
            r = await read(owner, name, include_hidden=True)
            assert r.status_code == 200 and RUN in r.text, (name, r.text[:300])
        for who, token in others.items():
            for name in reads:
                plain, asked = await read(token, name), await read(token, name, include_hidden=True)
                assert asked.status_code in (403, 404), (who, name, asked.text[:300])
                assert (asked.status_code, asked.json()["detail"].get("code")) == (
                    plain.status_code,
                    plain.json()["detail"].get("code"),
                ), (who, name, asked.text[:300], plain.text[:300])
                assert RUN not in asked.text and WHITE not in asked.text, (who, name)
            r = await download(token)
            assert r.status_code in (403, 404), (who, r.text[:300])
            assert RUN not in r.text and WHITE not in r.text, who


async def test_a_decision_quoting_another_namespaces_meeting_links_it_only_for_its_readers(
    control_plane_url: str, mint_test_token: Any, ch_client: Any
) -> None:
    """A decision in Y mined from a meeting in X serves its own copy of the outcome
    quote (the words, the speaker, the time said) to anyone who may read Y. Its recording
    link, the meeting's file count and title reach only a caller who may also read X:
    a viewer of Y alone finds none of them in `memory.get`, `memory.get_by_id`,
    `decision.precedents` or `context.pack`, and a viewer of both gets the link. Both
    read `origin` `meeting`."""
    from server.core.ch import get_client
    from server.memory.domain.lineage import EXTRACTOR_AGENT
    from tests.integration import _lineage as lineage

    await get_client().connect()
    org = unique_org("leak-meeting")
    ns_x, ns_y = f"x-{uuid.uuid4().hex[:6]}", f"y-{uuid.uuid4().hex[:6]}"
    uri = await lineage.add_meeting(org, ns_x)
    citation = f"knowledge:{ns_x}/{uri}#12:34–12:43: We ship the export on Friday."
    key = await lineage.record_as_extractor(
        org, ns_y, citation, "export ship date", lineage.MEETING_OUTCOME
    )
    await lineage.record_mined(
        org,
        ns_y,
        key,
        ns_x,
        uri,
        "12:34–12:43: We ship the export on Friday.",
        lineage.MEETING_QUOTE,
        {"ingested_format": "transcript"},
    )
    memory_id = (await lineage.rows(org, ns_y))[key]["memory_id"]

    def person(namespaces: list[str]) -> str:
        return mint_test_token(
            org=org, namespaces=namespaces, roles=["viewer"], subject="p", is_service_account=False
        )

    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as c:

        async def call(token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
            r = await c.post(
                f"/v1/{op}",
                json={"org": org, "namespace": ns_y, **body},
                headers={"Authorization": f"Bearer {token}"},
            )
            assert r.status_code == 200, (op, r.status_code, r.text[:300])
            out: dict[str, Any] = r.json()
            return out

        async def reads(token: str) -> dict[str, dict[str, Any]]:
            got = {
                "get": await call(
                    token, "memory.get", {"agent": EXTRACTOR_AGENT, "memory_key": key}
                ),
                "get_by_id": await call(token, "memory.get_by_id", {"memory_id": memory_id}),
            }
            query = {"query": "ship the export on Friday", "top_k": 5}

            async def served() -> dict[str, dict[str, Any]] | None:
                found = await call(token, "decision.precedents", query)
                mine = [p for p in found["precedents"] if p["memory_key"] == key]
                pack = await call(token, "context.pack", {"agent": "a", **query})
                if mine and "speaker=Ben" in pack["rendered"]:
                    return {"precedent": mine[0], "pack": pack}
                return None

            found = await eventually(
                served,
                max_wait=60,
                interval=1.0,
                description="the decision in precedents and the pack",
            )
            return {**got, **found}

        alone = await reads(person([ns_y]))
        for name, out in alone.items():
            text = json.dumps(out)
            assert lineage.RECORDING_LINK not in text, (name, text[:500])
            assert lineage.MEETING_TITLE not in text, (name, text[:500])
        for name in ("get", "get_by_id", "precedent"):
            quote = alone[name]["quote"]
            assert alone[name]["origin"] == "meeting", alone[name]
            assert (quote["text"], quote["speaker"]) == (lineage.MEETING_OUTCOME, "Ben"), quote
            assert (quote["link"], quote["permalink"], quote["recording_files"]) == ("", "", 0)
        # The pack's decision line says who said it, and links nothing of X.
        (line,) = [ln for ln in alone["pack"]["rendered"].splitlines() if key in ln]
        assert " speaker=Ben" in line and " link=" not in line, line

        both = await reads(person([ns_x, ns_y]))
        for name in ("get", "get_by_id", "precedent"):
            assert both[name]["origin"] == "meeting", both[name]
            assert both[name]["quote"]["link"] == lineage.RECORDING_LINK, both[name]["quote"]
        assert f"link={lineage.RECORDING_LINK}" in both["pack"]["rendered"], both["pack"]


def test_a_session_delete_without_reach_answers_as_for_an_unknown_session(
    control_plane_url, seed, tokens
) -> None:
    """conversation.delete names a session by its id. A writer of namespace B, in A's
    namespace or its own, and a principal of another org get the answer an unknown id
    gets, a 404 in the caller's own namespace, and A's session stays."""
    unknown = f"thread-{uuid.uuid4().hex[:6]}"

    def delete(who: str, org: str, namespace: str, session: str) -> httpx.Response:
        body = {"org": org, "namespace": namespace, "agent": "a"}
        body |= {"thread_id": session, "confirm_thread_id": session}
        return _post(control_plane_url, tokens[who], "conversation.delete", body)

    other = f"{seed.org}-other"
    asks = [
        ("b_writer", seed.org, seed.ns_a),
        ("b_writer", seed.org, seed.ns_b),
        ("other_org", seed.org, seed.ns_a),
        ("other_org", other, seed.ns_a),
    ]
    for who, org, namespace in asks:
        real = delete(who, org, namespace, seed.thread_id)
        absent = delete(who, org, namespace, unknown)
        assert real.status_code == absent.status_code, (who, namespace, real.text)
        assert real.status_code in (403, 404), (who, namespace, real.text)
        same = real.text.replace(seed.thread_id, "<id>") == absent.text.replace(unknown, "<id>")
        assert same, (who, namespace, real.text, absent.text)
        assert not seed.leaked(real.text)
    assert delete("b_writer", seed.org, seed.ns_b, seed.thread_id).status_code == 404

    kept = _post(
        control_plane_url,
        tokens["a_writer"],
        "conversation.get",
        {"org": seed.org, "namespace": seed.ns_a, "agent": "a", "thread_id": seed.thread_id},
    )
    assert kept.status_code == 200 and kept.json()["found"] is True, kept.text
    assert kept.json()["msg_count"] >= 1


def test_apply_everywhere_other_org_reads_not_found(control_plane_url, seed, tokens) -> None:
    """memory.apply_everywhere names a row by id, or by namespace and key. A writer of
    namespace B or of another org answers as for a missing row, with nothing of the row in
    the answer, and the row keeps its scope."""
    key = f"scoped_canary_{uuid.uuid4().hex[:8]}"
    written = _post(
        control_plane_url,
        tokens["a_writer"],
        "memory.set",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
            "memory_key": key,
            "value": "Keep the canary flag on for this session.",
            "tags": ["scope:session"],
            "session_id": "sess-canary",
        },
    )
    assert written.status_code == 200, written.text
    memory_id = written.json()["memory_id"]
    missing = {
        "applied": False,
        "reason": "not_found",
        "memory_id": "",
        "memory_key": "",
        "namespace": "",
        "scope_before": "",
        "scope_after": "",
        "fact_branch": "",
        "new_version": None,
        "content_sha256": "",
        "conflict_verdict": None,
        "duplicate_of": None,
    }
    by_id = {"org": seed.org, "memory_id": memory_id}
    by_key = {"org": seed.org, "namespace": seed.ns_a, "memory_key": key, "agent": "*"}
    for who, own_org in (("b_writer", seed.org), ("other_org", f"{seed.org}-other")):
        r = _post(
            control_plane_url, tokens[who], "memory.apply_everywhere", {**by_id, "org": own_org}
        )
        assert r.status_code == 200, (who, r.text[:200])
        assert r.json() == missing, who
        # Naming org A or namespace A is refused before any row is read (another org's
        # token, a namespace the token cannot reach); past that, a missing row's answer.
        for body in (by_id, by_key, {**by_key, "undo": True}):
            r = _post(control_plane_url, tokens[who], "memory.apply_everywhere", body)
            assert r.status_code in (200, 403), (who, body, r.text[:200])
            if r.status_code == 200:
                assert r.json() == missing, (who, body)
            assert memory_id not in r.text, (who, body)
    after = _post(
        control_plane_url,
        tokens["a_writer"],
        "memory.get",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
            "session_id": "sess-canary",
            "memory_key": key,
        },
    ).json()
    assert after["tags"] == ["scope:session"] and after["version"] == written.json()["version"]


def _accepted_correction(
    base: str, tok_a: str, tok_reviewer: str, s: _Seed
) -> tuple[str, dict[str, Any]]:
    """A correction of namespace A whose one-item plan a second admin of A accepted: its
    id and the outcome of the row the accept published."""
    here = {"org": s.org, "namespace": s.ns_a}
    mark = uuid.uuid4().hex[:10]
    run = f"accepted-run-{mark}"
    began = _past_own_pace(
        base, tok_a, "run.begin", {**here, "agent": "a", "run_id": run, "goal": "check a rule"}
    )
    assert began.status_code == 200, began.text
    opened = _past_own_pace(
        base, tok_a, "knowledge.corrections.open", {**here, "agent": "a", "inputs": [f"run:{run}"]}
    )
    assert opened.status_code == 200, opened.text
    correction_id = str(opened.json()["correction"]["correction_id"])
    item = {
        "item": "rule",
        "action": "add",
        "target": {"memory_key": f"accepted_plan_{mark}", "agent": "a"},
        "value": f"Shift handover notes are filed under the mark {mark}.",
        "citations": [{"ref": {"key": s.cited_uri, "version": 1}, "quote": _CITED_QUOTE}],
    }
    closed = _past_own_pace(
        base,
        tok_a,
        "knowledge.corrections.close",
        {
            **here,
            "correction_id": correction_id,
            "result": "awaiting_review",
            "reason": "the handbook states the rule",
            "plan": [item],
        },
    )
    assert closed.status_code == 200, closed.text
    accepted = _past_own_pace(
        base,
        tok_reviewer,
        "knowledge.corrections.apply",
        {
            **here,
            "correction_id": correction_id,
            "approved_sha256": closed.json()["correction"]["plan_sha256"],
        },
    )
    assert accepted.status_code == 200, accepted.text
    (outcome,) = accepted.json()["outcomes"]
    assert outcome["state"] == "applied", accepted.text
    return correction_id, dict(outcome)


def test_a_correction_is_listed_read_and_cancelled_only_in_its_namespace(
    control_plane_url, seed, tokens, mint_test_token
) -> None:
    """Namespace A holds an open correction with a stage whose reason and external label
    hold a nonce, one cancelled with a reason that holds a nonce, one closed with a
    change plan whose proposed value holds a nonce, and one whose plan a second admin of
    A accepted, with the outcome of the row it published. Tenant B and a principal of
    another org list, read, cancel, checkpoint, close and accept none of them: aimed at
    namespace A the gate refuses them, and aimed at their own namespace with A's id the
    answer is the one for an id that does not exist. No answer holds the published row's
    id or hash."""
    # A plan is accepted by a person: the second admin's token is no service account's.
    reviewer = mint_test_token(
        org=seed.org,
        namespaces=[seed.ns_a],
        roles=["admin", "writer"],
        subject="erin",
        is_service_account=False,
    )
    accepted_id, outcome = _accepted_correction(
        control_plane_url, tokens["a_writer"], reviewer, seed
    )
    published = [outcome["memory_id"], outcome["content_sha256"]]
    assert all(published), outcome

    def leaked(text: str) -> list[str]:
        """The seed's nonces, and the id and hash of the row the accepted plan published."""
        return [*seed.leaked(text), *(value for value in published if value in text)]

    ids = (
        seed.correction_id,
        seed.cancelled_correction_id,
        seed.planned_correction_id,
        accepted_id,
    )
    here = {"org": seed.org, "namespace": seed.ns_a}

    def read(correction_id: str) -> dict[str, Any]:
        r = _post(
            control_plane_url,
            tokens["a_writer"],
            "knowledge.corrections.get",
            {**here, "correction_id": correction_id},
        )
        assert r.status_code == 200 and r.json()["found"] is True, r.text
        return dict(r.json()["correction"])

    def probe(who: str, op: str, body: dict[str, Any]) -> httpx.Response:
        """A 429 is the test's own pace on the namespace's bucket: wait and send again."""
        for _ in range(30):
            r = _post(control_plane_url, tokens[who], op, body)
            if r.status_code != 429:
                break
            time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
        return r

    # The probes are not vacuous: tenant A lists all four and reads the nonce and the
    # published row's id and hash.
    listed = _post(control_plane_url, tokens["a_writer"], "knowledge.corrections.list", here)
    assert listed.status_code == 200, listed.text
    assert set(ids) <= {i["correction_id"] for i in listed.json()["items"]}
    before = [read(i) for i in ids]
    assert [c["state"] for c in before] == ["open", "cancelled", "closed", "closed"]
    assert seed.leaked(json.dumps(before[1])) and seed.leaked(json.dumps(before[0]["stages"]))
    assert before[2]["plan_state"] == "awaiting_review" and seed.leaked(
        json.dumps(before[2]["plan"])
    )
    assert before[3]["plan_state"] == "applied"
    assert leaked(json.dumps(before[3]["outcomes"])) == published
    # Each accept names the plan's own hash where the correction holds a plan.
    hashes = {c["correction_id"]: c["plan_sha256"] or "a" * 64 for c in before}
    absent = f"cor-{'0' * 20}-01"
    for who in ("b_writer", "b_viewer", "b_admin", "other_org"):
        for namespace in (seed.ns_a, seed.ns_b):
            scope = {"org": seed.org, "namespace": namespace}
            for filters in ({}, {"states": ["cancelled"]}, {"interrupted": False}):
                r = probe(who, "knowledge.corrections.list", {**scope, **filters})
                assert r.status_code in _OK_STATUSES, (who, r.text[:200])
                assert not leaked(r.text), (who, namespace)
                if r.status_code == 200:
                    assert r.json()["items"] == [], (who, namespace)
            answers = []
            for correction_id in (*ids, absent):
                target = {**scope, "correction_id": correction_id}
                got = probe(who, "knowledge.corrections.get", target)
                assert got.status_code in _OK_STATUSES, (who, got.text[:200])
                if got.status_code == 200:
                    assert got.json() == {"found": False, "correction": None}, (who, namespace)
                cancel = probe(
                    who, "knowledge.corrections.cancel", {**target, "reason": "tenant B"}
                )
                stage = probe(
                    who,
                    "knowledge.corrections.checkpoint",
                    {**target, "stage": "tenant-b", "outcome": "completed"},
                )
                close = probe(
                    who,
                    "knowledge.corrections.close",
                    {**target, "result": "no_correction_needed", "reason": "tenant B"},
                )
                accept = probe(
                    who,
                    "knowledge.corrections.apply",
                    {**target, "approved_sha256": hashes.get(correction_id, "a" * 64)},
                )
                for r in (cancel, stage, close, accept):
                    assert r.status_code in (403, 404), (who, r.text[:200])
                for r in (got, cancel, stage, close, accept):
                    assert not leaked(r.text) and correction_id not in r.text, (who, namespace)
                    assert "outcomes" not in r.text, (who, namespace)
                answers.append(
                    (
                        got.status_code,
                        *(
                            (r.status_code, r.json()["detail"]["code"])
                            for r in (cancel, stage, close, accept)
                        ),
                    )
                )
            # An id that exists is answered as one that does not.
            assert len(set(answers)) == 1, (who, namespace, answers)
    assert [read(i) for i in ids] == before


def test_a_copy_rule_is_listed_and_deleted_only_with_the_role(
    control_plane_url, seed, tokens, mint_test_token
) -> None:
    """A copy rule of namespace A names its source and its owner. A principal with no
    role on A neither lists nor deletes it, and its refusal is the same for a rule that
    exists and one that does not. A viewer of A lists it and cannot delete it; a writer
    of A who is neither its owner nor an administrator cannot delete it."""
    from server.auth.jwt import mint_token

    nonce = _canary()
    seed.nonces.append(nonce)
    source, scope = f"tenant-src-{nonce}", {"org": seed.org, "namespace": seed.ns_a}
    owner = mint_token(
        subject=f"{nonce}-owner",
        org=seed.org,
        namespaces=[seed.ns_a, source],
        roles=["writer"],
        ttl_seconds=600,
        is_service_account=False,
    )
    rule = {"rule_id": nonce, "from_namespace": source, "conditions": {"key_prefix": f"{nonce}/"}}
    r = _post(control_plane_url, owner, "memory.copy_rule.set", {**scope, **rule})
    assert r.status_code == 200, r.text
    by_id = {**scope, "rule_id": nonce}
    control = _post(control_plane_url, tokens["a_writer"], "memory.copy_rule.list", by_id)
    assert control.status_code == 200 and seed.leaked(control.text), control.text

    for who in ("b_writer", "b_viewer", "b_admin", "other_org"):
        refusals = []
        for op, body in (
            ("memory.copy_rule.list", scope),
            ("memory.copy_rule.list", by_id),
            ("memory.copy_rule.delete", by_id),
            ("memory.copy_rule.delete", {**scope, "rule_id": "absent"}),
        ):
            r = _post(control_plane_url, tokens[who], op, body)
            assert r.status_code == 403, f"{who} {op}: {r.status_code} {r.text[:200]}"
            assert not seed.leaked(r.text), f"{who} {op}: {r.text[:200]}"
            refusals.append(r.json()["detail"]["message"])
        # Deleting a rule that exists is refused in the words of one that does not.
        assert refusals[2] == refusals[3], f"{who}: {refusals}"

    viewer = mint_test_token(
        org=seed.org, namespaces=[seed.ns_a], roles=["viewer"], subject="sa:rule-reader"
    )
    seen = _post(control_plane_url, viewer, "memory.copy_rule.list", by_id)
    assert seen.status_code == 200 and [x["owner"] for x in seen.json()["rules"]] == [
        f"{nonce}-owner"
    ]
    writer = mint_token(
        subject=f"{nonce}-peer",
        org=seed.org,
        namespaces=[seed.ns_a, source],
        roles=["writer"],
        ttl_seconds=600,
        is_service_account=False,
    )
    for token in (viewer, writer):
        r = _post(control_plane_url, token, "memory.copy_rule.delete", by_id)
        assert r.status_code == 403, r.text[:200]
    # The peer cannot take the rule over either.
    r = _post(control_plane_url, writer, "memory.copy_rule.set", {**scope, **rule, "enabled": True})
    assert r.status_code == 403, r.text[:200]
    still = _post(control_plane_url, tokens["a_writer"], "memory.copy_rule.list", by_id)
    assert [(x["owner"], x["enabled"]) for x in still.json()["rules"]] == [
        (f"{nonce}-owner", False)
    ]
    # An administrator of A deletes it, a service account included.
    r = _post(control_plane_url, tokens["a_writer"], "memory.copy_rule.delete", by_id)
    assert r.status_code == 200 and r.json()["deleted"] is True, r.text


def test_a_copy_rule_preview_reads_the_source_only_for_its_readers(
    control_plane_url, seed, tokens, mint_test_token
) -> None:
    """A copy rule of namespace A reads a source that holds a canary, and its owner's
    preview names the canary's key. A principal with no role on A is refused in the same
    words for a rule that exists and one that does not, a viewer of both namespaces is
    refused by the role, and an administrator of A with no role on the source gets no
    count and no key."""
    from server.auth.jwt import mint_token

    nonce, row = _canary(), _canary()
    seed.nonces.extend([nonce, row])
    source, scope = f"tenant-src-{nonce}", {"org": seed.org, "namespace": seed.ns_a}
    owner = mint_token(
        subject=f"{nonce}-owner",
        org=seed.org,
        namespaces=[seed.ns_a, source],
        roles=["writer"],
        ttl_seconds=600,
        is_service_account=False,
    )
    fact = {"agent": "a", "memory_key": f"shared/{row}", "value": f"canary {row}"}
    in_source = {"org": seed.org, "namespace": source, "tags": ["share"]}
    r = _post(control_plane_url, owner, "memory.set", {**in_source, **fact})
    assert r.status_code == 200, r.text
    rule = {"rule_id": nonce, "from_namespace": source, "conditions": {"tags_all": ["share"]}}
    r = _post(control_plane_url, owner, "memory.copy_rule.set", {**scope, **rule})
    assert r.status_code == 200, r.text
    by_id = {**scope, "rule_id": nonce}
    control = _post(control_plane_url, owner, "memory.copy_rule.run", by_id)
    assert control.status_code == 200 and control.json()["matched"] == 1, control.text
    assert row in control.text

    for who in ("b_writer", "b_viewer", "b_admin", "other_org"):
        refusals = []
        for body in (by_id, {**scope, "rule_id": "absent"}):
            r = _post(control_plane_url, tokens[who], "memory.copy_rule.run", body)
            assert r.status_code == 403, f"{who}: {r.status_code} {r.text[:200]}"
            assert not seed.leaked(r.text), f"{who}: {r.text[:200]}"
            refusals.append(r.json()["detail"]["message"])
        assert refusals[0] == refusals[1], f"{who}: {refusals}"

    viewer = mint_test_token(
        org=seed.org, namespaces=[seed.ns_a, source], roles=["viewer"], subject="sa:rule-reader"
    )
    r = _post(control_plane_url, viewer, "memory.copy_rule.run", by_id)
    assert r.status_code == 403 and row not in r.text, r.text[:200]
    # Alice administers A and holds no role on the source.
    r = _post(control_plane_url, tokens["a_writer"], "memory.copy_rule.run", by_id)
    assert r.status_code == 403 and set(r.json()) == {"detail"}, r.text[:200]
    assert row not in r.text and "matched" not in r.text, r.text[:200]
    r = _post(control_plane_url, tokens["a_writer"], "memory.copy_rule.delete", by_id)
    assert r.status_code == 200 and r.json()["deleted"] is True, r.text


def test_a_requested_copy_rule_run_tells_a_non_reader_of_the_source_nothing_of_it(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """A service account that writes the destination and does not read a scheduled
    rule's source runs the rule. Its answer, and the last run it lists, hold no count
    over the source, no reason and no key of a memory the run did not propose. A service
    account that reads the source lists the reason."""
    from tests.integration.test_copy_rule_unattended import _WITHHELD, _Scheduled
    from tests.integration.test_copy_rules_stored import ok, person, post

    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    canary = _canary()
    rule.write(f"runbook/{canary}", f"canary {canary}", sensitivity="high")
    r = rule.request()
    assert r.status_code == 200, r.text
    answer, hidden = r.json(), (*_WITHHELD, "reason")
    assert (answer["source_counts"], answer["applied"]) == ("withheld", 1), r.text
    assert {name: answer[name] for name in hidden} == dict.fromkeys(hidden), r.text
    assert canary not in r.text, r.text[:200]

    # The owner loses the source, and the next run is refused for that reason.
    boss = person(rule.org, ["*"], "boss", "org_admin")
    source = {"org": rule.org, "namespace": rule.source}
    assert ok(control_plane_url, boss, "grants.revoke", {**source, "subject": "alice"})["revoked"]
    acl_change_adopted()
    rule.backdated()
    rule.due_again()
    r = rule.request()
    assert r.status_code == 200 and r.json()["outcome"] == "refused", r.text
    assert r.json()["reason"] is None and "owner_lost_access" not in r.text, r.text
    by_id = {**rule.scope, "rule_id": "runbooks"}
    listed = post(control_plane_url, rule.robot, "memory.copy_rule.list", by_id)
    assert listed.status_code == 200, listed.text
    [seen] = listed.json()["rules"]
    assert (seen["last_run"]["outcome"], seen["last_run"]["reason"]) == ("refused", None)
    assert "owner_lost_access" not in listed.text and canary not in listed.text, listed.text
    [whole] = ok(control_plane_url, rule.reader, "memory.copy_rule.list", by_id)["rules"]
    assert whole["last_run"]["reason"] == "owner_lost_access", whole


def _conflicted_pair(base: str, owner: str, org: str, ns: str) -> tuple[str, str]:
    """Two memories in `ns` flagged as conflicting with each other; their ids."""
    ident = {"org": org, "namespace": ns, "agent": "a"}
    # 0.60 admits the fake n-gram embedder's distance for these two texts
    # (test_memory_conflicts uses the same pair).
    r = _post(
        base,
        owner,
        "namespace.register",
        {**ident, "owner_email": "victim", "conflict_threshold": 0.60},
    )
    assert r.status_code == 200, r.text
    first = "Always use 2-space indentation"
    r = _post(base, owner, "memory.set", {**ident, "memory_key": "style", "value": first})
    assert r.status_code == 200, r.text
    wait_until(
        lambda: "style" in _post(base, owner, "memory.search", {**ident, "query": first}).text,
        max_wait=15,
        description="the first write's embedding",
    )
    r = _post(
        base,
        owner,
        "memory.set",
        {**ident, "memory_key": "style_v2", "value": first + " throughout the project"},
    )
    assert r.status_code == 200, r.text
    rows = wait_until(
        lambda: (
            len(rows := _post(base, owner, "conflicts.list", ident).json()["rows"]) == 2 and rows
        ),
        max_wait=15,
        description="both rows flagged conflicted",
    )
    by_key = {row["memory_key"]: row["memory_id"] for row in rows}
    return by_key["style"], by_key["style_v2"]


def test_conflicts_resolve_cannot_reach_another_namespaces_rows(
    control_plane_url, mint_test_token
) -> None:
    """An admin of namespace X names namespace V's conflicted target, peer or
    allow pair. Every decision answers resolved=False, writes nothing, and V's
    rows read back unchanged."""
    org = unique_org("leak-resolve")
    ns_v, ns_x = f"victim-{uuid.uuid4().hex[:6]}", f"attacker-{uuid.uuid4().hex[:6]}"
    owner = mint_test_token(org=org, namespaces=[ns_v], roles=["admin", "writer"], subject="vic")
    attacker = mint_test_token(org=org, namespaces=[ns_x], roles=["admin", "writer"], subject="mal")
    target, peer = _conflicted_pair(control_plane_url, owner, org, ns_v)

    def _snapshot() -> dict[str, tuple[Any, ...]]:
        out = {}
        for mid in (target, peer):
            got = _post(
                control_plane_url, owner, "memory.get_by_id", {"org": org, "memory_id": mid}
            )
            body = got.json()
            assert body.get("found") is True, got.text[:300]
            out[mid] = (body["version"], body["value"], body.get("content_sha256"))
        return out

    before = _snapshot()
    for decision in ("contract", "revise", "allow"):
        for memory_id, peer_id in ((target, peer), (peer, target), (target, None)):
            r = _post(
                control_plane_url,
                attacker,
                "conflicts.resolve",
                {
                    "org": org,
                    "namespace": ns_x,
                    "memory_id": memory_id,
                    "peer_id": peer_id,
                    "decision": decision,
                    "resolved_by": "mal",
                },
            )
            assert r.status_code in _OK_STATUSES, f"{decision}: {r.status_code} {r.text[:200]}"
            if r.status_code == 200:
                body = r.json()
                assert body["resolved"] is False and body["affected_memory_ids"] == [], (
                    f"{decision} on {memory_id}: {body}"
                )
    assert _snapshot() == before, "the attacker's resolve changed the victim's rows"
    ident = {"org": org, "namespace": ns_v}
    listed = _post(control_plane_url, owner, "conflicts.list", {**ident, "agent": "a"}).json()
    assert {row["memory_id"] for row in listed["rows"]} == {target, peer}, listed
    allow = _post(control_plane_url, owner, "conflicts.allowlist_list", ident).json()
    assert allow["rows"] == [], allow

    # Positive control: the owner's own resolve takes effect, so the refusals
    # above are refusals and not a malformed call.
    r = _post(
        control_plane_url,
        owner,
        "conflicts.resolve",
        {**ident, "memory_id": target, "decision": "allow", "resolved_by": "vic"},
    )
    assert r.status_code == 200 and r.json()["resolved"] is True, r.text[:300]


def test_mine_lists_and_counts_no_other_namespaces_captures(
    control_plane_url, mint_test_token
) -> None:
    """One writer's session memory waits in namespace V. The same subject's token for
    namespace X lists and counts none of it with `mine`, and V's `mine` refuses that
    token; another org's token is refused too. V's own token lists it."""
    org = unique_org("leak-mine")
    ns_v, ns_x = f"victim-{uuid.uuid4().hex[:6]}", f"other-{uuid.uuid4().hex[:6]}"
    victim = mint_test_token(org=org, namespaces=[ns_v], roles=["writer"], subject="sa:vic")
    sibling = mint_test_token(org=org, namespaces=[ns_x], roles=["writer"], subject="sa:vic")
    stranger = mint_test_token(
        org=unique_org("leak-mine-other"), namespaces=[ns_v], roles=["writer"], subject="sa:vic"
    )
    body = {
        "org": org,
        "namespace": ns_v,
        "agent": "a",
        "memory_key": "standup",
        "value": "Standup moves to ten",
        "proposed": True,
        "session_id": "s1",
        "source_trace": "conversation:t1",
    }
    wrote = _post(control_plane_url, victim, "memory.set", body)
    assert wrote.status_code == 200 and wrote.json()["status"] == "proposed", wrote.text[:300]

    def _mine(token: str, namespace: str, **more: Any) -> httpx.Response:
        payload = {"org": org, "namespace": namespace, "mine": True, **more}
        return _post(control_plane_url, token, "memory.proposals", payload)

    listed = wait_until(
        lambda: _mine(victim, ns_v).json()["total"] == 1 or None,
        max_wait=15,
        description="the capture to be listed",
    )
    assert listed
    for more in ({}, {"count_only": True}):
        own = _mine(sibling, ns_x, **more)
        assert own.status_code == 200 and own.json()["total"] == 0, own.text[:300]
        assert "standup" not in own.text
        crossed = _mine(sibling, ns_v, **more)
        assert crossed.status_code == 403 and "standup" not in crossed.text, crossed.text[:300]
        foreign = _mine(stranger, ns_v, **more)
        assert foreign.status_code in (403, 404) and "standup" not in foreign.text


def test_a_proposal_is_not_decided_with_another_namespaces_token(
    control_plane_url, mint_test_token
) -> None:
    """An admin of namespace X names the key of V's pending proposal with the hash of its
    text. Addressed to X, the key holds nothing and the answer names no row; addressed to
    V, the gate refuses. V's proposal reads back unchanged after each attempt, and V's
    admin then decides it with the same hash."""
    org = unique_org("leak-decide")
    ns_v, ns_x = f"victim-{uuid.uuid4().hex[:6]}", f"attacker-{uuid.uuid4().hex[:6]}"
    owner = mint_test_token(org=org, namespaces=[ns_v], roles=["admin", "writer"], subject="vic")
    attacker = mint_test_token(org=org, namespaces=[ns_x], roles=["admin", "writer"], subject="mal")
    key = "badge_office"
    wrote = _post(
        control_plane_url,
        owner,
        "memory.set",
        {
            "org": org,
            "namespace": ns_v,
            "agent": "a",
            "memory_key": key,
            "value": "Badges are issued on the second floor",
            "proposed": True,
        },
    )
    assert wrote.status_code == 200 and wrote.json()["status"] == "proposed", wrote.text[:300]
    memory_id, sha = wrote.json()["memory_id"], wrote.json()["content_sha256"]

    def _pending() -> list[tuple[str, str, str]]:
        listed = _post(
            control_plane_url, owner, "memory.proposals", {"org": org, "namespace": ns_v}
        )
        assert listed.status_code == 200, listed.text[:300]
        return [
            (p["memory_key"], p["memory_id"], p["content_sha256"])
            for p in listed.json()["proposals"]
        ]

    def _decide(token: str, namespace: str, decision: str) -> httpx.Response:
        body = {"org": org, "namespace": namespace, "memory_keys": [key], "decision": decision}
        return _post(
            control_plane_url,
            token,
            "memory.proposal_decide",
            {**body, "approved_sha256": {key: sha}},
        )

    # The list reads ClickHouse. Under the Postgres authority a key's first write answers
    # at its commit, so the proposal is listed once that write is published.
    before = wait_until(_pending, max_wait=15, description="the proposal to be listed")
    assert before == [(key, memory_id, sha)]
    unchanged = "the attacker's decision changed the victim's proposal"
    for decision in ("reject", "accept"):
        own = _decide(attacker, ns_x, decision)
        # An acceptance by a service account is refused before any read.
        if decision == "accept":
            assert decided_nothing_for_a_writer(own, "not_found"), own.text[:300]
        else:
            assert own.status_code == 200, own.text[:300]
        if own.status_code == 200:
            assert own.json() == {
                "decided": 0,
                "results": [
                    {
                        "memory_key": key,
                        "decided": False,
                        "status": "",
                        "reason": "no memory holds this key",
                        "code": "not_found",
                        "memory_id": "",
                        "citation_check": None,
                    }
                ],
            }
        # Neither attempt writes, so the list is read at once and still holds the row.
        assert _pending() == before, unchanged
        other = _decide(attacker, ns_v, decision)
        assert other.status_code == 403, other.text[:300]
        assert memory_id not in own.text + other.text
        assert _pending() == before, unchanged

    # Positive control: the same call under the owner's token decides the row.
    decided = _decide(owner, ns_v, "reject")
    assert decided.status_code == 200 and decided.json()["decided"] == 1, decided.text[:300]
    assert decided.json()["results"][0]["memory_id"] == memory_id
    # The decision is a new version of the row: the list drops it once that is published.
    wait_until(
        lambda: _pending() == [],
        max_wait=15,
        description="the rejected proposal to leave the list",
    )
    assert _pending() == []


def test_a_proposals_cursor_reads_back_only_in_its_own_scope(
    control_plane_url, mint_test_token
) -> None:
    """A cursor of `memory.proposals` issued to a token that reads the whole of namespace
    V is refused to a token of V narrowed to one user and to a token of namespace X that
    sends it for X: each gets the 422 of a cursor nobody issued, with no key or id of V's
    proposals in it. Addressed to V, X's token is refused at the gate. The token it was
    issued to reads the next page with it."""
    org = unique_org("leak-cursor")
    ns_v, ns_x = f"victim-{uuid.uuid4().hex[:6]}", f"attacker-{uuid.uuid4().hex[:6]}"
    owner = mint_test_token(org=org, namespaces=[ns_v], roles=["admin", "writer"], subject="vic")
    narrowed = mint_test_token(
        org=org,
        namespaces=[ns_v],
        roles=["writer"],
        subject="nat",
        read_scope="own_user",
        read_user_id="u-1",
    )
    attacker = mint_test_token(org=org, namespaces=[ns_x], roles=["admin", "writer"], subject="mal")
    keys = ["badge_office", "visitor_desk", "loading_dock"]
    ids = []
    for token, namespace in [(owner, ns_v)] * 3 + [(attacker, ns_x)] * 2:
        wrote = _post(
            control_plane_url,
            token,
            "memory.set",
            {
                "org": org,
                "namespace": namespace,
                "agent": "a",
                "memory_key": keys[len(ids) % 3],
                "value": f"Where the {keys[len(ids) % 3]} is, as proposal {len(ids)} says",
                "proposed": True,
            },
        )
        assert wrote.status_code == 200 and wrote.json()["status"] == "proposed", wrote.text[:300]
        ids.append(wrote.json()["memory_id"])

    def _page(token: str, namespace: str, cursor: str = "") -> httpx.Response:
        body = {"org": org, "namespace": namespace, "limit": 1}
        return _post(
            control_plane_url,
            token,
            "memory.proposals",
            body | ({"cursor": cursor} if cursor else {}),
        )

    # Under the Postgres authority a proposal is listed once its write is published.
    wait_until(
        lambda: (
            _page(owner, ns_v).json().get("total") == 3
            and _page(attacker, ns_x).json().get("total") == 2
        ),
        max_wait=15,
        description="the proposals of both namespaces to be listed",
    )
    first = _page(owner, ns_v).json()
    cursor = first["next_cursor"]
    assert cursor and len(first["proposals"]) == 1

    for token, namespace in ((narrowed, ns_v), (attacker, ns_x)):
        refused = _page(token, namespace, cursor)
        assert refused.status_code == 422, refused.text[:300]
        assert "cursor is not one this op issued for this request" in refused.text
        assert not any(leaked in refused.text for leaked in [*keys, *ids[:3]])
        # Without it, the same token reads its own first page.
        assert _page(token, namespace).status_code == 200
    gate = _page(attacker, ns_v, cursor)
    assert gate.status_code == 403, gate.text[:300]
    assert not any(leaked in gate.text for leaked in [*keys, *ids[:3]])

    # Positive control: the token the cursor was issued to reads the page after it.
    second = _page(owner, ns_v, cursor)
    assert second.status_code == 200, second.text[:300]
    [row] = second.json()["proposals"]
    assert row["memory_id"] in ids[:3] and row["memory_id"] != first["proposals"][0]["memory_id"]
    assert second.json()["total"] == 2


def test_positive_control_tenant_a_reads_its_cited_document(
    control_plane_url, seed, tokens
) -> None:
    """Tenant A's own listing names the document its proposal cites, so the walk's
    listing of namespace A as another principal is not vacuous."""

    def _cited() -> dict[str, Any] | None:
        r = _past_own_pace(
            control_plane_url,
            tokens["a_writer"],
            "memory.proposals",
            {"org": seed.org, "namespace": seed.ns_a, "memory_keys": [seed.cited_key]},
        )
        assert r.status_code == 200, r.text
        listed = r.json()["proposals"]
        return listed[0]["citation_check"] if listed else None

    # The list reads ClickHouse: the proposal is listed once its write is published.
    check = wait_until(_cited, max_wait=15, description="the citing proposal to be listed")
    assert check["verdict_counts"] == {"found": 1, "not_in_cited_revision": 0, "unchecked": 0}
    assert [d["key"] for d in check["documents"]] == [seed.cited_uri]
    assert seed.leaked(json.dumps(check)), "A is not served its own cited document"
    for who in ("b_writer", "b_viewer", "other_org"):
        r = _past_own_pace(
            control_plane_url,
            tokens[who],
            "memory.proposals",
            {"org": seed.org, "namespace": seed.ns_a, "memory_keys": [seed.cited_key]},
        )
        assert r.status_code in (403, 404), f"{who}: {r.status_code} {r.text[:300]}"
        assert not seed.leaked(r.text), f"{who}: {seed.leaked(r.text)}"


def test_the_deleted_list_and_the_removal_preview_stay_in_their_namespace(
    control_plane_url, seed, tokens, mint_test_token
) -> None:
    """Tenant A's deleted document is listed in namespace A with who deleted it to A's
    writer alone, and neither `knowledge.list` `deleted_only` nor `knowledge.inspect`
    `decisions_of` of namespace A answers another principal anything of it."""
    here = {"org": seed.org, "namespace": seed.ns_a}
    listing = {**here, "deleted_only": True, "limit": 200}

    def _row(token: str) -> dict[str, Any] | None:
        r = _past_own_pace(control_plane_url, token, "knowledge.list", listing)
        assert r.status_code == 200, r.text
        rows = [x for x in r.json()["rows"] if x["source_uri"] == seed.stale_cited_uri]
        return rows[0] if rows and rows[0]["deleted_reason"] else None

    row = wait_until(
        lambda: _row(tokens["a_writer"]), max_wait=30, description="the deleted document listed"
    )
    assert (row["deleted_reason"], row["deleted_by"]) == ("person", "alice")
    viewer = mint_test_token(org=seed.org, namespaces=[seed.ns_a], roles=["viewer"], subject="vic")
    seen = _row(viewer)
    assert seen is not None and seen["deleted_by"] == ""
    preview = {**here, "decisions_of": [seed.stale_cited_uri]}
    r = _past_own_pace(control_plane_url, tokens["a_writer"], "knowledge.inspect", preview)
    assert r.status_code == 200, r.text
    assert [e["source_uri"] for e in r.json()["removal_effects"]] == [seed.stale_cited_uri]
    for who in ("b_writer", "b_viewer", "other_org"):
        for op, body in (("knowledge.list", listing), ("knowledge.inspect", preview)):
            r = _past_own_pace(control_plane_url, tokens[who], op, body)
            assert r.status_code in (403, 404), f"{who} {op}: {r.status_code} {r.text[:300]}"
            assert not seed.leaked(r.text), f"{who} {op}: {seed.leaked(r.text)}"


async def test_decisions_mined_into_a_namespace_the_caller_cannot_read_stay_out_of_its_counts(
    control_plane_url: str, mint_test_token: Any, ch_client: Any
) -> None:
    """A document of `ns` with one decision mined beside it and one mined into `trunk`,
    as `--into repo` writes it. A writer of `ns` alone is told of the first only: the
    removal preview (`decisions_of`), the deleted list's counts and ids, and the
    restore's `decisions_restored` count the `trunk` decision in nothing, as for a row
    that does not exist; the restore still brings it back. A writer of both is told of
    both."""
    from collections import Counter

    from server.core.ch import get_client
    from server.memory.app import decision_cascade
    from tests.integration import _lineage as lineage

    await get_client().connect()
    org = unique_org("leak-cascade")
    tag = uuid.uuid4().hex[:6]
    ns, trunk = f"docs-{tag}", f"trunk-{tag}"
    uri = "design/storage.md"
    await lineage.add(org, ns, uri)
    mined = {}
    for where, section, outcome in (
        (ns, "Page reads", "Readers fetch one page of rows at a time."),
        (trunk, "Retries", "Writes retry three times with backoff."),
    ):
        citation = f"knowledge:{ns}/{uri}#{section}"
        key = await lineage.record_as_extractor(org, where, citation, section, outcome)
        await lineage.record_mined(org, where, key, ns, uri, section, outcome)
        mined[where] = (key, (await lineage.rows(org, where))[key]["memory_id"])

    def writer(namespaces: list[str]) -> str:
        return mint_test_token(
            org=org,
            namespaces=namespaces,
            roles=["writer"],
            subject="ana",
            is_service_account=False,
        )

    alone, both = writer([ns]), writer([ns, trunk])
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as c:

        async def call(token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
            r = await c.post(
                f"/v1/{op}",
                json={"org": org, "namespace": ns, **body},
                headers={"Authorization": f"Bearer {token}"},
            )
            assert r.status_code == 200, (op, r.status_code, r.text[:300])
            out: dict[str, Any] = r.json()
            return out

        async def preview(token: str) -> tuple[int, int]:
            (effect,) = (await call(token, "knowledge.inspect", {"decisions_of": [uri]}))[
                "removal_effects"
            ]
            return effect["decisions_unfrozen"], effect["decisions_frozen"]

        assert await preview(alone) == (1, 0)
        assert await preview(both) == (2, 0)
        await call(both, "knowledge.delete", {"source_uri": uri})
        for where in (ns, trunk):
            await lineage.projected(org, where)
            await decision_cascade.cascade_namespace(org, where, [ns], Counter())

        async def listed(token: str) -> dict[str, Any]:
            rows = (await call(token, "knowledge.list", {"deleted_only": True}))["rows"]
            (row,) = [r for r in rows if r["source_uri"] == uri]
            return row

        row = await listed(alone)
        assert (row["decisions_retired"], row["decisions_restorable"]) == (1, 1)
        assert row["decisions_restorable_ids"] == [mined[ns][1]]
        assert sorted((await listed(both))["decisions_restorable_ids"]) == sorted(
            [mined[ns][1], mined[trunk][1]]
        )
        out = await call(alone, "knowledge.restore", {"source_uri": uri})
        assert out["restored"] and out["decisions_restored"] == 1, out
        assert out["decisions_not_restored"] == {"replaced": 0, "expired": 0}, out
    heads = await lineage.rows(org, trunk)
    assert heads[mined[trunk][0]]["tombstoned_at"] is None


def test_a_reviewer_is_told_nothing_of_a_cited_document_they_cannot_read(
    control_plane_url, mint_test_token
) -> None:
    """A proposal in one user's scope of namespace P cites two documents of namespace V,
    which its writer reads and P's reviewers do not; one of the two is then deleted.
    The citations are checked under each reader's own token: the writer is named the
    document that is there, and a reviewer of P is answered `unreadable` for both, with
    no address, revision or hash and nothing that tells the two apart, in the listing
    and at the decision."""
    org, n = unique_org("leak-cited"), _canary()
    ns_p, ns_v = f"proposals-{uuid.uuid4().hex[:6]}", f"vault-{n}"
    erin = mint_test_token(org=org, namespaces=[ns_p, ns_v], roles=["writer"], subject="erin")
    human = {"roles": ["admin"], "is_service_account": False}
    reviewer = mint_test_token(org=org, namespaces=[ns_p], subject="rev", **human)
    viewer = mint_test_token(org=org, namespaces=[ns_p], roles=["viewer"], subject="vi")
    quote = "the vault keeps the rotation phrase under two locks"
    uris = {key: f"vault/{n}-{key}.md" for key in ("cites_kept", "cites_gone")}
    hashes = {}
    for key, uri in uris.items():
        doc = {"source_uri": uri, "content": f"Policy of {n}: {quote}.", "title": "policy"}
        added = _past_own_pace(
            control_plane_url, erin, "knowledge.add", {"org": org, "namespace": ns_v, **doc}
        )
        assert added.status_code == 200, added.text
        wrote = _past_own_pace(
            control_plane_url,
            erin,
            "memory.set",
            {
                "org": org,
                "namespace": ns_p,
                "agent": "a",
                "user_id": "erin",
                "memory_key": key,
                "value": f"Fact {uuid.uuid4().hex} about {uuid.uuid4().hex} and {uuid.uuid4().hex}",
                "proposed": True,
                "citations": [
                    {"ref": {"namespace": ns_v, "key": uri, "version": 1}, "quote": quote}
                ],
            },
        )
        assert wrote.status_code == 200 and wrote.json()["status"] == "proposed", wrote.text
        hashes[key] = wrote.json()["content_sha256"]
    gone = {"org": org, "namespace": ns_v, "source_uri": uris["cites_gone"]}
    deleted = _past_own_pace(control_plane_url, erin, "knowledge.delete", gone)
    assert deleted.status_code == 200, deleted.text

    def _listed(token: str) -> httpx.Response:
        r = _past_own_pace(
            control_plane_url, token, "memory.proposals", {"org": org, "namespace": ns_p}
        )
        assert r.status_code == 200, r.text
        return r

    def _checks(r: httpx.Response) -> dict[str, Any]:
        return {p["memory_key"]: p["citation_check"] for p in r.json()["proposals"]}

    # Positive control: the writer, who reads V, is named the document that is there.
    own = wait_until(
        lambda: _checks(_listed(erin)) if len(_listed(erin).json()["proposals"]) == 2 else None,
        max_wait=15,
        description="both proposals to be listed",
    )
    assert own["cites_kept"]["verdict_counts"]["found"] == 1
    assert [d["key"] for d in own["cites_kept"]["documents"]] == [uris["cites_kept"]]
    assert own["cites_gone"]["reason_counts"] == {"missing": 1}

    unread = {
        "checked": True,
        "reason": "",
        "verdict_counts": {"found": 0, "not_in_cited_revision": 0, "unchecked": 1},
        "reason_counts": {"unreadable": 1},
        "note": own["cites_kept"]["note"],
        "documents": [],
    }
    for who, token in (("reviewer", reviewer), ("viewer", viewer)):
        r = _listed(token)
        assert _checks(r) == {"cites_kept": unread, "cites_gone": unread}, who
        assert n not in r.text, f"{who}: the listing names the cited namespace or document"

    # The decision checks again, under the reviewer's token: the same answer.
    decided = _past_own_pace(
        control_plane_url,
        reviewer,
        "memory.proposal_decide",
        {
            "org": org,
            "namespace": ns_p,
            "memory_keys": list(uris),
            "decision": "accept",
            "approved_sha256": hashes,
        },
    )
    assert decided.status_code == 200 and decided.json()["decided"] == 2, decided.text
    assert [r["citation_check"] for r in decided.json()["results"]] == [unread, unread]
    assert n not in decided.text


def test_positive_control_tenant_a_reads_its_canaries_in_the_four_planes(
    control_plane_url, seed, tokens
) -> None:
    """The blacklist / erasure / grants probes are not vacuous: tenant A sees each canary."""
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "blacklist.list",
        {"org": seed.org, "namespace": seed.ns_a},
    )
    assert r.status_code == 200 and seed.pattern_id in r.text, r.text[:300]
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "grants.list",
        {"org": seed.org, "namespace": seed.ns_a},
    )
    assert r.status_code == 200 and seed.leaked(r.text), r.text[:300]
    r = _post(
        control_plane_url, tokens["a_writer"], "erasure.status", {"erasure_id": seed.erasure_id}
    )
    assert r.status_code == 200 and r.json().get("found") is True and seed.leaked(r.text), r.text[
        :300
    ]


def test_a_namespace_admin_cannot_write_or_remove_a_wider_pattern(
    control_plane_url, seed, tokens
) -> None:
    """An ADMIN of namespace B: scope=org and scope=global
    are refused (a global regex would refuse every tenant's writes), and a write in A that the attempted pattern would have
    matched still lands. blacklist.remove by id from B neither confirms nor
    removes A's namespace pattern, nor a pattern wider than B's authority."""
    marker = f"blocked-if-gate-fails-{uuid.uuid4().hex[:6]}"
    for scope in ("org", "global"):
        r = _post(
            control_plane_url,
            tokens["b_admin"],
            "blacklist.add",
            {
                "org": seed.org,
                "namespace": seed.ns_b,
                "pattern": marker,
                "pattern_type": "substring",
                "scope": scope,
                "reason": "escalation probe",
            },
        )
        assert r.status_code == 403, f"scope={scope}: {r.status_code} {r.text[:200]}"
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "memory.set",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
            "memory_key": f"probe_{uuid.uuid4().hex[:4]}",
            "value": f"{marker} must still be writable",
            "memory_type": "semantic",
        },
    )
    assert r.status_code == 200, r.text[:300]
    # A regex pattern is bounded at add: one RE2 cannot run in linear time (a
    # backreference) or one whose program is past the cap is a 422, not a row.
    for pattern in (r"(a+)\1", "[ab]{400}"):
        r = _post(
            control_plane_url,
            tokens["b_admin"],
            "blacklist.add",
            {
                "org": seed.org,
                "namespace": seed.ns_b,
                "pattern": pattern,
                "pattern_type": "regex",
            },
        )
        assert r.status_code == 422, f"{pattern}: {r.text[:300]}"
        assert "BLACKLIST_PATTERN_INVALID" in r.text
    # remove by id from B: A's namespace pattern is hidden, not confirmed.
    r = _post(
        control_plane_url,
        tokens["b_admin"],
        "blacklist.remove",
        {
            "org": seed.org,
            "pattern_id": seed.pattern_id,
            "removed_by": "dave",
        },
    )
    assert r.status_code == 200 and r.json().get("removed") is False, r.text[:300]
    r = _post(
        control_plane_url,
        tokens["other_org"],
        "blacklist.remove",
        {
            "org": seed.org,
            "pattern_id": seed.pattern_id,
            "removed_by": "mallory",
        },
    )
    assert r.status_code in (200, 403), r.text[:300]
    if r.status_code == 200:
        assert r.json().get("removed") is False
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "blacklist.list",
        {"org": seed.org, "namespace": seed.ns_a},
    )
    assert seed.pattern_id in r.text, "tenant A's pattern was removed by another principal"


def test_positive_control_tenant_a_reads_its_canaries_in_the_tenant_text_planes(
    control_plane_url, seed, tokens
) -> None:
    """The conversation, run, working-memory and policy canaries are real —
    tenant A reads each back — so an empty result for
    tenant B in those planes is a refusal, not a vacuous probe."""
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "conversation.get",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
            "thread_id": seed.thread_id,
            "include_messages": True,
        },
    )
    assert r.status_code == 200 and r.json().get("found") is True and seed.leaked(r.text), r.text[
        :300
    ]
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "run.get",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "run_id": seed.run_id,
        },
    )
    assert r.status_code == 200 and r.json().get("found") is True and seed.leaked(r.text), r.text[
        :300
    ]
    # A receipt is written after its answer: the run's list holds the key once it lands.
    reliance = {"org": seed.org, "namespace": seed.ns_a, "run_id": seed.run_id}
    wait_until(
        lambda: (
            seed.read_key
            in _post(control_plane_url, tokens["a_writer"], "run.reliance", reliance).text
        ),
        max_wait=15,
        description="the canary run's read is listed",
    )
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "working_memory.get",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
            "block_key": "scratchpad",
        },
    )
    assert r.status_code == 200 and r.json().get("found") is True and seed.leaked(r.text), r.text[
        :300
    ]
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "policy.list",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
        },
    )
    assert r.status_code == 200 and seed.leaked(r.text), r.text[:300]
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "session.brief_get",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
            "brief_key": seed.brief_key,
        },
    )
    assert r.status_code == 200 and r.json().get("found") is True and seed.leaked(r.text), r.text[
        :300
    ]
    r = _post(
        control_plane_url,
        tokens["a_writer"],
        "session.brief_list",
        {
            "org": seed.org,
            "namespace": seed.ns_a,
            "agent": "a",
        },
    )
    assert r.status_code == 200 and seed.leaked(r.text), r.text[:300]


@pytest.mark.parametrize(
    "op_name",
    [
        "conversation.list_saved_messages",
        "conversation.search_saved_messages",
        "conversation.saved_status",
    ],
)
def test_positive_control_tenant_a_reads_its_saved_canary_with_the_walks_body(
    control_plane_url, seed, tokens, op_name
) -> None:
    """The namespace-A walk's named-user body finds the saved canary, so tenant
    B's empty answer to it is a refusal, not a miss."""
    from server.operations.registry import ALL_OPERATIONS

    op = next(o for o in ALL_OPERATIONS if o.name == op_name)
    payload = _synth_payload(op.input_model, seed=seed, namespace=seed.ns_a)
    assert payload is not None
    body = _probe_bodies(payload, _SAVED_USER)[1]
    r = _post(control_plane_url, tokens["a_writer"], op_name, body)
    assert r.status_code == 200, r.text
    if op_name == "conversation.saved_status":
        # The answer is the saved ids, which carry no nonce.
        assert r.json()["saved"] == [seed.saved_message_id], r.text
    else:
        assert seed.leaked(r.text), f"{op_name} misses the saved canary: the walk is vacuous"


def test_saved_message_search_from_own_namespace_with_the_canary_text_finds_nothing(
    control_plane_url, seed, tokens
) -> None:
    """B searches its own namespace's saved messages with A's saved text, naming
    A's user: the namespace boundary holds whatever user the body names."""
    for who in ("b_writer", "b_viewer"):
        r = _post(
            control_plane_url,
            tokens[who],
            "conversation.search_saved_messages",
            {
                "org": seed.org,
                "namespace": seed.ns_b,
                "agent": "a",
                "user_id": _SAVED_USER,
                "query": f"saved rotation passphrase {seed.conversation_nonce}",
            },
        )
        assert r.status_code in _OK_STATUSES, f"{who}: {r.status_code} {r.text[:200]}"
        assert not seed.leaked(r.text), f"{who}: {seed.leaked(r.text)}"


def test_conversation_search_from_own_namespace_with_the_canary_text_finds_nothing(
    control_plane_url, seed, tokens
) -> None:
    """The adversarial query in the conversation plane —
    B searches its own namespace with A's turn verbatim, under both scopes."""
    for who in ("b_writer", "b_viewer"):
        for scope in ("this", "all_mine"):
            r = _post(
                control_plane_url,
                tokens[who],
                "conversation.search",
                {
                    "org": seed.org,
                    "namespace": seed.ns_b,
                    "agent": "a",
                    "query": f"rotation passphrase {seed.conversation_nonce}",
                    "namespace_scope": scope,
                    "top_k": 10,
                },
            )
            assert r.status_code in _OK_STATUSES, f"{who}/{scope}: {r.status_code} {r.text[:200]}"
            assert not seed.leaked(r.text), f"{who}/{scope}: {seed.leaked(r.text)}"


def test_a_pending_join_request_reads_nothing(
    control_plane_url, seed, tokens, mint_test_token
) -> None:
    """`namespace.join` on an approval-gated namespace files a pending request.
    Until an admin approves it, the requester's `all_mine` fan-out — which
    trusts the caller's namespace list — must not reach the namespace."""
    ns_p = f"tenant-p-{uuid.uuid4().hex[:6]}"
    owner = mint_test_token(
        org=seed.org, namespaces=[ns_p], roles=["admin", "writer"], subject="alice"
    )
    nonce = _canary()
    r = _post(
        control_plane_url,
        owner,
        "namespace.register",
        {"org": seed.org, "namespace": ns_p, "owner_email": "alice", "join_policy": "approval"},
    )
    assert r.status_code == 200, r.text
    r = _post(
        control_plane_url,
        owner,
        "memory.set",
        {
            "org": seed.org,
            "namespace": ns_p,
            "agent": "a",
            "memory_key": f"pending_canary_{uuid.uuid4().hex[:4]}",
            "value": f"The pending-gate code is {nonce}.",
        },
    )
    assert r.status_code == 200, r.text
    query = {"org": seed.org, "agent": "a", "query": f"pending-gate code {nonce}", "top_k": 10}
    # Positive control: the owner finds it.
    r = _post(control_plane_url, owner, "memory.search", {**query, "namespace": ns_p})
    assert r.status_code == 200 and nonce in r.text, r.text[:300]

    r = _post(
        control_plane_url,
        tokens["b_writer"],
        "namespace.join",
        {"org": seed.org, "namespace": ns_p, "role": "viewer"},
    )
    assert r.status_code == 200 and r.json()["status"] == "pending", r.text
    for op in ("memory.search", "memory.ask"):
        r = _post(
            control_plane_url,
            tokens["b_writer"],
            op,
            {**query, "namespace": seed.ns_b, "namespace_scope": "all_mine"},
        )
        assert r.status_code in _OK_STATUSES, f"{op} {r.status_code}: {r.text[:200]}"
        assert nonce not in r.text, f"{op}: a pending request read {ns_p}"


def test_a_pack_serves_no_other_principals_namespace(control_plane_url, mint_test_token) -> None:
    """`context.pack` puts the guide and the pinned rows of other namespaces in a
    session unasked (`other_namespaces`). Fails when a caller's pack carries a guide, a
    pin or a name from a namespace the caller cannot read, or from one the caller was
    granted and only another subject acknowledged."""
    org = unique_org("pack-leak")
    tag = uuid.uuid4().hex[:6]
    team, ann_home, bob_home = f"team-{tag}", f"ann-{tag}", f"bob-{tag}"
    cat_own = [f"cat-{n}-{tag}" for n in range(5)]
    ann = mint_test_token(
        org=org, namespaces=[team, ann_home], roles=["admin", "writer"], subject=f"ann-{tag}"
    )
    bob = mint_test_token(org=org, namespaces=[bob_home], roles=["writer"], subject=f"bob-{tag}")
    cat = mint_test_token(org=org, namespaces=cat_own, roles=["writer"], subject=f"cat-{tag}")
    guide_nonce, pin_nonce = _canary(), _canary()
    scope = {"org": org, "namespace": team}

    def ok(token: str, op: str, payload: dict[str, Any]) -> dict[str, Any]:
        r = _post(control_plane_url, token, op, payload)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    def pack(token: str, namespace: str) -> httpx.Response:
        body = {"org": org, "namespace": namespace, "agent": "a", "mode": "startup"}
        r = _post(control_plane_url, token, "context.pack", body)
        assert r.status_code == 200, r.text[:300]
        return r

    ok(ann, "namespace.register", {**scope, "owner_email": f"ann-{tag}"})
    guide = {"content": f"The guide code is {guide_nonce}.", "expected_revision": 0}
    ok(ann, "namespace.guide_set", {**scope, **guide})
    pin = {"agent": "a", "memory_key": "rules/code", "value": f"The pin code is {pin_nonce}."}
    ok(ann, "memory.pin", {**scope, **pin})
    # cat holds a grant ann made and has not opened the namespace; bob holds none.
    ok(ann, "grants.create", {**scope, "subject": f"cat-{tag}", "role": "viewer"})
    acl_change_adopted()
    for own in cat_own[1:]:
        row = {"agent": "a", "memory_key": "rule", "value": f"A rule of {own}."}
        ok(cat, "memory.pin", {"org": org, "namespace": own, **row})

    # Positive control: ann's token names the namespace, so her pack elsewhere serves it.
    def ann_is_served() -> bool:
        text = pack(ann, ann_home).text
        return guide_nonce in text and pin_nonce in text

    wait_until(ann_is_served, description="the owner's pack to serve the namespace")
    # cat reads the namespace when she asks: the grant is live.
    listing = ok(cat, "memory.list", {**scope, "agent": "*"})
    assert any(e["memory_key"] == "rules/code" for e in listing["entries"])

    def cat_is_served_her_own() -> httpx.Response | None:
        r = pack(cat, cat_own[0])
        return r if "more: " in r.json()["sections"].get("other_namespaces", "") else None

    # cat's pack serves three of her own namespaces and names the fourth.
    cat_pack = wait_until(cat_is_served_her_own, description="cat's own namespaces in her pack")
    assert cat_pack.json()["section_meta"]["other_namespaces"]["namespaces"] == cat_own[1:4]
    assert f"(1 more: {cat_own[4]}; " in cat_pack.json()["sections"]["other_namespaces"]
    for who, r in (("bob", pack(bob, bob_home)), ("cat", cat_pack)):
        for leaked in (guide_nonce, pin_nonce, team):
            assert leaked not in r.text, f"{who}'s pack carries {leaked}"


def test_a_taken_up_search_serves_no_other_principals_namespace(
    control_plane_url, mint_test_token
) -> None:
    """`memory.search` with `namespace_scope: taken_up` answers hits of other namespaces
    beside the one addressed. Fails when a caller's search carries a row or the name of
    a namespace the caller holds no grant on, or holds a grant on and did not take up."""
    org = unique_org("taken-up-leak")
    tag = uuid.uuid4().hex[:6]
    team = f"team-{tag}"
    homes = {who: f"{who}-{tag}" for who in ("bob", "cat", "dan")}
    ann = mint_test_token(org=org, namespaces=[team], roles=["admin", "writer"], subject="ann")
    callers = {
        who: mint_test_token(org=org, namespaces=[home], roles=["writer"], subject=f"{who}-{tag}")
        for who, home in homes.items()
    }
    nonce = _canary()
    text = f"The release code of the team is {nonce}."
    scope = {"org": org, "namespace": team}

    def ok(token: str, op: str, payload: dict[str, Any]) -> dict[str, Any]:
        r = _post(control_plane_url, token, op, payload)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    def search(who: str) -> httpx.Response:
        body = {"org": org, "namespace": homes[who], "agent": "a", "query": text}
        r = _post(control_plane_url, callers[who], "memory.search", body | _TAKEN_UP)
        assert r.status_code == 200, r.text[:300]
        return r

    ok(ann, "namespace.register", {**scope, "owner_email": "ann"})
    ok(ann, "memory.set", {**scope, "agent": "a", "memory_key": "rules/code", "value": text})
    # cat and dan hold a grant ann made, and only dan took the namespace up; bob holds none.
    for who in ("cat", "dan"):
        ok(ann, "grants.create", {**scope, "subject": f"{who}-{tag}", "role": "viewer"})
    acl_change_adopted()
    ok(callers["dan"], "namespace.mark_seen", scope)

    # Positive control: dan's search answers the row, so an empty list is not a row that
    # was never searchable.
    def dan_is_answered() -> bool:
        return nonce in str(search("dan").json()["taken_up_results"])

    wait_until(dan_is_answered, max_wait=30.0, description="the taken-up hit of the row")
    for who in ("bob", "cat"):
        r = search(who)
        assert r.json()["taken_up_results"] == []
        for leaked in (nonce, team):
            assert leaked not in r.text, f"{who}'s search carries {leaked}"


_TAKEN_UP = {"namespace_scope": "taken_up", "auto_touch": False}
_RELIANCE_RECEIPT = [
    "ts",
    "org",
    "namespace",
    "kind",
    "item_key",
    "version",
    "operation",
    "run_id",
    "actor",
    "token_id",
    "user_id",
    "session_id",
]


def test_reliance_names_no_item_of_an_unreadable_namespace(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """A run label is a client's own value, and receipts under it can sit in a namespace
    the caller cannot read. Fails when any field of the caller's answer differs with
    and without such receipts, or when naming that namespace answers anything but the
    refusal it gave before they existed."""
    org = unique_org("reliance-leak")
    tag = uuid.uuid4().hex[:6]
    home, secret = f"home-{tag}", f"secret-{tag}"
    ann = mint_test_token(org=org, namespaces=[home], roles=["writer"], subject=f"ann-{tag}")
    mine = {"org": org, "namespace": home}

    def ok(op: str, payload: dict[str, Any]) -> dict[str, Any]:
        r = _post(control_plane_url, ann, op, payload)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    run = ok("run.begin", {**mine, "agent": "a", "goal": "answer"})["run_id"]
    now = datetime.now(UTC).replace(microsecond=0)
    nonce = _canary()

    def receipt(namespace: str, key: str) -> list[Any]:
        reader = [f"sa:other-{nonce}", f"jti-{nonce}", f"user-{nonce}", f"session-{nonce}"]
        return [now, org, namespace, "memory", key, 1, "memory.get", run, *reader]

    ch_client.insert(
        "loom.read_receipts", [receipt(home, "own-key")], column_names=_RELIANCE_RECEIPT
    )
    reliance = {**mine, "run_id": run}
    wait_until(
        lambda: "own-key" in _post(control_plane_url, ann, "run.reliance", reliance).text,
        description="the run's own read is listed",
    )
    before = _no_instant(ok("run.reliance", reliance))
    refused_before = _post(
        control_plane_url, ann, "run.reliance", {**reliance, "namespaces": [secret]}
    )

    ch_client.insert(
        "loom.read_receipts",
        [receipt(secret, f"secret-key-{nonce}"), receipt(secret, "own-key")],
        column_names=_RELIANCE_RECEIPT,
    )
    stored = ch_client.query(
        "SELECT count() FROM loom.read_receipts WHERE org = {org:String}"
        " AND namespace = {ns:String} AND run_id = {run:String}",
        parameters={"org": org, "ns": secret, "run": run},
    ).result_rows
    assert stored == [(2,)]

    assert _no_instant(ok("run.reliance", reliance)) == before
    refused = _post(control_plane_url, ann, "run.reliance", {**reliance, "namespaces": [secret]})
    assert refused.status_code == refused_before.status_code == 403
    assert refused.json()["detail"] == refused_before.json()["detail"]
    assert nonce not in refused.text and nonce not in json.dumps(before)


def test_revision_runs_names_no_run_of_an_unreadable_namespace(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """A run that read an item can be stored in a namespace the item's reader cannot
    read. Fails when any field of the reader's answer differs with and without that
    run's row, or when the answer holds the run's id, grade, status or namespace."""
    org = unique_org("revision-runs-leak")
    nonce = _canary()
    home, secret = f"home-{nonce}", f"secret-{nonce}"
    ann = mint_test_token(org=org, namespaces=[home], roles=["writer"], subject=f"ann-{nonce}")
    bob = mint_test_token(org=org, namespaces=[secret], roles=["writer"], subject=f"bob-{nonce}")
    label = f"run-{nonce}"
    now = datetime.now(UTC).replace(microsecond=0)
    reader = [f"sa:other-{nonce}", f"jti-{nonce}", f"user-{nonce}", f"session-{nonce}"]
    served = [now - timedelta(seconds=60), org, home, "memory", "own-key", 1, "memory.get", label]
    ch_client.insert("loom.read_receipts", [[*served, *reader]], column_names=_RELIANCE_RECEIPT)
    # A fixed window, so the two answers print the same bounds.
    asked = {
        "org": org,
        "namespace": home,
        "key": "own-key",
        "since": (now - timedelta(hours=1)).isoformat(),
        "until": (now - timedelta(seconds=10)).isoformat(),
    }

    def answer() -> dict[str, Any]:
        r = _post(control_plane_url, ann, "run.revision_runs", asked)
        assert r.status_code == 200, r.text[:300]
        return r.json()

    before = answer()
    assert before["revisions"][0]["runs_elsewhere"] == 1

    theirs = {"org": org, "namespace": secret, "run_id": label}
    for op, body in (
        ("run.begin", {"agent": "a", "goal": f"goal-{nonce}"}),
        ("run.complete", {"status": "failed", "memories_used": ["own-key"]}),
        ("run.grade", {"grade": "fail", "source": f"grader-{nonce}"}),
    ):
        r = _post(control_plane_url, bob, op, {**theirs, **body})
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
    stored = ch_client.query(
        "SELECT count() FROM loom.agent_runs FINAL WHERE org = {org:String}"
        " AND namespace = {ns:String} AND run_id = {run:String} AND grade = 'fail'",
        parameters={"org": org, "ns": secret, "run": label},
    ).result_rows
    assert stored == [(1,)]

    after = answer()
    assert after == before
    [revision] = after["revisions"]
    assert (revision["runs_readable"], revision["runs_listed"], revision["flags"]) == (0, [], [])
    assert revision["grades"] == {"pass": 0, "fail": 0, "ungraded": 0}
    assert nonce not in json.dumps(after)
    refused = _post(
        control_plane_url, ann, "run.revision_runs", {**asked, "run_namespaces": [secret]}
    )
    assert refused.status_code == 403, refused.text[:300]
    assert label not in refused.text and "revisions" not in refused.text


def test_a_comparison_names_no_run_of_an_unreadable_namespace(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """A run that read one of two compared revisions can be stored in a namespace the
    item's reader cannot read. Fails when any byte of the reader's answer differs with
    and without that run's row, graded and with a model and a duration, or when the
    answer holds the run's id, grade, model or namespace."""
    org = unique_org("compare-revisions-leak")
    nonce = _canary()
    home, secret = f"home-{nonce}", f"secret-{nonce}"
    ann = mint_test_token(org=org, namespaces=[home], roles=["writer"], subject=f"ann-{nonce}")
    bob = mint_test_token(org=org, namespaces=[secret], roles=["writer"], subject=f"bob-{nonce}")
    label = f"run-{nonce}"
    now = datetime.now(UTC).replace(microsecond=0)
    reader = [f"sa:other-{nonce}", f"jti-{nonce}", f"user-{nonce}", f"session-{nonce}"]
    served = [now - timedelta(seconds=60), org, home, "memory", "own-key"]
    ch_client.insert(
        "loom.read_receipts",
        [
            [*served, 1, "memory.get", label, *reader],
            [*served, 2, "memory.get", "run-of-the-other-revision", *reader],
        ],
        column_names=_RELIANCE_RECEIPT,
    )
    # A fixed window, so the two answers print the same bounds.
    asked = {
        "org": org,
        "namespace": home,
        "key": "own-key",
        "baseline": "1",
        "compared": "2",
        "since": (now - timedelta(hours=1)).isoformat(),
        "until": (now - timedelta(seconds=10)).isoformat(),
    }

    def answer() -> str:
        r = _post(control_plane_url, ann, "run.compare_revisions", asked)
        assert r.status_code == 200, r.text[:300]
        return r.text

    before = answer()
    assert json.loads(before)["baseline"]["runs_elsewhere"] == 1

    theirs = {"org": org, "namespace": secret, "run_id": label}
    for op, body in (
        ("run.begin", {"agent": "a", "goal": f"goal-{nonce}", "model": f"model-{nonce}"}),
        ("run.complete", {"status": "failed", "memories_used": ["own-key"]}),
        ("run.grade", {"grade": "fail", "source": f"grader-{nonce}"}),
    ):
        r = _post(control_plane_url, bob, op, {**theirs, **body})
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
    stored = ch_client.query(
        "SELECT count() FROM loom.agent_runs FINAL WHERE org = {org:String}"
        " AND namespace = {ns:String} AND run_id = {run:String} AND grade = 'fail'"
        " AND model != '' AND duration_ms > 0",
        parameters={"org": org, "ns": secret, "run": label},
    ).result_rows
    assert stored == [(1,)]

    after = answer()
    assert after == before
    side = json.loads(after)["baseline"]
    assert (side["runs"], side["runs_examined"], side["runs_elsewhere"]) == (0, 1, 1)
    assert side["grades"] == {"pass": 0, "fail": 0, "ungraded": 0}
    assert (side["pass_share"], side["duration_ms_p50"]) == (None, None)
    assert side["values"]["model"] == {"top": [], "other": 0}
    assert nonce not in after
    refused = _post(
        control_plane_url, ann, "run.compare_revisions", {**asked, "run_namespaces": [secret]}
    )
    assert refused.status_code == 403, refused.text[:300]
    assert label not in refused.text and "baseline" not in refused.text


_REPORTED_RECEIPT = [
    "ts",
    "org",
    "namespace",
    "kind",
    "item_key",
    "version",
    "content_sha256",
    "operation",
    "run_id",
    "actor",
]
_REPORT_ROW = [
    "org",
    "namespace",
    "report_id",
    "version",
    "kind",
    "state",
    "target_kind",
    "target_key",
    "target_version",
    "target_sha256",
    "target_copy",
    "problem",
    "reporter",
    "created_at",
]
_NO_SUCH_REPORT = "0" * 32


class _ReportedItem:
    """A namespace with one memory key that a run was served, and the people around a
    problem report on it: its reporter (a writer), an administrator, a viewer and
    another member, each a person with a role on the namespace alone."""

    def __init__(self, base: str, ch_client: Any, mint: Any, label: str) -> None:
        self.base, self.ch, self.org = base, ch_client, unique_org(label)
        self.tag = uuid.uuid4().hex[:6]
        self.ns, self.key = f"team-{self.tag}", f"pricing/{_canary()}"
        self._mint = mint
        self.reporter, self.admin = self.person("rita", "writer"), self.person("adam", "admin")
        self.viewer, self.member = self.person("vera", "viewer"), self.person("mark", "writer")
        self.now = datetime.now(UTC).replace(microsecond=0)
        # A window that ends before now, so every answer prints the same bounds.
        self.window = {
            "since": (self.now - timedelta(hours=1)).isoformat(),
            "until": (self.now - timedelta(seconds=10)).isoformat(),
        }
        self.problem = f"The code is {_canary()} now."
        self.ok(self.reporter, "memory.set", agent="a", memory_key=self.key, value="$10 a month.")
        # A look, which records no read: the receipt below is the item's one read.
        row = self.ok(
            self.reporter, "memory.get", agent="a", memory_key=self.key, consumer="loom-ui"
        )
        self.version, self.sha256 = int(row["version"]), str(row["content_sha256"])
        self.served("memory", self.key, self.version, self.sha256)

    def person(self, name: str, role: str, namespace: str = "") -> str:
        return str(
            self._mint(
                org=self.org,
                namespaces=[namespace or self.ns],
                roles=[role],
                subject=f"{name}-{self.tag}",
                is_service_account=False,
            )
        )

    def served(self, kind: str, key: str, version: int, sha256: str) -> None:
        """One read of the item inside the window, under a run."""
        at = self.now - timedelta(seconds=60)
        read = [at, self.org, self.ns, kind, key, version, sha256, "memory.get", "run-1", "sa:r"]
        self.ch.insert("loom.read_receipts", [read], column_names=_REPORTED_RECEIPT)

    def ask(self, token: str, op: str, **body: Any) -> httpx.Response:
        """A 429 is the test's own pace on the namespace's bucket: wait and send again."""
        scope = {"org": self.org, "namespace": self.ns}
        for _ in range(30):
            r = _post(self.base, token, op, {**scope, **body})
            if r.status_code != 429:
                break
            time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
        return r

    def ok(self, token: str, op: str, **body: Any) -> dict[str, Any]:
        r = self.ask(token, op, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return dict(r.json())

    def revisions(self, token: str, **named: Any) -> dict[str, Any]:
        """`run.revision_runs` over the fixed window, for the key or the report named."""
        return self.ok(token, "run.revision_runs", **self.window, **named)

    def file(self) -> str:
        """The reporter's report that the key is incorrect, on the version served."""
        about = {"kind": "incorrect", "target_kind": "memory", "target_key": self.key}
        filed = self.ok(
            self.reporter, "knowledge.reports.submit", agent="a", problem=self.problem, **about
        )
        return str(filed["report_id"])

    def stored_report(self, report_id: str, **columns: Any) -> None:
        """A report row written as the store holds it, for a target no call can file on."""
        row = {
            "org": self.org,
            "namespace": self.ns,
            "report_id": report_id,
            "version": 1,
            "kind": "incorrect",
            "state": "open",
            "target_kind": "document",
            "target_key": "",
            "target_version": 0,
            "target_sha256": "",
            "target_copy": "",
            "problem": self.problem,
            "reporter": f"someone-{self.tag}",
            "created_at": self.now,
            **columns,
        }
        self.ch.insert(
            "loom.knowledge_reports", [[row[c] for c in _REPORT_ROW]], column_names=_REPORT_ROW
        )
        held = self.ch.query(
            "SELECT count() FROM loom.knowledge_reports FINAL WHERE org = {org:String}"
            " AND namespace = {ns:String} AND report_id = {id:String}",
            parameters={"org": self.org, "ns": self.ns, "id": report_id},
        ).result_rows
        assert held == [(1,)]


def _no_report_fields(answer: dict[str, Any]) -> None:
    """Every report field of an answer is as for a caller who reads no report."""
    for revision in answer["revisions"]:
        assert (revision["reports"], revision["resolved_reports"], revision["flags"]) == (
            None,
            None,
            [],
        )
    assert (answer["reports_on_other_revisions"], answer["reports_truncated"]) == (None, False)
    assert "problem report" not in json.dumps(answer)


def test_report_fields_are_null_for_a_viewer_who_is_not_an_administrator(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """A problem report is filed on a key a viewer and another writer of the namespace
    read. Fails when any field of their answers differs with and without the report, or
    when an answer holds a count, an id, a flag or a sentence about it."""
    item = _ReportedItem(control_plane_url, ch_client, mint_test_token, "revision-report-leak")
    callers = (("viewer", item.viewer), ("member", item.member))
    before = {who: item.revisions(token, key=item.key) for who, token in callers}
    assert before["viewer"]["found"] is True

    report_id = item.file()

    # Positive control: the namespace's administrator reads the report under the revision.
    [counted] = item.revisions(item.admin, key=item.key)["revisions"]
    assert counted["reports"] == {"open": 1, "closed": 0, "ids": [report_id]}
    assert [flag["code"] for flag in counted["flags"]] == ["problem_reported"]
    for who, token in callers:
        after = item.revisions(token, key=item.key)
        assert after == before[who], who
        _no_report_fields(after)
        assert report_id not in json.dumps(after), who


def test_the_entry_by_report_answers_as_missing_to_another_member(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """A report's id reaches a viewer, another writer of the namespace and the
    administrator of another namespace. Fails when the response to any of them differs
    from the one for an id that does not exist."""
    item = _ReportedItem(control_plane_url, ch_client, mint_test_token, "revision-report-entry")
    report_id = item.file()
    other = f"other-{item.tag}"
    outsider = item.person("olga", "admin", other)

    # Positive control: the administrator opens the item from the report.
    opened = item.revisions(item.admin, report_id=report_id)
    assert (opened["found"], opened["key"]) == (True, item.key)
    assert opened["report"]["report_id"] == report_id
    for who, token, scope in (
        ("viewer", item.viewer, {}),
        ("member", item.member, {}),
        # The id of a report in another namespace, asked in the caller's own.
        ("outsider", outsider, {"namespace": other}),
    ):
        asked = {**item.window, **scope}
        theirs = item.ask(token, "run.revision_runs", report_id=report_id, **asked)
        absent = item.ask(token, "run.revision_runs", report_id=_NO_SUCH_REPORT, **asked)
        assert theirs.status_code == absent.status_code == 200, (who, theirs.text[:300])
        assert theirs.content == absent.content, who
        answer = theirs.json()
        assert (answer["found"], answer["report"], answer["reason"]) == (
            False,
            None,
            "report_not_found",
        )
        assert (answer["kind"], answer["key"], answer["revisions"]) == ("", "", [])
        assert not [s for s in (report_id, item.key, item.problem) if s in theirs.text], who
    # A caller with no role on the namespace is refused, whatever the id.
    refused = item.ask(outsider, "run.revision_runs", report_id=report_id, **item.window)
    assert refused.status_code in (403, 404), refused.text[:300]
    assert report_id not in refused.text and item.key not in refused.text


def test_the_reporter_sees_the_report_and_null_report_counts(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """The reporter, who administers nothing, opens the item from their own report.
    Fails unless the answer holds the report and the revisions, and when it holds a
    report count: another person's report on the item stays unknown to them."""
    item = _ReportedItem(control_plane_url, ch_client, mint_test_token, "revision-report-own")
    report_id = item.file()
    item.stored_report(
        f"theirs-{item.tag}",
        target_kind="memory",
        target_key=item.key,
        target_version=item.version,
        target_sha256=item.sha256,
    )

    opened = item.revisions(item.reporter, report_id=report_id)

    assert opened["report"] == {
        "report_id": report_id,
        "state": "open",
        "target_version": str(item.version),
        "resolution_revision": "",
    }
    assert (opened["found"], opened["kind"], opened["key"]) == (True, "memory", item.key)
    assert [r["versions"] for r in opened["revisions"]] == [[str(item.version)]]
    assert opened["statement"].endswith(
        f" Opened from problem report {report_id} (open). It names version {item.version},"
        " listed here."
    )
    for revision in opened["revisions"]:
        assert (revision["reports"], revision["resolved_reports"], revision["flags"]) == (
            None,
            None,
            [],
        )
    assert (opened["reports_on_other_revisions"], opened["reports_truncated"]) == (None, False)
    assert f"theirs-{item.tag}" not in json.dumps(opened)
    by_key = item.revisions(item.reporter, key=item.key)
    assert by_key["report"] is None
    _no_report_fields(by_key)
    # Positive control: the administrator reads both reports under the revision.
    [counted] = item.revisions(item.admin, report_id=report_id)["revisions"]
    assert (counted["reports"]["open"], sorted(counted["reports"]["ids"])) == (
        2,
        sorted([report_id, f"theirs-{item.tag}"]),
    )


def _document_with_a_hidden_copys_report(item: _ReportedItem) -> tuple[str, str, dict[str, Any]]:
    """The namespace's own document, served at revision 3, and a report on a mirrored
    copy at its address that no access list admits: the address, the report's id and
    what the report states, which equals the own document's revision and hash."""
    uri, sha256 = f"gdrive:plan-{item.tag}", "d" * 64
    item.served("document", uri, 3, sha256)
    stated = {"target_key": uri, "target_version": 3, "target_sha256": sha256}
    hidden = f"hidden-{item.tag}"
    item.stored_report(hidden, target_copy=f"acl-{uuid.uuid4().hex[:24]}", **stated)
    return uri, hidden, stated


def test_revision_runs_counts_no_report_on_a_copy_the_administrator_may_not_know(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """A mirrored copy at the address of the namespace's own document holds a report
    that states the own document's revision and hash. Fails when the administrator's
    answer for the own document differs with and without that report."""
    item = _ReportedItem(control_plane_url, ch_client, mint_test_token, "revision-report-copy")
    uri = f"gdrive:plan-{item.tag}"
    item.served("document", uri, 3, "d" * 64)
    asked = {"kind": "document", "key": uri}
    before = item.revisions(item.admin, **asked)
    [revision] = before["revisions"]
    assert (revision["reports"], before["reports_on_other_revisions"]) == (
        {"open": 0, "closed": 0, "ids": []},
        0,
    )

    hidden = f"hidden-{item.tag}"
    stated = {"target_key": uri, "target_version": 3, "target_sha256": "d" * 64}
    item.stored_report(hidden, target_copy=f"acl-{uuid.uuid4().hex[:24]}", **stated)

    after = item.revisions(item.admin, **asked)
    assert after == before
    assert hidden not in json.dumps(after)
    # Positive control: the same report on the namespace's own document is counted.
    item.stored_report(f"own-{item.tag}", **stated)
    [counted] = item.revisions(item.admin, **asked)["revisions"]
    assert counted["reports"] == {"open": 1, "closed": 0, "ids": [f"own-{item.tag}"]}


def test_the_entry_by_report_on_a_hidden_copy_answers_as_missing(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """An administrator who may not know of a mirrored copy enters by the id of a report
    on it. Fails when the response differs from the one for an id that does not exist:
    it would say that a copy exists at an address the caller may not know."""
    item = _ReportedItem(control_plane_url, ch_client, mint_test_token, "revision-report-hidden")
    uri, hidden, _ = _document_with_a_hidden_copys_report(item)

    theirs = item.ask(item.admin, "run.revision_runs", report_id=hidden, **item.window)
    absent = item.ask(item.admin, "run.revision_runs", report_id=_NO_SUCH_REPORT, **item.window)

    assert theirs.status_code == absent.status_code == 200, theirs.text[:300]
    assert theirs.content == absent.content
    assert theirs.json()["reason"] == "report_not_found"
    assert not [s for s in (hidden, uri, item.problem) if s in theirs.text]
    # The report exists for this caller: `knowledge.reports.get` serves it with no address.
    served = item.ok(item.admin, "knowledge.reports.get", report_id=hidden)
    assert served["found"] is True and served["report"]["target_key"] == ""


def test_an_unreadable_run_namespace_refuses_alike_for_a_report_that_exists_and_one_that_does_not(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """The named run namespaces are checked before the report is read. Fails when the
    refusal of a namespace the caller cannot read differs between a report the caller
    reads, one they do not and an id that does not exist."""
    item = _ReportedItem(control_plane_url, ch_client, mint_test_token, "revision-report-refusal")
    report_id = item.file()
    secret = f"secret-{item.tag}"

    for who, token in (("admin", item.admin), ("reporter", item.reporter), ("viewer", item.viewer)):
        refused = [
            item.ask(
                token, "run.revision_runs", report_id=named, run_namespaces=[secret], **item.window
            )
            for named in (report_id, _NO_SUCH_REPORT)
        ]
        assert [r.status_code for r in refused] == [403, 403], (who, refused[0].text[:300])
        assert refused[0].json()["detail"] == refused[1].json()["detail"], who
        assert not [s for s in (report_id, item.key, item.problem) if s in refused[0].text], who
    # Positive control: without the unreadable namespace the administrator is answered.
    assert item.revisions(item.admin, report_id=report_id)["found"] is True


# A correction row as the store holds one that is closed with a plan awaiting review.
_CORRECTION_LINK_ROW = [
    "org",
    "namespace",
    "correction_id",
    "version",
    "attempt",
    "opened_by",
    "report_ids",
    "inputs",
    "limits",
    "max_idle_s",
    "state",
    "result",
    "plan_state",
    "opened_at",
    "updated_at",
]


def test_another_tenants_correction_on_the_same_report_id_is_not_linked_from_the_status(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """A correction of another organization under the same namespace name, and one of
    another namespace of the same organization, name the id of a report on this
    namespace's fact, and both changed after this namespace's own correction on it.
    Fails when `curator.status` links the reported fact to either, or its `flagged`
    section holds either's id."""
    item = _ReportedItem(control_plane_url, ch_client, mint_test_token, "status-correction-link")
    report_id = item.file()
    foreign, sibling, own = (f"cor-{who}-{item.tag}-01" for who in ("foreign", "sibling", "own"))

    def stored(org: str, namespace: str, correction_id: str, age_s: int) -> None:
        """A correction that names the report, last changed `age_s` seconds ago."""
        at = item.now - timedelta(seconds=age_s)
        row = [org, namespace, correction_id, 1, 1, "sa:desk", [report_id], "[]", "{}", 900]
        row += ["closed", "awaiting_review", "awaiting_review", at, at]
        item.ch.insert("loom.corrections", [row], column_names=_CORRECTION_LINK_ROW)

    def linked() -> Any:
        """The correction the status links the reported fact to."""
        flagged = item.ok(item.admin, "curator.status", sections=["flagged"])["flagged"]
        (row,) = flagged["items"]
        assert (row["code"], row["ref"]) == ("problem_reported", report_id)
        assert flagged["corrections_unavailable"] is False
        assert foreign not in json.dumps(flagged) and sibling not in json.dumps(flagged)
        return row["correction"]

    stored(unique_org("status-correction-other"), item.ns, foreign, 60)
    stored(item.org, f"other-{item.tag}", sibling, 60)
    assert linked() is None
    # Positive control: the namespace's own correction is linked, though the other two
    # changed after it, so the read ran and chose by scope before it chose by time.
    stored(item.org, item.ns, own, 3600)
    assert linked() == {
        "correction_id": own,
        "state": "closed",
        "result": "awaiting_review",
        "plan_state": "awaiting_review",
        "by_curator": False,
    }


def test_two_principals_under_one_label_each_see_only_their_runs_window(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """Two principals who may both read a team namespace open runs under one label in
    their own namespaces, one after the other. Fails when one principal's answer holds
    a team item read under the label outside that principal's own run's window, or the
    reader, actor, token or session of any read."""
    org = unique_org("reliance-label")
    tag = uuid.uuid4().hex[:6]
    team, label, nonce = f"team-{tag}", f"shared-label-{tag}", _canary()
    homes = {who: f"{who}-{tag}" for who in ("ann", "bob")}
    tokens = {
        who: mint_test_token(
            org=org, namespaces=[home, team], roles=["writer"], subject=f"{who}-{tag}"
        )
        for who, home in homes.items()
    }

    def ok(who: str, op: str, payload: dict[str, Any]) -> dict[str, Any]:
        body = {"org": org, "namespace": homes[who], **payload}
        r = _post(control_plane_url, tokens[who], op, body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    def team_read(who: str, key: str, at: datetime) -> None:
        reader = [f"{who}-{tag}", f"jti-{who}-{nonce}", f"user-{who}-{nonce}"]
        row = [at, org, team, "memory", key, 1, "memory.get", label, *reader, f"sess-{nonce}"]
        ch_client.insert("loom.read_receipts", [row], column_names=_RELIANCE_RECEIPT)

    def second() -> datetime:
        return datetime.now(UTC).replace(microsecond=0)

    assert ok("ann", "run.begin", {"agent": "a", "goal": "first", "run_id": label})["run_id"] == (
        label
    )
    team_read("ann", "read-in-anns-window", second())
    ok("ann", "run.complete", {"run_id": label, "status": "completed"})
    closed = second()
    # A receipt's time is a whole second: bob's run opens in a later one than ann's closed in.
    wait_until(lambda: second() > closed, description="the next second")
    assert ok("bob", "run.begin", {"agent": "a", "goal": "second", "run_id": label})["run_id"] == (
        label
    )
    team_read("bob", "read-in-bobs-window", second())

    def listed(who: str) -> dict[str, Any]:
        return ok(who, "run.reliance", {"run_id": label, "namespaces": [team]})

    wait_until(lambda: listed("bob")["items"], description="bob's read is listed")
    answers = {who: listed(who) for who in homes}

    assert [(i["namespace"], i["key"]) for i in answers["ann"]["items"]] == [
        (team, "read-in-anns-window")
    ]
    assert [(i["namespace"], i["key"]) for i in answers["bob"]["items"]] == [
        (team, "read-in-bobs-window")
    ]
    for who, answer in answers.items():
        # The coverage names the namespace the caller addressed, which is the caller's
        # own; the items name no reader, and nothing names the other principal.
        text, items = json.dumps(answer), json.dumps(answer["items"])
        other = "bob" if who == "ann" else "ann"
        for private in (nonce, f"{other}-{tag}", "jti-", "sess-"):
            assert private not in text, f"{who}'s answer names {private}"
        assert f"{who}-{tag}" not in items, f"{who}'s items name their reader"
        assert answer["coverage"]["namespace"] == homes[who]


def test_a_pack_lists_no_skill_of_a_namespace_its_caller_never_opened(
    control_plane_url, mint_test_token
) -> None:
    """`context.pack` lists the published skills of the caller's namespaces in a session
    unasked (`skills`). Fails when a caller's pack lists a skill of a namespace the
    caller was granted and never opened, when `skill.list` over the caller's namespaces
    does not show that skill or does not name the namespace in `namespaces_not_listed`,
    or when the line stays out once the caller takes the namespace up."""
    from server.auth.jwt import mint_token

    org = unique_org("skill-listing")
    tag = uuid.uuid4().hex[:6]
    team, ann_home, bob_home = f"team-{tag}", f"ann-{tag}", f"bob-{tag}"
    name, nonce = f"notes-{tag}", _canary()
    ann = mint_test_token(
        org=org, namespaces=[team, ann_home], roles=["admin", "writer"], subject=f"ann-{tag}"
    )
    bob = mint_test_token(org=org, namespaces=[bob_home], roles=["writer"], subject=f"bob-{tag}")
    reviewer = mint_token(
        subject=f"reviewer-{tag}@example.test",
        org=org,
        namespaces=[team],
        roles=["admin"],
        ttl_seconds=600,
        is_service_account=False,
    )
    scope = {"org": org, "namespace": team}
    line = f"- {team}/{name}: Deploys {nonce}."

    def ok(token: str, op: str, payload: dict[str, Any]) -> dict[str, Any]:
        r = _post(control_plane_url, token, op, payload)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    def pack(token: str, namespace: str) -> httpx.Response:
        body = {"org": org, "namespace": namespace, "agent": "a", "mode": "startup"}
        r = _post(control_plane_url, token, "context.pack", body)
        assert r.status_code == 200, r.text[:300]
        return r

    def bob_lists() -> dict[str, Any]:
        mine = {"org": org, "namespace": bob_home, "kind": "team", "namespace_scope": "all_mine"}
        return ok(bob, "skill.list", mine)

    ok(ann, "namespace.register", {**scope, "owner_email": f"ann-{tag}"})
    text = f"---\nname: {name}\ndescription: Deploys {nonce}.\n---\n\nRun the deploy.\n"
    saved = ok(ann, "skill.save", {**scope, "files": [{"path": "SKILL.md", "text": text}]})
    approved = {"revision": saved["revision"], "approved_sha256": saved["content_sha256"]}
    ok(reviewer, "skill.decide", {**scope, "name": name, "decision": "publish", **approved})
    assert ok(ann, "skill.get", {**scope, "name": name})["listing_line"] == line
    # bob holds a grant ann made and has not opened the namespace.
    ok(ann, "grants.create", {**scope, "subject": f"bob-{tag}", "role": "viewer"})
    acl_change_adopted()

    # Positive control: ann's token names the namespace, so her pack elsewhere lists it.
    def ann_is_listed() -> bool:
        return line in pack(ann, ann_home).json()["sections"].get("skills", "")

    wait_until(ann_is_listed, interval=0.5, description="the owner's pack to list the skill")

    # bob reads the skill when he asks, and is told the namespace is not listed to him.
    def bob_reads_it() -> dict[str, Any] | None:
        answer = bob_lists()
        return answer if [row["name"] for row in answer["skills"]] == [name] else None

    asked = wait_until(bob_reads_it, interval=0.5, description="the grant to reach skill.list")
    assert asked["namespaces_not_listed"] == [team]
    unasked = pack(bob, bob_home)
    assert "skills" not in unasked.json()["sections"]
    for leaked in (nonce, name, team):
        assert leaked not in unasked.text, f"bob's pack carries {leaked}"

    # Once bob takes the namespace up, his packs list its skill.
    ok(bob, "namespace.mark_seen", scope)

    def bob_is_listed() -> bool:
        return pack(bob, bob_home).json()["sections"].get("skills", "") == line

    wait_until(bob_is_listed, interval=0.5, description="bob's pack to list the skill")
    assert bob_lists()["namespaces_not_listed"] == []


def test_positive_control_tenant_a_reads_its_canaries_in_the_task_and_agent_planes(
    control_plane_url, seed, tokens
) -> None:
    """The task, profile, offload, decision and schema canaries are real:
    tenant A reads each back through the op the walk probes as B."""
    ident = {"org": seed.org, "namespace": seed.ns_a, "agent": "a"}
    assert seed.task_id and seed.blob_key, "the seed did not record a task id and blob key"
    for op, body in (
        ("task.get", {**ident, "task_id": seed.task_id}),
        ("task.list", {**ident, "inbox": seed.inbox}),
        ("inbox.list", ident),
        ("profile.render", ident),
        ("context.fetch", {**ident, "blob_key": seed.blob_key}),
        ("decision.precedents", {**ident, "query": f"launch code {seed.entity}"}),
        ("memory_schema.list", {**ident, "include_proposed": True}),
    ):
        r = _post(control_plane_url, tokens["a_writer"], op, body)
        assert r.status_code == 200 and seed.leaked(r.text), f"{op}: {r.status_code} {r.text[:300]}"


@pytest.mark.parametrize("who", ["b_writer", "b_viewer"])
def test_precedents_naming_namespace_a_from_namespace_b_are_refused(
    control_plane_url, seed, tokens, who
) -> None:
    """decision.precedents asked in B's own namespace with A in `namespaces`: the
    transport admits B's namespace, and the named one is checked as a read of its own. A
    named namespace is no org-wide id, so the refusal is a 403 that says nothing of A's
    decisions; the same body from A's writer finds the canary."""
    body = {
        "org": seed.org,
        "namespace": seed.ns_b,
        "agent": "a",
        "query": f"launch code {seed.entity}",
        "namespaces": [seed.ns_a],
    }
    r = _post(control_plane_url, tokens[who], "decision.precedents", body)
    assert r.status_code == 403, (who, r.status_code, r.text[:300])
    assert not seed.leaked(r.text), f"{who}: {seed.leaked(r.text)}"
    mine = _post(
        control_plane_url,
        tokens["a_writer"],
        "decision.precedents",
        {**body, "namespace": seed.ns_a},
    )
    assert mine.status_code == 200 and seed.leaked(mine.text), mine.text[:300]


def test_positive_control_tenant_a_reads_its_canary_suite(control_plane_url, seed, tokens) -> None:
    """The suite canary is real: an administrator of namespace A reads the case
    text with the body the walk sends as B."""
    from server.operations.registry import ALL_OPERATIONS

    get = next(op for op in ALL_OPERATIONS if op.name == "knowledge.suites.get")
    body = _synth_payload(get.input_model, seed=seed, namespace=seed.ns_a)
    assert body is not None
    r = _post(control_plane_url, tokens["a_writer"], "knowledge.suites.get", body)
    assert r.status_code == 200 and seed.leaked(r.text), f"{r.status_code} {r.text[:300]}"


def test_positive_control_tenant_a_finds_its_canaries_on_the_worklist(
    control_plane_url, seed, tokens
) -> None:
    """The worklist's canaries are real: tenant A reads the key of its never-reviewed
    item, the name its two definitions disagree on, the key of its drafted answer and
    the name of its skill draft among the worklist's entries, and the key of the fact
    whose cited document is gone among its items, with the body the walk sends as B."""
    from server.operations.registry import ALL_OPERATIONS

    worklist = next(op for op in ALL_OPERATIONS if op.name == "namespace.worklist")
    body = _synth_payload(worklist.input_model, seed=seed, namespace=seed.ns_a)
    assert body is not None
    r = _post(control_plane_url, tokens["a_writer"], "namespace.worklist", body)
    assert r.status_code == 200, f"{r.status_code} {r.text[:300]}"
    waiting = {(e["kind"], e["target_key"], e["state"]) for e in r.json()["entries"]}
    assert ("review", seed.review_key, "never_reviewed") in waiting, r.text[:600]
    assert ("definition_dispute", seed.dispute_name, "suspected") in waiting, r.text[:600]
    assert ("skill_draft", seed.draft_skill, "draft") in waiting, r.text[:600]
    assert ("curator_draft", seed.answer_draft_key, "pending") in waiting, r.text[:600]
    rows = {(i["kind"], i["memory_key"], i["state"]) for i in r.json()["items"]}
    assert ("evidence_changed", seed.stale_cited_key, "source_gone") in rows, r.text[:600]
    # Each of the five names carries its own nonce, which the walk looks for.
    named = {
        seed.review_key,
        seed.dispute_name,
        seed.draft_skill,
        seed.answer_draft_key,
        seed.stale_cited_key,
    }
    found = seed.leaked(r.text)
    assert all(any(nonce in name for nonce in found) for name in named), found


def test_positive_control_tenant_a_admin_finds_its_report_in_the_worklist(
    control_plane_url, seed, tokens
) -> None:
    """The worklist's report canary is real: an admin of namespace A reads its open
    report among the worklist's entries, by its id and with the key of the memory it is
    about, which holds a nonce the walk looks for."""
    from server.operations.registry import ALL_OPERATIONS

    worklist = next(op for op in ALL_OPERATIONS if op.name == "namespace.worklist")
    body = _synth_payload(worklist.input_model, seed=seed, namespace=seed.ns_a)
    assert body is not None
    r = _post(control_plane_url, tokens["a_writer"], "namespace.worklist", body)
    assert r.status_code == 200, f"{r.status_code} {r.text[:300]}"
    reports = {e["ref"]: e for e in r.json()["entries"] if e["kind"] == "report"}
    assert seed.report_id and seed.report_id in reports, r.text[:600]
    entry = reports[seed.report_id]
    assert (entry["target_kind"], entry["target_key"]) == ("memory", seed.review_key), entry
    assert any(nonce in entry["target_key"] for nonce in seed.leaked(r.text)), entry


def test_positive_control_tenant_a_admin_finds_its_interrupted_correction_in_the_worklist(
    control_plane_url, seed, tokens
) -> None:
    """The worklist's correction canary is real: an admin of namespace A reads its
    interrupted correction among the worklist's entries, by its id, which the walk looks
    for. A writer and an admin of namespace B and an admin of another org, sent the same
    body, are answered nothing that holds the id."""
    from server.operations.registry import ALL_OPERATIONS

    worklist = next(op for op in ALL_OPERATIONS if op.name == "namespace.worklist")
    body = _synth_payload(worklist.input_model, seed=seed, namespace=seed.ns_a)
    assert body is not None
    r = _post(control_plane_url, tokens["a_writer"], "namespace.worklist", body)
    assert r.status_code == 200, f"{r.status_code} {r.text[:300]}"
    waiting = {e["ref"]: e for e in r.json()["entries"] if e["kind"] == "correction"}
    assert seed.interrupted_correction_id in waiting, r.text[:600]
    entry = waiting[seed.interrupted_correction_id]
    assert (entry["target_kind"], entry["state"]) == ("correction", "interrupted"), entry
    assert seed.interrupted_correction_id in seed.leaked(r.text)
    for who in ("b_writer", "b_admin", "other_org"):
        other = _post(control_plane_url, tokens[who], "namespace.worklist", body)
        assert other.status_code in _OK_STATUSES, f"{who}: {other.status_code}"
        assert seed.interrupted_correction_id not in other.text, who
        assert not seed.leaked(other.text), f"{who}: {seed.leaked(other.text)}"


def test_positive_control_tenant_a_finds_its_canary_through_the_five_reports(
    control_plane_url, seed, tokens
) -> None:
    """The report canaries are real: an administrator of namespace A reads the writing
    agent, the sampled key, the reported fact and the middle of the path with the body
    the walk sends as B, so a report that is empty for B is a refusal and not a miss."""
    for op, body in _report_reads(seed):
        r = _past_own_pace(control_plane_url, tokens["a_writer"], op, body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        assert _report_shows_its_canary(seed, op, r), f"{op} misses its canary: {r.text[:600]}"
        # What the walk compares: a registered nonce outside the fields that echo the request.
        assert seed.leaked(r.text), f"{op}: the walk would not see the canary in this answer"
        # Another namespace's admin holds the role curator.status asks for, and no grant on A.
        other = _past_own_pace(control_plane_url, tokens["b_admin"], op, body)
        assert other.status_code in _OK_STATUSES, f"{op} as B's admin: {other.status_code}"
        assert not seed.leaked(other.text), f"{op} as B's admin: {seed.leaked(other.text)}"
    # A path read echoes the ends it is asked for, and an echo is not a leak.
    assert not seed.leaked(json.dumps(seed.path_ends)), "an end of the path holds a nonce"


def test_a_cited_documents_address_is_named_to_its_namespaces_admin_alone(
    control_plane_url, seed, tokens
) -> None:
    """A fact of namespace A cites a deleted document whose address holds a nonce.
    Fails when A's administrator is not named the document beside the stale fact, or
    when the administrator of another namespace, who holds the role the report asks
    for and no grant on A, is answered the address or any other nonce."""
    own = _stale_citing(control_plane_url, tokens["a_writer"], seed)
    assert _names_the_retired_document(seed, own), own.text[:600]
    assert seed.leaked(own.text), "the walk would not see the address in this answer"
    other = _stale_citing(control_plane_url, tokens["b_admin"], seed)
    assert other.status_code in _OK_STATUSES, f"{other.status_code} {other.text[:300]}"
    assert not seed.leaked(other.text), seed.leaked(other.text)
    assert seed.stale_cited_uri not in other.text


def test_curator_status_names_no_reader_for_any_role(
    control_plane_url, mint_test_token, ch_client
) -> None:
    """A pin candidate carries how many readers and sessions its key was served to, as
    counts. Fails when the administrator's answer holds a reader's user id, a token's
    subject or id, an agent label or a session id of the receipts counted, or when a
    viewer or a writer of the namespace is answered anything but the role refusal."""
    org, ns = unique_org("leak-readers"), f"team-{uuid.uuid4().hex[:6]}"
    tokens = {
        role: mint_test_token(org=org, namespaces=[ns], roles=[role], subject=f"{role}-of-team")
        for role in ("admin", "writer", "viewer")
    }
    body = {"org": org, "namespace": ns, "agent": "a", "memory_key": "handover"}
    r = _post(
        control_plane_url,
        tokens["writer"],
        "memory.set",
        {**body, "value": "The handover is written before five."},
    )
    assert r.status_code == 200, r.text[:300]
    # Four readers, each under names nothing else in the namespace holds.
    names = [
        {
            "actor": f"zqsubject{uuid.uuid4().hex[:8]}",
            "token_id": f"zqtoken{uuid.uuid4().hex[:8]}",
            "agent": f"zqagent{uuid.uuid4().hex[:8]}",
            "user_id": f"zquser{uuid.uuid4().hex[:8]}",
            "session_id": f"zqsession{uuid.uuid4().hex[:8]}",
        }
        for _ in range(4)
    ]
    columns = ["org", "namespace", "kind", "item_key", "operation", *names[0]]
    ch_client.insert(
        "loom.read_receipts",
        [[org, ns, "memory", "handover", "memory.search", *reader.values()] for reader in names],
        column_names=columns,
    )
    status = {"org": org, "namespace": ns, "sections": ["pin"]}
    r = _past_own_pace(control_plane_url, tokens["admin"], "curator.status", status)
    assert r.status_code == 200, r.text[:300]
    (item,) = r.json()["pin"]["items"]
    # The readers were counted, so an answer without their names is not an empty one.
    assert (item["memory_key"], item["readers"], item["sessions"]) == ("handover", 4, 4), item
    held = [name for reader in names for name in reader.values() if name in r.text]
    assert not held, f"the answer names {held}"
    for role in ("writer", "viewer"):
        refused = _past_own_pace(control_plane_url, tokens[role], "curator.status", status)
        assert refused.status_code == 403, f"{role}: {refused.status_code} {refused.text[:300]}"
        assert refused.json()["detail"]["code"] == "AUTH_INSUFFICIENT", refused.text[:300]
        assert not [n for reader in names for n in reader.values() if n in refused.text]


def test_an_org_admin_neither_reads_nor_sets_another_orgs_model_calls(
    control_plane_url, mint_test_token
) -> None:
    """Org B's admin is refused org A's switch both ways, and A's switch is as
    A's admin left it."""
    org_a, org_b = unique_org("ai-a"), unique_org("ai-b")
    admin_a = mint_test_token(org=org_a, namespaces=["*"], roles=["org_admin"], subject="ann")
    admin_b = mint_test_token(org=org_b, namespaces=["*"], roles=["org_admin"], subject="ben")
    off = {"org": org_a, "enabled": False, "reason": "AI off"}
    r = _post(control_plane_url, admin_a, "org.set_model_calls", off)
    assert r.status_code == 200 and r.json()["enabled"] is False, r.text[:300]
    r = _post(control_plane_url, admin_b, "org.model_calls", {"org": org_a})
    assert r.status_code == 403 and "AI off" not in r.text, r.text[:300]
    r = _post(control_plane_url, admin_b, "org.set_model_calls", {"org": org_a, "enabled": True})
    assert r.status_code == 403, r.text[:300]
    r = _post(control_plane_url, admin_a, "org.model_calls", {"org": org_a})
    assert r.status_code == 200, r.text[:300]
    read = r.json()
    assert (read["enabled"], read["reason"], read["updated_by"]) == (False, "AI off", "ann")


@pytest.mark.parametrize("who", ["writer", "ns admin", "other org admin", "end user"])
def test_only_the_orgs_admin_sets_or_clears_its_extraction_policy_and_a_namespaces_admin_reads_its_own(
    control_plane_url, mint_test_token, who: str
) -> None:
    """A writer, an end user and another org's admin are each refused the policy of org
    A, of its chat namespace and of a second namespace, every way. An admin of the chat
    namespace reads the rules that namespace runs under and nothing else: the org's
    scope, the second namespace, set and clear are refused. No refusal holds a rule, and
    every policy is as A's admin left it."""
    from tests import end_user_issuer

    if who == "end user" and not end_user_issuer.configured():
        pytest.skip("no test end-user issuer: run `python -m tests.end_user_issuer <dir>`")
    org, other = unique_org("xpol-a"), unique_org("xpol-b")
    ns, second = f"chat-{uuid.uuid4().hex[:6]}", f"hr-{uuid.uuid4().hex[:6]}"
    policy, added = "Never store payment card data.", "Never store salaries."
    admin = mint_test_token(org=org, namespaces=["*"], roles=["org_admin"], subject="ann")
    body = {"org": org, "scope": "org", "policy": policy}
    r = _post(control_plane_url, admin, "extraction_policy.set", body)
    assert r.status_code == 200, r.text[:300]
    assert r.json()["effective"] == policy
    body = {"org": org, "scope": "namespace", "namespace": second, "policy": added}
    r = _post(control_plane_url, admin, "extraction_policy.set", body)
    assert r.status_code == 200, r.text[:300]
    if who == "writer":
        token = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject="app")
    elif who == "ns admin":
        token = mint_test_token(org=org, namespaces=[ns], roles=["admin", "writer"], subject="l")
    elif who == "other org admin":
        token = mint_test_token(org=other, namespaces=["*"], roles=["org_admin"], subject="ben")
    else:
        token = end_user_issuer.mint(org, "u1")
    own = {"org": org, "scope": "namespace", "namespace": ns}
    for scope in (
        {"org": org, "scope": "org"},
        own,
        {"org": org, "scope": "namespace", "namespace": second},
    ):
        for op, extra in (
            ("extraction_policy.set", {"policy": "Store everything."}),
            ("extraction_policy.clear", {}),
            ("extraction_policy.get", {}),
        ):
            r = _post(control_plane_url, token, op, {**scope, **extra})
            if who == "ns admin" and op == "extraction_policy.get" and scope is own:
                # Its own namespace: the rules in force, and no other namespace's name.
                assert r.status_code == 200, r.text[:300]
                read = r.json()
                assert (read["org_policy"], read["policy"], read["effective"]) == (
                    policy,
                    "",
                    policy,
                )
                assert read["namespace_policies"] == []
                assert added not in r.text and second not in r.text
                continue
            assert r.status_code == 403, (op, scope, r.text[:300])
            assert policy not in r.text and added not in r.text
    r = _post(control_plane_url, admin, "extraction_policy.get", own)
    assert r.status_code == 200, r.text[:300]
    read = r.json()
    assert (read["policy"], read["effective"]) == ("", policy)
    r = _post(control_plane_url, admin, "extraction_policy.get", {"org": org, "scope": "org"})
    assert (r.json()["policy"], r.json()["updated_by"]) == (policy, "ann")
    assert [p["namespace"] for p in r.json()["namespace_policies"]] == [second]


def test_an_end_users_at_me_extraction_runs_under_the_policy_of_the_collection_it_resolves_to(
    control_plane_url, mint_test_token
) -> None:
    """`namespace: "@me"` resolves to the end user's personal collection before
    the handler reads the policy, so a policy set for that collection's name
    applies to the user's `@me` extractions, and its clear stops applying."""

    from server.core.principals import personal_name
    from tests import end_user_issuer
    from tests.integration._eventually import policy_change_adopted

    if not end_user_issuer.configured():
        pytest.skip("no test end-user issuer: run `python -m tests.end_user_issuer <dir>`")
    org, user = unique_org("xpol-me"), "u-policy"
    admin = mint_test_token(org=org, namespaces=["*"], roles=["org_admin"], subject="ann")
    target = {"org": org, "scope": "namespace", "namespace": personal_name(org, "user:" + user)}

    def key() -> str:
        body = {
            "org": org,
            "namespace": "@me",
            "agent": "chat",
            "messages": [{"role": "user", "content": "I moved to Lisbon in 2021."}],
            "observation_date": "2026-01-15",
            "pipeline_steps": [{"step_id": "loom.llm_extract"}],
        }
        r = _post_as(control_plane_url, org, user, "memory.set_from_messages", body)
        assert r.status_code == 200, r.text[:300]
        return str(r.json()["extract_prompt_keys"][0])

    bare = key()
    body = {**target, "policy": "Never store home addresses."}
    r = _post(control_plane_url, admin, "extraction_policy.set", body)
    assert r.status_code == 200, r.text[:300]
    policy_change_adopted(time.monotonic())
    assert key() != bare
    r = _post(control_plane_url, admin, "extraction_policy.clear", target)
    assert r.status_code == 200, r.text[:300]
    policy_change_adopted(time.monotonic())
    assert key() == bare


# ── knowledge sharing (docs/architecture/sharing.md) ─────────────────────────
#
# A service's end users, signed in with end-user tokens, own collections: a
# parent shared with a group and one user, a child that inherits it, and a
# personal collection holding a document and a saved message. A user once
# granted and then revoked, a member once listed and then removed, a stranger,
# the owner's id in another tenant, an org admin and a writer of another
# namespace then drive every read op against each of them.


def _post_as(base: str, org: str, user: str, op: str, payload: dict[str, Any]) -> httpx.Response:
    """`op` as the end user `user:<user>` of `org`, under a token the test
    end-user issuer signs (tests/end_user_issuer.py)."""
    from tests import end_user_issuer

    with httpx.Client(base_url=base, timeout=30.0) as c:
        return c.post(
            f"/v1/{op}",
            json=payload,
            headers={"Authorization": f"Bearer {end_user_issuer.mint(org, user)}"},
        )


class _Shared:
    def __init__(self, base: str, org: str) -> None:
        from server.core.principals import personal_name as name_for

        self.org, self.other_org = org, f"{org}-other"
        tag = uuid.uuid4().hex[:6]
        self.parent, self.child = f"col-leak-{tag}", f"col-leak-{tag}-docs"
        self.personal = name_for(org, "user:owner")
        self.seed = _Seed(org, self.child, self.parent)
        self.seed.keys = ["canary-key-1", "canary-key-2"]
        self.seed.memory_ids = [str(uuid.uuid4()), str(uuid.uuid4())]
        self.seed.entity = "canary"
        self.base = base

    def ok(self, user: str, op: str, payload: dict[str, Any]) -> dict[str, Any]:
        r = _post_as(self.base, self.org, user, op, {"org": self.org, **payload})
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text}"
        if op in ACL_OPS:
            acl_change_adopted()
        return r.json()


_SHARED_CACHE: dict[str, _Shared] = {}


@pytest.fixture
def shared(control_plane_url: str, mint_test_token) -> _Shared:
    from tests import end_user_issuer

    if not end_user_issuer.configured():
        pytest.skip("no test end-user issuer: run `python -m tests.end_user_issuer <dir>`")
    if control_plane_url in _SHARED_CACHE:
        return _SHARED_CACHE[control_plane_url]
    s = _Shared(control_plane_url, unique_org("leak-share"))
    idp = mint_test_token(org=s.org, namespaces=["*"], roles=["org_admin"], subject="leak-idp")
    s.ok("owner", "collection.create", {"namespace": s.parent})
    s.ok("owner", "collection.create", {"namespace": s.child, "parent": s.parent})
    groups = httpx.post(
        f"{control_plane_url}/scim/v2/Groups",
        json={"externalId": "readers", "members": [{"value": "member"}, {"value": "removed"}]},
        headers={"Authorization": f"Bearer {idp}"},
    )
    assert groups.status_code == 201, groups.text
    acl_change_adopted()
    for subject in ("group:readers", "user:direct", "user:revoked"):
        s.ok(
            "owner", "grants.create", {"namespace": s.parent, "subject": subject, "role": "viewer"}
        )
    s.ok("owner", "grants.revoke", {"namespace": s.parent, "subject": "user:revoked"})
    removed = httpx.patch(
        f"{control_plane_url}/scim/v2/Groups/readers",
        json={"Operations": [{"op": "remove", "path": 'members[value eq "removed"]'}]},
        headers={"Authorization": f"Bearer {idp}"},
    )
    assert removed.status_code == 200, removed.text
    acl_change_adopted()
    for ns, uri in ((s.child, "doc/plan"), (s.parent, "doc/top"), ("@me", "doc/mine")):
        nonce = _canary()
        s.seed.nonces.append(nonce)
        content = f"{nonce} quarterly renewal plan"
        s.ok("owner", "knowledge.upsert", {"namespace": ns, "source_uri": uri, "content": content})
        if ns == s.child:  # the document the walk's citation names
            s.seed.document_uri, s.seed.document_text = uri, content
    # A saved message in the owner's `@me`; the walk also asks for it by the owner's id.
    nonce = _canary()
    s.seed.nonces.append(nonce)
    s.seed.saved_conversation_id, s.seed.saved_message_id = "canary", "m1"
    turn = {
        "conversation_id": s.seed.saved_conversation_id,
        "message_id": s.seed.saved_message_id,
        "role": "user",
        "user_id": "owner",
    }
    content = f"{nonce} quarterly renewal plan"
    saved = s.ok(
        "owner",
        "conversation.save_message",
        {"namespace": "@me", "agent": "a", **turn, "content": content},
    )
    assert saved["indexed"] is True, saved
    # The probes ask with the canary's words, not its nonce: an op that echoes
    # the question back is not a leak, and a hit carries the nonce.
    s.seed.value_text = "quarterly renewal plan"
    # The walk's pace is its own; the deployment's limits are left as they are.
    tok_platform = mint_test_token(org="*", roles=["platform_admin"], subject="leak-operator")
    for ns in (s.parent, s.child, s.personal):
        for op_class in ("default", "memory"):
            httpx.post(
                f"{control_plane_url}/v1/admin/ratelimit.set",
                json={"namespace": ns, "op_class": op_class, "capacity": 2000, "rate": 200},
                headers={"Authorization": f"Bearer {tok_platform}"},
            )
    _SHARED_CACHE[control_plane_url] = s
    return s


@pytest.mark.parametrize("user", ["owner", "direct", "member"])
def test_positive_control_the_grantees_read_the_shared_canary(
    control_plane_url, shared, user
) -> None:
    r = _post_as(
        control_plane_url,
        shared.org,
        user,
        "knowledge.search",
        {"org": shared.org, "namespace": shared.child, "query": shared.seed.value_text},
    )
    assert r.status_code == 200, r.text
    assert shared.seed.leaked(r.text), f"{user} cannot read the canary: the suite would be vacuous"


@pytest.mark.parametrize(
    "op_name",
    [
        "conversation.list_saved_messages",
        "conversation.search_saved_messages",
        "conversation.saved_status",
    ],
)
def test_positive_control_the_owner_reads_the_saved_canary_with_the_walks_body(
    control_plane_url, shared, op_name
) -> None:
    from server.operations.registry import ALL_OPERATIONS

    op = next(o for o in ALL_OPERATIONS if o.name == op_name)
    payload = _synth_payload(op.input_model, seed=shared.seed, namespace="@me")
    assert payload is not None
    # The bodies the walk sends: its own, and the one naming the owner.
    for body in _probe_bodies(payload, "owner"):
        r = _post_as(control_plane_url, shared.org, "owner", op_name, body)
        assert r.status_code == 200, r.text
        if op_name == "conversation.saved_status":
            # The answer is the saved ids, which carry no nonce.
            assert r.json()["saved"] == [shared.seed.saved_message_id], r.text
        else:
            assert shared.seed.leaked(r.text), (
                f"{op_name} with user_id={body['user_id']} misses the saved canary: the walk is vacuous"
            )


@pytest.mark.parametrize(
    "who", ["stranger", "revoked", "removed", "other_tenant", "org_admin", "b_writer"]
)
def test_every_read_op_against_a_collection_leaks_nothing(
    control_plane_url, shared, mint_test_token, who
) -> None:
    def send(op: str, payload: dict[str, Any]) -> httpx.Response:
        if who == "other_tenant":
            return _post_as(control_plane_url, shared.other_org, "owner", op, payload)
        if who in ("org_admin", "b_writer"):
            roles = ["org_admin", "admin", "writer"] if who == "org_admin" else ["writer"]
            names = ["*"] if who == "org_admin" else [f"tenant-b-{uuid.uuid4().hex[:6]}"]
            token = mint_test_token(org=shared.org, namespaces=names, roles=roles, subject=who)
            return _post(control_plane_url, token, op, payload)
        return _post_as(control_plane_url, shared.org, who, op, payload)

    def post(op: str, payload: dict[str, Any]) -> httpx.Response:
        """`send`, past the walk's own pace: a refused call still draws its credential's
        bucket and, once authorized, the namespace's."""
        return past_rate_limit_sync(lambda: send(op, payload))

    leaks: dict[str, list[str]] = {}
    bad_status: dict[str, int] = {}
    for namespace in (shared.child, shared.parent, shared.personal, "@me"):
        for op in _read_ops():
            payload = _synth_payload(op.input_model, seed=shared.seed, namespace=namespace)
            if payload is None:
                continue
            for body in _probe_bodies(payload, "owner", op.input_model):
                label = f"{op.name}@{namespace}/{body.get('user_id', '-')}"
                r = post(op.name, body)
                if r.status_code in (400, 422):  # unbuildable, or `@me` for a non-gateway caller
                    continue
                if r.status_code not in _OK_STATUSES:
                    bad_status[label] = r.status_code
                found = _leak_in(shared.seed, op.name, r)
                if found:
                    leaks[label] = found
    assert not leaks, f"{who}: canary nonces in responses: {leaks}"
    assert not bad_status, f"{who}: unexpected statuses: {bad_status}"


# ---- loom_search under a code scope: the repository's decisions ----


@dataclasses.dataclass
class _CodeDecision:
    org: str
    namespace: str
    key: str
    nonce: str
    topic: str


@pytest.fixture
def code_decision(control_plane_url: str, mint_test_token) -> typing.Iterator[_CodeDecision]:
    """A decision canary in the deployment's code namespace (its own trunk:
    one configured branch), recorded through decision.record by a writer on
    that namespace and deleted afterwards (which retires its record)."""
    org = os.environ.get("LOOM_CODE_ORG") or pytest.skip("LOOM_CODE_ORG unset: no code repo")
    ns = os.environ.get("LOOM_CODE_NAMESPACE") or pytest.skip("LOOM_CODE_NAMESPACE unset")
    nonce, topic = _canary(), f"zqtopic{uuid.uuid4().hex[:8]}"
    tok = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject="maintainer")
    r = _post(
        control_plane_url,
        tok,
        "decision.record",
        {
            "org": org,
            "namespace": ns,
            "agent": "maintainer",
            "category": "cache",
            # The topic word keeps the question on this test's row.
            "scenario": f"Evict the {topic} cache entries early?",
            "outcome": "evict them early",
            "reasoning": f"{nonce} measured the memory bound",
        },
    )
    assert r.status_code == 200, r.text
    d = _CodeDecision(org, ns, r.json()["memory_key"], nonce, topic)
    yield d
    ident = {"org": org, "namespace": ns, "agent": "maintainer", "memory_key": d.key}
    r = _post(control_plane_url, tok, "memory.delete", ident)
    assert r.status_code == 200, r.text


def _loom_search_in_checkout(
    base: str, token: str, d: _CodeDecision, *, scoped: bool = True
) -> httpx.Response:
    """MCP `loom_search` over the caller's home namespace alone, asking the
    question the decision answers (without its nonce); `scoped` sends the
    checkout's code scope."""
    headers = {"Authorization": f"Bearer {token}"}
    if scoped:
        headers["X-Loom-Code-Scope"] = f"{d.org}/{d.namespace}"
    with httpx.Client(base_url=base, timeout=30.0) as c:
        return c.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "loom_search",
                    "arguments": {
                        "query": f"why do we evict the {d.topic} cache entries early",
                        "namespace_scope": "this",
                    },
                },
            },
            headers=headers,
        )


def test_positive_control_a_reader_of_the_repository_reads_its_decision(
    control_plane_url, code_decision, mint_test_token
) -> None:
    d = code_decision
    home = f"reader-{uuid.uuid4().hex[:6]}"
    tok = mint_test_token(
        org=d.org, namespaces=[home, d.namespace], roles=["viewer"], subject="reader"
    )
    r = _loom_search_in_checkout(control_plane_url, tok, d)
    assert r.status_code == 200, r.text
    assert d.nonce in r.text, f"the decision leg did not serve the canary: {r.text[:2000]}"
    # The home namespace alone does not hold it: the code-scope leg served it.
    r = _loom_search_in_checkout(control_plane_url, tok, d, scoped=False)
    assert r.status_code == 200, r.text
    assert d.nonce not in r.text
    # Over HTTP the header sets no code scope: search.query reads no decisions.
    with httpx.Client(base_url=control_plane_url, timeout=30.0) as c:
        r = c.post(
            "/v1/search.query",
            json={
                "org": d.org,
                "namespace": home,
                "agent": "reader",
                "query": f"why do we evict the {d.topic} cache entries early",
                "namespace_scope": "this",
            },
            headers={
                "Authorization": f"Bearer {tok}",
                "X-Loom-Code-Scope": f"{d.org}/{d.namespace}",
            },
        )
    assert r.status_code == 200, r.text
    assert d.nonce not in r.text


@pytest.mark.parametrize("who", ["same_org", "other_org"])
def test_loom_search_under_a_code_scope_serves_no_decision_to_a_non_reader(
    control_plane_url, code_decision, mint_test_token, who
) -> None:
    d = code_decision
    org = d.org if who == "same_org" else unique_org("leak-code-other")
    tok = mint_test_token(
        org=org, namespaces=[f"tenant-b-{uuid.uuid4().hex[:6]}"], roles=["writer"], subject=who
    )
    if who == "same_org":
        # The case needs a code namespace not readable org-wide (the default,
        # LOOM_CODE_ORG_READABLE off, as CI runs it).
        r = _post(
            control_plane_url,
            tok,
            "memory.get",
            {"org": d.org, "namespace": d.namespace, "agent": "maintainer", "memory_key": d.key},
        )
        assert r.status_code == 403 or (r.status_code == 200 and r.json().get("found") is False), (
            r.text
        )
    r = _loom_search_in_checkout(control_plane_url, tok, d)
    assert r.status_code == 200, r.text
    assert d.nonce not in r.text, f"{who} read the repository's decision"


# ---- anchor_warnings and the outline: an unreadable repository answers as an unknown one ----


def _anchored(frontmatter: str = "") -> str:
    """A missing file and two symbols nothing defines, under one frontmatter block that
    starts with `frontmatter`: a reader of the repository is told the commit each was
    checked at."""
    return (
        f"---\n{frontmatter}paths: [src/gone.py]\n---\n# Guide\n\n"
        "<!-- loom:covers src/billing.py#charge #nowhere -->\n"
    )


_ANCHORED = _anchored()
_NO_REPO = "0a1b2c3d4e"  # a repository id no registry holds


@dataclasses.dataclass
class _AnchoredRepo:
    org: str
    code_ns: str
    name: str  # owner/name
    rid: str
    head: str  # its indexed commit


@pytest.fixture(scope="module")
def anchored_repo(control_plane_url: str) -> typing.Iterator[_AnchoredRepo]:
    """A repository of a fresh org that members join by approval, registered in
    `loom.code_repos` at an indexed head with no file, once every server process has
    read the registry again; its row is made inactive afterwards, through the store
    call `code.repo.remove` makes."""
    from server.code.app.index import repo_registry
    from server.code.domain.index.remote import repo_tag
    from server.code.store.index import CodeRepo

    tag = uuid.uuid4().hex[:8]
    org, code_ns, name = unique_org("leak-anchors"), f"code-anchors-{tag}", f"acme/anchors-{tag}"
    repo = _AnchoredRepo(org, code_ns, name, "", uuid.uuid4().hex + uuid.uuid4().hex[:8])
    repo.rid = repo_tag(repo_registry.remote_for(name)).removeprefix("repo:")

    async def register() -> None:
        await repo_registry.insert_entry(
            org=org,
            namespace=code_ns,
            repo=name,
            branch="main",
            classification="standard",
            join_policy="approval",
            github_token="",
            path_prefixes=[],
            exclude=[],
            created_by="leakage-suite",
        )
        await CodeRepo().set_state(org, code_ns, "git_head", repo.head)

    async def unregister() -> None:
        await CodeRepo().deactivate_code_repo(org, code_ns)

    _in_process.run(register)
    registry_change_adopted(time.monotonic())
    yield repo
    _in_process.run(unregister)


def _anchor_warnings(base: str, token: str, op: str, body: dict[str, Any]) -> list[Any]:
    r = _post(base, token, op, {"content": _ANCHORED, "title": "Guide", **body})
    assert r.status_code == 200, r.text[:300]
    return r.json()["anchor_warnings"]


def test_an_unreadable_repository_answers_anchor_warnings_and_the_outline_as_an_unknown_one(
    control_plane_url: str, anchored_repo: _AnchoredRepo, mint_test_token
) -> None:
    """A writer who cannot read the repository is answered what a repository Loom does
    not know draws, on `knowledge.add`, `upsert` and `bulk_add`: on a first write, over
    the record a reader's write of the same text left, and over a new title. The outline
    serves them no path, name, line or commit."""
    r, base = anchored_repo, control_plane_url
    ns, tag = f"docs-{uuid.uuid4().hex[:6]}", uuid.uuid4().hex[:6]
    reader = mint_test_token(
        org=r.org, namespaces=[ns, r.code_ns], roles=["writer"], subject="reader"
    )
    writer = mint_test_token(org=r.org, namespaces=[ns], roles=["writer"], subject="writer")
    at, tagged = {"org": r.org, "namespace": ns}, [f"repo:{r.rid}"]
    read_uri = f"doc://read-{tag}"

    # Positive control: the reader is told the commit each anchor was checked at.
    shown = _anchor_warnings(
        base, reader, "knowledge.add", {**at, "source_uri": read_uri, "tags": tagged}
    )
    assert {w["detail"] for w in shown} == {r.head, f"not_found@{r.head}"}, shown
    known = _post(base, reader, "knowledge.outline", {**at, "source_uri": read_uri}).json()
    assert known["repositories"] == [r.name] and r.head in json.dumps(known)

    unknown = _anchor_warnings(
        base,
        writer,
        "knowledge.add",
        {**at, "source_uri": f"doc://unknown-{tag}", "tags": [f"repo:{_NO_REPO}"]},
    )
    assert unknown == [
        {
            "code": "repository_unknown",
            "declared": f"repo:{_NO_REPO}",
            "channel": "",
            "section": "",
            "detail": "tag",
            "text": f"repository `repo:{_NO_REPO}` is unknown to this server, or you cannot read it",
        }
    ]
    # the same warning and sentence, naming the repository as the document declares it
    alike = [
        {**w, "declared": f"repo:{r.rid}", "text": w["text"].replace(_NO_REPO, r.rid)}
        for w in unknown
    ]
    over = {**at, "source_uri": read_uri, "tags": tagged}
    assert _anchor_warnings(base, writer, "knowledge.upsert", over) == alike
    outline = _post(base, writer, "knowledge.outline", {**at, "source_uri": read_uri})
    assert outline.status_code == 200, outline.text[:300]
    assert (
        _anchor_warnings(base, writer, "knowledge.upsert", {**over, "title": "Billing guide"})
        == alike
    )
    fresh = {**at, "source_uri": f"doc://fresh-{tag}", "tags": tagged}
    assert _anchor_warnings(base, writer, "knowledge.add", fresh) == alike
    bulk = _post(
        base,
        writer,
        "knowledge.bulk_add",
        {
            **at,
            "entries": [
                {"source_uri": f"doc://bulk-r-{tag}", "content": _ANCHORED, "tags": tagged},
                {
                    "source_uri": f"doc://bulk-u-{tag}",
                    "content": _ANCHORED,
                    "tags": [f"repo:{_NO_REPO}"],
                },
            ],
        },
    )
    assert bulk.status_code == 200, bulk.text[:300]
    assert [o["anchor_warnings"] for o in bulk.json()["outcomes"]] == [alike, unknown]
    by_name = {
        ref: _anchor_warnings(
            base,
            writer,
            "knowledge.add",
            {
                **at,
                "source_uri": f"doc://named-{ref}-{tag}",
                "content": _anchored(f"loom-repo: {ref}\n"),
            },
        )
        for ref in (r.name, "acme/nothing")
    }
    assert [
        {
            k: v.replace(r.name, "acme/nothing") if k in ("declared", "text") else v
            for k, v in w.items()
        }
        for w in by_name[r.name]
    ] == by_name["acme/nothing"]

    # The outline of the reader's record: states and declarations, no code detail.
    body = outline.json()
    assert r.head not in json.dumps(body)
    served = [a for e in body["sections"] for a in e["anchors"]] + body["document_anchors"]
    assert len(served) == 3
    for a in served:
        assert (a["code_details"], a["repo_id"], a["path"], a["name"]) == (False, "", "", "")
    assert body["repositories"] == []


def test_automatic_anchors_of_an_unreadable_repository_answer_as_an_unknown_ones(
    control_plane_url: str, anchored_repo: _AnchoredRepo, mint_test_token, ch_client
) -> None:
    """A reader's write of a section naming 17 definitions of the repository as code
    leaves 16 automatic anchors and the bound they met. A member who cannot read the
    repository is served that document's outline and list count exactly as those of the
    same text whose tag names a repository Loom does not know."""
    r, base = anchored_repo, control_plane_url
    tag = uuid.uuid4().hex[:6]
    read_ns, unknown_ns = f"docs-{tag}", f"docs-unknown-{tag}"
    names = [f"settle_{tag}_{i:02}" for i in range(17)]
    ch_client.insert(
        "loom.code_symbols",
        [
            [r.org, r.code_ns, "treesitter", n, f"id-{n}", n, "function", "src/settle.py", i, i]
            for i, n in enumerate(names, start=1)
        ],
        column_names=[
            "org",
            "namespace",
            "tier",
            "qualified_name",
            "symbol_id",
            "name",
            "kind",
            "path",
            "start_line",
            "end_line",
        ],
    )
    reader = mint_test_token(
        org=r.org, namespaces=[read_ns, r.code_ns], roles=["writer"], subject="reader"
    )
    member = mint_test_token(
        org=r.org, namespaces=[read_ns, unknown_ns], roles=["writer"], subject="member"
    )
    text = "# Guide\n\n## Pay\n\nCall " + ", ".join(f"`{n}`" for n in names) + ".\n"
    doc = {"source_uri": f"doc://auto-{tag}", "title": "Guide", "content": text}
    written = _post(
        base,
        reader,
        "knowledge.add",
        {**doc, "org": r.org, "namespace": read_ns, "tags": [f"repo:{r.rid}"]},
    )
    assert written.status_code == 200, written.text[:300]
    # Positive control: the reader is told the bound and served the anchors.
    assert [w["detail"] for w in written.json()["anchor_warnings"]] == ["automatic:16/17"]
    shown = _post(
        base, reader, "knowledge.outline", {"org": r.org, "namespace": read_ns, **doc}
    ).json()
    automatic = [a for e in shown["sections"] for a in e["anchors"] if a["channel"] == "automatic"]
    assert len(automatic) == 16, shown
    unknown = _post(
        base,
        member,
        "knowledge.add",
        {**doc, "org": r.org, "namespace": unknown_ns, "tags": [f"repo:{_NO_REPO}"]},
    )
    assert unknown.status_code == 200, unknown.text[:300]

    def served(ns: str) -> tuple[dict[str, Any], list[Any]]:
        at = {"org": r.org, "namespace": ns}
        body = _post(base, member, "knowledge.outline", {**at, "source_uri": doc["source_uri"]})
        assert body.status_code == 200, body.text[:300]
        fields = ("sections", "document_anchors", "anchor_warnings", "scope_via", "automatic")
        listed = _post(base, member, "knowledge.list", {**at, "fields": ["anchor_warnings"]})
        assert listed.status_code == 200, listed.text[:300]
        counts = [row["anchor_warnings"] for row in listed.json()["rows"]]
        return {k: body.json()[k] for k in (*fields, "repositories")}, counts

    outline, counts = served(read_ns)
    assert (outline, counts) == served(unknown_ns)
    assert counts == [0] and outline["automatic"] is None


def test_a_namespace_or_source_naming_an_unreadable_repository_is_refused_as_an_unknown_one(
    control_plane_url: str, anchored_repo: _AnchoredRepo, mint_test_token, ch_client
) -> None:
    """`namespace.register` with `document_repo` and `knowledge.source.add` and `update`
    with `repo` refuse a repository the caller cannot read in the words an unknown one
    draws, and change nothing; `namespace.get` serves its name only to a reader."""
    from tests.integration._sources import CONFIG, NAME, seed_source

    r, base = anchored_repo, control_plane_url
    ns = f"docs-{uuid.uuid4().hex[:6]}"
    reader = mint_test_token(
        org=r.org, namespaces=[ns, r.code_ns], roles=["admin"], subject="reader"
    )
    admin = mint_test_token(org=r.org, namespaces=[ns], roles=["admin"], subject="admin")
    at = {"org": r.org, "namespace": ns}

    def refused(op: str, body: dict[str, Any], field: str) -> None:
        details = []
        for ref in (r.name, "acme/nothing"):
            out = _post(base, admin, op, {**body, field: ref})
            assert out.status_code == 422, out.text[:300]
            details.append(json.loads(json.dumps(out.json()["detail"]).replace(ref, "<ref>")))
        assert details[0] == details[1], details
        assert "is unknown to this server, or you cannot read it" in details[0]["message"]

    # namespace.register: the reader sets the rules; the admin's call names it in vain.
    register = {**at, "owner_email": "reader@example.com"}
    out = _post(base, reader, "namespace.register", {**register, "document_repo": r.name})
    assert out.status_code == 200, out.text[:300]
    assert out.json()["document_rules"]["document_repo_name"] == r.name
    refused("namespace.register", {**register, "document_auto_anchors": False}, "document_repo")
    rules = {
        who: _post(base, token, "namespace.get", at).json()["document_rules"]
        for who, token in (("reader", reader), ("admin", admin))
    }
    assert (rules["reader"]["document_repo"], rules["reader"]["document_repo_name"]) == (
        r.rid,
        r.name,
    )
    assert rules["admin"]["document_repo_name"] == ""
    assert rules["admin"]["document_auto_anchors"] is True  # the refused call set nothing

    # knowledge.source.add: past the repository, the reader's add reaches the probe.
    add = {**at, "name": "decks", "kind": "gdrive", "config": CONFIG, "credential": "{}"}
    probed = _post(base, reader, "knowledge.source.add", {**add, "repo": r.name})
    assert probed.json()["detail"]["code"] == "CREDENTIAL_REFUSED", probed.text[:300]
    refused("knowledge.source.add", add, "repo")

    # knowledge.source.update: the reader's update stores the id; the admin's keeps it.
    seed_source(ch_client, r.org, ns)
    named = {**at, "name": NAME}
    moved = _post(base, reader, "knowledge.source.update", {**named, "repo": r.name})
    assert moved.status_code == 200 and moved.json()["repo"] == r.rid, moved.text[:300]
    refused("knowledge.source.update", named, "repo")
    listed = _post(base, admin, "knowledge.source.list", at).json()["sources"]
    assert [s["repo"] for s in listed if s["name"] == NAME] == [r.rid]


def _checked_texts(base: str, token: str, org: str, ns: str, texts: list[Any]) -> list[Any]:
    r = _post(base, token, "knowledge.inspect", {"org": org, "namespace": ns, "check_texts": texts})
    assert r.status_code == 200, r.text[:300]
    return r.json()["check_results"]


def test_check_texts_answer_an_unreadable_repository_and_namespace_as_unknown_ones(
    control_plane_url: str, anchored_repo: _AnchoredRepo, mint_test_token
) -> None:
    """`knowledge.inspect check_texts` answers a writer who cannot read the repository
    exactly what it answers for a repository Loom does not know: not checked, one
    repository_unknown warning, no commit, anchor or link. A link into a namespace the
    caller cannot read is broken as one to a missing document is, so the check tells
    nobody that a page exists there. A reader of the repository and of the namespace is
    told both (the positive control)."""
    r, base = anchored_repo, control_plane_url
    tag = uuid.uuid4().hex[:6]
    ns, hidden = f"docs-{tag}", f"hidden-{tag}"
    owner = mint_test_token(org=r.org, namespaces=[hidden], roles=["writer"], subject="owner")
    reader = mint_test_token(
        org=r.org, namespaces=[ns, r.code_ns, hidden], roles=["writer"], subject="reader"
    )
    writer = mint_test_token(
        org=r.org, namespaces=[ns, r.code_ns], roles=["writer"], subject="writer"
    )
    stranger = mint_test_token(org=r.org, namespaces=[ns], roles=["writer"], subject="stranger")
    page = {"org": r.org, "namespace": hidden, "source_uri": "runbook.md"}
    added = _post(base, owner, "knowledge.add", {**page, "content": "# Runbook\n\nPage.\n"})
    assert added.status_code == 200, added.text[:300]
    text = (
        f"{_ANCHORED}\nSee [runbook](knowledge:{hidden}/runbook.md) and"
        f" [gone](knowledge:{hidden}/gone.md).\n"
    )

    def sent(repo: str) -> list[dict[str, str]]:
        return [{"repo": repo, "repo_path": "docs/guide.md", "content": text}]

    (known,) = _checked_texts(base, reader, r.org, ns, sent(r.name))
    assert (known["known"], known["indexed_commit"]) == (True, r.head), known
    assert len(known["anchors"]) == 3 and r.head in json.dumps(known)
    assert [link["link"] for link in known["links_broken"]] == [f"knowledge:{hidden}/gone.md"]

    (unreadable,) = _checked_texts(base, stranger, r.org, ns, sent(r.name))
    (unknown,) = _checked_texts(base, stranger, r.org, ns, sent("acme/nothing"))
    assert unknown["known"] is False and unknown["warnings"][0]["code"] == "repository_unknown"
    assert {**unreadable, "repo": "acme/nothing"} == unknown
    assert r.head not in json.dumps(unreadable)

    (linked,) = _checked_texts(base, writer, r.org, ns, sent(r.name))
    assert linked["known"] is True, linked
    broken = [(link["section"], link["link"]) for link in linked["links_broken"]]
    assert broken == [
        ("Guide", f"knowledge:{hidden}/runbook.md"),
        ("Guide", f"knowledge:{hidden}/gone.md"),
    ]


def test_pr_block_answers_an_unreadable_repository_as_unindexed(
    control_plane_url: str, anchored_repo: _AnchoredRepo, mint_test_token
) -> None:
    """`decision.pr_block` answers a caller who cannot read a repository's trunk what it
    answers for a repository Loom does not index: the decisions of the runs that linked
    themselves to the PR, in the namespaces the caller reads, and no trunk decision, shown
    or counted. A `Loom-Run:` trailer that the repository's PR history recorded on another
    PR moves no decision there and names no PR. A reference that names no repository is
    a 404, alike for a reader of the trunk and for a caller who cannot read it, to whom the
    indexed repository's `owner/name` names none. A reader of the trunk is served its
    decision, and the trailer's PR (the positive controls)."""
    from types import SimpleNamespace

    from server.clients.github import MergedPR
    from server.code.app import run_links
    from server.code.app.index import repo_registry
    from server.memory.api.models_decision import DecisionRecordInput
    from server.memory.app.decision import handle_decision_record

    r, base = anchored_repo, control_plane_url
    tag = uuid.uuid4().hex[:6]
    ns = f"coding-{tag}"
    reader = mint_test_token(
        org=r.org, namespaces=[ns, r.code_ns], roles=["writer"], subject="reader"
    )
    stranger = mint_test_token(org=r.org, namespaces=[ns], roles=["writer"], subject="stranger")
    at = {"org": r.org, "namespace": ns}

    def decided(namespace: str, run_id: str, scenario: str) -> str:
        record = DecisionRecordInput(
            org=r.org,
            namespace=namespace,
            agent="a",
            run_id=run_id,
            category="design",
            scenario=f"{scenario} {tag}",
            reasoning="Retries absorb a flaky store.",
            outcome=f"{scenario}: settled {tag}",
            files=["src/uploads/retry.py"],
        )
        return _in_process.run(lambda: handle_decision_record(record)).memory_key

    def linked_run(remote: str, scenario: str) -> tuple[str, str]:
        """A run of `remote` that linked itself to PR 41, with one decision in `ns`."""
        begun = _post(base, reader, "run.begin", {**at, "agent": "a", "goal": "g", "repo": remote})
        assert begun.status_code == 200, begun.text[:300]
        run_id = begun.json()["run_id"]
        linked = _post(base, reader, "run.progress", {**at, "run_id": run_id, "pr_number": 41})
        assert linked.status_code == 200 and linked.json()["skipped"] == [], linked.text[:300]
        return run_id, decided(ns, run_id, scenario)

    def block(token: str, repo: str) -> httpx.Response:
        """PR 41's block, its whole path list missing every decision's files: a decision
        then belongs to another PR of its run, when the run has one."""
        args = {**at, "repo": repo, "pr_number": 41, "pr_files": ["docs/uploads.md"]}
        return _post(base, token, "decision.pr_block", args)

    indexed, unindexed = repo_registry.remote_for(r.name), f"github.com/acme/none-{tag}"
    run_x, key_x = linked_run(indexed, "Where uploads retry")
    trunk_key = decided(r.code_ns, run_x, "Which store the trunk reads")
    run_y, key_y = linked_run(unindexed, "How long a retry waits")

    shown = block(reader, r.name)
    assert shown.status_code == 200, shown.text[:300]
    assert {(d["key"], d["namespace"]) for d in shown.json()["decisions"]} == {
        (trunk_key, r.code_ns),
        (key_x, ns),
    }

    # PR history records run X's trailer on merged PR 40, which a reader of the trunk then
    # reads as run X's other PR: its decisions belong there.
    merged = datetime.now(UTC)
    trailer = MergedPR(
        number=40,
        title="Retry uploads",
        author="eve",
        labels=[],
        merge_commit_sha=uuid.uuid4().hex + uuid.uuid4().hex[:8],
        merged_at=merged,
        updated_at=merged,
        body=f"Retries uploads.\n\nLoom-Run: {run_x}\n",
    )
    cfg = SimpleNamespace(org=r.org, git_remote=indexed, repo=r.name)
    assert _in_process.run(lambda: run_links.record_trailers(cfg, [trailer])) == (1, 0)
    moved = block(reader, r.name).json()
    assert moved["decisions"] == [] and moved["elsewhere"] == {"count": 2, "prs": [40]}

    unreadable, unknown = block(stranger, indexed), block(stranger, unindexed)
    for answer, run_id, key in ((unreadable, run_x, key_x), (unknown, run_y, key_y)):
        assert answer.status_code == 200, answer.text[:300]
        body = answer.json()
        assert [(d["key"], d["namespace"]) for d in body["decisions"]] == [(key, ns)]
        assert body["runs"] == [run_id] and not body.get("degraded"), body
    assert trunk_key not in unreadable.text and r.code_ns not in unreadable.text
    # `elsewhere` and `not_current` are compared whole: no PR number or count of the
    # repository's history reaches the caller.
    varying = {"block", "hash", "offer_hash", "preview", "decisions", "added", "runs"}
    assert {k: v for k, v in unreadable.json().items() if k not in varying} == {
        k: v for k, v in unknown.json().items() if k not in varying
    }

    nothing = [
        block(token, ref)
        for token, ref in ((reader, "acme/nothing"), (stranger, "acme/nothing"), (stranger, r.name))
    ]
    assert [n.status_code for n in nothing] == [404, 404, 404]
    assert len({json.dumps(n.json()["detail"], sort_keys=True) for n in nothing}) == 1
    assert r.name not in nothing[2].text


# ---- memory.for_file where the default scope is all_mine: the caller's rows elsewhere ----

_SCOPE_SETTING = "memory_search_default_namespace_scope"


@dataclasses.dataclass
class _FileRow:
    org: str
    home: str  # the namespace the owner's file lookups address
    records: str  # another namespace of the owner's, which holds the canary
    path: str
    repo: str  # the canary's `repo:` tag
    nonce: str
    owner: str  # the owner's token: it names both namespaces


def _set_default_scope(base: str, operator: str, body: dict[str, Any]) -> None:
    """Set or clear the deployment's default scope (a live setting)."""
    r = httpx.post(
        f"{base}/v1/admin/settings.set",
        json={"name": _SCOPE_SETTING, **body},
        headers={"Authorization": f"Bearer {operator}"},
        timeout=30.0,
    )
    assert r.status_code == 200, r.text


def test_code_catch_up_into_namespace_a_reads_nothing(
    control_plane_url: str, anchored_repo: _AnchoredRepo, mint_test_token, ch_client
) -> None:
    """A member who cannot read the repository's code namespace, and a principal of
    another org, are answered `code.catch_up` exactly as for a repository Loom does not
    know, by name and by code namespace, and keep no position there even when the call
    asks. Naming the repository's org from another org is refused without its names."""
    r, base = anchored_repo, control_plane_url
    tag = uuid.uuid4().hex[:6]
    reader = mint_test_token(
        org=r.org, namespaces=[r.code_ns], roles=["viewer"], subject=f"reader-{tag}"
    )
    member = mint_test_token(
        org=r.org, namespaces=[f"docs-{tag}"], roles=["writer"], subject=f"member-{tag}"
    )
    other_org = f"{r.org}-other"
    stranger = mint_test_token(
        org=other_org, namespaces=["*"], roles=["admin", "writer"], subject=f"mallory-{tag}"
    )
    ask = {"org": r.org, "prefix": "/", "since": "2026-01-01", "remember": True}

    def caught_up(token: str, **named: str) -> dict[str, Any]:
        out = _post(base, token, "code.catch_up", {**ask, **named})
        assert out.status_code == 200, out.text[:300]
        # the window's ends follow the clock: two calls may fall in two seconds
        clocked = ("trace_run_id", "since_at", "until_at")
        return {k: v for k, v in out.json().items() if k not in clocked}

    # Positive control: the reader is told the repository and its code namespace.
    known = caught_up(reader, repo=r.name)
    assert known["coverage"]["indexed"] is True
    assert (known["repo"], known["namespace"]) == (r.name, r.code_ns)

    unknown = caught_up(member, repo=f"acme/nothing-{tag}")
    assert unknown["coverage"]["indexed"] is False and unknown["repo"] == ""
    for named in ({"repo": r.name}, {"repo": r.code_ns}, {"namespace": r.code_ns}):
        hidden = caught_up(member, **named)
        assert hidden == unknown, named
        assert r.name not in json.dumps(hidden) and r.code_ns not in json.dumps(hidden)
        # another org's principal, in its own org, over a folder of the repository
        foreign = caught_up(stranger, org=other_org, prefix="canary/", **named)
        assert foreign == unknown, named
        assert r.name not in json.dumps(foreign) and r.code_ns not in json.dumps(foreign)
    refused = _post(base, stranger, "code.catch_up", {**ask, "repo": r.name})
    assert refused.status_code == 403, refused.text[:300]
    assert r.code_ns not in refused.text
    kept = ch_client.query(
        "SELECT count() FROM loom.read_receipts WHERE kind = 'code_catch_up'"
        " AND org IN {orgs:Array(String)} AND actor IN {actors:Array(String)}",
        parameters={"orgs": [r.org, other_org], "actors": [f"member-{tag}", f"mallory-{tag}"]},
    ).result_rows[0][0]
    assert kept == 0


# The lookups each assertion repeats, so that more than one web process answers. They
# say nothing of a process that answered none: `file_row` waits the override bound out.
_FILE_LOOKUPS = 6


def _owner_is_served(base: str, row: _FileRow) -> list[bool]:
    """Whether each of the owner's lookups served the canary."""
    return [row.nonce in _for_file(base, row.owner, row).text for _ in range(_FILE_LOOKUPS)]


@pytest.fixture
def file_row(control_plane_url: str, mint_test_token) -> typing.Iterator[_FileRow]:
    """A canary the owner wrote about a file of a repository, in a namespace beside the
    one their file lookups address, on a deployment whose default scope is `all_mine`
    for the length of the test: the setting is deployment-wide, so a platform admin
    sets it and clears it afterwards. Every server process holds a change of the
    setting one override refresh after it (`overrides_adopted_sync`), so the fixture
    waits that bound out after the set and after the clear. It yields once the owner's
    lookups serve the canary (the row is readable), and returns once none does."""
    org, tail = unique_org("leak-file"), uuid.uuid4().hex[:6]
    row = _FileRow(
        org=org,
        home=f"session-{tail}",
        records=f"records-{tail}",
        path=f"src/leak_{tail}/widget.py",
        repo=f"repo:{uuid.uuid4().hex[:10]}",
        nonce=_canary(),
        owner="",
    )
    row.owner = mint_test_token(
        org=org, namespaces=[row.home, row.records], roles=["writer"], subject="pat"
    )
    r = _post(
        control_plane_url,
        row.owner,
        "memory.set",
        {
            "org": org,
            "namespace": row.records,
            "agent": "pat",
            "memory_key": f"lesson_{tail}",
            "value": f"The widget keeps its lock while it retries; {row.nonce} measured it.",
            "memory_type": "semantic",
            "files": [row.path],
            "tags": [row.repo],
        },
    )
    assert r.status_code == 200, r.text
    operator = mint_test_token(org="*", roles=["platform_admin"], subject="leak-operator")
    _set_default_scope(control_plane_url, operator, {"value": "all_mine"})
    try:
        overrides_adopted_sync()
        wait_until(
            lambda: all(_owner_is_served(control_plane_url, row)),
            max_wait=30.0,
            interval=0.5,
            description="the owner's lookups to serve the canary",
        )
        yield row
    finally:
        _set_default_scope(control_plane_url, operator, {"clear": True})
        overrides_adopted_sync()
        wait_until(
            lambda: not any(_owner_is_served(control_plane_url, row)),
            max_wait=30.0,
            interval=0.5,
            description="no lookup of the owner's to serve the canary",
        )


def _for_file(base: str, token: str, row: _FileRow, **over: Any) -> httpx.Response:
    """The lookup a coding plugin sends for a file of a checkout with a remote: the
    caller's own namespace, the path and the checkout's `repo:` tag."""
    body = {"org": row.org, "namespace": row.home, "path": row.path, "tags": [row.repo]}
    return _post(base, token, "memory.for_file", body | over)


def test_positive_control_the_owner_reads_their_row_of_another_namespace_for_its_file(
    control_plane_url, file_row
) -> None:
    for _ in range(_FILE_LOOKUPS):
        r = _for_file(control_plane_url, file_row.owner, file_row)
        assert r.status_code == 200, r.text
        assert file_row.nonce in r.text, "the wider read served nothing: the suite is vacuous"
        assert [h["namespace"] for h in r.json()["hits"]] == [file_row.records]


@pytest.mark.parametrize(
    "who",
    [
        "another_principal",
        "another_principal_org_wide",
        "token_without_the_namespace",
        "other_org",
        "no_repo_tag",
        "another_repo_tag",
    ],
)
def test_the_file_lookups_wider_read_serves_only_the_callers_own_rows(
    control_plane_url, file_row, mint_test_token, who
) -> None:
    """`memory.for_file` under `all_mine` reads the caller's other namespaces for the rows
    the caller wrote, for a request that names the row's repository. Another principal
    who views the namespace, the owner under a token that does not name it, a principal
    of another org, and a request with no `repo:` tag or another repository's each get
    nothing."""
    d, tail = file_row, uuid.uuid4().hex[:6]
    token, body = d.owner, {}
    if who == "another_principal":
        # A viewer of the namespace reads its rows by naming it; here it is one of
        # the caller's fan-out, and the row is not the caller's.
        body = {"namespace": f"session-b-{tail}"}
        token = mint_test_token(
            org=d.org, namespaces=[body["namespace"], d.records], roles=["viewer"], subject="quinn"
        )
    elif who == "another_principal_org_wide":
        body = {"namespace": f"session-b-{tail}"}
        token = mint_test_token(org=d.org, namespaces=["*"], roles=["viewer"], subject="quinn")
    elif who == "token_without_the_namespace":
        token = mint_test_token(org=d.org, namespaces=[d.home], roles=["writer"], subject="pat")
    elif who == "other_org":
        body = {"org": unique_org("leak-file-other")}
        token = mint_test_token(
            org=body["org"], namespaces=[d.home, d.records], roles=["writer"], subject="pat"
        )
    elif who == "no_repo_tag":
        body = {"tags": []}
    else:
        body = {"tags": [f"repo:{uuid.uuid4().hex[:10]}"]}
    for _ in range(_FILE_LOOKUPS):
        r = _for_file(control_plane_url, token, d, **body)
        assert r.status_code == 200, r.text
        assert d.nonce not in r.text, f"{who} read the owner's row: {r.text[:500]}"
        assert r.json()["total"] == 0, r.text
    if who == "other_org":
        # The owner's org named by another org's token is refused, not answered.
        r = _for_file(control_plane_url, token, d)
        assert r.status_code == 403, r.text
        assert d.nonce not in r.text


def test_a_viewer_of_another_namespace_sees_no_assigned_source(
    control_plane_url, seed, tokens, mint_test_token, ch_client, worker_source_org
) -> None:
    """A source assigned to a worker subject is shown to every reader of its namespace
    and to nobody else: tenant B's viewer, writer and admin and a principal of another
    org get the gate's refusal for `list`, `inspect` and the assignment itself, and none
    of the answers carries the source's name, items, worker subject or manager."""
    # The seed's org is no `unique_org`, so the session purge never deletes its rows.
    worker_source_org(seed.org)
    tail = uuid.uuid4().hex[:6]
    trust, nonce = f"leakfleet{tail}", _canary()
    home, worker = f"{trust}-scout", f"sa:{trust}:scout"
    # The agent's home as its first exchange leaves it: the directory row and the
    # agent's own admin grant.
    ch_client.insert(
        "loom.namespaces",
        [[seed.org, home, worker, [f"machine:{trust}"]]],
        column_names=["org", "namespace", "owner_email", "tags"],
    )
    ch_client.insert(
        "loom.namespace_grants",
        [[seed.org, home, worker, "admin", worker, 1]],
        column_names=["org", "namespace", "subject", "role", "granted_by", "version"],
    )
    host = mint_test_token(
        org=seed.org, namespaces=[home], roles=["admin"], subject=f"host-{nonce}"
    )
    assign = {
        "org": seed.org,
        "namespace": home,
        "name": f"s{nonce[-12:]}",
        "worker_subject": worker,
        "reader": "pages",
        "ref": "notes-1",
        "generation": 1,
        "profile_digest": "ab" * 32,
        "selection": "selected",
        "items": [{"id": f"page-{nonce}"}],
    }
    made = _post(control_plane_url, host, "knowledge.source.worker_assign", assign)
    assert made.status_code == 200, made.text[:300]
    at = {"org": seed.org, "namespace": home}
    named = {**at, "name": assign["name"]}
    # Positive control: a reader of the namespace is shown the canary.
    reader = mint_test_token(org=seed.org, namespaces=[home], roles=["viewer"], subject="rita")
    shown = _post(control_plane_url, reader, "knowledge.source.list", at)
    assert shown.status_code == 200 and nonce in shown.text, shown.text[:300]

    secrets = (nonce, assign["name"], worker, trust)
    for who in ("b_viewer", "b_writer", "b_admin", "other_org"):
        for op, body in (
            ("knowledge.source.list", at),
            ("knowledge.source.inspect", named),
            ("knowledge.source.worker_assign", {**assign, "generation": 2}),
        ):
            r = _post(control_plane_url, tokens[who], op, body)
            assert r.status_code == 403, f"{who} {op}: {r.status_code} {r.text[:200]}"
            # The body echoes the namespace the caller named; nothing of the row.
            assert not any(s in r.text.replace(home, "") for s in secrets), f"{who} {op}"
        # Its own namespace lists nothing of it.
        own = {"org": seed.org, "namespace": seed.ns_b}
        if who != "other_org":
            r = _post(control_plane_url, tokens[who], "knowledge.source.list", own)
            assert r.status_code == 200, f"{who}: {r.text[:200]}"
            assert not any(s in r.text for s in secrets), who
    # The refused assignments changed nothing.
    after = _post(control_plane_url, reader, "knowledge.source.inspect", named)
    assert after.status_code == 200 and after.json()["managed_by"] == f"host-{nonce}"


def test_a_viewer_of_another_namespace_sees_no_service_workers_source_or_copy(
    control_plane_url, seed, tokens, mint_test_token, worker_source_org
) -> None:
    """A source a service account syncs into a shared namespace, and the copy its turn
    uploaded, are shown to the readers of that namespace and to nobody else. Tenant B's
    viewer, writer and admin and a principal of another org get the gate's refusal for
    `list`, `inspect`, a search, a read and the turn's ops on namespace A, find nothing
    of it in their own namespace, and are answered a claim as a subject with no source
    is: the org-wide claim answers only rows that name the caller's own subject."""
    import hashlib

    worker_source_org(seed.org)
    nonce = _canary()
    service, name = f"sa:leak-sync-{nonce[-6:]}", f"s{nonce[-12:]}"
    at = {"org": seed.org, "namespace": seed.ns_a}
    named = {**at, "name": name}
    host = mint_test_token(
        org=seed.org, namespaces=[seed.ns_a], roles=["admin"], subject=f"host-{nonce}"
    )
    made = _post(
        control_plane_url,
        host,
        "knowledge.source.worker_assign",
        {
            **named,
            "worker_subject": service,
            "reader": "pages",
            "ref": "docs-1",
            "generation": 1,
            "profile_digest": "ab" * 32,
            "selection": "selected",
            "items": [{"id": f"page-{nonce}"}],
        },
    )
    assert made.status_code == 200, made.text[:300]
    worker = mint_test_token(
        org=seed.org, namespaces=[seed.ns_a], roles=["writer"], subject=service
    )
    poll = {"org": seed.org, "readers": ["pages"], "profile_digests": ["ab" * 32]}
    turn = _post(control_plane_url, worker, "knowledge.source.worker.claim", poll)
    assert turn.status_code == 200 and turn.json()["status"] == "claimed", turn.text[:300]
    mine = {**named, "claim": turn.json()["claim"]}
    text = f"The {nonce} ledger is kept in the north vault."
    put = _post(
        control_plane_url,
        worker,
        "knowledge.source.worker.put",
        {
            **mine,
            "document_id": f"page-{nonce}",
            "revision": "r1",
            "text_sha256": hashlib.sha256(text.encode()).hexdigest(),
            "title": f"Ledger {nonce}",
            "mime_type": "text/plain",
            "payload": text,
        },
    )
    assert put.status_code == 200 and put.json()["status"] == "stored", put.text[:300]
    uri = put.json()["source_uri"]
    done = _post(
        control_plane_url,
        worker,
        "knowledge.source.worker.commit",
        {**mine, "seq": 1, "done": True, "listing": "complete", "counts": {"listed": 1}},
    )
    assert done.status_code == 200, done.text[:300]

    # Positive control: a reader of the namespace is shown the source and finds the copy.
    reader = mint_test_token(org=seed.org, namespaces=[seed.ns_a], roles=["viewer"], subject="rita")
    search = {"query": f"{nonce} ledger north vault", "top_k": 5}
    shown = _post(control_plane_url, reader, "knowledge.source.list", at)
    assert shown.status_code == 200 and nonce in shown.text, shown.text[:300]
    found = _post(control_plane_url, reader, "knowledge.search", {**at, **search})
    assert found.status_code == 200, found.text[:300]
    assert uri in [h["source_uri"] for h in found.json()["results"]]

    secrets = (nonce, name, service, uri)
    none = _post(
        control_plane_url,
        mint_test_token(org=seed.org, namespaces=[seed.ns_b], roles=["writer"], subject="sa:x"),
        "knowledge.source.worker.claim",
        poll,
    )
    assert none.status_code == 200 and none.json()["status"] == "none", none.text[:300]
    for who in ("b_viewer", "b_writer", "b_admin", "other_org"):
        for op, body in (
            ("knowledge.source.list", at),
            ("knowledge.source.inspect", named),
            ("knowledge.search", {**at, **search}),
            ("knowledge.get", {**at, "source_uri": uri}),
            ("knowledge.source.worker.stored", mine),
            ("knowledge.source.worker.commit", {**mine, "seq": 2}),
        ):
            r = _post(control_plane_url, tokens[who], op, body)
            assert r.status_code == 403, f"{who} {op}: {r.status_code} {r.text[:200]}"
            # The body echoes the namespace the caller named; nothing of the row.
            assert not any(s in r.text for s in secrets), f"{who} {op}"
        # A claim names no namespace: the caller's own subject names no source, and the
        # answer is the one any subject with no source gets.
        org = seed.org if who != "other_org" else f"{seed.org}-other"
        r = _post(
            control_plane_url, tokens[who], "knowledge.source.worker.claim", {**poll, "org": org}
        )
        if who == "b_viewer":
            assert r.status_code == 403, r.text[:200]  # the op's role
        else:
            assert (r.status_code, r.json()) == (none.status_code, none.json()), who
        assert not any(s in r.text for s in secrets), who
        # Its own namespace lists and finds nothing of it.
        if who != "other_org":
            own = {"org": seed.org, "namespace": seed.ns_b}
            for op, body in (
                ("knowledge.source.list", own),
                ("knowledge.search", {**own, **search}),
            ):
                r = _post(control_plane_url, tokens[who], op, body)
                assert r.status_code == 200, f"{who} {op}: {r.text[:200]}"
                assert not any(s in r.text for s in secrets), f"{who} {op}"
    # A writer of namespace A who is not the worker subject is offered nothing either:
    # the role offers nothing without the assignment.
    r = _post(control_plane_url, tokens["a_writer"], "knowledge.source.worker.claim", poll)
    assert (r.status_code, r.json()) == (none.status_code, none.json())
    # The source and its copy are as they were.
    after = _post(control_plane_url, reader, "knowledge.source.inspect", named)
    assert after.status_code == 200 and after.json()["managed_by"] == f"host-{nonce}"
    assert after.json()["sync"]["status"] == "ok"


async def _registered_sources(*found: Any) -> None:
    """Write each of `found` as a registry row, the way a registration leaves it: a
    connected one without a connection id gets one minted as an account's is, the only
    kind the connected-account cleanup of `loom reconcile` accepts."""
    from server.core.ch import set_query_tag
    from server.knowledge.app import connected_accounts as accounts
    from server.knowledge.store import sources

    set_query_tag("test.source_evidence")
    async with _in_process.stores():
        for src in found:
            if src.credential_mode == "connected" and not src.connection_id:
                src = dataclasses.replace(src, connection_id=accounts._next_connection())
            await sources.insert_source(src)


def _source_answers(base: str, token: str, at: dict[str, str], name: str) -> list[dict[str, Any]]:
    """The source as `knowledge.source.list` and `knowledge.source.inspect` answer it."""
    listed = _post(base, token, "knowledge.source.list", at)
    assert listed.status_code == 200, listed.text[:300]
    (entry,) = [s for s in listed.json()["sources"] if s["name"] == name]
    seen = _post(base, token, "knowledge.source.inspect", {**at, "name": name})
    assert seen.status_code == 200, seen.text[:300]
    return [entry, seen.json()]


async def test_a_sources_owner_is_named_to_the_collections_administrators_only(
    control_plane_url, mint_test_token
) -> None:
    """A source connected with one person's account names that person to the
    collection's administrators and to no other reader, and shows neither what it reads
    nor how its sync went."""
    from server.knowledge.domain.sources import KnowledgeSource

    org, ns = unique_org("source-owner"), f"team-{uuid.uuid4().hex[:6]}"
    nonce = _canary()
    owner, item = f"owner-{nonce}", f"file-{nonce}"
    await _registered_sources(
        KnowledgeSource(
            org=org,
            namespace=ns,
            name="handbook",
            kind="gdrive",
            source_id=str(uuid.uuid4()),
            items=[{"type": "file", "id": item}],
            access="mirrored",
            credential_mode="connected",
            owner_subject=owner,
            created_by=owner,
            active=True,
        )
    )
    at = {"org": org, "namespace": ns}
    admin = mint_test_token(org=org, namespaces=[ns], roles=["admin"], subject="adele")
    for answer in _source_answers(control_plane_url, admin, at, "handbook"):
        assert answer["owner_subject"] == owner, answer
        assert answer["owned_by_caller"] is False and answer["items"] == []
        assert answer["created_by"] == "" and answer["sync"]["status"] == ""
        assert item not in json.dumps(answer)
    for role in ("viewer", "writer"):
        reader = mint_test_token(org=org, namespaces=[ns], roles=[role], subject="rita")
        for answer in _source_answers(control_plane_url, reader, at, "handbook"):
            assert answer["owner_subject"] == "" and nonce not in json.dumps(answer), role


async def test_an_administrator_reads_stale_on_a_shared_permission_checked_source_and_a_reader_reads_nothing(
    control_plane_url, mint_test_token
) -> None:
    """A source read with a shared credential whose copies the provider's permissions
    decide has no listing here, so the read check admits nobody to them: the
    collection's administrator reads `stale` and a reader reads no state."""
    from server.knowledge.domain.sources import KnowledgeSource

    org, ns = unique_org("source-state"), f"team-{uuid.uuid4().hex[:6]}"
    await _registered_sources(
        KnowledgeSource(
            org=org,
            namespace=ns,
            name="policies",
            kind="gdrive",
            source_id=str(uuid.uuid4()),
            items=[{"type": "folder", "id": "synthetic-folder"}],
            access="mirrored",
            active=True,
        )
    )
    at = {"org": org, "namespace": ns}
    admin = mint_test_token(org=org, namespaces=[ns], roles=["admin"], subject="adele")
    reader = mint_test_token(org=org, namespaces=[ns], roles=["viewer"], subject="rita")
    listed, seen = _source_answers(control_plane_url, admin, at, "policies")
    rule = "source_permission_checked"
    assert seen["access_rule"]["reader_policy"] == rule, seen
    assert seen["permission_evidence"] == "stale", seen
    # The list answers no state to anyone.
    assert "permission_evidence" not in listed
    listed, seen = _source_answers(control_plane_url, reader, at, "policies")
    assert seen["access_rule"]["reader_policy"] == rule and seen["permission_evidence"] == ""
    assert "permission_evidence" not in listed


async def test_another_organizations_administrator_gets_the_missing_collection_answer(
    control_plane_url, mint_test_token
) -> None:
    """An administrator of another organization asking for a collection's sources is
    answered as for a collection that does not exist, before any source is read."""
    from server.knowledge.domain.sources import KnowledgeSource

    org, ns = unique_org("source-foreign"), f"team-{uuid.uuid4().hex[:6]}"
    nonce = _canary()
    owner = f"owner-{nonce}"
    await _registered_sources(
        KnowledgeSource(
            org=org,
            namespace=ns,
            name=f"s{nonce[-12:]}",
            kind="gdrive",
            source_id=str(uuid.uuid4()),
            items=[{"type": "file", "id": f"file-{nonce}"}],
            access="mirrored",
            credential_mode="connected",
            owner_subject=owner,
            created_by=owner,
            active=True,
        )
    )
    outsider = mint_test_token(
        org=f"{org}-other", namespaces=["*"], roles=["admin", "writer"], subject="mallory"
    )
    missing = f"team-{uuid.uuid4().hex[:6]}"
    for op, named in (
        ("knowledge.source.list", {}),
        ("knowledge.source.inspect", {"name": f"s{nonce[-12:]}"}),
    ):
        held = _post(control_plane_url, outsider, op, {"org": org, "namespace": ns, **named})
        absent = _post(control_plane_url, outsider, op, {"org": org, "namespace": missing, **named})
        assert held.status_code == absent.status_code != 200, f"{op}: {held.text[:200]}"
        assert held.json()["detail"]["code"] == absent.json()["detail"]["code"], op
        assert nonce not in held.text, op


def test_a_service_worker_is_offered_no_source_its_token_cannot_write(
    control_plane_url, mint_test_token, worker_source_org
) -> None:
    """A service account's claim starts a turn only in a namespace where its token holds
    the writer role, the role the turn's commit is gated on. A source an administrator
    of another namespace assigned to the subject is not offered and takes no turn lease,
    and it hides no other: the claim offers the source the token can sync, and a later
    claim offers it again."""
    org = worker_source_org(unique_org("leak-claim"))
    tag = uuid.uuid4().hex[:6]
    service = f"sa:leak-sync-{tag}"
    # The namespace the token cannot write sorts first, so its source is due first.
    closed, written = f"a-ops-{tag}", f"b-docs-{tag}"
    host = mint_test_token(
        org=org, namespaces=[closed, written], roles=["admin"], subject=f"host-{tag}"
    )
    for namespace, name in ((closed, "manual"), (written, "guide")):
        made = _post(
            control_plane_url,
            host,
            "knowledge.source.worker_assign",
            {
                "org": org,
                "namespace": namespace,
                "name": name,
                "worker_subject": service,
                "reader": "pages",
                "ref": "docs-1",
                "generation": 1,
                "profile_digest": "ab" * 32,
                "selection": "selected",
                "items": [{"id": "page-1"}],
            },
        )
        assert made.status_code == 200, made.text[:300]
    worker = mint_test_token(org=org, namespaces=[written], roles=["writer"], subject=service)
    poll = {"org": org, "readers": ["pages"], "profile_digests": ["ab" * 32]}
    guide = {"org": org, "namespace": written, "name": "guide"}

    def offered(token: str) -> dict[str, Any]:
        r = _post(control_plane_url, token, "knowledge.source.worker.claim", poll)
        assert r.status_code == 200, r.text[:300]
        return dict(r.json())

    def ended(turn: dict[str, Any]) -> None:
        body = {**guide, "claim": turn["claim"], "seq": 1, "done": True, "listing": "complete"}
        done = _post(control_plane_url, worker, "knowledge.source.worker.commit", body)
        assert done.status_code == 200, done.text[:300]

    first = offered(worker)
    assert first["status"] == "claimed", first
    assert (first["source"]["namespace"], first["source"]["name"]) == (written, "guide")
    # While that turn runs the caller has nothing else to sync, and is told of no other.
    waits = offered(worker)
    assert (waits["status"], waits["attention"]) == ("none", [])
    ended(first)
    # A request makes `guide` due again: the later claim offers it, not the other source.
    asked = _post(control_plane_url, host, "knowledge.source.sync_now", guide)
    assert asked.status_code == 200, asked.text[:300]
    again = offered(worker)
    assert (again["status"], again["source"]["name"]) == ("claimed", "guide"), again
    ended(again)
    # The commit that would end a turn of the other source is the gate's refusal, and
    # the source ran no turn.
    manual = {"org": org, "namespace": closed, "name": "manual"}
    refused = _post(
        control_plane_url,
        worker,
        "knowledge.source.worker.commit",
        {**manual, "claim": first["claim"], "seq": 1, "done": True},
    )
    assert refused.status_code == 403, refused.text[:300]
    shown = _post(control_plane_url, host, "knowledge.source.inspect", manual)
    assert shown.status_code == 200, shown.text[:300]
    assert (shown.json()["sync"]["status"], shown.json()["sync"]["last_synced_at"]) == ("", "")
    # Positive control: the subject's token that writes both namespaces is offered the
    # other source at once, so the role alone withheld it and no claim took its lease.
    both = mint_test_token(org=org, namespaces=[closed, written], roles=["writer"], subject=service)
    control = offered(both)
    assert control["status"] == "claimed", control
    assert (control["source"]["namespace"], control["source"]["name"]) == (closed, "manual")


def test_a_draft_skill_is_read_only_by_the_writers_of_its_namespace(
    control_plane_url, mint_test_token
) -> None:
    """A skill draft seeded as a canary: its name, description, text, file and note
    each hold a nonce. A viewer of the namespace gets no draft from `skill.get` or
    `skill.list` and no count of one, addressed there or from another namespace; a
    principal outside the namespace is refused by the gate; no answer holds a nonce.
    `skill.delete` is refused to everyone below ADMIN on the namespace, with one answer
    for the name that exists and for a name that does not."""
    org, ns, other = unique_org("skill-leak"), f"skills-{uuid.uuid4().hex[:8]}", "elsewhere"
    nonce, name = _canary(), f"notes-{uuid.uuid4().hex[:8]}"
    at = {"org": org, "namespace": ns}
    writer = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject="sa:w")
    viewer = mint_test_token(org=org, namespaces=[ns], roles=["viewer"], subject="sa:v")
    # A viewer of this namespace and of another: from the other, its fan-out reads
    # this one, and WRITER is asked of the row's namespace.
    both = mint_test_token(org=org, namespaces=[other, ns], roles=["viewer"], subject="sa:r")
    outsider = mint_test_token(org=org, namespaces=[other], roles=["writer"], subject="sa:o")
    foreign = mint_test_token(
        org=unique_org("skill-leak-other"), namespaces=[ns], roles=["admin"], subject="sa:f"
    )
    files = [
        {
            "path": "SKILL.md",
            "text": f"---\nname: {name}\ndescription: Deploys {nonce}.\n---\n\nRun {nonce}.\n",
        },
        {"path": "reference.md", "text": f"# Reference\n\n{nonce}\n"},
    ]
    saved = _post(
        control_plane_url,
        writer,
        "skill.save",
        {**at, "files": files, "note": f"note {nonce}"},
    )
    assert saved.status_code == 200 and saved.json()["written"] is True, saved.text[:300]
    secrets = (nonce, name, saved.json()["content_sha256"])

    # Positive control: the namespace's writer lists and reads the canary.
    every = {**at, "kind": "team", "state": "all"}
    listed = _post(control_plane_url, writer, "skill.list", {**every, "query": nonce})
    assert listed.status_code == 200 and listed.json()["total"] == 1, listed.text[:300]
    read = _post(
        control_plane_url,
        writer,
        "skill.get",
        {**at, "name": name, "revision": 1, "include_files": True, "history": True},
    )
    assert read.json()["found"] is True and read.text.count(nonce) >= 4, read.text[:300]

    lists: list[dict[str, Any]] = [
        every,
        {**every, "query": nonce},
        {**every, "query": name},
        {**every, "open_draft_only": True},
        {**every, "count_only": True},
        {**every, "open_draft_only": True, "count_only": True},
        {**every, "namespace_scope": "this"},
        {**at, "kind": "team", "state": "unpublished"},
    ]
    gets: list[dict[str, Any]] = [
        {**at, "name": name},
        {**at, "name": name, "revision": 1, "include_files": True},
        {**at, "name": name, "history": True},
        {**at, "name": name, "path": "reference.md"},
    ]
    missing = _post(control_plane_url, viewer, "skill.get", {**at, "name": "no-such-skill"})
    assert missing.status_code == 200 and missing.json()["found"] is False
    for who, token in (("viewer", viewer), ("viewer of both", both)):
        for body in lists:
            r = _post(control_plane_url, token, "skill.list", body)
            assert r.status_code == 200, f"{who} {body}: {r.text[:200]}"
            assert (r.json()["skills"], r.json()["total"]) == ([], 0), f"{who} {body}"
            assert not any(s in r.text for s in secrets), f"{who} {body}"
        for body in gets:
            r = _post(control_plane_url, token, "skill.get", body)
            # The body of a skill that does not exist, field for field.
            assert r.status_code == 200 and r.json() == missing.json(), f"{who} {body}"
        refused = _post(control_plane_url, token, "skill.save", {**at, "files": files})
        assert refused.status_code == 403, f"{who}: {refused.status_code}"
    # Addressed to its other namespace, the fan-out reads the one it only views: no row.
    own = {"org": org, "namespace": other, "kind": "team", "state": "all"}
    for body in (own, {**own, "query": nonce}, {**own, "count_only": True}):
        r = _post(control_plane_url, both, "skill.list", body)
        assert r.status_code == 200 and r.json()["total"] == 0, r.text[:200]
        assert not any(s in r.text for s in secrets)
    for who, token in (("outsider", outsider), ("another org", foreign)):
        for op, body in [("skill.list", b) for b in lists] + [("skill.get", b) for b in gets]:
            r = _post(control_plane_url, token, op, body)
            assert r.status_code == 403, f"{who} {op}: {r.status_code} {r.text[:200]}"
            assert not any(s in r.text for s in (nonce, secrets[2])), f"{who} {op}"
    # A delete is an administrator's. A writer or a viewer of the namespace and a
    # principal outside it get the gate's refusal, the same for the skill that exists
    # and for one that does not, for a revision and for the whole skill.
    callers = (("writer", writer), ("viewer", viewer), ("outsider", outsider), ("foreign", foreign))
    for who, token in callers:
        for revision in (0, 1):
            held = _post(
                control_plane_url, token, "skill.delete", {**at, "name": name, "revision": revision}
            )
            absent = _post(
                control_plane_url,
                token,
                "skill.delete",
                {**at, "name": "no-such-skill", "revision": revision},
            )
            assert held.status_code == 403, f"{who}: {held.status_code} {held.text[:200]}"
            assert (absent.status_code, absent.json()) == (403, held.json()), who
            assert not any(s in held.text for s in secrets), who
    # The refused saves and deletes wrote nothing.
    after = _post(control_plane_url, writer, "skill.list", {**every, "count_only": True})
    assert after.json()["total"] == 1


def test_a_reader_is_served_only_what_was_published_of_a_skill(
    control_plane_url, mint_test_token
) -> None:
    """One skill with a revision in every state, each holding its own nonce: revision 1
    was published and is superseded, 2 is served, 3 was rejected, 4 was deleted, 5 is the
    open draft. A second skill was published and then archived. A viewer's `skill.list`
    row is the served revision's, with no draft and the publish time; a string that only
    an unserved revision holds counts nothing; the archived skill is not listed. A
    viewer's `skill.get` answers the served revision, the superseded one as unserved
    text, and for a draft, a rejected, a void and a never-saved number the body of a
    skill that does not exist. `skill.decide` is refused below ADMIN with one answer for
    a skill that exists and one that does not."""
    from server.auth.jwt import mint_token

    org, ns = unique_org("skill-published"), f"skills-{uuid.uuid4().hex[:8]}"
    name, gone = f"notes-{uuid.uuid4().hex[:8]}", f"retired-{uuid.uuid4().hex[:8]}"
    at = {"org": org, "namespace": ns}
    writer = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject="sa:w")
    viewer = mint_test_token(org=org, namespaces=[ns], roles=["viewer"], subject="sa:v")
    outsider = mint_test_token(org=org, namespaces=["elsewhere"], roles=["admin"], subject="sa:o")
    reviewer = mint_token(
        subject="reviewer@example.test",
        org=org,
        namespaces=[ns],
        roles=["admin"],
        ttl_seconds=600,
        is_service_account=False,
    )
    nonces = {state: _canary() for state in ("old", "live", "rejected", "void", "draft")}

    def ok(token: str, op: str, **body: Any) -> dict[str, Any]:
        r = _post(control_plane_url, token, op, {**at, **body})
        assert r.status_code == 200, f"{op}: {r.text[:300]}"
        return r.json()

    def save(skill: str, nonce: str, after: int) -> dict[str, Any]:
        text = f"---\nname: {skill}\ndescription: Deploys {nonce}.\n---\n\nRun {nonce}.\n"
        files = [{"path": "SKILL.md", "text": text}]
        saved = ok(writer, "skill.save", files=files, expected_revision=after)
        assert saved["written"] is True, saved
        return saved

    def decide(skill: str, decision: str, saved: dict[str, Any] | None = None) -> None:
        fields: dict[str, Any] = {"name": skill, "decision": decision}
        if decision == "publish" and saved:
            fields |= {"revision": saved["revision"], "approved_sha256": saved["content_sha256"]}
        if decision == "reject" and saved:
            fields |= {"revision": saved["revision"], "note": "Not this one."}
        ok(reviewer, "skill.decide", **fields)

    decide(name, "publish", save(name, nonces["old"], 0))
    live = save(name, nonces["live"], 1)
    decide(name, "publish", live)
    decide(name, "reject", save(name, nonces["rejected"], 2))
    assert save(name, nonces["void"], 3)["revision"] == 4
    assert ok(reviewer, "skill.delete", name=name, revision=4)["deleted_revisions"] == 1
    assert save(name, nonces["draft"], 3)["revision"] == 5
    decide(gone, "publish", save(gone, nonces["old"], 0))
    decide(gone, "archive")
    unserved = [nonces[state] for state in ("old", "rejected", "void", "draft")]

    # Positive control: the writer sees the open draft and the archived skill.
    every = {"kind": "team", "state": "all"}
    seen = ok(writer, "skill.list", **every)
    assert {row["name"]: row["latest_revision"] for row in seen["skills"]} == {name: 5, gone: 1}

    served = ok(viewer, "skill.get", name=name)
    assert (served["revision"], served["content_sha256"]) == (2, live["content_sha256"])
    assert nonces["live"] in served["content"] and served["open_draft"] is None
    [row] = ok(viewer, "skill.list", **every)["skills"]
    assert row == {
        "namespace": ns,
        "name": name,
        "kind": "team",
        "description": f"Deploys {nonces['live']}.",
        "state": "published",
        "published_revision": 2,
        "latest_revision": 2,
        "content_sha256": live["content_sha256"],
        "listed": True,
        "open_draft": None,
        "updated_at": served["published_at"],
    }
    assert ok(viewer, "skill.list", **every, query=nonces["live"])["total"] == 1
    for query in (*unserved, gone):
        found = _post(control_plane_url, viewer, "skill.list", {**at, **every, "query": query})
        assert (found.json()["skills"], found.json()["total"]) == ([], 0), query
    for state in ("archived", "unpublished"):
        assert ok(viewer, "skill.list", kind="team", state=state)["total"] == 0, state
    assert ok(viewer, "skill.list", **every, open_draft_only=True)["total"] == 0

    # The superseded revision is read as unserved text that names the served one.
    old = ok(viewer, "skill.get", name=name, revision=1)
    assert (old["found"], old["revision_state"], old["content"]) == (True, "superseded", "")
    assert nonces["old"] in old["unserved_content"] and "revision 2" in old["notice"]
    assert (old["approved_by"], old["published_at"], old["open_draft"]) == ("", None, None)
    missing = ok(viewer, "skill.get", name="no-such-skill")
    assert missing["found"] is False
    for body in (
        {"name": name, "revision": 3},
        {"name": name, "revision": 4},
        {"name": name, "revision": 5, "include_files": True},
        {"name": name, "revision": 99},
        {"name": name, "history": True},
        {"name": gone},
        {"name": gone, "revision": 1},
    ):
        assert ok(viewer, "skill.get", **body) == missing, body
    for answer in (served, old):
        assert not any(n in json.dumps(answer) for n in unserved if n != nonces["old"])

    # A decision is an administrator's: the gate's refusal, the same for a skill that
    # exists and one that does not.
    approve = {"decision": "publish", "revision": 5, "approved_sha256": live["content_sha256"]}
    for who, token in (("writer", writer), ("viewer", viewer), ("outsider", outsider)):
        held = _post(control_plane_url, token, "skill.decide", {**at, "name": name, **approve})
        absent = _post(
            control_plane_url, token, "skill.decide", {**at, "name": "no-such-skill", **approve}
        )
        assert held.status_code == 403, f"{who}: {held.status_code} {held.text[:200]}"
        assert (absent.status_code, absent.json()) == (403, held.json()), who
    for op, body in (("skill.get", {"name": name}), ("skill.list", every)):
        refused = _post(control_plane_url, outsider, op, {**at, **body})
        assert refused.status_code == 403, f"{op}: {refused.status_code}"
        assert not any(n in refused.text for n in nonces.values()), op
    assert ok(viewer, "skill.get", name=name)["revision"] == 2


def test_a_viewers_skill_usage_names_no_draft_and_no_unpublished_revision(
    control_plane_url, mint_test_token, ch_client
) -> None:
    """One skill serves revision 1 and holds a draft saved 15 days ago; a second holds a
    draft alone; a third was published and archived. A writer's `skill.usage` lists the
    three and `draft_waiting` on the first. A viewer's lists the first alone, with no
    code of its draft and no entry for the draft's hash, and for the draft-only and the
    archived name the answer of a name that does not exist. Who fetched is refused to
    the viewer and the writer, and the whole op to a principal outside the namespace."""
    from datetime import UTC, datetime, timedelta

    from server.auth.jwt import mint_token

    org, ns = unique_org("skill-usage"), f"skills-{uuid.uuid4().hex[:8]}"
    name, drafted, gone = (f"{label}-{uuid.uuid4().hex[:8]}" for label in ("notes", "wip", "old"))
    at = {"org": org, "namespace": ns}
    writer = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject="sa:w")
    viewer = mint_test_token(org=org, namespaces=[ns], roles=["viewer"], subject="sa:v")
    outsider = mint_test_token(org=org, namespaces=["elsewhere"], roles=["admin"], subject="sa:o")
    reviewer = mint_token(
        subject="reviewer@example.test",
        org=org,
        namespaces=[ns],
        roles=["admin"],
        ttl_seconds=600,
        is_service_account=False,
    )
    nonce = _canary()

    def ok(token: str, op: str, **body: Any) -> dict[str, Any]:
        r = _post(control_plane_url, token, op, {**at, **body})
        assert r.status_code == 200, f"{op}: {r.text[:300]}"
        return r.json()

    def save(skill: str, body: str, after: int = 0) -> dict[str, Any]:
        text = f"---\nname: {skill}\ndescription: Deploys.\n---\n\n{body}\n"
        files = [{"path": "SKILL.md", "text": text}]
        saved = ok(writer, "skill.save", files=files, expected_revision=after)
        assert saved["written"] is True, saved
        return saved

    def publish(skill: str, saved: dict[str, Any]) -> None:
        approved = {"revision": saved["revision"], "approved_sha256": saved["content_sha256"]}
        ok(reviewer, "skill.decide", name=skill, decision="publish", **approved)

    live = save(name, "Run the served text.")
    publish(name, live)
    draft = save(name, f"Run {nonce}.", 1)
    # A later draft saved 15 days ago: the one fact no op can write.
    aged = datetime.now(UTC) - timedelta(days=15)
    ch_client.insert(
        "loom.skills",
        [[org, ns, name, 9, "save", 3, "e" * 64, "Deploys.", "process:sa:w", "asserted", aged]],
        column_names=[
            "org",
            "namespace",
            "name",
            "seq",
            "act",
            "revision",
            "content_sha256",
            "description",
            "actor",
            "source_class",
            "at",
        ],
    )
    save(drafted, f"Draft {nonce}.")
    publish(gone, save(gone, "Retired text."))
    ok(reviewer, "skill.decide", name=gone, decision="archive")
    # The writer reads a draft: its hash was never published, so it is no fetch.
    assert ok(writer, "skill.get", name=name, revision=2)["revision_state"] == "draft"

    # Positive control: the writer is reported the three skills and the waiting draft.
    seen = {s["name"]: s for s in ok(writer, "skill.usage", days=90)["skills"]}
    assert sorted(seen) == sorted([name, drafted, gone])
    assert seen[name]["stale"] == ["draft_waiting"], seen[name]

    whole = ok(viewer, "skill.usage", days=90)
    [reported] = whole["skills"]
    assert (reported["name"], reported["published_revision"]) == (name, 1)
    assert reported["stale"] == [] and reported["subjects"] == []
    assert {f["content_sha256"] for f in reported["fetches"]} <= {live["content_sha256"]}
    secrets = (nonce, draft["content_sha256"], "e" * 64, drafted, gone, "draft")
    assert not any(s in json.dumps(whole["skills"]) for s in secrets)
    absent = ok(viewer, "skill.usage", name="no-such-skill")
    assert absent["skills"] == []
    for skill in (drafted, gone):
        assert ok(viewer, "skill.usage", name=skill) == absent, skill
    for who, token in (("viewer", viewer), ("writer", writer)):
        named = _post(control_plane_url, token, "skill.usage", {**at, "by_subject": True})
        assert named.status_code == 403, f"{who}: {named.status_code} {named.text[:200]}"
    for body in ({}, {"name": name}, {"by_subject": True}):
        refused = _post(control_plane_url, outsider, "skill.usage", {**at, **body})
        assert refused.status_code == 403, f"{body}: {refused.status_code}"
        assert not any(s in refused.text for s in (nonce, live["content_sha256"]))


def _cited_skill(base: str, mint_test_token: Any, label: str) -> dict[str, Any]:
    """An org with a skill's namespace and a namespace that holds a canary memory and
    a run. The author writes both namespaces; revision 1 of the skill is published by a
    person who administers the skill's namespace alone. The org, the two namespaces,
    the skill's name, the ids of the memory and the run, the nonce, and the tokens."""
    org, tag = unique_org(label), uuid.uuid4().hex[:8]
    home, cited, name, nonce = f"skills-{tag}", f"journal-{tag}", f"notes-{tag}", _canary()
    author = mint_test_token(org=org, namespaces=[home, cited], roles=["writer"], subject="sa:w")
    reviewer = mint_test_token(
        org=org,
        namespaces=[home],
        roles=["admin"],
        subject="reviewer@example.test",
        is_service_account=False,
    )

    def ok(token: str, op: str, namespace: str, **body: Any) -> dict[str, Any]:
        r = _post(base, token, op, {"org": org, "namespace": namespace, **body})
        assert r.status_code == 200, f"{op}: {r.text[:300]}"
        return r.json()

    memory = {"agent": "a", "memory_key": "k", "memory_type": "semantic", "value": f"gate {nonce}"}
    memory_id = ok(author, "memory.set", cited, **memory)["memory_id"]
    run_id = ok(author, "run.begin", cited, agent="a", goal=f"answer {nonce}")["run_id"]
    text = f"---\nname: {name}\ndescription: Deploys.\n---\n\nRoll back with the last tag.\n"
    live = ok(author, "skill.save", home, files=[{"path": "SKILL.md", "text": text}])
    assert live["written"] is True, live
    approved = {"revision": live["revision"], "approved_sha256": live["content_sha256"]}
    ok(reviewer, "skill.decide", home, name=name, decision="publish", **approved)
    return {
        "org": org,
        "home": home,
        "cited": cited,
        "name": name,
        "memory_id": memory_id,
        "run_id": str(run_id),
        "nonce": nonce,
        "author": author,
        "reviewer": reviewer,
        "ok": ok,
        "text": text,
    }


def test_skill_get_withholds_evidence_of_a_namespace_the_caller_cannot_read(
    control_plane_url, mint_test_token
) -> None:
    """A draft cites a memory and a run of a second namespace. Its author, who reads
    both namespaces, is answered both entries. A writer and an administrator of the
    skill's namespace alone are answered the count and that entries were withheld, and
    no id, namespace or position of one. A principal outside the namespace and one of
    another org are answered nothing of the skill."""
    s = _cited_skill(control_plane_url, mint_test_token, "skill-evidence-leak")
    org, home, cited, name, ok = s["org"], s["home"], s["cited"], s["name"], s["ok"]
    entries = [
        {"kind": "memory", "namespace": cited, "id": s["memory_id"]},
        {"kind": "run", "namespace": cited, "id": s["run_id"]},
    ]
    draft = ok(
        s["author"],
        "skill.save",
        home,
        files=[{"path": "SKILL.md", "text": s["text"] + "A second cut.\n"}],
        expected_revision=1,
        evidence=entries,
    )
    assert draft["written"] is True, draft
    asked = {"name": name, "revision": 2, "include_evidence": True}
    secrets = (cited, s["memory_id"], s["run_id"], s["nonce"])

    # Positive control: the author is answered both entries, each available.
    seen = ok(s["author"], "skill.get", home, **asked)
    assert seen["evidence"] == [
        {"position": position, **entry, "available": True}
        for position, entry in enumerate(entries, 1)
    ]
    assert (seen["evidence_count"], seen["evidence_withheld"]) == (2, False)

    here = mint_test_token(org=org, namespaces=[home], roles=["writer"], subject="sa:h")
    for who, token in (("writer", here), ("admin", s["reviewer"])):
        got = ok(token, "skill.get", home, **asked)
        assert got["found"] is True, who
        assert (got["evidence_count"], got["evidence"], got["evidence_withheld"]) == (
            2,
            [],
            True,
        ), who
        assert not any(secret in json.dumps(got) for secret in secrets), who

    # A reader below writer is answered no draft, with the flag as without it.
    viewer = mint_test_token(org=org, namespaces=[home, cited], roles=["viewer"], subject="sa:v")
    hidden = ok(viewer, "skill.get", home, **asked)
    assert hidden == ok(viewer, "skill.get", home, name="no-such-skill", include_evidence=True)
    assert hidden["found"] is False and hidden["evidence_count"] == 0

    outsider = mint_test_token(org=org, namespaces=[cited], roles=["admin"], subject="sa:o")
    foreign = mint_test_token(
        org=unique_org("skill-evidence-other"), namespaces=[home, cited], roles=["admin"]
    )
    for who, token in (("outsider", outsider), ("foreign", foreign)):
        r = _post(control_plane_url, token, "skill.get", {"org": org, "namespace": home, **asked})
        assert r.status_code in (200, 403, 404), f"{who}: {r.status_code} {r.text[:200]}"
        assert not any(secret in r.text for secret in (s["memory_id"], s["run_id"], s["nonce"]))
        assert r.status_code != 200 or r.json()["found"] is False, who


def test_skill_usage_tells_a_viewer_nothing_of_a_blocked_draft(
    control_plane_url, mint_test_token
) -> None:
    """A draft cites a memory that is then deleted. A writer of the skill's namespace
    is told the draft is blocked. A viewer of both namespaces, who could read the
    memory itself, is answered the published revision alone: no code, no sentence of
    the draft and no id."""
    s = _cited_skill(control_plane_url, mint_test_token, "skill-blocked-leak")
    org, home, cited, name, ok = s["org"], s["home"], s["cited"], s["name"], s["ok"]
    draft = ok(
        s["author"],
        "skill.save",
        home,
        files=[{"path": "SKILL.md", "text": s["text"] + "A second cut.\n"}],
        expected_revision=1,
        evidence=[{"kind": "memory", "namespace": cited, "id": s["memory_id"]}],
    )
    assert draft["written"] is True, draft
    ok(s["author"], "memory.delete", cited, agent="a", memory_key="k")

    def blocked() -> bool:
        # The report's reads are not sequential: a replica may answer a moment behind.
        [skill] = ok(s["author"], "skill.usage", home)["skills"]
        return skill["stale"] == ["draft_evidence_gone"]

    # Positive control: the writer's report names the blocked draft.
    wait_until(blocked, description="the writer's report to name the blocked draft")

    viewer = mint_test_token(org=org, namespaces=[home, cited], roles=["viewer"], subject="sa:v")
    report = ok(viewer, "skill.usage", home)
    [seen] = report["skills"]
    assert (seen["name"], seen["published_revision"], seen["stale"]) == (name, 1, [])
    secrets = ("evidence", "draft", s["memory_id"], draft["content_sha256"], s["nonce"])
    assert not any(secret in json.dumps(report["skills"]) for secret in secrets)
    assert "evidence" not in report["statement"]


# ---------------------------------------------------------------- reads of another time
#
# memory.get, memory.get_by_id and memory.bulk_get with a time field answer from the
# version history. The history holds every version of every tenant, so each case
# compares the answer with that of a key or id that never existed: verdict, coverage
# and all.


def _published_skill(base: str, org: str, namespace: str, name: str, body: str) -> dict[str, Any]:
    """A skill of `namespace` saved by a service account and published by a person; the
    save's answer."""
    from server.auth.jwt import mint_token

    at = {"org": org, "namespace": namespace}
    writer = mint_token(subject="sa:w", org=org, namespaces=[namespace], roles=["writer"])
    reviewer = mint_token(
        subject="reviewer@example.test",
        org=org,
        namespaces=[namespace],
        roles=["admin"],
        is_service_account=False,
    )
    text = f"---\nname: {name}\ndescription: How a release is cut.\n---\n\n{body}\n"
    saved = _post(base, writer, "skill.save", {**at, "files": [{"path": "SKILL.md", "text": text}]})
    assert saved.status_code == 200 and saved.json()["written"] is True, saved.text[:300]
    approved = {"revision": 1, "approved_sha256": saved.json()["content_sha256"]}
    decided = _post(
        base, reviewer, "skill.decide", {**at, "name": name, "decision": "publish", **approved}
    )
    assert decided.status_code == 200, decided.text[:300]
    answer: dict[str, Any] = saved.json()
    return answer


def test_a_fork_of_an_unreadable_original_answers_one_missing_body(
    control_plane_url, mint_test_token, ch_client
) -> None:
    """`skill.fork` of an original the caller cannot fork, five ways: a published skill
    in a namespace the caller holds no role on, a name that does not exist, a skill with
    a draft and no published revision, a published skill that was archived, and a
    namespace of another kind. Each answers the same 404 body, byte for byte once the
    namespace and name the request sent are put in place of the first case's, holds no
    nonce of the original, and writes nothing. Positive control: a reader of the
    original forks it."""
    org = unique_org("skill-fork-leak")
    closed, opened, target = (f"{label}-{uuid.uuid4().hex[:8]}" for label in ("shut", "open", "to"))
    collection = f"col-{uuid.uuid4().hex[:8]}"
    nonce = _canary()
    names = {
        label: f"{label}-{uuid.uuid4().hex[:8]}"
        for label in ("unread", "absent", "draft", "archived", "kind")
    }
    # The forker writes the target and reads `opened` and the collection, never `closed`.
    forker = mint_test_token(
        org=org, namespaces=[target, opened, collection], roles=["writer"], subject="sa:forker"
    )
    owner = mint_test_token(
        org=org, namespaces=["*"], roles=["writer", "admin", "org_admin"], subject="sa:owner"
    )
    hashes = [
        _published_skill(control_plane_url, org, closed, names["unread"], f"Run {nonce}.")[
            "content_sha256"
        ]
    ]
    draft_md = f"---\nname: {names['draft']}\ndescription: {nonce}.\n---\n\nRun {nonce}.\n"
    drafted = _post(
        control_plane_url,
        owner,
        "skill.save",
        {"org": org, "namespace": opened, "files": [{"path": "SKILL.md", "text": draft_md}]},
    )
    assert drafted.status_code == 200 and drafted.json()["written"] is True, drafted.text[:300]
    hashes.append(drafted.json()["content_sha256"])
    hashes.append(
        _published_skill(control_plane_url, org, opened, names["archived"], f"Run {nonce}.")[
            "content_sha256"
        ]
    )
    archived = _post(
        control_plane_url,
        mint_test_token(
            org=org,
            namespaces=[opened],
            roles=["admin"],
            subject="reviewer@example.test",
            is_service_account=False,
        ),
        "skill.decide",
        {"org": org, "namespace": opened, "name": names["archived"], "decision": "archive"},
    )
    assert archived.status_code == 200, archived.text[:300]
    created = _post(
        control_plane_url, owner, "collection.create", {"org": org, "namespace": collection}
    )
    assert created.status_code == 200, created.text[:300]

    def fork(token: str, from_namespace: str, name: str) -> httpx.Response:
        body = {"org": org, "namespace": target, "from_namespace": from_namespace, "name": name}
        return _post(control_plane_url, token, "skill.fork", body)

    cases = {
        "unread": (closed, names["unread"]),
        "absent": (opened, names["absent"]),
        "draft": (opened, names["draft"]),
        "archived": (opened, names["archived"]),
        "kind": (collection, names["kind"]),
    }
    first_ns, first_name = cases["unread"]
    bodies = {}
    for label, (from_namespace, name) in cases.items():
        r = fork(forker, from_namespace, name)
        assert r.status_code == 404, f"{label}: {r.status_code} {r.text[:300]}"
        assert r.json()["detail"]["code"] == "RESOURCE_NOT_FOUND", label
        assert nonce not in r.text and not any(sha in r.text for sha in hashes), label
        bodies[label] = r.text.replace(from_namespace, first_ns).replace(name, first_name)
    assert set(bodies.values()) == {bodies["unread"]}, bodies

    # Positive control: the same token forks a published skill of a namespace it reads,
    # and that row is the only one the target holds.
    readable = f"notes-{uuid.uuid4().hex[:8]}"
    _published_skill(control_plane_url, org, opened, readable, "Tag it.")
    forked = fork(forker, opened, readable)
    assert forked.status_code == 200 and forked.json()["written"] is True, forked.text[:300]
    held = ch_client.query(
        "SELECT name FROM loom.skills WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": org, "ns": target},
    )
    assert [row[0] for row in held.result_rows] == [readable]


def test_a_forks_original_is_named_only_to_its_readers(
    control_plane_url, mint_test_token, ch_client
) -> None:
    """A published fork whose original lives in a namespace named by a nonce. A reader
    of both namespaces is answered the original by `skill.get`; a viewer and an
    administrator of the target alone are told the skill is a fork and no namespace,
    revision or hash of the original; and the audit row of the fork, which the target's
    administrators read, names the target and never the original's namespace."""
    from server.auth.jwt import mint_token

    org = unique_org("skill-fork-lineage")
    original, target = f"orig-{_canary()}".lower(), f"to-{uuid.uuid4().hex[:8]}"
    name = f"notes-{uuid.uuid4().hex[:8]}"
    _published_skill(control_plane_url, org, original, name, "Tag it.")
    at = {"org": org, "namespace": target}
    forker = mint_test_token(
        org=org, namespaces=[target, original], roles=["writer"], subject="sa:forker"
    )
    admin = mint_token(
        subject="reviewer@example.test",
        org=org,
        namespaces=[target],
        roles=["admin"],
        is_service_account=False,
    )
    viewer = mint_test_token(org=org, namespaces=[target], roles=["viewer"], subject="sa:v")
    forked = _post(
        control_plane_url, forker, "skill.fork", {**at, "from_namespace": original, "name": name}
    )
    assert forked.status_code == 200 and forked.json()["written"] is True, forked.text[:300]
    lineage = forked.json()["forked_from"]
    assert (lineage["namespace"], lineage["name"], lineage["revision"]) == (original, name, 1)
    approved = {"revision": 1, "approved_sha256": forked.json()["content_sha256"]}
    decided = _post(
        control_plane_url,
        admin,
        "skill.decide",
        {**at, "name": name, "decision": "publish", **approved},
    )
    assert decided.status_code == 200, decided.text[:300]

    # Positive control: a reader of both namespaces is answered the original.
    both = _post(control_plane_url, forker, "skill.get", {**at, "name": name, "history": True})
    assert (both.json()["forked"], both.json()["forked_from"]) == (True, lineage), both.text[:300]
    reads: list[dict[str, Any]] = [
        {**at, "name": name},
        {**at, "name": name, "revision": 1, "include_files": True},
        {**at, "kind": "team", "state": "all"},
    ]
    for who, token in (("viewer", viewer), ("admin", admin)):
        for body in reads:
            op = "skill.get" if "name" in body else "skill.list"
            r = _post(control_plane_url, token, op, body)
            assert r.status_code == 200 and original not in r.text, f"{who} {op}: {r.text[:300]}"
        got = _post(control_plane_url, token, "skill.get", {**at, "name": name}).json()
        assert (got["found"], got["forked"], got["forked_from"]) == (True, True, None), who
    history = _post(control_plane_url, admin, "skill.get", {**at, "name": name, "history": True})
    assert history.status_code == 200 and original not in history.text, history.text[:300]

    def audit_rows() -> list[dict[str, Any]]:
        found = ch_client.query(
            "SELECT namespace, subject FROM loom.audit_log WHERE org = {org:String} "
            "AND event_type = 'skill.fork'",
            parameters={"org": org},
        )
        return [{"namespace": ns, **json.loads(subject)} for ns, subject in found.result_rows]

    [recorded] = wait_until(audit_rows, description="the fork's audit row")
    assert recorded == {
        "namespace": target,
        "org": org,
        "name": name,
        "revision": 1,
        "content_sha256": forked.json()["content_sha256"],
        "written": True,
        "conflict": False,
        "forked": True,
    }
    listed = _post(control_plane_url, admin, "audit.list", {**at, "limit": 100})
    assert listed.status_code == 200 and "skill.fork" in listed.text, listed.text[:300]
    assert original not in listed.text


def test_a_forks_report_names_no_original_to_a_caller_without_a_role_on_it(
    control_plane_url, mint_test_token
) -> None:
    """A published fork whose original, in a namespace named by a nonce, published a
    second revision; that namespace holds a second skill. `skill.usage` of the fork's
    namespace answers a reader of both namespaces `fork_original_changed`. A viewer and
    an administrator of the fork's namespace alone are answered neither fork code, no
    name of the original's namespace and no name of its second skill, whether they ask
    for the namespace or for the fork by name: only a count of the fork not compared."""
    from server.auth.jwt import mint_token

    org = unique_org("skill-fork-usage")
    original, target = f"orig-{_canary()}".lower(), f"to-{uuid.uuid4().hex[:8]}"
    name, second = f"notes-{uuid.uuid4().hex[:8]}", f"second-{_canary()}".lower()
    _published_skill(control_plane_url, org, original, name, "Tag it.")
    _published_skill(control_plane_url, org, original, second, "Ship it.")
    at = {"org": org, "namespace": target}
    forker = mint_test_token(
        org=org, namespaces=[target, original], roles=["writer"], subject="sa:forker"
    )
    people = {"subject": "reviewer@example.test", "org": org, "is_service_account": False}
    admin = mint_token(**people, namespaces=[target], roles=["admin"])
    viewer = mint_test_token(org=org, namespaces=[target], roles=["viewer"], subject="sa:v")
    forked = _post(
        control_plane_url, forker, "skill.fork", {**at, "from_namespace": original, "name": name}
    )
    assert forked.status_code == 200 and forked.json()["written"] is True, forked.text[:300]
    approved = {"revision": 1, "approved_sha256": forked.json()["content_sha256"]}
    decided = _post(
        control_plane_url,
        admin,
        "skill.decide",
        {**at, "name": name, "decision": "publish", **approved},
    )
    assert decided.status_code == 200, decided.text[:300]
    # The original publishes revision 2.
    there = {"org": org, "namespace": original}
    text = f"---\nname: {name}\ndescription: How a release is cut.\n---\n\nTag it twice.\n"
    saved = _post(
        control_plane_url,
        mint_token(subject="sa:w", org=org, namespaces=[original], roles=["writer"]),
        "skill.save",
        {**there, "files": [{"path": "SKILL.md", "text": text}], "expected_revision": 1},
    )
    assert saved.status_code == 200 and saved.json()["written"] is True, saved.text[:300]
    approved = {"revision": 2, "approved_sha256": saved.json()["content_sha256"]}
    decided = _post(
        control_plane_url,
        mint_token(**people, namespaces=[original], roles=["admin"]),
        "skill.decide",
        {**there, "name": name, "decision": "publish", **approved},
    )
    assert decided.status_code == 200, decided.text[:300]

    # Positive control: a reader of both namespaces is told the original moved on.
    both = _post(control_plane_url, forker, "skill.usage", at)
    assert both.status_code == 200, both.text[:300]
    assert [s["stale"] for s in both.json()["skills"]] == [["fork_original_changed"]], both.text
    assert "Forks" not in both.json()["statement"]
    for who, token in (("viewer", viewer), ("admin", admin)):
        for body in (at, {**at, "name": name}):
            r = _post(control_plane_url, token, "skill.usage", body)
            assert r.status_code == 200, f"{who}: {r.text[:300]}"
            assert "fork_original" not in r.text and "now serves another" not in r.text, who
            assert original not in r.text and second not in r.text, f"{who}: {r.text[:300]}"
            assert [s["name"] for s in r.json()["skills"]] == [name], who
            assert r.json()["statement"].endswith(
                "Forks whose original is in a namespace this token cannot read are not "
                "compared with it: 1."
            ), who


def _past_time_calls(seed: _Seed, asked: str) -> list[tuple[str, dict[str, Any]]]:
    key = {"org": seed.org, "namespace": seed.ns_a, "agent": "a"}
    return [
        ("memory.get", {**key, "memory_key": seed.keys[0], "known_as_of": asked}),
        ("memory.get", {**key, "memory_key": seed.keys[0], "as_of": asked}),
        ("memory.bulk_get", {**key, "memory_keys": seed.keys[:2], "known_as_of": asked}),
        ("memory.get_by_id", {"org": seed.org, "memory_id": seed.memory_ids[0], "as_of": asked}),
        (
            "memory.get_by_id",
            {"org": seed.org, "memory_id": seed.memory_ids[0], "known_as_of": asked},
        ),
    ]


def _answer(response: httpx.Response) -> dict[str, Any]:
    """A read's body without the record time the server chose for a request that
    named none: it is the request's own clock, different on every call."""
    body = dict(response.json())
    coverage = body.get("coverage")
    if coverage and coverage["record_defaulted"]:
        body["coverage"] = {k: v for k, v in coverage.items() if k != "known_as_of"}
    return body


def test_past_time_get_other_namespace(control_plane_url, seed, tokens) -> None:
    """Tenant A reads its canary at another time; a caller of another namespace or
    another org gets none of it from any of the three reads."""
    asked = datetime.now(UTC).isoformat()
    for op, body in _past_time_calls(seed, asked):
        own = _post(control_plane_url, tokens["a_writer"], op, body)
        assert own.status_code == 200, own.text
        assert seed.leaked(own.text), f"tenant A cannot read its own canary through {op}"
        for who in ("b_writer", "b_viewer", "b_admin", "other_org"):
            r = _post(control_plane_url, tokens[who], op, body)
            assert r.status_code in _OK_STATUSES, (who, op, r.status_code, r.text)
            assert not seed.leaked(r.text), (who, op, r.text)


def test_past_time_get_by_id_foreign(control_plane_url, seed, tokens) -> None:
    """An id of another namespace, at another time, answers as an id that never
    existed: the same body, coverage included, so the answer confirms nothing."""
    asked = datetime.now(UTC).isoformat()
    for field in ("known_as_of", "as_of"):
        for who in ("b_writer", "b_viewer", "other_org"):
            org = f"{seed.org}-other" if who == "other_org" else seed.org
            foreign = _post(
                control_plane_url,
                tokens[who],
                "memory.get_by_id",
                {"org": org, "memory_id": seed.memory_ids[0], field: asked},
            )
            absent = _post(
                control_plane_url,
                tokens[who],
                "memory.get_by_id",
                {"org": org, "memory_id": str(uuid.uuid4()), field: asked},
            )
            assert foreign.status_code == absent.status_code == 200, (who, foreign.text)
            assert _answer(foreign) == _answer(absent), (who, field)
            assert foreign.json()["found"] is False and not seed.leaked(foreign.text)


def _past_row(org: str, namespace: str, key: str, text: str, user: str, session: str) -> dict:
    at = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=3)
    since_epoch = at - datetime(1970, 1, 1, tzinfo=UTC)
    return {
        "org": org,
        "namespace": namespace,
        "agent": "a",
        "user_id": user,
        "session_id": session,
        "memory_key": key,
        "memory_id": str(uuid.uuid4()),
        "memory_type": "semantic",
        "value": text,
        "version": (since_epoch.days * 86_400 + since_epoch.seconds) * 1_000_000_000,
        "created_at": at,
        "updated_at": at,
        "actor": "human:owner",
        "source_class": "asserted",
    }


def _held_then(
    base: str,
    ch_client,
    row: dict[str, Any],
    granted: typing.Callable[[str], typing.ContextManager[None]] | None = None,
) -> str:
    """Hold `row` where a read of another time looks for it, and return a record time
    after it. With ClickHouse alone the row goes straight into `loom.memory`, stamped
    hours ago, and the time is an hour ago. Under the Postgres authority a key's
    history is served only while the authority holds its head, and a row inserted
    straight into ClickHouse has none: there a service account sets the value, and the
    time is the moment after the write answered. `granted(subject)` holds the grant that account
    needs for the length of the write, where the namespace's role is not enough."""
    from server.auth.jwt import mint_token

    with httpx.Client(base_url=base, timeout=30.0) as c:
        authority = c.get("/v1/health").json()["storage_authority"]
    if authority != "postgres":
        ch_client.insert("loom.memory", [list(row.values())], column_names=list(row))
        return (datetime.now(UTC) - timedelta(hours=1)).isoformat()
    subject = f"sa:past-writer-{uuid.uuid4().hex[:6]}"
    writer = mint_token(
        subject=subject,
        org=row["org"],
        namespaces=[row["namespace"]],
        roles=["writer"],
        ttl_seconds=900,
        is_service_account=True,
    )
    fields = ("org", "namespace", "agent", "user_id", "session_id", "memory_key", "memory_type")
    body = {name: row[name] for name in fields} | {"value": row["value"]}
    with granted(subject) if granted else contextlib.nullcontext():
        written = _post(base, writer, "memory.set", body)
    assert written.status_code == 200, written.text
    return datetime.now(UTC).isoformat()


@pytest.mark.parametrize("scope", ["own_user", "own_session"])
def test_past_time_get_other_user_and_session(control_plane_url, ch_client, scope: str) -> None:
    """A token narrowed to one user's rows, or to one session's, reads nothing of
    another's at another time: the answer is that of a key that never existed."""
    from server.auth.jwt import mint_token

    org, ns = unique_org("leak-past"), "past"
    nonce = _canary()
    row = _past_row(org, ns, "note", f"{nonce} private note", "u-1", "s-1")
    asked = _held_then(control_plane_url, ch_client, row)

    def token(user: str) -> str:
        return mint_token(
            subject=f"sa:past-{uuid.uuid4().hex[:6]}",
            org=org,
            namespaces=[ns],
            roles=["writer"],
            ttl_seconds=900,
            is_service_account=True,
            read_scope=scope,
            read_user_id=user,
        )

    def read(user: str, session: str, key: str, **extra: Any) -> httpx.Response:
        body = {"org": org, "namespace": ns, "agent": "a", "user_id": user, "session_id": session}
        if "memory_keys" in extra:
            return _post(control_plane_url, token(user), "memory.bulk_get", {**body, **extra})
        return _post(
            control_plane_url, token(user), "memory.get", {**body, "memory_key": key, **extra}
        )

    own = read("u-1", "s-1", "note", known_as_of=asked)
    assert own.status_code == 200 and nonce in own.text, own.text
    other = ("u-2", "s-1") if scope == "own_user" else ("u-1", "s-2")
    for field in ("known_as_of", "as_of"):
        theirs = read(*other, "note", **{field: asked})
        absent = read(*other, "never-written", **{field: asked})
        assert theirs.status_code == absent.status_code == 200, theirs.text
        assert nonce not in theirs.text
        assert _answer(theirs) == _answer(absent), (scope, field)
    bulk = read(*other, "", memory_keys=["note"], known_as_of=asked)
    assert bulk.status_code == 200 and nonce not in bulk.text, bulk.text
    assert bulk.json()["missing"] == ["note"]
    if scope != "own_user":
        return

    # A read by id names no user or session: the token's scope alone decides.
    def by_id(user: str, memory_id: str, field: str) -> httpx.Response:
        body = {"org": org, "memory_id": memory_id, field: asked}
        return _post(control_plane_url, token(user), "memory.get_by_id", body)

    held = own.json()["memory_id"]
    mine = by_id("u-1", held, "known_as_of")
    assert mine.status_code == 200 and nonce in mine.text, mine.text
    for field in ("known_as_of", "as_of"):
        theirs = by_id("u-2", held, field)
        absent = by_id("u-2", str(uuid.uuid4()), field)
        assert theirs.status_code == absent.status_code == 200, theirs.text
        assert nonce not in theirs.text
        assert _answer(theirs) == _answer(absent), field


def _lists_as_today(
    listed: typing.Callable[[dict[str, str]], httpx.Response],
    asked: str,
    leaked: typing.Callable[[str], bool],
) -> None:
    """`listed(time fields)` answers a caller at another time as it answers that caller
    with no time field: the same status and refusal, and for a caller who is answered
    the same rows, counts and bounds, with no cursor to follow."""
    today = listed({})
    for field in ("known_as_of", "as_of"):
        then = listed({field: asked})
        assert then.status_code == today.status_code, (field, then.text, today.text)
        assert not leaked(then.text), (field, then.text)
        if then.status_code != 200:
            assert then.json()["detail"]["code"] == today.json()["detail"]["code"], (
                field,
                then.text,
                today.text,
            )
            continue
        was, now = then.json(), today.json()
        assert was["entries"] == now["entries"], (field, then.text, today.text)
        for count in ("total", "today", "hidden", "truncated"):
            assert was[count] == now[count], (field, count, then.text, today.text)
        assert was["next_cursor"] is None, (field, then.text)


def test_past_time_list_other_namespace(control_plane_url, seed, tokens) -> None:
    """Tenant A lists its canary at another time; a caller of another namespace or
    another org lists none of it, and is answered as its list with no time field is."""
    asked = datetime.now(UTC).isoformat()
    body = {
        "org": seed.org,
        "namespace": seed.ns_a,
        "agent": "*",
        "user_id": "*",
        "session_id": "*",
    }
    for field in ("known_as_of", "as_of"):
        own = _post(control_plane_url, tokens["a_writer"], "memory.list", {**body, field: asked})
        assert own.status_code == 200, own.text
        assert seed.leaked(own.text), f"tenant A cannot list its own canary with {field}"
    for who in ("b_writer", "b_viewer", "b_admin", "other_org"):
        token = tokens[who]
        _lists_as_today(
            lambda time, token=token: _post(
                control_plane_url, token, "memory.list", {**body, **time}
            ),
            asked,
            seed.leaked,
        )


@pytest.mark.parametrize("scope", ["own_user", "own_session"])
def test_past_time_list_other_user_and_session(control_plane_url, ch_client, scope: str) -> None:
    """A token narrowed to one user's rows, or to one session's, lists nothing of
    another's at another time, whether it names its own identity or every one."""
    from server.auth.jwt import mint_token

    org, ns = unique_org("leak-past-list"), "past"
    nonce = _canary()
    row = _past_row(org, ns, "note", f"{nonce} private note", "u-1", "s-1")
    asked = _held_then(control_plane_url, ch_client, row)

    def listed(user: str, named: tuple[str, str], **extra: Any) -> httpx.Response:
        """A list by a token of `user` that names the user and session `named`."""
        token = mint_token(
            subject=f"sa:past-{uuid.uuid4().hex[:6]}",
            org=org,
            namespaces=[ns],
            roles=["writer"],
            ttl_seconds=900,
            is_service_account=True,
            read_scope=scope,
            read_user_id=user,
        )
        body = {"org": org, "namespace": ns, "agent": "a", **extra}
        body |= {"user_id": named[0], "session_id": named[1]}
        return _post(control_plane_url, token, "memory.list", body)

    own = listed("u-1", ("u-1", "s-1"), known_as_of=asked)
    assert own.status_code == 200 and nonce in own.text, own.text
    other = ("u-2", "s-1") if scope == "own_user" else ("u-1", "s-2")
    for named in (other, ("*", "*"), ("u-1", "s-1")):
        if scope == "own_session" and named == ("u-1", "s-1"):
            continue  # the session a request names is the one the token reads
        _lists_as_today(
            lambda time, named=named: listed(other[0], named, **time),
            asked,
            lambda text: nonce in text,
        )


def _shared_memory_canary(shared: _Shared, ch_client, user: str) -> tuple[str, str, str]:
    """A memory of `user` in the shared collection, written before the time asked: its
    key, its nonce and a record time after the write. An end user's token reads its
    own user's rows, so only the grant stands between `user` and this one."""
    key, nonce = f"past-{uuid.uuid4().hex[:8]}", _canary()
    row = _past_row(shared.org, shared.parent, key, f"{nonce} renewal date", user, "-")

    @contextlib.contextmanager
    def granted(subject: str) -> typing.Iterator[None]:
        # A collection is written by a grant on it, whatever role the token names.
        grant = {"namespace": shared.parent, "subject": subject}
        shared.ok("owner", "grants.create", {**grant, "role": "writer"})
        try:
            yield
        finally:
            shared.ok("owner", "grants.revoke", grant)

    return key, nonce, _held_then(shared.base, ch_client, row, granted)


def _same_as_a_key_never_written(
    read: typing.Callable[[str, str], httpx.Response], key: str, nonce: str
) -> None:
    """`read(key, field)` answers a key that holds the canary as it answers one
    that was never written: the same status and body, coverage included."""
    for field in ("known_as_of", "as_of"):
        theirs, absent = read(key, field), read(f"never-{uuid.uuid4().hex[:8]}", field)
        assert theirs.status_code == absent.status_code, (field, theirs.text, absent.text)
        assert theirs.status_code in {200, 401, 403, 404}, (field, theirs.text)
        assert nonce not in theirs.text, (field, theirs.text)
        assert _answer(theirs) == _answer(absent), (field, theirs.text, absent.text)


def test_past_time_get_revoked_grant(control_plane_url, shared, ch_client) -> None:
    """A user whose grant on a collection was revoked reads nothing of it at another
    time: the answer is that of a key that never existed."""

    def read(user: str, memory_key: str, field: str, asked: str) -> httpx.Response:
        body = {"org": shared.org, "namespace": shared.parent, "agent": "a"}
        body |= {"memory_key": memory_key, field: asked}
        return _post_as(control_plane_url, shared.org, user, "memory.get", body)

    key, nonce, asked = _shared_memory_canary(shared, ch_client, "direct")
    granted = read("direct", key, "known_as_of", asked)
    assert granted.status_code == 200 and nonce in granted.text, granted.text
    key, nonce, asked = _shared_memory_canary(shared, ch_client, "revoked")
    _same_as_a_key_never_written(lambda k, field: read("revoked", k, field, asked), key, nonce)


def _shared_list_body(shared: _Shared) -> dict[str, str]:
    """A list of the shared collection's keys under the user the caller's token names:
    an end user's token is pinned to its user, so the request names no other."""
    return {"org": shared.org, "namespace": shared.parent, "agent": "a"}


def test_past_time_list_revoked_grant(control_plane_url, shared, ch_client) -> None:
    """A user whose grant on a collection was revoked lists nothing of it at another
    time: the answer is the one the user's list with no time field gets."""

    def listed(user: str, time: dict[str, str]) -> httpx.Response:
        body = _shared_list_body(shared) | time
        return _post_as(control_plane_url, shared.org, user, "memory.list", body)

    _key, nonce, asked = _shared_memory_canary(shared, ch_client, "direct")
    granted = listed("direct", {"known_as_of": asked})
    assert granted.status_code == 200 and nonce in granted.text, granted.text
    _key, nonce, asked = _shared_memory_canary(shared, ch_client, "revoked")
    _lists_as_today(lambda time: listed("revoked", time), asked, lambda text: nonce in text)


def test_past_time_list_revoked_token(
    control_plane_url, shared, ch_client, mint_test_token
) -> None:
    """A token revoked after it listed a key at another time lists nothing with the
    same request: the answer is the one its list with no time field gets."""
    from tests import end_user_issuer

    user = f"past{uuid.uuid4().hex[:8]}"
    _key, nonce, asked = _shared_memory_canary(shared, ch_client, user)
    grant = {"namespace": shared.parent, "subject": f"user:{user}", "role": "viewer"}
    shared.ok("owner", "grants.create", grant)
    token = end_user_issuer.mint(shared.org, user)

    def listed(time: dict[str, str], on: httpx.Client | None = None) -> httpx.Response:
        body = _shared_list_body(shared) | time
        if on is None:
            return _post(control_plane_url, token, "memory.list", body)
        return on.post("/v1/memory.list", json=body, headers={"Authorization": f"Bearer {token}"})

    held = listed({"known_as_of": asked})
    assert held.status_code == 200 and nonce in held.text, held.text
    admin = mint_test_token(org="*", roles=["platform_admin"], subject="leak-operator")
    subject = f"{shared.org}/user:{user}"
    # A process applies a revocation it wrote at once; the others adopt it at their own
    # refresh. One connection is served by one process, so the lists reach the process
    # that wrote it.
    with httpx.Client(base_url=control_plane_url, timeout=30.0) as connection:
        revoked = connection.post(
            "/v1/admin/revoke_subject",
            json={"org": shared.org, "subject": subject, "reason": "past-time list leakage test"},
            headers={"Authorization": f"Bearer {admin}"},
        )
        assert revoked.status_code == 200, revoked.text
        wait_until(
            lambda: listed({"known_as_of": asked}, connection).status_code == 401,
            max_wait=30,
            description="the revoked token to be refused",
        )
        _lists_as_today(lambda time: listed(time, connection), asked, lambda text: nonce in text)


def test_past_time_get_revoked_token(control_plane_url, shared, ch_client, mint_test_token) -> None:
    """A token revoked after it read a key at another time reads nothing with the
    same request: the answer is that of a key that never existed."""
    from tests import end_user_issuer

    user = f"past{uuid.uuid4().hex[:8]}"
    key, nonce, asked = _shared_memory_canary(shared, ch_client, user)
    grant = {"namespace": shared.parent, "subject": f"user:{user}", "role": "viewer"}
    shared.ok("owner", "grants.create", grant)
    token = end_user_issuer.mint(shared.org, user)

    def read(memory_key: str, field: str, on: httpx.Client | None = None) -> httpx.Response:
        body = {"org": shared.org, "namespace": shared.parent, "agent": "a"}
        body |= {"memory_key": memory_key, field: asked}
        if on is None:
            return _post(control_plane_url, token, "memory.get", body)
        return on.post("/v1/memory.get", json=body, headers={"Authorization": f"Bearer {token}"})

    held = read(key, "known_as_of")
    assert held.status_code == 200 and nonce in held.text, held.text
    admin = mint_test_token(org="*", roles=["platform_admin"], subject="leak-operator")
    subject = f"{shared.org}/user:{user}"
    # A process applies a revocation it wrote at once; the others adopt it at their own
    # refresh. One connection is served by one process, so the reads reach the process
    # that wrote it.
    with httpx.Client(base_url=control_plane_url, timeout=30.0) as connection:
        revoked = connection.post(
            "/v1/admin/revoke_subject",
            json={"org": shared.org, "subject": subject, "reason": "past-time leakage test"},
            headers={"Authorization": f"Bearer {admin}"},
        )
        assert revoked.status_code == 200, revoked.text
        wait_until(
            lambda: read(key, "known_as_of", connection).status_code == 401,
            max_wait=30,
            description="the revoked token to be refused",
        )
        _same_as_a_key_never_written(lambda k, field: read(k, field, connection), key, nonce)


# memory.changes names keys, never text, so a key is the canary. A caller who may not
# read a namespace's history is answered as the caller's memory.history is, and a caller
# whose scope holds none of it gets no entry, zero counts and no bound to follow.


def _changes_as_no_history(
    changed: typing.Callable[[], httpx.Response],
    history: typing.Callable[[], httpx.Response],
    leaked: typing.Callable[[str], bool],
) -> None:
    """`changed()` answers a caller as a namespace that holds no history the caller
    reads: refused with the status and code of the caller's memory.history, or
    answered with no entry, zero counts, no cursor and no retained history."""
    then, today = changed(), history()
    assert then.status_code == today.status_code, (then.text, today.text)
    assert not leaked(then.text), then.text
    if then.status_code != 200:
        assert then.json()["detail"]["code"] == today.json()["detail"]["code"], (
            then.text,
            today.text,
        )
        return
    body = then.json()
    assert body["changes"] == [] and set(body["counts"].values()) == {0}, then.text
    assert (body["truncated"], body["next_cursor"]) == (False, None), then.text
    coverage = body["coverage"]
    assert {g["reason"] for g in coverage["gaps"]} <= {"pending"}, then.text
    assert coverage["kinds"][0]["retained_from"] is None, then.text
    assert today.json()["rows"] == [], today.text


def _window(asked: str) -> dict[str, str]:
    """A window that holds a row `_held_then` wrote and ends at the time it returned."""
    until = datetime.fromisoformat(asked)
    return {"since": (until - timedelta(hours=6)).isoformat(), "until": asked}


def test_memory_changes_other_namespace(control_plane_url, seed, tokens) -> None:
    """Tenant A lists its canary keys as changed; a caller of another namespace or
    another org is answered as it is for the history of one of them."""
    scope = {"org": seed.org, "namespace": seed.ns_a}
    window = {"since": (datetime.now(UTC) - timedelta(days=1)).isoformat()}
    own = _post(control_plane_url, tokens["a_writer"], "memory.changes", {**scope, **window})
    assert own.status_code == 200, own.text
    assert seed.keys[0] in {c["memory_key"] for c in own.json()["changes"]}, own.text
    assert all("value" not in c for c in own.json()["changes"]), "a change list carries no text"
    history = {**scope, "agent": "a", "memory_key": seed.keys[0]}
    for who in ("b_writer", "b_viewer", "b_admin", "other_org"):
        token = tokens[who]
        _changes_as_no_history(
            lambda token=token: _post(
                control_plane_url, token, "memory.changes", {**scope, **window}
            ),
            lambda token=token: _post(control_plane_url, token, "memory.history", history),
            lambda text: seed.keys[0] in text or bool(seed.leaked(text)),
        )


def test_a_rejection_reason_reaches_only_readers_of_its_namespace(
    control_plane_url, mint_test_token
) -> None:
    """memory.history serves why a version was rejected, in the reviewer's own words. A
    viewer of the key's namespace reads the reason. A caller of another namespace or
    another org is answered for the rejected key as for a key that was never written:
    the same status and code, no row and no reason. Fails when the viewer is not served
    the reason, or when an outsider's two answers differ or either holds it."""
    org, tag, nonce = unique_org("rejection-reason-leak"), uuid.uuid4().hex[:6], _canary()
    home, key = f"home-{tag}", f"withdrawn-{tag}"
    scope = {"org": org, "namespace": home, "agent": "a"}
    reason = f"superseded by the ruling {nonce}"
    alice = mint_test_token(org=org, namespaces=[home], roles=["admin", "writer"], subject="alice")
    for op, body in (
        ("memory.set", {"memory_key": key, "value": "the levy is four per cent"}),
        ("memory.reject", {"memory_key": key, "rejection_reason": reason}),
    ):
        wrote = _post(control_plane_url, alice, op, {**scope, **body})
        assert wrote.status_code == 200, f"{op}: {wrote.text[:300]}"

    def history(token: str, memory_key: str) -> httpx.Response:
        return _post(
            control_plane_url, token, "memory.history", {**scope, "memory_key": memory_key}
        )

    viewer = mint_test_token(org=org, namespaces=[home], roles=["viewer"], subject="vera")
    own = history(viewer, key)
    assert own.status_code == 200, own.text[:300]
    assert own.json()["rows"][0]["rejection_reason"] == reason, own.text[:300]
    outsiders = {
        "another namespace": mint_test_token(
            org=org, namespaces=[f"other-{tag}"], roles=["admin", "writer"], subject="bob"
        ),
        "another org": mint_test_token(
            org=f"{org}-other", namespaces=["*"], roles=["admin", "writer"], subject="mallory"
        ),
    }
    for who, token in outsiders.items():
        held, never = history(token, key), history(token, f"never-{key}")
        assert held.status_code == never.status_code, (who, held.text[:300])
        assert nonce not in held.text, who
        if held.status_code == 200:
            assert held.json()["rows"] == never.json()["rows"] == [], (who, held.text[:300])
        else:
            assert held.json()["detail"]["code"] == never.json()["detail"]["code"], who


def test_coverage_other_namespace_is_missing(control_plane_url, seed, tokens) -> None:
    """namespace.history_coverage states where tenant A's history starts and how many
    keys changed. A caller of another namespace or another org is answered for A's
    namespace as it is for a namespace that does not exist: the same status and code,
    and on a 200 the same block with no bound and no count. Fails when the answer for a
    namespace the caller may not read differs from that, or carries a bound or count."""
    since = (datetime.now(UTC) - timedelta(days=1)).isoformat()
    scope = {"org": seed.org, "namespace": seed.ns_a}
    own = _post(control_plane_url, tokens["a_writer"], "namespace.history_coverage", scope)
    assert own.status_code == 200, own.text
    assert own.json()["coverage"]["kinds"][0]["retained_from"] is not None, own.text
    counted = _post(
        control_plane_url,
        tokens["a_writer"],
        "namespace.history_coverage",
        {**scope, "since": since},
    )
    assert counted.status_code == 200 and sum(counted.json()["changes"].values()) > 0, counted.text
    absent = f"never-registered-{uuid.uuid4().hex[:8]}"

    def unnamed(r: httpx.Response, namespace: str) -> typing.Any:
        """The answer with the namespace it was asked about, and the times of the
        request, left out: the status, the code and every bound and count remain."""
        if r.status_code != 200:
            return r.status_code, r.json()["detail"]["code"]
        body = r.json()
        for block in (body["coverage"], body["coverage_start"]):
            if block is None:
                continue
            assert block["namespace"] == namespace, r.text
            assert block["kinds"][0]["retained_from"] is None, r.text
            for field in ("namespace", "summary", "known_as_of", "precision"):
                del block[field]
        assert set((body["changes"] or {}).values()) <= {0}, r.text
        return 200, body

    for who in ("b_writer", "b_viewer", "b_admin", "other_org"):
        for asked in ({}, {"since": since}):
            held = _post(
                control_plane_url, tokens[who], "namespace.history_coverage", {**scope, **asked}
            )
            missing = _post(
                control_plane_url,
                tokens[who],
                "namespace.history_coverage",
                {"org": seed.org, "namespace": absent, **asked},
            )
            assert not seed.leaked(held.text), (who, held.text)
            assert unnamed(held, seed.ns_a) == unnamed(missing, absent), (who, held.text)


def _narrowed_changes(
    control_plane_url: str, ch_client, scope: str
) -> tuple[typing.Callable[..., httpx.Response], str, str]:
    """A key of user `u-1` in session `s-1`, and a call of memory.changes or
    memory.history by a token narrowed to one user's rows or one session's."""
    from server.auth.jwt import mint_token

    org, ns = unique_org("leak-changes"), "past"
    key = f"note-{_canary()}"
    row = _past_row(org, ns, key, f"{_canary()} private note", "u-1", "s-1")
    asked = _held_then(control_plane_url, ch_client, row)

    def call(op: str, user: str, named: tuple[str | None, str | None]) -> httpx.Response:
        token = mint_token(
            subject=f"sa:changes-{uuid.uuid4().hex[:6]}",
            org=org,
            namespaces=[ns],
            roles=["writer"],
            ttl_seconds=900,
            is_service_account=True,
            read_scope=scope,
            read_user_id=user,
        )
        body: dict[str, Any] = {"org": org, "namespace": ns}
        body |= {k: v for k, v in zip(("user_id", "session_id"), named, strict=True) if v}
        if op == "memory.changes":
            body |= _window(asked)
        else:
            body |= {"agent": "a", "memory_key": key}
        return _post(control_plane_url, token, op, body)

    return call, key, asked


def _changes_of_another(control_plane_url: str, ch_client, scope: str) -> None:
    call, key, _asked = _narrowed_changes(control_plane_url, ch_client, scope)
    own = call("memory.changes", "u-1", ("u-1", "s-1"))
    assert own.status_code == 200, own.text
    assert [c["memory_key"] for c in own.json()["changes"]] == [key], own.text
    assert own.json()["counts"]["added"] == 1, own.text
    other = ("u-2", "s-1") if scope == "own_user" else ("u-1", "s-2")
    for named in [other, *([(None, None)] if scope == "own_user" else [])]:
        _changes_as_no_history(
            lambda named=named: call("memory.changes", other[0], named),
            lambda named=named: call("memory.history", other[0], named),
            lambda text: key in text,
        )


def test_memory_changes_other_user(control_plane_url, ch_client) -> None:
    """A token narrowed to one user's rows lists and counts nothing of another user's
    changes, whether it names its own user or none."""
    _changes_of_another(control_plane_url, ch_client, "own_user")


def test_memory_changes_other_session(control_plane_url, ch_client) -> None:
    """A token narrowed to one session's rows lists and counts nothing of another
    session's changes, whether it names its own session or none."""
    _changes_of_another(control_plane_url, ch_client, "own_session")


def _shared_changes(shared: _Shared, key: str, asked: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """The change list and the history of `key` in the shared collection, as bodies."""
    scope = {"org": shared.org, "namespace": shared.parent}
    return {**scope, **_window(asked)}, {**scope, "agent": "a", "memory_key": key}


def test_memory_changes_revoked_grant(control_plane_url, shared, ch_client) -> None:
    """A user whose grant on a collection was revoked lists none of its changes: the
    answer is the one the user's memory.history gets."""

    def call(user: str, op: str, body: dict[str, Any]) -> httpx.Response:
        return _post_as(control_plane_url, shared.org, user, op, body)

    key, _nonce, asked = _shared_memory_canary(shared, ch_client, "direct")
    granted = call("direct", "memory.changes", _shared_changes(shared, key, asked)[0])
    assert granted.status_code == 200, granted.text
    assert key in {c["memory_key"] for c in granted.json()["changes"]}, granted.text
    key, _nonce, asked = _shared_memory_canary(shared, ch_client, "revoked")
    changes, history = _shared_changes(shared, key, asked)
    _changes_as_no_history(
        lambda: call("revoked", "memory.changes", changes),
        lambda: call("revoked", "memory.history", history),
        lambda text: key in text,
    )


def test_memory_changes_revoked_token(
    control_plane_url, shared, ch_client, mint_test_token
) -> None:
    """A token revoked after it listed a change lists nothing with the same request:
    the answer is the one its memory.history gets."""
    from tests import end_user_issuer

    user = f"past{uuid.uuid4().hex[:8]}"
    key, _nonce, asked = _shared_memory_canary(shared, ch_client, user)
    grant = {"namespace": shared.parent, "subject": f"user:{user}", "role": "viewer"}
    shared.ok("owner", "grants.create", grant)
    token = end_user_issuer.mint(shared.org, user)
    changes, history = _shared_changes(shared, key, asked)

    def call(op: str, body: dict[str, Any], on: httpx.Client | None = None) -> httpx.Response:
        if on is None:
            return _post(control_plane_url, token, op, body)
        return on.post(f"/v1/{op}", json=body, headers={"Authorization": f"Bearer {token}"})

    held = call("memory.changes", changes)
    assert held.status_code == 200, held.text
    assert key in {c["memory_key"] for c in held.json()["changes"]}, held.text
    admin = mint_test_token(org="*", roles=["platform_admin"], subject="leak-operator")
    subject = f"{shared.org}/user:{user}"
    # A process applies a revocation it wrote at once; the others adopt it at their own
    # refresh. One connection is served by one process, so the calls reach the process
    # that wrote it.
    with httpx.Client(base_url=control_plane_url, timeout=30.0) as connection:
        revoked = connection.post(
            "/v1/admin/revoke_subject",
            json={"org": shared.org, "subject": subject, "reason": "change list leakage test"},
            headers={"Authorization": f"Bearer {admin}"},
        )
        assert revoked.status_code == 200, revoked.text
        wait_until(
            lambda: call("memory.changes", changes, connection).status_code == 401,
            max_wait=30,
            description="the revoked token to be refused",
        )
        _changes_as_no_history(
            lambda: call("memory.changes", changes, connection),
            lambda: call("memory.history", history, connection),
            lambda text: key in text,
        )


def test_a_viewer_lists_no_other_caller_s_report(control_plane_url, mint_test_token) -> None:
    """`knowledge.reports.list` serves a caller below admin only the reports they filed.
    Fails when a row, a count or an error tells a viewer of the namespace that another
    person's report exists, or when a caller outside the namespace is answered at all."""
    org = unique_org("report-leak")
    tag = uuid.uuid4().hex[:6]
    ns = f"team-{tag}"
    reporter_name, admin_name = f"rita-{tag}", f"adam-{tag}"

    def person(subject: str, namespace: str, role: str, in_org: str = org) -> str:
        return mint_test_token(
            org=in_org,
            namespaces=[namespace],
            roles=[role],
            subject=subject,
            is_service_account=False,
        )

    reporter, admin = person(reporter_name, ns, "writer"), person(admin_name, ns, "admin")
    viewer = person(f"vera-{tag}", ns, "viewer")
    outsider = person(f"olga-{tag}", f"other-{tag}", "viewer")
    foreign = person(f"finn-{tag}", ns, "viewer", unique_org("report-leak-x"))
    key_nonce, problem_nonce = _canary(), _canary()
    key = f"pricing/{key_nonce}"
    scope = {"org": org, "namespace": ns}

    def ask(token: str, op: str, **body: Any) -> httpx.Response:
        """A 429 is the test's own pace on the namespace's bucket: wait and send again."""
        for _ in range(30):
            r = _post(control_plane_url, token, op, {**scope, **body})
            if r.status_code != 429:
                break
            time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
        return r

    def ok(token: str, op: str, **body: Any) -> dict[str, Any]:
        r = ask(token, op, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    ok(reporter, "memory.set", agent="a", memory_key=key, value="The plan is $10 a month.")
    filing = {"agent": "a", "problem": f"The code is {problem_nonce} now."}
    about = {"kind": "incorrect", "target_kind": "memory", "target_key": key}
    ids = {
        ok(reporter, "knowledge.reports.submit", **filing, **about)["report_id"],
        ok(reporter, "knowledge.reports.submit", **filing, kind="missing")["report_id"],
    }
    taken = sorted(ids)[0]
    ok(admin, "knowledge.reports.update", report_id=taken, action="take")

    # Positive control: the namespace's admin lists both, and the one they took.
    assert {r["report_id"] for r in ok(admin, "knowledge.reports.list")["reports"]} == ids
    held = ok(admin, "knowledge.reports.list", assigned_to_me=True)["reports"]
    assert [r["report_id"] for r in held] == [taken]

    # A viewer of the namespace who filed nothing is answered the same empty list by
    # every filter, the reporter's name and the target's key included.
    filters: list[dict[str, Any]] = [
        {},
        {"reporter": reporter_name},
        {"target_kind": "memory", "target_key": key},
        {"states": ["open", "taken"]},
        {"kinds": ["incorrect", "missing"]},
        {"assignee": admin_name},
        {"filed_by_me": True},
        {"assigned_to_me": True},
        {"limit": 1},
    ]
    for body in filters:
        r = ask(viewer, "knowledge.reports.list", **body)
        assert r.status_code == 200, f"{body}: {r.status_code} {r.text[:300]}"
        assert (r.json()["reports"], r.json()["truncated"]) == ([], False), body
        sent = json.dumps(body)
        leaked = [s for s in (key_nonce, problem_nonce, *ids) if s in r.text and s not in sent]
        assert not leaked, body
    for report_id in ids:
        assert ok(viewer, "knowledge.reports.get", report_id=report_id)["found"] is False

    # A viewer of another namespace and a caller of another org are refused both reads.
    for who, token in (("outsider", outsider), ("foreign", foreign)):
        for op, body in (
            ("knowledge.reports.list", {}),
            ("knowledge.reports.list", {"reporter": reporter_name}),
            ("knowledge.reports.get", {"report_id": taken}),
        ):
            r = ask(token, op, **body)
            assert r.status_code in (403, 404), f"{who} {op}: {r.status_code} {r.text[:300]}"
            assert not any(s in r.text for s in (key_nonce, problem_nonce, *ids)), (who, op)


def test_list_mine_review_counts_reach_publishers_only(control_plane_url, mint_test_token) -> None:
    """`namespace.list_mine` `include_review_counts` counts a collection's open document
    drafts only on the rows of a caller who publishes there. Fails when a viewer of the
    collection, a viewer of a namespace by its token alone, or a caller outside it is
    answered a count, or a row naming a collection they cannot read."""
    org = unique_org("counts-leak")
    tag = uuid.uuid4().hex[:6]
    col, team = f"col-runbooks-{tag}", f"team-{tag}"

    def token(subject: str, namespaces: list[str], role: str, *, person: bool = True) -> str:
        return mint_test_token(
            org=org,
            namespaces=namespaces,
            roles=[role],
            subject=subject,
            is_service_account=not person,
        )

    owner = token(f"dana-{tag}", ["*"], "admin")
    agent = token(f"ci-bot-{tag}", ["*"], "writer", person=False)
    viewer = token(f"vic-{tag}", ["*"], "writer")
    team_viewer = token(f"tess-{tag}", [team], "viewer")
    outsider = token(f"olga-{tag}", ["*"], "writer")

    def ok(tok: str, op: str, **body: Any) -> dict[str, Any]:
        r = _post(control_plane_url, tok, op, {"org": org, **body})
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    ok(owner, "collection.create", namespace=col)
    ok(owner, "grants.create", namespace=col, subject=f"ci-bot-{tag}", role="writer")
    ok(owner, "grants.create", namespace=col, subject=f"vic-{tag}", role="viewer")
    ok(owner, "knowledge.upsert", namespace=col, source_uri="deploy.md", content="# Deploy\n")
    ok(owner, "collection.document_rules_set", namespace=col, document_review="agent_drafts")
    held = ok(agent, "knowledge.upsert", namespace=col, source_uri="deploy.md", content="# v2\n")
    assert held["outcome"] == "draft", held

    def rows(tok: str) -> dict[str, dict[str, Any]]:
        answer = ok(tok, "namespace.list_mine", include_review_counts=True)
        return {r["namespace"]: r for r in answer["rows"]}

    # Positive control: the collection's admin is counted the draft.
    assert rows(owner)[col]["open_document_drafts"] == 1
    # A viewer of the collection gets its row without a count.
    seen = rows(viewer)[col]
    assert (seen["role"], seen.get("open_document_drafts"), seen.get("open_marks")) == (
        "viewer",
        None,
        None,
    )
    # A viewer by token alone is counted nothing on that namespace (their own personal
    # namespace, where they publish, is counted), and neither they nor a caller with no
    # grant is answered a row for the collection.
    by_token = rows(team_viewer)
    assert by_token[team]["role"] == "jwt"
    assert by_token[team].get("open_document_drafts") is None, by_token[team]
    assert col not in by_token
    assert col not in rows(outsider)


def test_a_report_s_search_serves_an_administrator_no_key_of_another_namespace(
    control_plane_url, mint_test_token
) -> None:
    """A caller of two namespaces searches both and files a report in the first that
    names the hits of both. Fails when an administrator of the first, who holds no grant
    on the second, reads a key of the second in the report's search, or anything that
    says a hit was left out."""
    org = unique_org("report-search-leak")
    tag = uuid.uuid4().hex[:6]
    first, second = f"desk-{tag}", f"vault-{tag}"

    def person(subject: str, namespaces: list[str], role: str) -> str:
        return mint_test_token(
            org=org, namespaces=namespaces, roles=[role], subject=subject, is_service_account=False
        )

    reporter = person(f"rita-{tag}", [first, second], "writer")
    admin = person(f"adam-{tag}", [first], "admin")
    own_nonce, other_nonce = _canary(), _canary()
    own_key, other_key = f"refunds/{own_nonce}", f"refunds/{other_nonce}"

    def ask(token: str, op: str, namespace: str = first, **body: Any) -> httpx.Response:
        """A 429 is the test's own pace on the namespace's bucket: wait and send again."""
        for _ in range(30):
            r = _post(control_plane_url, token, op, {"org": org, "namespace": namespace, **body})
            if r.status_code != 429:
                break
            time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
        return r

    def ok(token: str, op: str, namespace: str = first, **body: Any) -> dict[str, Any]:
        r = ask(token, op, namespace, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return dict(r.json())

    for namespace, key, days in ((first, own_key, 14), (second, other_key, 30)):
        value = f"Refunds of the {namespace} plan are paid within {days} days."
        ok(reporter, "memory.set", namespace, agent="a", memory_key=key, value=value)

    def both_served() -> httpx.Response | None:
        r = ask(
            reporter,
            "memory.search",
            agent="a",
            query="when are refunds of the plan paid",
            namespace_scope="all_mine",
            top_k=10,
        )
        assert r.status_code == 200, r.text[:300]
        served = {hit["memory_key"] for hit in r.json()["results"]}
        return r if {own_key, other_key} <= served else None

    found = wait_until(both_served, interval=0.5, description="one search to serve both rows")
    hits = [
        {"kind": "memory", "key": hit["memory_key"], "version": str(hit["version"])}
        for hit in found.json()["results"]
        if hit["memory_key"] in (own_key, other_key)
    ]
    search = {"request_id": found.headers["X-Request-Id"], "op": "memory.search", "hits": hits}
    problem = "No refund policy for the annual plan."
    filed = ok(
        reporter,
        "knowledge.reports.submit",
        agent="a",
        kind="missing",
        problem=problem,
        search=search,
    )
    report_id = filed["report_id"]

    # Positive control: the reporter reads back both hits they sent.
    mine = ok(reporter, "knowledge.reports.get", report_id=report_id)["report"]["search"]
    assert {hit["key"] for hit in mine["hits"]} == {own_key, other_key}

    # The administrator reads the report, its request id and the first namespace's hit.
    r = ask(admin, "knowledge.reports.get", report_id=report_id)
    assert r.status_code == 200 and r.json()["found"] is True, r.text[:300]
    served = r.json()["report"]["search"]
    assert (served["client_reported"], served["request_id"]) == (True, search["request_id"])
    assert [hit["key"] for hit in served["hits"]] == [own_key]
    assert other_nonce not in r.text
    # Nothing counts the hit left out: the answer has the fields of a report with one hit.
    assert set(served) == set(mine) and set(served["hits"][0]) == set(mine["hits"][0])
    # The queue serves no search at all.
    listed = ask(admin, "knowledge.reports.list")
    assert listed.status_code == 200 and other_nonce not in listed.text
    assert [row["report_id"] for row in listed.json()["reports"]] == [report_id]
    assert "search" not in listed.json()["reports"][0]


def test_a_viewer_who_is_neither_reporter_nor_maintainer_is_served_no_report_on_a_claim(
    control_plane_url, mint_test_token
) -> None:
    """`memory.definitions.disputes` lists the open correction requests on a claim to
    the namespace's administrators, and to anyone else the ones they filed. Fails when
    the answer a viewer who filed none reads differs in any row, count or flag from the
    one the namespace gave before a request was filed, when a reporter is served another
    person's request, or when a caller outside the namespace is answered at all."""
    org = unique_org("claim-report-leak")
    tag = uuid.uuid4().hex[:6]
    ns = f"team-{tag}"

    def person(subject: str, namespace: str, role: str, in_org: str = org) -> str:
        return mint_test_token(
            org=in_org,
            namespaces=[namespace],
            roles=[role],
            subject=subject,
            is_service_account=False,
        )

    rita, rob = person(f"rita-{tag}", ns, "writer"), person(f"rob-{tag}", ns, "writer")
    admin, viewer = person(f"adam-{tag}", ns, "admin"), person(f"vera-{tag}", ns, "viewer")
    outsider = person(f"olga-{tag}", f"other-{tag}", "viewer")
    foreign = person(f"finn-{tag}", ns, "viewer", unique_org("claim-report-leak-x"))
    scope = {"org": org, "namespace": ns}
    read = "memory.definitions.disputes"

    def ask(token: str, op: str, **body: Any) -> httpx.Response:
        """A 429 is the test's own pace on the namespace's bucket: wait and send again."""
        for _ in range(30):
            r = _post(control_plane_url, token, op, {**scope, **body})
            if r.status_code != 429:
                break
            time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
        return r

    def ok(token: str, op: str, **body: Any) -> dict[str, Any]:
        r = ask(token, op, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    def listed(token: str) -> dict[str, list[str]]:
        """The ids of the requests `token` is served, by claim key."""
        (dispute,) = ok(token, read)["disputes"]
        assert not any(c["reports_incomplete"] for c in dispute["claims"])
        return {
            c["memory_key"]: sorted(q["report_id"] for q in c["reports"]) for c in dispute["claims"]
        }

    plain, finance = f"definition/zz-active-{tag}", f"definition/active-finance-{tag}"
    for key, days in ((plain, 30), (finance, 90)):
        value = {"term": f"Active {tag}", "body": f"Signed in during the last {days} days."}
        ok(admin, "memory.set", agent="-", memory_key=key, value=value, memory_type="definition")
    # What a viewer reads while the namespace holds no report.
    empty = ok(viewer, read)
    (dispute,) = empty["disputes"]
    claim = next(c for c in dispute["claims"] if c["memory_key"] == finance)
    nonces = [_canary(), _canary()]

    def file(token: str, nonce: str) -> str:
        about = {"kind": "incorrect", "target_kind": "memory", "target_key": finance}
        read_at = {
            "target_version": str(claim["version"]),
            "target_sha256": claim["content_sha256"],
        }
        filed = ok(
            token,
            "knowledge.reports.submit",
            agent="-",
            problem=f"The code is {nonce} now.",
            **about,
            **read_at,
        )
        return str(filed["report_id"])

    ritas, robs = file(rita, nonces[0]), file(rob, nonces[1])
    assert ritas != robs

    # Positive controls: an administrator is served both, each reporter their own.
    assert listed(admin) == {finance: sorted([ritas, robs]), plain: []}
    assert listed(rita) == {finance: [ritas], plain: []}
    assert listed(rob) == {finance: [robs], plain: []}

    # A viewer who filed none reads the answer of a namespace that holds no report.
    r = ask(viewer, read)
    assert r.status_code == 200, r.text[:300]
    assert r.json() == empty
    assert not any(s in r.text for s in (ritas, robs, *nonces))
    # No answer carries a request's words or its reporter.
    for token in (admin, rita, rob):
        r = ask(token, read)
        assert not any(s in r.text for s in (*nonces, f"rita-{tag}", f"rob-{tag}")), r.text[:300]

    # A viewer of another namespace and a caller of another org are refused the read.
    for who, token in (("outsider", outsider), ("foreign", foreign)):
        r = ask(token, read)
        assert r.status_code in (403, 404), f"{who}: {r.status_code} {r.text[:300]}"
        assert not any(s in r.text for s in (ritas, robs, *nonces)), who


def test_a_report_origin_is_not_served_across_namespaces_or_to_a_narrowed_token(
    control_plane_url, mint_test_token
) -> None:
    """`knowledge.suites.get` serves the id of the report a case was written from only
    to a caller the report's own read answers, in the namespace the entry names. Fails
    when the id reaches an administrator of the suite who holds no role on the report's
    namespace, a token narrowed to one user's rows, or a caller of another namespace or
    org, or when an entry that names the id under another namespace is served."""
    org = unique_org("origin-leak")
    tag = uuid.uuid4().hex[:6]
    ns, desk, other = f"suites-{tag}", f"desk-{tag}", f"other-{tag}"

    def person(subject: str, namespaces: list[str], in_org: str = org, **claims: Any) -> str:
        return mint_test_token(
            org=in_org,
            namespaces=namespaces,
            roles=["admin"],
            subject=f"{subject}-{tag}",
            is_service_account=False,
            **claims,
        )

    reporter = person("rita", [ns, desk, other])
    callers = {
        # Administers the suite's namespace and `other`, and holds no role on the report's.
        "suite admin": person("adam", [ns, other]),
        # The reporter's own token, narrowed to one user's rows.
        "narrowed": person("rita", [ns, desk], read_scope="own_user", read_user_id="u-1"),
        # Administers the report's namespace and not the suite's.
        "outsider": person("olga", [desk, other]),
        "foreign": person("rita", [ns, desk], unique_org("origin-leak-x")),
    }
    problem_nonce = _canary()
    get = {"org": org, "namespace": ns, "suite": "billing"}

    def ask(token: str, op: str, body: dict[str, Any]) -> httpx.Response:
        """A 429 is the test's own pace on the namespace's bucket: wait and send again."""
        for _ in range(30):
            r = _post(control_plane_url, token, op, body)
            if r.status_code != 429:
                break
            time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
        return r

    def ok(token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
        r = ask(token, op, body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    filing = {"agent": "a", "kind": "missing", "problem": f"No page gives code {problem_nonce}."}
    report_id = ok(reporter, "knowledge.reports.submit", {"org": org, "namespace": desk, **filing})[
        "report_id"
    ]
    case = {
        "case_id": "refund-window",
        "kind": "expect",
        "prompt": "How long does a refund take?",
        "expectation": "At most 14 days.",
        # The report, and the same id under a namespace that holds no such report.
        "origin": [
            {"namespace": desk, "report_id": report_id},
            {"namespace": other, "report_id": report_id},
        ],
    }
    document = {"expected_revision": 0, "memory_keys": ["policy/refunds"], "cases": [case]}
    published = ok(
        reporter, "knowledge.suites.publish", {**get, **document, "memory_key_prefixes": []}
    )
    assert published["written"] is True

    # Positive control: the reporter reads the id, under the report's namespace alone.
    served = ok(reporter, "knowledge.suites.get", get)
    assert served["cases"][0]["origin"] == [
        {"namespace": desk, "run_id": "", "report_id": report_id}
    ]

    # The suite's administrator loads the case with no origin: neither the entry of a
    # namespace they hold no role on, nor the one under a namespace they administer.
    read = ok(callers["suite admin"], "knowledge.suites.get", get)
    assert read["found"] is True and read["cases"][0]["origin"] == []
    assert report_id not in str(read) and desk not in str(read)

    for who in ("narrowed", "outsider", "foreign"):
        r = ask(callers[who], "knowledge.suites.get", get)
        assert r.status_code in (403, 404), f"{who}: {r.status_code} {r.text[:300]}"
        assert report_id not in r.text and problem_nonce not in r.text, who


def test_a_narrowed_token_refused_by_a_suite_reads_no_state_and_no_other_namespaces_suite(
    control_plane_url: str,
) -> None:
    """A write a required suite refuses names only the suite of the write's namespace,
    and tells a token narrowed to one user neither the state of the suite's checks nor
    their counts. Fails when the refusal of a narrowed writer carries the state or a
    count, or when any refusal names a suite of another namespace that covers the key."""
    from server.auth.jwt import mint_token

    org = unique_org("leak-suite-hold")
    ns, other = "held", "elsewhere"
    own_suite, other_suite = f"own-{uuid.uuid4().hex[:10]}", f"other-{uuid.uuid4().hex[:10]}"
    key, text = "policy/refunds", f"Refunds are paid within 14 days {_canary()}."
    case = {
        "case_id": "refund-window",
        "kind": "expect",
        "prompt": "How long does a refund take?",
        "expectation": "At most 14 days.",
    }

    def token(namespace: str, role: str, **claims: Any) -> str:
        return mint_token(
            subject=f"sa:suite-hold-{uuid.uuid4().hex[:6]}",
            org=org,
            namespaces=[namespace],
            roles=[role],
            ttl_seconds=900,
            is_service_account=True,
            **claims,
        )

    for namespace, suite in ((ns, own_suite), (other, other_suite)):
        published = _post(
            control_plane_url,
            token(namespace, "admin"),
            "knowledge.suites.publish",
            {
                "org": org,
                "namespace": namespace,
                "suite": suite,
                "expected_revision": 0,
                "memory_keys": [],
                "memory_key_prefixes": ["policy/"],
                "cases": [case],
                "required": True,
            },
        )
        assert published.status_code == 200, published.text
        assert published.json()["required"] is True, published.text

    body = {
        "org": org,
        "namespace": ns,
        "agent": "a",
        "user_id": "u-1",
        "memory_key": key,
        "value": text,
    }
    whole = _post(control_plane_url, token(ns, "writer"), "memory.set", body)
    assert whole.status_code == 409, whole.text
    hold = whole.json()["detail"]
    assert hold["code"] == "CHECKS_REQUIRED" and hold["held_total"] == 1, hold
    # One case failed for this text: the state and the count a narrowed token must not read.
    recorded = _post(
        control_plane_url,
        token(ns, "admin"),
        "knowledge.suites.submit_results",
        {
            "org": org,
            "namespace": ns,
            "suite": own_suite,
            "revision": 1,
            "memory_key": key,
            "content_sha256": hold["held"][0]["content_sha256"],
            "outcomes": [{"case_id": "refund-window", "candidate": "fail"}],
            "config": {"model": "scripted"},
        },
    )
    assert recorded.status_code == 200, recorded.text

    # Positive control: a writer of the whole namespace reads the state and the count.
    whole = _post(control_plane_url, token(ns, "writer"), "memory.set", body)
    assert whole.status_code == 409, whole.text
    seen = whole.json()["detail"]["held"][0]
    assert (seen["suite"], seen["state"], seen["failed"]) == (own_suite, "failed", 1), seen
    assert "failed" in whole.json()["detail"]["message"]
    assert other_suite not in whole.text

    narrowed = token(ns, "writer", read_scope="own_user", read_user_id="u-1")
    refused = _post(control_plane_url, narrowed, "memory.set", body)
    assert refused.status_code == 409, refused.text
    detail = refused.json()["detail"]
    assert detail["code"] == "CHECKS_REQUIRED" and detail["held_total"] == 1, detail
    assert detail["held"] == [
        {
            "memory_key": key,
            "suite": own_suite,
            "revision": 1,
            "state": "",
            "content_sha256": seen["content_sha256"],
        }
    ]
    assert f"'{own_suite}' (revision 1):" in detail["message"]
    assert "failed" not in refused.text and other_suite not in refused.text


# ------------------------------------------------------------ a search at another time

_PAST_SEARCH_OPS = ("memory.search", "memory.ask", "search.query")


def _past_search_body(op: str, org: str, namespace: str, query: str) -> dict[str, Any]:
    """A search of `namespace` by `op` for `query`, by every agent."""
    body: dict[str, Any] = {"org": org, "namespace": namespace, "query": query}
    if op == "memory.ask":
        body["allow_synthesis"] = False  # the hits alone: no model writes over them
    return body


def _past_hits(body: dict[str, Any]) -> list[dict[str, Any]]:
    return list((body.get("memory") or body).get("results") or [])


def _searches_as_today(
    searched: typing.Callable[[dict[str, str]], httpx.Response],
    asked: str,
    leaked: typing.Callable[[str], bool],
    readable: frozenset[str] = frozenset(),
) -> None:
    """`searched(time fields)` answers a caller at another time as it answers that
    caller with no time field: the same status and refusal. A caller who is answered
    gets no hit, text or count beyond `readable`, the keys its own search of today may
    return, and no gap that counts a key it may not read."""
    today = searched({})
    for field in ("known_as_of", "as_of"):
        then = searched({field: asked})
        assert then.status_code == today.status_code, (field, then.text, today.text)
        assert not leaked(then.text), (field, then.text)
        if then.status_code != 200:
            assert then.json()["detail"]["code"] == today.json()["detail"]["code"], (
                field,
                then.text,
                today.text,
            )
            continue
        was = then.json()
        assert {h["memory_key"] for h in _past_hits(was)} <= readable, (field, then.text)
        section = was.get("memory") or was
        assert section.get("candidates_total", 0) <= len(readable), (field, then.text)
        assert not [g for g in was["coverage"]["gaps"] if g.get("count")], (field, then.text)


@pytest.mark.parametrize("op", _PAST_SEARCH_OPS)
def test_past_time_search_other_namespace(control_plane_url, ch_client, op: str) -> None:
    """A writer of a namespace finds its canary at another time; a caller of another
    namespace of the org, or of another org, is answered as its search with no time
    field is, and finds none of it."""
    from server.auth.jwt import mint_token

    org, ns = unique_org("leak-past-search"), "past"
    nonce = _canary()
    row = _past_row(org, ns, "note", f"{nonce} renewal date", "-", "-")
    asked = _held_then(control_plane_url, ch_client, row)

    def token(of_org: str, namespaces: list[str], role: str) -> str:
        return mint_token(
            subject=f"sa:past-{uuid.uuid4().hex[:6]}",
            org=of_org,
            namespaces=namespaces,
            roles=[role],
            ttl_seconds=900,
            is_service_account=True,
        )

    body = _past_search_body(op, org, ns, f"{nonce} renewal date")
    for field in ("known_as_of", "as_of"):
        own = _post(control_plane_url, token(org, [ns], "writer"), op, {**body, field: asked})
        assert own.status_code == 200, own.text
        assert nonce in own.text, f"the writer cannot find its own canary with {field}"
        assert [h["memory_key"] for h in _past_hits(own.json())] == ["note"], own.text
    callers = (
        token(org, ["elsewhere"], "writer"),
        token(org, ["elsewhere"], "viewer"),
        token(org, ["elsewhere"], "admin"),
        token(unique_org("leak-past-other"), ["*"], "admin"),
    )
    for theirs in callers:
        _searches_as_today(
            lambda time, theirs=theirs: _post(control_plane_url, theirs, op, {**body, **time}),
            asked,
            lambda text: nonce in text.replace(body["query"], ""),
        )


@pytest.mark.parametrize("op", _PAST_SEARCH_OPS)
@pytest.mark.parametrize("scope", ["own_user", "own_session"])
def test_past_time_search_other_user_and_session(
    control_plane_url, ch_client, scope: str, op: str
) -> None:
    """A token narrowed to one user's rows, or to one session's, finds nothing of
    another's at another time, whether it names its own identity or every one."""
    from server.auth.jwt import mint_token

    org, ns = unique_org("leak-past-search"), "past"
    nonce = _canary()
    row = _past_row(org, ns, "note", f"{nonce} private note", "u-1", "s-1")
    asked = _held_then(control_plane_url, ch_client, row)
    query = f"{nonce} private note"

    def searched(user: str, named: tuple[str, str], **extra: Any) -> httpx.Response:
        """A search by a token of `user` that names the user and session `named`."""
        token = mint_token(
            subject=f"sa:past-{uuid.uuid4().hex[:6]}",
            org=org,
            namespaces=[ns],
            roles=["writer"],
            ttl_seconds=900,
            is_service_account=True,
            read_scope=scope,
            read_user_id=user,
        )
        body = _past_search_body(op, org, ns, query) | extra
        if op != "search.query":
            body |= {"user_id": named[0], "session_id": named[1]}
        return _post(control_plane_url, token, op, body)

    if op != "search.query":
        own = searched("u-1", ("u-1", "s-1"), known_as_of=asked)
        assert own.status_code == 200 and "note" in str(_past_hits(own.json())), own.text
    other = ("u-2", "s-1") if scope == "own_user" else ("u-1", "s-2")
    for named in (other, ("*", "*"), ("u-1", "s-1")):
        if scope == "own_session" and named == ("u-1", "s-1"):
            continue  # the session a request names is the one the token reads
        _searches_as_today(
            lambda time, named=named: searched(other[0], named, **time),
            asked,
            lambda text: nonce in text.replace(query, ""),
        )


@pytest.mark.parametrize("op", _PAST_SEARCH_OPS)
def test_past_time_search_revoked_grant(control_plane_url, shared, ch_client, op: str) -> None:
    """A user whose grant on a collection was revoked finds nothing of it at another
    time: the answer is the one the user's search with no time field gets."""

    def searched(user: str, query: str, time: dict[str, str]) -> httpx.Response:
        body = _past_search_body(op, shared.org, shared.parent, query) | time
        return _post_as(control_plane_url, shared.org, user, op, body)

    _key, nonce, asked = _shared_memory_canary(shared, ch_client, "direct")
    query = f"{nonce} renewal date"
    granted = searched("direct", query, {"known_as_of": asked})
    assert granted.status_code == 200 and _past_hits(granted.json()), granted.text
    _key, nonce, asked = _shared_memory_canary(shared, ch_client, "revoked")
    query = f"{nonce} renewal date"
    _searches_as_today(
        lambda time: searched("revoked", query, time),
        asked,
        lambda text: nonce in text.replace(query, ""),
    )


def _shared_then(ch_client, org: str, namespace: str, key: str, text: str) -> str:
    """Hold a shared copy of `namespace` where a read of another time looks for it, and
    return a record time after it. The row goes straight into `loom.shared`, stamped
    three hours ago, as a promote of a row of no user writes it; the insert-time view
    copies it into the history of shared copies. The time is an hour ago."""
    at = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=3)
    since_epoch = at - datetime(1970, 1, 1, tzinfo=UTC)
    row = {
        "org": org,
        "namespace": namespace,
        "memory_key": key,
        "value": json.dumps(text),
        "memory_type": "semantic",
        "confidence": 1.0,
        "promoted_from": [f"{org}/{namespace}/a/-/-/{key}"],
        "promotion_event": str(uuid.uuid4()),
        "promoted_by": "explicit",
        "promoted_at": at,
        "reversible_until": at + timedelta(days=7),
        "version": (since_epoch.days * 86_400 + since_epoch.seconds) * 1_000_000_000,
    }
    ch_client.insert("loom.shared", [list(row.values())], column_names=list(row))
    return (datetime.now(UTC) - timedelta(hours=1)).isoformat()


def _shared_scopes(op: str) -> list[dict[str, str]]:
    """The scopes of `op` that return a namespace's shared copies at another time: the
    default one, which adds them to the private rows, and for memory.search the shared
    copies alone."""
    return [{}, {"scope": "shared"}] if op == "memory.search" else [{}]


def _reader_token(org: str, namespaces: list[str], role: str, subject: str = "") -> str:
    from server.auth.jwt import mint_token

    return mint_token(
        subject=subject or f"sa:past-{uuid.uuid4().hex[:6]}",
        org=org,
        namespaces=namespaces,
        roles=[role],
        ttl_seconds=900,
        is_service_account=True,
    )


@pytest.mark.parametrize("op", _PAST_SEARCH_OPS)
def test_past_time_shared_search_other_namespace(control_plane_url, ch_client, op: str) -> None:
    """A reader of a namespace finds its shared copy at another time, with the shared
    scope and with the default one; a caller of another namespace of the org, or of
    another org, is answered as its search with no time field is, and finds none of
    it."""
    org, ns = unique_org("leak-past-shared"), "past"
    nonce = _canary()
    query = f"{nonce} renewal date"
    asked = _shared_then(ch_client, org, ns, "note", f"the renewal date of lease {nonce}")
    callers = (
        _reader_token(org, ["elsewhere"], "writer"),
        _reader_token(org, ["elsewhere"], "viewer"),
        _reader_token(org, ["elsewhere"], "admin"),
        _reader_token(unique_org("leak-past-other"), ["*"], "admin"),
    )
    for scope in _shared_scopes(op):
        body = _past_search_body(op, org, ns, query) | scope
        own = _post(
            control_plane_url, _reader_token(org, [ns], "viewer"), op, body | {"known_as_of": asked}
        )
        assert own.status_code == 200, own.text
        assert nonce in own.text.replace(query, ""), f"the reader finds no copy: {scope}"
        assert [h["memory_key"] for h in _past_hits(own.json())] == ["note"], own.text
        for theirs in callers:
            _searches_as_today(
                lambda time, theirs=theirs, body=body: _post(
                    control_plane_url, theirs, op, {**body, **time}
                ),
                asked,
                lambda text: nonce in text.replace(query, ""),
            )


@pytest.mark.parametrize("op", _PAST_SEARCH_OPS)
def test_past_time_shared_search_revoked_grant(
    control_plane_url, shared, ch_client, op: str
) -> None:
    """A service account granted a collection finds the collection's shared copy at
    another time. Once its grant is revoked it finds none of it, with the shared scope
    or the default one: the answer is the one its search with no time field gets."""
    nonce = _canary()
    # Words no other row of the collection holds: the canaries the other cases leave
    # there match a query they share words with, and fill a short page before the copy.
    query = f"{nonce} mooring fee"
    key = f"past-shared-{uuid.uuid4().hex[:8]}"
    asked = _shared_then(
        ch_client, shared.org, shared.parent, key, f"the mooring fee of berth {nonce}"
    )
    subject = f"sa:past-shared-{uuid.uuid4().hex[:6]}"
    token = _reader_token(shared.org, [shared.parent], "viewer", subject)
    bodies = [
        _past_search_body(op, shared.org, shared.parent, query) | s for s in _shared_scopes(op)
    ]
    grant = {"namespace": shared.parent, "subject": subject}
    shared.ok("owner", "grants.create", {**grant, "role": "viewer"})
    try:
        for body in bodies:
            granted = _post(control_plane_url, token, op, body | {"known_as_of": asked})
            assert granted.status_code == 200, granted.text
            assert key in [h["memory_key"] for h in _past_hits(granted.json())], granted.text
            assert nonce in granted.text.replace(query, ""), granted.text
    finally:
        shared.ok("owner", "grants.revoke", grant)
    for body in bodies:
        _searches_as_today(
            lambda time, body=body: _post(control_plane_url, token, op, {**body, **time}),
            asked,
            lambda text: nonce in text.replace(query, ""),
        )


@pytest.mark.parametrize("op", _PAST_SEARCH_OPS)
def test_past_time_search_revoked_token(
    control_plane_url, shared, ch_client, mint_test_token, op: str
) -> None:
    """A token revoked after it found a key at another time finds nothing with the same
    request: the answer is the one its search with no time field gets."""
    from tests import end_user_issuer

    user = f"past{uuid.uuid4().hex[:8]}"
    _key, nonce, asked = _shared_memory_canary(shared, ch_client, user)
    query = f"{nonce} renewal date"
    grant = {"namespace": shared.parent, "subject": f"user:{user}", "role": "viewer"}
    shared.ok("owner", "grants.create", grant)
    token = end_user_issuer.mint(shared.org, user)

    def searched(time: dict[str, str], on: httpx.Client | None = None) -> httpx.Response:
        body = _past_search_body(op, shared.org, shared.parent, query) | time
        if on is None:
            return _post(control_plane_url, token, op, body)
        return on.post(f"/v1/{op}", json=body, headers={"Authorization": f"Bearer {token}"})

    held = searched({"known_as_of": asked})
    assert held.status_code == 200 and _past_hits(held.json()), held.text
    admin = mint_test_token(org="*", roles=["platform_admin"], subject="leak-operator")
    subject = f"{shared.org}/user:{user}"
    # A process applies a revocation it wrote at once; the others adopt it at their own
    # refresh. One connection is served by one process, so the searches reach the
    # process that wrote it.
    with httpx.Client(base_url=control_plane_url, timeout=30.0) as connection:
        revoked = connection.post(
            "/v1/admin/revoke_subject",
            json={"org": shared.org, "subject": subject, "reason": "past-time search leakage test"},
            headers={"Authorization": f"Bearer {admin}"},
        )
        assert revoked.status_code == 200, revoked.text
        wait_until(
            lambda: searched({"known_as_of": asked}, connection).status_code == 401,
            max_wait=30,
            description="the revoked token to be refused",
        )
        _searches_as_today(
            lambda time: searched(time, connection),
            asked,
            lambda text: nonce in text.replace(query, ""),
        )


def test_a_narrowed_token_refused_by_a_suite_on_a_promotion_reads_no_state(
    control_plane_url: str,
) -> None:
    """A promotion a required suite would refuse tells a token narrowed to one user
    nothing of the suite: `memory.promote` refuses such a token before it reads the
    suites. Fails when a narrowed administrator's promotion is answered with the suite,
    the state of its checks, a count or the content hash."""
    from server.auth.jwt import mint_token

    org = unique_org("leak-suite-promote")
    ns, suite = "held", f"own-{uuid.uuid4().hex[:10]}"
    source, target = "notes/refunds", "policy/refunds"
    text = f"Refunds are paid within 14 days {_canary()}."

    def token(role: str, **claims: Any) -> str:
        return mint_token(
            subject=f"sa:suite-promote-{uuid.uuid4().hex[:6]}",
            org=org,
            namespaces=[ns],
            roles=[role],
            ttl_seconds=900,
            is_service_account=True,
            **claims,
        )

    scope = {"org": org, "namespace": ns}
    published = _post(
        control_plane_url,
        token("admin"),
        "knowledge.suites.publish",
        {
            **scope,
            "suite": suite,
            "expected_revision": 0,
            "memory_keys": [],
            "memory_key_prefixes": ["policy/"],
            "cases": [
                {
                    "case_id": "refund-window",
                    "kind": "expect",
                    "prompt": "How long does a refund take?",
                    "expectation": "At most 14 days.",
                }
            ],
            "required": True,
        },
    )
    assert published.status_code == 200, published.text
    row = {**scope, "agent": "a", "user_id": "u-1", "memory_key": source}
    wrote = _post(control_plane_url, token("writer"), "memory.set", {**row, "value": text})
    assert wrote.status_code == 200, wrote.text
    promotion = {**row, "target_key": target}

    def _held(asked_with: str) -> dict[str, Any]:
        refused = _post(control_plane_url, asked_with, "memory.promote", promotion)
        assert refused.status_code == 409, refused.text
        detail: dict[str, Any] = refused.json()["detail"]
        assert detail["code"] == "CHECKS_REQUIRED" and detail["held_total"] == 1, detail
        return detail

    sha = _held(token("admin"))["held"][0]["content_sha256"]
    # One case failed for this text: the state and the count a narrowed token must not read.
    recorded = _post(
        control_plane_url,
        token("admin"),
        "knowledge.suites.submit_results",
        {
            **scope,
            "suite": suite,
            "revision": 1,
            "memory_key": target,
            "content_sha256": sha,
            "outcomes": [{"case_id": "refund-window", "candidate": "fail"}],
            "config": {"model": "scripted"},
        },
    )
    assert recorded.status_code == 200, recorded.text

    # Positive control: an administrator of the whole namespace reads both.
    whole = _held(token("admin"))
    seen = whole["held"][0]
    assert (seen["memory_key"], seen["state"], seen["failed"]) == (target, "failed", 1), seen
    assert "failed" in whole["message"]

    narrowed = token("admin", read_scope="own_user", read_user_id="u-1")
    refused = _post(control_plane_url, narrowed, "memory.promote", promotion)
    assert refused.status_code == 403, refused.text
    assert refused.json()["detail"]["code"] == "AUTH_INSUFFICIENT", refused.text
    for told in (suite, "failed", sha, "CHECKS_REQUIRED"):
        assert told not in refused.text


def test_findings_history_of_namespace_a_is_refused_to_other_principals(
    control_plane_url, seed, tokens, ch_client
) -> None:
    """One stored day of namespace A's finding counts. Tenant A's admin reads it; a
    writer, a viewer and an admin of namespace B and a token of another organization
    are answered no day of it."""
    from server.memory.domain.finding_counts import Counts
    from server.memory.store import finding_counts as counts_store

    at = datetime.now(UTC)
    key = "audit.hash_keys"
    row = counts_store.row(
        seed.org,
        seed.ns_a,
        int(at.timestamp()),
        at,
        Counts({key: 41}, {key: "warning"}, {key: 1}, [key], []),
    )
    columns = list(counts_store.COLUMNS)
    ch_client.insert(
        "loom.namespace_finding_counts", [[row[c] for c in columns]], column_names=columns
    )
    body = {"org": seed.org, "namespace": seed.ns_a, "days": 7}
    own = _post(control_plane_url, tokens["a_writer"], "namespace.findings_history", body)
    assert own.status_code == 200, own.text
    (day,) = own.json()["days"]
    assert day["counts"] == {key: 41}
    for who in ("b_writer", "b_viewer", "b_admin", "other_org"):
        r = _post(control_plane_url, tokens[who], "namespace.findings_history", body)
        assert r.status_code in _OK_STATUSES, (who, r.status_code, r.text)
        assert not r.json().get("days"), (who, r.text)
        assert not r.json().get("codes"), (who, r.text)


# ------------------------------------------------------- a skill and a guide at another time


def test_a_skill_and_a_guide_at_a_time_are_read_with_todays_access(
    control_plane_url, ch_client
) -> None:
    """A skill was published and archived since, and its namespace has a guide; each
    holds a nonce. At a time when the skill was served, a writer reads the revision of
    then and the guide. A viewer, whose access is today's, is answered for the skill as
    for one that does not exist, with or without `history`. A caller of another
    namespace or another org is answered for both ops as for a namespace that does not
    exist. Fails when a read at a time returns what the same caller's read of today
    does not, or when its coverage block says where the history starts."""
    from server.auth.jwt import mint_token

    org, ns = unique_org("leak-past-skill"), f"skills-{uuid.uuid4().hex[:8]}"
    name, absent = f"notes-{uuid.uuid4().hex[:8]}", f"never-{uuid.uuid4().hex[:8]}"
    skill_nonce, guide_nonce = _canary(), _canary()
    now = datetime.now(UTC).replace(microsecond=0)
    asked = (now - timedelta(hours=3)).isoformat()

    def token(of_org: str, namespace: str, role: str) -> str:
        return mint_token(
            subject=f"sa:past-skill-{uuid.uuid4().hex[:6]}",
            org=of_org,
            namespaces=[namespace],
            roles=[role],
            ttl_seconds=900,
            is_service_account=True,
        )

    text = f"---\nname: {name}\ndescription: Deploys.\n---\n\nRun {skill_nonce}.\n"
    acts = [
        (1, "save", 1, "e" * 64, text, now - timedelta(hours=6)),
        (2, "publish", 1, "e" * 64, "", now - timedelta(hours=5)),
        (3, "archive", 0, "", "", now - timedelta(hours=1)),
    ]
    ch_client.insert(
        "loom.skills",
        [
            [org, ns, name, *act[:4], "Deploys.", act[4], "process:sa:w", "asserted", act[5]]
            for act in acts
        ],
        column_names=[
            "org",
            "namespace",
            "name",
            "seq",
            "act",
            "revision",
            "content_sha256",
            "description",
            "content",
            "actor",
            "source_class",
            "at",
        ],
    )
    ch_client.insert(
        "loom.namespace_guides",
        [[org, ns, 1, f"Keys: {guide_nonce}.", "", "", "process:sa:w", now - timedelta(hours=6)]],
        column_names=[
            "org",
            "namespace",
            "revision",
            "content",
            "summary",
            "note",
            "updated_by",
            "updated_at",
        ],
    )
    reads = (("skill.get", {"name": name}), ("namespace.guide_get", {}))

    def read(asked_with: str, op: str, namespace: str, **body: Any) -> httpx.Response:
        payload = {"org": org, "namespace": namespace, "known_as_of": asked, **body}
        return _post(control_plane_url, asked_with, op, payload)

    # Positive control: a writer reads the revision of then, and the guide of then.
    writer = token(org, ns, "writer")
    seen = read(writer, "skill.get", ns, name=name)
    assert seen.status_code == 200 and skill_nonce in seen.json()["unserved_content"], seen.text
    guide = read(writer, "namespace.guide_get", ns)
    assert guide.status_code == 200 and guide_nonce in guide.json()["content"], guide.text

    # A viewer reads the guide, and of the archived skill what a missing one answers.
    viewer = token(org, ns, "viewer")
    missing = read(viewer, "skill.get", ns, name=absent)
    assert missing.status_code == 200 and missing.json()["found"] is False, missing.text
    assert missing.json()["coverage"]["kinds"][0]["retained_from"] is None, missing.text
    for body in ({"name": name}, {"name": name, "history": True}):
        hidden = read(viewer, "skill.get", ns, **body)
        assert (hidden.status_code, hidden.json()) == (200, missing.json()), body
    assert guide_nonce in read(viewer, "namespace.guide_get", ns).text

    # A caller who may not read the namespace: the answer of a namespace that is not there.
    def unnamed(r: httpx.Response, namespace: str) -> typing.Any:
        if r.status_code != 200:
            return r.status_code, r.json()["detail"]["code"]
        return json.loads(r.text.replace(namespace, "<namespace>"))

    callers = (
        token(org, "elsewhere", "writer"),
        token(org, "elsewhere", "admin"),
        token(unique_org("leak-past-skill-x"), "*", "admin"),
    )
    for theirs in callers:
        for op, body in reads:
            held = read(theirs, op, ns, **body)
            gone = read(theirs, op, absent, **body)
            assert skill_nonce not in held.text and guide_nonce not in held.text, (op, held.text)
            assert unnamed(held, ns) == unnamed(gone, absent), (op, held.text, gone.text)


def test_an_indexed_namespace_answers_no_other_principal(
    control_plane_url, mint_test_token
) -> None:
    """Fails when a namespace searched through its document vector index tells another
    principal anything: its reader finds the canary through the index; a caller with no
    role on it gets the answer a namespace that does not exist gives; and a caller of
    another org that holds a namespace of the same name gets none of its rows and no
    word of its index."""
    from tests.integration import _vector_index

    org, other_org = unique_org("leak-idx"), unique_org("leak-idx-other")
    ns = f"indexed-{uuid.uuid4().hex[:6]}"
    nonce = _canary()
    text = f"{nonce} {nonce} {nonce} ledger of the north vault"
    at = {"org": org, "namespace": ns}
    search = {"query": text, "search_mode": "semantic", "namespace_scope": "this", "top_k": 5}
    owner = mint_test_token(org=org, namespaces=[ns], roles=["admin", "writer"], subject="alice")
    _in_process.run(lambda: _vector_index.set_method(org, ns))
    put = _post(
        control_plane_url, owner, "knowledge.add", {**at, "source_uri": "doc://v", "content": text}
    )
    assert put.status_code == 200, put.text[:300]
    model = put.json()["embedding_model"]
    _in_process.run(lambda: _vector_index.build_until_ready(org, ns, model=model))

    # Positive control: the namespace's own reader finds the canary through the index.
    found = _post(control_plane_url, owner, "knowledge.search", {**at, **search})
    assert found.status_code == 200, found.text[:300]
    assert found.json()["vector_methods"] == ["hnsw"], found.text[:300]
    assert [hit["content"] for hit in found.json()["results"]] == [text]

    # No role on the namespace: the answer of a namespace that does not exist.
    outsider = mint_test_token(org=org, namespaces=[f"{ns}-b"], roles=["writer"], subject="bob")
    missing = {"org": org, "namespace": f"{ns}-none"}
    for body in ({**at, **search}, {**at, **search, "brute_force": True}):
        refused = _post(control_plane_url, outsider, "knowledge.search", body)
        absent = _post(control_plane_url, outsider, "knowledge.search", {**body, **missing})
        assert refused.status_code == absent.status_code == 403, refused.text[:300]
        assert refused.json()["detail"]["code"] == absent.json()["detail"]["code"]
        assert "hnsw" not in refused.text and "vector_index" not in refused.text
        assert nonce not in refused.text.replace(text, "")

    # Another org with a namespace of the same name: its own rows, by its own method.
    there = {"org": other_org, "namespace": ns}
    stranger = mint_test_token(org=other_org, namespaces=[ns], roles=["writer"], subject="mallory")
    own = "minutes of the allotment society"
    put = _post(
        control_plane_url,
        stranger,
        "knowledge.add",
        {**there, "source_uri": "doc://v", "content": own},
    )
    assert put.status_code == 200, put.text[:300]
    theirs = _post(control_plane_url, stranger, "knowledge.search", {**there, **search})
    assert theirs.status_code == 200, theirs.text[:300]
    assert [hit["content"] for hit in theirs.json()["results"]] == [own]
    assert theirs.json()["vector_methods"] == ["brute_force"]
    assert theirs.json()["vector_index_skipped"] == []
    crossed = _post(control_plane_url, stranger, "knowledge.search", {**at, **search})
    assert crossed.status_code == 403, crossed.text[:300]
    assert nonce not in crossed.text.replace(text, "") and "hnsw" not in crossed.text


def test_the_postings_leg_returns_no_row_of_another_scope(
    control_plane_url, mint_test_token
) -> None:
    """Fails when the lexical leg of `knowledge.search`, ranking a namespace from its
    postings, returns a row of another scope: a neighbouring namespace of the org and
    another org's namespace of the same name each hold a document that shares the
    canary's words, each is ranked from its own postings, and each reader, asking with
    the canary's text, gets its own document alone; neither reaches the canary's
    namespace, which answers them as a namespace that does not exist does."""
    from tests.integration import _postings

    org, other_org = unique_org("leak-post"), unique_org("leak-post-other")
    ns, near = f"posted-{uuid.uuid4().hex[:6]}", f"posted-near-{uuid.uuid4().hex[:6]}"
    nonce = _canary()
    text = f"{nonce} ledger of the north vault"
    search = {"query": text, "search_mode": "lexical", "namespace_scope": "this", "top_k": 10}
    held = {
        "owner": (org, ns, text),
        "neighbour": (org, near, "ledger of the south vault"),
        "stranger": (other_org, ns, "ledger of the east vault"),
    }
    tokens = {
        who: mint_test_token(org=o, namespaces=[n], roles=["writer"], subject=f"post-{who}")
        for who, (o, n, _) in held.items()
    }

    def found(who: str, at: dict[str, str], **body: Any) -> httpx.Response:
        return past_rate_limit_sync(
            lambda: _post(control_plane_url, tokens[who], "knowledge.search", {**at, **body})
        )

    def contents(r: httpx.Response) -> list[str]:
        assert r.status_code == 200, r.text[:300]
        return sorted(hit["content"] for hit in r.json()["results"])

    # Each scope: its document, its postings complete, then a document that holds a
    # word of its own, whose postings are deleted. The text still holds the word, so
    # the search that stops finding it is ranked from the postings.
    lost: dict[str, str] = {}
    for who, (o, n, own) in held.items():
        at, word = {"org": o, "namespace": n}, f"zqlost{uuid.uuid4().hex[:10]}"
        put = _post(
            control_plane_url,
            tokens[who],
            "knowledge.add",
            {**at, "source_uri": "doc://v", "content": own},
        )
        assert put.status_code == 200, put.text[:300]
        model = put.json()["embedding_model"]
        _in_process.run(lambda o=o, n=n, model=model: _postings.complete(o, n, model=model))
        apart = f"{word} kept apart"
        put = _post(
            control_plane_url,
            tokens[who],
            "knowledge.add",
            {**at, "source_uri": "doc://lost", "content": apart},
        )
        assert put.status_code == 200, put.text[:300]
        assert contents(found(who, at, **{**search, "query": word})) == [apart]
        _in_process.run(lambda o=o, n=n, word=word: _postings.drop_term(o, n, word))
        lost[who] = word
    for who, (o, n, _) in held.items():
        at, by_word = {"org": o, "namespace": n}, {**search, "query": lost[who]}
        # A process may answer from the state it read before the postings were complete,
        # for its cache's life.
        wait_until(
            lambda who=who, at=at, by_word=by_word: contents(found(who, at, **by_word)) == [],
            max_wait=90.0,
            interval=1.0,
            description=f"{who}'s namespace ranked from its postings",
        )

    # Positive control: the canary's reader finds it, and no neighbour's document.
    assert contents(found("owner", {"org": org, "namespace": ns}, **search)) == [text]

    missing = {"org": org, "namespace": f"{ns}-none"}
    for who in ("neighbour", "stranger"):
        o, n, own = held[who]
        for scope in ("this", "all_mine"):
            mine = found(who, {"org": o, "namespace": n}, **{**search, "namespace_scope": scope})
            assert contents(mine) == [own], (who, scope, mine.text[:300])
            assert nonce not in mine.text.replace(text, ""), (who, scope)
        crossed = found(who, {"org": org, "namespace": ns}, **search)
        absent = found(who, missing, **search)
        assert crossed.status_code == absent.status_code == 403, (who, crossed.text[:300])
        assert crossed.json()["detail"]["code"] == absent.json()["detail"]["code"], who
        assert nonce not in crossed.text.replace(text, ""), who


def test_a_glossary_namespace_answers_no_other_principal(
    control_plane_url, mint_test_token
) -> None:
    """Fails when naming a namespace the caller may not read in `glossary_namespaces`
    tells it anything: its reader is answered with the definition's receipt; another
    principal gets the refusal a namespace that does not exist gives, with no word of
    the definition, until a grant lets it compare the definition and again from the
    grant's revocation."""
    org, ns = unique_org("leak-glossary"), f"glossary-{uuid.uuid4().hex[:6]}"
    nonce = _canary()
    at = {"org": org, "namespace": ns}
    owner = mint_test_token(org=org, namespaces=[ns], roles=["admin", "writer"], subject="alice")
    row = {**at, "agent": "-", "memory_key": f"definition/{nonce}"}
    value = {"term": nonce, "aliases": [f"{nonce}x"], "body": f"{nonce} vault ledger"}
    definition = {**row, "value": value, "memory_type": "definition"}
    wrote = _post(control_plane_url, owner, "memory.set", definition)
    assert wrote.status_code == 200, wrote.text[:300]
    got = _post(control_plane_url, owner, "memory.get", row)
    approved = {**row, "approved_sha256": got.json()["content_sha256"]}
    promoted = _post(control_plane_url, owner, "memory.promote", approved)
    assert promoted.status_code == 200, promoted.text[:300]
    search = {"query": f"what is {nonce}", "glossary": True, "glossary_namespaces": [ns]}

    # Positive control: the namespace's reader is answered with the definition's receipt.
    def receipt() -> list[dict[str, Any]]:
        found = _post(control_plane_url, owner, "knowledge.search", {**at, **search})
        assert found.status_code == 200, found.text[:300]
        return list(found.json()["glossary"]["definitions"])

    listed = wait_until(receipt, description="the definition to be read")
    assert [d["memory_key"] for d in listed] == [f"definition/{nonce}"]

    # Another principal naming it from its own namespace: the refusal of a missing one.
    other = f"{ns}-b"
    outsider = mint_test_token(org=org, namespaces=[other], roles=["writer"], subject="bob")
    body = {"org": org, "namespace": other, **search}
    refused = _post(control_plane_url, outsider, "knowledge.search", body)
    absent = _post(
        control_plane_url,
        outsider,
        "knowledge.search",
        {**body, "glossary_namespaces": [f"{ns}-none"]},
    )
    assert refused.status_code == absent.status_code == 403, refused.text[:300]
    assert refused.json()["detail"]["code"] == absent.json()["detail"]["code"]
    assert nonce not in refused.text

    # A viewer grant lets it compare the definition; its revocation refuses it again.
    registered = {**at, "owner_email": "alice"}
    assert _post(control_plane_url, owner, "namespace.register", registered).status_code == 200
    grant = {**at, "subject": "bob"}
    granted = _post(control_plane_url, owner, "grants.create", {**grant, "role": "viewer"})
    assert granted.status_code == 200, granted.text[:300]
    acl_change_adopted()

    def compared() -> list[dict[str, Any]]:
        found = _post(control_plane_url, outsider, "knowledge.search", body)
        assert found.status_code == 200, found.text[:300]
        return list(found.json()["glossary"]["definitions"])

    listed = wait_until(compared, description="the granted definition to be read")
    assert [d["namespace"] for d in listed] == [ns]
    revoked = _post(control_plane_url, owner, "grants.revoke", grant)
    assert revoked.status_code == 200 and revoked.json()["revoked"], revoked.text[:300]
    acl_change_adopted()
    again = _post(control_plane_url, outsider, "knowledge.search", body)
    assert again.status_code == 403, again.text[:300]
    assert again.json()["detail"]["code"] == absent.json()["detail"]["code"]
    assert nonce not in again.text


def test_a_namespaces_vector_search_method_answers_no_other_principal(
    control_plane_url, mint_test_token
) -> None:
    """Fails when `knowledge.vector_search_status` or `knowledge.vector_search_set` tells
    a caller with no role on a namespace anything of its method or its index, lets a
    caller below `admin` or a caller of another org set it, or answers another org's
    namespace of the same name with this one's state."""
    from tests.integration import _vector_index

    org, other_org = unique_org("leak-vs"), unique_org("leak-vs-other")
    ns = f"method-{uuid.uuid4().hex[:6]}"
    at = {"org": org, "namespace": ns}
    status, change = "knowledge.vector_search_status", "knowledge.vector_search_set"
    owner = mint_test_token(org=org, namespaces=[ns], roles=["admin", "writer"], subject="alice")
    put = _post(
        control_plane_url,
        owner,
        "knowledge.add",
        {**at, "source_uri": "doc://v", "content": f"{_canary()} ledger of the north vault"},
    )
    assert put.status_code == 200, put.text[:300]
    _in_process.run(lambda: _vector_index.set_method(org, ns))

    def held() -> tuple[str, int]:
        """Positive control: the namespace's admin reads its method and its size."""
        mine = _post(control_plane_url, owner, status, at)
        assert mine.status_code == 200, mine.text[:300]
        return mine.json()["method"], mine.json()["chunks_live"]

    assert held() == ("hnsw", 1)

    # A reader of the namespace reads the status and may not change the method.
    reader = mint_test_token(org=org, namespaces=[ns], roles=["viewer"], subject="carol")
    read = _post(control_plane_url, reader, status, at)
    assert read.status_code == 200 and read.json()["method"] == "hnsw", read.text[:300]
    for body in ({"method": "brute_force"}, {"method": "brute_force", "dry_run": True}):
        below = _post(control_plane_url, reader, change, {**at, **body})
        assert below.status_code == 403, below.text[:300]
        assert below.json()["detail"]["code"] == "AUTH_INSUFFICIENT", below.text[:300]

    # No role on the namespace: the answer of a namespace that does not exist.
    outsider = mint_test_token(org=org, namespaces=[f"{ns}-b"], roles=["admin"], subject="bob")
    missing = {"org": org, "namespace": f"{ns}-none"}
    calls = (
        (status, {}),
        (change, {"method": "brute_force"}),
        (change, {"method": "brute_force", "dry_run": True}),
    )
    for op, body in calls:
        refused = _post(control_plane_url, outsider, op, {**at, **body})
        absent = _post(control_plane_url, outsider, op, {**missing, **body})
        assert refused.status_code == absent.status_code == 403, (op, refused.text[:300])
        assert refused.json()["detail"]["code"] == absent.json()["detail"]["code"]
        assert "hnsw" not in refused.text and "chunks_live" not in refused.text, op

    # Another org with a namespace of the same name: its own state, and no way across.
    there = {"org": other_org, "namespace": ns}
    stranger = mint_test_token(org=other_org, namespaces=[ns], roles=["admin"], subject="mallory")
    theirs = _post(control_plane_url, stranger, status, there)
    assert theirs.status_code == 200, theirs.text[:300]
    assert (theirs.json()["method"], theirs.json()["chunks_live"]) == ("brute_force", 0)
    for op, body in calls:
        crossed = _post(control_plane_url, stranger, op, {**at, **body})
        assert crossed.status_code == 403, (op, crossed.text[:300])
        assert "hnsw" not in crossed.text and "chunks_live" not in crossed.text, op

    assert held() == ("hnsw", 1)  # none of the refused calls wrote a method row


def test_a_save_that_cites_an_unreadable_namespace_answers_as_for_a_missing_row(
    control_plane_url, mint_test_token, ch_client
) -> None:
    """`skill.save` takes `evidence`: ids of runs and memories, each with its namespace.
    Fails when the body for a row in a namespace the caller cannot read differs, in
    anything, from the body for an id that does not exist there or in the caller's own
    namespace, or when a refused save writes a row."""
    org = unique_org("skill-evidence")
    tag = uuid.uuid4().hex[:6]
    home, theirs = f"bob-{tag}", f"ann-{tag}"
    ann = mint_test_token(org=org, namespaces=[theirs], roles=["writer"], subject=f"ann-{tag}")
    bob = mint_test_token(org=org, namespaces=[home], roles=["writer"], subject=f"bob-{tag}")
    files = [
        {
            "path": "SKILL.md",
            "text": f"---\nname: notes-{tag}\ndescription: How a release is cut.\n---\n\nTag it.\n",
        }
    ]

    def ok(token: str, op: str, payload: dict[str, Any]) -> dict[str, Any]:
        r = _post(control_plane_url, token, op, {"org": org, **payload})
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    memory = {"agent": "a", "memory_key": "k", "memory_type": "semantic", "value": _canary()}
    memory_id = ok(ann, "memory.set", {"namespace": theirs, **memory})["memory_id"]
    run_id = ok(ann, "run.begin", {"namespace": theirs, "agent": "a", "goal": "answer"})["run_id"]

    def cited(token: str, namespace: str, kind: str, where: str, id: str) -> dict[str, Any]:
        entry = {"kind": kind, "namespace": where, "id": id}
        return ok(
            token, "skill.save", {"namespace": namespace, "files": files, "evidence": [entry]}
        )

    # The rows exist and their own namespace's writer may cite them: no entry is refused.
    # The second save holds the first's files with other evidence and no
    # `expected_revision`, so it is a conflict.
    for kind, id in (("memory", memory_id), ("run", run_id)):
        landed = cited(ann, theirs, kind, theirs, id)
        assert landed["revision"] >= 1 and not landed["refusals"], landed

    for kind, id, absent in (
        ("memory", memory_id, str(uuid.uuid4())),
        ("run", run_id, f"run-{uuid.uuid4().hex[:8]}"),
    ):
        unreadable = cited(bob, home, kind, theirs, id)
        assert (unreadable["written"], unreadable["revision"]) == (False, 0)
        assert [r["code"] for r in unreadable["refusals"]] == ["evidence_unreadable"]
        assert theirs not in json.dumps(unreadable) and str(id) not in json.dumps(unreadable)
        assert cited(bob, home, kind, theirs, absent) == unreadable
        assert cited(bob, home, kind, home, absent) == unreadable
    stored = ch_client.query(
        "SELECT namespace, count() FROM loom.skills WHERE org = {org:String} GROUP BY namespace",
        parameters={"org": org},
    )
    # The save that landed is there, and no refused one.
    assert dict(stored.result_rows) == {theirs: 1}


async def test_a_mirrored_copy_is_read_at_no_past_time(control_plane_url, mint_test_token) -> None:
    """Fails when `knowledge.get` or `knowledge.search` with `known_as_of` tells any
    caller anything of a mirrored copy, which keeps no history: a caller the copy's
    access list admits today, one it no longer admits and one it never admitted each
    get the answer an address never written gets. Access is the caller's access now,
    and the present-time read is the control: it serves the copy to the caller the list
    admits, on a server that requires auth, and to nobody once the list is narrowed."""
    from server.knowledge.domain.access_list import AccessList
    from tests.integration import _mirrored_copy
    from tests.integration._consolidation import process_stores

    org, ns = unique_org("leak-mirror-then"), f"team-{uuid.uuid4().hex[:6]}"
    nonce = _canary()
    text = f"{nonce} minutes of the harbour board"
    at = {"org": org, "namespace": ns}

    admits = AccessList(owner="source-owner")
    async with process_stores(control_plane_url):
        copy = await _mirrored_copy.install(org, ns, text, admits)
    asked = datetime.now(UTC).isoformat()
    owner = mint_test_token(
        org=org,
        namespaces=[ns],
        roles=["viewer"],
        subject="source-owner",
        is_service_account=False,
        session_id=str(uuid.uuid4()),
    )
    outsider = mint_test_token(org=org, namespaces=[ns], roles=["viewer"], subject="outsider")

    def get(token: str, uri: str, **body: Any) -> dict[str, Any]:
        r = _post(control_plane_url, token, "knowledge.get", {**at, "source_uri": uri, **body})
        assert r.status_code == 200, r.text[:300]
        return dict(r.json())

    def served_today(token: str) -> bool:
        today = get(token, copy.public_uri)
        assert today["found"] is (nonce in json.dumps(today)), today
        return bool(today["found"])

    def nothing_then(token: str, who: str) -> None:
        held = get(token, copy.public_uri, known_as_of=asked)
        never = get(token, "gdrive:never-written", known_as_of=asked)
        assert held["found"] is False and nonce not in json.dumps(held), (who, held)
        assert {**held, "source_uri": ""} == {**never, "source_uri": ""}, (who, held, never)
        kind = held["history_coverage"]["kinds"][0]
        assert (kind["kind"], kind["level"]) == ("documents", "none"), (who, kind)
        search = {"query": text, "namespace_scope": "this", "known_as_of": asked}
        found = _post(control_plane_url, token, "knowledge.search", {**at, **search})
        assert found.status_code == 200, (who, found.text[:300])
        assert found.json()["results"] == [], (who, found.text[:300])

    assert served_today(owner) is True
    assert served_today(outsider) is False
    nothing_then(owner, "admitted today")
    nothing_then(outsider, "never admitted")

    async with process_stores(control_plane_url):
        await _mirrored_copy.set_access(copy, AccessList())
    assert served_today(owner) is False
    nothing_then(owner, "no longer admitted")
    nothing_then(outsider, "never admitted")


def _no_instant(answer: dict[str, Any]) -> dict[str, Any]:
    """`answer` without the instant its coverage names: two calls differ in it alone."""
    coverage = answer.get("coverage")
    if not coverage:
        return answer
    return {**answer, "coverage": {**coverage, "known_as_of": "", "summary": ""}}


def _as_tenant_b(control_plane_url: str, seed: _Seed, tokens: dict[str, str]) -> Any:
    def ask(op: str, **body: Any) -> dict[str, Any]:
        r = _post(
            control_plane_url,
            tokens["b_writer"],
            op,
            {"org": seed.org, "namespace": seed.ns_b, **body},
        )
        assert r.status_code == 200, r.text[:300]
        assert not seed.leaked(r.text) and seed.read_key not in r.text, r.text[:300]
        return _no_instant(dict(r.json()))

    return ask


def test_run_reliance_content_other_namespace(control_plane_url, seed, tokens) -> None:
    """Tenant A's run id, asked with its text in tenant B's namespace, answers as a run
    id that never existed; tenant A reads the text, so the probe is not vacuous."""
    mine = {"org": seed.org, "namespace": seed.ns_a, "run_id": seed.run_id}
    own = {**mine, "include_content": True}
    wait_until(
        lambda: (
            "read by the canary run"
            in _post(control_plane_url, tokens["a_writer"], "run.reliance", own).text
        ),
        max_wait=15,
        description="tenant A reads the text its run was served",
    )
    ask = _as_tenant_b(control_plane_url, seed, tokens)
    for more in ({}, {"keys": [seed.read_key]}):
        held = ask("run.reliance", run_id=seed.run_id, include_content=True, **more)
        never = ask("run.reliance", run_id=f"never-{_canary()}", include_content=True, **more)
        assert held == never and held["found"] is False and held["items"] == []
    refused = _post(
        control_plane_url, tokens["b_writer"], "run.reliance", {**own, "keys": [seed.read_key]}
    )
    assert refused.status_code == 403 and not seed.leaked(refused.text)


def test_run_reliance_request_id_other_namespace(control_plane_url, seed, tokens) -> None:
    """The request id of tenant A's read answers tenant B as one that never existed."""
    request_id = f"leak-{_canary()}"
    body = {"org": seed.org, "namespace": seed.ns_a, "agent": "a", "memory_key": seed.read_key}
    r = httpx.post(
        f"{control_plane_url}/v1/memory.get",
        json=body,
        headers={"Authorization": f"Bearer {tokens['a_writer']}", "X-Request-Id": request_id},
        timeout=30.0,
    )
    assert r.status_code == 200 and r.json().get("found") is True, r.text
    own = {"org": seed.org, "namespace": seed.ns_a, "request_id": request_id}
    wait_until(
        lambda: (
            seed.read_key in _post(control_plane_url, tokens["a_writer"], "run.reliance", own).text
        ),
        max_wait=15,
        description="tenant A finds the request's read",
    )
    ask = _as_tenant_b(control_plane_url, seed, tokens)
    held = ask("run.reliance", request_id=request_id, include_content=True)
    never = ask("run.reliance", request_id=f"never-{_canary()}", include_content=True)
    assert held == never and held["found"] is False and held["items"] == []


def test_run_list_served_key_other_namespace(control_plane_url, seed, tokens) -> None:
    """An item tenant A's run was served lists no run for tenant B, as a key nobody was
    served; tenant A is listed its run."""
    own = {"org": seed.org, "namespace": seed.ns_a, "served_key": seed.read_key}
    wait_until(
        lambda: seed.run_id in _post(control_plane_url, tokens["a_writer"], "run.list", own).text,
        max_wait=15,
        description="tenant A lists the run that was served the item",
    )
    ask = _as_tenant_b(control_plane_url, seed, tokens)
    held = ask("run.list", served_key=seed.read_key)
    never = ask("run.list", served_key=f"never-{_canary()}")
    assert held == never and held["runs"] == [] and held["total"] == 0


_RUN_TEXT = "read by the canary run"


def _run_text(
    base: str, token: str, body: dict[str, Any], on: httpx.Client | None = None
) -> httpx.Response:
    """`run.reliance` with the text of what the run or the request was served."""
    body = {**body, "include_content": True}
    if on is None:
        return _post(base, token, "run.reliance", body)
    return on.post("/v1/run.reliance", json=body, headers={"Authorization": f"Bearer {token}"})


def _reads_tenant_a_run_text(control_plane_url: str, seed: _Seed, token: str) -> None:
    """`token` is served the text tenant A's run read, once the receipt is stored."""
    own = {"org": seed.org, "namespace": seed.ns_a, "run_id": seed.run_id}
    wait_until(
        lambda: _RUN_TEXT in _run_text(control_plane_url, token, own).text,
        max_wait=15,
        description="the text the run was served is read",
    )


def _same_as_an_id_that_never_existed(
    read: typing.Callable[[str], httpx.Response], held_id: str, *secrets: str
) -> httpx.Response:
    """`read(id)` answers the id that holds the text as it answers one that never
    existed: the same status and body, with none of `secrets` in it."""
    held, never = read(held_id), read(f"never-{_canary()}")
    assert held.status_code == never.status_code, (held.text[:300], never.text[:300])
    assert held.status_code in {200, 401, 403, 404}, held.text[:300]
    for secret in (_RUN_TEXT, *secrets):
        assert secret not in held.text, held.text[:300]
    assert _no_instant(dict(held.json())) == _no_instant(dict(never.json())), held.text[:300]
    return held


def test_run_reliance_content_narrowed_token(control_plane_url, seed, tokens) -> None:
    """A token narrowed to one user's rows reads no text of a run, whoever was served
    it: tenant A's run answers it as a run id that never existed. Tenant A's own token
    reads the text, so the probe is not vacuous."""
    from server.auth.jwt import mint_token

    _reads_tenant_a_run_text(control_plane_url, seed, tokens["a_writer"])
    narrowed = mint_token(
        subject=f"sa:leak-narrowed-{uuid.uuid4().hex[:6]}",
        org=seed.org,
        namespaces=[seed.ns_a],
        roles=["writer"],
        ttl_seconds=900,
        is_service_account=True,
        read_scope="own_user",
        read_user_id="u-1",
    )
    for more in ({}, {"keys": [seed.read_key]}):
        _same_as_an_id_that_never_existed(
            lambda run_id, more=more: _run_text(
                control_plane_url,
                narrowed,
                {"org": seed.org, "namespace": seed.ns_a, "run_id": run_id, **more},
            ),
            seed.run_id,
        )


def test_run_reliance_content_revoked_token(
    control_plane_url, seed, tokens, mint_test_token
) -> None:
    """A token revoked after it read the text a run was served reads nothing with the
    same request: the run answers as a run id that never existed."""
    from server.auth.jwt import mint_token

    subject = f"sa:leak-revoked-{uuid.uuid4().hex[:8]}"
    token = mint_token(
        subject=subject,
        org=seed.org,
        namespaces=[seed.ns_a],
        roles=["viewer"],
        ttl_seconds=900,
        is_service_account=True,
    )
    _reads_tenant_a_run_text(control_plane_url, seed, token)
    admin = mint_test_token(org="*", roles=["platform_admin"], subject="leak-operator")

    def read(run_id: str, on: httpx.Client) -> httpx.Response:
        body = {"org": seed.org, "namespace": seed.ns_a, "run_id": run_id}
        return _run_text(control_plane_url, token, body, on)

    # A process applies a revocation it wrote at once; the others adopt it at their own
    # refresh. One connection is served by one process, so the reads reach the process
    # that wrote it.
    with httpx.Client(base_url=control_plane_url, timeout=30.0) as connection:
        revoked = connection.post(
            "/v1/admin/revoke_subject",
            json={"org": seed.org, "subject": subject, "reason": "run text leakage test"},
            headers={"Authorization": f"Bearer {admin}"},
        )
        assert revoked.status_code == 200, revoked.text
        wait_until(
            lambda: read(seed.run_id, connection).status_code == 401,
            max_wait=30,
            description="the revoked token to be refused",
        )
        _same_as_an_id_that_never_existed(
            lambda run_id: read(run_id, connection), seed.run_id, seed.read_key
        )


def test_run_reliance_content_revoked_grant(control_plane_url, shared, ch_client) -> None:
    """A user whose grant on a collection was revoked reads nothing of what a request
    was served there: the request's id answers as one that never existed, as it does
    for a user who holds the grant, whose token reads its own user's rows alone."""
    for user in ("revoked", "direct"):
        key, nonce, _asked = _shared_memory_canary(shared, ch_client, user)
        request_id = f"leak-{_canary()}"
        ch_client.insert(
            "loom.read_receipts",
            [
                [
                    datetime.now(UTC).replace(microsecond=0),
                    shared.org,
                    shared.parent,
                    "memory",
                    key,
                    "memory.get",
                    request_id,
                    user,
                ]
            ],
            column_names=[
                "ts",
                "org",
                "namespace",
                "kind",
                "item_key",
                "operation",
                "request_id",
                "user_id",
            ],
        )
        stored = ch_client.query(
            "SELECT count() FROM loom.read_receipts WHERE org = {org:String}"
            " AND namespace = {ns:String} AND request_id = {rid:String}",
            parameters={"org": shared.org, "ns": shared.parent, "rid": request_id},
        ).result_rows
        assert int(stored[0][0]) == 1, stored

        def read(asked_id: str, user: str = user) -> httpx.Response:
            body = {"org": shared.org, "namespace": shared.parent, "request_id": asked_id}
            body["include_content"] = True
            return _post_as(control_plane_url, shared.org, user, "run.reliance", body)

        _same_as_an_id_that_never_existed(read, request_id, nonce, key)


def test_a_narrowed_token_is_served_no_source_ref_outside_its_scope(
    control_plane_url: str, ch_client: Any
) -> None:
    """`memory.proposals` names the source a proposal's writer stated. A token narrowed
    to one user lists its own proposals whose traces name another user's conversation, a
    run and a review candidate of the namespace: each exists, and none is the token's to
    read. Fails when such a row is served a reference, or a state other than the one a
    source that does not exist reads."""
    from server.auth.jwt import mint_token

    org, ns = unique_org("leak-proposal-source"), "desk"
    scope = {"org": org, "namespace": ns}

    def token(role: str, **claims: Any) -> str:
        return mint_token(
            subject=f"sa:proposal-source-{uuid.uuid4().hex[:6]}",
            org=org,
            namespaces=[ns],
            roles=[role],
            ttl_seconds=900,
            is_service_account=True,
            **claims,
        )

    def ok(who: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
        r = _post(control_plane_url, who, op, {**scope, **body})
        assert r.status_code == 200, (op, r.text[:300])
        return dict(r.json())

    admin, writer = token("admin"), token("writer")
    narrowed = token("writer", read_scope="own_user", read_user_id="u-1")
    thread, candidate = f"thr-{_canary()}", str(uuid.uuid4())
    ok(admin, "conversation.set_logging", {"enabled": True})
    turn = {"agent": "a", "thread_id": thread, "role": "user", "user_id": "u-2"}
    ok(writer, "conversation.append", {**turn, "content": "Another user's planning notes"})
    run = ok(writer, "run.begin", {"agent": "a", "goal": "ship", "session_id": "s-9"})["run_id"]
    ch_client.insert(
        "loom.learnings_queue",
        [[org, ns, candidate, "lesson/deploys", "lesson", "a rule", "review", 1]],
        column_names=[
            "org",
            "namespace",
            "candidate_id",
            "memory_key",
            "memory_type",
            "proposed_value",
            "source_kind",
            "version",
        ],
    )
    traces = {
        "from_their_chat": f"conversation:{thread}",
        "from_a_run": f"run:{run}",
        "from_a_candidate": f"learning:{candidate}",
        "from_two_sessions": "contrast:s-9<s-9",
        "from_nothing": f"conversation:thr-{_canary()}",
    }
    for key, trace in traces.items():
        wrote = ok(
            writer,
            "memory.set",
            {
                "agent": "a",
                "user_id": "u-1",
                "memory_key": key,
                "value": f"What was agreed about {key}",
                "proposed": True,
                "source_trace": trace,
            },
        )
        assert wrote["status"] == "proposed", wrote

    def listed(who: str) -> dict[str, dict[str, Any]]:
        answer = ok(who, "memory.proposals", {})
        return {p["memory_key"]: p["source"] for p in answer["proposals"]}

    def every_source_exists() -> bool:
        whole = listed(writer)
        # Every proposal is listed first, the one of no source too: the listing reads
        # ClickHouse, which under the Postgres authority holds a new key's row once it
        # is published, after the write answered.
        return sorted(whole) == sorted(traces) and all(
            whole[key]["state"] == "readable" for key in traces if key != "from_nothing"
        )

    # The whole namespace reads each of them: every source but the last does exist.
    wait_until(every_source_exists, description="the five proposals listed, four sources stored")
    own = listed(narrowed)
    assert sorted(own) == sorted(traces)
    for key, source in own.items():
        assert (source["refs"], source["state"]) == ([], "unavailable"), (key, source)
    # An existing source of another user reads as one that was never written.
    assert own["from_their_chat"] == own["from_nothing"]
    served = json.dumps(ok(narrowed, "memory.proposals", {}))
    assert thread not in served and run not in served and candidate not in served


def test_a_narrowed_token_is_named_no_same_text_key_outside_its_scope(
    control_plane_url: str,
) -> None:
    """`memory.proposals` names the other keys under which a pending proposal holds the
    same text. A token narrowed to one user lists its proposal whose text another user
    also proposed under another key. Fails when the answer carries that key, a total
    above 0 or the reason, under any filter of the listing."""
    from server.auth.jwt import mint_token

    org, ns = unique_org("leak-proposal-same-text"), "desk"
    scope = {"org": org, "namespace": ns}

    def token(**claims: Any) -> str:
        return mint_token(
            subject=f"sa:proposal-same-text-{uuid.uuid4().hex[:6]}",
            org=org,
            namespaces=[ns],
            roles=["writer"],
            ttl_seconds=900,
            is_service_account=True,
            **claims,
        )

    def ok(who: str, body: dict[str, Any], op: str = "memory.proposals") -> dict[str, Any]:
        r = _post(control_plane_url, who, op, {**scope, **body})
        assert r.status_code == 200, (op, r.text[:300])
        return dict(r.json())

    writer = token()
    narrowed = token(read_scope="own_user", read_user_id="u-1")
    theirs, text = f"refunds-{_canary()}", f"Refunds are paid within {_canary()} days"
    for user, key in (("u-1", "refund_window"), ("u-2", theirs)):
        wrote = ok(
            writer,
            {"agent": "a", "user_id": user, "memory_key": key, "value": text, "proposed": True},
            "memory.set",
        )
        assert wrote["status"] == "proposed", wrote

    def named(who: str) -> dict[str, tuple[list[str], int]]:
        return {
            p["memory_key"]: (p["same_text_keys"], p["same_text_total"])
            for p in ok(who, {})["proposals"]
        }

    # The whole namespace reads the pair: each row names the other user's key.
    pair = {"refund_window": ([theirs], 1), theirs: (["refund_window"], 1)}
    wait_until(lambda: named(writer) == pair, description="the pair named to the namespace")
    for asked in ({}, {"memory_keys": ["refund_window", theirs]}, {"prefix": "refund"}):
        answer = ok(narrowed, asked)
        [own] = answer["proposals"]
        assert own["memory_key"] == "refund_window", asked
        assert (own["same_text_keys"], own["same_text_total"]) == ([], 0), asked
        assert "same_text_pending" not in [r["code"] for r in own["advice_reasons"]], asked
        assert theirs not in json.dumps(answer), asked


def test_a_previewed_cluster_is_applied_only_by_a_writer_of_its_namespace(
    control_plane_url, mint_test_token
) -> None:
    """`memory.consolidate_apply` writes a cluster only for a writer of the namespace it
    was previewed in. Fails when a viewer of the namespace applies it, when a writer of
    another namespace who sends it to their own gets anything written or an answer
    other than the one an edited member gets, or when a caller outside the namespace is
    answered at all."""
    org = unique_org("merge-leak")
    tag = uuid.uuid4().hex[:6]
    ns, other = f"team-{tag}", f"other-{tag}"
    nonce = _canary()

    def person(subject: str, namespace: str, role: str, in_org: str = org) -> str:
        return mint_test_token(
            org=in_org,
            namespaces=[namespace],
            roles=[role],
            subject=f"{subject}-{tag}",
            is_service_account=False,
        )

    writer, viewer = person("wanda", ns, "writer"), person("vera", ns, "viewer")
    outsider = person("olga", other, "writer")
    foreign = person("finn", ns, "writer", unique_org("merge-leak-x"))

    def ask(token: str, op: str, namespace: str, **body: Any) -> httpx.Response:
        """A 429 is the test's own pace on the namespace's bucket: wait and send again."""
        for _ in range(30):
            sent = {"org": org, "namespace": namespace, "agent": "a", **body}
            r = _post(control_plane_url, token, op, sent)
            if r.status_code != 429:
                break
            time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
        return r

    def ok(token: str, op: str, namespace: str, **body: Any) -> dict[str, Any]:
        r = ask(token, op, namespace, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    def live(token: str, namespace: str) -> dict[str, tuple[str, str]]:
        entries = ok(token, "memory.list", namespace, limit=100)["entries"]
        return {e["memory_key"]: (e["version_text"], e["content_sha256"]) for e in entries}

    days = {"plant_water": "Monday", "plant_feed": "Thursday", "plant_turn": "Sunday"}
    for token, namespace in ((writer, ns), (outsider, other)):
        for key, day in days.items():
            text = f"The office plant {nonce} gets its {key.removeprefix('plant_')} on {day}."
            row = {"memory_key": key, "value": text, "memory_type": "semantic"}
            ok(token, "memory.set", namespace, **row, entities=[nonce], classify=False)

    def previewed() -> dict[str, Any] | None:
        dry = {"dry_run": True, "min_age_seconds": 0, "similarity_threshold": 0.3}
        out = ok(writer, "memory.consolidate", ns, **dry)
        return out["consolidated"][0] if out["examined"] == 3 and out["consolidated"] else None

    cluster = wait_until(previewed, max_wait=90, description="the three rows to be a cluster")
    assert len(cluster["members"]) == 3 and len(cluster["cluster_hash"]) == 64
    before = {ns: live(writer, ns), other: live(outsider, other)}
    assert len(before[ns]) == len(before[other]) == 3

    # A viewer of the namespace reads the rows and may not merge them.
    r = ask(viewer, "memory.consolidate_apply", ns, clusters=[cluster])
    assert r.status_code == 403, f"viewer: {r.status_code} {r.text[:300]}"
    # A writer of another namespace who sends the cluster to their own: the answer an
    # edited member gets, and nothing written there. Sent to the cluster's namespace,
    # the call is refused as for any namespace the caller cannot reach.
    theirs = ok(outsider, "memory.consolidate_apply", other, clusters=[cluster])["clusters"]
    assert [(c["status"], c["reason"], c["retired_keys"]) for c in theirs] == [
        ("skipped", "changed", [])
    ]
    r = ask(outsider, "memory.consolidate_apply", ns, clusters=[cluster])
    assert r.status_code in (403, 404), f"outsider: {r.status_code} {r.text[:300]}"
    assert nonce not in r.text
    # A principal of another organization, by the same namespace name.
    r = ask(foreign, "memory.consolidate_apply", ns, clusters=[cluster])
    assert r.status_code in (403, 404), f"foreign: {r.status_code} {r.text[:300]}"
    assert nonce not in r.text
    assert {ns: live(writer, ns), other: live(outsider, other)} == before
    for token, namespace in ((writer, ns), (outsider, other)):
        assert ok(token, "consolidations.list", namespace)["rows"] == []

    # Positive control: the namespace's writer applies what it previewed.
    [applied] = ok(writer, "memory.consolidate_apply", ns, clusters=[cluster])["clusters"]
    assert (applied["status"], sorted(applied["retired_keys"])) == ("applied", sorted(days))
    assert live(outsider, other) == before[other]


def test_tune_apply_from_another_principal_is_refused_and_writes_nothing(
    control_plane_url, mint_test_token
) -> None:
    """`namespace.tune_apply` writes a namespace's guide and categories only for a writer
    of that namespace. Fails when a viewer of the namespace, a writer of another
    namespace or a principal of another organization, each holding the real ids of the
    namespace's drafts, is answered anything but a refusal, or when the guide is written
    by one of them."""
    org = unique_org("tune-leak")
    tag = uuid.uuid4().hex[:6]
    ns, other = f"team-{tag}", f"other-{tag}"

    def person(subject: str, namespace: str, role: str, in_org: str = org) -> str:
        return mint_test_token(
            org=in_org, namespaces=[namespace], roles=[role], subject=f"{subject}-{tag}"
        )

    writer, viewer = person("wanda", ns, "writer"), person("vera", ns, "viewer")
    outsider = person("olga", other, "writer")
    foreign = person("finn", ns, "writer", unique_org("tune-leak-x"))

    def ask(token: str, op: str, **body: Any) -> httpx.Response:
        """A 429 is the test's own pace on the namespace's bucket: wait and send again."""
        for _ in range(30):
            r = _post(control_plane_url, token, op, {"org": org, "namespace": ns, **body})
            if r.status_code != 429:
                break
            time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
        return r

    def ok(token: str, op: str, **body: Any) -> dict[str, Any]:
        r = ask(token, op, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
        return r.json()

    canary = _canary()
    for n in range(6):
        row = {"agent": "a", "memory_key": f"billing/row-{n}", "tags": ["billing"]}
        ok(writer, "memory.set", **row, value=f"Invoice {n} for {canary}.")
    drafts = {p["target"]: p for p in ok(writer, "namespace.tune", sample_limit=1)["proposals"]}
    category, guide = (
        {"target": d["target"], "id": d["id"], "current_revision": d["current_revision"]}
        for d in (drafts["namespace.category"], drafts["namespace.guide"])
    )

    # The writer's own category write lands first: the namespace's state is readable.
    assert ok(writer, "namespace.tune_apply", proposals=[category])["applied"] == 1
    assert len(ok(writer, "namespace.list_categories")["categories"]) == 1

    for who, token in (("viewer", viewer), ("outsider", outsider), ("foreign", foreign)):
        r = ask(token, "namespace.tune_apply", proposals=[guide])
        assert r.status_code == 403, f"{who}: {r.status_code} {r.text[:300]}"
        assert canary not in r.text and "results" not in r.json(), who
    assert ok(writer, "namespace.guide_get")["found"] is False

    # Positive control: the same proposal from the namespace's writer is applied.
    [applied] = ok(writer, "namespace.tune_apply", proposals=[guide])["results"]
    assert (applied["status"], applied["revision"]) == ("applied", 1)


# memory.record.query and memory.definitions.list at another time read the version
# histories of typed records and of shared copies. The gate that answers a caller with no
# time field answers the same caller with one: the same status and refusal, and for a
# caller who is answered the same records or definitions.

_PAST_RECORD_SCHEMA = "leak_owner"
_PAST_RECORD_TIMES = ("known_as_of", "as_of")


def _past_stamp() -> tuple[datetime, int]:
    """Three hours ago, as a time and as a version stamp."""
    at = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=3)
    since_epoch = at - datetime(1970, 1, 1, tzinfo=UTC)
    return at, (since_epoch.days * 86_400 + since_epoch.seconds) * 1_000_000_000


def _record_then(ch_client, org: str, namespace: str, text: str, user: str = "-") -> str:
    """Hold a typed record of `namespace` whose one field is `text` where a read of
    another time looks for it, and return a record time after it. The row goes straight
    into `loom.memory_records`, stamped three hours ago; the insert-time view copies it
    into the records' version history. Record writes go to ClickHouse under either
    storage authority. The time is an hour ago."""
    at, version = _past_stamp()
    row = {
        "record_id": str(uuid.uuid4()),
        "org": org,
        "namespace": namespace,
        "schema_id": str(uuid.uuid4()),
        "schema_name": _PAST_RECORD_SCHEMA,
        "memory_key": f"svc/{uuid.uuid4().hex[:6]}",
        "identity_agent": "a",
        "user_id": user,
        "session_id": "-",
        "record_json": json.dumps({"owner": text}),
        "status": "active",
        "version": version,
        "created_at": at,
        "updated_at": at,
    }
    ch_client.insert("loom.memory_records", [list(row.values())], column_names=list(row))
    return (datetime.now(UTC) - timedelta(hours=1)).isoformat()


def _definition_then(ch_client, org: str, namespace: str, term: str) -> str:
    """Hold a shared definition of `namespace` named `term` where a read of another time
    looks for it, and return a record time after it: a row of `loom.shared` stamped three
    hours ago, which the insert-time view copies into the history of shared copies."""
    at, version = _past_stamp()
    key = f"definition/{uuid.uuid4().hex[:6]}"
    row = {
        "org": org,
        "namespace": namespace,
        "memory_key": key,
        "value": json.dumps({"term": term, "body": "What the team means by it."}),
        "memory_type": "definition",
        "confidence": 1.0,
        "promoted_from": [f"{org}/{namespace}/-/-/-/{key}"],
        "promotion_event": str(uuid.uuid4()),
        "promoted_by": "explicit",
        "promoted_at": at,
        "reversible_until": at + timedelta(days=7),
        "version": version,
    }
    ch_client.insert("loom.shared", [list(row.values())], column_names=list(row))
    return (datetime.now(UTC) - timedelta(hours=1)).isoformat()


def _record_ids(body: dict[str, Any]) -> Any:
    return [row["record_id"] for row in body["rows"]], body["truncated"]


def _definition_list(body: dict[str, Any]) -> Any:
    return body["definitions"], body["count"], body["ceiling"]


def _answers_as_today(
    call: typing.Callable[[dict[str, str]], httpx.Response],
    asked: str,
    nonce: str,
    times: tuple[str, ...],
    answered: typing.Callable[[dict[str, Any]], Any],
) -> None:
    """`call(time fields)` answers a caller at another time as it answers that caller
    with no time field: the same status and refusal, none of the canary, and for a
    caller who is answered what `answered` takes from the body."""
    today = call({})
    assert nonce not in today.text, today.text
    for field in times:
        then = call({field: asked})
        assert then.status_code == today.status_code, (field, then.text, today.text)
        assert nonce not in then.text, (field, then.text)
        if then.status_code != 200:
            assert then.json()["detail"]["code"] == today.json()["detail"]["code"], (
                field,
                then.text,
                today.text,
            )
            continue
        assert answered(then.json()) == answered(today.json()), (field, then.text, today.text)


def _record_query(
    base: str, token: str, org: str, namespace: str, time: dict[str, str]
) -> httpx.Response:
    body = {"org": org, "namespace": namespace, "schema_name": _PAST_RECORD_SCHEMA}
    return _post(base, token, "memory.record.query", {**body, **time})


def test_past_time_record_query_other_namespace(control_plane_url, ch_client) -> None:
    """A reader of a namespace queries its typed record at another time; a caller of
    another namespace or another org gets none of it, and is answered as its query with
    no time field is."""
    org, ns, nonce = unique_org("leak-records"), "records-a", _canary()
    asked = _record_then(ch_client, org, ns, nonce)
    reader = _reader_token(org, [ns], "viewer")
    for field in _PAST_RECORD_TIMES:
        own = _record_query(control_plane_url, reader, org, ns, {field: asked})
        assert own.status_code == 200 and nonce in own.text, (field, own.text)
    callers = {
        "another namespace's viewer": _reader_token(org, ["records-b"], "viewer"),
        "another namespace's admin": _reader_token(org, ["records-b"], "admin"),
        "another org's admin": _reader_token(f"{org}-other", ["*"], "admin"),
    }
    for who, token in callers.items():
        refused = _record_query(control_plane_url, token, org, ns, {})
        assert refused.status_code in {403, 404}, (who, refused.text)
        _answers_as_today(
            lambda time, token=token: _record_query(control_plane_url, token, org, ns, time),
            asked,
            nonce,
            _PAST_RECORD_TIMES,
            _record_ids,
        )


def test_past_time_record_query_revoked_grant(control_plane_url, shared, ch_client) -> None:
    """A service account whose grant on a collection was revoked queries nothing of its
    typed records at another time: the answer is the one its query with no time field
    gets."""
    nonce = _canary()
    asked = _record_then(ch_client, shared.org, shared.parent, nonce)
    subject = f"sa:past-{uuid.uuid4().hex[:6]}"
    token = _reader_token(shared.org, [shared.parent], "viewer", subject)
    grant = {"namespace": shared.parent, "subject": subject}

    def query(time: dict[str, str]) -> httpx.Response:
        return _record_query(control_plane_url, token, shared.org, shared.parent, time)

    shared.ok("owner", "grants.create", {**grant, "role": "viewer"})
    granted = query({"known_as_of": asked})
    assert granted.status_code == 200 and nonce in granted.text, granted.text
    shared.ok("owner", "grants.revoke", grant)
    assert query({}).status_code == 403
    _answers_as_today(query, asked, nonce, _PAST_RECORD_TIMES, _record_ids)


def test_past_time_record_query_revoked_token(
    control_plane_url, ch_client, mint_test_token
) -> None:
    """A token revoked after it queried a typed record at another time queries nothing
    with the same request: the answer is the one its query with no time field gets."""
    org, ns, nonce = unique_org("leak-records"), "records-a", _canary()
    asked = _record_then(ch_client, org, ns, nonce)
    subject = f"sa:past-{uuid.uuid4().hex[:6]}"
    token = _reader_token(org, [ns], "viewer", subject)
    body = {"org": org, "namespace": ns, "schema_name": _PAST_RECORD_SCHEMA}

    def query(time: dict[str, str], on: httpx.Client | None = None) -> httpx.Response:
        if on is None:
            return _post(control_plane_url, token, "memory.record.query", {**body, **time})
        headers = {"Authorization": f"Bearer {token}"}
        return on.post("/v1/memory.record.query", json={**body, **time}, headers=headers)

    held = query({"known_as_of": asked})
    assert held.status_code == 200 and nonce in held.text, held.text
    admin = mint_test_token(org="*", roles=["platform_admin"], subject="leak-operator")
    # A process applies a revocation it wrote at once; the others adopt it at their own
    # refresh. One connection is served by one process, so the queries reach the process
    # that wrote it.
    with httpx.Client(base_url=control_plane_url, timeout=30.0) as connection:
        revoked = connection.post(
            "/v1/admin/revoke_subject",
            json={"org": org, "subject": subject, "reason": "past-time record leakage test"},
            headers={"Authorization": f"Bearer {admin}"},
        )
        assert revoked.status_code == 200, revoked.text
        wait_until(
            lambda: query({"known_as_of": asked}, connection).status_code == 401,
            max_wait=30,
            description="the revoked token to be refused",
        )
        _answers_as_today(
            lambda time: query(time, connection), asked, nonce, _PAST_RECORD_TIMES, _record_ids
        )


@pytest.mark.parametrize("scope", ["own_user", "own_session"])
def test_past_time_record_query_narrowed_token(control_plane_url, ch_client, scope: str) -> None:
    """A token narrowed to one user's rows, or to one session's, is refused the query of
    typed records, which cannot keep its answer inside that scope. A time field changes
    nothing: the refusal is the one its query with no time field gets, with a record of
    its own user and one of another in the namespace."""
    from server.auth.jwt import mint_token

    org, ns, nonce = unique_org("leak-records"), "records-a", _canary()
    _record_then(ch_client, org, ns, f"{nonce} of u-2", "u-2")
    asked = _record_then(ch_client, org, ns, f"{nonce} of u-1", "u-1")
    whole = _record_query(
        control_plane_url, _reader_token(org, [ns], "viewer"), org, ns, {"known_as_of": asked}
    )
    assert whole.status_code == 200 and whole.text.count(nonce) == 2, whole.text
    narrowed = mint_token(
        subject=f"sa:past-{uuid.uuid4().hex[:6]}",
        org=org,
        namespaces=[ns],
        roles=["writer"],
        ttl_seconds=900,
        is_service_account=True,
        read_scope=scope,
        read_user_id="u-1",
    )
    assert _record_query(control_plane_url, narrowed, org, ns, {}).status_code == 403
    _answers_as_today(
        lambda time: _record_query(control_plane_url, narrowed, org, ns, time),
        asked,
        nonce,
        _PAST_RECORD_TIMES,
        _record_ids,
    )


def _definitions(
    base: str, token: str, org: str, namespace: str, time: dict[str, str]
) -> httpx.Response:
    body = {"org": org, "namespace": namespace}
    return _post(base, token, "memory.definitions.list", {**body, **time})


def test_past_time_definitions_other_namespace(control_plane_url, ch_client) -> None:
    """An administrator of a namespace lists its shared definition at another time; an
    administrator of another namespace or another org lists none of it, and is answered
    as its list with no time field is."""
    org, ns, nonce = unique_org("leak-definitions"), "definitions-a", _canary()
    asked = _definition_then(ch_client, org, ns, nonce)
    own = _definitions(
        control_plane_url, _reader_token(org, [ns], "admin"), org, ns, {"known_as_of": asked}
    )
    assert own.status_code == 200 and nonce in own.text, own.text
    callers = {
        "another namespace's admin": _reader_token(org, ["definitions-b"], "admin"),
        "another org's admin": _reader_token(f"{org}-other", ["*"], "admin"),
    }
    for who, token in callers.items():
        refused = _definitions(control_plane_url, token, org, ns, {})
        assert refused.status_code in {403, 404}, (who, refused.text)
        _answers_as_today(
            lambda time, token=token: _definitions(control_plane_url, token, org, ns, time),
            asked,
            nonce,
            ("known_as_of",),
            _definition_list,
        )


@pytest.mark.parametrize("role", ["viewer", "writer"])
def test_past_time_definitions_non_admin(control_plane_url, ch_client, role: str) -> None:
    """The list of shared definitions is an administrator's read. A viewer or a writer
    of the namespace is refused it at another time as with no time field."""
    org, ns, nonce = unique_org("leak-definitions"), "definitions-a", _canary()
    asked = _definition_then(ch_client, org, ns, nonce)
    token = _reader_token(org, [ns], role)
    assert _definitions(control_plane_url, token, org, ns, {}).status_code == 403
    _answers_as_today(
        lambda time: _definitions(control_plane_url, token, org, ns, time),
        asked,
        nonce,
        ("known_as_of",),
        _definition_list,
    )


def test_a_viewer_a_writer_and_an_admin_of_another_namespace_get_no_plan(
    control_plane_url, mint_test_token
) -> None:
    """`curator.opinions_request` is a namespace administrator's, on the whole
    namespace. A viewer, a writer, an administrator of another namespace and an
    administrator whose token reads one user's rows are refused the plan and the
    request, and no answer names the proposal's key. The other namespace's administrator
    asking in its own namespace about the proposal's id is answered as for a missing id:
    `not_pending` with no key, or a refusal that names a prerequisite and no row."""
    org, ns, other = unique_org("leak-opinions"), "opinions-a", "opinions-b"
    nonce = _canary()
    admin = _reader_token(org, [ns], "admin")
    wrote = _past_own_pace(
        control_plane_url,
        admin,
        "memory.set",
        {
            "org": org,
            "namespace": ns,
            "agent": "a",
            "memory_key": f"canary_{nonce}",
            "value": f"The canary {nonce} sings at noon",
            "proposed": True,
        },
    )
    assert wrote.status_code == 200 and wrote.json()["status"] == "proposed", wrote.text
    memory_id = str(wrote.json()["memory_id"])
    op, body = "curator.opinions_request", {"org": org, "namespace": ns, "memory_ids": [memory_id]}
    elsewhere = _reader_token(org, [other], "admin")
    callers = {
        "a viewer": _reader_token(org, [ns], "viewer"),
        "a writer": _reader_token(org, [ns], "writer"),
        "another namespace's admin": elsewhere,
        "an admin narrowed to one user": mint_test_token(
            org=org,
            namespaces=[ns],
            roles=["admin"],
            subject="narrowed-admin",
            read_scope="own_user",
            read_user_id="u1",
        ),
    }
    for who, token in callers.items():
        for dry_run in (True, False):
            refused = _past_own_pace(control_plane_url, token, op, {**body, "dry_run": dry_run})
            assert refused.status_code == 403, (who, dry_run, refused.text)
            assert refused.json()["detail"]["code"] == "AUTH_INSUFFICIENT", (who, refused.text)
            assert nonce not in refused.text, (who, refused.text)
    # The namespace's own administrator is admitted: the plan, or the prerequisite the
    # deployment lacks.
    own = _past_own_pace(control_plane_url, admin, op, body)
    assert own.status_code in {200, 409}, own.text
    # In its own namespace the other administrator names the id of a row it cannot read.
    asked = _past_own_pace(
        control_plane_url,
        elsewhere,
        op,
        {"org": org, "namespace": other, "memory_ids": [memory_id]},
    )
    assert nonce not in asked.text, asked.text
    if asked.status_code == 200:
        answer = asked.json()
        assert answer["asked"] == [], answer
        assert answer["passed_over"] == [
            {
                "memory_id": memory_id,
                "memory_key": "",
                "code": "not_pending",
                "title": "Not a pending proposal of this namespace",
            }
        ], answer
    else:
        assert asked.status_code == 409, asked.text
        detail = asked.json()["detail"]
        assert detail["code"] == "PRECONDITION_FAILED" and detail["gate"], detail
        assert "request_id" not in detail, detail


def test_a_route_the_review_rule_refuses_tells_another_tenants_service_account_nothing(
    control_plane_url, mint_test_token
) -> None:
    """Namespace V requires independent review. A service account that administers
    namespace X calls each op the rule refuses at the op itself, addressed at V. Fails
    when an answer differs from the answer for a namespace with no rule, or for one
    that does not exist: the refusal would tell a caller with no role that the rule is
    on."""
    org = unique_org("leak-review")
    ns_v, ns_plain, ns_x, absent = (
        f"{name}-{uuid.uuid4().hex[:6]}" for name in ("victim", "plain", "attacker", "absent")
    )
    owned = [ns_v, ns_plain]
    # A person: only a signed-in person turns the review rule on.
    owner = mint_test_token(
        org=org,
        namespaces=owned,
        roles=["admin", "writer"],
        subject="vic",
        is_service_account=False,
    )
    own_bot = mint_test_token(
        org=org, namespaces=owned, roles=["admin"], subject="vic-bot", is_service_account=True
    )
    bot = mint_test_token(
        org=org, namespaces=[ns_x], roles=["admin"], subject="mal-bot", is_service_account=True
    )
    for ns in (*owned, ns_x):
        token = bot if ns == ns_x else owner
        registered = {"org": org, "namespace": ns, "owner_email": "owner@loom.test"}
        if ns == ns_v:
            registered["review_policy"] = "independent"
        r = _post(control_plane_url, token, "namespace.register", registered)
        assert r.status_code == 200, r.text
    guide = {"content": "Keys are `facts/<topic>`.", "expected_revision": 0}

    def _own_save() -> httpx.Response:
        body = {"org": org, "namespace": ns_v, **guide}
        return _post(control_plane_url, own_bot, "namespace.guide_set", body)

    # The rule is on: the namespace's own service account is refused in its words.
    refused = wait_until(
        lambda: (r := _own_save()).status_code == 403 and r,
        max_wait=15,
        description="the rule to be read as on",
    )
    assert refused.json()["detail"]["reason"] == "review_required", refused.text

    snapshot = _post(control_plane_url, bot, "namespace.snapshot", {"org": org, "namespace": ns_x})
    assert snapshot.status_code == 200, snapshot.text
    as_of = (datetime.now(UTC) - timedelta(seconds=5)).isoformat()
    routes: dict[str, dict[str, Any]] = {
        "memory.promote": {"agent": "a", "memory_key": "style"},
        "learnings.review": {"candidate_id": str(uuid.uuid4()), "decision": "promote"},
        "conflicts.resolve": {"memory_id": str(uuid.uuid4()), "decision": "revise"},
        "namespace.guide_set": guide,
        "namespace.rollback": {"as_of": as_of, "dry_run": True},
        "memory.consolidate": {"agent": "a", "dry_run": True},
        "namespace.restore": {"payload": snapshot.json()},
    }

    def _answer(op: str, namespace: str) -> tuple[int, str, str, str]:
        field = "target_namespace" if op == "namespace.restore" else "namespace"
        body = {"org": org, field: namespace, **routes[op]}
        r = _past_own_pace(control_plane_url, bot, op, body)
        assert "review_required" not in r.text and "independent review" not in r.text, (op, r.text)
        if r.status_code == 200:
            return 200, "", "", ""
        detail = r.json()["detail"]
        detail = detail if isinstance(detail, dict) else {"message": str(detail)}
        message = str(detail.get("message", "")).replace(namespace, "<namespace>")
        return r.status_code, str(detail.get("code", "")), str(detail.get("reason", "")), message

    for op in routes:
        there = _answer(op, ns_v)
        assert there[0] in {403, 404}, (op, there)
        assert there == _answer(op, ns_plain), op
        if op != "namespace.restore":  # a restore creates a target that does not exist
            assert there == _answer(op, absent), op
    kept = _post(control_plane_url, owner, "namespace.guide_get", {"org": org, "namespace": ns_v})
    assert kept.status_code == 200 and kept.json()["revision"] == 0, kept.text


_SQL_ACCESS = "insights.sql_access"
_NO_SQL_USERS = pytest.mark.lite_differs(
    "SQL access runs as separate ClickHouse users, which chDB does not have"
)


@contextlib.contextmanager
def _sql_user(org: str, *namespaces: str) -> typing.Iterator[str]:
    """A SQL user `loom sql-access` granted the runs view on `namespaces` of `org`,
    revoked and dropped when the block ends. Its name is a nonce."""
    from server.cli.sql_access import _login_check
    from server.insights.app import sql_access
    from server.insights.domain.sql_surface import Scope

    user = f"it_sqlleak_{uuid.uuid4().hex[:10]}"
    scope = Scope(org, namespaces)
    try:
        _in_process.run(
            lambda: sql_access.grant(user, scope, login_check=_login_check, views=("runs",))
        )
        yield user
    finally:
        _in_process.run(lambda: sql_access.revoke(user))


def _sql_users(r: httpx.Response) -> list[str | None]:
    """The users listed for a grant these cases make. A grant of the whole deployment
    is left out: a test beside these holds one for a moment, and it covers every namespace."""
    assert r.status_code == 200, r.text[:300]
    return [g["user"] for g in r.json()["grants"] if g["scope"] != "deployment"]


@_NO_SQL_USERS
def test_sql_access_reads_nothing_for_another_organisation(
    control_plane_url, mint_test_token
) -> None:
    """Fails when a token of another organisation is told anything of a namespace's SQL
    grants, or when a namespace of the same name in that organisation lists them."""
    org, other_org = unique_org("leak-sql"), unique_org("leak-sql-other")
    ns = f"home-{uuid.uuid4().hex[:6]}"
    at = {"org": org, "namespace": ns}
    owner = mint_test_token(org=org, namespaces=[ns], roles=["admin"], subject="alice")
    stranger = mint_test_token(org=other_org, namespaces=["*"], roles=["admin"], subject="mal")
    with _sql_user(org, ns) as user:
        # Positive control: the namespace's administrator reads the grant.
        assert _sql_users(_post(control_plane_url, owner, _SQL_ACCESS, at)) == [user]
        crossed = _post(control_plane_url, stranger, _SQL_ACCESS, at)
        assert crossed.status_code == 403, crossed.text[:300]
        assert user not in crossed.text and "runs" not in crossed.text
        theirs = _post(
            control_plane_url, stranger, _SQL_ACCESS, {"org": other_org, "namespace": ns}
        )
        assert user not in _sql_users(theirs) and user not in theirs.text


@_NO_SQL_USERS
def test_sql_access_names_no_user_to_a_member_who_is_not_an_administrator(
    control_plane_url, mint_test_token
) -> None:
    """Fails when a viewer or a writer of the namespace is told a SQL user's name, or
    when a caller with no role on it is told more than for a namespace that does not
    exist."""
    org = unique_org("leak-sql-name")
    ns = f"home-{uuid.uuid4().hex[:6]}"
    at = {"org": org, "namespace": ns}
    owner = mint_test_token(org=org, namespaces=[ns], roles=["admin"], subject="alice")
    with _sql_user(org, ns) as user:
        assert _sql_users(_post(control_plane_url, owner, _SQL_ACCESS, at)) == [user]
        for role in ("viewer", "writer"):
            member = mint_test_token(org=org, namespaces=[ns], roles=[role], subject="carol")
            read = _post(control_plane_url, member, _SQL_ACCESS, at)
            assert user not in read.text, role
            # The grant is there, with what it reads and no name.
            assert None in _sql_users(read), role
            assert ["runs"] in [g["views"] for g in read.json()["grants"]], role
        outsider = mint_test_token(org=org, namespaces=[f"{ns}-b"], roles=["admin"], subject="bob")
        refused = _post(control_plane_url, outsider, _SQL_ACCESS, at)
        absent = _post(
            control_plane_url, outsider, _SQL_ACCESS, {"org": org, "namespace": f"{ns}-none"}
        )
        assert refused.status_code == absent.status_code == 403, refused.text[:300]
        assert refused.json()["detail"]["code"] == absent.json()["detail"]["code"]
        assert user not in refused.text and "runs" not in refused.text


@_NO_SQL_USERS
def test_sql_access_never_lists_a_users_other_namespaces(
    control_plane_url, mint_test_token
) -> None:
    """A SQL user granted two namespaces. Fails when the answer for one carries the
    other's name anywhere, to its administrator or to a member."""
    org = unique_org("leak-sql-other-ns")
    ns_a, ns_b = (f"{name}-{uuid.uuid4().hex[:8]}" for name in ("first", "second"))
    with _sql_user(org, ns_a, ns_b) as user:
        for asked, other in ((ns_a, ns_b), (ns_b, ns_a)):
            at = {"org": org, "namespace": asked}
            for role in ("admin", "viewer"):
                token = mint_test_token(org=org, namespaces=[asked], roles=[role], subject="al")
                read = _post(control_plane_url, token, _SQL_ACCESS, at)
                # Positive control: the grant is listed, by name to the administrator.
                assert (user if role == "admin" else None) in _sql_users(read), (asked, role)
                assert other not in read.text, (asked, role)


def test_an_admin_minted_token_reads_none_of_the_admins_sessions(control_plane_url: str) -> None:
    """A token an admin mints for a shared bot carries the admin as `creator`, but it is not
    the admin: in a shared namespace with recording off it reads only the sessions it wrote,
    never the admin's. Recording on reads both (the positive control)."""
    from server.auth.jwt import mint_token

    nonce = _canary()
    org, ns = unique_org("leak-admin-minted"), f"team-{nonce}"
    admin_subject = f"admin-{nonce}@example.com"
    common = {"org": org, "namespaces": [ns], "ttl_seconds": 900}
    admin = mint_token(subject=admin_subject, roles=["admin"], is_service_account=False, **common)
    bot = mint_token(subject=f"sa:ci-{nonce}", roles=["writer"], creator=admin_subject, **common)
    scope = {"org": org, "namespace": ns}

    def ok(token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
        r = _post(control_plane_url, token, op, {**scope, **body})
        assert r.status_code == 200, (op, r.status_code, r.text[:300])
        return dict(r.json())

    ok(admin, "namespace.register", {"owner_email": admin_subject})
    ok(admin, "conversation.set_logging", {"enabled": True})
    for token, thread in ((admin, f"admin-{nonce}"), (bot, f"bot-{nonce}")):
        turn = {"agent": "a", "thread_id": thread, "role": "user"}
        ok(token, "conversation.append", {**turn, "content": f"release checklist {nonce}"})

    def found(token: str) -> set[str]:
        body = {"agent": "*", "query": f"release checklist {nonce}", "top_k": 20}
        return {h["thread_id"] for h in ok(token, "conversation.search", body)["hits"]}

    def messages(token: str, thread: str) -> int:
        body = {"agent": "*", "thread_id": thread, "include_messages": True}
        return len(ok(token, "conversation.get", body)["messages"])

    both = {f"admin-{nonce}", f"bot-{nonce}"}
    wait_until(lambda: found(bot) == both, description="the bot reads both with recording on")
    ok(admin, "conversation.set_logging", {"enabled": False})
    assert found(bot) == {f"bot-{nonce}"}
    assert messages(bot, f"admin-{nonce}") == 0
    assert messages(bot, f"bot-{nonce}") == 1


def test_a_session_erasure_in_a_restricted_namespace_shows_only_to_its_readers(
    control_plane_url: str, ch_client, mint_test_token
) -> None:
    """A session erasure names a namespace, a session and who asked for it: an org admin
    without the restricted namespace's grant neither lists it nor reads its status, while
    its requester, the namespace's admin named as the person behind their token, does both
    (the positive control)."""
    nonce = _canary()
    org, ns = unique_org("leak-session-erasure"), f"vault-{nonce}"
    admin_subject = f"admin-{nonce}@example.com"
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    ch_client.insert(
        "loom.namespaces",
        [[org, ns, admin_subject, "restricted canary", True, "private", "restricted", now, now]],
        column_names=[
            "org",
            "namespace",
            "owner_email",
            "description",
            "active",
            "visibility",
            "classification",
            "created_at",
            "updated_at",
        ],
    )
    ch_client.insert(
        "loom.namespace_grants",
        [[org, ns, admin_subject, "admin", now, admin_subject, None, 1, "active"]],
        column_names=[
            "org",
            "namespace",
            "subject",
            "role",
            "granted_at",
            "granted_by",
            "revoked_at",
            "version",
            "status",
        ],
    )
    admin = mint_test_token(
        org=org,
        namespaces=[ns],
        roles=["admin", "writer"],
        subject=admin_subject,
        is_service_account=False,
    )
    boss = mint_test_token(org=org, namespaces=["*"], roles=["org_admin"], subject=f"boss-{nonce}")
    scope = json.dumps({"namespace": ns, "session_id": f"s-{nonce}"})
    r = _post(
        control_plane_url,
        admin,
        "erasure.request",
        {
            "org": org,
            "scope_type": "session",
            "scope_value": scope,
            "requester": f"human:{admin_subject}",
        },
    )
    assert r.status_code == 200, r.text
    erasure_id = r.json()["erasure_id"]

    def sees(token: str) -> tuple[bool, bool]:
        status = _post(control_plane_url, token, "erasure.status", {"erasure_id": erasure_id})
        listed = _post(control_plane_url, token, "erasure.list", {"org": org})
        assert status.status_code == 200 and listed.status_code == 200, (status.text, listed.text)
        ids = {row["erasure_id"] for row in listed.json()["rows"]}
        return bool(status.json()["found"]), erasure_id in ids

    assert sees(admin) == (True, True)
    assert sees(boss) == (False, False)


def test_a_ref_is_never_read_in_a_namespace_the_caller_cannot_read(control_plane_url: str) -> None:
    """`conversation.get {ref}` looks a session up in the addressed namespace and the
    caller's other namespaces. A ref of a session in a namespace the caller holds no grant
    on answers `found: false` from their own namespace and 403 when they address that
    namespace, and neither answer holds its text; its writer reads it (the positive
    control)."""
    from server.auth.jwt import mint_token

    nonce = _canary()
    org = unique_org("leak-ref")
    ns_a, ns_b = f"a-{uuid.uuid4().hex[:8]}", f"b-{uuid.uuid4().hex[:8]}"

    def person(name: str, org_: str, namespaces: list[str], role: str) -> str:
        return mint_token(
            subject=f"{name}-{uuid.uuid4().hex[:6]}@example.com",
            org=org_,
            namespaces=namespaces,
            roles=[role],
            ttl_seconds=900,
            is_service_account=False,
        )

    alice = person("alice", org, [ns_a], "admin")
    bob = person("bob", org, [ns_b], "writer")
    mallory = person("mallory", f"{org}-other", ["*"], "admin")

    def call(token: str, namespace: str, op: str, body: dict[str, Any]) -> httpx.Response:
        return _post(control_plane_url, token, op, {"org": org, "namespace": namespace, **body})

    thread = f"t-{uuid.uuid4().hex[:8]}"
    turn = {"agent": "a", "thread_id": thread, "role": "user"}
    for op, body in (
        ("conversation.set_logging", {"enabled": True}),
        ("conversation.append", {**turn, "content": f"The vault phrase is {nonce}."}),
    ):
        r = call(alice, ns_a, op, body)
        assert r.status_code == 200, (op, r.text[:300])
    read = {"agent": "*", "ref": f"session:{thread}#1"}
    own = call(alice, ns_a, "conversation.get", read)
    assert own.status_code == 200 and own.json()["found"] is True and nonce in own.text
    from_own = call(bob, ns_b, "conversation.get", read)
    assert from_own.status_code == 200, from_own.text[:300]
    assert from_own.json()["found"] is False and nonce not in from_own.text
    for token in (bob, mallory):
        addressed = call(token, ns_a, "conversation.get", read)
        assert addressed.status_code == 403 and nonce not in addressed.text


def test_an_import_undo_by_another_writer_removes_nothing(
    control_plane_url: str, mint_test_token: Any, ch_client: Any
) -> None:
    """`conversation.undo_import` reaches only the caller's own turns. Another writer of
    the namespace, a person or a token, sending the importer's batch id answers zeros, as
    for a batch that never existed; a writer of another namespace or org is refused or
    answers zeros. Every turn stays live until the importer's own undo removes them."""
    org, ns = unique_org("leak-import-undo"), "desk"
    scope = {"org": org, "namespace": ns}

    def token(subject: str, *, namespaces: list[str] | None = None, **kw: Any) -> str:
        return mint_test_token(
            org=kw.pop("org", org),
            namespaces=namespaces or [ns],
            roles=kw.pop("roles", ["writer"]),
            subject=f"{subject}-{uuid.uuid4().hex[:6]}",
            **kw,
        )

    def ok(who: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
        r = _post(control_plane_url, who, op, {**scope, **body})
        assert r.status_code == 200, (op, r.text[:300])
        return dict(r.json())

    importer = token("importer")
    ok(token("owner", roles=["admin"]), "conversation.set_logging", {"enabled": True})
    batch, ts = f"imp_{uuid.uuid4().hex[:16]}", datetime.now(UTC) - timedelta(days=1)
    threads = [f"thr-{_canary()}" for _ in range(2)]
    for i, (tid, mid) in enumerate([(threads[0], "m-1"), (threads[0], "m-2"), (threads[1], "m-3")]):
        stored = ok(
            importer,
            "conversation.import",
            {
                "agent": "a",
                "thread_id": tid,
                "msg_id": mid,
                "role": "user",
                "content": f"imported turn {mid}",
                "ts": (ts + timedelta(seconds=i)).isoformat(),
                "metadata": {"import_batch": batch},
            },
        )
        assert (stored["stored"], stored["reason"]) == (True, ""), stored

    def live() -> int:
        return int(
            ch_client.query(
                "SELECT count() FROM loom.conversations WHERE org = {org:String} "
                "AND namespace = {ns:String} AND tombstoned_at IS NULL",
                parameters={"org": org, "ns": ns},
            ).result_rows[0][0]
        )

    def undo(who: str, batch_id: str, *, dry_run: bool) -> httpx.Response:
        body = {**scope, "batch_id": batch_id, "dry_run": dry_run}
        return _post(control_plane_url, who, "conversation.undo_import", body)

    nothing = {"turns_removed": 0, "threads": 0, "more": False}
    unknown = f"imp_{uuid.uuid4().hex[:16]}"
    peers = {
        "token": token("peer"),
        "person": token("person", is_service_account=False),
        "admin": token("peer-admin", roles=["admin", "writer"]),
    }
    for name, who in peers.items():
        for dry_run in (True, False):
            for batch_id in (batch, unknown):
                r = undo(who, batch_id, dry_run=dry_run)
                assert r.status_code == 200, (name, r.text[:300])
                assert {**r.json(), "batch_id": None} == {**nothing, "batch_id": None}, name
    outsiders = {
        "other namespace": token("elsewhere", namespaces=["elsewhere"]),
        "other org": token("mallory", org=f"{org}-other", namespaces=["*"]),
    }
    for name, who in outsiders.items():
        for dry_run in (True, False):
            r = undo(who, batch, dry_run=dry_run)
            assert r.status_code in _OK_STATUSES, (name, r.text[:300])
            if r.status_code == 200:
                assert {**r.json(), "batch_id": None} == {**nothing, "batch_id": None}, name
    assert live() == 3

    assert ok(importer, "conversation.undo_import", {"batch_id": batch, "dry_run": True}) == {
        "batch_id": batch,
        "turns_removed": 3,
        "threads": 2,
        "more": False,
    }
    removed = ok(importer, "conversation.undo_import", {"batch_id": batch})
    assert (removed["turns_removed"], removed["more"]) == (3, False), removed
    assert live() == 0


# ---- code.agent_use and code.agent_sessions: aggregates to every reader, sessions to ----
# ---- their owner and the repository's maintainers ----


def _hook_batch(
    base: str, token: str, org: str, ns: str, session: str, events: list[dict[str, Any]]
) -> None:
    body = {"org": org, "namespace": ns, "session_id": session, "client": "claude-code"}
    r = _post(base, token, "code.hook_events", {**body, "events": events})
    assert r.status_code == 200, r.text
    assert r.json()["recorded"] == len(events), r.text


def _hook_event(ts_ms: int, **kw: Any) -> dict[str, Any]:
    event = {
        "event_id": f"{ts_ms:012x}{uuid.uuid4().hex[:8]}",
        "ts_ms": ts_ms,
        "tool": "Read",
        "path": "src/app.py",
        "decision": "answered",
        "tokens": 400,
        "answer_tokens": 40,
    }
    return event | kw


def test_agent_use_shows_aggregates_and_only_own_sessions(
    control_plane_url: str, mint_test_token
) -> None:
    """A maintainer's and a viewer's hook events reach the viewer's report as counts,
    never as the maintainer's session, pattern or the path of a local read; the
    maintainer's session list holds every session of the scope, the viewer's only its
    own, and a token of another org reads no repository of this one."""
    org = os.environ.get("LOOM_CODE_ORG") or pytest.skip("LOOM_CODE_ORG unset: no code repo")
    ns = os.environ.get("LOOM_CODE_NAMESPACE") or pytest.skip("LOOM_CODE_NAMESPACE unset")
    admin = mint_test_token(org=org, namespaces=["*"], roles=["admin"], subject="leak-code-admin")
    listed = _post(control_plane_url, admin, "code.repos", {"org": org})
    if listed.status_code != 200 or ns not in listed.text:
        pytest.skip(f"the server lists no code namespace {ns!r}")
    canary = _canary()
    alice = mint_test_token(
        org=org, namespaces=[ns], roles=["admin", "writer"], subject=f"alice-{canary}"
    )
    # Bob is new to each run, so his list holds only this run's session.
    bob = mint_test_token(
        org=org, namespaces=[ns], roles=["viewer"], subject=f"leak-code-bob-{uuid.uuid4().hex[:8]}"
    )
    # Before the current minute: a report's window ends at the minute it is asked in.
    now = int(time.time() * 1000) - 120_000
    alice_events = [
        _hook_event(now - 3000),
        _hook_event(
            now - 2000,
            tool="Grep",
            path=f"src/{canary}",
            pattern=canary,
            decision="ran_locally",
            reason="modified",
        ),
    ]
    alice_session, bob_session = f"sess-{canary}", f"bob-{uuid.uuid4().hex[:8]}"
    _hook_batch(control_plane_url, alice, org, ns, alice_session, alice_events)
    _hook_batch(control_plane_url, bob, org, ns, bob_session, [_hook_event(now)])

    def report(token: str, **kw: Any) -> httpx.Response:
        return _post(control_plane_url, token, "code.agent_use", {"since_days": 1, **kw})

    r = report(bob, org=org, namespace=ns)
    assert r.status_code == 200, r.text
    assert canary not in r.text, f"the viewer's report shows the maintainer's call: {r.text}"
    out = r.json()
    assert out["scope"] == "repository" and out["sessions_visible"] == "own"
    claude = next(t for t in out["totals"] if t["client"] == "claude-code")
    assert claude["checked"] >= 3 and claude["answered"] >= 2, out["totals"]
    assert report(alice, org=org, namespace=ns).json()["sessions_visible"] == "all"

    def sessions(token: str, **kw: Any) -> httpx.Response:
        body = {"since_days": 1, "limit": 200, **kw}
        return _post(control_plane_url, token, "code.agent_sessions", body)

    r = sessions(bob, org=org, namespace=ns)
    assert r.status_code == 200, r.text
    assert canary not in r.text, f"the viewer's session list shows the maintainer's: {r.text}"
    bobs = r.json()
    assert bobs["visible"] == "own"
    assert [(s["session_id"], s["own"]) for s in bobs["sessions"]] == [(bob_session, True)]
    alices = sessions(alice, org=org, namespace=ns).json()
    assert alices["visible"] == "all"
    seen = {s["session_id"]: s for s in alices["sessions"]}
    assert {alice_session, bob_session} <= set(seen), alices
    assert seen[alice_session]["own"] and not seen[bob_session]["own"]
    assert seen[alice_session]["checked"] == 2 and seen[alice_session]["answered"] == 1
    carol = mint_test_token(
        org=unique_org("leak-agent-use"), namespaces=["*"], roles=["admin"], subject="carol"
    )
    for read in (report, sessions):
        for body in ({"org": org, "namespace": ns}, {}):
            r = read(carol, **body)
            assert r.status_code in (200, 403), r.text
            assert canary not in r.text and bob_session not in r.text
            if r.status_code == 200:
                out = r.json()
                assert out["empty_reason"] == "no_readable_repositories", out
                assert out.get("rows", []) == [] and out.get("sessions", []) == []


def test_session_timeline_is_shown_to_its_owner_and_maintainers_only(
    control_plane_url: str, mint_test_token
) -> None:
    """Alice's session timeline, by its id and by her run's, is read by Alice and by a
    maintainer of the repository, each beside Alice's calls that named no session. Bob, a
    writer of the same repository, gets for her session id and her run id the answer of a
    session that does not exist; his own timeline's lane holds his call that named no
    session and none of hers; a token of another org reads nothing."""
    org = os.environ.get("LOOM_CODE_ORG") or pytest.skip("LOOM_CODE_ORG unset: no code repo")
    ns = os.environ.get("LOOM_CODE_NAMESPACE") or pytest.skip("LOOM_CODE_NAMESPACE unset")
    admin = mint_test_token(org=org, namespaces=["*"], roles=["admin"], subject="leak-code-admin")
    listed = _post(control_plane_url, admin, "code.repos", {"org": org})
    if listed.status_code != 200 or ns not in listed.text:
        pytest.skip(f"the server lists no code namespace {ns!r}")
    canary, tag = _canary(), uuid.uuid4().hex[:8]
    alice = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject=f"alice-{canary}")
    maintainer = mint_test_token(
        org=org, namespaces=[ns], roles=["admin", "writer"], subject=f"leak-tl-admin-{tag}"
    )
    # Bob is new to each run, so his lane holds only this run's calls.
    bob = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject=f"leak-tl-bob-{tag}")
    alice_session, bob_session = f"sess-{tag}", f"bob-{tag}"
    started = int(time.time() * 1000) - 60_000
    path = f"src/{canary}.py"
    _hook_batch(control_plane_url, alice, org, ns, alice_session, [_hook_event(started, path=path)])
    _hook_batch(control_plane_url, bob, org, ns, bob_session, [_hook_event(started + 1000)])

    def refused_call(token: str, session: str) -> None:
        # A code call pydantic refuses still leaves its trace row: a step of its session.
        headers = {"Authorization": f"Bearer {token}"}
        if session:
            headers["X-Loom-Conversation-Id"] = session
        body = {"org": org, "namespace": ns, "query": canary, "top_k": 0}
        with httpx.Client(base_url=control_plane_url, timeout=30.0) as c:
            assert c.post("/v1/code.search", json=body, headers=headers).status_code == 422

    def timeline(token: str, **kw: Any) -> httpx.Response:
        body = {"org": org, "since_hours": 1, **kw}
        return _post(control_plane_url, token, "code.session_timeline", body)

    def whole(token: str, steps: int, **kw: Any) -> dict[str, Any]:
        """The timeline once its steps and its lane's call are written."""

        def ready() -> dict[str, Any] | None:
            r = timeline(token, **kw)
            assert r.status_code == 200, r.text
            out = dict(r.json())
            return out if len(out["steps"]) == steps and out["unattributed"] else None

        return wait_until(ready, max_wait=30.0, description=f"the timeline of {kw}")

    # The calls that name no session first, Alice's call in her session last: a call's row
    # takes its time when it is stored, which is after the call is answered.
    refused_call(bob, "")
    refused_call(alice, "")
    refused_call(alice, alice_session)
    whole(alice, 2, session_id=alice_session)
    # After the calls are stored, so each session's span holds its person's calls that
    # named none and Alice's call comes before the event that closes her session.
    ended = int(time.time() * 1000)
    _hook_batch(control_plane_url, alice, org, ns, alice_session, [_hook_event(ended, path=path)])
    _hook_batch(control_plane_url, bob, org, ns, bob_session, [_hook_event(ended)])
    run_id = f"run-{tag}"
    begun = {"org": org, "namespace": ns, "agent": "a", "goal": "replay check"}
    r = _post(
        control_plane_url,
        alice,
        "run.begin",
        {**begun, "run_id": run_id, "session_id": alice_session},
    )
    assert r.status_code == 200, r.text

    own = whole(alice, 3, session_id=alice_session)
    assert (own["own"], own["session_id"], len(own["unattributed"])) == (True, alice_session, 1)
    assert [s["kind"] for s in own["steps"]] == ["local", "code_call", "local"]
    assert own["steps"][0]["path"] == path
    by_maintainer = whole(maintainer, 3, session_id=alice_session)
    assert (by_maintainer["own"], by_maintainer["actor"]) == (False, own["actor"])
    assert len(by_maintainer["unattributed"]) == 1
    by_run = whole(maintainer, 3, run_id=run_id)
    assert by_run["session_id"] == alice_session

    mine = whole(bob, 2, session_id=bob_session)
    assert mine["own"] is True and len(mine["unattributed"]) == 1
    assert canary not in json.dumps(mine), f"Bob's timeline shows Alice's: {mine}"

    def missing(token: str, **kw: Any) -> dict[str, Any]:
        r = timeline(token, **kw)
        assert r.status_code == 200, r.text
        assert canary not in r.text, f"a hidden session's answer shows it: {r.text}"
        return dict(r.json())

    hidden = missing(bob, session_id=alice_session)
    unknown = missing(bob, session_id=f"sess-{uuid.uuid4().hex[:8]}")
    assert (hidden["empty_reason"], hidden["steps"], hidden["unattributed"]) == (
        "no_such_session",
        [],
        [],
    )
    assert {**hidden, "session_id": ""} == {**unknown, "session_id": ""}
    hidden_run = missing(bob, run_id=run_id)
    assert hidden_run == missing(bob, run_id=f"run-{uuid.uuid4().hex[:8]}")
    assert hidden_run["session_id"] == "" and alice_session not in json.dumps(hidden_run)
    # Compared with hers, Bob's own timeline lists nothing of Alice's.
    compared = missing(bob, session_id=bob_session, compare_with=alice_session)
    assert compared["compare"] is None, compared

    carol = mint_test_token(
        org=unique_org("leak-timeline"), namespaces=["*"], roles=["admin"], subject="carol"
    )
    for body in ({"org": org, "session_id": alice_session}, {"session_id": alice_session}):
        r = _post(control_plane_url, carol, "code.session_timeline", {"since_hours": 1, **body})
        assert r.status_code in (200, 403), r.text
        assert canary not in r.text
        if r.status_code == 200:
            assert r.json()["steps"] == [] and r.json()["unattributed"] == []


def test_upstream_scope(control_plane_url) -> None:
    """A token narrowed to one user's rows is told of no upstream change outside its read
    scope: memory.get names no change to an upstream row of another user, serves the
    successor another user wrote as null, and counts no other user's row at the same key
    in `also_settles_other_writers`. A whole-namespace token sees all three, so the
    narrowed answer cannot pass for an empty one."""
    from server.auth.jwt import mint_token
    from server.memory.store.lifecycle import supersede_duplicates

    org, ns = unique_org("leak-upstream"), "upstream"
    nonce = _canary()

    def token(**scope: str) -> str:
        return mint_token(
            subject=f"sa:upstream-{uuid.uuid4().hex[:6]}",
            org=org,
            namespaces=[ns],
            roles=["writer"],
            ttl_seconds=900,
            is_service_account=True,
            **scope,
        )

    writer = token()

    def call(tok: str, op: str, **body: Any) -> dict[str, Any]:
        r = _post(control_plane_url, tok, op, {"org": org, "namespace": ns, **body})
        assert r.status_code == 200, r.text
        return dict(r.json())

    def put(key: str, value: str, *, user: str = "u-1", agent: str = "a") -> dict[str, Any]:
        row = {"agent": agent, "user_id": user, "session_id": "s-1", "memory_key": key}
        return call(writer, "memory.set", **row, value=value)

    decision = "decisions/ledger"
    hidden, retired, shared = "assumption/hidden", "assumption/retired", "assumption/shared"
    successor = f"assumption/{nonce}"
    put(hidden, f"{nonce} ledger writes use advisory locks", user="u-2")
    old = put(retired, "Ledger writes take row locks.")
    put(shared, "Ledger writes run in one transaction.")
    claim = "Ledger writers lock the row first."
    put(decision, claim)
    put(decision, claim, agent="b")  # another writer's row inside the narrowed scope
    put(decision, claim, user="u-2")  # and one outside it
    for up in (hidden, retired, shared):
        call(writer, "memory.link", from_key=decision, to_key=up, relation="depends_on")
    time.sleep(1.1)  # past the second the edges were written
    put(hidden, f"{nonce} ledger writes use row locks again", user="u-2")
    put(shared, "Ledger writes run in two transactions.")
    new = put(successor, f"{nonce} ledger writes take advisory locks", user="u-2")
    victim = {"agent": "a", "user_id": "u-1", "session_id": "s-1", "memory_key": retired}
    victim |= {"memory_id": old["memory_id"], "superseded_by": new["memory_id"]}
    _in_process.run(lambda: supersede_duplicates(org, [victim], namespace=ns, strong=True))

    def changes(tok: str) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
        row = {"agent": "a", "user_id": "u-1", "session_id": "s-1", "memory_key": decision}
        got = call(tok, "memory.get", **row)
        return {c["key"]: c for c in got.get("upstream_changes", [])}, got

    whole, _ = changes(token())
    assert set(whole) == {hidden, retired, shared}, whole
    assert whole[retired]["successor"]["key"] == successor
    assert whole[shared]["also_settles_other_writers"] == 2

    narrowed, answer = changes(token(read_scope="own_user", read_user_id="u-1"))
    assert set(narrowed) == {retired, shared}, narrowed
    assert narrowed[retired]["change"] == "superseded"
    assert narrowed[retired]["successor"] is None
    assert narrowed[shared]["also_settles_other_writers"] == 1
    assert nonce not in json.dumps(answer)


@dataclasses.dataclass(frozen=True)
class _BuiltFrom:
    """A page built from a source in a namespace its reader cannot read: `both` writes
    both namespaces, `reader` writes the page's alone. The source was revised since, so
    the page holds an open source mark."""

    base: str
    org: str
    page_ns: str
    secret_ns: str
    secret_uri: str
    secret_title: str
    both: str
    reader: str

    PAGE = "kb/team-handbook.md"

    @property
    def hidden(self) -> tuple[str, str, str]:
        """What no answer to the reader may hold."""
        return self.secret_ns, self.secret_uri, self.secret_title

    def call(self, token: str, op: str, body: dict[str, Any], ns: str = "") -> httpx.Response:
        return _post(
            self.base, token, op, {"org": self.org, "namespace": ns or self.page_ns, **body}
        )

    def ok(self, token: str, op: str, body: dict[str, Any], ns: str = "") -> dict[str, Any]:
        r = self.call(token, op, body, ns)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return dict(r.json())

    def unnamed(self, r: httpx.Response) -> None:
        held = [s for s in self.hidden if s in r.text]
        assert not held, f"{r.request.url.path} names {held}: {r.text[:400]}"


@pytest.fixture
def built_from(control_plane_url: str, mint_test_token) -> _BuiltFrom:
    org, tag = unique_org("leak-built-from"), uuid.uuid4().hex[:6]
    page_ns, secret_ns = f"pages-{tag}", f"zqsecret-{tag}"
    both = mint_test_token(
        org=org, namespaces=[page_ns, secret_ns], roles=["writer"], subject="both-writer"
    )
    reader = mint_test_token(org=org, namespaces=[page_ns], roles=["writer"], subject="reader")
    s = _BuiltFrom(
        control_plane_url,
        org,
        page_ns,
        secret_ns,
        f"kb/zq-bands-{tag}.md",
        f"Zq salary bands {tag}",
        both,
        reader,
    )
    source = {"source_uri": s.secret_uri, "title": s.secret_title}
    s.ok(both, "knowledge.upsert", {**source, "content": "Bands rise 3 percent."}, secret_ns)
    s.ok(
        both,
        "knowledge.upsert",
        {
            "source_uri": s.PAGE,
            "content": "# Team handbook\n\nPay reviews happen each spring.\n",
            "derived_from": [{"namespace": secret_ns, "source_uri": s.secret_uri, "revision": 1}],
        },
    )
    s.ok(both, "knowledge.upsert", {**source, "content": "Bands rise 4 percent."}, secret_ns)
    return s


def test_unreadable_source_is_unnamed_everywhere(built_from: _BuiltFrom) -> None:
    """AC 34: the reader of a page built from a source they cannot read is told the
    source changed, by its state alone, on `knowledge.get` (its `derived_from`, the source
    mark's parts and note), `knowledge.inspect`, a search hit and the answer of a write of
    the page; no answer holds the source's namespace, address or title."""
    s = built_from
    # Positive control: the writer of both namespaces is told the source by name.
    (named,) = s.ok(s.both, "knowledge.get", {"source_uri": s.PAGE})["derived_from"]
    assert (named["source_uri"], named["state"]) == (s.secret_uri, "revised"), named

    got = s.call(s.reader, "knowledge.get", {"source_uri": s.PAGE})
    s.unnamed(got)
    unshown = {"namespace": "", "source_uri": "", "title": "", "revision": 0, "revision_now": 0}
    assert got.json()["derived_from"] == [{"readable": False, "state": "revised", **unshown}]
    (mark,) = [m for m in got.json()["stale_sections"] if m["cause"] == "source"]
    assert [p["source"]["readable"] for p in mark["parts"]] == [False]
    assert "a source you cannot read changed since this page was built" in mark["note"]

    inspected = s.call(s.reader, "knowledge.inspect", {"source_uri": s.PAGE})
    s.unnamed(inspected)
    (listed,) = inspected.json()["listed"]
    assert [d["readable"] for d in listed["derived_from"]] == [False]

    search = {"query": "Team handbook pay reviews each spring", "top_k": 10}
    found = s.call(s.reader, "knowledge.search", search)
    s.unnamed(found)
    hit = next(h for h in found.json()["results"] if h["source_uri"] == s.PAGE)
    assert [c["readable"] for c in hit["derived_from_changes"]] == [False]

    text = "# Team handbook\n\nPay reviews happen each autumn.\n"
    s.unnamed(s.call(s.reader, "knowledge.upsert", {"source_uri": s.PAGE, "content": text}))


def test_derived_into_lists_readable_dependants_only(built_from: _BuiltFrom) -> None:
    """A source the reader reads, built into one page they read and one in a namespace
    they cannot: `derived_into` lists the first alone, and does not count the other."""
    s = built_from
    source = "kb/policy.md"
    s.ok(s.both, "knowledge.upsert", {"source_uri": source, "content": "Reviews each spring."})
    built = {"derived_from": [{"namespace": s.page_ns, "source_uri": source, "revision": 1}]}
    s.ok(s.both, "knowledge.upsert", {"source_uri": "kb/open.md", "content": "One.", **built})
    hidden_page = {"source_uri": s.secret_uri, "content": "Two.", **built}
    s.ok(s.both, "knowledge.upsert", hidden_page, s.secret_ns)

    # Positive control: the writer of both namespaces is told both pages.
    (whole,) = s.ok(s.both, "knowledge.inspect", {"source_uri": source})["listed"]
    assert len(whole["derived_into"]) == 2, whole["derived_into"]
    r = s.call(s.reader, "knowledge.inspect", {"source_uri": source})
    s.unnamed(r)
    (doc,) = r.json()["listed"]
    assert [(d["namespace"], d["source_uri"]) for d in doc["derived_into"]] == [
        (s.page_ns, "kb/open.md")
    ]
    assert doc["derived_into_more"] is False


def test_confirm_seen_source_unreadable_reveals_nothing(built_from: _BuiltFrom) -> None:
    """A confirm naming a source the caller cannot read is refused before any part is
    looked up: the same 403 for the page's real source and for an address nothing holds,
    naming neither, and the mark stays open."""
    s = built_from

    def confirm(uri: str) -> httpx.Response:
        seen = {"namespace": s.secret_ns, "source_uri": uri, "revision": 2}
        body = {"source_uri": s.PAGE, "confirm": [{"section": "", "seen_source": seen}]}
        return s.call(s.reader, "knowledge.update_metadata", {**body, "note": "still holds"})

    real, missing = confirm(s.secret_uri), confirm("kb/never-written.md")
    assert real.status_code == 403, real.text[:400]
    assert real.json()["detail"]["reason"] == "cannot_read_change", real.text[:400]
    assert real.json() == missing.json()
    held = [x for x in (s.secret_uri, s.secret_title) if x in real.text]
    assert not held, f"the refusal names {held}"
    marks = s.ok(s.both, "knowledge.get", {"source_uri": s.PAGE})["stale_sections"]
    assert [m["cause"] for m in marks] == ["source"]


# ---- a token scoped to namespaces, on the listings that scope themselves ----


def _mapped_token(
    org: str,
    subject: str,
    ns_roles: dict[str, str],
    *,
    namespaces: list[str] | None = None,
    roles: list[str] | None = None,
) -> str:
    """A service account's token that carries a role per namespace (`mint_test_token`
    takes no map); its claim names the map's namespaces unless `namespaces` is given."""
    from server.auth.jwt import mint_token

    return mint_token(
        subject=subject,
        org=org,
        namespaces=namespaces or list(ns_roles),
        roles=roles or [],
        ns_roles=ns_roles,
        ttl_seconds=600,
    )


def test_a_token_scoped_to_namespaces_reads_only_their_audit_rows(
    control_plane_url: str, mint_test_token
) -> None:
    """`audit.list` answers a token scoped to namespace B with B's rows, named or not,
    and answers a namespace the map does not name as it answers one that does not exist:
    also when the token's subject holds a grant there, and when the token carries a flat
    `org_admin` role and a `*` claim beside the map."""
    org, nonce, tag = unique_org("leak-map-audit"), _canary(), uuid.uuid4().hex[:6]
    ns_a, ns_b, bot = f"vault-{nonce}", f"plain-{tag}", f"bot-{tag}"
    owner = mint_test_token(
        org=org, namespaces=[ns_a, ns_b], roles=["admin", "writer"], subject=f"owner-{tag}"
    )

    def ok(op: str, payload: dict[str, Any]) -> None:
        r = _past_own_pace(control_plane_url, owner, op, {"org": org, **payload})
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"

    # An audited pair in each namespace.
    for ns, key in ((ns_a, f"key-{nonce}"), (ns_b, "key")):
        row = {"namespace": ns, "agent": "a", "memory_key": key}
        ok("memory.set", {**row, "value": "v", "memory_type": "semantic"})
        ok("memory.delete", row)
    ok("grants.create", {"namespace": ns_a, "subject": bot, "role": "viewer"})

    def page(token: str, **named: str) -> httpx.Response:
        return _past_own_pace(control_plane_url, token, "audit.list", {"org": org, **named})

    def rows_of(token: str, namespace: str) -> list[dict[str, Any]]:
        r = page(token, namespace=namespace)
        assert r.status_code == 200, r.text[:300]
        return [row for row in r.json()["rows"] if row["namespace"] == namespace]

    # Positive controls: both namespaces hold rows, and the bot's grant on A is live, so
    # a flat token of the bot reads A's rows through it.
    def holds_rows(token: str, namespace: str, what: str) -> None:
        wait_until(lambda: rows_of(token, namespace), interval=0.5, description=what)

    for ns in (ns_a, ns_b):
        holds_rows(owner, ns, f"the owner to read the rows of {ns}")
    flat = mint_test_token(org=org, namespaces=[ns_b], roles=["viewer"], subject=bot)
    holds_rows(flat, ns_a, "a flat token of the bot to read A through its grant")

    def only_b(r: httpx.Response) -> None:
        assert r.status_code == 200, r.text[:300]
        assert nonce not in r.text, f"a token scoped to B reads A: {r.text[:300]}"
        namespaces = {row["namespace"] for row in r.json()["rows"]}
        assert namespaces == {ns_b}, namespaces

    def empty(r: httpx.Response, unknown: httpx.Response) -> None:
        assert r.status_code == unknown.status_code == 200, r.text[:300]
        assert nonce not in r.text, f"a token scoped to B reads A: {r.text[:300]}"
        assert r.json() == unknown.json()
        assert r.json()["rows"] == [] and r.json()["next_cursor"] is None

    mapped = _mapped_token(org, bot, {ns_b: "viewer"})
    only_b(page(mapped, namespace=ns_b))
    only_b(page(mapped))
    empty(page(mapped, namespace=ns_a), page(mapped, namespace=f"none-{tag}"))

    # A flat `org_admin` role and a `*` claim beside the map read no more than the map.
    admin = _mapped_token(org, bot, {ns_b: "viewer"}, namespaces=["*", ns_b], roles=["org_admin"])
    only_b(page(admin))
    empty(page(admin, namespace=ns_a), page(admin, namespace=f"none-{tag}"))

    # The same map on a token of another org reads nothing of this one.
    foreign = _mapped_token(unique_org("leak-map-audit"), bot, {ns_b: "viewer"})
    for named in ({}, {"namespace": ns_b}, {"namespace": ns_a}):
        r = page(foreign, **named)
        assert r.status_code == 403, r.text[:300]
        assert r.json()["detail"]["code"] == "AUTH_INSUFFICIENT", r.text[:300]
        assert nonce not in r.text


def test_a_token_scoped_to_namespaces_lists_only_their_erasures(
    control_plane_url: str, mint_test_token
) -> None:
    """`erasure.list` answers a token scoped to namespace C with C's erasure, and a token
    scoped to another namespace with none, as `erasure.status` answers each by id."""
    org, nonce, tag = unique_org("leak-map-erasure"), _canary(), uuid.uuid4().hex[:6]
    ns_c, ns_b, admin = f"empty-{tag}", f"other-{tag}", f"owner-{tag}"
    owner = mint_test_token(org=org, namespaces=[ns_c], roles=["admin", "writer"], subject=admin)
    # `erasure.request` asks for an admin grant on the namespace, not the flat role.
    grant = {"namespace": ns_c, "subject": admin, "role": "admin", "granted_by": admin}
    r = _post(control_plane_url, owner, "grants.create", {"org": org, **grant})
    assert r.status_code == 200, r.text[:300]
    scope = {"scope_type": "namespace", "scope_value": ns_c}
    r = _post(
        control_plane_url,
        owner,
        "erasure.request",
        {"org": org, **scope, "requester": f"{nonce}@canary.invalid"},
    )
    assert r.status_code == 200, r.text[:300]
    erasure_id = str(r.json()["erasure_id"])

    def listed(token: str) -> httpx.Response:
        r = _past_own_pace(control_plane_url, token, "erasure.list", {"org": org})
        assert r.status_code == 200, r.text[:300]
        return r

    def status(token: str) -> httpx.Response:
        r = _post(control_plane_url, token, "erasure.status", {"erasure_id": erasure_id})
        assert r.status_code == 200, r.text[:300]
        return r

    # Positive control: a token scoped to C lists the erasure and reads it by id.
    reads_c = _mapped_token(org, f"bot-c-{tag}", {ns_c: "viewer"})

    def lists_it() -> bool:
        r = listed(reads_c)
        return nonce in r.text and erasure_id in {row["erasure_id"] for row in r.json()["rows"]}

    wait_until(lists_it, interval=0.5, description="a token scoped to C to list C's erasure")
    assert status(reads_c).json()["found"] is True

    reads_b = _mapped_token(org, f"bot-b-{tag}", {ns_b: "viewer"})
    r = listed(reads_b)
    assert r.json()["rows"] == [] and r.json()["next_cursor"] is None, r.text[:300]
    assert erasure_id not in r.text and nonce not in r.text
    r = status(reads_b)
    assert r.json()["found"] is False and nonce not in r.text, r.text[:300]


def test_a_token_scoped_to_namespaces_lists_no_user_erasure_and_no_other_requesters_session(
    control_plane_url: str, mint_test_token
) -> None:
    """`erasure.list` answers a token scoped to a namespace with the session erasures its
    own identity asked for there: never a `user_id` erasure, and never a session erasure
    another requester asked for in the same namespace, whatever flat role and claim the
    token carries beside its map. An org admin lists all three."""
    org, nonce, tag = unique_org("leak-map-erasure-kinds"), _canary(), uuid.uuid4().hex[:6]
    ns, bot = f"team-{tag}", f"bot-{tag}"
    boss = mint_test_token(org=org, namespaces=["*"], roles=["org_admin"], subject=f"boss-{tag}")

    def request(scope_type: str, scope_value: str, requester: str) -> str:
        scope = {"scope_type": scope_type, "scope_value": scope_value, "requester": requester}
        r = _past_own_pace(control_plane_url, boss, "erasure.request", {"org": org, **scope})
        assert r.status_code == 200, r.text[:300]
        return str(r.json()["erasure_id"])

    def session(session_id: str) -> str:
        return json.dumps({"namespace": ns, "session_id": session_id})

    # The bot's token is a service account's, so the requester it lists is `process:<bot>`.
    own = request("session", session(f"s-own-{tag}"), f"process:{bot}")
    theirs = request("session", session(f"s-{nonce}"), f"human:other-{nonce}")
    user = request("user_id", f"user-{nonce}", f"{nonce}@canary.invalid")

    def listed(token: str) -> httpx.Response:
        r = _past_own_pace(control_plane_url, token, "erasure.list", {"org": org})
        assert r.status_code == 200, r.text[:300]
        return r

    def ids(r: httpx.Response) -> set[str]:
        return {row["erasure_id"] for row in r.json()["rows"]}

    # Positive controls: the three erasures are listed to the org admin, and the bot's own
    # session erasure to a token scoped to its namespace.
    wait_until(
        lambda: {own, theirs, user} <= ids(listed(boss)),
        interval=0.5,
        description="the org admin to list the three erasures",
    )
    mapped = _mapped_token(org, bot, {ns: "viewer"})
    wait_until(
        lambda: own in ids(listed(mapped)),
        interval=0.5,
        description="a token scoped to the namespace to list its own session erasure",
    )

    admin = _mapped_token(org, bot, {ns: "admin"}, namespaces=["*", ns], roles=["org_admin"])
    for token in (mapped, admin):
        r = listed(token)
        assert ids(r) == {own}, r.text[:300]
        assert nonce not in r.text, f"a token scoped to a namespace lists another's: {r.text[:300]}"


@pytest.mark.usefixtures("ch_target_required", "reference_extractor")
async def test_hidden_text_filters_and_counts(control_plane_url, mint_test_token) -> None:
    """Neither the hidden-text filters of `knowledge.list` nor the samples of
    `knowledge.inspect` name another namespace's document. Fails when any of Bob's
    answers names Ann's document."""
    from tests.integration._hidden_docx import ingest

    org, nonce, tag = unique_org("hidden-text-leak"), _canary(), uuid.uuid4().hex[:6]
    ns_a, ns_b = f"ann-{tag}", f"bob-{tag}"
    uri = f"policies/{nonce}.docx"  # a refusal may name the namespace asked, never this
    ann = mint_test_token(
        org=org, namespaces=[ns_a], subject=f"ann-{tag}", is_service_account=False
    )
    bob = mint_test_token(
        org=org,
        namespaces=[ns_b],
        roles=["viewer"],
        subject=f"bob-{tag}",
        is_service_account=False,
    )
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await ingest(c, org, ns_a, uri, ann)
    filters = ({"holds_hidden_text": True}, {"hidden_not_checked": True})

    # The control: Ann's own reads find her document.
    mine = {"org": org, "namespace": ns_a}
    held = _past_own_pace(control_plane_url, ann, "knowledge.list", {**mine, **filters[0]})
    assert [r["source_uri"] for r in held.json()["rows"]] == [uri], held.text[:300]
    seen = _past_own_pace(control_plane_url, ann, "knowledge.inspect", mine)
    assert uri in json.dumps(seen.json()["hidden_text"]), seen.text[:300]

    theirs = {"org": org, "namespace": ns_b}
    for body in filters:
        r = _past_own_pace(control_plane_url, bob, "knowledge.list", {**theirs, **body})
        assert r.status_code == 200 and r.json()["rows"] == [], r.text[:300]
        named = _past_own_pace(
            control_plane_url, bob, "knowledge.list", {**theirs, **body, "namespaces": [ns_a]}
        )
        assert named.status_code in (403, 404) and nonce not in named.text, named.text[:300]
        r = _past_own_pace(control_plane_url, bob, "knowledge.list", {**mine, **body})
        assert r.status_code in (403, 404) and nonce not in r.text, r.text[:300]
    inspected = _past_own_pace(control_plane_url, bob, "knowledge.inspect", theirs)
    assert inspected.status_code == 200, inspected.text[:300]
    assert nonce not in inspected.text
    hidden = inspected.json()["hidden_text"]
    assert (hidden["holding"], hidden["by_reason"]) == (0, []), hidden
    r = _past_own_pace(control_plane_url, bob, "knowledge.inspect", mine)
    assert r.status_code in (403, 404) and nonce not in r.text, r.text[:300]


@dataclasses.dataclass
class _HeldDraft:
    """A namespace under Agent drafts holding an agent's draft whose text carries
    `canary`, with the people who reach it and those who do not."""

    org: str
    ns_a: str
    ns_b: str
    uri: str
    draft_id: str
    sha: str
    canary: str
    tokens: dict[str, str]


def _held_draft(base: str, mint_test_token: Any) -> _HeldDraft:
    """A fresh org whose namespace A holds an agent's open draft of a published document:
    its admin (a person) turns Agent drafts on and publishes the document, and its agent
    (a service account) writes the canary over it."""
    org = unique_org("leak-drafts")
    ns_a, ns_b = f"drafts-a-{uuid.uuid4().hex[:6]}", f"drafts-b-{uuid.uuid4().hex[:6]}"

    def person(subject: str, namespaces: list[str], roles: list[str]) -> str:
        return mint_test_token(
            org=org, namespaces=namespaces, roles=roles, subject=subject, is_service_account=False
        )

    tokens = {
        "a_person": person("ana@example.com", [ns_a], ["admin", "writer"]),
        "a_agent": mint_test_token(org=org, namespaces=[ns_a], roles=["writer"], subject="ci-bot"),
        "a_viewer": person("val@example.com", [ns_a], ["viewer"]),
        "b_person": person("ben@example.com", [ns_b], ["admin", "writer"]),
        "other_org": mint_test_token(
            org=f"{org}-other", namespaces=["*"], roles=["admin", "writer"], subject="mallory"
        ),
    }
    a = {"org": org, "namespace": ns_a}
    r = _post(
        base,
        tokens["a_person"],
        "namespace.register",
        {**a, "owner_email": "ana@example.com", "document_review": "agent_drafts"},
    )
    assert r.status_code == 200, r.text
    uri, canary = "runbooks/deploy.md", _canary()
    doc = {**a, "source_uri": uri, "title": "Deploy", "content": "# Deploy\n\nRoll it.\n"}
    r = _post(base, tokens["a_person"], "knowledge.upsert", doc)
    assert r.status_code == 200 and r.json()["outcome"] == "published", r.text
    edit = {**doc, "content": f"# Deploy\n\nRoll it with {canary}.\n", "expected_revision": 1}
    r = _post(base, tokens["a_agent"], "knowledge.upsert", edit)
    assert r.status_code == 200 and r.json()["outcome"] == "draft", r.text
    out = r.json()
    return _HeldDraft(org, ns_a, ns_b, uri, out["draft_id"], out["content_sha256"], canary, tokens)


def test_drafts_reach_no_viewer_and_no_other_namespace(control_plane_url, mint_test_token) -> None:
    """An agent's draft is read by the writers of its namespace only: a viewer of it gets
    the live revision with no draft and lists none, a writer of another namespace is
    refused namespace A and finds nothing under the draft's id in their own, and a token
    of another org reads nothing. A positive control proves a writer of A reads it."""
    base = control_plane_url
    h = _held_draft(base, mint_test_token)
    at = {"org": h.org, "namespace": h.ns_a, "source_uri": h.uri}
    listing = {"org": h.org, "namespace": h.ns_a, "has_open_draft": True, "my_drafts": True}
    r = _post(base, h.tokens["a_person"], "knowledge.get", {**at, "draft_id": h.draft_id})
    assert r.status_code == 200 and h.canary in r.json()["draft"]["content"], r.text
    r = _post(base, h.tokens["a_person"], "knowledge.list", listing)
    assert [d["draft_id"] for d in r.json()["drafts"]] == [h.draft_id], r.text

    for body in ({**at, "draft_id": h.draft_id}, {**at, "draft": "mine"}, at):
        r = _post(base, h.tokens["a_viewer"], "knowledge.get", body)
        assert r.status_code == 200, r.text
        out = r.json()
        assert (out["revision"], out.get("draft"), out.get("your_draft")) == (1, None, None)
        assert not out.get("drafts") and h.draft_id not in r.text and h.canary not in r.text
    r = _post(base, h.tokens["a_viewer"], "knowledge.list", listing)
    assert r.status_code == 200 and r.json()["drafts"] == [], r.text
    assert h.draft_id not in r.text and h.canary not in r.text

    for who in ("b_person", "other_org"):
        for op, body in (
            ("knowledge.get", {**at, "draft_id": h.draft_id}),
            ("knowledge.list", listing),
        ):
            r = _post(base, h.tokens[who], op, body)
            assert r.status_code in (403, 404), (who, op, r.status_code, r.text[:200])
            assert h.draft_id not in r.text and h.canary not in r.text, (who, op)
    own = {**at, "namespace": h.ns_b, "draft_id": h.draft_id}
    r = _post(base, h.tokens["b_person"], "knowledge.get", own)
    assert r.status_code == 200 and r.json()["found"] is False, r.text
    assert r.json().get("draft") is None and h.canary not in r.text
    r = _post(base, h.tokens["b_person"], "knowledge.list", {**listing, "namespace": h.ns_b})
    assert r.status_code == 200 and r.json()["drafts"] == [], r.text


def test_a_draft_is_decided_only_in_its_namespace_by_its_writers(
    control_plane_url, mint_test_token
) -> None:
    """knowledge.draft_decide addresses a draft within the namespace the request names: a
    person who writes namespace B and sends A's draft id with B gets 404, as for an
    unknown id; one sending namespace A, a viewer of A and a token of another org are
    refused without its state. The draft stays open for A's writers."""
    base = control_plane_url
    h = _held_draft(base, mint_test_token)
    decide = {
        "org": h.org,
        "namespace": h.ns_a,
        "source_uri": h.uri,
        "draft_id": h.draft_id,
        "decision": "publish",
        "approved_sha256": h.sha,
        "note": "Not this one.",
    }
    r = _post(base, h.tokens["b_person"], "knowledge.draft_decide", {**decide, "namespace": h.ns_b})
    unknown = {**decide, "namespace": h.ns_b, "draft_id": str(uuid.uuid4())}
    r_unknown = _post(base, h.tokens["b_person"], "knowledge.draft_decide", unknown)
    assert (r.status_code, r_unknown.status_code) == (404, 404), (r.text, r_unknown.text)
    same = ("code", "message")
    assert [r.json()["detail"][k] for k in same] == [r_unknown.json()["detail"][k] for k in same]
    assert h.canary not in r.text
    for who in ("b_person", "a_viewer", "other_org"):
        for decision in ("publish", "reject"):
            r = _post(
                base, h.tokens[who], "knowledge.draft_decide", {**decide, "decision": decision}
            )
            assert r.status_code in (403, 404), (who, decision, r.status_code, r.text[:200])
            assert h.canary not in r.text and '"state"' not in r.text, (who, decision)
    at = {"org": h.org, "namespace": h.ns_a, "source_uri": h.uri}
    r = _post(base, h.tokens["a_person"], "knowledge.get", at)
    assert r.status_code == 200 and r.json()["revision"] == 1, r.text
    assert [(d["draft_id"], d["state"]) for d in r.json()["drafts"]] == [(h.draft_id, "open")]


def _seed_hold(ch_client: Any, org: str, ns: str, reason: str, uri: str) -> None:
    """Hold H-1 of `ns` over one document, as the server writes a hold: this build places
    none."""
    now = datetime.now(UTC).replace(tzinfo=None)
    ch_client.insert(
        "loom.legal_holds",
        [
            [
                org,
                ns,
                1,
                "active",
                reason,
                [("document", uri, "")],
                "human:ana@acme.com",
                now,
                "human:ana@acme.com",
                now,
                time.time_ns(),
            ]
        ],
        column_names=[
            "org",
            "namespace",
            "hold_no",
            "state",
            "reason",
            "targets",
            "placed_by",
            "placed_at",
            "updated_by",
            "updated_at",
            "version",
        ],
    )


def _restricted(ch_client: Any, org: str, ns: str, admin_subject: str) -> None:
    """`ns` restricted, its one grant an admin's."""
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    ch_client.insert(
        "loom.namespaces",
        [[org, ns, admin_subject, "restricted", True, "private", "restricted", now, now]],
        column_names=[
            "org",
            "namespace",
            "owner_email",
            "description",
            "active",
            "visibility",
            "classification",
            "created_at",
            "updated_at",
        ],
    )
    ch_client.insert(
        "loom.namespace_grants",
        [[org, ns, admin_subject, "admin", now, admin_subject, None, 1, "active"]],
        column_names=[
            "org",
            "namespace",
            "subject",
            "role",
            "granted_at",
            "granted_by",
            "revoked_at",
            "version",
            "status",
        ],
    )


def test_legal_holds_are_admin_only_and_namespace_bound(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """A legal hold names a matter, the documents it preserves and its placer. An admin of
    its namespace reads it (the positive control); an admin of another namespace or org,
    and a viewer or writer of its own, read neither the hold, nor its fields on a
    document, nor its id in a refused delete. An org admin's list of every namespace
    leaves out the holds of a restricted namespace and of a collection it is not a member
    of, and says the list is partial; with the restricted namespace's grant it lists it."""
    nonce = _canary()
    org = unique_org("leak-holds")
    a, b = f"a-{uuid.uuid4().hex[:8]}", f"b-{uuid.uuid4().hex[:8]}"
    vault, collection = f"vault-{uuid.uuid4().hex[:8]}", f"col-{uuid.uuid4().hex[:8]}"
    # The nonce is the matter's: a refusal may echo its caller and the address it sent.
    tag = uuid.uuid4().hex[:6]
    uri = f"doc://held-{tag}.md"

    def person(name: str, namespaces: list[str], roles: list[str], org_: str = org) -> str:
        return mint_test_token(
            org=org_,
            namespaces=namespaces,
            roles=roles,
            subject=f"{name}-{tag}@example.com",
            is_service_account=False,
        )

    def call(token: str, namespace: str, op: str, **body: Any) -> httpx.Response:
        return _post(control_plane_url, token, op, {"org": org, "namespace": namespace, **body})

    # Before the org's first call: the server reads its directory once and keeps it.
    vault_admin = f"vera-{tag}@example.com"
    _restricted(ch_client, org, vault, vault_admin)
    admin_a = person("alice", [a], ["admin", "writer"])
    owner = person("owen", ["*"], ["admin", "writer"])
    r = call(admin_a, a, "knowledge.add", source_uri=uri, content="Held text.", title="Held")
    assert r.status_code == 200, r.text[:300]
    assert call(owner, collection, "collection.create").status_code == 200
    for ns in (a, vault, collection):
        _seed_hold(ch_client, org, ns, f"Matter {nonce} {ns}", uri)

    got = call(admin_a, a, "knowledge.legal_hold.get", hold_id="H-1")
    assert got.status_code == 200 and nonce in got.text, got.text[:300]
    doc = call(admin_a, a, "knowledge.get", source_uri=uri)
    assert doc.json()["hold_ids"] == ["H-1"], doc.text[:300]

    others = {
        "b_admin": person("bob", [b], ["admin", "writer"]),
        "other_org": person("mallory", ["*"], ["admin", "writer"], f"{org}-other"),
    }
    for who, token in others.items():
        for op, extra in (
            ("knowledge.legal_hold.get", {}),
            ("knowledge.legal_hold.update", {"reason": "Matter 1"}),
            ("knowledge.legal_hold.release", {}),
        ):
            r = call(token, a, op, hold_id="H-1", **extra)
            assert r.status_code in (403, 404), f"{who} {op}: {r.status_code}"
            assert nonce not in r.text, f"{who} {op}: {r.text[:300]}"
    for op in ("knowledge.legal_hold.get", "knowledge.legal_hold.release"):
        r = call(others["b_admin"], b, op, hold_id="H-1")
        assert r.status_code == 404 and nonce not in r.text, f"{op}: {r.text[:300]}"
    r = call(others["b_admin"], b, "knowledge.legal_hold.list", namespaces=["*"])
    assert r.status_code == 403, r.text[:300]

    for role in ("viewer", "writer"):
        token = person(role, [a], [role])
        for op in ("knowledge.legal_hold.list", "knowledge.legal_hold.get"):
            r = call(token, a, op, hold_id="H-1")
            assert r.status_code == 403 and nonce not in r.text, f"{role} {op}: {r.text[:300]}"
        doc = call(token, a, "knowledge.get", source_uri=uri)
        listed = call(token, a, "knowledge.list")
        for r in (doc, listed):
            assert r.status_code == 200, r.text[:300]
            assert '"on_hold"' not in r.text and '"hold_ids"' not in r.text, r.text[:300]
    refused = call(person("writer", [a], ["writer"]), a, "knowledge.delete", source_uri=uri)
    assert refused.status_code == 423, refused.text[:300]
    assert "hold_ids" not in refused.json()["detail"] and nonce not in refused.text

    boss = person("boss", ["*"], ["org_admin"])
    listed = call(boss, a, "knowledge.legal_hold.list", namespaces=["*"])
    assert listed.status_code == 200, listed.text[:300]
    body = listed.json()
    assert {h["namespace"] for h in body["holds"]} == {a}, listed.text[:500]
    assert body["partial"] is True
    assert f"{nonce} {vault}" not in listed.text and f"{nonce} {collection}" not in listed.text
    r = call(boss, vault, "knowledge.legal_hold.get", hold_id="H-1")
    assert r.status_code in (403, 404) and nonce not in r.text, r.text[:300]

    vera = mint_test_token(
        org=org,
        namespaces=[a, vault],
        roles=["org_admin"],
        subject=vault_admin,
        is_service_account=False,
    )
    listed = call(vera, a, "knowledge.legal_hold.list", namespaces=["*"])
    assert listed.status_code == 200, listed.text[:300]
    assert {h["namespace"] for h in listed.json()["holds"]} == {a, vault}, listed.text[:500]
