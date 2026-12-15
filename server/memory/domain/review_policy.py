"""A namespace's review rule and which writes it covers.

With the rule on, new shared content from a writer who is not a person is refused at
the commit boundary of each storage authority. Nothing here reads a store: the commit
function reads the rule before its commit section and hands it in
(`server/memory/store/review_gate.py`)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from server.core.errors import AuthInsufficientError, OverloadedError
from server.memory.domain import trust
from server.memory.domain.proposal_review import (
    permitted,
    row_field,
    row_identity,
    served_sha256,
)
from server.memory.domain.temporal_sql import SERVED_STATUSES

OFF = "off"
INDEPENDENT = "independent"
# The migration that adds `loom.namespaces.review_policy`: the rule is turned on only
# once every live replica runs it, since an older build stores what the rule refuses.
REVIEW_POLICY_MIGRATION = 188

# (org, namespace) -> the stored rule of the namespace, '' for a namespace with no row.
Rules = Mapping[tuple[str, str], str]

RULE_UNREAD = "the namespace's review rule could not be read; nothing was written"
# The reason of a `conflicts.bulk_accept` item whose rule could not be read. The call
# answers its other items, so the item carries the 503's text and what to do about it.
ITEM_RULE_UNREAD = f"{RULE_UNREAD}. Send the item again."
REVIEW_REQUIRED = (
    "This namespace requires independent review: a service account or a pipeline cannot "
    "change shared memory here. Prepare a correction for an admin to accept, or have a "
    "person make the change."
)
# The refusal of a guide save by a writer who is not a person.
GUIDE_REVIEW_REQUIRED = "This namespace requires independent review: a person saves the guide."

# What `memory.set` answers a covered write it stores as a proposal: a line of
# `advisories` that begins with its code and a colon, so a client can match it.
SET_ADVISORY = (
    "review_required: This namespace requires independent review: the write is stored as a "
    "proposal and is served after an admin accepts it."
)
# The 409 `KEY_HOLDS_FACT` of a covered `memory.set` over a key that holds a fact.
SET_OVER_FACT = (
    "The key holds an accepted fact and this namespace requires independent review. "
    "Prepare a correction (`knowledge.corrections.open`) for an admin to accept."
)

_known: ContextVar[Rules | None] = ContextVar("review_policy_known", default=None)
_restoring: ContextVar[bool] = ContextVar("review_policy_restoring", default=False)
_judging: ContextVar[bool] = ContextVar("review_policy_judging", default=False)
_replacing: ContextVar[bool] = ContextVar("review_policy_replacing", default=False)


def stored(word: str) -> str:
    """The column value of a wire word: `off` is stored as ''."""
    return "" if word == OFF else word


def served(raw: Any) -> str:
    """The wire word of a stored value: `off` for '', else the stored word."""
    return str(raw or "") or OFF


def rule_on(raw: Any) -> bool:
    """Whether a stored value turns the rule on: every value but ''."""
    return str(raw or "") != ""


def is_person(actor: str) -> bool:
    """Whether a writer (`server.memory.app.provenance.writer_actor`) is a person. A
    service account, a pipeline, a command and a write with no identity are not."""
    return actor.startswith(trust.HUMAN_PREFIX)


def _served(row: Any) -> bool:
    return (
        row is not None
        and row_field(row, "status") in SERVED_STATUSES
        and row_field(row, "tombstoned_at") is None
    )


def shared_scope(row: Any) -> bool:
    """Whether the row is in the scope the whole namespace reads: no user, no session."""
    return (
        str(row_field(row, "user_id") or "-") == "-"
        and str(row_field(row, "session_id") or "-") == "-"
    )


def candidate(row: Any) -> bool:
    """Whether the rule judges the row: one the whole namespace is served."""
    return shared_scope(row) and _served(row)


def applies(writer: str, user_id: str, session_id: str) -> bool:
    """Whether a write by `writer` into the scope is one the rule covers."""
    return not is_person(writer) and user_id == "-" and session_id == "-" and not restoring_now()


@contextmanager
def known(rules: Rules) -> Iterator[None]:
    """Hand the rules an operation already read to the commit check of its writes."""
    token = _known.set({**known_rules(), **rules})
    try:
        yield
    finally:
        _known.reset(token)


def known_rules() -> Rules:
    return _known.get() or {}


@contextmanager
def restoring() -> Iterator[None]:
    """The restore permit: the rows written inside were served where they came from."""
    token = _restoring.set(True)
    try:
        yield
    finally:
        _restoring.reset(token)


def restoring_now() -> bool:
    return _restoring.get()


@contextmanager
def judging() -> Iterator[None]:
    """The judging permit: a dry run inside is judged as the write of the person who
    will accept it. A correction plan's dry run enters it; a write that stores a row
    ignores it."""
    token = _judging.set(True)
    try:
        yield
    finally:
        _judging.reset(token)


def judging_now() -> bool:
    return _judging.get()


@contextmanager
def replacing() -> Iterator[None]:
    """A write inside takes the place of a served row its caller retires next
    (`memory.move`). It is served or refused, never stored as a proposal, which would
    serve nothing in the retired row's place: the commit check judges it."""
    token = _replacing.set(True)
    try:
        yield
    finally:
        _replacing.reset(token)


def replacing_now() -> bool:
    return _replacing.get()


def decides(writer: str, user_id: str, session_id: str, *, dry_run: bool) -> bool:
    """Whether the rule decides what a `memory.set` stores: a covered write
    (`applies`), but for a dry run inside the judging permit and a write that
    replaces a row (`replacing`)."""
    if replacing_now() or (dry_run and judging_now()):
        return False
    return applies(writer, user_id, session_id)


def _held(row: Any) -> bool:
    """A live row its key holds as an accepted fact (`reads.keys_holding_facts`): one it
    serves, or one marked a duplicate of another row, which serves nothing."""
    return _served(row) or (
        row is not None
        and row_field(row, "status") == "duplicate"
        and row_field(row, "tombstoned_at") is None
    )


def proposes(rule: Any, existing: Any, restated: bool) -> bool:
    """Whether a covered `memory.set` is stored as a proposal under the stored `rule`:
    every write but a restatement of the fact its key holds under this identity, which
    adds no content and which a proposal could not land on. A restatement of a pending
    proposal stays a proposal."""
    return rule_on(rule) and not (restated and _held(existing))


def enforce_policy(
    rows: Sequence[Mapping[str, Any]], current: Mapping[Any, Any], *, writer: str, rules: Rules
) -> None:
    """Refuse the batch when a writer who is not a person brings new served content into
    the shared scope of a namespace whose rule is on. `current` holds the heads read for
    the rows' identity keys. A rewrite that keeps what its key serves passes (a pin, a
    usage counter, an expiry, a lock, a `conflicted` mark), as does a row that serves
    nothing (a supersession, a deletion, a proposal) and a write the review handler
    granted its exact permit. A candidate whose namespace `rules` does not name
    refuses with 503: an unread rule stores nothing."""
    if is_person(writer) or restoring_now():
        return
    heads = {row_identity(head): head for head in current.values() if head is not None}
    for row in rows:
        if not candidate(row):
            continue
        scope = (str(row_field(row, "org")), str(row_field(row, "namespace")))
        if scope not in rules:
            raise OverloadedError(RULE_UNREAD, retry_after_s=1)
        if not rule_on(rules[scope]):
            continue
        head = heads.get(row_identity(row))
        if _served(head) and served_sha256(head) == served_sha256(row):
            continue
        if permitted(head, row):
            continue
        raise AuthInsufficientError(REVIEW_REQUIRED, reason="review_required")


def refused(e: BaseException) -> bool:
    """Whether `e` is the rule's refusal, and no other 403."""
    return isinstance(e, AuthInsufficientError) and e.extra.get("reason") == "review_required"


def unread(e: BaseException) -> bool:
    """Whether `e` is the 503 of a rule that could not be read, and no other 503."""
    return isinstance(e, OverloadedError) and e.message == RULE_UNREAD


# ---------------------------------------------------------------- every writing op
#
# An op is a route when its handler can change which content a reader of the shared
# scope (`user_id` and `session_id` both '-') is served from `loom.memory`, from the
# shared tier or from the guide. The mechanism of its write decides the outcome.
# `tests/unit/test_review_policy_routes.py` fails for an op that is not read-only and
# is in neither table.

PROPOSAL = "proposal"
PER_ENTRY = "per_entry"
COMMIT_CHECK = "commit_check"
OP_REFUSAL = "op_refusal"
ADDS_NOTHING = "adds_nothing"
PERSON_ONLY = "person_only"
# The outcomes of a route that can bring new content.
ADDS_CONTENT = (PROPOSAL, PER_ENTRY, COMMIT_CHECK, OP_REFUSAL)


@dataclass(frozen=True)
class Route:
    """What the rule answers a writer who is not a person on `ops`."""

    outcome: str
    ops: tuple[str, ...]
    says: str


ROUTES: tuple[Route, ...] = (
    Route(
        PROPOSAL,
        (
            "decision.outcome",
            "decision.record",
            "memory.import_curated",
            "memory.pin",
            "memory.set",
            "procedure.add",
            "procedure.evolve",
            "procedure.fork",
            "procedure.revise",
            "profile.append",
            "profile.replace",
            "profile.set",
            "question.answer",
            "run.complete",
        ),
        "writes through memory.set: a new key is stored as a proposal, and a key that "
        "holds a fact answers 409 KEY_HOLDS_FACT",
    ),
    Route(
        PROPOSAL,
        ("memory.user_corrections.accept",),
        "writes through memory.set or memory.pin and answers 200: a new key is stored as a "
        "proposal and answered `proposed`, a team key that holds other text answers "
        "`reason: team_key_held`, and a refused write, 409 KEY_HOLDS_FACT included, "
        "answers its code in `reason` and leaves the offer open",
    ),
    Route(
        PER_ENTRY,
        (
            "memory.bulk_set",
            "memory.extraction_retry_mine",
            "memory.import",
            "memory.set_from_messages",
        ),
        "writes through the bulk write, or queues an extraction that does: each new key is "
        "stored as a proposal and each key that holds a fact is left and named",
    ),
    Route(
        COMMIT_CHECK,
        (
            "memory.amend",
            "memory.append_batch",
            "memory.apply_everywhere",
            "memory.consolidate_apply",
            "memory.copy_to",
            "memory.cross_promote",
            "memory.dedup_resolve",
            "memory.move",
            "memory.resolve_orphan_duplicates",
            "memory.restore",
            "memory.update",
            "memory.update_by_id",
            "observe.record",
        ),
        "inserts a memory row at the commit boundary, which refuses new served content of "
        "the shared scope with 403 review_required",
    ),
    Route(
        OP_REFUSAL,
        ("learnings.review", "memory.promote"),
        "adds a row to the shared tier, or promotes a candidate: refused before the first "
        "write, and a candidate stays pending",
    ),
    Route(
        OP_REFUSAL,
        ("conflicts.bulk_accept", "conflicts.resolve"),
        "settles a conflict that names a shared row: refused before the write; a bulk "
        "accept answers the item `failed` with the rule's text",
    ),
    Route(
        OP_REFUSAL,
        ("namespace.guide_set", "namespace.tune_apply"),
        "saves the guide: refused before the revision is written; a tune proposal for "
        "the guide answers `failed` with the refusal",
    ),
    Route(
        OP_REFUSAL,
        ("memory.consolidate", "namespace.restore", "namespace.rollback"),
        "rewrites many shared rows at once (a merge, a snapshot restore into an existing "
        "namespace, a rollback): refused before its first write, and a merge before any "
        "model call; a dry run is refused too",
    ),
    Route(
        ADDS_NOTHING,
        (
            "blacklist.add",
            "blacklist.sweep",
            "facts.expire_by_adapter",
            "memory.apply",
            "memory.clear",
            "memory.dedup_collapse",
            "memory.delete",
            "memory.demote",
            "memory.link",
            "memory.lock",
            "memory.outcome",
            "memory.outcome_run",
            "memory.redact",
            "memory.reindex",
            "memory.reject",
            "memory.sweep_expired",
            "memory.touch",
            "memory.unlock",
            "memory.unpin",
            "memory.verify",
            "observe.crystallize",
            "run.grade",
            "run.retract_credit",
            "stewardship.review",
        ),
        "removes content or rewrites a row with the content its key serves (a delete, a "
        "demotion, a lock, a usage label, an attestation, an expiry, a rejection, a "
        "redaction): allowed",
    ),
    Route(
        ADDS_NOTHING,
        ("memory.delete_version",),
        "tombstones the head version it names and serves no earlier version in its place: allowed",
    ),
    Route(
        ADDS_NOTHING,
        ("memory.instructions_sync",),
        "records which memories a repository's instruction files carry, so a session in that "
        "repository is served them through its file instead of recall: allowed",
    ),
    Route(
        PERSON_ONLY,
        ("knowledge.corrections.apply", "memory.proposal_decide"),
        "accepts a proposal or a correction plan: taken only from a signed-in person, but for "
        "a session memory its writer keeps where the namespace is its own, which the rule "
        "does not cover",
    ),
)

OTHER_RECORD = (
    "writes a record this rule does not cover: a document, a run, a report, a correction, "
    "a task, code, identity or configuration"
)
OWN_REVIEW = "a record with its own review path"
NOT_SERVED = "stores a candidate or a draft that no recall serves"
READS = "reads only: its role, its audit row or its model call keeps it off the read-only list"


def _named_once(*groups: tuple[str, tuple[str, ...]]) -> dict[str, str]:
    """The groups as one table; an op named in two is a mistake, refused here."""
    table: dict[str, str] = {}
    for reason, names in groups:
        for name in names:
            if name in table:
                raise ValueError(f"{name} is named twice in NO_SHARED_CONTENT")
            table[name] = reason
    return table


# Every other op that is not read-only, with why the rule does not judge it.
NO_SHARED_CONTENT: dict[str, str] = _named_once(
    (
        READS,
        (
            "admin.users",
            "curator.status",
            "grants.list_invites",
            "inbox.principals",
            "instance.transfer.get",
            "instance.transfer.list",
            "knowledge.corrections.get",
            "knowledge.corrections.list",
            "knowledge.dedup_list",
            "knowledge.gaps.list",
            "knowledge.legal_hold.get",
            "knowledge.legal_hold.list",
            "knowledge.query_history.list",
            "knowledge.source.push_status",
            "knowledge.source.worker_assign_preview",
            "knowledge.source.worker_preview",
            "knowledge.source.worker_profiles",
            "knowledge.source.worker_resources",
            "knowledge.suites.get",
            "knowledge.suites.list",
            "knowledge.suites.results",
            "memory.dedup_list",
            "memory.definitions.list",
            "memory.exposure_summary",
            "namespace.list",
            "ops.health",
            "ops.projection_failures.list",
            "org.domain.add",
            "org.domain.list",
            "org.get",
            "org.issuers.get",
            "org.list",
            "org.model_calls",
            "org.retention",
            "org.sso.get",
            "webhook.deliveries",
            "webhook.list",
        ),
    ),
    (
        OWN_REVIEW,
        (
            "memory_schema.approve",
            "memory_schema.propose",
            "memory_schema.register",
            "knowledge.draft_decide",
            "skill.decide",
            "skill.delete",
            "skill.fork",
            "skill.save",
        ),
    ),
    (
        NOT_SERVED,
        (
            "knowledge.gaps.draft",
            "knowledge.suites.add_draft",
            "knowledge.suites.dismiss_drafts",
            "memory.copy_rule.run",
        ),
    ),
    (
        OTHER_RECORD,
        (
            "assistant.ask",
            "blacklist.remove",
            "code.calibrate",
            "code.coverage.unwatch",
            "code.coverage.watch",
            "code.hook_events",
            "code.outcome",
            "code.refresh",
            "code.reindex",
            "code.repo.add",
            "code.repo.add_branch",
            "code.repo.remove",
            "code.repo.remove_all",
            "code.repo.set_access",
            "code.repo.set_documents",
            "code.repo.set_source",
            "code.repo_group.delete",
            "code.repo_group.set",
            "code.scip_ingest",
            "collection.budget_set",
            "collection.create",
            "collection.delete",
            "collection.document_rules_set",
            "collection.move",
            "conflicts.allowlist_remove",
            "connection.disconnect",
            "context.offload",
            "conversation.append",
            "conversation.compact",
            "conversation.create",
            "conversation.delete",
            "conversation.import",
            "conversation.save_message",
            "conversation.set_logging",
            "conversation.undo_import",
            "conversation.unsave_message",
            "conversation.update",
            "cost.record_turns",
            "curator.opinions_request",
            "entity.decide",
            "erasure.export",
            "erasure.request",
            "extraction_policy.clear",
            "extraction_policy.set",
            "grants.accept_invite",
            "grants.approve",
            "grants.cancel_invite",
            "grants.create",
            "grants.invite",
            "grants.revoke",
            "grants.share_agent",
            "grants.unshare_agent",
            "inbox.policy_set",
            "inbox.register",
            "instance.bundle.get_part",
            "instance.bundle.put_part",
            "instance.export",
            "instance.import",
            "instance.transfer.delete",
            "knowledge.add",
            "knowledge.bulk_add",
            "knowledge.bulk_delete",
            "knowledge.corrections.cancel",
            "knowledge.corrections.checkpoint",
            "knowledge.corrections.close",
            "knowledge.corrections.open",
            "knowledge.dataset_approve",
            "knowledge.dedup_resolve",
            "knowledge.delete",
            "knowledge.ingest",
            "knowledge.ingest_cancel",
            "knowledge.legal_hold.place",
            "knowledge.legal_hold.release",
            "knowledge.legal_hold.update",
            "knowledge.move",
            "knowledge.query_history.add",
            "knowledge.query_history.remove",
            "knowledge.reports.evidence",
            "knowledge.reports.submit",
            "knowledge.reports.update",
            "knowledge.restore",
            "knowledge.schema_checks.run",
            "knowledge.schema_checks.set",
            "knowledge.source.add",
            "knowledge.source.check",
            "knowledge.source.exclude",
            "knowledge.source.push_configure",
            "knowledge.source.push_confirm",
            "knowledge.source.remove",
            "knowledge.source.rotate",
            "knowledge.source.sync_now",
            "knowledge.source.update",
            "knowledge.source.worker.claim",
            "knowledge.source.worker.commit",
            "knowledge.source.worker.put",
            "knowledge.source.worker.stored",
            "knowledge.source.worker_approve",
            "knowledge.source.worker_assign",
            "knowledge.source.worker_disconnect",
            "knowledge.source.worker_enroll",
            "knowledge.source.worker_link",
            "knowledge.source.worker_register",
            "knowledge.source.worker_unlink",
            "knowledge.suites.publish",
            "knowledge.suites.submit_results",
            "knowledge.synthesize",
            "knowledge.update_metadata",
            "knowledge.upsert",
            "knowledge.vector_search_set",
            "memory.assign_category",
            "memory.copy_rule.delete",
            "memory.copy_rule.set",
            "memory.import_evidence",
            "memory.record.write",
            "memory.user_corrections.decline",
            "memory.user_corrections.dismiss",
            "memory.user_corrections.undecline",
            "namespace.cancel_request",
            "namespace.delete",
            "namespace.join",
            "namespace.leave",
            "namespace.mark_seen",
            "namespace.register",
            "namespace.register_category",
            "namespace.register_ontology",
            "namespace.snapshot",
            "ops.projection_failures.resolve",
            "ops.projection_failures.retry",
            "org.create",
            "org.delete",
            "org.domain.remove",
            "org.domain.verify",
            "org.issuers.delete",
            "org.issuers.set",
            "org.set_model_calls",
            "org.set_retention",
            "org.sso.delete",
            "org.sso.set",
            "org.update",
            "policy.delete",
            "policy.set",
            "procedure.record_run",
            "profile_schema.clear",
            "profile_schema.set",
            "question.ask",
            "run.begin",
            "run.intent",
            "run.progress",
            "session.brief_delete",
            "session.brief_save",
            "stewardship.assign",
            "task.accept",
            "task.block",
            "task.cancel",
            "task.claim",
            "task.complete",
            "task.create",
            "task.defer",
            "task.fail",
            "task.heartbeat",
            "task.progress",
            "task.pull",
            "task.reassign",
            "task.reopen",
            "task.resume",
            "task.unblock",
            "task.update",
            "task.wont_do",
            "tracker.source.add",
            "tracker.source.remove",
            "tracker.source.rotate",
            "tracker.source.set_mapping",
            "ui.vitals",
            "webhook.register",
            "webhook.remove",
            "working_memory.append",
            "working_memory.delete",
            "working_memory.replace",
            "working_memory.set",
        ),
    ),
)


def route_ops(*outcomes: str) -> tuple[str, ...]:
    """The ops of every route with one of `outcomes`, sorted."""
    return tuple(sorted(op for r in ROUTES if r.outcome in outcomes for op in r.ops))
