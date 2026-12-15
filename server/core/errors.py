"""Server-side error taxonomy.

Mirrors the SDK's exception hierarchy at `sdk/python/loom/errors.py`: every
server `code` is a class the SDK deserializes via `errors.from_response`.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Literal, get_args

if TYPE_CHECKING:
    from fastapi import FastAPI


class LoomServerError(Exception):
    """Base class. Subclasses set `code` (matches the SDK's `ERROR_CODES`)
    and `status_code`."""

    code: str = "INTERNAL_ERROR"
    status_code: int = 500

    def __init__(self, message: str = "", **extra: Any) -> None:
        super().__init__(message)
        self.message = message
        self.extra: dict[str, Any] = extra

    def to_detail(self) -> dict[str, Any]:
        d: dict[str, Any] = {"code": self.code, "message": self.message}
        d.update(self.extra)
        return d

    def headers(self) -> dict[str, str] | None:
        """The retry hint on the standard header too, for any client or proxy."""
        hint = self.extra.get("retry_after_s")
        return {"Retry-After": str(hint)} if hint is not None else None


class ValidationError(LoomServerError):
    """422 — the body fails the op's input model, or the handler refuses a value it was
    sent, with `detail.reason` where the op names one. `decision.review` answers it with
    `reason` `not_a_decision` for a memory that is no decision, `hash` for an
    `if_match_sha256` that is not a 64-character content hash, `marked_wrong` for a review
    of a decision marked wrong, `nothing_to_withdraw` for a withdraw with no confirmation
    of the caller's standing, and `review_history_full` for a decision past the review
    record limit."""

    code = "VALIDATION_FAILED"
    status_code = 422


class VectorInputTooLargeError(ValidationError):
    """422 — an entity filter exceeds 64 raw names, or its summary seeds exceed 256
    distinct names. Narrow the query or filter; the names asked are never truncated
    (a name's cluster above 256 names is cut, noted `identity_capped`)."""

    code = "VECTOR_INPUT_TOO_LARGE"
    status_code = 422


class ScopeTooLargeError(ValidationError):
    """422 — the scope is too large: a memory.search or memory.search_trace of a namespace
    past `search_scope_ceiling_rows` vector rows, or a `code.agent_use` or
    `code.agent_sessions` read past its budget. Narrow a search with read_scope (own_user
    with user_id, own_session with session_id), user_id, session_id or session_ids, or an
    agent under scope private; narrow the code read with fewer days (since_days), one
    branch or one client."""

    code = "SCOPE_TOO_LARGE"
    status_code = 422


class BadConfigError(ValidationError):
    """422 — a document source's config or items it cannot use, or a change it cannot
    make; the message, Loom's own, names what to fix."""

    code = "BAD_CONFIG"
    status_code = 422


class KnownAsOfInFutureError(ValidationError):
    """422 — a read of the past names a record time later than now by more than the
    clock tolerance; the message names the field. Send an instant at or before now."""

    code = "KNOWN_AS_OF_IN_FUTURE"
    status_code = 422


class AsOfAmbiguousError(ValidationError):
    """422 — a read of the past names its record time twice: `known_as_of` with
    `as_of_basis="knowledge_time"`, or `version` with `known_as_of` or `as_of`. The
    message names the fields and what to send instead."""

    code = "AS_OF_AMBIGUOUS"
    status_code = 422


class DateRangeEmptyError(ValidationError):
    """422 — a read names `until` earlier than `since`, a date range that holds no
    document or memory row: swap the two bounds."""

    code = "DATE_RANGE_EMPTY"
    status_code = 422


class PastTimeUnsupportedError(ValidationError):
    """422 — the request carries a time field (`known_as_of`, `as_of`, `as_of_basis`) the
    op cannot honour, or combines one with an argument that only today's state answers.
    The message names the field and the op. Nothing was read at another time."""

    code = "PAST_TIME_UNSUPPORTED"
    status_code = 422


class OrderRecentNeedsLexicalError(ValidationError):
    """422 — a `knowledge.search` asks for `order: "recent"` in a mode with a vector
    leg: set `search_mode` to `"lexical"`."""

    code = "ORDER_RECENT_NEEDS_LEXICAL"
    status_code = 422


class OrderRecentNoRerankError(ValidationError):
    """422 — a `knowledge.search` asks for `order: "recent"` with a reranker or with
    `narrow_spans`: leave both out, or send `order: "relevance"`."""

    code = "ORDER_RECENT_NO_RERANK"
    status_code = 422


class OrderRecentNeedsAWordError(ValidationError):
    """422 — a `knowledge.search` asks for `order: "recent"` with a query that holds no
    word to match and no `contains`: add one, or read documents by date with
    `knowledge.list`."""

    code = "ORDER_RECENT_NEEDS_A_WORD"
    status_code = 422


class GlossaryNeedsLexicalError(ValidationError):
    """422 — a `knowledge.search` sends `glossary` with `search_mode: "semantic"`: send
    `"hybrid"` or `"lexical"`, or leave `glossary` out."""

    code = "GLOSSARY_NEEDS_LEXICAL"
    status_code = 422


class GlossaryOrderRecentError(ValidationError):
    """422 — a `knowledge.search` sends `glossary` with `order: "recent"`: send
    `order: "relevance"`, or leave `glossary` out."""

    code = "GLOSSARY_ORDER_RECENT"
    status_code = 422


class TooManyTokensError(ValidationError):
    """422 — a `knowledge.search` asks for `match: "all"` with more words in its query
    than one statement takes a term for: shorten the query, or send `contains` for an
    exact string."""

    code = "TOO_MANY_TOKENS"
    status_code = 422


class CursorInvalidError(ValidationError):
    """422 — the `cursor` of a paged read (`knowledge.search`, `code.agent_sessions`,
    `code.session_timeline`, `entity.history`) cannot be read as one this op issued: start
    again without a cursor."""

    code = "CURSOR_INVALID"
    status_code = 422


class CursorVersionUnknownError(ValidationError):
    """422 — the `cursor` of a paged read (`knowledge.search`, `code.agent_sessions`,
    `code.session_timeline`, `entity.history`) was issued in a form this build does not
    read: start again without a cursor."""

    code = "CURSOR_VERSION_UNKNOWN"
    status_code = 422


class CursorFiltersChangedError(ValidationError):
    """422 — the `cursor` of a paged read (`knowledge.search`, `code.agent_sessions`,
    `code.session_timeline`, `entity.history`) was made for another query or filters:
    send those, or start again without it."""

    code = "CURSOR_FILTERS_CHANGED"
    status_code = 422


class CursorNeedsOrderRecentError(ValidationError):
    """422 — a `knowledge.search` sends a `cursor` without `order: "recent"`: only a
    search ordered by date is paged."""

    code = "CURSOR_NEEDS_ORDER_RECENT"
    status_code = 422


class CursorOrderChangedError(ValidationError):
    """422 — the `cursor` of a `knowledge.list` was issued for another order of the list:
    under the other `order`, or by a list by time and sent with `delimiter` to list a
    folder in path order. Start again without a cursor."""

    code = "CURSOR_ORDER_CHANGED"
    status_code = 422


class AuthInsufficientError(LoomServerError, PermissionError):
    """A public 403 that remains catchable as ``PermissionError`` internally.

    Domain callers handle authorization failures as ``PermissionError``
    while the transport receives the stable structured error code. A knowledge report
    or a correction answers it when the directory ties the token to two accounts: the
    record needs one person. `knowledge.corrections.checkpoint` and
    `knowledge.corrections.close` answer it to an admin of the namespace who did not open
    the correction: its opener records the stages and the result. A document's
    protection and a namespace's protected prefixes are changed only by a person over
    HTTP (`reason: person_only`, with `refused_action`), which is also the answer to an
    agent's setting change that would close marks on protected documents in a namespace
    it cannot read; a protection is removed only by its setter or an admin of the
    namespace (`reason: protection_owner`, with `can_remove`). `decision.review` answers it
    to a caller who may read the decision but not take the action, with `reason`:
    `writer_required` (confirming a document's or a recorded decision, or a service
    account's confirm, needs write access), `not_participant` (none of the caller's
    verified emails is among the meeting's or the Slack conversation's recorded emails),
    `no_participant_emails` (the item recorded none, so only writers confirm) or
    `person_required` (a call with no person or service account behind it, or a service
    account's withdraw); the message names no email.
    """

    code = "AUTH_INSUFFICIENT"
    status_code = 403


class SessionProtectionRequiredError(LoomServerError):
    """409 — session-content operations need the client's protection promise; a protection
    proof that could not be read answers 503 `BACKEND_UNAVAILABLE` instead."""

    code = "SESSION_PROTECTION_REQUIRED"
    status_code = 409

    def __init__(self) -> None:
        super().__init__("This operation requires a client that protects session content")


class IdentityIncompleteError(LoomServerError):
    """A scoped token was presented without org+namespace in the request
    body. NOT a permissions failure — the token may be perfectly
    authorized; the request just didn't say for which namespace. Distinct
    from AUTH_INSUFFICIENT (403) so callers stop chasing their token when
    the real fix is 'put org/namespace in the body'."""

    code = "IDENTITY_INCOMPLETE"
    status_code = 400


class NotFoundError(LoomServerError):
    code = "RESOURCE_NOT_FOUND"
    status_code = 404


class UnknownBranchError(LoomServerError):
    """404 — a code call named `<repository>@<branch>` and the repository indexes no such
    branch the caller can read. `branches` lists the ones the caller can read; retry
    with one of them."""

    code = "UNKNOWN_BRANCH"
    status_code = 404

    def __init__(
        self,
        message: str = "",
        *,
        repository: str = "",
        branch: str = "",
        branches: list[str] | None = None,
    ) -> None:
        super().__init__(message, repository=repository, branch=branch, branches=branches or [])


class RunRequiredError(LoomServerError):
    """422 — No run_id was sent and the X-Loom-Run-Id header names no active run in this
    namespace: pass run_id. The header is a claim, not an address: a claimed run that is
    absent or closed answers this, never 404."""

    code = "RUN_REQUIRED"
    status_code = 422


class RunNotYoursError(LoomServerError):
    """409 — the run is another principal's: only the run's own person, or any writer for
    a service run, may write this. The message names what to do instead."""

    code = "RUN_NOT_YOURS"
    status_code = 409


class OneRepoRequiredError(LoomServerError):
    """422 — `run.active` was sent `pr_number` with no entry in `repos`, or with several:
    name exactly the one repository the pull request belongs to."""

    code = "ONE_REPO_REQUIRED"
    status_code = 422


class RunNotActiveError(LoomServerError):
    """409 — `question.ask` named a run that is closed (`status` says how): only an active
    run asks a person. Begin a run, or ask on the run that is still working."""

    code = "RUN_NOT_ACTIVE"
    status_code = 409


class QuestionLimitError(LoomServerError):
    """409 — the run already holds five open questions (`open_questions` lists their ids
    and titles). Nothing was asked: wait for an answer, or dismiss one with task.cancel,
    before asking another."""

    code = "QUESTION_LIMIT"
    status_code = 409


class QuestionInboxTakenError(LoomServerError):
    """409 — the run namespace's default question inbox (`inbox`) is registered to another
    namespace. Nothing was asked: pass `to`, an inbox starting with `questions-` that your
    namespace's people answer."""

    code = "QUESTION_INBOX_TAKEN"
    status_code = 409


class NotAQuestionInboxError(LoomServerError):
    """422 — `question.ask`'s `to` names an inbox (`inbox`) whose name does not start with
    `questions-`. A question waits only in a question inbox: pass one, or leave `to` out
    to ask in the run namespace's default inbox."""

    code = "NOT_A_QUESTION_INBOX"
    status_code = 422


class QuestionAnsweredError(LoomServerError):
    """409 — the question was already answered, or an earlier decision settled it; the
    answer is the decision `decision_key` in `decision_namespace`. A second answer is not
    recorded: revise that decision instead."""

    code = "QUESTION_ANSWERED"
    status_code = 409


class QuestionDismissedError(LoomServerError):
    """409 — the question was dismissed (its task cancelled, marked won't do or failed),
    so nothing waits for an answer and none is recorded."""

    code = "QUESTION_DISMISSED"
    status_code = 409


class DocumentLockedError(LoomServerError):
    """423 — nothing was stored because what the call changes is locked: a memory under a
    lock (only its user unlocks it), a document mirrored from a repository file (edit that
    file and commit), or a document a person protected against agents' writes (leave it
    and tell the user). This class raises the documents' refusals, and its `reason` says
    which: `mirrored_from_repository` names `repo` and `repo_path`; `document_protected`
    covers a document a person protected and an address under a protected prefix, and
    names `protected_by`, `protected_at`, `refused_action` and `prefix`, and `source_uris`
    for a call refused whole. A setting change that would close marks on protected
    documents answers it with `refused_action` naming the setting and no document.
    `server.memory.domain.lock` raises the memory's."""

    code = "LOCKED"
    status_code = 423


class DraftLimitError(LoomServerError):
    """409 — an agent's text write under Agent drafts that would hold one draft too many:
    20 waiting drafts per author in a namespace (`reason: author_drafts_max`) or 100 in
    the namespace (`reason: namespace_drafts_max`). Nothing was stored: ask the user to
    review the waiting drafts before writing more."""

    code = "DRAFT_LIMIT"
    status_code = 409


class DraftOutdatedError(LoomServerError):
    """409 — a person's publish of a document draft that a newer revision overtook, or
    whose document was deleted, after the draft was made. The draft is now `outdated`:
    reject it, or ask its author for a new draft."""

    code = "DRAFT_OUTDATED"
    status_code = 409


class PreconditionFailedError(LoomServerError):
    """409 — `if_match_sha256` mismatch, a stale `approved_sha256`, an erasure during a
    `namespace.restore`, or a copy rule refused for its source, its ceiling of 100 or
    its schedule's revision. A schedule is refused when it is sent with a save that
    stores a new revision, or for a revision the rule is not at, and with `reason:
    "unverified"` on a deployment that does not require sign-in, which no retry
    changes. A mismatch returns the live hash so the caller can retry without a
    separate read, and an empty hash for a row graded `high`: a read by key serves
    that one; for `approved_sha256`, show the current text again and approve
    that, never resend the returned hash unseen.
    An allow of two definitions and a confirm that two disagree (`conflicts.resolve`)
    return the second one's live hash as `peer_current_sha256`. A copy rule's refusal
    carries no hash: delete the rule and save another, or delete a rule first; for a
    schedule, save the rule without one when the message says its revision is not
    stored, preview the revision the message names, then consent to it. A service
    account's `memory.copy_rule.run` answers it for a rule that is not due, with
    `next_due` (UTC): call again then; and where scheduled and requested runs are
    turned off (`copy_rule_runs_enabled`), which an operator changes. A category
    register's refusal carries no hash: list the categories again. `org.set_retention`
    answers it, with no hash, on a ClickHouse-only deployment (set each namespace's
    `retention_days`), and until every table under namespace retention reads its
    retention stamps and every live process runs the release that added it: retry once
    the backfill and the rollout are done. On a ClickHouse-only deployment
    `namespace.register` answers it, with no hash, for a `retention_days` or `warm_days`
    that would render a table's TTL past the server's `max_query_size`: clear another
    namespace's value, or have the operator raise the limit.
    `/v1/admin/tenant_quota.set` answers it on a ClickHouse-only deployment to a request
    that sets a `memories` or `documents` limit, which only the Postgres memory authority
    holds; a clear is taken in both modes. `knowledge.corrections.open` answers it with
    `reason: "attempts_exhausted"` once one opener's input set has had 20 attempts: open a
    correction on another set of inputs. `knowledge.corrections.cancel` answers it with
    `reason: "state"` and the `state` of a correction that is closed: only an open
    correction is cancelled. `knowledge.corrections.checkpoint` and
    `knowledge.corrections.close` answer it with `reason: "state"` and the `state` of a
    correction that is not open, a closed one's `result` beside it: open the same inputs
    again for the next attempt. A checkpoint also answers it with `reason:
    "stage_differs"` when the stage's name is stored with other content: record the
    stage under another name. `namespace.join` answers it with `reason: "no_admin"` for
    a request on a restricted namespace with no admin, which nobody could approve: ask
    again once the namespace has an admin. `knowledge.vector_search_set` answers it with
    `reason: "not_eligible"` when `hnsw` may not be set for the namespace: the message
    is the sentence `knowledge.vector_search_status` answers as `refusal`.
    `skill.decide` answers it for a publish of a skill revision whose evidence is gone
    (`reason: "evidence_unavailable"`, with `positions` and `contributors`): a
    contributor saves the revision again without those entries.
    `curator.opinions_request` answers it for a prerequisite of the curator that does
    not hold, with `gate`, `title` and `changed_by` as `curator.status` lists it under
    `setup`: the role named changes it; and while the namespace's newest request is
    open, with its `request_id` and `state` (`queued` or `running`): ask again once
    `curator.status` reports it closed. `code.repo_group.set` answers it with
    `current_version` when `if_version` is stale, 0 where no live group has the name: list
    the group again and send that version, or 0 to create it. `org.sso.set`, `org.sso.get`
    and `org.sso.delete` answer it on a ClickHouse-only deployment, and `org.sso.set` where
    an org's connection would not serve (no org hosts, or a cell that requires SCIM), for
    an issuer that is the deployment's own or not a public https host, and for a second
    connection with an issuer the org has or a second enabled one: the message says which.
    `memory.link` answers it to a `reaffirm` with a `successor_key` that is not what
    replaced the rows at `to_key` now, with `reason: "successor_changed"` and the live
    replacements in `successors`: send one of their keys; and with `reason:
    "no_successor"` and empty `successors` when no live row replaced them: send
    `reaffirm` without `successor_key`.
    `knowledge.update_metadata` answers it for `protected: true` on a repository's
    document (`reason: "mirrored_from_repository"`, with `repo` and `repo_path`): it is
    read-only in Loom already; protect the file in the repository.
    `entity.decide` answers it with `blocking_decisions`, each `{decision_id, decision,
    names, actor, decided_at, reason}`: for a `same` or a `different` a decision in force
    refuses (`reason: "blocking_decisions"`; revoke the one named, then decide again),
    and for a revoke by names that matches several decisions in force (`reason:
    "ambiguous_decision"`; send `decision_id`). It answers it with `reason:
    "cluster_too_large"` when the names' clusters are larger than one identity read
    gathers, which no retry changes.
    `knowledge.draft_decide` answers it with `reason: "draft_decided"` and the `state` of
    a draft already decided the other way, and with `reason: "draft_live"` for a draft
    whose text the live revision already holds: reject it with a note.
    `knowledge.legal_hold.place`, and `update` with `add_targets`, answer it on a build
    that cannot place holds (`reason: "holds_not_in_release"`): this release reads and
    releases holds; a later one places them. `knowledge.legal_hold.update` and `release`
    answer it with `confirm` and a `preview_sha256` that no longer matches what the change
    lets run (`reason: "preview_stale"`, a fresh `would_run`, no hash): show the new counts
    and preview again. `decision.review` answers it to a confirm whose `if_match_sha256`
    is not the decision's content: read the decision again and confirm what it says.
    Any other op that answers it names the precondition in its own description, and the
    message says which one failed."""

    code = "PRECONDITION_FAILED"
    status_code = 409

    def __init__(
        self,
        message: str = "",
        *,
        current_sha256: str = "",
        peer_current_sha256: str | None = None,
        **extra: Any,
    ) -> None:
        super().__init__(message, current_sha256=current_sha256, **extra)
        if peer_current_sha256 is not None:
            self.extra["peer_current_sha256"] = peer_current_sha256


class DependsOnNotLinkedError(LoomServerError):
    """500, or the failed write's own server status (503 when ClickHouse did not answer or
    timed out) — `decision.record` recorded the decision, and the edges to some of its
    `depends_on` keys were not written. `memory_key` and `record_id` name the recorded
    decision and `depends_on_failed` the keys: call `decision.record` again with the same
    fields, which restates the decision and writes them, or add them with `memory.link`."""

    code = "DEPENDS_ON_NOT_LINKED"
    status_code = 500

    def __init__(
        self,
        message: str = "",
        *,
        status: int = 500,
        memory_key: str = "",
        record_id: str = "",
        depends_on_failed: list[str] | None = None,
    ) -> None:
        super().__init__(
            message,
            memory_key=memory_key,
            record_id=record_id,
            depends_on_failed=depends_on_failed or [],
        )
        self.status_code = status


class ChecksRequiredError(LoomServerError):
    """409 — a write holds new served text under a memory key or a document address a
    required regression suite covers, and the suite holds no satisfied checks for that
    exact text at its current revision. Nothing was written. `held` lists up to 50 held
    keys in batch order, each
    with `memory_key`, `suite`, `revision`, `state`, the deciding set's `passed`, `failed`
    and `unavailable` cases, and `content_sha256`, the hash results are recorded under;
    `held_total` counts every held key. An administrator of the namespace records passing
    results for each hash with `knowledge.suites.submit_results`; the same write then
    succeeds. A token narrowed below the namespace reads `state` as '' and no counts.
    `content_sha256` is '' for a row graded `high` whose value the request did not carry:
    read the row with `memory.get_by_id` for its hash, or, when a restore is refused, the
    key's newest version with `memory.history`, or, when a namespace rollback is refused,
    the key's newest version at or before the rollback's instant with `memory.history`
    (`until`). Resending the write alone changes nothing.

    A document write answers it the same way for new text under an address a required
    suite covers: each `held` entry carries `source_uri` in place of `memory_key`, and
    its `content_sha256`, the hash of the document's title and text, is always served.
    Results for a document are recorded with `source_uri`. Nothing of the refused
    revision is stored, and the stored revision stays served."""

    code = "CHECKS_REQUIRED"
    status_code = 409
    # The entries `detail.held` serves; the error keeps every one in `held`.
    WIRE_MAX = 50
    # The read the message names for the hash of a `high` row the request did not carry.
    # A restore's key holds no live row, so `memory.get_by_id` answers nothing for it.
    LIVE_ROW_READ = "the row with memory.get_by_id"
    DELETED_ROW_READ = "the key's newest version with memory.history"
    # A rollback holds an earlier version: the live row holds another text and hash.
    ROLLED_BACK_ROW_READ = (
        "the key's newest version at or before the rollback's instant with "
        "memory.history (its `until`)"
    )

    def __init__(self, held: Sequence[Any], *, narrowed: bool = False) -> None:
        super().__init__("")
        # Each entry answers `wire(narrowed=..., value_carried=...)` with its served shape
        # (`server.memory.domain.suite_gate.Held`); a held document answers
        # `wire(narrowed=...)` (`server.knowledge.domain.document_gate.HeldDocument`).
        self.held = list(held)
        self.narrowed = narrowed
        self.value_carried = False
        self.hash_read = self.LIVE_ROW_READ
        self._render()

    def mark_value_carried(self, carried: bool = True) -> ChecksRequiredError:
        """Say whether the request carried the held values, which decides whether the
        hash of a row graded `high` is served. Returns the error, to raise."""
        self.value_carried = carried
        self._render()
        return self

    def mark_hash_read(self, read: str) -> ChecksRequiredError:
        """Name the read that serves the hash of a held `high` row, as the message
        words it (`LIVE_ROW_READ` unless told). Returns the error, to raise."""
        self.hash_read = read
        self._render()
        return self

    def _render(self) -> None:
        # A held document always serves its hash, so its entry takes no `value_carried`.
        wire = [
            entry.wire(narrowed=self.narrowed)
            if hasattr(entry, "source_uri")
            else entry.wire(narrowed=self.narrowed, value_carried=self.value_carried)
            for entry in self.held
        ]
        self.extra = {"held": wire[: self.WIRE_MAX], "held_total": len(wire)}
        self.message = _checks_required_message(wire, self.hash_read)
        self.args = (self.message,)


def _checks_required_message(wire: list[dict[str, Any]], hash_read: str) -> str:
    """The one sentence of the refusal, worded from its first entry: a memory key's, or
    a document's when the entry names a `source_uri`."""
    first = wire[0]
    document = "source_uri" in first
    state = f", {first['state']}" if first["state"] else ""
    if first["content_sha256"]:
        act = (
            "an administrator of the namespace records passing results for content hash "
            f"{first['content_sha256']} with knowledge.suites.submit_results"
            f"{' (source_uri)' if document else ''}, then send the same write again"
        )
    else:
        act = (
            f"read {hash_read} for its content hash; an administrator of the namespace "
            "records passing results for it with knowledge.suites.submit_results, then "
            "send the same write again"
        )
    more = len(wire) - 1
    one, many = ("document is", "documents are") if document else ("key is", "keys are")
    rest = f"; {more} more {one if more == 1 else many} held" if more else ""
    name = first["source_uri"] if document else first["memory_key"]
    return (
        f"'{name}' is held by required regression suite '{first['suite']}' "
        f"(revision {first['revision']}{state}): {act}{rest}."
    )


class CollectionNameTakenError(LoomServerError):
    """409 — no name could be had: the one asked for is used or was a deleted
    collection's (`deleted`), or every name a title derives is taken; `suggestion` is
    a free name when one was found, else ''."""

    code = "COLLECTION_NAME_TAKEN"
    status_code = 409

    def __init__(self, message: str = "", *, deleted: bool = False, suggestion: str = "") -> None:
        super().__init__(message, deleted=deleted, suggestion=suggestion)


class DefinitionPromotionRefusedError(LoomServerError):
    """422 — a definition is promoted only from its live namespace-wide row under a
    `definition/` key, to that same key, and a row of another type is never promoted under
    a `definition/` key."""

    code = "DEFINITION_PROMOTION_REFUSED"
    status_code = 422


class SensitiveDefinitionRefusedError(LoomServerError):
    """422 — a definition labelled `medium`, or whose value reads as `medium` or `high`, is
    not promoted: the shared layer serves it to every reader of the namespace."""

    code = "SENSITIVE_DEFINITION_REFUSED"
    status_code = 422


class DefinitionCeilingError(LoomServerError):
    """409 — the promotion would leave the namespace past `memory_shared_definitions_max`
    shared definitions: at the ceiling, demote one to add a new key; past it, demote
    until at most that many remain."""

    code = "DEFINITION_CEILING"
    status_code = 409


class DefinitionNameTakenError(LoomServerError):
    """409 — another shared definition holds this term or an alias; `conflicting_keys`
    names those definitions and `names` the folded names they hold."""

    code = "DEFINITION_NAME_TAKEN"
    status_code = 409

    def __init__(self, message: str = "", *, conflicting_keys: list[str], names: list[str]) -> None:
        super().__init__(message, conflicting_keys=conflicting_keys, names=names)


class TenancyRefusedError(LoomServerError):
    """503 — this cell's Postgres refused a row for an org the cell holds no tenancy row for
    (its org triggers), or a tenancy row (its `loom.tenancy` guard;
    docs/architecture/cells.md): the session that wrote it is not marked as one that ran the
    tenancy check. Nothing was written. A served request meets it only when this process's
    sessions lost the marker (a pooler or proxy that drops the startup parameter: point
    LOOM_PG_DSN straight at Postgres; `loom doctor` names it), a fault of the server, not of
    the call: not retried, since only an operator clears it. A writer that predates the
    check, or a script, meets the SQLSTATE itself; a current Loom with LOOM_CELL unset meets
    this error."""

    code = "TENANCY_REFUSED"
    status_code = 503


class WrongCellError(LoomServerError):
    """409 — the org a verified call acts in is placed in another cell of this
    deployment, or in none and the caller may not place it (docs/architecture/cells.md).
    Nothing was written; the client calls the org's own cell. `detail.org` names the org
    and `detail.cell` its cell when the router named one ('' otherwise): the SDKs carry
    both on `WrongCell`, and `GET /cells/lookup` gives that cell's host."""

    code = "WRONG_CELL"
    status_code = 409

    def __init__(self, org: str, *, cell: str = "") -> None:
        if cell:
            message = (
                f"org {org!r} is not held by this cell: it is placed in cell {cell!r}. "
                "Call that cell."
            )
        else:
            message = (
                f"org {org!r} is not held by this cell. An org reaches a cell through a "
                "request with a token of that org."
            )
        super().__init__(message, org=org, cell=cell)


class QuotaExceededError(LoomServerError):
    """409 — the write would take its org past its limit on what it holds, under the
    Postgres memory authority: `unit` (`memories` or `documents`), `limit`, and the org's
    `usage` as counted at `measured_at` (UTC). `adding` is what the write adds. Nothing
    was written. Revisions of live memories and sources, deletes and erasure stay open:
    delete what the org no longer needs, or ask a platform admin to raise the org's limit
    (`/v1/admin/tenant_quota.set`)."""

    code = "QUOTA_EXCEEDED"
    status_code = 409

    def __init__(self, unit: str, limit: int, usage: int, adding: int, measured_at: str) -> None:
        super().__init__(
            f"this org holds {usage} live {unit}, and adding {adding} would pass its limit "
            f"of {limit}: delete some, or ask a platform admin to raise the limit",
            unit=unit,
            limit=limit,
            usage=usage,
            adding=adding,
            measured_at=measured_at,
        )


class RepoQuotaError(LoomServerError):
    """409 — the org holds as many repository indexes as its limit (`limit`): an
    org's own limit set through `/v1/admin/tenant_quota.set`, else
    `code_self_service_max_repos`. Nothing was added; remove one (`code.repo.remove`) or ask
    a platform admin to raise the limit."""

    code = "REPO_QUOTA"
    status_code = 409

    def __init__(self, limit: int) -> None:
        super().__init__(
            f"this org already holds {limit} repository indexes; remove one or ask a "
            "platform admin to raise the limit",
            limit=limit,
        )


class RunChecksLimitError(LoomServerError):
    """409 — `run.progress` or `run.complete` reported checks whose new ids would take the
    run past the distinct check ids it may hold (`limit`); `held` is how many it holds.
    Nothing was written; a report of at most `limit - held` new ids, or of ids the run
    holds, is stored. Report a long-lived job's checks under runs of its own."""

    code = "RUN_CHECKS_LIMIT"
    status_code = 409

    def __init__(self, limit: int, held: int) -> None:
        super().__init__(
            f"this call's new check ids would take the run past {limit}: it holds {held}, "
            f"room for {max(limit - held, 0)} more",
            limit=limit,
            held=held,
        )


class OrgSuspendedError(LoomServerError):
    """403 — the org a call acts in is not active in this cell's org registry, or with no
    router in the deployment's own org directory: suspended, or in a state this build does
    not know (docs/architecture/cells.md, "Suspending an org"). The call wrote nothing; a
    platform admin can make the org active again with org.update. Worker passes leave the
    org's queued work in place until it is active again."""

    code = "ORG_SUSPENDED"
    status_code = 403

    def __init__(self, org: str, state: str) -> None:
        super().__init__(
            f"org {org!r} is {state}, not active: this cell refuses calls in it",
            org=org,
            state=state,
        )


class OrgNotFoundError(LoomServerError):
    """404 — the org a call acts in has no row in this cell's org registry, which is
    required here (docs/architecture/cells.md, "The org registry"). Nothing was written."""

    code = "ORG_NOT_FOUND"
    status_code = 404

    def __init__(self, org: str) -> None:
        super().__init__(
            f"this cell's org registry, which is required here, has no row for org {org!r}: "
            "a platform admin creates it with org.create",
            org=org,
        )


class OrgExistsError(LoomServerError):
    """409 — `org.create` names an org the org directory holds from another create request,
    an org placed before the directory registered it, or another spelling of a placed org's
    name; with no router, a sign-up names an org already in use (docs/architecture/cells.md,
    "The org directory"). Nothing was written; `org.get` reads the org, or create it under
    another name."""

    code = "ORG_EXISTS"
    status_code = 409

    def __init__(self, message: str, org: str) -> None:
        super().__init__(message, org=org)


class OrgNameRetiredError(LoomServerError):
    """409 — `org.create`, a sign-up or an import names an org that was deleted or is being
    deleted: a deleted org's name is never used again (docs/architecture/cells.md,
    "Deleting an org"). Nothing was written; create the org under another name."""

    code = "ORG_NAME_RETIRED"
    status_code = 409

    def __init__(self, org: str) -> None:
        super().__init__(f"org {org!r} was deleted, and its name is retired", org=org)


class OrgNotSuspendedError(LoomServerError):
    """409 — `org.delete` names an org that is not suspended: a platform admin suspends an
    org with org.update before deleting it (docs/architecture/cells.md, "Deleting an
    org"). Nothing was written."""

    code = "ORG_NOT_SUSPENDED"
    status_code = 409

    def __init__(self, message: str, org: str) -> None:
        super().__init__(message, org=org)


class OrgDeleteGraceError(LoomServerError):
    """409 — `org.delete` names an org suspended less than `LOOM_ORG_DELETE_GRACE_DAYS` ago,
    with no `immediate` (docs/architecture/cells.md, "Deleting an org"). Nothing was
    written; delete it after `deletable_at`, or with `immediate` and a reason."""

    code = "ORG_DELETE_GRACE"
    status_code = 409

    def __init__(self, message: str, org: str, deletable_at: str) -> None:
        super().__init__(message, org=org, deletable_at=deletable_at)


class OrgRegistryRequiredError(LoomServerError):
    """409 — `org.delete` on a first cell whose org registry is not required yet: a deleted
    org has no live row, and only a required registry refuses an org with none
    (docs/architecture/cells.md, "The org registry"). Nothing was written; an operator makes
    the registry required first."""

    code = "ORG_REGISTRY_REQUIRED"
    status_code = 409

    def __init__(self, message: str) -> None:
        super().__init__(message)


class CellFullError(LoomServerError):
    """409 — `org.create` found every cell it may place the new org on closed, not attached,
    or at its placement limit (`loom cell limit`); the message names each cell and why.
    Nothing was written; an operator raises a limit, opens a cell or attaches one."""

    code = "CELL_FULL"
    status_code = 409


class OwnerClaimSpentError(LoomServerError):
    """409 — an org's owner claim was redeemed, expired or reissued before this redeem spent
    it (docs/architecture/cells.md, "Owner claims"). Nothing was written; a platform admin
    reissues the claim with `org.update`."""

    code = "OWNER_CLAIM_SPENT"
    status_code = 409


class DomainClaimedError(LoomServerError):
    """409 — another org verified this mail domain (docs/architecture/cells.md, "Platform
    sign-in"): one org holds a domain. Nothing was written; that org's admin releases it
    with `org.domain.remove`."""

    code = "DOMAIN_CLAIMED"
    status_code = 409


class DirectoryReconcilingError(LoomServerError):
    """409 — the cell an org is placed on has not read the router's org directory to its end
    since its last control claim or a directory restore, so the directory writes no row of
    its orgs yet; the message names the cell. Nothing was written; the cell catches up within
    seconds: retry after `retry_after_s`."""

    code = "DIRECTORY_RECONCILING"
    status_code = 409

    def __init__(self, message: str, *, retry_after_s: int = 5) -> None:
        super().__init__(message, retry_after_s=retry_after_s)


class OrgRegistryUnavailableError(LoomServerError):
    """503 — the org ops need the router's org directory, which the first cell of a router
    serves (`LOOM_CELL` set, under the Postgres authority), and an org's own cell for its
    `remove_org_admin`. Here an org is the claim its tokens carry. Not retried: only the
    deployment's configuration changes it."""

    code = "ORG_REGISTRY_UNAVAILABLE"
    status_code = 503

    def __init__(self, message: str) -> None:
        super().__init__(message)


class SourceReplacedError(LoomServerError):
    """409 — the document source was removed and added again as another source
    during the call (an update's or a rotate's probe, a sync request, a push
    confirmation); act on the current one."""

    code = "SOURCE_REPLACED"
    status_code = 409


class SourceWorkerNamespaceSharedError(LoomServerError):
    """409 — the agent whose namespace it is has lent it to another agent, so no document
    source is assigned to a worker subject there: the copies would reach readers the
    assignment never named. The agent takes its shares back (`grants.unshare_agent`)
    first."""

    code = "SOURCE_WORKER_NAMESPACE_SHARED"
    status_code = 409


class NamespaceHoldsAssignedSourceError(LoomServerError):
    """409 — the namespace holds a document source assigned to its agent's worker
    subject, so the agent does not lend it to another agent: who reads those copies is
    not widened in Loom. Remove the source (`knowledge.source.remove`) first."""

    code = "NAMESPACE_HOLDS_ASSIGNED_SOURCE"
    status_code = 409


class SourceRetiringError(LoomServerError):
    """409 — the retirement of a removed source assigned to a worker subject is still
    pending, so no source takes its name yet. The name is free once the retirement is
    cleared; retry then, or use another name."""

    code = "SOURCE_RETIRING"
    status_code = 409


class SourcePausedError(LoomServerError):
    """409 — the worker source is paused, so it takes no refresh request. Resume it with
    `knowledge.source.update` (`paused: false`), then ask again."""

    code = "SOURCE_PAUSED"
    status_code = 409


class SourceAddressTakenError(LoomServerError):
    """409 — a document that a worker subject uploads for its source has an address
    another writer's live document already holds. Nothing was written, and that
    document is left as it is."""

    code = "SOURCE_ADDRESS_TAKEN"
    status_code = 409


class ClaimLostError(LoomServerError):
    """409 — the turn a worker subject claimed on a document source is no longer its
    own: the turn ran past its bound, the source's registration was rewritten (changed,
    paused or removed), the claim is not one the server issued, or the caller is not
    the source's worker subject. Nothing was written. Call
    `knowledge.source.worker.claim` again for the next turn."""

    code = "CLAIM_LOST"
    status_code = 409


class ErasureRunningError(LoomServerError):
    """409 — an erasure that will still run covers the namespace: a document source added
    or updated now would outlast it, since its first step may already have read the
    namespace's sources. Retry once the erasure finishes (`erasure.status`). A knowledge
    report or a correction is refused the same way while an erasure that reaches the row,
    its namespace's or one of the people it names, is unfinished or finished after the
    request began."""

    code = "ERASURE_RUNNING"
    status_code = 409


class LegalHoldError(LoomServerError):
    """423 — a legal hold preserves a document the call would delete, move or strip of its
    source:* tags (knowledge.delete, knowledge.bulk_delete, knowledge.move,
    knowledge.source.exclude, knowledge.add/upsert/bulk_add/update_metadata/ingest, and a
    knowledge.move whose copy would replace a deleted document at its destination).
    Nothing was written, for any document of the call, unless a move met a hold placed
    while it ran, under one document's claims: that document stays, and every other
    document the call moved stays moved (`moved` names them). It names every held
    document of the call (`held`, `held_count`) and their namespace (`namespace`, a
    move's destination for a deleted document there); a namespace admin's answer also
    names the holds (`hold_ids`), anyone else's none. Leave the documents out and call
    again; a namespace admin releases a hold when its matter closes."""

    code = "LEGAL_HOLD"
    status_code = 423


class HoldsUnreadableError(LoomServerError):
    """503 — the namespace's legal holds could not be read, so every document of it is held:
    nothing was changed, unless a move met it under one document's claims: that document
    stays, and every other document the call moved stays moved (`moved` names them).
    Retry after `retry_after_s`."""

    code = "HOLDS_UNREADABLE"
    status_code = 503

    def __init__(self, message: str = "", *, retry_after_s: int = 5, **extra: Any) -> None:
        super().__init__(message, retry_after_s=retry_after_s, **extra)


class ReadsLlmFreeError(LoomServerError):
    """409 — `memory.ask` or `code.ask` asked for a model's answer while
    `LOOM_READS_LLM_FREE` is on. Resending the same request never succeeds;
    the retrieval-only flag the message names returns the recalled evidence."""

    code = "READS_LLM_FREE"
    status_code = 409


class GrantWouldDowngradeError(LoomServerError):
    """409 — `grants.create` asked for a role below the subject's current
    active grant on that namespace. The grants table is a
    ReplacingMergeTree keyed on (org, namespace, subject), so the insert would
    silently replace an admin with a viewer. Carries both roles; the caller
    repeats the call with `replace=true` to lower the grant on purpose."""

    code = "GRANT_WOULD_DOWNGRADE"
    status_code = 409

    def __init__(
        self, message: str = "", *, current_role: str = "", requested_role: str = ""
    ) -> None:
        super().__init__(message, current_role=current_role, requested_role=requested_role)


class GrantBusyError(LoomServerError):
    """503 — the call lost a race on a row it changes: another change held the grant,
    account or bot past the wait, changed it after the call read it, or moved the bot to
    another org; send it again.

    The call did not make the change the race was over. Retry after `retry_after_s`: an
    admin route (`/v1/admin/bots.*`, `/v1/admin/sso.*`) sent again as it was reads the row
    afresh and admits the org it is in then; an op is resent as its idempotency allows."""

    code = "GRANT_BUSY"
    status_code = 503

    def __init__(self, message: str = "", *, retry_after_s: int = 1) -> None:
        super().__init__(message, retry_after_s=retry_after_s)


class OverloadedError(LoomServerError):
    """503 — too busy, retry: a namespace's document-source lease, definition-promotion or
    credit-retraction claim, the ClickHouse pool or its streams, ClickHouse's shared memory,
    the process's Postgres pool or one of its classes of Postgres sessions, the document
    bucket's transfers or streams, an override's lock, the blacklist's regex matchers, or a
    conversation delete or compaction stayed contended. The ClickHouse pool: every pooled
    connection was busy past `ch_pool_wait_ms`, or no slot of the pool's share freed within
    the statement's class deadline; the Postgres pool or a session class
    (`pg.PgPoolBusyError`, `pg.PgSessionBusyError`): every connection or session stayed in
    use past `pg_acquire_wait_ms`, or a background task's statement timeout; ClickHouse's
    memory: a statement found the server's or the ClickHouse user's memory, which every
    query shares, used up; the lock or lease: a sibling held it past its wait; the matchers:
    the org's share of them stayed busy, and the write is refused rather than stored
    unchecked; a conversation compaction: writes to the thread's embeddings kept landing;
    insights.query while its replica's probe has no answer from ClickHouse; a
    document source a build without items cannot read, while such a build may still serve; a
    source another write changed during an update's or a rotate's probe;
    `knowledge.corrections.open` while a live replica lacks the corrections table
    (`retry_after_s` 30) or while another open of the same inputs by the same opener holds
    their claim, and a checkpoint, a close or a cancel of a correction likewise; a service
    account's `memory.copy_rule.run` while a live replica lacks the copy rule run table
    (`retry_after_s` 30), or while another run of the rule is writing; a retention
    lengthening (`namespace.register`, `org.set_retention`) a table's full hold list cannot
    take, until its next hold restamp; `namespace.register` turning a namespace's review
    rule on while a live replica lacks the rule's column (`retry_after_s` 30); a write the
    review rule checks while the namespace's rule cannot be read (`retry_after_s` 1); a
    session erasure or `conversation.delete` while a live replica lacks the session scope
    (`retry_after_s` 30); a `conversation.delete` while the caller has three session deletes
    unfinished (`retry_after_s` 60); a write of a knowledge document whose source's claim
    another write held past its 10 s wait (`reason: "source_busy"`, `retry_after_s` 2;
    nothing was written); a `knowledge.grep` call while every grep slot of the process
    stayed busy past `ch_pool_wait_ms` (`reason: "grep_busy"`); an agent's document change
    while its namespace's review rules cannot be read (`reason: "rules_unread"`,
    `retry_after_s` 5; nothing was written); turning protection on while a live replica runs
    a build that does not enforce it (`reason: "rollout_incomplete"`, `retry_after_s` 30);
    `decision.review` while a live replica lacks the review records table (`retry_after_s`
    30), while another review of the decision is being saved (`retry_after_s` 1), or while
    a namespace erasure runs or the erasure ledger cannot be read when an attestation no
    record explains must be recorded first (`retry_after_s` 2; nothing was written).
    Safe to resend on an idempotent op, or when it came before the handler ran;
    `retry_after_s` is the wait."""

    code = "OVERLOADED"
    status_code = 503

    def __init__(self, message: str = "", *, retry_after_s: int = 1, **extra: Any) -> None:
        super().__init__(message, retry_after_s=retry_after_s, **extra)


class OverrideBusyError(OverloadedError):
    """OVERLOADED because another web process was updating the same runtime
    override; the admin route waits it out, and nothing changed."""


class RateLimitedError(LoomServerError):
    """429 — the caller is over one of its admission limits (the org's in-flight requests,
    memory vector scans or knowledge.grep calls); `retry_after_s` is the hint the SDK's retry
    layer honours."""

    code = "RATE_LIMITED"
    status_code = 429

    def __init__(self, message: str = "", *, retry_after_s: int = 1, **extra: Any) -> None:
        super().__init__(message, retry_after_s=retry_after_s, **extra)


class GatewayRequiredError(LoomServerError):
    """503 — a model call named a host LOOM_INFERENCE_GATEWAY_HOSTS does not
    list while the gateway is required (`LOOM_INFERENCE_GATEWAY_REQUIRED`, or a
    workload token); the message names the host. Also every data-plane request
    on a server whose saved model configuration the check refuses, until a
    replacement is saved or the configuration is reset; that answer names no
    host. A setting to fix, not an outage: never retried. A classifier or
    reranker refused the same way fails open instead: the caller's type, or
    the input order, stays."""

    code = "GATEWAY_REQUIRED"
    status_code = 503


class ModelCallRefused(LoomServerError):
    """403 — the inference gateway refused the call for the identity it was made
    for: that identity's refusal, not the provider's failure. The answer is one
    `LOOM_INFERENCE_IDENTITY_REFUSALS_JSON` lists under `refused` (an agent over
    its budget, an agent not allowed). It is not retried, marks no provider
    failing and switches no org off; a background job leaves that identity's
    calls to the same model for `LOOM_INFERENCE_REFUSAL_COOLDOWN_SECONDS`.
    `gateway_status` and `gateway_code` say what the gateway answered."""

    code = "MODEL_CALL_REFUSED"
    status_code = 403

    def __init__(self, message: str = "", *, hold_s: float = 0.0, **extra: Any) -> None:
        super().__init__(message, **extra)
        # How long a job leaves the identity's calls to that route and model (0: none
        # held); not part of the answer.
        self.hold_s = hold_s


class ModelCallDeferred(ModelCallRefused):
    """503 — the inference gateway asked the call's identity to wait for
    `retry_after_s`, its `Retry-After`. The answer is one
    `LOOM_INFERENCE_IDENTITY_REFUSALS_JSON` lists under `wait` (too many of the
    agent's requests in progress). A request's call asked to wait two seconds or
    less waits once and asks again first; a background job holds that identity's
    calls to the same model as long. The SDKs raise it as `BackendUnavailable`,
    the wait in `detail.retry_after_s` and the `Retry-After` header."""

    code = "MODEL_CALL_DEFERRED"
    status_code = 503


class BackendUnavailableError(LoomServerError):
    """503 — ClickHouse, the document bucket, a cell's tenancy read or placement, the
    router's directory or git failed, an `at_commit` read's mirror is not ready, or a
    session-protection proof was not read. The router's lookup and operator API send the
    code for their directory. `retry_after_s` is the wait: 1 s, unless the router named
    one, the mirror read asks for half of `LOOM_CODE_BOOTSTRAP_MIRROR_RETRY_S` (at most
    60 s either way), a credit retraction's mutation check or a session-protection proof
    that was not read asks for 5 s, or a memory deletion met a write fence left to
    expire, when it is the seconds until that fence expires (1 to 60). A knowledge report
    or a correction answers it when the directory that names the token's person could not
    be read, or when its write fence stayed contended: resend the same call. A list at
    another time answers it when each of its three readings of a page met an erasure the
    reading before it lacked: resend once the erasures have landed. `cost.summary` answers
    it when the cost rollup refreshed between its two reads three times running: resend
    the call.
    A read of several memory keys answers it when each of its four fetches lacked the
    version its locate had just named for a key, because the key was written again and
    that version merged away, or the fetch's replica trails the locate's: resend the
    call.
    With no router, every call in an org answers it while this process has not read the
    deployment's org directory within `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS`, and
    org.update answers it, with a 30 s wait, for a suspension while a live replica runs a
    build that would still serve the org: resend once the rollout ends.

    The proof is not read when it runs past its deadline, or when the store is too busy
    to run one of its statements: every pooled connection in use, or ClickHouse short of
    shared memory or at its limit of simultaneous queries. The session-content gate runs
    it before the body is validated, so resending that refusal is safe on any op.

    `entity.decide` answers it with `reason: "identity_unavailable"` when the identity
    of its names could not be read with sequential consistency in its slice, and nothing
    was decided. Once the decision's audit row is written, a failure of the identity key,
    the graph mark or the decision's rows answers it with `outcome_unknown: true`: resend
    the same call, which writes the same decision. `entity.history` answers it with
    `reason: "identity_unavailable"` to a continuation by `entity` whose identity could
    not be read: resend the same cursor.

    The router sends the code without raising this class; on an operator change it means
    the change may have been made.

    The public message deliberately excludes the driver URL and credentials;
    operators get the concrete connection error from health and server logs.
    """

    code = "BACKEND_UNAVAILABLE"
    status_code = 503

    def __init__(
        self,
        message: str = "",
        *,
        operation: str = "",
        outcome_unknown: bool = False,
        retry_after_s: int = 1,
        reason: str = "",
    ) -> None:
        super().__init__(
            message,
            operation=operation,
            outcome_unknown=outcome_unknown,
            retry_after_s=retry_after_s,
            **({"reason": reason} if reason else {}),
        )


class BackendTimeoutError(LoomServerError):
    """504 — a ClickHouse statement ran past its class deadline (reads 30 s,
    writes 60 s, DDL 300 s). The slot is released and the
    statement is not retried; `detail` names the class and the bound."""

    code = "BACKEND_TIMEOUT"
    status_code = 504

    def __init__(
        self, message: str = "", *, statement_class: str = "", timeout_s: float = 0.0
    ) -> None:
        super().__init__(message, statement_class=statement_class, timeout_s=timeout_s)


class RequestDeadlineError(LoomServerError):
    """504 — a write the request was about to start was refused: the request ran past its
    write deadline, 600 s after the check that admitted it. The writes it started before
    then stand; a retry is admitted with a deadline of its own."""

    code = "REQUEST_DEADLINE"
    status_code = 504


# A read the server could not make now (down, past its deadline, out of connections):
# answered 503/504 so a caller retries, never a refusal or an empty answer.
BACKEND_NOT_NOW = (BackendUnavailableError, BackendTimeoutError, OverloadedError)

# The org registry's refusals (docs/architecture/cells.md, "The org registry"): the
# caller's, never retried. A path that turns them into its own answer names this tuple, so
# a refusal added here reaches every such path.
ORG_REFUSED = (OrgSuspendedError, OrgNotFoundError)


class EmbedTimeoutError(LoomServerError):
    """503 — the query embedding did not answer within
    `memory_search_embed_bound_s` on any attempt. The search wrote nothing;
    an SDK caller has already retried it."""

    code = "EMBED_TIMEOUT"
    status_code = 503


class ProviderUnavailableError(LoomServerError):
    """503 — a model or embedding provider did not answer after the client's own retries.
    No connection, a timeout, or a status the client retries (`RETRYABLE_STATUS`) on its
    last try (`LOOM_LLM_RETRY_ATTEMPTS`, `LOOM_EMBEDDING_RETRY_ATTEMPTS`). The op that
    needed the answer stops there: `memory.set` and `memory.bulk_set` embed before they
    write, so they have stored nothing, and `memory.ask` has no answer without its
    synthesis. `provider` and `model` name the call; the message names the last failure's
    status and any error code the body adds to it, never the provider's answer body. A
    request the provider refused (another 4xx) keeps its own error, and a leg that can do
    without the call drops and is named in `degraded` instead."""

    code = "PROVIDER_UNAVAILABLE"
    status_code = 503


class CodedWidthMismatchError(LoomServerError):
    """503 — a vector in the write is not the width its `Quantized` column was
    created at, so ClickHouse would refuse the insert. `memory.set`, `bulk_set`,
    `update` / `update_by_id` and the `knowledge.*` writes are refused before any
    of their rows lands, every other write at the insert that carries the vector;
    `/v1/health` reports `coded_width_mismatch`."""

    code = "CODED_WIDTH_MISMATCH"
    status_code = 503

    def __init__(
        self, message: str = "", *, column: str = "", stored: int = 0, written: int = 0
    ) -> None:
        super().__init__(message, column=column, stored=stored, written=written)


class SchemaPendingError(LoomServerError):
    """503 — the statement names a table that a migration this build carries
    but the service has not applied would create. Refused
    before it reaches ClickHouse, so a leg that treats a failed read as
    additive continues and the ledger row says which table it went without;
    a statement with no such fallback fails the request with the table and
    the migration named."""

    code = "SCHEMA_PENDING"
    status_code = 503

    def __init__(self, message: str = "", *, table: str = "", migration: str = "") -> None:
        super().__init__(message, table=table, migration=migration)


def caller_text(e: BaseException) -> str:
    """An error as a caller-facing field shows it: a Loom error's code and message,
    which are written for callers; any other error's kind only, since its text can
    carry a statement, a server address or a remote response. The caller logs the
    text."""
    if isinstance(e, LoomServerError):
        return f"{e.code}: {e.message}" if e.message else e.code
    return type(e).__name__


def error_kind(e: BaseException) -> str:
    """An error as a surface without a token shows it: a Loom error's code, any other
    error's class. Even a Loom error's message can name a host (a gateway refusal
    names the one it refused)."""
    return e.code if isinstance(e, LoomServerError) else type(e).__name__


# When each (place, kind) was last logged by `shown_unauthenticated`.
_logged_at: dict[tuple[str, str], float] = {}


def shown_unauthenticated(log: logging.Logger, place: str, e: BaseException) -> str:
    """`error_kind(e)` for a surface any caller can poll without a token, with the
    text logged at most once a minute per place and kind, however often it is polled."""
    kind = error_kind(e)
    now = time.monotonic()
    if now - _logged_at.get((place, kind), float("-inf")) >= 60.0:
        _logged_at[(place, kind)] = now
        log.warning("%s failed: %s: %s", place, type(e).__name__, e)
    return kind


# The wire codes of the `LoomServerError` classes, as `caller_text` leads with them.
_LOOM_CODES: set[str] = set()


def _is_loom_code(word: str) -> bool:
    """`word` is the code of a `LoomServerError` class loaded (`BACKEND_UNAVAILABLE`).
    A known code is a set lookup; an upper-case word not in the set walks the classes
    again, since a module imported later can add one (`ERROR` from a driver walks
    each time, and is not one)."""
    if word in _LOOM_CODES or not word.isupper():
        return word in _LOOM_CODES
    todo: list[type[LoomServerError]] = [LoomServerError]
    while todo:
        cls = todo.pop()
        _LOOM_CODES.add(cls.code)
        todo.extend(cls.__subclasses__())
    return word in _LOOM_CODES


def stored_caller_text(text: str) -> str:
    """An error a row stored, cut to `caller_text`'s shape: `<CODE>: <message>` is kept
    whole when `<CODE>` is a Loom error's (a driver's `ERROR: ...` is not),
    `<Kind>: <text>` (what a build before `caller_text` stored) keeps the kind, and
    text in neither shape reads as `""`. For a field read back from a table that
    an older build may have written. A bare identifier is kept whatever its case
    (`ConnectTimeout`, `gaierror`): one word carries no statement or address. Before
    `: <text>`, a kind is a class name that ends in `Error` or `Exception`, so a
    driver's own lead word (`Code: 241. ...`) is not one."""
    kind, sep, rest = text.partition(": ")
    if rest and _is_loom_code(kind):
        return text
    if not kind.isidentifier():
        return ""
    if not sep:
        return kind
    if kind[0].isupper() and kind.endswith(("Error", "Exception")):
        return kind
    return ""


class AnalysisUnavailableError(LoomServerError):
    """`insights.query` cannot run on this replica: the probe each process
    runs on an interval found, or a statement's login met, the analyst
    ClickHouse user missing, wider than the allowlist, or refusing this
    replica's key or password. Only an operator's fix ends
    it, so it is not retried: `loom doctor` names the cause and the fix. A
    replica whose probe has no answer from ClickHouse, or a ClickHouse short
    of memory, answers OVERLOADED instead."""

    code = "ANALYSIS_UNAVAILABLE"
    status_code = 503


class AssistantUnavailableError(LoomServerError):
    """The native assistant cannot answer: it is disabled, lacks a provider, model, price or
    credentials, has a zero answer ceiling, or uses a route Loom refuses while the inference
    gateway is required. Those routes are Bedrock, Vertex, and a local model at a host
    LOOM_INFERENCE_GATEWAY_HOSTS does not list. With auth off the assistant also refuses while
    the revocation list or signing keyring its answer tokens are checked against is not fresh,
    retryable since each clears once the process next reads its own table (loom.revoked_tokens
    or loom.signing_keys) from ClickHouse. `detail.reason` names the refusal; `/v1/health`
    reports a configured assistant that cannot answer."""

    code = "ASSISTANT_UNAVAILABLE"
    status_code = 503


class AssistantSelfCallError(LoomServerError):
    """An assistant answer's own token, or a token delegated from one, asked the
    assistant: the assistant never calls itself (docs/architecture/assistant.md)."""

    code = "ASSISTANT_SELF_CALL"
    status_code = 403


class AssistantUpstreamError(LoomServerError):
    """The native assistant could not complete its answer: a model or tool failed,
    a citation was unverified, or an answer budget was exhausted. Each answer spends
    model budget, so clients ask again explicitly rather than retrying it."""

    code = "ASSISTANT_UPSTREAM_FAILED"
    status_code = 503

    def __init__(self, message: str = "", *, retry_after_s: int = 5) -> None:
        super().__init__(message, retry_after_s=retry_after_s)


# How a caller acts on an error without knowing its code: `category` says whose move it
# is, `retryable` whether resending the same request unchanged can succeed later (after
# `retry_after_s` when the error names one). The status decides unless the code is listed;
# an error that knows better (a refusal whose check could not run) sets its own.
ErrorCategory = Literal["input", "auth", "capacity", "dependency", "configuration", "internal"]

# Codes that mean a call ran out of time, whatever their category.
TIMEOUT_CODES = frozenset({"BACKEND_TIMEOUT", "EMBED_TIMEOUT"})

CLASS_BY_CODE: dict[str, tuple[ErrorCategory, bool]] = {
    # Busy or not ready, not down: the same request succeeds once that passes. On an op
    # that is not idempotent a handler's answer may follow a write (OVERLOADED too: each
    # statement waits for a pool slot), so there it is not retryable (`handler_failure_detail`).
    "OVERLOADED": ("capacity", True),
    "GRANT_BUSY": ("capacity", True),
    "ERASURE_RUNNING": ("capacity", True),
    "IDEMPOTENT_IN_PROGRESS": ("capacity", True),
    "MODEL_CALL_DEFERRED": ("capacity", True),
    "MODEL_CHANGE_IN_PROGRESS": ("capacity", True),
    "CONFIG_DRIFT": ("capacity", True),
    "IDEMPOTENT_TAKEN_OVER": ("capacity", True),
    "ADMISSION_CONTENDED": ("capacity", True),
    "PROJECTION_BEHIND": ("capacity", True),
    "DIRECTORY_RECONCILING": ("capacity", True),
    # Passing results for the held text end it; resending the same write alone does not.
    "CHECKS_REQUIRED": ("input", False),
    # Committed already, and its message says not to make the write again.
    "PUBLICATION_PENDING": ("dependency", False),
    # The decision is recorded; the same call again restates it and writes the edges.
    "DEPENDS_ON_NOT_LINKED": ("dependency", True),
    # Only an operator's fix ends these; resending changes nothing.
    "SESSION_PROTECTION_REQUIRED": ("configuration", False),
    "SCHEMA_PENDING": ("configuration", False),
    "TENANCY_REFUSED": ("configuration", False),
    "OVERRIDE_NOT_STORED": ("configuration", False),
    "CODED_WIDTH_MISMATCH": ("configuration", False),
    "ANALYSIS_UNAVAILABLE": ("configuration", False),
    "ORG_REGISTRY_UNAVAILABLE": ("configuration", False),
    "CELL_FULL": ("configuration", False),
    # The org holds its limit: a delete or a raised limit ends it, not a resend.
    "QUOTA_EXCEEDED": ("capacity", False),
    "REPO_QUOTA": ("capacity", False),
    # The run holds its limit of checks: a resend with new ids never fits.
    "RUN_CHECKS_LIMIT": ("capacity", False),
    # The run holds its limit of open questions: an answer or a dismissal ends it.
    "QUESTION_LIMIT": ("capacity", False),
    "ASSISTANT_UNAVAILABLE": ("configuration", False),
    "ASSISTANT_UPSTREAM_FAILED": ("dependency", True),
    "GATEWAY_REQUIRED": ("configuration", False),
    "INTEGRATION_NOT_CONFIGURED": ("configuration", False),
    "MODEL_CALLS_DISABLED": ("configuration", False),
    "NO_SIGNING_KEY": ("configuration", False),
    # The router's lookup before any cell is registered: a settled answer, not an outage.
    "NO_CELL": ("configuration", False),
    # The router's operator API with no LOOM_ROUTER_OPERATOR_SHA256: nothing was done.
    "NO_OPERATOR_CREDENTIAL": ("configuration", False),
    # The router's operator API names a cell the directory does not hold: a settled answer.
    "NO_SUCH_CELL": ("input", False),
    # A cell's administration read before `loom cell automation` registered its bots.
    "ADMINISTRATION_UNPROVISIONED": ("configuration", False),
    # The router's administration census or point read names a cell that is not serving and
    # enforced: a first cell mid-attach, or a later cell, which `loom cell remove` takes out.
    "CELL_NOT_READY": ("configuration", False),
    # The router's placement of a new org name past cell.ORG_MAX_BYTES: no resend places it.
    "ORG_TOO_LONG": ("input", False),
    # A registration's probe: the listener is past its rate, unreachable, or unable to
    # read a store; or the first cell's upstream (its main port) cannot be reached yet.
    "PROBE_BUSY": ("capacity", True),
    "PROBE_UNREACHABLE": ("dependency", True),
    # Listed, not left to the status: the MCP screen's refusals carry none.
    "RATE_LIMITED": ("capacity", True),
    "AUTH_INVALID": ("auth", False),
    "AUTH_INSUFFICIENT": ("auth", False),
    "ASSISTANT_SELF_CALL": ("auth", False),
    "POLICY_FORBIDDEN": ("auth", False),
    "NAMESPACE_NOT_ACCESSIBLE": ("auth", False),
    "ORG_MISMATCH": ("auth", False),
}


# The refusals that can say their check could not run (a grant or a policy trace that could
# not be read); the errors reference lists them.
UnverifiedCode = Literal["AUTH_INSUFFICIENT", "POLICY_FORBIDDEN", "NAMESPACE_NOT_ACCESSIBLE"]
UNVERIFIED_CODES = frozenset(get_args(UnverifiedCode))


def unverified_class(code: UnverifiedCode, unverified: bool) -> dict[str, Any]:
    """The class of a `code` refusal whose check could not run: the caller may be allowed,
    so the same request can succeed once the store answers. Empty when the check ran.
    `code` is checked by its type only: mypy keeps each call site's code in
    `UNVERIFIED_CODES`, which the errors reference lists."""
    return {"category": "dependency", "retryable": True} if unverified else {}


def error_class(code: str, status: int) -> tuple[ErrorCategory, bool]:
    """`(category, retryable)` for an error `code` answered with HTTP `status`
    (0 for an MCP refusal that has none)."""
    if code in CLASS_BY_CODE:
        return CLASS_BY_CODE[code]
    if status in (401, 403):
        return "auth", False
    if status in (408, 429):
        return "capacity", True
    if status in (502, 503, 504):
        return "dependency", True
    if status >= 500:
        return "internal", False
    return "input", False


def classified(detail: dict[str, Any], status: int) -> dict[str, Any]:
    """`detail` with the `category` and `retryable` every coded error body carries,
    unless the error set them itself."""
    category, retryable = error_class(str(detail.get("code") or ""), status)
    return {
        **detail,
        "category": detail.get("category", category),
        "retryable": detail.get("retryable", retryable),
    }


def default_code(status: int) -> str:
    """The code a 4xx raised with no code of its own is answered under on MCP."""
    return {
        400: "BAD_REQUEST",
        403: "AUTH_INSUFFICIENT",
        404: "RESOURCE_NOT_FOUND",
        409: "CONFLICT",
        422: "VALIDATION_FAILED",
        423: "LOCKED",
        429: "RATE_LIMITED",
    }.get(status, f"HTTP_{status}")


# A 401 means the credential itself failed: the client must re-authenticate, so MCP
# answers it as a transport error, never a refusal.
NOT_REFUSALS = frozenset({401})


def status_and_detail(e: BaseException) -> tuple[int, Any, dict[str, str]] | None:
    """The status, detail and headers of a LoomServerError or an HTTPException; None for
    any other error."""
    if isinstance(e, LoomServerError):
        return int(e.status_code), e.to_detail(), {}
    status = getattr(e, "status_code", None)
    if isinstance(status, int) and hasattr(e, "detail"):  # fastapi/starlette HTTPException
        return status, getattr(e, "detail", None), dict(getattr(e, "headers", None) or {})
    return None


def wire_code(error: BaseException | str | None, row_code: str) -> str:
    """The code MCP answers `error` under, which the request metrics carry for it on both
    transports: the detail's own code, else the default code of a 4xx refusal, else
    INTERNAL_ERROR. A 401 is never a refusal, so without a code it is INTERNAL_ERROR.
    `row_code` for an error with no status."""
    if not isinstance(error, BaseException) or (got := status_and_detail(error)) is None:
        return row_code
    status, detail, _ = got
    if isinstance(detail, dict) and detail.get("code"):
        return str(detail["code"])
    if 400 <= status < 500 and status not in NOT_REFUSALS:
        return default_code(status)
    return "INTERNAL_ERROR"


def handler_failure_detail(detail: Any, status: int, idempotent: bool) -> Any:
    """A handler's 5xx on an op that is not idempotent may follow a write the call
    made, so resending it unchanged is not safe: `retryable` false. A 4xx, an idempotent
    op, a detail with no code (which carries no class at all) and an error that names
    `retryable` itself (a refusal raised before any write) are left as they are."""
    if idempotent or status < 500 or not isinstance(detail, dict) or not detail.get("code"):
        return detail
    return {**detail, "retryable": detail.get("retryable", False)}


# Each code's entry in the error catalogue; an HTTP error names it in a `Link` header.
ERROR_CATALOGUE_URL = "https://github.com/ClickHouse/loom/blob/main/docs/reference/errors.md"


def error_help_link(code: str) -> str:
    """The RFC 8288 `Link` value pointing a client at `code`'s catalogue entry."""
    return f'<{ERROR_CATALOGUE_URL}#{code.lower()}>; rel="help"'


def _with_help_link(headers: dict[str, str] | None, detail: object) -> dict[str, str] | None:
    code = detail.get("code") if isinstance(detail, dict) else None
    if not isinstance(code, str) or not code:
        return headers
    return {**(headers or {}), "Link": error_help_link(code)}


def loads_keeping_non_finite(text: str) -> Any:
    """JSON text parsed with any non-finite number (`Infinity`, `NaN`) kept as a
    string, so the result serialises again: a 422 echoes what a client sent."""
    return json.loads(text, parse_constant=str)


def register_exception_handler(app: FastAPI) -> None:
    """Turn any LoomServerError into `{"detail": {"code", "message", ...}}`, give every
    coded HTTP error its `category` and `retryable` fields and a
    `Link: <catalogue#code>; rel="help"` header, and keep a request body's 422 JSON-safe."""
    from fastapi import Request
    from fastapi.encoders import jsonable_encoder
    from fastapi.exception_handlers import http_exception_handler
    from fastapi.exceptions import RequestValidationError
    from fastapi.responses import JSONResponse, Response
    from starlette.exceptions import HTTPException as StarletteHTTPException

    from server.core.request_work import flag_response, mirror_marked

    @app.exception_handler(LoomServerError)
    async def _handle_loom_error(_: Request, exc: LoomServerError) -> JSONResponse:
        detail = classified(exc.to_detail(), exc.status_code)
        return JSONResponse(
            status_code=exc.status_code,
            content=flag_response({"detail": detail}),
            headers=_with_help_link(exc.headers(), detail),
        )

    @app.exception_handler(StarletteHTTPException)
    async def _handle_http_error(request: Request, exc: StarletteHTTPException) -> Response:
        headers = _with_help_link(getattr(exc, "headers", None), exc.detail)
        detail = exc.detail
        if isinstance(detail, dict) and detail.get("code"):
            detail = classified(detail, exc.status_code)
        if mirror_marked() and exc.status_code not in (204, 304):
            return JSONResponse(
                status_code=exc.status_code,
                content=flag_response({"detail": detail}),
                headers=headers,
            )
        # Never write onto exc: a module-level HTTPException is raised on every request.
        answer = StarletteHTTPException(exc.status_code, detail=detail, headers=headers)
        return await http_exception_handler(request, answer)

    @app.exception_handler(RequestValidationError)
    async def _handle_request_validation(_: Request, exc: RequestValidationError) -> JSONResponse:
        # FastAPI's own 422, except that a non-finite input (`1e400`) is echoed as a
        # string: JSON has no inf, and the response would fail as a 500.
        errors = loads_keeping_non_finite(json.dumps(jsonable_encoder(exc.errors())))
        return JSONResponse(status_code=422, content=flag_response({"detail": errors}))
