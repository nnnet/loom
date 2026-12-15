"""memory.verify — a person (or a sanctioned process) attests to one row.

Reinforce with provenance. `memory.pin` protects a fact from conflict
eviction; `memory.verify` records WHO looked at it and against WHICH content.
The attestation is bound to the canonical content hash, so a later edit does
not erase it — it makes it stale, visibly, until someone re-verifies.

Rules, all enforced here rather than trusted from the body:

  * Under auth the actor is derived from the token: `human:<subject>`, or
    `process:<subject>` for a service account. The body's `actor` is ignored.
    An agent therefore cannot mark its own write `human:`.
  * Without auth (dev mode) the body must supply a well-formed actor. On a
    single-user server only this machine reaches, a call from the HTTP op
    transport that names none attests as the one user, `human:you`
    (`server.auth.single_user.single_user_person`). `human:you` is the only
    `human:` actor accepted there, and only from that call: over MCP an agent
    cannot attest as a person, and the one user attests as no other.
  * The caller must hold WRITER on the row's namespace: by (namespace, key)
    checked before the lookup; by memory_id, the namespace holding the id is the
    one the caller can write (`id_namespace.namespace_for_id`), and a row it
    cannot reach reads as not found.
  * A row whose `expires_at` has passed reads as not found, as `memory.get` reads
    its key: it takes no attestation and no revoke.
  * `if_match_sha256` names the content the caller read: another live hash
    answers 409 before anything is written, for an attestation and a revoke alike.
    The 409 carries the live hash, except for a `high` row.
  * A new ReplacingMergeTree version row is written through
    `build_memory_version_row`, carrying every column forward; the three
    attestation columns and `content_sha256` are the only deltas. The
    embeddings' `verified` ranking mirror follows after the answer; the orphan
    reconcile pass heals it when that write was lost.
  * Every attestation writes a version dated now, a repeat by the same actor on
    unchanged content too: a "still true" after a PR merges clears the memory's
    out-of-date mark however often it is given. Revoking a row that has no
    attestation writes nothing.
  * A decision's confirmation is its review records (`server.memory.app.decision_review`):
    under the decision's review lease the call reads the head again, records a `confirm`
    (a person), a `process_checked` (a service account) or, for a revoke of a standing
    one, `cleared`, then writes over that head the attestation the records project, which
    names the earliest person other than the writer whose confirmation stands at this
    content (else the writer).
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import TYPE_CHECKING

from fastapi import HTTPException

from server.auth.authz import row_in_scope, unwielded_note, wielding_admits_read
from server.auth.context import current_auth
from server.auth.single_user import single_user_person, single_user_subject
from server.core.ch import get_client
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import AuthInsufficientError, PreconditionFailedError
from server.core.hashing import served_content_sha256
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_crud import MemoryVerifyInput, MemoryVerifyOutput
from server.memory.app import decision_review, id_namespace
from server.memory.app.provenance import deciding_actor
from server.memory.domain import trust
from server.memory.store.rows import identity_key, version_over
from server.observability.budget_shape import note_budget_shape
from server.operations.base import Role

if TYPE_CHECKING:
    from server.memory.store import MemoryRow

log = logging.getLogger(__name__)


def _actor_for_caller(requested: str) -> str:
    auth = current_auth()
    if auth is not None and auth.subject:
        return trust.actor_for(auth.subject, is_service_account=bool(auth.is_service_account))
    actor = (requested or "").strip()
    person = single_user_person()
    you = trust.actor_for(person, is_service_account=False) if person else ""
    if not actor and you:
        actor = you
    if actor.startswith(trust.HUMAN_PREFIX) and actor != you and single_user_subject():
        raise AuthInsufficientError(
            f"On this single-user server only {you!r} verifies as a person."
            if you
            else "Verifying as a person needs the single user's own call over HTTP from "
            "this machine."
        )
    if not trust.is_valid_actor(actor):
        raise HTTPException(
            status_code=422,
            detail={
                "code": "VALIDATION",
                "message": (
                    "memory.verify needs a signed-in caller; without sign-in an agent "
                    "passes actor 'process:you' (only a single-user server's own "
                    "dashboard attests as a person)"
                ),
            },
        )
    return actor


async def _resolve_row(input: MemoryVerifyInput) -> MemoryRow | None:
    import server.memory.store as memory_repo

    if input.memory_id:
        # By id the row's own namespace decides: MCP fills `namespace` with the caller's
        # default. A namespace the caller cannot write reads as not found.
        namespace = await id_namespace.namespace_for_id(
            input.org, input.memory_id, Role.WRITER, strong=True
        )
        if namespace is None:
            return None
        return await id_namespace.live_head_by_id(input.org, namespace, input.memory_id)
    if not (input.namespace and input.memory_key):
        raise HTTPException(
            status_code=422,
            detail={
                "code": "VALIDATION",
                "message": (
                    "memory.verify takes memory_id, or namespace + memory_key "
                    "(+ agent/user_id/session_id)"
                ),
            },
        )
    identity = memory_repo.Identity(
        org=input.org,
        namespace=input.namespace,
        agent=input.agent or "-",
        user_id=input.user_id,
        session_id=input.session_id,
    )
    # Read current: verify often follows set in the same breath, and the attestation is a
    # version built from what this reads. A row past its expiry is not read.
    return await memory_repo.get_by_key(
        identity,
        input.memory_key,
        fresh=True,
        strong=True,
        scope=WHOLE_NAMESPACE,
        include_expired=False,
    )


def current_content_sha256(row: MemoryRow) -> str:
    """The row's canonical content hash, computed from the value it carries.

    The stored `content_sha256` can hold the column DEFAULT; the value
    itself is always present, so derive from that.
    """
    return served_content_sha256(row.value)


def _matched_sha(row: MemoryRow, if_match_sha256: str) -> str:
    """The row's content hash. Another hash than `if_match_sha256` names answers 409: the
    caller read other content, and an attestation or a revoke would record a verdict on
    text the caller did not see."""
    sha = current_content_sha256(row)
    if if_match_sha256 and if_match_sha256 != sha:
        raise PreconditionFailedError(
            "the memory holds other content than if_match_sha256 names; "
            "read it again before attesting or revoking",
            # A refusal leaves no audit row, so it carries no hash of a `high` row.
            current_sha256="" if row.sensitivity == "high" else sha,
        )
    return sha


async def handle_memory_verify(input: MemoryVerifyInput) -> MemoryVerifyOutput:
    # An attestation is a write: WRITER on the row's namespace, by the canonical
    # check (grants count; a scoped token's ns_roles entry is its ceiling).
    # Addressed by (namespace, key): refuse before the lookup, so the answer is
    # the same whether or not the key exists there.
    if (
        not input.memory_id
        and input.namespace
        and not await row_in_scope(input.org, input.namespace, Role.WRITER)
    ):
        raise HTTPException(
            status_code=403,
            detail={
                "code": "FORBIDDEN",
                "message": unwielded_note(
                    f"no access to namespace {input.namespace!r}",
                    await wielding_admits_read(
                        current_auth(), Role.WRITER, input.org, input.namespace
                    ),
                    current_auth(),
                ),
            },
        )
    row = await _resolve_row(input)
    if row is None:
        return MemoryVerifyOutput(found=False)

    sha = _matched_sha(row, input.if_match_sha256)
    before = trust.verification_state(row.verified_by, row.verified_sha256, sha)
    # A decision's stored columns may be behind its records (a projection that failed
    # after its record stood), so whether there is anything to revoke is the records'
    # answer, read under the lease.
    decision_path = row.memory_type == "decision" and await decision_review.review_fleet_ready()
    if input.revoke and before == "none" and not decision_path:  # nothing to revoke
        return _unchanged(row, before, sha)
    if decision_path:
        note_budget_shape("decision")
        caller = (
            trust.fold_principal(deciding_actor() or "-")
            if input.revoke
            else trust.fold_principal(_actor_for_caller(input.actor))
        )
        async with decision_review.review_lease(row.org, str(row.memory_id)):
            # Another review of this decision may have written a version while this call
            # waited for the lease: the record and the attestation go over the head read
            # under it.
            row = await id_namespace.live_head_by_id(row.org, row.namespace, str(row.memory_id))
            if row is None:
                return MemoryVerifyOutput(found=False)
            sha = _matched_sha(row, input.if_match_sha256)
            before = trust.verification_state(row.verified_by, row.verified_sha256, sha)
            plan = await decision_review.on_verify(row, actor=caller, revoke=input.revoke, sha=sha)
            if not plan.write:  # a revoke with nothing to revoke
                return _unchanged(row, before, sha)
            actor = plan.projection.actor
            at = plan.projection.at
            verified_at = to_naive_utc(at.replace(microsecond=0)) if at is not None else None
            version = await write_attestation(row, actor=actor, verified_at=verified_at, sha=sha)
    else:
        if input.revoke:
            actor = ""
            verified_at = None
        else:
            # A repeat by the same actor writes too: its new `verified_at` is what clears an
            # out-of-date mark from an event after the earlier attestation.
            actor = _actor_for_caller(input.actor)
            verified_at = naive_utc_now()
        version = await write_attestation(row, actor=actor, verified_at=verified_at, sha=sha)

    after = trust.verification_state(actor, sha if actor else "", sha)
    log.info(
        "memory.verify %s/%s %s by %s (%s -> %s)",
        row.namespace,
        row.memory_key,
        "revoked" if input.revoke else "attested",
        actor or "-",
        before,
        after,
    )
    return MemoryVerifyOutput(
        found=True,
        changed=True,
        memory_id=str(row.memory_id),
        memory_key=row.memory_key,
        namespace=row.namespace,
        verified_by=actor,
        verified_at=verified_at,
        verification=after,
        version=version,
        content_sha256=sha,
    )


def _unchanged(row: MemoryRow, before: str, sha: str) -> MemoryVerifyOutput:
    """The answer to a revoke with nothing to revoke: no version written."""
    return MemoryVerifyOutput(
        found=True,
        changed=False,
        memory_id=str(row.memory_id),
        memory_key=row.memory_key,
        namespace=row.namespace,
        verified_by=row.verified_by,
        verified_at=row.verified_at,
        verification=before,
        version=row.version,
        content_sha256=sha,
    )


async def write_attestation(
    row: MemoryRow, *, actor: str, verified_at: datetime | None, sha: str
) -> int:
    """Write the version that carries the attestation `actor` (none when '') at
    `verified_at` on content `sha` over the head `row`, every other column carried
    forward; the embeddings mirror runs after the answer. The version written. Also the
    projection write of a decision's review records."""
    import server.memory.store as memory_repo

    version = version_over(row)
    new_row = memory_repo.build_memory_version_row(
        row,
        version=version,
        verified_by=actor,
        verified_at=verified_at,
        verified_sha256=sha if actor else "",
        # Populate the stored hash on the way past so the row's own column
        # agrees with the attestation (a row holding the DEFAULT reads '0').
        content_sha256=sha,
    )
    await memory_repo.insert_versions_over_heads([new_row], [row], ch=get_client(), exact=True)
    # The caller waits for the durable attestation, not for the ranking signal. The
    # embeddings mirror (a FINAL read of the row's vector plus a second committed insert,
    # best-effort by contract) runs after this answer on the request's loop, and the next
    # embedding write covers a loss. Three chained round trips (~11 s p50) become one.
    _schedule_mirror(row, verified=bool(actor), version=version, content_sha256=sha)
    return version


def _schedule_mirror(row: MemoryRow, *, verified: bool, version: int, content_sha256: str) -> None:
    """Run the embeddings mirror after the response (drained at shutdown)."""
    from server.memory.app import after_write

    after_write.schedule(
        _mirror_verified_to_embeddings(
            row, verified=verified, version=version, content_sha256=content_sha256
        ),
        name="memory.verify.mirror",
    )


async def _mirror_verified_to_embeddings(
    row: MemoryRow, *, verified: bool, version: int, content_sha256: str
) -> None:
    """Re-emit the key's live embedding rows with `verified` set so trust-aware ranking
    sees the attestation: every column and the stored vectors carried (no re-embed).
    Best-effort: the attestation on loom.memory is the source of truth; a miss here
    (a crash, a failed insert) is healed by orphan_vector_reconcile's drift step."""
    import server.memory.store as memory_repo
    from server.memory.domain.memory_types import is_embedded

    if not is_embedded(row.memory_type, row.sensitivity):  # a 'high' head keeps no vector
        return
    try:
        key = identity_key(row)
        await memory_repo.reemit_embedding_rows_for_keys(
            [
                (
                    key,
                    {
                        "verified": 1 if verified else 0,
                        "version": version,
                        "expires_at": row.expires_at,
                    },
                )
            ],
            ch=get_client(),
            of_content={key: content_sha256},
        )
    except Exception as e:  # noqa: BLE001 — the ranking mirror is best-effort
        log.warning("memory.verify: embedding mirror failed (non-fatal): %s", e)
