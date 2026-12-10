"""Admitting held writes under the Postgres authority (the `held_admission` worker): each
held write is judged before its commit, its stored claims are checked again, and the write
path runs again under them with no hold, its commit recording the verdict. The order and
why: docs/architecture/storage-authority.md#held-writes."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import logging
import time
from collections import Counter
from typing import Any

from fastapi import HTTPException
from pydantic import TypeAdapter, ValidationError

from server.auth import (
    aliases,
    authz,
    fail_closed,
    keyring,
    login,
    org_issuers,
    revocation,
    scim,
)
from server.auth.authz import Role
from server.auth.context import set_current_auth
from server.auth.gateway import is_end_user
from server.auth.jwt import (
    READ_SCOPES,
    AuthInfo,
    AuthUnavailable,
    OrgIssuersUnavailable,
    TokenError,
)
from server.code.app import member_writes
from server.core import grant_cache, org_registry, pg
from server.core.ch import own_write_reads
from server.core.ch_errors import (
    is_time_limit,
    is_transient_network_error,
    refused_nothing,
)
from server.core.error_summary import error_summary
from server.core.errors import (
    AuthInsufficientError,
    IdentityIncompleteError,
    LoomServerError,
    error_class,
)
from server.core.secrets_at_rest import unseal
from server.identity.domain.read_scope import read_filters_bound, resolve_read_filters
from server.llm import customer
from server.memory.api.models_crud import MemorySetInput, MemoryUpdateByIdInput
from server.memory.store import pg_held, pg_held_admission
from server.memory.store.pg_held_admission import HeldLost, HeldNotAdmitted, Ticket
from server.observability.traffic_class import normalize_class
from server.settings import settings

log = logging.getLogger(__name__)

_AUTH = TypeAdapter(AuthInfo)
# The request model of each operation a hold stores.
_HELD_MODELS: dict[str, type[MemorySetInput] | type[MemoryUpdateByIdInput]] = {
    "memory.set": MemorySetInput,
    "memory.update_by_id": MemoryUpdateByIdInput,
}
# Every role name this build knows, those that grant nothing on a namespace (org_admin)
# included: a write whose role this build knows is judged by it, never left to wait.
_ROLE_NAMES = frozenset(r.name.lower() for r in Role)


class Unreadable(Exception):
    """Stored claims or a request this build does not read back as written: a field or a
    value it does not know. The build that held the write read it, so it waits, with no
    attempt, for a build that reads it, and is never refused or replayed without what this
    build would drop. A field the stored claims or request leave out reads as a token or a
    request without it would."""


async def admit_batch(
    limit: int, lease_s: float, budget_s: float, refused: list[str]
) -> Counter[str]:
    """Lease and admit held writes one namespace's batch at a time, leasing none and
    starting none after `budget_s` seconds and giving each at most that long; a write leased
    and not started is released for a later pass. The count of each verdict recorded
    without a commit, of `committed`, of `dropped` for a write deleted with none, and of
    `waiting` for a write left held. A write of an org that is not active (`refused`, from
    `org_registry.work_refused`) is neither leased nor, once leased, admitted: it waits in
    place for the org."""
    counts: Counter[str] = Counter()
    started = time.monotonic()
    # A pass leases a write once: one skipped behind its key's older write is due again at
    # once, and waits for the next pass rather than being skipped until this pass ends.
    taken: set[str] = set()
    while time.monotonic() - started <= budget_s:
        batch = await pg_held_admission.lease_batch(limit, lease_s, refused=refused, taken=taken)
        if not batch:
            break
        taken.update(ticket.held_id for ticket in batch)
        # The org's group and collection grants are read again once per batch.
        grant_cache.invalidate(batch[0].org, kind=grant_cache.GROUPS)
        grant_cache.invalidate(batch[0].org, kind=grant_cache.COLLECTIONS)
        for i, ticket in enumerate(batch):
            if time.monotonic() - started > budget_s:
                await pg_held_admission.release(batch[i:])
                counts["waiting"] += len(batch) - i
                break
            if not org_registry.takes_work(ticket.org, refused):
                # It keeps its lease and counts no attempt, as a refused item does.
                counts["waiting"] += 1
                continue
            # Its own task, so the claims it binds end with it.
            verdict = await asyncio.create_task(_admit_within(ticket, budget_s))
            counts[verdict or "waiting"] += 1
    return counts


async def _admit_within(ticket: Ticket, seconds: float) -> str | None:
    """`admit(ticket)` within `seconds`, under the org's model calls. One that runs past
    them is cancelled and, unless a commit of it recorded the verdict (`admit`), waits,
    keeping its lease, with no attempt: the write was acknowledged, so a slow embedder,
    ClickHouse or model never refuses it. One whose store fails is left held for a later
    pass."""
    org, namespace, _, user_id, _, _ = ticket.key
    subject = str(ticket.principal.get("subject") or "")
    deadline = asyncio.get_running_loop().time() + seconds
    try:
        with customer.for_org(org, namespace=namespace, subject=subject, user_id=user_id):
            return await admit(ticket, deadline=deadline)
    except TimeoutError:
        log.warning("held_admission: %s ran past %.0f s; it waits", ticket.held_id, seconds)
        return None
    except Exception as e:  # noqa: BLE001 — one write's failure must not stop the batch
        log.warning("held_admission: %s stays held: %s", ticket.held_id, error_summary(e))
        return None


async def admit(ticket: Ticket, *, deadline: float | None = None) -> str | None:
    """Admit `ticket`: the verdict recorded, or None when it stays held (a wait, a deferral,
    a failure to retry) or is no longer this admission's. Once `merged` is recorded, the
    merge's evidence bump runs in what is left of the time: one that runs out is dropped
    (best effort) and the merge still counts. Past `deadline` (the event loop's clock) it
    raises TimeoutError, and a store that fails raises its error, unless a commit of it
    recorded the verdict or may have (`_landed`): a later step that runs out or fails
    undoes nothing."""
    from server.memory.app import conflicts

    with pg_held_admission.admitting(ticket):
        try:
            async with asyncio.timeout_at(deadline):
                verdict = await _judge_and_replay(ticket)
        except Exception as e:
            # Any error: a commit that may have landed is read back, past the deadline,
            # before the error counts. The deadline's TimeoutError carries the cancel that
            # ended it.
            verdict = await _landed(ticket, e.__cause__ if isinstance(e, TimeoutError) else e)
            if verdict is None:
                raise
        owed = pg_held_admission.reinforcement_owed()
    if verdict == "merged" and owed is not None:
        ident, peer, cfg = owed
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout_at(deadline):
                await conflicts.auto_reinforce_peer(ident, peer, ch=None, cfg=cfg)
    return verdict


async def _landed(ticket: Ticket, error: BaseException | None) -> str | None:
    """`committed` when a commit of this admission recorded `ticket`'s verdict. When one
    ended in `error` with its answer lost or cut off in its COMMIT
    (`pg.may_have_committed`), what the held write reads: its verdict, `committed` for
    admitted, or `dropped` when it is gone. None when it is still held, or no commit of it
    may have landed."""
    if pg_held_admission.recorded():
        return "committed"
    if error is None or not pg.may_have_committed(error):
        return None
    row = await pg_held.status(ticket.org, ticket.held_id)
    if row is None:
        return "dropped"  # a drop deletes the row it decides
    if row["verdict"] == "held":
        return None
    return "committed" if row["verdict"] == "admitted" else str(row["verdict"])


async def _judge_and_replay(ticket: Ticket) -> str | None:
    try:
        found = await pg_held_admission.prejudge(ticket)
    except HeldLost:
        return None
    if found is not None:
        return await pg_held_admission.settle(ticket, found)
    try:
        auth = _claims(ticket)
        request = _request(ticket)
    except Unreadable:
        log.info("held_admission: %s waits for a build that reads it as written", ticket.held_id)
        return await pg_held_admission.settle(ticket, "defer")
    try:
        refusal = await _claims_refusal(auth, ticket)
    except Exception as e:  # noqa: BLE001 — a check that cannot be read never admits
        if await _outage(e):
            log.info(
                "held_admission: %s waits on its claims check: %s", ticket.held_id, error_summary(e)
            )
            return await pg_held_admission.settle(ticket, "defer")
        log.warning("held_admission: %s claims check failed: %s", ticket.held_id, error_summary(e))
        return await pg_held_admission.settle(ticket, "defer", failed="ADMISSION_FAILED")
    if refusal is not None:
        return await pg_held_admission.settle(ticket, "refused", detail=refusal)
    return await _replay(ticket, auth, request)


def _plain(value: Any) -> Any:
    """`value` as JSON reads it back, so stored and rebuilt claims compare."""
    return json.loads(json.dumps(value, default=str))


async def _outage(error: Exception) -> bool:
    """A store or list the write reads that is not there yet: a wait, no attempt. That
    includes a timeout, ClickHouse's own included, a ClickHouse state that clears by itself
    (too many queries, Keeper lost), and a connection that failed while ClickHouse answers
    no probe; one that failed while it answers is the request's own, and counts."""
    if isinstance(error, (AuthUnavailable, TimeoutError)):
        return True
    if is_time_limit(error):
        return True
    if isinstance(error, LoomServerError):
        return error_class(error.code, error.status_code)[1]
    return is_transient_network_error(error) or await refused_nothing(error, probe=True)


def _claims(ticket: Ticket) -> AuthInfo | None:
    """The writer's claims as the hold stored them, its signing key's identity unsealed;
    None for a write held with auth off. Raises Unreadable for claims this build does not
    read back as written, or that hold a value it does not know; a claim they leave out
    reads as its default. A key identity that no longer unseals (the root secret rotated
    past it) reads as none, which a deployment requiring auth refuses."""
    if not ticket.principal:
        return None
    claims = dict(ticket.principal)
    sealed = claims.get("signing_authority")
    if sealed is not None:
        if not isinstance(sealed, str):
            raise Unreadable
        opened = unseal(pg_held.SIGNING_PURPOSE, sealed)
        try:
            claims["signing_authority"] = json.loads(opened) if opened else None
        except ValueError:
            raise Unreadable from None
    try:
        auth = _AUTH.validate_json(json.dumps(claims))
    except ValidationError:
        raise Unreadable from None
    rebuilt = _plain(dataclasses.asdict(auth))
    if any(k not in rebuilt or rebuilt[k] != v for k, v in _plain(claims).items()):
        raise Unreadable
    # Values the verifier would refuse or read as none, which this build cannot judge by.
    if auth.read_scope and auth.read_scope not in READ_SCOPES:
        raise Unreadable
    if normalize_class(auth.traffic_class) != auth.traffic_class:
        raise Unreadable
    _, namespace, *_ = ticket.key
    if any(
        ns == namespace and role.strip().lower() not in _ROLE_NAMES for ns, role in auth.ns_roles
    ):
        raise Unreadable
    return auth


def _request(ticket: Ticket) -> MemorySetInput | MemoryUpdateByIdInput:
    """`ticket`'s request as the hold stored it, in a `json` column that keeps the text it
    wrote, numbers included. Raises Unreadable for one this build does not read back as
    written, or of an operation it does not hold; a field it leaves out reads as a request
    without it would."""
    model = _HELD_MODELS.get(ticket.operation)
    if model is None:
        raise Unreadable
    try:
        request = model.model_validate(ticket.request)
    except ValidationError:
        raise Unreadable from None
    if request.model_dump(mode="json", exclude_unset=True) != ticket.request:
        raise Unreadable
    return request


async def _issuer_signs_for(auth: AuthInfo) -> bool:
    """Whether the end user's issuer still signs for its org: a platform issuer the
    deployment names, else the org's own enabled one (`org_issuers`), read as the verifier
    reads it. Raises AuthUnavailable while the org's issuers cannot be read."""
    name = auth.impersonated_by or ""
    issuer = settings.end_user_issuers().get(name)
    if issuer is not None:
        return issuer.signs_for(auth.org)
    try:
        own = await org_issuers.for_token(auth.org, name)
    except LoomServerError as e:
        raise OrgIssuersUnavailable(f"the token issuers of {auth.org!r} cannot be read") from e
    return own is not None and own.signs_for(auth.org)


async def _claims_refusal(auth: AuthInfo | None, ticket: Ticket) -> str | None:
    """Why the stored claims no longer write `ticket` (an error code), or None. Raises
    AuthUnavailable while what decides it cannot be read (the revocation list, the keyring,
    provisioning, a grant). The checks are the verifier's for the token, read now; a token
    that expired since is not refused: the write was accepted while it was valid."""
    org, namespace, *_ = ticket.key
    if auth is None:
        return "AUTH_REQUIRED" if settings.auth_actually_required() else None
    if is_end_user(auth):
        # Its issuer's key is not in the keyring: the issuer must still sign for the org.
        if not await _issuer_signs_for(auth):
            return "AUTH_REVOKED"
    elif auth.impersonated_by and auth.impersonated_by not in settings.trusted_callers_set:
        # A gateway acting for a user (`gateway.effective_auth`) no longer trusted.
        return "AUTH_REVOKED"
    if not is_end_user(auth) and settings.auth_actually_required():
        # The key the token was verified with, retired since (`loom signing-key retire`), or
        # none recorded: refused.
        if not keyring.loaded() or keyring.stale():
            raise AuthUnavailable("the signing keyring is not loaded")
        if auth.signing_authority is None or not auth.signing_authority.current():
            return "AUTH_REVOKED"
    try:
        revocation.check_snapshot(auth)
    except AuthUnavailable:
        raise
    except TokenError:
        return "AUTH_REVOKED"
    if await revocation.claims_revoked(auth):
        return "AUTH_REVOKED"
    try:
        if await scim.refuses_auth(auth):
            return "AUTH_REVOKED"
    except login.SignInUnavailable as e:
        raise AuthUnavailable("SCIM provisioning cannot be read yet") from e
    # A grant removed a moment ago elsewhere refuses: the writer's cached grants are read
    # again (the org's group and collection grants once per batch, `admit_batch`).
    spellings = await aliases.verified_spellings(org, auth.subject)
    grant_cache.invalidate(org, [*spellings, auth.creator, *auth.parent_subjects])
    # The transports' gate for the op, so a code namespace's member is admitted as on the
    # request, and its replay refuses another principal's row as the request would.
    from server.operations.registry import OPERATIONS_BY_NAME

    op = OPERATIONS_BY_NAME[ticket.operation]
    fail_closed.reset()
    try:
        with own_write_reads():
            await authz.check_acted_for(auth, org)
            await member_writes.authorize_op(
                auth, op, org=org, namespace=namespace, **authz.scope_flags(op)
            )
    except PermissionError as e:
        # A grant read that failed refuses a request, but this write was acknowledged: it
        # waits for the store, as for any other outage.
        if getattr(e, "unverified", False) or fail_closed.unreadable():
            raise AuthUnavailable("a grant the claims check needs cannot be read") from e
        return "AUTH_INSUFFICIENT"
    return None


async def _replay(
    ticket: Ticket,
    auth: AuthInfo | None,
    request: MemorySetInput | MemoryUpdateByIdInput,
) -> str | None:
    """Run `ticket`'s op again under `auth`, unheld: its commit to the key judges it."""
    from server.memory.app.update import handle_memory_update_by_id
    from server.memory.app.write import handle_memory_set

    set_current_auth(auth)
    try:
        # The read scope the request had, as the transports bind it.
        scope = resolve_read_filters(
            requested=getattr(request, "read_scope", None),
            user_id=getattr(request, "user_id", None),
            session_id=getattr(request, "session_id", None),
            auth=auth,
        )
    except (AuthInsufficientError, IdentityIncompleteError) as e:
        return await _failed(ticket, e)
    with read_filters_bound(auth, scope):
        fail_closed.reset()
        try:
            applied = True
            if isinstance(request, MemoryUpdateByIdInput):
                applied = (await handle_memory_update_by_id(request)).updated
                memory_id = request.memory_id
            else:
                memory_id = (await handle_memory_set(request)).memory_id
            # A merge names the memory it merged into; its version is 0, as no revision was
            # committed (`memory.held_status`).
            merged_into = {"memory_id": memory_id, "version": 0}
        except HeldLost:
            return None
        except HeldNotAdmitted as e:
            return await pg_held_admission.settle(ticket, e.outcome)
        except Exception as e:
            # A commit that recorded the verdict, or may have, is `admit`'s to read back.
            if pg_held_admission.recorded() or pg.may_have_committed(e):
                raise
            return await _failed(ticket, e)
        if pg_held_admission.recorded():
            return "committed"
        if not applied and fail_closed.unreadable():
            # Its memory's grants could not be read (`namespace_for_id`): an outage.
            return await pg_held_admission.settle(ticket, "defer")
        if not applied:
            # No memory to write where its claims write: it waits, counting an attempt.
            return await pg_held_admission.settle(ticket, "defer", failed="RESOURCE_NOT_FOUND")
        # Nothing committed to the key: a merge, whose peer `admit` reinforces once `merged`
        # is recorded or read back after a lost answer.
        return await pg_held_admission.settle(ticket, "merged", revision=merged_into)


async def _failed(ticket: Ticket, error: Exception) -> str | None:
    """The verdict for a replay that failed before its commit to the key landed: a coded
    answer as `_answered` judges it, an outage a wait (no attempt), anything else a failure
    no wait clears."""
    if isinstance(error, (HTTPException, LoomServerError)):
        return await _answered(ticket, error)
    if await _outage(error):
        # A store the write path reads not answering (a ClickHouse network error, a
        # timeout): the write waits for it, as for its embedder.
        log.info("held_admission: %s waits: %s", ticket.held_id, error_summary(error))
        return await pg_held_admission.settle(ticket, "defer")
    log.warning("held_admission: %s failed: %s", ticket.held_id, error_summary(error))
    return await pg_held_admission.settle(ticket, "defer", failed="ADMISSION_FAILED")


# What holds the org's model calls (its switch, the gateway's setting), which an operator
# clears: the write waits for it as for a setting.
_OPERATOR_CODES = frozenset(hold.code for hold in customer.HOLDS)


async def _answered(ticket: Ticket, error: HTTPException | LoomServerError) -> str | None:
    """The verdict for the write path's coded answer: a wait for an outage, contention, a
    setting or an operator; a refusal for a 4xx about the write; and for any other
    failure an attempt, past `LOOM_PG_HELD_ADMISSION_MAX_ATTEMPTS` a refusal."""
    code, status = _code(error)
    category, retryable = error_class(code, status)
    if retryable or category == "configuration" or code in _OPERATOR_CODES:
        log.info("held_admission: %s waits: %s", ticket.held_id, error_summary(error))
        return await pg_held_admission.settle(ticket, "defer")
    if 400 <= status < 500:
        return await pg_held_admission.settle(ticket, "refused", detail=code)
    log.warning("held_admission: %s failed: %s", ticket.held_id, error_summary(error))
    return await pg_held_admission.settle(ticket, "defer", failed=code)


def _code(error: HTTPException | LoomServerError) -> tuple[str, int]:
    if isinstance(error, LoomServerError):
        return error.code, error.status_code
    detail: Any = error.detail
    code = detail.get("code", "") if isinstance(detail, dict) else ""
    return str(code or "REFUSED"), error.status_code
