"""Holding a write instead of refusing it, under the Postgres authority.

The `memory.set` and `memory.update_by_id` ops (never an in-process caller of the write
path, which needs its commit) hold a write that failed in one of two ways: its embedder did
not answer after its retries (ProviderUnavailableError: a write calls no other model), or
its admission check reached `pg_admission_deadline_ms` (memory.set's only), its verdict
still moving (AdmissionDeadlineError) or the commits it must measure not yet in ClickHouse
(AdmissionBehindError). The write is stored in `loom.memory_held_writes` (`pg_held.hold`)
and answers `admission: "held"` with its `held_id`; reads serve what the key held before,
and `memory.held_status` answers what became of it. A write that is not held answers the
error it failed with; which writes are never held:
docs/architecture/storage-authority.md#held-writes.
"""

from __future__ import annotations

import dataclasses
import json
from typing import Any

from server.auth.authz import row_in_scope
from server.auth.context import current_auth
from server.auth.jwt import AuthInfo
from server.core import instances, pg
from server.core.errors import ProviderUnavailableError
from server.core.hashing import sha256_value
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import row_in_read_scope
from server.memory.api.models_crud import (
    MemoryHeldStatusInput,
    MemoryHeldStatusOutput,
    MemorySetInput,
    MemorySetOutput,
    MemoryUpdateByIdInput,
    MemoryUpdateByIdOutput,
)
from server.memory.app import provenance as app_provenance
from server.memory.app.pg_admission import AdmissionBehindError
from server.memory.domain.value_shape import value_shape_advisories
from server.memory.store import MemoryRow, pg_held, pg_publish
from server.memory.store.pg_memory import AdmissionDeadlineError
from server.memory.store.rows import identity_key
from server.operations.base import Role
from server.settings import settings

# What a write may be held on; any other failure, another contention included, answers its
# own error. memory.update_by_id reaches no deadline: it is held on its embedder only.
HOLDABLE: tuple[type[Exception], ...] = (
    AdmissionDeadlineError,
    AdmissionBehindError,
    ProviderUnavailableError,
)


def _hold_reason(error: Exception) -> str:
    return "embedder_unreachable" if isinstance(error, ProviderUnavailableError) else "deadline"


# The ClickHouse migration at which a build admits the held writes and its commits supersede
# or carry them (`252_memory_held_admission.sql`, which has no statement);
# tests/unit/test_held_admission.py ties it to the file.
ADMISSION_MIGRATION = 252


def holding() -> bool:
    """Whether this deployment holds new writes: the Postgres authority, with both bounds
    above 0, once every live replica runs `ADMISSION_MIGRATION` (an older one's commits
    neither supersede nor carry held writes as this build's do, its memory.clear for one; an
    unread fleet holds nothing). The admission runs either way, so bounds at 0 drain the
    table."""
    return (
        pg.enabled()
        and settings.pg_held_writes_per_namespace > 0
        and settings.pg_held_writes_per_org > 0
        and instances.every_live_replica_at(ADMISSION_MIGRATION)
    )


def claims_of(auth: AuthInfo | None) -> dict[str, Any]:
    """`auth`'s claims as a hold stores them, as the token carried them: what the admission
    checks again (its grants, its revocation by token, session, subject or parent, and the
    signing key it was verified with); none with auth off. The key's identity is sealed
    under the root secret: an HMAC key's fingerprint is a hash of the key."""
    if auth is None:
        return {}
    claims = dataclasses.asdict(auth)
    signing = claims["signing_authority"]
    claims["signing_authority"] = pg_held.sealed_signing(signing) if signing else None
    return claims


def _round_trips(input: MemorySetInput | MemoryUpdateByIdInput) -> bool:
    """False when a field holds NaN or infinity, which JSON cannot keep: the stored
    request would not be the write its hash names."""
    try:
        json.dumps(input.model_dump(), default=str, allow_nan=False)
    except ValueError:
        return False
    return True


async def hold_set(input: MemorySetInput, error: Exception) -> MemorySetOutput:
    """Hold `input`, a memory.set that failed with `error`, or raise `error` when it
    cannot be held: one whose op committed a revision before the failure is not. Text an
    erasure refused raises that refusal instead (`pg_held.hold`)."""
    if (
        not holding()
        or input.dry_run
        or input.if_match_sha256
        or input.pinned
        or pg_publish.committed()
        or not _round_trips(input)
    ):
        raise error
    sha = sha256_value(input.value)
    answer = MemorySetOutput(
        version=0,
        namespace=input.namespace,
        memory_key=input.memory_key,
        content_sha256=sha,
        admission="held",
        # In the answer the hold stores, so a retry replays them.
        advisories=value_shape_advisories(input.value, input.memory_type),
    )
    write = pg_held.HeldWrite(
        key=identity_key(input),
        operation="memory.set",
        request=input.model_dump(mode="json"),
        principal=claims_of(current_auth()),
        actor=app_provenance.writer_actor(),
        source_class=app_provenance.set_source_class(input),
        content_sha256=sha,
        reason=_hold_reason(error),
    )
    held = await pg_held.hold(write, answer.model_dump(mode="json"))
    if held is None:
        raise error
    answer.held_id = held
    return answer


async def hold_update_by_id(
    input: MemoryUpdateByIdInput, head: MemoryRow, error: Exception
) -> MemoryUpdateByIdOutput:
    """Hold `input`, a memory.update_by_id of `head` that failed with `error`, under
    `head`'s key, or raise `error` when it cannot be held. A conditional update is not
    held, as a conditional memory.set is not: its condition is about the head now; nor is
    one that sends no value, whose text the hold's refusal check would not see. Text an
    erasure refused raises that refusal instead (`pg_held.hold`)."""
    if (
        not holding()
        or input.if_match_sha256
        or input.value is None
        or pg_publish.committed()
        or not _round_trips(input)
    ):
        raise error
    sha = sha256_value(input.value)
    answer = MemoryUpdateByIdOutput(updated=False, content_sha256=sha, admission="held")
    # The reviser's actor, as a committed revision stamps it; a caller's revision keeps the
    # row's class.
    actor = app_provenance.revision_authorship(head, pipeline=False)["actor"]
    source_class = str(head.source_class or "")
    write = pg_held.HeldWrite(
        key=identity_key(head),
        operation="memory.update_by_id",
        request=input.model_dump(mode="json"),
        principal=claims_of(current_auth()),
        actor=actor,
        source_class=source_class,
        content_sha256=sha,
        reason=_hold_reason(error),
        over_version=int(head.version),
    )
    held = await pg_held.hold(write, answer.model_dump(mode="json"))
    if held is None:
        raise error
    answer.held_id = held
    return answer


async def handle_memory_held_status(input: MemoryHeldStatusInput) -> MemoryHeldStatusOutput:
    """What became of a held write. Addressed by an org-wide id: a write outside the
    caller's namespaces or its read scope answers as one that does not exist."""
    row = await pg_held.status(input.org, input.held_id) if pg.enabled() else None
    if row is None:
        return MemoryHeldStatusOutput(found=False)
    if not await row_in_scope(input.org, row["namespace"], Role.VIEWER):
        return MemoryHeldStatusOutput(found=False)
    if not row_in_read_scope(request_scope(), row["user_id"], row["session_id"]):
        return MemoryHeldStatusOutput(found=False)
    revision = row["revision"] or {}
    return MemoryHeldStatusOutput(
        found=True,
        held_id=row["held_id"],
        status=row["verdict"],
        namespace=row["namespace"],
        memory_key=row["memory_key"],
        operation=row["operation"],
        content_sha256=row["content_sha256"],
        reason=row["reason"],
        held_at=row["held_at"],
        decided_at=row["verdict_at"],
        memory_id=str(revision.get("memory_id") or ""),
        version=int(revision.get("version") or 0),
        detail=row["detail"],
    )
