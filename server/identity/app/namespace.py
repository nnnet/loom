"""Namespace registry handlers: register, list, get, delete, browse.

Self-service membership is namespace_membership.py, snapshot/restore
namespace_snapshot.py, taxonomy and categories namespace_catalog.py.

Wire models live in server/identity/api/models.py; the Operation registry is
in server/identity/api/ops_namespace.py.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from clickhouse_connect.driver.exceptions import ClickHouseError

from server.auth import identity_index
from server.auth.aliases import lowered, subject_aliases
from server.auth.claim_codes import CLAIMED_TAG
from server.auth.grant_claims import account_change, retention_clauses_change
from server.auth.sharing import PERSONAL_ALIAS, is_collection, is_personal
from server.core import grant_cache
from server.core.ch import CHClient, get_client
from server.core.cursors import decode_bound_key, encode_bound_key
from server.core.datetimes import naive_utc_now_seconds
from server.core.errors import (
    BackendUnavailableError,
    BadConfigError,
    HoldsUnreadableError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.naming import (
    RESERVED_REFUSED,
    SSO_NAMESPACE_PREFIX,
    is_reserved_name,
    reserved_for_sso,
)
from server.core.principals import COLLECTION_PREFIX
from server.core.retention_stamps import EPOCH
from server.identity.api.models import (
    NamespaceBrowseInput,
    NamespaceBrowseOutput,
    NamespaceDeleteInput,
    NamespaceDeleteOutput,
    NamespaceGetInput,
    NamespaceGetOutput,
    NamespaceListInput,
    NamespaceListOutput,
    NamespaceRegisterInput,
    NamespaceRegisterOutput,
    _BrowseEntry,
    _NamespaceEntry,
)
from server.identity.app import (
    namespace_kinds,
    registration,
    retention_stamp,
    user_corrections_switch,
)
from server.identity.domain import join_policy as _jp
from server.identity.domain.account_ties import owner_moved
from server.identity.store import grants as grants_repo
from server.identity.store import namespace_guides
from server.identity.store import namespaces as namespaces_repo
from server.identity.store import retention as retention_repo
from server.knowledge.api.models_anchors import DocumentRulesOut
from server.knowledge.app import client_channel, document_rules, legal_holds
from server.knowledge.app.sources import (
    deactivate_namespace_sources,
    is_personal_namespace,
    sources_lease,
)
from server.knowledge.domain.legal_holds import HoldsUnreadable, unreadable_message
from server.memory.app import namespace_retrieval_defaults as _rd
from server.memory.domain import code_change, curator, review_policy
from server.observability import audit, budget
from server.observability.budget_shape import note_budget_shape
from server.operations.base import Role, grant_rank

if TYPE_CHECKING:
    from server.auth.jwt import AuthInfo

log = logging.getLogger(__name__)


def resolve_subject(input_subject: str | None = None) -> str:
    """Return the caller's identity for a self-service op.

    Reads the request-scoped auth ContextVar; falls back to an explicit
    `subject` field in dev mode. Raises `ValidationError` when neither
    is available.
    """
    from server.auth.context import current_auth

    auth = current_auth()
    if auth is not None and auth.subject:
        return auth.subject
    if input_subject:
        return input_subject
    # Single-user mode has no authenticated caller; synthesize a stable
    # identity so self-service ops work without auth scaffolding.
    from server.settings import settings

    if settings.effective_identity_provider() == "single-user":
        return "you"
    from server.core.errors import ValidationError

    raise ValidationError(
        "no authenticated caller; either supply a JWT (with "
        "LOOM_AUTH_REQUIRED=true) or pass `subject` in the request body"
    )


async def _is_admin(auth: AuthInfo | None, org: str, namespace: str, caller: str) -> bool:
    """ADMIN on (org, namespace). An authenticated caller is decided by the
    canonical check, so a scoped token's ns_roles entry is its ceiling there;
    with auth off the caller's own grant decides, as it always has."""
    from server.auth.authz import _lookup_grant, row_in_scope

    if auth is not None:
        return await row_in_scope(org, namespace, Role.ADMIN)
    grant_role = await _lookup_grant(org, namespace, caller)
    return grant_role is not None and grant_role.value >= Role.ADMIN.value


async def insert_admin_grant(ch: CHClient, org: str, namespace: str, subject: str) -> None:
    """Insert the admin grant of the namespace `subject` created, or restored a snapshot
    into, on `(org, namespace)`: for `subject`, or a delegated token's creator
    (`registration.admin_grantee`), granted by that grantee, as `grant_self_admin` does. A
    restore into a namespace that exists writes it again.

    Idempotent — re-inserting replaces the prior row on RMT merge.
    """
    now = datetime.now(UTC).replace(tzinfo=None)
    grantee = registration.admin_grantee(namespace, subject)
    await grants_repo.insert_rows(
        [
            {
                "org": org,
                "namespace": namespace,
                "subject": grantee,
                "role": "admin",
                "granted_at": now,
                "granted_by": grantee,
                "revoked_at": None,
                "version": time.time_ns(),
            }
        ],
        ch=ch,
    )


def registry_row(
    input: NamespaceRegisterInput,
    existing: dict[str, Any] | None,
    now: datetime,
    *,
    retention_lowered: bool = False,
    retention_lengthened: bool = False,
) -> dict[str, Any]:
    """The loom.namespaces row `namespace.register` writes for `input`.

    One builder for every path that creates a registry row — the register handler and the
    first-write auto-registration — so a row born from a bare write carries the same
    defaults and preserve-on-update rules as one born from the form. The row is the whole
    write: per-namespace TTL policy is never applied here, so inserting it issues no ALTER.
    """
    # The traffic class rides the row as the onboarding kit's tag `traffic_class:<value>`
    # (one tag; a re-registration replaces it); a bench class with no explicit kind registers
    # the namespace as bench, so the namespace gc worker retires it by idleness.
    # Lazy: the auto-register module imports the operation registry, which imports this one.
    from server.auth.agents import TAG_PREFIX as MACHINE_TAG
    from server.identity.app.namespace_autoregister import classify_kind

    # A workload trust's mark is the trust's to give, and an agent claim's mark the
    # claim's: dropped from the form, carried forward from the row. Only a trust's
    # mark binds the owner.
    stored = [str(t) for t in (existing or {}).get("tags") or [] if str(t).startswith(MACHINE_TAG)]
    trust_made = [t for t in stored if t != CLAIMED_TAG]
    tags = [t for t in input.tags if not str(t).startswith(MACHINE_TAG)] + stored
    kind = input.kind
    if input.traffic_class:
        from server.observability.traffic_class import TAG_PREFIX

        tags = [t for t in tags if not str(t).startswith(TAG_PREFIX)]
        tags.append(f"{TAG_PREFIX}{input.traffic_class}")
        if kind is None and input.traffic_class == "bench":
            kind = "bench"
    # Preserve the logging toggle on omit (None) — a settings-only re-register must not
    # silently re-enable a disabled namespace. A BRAND-NEW namespace starts False:
    # transcript capture is opt-in, so it waits for someone to ask for it rather than
    # arriving on and relying on the owner to notice and refuse.
    logging_on = (
        input.conversation_logging_enabled
        if input.conversation_logging_enabled is not None
        else (bool(existing["conversation_logging_enabled"]) if existing else False)
    )
    return {
        "org": input.org,
        "namespace": input.namespace,
        # An agent's namespace is bound to the agent (its exchange checks it).
        "owner_email": existing["owner_email"] if existing and trust_made else input.owner_email,
        "description": _set_or_stored(input.description, existing, "description", ""),
        # A collection's title is collection.create's to set; never from this form.
        "title": str((existing or {}).get("title") or ""),
        # A fresh row with no explicit kind is classified by name, the same call the
        # first-write hook makes, so registering a bench-prefixed name first and writing
        # to it second lands the same row as the bare write would.
        "kind": kind or (existing or {}).get("kind") or classify_kind(input.namespace),
        "tags": tags,
        # The classification is carried forward, never set from the form. A restricted row
        # stays restricted through every settings write; widening is a separate, audited
        # operator step.
        "classification": str((existing or {}).get("classification") or "standard"),
        # The join policy is carried forward unless the form set it; a settings-only write
        # never resets how a namespace is joined.
        "join_policy": (
            input.join_policy
            if input.join_policy is not None
            else str((existing or {}).get("join_policy") or "inherit")
        ),
        # The retrieval defaults are carried forward unless the form set them; `{}` (all
        # knobs unset) stores '' and clears them.
        "retrieval_defaults": (
            _rd.serialize(input.retrieval_defaults)
            if input.retrieval_defaults is not None
            else str((existing or {}).get("retrieval_defaults") or "")
        ),
        # …and a restricted row is never public, whatever the form said.
        "visibility": (
            "private"
            if str((existing or {}).get("classification") or "standard") == "restricted"
            else _set_or_stored(input.visibility, existing, "visibility", "private")
        ),
        "active": _set_or_stored(input.active, existing, "active", True),
        # No reader left; the full row still carries the stored value.
        "auto_promote_enabled": bool((existing or {}).get("auto_promote_enabled") or False),
        "conversation_logging_enabled": logging_on,
        "conversation_logging_set_at": _logging_set_at(input, existing, logging_on),
        # Tri-state (None = inherit the server default): an omitted value keeps the
        # stored choice, so an unrelated settings write never resets someone's
        # privacy choice; an explicit null returns it to inherit. The write below
        # calls `capture_consent.invalidate`, so a toggle skips the 60 s cache.
        "capture_generation_io": _sent_or_stored(input, existing, "capture_generation_io"),
        "coverage_sweep": _sent_or_stored(input, existing, "coverage_sweep"),
        "user_corrections": _set_or_stored(
            input.user_corrections, existing, "user_corrections", None
        ),
        "consolidation_enabled": _set_or_stored(
            input.consolidation_enabled, existing, "consolidation_enabled", False
        ),
        "daily_cost_cap_usd": _set_or_stored(
            input.daily_cost_cap_usd, existing, "daily_cost_cap_usd", 0.0
        ),
        "daily_user_cost_cap_usd": _set_or_stored(
            input.daily_user_cost_cap_usd, existing, "daily_user_cost_cap_usd", 0.0
        ),
        "budget_alert_inbox": _set_or_stored(
            input.budget_alert_inbox, existing, "budget_alert_inbox", ""
        ),
        "reminder_inbox": _set_or_stored(input.reminder_inbox, existing, "reminder_inbox", ""),
        # Same tri-state rule: an explicit null inherits LOOM_CONFLICT_THRESHOLD.
        "conflict_threshold": _sent_or_stored(input, existing, "conflict_threshold"),
        "retention_days": _set_or_stored(input.retention_days, existing, "retention_days", 0),
        "warm_days": _set_or_stored(input.warm_days, existing, "warm_days", 0),
        **_retention_change(input, existing, now, retention_lowered, retention_lengthened),
        "requires_approval": _set_or_stored(
            input.requires_approval, existing, "requires_approval", False
        ),
        "rerank_endpoint": _set_or_stored(input.rerank_endpoint, existing, "rerank_endpoint", ""),
        "rerank_prompt_template": _set_or_stored(
            input.rerank_prompt_template, existing, "rerank_prompt_template", ""
        ),
        "classify_endpoint": _set_or_stored(
            input.classify_endpoint, existing, "classify_endpoint", ""
        ),
        "classify_prompt_template": _set_or_stored(
            input.classify_prompt_template, existing, "classify_prompt_template", ""
        ),
        "default_conflict_policy": _set_or_stored(
            input.default_conflict_policy, existing, "default_conflict_policy", "auto_reinforce"
        ),
        "captured_conflict_policy": _form_value_or_stored(
            input, existing, "captured_conflict_policy", "manual_review"
        ),
        "captured_conflict_confidence": _form_value_or_stored(
            input, existing, "captured_conflict_confidence", 0.98
        ),
        "auto_promote_gate": str((existing or {}).get("auto_promote_gate") or "k_supporters"),
        "evidence_threshold": int((existing or {}).get("evidence_threshold") or 5),
        # Preserved unless the form set it.
        "proposal_policy": (
            _serialize_proposal_policy(input.proposal_policy)
            if input.proposal_policy is not None
            else str((existing or {}).get("proposal_policy") or "")
        ),
        "code_change_policy": _set_or_stored(
            input.code_change_policy, existing, "code_change_policy", ""
        ),
        # Preserved unless the form set it, a mode this build does not know included.
        "curator_mode": _set_or_stored(input.curator_mode, existing, "curator_mode", ""),
        # Preserved unless the form set it, a rule this build does not know included.
        "review_policy": (
            review_policy.stored(input.review_policy)
            if input.review_policy is not None
            else str((existing or {}).get("review_policy") or "")
        ),
        # Preserve auth fields written by self_signup, else a
        # settings-only update wipes the user's login silently.
        "contact_email": ((existing or {}).get("contact_email") or ""),
        "password_hash": ((existing or {}).get("password_hash") or ""),
        "released_aliases": list((existing or {}).get("released_aliases") or []),
        # Not on the form: a re-register keeps the namespace's own override and birth date.
        "duplicate_threshold": (existing or {}).get("duplicate_threshold"),
        "created_at": (existing or {}).get("created_at") or now,
        "updated_at": now,
    }


def _logging_set_at(
    input: NamespaceRegisterInput, existing: dict[str, Any] | None, logging_on: bool
) -> int:
    """When the Record conversations switch was last changed, in epoch milliseconds: now
    when this write sends the flag and the row is new or held the other value, else the
    stored stamp (0 for a new row). A settings save that leaves the switch alone keeps
    the stamp, so no member is told about recording again. An off sent to a row that is
    off with no stamp is stamped too: `logging_never_set` would otherwise rest on this
    call's audit row, which lands after the answer."""
    stored = int((existing or {}).get("conversation_logging_set_at") or 0)
    if input.conversation_logging_enabled is None:
        return stored
    unchanged = (
        existing is not None and bool(existing.get("conversation_logging_enabled")) == logging_on
    )
    if unchanged and (logging_on or stored):
        return stored
    return int(time.time() * 1000)


def _retention_change(
    input: NamespaceRegisterInput,
    existing: dict[str, Any] | None,
    now: datetime,
    retention_lowered: bool,
    retention_lengthened: bool = False,
) -> dict[str, Any]:
    old = existing or {}
    before = (int(old.get("retention_days") or 0), int(old.get("warm_days") or 0))
    after = (
        before[0] if input.retention_days is None else int(input.retention_days),
        before[1] if input.warm_days is None else int(input.warm_days),
    )
    return retention_change(
        existing, after, now, lowered=retention_lowered, lengthened=retention_lengthened
    )


def retention_change(
    existing: dict[str, Any] | None,
    after: tuple[int, int],
    now: datetime,
    *,
    lowered: bool,
    lengthened: bool,
) -> dict[str, Any]:
    """When the namespace's own retention or tiering last changed, and when a change last
    shortened (`lowered`) or lengthened (`lengthened`) what its rows keep, both judged by
    the caller: the `retention_recalc` worker follows a lowering, and the TTL clauses hold
    a lengthening until its restamp. Carried forward when `after`, the new
    (retention_days, warm_days), is what `existing` holds."""
    old = existing or {}
    before = (int(old.get("retention_days") or 0), int(old.get("warm_days") or 0))
    changed = old.get("retention_changed_at") or EPOCH
    lowered_at = old.get("retention_lowered_at") or EPOCH
    lengthened_at = old.get("retention_lengthened_at") or EPOCH
    if after != before:
        changed = now
        if lowered:
            lowered_at = now
        if lengthened:
            lengthened_at = now
    return {
        "retention_changed_at": changed,
        "retention_lowered_at": lowered_at,
        "retention_lengthened_at": lengthened_at,
    }


def _set_or_stored(value: Any, existing: dict[str, Any] | None, column: str, fresh: Any) -> Any:
    """`value` when the caller set it, else the stored column, else a fresh row's `fresh`."""
    if value is not None:
        return value
    stored = (existing or {}).get(column)
    return fresh if stored is None else stored


def _switch(value: Any) -> bool | None:
    """A stored tri-state switch as served: None when never set."""
    return None if value is None else bool(value)


def _sent_or_stored(
    input: NamespaceRegisterInput, existing: dict[str, Any] | None, field: str
) -> Any:
    """A tri-state setting whose None means inherit: the sent value, even an
    explicit null, else the stored one (None on a fresh row)."""
    if field in input.model_fields_set:
        return getattr(input, field)
    return (existing or {}).get(field)


def _form_value_or_stored(
    input: NamespaceRegisterInput, existing: dict[str, Any] | None, field: str, fresh: Any
) -> Any:
    """An omitted settings field keeps the row read under account_change; an explicit
    field value is the administrator's edit. Fresh rows use the field's default."""
    if field in input.model_fields_set:
        return getattr(input, field)
    stored = (existing or {}).get(field)
    return fresh if stored is None else stored


def _serialize_proposal_policy(policy: Any) -> str:
    from server.memory.domain.proposal_policy import serialize_policy

    return serialize_policy(policy)


def _parse_proposal_policy(raw: Any) -> Any:
    from server.memory.domain.proposal_policy import parse_policy

    return parse_policy(raw)


def refuse_curator_mode(row: dict[str, Any]) -> None:
    """Refuse the registry row `row` when it holds a curator mode other than `off` where
    no pass may read: a namespace of another kind holds no memory, and a person's own
    namespace is never read by one. `off` is taken everywhere. `row` is the row the call
    writes: a mode the call omits is kept from the stored row, so it is judged with the
    kind and the owner the same call gives the namespace."""
    mode = curator.stored_mode(row["curator_mode"])
    if mode == curator.MODE_OFF:
        return
    namespace, kind = row["namespace"], row["kind"]
    turn_off = f"send curator_mode {curator.MODE_OFF!r}"
    if kind != "memory":
        raise ValidationError(
            f"only a memory namespace takes curator_mode {mode!r}, and this call leaves "
            f"{namespace!r} a {kind} namespace holding it; {turn_off}"
        )
    # Claimed at signup whether the row is active or soft-deleted: a restore reactivates
    # a soft-deleted row with every column it holds.
    if is_personal_namespace(namespace, claimed_at_signup=row["owner_email"] == namespace):
        raise ValidationError(
            f"{namespace!r} is a person's own namespace and takes no curator mode but "
            f"{curator.MODE_OFF!r}, and this call leaves it holding {mode!r}; {turn_off}, "
            "or set the mode on a shared namespace",
            code="PERSONAL_NAMESPACE",
        )


async def admit_review_policy_change(after: str, ch: CHClient) -> str:
    """Refuse a change of the namespace's review rule to the stored `after` unless a
    person makes it, and a turn-on unless the server requires sign-in and every live
    replica enforces the rule. Answers the person's actor, which the change's audit row
    names. The caller has passed the admin check."""
    from server.auth.context import current_auth
    from server.auth.machines import fleet_at
    from server.core.errors import AuthInsufficientError, OverloadedError
    from server.identity.app import reviewers
    from server.memory.domain import trust
    from server.settings import settings

    person = reviewers.person()
    if person is None:
        principal = current_auth()
        if principal is not None and principal.subject:
            raise AuthInsufficientError("Only a person can change a namespace's review policy.")
        raise ValidationError("Sign in to change a namespace's review policy.", reason="signed_out")
    if review_policy.rule_on(after):
        if not settings.auth_actually_required():
            raise ValidationError(
                "This server does not require sign-in, so independent review cannot be turned on.",
                reason="signed_out",
            )
        # An older build stores what the rule refuses, and an unread fleet refuses.
        if not await fleet_at(ch, review_policy.REVIEW_POLICY_MIGRATION):
            raise OverloadedError(
                "not every replica enforces the review policy; retry after the rollout",
                retry_after_s=30,
            )
    note_budget_shape("review_policy")
    return trust.actor_for(person.subject, is_service_account=False)


def _is_auto_registered_owner(existing: dict[str, Any], caller: str) -> bool:
    """True when `existing` was written by the first-write hook and `caller` is the owner it
    named."""
    from server.identity.app.namespace_autoregister import AUTO_REGISTER_TAG

    tags = [str(t) for t in (existing.get("tags") or [])]
    owner = str(existing.get("owner_email") or "")
    return AUTO_REGISTER_TAG in tags and bool(caller) and owner == caller


async def require_admin_of_existing(
    existing: dict[str, Any],
    org: str,
    namespace: str,
    caller: str,
    *,
    visibility: str | None,
    owner_may_complete: bool = True,
) -> None:
    """Refuse `caller` unless it may rewrite the registered (active or soft-deleted) row
    `existing`: the check `namespace.register` and `namespace.restore` both apply.
    `owner_may_complete=False` (a restore, which writes grants) refuses the
    auto-registered owner who holds no admin: completing the registration grants
    nothing, a restore would grant them, and anyone else, any role."""
    from server.auth.context import current_auth

    auth = current_auth()
    # A restricted row is updated only by a principal who passes the two-factor ADMIN
    # check for it — a flat admin whose claim is `*`, the auto-registered owner and an
    # inherited grant do not qualify — and it never becomes public.
    if str(existing.get("classification") or "standard") == "restricted":
        from server.auth.authz import UnwieldedRefusal, restricted_refusal, unwielded_note
        from server.core.errors import AuthInsufficientError

        if auth is not None and (
            refused := await restricted_refusal(auth, Role.ADMIN, org, namespace)
        ):
            # Where wielding a held platform_admin would pass, the gate says so.
            noted = isinstance(refused, UnwieldedRefusal)
            refusal = f"{caller!r} cannot update {org}/{namespace}"
            raise AuthInsufficientError(unwielded_note(refusal, noted, auth)) from refused
        if visibility == "public":
            raise AuthInsufficientError(
                f"{org}/{namespace} is restricted and cannot be made public"
            )
    # A first write's row names its writer owner (none on a name in use), who may complete
    # the form while nobody else holds a live grant there (the form sets who may join);
    # anyone else needs admin.
    owner_completes = (
        owner_may_complete
        and _is_auto_registered_owner(existing, caller)
        and not await grants_repo.held_by_another(
            org, namespace, await subject_aliases(org, caller), ch=get_client()
        )
    )
    if not owner_completes and not await _is_admin(auth, org, namespace, caller):
        raise await registration.not_admin_error(org, namespace, caller)


def refuse_sso_name(namespace: str) -> None:
    """A new namespace may not take a name single sign-on creates from an email."""
    if reserved_for_sso(namespace):
        raise ValidationError(
            f"'{SSO_NAMESPACE_PREFIX}' names are reserved for the accounts single sign-on creates"
        )


def refuse_unwritable_name(namespace: str) -> None:
    """A collection, an end user's personal one included, is reached only through its
    grants; no namespace operation writes its rows. `@me` names one only once the gate
    maps it, so the literal name is refused too. A mirror's or a code store's name is the
    index's alone."""
    if is_collection(namespace) or namespace == PERSONAL_ALIAS:
        raise ValidationError("a collection is changed with the collection operations only")
    if is_reserved_name(namespace):
        raise ValidationError(RESERVED_REFUSED)


async def _refuse_foreign_inboxes(input: NamespaceRegisterInput) -> None:
    """Refuse an inbox setting that names anything but a task inbox this namespace owns:
    whoever reads the inbox reads what the namespace sends there. An ownership read that
    fails raises, so an inbox that cannot be checked is not stored."""
    from server.tasks.app.budget_notifications import inbox_owned_by

    for field in ("budget_alert_inbox", "reminder_inbox"):
        inbox = getattr(input, field)
        if inbox and not await inbox_owned_by(input.org, input.namespace, inbox):
            raise ValidationError(
                f"{field} must name an existing task inbox owned by this namespace"
            )


async def _refuse_warm_days_without_a_volume(input: NamespaceRegisterInput, ch: Any) -> None:
    """A `warm_days` no table could apply is refused, not stored: no managed table's
    storage policy has the warm volume, as on ClickHouse Cloud, which has none."""
    if not input.warm_days:
        return
    from server.settings import settings
    from server.storage.retention_overrides import warm_volume_tables

    try:
        tables = await warm_volume_tables(ch, settings)
    except (ClickHouseError, OSError) as e:
        raise BackendUnavailableError("the storage policies could not be read") from e
    if not tables:
        raise ValidationError(
            f"warm_days needs the warm volume {settings.tiering_warm_volume_name!r} in a "
            "managed table's storage policy; none has it"
        )


async def _judge_retention(
    input: NamespaceRegisterInput, existing: dict[str, Any] | None, ch: Any
) -> tuple[bool, bool]:
    """Whether the call's `retention_days` shortens, and whether it lengthens, what the
    namespace's rows keep on some table, which depends on its org's default."""
    old_days = int((existing or {}).get("retention_days") or 0)
    if input.retention_days in (None, old_days):
        return False, False
    from server.settings import settings
    from server.storage.retention_overrides import lengthens_retention, lowers_retention

    new_days = int(input.retention_days)
    try:
        org_days = (await retention_repo.org_days([input.org], ch=ch)).get(input.org, 0)
    except (ClickHouseError, OSError) as e:
        raise BackendUnavailableError("the retention state could not be read") from e
    return (
        lowers_retention(settings, old_days, new_days, org_days),
        lengthens_retention(settings, old_days, new_days, org_days),
    )


async def _refuse_table_ttl_under_holds(
    input: NamespaceRegisterInput, existing: dict[str, Any] | None
) -> None:
    """Refuse turning on or changing the namespace's own retention while a legal hold of
    it is active, where that retention reaches the documents or their chunks: a table
    TTL deletes by age and cannot honour a hold. Called under the namespace's directory
    row, which `knowledge.legal_hold.place` takes before it writes a hold."""
    from server.storage.retention_overrides import namespace_retention_applies

    old_days = int((existing or {}).get("retention_days") or 0)
    if not input.retention_days or input.retention_days == old_days:
        return
    if not (
        namespace_retention_applies("loom.documents") or namespace_retention_applies("loom.chunks")
    ):
        return
    try:
        held = await legal_holds.active_hold_count(input.org, input.namespace)
    except HoldsUnreadable as e:
        raise HoldsUnreadableError(unreadable_message("holds")) from e
    if held:
        raise BadConfigError(
            "This namespace has active legal holds, and a namespace retention deletes "
            "documents by age, which can't honour them. Use a source's retention instead.",
            reason="table_ttl",
            ttl="namespace",
            retention_days=input.retention_days,
        )


@asynccontextmanager
async def retention_admitted(
    row: dict[str, Any], existing: dict[str, Any] | None, lengthens: bool, ch: Any
) -> AsyncIterator[None]:
    """Hold the write of `row` under the retention admission its change needs. Under the
    Postgres authority a lengthening must fit the hold lists; on a ClickHouse-only
    deployment a new or changed value of the namespace's own must keep every TTL under
    `max_query_size`. Neither checks a change that only shrinks the clauses."""
    from server.storage import retention_admission, retention_state

    stamped = retention_state.stamped_clauses()
    old = existing or {}
    grows = any(row[c] and row[c] != int(old.get(c) or 0) for c in ("retention_days", "warm_days"))
    if not (lengthens if stamped else grows):
        yield
        return
    org, namespace = row["org"], row["namespace"]
    async with retention_clauses_change():
        try:
            if stamped:
                await retention_admission.admit(ch, org, namespace)
            else:
                await retention_admission.admit_named(
                    ch, org, namespace, int(row["retention_days"]), int(row["warm_days"])
                )
        except (ClickHouseError, OSError) as e:
            raise BackendUnavailableError("the retention state could not be read") from e
        yield


async def _applies_by(ch: Any, org: str, lowers: bool, lengthens: bool) -> datetime | None:
    """The estimate `retention_applies_by` answers; None when it cannot be read, since
    the change itself is written."""
    from server.storage import retention_admission

    try:
        return await retention_admission.applies_by(ch, org, lowers=lowers, lengthens=lengthens)
    except (ClickHouseError, OSError):
        log.warning("namespace.register: the retention estimate for %s could not be read", org)
        return None


def _forget_cached_settings(org: str, namespace: str) -> None:
    """Drop this replica's cached copies of the namespace's settings, so a change a user
    just made applies to its next request here instead of waiting out each cache's 60 s
    TTL. Non-fatal: the caches expire on their own regardless."""
    try:
        from server.observability import capture_consent as _consent

        _consent.invalidate(org, namespace)
    except Exception:  # noqa: BLE001 — the cache expires on its own
        pass
    try:
        from server.memory.app import coverage_sweep_gate as _sweep_gate

        _sweep_gate.invalidate(org, namespace)
    except Exception:  # noqa: BLE001 — the cache expires on its own
        pass
    from server.memory.app.proposals import invalidate_policy

    invalidate_policy(org, namespace)
    user_corrections_switch.forget(org, namespace)
    budget.forget(org, namespace)


def _reactivated(existing: dict[str, Any] | None, row: dict[str, Any]) -> dict[str, Any] | None:
    """The stored row of an account with a contact email that a register puts back to
    active (`active=True` on a soft-deleted row), else None."""
    if existing is None or existing.get("active") or not row["active"]:
        return None
    return existing if existing.get("contact_email") else None


async def handle_namespace_register(
    input: NamespaceRegisterInput,
) -> NamespaceRegisterOutput:
    from server.auth.authz import identity_write

    ch = get_client()
    caller = resolve_subject()
    refuse_unwritable_name(input.namespace)

    # Create-or-update. Fresh row ⇒ caller (a delegated token: its creator) becomes
    # admin; existing row ⇒ only an admin may update it. The whole stored row is read, so
    # every setting the call omits (and the login fields the form never carries) is
    # written forward.
    # Held from the read to the write: a release or a password set rewrites the row too.
    async with account_change(input.org, input.namespace):
        existing = await namespaces_repo.fetch_row(input.org, input.namespace, ch=ch)

        if existing is not None:
            await require_admin_of_existing(
                existing, input.org, input.namespace, caller, visibility=input.visibility
            )
            if owner_moved(existing, input.owner_email):
                # The account's login signs in as its owner, and the claim cap ties the
                # owner to the email: neither may move to someone else here.
                raise PreconditionFailedError(
                    f"{input.namespace!r} is an account with a login, owned by "
                    f"{existing.get('owner_email')!r}: send that owner_email to update its "
                    "settings. To hand it to someone else, release it (loom claim-release), "
                    "which ends its grants and its login."
                )
        else:
            refuse_sso_name(input.namespace)
            if await registration.refused_as_in_use(input.org, input.namespace, ch=ch):
                raise await registration.not_admin_error(input.org, input.namespace, caller)

        await _refuse_foreign_inboxes(input)
        await _refuse_warm_days_without_a_volume(input, ch)
        await _refuse_table_ttl_under_holds(input, existing)
        now = naive_utc_now_seconds()
        lowers, lengthens = await _judge_retention(input, existing, ch)
        row = registry_row(
            input, existing, now, retention_lowered=lowers, retention_lengthened=lengthens
        )
        refuse_curator_mode(row)
        await user_corrections_switch.admit_user_corrections_change(input, existing, ch)
        rule_was = str((existing or {}).get("review_policy") or "")
        rule_by = (
            await admit_review_policy_change(row["review_policy"], ch)
            if row["review_policy"] != rule_was
            else ""
        )
        # resolved and judged first: a repository the caller cannot read, or a change
        # the review refuses, refuses the whole call
        change = await document_rules.rules_change(
            input.org,
            document_repo=input.document_repo,
            document_auto_anchors=input.document_auto_anchors,
            protected_prefixes=input.protected_prefixes,
            document_review=input.document_review,
        )
        setter = document_rules.review_setter()
        if change is not None:
            await document_rules.admit_rules_change(
                input.org, input.namespace, change, actor=setter
            )
        # An account this call reactivates gets its row of the router's email-to-org index
        # first, and one it deactivates loses it after (`identity_index.account_gone`).
        revived = _reactivated(existing, row)
        indexed = identity_index.bounded() if revived else nullcontext()
        async with retention_admitted(row, existing, lengthens, ch), indexed:
            if revived:
                await identity_index.account_reactivated(revived, input.org)
            with identity_write(input.org):
                # A changed rule is in the table before the call answers: the next
                # write, through any replica, reads it.
                await ch.insert(
                    "loom.namespaces",
                    [row],
                    settings={"async_insert": 0, "wait_for_async_insert": 1} if rule_by else None,
                )
        if rule_by:
            await audit.emit(
                "namespace.review_policy",
                org=input.org,
                namespace=input.namespace,
                actor=rule_by,
                subject={
                    "from": review_policy.served(rule_was),
                    "to": review_policy.served(row["review_policy"]),
                },
            )
    retention_stamp.forget(input.org, input.namespace)
    # The claim cap reads which accounts tie a person's spellings from this table.
    await grant_cache.changed(input.org)
    if existing is not None and existing.get("active") and not row["active"]:
        await identity_index.account_gone(str(existing.get("contact_email") or ""), input.org)
    # The class this row implies is what the next request in this process runs as — no
    # re-read.
    from server.identity.app.traffic_class_registry import note_registered

    note_registered(input.org, input.namespace, row)
    # The next search in this process runs the defaults just written — no re-read, no wait
    # for the cache to expire.
    _rd.note_registered(input.org, input.namespace, row)

    if existing is None:
        await insert_admin_grant(ch, input.org, input.namespace, caller)

    # Per-tag config registry; the underlying column is `memory_type`.
    if input.tag_registry:
        rows = [
            {
                "org": input.org,
                "namespace": input.namespace,
                "memory_type": cfg.memory_type,
                "retention_days": cfg.retention_days,
                "dedup_threshold": cfg.dedup_threshold,
                "hot_quota": cfg.hot_quota,
                "conflict_policy": cfg.conflict_policy or "",
                "created_at": now,
                "updated_at": now,
            }
            for cfg in input.tag_registry
        ]
        await ch.insert(
            "loom.namespace_types",
            rows,
            settings={"async_insert": 0, "wait_for_async_insert": 1},
        )

    _forget_cached_settings(input.org, input.namespace)

    # Per-namespace TTL policy is NOT re-applied here. The namespace row is the source of
    # truth; the supervisor's retention_reconcile worker recomposes the table TTLs on its
    # timer and alters only the tables whose clause changed. Inline, it would be one
    # full-table mutation per managed table per registration (hundreds an hour on ClickHouse
    # Cloud from bench namespaces alone).

    return NamespaceRegisterOutput(
        registered=True,
        namespace=input.namespace,
        updated_at=now,
        visibility=row["visibility"],
        retention_applies_by=await _applies_by(ch, input.org, lowers, lengthens),
        review_policy=review_policy.served(row["review_policy"]),
        document_rules=await _document_rules_set(input, change, setter),
    )


async def _document_rules_set(
    input: NamespaceRegisterInput, change: document_rules.RulesChange | None, actor: str
) -> DocumentRulesOut | None:
    """Store the document rules the call names, as `actor`, once its namespace is
    registered; None when it names none."""
    if change is None:
        return None
    note_budget_shape("document_rules")
    return await document_rules.set_namespace_rules(
        input.org,
        input.namespace,
        change,
        actor=actor,
        channel=client_channel.resolve(None, actor=actor),
    )


async def handle_namespace_list(input: NamespaceListInput) -> NamespaceListOutput:
    from server.auth.context import collection_clause

    # A collection shows only to whom its grants reach, org admins included;
    # a platform admin sees every one.
    collections_where, params = await collection_clause(input.org)
    where = ["org = {org:String}" + collections_where]
    params.update({"org": input.org, "lim": input.limit + 1})
    scope = ("namespace.list", input.org, str(input.active_only), *input.tags)
    if input.cursor:
        where.append("namespace > {after:String}")
        params["after"] = decode_bound_key(input.cursor, scope)
    if input.active_only:
        where.append("active = true")
    if input.tags:
        where.append("hasAny(tags, {tags:Array(String)})")
        params["tags"] = input.tags
    rows = await get_client().query_all(
        f"""
        SELECT namespace, kind, owner_email, description, tags, active,
               conversation_logging_enabled,
               capture_generation_io,
               coverage_sweep,
               consolidation_enabled,
               daily_cost_cap_usd, daily_user_cost_cap_usd, budget_alert_inbox,
               reminder_inbox,
               conflict_threshold,
               retention_days, warm_days,
               toString(visibility) AS visibility,
               curator_mode,
               review_policy,
               user_corrections,
               created_at, updated_at
        FROM loom.namespaces FINAL
        WHERE {" AND ".join(where)}
        ORDER BY namespace
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    page = rows[: input.limit]
    next_cursor = None
    if len(rows) > input.limit:
        next_cursor = encode_bound_key(scope, str(page[-1]["namespace"]))
    return NamespaceListOutput(
        rows=[
            _NamespaceEntry(
                kind=str(r.get("kind") or "memory"),
                namespace=r["namespace"],
                owner_email=r["owner_email"],
                description=r["description"],
                tags=list(r["tags"]),
                active=bool(r["active"]),
                consolidation_enabled=bool(r.get("consolidation_enabled") or False),
                daily_cost_cap_usd=float(r.get("daily_cost_cap_usd") or 0.0),
                daily_user_cost_cap_usd=float(r.get("daily_user_cost_cap_usd") or 0.0),
                budget_alert_inbox=str(r.get("budget_alert_inbox") or ""),
                reminder_inbox=str(r.get("reminder_inbox") or ""),
                conflict_threshold=(
                    float(r["conflict_threshold"]) if r["conflict_threshold"] is not None else None
                ),
                retention_days=int(r.get("retention_days") or 0),
                warm_days=int(r.get("warm_days") or 0),
                visibility=r.get("visibility") or "private",
                curator_mode=curator.stored_mode(r.get("curator_mode")),
                review_policy=review_policy.served(r.get("review_policy")),
                user_corrections=_switch(r.get("user_corrections")),
                created_at=r["created_at"],
                # An auto-registered row's version is the epoch; it was last changed when made.
                updated_at=max(r["updated_at"], r["created_at"]),
            )
            for r in page
        ],
        next_cursor=next_cursor,
        truncated=next_cursor is not None,
    )


async def handle_namespace_get(input: NamespaceGetInput) -> NamespaceGetOutput:
    row = await get_client().query_one(
        """
        SELECT namespace, kind, owner_email, description, tags, active,
               conversation_logging_enabled, conversation_logging_set_at,
               capture_generation_io,
               coverage_sweep,
               consolidation_enabled,
               daily_cost_cap_usd, daily_user_cost_cap_usd, budget_alert_inbox,
               reminder_inbox,
               conflict_threshold,
               retention_days, warm_days,
               toString(visibility) AS visibility,
               requires_approval,
               toString(join_policy) AS join_policy,
               retrieval_defaults,
               ifNull(rerank_endpoint, '') AS rerank_endpoint,
               ifNull(classify_endpoint, '') AS classify_endpoint,
               ifNull(default_conflict_policy, '') AS default_conflict_policy,
               ifNull(captured_conflict_policy, 'manual_review') AS captured_conflict_policy,
               ifNull(captured_conflict_confidence, 0.98) AS captured_conflict_confidence,
               proposal_policy,
               code_change_policy,
               curator_mode,
               review_policy,
               user_corrections,
               toString(classification) AS classification,
               created_at, updated_at,
               (SELECT any(retention_days) FROM loom.org_retention FINAL
                WHERE org = {org:String}) AS org_retention_days
        FROM loom.namespaces FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
        LIMIT 1
        """,
        params={"org": input.org, "ns": input.namespace},
    )
    if row is None:
        return NamespaceGetOutput(found=False, namespace=input.namespace)
    # Per-tag registry rows live on a sibling table (loom.namespace_types).
    # Fetch them out-of-band so the caller sees the full config in one
    # round-trip.
    from server.memory.app.namespace_types import list_type_configs
    from server.settings import settings

    ns_retention = int(row.get("retention_days") or 0)
    # The namespace's own value, else its org's default, else the deployment's.
    effective_conv_retention = (
        ns_retention
        or int(row.get("org_retention_days") or 0)
        or max(0, settings.retention_conversations_days)
    )

    tag_registry, guides, ownership, rules = await asyncio.gather(
        list_type_configs(input.org, input.namespace),
        namespace_guides.summaries(input.org, [input.namespace]),
        _ownership(input.org, input.namespace, row),
        document_rules.served_of(input.org, input.namespace),
    )
    guide = guides.get(input.namespace) or {"revision": 0, "summary": ""}
    rules_note = await document_rules.rules_note(input.org, input.namespace, rules)
    return NamespaceGetOutput(
        found=True,
        namespace=row["namespace"],
        owner_email=row["owner_email"],
        kind=str(row.get("kind") or "memory"),
        description=row["description"],
        tags=list(row["tags"]),
        active=bool(row["active"]),
        capture_generation_io=_switch(row.get("capture_generation_io")),
        coverage_sweep=_switch(row.get("coverage_sweep")),
        user_corrections=_switch(row.get("user_corrections")),
        conversation_logging_enabled=(
            # Absent column reads as off, matching the gate in
            # conversation_repo.namespace_logging_enabled — the dashboard's
            # Conversations page must not show the Record conversations switch
            # on for a namespace that isn't recording.
            False
            if row.get("conversation_logging_enabled") is None
            else bool(row["conversation_logging_enabled"])
        ),
        conversation_logging_set_at=int(row.get("conversation_logging_set_at") or 0),
        own=ownership.own,
        own_with_personal_token=ownership.own_with_personal_token,
        logging_never_set=ownership.logging_never_set,
        consolidation_enabled=bool(row.get("consolidation_enabled") or False),
        daily_cost_cap_usd=float(row.get("daily_cost_cap_usd") or 0.0),
        daily_user_cost_cap_usd=float(row.get("daily_user_cost_cap_usd") or 0.0),
        budget_alert_inbox=str(row.get("budget_alert_inbox") or ""),
        reminder_inbox=str(row.get("reminder_inbox") or ""),
        conflict_threshold=(
            float(row["conflict_threshold"]) if row["conflict_threshold"] is not None else None
        ),
        retention_days=ns_retention,
        effective_retention_conversations_days=effective_conv_retention,
        warm_days=int(row.get("warm_days") or 0),
        visibility=row.get("visibility") or "private",
        requires_approval=bool(row.get("requires_approval", False)),
        join_policy=str(row.get("join_policy") or "inherit"),
        effective_join_policy=_jp.effective_join_policy(row),
        retrieval_defaults=_rd.parse(row.get("retrieval_defaults")) or None,
        rerank_endpoint=row.get("rerank_endpoint") or "",
        classify_endpoint=row.get("classify_endpoint") or "",
        default_conflict_policy=row.get("default_conflict_policy") or "auto_reinforce",
        captured_conflict_policy=row.get("captured_conflict_policy") or "manual_review",
        captured_conflict_confidence=float(row.get("captured_conflict_confidence") or 0.98),
        proposal_policy=_parse_proposal_policy(row.get("proposal_policy")),
        code_change_policy=code_change.policy_of(str(row.get("code_change_policy") or "")),
        curator_mode=curator.stored_mode(row.get("curator_mode")),
        review_policy=review_policy.served(row.get("review_policy")),
        tag_registry=tag_registry,
        # Only on the found branch: the transport's restricted gate has already admitted the
        # caller to this row, so the word says nothing the caller could not read.
        classification=("restricted" if row.get("classification") == "restricted" else "standard"),
        guide_revision=int(guide["revision"]),
        guide_summary=str(guide["summary"]),
        document_rules=rules,
        document_rules_note=rules_note,
        created_at=row["created_at"],
        updated_at=max(row["updated_at"], row["created_at"]),
    )


@dataclass(frozen=True, slots=True)
class _Ownership:
    own: bool
    own_with_personal_token: bool
    logging_never_set: bool


async def _ownership(org: str, namespace: str, row: dict[str, Any]) -> _Ownership:
    """Whether the namespace is the caller's own and, if not, whether a "My coding agent"
    token of this token's person would be; and, in an own namespace whose recording is
    off with no stored change time, whether anybody ever set the switch. A soft-deleted
    namespace is nobody's own, as `check_may_set_logging` reads it."""
    from server.auth.context import current_auth
    from server.auth.own_namespace import caller_owns, creator_owns

    auth = current_auth()
    owner = str(row.get("owner_email") or "") if row.get("active") else ""
    if not await caller_owns(org, namespace, owner, auth):
        return _Ownership(
            own=False,
            own_with_personal_token=await creator_owns(org, namespace, owner, auth),
            logging_never_set=False,
        )
    unset = not row.get("conversation_logging_enabled") and not row.get(
        "conversation_logging_set_at"
    )
    return _Ownership(
        own=True,
        own_with_personal_token=False,
        logging_never_set=unset and await _never_audited(org, namespace),
    )


async def _never_audited(org: str, namespace: str) -> bool:
    """No audit row ever set the namespace's recording switch. An unread audit log
    answers False: "never set" lets a plugin turn recording on, so it fails closed."""
    try:
        return not await namespaces_repo.logging_ever_set(org, namespace)
    except Exception as e:  # noqa: BLE001 — an unread audit reads as "set" and never fails the get
        log.warning("recording switch audit unread for %s/%s: %s", org, namespace, e)
        return False


async def namespace_title(org: str, namespace: str) -> str:
    """The namespace's directory title, else its name: how a notice to people outside
    Loom names it. A failed read raises."""
    labels = await namespaces_repo.labels(org, [namespace])
    return (labels.get(namespace) or {}).get("title") or namespace


async def namespace_is_own(org: str, namespace: str, auth: AuthInfo | None = None) -> bool:
    """Whether `namespace` is the caller's own (`caller_owns`), for a caller that holds only
    its name: one primary-key read of its directory row, no cache, so a changed owner
    applies on the next call. A failed read, an unknown and a soft-deleted namespace are
    not own: own is a privilege."""
    from server.auth.context import current_auth
    from server.auth.own_namespace import caller_owns
    from server.settings import settings

    auth = current_auth() if auth is None else auth
    if not settings.auth_actually_required():
        return True
    try:
        row = await namespaces_repo.fetch_row(org, namespace)
    except Exception as e:  # noqa: BLE001 — own is a privilege: an unread row is not own
        log.warning("own-namespace read failed for %s/%s: %s", org, namespace, e)
        return False
    if not row or not row.get("active"):
        return False
    return await caller_owns(org, namespace, str(row.get("owner_email") or ""), auth)


async def handle_namespace_delete(
    input: NamespaceDeleteInput,
) -> NamespaceDeleteOutput:
    """Soft-delete a namespace.

    Writes a new ReplacingMergeTree row with `active=false`. Existing
    data in `loom.memory` / `loom.knowledge` etc. is untouched —
    callers who want the data deleted should issue an
    `erasure.request(scope_type='namespace', scope_value=<ns>)` first.

    Idempotent: deleting an already-inactive namespace returns
    `deleted=False`. Deleting a namespace that was never registered
    writes no directory row (returns deleted=False). Registered or not, the
    namespace's document sources are retired, their credentials cleared.
    A collection is refused: it goes with what it holds, through
    `collection.delete`.
    """
    if is_personal(input.namespace):
        # It goes with its user's erasure, which also takes the user's id off its row.
        raise ValidationError("a personal collection goes only with its user's erasure")
    if is_collection(input.namespace):
        raise ValidationError("a collection is deleted with collection.delete, with what it holds")
    return await delete_namespace(input.org, input.namespace)


async def delete_namespace(org: str, namespace: str) -> NamespaceDeleteOutput:
    """`namespace.delete`'s write, and `collection.delete`'s once its purge ran."""
    from server.auth.authz import identity_write

    ch = get_client()
    # The sources lease first, as code.repo.remove takes it, so an add sees the delete.
    async with sources_lease(org, namespace), account_change(org, namespace):
        # Read under the lock a placement writes under: a hold placed first refuses the
        # delete, and one placed after finds the namespace removed (`namespace_gc` then
        # skips it while the hold is active).
        from server.knowledge.app.legal_holds import assert_namespace_not_held

        await assert_namespace_not_held(org, namespace, removal="delete")
        # SELECT * so the soft-delete row mirrors EVERY column forward; a
        # partial RMT insert would reset omitted columns to schema defaults.
        existing = await namespaces_repo.fetch_row(org, namespace, ch=ch)
        # A source never outlives its namespace with its credential.
        retired = await deactivate_namespace_sources(org, namespace)
        now = naive_utc_now_seconds()
        if existing is None:
            # A collection whose create stopped before its directory row still
            # has a tree row the gate admits by: retire it.
            from server.identity.app.collections import retire

            closed = is_collection(namespace) and await retire(org, namespace)
            return NamespaceDeleteOutput(
                deleted=closed, namespace=namespace, updated_at=now, sources_retired=retired
            )
        active = bool(existing.get("active", False))
        if active:
            row = dict(existing)
            row["active"] = False
            # Never behind the row it replaces: on a tie the row inserted last wins.
            row["updated_at"] = max(now, existing["updated_at"])
            with identity_write(org):
                await ch.insert("loom.namespaces", [row])
            namespace_kinds.forget(org, namespace)  # its fan-outs here stop reading it at once
        if existing.get("kind") == "collection":
            # The tree last, and on every delete: only it decides access, so a
            # delete cut short before it is retried (the gate still admits it)
            # and closes the collection then. Retiring twice changes nothing.
            from server.identity.app.collections import retire

            await retire(org, namespace)
        if not active:
            return NamespaceDeleteOutput(
                deleted=False, namespace=namespace, updated_at=now, sources_retired=retired
            )
    # The claim cap reads which accounts tie a person's spellings from this table.
    await grant_cache.changed(org)
    await identity_index.account_gone(str(existing.get("contact_email") or ""), org)
    return NamespaceDeleteOutput(
        deleted=True, namespace=namespace, updated_at=now, sources_retired=retired
    )


_Standing = Literal["none", "pending", "member"]


async def _my_standing(org: str, subject: str) -> dict[str, tuple[_Standing, str]]:
    """namespace → (my_status, my_role) from the live rows `subject` holds under any of
    their spellings, the rows `namespace.join` counts as theirs (`holds_live_row`; under
    their own spelling alone when the directory cannot be read, `subject_aliases`):
    `member` with the highest role for an active grant, `pending` for a request alone."""
    rows = await get_client().query_all(
        """
        SELECT namespace, role, ifNull(status, '') AS status
        FROM loom.namespace_grants FINAL
        WHERE org = {org:String} AND lower(subject) IN {subjects:Array(String)}
          AND revoked_at IS NULL
        """,
        params={"org": org, "subjects": lowered(await subject_aliases(org, subject))},
    )
    out: dict[str, tuple[_Standing, str]] = {}
    for r in rows:
        ns, role = str(r["namespace"]), str(r.get("role") or "")
        held = out.get(ns)
        if str(r.get("status") or "active") == "pending":
            out.setdefault(ns, ("pending", ""))
        elif held is None or held[0] == "pending" or grant_rank(role) > grant_rank(held[1]):
            out[ns] = ("member", role)
    return out


def _delegated_role(
    auth: Any, org: str, namespace: str, *, creator_role: str, own_role: str, restricted: bool
) -> str:
    """A delegated token's `my_role`: the role its gate admits it at, from its creator's
    active role and its own (`authz.delegated_role`); "" for none."""
    from server.auth.authz import delegated_role, grant_role

    role = delegated_role(
        auth,
        org,
        namespace,
        creator=grant_role(creator_role),
        own=grant_role(own_role),
        restricted=restricted,
    )
    return "" if role is None else role.name.lower()


async def _restricted_names(org: str) -> set[str] | None:
    """Every namespace of `org` restricted by its directory row or its repository
    config; None when the directory cannot be read."""
    from server.auth.directory import ClassificationUnavailable, directory

    try:
        names = set(await directory().restricted_set(org))
    except ClassificationUnavailable:
        return None
    return names | directory().restricted_code_namespaces(org)


def _guide_shown(row: dict[str, Any], role: str, hidden: set[str] | None) -> bool:
    """Whether a directory row shows its guide's summary: a public row's to the
    org, a private code row's (listed to everyone) to a caller listed with a role
    there (`my_role`, a delegated token's as its gate admits it), and never a
    restricted row's, whose reads take a token naming it. Unknown restrictions
    (`hidden` None) show none."""
    if hidden is None or str(row["namespace"]) in hidden:
        return False
    return row.get("visibility") == "public" or bool(role)


# `join_policy.effective_join_policy` resolving to approval: the word itself, or `inherit` on a
# row that is not public or asks for approval.
_APPROVAL_SQL = (
    "(toString(n.join_policy) = 'approval' OR (toString(n.join_policy) = 'inherit' "
    "AND NOT (toString(n.visibility) = 'public' AND NOT n.requires_approval)))"
)


async def handle_namespace_browse(
    input: NamespaceBrowseInput,
) -> NamespaceBrowseOutput:
    """List the namespaces of an org a person may join — the directory users
    page through.

    Discoverable rows are `visibility = public` plus every standard code namespace (a code
    index is joined, not inherited, so it must be findable even where an operator left the
    row private). A `closed` row is listed only with `include_closed`, and then only to a
    caller with a grant or request there (a delegated token's own or its creator's), a flat
    admin or a caller with auth off, as `code.repos` lists one; a restricted
    namespace (by its directory row or its repository config) is not listed (its existence
    is part of what is kept), except a restricted repository (a `code` directory row) whose
    rule resolves to approval, which a person may find and ask for. Each row carries the
    resolved join policy and the caller's standing on it, so a client can render Join /
    Request / Pending without a second call: for a delegated token, its own grant or request,
    which its leave or withdraw ends, and the role its gate admits (`authz.delegated_role`),
    as `code.repos` reports them. Member counts come from a LEFT JOIN against
    `namespace_grants FINAL`, so an empty namespace shows `0` rather than omitting the row.
    """
    where = [
        "n.org = {org:String}",
        "n.active = true",
        "(toString(n.visibility) = 'public' OR (ifNull(n.kind, 'memory') = 'code'))",
        # A restricted row stays out of the directory, as the join answers a stranger there,
        # except a restricted *repository* whose rule resolves to approval
        # (`join_policy.listed_when_restricted`), so a person can find it and ask; its
        # contents stay behind the grant. Restricted by its directory row or, as the join
        # reads it too, its repository config.
        "((toString(n.classification) != 'restricted' "
        "AND n.namespace NOT IN {config_restricted:Array(String)}) "
        f"OR (ifNull(n.kind, 'memory') = 'code' AND {_APPROVAL_SQL}))",
    ]

    # A collection is never joined (its grants open it), so it is not in the directory.
    where.append("NOT startsWith(n.namespace, {col_prefix:String})")
    params: dict[str, Any] = {
        "org": input.org,
        "lim": input.limit,
        "col_prefix": COLLECTION_PREFIX,
    }
    from server.auth.context import current_auth
    from server.auth.directory import directory
    from server.code.domain.index.repos import RegistryUnread, derived_once, repo_for_namespace

    auth = current_auth()
    # A member under any spelling. A delegated token's gate reads its creator's rows, and
    # its leave or withdraw its own, so both are read.
    creator = auth.creator if auth is not None else ""
    who = creator or resolve_subject(None)
    if creator and auth is not None and auth.subject != creator:
        gate_standing, own_standing = await asyncio.gather(
            _my_standing(input.org, creator), _my_standing(input.org, auth.subject)
        )
    else:
        gate_standing = own_standing = await _my_standing(input.org, who) if who else {}
    # To a caller with no grant or request there, `namespace.join` answers a closed row as
    # an absent name, so it is kept in SQL, before the LIMIT, as a restricted one is: a
    # page's length must not tell one is there either. A flat admin sees them all (adopt),
    # and so does a caller with auth off, as `code.repos` lists every entry to one.
    if not (input.include_closed and (auth is None or auth.has_role(Role.ADMIN))):
        where.append(
            "(toString(n.join_policy) != 'closed' OR n.namespace IN {closed_shown:Array(String)})"
        )
        params["closed_shown"] = (
            sorted(set(gate_standing) | set(own_standing)) if input.include_closed else []
        )
    # the restricted names, then each code row is asked for its entry
    with derived_once():
        hidden = await _restricted_names(input.org)
        params["config_restricted"] = sorted(directory().restricted_code_namespaces(input.org))
        if input.query:
            match = [
                "positionCaseInsensitive(n.namespace, {q:String}) > 0",
                "positionCaseInsensitive(n.description, {q:String}) > 0",
            ]
            # A guide summary matches only where the row shows it, in SQL, before the
            # LIMIT: whether a row (or a page's other rows) comes back must not spell out
            # a summary the caller may not see. Unknown restrictions match none.
            if hidden is not None:
                match.append(
                    "(toString(n.visibility) = 'public' "
                    "AND n.namespace NOT IN {hidden:Array(String)} "
                    f"AND n.namespace IN ({namespace_guides.SUMMARY_MATCH_SQL}))"
                )
                params["hidden"] = sorted(hidden)
            where.append("(" + " OR ".join(match) + ")")
            params["q"] = input.query
        if input.kinds:
            where.append("ifNull(n.kind, 'memory') IN {kinds:Array(String)}")
            params["kinds"] = list(input.kinds)
        rows = await get_client().query_all(
            f"""
            SELECT
                n.namespace AS namespace,
                n.description AS description,
                n.kind AS kind,
                n.owner_email AS owner_email,
                n.requires_approval AS requires_approval,
                toString(n.visibility) AS visibility,
                toString(n.join_policy) AS join_policy,
                n.created_at AS created_at,
                ifNull(g.member_count, 0) AS member_count
            FROM (SELECT * FROM loom.namespaces FINAL) AS n
            LEFT JOIN (
                SELECT org, namespace, count(DISTINCT subject) AS member_count
                FROM loom.namespace_grants FINAL
                WHERE revoked_at IS NULL
                GROUP BY org, namespace
            ) AS g
            ON g.org = n.org AND g.namespace = n.namespace
            WHERE {" AND ".join(where)}
            ORDER BY member_count DESC, namespace
            LIMIT {{lim:UInt32}}
            """,
            params=params,
        )
        guides = await namespace_guides.summaries(input.org, [str(r["namespace"]) for r in rows])

        out: list[_BrowseEntry] = []
        for r in rows:
            policy = _jp.effective_join_policy(r)
            standing: tuple[_Standing, str] = gate_standing.get(r["namespace"], ("none", ""))
            status, own_role = own_standing.get(r["namespace"], ("none", ""))
            role = standing[1]
            # With the restrictions unread, the gate refuses every namespace but a repository
            # its config restricts: none is listed with a role, understated, never overstated.
            if creator:
                role = (
                    ""
                    if hidden is None
                    else _delegated_role(
                        auth,
                        input.org,
                        r["namespace"],
                        creator_role=standing[1],
                        own_role=own_role,
                        restricted=r["namespace"] in hidden,
                    )
                )
            is_code = str(r.get("kind") or "memory") == "code"
            try:  # a label: none until the registry is read and skipped entries are known
                cfg = repo_for_namespace(input.org, r["namespace"]) if is_code else None
            except RegistryUnread:
                cfg = None
            guide = guides.get(r["namespace"]) if _guide_shown(r, role, hidden) else None
            out.append(
                _BrowseEntry(
                    kind=str(r.get("kind") or "memory"),
                    namespace=r["namespace"],
                    description=r["description"],
                    owner_email=r["owner_email"],
                    member_count=int(r["member_count"]),
                    requires_approval=bool(r.get("requires_approval", False)),
                    created_at=r["created_at"],
                    join_policy=policy,
                    visibility=str(r.get("visibility") or "public"),
                    my_status=status,
                    my_role=role,
                    repo=str(getattr(cfg, "repo", "") or ""),
                    branch=str(getattr(cfg, "git_branch", "") or ""),
                    guide_revision=int(guide["revision"]) if guide else 0,
                    guide_summary=str(guide["summary"]) if guide else "",
                )
            )
    return NamespaceBrowseOutput(rows=out)
