"""The admission sequence both transports run for a registry op.

authn → early rate charge (`charge_call`) and one of the org's in-flight slots
(`tenant_slot`; a call whose token names no org takes its slot once authorized)
→ authz target → authz → traffic class → namespace rate tier → what an admitted
call leaves (`admitted`) → read scope → history policy → dispatch. HTTP and MCP
each verify the token and render refusals in their own protocol (a status +
detail, an `isError` tool result); the decisions in between are made here, once:

- `charge_call`: the org and credential buckets, drawn from the verified token
  before any gate reads or writes, so a caller over its rate costs nothing but
  the token check and the parse. A call refused before its handler gets its org
  token back (`server.core.ratelimit.CallerCharge`).

- `authz_target`: the (org, namespace) a call is authorized against, which
  is also what its handler reads. An empty or "-" field is absent. The org is
  the request's, else the op's plane default (code.* / tracker.*), else the
  verified token's own org. A namespace is never authorized without an org:
  that is a refusal (IDENTITY_INCOMPLETE), not a flat-role pass.
- `with_branch_name`: a code op's `namespace` spelled `<repository>@<branch>` becomes
  the namespace of that branch, before validation, so the gate below authorizes the
  namespace it names exactly as it does any other.
- `with_single_user_identity`: on a single-user server, a call with no token
  gets the install's org, and on the everyday memory and search ops
  (SINGLE_USER_FILLED_OPS) its namespace and the op's agent, where it left
  them out; the HTTP body every later phase reads.
- `with_resolved_org` / `with_target`: before validation a blank or "-"
  org is set to the org the call acts in, a blank or "-" namespace is left
  out (validation names a required one) and a padded org or namespace is
  stripped; after authorization an absent optional namespace is set to the
  authorized one, and read-only operations take its absent optional org too.
  The handler therefore reads and writes where the call was
  authorized. A refused default (a member's namespace, or the registry unread)
  sets none and is kept for the request, so the handler refuses too.
- `authorize`: the refusal of `@me` and of a mirror's name first, then the call's
  write deadline (`server.core.write_deadline`), the cell's complete person and
  acted-for check (`authz.check_acted_for`) and the tenancy check
  (`tenancy.ensure_held`), in that order in `tenancy.acted_for_and_held`, then
  first-contact provisioning, the role + namespace gate (`authorize_op`, raising
  PermissionError / IdentityIncompleteError; a scoped token in its own org gets a
  refused default's own refusal instead, and where the deployment sets no default, its
  code call that names no namespace is told which code namespaces it reads; a refusal
  of a caller that reads the namespace ends with the op's `refused_instead`).
- `admitted`: after the namespace rate tier, the restricted-access audit row and the
  first-write registration, so a call the limiter refuses leaves neither.
- `policy`: the history policy gate on the authorized identity (raises
  PolicyForbiddenError).
- `read_scope`: the read scope (token ceiling and pin, narrowed by the
  request), resolved once and bound for the handler's store reads.
- `traffic_class` and `rate_limit`: availability controls. Both FAIL OPEN on
  their own errors — an unclassifiable call is `interactive`, a limiter that
  raises admits the call — and each failure is counted and logged once per
  interval, so a broken limiter is visible without logging every request.
- `handler_refusal`: after the dispatch, a code handler's own refusal of a call that
  names no namespace is told the code namespaces its caller reads, as the gate's is.
- `code_names_rate_limit`: the budget of that lookup, for both refusals. A call that
  names no namespace draws no bucket, so the lookup draws code.repos' from a slot of
  the caller's own. Past it, or when the limiter fails, nothing is read and the refusal
  names none.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from server.auth import agents, org_host, tenancy
from server.code.app.common import (
    NoCodeNamespaceError,
    gate_default_refused,
    name_a_namespace,
    namespaces_field,
    note_gate_default_refused,
    plane_namespace_for,
    plane_org_for,
)
from server.core import fail_open, request_work
from server.core.errors import IdentityIncompleteError
from server.core.logging_config import log_value
from server.core.naming import RESERVED_REFUSED, is_reserved_name, present

if TYPE_CHECKING:
    from server.auth.jwt import AuthInfo
    from server.core.idempotency import CacheHit, Scope
    from server.core.ratelimit import CallerCharge, CheckResult
    from server.operations.base import Operation

log = logging.getLogger("server.transport.gates")

# The org-level ops an end user may call (server/auth/gateway.py):
# make and list collections, read their own standing, and read the static agent guide
# and documentation.
END_USER_ORG_OPS = frozenset(
    {
        "collection.create",
        "collection.list",
        "namespace.list_mine",
        "grants.pending_for_me",
        "mentor.guide",
        "help.search",
        "help.get",
    }
)

# The code a role / namespace refusal carries on both transports: the one the
# SDKs map (`AuthInsufficient`) and docs/reference/errors.md lists.
ROLE_REFUSAL_CODE: Final = "AUTH_INSUFFICIENT"


async def session_content(op: Operation, auth: AuthInfo | None) -> None:
    """Run deployment session protection before any content-bearing side effect."""
    if op.session_content:
        from server.knowledge.app.session_admission import require

        await require(auth)


def _token_org(auth: AuthInfo | None) -> str | None:
    """The verified token's org; for a `*` token, the org of the request's host, if any."""
    org = present(getattr(auth, "org", None)) if auth is not None else None
    return (org_host.current() or None) if org == "*" else org


@dataclass(frozen=True, slots=True)
class Target:
    """Where one call is authorized and what it names.

    `org` / `namespace`: the authorization target (`namespace` is None for
    an op that skips the namespace check or names none). `named_namespace`:
    the namespace the request itself names — the rate limiter's namespace
    tier keys on it, so a call that names none never draws a plane's shared
    bucket. `register_namespace`: the namespace the call acts in, named or the
    plane's default, authorized or not (the reserved-name refusal, the policy
    gate and the ledger read it; a first write registers `namespace`)."""

    org: str | None
    namespace: str | None
    named_namespace: str | None
    register_namespace: str | None


def authz_target(op: Operation, *, org: Any, namespace: Any, auth: AuthInfo | None) -> Target:
    """The authorization target of a call whose request carries `org` /
    `namespace`. Raises IdentityIncompleteError when an authenticated call
    names a namespace with no resolvable org (auth off authorizes nothing)."""
    named_ns = present(namespace)
    resolved_org = resolve_org(op, org, auth)
    note_gate_default_refused(None)
    resolved_ns = named_ns or present(_plane_default(op, resolved_org))
    authz_ns = None if op.skip_namespace_authz else resolved_ns
    if auth is not None and authz_ns is not None and resolved_org is None:
        raise IdentityIncompleteError(
            f"{op.name} names namespace {authz_ns!r} but no org, and the token has no "
            "single org to take it from; put `org` in the request"
        )
    return Target(
        org=resolved_org,
        namespace=authz_ns,
        named_namespace=named_ns,
        register_namespace=resolved_ns,
    )


def _plane_default(op: Operation, org: str | None) -> str:
    """The plane's default namespace for a call naming none, or "" when it is refused
    (a member's namespace, or the registry unread). The refusal is kept for the
    request: an op that skips the namespace check never needs the default, and one
    that reads it refuses (`resolve_code_identity`, `authorize`)."""
    from server.code.domain.index.repos import RegistryUnread
    from server.core.errors import ValidationError

    try:
        return plane_namespace_for(op.name, org)
    except (RegistryUnread, ValidationError) as e:
        note_gate_default_refused(e)
        return ""


def org_for_op(op_name: str, org: Any, auth: AuthInfo | None) -> str | None:
    """The org a call to the op named `op_name` acts in: the request's, else the op's
    plane default (code.* / tracker.*), else the verified token's own single org."""
    return present(org) or present(plane_org_for(op_name)) or _token_org(auth)


def resolve_org(op: Operation, org: Any, auth: AuthInfo | None) -> str | None:
    """`org_for_op` of `op`."""
    return org_for_op(op.name, org, auth)


def with_resolved_org(op: Operation, args: dict[str, Any], auth: AuthInfo | None) -> dict[str, Any]:
    """The arguments to validate, with `org` and `namespace` as the gate reads
    them: an org sent as a blank or "-" string is the org the call acts in, a
    namespace sent as one is left out, and a padded org or namespace is stripped.
    The handler, and a validator that reads the org (an inbox's webhook secret
    names it), then see the tenant the gate authorizes, never the literal "-"
    every token reaches or a padded name an erasure of the org would miss. The
    gate checks no namespace for a blank one, so an op that requires one answers
    VALIDATION_FAILED naming it; one where it is optional runs without it, except
    a `code.*` op, which takes the code namespace (`with_target`). A copy:
    validation, and its own refusal row, read it; every later refusal's ledger
    row reads the arguments as admitted (over HTTP, after the single-user fill
    and the `@me` mapping). A missing, null or non-string value is left for
    validation."""
    update: dict[str, str] = {}
    if isinstance(args.get("org"), str):
        org = resolve_org(op, args["org"], auth)
        if org and org != args["org"]:
            update["org"] = org
    blank_namespace = False
    if isinstance(args.get("namespace"), str):
        namespace = present(args["namespace"])
        blank_namespace = namespace is None
        if namespace and namespace != args["namespace"]:
            update["namespace"] = namespace
    if blank_namespace:
        return {**{k: v for k, v in args.items() if k != "namespace"}, **update}
    return {**args, **update} if update else args


async def may_read(auth: AuthInfo, org: str, namespace: str) -> tuple[bool, bool]:
    """(allowed, unverified): whether the gate admits `auth` to read (org, namespace)
    — the claim, a grant (or an inheriting service account's creator's), the
    org-readable code rule and the restricted two-factor check, decided by
    `check_authorized` alone — and, for a refusal, whether it was made
    because a read it needed failed (server.auth.fail_closed): still
    refused, but the server's failure. A refused subject (`ActedForRefused`) is
    raised: it is no answer about the namespace."""
    from server.auth.authz import ActedForRefused, check_authorized
    from server.operations.base import Role

    try:
        await check_authorized(auth, Role.VIEWER, org=org, namespace=namespace)
    except ActedForRefused:
        raise  # the subject's refusal, not the namespace's: answered as the op gate's
    except PermissionError as e:
        return False, bool(getattr(e, "unverified", False))
    except IdentityIncompleteError:
        return False, False
    return True, False


async def with_branch_name(
    op: Operation, args: dict[str, Any], auth: AuthInfo | None
) -> dict[str, Any]:
    """The arguments with a code op's `namespace` spelled `<repository or
    namespace>@<branch>` replaced by the namespace that indexes that branch
    (`namespace_resolve.resolve_branch`), so HTTP and MCP resolve it alike before
    the gate authorizes the namespace it names, as it authorizes any other. A name
    that is not that form, or names no repository, is left for the gate to refuse; a
    restricted or closed repository the caller is kept from (`namespace_resolve.kept_from`)
    counts as none.
    Raises UnknownBranchError for a branch the caller cannot read, and the gate's
    PermissionError, marked `unverified`, when a read check could not run. A copy."""
    name = args.get("namespace")
    if not (isinstance(name, str) and "@" in name and op.name.startswith("code.")):
        return args
    org = resolve_org(op, args.get("org"), auth)
    if org is None:
        return args
    from server.transport import namespace_resolve as nr

    async def readable(ns: str) -> tuple[bool, bool]:
        return (True, False) if auth is None else await may_read(auth, org, ns)

    async def hidden(ns: str) -> tuple[bool, bool]:
        return (False, False) if auth is None else await nr.kept_from(auth, org, ns)

    resolved = await nr.resolve_branch(org, name.strip(), readable, hidden)
    return {**args, "namespace": resolved} if resolved else args


# Ops whose namespace a no-token single-user call may leave out, mapped to the agent
# filled when it names none ("": none, so the op reads every agent). Each value is
# checked against the op: "http" where it is the writer, or a key read or delete
# that falls back to any agent; "*" where MCP also reads across agents.
SINGLE_USER_FILLED_OPS: Final[dict[str, str]] = {
    "memory.set": "http",
    "memory.append_batch": "http",
    "memory.bulk_set": "http",
    "memory.get": "http",
    "memory.delete": "http",
    "memory.list": "*",
    "memory.history": "*",
    "memory.search": "",
    "memory.search_trace": "",
    "memory.ask": "",
    "memory.update": "",
    "search.query": "",
    "knowledge.search": "",
}


async def with_single_user_identity(
    op: Operation, args: dict[str, Any], auth: AuthInfo | None
) -> dict[str, Any]:
    """The body every later phase of an HTTP call reads, with the install's identity
    where the call left it out: only for a call with no token on a single-user server.
    The org (`caller_org`) on every op but code and tracker ones; the namespace
    (`default_namespace`, as MCP asks it) and the agent on a SINGLE_USER_FILLED_OPS
    op. A field is filled when missing, null, or a string the gates read as absent
    (`_absent`: an agent of "-" is kept)."""
    from server.auth.context import caller_org
    from server.identity.app.caller_home import default_namespace
    from server.settings import settings
    from server.transport.arg_check import did_you_mean, unknown_args

    if auth is not None or settings.effective_identity_provider() != "single-user":
        return args
    # Plane ops keep the plane's identity even when no plane org is configured:
    # their org and namespace name the index, never the install's memory.
    if op.name.startswith(("code.", "tracker.")):
        return args
    org = caller_org(None) or ""
    fill = {"org": org}
    if op.name in SINGLE_USER_FILLED_OPS:
        fill["namespace"] = await default_namespace(None, org)
        names_scope = present(args.get("user_id")) or present(args.get("session_id"))
        # A history's "*" also reads every user and session (a list keeps its user
        # and session filters): a history that names one names its agent.
        if op.name != "memory.history" or not names_scope:
            fill["agent"] = SINGLE_USER_FILLED_OPS[op.name]
    fields = op.input_model.model_fields
    # A key that misspells a field this would fill (`namepsace`) means the call
    # named one: it is not filled, so validation names it instead of the call
    # running in the install's namespace.
    meant = set(did_you_mean(op.input_model, unknown_args(op.input_model, args)).values())
    update = {
        name: value
        for name, value in fill.items()
        if value and name in fields and name not in meant and _absent(name, args.get(name))
    }
    # A blank value the call sent on a field a near-miss key kept from the fill is a
    # missing one, named by validation, never the empty org or agent
    # (`with_resolved_org` leaves out every blank namespace).
    drop = {name for name in fill if name in meant}
    drop = {name for name in drop if isinstance(args.get(name), str) and _absent(name, args[name])}
    if not update and not drop:
        return args
    return {**{k: v for k, v in args.items() if k not in drop}, **update}


def _absent(name: str, value: Any) -> bool:
    """Missing, null, or a string the gates read as no identity. An agent of "-"
    names no agent, which the agents views leave out, so it is kept."""
    if name == "agent" and value == "-":
        return False
    return value is None or (isinstance(value, str) and present(value) is None)


def with_target(op: Operation, input_obj: Any, target: Target) -> Any:
    """Fill an absent optional namespace and a read's org from its target.

    Required fields stay subject to validation. The namespace never becomes a
    code fan-out list. Writes keep their org for stable replay hashes across
    builds, and an explicit identity is never replaced.
    """
    fields = type(input_obj).model_fields
    update: dict[str, str] = {}
    org_field = fields.get("org")
    if (
        op.read_only
        and target.org
        and org_field is not None
        and not org_field.is_required()
        and present(input_obj.org) is None
    ):
        update["org"] = target.org
    ns_field = fields.get("namespace")
    if (
        target.register_namespace
        and ns_field is not None
        and not ns_field.is_required()
        and present(input_obj.namespace) is None
    ):
        update["namespace"] = target.register_namespace
    return input_obj.model_copy(update=update) if update else input_obj


async def authorize(
    op: Operation, auth: AuthInfo | None, target: Target, *, transport: str
) -> None:
    """The role + namespace gate for an authenticated call, fail closed, then
    what an admitted call leaves (restricted-access audit, first-write
    registration). No-op without a principal (auth off), but for `@me`, a mirror's name
    and, on a cell, the tenancy check."""
    from server.auth.sharing import PERSONAL_ALIAS

    # HTTP maps `@me` to the end user's personal collection before this gate;
    # anywhere else it names nothing, and is never a namespace of its own.
    if target.named_namespace == PERSONAL_ALIAS:
        raise PermissionError(f"{PERSONAL_ALIAS!r} names an end user's personal collection")
    # Before the auth-off return: no call names a mirror or a code store, whatever the
    # deployment's auth.
    # The namespace the request names, or the plane default it would register
    # (`authz_target`); other namespace fields are refused where they are read.
    if target.register_namespace and is_reserved_name(target.register_namespace):
        raise PermissionError(RESERVED_REFUSED)
    # A cell serves only the orgs it holds: checked before anything below provisions
    # or writes for the call (docs/architecture/cells.md).
    await tenancy.acted_for_and_held(target.org, auth)
    if auth is None:
        _note_admitted(target)
        return
    from server.auth.answer_tokens import is_answer_token
    from server.auth.authz import scope_flags
    from server.auth.gateway import is_end_user
    from server.auth.personal_namespace import ensure_personal_namespace_cached
    from server.code.app.member_writes import authorize_op
    from server.core import org_registry

    # First contact for a federated subject that never ran self-signup.
    # Idempotent and process-cached; after impersonation, so a trusted caller
    # provisions for the effective user. An end user gets a personal
    # collection instead, the first time a request addresses `@me`.
    if is_end_user(auth):
        # Of the ops no namespace gates, an end user may call only those in
        # END_USER_ORG_OPS: no directory self-service (register, join, browse).
        org_level = op.skip_namespace_authz or op.deployment_scoped
        if org_level and op.name not in END_USER_ORG_OPS:
            raise PermissionError(f"{op.name} is not open to an end user")
    else:
        # A subject a trusted caller may not act for (revoked, deprovisioned, or an `sa:`
        # subject naming no active bot) is refused before anything is provisioned for it
        # (`check_acted_for` admits every other call).
        # The personal namespace is the token's own org's: on a cell, written only
        # where that org is held and its registry row admits it (a platform admin of
        # another org acting here is not). The call itself is judged by its target.
        # An assistant answer only reads, and with auth off its token is minted in
        # whatever org the ask names, so it provisions nothing.
        if not is_answer_token(auth) and (
            auth.org == target.org
            or (await tenancy.is_held(auth.org) and (await org_registry.lookup(auth.org)).admits)
        ):
            await ensure_personal_namespace_cached(
                org=auth.org, subject=auth.subject, is_service_account=auth.is_service_account
            )
    try:
        await authorize_op(auth, op, org=target.org, namespace=target.namespace, **scope_flags(op))
    except IdentityIncompleteError as e:
        # The gate had no namespace to check because the default was refused: answer
        # with that refusal (in the token's own org), not the incomplete-identity one.
        refused = gate_default_refused()
        if refused is None or op.skip_namespace_authz:
            # A code call that names no namespace where the deployment sets no default:
            # the refusal names the code namespaces the token reads.
            if target.org and op.name.startswith("code.") and not op.skip_namespace_authz:
                raise await _naming_readable(e, auth, target.org) from None
            raise
        if auth.org not in ("*", target.org):
            raise PermissionError(
                f"token of org {auth.org!r} cannot act in org {target.org!r}"
            ) from None
        raise refused from None
    except PermissionError as e:
        await _end_with_instead(op, e, auth, target)
        raise
    _note_admitted(target)


async def _end_with_instead(
    op: Operation, refusal: PermissionError, auth: AuthInfo, target: Target
) -> None:
    """End the role gate's `refusal` of `op` with who makes the call and where
    (`Operation.refused_instead`) when the caller reads the namespace. A caller the gate
    keeps out of the namespace gets the refusal as it was, which tells it nothing about
    the namespace. Changed in place, so the refusal keeps its class and `unverified`."""
    from server.auth.authz import reads_for_wording

    if not (op.refused_instead and target.org and target.namespace):
        return
    if not await reads_for_wording(auth, target.org, target.namespace):
        return
    said = str(refusal)
    refusal.args = (f"{said}{'' if said.endswith('.') else '.'} {op.refused_instead}",)


async def _readable_code_namespaces(auth: AuthInfo | None, org: str) -> list[str] | None:
    """The code namespaces of `org` the caller reads, for a refusal that tells it which to
    name: the entries `code.repos` lists to it as readable, so never one it is refused.
    None where they were not read, and the refusal then points to `code.repos` alone: the
    caller's budget for the lookup is spent (`code_names_rate_limit`), which is drawn
    before anything is read, or the listing cannot be read."""
    from server.code.app.repos import readable_namespaces

    if not code_names_rate_limit(auth, org):
        return None
    try:
        return await readable_namespaces(auth, org)
    except Exception as e:  # noqa: BLE001 — the refusal is answered with or without the names
        log.warning("code namespaces of %s unread for a refusal: %s", log_value(org), log_value(e))
        return None


async def _naming_readable(
    refusal: IdentityIncompleteError, auth: AuthInfo, org: str
) -> IdentityIncompleteError:
    """A scoped token's `refusal` on a code call in `org` that names no namespace: the
    same words, then the code namespaces the token reads there (`name_a_namespace`),
    which the body lists as `namespaces` where they were read, as
    `NoCodeNamespaceError`'s does."""
    readable = await _readable_code_namespaces(auth, org)
    return IdentityIncompleteError(
        f"{refusal.message}; {name_a_namespace(readable)}", **namespaces_field(readable)
    )


async def handler_refusal[E: BaseException](
    op: Operation, error: E, auth: AuthInfo | None
) -> E | NoCodeNamespaceError:
    """A handler's `error` as its caller is answered: itself, but for a code op's refusal
    of a call that names no namespace (`NoCodeNamespaceError`), which names the code
    namespaces the caller reads, as `authorize` answers a scoped token's. The handler
    does not know them, and they are read only once it has refused, within the caller's
    budget for the lookup."""
    if not (op.name.startswith("code.") and isinstance(error, NoCodeNamespaceError)):
        return error
    return NoCodeNamespaceError(error.org, await _readable_code_namespaces(auth, error.org))


def _note_admitted(target: Target) -> None:
    from server.core import request_work

    bag = request_work.current()
    if bag is not None:
        bag.admitted = (target.org or "-", target.register_namespace or "-")


async def admitted(op: Operation, auth: AuthInfo | None, target: Target, *, transport: str) -> None:
    """What an admitted call leaves, once `authorize` and the namespace rate tier pass: one
    `namespace.restricted_access` audit row when the target is restricted, then the
    first-write registration of the namespace `authorize` checked (best-effort, so an
    unauthorized or rate-limited write registers nothing; an op that skips the namespace
    check registers nothing here, its handler authorizes what it names). Nothing with auth
    off. Both are waits the op's budget does not price (`request_work.gate_wait`)."""
    if auth is None:
        return
    from server.identity.app.namespace_autoregister import maybe_autoregister
    from server.identity.app.restricted_access import note_restricted_access

    with request_work.gate_wait():
        await note_restricted_access(
            auth, op=op.name, org=target.org, namespace=target.namespace, transport=transport
        )
        await maybe_autoregister(op, org=target.org, namespace=target.namespace, auth=auth)


async def policy(
    op: Operation, target: Target, input_obj: Any, raw_args: dict[str, Any], *, request_id: str
) -> None:
    """The history policy gate, after authorization and before the handler, on the identity
    the handler reads: the authorized org, the namespace the request names, and the
    validated input's agent / user / session. Raises PolicyForbiddenError when an enforcing
    rule denies; a no-op with `LOOM_POLICY_MODE=off` or no rule. Its reads are a wait the
    op's budget does not price (`request_work.gate_wait`)."""
    from server.identity.app.policy_gate import gate

    identity = {
        "org": target.org or "-",
        "namespace": target.register_namespace or "-",
        **{k: str(getattr(input_obj, k, None) or "-") for k in ("agent", "user_id", "session_id")},
    }
    with request_work.gate_wait():
        await gate(op, identity, raw_args, request_id=request_id)


def read_scope(op: Operation, auth: AuthInfo | None, input_obj: Any) -> Any:
    """Resolve the call's read scope and bind it for the request
    (`server.identity.domain.read_scope`; the rules are in
    docs/concepts/identities-and-namespaces.md). Returns the input the handler runs with:
    under a narrowed scope it names the bound user (and session).

    Not obvious: a body user the token is not pinned to, or `*` under a narrowed scope, is
    refused for every op, writes included. A scope that does not resolve is refused here for
    a read op (`SCOPED_OPS`) and for an op that would otherwise write or count as user '-'
    (`_would_act_as_nobody`); any other op is admitted and its first memory read raises.
    An op that cannot keep its answer inside a narrowed scope is refused with
    AuthInsufficientError."""
    from server.core.errors import AuthInsufficientError
    from server.identity.domain.read_scope import (
        SCOPED_OPS,
        bind_request_read_filters,
        honours_read_scope,
        resolve_read_filters,
        with_read_identity,
    )

    try:
        result: Any = resolve_read_filters(
            requested=getattr(input_obj, "read_scope", None),
            user_id=getattr(input_obj, "user_id", None),
            session_id=getattr(input_obj, "session_id", None),
            auth=auth,
        )
        narrowed = result.narrowed
    except (AuthInsufficientError, IdentityIncompleteError) as e:
        result, narrowed = e, True
    bind_request_read_filters(auth, result)
    if narrowed and not honours_read_scope(op.name):
        raise AuthInsufficientError(
            f"{op.name} cannot keep its answer inside this token's read scope "
            "(read_scope / read_user_id); call it with a namespace-scoped token"
        )
    # A body naming another user than the token's pin (or `*`) is refused for
    # every op, writes included: a pinned token never writes as someone else.
    if isinstance(result, AuthInsufficientError):
        raise result
    if isinstance(result, Exception):
        if op.name in SCOPED_OPS or _would_act_as_nobody(op):
            raise _read_scope_error(op, result)
        # Bound above: a memory read inside this op raises the same refusal.
        return input_obj
    return with_read_identity(input_obj, result)


def _read_scope_error(op: Operation, e: Exception) -> Exception:
    """Explain an incomplete scope for an op whose input has neither user_id nor
    session_id, so the request body cannot complete it."""
    fields = op.input_model.model_fields
    if not isinstance(e, IdentityIncompleteError) or "user_id" in fields or "session_id" in fields:
        return e
    return IdentityIncompleteError(
        f"{op.name} takes no user_id or session_id, so it cannot complete this token's read "
        "scope; call it with a namespace-scoped token or one pinned to a user "
        "(read_scope own_user with read_user_id)"
    )


def _would_act_as_nobody(op: Operation) -> bool:
    """An op that, admitted under a scope that did not resolve, would write or count
    as user '-': a write whose body carries a user or session, and cost.summary (its
    counts are filtered by the body's user). Code-index ops carry a user field but
    reach no user's rows: their memory reads raise the bound refusal on their own."""
    if op.name.startswith("code."):
        return False
    fields = getattr(op.input_model, "model_fields", {})
    carries_identity = "user_id" in fields or "session_id" in fields
    return carries_identity and (not op.read_only or op.name == "cost.summary")


async def traffic_class(
    op: Operation, auth: AuthInfo | None, target: Target, args: Any
) -> tuple[str, str]:
    """The call's traffic class and where it came from, published on the
    request context. An anonymous call reads only the process cache, never
    the namespace registry. Fails open to `interactive`."""
    from server.identity.app.traffic_class_registry import classify, classify_cached
    from server.observability.traffic_class import set_current_traffic_class

    try:
        if auth is None:
            cls, source = classify_cached(auth, target.org, target.namespace, args)
        else:
            cls, source = await classify(auth, target.org, target.namespace, args)
    except Exception as e:  # noqa: BLE001 — FAILS OPEN: classification never refuses a call
        fail_open.note("traffic_class", op.name, e)
        cls, source = "interactive", "default"
    set_current_traffic_class(cls, source)
    return cls, source


def _rate_limit_org(auth: AuthInfo | None, target: Target) -> str | None:
    """The org bucket a call draws: the verified token's org, else the
    target's (a wildcard-org service account). Never a body value alone."""
    return _token_org(auth) or target.org


def _trust_group(auth: AuthInfo | None) -> str:
    """The trust domain whose share of the org's worker buckets a call draws: the trust
    of an agent's service-account token, from the verified subject; '' for any other
    caller, a token of every org among them."""
    if auth is None or not auth.is_service_account or auth.org == "*":
        return ""
    return agents.trust_of(auth.subject or "")


def charge_call(op_name: str, auth: AuthInfo | None, args: Any) -> CallerCharge:
    """The early charge of a call to `op_name` (`server.core.ratelimit.charge_caller`):
    the token's org bucket, its credential's and, for an agent's worker call, its trust
    domain's share, in the class known without a read (the token claim, the cached
    registry class, the request's hint or bench prefix), so a bench sweep draws the
    bench bucket. A wildcard-org token draws only its credential's here; its org bucket
    is drawn with the namespace tier, against the target org."""
    from server.core.ratelimit import caller_credential, caller_org, charge_caller
    from server.identity.app.traffic_class_registry import classify_cached

    org = caller_org(auth)
    body = args if isinstance(args, dict) else None
    namespace = body.get("namespace") if body is not None else None
    try:
        cls, _source = classify_cached(
            auth, org, namespace if isinstance(namespace, str) else None, body
        )
    except Exception as e:  # noqa: BLE001 — FAILS OPEN: classification never refuses a call
        fail_open.note("traffic_class", op_name, e)
        cls = ""
    return charge_caller(
        op_name,
        org=org,
        credential=caller_credential(auth),
        traffic_class=cls,
        group=_trust_group(auth),
    )


def rate_limit(
    op: Operation, auth: AuthInfo | None, target: Target, traffic: str
) -> CheckResult | None:
    """The namespace tier's answer for this call (and the org tier's with the calling
    agent's trust-domain share, when the early charge did not draw them), or None when
    it does not apply or the limiter itself failed (FAILS OPEN). A call that names no
    namespace draws only the org tier here, and only for a wildcard-org token, whose
    early charge cannot draw it."""
    from server.core.ratelimit import caller_org, get_limiter, org_charged

    org = _rate_limit_org(auth, target)
    try:
        if target.named_namespace is None:
            # `charge_call` drew a named org's bucket; a `*` token's (its org
            # host's, else the target's) is drawn here.
            if auth is None or not org or caller_org(auth):
                return None
            return get_limiter().check_caller(org, None, op.name, traffic_class=traffic)
        return get_limiter().check(
            target.named_namespace,
            op.name,
            org=org,
            actor=(auth.subject if auth is not None and auth.subject else None),
            traffic_class=traffic,
            org_tier=not org_charged(),
            group=_trust_group(auth),
        )
    except Exception as e:  # noqa: BLE001 — FAILS OPEN: a limiter error admits the call
        fail_open.note("rate_limit", op.name, e)
        return None


def session_end_rate_limit(auth: AuthInfo | None, org: str) -> CheckResult | None:
    """The limiter's answer for a `DELETE /mcp`, which names no namespace: it
    draws run.complete's buckets from a slot of its own per subject, so one
    token's DELETEs cannot use up another's slot; every DELETE still counts
    against the org's shared bucket. FAILS OPEN, as `rate_limit` does."""
    from server.core.ratelimit import get_limiter

    subject = auth.subject if auth is not None and auth.subject else ""
    try:
        return get_limiter().check(
            f"mcp-session-end:{subject}",
            "run.complete",
            org=org or None,
        )
    except Exception as e:  # noqa: BLE001 — FAILS OPEN: a limiter error admits the DELETE
        fail_open.note("rate_limit", "run.complete", e)
        return None


def code_names_rate_limit(auth: AuthInfo | None, org: str) -> bool:
    """Whether the caller's readable code namespaces may be read for a refusal in `org`
    (`_readable_code_namespaces`). The refused call names no namespace, so it drew no
    bucket, and the lookup makes code.repos' reads: it draws that op's buckets from a
    slot of its own per subject (one slot for the callers with no subject), so one
    caller's refused calls cannot use up another's slot, and each lookup still counts
    against the org's shared bucket. A limiter that fails is noted as `rate_limit`'s
    other failures are and leaves the names unread: the refusal needs none."""
    from server.core.ratelimit import get_limiter

    subject = auth.subject if auth is not None and auth.subject else ""
    try:
        return get_limiter().check(f"code-namespace-hint:{subject}", "code.repos", org=org).allowed
    except Exception as e:  # noqa: BLE001 — a limiter error leaves the names unread
        fail_open.note("rate_limit", "code.repos", e)
        return False


@contextmanager
def tenant_slot(auth: AuthInfo | None, target: Target | None) -> Iterator[None]:
    """Hold one of the org's in-flight slots, and start the request's vector-scan count
    (`server.core.tenant_slots`). The org is the verified token's, else the target's, as
    for the rate limiter. The transports take it right after the early charge, or, for a
    call whose token names no org (a wildcard-org token's, or one with no token), once the
    target is authorized."""
    from server.core import tenant_slots

    org = _rate_limit_org(auth, target) if target is not None else _token_org(auth)
    with tenant_slots.hold(org):
        yield


@dataclass(frozen=True, slots=True)
class Replay:
    """The idempotency decision for one admitted call. `scope` and `body_hash` ride to
    the row stored after the handler (None: no key, or the op is not idempotent, is
    read-only or keeps no replay); `conflict` means the key was used with other arguments,
    and `hit` is the stored answer to replay."""

    scope: Scope | None = None
    body_hash: str | None = None
    conflict: bool = False
    hit: CacheHit | None = None
    # With `conflict`: a request with this key is still running (not other arguments).
    in_progress: bool = False


async def idempotency_check(
    op: Operation,
    auth: AuthInfo | None,
    target: Target,
    client_key: str,
    input_obj: Any,
    *,
    unset: tuple[str, ...] = (),
) -> Replay:
    """For an idempotent op sent with a key, once the call is admitted: the replay cache
    holds nothing for a read-only op (its retry just reads again) or one with
    `replays=False` (its answer must not outlive what it names), so neither costs a lookup
    or an in-progress claim. Otherwise the key scoped to the verified caller (an anonymous
    call to the target's org) and the op, the validated input's hash — `unset` names
    fields the transport filled for the caller — and what the replay cache holds for them.
    Under the ClickHouse authority the cache fails open (a failed read is a miss); under
    Postgres, `loom.idempotency` fails closed (503). The claim and the read are a wait the
    op's budget does not price (`request_work.gate_wait`): whether a call sends a key is the
    client's choice."""
    from server.core import idempotency, pg

    idempotency.unbind()
    if not op.idempotent or op.read_only or not op.replays or not client_key:
        return Replay()

    scope = idempotency.scope(
        client_key,
        org=auth.org if auth is not None else (target.org or ""),
        subject=auth.subject if auth is not None else "",
        operation=op.name,
    )
    body_hash = idempotency.request_hash(input_obj, unset=unset)
    with request_work.gate_wait():
        if pg.enabled():
            cached = await idempotency.check_owned(scope, op.name, body_hash)
        else:
            cached = await idempotency.check(scope.key, body_hash)
    return Replay(
        scope=scope,
        body_hash=body_hash,
        conflict=cached.conflict,
        hit=cached.hit,
        in_progress=cached.in_progress,
    )


IN_PROGRESS_MESSAGE = "a request with this idempotency key is still running; retry once it answers"


def retry_after_s(rl: CheckResult) -> int:
    return max(1, int(rl.retry_after_s + 0.99))


def rate_limited_message(op: Operation, target: Target) -> str:
    """What a refusal by `rate_limit` says: the namespace it names, else the org."""
    if target.named_namespace is None:
        return f"org {target.org!r} exceeded {op.name} rate limit"
    return f"namespace {target.named_namespace!r} exceeded {op.name} rate limit"
