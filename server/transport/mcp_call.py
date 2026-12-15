"""MCP `tools/call`, up to and around the handler: resolve the tool, bind
the caller's identity and the session run, validate, authorize, admit
(traffic class, policy, rate limit) and replay idempotent calls, then run
the handler. The outcome (telemetry, the result, a failure) is
``mcp_outcome``'s.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from pydantic import BaseModel, ValidationError

from server.auth.context import caller_org
from server.code.api.models_search import CodeSearchInput
from server.code.api.models_symbol import CodeSymbolInput
from server.code.app.common import schedule_code_trace_validation_failure
from server.code.app.repo_scope import session_repo_tag
from server.code.domain.scope import apply_code_scope, current_code_scope
from server.core import llm_free, ratelimit, request_work, tenant_slots
from server.core.errors import (
    ORG_REFUSED,
    BackendUnavailableError,
    LoomServerError,
    RateLimitedError,
    SessionProtectionRequiredError,
    UnknownBranchError,
    WrongCellError,
    unverified_class,
)
from server.core.errors import ValidationError as LoomValidationError
from server.core.logging_config import log_value
from server.core.naming import named, present
from server.core.nesting import MAX_NESTING, nests_past
from server.core.ttl_cache import TtlCache
from server.identity.app.caller_home import home_namespace, search_home
from server.observability import capture_consent, genai, invocation, otel
from server.observability.budgets import request_time_left_s
from server.observability.consumer import ASSISTANT_CONSUMER, bind_current_consumer
from server.observability.ledger import required_call_exit, run_id_of
from server.observability.run_context import claimed_run
from server.operations.base import Operation
from server.operations.toolsets import (
    ASSISTANT_DROPPED_ARGS,
    ASSISTANT_FORCED_ARGS,
    ASSISTANT_NAMED_AGENT_OPS,
    MCP_ASSISTANT_OPS,
    cap_assistant_lists,
)
from server.tasks.app.run_resolve import claimed_active_run
from server.transport import access_refusal as ar
from server.transport import gates
from server.transport import mcp_runs as _mcp_runs
from server.transport._common import (
    begin_call,
    bind_request,
    ledger_arguments,
    ledger_identity,
    sli_columns,
    validation_note,
)
from server.transport._common import validation_errors as _validation_errors
from server.transport.arg_check import (
    asks_namespace,
    named_argument_error,
    quoted_name,
    served_cut,
    shown_name,
)
from server.transport.arg_feedback import (
    feedback,
    filled_identity_keys,
    refused_result,
    tool_error,
)
from server.transport.assistant_call import answer_run, assistant_call, set_assistant_call
from server.transport.lean_results import (
    keep_coverage,
    lean_result,
    search_reply_is_places,
    tool_text,
)
from server.transport.mcp_config import (
    _LOOM_ACTIVATE_TOOL_NAME,
    INVALID_PARAMS,
    TOOL_EXEC_FAILED,
    _err,
    _ok,
)
from server.transport.mcp_defaults import coerce_search_arguments, mcp_default_arguments
from server.transport.mcp_identity import (
    _caller_defaults,
    acting_org,
    filled_org,
    note_default_namespace,
)
from server.transport.mcp_ledger import batch_allows_row, emit_token_refusal
from server.transport.mcp_op import (
    TOOLS_BY_NAME,
    UNKNOWN_OP,
    hidden_refusal,
    is_hidden,
    person_field_refusal,
)
from server.transport.mcp_outcome import (
    _emit_success,
    _handler_failed,
    _record_success_telemetry,
    _span_identity,
    _success_response,
)
from server.transport.mcp_primer import _render_primer_and_emit
from server.transport.mcp_refusals import refusal_result, refusal_text, server_failure
from server.transport.mcp_tools import (
    _emit_mcp_event,
    assistant_connection,
    hint_naming,
)

if TYPE_CHECKING:
    from server.core.idempotency import Scope
    from server.core.ratelimit import CheckResult

log = logging.getLogger("server.transport.mcp")


async def _ratelimit_retry_once(
    rl: CheckResult, op: Operation, auth: Any, target: gates.Target, *, traffic_class: str
) -> CheckResult | None:
    """One bounded wait for the limiter's own `retry_after_s`, then one re-check through the
    same gate as the first check (so the same buckets: a `bench` call re-checks the bench
    bucket, never production's). Returns the second answer, or the first unchanged when the
    hint exceeds `mcp_ratelimit_retry_max_wait_s` (0 never waits) — a long wait is the
    client's call, not a hidden stall inside a tool call. A limiter that fails on the
    re-check admits the call, as it does on the first. The sleep is a wait the op's budget
    does not price (`request_work.gate_wait`): an HTTP call gets the same refusal at once."""
    from server.settings import settings as _settings

    wait = float(rl.retry_after_s or 0.0)
    if wait <= 0 or wait > float(_settings.mcp_ratelimit_retry_max_wait_s):
        return rl
    # Sleep in the held pools when they have room, the process's and the org's, so
    # sleeping calls fill neither request pool, and run the handler back in them.
    moved = tenant_slots.to_held()
    with request_work.gate_wait():
        await asyncio.sleep(wait)
    if moved:
        tenant_slots.to_request()
    return gates.rate_limit(op, auth, target, traffic_class)


MCP_TASK_LIST_FIELDS: tuple[str, ...] = (
    "task_id",
    "title",
    "status",
    "kind",
    "priority",
    "from_agent",
    "owner",
    "outcome",
    "created_at",
)


def _scope_arguments(
    op_name: str, arguments: dict[str, Any], defaults: dict[str, Any] | None, explicit_agent: bool
) -> None:
    """The two identity adjustments after the defaults fill. memory.update
    resolves its key namespace-wide unless `agent` narrows it; the client
    slug filled in above would narrow every update to the client's own rows,
    so a key a read returned from another writer would answer not_found —
    only an explicit agent narrows.
    The connection may name the checkout's code namespace
    (X-Loom-Code-Scope, from the plugin's headers helper); a code.* call that
    names none is scoped to it, explicit values win, authz runs on it."""
    if defaults and op_name == "memory.update" and not explicit_agent:
        arguments["agent"] = ""
    # An MCP context.pack is a mid-session call; the agent's
    # `session:<project>` bookmarks are the SessionStart primer's resume notes
    # for whichever repository wrote them. Unnamed, none is served ("-").
    if op_name == "context.pack" and not arguments.get("session_block"):
        arguments["session_block"] = "-"
    # Only a session-start hook prints the attention slot: an MCP pack, whose lean
    # result carries no `out_of_date`, keeps every memory in its sections.
    if op_name == "context.pack":
        arguments["attention_slot"] = False
    # An MCP task.list reads like a person scanning the inbox
    # — the lean row, newest first — not the full payload in queue order (a
    # piled-up test inbox cost ~2.8K tokens and hid the task just posted).
    # task.get has the whole row; explicit fields / newest_first win.
    if op_name == "task.list":
        if not arguments.get("fields"):
            arguments["fields"] = list(MCP_TASK_LIST_FIELDS)
        arguments.setdefault("newest_first", True)
    if op_name == SEARCH_OP:
        coerce_search_arguments(arguments)
    apply_code_scope(op_name, arguments, current_code_scope())


async def _tag_session_repository(op: Operation, arguments: dict[str, Any], auth: Any) -> None:
    """A `memory.set` that carries no `repo:` tag takes the `repo:<id>` of the
    connection's code scope (`session_repo_tag` says which repository), so a
    memory the agent saves about the checkout can be linked to its code. An
    explicit `repo:` tag, whichever repository it names, is the caller's and
    stays; tags that are not a list of strings are left to validation."""
    if op.name != "memory.set" or current_code_scope() is None:
        return
    tags = arguments.get("tags") or []
    if not isinstance(tags, list) or not all(isinstance(t, str) for t in tags):
        return
    if any(t.startswith("repo:") for t in tags):
        return
    org = gates.resolve_org(op, arguments.get("org"), auth)
    namespace = present(arguments.get("namespace"))
    if not org or not namespace:
        return
    if tag := await session_repo_tag(org, namespace):
        arguments["tags"] = [*tags, tag]


# The op MCP serves as the `loom_search` tool.
SEARCH_OP = "search.query"


async def _address_home(arguments: dict[str, Any], auth: Any) -> None:
    """An unaddressed `all_mine` search addresses the caller's own namespace
    first, even when the token's first claimed namespace is a teammate's (the
    page park, the exposures and the ledger row follow it): the namespace the
    defaults filled in moves to the caller's home among the fan-out set. The
    set is memory-kind only, so a caller whose saved default is a code
    namespace lands on its first memory namespace. An explicit namespace is
    never rewritten (the gate refuses it if it must). The fan-out is read for the
    org as the gates read it, so a padded org is that org."""
    if arguments.get("namespace_scope") != "all_mine":
        return
    from server.auth.fanout import resolve_fanout

    org = present(arguments.get("org")) or ""
    try:
        fanout = await resolve_fanout(org)
        # The home is chosen from every namespace of the caller, before the cap.
        accessible = list(fanout.namespaces)
        if accessible:
            default = str(arguments.get("namespace") or "")
            arguments["namespace"] = await search_home(auth, org, accessible, default)
    except Exception as e:  # noqa: BLE001 — the search keeps the namespace filled in
        log.warning("loom_search namespace resolution failed (non-fatal): %s", e)


async def _address_away(arguments: dict[str, Any], auth: Any, request_id: str) -> None:
    """A search naming another org has no default namespace there, so whatever its
    scope it addresses the caller's home among that org's fan-out, else its first.
    Reaching none there, it is refused as having nothing to search (`loom_search`
    drops a namespace, so asking for one would loop). First, in the gate's order
    (`gates.authorize`), the subject the token acts for is checked, then whether this
    cell holds the org: another cell's org reads no namespaces here, so the refusal
    would say there is nothing to search instead of where the org is. A check or a
    fan-out that fails is ledgered and raised, as there is no default to fall back to:
    a refused subject answers the gate's refusal, a server fault answers as raised, any
    error that is not Loom's a 503, and the caller's own (an org another cell holds, one
    its registry refuses, a name past the limit) a tool error, as the gate's."""
    from server.auth import tenancy
    from server.auth.fanout import resolve_fanout

    org = present(arguments.get("org")) or ""
    try:
        # The screen refused an org the token may not act in (ORG_MISMATCH), so this
        # checks only the subject and the org's cell.
        await tenancy.acted_for_and_held(org, auth)
        fanout = await resolve_fanout(org)
    except PermissionError:
        emit_token_refusal(
            SEARCH_OP, auth, error_code=gates.ROLE_REFUSAL_CODE, request_id=request_id
        )
        raise
    except Exception as e:  # any error is answered: not Loom's, as a 503
        err = (
            e
            if isinstance(e, LoomServerError)
            else BackendUnavailableError(
                "the org's cell or namespaces could not be read", operation="fanout"
            )
        )
        if err.status_code >= 500:
            log.warning("loom_search in another org could not be addressed: %s", log_value(e))
        emit_token_refusal(SEARCH_OP, auth, error_code=err.code, request_id=request_id)
        if err is e:
            raise
        raise err from e
    if not fanout.namespaces:
        # The refusal names no other tool: each toolset names the reads that take a
        # namespace its own way, and this function is not passed the toolset.
        err = LoomValidationError(
            f"loom_search reaches none of your namespaces in org {org!r}, so it has nothing "
            "to search there",
            operation=SEARCH_OP,
        )
        emit_token_refusal(SEARCH_OP, auth, error_code=err.code, request_id=request_id)
        raise err
    subject = str(getattr(auth, "subject", "") or "")
    arguments["namespace"] = home_namespace(list(fanout.namespaces), subject, "")
    # No default filled it: the note says when it is not the caller's own.
    note_default_namespace(True, arguments["namespace"], auth)


def _takes_default_namespace(
    op: Operation, arguments: dict[str, Any], defaults: dict[str, Any] | None, auth: Any
) -> bool:
    """Whether the caller's default memory namespace may fill the call's: the call acts in
    the caller's own org, whose namespace that is (the org it names is none or the
    defaults'; any, with no token on a single-user server). That namespace never names a
    code or tracker index, as over HTTP: a code call's comes from the connection's code
    scope or the code plane, and a tracker call names its own (`asks_namespace`)."""
    if asks_namespace(op.name) or op.name.startswith("code."):
        return False
    org = present(arguments.get("org"))
    return auth is None or org in (None, (defaults or {}).get("org"))


def _address_first_claim(arguments: dict[str, Any], readable: list[str]) -> bool:
    """A `loom_search` naming no namespace from a token with no default one
    searches the token's first readable claim (`readable`, from its
    defaults); the gate still checks it. True when it filled one in."""
    if readable:
        arguments["namespace"] = readable[0]
    return bool(readable)


# History and related name a KEY — a key another client
# wrote answered `{}` / source_not_found under the caller's own slug.
_MCP_CROSS_AGENT_READS: frozenset[str] = frozenset(
    {"memory.search", "memory.list", "memory.search_trace", "memory.history", "memory.related"}
)


async def forbidden_result(
    op: Operation | None, err: Exception, auth: Any, org: str | None, ns: str | None
) -> dict[str, Any]:
    """A role-check refusal. On a code/tracker index it says how to get in
    and that retrying elsewhere will not help. A tool that is no op (`loom_activate`, an
    unknown name) has no op to name: the gate's words alone."""
    from server.auth import authz

    if op is None:
        said = {"error": str(err), "code": gates.ROLE_REFUSAL_CODE}
        return {
            "content": [{"type": "text", "text": said["error"]}],
            "isError": True,
            "structuredContent": said,
        }
    # A refused subject is no index's refusal, as on HTTP.
    if ar.is_plane_op(op.name) and ns and not isinstance(err, authz.ActedForRefused):
        # One answer whether or not the check ran, as the namespace screen gives. Above
        # viewer the gate's note is told where the caller reads the index, as on HTTP.
        refused = err if isinstance(err, PermissionError) else None
        noted = await authz.wielding_admits_read(
            auth, op.required_role, org or "", ns, refusal=refused
        )
        return ar.mcp_result(ar.refusal(auth, org or "", ns, noted=noted))
    msg = f"role check failed for {op.name}: {err}"
    body = {
        "error": msg,
        "code": gates.ROLE_REFUSAL_CODE,
        "required_role": op.required_role.name,
        **unverified_class(gates.ROLE_REFUSAL_CODE, bool(getattr(err, "unverified", False))),
    }
    return {"content": [{"type": "text", "text": msg}], "isError": True, "structuredContent": body}


async def _capture_level(op: Operation, identity: dict[str, Any]) -> str:
    """The namespace's consent, or "off" for an op that retains no payload."""
    if op.retains_no_payload:
        return "off"
    return await capture_consent.resolve_or_off(identity["org"], identity["namespace"])


async def _call_tool(
    req_id: Any,
    params: dict[str, Any],
    auth: Any = None,
    client_name: str | None = None,
    mcp_session_id: str = "",
    toolset: str | None = None,
    schema_profile: str | None = None,
) -> dict[str, Any]:
    """One MCP `tools/call`, in phases (each below this function, in order):
    resolve the tool → session-content admission → bind the caller's identity →
    stamp the session run's id → argument refusal + validation → authorization → the
    org's slot for a call whose token names no org → admission (traffic class,
    namespace rate tier, audit row and registration, read scope, policy) → the session
    run begins → a decision takes the caller's claimed run in its place → stamp
    admitted trace identity → idempotency replay (only for an admitted caller) →
    capture consent (so a replay skips its lookup) → the handler → success telemetry →
    the response. The early rate charge and an org token's in-flight slot come before
    all of these (`mcp._charged_call`). Every phase that can end the call returns its
    response and this function returns it at once, so no gate runs after a refusal and
    none runs after the handler."""
    name, arguments = params.get("name"), params.get("arguments") or {}

    if not name or not isinstance(name, str):
        return _err(req_id, INVALID_PARAMS, "tools/call requires 'name' (string)")
    if not isinstance(arguments, dict):
        return _err(req_id, INVALID_PARAMS, "tools/call 'arguments' must be an object")

    begin_call()

    tool = await _resolve_connection_tool(
        req_id, name, arguments, auth, client_name, toolset, schema_profile
    )
    if isinstance(tool, dict):
        return tool  # loom_activate's answer, or the not-available refusal
    op = tool

    if (refused := await _session_content_refusal(req_id, op, auth)) is not None:
        return refused

    refused = await _another_cells_org(req_id, op, arguments, auth)
    if refused is not None:
        return refused
    # A scope the call names, which a retry example (made of the rest) would drop.
    explicit_identity = not filled_identity_keys(op).isdisjoint(arguments)
    try:
        request_id, defaults = await _bind_caller_identity(op, arguments, auth, client_name)
    except (
        WrongCellError,
        *ORG_REFUSED,
        LoomValidationError,
        PermissionError,
    ) as e:
        # Ledgered where raised (`_address_away`, or the defaults read): a refused subject
        # answers as the gate's refusal, the rest as the caller's tool error.
        return _ok(
            req_id,
            await forbidden_result(op, e, auth, arguments.get("org"), None)
            if isinstance(e, PermissionError)
            else refusal_result(e),
        )

    run_caller, stamped_run = _stamp_session_run(op, arguments, defaults, mcp_session_id)

    client_idem_key = _pop_idempotency_key(op, arguments)

    validated = await _named_input(
        req_id,
        op,
        arguments,
        auth,
        request_id,
        toolset=toolset,
        include_example=not explicit_identity,
    )
    if isinstance(validated, dict):
        return validated  # misspelled-argument refusal, or VALIDATION_FAILED
    input_obj = validated

    target = await _authorize_call(req_id, op, input_obj, arguments, auth, request_id)
    if isinstance(target, dict):
        return target  # AUTH_INSUFFICIENT or OP_NOT_ON_MCP — nothing below runs
    input_obj = gates.with_target(op, input_obj, target)

    # The resolved tenant the telemetry and post-handler rows name, as HTTP's
    # identity does after authorization.
    rl_ns = target.register_namespace or ""
    rl_org = target.org or ""

    call = _AdmittedCall(
        req_id,
        op,
        input_obj,
        arguments,
        auth,
        request_id,
        mcp_session_id,
        rl_ns,
        rl_org,
        target,
        stamped_run,
    )
    with ExitStack() as slots:
        refused = _hold_tenant_slot(call, slots) or await _admission_refusal(call)
        if refused is not None:
            # RATE_LIMITED (org slot or namespace tier), AUTH_INSUFFICIENT (read scope) or
            # POLICY_FORBIDDEN
            return refused

        input_obj = await _input_with_session_run(call, defaults, run_caller)

        # Set before the replay gate and the handler: a replay's span needs the
        # tenant's tags for erasure, and the handler's provider spans read this identity.
        try:
            span_identity = _span_identity(
                op,
                input_obj,
                auth,
                request_id,
                mcp_session_id,
                arguments,
                org=rl_org,
                namespace=rl_ns,
            )
            otel.set_loom_attributes(**span_identity, capture_level="off")
        except Exception:  # noqa: BLE001 — identity stamping must not fail a tool call
            # The identity could not be built: capture nothing, and name the op so its
            # spans stay findable. Its model calls name no org, so they skip the model
            # caches and refuse.
            span_identity = None
            genai.set_identity(operation=op.name, capture_level="off")

        # The replay cache is read only for an admitted caller.
        replay, idem_scope, idem_body_hash = await _idempotency_gate(call, name, client_idem_key)
        if replay is not None:
            return replay  # IDEMPOTENT_CONFLICT refusal, or the cached result replayed

        if span_identity is not None:
            genai.set_capture_level(await _capture_level(op, span_identity))

        with required_call_exit(
            op_name=op.name,
            # Read only for the `REQUEST_INTERRUPTED` row, a call that did not succeed.
            identity=ledger_identity(arguments, failed=True),
            request_id=request_id,
            run_id=run_id_of(ledger_arguments(arguments, failed=True), op.input_model.model_fields),
            **sli_columns(op.name, "mcp"),
        ):
            # Timed from the request's start, so the gates before the handler count.
            began = request_work.request_began()
            try:
                with (
                    _handler_starts(op, input_obj),
                    llm_free.serving(op),
                    hint_naming(toolset, schema_profile) as namer,
                ):
                    result = await op.handler(input_obj)
            except Exception as e:  # noqa: BLE001 — any handler error becomes a refusal or RPC error
                return _handler_failed(
                    await gates.handler_refusal(op, e, auth),
                    req_id,
                    name,
                    op,
                    arguments,
                    input_obj,
                    auth,
                    request_id,
                    mcp_session_id,
                    rl_ns=rl_ns,
                    rl_org=rl_org,
                    elapsed_ms=request_work.ms_since(began),
                )
            elapsed_ms = request_work.ms_since(began)
            mentor_hint = _emit_success(
                op, arguments, elapsed_ms, request_id, result, mcp_session_id, namer
            )

            _record_success_telemetry(call, result)

            return await _success_response(
                call, result, elapsed_ms, (idem_scope, idem_body_hash), mentor_hint, toolset=toolset
            )


def _hold_tenant_slot(call: _AdmittedCall, slots: ExitStack) -> dict[str, Any] | None:
    """A call whose token names no org (a wildcard-org token's, or one with no token) takes
    its org's slot once the target is authorized, as HTTP does; an org token's came with the
    early charge (`mcp._charged_call`). Held in `slots` until the call ends. The refusal
    when the org's share is all in use, or None."""
    if ratelimit.caller_org(call.auth):
        return None
    try:
        slots.enter_context(gates.tenant_slot(call.auth, call.target))
    except RateLimitedError as e:
        _emit_refused(call.op.name, call.arguments, error_code=e.code, request_id=call.request_id)
        return _ok(call.req_id, refusal_result(e))
    return None


@contextmanager
def _handler_starts(op: Operation, input_obj: Any) -> Iterator[None]:
    """The handler runs, so the early charge is spent. The org's slot is already held
    (`mcp._charged_call`, `_hold_tenant_slot`), so a long-poll that moves to the held
    pools counts against its org's held share."""
    tenant_slots.hold_long_poll(op, input_obj)
    ratelimit.keep_charge()
    yield


async def _session_content_refusal(req_id: Any, op: Operation, auth: Any) -> dict[str, Any] | None:
    """Refuse session content before identity, validation, replay or implicit writes."""
    try:
        await gates.session_content(op, auth)
    except SessionProtectionRequiredError as error:
        return _ok(req_id, refusal_result(error))
    except BackendUnavailableError as error:
        # A proof that was not read is the named error a 5xx gets. No handler ran, so it
        # stays retryable on an op that is not idempotent.
        failure = server_failure(error)
        assert failure is not None  # a 503 that carries its code
        return _err(
            req_id,
            TOOL_EXEC_FAILED,
            f"{op.name} did not run. {refusal_text(failure)} "
            f"(retry after {failure['retry_after_s']} s)",
            data={**failure, "op": op.name},
        )
    return None


def _stamp_session_run(
    op: Operation, arguments: dict[str, Any], defaults: dict[str, str] | None, mcp_session_id: str
) -> tuple[_mcp_runs.Caller | None, bool]:
    """Phase 3 of `_call_tool`: stamp the session run's id into a write that names
    no run, before validation; the run itself begins only once the call is
    admitted (`_bind_session_run`). Returns the caller the run is filed under
    (None when the op takes no run, and when the read scope the gate reads from
    the op's input does not resolve) and whether `run_id` was stamped."""
    # A read is never stamped: its `run_id` field filters to the run's own rows, so
    # it is only labelled through the ledger ContextVar.
    try:
        from server.auth.context import current_auth

        if not defaults or not _mcp_runs.takes_run(op):
            return None, False
        # An investigation's reads are not the work of a run: an assistant call's session
        # opens none.
        if assistant_call():
            return None, False
        # The run row lives in the caller's org and default namespace, whatever
        # namespace a call names, so every web process files it under one key. An op
        # that reads its run in the call's namespace takes it only there.
        caller = _mcp_runs.Caller.of_call(current_auth(), op, arguments)
        run_id = _mcp_runs.run_id_for(mcp_session_id, defaults, caller)
        if not run_id or named(str(arguments.get("run_id") or "")):
            return caller, False
        if _mcp_runs.stamps_run(op, at_home=_mcp_runs.addressed_home(arguments, defaults)):
            arguments["run_id"] = run_id
            return caller, True
        return caller, False
    except Exception as _run_err:  # noqa: BLE001 — the ledger never fails a tool call
        log.debug("mcp session run failed for %s (non-fatal): %s", op.name, _run_err)
        return None, False


async def _input_with_session_run(
    call: _AdmittedCall, defaults: dict[str, str] | None, run_caller: _mcp_runs.Caller | None
) -> BaseModel:
    """The input the handler gets, with the run it carries. The session run begins for
    the admitted call (`_bind_session_run`); a stamped run the handler reads stays only
    once the run's row is written (`_input_with_readable_run`); a decision takes the
    caller's claimed run in place of the session's (`_input_with_claimed_run`)."""
    await _bind_session_run(call.op, defaults, call.mcp_session_id, run_caller)
    call.input_obj = await _input_with_readable_run(call)
    return await _input_with_claimed_run(call, defaults)


async def _input_with_readable_run(call: _AdmittedCall) -> BaseModel:
    """The admitted input, after `_bind_session_run`. An op whose handler reads its run
    (`_mcp_runs.reads_run`) keeps the session run stamped into it only once the run's
    row is written: the call waits for the begin `ensure` started, inside what is left
    of the request's latency budget, and goes on naming no run when the row is not
    there by then. Every other call is returned as it is."""
    if not (call.stamped_run and _mcp_runs.reads_run(call.op)):
        return call.input_obj
    run_id = str(call.arguments.get("run_id") or "")
    if not await _mcp_runs.row_written(run_id, request_time_left_s(call.op.name)):
        call.arguments.pop("run_id", None)
        call.input_obj = call.input_obj.model_copy(update={"run_id": ""})
    return call.input_obj


# Ops that take the run the X-Loom-Run-Id header claims in place of the session's: a
# decision is listed with the plugin's run (run.get, the runs linked to its PR) only
# under that run's id (decisions_for_runs matches run ids exactly). Every other op keeps
# the session run.
CLAIM_FIRST_OPS: Final = frozenset({"decision.record"})
# (MCP session, token subject, org, namespace, claimed run) → the run was the caller's
# active run when checked. A session id is the client's choice, so the subject is part
# of the key: another token sending the same id is checked on its own.
_CLAIMED: TtlCache[tuple[str, str, str, str, str], bool] = TtlCache(
    _mcp_runs.CHECK_INTERVAL_S, name="transport.mcp_claimed_runs", maxsize=_mcp_runs.SESSION_RUN_CAP
)


async def _input_with_claimed_run(
    call: _AdmittedCall, defaults: dict[str, str] | None
) -> BaseModel:
    """The admitted input of a CLAIM_FIRST_OPS call that named no run: it takes the run
    the header claims, in place of the session run stamped into it or of none, when that
    run is an active run of the caller in the connection's default namespace. A positive
    check is kept CHECK_INTERVAL_S per MCP session and token; a negative one is never
    kept, so a run begun a moment later is found on the next call."""
    if call.op.name not in CLAIM_FIRST_OPS or not defaults:
        return call.input_obj
    # A run the caller named is kept. The session stamp may have left none: a begin that
    # failed a moment ago, or a request with no Mcp-Session-Id.
    if not call.stamped_run and named(str(call.arguments.get("run_id") or "")):
        return call.input_obj
    claimed = claimed_run()
    if not claimed:
        return call.input_obj
    org, ns = defaults.get("org", ""), defaults.get("namespace", "")
    key = (call.mcp_session_id, _mcp_runs.subject_of(call.auth), org, ns, claimed)
    if key not in _CLAIMED:
        try:
            if not await claimed_active_run(org, ns, claimed):
                return call.input_obj
        except Exception as e:  # noqa: BLE001 — a failed check keeps the session run, never fails the call
            log.debug("claimed run check failed for %s: %s", call.op.name, e)
            return call.input_obj
        _CLAIMED.put(key, True)
    call.arguments["run_id"] = claimed
    call.input_obj = call.input_obj.model_copy(update={"run_id": claimed})
    # Not the caller's argument: the replay hash leaves it out, as a session stamp.
    call.stamped_run = True
    return call.input_obj


async def _bind_session_run(
    op: Operation,
    defaults: dict[str, str] | None,
    mcp_session_id: str,
    caller: _mcp_runs.Caller | None,
) -> None:
    """Begin (or join) the session's implicit run for an admitted call and bind it
    for the ledger, so a refused call never writes a run row. Every admitted call but an
    assistant's also carries the id of its session's run, whether or not it takes that
    label itself: `run.begin` records it on the run it opens. An assistant call's session
    has no run, so it binds none."""
    session_run_id = ""
    try:
        from server.auth.context import current_auth
        from server.observability.run_context import set_ledger_run, set_session_run

        if caller is not None:
            run = await _mcp_runs.ensure(mcp_session_id, defaults, caller)
            if run is not None:
                session_run_id = run.run_id
        if assistant_call():
            # An assistant call opens no session run: it is labelled with its answer's id.
            session_run_id = answer_run()
        else:
            subject = _mcp_runs.subject_of(current_auth())
            set_session_run(_mcp_runs.session_label(mcp_session_id, defaults, subject))
        set_ledger_run(session_run_id)
    except Exception as _run_err:  # noqa: BLE001 — the ledger never fails a tool call
        log.debug("mcp session run failed for %s (non-fatal): %s", op.name, _run_err)


def _assistant_refusal(req_id: Any, name: str, auth: Any) -> dict[str, Any] | None:
    """The refusal for a tool the assistant toolset does not carry, None for one it does.
    The token may allow more; this connection serves only the toolset's reads."""
    op = TOOLS_BY_NAME.get(name)
    if op is not None and op.name in MCP_ASSISTANT_OPS and op.read_only:
        return None
    if op is not None:
        # A registry op the toolset leaves out is ledgered by its name; an unknown name,
        # chosen by the client, is not written to the ledger at all.
        emit_token_refusal(op.name, auth, error_code=UNKNOWN_OP, consumer=ASSISTANT_CONSUMER)
    msg = f"Tool {quoted_name(name)} is not available on the assistant toolset."
    body = {"error": msg, "code": UNKNOWN_OP}
    if shown_name(name) is not None:
        body["tool"] = name
    return _ok(
        req_id,
        {"content": [{"type": "text", "text": msg}], "isError": True, "structuredContent": body},
    )


async def _resolve_connection_tool(
    req_id: Any,
    name: str,
    arguments: dict[str, Any],
    auth: Any,
    client_name: str | None,
    toolset: str | None,
    schema_profile: str | None = None,
) -> Operation | dict[str, Any]:
    """`_resolve_tool`, and on the assistant toolset first its refusal of any tool it does
    not carry, then its refusal of a list over the connection's cap (`cap_assistant_lists`),
    then its forced arguments and consumer stamped over the model's own and the arguments
    it drops (`run_id`) removed (in place), so the model cannot argue any of them away. A
    token whose `consumer` claim names another consumer keeps its claim
    (`resolve_consumer_and_source`)."""
    on_assistant = assistant_connection(toolset)
    set_assistant_call(on_assistant)
    if not on_assistant:
        return await _resolve_tool(req_id, name, auth, client_name, toolset, schema_profile)
    refused = _assistant_refusal(req_id, name, auth)
    if refused is not None:
        return refused
    # The roster carries `memory.search`, which the other listings hide in favour of
    # `loom_search`: an investigation reads one plane at a time.
    tool = await _resolve_tool(req_id, name, auth, client_name, toolset, allow_hidden=True)
    if not isinstance(tool, dict):
        over = cap_assistant_lists(tool.name, arguments)
        if over is not None:
            # Ledgered as the assistant's refusal, as a tool off the roster is.
            emit_token_refusal(
                tool.name, auth, error_code="VALIDATION_FAILED", consumer=ASSISTANT_CONSUMER
            )
            msg = f"`{over}` takes at most one value on this connection; name one kind a call."
            return _ok(req_id, tool_error(msg, {"error": msg, "code": "VALIDATION_FAILED"}))
        arguments.update(ASSISTANT_FORCED_ARGS.get(tool.name, {}))
        for dropped in ASSISTANT_DROPPED_ARGS:
            arguments.pop(dropped, None)
        arguments["consumer"] = ASSISTANT_CONSUMER
    return tool


async def _resolve_tool(
    req_id: Any,
    name: str,
    auth: Any,
    client_name: str | None,
    toolset: str | None = None,
    schema_profile: str | None = None,
    *,
    allow_hidden: bool = False,
) -> Operation | dict[str, Any]:
    """Phase 1 of `_call_tool`: the tool name → its registry op, or the
    whole JSON-RPC response when the call ends here (`loom_activate` ran,
    or the tool is unknown / hidden)."""
    # loom_activate is answered before the registry lookup (it is no op); it
    # still emits observability so its calls aren't invisible.
    if name == _LOOM_ACTIVATE_TOOL_NAME:
        primer = await _render_primer_and_emit(
            auth, client_name, "loom_activate", toolset, schema_profile
        )
        return _ok(
            req_id,
            {
                "content": [{"type": "text", "text": primer}],
                "isError": False,
                "structuredContent": {"primer": primer},
            },
        )

    op = TOOLS_BY_NAME.get(name)
    if op is None or (is_hidden(op.name) and not allow_hidden):
        # Return a result-with-isError, not a JSON-RPC error frame: some
        # clients drop conversation state on JSON-RPC errors (surfaces as
        # "Tool result could not be submitted"). Both are spec-legal.
        msg = f"Tool {quoted_name(name)} is not available."
        # The code loom_op answers for a name no op answers to.
        body: dict[str, Any] = {"error": msg, "code": UNKNOWN_OP}
        if shown_name(name) is not None:
            body["tool"] = name
        if op is not None:  # A hidden op says why and what instead
            body = {**(hidden_refusal(op.name, toolset, schema_profile) or {}), "tool": name}
            emit_token_refusal(op.name, auth, error_code="OP_NOT_ON_MCP")
            msg = f"{body.get('error', msg)}; instead: {body.get('instead', '')}"
        return _ok(
            req_id,
            {
                "content": [{"type": "text", "text": msg}],
                "isError": True,
                "structuredContent": body,
            },
        )
    invocation.name_call(op.name)
    return op


async def _another_cells_org(
    req_id: Any, op: Operation, arguments: dict[str, Any], auth: Any
) -> dict[str, Any] | None:
    """A call acting in the caller's own org (`caller_org`: an org-wide token's is the
    sign-up org) on a cell that does not hold it answers WRONG_CELL, or the refusal of a
    new org's name past `cell.ORG_MAX_BYTES`, as a tool error before the caller's defaults
    are read: they live in that org, so reading them would only find none and refuse the
    call as a validation failure. A call acting in another org is the op gate's to check.
    As at the gate (`tenancy.acted_for_and_held`), the subject the token acts for is checked
    first: a refused one gets the gate's refusal, and learns nothing of where the org is
    placed, nor places or records it."""
    from server.settings import settings

    if auth is None or not settings.cell:
        return None
    from server.auth import tenancy

    org = acting_org(op, arguments, auth)
    if not org or org != caller_org(auth):
        return None
    try:
        # The sign-up org, served to an org-wide or org-less token, is checked with no
        # principal, as the middleware checks it: recorded or refused, never placed.
        await tenancy.acted_for_and_held(org, auth, principal=org == auth.org)
    except PermissionError as e:
        emit_token_refusal(op.name, auth, error_code=gates.ROLE_REFUSAL_CODE, org=org)
        ns = present(arguments.get("namespace"))
        return _ok(req_id, await forbidden_result(op, e, auth, org, ns))
    except (WrongCellError, *ORG_REFUSED, LoomValidationError) as e:
        # The caller's to fix. The identity is not bound yet: the row names the org, which
        # the ledger blanks with the rest of the tuple (`events.for_this_cell`).
        emit_token_refusal(op.name, auth, error_code=e.code, org=org)
        return _ok(req_id, refusal_result(e))
    except LoomServerError as e:
        # The cell could not tell (a 503): counted against the server, then raised.
        emit_token_refusal(op.name, auth, error_code=e.code, org=org, server_fault=True)
        raise
    return None


async def _bind_caller_identity(
    op: Operation, arguments: dict[str, Any], auth: Any, client_name: str | None
) -> tuple[str, dict[str, str] | None]:
    """Phase 2 of `_call_tool`: publish the principal and consumer, mint the
    request id, and fill the caller's identity defaults into `arguments`
    (in place). Returns the request id and the defaults (None = no caller
    defaults), both read by later phases."""
    # Publish the verified principal on the per-request ContextVar so
    # current_auth()-reading handlers (list_mine, browse/join/leave, …) see
    # the caller. HTTP does this in _make_endpoint; without it those reject.
    from server.auth.context import set_current_auth
    from server.auth.single_user import bind_http_peer
    from server.identity.domain.read_scope import clear_request_read_filters

    set_current_auth(auth)
    # An agent's tool connection never makes the single user's decisions
    # (`server.auth.single_user`), whatever HTTP request it runs inside.
    bind_http_peer("")
    clear_request_read_filters()
    # The consumer column — the call's own `consumer`, else
    # the token's subject class — published for the event, audit and budget
    # writers of this call.
    from server.observability.traffic_class import bind_claimed_class

    bind_current_consumer(arguments, auth)
    bind_claimed_class(auth)

    request_id = str(uuid.uuid4())
    bind_request(op.name, request_id)

    # The caller's identity defaults fill what the call left out: the org `filled_org`
    # names, and the namespace where `_takes_default_namespace`.
    try:
        defaults = await _caller_defaults(auth, client_name)
    except LoomServerError as e:
        # A grants read past its cache's stale window (a 503), before the gate:
        # counted against the server in the token's org (the call's identity
        # is not filled in yet), then answered as raised.
        emit_token_refusal(op.name, auth, error_code=e.code, request_id=request_id)
        raise
    explicit_agent = bool(arguments.get("agent"))
    # A call takes the default namespace when it names none (a blank or "-" names none,
    # as the gates read it) and the default may fill it.
    default_fits = _takes_default_namespace(op, arguments, defaults, auth)
    unaddressed_away = not default_fits and not present(arguments.get("namespace"))
    if unaddressed_away:
        # No default fills it there: a required namespace fails validation naming it, an
        # optional one runs org-wide.
        arguments.pop("namespace", None)
    takes_default_ns = not present(arguments.get("namespace")) and default_fits
    # An empty default namespace (a delegated token whose claim holds no home)
    # is not filled in: the call then fails validation naming `namespace`.
    filled_ns = (
        bool(defaults and defaults["namespace"])
        and "namespace" in op.input_model.model_fields
        and takes_default_ns
        and not op.name.startswith("code.")
    )
    if defaults:
        _fill_identity_defaults(op, arguments, defaults, takes_default_ns, auth)
    if op.name == SEARCH_OP and defaults and not defaults["namespace"] and takes_default_ns:
        filled_ns = _address_first_claim(arguments, defaults.get("readable") or [])
    note_default_namespace(filled_ns, str(arguments.get("namespace") or ""), auth)
    _scope_arguments(op.name, arguments, defaults, explicit_agent)
    if (
        defaults
        and defaults["namespace"]
        and gates.org_for_op(op.name, arguments.get("org"), auth) in (None, defaults["org"])
        and "lesson_namespaces" in op.input_model.model_fields
    ):
        # A code read's lessons include the caller's own memories, from its memory home,
        # when the read acts in the caller's org (its code scope or plane may be another's).
        arguments.setdefault("lesson_namespaces", [defaults["namespace"]])
    await _tag_session_repository(op, arguments, auth)
    if op.name == SEARCH_OP and unaddressed_away:
        await _address_away(arguments, auth, request_id)  # no default there
    elif op.name == SEARCH_OP and filled_ns:
        await _address_home(arguments, auth)

    # Read-shaped ops default to cross-agent within the namespace (memory is
    # shared across tools). Writes keep the caller's own agent for provenance.
    # Caller can opt back into strict-agent by passing their agent explicitly.
    if defaults and op.name in _MCP_CROSS_AGENT_READS:
        if not arguments.get("agent") or arguments.get("agent") == defaults.get("agent"):
            arguments["agent"] = "*"
    # The assistant writes nothing, so its client's own agent holds no rows. A read it names
    # no agent for keeps the op's own default (`memory.ask` across agents, `mentor.brief`
    # the namespace's top writer); a read of one writer's rows (ASSISTANT_NAMED_AGENT_OPS)
    # is refused for the missing `agent` rather than answering empty. `memory.get` keeps
    # the client's agent and falls back to the row under any agent itself.
    agent_field = op.input_model.model_fields.get("agent")
    if assistant_call() and not explicit_agent and agent_field is not None:
        if op.name in ASSISTANT_NAMED_AGENT_OPS:
            arguments.pop("agent", None)
        elif isinstance(agent_field.default, str) and op.name not in _MCP_CROSS_AGENT_READS:
            arguments["agent"] = agent_field.default
    return request_id, defaults


def _fill_identity_defaults(
    op: Operation,
    arguments: dict[str, Any],
    defaults: dict[str, Any],
    takes_default_ns: bool,
    auth: Any,
) -> None:
    """Fill the caller's defaults into the fields `op` takes that the call left unset (in
    place): the org `filled_org` names; on every op but code.* the default namespace
    where the call takes it, and the agent, user and session."""
    # A blank or "-" org names none, as the gates read it.
    if not present(arguments.get("org")) and (org := filled_org(op, auth)):
        arguments["org"] = org
    if op.name.startswith("code."):
        return
    field_names = set(op.input_model.model_fields.keys())
    for k, v in defaults.items():
        missing = takes_default_ns if k == "namespace" else not arguments.get(k)
        if v and k != "org" and k in field_names and missing:
            arguments[k] = v


def _pop_idempotency_key(op: Operation, arguments: dict[str, Any]) -> str:
    """The client's idempotency key for an idempotent op, "" when absent.
    MCP has no Idempotency-Key header, so it rides as a hidden
    `_idempotency_key` / `idempotency_key` argument, popped before Pydantic
    validation so input models stay unchanged. An input model that declares
    `idempotency_key` itself (task.create's durable dedupe) keeps it."""
    if not op.idempotent:
        return ""
    for name in ("_idempotency_key", "idempotency_key"):
        if nests_past(arguments.get(name), MAX_NESTING):
            return ""  # left in the arguments: the check before validation refuses it by name
    raw_idem = arguments.pop("_idempotency_key", None)
    if raw_idem is None:
        if "idempotency_key" in op.input_model.model_fields:
            raw_idem = arguments.get("idempotency_key")
        else:
            raw_idem = arguments.pop("idempotency_key", None)
    return str(raw_idem) if raw_idem else ""


async def _idempotency_gate(
    call: _AdmittedCall, name: str, client_key: str
) -> tuple[dict[str, Any] | None, Scope | None, str | None]:
    """The replay decision (`gates.idempotency_check`) for the call's key,
    rendered: a response ends the call (IDEMPOTENT_CONFLICT or
    IDEMPOTENT_IN_PROGRESS, or the cached
    result replayed); otherwise the scope and hash ride to the post-handler
    rows. The validated input is hashed as HTTP hashes it; a run the session
    stamped is not part of what the caller asked."""
    req_id, op, arguments, request_id = call.req_id, call.op, call.arguments, call.request_id
    replay = await gates.idempotency_check(
        op,
        call.auth,
        call.target,
        client_key,
        call.input_obj,
        unset=("run_id",) if call.stamped_run else (),
    )
    if replay.conflict:
        if replay.in_progress:
            msg = gates.IN_PROGRESS_MESSAGE
            body: dict[str, Any] = {
                "error": msg,
                "code": "IDEMPOTENT_IN_PROGRESS",
                "in_progress": True,
                "retry_after_s": 1,
            }
        else:
            msg = "Idempotency key reused with different tool arguments."
            body = {"error": msg, "code": "IDEMPOTENT_CONFLICT"}
        # After the rate limiter, which bounds these rows: one per entry.
        _emit_mcp_event(
            op.name, arguments, 0, success=False, error_code=body["code"], request_id=request_id
        )
        return (
            _ok(
                req_id,
                {
                    "content": [{"type": "text", "text": msg}],
                    "isError": True,
                    "structuredContent": body,
                },
            ),
            replay.scope,
            replay.body_hash,
        )
    if replay.hit is not None:
        stored = replay.hit.body
        # A cut answer is replayed as it was served, not trimmed (`_success_response`).
        cached = keep_coverage(
            op.output_model,
            stored,
            stored if served_cut(stored) else lean_result(stored, arguments),
        )
        # Timed from the request's start, as a handler's run is.
        elapsed_ms = request_work.ms_since(request_work.request_began())
        request_work.mark_replayed()  # no handler ran: the usage meter bills it once
        ratelimit.keep_charge()  # a stored answer replayed spends the early charge
        _emit_mcp_event(
            op.name, arguments, elapsed_ms, success=True, error_code="", request_id=request_id
        )
        result = {
            "content": [{"type": "text", "text": tool_text(op.output_model, cached)}],
            "isError": False,
            "structuredContent": cached if isinstance(cached, dict) else {"result": cached},
            "_meta": {"idempotentReplay": True},
        }
        return _ok(req_id, result), replay.scope, replay.body_hash
    return None, replay.scope, replay.body_hash


async def _named_input(
    req_id: Any,
    op: Operation,
    arguments: dict[str, Any],
    auth: Any,
    request_id: str,
    *,
    toolset: str | None = None,
    include_example: bool = True,
) -> BaseModel | dict[str, Any]:
    """Phase 4 of `_call_tool` with a `<repository>@<branch>` namespace resolved to
    its branch's (`gates.with_branch_name`, as HTTP does), on the arguments as the gate
    reads them (`gates.with_resolved_org`). The resolved name is written into
    `arguments`, as the screen writes it, so the ledger and admission rows name the
    namespace the call runs on. Returns the input model, or the refusal response:
    UNKNOWN_BRANCH for a branch the caller cannot read, the gate's refusal
    (`_authorize_call`) when a read check could not run, else `_validated_input`'s."""
    try:
        named = await gates.with_branch_name(op, arguments, auth)
    except UnknownBranchError as e:
        _emit_refused(op.name, arguments, error_code=e.code, request_id=request_id, error=e)
        return _ok(req_id, refusal_result(e))
    except PermissionError as e:
        _emit_refused(
            op.name, arguments, error_code=gates.ROLE_REFUSAL_CODE, request_id=request_id, error=e
        )
        org = gates.resolve_org(op, arguments.get("org"), auth)
        ns = str(arguments.get("namespace") or "")
        return _ok(req_id, await forbidden_result(op, e, auth, org, ns))
    if named is not arguments:
        arguments["namespace"] = named["namespace"]
    return _validated_input(
        req_id,
        op,
        gates.with_resolved_org(op, arguments, auth),
        request_id,
        toolset=toolset,
        include_example=include_example,
    )


def _validated_input(
    req_id: Any,
    op: Operation,
    arguments: dict[str, Any],
    request_id: str,
    *,
    toolset: str | None = None,
    include_example: bool = True,
) -> BaseModel | dict[str, Any]:
    """Phase 4 of `_call_tool`: the misspelled-argument refusal, then
    Pydantic validation. Returns the input model, or the refusal response
    (a dict) when the call ends here. A call whose unread argument names cannot all be
    listed ends here and names no key (`named_argument_error`); an op that retains no
    payload files that refusal with no argument."""
    refused = named_argument_error(op, arguments)
    if refused is not None:
        _emit_refused(
            op.name,
            refused.ledger_body(arguments),
            error_code=refused.error_detail()["code"],
            request_id=request_id,
        )
        return _ok(req_id, refused_result(op, refused.error_detail()))

    # Validate input via Pydantic
    try:
        input_obj = op.input_model.model_validate(
            mcp_default_arguments(op.name, arguments, toolset=toolset)
        )
    except ValidationError as e:
        # The failing field on the row, and a code.* trace row (each once a batch).
        errors = _validation_errors(e)
        if _emit_refused(
            op.name,
            arguments,
            error_code="VALIDATION_FAILED",
            request_id=request_id,
            error=validation_note(errors),
        ):
            schedule_code_trace_validation_failure(op.name, arguments, errors)
        return _ok(
            req_id, tool_error(*feedback(op, arguments, errors, include_example=include_example))
        )
    if (
        isinstance(input_obj, CodeSymbolInput)
        and not input_obj.include_body
        and "example_context_lines" not in arguments
    ):
        input_obj.example_context_lines = 0
    if isinstance(input_obj, CodeSearchInput) and search_reply_is_places(arguments):
        # The call's budget bounds the places. The op's own would elide the bodies
        # their matching lines come from.
        input_obj.token_budget = 0
    return input_obj


async def _authorize_call(
    req_id: Any,
    op: Operation,
    input_obj: BaseModel,
    arguments: dict[str, Any],
    auth: Any,
    request_id: str,
) -> gates.Target | dict[str, Any]:
    """Phase 5 of `_call_tool`: the shared authorization target and gate
    (server/transport/gates.py), the role / namespace check; what an admitted call
    leaves comes after the namespace rate tier (`_admission_refusal`). Returns the
    target, or the refusal
    response: AUTH_INSUFFICIENT (a code/tracker index says how to get in),
    IDENTITY_INCOMPLETE, WRONG_CELL, ORG_SUSPENDED or ORG_NOT_FOUND, and for an admitted
    caller OP_NOT_ON_MCP when the call gives a field only a person may give
    (`_person_field_refusal`). Any other error propagates, a LoomServerError ledgered
    first."""
    from server.core.errors import IdentityIncompleteError

    try:
        target = gates.authz_target(
            op,
            org=getattr(input_obj, "org", None),
            namespace=getattr(input_obj, "namespace", None),
            auth=auth,
        )
        await gates.authorize(op, auth, target, transport="mcp")
    except PermissionError as e:
        _emit_refused(
            op.name, arguments, error_code=gates.ROLE_REFUSAL_CODE, request_id=request_id, error=e
        )
        return _ok(req_id, await forbidden_result(op, e, auth, target.org, target.namespace))
    except (IdentityIncompleteError, WrongCellError, *ORG_REFUSED) as e:
        # HTTP's 400 IDENTITY_INCOMPLETE, 409 WRONG_CELL, 403 ORG_SUSPENDED or 404
        # ORG_NOT_FOUND, as a tool result: escaping, it would become a bare HTTP error with
        # no JSON-RPC frame and lose the batch.
        _emit_refused(op.name, arguments, error_code=e.code, request_id=request_id)
        return _ok(req_id, refusal_result(e))
    except LoomServerError as e:
        # A read the gate could not make past its cache (a 503): counted
        # against the server, then answered as raised.
        _emit_refused(op.name, arguments, error_code=e.code, request_id=request_id, error=e)
        raise
    return _person_field_refusal(req_id, op, input_obj, arguments, request_id) or target


def _person_field_refusal(
    req_id: Any, op: Operation, input_obj: BaseModel, arguments: dict[str, Any], request_id: str
) -> dict[str, Any] | None:
    """OP_NOT_ON_MCP for a call that gives a field only a person may give
    (`Operation.person_fields`), naming the fields; None for any other call. Checked once
    the caller is authorized, so an unauthorized one is told that first."""
    if op.person_fields is None or not (fields := op.person_fields(input_obj)):
        return None
    body = person_field_refusal(op.name, fields)
    _emit_refused(op.name, arguments, error_code="OP_NOT_ON_MCP", request_id=request_id)
    return _ok(
        req_id,
        {
            "content": [{"type": "text", "text": f"{body['error']}; instead: {body['instead']}"}],
            "isError": True,
            "structuredContent": body,
        },
    )


def _emit_refused(
    op_name: str,
    arguments: dict[str, Any],
    *,
    error_code: str,
    request_id: str,
    error: BaseException | None = None,
) -> bool:
    """A call's row when it is refused before its handler runs: within a
    batch, a caller's refusal once and a server fault a few times, as
    `mcp_ledger` explains.
    False when the batch already wrote it, so the caller skips its other
    rows too."""
    from server.auth.fail_closed import answered_unverified
    from server.observability.sli import row_status
    from server.transport._common import ledger_identity

    # The org the row is filed under, which is not the call's when the row does not take it.
    org = ledger_identity(arguments, failed=True)["org"]
    status = row_status(False, error_code, error, server_fault=answered_unverified())
    first = batch_allows_row(op_name, error_code, org, status)
    if first:
        _emit_mcp_event(
            op_name,
            arguments,
            0,
            success=False,
            error_code=error_code,
            request_id=request_id,
            error=error,
        )
    return first


@dataclass(slots=True)
class _AdmittedCall:
    """What the phases after authorization share: the validated call, its
    identity and the namespace/org the limiter, telemetry and post-handler
    rows key on. Request-scoped; built once `_authorize_call` admits."""

    req_id: Any
    op: Operation
    input_obj: BaseModel
    arguments: dict[str, Any]
    auth: Any
    request_id: str
    mcp_session_id: str
    rl_ns: str
    rl_org: str
    target: gates.Target
    # The server stamped `run_id` (the session's run, or the run a decision claims), not
    # the caller.
    stamped_run: bool = False


async def _admission_refusal(call: _AdmittedCall) -> dict[str, Any] | None:
    """Phase 6 of `_call_tool`: the traffic class, the namespace rate tier, what an
    admitted call leaves (`gates.admitted`), the read scope (which may rewrite
    `call.input_obj`), then the history policy gate — HTTP's order after
    authorization. Returns the refusal response, or None to run the handler. The
    classifier and the limiter FAIL OPEN (gates); the policy gate turns only
    PolicyForbiddenError, and the read-scope gate only AuthInsufficientError and
    IdentityIncompleteError, into a refusal."""
    req_id, op, input_obj, arguments = call.req_id, call.op, call.input_obj, call.arguments
    auth, request_id, target = call.auth, call.request_id, call.target
    # Published for the ClickHouse settings composer, the ask handler's tier
    # policy and the ledger row; keys the limiter below.
    traffic_class, _source = await gates.traffic_class(op, auth, target, arguments)
    refused = await _namespace_tier_refusal(call, traffic_class)
    if refused is not None:
        return refused
    # A call the namespace tier refused leaves no audit row and registers nothing.
    await gates.admitted(op, auth, target, transport="mcp")

    # Read scope first, as HTTP: the policy never evaluates a rule for a user the
    # token is not pinned to, and it sees the pinned input.
    from server.core.errors import AuthInsufficientError, IdentityIncompleteError

    try:
        call.input_obj = gates.read_scope(op, auth, input_obj)
    except (AuthInsufficientError, IdentityIncompleteError) as e:
        _emit_refused(op.name, arguments, error_code=e.code, request_id=request_id)
        return _ok(req_id, refusal_result(e))

    # History policy, at parity with HTTP: after authz, before the handler.
    # Off → no-op; shadow → records; enforce → structured denial.
    from server.identity.app.policy_gate import PolicyForbiddenError as _PolicyForbidden

    try:
        await gates.policy(op, target, call.input_obj, arguments, request_id=request_id)
    except _PolicyForbidden as e:
        _emit_refused(
            op.name, arguments, error_code="POLICY_FORBIDDEN", request_id=request_id, error=e
        )
        return _ok(
            req_id,
            {
                "content": [{"type": "text", "text": e.message}],
                "isError": True,
                "structuredContent": e.to_detail(),
            },
        )
    return None


async def _namespace_tier_refusal(call: _AdmittedCall, traffic_class: str) -> dict[str, Any] | None:
    """The namespace rate tier (`gates.rate_limit`), with one bounded wait; the refusal
    response, or None."""
    req_id, op, arguments = call.req_id, call.op, call.arguments
    auth, request_id, target = call.auth, call.request_id, call.target
    rl = gates.rate_limit(op, auth, target, traffic_class)
    if rl is not None and not rl.allowed:
        # Wait out the hint once and re-check. The SDK honours Retry-After;
        # an MCP host does not, so without this every refusal would reach the
        # model as a failed tool call.
        rl = await _ratelimit_retry_once(rl, op, auth, target, traffic_class=traffic_class)
    if rl is not None and not rl.allowed:
        _emit_refused(op.name, arguments, error_code="RATE_LIMITED", request_id=request_id)
        wait = gates.retry_after_s(rl)
        msg = f"{gates.rate_limited_message(op, target)} (retry in {wait}s)"
        return _ok(
            req_id,
            {
                "content": [{"type": "text", "text": msg}],
                "isError": True,
                "structuredContent": {"error": msg, "code": "RATE_LIMITED", "retry_after_s": wait},
            },
        )
    return None
