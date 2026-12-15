"""MCP transport — JSON-RPC over HTTP at `/mcp`.

Every operation in the registry becomes one MCP tool, auto-derived:
  • name        : op.mcp_tool_name     (e.g. `loom_memory_get`)
  • description : curated text in mcp_descriptions.TOOL_DESCRIPTIONS keyed
                  by op.name, else a generated metadata fallback
  • inputSchema : Pydantic-derived JSON Schema from op.input_model
  • outputSchema: Pydantic-derived JSON Schema from op.output_model

Streamable-HTTP request/response (no SSE; no server-initiated events).
Methods: `initialize`, `tools/list`, `tools/call`, the prompt and resource
methods, and `skills/list` / `skills/get`; notifications are accepted and
produce no response.

`tools/call` enforces the same role / namespace / rate-limit / audit /
budget checks as HTTP. MCP has no idempotency header, so callers may pass
`_idempotency_key` in tool arguments for replay semantics.

The endpoint and the JSON-RPC dispatch live here. The rest live in
one-directional modules (none import back into this one):
  • mcp_config    — constants + JSON-RPC envelope helpers
  • mcp_schemas   — JSON-Schema transformation for descriptors
  • mcp_identity  — client-name slugify / session→agent cache / caller defaults
  • mcp_tools     — tool descriptors, the loom_search rendering, the per-call ledger rows
  • mcp_ledger    — the rows of calls refused before their handler, once per batch
  • mcp_op        — the `loom_op` tool: an op by name, and the ones kept off MCP
  • mcp_primer    — the primer and the prompts / resources / initialize surfaces
  • mcp_skills    — the skills extension: the served skills, their listing and files
  • mcp_auth      — bearer verification, 401 answers, the pre-dispatch screen
  • mcp_call      — one `tools/call`, from tool resolution to the handler
  • mcp_outcome   — the call's telemetry, result and failure answer
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from contextlib import ExitStack
from functools import partial
from typing import Any

from fastapi import APIRouter, FastAPI, Request, Response

from server.auth.context import caller_org
from server.core import admission, ratelimit, request_tail, request_work
from server.core.admission import ServerBusyError
from server.core.errors import LoomServerError, RateLimitedError, classified
from server.observability import invocation, otel
from server.observability.consumer import ASSISTANT_CONSUMER
from server.observability.run_context import clean_run_id, set_claimed_run
from server.operations.base import Operation
from server.transport import gates, mcp_skills
from server.transport import mcp_runs as _mcp_runs
from server.transport.arg_check import quoted_name, shown_name, unencodable_identity
from server.transport.assistant_call import set_answer_run
from server.transport.mcp_auth import (
    _echo_request_id,
    _effective_auth_mode,
    _first_method_requiring_auth,
    _not_on_mcp,
    _reject_unauthenticated,
    _screen_tool_call,
    _served_without_token,
    _token_refused,
    _verify_bearer,
)
from server.transport.mcp_call import _call_tool
from server.transport.mcp_config import (
    _LOOM_ACTIVATE_TOOL_NAME,
    _TRANSPORT_ERROR_ID,
    INVALID_PARAMS,
    INVALID_REQUEST,
    LIST_TTL_MS,
    MAX_BATCH_ENTRIES,
    MCP_SUPPORTED_PROTOCOL_VERSIONS,
    META_SERVER_INFO,
    METHOD_NOT_FOUND,
    PARSE_ERROR,
    SERVER_ERROR,
    SERVER_INFO,
    UNSUPPORTED_PROTOCOL_VERSION,
    _err,
    _ok,
    cache_hints,
    negotiate_protocol_version,
    protocol_version_supported,
    requested_meta_version,
    unsupported_version_error,
)
from server.transport.mcp_identity import (
    _MCP_AGENT_BY_SESSION,
    _client_name_to_agent,
    _remember_client_for_session,
    _resolve_client_name,
    new_session_id,
)
from server.transport.mcp_ledger import emit_token_refusal
from server.transport.mcp_op import (
    LOOM_OP_TOOL_NAME,
    REQUEST_ID_ERROR,
    invalid_request_id,
    op_of,
    private_op_name,
)
from server.transport.mcp_op import route as route_loom_op
from server.transport.mcp_primer import (
    _emit_initialize_event,
    _get_prompt,
    _initialize_instructions,
    _prompts_descriptor,
    _read_resource,
    _resources_descriptor,
    inlines_profile,
)
from server.transport.mcp_refusals import classify_tool_errors, refusal_result
from server.transport.mcp_schemas import plugin_profile
from server.transport.mcp_tools import (
    _tools_descriptor,
    assistant_connection,
    code_only_listing,
    lists_follow_code_scope,
    plugin_listing,
    tools_follow_loading_header,
)

log = logging.getLogger(__name__)


# ============================================================
# JSON-RPC dispatch
# ============================================================


def answer_run_of(request: Any, toolset: str | None, auth: Any) -> str:
    """The answer an assistant connection's call serves (its `X-Loom-Run-Id`, which the
    agent's MCP server sends): its tool calls are ledgered under it. '' elsewhere, and
    for a token whose consumer is not `loom-assistant` (as every answer token's is), so a
    caller's own token files nothing under an answer's id."""
    if not assistant_connection(toolset):
        return ""
    if getattr(auth, "consumer", "") != ASSISTANT_CONSUMER:
        return ""
    return clean_run_id(request.headers.get("X-Loom-Run-Id"))


def claimed_run_of(request: Any, toolset: str | None) -> str:
    """The run the `X-Loom-Run-Id` header claims, which an op that takes its run from it
    resolves (`resolve_run`) and a `decision.record` naming no run takes
    (`mcp_call._input_with_claimed_run`); '' on the assistant toolset, where the header
    is an answer's id, never a run."""
    if assistant_connection(toolset):
        return ""
    return request.headers.get("X-Loom-Run-Id") or ""


def _listing_params(request: Any) -> dict[str, str | None]:
    """The per-request `tools/list` selectors on the MCP URL: `?schema_profile=` and
    `?toolset=`, and `?mode=`, which names the one plane a plugin connection lists
    (`plugin_profile`)."""
    query = request.query_params
    return {
        "schema_profile": plugin_profile(query.get("schema_profile"), query.get("mode")),
        "toolset": query.get("toolset"),
    }


def _call_label(params: dict[str, Any]) -> str:
    """A `tools/call` span's label until the call resolves its op (`invocation.name_call`)."""
    name = params.get("name")
    return name if name in (_LOOM_ACTIVATE_TOOL_NAME, LOOM_OP_TOOL_NAME) else "tools/call"


# JSON-RPC errors that refuse a malformed or unsupported request.
_PROTOCOL_REFUSALS = (INVALID_REQUEST, INVALID_PARAMS, UNSUPPORTED_PROTOCOL_VERSION)


def _call_outcome(response: dict[str, Any]) -> str:
    error = response.get("error")
    result = response.get("result")
    if isinstance(error, dict):
        detail = error.get("data")
        detail = detail if isinstance(detail, dict) else {}
        if not detail.get("code"):
            return "refusal" if error.get("code") in _PROTOCOL_REFUSALS else "error"
    elif isinstance(result, dict) and result.get("isError"):
        detail = result.get("structuredContent")
        detail = detail if isinstance(detail, dict) else {}
    else:
        return "success"
    return invocation.classify(detail.get("code"), detail.get("status"), detail.get("category"))


def _version_refusal(payload: dict[str, Any]) -> dict[str, Any] | None:
    """A 2026-07-28 client declares its version on every request; one this
    transport does not serve gets the error naming the versions it can retry
    with. `server/discover` is exempt: it is answered before a version is picked."""
    version = requested_meta_version(payload)
    if (
        version is None
        or payload.get("method") == "server/discover"
        or protocol_version_supported(version)
    ):
        return None
    return unsupported_version_error(payload.get("id"), version)


async def _gate_and_observe(
    payload: Any,
    *,
    headers: Mapping[str, str],
    dispatch: Callable[[Any], Awaitable[dict[str, Any] | None]],
    auth: Any,
) -> dict[str, Any] | None:
    """Refuse an id no answer can return first, then an unsupported protocol
    version, then dispatch; a `tools/call` runs in its own call span."""
    if not isinstance(payload, dict):
        return await dispatch(payload)
    # A notification gets no answer, and a read nobody receives is not run.
    if "id" not in payload and private_op_name(payload) is not None:
        return None
    # Before anything runs and any answer that repeats the id: an id no answer can return.
    if invalid_request_id(payload):
        return _err(_TRANSPORT_ERROR_ID, INVALID_REQUEST, REQUEST_ID_ERROR)
    refusal = _version_refusal(payload)
    if payload.get("method") != "tools/call":
        return refusal if refusal is not None else await dispatch(payload)
    params = payload.get("params")
    params = params if isinstance(params, dict) else {}
    operation = _call_label(params)
    with invocation.mcp_call(params, headers=headers, operation=operation) as span:
        otel.stamp_token_identity(auth, operation)
        result = refusal if refusal is not None else await dispatch(payload)
        if result is not None:
            invocation.record_outcome(span, _call_outcome(result))
        return result


def _capabilities(
    params: dict[str, Any], toolset: str | None, schema_profile: str | None
) -> dict[str, Any]:
    """The server's capabilities in an `initialize` or `server/discover` answer: the
    three primitives, and the skills extension for a client that declares it. A
    plugin connection lists no resource whatever the request (`_list_result`), so it
    declares none: Claude Code adds its resource tools to a session when a connected
    server declares resources, and the primer resource holds the rules and the
    profile, where the connection's `initialize` instructions carry the profile and
    one paragraph in place of the rules. In code mode it lists no prompt either, so
    it declares tools alone."""
    lists: dict[str, Any] = {"prompts": {}, "resources": {}}
    if plugin_listing(toolset, schema_profile):
        lists = {} if code_only_listing(toolset, schema_profile) else {"prompts": {}}
    return {"tools": {}, **lists, **mcp_skills.declared(params, toolset, schema_profile)}


async def _dispatch_request(
    payload: dict[str, Any],
    auth: Any = None,
    client_name: str | None = None,
    mcp_session_id: str = "",
    schema_profile: str | None = None,
    toolset: str | None = None,
) -> dict[str, Any] | None:
    """Process one JSON-RPC request. Returns response or None (notification).

    ``client_name`` is the resolved MCP `clientInfo.name` for this request
    (inline on `initialize`, else cached against `Mcp-Session-Id`). Threaded
    into the write/observability paths so provenance is attributed to the
    actual client rather than the default agent.

    ``mcp_session_id`` is the server-assigned `Mcp-Session-Id`, threaded into
    the observability layer so MCP traces carry a session even when the caller
    passes no payload `session_id`, and one agent's conversation stays
    navigable.
    """
    if not isinstance(payload, dict):
        return _err(_TRANSPORT_ERROR_ID, INVALID_REQUEST, "Request must be a JSON object")

    req_id = payload.get("id")
    method = payload.get("method")
    params = payload.get("params")
    if params is None:
        params = {}
    elif not isinstance(params, dict):
        return _err(
            req_id,
            INVALID_PARAMS,
            f"{shown_name(method) or 'The request'} 'params' must be an object",
        )

    if method == "server/discover":
        return _ok(
            req_id,
            await _discover_result(
                auth, params, toolset, schema_profile=schema_profile, client_name=client_name
            ),
        )

    if method == "initialize":
        result: dict[str, Any] = {
            # The client's version when this transport serves it, else the
            # latest it serves — the lifecycle spec's negotiation rule.
            "protocolVersion": negotiate_protocol_version(params.get("protocolVersion")),
            "serverInfo": SERVER_INFO,
            # Four surfaces for the primer (clients differ in what they
            # support): `instructions` here (zero-action session-start
            # channel, `_initialize_instructions`), the `loom://primer`
            # resource, the `loom` prompt, and the `loom_activate` tool.
            "capabilities": _capabilities(params, toolset, schema_profile),
        }
        try:
            instructions = await _initialize_instructions(
                auth, toolset, schema_profile=schema_profile, client_name=client_name
            )
        except Exception as e:  # noqa: BLE001 — the handshake must not fail on a primer render
            # Enhancement only — the handshake must not fail on a render hiccup.
            log.warning("initialize instructions render failed (non-fatal): %s", e)
            instructions = ""
        if instructions:
            result["instructions"] = instructions
            # The handshake is a profile read — the primer
            # inlines the caller's profile sections — so it leaves a ledger
            # row like `loom_activate` does, and the Profile page's "read by"
            # chip stops saying "never read" to a client that reads it on
            # every connect. Anonymous probes carry no profile and no row, and neither
            # does a primer that inlines none: the assistant toolset's, and a
            # plugin's in code mode.
            if auth is not None and inlines_profile(toolset, schema_profile):
                await _emit_initialize_event(auth, client_name)
        return _ok(req_id, result)

    # Notifications (no response by JSON-RPC spec)
    if method == "notifications/initialized":
        return None
    if method == "notifications/cancelled":
        return None
    if method == "ping":
        return _ok(req_id, {})

    if method in ("tools/list", "prompts/list", "resources/list"):
        return _ok(req_id, await _list_result(method, toolset, schema_profile))

    if method == "tools/call":
        from server.transport.lean_results import single_channel

        return single_channel(
            classify_tool_errors(
                await _call_tool(
                    req_id,
                    params,
                    auth,
                    client_name,
                    mcp_session_id=mcp_session_id,
                    toolset=toolset,
                    schema_profile=schema_profile,
                )
            ),
            _client_name_to_agent(client_name),
        )

    if method == "prompts/get":
        return await _get_prompt(req_id, params, auth, client_name, toolset, schema_profile)

    if method in ("skills/list", "skills/get", "resources/read"):
        skill = mcp_skills.answer(method, req_id, params, toolset, schema_profile)
        if skill is not None:
            return skill

    if method == "resources/read":
        return await _read_resource(req_id, params, auth, toolset, schema_profile)

    return _err(req_id, METHOD_NOT_FOUND, f"Method not found: {quoted_name(method)}")


async def _list_result(
    method: str, toolset: str | None, schema_profile: str | None
) -> dict[str, Any]:
    """`tools/list`, `prompts/list` or `resources/list`. `?schema_profile=compact`
    on the MCP URL selects the compact listing (see mcp_schemas.compact_descriptor);
    `?toolset=coding` selects a toolset — one deployment serves both archetypes.
    Defaults from settings; an unknown value is the default.

    A listing is a property of the deployment and the URL, not of the caller: its
    cache hint lets a client hold it for five minutes and share it across callers,
    while the HTTP response itself is `no-store`. The lists of a `coding` connection
    whose URL asks for the compact profile also follow the request's repository
    header, so only the client keeps those, bound or not. Bound, it lists the code
    tools alone, and no prompt and no resource: both offer memory routing, through
    tools that listing leaves out. So does a plugin connection in code mode, whose
    prompts and resources follow its URL alone. A plugin connection lists no resource
    in any mode (`_capabilities`). Its `tools/list` follows its `X-Loom-Tool-Loading`
    header, so only the client keeps that list."""
    private = lists_follow_code_scope(toolset, schema_profile) or (
        method == "tools/list" and tools_follow_loading_header(schema_profile)
    )
    scope = "private" if private else "public"
    if method == "tools/list":
        listed: dict[str, Any] = {
            "tools": await _tools_descriptor(schema_profile=schema_profile, toolset=toolset)
        }
    elif code_only_listing(toolset, schema_profile) or (
        method == "resources/list" and plugin_listing(toolset, schema_profile)
    ):
        listed = {method.removesuffix("/list"): []}
    elif method == "prompts/list":
        listed = {"prompts": _prompts_descriptor(toolset)}
    else:
        listed = {"resources": _resources_descriptor(toolset)}
    return {**listed, **cache_hints(LIST_TTL_MS, scope)}


async def _discover_result(
    auth: Any,
    params: dict[str, Any],
    toolset: str | None = None,
    *,
    schema_profile: str | None = None,
    client_name: str | None = None,
) -> dict[str, Any]:
    """`server/discover` (2026-07-28): the versions this
    transport serves, its capabilities and identity, and the same primer the
    `initialize` result carries — so a client that probes before choosing a
    version learns it must open with `initialize` on one of these, and a
    client that only wants to display the server needs no handshake. The
    capabilities are the ones `initialize` answers the same client with."""
    result: dict[str, Any] = {
        "resultType": "complete",
        "supportedVersions": list(MCP_SUPPORTED_PROTOCOL_VERSIONS),
        "capabilities": _capabilities(params, toolset, schema_profile),
        "_meta": {META_SERVER_INFO: SERVER_INFO},
        # The instructions are the caller's (profile, namespaces): private.
        **cache_hints(LIST_TTL_MS, "private"),
    }
    try:
        instructions = await _initialize_instructions(
            auth, toolset, schema_profile=schema_profile, client_name=client_name
        )
    except Exception as e:  # noqa: BLE001 — discover must not fail on a primer render
        log.warning("discover instructions render failed (non-fatal): %s", e)
        instructions = ""
    if instructions:
        result["instructions"] = instructions
    return result


def _initialize_client_name(req: dict[str, Any]) -> str | None:
    params = req.get("params")
    info = params.get("clientInfo") if isinstance(params, dict) else None
    name = info.get("name") if isinstance(info, dict) else None
    return name if isinstance(name, str) else None


def _accepted(response: Response) -> Response:
    """202 with an empty body — the Streamable HTTP answer to a notification.
    FastAPI does not merge the injected response's headers
    onto a directly returned Response, so `Mcp-Session-Id` is copied over."""
    return Response(status_code=202, headers=dict(response.headers))


_SEND_ALONE = "Send this request individually"
# The methods whose ledger row is timed from the request's start (`request_began`): a tool
# call, and the `loom` prompt's primer.
_TIMED_METHODS = ("tools/call", "prompts/get")


async def _dispatch_batch(
    payload: list[Any], dispatch: Callable[[Any], Awaitable[dict[str, Any] | None]]
) -> list[dict[str, Any]]:
    """Each entry of a JSON-RPC batch in turn, its answers in order.

    One span per entry: a call's tenant identity is stamped on the span it
    runs under, so without an entry span every entry's namespace would land
    on the shared batch request span. A refusal the entries repeat is
    ledgered once (`mcp_ledger.one_refusal_row_each`).

    A live read is refused before it runs when other entries share the batch: its
    publication would have to outlast the entries after it, and two of them would
    each hold the source lock while waiting on the other."""
    from server.transport.mcp_ledger import one_refusal_row_each

    responses: list[dict[str, Any]] = []
    with one_refusal_row_each():
        for i, req in enumerate(payload):
            private = private_op_name(req) if len(payload) > 1 and isinstance(req, dict) else None
            if private is not None:
                # Refused for its framing before any dispatch, so like a single live
                # notification or bad request id it writes no ledger row.
                if "id" in req:
                    req_id = _TRANSPORT_ERROR_ID if invalid_request_id(req) else req["id"]
                    responses.append(_err(req_id, INVALID_REQUEST, _SEND_ALONE))
                continue
            request_work.begin()
            method = (shown_name(req.get("method")) or "") if isinstance(req, dict) else ""
            with request_tail.publication_group() as publication:
                with otel.traced("mcp.batch.entry", rpc_method=method, batch_index=i):
                    resp = await dispatch(req)
                marked = request_work.mirror_marked()
                if marked:
                    if resp is not None and len(payload) > 1:
                        resp = _err(resp.get("id"), INVALID_REQUEST, _SEND_ALONE)
                    await request_tail.drain_required()
                if resp is not None:
                    if not marked or len(payload) == 1:
                        publication.commit()
                    responses.append(resp)
                if method in _TIMED_METHODS:
                    # This entry's row holds the time so far. The next is timed from here,
                    # after this entry's required mirror work has committed.
                    request_work.restart_request_clock()
    return responses


async def _parsed_body(request: Request) -> Any:
    """The body as JSON, its parsed size reserved first: past the process's body pool an
    HTTP 429 or 413 answers before any entry, since a frame would need the entries' ids,
    which means parsing the body the process has just refused to hold. ValueError when
    the body cannot be read or is not JSON."""
    try:
        body = await request.body()
    except Exception as e:
        # Any read failure answers PARSE_ERROR. A body the guard refused for the pools
        # (`_Refused`) lands here too, and the guard sends its 429 or 413 instead.
        raise ValueError("the body could not be read") from e
    admission.reserve_json(body)
    return admission.parse_json(body)


async def _admitted_entry(
    req: Any, run: Callable[[Any], Awaitable[dict[str, Any] | None]]
) -> dict[str, Any] | None:
    """One entry with a request slot of its own (`admission.entry`). A full pool answers
    inside the batch, so the other entries keep their answers."""
    try:
        with admission.entry():
            return await run(req)
    except ServerBusyError as e:
        return _busy_answer(req, e)


def _busy_answer(req: Any, e: ServerBusyError) -> dict[str, Any] | None:
    """An entry the process could not admit: a tool result for a `tools/call`, which MCP
    hosts show the model, a JSON-RPC error frame for any other method, nothing for a
    notification."""
    if not isinstance(req, dict) or "id" not in req:
        return None
    if req.get("method") == "tools/call":
        return classify_tool_errors(_ok(req["id"], refusal_result(e)))
    body = {**e.to_detail(), "status": e.status_code}
    return classify_tool_errors(_err(req["id"], SERVER_ERROR, e.message, body))


def _tool_name(req: dict[str, Any], op: Operation | None) -> str:
    """The name a `tools/call` refusal is ledgered under: its op's, else the call's label
    (`_call_label`). Never the caller's text: a tool no op answers to is `tools/call`."""
    if op is not None:
        return op.name
    params = req.get("params")
    return _call_label(params if isinstance(params, dict) else {})


def _early_refused(
    req: dict[str, Any], op: Operation | None, auth: Any, error: LoomServerError
) -> dict[str, Any] | None:
    """A `tools/call` refused at its early rate charge, for its org's in-flight slots, or
    for an identity field UTF-8 cannot encode: a tool result at once, with no server-side
    wait (the entry holds a process slot, and sleeping refusals would fill the pool),
    ledgered with the token's identity and no body."""
    emit_token_refusal(_tool_name(req, op), auth, error_code=error.code)
    if "id" not in req:
        return None
    return classify_tool_errors(_ok(req["id"], refusal_result(error)))


async def _screened(req: dict[str, Any], auth: Any, toolset: str | None) -> dict[str, Any] | None:
    """AuthZ for a `tools/call`: identity must match the args; a namespace the JWT lacks →
    grants. The refusal, or None."""
    if auth is None or req.get("method") != "tools/call":
        return None
    # An assistant connection's refusals are its own, as its calls are.
    consumer = ASSISTANT_CONSUMER if assistant_connection(toolset) else ""
    screened = await _screen_tool_call(req, auth, consumer=consumer)
    return classify_tool_errors(screened) if screened is not None else None


async def _charged_call(
    req: dict[str, Any],
    auth: Any,
    routed: Callable[[], Awaitable[dict[str, Any] | None]],
) -> dict[str, Any] | None:
    """A `tools/call` takes its early rate charge and its org's slot before the routing
    and the screen read or write anything (a refusal row, a grant read, a branch lookup).
    Charged and holding its slot, a call whose identity field UTF-8 cannot encode is
    refused before either reads the field."""
    op, args = op_of(req)
    charge = gates.charge_call(op.name if op is not None else "", auth, args)
    if charge.refused:
        name = _tool_name(req, op)
        error = RateLimitedError(f"{name} rate limit exceeded", retry_after_s=charge.retry_after_s)
        return _early_refused(req, op, auth, error)
    with ExitStack() as slots:
        slots.enter_context(ratelimit.charged(charge))
        if ratelimit.caller_org(auth):
            try:
                slots.enter_context(gates.tenant_slot(auth, None))
            except RateLimitedError as e:
                return _early_refused(req, op, auth, e)
        unencodable = unencodable_identity(args)
        if unencodable is not None:
            return _early_refused(req, op, auth, unencodable)
        return await routed()


def attach(app: FastAPI) -> None:
    router = APIRouter()

    @router.post("/mcp", summary="MCP JSON-RPC endpoint (single request or batch)")
    async def mcp_endpoint(request: Request, response: Response) -> Any:
        from server.auth.jwt import TokenError

        # `Mcp-Session-Id` correlates the `initialize` handshake (carrying
        # `clientInfo.name`) with later `tools/call` POSTs. Assigned at initialize
        # when the client sent none (in _dispatch_one) and echoed on every answer this
        # endpoint returns, refusals included, so clients keep sending it — that
        # round-trip drives the provenance cache.
        session_id = request.headers.get("mcp-session-id")
        if session_id:
            response.headers["Mcp-Session-Id"] = session_id

        try:
            payload = await _parsed_body(request)
        except ValueError:
            return _err(_TRANSPORT_ERROR_ID, PARSE_ERROR, "Body is not valid JSON")

        # `MCP-Protocol-Version` (2025-06-18+): a version this transport does
        # not serve is a 400 with the recognised modern error naming the ones
        # it does. Absent, the spec has the server assume
        # 2025-03-26 — served here as every other version is.
        header_version = request.headers.get("mcp-protocol-version")
        if header_version is not None and not protocol_version_supported(header_version):
            response.status_code = 400
            return unsupported_version_error(_echo_request_id(payload), header_version)
        if isinstance(payload, list) and not 0 < len(payload) <= MAX_BATCH_ENTRIES:
            # Refused whole, before the bearer or any entry (JSON-RPC: an empty batch is invalid).
            return _err(
                _TRANSPORT_ERROR_ID,
                INVALID_REQUEST,
                f"A batch holds 1 to {MAX_BATCH_ENTRIES} requests; send larger work in parts",
            )

        # Verify the bearer once per request (single or batch). In open mode tolerate a
        # stale/malformed bearer — clients template Authorization from env vars that may
        # not resolve in demo setups — unless it is an answer token's
        # (`_served_without_token`). Every other mode answers an invalid or missing
        # bearer with HTTP 401 + WWW-Authenticate: the reference SDK reports 401 as
        # "needs authentication", while a 200 carrying an id:null error frame fails its
        # schema parse and surfaces as an opaque zod error.
        mode = _effective_auth_mode()
        try:
            auth = await _verify_bearer(request)
        except PermissionError as e:
            return _not_on_mcp(response, payload, e)
        except TokenError as e:
            if mode != "open" or not _served_without_token(request, e):
                return _token_refused(request, response, payload, e)
            # Open mode falls back to no-auth rather than 401 (so bridges
            # with mis-templated headers still work). Warn-log it — silent
            # fallback to the single-user sentinel is baffling to debug.
            log.warning(
                "mcp: bearer verification failed in open mode "
                "(falling back to no-auth, request will resolve "
                "as the single-user sentinel): %s",
                e,
            )
            auth = None
        gated = _first_method_requiring_auth(payload, mode) if auth is None else None
        if gated is not None:
            return _reject_unauthenticated(
                request,
                response,
                payload,
                message=f"missing bearer token ({gated} requires auth in mcp_auth_mode={mode!r})",
            )

        async def _dispatch_one(req: Any) -> dict[str, Any] | None:
            nonlocal session_id
            if not isinstance(req, dict):
                return await _dispatch_request(req)  # Invalid Request, per entry
            method = req.get("method", "")
            # Capture the client's self-reported name from the initialize
            # handshake and cache it against this session so later
            # tools/call POSTs (which don't repeat clientInfo) inherit it.
            if method == "initialize":
                # Session ids are server-assigned at initialize; without
                # issuing one here clients never send the header back and the
                # session→agent cache can never be read.
                client = _initialize_client_name(req)
                if not session_id:
                    session_id = new_session_id(client)
                response.headers["Mcp-Session-Id"] = session_id
                _remember_client_for_session(session_id, client)
            client_name = _resolve_client_name(req, session_id)
            # One read of the selectors, so routing, the screen and the call agree.
            listing = _listing_params(request)
            set_answer_run(answer_run_of(request, listing["toolset"], auth))
            set_claimed_run(claimed_run_of(request, listing["toolset"]))
            if method != "tools/call":
                return await _routed(req, client_name, listing)
            return await _charged_call(req, auth, partial(_routed, req, client_name, listing))

        async def _routed(
            req: dict[str, Any], client_name: str | None, listing: dict[str, Any]
        ) -> dict[str, Any] | None:
            req, early = route_loom_op(req, auth=auth, **listing)
            if early is not None:
                return early  # classified where its text is rendered (mcp_op._result)
            screened = await _screened(req, auth, listing["toolset"])
            if screened is not None:
                return screened
            return await _dispatch_request(
                req,
                auth,
                client_name,
                mcp_session_id=session_id or "",
                **listing,
            )

        _dispatch = partial(
            _gate_and_observe,
            headers=request.headers,
            dispatch=partial(_admitted_entry, run=_dispatch_one),
            auth=auth,
        )

        if isinstance(payload, list):
            invocation.mark_batch_request(auth)
            responses = await _dispatch_batch(payload, _dispatch)
            return responses if responses else _accepted(response)

        with request_tail.publication_group() as publication:
            resp = await _dispatch(payload)
            if resp is not None:
                publication.commit()
            return resp if resp is not None else _accepted(response)

    @router.delete("/mcp", summary="MCP session end: close the session's run")
    async def mcp_session_end(request: Request, response: Response) -> Any:
        """The Streamable HTTP transport lets a client end its session with
        `DELETE` + `Mcp-Session-Id`. The session's implicit run closes here
        (status completed, outcome none); the `mcp_session_run_sweep` worker
        closes the ones that go idle. A DELETE costs one indexed read of the run
        by (org, id), plus a close when it finds one, under the caller's
        ClickHouse quota key; it draws the rate limiter like a run.complete call,
        so a loop of them is answered 429 instead of reaching ClickHouse."""
        from server.auth.jwt import TokenError

        mode = _effective_auth_mode()
        try:
            auth = await _verify_bearer(request)
        except PermissionError as e:
            return _not_on_mcp(response, None, e)
        except TokenError as e:
            if mode != "open" or e.reason == "provisioning":
                return _token_refused(request, response, None, e)
            auth = None
        if mode != "open" and auth is None:
            return _reject_unauthenticated(request, response, None, message="missing bearer token")
        from server.auth.context import set_current_auth

        set_current_auth(auth)  # the run's close counts against the caller's quota
        org = caller_org(auth) or ""
        rl = gates.session_end_rate_limit(auth, org)
        if rl is not None and not rl.allowed:
            wait = gates.retry_after_s(rl)
            response.status_code = 429
            response.headers["Retry-After"] = str(wait)
            msg = f"MCP session end rate limit exceeded (retry in {wait}s)"
            return classified({"error": msg, "code": "RATE_LIMITED", "retry_after_s": wait}, 429)
        session_id = request.headers.get("mcp-session-id")
        closed = await _mcp_runs.close_session(session_id, org, _mcp_runs.subject_of(auth))
        if session_id:
            _MCP_AGENT_BY_SESSION.pop(session_id, None)
        return {"session_id": session_id or "", "run_closed": closed}

    app.include_router(router)
