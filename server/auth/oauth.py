"""OAuth 2.1 Authorization Server: sign-in for the CLI, the SDK and MCP clients.

`router` (mounted whenever auth is on) serves the device grant (device.py),
the token and revocation endpoints, the IdP callback and the dashboard's SSO
sign-in; `connect_router` adds MCP one-click connect when
`LOOM_OAUTH_ENABLED=true`. Loom issues its own JWTs; under
`LOOM_OAUTH_LOGIN_PROVIDER=oidc` the IdP authenticates the person (oidc.py),
and members of one of its groups (`LOOM_OIDC_PLATFORM_ADMIN_GROUP`) sign in as
platform_admin. On an org's host, an org with its own sign-in connection
(`org_connections`) signs in through its IdP instead, which calls back on that host and
confers no platform role. State lives in oauth_store.py. The flows, sessions and threat
model are in docs/architecture/security.md ("OIDC and OAuth").
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import html
import json
import logging
import re
import secrets
import time
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, NamedTuple
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response

from server.auth import (
    agents,
    claims,
    machines,
    org_connections,
    org_host,
    scim,
    scim_people,
    sso_links,
)
from server.auth.attempts import Attempts, Busy, address_key, admit, client_address, slot
from server.auth.jwt import AuthInfo, mint_token, new_jti
from server.auth.oauth_store import (
    PENDING_TTL,
    UPSTREAM_PURPOSE,
    ClickHouseStore,
    CodeReplayed,
    Device,
    FamilyEnd,
    Grant,
    OAuthStore,
    SessionEnded,
    SessionRetired,
    token_id,
)
from server.core import admission, pg, shielded, write_deadline
from server.core.errors import (
    BackendUnavailableError,
    GrantBusyError,
    OrgNotFoundError,
    OrgSuspendedError,
)
from server.core.secrets_at_rest import open_sealed, seal, unseal
from server.core.ttl_cache import RECENT_USE_S, TtlCache
from server.observability import audit
from server.settings import Settings, settings

if TYPE_CHECKING:
    from server.auth import oidc
    from server.auth.login import Identity

log = logging.getLogger(__name__)

router = APIRouter()
connect_router = APIRouter()


class OAuthError(Exception):
    """An OAuth error answer: `{"error": …, "error_description": …}` at the top
    of the body (RFC 6749 §5.2, RFC 8628 §3.5), which OAuth clients read to
    tell "keep polling" from "stop"."""

    def __init__(
        self,
        error: str,
        status_code: int = 400,
        *,
        description: str = "",
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(error)
        self.error = error
        self.status_code = status_code
        self.description = description
        self.headers = headers or {}


# On every token and device sign-in answer of a build that keeps sessions: a
# client that has seen it, told invalid_grant without it, heard a previous
# build mid-upgrade, which knows none, and keeps its session to ask again.
SESSIONS_HEADER = "Loom-Sessions"


def oauth_error_response(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, OAuthError)
    body = {"error": exc.error}
    if exc.description:
        body["error_description"] = exc.description
    headers = {"Cache-Control": "no-store", SESSIONS_HEADER: "1", **exc.headers}
    return JSONResponse(body, status_code=exc.status_code, headers=headers)


_CODE_TTL = 60  # auth code: short-lived, single-use
# 30d refresh token; each refresh issues a new one.
_REFRESH_TTL = 30 * 86400  # not a setting: a refresh reads the issue time back as exp minus this
store: OAuthStore = ClickHouseStore()


# --------------------------------------------------------------------------
# Pure helpers (unit-tested)
# --------------------------------------------------------------------------
def _b64url(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode("ascii")


def verify_pkce_s256(verifier: str, challenge: str) -> bool:
    """S256: challenge == base64url(sha256(verifier)), no padding."""
    if not verifier or not challenge:
        return False
    expected = _b64url(hashlib.sha256(verifier.encode("ascii")).digest())
    return secrets.compare_digest(expected, challenge)


def own_issuer(request: Request) -> str:
    """LOOM_OAUTH_ISSUER, else the address every other client-facing URL uses
    (LOOM_PUBLIC_BASE_URL, then the proxy's forwarded scheme and host)."""
    from server.auth.public_url import public_base_url

    return settings.oauth_issuer.rstrip("/") or public_base_url(request)


def issuer(request: Request) -> str:
    """The issuer of this request's host, and the base of its MCP resource and
    protected-resource metadata: an org host's own origin, so the resource a client is
    told is the URL it called (RFC 9728 3.3); elsewhere `own_issuer`. An org host signs in
    itself, through the deployment's IdP by the hand-off (`start_oidc_login`)."""
    org = org_host.current()
    return org_host.origin(org) if org else own_issuer(request)


async def host_connection() -> org_connections.Connection | None:
    """The org's own sign-in connection a sign-in on this host goes through: on an org
    host whose org has one serving; None elsewhere."""
    org = org_host.current()
    return await org_connections.serving(org) if org else None


async def sso_offered() -> bool:
    """Whether this host's sign-in pages send people to an identity provider: the org's
    own connection on its host, else the deployment's `oauth_login_provider`."""
    return settings.oauth_login_provider == "oidc" or await host_connection() is not None


async def form_body(request: Request) -> dict[str, str]:
    """Parse an application/x-www-form-urlencoded body (the OAuth wire format)
    without pulling in python-multipart — last value wins per key. A body
    that is not UTF-8 is the client's error (400 invalid_request), not a 500."""
    try:
        raw = (await request.body()).decode("utf-8")
    except UnicodeDecodeError as e:
        raise OAuthError("invalid_request", description="body is not UTF-8") from e
    return {k: v[-1] for k, v in parse_qs(raw, keep_blank_values=True).items()}


def authorization_server_metadata(issuer: str) -> dict[str, Any]:
    """Authorization-server metadata — what the client needs to drive the flow.
    The authorize and registration endpoints exist only with MCP connect on."""
    from server.auth.device import DEVICE_GRANT

    meta: dict[str, Any] = {
        "issuer": issuer,
        "token_endpoint": f"{issuer}/oauth/token",
        "device_authorization_endpoint": f"{issuer}/oauth/device_authorization",
        "revocation_endpoint": f"{issuer}/oauth/revoke",
        "grant_types_supported": [
            DEVICE_GRANT,
            "refresh_token",
            "client_credentials",
            machines.TOKEN_EXCHANGE,
        ],
        "response_types_supported": [],  # required by RFC 8414; "code" with MCP connect
        "token_endpoint_auth_methods_supported": ["none", "private_key_jwt"],
        "token_endpoint_auth_signing_alg_values_supported": sorted(machines.KEY_ALGORITHMS),
        "revocation_endpoint_auth_methods_supported": ["none"],
        "scopes_supported": ["loom"],
    }
    if settings.oauth_enabled:
        meta |= {
            "authorization_endpoint": f"{issuer}/oauth/authorize",
            "registration_endpoint": f"{issuer}/oauth/register",
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", *meta["grant_types_supported"]],
            "code_challenge_methods_supported": ["S256"],
        }
    return meta


# The sign-in pages run no script and may not be framed: a page that cannot be
# put under another site's overlay cannot be clickjacked into approving. Pinned
# here too, so the sign-in pages keep frame denial and their referrer policy
# whatever the middleware sends.
_PAGE_HEADERS = {
    "Content-Security-Policy": (
        "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'"
    ),
    "X-Frame-Options": "DENY",
    # same-origin, not no-referrer: under no-referrer a form POST carries `Origin: null`,
    # which web_refusal refuses. No other site receives this URL.
    "Referrer-Policy": "same-origin",
    "Cache-Control": "no-store",
}


def html_page(
    title: str, body: str, status_code: int = 200, headers: dict[str, str] | None = None
) -> HTMLResponse:
    """One of the server-rendered sign-in pages. `body` is trusted HTML: every
    value in it must already be escaped."""
    return HTMLResponse(
        f"""<!doctype html><html><head><meta charset="utf-8"><title>{html.escape(title)}</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>body{{font-family:system-ui;max-width:26rem;margin:4rem auto;padding:0 1rem}}
input{{display:block;width:100%;padding:.6rem;margin:.4rem 0;box-sizing:border-box}}
button{{padding:.6rem 1rem;width:100%;margin:.3rem 0;background:#111;color:#fff;border:0;
border-radius:6px}} button.secondary{{background:#eee;color:#111}}
code{{font-size:1.4rem;letter-spacing:.15rem}} .error{{color:#b00020}}
</style></head><body>{body}</body></html>""",
        status_code=status_code,
        headers={**_PAGE_HEADERS, **(headers or {})},
    )


def protected_resource_metadata(issuer: str, resource: str) -> dict[str, Any]:
    """Protected-resource metadata — points the MCP client at this server."""
    return {
        "resource": resource,
        "authorization_servers": [issuer],
        "bearer_methods_supported": ["header"],
    }


# --------------------------------------------------------------------------
# Discovery
# --------------------------------------------------------------------------
@router.get("/.well-known/oauth-authorization-server")
async def as_metadata(request: Request) -> JSONResponse:
    return JSONResponse(authorization_server_metadata(issuer(request)))


@connect_router.get("/.well-known/oauth-protected-resource")
async def prm_metadata(request: Request) -> JSONResponse:
    resource = f"{issuer(request)}/mcp"
    return JSONResponse(protected_resource_metadata(issuer(request), resource))


_MAX_REDIRECT_URIS = 10
_MAX_URI_CHARS = 2048
# Schemes a browser would execute or read locally instead of handing a code
# to a client.
_BAD_SCHEMES = frozenset({"javascript", "data", "file", "vbscript", "blob", "about"})
_LOOPBACK = frozenset({"localhost", "127.0.0.1", "::1"})


def _destination(redirect_uri: str) -> str:
    """Where an authorization goes, as a consent page names it: the host, or
    the app scheme of a native client."""
    return urlsplit(redirect_uri).netloc or redirect_uri.split(":", 1)[0]


def back_to_client(redirect_uri: str, params: dict[str, str], state: str) -> RedirectResponse:
    """Send the browser back to the MCP client with `params` (and its state)."""
    if state:
        params = {**params, "state": state}
    sep = "&" if "?" in redirect_uri else "?"
    return RedirectResponse(url=f"{redirect_uri}{sep}{urlencode(params)}", status_code=302)


def valid_redirect_uri(uri: str) -> bool:
    """OAuth 2.1 redirect URIs: absolute, no fragment; https, http only to a
    loopback host (native apps, RFC 8252 §7.3), or a private-use app scheme
    (`cursor://…`, RFC 8252 §7.1). The code goes to this URI, so a scheme the
    browser would run (`javascript:`) or a plain-http remote host is refused."""
    if not uri or len(uri) > _MAX_URI_CHARS or any(c.isspace() for c in uri):
        return False
    parts = urlsplit(uri)
    scheme = parts.scheme.lower()
    if not scheme or parts.fragment or "#" in uri or scheme in _BAD_SCHEMES:
        return False
    if scheme == "https":
        return bool(parts.hostname)
    if scheme == "http":
        return (parts.hostname or "") in _LOOPBACK
    return True


# --------------------------------------------------------------------------
# Dynamic client registration — public clients, no secret
# --------------------------------------------------------------------------
@connect_router.post("/oauth/register")
async def register(request: Request) -> JSONResponse:
    try:
        body = await admission.json_body(request)
    except ValueError as e:  # JSONDecodeError and UnicodeDecodeError both are
        raise OAuthError(
            "invalid_client_metadata", description="the registration body must be a JSON object"
        ) from e
    redirect_uris = body.get("redirect_uris") if isinstance(body, dict) else None
    if (
        not isinstance(redirect_uris, list)
        or not 0 < len(redirect_uris) <= _MAX_REDIRECT_URIS
        or not all(isinstance(u, str) and valid_redirect_uri(u) for u in redirect_uris)
    ):
        raise OAuthError(
            "invalid_redirect_uri",
            description="redirect_uris: 1-10 absolute URIs without a fragment; "
            "https, http to a loopback host, or an app scheme",
        )
    client_id = "loom-" + secrets.token_urlsafe(16)
    uris = list(redirect_uris)
    name = "".join(c for c in str(body.get("client_name") or "MCP client") if c.isprintable())
    await store.save_client(client_id, uris, name[:120] or "MCP client")
    return JSONResponse(
        {
            "client_id": client_id,
            "redirect_uris": uris,
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
        },
        status_code=201,
    )


# --------------------------------------------------------------------------
# Authorization endpoint
# --------------------------------------------------------------------------
async def _validate_authorize_params(
    client_id: str, redirect_uri: str, code_challenge: str, code_challenge_method: str
) -> dict[str, Any]:
    client: dict[str, Any] | None = await store.get_client(client_id)
    if client is None:
        raise OAuthError("invalid_client")
    if redirect_uri not in client["redirect_uris"]:
        raise OAuthError("invalid_redirect_uri")
    if code_challenge_method != "S256" or not code_challenge:
        # PKCE S256 is mandatory — no plaintext / no missing challenge.
        raise OAuthError("invalid_request", description="S256 PKCE required")
    return client


@connect_router.get("/oauth/authorize", response_class=HTMLResponse)
async def authorize_form(
    request: Request,
    client_id: str = "",
    redirect_uri: str = "",
    response_type: str = "code",
    code_challenge: str = "",
    code_challenge_method: str = "",
    state: str = "",
    scope: str = "",
    resource: str = "",
) -> Response:
    if response_type != "code":
        raise OAuthError("unsupported_response_type")
    client = await _validate_authorize_params(
        client_id, redirect_uri, code_challenge, code_challenge_method
    )
    # Delegate the human sign-in to an external IdP when configured; loom still
    # mints the token after the callback maps the verified email to an account.
    connection = await host_connection()
    if connection is not None or settings.oauth_login_provider == "oidc":
        return await start_oidc_login(
            "mcp",
            client_address(request),
            connection=connection,
            client_id=client_id,
            redirect_uri=redirect_uri,
            code_challenge=code_challenge,
            mcp_state=state,
        )
    client_name = html.escape(client["client_name"])
    # Dynamic registration lets anyone name a client anything, so the page
    # also says where the authorization goes — the part a phisher cannot fake.
    destination = html.escape(_destination(redirect_uri))
    # Carry the OAuth params through the consent POST as hidden fields.
    hidden = "".join(
        f'<input type="hidden" name="{html.escape(k)}" value="{html.escape(v)}">'
        for k, v in {
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code_challenge": code_challenge,
            "code_challenge_method": code_challenge_method,
            "state": state,
            "scope": scope,
            "resource": resource,
        }.items()
    )
    return html_page(
        "Connect Loom",
        f"""<h2>Connect <b>{client_name}</b> to Loom</h2>
<p>Sign in to authorize this client to access your memories.
After you sign in, Loom sends the authorization to <b>{destination}</b>.</p>
<form method="post" action="/oauth/authorize">{hidden}{org_field()}
<input name="identifier" placeholder="email or namespace"
       autocomplete="username" required>
<input name="password" type="password" placeholder="password"
       autocomplete="current-password" required>
<button type="submit">Authorize</button>
</form>""",
    )


def org_field() -> str:
    """The org a password sign-in on the deployment's own host names; an org host names
    its own."""
    if org_host.current():
        return ""
    return (
        '\n<input name="org" placeholder="org (empty: the default org)" '
        'autocomplete="organization">'
    )


@connect_router.post("/oauth/authorize")
async def authorize_submit(request: Request) -> Response:
    f = await form_body(request)
    client_id = f.get("client_id", "")
    redirect_uri = f.get("redirect_uri", "")
    code_challenge = f.get("code_challenge", "")
    code_challenge_method = f.get("code_challenge_method", "S256")
    state = f.get("state", "")
    await _validate_authorize_params(client_id, redirect_uri, code_challenge, code_challenge_method)
    from server.auth.login import (
        LoginThrottled,
        password_org,
        resolve_user_credentials,
        sso_only_refusal,
    )

    org = password_org(f.get("org", ""))
    if refusal := await sso_only_refusal(org):
        # The GET sends people to the IdP; a password posted here would skip it.
        raise OAuthError("password_sign_in_disabled", 404, description=refusal)

    # The code's issue time is taken before the revocations are read at its
    # exchange, so a revocation landing after that read postdates it. Its 60 s
    # lifetime counts from here, so the password check comes out of it.
    issued_at = int(time.time())
    try:
        resolved = await resolve_user_credentials(
            f.get("identifier", ""), f.get("password", ""), address=client_address(request), org=org
        )
    except LoginThrottled as e:
        raise OAuthError("temporarily_unavailable", 429, headers={"Retry-After": "900"}) from e
    if resolved is None:
        # Bounce back to the form with an error (don't leak which field).
        raise OAuthError("access_denied", 401)
    return await _redirect_with_code(
        {"client_id": client_id, "redirect_uri": redirect_uri, "code_challenge": code_challenge},
        resolved,
        upstream_refresh="",
        state=state,
        since=issued_at,
    )


async def _redirect_with_code(
    client: dict[str, str],
    identity: Identity,
    *,
    upstream_refresh: str,
    state: str,
    since: int,
    verified_email: str = "",
    via: org_connections.Via = org_connections.DEPLOYMENT_IDP,
) -> RedirectResponse:
    """Mint the MCP client's single-use code for a signed-in user and send the
    browser back to the client with it. `since` is when the identity was
    resolved: a subject revoked after it gets no tokens for the code. `via`: the IdP the
    sign-in came through."""
    subject, org, namespaces, roles = identity
    if await scim.refuses_subject(subject, org=org, verified_email=verified_email):
        raise _invalid_grant("this person cannot sign in under the cell's provisioning policy")
    code = secrets.token_urlsafe(32)
    await store.save_code(
        code,
        {
            "client_id": client["client_id"],
            "redirect_uri": client["redirect_uri"],
            "code_challenge": client["code_challenge"],
            "subject": subject,
            "org": org,
            "namespaces": namespaces,
            "roles": roles,
            "exp": int(time.time()) + _CODE_TTL,
            "since": since,
            "family": new_jti(),
            "upstream_refresh": upstream_refresh,
            "verified_email": scim.normalized(verified_email),
            "connection_id": via.connection_id,
            "connection_issuer": via.issuer,
        },
    )
    return back_to_client(client["redirect_uri"], {"code": code}, state)


# --------------------------------------------------------------------------
# OIDC-brokered login: delegate the human sign-in to an external IdP, then map
# the verified email to a loom account. Three things start one: MCP connect
# (`mcp`), the device approval page (`device`) and the dashboard (`dashboard`);
# the callback finishes each its own way.
# --------------------------------------------------------------------------
def _oidc_callback_url(org: str = "") -> str:
    # From trusted config only (validate_config requires oauth_issuer under
    # oidc), never the request Host header — this URL is registered at the IdP
    # and a spoofed Host must not be able to redirect the code elsewhere. An org's own
    # connection calls back on the org's host, which its admin registers at their IdP.
    if org:
        return f"{org_host.origin(org)}/oauth/callback"
    return f"{settings.oauth_issuer.rstrip('/')}/oauth/callback"


# The browser that starts an IdP sign-in carries a cookie named after its
# `state`, and the callback requires it: a sign-in started in one browser
# cannot be finished in another, so nobody can sign a victim into their own
# account by sending them a callback link. One cookie per sign-in, so two
# tabs signing in at once don't undo each other.
def _state_cookie(state: str) -> str:
    """The cookie carrying one IdP sign-in in flight."""
    return f"loom_oidc_{token_id(state)[:16]}"


_PENDING_PURPOSE = "oidc sign-in in flight"
COOKIE_MAX = 3800  # not a setting: browsers drop a cookie past 4 KB
_starts_by_address = Attempts("oidc.start", 300, 900)
# Callbacks that failed (cancelled, or a code the IdP would not exchange): a
# flood of them costs audit rows and calls to the IdP.
_failed_callbacks_by_address = Attempts("oidc.failed_callback", 30, 900)


def seal_pending(record: dict[str, Any]) -> str:
    return seal(_PENDING_PURPOSE, json.dumps(record))


def _pending_from(request: Request, state: str) -> dict[str, Any] | None:
    """The sign-in this browser started under `state`: sealed in its cookie,
    so a callback URL without the starting browser finishes nothing."""
    raw = open_sealed(_PENDING_PURPOSE, request.cookies.get(_state_cookie(state), ""))
    record: dict[str, Any] | None = json.loads(raw) if raw else None
    if record is None or record.get("state") != state or record["exp"] < int(time.time()):
        return None
    return record


async def start_oidc_login(
    kind: str,
    address: str,
    *,
    connection: org_connections.Connection | None = None,
    prompt: str = "",
    **data: str,
) -> Response:
    """Send the browser to the IdP, the org's own `connection`'s or the deployment's;
    `data` comes back to the callback. The round trip rides the browser's own cookie,
    sealed, so starting a sign-in writes nothing on the server: only a callback the IdP
    sent back does. It names the connection at its version, so the callback exchanges
    its code only at the IdP the sign-in started at. On an org host with no connection the
    round trip runs on the cell host and its answer is handed back
    (`platform_signin.start_hand_off`).
    `prompt`: the IdP's `prompt` parameter, if any."""
    from server.auth import oidc

    if not await _starts_by_address.allow(address_key(address)):
        log_refused("start", address)
        return html_page(
            "Sign in to Loom",
            "<h2>Too many sign-ins from here</h2><p>Try again in 15 minutes.</p>",
            429,
            headers={"Retry-After": "900"},
        )
    if org_host.current() and connection is None:
        from server.auth import platform_signin

        return platform_signin.start_hand_off(org_host.current(), kind, data)
    oidc_state = secrets.token_urlsafe(32)
    nonce = secrets.token_urlsafe(32)
    verifier = secrets.token_urlsafe(48)
    via = (
        org_connections.Via.from_connection(connection)
        if connection
        else org_connections.DEPLOYMENT_IDP
    )
    record = {
        **data,
        **via.pending_fields(),
        "kind": kind,
        "nonce": nonce,
        "code_verifier": verifier,
        "state": oidc_state,
        "exp": int(time.time()) + PENDING_TTL,
        **({"prompt": prompt} if prompt else {}),
    }
    cookie = seal_pending(record)
    if len(cookie) > COOKIE_MAX:
        raise OAuthError("invalid_request", description="sign-in parameters too long")
    callback = _oidc_callback_url(connection.org if connection else "")
    url = await oidc.build_authorize_url(
        redirect_uri=callback,
        state=oidc_state,
        nonce=nonce,
        code_challenge=_b64url(hashlib.sha256(verifier.encode("ascii")).digest()),
        offline=refreshes(kind, data),
        provider=connection.provider() if connection else oidc.env(),
        prompt=prompt,
    )
    response = RedirectResponse(url=url, status_code=302)
    response.set_cookie(
        _state_cookie(oidc_state),
        cookie,
        max_age=PENDING_TTL,
        path="/oauth/callback",
        secure=callback.startswith("https://"),
        httponly=True,
        samesite="lax",  # sent on the IdP's top-level redirect back
    )
    return response


def refreshes(kind: str, data: dict[str, str]) -> bool:
    """Whether a sign-in of `kind` keeps an IdP refresh token: a dashboard's and an owner
    claim's never refresh; a hand-off's round trip asks as its org host's sign-in does."""
    if kind == "org_host":
        return data.get("offline") == "1"
    return kind not in ("dashboard", "org_claim")


_refused_logged_at: dict[str, float] = {}


def log_refused(what: str, address: str) -> None:
    _warn_once_a_minute(what, "oauth: too many sign-in %ss from %s; refused", what, address)


def _warn_once_a_minute(kind: str, message: str, *args: object) -> None:
    """At most once a minute per kind, so a flood shows up without filling
    the log."""
    if time.monotonic() - _refused_logged_at.get(kind, -60.0) > 60:
        _refused_logged_at[kind] = time.monotonic()
        log.warning(message, *args)


# The dashboard tab's own mark for one sign-in (`?n=`), sealed with the sign-in and handed
# back with the token (`/me?n=<mark>#token=<jwt>`): the tab stores a token without asking
# only when it carries the mark it wrote, or names the account already held.
_TAB_NONCE = re.compile(r"[A-Za-z0-9_-]{16,64}")


def _tab_nonce(value: object) -> str:
    """`value` when it is a well-formed tab mark, else empty."""
    return value if isinstance(value, str) and _TAB_NONCE.fullmatch(value) else ""


@router.get("/oauth/sso")
async def dashboard_sso(request: Request) -> Response:
    """The dashboard's "Sign in with SSO" button: the org's own connection on its host,
    else the deployment's IdP. Under `oidc_jit_org_mode=personal`, `org` on a cell host
    names the org to sign in to: one with no host of its own, where the shared host's
    routing sends a sign-in (`platform_signin`)."""
    from server.auth import identity_index

    connection = await host_connection()
    if connection is None and settings.oauth_login_provider != "oidc":
        raise OAuthError("sso_not_configured", 404)
    tab_nonce = _tab_nonce(request.query_params.get("n", ""))
    data = {"tab_nonce": tab_nonce} if tab_nonce else {}
    named = request.query_params.get("org", "")
    if named and not org_host.current() and identity_index.personal():
        waiting = await _org_not_active_here(named, request)
        if waiting is not None:
            return waiting
        data["org"] = named
    return await start_oidc_login(
        "dashboard", client_address(request), connection=connection, **data
    )


# Reloads of the page that waits for a new org's registry row on a cell host.
_SET_UP_RELOADS = 15  # not a setting: 30 s, well past one sync and one cell-state read


async def _org_not_active_here(org: str, request: Request) -> Response | None:
    """None when this cell holds `org` active. With no registry row the page reloads, at
    most `_SET_UP_RELOADS` times, counted in its `w`: a personal org can be placed on this
    cell a moment before the replica has it. A cell's registry holds only its own orgs, so
    an org of another cell, a moved org or a typo then answers 404, as any other state
    does at once."""
    from server.core import org_registry

    state = (await org_registry.lookup(org)).state
    if state == "active":
        return None
    w = request.query_params.get("w", "")[:2]
    reloads = int(w) if w.isdecimal() else 0
    if state is None and reloads < _SET_UP_RELOADS:
        again = urlencode({**request.query_params, "w": str(reloads + 1)})
        return html_page(
            "Sign in to Loom",
            "<h2>Your org is being set up</h2><p>This page reloads in a moment.</p>",
            503,
            headers={"Retry-After": "2", "Refresh": f"2; url=/oauth/sso?{again}"},
        )
    raise OAuthError("invalid_request", 404, description="no such org here")


async def signin_denied(email: str, reason: str) -> None:
    await audit.emit(
        "auth.signin_denied",
        org="-",
        namespace="-",
        actor=email or "-",
        subject={"provider": "oidc", "reason": reason},
    )


def denied_page(reason: str) -> Response:
    return html_page(
        "Sign-in denied",
        f"<h2>Sign-in denied</h2><p>{html.escape(reason)}.</p>",
        403,
    )


def expired_sign_in() -> Response:
    return html_page(
        "Sign in to Loom",
        "<h2>This sign-in has expired</h2><p>Start it again from where you began.</p>",
        400,
    )


def sign_in_unavailable(restart: str) -> Response:
    """Loom could not finish a sign-in it may not resume: the IdP's code is
    spent, so `restart` (where it began) starts a fresh one."""
    return html_page(
        "Sign in to Loom",
        "<h2>Sign-in is unavailable right now</h2>"
        f'<p><a href="{html.escape(restart)}">Start again</a> in a minute.</p>',
        503,
    )


def restart_url(pending: dict[str, Any]) -> str:
    """Where the sign-in `pending` carries began, to begin it once more."""
    if pending["kind"] == "dashboard":
        # The dashboard's gate, which starts the sign-in again with a fresh tab nonce: the
        # click on this page is a same-origin load, the only kind it starts SSO for.
        return "/me?sign_in=sso"
    if pending["kind"] == "device":
        return "/oauth/device?" + urlencode({"user_code": pending["user_code"]})
    if pending["kind"] == "org_claim":
        return "/org/claim"  # the claim is posted again, never put in a link
    if pending["kind"] == "org_host":  # the org host's cookie still holds its binder
        keys = ("org", "b", "offline")
        return "/oauth/platform?" + urlencode({k: pending[k] for k in keys})
    return "/oauth/authorize?" + urlencode(
        {
            "response_type": "code",
            "client_id": pending["client_id"],
            "redirect_uri": pending["redirect_uri"],
            "code_challenge": pending["code_challenge"],
            "code_challenge_method": "S256",
            "state": pending["mcp_state"],
        }
    )


@router.get("/oauth/callback")
async def oidc_callback(request: Request) -> Response:
    try:
        response: Response = await _finish_oidc_login(request)
    except OAuthError as e:  # answered here, so its cookie goes too
        response = oauth_error_response(request, e)
    state = request.query_params.get("state", "")
    # Refused before the IdP exchange (it is away, or this address is over its
    # limit): the IdP code is unspent and a retry needs the round trip still.
    retryable = response.status_code in (429, 502)
    if state and not retryable:
        response.delete_cookie(_state_cookie(state), path="/oauth/callback")
    return response


class _StartAgain(Exception):
    """The IdP refused the code: a stale one, so the person starts again."""


class _Spent(Exception):
    """The IdP's code was exchanged but the sign-in could not finish."""


# States whose code is being exchanged in this process: an IdP code is spent
# once, so a second callback of the same sign-in waits for nothing.
_exchanging: set[str] = set()


async def _with_userinfo_at_sign_in(
    claims: dict[str, Any], access_token: str, provider: oidc.Provider
) -> dict[str, Any]:
    """`claims` completed from UserInfo for a sign-in. An ID token with its own
    `email_verified` reads UserInfo only for the group, so UserInfo being away costs only
    the group: the person signs in on the ID token's own claims, without the
    admin role. Away while `email_verified` is missing raises, and the sign-in
    starts again."""
    from server.auth import oidc

    try:
        return await oidc.with_userinfo(claims, access_token, provider=provider)
    except oidc.PROVIDER_AWAY as e:
        if "email_verified" not in claims:
            raise
        log.warning("oidc callback: UserInfo is away (%s); signing in without the group", e)
        return claims


async def _exchange_at_idp(
    request: Request, code: str, pending: dict[str, Any], address: str, provider: oidc.Provider
) -> tuple[dict[str, Any], dict[str, Any]]:
    """The IdP's tokens and verified id_token claims for `code`, completed from
    its UserInfo endpoint (`_with_userinfo_at_sign_in`). A code it refuses raises
    _StartAgain and counts against `address`; a fault on its side (its outage,
    a rejected client secret) answers 502 and counts not. Its discovery or keys
    away once the code is spent, or its UserInfo away for an ID token without
    `email_verified`, raise _Spent: a reload cannot finish."""
    from server.auth import oidc

    try:
        if not await oidc.check_callback_issuer(
            request.query_params.get("iss", ""), provider=provider
        ):
            raise OAuthError("invalid_issuer")
        tokens = await oidc.exchange_code(
            code=code,
            redirect_uri=_oidc_callback_url(org_connections.Via.from_pending(pending).org),
            code_verifier=pending["code_verifier"],
            provider=provider,
        )
    except OAuthError:
        await _failed_callbacks_by_address.record(address)
        raise
    except httpx.HTTPStatusError as e:
        # Its response body stays in the log, not the browser.
        log.warning("oidc callback: the identity provider answered %s", e.response.status_code)
        if e.response.status_code == 400 and oidc.error_code(e.response) == "invalid_grant":
            await _failed_callbacks_by_address.record(address)
            raise _StartAgain from e  # a stale or made-up code
        raise OAuthError("temporarily_unavailable", 502) from e
    except httpx.TransportError as e:  # the IdP is away
        log.warning("oidc callback: identity provider exchange failed: %s", type(e).__name__)
        raise OAuthError("temporarily_unavailable", 502) from e
    except Exception as e:  # any other exchange failure refuses the login (re-raised)
        await _failed_callbacks_by_address.record(address)
        log.warning("oidc callback: identity provider exchange refused: %s", type(e).__name__)
        raise OAuthError("oidc_error") from e
    try:
        id_claims = await oidc.verify_id_token(
            tokens.get("id_token", ""), nonce=pending["nonce"], provider=provider
        )
        id_claims = await _with_userinfo_at_sign_in(
            id_claims, str(tokens["access_token"]), provider
        )
    except oidc.PROVIDER_AWAY as e:
        log.warning(
            "oidc callback: the identity provider's discovery, keys or UserInfo are away: %s", e
        )
        await oidc.revoke(str(tokens.get("refresh_token") or ""), provider=provider)
        raise _Spent from e
    except Exception as e:  # any other ID token or UserInfo failure refuses the login (re-raised)
        await _failed_callbacks_by_address.record(address)
        log.warning("oidc callback: the ID token or its UserInfo was refused: %s", type(e).__name__)
        raise OAuthError("oidc_error") from e
    return tokens, id_claims


async def _finish_oidc_login(request: Request) -> Response:
    from server.auth import oidc, platform_signin

    state = request.query_params.get("state", "")
    if not state:
        return expired_sign_in()
    pending = _pending_from(request, state)
    if pending is None:
        return expired_sign_in()
    kind = pending["kind"]
    address = address_key(client_address(request))
    if await _failed_callbacks_by_address.blocked(address):
        log_refused("callback", address)
        return html_page(
            "Sign in to Loom",
            "<h2>Too many failed sign-ins from here</h2><p>Try again in 15 minutes.</p>",
            429,
            headers={"Retry-After": "900"},
        )
    error = request.query_params.get("error", "")
    if (
        kind == "org_host"
        and pending.get("prompt") == "none"
        and error in platform_signin.NEEDS_THE_PERSON
    ):
        # The IdP needs the person after all: the same round trip again, shown to them.
        return await start_oidc_login(
            "org_host",
            client_address(request),
            org=pending["org"],
            b=pending["b"],
            offline=pending["offline"],
        )
    if error:
        # Cancelled at the IdP, or refused there. A device grant stays pending:
        # who cancelled is unknown, so it is no reason to end anyone's sign-in.
        await _failed_callbacks_by_address.record(address)
        await signin_denied("", "cancelled at the identity provider")
        return denied_page("The identity provider did not sign you in; try again")
    code = request.query_params.get("code", "")
    if not code:
        raise OAuthError("invalid_request")
    if state in _exchanging:  # the same callback twice at once: an IdP code is spent once
        return expired_sign_in()
    connection = None
    if org_connections.Via.from_pending(pending).connection_id:
        # Changed, disabled or gone since the start: its code is exchanged nowhere.
        connection = await _pending_connection(pending)
        if connection is None:
            return expired_sign_in()
    provider = connection.provider() if connection else oidc.env()
    _exchanging.add(state)
    try:
        tokens, id_claims = await _exchange_at_idp(request, code, pending, address, provider)
    except _StartAgain:
        return expired_sign_in()
    except _Spent:
        return sign_in_unavailable(restart_url(pending))
    finally:
        _exchanging.discard(state)
    _note_vouched(pending, connection, id_claims)
    upstream = str(tokens.get("refresh_token") or "")
    # The IdP vouched for this person: only now is the round trip marked used,
    # so a callback nobody signed in for writes nothing.
    try:
        first = await store.use_once(f"callback:{state}", pending["exp"])
    except claims.Busy:  # Keeper cannot answer right now
        await oidc.revoke(upstream, provider=provider)
        return sign_in_unavailable(restart_url(pending))
    if not first:
        await oidc.revoke(upstream, provider=provider)
        return expired_sign_in()
    email = oidc.verified_email(id_claims)
    if kind == "org_claim":
        from server.auth import org_claims

        return await org_claims.finish_oidc(pending, email, upstream)
    if kind == "org_host":
        return await platform_signin.hand_to_org_host(pending, email, id_claims, upstream)
    if email and platform_signin.routes(pending):
        return await platform_signin.route_platform_sign_in(
            address, pending, email, id_claims, upstream
        )
    return await finish_sign_in(pending, email, id_claims, upstream, connection)


async def finish_sign_in(
    pending: dict[str, Any],
    email: str,
    verified_claims: dict[str, Any],
    upstream: str,
    connection: org_connections.Connection | None = None,
) -> Response:
    """Sign the verified `email` in to its account, or answer why not."""
    from server.auth import oidc

    resolved = await _account_for(email, pending, upstream, connection) if email else None
    if isinstance(resolved, Response):
        return resolved
    if resolved is None or isinstance(resolved, _Denied):
        provider = connection.provider() if connection else oidc.env()
        return await no_account(pending, resolved, email, verified_claims, upstream, provider)
    return await _signed_in_as(pending, resolved, upstream, email, verified_claims=verified_claims)


def _platform_org(pending: dict[str, Any]) -> str:
    """The org a sign-in through the deployment's IdP signs in to, whose accounts alone it
    reads: an org host's own, under either mode (`platform_signin.finish_hand_off`), or the
    org the shared host's routing named under `oidc_jit_org_mode=personal`; '' through an
    org's own connection and for a sign-in that names none."""
    if org_connections.Via.from_pending(pending).connection_id:
        return ""
    return str(pending.get("org", ""))


def _note_vouched(
    pending: dict[str, Any],
    connection: org_connections.Connection | None,
    id_claims: dict[str, Any],
) -> None:
    """Set the roles and the hosted domain (`hd`, which a domain join reads) from the
    verified claims (the ID token's, completed from UserInfo), whatever the sealed round
    trip carried: an account link or a chooser finishes from the stored sign-in, without
    the token. An org's own IdP confers no platform role: its sign-in carries the
    connection's roles."""
    from server.auth import oidc

    if connection is None:
        matched = oidc.in_platform_admin_group(id_claims)
        pending["matched_admin_group"] = settings.oidc_platform_admin_group if matched else ""
        hd = id_claims.get("hd")
        pending["hd"] = hd if isinstance(hd, str) else ""
    else:
        pending["matched_admin_group"] = ""
        pending["connection_roles"] = connection.roles(id_claims)


class _Denied(NamedTuple):
    """A verified email that signs in to no account, and why."""

    reason: str


async def no_account(
    pending: dict[str, Any],
    resolved: _Denied | None,
    email: str,
    id_claims: dict[str, Any],
    upstream: str,
    provider: oidc.Provider,
) -> Response:
    """The page for a verified sign-in that reaches no account; its IdP token is revoked
    and a device sign-in it was for is denied."""
    from server.auth import device, oidc

    if isinstance(resolved, _Denied):
        reason = resolved.reason
    else:
        reason = "no loom account for this email" if email else "verified email required"
    await signin_denied(str(id_claims.get("email") or ""), reason)
    await oidc.revoke(upstream, provider=provider)
    if pending["kind"] == "device":
        await device.deny(pending.get("user_code", ""))
    return denied_page(f"{reason}; ask your Loom operator for access")


async def _pending_connection(pending: dict[str, Any]) -> org_connections.Connection | None:
    """The org connection a sign-in in flight started at, while it serves at the version
    it had then; None once it changed, was disabled or is gone."""
    via = org_connections.Via.from_pending(pending)
    connection = await org_connections.serving(via.org)
    if connection is None or (connection.connection_id, connection.version) != (
        via.connection_id,
        via.version,
    ):
        return None
    return connection


async def connection_serves(via: org_connections.Via) -> bool:
    """Whether the connection a code or grant came through still serves at its issuer;
    true for the deployment's own IdP. A read that fails raises: nothing is minted."""
    return not via.connection_id or via.names(await org_connections.serving(via.org))


async def _connection_idp(via: org_connections.Via) -> oidc.Provider | None:
    """The IdP of the connection `via` names while it serves at its issuer; None once it
    no longer does, or when it cannot be read (Loom then calls no IdP)."""
    try:
        connection = await org_connections.serving(via.org)
    except Exception as e:  # noqa: BLE001 — a best-effort revocation must not fail its caller
        log.warning("oauth: the org's sign-in connection could not be read: %s", e)
        return None
    return connection.provider() if via.names(connection) else None


async def revoke_at_idp(token: str, via: org_connections.Via) -> None:
    """Revoke an IdP refresh token at the IdP it came from (best effort): the connection
    `via` names while it still serves, or the deployment's IdP."""
    from server.auth import oidc

    if not token:
        return
    if not via.connection_id:
        await oidc.revoke(token, provider=oidc.env())
        return
    provider = await _connection_idp(via)
    if provider is not None:
        await oidc.revoke(token, provider=provider)


async def revoke_at(pending: dict[str, Any], token: str) -> None:
    """Revoke a sign-in's IdP refresh token at the IdP it came from (best effort)."""
    await revoke_at_idp(token, org_connections.Via.from_pending(pending))


async def _account_for(
    email: str,
    pending: dict[str, Any],
    upstream: str,
    connection: org_connections.Connection | None = None,
) -> Identity | Response | _Denied | None:
    """The account a verified `email` signs in to, a page to answer instead
    (link a password account, or try again later), why it signs in to none,
    or None: no account. Through an org's own `connection`, only that org's accounts; on an
    org host, or under `oidc_jit_org_mode=personal`, only those of the org the sign-in names
    (`_platform_org`)."""
    from server.auth.jit import finish_unfinished_account, jit_provision_for_email
    from server.auth.login import SignInUnavailable, resolve_identity_for_email

    org = connection.org if connection is not None else ""
    within = _platform_org(pending)
    try:
        # Resolve ownership read-only before borrowing a canonical owner's work alias.
        existing = await resolve_identity_for_email(email, org=org, platform_org=within)
        subject, at = (existing[0], existing[1]) if existing is not None else (email, org or within)
        if await scim.refuses_subject(subject, org=at, verified_email=email):
            return _Denied(_SIGN_IN_REFUSED)
        if existing is None and await sso_links.reaching(email, org=org, platform_org=within):
            return _Denied("this email's accounts do not resolve to one account")
        await finish_unfinished_account(email, org=org, platform_org=within)
        resolved = await resolve_identity_for_email(email, org=org, platform_org=within)
        if resolved is not None:
            return resolved
        if await sso_links.reaching(email, org=org, platform_org=within):
            # Reachable accounts that disagree (owners, orgs) fail closed.
            return _Denied("this email's accounts do not resolve to one account")
        unlinked = await sso_links.unlinked_accounts(email, org=org, platform_org=within)
        if unlinked:
            # Their password account: proving it links it, no new one is made.
            return await _offer_link(pending, email, upstream, sorted({a["org"] for a in unlinked}))
        # No account — auto-provision one if JIT is on (else stay fail-closed).
        return await jit_provision_for_email(
            email, connection=connection, platform_org=within, hd=str(pending.get("hd", ""))
        )
    except SignInUnavailable as e:
        log.warning("oidc callback: the account could not be read: %s", e)
        await revoke_at(pending, upstream)
        return sign_in_unavailable(restart_url(pending))


_SIGN_IN_REFUSED = "this account is not allowed to sign in"


async def _signed_in_as(
    pending: dict[str, Any],
    identity: Identity,
    upstream: str,
    email: str,
    *,
    verified_claims: dict[str, Any] | None = None,
) -> Response:
    """Carry on the sign-in `pending` began, as `identity`. Every SSO sign-in
    ends here, so the resolved identity is checked before the next grant."""
    from server.auth import device

    host = org_host.current()
    if host and identity[1] != host:
        # An org host signs in to its own org only: its reads keep to it (`_platform_org`),
        # and this is the last check.
        await signin_denied(identity[0], "account of another org")
        await revoke_at(pending, upstream)
        if pending["kind"] == "device":
            await device.deny(pending["user_code"])
        return denied_page("this email's account is in another org; sign in at that org's address")
    if refused := await _refused_sign_in(
        identity[0], pending, upstream, org=identity[1], verified_email=email
    ):
        return refused
    via = org_connections.Via.from_pending(pending)
    if via.connection_id:
        # The roles the org's own IdP vouched for at the callback; never a platform role.
        identity = (identity[0], identity[1], identity[2], list(pending["connection_roles"]))
    else:
        # The group the callback matched, while it is still the one named: a link page can
        # be finished after the operator changed or cleared the setting.
        matched = pending.get("matched_admin_group")
        if matched and matched == settings.oidc_platform_admin_group:
            identity = (identity[0], identity[1], identity[2], ["platform_admin"])
    if verified_claims is not None:
        try:
            await sso_links.attest_domain(email, identity[1], identity[0], verified_claims)
        except Exception:  # noqa: BLE001 — spent sign-ins must revoke upstream on any failed write
            log.warning("oidc callback: reader identity evidence unavailable")
            await revoke_at(pending, upstream)
            return sign_in_unavailable(restart_url(pending))
    if pending["kind"] == "device":
        return await device.signed_in(
            pending["user_code"],
            identity,
            upstream,
            verified_email=email,
            via=via,
        )
    if pending["kind"] == "dashboard":
        return await _dashboard_signed_in(
            identity, pending, verified_email=email, upstream=upstream
        )
    return await _connect_consent(pending, identity, upstream, verified_email=email)


async def _refused_sign_in(
    subject: str, pending: dict[str, Any], upstream: str, *, org: str = "", verified_email: str = ""
) -> Response | None:
    """A person refused by provisioning, a retryable read failure, or None to carry on."""
    from server.auth import device
    from server.auth.login import SignInUnavailable

    try:
        deactivated = await scim.refuses_subject(subject, org=org, verified_email=verified_email)
    except SignInUnavailable:
        await revoke_at(pending, upstream)
        return sign_in_unavailable(restart_url(pending))
    if not deactivated:
        return None
    await signin_denied(subject, _SIGN_IN_REFUSED)
    await revoke_at(pending, upstream)
    if pending["kind"] == "device":
        await device.deny(pending["user_code"])
    return denied_page(f"{_SIGN_IN_REFUSED}; ask your Loom operator for access")


def _link_cookie(ticket: str) -> str:
    """The cookie binding a link ticket to the browser that did the IdP round
    trip, one per ticket so two sign-ins in one browser keep theirs: a ticket
    seen elsewhere (a log, a shared screen) finishes nothing on its own."""
    return f"loom_link_{token_id(ticket)[:12]}"


async def _offer_link(
    pending: dict[str, Any], email: str, upstream: str, orgs: list[str]
) -> Response:
    """The link page for the password accounts of `email` in `orgs`."""
    ticket, binding = secrets.token_urlsafe(32), secrets.token_urlsafe(16)
    try:
        await store.save_pending(
            token_id(ticket),
            {
                "kind": "link",
                "email": email,
                "orgs": orgs,
                "binding": token_id(binding),
                "sign_in": pending,
                "upstream_refresh": seal(UPSTREAM_PURPOSE, upstream),
            },
        )
    except claims.Busy:
        await revoke_at(pending, upstream)
        return sign_in_unavailable(restart_url(pending))
    response = _link_page(ticket, email, orgs)
    response.set_cookie(
        _link_cookie(ticket),
        binding,
        max_age=PENDING_TTL,
        path="/oauth/link",
        secure=settings.oauth_issuer.startswith("https://"),
        httponly=True,
        samesite="strict",  # posted only from the link page itself
    )
    return response


def _link_page(
    ticket: str, email: str, orgs: list[str], error: str = "", status_code: int = 200
) -> Response:
    message = f'<p class="error">{html.escape(error)}</p>' if error else ""
    # The password names an account in one org: several orgs hold one, the person picks.
    if len(orgs) > 1:
        options = "".join(
            f'<option value="{html.escape(o)}">{html.escape(o)}</option>' for o in orgs
        )
        org = f'<select name="org" aria-label="Org">{options}</select>'
    else:
        org = f'<input type="hidden" name="org" value="{html.escape(orgs[0] if orgs else "")}">'
    return html_page(
        "Sign in to Loom",
        f"""<h2>Link your Loom account</h2>
<p>A Loom account with a password already uses <b>{html.escape(email)}</b>.
Enter that password once, and single sign-on opens this account from now on,
with all of its namespaces and data.</p>{message}
<form method="post" action="/oauth/link">
<input type="hidden" name="ticket" value="{ticket}">
{org}
<input name="password" type="password" placeholder="Loom password"
       autocomplete="current-password" required>
<button type="submit">Link and continue</button>
<button type="submit" name="decision" value="not_mine" class="secondary" formnovalidate>
That isn't my account</button>
</form>
<p>No longer know it? Your Loom operator can link it for you.</p>""",
        status_code,
    )


@router.post("/oauth/link")
async def link_account(request: Request) -> Response:
    """The person the IdP vouched for proves the password of the account that
    names their email; that account is then theirs under SSO."""
    from server.auth.login import LoginThrottled, resolve_user_credentials

    f = await form_body(request)
    ticket = f.get("ticket", "")
    held = await store.pending(token_id(ticket))
    binding = token_id(request.cookies.get(_link_cookie(ticket), ""))
    if (
        held is None
        or held.get("kind") != "link"
        or not secrets.compare_digest(binding, held.get("binding", ""))
    ):
        return expired_sign_in()
    email, sign_in = held["email"], held["sign_in"]
    orgs = held.get("orgs", [])
    proven = None
    if f.get("decision") != "not_mine":
        org = f.get("org", "")
        if org not in orgs:
            return _link_page(ticket, email, orgs, "Pick the org of the account.", 400)
        try:
            proven = await resolve_user_credentials(
                email, f.get("password", ""), address=client_address(request), org=org
            )
        except LoginThrottled:
            return _link_page(
                ticket, email, orgs, "Too many failed attempts. Try again later.", 429
            )
        if proven is None:
            return _link_page(ticket, email, orgs, "That is not the account's password.", 401)
    if await store.take_pending(token_id(ticket)) is None:
        return expired_sign_in()  # the form sent twice: the other one carries on
    upstream = unseal(UPSTREAM_PURPOSE, held["upstream_refresh"])
    # Before any link or account is written: the page may have been open since before
    # a deactivation, and what it wrote would be reachable but never revoked.
    if refused := await _refused_sign_in(
        proven[0] if proven else email,
        sign_in,
        upstream,
        org=proven[1] if proven else "",
        verified_email=email,
    ):
        refused.delete_cookie(_link_cookie(ticket), path="/oauth/link")
        return refused
    try:
        if proven is None:
            response = await _declined_password_account(email, sign_in, upstream)
        else:
            response = await _link_proven(email, proven, f.get("password", ""), sign_in, upstream)
    except Exception as e:  # noqa: BLE001 — the ticket is spent: the person starts again
        log.warning("oauth: linking %s's account failed: %r", email, e)
        await revoke_at(sign_in, upstream)
        response = sign_in_unavailable(restart_url(sign_in))
    response.delete_cookie(_link_cookie(ticket), path="/oauth/link")
    return response


async def _link_proven(
    email: str, proven: Identity, password: str, sign_in: dict[str, Any], upstream: str
) -> Response:
    from server.auth.login import resolve_identity_for_email
    from server.auth.passwords import verify_password_off_loop
    from server.core.ch import own_write_reads

    subject, org, namespaces, _ = proven
    via = org_connections.Via.from_pending(sign_in)
    if via.connection_id and await _pending_connection(sign_in) is None:
        # Changed since the callback: nothing is linked through it.
        await revoke_at(sign_in, upstream)
        return expired_sign_in()
    # The password proves the accounts behind its own hash, not every one the
    # identity reaches (a restricted namespace granted to it) or names the email.
    within = _platform_org(sign_in)
    accounts = [
        (a["org"], a["namespace"])
        for a in await sso_links.unlinked_accounts(email, org=via.org, platform_org=within)
        if a["org"] == org
        and a["namespace"] in namespaces
        and await verify_password_off_loop(a["password_hash"], password)
    ]
    accounts = await sso_links.link_live(email, accounts, "self", issuer=via.issuer)
    await audit.emit(
        "auth.sso_linked",
        org=org,
        namespace="-",
        actor=subject,
        subject={"email": email, "by": "self", "namespaces": [ns for _, ns in accounts]},
    )
    with own_write_reads():
        resolved = await resolve_identity_for_email(email, org=via.org, platform_org=within)
    if resolved is None:  # its accounts disagree (orgs, owners): the guard holds
        await signin_denied(email, "linked account does not resolve")
        await revoke_at(sign_in, upstream)
        return denied_page("this email names several accounts; ask your Loom operator")
    return await _signed_in_as(sign_in, resolved, upstream, email)


async def _declined_password_account(
    email: str, sign_in: dict[str, Any], upstream: str
) -> Response:
    """Someone else registered the address with a password. In the org JIT
    provisions into, no second account is made beside it: a password sign-in
    with the address would still find that account, and a revocation of the
    address would reach both (`aliases.spellings`), so the person is sent to
    the operator, who frees the address by releasing that account. One in
    another org shares nothing with the JIT org, and the person goes on to an
    account of their own. Through an org's own connection the JIT org is that org, and on
    an org host or under `oidc_jit_org_mode=personal` the org the sign-in names."""
    from server.auth import device
    from server.auth.jit import jit_provision_for_email
    from server.auth.login import SignInUnavailable

    connection = None
    if org_connections.Via.from_pending(sign_in).connection_id:
        connection = await _pending_connection(sign_in)
        if connection is None:  # changed since the callback: nothing is made through it
            await revoke_at(sign_in, upstream)
            return expired_sign_in()
    connection_org = connection.org if connection is not None else ""
    within = _platform_org(sign_in)
    declined = await sso_links.unlinked_accounts(email, org=connection_org, platform_org=within)
    # The signal an operator looks for when an address was squatted.
    await audit.emit(
        "auth.sso_link_declined",
        org="-",
        namespace="-",
        actor=email,
        subject={"namespaces": [a["namespace"] for a in declined]},
    )
    if any(a["org"] == (connection_org or within or settings.oidc_jit_org) for a in declined):
        reason, advice = "another account uses this email", "ask your Loom operator to release it"
        identity = None
    else:
        reason, advice = "no loom account for this email", "ask your Loom operator for access"
        try:
            identity = await jit_provision_for_email(
                email, connection=connection, platform_org=within, hd=str(sign_in.get("hd", ""))
            )
        except SignInUnavailable:
            await revoke_at(sign_in, upstream)
            return sign_in_unavailable(restart_url(sign_in))
    if identity is None:
        await signin_denied(email, reason)
        await revoke_at(sign_in, upstream)
        if sign_in["kind"] == "device":
            await device.deny(sign_in["user_code"])
        return denied_page(f"{reason}; {advice}")
    return await _signed_in_as(sign_in, identity, upstream, email)


async def _connect_consent(
    pending: dict[str, Any],
    identity: Identity,
    upstream_refresh: str,
    verified_email: str = "",
) -> Response:
    """Under OIDC the IdP may sign the user in without a single click, so the
    MCP client gets its code only after the user approves here, on a page that
    names the client and where the authorization goes."""
    if refused := await _refused_sign_in(
        identity[0], pending, upstream_refresh, org=identity[1], verified_email=verified_email
    ):
        return refused
    client = await store.get_client(pending["client_id"])
    if client is None:
        raise OAuthError("invalid_client")
    ticket = secrets.token_urlsafe(32)
    try:
        await store.save_pending(
            token_id(ticket),
            {
                "kind": "connect",
                "client_id": pending["client_id"],
                "redirect_uri": pending["redirect_uri"],
                "code_challenge": pending["code_challenge"],
                "mcp_state": pending["mcp_state"],
                "identity": list(identity),
                "verified_email": scim.normalized(verified_email),
                "since": int(time.time()),  # the identity was resolved now
                "upstream_refresh": seal(UPSTREAM_PURPOSE, upstream_refresh),
                "sign_in": org_connections.Via.from_pending(pending).pending_fields(),
            },
        )
    except claims.Busy:
        await revoke_at(pending, upstream_refresh)
        return sign_in_unavailable(restart_url(pending))
    subject, org = identity[0], identity[1]
    destination = _destination(pending["redirect_uri"])
    return html_page(
        "Connect Loom",
        f"""<h2>Connect <b>{html.escape(client["client_name"])}</b> to Loom?</h2>
<p>Signed in as <b>{html.escape(subject)}</b> ({html.escape(org)}).</p>
<p>Approving lets this client read and write your memories. Loom sends the
authorization to <b>{html.escape(destination)}</b>.</p>
<form method="post" action="/oauth/authorize/approve">
<input type="hidden" name="ticket" value="{ticket}">
<button type="submit" name="decision" value="approve">Approve</button>
<button type="submit" name="decision" value="deny" class="secondary">Deny</button>
</form>""",
    )


@connect_router.post("/oauth/authorize/approve")
async def connect_approve(request: Request) -> Response:
    from server.auth.login import SignInUnavailable

    f = await form_body(request)
    try:
        return await _decide_connect(f)
    except SignInUnavailable:
        return html_page(
            "Connect Loom",
            "<h2>Provisioning cannot be checked</h2><p>Go back and submit your choice again.</p>",
            503,
            headers={"Retry-After": "5"},
        )
    except claims.Busy:  # nothing was spent: the same choice can be sent again
        return html_page(
            "Connect Loom",
            "<h2>Loom is busy</h2><p>Go back and submit your choice again in a moment.</p>",
            503,
        )


async def _decide_connect(f: dict[str, str]) -> Response:
    ticket = token_id(f.get("ticket", ""))
    expired = html_page("Connect Loom", "<h2>This approval has expired</h2>", 400)
    pending = await store.pending(ticket)
    if pending is None or pending.get("kind") != "connect":
        return expired
    subject, org, namespaces, roles = pending["identity"]
    approved = f.get("decision") == "approve"
    sign_in = pending.get("sign_in", {})
    via = org_connections.Via.from_pending(sign_in)
    if approved and via.connection_id and await _pending_connection(sign_in) is None:
        # Changed since the callback: nothing is minted through it.
        if await store.take_pending(ticket) is not None:
            await revoke_at(sign_in, unseal(UPSTREAM_PURPOSE, pending["upstream_refresh"]))
        return expired
    client = {
        "client_id": pending["client_id"],
        "redirect_uri": pending["redirect_uri"],
        "code_challenge": pending["code_challenge"],
    }
    # Minted before the ticket is spent, so a failed write leaves the approval
    # to submit again; of two submits only the one that spends the ticket answers.
    answer = None
    if approved:
        answer = await _redirect_with_code(
            client,
            (subject, org, namespaces, roles),
            upstream_refresh=unseal(UPSTREAM_PURPOSE, pending["upstream_refresh"]),
            state=pending["mcp_state"],
            since=pending["since"],
            verified_email=pending.get("verified_email", ""),
            via=via,
        )
    if await store.take_pending(ticket) is None:
        return expired  # the other submit answered
    await audit.emit(
        "auth.connect_approved" if approved else "auth.connect_denied",
        org=org,
        namespace="-",
        actor=subject,
        subject={
            "client_id": pending["client_id"],
            "redirect_uri": pending["redirect_uri"],
            **({"roles": roles} if approved else {}),  # what the approval minted
        },
    )
    if answer is not None:
        return answer
    await revoke_at(sign_in, unseal(UPSTREAM_PURPOSE, pending["upstream_refresh"]))
    return back_to_client(client["redirect_uri"], {"error": "access_denied"}, pending["mcp_state"])


async def _dashboard_signed_in(
    identity: Identity, pending: dict[str, Any], *, verified_email: str = "", upstream: str = ""
) -> Response:
    """Deliver a short-lived token at `/me`, which never redirects to another origin."""
    from server.auth.login import roles_at_issue
    from server.auth.revocation import subjects_revoked

    subject, org, namespaces, roles = identity
    if refused := await _refused_sign_in(
        subject, pending, upstream, org=org, verified_email=verified_email
    ):
        return refused
    # The identity was resolved before any issue time: its org_admin is read again after
    # one, as the revocations are, so a removal either read misses postdates the token.
    # An org connection's roles come from its IdP's groups at the callback instead.
    from_connection = bool(org_connections.Via.from_pending(pending).connection_id)
    roles, issued_at = await roles_at_issue(subject, org, roles, from_connection=from_connection)
    try:
        revoked = await subjects_revoked([subject], issued_at=issued_at)
    except Exception as e:  # noqa: BLE001 — unchecked, nobody is signed in: the user retries
        log.warning("dashboard sign-in: revocations not read: %s", e)
        return sign_in_unavailable(restart_url(pending))
    if revoked:
        await signin_denied(subject, "revoked")
        return denied_page("this account's tokens are revoked")
    family = new_jti()
    token = mint_token(
        subject=subject,
        org=org,
        namespaces=namespaces,
        roles=roles,
        ttl_seconds=settings.oauth_access_token_ttl_seconds,
        is_service_account=False,
        # A sign-in session like the CLI's: revocable as one, and what it mints
        # is bounded like the person, not by its access-token lifetime.
        session_id=family,
        first_party=True,
        issued_at=issued_at,
    )
    await audit.emit(
        "auth.sso_signin",
        org=org,
        namespace="-",
        actor=subject,
        subject={"client": "dashboard", "family": family, "namespaces": namespaces, "roles": roles},
    )
    # Checked again on the way out, so nothing but a well-formed mark is ever put in the URL.
    tab_nonce = _tab_nonce(pending.get("tab_nonce"))
    # In the query, where a dashboard that predates the mark ignores it: the fragment stays
    # the token alone.
    query = f"?n={tab_nonce}" if tab_nonce else ""
    return RedirectResponse(url=f"/me{query}#token={token}", status_code=302)


# --------------------------------------------------------------------------
# Token endpoint
# --------------------------------------------------------------------------
def _invalid_grant(description: str = "") -> OAuthError:
    return OAuthError("invalid_grant", description=description)


def _ended_session_error() -> OAuthError:
    return _invalid_grant("this session has ended; sign in again")


class OrgSuspendedGrantError(OAuthError):
    """A grant of a suspended org mints nothing. Not invalid_grant: a refresh is refused
    before its token is spent, so the session refreshes again once the org is active, as
    long as its refresh token and the IdP's are both still live."""

    def __init__(self, org: str) -> None:
        super().__init__("access_denied", 403, description=f"org {org!r} is suspended")


async def _refuse_unadmitted_org(org: str) -> None:
    """Refuse a grant in an org the registry does not admit: `OrgSuspendedGrantError`, or
    invalid_grant for one missing where it is required."""
    from server.auth import tenancy

    write_deadline.start()  # before the check that admits the org
    try:
        await tenancy.check_registry(org)
    except OrgSuspendedError:
        raise OrgSuspendedGrantError(org) from None
    except OrgNotFoundError:
        raise _invalid_grant(f"org {org!r} is not registered here") from None


async def issue_tokens(
    grant: Grant | Device, client_id: str, since: int, generation: int = 0
) -> dict[str, Any]:
    """An access token for the grant's session, and the next refresh token.
    Under OIDC, or through an org's own connection, a session with no IdP refresh token
    gets no Loom refresh token: nothing could tell Loom the user was deactivated, so the
    session ends with its access token. A subject revoked since `since` (when the grant was
    issued) gets nothing; that is read from ClickHouse, not this process's
    snapshot, and a failed read raises so the caller puts the credential back.
    `generation` is the refresh token's place in its session's rotations. An org the
    registry does not admit gets nothing (`_refuse_unadmitted_org`): these grants mint with
    no call the gate checks."""
    from server.auth.device import DEVICE_CLIENT_ID
    from server.auth.login import roles_at_issue
    from server.auth.revocation import subjects_revoked

    await _refuse_unadmitted_org(grant["org"])
    if await scim.refuses_subject(
        grant["subject"], org=grant["org"], verified_email=grant.get("verified_email", "")
    ):
        raise _invalid_grant("this person cannot sign in under the cell's provisioning policy")
    # Before the reads: a revocation after them postdates the tokens. The grant's roles were
    # read by an earlier request (an authorize, a device sign-in, the last refresh), so
    # org_admin is read again here. A failed read raises, as a failed revocation read does.
    from_connection = bool(grant.get("connection_id"))
    roles, issued_at = await roles_at_issue(
        grant["subject"],
        grant["org"],
        list(grant["roles"]),
        read_must_answer=True,
        from_connection=from_connection,
    )
    if await subjects_revoked([grant["subject"]], issued_at=since):
        raise _invalid_grant("this account's tokens are revoked")
    access = mint_token(
        subject=grant["subject"],
        org=grant["org"],
        namespaces=list(grant["namespaces"]),
        roles=roles,
        ttl_seconds=settings.oauth_access_token_ttl_seconds,
        is_service_account=False,
        session_id=grant["family"] or None,
        # A third-party MCP client's session mints nothing that outlives it.
        first_party=client_id == DEVICE_CLIENT_ID,
        issued_at=issued_at,
    )
    body = {
        "access_token": access,
        "token_type": "Bearer",
        "expires_in": settings.oauth_access_token_ttl_seconds,
        "scope": "loom",
    }
    by_idp = settings.oauth_login_provider == "oidc" or from_connection
    if by_idp and not grant["upstream_refresh"]:
        return body
    refresh = secrets.token_urlsafe(32)
    await store.save_refresh(
        refresh,
        {
            "client_id": client_id,
            "redirect_uri": "",
            "code_challenge": "",
            "subject": grant["subject"],
            "org": grant["org"],
            "namespaces": list(grant["namespaces"]),
            "roles": roles,
            "exp": issued_at + _REFRESH_TTL,
            "family": grant["family"],
            "generation": generation,
            "upstream_refresh": grant["upstream_refresh"],
            "verified_email": scim.normalized(grant.get("verified_email", "")),
            "held": grant.get("held", {}),  # a rotation swaps from the token it spent
            "connection_id": grant.get("connection_id", ""),
            "connection_issuer": grant.get("connection_issuer", ""),
        },
    )
    body["refresh_token"] = refresh
    return body


def _setting_cap(field: str) -> int:
    """A setting's upper bound (its `le=`), whatever a deployment sets it to."""
    metadata = Settings.model_fields[field].metadata
    return int(next(m.le for m in metadata if hasattr(m, "le")))


def _late_issue_s() -> int:
    """How long after a session ends one of its credentials may still be issued
    tokens: a device grant put back and redeemed just before its expiry, its
    issue in flight to the deadline (a code expires sooner)."""
    from server.auth.device import _DEVICE_TTL

    return _DEVICE_TTL + int(_REFRESH_DEADLINE_S)


def _session_row_s() -> int:
    """How long an ended session's revocation row lasts: past every token it
    minted, at the setting caps so no setting changed during a roll shortens it."""
    from server.auth.revocation import CLOCK_SKEW_S

    access_ttl = _setting_cap("oauth_access_token_ttl_seconds")
    leeway = _setting_cap("jwt_leeway_seconds")
    # CLOCK_SKEW_S: between the replicas that mint and verify.
    return access_ttl + leeway + CLOCK_SKEW_S + _late_issue_s()


def _outlived_its_tokens(ended_at: int) -> bool:
    """Whether a session ended at `ended_at` has outlived every token it
    minted: its key answers alone, and no revocation row is needed."""
    return time.time() >= ended_at + _session_row_s()


def _ended_key_until() -> int:
    """How long an ended session's key is kept: past every refresh-token grant of
    its family, one an issue saves after the end included, so `session_families`
    never lists an ended family whose key is gone."""
    return int(time.time()) + _REFRESH_TTL + _late_issue_s()


async def _end_key(family: str, create_until: int | None = None) -> FamilyEnd | None:
    """end_family with _ended_key_until(); None when Keeper could not end the key."""
    try:
        return await store.end_family(family, _ended_key_until(), create_until)
    except claims.Busy as e:
        log.warning("oauth: could not end session %s's key: %s", family, e)
        return None


def _row_until(end: FamilyEnd | None) -> datetime:
    """When a session's revocation row may lapse: about a day after its key
    ended, 30 days from now while the key may still refresh."""
    if end is None:
        return datetime.fromtimestamp(time.time() + _REFRESH_TTL, UTC)
    return datetime.fromtimestamp(end.at + _session_row_s(), UTC)


async def end_session(grant: Grant | Device, reason: str) -> FamilyEnd | None:
    """End the grant's session family: its key refuses its refresh tokens, and a
    revocation row stops its access tokens. Tokens minted from a `loom login` or
    dashboard SSO session are their owner's to revoke: an automatic verdict
    that could be wrong (a lost answer looks like a replay) never reaches them.
    Those a third-party MCP client's session minted name the session in their
    `parents` (`delegation.delegate`) and end with it. The IdP refresh token
    of the refresh token the key named is revoked now, since its client may
    never present it again.

    When the revocation cannot be written, a `revocation_owed` row stands in
    for it: the revocation snapshot every process loads counts the family as
    revoked. Raises only when neither landed. Returns how the key ended: None
    when Keeper could not end it."""
    family = grant["family"]
    assert family, "a grant with no family (a pending device grant) names no session"
    # Any key read as absent is created ended and kept as long as an existing one.
    end = await _end_key(family)
    # Ended by another request: its row is written again only while a token may verify.
    if end is not None and not end.by_this_call and _outlived_its_tokens(end.at):
        return end
    try:
        await _write_session_revocation(grant, end, reason)
    finally:  # even when the row failed: a retry finds the key naming no current token
        await _revoke_current_upstream(end)
    return end


async def _write_session_revocation(
    grant: Grant | Device, end: FamilyEnd | None, reason: str
) -> None:
    from server.auth.revocation import revoke, revoked_here

    family = grant["family"]
    try:
        await revoke(family, expires_at=_row_until(end), reason=reason, revoked_by="oauth")
    except Exception:  # the owed row stands in for it, or the error goes on
        log.exception("oauth: revoking session %s failed; recording it as owed", family)
        try:
            await store.owe_revocation(family, reason)
        except Exception:
            # The key ended all the same: audit why now, since a retry writes
            # the row under its own reason and a replay's would be lost.
            if end is not None and end.by_this_call:
                await _audit_ended(grant, reason)
            raise
        revoked_here(family)  # other processes read the owed row at their next refresh
    await _audit_ended(grant, reason)


async def _revoke_current_upstream(end: FamilyEnd | None) -> None:
    """Revoke the IdP token of the refresh token the key named when this call
    ended it. Without the deployment's IdP, only a session of an org connection holds
    one, and only where connections serve."""
    if end is None or end.current_token_id is None:
        return
    if settings.oauth_login_provider != "oidc" and org_connections.serve_refusal():
        return
    try:
        current = await store.refresh_grant(end.current_token_id)
        if current is not None:
            await _revoke_upstream(current)
    except Exception:  # the session has ended either way
        log.exception("oauth: could not revoke the identity provider token of an ended session")


async def _audit_ended(grant: Grant | Device, reason: str) -> None:
    await audit.emit(
        "auth.session_revoked",
        org=grant["org"],
        namespace="-",
        actor=grant["subject"],
        subject={"family": grant["family"], "client_id": grant["client_id"], "reason": reason},
    )


async def put_back(saving: Coroutine[Any, Any, None]) -> None:
    """Return a spent credential from a request that failed or is being
    cancelled: held to its end, within _PUT_BACK_S, even if a cancellation
    comes (shutdown drains it before ClickHouse goes), and a failure logged
    from inside it, so it neither hides the request's own outcome nor goes
    unseen. A refresh token put back into a session that ended meanwhile is
    not the client's again: the IdP token its grant holds, rotated by the
    failed refresh or not, is revoked instead."""

    async def logged() -> None:
        try:
            async with asyncio.timeout(_PUT_BACK_S):
                try:
                    await saving
                except SessionEnded as e:  # a logout ended it while the request ran
                    await _revoke_upstream(e.grant)
        except Exception as e:  # noqa: BLE001 — the request's own outcome is what goes on
            log.warning("oauth: could not put a credential back: %r", e)

    await shielded.shielded(logged(), name="oauth put-back")


def _unavailable() -> OAuthError:
    return OAuthError("temporarily_unavailable", 503, headers={"Retry-After": "5"})


_REPLAYED = (
    "this session was ended because a spent {what} was presented again: "
    "a copy of it is in other hands, or an answer was lost"
)


async def end_replayed_session(e: CodeReplayed, what: str) -> OAuthError:
    """A spent credential came back: a copy is in other hands, or a client lost
    an answer. Either way the session ends; its owner signs in again, told why,
    so a theft is not taken for an expiry. While the end is not recorded
    anywhere, the answer is "retry", not a final refusal. An absent key (a
    first issue not saved yet) is created ended, so that issue's save fails."""
    family = e.grant["family"]
    if not family:  # no session to end
        return _invalid_grant(_REPLAYED.format(what=what))
    if await _revocation_stored(family):  # a logout or an earlier replay ended it
        log.warning("oauth: a spent %s of ended session %s was presented again", what, family)
        return _ended_session_error()
    try:
        end = await end_session(e.grant, f"{what} replayed")
    except Exception:  # nothing durable landed: the presenter is told to retry
        log.exception("oauth: ending a replayed %s's session failed", what)
        return _unavailable()
    # A logout or a replay ended it before: no new theft.
    if end is not None and not end.by_this_call:
        log.warning("oauth: a spent %s of ended session %s was presented again", what, family)
        return _ended_session_error()
    await _revoke_upstream(e.grant)  # may be rotated already
    return _invalid_grant(_REPLAYED.format(what=what))


async def _refuse_ended_session(e: SessionEnded) -> OAuthError:
    """Refuse the current credential of a session its key says has ended."""
    if not await _record_ended_session(e, "ended session presented again"):
        return _unavailable()
    return _ended_session_error()


async def _record_ended_session(e: SessionEnded, reason: str) -> bool:
    """While the ended session's tokens may verify, write its revocation row if it
    is missing and revoke the IdP token the credential holds; past that the key
    answers alone. False when the row could not be written: the presenter retries."""
    if _outlived_its_tokens(e.ended_at):
        return True
    if not await _revocation_stored(e.grant["family"]):
        try:
            await end_session(e.grant, reason)
        except Exception:  # nothing durable landed
            log.exception("oauth: writing ended session %s's revocation failed", e.grant["family"])
            return False
    await _revoke_upstream(e.grant)
    return True


async def _authorization_code_grant(f: dict[str, str]) -> dict[str, Any]:
    client_id = f.get("client_id", "")
    code, verifier = f.get("code", ""), f.get("code_verifier", "")

    def presented_right(g: Grant) -> bool:
        return g["redirect_uri"] == f.get("redirect_uri", "") and verify_pkce_s256(
            verifier, g["code_challenge"]
        )

    try:
        grant = await store.take_code(code, client_id, presented_right)  # single-use
    except CodeReplayed as e:
        # Only the client itself (its verifier) presents it again: a leaked
        # code alone was refused above, unspent.
        raise await end_replayed_session(e, "authorization code") from None
    if grant is None:
        raise _invalid_grant()
    return await issue_first_tokens(
        grant, client_id, grant["since"], lambda: store.save_code(code, grant)
    )


async def issue_first_tokens(
    grant: Grant | Device,
    client_id: str,
    since: int,
    put_back_credential: Callable[[], Coroutine[Any, Any, None]],
) -> dict[str, Any]:
    """The first tokens of a code's or a device grant's session, within
    _REFRESH_DEADLINE_S (the issue-in-flight term of _late_issue_s). After
    Loom's own failure or a cancellation, `put_back_credential` returns the
    spent credential, so the client's retry is no replay."""
    try:
        async with asyncio.timeout(_REFRESH_DEADLINE_S):
            return await issue_tokens(grant, client_id, since=since)
    except OAuthError:
        raise  # a refusal stands
    except SessionEnded as e:  # a replay of the credential ended the session meanwhile
        raise await _refuse_ended_session(e) from None
    except asyncio.CancelledError:  # cancelled at shutdown: the credential is the client's again
        await put_back(put_back_credential())
        raise
    except Exception as e:  # Loom's own failure, or past the deadline
        log.warning("oauth: issuing the first tokens of session %s failed: %r", grant["family"], e)
        await put_back(put_back_credential())
        raise _unavailable() from e


async def _ask_identity_provider(
    grant: Grant, refresh_token: str, provider: oidc.Provider
) -> oidc.Refreshed:
    """Spend the session's IdP refresh token; the IdP refusing means the user
    is gone there (deactivated, signed out everywhere), so the session ends.
    Returns the IdP refresh token to keep and the ID and access tokens issued
    with it."""
    from server.auth import oidc

    if not grant["upstream_refresh"]:
        raise _invalid_grant("sign in again")  # signed in before SSO was on
    try:
        return await oidc.refresh(grant["upstream_refresh"], provider=provider)
    except oidc.UpstreamRefused:
        # Family only: the IdP also says this when its refresh token merely
        # expired, which is no reason to end the person's machine tokens.
        if grant.get("taken_over"):  # likely the token the dead process had rotated
            await end_session(grant, "identity provider refused a taken-over refresh")
            unfinished = "this sign-in's last refresh did not finish; sign in again"
            raise _invalid_grant(unfinished) from None
        await end_session(grant, "identity provider refused the user")
        raise _invalid_grant("the identity provider ended this session") from None
    except oidc.UpstreamUnavailable as e:
        # Not the user's fault: put the spent token back so the retry works.
        log.warning("oauth refresh: identity provider unavailable: %s", e)
        await put_back(store.save_refresh(refresh_token, grant))
        raise OAuthError("temporarily_unavailable", 503, headers={"Retry-After": "5"}) from e


async def _revocation_stored(family: str) -> bool:
    """Whether the session's revocation row (or its owed row) is stored; unknown
    counts as not."""
    try:
        return await store.revocation_stored(family)
    except Exception:  # unreadable: ending it again only replaces its stored reason
        log.exception("oauth: could not read whether session %s has ended", family)
        return False


async def _revoke_upstream(grant: Grant | Device) -> None:
    """Best effort: revoke the IdP refresh token a credential of an ended or
    refused session holds, until the IdP accepts; a mark written after that stops
    later paths, such as a client retrying a dead token or a second path that ends
    the session, from calling again. A token a refresh rotated as the session
    ended has its own mark and is revoked too. A session of an org's connection that no
    longer serves at its issuer calls no IdP."""
    upstream = grant["upstream_refresh"]
    if not upstream:
        return
    from server.auth import oidc

    via = org_connections.Via.from_session(grant)
    if via.connection_id:
        provider = await _connection_idp(via)
        if provider is None:
            return
    elif settings.oauth_login_provider == "oidc":
        provider = oidc.env()
    else:
        return

    # Kept for the row window: past it an ended session's credentials call no IdP.
    key, until = f"idp_revoked:{token_id(upstream)}", int(time.time()) + _session_row_s()
    try:
        if await store.used(key):
            return
    except claims.Busy:
        pass  # unknown: one more IdP call rather than a token left live
    if await oidc.revoke(upstream, provider=provider):
        try:
            await store.use_once(key, until)
        except claims.Busy:
            log.warning("oauth: could not mark the IdP token of an ended session revoked")


# A first issue's provisioning decision may take its whole budget and still leave
# _ISSUE_READS_S for the issue's own reads and writes (an org admin's row,
# subjects_revoked, the grant row, the key swap). A refresh or a first issue runs for at
# most _REFRESH_DEADLINE_S, a failed one's put-back for _PUT_BACK_S more, each with one
# undo (claims.UNDO_S): 55 s, inside the SDK's 60-second wait and _ABANDONED_S.
# not a setting: _REFRESH_DEADLINE_S is derived from it and must stay inside the SDK's wait
_ISSUE_READS_S = 5.0
_REFRESH_DEADLINE_S = scim_people.SCIM_DECISION_S + _ISSUE_READS_S
_PUT_BACK_S = 10.0

# The refresh tokens this process refused for a suspended org, by token id: (org,
# client_id), until the grant's exp. A refused client asks again at its own call rate;
# while the org stays suspended, its token is refused from the registry alone, with no
# grant read. A grant row's org, client_id and exp never change, so an entry stays true.
_suspended_refresh: TtlCache[str, tuple[str, str]] = TtlCache(
    _REFRESH_TTL, name="auth.suspended_refresh", maxsize=100_000, fresh_s=RECENT_USE_S
)


async def _refuse_held_suspension(rid: str, client_id: str) -> None:
    """Refuse a token this process refused for a suspended org while the org is still
    suspended. An entry that no longer fits (another client, the org in any other state)
    is dropped, and the full path answers."""
    from server.core import org_registry

    held = _suspended_refresh.get(rid)
    if held is None:
        return
    org, held_client = held
    try:
        state = (await org_registry.lookup(org)).state
    except BackendUnavailableError:
        raise _unavailable() from None
    if held_client == client_id and state == "suspended":
        raise OrgSuspendedGrantError(org)
    _suspended_refresh.pop(rid)


async def _admit_refresh(rid: str, g: Grant) -> None:
    """take_refresh's check before the spend: the token of an org that is not active is
    refused unspent, with no IdP call and nothing to put back, and held in
    `_suspended_refresh` when the org is suspended, the one state the held check answers.
    An org the registry lacks is refused after the spend (`_refresh_session`), so its token
    is retired and its IdP token revoked."""
    from server.auth import tenancy

    write_deadline.start()  # before the check that admits the org
    try:
        await tenancy.check_registry(g["org"])
    except OrgSuspendedError as e:
        if e.extra["state"] == "suspended":
            _suspended_refresh.put(rid, (g["org"], g["client_id"]), ttl_s=g["exp"] - time.time())
        raise OrgSuspendedGrantError(g["org"]) from None
    except OrgNotFoundError:
        pass
    except BackendUnavailableError:
        raise _unavailable() from None  # nothing spent yet


async def _refresh_token_grant(f: dict[str, str]) -> dict[str, Any]:
    # A public client identifies itself on refresh (RFC 6749 §6), and the
    # token refreshes only for the client it was issued to; a mismatch is
    # refused unconsumed.
    client_id = f.get("client_id", "")
    if not client_id:
        raise OAuthError("invalid_request", description="client_id required")
    refresh_token = f.get("refresh_token", "")
    rid = token_id(refresh_token)
    deadline = asyncio.get_running_loop().time() + _REFRESH_DEADLINE_S
    try:
        async with asyncio.timeout_at(deadline):
            await _refuse_held_suspension(rid, client_id)
            grant = await store.take_refresh(  # rotates
                refresh_token, client_id, lambda g: _admit_refresh(rid, g)
            )
    except CodeReplayed as e:
        raise await end_replayed_session(e, "refresh token") from None
    except SessionEnded as e:
        raise await _refuse_ended_session(e) from None
    except SessionRetired:  # a refused refresh asked again: nothing more is written
        raise _ended_session_error() from None
    except TimeoutError:  # the spend, if it landed, was undone (claims.swap)
        raise _unavailable() from None
    if grant is None:
        raise _invalid_grant()
    try:
        async with asyncio.timeout_at(deadline):
            return await _refresh_session(grant, refresh_token)
    except OrgSuspendedGrantError:  # suspended while this refresh ran: kept for reactivation
        await put_back(store.save_refresh(refresh_token, grant))  # with any IdP token it rotated
        raise
    except OAuthError as e:
        if e.status_code != 503:  # refused for good: no token replaces this one
            await store.retire_refresh(grant)
            await _revoke_upstream(grant)  # the IdP's, rotated before the refusal or not
        raise  # an answer: refused, or retry later with the token put back
    except SessionEnded as e:  # ended meanwhile (a logout): nothing to put back
        raise await _refuse_ended_session(e) from None
    except asyncio.CancelledError:  # cancelled at shutdown: the token is the client's again
        await put_back(store.save_refresh(refresh_token, grant))
        raise
    except Exception as e:  # Loom's failure, too slow, or the group check's provider away: retry
        log.warning("oauth: refreshing a session failed: %r", e)
        await put_back(store.save_refresh(refresh_token, grant))  # with the IdP token it rotated
        raise _unavailable() from e


async def _refresh_session(grant: Grant, refresh_token: str) -> dict[str, Any]:
    """The refresh grant's checks and new tokens, once the old token is spent."""
    from server.auth.login import refreshed_roles

    # exp is always saved as mint time + _REFRESH_TTL.
    issued_at = int(grant["exp"]) - _REFRESH_TTL
    # Read from storage, not this process's snapshot: a session ended a moment
    # ago on another process (or owed its revocation) mints nothing more.
    if await store.revocation_stored(grant["family"]):
        raise _invalid_grant()
    if await scim.refuses_subject(
        grant["subject"], org=grant["org"], verified_email=grant.get("verified_email", "")
    ):
        raise _invalid_grant("this person cannot sign in under the cell's provisioning policy")
    # Again before the IdP call: an org suspended since the spend rotates no IdP token, and
    # an org the registry lacks, which `admit` let through, is refused here.
    await _refuse_unadmitted_org(grant["org"])
    from server.auth import oidc

    id_token = access_token = ""
    connection = None
    if grant.get("connection_id"):
        connection = await _session_connection(grant)
        grant["upstream_refresh"], id_token, access_token = await _ask_identity_provider(
            grant, refresh_token, connection.provider()
        )
    elif pg.enabled() and grant["org"] in await org_connections.closed_orgs():
        # Signed in another way before the org's own connection served: the org's
        # people now sign in through it.
        raise _invalid_grant("this org signs in through its identity provider; sign in again")
    elif settings.oauth_login_provider == "oidc":
        grant["upstream_refresh"], id_token, access_token = await _ask_identity_provider(
            grant, refresh_token, oidc.env()
        )
    elif grant["upstream_refresh"]:
        # Signed in through SSO, now off: nothing vouches for the user any more.
        raise _invalid_grant("single sign-on is off here; sign in again")
    # The grant is a sign-in snapshot; each refresh re-checks the account
    # is still active and re-derives its roles, so neither a released
    # account nor a removed host rides a rolling 30-day chain (org_admin:
    # `issue_tokens`).
    roles = await refreshed_roles(grant["subject"], grant["org"], list(grant["roles"]))
    if roles is None:
        await end_session(grant, "account no longer active")
        raise _invalid_grant()
    if connection is not None:
        roles = await _connection_roles(grant, connection, id_token, access_token)
    # Asked only when LOOM_PLATFORM_ADMINS did not keep the role, of a session that held it.
    elif roles != ["platform_admin"] and "platform_admin" in grant["roles"]:
        if await _still_in_group(grant, oidc.env(), id_token, access_token):
            roles = ["platform_admin"]
        else:
            log.info("oauth refresh: session %s refreshes without platform_admin", grant["family"])
    return await issue_tokens(
        {**grant, "roles": roles},
        grant["client_id"],
        since=issued_at,
        generation=grant.get("generation", 0) + 1,
    )


async def _session_connection(grant: Grant) -> org_connections.Connection:
    """The org connection a session of one refreshes through: the org's serving connection,
    while it is the one the session signed in at, at the same issuer. Otherwise (deleted,
    disabled, another issuer, or connections no longer serve) the session ends with no IdP
    call."""
    connection = await org_connections.serving(grant["org"])
    if not org_connections.Via.from_session(grant).names(connection):
        await end_session(grant, "the org's sign-in connection changed")
        raise _invalid_grant("this org's sign-in changed; sign in again")
    return connection


async def _connection_roles(
    grant: Grant, connection: org_connections.Connection, id_token: str, access_token: str
) -> list[str]:
    """The roles a session of an org connection refreshes with: org_admin while the
    refreshed ID token still lists the admin group, else the lower of the role the session
    held and the connection's role now. Never more than the session held."""
    held = list(grant["roles"])
    if "org_admin" in held and await _still_in_group(
        grant, connection.provider(), id_token, access_token
    ):
        return ["org_admin"]
    return ["viewer"] if "viewer" in (*held, connection.jit_role) else ["writer"]


async def _still_in_group(
    grant: Grant, provider: oidc.Provider, id_token: str, access_token: str
) -> bool:
    """Whether the ID token the IdP issued with this refresh, completed from its UserInfo
    endpoint with the access token issued beside it (`oidc.with_userinfo`), still puts the
    session's person in the provider's group (`LOOM_OIDC_PLATFORM_ADMIN_GROUP`, or an org
    connection's admin group). Asked only of a session that held the group's role
    (`_refresh_session`), so it never promotes. A missing token, one that fails
    verification or one for another verified email answers no: the role ends. Discovery,
    the provider's keys or its UserInfo endpoint away raise `oidc.PROVIDER_AWAY`, and the
    refresh is retried."""
    from server.auth import oidc

    if not provider.group:
        return False
    email = scim.normalized(str(grant.get("verified_email") or ""))
    if not id_token or not email:
        return False
    try:
        id_claims = await oidc.verify_id_token_without_nonce(id_token, provider=provider)
        id_claims = await oidc.with_userinfo(id_claims, access_token, provider=provider)
    except oidc.PROVIDER_AWAY:
        raise  # the refresh is retried with its token put back
    except Exception as e:  # noqa: BLE001 — an ID token or UserInfo that fails confers no role
        log.warning(
            "oauth refresh: the refreshed ID token or its UserInfo was refused: %s",
            type(e).__name__,
        )
        return False
    same = scim.normalized(oidc.verified_email(id_claims)) == email
    return same and oidc.in_group(id_claims, provider.group)


def _refused(e: machines.Refused) -> OAuthError:
    status = {"invalid_client": 401, "temporarily_unavailable": 503}.get(e.error, 400)
    return OAuthError(e.error, status, description=e.description)


async def _client_credentials_grant(f: dict[str, str], audiences: list[str]) -> dict[str, Any]:
    """Exchange a bot's key proof for a token within its lifetime limit."""
    assertion = f.get("client_assertion", "")
    if f.get("client_assertion_type") != machines.ASSERTION_TYPE or not assertion:
        raise OAuthError(
            "invalid_client", 401, description="send a private_key_jwt client assertion"
        )
    since = int(time.time())  # before the bot is read: see _machine_tokens
    try:
        asked = machines.asked_lifetime(f.get("expires_in"))  # before its assertion is spent
        m, proof = await machines.verify_assertion(assertion, f.get("client_id", ""), audiences)
    except machines.Refused as e:
        raise _refused(e) from None
    if not await store.use_once(
        f"assertion:{token_id(m['name'] + ':' + str(proof['jti']))}", int(proof["exp"]) + 60
    ):
        raise OAuthError(
            "invalid_client", 401, description="this client assertion was used already"
        )
    ttl = machines.token_lifetime(m, asked)
    return await _machine_tokens(m, since, since + ttl, {"by": "key"})


async def _token_exchange_grant(f: dict[str, str]) -> dict[str, Any]:
    """Exchange a workload token without outliving its proof or the bot's limit."""
    token = f.get("subject_token", "")
    if f.get("subject_token_type") not in machines.SUBJECT_TOKEN_TYPES or not token:
        raise OAuthError("invalid_request", description="send the workload's OIDC token as a jwt")
    since = int(time.time())  # before the bot is read: see _machine_tokens
    agent = own = ""
    try:
        asked = machines.asked_lifetime(f.get("expires_in"))  # before anything is counted
        client_id = f.get("client_id", "")
        if client_id:
            m, proof = await machines.verify_workload(token, client_id)
        else:
            m, proof = await machines.verify_any_workload(token)
        if m["agent_claim"]:
            agent = agents.agent_of(m, proof)
        await _admit_exchange(m["name"], agent)
        if agent:
            own = await agents.ensure_namespace(m, agent)
    except machines.Refused as e:
        raise _refused(e) from None
    except (GrantBusyError, BackendUnavailableError):
        # Its first exchange running elsewhere now, or its trust moved to another org or
        # changed since it was read: the retry is judged by the trust as it is then.
        raise _unavailable() from None
    # The token never outlives the proof, nor its lifetime from `since`: its
    # issue time, which revocation is judged by.
    ends = min(int(proof["exp"]), since + machines.token_lifetime(m, asked))
    issued = await _machine_tokens(
        m, since, ends, {"by": "workload", "workload_sub": str(proof["sub"])}, agent, own
    )
    return {**issued, "issued_token_type": "urn:ietf:params:oauth:token-type:access_token"}


# Seconds both exchange limits count over (LOOM_WORKLOAD_EXCHANGES_PER_*).
_EXCHANGE_WINDOW_S = 600  # not a setting: the window both limits are stated over


async def _admit_exchange(trust: str, agent: str) -> None:
    """Count a verified exchange against its trust and, if any, its agent;
    refuse it with 429 over a limit, 503 when this process is saturated."""
    per_trust = Attempts(
        "oauth.exchange", settings.workload_exchanges_per_trust, _EXCHANGE_WINDOW_S
    )
    gates = [(per_trust, trust)]
    if agent:
        per_agent = Attempts(
            "oauth.exchange.agent", settings.workload_exchanges_per_agent, _EXCHANGE_WINDOW_S
        )
        gates.append((per_agent, f"{trust}:{agent}"))
    # Counted as `admit` counts a sign-in, never released once admitted: one
    # refused at its recount (renewals of one agent racing) is released under
    # every gate it was counted under, so it spends none of the trust's room.
    try:
        async with slot():
            admitted = await admit(gates) is not None
    except Busy:
        _warn_once_a_minute(
            "exchange.busy", "oauth: too busy to count an exchange for trust %s; 503", trust
        )
        raise _unavailable() from None
    if admitted:
        return
    _warn_once_a_minute(
        f"exchange:{trust}",
        "oauth: exchange for trust %s%s over its limit; refused",
        trust,
        f" (agent {agent})" if agent else "",
    )
    raise OAuthError(
        "temporarily_unavailable",
        429,
        description="too many token exchanges for this trust or agent; retry later",
        headers={"Retry-After": "60"},
    )


async def _machine_tokens(
    m: machines.Machine,
    since: int,
    ends: int,
    how: dict[str, str],
    agent: str = "",
    own: str = "",
) -> dict[str, Any]:
    """The token for bot `m`, or for its `agent` on the agent's `own`
    namespace, good until `ends` (epoch seconds). `since` was taken before `m`
    was read, so a disable the read missed has a later cutoff, and revokes
    this token. An agent's token names the trust as its parent: disabling the
    trust ends every agent's. It also names what the agent was granted
    (`agents.with_grants`); a revoked grant caps the claim at once
    (`authz.claim_cap`). A platform-admin bot's token carries that role and
    every namespace, and no namespace roles, which the admin gates refuse."""
    from server.auth.revocation import subjects_revoked

    trust = machines.subject(m["name"])
    subject = agents.subject(m["name"], agent) if agent else trust
    if await subjects_revoked([trust, subject], issued_at=since):
        raise OAuthError("invalid_client", 401, description="this bot is revoked")
    admin = bool(m.get("platform_admin", False)) and not agent  # never an agent's
    if admin:
        from server.core.ch import get_client

        if not await machines.platform_admin_tokens_ready(get_client()):
            raise OAuthError(
                "temporarily_unavailable",
                503,
                description="platform-admin tokens require every replica to finish the rollout",
            )
    ns_roles: list[tuple[str, str]] = []
    if not admin:
        ns_roles = ([(own, "writer")] if own else []) + await machines.live_roles(m)
        if agent:
            ns_roles = await agents.with_grants(m, agent, ns_roles)
        if not ns_roles:
            raise OAuthError(
                "invalid_client", 401, description="none of this bot's namespaces is active"
            )
    jti, now = new_jti(), int(time.time())
    if ends - now < 30:  # its proof runs out (verify's leeway, a slow lookup)
        raise OAuthError("invalid_grant", description="the proof has run out")
    token = mint_token(
        subject=subject,
        org=m["org"],
        namespaces=["*"] if admin else [ns for ns, _ in ns_roles],
        roles=["platform_admin"] if admin else [],
        ns_roles=None if admin else dict(ns_roles),
        ttl_seconds=ends - since,  # dated `since`, it ends when its proof does
        is_service_account=True,
        jti=jti,
        issued_at=since,
        parent_subjects=[trust] if agent else None,
        parent_iats=[since] if agent else None,
    )
    await audit.emit(
        "auth.machine_token",
        org=m["org"],
        namespace="-",
        actor=subject,
        subject={
            "jti": jti,
            **how,
            "ttl_s": ends - since,
            **({"platform_admin": True} if admin else {}),
        },
    )
    return {"access_token": token, "token_type": "Bearer", "expires_in": ends - now}


@router.post("/oauth/token")
async def token(request: Request) -> JSONResponse:
    from server.auth import device
    from server.core.ch import set_query_tag

    set_query_tag("auth.oauth_token")  # this route is not under the transports

    f = await form_body(request)
    grant_type = f.get("grant_type", "")
    iss = issuer(request)
    grants = {
        "authorization_code": _authorization_code_grant,
        "refresh_token": _refresh_token_grant,
        device.DEVICE_GRANT: device.device_code_grant,
        "client_credentials": lambda f: _client_credentials_grant(f, [f"{iss}/oauth/token", iss]),
        machines.TOKEN_EXCHANGE: _token_exchange_grant,
    }
    if grant_type not in grants:
        raise OAuthError("unsupported_grant_type")
    body = await grants[grant_type](f)  # Keeper not answering is _busy_response's
    return JSONResponse(body, headers={"Cache-Control": "no-store", SESSIONS_HEADER: "1"})


@router.post("/oauth/revoke")
async def revoke_token(request: Request) -> Response:
    """RFC 7009 token revocation: `loom logout`. A refresh token ends its whole
    session, an access token Loom issued ends just that token's session. The
    answer is 200 whatever the token was (§2.2), so it tells a caller nothing."""
    from server.auth.jwt import TokenError, verify_token

    f = await form_body(request)
    token_value = f.get("token", "")
    client_id = f.get("client_id", "")
    if not client_id:
        # A public client names itself (RFC 7009 §2.1); without it a refresh
        # token could not be matched, and logout would quietly do nothing.
        raise OAuthError("invalid_request", description="client_id required")
    if await _log_out_refresh_token(token_value, client_id):
        return Response(status_code=200)
    try:
        info = verify_token(token_value)
    except TokenError:
        return Response(status_code=200)  # unknown, expired or already revoked
    from server.auth.gateway import is_end_user

    if is_end_user(info):
        # Its `jti` is its issuer's choice, and the revocation list is
        # deployment-wide: an issuer would name another org's token or subject.
        # It lives minutes; its issuer stops signing for the user instead.
        return Response(status_code=200)
    await _log_out_access_token(info)
    return Response(status_code=200)


async def _log_out_refresh_token(token: str, client_id: str) -> bool:
    """A refresh token ends its whole session; False when it is not one Loom
    issued to `client_id`. A session that ended already is only confirmed, so its
    first reason stands."""
    try:
        spent = await store.take_refresh(token, client_id)
    except SessionEnded as e:  # its key ended: a logout, a replay, a refusal that ended it
        if not await _record_ended_session(e, "logout (session already ended)"):
            raise _unavailable() from None
        return True
    except SessionRetired as e:  # a refusal or an older build's logout: it may not have ended
        await _log_out_spent(e.grant, "logout (token already retired)")
        return True
    except CodeReplayed as e:  # an old copy: a later token was issued
        await _log_out_spent(e.grant, "logout (token already spent)")
        return True
    if spent is None:
        return False
    if await _revocation_stored(spent["family"]):
        # Ended with its key left current (an older build, a busy Keeper):
        # nothing replaces the token this logout took.
        try:
            await store.retire_refresh(spent)
        except Exception:  # its session has ended: an unretired key refreshes nothing
            log.exception("oauth: logout could not retire a token of ended session")
    else:
        await _end_for_logout(spent, "logout")
    # The IdP's current token: a replay or an old copy that ended the session never held it.
    await _revoke_upstream(spent)
    return True


async def _log_out_spent(grant: Grant | Device, reason: str) -> None:
    """Log out through a token already spent or retired: end its session unless
    its revocation row is stored."""
    if not grant["family"] or await _revocation_stored(grant["family"]):
        return
    end = await _end_for_logout(grant, reason)
    if end is None or not _outlived_its_tokens(end.at):  # else its key ended long ago
        await _revoke_upstream(grant)


async def _end_for_logout(grant: Grant | Device, reason: str) -> FamilyEnd | None:
    try:
        return await end_session(grant, reason)
    except Exception as e:  # nothing durable landed: the client must not think it did
        log.exception("oauth: logout could not end session %s", grant["family"])
        raise _unavailable() from e


async def _log_out_access_token(info: AuthInfo) -> None:
    """A session's access token ends its whole session; any other token itself,
    until it expires."""
    from server.auth.revocation import revoke

    key = info.session_id or info.token_id
    if not key:
        return
    until: datetime | None
    end: FamilyEnd | None = None
    if info.session_id:
        # A session with no key has no refresh token to stop (dashboard SSO, OIDC
        # without an IdP refresh token): the ended key made for it lasts as its row.
        end = await _end_key(info.session_id, int(time.time()) + _session_row_s())
        until = _row_until(end)
    else:
        until = datetime.fromtimestamp(info.expires_at, UTC) if info.expires_at else None
    try:
        await revoke(key, expires_at=until, reason="logout", revoked_by=info.subject)
    except Exception as e:  # not revoked: the client is told to retry, not that it worked
        log.exception("oauth: logout could not revoke %s", key)
        # The key ended all the same: audit the logout now, since the next
        # presentation writes the row under its own reason.
        if end is not None and end.by_this_call:
            await _audit_logout(info)
        raise _unavailable() from e
    finally:  # even when the row failed: a retry finds the key naming no current token
        await _revoke_current_upstream(end)
    await _audit_logout(info)


async def _audit_logout(info: AuthInfo) -> None:
    await audit.emit(
        "auth.session_revoked",
        org=info.org,
        namespace="-",
        actor=info.subject,
        subject={"family": info.session_id, "jti": info.token_id, "reason": "logout"},
    )


def _busy_response(request: Request, exc: Exception) -> JSONResponse:
    """Keeper could not answer a sign-in step: retryable, wherever it was."""
    log.warning("oauth: %s answered 503: %s", request.url.path, exc)
    return oauth_error_response(request, _unavailable())


def attach(app: Any) -> None:
    """Mount sign-in wherever there is something to sign in to, and MCP
    connect (dynamic client registration, an opt-in surface) only when enabled."""
    from server.auth import device, oidc, platform_signin

    if settings.auth_actually_required() or settings.oauth_enabled:
        oidc.validate_config()  # fail fast if provider=oidc but IdP config missing
        app.add_exception_handler(OAuthError, oauth_error_response)
        app.add_exception_handler(claims.Busy, _busy_response)
        app.include_router(router)
        app.include_router(platform_signin.router)
        app.include_router(device.router)
    if settings.oauth_enabled:
        app.include_router(connect_router)
